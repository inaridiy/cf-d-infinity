// [DINF-R4] Tier 1: `IN (...) > 64` 索引スパン展開と `SELECT` / `IndexLookupJoin` の部分索引選択 (I6)。
//
// `test/open/rebabel-sqlite-compat-gaps.test.ts` から昇格した 2 再現に加え、
// 大規模 IN (80/300/1000・PK/unique/global/local・重複/NULL/パラメータ/RYOW) と、
// 部分索引の健全な含意 (等値/反転/IS [NOT] NULL/IN/範囲/AND/OR/負定数/JOIN) および
// 偽陽性防止の負例 (COLLATE 違い・BLOB/TEXT 親和性・境界 `>=` vs `>`・`IS NOT`・`OR`・非公開 Q4) を
// `SqliteOracle`・`NO-OPT`・1R/4R 配置で検証する。

import { describe, expect, it } from "vitest";
import {
  decodeDataKeyHeader,
  encodeDataTableSpan,
  KEY_PREFIX_GLOBAL_INDEX,
  KEY_PREFIX_UNIQUE_INDEX,
} from "../src/codec/key";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { DistributedTxnClient } from "../src/txn/txn-client";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import { SqliteOracle } from "./oracle/sqlite-oracle";
import { spansFromCuts } from "./sim/region-cuts";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";

function makeCluster(multi: boolean, probe?: StorageProbe) {
  const regionSpans = multi
    ? spansFromCuts([
        Uint8Array.of(0x64, 0, 0, 0, 1, 0x80),
        Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX),
        Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX),
      ])
    : undefined;
  return new SimCluster<V2CoprocessorPlan>({
    seed: 23,
    regions: 1,
    ...(regionSpans ? { regionSpans } : {}),
    coprocessorRunner: runV2Coprocessor,
    ...(probe ? { storageProbe: probe } : {}),
  });
}

/** 表の行のキーか (同じ d/ に並ぶ索引の項目は数えない: 宣言した主キーの項目と、ローカル索引)。 */
const isRowOf = (key: Uint8Array, tableId: number) => {
  const h = decodeDataKeyHeader(key);
  return h?.tableId === tableId && h.kind === 0;
};

function countTableDataRowsRead(probe: StorageProbe, tableId: number): number {
  return probe
    .touching(encodeDataTableSpan(tableId))
    .reduce((n, a) => n + a.rows.filter((k) => isRowOf(k, tableId)).length, 0);
}

describe("[DINF-R4] IN (...) > 64 索引スパン展開", () => {
  it("IN (80 / 300 / 1000)・PK/unique/global/local・パラメータ・重複/NULL・RYOW が全表走査に落ちず SqliteOracle と一致する", async () => {
    const probe = new StorageProbe();
    const c1 = makeCluster(false);
    const c4 = makeCluster(true, probe);
    const oracle = new SqliteOracle();
    try {
      const ddl = [
        "CREATE TABLE items (id TEXT NOT NULL PRIMARY KEY, k TEXT NOT NULL, u TEXT NOT NULL UNIQUE, nc TEXT COLLATE NOCASE NOT NULL, v INTEGER)",
        "CREATE INDEX items_k_idx ON items (k)",
        "CREATE INDEX items_nc_idx ON items (nc)",
        "CREATE TABLE ipk_items (id INTEGER PRIMARY KEY, label TEXT NOT NULL)",
        "CREATE TABLE tenant_rows (tenant TEXT NOT NULL, seq INTEGER NOT NULL, label TEXT NOT NULL, PRIMARY KEY (tenant, seq)) WITHOUT ROWID",
        "CREATE INDEX tenant_label_idx ON tenant_rows (tenant, label)",
      ];
      const e1 = new SqlEngine(c1.client);
      const e4 = new SqlEngine(c4.client);
      const eNoOpt = new SqlEngine(c4.newClient(), { disableOptimizations: true });
      for (const s of ddl) {
        await e1.run(s);
        await e4.run(s);
        oracle.run(s);
      }

      for (let start = 0; start < 1000; start += 100) {
        await e1.begin();
        await e4.begin();
        for (let i = start; i < start + 100; i++) {
          const vals: SqlValue[] = [
            sqlText(`id_${i}`),
            sqlText(`k_${i}`),
            sqlText(`u_${i}`),
            sqlText(`Nc_${i}`),
            sqlInt(BigInt(i)),
          ];
          await e1.run("INSERT INTO items VALUES (?, ?, ?, ?, ?)", vals);
          await e4.run("INSERT INTO items VALUES (?, ?, ?, ?, ?)", vals);
          oracle.run("INSERT INTO items VALUES (?, ?, ?, ?, ?)", vals);

          const tVals: SqlValue[] = [sqlText(i < 500 ? "t1" : "t2"), sqlInt(BigInt(i)), sqlText(`lbl_${i}`)];
          await e1.run("INSERT INTO tenant_rows VALUES (?, ?, ?)", tVals);
          await e4.run("INSERT INTO tenant_rows VALUES (?, ?, ?)", tVals);
          oracle.run("INSERT INTO tenant_rows VALUES (?, ?, ?)", tVals);

          const ipkVals: SqlValue[] = [sqlInt(BigInt(i)), sqlText(`ipk_${i}`)];
          await e1.run("INSERT INTO ipk_items VALUES (?, ?)", ipkVals);
          await e4.run("INSERT INTO ipk_items VALUES (?, ?)", ipkVals);
          oracle.run("INSERT INTO ipk_items VALUES (?, ?)", ipkVals);
        }
        await e1.commit();
        await e4.commit();
      }

      const itemsTid = c4.meta.getCatalog().tablesByFoldedName.get("items")!.tableId;
      const ipkTid = c4.meta.getCatalog().tablesByFoldedName.get("ipk_items")!.tableId;
      const tenantTid = c4.meta.getCatalog().tablesByFoldedName.get("tenant_rows")!.tableId;

      const check = async (
        sql: string,
        params: SqlValue[],
        expectedPlan: RegExp,
        tableId: number,
        maxRowsRead: number,
      ) => {
        const exp = await e4.explain(sql, params);
        expect(exp.physical, `plan mismatch for ${sql.slice(0, 80)}`).toMatch(expectedPlan);
        probe.reset();
        const r4 = (await e4.run(sql, params)).rows;
        const rowsRead = countTableDataRowsRead(probe, tableId);
        expect(rowsRead, `rowsRead too high for ${sql.slice(0, 80)}`).toBeLessThanOrEqual(maxRowsRead);
        const r1 = (await e1.run(sql, params)).rows;
        const rNoOpt = (await eNoOpt.run(sql, params)).rows;
        const want = oracle.run(sql, params).rows;
        expect(r4).toEqual(want);
        expect(r1).toEqual(want);
        expect(rNoOpt).toEqual(want);
      };

      // 1. 昇格ケース: global index IN (80)
      const k80 = Array.from({ length: 80 }, (_, i) => `'k_${i}'`).join(",");
      await check(`SELECT id FROM items WHERE k IN (${k80}) ORDER BY id`, [], /IndexLookup\(items\.items_k_idx/, itemsTid, 100);

      // 2. パラメータ化 IN (120) + 重複・NULL 混在
      const p120 = [
        ...Array.from({ length: 120 }, (_, i) => sqlText(`k_${i * 2}`)),
        ...Array.from({ length: 30 }, (_, i) => sqlText(`k_${i * 2}`)),
        null,
      ];
      const ph120 = p120.map(() => "?").join(",");
      await check(
        `SELECT id, v FROM items WHERE k IN (${ph120}) ORDER BY v`,
        p120,
        /IndexLookup\(items\.items_k_idx/,
        itemsTid,
        140,
      );

      // 3. unique index IN (300) — pointKeys batchGet
      const u300 = Array.from({ length: 300 }, (_, i) => `'u_${i * 3}'`).join(",");
      await check(
        `SELECT id, v FROM items WHERE u IN (${u300}) ORDER BY v`,
        [],
        /IndexLookup\(items\.sqlite_autoindex_items_2\[unique\]/,
        itemsTid,
        320,
      );

      // 4. TEXT PRIMARY KEY (hidden_rowid + unique autoindex) IN (250) と INTEGER PRIMARY KEY IN (250)
      const pk250 = Array.from({ length: 250 }, (_, i) => `'id_${i * 4}'`).join(",");
      await check(
        `SELECT id, v FROM items WHERE id IN (${pk250}) ORDER BY v`,
        [],
        /IndexLookup\(items\.sqlite_autoindex_items_1\[unique\], spans=250/,
        itemsTid,
        260,
      );
      const ipk250 = Array.from({ length: 250 }, (_, i) => String(i * 4)).join(",");
      await check(
        `SELECT id, label FROM ipk_items WHERE id IN (${ipk250}) ORDER BY id`,
        [],
        /CoprocessorScan\(tbl:ipk_items.*spans=250/,
        ipkTid,
        260,
      );

      // 5. 二重 IN 交差 (IN (100) AND IN (100) -> 共通 20 件のみ読む)
      const a100 = Array.from({ length: 100 }, (_, i) => `'k_${i}'`).join(",");
      const b100 = Array.from({ length: 100 }, (_, i) => `'k_${80 + i}'`).join(",");
      await check(
        `SELECT id FROM items WHERE k IN (${a100}) AND k IN (${b100}) ORDER BY id`,
        [],
        /IndexLookup\(items\.items_k_idx/,
        itemsTid,
        30,
      );

      // 6. COLLATE NOCASE global index IN (80)
      const nc80 = Array.from({ length: 80 }, (_, i) => `'NC_${i}'`).join(",");
      await check(
        `SELECT id FROM items WHERE nc IN (${nc80}) ORDER BY id`,
        [],
        /IndexLookup\(items\.items_nc_idx/,
        itemsTid,
        100,
      );

      // 7. local index (WITHOUT ROWID) で第 2 列 IN (90) — カバーリング局所索引で 90 件のみ読む
      const lbl90 = Array.from({ length: 90 }, (_, i) => `'lbl_${i}'`).join(",");
      await check(
        `SELECT tenant, label FROM tenant_rows WHERE tenant = 't1' AND label IN (${lbl90}) ORDER BY label`,
        [],
        /CoprocessorScan\(idx:tenant_label_idx.*spans=90/,
        tenantTid,
        100,
      );

      // 8. RYOW (取引内の未確定 INSERT/DELETE を含む IN (100))
      await e4.begin();
      await e4.run("INSERT INTO items VALUES ('id_new', 'k_new', 'u_new', 'Nc_new', 9999)");
      await e4.run("DELETE FROM items WHERE id = 'id_0'");
      const ryowList = ["'k_new'", ...Array.from({ length: 99 }, (_, i) => `'k_${i}'`)].join(",");
      const ryowRes = await e4.run(`SELECT id FROM items WHERE k IN (${ryowList}) ORDER BY id`);
      expect(ryowRes.rows.length).toBe(99);
      expect(ryowRes.rows.some((r) => (r[0] as { value: string }).value === "id_new")).toBe(true);
      expect(ryowRes.rows.some((r) => (r[0] as { value: string }).value === "id_0")).toBe(false);
      await e4.rollback();
    } finally {
      oracle.close();
      c1.close();
      c4.close();
    }
  });
});

describe("[DINF-R4] SELECT / IndexLookupJoin の部分索引選択", () => {
  it("健全な含意パターンで部分索引を選び、偽陽性になり得る負例では全表走査を保って SqliteOracle と完全一致する", async () => {
    const probe = new StorageProbe();
    const c1 = makeCluster(false);
    const c4 = makeCluster(true, probe);
    const oracle = new SqliteOracle();
    try {
      const ddl = [
        `CREATE TABLE jobs (
          id INTEGER PRIMARY KEY,
          owner_id TEXT NOT NULL,
          status TEXT NOT NULL,
          amount INTEGER,
          deleted_at TEXT,
          stripe_id TEXT,
          code TEXT,
          tag,
          payload TEXT NOT NULL
        )`,
        // 1. 昇格ケース: PK 先頭列の部分索引 (非一意部分索引は global 化され WHERE status = 'failed' のみで引ける)
        `CREATE INDEX jobs_failed_idx ON jobs (id) WHERE status = 'failed'`,
        // 2. カバーリング部分索引 (status も列に含む -> d/ 読取 0)
        `CREATE INDEX jobs_active_cov_idx ON jobs (owner_id, status) WHERE status IN ('queued', 'running')`,
        // 3. IS NULL / IS NOT NULL 部分一意索引
        `CREATE UNIQUE INDEX jobs_stripe_u ON jobs (stripe_id) WHERE stripe_id IS NOT NULL`,
        `CREATE INDEX jobs_live_owner_idx ON jobs (owner_id, id) WHERE deleted_at IS NULL`,
        // 4. 範囲・負定数・!= 部分索引
        `CREATE INDEX jobs_pos_amount_idx ON jobs (id) WHERE amount > 0`,
        `CREATE INDEX jobs_neg_amount_idx ON jobs (id) WHERE amount > -5`,
        `CREATE INDEX jobs_not_archived_idx ON jobs (owner_id) WHERE status != 'archived'`,
        // 5. COLLATE / 親和性負例検証用の部分索引
        `CREATE INDEX jobs_tag_str1_idx ON jobs (id) WHERE tag = '1'`,
        `CREATE INDEX jobs_code_num1_idx ON jobs (id) WHERE code = 1`,
        `CREATE INDEX jobs_status_nc_idx ON jobs (id) WHERE status COLLATE NOCASE = 'retry'`,
        // 6. IndexLookupJoin 検証用の小表
        `CREATE TABLE owners (owner_id TEXT NOT NULL PRIMARY KEY, tier TEXT NOT NULL)`,
      ];
      const e1 = new SqlEngine(c1.client);
      const e4 = new SqlEngine(c4.client);
      const eNoOpt = new SqlEngine(c4.newClient(), { disableOptimizations: true });
      for (const s of ddl) {
        await e1.run(s);
        await e4.run(s);
        oracle.run(s);
      }

      await e1.begin();
      await e4.begin();
      for (const [oid, tier] of [
        ["u_1", "pro"],
        ["u_2", "free"],
        ["u_3", "pro"],
      ] as const) {
        await e1.run("INSERT INTO owners VALUES (?, ?)", [sqlText(oid), sqlText(tier)]);
        await e4.run("INSERT INTO owners VALUES (?, ?)", [sqlText(oid), sqlText(tier)]);
        oracle.run("INSERT INTO owners VALUES (?, ?)", [sqlText(oid), sqlText(tier)]);
      }
      await e1.commit();
      await e4.commit();

      // 500 行投入 (大部分は archived & deleted_at 非 NULL & amount = -100、少数のみ各部分索引に該当)
      for (let start = 0; start < 500; start += 100) {
        await e1.begin();
        await e4.begin();
        for (let i = start; i < start + 100; i++) {
          const owner = i % 3 === 0 ? "u_1" : i % 3 === 1 ? "u_2" : "u_3";
          let status = "archived";
          if (i < 5) status = "failed";
          else if (i === 5) status = "FAILED"; // COLLATE NOCASE 負例検出用!
          else if (i >= 6 && i < 10) status = "queued";
          else if (i >= 10 && i < 13) status = "running";
          else if (i === 13) status = "Retry";
          else if (i === 14) status = "retry";

          const amount: SqlValue =
            i < 6 ? sqlInt(BigInt(i * 10)) : i === 6 ? sqlInt(-3n) : i === 7 ? null : sqlInt(-100n);
          const deletedAt: SqlValue = i < 15 ? null : sqlText("2026-01-01");
          const stripeId: SqlValue = i < 8 ? sqlText(`cus_${i}`) : null;
          const code: SqlValue = i === 20 ? sqlText("1") : i === 21 ? sqlText("1.0") : sqlText("other");
          const tag: SqlValue = i === 30 ? sqlText("1") : i === 31 ? sqlInt(1n) : sqlText("other");

          const vals: SqlValue[] = [
            sqlInt(BigInt(i)),
            sqlText(owner),
            sqlText(status),
            amount,
            deletedAt,
            stripeId,
            code,
            tag,
            sqlText(`p_${i}`),
          ];
          await e1.run("INSERT INTO jobs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", vals);
          await e4.run("INSERT INTO jobs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", vals);
          oracle.run("INSERT INTO jobs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", vals);
        }
        await e1.commit();
        await e4.commit();
      }

      const jobsTid = c4.meta.getCatalog().tablesByFoldedName.get("jobs")!.tableId;

      const check = async (
        sql: string,
        params: SqlValue[],
        planMatch: RegExp,
        maxDataRowsRead?: number,
      ) => {
        const exp = await e4.explain(sql, params);
        expect(exp.physical, `plan mismatch for: ${sql}\ngot:\n${exp.physical}`).toMatch(planMatch);
        probe.reset();
        const r4 = (await e4.run(sql, params)).rows;
        if (maxDataRowsRead !== undefined) {
          expect(countTableDataRowsRead(probe, jobsTid), `rowsRead for: ${sql}`).toBeLessThanOrEqual(maxDataRowsRead);
        }
        const r1 = (await e1.run(sql, params)).rows;
        const rNoOpt = (await eNoOpt.run(sql, params)).rows;
        const want = oracle.run(sql, params).rows;
        expect(r4, `4R mismatch: ${sql}`).toEqual(want);
        expect(r1, `1R mismatch: ${sql}`).toEqual(want);
        expect(rNoOpt, `NO-OPT mismatch: ${sql}`).toEqual(want);
      };

      // ---- 正例: 部分索引が選ばれる ----
      // 1. 昇格ケース (直接一致・左右反転・パラメータ化)
      await check("SELECT id FROM jobs WHERE status = 'failed' ORDER BY id", [], /jobs_failed_idx/, 10);
      await check("SELECT id, payload FROM jobs WHERE 'failed' = status ORDER BY id", [], /jobs_failed_idx/, 10);
      await check("SELECT id FROM jobs WHERE status = ? ORDER BY id", [sqlText("failed")], /jobs_failed_idx/, 10);

      // 2. カバーリング部分索引 (`status IN ('queued', 'running')` に対する単値・部分集合・OR) -> d/ 読取 0!
      await check("SELECT owner_id, status FROM jobs WHERE status = 'queued' ORDER BY owner_id", [], /idx:jobs_active_cov_idx/, 0);
      await check(
        "SELECT owner_id, status FROM jobs WHERE status IN ('running', 'queued') ORDER BY owner_id, status",
        [],
        /idx:jobs_active_cov_idx/,
        0,
      );
      await check(
        "SELECT owner_id, status FROM jobs WHERE status = 'queued' OR status = 'running' ORDER BY owner_id, status",
        [],
        /idx:jobs_active_cov_idx/,
        0,
      );

      // 3. `stripe_id IS NOT NULL` 部分一意索引 (= / IN / IS / BETWEEN で含意)
      await check("SELECT id, stripe_id FROM jobs WHERE stripe_id = 'cus_3'", [], /jobs_stripe_u/, 2);
      await check("SELECT id FROM jobs WHERE stripe_id IS 'cus_4'", [], /jobs_stripe_u/, 2);
      await check("SELECT id FROM jobs WHERE stripe_id IN ('cus_1', 'cus_2') ORDER BY id", [], /jobs_stripe_u/, 4);
      await check("SELECT id FROM jobs WHERE stripe_id IS NOT NULL ORDER BY id", [], /jobs_stripe_u/, 10);

      // 4. `deleted_at IS NULL` 部分索引 + キー列 `owner_id = 'u_1'`
      await check(
        "SELECT id, status FROM jobs WHERE owner_id = 'u_1' AND deleted_at IS NULL ORDER BY id",
        [],
        /jobs_live_owner_idx/,
        10,
      );

      // 5. 範囲・負定数 (`amount > 0`, `amount > -5`)
      await check("SELECT id FROM jobs WHERE amount = 30", [], /jobs_pos_amount_idx/, 10);
      await check("SELECT id FROM jobs WHERE amount >= 10 ORDER BY id", [], /jobs_pos_amount_idx/, 10);
      await check("SELECT id FROM jobs WHERE amount BETWEEN 10 AND 50 ORDER BY id", [], /jobs_pos_amount_idx/, 10);
      await check("SELECT id FROM jobs WHERE amount > -4 ORDER BY id", [], /jobs_neg_amount_idx/, 15);

      // 6. `status != 'archived'`
      await check(
        "SELECT id FROM jobs WHERE owner_id = 'u_1' AND status != 'archived' ORDER BY id",
        [],
        /jobs_not_archived_idx/,
        15,
      );

      // 7. IndexLookupJoin で部分索引 `jobs_live_owner_idx` を使う (右側 WHERE が `deleted_at IS NULL` を含意)
      await check(
        `SELECT o.owner_id, j.id, j.status
         FROM owners o
         INNER JOIN jobs j ON j.owner_id = o.owner_id
         WHERE o.owner_id = 'u_1' AND j.deleted_at IS NULL
         ORDER BY j.id`,
        [],
        /IndexLookupJoin\(INNER, via=jobs\.jobs_live_owner_idx\[global\]/,
        10,
      );

      // ---- 負例: 偽陽性を防ぐため部分索引を使ってはならない ----
      // A. COLLATE 違い (`status = 'failed' COLLATE NOCASE` は i=5 'FAILED' も拾うため BINARY 部分索引不可)
      await check(
        "SELECT id, status FROM jobs WHERE status = 'failed' COLLATE NOCASE ORDER BY id",
        [],
        /tbl:jobs/,
      );
      // B. `BINARY` クエリ vs `COLLATE NOCASE` 部分索引 (`jobs_status_nc_idx` は使われないこと;
      //    同じ表にある `status != 'archived'` の健全な部分索引は使ってよい)
      const expBinaryVsNc = await e4.explain("SELECT id FROM jobs WHERE status = 'retry' ORDER BY id");
      expect(expBinaryVsNc.physical).not.toContain("jobs_status_nc_idx");
      expect((await e4.run("SELECT id FROM jobs WHERE status = 'retry' ORDER BY id")).rows).toEqual(
        oracle.run("SELECT id FROM jobs WHERE status = 'retry' ORDER BY id").rows,
      );
      // 単独表でも `COLLATE NOCASE` 部分索引が BINARY クエリで選ばれないことを確認
      await e4.run("CREATE TABLE jobs_nc_only (id INTEGER PRIMARY KEY, status TEXT NOT NULL)");
      await e4.run("CREATE INDEX jobs_nc_only_idx ON jobs_nc_only (id) WHERE status COLLATE NOCASE = 'retry'");
      await e4.run("INSERT INTO jobs_nc_only VALUES (1, 'retry'), (2, 'Retry'), (3, 'done')");
      expect((await e4.explain("SELECT id FROM jobs_nc_only WHERE status = 'retry'")).physical).toContain("tbl:jobs_nc_only");
      expect((await e4.run("SELECT id FROM jobs_nc_only WHERE status = 'retry'")).rows).toEqual([[sqlInt(1n)]]);
      // C. BLOB (無型) 列: `tag = 1` は INT 1 (i=31) を拾うため `WHERE tag = '1'` 部分索引不可
      await check("SELECT id FROM jobs WHERE tag = 1 ORDER BY id", [], /tbl:jobs/);
      // D. TEXT 列: `code = 1.0` は '1.0' (i=21) を拾うため `WHERE code = 1` ('1') 部分索引不可
      await check("SELECT id FROM jobs WHERE code = 1.0 ORDER BY id", [], /tbl:jobs/);
      // E. 境界: `amount >= 0` は `amount = 0` (i=0) を拾うため `WHERE amount > 0` 不可 (ただし `amount > -5` は可!)
      await check("SELECT id FROM jobs WHERE amount >= 0 ORDER BY id", [], /jobs_neg_amount_idx/);
      // F. `stripe_id IS NOT 'cus_1'` は NULL 行も拾うため `WHERE stripe_id IS NOT NULL` 不可
      await check("SELECT count(*) FROM jobs WHERE stripe_id IS NOT 'cus_1'", [], /tbl:jobs/);
      // G. `stripe_id IS NULL` は `WHERE stripe_id IS NOT NULL` 不可
      await check("SELECT count(*) FROM jobs WHERE stripe_id IS NULL", [], /tbl:jobs/);
      // H. 選言片側漏れ (`status = 'failed' OR owner_id = 'u_1'`) は `jobs_failed_idx` 不可
      await check("SELECT count(*) FROM jobs WHERE status = 'failed' OR owner_id = 'u_1'", [], /tbl:jobs/);
      // I. 否定 (`NOT (status = 'failed')`) は `jobs_failed_idx` 不可
      await check("SELECT count(*) FROM jobs WHERE NOT (status = 'failed')", [], /tbl:jobs/);
    } finally {
      oracle.close();
      c1.close();
      c4.close();
    }
  });

  it("Q4: public になる前の write_only / reorg 段階の部分索引は SELECT に露出しない", async () => {
    const c = makeCluster(false);
    try {
      const e = new SqlEngine(c.client);
      await e.run("CREATE TABLE q4_jobs (id INTEGER PRIMARY KEY, status TEXT NOT NULL)");
      await e.run("INSERT INTO q4_jobs VALUES (1, 'failed'), (2, 'done')");

      const observedStates: string[] = [];
      const seenNotPublicPlans: string[] = [];
      // 実オンライン DDL 実行中の `write_only` / `reorg` 遷移直後に `EXPLAIN` と `SELECT` を観測する。
      const hookedMeta = new Proxy(c.metaRpc, {
        get(target, prop, receiver) {
          const orig = Reflect.get(target, prop, receiver);
          if (prop !== "advanceOnlineDdl" || typeof orig !== "function") return orig;
          return async (...args: unknown[]) => {
            const res = await orig.apply(target, args);
            const job = c.meta.onlineDdl(args[0] as string);
            if (job && (job.state === "write_only" || job.state === "reorg")) {
              observedStates.push(job.state);
              const reader = new SqlEngine(c.newClient());
              const exp = await reader.explain("SELECT id FROM q4_jobs WHERE status = 'failed'");
              seenNotPublicPlans.push(exp.physical);
              expect(exp.physical).not.toContain("q4_failed_idx");
              expect((await reader.run("SELECT id FROM q4_jobs WHERE status = 'failed'")).rows).toEqual([[sqlInt(1n)]]);
            }
            return res;
          };
        },
      });
      const ddlClient = new DistributedTxnClient({
        runtime: c.rt,
        rpc: c.rpc,
        meta: hookedMeta,
        tx: c.txRpc,
        cache: c.workers[0]!,
      });
      const ddlEngine = new SqlEngine(ddlClient);
      await c.run(ddlEngine.run("CREATE INDEX q4_failed_idx ON q4_jobs (id) WHERE status = 'failed'"));

      expect(observedStates).toEqual(["write_only", "reorg"]);
      expect(seenNotPublicPlans.length).toBe(2);

      // `public` 到達後は部分索引が選ばれる
      const afterReader = new SqlEngine(c.newClient());
      const expAfter = await afterReader.explain("SELECT id FROM q4_jobs WHERE status = 'failed'");
      expect(expAfter.physical).toContain("q4_failed_idx");
      expect((await afterReader.run("SELECT id FROM q4_jobs WHERE status = 'failed'")).rows).toEqual([[sqlInt(1n)]]);
    } finally {
      c.close();
    }
  });
});
