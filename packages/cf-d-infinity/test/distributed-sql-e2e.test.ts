// 分散 SQL 全層貫通試験 (Phase 1 結合オラクル)。
//
// `SqlEngine` (Lane 1-B) + `runV2Coprocessor` を、実 SQLite `MvccStore` を持つ
// `SimCluster` / `DistributedTxnClient` / `RegionKernel` / `TxDO` / `MetaKernel` (Lane 1-A) へ載せ、
// 1. 4 Region (時計ずれ付き・`maxBatchRows = 3`) 上で実 sqllogictest を `SqliteOracle` と厳密差分する。
// 2. 同一の SQL 台本を SQLite・1 Region・4 Region・8 Region で流し、全結果が厳密一致すること (規則 4) を見る。
// 3. セッション間の確定直後可視性、DDL epoch 更新をまたぐ StaleSchemaError 再試行、
//    明示 IPK と自動採番 (IPK / hidden rowid) の非衝突を確かめる。
//
// 既定では索引系 SLT 教材を先頭の記録 (statement / query) だけに切り詰める。`SLT_FULL=1` で全件と select2/3 を流す。
// SQLite と食い違う既知の欠陥は test/open/ に正しい振る舞いとして置き、ここでは回避している (各所の注記を参照)。

import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { afterAll, describe, expect, it } from "vitest";
import { compareBytes, encodeDataRowKey, slot16Of } from "../src/codec/key";
import type { CatalogDdlMutation, TxnClient, TxnHandle } from "../src/contracts/phase1";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { ConstraintError, StaleSchemaError, UnsupportedError } from "../src/errors";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import { SqliteOracle, compareStrictResults, type OracleResult } from "./oracle/sqlite-oracle";
import { InMemTxnClient } from "./sim/inmem-txn";
import { SimCluster } from "./sim/sim-cluster";
import { resolveSltPath, runSlt, type SltReport } from "./slt/runner";

const FULL = process.env.SLT_FULL === "1";
const SKEW = [160, -80, 40, -120, 95, -35, 15, -150];

function cluster(regions: 1 | 2 | 4 | 8, extra: { seed?: number; maxDelayMs?: number } = {}) {
  return new SimCluster<V2CoprocessorPlan>({
    regions,
    skewMs: SKEW.slice(0, regions),
    coprocessorRunner: runV2Coprocessor,
    maxBatchRows: 3,
    ...extra,
  });
}

/** `VALUES (row(1)), (row(2)), ...` を作る (WITH RECURSIVE は Phase 1 で静的 unsupported)。 */
function valuesOf(n: number, row: (i: number) => string): string {
  return Array.from({ length: n }, (_, k) => `(${row(k + 1)})`).join(", ");
}

/** 行キーを所有する Region ID を返す (SimCluster の静的分割)。 */
function regionOfKey(c: SimCluster<V2CoprocessorPlan>, key: Uint8Array): string {
  const r = c.meta
    .routes()
    .find((d) => compareBytes(key, d.span.startKey) >= 0 && compareBytes(key, d.span.endKey) < 0);
  if (!r) throw new Error("key outside routes");
  return r.regionId;
}

/** IPK / hidden rowid 表の整数主キー行が置かれる Region。 */
function regionOfIntPk(c: SimCluster<V2CoprocessorPlan>, tableName: string, id: bigint): string {
  const t = c.meta.getCatalog().tablesByFoldedName.get(tableName.toLowerCase());
  if (!t) throw new Error("no table " + tableName);
  const v = sqlInt(id);
  return regionOfKey(c, encodeDataRowKey(slot16Of(v), t.tableId, [v]));
}

const tempDirs: string[] = [];
afterAll(() => {
  for (const dir of tempDirs) rmSync(dir, { recursive: true, force: true });
});

/** SLT 教材の先頭 `records` 件 (statement / query) だけを一時ファイルへ切り出す。 */
function sliceFixture(fixture: string, records: number): string {
  const lines = readFileSync(resolveSltPath(fixture), "utf8").split(/\r?\n/);
  let seen = 0,
    end = lines.length;
  for (let i = 0; i < lines.length; i++) {
    if (/^(statement|query)\b/.test(lines[i]!) && ++seen > records) {
      // 直前の skipif / onlyif 条件行も落とす。
      end = i;
      while (end > 0 && /^(skipif|onlyif)\b/.test(lines[end - 1]!)) end--;
      break;
    }
  }
  const dir = mkdtempSync(join(tmpdir(), "dinf-slt-"));
  tempDirs.push(dir);
  const out = join(dir, basename(fixture));
  writeFileSync(out, lines.slice(0, end).join("\n") + "\n");
  return out;
}

function summarize(r: SltReport) {
  return {
    statements: r.statements,
    statementFailures: r.statementFailures,
    queries: r.queries,
    passed: r.passed,
    failed: r.failed,
    strictMismatches: r.strictMismatches,
    errors: [...r.errors].sort(([a], [b]) => (a < b ? -1 : 1)),
  };
}

async function sltOnCluster(fixture: string, regions: 1 | 4, limit?: number) {
  const c = cluster(regions);
  try {
    const report = await runSlt(fixture, new SqlEngine(c.client), {
      strict: true,
      ...(limit !== undefined ? { limit } : {}),
    });
    return { report, trace: c.trace };
  } finally {
    c.close();
  }
}

// ---------------------------------------------------------------------------
// 1. 4 Region 上の実 sqllogictest 厳密差分
// ---------------------------------------------------------------------------

describe("4 Region SimCluster 上の sqllogictest 厳密差分 (時計ずれ・maxBatchRows=3)", () => {
  it("select1.test の 1,000 クエリが SqliteOracle と全セル厳密一致し、Coprocessor 押し下げを通る", async () => {
    const { report, trace } = await sltOnCluster("select1.test", 4);
    expect(report.samples).toEqual([]);
    expect(report.statementFailures).toBe(0);
    expect(report.queries).toBe(1000);
    expect(report.passed).toBe(1000);
    expect(report.failed).toBe(0);
    expect(report.strictMismatches).toBe(0);
    // 全 4 Region へ Coprocessor が届き、複数ページ (resumeKey) を経由していること。
    for (const r of ["r0", "r1", "r2", "r3"])
      expect(trace.filter((t) => t.endsWith(`${r} execCoprocessor `)).length).toBeGreaterThan(100);
  });

  const evidence = [
    "evidence/in1.test",
    "evidence/in2.test",
    "evidence/slt_lang_update.test",
    "evidence/slt_lang_replace.test",
    "evidence/slt_lang_dropindex.test",
    "evidence/slt_lang_droptable.test",
  ];
  it.each(evidence)("%s を失敗 0・厳密不一致 0 で通す", async (fixture) => {
    const { report } = await sltOnCluster(fixture, 4);
    expect(report.samples).toEqual([]);
    expect(report.statementFailures).toBe(0);
    // DROP INDEX / DROP TABLE 教材は文だけで構成される (statement error 期待を含む)。
    expect(report.statements + report.queries).toBeGreaterThan(0);
    expect(report.failed).toBe(0);
    expect(report.strictMismatches).toBe(0);
  });

  // 索引系教材は各 1 万クエリ前後 (delete は 7 千文超) あるため、既定では先頭の記録だけを切り出して流す。
  const indexFixtures: [string, number][] = [
    ["index/between_slt_good_0.test", 450],
    ["index/orderby_slt_good_0.test", 450],
    ["index/in_slt_good_0.test", 450],
    ["index/commute_slt_good_0.test", 450],
    ["index/random_slt_good_0.test", 450],
    ["index/delete_slt_good_0.test", 450],
  ];
  it.each(indexFixtures)("%s (既定は先頭 %i 記録) を失敗 0・厳密不一致 0 で通す", async (fixture, records) => {
    const { report } = await sltOnCluster(FULL ? fixture : sliceFixture(fixture, records), 4);
    expect(report.samples).toEqual([]);
    expect(report.statementFailures).toBe(0);
    expect(report.queries).toBeGreaterThan(FULL ? 3000 : 50);
    expect(report.passed).toBe(report.queries);
    expect(report.failed).toBe(0);
    expect(report.strictMismatches).toBe(0);
  }, 120_000);

  it.runIf(FULL).each(["select2.test", "select3.test"])("%s (SLT_FULL=1 のみ) を失敗 0 で通す", async (fixture) => {
    const { report } = await sltOnCluster(fixture, 4);
    expect(report.samples).toEqual([]);
    expect(report.statementFailures).toBe(0);
    expect(report.failed).toBe(0);
    expect(report.strictMismatches).toBe(0);
  }, 120_000);

  it("slt_lang_aggfunc.test の既知差異は配置に依存せず、InMem・1 Region・4 Region で完全に同じになる", async () => {
    // 既知差異 (test/open/aggregate-sum-text-real.test.ts 参照):
    // - 教材側: sum() 整数溢れ・total() の 17 桁表示など、SqliteOracle 自身も教材の期待値と食い違う 4 件。
    // - エンジン側: 非数値 TEXT への sum() が INTEGER を返す (SQLite は REAL)。
    // - 走査順: ORDER BY のない group_concat() が rowid 順ではなく `d/` キー順 (slot16 ハッシュ順) で連結される。
    const fixture = "evidence/slt_lang_aggfunc.test";
    const inmem = summarize(await runSlt(fixture, new SqlEngine(new InMemTxnClient()), { strict: true }));
    const one = summarize((await sltOnCluster(fixture, 1)).report);
    const four = summarize((await sltOnCluster(fixture, 4)).report);
    expect(one).toEqual(inmem);
    expect(four).toEqual(inmem);
    expect(four.statementFailures).toBe(0);
    expect(four.queries).toBe(67);
  });

  it("VIEW / TRIGGER / REINDEX は構文だけで静的に unsupported: となり、1 Region と 4 Region で同じ", async () => {
    for (const fixture of [
      "evidence/slt_lang_createview.test",
      "evidence/slt_lang_createtrigger.test",
      "evidence/slt_lang_reindex.test",
    ]) {
      const one = summarize((await sltOnCluster(fixture, 1)).report);
      const four = summarize((await sltOnCluster(fixture, 4)).report);
      expect(four, fixture).toEqual(one);
      expect(four.statementFailures, fixture).toBeGreaterThan(0);
      expect(four.strictMismatches, fixture).toBe(0);
      for (const [why] of four.errors)
        expect(why, fixture).toMatch(/^statement failed unexpectedly: unsupported: |^query error: no such table: view/);
    }
  });
});

// ---------------------------------------------------------------------------
// 2. 実分散配置等価性 (SQLite vs 1 / 4 / 8 Region)
// ---------------------------------------------------------------------------

interface Outcome {
  readonly result?: OracleResult;
  readonly error?: Error;
}

function errorClass(e: Error): string {
  if (e instanceof UnsupportedError) return "unsupported";
  if (e instanceof ConstraintError || /constraint failed/i.test(e.message)) return "constraint";
  return "error";
}

class PlacementEnv {
  readonly oracle = new SqliteOracle();
  readonly clusters = ([1, 4, 8] as const).map((n) => cluster(n));
  readonly engines = this.clusters.map((c) => new SqlEngine(c.client));
  queries = 0;

  async step(sql: string, opts: { params?: readonly SqlValue[]; sort?: "rowsort" | "nosort" } = {}) {
    const params = opts.params ?? [];
    let expected: Outcome;
    try {
      expected = { result: this.oracle.run(sql, params) };
    } catch (e) {
      expected = { error: e as Error };
    }
    const actual: Outcome[] = [];
    for (const engine of this.engines) {
      try {
        actual.push({ result: await engine.run(sql, params) });
      } catch (e) {
        actual.push({ error: e as Error });
      }
    }
    this.queries++;
    actual.forEach((a, i) => {
      const where = `${[1, 4, 8][i]} Region:\n${sql}`;
      if (expected.error) {
        expect(a.error, `${where}\nSQLite は失敗: ${expected.error.message}`).toBeDefined();
        expect(errorClass(a.error!), `${where}\n${a.error!.message} / ${expected.error.message}`).toBe(
          errorClass(expected.error),
        );
        return;
      }
      if (a.error) throw new Error(`${where}\n予期しない失敗: ${a.error.message}`);
      const cmp = compareStrictResults(expected.result!, a.result!, { sortMode: opts.sort ?? "nosort" });
      if (!cmp.ok) throw new Error(`${where}\nSQLite との不一致: ${cmp.diff}`);
    });
    return expected;
  }

  close() {
    this.oracle.close();
    for (const c of this.clusters) c.close();
  }
}

describe("実分散配置等価性: SqliteOracle = 1 Region = 4 Region = 8 Region (規則 4)", () => {
  it("3 種 rowid 方式・索引 DDL・UPSERT/RETURNING・SAVEPOINT・集約/TopN/HashJoin・ページングが全配置で一致する", async () => {
    const env = new PlacementEnv();
    try {
      const s = (sql: string, sort: "rowsort" | "nosort" = "nosort", params: SqlValue[] = []) =>
        env.step(sql, { sort, params });

      await s("CREATE TABLE acct (id INTEGER PRIMARY KEY, owner TEXT COLLATE NOCASE, bal INTEGER NOT NULL DEFAULT 0, note BLOB)");
      await s("CREATE TABLE ev (k TEXT UNIQUE, v INTEGER, r REAL)");
      await s("CREATE TABLE kv (a TEXT, b INTEGER, payload TEXT, PRIMARY KEY (a, b)) WITHOUT ROWID");

      // 行は 8 Region すべてに散る (slot16 ハッシュ)。型は INTEGER 端点・REAL・BLOB・NULL・TEXT を混ぜる。
      for (let i = 1; i <= 64; i++) {
        const bal = i % 9 === 0 ? null : (i * 37) % 101;
        const owner = ["alice", "Bob", "CAROL", "dave"][i % 4]!;
        await s("INSERT INTO acct (id, owner, bal, note) VALUES (?, ?, coalesce(?, 0), ?)", "nosort", [
          sqlInt(BigInt(i * 3)),
          sqlText(i % 5 === 0 ? owner.toUpperCase() : owner),
          bal === null ? null : sqlInt(BigInt(bal)),
          i % 7 === 0 ? null : { tag: "blob", value: Uint8Array.of(i, 0, 255 - i) },
        ]);
      }
      await s("INSERT INTO acct (owner, bal) VALUES ('eve', 9223372036854775807), ('frank', -9223372036854775808)");
      for (let i = 0; i < 40; i++) {
        await s("INSERT INTO ev (k, v, r) VALUES (?, ?, ?)", "nosort", [
          i % 6 === 0 ? null : sqlText("k" + i),
          sqlInt(BigInt((i * 13) % 17)),
          // 2 進で正確な値のみ使う。非正確な REAL の sum() は配置依存 (test/open/real-sum-placement.test.ts)。
          { tag: "real", value: i / 4 },
        ]);
      }
      for (let i = 0; i < 30; i++)
        await s("INSERT INTO kv VALUES (?, ?, ?)", "nosort", [
          sqlText(["x", "y", "z"][i % 3]!),
          sqlInt(BigInt(i)),
          i % 4 === 0 ? null : sqlText("p" + (i % 5)),
        ]);

      // 索引: local (kv の先頭 PK 列)・global・UNIQUE バックフィルと重複拒否・DROP INDEX。
      await s("CREATE INDEX kv_local ON kv (a, payload DESC)");
      await s("CREATE INDEX acct_owner ON acct (owner, bal DESC)");
      await s("CREATE UNIQUE INDEX ev_v_dup ON ev (v)"); // v は重複するため全配置で失敗
      await s("CREATE UNIQUE INDEX ev_kr ON ev (k, r)");
      await s("INSERT INTO ev (k, v, r) VALUES ('k1', 0, 0.25)"); // ev_kr 違反
      await s("INSERT INTO ev (k, v, r) VALUES (NULL, 1, 0.0), (NULL, 1, 0.0)"); // NULL は複数可

      const queries: [string, ("rowsort" | "nosort")?][] = [
        ["SELECT id, owner, bal, note FROM acct ORDER BY id"],
        ["SELECT owner, count(*), sum(bal), min(bal), max(bal), avg(bal), total(bal) FROM acct GROUP BY owner ORDER BY 1"],
        ["SELECT count(*), sum(v), avg(r), min(k), max(k), count(k), count(DISTINCT v) FROM ev"],
        ["SELECT v, count(*), sum(r) FROM ev GROUP BY v HAVING count(*) > 1 ORDER BY v DESC"],
        ["SELECT id, bal FROM acct ORDER BY bal DESC, id LIMIT 5"],
        ["SELECT id, bal FROM acct ORDER BY bal, id DESC LIMIT 7 OFFSET 3"],
        ["SELECT id, owner FROM acct WHERE owner = 'ALICE' ORDER BY id"],
        ["SELECT owner, bal FROM acct WHERE owner > 'b' AND bal BETWEEN 10 AND 60 ORDER BY owner, bal DESC"],
        ["SELECT a, b, payload FROM kv WHERE a = 'y' ORDER BY payload DESC, b"],
        ["SELECT a, count(*), group_concat(b, '|') FROM (SELECT a, b FROM kv ORDER BY a, b) GROUP BY a ORDER BY a"],
        ["SELECT acct.id, ev.k, ev.r FROM acct JOIN ev ON acct.id = ev.v * 3 ORDER BY acct.id, ev.k"],
        ["SELECT e.k, a.owner FROM ev e LEFT JOIN acct a ON a.id = e.v WHERE e.k IS NOT NULL", "rowsort"],
        ["SELECT k FROM ev WHERE k IS NULL", "rowsort"],
        ["SELECT k, v FROM ev WHERE k IN ('k1', 'k7', 'nope') ORDER BY k"],
        ["SELECT (SELECT max(bal) FROM acct) - (SELECT min(v) FROM ev)"],
        ["SELECT DISTINCT owner FROM acct ORDER BY owner"],
        // 途中桁溢れの有無は SQLite では走査順依存のため、端点 2 行だけで型と値を見る (D∞ は全体和で判定)。total/avg の値は補償和の欠如で SQLite と異なる (test/open/real-sum-placement.test.ts)。
        ["SELECT sum(bal), typeof(sum(bal)), typeof(total(bal)), typeof(avg(bal)) FROM acct WHERE owner IN ('eve', 'frank')"],
      ];
      for (const [q, sort] of queries) await s(q, sort);
      // 以降の合計で途中桁溢れ (SQLite では走査順依存) を起こさないよう端点行を消す。
      await s("DELETE FROM acct WHERE owner IN ('eve', 'frank') RETURNING owner, bal", "rowsort");

      // UPSERT / OR REPLACE / RETURNING
      // 複数の一意制約が同じ行と衝突する場合に対象 (k, r) を優先する規則は既知欠陥 (test/open/upsert-target-priority.test.ts)。
      await s("INSERT INTO ev (k, v, r) VALUES ('k1', 5, 9.5) ON CONFLICT(k) DO UPDATE SET v = v + excluded.v, r = excluded.r RETURNING k, v, r");
      await s("INSERT INTO ev (k, v, r) VALUES ('k4', 1, 0.5) ON CONFLICT DO NOTHING RETURNING k");
      await s("INSERT INTO ev (k, v, r) VALUES ('new', 1, 0.5) ON CONFLICT(k) DO UPDATE SET v = -1 RETURNING k, v");
      await s("INSERT OR REPLACE INTO acct (id, owner, bal) VALUES (3, 'replaced', 1), (999, 'new', 2) RETURNING id, owner, bal");
      await s("INSERT OR IGNORE INTO acct (id, owner) VALUES (6, 'ignored')");
      await s("UPDATE acct SET bal = bal + 1 WHERE owner = 'bob' RETURNING id, bal", "rowsort");
      await s("DELETE FROM kv WHERE b % 4 = 1 RETURNING a, b", "rowsort");
      await s("UPDATE ev SET k = 'k2' WHERE k = 'k3'"); // UNIQUE(k, r) は r が異なるため衝突しない
      await s("UPDATE OR REPLACE kv SET b = b + 1 WHERE a = 'z' AND b < 10");

      // 明示取引: SAVEPOINT / ROLLBACK TO / 文単位ロールバック / COMMIT と ROLLBACK
      await s("BEGIN");
      await s("UPDATE acct SET bal = bal - 10 WHERE id = 9");
      await s("SAVEPOINT s1");
      await s("UPDATE acct SET bal = bal + 1000 WHERE id = 12");
      await s("INSERT INTO acct (id, owner) VALUES (9, 'dup')"); // 主キー重複 → 文単位ロールバックのみ
      await s("ROLLBACK TO s1");
      await s("INSERT INTO acct (id, owner, bal) VALUES (5000, 'tx', 77)");
      await s("SELECT id, bal FROM acct WHERE id IN (9, 12, 5000) ORDER BY id");
      await s("RELEASE s1");
      await s("COMMIT");
      await s("BEGIN");
      await s("DELETE FROM acct WHERE id < 50");
      await s("SELECT count(*) FROM acct");
      await s("ROLLBACK");

      // DDL: ADD COLUMN (旧行補完)・RENAME TO・DROP INDEX・DROP TABLE と再作成 (新 tableId)
      await s("ALTER TABLE acct ADD COLUMN tier TEXT NOT NULL DEFAULT 'std'");
      await s("INSERT INTO acct (owner, tier) VALUES ('gina', 'gold')");
      await s("ALTER TABLE kv RENAME TO kv2");
      await s("SELECT * FROM kv");
      await s("DROP INDEX acct_owner");
      await s("DROP INDEX acct_owner");
      await s("DROP TABLE ev");
      await s("CREATE TABLE ev (k TEXT PRIMARY KEY, n INTEGER) WITHOUT ROWID");
      await s("INSERT INTO ev VALUES ('z', 1), ('a', 2)");

      for (const [q, sort] of [
        ["SELECT id, owner, bal, tier, note FROM acct ORDER BY id"],
        ["SELECT tier, count(*), sum(bal) FROM acct GROUP BY tier ORDER BY tier"],
        ["SELECT a, b, payload FROM kv2 ORDER BY a, b"],
        ["SELECT * FROM ev ORDER BY k"],
        ["SELECT count(*) FROM acct a JOIN kv2 k ON a.id = k.b"],
      ] as [string, ("rowsort" | "nosort")?][])
        await s(q, sort);

      expect(env.queries).toBeGreaterThan(190);
      // 8 Region でも全 Region へ実際に Coprocessor が届いている。
      const eight = env.clusters[2]!;
      for (let r = 0; r < 8; r++)
        expect(eight.trace.some((t) => t.endsWith(`r${r} execCoprocessor `)), `r${r}`).toBe(true);
    } finally {
      env.close();
    }
  });

  it("大きな表の部分/最終集約・TopN・HashJoin が多段 resumeKey ページングでも全配置で一致する", async () => {
    const env = new PlacementEnv();
    try {
      await env.step("CREATE TABLE f (id INTEGER PRIMARY KEY, g INTEGER, x REAL, s TEXT)");
      await env.step("CREATE TABLE d (g INTEGER PRIMARY KEY, label TEXT)");
      for (let g = 0; g < 12; g++) await env.step("INSERT INTO d VALUES (?, ?)", { params: [sqlInt(BigInt(g)), sqlText("g" + g)] });
      // 1 文で 300 行を投入。
      await env.step(`INSERT INTO f (id, g, x, s) VALUES ${valuesOf(300, (i) => `${i}, ${i % 13}, ${i * 0.25}, 's${i % 7}'`)}`);
      for (const q of [
        "SELECT g, count(*), sum(id), sum(x), min(s), max(s), avg(x) FROM f GROUP BY g ORDER BY g",
        "SELECT count(*), sum(id), total(x) FROM f WHERE s <> 's3'",
        "SELECT id, x FROM f ORDER BY x DESC, id LIMIT 10",
        "SELECT d.label, count(*), sum(f.x) FROM f JOIN d ON f.g = d.g GROUP BY d.label ORDER BY d.label",
        "SELECT f.g, d.label FROM f LEFT JOIN d ON f.g = d.g WHERE f.id % 50 = 0 ORDER BY f.id",
        "SELECT s, count(DISTINCT g) FROM f GROUP BY s ORDER BY s",
      ])
        await env.step(q);
    } finally {
      env.close();
    }
  });
});

// ---------------------------------------------------------------------------
// 3. セッション・DDL 結合契約
// ---------------------------------------------------------------------------

describe("セッションと DDL の結合契約", () => {
  it("Session A が Region 1+2 にまたがって確定した直後、別クライアントの Session B が必ずその状態を読む", async () => {
    const c = cluster(4, { seed: 7, maxDelayMs: 4 });
    try {
      const admin = new SqlEngine(c.newClient());
      await c.run(admin.run("CREATE TABLE acc (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)"));
      await c.run(admin.run(`INSERT INTO acc (id, v) VALUES ${valuesOf(64, (i) => `${i}, 0`)}`));
      const ids = (r: string) =>
        Array.from({ length: 64 }, (_, i) => BigInt(i + 1)).filter((id) => regionOfIntPk(c, "acc", id) === r);
      const onR1 = ids("r1"),
        onR2 = ids("r2");
      expect(onR1.length).toBeGreaterThan(2);
      expect(onR2.length).toBeGreaterThan(2);

      for (let round = 1; round <= 12; round++) {
        const a = new SqlEngine(c.newClient());
        const b = new SqlEngine(c.newClient()); // 因果トークン (lastCommitTs) を持たない新規セッション
        const x = onR1[round % onR1.length]!,
          y = onR2[round % onR2.length]!;
        const before = c.trace.length;
        await c.run(
          (async () => {
            await a.run("BEGIN");
            await a.run("UPDATE acc SET v = ? WHERE id = ?", [sqlInt(BigInt(round)), sqlInt(x)]);
            await a.run("UPDATE acc SET v = ? WHERE id = ?", [sqlInt(BigInt(-round)), sqlInt(y)]);
            await a.run("COMMIT");
          })(),
        );
        expect(c.trace.slice(before).some((t) => t.includes(" prepare2pc "))).toBe(true);
        const seen = await c.run(b.run("SELECT id, v FROM acc WHERE id IN (?, ?) ORDER BY id", [sqlInt(x), sqlInt(y)]));
        const expected = [
          [sqlInt(x), sqlInt(BigInt(round))],
          [sqlInt(y), sqlInt(BigInt(-round))],
        ].sort((p, q) => (p[0]!.value < q[0]!.value ? -1 : 1));
        expect(seen.rows).toEqual(expected);
        const total = await c.run(b.run("SELECT sum(v), count(*) FROM acc"));
        expect(total.rows).toEqual([[sqlInt(0n), sqlInt(64n)]]);
      }
    } finally {
      c.close();
    }
  });

  /** begin() 直後に別セッションの DDL を一度だけ割り込ませ、取引を確実に古い epoch にする。 */
  class DdlInjectingClient implements TxnClient {
    begins = 0;
    staleSeen = 0;
    pending: CatalogDdlMutation[] = [];
    constructor(
      private readonly inner: TxnClient,
      private readonly ddl: TxnClient,
    ) {}
    getCatalog() {
      return this.inner.getCatalog();
    }
    executeDdl(op: CatalogDdlMutation) {
      return this.inner.executeDdl(op);
    }
    async begin(opts?: Parameters<TxnClient["begin"]>[0]): Promise<TxnHandle> {
      this.begins++;
      const handle = await this.inner.begin(opts);
      const op = this.pending.shift();
      if (op) await this.ddl.executeDdl(op);
      return handle;
    }
  }
  const addColumn = (tableName: string, name: string): CatalogDdlMutation => ({
    kind: "add_column",
    tableName,
    column: { name, declaredType: "INTEGER", affinity: "INTEGER", collation: "BINARY", notNull: false, defaultValue: null },
  });

  it("autocommit 文は DDL epoch 更新で StaleSchemaError を受けても再取得・再束縛して成功し、明示取引は利用者へ返す", async () => {
    const c = cluster(4);
    try {
      const inj = new DdlInjectingClient(c.newClient(), c.newClient());
      const engine = new SqlEngine(inj);
      await engine.run("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)");
      await engine.run("CREATE TABLE other (id INTEGER PRIMARY KEY)");
      await engine.run("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')");

      // autocommit 読取: 1 回目の begin が古い epoch になる → 再試行で 2 回目の begin が成功する。
      const epoch0 = (await c.client.getCatalog()).schemaEpoch;
      inj.pending.push(addColumn("other", "c1"));
      let begins = inj.begins;
      const read = await engine.run("SELECT id, v FROM t ORDER BY id");
      expect(read.rows.map((r) => r[1])).toEqual([sqlText("a"), sqlText("b"), sqlText("c")]);
      expect(inj.begins - begins).toBe(2);
      expect((await c.client.getCatalog()).schemaEpoch).toBe(epoch0 + 1);

      // autocommit 書込: 同じ表に列を足す DDL が割り込んでも、再束縛後の新しい形で書かれる。
      inj.pending.push(addColumn("t", "extra"));
      begins = inj.begins;
      await engine.run("INSERT INTO t (id, v) VALUES (4, 'd')");
      expect(inj.begins - begins).toBe(2);
      expect((await engine.run("SELECT id, v, extra FROM t ORDER BY id")).rows).toEqual([
        [sqlInt(1n), sqlText("a"), null],
        [sqlInt(2n), sqlText("b"), null],
        [sqlInt(3n), sqlText("c"), null],
        [sqlInt(4n), sqlText("d"), null],
      ]);

      // 明示取引: BEGIN 後の DDL は取引の epoch を古くし、文または COMMIT が失敗して何も適用しない。
      inj.pending.push(addColumn("other", "c2"));
      await engine.run("BEGIN");
      await expect(engine.run("UPDATE t SET v = 'zz' WHERE id = 1")).rejects.toThrow(StaleSchemaError);
      await engine.run("ROLLBACK");
      // 文が成功した後に DDL が確定した場合は COMMIT が epoch 柵で拒否される。
      await engine.run("BEGIN");
      await engine.run("INSERT INTO t (id, v) VALUES (10, 'x')");
      await c.newClient().executeDdl(addColumn("other", "c3"));
      await expect(engine.run("COMMIT")).rejects.toThrow(StaleSchemaError);
      await engine.run("ROLLBACK"); // 確定失敗後の定型 ROLLBACK は受理される
      expect((await engine.run("SELECT count(*) FROM t WHERE id = 10")).rows).toEqual([[sqlInt(0n)]]);
      expect((await engine.run("SELECT v FROM t WHERE id = 1")).rows).toEqual([[sqlText("a")]]);
      // 取引を最初からやり直せば成功する。
      await engine.run("BEGIN");
      await engine.run("UPDATE t SET v = 'zz' WHERE id = 1");
      await engine.run("COMMIT");
      expect((await engine.run("SELECT v FROM t WHERE id = 1")).rows).toEqual([[sqlText("zz")]]);
    } finally {
      c.close();
    }
  });

  // hidden rowid 表への明示 rowid 挿入 (`INSERT INTO h (rowid, v)`) は Binder が受理しない既知欠陥
  // (test/open/hidden-rowid-explicit-insert.test.ts)。ここでは hidden rowid の自動採番と IPK の明示値を混ぜる。
  it("明示 IPK の後の自動採番は Region をまたいでも衝突せず、SQLite と同じ値を採る (IPK / hidden rowid)", async () => {
    const env = new PlacementEnv();
    try {
      await env.step("CREATE TABLE p (id INTEGER PRIMARY KEY, v TEXT)");
      await env.step("CREATE TABLE h (v TEXT)");
      // 明示値は異なる Region に散る大小の整数。各文は autocommit で確定する。
      for (const id of [7n, 1000n, 3n, 65537n, 42n]) {
        await env.step("INSERT INTO p (id, v) VALUES (?, 'explicit')", { params: [sqlInt(id)] });
        await env.step("INSERT INTO p (v) VALUES ('auto')");
        await env.step("INSERT INTO h (v) VALUES ('auto')");
      }
      await env.step(`INSERT INTO p (v) VALUES ${valuesOf(20, () => "'bulk'")}`);
      await env.step(`INSERT INTO h (v) VALUES ${valuesOf(20, () => "'bulk'")}`);
      await env.step("SELECT id, v FROM p ORDER BY id");
      await env.step("SELECT rowid, v FROM h ORDER BY rowid");
      await env.step("SELECT count(*), count(DISTINCT id), max(id) FROM p");
      await env.step("SELECT count(*), count(DISTINCT rowid), max(rowid) FROM h");
      // 4 Region と 8 Region で実際に複数 Region へ散っていること。
      for (const c of env.clusters.slice(1)) {
        const regions = new Set(
          (await new SqlEngine(c.client).run("SELECT id FROM p")).rows.map((r) =>
            regionOfIntPk(c, "p", (r[0] as { value: bigint }).value),
          ),
        );
        expect(regions.size).toBeGreaterThan(2);
      }
    } finally {
      env.close();
    }
  });
});
