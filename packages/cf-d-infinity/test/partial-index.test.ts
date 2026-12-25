// 部分索引 (`CREATE [UNIQUE] INDEX ... WHERE` および `ON CONFLICT (...) WHERE`) の検証スイート。
//
// 検証範囲:
// - `node:sqlite` vs D∞ (1 Region) vs D∞ (4 Regions, `splitTables`) の配置等価と `PRAGMA index_list`
// - P0-1 / S2a-1: `PredicateEvalError` によるオンライン DDL 取消・後続復旧・公開前 `oldSlots` 保護
// - 述語には、行の値だけで決まる式なら何でも書ける。書けない式は SQLite と同じ文言で断る
// - P0-2: 古いカタログ借用中の `DROP/CREATE` 表再作成に対する自動確定・明示取引内（再実行含む）の `tableId` 検証
// - P1-1 / 再チェック P2: `ON CONFLICT` ターゲット照合（3 種 `rowidMode`、非部分での `WHERE` 無視、作成順、`COLLATE` 行列、`0.0` vs `-0.0`、`?`）
// - P1-3 / P1-2: Q4/Q5 新規 red 5 変種の決定的反例順序テスト (`docs/model-coverage.md` 対応)
// - P1-4: `InMemTxnClient` の部分索引整合
// - P2-6: `SELECT ... WHERE <述語>` と物理索引エントリの独立照合
// - P3-10: オンライン部分一意索引作成中の乱択 `p` 反転並行 DML

import { afterEach, describe, expect, it } from "vitest";
import { decodeRow } from "../src/codec/row";
import type { CatalogDdlMutation, SchemaState } from "../src/contracts/phase1";
import {
  ConflictError,
  ConstraintError,
  SnapshotTooOldError,
  StaleSchemaError,
} from "../src/errors";
import { SqlEngine } from "../src/exec/engine";
import type { UniqueBackfillBatch } from "../src/region/region-kernel";
import { sleep } from "../src/runtime";
import type { BoundExpr } from "../src/sql/expr-ir";
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import { expectSameEverywhere } from "./oracle/placement-diff";
import { randomWrite, rowExprGen, seedRange } from "./oracle/random-row-exprs";
import { SqliteOracle, compareStrictResults } from "./oracle/sqlite-oracle";
import { actualIndexEntries, indexDiff, strayEntries } from "./sim/ddl-oracles";
import { cluster, int, json, worker, wrapped, type Cluster, type Options } from "./sim/ddl-workload";
import { InMemTxnClient } from "./sim/inmem-txn";
import { SeededRng } from "./sim/virtual-runtime";

const openClusters: Cluster[] = [];
const openOracles: SqliteOracle[] = [];

afterEach(() => {
  while (openClusters.length) openClusters.pop()!.close();
  while (openOracles.length) openOracles.pop()!.close();
});

function makeCluster(opts: Options = {}) {
  const created = cluster(opts);
  openClusters.push(created.c);
  return created;
}

function makeOracle() {
  const o = new SqliteOracle();
  openOracles.push(o);
  return o;
}

function builder(
  c: Cluster,
  hooks: Partial<Record<SchemaState | "install", (batch?: UniqueBackfillBatch) => Promise<unknown>>>,
) {
  const fired = new Set<string>();
  const fire = async (at: SchemaState | "install", batch?: UniqueBackfillBatch) => {
    if (fired.has(at)) return;
    fired.add(at);
    await hooks[at]?.(batch);
  };
  return wrapped(c, async (method, args, send) => {
    if (method === "applyUniqueBackfillBatch") await fire("install", args[1] as UniqueBackfillBatch);
    const result = await send();
    if (method === "advanceOnlineDdl") await fire(c.meta.onlineDdl(args[0] as string)!.state);
    return result;
  });
}

type StepOutcome =
  | { readonly ok: true; readonly columns: string[]; readonly rows: SqlValue[][] }
  | { readonly ok: false; readonly message: string };

async function execOutcome(run: () => Promise<{ columns: string[]; rows: SqlValue[][] }> | { columns: string[]; rows: SqlValue[][] }): Promise<StepOutcome> {
  try {
    const r = await run();
    return { ok: true, columns: r.columns, rows: r.rows };
  } catch (e) {
    return { ok: false, message: e instanceof Error ? e.message : String(e) };
  }
}

function assertParity(label: string, sql: string, oracle: StepOutcome, dinf: StepOutcome) {
  if (dinf.ok !== oracle.ok) {
    expect.fail(`${label}: ${sql}\n  oracle=${json(oracle)}\n  dinf=${json(dinf)}`);
  }
  if (oracle.ok && dinf.ok && (oracle.columns.length > 0 || dinf.columns.length > 0)) {
    const cmp = compareStrictResults(
      { columns: oracle.columns, rows: oracle.rows },
      { columns: dinf.columns, rows: dinf.rows },
    );
    expect(cmp.ok, `${label}: ${sql}\n  ${cmp.diff ?? ""}`).toBe(true);
  }
}

async function runTriad(label: string, stmts: readonly string[]) {
  const oracle = makeOracle();
  const { c: c1, watch: w1 } = makeCluster({ seed: 11, regions: 1 });
  const { c: c4, watch: w4 } = makeCluster({ seed: 12, regions: 4, splitTables: [1, 2, 3, 4] });
  const e1 = worker(c1);
  const e4 = worker(c4);

  for (const sql of stmts) {
    const ro = await execOutcome(() => oracle.run(sql));
    const r1 = await c1.run(execOutcome(() => e1.run(sql)));
    const r4 = await c4.run(execOutcome(() => e4.run(sql)));
    assertParity(`${label} [1R]`, sql, ro, r1);
    assertParity(`${label} [4R]`, sql, ro, r4);
  }
  expect(w1.violations).toEqual([]);
  expect(w4.violations).toEqual([]);
  return { c1, c4, e1, e4 };
}

describe("partial-index", () => {
  it("node:sqlite と 1/4 Region で部分一意・非一意・remake-rebabel 述語・UPDATE 4 パターン・ADD COLUMN・staged DDL が一致する", async () => {
    const { c4, e4 } = await runTriad("core", [
      "CREATE TABLE jobs (id INTEGER PRIMARY KEY, paper_id TEXT NOT NULL, status TEXT NOT NULL, note TEXT)",
      "CREATE UNIQUE INDEX jobs_active_idx ON jobs (paper_id) WHERE status IN ('queued', 'running')",
      "INSERT INTO jobs VALUES (1, 'p1', 'queued', 'a')",
      "INSERT INTO jobs VALUES (2, 'p1', 'completed', 'b')",
      "INSERT INTO jobs VALUES (3, 'p1', 'completed', 'c')",
      "INSERT INTO jobs VALUES (4, 'p1', 'running', 'dup-active')",
      "INSERT INTO jobs VALUES (5, 'p1', 'failed', 'd') ON CONFLICT (paper_id) WHERE status IN ('queued', 'running') DO UPDATE SET note = 'should-not-hit'",
      "INSERT INTO jobs VALUES (6, 'p1', 'running', 'upsert') ON CONFLICT (paper_id) WHERE status IN ('queued', 'running') DO UPDATE SET note = excluded.note",
      "INSERT INTO jobs VALUES (7, 'p2', 'queued', 'ok') ON CONFLICT (paper_id) WHERE status IN ('queued', 'running') DO NOTHING",
      "INSERT INTO jobs VALUES (8, 'p2', 'running', 'skip') ON CONFLICT (paper_id) WHERE status IN ('queued', 'running') DO NOTHING",
      // ターゲットなし catch-all は部分一意索引に効く
      "INSERT INTO jobs VALUES (9, 'p2', 'queued', 'catch') ON CONFLICT DO NOTHING",
      // INSERT OR REPLACE は競合する p=true 行だけを置き換える
      "INSERT OR REPLACE INTO jobs VALUES (10, 'p2', 'running', 'replaced')",
      // UPDATE 4 パターン: false->false, false->true (衝突), true->false (解放), false->true (再取得), true->true (rekey)
      "UPDATE jobs SET status = 'failed' WHERE id = 2",
      "UPDATE jobs SET status = 'running' WHERE id = 3",
      "UPDATE jobs SET status = 'completed' WHERE id = 1",
      "UPDATE jobs SET status = 'queued' WHERE id = 3",
      "UPDATE jobs SET paper_id = 'p3' WHERE id = 3",
      // WHERE なしターゲットは部分一意索引のみでは不一致
      "INSERT INTO jobs VALUES (11, 'p3', 'queued', 'x') ON CONFLICT (paper_id) DO NOTHING",
      "SELECT id, paper_id, status, note FROM jobs ORDER BY id",
      "PRAGMA index_list(jobs)",
      // DELETE と DROP INDEX
      "DELETE FROM jobs WHERE id = 3",
      "INSERT INTO jobs VALUES (12, 'p3', 'queued', 'reused')",
      "SELECT id, paper_id, status, note FROM jobs ORDER BY id",
      // remake-rebabel 残りの述語形 (is_current, kind='referral', IS NOT NULL, unary -/+, COLLATE, NULL)
      "CREATE TABLE billing (owner_id TEXT NOT NULL PRIMARY KEY, stripe_customer_id TEXT, rank INTEGER NOT NULL)",
      "CREATE INDEX billing_stripe_idx ON billing (stripe_customer_id) WHERE stripe_customer_id IS NOT NULL",
      "INSERT INTO billing VALUES ('o1', NULL, -1), ('o2', 'cus_1', 0), ('o3', NULL, 2)",
      "CREATE UNIQUE INDEX billing_neg_idx ON billing (rank) WHERE rank > -1",
      "INSERT INTO billing VALUES ('o4', NULL, -1)",
      "INSERT INTO billing VALUES ('o5', NULL, 0)",
      "PRAGMA index_list(billing)",
      "CREATE TABLE grants (id TEXT NOT NULL PRIMARY KEY, referred_owner_id TEXT, kind TEXT NOT NULL, active INTEGER NOT NULL DEFAULT 1)",
      "CREATE UNIQUE INDEX grants_ref_idx ON grants (referred_owner_id) WHERE kind = 'referral'",
      "INSERT INTO grants VALUES ('g1', 'u1', 'signup', 1), ('g2', 'u1', 'signup', 1), ('g3', NULL, 'referral', 1), ('g4', NULL, 'referral', 1)",
      "INSERT INTO grants VALUES ('g5', 'u1', 'referral', 1)",
      "INSERT INTO grants VALUES ('g6', 'u1', 'referral', 1)",
      // ADD COLUMN の既定値を参照する部分索引 + 取引内 staged DDL (ロールバックと確定)
      "ALTER TABLE grants ADD COLUMN is_current INTEGER NOT NULL DEFAULT 0",
      "BEGIN",
      "CREATE UNIQUE INDEX grants_cur_idx ON grants (referred_owner_id) WHERE is_current = 1",
      "INSERT INTO grants VALUES ('g7', 'u2', 'manual', 1, 1)",
      "INSERT INTO grants VALUES ('g8', 'u2', 'manual', 1, 1)",
      "ROLLBACK",
      "BEGIN",
      "CREATE UNIQUE INDEX grants_cur_idx ON grants (referred_owner_id) WHERE is_current",
      "INSERT INTO grants VALUES ('g7', 'u2', 'manual', 1, 1)",
      "INSERT INTO grants VALUES ('g8', 'u2', 'manual', 1, 0)",
      "COMMIT",
      "INSERT INTO grants VALUES ('g9', 'u2', 'manual', 1, 1)",
      "SELECT id, referred_owner_id, kind, is_current FROM grants ORDER BY id",
      // COLLATE を含む述語
      "CREATE TABLE tags (id INTEGER PRIMARY KEY, k TEXT, s TEXT)",
      "CREATE UNIQUE INDEX tags_ci ON tags (k) WHERE s = 'active' COLLATE NOCASE",
      "INSERT INTO tags VALUES (1, 'x', 'ACTIVE')",
      "INSERT INTO tags VALUES (2, 'x', 'active')",
      "INSERT INTO tags VALUES (3, 'x', 'inactive')",
      "SELECT id, k, s FROM tags ORDER BY id",
    ]);

    // P2-6: 独立照合 — `SELECT ... WHERE <述語>` の結果と物理索引エントリを突き合わせる。
    const activeRows = await c4.run(
      e4.run("SELECT paper_id, id FROM jobs WHERE status IN ('queued', 'running') ORDER BY id"),
    );
    const activeEntries = actualIndexEntries(c4, "jobs", "jobs_active_idx");
    const decodedFromIndex = [...activeEntries.values()]
      .map((vHex) => decodeRow(Buffer.from(vHex, "hex")))
      .sort((a, b) => Number(int(a[1]) - int(b[1])));
    expect(decodedFromIndex).toEqual(activeRows.rows);
    expect(indexDiff(c4, "jobs", "jobs_active_idx")).toEqual({ entries: activeRows.rows.length, missing: 0, orphans: 0 });

    const nonNullBilling = await c4.run(
      e4.run("SELECT COUNT(*) FROM billing WHERE stripe_customer_id IS NOT NULL"),
    );
    expect(actualIndexEntries(c4, "billing", "billing_stripe_idx").size).toBe(Number(int(nonNullBilling.rows[0]![0])));

    // DROP INDEX で物理エントリが完全に掃除されること。
    await c4.run(e4.run("DROP INDEX jobs_active_idx"));
    expect(strayEntries(c4)).toBe(0);
  });

  it("ON CONFLICT ターゲット照合が node:sqlite と一致する (P1-1: 3 種 rowidMode・作成順・COLLATE 2x3 + IPK・-0.0・?)", async () => {
    await runTriad("on-conflict-pk-and-order", [
      // 非部分 PK (ipk / hidden_rowid / without_rowid) と通常 UNIQUE は WHERE を無視する
      "CREATE TABLE tipk (id INTEGER PRIMARY KEY, a INT, b INT)",
      "INSERT INTO tipk VALUES (1, 10, 0)",
      "INSERT INTO tipk VALUES (1, 20, 0) ON CONFLICT (id) WHERE b > 0 DO UPDATE SET a = excluded.a",
      "SELECT * FROM tipk ORDER BY id",

      "CREATE TABLE twr (id INT PRIMARY KEY, a INT, b INT) WITHOUT ROWID",
      "INSERT INTO twr VALUES (1, 10, 0)",
      "INSERT INTO twr VALUES (1, 20, 0) ON CONFLICT (id) WHERE b > 0 DO UPDATE SET a = excluded.a",
      "SELECT * FROM twr ORDER BY id",

      "CREATE TABLE tfull (id INTEGER PRIMARY KEY, a INT UNIQUE, b INT)",
      "INSERT INTO tfull VALUES (1, 10, 0)",
      "INSERT INTO tfull VALUES (2, 10, 0) ON CONFLICT (a) WHERE b > 0 DO UPDATE SET b = 99",
      "SELECT * FROM tfull ORDER BY id",

      // 部分 -> 完全: 新しい完全索引に結び付き b=0 でも更新される
      "CREATE TABLE tpf (id INTEGER PRIMARY KEY, a INT, b INT)",
      "CREATE UNIQUE INDEX tpf_p ON tpf (a) WHERE b = 1",
      "CREATE UNIQUE INDEX tpf_f ON tpf (a)",
      "INSERT INTO tpf VALUES (1, 10, 0)",
      "INSERT INTO tpf VALUES (2, 10, 0) ON CONFLICT (a) WHERE b = 1 DO UPDATE SET b = 2",
      "SELECT * FROM tpf ORDER BY id",

      // 完全 -> 部分: 新しい部分索引に結び付くため b=0 は完全索引で失敗、2 句並べれば 2 句目で更新
      "CREATE TABLE tfp (id INTEGER PRIMARY KEY, a INT, b INT)",
      "CREATE UNIQUE INDEX tfp_f ON tfp (a)",
      "CREATE UNIQUE INDEX tfp_p ON tfp (a) WHERE b = 1",
      "INSERT INTO tfp VALUES (1, 10, 0)",
      "INSERT INTO tfp VALUES (2, 10, 0) ON CONFLICT (a) WHERE b = 1 DO UPDATE SET b = 2",
      "INSERT INTO tfp VALUES (2, 10, 0) ON CONFLICT (a) WHERE b = 1 DO UPDATE SET b = 2 ON CONFLICT (a) DO UPDATE SET b = 3",
      "SELECT * FROM tfp ORDER BY id",

      // PK と同列に後作り部分索引: INTEGER PK は PK 優先、TEXT PK (hidden_rowid) と WITHOUT ROWID は後作り部分索引優先
      "CREATE TABLE pipk (id INTEGER PRIMARY KEY, b INT)",
      "CREATE UNIQUE INDEX pipk_p ON pipk (id) WHERE b = 1",
      "INSERT INTO pipk VALUES (1, 0)",
      "INSERT INTO pipk VALUES (1, 0) ON CONFLICT (id) WHERE b = 1 DO UPDATE SET b = 9",
      "SELECT * FROM pipk ORDER BY id",

      "CREATE TABLE ptxt (id TEXT PRIMARY KEY, b INT)",
      "CREATE UNIQUE INDEX ptxt_p ON ptxt (id) WHERE b = 1",
      "INSERT INTO ptxt VALUES ('x', 0)",
      "INSERT INTO ptxt VALUES ('x', 0) ON CONFLICT (id) WHERE b = 1 DO UPDATE SET b = 9",
      "SELECT * FROM ptxt ORDER BY id",

      "CREATE TABLE pwr (id INT PRIMARY KEY, b INT) WITHOUT ROWID",
      "CREATE UNIQUE INDEX pwr_p ON pwr (id) WHERE b = 1",
      "INSERT INTO pwr VALUES (1, 0)",
      "INSERT INTO pwr VALUES (1, 0) ON CONFLICT (id) WHERE b = 1 DO UPDATE SET b = 9",
      "SELECT * FROM pwr ORDER BY id",

      // 0.0 vs -0.0 不一致、ON CONFLICT WHERE 構文エラー
      "CREATE TABLE treal (id INTEGER PRIMARY KEY, a INT, b REAL)",
      "CREATE UNIQUE INDEX treal_p ON treal (a) WHERE b = 0.0",
      "INSERT INTO treal VALUES (1, 10, 0.0)",
      "INSERT INTO treal VALUES (2, 10, 0.0) ON CONFLICT (a) WHERE b = -0.0 DO NOTHING",
      "INSERT INTO treal VALUES (2, 10, 0.0) ON CONFLICT WHERE b = 0.0 DO NOTHING",

      // COLLATE 2 通り (NOCASE->BINARY / BINARY->NOCASE) x 3 通り (なし / NOCASE / BINARY) + IPK
      "CREATE TABLE c_nb (id INTEGER PRIMARY KEY, a TEXT, c INT)",
      "CREATE UNIQUE INDEX c_nb_nc ON c_nb (a COLLATE NOCASE)",
      "CREATE UNIQUE INDEX c_nb_bi ON c_nb (a COLLATE BINARY)",
      "INSERT INTO c_nb VALUES (1, 'a', 1)",
      "INSERT INTO c_nb VALUES (2, 'A', 2) ON CONFLICT (a) DO UPDATE SET c = 10",
      "INSERT INTO c_nb VALUES (2, 'A', 2) ON CONFLICT (a COLLATE NOCASE) DO UPDATE SET c = 20",
      "INSERT INTO c_nb VALUES (3, 'a', 3) ON CONFLICT (a COLLATE BINARY) DO UPDATE SET c = 30",
      "INSERT INTO c_nb VALUES (4, 'A', 4) ON CONFLICT (a COLLATE BINARY) DO UPDATE SET c = 40",
      "SELECT * FROM c_nb ORDER BY id",

      "CREATE TABLE c_bn (id INTEGER PRIMARY KEY, a TEXT, c INT)",
      "CREATE UNIQUE INDEX c_bn_bi ON c_bn (a COLLATE BINARY)",
      "CREATE UNIQUE INDEX c_bn_nc ON c_bn (a COLLATE NOCASE)",
      "INSERT INTO c_bn VALUES (1, 'a', 1)",
      "INSERT INTO c_bn VALUES (2, 'A', 2) ON CONFLICT (a) DO UPDATE SET c = 10",
      "INSERT INTO c_bn VALUES (3, 'A', 3) ON CONFLICT (a COLLATE NOCASE) DO UPDATE SET c = 20",
      "INSERT INTO c_bn VALUES (4, 'a', 4) ON CONFLICT (a COLLATE BINARY) DO UPDATE SET c = 30",
      "SELECT * FROM c_bn ORDER BY id",

      // INTEGER PRIMARY KEY に明示 COLLATE は does not match
      "CREATE TABLE c_ipk (id INTEGER PRIMARY KEY, v INT)",
      "INSERT INTO c_ipk VALUES (1, 1)",
      "INSERT INTO c_ipk VALUES (1, 2) ON CONFLICT (id COLLATE BINARY) DO UPDATE SET v = 9",
      "INSERT INTO c_ipk VALUES (1, 2) ON CONFLICT (id COLLATE NOCASE) DO UPDATE SET v = 9",
    ]);

    // バインド引数 ? は部分索引の定数述語と一致しない
    const { c } = makeCluster({ seed: 13, regions: 2 });
    const e = worker(c);
    await c.run(e.run("CREATE TABLE tp (id INTEGER PRIMARY KEY, a INT, b INT)"));
    await c.run(e.run("CREATE UNIQUE INDEX tp_p ON tp (a) WHERE b = 1"));
    await expect(
      c.run(e.run("INSERT INTO tp VALUES (1, 10, 1) ON CONFLICT (a) WHERE b = ? DO NOTHING", [sqlInt(1n)])),
    ).rejects.toThrow("ON CONFLICT clause does not match any PRIMARY KEY or UNIQUE constraint");
  });

  it("述語に関数・LIKE・CAST・CASE・演算・rowid を書け、書けない式は SQLite と同じ文言で断る", async () => {
    await expectSameEverywhere(
      [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INT, s TEXT)",
        "CREATE TABLE h (a INT, s TEXT)",
        "CREATE TABLE w (id INT PRIMARY KEY, a INT) WITHOUT ROWID",
        ...[
          "a = ?", "a = (SELECT 1)", "EXISTS (SELECT 1)", "a IN (SELECT a FROM t)", "a IN t", "count(a) > 0", "row_number() OVER () = 1",
          "random() > 0", "s = current_timestamp", "sqlite_version() = s", "abs(a, 1) > 0", "nosuch(a)", "nosuch > 1",
        ].map((p) => `CREATE INDEX bad ON t (a) WHERE ${p}`),
        "CREATE INDEX bad ON w (a) WHERE rowid > 1",
        "CREATE UNIQUE INDEX t1 ON t (a) WHERE s LIKE 'q%' AND length(s) > 2",
        "CREATE UNIQUE INDEX t2 ON t (s) WHERE rowid > 100",
        "CREATE UNIQUE INDEX t3 ON t (a) WHERE CASE WHEN CAST(a AS TEXT) || 'x' = '7x' THEN 1 ELSE 0 END",
        "CREATE UNIQUE INDEX t4 ON t (a + 0) WHERE main.t.a & 8 AND s ->> '$.on'",
        "CREATE UNIQUE INDEX h1 ON h (a) WHERE rowid % 2 = 1",
        "INSERT INTO t VALUES (1, 1, 'qq'), (2, 1, 'qq'), (3, 1, 'qqq')", "INSERT INTO t VALUES (4, 1, 'QQQQ')",
        "UPDATE t SET s = 'q12' WHERE id = 1", "UPDATE t SET s = 'q' WHERE id = 3", "UPDATE t SET s = 'q12' WHERE id = 1",
        "INSERT INTO t VALUES (101, 5, 'z'), (102, 6, 'zz')", "INSERT INTO t VALUES (103, 5, 'z')", "INSERT INTO t VALUES (10, 5, 'z')",
        "INSERT INTO t VALUES (103, 9, 'z') ON CONFLICT (s) WHERE rowid > 100 DO UPDATE SET a = 50",
        "INSERT INTO t VALUES (103, 9, 'z') ON CONFLICT (s) WHERE id > 100 DO UPDATE SET a = 51",
        "INSERT INTO t VALUES (103, 9, 'z') ON CONFLICT (s) WHERE id > 101 DO UPDATE SET a = 52",
        "INSERT INTO t VALUES (20, 1, 'q99') ON CONFLICT (a) WHERE s LIKE 'q%' AND length(s) > 2 DO UPDATE SET s = 'q' || excluded.s",
        "INSERT INTO t VALUES (30, 7, NULL)", "INSERT INTO t VALUES (31, 7, NULL)",
        "INSERT INTO t VALUES (40, 8, '{\"on\":1}'), (41, 8, '{\"on\":0}')", "INSERT INTO t VALUES (42, 8, '{\"on\":2}')", "INSERT INTO t VALUES (43, 9, '{')",
        "INSERT INTO h (rowid, a) VALUES (1, 1), (2, 1), (4, 1)", "INSERT INTO h (rowid, a) VALUES (3, 1)", "INSERT INTO h (rowid, a) VALUES (3, 2)",
        "SELECT * FROM t ORDER BY id", "SELECT rowid, a FROM h ORDER BY rowid",
        "SELECT id FROM t WHERE s LIKE 'q%' AND length(s) > 2 AND a = 1", "SELECT id FROM t WHERE id > 100 AND s = 'z'",
      ],
      { refused: ["INSERT INTO t VALUES (1, 1, 'x') ON CONFLICT (id) WHERE (SELECT 1) = 1 DO NOTHING"] },
    );
  });

  it("乱択の述語・書込・問い合わせで SQLite と一致する", async () => {
    for (const seed of seedRange(process.env.INDEX_SEEDS, 12)) {
      const rng = new SeededRng(seed);
      const cols = ["a", "b", "c"];
      const g = rowExprGen(rng, cols);
      const id = g.pick(["INTEGER PRIMARY KEY", "INT PRIMARY KEY"]);
      // 自動採番の rowid の番号は SQLite と違い得る (文書に書いた差異) ので、主キーが rowid の表でだけ述語に入れる。
      const p = rowExprGen(rng, id === "INTEGER PRIMARY KEY" ? [...cols, "rowid"] : cols);
      const preds = [p.cond(), p.cond(), p.cond()];
      const index = (i: number) =>
        `CREATE ${rng.int(0, 2) ? "" : "UNIQUE "}INDEX i${i} ON t (${g.pick([...cols, "coalesce(a, b)"])}) WHERE ${preds[i]}`;
      const query = () => {
        const pred = g.pick(preds);
        return g.pick([
          () => `SELECT * FROM t WHERE ${pred}`,
          () => `SELECT * FROM t WHERE (${pred}) AND ${p.cond()}`,
          () => `SELECT count(*) FROM t WHERE (${pred}) AND ${g.pick(cols)} = ${g.value()}`,
          () => `SELECT * FROM t WHERE (${p.cond()}) OR (${pred})`,
        ])();
      };
      await expectSameEverywhere(
        [
          `CREATE TABLE t (id ${id}, ${cols.map((c) => `${c} ${g.type()}`).join(", ")})`,
          index(0),
          ...Array.from({ length: 8 }, () => randomWrite(rng, g, cols)),
          index(1), index(2),
          ...Array.from({ length: 25 }, () => (rng.int(0, 2) ? query() : randomWrite(rng, g, cols))),
        ],
        { seed },
      );
    }
  });

  it("関数や LIKE の述語も、問い合わせに同じ条件があれば索引で引く", async () => {
    const { c } = makeCluster({ seed: 3, regions: 1 });
    const e = worker(c);
    await c.run(e.run("CREATE TABLE t (id INTEGER PRIMARY KEY, a INT, s TEXT)"));
    await c.run(e.run("CREATE INDEX part ON t (a) WHERE s LIKE 'q%' AND length(s) > 2"));
    const plan = async (where: string) =>
      (await c.run(e.run(`EXPLAIN QUERY PLAN SELECT id FROM t WHERE ${where}`))).rows.map((r) => (r[0] as { value: string }).value).join("\n");
    expect(await plan("a = 1 AND length(s) > 2 AND s LIKE 'q%'")).toMatch(/part/);
    expect(await plan("a = 1 AND s LIKE 'q%'")).not.toMatch(/part/);
    expect(await plan("a = 1 AND length(s) > 1 AND s LIKE 'q%'")).not.toMatch(/part/);
  });

  it("P0-1 保険 / S2a-1: 述語評価エラー時はオンライン DDL が absent へ取り消され、後続 DDL と公開前の DELETE/修復 UPDATE が通る", async () => {
    const { c, watch } = makeCluster({ seed: 21, regions: 4, splitTables: [1] });
    const e = worker(c);
    await c.run(e.run("CREATE TABLE t (id INTEGER PRIMARY KEY, m TEXT, n INTEGER)"));
    await c.run(e.run("INSERT INTO t VALUES (1, 'bad1', 10), (2, 'bad2', 20), (3, 'bad3', 30)"));
    const tableId = c.meta.getCatalog().tablesByFoldedName.get("t")!.tableId;

    const badPred: BoundExpr = {
      kind: "binary",
      op: "=",
      left: {
        kind: "func",
        name: "json_extract",
        args: [
          { kind: "col", index: 1, affinity: "TEXT", collation: "BINARY", name: "m" },
          { kind: "literal", value: sqlText("$.a") },
        ],
      },
      right: { kind: "literal", value: sqlInt(1n) },
    };

    const op: CatalogDdlMutation = {
      kind: "create_index",
      name: "i_bad",
      tableName: "t",
      tableId,
      ifNotExists: false,
      kind_: "global",
      columns: [{ columnName: "n", dir: "ASC", collation: "BINARY" }],
      whereExpr: badPred,
    };

    let writeOnlyRan = false;
    const ddlClient = builder(c, {
      write_only: async () => {
        writeOnlyRan = true;
        const w = worker(c);
        // 公開前は oldSlots 側の評価失敗を非該当扱いとするため、DELETE と壊れた値を直す UPDATE は通る。
        await w.run("DELETE FROM t WHERE id = 2");
        await w.run(`UPDATE t SET m = '{"a":1}' WHERE id = 3`);
        // 前から壊れていた行の、関係のない列の UPDATE も通る。その行が残る限り backfill が失敗し、索引は公開されない。
        await w.run("UPDATE t SET n = 11 WHERE id = 1");
        // backfill が読み終えた側へ移り得る主キーの変更と、新しく壊れた行を作る書込は断る。
        await expect(w.run("UPDATE t SET id = 99 WHERE id = 1")).rejects.toThrow(/malformed JSON/i);
        await expect(w.run("UPDATE t SET m = 'bad' WHERE id = 3")).rejects.toThrow(/malformed JSON/i);
      },
    });

    await expect(c.run(ddlClient.executeDdl(op))).rejects.toThrow(/malformed JSON/i);
    expect(writeOnlyRan).toBe(true);
    expect(c.meta.activeOnlineDdl()).toBeNull();
    expect(c.meta.getCatalog().tablesByFoldedName.get("t")!.indexes).toEqual([]);
    expect(strayEntries(c)).toBe(0);

    // 後続の別表 DDL が詰まらず通る。
    await c.run(e.run("CREATE TABLE after_cancel (id INTEGER PRIMARY KEY)"));
    const rows = await c.run(e.run("SELECT id, m, n FROM t ORDER BY id"));
    expect(rows.rows).toEqual([
      [sqlInt(1n), sqlText("bad1"), sqlInt(11n)],
      [sqlInt(3n), sqlText('{"a":1}'), sqlInt(30n)],
    ]);
    expect(watch.violations).toEqual([]);
  });

  it("P0-2: 古いカタログ借用中に表が別列順で作り直されても、自動確定・取引内ともに誤列へ束縛しない", async () => {
    // 1. 自動確定: reload -> 再束縛で flag 列に正しく付く
    {
      const { c } = makeCluster({ seed: 30, regions: 2, catalogLeaseMs: 1_000 });
      const a = worker(c);
      const b = worker(c);
      await c.run(b.run("CREATE TABLE t (a INT, flag INT, other INT)"));
      await c.run(a.run("SELECT COUNT(*) FROM t")); // 借用開始 (t(a, flag, other))
      await c.run(b.run("DROP TABLE t"));
      await c.run(b.run("CREATE TABLE t (a INT, other INT, flag INT)"));

      await c.run(a.run("CREATE UNIQUE INDEX i_flag ON t (a) WHERE flag = 1"));
      await c.run(b.run("INSERT INTO t VALUES (7, 1, 0), (7, 1, 0)")); // other=1, flag=0 は許容
      await c.run(b.run("INSERT INTO t VALUES (7, 0, 1)"));
      await expect(c.run(b.run("INSERT INTO t VALUES (7, 9, 1)"))).rejects.toThrow(ConstraintError);
    }

    // 2. 明示取引内: StaleSchemaError で弾かれ、同じ開いた取引内の再実行で新しい表に正しく束縛される
    {
      const { c } = makeCluster({ seed: 31, regions: 2, catalogLeaseMs: 1_000 });
      const a = worker(c);
      const b = worker(c);
      await c.run(b.run("CREATE TABLE t (a INT, flag INT, other INT)"));
      await c.run(a.run("SELECT COUNT(*) FROM t")); // 借用開始
      await c.run(a.run("BEGIN"));
      await c.run(b.run("DROP TABLE t"));
      await c.run(b.run("CREATE TABLE t (a INT, other INT, flag INT)"));

      await expect(c.run(a.run("CREATE UNIQUE INDEX i_flag ON t (a) WHERE flag = 1"))).rejects.toThrow(StaleSchemaError);
      expect(a.inTransaction()).toBe(true);
      // acquireSchema() が published を取り直済みのため、同一取引内の再実行で正しく束縛される。
      await c.run(a.run("CREATE UNIQUE INDEX i_flag ON t (a) WHERE flag = 1"));
      await c.run(a.run("COMMIT"));

      await c.run(b.run("INSERT INTO t VALUES (7, 1, 0), (7, 1, 0)"));
      await c.run(b.run("INSERT INTO t VALUES (7, 0, 1)"));
      await expect(c.run(b.run("INSERT INTO t VALUES (7, 9, 1)"))).rejects.toThrow(ConstraintError);
    }
  });

  it("Q4 部分一意索引: reorg 中に false->true へ同値反転しても一意制約をすり抜けない (q4_red_partial_same_value_skips_check)", async () => {
    const { c, watch } = makeCluster({ seed: 40, regions: 4, splitTables: [1] });
    const e = worker(c);
    await c.run(e.run("CREATE TABLE t (id INTEGER PRIMARY KEY, u INTEGER, p INTEGER)"));
    // 行 1 (u=10, p=0) と 行 2 (u=10, p=1) — 開始時点では重複なし。
    await c.run(e.run("INSERT INTO t VALUES (1, 10, 0), (2, 10, 1)"));

    let checked = false;
    const ddlClient = builder(c, {
      reorg: async () => {
        checked = true;
        const w = worker(c);
        // 行 2 を触って u/ エントリを確実に存在させた状態で、行 1 を u=10 のまま p=0->1 に反転する。
        await w.run("UPDATE t SET p = 1 WHERE id = 2");
        expect(actualIndexEntries(c, "t", "iu").size).toBe(1);
        await expect(w.run("UPDATE t SET p = 1 WHERE id = 1")).rejects.toThrow(ConstraintError);
      },
    });
    const ddlEngine = new SqlEngine(ddlClient);
    await c.run(ddlEngine.run("CREATE UNIQUE INDEX iu ON t (u) WHERE p = 1"));
    expect(checked).toBe(true);
    expect(indexDiff(c, "t", "iu")).toEqual({ entries: 1, missing: 0, orphans: 0 });
    expect(strayEntries(c)).toBe(0);
    expect(watch.violations).toEqual([]);
  });

  it("Q4 部分一意索引: backfill が p=false 行を含めない・write_only の true->false 反転で旧エントリを消す", async () => {
    const { c, watch } = makeCluster({ seed: 41, regions: 4, splitTables: [1] });
    const e = worker(c);
    await c.run(e.run("CREATE TABLE t (id INTEGER PRIMARY KEY, u INTEGER, p INTEGER)"));
    await c.run(e.run("INSERT INTO t VALUES (1, 10, 1), (2, 10, 0), (3, 20, 0)"));

    const ddlClient = builder(c, {
      write_only: async () => {
        const w = worker(c);
        // write_only 中に一度エントリを持たせてから true->false に反転し、旧エントリが消えることを確認する。
        await w.run("INSERT INTO t VALUES (4, 30, 1)");
        expect(actualIndexEntries(c, "t", "iu").size).toBe(1);
        await w.run("UPDATE t SET p = 0 WHERE id = 4");
        expect(actualIndexEntries(c, "t", "iu").size).toBe(0);
      },
    });
    const ddlEngine = new SqlEngine(ddlClient);
    await c.run(ddlEngine.run("CREATE UNIQUE INDEX iu ON t (u) WHERE p = 1"));
    // p=1 は行 1 だけ (p=0 の行 2, 3, 4 は backfill されない)。
    expect(indexDiff(c, "t", "iu")).toEqual({ entries: 1, missing: 0, orphans: 0 });
    expect(actualIndexEntries(c, "t", "iu").size).toBe(1);
    expect(watch.violations).toEqual([]);
  });

  it("Q5 部分一意索引: true->false で旧エントリが消え、p=false 行の挿入で過剰衝突しない", async () => {
    const { c, watch } = makeCluster({ seed: 42, regions: 4, splitTables: [1] });
    const e = worker(c);
    await c.run(e.run("CREATE TABLE t (id INTEGER PRIMARY KEY, u INTEGER, p INTEGER)"));
    await c.run(e.run("CREATE UNIQUE INDEX iu ON t (u) WHERE p = 1"));
    await c.run(e.run("INSERT INTO t VALUES (1, 10, 1)"));
    // p=0 は同一 u=10 でも衝突せず、u/ エントリも増えない。
    await c.run(e.run("INSERT INTO t VALUES (2, 10, 0)"));
    expect(actualIndexEntries(c, "t", "iu").size).toBe(1);
    // true->false 反転で旧エントリが消え、別行が u=10, p=1 を取得できる。
    await c.run(e.run("UPDATE t SET p = 0 WHERE id = 1"));
    expect(actualIndexEntries(c, "t", "iu").size).toBe(0);
    await c.run(e.run("INSERT INTO t VALUES (3, 10, 1)"));
    expect(indexDiff(c, "t", "iu")).toEqual({ entries: 1, missing: 0, orphans: 0 });
    expect(watch.violations).toEqual([]);
  });

  it("P1-4: InMemTxnClient でも部分一意索引が非該当行を無視し整合する", async () => {
    const client = new InMemTxnClient();
    const e = new SqlEngine(client);
    await e.run("CREATE TABLE t (id INTEGER PRIMARY KEY, u INT, p INT)");
    await e.run("INSERT INTO t VALUES (1, 10, 0), (2, 10, 0), (3, 10, 1)");
    await e.run("CREATE UNIQUE INDEX iu ON t (u) WHERE p = 1");
    expect(client.checkIndexConsistency("iu")).toMatchObject({ missing: [], orphan: [] });
    await e.run("INSERT INTO t VALUES (4, 10, 0)");
    await expect(e.run("INSERT INTO t VALUES (5, 10, 1)")).rejects.toThrow(ConstraintError);
    await e.run("UPDATE t SET p = 0 WHERE id = 3");
    await e.run("INSERT INTO t VALUES (5, 10, 1)");
    expect(client.checkIndexConsistency("iu")).toMatchObject({ missing: [], orphan: [] });
  });

  it.each([1, 2, 3, 4, 5, 6])(
    "P3-10 乱択 (seed=%i): オンライン部分一意索引作成中の並行 p 反転 DML でも公開後/取消後の不変条件が保たれる",
    async (seed) => {
      const rng = new SeededRng(seed * 97 + 3);
      const { c, watch } = makeCluster({ seed, regions: 4, splitTables: [1] });
      const setup = worker(c);
      await c.run(setup.run("CREATE TABLE t (id INTEGER PRIMARY KEY, u INTEGER, p INTEGER)"));
      const initRows = Array.from({ length: 12 }, (_, i) => `(${i + 1}, ${rng.int(1, 7)}, ${rng.int(0, 2)})`);
      await c.run(setup.run(`INSERT INTO t VALUES ${initRows.join(", ")}`));

      let stop = false;
      const ddlWorker = worker(c);
      const runDml = async (wid: number) => {
        const w = worker(c);
        const r = new SeededRng(seed * 1009 + wid * 31);
        for (let step = 0; !stop && step < 40; step++) {
          const id = r.int(1, 18);
          const u = r.int(0, 7) === 0 ? "NULL" : String(r.int(1, 7));
          const p = r.int(0, 2);
          const sql =
            step % 3 === 0
              ? `INSERT INTO t VALUES (${id}, ${u}, ${p}) ON CONFLICT (id) DO UPDATE SET u = excluded.u, p = excluded.p`
              : step % 3 === 1
                ? `UPDATE t SET u = ${u}, p = ${p} WHERE id = ${id}`
                : `DELETE FROM t WHERE id = ${id}`;
          try {
            await w.run(sql);
          } catch (err) {
            if (
              !(err instanceof ConstraintError) &&
              !(err instanceof ConflictError) &&
              !(err instanceof StaleSchemaError) &&
              !(err instanceof SnapshotTooOldError)
            ) {
              throw err;
            }
          }
          await sleep(c.rt, r.int(1, 6));
        }
      };

      const ddlOutcome = await c.run(
        (async () => {
          const dmlTasks = [runDml(1), runDml(2)];
          let outcome: "ok" | "constraint" = "ok";
          try {
            await ddlWorker.run("CREATE UNIQUE INDEX iu ON t (u) WHERE p = 1");
          } catch (err) {
            if (err instanceof ConstraintError) outcome = "constraint";
            else throw err;
          } finally {
            stop = true;
          }
          await Promise.all(dmlTasks);
          return outcome;
        })(),
      );

      expect(watch.violations).toEqual([]);
      expect(c.meta.activeOnlineDdl()).toBeNull();
      expect(strayEntries(c)).toBe(0);
      if (ddlOutcome === "ok") {
        expect(indexDiff(c, "t", "iu")).toMatchObject({ missing: 0, orphans: 0 });
        const dups = await c.run(
          setup.run("SELECT u, COUNT(*) FROM t WHERE p = 1 AND u IS NOT NULL GROUP BY u HAVING COUNT(*) > 1"),
        );
        expect(dups.rows).toEqual([]);
        const matched = await c.run(setup.run("SELECT COUNT(*) FROM t WHERE p = 1"));
        expect(actualIndexEntries(c, "t", "iu").size).toBe(Number(int(matched.rows[0]![0])));
      } else {
        expect(c.meta.getCatalog().tablesByFoldedName.get("t")!.indexes).toEqual([]);
      }
    },
  );
});
