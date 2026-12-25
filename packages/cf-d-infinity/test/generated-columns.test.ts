// 生成列 (GENERATED ALWAYS AS) の検証: VIRTUAL も STORED も、読む値・断る文・索引が SQLite と一致すること。表の置き方・取引の内外で変わらないこと。
//
// 個別の文に加えて、列の定義と索引と行と文を乱択で作って突き合わせる。

import { afterEach, describe, expect, it } from "vitest";
import { decodeDataKeyHeader } from "../src/codec/key";
import { decodeRawRow } from "../src/codec/row";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { buildRegionSst, flushRegionWalToR2 } from "../src/r2/wal-sst";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { expectSameEverywhere } from "./oracle/placement-diff";
import { randomWrite, rowExprGen, seedRange } from "./oracle/random-row-exprs";
import { SqliteOracle, compareStrictResults } from "./oracle/sqlite-oracle";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";
import { SeededRng } from "./sim/virtual-runtime";

const open: { close(): void }[] = [];
afterEach(() => {
  while (open.length) open.pop()!.close();
});
const own = <T extends { close(): void }>(x: T): T => (open.push(x), x);

describe("生成列", () => {
  it("列を並べない INSERT は生成列を飛ばす。SELECT * と RETURNING * には宣言の順で出る", async () => {
    await expectSameEverywhere([
      "CREATE TABLE t (id INTEGER PRIMARY KEY, a INT, b INT AS (a * 2), c TEXT GENERATED ALWAYS AS (a || 'x') STORED, d)",
      "INSERT INTO t VALUES (1, 2, 'd')", "INSERT INTO t VALUES (1, 2, 3, 4, 5)",
      "INSERT INTO t (id, a, b) VALUES (2, 1, 2)", "INSERT INTO t (id, a, c) VALUES (2, 1, 2)",
      "INSERT INTO t (id, a, d) VALUES (3, 4, 5) RETURNING *", "INSERT INTO t SELECT * FROM t",
      "INSERT INTO t SELECT id + 10, a, d FROM t",
      "UPDATE t SET b = 1", "UPDATE t SET c = 1", "UPDATE t SET a = a + 1 WHERE id = 3 RETURNING b, c, *",
      "SELECT * FROM t ORDER BY id", "SELECT b, id FROM t WHERE b > 4 ORDER BY b DESC, id", "SELECT c, count(*) FROM t GROUP BY c ORDER BY c",
      "SELECT x.id, y.id FROM t x JOIN t y ON x.b = y.a * 2 AND x.id <= y.id ORDER BY 1, 2",
      "INSERT INTO t (id) VALUES (20)", "SELECT * FROM t WHERE id = 20",
      "INSERT INTO t (id, a) VALUES (3, 9) ON CONFLICT (id) DO UPDATE SET b = 1, d = 'up'",
      "INSERT INTO t (id, a) VALUES (3, 9) ON CONFLICT (id) DO UPDATE SET a = excluded.b, d = t.b || excluded.c RETURNING *",
      "DELETE FROM t WHERE b = 36 RETURNING *", "SELECT * FROM t ORDER BY id",
      "PRAGMA table_info(t)", "PRAGMA table_xinfo(t)",
      "CREATE TABLE d (a INT DEFAULT 4, b AS (a + 1))", "INSERT INTO d DEFAULT VALUES", "SELECT * FROM d",
    ]);
  });

  it("値には列の親和性と照合順序が掛かる", async () => {
    await expectSameEverywhere([
      "CREATE TABLE t (id INTEGER PRIMARY KEY, a, b INT AS (a), c TEXT AS (a) STORED, d AS (a), e REAL GENERATED ALWAYS AS (a) VIRTUAL, f NUMERIC AS (a) STORED)",
      "INSERT INTO t VALUES (1, '12'), (2, 1.5), (3, 'x'), (4, NULL), (5, x'31'), (6, 3)",
      "SELECT id, typeof(b), b, typeof(c), c, typeof(d), d, typeof(e), e, typeof(f), f FROM t ORDER BY id",
      "SELECT id FROM t WHERE d = '12'", "SELECT id FROM t WHERE b = '12'", "SELECT id FROM t WHERE c = 12",
      "CREATE TABLE s (a TEXT COLLATE NOCASE, b AS (a), c TEXT AS (a), d TEXT COLLATE NOCASE AS (a || ''))",
      "INSERT INTO s VALUES ('X')", "SELECT b = 'x', c = 'x', d = 'x' FROM s",
      "SELECT count(*) FROM s WHERE d = 'x'", "SELECT count(*) FROM s WHERE c = 'x'",
    ]);
  });

  it("後ろの生成列も参照できる。循環・主キー・行で決まらない式は、表を作るときに断る", async () => {
    await expectSameEverywhere([
      "CREATE TABLE t (id INTEGER PRIMARY KEY, c AS (b + 1), a INT, b AS (d * 10) STORED, d AS (a + id))",
      "INSERT INTO t (id, a) VALUES (1, 2)", "SELECT * FROM t", "SELECT c FROM t", "UPDATE t SET id = 5", "SELECT * FROM t",
      ...[
        "a, b AS (a) PRIMARY KEY", "a, b AS (a), PRIMARY KEY (b)", "a, b AS (a), PRIMARY KEY (a, b)", "id INTEGER PRIMARY KEY AS (1)",
        "a, b AS (b)", "a, b AS (c), c AS (b)", "a, b AS (c), c AS (d), d AS (b), e AS (a)", "a, b AS (rowid)", "a, b AS (x.a)", "a, b AS (random())",
        "a, b AS (current_date)", "a, b AS ((SELECT 1))", "a, b AS (?1)", "a, b AS (count(a))", "a, b AS (a) DEFAULT 5", "a, b DEFAULT 5 AS (a)",
        "a, b AS (a) AS (a)", "a AS (1)", "a AS (1), b AS (2)", "a, b AS (zz)", "a, b AS (nosuch(a))", "a, b AS (length(a, a))", "a, b AS (a) VIRTUAL STORED",
      ].map((d) => `CREATE TABLE x (${d})`),
      "CREATE TABLE x (a, b AS (a + 1), PRIMARY KEY (b)) WITHOUT ROWID",
      "SELECT * FROM x",
    ]);
  });

  it("NOT NULL・CHECK・UNIQUE は計算した値に掛かる", async () => {
    await expectSameEverywhere([
      "CREATE TABLE t (id INTEGER PRIMARY KEY, a, z INT NOT NULL DEFAULT 0, b AS (a + 1) NOT NULL, c AS (a % 3) STORED UNIQUE, CHECK (b < 100))",
      "INSERT INTO t (id, a) VALUES (1, NULL)", "INSERT INTO t (id, a) VALUES (1, 1)", "INSERT INTO t (id, a) VALUES (2, 4)", "INSERT INTO t (id, a) VALUES (2, 200)",
      "INSERT INTO t (id, a, z) VALUES (2, NULL, NULL)",
      "INSERT OR IGNORE INTO t (id, a) VALUES (3, 4), (4, 5), (5, NULL), (6, 300)",
      "INSERT INTO t (id, a) VALUES (7, 4) ON CONFLICT (c) DO UPDATE SET a = excluded.a + excluded.c + excluded.b",
      "SELECT * FROM t ORDER BY id",
      "INSERT OR REPLACE INTO t (id, a) VALUES (8, 7)", "SELECT * FROM t ORDER BY id",
      "UPDATE t SET a = NULL", "UPDATE t SET a = 99", "UPDATE t SET z = 5", "UPDATE t SET a = a + 1 WHERE id = 8", "UPDATE OR REPLACE t SET a = 2 WHERE id = 8",
      "SELECT * FROM t ORDER BY id",
      "CREATE TABLE w (a INT, b AS (a + 1), c TEXT AS ('k' || a) STORED UNIQUE, PRIMARY KEY (a)) WITHOUT ROWID",
      "INSERT INTO w VALUES (1), (2)", "INSERT INTO w VALUES (1)", "UPDATE w SET a = a + 5", "SELECT * FROM w ORDER BY a",
    ]);
  });

  it("採番した rowid と既定値にも依れる", async () => {
    await expectSameEverywhere([
      "CREATE TABLE t (id INTEGER PRIMARY KEY, a INT DEFAULT 3, b AS (id + 1), c AS (id * a) STORED UNIQUE)",
      "INSERT INTO t (a) VALUES (1)", "INSERT INTO t (id) VALUES ('7')", "INSERT INTO t DEFAULT VALUES",
      "INSERT INTO t (a) VALUES (10), (11), (12)", "SELECT * FROM t ORDER BY id",
      "INSERT INTO t (id, a) VALUES (NULL, 5) ON CONFLICT (c) DO NOTHING", "SELECT * FROM t ORDER BY id",
    ]);
  });

  it("生成列の索引: 一意性・部分索引・複合・UPSERT・式の中の生成列", async () => {
    await expectSameEverywhere([
      "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, n INT, b AS (lower(a)), c AS (length(a)) STORED)",
      "INSERT INTO t VALUES (1, 'A', 1), (2, 'Bb', 2), (3, 'CC', 3)",
      "CREATE UNIQUE INDEX i ON t (b)", "CREATE INDEX j ON t (c, n) WHERE b > 'a'", "CREATE UNIQUE INDEX k ON t (c)", "CREATE INDEX l ON t (b || c, b DESC)",
      "INSERT INTO t VALUES (4, 'a', 4)", "INSERT INTO t VALUES (4, 'a', 4) ON CONFLICT (b) DO UPDATE SET a = 'zz' || excluded.b, n = c",
      "PRAGMA index_info(i)", "PRAGMA index_info(j)", "SELECT id, b FROM t WHERE b = 'bb'", "SELECT b FROM t WHERE b >= 'b' ORDER BY b", "SELECT id FROM t WHERE c = 2 AND b > 'a' ORDER BY n",
      "UPDATE t SET n = n + 1", "UPDATE t SET a = 'BB' WHERE id = 3", "INSERT OR REPLACE INTO t VALUES (9, 'BB', 9)", "SELECT * FROM t ORDER BY id",
      "DELETE FROM t WHERE b = 'bb'", "SELECT x.id FROM t x JOIN t y ON x.b = y.b ORDER BY 1",
      "DROP INDEX i", "INSERT INTO t VALUES (10, 'cc', 1)", "SELECT id, b FROM t ORDER BY id",
    ]);
  });

  it("ADD COLUMN は VIRTUAL だけ。既にある行も、読むたびに計算する", async () => {
    await expectSameEverywhere([
      "CREATE TABLE t (id INTEGER PRIMARY KEY, a INT)", "INSERT INTO t VALUES (1, 1), (2, NULL), (3, 5)",
      "ALTER TABLE t ADD COLUMN b AS (a + 1)", "ALTER TABLE t ADD COLUMN c AS (a + 1) STORED",
      "ALTER TABLE t ADD COLUMN c AS (b + 1) NOT NULL", "ALTER TABLE t ADD COLUMN c TEXT AS (coalesce(b, 0) + 1) NOT NULL",
      "ALTER TABLE t ADD COLUMN d AS (a) UNIQUE", "ALTER TABLE t ADD COLUMN d AS (a) CHECK (d > 1)", "ALTER TABLE t ADD COLUMN d AS (a) CHECK (d > 0)",
      "ALTER TABLE t ADD COLUMN p AS (a) PRIMARY KEY", "ALTER TABLE t ADD COLUMN e INT DEFAULT 7", "ALTER TABLE t ADD COLUMN f AS (e || c)",
      "SELECT * FROM t ORDER BY id", "INSERT INTO t VALUES (4, 0, 1)", "INSERT INTO t VALUES (4, 2, 1)", "UPDATE t SET a = a + 1", "SELECT * FROM t ORDER BY id",
      "CREATE INDEX fi ON t (f)", "CREATE UNIQUE INDEX bi ON t (b)", "SELECT id FROM t WHERE f = '73'", "DELETE FROM t WHERE c = '3'", "SELECT * FROM t ORDER BY id",
    ]);
  });

  it("評価できない行は、書くときに断る。読む列だけを計算する", async () => {
    await expectSameEverywhere([
      "CREATE TABLE t (a, b AS (json_extract(a, '$.x')))", "INSERT INTO t VALUES ('{')", "INSERT INTO t VALUES ('{\"x\":[1]}')", "SELECT * FROM t",
      "CREATE TABLE v (a, b AS (date(a)))", "INSERT INTO v VALUES ('now')", "INSERT INTO v VALUES ('2024-02-30')", "SELECT b FROM v",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, a)", "INSERT INTO u VALUES (1, '{'), (2, '{\"x\":2}')", "ALTER TABLE u ADD COLUMN b AS (json_extract(a, '$.x'))",
      "SELECT id, a FROM u ORDER BY id", "SELECT b FROM u WHERE id = 2", "SELECT b FROM u WHERE id = 1", "SELECT * FROM u", "CREATE INDEX ub ON u (b)",
      "UPDATE u SET a = 5 WHERE id = 1", "SELECT * FROM u ORDER BY id", "CREATE INDEX ub ON u (b)", "SELECT id FROM u WHERE b = 2",
      "CREATE TABLE w (id INTEGER PRIMARY KEY, a, n INT)", "INSERT INTO w VALUES (1, '{', 1)", "ALTER TABLE w ADD COLUMN b AS (json_extract(a, '$.x'))",
      "UPDATE w SET n = 2", "SELECT id, n FROM w", "DELETE FROM w WHERE n >= 1", "SELECT * FROM w",
    ]);
  });

  it("外部結合で相手がない行では、定数になる式でも NULL になる", async () => {
    await expectSameEverywhere([
      "CREATE TABLE s (k INT)", "INSERT INTO s VALUES (1), (2)", "CREATE TABLE e (a INT, b AS (coalesce(a, 9)), c AS (5))",
      "SELECT s.k, e.b, e.c FROM s LEFT JOIN e ON e.a = s.k ORDER BY 1", "INSERT INTO e VALUES (2), (NULL)",
      "SELECT s.k, e.b, e.c FROM s LEFT JOIN e ON e.a = s.k ORDER BY 1", "SELECT c FROM e", "SELECT k, (SELECT b FROM e WHERE e.a = s.k) FROM s ORDER BY k",
    ]);
  });

  it("外部化される大きな列から計算できる。生成した値そのものが大きくてもよい", async () => {
    const big = (c: string) => `{"k":"${c}","pad":"${c.repeat(90_000)}"}`;
    await expectSameEverywhere([
      "CREATE TABLE t (id INTEGER PRIMARY KEY, doc TEXT, n INT, k AS (json_extract(doc, '$.k')), len AS (length(doc)) STORED, up TEXT AS (upper(doc)) STORED)",
      "CREATE UNIQUE INDEX tk ON t (k)",
      `INSERT INTO t VALUES (1, '${big("a")}', 1), (2, '${big("b")}', 2)`,
      "SELECT id, k, len, length(up), substr(up, 1, 9) FROM t ORDER BY id", "SELECT id FROM t WHERE k = 'b'", "SELECT id FROM t WHERE k > 'a' AND n = 2",
      "UPDATE t SET n = n + 1", `INSERT INTO t VALUES (3, '${big("a")}', 1)`, "UPDATE t SET id = id + 1000", "SELECT id, k, len, substr(up, 1, 9) FROM t ORDER BY id",
      `UPDATE t SET doc = '${big("c")}' WHERE k = 'a'`, "SELECT id, k, n, substr(up, 1, 9) FROM t ORDER BY id", "DELETE FROM t WHERE k = 'c'", "SELECT id, k FROM t",
      "ALTER TABLE t ADD COLUMN pad AS (substr(doc, 20, 3))", "SELECT id, pad FROM t WHERE pad = 'bbb'", "CREATE INDEX tp ON t (pad)", "SELECT id FROM t WHERE pad = 'bbb'",
    ]);
  });

  it("R2 から読む分散問い合わせ (MPP) でも、大きな列から計算した値で絞り込める", async () => {
    const c = own(new SimCluster<V2CoprocessorPlan>({ seed: 3, regions: 1, coprocessorRunner: runV2Coprocessor }));
    const oracle = own(new SqliteOracle());
    const both = async (sql: string) => (oracle.run(sql), c.run(new SqlEngine(c.client).run(sql)));
    await both("CREATE TABLE t (id INTEGER PRIMARY KEY, doc TEXT, n INT, k AS (json_extract(doc, '$.k')), n2 AS (n * 2), s TEXT AS (n || 'x') STORED)");
    for (let i = 0; i < 12; i++)
      await both(`INSERT INTO t VALUES (${i}, '{"k":"k${i % 4}","pad":"${"p".repeat(i % 3 ? 10 : 90_000)}"}', ${i})`);
    await both("ALTER TABLE t ADD COLUMN late AS (n2 + 1)");
    for (const { regionId } of c.meta.routes()) {
      await c.run(flushRegionWalToR2(c.rpc, c.r2, regionId));
      await c.run(buildRegionSst(c.rpc, c.r2, regionId, c.rt.uuid(), 512 * 1024));
    }
    for (const sql of [
      "SELECT id, k, n2, s, late, length(doc) FROM t ORDER BY id", "SELECT id, length(doc) FROM t WHERE k = 'k3' ORDER BY id",
      "SELECT id, length(doc) FROM t WHERE late > 15 ORDER BY id DESC", "SELECT k, count(*), sum(n2), max(length(doc)) FROM t GROUP BY k ORDER BY k",
      "SELECT x.id, y.id FROM t x JOIN t y ON x.k = y.k AND x.n2 = y.late - 9 ORDER BY 1, 2", "SELECT count(*) FROM t WHERE k = 'none'",
    ]) {
      const cmp = compareStrictResults(oracle.run(sql), await c.run(c.mpp().run(sql)));
      expect(cmp.ok, `${sql}: ${cmp.diff}`).toBe(true);
    }
  });

  it("VIRTUAL は行に値を書かない。索引があれば条件を索引で引き、読む行と往復が表の大きさに依らない", async () => {
    const cost = async (rows: number) => {
      const probe = new StorageProbe();
      const c = own(new SimCluster<V2CoprocessorPlan>({ seed: 5, regions: 1, coprocessorRunner: runV2Coprocessor, storageProbe: probe }));
      const run = (sql: string) => c.run(new SqlEngine(c.client).run(sql));
      await run("CREATE TABLE u (id INTEGER PRIMARY KEY, doc TEXT, n INT, k AS (json_extract(doc, '$.k')) UNIQUE, up AS (upper(doc)))");
      await run("CREATE INDEX nk ON u (n, k)");
      for (let at = 0; at < rows; at += 200)
        await run(`INSERT INTO u VALUES ${Array.from({ length: 200 }, (_, i) => `(${at + i}, '{"k":${at + i}}', ${(at + i) % 7})`).join(", ")}`);
      const row = c.region("r0").store.exportPage(null, Infinity).latest.find(({ key }) => decodeDataKeyHeader(key)?.kind === 0)!;
      const stored = decodeRawRow(row.value!);
      expect(stored.slice(3)).toEqual([null, null]);
      const out: Record<string, { read: number; rpcs: number }> = {};
      for (const [sql, want] of [
        ["SELECT id FROM u WHERE k = 77", 1], ["SELECT id, up FROM u WHERE k IN (5, 9)", 2], ["SELECT id FROM u WHERE n = 3 AND k BETWEEN 10 AND 30", 3],
        ["UPDATE u SET n = n WHERE k = 77 RETURNING id", 1], ["SELECT k FROM u ORDER BY k LIMIT 3", 3],
      ] as const) {
        const e = new SqlEngine(c.client);
        await c.run(e.run(sql));
        probe.reset();
        const rpcs = () => [...c.regionRpcCounts.values()].reduce((a, b) => a + b, 0);
        const before = rpcs();
        expect((await c.run(e.run(sql))).rows.length, sql).toBe(want);
        out[sql] = { read: probe.accesses.reduce((n, a) => n + a.rows.length, 0), rpcs: rpcs() - before };
      }
      return out;
    };
    const [small, large] = await Promise.all([cost(400), cost(2000)]);
    if (process.env.STATS) console.log(JSON.stringify(large, null, 1));
    for (const [sql, { read, rpcs }] of Object.entries(large)) {
      expect(read, sql).toBeLessThanOrEqual(12);
      expect(read, sql).toBeLessThanOrEqual(small[sql]!.read + 2);
      expect(rpcs, sql).toBeLessThanOrEqual(small[sql]!.rpcs);
    }
  });

  it("乱択の生成列・索引・行で、SQLite と一致する", async () => {
    const seeds = seedRange(process.env.GENERATED_SEEDS, 12);
    let ok = 0;
    for (const seed of seeds) {
      const rng = new SeededRng(seed * 7919);
      const cols = ["a", "b", "c"];
      const g = rowExprGen(rng, cols);
      const gens = Array.from({ length: rng.int(1, 4) }, (_, i) => `g${i}`);
      const types = gens.map(() => g.type());
      // 他の式から読む列。SQLite は、整数の値を持つ REAL の生成列を別の式が写すと INTEGER にしてしまう (SQLite の不具合) ので除く。
      const sources = (n: number) => [...cols, ...gens.slice(0, n).filter((_, i) => types[i] !== "REAL")];
      const source = (i: number) => rowExprGen(rng, [...sources(i), "id"]);
      const clause = (i: number) => g.pick(["", "", "", " NOT NULL", " UNIQUE", ` CHECK (g${i} IS NOT ${g.value()})`]);
      const defs = gens.map((name, i) => `${name} ${types[i]} AS (${source(i).computed()}) ${g.pick(["", "VIRTUAL", "STORED"])}${clause(i)}`);
      const all = [...cols, ...gens];
      const read = rowExprGen(rng, all);
      const exact = rowExprGen(rng, sources(gens.length));
      const items = [...cols.map((c) => `${c} ${g.type()}`), ...defs];
      const body = rng.int(0, 2) ? items : [...items.slice(cols.length), ...items.slice(0, cols.length)];
      // VIRTUAL 列のある表で rowid が衝突すると、SQLite の excluded.a には隣の列の親和性が掛かる (SQLite の不具合) ので、乱択では使わない。
      const statements = [`CREATE TABLE t (id INTEGER PRIMARY KEY, ${body.join(", ")})`];
      const index = (i: number) =>
        `CREATE ${g.pick(["", "UNIQUE "])}INDEX x${i} ON t (${g.pick([() => g.pick(gens), () => `${g.pick(gens)}, ${g.pick(all)}`, () => read.computed()])()})${rng.int(0, 3) ? "" : ` WHERE ${read.cond()}`}`;
      for (let i = 0; i < 24; i++) {
        statements.push(
          g.pick([
            ...Array.from({ length: 5 }, () => () => randomWrite(rng, g, cols, { excluded: false })),
            // 複数の行を更新すると、一意性や CHECK で最初に断られる行が SQLite と違い得る (行を見る順は決まっていない)。
            () => `UPDATE t SET ${g.pick(cols)} = ${exact.term()} WHERE id = ${rng.int(1, 7)} AND ${read.cond()}`,
            () => `DELETE FROM t WHERE ${read.cond()} RETURNING ${g.pick(gens)}`,
            () => `SELECT * FROM t WHERE ${read.cond()} ORDER BY id`,
            () => `SELECT id, ${g.pick(gens)} FROM t WHERE ${g.pick(gens)} ${g.pick(["=", ">", "<="])} ${g.value()} ORDER BY id`,
            () => index(i),
          ])(),
        );
        if (i === 12) statements.push(`ALTER TABLE t ADD COLUMN late ${g.type()} AS (${exact.computed()})${g.pick(["", "", " NOT NULL", ` CHECK (late IS NOT ${g.value()})`])}`);
      }
      statements.push("SELECT * FROM t ORDER BY id");
      const outcomes = await expectSameEverywhere(statements, { seed });
      ok += outcomes.filter((o) => !("error" in o)).length;
    }
    // 断られる文ばかりになっていないこと。
    expect(ok / seeds.length).toBeGreaterThan(12);
  });
});
