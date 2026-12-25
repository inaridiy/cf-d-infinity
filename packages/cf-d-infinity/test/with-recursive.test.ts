// WITH / WITH RECURSIVE を SQLite と厳密に比べる。
//
// - CTE の見え方 (前方参照・隠し・循環・使われない CTE)、再帰の形ごとの答えと誤り、ORDER BY / LIMIT / OFFSET、照合と親和性
// - 木とグラフを辿る乱数の問い合わせ、DML の前の WITH、未確定の書込の上、4 通りの配置
// - 木を辿る問い合わせは子を索引で引き、段の数だけ往復する。終わらない再帰は明示の誤りになり、外側の LIMIT では止まる

import { describe, expect, it } from "vitest";
import { ResourceLimitError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { SqliteOracle, compareStrictResults } from "./oracle/sqlite-oracle";
import { DiffWorld, seedRange } from "./sim/diff-world";
import { InMemTxnClient, buildRandomRegionSpans } from "./sim/inmem-txn";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";
import { SeededRng } from "./sim/virtual-runtime";

async function world(seed: number, fn: (w: DiffWorld) => Promise<void>) {
  const w = new DiffWorld(seed);
  try {
    await fn(w);
  } finally {
    w.close();
  }
}

const TREE = [
  "CREATE TABLE t (id INTEGER PRIMARY KEY, parent INTEGER, name TEXT COLLATE NOCASE)",
  "CREATE INDEX t_parent ON t (parent)",
  "INSERT INTO t VALUES (1,NULL,'a'),(2,1,'b'),(3,1,'c'),(4,2,'d'),(5,3,'e'),(6,5,'f')",
  "CREATE TABLE a (x)",
  "INSERT INTO a VALUES (1),(2)",
];

describe("CTE の見え方は SQLite と同じ", () => {
  it("前方参照・隠し・循環・使われない CTE・ヒント", () =>
    world(1, async (w) => {
      await w.checkAll(TREE);
      await w.checkAll(
        [
          "WITH p AS (SELECT * FROM q), q AS (SELECT 1 AS v) SELECT * FROM p",
          "WITH p AS (SELECT * FROM q), q AS (SELECT * FROM p) SELECT * FROM p",
          "WITH p AS (SELECT * FROM nonexist) SELECT 1",
          "WITH p AS (SELECT 1), P AS (SELECT 2) SELECT * FROM p",
          "WITH RECURSIVE p AS (SELECT * FROM p) SELECT * FROM p",
          "WITH a AS (SELECT * FROM a) SELECT * FROM a",
          "WITH a AS (SELECT * FROM main.a) SELECT * FROM a",
          "WITH t AS (SELECT 5 AS z) SELECT * FROM t, main.t AS u WHERE u.id = t.z",
          "WITH p(x, y) AS (SELECT 1) SELECT * FROM p",
          "WITH p AS NOT MATERIALIZED (SELECT 1 AS x), q AS MATERIALIZED (SELECT 2 AS x) SELECT * FROM p, q",
          "WITH p(v) AS (SELECT x FROM a) SELECT id, id IN p, id NOT IN p FROM t",
          "WITH p AS (SELECT 1 AS v) SELECT (WITH p AS (SELECT v + 1 AS v FROM q), q AS (SELECT 5 AS v) SELECT v FROM p), v FROM p",
          "SELECT id, (WITH p AS (SELECT t.id * 2 AS v) SELECT (SELECT v FROM p)) FROM t",
          "SELECT id, (WITH p AS (SELECT u.id FROM t AS u WHERE u.parent = t.id) SELECT count(*) FROM p WHERE EXISTS (SELECT 1 FROM p AS q WHERE q.id > p.id)) FROM t",
          "SELECT * FROM (WITH p AS (SELECT 1 AS v) SELECT * FROM p) AS s, a WHERE a.x = s.v",
        ],
        { errorText: true },
      );
    }));

  it("INSERT・UPDATE・DELETE の前の WITH", () =>
    world(2, async (w) => {
      await w.checkAll(TREE);
      await w.checkAll([
        "WITH RECURSIVE s(i) AS (SELECT 10 UNION ALL SELECT i + 1 FROM s WHERE i < 14) INSERT INTO t SELECT i, i - 5, 'n' || i FROM s RETURNING id, name",
        "INSERT INTO t WITH RECURSIVE s(i) AS (SELECT 20 UNION ALL SELECT i + 1 FROM s WHERE i < 22) SELECT i, 1, NULL FROM s",
        "WITH RECURSIVE w(id) AS (SELECT 2 UNION SELECT t.id FROM t JOIN w ON t.parent = w.id) UPDATE t SET name = name || '!' WHERE id IN (SELECT id FROM w)",
        "WITH RECURSIVE w(id, d) AS (SELECT 1, 0 UNION ALL SELECT t.id, d + 1 FROM t JOIN w ON t.parent = w.id) UPDATE t SET name = w.d FROM w WHERE w.id = t.id RETURNING id, name",
        "WITH s AS (SELECT max(id) AS m FROM t) UPDATE t SET (parent, name) = (SELECT m, 'last' FROM s) WHERE id = 6",
        "WITH RECURSIVE w(id) AS (SELECT 5 UNION SELECT t.id FROM t JOIN w ON t.parent = w.id) DELETE FROM t WHERE id IN w RETURNING id",
        "WITH t AS (SELECT 1 AS id) DELETE FROM t WHERE id IN (SELECT id FROM t)",
        "SELECT * FROM t ORDER BY id",
        "WITH s(i) AS (VALUES (1), (100)) INSERT INTO t (id, name) SELECT i, 'up' FROM s WHERE true ON CONFLICT (id) DO UPDATE SET name = excluded.name || (SELECT count(*) FROM t)",
        "SELECT * FROM t ORDER BY id",
      ]);
    }));
});

describe("WITH RECURSIVE は SQLite と同じ答えになる", () => {
  it("形ごとの答えと誤り", () =>
    world(3, async (w) => {
      await w.checkAll(TREE);
      const rec = (body: string, tail = "SELECT * FROM r") => `WITH RECURSIVE r(x) AS (${body}) ${tail}`;
      await w.checkAll(
        [
          "WITH r(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM r LIMIT 3) SELECT * FROM r",
          "WITH RECURSIVE r AS (SELECT 1 AS x UNION ALL SELECT x + 1 FROM r WHERE x < 3) SELECT x FROM r",
          rec("SELECT x FROM r UNION ALL SELECT 1"),
          rec("SELECT 1 UNION ALL SELECT x + 1 FROM (SELECT * FROM r) WHERE x < 5"),
          rec("SELECT 1 UNION ALL SELECT x + 1 FROM r WHERE x < 5 AND x IN (SELECT x FROM r)"),
          rec("SELECT 1 UNION ALL SELECT id FROM t WHERE id IN (SELECT x FROM r)"),
          rec("SELECT 1 UNION ALL SELECT r.x + 1 FROM r, r AS b WHERE r.x < 5"),
          rec("SELECT 1 UNION ALL SELECT max(x) + 1 FROM r WHERE x < 5"),
          rec("SELECT 1 UNION ALL SELECT x + 1 FROM r WHERE x < 5 GROUP BY x"),
          rec("SELECT 1 UNION ALL SELECT row_number() OVER () FROM r WHERE x < 5"),
          rec("SELECT 1 UNION SELECT x + 1 FROM r WHERE x < 5 INTERSECT SELECT 2"),
          rec("SELECT 1 EXCEPT SELECT x + 1 FROM r WHERE x < 5"),
          rec("SELECT 1 UNION ALL SELECT x + 1 FROM r WHERE x < 5 UNION SELECT x * 2 FROM r WHERE x < 9"),
          rec("SELECT 1 UNION ALL SELECT x + 1, 2 FROM r"),
          rec("SELECT 1 UNION ALL SELECT x + 1 FROM main.r WHERE x < 5"),
          "WITH RECURSIVE r(x, y) AS (SELECT 1 UNION ALL SELECT x + 1 FROM r) SELECT * FROM r",
          rec("SELECT 1 UNION ALL SELECT 7 UNION SELECT x + 1 FROM r WHERE x < 5"),
          rec("SELECT 1 UNION ALL SELECT x + 1 FROM (r) WHERE x < 5"),
          rec("SELECT 1 UNION ALL SELECT x + 1 FROM (r JOIN t ON t.id = r.x) WHERE x < 5"),
          rec("SELECT 1 UNION ALL SELECT x + 1 FROM r ORDER BY 2 LIMIT 3"),
          "WITH RECURSIVE t(x) AS (SELECT 1 UNION ALL SELECT id FROM main.t WHERE id < 3) SELECT * FROM t",
        ],
        { errorText: true },
      );
      // 答えの順まで決まるもの (待ち行列の順)。
      await w.checkAll(
        [
          rec("SELECT 1 UNION SELECT x + 1 FROM r WHERE x < 5 UNION SELECT x * 2 FROM r WHERE x < 9"),
          rec("SELECT 1 UNION ALL SELECT x + 1 FROM r WHERE x < 6 UNION ALL SELECT x * 2 FROM r WHERE x < 5"),
          rec("VALUES (1), (2) UNION ALL SELECT x + 10 FROM r WHERE x < 20"),
          rec("SELECT 1 UNION ALL SELECT x + 1 FROM r LIMIT 3 OFFSET 2"),
          rec("SELECT 1 UNION ALL SELECT x + 1 FROM r LIMIT 0"),
          rec("SELECT 1 UNION ALL SELECT x + 1 FROM r WHERE x < 4 LIMIT -1 OFFSET 1"),
          rec("SELECT 1 UNION ALL SELECT x + 1 FROM r", "SELECT * FROM r LIMIT 3 OFFSET 2"),
          rec("SELECT 5 UNION ALL SELECT 100 / (x - 1) FROM r WHERE x IS NOT NULL LIMIT 4"),
          rec("SELECT 1 UNION ALL SELECT x + 1 FROM r WHERE x < (SELECT count(*) FROM t)"),
          rec("SELECT 1 UNION ALL SELECT x + 1 FROM r WHERE x < 5 AND EXISTS (SELECT 1 FROM t WHERE t.id = r.x AND t.id < 4)"),
          "WITH RECURSIVE w AS (SELECT id, name, 0 AS d FROM t WHERE id = 1 UNION ALL SELECT t.id, t.name, w.d + 1 FROM t JOIN w ON t.parent = w.id ORDER BY d DESC, 1) SELECT * FROM w",
          "WITH RECURSIVE w AS (SELECT id, name, 0 AS d FROM t WHERE id = 1 UNION ALL SELECT t.id, t.name, w.d + 1 FROM t JOIN w ON t.parent = w.id ORDER BY 1 DESC LIMIT 4) SELECT * FROM w",
          "WITH RECURSIVE w(id, n) AS (SELECT 1, 'A' UNION SELECT t.id, t.name FROM t JOIN w ON t.name = w.n) SELECT * FROM w",
          "WITH RECURSIVE w(id, n) AS (SELECT id, name FROM t WHERE id = 1 UNION SELECT id, upper(n) FROM w) SELECT * FROM w",
          "WITH RECURSIVE z(i, s) AS (SELECT 1, 'a' UNION ALL SELECT i + 1, name FROM z JOIN t ON t.id = i + 1 WHERE i < 4) SELECT i, s, typeof(s), s = 'B', i = '2' FROM z",
          "WITH RECURSIVE z(i) AS (SELECT '1' UNION ALL SELECT id FROM t JOIN z ON t.parent = z.i WHERE id < 5) SELECT i, typeof(i), i = 2, i = '2' FROM z ORDER BY i",
          "WITH RECURSIVE p(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM p WHERE x < 3), q(y) AS (SELECT x FROM p UNION ALL SELECT y + 10 FROM q WHERE y < 20) SELECT * FROM q",
          "SELECT id, (WITH RECURSIVE p(i, q) AS (SELECT t.id, t.parent UNION ALL SELECT u.id, u.parent FROM t AS u JOIN p ON u.id = p.q) SELECT group_concat(i, '/') FROM p) FROM t ORDER BY id",
        ],
        { ordered: true, ignoreColumnNames: true },
      );
      await w.checkAll([
        // 作業表が LEFT JOIN の右にあると、一致しない行は 1 行の展開ごとに出る。
        rec("SELECT 2 UNION SELECT t.id FROM t LEFT JOIN r ON t.parent = r.x"),
        rec("SELECT 4 UNION SELECT t.id FROM t LEFT JOIN r ON t.id = r.x + 1 WHERE t.id < 4"),
        rec("SELECT 1 UNION ALL SELECT DISTINCT t.id FROM t, r, a WHERE t.parent = r.x"),
        rec("SELECT 1 UNION ALL SELECT x + 1 FROM r WHERE x < 3", "SELECT * FROM r, r AS b"),
        rec("SELECT 1 UNION ALL SELECT x + 1 FROM r WHERE x < 3", "SELECT * FROM t LEFT JOIN r ON r.x = t.id WHERE t.id > 1"),
      ]);
    }));

  const N = seedRange(12);
  for (const seed of N)
    it(`乱数の木とグラフ seed ${seed}`, () =>
      world(seed, async (w) => {
        const rng = new SeededRng(seed * 31 + 5);
        const pick = <T>(xs: readonly T[]) => xs[rng.int(0, xs.length)]!;
        const nodes = rng.int(6, 25);
        const key = () => pick([`${rng.int(0, nodes)}`, `${rng.int(0, nodes)}`, `${rng.int(0, nodes)}`, "NULL", `'${rng.int(0, nodes)}'`, `${rng.int(0, nodes)}.0`]);
        await w.checkAll([
          `CREATE TABLE n (id INTEGER PRIMARY KEY, up ${pick(["INTEGER", "TEXT", ""])}, tag TEXT COLLATE ${pick(["NOCASE", "BINARY"])})`,
          `CREATE TABLE e (src ${pick(["INTEGER", ""])}, dst ${pick(["INTEGER", "TEXT"])}, w REAL)`,
          ...(rng.int(0, 3) ? ["CREATE INDEX n_up ON n (up)"] : []),
          ...(rng.int(0, 2) ? ["CREATE INDEX e_src ON e (src, dst)"] : []),
          // 親は自分より小さい番号なので、n は木 (森) になる。e は閉路を持つ。
          `INSERT INTO n VALUES ${Array.from({ length: nodes }, (_, i) => `(${i}, ${i === 0 ? "NULL" : pick([`${rng.int(0, i)}`, `${rng.int(0, i)}`, `${rng.int(0, i)}`, "NULL"])}, '${pick(["a", "A", "b"])}')`).join(", ")}`,
          `INSERT INTO e VALUES ${Array.from({ length: nodes * 2 }, () => `(${key()}, ${key()}, ${rng.int(0, 5)})`).join(", ")}`,
        ]);
        const start = () => pick(["id = 0", `id < ${rng.int(1, 4)}`, "up IS NULL", `id = ${rng.int(0, nodes)}`]);
        for (let i = 0; i < 18; i++) {
          const down = pick([
            "n JOIN r ON n.up = r.id",
            "r JOIN n ON n.up = r.id",
            "r, n WHERE n.up = r.id",
            "e JOIN n ON n.id = e.dst JOIN r ON n.up = r.id",
            "n AS m JOIN n ON n.up = m.id JOIN r ON m.id = r.id",
            "r LEFT JOIN n ON n.up = r.id WHERE n.id IS NOT NULL",
          ]);
          const cut = pick(["", ` ${/WHERE/.test(down) ? "AND" : "WHERE"} n.tag <> 'b'`, ` ${/WHERE/.test(down) ? "AND" : "WHERE"} d < ${rng.int(1, 5)}`]);
          const all = pick(["ALL", "ALL", ""]);
          const graph = pick([
            "e JOIN r ON e.src = r.id",
            "r JOIN e ON r.id = e.src AND e.w > 1",
            "r CROSS JOIN e WHERE e.src = r.id",
            "e LEFT JOIN r ON e.src = r.id WHERE r.id IS NOT NULL",
            "n JOIN e ON e.dst = n.id JOIN r ON e.src = r.id",
          ]);
          const order = "id, d, tag";
          const sql = pick([
            () => `WITH RECURSIVE r(id, d, tag) AS (SELECT id, 0, tag FROM n WHERE ${start()} UNION ${all} SELECT n.id, d + 1, n.tag FROM ${down}${cut}) SELECT * FROM r ORDER BY ${order}`,
            // 行の順まで決まる深さ優先・幅優先
            () => `WITH RECURSIVE r(id, d, tag) AS (SELECT id, 0, tag FROM n WHERE id = 0 UNION ALL SELECT n.id, d + 1, n.tag FROM n JOIN r ON n.up = r.id ORDER BY ${pick(["2 DESC, 1", "d + 1, id", "2 DESC, r.id, 1", "tag, id", "2, 3 COLLATE NOCASE, n.id"])}${pick(["", ` LIMIT ${rng.int(1, 9)}`, ` LIMIT 4 OFFSET ${rng.int(0, 5)}`])}) SELECT * FROM r`,
            () => `WITH RECURSIVE r(id) AS (SELECT ${rng.int(0, nodes)} UNION SELECT ${pick(["e.dst", "DISTINCT e.dst", "CAST(e.dst AS INTEGER)"])} FROM ${graph}) SELECT id, typeof(id) FROM r ORDER BY 2, 1`,
            () => `WITH RECURSIVE r(id) AS (SELECT ${rng.int(0, nodes)} UNION SELECT e.dst FROM e JOIN r ON e.src = r.id UNION SELECT e.src FROM e JOIN r ON e.dst = r.id) SELECT count(*), sum(CAST(id AS INTEGER)) FROM r`,
            () => `WITH RECURSIVE r(id) AS (SELECT id FROM n WHERE ${start()} UNION SELECT n.id FROM n JOIN r ON n.up = r.id) SELECT e.* FROM e WHERE dst ${pick(["", "NOT "])}IN (SELECT id FROM r) ORDER BY 1, 2, 3`,
            () => `SELECT n.id, (WITH RECURSIVE r(id, up) AS (SELECT n.id, n.up UNION ALL SELECT m.id, m.up FROM n AS m JOIN r ON m.id = r.up) SELECT count(*) FROM r) FROM n ORDER BY 1`,
            () => `WITH RECURSIVE r(id, d) AS (SELECT id, 0 FROM n WHERE ${start()} UNION SELECT n.id, d + 1 FROM n, r WHERE n.up = r.id AND ${pick(["EXISTS (SELECT 1 FROM e WHERE e.src = n.id)", "n.id IN (SELECT dst FROM e)", "(SELECT count(*) FROM e WHERE e.src = r.id) < 3", "NOT EXISTS (SELECT 1 FROM e WHERE e.src = r.id AND e.dst = n.id)"])}) SELECT * FROM r ORDER BY 1, 2`,
          ])();
          await w.check(sql, [], { ordered: true, ignoreColumnNames: true });
          if (i === 9) {
            await w.checkAll([
              "BEGIN",
              `INSERT INTO n VALUES (${nodes}, ${rng.int(0, nodes)}, 'new'), (${nodes + 1}, ${nodes}, 'a')`,
              `DELETE FROM e WHERE rowid % 3 = 0`,
              `UPDATE n SET up = 0 WHERE id = ${rng.int(1, nodes)}`,
            ]);
          }
          if (i === 15) await w.check(pick(["COMMIT", "ROLLBACK"]));
        }
      }));
});

describe("再帰の費用と上限", () => {
  it("木を辿る問い合わせは、辿った行だけを読み、段の数に比例して往復する", async () => {
    const probe = new StorageProbe();
    const c = new SimCluster<V2CoprocessorPlan>({ seed: 5, regions: 4, coprocessorRunner: runV2Coprocessor, storageProbe: probe });
    const engine = new SqlEngine(c.client);
    const oracle = new SqliteOracle();
    try {
      const exec = async (sql: string) => {
        oracle.run(sql);
        await engine.run(sql);
      };
      await exec("CREATE TABLE cat (id INTEGER PRIMARY KEY, parent INTEGER, name TEXT)");
      await exec("CREATE INDEX cat_parent ON cat (parent)");
      await exec("CREATE TABLE item (id INTEGER PRIMARY KEY, cat INTEGER, body TEXT)");
      await exec("CREATE INDEX item_cat ON item (cat)");
      // 3,000 行の森。1 の下は 4 分木で 5 段、341 行。
      const rows = Array.from({ length: 3000 }, (_, k) => k + 1).map((i) => `(${i}, ${i === 1 ? "NULL" : i <= 341 ? Math.floor((i + 2) / 4) : i <= 348 ? "NULL" : i - 7}, 'c${i}')`);
      for (let i = 0; i < rows.length; i += 500) await exec(`INSERT INTO cat VALUES ${rows.slice(i, i + 500).join(", ")}`);
      for (let i = 0; i < 3000; i += 500) await exec(`INSERT INTO item VALUES ${Array.from({ length: 500 }, (_, k) => `(${i + k}, ${i + k + 1}, 'b')`).join(", ")}`);
      const tree = (tail: string, from = "cat JOIN r ON cat.parent = r.id") =>
        `WITH RECURSIVE r(id, d) AS (SELECT id, 0 FROM cat WHERE id = 1 UNION ALL SELECT cat.id, d + 1 FROM ${from}${tail}`;
      const cases: [string, string, number, number][] = [
        ["幅優先", tree(") SELECT * FROM r"), 700, 60],
        ["深さ優先", tree(" ORDER BY 2 DESC, 1) SELECT * FROM r"), 700, 200],
        ["名前まで結合", tree(") SELECT r.d, cat.name FROM r JOIN cat ON cat.id = r.id"), 1100, 70],
        ["作業表が後ろの 3 表結合", tree(") SELECT count(*) FROM r", "item JOIN cat ON item.cat = cat.id JOIN r ON cat.parent = r.id"), 1100, 70],
        ["辿った先の行", tree(") SELECT item.* FROM r JOIN item ON item.cat = r.id"), 1400, 70],
        ["根まで", "WITH RECURSIVE r(id, p) AS (SELECT id, parent FROM cat WHERE id = 341 UNION ALL SELECT cat.id, cat.parent FROM cat JOIN r ON cat.id = r.p) SELECT * FROM r", 20, 20],
        ["LIMIT", tree(" LIMIT 6) SELECT * FROM r"), 60, 20],
      ];
      for (const [name, sql, maxRows, maxRpcs] of cases) {
        probe.reset();
        c.resetRpcStats();
        const got = await engine.run(sql);
        const read = probe.accesses.reduce((n, a) => n + a.rows.length, 0);
        const rpcs = [...c.regionRpcCounts.values()].reduce((n, x) => n + x, 0);
        expect(compareStrictResults(oracle.run(sql), got, { sortMode: /ORDER BY/.test(sql) ? "nosort" : "rowsort" }), name).toMatchObject({ ok: true });
        expect(read, `読んだ行 (${name})`).toBeLessThanOrEqual(maxRows);
        expect(rpcs, `往復 (${name})`).toBeLessThanOrEqual(maxRpcs);
      }
    } finally {
      oracle.close();
      c.close();
    }
  });

  it("分散実行 (Tier 2) でも同じ答えになる", async () => {
    const c = new SimCluster<V2CoprocessorPlan>({ seed: 9, regions: 4, coprocessorRunner: runV2Coprocessor });
    const engine = new SqlEngine(c.client);
    const oracle = new SqliteOracle();
    try {
      for (const sql of TREE) {
        oracle.run(sql);
        await engine.run(sql);
      }
      for (const sql of [
        "WITH RECURSIVE r(id, d) AS (SELECT id, 0 FROM t WHERE id = 1 UNION ALL SELECT t.id, d + 1 FROM t JOIN r ON t.parent = r.id) SELECT * FROM r ORDER BY 1",
        "WITH RECURSIVE r(id) AS (SELECT 2 UNION SELECT t.id FROM t LEFT JOIN r ON t.parent = r.id) SELECT * FROM r ORDER BY 1",
        "WITH RECURSIVE r(id) AS (SELECT 3 UNION SELECT t.id FROM t, r WHERE t.parent = r.id ORDER BY 1 DESC LIMIT 2) SELECT t.* FROM t WHERE id IN (SELECT id FROM r) ORDER BY 1",
      ])
        expect(compareStrictResults(oracle.run(sql), await c.run(c.mpp().run(sql))), sql).toMatchObject({ ok: true });
    } finally {
      oracle.close();
      c.close();
    }
  });

  it("終わらない再帰は明示の誤りになる", async () => {
    const engine = new SqlEngine(new InMemTxnClient({ regionSpans: buildRandomRegionSpans(1, 1) }), { maxMemoryBytes: 1 << 20 });
    const rec = (body: string, tail = "SELECT count(*) FROM r") => engine.run(`WITH RECURSIVE r(x) AS (${body}) ${tail}`);
    await expect(rec("SELECT 1 UNION ALL SELECT x FROM r")).rejects.toThrow(/more than 1000000 rows/);
    await expect(rec("SELECT 1 UNION SELECT x + 1 FROM r")).rejects.toThrow(ResourceLimitError);
    await expect(rec("SELECT 1 UNION ALL SELECT x + 1 FROM r UNION ALL SELECT x FROM r")).rejects.toThrow(/recursive query memory limit/);
    // 外側の LIMIT で足りれば、終わらない再帰でも、着かない行の誤りがあっても答えが返る。
    expect((await rec("SELECT 1 UNION ALL SELECT x + 1 FROM r", "SELECT x FROM r LIMIT 5 OFFSET 100")).rows.length).toBe(5);
    const big = "SELECT 9223372036854775800 UNION ALL SELECT abs(x + 1 - 9223372036854775807 - 1) FROM r";
    expect((await rec(big, "SELECT x FROM r LIMIT 1")).rows.length).toBe(1);
  }, 60_000);
});
