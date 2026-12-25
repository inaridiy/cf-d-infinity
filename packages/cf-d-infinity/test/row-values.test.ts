// 行値 `(a, b) = (?, ?)`・`<`・BETWEEN・IS・IN (…)・IN (SELECT …)・CASE を SQLite と厳密に比べる。
//
// - NULL の 3 値論理、型の混ざり、照合、副問い合わせとの比較、未確定の書込、4 通りの配置
// - 組の境界のページ送り `WHERE (created_at, id) < (?, ?) ORDER BY created_at DESC, id DESC LIMIT n` は、複合索引で境界から
//   約 n 行だけを読む。同じ時刻の行が何千あっても増えない。手で展開した `a < ? OR (a = ? AND b < ?)` も同じ

import { describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlInt, type SqlValue } from "../src/value";
import { SqliteOracle, compareStrictResults } from "./oracle/sqlite-oracle";
import { DiffWorld, seedRange } from "./sim/diff-world";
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

const OPS = ["=", "==", "!=", "<>", "<", "<=", ">", ">=", "IS", "IS NOT", "IS DISTINCT FROM", "IS NOT DISTINCT FROM"];

describe("行値の比較", () => {
  it("3 値論理: 全ての演算子と NULL の位置", () =>
    world(1, async (w) => {
      const vals = ["1", "2", "NULL"];
      const pairs = vals.flatMap((a) => vals.map((b) => `(${a}, ${b})`));
      for (const op of OPS)
        await w.check(`SELECT ${pairs.flatMap((l) => pairs.map((r) => `${l} ${op} ${r}`)).join(", ")}`, [], { ignoreColumnNames: true });
      const some = ["(1, 1)", "(1, NULL)", "(2, 1)", "(NULL, 2)"];
      for (const not of ["", "NOT "])
        for (const l of some)
          await w.check(
            `SELECT ${some.flatMap((a) => some.map((b) => `${l} ${not}BETWEEN ${a} AND ${b}`)).join(", ")},
              ${some.flatMap((a) => some.map((b) => `${l} ${not}IN (${a}, ${b}), ${l} ${not}IN (VALUES ${a}, ${b}), ${l} ${not}IN (SELECT * FROM (VALUES ${a}, ${b}))`)).join(", ")}`,
            [],
            { ignoreColumnNames: true },
          );
    }));

  it("副問い合わせ・CASE・3 列・照合・誤り", () =>
    world(2, async (w) => {
      await w.checkAll([
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b TEXT COLLATE NOCASE, c)",
        "CREATE INDEX t_ab ON t (a, b)",
        "CREATE TABLE u (x INTEGER, y TEXT, PRIMARY KEY (x, y)) WITHOUT ROWID",
        "CREATE TABLE two (p, q TEXT)",
        "INSERT INTO t VALUES (1,1,'a',1.0),(2,1,'B',NULL),(3,2,'a','1'),(4,NULL,'b',x'61'),(5,2,NULL,5),(6,3,'c',3)",
        "INSERT INTO u VALUES (1,'A'),(1,'b'),(2,'a'),(3,'zz')",
        "INSERT INTO two VALUES (1,'a'),('2','a'),(NULL,'c'),(1.0,'B')",
      ]);
      const ok = [
        "SELECT (1, 2) = (SELECT 1, 2), (SELECT 1, 2) < (1, 3), (SELECT 1, 2) = (SELECT 1, 2), (1, 2) = (SELECT 1, 2 WHERE 0)",
        "SELECT (1, 2) BETWEEN (SELECT 1, 1) AND (SELECT 1, 3), (1, 2) = (VALUES (1, 3), (1, 2)), ((1, 2)) = (1, 2)",
        "SELECT CASE (1, 2) WHEN (1, 3) THEN 'x' WHEN (1, 2) THEN 'y' ELSE 'z' END, CASE (1, NULL) WHEN (1, 2) THEN 'y' ELSE 'z' END",
        "SELECT ('a', 'b') = ('A' COLLATE NOCASE, 'b'), ('a' COLLATE NOCASE, 'b') = ('A', 'b'), ('a', 1) = ('a', 1.0), ('1', 1) = (1, 1)",
        "SELECT (1, 2) IN (), (1, 2) NOT IN (), (1, 2) IN u, (3, 'zz') IN u, (3, 'zz') NOT IN u",
        "SELECT id FROM t WHERE (a, b) = (1, 'b')",
        "SELECT id FROM t WHERE (a, b) = ('1', 'b')",
        "SELECT id FROM t WHERE (b, a) = ('A', 2)",
        "SELECT id FROM t WHERE (a, b, id) > (1, 'a', 1) ORDER BY id",
        "SELECT id FROM t WHERE (a, b, id) <= (2, 'a', 3) ORDER BY id",
        "SELECT id FROM t WHERE (a, b) IS (NULL, 'B')",
        "SELECT id FROM t WHERE (a, b) IS NOT (NULL, 'B') ORDER BY id",
        "SELECT id FROM t WHERE (a, b) IN (SELECT x, y FROM u) ORDER BY id",
        "SELECT id FROM t WHERE (a, b) NOT IN (SELECT x, y FROM u) ORDER BY id",
        "SELECT id FROM t WHERE (a, b) NOT IN (SELECT p, q FROM two WHERE p IS NOT NULL) ORDER BY id",
        "SELECT id FROM t WHERE (a, b) IN (SELECT p, q FROM two) ORDER BY id",
        "SELECT id, (a, b) IN (SELECT p, q FROM two), (a, b) NOT IN (SELECT p, q FROM two), (c, a) IN two FROM t ORDER BY id",
        "SELECT id FROM t WHERE (a, b) IN (SELECT x, y FROM u WHERE u.x = t.c) ORDER BY id",
        "SELECT id FROM t WHERE (a, b) IN (SELECT x, y FROM u UNION SELECT p, q FROM two) ORDER BY id",
        "SELECT id FROM t WHERE (a, b) IN ((1, 'A'), (2, 'zz'), (NULL, 'b'), (3, 'C')) ORDER BY id",
        "SELECT id FROM t WHERE (a, b) IN (VALUES (1, 'a'), (2, 'a'), ('3', 'c')) ORDER BY id",
        "SELECT id FROM t WHERE (a, b) NOT IN (VALUES (1, 'a'), (2, 'zz')) ORDER BY id",
        "SELECT id FROM t WHERE (id, a) IN (VALUES (1, 1), (2, 2), (6, 3)) ORDER BY id",
        "SELECT x, y FROM u WHERE (x, y) IN ((1, 'A'), (2, 'A'), (3, 'zz')) ORDER BY x",
        "SELECT x, y FROM u WHERE (x, y) > (1, 'A') ORDER BY x, y",
        "SELECT t.id, u.x, u.y FROM t JOIN u ON (t.a, t.b) = (u.x, u.y) ORDER BY 1, 2, 3",
        "SELECT t.id, u.x, u.y FROM t LEFT JOIN u ON (u.x, u.y) = (t.a, t.b) AND (t.id, u.x) > (1, 1) ORDER BY 1, 2, 3",
        "SELECT id, (SELECT count(*) FROM u WHERE (x, y) < (t.a, t.b)) FROM t ORDER BY id",
        "SELECT a, count(*) FROM t GROUP BY a HAVING (a, count(*)) > (1, 1) ORDER BY a",
        "SELECT id FROM t WHERE (a, b) = (SELECT x, y FROM u WHERE u.x = t.a ORDER BY y DESC LIMIT 1) ORDER BY id",
        "SELECT id FROM t WHERE a < 2 OR (a = 2 AND b < 'b') ORDER BY id",
        "SELECT id FROM t WHERE (a = 1 AND b = 'b') OR (a = 2 AND b IS NULL) OR a = 3 ORDER BY id",
        "DELETE FROM t WHERE (a, id) >= (2, 5) RETURNING id",
        "SELECT sum((a, b) = (1, 'a')) FROM t",
      ];
      for (const sql of ok) await w.check(sql, [], { ignoreColumnNames: true });
      for (const sql of [
        "SELECT (1, 2)",
        "SELECT (1, 2) = 1",
        "SELECT 1 = (1, 2)",
        "SELECT (1, 2) = (1, 2, 3)",
        "SELECT (1, 2) = (SELECT 1)",
        "SELECT (1, 2) + 1",
        "SELECT (1, 2) IS NULL",
        "SELECT (1, 2) LIKE (1, 2)",
        "SELECT NOT (1, 2)",
        "SELECT max((1, 2))",
        "SELECT abs((1, 2))",
        "SELECT (1, (2, 3)) = (1, (2, 3))",
        "SELECT CASE WHEN (1, 2) THEN 1 END",
        "SELECT (1, 2) COLLATE NOCASE = (1, 2)",
        "SELECT 1 WHERE (1, 2)",
        "SELECT (1, 2) BETWEEN 1 AND 2",
        "SELECT (1, 2) IN (1, 2)",
        "SELECT (1, 2) IN ((1, 2), 3)",
        "SELECT (1, 2) IN (SELECT 1)",
        "SELECT (1, 2) IN (SELECT 1, 2, 3)",
        "SELECT 1 IN (SELECT 1, 2)",
        "SELECT (a, b) IN u FROM (SELECT 1 AS a, 2 AS b, 3 AS c) WHERE (a, b, c) IN u",
        "SELECT (SELECT 1, 2)",
        "SELECT (SELECT 1, 2) IS NULL",
        "UPDATE t SET a = (1, 2)",
        "UPDATE t SET a = (SELECT 1, 2)",
        "INSERT INTO two VALUES ((1, 2), 3)",
      ])
        await w.check(sql, [], { errorText: true });
    }));
});

describe("乱数で作った行値の述語", () => {
  for (const seed of seedRange(12))
    it(`seed ${seed}`, () =>
      world(seed, async (w) => {
        const rng = new SeededRng(seed);
        const pick = <T>(xs: readonly T[]): T => xs[rng.int(0, xs.length)]!;
        const val = () => pick(["NULL", "0", "1", "2", "3", "1.5", "'1'", "'a'", "'B'", "'b'", "x'61'"]);
        const dir = () => pick(["", " DESC"]);
        await w.checkAll([
          `CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b TEXT COLLATE ${pick(["NOCASE", "BINARY"])}, c, d REAL)`,
          "CREATE TABLE s (a, b, c INTEGER, d TEXT, PRIMARY KEY (c, d)) WITHOUT ROWID",
          `CREATE INDEX t1 ON t (a${dir()}, b${dir()})`,
          `CREATE INDEX t2 ON t (c${dir()}, a${dir()}, d${dir()})`,
          ...(rng.int(0, 2) ? [`CREATE UNIQUE INDEX t3 ON t (d${dir()}, id${dir()})`] : []),
          ...(rng.int(0, 2) ? ["CREATE INDEX t4 ON t (a, b, c) WHERE a IS NOT NULL"] : []),
          `INSERT INTO t VALUES ${Array.from({ length: 30 }, (_, i) => `(${i}, ${val()}, ${val()}, ${val()}, ${val()})`).join(", ")}`,
          `INSERT INTO s VALUES ${Array.from({ length: 12 }, (_, i) => `(${val()}, ${val()}, ${i % 4}, '${i}')`).join(", ")}`,
        ]);
        const columns = ["a", "b", "c", "d", "id"];
        for (let i = 0; i < 40; i++) {
          const n = rng.int(2, 4);
          const cols = Array.from({ length: n }, () => pick(columns));
          const row = () => `(${cols.map(() => val()).join(", ")})`;
          const lhs = `(${cols.join(", ")})`;
          const pred = pick([
            () => `${lhs} ${pick(OPS)} ${row()}`,
            () => `${row()} ${pick(OPS)} ${lhs}`,
            () => `${lhs} ${pick(["", "NOT "])}BETWEEN ${row()} AND ${row()}`,
            () => `${lhs} ${pick(["", "", "NOT "])}IN (${Array.from({ length: rng.int(1, 6) }, row).join(", ")})`,
            () => `${lhs} ${pick(["", "", "NOT "])}IN (VALUES ${Array.from({ length: rng.int(1, 6) }, row).join(", ")})`,
            () => `(a, ${pick(["b", "c", "d"])}) ${pick(["", "", "NOT "])}IN (SELECT ${pick(["a", "c"])}, ${pick(["b", "d", "a"])} FROM s${pick(["", " WHERE s.c < 3", " WHERE s.c = t.id % 4"])})`,
            () => `(${cols[0]} ${pick(["<", ">", "<="])} ${val()} OR (${cols[0]} = ${val()} AND ${cols[1]} ${pick(["<", ">", ">=", "="])} ${val()}))`,
            () => `(${Array.from({ length: rng.int(2, 4) }, () => `(a = ${val()} AND b ${pick(["=", ">", "IS"])} ${val()})`).join(" OR ")})`,
          ])();
          const extra = rng.int(0, 3) ? "" : ` AND a ${pick(["=", ">", "<="])} ${val()}`;
          const order = pick([["a", "b"], ["c", "a", "d"], ["d", "id"], ["a"], ["b", "a"], ["a", "b", "id"]]).map((c) => c + (seed % 2 ? pick([" DESC", ""]) : i % 2 ? " DESC" : ""));
          const tail = order.some((o) => o.startsWith("id")) ? "" : `, id${pick(["", " DESC"])}`;
          await w.check(`SELECT id, a, b FROM t WHERE ${pred}${extra} ORDER BY ${order.join(", ")}${tail}${pick(["", ` LIMIT ${rng.int(1, 6)}`, ` LIMIT 3 OFFSET ${rng.int(0, 3)}`])}`);
          if (i % 8 === 0) await w.check(`SELECT id, ${pred} FROM t ORDER BY id`, [], { ignoreColumnNames: true });
          if (i % 13 === 0) await w.check(`UPDATE t SET (a, d) = (${val()}, ${val()}) WHERE ${pred}${extra}${rng.int(0, 2) ? " RETURNING *" : ""}`);
          if (i === 20) await w.checkAll(["BEGIN", `DELETE FROM t WHERE ${lhs} > ${row()}`, `INSERT INTO t VALUES (100, 1, 'a', 1, 1), (101, 1, 'a', 2, NULL)`]);
          if (i === 30) await w.check("COMMIT");
        }
      }));
});

describe("行値の IN の一覧は、IN (VALUES …) と同じ", () => {
  // 右辺の列の親和性と照合は、列を並べた式ではなく VALUES の列のもの。左辺は 1 度だけ評価し、右辺は当たった後の組も評価する。
  for (const seed of seedRange(12))
    it(`seed ${seed}`, () =>
      world(seed, async (w) => {
        const rng = new SeededRng(seed * 29 + 3);
        const pick = <T>(xs: readonly T[]): T => xs[rng.int(0, xs.length)]!;
        const val = () => pick(["NULL", "0", "1", "2", "1.0", "'1'", "'a'", "'A'", "'b'", "x'61'", "-1"]);
        await w.checkAll([
          "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b TEXT COLLATE NOCASE, c, d REAL)",
          "CREATE INDEX t_ab ON t (a, b)",
          "CREATE TABLE s (x INTEGER, y TEXT)",
          `INSERT INTO t VALUES ${Array.from({ length: 12 }, (_, i) => `(${i}, ${val()}, ${val()}, ${val()}, ${val()})`).join(", ")}`,
          `INSERT INTO s VALUES ${Array.from({ length: 5 }, () => `(${val()}, ${val()})`).join(", ")}`,
        ]);
        const plain = (): string =>
          pick([val, val, val, () => pick(["a", "c", "d", "id"]), () => `CAST(${val()} AS ${pick(["TEXT", "INTEGER"])})`, () => pick(["abs(a)", "a + 1", "lower(b)", "(SELECT max(x) FROM s)", "(SELECT y FROM s WHERE x = t.id ORDER BY y LIMIT 1)", "abs(-1)"])])();
        const collated = (): string => pick([plain, () => "b", () => `${val()} COLLATE ${pick(["NOCASE", "BINARY"])}`])();
        // 桁あふれの誤りになる項。当たった組より後ろにあっても誤りになる。
        const fails = () => (rng.int(0, 12) === 0 ? "abs(-9223372036854775807 - 1)" : plain());
        const list = (n: number, of: () => string) => `(${Array.from({ length: rng.int(1, 5) }, () => `(${Array.from({ length: n }, of).join(", ")})`).join(", ")})`;
        for (let i = 0; i < 40; i++) {
          if (i === 25) await w.checkAll(["BEGIN", "INSERT INTO t VALUES (100, 1, 'a', 1, 1)", "DELETE FROM t WHERE id = 3"]);
          const n = rng.int(2, 4);
          const lhs = `(${Array.from({ length: n }, () => pick([() => pick(["a", "b", "c", "d", "id"]), collated])()).join(", ")})`;
          const not = pick(["", "", "NOT "]);
          await w.check(`SELECT id, ${lhs} ${not}IN ${list(n, i % 3 ? plain : fails)} AS r FROM t ORDER BY id`);
          await w.check(`SELECT id FROM t WHERE (a, b) ${not}IN ${list(2, pick([val, plain]))} ORDER BY id`);
          // 右辺が照合を持つとき、SQLite は当たるかどうかを右辺の照合で、当たらない答えが NULL か 0 かを左辺の照合で決める。
          // D∞ はどちらも同じ照合で決めるので、当たるかどうかだけを比べる。
          await w.check(`SELECT id, (${lhs} IN ${list(n, collated)}) IS TRUE AS r FROM t ORDER BY id`);
          await w.check(`SELECT id FROM t WHERE (a, b) IN ${list(2, collated)} ORDER BY id`);
          await w.check(`SELECT a, (a, count(*)) ${not}IN ((1, ${pick(["1", "sum(id)", "max(id)"])}), (${pick(["min(a)", "2"])}, 2)) FROM t GROUP BY a ORDER BY a`, [], { ignoreColumnNames: true });
        }
        await w.check("ROLLBACK");
        await w.check("SELECT ('1', 1) IN ((a, 1), (2, 2)) AS r, ('A', 1) IN (('a' COLLATE NOCASE, 1), ('b', 1)) AS q FROM t WHERE id = 1");
        // 左辺の乱数は 1 度だけ引く。項ごとに引き直すと、どちらにも当たらない行が出る。
        await w.check("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200) SELECT sum((random() & 1, 1) IN ((0, 1), (1, 1))) AS r FROM n");
      }));
});

describe("組の境界のページ送りは、複合索引で約 n 行だけを読む", () => {
  const ROWS = 3000;
  const setup = async (index: string[]) => {
    const probe = new StorageProbe();
    const c = new SimCluster<V2CoprocessorPlan>({ seed: 7, regions: 2, coprocessorRunner: runV2Coprocessor, storageProbe: probe });
    const engine = new SqlEngine(c.client);
    const oracle = new SqliteOracle();
    const exec = async (sql: string) => {
      oracle.run(sql);
      await engine.run(sql);
    };
    await exec("CREATE TABLE ev (id INTEGER PRIMARY KEY, org INTEGER, created_at INTEGER, body TEXT)");
    // 時刻 500 に 2,000 行が集まる (まとめて入れた行はどれも同じ時刻を持つ)。
    for (let at = 0; at < ROWS; at += 500)
      await exec(
        `INSERT INTO ev VALUES ${Array.from({ length: 500 }, (_, k) => at + k)
          .map((i) => `(${i}, ${i % 3}, ${i >= 500 && i < 2500 ? 500 : i}, 'b${i}')`)
          .join(", ")}`,
      );
    for (const sql of index) await exec(sql);
    return { probe, c, engine, oracle, close: () => (oracle.close(), c.close()) };
  };
  const cases: [string, string[], string][] = [
    ["行値、降順", ["CREATE INDEX i ON ev (created_at, id)"], "SELECT * FROM ev WHERE (created_at, id) < (?1, ?2) ORDER BY created_at DESC, id DESC LIMIT 20"],
    ["行値、昇順", ["CREATE INDEX i ON ev (created_at, id)"], "SELECT * FROM ev WHERE (created_at, id) > (?1, ?2) ORDER BY created_at, id LIMIT 20"],
    ["降順の索引", ["CREATE INDEX i ON ev (created_at DESC, id DESC)"], "SELECT * FROM ev WHERE (created_at, id) < (?1, ?2) ORDER BY created_at DESC, id DESC LIMIT 20"],
    ["先頭に等値の列", ["CREATE INDEX i ON ev (org, created_at, id)"], "SELECT * FROM ev WHERE org = 1 AND (created_at, id) < (?1, ?2) ORDER BY created_at DESC, id DESC LIMIT 20"],
    ["手で展開した OR", ["CREATE INDEX i ON ev (created_at, id)"], "SELECT * FROM ev WHERE created_at < ?1 OR (created_at = ?1 AND id < ?2) ORDER BY created_at DESC, id DESC LIMIT 20"],
    ["向きの違う 2 列", ["CREATE INDEX i ON ev (created_at DESC, id)"], "SELECT * FROM ev WHERE created_at < ?1 OR (created_at = ?1 AND id > ?2) ORDER BY created_at DESC, id LIMIT 20"],
    ["索引だけで足りる", ["CREATE INDEX i ON ev (created_at, id)"], "SELECT id, created_at FROM ev WHERE (created_at, id) < (?1, ?2) ORDER BY created_at DESC, id DESC LIMIT 20"],
    ["索引の後ろに付く主キー", ["CREATE INDEX i ON ev (created_at)"], "SELECT * FROM ev WHERE (created_at, id) < (?1, ?2) ORDER BY created_at DESC, id DESC LIMIT 20"],
    ["最初のページ", ["CREATE INDEX i ON ev (created_at, id)"], "SELECT * FROM ev WHERE created_at <= ?1 AND id <> ?2 ORDER BY created_at DESC, id DESC LIMIT 20"],
    ["組の IN", ["CREATE INDEX i ON ev (created_at, id)"], "SELECT * FROM ev WHERE (created_at, id) IN ((?1, ?2), (?1, 700), (3, 3), (?1, 9999)) ORDER BY id"],
    ["組の IN、負の数と関数", ["CREATE INDEX i ON ev (created_at, id)"], "SELECT * FROM ev WHERE (created_at, id) IN ((?1, ?2), (-1, 700), (abs(-3), 3)) ORDER BY id"],
    ["組の IN (VALUES)、主キー先頭", [], "SELECT * FROM ev WHERE (id, org) IN (VALUES (?2, 0), (?1, 2), (7, 1), (8, 0)) ORDER BY id"],
  ];
  for (const [name, index, sql] of cases)
    it(name, async () => {
      const s = await setup(index);
      try {
        for (const [at, id] of [[500, 1500], [500, 501], [2700, 2700], [500, 2499], [200, 200]] as const) {
          const params: SqlValue[] = [sqlInt(BigInt(at)), sqlInt(BigInt(id))];
          s.probe.reset();
          s.c.resetRpcStats();
          const got = await s.engine.run(sql, params);
          expect(compareStrictResults(s.oracle.run(sql, params), got), `${at}, ${id}`).toMatchObject({ ok: true });
          expect(s.probe.accesses.reduce((n, a) => n + a.rows.length, 0), `読んだ行 (${at}, ${id})`).toBeLessThanOrEqual(90);
        }
      } finally {
        s.close();
      }
    });
});
