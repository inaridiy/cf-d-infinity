// 束縛と構文の細かい規則を SQLite と厳密に比べる (SQLite 自身の Tcl の試験で見つかった差)。
//
// - ORDER BY / GROUP BY の番号の項: 括弧・符号・16 進・COLLATE が付いても番号、小数は定数、範囲の外は誤り
// - 同じ名前の CTE と表、`main.` の付いた名前、RECURSIVE のない再帰
// - 副問い合わせだけを並べた IN、DISTINCT のある IN の照合
// - 文字列の literal で書いた名前、2 度書いた列、ない索引の INDEXED BY、窓関数のある VALUES、LIMIT の中の列

import { describe, it } from "vitest";
import { DiffWorld, seedRange } from "./sim/diff-world";
import { SeededRng } from "./sim/virtual-runtime";

async function world(seed: number, fn: (w: DiffWorld) => Promise<void>) {
  const w = new DiffWorld(seed);
  try {
    await fn(w);
  } finally {
    w.close();
  }
}

describe("項・名前・IN の規則は SQLite と同じ", () => {
  for (const seed of seedRange(10))
    it(`ORDER BY と GROUP BY の番号 seed ${seed}`, () =>
      world(seed, async (w) => {
        const rng = new SeededRng(seed * 7 + 5);
        const pick = <T>(xs: readonly T[]): T => xs[rng.int(0, xs.length)]!;
        await w.checkAll([
          "CREATE TABLE t (id INTEGER PRIMARY KEY, a, b TEXT COLLATE NOCASE)",
          `INSERT INTO t (a, b) VALUES ${Array.from({ length: 14 }, () => `(${pick(["1", "2", "10", "'x'", "'X'", "'y'", "NULL"])}, ${pick(["'p'", "'P'", "'q'", "'Q'", "NULL"])})`).join(", ")}`,
        ]);
        const number = () => pick(["1", "2", "3", "0", "4", "-1", "+2", "- -1", "0x2", "1_0", "1.0", "2.5", "1e0", "4294967297", "'1'", "NULL", "1+0"]);
        const wrap = (x: string): string => pick([() => x, () => x, () => `(${x})`, () => `((${x}))`, () => `${x} COLLATE ${pick(["NOCASE", "BINARY", "RTRIM"])}`, () => `(${x} COLLATE NOCASE)`, () => `(${x}) COLLATE NOCASE COLLATE BINARY`])();
        const term = () => wrap(pick([number, number, () => pick(["a", "b", "z", "t.b", "id"])])());
        const dir = () => pick(["", " DESC", " NULLS LAST"]);
        for (let i = 0; i < 40; i++) {
          await w.check(`SELECT a, b AS z, id FROM t ORDER BY ${term()}${dir()}, ${pick(["id", "3"])}`);
          await w.check(`SELECT b, a, count(*), min(id) AS m FROM t GROUP BY ${term()}, ${wrap(number())} ORDER BY m`.replace(/SELECT b, a/, "SELECT 1, 2"));
          await w.check(`SELECT a, b, id FROM t WHERE id < 9 ${pick(["UNION", "UNION ALL", "EXCEPT", "INTERSECT"])} SELECT a, b, id FROM t WHERE id > 4 ORDER BY ${wrap(number())}${dir()}, 3`);
          await w.check(`SELECT a, b, id FROM t WHERE id < 9 ${pick(["UNION", "EXCEPT", "INTERSECT"])} SELECT a, b, id FROM t WHERE id > 4 ORDER BY ${pick(["a", "b", "1", "2"])}${dir()} LIMIT 5`);
        }
      }));

  it("番号の項の誤り", () =>
    world(1, async (w) => {
      await w.checkAll(["CREATE TABLE t (a, b)", "INSERT INTO t VALUES (1, 2), (3, 4)"]);
      await w.checkAll(
        ["SELECT a FROM t ORDER BY b, 2", "SELECT a FROM t ORDER BY -1", "SELECT a, b FROM t GROUP BY a, 0", "SELECT a FROM t ORDER BY min(a)", "SELECT a FROM t LIMIT a", "SELECT (SELECT 1 LIMIT t.a) FROM t", "SELECT a FROM t ORDER BY count(*) + 1"],
        { errorText: true },
      );
    }));

  it("ORDER BY の名前は、* で展開した列にも結果列の名前として当たる", () =>
    world(2, async (w) => {
      await w.checkAll([
        "CREATE TABLE p (id INTEGER PRIMARY KEY, c, k)",
        "CREATE TABLE q (id INTEGER PRIMARY KEY, c, k)",
        "INSERT INTO p VALUES (1, 5, 1), (2, 4, 1), (3, 3, 2)",
        "INSERT INTO q VALUES (1, 1, 7), (2, 2, 8), (3, 3, 9)",
        // 両方の表にある名前でも、結果列に出ていれば先のものを指す。
        "SELECT p.*, q.id AS qid FROM p JOIN q ON p.id = q.id ORDER BY c",
        "SELECT p.*, q.id AS qid FROM p JOIN q ON p.id = q.id ORDER BY (C) COLLATE NOCASE DESC, id",
        "SELECT * FROM p JOIN q ON p.id = q.id ORDER BY c",
        "SELECT q.*, p.c FROM p JOIN q ON p.id = q.id ORDER BY c",
        "SELECT DISTINCT p.* FROM p JOIN q ON p.id = q.id ORDER BY c",
        "WITH n AS (SELECT p.* FROM p) SELECT n.*, q.k AS qk FROM n LEFT JOIN q ON q.id = n.id ORDER BY c, id DESC",
        // * の列と同じ名前の別名は、先に書いたほうが当たる。
        "SELECT *, -c AS c FROM p ORDER BY c",
        "SELECT -c AS c, * FROM p ORDER BY c",
        "SELECT *, -c AS c FROM p ORDER BY c + 0",
        "SELECT p.* FROM p JOIN q ON p.id = q.id UNION SELECT q.* FROM p JOIN q ON p.id = q.id ORDER BY c, id",
        "SELECT p.c, p.id, q.c FROM p JOIN q ON p.id = q.id UNION ALL SELECT p.* FROM p JOIN q ON p.id = q.id ORDER BY k, 1, 2",
        "SELECT *, -c AS c FROM p UNION ALL SELECT *, c FROM q ORDER BY c, id",
        "SELECT k, group_concat(c) FROM (SELECT p.*, q.c AS qc FROM p JOIN q ON p.id = q.id ORDER BY c) GROUP BY k ORDER BY k",
      ]);
      await w.checkAll(
        [
          "SELECT p.*, q.id AS qid FROM p JOIN q ON p.id = q.id ORDER BY c + 0",
          "SELECT p.c, q.id FROM p JOIN q ON p.id = q.id ORDER BY c",
          "SELECT p.*, q.id AS qid FROM p JOIN q ON p.id = q.id GROUP BY k",
          "SELECT p.*, q.id AS qid FROM p JOIN q ON p.id = q.id WHERE c > 3",
        ],
        { errorText: true },
      );
    }));

  it("CTE と表の名前", () =>
    world(2, async (w) => {
      await w.checkAll([
        "CREATE TABLE n (x)",
        "INSERT INTO n VALUES (100)",
        "WITH n(x) AS (VALUES (1) UNION ALL SELECT x + 1 FROM n WHERE x < 3) SELECT * FROM n",
        "WITH n(x) AS (VALUES (1) UNION ALL SELECT x + 1 FROM main.n WHERE x < 300) SELECT * FROM n",
        "WITH n AS (SELECT * FROM n) SELECT * FROM n",
        "WITH n AS (SELECT * FROM main.n) SELECT * FROM n",
        "WITH n AS (SELECT 4 AS a) SELECT * FROM main.n",
        "WITH n AS (SELECT 4 AS a) SELECT m.x, n.a FROM main.n AS m, n",
        "WITH a AS (SELECT * FROM b), b AS (SELECT 5 AS z) SELECT * FROM a",
        "WITH a AS (SELECT * FROM b), b AS (SELECT * FROM a) SELECT * FROM a",
        "WITH n AS (SELECT 1), n AS (SELECT 2) SELECT * FROM n",
        "WITH q(a, b) AS (SELECT 1) SELECT 3",
        "WITH q(a, b) AS (SELECT 1) SELECT * FROM q",
      ]);
    }));

  it("IN の右辺", () =>
    world(3, async (w) => {
      await w.checkAll([
        "CREATE TABLE t (a, c TEXT COLLATE NOCASE)",
        "INSERT INTO t VALUES ('b', 'one'), ('A', 'ONE'), ('a', 'two'), (NULL, 'Two'), ('c', NULL)",
      ]);
      for (const not of ["", "NOT "])
        await w.checkAll([
          `SELECT a FROM t WHERE a ${not}IN ((SELECT a FROM t WHERE a > 'a'))`,
          `SELECT a FROM t WHERE a ${not}IN (((SELECT a FROM t WHERE a > 'a')))`,
          `SELECT a FROM t WHERE a ${not}IN ((SELECT max(a) FROM t WHERE a > 'a'), 'x')`,
          `SELECT a FROM t WHERE a ${not}IN ((VALUES ('a'), ('b')))`,
          `SELECT a FROM t WHERE a ${not}IN (('a'))`,
          `SELECT a FROM t WHERE (a, c) ${not}IN ((SELECT a, c FROM t WHERE a > 'a'))`,
          `SELECT c FROM t WHERE c ${not}IN (SELECT DISTINCT c FROM t WHERE c IS NOT NULL)`,
          `SELECT count(*) FROM t AS x WHERE x.c COLLATE BINARY ${not}IN (SELECT DISTINCT c FROM t WHERE c IS NOT NULL)`,
          `SELECT count(*) FROM t AS x WHERE x.c COLLATE BINARY ${not}IN (SELECT c FROM t WHERE c IS NOT NULL)`,
          `SELECT * FROM (SELECT c AS y, a AS x FROM t) AS s WHERE (x, y) ${not}IN (SELECT 'b', 'one' UNION ALL SELECT 'zz', 'ONE')`,
        ]);
    }));

  it("文字列の literal で書いた名前と、2 度書いた列", () =>
    world(4, async (w) => {
      await w.checkAll([
        "CREATE TABLE 'x y' ('a' INTEGER PRIMARY KEY, 'b c' TEXT CONSTRAINT 'n1' NOT NULL CONSTRAINT trailing, d DEFAULT 7 CONSTRAINT 'last')",
        "CREATE INDEX 'i 1' ON 'x y' (d)",
        "INSERT INTO 'x y' ('a', 'b c') VALUES (1, 'q'), (2, 'r')",
        "UPDATE 'x y' SET 'b c' = 'k' WHERE \"x y\".'a' = 2",
        "SELECT 'x y'.'a', \"x y\".'b c', 'a' FROM 'x y' ORDER BY 1",
        "SELECT 'x y'.*, 'main'.'x y'.'d' FROM 'x y' ORDER BY 1",
        "SELECT count(*) FROM 'x y' AS 'p' JOIN 'x y' 'q' USING ('a')",
        "WITH 'w w' ('m') AS (SELECT 5) SELECT 'w w'.'m' FROM 'w w'",
        "SELECT * FROM 'x y' INDEXED BY 'i 1' WHERE d = 7 ORDER BY a",
        "DELETE FROM 'x y' WHERE a = 2",
        "SELECT * FROM 'x y'",
        "CREATE TABLE d (a, b, c)",
        "INSERT INTO d (a, b, c, a) VALUES (1, 2, 3, 4)",
        "INSERT INTO d (b, a, b) SELECT 5, 6, 7 UNION ALL SELECT 8, 9, 10",
        "UPDATE d SET a = a + 1, a = a + 5 WHERE c = 3",
        "SELECT * FROM d ORDER BY a, b",
        "CREATE TABLE e (a INTEGER PRIMARY KEY, b)",
        "INSERT INTO e (a, b, a, b) VALUES (1, 2, 3, 4)",
        "SELECT * FROM e",
        "CREATE TABLE f (a, CONSTRAINT c1 UNIQUE (a), CONSTRAINT c2)",
        "INSERT INTO f VALUES (1), (1)",
      ]);
    }));

  it("INDEXED BY・VALUES・注釈・導出表の列の名前", () =>
    world(5, async (w) => {
      await w.checkAll([
        "CREATE TABLE t (a, b)",
        "CREATE TABLE u (k, w)",
        "CREATE INDEX i ON t (a)",
        "INSERT INTO t VALUES (1, 2), (3, 4)",
        "INSERT INTO u VALUES (1, 'one'), (3, 'three')",
        "SELECT * FROM t INDEXED BY nope",
        "SELECT * FROM t INDEXED BY i WHERE a = 1",
        "SELECT * FROM u INDEXED BY i WHERE k = 1",
        "SELECT * FROM t NOT INDEXED WHERE a = 1",
        "UPDATE t INDEXED BY nope SET a = 1",
        "DELETE FROM t INDEXED BY nope",
        "UPDATE t INDEXED BY i SET b = 9 WHERE a = 1",
        "DELETE FROM t INDEXED BY i WHERE a = 77",
        "VALUES (row_number() OVER ())",
        "SELECT * FROM (VALUES (sum(2) OVER (), 'x'), (3, count(*) OVER ()))",
        "SELECT 1 /*",
        "SELECT 1 /* x",
        "SELECT 1 /**/",
        "SELECT count(), count() FILTER (WHERE a > 1) FROM t",
        "SELECT * FROM (SELECT a COLLATE nocase, b + 1 FROM t) AS d ORDER BY a",
        "SELECT * FROM (SELECT k COLLATE nocase FROM u) JOIN u USING (k) ORDER BY 1",
        "WITH c AS (SELECT k COLLATE rtrim COLLATE nocase, w FROM u) SELECT c.k, w FROM c ORDER BY 1",
        "SELECT a COLLATE nocase FROM t ORDER BY 1",
        `SELECT count(*) FROM ${Array.from({ length: 65 }, (_, i) => `(SELECT 1) AS x${i}`).join(", ")}`,
        "UPDATE t SET rowid = 50 WHERE a = 1",
        "UPDATE t SET _rowid_ = rowid + 1",
        "SELECT rowid, * FROM t ORDER BY 1",
      ]);
    }));
});
