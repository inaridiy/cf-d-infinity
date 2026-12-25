// OR REPLACE が NOT NULL の列の NULL を既定値に置き換えることと、LIMIT / OFFSET の値の型を、SQLite と厳密に比べる。

import { describe, it } from "vitest";
import { sqlBlob, sqlInt, sqlReal, sqlText, type SqlValue } from "../src/value";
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

describe("OR REPLACE の下の NOT NULL", () => {
  it("書き方ごとの答えと誤り", () =>
    world(1, (w) =>
      w.checkAll([
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT NOT NULL DEFAULT 'da', b INT NOT NULL, c TEXT DEFAULT 'dc', d TEXT NOT NULL DEFAULT CURRENT_DATE, e INT UNIQUE NOT NULL DEFAULT 5)",
        "INSERT OR REPLACE INTO t(id, a, b) VALUES (1, NULL, 1)",
        "REPLACE INTO t(id, a, b, c, e) VALUES (2, NULL, 2, NULL, NULL)",
        "INSERT OR REPLACE INTO t(id, a, b) VALUES (3, NULL, NULL)",
        "SELECT id,a,b,c,length(d),e FROM t",
        "UPDATE OR REPLACE t SET a = NULL, d = NULL WHERE id = 2",
        "UPDATE OR REPLACE t SET b = NULL WHERE id = 2",
        "UPDATE OR IGNORE t SET a = NULL WHERE id = 2",
        "INSERT OR IGNORE INTO t(id, a, b) VALUES (9, NULL, 1)",
        "INSERT OR IGNORE INTO t(id, a, b, e) VALUES (9, 'x', NULL, 8), (10, 'x', 1, 9)",
        "SELECT id,a,b,c,length(d),e FROM t",
        "REPLACE INTO t(id, a, b, e) SELECT 20, NULL, 1, 21 UNION ALL SELECT 21, 'k', 2, NULL",
        "SELECT id,a,b,c,length(d),e FROM t",
        "REPLACE INTO t(id, a, b, e) VALUES (30, NULL, 1, 31) ON CONFLICT (id) DO UPDATE SET a = NULL",
        "REPLACE INTO t(id, a, b, e) VALUES (30, NULL, 1, 31) ON CONFLICT (id) DO UPDATE SET a = 'up'",
        "SELECT id,a,b,c,length(d),e FROM t",
        "REPLACE INTO t(id, a, b, e) VALUES (40, NULL, 1, 41) RETURNING a, e",
        "CREATE TABLE n(a TEXT NOT NULL DEFAULT NULL, b)",
        "REPLACE INTO n(a, b) VALUES (NULL, 1)",
        "CREATE TABLE p(k TEXT NOT NULL DEFAULT 'pk' PRIMARY KEY, v) WITHOUT ROWID",
        "REPLACE INTO p VALUES (NULL, 1), (NULL, 2)",
        "SELECT * FROM p",
        "REPLACE INTO t(id, a, b, e) VALUES (30, 'z', 1, 31) ON CONFLICT (id) DO UPDATE SET a = NULL",
        "UPDATE OR REPLACE t SET id = NULL WHERE id = 30",
        "INSERT OR ROLLBACK INTO t(id, a, b) VALUES (50, NULL, 1)",
        "UPDATE OR REPLACE t SET a = NULL, e = NULL RETURNING id, a, e",
        "SELECT id, a, b, c, length(d), e FROM t",
      ]),
    ));

  for (const seed of seedRange(12))
    it(`乱数の REPLACE seed ${seed}`, () =>
      world(seed, async (w) => {
        const rng = new SeededRng(seed * 31 + 5);
        const pick = <T>(xs: readonly T[]) => xs[rng.int(0, xs.length)]!;
        const val = () => pick(["NULL", "NULL", "1", "2", "'2'", "'a'", "'A'", "2.5"]);
        const cols = ["a", "b", "c"];
        const type = () => pick(["INTEGER", "TEXT", "TEXT COLLATE NOCASE", "", "REAL"]);
        const key = pick(["id INTEGER PRIMARY KEY", "id TEXT PRIMARY KEY NOT NULL DEFAULT 'k'", "id"]);
        const column = (c: string) => `${c} ${type()}${pick([" NOT NULL", " NOT NULL", ""])}${pick([" DEFAULT 2", " DEFAULT '2'", " DEFAULT NULL", ""])}${pick([" UNIQUE", "", ""])}`;
        await w.check(`CREATE TABLE t (${[key, ...cols.map(column)].join(", ")})`);
        await w.check(`CREATE INDEX t_ab ON t (a, b)`);
        const row = () => `(${rng.int(1, 6)}, ${val()}, ${val()}, ${val()})`;
        for (let i = 0; i < 30; i++) {
          if (i === 12) await w.check("BEGIN");
          if (i === 24) await w.check(pick(["COMMIT", "ROLLBACK"]));
          const or = pick(["REPLACE", "REPLACE", "IGNORE", "ABORT"]);
          await w.check(
            pick([
              () => `INSERT OR ${or} INTO t VALUES ${row()}, ${row()}`,
              () => `INSERT OR ${or} INTO t (id, a, b, c) SELECT ${rng.int(1, 6)}, ${val()}, ${val()}, ${val()} RETURNING a, b, c`,
              () => `UPDATE OR ${or} t SET ${pick(cols)} = ${val()}, ${pick(cols)} = ${val()} WHERE id = ${rng.int(1, 6)}`,
              () => `INSERT OR ${or} INTO t VALUES ${row()} ON CONFLICT DO UPDATE SET ${pick(cols)} = ${val()}`,
            ])(),
          );
          await w.check("SELECT * FROM t");
        }
      }));
});

describe("LIMIT と OFFSET の値", () => {
  it("literal と式", () =>
    world(2, (w) =>
      w.checkAll([
        "CREATE TABLE t(a)",
        "INSERT INTO t VALUES (1),(2),(3)",
        "SELECT a FROM t ORDER BY a LIMIT NULL",
        "SELECT a FROM t ORDER BY a LIMIT 'x'",
        "SELECT a FROM t ORDER BY a LIMIT '2'",
        "SELECT a FROM t ORDER BY a LIMIT '2.0'",
        "SELECT a FROM t ORDER BY a LIMIT 2.0",
        "SELECT a FROM t ORDER BY a LIMIT 2.5",
        "SELECT a FROM t ORDER BY a LIMIT ' 2 '",
        "SELECT a FROM t ORDER BY a LIMIT x'32'",
        "SELECT a FROM t ORDER BY a LIMIT 1 OFFSET NULL",
        "SELECT a FROM t ORDER BY a LIMIT 1 OFFSET 'x'",
        "SELECT a FROM t ORDER BY a LIMIT 1 OFFSET '1'",
        "SELECT a FROM t ORDER BY a LIMIT -1 OFFSET -3",
        "SELECT a FROM t ORDER BY a LIMIT 0 OFFSET 'x'",
        "SELECT a FROM t WHERE 0 LIMIT NULL",
        "SELECT a FROM t WHERE a = 100 LIMIT 'x'",
        "SELECT 1 LIMIT NULL",
        "SELECT (SELECT a FROM t LIMIT NULL)",
        "SELECT a FROM t ORDER BY a LIMIT NULL",
        "SELECT a FROM t UNION SELECT 9 LIMIT NULL",
        "SELECT a FROM t ORDER BY a LIMIT 9223372036854775807 OFFSET 1",
        "SELECT a FROM t ORDER BY a LIMIT 1e30",
        "SELECT a FROM t WHERE a IN (SELECT a FROM t LIMIT NULL)",
        "SELECT EXISTS (SELECT a FROM t LIMIT NULL)",
        "SELECT EXISTS (SELECT a FROM t LIMIT 0)",
        "SELECT EXISTS (SELECT a FROM t LIMIT 2 OFFSET NULL)",
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM c LIMIT NULL) SELECT count(*) FROM c",
        "SELECT a FROM t ORDER BY a LIMIT (SELECT NULL)",
        "SELECT a FROM t ORDER BY a LIMIT (SELECT 2)",
        "SELECT count(*) FROM (SELECT a FROM t LIMIT NULL)",
      ]),
    ));

  it("引数", () =>
    world(3, async (w) => {
      await w.checkAll(["CREATE TABLE t (a INTEGER PRIMARY KEY, b)", "INSERT INTO t VALUES (1, 'x'), (2, 'y'), (3, 'z'), (4, NULL)"]);
      const values: SqlValue[] = [null, sqlInt(0n), sqlInt(2n), sqlInt(-1n), sqlReal(2), sqlReal(2.5), sqlReal(1e30), sqlText("2"), sqlText("x"), sqlText(""), sqlBlob(new Uint8Array([50]))];
      const queries = [
        "SELECT * FROM t ORDER BY a LIMIT ?",
        "SELECT * FROM t ORDER BY b, a LIMIT ?",
        "SELECT * FROM t WHERE b = 'none' LIMIT ?",
        "SELECT a FROM t UNION ALL SELECT a + 4 FROM t ORDER BY 1 LIMIT ?",
        "SELECT count(*) FROM (SELECT * FROM t LIMIT ?)",
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 9 LIMIT ?) SELECT * FROM c",
        "SELECT a FROM t WHERE a IN (SELECT a FROM t ORDER BY a LIMIT ?) ORDER BY a",
        "SELECT * FROM t ORDER BY a LIMIT 2 OFFSET ?",
        "SELECT * FROM t ORDER BY b DESC, a LIMIT -1 OFFSET ?",
      ];
      for (const sql of queries) for (const v of values) await w.check(sql, [v]);
      // EXISTS の中の LIMIT は、SQLite では 0 かどうかだけを見るので、整数と NULL だけを比べる。
      for (const v of values.slice(0, 4)) await w.check("SELECT a, EXISTS (SELECT 1 FROM t AS i WHERE i.a = t.a LIMIT ?) FROM t", [v]);
    }));
});
