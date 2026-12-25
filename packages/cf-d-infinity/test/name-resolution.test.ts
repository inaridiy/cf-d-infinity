// 名前が何を指すかを SQLite と厳密に比べる。
//
// - SELECT の別名を ON・WHERE・GROUP BY・HAVING・ORDER BY と、その中の副問い合わせで使う (実の列が先、外の段の列より先)
// - 列に当たらない二重引用符の名前は文字列になる
// - JOIN … USING の後の修飾のない列名

import { describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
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

const TABLES = [
  "CREATE TABLE t (a INTEGER, b TEXT COLLATE NOCASE, k INT)",
  "CREATE TABLE u (a INTEGER, z TEXT)",
  "INSERT INTO t VALUES (1, 'x', 1), (2, 'y', 1), (3, 'z', 2), (NULL, 'c', 2)",
  "INSERT INTO u VALUES (1, 'p'), (3, 'q')",
];

describe("名前の指すものは SQLite と同じ", () => {
  it("SELECT の別名", () =>
    world(1, async (w) => {
      await w.checkAll(TABLES);
      await w.checkAll([
        "SELECT a+1 AS c FROM t WHERE c > 2",
        "SELECT a+1 AS b FROM t WHERE b > 2",
        "SELECT a+1 AS rowid FROM t WHERE rowid > 2",
        "SELECT a+1 AS c, a AS c FROM t WHERE c > 2",
        "SELECT a+1 AS c, c+1 AS d FROM t",
        "SELECT a+1 FROM t WHERE \"a+1\" > 2",
        "SELECT a+1 AS c FROM t WHERE t.c > 2",
        "SELECT count(*) AS n FROM t WHERE n > 2",
        "SELECT count(*) AS n FROM t GROUP BY k HAVING n > 1",
        "SELECT count(*) AS n, k FROM t GROUP BY n",
        "SELECT row_number() OVER () AS n FROM t WHERE n > 2",
        "SELECT row_number() OVER (ORDER BY a) AS n FROM t ORDER BY n+1 DESC",
        "SELECT a+1 AS c, (SELECT count(*) FROM u WHERE u.a = c) FROM t",
        "SELECT a+1 AS c FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = c)",
        "SELECT a+1 AS z FROM t WHERE EXISTS (SELECT 1 FROM u WHERE z = 2)",
        "SELECT a+1 AS c FROM t GROUP BY c HAVING c > 2",
        "SELECT a+1 AS c, max(a) FROM t GROUP BY k HAVING c > 2 ORDER BY c",
        "SELECT sum(a) AS s FROM t HAVING s > 1",
        "SELECT sum(a) AS s, s FROM t",
        "SELECT sum(a) AS s FROM t GROUP BY k HAVING sum(s) > 1",
        "SELECT k AS c, sum(a) FROM t GROUP BY k HAVING sum(c) > 1",
        "SELECT a AS c FROM t ORDER BY (SELECT max(u.a) FROM u WHERE u.a <= c), c",
        "SELECT a AS c FROM t WHERE k IN (SELECT 1 AS k UNION SELECT c)",
        "SELECT (SELECT max(z) FROM u WHERE u.a = t.a) AS s FROM t WHERE s IS NOT NULL",
        "SELECT (SELECT max(z) FROM u WHERE u.a = t.a) AS s FROM t WHERE (SELECT s) = 'q'",
        "SELECT a AS c, sum(c) OVER () FROM t",
        "SELECT a AS c, sum(a) OVER (ORDER BY c) FROM t",
        "SELECT a AS c, sum(a) OVER w FROM t WINDOW w AS (ORDER BY c)",
        "SELECT a AS c FROM t LIMIT c",
        "SELECT a AS c FROM t WHERE (c, k) = (1, 1)",
        "SELECT DISTINCT a % 2 AS c FROM t WHERE c = 1",
        "SELECT a AS 'c' FROM t WHERE c = 1",
        "SELECT a c FROM t WHERE c = 1",
        "SELECT a AS c FROM t JOIN u ON c = 1",
        "SELECT t.a AS c FROM t JOIN u ON c = 1",
        "SELECT t.a AS c FROM t LEFT JOIN u ON c = u.a",
        "SELECT b AS k2, count(*) FROM t GROUP BY k2 HAVING k2 > 'a' ORDER BY k2",
        "SELECT b COLLATE NOCASE AS q FROM t WHERE q = 'X'",
        "SELECT CAST(a AS TEXT) AS q FROM t WHERE q = 1",
        "SELECT a AS c FROM t UNION SELECT 9 FROM t WHERE c = 1",
        "UPDATE t SET a = a WHERE a = 1 RETURNING a AS c, c",
        "SELECT a AS outerc FROM t WHERE a IN (SELECT a AS inn FROM u WHERE inn = outerc)",
        "SELECT a AS c FROM t WHERE a IN (SELECT z AS c FROM u WHERE c = 'p')",
      ]);
    }));

  it("二重引用符の文字列", () =>
    world(2, async (w) => {
      await w.checkAll(TABLES);
      await w.checkAll([
        "INSERT INTO t VALUES (1,\"x\",1),(2,\"y\",1),(3,\"z\",2),(NULL,\"c\",2)",
        "INSERT INTO t(a, b) VALUES (9, \"b\")",
        "INSERT INTO t(\"nope\") VALUES (1)",
        "SELECT \"abc\", typeof(\"abc\"), \"a\", \"A\" FROM t WHERE a = 1",
        "SELECT [abc] FROM t",
        "SELECT `abc` FROM t",
        "SELECT t.\"abc\" FROM t",
        "SELECT \"abc\"",
        "SELECT * FROM t WHERE b = \"X\"",
        "SELECT * FROM t WHERE b IN (\"x\", \"y\")",
        "SELECT * FROM t WHERE b LIKE \"%X\"",
        "SELECT * FROM t WHERE b LIKE \"xx%\" ESCAPE \"x\"",
        "SELECT * FROM t WHERE a = \"1\"",
        "SELECT a FROM t ORDER BY \"nope\", a",
        "SELECT count(*) FROM t GROUP BY \"nope\"",
        "SELECT count(*) FROM t GROUP BY \"k\"",
        "SELECT count(*) FROM t LIMIT \"1\"",
        "SELECT datetime(\"2020-01-01\")",
        "SELECT a AS c FROM t WHERE \"c\" = 1",
        "SELECT a AS c, \"c\" FROM t WHERE a = 1",
        "SELECT \"true\", \"null\", \"rowid\", \"current_date\" FROM t WHERE a = 1",
        "SELECT \"current_date\"",
        "SELECT count(\"x\") FROM t",
        "SELECT group_concat(b, \"|\") FROM t WHERE a = 1",
        "SELECT (SELECT \"b\" FROM u) FROM t WHERE a = 1",
        "SELECT EXISTS (SELECT 1 FROM u WHERE \"zz\" = \"zz\") FROM t WHERE a = 1",
        "UPDATE t SET b = \"new\" WHERE b = \"x\"",
        "UPDATE t SET \"nope\" = 1",
        "UPDATE t SET b = \"a\" WHERE a = 2",
        "DELETE FROM t WHERE b = \"y\"",
        "SELECT a, b FROM t",
        "INSERT INTO u(a) VALUES (1) RETURNING \"zz\", \"z\"",
        "VALUES (\"q\")",
        "SELECT \"b\" || \"q\" FROM t WHERE a = 1",
        "SELECT b FROM t UNION SELECT \"zz\" ORDER BY \"zz\"",
        "SELECT b FROM t UNION SELECT \"zz\" ORDER BY \"b\"",
        "SELECT max(\"k\", \"zz\") FROM t WHERE a = 1",
        "SELECT \"a\"\"b\"",
        "SELECT sum(a) OVER (PARTITION BY \"zz\") FROM t WHERE a = 1",
        "SELECT * FROM t JOIN u USING (\"zz\")",
        "SELECT CASE \"x\" WHEN \"x\" THEN \"yes\" ELSE \"no\" END",
        "SELECT (\"p\",\"q\") = (\"p\",\"q\")",
        "SELECT * FROM t WHERE \"nope\"",
        "SELECT CAST(\"12\" AS INTEGER)",
        "SELECT \"k\" COLLATE \"nocase\" FROM t WHERE a = 1",
      ]);
    }));

  it("導出表と CTE の同じ名前の列", () =>
    world(4, async (w) => {
      await w.checkAll(TABLES);
      await w.checkAll([
        "SELECT * FROM (SELECT a, a, a FROM t) q",
        "SELECT a FROM (SELECT k AS a, a, a FROM t) q",
        'SELECT "a:1" FROM (SELECT k AS a, a, a FROM t) q',
        'SELECT * FROM (SELECT a, a AS A, a AS "a:1", a FROM t) q',
        "WITH c(p, p) AS (SELECT a, k FROM t) SELECT p, c.p, * FROM c",
        "WITH c AS (SELECT a, k, a FROM t) SELECT * FROM c JOIN c AS d USING (a)",
        "WITH c AS (SELECT a, a FROM t UNION SELECT 7, 8) SELECT *, a FROM c",
        "WITH RECURSIVE c AS (SELECT a, a FROM t UNION ALL SELECT 7, 8 FROM c LIMIT 5) SELECT *, a FROM c",
        "SELECT * FROM (SELECT 1, 1, 1, 1)",
      ]);
    }));

  it("JOIN … USING の後の列名", () =>
    world(3, async (w) => {
      await w.checkAll(TABLES);
      await w.checkAll([
        "SELECT a FROM t JOIN u USING (a)",
        "SELECT a, z FROM t LEFT JOIN u USING (a) WHERE a > 1",
        "SELECT a, count(*) FROM t LEFT JOIN u USING (a) GROUP BY a ORDER BY a",
        "SELECT a, t.a, u.a FROM t LEFT JOIN u USING (a) ORDER BY a",
        "SELECT a FROM t JOIN u ON t.a = u.a",
        "SELECT t.a, u.a FROM t JOIN u ON t.a = u.a ORDER BY a",
      ]);
    }));

  for (const seed of seedRange(16))
    it(`乱数の別名 seed ${seed}`, () =>
      world(seed, async (w) => {
        const rng = new SeededRng(seed * 53 + 9);
        const pick = <T>(xs: readonly T[]) => xs[rng.int(0, xs.length)]!;
        const val = () => pick(["1", "2", "3", "'2'", "'a'", "'A'", "NULL", "2.5"]);
        // 別名と列の名前は同じ集まりから選ぶので、列・外の段の列・別名どうしがよくぶつかる。
        const NAMES = ["a", "b", "c", "d", "e"];
        const columns: Record<string, string[]> = { t: ["a", "b", "k"], u: ["a", "d", "z"], v: ["c", "k"] };
        for (const [name, cols] of Object.entries(columns)) {
          await w.check(`CREATE TABLE ${name} (${cols.map((c) => `${c} ${pick(["INTEGER", "TEXT", "TEXT COLLATE NOCASE", ""])}`).join(", ")})`);
          await w.check(`INSERT INTO ${name} VALUES ${Array.from({ length: 6 }, () => `(${cols.map(val).join(", ")})`).join(", ")}`);
        }
        const query = (): string => {
          const [from, own] = pick([
            ["t", columns.t!],
            ["u", columns.u!],
            ["t JOIN v USING (k)", ["a", "b", "k", "c"]],
            ["t LEFT JOIN v ON v.k = t.k", ["a", "b", "c", "t.k"]],
          ] as const);
          const col = () => pick(own);
          const items = Array.from({ length: rng.int(1, 4) }, () => {
            const e = pick([
              () => col(),
              () => `${col()} + 1`,
              () => `coalesce(${col()}, ${val()})`,
              () => `(SELECT count(*) FROM u AS i WHERE i.a = ${col()})`,
              () => `CAST(${col()} AS TEXT)`,
              () => `${col()} COLLATE NOCASE`,
            ])();
            return `${e} AS ${pick([...NAMES, '"c"', "rowid"])}`;
          });
          const name = () => pick([...NAMES, '"e"', '"a"', "rowid"]);
          const cond = () =>
            pick([
              () => `${name()} ${pick(["=", ">", "<=", "IS NOT"])} ${val()}`,
              () => `${name()} = ${name()}`,
              () => `${name()} IN (SELECT ${name()} FROM u AS s)`,
              () => `EXISTS (SELECT 1 FROM v AS s WHERE s.k = ${name()})`,
              () => `EXISTS (SELECT ${name()} AS d FROM v AS s WHERE d = ${name()})`,
              () => `(SELECT count(*) FROM u AS s WHERE s.a IN (SELECT ${name()} FROM v AS q)) > 1`,
              () => `(${name()}, 1) < (${name()}, 2)`,
            ])();
          return pick([
            () => `SELECT ${items.join(", ")} FROM ${from} WHERE ${cond()}`,
            () => `SELECT ${items.join(", ")} FROM ${from} WHERE ${cond()} AND ${cond()}`,
            () => `SELECT count(*), count(${name()}) FROM (SELECT ${items.join(", ")} FROM ${from} WHERE ${cond()})`,
            // 2 と 2.0、'a' と 'A' を別の群にし、代表の行がどれでも同じ答えになるようにする (rowid は行ごとに違うので使わない)。
            () => {
              // HAVING の `列 IN (SELECT …)` は、SQLite では比べるための型の変換が出力の値にも残る (TEXT の列が INT(1) で出る)。
              let having: string;
              do having = `HAVING n > 1 OR ${cond()}`;
              while (/ IN \(/.test(having));
              return `SELECT ${items.join(", ")}, count(*) AS n FROM ${from} WHERE ${cond()} GROUP BY ${own.map((c) => `quote(${c})`).join(", ")} ${having.replaceAll("rowid", "a")}`;
            },
            () => `SELECT ${items.join(", ")} FROM ${from} JOIN u AS w ON ${cond()}`,
          ])();
        };
        for (let i = 0; i < 40; i++) {
          await w.check(query(), [], { ordered: false });
          if (i === 25) await w.checkAll(["BEGIN", "INSERT INTO t VALUES (3, 'a', 2)", "DELETE FROM u WHERE a = 1", "UPDATE v SET c = k"]);
        }
        await w.check("ROLLBACK");
      }));

  it("WHERE の別名は、指す列の索引で引く", async () => {
    const probe = new StorageProbe();
    const c = new SimCluster<V2CoprocessorPlan>({ seed: 5, regions: 2, coprocessorRunner: runV2Coprocessor, storageProbe: probe });
    const engine = new SqlEngine(c.client);
    try {
      await engine.run("CREATE TABLE p (id INTEGER PRIMARY KEY, uid INTEGER)");
      await engine.run("CREATE INDEX p_uid ON p (uid)");
      await engine.run(`INSERT INTO p VALUES ${Array.from({ length: 600 }, (_, i) => `(${i}, ${i % 200})`).join(", ")}`);
      probe.reset();
      expect((await engine.run("SELECT id AS i, uid AS owner FROM p WHERE owner = 7 AND i > 100")).rows).toHaveLength(2);
      expect(probe.accesses.reduce((n, a) => n + a.rows.length, 0)).toBeLessThanOrEqual(12);
    } finally {
      c.close();
    }
  });
});
