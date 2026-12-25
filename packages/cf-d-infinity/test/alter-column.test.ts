// ALTER TABLE の RENAME COLUMN・DROP COLUMN・RENAME TO の差分試験。表・索引・部分索引の述語・VIEW の文面の書き換えと、変更の前に
// 書いた行の読み方が SQLite と同じであること。受けるだけの ANALYZE・REINDEX・VACUUM もここで見る。

import { describe, expect, it } from "vitest";
import { sqlInt, sqlText } from "../src/value";
import { withEnv } from "./schema-env";
import { cluster, worker } from "./sim/ddl-workload";

const MASTER = "SELECT rowid, type, name, tbl_name, sql FROM sqlite_master ORDER BY rowid";
const ROWS = "SELECT * FROM t ORDER BY id";
const SETUP = [
  "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, \"b\" TEXT COLLATE NOCASE, [c] , `d` DEFAULT 'dd', UNIQUE(b collate NOCASE, \"a\"))",
  "INSERT INTO t VALUES (1, 10, 'x', 1.5, NULL), (2, 20, 'Y', 'c2', 'd2'), (3, NULL, 'z', x'00', 'd3'), (4, 5, NULL, 7, 'd4')",
];

describe("ALTER TABLE RENAME COLUMN", () => {
  it("表・索引・部分索引・VIEW の文面を、SQLite と同じ字句だけ書き換える", () =>
    withEnv(9500, async (env) => {
      await env.same(
        ...SETUP,
        "CREATE INDEX i ON t(b, a DESC) WHERE a > 6 AND \"a\" IS NOT NULL /* a */",
        "CREATE UNIQUE INDEX i2 ON t((\"a\") COLLATE NOCASE) WHERE t.a > 1 or main.t.a = 0 -- a",
        "CREATE VIEW v AS SELECT t.a, x.a AS q, x.b, 'a' AS lit FROM t, t AS x WHERE x.a = t.a ORDER BY t.a",
        "CREATE VIEW w AS SELECT count(*) FILTER (WHERE t.a > 1) AS n, CASE t.a WHEN 1 THEN t.b ELSE t.a END AS k FROM t GROUP BY t.a, t.b",
        "CREATE VIEW x AS SELECT sum(a) OVER w AS s, row_number() OVER (ORDER BY a, id) AS r FROM t WINDOW w AS (PARTITION BY a ORDER BY id)",
        "CREATE VIEW y(a) AS WITH c(a) AS (SELECT a FROM t) SELECT a FROM c WHERE a > (SELECT min(t.a) FROM t WHERE t.a <= c.a) OR EXISTS (SELECT a)",
        MASTER,
        "ALTER TABLE t RENAME COLUMN A TO zed", MASTER, ROWS,
        "ALTER TABLE t RENAME b TO \"b q\"", MASTER,
        "ALTER TABLE t RENAME c TO select1",
        "ALTER TABLE t RENAME COLUMN d TO `x y`",
        "ALTER TABLE t RENAME id TO [the id]",
        MASTER,
        "SELECT * FROM t ORDER BY 1", "SELECT * FROM v", "SELECT * FROM w", "SELECT * FROM x", "SELECT * FROM y", "PRAGMA table_info(t)", "PRAGMA table_info(v)", "PRAGMA index_xinfo(i)",
        "INSERT INTO t(\"the id\", zed, \"b q\") VALUES (5, 10, 'X')",
        "INSERT INTO t(\"the id\", zed, \"b q\") VALUES (5, 99, 'X')",
        "INSERT INTO t(\"the id\", zed, \"b q\") VALUES (1, 11, 'n') ON CONFLICT(\"the id\") DO UPDATE SET zed = excluded.zed, \"x y\" = \"b q\" RETURNING *",
        "SELECT * FROM t WHERE zed = 11", "SELECT * FROM t WHERE zed > 6 AND \"b q\" = 'y'",
        "SELECT a FROM t",
      );
    }));

  const VIEWS = [
    "SELECT a FROM t UNION SELECT b FROM t ORDER BY a",
    "SELECT a AS a, 1 FROM t UNION SELECT b, 2 FROM t ORDER BY a",
    "SELECT a AS x, 1 FROM t UNION SELECT b, 2 FROM t ORDER BY x",
    "SELECT a, b FROM t ORDER BY b, a",
    "SELECT a AS a FROM t ORDER BY a",
    "SELECT b AS a FROM t WHERE a > 1 GROUP BY a ORDER BY a + 1",
    "SELECT a, count(*) c FROM t GROUP BY a HAVING a > 1 ORDER BY a",
    "SELECT a AS x FROM t GROUP BY x HAVING x > 1 ORDER BY x",
    "SELECT count(*) AS a FROM t GROUP BY a HAVING a > 0 ORDER BY a",
    "SELECT s.b FROM t s, (SELECT a + 1 AS p FROM t) WHERE s.a = p",
    "SELECT a FROM (SELECT a FROM t)",
    "SELECT s.a FROM (SELECT * FROM t) s",
    "SELECT a FROM (SELECT a AS a FROM t)",
    "WITH c AS (SELECT a FROM t) SELECT * FROM c",
    "SELECT \"a\", [a], `a`, t . a, main.t.a FROM t",
    "SELECT a/**/+1 AS q, a||a, -a FROM t",
    "SELECT a FROM t WHERE a IN (SELECT a FROM t x WHERE x.b = t.b) AND a BETWEEN a AND a AND a LIKE a ESCAPE 'x' AND a NOTNULL",
    "SELECT a, b AS z FROM t",
    "SELECT id FROM t ORDER BY a COLLATE NOCASE, b DESC LIMIT 2",
    "SELECT rowid, t.rowid, id, _rowid_ AS q FROM t ORDER BY rowid",
    "SELECT t.b FROM t JOIN u USING (a)",
    "SELECT t.b FROM t NATURAL JOIN u",
    "SELECT u.a, t.a FROM t LEFT JOIN u ON u.a = t.a AND t.a > 0",
    "SELECT b, z FROM t, u",
    "SELECT k FROM t CROSS JOIN u WHERE a = 1",
    "SELECT nope FROM t",
    "SELECT * FROM nope",
    "SELECT u.a FROM u t, u",
    "SELECT max(t.a) FROM u t",
  ];
  it.each([["a", "z"], ["a", "\"x y\""], ["id", "pk"], ["b", "k"]])("VIEW の形ごとに、%s → %s と、続く RENAME TO", (from, to) =>
    withEnv(9502, async (env) => {
      const failures: (string | null)[] = [];
      const all = async (...sqls: string[]) => {
        for (const sql of sqls) failures.push(await env.diff(sql));
      };
      for (const body of VIEWS) {
        failures.length = 0;
        await all("CREATE TABLE t(id INTEGER PRIMARY KEY, a, b)", "CREATE TABLE u(a, z, k)", "INSERT INTO t VALUES (1, 2, 3), (2, 3, 'x')", "INSERT INTO u VALUES (2, 3, 4)", `CREATE VIEW v AS ${body}`);
        await all(`ALTER TABLE t RENAME ${from} TO ${to}`, MASTER, "ALTER TABLE t RENAME TO t2", MASTER, "ALTER TABLE u RENAME TO \"u 2\"", MASTER);
        await all("SELECT count(*) FROM v", "DROP VIEW v", "DROP TABLE IF EXISTS t", "DROP TABLE IF EXISTS t2", "DROP TABLE IF EXISTS u", "DROP TABLE IF EXISTS \"u 2\"");
        expect(failures.filter(Boolean), body).toEqual([]);
      }
    }));

  it("誤りは SQLite と同じ文言で、何も変えない", () =>
    withEnv(9504, async (env) => {
      await env.same(...SETUP, "CREATE VIEW v AS SELECT a FROM t", "CREATE VIEW dep AS SELECT a FROM v", "CREATE TABLE u(x UNIQUE)", "CREATE VIEW amb AS SELECT b, x FROM t, u");
      await env.same(
        "ALTER TABLE t RENAME a TO b", "ALTER TABLE t RENAME a TO A", "ALTER TABLE t RENAME a TO q", "DROP VIEW dep", "ALTER TABLE t RENAME b TO x",
        "ALTER TABLE t RENAME nope TO b", "ALTER TABLE nope RENAME a TO b", "ALTER TABLE v RENAME a TO b", "ALTER TABLE sqlite_master RENAME name TO b", "ALTER TABLE t RENAME rowid TO r",
        "ALTER TABLE t RENAME A TO A", MASTER, ROWS,
      );
    }));
});

describe("ALTER TABLE DROP COLUMN", () => {
  it("前に書いた行は残りの列だけになり、同じ名前の列を足し直しても、消した値は戻らない", () =>
    withEnv(9510, async (env) => {
      await env.same(
        ...SETUP, "CREATE INDEX i ON t(c)", "ALTER TABLE t ADD COLUMN e TEXT DEFAULT 'old'", "INSERT INTO t(id, a, e) VALUES (5, 50, 'new')",
        "ALTER TABLE t DROP COLUMN d", MASTER, ROWS, "PRAGMA table_info(t)", "SELECT d FROM t", "PRAGMA index_xinfo(sqlite_autoindex_t_1)",
        "ALTER TABLE t ADD COLUMN d DEFAULT 'again'", ROWS,
        "UPDATE t SET a = a + 1 WHERE id IN (1, 5) RETURNING *", "INSERT INTO t(id, a) VALUES (1, 2), (6, 7) ON CONFLICT DO UPDATE SET a = 0 RETURNING *",
        "ALTER TABLE t DROP e", "ALTER TABLE t DROP d", ROWS, MASTER,
        "SELECT * FROM t WHERE c = 7", "DELETE FROM t WHERE c = 'c2' RETURNING *", "INSERT INTO t SELECT id + 100, a, b || '!', c FROM t ORDER BY id", ROWS,
        "INSERT INTO t VALUES (200, 7, 'x', 1)", "INSERT INTO t VALUES (201, 0, 'X', 1)",
      );
    }));

  it("消した列の後ろの文面の切り方", () =>
    withEnv(9512, async (env) => {
      await env.same(
        "CREATE TABLE t(a, b , c TEXT -- hi, there\n , d)", "ALTER TABLE t DROP a", "ALTER TABLE t DROP d", "ALTER TABLE t DROP c", "ALTER TABLE t DROP b", MASTER,
        "CREATE TABLE u(a, b, c, UNIQUE(a))", "ALTER TABLE u DROP c", "ALTER TABLE u DROP b", "ALTER TABLE u DROP a",
        "CREATE TABLE w(a, b, c, PRIMARY KEY(b)) WITHOUT ROWID", "INSERT INTO w VALUES (1, 2, 3), (4, 5, 6)", "ALTER TABLE w DROP a", "SELECT * FROM w ORDER BY b", "ALTER TABLE w DROP b",
        "UPDATE w SET c = c * 2", "INSERT OR REPLACE INTO w VALUES (2, 0)", "SELECT * FROM w ORDER BY b",
        "CREATE TABLE x(p, q DEFAULT (1+2) /*x*/ , r INT)", "INSERT INTO x(p) VALUES (1)", "ALTER TABLE x DROP COLUMN q", "INSERT INTO x VALUES (2, 3)", "SELECT rowid, * FROM x ORDER BY rowid",
        MASTER,
      );
    }));

  it("主キー・UNIQUE・索引・部分索引・VIEW が使う列と、最後の列は消せない", () =>
    withEnv(9514, async (env) => {
      await env.same(
        "CREATE TABLE t(a INT PRIMARY KEY, b TEXT UNIQUE, c, d, e, f, g)", "CREATE UNIQUE INDEX i ON t(c)", "CREATE INDEX i2 ON t(e) WHERE f > 1", "CREATE VIEW v AS SELECT d FROM t",
        "CREATE VIEW star AS SELECT * FROM t", "CREATE VIEW dep AS SELECT g FROM star", "CREATE TABLE u(id INTEGER PRIMARY KEY, a, b, UNIQUE(a, b))", "CREATE TABLE one(x)", "INSERT INTO t(a, b) VALUES (1, 2)",
        ...["a", "B", "c", "d", "e", "f", "g", "nope", "rowid"].map((c) => `ALTER TABLE t DROP COLUMN ${c}`),
        "ALTER TABLE u DROP id", "ALTER TABLE u DROP a", "ALTER TABLE one DROP x", "ALTER TABLE v DROP d", "ALTER TABLE nope DROP d", "ALTER TABLE sqlite_master DROP name",
        "DROP VIEW dep", "ALTER TABLE t DROP g", "SELECT * FROM star", "DROP INDEX i", "ALTER TABLE t DROP c", "SELECT * FROM star",
        "CREATE VIEW broken AS SELECT zz FROM t", "ALTER TABLE t DROP e", "ALTER TABLE t RENAME a TO q", "ALTER TABLE one RENAME TO two", "ALTER TABLE one ADD COLUMN y", MASTER,
      );
    }));

  it("取引の中で消して書き、ROLLBACK で全て戻る", () =>
    withEnv(9516, async (env) => {
      await env.same(...SETUP, "CREATE VIEW v AS SELECT id, a FROM t");
      for (const end of ["ROLLBACK", "COMMIT"])
        await env.same(
          "BEGIN", "INSERT INTO t VALUES (9, 9, '9', 9, 9)", "ALTER TABLE t DROP COLUMN c", "ALTER TABLE t RENAME a TO n", "UPDATE t SET n = n + 1 WHERE id < 3", "INSERT INTO t VALUES (10, 1, 'k', 'dk')",
          "SAVEPOINT s", "ALTER TABLE t DROP d", ROWS, "ROLLBACK TO s", ROWS, "SELECT * FROM v ORDER BY id", MASTER, end, ROWS, "SELECT * FROM v ORDER BY id", MASTER,
        );
    }));

  it("大きな値を持つ列を消しても残りは読め、次の更新でそのチャンクも消える", () =>
    withEnv(9518, async (env) => {
      const chunks = () => env.clients.map((c) => c.toastChunkCount());
      await env.same("CREATE TABLE t(id INTEGER PRIMARY KEY, big TEXT, small TEXT)", "INSERT INTO t VALUES (1, replace(printf('%200000s', ''), ' ', 'x'), 'a'), (2, replace(printf('%200000s', ''), ' ', 'y'), 'b'), (3, 'z', 'c')");
      const before = chunks();
      expect(Math.min(...before)).toBeGreaterThan(0);
      await env.same("ALTER TABLE t DROP big", "SELECT * FROM t ORDER BY id", "UPDATE t SET small = small || '!' WHERE id = 1", "SELECT * FROM t ORDER BY id");
      expect(chunks()).toEqual(before.map((n) => n / 2));
      await env.same("DELETE FROM t WHERE id = 2", "SELECT * FROM t ORDER BY id");
      expect(chunks()).toEqual(before.map(() => 0));
    }));
});

it("FTS5 の表の列は変えられず、表の改名は、修飾に使う VIEW だけを書き換える", () =>
  withEnv(9520, async (env) => {
    const views = "SELECT name, sql FROM sqlite_master WHERE type = 'view' ORDER BY name";
    await env.same(
      "CREATE VIRTUAL TABLE f USING fts5(a, b)", "INSERT INTO f VALUES ('hello', 'x'), ('bye', 'hello')", "ALTER TABLE f RENAME a TO q", "ALTER TABLE f DROP a",
      "CREATE VIEW v AS SELECT f.a, b FROM f WHERE f.a MATCH 'hello'", "CREATE VIEW v2 AS SELECT a, bm25(f) AS s FROM f WHERE f MATCH 'hello' ORDER BY rank", "SELECT * FROM v",
      "ALTER TABLE f RENAME TO g", views, "DROP VIEW v2", "ALTER TABLE f RENAME TO g", views, "SELECT * FROM v",
    );
  }));

it("古いカタログを持つ Worker の文も、改名と削除の前後のどちらかの版で動く", async () => {
  const { c } = cluster({});
  try {
    await c.run(
      (async () => {
        const [a, b] = [worker(c), worker(c)];
        await a.run("CREATE TABLE t(id INTEGER PRIMARY KEY, a, b, x)");
        await a.run("INSERT INTO t VALUES (1, 1, 'one', 'gone'), (2, 2, 'two', 'gone')");
        await a.run("CREATE VIEW v AS SELECT id, a FROM t WHERE a > 0");
        expect((await b.run("SELECT * FROM v ORDER BY id")).rows).toHaveLength(2);
        await a.run("ALTER TABLE t DROP COLUMN x");
        // b はまだ、列 x のある版を持っている。INSERT は新しい版で束縛し直され、列の数が合う。
        await b.run("INSERT INTO t VALUES (3, 3, 'three')");
        await b.run("UPDATE t SET b = b || '!' WHERE id = 1");
        await a.run("ALTER TABLE t RENAME COLUMN a TO n");
        await expect(b.run("UPDATE t SET a = 9 WHERE id = 1")).rejects.toThrow("no such column: a");
        expect((await b.run("SELECT * FROM v ORDER BY id")).columns).toEqual(["id", "n"]);
        for (const w of [a, b, worker(c)])
          expect((await w.run("SELECT * FROM t ORDER BY id")).rows).toEqual([
            [sqlInt(1n), sqlInt(1n), sqlText("one!")], [sqlInt(2n), sqlInt(2n), sqlText("two")], [sqlInt(3n), sqlInt(3n), sqlText("three")],
          ]);
      })(),
    );
  } finally {
    c.close();
  }
});

it("ANALYZE・REINDEX・VACUUM は受けて何もせず、名前の誤りは SQLite と同じ", () =>
  withEnv(9522, async (env) => {
    await env.same("CREATE TABLE t(a, b UNIQUE)", "CREATE INDEX i ON t(a)", "CREATE VIEW v AS SELECT 1", "INSERT INTO t VALUES (1, 2)");
    await env.same(
      "ANALYZE nope", "ANALYZE t", "ANALYZE i", "ANALYZE main", "ANALYZE main.t", "ANALYZE v", "ANALYZE", "ANALYZE sqlite_master",
      "REINDEX", "REINDEX t", "REINDEX i", "REINDEX main.t", "REINDEX nocase", "REINDEX nope", "REINDEX main", "REINDEX v", "REINDEX sqlite_autoindex_t_1",
      "VACUUM", "VACUUM main", "VACUUM nope", "BEGIN", "REINDEX", "ANALYZE", "VACUUM", "SELECT * FROM t", "COMMIT", "SELECT * FROM t",
    );
    await env.refused(/VACUUM INTO/, "VACUUM INTO 'x.db'", "VACUUM main INTO 'x.db'");
  }));
