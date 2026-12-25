// ALTER TABLE の RENAME COLUMN・DROP COLUMN・RENAME TO の差分試験。表・索引・部分索引の述語・VIEW の文面の書き換えと、変更の前に
// 書いた行の読み方が SQLite と同じであること。受けるだけの ANALYZE・REINDEX・VACUUM もここで見る。

import { describe, expect, it } from "vitest";
import { sqlInt, sqlText } from "../src/value";
import { withEnv } from "./schema-env";
import { SqlEngine } from "../src/exec/engine";
import { ConflictError, StaleSchemaError } from "../src/errors";
import { cluster, worker } from "./sim/ddl-workload";
import { SeededRng } from "./sim/virtual-runtime";
import { sleep } from "../src/runtime";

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

describe("表の行に束縛する式 (CHECK・生成列・式索引・部分索引の述語)", () => {
  const EXPR = [
    "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT CHECK (a <> 13), b TEXT CONSTRAINT bb CHECK (length(b) < 9 AND t.a > 0), g INT GENERATED ALWAYS AS (a * 2) VIRTUAL, s TEXT AS (upper(b) || '-' || g) STORED, x, CONSTRAINT \"t c\" CHECK (a > id OR [b] IS NULL), CHECK (x IS NULL OR x <> 'a'))",
    "CREATE INDEX e1 ON t(lower(b) COLLATE NOCASE DESC, a + 1) WHERE g > 2 AND t.a IS NOT NULL",
    "CREATE UNIQUE INDEX e2 ON t(abs(a), id)",
    "CREATE INDEX e3 ON t(s)",
    "INSERT INTO t(id, a, b, x) VALUES (1, 10, 'Foo', 'q'), (2, 20, NULL, NULL), (3, 5, 'bar', 7)",
  ];
  const READ = ["SELECT * FROM t ORDER BY 1", MASTER, "PRAGMA table_xinfo(t)", "PRAGMA table_info(t)", "PRAGMA index_xinfo(e1)", "PRAGMA index_list(t)", "PRAGMA table_list(t)"];

  it("RENAME COLUMN と RENAME TO は式の中も書き換え、制約と索引はそのまま効く", () =>
    withEnv(9530, async (env) => {
      await env.same(...EXPR, ...READ);
      await env.same("ALTER TABLE t RENAME a TO \"n n\"", ...READ, "ALTER TABLE t RENAME b TO txt", "ALTER TABLE t RENAME g TO dbl", "ALTER TABLE t RENAME x TO txt", "ALTER TABLE t RENAME id TO key", ...READ);
      await env.same(
        "INSERT INTO t(key, \"n n\", txt) VALUES (4, 13, 'z')", "INSERT INTO t(key, \"n n\", txt) VALUES (9, 8, 'z')", "INSERT INTO t(key, \"n n\", txt) VALUES (4, 40, 'waytoolong')", "INSERT INTO t(key, x) VALUES (5, 'a')",
        "UPDATE t SET \"n n\" = \"n n\" + 1 WHERE lower(txt) = 'foo' RETURNING *", "SELECT key FROM t WHERE lower(txt) = 'bar' AND dbl > 2 AND \"n n\" IS NOT NULL", "SELECT key FROM t WHERE s = 'BAR-10'",
        "ALTER TABLE t RENAME TO \"t 2\"", MASTER, "INSERT INTO \"t 2\"(key, \"n n\", txt) VALUES (4, -1, 'z')", "UPDATE \"t 2\" SET txt = 'new' WHERE key = 1 RETURNING *", "SELECT * FROM \"t 2\" ORDER BY 1",
      );
    }));

  it("式の使う列は消せず、列に書いた CHECK は列と一緒に消える", () =>
    withEnv(9532, async (env) => {
      await env.same(...EXPR, ...["a", "b", "g", "s", "x", "id"].map((c) => `ALTER TABLE t DROP ${c}`), "DROP INDEX e3", "ALTER TABLE t DROP s", ...READ, "DROP INDEX e1", "ALTER TABLE t DROP g", "ALTER TABLE t DROP b", ...READ);
      await env.same(
        "CREATE TABLE u(a, b CHECK (b > 0), c AS (a + 1), d CHECK (d > 0) DEFAULT 4, e AS (d) STORED)", "INSERT INTO u(a, b) VALUES (1, 2), (3, 4)", "ALTER TABLE u DROP b", "ALTER TABLE u DROP d", "ALTER TABLE u DROP e", "ALTER TABLE u DROP d",
        "SELECT * FROM u ORDER BY a", "INSERT INTO u VALUES (5)", "INSERT INTO u VALUES (5, 6)", "ALTER TABLE u ADD COLUMN z INT CHECK (z IS NULL OR z > a)", "UPDATE u SET z = a", "UPDATE u SET z = a + 1", "SELECT * FROM u ORDER BY a",
        "ALTER TABLE u DROP a", "ALTER TABLE u DROP c", "ALTER TABLE u DROP z", "SELECT * FROM u ORDER BY a", "SELECT sql FROM sqlite_master WHERE name = 'u'",
        "CREATE TABLE w(a, b AS (1))", "ALTER TABLE w DROP a", "SELECT sql FROM sqlite_master WHERE name = 'w'",
      );
    }));
});

describe("表が空のときだけ足せる列", () => {
  const COLUMNS = [
    "c INTEGER NOT NULL", "c INTEGER NOT NULL DEFAULT NULL", "c TEXT DEFAULT CURRENT_TIMESTAMP", "c INT NOT NULL DEFAULT (unixepoch())", "c INT NOT NULL CHECK (c > 0)",
    "c INT DEFAULT 0 CHECK (c > 0)", "c AS (a + 1) STORED", "c INT AS (a) STORED NOT NULL", "c INT NOT NULL UNIQUE", "c INT NOT NULL PRIMARY KEY",
  ];
  it.each(["", " WITHOUT ROWID"])("行の有無で SQLite と同じに決まり、足した列の制約は後の行に効く (%s)", (option) =>
    withEnv(9540, async (env) => {
      for (const column of COLUMNS) {
        const failures: (string | null)[] = [];
        for (const sql of [
          `CREATE TABLE t(id INTEGER PRIMARY KEY, a INT)${option}`, "INSERT INTO t VALUES (1, 1)", `ALTER TABLE t ADD COLUMN ${column}`, "SELECT * FROM t",
          "BEGIN", "DELETE FROM t", `ALTER TABLE t ADD COLUMN ${column}`, "PRAGMA table_xinfo(t)", "ROLLBACK", "SELECT * FROM t", "DELETE FROM t",
          "BEGIN", "INSERT INTO t VALUES (2, 2)", `ALTER TABLE t ADD COLUMN ${column}`, "ROLLBACK", `ALTER TABLE t ADD COLUMN ${column}`, MASTER, "PRAGMA table_info(t)",
          "INSERT INTO t(id, a) VALUES (3, NULL)", "INSERT INTO t(id, a) VALUES (4, 4)", "INSERT INTO t(id, a, c) VALUES (5, 5, 5)", "INSERT INTO t(id, a, c) VALUES (6, 6, NULL)", "SELECT id, a, typeof(c) FROM t ORDER BY id", "DROP TABLE t",
        ])
          failures.push(await env.diff(sql));
        expect(failures.filter(Boolean), column).toEqual([]);
      }
      await env.same("CREATE VIEW v AS SELECT 1 AS a", "ALTER TABLE v ADD COLUMN c INT NOT NULL", "ALTER TABLE nope ADD COLUMN c INT NOT NULL");
    }));

  it("古い版の Worker が同時に行を足しても、NOT NULL の列に値のない行は残らない", async () => {
    const seen = { added: 0, writtenFirst: 0 };
    const retryable = (e: unknown) => e instanceof ConflictError || e instanceof StaleSchemaError;
    const settle = (p: Promise<unknown>) => p.then(() => null, (e: unknown) => e);
    for (let seed = 1; seed <= 60; seed++) {
      const { c } = cluster({ seed, splitTables: [1], maxDelayMs: 4 });
      try {
        const rng = new SeededRng(seed);
        const [ddl, dml] = [new SqlEngine(c.newWorker()), new SqlEngine(c.newWorker())];
        await c.run(ddl.run("CREATE TABLE t(id INTEGER PRIMARY KEY, a INT)"));
        await c.run(dml.run("SELECT * FROM t"));
        const write = async () => {
          await sleep(c.rt, rng.int(0, 40));
          for (let i = 0; i < 20; i++) {
            const e = await settle(dml.run(`INSERT INTO t(id, a) VALUES (${seed * 7919}, 50)`));
            if (!retryable(e)) return e;
            await sleep(c.rt, 5);
          }
          return expect.fail("書き手が進まない");
        };
        const alter = async () => {
          await sleep(c.rt, rng.int(0, 10));
          return settle(ddl.run("ALTER TABLE t ADD COLUMN c INT NOT NULL"));
        };
        const [added, written] = await c.run(Promise.all([alter(), write()]));
        const rows = (await c.run(new SqlEngine(c.newWorker()).run("SELECT * FROM t"))).rows.length;
        if (added === null) {
          seen.added++;
          expect(rows, `seed ${seed}: NULL の行が残った`).toBe(0);
          expect(String(written)).toContain("NOT NULL constraint failed: t.c");
        } else {
          seen.writtenFirst++;
          expect(retryable(added) || (added as Error).message === "Cannot add a NOT NULL column with default value NULL", String(added)).toBe(true);
          expect([written, rows]).toEqual([null, 1]);
        }
      } finally {
        c.close();
      }
    }
    // どちらの順も実際に起きていなければ、この試験は何も確かめていない。
    expect(Math.min(seen.added, seen.writtenFirst), JSON.stringify(seen)).toBeGreaterThan(5);
  });
});

it("足した列の CHECK は、列の CHECK の後、表の CHECK の前に調べる (誤りに出る名前が決まる)", () =>
  withEnv(9790, async (env) => {
    await env.same(
      "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT CONSTRAINT ca CHECK (a > 0), CONSTRAINT tb CHECK (a < 100))",
      "ALTER TABLE t ADD COLUMN b INT CONSTRAINT cb CHECK (b > 0)", "ALTER TABLE t ADD COLUMN c INT CONSTRAINT cc CHECK (c > 0)",
      "INSERT INTO t VALUES (1, 200, -1, -1)", "INSERT INTO t VALUES (1, 200, 1, -1)", "INSERT INTO t VALUES (1, 200, 1, 1)", "INSERT INTO t VALUES (1, -1, -1, 1)",
      "ALTER TABLE t RENAME COLUMN a TO z", "INSERT INTO t VALUES (1, 200, -1, -1)", "INSERT INTO t VALUES (1, 200, 1, 1)",
    );
  }));
