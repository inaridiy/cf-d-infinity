// sqlite_master / sqlite_schema の差分試験。CREATE の文面を SQLite と 1 字も違わずに持つこと、どの問い合わせにも書けること、
// 取引の中ではその取引の DDL を見せること、文面を持たない古いカタログでも読めることを確かめる。

import { describe, expect, it } from "vitest";
import { snapshot, type CatalogState } from "../src/meta/meta-kernel";
import { schemaObjects } from "../src/sql/schema-text";
import { sqlText } from "../src/value";
import { withEnv } from "./schema-env";

const MASTER = "SELECT rowid, type, name, tbl_name, sql FROM sqlite_master ORDER BY rowid";

describe("sqlite_master の文面", () => {
  it("CREATE の文面を SQLite と同じ形にそろえて持つ", () =>
    withEnv(9100, async (env) => {
      await env.same(
        "create   table  a (x, y TEXT  default 'q' , -- c1\n z INTEGER) -- tail",
        'CREATE TABLE IF NOT EXISTS main."b c"  ( id INTEGER PRIMARY KEY, "a b" TEXT UNIQUE , [k] int, UNIQUE(k, "a b") )  ;',
        "CREATE TABLE w(b, a, c UNIQUE, primary key(b desc, a)) \n WITHOUT  ROWID  /* x */ ",
        "CREATE TABLE p(id TEXT PRIMARY KEY, n DECIMAL(10, 2) NOT NULL DEFAULT -1.50)",
        "CREATE  UNIQUE   INDEX  IF  NOT EXISTS i1  on  a ( y  desc , x ) -- t",
        "create index main.[i 2] on \"b c\"(k) where  k > 1 /* w */ ;",
        "CREATE INDEX i3 ON w(c)",
        MASTER,
        "SELECT type, name, tbl_name, rootpage > 0 AS stored, sql FROM sqlite_schema ORDER BY rowid",
        "SELECT * FROM sqlite_temp_master",
        "SELECT count(*) AS n FROM sqlite_temp_schema",
      );
    }));

  it("ALTER TABLE と DROP の後の文面と並び", () =>
    withEnv(9102, async (env) => {
      await env.same(
        "CREATE TABLE a(x, y UNIQUE)",
        "CREATE TABLE b(id INTEGER PRIMARY KEY, v TEXT, UNIQUE (v) )",
        "CREATE INDEX ia ON a(x)",
        "CREATE INDEX ib ON \"b\"(v)",
        "ALTER TABLE a ADD COLUMN z INTEGER DEFAULT 5 /* c */",
        "ALTER TABLE b ADD w   TEXT  NOT NULL DEFAULT 'it''s'  ;",
        MASTER,
        "ALTER TABLE a RENAME TO \"a new\"",
        "ALTER TABLE b RENAME TO c",
        MASTER,
        "DROP INDEX ia",
        "CREATE TABLE d(x UNIQUE)",
        MASTER,
        "DROP TABLE d",
        "DROP TABLE c",
        "CREATE TABLE e(x)",
        MASTER,
      );
    }));

  it("名前の衝突と、sqlite_master への書込は SQLite と同じ文言で断る", () =>
    withEnv(9104, async (env) => {
      await env.same(
        "CREATE TABLE a(x)",
        "CREATE INDEX ia ON a(x)",
        "CREATE TABLE a(x)",
        "CREATE TABLE IF NOT EXISTS A(y)",
        "CREATE TABLE ia(x)",
        "CREATE TABLE IF NOT EXISTS ia(x)",
        "CREATE INDEX a ON a(x)",
        "CREATE INDEX IF NOT EXISTS a ON a(x)",
        "CREATE INDEX ia ON a(x)",
        "CREATE INDEX IF NOT EXISTS ia ON a(x)",
        "ALTER TABLE a RENAME TO ia",
        "ALTER TABLE a RENAME TO A",
        "CREATE TABLE sqlite_x(a)",
        "DELETE FROM sqlite_master",
        "UPDATE sqlite_schema SET sql = ''",
        "INSERT INTO sqlite_master VALUES (1, 2, 3, 4, 5)",
        "DROP TABLE sqlite_master",
        "ALTER TABLE sqlite_master ADD COLUMN q",
        "ALTER TABLE sqlite_master RENAME TO q",
        "CREATE INDEX q ON sqlite_master(name)",
        "SELECT 1 WHERE 'a' IN sqlite_master",
        "SELECT nope FROM sqlite_master",
        MASTER,
      );
    }));
});

describe("sqlite_master を使う問い合わせ", () => {
  it("結合・副問い合わせ・IN・LIKE・集約・CTE・複合・DML の源", () =>
    withEnv(9110, async (env) => {
      await env.same(
        "CREATE TABLE users(id INTEGER PRIMARY KEY, email TEXT UNIQUE)",
        "CREATE TABLE posts(id INTEGER PRIMARY KEY, uid INT, title TEXT)",
        "CREATE INDEX posts_uid ON posts(uid)",
        "CREATE TABLE _meta(name TEXT COLLATE NOCASE, note TEXT)",
        "INSERT INTO _meta VALUES ('USERS', 'u'), ('posts', 'p'), ('gone', 'g'), (NULL, 'n')",
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
        "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='users'",
        "SELECT m.name, x.note FROM sqlite_master m JOIN _meta x ON x.name = m.name ORDER BY 1",
        "SELECT m.name, x.note FROM sqlite_master m JOIN _meta x ON m.name = x.name ORDER BY 1",
        "SELECT x.name, m.sql FROM _meta x LEFT JOIN main.sqlite_schema AS m ON m.name = lower(x.name) AND m.type = 'table' ORDER BY x.note",
        "SELECT note FROM _meta WHERE lower(name) IN (SELECT name FROM sqlite_master) ORDER BY note",
        "SELECT note FROM _meta x WHERE NOT EXISTS (SELECT 1 FROM sqlite_master m WHERE m.name = lower(x.name)) ORDER BY note",
        "SELECT type, count(*) AS n, group_concat(name) FROM (SELECT * FROM sqlite_master ORDER BY name) GROUP BY type ORDER BY type",
        "WITH t AS (SELECT name FROM sqlite_master WHERE type='table') SELECT a.name, b.name FROM t a, t b WHERE a.name < b.name ORDER BY 1, 2",
        "SELECT name FROM sqlite_master UNION SELECT name FROM _meta ORDER BY 1",
        "SELECT sqlite_master.name FROM sqlite_master WHERE sqlite_master.rowid = 1",
        "SELECT rowid, _rowid_, oid FROM sqlite_schema WHERE rowid > 2",
        "SELECT (SELECT sql FROM sqlite_master WHERE name = 'posts_uid') AS s",
        "SELECT rootpage = '0', typeof(rootpage), typeof(sql) FROM sqlite_master",
        "INSERT INTO _meta SELECT name, type FROM sqlite_master",
        "SELECT * FROM _meta ORDER BY name, note",
        "DELETE FROM _meta WHERE name IN (SELECT name FROM sqlite_master WHERE type = 'index')",
        "SELECT * FROM _meta ORDER BY name, note",
        "WITH sqlite_master AS (SELECT 1 AS x) SELECT * FROM sqlite_master",
        ["SELECT count(*) FROM sqlite_master WHERE name = ?", ["users"]],
      );
    }));

  it("取引の中では自分の DDL が見え、ROLLBACK で消える", () =>
    withEnv(9112, async (env) => {
      const names = "SELECT name, sql FROM sqlite_master ORDER BY rowid";
      await env.same("CREATE TABLE a(x)");
      for (const end of ["ROLLBACK", "COMMIT"]) {
        const steps = ["CREATE TABLE b(y UNIQUE)", "ALTER TABLE a ADD COLUMN z", "CREATE INDEX i ON b(y)", "ALTER TABLE b RENAME TO c", "DROP TABLE a"];
        await env.same("BEGIN", ...steps.flatMap((s) => [s, names]), end, names);
      }
    }));

  it("行の注釈で終わる ADD COLUMN も、読める文面を残す", () =>
    withEnv(9114, async (env) => {
      await env.dinf("CREATE TABLE a(x)");
      await env.dinf("ALTER TABLE a ADD COLUMN y INT -- c");
      await env.dinf("ALTER TABLE a RENAME TO b");
      for (const r of await env.dinf("SELECT sql FROM sqlite_master")) expect(r.rows).toEqual([[sqlText('CREATE TABLE "b"(x, y INT)')]]);
    }));
});

const big = (_: string, x: unknown) => (typeof x === "bigint" ? `${x}n` : x);

describe("文面を持たないカタログ", () => {
  it("定義から作った文面は、SQLite が読めて同じ表と索引になる", () =>
    withEnv(9120, async (env) => {
      await env.same(
        "CREATE TABLE a(id INTEGER PRIMARY KEY, \"b\"\"c\" TEXT COLLATE NOCASE DEFAULT 'q''r', r REAL NOT NULL DEFAULT 1.5, n DEFAULT NULL)",
        "CREATE TABLE w(b UNIQUE, a TEXT, c, PRIMARY KEY (a DESC, c), UNIQUE (c, b)) WITHOUT ROWID",
        "CREATE TABLE h(x INT, t TEXT DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (t))",
        "CREATE UNIQUE INDEX ia ON a(\"b\"\"c\" DESC, r) WHERE r > 1.0 AND n IS NOT NULL",
        "CREATE INDEX ih ON h(x COLLATE RTRIM)",
      );
      const catalog = env.clients[1]!.snapshotCatalog();
      const bare = [...catalog.tablesById.values()].map(({ sql: _s, schemaRowid: _r, ...t }) => ({
        ...t,
        columns: t.columns.map(({ defaultText: _d, ...c }) => c),
        indexes: t.indexes.map(({ sql: _is, schemaRowid: _ir, ...i }) => i),
      }));
      const state: CatalogState = { schemaEpoch: 5, minSchemaEpoch: 5, nextTableId: 9, nextIndexId: 9, tables: bare };
      const objects = schemaObjects(snapshot(state).tablesById.values());
      expect(objects.map((o) => o.name)).toEqual(["a", "ia", "w", "sqlite_autoindex_w_1", "sqlite_autoindex_w_3", "h", "sqlite_autoindex_h_1", "ih"]);
      await withEnv(9121, async (copy) => {
        await copy.same(...objects.flatMap((o) => (o.sql === null ? [] : [o.sql])));
        for (const t of ["a", "w", "h"])
          for (const p of ["table_info", "index_list"])
            expect(shape(copy.oracle.run(`PRAGMA ${p}(${t})`)), `${p}(${t})`).toEqual(shape(env.oracle.run(`PRAGMA ${p}(${t})`)));
        for (const i of ["ia", "ih", "sqlite_autoindex_w_1", "sqlite_autoindex_w_3"])
          expect(copy.oracle.run(`PRAGMA index_xinfo(${i})`).rows).toEqual(env.oracle.run(`PRAGMA index_xinfo(${i})`).rows);
      });
    }));
});

/** DEFAULT の文面 (括弧や数の書き方) と索引を作った順は、定義からは戻らないので比べない。 */
const shape = (r: { rows: readonly (readonly unknown[])[] }) =>
  r.rows.map((row) => row.filter((_, i) => i !== 4 && i !== 0).map((x) => JSON.stringify(x, big)).join()).sort();
