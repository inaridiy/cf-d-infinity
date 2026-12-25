// VIEW の差分試験。読む文を束縛するたびに中身を展開するので、元の表の変更・消滅・作り直しの後も SQLite と同じに見えること。

import { describe, expect, it } from "vitest";
import { withEnv } from "./schema-env";

const MASTER = "SELECT rowid, type, name, tbl_name, rootpage = 0 AS virtual, sql FROM sqlite_master ORDER BY rowid";
const SETUP = [
  "CREATE TABLE a(id INTEGER PRIMARY KEY, k TEXT COLLATE NOCASE, n INT, r REAL, raw)",
  "CREATE TABLE b(id INTEGER PRIMARY KEY, aid INT, v varchar(20) DEFAULT 'x')",
  "CREATE INDEX b_aid ON b(aid)",
  "INSERT INTO a VALUES (1, 'Ab', 10, 1.5, 'q'), (2, 'cd', NULL, 2, 7), (3, NULL, 30, NULL, NULL), (4, 'AB', 10, 4.25, x'01'), (5, 'zz', -5, 0, '10')",
  "INSERT INTO b VALUES (1, 1, 'one'), (2, 1, 'two'), (3, 2, NULL), (4, 9, 'lost'), (5, 4, 'Four')",
];

describe("CREATE VIEW / DROP VIEW", () => {
  it("式・別名・列の名前・CTE・複合・入れ子の VIEW を、SQLite と同じに読む", () =>
    withEnv(9400, async (env) => {
      await env.same(...SETUP);
      await env.same(
        "create  view  v1 as select id, k, n + 1 AS m, lower(k), k AS id from a where n is not null -- tail",
        "CREATE VIEW IF NOT EXISTS main.\"v 2\"(x, \"y y\", z) AS SELECT a.id, b.v, count(*) FROM a LEFT JOIN b ON b.aid = a.id GROUP BY a.id, b.v ;",
        "CREATE VIEW v3 AS WITH t(q) AS (SELECT n FROM a), u AS (SELECT q FROM t WHERE q > 0) SELECT sum(q) AS s, count(*) FROM u",
        "CREATE VIEW v4 AS SELECT x AS id, \"y y\" AS k FROM \"v 2\" UNION ALL SELECT id, k FROM v1 ORDER BY 1 DESC LIMIT 6",
        "CREATE VIEW v5 AS SELECT * FROM a",
        "CREATE VIEW v6 AS SELECT 1, 'x' AS t, NULL AS u, 2.5 AS r, x'00' AS b, CAST(id AS TEXT) AS c, (SELECT v FROM b ORDER BY id LIMIT 1) AS q FROM a",
        "CREATE VIEW v7 AS VALUES (1, 'a'), (2, 'b')",
        "CREATE VIEW v8 AS SELECT DISTINCT n FROM a",
        MASTER,
      );
      for (const v of ["v1", "\"v 2\"", "v3", "v4", "v5", "v6", "v7", "v8"])
        await env.same(`SELECT * FROM ${v}`, `SELECT count(*) FROM ${v}`, `PRAGMA table_info(${v})`, `PRAGMA table_xinfo(${v})`, `PRAGMA index_list(${v})`, `PRAGMA table_list(${v})`);
      await env.same(
        "SELECT * FROM v1 WHERE k = 'ab' ORDER BY id",
        "SELECT v1.m, x.k FROM v1 JOIN v5 AS x ON x.k = v1.k ORDER BY 1, 2, x.id",
        "SELECT m FROM v1 AS w WHERE w.id IN (SELECT aid FROM b) ORDER BY m, w.id",
        "SELECT \"id:1\" FROM v1 ORDER BY id",
        "SELECT m, typeof(m) FROM v1 WHERE m = '11'",
        "SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM \"v 2\" WHERE x = a.id AND \"y y\" IS NOT NULL) ORDER BY 1",
        "SELECT a.id, (SELECT max(m) FROM v1 WHERE v1.id <= a.id) FROM a ORDER BY 1",
        "SELECT k FROM a WHERE n IN v8 ORDER BY id",
        "SELECT 1 WHERE 1 IN v5",
        "SELECT b.id, w.m FROM b LEFT JOIN v1 w ON w.id = b.aid AND w.m > 5 ORDER BY b.id",
        "WITH a AS (SELECT 99 AS id) SELECT v5.id, a.id FROM v5, a ORDER BY 1",
        "SELECT rowid FROM v5",
        "SELECT nope FROM v5",
        "INSERT INTO b(aid, v) SELECT id, k FROM v5 WHERE n = 10 ORDER BY id",
        "UPDATE b SET v = (SELECT k FROM v5 WHERE v5.id = b.aid) WHERE aid IN (SELECT id FROM v1)",
        "SELECT * FROM b ORDER BY id",
        "SELECT m.name, p.name, p.type FROM sqlite_master m JOIN pragma_table_info(m.name) p WHERE m.type = 'view' ORDER BY m.name, p.cid",
        "PRAGMA table_list",
      );
    }));

  it("複合 SELECT の列の型は、最初の項が数への CAST なら NUM", () =>
    withEnv(9410, async (env) => {
      const views = [
        "SELECT CAST(id AS INT) m, CAST(id AS REAL) n, CAST(id AS TEXT) o, id p FROM a UNION SELECT 1, 2, 3, 4",
        "SELECT 1 m, 2 n UNION ALL SELECT CAST(id AS INT), CAST(id AS REAL) FROM a",
        "SELECT CAST(id AS INT) m, CAST(id AS INT) n FROM a UNION ALL SELECT 'x', 1.5",
        "SELECT * FROM (SELECT CAST(id AS REAL) m FROM a UNION SELECT 1)",
        "SELECT CAST(id AS REAL) m FROM a UNION SELECT CAST(id AS INT) FROM a UNION SELECT 1 ORDER BY 1 LIMIT 3",
        "VALUES (CAST(1 AS REAL)), (2), (3)",
        "VALUES (CAST(1 AS REAL))",
      ];
      await env.same("CREATE TABLE a(id INTEGER PRIMARY KEY)", ...views.flatMap((v, i) => [`CREATE VIEW c${i} AS ${v}`, `PRAGMA table_info(c${i})`]));
    }));

  it("元の表の変更・消滅・作り直し", () =>
    withEnv(9402, async (env) => {
      await env.same(...SETUP, "CREATE VIEW star AS SELECT * FROM a", "CREATE VIEW j AS SELECT s.k, b.v FROM star s JOIN b ON b.aid = s.id");
      await env.same(
        "ALTER TABLE a ADD COLUMN extra TEXT DEFAULT 'e'",
        "SELECT * FROM star ORDER BY id",
        "PRAGMA table_info(star)",
        "DROP TABLE a",
        MASTER,
        "SELECT * FROM star",
        "SELECT * FROM j",
        "PRAGMA table_info(star)",
        "CREATE TABLE a(k, id)",
        "INSERT INTO a VALUES ('new', 1)",
        "SELECT * FROM star",
        "SELECT * FROM j ORDER BY v",
        "DROP VIEW star",
        "SELECT * FROM j",
        "DROP VIEW IF EXISTS star",
        "DROP VIEW star",
        "CREATE TABLE star(id, k)",
        "SELECT count(*) FROM j",
      );
    }));

  it("取引の中で作って読めて、ROLLBACK で消える", () =>
    withEnv(9404, async (env) => {
      await env.same(...SETUP);
      for (const end of ["ROLLBACK", "COMMIT"])
        await env.same(
          "BEGIN", "CREATE TABLE t(x)", "INSERT INTO t VALUES (1), (2)", "CREATE VIEW v AS SELECT x * 2 AS y FROM t", "INSERT INTO t VALUES (3)",
          "SELECT y FROM v ORDER BY y", MASTER, end, "SELECT y FROM v ORDER BY y", MASTER,
        );
    }));

  it("名前の衝突・種類の取り違え・書込・循環の誤りは、SQLite と同じ文言", () =>
    withEnv(9406, async (env) => {
      await env.same(...SETUP);
      await env.same(
        "CREATE VIEW v AS SELECT id FROM a",
        "CREATE VIEW V AS SELECT 1",
        "CREATE VIEW IF NOT EXISTS v AS SELECT 1",
        "CREATE VIEW a AS SELECT 1",
        "CREATE VIEW IF NOT EXISTS a AS SELECT 1",
        "CREATE VIEW b_aid AS SELECT 1",
        "CREATE TABLE v(x)",
        "CREATE TABLE IF NOT EXISTS v(x)",
        "CREATE INDEX v ON a(n)",
        "CREATE INDEX i ON v(id)",
        "DROP TABLE v",
        "DROP TABLE IF EXISTS v",
        "DROP VIEW a",
        "DROP VIEW IF EXISTS a",
        "DROP VIEW nope",
        "ALTER TABLE v RENAME TO w",
        "ALTER TABLE v ADD COLUMN z",
        "ALTER TABLE a RENAME TO v",
        "INSERT INTO v VALUES (1)",
        "UPDATE v SET id = 1",
        "DELETE FROM v",
        "CREATE VIEW p AS SELECT ?1",
        "CREATE VIEW sqlite_v AS SELECT 1",
        "CREATE VIEW miss AS SELECT * FROM nowhere",
        "SELECT * FROM miss",
        "DELETE FROM miss",
        "CREATE VIEW few(x, y) AS SELECT 1",
        "SELECT * FROM few",
        "CREATE VIEW c1 AS SELECT * FROM c2",
        "CREATE VIEW c2 AS SELECT * FROM c1",
        "SELECT * FROM c1",
        "CREATE VIEW badcol AS SELECT zzz FROM a",
        "SELECT * FROM badcol",
        MASTER,
      );
    }));

  it("D∞ が断る形は、作る文で断る", () =>
    withEnv(9408, async (env) => {
      await env.dinf("CREATE TABLE a(x)");
      await env.refused(/unsupported/, "CREATE TEMP VIEW v AS SELECT 1", "CREATE VIEW v AS SELECT x FROM a WHERE x REGEXP 'q'");
      for (const r of await env.dinf("SELECT count(*) FROM sqlite_master WHERE type = 'view'")) expect(r.rows).toEqual([[{ tag: "int", value: 0n }]]);
    }));
});
