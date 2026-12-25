// どの語がどこで名前になるかを SQLite と比べる。SQLite の予約語をすべて、名前を書ける場所のすべてに置き、構文の誤りになるか
// どうかが同じことを確かめる。型の名前は、文面・親和性・rowid の別名まで比べる。

import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "vitest";
import { parseSql } from "../src/sql/parser";
import { DiffWorld } from "./sim/diff-world";

const KEYWORDS = `ABORT ACTION ADD AFTER ALL ALTER ALWAYS ANALYZE AND AS ASC ATTACH AUTOINCREMENT BEFORE BEGIN BETWEEN BY
CASCADE CASE CAST CHECK COLLATE COLUMN COMMIT CONFLICT CONSTRAINT CREATE CROSS CURRENT CURRENT_DATE
CURRENT_TIME CURRENT_TIMESTAMP DATABASE DEFAULT DEFERRABLE DEFERRED DELETE DESC DETACH DISTINCT DO DROP EACH
ELSE END ESCAPE EXCEPT EXCLUDE EXCLUSIVE EXISTS EXPLAIN FAIL FILTER FIRST FOLLOWING FOR FOREIGN FROM FULL
GENERATED GLOB GROUP GROUPS HAVING IF IGNORE IMMEDIATE IN INDEX INDEXED INITIALLY INNER INSERT INSTEAD
INTERSECT INTO IS ISNULL JOIN KEY LAST LEFT LIKE LIMIT MATCH MATERIALIZED NATURAL NO NOT NOTHING NOTNULL NULL
NULLS OF OFFSET ON OR ORDER OTHERS OUTER OVER PARTITION PLAN PRAGMA PRECEDING PRIMARY QUERY RAISE RANGE
RECURSIVE REFERENCES REGEXP REINDEX RELEASE RENAME REPLACE RESTRICT RETURNING RIGHT ROLLBACK ROW ROWS
SAVEPOINT SELECT SET TABLE TEMP TEMPORARY THEN TIES TO TRANSACTION TRIGGER UNBOUNDED UNION UNIQUE UPDATE USING
VACUUM VALUES VIEW VIRTUAL WHEN WHERE WINDOW WITH WITHOUT WITHIN ROWID STRICT STORED TRUE FALSE`.split(/\s+/);

const FORMS = {
  column: (k: string) => `CREATE TABLE zz (${k} INTEGER)`,
  column2: (k: string) => `CREATE TABLE zz (a INT, ${k} TEXT NOT NULL)`,
  table: (k: string) => `CREATE TABLE ${k} (a)`,
  type: (k: string) => `CREATE TABLE zz (a ${k})`,
  type2: (k: string) => `CREATE TABLE zz (a INT ${k})`,
  asAlias: (k: string) => `SELECT 1 AS ${k}`,
  bareAlias: (k: string) => `SELECT 1 ${k}`,
  bareAlias2: (k: string) => `SELECT 1 ${k} FROM t`,
  tableAlias: (k: string) => `SELECT 1 FROM t ${k}`,
  tableAsAlias: (k: string) => `SELECT 1 FROM t AS ${k}`,
  ref: (k: string) => `SELECT x.${k} FROM (SELECT 1 AS "${k}") AS x`,
  bareRef: (k: string) => `SELECT ${k} FROM (SELECT 1 AS "${k}") AS x`,
  expr: (k: string) => `SELECT 1 FROM (SELECT 1 AS "${k}") AS x WHERE 1 AND ${k} = 1`,
  orderBy: (k: string) => `SELECT 1 FROM (SELECT 1 AS "${k}") AS x ORDER BY ${k}`,
  qual: (k: string) => `SELECT ${k}.a FROM (SELECT 1 AS a) AS "${k}"`,
  collist: (k: string) => `INSERT INTO t (${k}) VALUES (1)`,
  collist2: (k: string) => `INSERT INTO t (a, ${k}) VALUES (1, 2)`,
  set: (k: string) => `UPDATE t SET ${k} = 1`,
  cte: (k: string) => `WITH ${k} AS (SELECT 1 AS a) SELECT a FROM ${k}`,
  index: (k: string) => `CREATE INDEX ${k} ON t (a)`,
  indexCol: (k: string) => `CREATE INDEX zi ON t (${k})`,
  using: (k: string) => `SELECT 1 FROM (SELECT 1 AS "${k}") JOIN (SELECT 1 AS "${k}") USING (${k})`,
  returning: (k: string) => `DELETE FROM t WHERE 0 RETURNING 1 ${k}`,
  drop: (k: string) => `DROP TABLE IF EXISTS ${k}`,
  window: (k: string) => `SELECT sum(a) OVER ${k} FROM t WINDOW ${k} AS ()`,
  func: (k: string) => `SELECT ${k}(1)`,
  constraint: (k: string) => `CREATE TABLE zz (a, CONSTRAINT ${k} UNIQUE (a))`,
  addColumn: (k: string) => `ALTER TABLE t ADD COLUMN ${k} TEXT`,
};

/** 合わせていない組。どれも意味のない書き方である: 参照のない列の DEFERRABLE と、引用しない FILTER / INDEXED という窓の名前。 */
const KNOWN = new Set([
  "CREATE TABLE zz (a DEFERRABLE)",
  "CREATE TABLE zz (a INT DEFERRABLE)",
  "SELECT sum(a) OVER FILTER FROM t WINDOW FILTER AS ()",
  "SELECT sum(a) OVER INDEXED FROM t WINDOW INDEXED AS ()",
]);

/** SQLite が構文の誤りにするか。 */
function rejectedBySqlite(sql: string): boolean {
  const db = new DatabaseSync(":memory:");
  try {
    db.exec("CREATE TABLE t (a)");
    db.prepare(sql);
    return false;
  } catch (e) {
    return /syntax error|incomplete input/.test((e as Error).message);
  } finally {
    db.close();
  }
}

function rejectedByParser(sql: string): boolean {
  try {
    parseSql(sql);
    return false;
  } catch {
    return true;
  }
}

describe("予約語と名前", () => {
  for (const [place, form] of Object.entries(FORMS))
    it(`${place} に置いた語`, () => {
      const differs = KEYWORDS.map(form).filter((sql) => !KNOWN.has(sql) && rejectedBySqlite(sql) !== rejectedByParser(sql));
      expect(differs.join("; ")).toBe("");
    });

  it("引用した型の名前と、名前に使う予約語", async () => {
    const w = new DiffWorld(1);
    try {
      await w.checkAll([
        'CREATE TABLE ty (id "INTEGER" PRIMARY KEY, a VARCHAR[], b "my type", c \'text\', d [int], e `REAL`(3), f INT "x")',
        "INSERT INTO ty (a, b, c, d, e, f) VALUES ('1', '1', 1, '1', '1', '1'), (2, 2, 2, 2, 2, 2)",
        "SELECT *, typeof(id), typeof(a), typeof(b), typeof(c), typeof(d), typeof(e), typeof(f) FROM ty",
        "SELECT rowid, id FROM ty WHERE id = 2",
        "PRAGMA table_info(ty)",
        "SELECT CAST('12' AS \"INTEGER\"), CAST(12 AS 'text'), CAST('1' AS [my type])",
        "CREATE TABLE ix (id INTEGER PRIMARY KEY, indexed INTEGER NOT NULL DEFAULT 0, key TEXT, action TEXT, plan)",
        "CREATE INDEX ix_indexed ON ix (indexed, key)",
        "INSERT INTO ix (indexed, key, action) VALUES (1, 'k', 'a'), (0, 'j', 'b')",
        "UPDATE ix SET indexed = indexed + 1, plan = 'p' WHERE key = 'k'",
        "SELECT indexed, ix.indexed, key AS indexed FROM ix WHERE indexed > 1 ORDER BY indexed",
        "SELECT * FROM ix INDEXED BY ix_indexed WHERE indexed = 2",
        "SELECT * FROM ix NOT INDEXED WHERE indexed = 2",
      ]);
    } finally {
      w.close();
    }
  });
});
