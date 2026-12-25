// STRICT 表の検証: 受け付ける型・入れられる値・誤りの文言と順が SQLite と一致すること。表の置き方・取引の内外で変わらないこと。

import { describe, expect, it } from "vitest";
import { expectSameEverywhere } from "./oracle/placement-diff";
import { randomWrite, rowExprGen, seedRange } from "./oracle/random-row-exprs";
import { SeededRng } from "./sim/virtual-runtime";

describe("STRICT 表", () => {
  it("型は INT・INTEGER・REAL・TEXT・BLOB・ANY だけ。大文字小文字は問わず、表の指定はどの順でもよい", async () => {
    await expectSameEverywhere([
      ...[
        "a", "a VARCHAR", "a INT(5)", "a DATE", "a AS (1)", "a INT, b AS (a)", "a NUMERIC", "a INT, b VARCHAR(20), c", "a INT, b DOUBLE PRECISION",
      ].map((d) => `CREATE TABLE x (${d}) STRICT`),
      "CREATE TABLE IF NOT EXISTS a (a int, b Integer, c REAL, d text COLLATE NOCASE, e BLOB, f any) STRICT", "PRAGMA table_info(a)",
      "CREATE TABLE b (a INT PRIMARY KEY, b ANY) STRICT, WITHOUT ROWID", "CREATE TABLE c (a INT PRIMARY KEY) WITHOUT ROWID, STRICT", "PRAGMA table_info(b)",
      // rowid でない主キーの列は NOT NULL になる
      "CREATE TABLE d (a TEXT PRIMARY KEY, b ANY) STRICT", "INSERT INTO d VALUES (NULL, 1)", "PRAGMA table_info(d)", "CREATE TABLE e (a TEXT, b INT, PRIMARY KEY (a, b)) STRICT", "INSERT INTO e VALUES (1, NULL)",
      "CREATE TABLE f (a INTEGER PRIMARY KEY) STRICT", "INSERT INTO f VALUES (NULL)", "SELECT * FROM f", "PRAGMA table_info(f)",
    ]);
  });

  it("値は、親和性を当てた後の型が列の型でなければ断る。ANY は何も変えずに入れる", async () => {
    const values = ["1", "1.0", "1.5", "'1'", "'1.0'", "'1.5'", "'x'", "x'31'", "NULL", "9e99", "'0x10'", "9223372036854775807", "9007199254740993", "''"];
    await expectSameEverywhere([
      "CREATE TABLE t (id INTEGER PRIMARY KEY, a INT, b INTEGER, c REAL, d TEXT, e BLOB, f ANY) STRICT",
      ...["a", "b", "c", "d", "e", "f"].flatMap((c, i) => values.map((v, j) => `INSERT INTO t (id, ${c}) VALUES (${i * 100 + j}, ${v}) RETURNING typeof(${c}), ${c}`)),
      "SELECT count(*) FROM t WHERE f = 1", "SELECT count(*) FROM t WHERE f = '1'", "SELECT count(*) FROM t WHERE a = '1'",
      "CREATE INDEX tf ON t (f)", "SELECT count(*) FROM t WHERE f = '1'", "SELECT count(*) FROM t WHERE f = 1", "SELECT f FROM t WHERE f > '' ORDER BY f",
      "CREATE TABLE loose (f ANY)", "INSERT INTO loose VALUES ('001'), (1.0)", "SELECT typeof(f), f FROM loose ORDER BY 2, 1",
      'CREATE TABLE "Q" ("a b" INT) STRICT', "INSERT INTO q VALUES ('x')",
    ]);
  });

  it("型の誤りは OR IGNORE でも断る。NOT NULL の後、CHECK と一意性の前に見る", async () => {
    await expectSameEverywhere([
      "CREATE TABLE t (id INTEGER PRIMARY KEY, a INT NOT NULL, d TEXT CHECK (d <> 'z'), u INT UNIQUE) STRICT", "INSERT INTO t VALUES (1, 1, 'a', 1)",
      "INSERT OR IGNORE INTO t VALUES (2, 'x', 'a', 2)", "INSERT OR IGNORE INTO t VALUES (2, 2, 'a', 2), (3, 'x', 'a', 3)", "INSERT OR REPLACE INTO t VALUES (2, 'x', 'a', 2)", "SELECT * FROM t",
      "INSERT INTO t VALUES (2, NULL, x'31', 2)", "INSERT INTO t VALUES (2, 'x', NULL, 1)", "INSERT INTO t VALUES (2, 'x', 'z', 1)", "INSERT INTO t VALUES ('q', 'x', 'z', 1)",
      "UPDATE t SET a = 'x'", "UPDATE OR IGNORE t SET a = 'x'", "UPDATE t SET a = '7' RETURNING typeof(a)", "INSERT INTO t VALUES (1, 5, 'b', 9) ON CONFLICT (id) DO UPDATE SET a = 'zz'",
      "INSERT INTO t VALUES (1, 'x', 'b', 9) ON CONFLICT (id) DO NOTHING", "INSERT INTO t VALUES (1, 5, 'b', 9) ON CONFLICT (id) DO NOTHING", "SELECT * FROM t",
      "CREATE TABLE d (a INT DEFAULT 'x', b TEXT DEFAULT 5, c INT NOT NULL ON CONFLICT REPLACE DEFAULT '7') STRICT", "INSERT INTO d (b) VALUES ('q')", "INSERT INTO d (a, c) VALUES (1, NULL)", "SELECT a, typeof(b), typeof(c) FROM d",
      // CHECK も生成列もない表では、rowid の衝突が型の誤りより先に決まる
      "CREATE TABLE p (id INTEGER PRIMARY KEY, a INT, u INT UNIQUE) STRICT", "INSERT INTO p VALUES (1, 1, 1), (2, 2, 2)", "UPDATE p SET a = 'x'", "UPDATE OR IGNORE p SET a = 'x' WHERE id = 1",
      "UPDATE OR IGNORE p SET id = 2, a = 'x' WHERE id = 1", "UPDATE OR IGNORE p SET u = 2, a = 'x' WHERE id = 1", "INSERT INTO p VALUES (1, 'x', 5)", "INSERT OR IGNORE INTO p VALUES (1, 'x', 5)",
      "INSERT INTO p VALUES (3, 'x', 1)", "INSERT OR IGNORE INTO p VALUES (3, 'x', 1)", "INSERT INTO p VALUES (1, 'x', 5) ON CONFLICT (id) DO UPDATE SET a = 7", "INSERT INTO p VALUES (3, 'x', 1) ON CONFLICT (u) DO UPDATE SET a = 8",
      "INSERT INTO p VALUES (3, 3, 1) ON CONFLICT (u) DO UPDATE SET a = 'x'", "SELECT * FROM p ORDER BY id",
    ]);
  });

  it("生成列にも掛かる", async () => {
    await expectSameEverywhere([
      "CREATE TABLE t (a ANY, b INT AS (a), c TEXT AS (a || '') STORED, d ANY AS (a)) STRICT", "INSERT INTO t VALUES ('x')", "INSERT INTO t VALUES ('5'), (NULL), (6)",
      "SELECT typeof(a), typeof(b), b, typeof(c), typeof(d) FROM t ORDER BY b", "UPDATE t SET a = 'x' WHERE a = 6",
      "CREATE TABLE w (a ANY, c INT AS (a) STORED NOT NULL) STRICT", "INSERT INTO w VALUES ('x')", "INSERT INTO w VALUES (NULL)", "INSERT OR IGNORE INTO w VALUES ('x')", "INSERT OR IGNORE INTO w VALUES (NULL)",
    ]);
  });

  it("ADD COLUMN は、型と、既にある行が得る値を確かめる", async () => {
    await expectSameEverywhere([
      "CREATE TABLE q (id INTEGER PRIMARY KEY, a INT) STRICT", "INSERT INTO q VALUES (1, 1), (2, NULL)",
      "ALTER TABLE q ADD COLUMN b", "ALTER TABLE q ADD COLUMN b VARCHAR", "ALTER TABLE q ADD COLUMN b INT DEFAULT 'x'", "ALTER TABLE q ADD COLUMN b INT DEFAULT '5'", "ALTER TABLE q ADD COLUMN c TEXT DEFAULT 5",
      "ALTER TABLE q ADD COLUMN d ANY DEFAULT '5'", "ALTER TABLE q ADD COLUMN e ANY AS (a || 'x')", "ALTER TABLE q ADD COLUMN f INT AS (a || 'x')", "ALTER TABLE q ADD COLUMN g INT AS (a || '1')",
      "SELECT *, typeof(b), typeof(c), typeof(d), typeof(g) FROM q ORDER BY id", "INSERT INTO q (id, b) VALUES (3, 'x')", "ALTER TABLE q RENAME TO r", "INSERT INTO r (id, b) VALUES (3, 'x')", "UPDATE r SET a = '12'", "SELECT * FROM r ORDER BY id",
    ]);
  });

  it("乱択の表と文で、SQLite と一致する", async () => {
    let ok = 0;
    const seeds = seedRange(process.env.STRICT_SEEDS, 15);
    for (const seed of seeds) {
      const rng = new SeededRng(seed * 6151);
      const cols = ["a", "b", "c"];
      const g = rowExprGen(rng, cols);
      const on = () => g.pick(["", " ON CONFLICT IGNORE", " ON CONFLICT REPLACE"]);
      const type = () => g.pick(["INT", "INTEGER", "REAL", "TEXT", "BLOB", "ANY", "ANY", "TEXT COLLATE NOCASE"]);
      const column = (c: string) => `${c} ${type()}${g.pick(["", "", " NOT NULL", ` NOT NULL${on()} DEFAULT ${g.pick(["1", "'b'"])}`])}${g.pick(["", "", ` UNIQUE${on()}`])}${g.pick(["", "", ` CHECK (${g.cond()})`])}`;
      const generated = g.pick(["", `, g ${type()} AS (${g.computed()})${g.pick(["", " STORED"])}`]);
      const id = g.pick(["INTEGER PRIMARY KEY", "INT PRIMARY KEY"]) + on();
      const statements = [`CREATE TABLE t (id ${id}, ${cols.map(column).join(", ")}${generated}) ${g.pick(["STRICT", "STRICT, WITHOUT ROWID"])}`];
      for (let i = 0; i < 25; i++) statements.push(randomWrite(rng, g, cols, { excluded: false }));
      statements.push("CREATE INDEX ix ON t (b, a)", `SELECT * FROM t WHERE b = ${g.value()} ORDER BY id`, "SELECT * FROM t ORDER BY id");
      const outcomes = await expectSameEverywhere(statements, { seed });
      ok += outcomes.filter((o) => !("error" in o)).length;
    }
    expect(ok / seeds.length).toBeGreaterThan(8);
  });
});
