// 未解決: DROP TABLE、DROP INDEX、ALTER TABLE、IF NOT EXISTS の付いた CREATE に、表か index の名前を定義と違う大文字と小文字で
// 書くと、D∞ は断る。SQLite は名前の大文字と小文字を ASCII だけ畳んで比べるので、どれも通る (IF NOT EXISTS は何もしない)。
//
// DDL の解釈 (src/sql/ddl.ts) は、これらの文の名前を、表定義の鍵の綴りのまま引く (dropTable と alterTable の existingTable、dropIndex の
// schema.indexes[name]、createTable と createIndex の「もうあるか」)。未解決の問題 44 (CREATE INDEX の ON の表の綴り。
// test/open/create-index-table-case.test.ts) と同じ種類で、不変条件は計画書の規則 4 の「SQLite と同じ答えを返すか、文の形で断る」で
// ある。表定義と行は壊れない (誤った拒否)。
//
// 見つけたのは、UNIQUE の段 1 (2026-11-18、docs/design-unique-keys.md の「段 1 の結果」の「段 2 に要るもの」) でコードを読んだとき。
// 列の解決の検査 (test/unique-columns.ts) の生成器は、これらの文を作らない。持ち主は ddl.ts で、直し方は、問題 44 と同じく、名前を
// scratch の sqlite_master で SQLite に解かせることである。直したら test/ へ移す。
//
// 同じ所の 2 つ目: `main.` を付けた名前 (`CREATE TABLE main.x`、`CREATE INDEX main.i ON t (a)`) は、TypeError で落ちる。parseDdl の
// ident が、名前の節 (member_expr) から名前を取れず undefined を返し、userName の isInternalName が落ちる。段 1 の前 (`4b8567d`) から同じ
// である。SQLite は main を付けた名前を受け付ける。
// (TEMP の表を断るため、createTable は `temp.` だけを見ている。)
import { describe, expect, it } from "vitest";
import { diff } from "../diff";

describe("DDL that names a table or an index in another case than its definition", () => {
  it("drops, alters and skips as SQLite does", async () => {
    const problems = await diff(`
      CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER);
      INSERT INTO t VALUES (1, 1), (2, 2);
      CREATE TABLE IF NOT EXISTS T (id INTEGER PRIMARY KEY);
      CREATE INDEX ix ON t (n);
      CREATE INDEX IF NOT EXISTS IX ON t (n);
      DROP INDEX IX;
      ALTER TABLE T ADD COLUMN m INTEGER DEFAULT 7;
      SELECT id, n, m FROM t ORDER BY id;
      DROP TABLE T;
      SELECT count(*) FROM sqlite_master WHERE name = 't';
    `, 2);
    expect(problems).toEqual([]);
  });

  it("creates a table and an index named with the main schema, as SQLite does", async () => {
    const problems = await diff(`
      CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER);
      CREATE TABLE main.x (id INTEGER PRIMARY KEY, a INTEGER);
      CREATE INDEX main.i ON t (a);
      INSERT INTO x VALUES (1, 1);
      SELECT name FROM sqlite_master WHERE name IN ('x', 'i') ORDER BY name;
    `, 2);
    expect(problems).toEqual([]);
  });
});
