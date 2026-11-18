// 未解決 (問題 44 と、問題 31 の CREATE INDEX の形): CREATE INDEX の ON に表の名前を、列に列の名前を、定義と違う大文字と小文字で
// 書くと、`no such table: main.T` か `no such column: EMAIL` で断る。
//
// SQLite は表と列の名前の大文字と小文字を区別しない (src/sql/ddl.ts の assertFree の注釈のとおり)。CREATE TABLE t のあとの
// `CREATE INDEX i ON T (email)` と、`CREATE UNIQUE INDEX i ON t (EMAIL)` は、SQLite では通るが、D∞ は断る (誤った拒否。表定義と行は
// 壊れない)。一意でない index も UNIQUE index も同じである。
//
// 見つけたのは、列の解決の検査 (test/unique-columns.ts の tableCase と caseVariants、docs/design-unique-keys.md の段 0 の (b)、
// 2026-11-15)。不変条件は、計画書の規則 4 の「SQLite と同じ答えを返すか、文の形で断る」である (名前の綴りで断るのは、形の拒否として
// `unsupported:` ですらない)。
//
// UNIQUE の段 1 (2026-11-18) で、表定義を記録する Meta の読みは直った。Meta は文を自分の SQLite で実行し、index の表と列を PRAGMA
// から読む (src/sql/resolve.ts。test/unique-columns.test.ts が tableCase と caseVariants を既定で流す)。まだ断るのは、その前に Worker
// が DDL を確かめる所 (src/client/db.ts の Db.assertReplays) である。そこは parseDdl を scratch なしで呼び、構文木の読み (名前を書いた
// とおりに取る) で表と列を引く。持ち主は src/client/db.ts の assertReplays で、直し方は、Worker の SQLite (openScratch) を先に開いて
// parseDdl に渡すことである (段 1 では src/client/ を変えない約束だった)。直したら test/ へ移す。
import { describe, expect, it } from "vitest";
import { diff } from "../diff";

describe("CREATE INDEX that spells a name in another case than its definition", () => {
  it("creates the index on a table name spelled in another case, as SQLite does", async () => {
    const problems = await diff(`
      CREATE TABLE t (id INTEGER PRIMARY KEY, email TEXT, n INTEGER);
      INSERT INTO t VALUES (1, 'a', 1), (2, 'b', 2);
      CREATE INDEX t_n ON T (n);
      CREATE UNIQUE INDEX t_email ON T (email);
      INSERT INTO t VALUES (3, 'a', 3);
      SELECT id, email, n FROM t ORDER BY id;
    `, 2);
    expect(problems).toEqual([]);
  });

  it("creates a UNIQUE index on a column spelled in another case, as SQLite does", async () => {
    for (const shards of [1, 3]) {
      const problems = await diff(`
        CREATE TABLE u (id INTEGER PRIMARY KEY, email TEXT, n INTEGER);
        INSERT INTO u VALUES (1, 'a', 1), (2, 'b', 2);
        CREATE UNIQUE INDEX u_email ON u (EMAIL);
        INSERT INTO u VALUES (3, 'a', 3);
        UPDATE u SET email = 'a' WHERE id = 2;
        SELECT id, email, n FROM u ORDER BY id;
      `, shards);
      expect(problems, `${shards} shards`).toEqual([]);
    }
  });
});
