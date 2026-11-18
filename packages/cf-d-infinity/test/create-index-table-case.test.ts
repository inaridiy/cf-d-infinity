// 問題 44 と、問題 31 の CREATE INDEX の形 (2026-11-18 に直った): CREATE INDEX の ON に表の名前を、列に列の名前を、定義と違う大文字と
// 小文字で書いても、SQLite と同じく index を作る。
//
// SQLite は表と列の名前の大文字と小文字を区別しない (ASCII だけを畳む)。CREATE TABLE t のあとの `CREATE INDEX i ON T (email)` と、
// `CREATE UNIQUE INDEX i ON t (EMAIL)` は、SQLite では通る。D∞ は、`no such table: main.T` か `no such column: EMAIL` で断っていた
// (誤った拒否。表定義と行は壊れない)。見つけたのは、列の解決の検査 (test/unique-columns.ts の tableCase と caseVariants、
// docs/design-unique-keys.md の段 0 の (b)、2026-11-15)。不変条件は、計画書の規則 4 の「SQLite と同じ答えを返すか、文の形で断る」である。
//
// UNIQUE の段 1 で、表定義を記録する Meta の読みが直り、段 1 の続き (docs/design-unique-keys.md の「段 1 の続き」) で、Worker の確かめ
// (src/client/db.ts の Db.assertReplays) も、履歴を再生した Worker の SQLite を parseDdl に渡すようになった。表の名前は SQLite の比べ方で
// 表定義から引き (src/sql/ddl.ts の Names)、列は文をその SQLite で実行して PRAGMA から読む。どちらの試験も、断った文がないことも確かめる
// (test/diff.ts は `unsupported:` の文を飛ばす)。
import { describe, expect, it } from "vitest";
import { diff } from "./diff";

describe("CREATE INDEX that spells a name in another case than its definition", () => {
  it("creates the index on a table name spelled in another case, as SQLite does", async () => {
    const unsupported: string[] = [];
    const problems = await diff(`
      CREATE TABLE t (id INTEGER PRIMARY KEY, email TEXT, n INTEGER);
      INSERT INTO t VALUES (1, 'a', 1), (2, 'b', 2);
      CREATE INDEX t_n ON T (n);
      CREATE UNIQUE INDEX t_email ON T (email);
      INSERT INTO t VALUES (3, 'a', 3);
      SELECT id, email, n FROM t ORDER BY id;
    `, 2, [], unsupported);
    expect(problems).toEqual([]);
    expect(unsupported).toEqual([]);
  });

  it("creates a UNIQUE index on a column spelled in another case, as SQLite does", async () => {
    for (const shards of [1, 3]) {
      const unsupported: string[] = [];
      const problems = await diff(`
        CREATE TABLE u (id INTEGER PRIMARY KEY, email TEXT, n INTEGER);
        INSERT INTO u VALUES (1, 'a', 1), (2, 'b', 2);
        CREATE UNIQUE INDEX u_email ON u (EMAIL);
        INSERT INTO u VALUES (3, 'a', 3);
        UPDATE u SET email = 'a' WHERE id = 2;
        SELECT id, email, n FROM u ORDER BY id;
      `, shards, [], unsupported);
      expect(problems, `${shards} shards`).toEqual([]);
      expect(unsupported, `${shards} shards`).toEqual([]);
    }
  });
});
