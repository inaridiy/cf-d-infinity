// 未解決の問題 31 (2026-11-18 に UNIQUE の段 1 で直した): 表の制約 (UNIQUE、PRIMARY KEY) に、列の定義と大文字小文字の違う綴りで
// 列を書くと、表定義がその綴りのまま記録されていた。
//
// SQLite は列の名前の大文字と小文字を区別しない。`CREATE TABLE u (id INTEGER PRIMARY KEY, email TEXT, UNIQUE (EMAIL))` の
// UNIQUE は email の列に掛かる。DDL の解釈 (src/sql/ddl.ts の createTable) は、制約に書いてある文面をそのまま列の名前として
// 記録していた (uniqueSets、pk)。列の定義の名前 (columns) と突き合わせなかった。
//
//   UNIQUE (EMAIL)      shard key (id) を含まないので、シャードをまたぐ UNIQUE として扱い、シャードへ送る CREATE TABLE から制約を外して
//                       index の表 `__gidx_u_0_key` (列は "EMAIL") を作っていた。重複した email の INSERT が通り、index の表には項目が
//                       1 つも入らなかった。Worker の SQLite は利用者の文をそのまま再生するので UNIQUE を持つ。以後、この表の行を
//                       Worker に集める読みは `UNIQUE constraint failed: u.email` で失敗した。シャードが 1 つでも同じだった。
//   PRIMARY KEY (A)     pk と shard key が ["A"] になっていた。型は列 "A" で引くので見つからず、INTEGER でも rowid の別名にならず
//                       (rowidAlias は null、shard key の親和性は BLOB)、INSERT は、列をどう書いても
//                       `unsupported: NULL in the primary key column A` で断られた (誤った拒否。表が使えない)。
//
// 見つけたのは、表の制約の PRIMARY KEY の列の読み方を直しているとき (2026-11-14、`PRIMARY KEY (a COLLATE NOCASE)` の TypeError)。
// 不変条件は 7 (シャードをまたぐ UNIQUE の項目と行の一致) と 6 (行と shard key の同一性)、持ち主は ddl.ts の createTable である。
// 直し方 (docs/design-unique-keys.md の「未解決の問題 31」): 表定義を記録する Meta が、文を自分の SQLite で実行し、主キーと UNIQUE の
// 列を PRAGMA から読む (src/sql/resolve.ts)。名前は SQLite が解くので、定義の綴りになる。列の解決の検査 (test/unique-columns.test.ts
// の caseVariants) が、乱択の DDL で同じことを確かめる。
// `CREATE UNIQUE INDEX i ON u (EMAIL)` の誤った拒否 (`no such column`) は、Worker の確かめ (Db.assertReplays) が構文木の読みで断るので、
// まだ残る (test/open/create-index-table-case.test.ts)。
import { describe, expect, it } from "vitest";
import { Db } from "../src/client/db";
import { diff } from "./diff";
import { SimCluster } from "./sim";

describe("a table constraint that spells a column in another case than its definition", () => {
  it("enforces UNIQUE (EMAIL) on the column email, as SQLite does", async () => {
    for (const shards of [1, 3]) {
      const problems = await diff(`
        CREATE TABLE u (id INTEGER PRIMARY KEY, email TEXT, n INTEGER, UNIQUE (EMAIL));
        INSERT INTO u VALUES (1, 'a', 1), (2, 'b', 2), (3, 'c', 3), (4, 'd', 4);
        INSERT INTO u VALUES (5, 'a', 5);
        UPDATE u SET email = 'b' WHERE id = 4;
        SELECT id, email, n FROM u ORDER BY id;
      `, shards);
      expect(problems, `${shards} shards`).toEqual([]);
    }
  });

  it("records the defined column as the primary key, so that an INTEGER one is the rowid", async () => {
    const c = new SimCluster({ shards: 1 });
    await new Db(c).query("CREATE TABLE s (a INTEGER, b TEXT, PRIMARY KEY (A))");
    const def = (await c.catalog()).tables.s!;
    expect({ pk: def.pk, shardKey: def.shardKey, rowidAlias: def.rowidAlias, skAffinity: def.skAffinity })
      .toEqual({ pk: ["a"], shardKey: ["a"], rowidAlias: "a", skAffinity: ["INTEGER"] });
  });

  it("lets rows into a table whose primary key is spelled in another case, as SQLite does", async () => {
    for (const shards of [1, 3]) {
      const problems = await diff(`
        CREATE TABLE s (a INTEGER, b TEXT, PRIMARY KEY (A));
        INSERT INTO s (b) VALUES ('x');
        INSERT INTO s VALUES (7, 'y');
        INSERT INTO s VALUES (7, 'z');
        SELECT a, b FROM s ORDER BY a;
      `, shards);
      expect(problems, `${shards} shards`).toEqual([]);
    }
  });
});
