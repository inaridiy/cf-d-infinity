// 未解決: 行を読み書きする文の表の名前が、ASCII でない文字の大文字と小文字だけが違う別の表を名指すと、D∞ はその別の表を読み書きする。
//
// SQLite は名前の大文字と小文字を ASCII だけ畳んで比べる。`té` と `tÉ` は別の名前で、`tÉ` しかなければ `INSERT INTO "Té"` は
// `no such table: Té` で失敗する。D∞ のプランナは、名前を JS の toLowerCase (Unicode の大文字と小文字を畳む) で畳んで表定義を引く
// (src/sql/plan.ts の findTable、findView、same) ので、`tÉ` に行を入れて成功する (誤った答え。行が別の表に入る)。カタログの名前の鍵
// (src/catalog.ts の objectKey、epoch、fence、行ロックの表) も同じ畳み方である。2 つの表が `té` と `tÉ` のように並ぶと、fenceOf は
// 1 つの鍵から 1 つの表しか返さない (読んで気付いた。再現の試験はない)。2 つを並ばせないために、DDL は、もうある名前と ASCII でない
// 文字の大文字と小文字だけが違う新しい名前を、形で断る (src/sql/ddl.ts の Names.assertNoTwin。DDL の名前の解決は、SQLite に比べさせる)。
// この試験の形は、表が 1 つでも起きる。
//
// 見つけたのは、DDL の名前の解決の検査 (test/ddl-names.ts、2026-11-18)。その検査は、この形の文を流さずに数える (knownOpen)。
// 不変条件は、計画書の規則 4 の「SQLite と同じ答えを返すか、文の形で断る」で、持ち主は名前の比べ方 (プランナとカタログの鍵)。
// 直したら test/ へ移し、assertNoTwin の拒否を外す。
import { describe, expect, it } from "vitest";
import { diff } from "../diff";

describe("a statement that names a table by a non-ASCII case variant", () => {
  it("fails with no such table, as SQLite does, instead of writing another table", async () => {
    const problems = await diff(`
      CREATE TABLE "tÉ" (id INTEGER PRIMARY KEY, a INTEGER);
      INSERT INTO "Té" (id, a) VALUES (1, 1);
      SELECT count(*) FROM "tÉ";
    `, 2);
    expect(problems).toEqual([]);
  });
});
