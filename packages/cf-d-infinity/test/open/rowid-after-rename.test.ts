// 未解決: ALTER TABLE ... RENAME TO の後、id を書かない INSERT が、もうある行と同じ rowid を振られ、UNIQUE の誤りで失敗する。
//
// D∞ は rowid (と INTEGER PRIMARY KEY) を、Meta の採番 (表の名前ごとの番号の列) からブロックで振る (src/client/db.ts の Db.nextId)。
// 名前を変えた表は、新しい名前の番号の列を 1 から使うので、前の名前で振った番号の行とぶつかる。SQLite は rowid を表の最大の rowid の
// 次にするので、ぶつからない。docs/sql-language.md は「一意で増えるが連続しない」と約束している。
//
// 見つけたのは、DDL の名前の解決の検査 (test/ddl-names.ts の seed 940、2026-11-18)。その検査は、id を書く INSERT だけを流す。
// 不変条件は、計画書の規則 4 (D∞ の仕組みだけで起きる失敗) で、持ち主は採番 (Meta の __seq と Db.nextId) と、名前を変える DDL である。
// 直したら test/ へ移す。
import { describe, expect, it } from "vitest";
import { diff } from "../diff";

describe("rowids after ALTER TABLE ... RENAME TO", () => {
  it("does not hand out a rowid that a row of the renamed table already has", async () => {
    const problems = await diff(`
      CREATE TABLE x (id INTEGER PRIMARY KEY, a INTEGER);
      INSERT INTO x (a) VALUES (1);
      INSERT INTO x (a) VALUES (2);
      ALTER TABLE x RENAME TO y;
      INSERT INTO y (a) VALUES (3);
      SELECT count(*) FROM y;
    `, 1);
    expect(problems).toEqual([]);
  });
});
