// 未解決: シャードをまたぐ UNIQUE のある表の名前を ALTER TABLE ... RENAME TO で変えた後、元の名前で同じ形の表を作ると、
// `table "__gidx_t_0_key" already exists` で断る。
//
// CREATE TABLE の、shard key を含まない UNIQUE は、内部の index の表 `__gidx_<表の名前>_<番号>_key` に移る (src/sql/ddl.ts の createTable)。
// RENAME TO は、その表の名前を変えない (index の名前も表定義の globalIndexes も、元の表の名前のままである)。元の名前で表を作り直すと、
// 同じ内部の名前の表を作ろうとして、Meta の写しとシャードの SQLite が断る。大文字と小文字だけが違う名前 (`T`) でも同じである
// (SQLite は内部の表の名前も、大文字と小文字を区別しない)。SQLite は通す (D∞ の仕組みだけで起きる失敗)。
//
// 見つけたのは、DDL の名前の解決の検査 (test/ddl-names.ts の seed 238、884、1234。2026-11-18)。その検査は、この形の CREATE TABLE を
// 流さずに数える (knownOpen)。名前の解決 (段 1 の続き) の前からある。不変条件は、計画書の規則 4 (D∞ の仕組みだけで起きる失敗) で、
// 持ち主は、内部の index の名前の付け方 (createTable の `${name}_${i}_key`) である。直したら test/ へ移す。
import { describe, expect, it } from "vitest";
import { diff } from "../diff";

describe("a table with a UNIQUE across shards, renamed", () => {
  it("lets a new table take the old name, as SQLite does", async () => {
    const problems = await diff(`
      CREATE TABLE t (id INTEGER PRIMARY KEY, b TEXT UNIQUE);
      ALTER TABLE t RENAME TO u;
      CREATE TABLE t (id INTEGER PRIMARY KEY, b TEXT UNIQUE);
      INSERT INTO t (id, b) VALUES (1, 'x');
      SELECT count(*) FROM t;
    `, 2);
    expect(problems).toEqual([]);
  });
});
