// 2026-11-24 に直した (問題 73): 引数の番号 (`?N`) に上限がない (2026-11-24、入口の生成器 test/entry-fuzz.ts を書いていて見つけた。生成器はこの形を作らない)。
//
// SQLite は、32,766 を超える番号を断る (`variable number must be between ?1 and ?32766`)。束縛 (src/sql/cst.ts の bindParams) は、番号の
// 数だけ NULL の列を作るので、`SELECT ?300000000` の 1 文で Worker のメモリを使い切れる (データ用のトークンを持つ利用者)。文の中身なので、
// 入口の形の検査では断れない。受け持つのは bindParams である。
import { describe, expect, it } from "vitest";
import { Db } from "../src/client/db";
import { SimCluster } from "./sim";

describe("a parameter number that SQLite refuses", () => {
  for (const n of [0, 32_767, 40_000]) {
    it(`is refused: ?${n}`, async () => {
      await expect(new Db(new SimCluster({ shards: 2 })).query(`SELECT ?${n} AS a`, [1n])).rejects.toThrow(/variable number must be between/);
    });
  }
  it("is accepted up to 32766", async () => {
    expect((await new Db(new SimCluster({ shards: 2 })).query("SELECT ?32766 AS a", [1n])).values).toEqual([[null]]);
  });
});
