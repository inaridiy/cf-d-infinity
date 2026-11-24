// 2026-11-24 に直した (問題 72): 1 つの文に、位置の引数 (args) と名前つきの引数 (named_args) を両方渡すと、位置の引数が NULL になる (2026-11-24、入口の生成器
// test/entry-fuzz.ts を書いていて見つけた。生成器はこの形を作らない)。
//
// Hrana の入口 (src/decode/hrana.ts の params) は、両方があれば、位置の引数を `?1`、`?2` の名前で渡す。束縛 (src/sql/cst.ts の bindParams)
// は、名前つきの引数の object から、`?` と `?1` を引かない。受け持つのは bindParams である。@libsql/client は、1 つの文に片方だけを送る
// ので、この形にならない。Hrana の形としては正しく、誤りにもならずに、値が黙って消える。
import { describe, expect, it } from "vitest";
import { Db } from "../src/client/db";
import { handlePipeline } from "../src/client/hrana";
import { SimCluster } from "./sim";

describe("a Hrana statement with positional and named arguments", () => {
  for (const sql of ["SELECT ?1 AS a, :b AS b", "SELECT ? AS a, :b AS b"]) {
    it(`binds both: ${sql}`, async () => {
      const c = new SimCluster({ shards: 2 });
      const stmt = { sql, args: [{ type: "integer", value: "1" }], named_args: [{ name: ":b", value: { type: "integer", value: "2" } }] };
      const r = await handlePipeline({ baton: null, requests: [{ type: "execute", stmt }] }, async (token) => new Db(c, { token }));
      expect(r.results[0]).toMatchObject({ type: "ok", response: { result: { rows: [[{ type: "integer", value: "1" }, { type: "integer", value: "2" }]] } } });
    });
  }
});
