// 分割の前に、動く行を書いた (か、行ロックを取って読んだ) 取引は、分割の後も続き、自分の書き込みを見て確定する (計画書の未解決の問題 37
// の続き。問題 49 と同じ欠陥。2026-11-18 に直した)。前は、次の文が競合で断られた。
//
// 段 2 では、範囲表を取り替えると、溜めた書き込みと行ロックが、書いたときのシャードのものとして残り、新しい持ち主の文から見えなかった。
// そこで、取り替えずに断った (Txn.reroute)。直すには、溜めた書き込みを、いまの範囲表の持ち主へ分け直す規則 (書き込みの分け直し) と、
// 行ロックを運ぶ規則 (docs/design-refresh-across-move.md の不変条件 F) が要った。
// 分割の前に読んだ範囲を持つ取引は、2026-11-17 に分割をまたげるようになった (test/transaction-across-split.test.ts。この再現は、その
// 3 つ目の試験だった)。
// 2026-11-18 に、溜めた書き込みを行ごとに持ち、いまの持ち主へ送る規則が入った (M23k。src/client/db.ts の Txn.writes)。この再現の取引は
// SQL の BEGIN で、書いた行の範囲は、行ロックを取って読んだ範囲である。その範囲が動いた、という Worker の競合で断られた (不変条件 F)。
// 同じ日に、その範囲も、使うたびに since のまま、いまの持ち主へ分け直すようになり (M23o。src/client/db.ts の rehomeSpans)、通る。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { keyString } from "../src/keys";
import { ownerOf, SUBSLOTS, tokenOf } from "../src/routing";
import { SimCluster } from "./sim";

const ROWS = 40;
async function seeded(): Promise<SimCluster> {
  const c = new SimCluster({ shards: 1 });
  const db = new Db(c);
  await db.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO t VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${i + 1})`).join(", ")}`);
  return c;
}
/** s0 の範囲の後ろ半分を s1 へ動かし、動いた行の id を返す。 */
async function splitHalf(c: SimCluster): Promise<number[]> {
  const { routing } = await c.catalog();
  const r = routing.ranges.find((x) => x.shard === "s0")!;
  const cut = Math.floor((r.start + r.end) / 2 / SUBSLOTS) * SUBSLOTS;
  await split(c, "s0", "s1", { range: { start: cut, end: r.end } });
  const after = (await c.catalog()).routing;
  return Array.from({ length: ROWS }, (_v, i) => i + 1).filter((id) => ownerOf(after, keyString([BigInt(id)])) === "s1");
}
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message);

describe("a transaction that a split crosses", () => {
  it("keeps going after the split when it wrote a moved row before it, and sees its own write", async () => {
    const c = await seeded();
    const { routing } = await c.catalog();
    const r = routing.ranges.find((x) => x.shard === "s0")!;
    const cut = Math.floor((r.start + r.end) / 2 / SUBSLOTS) * SUBSLOTS;
    const id = Array.from({ length: ROWS }, (_v, i) => i + 1).find((x) => tokenOf(keyString([BigInt(x)]), keyString([BigInt(x)])) >= cut)!;
    const db = new Db(c, { retries: 0 });
    await db.query("BEGIN");
    await db.query("UPDATE t SET v = v + 100 WHERE id = ?", [id]);
    await split(c, "s0", "s1", { range: { start: cut, end: r.end } });
    expect(await db.query("SELECT v FROM t WHERE id = ?", [id]).then((x) => x.rows, (e: Error) => e.message)).toEqual([{ v: id + 100 }]);
    expect(await outcome(db.query("COMMIT"))).toBe("ok");
    expect((await new Db(c).query("SELECT v FROM t WHERE id = ?", [id])).rows).toEqual([{ v: id + 100 }]);
  });
});
