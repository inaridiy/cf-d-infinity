// 取引は、途中の範囲の移動 (分割) の前に読んだ範囲が動いても、分割をまたいで続く (計画書の未解決の問題 37。2026-11-17 に、
// docs/design-refresh-across-move.md の不変条件 B、C、D で直した)。
//
// 約束 (docs/sql-language.md の「取引」): 取引の途中で範囲が動いても、取引は続けられる。動いた行への文は新しい持ち主へ送る。動いた範囲を、
// 移動の時刻より前の読み取り時刻で読む文は、その時刻のまま答える (新しい持ち主が、前の持ち主に尋ね、自分の残した版を重ねる)。確定の
// 検証は、読んだ範囲を受け持ったシャードの記録を全部通り、読んだ行が変わっていれば競合になる。移動がなく、同じ行が別の接続に書かれた
// ときと同じ扱いである。`not owner` では失敗しない。
//   1 つ目の試験: 取引は、分割の前のスナップショットのまま、動いた範囲を読み直し、動いた行を書いて確定する。
//   2 つ目の試験: 別の接続が動いた行を書けば、確定が競合で失敗し、書かなければ確定する (失敗の理由は、書き込みで、分割ではない)。
// 分割の前に、動く行を書いた取引も、2026-11-18 から続けられる (溜めた書き込みと、行ロックを取って読んだ範囲を、使うたびに新しい持ち主へ
// 分け直す。M23k と M23o。test/transaction-own-write-moved-before-split.test.ts)。
// 直す前は、新しい持ち主が、移動の前の時刻の読みと確かめを `read too old: moved at m` で断り、取引は時点を進められず、文が失敗した。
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
  it("keeps reading its snapshot and writes the moved rows, then commits", async () => {
    const c = await seeded();
    const tx = await new Db(c, { retries: 0 }).begin();
    const before = (await tx.query("SELECT id, v FROM t ORDER BY id")).rows;
    const moved = await splitHalf(c);
    expect(moved.length).toBeGreaterThan(0);
    const id = moved[0]!;
    expect(await outcome(tx.query("SELECT id, v FROM t ORDER BY id"))).toBe("ok");
    expect((await tx.query("SELECT id, v FROM t ORDER BY id")).rows).toEqual(before);
    expect(await outcome(tx.query("UPDATE t SET v = v + 100 WHERE id = ?", [id]))).toBe("ok");
    expect(await outcome(tx.query("UPDATE t SET v = v + 1000 WHERE v < 3"))).toBe("ok");
    expect(await outcome(tx.commit())).toBe("ok");
    const after = (await new Db(c).query("SELECT v FROM t WHERE id = ?", [id])).rows;
    expect(after).toEqual([{ v: id + 100 }]);
  });

  it("fails with a conflict, not with not owner, when a row it read changed after the split, and only then", async () => {
    // 同じ取引を、別の接続が動いた行を書く場合と書かない場合で流す。書けば競合で失敗し、書かなければ確定する。
    // 書かない場合が、失敗の理由が書き込みであって、分割ではないことを確かめる。
    const run = async (write: boolean) => {
      const c = await seeded();
      const tx = await new Db(c, { retries: 0 }).begin();
      await tx.query("SELECT id, v FROM t ORDER BY id");
      const moved = await splitHalf(c);
      if (write) await new Db(c).query("UPDATE t SET v = -1 WHERE id = ?", [moved[0]!]);
      const read = await outcome(tx.query("SELECT id, v FROM t ORDER BY id"));
      return read === "ok" ? await outcome(tx.query("UPDATE t SET v = 0 WHERE id = 1").then(() => tx.commit())) : read;
    };
    const changed = await run(true);
    expect(changed).not.toMatch(/not owner/);
    expect(changed).toMatch(/^(conflict|read too old)/);
    expect(await run(false)).toBe("ok");
  });
});
