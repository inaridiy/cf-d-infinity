// 取引が分割の前に書いた行が、分割で別のシャードへ動いた後も、同じ取引の文は、その書き込みを見る。
//
// Epoch の段 2 から、取引の文が範囲の移動で断られると、取引は範囲表を取り替えて、文を新しい持ち主で計画し直す (Txn.reroute)。
// 取引が溜めた書き込みは、書いたときのシャードのものとして残る。書いた行が動いていると、新しい持ち主へ送る文の overlay (取引自身の
// 書き込み) に、その行が入らない。行ロックを取る文 (SQL の BEGIN の書き込み、BEGIN IMMEDIATE の主キーの読み) は最新の状態で
// 実行されるので、子の範囲の床にも止められず、取引自身の書き込みを見ないまま答える (見つけたのは段 2 の作業の確かめ、2026-11-15)。
// そこで、取引が、新しい範囲表で別のシャードのものになった行を書いていれば、範囲表を取り替えずに、競合で断っていた。
// 2026-11-18 から、溜めた書き込みは行ごとに持ち、文を送るたびに、その文の試みのスナップショットで持ち主を引く (M23k。src/client/db.ts の
// Txn.writes)。新しい持ち主へ送る文の overlay に、動いた行の書き込みが入る。この試験の取引は、SQL の BEGIN (書き込みが行ロックを取る) か
// BEGIN IMMEDIATE なので、書いた行の範囲は、行ロックを取って読んだ範囲である。2026-11-18 から、行ロックは行と一緒に動き (不変条件 F の
// シャードの側)、行ロックを取って読んだ範囲も、確かめと確定に送るたびに、いまの持ち主へ since のまま分け直す (M23o。Txn.rehome)。範囲表を
// 取り替えるところは、もう断らない。答えるなら、自分の書き込みの後の値である (未解決の問題 37 と 49)。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { keyString } from "../src/keys";
import { ownerOf, SUBSLOTS, tokenOf } from "../src/routing";
import { SimCluster } from "./sim";

const ROWS = 40;
const key = (id: number) => keyString([BigInt(id)]);
const outcome = <T>(p: Promise<T>) => p.then((v) => ({ ok: v as unknown }), (e: Error) => ({ err: e.message }));

async function scene() {
  const c = new SimCluster({ shards: 1 });
  const placement = { split: true };
  const admin = new Db(c);
  await admin.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await admin.query(`INSERT INTO t VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${i + 1})`).join(", ")}`);
  const r = (await c.catalog()).routing.ranges.find((x) => x.shard === "s0")!;
  const cut = Math.floor((r.start + r.end) / 2 / SUBSLOTS) * SUBSLOTS;
  const moving = Array.from({ length: ROWS }, (_v, i) => i + 1).find((id) => tokenOf(key(id), key(id)) >= cut)!;
  return { c, moving, placement, splitIt: async () => (placement.split ? split(c, "s0", "s1", { range: { start: cut, end: r.end } }) : undefined) };
}

describe("a transaction whose locked read moved to another shard in a split", () => {
  // BEGIN IMMEDIATE の主キーの読みは、行ロックを取って最新を読む。2026-11-17 までは、ロックが読んだシャード (親) のメモリにだけあり、行が
  // 子へ動くと、別の接続は子で、待たずに行を書けた。取引が範囲表を取り替えて同じ行を子で読み直すと、別の接続の書き込みが見え、同じ取引の
  // 2 つの読みが食い違った。そこで、取り替えずに競合で断っていた。いまは、ロックが行と一緒に動き、別の接続の書き込みは、分割がないときと
  // 同じに、取引のロックを待つ。取引が lease (7.5 秒) のうちに次の文を出さなければ、ロックは切れ、書き込みが通る。取引の読み直しは
  // 書き込みの後の値を読み (ロックを取り直す)、COMMIT は、最初の読みの後の書き込みを見つけて競合になる。どれも、分割がないときと同じである。
  const run = async (split: boolean) => {
    const { c, moving, placement, splitIt } = await scene();
    placement.split = split;
    const db = new Db(c, { retries: 0 });
    await db.query("BEGIN IMMEDIATE");
    const t0 = c.runtime.now();
    const first = (await db.query("SELECT v FROM t WHERE id = ?", [moving])).rows;
    await splitIt();
    const w = await outcome(new Db(c).query("UPDATE t SET v = -1 WHERE id = ?", [moving]));
    const wroteAfterLease = c.runtime.now() - t0 >= 7_500;
    const again = await outcome(db.query("SELECT v FROM t WHERE id = ?", [moving]).then((r) => r.rows));
    const commit = await outcome(db.query("COMMIT"));
    return { first, w: "ok" in w ? "ok" : w.err, wroteAfterLease, again, commit: "ok" in commit ? "ok" : commit.err.replace(/:.*/, "") };
  };
  it("waits for the lock at the new owner and answers as without the split", async () => {
    const unsplit = await run(false);
    expect(unsplit).toMatchObject({ w: "ok", wroteAfterLease: true, again: { ok: [{ v: -1 }] }, commit: "conflict" });
    expect(await run(true)).toEqual(unsplit);
  });
});

describe("a transaction whose own write moved to another shard in a split", () => {
  for (const begin of ["BEGIN", "BEGIN IMMEDIATE"]) {
    it(`does not answer from the new owner without its own write (${begin})`, async () => {
      const { c, moving, splitIt } = await scene();
      const db = new Db(c, { retries: 0 });
      await db.query(begin);
      await db.query("UPDATE t SET v = v + 100 WHERE id = ?", [moving]);
      await splitIt();
      expect(ownerOf((await c.catalog()).routing, key(moving))).toBe("s1");
      // 取引の中では、行の値は自分の書き込みの後のものである。見えないなら、答えずに断る。
      const read = await outcome(db.query("SELECT v FROM t WHERE id = ?", [moving]).then((r) => r.rows));
      const write = await outcome(db.query("UPDATE t SET v = v + 1 WHERE id = ? RETURNING v", [moving]).then((r) => r.rows));
      expect(read).not.toEqual({ ok: [{ v: moving }] });
      expect(write).not.toEqual({ ok: [{ v: moving + 1 }] });
      for (const x of [read, write]) if ("ok" in x) expect(x.ok).toEqual([{ v: moving + 100 + (x === write ? 1 : 0) }]);
      await outcome(db.query("ROLLBACK"));
      // 確定していないので、行は元の値のままである。
      expect((await new Db(c).query("SELECT v FROM t WHERE id = ?", [moving])).rows).toEqual([{ v: moving }]);
    });
  }
});
