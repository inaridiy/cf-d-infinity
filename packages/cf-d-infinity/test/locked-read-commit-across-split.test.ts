// 分割の前に、動く行を行ロックを取って読んだ取引は、分割の後も、読み直しと COMMIT が通る (計画書の未解決の問題 37 の続き。2026-11-18 に
// 直した。docs/design-refresh-across-move.md の「不変条件 F の残り」の「Worker の側の規則 (M23o)」、specs/m23o_rehome_locked_reads.qnt の
// m23o_green の openTest)。
//
// シャードは、行ロックを行と一緒に新しい持ち主へ運ぶ。ほかの接続の書き込みは、分割がないときと同じに、取引が終わるまで待つ
// (test/lock-carry-replays.test.ts)。Worker は、範囲表を取り替えるとき (Txn.follow) に断らず、行ロックを取って読んだ範囲 (since のある範囲)
// も、確かめと確定に送るたびに、いまの持ち主へ since のまま分け直す (src/client/db.ts の rehomeSpans、Txn.rehome)。新しい持ち主は、
// 窓のうち、受け持ち始める前の部分を、前の持ち主に尋ねる (test/rehome-locked-reads.test.ts)。分割がなければ、同じ取引は、読み直しも
// COMMIT も通り、ほかの接続の書き込みは COMMIT まで待つ。
// 2026-11-18 までは、範囲表を取り替えるところが、ロックを取って読んだ範囲が動いていれば競合で断った (Txn.assertInPlace)。その条件は、
// ロックが読んだシャードのメモリにだけある、という前提で置かれた。欠陥のスイッチ refuseMovedLockedRead が、その形を戻す
// (M23o の m23o_red_today の refusalTest)。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db, type ClientFaults } from "../src/client/db";
import { keyString } from "../src/keys";
import { regionsOf, SUBSLOTS, tokenOf } from "../src/routing";
import { SimCluster } from "./sim";

const ROWS = 30;
const key = (id: number) => keyString([BigInt(id)]);
const token = (id: number) => tokenOf(key(id), key(id));
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message);

async function run(clientFaults: ClientFaults = {}) {
  const c = new SimCluster({ shards: 1, clientFaults });
  const db = new Db(c);
  await db.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO a VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
  await c.settle();
  const X = Array.from({ length: ROWS }, (_v, i) => i + 1).sort((a, b) => token(a) - token(b)).at(-1)!;
  const L = new Db(c, { retries: 0 });
  await L.query("BEGIN IMMEDIATE");
  const first = (await L.query("SELECT v FROM a WHERE id = ?", [X])).rows;
  const cut = Math.floor(token(X) / SUBSLOTS) * SUBSLOTS;
  await split(c, "s0", "s1", { range: { start: cut, end: regionsOf((await c.catalog()).routing, "s0").find((x) => token(X) >= x.start && token(X) < x.end)!.end } });
  let wroteAt = -1;
  const t0 = c.runtime.now();
  const w = outcome(new Db(c).query("UPDATE a SET v = v + 1 WHERE id = ?", [X])).then((x) => {
    wroteAt = c.runtime.now() - t0;
    return x;
  });
  await c.sleep(500);
  const again = await L.query("SELECT v FROM a WHERE id = ?", [X]).then((r) => r.rows, (e: Error) => e.message);
  const commit = await outcome(L.query("COMMIT"));
  return { X, first, again, commit, w: await w, waitedForCommit: wroteAt >= 500 };
}

describe("a transaction that read a row under a lock before the row's range moved", () => {
  it("reads the row again and commits, and another connection's write waits for the COMMIT", async () => {
    const { X, ...r } = await run();
    expect(r).toEqual({ first: [{ v: X * 10 }], again: [{ v: X * 10 }], commit: "ok", w: "ok", waitedForCommit: true });
  });
  it("m23o_red_today, put back with refuseMovedLockedRead: the read again and the COMMIT fail because of the split alone", async () => {
    const r = await run({ refuseMovedLockedRead: true });
    expect(r.again).toMatch(/^conflict: rows this transaction read under a lock moved to another shard in a split/);
    expect(r.commit).not.toBe("ok");
  });
});
