// 2PC の参加者の prepare が、範囲の移動で `not owner` と断るとき、取引の行ロックを放さない (M24d の KEEP_LOCKS。シャードの prepareSync)。
//
// 取引 L (SQL の BEGIN。書き込みが行ロックを取る) は、s0 の行 X を書き、s0 の行 X2 を読み、s1 の行 Y を書く。X2 の範囲が s2 へ分割で動く。
// L は移動を知らないので、COMMIT の最初の試みは、X の書き込みと X2 の読みを s0 へ送る (2PC。参加者は s0 と s1)。s0 の prepare は、X2 を
// 受け持っていないので `not owner` で断る。Worker は範囲表を取り直して確定をやり直す (M23f。M23o のモデルの attempt は、`not owner` で何も
// 変えない)。その間も、X のロックは残り、X のロックを待つ別の接続の W は、分割がないときと同じに、L の COMMIT まで待つ。
// 2026-11-18 に、生成器 8 の partial の形が見つけた (seed 1 から 200 の 23 と 95。行ロックを取って読んだ範囲の分け直し M23o を Worker に入れ、
// Worker の断り WORKER_REFUSAL を伏せるのをやめたら現れた。前は、同じ実行を Worker が先に断っていた)。そのときの prepare は、断るときに
// 取引の行ロックを全部放したので、W が COMMIT の途中で書き、やり直した COMMIT が W を見つけて競合になった。同じ日の M24d のシャードの側
// (KEEP_LOCKS。やり直す断りではロックを放さない) で直っていた。欠陥のスイッチ prepareReleasesLocks が、その形を戻す。
// X2 は、ロックを取らずに読んだ行である。この形は M23o より前からあった (Worker の前の形 refuseMovedLockedRead でも、同じ順になる)。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db, type ClientFaults } from "../src/client/db";
import { keyString } from "../src/keys";
import { ownerOf, regionsOf, SUBSLOTS, tokenOf } from "../src/routing";
import type { Faults } from "../src/types";
import { SimCluster } from "./sim";

const ROWS = 40;
const key = (id: number) => keyString([BigInt(id)]);
const token = (id: number) => tokenOf(key(id), key(id));
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message);

async function run(moved: boolean, clientFaults: ClientFaults = {}, faults: Faults = {}) {
  const c = new SimCluster({ shards: 2, clientFaults, faults });
  const admin = new Db(c);
  await admin.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await admin.query(`INSERT INTO a VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
  await c.settle();
  const { routing } = await c.catalog();
  const r = regionsOf(routing, "s0")[0]!;
  const cut = Math.floor((r.start + r.end) / 2 / SUBSLOTS) * SUBSLOTS;
  const ids = Array.from({ length: ROWS }, (_v, i) => i + 1);
  const X = ids.find((id) => ownerOf(routing, key(id)) === "s0" && token(id) < cut)!;
  const X2 = ids.find((id) => ownerOf(routing, key(id)) === "s0" && token(id) >= cut)!;
  const Y = ids.find((id) => ownerOf(routing, key(id)) === "s1")!;
  const L = new Db(c, { retries: 0 });
  await L.query("BEGIN");
  await L.query("UPDATE a SET v = v + 1 WHERE id = ?", [X]);
  await L.query("SELECT v FROM a WHERE id = ?", [X2]);
  await L.query("UPDATE a SET v = v + 1 WHERE id = ?", [Y]);
  if (moved) await split(c, "s0", "s2", { range: { start: cut, end: r.end } });
  const t0 = c.runtime.now();
  let wroteAt = -1;
  const w = outcome(new Db(c).query("UPDATE a SET v = v * 10 WHERE id = ?", [X])).then((x) => {
    wroteAt = c.runtime.now() - t0;
    return x;
  });
  await c.sleep(500);
  const commit = await outcome(L.query("COMMIT"));
  return { commit, w: await w, waitedForCommit: wroteAt >= 500, x: ((await new Db(c).query("SELECT v FROM a WHERE id = ?", [X])).rows[0] as { v: number }).v, X };
}

describe("a 2PC participant that refuses a COMMIT attempt with not owner", () => {
  it("keeps the transaction's row locks, so another connection's write waits for the retried COMMIT, as without the split", async () => {
    const unsplit = await run(false);
    expect(unsplit).toEqual({ commit: "ok", w: "ok", waitedForCommit: true, x: (unsplit.X * 10 + 1) * 10, X: unsplit.X });
    expect(await run(true)).toEqual(unsplit);
  });
  it("is older than M23o: with the Worker's form until 2026-11-18 (refuseMovedLockedRead), the same ordering also commits", async () => {
    const r = await run(true, { refuseMovedLockedRead: true });
    expect(r).toEqual({ commit: "ok", w: "ok", waitedForCommit: true, x: (r.X * 10 + 1) * 10, X: r.X });
  });
  it("put back with prepareReleasesLocks: the refused prepare releases X's lock, W writes X during the COMMIT, and the retried COMMIT conflicts", async () => {
    const r = await run(true, {}, { prepareReleasesLocks: true });
    expect(r.commit).toMatch(/^conflict: write after T/);
    expect(r.x).toBe(r.X * 10 * 10);
  });
});
