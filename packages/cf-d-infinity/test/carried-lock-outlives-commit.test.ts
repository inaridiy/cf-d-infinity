// 問題 69 (2026-11-24 に直した): 2PC で確定した取引の、ロックを取って読んだだけの行のロックが、範囲の移動で運ばれた先に残り、lease の
// 期限 (最後の文から 5 秒から 7.5 秒) まで、別の接続の書き込みを待たせた。待つ文の期限 (5 秒) のほうが先に来れば、SQLITE_BUSY
// (lock wait timeout) で失敗した。分割がなければ起きない (規則 4)。SQLite では、COMMIT した接続のロックは残らない。
//
// 順序。取引 L は、s0 の行 X を BEGIN IMMEDIATE の主キーの読みでロックし (X は書かない)、s1 の行 Y を書いて COMMIT する。s0 は参加者で、
// prepare は、intent を置かない X のロックを放さない (M24d の KEEP_LOCKS の形 (1))。s0 への finalize が届く前に、X の範囲が s2 へ動き、
// pull が X のロックを運ぶ (M23e の CARRY)。finalize は、取引の終わりの入口 (kernel.ts の endTxn) を通り、s0 の写しを放して、ロックを
// 運んだ記録の先 (s2) へ終わりを転送する (M23r の END_FWD)。直す前は、動いた intent の行き先にだけ転送し、X には intent がないので、
// s2 のロックを誰も放さなかった。
//
// 見つけたのは elle-sim の seed 1 (reference-full、2026-11-24)。時間の上限 (60 秒) を超えたので見つかった: 失われたロックを 5 つの取引が
// 5 秒待ち、その間も試験が 30 ms ごとに分割を続けて、シャードが 54 から 303 に増えた。不変条件は F (行ロックは行と一緒に動く) の終わりの
// 側と規則 4 で、持ち主は、シャードの「取引の終わり」である。モデルは specs/m23r_lock_end.qnt。
//
// 規則ごとの欠陥のスイッチが、同じ場面を、M23r の赤の反例に戻す (下の「put back」)。
//   finalizeEndNotForwarded   m23r_red_today          確定の適用が、終わりを転送しない (直す前の形)
//   noEarlyUnlock             m23r_red_no_early       pull の応答が飛んでいる間の確定の後に、ロックが届いて入る
//   carriedInMemory           m23r_red_memory_record  渡した側が再起動すると、finalize が転送されない
//   finalizeForwardUnchecked  m23r_red_best_effort    失われた転送が、やり直されない (持ち主の判断 9 の案 A)
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { keyString } from "../src/keys";
import { ownerOf, regionsOf, SUBSLOTS, tokenOf } from "../src/routing";
import type { Faults } from "../src/types";
import { SimCluster } from "./sim";

const ROWS = 60;
const key = (id: number) => keyString([BigInt(id)]);
const token = (id: number) => tokenOf(key(id), key(id));
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message);

interface Scene {
  moves: boolean;
  faults?: Faults;
  /** X の範囲の pull の応答を止め、その間に finalize を通してから、応答を通す (M23r の witnessEarlyEnd)。 */
  holdPull?: boolean;
  /** 移動の後、finalize の前に、渡した側 (s0) を再起動する (witnessRestartAfterForward)。 */
  restartParent?: boolean;
  /** s0 から s2 への終わりの転送を、1 回落とす。anchor の再駆動 (alarm) が finalize を送り直す (m23r_green_retry)。 */
  dropForward?: boolean;
}

async function run(o: Scene) {
  const c = new SimCluster({ shards: 2, ...(o.faults ? { faults: o.faults } : {}) });
  const db = new Db(c);
  await db.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO a VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
  await c.settle();
  const { routing } = await c.catalog();
  const own = (id: number) => ownerOf(routing, key(id));
  const ids = Array.from({ length: ROWS }, (_v, i) => i + 1).sort((a, b) => token(a) - token(b));
  // X は s0 の、token のいちばん大きい行。Z1、Z2、Y は s1 の行 (Worker は、書いていない読みの範囲の多い参加者を anchor にするので、s1 が anchor)。
  const X = ids.filter((id) => own(id) === "s0").at(-1)!;
  const [Z1, Z2, Y] = ids.filter((id) => own(id) === "s1") as [number, number, number];
  const cut = Math.floor(token(X) / SUBSLOTS) * SUBSLOTS;
  const range = { start: cut, end: regionsOf(routing, "s0").find((x) => token(X) >= x.start && token(X) < x.end)!.end };

  const L = new Db(c, { retries: 0 });
  await L.query("BEGIN IMMEDIATE");
  for (const id of [X, Z1, Z2]) await L.query("SELECT v FROM a WHERE id = ?", [id]);
  await L.query("UPDATE a SET v = v + 1 WHERE id = ?", [Y]);

  // s0 への finalize を、X の範囲の移動が終わるまで止める (本番では、anchor の再起動や遅い RPC)。COMMIT の答えは、その前に返っている。
  let release!: () => void;
  const held = new Promise<void>((r) => (release = r));
  let caught = false;
  c.net.gate = (m) => {
    if (m.method !== "finalize" || m.to !== "s0") return undefined;
    caught = true;
    return held;
  };
  let dropped = 0;
  if (o.dropForward) c.net.drop = (m) => m.method === "unlock" && m.from === "s0" && m.to === "s2" && dropped++ === 0;
  const commit = await outcome(L.query("COMMIT"));
  if (o.moves && o.holdPull) {
    let pass!: () => void;
    const pull = new Promise<void>((r) => (pass = r));
    let holding = true;
    let pulled = false;
    c.net.reply = (m) => {
      if (!holding || m.method !== "pull" || m.to !== "s0") return undefined;
      pulled = true;
      return pull;
    };
    const splitting = split(c, "s0", "s2", { range });
    for (let k = 0; k < 400 && !pulled; k++) await c.sleep(1);
    if (!pulled) throw new Error("the pull's answer was never held");
    release();
    await c.sleep(50);
    holding = false;
    pass();
    await splitting;
  } else if (o.moves) await split(c, "s0", "s2", { range });
  if (o.restartParent) c.restart("s0");
  release();
  await c.sleep(50);
  // 落とした転送は、finalize を失敗させる。anchor の再駆動が、finalize を送り直す。
  if (o.dropForward) for (let k = 0; k < 3; k++) await c.fireAlarms();

  const t0 = c.runtime.now();
  const w = await outcome(new Db(c).query("UPDATE a SET v = v * 10 WHERE id = ?", [X]));
  return { caught, commit, w, wWaited: c.runtime.now() - t0 > 500, ...(o.dropForward ? { dropped } : {}) };
}

const EXPECTED = { caught: true, commit: "ok", w: "ok", wWaited: false };

describe("the row lock of a committed transaction on a row it only read", () => {
  it("is gone after COMMIT when nothing moves (control)", async () => {
    expect(await run({ moves: false })).toEqual(EXPECTED);
  });
  it("is gone after COMMIT when the row's range moved before the participant heard the outcome (END_FWD)", async () => {
    expect(await run({ moves: true })).toEqual(EXPECTED);
  });
  it("is not installed when the participant heard the outcome while the pull's answer was in flight (EARLY)", async () => {
    expect(await run({ moves: true, holdPull: true })).toEqual(EXPECTED);
  });
  it("is gone when the old owner restarted between the move and the outcome (DURABLE)", async () => {
    expect(await run({ moves: true, restartParent: true })).toEqual(EXPECTED);
  });
  it("is gone after the anchor sent the outcome again, when the first forward of the end was lost (RETRY, decision 9 plan B)", async () => {
    const r = await run({ moves: true, dropForward: true });
    expect(r).toEqual({ ...EXPECTED, dropped: 2 });
  });

  describe("put back: with a rule taken out, the lock stays on the new owner and the writer waits", () => {
    it("finalizeEndNotForwarded (m23r_red_today): finalize does not forward the end", async () => {
      expect(await run({ moves: true, faults: { finalizeEndNotForwarded: true } })).toEqual({ ...EXPECTED, wWaited: true });
      expect(await run({ moves: false, faults: { finalizeEndNotForwarded: true } })).toEqual(EXPECTED);
    });
    it("noEarlyUnlock (m23r_red_no_early): the forwarded end arrives before the lock and is forgotten", async () => {
      expect(await run({ moves: true, holdPull: true, faults: { noEarlyUnlock: true } })).toEqual({ ...EXPECTED, wWaited: true });
    });
    it("carriedInMemory (m23r_red_memory_record): the restarted old owner does not know where it carried the lock", async () => {
      expect(await run({ moves: true, restartParent: true, faults: { carriedInMemory: true } })).toEqual({ ...EXPECTED, wWaited: true });
    });
    it("finalizeForwardUnchecked (m23r_red_best_effort): the lost forward is not sent again", async () => {
      expect(await run({ moves: true, dropForward: true, faults: { finalizeForwardUnchecked: true } })).toEqual({ ...EXPECTED, wWaited: true, dropped: 1 });
    });
  });
});
