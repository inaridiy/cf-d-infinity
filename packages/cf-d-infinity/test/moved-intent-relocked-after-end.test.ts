// 問題 75 (2026-11-24 に直した。取引がシャードで終わる場所の一覧 (docs/design-refresh-across-move.md の「取引の終わりと、運んだロック」)
// から予想して、再現で確かめた): 失敗した COMMIT の後 (取引は終わり、Worker は unlock を送った)、取引が書いた行の範囲が、遅れた abort より
// 先に動くと、abort は、intent を運んだ先で、終わった取引に行のロックを与え直した。ロックは、lease の期限 (prepare から 5 秒から 7.5 秒)
// まで、別の接続の書き込みを待たせた。分割がなければ起きない (規則 4)。
// 終わった取引の行ロックの判定 (test/lock-leaks.ts) は、elle-sim の reference-full の seed 6、10、12 で、同じ形を見つけていた。
//
// 順序 (下の 1 つめ)。悲観の取引 L は、s0 の行 X を書き (ロックを取る)、s1 の行 R を読み、s1 の行 Y を書く。別の接続が R を書くので、L の
// COMMIT は anchor (s1) の確かめで断られる。s0 は、その前に prepare に答えていて、X の intent を持つ (intent は、行ロックの持ち主を保存
// している。prepare は、intent を置いた行のロックを放す。M24d の KEEP_LOCKS の形 2)。anchor の abort が s0 に届く前に、Worker の unlock が
// s0 に届く。unlock は、取引の終わりの入口 (kernel.ts の endTxn) を通り、L の intent から、行ロックの持ち主を消す (M23r の STRIP)。X の
// 範囲が s2 へ動く。pull は、持ち主のない intent を運ぶ。遅れて届いた abort は、s0 から、intent の行き先 s2 へ転送され、s2 は、intent を
// 消すが、ロックは与えない。直す前は、終わりの覚えが s0 のメモリにしかなく、s2 が与え直した。
//
// 規則は 2 つ要る (モデルは specs/m23r_lock_end.qnt の m23rw_core)。順序ごとに、欠陥のスイッチが赤に戻す。
//   endKeepsIntentOwner       m23rw_red_fwd_only    unlock が、intent が動く前に届く (上の順)。転送する先は、まだない
//   endNotForwardedToIntents  m23rw_red_strip_only  abort が先に届いて、運んだ先で与え直す (取引は、まだ終わっていない)。その後の unlock が、
//                                                   運んだ intent の記録の先へ転送されて、そのロックを放す (INTENT_FWD)
//   noEarlyUnlock             (STRIP の、先に届いた終わり) pull の応答が飛んでいる間に unlock が届き、運んだ先は、先に届いた終わりを覚えて、
//                                                   届いた intent から持ち主を消す。運んだ先が再起動しても、印は intent に残る
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { keyString } from "../src/keys";
import { ownerOf, regionsOf, SUBSLOTS, tokenOf } from "../src/routing";
import type { ShardKernel } from "../src/shard/kernel";
import type { Faults } from "../src/types";
import { SimCluster } from "./sim";

const ROWS = 40;
const key = (id: number) => keyString([BigInt(id)]);
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message.replace(/:.*/s, ""));

const token = (id: number) => tokenOf(key(id), key(id));
/**
 * order は、unlock、範囲の移動、abort の順である。
 *   "unlock, move, abort"        unlock が s0 に届いた後で範囲が動き、最後に abort が届く
 *   "move, abort, unlock"        範囲が動き、abort が s2 で与え直した後で、unlock が s0 に届く
 *   "pull, unlock, abort"        pull の応答が飛んでいる間に unlock が届き、応答が届いた後、s2 が再起動してから、abort が届く
 *   "move, move, abort, unlock"  範囲が s2 へ、さらに s3 へ動き (鎖)、abort が s3 で与え直した後で、unlock が s0 に届く。M23r の書いた行の
 *                                core は、移動が 1 回なので、鎖は、この再生だけが見る
 */
type Order = "none" | "unlock, move, abort" | "move, abort, unlock" | "pull, unlock, abort" | "move, move, abort, unlock";

async function run(order: Order, faults?: Faults) {
  const moves = order !== "none";
  const c = new SimCluster({ shards: 2, ...(faults ? { faults } : {}) });
  const db = new Db(c);
  await db.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO a VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
  await c.settle();
  const { routing } = await c.catalog();
  const ids = Array.from({ length: ROWS }, (_v, i) => i + 1);
  const X = ids.filter((id) => ownerOf(routing, key(id)) === "s0").sort((a, b) => token(a) - token(b)).at(-1)!;
  const cut = Math.floor(token(X) / SUBSLOTS) * SUBSLOTS;
  const range = { start: cut, end: regionsOf(routing, "s0").find((x) => token(X) >= x.start && token(X) < x.end)!.end };
  const [R, R2, Y] = ids.filter((id) => ownerOf(routing, key(id)) === "s1") as [number, number, number];

  const L = new Db(c, { retries: 0 });
  await L.query("BEGIN");
  await L.query("UPDATE a SET v = v + 1 WHERE id = ?", [X]);
  for (const id of [R, R2]) await L.query("SELECT v FROM a WHERE id = ?", [id]);
  await L.query("UPDATE a SET v = v + 1 WHERE id = ?", [Y]);
  // 別の接続が、L の読んだ行を書く。L の COMMIT は、確かめで断られる。
  await new Db(c).query("UPDATE a SET v = v + 1000 WHERE id = ?", [R]);

  // s0 への abort を止める (本番では、遅い RPC)。unlock を後にする順では、Worker から s0 への unlock も止める。
  let release!: () => void;
  const held = new Promise<void>((r) => (release = r));
  let unlock!: () => void;
  const heldUnlock = new Promise<void>((r) => (unlock = r));
  const unlockFirst = order === "none" || order === "unlock, move, abort";
  let caught = false;
  let unlockCaught = false;
  c.net.gate = (m) => {
    if (m.method === "unlock" && m.from === "client" && m.to === "s0" && !unlockFirst) {
      unlockCaught = true;
      return heldUnlock;
    }
    if (m.method !== "abort" || m.to !== "s0") return undefined;
    caught = true;
    return held;
  };
  // X の生きているロックを持つシャード。
  const holders = () => [...c.cores.keys()].filter((id) => (c.cores.get(id) as unknown as { k: ShardKernel }).k.liveLock(`a\0${key(X)}`) !== undefined);
  const committing = outcome(L.query("COMMIT"));
  let regranted: string[] | undefined;
  if (unlockFirst) {
    await committing;
    if (moves) await split(c, "s0", "s2", { range });
    release();
  } else {
    for (let k = 0; k < 400 && !unlockCaught; k++) await c.sleep(1);
    if (!unlockCaught) throw new Error("the unlock was never held");
    if (order === "move, abort, unlock" || order === "move, move, abort, unlock") {
      await split(c, "s0", "s2", { range });
      if (order === "move, move, abort, unlock") await split(c, "s2", "s3", { range });
      release();
      await c.sleep(50);
      // 取引は、まだ終わっていない (unlock は届いていない)。中止された試みの abort は、運んだ先で、X のロックを与え直している (KEEP_LOCKS)。
      regranted = holders();
      unlock();
    } else {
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
      unlock();
      await committing;
      await c.sleep(20);
      holding = false;
      pass();
      await splitting;
      c.restart("s2");
      release();
    }
  }
  const commit = await committing;
  await c.sleep(50);
  // 取引は終わっているので、X のロックは、どこにもないはず。
  const left = holders();

  const t0 = c.runtime.now();
  const w = await outcome(new Db(c).query("UPDATE a SET v = v * 10 WHERE id = ?", [X]));
  return { caught, commit, holders: left, w, wWaited: c.runtime.now() - t0 > 500, ...(regranted ? { regranted } : {}) };
}

const EXPECTED = { caught: true, commit: "conflict", holders: [], w: "ok", wWaited: false };

describe("the row lock of a transaction whose COMMIT failed, on a row it wrote", () => {
  it("is not given back by a late abort when nothing moves (control)", async () => {
    expect(await run("none")).toEqual(EXPECTED);
  });
  it("is not given back by a late abort when the row's range moved before the abort arrived (STRIP)", async () => {
    expect(await run("unlock, move, abort")).toEqual(EXPECTED);
  });
  it("is released by the unlock when the abort gave it back on the new owner first (INTENT_FWD)", async () => {
    expect(await run("move, abort, unlock")).toEqual({ ...EXPECTED, regranted: ["s2"] });
  });
  it("is released by the unlock through a chain of two moves (INTENT_FWD at every hop)", async () => {
    expect(await run("move, move, abort, unlock")).toEqual({ ...EXPECTED, regranted: ["s3"] });
    expect(await run("move, move, abort, unlock", { endNotForwardedToIntents: true })).toEqual({ ...EXPECTED, regranted: ["s3"], holders: ["s3"], wWaited: true });
  });
  it("is not given back when the unlock arrived while the pull's answer was in flight, even after the new owner restarted (STRIP on arrival)", async () => {
    expect(await run("pull, unlock, abort")).toEqual(EXPECTED);
  });

  describe("put back: with a rule taken out, the ended transaction's lock is left on the new owner", () => {
    const LEFT = { ...EXPECTED, holders: ["s2"], wWaited: true };
    it("endKeepsIntentOwner (m23rw_red_fwd_only, the code until 2026-11-24): the intent moves with its lock owner", async () => {
      expect(await run("unlock, move, abort", { endKeepsIntentOwner: true })).toEqual(LEFT);
      expect(await run("none", { endKeepsIntentOwner: true })).toEqual(EXPECTED);
    });
    it("endNotForwardedToIntents (m23rw_red_strip_only): nothing releases the lock the abort gave back on the new owner", async () => {
      expect(await run("move, abort, unlock", { endNotForwardedToIntents: true })).toEqual({ ...LEFT, regranted: ["s2"] });
    });
    it("endKeepsIntentOwner and endNotForwardedToIntents together (m23rw_red_today, the code until 2026-11-24): both orders leave the lock", async () => {
      const both = { endKeepsIntentOwner: true, endNotForwardedToIntents: true };
      expect(await run("unlock, move, abort", both)).toEqual(LEFT);
      expect(await run("move, abort, unlock", both)).toEqual({ ...LEFT, regranted: ["s2"] });
    });
    it("noEarlyUnlock: the new owner forgets the end that arrived before the intent, and stores the intent with its lock owner", async () => {
      expect(await run("pull, unlock, abort", { noEarlyUnlock: true })).toEqual(LEFT);
    });
  });
});
