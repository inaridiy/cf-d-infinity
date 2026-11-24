// 終わった取引の行ロックの判定 (test/lock-leaks.ts) が、直した 3 つの欠陥 (問題 69、75、76) の形を、欠陥のスイッチで戻した実行で見つけ、
// 直した実行と、移動のない実行では何も見つけず、付けても同じ seed の RPC の列を変えないことを確かめる。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { keyString } from "../src/keys";
import { ownerOf, regionsOf, SUBSLOTS, tokenOf } from "../src/routing";
import type { Faults } from "../src/types";
import { countLeaks, unmaskedLeaks, watchLockLeaks } from "./lock-leaks";
import { prng, SimCluster } from "./sim";

const ROWS = 60;
const key = (id: number) => keyString([BigInt(id)]);
const token = (id: number) => tokenOf(key(id), key(id));

/**
 * test/carried-lock-outlives-commit.test.ts の順序。取引 L は、s0 の行 X をロックして読み、s1 の行 Y を書いて確定する。s0 への
 * finalize が届く前に、X の範囲が s2 へ動く。end は、L の終わり方 (rollback は、同じ移動の後に ROLLBACK する)。
 */
async function run(o: { moves: boolean; end: "commit" | "rollback"; watch: boolean; faults?: Faults; dropForward?: boolean }) {
  // elle-sim や history と同じく、シャードの時計のずれを、時計を初めて読んだときに乱数から決め、同じ乱数で網の遅れも決める。判定が、まだ
  // 時計を読んでいないシャードの時計を読むと、乱数の列がずれて、RPC の列が変わる (2026-11-24 に、elle-sim の指紋の違いで見つけた)。
  const rnd = prng(7);
  const skew = new Map<string, number>();
  const c = new SimCluster({
    shards: 2,
    ...(o.faults ? { faults: o.faults } : {}),
    skewMs: (id) => {
      if (!skew.has(id)) skew.set(id, Math.floor(rnd() * 20));
      return skew.get(id)!;
    },
  });
  c.net.jitter = () => (rnd() < 0.5 ? 0 : rnd() * 3);
  const watch = o.watch ? watchLockLeaks(c) : undefined;
  const db = new Db(c);
  await db.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO a VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
  await c.settle();
  const { routing } = await c.catalog();
  const own = (id: number) => ownerOf(routing, key(id));
  const ids = Array.from({ length: ROWS }, (_v, i) => i + 1).sort((a, b) => token(a) - token(b));
  const X = ids.filter((id) => own(id) === "s0").at(-1)!;
  const [Z1, Z2, Y] = ids.filter((id) => own(id) === "s1") as [number, number, number];
  const cut = Math.floor(token(X) / SUBSLOTS) * SUBSLOTS;
  const range = { start: cut, end: regionsOf(routing, "s0").find((x) => token(X) >= x.start && token(X) < x.end)!.end };

  const L = new Db(c, { retries: 0 });
  await L.query("BEGIN IMMEDIATE");
  for (const id of [X, Z1, Z2]) await L.query("SELECT v FROM a WHERE id = ?", [id]);
  await L.query("UPDATE a SET v = v + 1 WHERE id = ?", [Y]);
  if (o.end === "rollback") {
    if (o.moves) await split(c, "s0", "s2", { range });
    await L.query("ROLLBACK");
  } else {
    let release!: () => void;
    const held = new Promise<void>((r) => (release = r));
    c.net.gate = (m) => (m.method === "finalize" && m.to === "s0" ? held : undefined);
    let dropped = 0;
    if (o.dropForward) c.net.drop = (m) => m.method === "unlock" && m.from === "s0" && m.to === "s2" && dropped++ === 0;
    await L.query("COMMIT");
    if (o.moves) await split(c, "s0", "s2", { range });
    release();
    await c.sleep(50);
    if (o.dropForward) for (let k = 0; k < 3; k++) await c.fireAlarms();
  }
  await c.sleep(50);
  await c.settle();
  return { report: watch?.finish(), fingerprint: c.fingerprint(), X: key(X) };
}

/**
 * 失敗した COMMIT の後の、遅れた abort (test/ended-transaction-relocked-after-restart.test.ts と
 * test/moved-intent-relocked-after-end.test.ts の順序)。取引 L は、s0 の行 X を書き、s1 の行 R を読み、s1 の行 Y を書く。別の接続が R を
 * 書くので、COMMIT は断られる。s0 への abort を止め、unlock の後に、s0 を再起動するか、X の範囲を s2 へ動かしてから、abort を通す。
 */
async function runFailed(then: "nothing" | "restart" | "move", faults?: Faults) {
  const c = new SimCluster({ shards: 2, ...(faults ? { faults } : {}) });
  const watch = watchLockLeaks(c);
  const db = new Db(c);
  await db.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO a VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
  await c.settle();
  const { routing } = await c.catalog();
  const own = (id: number) => ownerOf(routing, key(id));
  const ids = Array.from({ length: ROWS }, (_v, i) => i + 1).sort((a, b) => token(a) - token(b));
  const X = ids.filter((id) => own(id) === "s0").at(-1)!;
  const [R, R2, Y] = ids.filter((id) => own(id) === "s1") as [number, number, number];
  const cut = Math.floor(token(X) / SUBSLOTS) * SUBSLOTS;
  const range = { start: cut, end: regionsOf(routing, "s0").find((x) => token(X) >= x.start && token(X) < x.end)!.end };

  const L = new Db(c, { retries: 0 });
  await L.query("BEGIN");
  await L.query("UPDATE a SET v = v + 1 WHERE id = ?", [X]);
  for (const id of [R, R2]) await L.query("SELECT v FROM a WHERE id = ?", [id]);
  await L.query("UPDATE a SET v = v + 1 WHERE id = ?", [Y]);
  await new Db(c).query("UPDATE a SET v = v + 1000 WHERE id = ?", [R]);
  let release!: () => void;
  const held = new Promise<void>((r) => (release = r));
  c.net.gate = (m) => (m.method === "abort" && m.to === "s0" ? held : undefined);
  await L.query("COMMIT").catch(() => undefined);
  if (then === "restart") c.restart("s0");
  if (then === "move") await split(c, "s0", "s2", { range });
  release();
  await c.sleep(50);
  await c.settle();
  return { report: watch.finish(), X: key(X) };
}

describe("the check for row locks of ended transactions", () => {
  it("finds the carried lock that outlives COMMIT when finalize does not forward the end (problem 69), and nothing in the fixed code", async () => {
    const r = await run({ moves: true, end: "commit", watch: true, faults: { finalizeEndNotForwarded: true } });
    expect(countLeaks(r.report!)).toEqual({ "carried after commit": 1 });
    expect(r.report!.leaks[0]).toMatchObject({ shard: "s2", table: "a", pk: r.X, endedBy: "commit", carried: true, written: false });
    expect(unmaskedLeaks(r.report!)).toHaveLength(1);
    const fixed = await run({ moves: true, end: "commit", watch: true });
    expect(fixed.report!.leaks.map((l) => l.message)).toEqual([]);
    expect(fixed.report!.endedWithCarry).toBe(1);
  });
  it("finds nothing when nothing moves, and nothing after a ROLLBACK that follows the move (the unlock is forwarded)", async () => {
    for (const o of [{ moves: false, end: "commit" }, { moves: true, end: "rollback" }, { moves: false, end: "rollback" }] as const) {
      const r = await run({ ...o, watch: true });
      expect(r.report!.leaks.map((l) => l.message)).toEqual([]);
      expect(r.report!.ended).toBeGreaterThan(0);
    }
  });
  it("does not excuse a lost forward of a committed transaction's end: finalize is sent again (finalizeForwardUnchecked)", async () => {
    // 落とした転送は、unlock の形の要求である。2PC で確定した取引の終わりは finalize が運び、anchor が送り直すので、例外にしない。
    const fixed = await run({ moves: true, end: "commit", watch: true, dropForward: true });
    expect(fixed.report!.leaks.map((l) => l.message)).toEqual([]);
    const r = await run({ moves: true, end: "commit", watch: true, dropForward: true, faults: { finalizeForwardUnchecked: true } });
    expect(countLeaks(r.report!)).toEqual({ "carried after commit": 1 });
    expect(unmaskedLeaks(r.report!)).toHaveLength(1);
  });
  it("finds the lock a late abort gives back to an ended transaction, after a restart and after a move, when the end leaves the intent's lock owner (problems 75 and 76)", async () => {
    for (const then of ["nothing", "restart", "move"] as const) expect((await runFailed(then)).report.leaks.map((l) => l.message)).toEqual([]);
    expect((await runFailed("nothing", { endKeepsIntentOwner: true })).report.leaks.map((l) => l.message)).toEqual([]);
    const restarted = await runFailed("restart", { endKeepsIntentOwner: true });
    expect(countLeaks(restarted.report)).toEqual({ "relocked after restart": 1 });
    expect(restarted.report.leaks[0]).toMatchObject({ shard: "s0", pk: restarted.X, endedBy: "unlock", carried: false, written: true });
    const moved = await runFailed("move", { endKeepsIntentOwner: true });
    expect(countLeaks(moved.report)).toEqual({ "relocked after move": 1 });
    expect(moved.report.leaks[0]).toMatchObject({ shard: "s2", pk: moved.X, endedBy: "unlock", carried: false, written: true });
    expect(unmaskedLeaks(restarted.report)).toHaveLength(1);
    expect(unmaskedLeaks(moved.report)).toHaveLength(1);
  });
  it("does not change the run: the same RPCs with and without the check", async () => {
    for (const o of [{ moves: true, end: "commit" }, { moves: true, end: "rollback" }] as const) {
      expect((await run({ ...o, watch: true })).fingerprint).toBe((await run({ ...o, watch: false })).fingerprint);
    }
  });
});
