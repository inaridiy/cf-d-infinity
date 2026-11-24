// 終わった取引の行ロックの判定 (test/lock-leaks.ts) が、未解決の問題 69 の形を見つけ、移動のない実行では何も見つけず、付けても
// 同じ seed の RPC の列を変えないことを確かめる。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { keyString } from "../src/keys";
import { ownerOf, regionsOf, SUBSLOTS, tokenOf } from "../src/routing";
import { countLeaks, KNOWN_CARRIED_AFTER_COMMIT, unmaskedLeaks, watchLockLeaks } from "./lock-leaks";
import { prng, SimCluster } from "./sim";

const ROWS = 60;
const key = (id: number) => keyString([BigInt(id)]);
const token = (id: number) => tokenOf(key(id), key(id));

/**
 * test/open/carried-lock-outlives-commit.test.ts の順序。取引 L は、s0 の行 X をロックして読み、s1 の行 Y を書いて確定する。s0 への
 * finalize が届く前に、X の範囲が s2 へ動く。end は、L の終わり方 (rollback は、同じ移動の後に ROLLBACK する)。
 */
async function run(o: { moves: boolean; end: "commit" | "rollback"; watch: boolean }) {
  // elle-sim や history と同じく、シャードの時計のずれを、時計を初めて読んだときに乱数から決め、同じ乱数で網の遅れも決める。判定が、まだ
  // 時計を読んでいないシャードの時計を読むと、乱数の列がずれて、RPC の列が変わる (2026-11-24 に、elle-sim の指紋の違いで見つけた)。
  const rnd = prng(7);
  const skew = new Map<string, number>();
  const c = new SimCluster({
    shards: 2,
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
    await L.query("COMMIT");
    if (o.moves) await split(c, "s0", "s2", { range });
    release();
  }
  await c.sleep(50);
  await c.settle();
  return { report: watch?.finish(), fingerprint: c.fingerprint(), X: key(X) };
}

/**
 * 失敗した COMMIT の後の、遅れた abort (test/open/ended-transaction-relocked-after-restart.test.ts と
 * test/open/moved-intent-relocked-after-end.test.ts の順序)。取引 L は、s0 の行 X を書き、s1 の行 R を読み、s1 の行 Y を書く。別の接続が R を
 * 書くので、COMMIT は断られる。s0 への abort を止め、unlock の後に、s0 を再起動するか、X の範囲を s2 へ動かしてから、abort を通す。
 */
async function runFailed(then: "nothing" | "restart" | "move") {
  const c = new SimCluster({ shards: 2 });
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
  it("finds the carried lock that outlives COMMIT, and classes it as problem 69", async () => {
    const r = await run({ moves: true, end: "commit", watch: true });
    expect(countLeaks(r.report!)).toEqual({ [KNOWN_CARRIED_AFTER_COMMIT]: 1 });
    expect(r.report!.leaks[0]).toMatchObject({ shard: "s2", table: "a", pk: r.X, endedBy: "commit", carried: true, written: false });
  });
  it("finds nothing when nothing moves, and nothing after a ROLLBACK that follows the move (the unlock is forwarded)", async () => {
    for (const o of [{ moves: false, end: "commit" }, { moves: true, end: "rollback" }, { moves: false, end: "rollback" }] as const) {
      const r = await run({ ...o, watch: true });
      expect(r.report!.leaks.map((l) => l.message)).toEqual([]);
      expect(r.report!.ended).toBeGreaterThan(0);
    }
  });
  it("finds the lock a late abort gives back to an ended transaction, after a restart and after a move, and does not class it as problem 69", async () => {
    expect((await runFailed("nothing")).report.leaks.map((l) => l.message)).toEqual([]);
    const restarted = await runFailed("restart");
    expect(countLeaks(restarted.report)).toEqual({ "relocked after restart": 1 });
    expect(restarted.report.leaks[0]).toMatchObject({ shard: "s0", pk: restarted.X, endedBy: "unlock", carried: false, written: true });
    const moved = await runFailed("move");
    expect(countLeaks(moved.report)).toEqual({ "relocked after move": 1 });
    expect(moved.report.leaks[0]).toMatchObject({ shard: "s2", pk: moved.X, endedBy: "unlock", carried: false, written: true });
    // 番号のある未解決 (問題 75、76) なので、既定では伏せて数える。OPEN=1 では伏せない。
    const open = process.env.OPEN ? 1 : 0;
    expect(unmaskedLeaks(restarted.report)).toHaveLength(open);
    expect(unmaskedLeaks(moved.report)).toHaveLength(open);
  });
  it("does not change the run: the same RPCs with and without the check", async () => {
    for (const o of [{ moves: true, end: "commit" }, { moves: true, end: "rollback" }] as const) {
      expect((await run({ ...o, watch: true })).fingerprint).toBe((await run({ ...o, watch: false })).fingerprint);
    }
  });
});
