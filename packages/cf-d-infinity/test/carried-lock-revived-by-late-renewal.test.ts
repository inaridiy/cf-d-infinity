// pull の応答が飛んでいる間に、運ぶ行ロックの lease が切れても、その後の取引の文の延長は、届いたロックを生き返らせない
// (docs/design-refresh-across-move.md の「不変条件 F の残り」の「刻みをまたぐ pull と、先に届いた延長」。2026-11-18 に直した。直すまでは
// test/open/ にあった)。
//
// 不変条件: F (行ロックは行と一緒に動き、置き場所に依らず同じに振る舞う)。モデル M23n の `locksSame` (m23n_slow_today の reviveTest) と、
// 直し方の m23n_slow_live (`m23nSlowSafe`)。持ち主: シャードの、行ロックを運ぶコード (src/shard/kernel.ts の「行ロックを運ぶ」の節:
// leaseStep、forwardsOf、noteRenewed、forwardArrived、installCarried)。
// 見つけたのは、広げた生成器 8 の slowLease の形である (test/lock-across-split.ts。2026-11-18 の ae8b584 で、seed 1 から 200 の slowLease
// の 17 の seed の全部)。
//
// 順序。取引 L が X をロックし (lease は 7.5 秒)、X の範囲の分割が始まり、親 s0 の pull の応答が止まる。応答を止めたまま lease が切れる。
// L の次の文が、切れた lease の次の版の延長を s0 へ送る。s0 は自分の写しを延ばせない (ロックは切れている) が、運んだ記録があるので、子 s1 へ
// 転送する。直す前は、s1 が、受け取り中の移動の転送なので、先に届いた延長として覚え、応答が届くと、期限の過ぎたロックを入れ、覚えた延長の
// 版が新しいので、その期限にした。分割しない置き場所では、同じ延長は、切れたロックを延ばさない (M25 の EXTEND_ONLY)。別の接続の W は、
// 分割した置き場所でだけ、L が終わるまで待たされた (規則 4)。直列化可能性は破れていなかった。
// 直し方 (M23n の m23n_slow_live): 親は、保存した記録 (__carried の until と lease_epoch) で、運んだロックが生きていたときの延長にだけ印を
// 付けて転送し (Forwarded.live)、子は、印のある延長だけを覚える。記録の lease は、生きている記録だけを延ばす (noteRenewed)。
// 印を、親のメモリの写しのロックで決めると、応答が飛んでいる間に親が再起動したとき、生きているロックの延長を落とす (m23n_slow_copy_gate)。
// 2 つ目の試験が、その順序を流す。記録の lease の延長は、転送の前に保存する (M23n は、記録の書き換えを転送と同じ 1 歩で保存されるものとした)。
// 保存の前の再起動で延長が失われると、次の延長に印が付かない。3 つ目の試験が、その順序を流す (確定していない書き込みを再起動で失う模擬)。
// スイッチは earlyRenewUngated (直す前の形) と forwardBeforeStored (保存を待たずに転送する) である。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { keyString } from "../src/keys";
import { regionsOf, SUBSLOTS, tokenOf } from "../src/routing";
import type { ShardKernel } from "../src/shard/kernel";
import { LOCK_LEASE_SLACK_MS, LOCK_TTL_MS, type ExecReq, type Faults } from "../src/types";
import { SimCluster } from "./sim";

const ROWS = 30;
const LEASE_MS = LOCK_TTL_MS + LOCK_LEASE_SLACK_MS;
const key = (id: number) => keyString([BigInt(id)]);
const token = (id: number) => tokenOf(key(id), key(id));
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message);

/**
 * L が X をロックし、1 秒に X の範囲の分割を始めて親 s0 の pull の応答を止め (splitX のとき)、止めたまま renewAt に L が Y を読み (延長)、
 * 応答を通す。restart なら、止めている間に s0 を再起動する。wAt に W が X を書き、その 1 秒後に L が ROLLBACK する。
 */
async function run(o: { splitX: boolean; renewAt: number; wAt: number; restart?: boolean; faults?: Faults }) {
  const c = new SimCluster({ shards: 1, faults: o.faults });
  const db = new Db(c);
  await db.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO a VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
  await c.settle();
  // X は token のいちばん大きい行、Y はいちばん小さい行で、X の slot の境目から後ろを動かしても、Y は動かない。
  const ids = Array.from({ length: ROWS }, (_v, i) => i + 1).sort((a, b) => token(a) - token(b));
  const X = ids.at(-1)!;
  const Y = ids[0]!;
  const cut = Math.floor(token(X) / SUBSLOTS) * SUBSLOTS;
  const range = { start: cut, end: regionsOf((await c.catalog()).routing, "s0").find((x) => token(X) >= x.start && token(X) < x.end)!.end };
  const L = new Db(c, { retries: 0 });
  await L.query("BEGIN IMMEDIATE");
  const t0 = c.runtime.now();
  await L.query("SELECT v FROM a WHERE id = ?", [X]);
  const txn = (c.net.log.find((m) => m.method === "exec" && (m.req as ExecReq).lock !== undefined)!.req as ExecReq).lock!.txn;
  const until = async (ms: number) => {
    const left = t0 + ms - c.runtime.now();
    if (left > 0) await c.sleep(left);
  };
  await until(1000);
  let read: string | undefined;
  if (o.splitX) {
    let release!: () => void;
    const held = new Promise<void>((r) => (release = r));
    let holding = true;
    let caught = false;
    c.net.reply = (m) => {
      if (!holding || m.method !== "pull" || m.to !== "s0") return undefined;
      caught = true;
      return held;
    };
    const splitting = split(c, "s0", "s1", { range });
    for (let k = 0; k < 400 && !caught; k++) await c.sleep(1);
    if (!caught) throw new Error("the pull's answer was never held");
    if (o.restart) c.restart("s0");
    await until(o.renewAt);
    read = await outcome(L.query("SELECT v FROM a WHERE id = ?", [Y]));
    holding = false;
    release();
    await splitting;
    c.net.reply = () => undefined;
  } else {
    await until(o.renewAt);
    read = await outcome(L.query("SELECT v FROM a WHERE id = ?", [Y]));
  }
  await until(o.wAt);
  const owner = o.splitX ? "s1" : "s0";
  const lockedAtOwner = (c.cores.get(owner) as unknown as { k: ShardKernel }).k.liveLock(`a\0${key(X)}`)?.txn === txn;
  const t1 = c.runtime.now();
  let doneAt = -1;
  const w = outcome(new Db(c).query("UPDATE a SET v = v * 10 WHERE id = ?", [X])).then((x) => {
    doneAt = c.runtime.now() - t1;
    return x;
  });
  await c.sleep(1000);
  const rollback = await outcome(L.query("ROLLBACK"));
  return { read, lockedAtOwner, rollback, w: await w, wWaited: doneAt >= 1000 };
}

/** lease の終わり (7.5 秒) の後に延長を出し、すぐに W を出す。 */
const LATE = { renewAt: LEASE_MS + 100, wAt: LEASE_MS + 200 };
/** 3 秒に延長を出し (lease は 10.5 秒まで)、最初の lease の終わりの後に W を出す。 */
const RENEWED = { renewAt: 3000, wAt: LEASE_MS + 100 };

describe("a carried row lock whose lease ended while the pull's answer was in flight", () => {
  it("is not revived by a renewal the transaction sent after its lease ended: another connection's write does not wait, as without a split", async () => {
    const unsplit = await run({ splitX: false, ...LATE });
    expect(unsplit).toEqual({ read: "ok", lockedAtOwner: false, rollback: "ok", w: "ok", wWaited: false });
    expect(await run({ splitX: true, ...LATE })).toEqual(unsplit);
  });

  it("is still renewed when the parent restarts while the answer is in flight: the parent's stored record says the lock was live (not m23n_slow_copy_gate)", async () => {
    // 再起動で消えるのは親のメモリの写しだけで、運ぶロックは応答の中にある。3 秒の延長は、親の保存した記録 (lease は 7.5 秒まで) で生きて
    // いたので、印を付けて転送され、子が覚えて、届いたロックに当てる。W は、分割しない (再起動もない) 置き場所と同じく、L の ROLLBACK まで待つ。
    const unsplit = await run({ splitX: false, ...RENEWED });
    expect(unsplit).toEqual({ read: "ok", lockedAtOwner: true, rollback: "ok", w: "ok", wWaited: true });
    expect(await run({ splitX: true, restart: true, ...RENEWED })).toEqual(unsplit);
  });
});

/**
 * 親の記録の lease の延長が、転送の前に保存されること。L が X をロックし、1 秒に分割を始めて s0 の pull の応答を止める。s0 は、ここから先の
 * 書き込みのうち確定 (sync) していないものを、再起動で失う。3 秒に L が Y を読み (lease は 10.5 秒まで。s0 は転送し、記録の lease を延ばす)、
 * s0 が再起動する。8 秒に L がもう一度 Y を読む (lease は 15.5 秒まで)。記録の延長が失われていれば、s0 の記録の lease は 7.5 秒で切れて
 * いて、この延長には印が付かず、子は覚えない。届いたロックは 10.5 秒で切れる。11 秒の W は、L の ROLLBACK (12 秒) まで待つ。
 */
async function renewedTwiceAcrossRestart(faults?: Faults) {
  const c = new SimCluster({ shards: 1, faults });
  const db = new Db(c);
  await db.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO a VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
  await c.settle();
  const ids = Array.from({ length: ROWS }, (_v, i) => i + 1).sort((a, b) => token(a) - token(b));
  const X = ids.at(-1)!;
  const Y = ids[0]!;
  const cut = Math.floor(token(X) / SUBSLOTS) * SUBSLOTS;
  const range = { start: cut, end: regionsOf((await c.catalog()).routing, "s0").find((x) => token(X) >= x.start && token(X) < x.end)!.end };
  const L = new Db(c, { retries: 0 });
  await L.query("BEGIN IMMEDIATE");
  const t0 = c.runtime.now();
  await L.query("SELECT v FROM a WHERE id = ?", [X]);
  const until = async (ms: number) => {
    const left = t0 + ms - c.runtime.now();
    if (left > 0) await c.sleep(left);
  };
  await until(1000);
  let release!: () => void;
  const held = new Promise<void>((r) => (release = r));
  let holding = true;
  let caught = false;
  c.net.reply = (m) => {
    if (!holding || m.method !== "pull" || m.to !== "s0") return undefined;
    caught = true;
    return held;
  };
  const splitting = split(c, "s0", "s1", { range });
  for (let k = 0; k < 400 && !caught; k++) await c.sleep(1);
  if (!caught) throw new Error("the pull's answer was never held");
  c.loseUnsynced("s0");
  await until(3000);
  const first = await outcome(L.query("SELECT v FROM a WHERE id = ?", [Y]));
  c.restart("s0");
  await until(8000);
  const second = await outcome(L.query("SELECT v FROM a WHERE id = ?", [Y]));
  holding = false;
  release();
  await splitting;
  c.net.reply = () => undefined;
  await until(11_000);
  let doneAt = -1;
  const w = outcome(new Db(c).query("UPDATE a SET v = v * 10 WHERE id = ?", [X])).then((x) => {
    doneAt = c.runtime.now() - t0;
    return x;
  });
  await until(12_000);
  const rollback = await outcome(L.query("ROLLBACK"));
  return { first, second, rollback, w: await w, wWaitedForRollback: doneAt >= 12_000 };
}

describe("the parent's record of a carried lock's lease", () => {
  it("is stored before the renewal that extended it is forwarded: a restart then keeps the next renewal remembered", async () => {
    expect(await renewedTwiceAcrossRestart()).toEqual({ first: "ok", second: "ok", rollback: "ok", w: "ok", wWaitedForRollback: true });
  });
});

describe("put back: the gate on remembered renewals (M23n)", () => {
  it("earlyRenewUngated (m23n_slow_today): the renewal sent after the lease ended revives the carried lock, and the writer waits with the split only", async () => {
    expect(await run({ splitX: true, ...LATE, faults: { earlyRenewUngated: true } })).toEqual({ read: "ok", lockedAtOwner: true, rollback: "ok", w: "ok", wWaited: true });
  });

  it("forwardBeforeStored: the renewal is forwarded before its record is stored, the restart loses the record's lease, and the next renewal is not remembered", async () => {
    expect(await renewedTwiceAcrossRestart({ forwardBeforeStored: true })).toEqual({ first: "ok", second: "ok", rollback: "ok", w: "ok", wWaitedForRollback: false });
  });
});
