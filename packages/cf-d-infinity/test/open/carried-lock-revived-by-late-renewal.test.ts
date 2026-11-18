// 未解決 (計画書の未解決の問題 37 の続き。docs/design-refresh-across-move.md の「不変条件 F の残り」の「刻みをまたぐ pull と、先に
// 届いた延長」): pull の応答が飛んでいる間に、運ぶ行ロックの lease が切れ、その後の取引の文の延長が、届いたロックを生き返らせる。
//
// 不変条件: F (行ロックは行と一緒に動き、置き場所に依らず同じに振る舞う)。モデル M23n の `locksSame` (m23n_slow_today の reviveTest)。
// 持ち主: シャードの、行ロックを運ぶコード (src/shard/kernel.ts の「行ロックを運ぶ」の節: leaseStep、forwardArrived、noteRenewed、
// installCarried)。
//
// 順序。取引 L が X をロックし (lease は 7.5 秒)、X の範囲の分割が始まり、親 s0 の pull の応答が止まる。応答を止めたまま lease が切れる。
// L の次の文が、切れた lease の次の版の延長を s0 へ送る。s0 は自分の写しを延ばせない (ロックは切れている) が、運んだ記録があるので、子 s1 へ
// 転送する。s1 は、受け取り中の移動の転送なので、先に届いた延長として覚える。応答が届くと、s1 は、期限の過ぎたロックを入れ、覚えた延長の
// 版が新しいので、その期限にする。分割しない置き場所では、同じ延長は、切れたロックを延ばさない (M25 の EXTEND_ONLY)。別の接続の W は、
// 分割した置き場所でだけ、L が終わるまで待たされる (規則 4)。直列化可能性は破れない。
// 決めた直し方 (M23n の m23n_slow_live): 親は、保存した記録 (__carried の until と lease_epoch) で、運んだロックが生きていたときの延長に
// だけ印を付けて転送し、子は、印のある延長だけを覚える。記録の lease は、生きている記録だけを延ばす (noteRenewed)。
import { describe, expect, it } from "vitest";
import { split } from "../../src/autoscaler";
import { Db } from "../../src/client/db";
import { keyString } from "../../src/keys";
import { regionsOf, SUBSLOTS, tokenOf } from "../../src/routing";
import type { ShardKernel } from "../../src/shard/kernel";
import { LOCK_LEASE_SLACK_MS, LOCK_TTL_MS, type ExecReq } from "../../src/types";
import { SimCluster } from "../sim";

const ROWS = 30;
const LEASE_MS = LOCK_TTL_MS + LOCK_LEASE_SLACK_MS;
const key = (id: number) => keyString([BigInt(id)]);
const token = (id: number) => tokenOf(key(id), key(id));
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message);

/** L が X をロックし、X の範囲の分割の pull の応答を止めたまま、L の lease の終わりの後に、L が Y を読む。split なら分割する。 */
async function run(splitX: boolean) {
  const c = new SimCluster({ shards: 1 });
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
  if (splitX) {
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
    // 応答を止めたまま、L の lease (7.5 秒) の終わりを過ぎる。L の次の文は、切れた lease の次の版の延長を送る。
    await until(LEASE_MS + 100);
    read = await outcome(L.query("SELECT v FROM a WHERE id = ?", [Y]));
    holding = false;
    release();
    await splitting;
    c.net.reply = () => undefined;
  } else {
    await until(LEASE_MS + 100);
    read = await outcome(L.query("SELECT v FROM a WHERE id = ?", [Y]));
  }
  const owner = splitX ? "s1" : "s0";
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

describe("a carried row lock whose lease ended while the pull's answer was in flight", () => {
  it("is not revived by a renewal the transaction sent after its lease ended: another connection's write does not wait, as without a split", async () => {
    const unsplit = await run(false);
    expect(unsplit).toEqual({ read: "ok", lockedAtOwner: false, rollback: "ok", w: "ok", wWaited: false });
    expect(await run(true)).toEqual(unsplit);
  });
});
