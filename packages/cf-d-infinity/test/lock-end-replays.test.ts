// 取引の終わり (docs/design-refresh-across-move.md の「取引の終わりと、運んだロック」、不変条件 F の終わりの側、モデル
// specs/m23r_lock_end.qnt)。取引がシャードで終わる入口は 1 つ (kernel.ts の endTxn) で、unlock、確定の適用、1 シャードの確定が通る。
//
// 規則ごとの再生は、直した 3 つの問題の再現にある。
//   test/carried-lock-outlives-commit.test.ts              END_FWD、EARLY、DURABLE、RETRY (問題 69。M23r の読んだだけの行の core)
//   test/moved-intent-relocked-after-end.test.ts           STRIP、INTENT_FWD (問題 75。取引が書いた行の core)
//   test/ended-transaction-relocked-after-restart.test.ts  STRIP (問題 76)
// ここには、その 3 つの場面に入らない順を置く。
//   1. ABORT。中止は、終わりの入口を通らない。断られた試みの後も、やり直す取引は、ロックを取って読んだ行のロックを持ち続ける
//      (m23r_red_abort_ends。欠陥のスイッチ abortEndsTxn)。
//   2. 終わりより後に届いた prepare。終わりのときに intent がないので、STRIP は何も消さない。終わりを覚えているシャード (メモリの ended)
//      は、その prepare の intent に、行ロックの持ち主を書かない (欠陥のスイッチ regrantAfterEnd)。モデルの外の手である (M23r の prepare は、
//      取引の手で、遅れない)。
//   3. 1 シャードの確定も、入口を通る。確定したシャードが、取引の読んだ範囲に入らないロック (書き込み禁止で断られた文に与えたもの) を
//      運んでいれば、その先へ終わりを転送する (欠陥のスイッチ finalizeEndNotForwarded)。
//   4. 終わりの転送は、回らない。2 つの範囲に書いた取引の、範囲ごとの移動の記録が輪になる置き場所 (未解決の問題 79 の置き場所。そこでは、
//      finalize と abort の転送が回り続ける) でも、unlock の転送は、移動の数で止まる (届いた転送の移動より後の移動の記録にだけ進む)。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { keyString } from "../src/keys";
import { ownerOf, regionsOf, SUBSLOTS, tokenOf, type Interval } from "../src/routing";
import type { ShardKernel } from "../src/shard/kernel";
import type { ExecReq, Faults } from "../src/types";
import { tenantOn } from "./ddl-harness";
import { SimCluster } from "./sim";

const ROWS = 40;
const key = (id: number) => keyString([BigInt(id)]);
const token = (id: number) => tokenOf(key(id), key(id));
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message.replace(/:.*/s, ""));
const kernel = (c: SimCluster, id: string) => (c.cores.get(id) as unknown as { k: ShardKernel }).k;
/** シャード id の、生きている行ロックの数。 */
const liveLocks = (c: SimCluster, id: string) => [...(kernel(c, id) as unknown as { locks: Map<string, unknown> }).locks.keys()].filter((k) => kernel(c, id).liveLock(k)).length;

async function table(c: SimCluster) {
  const db = new Db(c);
  await db.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO a VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
  await c.settle();
  const { routing } = await c.catalog();
  return { routing, ids: Array.from({ length: ROWS }, (_v, i) => i + 1) };
}

/**
 * 1. ABORT (m23r_red_abort_ends。M23r の witnessRetryKeeps)。取引 L (BEGIN IMMEDIATE) は、s0 の行 X と X2 をロックして読み、s1 の行 Y を
 * 書く。X2 の範囲が s2 へ動く。別の接続の W が X を書こうとして、L のロックを待つ。L の COMMIT の最初の試みは、s0 が X2 を受け持って
 * いないので、範囲の移動で断られ、中止される (やり直せる中止)。Worker は範囲表を取り直してやり直す。やり直しの COMMIT を少し止めて、
 * 中止の abort が先に届くようにする。緑では、abort は L のロックを放さず、W は、分割しない置き場所と同じに、L の COMMIT まで待つ。
 */
async function abortedAttempt(moved: boolean, faults?: Faults) {
  const c = new SimCluster({ shards: 2, ...(faults ? { faults } : {}) });
  const { routing, ids } = await table(c);
  const r = regionsOf(routing, "s0")[0]!;
  const cut = Math.floor((r.start + r.end) / 2 / SUBSLOTS) * SUBSLOTS;
  const X = ids.find((id) => ownerOf(routing, key(id)) === "s0" && token(id) < cut)!;
  const X2 = ids.find((id) => ownerOf(routing, key(id)) === "s0" && token(id) >= cut)!;
  const Y = ids.find((id) => ownerOf(routing, key(id)) === "s1")!;
  const L = new Db(c, { retries: 0 });
  await L.query("BEGIN IMMEDIATE");
  for (const id of [X, X2]) await L.query("SELECT v FROM a WHERE id = ?", [id]);
  await L.query("UPDATE a SET v = v + 1 WHERE id = ?", [Y]);
  if (moved) await split(c, "s0", "s2", { range: { start: cut, end: r.end } });
  let committed = false;
  let wWaitedForCommit = false;
  const w = outcome(new Db(c).query("UPDATE a SET v = v * 10 WHERE id = ?", [X])).then((x) => {
    wWaitedForCommit = committed;
    return x;
  });
  await c.sleep(500);
  let commits = 0;
  c.net.gate = (m) => (m.from === "client" && m.method === "commit" && ++commits > 1 ? c.sleep(200) : undefined);
  const commit = await outcome(L.query("COMMIT"));
  committed = true;
  return { commit, w: await w, wWaitedForCommit, attempts: commits };
}

/**
 * 2. 終わりより後に届いた prepare。取引 L (BEGIN) は、s1 の行 X を書き、s0 の行 R と R2 を読み、s0 の行 Y を書く (anchor は s0)。anchor から
 * s1 への prepare を止め、anchor を再起動する。Worker の COMMIT は答えのないまま失敗し、決着を尋ねる。記録がないので、中止である。Worker は
 * unlock を送る (取引は終わった)。その後で、止めていた prepare が s1 に届き、intent を置く。別の接続の W が X を書く。W は、intent の決着を
 * anchor に尋ね (中止)、intent を消す。緑では、s1 は、終わった取引の intent に行ロックの持ち主を書いていないので、ロックは与え直されず、
 * W は待たない。
 */
async function latePrepare(faults?: Faults) {
  const c = new SimCluster({ shards: 2, ...(faults ? { faults } : {}) });
  const { routing, ids } = await table(c);
  const X = ids.find((id) => ownerOf(routing, key(id)) === "s1")!;
  const [R, R2, Y] = ids.filter((id) => ownerOf(routing, key(id)) === "s0") as [number, number, number];
  const L = new Db(c, { retries: 0 });
  await L.query("BEGIN");
  await L.query("UPDATE a SET v = v + 1 WHERE id = ?", [X]);
  for (const id of [R, R2]) await L.query("SELECT v FROM a WHERE id = ?", [id]);
  await L.query("UPDATE a SET v = v + 1 WHERE id = ?", [Y]);
  let release!: () => void;
  const held = new Promise<void>((r) => (release = r));
  let caught = false;
  c.net.gate = (m) => {
    if (m.method !== "prepare" || m.to !== "s1") return undefined;
    caught = true;
    return held;
  };
  const committing = outcome(L.query("COMMIT"));
  for (let k = 0; k < 400 && !caught; k++) await c.sleep(1);
  if (!caught) throw new Error("the prepare was never held");
  c.restart("s0");
  const commit = await committing;
  const lockedAfterEnd = liveLocks(c, "s1");
  release();
  await c.sleep(50);
  const intents = (c.backends.get("s1")!.exec(`SELECT lock FROM __intents`) as { lock: string | null }[]).map((i) => (i.lock === null ? "no owner" : "owner"));
  const t0 = c.runtime.now();
  const w = await outcome(new Db(c).query("UPDATE a SET v = v * 10 WHERE id = ?", [X]));
  return { commit, lockedAfterEnd, intents, w, wWaited: c.runtime.now() - t0 > 500 };
}

/**
 * 3. 1 シャードの確定が、運んだロックへ終わりを伝える (入口の守りだけの再生)。
 * 取引 L は、s1 の行 B を書く (表 x の行ロックを持つ)。別の接続が x に列を足す。s1 は L のロックを待ち、s0 は prepare を適用する (書き込み
 * 禁止)。L が s0 の行 A を書こうとして、禁止に当たる。s0 は、断るときに、A のロックを L に与える (M24 の HOLD)。Worker は DDL を取り消させて
 * やり直すが、Meta に届かないので (4 回)、文は失敗する。A のロックは、L の読んだ範囲に入らない。A の範囲が s2 へ動き、pull がロックを運ぶ。
 * ここで、s0 に、L の ID の 1 シャードの確定を、手で送る (書き込みも読んだ範囲もない)。Worker が、この形の確定を s0 へ送るのは、L の
 * ほかの範囲が全部 s0 へ動いた後だけで、決まった順に並べにくいので、入口だけを確かめる。s0 は、A のロックを運んだ記録の先 (s2) へ、
 * 終わりを転送する。
 */
async function localCommit(moved: boolean, faults?: Faults) {
  const c = new SimCluster({ shards: 2, ...(faults ? { faults } : {}) });
  await new Db(c).ddl("CREATE TABLE x(tenant_id INTEGER NOT NULL, id INTEGER NOT NULL, v INTEGER, PRIMARY KEY (tenant_id, id))");
  const A = await tenantOn(c, "s0");
  const B = await tenantOn(c, "s1");
  for (const t of [A, B]) await new Db(c).query("INSERT INTO x VALUES (?, 1, 1)", [t]);
  await c.settle();
  const { routing } = await c.catalog();
  const sk = keyString([BigInt(A)]);
  const abort = c.abort.bind(c);
  let metaDown = false;
  let fence = -1;
  c.abort = async (epoch: number, reason: string, wound?: boolean) => {
    fence = epoch;
    if (metaDown) throw new Error("meta unreachable");
    return abort(epoch, reason, wound);
  };
  const L = new Db(c, { retries: 0 });
  await L.query("BEGIN");
  await L.query("UPDATE x SET v = v + 1 WHERE tenant_id = ? AND id = 1", [B]);
  const ddl = outcome(new Db(c).ddl("ALTER TABLE x ADD COLUMN y INTEGER"));
  await c.sleep(1000);
  metaDown = true;
  const stmt = await outcome(L.query("UPDATE x SET v = v + 1 WHERE tenant_id = ? AND id = 1", [A]));
  metaDown = false;
  // 範囲の移動は、表定義の変更の間は始まらない。DDL を失敗させる (取り消しではないので、進める側はやり直さない)。A のロックは残る。
  await abort(fence, "the test ends the schema change", false);
  const ddlOut = await ddl;
  const refused = c.net.log.filter((m) => m.from === "client" && m.to === "s0" && m.method === "exec").at(-1)!.req as ExecReq;
  const heldOnS0 = liveLocks(c, "s0");
  if (moved) {
    const at = tokenOf(sk, sk);
    const region = regionsOf(routing, "s0").find((r) => at >= r.start && at < r.end)!;
    await split(c, "s0", "s2", { range: { start: Math.floor(at / SUBSLOTS) * SUBSLOTS, end: region.end } });
  }
  const carriedTo = moved ? liveLocks(c, "s2") : 0;
  const local = await c.shard("s0").commitLocal({ txn: `${refused.lock!.txn}#by-hand#0`, T: refused.T ?? 0, writes: [], spans: [], deps: [], epoch: (await c.catalog()).epoch });
  const left = liveLocks(c, "s0") + (moved ? liveLocks(c, "s2") : 0);
  const rollback = await outcome(L.query("ROLLBACK"));
  return { stmt, heldOnS0, carriedTo, local: local.ok, left, rollback, ddl: ddlOut };
}

/**
 * 4. 輪になる置き場所 (test/open/forwarded-phase2-cycles.test.ts と同じ移動)。悲観の取引 L が、s0 の z と s1 の y を書き、s2 の w を読む。別の
 * 接続が w を書くので、COMMIT は anchor (s2) の確かめで断られる。anchor からの abort と、Worker の unlock を止めて、範囲を 3 回動かす
 * (z: s0 → s3、y: s1 → s0、z: s3 → s1)。s0 の記録は z → s3、s3 の記録は z → s1、s1 の記録は y → s0 で、輪になる。
 * first は、先に通すもの。unlock を先に通すと、unlock は、動いた intent から行ロックの持ち主を消して回る。abort を先に通すと、abort は、
 * 動いた先で与え直し (取引は、まだ終わっていない)、後の unlock が、そのロックを放す。abort の転送は、問題 79 のために回り続けるので、
 * 上限 (CAP) で落とす。数えるのは、シャードからシャードへの unlock (終わりの転送) である。
 */
async function cycle(first: "unlock" | "abort", faults?: Faults) {
  const CAP = 30;
  const c = new SimCluster({ shards: 3, ...(faults ? { faults } : {}) });
  await new Db(c).ddl("CREATE TABLE items(id INTEGER PRIMARY KEY, n INTEGER NOT NULL)");
  const { routing } = await c.catalog();
  const [r0] = regionsOf(routing, "s0");
  const [r1] = regionsOf(routing, "s1");
  const on = (shard: string) => {
    for (let i = 1; ; i++) if (ownerOf(routing, keyString([BigInt(i)])) === shard) return i;
  };
  const [z, y, w] = [on("s0"), on("s1"), on("s2")];
  await new Db(c).query("INSERT INTO items VALUES (?, 1), (?, 1), (?, 1)", [z, y, w]);
  await c.settle();
  let passAborts!: () => void;
  const aborts = new Promise<void>((r) => (passAborts = r));
  let passUnlocks!: () => void;
  const unlocks = new Promise<void>((r) => (passUnlocks = r));
  let unlockHeld = false;
  let abortForwards = 0;
  let endForwards = 0;
  c.net.gate = (m) => {
    if (m.method === "abort" && (m.req as { pieces?: unknown }).pieces === undefined) return aborts;
    if (m.method === "unlock" && m.from === "client") {
      unlockHeld = true;
      return unlocks;
    }
    if (m.method === "unlock") endForwards++;
    return undefined;
  };
  c.net.drop = (m) => m.method === "abort" && (m.req as { pieces?: unknown }).pieces !== undefined && ++abortForwards > CAP;

  const L = new Db(c, { retries: 0 });
  await L.query("BEGIN");
  await L.query("SELECT n FROM items WHERE id = ?", [w]);
  await L.query("UPDATE items SET n = 5 WHERE id = ?", [z]);
  await L.query("UPDATE items SET n = 5 WHERE id = ?", [y]);
  await new Db(c).query("UPDATE items SET n = 7 WHERE id = ?", [w]);
  const committing = outcome(L.query("COMMIT"));
  for (let k = 0; k < 400 && !unlockHeld; k++) await c.sleep(1);
  if (!unlockHeld) throw new Error("the unlock was never held");
  const move = async (from: string, to: string, range: Interval) => {
    await split(c, from, to, { range });
    for (let i = 0; i < 400 && (await c.moves()).length > 0; i++) await c.sleep(50);
  };
  await move("s0", "s3", r0!);
  await move("s1", "s0", r1!);
  await move("s3", "s1", r0!);
  const locks = () => [...c.cores.keys()].reduce((n, id) => n + liveLocks(c, id), 0);
  let regranted = 0;
  if (first === "unlock") {
    passUnlocks();
    await committing;
    await c.sleep(100);
    passAborts();
  } else {
    passAborts();
    await c.sleep(500);
    regranted = locks();
    passUnlocks();
  }
  const commit = await committing;
  await c.sleep(500);
  const left = locks();
  const t0 = c.runtime.now();
  const ws = [await outcome(new Db(c).query("UPDATE items SET n = n + 10 WHERE id = ?", [z])), await outcome(new Db(c).query("UPDATE items SET n = n + 10 WHERE id = ?", [y]))];
  return { commit, regranted, left, endForwards, ws, wWaited: c.runtime.now() - t0 > 500, abortsStopped: abortForwards <= CAP };
}

describe("the end of a transaction on a shard (M23r)", () => {
  describe("an aborted attempt is not an end (ABORT)", () => {
    const KEPT = { commit: "ok", w: "ok", wWaitedForCommit: true };
    it("keeps the lock on the row the transaction only read, so the writer waits for the retried COMMIT, as without the split", async () => {
      expect(await abortedAttempt(false)).toEqual({ ...KEPT, attempts: 1 });
      expect(await abortedAttempt(true)).toEqual({ ...KEPT, attempts: 2 });
    });
    it("put back with abortEndsTxn (m23r_red_abort_ends): the abort releases the lock, the writer writes, and the retried COMMIT conflicts", async () => {
      expect(await abortedAttempt(true, { abortEndsTxn: true })).toEqual({ commit: "conflict", w: "ok", wWaitedForCommit: false, attempts: 2 });
    });
  });

  describe("a prepare that arrives after the end", () => {
    const ENDED = { commit: "conflict", lockedAfterEnd: 0, intents: ["no owner"], w: "ok", wWaited: false };
    it("places an intent without a lock owner, so its abort gives no lock to the ended transaction", async () => {
      expect(await latePrepare()).toEqual(ENDED);
    });
    it("put back with regrantAfterEnd: the intent names the ended transaction, its abort gives the lock back, and the writer waits", async () => {
      expect(await latePrepare({ regrantAfterEnd: true })).toEqual({ ...ENDED, intents: ["owner"], wWaited: true });
    });
  });

  describe("a single-shard COMMIT is an end too", () => {
    const DONE = { stmt: "conflict", heldOnS0: 1, local: true, left: 0, rollback: "ok", ddl: "the test ends the schema change" };
    it("releases the lock a refused statement was given at a table's write lock (control: nothing moves)", async () => {
      expect(await localCommit(false)).toEqual({ ...DONE, carriedTo: 0 });
    });
    it("forwards the end to where a move carried that lock (guard only)", async () => {
      expect(await localCommit(true)).toEqual({ ...DONE, carriedTo: 1 });
    });
    it("put back with finalizeEndNotForwarded: the carried lock outlives the single-shard COMMIT", async () => {
      expect(await localCommit(true, { finalizeEndNotForwarded: true })).toEqual({ ...DONE, carriedTo: 1, left: 1 });
    });
  });

  describe("the forward of an end does not go round where the forwards of finalize and abort do (the placement of open problem 79)", () => {
    // 終わりの転送は 3 つで済む: s0 → s3 → s1 (z の移動 2 つ) と、s1 → s0 (y の移動)。
    const ENDED = { commit: "conflict", left: 0, endForwards: 3, ws: ["ok", "ok"], wWaited: false };
    it("stops after one forward per move when the unlock arrives first, and strips the moved intents", async () => {
      expect(await cycle("unlock")).toMatchObject({ ...ENDED, regranted: 0 });
    });
    it("stops after one forward per move when the aborts arrived first, and releases the locks they gave back on the new owners", async () => {
      const r = await cycle("abort");
      expect(r).toMatchObject({ ...ENDED, regranted: 2 });
      // abort の転送のほうは、回り続ける (未解決の問題 79。直ったら、この行が落ちるので、外す)。
      expect(r.abortsStopped).toBe(false);
    });
    it("needs no forward on this placement when both rules are out: the Worker's own unlocks reach the two new owners (the reds are in the one-move replays)", async () => {
      // z の新しい持ち主は s1、y の新しい持ち主は s0 で、どちらも、取引が書いたシャードなので、Worker の unlock が直に届く。規則を外した赤は、
      // 新しい持ち主が Worker の知らないシャードになる、移動 1 回の再生 (test/moved-intent-relocked-after-end.test.ts) で見る。
      const r = await cycle("abort", { endKeepsIntentOwner: true, endNotForwardedToIntents: true });
      expect(r).toMatchObject({ commit: "conflict", regranted: 2, left: 0, endForwards: 0 });
    });
  });
});
