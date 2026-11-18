// 行ロックは、行と一緒に動く (docs/design-refresh-across-move.md の不変条件 F、モデル M23e、specs/m23e_lock_carry.qnt)。
//
// 規則 (M25 の取引の lease の上に足すもの)。
//   CARRY        pull が、渡す範囲の行の、生きているロックを運ぶ。延長が届いたときに与え直す形は、代わりにならない。
//   KEEP_LEASE   運んだロックは、取引の lease (版と期限) をそのまま持つ。
//   FWD_RENEW    ロックを運んだ親は、延長を運んだ先へ転送する。
//   FWD_UNLOCK   同じく、unlock を転送する。
//   EARLY        受け取る側は、ロックより先に届いた転送を覚えて、届いたロックに当てる。
//   DURABLE      親は、運んだ先を、保存した記録に持つ (再起動の後も転送する)。
// どの場面も、M23e の run の手順を、シミュレータで決まった順に流す。シャードは 1 つから始め、行 X の範囲 (X の slot の境目から後ろ) を
// s1 へ分割する。取引 L は BEGIN IMMEDIATE の主キーの読みで X のロックを取り (X を書かない)、分割の後は、分割で動かない行 Y を読む
// (Y の読みも lease を延ばす。延長の renew は、L がロックを取った s0 へ行く)。別の接続の W は、X を autocommit で書く。
// 欠陥のスイッチを入れると、同じ手順が、M23e の赤の反例になる (下の「put back」)。
//
// L が X を書かないのは、X を書いた取引の文と COMMIT を、Worker が分割の後に断るからである (src/client/db.ts の Txn.assertInPlace。書き込みの
// 分け直し M23k を待つ)。ロックを取って読んだ範囲の COMMIT も、同じ理由で断られるので、L は ROLLBACK で終える。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { keyString } from "../src/keys";
import { REGION_TOKENS, regionsOf, SUBSLOTS, tokenOf } from "../src/routing";
import type { ShardKernel } from "../src/shard/kernel";
import type { ExecReq, Faults } from "../src/types";
import { SimCluster } from "./sim";

const ROWS = 30;
const key = (id: number) => keyString([BigInt(id)]);
const token = (id: number) => tokenOf(key(id), key(id));
const BUSY = /^(conflict|read too old|not owner|migrating|upgrading)/;
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => (BUSY.test(e.message) ? "busy" : e.message));

/** 表 a の 30 行。X は token のいちばん大きい行、Y はいちばん小さい行で、X の slot の境目から後ろを動かしても、Y は動かない。 */
async function scene(faults?: Faults) {
  const c = new SimCluster({ shards: 1, faults });
  const db = new Db(c);
  await db.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO a VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
  await c.settle();
  const ids = Array.from({ length: ROWS }, (_v, i) => i + 1).sort((a, b) => token(a) - token(b));
  const X = ids.at(-1)!;
  const Y = ids[0]!;
  const cut = Math.floor(token(X) / SUBSLOTS) * SUBSLOTS;
  if (token(Y) >= cut) throw new Error("the scene needs a row Y below X's slot");
  const L = new Db(c, { retries: 0 });
  await L.query("BEGIN IMMEDIATE");
  // L の最初の文。lease (7.5 秒) は、ここで始まる。
  const t0 = c.runtime.now();
  await L.query("SELECT v FROM a WHERE id = ?", [X]);
  const txn = (c.net.log.find((m) => m.method === "exec" && (m.req as ExecReq).lock !== undefined)!.req as ExecReq).lock!.txn;
  const until = async (ms: number) => {
    const left = t0 + ms - c.runtime.now();
    if (left > 0) await c.sleep(left);
  };
  const at = () => c.runtime.now() - t0;
  /** W: 別の接続の autocommit の書き込み。終わった時刻 (t0 から) を記録する。 */
  const writeX = (sql = "UPDATE a SET v = v * 10 WHERE id = ?") => {
    const r = { outcome: undefined as string | undefined, at: -1 };
    const done = outcome(new Db(c).query(sql, [X])).then((x) => {
      r.outcome = x;
      r.at = at();
      return r;
    });
    return { r, done };
  };
  const range = { start: cut, end: regionsOf((await c.catalog()).routing, "s0").find((x) => token(X) >= x.start && token(X) < x.end)!.end };
  /** X の範囲を s1 へ分割する。hold なら、s0 の pull の応答を止め、止めている間に during を走らせてから通す。 */
  const move = async (during?: () => Promise<void>) => {
    if (!during) {
      await split(c, "s0", "s1", { range });
      return;
    }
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
    await during();
    holding = false;
    release();
    await splitting;
    c.net.reply = () => undefined;
  };
  /** s1 に、L の X の生きているロックがあるか。 */
  const lockedAtChild = () => (c.cores.get("s1") as unknown as { k: ShardKernel }).k.liveLock(`a\0${key(X)}`)?.txn === txn;
  const readY = () => outcome(L.query("SELECT v FROM a WHERE id = ?", [Y]));
  const rollback = () => outcome(L.query("ROLLBACK"));
  return { c, X, Y, L, txn, until, at, writeX, move, lockedAtChild, readY, rollback };
}

/**
 * CARRY (m23e_red_no_carry の placementTest)。L が X のロックを取り、X の範囲が s1 へ動く。W は、L の ROLLBACK (2 秒) まで待つ。
 * 動かない置き場所でも、W は L のロックを待つ。
 */
export async function carried(faults?: Faults) {
  const s = await scene(faults);
  await s.move();
  const w = s.writeX();
  await s.until(2000);
  const rollback = await s.rollback();
  await w.done;
  return { rollback, w: w.r.outcome, wWaitedForRollback: w.r.at >= 2000 };
}
export const CARRIED = { rollback: "ok", w: "ok", wWaitedForRollback: true };

/**
 * CARRY の、延長で与え直す形 (m23e_red_regrant の regrantTest)。範囲が動いた後に W が出て、L が Y を読み続ける。3 秒の文が lease を延ばし、
 * 延長は s0 から s1 へ転送される。緑では、W は L のロックを待つ。赤では、W が待たずに X を書き、その後の延長で、s1 が X のロックを L に
 * 与え直す。L は、読んだ後に書かれた行のロックを持つ (lockProtects が破れる)。
 */
export async function regrant(faults?: Faults) {
  const s = await scene(faults);
  await s.move();
  const w = s.writeX();
  await s.until(1000);
  const wroteBeforeRenewal = w.r.outcome !== undefined;
  await s.until(3000);
  const read = await s.readY();
  const lockedAfterWrite = wroteBeforeRenewal && s.lockedAtChild();
  const rollback = await s.rollback();
  await w.done;
  return { read, rollback, wroteBeforeRenewal, lockedAfterWrite };
}
export const REGRANT = { read: "ok", rollback: "ok", wroteBeforeRenewal: false, lockedAfterWrite: false };

/**
 * KEEP_LEASE (m23e_red_fresh_lease の outliveTest)。L は X のロックを取って放っておかれる。3 秒に X の範囲が動く。lease は 7.5 秒で
 * 切れるので、7.6 秒の W は待たない (動かない置き場所でも待たない)。赤では、s1 が、受け取った時刻 (3 秒) から 7.5 秒の期限を与え、W は
 * 10.5 秒まで待つ (idleLoses と locksSame が破れる)。
 */
export async function keptLease(faults?: Faults) {
  const s = await scene(faults);
  await s.until(3000);
  await s.move();
  await s.until(7600);
  const w = s.writeX();
  await w.done;
  await s.rollback();
  return { w: w.r.outcome, wWaited: w.r.at > 7700 };
}
export const KEPT_LEASE = { w: "ok", wWaited: false };

/**
 * FWD_RENEW (m23e_red_no_forward_renew の expireTest)。範囲が動いた後、L は 3 秒に Y を読む (lease を 10.5 秒まで延ばす。延長は s0 へ
 * 行く)。8 秒の W は、L の ROLLBACK (9 秒) まで待つ。赤では、延長が s0 で止まり、s1 のロックは 7.5 秒に切れ、W は待たずに書く。L は
 * 最後の文から 5 秒のうちである (stmtKeeps が破れる)。
 */
export async function renewed(faults?: Faults) {
  const s = await scene(faults);
  await s.move();
  await s.until(3000);
  const read = await s.readY();
  await s.until(8000);
  const w = s.writeX();
  await s.until(9000);
  const rollback = await s.rollback();
  await w.done;
  return { read, rollback, w: w.r.outcome, wWaitedForRollback: w.r.at >= 9000 };
}
export const RENEWED = { read: "ok", rollback: "ok", w: "ok", wWaitedForRollback: true };

/**
 * FWD_UNLOCK (m23e_red_no_forward_unlock の leakTest)。範囲が動いた後に W が出て待ち、L が 1 秒に ROLLBACK する。W は、すぐに書く。
 * 赤では、unlock が s0 で止まり、s1 のロックが残って、W は待ち続ける (outcomeSame が破れる)。
 */
export async function unlocked(faults?: Faults) {
  const s = await scene(faults);
  await s.move();
  const w = s.writeX();
  await s.until(1000);
  const rollback = await s.rollback();
  await w.done;
  return { rollback, w: w.r.outcome, wWroteAtRollback: w.r.at < 1200 };
}
export const UNLOCKED = { rollback: "ok", w: "ok", wWroteAtRollback: true };

/**
 * EARLY (m23e_red_no_early の raceTest)。1 秒に分割を始め、s0 の pull の応答を止めている間に、L が ROLLBACK する。s0 は写しのロックを
 * 放し、unlock を s1 へ転送するが、s1 にロックはまだない。s1 は覚えておき、後から届いたロックを入れない。その後の W は待たない。赤では、
 * s1 が覚えず、ROLLBACK した取引のロックが s1 に入り、W が待つ (outcomeSame が破れる)。
 */
export async function earlyUnlock(faults?: Faults) {
  const s = await scene(faults);
  await s.until(1000);
  let rollback: string | undefined;
  await s.move(async () => {
    rollback = await s.rollback();
  });
  const w = s.writeX();
  await s.c.sleep(500);
  const wWaited = w.r.outcome === undefined;
  await w.done;
  return { rollback, w: w.r.outcome, wWaited };
}
export const EARLY_UNLOCK = { rollback: "ok", w: "ok", wWaited: false };

/**
 * EARLY の延長の側 (m23e の witnessEarlyRenew)。3 秒に分割を始め、s0 の pull の応答を止めている間に、L が Y を読む (lease を 10.5 秒まで
 * 延ばす)。s1 は延長を覚えておき、後から届いたロックに当てる。8 秒の W は、L の ROLLBACK (9 秒) まで待つ。覚えなければ、届いたロックは
 * 最初の lease (7.5 秒) で切れ、W は待たない。
 */
export async function earlyRenew(faults?: Faults) {
  const s = await scene(faults);
  await s.until(3000);
  let read: string | undefined;
  await s.move(async () => {
    read = await s.readY();
  });
  await s.until(8000);
  const w = s.writeX();
  await s.until(9000);
  const rollback = await s.rollback();
  await w.done;
  return { read, rollback, w: w.r.outcome, wWaitedForRollback: w.r.at >= 9000 };
}
export const EARLY_RENEW = { read: "ok", rollback: "ok", w: "ok", wWaitedForRollback: true };

/**
 * DURABLE (m23e_red_memory_record の leftoverTest)。範囲が動いた後に s0 が再起動し、L が 1 秒に ROLLBACK する。s0 は、保存した記録から
 * unlock を s1 へ転送し、その後の W は待たない。赤では、記録が再起動で消え、s1 のロックが lease の期限まで残り、W が待つ (endReleases が
 * 破れる)。
 */
export async function leftover(faults?: Faults) {
  const s = await scene(faults);
  await s.move();
  s.c.restart("s0");
  await s.until(1000);
  const rollback = await s.rollback();
  const w = s.writeX();
  await w.done;
  return { rollback, w: w.r.outcome, wWaited: w.r.at > 1200 };
}
export const LEFTOVER = { rollback: "ok", w: "ok", wWaited: false };

/**
 * DURABLE の、延長の側 (m23e_red_memory_record の expireTest)。範囲が動いた後に s0 が再起動し、L は 3 秒に Y を読む。s0 は、保存した記録
 * から延長を s1 へ転送し、8 秒の W は、L の ROLLBACK (9 秒) まで待つ。赤では、s1 のロックが 7.5 秒に切れ、W は待たない (stmtKeeps が
 * 破れる)。
 */
export async function renewedAfterRestart(faults?: Faults) {
  const s = await scene(faults);
  await s.move();
  s.c.restart("s0");
  await s.until(3000);
  const read = await s.readY();
  await s.until(8000);
  const w = s.writeX();
  await s.until(9000);
  const rollback = await s.rollback();
  await w.done;
  return { read, rollback, w: w.r.outcome, wWaitedForRollback: w.r.at >= 9000 };
}

/**
 * ロックだけのグループ (M23n の規則 3。m23n_green_insert と m23n_green_lockread、m23n_red_no_lock_only_insert の strandedTest)。L が、まだない
 * 行 X を入れる (insert) か、BEGIN IMMEDIATE で、ない行 X を主キーで読む (read)。行は COMMIT まで Worker が溜めるか、もともとないので、シャードの
 * 表にはロックしかない。グループを列挙するときに、ロックのあるグループも挙げなければ、ロックは s0 に取り残される。W は INSERT OR REPLACE で X を
 * 書き、L の ROLLBACK (2 秒) まで待つ。
 */
export async function lockOnly(kind: "insert" | "read", faults?: Faults) {
  const c = new SimCluster({ shards: 1, faults });
  const db = new Db(c);
  await db.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await c.settle();
  const ids = Array.from({ length: 40 }, (_v, i) => i + 1).sort((a, b) => token(a) - token(b));
  const X = ids.at(-1)!;
  const L = new Db(c, { retries: 0 });
  if (kind === "insert") {
    await L.query("BEGIN");
    await L.query("INSERT INTO a VALUES (?, 1)", [X]);
  } else {
    await L.query("BEGIN IMMEDIATE");
    await L.query("SELECT v FROM a WHERE id = ?", [X]);
  }
  const cut = Math.floor(token(X) / SUBSLOTS) * SUBSLOTS;
  await split(c, "s0", "s1", { range: { start: cut, end: regionsOf((await c.catalog()).routing, "s0").find((x) => token(X) >= x.start && token(X) < x.end)!.end } });
  const t0 = c.runtime.now();
  let doneAt = -1;
  const w = outcome(new Db(c).query("INSERT OR REPLACE INTO a VALUES (?, 1000)", [X])).then((x) => {
    doneAt = c.runtime.now() - t0;
    return x;
  });
  await c.sleep(2000);
  const rollback = await outcome(L.query("ROLLBACK"));
  return { rollback, w: await w, waitedForRollback: doneAt >= 2000 };
}
export const LOCK_ONLY = { rollback: "ok", w: "ok", waitedForRollback: true };

describe("a row lock moves with its row when the row's range moves (invariant F, M23e)", () => {
  it("the new owner holds the moved lock, and another connection's write waits for the transaction (CARRY)", async () => {
    expect(await carried()).toEqual(CARRIED);
  });

  it("a renewal does not give back a lock that did not move: the writer never gets between (CARRY, not m23e_red_regrant)", async () => {
    expect(await regrant()).toEqual(REGRANT);
  });

  it("a moved lock keeps the transaction's lease: it ends 7.5 seconds after the lease began, not after the move (KEEP_LEASE)", async () => {
    expect(await keptLease()).toEqual(KEPT_LEASE);
  });

  it("the parent forwards renewals to where the lock went: the lock lives while the transaction works (FWD_RENEW)", async () => {
    expect(await renewed()).toEqual(RENEWED);
  });

  it("the parent forwards ROLLBACK's unlock to where the lock went (FWD_UNLOCK)", async () => {
    expect(await unlocked()).toEqual(UNLOCKED);
  });

  it("an unlock forwarded before the lock arrived keeps the lock out (EARLY)", async () => {
    expect(await earlyUnlock()).toEqual(EARLY_UNLOCK);
  });

  it("a renewal forwarded before the lock arrived extends the lock when it arrives (EARLY, witnessEarlyRenew)", async () => {
    expect(await earlyRenew()).toEqual(EARLY_RENEW);
  });

  it("a parent that restarted still forwards the unlock, from its stored record (DURABLE)", async () => {
    expect(await leftover()).toEqual(LEFTOVER);
  });

  it("a parent that restarted still forwards renewals, from its stored record (DURABLE)", async () => {
    expect(await renewedAfterRestart()).toEqual(RENEWED);
  });

  it("a lock on a row the shard does not store yet (an uncommitted INSERT) moves too", async () => {
    expect(await lockOnly("insert")).toEqual(LOCK_ONLY);
  });

  it("a lock that a locking read took on a missing row moves too (M23n's m23n_green_lockread)", async () => {
    expect(await lockOnly("read")).toEqual(LOCK_ONLY);
  });

  it("a writer that waited at the parent before the move waits at the new owner after it, and writes when the transaction ends", async () => {
    // W は、分割の前に s0 で X のロックを待つ。ack で s0 の写しが消えると、W は起こされ、範囲が動いたことを知り、s1 で、運ばれたロックを
    // 待つ (M23e の recv の「親の fence の前から待っていた W」)。起こさなければ、W は s0 で待ちの期限 (5 秒) まで待って失敗する。
    const s = await scene();
    const w = s.writeX();
    await s.c.sleep(100);
    await s.move();
    await s.until(3000);
    const waitedPastMove = w.r.outcome === undefined;
    const rollback = await s.rollback();
    await w.done;
    expect({ waitedPastMove, rollback, w: w.r.outcome, wroteAtRollback: w.r.at >= 3000 && w.r.at < 3200 }).toEqual({ waitedPastMove: true, rollback: "ok", w: "ok", wroteAtRollback: true });
  });
});

// ロックの鍵 (表と主キー) から、行のグループ (shard key の値) を引く (kernel.ts の lockGroup)。ロックは、グループごとに運ぶので、引き方を
// 誤ると、ロックは黙って親に取り残される。上の場面は、どれも主キーが shard key と同じ表なので、主キーが 2 列の表と、整数でない値の鍵で
// 確かめる。
describe("a lock moves with its row whatever the row's key is", () => {
  const kinds = [
    {
      name: "a two-column key (tenant_id, id)", ddl: "CREATE TABLE t(tenant_id INTEGER NOT NULL, id INTEGER NOT NULL, v INTEGER, PRIMARY KEY (tenant_id, id))",
      keys: Array.from({ length: 20 }, (_v, i) => [BigInt(i + 1), BigInt(i + 100)] as const), where: "tenant_id = ? AND id = ?",
    },
    { name: "a TEXT key", ddl: "CREATE TABLE t(k TEXT PRIMARY KEY, v INTEGER)", keys: Array.from({ length: 20 }, (_v, i) => [`k-${i}`] as const), where: "k = ?" },
    {
      name: "a key of TEXT and REAL", ddl: "CREATE TABLE t(a TEXT NOT NULL, b REAL NOT NULL, v INTEGER, PRIMARY KEY (a, b))",
      keys: Array.from({ length: 20 }, (_v, i) => [`a${i}`, i + 0.5] as const), where: "a = ? AND b = ?",
    },
  ];
  for (const kind of kinds) {
    it(`${kind.name}: the lock's group is the row's shard key, and the lock moves`, async () => {
      const c = new SimCluster({ shards: 1 });
      const db = new Db(c);
      await db.ddl(kind.ddl);
      for (const k of kind.keys) await db.query(`INSERT INTO t VALUES (${k.map(() => "?").join(", ")}, 0)`, [...k]);
      await c.settle();
      const tok = (k: readonly (bigint | string | number)[]) => tokenOf(keyString([k[0]!]), keyString([...k]));
      const X = [...kind.keys].sort((a, b) => tok(a) - tok(b)).at(-1)!;
      const L = new Db(c, { retries: 0 });
      await L.query("BEGIN IMMEDIATE");
      await L.query(`SELECT v FROM t WHERE ${kind.where}`, [...X]);
      const kernel = (id: string) => (c.cores.get(id) as unknown as { k: ShardKernel }).k;
      const [lockKey] = [...kernel("s0").peek().locks.keys()];
      const group = (kernel("s0") as unknown as { lockGroup(key: string): string | null }).lockGroup(lockKey!);
      const cut = Math.floor(tok(X) / SUBSLOTS) * SUBSLOTS;
      await split(c, "s0", "s1", { range: { start: cut, end: regionsOf((await c.catalog()).routing, "s0").find((x) => tok(X) >= x.start && tok(X) < x.end)!.end } });
      const t0 = c.runtime.now();
      let doneAt = -1;
      const w = outcome(new Db(c).query(`UPDATE t SET v = v + 1 WHERE ${kind.where}`, [...X])).then((x) => {
        doneAt = c.runtime.now() - t0;
        return x;
      });
      await c.sleep(1000);
      await L.query("ROLLBACK");
      expect({ lockKey, group, w: await w, waitedForRollback: doneAt >= 1000 }).toEqual({
        lockKey: `t\0${keyString([...X])}`, group: keyString([X[0]]), w: "ok", waitedForRollback: true,
      });
    });
  }
});

// 転送の向き (kernel.ts の forwardsOf)。転送として届いた延長と unlock は、それより後の移動の記録にだけ転送する。範囲が前の持ち主へ戻ると、
// 2 つのシャードが互いへ運んだ記録を持つことがあり、向きを決めなければ、転送が 2 つのシャードの間を回る。M23e の移動は 1 回なので、
// この規則はモデルにない (M23n が、後から確かめた。M23n の規則 1)。範囲が戻る形は M23n の規則 2 (戻ってきたロックの記録を消す) の再生でもある。
/** 範囲の全体を、from から to へ動かす (1 シャードから始めた範囲表で)。 */
const moveWhole = (c: SimCluster, from: string, to: string) => split(c, from, to, { range: { start: 0, end: REGION_TOKENS } });
/** 延長と unlock の転送の列 (送り元と宛先)。 */
const forwards = (c: SimCluster) => c.net.log.filter((m) => (m.method === "renew" || m.method === "unlock") && (m.req as { via?: unknown }).via !== undefined)
  .map((m) => `${String(m.method)} ${m.from}->${m.to}`);
/** 転送を数え、cap を超えたものは届けない (転送が 2 つのシャードの間を回ると、仮想の時刻が進まないまま、出来事だけが増える)。 */
function capForwards(c: SimCluster, cap: number): { over: boolean } {
  const out = { over: false };
  let n = 0;
  c.net.drop = (m) => {
    if ((m.method !== "renew" && m.method !== "unlock") || (m.req as { via?: unknown }).via === undefined) return false;
    if (++n <= cap) return false;
    out.over = true;
    return true;
  };
  return out;
}
/** 転送の列。長ければ数だけにする (回り続けた転送)。 */
const forwardsShort = (c: SimCluster) => (forwards(c).length > 6 ? `${forwards(c).length} forwards` : forwards(c));

/**
 * 範囲が戻る (M23n の規則 2。m23n_green_return の returnTest、m23n_red_keep_record の roundTripTest)。L が行 1 をロックし、範囲の全体が s0
 * から s1 へ動いて、s0 へ戻る。ロックは s0 に帰り、s0 は前の移動の記録を消す。延長を、s0 (Worker が送る先) と、s1 (前の宛先) の両方へ直に
 * 送る。どちらも返り、転送は s1 から s0 への 1 つだけである。記録を消さなければ、s0 へ送った延長が s1 へ転送され、s1 から s0 へ戻る (1 往復の
 * 無駄。M23n の noHomeForward)。
 */
export async function returned(faults?: Faults) {
  const c = new SimCluster({ shards: 1, faults });
  const db = new Db(c);
  await db.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query("INSERT INTO a VALUES (1, 10), (2, 20)");
  await c.settle();
  const L = new Db(c, { retries: 0 });
  await L.query("BEGIN IMMEDIATE");
  await L.query("SELECT v FROM a WHERE id = 1");
  const txn = (c.net.log.find((m) => m.method === "exec" && (m.req as ExecReq).lock !== undefined)!.req as ExecReq).lock!.txn;
  await moveWhole(c, "s0", "s1");
  await moveWhole(c, "s1", "s0");
  const records = (id: string) => c.backends.get(id)!.exec("SELECT epoch, dest FROM __carried WHERE txn = ?", txn).map((r) => r.dest);
  const home = (c.cores.get("s0") as unknown as { k: ShardKernel }).k.liveLock(`a\0${key(1)}`)?.txn === txn;
  const stored = { s0: records("s0"), s1: records("s1") };
  const cap = capForwards(c, 40);
  await c.shard("s0").renew({ txn, lease: { epoch: 2, ms: 7500 } });
  await c.shard("s1").renew({ txn, lease: { epoch: 3, ms: 7500 } });
  const t0 = c.runtime.now();
  let doneAt = -1;
  const w = outcome(new Db(c).query("UPDATE a SET v = 0 WHERE id = 1")).then((x) => {
    doneAt = c.runtime.now() - t0;
    return x;
  });
  await c.sleep(1000);
  await L.query("ROLLBACK");
  return { home, ...stored, w: await w, waitedForRollback: doneAt >= 1000, endless: cap.over, forwards: forwardsShort(c) };
}
export const RETURNED = { home: true, s0: [], s1: ["s0"], w: "ok", waitedForRollback: true, endless: false, forwards: ["renew s1->s0"] };

/**
 * 範囲の一部だけが戻る (M23n の規則 1。m23n_green_partial の partialTest、m23n_red_no_order の cycleTest)。L が、token のいちばん小さい行 X と
 * いちばん大きい行 X2 をロックし、範囲の全体が s0 から s1 へ動き、X2 の slot より前だけが s0 へ戻る。s0 は X2 を運んだ記録 (移動 1) を、s1 は
 * X を運んだ記録 (移動 2) を持つ。s0 へ直に送った延長は、s0 から s1 (移動 1 の記録)、s1 から s0 (移動 2 の記録) と届いて止まる。転送を、届いた
 * 移動より後の移動の記録に限らなければ、s0 と s1 の間を回り続ける (ここでは 40 で止めて数える)。
 */
export async function partlyReturned(faults?: Faults) {
  const c = new SimCluster({ shards: 1, faults });
  const db = new Db(c);
  await db.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO a VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
  await c.settle();
  const ids = Array.from({ length: ROWS }, (_v, i) => i + 1).sort((a, b) => token(a) - token(b));
  const X = ids[0]!;
  const X2 = ids.at(-1)!;
  const back = Math.floor(token(X2) / SUBSLOTS) * SUBSLOTS;
  if (token(X) >= back) throw new Error("the scene needs X below X2's slot");
  const L = new Db(c, { retries: 0 });
  await L.query("BEGIN IMMEDIATE");
  await L.query("SELECT v FROM a WHERE id = ?", [X]);
  await L.query("SELECT v FROM a WHERE id = ?", [X2]);
  const txn = (c.net.log.find((m) => m.method === "exec" && (m.req as ExecReq).lock !== undefined)!.req as ExecReq).lock!.txn;
  await moveWhole(c, "s0", "s1");
  await split(c, "s1", "s0", { range: { start: 0, end: back } });
  const lockedAt = (id: string, row: number) => (c.cores.get(id) as unknown as { k: ShardKernel }).k.liveLock(`a\0${key(row)}`)?.txn === txn;
  const records = (id: string) => c.backends.get(id)!.exec("SELECT epoch, dest, pk FROM __carried WHERE txn = ? ORDER BY epoch", txn)
    .map((r) => `${r.dest as string} ${r.pk === key(X) ? "X" : "X2"}`);
  const before = { s0: records("s0"), s1: records("s1"), X: lockedAt("s0", X), X2: lockedAt("s1", X2) };
  const cap = capForwards(c, 40);
  const renewed = await outcome(c.shard("s0").renew({ txn, lease: { epoch: 2, ms: 7500 } }));
  const after = forwardsShort(c);
  const rollback = await outcome(L.query("ROLLBACK"));
  return { before, renewed, endless: cap.over, forwards: after, rollback };
}
export const PARTLY_RETURNED = {
  before: { s0: ["s1 X2"], s1: ["s0 X"], X: true, X2: true }, renewed: "ok", endless: false, forwards: ["renew s0->s1", "renew s1->s0"], rollback: "ok",
};

/**
 * 互いを指す記録。記録を直に書いて作る形である。範囲が戻る前に、片方の行のロックだけが切れると (wound など)、戻ってきたロックの記録は
 * 消えるが、切れたロックの記録は残り、2 つのシャードが互いへ運んだ記録を持つ。延長は 1 往復だけ転送されて止まる。
 */
export async function mutualRecords(faults?: Faults) {
  const c = new SimCluster({ shards: 2, faults });
  await new Db(c).ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  const until = c.runtime.now() + 60_000;
  const write = (id: string, epoch: number, dest: string) => c.backends.get(id)!.exec(
    `INSERT INTO __carried(txn, epoch, tbl, pk, dest, start, holds, until, lease_epoch) VALUES ('t-loop', ?, 'a', ?, ?, 0, NULL, ?, 1)`, epoch, key(epoch), dest, until,
  );
  write("s0", 5, "s1");
  write("s1", 7, "s0");
  c.restart("s0");
  c.restart("s1");
  const cap = capForwards(c, 40);
  const answered = await outcome(c.shard("s0").renew({ txn: "t-loop", lease: { epoch: 2, ms: 7500 } }));
  return { answered, endless: cap.over, forwards: forwardsShort(c) };
}
export const MUTUAL = { answered: "ok", endless: false, forwards: ["renew s0->s1", "renew s1->s0"] };

describe("forwards follow the moves of a lock in order, and end", () => {

  it("along a chain of moves (s0 to s1 to s2), a renewal and the unlock reach the lock through each parent", async () => {
    const s = await scene();
    await s.move();
    // s1 が受け取った範囲を、そのまま s2 へ動かす。
    const range = regionsOf((await s.c.catalog()).routing, "s1")[0]!;
    await split(s.c, "s1", "s2", { range });
    const lockedAt = (id: string) => (s.c.cores.get(id) as unknown as { k: ShardKernel }).k.liveLock(`a\0${key(s.X)}`)?.txn === s.txn;
    await s.until(3000);
    const read = await s.readY();
    await s.until(8000);
    const w = s.writeX();
    await s.until(9000);
    const before = { s0: lockedAt("s0"), s1: lockedAt("s1"), s2: lockedAt("s2") };
    const rollback = await s.rollback();
    await w.done;
    expect({ read, rollback, before, w: w.r.outcome, wWaitedForRollback: w.r.at >= 9000, forwards: forwards(s.c) }).toEqual({
      read: "ok", rollback: "ok", before: { s0: false, s1: false, s2: true }, w: "ok", wWaitedForRollback: true,
      forwards: ["renew s0->s1", "renew s1->s2", "unlock s0->s1", "unlock s1->s2"],
    });
  });

  it("when the range returns (s0 to s1 to s0), the lock comes home and nothing is forwarded back and forth", async () => {
    expect(await returned()).toEqual(RETURNED);
  });

  it("when part of the range returns (two locked rows move to s1, one comes back to s0), a renewal goes s0 to s1 to s0 and stops", async () => {
    expect(await partlyReturned()).toEqual(PARTLY_RETURNED);
  });

  it("two shards whose records point at each other forward a renewal once each way, and stop", async () => {
    expect(await mutualRecords()).toEqual(MUTUAL);
  });
});

// モデル M23e の赤の再生。スイッチを入れると、上の場面の答えが、規則の下の答えにならない。
describe("put back: the conditions of carrying row locks across a move, one at a time (M23e)", () => {
  it("locksStayOnMove (m23e_red_no_carry): the new owner has no lock, and the writer does not wait", async () => {
    expect(await carried({ locksStayOnMove: true })).toEqual({ ...CARRIED, wWaitedForRollback: false });
  });

  it("relockOnRenew (m23e_red_regrant): the writer gets in before the renewal, and the renewal then gives the transaction a lock on a row written after its read", async () => {
    expect(await regrant({ relockOnRenew: true })).toEqual({ ...REGRANT, wroteBeforeRenewal: true, lockedAfterWrite: true });
  });

  it("freshCarriedLease (m23e_red_fresh_lease): the moved lock outlives the transaction's lease", async () => {
    expect(await keptLease({ freshCarriedLease: true })).toEqual({ ...KEPT_LEASE, wWaited: true });
  });

  it("renewNotForwarded (m23e_red_no_forward_renew): the moved lock expires while the transaction works", async () => {
    expect(await renewed({ renewNotForwarded: true })).toEqual({ ...RENEWED, wWaitedForRollback: false });
  });

  it("unlockNotForwarded (m23e_red_no_forward_unlock): the moved lock outlives ROLLBACK, and the writer keeps waiting", async () => {
    const r = await unlocked({ unlockNotForwarded: true });
    expect(r.wWroteAtRollback).toBe(false);
  });

  it("noEarlyUnlock (m23e_red_no_early): the lock of a transaction that rolled back arrives after the unlock, and holds the writer", async () => {
    expect(await earlyUnlock({ noEarlyUnlock: true })).toMatchObject({ rollback: "ok", wWaited: true });
    // 覚えなければ、先に届いた延長も当たらない。届いたロックは最初の lease で切れる。
    expect(await earlyRenew({ noEarlyUnlock: true })).toEqual({ ...EARLY_RENEW, wWaitedForRollback: false });
  });

  it("carriedInMemory (m23e_red_memory_record): after the parent restarts, neither the unlock nor the renewals reach the moved lock", async () => {
    expect(await leftover({ carriedInMemory: true })).toMatchObject({ rollback: "ok", wWaited: true });
    expect(await renewedAfterRestart({ carriedInMemory: true })).toEqual({ ...RENEWED, wWaitedForRollback: false });
  });
});

// モデル M23n の赤の再生 (specs/m23n_lock_carry_returns.qnt。実装が M23e に足した 3 つの規則を、1 つずつ外す)。刻みをまたぐ pull の、先に
// 届いた延長の印 (m23n_slow_today) の再生は test/carried-lock-revived-by-late-renewal.test.ts にある。
describe("put back: the rules that the implementation added to M23e, one at a time (M23n)", () => {
  it("forwardToAllRecords (rule 1, m23n_red_no_order): when part of the range returns, a renewal goes back and forth between the two shards without end", async () => {
    expect(await partlyReturned({ forwardToAllRecords: true })).toEqual({ ...PARTLY_RETURNED, endless: true, forwards: "41 forwards" });
    // 記録を直に書いて作った、互いを指す記録でも回る。
    expect(await mutualRecords({ forwardToAllRecords: true })).toMatchObject({ endless: true });
  });

  it("keepReturnedRecords (rule 2, m23n_red_keep_record): the lock comes home, but the home shard forwards a renewal to where the lock no longer is, and it comes back", async () => {
    expect(await returned({ keepReturnedRecords: true })).toEqual({ ...RETURNED, s0: ["s1"], forwards: ["renew s0->s1", "renew s1->s0", "renew s1->s0", "unlock s0->s1", "unlock s1->s0"] });
  });

  it("forwardToAllRecords and keepReturnedRecords together (rules 1 and 2, m23n_red_no_order_keep): when the whole range returns, a renewal goes back and forth without end", async () => {
    expect(await returned({ forwardToAllRecords: true, keepReturnedRecords: true })).toMatchObject({ home: true, s0: ["s1"], endless: true });
  });

  it("skipLockOnlyGroups (rule 3, m23n_red_no_lock_only_insert and _read): a lock on a row the shard does not store stays at the parent, and the writer does not wait", async () => {
    expect(await lockOnly("insert", { skipLockOnlyGroups: true })).toEqual({ ...LOCK_ONLY, waitedForRollback: false });
    expect(await lockOnly("read", { skipLockOnlyGroups: true })).toEqual({ ...LOCK_ONLY, waitedForRollback: false });
  });
});
