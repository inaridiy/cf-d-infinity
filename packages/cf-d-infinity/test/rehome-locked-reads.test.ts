// 行ロックを取って読んだ範囲 (since のある範囲) を、範囲の移動をまたいで、いまの持ち主へ移して続ける規則 (docs/design-refresh-across-move.md の
// 「不変条件 F の残り」の「Worker の側の規則 (M23o)」、モデル specs/m23o_rehome_locked_reads.qnt) の、決まった順の再生。
//
// どの場面も、M23o の run の手順を、シミュレータで決まった順に流す。シャードは 1 つから始め、行 X の範囲 (X の slot の境目から後ろ) を s1 へ
// 分割する。取引 L は X のロックを取り、別の接続の W は、X を autocommit で書く。同じ手順を、分割しない置き場所 (分割の手を飛ばす) でも流し、
// 結果が同じであることを確かめる (M23o の outcomeSame)。欠陥のスイッチを入れると、分割する置き場所でだけ結果が変わる (下の「put back」)。
//   新しい持ち主の確かめ (CHECK = 1。シャードの windowsOf と checkAsks):
//     askTest            lease が切れた後に W が親で書き、範囲が動き、COMMIT。新しい持ち主は、窓 (since, いま] のうち、受け持ち始める前の
//                        部分を親に尋ね、W を見つける。m23o_red_own (prepareAlone)、m23o_red_since_now (スイッチなし) と同じ手順。
//     sinceTest          L が Y の文で T を決めた後に W が X を書き、その後に L が X をロックを取って読む。新しい持ち主は、窓を since から
//                        確かめ、ロックを取る前の W を競合に数えない。m23o_red_since_t (dropSinceOnRehome)。
//     retakeTest         lease が切れて W が書いた後、L が X を読み直してロックを取り直し、範囲が動く。運ばれたロックがあっても、最初の
//                        読みの後の W を見つける。m23o_red_trust_lock (trustCarriedLock)。
//     idleTest           放っておかれて lease の切れた L が、範囲が動いた後に確定する。運ばれたロックはないが、誰も書いていないので通る。
//                        m23o_red_need_lock (requireCarriedLock)。
//   延長と unlock の宛先 (TARGETS = 0):
//     renewLostTest      pull の応答を止めている間に、L が動く範囲のない行 Z を読み (範囲表を取り替える)、3 秒に Y を読んで延長する。
//                        延長は、ロックを取った親へ行き、親が子へ転送する。m23o_red_replace_targets (replaceParentInLockShards)。
// m23o_red_today (refuseMovedLockedRead) の再生は test/locked-read-commit-across-split.test.ts (M23o の openTest)、m23o_red_at_follow の
// 範囲の側 (rehomeOnlyAtFollow) の再生は test/rehomed-checks.test.ts の baton の取引である。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db, type ClientFaults } from "../src/client/db";
import { keyString } from "../src/keys";
import { regionsOf, SUBSLOTS, tokenOf } from "../src/routing";
import type { Faults, PieceWant } from "../src/types";
import { SimCluster } from "./sim";

const ROWS = 30;
const key = (id: number) => keyString([BigInt(id)]);
const token = (id: number) => tokenOf(key(id), key(id));
const BUSY = /^(conflict|read too old|not owner|migrating)/;
/** 文の結果。行を返す文は行、誤りは、競合の種類なら "busy"、ほかは文面である。 */
const outcome = (p: Promise<{ rows: unknown[] }>) => p.then((r) => r.rows as unknown, (e: Error) => (BUSY.test(e.message) ? "busy" : e.message));
const done = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => (BUSY.test(e.message) ? "busy" : e.message));

interface SceneOptions {
  split: boolean;
  begin?: "BEGIN" | "BEGIN IMMEDIATE";
  clientFaults?: ClientFaults;
  faults?: Faults;
}

/** 表 a の 30 行。X は token のいちばん大きい行、Y はいちばん小さい行で、X の slot の境目から後ろを動かしても、Y は動かない。 */
async function scene(o: SceneOptions) {
  const c = new SimCluster({ shards: 1, ...(o.clientFaults ? { clientFaults: o.clientFaults } : {}), ...(o.faults ? { faults: o.faults } : {}) });
  const admin = new Db(c);
  await admin.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await admin.query(`INSERT INTO a VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
  await c.settle();
  const ids = Array.from({ length: ROWS }, (_v, i) => i + 1).sort((a, b) => token(a) - token(b));
  const X = ids.at(-1)!;
  const Y = ids[0]!;
  const cut = Math.floor(token(X) / SUBSLOTS) * SUBSLOTS;
  if (token(Y) >= cut) throw new Error("the scene needs a row Y below X's slot");
  const range = { start: cut, end: regionsOf((await c.catalog()).routing, "s0").find((x) => token(X) >= x.start && token(X) < x.end)!.end };
  // Z: 動く範囲の、ない行 (グループに行もロックもないので、X のグループと同じ pull では運ばれない)。
  const Z = Array.from({ length: 400 }, (_v, i) => ROWS + 1 + i).find((z) => token(z) >= range.start && token(z) < range.end)!;
  const L = new Db(c, { retries: 0 });
  await L.query(o.begin ?? "BEGIN IMMEDIATE");
  let t0: number | null = null;
  /** L の文。L の最初の文の時刻を t0 にする (取引の lease は、そこで始まる)。 */
  const l = (sql: string, params: unknown[] = []) => {
    t0 ??= c.runtime.now();
    return L.query(sql, params as never[]);
  };
  const until = async (ms: number) => {
    const left = t0! + ms - c.runtime.now();
    if (left > 0) await c.sleep(left);
  };
  const at = () => c.runtime.now() - t0!;
  /** W: 別の接続の autocommit の書き込み。終わった時刻 (t0 から) を記録する。 */
  const writeX = (sql = "UPDATE a SET v = v * 10 WHERE id = ?") => {
    const r = { outcome: undefined as string | undefined, at: -1 };
    const finished = done(new Db(c).query(sql, [X])).then((x) => {
      r.outcome = x;
      r.at = at();
      return r;
    });
    return { r, finished };
  };
  /**
   * X の範囲を s1 へ分割する (分割しない置き場所では何もしない)。during があれば、分割する置き場所では、s0 の pull の応答を止めている間に
   * 走らせてから通す。分割しない置き場所では、そのまま走らせる。
   */
  const move = async (during?: () => Promise<void>) => {
    if (!o.split) {
      await during?.();
      return;
    }
    if (!during) {
      await split(c, "s0", "s1", { range });
      return;
    }
    let release!: () => void;
    const held = new Promise<void>((r) => (release = r));
    let holding = true;
    let caught = false;
    // X のグループを運ぶ pull の応答だけを止める。文 (Z の読み) が、動く範囲のほかのグループを名指しで引き取る pull は通す。
    c.net.reply = (m) => {
      if (!holding || m.method !== "pull" || m.to !== "s0" || !(m.req as { want: PieceWant[] }).want.some((w) => w.g === key(X))) return undefined;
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
  const valueOfX = async () => ((await new Db(c).query("SELECT v FROM a WHERE id = ?", [X])).rows[0] as { v: number }).v;
  return { c, X, Y, Z, l, until, at, writeX, move, valueOfX };
}

/**
 * askTest (m23o_green。赤は m23o_red_own と m23o_red_since_now)。L は X をロックを取って読み、1 秒に、読んだ値から X を書く (ORM の
 * read-modify-write)。lease (7.5 秒) が切れた後、7.6 秒に W が X を親で書く (待たない)。その後に範囲が動き、L が COMMIT する。どの置き場所
 * でも、COMMIT は、ロックを取った後の W を見つけて競合になる。分割した置き場所では、新しい持ち主 s1 が、窓のうち受け持ち始める前の部分を
 * s0 に尋ねて見つける。
 */
export async function askAfterLeaseEnds(o: SceneOptions) {
  const s = await scene(o);
  const first = ((await s.l("SELECT v FROM a WHERE id = ?", [s.X])).rows[0] as { v: number }).v;
  await s.until(1000);
  await s.l("UPDATE a SET v = ? WHERE id = ?", [first + 1, s.X]);
  await s.until(7600);
  const w = s.writeX();
  await w.finished;
  await s.move();
  const commit = await done(s.l("COMMIT"));
  return { w: w.r.outcome, wWaited: w.r.at > 7700, commit, x: await s.valueOfX(), first };
}

/**
 * sinceTest (m23o_green。赤は m23o_red_since_t)。L の最初の文は Y の読みで、取引の T を決める。その後に W が X を書き (L は X のロックを
 * まだ持たないので、待たない)、1 秒に L が X をロックを取って読む (W の後の値を読む。since は W の後)。範囲が動き、L が COMMIT する。どの
 * 置き場所でも確定する。窓を T から始めると、ロックを取る前の W を競合に数える。
 */
export async function writeBeforeLockedRead(o: SceneOptions) {
  const s = await scene(o);
  await s.l("SELECT v FROM a WHERE id = ?", [s.Y]);
  const w = s.writeX();
  await w.finished;
  await s.until(1000);
  const read = await outcome(s.l("SELECT v FROM a WHERE id = ?", [s.X]));
  await s.move();
  const commit = await done(s.l("COMMIT"));
  return { w: w.r.outcome, read, commit };
}

/**
 * retakeTest (m23o_green。赤は m23o_red_trust_lock)。L は X をロックを取って読み、1 秒に、読んだ値から X を書く。lease が切れた後、7.6 秒に
 * W が X を書く (待たない)。L は X を読み直し (ロックを取り直す)、範囲が動き (取り直したロックが運ばれる)、L が COMMIT する。どの置き場所
 * でも、COMMIT は、最初の読みの後の W を見つけて競合になる。
 */
export async function retakenLock(o: SceneOptions) {
  const s = await scene(o);
  const first = ((await s.l("SELECT v FROM a WHERE id = ?", [s.X])).rows[0] as { v: number }).v;
  await s.until(1000);
  await s.l("UPDATE a SET v = ? WHERE id = ?", [first + 1, s.X]);
  await s.until(7600);
  const w = s.writeX();
  await w.finished;
  const again = await outcome(s.l("SELECT v FROM a WHERE id = ?", [s.X]));
  await s.move();
  const commit = await done(s.l("COMMIT"));
  return { w: w.r.outcome, again, commit, x: await s.valueOfX(), first };
}

/**
 * idleTest (m23o_green。赤は m23o_red_need_lock)。L は X をロックを取って読み、放っておかれる。lease が切れた後、7.6 秒に範囲が動き (ロックは
 * もう切れているので、運ばれない)、L が COMMIT する。誰も X を書いていないので、どの置き場所でも確定する。
 */
export async function idleCommit(o: SceneOptions) {
  const s = await scene(o);
  await s.l("SELECT v FROM a WHERE id = ?", [s.X]);
  await s.until(7600);
  await s.move();
  return { commit: await done(s.l("COMMIT")) };
}

/**
 * renewLostTest (m23o_green。赤は m23o_red_replace_targets)。L (SQL の BEGIN) は X を書いて X のロックを取る。範囲の分割を始め、s0 の pull の
 * 応答を止めている間に、L が、動く範囲のない行 Z を読む (s0 は範囲を断り、L は範囲表を取り替える。Z の読みはロックを取らない)。3 秒に、
 * L が Y を読む (lease を 10.5 秒まで延ばす)。応答を通し、7.6 秒に W が X を書く。W は、L の COMMIT (9 秒) まで待つ。延長は、ロックを
 * 取った s0 へ行き、s0 が、ロックを運んだ s1 へ転送する。s1 は、ロックより先に届いた転送として覚え、届いたロックに当てる。
 */
export async function renewedWhileInFlight(o: SceneOptions) {
  const s = await scene({ ...o, begin: "BEGIN" });
  await s.l("UPDATE a SET v = v + 1 WHERE id = ?", [s.X]);
  let z: unknown;
  let y: unknown;
  await s.move(async () => {
    z = await outcome(s.l("SELECT v FROM a WHERE id = ?", [s.Z]));
    await s.until(3000);
    y = await outcome(s.l("SELECT v FROM a WHERE id = ?", [s.Y]));
  });
  await s.until(7600);
  const w = s.writeX();
  await s.until(9000);
  const commit = await done(s.l("COMMIT"));
  await w.finished;
  return { z, y, commit, w: w.r.outcome, wWaitedForCommit: w.r.at >= 9000, x: await s.valueOfX() };
}

describe("the new owner checks a rehomed locked read from its since, and asks the former owner about the part before it took over (M23o's CHECK = 1)", () => {
  it("askTest: finds a write made on the former owner after the lease ended, on both placements", async () => {
    for (const split of [false, true]) {
      const r = await askAfterLeaseEnds({ split });
      expect({ split, ...r }).toEqual({ split, w: "ok", wWaited: false, commit: "busy", x: r.first * 10, first: r.first });
    }
  });
  it("m23o_red_own, put back with prepareAlone: the new owner checks its own records only and the transaction overwrites W", async () => {
    const r = await askAfterLeaseEnds({ split: true, faults: { prepareAlone: true } });
    expect(r).toMatchObject({ w: "ok", commit: "ok", x: r.first + 1 });
  });
  it("sinceTest: does not count a write made before the locked read, on both placements", async () => {
    for (const split of [false, true]) {
      const r = await writeBeforeLockedRead({ split });
      expect({ split, ...r }).toMatchObject({ split, w: "ok", commit: "ok" });
    }
  });
  it("m23o_red_since_t, put back with dropSinceOnRehome: the rehomed span is checked from T and the write before the lock is a conflict", async () => {
    const r = await writeBeforeLockedRead({ split: true, clientFaults: { dropSinceOnRehome: true } });
    expect(r.commit).toBe("busy");
  });
  it("retakeTest: finds the write after the first read although the retaken lock came with the move, on both placements", async () => {
    for (const split of [false, true]) {
      const r = await retakenLock({ split });
      // 読み直しは、取引の書き込み (1 秒) を見る。
      expect({ split, ...r }).toEqual({ split, w: "ok", again: [{ v: r.first + 1 }], commit: "busy", x: r.first * 10, first: r.first });
    }
  });
  it("m23o_red_trust_lock, put back with trustCarriedLock: the new owner trusts the carried lock and the transaction overwrites W", async () => {
    const r = await retakenLock({ split: true, faults: { trustCarriedLock: true } });
    expect(r).toMatchObject({ w: "ok", commit: "ok", x: r.first + 1 });
  });
  it("idleTest: commits an idle transaction whose lease ended before the move, with no carried lock, on both placements", async () => {
    for (const split of [false, true]) expect({ split, ...(await idleCommit({ split })) }).toEqual({ split, commit: "ok" });
  });
  it("m23o_red_need_lock, put back with requireCarriedLock: the moved placement alone refuses the idle transaction", async () => {
    expect(await idleCommit({ split: true, faults: { requireCarriedLock: true } })).toEqual({ commit: "busy" });
  });
});

describe("renewals keep going to the shard that took the lock after the routing table is swapped (M23o's TARGETS = 0)", () => {
  it("renewLostTest: W waits for the COMMIT on both placements", async () => {
    for (const split of [false, true]) {
      const r = await renewedWhileInFlight({ split });
      expect({ split, ...r }).toMatchObject({ split, z: [], y: [{ v: expect.any(Number) }], commit: "ok", w: "ok", wWaitedForCommit: true });
    }
  });
  it("m23o_red_replace_targets, put back with replaceParentInLockShards: the renewal reaches the child as a direct request and the carried lock ends with the first lease", async () => {
    const r = await renewedWhileInFlight({ split: true, clientFaults: { replaceParentInLockShards: true } });
    expect(r.wWaitedForCommit).toBe(false);
  });
});
