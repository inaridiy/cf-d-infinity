// 終わった取引の行ロックが、どのシャードにも残っていないことの判定 (不変条件 F と規則 4。問題 69、75、76 を見つけた判定)。
//
// 性質。取引が終わった (COMMIT に答えた、ROLLBACK に答えた) 後、その取引の飛んでいる要求が全部届けば、どのシャードにも、その取引の
// 生きている行ロックはない。SQLite では、COMMIT した接続のロックは残らない。残ったロックは、lease の期限 (最後の文から 5 秒から 7.5 秒)
// まで、別の接続の書き込みを待たせる。
//
// 見方。静止した状態の判定 (test/invariants.ts の quiescentProblems) は、時計を 60 秒より先へ進めてから見るので、期限で切れるロックは
// 見えない。ここでは、時計を進めずに、実行の途中で見る。網の観測者 (SimNet.watchers) が、取引の終わりと、その取引の ID を運ぶ要求の
// 数を数え、終わった取引の要求が 1 つも飛んでいなくなった最初の出来事で、全部のシャードのロックの表を読む。観測者は同期で呼ばれ、待たず、
// 乱数も引かず、要求も送らないので、同じ seed の RPC の列は、判定を付けても変わらない (test/lock-leaks.test.ts が確かめる)。
//
// 取引の終わりは、Worker の側から見たものである。
//   commit  Worker の commit か commitLocal に、シャードが ok と答えた (COMMIT の答え)。2PC の phase 2 は、答えの後に anchor が送る。
//           anchor が「確定したが、まだ配り終えていない」と保存している間 (__txn の done = 0) は、終わりの配達の途中として待つ。
//   unlock  Worker が unlock を送り、全部に答えが返った (ROLLBACK、失敗した COMMIT、捨てられた接続)。
// 取引は、行ロックの ID (lockIdOf。2PC のやり直しの `#n` を除いたもの) で数える。中止された試みは、終わりではない。
//
// 見つけたロックの分け方 (上から順に当てる)。
//   "lost end message"   その取引の unlock (Worker のものか、転送) が失敗した (落とされた、宛先が再起動した)。届かなかった先のロックは
//                        lease の期限で切れる、と決めてある (kernel.ts の「取引の終わり」の RETRY)。例外として数える。finalize と abort の
//                        失敗は、送り直されるので、例外にしない。2PC で確定した取引 (Worker は unlock を送らない) の、確定の適用からの
//                        転送の失敗も、finalize ごと送り直されるので、例外にしない (欠陥のスイッチ finalizeForwardUnchecked を、ここで
//                        見つける)。
//   "outcome unknown"    Worker の commit が、答えのないまま失敗した。結果の分からない取引で、Worker は unlock を送るが、確定していれば
//                        phase 2 が後から来る。例外として数える。
//   "txn id reused"      終わった後に、同じ ID の文が来た (baton の 2 つの続き。M17)。別の続きのロックなので、数えるだけにする。
//   "carried after commit"    COMMIT が ok で終わり (unlock は送っていない)、残ったロックは、取引が書いていない行のもので、いまのシャードへ
//                        pull で運ばれたもの。確定の適用が、運んだロックへ終わりを伝えない形 (問題 69。2026-11-24 に直した。
//                        test/carried-lock-outlives-commit.test.ts)。
//   "relocked after restart"  取引が終わった後に、取引が書いた行のロックが、運ばれずに現れ、そのシャードは取引の間に再起動している。
//                        再起動の後に届いた前の試みの abort が、intent の行のロックを、終わった取引に与え直す形 (問題 76。直した。
//                        test/ended-transaction-relocked-after-restart.test.ts)。
//   "relocked after move"     取引が書いた行のロックが、運ばれずに現れ、そのシャードは、取引の intent を pull で受け取っている。遅れた abort が、
//                        intent を運んだ先で、終わった取引に与え直す形 (問題 75。直した。test/moved-intent-relocked-after-end.test.ts)。
//   "leak"               上のどれでもない。
// 例外と決めてある 3 つのほかは、どれも伏せない (3 つの形は、直した欠陥の名前として残す。欠陥のスイッチを入れた実行が、どの形に当たったかを
// 言うのに使う)。
import { lockIdOf, type ShardKernel } from "../src/shard/kernel";
import type { Rpc, SimCluster } from "./sim";

export type LeakClass = "carried after commit" | "relocked after restart" | "relocked after move" | "leak" | "lost end message" | "outcome unknown" | "txn id reused";
/**
 * 既定の実行で伏せて数える、番号のある未解決の形。OPEN=1 では伏せない。いまは、ない (問題 69、75、76 は、取引の終わりの入口を 1 つに
 * する変更で直した。docs/design-refresh-across-move.md の不変条件 F、モデル M23r)。
 */
export const KNOWN_OPEN: ReadonlySet<LeakClass> = new Set<LeakClass>([]);
/** 例外と決めてある形 (欠陥ではない。数えるだけ)。 */
export const DOCUMENTED: ReadonlySet<LeakClass> = new Set<LeakClass>(["lost end message", "outcome unknown", "txn id reused"]);

export interface LockLeak {
  cls: LeakClass;
  txn: string;
  shard: string;
  table: string;
  pk: string;
  endedBy: "commit" | "unlock";
  /** 取引が終わった時刻と、ロックを見つけた時刻、ロックの lease の期限 (どれも ms。期限は、持っているシャードの時計)。 */
  endedAt: number;
  seenAt: number;
  until: number;
  /** 運ばれてきたロックか、取引が書いた行か、取引の間に再起動したシャード。 */
  carried: boolean;
  written: boolean;
  restarts: string[];
  message: string;
}

export interface LeakReport {
  /** 終わりを見た取引の数と、そのうち行ロックを運ばれた取引の数 (判定が空回りしていないかを見る)。 */
  ended: number;
  endedWithCarry: number;
  scans: number;
  leaks: LockLeak[];
}

interface Rec {
  first: number;
  open: number;
  ended?: { by: "commit" | "unlock"; at: number };
  commitOk: boolean;
  /** ok と答えた COMMIT が 2PC だった (anchor が、finalize を、届くまで送り直す)。 */
  twoPhaseOk: boolean;
  commitFailed: boolean;
  unlockSent: boolean;
  unlockOpen: number;
  reused: boolean;
  lost: string[];
  writes: Set<string>;
  /** シャードごとの、pull の応答で運ばれてきたロックの鍵。 */
  carried: Map<string, Set<string>>;
  /** シャードごとの、pull の応答で運ばれてきた intent の行の鍵。 */
  intents: Map<string, Set<string>>;
  due?: number;
  seen: Set<string>;
  /** 行ごとの、最初に見つけたときの分け方。残ったロックは、その後の移動で運ばれ続けるので、運ばれた先で見つけたものも、同じ分け方にする。 */
  firstClass: Map<string, LeakClass>;
  /** この取引の要求と、運ばれた intent とロックの記録 (新しいものから TRAIL 個)。見つけたものの説明に使う。 */
  trail: string[];
}

const TRAIL = 80;

/** 終わりの後、ロックの表を読むまでの猶予 (仮想の時刻、ms)。lease (5 秒から) より十分に短い。 */
const GRACE_MS = 20;
/**
 * 失われると、終わりが届かないままになる要求。unlock だけである (Worker は送り直さない。転送の失敗も、要求を失敗させない)。finalize は、
 * anchor が届くまで送り直し (届くまでは __txn の done = 0 で、上の「配達の途中」に当たる)、abort は、参加者が anchor に尋ねて決着させる
 * ので、失敗しても、例外にしない。
 */
const END_METHODS = new Set(["unlock"]);
const lockKey = (table: string, pk: string) => `${table}\0${pk}`;

type Peeked = { locks: Map<string, { txn: string }>; leases: Map<string, { until: number }>; deps: { clock: { now(): number } } };
const kernelOf = (c: SimCluster, id: string) => (c.cores.get(id) as unknown as { k: ShardKernel }).k as unknown as Peeked;

/** 要求が運ぶ取引の ID (行ロックの ID)。文の要求は、行ロックの持ち主 (lock) が運ぶ。 */
function txnOf(req: unknown): string | undefined {
  if (req === null || typeof req !== "object") return undefined;
  const r = req as { txn?: unknown; lock?: { txn?: unknown } };
  const txn = typeof r.txn === "string" ? r.txn : typeof r.lock?.txn === "string" ? r.lock.txn : undefined;
  return txn === undefined ? undefined : lockIdOf(txn);
}

/** pull の応答が運ぶ行ロック (piece ごとの locks)。 */
function carriedIn(out: unknown, depth = 0): { table: string; pk: string; txn: string }[] {
  if (out === null || typeof out !== "object" || depth > 3) return [];
  if (Array.isArray(out)) return out.flatMap((x) => carriedIn(x, depth + 1));
  const o = out as Record<string, unknown>;
  const here = Array.isArray(o.locks) ? (o.locks as { table: string; pk: string; txn: string }[]).filter((l) => typeof l?.txn === "string") : [];
  return [...here, ...(Array.isArray(o.pieces) ? carriedIn(o.pieces, depth + 1) : [])];
}

/** pull の応答が運ぶ intent (piece ごとの intents)。 */
function intentsIn(out: unknown, depth = 0): { txn: string; tbl: string; pk: string }[] {
  if (out === null || typeof out !== "object" || depth > 3) return [];
  if (Array.isArray(out)) return out.flatMap((x) => intentsIn(x, depth + 1));
  const o = out as Record<string, unknown>;
  const here = Array.isArray(o.intents) ? (o.intents as { txn: string; tbl: string; pk: string }[]).filter((i) => typeof i?.txn === "string") : [];
  return [...here, ...(Array.isArray(o.pieces) ? intentsIn(o.pieces, depth + 1) : [])];
}

export class LockLeakWatch {
  private recs = new Map<string, Rec>();
  private dues = new Set<string>();
  private found: LockLeak[] = [];
  private scans = 0;

  constructor(private c: SimCluster) {
    c.net.watchers.push({ sent: (m) => this.sent(m), answered: (m, out) => this.answered(m, out), closed: (m, ok) => this.closed(m, ok) });
  }

  private rec(id: string): Rec {
    let r = this.recs.get(id);
    if (!r) {
      r = { first: this.c.time, open: 0, commitOk: false, twoPhaseOk: false, commitFailed: false, unlockSent: false, unlockOpen: 0, reused: false, lost: [], writes: new Set(), carried: new Map(), intents: new Map(), seen: new Set(), firstClass: new Map(), trail: [] };
      this.recs.set(id, r);
    }
    return r;
  }

  private note(r: Rec, what: string): void {
    r.trail.push(`${this.c.time} ${what}`);
    if (r.trail.length > TRAIL) r.trail.shift();
  }

  private sent(m: Rpc): void {
    const id = txnOf(m.req);
    if (id === undefined) return;
    const r = this.rec(id);
    r.open++;
    const q = m.req as { txn?: string; via?: { epoch: number }; pieces?: unknown[] };
    this.note(r, `${m.from} -> ${m.to} ${m.method}${q.txn?.includes("#") ? ` ${q.txn.slice(q.txn.indexOf("#"))}` : ""}${q.via ? ` via ${q.via.epoch}` : ""}${q.pieces ? " (forwarded with pieces)" : ""}`);
    if (m.from !== "client") return;
    if (m.method === "unlock") {
      r.unlockSent = true;
      r.unlockOpen++;
      return;
    }
    // 終わった後に、同じ ID の文か確定が来た: 同じ取引の ID を持つ別の続き (M17)。
    if (r.ended) r.reused = true;
    const req = m.req as { writes?: { table: string; pk: string }[]; participants?: { writes: { table: string; pk: string }[] }[] };
    for (const w of [...(req.writes ?? []), ...(req.participants ?? []).flatMap((p) => p.writes)]) r.writes.add(lockKey(w.table, w.pk));
  }

  private answered(m: Rpc, out: unknown): void {
    if (m.method === "pull") {
      for (const lk of carriedIn(out)) {
        const id = lockIdOf(lk.txn);
        const r = this.rec(id);
        const at = r.carried.get(m.from) ?? new Set<string>();
        at.add(lockKey(lk.table, lk.pk));
        r.carried.set(m.from, at);
        this.note(r, `${m.to} => ${m.from} pull answer carries the lock on ${lk.table} ${lk.pk}`);
        // 終わった取引のロックが、いま運ばれた (応答は飛んでいる)。届いた後に、もう一度見る。
        if (r.ended) this.schedule(id, r);
      }
      for (const i of intentsIn(out)) {
        const id = lockIdOf(i.txn);
        const r = this.rec(id);
        const at = r.intents.get(m.from) ?? new Set<string>();
        at.add(lockKey(i.tbl, i.pk));
        r.intents.set(m.from, at);
        this.note(r, `${m.to} => ${m.from} pull answer carries the intent of ${i.txn.slice(id.length)} on ${i.tbl} ${i.pk}`);
        // 終わった取引の intent が、いま運ばれた。遅れた abort が、運んだ先で与え直すことがある。届いた後に、もう一度見る。
        if (r.ended) this.schedule(id, r);
      }
      return;
    }
    if (m.from !== "client" || (m.method !== "commit" && m.method !== "commitLocal")) return;
    const id = txnOf(m.req);
    if (id === undefined) return;
    this.note(this.rec(id), `${m.to} answered ${m.method}: ${JSON.stringify(out).slice(0, 160)}`);
    if ((out as { ok?: boolean } | undefined)?.ok !== true) return;
    const r = this.rec(id);
    r.commitOk = true;
    if (m.method === "commit") r.twoPhaseOk = true;
    r.ended ??= { by: "commit", at: this.c.time };
    this.schedule(id, r);
  }

  private closed(m: Rpc, ok: boolean): void {
    const id = txnOf(m.req);
    if (id !== undefined) {
      const r = this.rec(id);
      r.open--;
      if (!ok) this.note(r, `${m.from} -> ${m.to} ${m.method} failed`);
      if (!ok && END_METHODS.has(m.method)) r.lost.push(`${m.method} ${m.from} -> ${m.to}`);
      if (m.from === "client") {
        if (!ok && (m.method === "commit" || m.method === "commitLocal")) r.commitFailed = true;
        if (m.method === "unlock" && --r.unlockOpen === 0) {
          r.ended ??= { by: "unlock", at: this.c.time };
          this.schedule(id, r);
        }
      }
    }
    this.poll(false);
  }

  private schedule(id: string, r: Rec): void {
    r.due = this.c.time + GRACE_MS;
    this.dues.add(id);
  }

  /** 見る時刻の来た、要求の飛んでいない取引のロックを探す。last は、実行の終わり (猶予を待たない)。 */
  private poll(last: boolean): void {
    if (this.dues.size === 0) return;
    const now = this.c.time;
    const ready = new Set<string>();
    for (const id of this.dues) {
      const r = this.recs.get(id)!;
      if (r.open === 0 && (last || r.due! <= now)) ready.add(id);
    }
    if (ready.size === 0) return;
    this.scans++;
    const hits: { id: string; shard: string; key: string; until: number }[] = [];
    for (const [shard] of this.c.cores) {
      const k = kernelOf(this.c, shard);
      for (const [key, l] of k.locks) {
        if (!ready.has(l.txn)) continue;
        const until = k.leases.get(l.txn)?.until ?? 0;
        // シャードの時計は、終わった取引のロックを持つシャードでだけ読む。試験の時計のずれ (skewMs) は、シャードの時計を初めて読んだときに
        // 乱数から決まるものがあり (elle-sim、history)、まだ時計を読んでいないシャードで読むと、乱数の列がずれて、実行が変わる。
        // ロックを与えたシャードは、もう時計を読んでいる。
        if (until > k.deps.clock.now()) hits.push({ id: l.txn, shard, key, until });
      }
    }
    // anchor が、確定をまだ配り終えていない取引 (終わりの配達の途中) は、配り終えてから見る。
    const pending = hits.length > 0 ? this.pendingPhase2(new Set(hits.map((h) => h.id))) : new Set<string>();
    for (const id of ready) {
      const r = this.recs.get(id)!;
      if (pending.has(id) && !last) r.due = now + GRACE_MS;
      else {
        this.dues.delete(id);
        r.due = undefined;
      }
    }
    for (const h of hits) if (!pending.has(h.id)) this.report(h.id, h.shard, h.key, h.until);
  }

  /** 確定を保存したが、まだ配り終えていない (__txn の done = 0) 取引。 */
  private pendingPhase2(ids: Set<string>): Set<string> {
    const out = new Set<string>();
    for (const b of this.c.backends.values()) {
      let rows: { txn?: unknown }[];
      try {
        rows = b.exec(`SELECT txn FROM __txn WHERE status = 'committed' AND done = 0`);
      } catch {
        continue; // 再起動で取り替えられた backend
      }
      for (const row of rows) {
        const id = lockIdOf(row.txn as string);
        if (ids.has(id)) out.add(id);
      }
    }
    return out;
  }

  private report(id: string, shard: string, key: string, until: number): void {
    const r = this.recs.get(id)!;
    if (r.seen.has(`${shard}\0${key}`)) return;
    r.seen.add(`${shard}\0${key}`);
    const cut = key.indexOf("\0");
    const carried = r.carried.get(shard)?.has(key) ?? false;
    const written = r.writes.has(key);
    // 2PC で確定し、Worker が unlock を送っていない取引の終わりは、finalize が運ぶ。その転送の失敗は、finalize の失敗として送り直される
    // ので、例外にしない。
    const retried = r.twoPhaseOk && !r.unlockSent;
    const fresh: LeakClass =
      r.lost.length > 0 && !retried ? "lost end message"
      : r.commitFailed && !r.commitOk ? "outcome unknown"
      : r.reused ? "txn id reused"
      : r.commitOk && !r.unlockSent && carried && !written ? "carried after commit"
      : !carried && written && this.c.restartLog.some((x) => x.id === shard && x.at >= r.first) ? "relocked after restart"
      : !carried && (r.intents.get(shard)?.has(key) ?? false) ? "relocked after move"
      : "leak";
    // 残ったロックが、その後の移動で運ばれた先 (運ばれてきた、同じ行のロック) は、最初に見つけたときの分け方のままにする。
    const cls = carried ? (r.firstClass.get(key) ?? fresh) : fresh;
    if (!r.firstClass.has(key)) r.firstClass.set(key, cls);
    const now = this.c.time;
    const restarts = this.c.restartLog.filter((x) => x.at >= r.first).map((x) => `${x.id}@${x.at}`);
    this.found.push({
      cls, txn: id, shard, table: key.slice(0, cut), pk: key.slice(cut + 1), endedBy: r.ended!.by, endedAt: r.ended!.at, seenAt: now, until, carried, written, restarts,
      message:
        `${cls}: shard ${shard} holds a live row lock of transaction ${id} on ${key.slice(0, cut)} ${key.slice(cut + 1)} ${now - r.ended!.at} ms after the transaction ended ` +
        `(${r.ended!.by}${r.commitOk ? ", COMMIT ok" : ""}${r.unlockSent ? ", unlock sent" : ""}); the lock ${carried ? "was carried here by a move" : "was not carried"}, ` +
        `the row ${written ? "was" : "was not"} written by the transaction, the lease has ${until - kernelOf(this.c, shard).deps.clock.now()} ms left` +
        `${r.lost.length ? `; lost: ${r.lost.join(", ")}` : ""}${restarts.length ? `; restarts since it began: ${restarts.slice(0, 6).join(" ")}` : ""}` +
        `${process.env.LEAK_TRACE ? `\n  ${r.trail.join("\n  ")}` : ""}`,
    });
  }

  /**
   * 実行の終わりに呼ぶ (飛んでいる要求を届けた後。時計は進めない)。まだ見ていない終わった取引を見て、見つけたものを返す。
   * 要求がまだ飛んでいる取引と、anchor がまだ配り終えていない取引は、見ない。
   */
  finish(): LeakReport {
    for (const [id, r] of this.recs) if (r.ended) this.dues.add(id);
    this.poll(true);
    const ended = [...this.recs.values()].filter((r) => r.ended);
    return { ended: ended.length, endedWithCarry: ended.filter((r) => r.carried.size > 0).length, scans: this.scans, leaks: this.found };
  }
}

export const watchLockLeaks = (c: SimCluster): LockLeakWatch => new LockLeakWatch(c);

const OPEN = Boolean(process.env.OPEN);
/** 伏せない漏れ (例外と決めてある形を除く。番号のある未解決の形 (KNOWN_OPEN) があれば、既定では除き、OPEN=1 では残す)。 */
export const unmaskedLeaks = (r: LeakReport): LockLeak[] => r.leaks.filter((l) => !DOCUMENTED.has(l.cls) && (OPEN || !KNOWN_OPEN.has(l.cls)));
export const countLeaks = (r: LeakReport): Record<string, number> => {
  const out: Record<string, number> = {};
  for (const l of r.leaks) out[l.cls] = (out[l.cls] ?? 0) + 1;
  return out;
};
