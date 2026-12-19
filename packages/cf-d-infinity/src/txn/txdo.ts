import { ConflictError, NotOwnerError } from "../errors";
import { compareHlc, DEFAULT_MAX_CLOCK_OFFSET_MS, encodeHlc, type HlcBytes } from "../hlc";
import type { MetaRpc } from "../meta/meta-kernel";
import type { Runtime } from "../runtime";
import { COMMIT_RETRY_BUDGET_MS, type Decision, type RegionRpc } from "../region/region-kernel";
import type { SqliteKvBackend } from "../storage/backend";
import { drainPool, MAX_REGION_CONCURRENCY } from "./fan-out";

const HLC_ZERO: HlcBytes = encodeHlc(0, 0);

export interface TxFaults {
  asyncFinalize?: boolean;
  gcBeforeAck?: boolean;
  /** Q2c: commitAndFinalize の応答返却前に tx_records を即時消去する。 */
  forgetInsideCommitAndFinalize?: boolean;
  /** Q2c: 未登録 (!row) の commitAndFinalize で期限超過を検査しない。 */
  commitIgnoresExpiry?: boolean;
  /** Q2c: aborted 墓標を期限＋再送猶予前に GC する。 */
  gcAbortTombstoneEarly?: boolean;
  /** Q2c: inquireOrAbortExpired で TxDO 自身の時計でなく呼出側時計を信用し、墓標を残さず abort を返す。 */
  trustCallerClock?: boolean;
  /** Q2c: TxDO の単調時計 (persisted max_now_ms) を使わず生 runtime.now() を使う。 */
  nonMonotonicTxClock?: boolean;
}
export interface CommitAndFinalizeRequest {
  readonly txId: string;
  readonly readTs: HlcBytes;
  readonly commitTs: HlcBytes;
  readonly participants: readonly string[];
  readonly expiresAtMs: number;
  /** 前回確定応答を受領済みの同一ストライプ取引 ID を相乗りで回収する (0 RTT ピギーバック forget)。 */
  readonly forgetTxIds?: readonly string[];
}
export interface InquireOptions {
  readonly expiresAtMs?: number;
  readonly abort?: boolean;
}
type Outcome =
  | { state: "committed"; commitTs: HlcBytes; participants: string[] }
  | { state: "aborted"; participants: string[] };
export type Inquiry = Outcome | { state: "open" } | { state: "unknown" };
interface TxAlarm {
  runtime: Runtime;
  /** 期限の来た取引の決定を全参加者へ配る。記録は消さない (gcDecidedTxns)。 */
  finalize(txId: string): void;
}

type TxMethod = "register" | "decideCommit" | "decideAbort" | "inquireOrAbortExpired" | "forget";
export type TxRpc = {
  [K in TxMethod]: (...args: Parameters<TxDO[K]>) => Promise<ReturnType<TxDO[K]>>;
} & {
  driveFinalize(txId: string, replyToClient?: boolean): Promise<void>;
  commitAndFinalize(req: CommitAndFinalizeRequest): Promise<HlcBytes>;
};

// 適用後に応答だけを失った RPC は同じ ID のまま再送する。
export class ResponseLost extends Error {}
export async function deliver<T>(send: () => Promise<T>): Promise<T> {
  for (;;) {
    try {
      return await send();
    } catch (e) {
      if (!(e instanceof ResponseLost)) throw e;
    }
  }
}

/** 決定を分けて持つ TxDO の数。稼働中のクラスタでは変えない。 */
export const DEFAULT_TX_STRIPES = 64;
/**
 * txId の決定を持つ TxDO の番号。どの参加者も txId だけから同じ宛先を計算できるので、予約に宛先を書き残さなくてよい。
 * 数を変えると、決定済みの取引を尋ねられた別の TxDO が記録なし (= 中止) と答えてしまう。
 */
export function txStripeIndex(txId: string, stripes = DEFAULT_TX_STRIPES): number {
  if (!Number.isSafeInteger(stripes) || stripes < 1) throw RangeError("txStripes");
  // FNV-1a
  let h = 0x811c9dc5;
  for (let i = 0; i < txId.length; i++) h = Math.imul(h ^ txId.charCodeAt(i), 0x01000193);
  return (h >>> 0) % stripes;
}

// tx_id ごとに移動しない決定を一つだけ持つ。ACK は決定と同じ SQLite に記録する。
// 取引は txStripeIndex で固定数の TxDO に分かれる。TxDO どうしは何も共有せず、再起動と復旧も互いに独立している。
export class TxDO {
  private readonly timers = new Map<string, unknown>();
  private maxNowMs = 0;

  constructor(
    private readonly db: SqliteKvBackend,
    readonly faults: TxFaults = {},
    private readonly alarm: TxAlarm,
  ) {
    db.transactionSync(() => {
      db.exec(`CREATE TABLE IF NOT EXISTS tx_meta(k TEXT PRIMARY KEY, v INTEGER NOT NULL)`);
      db.exec(`CREATE TABLE IF NOT EXISTS tx_records(tx_id TEXT PRIMARY KEY,read_ts BLOB NOT NULL,
        expires_at_ms INTEGER NOT NULL,state TEXT NOT NULL,commit_ts BLOB,ddl_pending INTEGER)`);
      db.exec(`CREATE TABLE IF NOT EXISTS participants(tx_id TEXT,region_id TEXT,acked INTEGER DEFAULT 0,
        PRIMARY KEY(tx_id,region_id))`);
      // 決定済みの記録は再送の期間だけ残るので、開いた取引はその中に埋もれる。期限を探すたびに全てを読まないようにする。
      db.exec("CREATE INDEX IF NOT EXISTS tx_records_open ON tx_records(expires_at_ms) WHERE state='open'");
      const saved = db.exec("SELECT v FROM tx_meta WHERE k='max_now_ms'")[0]?.v as number | undefined;
      if (saved !== undefined) this.maxNowMs = saved;
    });
  }

  /** 再起動・NTP 時計逆行を跨いで単調な TxDO 自身の現在時刻 (ms)。 */
  private txNow(rawNowMs = this.alarm.runtime.now()): number {
    if (this.faults.nonMonotonicTxClock) return rawNowMs;
    if (rawNowMs > this.maxNowMs) {
      this.maxNowMs = rawNowMs;
      this.db.exec("INSERT INTO tx_meta(k,v) VALUES('max_now_ms',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", rawNowMs);
    }
    return this.maxNowMs;
  }

  private record(txId: string) {
    return this.db.exec("SELECT * FROM tx_records WHERE tx_id=?", txId)[0];
  }
  private participants(txId: string, unacked = false) {
    return this.db
      .exec(
        `SELECT region_id FROM participants WHERE tx_id=? ${unacked ? "AND acked=0" : ""} ORDER BY region_id`,
        txId,
      )
      .map((row) => row.region_id as string);
  }

  /**
   * 取引と参加者を登録し、期限を予約する。同じ登録の再送は無害。DDL の取引は、同じ登録を新しい期限で送り直せば延ばせる。対話的な
   * 移行は MetaDO の予約を持ったまま長く続き、持ち主が消えたことは、延ばされなくなったことでしか分からない (Q9)。
   */
  register(txId: string, readTs: HlcBytes, participants: readonly string[], expiresAtMs: number, ddl = false) {
    const extended = this.db.transactionSync(() => {
      if (!participants.length) throw Error("missing participants");
      const old = this.record(txId);
      if (old) {
        if (
          old.state !== "open" ||
          compareHlc(readTs, old.read_ts as HlcBytes) !== 0 ||
          (!ddl && old.expires_at_ms !== expiresAtMs) ||
          old.ddl_pending !== (ddl ? 1 : null) ||
          JSON.stringify(this.participants(txId)) !== JSON.stringify([...participants].sort())
        ) {
          throw new ConflictError("different registration");
        }
        // 追い越された古い延長の再送で、期限を戻さない。
        if ((old.expires_at_ms as number) >= expiresAtMs) return false;
        this.db.exec("UPDATE tx_records SET expires_at_ms=? WHERE tx_id=?", expiresAtMs, txId);
        return true;
      }
      this.db.exec("INSERT INTO tx_records VALUES(?,?,?,'open',NULL,?)", txId, readTs, expiresAtMs, ddl ? 1 : null);
      for (const id of participants)
        this.db.exec("INSERT INTO participants(tx_id,region_id) VALUES(?,?)", txId, id);
      return false;
    });
    const { runtime } = this.alarm;
    if (extended && this.timers.has(txId)) {
      runtime.cancel(this.timers.get(txId));
      this.timers.delete(txId);
    }
    // 登録と参加者の永続化が成功してから一度だけ予約する。失われても照会と再起動で同じ決定に至る。
    this.scheduleExpiry(txId, expiresAtMs);
  }

  private scheduleExpiry(txId: string, expiresAtMs: number) {
    if (this.timers.has(txId)) return;
    const { runtime } = this.alarm;
    const timer = runtime.after(Math.max(0, expiresAtMs - runtime.now()), () => {
      this.timers.delete(txId);
      const decision = this.inquireOrAbortExpired(txId, runtime.now());
      if (decision.state !== "open") this.alarm.finalize(txId);
    });
    this.timers.set(txId, timer);
  }

  close() {
    for (const timer of this.timers.values()) this.alarm.runtime.cancel(timer);
    this.timers.clear();
  }

  /** 確定を決め、その時刻を返す。応答を失った再送にも、記録がある間は同じ時刻を返す。 */
  decideCommit(txId: string, commitTs: HlcBytes): HlcBytes {
    return this.db.transactionSync(() => {
      const row = this.record(txId);
      if (!row || row.state === "aborted") throw new ConflictError("transaction aborted");
      if (row.state === "committed") {
        if (compareHlc(row.commit_ts as HlcBytes, commitTs) !== 0)
          throw new ConflictError("different commit timestamp");
        return commitTs;
      }
      if (compareHlc(commitTs, row.read_ts as HlcBytes) <= 0) throw RangeError("invalid commit timestamp");
      this.db.exec("UPDATE tx_records SET state='committed',commit_ts=? WHERE tx_id=?", commitTs, txId);
      return commitTs;
    });
  }

  private inquire(txId: string, nowMs: number, opts?: InquireOptions): Inquiry {
    const row = this.record(txId);
    const forceAbort = opts?.abort === true || nowMs === Infinity;
    const readOnlyProbe = nowMs === -Infinity && !forceAbort;
    if (!row) {
      if (opts?.expiresAtMs === undefined) return { state: "aborted", participants: [] };
      const txClock = this.txNow();
      const clock = this.faults.trustCallerClock ? nowMs : txClock;
      if (!forceAbort && clock < opts.expiresAtMs) return { state: "unknown" };
      // 暗黙登録 2PC の期限切れ・Split Drain 強制中止は aborted 墓標を永続化して遅着 commitAndFinalize を永久に防ぐ (Q2c)。
      if (!(this.faults.trustCallerClock && !forceAbort && txClock < opts.expiresAtMs)) {
        this.db.exec(
          "INSERT OR IGNORE INTO tx_records VALUES(?,?,?,'aborted',NULL,NULL)",
          txId,
          HLC_ZERO,
          opts.expiresAtMs,
        );
      }
      return { state: "aborted", participants: [] };
    }
    if (row.state === "open") {
      if (readOnlyProbe) return { state: "open" };
      const clock = forceAbort ? Infinity : this.faults.trustCallerClock ? nowMs : this.txNow();
      if (clock < (row.expires_at_ms as number)) return { state: "open" };
      this.db.exec("UPDATE tx_records SET state='aborted' WHERE tx_id=?", txId);
    }
    const participants = this.participants(txId);
    return row.state === "committed"
      ? { state: "committed", commitTs: row.commit_ts as HlcBytes, participants }
      : { state: "aborted", participants };
  }
  decideAbort(txId: string, expiresAtMs?: number): Outcome {
    return this.inquireOrAbortExpired(
      txId,
      Infinity,
      expiresAtMs !== undefined ? { expiresAtMs, abort: true } : { abort: true },
    ) as Outcome;
  }
  inquireOrAbortExpired(txId: string, nowMs: number, opts?: InquireOptions): Inquiry {
    return this.db.transactionSync(() => this.inquire(txId, nowMs, opts));
  }

  /**
   * 3-RTT 2PC (Q2c): 暗黙登録・確定永続化・全参加者 finalize2pc 配達・前回確定分のピギーバック forget を 1 RPC にまとめる。
   * 自身の tx_records は応答返却前に消さず (応答喪失再送の冪等性保証)、次回同ストライプ呼び出しの forgetTxIds で回収する。
   */
  async commitAndFinalize(req: CommitAndFinalizeRequest, rpc: RegionRpc, meta: MetaRpc): Promise<HlcBytes> {
    // 期限超過で ConflictError を投げて transactionSync がロールバックしても、
    // 観測した現在時刻 max_now_ms は永続化しておく (Q2c: 再起動＋時計逆行後の再送を拒否し続ける)。
    const now = this.txNow();
    const { commitTs, hasParticipants } = this.db.transactionSync(() => {
      if (req.forgetTxIds?.length) {
        for (const id of req.forgetTxIds) {
          if (id !== req.txId) this.forgetInTx(id, true);
        }
      }
      const row = this.record(req.txId);
      if (row) {
        if (row.state === "aborted") throw new ConflictError("transaction aborted");
        if (row.state === "committed") {
          const existingTs = row.commit_ts as HlcBytes;
          if (compareHlc(existingTs, req.commitTs) !== 0) throw new ConflictError("different commit timestamp");
          return { commitTs: existingTs, hasParticipants: this.participants(req.txId, true).length > 0 };
        }
        if (compareHlc(req.commitTs, row.read_ts as HlcBytes) <= 0) throw RangeError("invalid commit timestamp");
        this.db.exec("UPDATE tx_records SET state='committed',commit_ts=? WHERE tx_id=?", req.commitTs, req.txId);
        return { commitTs: req.commitTs, hasParticipants: this.participants(req.txId, true).length > 0 };
      }
      if (!this.faults.commitIgnoresExpiry && now >= req.expiresAtMs) {
        throw new ConflictError("transaction lease expired");
      }
      if (!req.participants.length) throw Error("missing participants");
      if (compareHlc(req.commitTs, req.readTs) <= 0) throw RangeError("invalid commit timestamp");
      this.db.exec(
        "INSERT INTO tx_records VALUES(?,?,?,'committed',?,NULL)",
        req.txId,
        req.readTs,
        req.expiresAtMs,
        req.commitTs,
      );
      for (const regionId of req.participants) {
        this.db.exec("INSERT INTO participants(tx_id,region_id) VALUES(?,?)", req.txId, regionId);
      }
      return { commitTs: req.commitTs, hasParticipants: true };
    });

    if (hasParticipants && !this.faults.asyncFinalize) {
      await this.deliverDecisions([req.txId], rpc, meta);
    }
    if (this.faults.forgetInsideCommitAndFinalize) {
      this.db.transactionSync(() => this.erase(req.txId));
    }
    return commitTs;
  }

  recordParticipantAck(txId: string, regionId: string) {
    this.db.transactionSync(() => {
      if (this.record(txId)?.state === "open") throw new ConflictError("undecided");
      this.db.exec("UPDATE participants SET acked=1 WHERE tx_id=? AND region_id=?", txId, regionId);
    });
  }

  private erase(txId: string) {
    this.db.exec("DELETE FROM participants WHERE tx_id=?", txId);
    this.db.exec("DELETE FROM tx_records WHERE tx_id=?", txId);
  }
  private forgetInTx(txId: string, committedOnly = false): boolean {
    const row = this.record(txId);
    if (!row) return true;
    if (committedOnly && row.state !== "committed") return false;
    const pending = this.participants(txId, true);
    if (
      row.state === "open" ||
      row.ddl_pending ||
      (pending.length && !(this.faults.gcBeforeAck && this.participants(txId).length > pending.length))
    )
      return false;
    this.erase(txId);
    return true;
  }

  /** 決定の応答を受け取った本人だけが呼ぶ。他の者が消すと、応答を失った本人の再送に中止と答えてしまう。 */
  forget(txId: string): boolean {
    const forgotten = this.db.transactionSync(() => this.forgetInTx(txId, false));
    if (forgotten && this.timers.has(txId)) {
      this.alarm.runtime.cancel(this.timers.get(txId));
      this.timers.delete(txId);
    }
    return forgotten;
  }

  /**
   * 本人が消えて forget されなかった決定および aborted 墓標を、最大 limit 件まで回収する。TxDO のアラームが呼ぶ。
   * 暗黙登録 2PC (Q2c) では aborted 墓標も期限＋再送予算＋時計ずれ分だけ保持し、それ以降に到達する遅着 commitAndFinalize は
   * 単調時計 txNow >= expiresAtMs で確実に拒否される。
   */
  gcDecidedTxns(nowMs: number, limit = 1024): number {
    return this.db.transactionSync(() => {
      const now = this.txNow(nowMs);
      const safeCutoff = now - COMMIT_RETRY_BUDGET_MS - DEFAULT_MAX_CLOCK_OFFSET_MS;
      const done = this.faults.gcAbortTombstoneEarly
        ? this.db.exec(
            `SELECT tx_id FROM tx_records t WHERE state<>'open' AND ifnull(ddl_pending,0)=0
              AND (state='aborted' OR expires_at_ms<?)
              AND NOT EXISTS (SELECT 1 FROM participants p WHERE p.tx_id=t.tx_id AND p.acked=0) LIMIT ?`,
            safeCutoff,
            limit,
          )
        : this.db.exec(
            `SELECT tx_id FROM tx_records t WHERE state<>'open' AND ifnull(ddl_pending,0)=0 AND expires_at_ms<?
              AND NOT EXISTS (SELECT 1 FROM participants p WHERE p.tx_id=t.tx_id AND p.acked=0) LIMIT ?`,
            safeCutoff,
            limit,
          );
      for (const { tx_id } of done) this.erase(tx_id as string);
      return done.length;
    });
  }

  // ---- アラーム (tx-alarm.ts) が次の仕事を探す問い合わせ。どれも何も変えない ----

  /** 期限を過ぎても開いたままの取引を、期限の早い順に最大 limit 件。 */
  listExpiredOpenTxIds(nowMs: number, limit: number): string[] {
    return this.db
      .exec("SELECT tx_id FROM tx_records WHERE state='open' AND expires_at_ms<=? ORDER BY expires_at_ms LIMIT ?", nowMs, limit)
      .map((r) => r.tx_id as string);
  }
  /** 決定したのに、期限を過ぎても ACK していない参加者が残る取引を、期限の早い順に最大 limit 件。 */
  listUndeliveredExpiredTxIds(nowMs: number, limit: number): string[] {
    return this.db
      .exec(
        `SELECT t.tx_id FROM tx_records t WHERE t.state<>'open' AND t.expires_at_ms<=?
          AND EXISTS (SELECT 1 FROM participants p WHERE p.tx_id=t.tx_id AND p.acked=0) ORDER BY t.expires_at_ms LIMIT ?`,
        nowMs,
        limit,
      )
      .map((r) => r.tx_id as string);
  }
  /** 開いている取引の最も早い期限。 */
  earliestOpenExpiryMs(): number | null {
    return this.db.exec("SELECT min(expires_at_ms) AS t FROM tx_records WHERE state='open'")[0]!.t as number | null;
  }
  /** 回収を待つ決定を含めて、記録が 1 つでも残っているか。 */
  hasAnyTxRecords(): boolean {
    return this.db.exec("SELECT 1 FROM tx_records LIMIT 1").length > 0;
  }
  /** 現在の tx_records 行数。 */
  countTxRecords(): number {
    return this.db.exec("SELECT count(*) AS n FROM tx_records")[0]!.n as number;
  }

  async driveFinalize(txId: string, rpc: RegionRpc, meta: MetaRpc, replyToClient = false) {
    const outcome = this.inquireOrAbortExpired(txId, -Infinity);
    if (outcome.state === "open" || outcome.state === "unknown") throw new ConflictError("undecided");
    if (replyToClient && this.faults.asyncFinalize && outcome.state === "committed") return;
    // 参加者のない決定は、記録が既に消えている。配る相手は残っていない。
    if (outcome.participants.length) await this.deliverDecisions([txId], rpc, meta);
  }

  /**
   * 冷えた起動の同期部分: 既に期限を過ぎた未決定の取引だけを中止にし、配達が必要な決定済みの取引 ID を返す。
   * 未期限の open 取引は残す (Cloudflare DO は無通信の退避でも同じ冷起動が走るため、生存中の取引内 DDL 等を殺さない)。
   */
  prepareRecoveryOnRestart(nowMs: number): string[] {
    return this.db.transactionSync(() => {
      const now = this.txNow(nowMs);
      this.db.exec("UPDATE tx_records SET state='aborted' WHERE state='open' AND expires_at_ms<=?", now);
      return this.db
        .exec(
          `SELECT t.tx_id FROM tx_records t WHERE t.state<>'open'
             AND (ifnull(t.ddl_pending,0)<>0
                  OR EXISTS (SELECT 1 FROM participants p WHERE p.tx_id=t.tx_id AND p.acked=0))
             ORDER BY t.tx_id`,
        )
        .map((r) => r.tx_id as string);
    });
  }

  /** 冷えた起動後に、永続化されている未期限の open 取引の期限タイマーを張り直す (TxAlarmMultiplexer を使わない環境用)。 */
  rescheduleOpenTimers(): void {
    for (const r of this.db.exec("SELECT tx_id, expires_at_ms FROM tx_records WHERE state='open'")) {
      this.scheduleExpiry(r.tx_id as string, r.expires_at_ms as number);
    }
  }

  /** prepareRecoveryOnRestart が返した決定済みの取引を全参加者へ配る。 */
  async deliverRecoveredDecisions(ids: readonly string[], rpc: RegionRpc, meta: MetaRpc): Promise<void> {
    if (!ids.length) return;
    await this.deliverDecisions(ids, rpc, meta);
  }

  async recoverOnRestart(rpc: RegionRpc, meta: MetaRpc) {
    const ids = this.prepareRecoveryOnRestart(this.alarm.runtime.now());
    this.rescheduleOpenTimers();
    await this.deliverRecoveredDecisions(ids, rpc, meta);
  }

  /**
   * 決定済みの取引を、まだ適用していない全ての参加者へ配る。同時に待つ Region の数は、取引がいくつあっても全体で抑える。
   * 届かない参加者があっても残りには配り終え、最後に最初の誤りを投げる。途中で止めると、届く Region にまで予約が残る。
   * 順番を待つ間に他の者が配り終えて記録を消すことがあるので、決定は始めに写しておく。記録のない取引は中止に見える。
   */
  private async deliverDecisions(txIds: readonly string[], rpc: RegionRpc, meta: MetaRpc) {
    const decided = txIds.map((txId) => ({ txId, decision: this.decisionOf(txId) }));
    const jobs = decided.flatMap((tx) => this.participants(tx.txId, true).map((regionId) => ({ ...tx, regionId })));
    const failures = new Map<string, unknown>();
    await drainPool(jobs, MAX_REGION_CONCURRENCY, async ({ txId, decision, regionId }) => {
      try {
        await this.deliverTo(regionId, txId, decision, rpc, meta);
      } catch (e) {
        if (!failures.has(txId)) failures.set(txId, e);
      }
    });
    // Q7 の公開までが DDL の確定。全 Region の ACK 後に再起動しても公開を再送する。
    // NULL は通常取引。中止の通知が予約に先着した場合も DDL なら再送して遅着した予約を解く。
    for (const { txId, decision } of decided) {
      if (failures.has(txId) || this.record(txId)?.ddl_pending == null) continue;
      await meta.finishDdl(txId, decision.decision === "commit" ? decision.commitTs : null);
      this.db.exec("UPDATE tx_records SET ddl_pending=0 WHERE tx_id=?", txId);
    }
    for (const e of failures.values()) throw e;
  }
  private decisionOf(txId: string): Decision {
    const { state, commit_ts } = this.record(txId)!;
    return state === "committed" ? { decision: "commit", commitTs: commit_ts as HlcBytes } : { decision: "abort" };
  }
  private async deliverTo(regionId: string, txId: string, decision: Decision, rpc: RegionRpc, meta: MetaRpc) {
    try {
      const result = await deliver(() => rpc(regionId, "finalize2pc", { txId, ...decision }));
      if (
        result.decision !== decision.decision ||
        (result.decision === "commit" &&
          decision.decision === "commit" &&
          compareHlc(result.commitTs, decision.commitTs) !== 0)
      )
        throw Error("inconsistent participant decision");
    } catch (e) {
      // Drain 後に親が削除されたときだけ、失われた適用応答を退役証明で置き換える。
      if (!(
        e instanceof NotOwnerError &&
        e.retiredOrUninitialized &&
        e.regionId === regionId &&
        await meta.isRegionRetired(regionId)
      ))
        throw e;
    }
    this.recordParticipantAck(txId, regionId);
  }
}
