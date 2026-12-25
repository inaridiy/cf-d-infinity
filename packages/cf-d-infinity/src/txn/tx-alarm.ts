// TxDO の単一アラーム多重化 (本番)。DO が持てるアラームは 1 つなので、次の 3 つの仕事の最も早い時刻に 1 つだけ予約する。
//
//   1. 開いた取引の期限 (TxDO.register が runtime.after で予約する)。期限が来たら inquireOrAbortExpired で中止を決め、
//      決定を参加者へ配る (driveFinalize)。
//   2. 配り損ねた決定の再送。ACK していない参加者が残る決定済みの取引を、期限を過ぎたものから配り直す。
//   3. 本人が forget しなかった決定の回収 (gcDecidedTxns)。決定の記録が残る間は間をあけて回す。
//
// 守ること:
//   - アラームは forget を決して呼ばない。決定の記録を消すのは、決定の応答を受け取った本人 (forget) か、確定の再送が
//     届き得る期間 (COMMIT_RETRY_BUDGET_MS) を過ぎた後の gcDecidedTxns だけである。早く消すと、応答を失った decideCommit
//     の再送に「記録なし = 中止」と答えてしまう。
//   - 冷えた起動でも未期限の開いた取引は中止しない (Cloudflare DO は無通信の退避でも同じ冷起動が走る)。
//     期限の来た取引だけは即座に中止し、未期限の取引は SQLite の expires_at_ms とアラームで管理する。
//
// 記録の表は TxDO だけが読み書きする。ここは TxDO の問い合わせで次の仕事を探し、いつ何をするかだけを決める。

import type { MetaRpc } from "../meta/meta-kernel";
import type { RegionRpc } from "../region/region-kernel";
import type { Runtime } from "../runtime";
import type { TxDO } from "./txdo";

/** DO のアラーム (ctx.storage の getAlarm/setAlarm/deleteAlarm) の最小の形。 */
export interface AlarmScheduler {
  get(): Promise<number | null>;
  set(atMs: number): Promise<void>;
  clear(): Promise<void>;
}

export interface TxAlarmOptions {
  /** 決定の記録が残る間、回収を試みる間隔。 */
  readonly gcIntervalMs?: number;
  /** 配り損ねた決定を配り直す間隔。 */
  readonly retryIntervalMs?: number;
  /** 1 回の実行で決定を配る取引の数の上限 (Workers の 1 回の外向き要求の上限 1,000 を大きく下回るように)。 */
  readonly sweepLimit?: number;
  /** 1 回の実行で回収する決定の数の上限。 */
  readonly gcLimit?: number;
}

export const DEFAULT_TX_GC_INTERVAL_MS = 30_000;
export const DEFAULT_TX_RETRY_INTERVAL_MS = 5_000;
export const DEFAULT_TX_SWEEP_LIMIT = 64;

export interface TxAlarmReport {
  readonly expired: number;
  readonly finalized: number;
  readonly failed: number;
  readonly collected: number;
  readonly nextAtMs: number | null;
}

interface Timer {
  readonly due: number;
  readonly fn: () => void;
}

export class TxAlarmMultiplexer {
  /** TxDO に渡す時計。after はメモリの予定表に積み、DO のアラームを最も早い時刻へ合わせる。 */
  readonly runtime: Runtime;
  private readonly timers = new Map<number, Timer>();
  private nextHandle = 1;
  private armedAt: number | null = null;
  /** 進行中の setAlarm 予約。call() の応答を返す前に flushAlarm() で待ち終える。 */
  private pendingAlarm: Promise<void> = Promise.resolve();
  /** 配り損ねた決定 (次のアラームで配り直す)。 */
  private readonly failed = new Set<string>();
  /** いま配っている決定。同じ取引を同時に 2 度配らない。 */
  private readonly inflight = new Map<string, Promise<boolean>>();
  private tx?: TxDO;
  private rpc?: RegionRpc;
  private meta?: MetaRpc;
  private readonly gcIntervalMs: number;
  private readonly retryIntervalMs: number;
  private readonly sweepLimit: number;
  private readonly gcLimit: number;

  constructor(
    private readonly base: Runtime,
    private readonly scheduler: AlarmScheduler,
    opts: TxAlarmOptions = {},
  ) {
    this.gcIntervalMs = opts.gcIntervalMs ?? DEFAULT_TX_GC_INTERVAL_MS;
    this.retryIntervalMs = opts.retryIntervalMs ?? DEFAULT_TX_RETRY_INTERVAL_MS;
    this.sweepLimit = opts.sweepLimit ?? DEFAULT_TX_SWEEP_LIMIT;
    this.gcLimit = opts.gcLimit ?? 1024;
    for (const n of [this.gcIntervalMs, this.retryIntervalMs, this.sweepLimit, this.gcLimit])
      if (!Number.isSafeInteger(n) || n < 1) throw new RangeError("tx alarm option");
    this.runtime = {
      now: () => base.now(),
      random: () => base.random(),
      randomBytes: (n) => base.randomBytes(n),
      uuid: () => base.uuid(),
      after: (ms, fn) => {
        const handle = this.nextHandle++;
        const due = base.now() + Math.max(0, ms);
        this.timers.set(handle, { due, fn });
        this.arm(due);
        return handle;
      },
      cancel: (handle) => {
        this.timers.delete(handle as number);
      },
    };
  }

  /** TxDO と、決定を配るための RPC を結ぶ。TxDO はこの多重化の runtime と finalize を使って作る。 */
  attach(tx: TxDO, rpc: RegionRpc, meta: MetaRpc) {
    this.tx = tx;
    this.rpc = rpc;
    this.meta = meta;
  }

  private kernel() {
    if (!this.tx || !this.rpc || !this.meta) throw new Error("TxAlarmMultiplexer is not attached");
    return { tx: this.tx, rpc: this.rpc, meta: this.meta };
  }

  /** at までにアラームが鳴るようにする (既に早い予約があれば何もしない)。 */
  private arm(at: number) {
    if (this.armedAt !== null && this.armedAt <= at) return;
    this.armedAt = at;
    const prev = this.pendingAlarm;
    const req = this.scheduler.set(at).catch(() => {
      if (this.armedAt === at) this.armedAt = null;
    });
    this.pendingAlarm = prev.then(() => req);
  }

  /** register や noteUndelivered が積んだ setAlarm が終わるのを待つ。DO の応答後に未完了の記憶操作を残さない。 */
  async flushAlarm(): Promise<void> {
    await this.pendingAlarm;
  }

  /** TxDO の TxAlarm.finalize。期限で決まった取引の決定を配る。失敗すれば次のアラームで配り直す。 */
  finalize(txId: string) {
    void this.drive(txId);
  }

  /** 決定を配る。応答を待つ呼び出し側 (TxDO の driveFinalize の RPC) が失敗したときも、配り直しに回す。 */
  noteUndelivered(txId: string) {
    this.failed.add(txId);
    this.arm(this.base.now() + this.retryIntervalMs);
  }
  /** 暗黙登録の commitAndFinalize / aborted 墓標など、register を経ずに tx_records が増えた際に GC アラームを起こす。 */
  noteDecidedRecord() {
    this.arm(this.base.now() + this.gcIntervalMs);
  }

  private drive(txId: string): Promise<boolean> {
    const running = this.inflight.get(txId);
    if (running) return running;
    const { tx, rpc, meta } = this.kernel();
    const run = (async () => {
      try {
        await tx.driveFinalize(txId, rpc, meta);
        this.failed.delete(txId);
        return true;
      } catch {
        this.noteUndelivered(txId);
        return false;
      } finally {
        this.inflight.delete(txId);
      }
    })();
    this.inflight.set(txId, run);
    return run;
  }

  /**
   * 冷えた起動で 1 度だけ呼ぶ。既に期限切れの取引だけを同期に中止し、未期限の open 取引はアラームに委ねて残す。
   * 配る決定が 0 件なら ready の中でアラーム整頓まで終えて即座に完了し、残件があるときだけ delivery を後ろで続ける。
   */
  startOnColdBoot(): { readonly ready: Promise<void>; readonly delivery: Promise<void> } {
    const { tx, rpc, meta } = this.kernel();
    const now = this.base.now();
    const ids = tx.prepareRecoveryOnRestart(now);
    if (!ids.length) {
      return { ready: this.rearm().then(() => undefined), delivery: Promise.resolve() };
    }
    // 配達中に退避しても未期限の open 取引の期限アラームを落とさないよう、ready で先に予約を確定する。
    const open = tx.earliestOpenExpiryMs();
    if (open !== null) this.arm(Math.max(now, open));
    const ready = this.flushAlarm();
    const delivery = (async () => {
      try {
        await tx.deliverRecoveredDecisions(ids, rpc, meta);
      } catch {
        for (const id of ids) this.failed.add(id);
        this.arm(this.base.now() + this.retryIntervalMs);
      }
      await this.flushAlarm();
      await this.rearm();
    })();
    return { ready, delivery };
  }

  /** 冷えた起動で 1 度だけ呼ぶ。期限切れの取引を中止し、未配達の決定を配り、未期限の取引のアラームを整える。 */
  async recoverOnRestart(): Promise<void> {
    const { ready, delivery } = this.startOnColdBoot();
    await ready;
    await delivery;
  }

  /** DO の alarm()。期限の来た取引の中止、配り損ねた決定の配り直し、記録の回収を行い、次の予約を決める。 */
  async alarm(): Promise<TxAlarmReport> {
    const { tx } = this.kernel();
    this.armedAt = null;
    const now = this.base.now();
    let expired = 0;
    // 1. メモリの予定表 (この実行の中で登録した取引の期限)。
    for (const [handle, t] of [...this.timers]) {
      if (t.due > now) continue;
      this.timers.delete(handle);
      try {
        t.fn();
        expired++;
      } catch {
        // 期限の判定は次の走査 (2) でもう一度行う。
      }
    }
    // 2. 期限を過ぎた取引と、期限を過ぎても ACK していない参加者が残る決定 (前の実行の予定表は失われている)。
    const due = new Set<string>(this.failed);
    for (const id of tx.listExpiredOpenTxIds(now, this.sweepLimit)) {
      if (tx.inquireOrAbortExpired(id, now).state !== "open") {
        due.add(id);
        expired++;
      }
    }
    for (const id of tx.listUndeliveredExpiredTxIds(now, this.sweepLimit)) due.add(id);
    let finalized = 0;
    let failed = 0;
    // 期限で決まって配り始めた分も待つ。アラームの実行は、配り終えるか失敗を記録するまで終わらない。
    for (const id of this.inflight.keys()) due.add(id);
    // 取引ごとに順に配る。1 つの取引の中の並行度は TxDO が抑える (drainPool)。
    for (const id of [...due].slice(0, this.sweepLimit)) {
      if (await this.drive(id)) finalized++;
      else failed++;
    }
    // 3. 回収。forget は呼ばない。
    const collected = tx.gcDecidedTxns(this.base.now(), this.gcLimit);
    const nextAtMs = await this.rearm(collected >= this.gcLimit || due.size > this.sweepLimit);
    return { expired, finalized, failed, collected, nextAtMs };
  }

  /** 次の予約を決める。仕事がなければアラームを消す。 */
  async rearm(more = false): Promise<number | null> {
    const { tx } = this.kernel();
    const now = this.base.now();
    const candidates: number[] = [];
    for (const t of this.timers.values()) candidates.push(t.due);
    if (more) candidates.push(now);
    if (this.failed.size) candidates.push(now + this.retryIntervalMs);
    const open = tx.earliestOpenExpiryMs();
    if (open !== null) candidates.push(open);
    if (tx.hasAnyTxRecords()) candidates.push(now + this.gcIntervalMs);
    if (!candidates.length) {
      const hadAlarm = this.armedAt !== null || (await this.scheduler.get()) !== null;
      this.armedAt = null;
      if (hadAlarm) await this.scheduler.clear();
      return null;
    }
    const at = Math.max(now, Math.min(...candidates));
    this.armedAt = at;
    await this.scheduler.set(at);
    return at;
  }
}
