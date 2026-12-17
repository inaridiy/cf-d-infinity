// MetaDO の単一アラーム多重化 (本番)。協調側 (Worker) が途中で消えた仕事を、MetaDO のアラームが最後まで進める。
//
//   - オンライン DDL のジョブと DROP TABLE の掃除: OnlineDdlCoordinator.step(maxPages) を 1 回に 1 度だけ呼ぶ。1 回の実行の
//     外向きの RPC を、Workers の上限 (1,000) を大きく下回る数に抑えるため、走査は maxPages ページ (既定 8) で区切る。
//   - 決着していない Split: SplitCoordinator.recover() を呼ぶ。recover は未決定の Split を中止するので、生きた協調側の
//     Split を殺さないよう、予約を初めて見てから猶予 (splitGraceMs) を過ぎたものだけを渡す。決定済みの Split の通知の
//     配り直しは、何度行ってもよいので猶予を置かない。
//
// 仕事が残る間は次のアラームを予約し、なくなれば消す。MetaDO は DDL・Split の状態を変える要求を受けるたびに ensureArmed を
// 呼ぶ。オンライン DDL は複数の協調側が同時に進めてよい作りだが、二重の走査を避けるため、前回のアラームの後に他の者が
// 進めた形跡があれば、その回は進めずに様子を見る。

import type { MetaRpc, OnlineDdlJob, TableSweep, UnfinishedSplit } from "./meta-kernel";
import type { Runtime } from "../runtime";
import type { SqliteKvBackend } from "../storage/backend";
import type { AlarmScheduler } from "../txn/tx-alarm";

export interface MetaAlarmOptions {
  /** 1 回のアラームで進める走査のページ数。 */
  readonly maxPages?: number;
  /** 未決定の Split を中止してよくなるまでの猶予 (予約を初めて見てから)。 */
  readonly splitGraceMs?: number;
  /** 仕事を受けてから最初のアラームまでの待ち (生きた協調側に先に終わらせる)。 */
  readonly recoveryDelayMs?: number;
  /** 仕事が残る間のアラームの間隔。 */
  readonly intervalMs?: number;
}

export const DEFAULT_META_ALARM_MAX_PAGES = 8;
export const DEFAULT_SPLIT_GRACE_MS = 60_000;
export const DEFAULT_META_RECOVERY_DELAY_MS = 10_000;
export const DEFAULT_META_ALARM_INTERVAL_MS = 500;

export interface MetaAlarmDeps {
  readonly runtime: Runtime;
  /** 猶予を測るための小さな表を置く (MetaDO の SQLite)。 */
  readonly db: SqliteKvBackend;
  /** 同じ DO の MetaKernel を呼ぶ口 (自分自身への RPC を送らない)。 */
  readonly meta: MetaRpc;
  readonly scheduler: AlarmScheduler;
  /** オンライン DDL と掃除を 1 回分進める (DistributedTxnClient.stepOnlineDdl)。 */
  readonly stepDdl: (maxPages: number) => Promise<{ done: boolean; pagesProcessed: number }>;
  /** 渡した meta の unfinishedSplits に載る Split を片付ける (SplitCoordinator.recover)。 */
  readonly recoverSplits: (meta: MetaRpc) => Promise<void>;
}

export interface MetaAlarmReport {
  readonly ddl: { readonly stepped: boolean; readonly done: boolean; readonly pagesProcessed: number; readonly error?: string };
  readonly splits: { readonly recovered: number; readonly waiting: number; readonly error?: string };
  readonly nextAtMs: number | null;
}

const SEEN_TABLE = "dinf_meta_split_seen";

/** 進み具合の指紋。前回から変わっていれば誰かが進めている。 */
function fingerprint(job: OnlineDdlJob | null, sweep: TableSweep | null): string | null {
  if (job)
    return JSON.stringify(["job", job.jobId, job.state, job.epoch, job.scanned, job.done, job.cursor ? Array.from(job.cursor) : null]);
  if (sweep) return JSON.stringify(["sweep", sweep.tableId, sweep.cursor ? Array.from(sweep.cursor) : null]);
  return null;
}

export class MetaAlarmMultiplexer {
  private readonly maxPages: number;
  private readonly splitGraceMs: number;
  private readonly recoveryDelayMs: number;
  private readonly intervalMs: number;
  private armedAt: number | null = null;
  /** 前回のアラームが見た指紋と、このアラームが進めた後の指紋。 */
  private lastSeen: string | null = null;
  private ours: string | null = null;

  constructor(
    private readonly deps: MetaAlarmDeps,
    opts: MetaAlarmOptions = {},
  ) {
    this.maxPages = opts.maxPages ?? DEFAULT_META_ALARM_MAX_PAGES;
    this.splitGraceMs = opts.splitGraceMs ?? DEFAULT_SPLIT_GRACE_MS;
    this.recoveryDelayMs = opts.recoveryDelayMs ?? DEFAULT_META_RECOVERY_DELAY_MS;
    this.intervalMs = opts.intervalMs ?? DEFAULT_META_ALARM_INTERVAL_MS;
    for (const n of [this.maxPages, this.splitGraceMs, this.recoveryDelayMs, this.intervalMs])
      if (!Number.isSafeInteger(n) || n < 1) throw new RangeError("meta alarm option");
    deps.db.exec(`CREATE TABLE IF NOT EXISTS ${SEEN_TABLE}(split_id TEXT PRIMARY KEY, first_seen_ms INTEGER NOT NULL)`);
  }

  private async state() {
    const { meta } = this.deps;
    const job = await meta.activeOnlineDdl();
    const sweep = job ? null : await meta.nextTableSweep();
    const splits = await meta.unfinishedSplits();
    return { job, sweep, splits };
  }

  /** 協調側が消えたら片付ける仕事があるか。 */
  async hasWork(): Promise<boolean> {
    const { job, sweep, splits } = await this.state();
    return !!job || !!sweep || splits.length > 0;
  }

  /** 仕事があれば、猶予の後に鳴るアラームを予約する (既に予約があれば何もしない)。 */
  async ensureArmed(): Promise<void> {
    if (this.armedAt !== null) return;
    const existing = await this.deps.scheduler.get();
    if (existing !== null) {
      this.armedAt = existing;
      return;
    }
    const { job, sweep, splits } = await this.state();
    if (!job && !sweep && !splits.length) return;
    // 予約した時点の進み具合を覚える。アラームまでに変わっていなければ、進めている者はいない。
    if (job || sweep) this.lastSeen = fingerprint(job, sweep);
    await this.set(this.deps.runtime.now() + this.recoveryDelayMs);
  }

  private async set(at: number) {
    this.armedAt = at;
    await this.deps.scheduler.set(at);
  }

  /** 予約を初めて見た時刻を記録し、猶予を過ぎたかを分ける。片付いた Split の記録は消す。 */
  private ripeSplits(splits: readonly UnfinishedSplit[], now: number) {
    const { db } = this.deps;
    const live = new Set(splits.map((s) => s.plan.splitId));
    for (const r of db.exec(`SELECT split_id FROM ${SEEN_TABLE}`))
      if (!live.has(r.split_id as string)) db.exec(`DELETE FROM ${SEEN_TABLE} WHERE split_id=?`, r.split_id!);
    const ripe: UnfinishedSplit[] = [];
    let waitUntil: number | null = null;
    for (const s of splits) {
      // 決定済みなら通知を配り直すだけなので、すぐに渡してよい。
      if (s.state !== "pending") {
        ripe.push(s);
        continue;
      }
      let seen = db.exec(`SELECT first_seen_ms FROM ${SEEN_TABLE} WHERE split_id=?`, s.plan.splitId)[0]?.first_seen_ms as
        | number
        | undefined;
      if (seen === undefined) {
        seen = now;
        db.exec(`INSERT INTO ${SEEN_TABLE}(split_id, first_seen_ms) VALUES(?,?)`, s.plan.splitId, now);
      }
      if (now - seen >= this.splitGraceMs) ripe.push(s);
      else waitUntil = Math.min(waitUntil ?? Infinity, seen + this.splitGraceMs);
    }
    return { ripe, waitUntil };
  }

  /** DO の alarm()。 */
  async alarm(): Promise<MetaAlarmReport> {
    const { runtime, meta } = this.deps;
    this.armedAt = null;
    const now = runtime.now();
    const before = await this.state();

    // オンライン DDL と掃除。前回の後に他の者が進めていれば、この回は見送る。
    const fp = fingerprint(before.job, before.sweep);
    let ddl: MetaAlarmReport["ddl"] = { stepped: false, done: fp === null, pagesProcessed: 0 };
    let ddlBusyElsewhere = false;
    if (fp !== null) {
      const othersProgressed = this.lastSeen !== null && fp !== this.lastSeen && fp !== this.ours;
      const firstLook = this.lastSeen === null && this.ours === null;
      if (othersProgressed || firstLook) {
        ddlBusyElsewhere = true;
        this.lastSeen = fp;
      } else {
        try {
          const r = await this.deps.stepDdl(this.maxPages);
          ddl = { stepped: true, ...r };
        } catch (e) {
          ddl = { stepped: true, done: false, pagesProcessed: 0, error: e instanceof Error ? e.message : String(e) };
        }
        const after = await this.state();
        this.ours = fingerprint(after.job, after.sweep);
        this.lastSeen = this.ours;
      }
    } else {
      this.lastSeen = this.ours = null;
    }

    // Split。猶予を過ぎたものだけを recover に見せる。
    const { ripe, waitUntil } = this.ripeSplits(before.splits, now);
    let splits: MetaAlarmReport["splits"] = { recovered: 0, waiting: before.splits.length - ripe.length };
    if (ripe.length) {
      const ripeIds = new Set(ripe.map((s) => s.plan.splitId));
      const filtered = new Proxy(meta, {
        get: (target, prop, receiver) =>
          prop === "unfinishedSplits"
            ? async () => (await target.unfinishedSplits()).filter((s) => ripeIds.has(s.plan.splitId))
            : Reflect.get(target, prop, receiver),
      });
      try {
        await this.deps.recoverSplits(filtered);
        splits = { ...splits, recovered: ripe.length };
      } catch (e) {
        splits = { ...splits, error: e instanceof Error ? e.message : String(e) };
      }
    }

    // 次の予約。
    const after = await this.state();
    const candidates: number[] = [];
    if (after.job || after.sweep) candidates.push(runtime.now() + (ddlBusyElsewhere ? this.recoveryDelayMs : this.intervalMs));
    if (waitUntil !== null) candidates.push(waitUntil);
    if (after.splits.some((s) => ripe.some((r) => r.plan.splitId === s.plan.splitId)))
      candidates.push(runtime.now() + this.recoveryDelayMs);
    if (after.splits.length && !candidates.length) candidates.push(runtime.now() + this.recoveryDelayMs);
    let nextAtMs: number | null = null;
    if (candidates.length) {
      nextAtMs = Math.min(...candidates);
      await this.set(nextAtMs);
    } else {
      await this.deps.scheduler.clear();
    }
    return { ddl, splits, nextAtMs };
  }
}
