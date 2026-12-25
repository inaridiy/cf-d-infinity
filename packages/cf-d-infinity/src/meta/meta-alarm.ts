// MetaDO の単一アラーム多重化 (本番)。協調側 (Worker) が途中で消えた仕事を進め、Split を始める (Q3b)。
//
//   - オンライン DDL のジョブと DROP TABLE の掃除: OnlineDdlCoordinator.step(maxPages) を 1 回に 1 度だけ呼ぶ。走査は maxPages
//     ページ (既定 8) で区切る。オンライン DDL は複数の協調側が同時に進めてよい作りだが、二重の走査を避けるため、前回のアラームの
//     後に他の者が進めた形跡があれば、その回は進めずに様子を見る。
//   - Split: 始めるのはこのアラームだけ。Region の希望 (自動) も、運用者の splitRegion の希望も、MetaDO に記録され、ここで
//     1 度に 1 つずつ SplitCoordinator を動かす。調整役はアラームの実行の中にいるので、実行が消えれば調整役も消える。同じ DO の
//     アラームは重ならないので、アラームが始まったときに決着していない Split は、消えた調整役のものと決まる。希望に進む前に、
//     それを片付ける (未決定なら中止、決定済みなら通知の配り直し)。猶予は置かない。
//
// 次のアラームの時刻は、全ての種類の仕事 (DDL のジョブ・掃除・片付ける Split・希望・待ち・冷却) の最も早い期限で、dueAt の
// 1 か所で決める。アラームの終わりと、仕事を受けた要求が呼ぶ ensureArmed の両方がそれを使う。ensureArmed は、既にある予約が
// 期限より遅ければ前へ動かす。そうしないと、冷却の 1 時間先の予約の陰で、新しい希望や途中の DDL が眠る (alarmOnTime)。

import { ConflictError, NotOwnerError } from "../errors";
import type { RegionRpc } from "../region/region-kernel";
import { sleep, type Runtime } from "../runtime";
import { scanRegionStats } from "../split/region-probe";
import { SplitCoordinator, type SplitOptions, type SplitServices } from "../split/split-coordinator";
import { SPLIT_BLOCKED_RECHECK_MS, splitRefusal, SplitYieldError, type SplitPolicyFaults } from "../split/split-policy";
import type { AlarmScheduler } from "../txn/tx-alarm";
import type { MetaRpc, OnlineDdlJob, SplitJob, TableSweep } from "./meta-kernel";

export interface MetaAlarmFaults extends SplitPolicyFaults {
  /** Q3b: DDL が待っていても次の Split を始め、Drain の前でも譲らない。 */
  autoSplitIgnoresDdl?: boolean;
  /** Q3b: 調整役が消えた後のアラームが、自分の残した Split を片付けずに希望へ進む。 */
  autoSplitSkipsRecover?: boolean;
  /** Q3b: 予約が 1 つでもあれば、その時刻に依らず ensureArmed が何もしない。 */
  alarmStaysLate?: boolean;
  /** Q3b: DDL に譲って書き出しを捨てた回を、試行に数えない。 */
  yieldNotCounted?: boolean;
  /** Q3b: 希望を記録してもアラームを予約しない (MetaDO が要求を受けた後の ensureArmed を省く)。 */
  wishDoesNotArm?: boolean;
}

export interface MetaAlarmOptions {
  /** 1 回のアラームで進める走査のページ数。 */
  readonly maxPages?: number;
  /** 仕事を受けてから最初のアラームまでの待ち (生きた協調側に先に終わらせる)。片付けに失敗した後のやり直しの間隔でもある。 */
  readonly recoveryDelayMs?: number;
  /** 仕事が残る間のアラームの間隔。 */
  readonly intervalMs?: number;
  /** 自動 Split の閾値 (バイト)。0 か省略なら、Region の希望は進めない。運用者の希望は閾値に依らず進める。 */
  readonly splitThresholdBytes?: number;
  /** 調整役の設定。 */
  readonly split?: SplitOptions;
  /** DDL に阻まれた希望を見直す間隔 (既定 SPLIT_BLOCKED_RECHECK_MS)。 */
  readonly blockedRecheckMs?: number;
  readonly faults?: MetaAlarmFaults;
}

export const DEFAULT_META_ALARM_MAX_PAGES = 8;
export const DEFAULT_META_RECOVERY_DELAY_MS = 10_000;
export const DEFAULT_META_ALARM_INTERVAL_MS = 500;

export interface MetaAlarmDeps {
  readonly runtime: Runtime;
  /** 同じ DO の MetaKernel を呼ぶ口 (自分自身への RPC を送らない)。 */
  readonly meta: MetaRpc;
  readonly scheduler: AlarmScheduler;
  /** オンライン DDL と掃除を 1 回分進める (DistributedTxnClient.stepOnlineDdl)。 */
  readonly stepDdl: (maxPages: number) => Promise<{ done: boolean; pagesProcessed: number }>;
  /** Split の調整役に渡す一式。meta は同じ DO のカーネルを指すこと。 */
  readonly splitServices: () => SplitServices;
}

/** アラームの 1 回が進めた希望と、その結末。 */
export interface SplitJobReport {
  readonly kind: SplitJob["kind"];
  readonly regionId: string;
  readonly splitId?: string;
  /**
   * committed: 分割した。aborted: 始めた後に捨てた (失敗・DDL への譲り)。dropped: 条件を満たさないので始めずに捨てた。
   * blocked: DDL の予約中か DDL が待っているので、始めなかった。
   */
  readonly outcome: "committed" | "aborted" | "dropped" | "blocked";
  readonly reason?: string;
  /** DDL に譲って中止した。 */
  readonly yielded?: boolean;
}

export interface MetaAlarmReport {
  readonly ddl: { readonly stepped: boolean; readonly done: boolean; readonly pagesProcessed: number; readonly error?: string };
  readonly splits: {
    /** 片付けた、消えた調整役の Split の数。 */
    readonly settled: number;
    readonly error?: string;
    readonly job?: SplitJobReport;
  };
  readonly nextAtMs: number | null;
}

/** 進み具合の指紋。前回から変わっていれば誰かが進めている。 */
function fingerprint(job: OnlineDdlJob | null, sweep: TableSweep | null): string | null {
  if (job)
    return JSON.stringify(["job", job.jobId, job.state, job.epoch, job.scanned, job.done, job.cursor ? Array.from(job.cursor) : null]);
  if (sweep) return JSON.stringify(["sweep", sweep.tableId, sweep.cursor ? Array.from(sweep.cursor) : null]);
  return null;
}

/** MetaDO が要求を受けた後に、アラームの予約を見直すか。 */
export function metaWorkNeedsAlarm(method: string, workMethods: ReadonlySet<string>, faults?: MetaAlarmFaults): boolean {
  if (faults?.wishDoesNotArm && method === "recordSplitWish") return false;
  return workMethods.has(method);
}

/** 譲るかどうかを確かめる RPC。書き出しと水和の各ページの前、追従の再生の前、Drain の直前。 */
const YIELD_POINTS: ReadonlySet<string> = new Set(["exportSnapshotPage", "installSnapshotPage", "applyReplay", "beginDrain"]);
/** ここを通ったら、R2 への書き出しが始まっている (捨てれば 1 回の試行に数える)。 */
const EXPORT_POINTS: ReadonlySet<string> = new Set(["readUnflushedWal", "exportSnapshotPage"]);

export class MetaAlarmMultiplexer {
  private readonly maxPages: number;
  private readonly recoveryDelayMs: number;
  private readonly intervalMs: number;
  private readonly splitThresholdBytes: number;
  private readonly blockedRecheckMs: number;
  private readonly faults: MetaAlarmFaults;
  /** 前回のアラームが見た指紋と、このアラームが進めた後の指紋。 */
  private lastSeen: string | null = null;
  private ours: string | null = null;
  /** DDL のせいで始められなかった希望を、次に見直す時刻。メモリにだけ置く (消えても、1 回余分に鳴るだけ)。 */
  private blockedUntil = 0;
  private running = false;
  private gate: Promise<void> = Promise.resolve();

  constructor(
    private readonly deps: MetaAlarmDeps,
    private readonly opts: MetaAlarmOptions = {},
  ) {
    this.maxPages = opts.maxPages ?? DEFAULT_META_ALARM_MAX_PAGES;
    this.recoveryDelayMs = opts.recoveryDelayMs ?? DEFAULT_META_RECOVERY_DELAY_MS;
    this.intervalMs = opts.intervalMs ?? DEFAULT_META_ALARM_INTERVAL_MS;
    this.splitThresholdBytes = opts.splitThresholdBytes ?? 0;
    this.blockedRecheckMs = opts.blockedRecheckMs ?? SPLIT_BLOCKED_RECHECK_MS;
    this.faults = opts.faults ?? {};
    for (const n of [this.maxPages, this.recoveryDelayMs, this.intervalMs])
      if (!Number.isSafeInteger(n) || n < 1) throw new RangeError("meta alarm option");
  }

  private async state() {
    const { meta } = this.deps;
    const job = await meta.activeOnlineDdl();
    const sweep = job ? null : await meta.nextTableSweep();
    const splits = await meta.unfinishedSplits();
    return { job, sweep, splits };
  }

  /**
   * 残っている仕事の最も早い期限。何もなければ null。全ての種類の仕事をここで数える。
   * ddlDelayMs は DDL のジョブと掃除を次に見るまでの待ち、settleDelayMs は決着していない Split を次に片付けるまでの待ち。
   */
  private async dueAt(now: number, ddlDelayMs: number, settleDelayMs: number): Promise<{ at: number | null; ddl: string | null }> {
    const { job, sweep, splits } = await this.state();
    const candidates: number[] = [];
    if (job || sweep) candidates.push(now + ddlDelayMs);
    if (splits.length) candidates.push(now + settleDelayMs);
    const wish = await this.deps.meta.splitDueMs();
    // 期限の来た希望は、DDL に阻まれている間は blockedUntil まで見直さない (鳴り続けない)。
    if (wish !== null) candidates.push(Math.max(wish, this.blockedUntil, now));
    return { at: candidates.length ? Math.min(...candidates) : null, ddl: fingerprint(job, sweep) };
  }

  /**
   * 仕事があれば、その最も早い期限までに鳴るようにする。予約が無ければ置き、期限より遅ければ前へ動かす。DDL のジョブと決着して
   * いない Split は、生きた協調側が先に終わらせるかもしれないので、recoveryDelayMs の後に見る。
   */
  ensureArmed(): Promise<void> {
    return this.exclusive(async () => {
      const now = this.deps.runtime.now();
      const due = await this.dueAt(now, this.recoveryDelayMs, this.recoveryDelayMs);
      if (due.at === null) return;
      // 予約の時刻は、そのつど DO から読む。写しをメモリに持つと、写しと実物がずれたときに「もう予約がある」と誤る。
      const armedAt = await this.deps.scheduler.get();
      if (armedAt !== null && (armedAt <= due.at || this.faults.alarmStaysLate)) return;
      // 予約した時点の進み具合を覚える。アラームまでに変わっていなければ、進めている者はいない。
      if (due.ddl !== null && this.lastSeen === null) this.lastSeen = due.ddl;
      await this.set(due.at);
    });
  }

  /**
   * 「期限を読んで、予約を置くか消す」を、1 つずつ順に行う。アラームの終わりの「仕事が無いので消す」と、同じ時に届いた
   * 希望の「予約を置く」が入れ違うと、仕事が残っているのに予約が消える (alarmOnTime)。
   */
  private exclusive<T>(fn: () => Promise<T>): Promise<T> {
    const run = this.gate.then(fn, fn);
    this.gate = run.then(() => {}, () => {});
    return run;
  }

  private set(at: number) {
    return this.deps.scheduler.set(at);
  }

  /** DO の alarm()。 */
  async alarm(): Promise<MetaAlarmReport> {
    const { runtime } = this.deps;
    // 同じ DO のアラームは重ならない。試験の足場などが重ねて呼んでも、進行中の調整役を消えたものとして扱わない。
    if (this.running)
      return { ddl: { stepped: false, done: false, pagesProcessed: 0 }, splits: { settled: 0 }, nextAtMs: await this.deps.scheduler.get() };
    this.running = true;
    try {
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

      const splits = await this.splits(before.splits);

      // 次の予約。片付けに失敗した Split が残っていれば recoveryDelayMs の後にやり直す。
      const nextAtMs = await this.exclusive(async () => {
        const next = await this.dueAt(runtime.now(), ddlBusyElsewhere ? this.recoveryDelayMs : this.intervalMs, this.recoveryDelayMs);
        if (next.at !== null) await this.set(next.at);
        else await this.deps.scheduler.clear();
        return next.at;
      });
      return { ddl, splits, nextAtMs };
    } finally {
      this.running = false;
    }
  }

  /** 自分の残した Split を片付けてから、希望を 1 つ進める。 */
  private async splits(unfinished: Awaited<ReturnType<MetaRpc["unfinishedSplits"]>>): Promise<MetaAlarmReport["splits"]> {
    const { meta } = this.deps;
    let settled = 0;
    if (unfinished.length && !this.faults.autoSplitSkipsRecover) {
      try {
        await new SplitCoordinator(this.deps.splitServices(), this.opts.split).recover();
        settled = unfinished.length;
      } catch (e) {
        return { settled, error: e instanceof Error ? e.message : String(e) };
      }
      // 未決定のまま残っていたものは、調整役が後始末の前に消えた。捨てた書き出しとして数え、運用者の希望なら中止で決着させる。
      for (const { plan, state } of unfinished) {
        if (state !== "pending") continue;
        const lost = "the split coordinator was lost";
        if (await meta.splitRequest(plan.splitId)) await meta.abortSplitRequest(plan.splitId, "ConflictError", lost);
        else await meta.failSplitWish(plan.parent.regionId, lost);
      }
    }
    const job = await meta.nextSplitJob();
    if (!job) return { settled };
    return { settled, job: await this.serve(job) };
  }

  private async serve(job: SplitJob): Promise<SplitJobReport> {
    const { meta, runtime } = this.deps;
    const services = this.deps.splitServices();
    const { regionId } = job;
    const splitId = job.kind === "request" ? job.splitId : runtime.uuid();
    const base = { kind: job.kind, regionId, ...(job.kind === "request" ? { splitId } : {}) } as const;
    /** 始めずに終える。運用者の希望は理由つきの中止で決着し、Region の希望は理由を残して捨てる。 */
    const refuse = async (e: Error): Promise<SplitJobReport> => {
      if (job.kind === "request") await meta.abortSplitRequest(splitId, e.name, e.message);
      else await meta.dropSplitWish(regionId, e.message);
      return { ...base, outcome: job.kind === "request" ? "aborted" : "dropped", reason: e.message };
    };
    const blocked = (reason: string): SplitJobReport => {
      this.blockedUntil = runtime.now() + this.blockedRecheckMs;
      return { ...base, outcome: "blocked", reason };
    };

    // Region の希望は、閾値が無ければ進めない。運用者の希望は閾値に依らない。
    if (job.kind === "wish" && this.splitThresholdBytes <= 0) return refuse(new Error("automatic split is off"));
    if (!(await meta.routes()).some((r) => r.regionId === regionId)) return refuse(new NotOwnerError(regionId, 0));
    // DDL の予約中と、DDL が待っている間は始めない。始めていないので、試行には数えない。
    const ignoreDdl = !!this.faults.autoSplitIgnoresDdl;
    if ((await meta.pendingDdlTxId()) !== null) return blocked("schema change in progress");
    if (!ignoreDdl && (await meta.ddlWaiting())) return blocked("a schema change is waiting");

    // 始める直前に、条件を Region に確かめ直す。希望の後に縮んだか、内側のキーがなくなっていれば捨てる。
    let splitKey = job.kind === "request" ? job.splitKey : null;
    if (!splitKey) {
      let stats;
      try {
        stats = await scanRegionStats(services.rpc, regionId, { faults: this.faults, pause: () => sleep(runtime, 0) });
      } catch (e) {
        if (e instanceof NotOwnerError) return refuse(e);
        return blocked(e instanceof Error ? e.message : String(e));
      }
      if (job.kind === "wish") {
        const refusal = splitRefusal(stats, this.splitThresholdBytes, this.faults);
        if (refusal) return refuse(new Error(refusal));
      }
      // 文面は、運用者の splitRegion がこれまで返していたものと同じ。
      if (!stats.suggestedSplitKey) return refuse(new ConflictError(`region ${regionId} has no interior split key`));
      splitKey = stats.suggestedSplitKey;
    }

    if (job.kind === "request") await meta.startSplitRequest(splitId);
    // 実行が途中で消えても鳴り直すよう、調整役を動かす前に予約しておく。
    await this.set(runtime.now() + this.recoveryDelayMs);
    let exported = false;
    let draining = false;
    const rpc = (async (id: string, method: string, ...args: unknown[]) => {
      if (!draining && YIELD_POINTS.has(method)) {
        // ページの間で実行を手放す。調整役は MetaDO の中で動くので、ここで他の要求 (経路やカタログの読み、DDL の予約) を通す。
        // 手放さないと、要求が途切れずに続く間、待っている DDL の予約の試みが届かず、譲れない。
        await sleep(runtime, 0);
        if (!ignoreDdl && (await meta.ddlWaiting())) throw new SplitYieldError(regionId);
      }
      if (method === "beginDrain") draining = true;
      if (EXPORT_POINTS.has(method)) exported = true;
      return (services.rpc as unknown as (...a: unknown[]) => Promise<unknown>)(id, method, ...args);
    }) as unknown as RegionRpc;
    try {
      await new SplitCoordinator({ ...services, rpc }, this.opts.split).splitRegion(regionId, splitKey, splitId);
      return { ...base, splitId, outcome: "committed" };
    } catch (e) {
      const error = e instanceof Error ? e : new Error(String(e));
      const yielded = error instanceof SplitYieldError;
      if (job.kind === "request") await meta.abortSplitRequest(splitId, error.name, error.message);
      // 書き出しを始める前の失敗 (予約が断られたなど) は費用が無い。待ってやり直すだけで、数えない。
      else if (!exported) this.blockedUntil = runtime.now() + this.blockedRecheckMs;
      else await meta.failSplitWish(regionId, error.message, !(yielded && this.faults.yieldNotCounted));
      return { ...base, splitId, outcome: !exported && job.kind === "wish" ? "blocked" : "aborted", reason: error.message, ...(yielded ? { yielded } : {}) };
    }
  }
}
