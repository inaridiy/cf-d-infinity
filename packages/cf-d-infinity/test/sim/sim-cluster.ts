import { AsyncLocalStorage } from "node:async_hooks";
import { createHash } from "node:crypto";
import { KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX } from "../../src/codec/key";
import {
  type CoprocessorPlanBase,
  type CoprocessorRunner,
  type KeySpan,
  type RegionDescriptor,
} from "../../src/contracts/phase1";
import { NotOwnerError } from "../../src/errors";
import { compareHlc, decodeHlc, encodeHlc, type HlcBytes } from "../../src/hlc";
import { localMetaRpc, META_WORK_METHODS } from "../../src/cloudflare/worker-rpc";
import { MetaAlarmMultiplexer, metaWorkNeedsAlarm, type MetaAlarmFaults, type MetaAlarmOptions, type MetaAlarmReport } from "../../src/meta/meta-alarm";
import { MetaKernel, type MetaFaults, type MetaRpc } from "../../src/meta/meta-kernel";
import type { DdlFaults } from "../../src/meta/online-ddl";
import type { MppFaults } from "../../src/mpp/exchange";
import { BackupDriver, type BackupOptions } from "../../src/backup/backup";
import type { BackupFaults } from "../../src/backup/format";
import { RestoreDriver, type RestoreOptions, type RestoreServices } from "../../src/backup/restore";
import { MppExecutor, type BackupExecutorRpc, type ExecutorRpc, type MppExecutorServices } from "../../src/mpp/mpp-executor";
import { MppEngine, type MppOptions } from "../../src/mpp/mpp-planner";
import { QueryDO, type QueryRpc } from "../../src/mpp/query-do";
import { buildRegionSst, collectRegionGarbage, flushRegionWalToR2 } from "../../src/r2/wal-sst";
import { wishSplitIfLarge, type MaintenanceReport } from "../../src/region/maintenance";
import {
  RegionKernel,
  type ChildOrigin,
  type RegionFaults,
  type RegionMethod,
  type RegionRpc,
} from "../../src/region/region-kernel";
import { executeRegionRpc, VolatileLockManager } from "../../src/region/volatile-lock";
import { sleep } from "../../src/runtime";
import { SplitCoordinator, type SplitOptions, type SplitServices } from "../../src/split/split-coordinator";
import type { SplitTiming } from "../../src/split/split-policy";
import { DistributedTxnClient, type TxnFaults } from "../../src/txn/txn-client";
import { deliver, ResponseLost, TxDO, txStripeIndex, type TxFaults, type TxRpc } from "../../src/txn/txdo";
import { WorkerCache } from "../../src/txn/worker-cache";
import { R2Memory } from "./r2-memory";
import { SqliteBackend } from "./sqlite-backend";
import type { StorageProbe } from "./storage-probe";
import { SIM_TABLE_ID, spansFromCuts, tableSlotCuts } from "./region-cuts";
import { SeededRng, VirtualRuntime, type VirtualClock } from "./virtual-runtime";

/** Web Crypto の SHA-256 は本物の時間で終わるので、その間に仮想の時計が先へ進んでしまう。同じ値を同期で求める。 */
const sha256 = (bytes: Uint8Array) => createHash("sha256").update(bytes).digest("hex");

export type Faults = RegionFaults & TxFaults & MetaFaults & TxnFaults & DdlFaults & MppFaults & BackupFaults & MetaAlarmFaults;
/** MetaDO のアラームの実行が消えたことを表す。消えた後の実行は、何も読めず、何も書けない。 */
export class AlarmLost extends Error {
  constructor(readonly point: string) {
    super("meta alarm lost at " + point);
    this.name = "AlarmLost";
  }
}
export interface AutoSplitOptions {
  /** 自動 Split の閾値 (バイト)。試験では数十 KiB にして、何度も分割させる。 */
  readonly thresholdBytes: number;
  readonly alarm?: Omit<MetaAlarmOptions, "splitThresholdBytes" | "split" | "faults">;
  /** やり直し・冷却・DDL の印の長さ。短い実行の中でそれらを起こす試験が縮める。 */
  readonly timing?: SplitTiming;
}
/** 番号ごとに独立した TxDO を、txId で振り分けて 1 つに見せる。 */
export type TxRouter = Pick<
  TxDO,
  | "register"
  | "decideCommit"
  | "decideAbort"
  | "inquireOrAbortExpired"
  | "commitAndFinalize"
  | "recordParticipantAck"
  | "forget"
  | "gcDecidedTxns"
  | "hasAnyTxRecords"
  | "countTxRecords"
  | "driveFinalize"
  | "close"
>;
interface Options<P extends CoprocessorPlanBase> {
  seed?: number;
  regions?: 1 | 2 | 4 | 8;
  /**
   * `regions` 個に分ける表 (既定は最初に作った表 1 だけ)。表ごとの全キーは連続区間に収まるので、各表の slot16 空間を
   * それぞれ regions 等分する。Region 数は 1 + splitTables.length × (regions - 1)。
   */
  splitTables?: readonly number[];
  regionSpans?: readonly KeySpan[];
  /** 最初の Region の名前 (既定は r0, r1, …)。 */
  regionIds?: readonly string[];
  // d/ の分割に加え、g/ と u/ の先頭および指定した索引キーで切る。
  indexCuts?: readonly Uint8Array[];
  intentTtlMs?: number;
  skewMs?: readonly number[];
  /** TxDO の数。既定 16 (試験の起動を軽くするため。本番の既定は DEFAULT_TX_STRIPES)。 */
  txStripes?: number;
  maxClockOffsetMs?: number;
  /** Split で生まれる子の時計のずれ (子ごとに順に使い、尽きたら先頭へ戻る)。 */
  childSkewMs?: readonly number[];
  faults?: Faults;
  maxDelayMs?: number;
  duplicateRate?: number;
  dropRate?: number;
  /** 応答を失ってから再送が届くまでの追加の遅れ。Split の切替より長いと、退役した親へ再送が届く。 */
  resendDelayMs?: number;
  restartRate?: number;
  txRestartRate?: number;
  metaRestartRate?: number;
  split?: SplitOptions;
  /** .sst を R2 の GC から守る期間。既定は本番と同じ SST_LEASE_MS。 */
  sstLeaseMs?: number;
  /** 分散問い合わせ (QueryDO と MppExecutor)。固定の期限・試行の時間切れなど。 */
  mpp?: MppOptions;
  /** QueryDO の再起動率。既定は restartRate。 */
  queryRestartRate?: number;
  /** Worker がカタログを借りる期間 (ms)。既定は本番と同じ DEFAULT_CATALOG_LEASE_MS。 */
  catalogLeaseMs?: number;
  /** RPC が宛先のカーネルで処理されるたびに呼ぶ。DDL の各段のような、途中の全ての状態を調べる検査に使う。 */
  onDelivered?: (id: string, method: string) => void;
  coprocessorRunner?: CoprocessorRunner<P>;
  maxBatchRows?: number;
  /** 取引が持つ、読んだ区間の上限 (TxnServices.maxReadSpans)。小さくして、区間を広げる道を通す。 */
  maxReadSpans?: number;
  genMaxBatches?: number;
  /** Region の SQLite 境界で MVCC 表への読取を記録する (I/O 予算オラクル用。挙動は変えない)。 */
  storageProbe?: StorageProbe;
  /** バックアップの置き場 (Q12)。別のクラスタと共有すると、片方で取ったバックアップをもう片方へ復元できる。 */
  backups?: R2Memory;
  /** このクラスタの名前。バックアップの目録に、取った側の接頭辞として残る。 */
  prefix?: string;
  /**
   * 自動 Split (Q3b)。MetaDO のアラーム (本番の MetaAlarmMultiplexer) を載せ、maintain が分割を望む。アラームは自分では鳴らない。
   * 試験が fireMetaAlarm を呼んで鳴らす。省けば、アラームも希望も無い (これまでの試験の実行は変わらない)。
   */
  autoSplit?: AutoSplitOptions;
}

// 表の slot16 空間を n 等分する (軸 B: 表を跨がない切れ目)。索引の切れ目を足すと g/ と u/ の先頭でも切る。
function splitSpans(n: number, tables: readonly number[], indexCuts?: readonly Uint8Array[]): KeySpan[] {
  const cuts = tableSlotCuts(tables, n);
  if (indexCuts) cuts.push(Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX), Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX), ...indexCuts);
  return spansFromCuts(cuts);
}

export function success<T extends { ok: boolean }>(result: T): Extract<T, { ok: true }> {
  if (!result.ok) throw Error("unexpected blocker: " + JSON.stringify(result));
  return result as Extract<T, { ok: true }>;
}

export async function collect<T>(source: AsyncIterable<T>) {
  const result: T[] = [];
  for await (const row of source) result.push(row);
  return result;
}

interface Node {
  db: SqliteBackend;
  descriptor: RegionDescriptor;
  clock: VirtualClock;
  kernel: RegionKernel;
  locks: VolatileLockManager;
}

const META_METHODS: readonly (keyof MetaKernel)[] = [
  "routes",
  "getCatalog",
  "catalogLeaseWaitMs",
  "expireCatalogLease",
  "startOnlineDdl",
  "onlineDdl",
  "activeOnlineDdl",
  "advanceOnlineDdl",
  "recordOnlineDdl",
  "cancelOnlineDdl",
  "planDdl",
  "reserveDdl",
  "holdDdl",
  "stageDdl",
  "sealDdl",
  "finishDdl",
  "nextTableSweep",
  "recordTableSweep",
  "epochWindow",
  "pendingDdlTxId",
  "allocateRowidBlock",
  "bumpRowidCounter",
  "isRegionRetired",
  "markRegionRetired",
  "reserveSplit",
  "commitSplit",
  "abortSplit",
  "unfinishedSplits",
  "markSplitDelivered",
  "exportCatalog",
  "exportRowids",
  "beginRestore",
  "restoreStatus",
  "publishRestore",
  "finishRestore",
  "recordSplitWish",
  "splitWishes",
  "requestSplit",
  "splitRequest",
];

const QUERY_METHODS: readonly Exclude<keyof QueryRpc, "gcQueryExchange">[] = [
  "beginQuery",
  "progress",
  "registerAttempt",
  "registerAttemptCommit",
  "startReduce",
  "publishResult",
  "failQuery",
  "cancelQuery",
];

/**
 * 仮想の時計を進めるループは process.nextTick だけで回り、本物のイベントループを止める。止めたまま 60 秒を過ぎると、vitest の
 * ワーカーは進み具合の報告 (onTaskUpdate) への返事を受け取れずに時間切れになり、全ての試験が通っていても実行が失敗する。
 * この歩数ごとに 1 度だけ回す。待っている本物の仕事は無いので、仮想の時計の順序は変わらない。
 */
const STEPS_PER_EVENT_LOOP_TURN = 1024;
let stepsSinceStart = 0;

export class SimCluster<P extends CoprocessorPlanBase = CoprocessorPlanBase> {
  readonly rt: VirtualRuntime;
  readonly trace: string[] = [];
  private readonly nodes = new Map<string, Node>();
  // DO と同じく、最初に触れたときに作る。
  private readonly txStripes = new Map<number, { db: SqliteBackend; tx: TxDO }>();
  private readonly metaDb = new SqliteBackend();
  private readonly queryDb = new SqliteBackend();
  queryDo: QueryDO;
  /** これまでに作った Worker の写し。最初の 1 つが client と newClient() のもの。 */
  readonly workers: WorkerCache[] = [];
  readonly r2: R2Memory;
  /** 接頭辞の外にある、バックアップの置き場。 */
  readonly backups: R2Memory;
  private children = 0;
  private running = 0;
  private closed = false;
  private readonly network: SeededRng;
  /** Region への RPC の計測 (挙動は変えない)。並行度の上限と呼出回数を試験で確かめる。 */
  inFlightRegionRpcs = 0;
  maxInFlightRegionRpcs = 0;
  readonly regionRpcCounts = new Map<string, number>();
  readonly client: DistributedTxnClient;
  meta: MetaKernel;
  /** MetaDO のアラームの予約 (DO の記憶と同じく、再起動しても残る)。 */
  metaAlarmAt: number | null = null;
  private mux?: MetaAlarmMultiplexer;
  /** 鳴っている最中のアラームが消えたか。消えた実行は、以後どこにも触れられない。 */
  private alarmLost: string | null = null;
  /** いまの呼び出しが、アラームの実行の中からのものか。同じ時に走る他の要求 (ensureArmed) は、アラームと一緒には消えない。 */
  private readonly inAlarm = new AsyncLocalStorage<boolean>();
  private alarmPoints = 0;
  private alarmRunning = false;
  private loseAlarmAt?: (point: string, n: number) => boolean;
  private readonly wishState = new Map<string, Map<string, number>>();

  constructor(private readonly opts: Options<P> = {}) {
    this.rt = new VirtualRuntime(opts.seed ?? 1);
    // UUID や取引側の乱数消費でネットワークの乱数列を進めない。
    this.network = new SeededRng(this.rt.rng.nextUint32());
    const spans = opts.regionSpans ?? splitSpans(opts.regions ?? 4, opts.splitTables ?? [SIM_TABLE_ID], opts.indexCuts);
    for (const [i, span] of spans.entries()) {
      const descriptor = { regionId: opts.regionIds?.[i] ?? "r" + i, routeEpoch: 1, span };
      const clock = this.rt.makeClock(opts.skewMs?.[i] ?? i * 7);
      const db = new SqliteBackend();
      this.nodes.set(descriptor.regionId, {
        descriptor,
        db,
        clock,
        kernel: this.kernel(db, descriptor, clock),
        locks: new VolatileLockManager(this.rt, opts.faults),
      });
    }
    this.meta = new MetaKernel(
      this.metaDb,
      [...this.nodes.values()].map((n) => n.descriptor),
      { clock: this.rt, faults: opts.faults, ...(opts.autoSplit?.timing ? { splitTiming: opts.autoSplit.timing } : {}) },
    );
    this.queryDo = new QueryDO(this.queryDb, this.rt, opts.faults);
    this.r2 = new R2Memory({
      rng: new SeededRng((opts.seed ?? 1) ^ 0x5232),
      dropRate: opts.dropRate,
      delay: () => this.delay(),
      onEvent: (e) => this.trace.push(this.rt.now() + " " + e),
    });
    this.backups =
      opts.backups ??
      new R2Memory({
        rng: new SeededRng((opts.seed ?? 1) ^ 0x4255),
        dropRate: opts.dropRate,
        delay: () => this.delay(),
        onEvent: (e) => this.trace.push(this.rt.now() + " backup " + e),
      });
    this.client = this.newWorker();
  }
  private async delay(extra = 0) {
    if (!this.opts.maxDelayMs) return;
    // run の引数評価が終わってから遅延を入れる。単独の explain などは時計を回さずに実行できる。
    await Promise.resolve();
    if (this.running) await sleep(this.rt, this.network.int(0, this.opts.maxDelayMs + 1) + extra);
  }
  private kernel(db: SqliteBackend, descriptor: RegionDescriptor, clock: VirtualClock, childOf?: ChildOrigin) {
    const probe = this.opts.storageProbe;
    return new RegionKernel(probe ? probe.wrap(descriptor.regionId, db) : db, descriptor, clock, {
      childOf,
      faults: this.opts.faults,
      genMaxBatches: this.opts.genMaxBatches,
      sstLeaseMs: this.opts.sstLeaseMs,
      coprocessorRunner: this.opts.coprocessorRunner as CoprocessorRunner | undefined,
    });
  }
  private coordinator(db: SqliteBackend) {
    return new TxDO(db, this.opts.faults, {
      runtime: this.rt,
      finalize: (id) => {
        if (!this.closed) void this.txRpc.driveFinalize(id).catch(() => {});
      },
    });
  }
  /** Split の子を作る。再送では既にある子 (破棄済みの墓標も含む) をそのまま使う。 */
  provision(descriptor: RegionDescriptor, origin: ChildOrigin) {
    if (this.nodes.has(descriptor.regionId)) return;
    const skews = this.opts.childSkewMs ?? [35, -60, 90, -15];
    const clock = this.rt.makeClock(skews[this.children++ % skews.length]!);
    const db = new SqliteBackend();
    this.nodes.set(descriptor.regionId, {
      descriptor,
      db,
      clock,
      kernel: this.kernel(db, descriptor, clock, origin),
      locks: new VolatileLockManager(this.rt, this.opts.faults),
    });
  }
  /** wrap で一部の RPC を差し替えると、協調側の手順の任意の境目に割り込み・遅延・消失を入れられる。 */
  splitServices(): SplitServices {
    return {
      runtime: this.rt,
      rpc: this.rpc,
      meta: this.metaRpc,
      tx: this.txRpc,
      r2: this.r2,
      provision: (child, origin) =>
        this.dispatch(child.regionId, "provision", () => this.provision(child, origin), origin.splitId),
    };
  }
  splitter(services: SplitServices = this.splitServices()) {
    return new SplitCoordinator(services, this.opts.split);
  }
  get faults(): Faults | undefined {
    return this.opts.faults;
  }
  regionIds() {
    return [...this.nodes.keys()];
  }
  /** Region のディスクに実際に残っている表。退役が本当にデータを消したかを見る。 */
  storedTables(id: string) {
    return this.nodes.get(id)!.db.exec("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name").map((r) => r.name);
  }
  /** Region の latest に残るキー (墓標を含む)。観測器を通さずに直接読む。退役した Region は空。 */
  storedKeys(id: string, span?: KeySpan): Uint8Array[] {
    const db = this.nodes.get(id)!.db;
    if (!db.exec("SELECT 1 FROM sqlite_master WHERE name='latest'").length) return [];
    const rows = span
      ? db.exec("SELECT key FROM latest WHERE key>=? AND key<? ORDER BY key", span.startKey, span.endKey)
      : db.exec("SELECT key FROM latest ORDER BY key");
    return rows.map((r) => r.key as Uint8Array);
  }
  /**
   * RegionDO のアラームが行う保守の 1 回分: WAL を R2 へ流し、必要なら .sst を置き、読まれなくなった世代・墓標・
   * 確定結果を落とす。
   * 開いている取引の時刻 (pins) と保持期間の両方を守る。途中で退役した Region では何もせず終わる。
   */
  async maintain(id: string, opts: { sst: boolean; retentionMs: number; pins: Iterable<HlcBytes> }) {
    const done = { dropped: 0, tombstones: 0, ended: 0 };
    try {
      await flushRegionWalToR2(this.rpc, this.r2, id);
      if (opts.sst) await buildRegionSst(this.rpc, this.r2, id, this.rt.uuid(), this.opts.split?.snapshotPageBytes);
      const region = this.region(id);
      if (region.lifecycle === "retired") return done;
      // GC は DO の中の 1 回の同期実行なので RPC を挟まない。
      const pin = [...opts.pins].sort(compareHlc)[0] ?? null;
      const retention = encodeHlc(decodeHlc(region.issue()).physicalMs - opts.retentionMs, 0);
      while (region.store.gcOldestGeneration(retention, pin)) done.dropped++;
      done.tombstones = region.store.gcTombstones();
      done.ended = region.gcEndedTxns();
      region.gcStagedWrites();
      // 自動 Split を使わない試験では、await を 1 つも足さない (種ごとの実行を変えない)。
      if (this.opts.autoSplit) await this.wishSplit(id);
    } catch (e) {
      if (!(e instanceof NotOwnerError)) throw e;
    }
    return done;
  }
  /** RegionDO のアラームが行う R2 の回収の 1 回分。消したオブジェクトの数を返す。途中で退役した Region では何もせず終わる。 */
  async collectR2Garbage(id: string): Promise<number> {
    try {
      return (await collectRegionGarbage({ rpc: this.rpc, meta: this.metaRpc, r2: this.r2 }, id)).deleted;
    } catch (e) {
      if (!(e instanceof NotOwnerError)) throw e;
      return 0;
    }
  }
  /** c.client と同じ Worker の新しいセッション。カタログ・経路・rowid の写しと、見た時刻を共有する。 */
  newClient(cache = this.workers[0]!) {
    return new DistributedTxnClient({
      runtime: this.rt,
      rpc: this.rpc,
      maxBatchRows: this.opts.maxBatchRows,
      maxReadSpans: this.opts.maxReadSpans,
      intentTtlMs: this.opts.intentTtlMs,
      maxClockOffsetMs: this.opts.maxClockOffsetMs,
      tx: this.txRpc,
      meta: this.metaRpc,
      cache,
      faults: this.opts.faults,
    });
  }
  /** 写しが空の別の Worker のセッション。他の Worker の確定や DDL を、時刻でも写しでも知らされない。 */
  newWorker() {
    // 名前は番号で付ける。UUID を引くと、Worker を足しただけで取引の ID の列が変わる。
    const { catalogLeaseMs } = this.opts;
    const cache = new WorkerCache(this.metaRpc, this.rt, {
      workerId: "w" + this.workers.length,
      catalogLeaseMs,
      txStripes: this.opts.txStripes ?? 16,
    });
    this.workers.push(cache);
    return this.newClient(cache);
  }
  region(id: string) {
    return this.nodes.get(id)!.kernel;
  }
  regionLockStats(id: string) {
    return this.nodes.get(id)!.locks.stats();
  }
  restartRegion(id: string) {
    this.trace.push("restart " + id);
    const node = this.nodes.get(id)!;
    node.locks.clearAll("closed");
    node.locks = new VolatileLockManager(this.rt, this.opts.faults);
    node.db = node.db.crashRestart();
    node.kernel = this.kernel(node.db, node.descriptor, node.clock);
  }
  restartMeta() {
    this.trace.push("restart meta");
    this.meta = new MetaKernel(this.metaDb.crashRestart(), undefined, {
      clock: this.rt,
      faults: this.opts.faults,
      ...(this.opts.autoSplit?.timing ? { splitTiming: this.opts.autoSplit.timing } : {}),
    });
    // アラームの側のメモリ (DDL の進み具合の指紋) も消える。鳴っている最中のアラームの実行も、DO と一緒に消える。
    this.mux = undefined;
    if (this.alarmRunning && this.alarmLost === null) this.alarmLost = "restart meta";
  }

  // ---- 自動 Split (Q3b) ----

  /** アラームの実行の中から呼ぶものを包む。lose が真を返した呼び出しで実行が消え、その後の呼び出しも全て失敗する。 */
  private mortal<T extends object>(kind: string, target: T): T {
    const wrap = (name: string, fn: (...a: unknown[]) => unknown) =>
      (...args: unknown[]) => {
        if (!this.inAlarm.getStore()) return fn(...args);
        const point = `${kind}:${name === "rpc" ? String(args[1]) : name}`;
        if (this.alarmLost === null && this.loseAlarmAt?.(point, this.alarmPoints++)) {
          this.alarmLost = point;
          this.trace.push(this.rt.now() + " meta alarm lost at " + point);
        }
        if (this.alarmLost !== null) return Promise.reject(new AlarmLost(this.alarmLost));
        return fn(...args);
      };
    if (typeof target === "function") return wrap("rpc", target as unknown as (...a: unknown[]) => unknown) as unknown as T;
    return new Proxy(target, {
      get: (t, prop, receiver) => {
        const value = Reflect.get(t, prop, receiver) as unknown;
        return typeof value === "function" && typeof prop === "string"
          ? wrap(prop, (...a: unknown[]) => Reflect.apply(value as (...x: unknown[]) => unknown, t, a))
          : value;
      },
    });
  }
  /** MetaDO のアラーム。本番の MetaHost と同じ配線で、MetaDO 自身への問い合わせは RPC を通さない。 */
  metaMux(): MetaAlarmMultiplexer {
    const auto = this.opts.autoSplit;
    if (!auto) throw Error("autoSplit is off");
    if (this.mux) return this.mux;
    const meta = this.mortal("meta", localMetaRpc(() => this.meta));
    const rpc = this.mortal("region", this.rpc as unknown as object) as unknown as RegionRpc;
    const cache = new WorkerCache(this.metaRpc, this.rt, { workerId: "meta-alarm", catalogLeaseMs: this.opts.catalogLeaseMs });
    const client = new DistributedTxnClient({ runtime: this.rt, rpc, tx: this.txRpc, meta, cache, faults: this.opts.faults });
    const split = this.splitServices();
    this.mux = new MetaAlarmMultiplexer(
      {
        runtime: this.rt,
        meta,
        scheduler: this.mortal("alarm", {
          get: async () => this.metaAlarmAt,
          set: async (at: number) => void (this.metaAlarmAt = at),
          clear: async () => void (this.metaAlarmAt = null),
        }),
        stepDdl: (maxPages) => client.stepOnlineDdl(maxPages),
        splitServices: () => ({
          ...split,
          rpc,
          meta,
          tx: this.mortal("tx", split.tx),
          r2: this.mortal("r2", split.r2),
          provision: this.mortal("provision", { provision: split.provision }).provision,
        }),
      },
      {
        ...auto.alarm,
        ...(auto.timing?.blockedRecheckMs !== undefined ? { blockedRecheckMs: auto.timing.blockedRecheckMs } : {}),
        splitThresholdBytes: auto.thresholdBytes,
        split: this.opts.split,
        faults: this.opts.faults,
      },
    );
    return this.mux;
  }
  /**
   * 期限の来た MetaDO のアラームを 1 回鳴らす。期限の前なら null。lose は、アラームの実行が消える境目を選ぶ
   * (実行の中の何番目の、どの呼び出しか)。消えた回は "lost" を返し、DO のアラームと同じく、少し後にもう一度鳴る。
   */
  async fireMetaAlarm(lose?: (point: string, n: number) => boolean): Promise<MetaAlarmReport | "lost" | null> {
    // 同じ DO のアラームは重ならない。前の実行が終わるまで、次は鳴らない。
    if (this.alarmRunning || this.metaAlarmAt === null || this.metaAlarmAt > this.rt.now()) return null;
    this.alarmRunning = true;
    this.metaAlarmAt = null;
    this.alarmLost = null;
    this.alarmPoints = 0;
    this.loseAlarmAt = lose;
    try {
      return await this.inAlarm.run(true, () => this.metaMux().alarm());
    } catch (e) {
      if (this.alarmLost === null) throw e;
      // 実行が消えた。メモリも消え、予約が残っていなければ、基盤がアラームを鳴らし直す。
      this.mux = undefined;
      if (this.metaAlarmAt === null) this.metaAlarmAt = this.rt.now() + 2_000;
      return "lost";
    } finally {
      this.alarmLost = null;
      this.loseAlarmAt = undefined;
      this.alarmRunning = false;
    }
  }
  /** Region の保守の「大きくなっていれば分割を望む」。本番の RegionMaintenance と同じ関数を使う。 */
  async wishSplit(id: string): Promise<MaintenanceReport["split"]> {
    const auto = this.opts.autoSplit;
    if (!auto) return undefined;
    let state = this.wishState.get(id);
    if (!state) this.wishState.set(id, (state = new Map()));
    const s = state;
    return wishSplitIfLarge(
      {
        regionId: id,
        kernel: () => this.region(id),
        meta: () => this.metaRpc,
        thresholdBytes: auto.thresholdBytes,
        state: { get: (k) => s.get(k), set: (k, v) => void s.set(k, v), del: (k) => void s.delete(k) },
        pause: () => (this.running ? sleep(this.rt, 0) : Promise.resolve()),
        faults: this.opts.faults,
      },
      this.rt.now(),
    );
  }
  restartQuery() {
    this.trace.push("restart query");
    this.queryDo = new QueryDO(this.queryDb.crashRestart(), this.rt, this.opts.faults);
  }
  /** QueryDO のディスクに残る行の数。 */
  storedQueryRows() {
    const count = (table: string) => this.queryDb.exec(`SELECT count(*) AS n FROM ${table}`)[0]!.n as number;
    return { queries: count("queries"), attempts: count("attempt_objects"), winners: count("task_winners") };
  }
  /** 勝者の出力のキーと、それを書いた試行。段とタスクの順。 */
  storedWinners(queryId: string) {
    return this.queryDb
      .exec("SELECT * FROM task_winners WHERE query_id=? ORDER BY stage_id,task_id", queryId)
      .map((r) => ({ stageId: r.stage_id as number, taskId: r.task_id as number, attemptId: r.winning_attempt_id as string, key: r.exchange_key as string }));
  }
  /** MppExecutorDO 1 つ分。overrides で R2 や RPC を差し替えると、実行の途中の停止や遅延を入れられる。 */
  executor(overrides: Partial<MppExecutorServices> = {}) {
    const cache = new WorkerCache(this.metaRpc, this.rt, { workerId: "mpp" });
    const services = { runtime: this.rt, rpc: this.rpc, meta: this.metaRpc, tx: this.txRpc, r2: this.r2, query: this.queryRpc };
    const backup = { backups: this.backups, backupFaults: this.opts.faults, digest: sha256 };
    return new MppExecutor({ ...services, ...backup, cache, faults: this.opts.faults, ...overrides }, this.opts.mpp);
  }
  /** Tier 2 の問い合わせを進める Worker。経路とカタログの写しは c.client と共有する。 */
  mpp(executor: ExecutorRpc = this.executorRpc, cache = this.workers[0]!, options: MppOptions = {}) {
    const services = { runtime: this.rt, rpc: this.rpc, meta: this.metaRpc, tx: this.txRpc, query: this.queryRpc, executor, cache };
    return new MppEngine(services, { ...this.opts.mpp, ...options });
  }
  /** バックアップと復元の進行役が使う一式。overrides で RPC や置き場を差し替えると、手順の境目に割り込める。 */
  backupServices(overrides: Partial<RestoreServices> = {}): RestoreServices {
    return {
      runtime: this.rt,
      rpc: this.rpc,
      meta: this.metaRpc,
      tx: this.txRpc,
      cache: this.workers[0]!,
      backups: this.backups,
      executor: this.backupExecutorRpc,
      sourcePrefix: this.opts.prefix ?? "",
      faults: this.opts.faults,
      digest: sha256,
      provision: (child, origin) =>
        this.dispatch(child.regionId, "provision", () => this.provision(child, origin), origin.splitId),
      ...overrides,
    };
  }
  backup(options: BackupOptions = {}, overrides: Partial<RestoreServices> = {}) {
    return new BackupDriver(this.backupServices(overrides), { ...this.opts.mpp, ...options });
  }
  restorer(options: RestoreOptions = {}, overrides: Partial<RestoreServices> = {}) {
    return new RestoreDriver(this.backupServices(overrides), options);
  }
  txStripeOf(txId: string) {
    return txStripeIndex(txId, this.opts.txStripes ?? 16);
  }
  txStripe(index: number) {
    let stripe = this.txStripes.get(index);
    if (!stripe) {
      const db = new SqliteBackend();
      this.txStripes.set(index, (stripe = { db, tx: this.coordinator(db) }));
    }
    return stripe.tx;
  }
  /** 全ての TxDO のディスクに残る取引の記録と参加者の行の数。 */
  storedTxRows() {
    const count = (table: string) =>
      [...this.txStripes.values()].reduce((n, { db }) => n + (db.exec(`SELECT count(*) AS n FROM ${table}`)[0]!.n as number), 0);
    return { records: count("tx_records"), participants: count("participants") };
  }
  /** 1 つの TxDO を再起動する。番号を省けば、これまでに使われた全ての TxDO を順に再起動する。 */
  async restartTx(index?: number) {
    for (const i of index === undefined ? [...this.txStripes.keys()].sort((a, b) => a - b) : [index]) {
      this.trace.push("restart tx " + i);
      this.txStripe(i).close();
      const db = this.txStripes.get(i)!.db.crashRestart();
      const tx = this.coordinator(db);
      this.txStripes.set(i, { db, tx });
      await tx.recoverOnRestart(this.rpc, this.metaRpc);
    }
  }
  /** Cloudflare DO の無通信退避 (メモリ破棄→永続 SQLite から冷起動) を模擬する。 */
  async evictTx(index?: number) {
    for (const i of index === undefined ? [...this.txStripes.keys()].sort((a, b) => a - b) : [index]) {
      this.trace.push("evict tx " + i);
      this.txStripe(i).close();
      const { db } = this.txStripes.get(i)!;
      const tx = this.coordinator(db);
      this.txStripes.set(i, { db, tx });
      await tx.recoverOnRestart(this.rpc, this.metaRpc);
    }
  }
  private readonly txFor = (txId: string) => this.txStripe(this.txStripeOf(txId));
  readonly tx: TxRouter = {
    register: (id, ...args) => this.txFor(id).register(id, ...args),
    decideCommit: (id, ts) => this.txFor(id).decideCommit(id, ts),
    decideAbort: (id, expiresAtMs) => this.txFor(id).decideAbort(id, expiresAtMs),
    inquireOrAbortExpired: (id, now, opts) => this.txFor(id).inquireOrAbortExpired(id, now, opts),
    commitAndFinalize: (req, rpc, meta) => this.txFor(req.txId).commitAndFinalize(req, rpc, meta),
    recordParticipantAck: (id, region) => this.txFor(id).recordParticipantAck(id, region),
    forget: (id) => this.txFor(id).forget(id),
    gcDecidedTxns: (...args) => [...this.txStripes.values()].reduce((n, { tx }) => n + tx.gcDecidedTxns(...args), 0),
    hasAnyTxRecords: () => [...this.txStripes.values()].some(({ tx }) => tx.hasAnyTxRecords()),
    countTxRecords: () => [...this.txStripes.values()].reduce((n, { tx }) => n + tx.countTxRecords(), 0),
    driveFinalize: (id, ...args) => this.txFor(id).driveFinalize(id, ...args),
    close: () => {
      for (const { tx } of this.txStripes.values()) tx.close();
    },
  };

  // 全宛先で遅延の後にカーネルを引き直す。応答の喪失は論理 RPC ごとに最大 1 回。
  private dispatch<T>(id: string, method: string, send: () => T | Promise<T>, txId = ""): Promise<T> {
    const { opts, rt } = this;
    const token = id + " " + method + " " + txId;
    let lost = false;
    return deliver(async () => {
      await this.delay(lost ? (opts.resendDelayMs ?? 0) : 0);
      this.trace.push(rt.now() + " " + token);
      const result = send();
      const response = result instanceof Promise ? await result : result;
      opts.onDelivered?.(id, method);
      const restartRate = id === "query" ? (opts.queryRestartRate ?? opts.restartRate) : id === "tx" ? opts.txRestartRate : id === "meta" ? (opts.metaRestartRate ?? opts.restartRate) : opts.restartRate;
      if (this.network.bool(restartRate ?? 0)) {
        if (id === "tx") await this.restartTx(this.txStripeOf(txId));
        else if (id === "meta") this.restartMeta();
        else if (id === "query") this.restartQuery();
        // MppExecutor は状態を持たないので、再起動しても何も変わらない。
        else if (id !== "mpp") this.restartRegion(id);
      }
      if (this.network.bool(opts.duplicateRate ?? 0)) {
        this.trace.push("duplicate " + token);
        await send();
      }
      if (!lost && this.network.bool(opts.dropRate ?? 0)) {
        lost = true;
        this.trace.push("lost " + token);
        throw new ResponseLost(token);
      }
      return response;
    });
  }

  /** Region RPC の計測値を 0 に戻す (いま飛んでいる RPC の数はそのまま)。 */
  resetRpcStats() {
    this.maxInFlightRegionRpcs = this.inFlightRegionRpcs;
    this.regionRpcCounts.clear();
  }

  readonly rpc: RegionRpc = ((id: string, method: RegionMethod, ...args: unknown[]) => {
    const req: unknown = args[0];
    this.regionRpcCounts.set(method, (this.regionRpcCounts.get(method) ?? 0) + 1);
    this.maxInFlightRegionRpcs = Math.max(this.maxInFlightRegionRpcs, ++this.inFlightRegionRpcs);
    // 応答の帰りは仮想時間を使わないので、カーネルが要求を処理した時点で飛行中から外す。
    // 約束を包むと継続の順序 (= 種ごとの実行) が変わるので、計測のために包まない。
    let arrived = false;
    return this.dispatch(
      id,
      method,
      () => {
        if (!arrived) {
          arrived = true;
          this.inFlightRegionRpcs--;
        }
        const node = this.nodes.get(id)!;
        return executeRegionRpc(() => this.region(id), node.locks, method, args);
      },
      req && typeof req === "object" && "txId" in req ? String(req.txId) : "",
    );
  }) as RegionRpc;

  readonly metaRpc = Object.fromEntries(
    META_METHODS.map((method) => [
      method,
      (...args: unknown[]) =>
        this.dispatch("meta", method, this.opts.autoSplit ? async () => {
          const result = Reflect.apply(this.meta[method], this.meta, args) as unknown;
          // 本番の MetaHost.call と同じく、仕事を受けたらアラームの予約を見直す。
          if (metaWorkNeedsAlarm(method, META_WORK_METHODS, this.opts.faults)) await this.metaMux().ensureArmed();
          return result;
        } : () => Reflect.apply(this.meta[method], this.meta, args),
          /Ddl$|Split$/.test(method) && typeof args[0] === "string" ? args[0] : ""),
    ]),
  ) as unknown as MetaRpc;

  readonly queryRpc = {
    ...Object.fromEntries(
      QUERY_METHODS.map((method) => [
        method,
        (...args: unknown[]) =>
          this.dispatch("query", method, () => Reflect.apply(this.queryDo[method] as (...a: unknown[]) => unknown, this.queryDo, args), String(args[0])),
      ]),
    ),
    gcQueryExchange: (queryId: string) =>
      this.dispatch("query", "gcQueryExchange", () => this.queryDo.gcQueryExchange(queryId, this.r2), queryId),
  } as unknown as QueryRpc;
  /** タスクごとに新しい MppExecutorDO へ送る。 */
  readonly executorRpc: ExecutorRpc = {
    runMap: (task) =>
      this.dispatch("mpp", "runMap", () => this.executor().runMap(task), `${task.queryId}/${task.stageId}/${task.taskId}`),
    runReduce: (queryId) => this.dispatch("mpp", "runReduce", () => this.executor().runReduce(queryId), queryId),
  };

  /** 実行ごとに新しい MppExecutorDO へ送る。 */
  readonly backupExecutorRpc: BackupExecutorRpc = {
    runBackup: (task) => this.dispatch("mpp", "runBackup", () => this.executor().runBackup(task), `${task.backupId}/${task.attempt}`),
    runRestore: (task) => this.dispatch("mpp", "runRestore", () => this.executor().runRestore(task), `${task.backupId}/${task.region.regionId}`),
  };

  readonly txRpc: TxRpc = {
    register: (...args) => this.dispatch("tx", "register", () => this.tx.register(...args), args[0]),
    decideAbort: (id, expiresAtMs) => this.dispatch("tx", "decideAbort", () => this.tx.decideAbort(id, expiresAtMs), id),
    decideCommit: (id, ts) => this.dispatch("tx", "decideCommit", () => this.tx.decideCommit(id, ts), id),
    inquireOrAbortExpired: (id, now, opts) =>
      this.dispatch("tx", "inquireOrAbortExpired", () => this.tx.inquireOrAbortExpired(id, now, opts), id),
    driveFinalize: (id, reply) => this.dispatch("tx", "driveFinalize", () => this.tx.driveFinalize(id, this.rpc, this.metaRpc, reply), id),
    commitAndFinalize: (req) =>
      this.dispatch("tx", "commitAndFinalize", () => this.tx.commitAndFinalize(req, this.rpc, this.metaRpc), req.txId),
    forget: (id) => this.dispatch("tx", "forget", () => this.tx.forget(id), id),
  };

  /** SIM_STALL=1 のとき、止まった実行の最後の様子を誤りに添える (調べるためだけ)。 */
  private stallReport(): string {
    if (!process.env.SIM_STALL) return "";
    const routes = this.meta.routes().map((r) => `${r.regionId}:${this.region(r.regionId).lifecycle}`);
    return "\n" + JSON.stringify({
      now: this.rt.now(), routes, unfinished: this.meta.unfinishedSplits().map((u) => [u.plan.splitId, u.state]),
      wishes: this.meta.splitWishes(), pendingDdl: this.meta.pendingDdlTxId(), online: this.meta.activeOnlineDdl()?.jobId ?? null,
      alarmAt: this.metaAlarmAt, ddlWaiting: this.meta.ddlWaiting(),
    }) + "\n" + this.trace.slice(-60).join("\n");
  }
  async run<T>(task: Promise<T>): Promise<T> {
    let done = false;
    task.then(
      () => {
        done = true;
      },
      () => {
        done = true;
      },
    );
    this.running++;
    try {
      for (let i = 0; !done; i++) {
        if (i >= 1_000_000) throw Error("simulation stalled" + this.stallReport());
        // RPC の継続を流し切る前に次の期限アラームまで仮想時計を飛ばさない。
        await new Promise<void>((resolve) => process.nextTick(resolve));
        if (++stepsSinceStart % STEPS_PER_EVENT_LOOP_TURN === 0) await new Promise<void>((resolve) => setImmediate(resolve));
        if (!done) await this.rt.step();
      }
      return await task;
    } finally {
      this.running--;
    }
  }

  close() {
    this.closed = true;
    this.tx.close();
    for (const node of this.nodes.values()) {
      node.locks.clearAll("closed");
      node.db.close();
    }
    for (const { db } of this.txStripes.values()) db.close();
    this.metaDb.close();
    this.queryDb.close();
  }
}
