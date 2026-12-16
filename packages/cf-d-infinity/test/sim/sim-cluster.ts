import { compareBytes, KEY_PREFIX_DATA, KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX } from "../../src/codec/key";
import {
  KEYSPACE_END,
  KEYSPACE_START,
  type CoprocessorPlanBase,
  type CoprocessorRunner,
  type KeySpan,
  type RegionDescriptor,
} from "../../src/contracts/phase1";
import { NotOwnerError } from "../../src/errors";
import { compareHlc, decodeHlc, encodeHlc, type HlcBytes } from "../../src/hlc";
import { MetaKernel, type MetaFaults, type MetaRpc } from "../../src/meta/meta-kernel";
import { buildRegionSst, flushRegionWalToR2 } from "../../src/r2/wal-sst";
import {
  RegionKernel,
  type ChildOrigin,
  type RegionFaults,
  type RegionMethod,
  type RegionRpc,
} from "../../src/region/region-kernel";
import { sleep } from "../../src/runtime";
import { SplitCoordinator, type SplitOptions, type SplitServices } from "../../src/split/split-coordinator";
import { DistributedTxnClient } from "../../src/txn/txn-client";
import { deliver, ResponseLost, TxDO, type TxFaults, type TxRpc } from "../../src/txn/txdo";
import { R2Memory } from "./r2-memory";
import { SqliteBackend } from "./sqlite-backend";
import { SeededRng, VirtualRuntime, type VirtualClock } from "./virtual-runtime";

export type Faults = RegionFaults & TxFaults & MetaFaults;
interface Options<P extends CoprocessorPlanBase> {
  seed?: number;
  regions?: 1 | 2 | 4 | 8;
  regionSpans?: readonly KeySpan[];
  // d/ の分割に加え、g/ と u/ の先頭および指定した索引キーで切る。
  indexCuts?: readonly Uint8Array[];
  intentTtlMs?: number;
  skewMs?: readonly number[];
  metaSkewMs?: number;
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
  coprocessorRunner?: CoprocessorRunner<P>;
  maxBatchRows?: number;
  genMaxBatches?: number;
}

function splitSpans(n: number, indexCuts?: readonly Uint8Array[]): KeySpan[] {
  const cuts: Uint8Array[] = [KEYSPACE_START];
  for (let i = 1; i < n; i++) cuts.push(Uint8Array.of(KEY_PREFIX_DATA, (i * 256) / n));
  if (indexCuts) {
    cuts.push(Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX), Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX), ...indexCuts);
    cuts.sort(compareBytes);
  }
  cuts.push(KEYSPACE_END);
  return cuts.slice(1).map((endKey, i) => ({ startKey: cuts[i]!, endKey }));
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
}

const META_METHODS: readonly (keyof MetaKernel)[] = [
  "begin",
  "witnessCommit",
  "routes",
  "getCatalog",
  "planDdl",
  "reserveDdl",
  "finishDdl",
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
];

export class SimCluster<P extends CoprocessorPlanBase = CoprocessorPlanBase> {
  readonly rt: VirtualRuntime;
  readonly trace: string[] = [];
  private readonly nodes = new Map<string, Node>();
  private readonly txDb = new SqliteBackend();
  private readonly metaDb = new SqliteBackend();
  private readonly metaClock: VirtualClock;
  readonly r2: R2Memory;
  private children = 0;
  private running = 0;
  private closed = false;
  private readonly network: SeededRng;
  readonly client: DistributedTxnClient;
  tx: TxDO;
  meta: MetaKernel;

  constructor(private readonly opts: Options<P> = {}) {
    this.rt = new VirtualRuntime(opts.seed ?? 1);
    // UUID や取引側の乱数消費でネットワークの乱数列を進めない。
    this.network = new SeededRng(this.rt.rng.nextUint32());
    const spans = opts.regionSpans ?? splitSpans(opts.regions ?? 4, opts.indexCuts);
    for (const [i, span] of spans.entries()) {
      const descriptor = { regionId: "r" + i, routeEpoch: 1, span };
      const clock = this.rt.makeClock(opts.skewMs?.[i] ?? i * 7);
      const db = new SqliteBackend();
      this.nodes.set(descriptor.regionId, { descriptor, db, clock, kernel: this.kernel(db, descriptor, clock) });
    }
    this.metaClock = this.rt.makeClock(opts.metaSkewMs ?? 0);
    this.meta = new MetaKernel(
      this.metaDb,
      [...this.nodes.values()].map((n) => n.descriptor),
      { clock: this.metaClock, faults: opts.faults },
    );
    this.r2 = new R2Memory({
      rng: new SeededRng((opts.seed ?? 1) ^ 0x5232),
      dropRate: opts.dropRate,
      delay: () => this.delay(),
      onEvent: (e) => this.trace.push(this.rt.now() + " " + e),
    });
    this.tx = this.coordinator(this.txDb);
    this.client = this.newClient();
  }
  private async delay(extra = 0) {
    if (!this.opts.maxDelayMs) return;
    // run の引数評価が終わってから遅延を入れる。単独の explain などは時計を回さずに実行できる。
    await Promise.resolve();
    if (this.running) await sleep(this.rt, this.network.int(0, this.opts.maxDelayMs + 1) + extra);
  }
  private kernel(db: SqliteBackend, descriptor: RegionDescriptor, clock: VirtualClock, childOf?: ChildOrigin) {
    return new RegionKernel(db, descriptor, clock, {
      childOf,
      faults: this.opts.faults,
      genMaxBatches: this.opts.genMaxBatches,
      coprocessorRunner: this.opts.coprocessorRunner as CoprocessorRunner | undefined,
    });
  }
  private coordinator(db: SqliteBackend) {
    return new TxDO(db, this.opts.faults, {
      runtime: this.rt,
      finalize: (id) => {
        if (this.closed) return;
        void this.txRpc
          .driveFinalize(id)
          .then(() => (this.closed ? undefined : this.txRpc.forget(id)))
          .catch(() => {});
      },
    });
  }
  /** Split の子を作る。再送では既にある子 (破棄済みの墓標も含む) をそのまま使う。 */
  provision(descriptor: RegionDescriptor, origin: ChildOrigin) {
    if (this.nodes.has(descriptor.regionId)) return;
    const skews = this.opts.childSkewMs ?? [35, -60, 90, -15];
    const clock = this.rt.makeClock(skews[this.children++ % skews.length]!);
    const db = new SqliteBackend();
    this.nodes.set(descriptor.regionId, { descriptor, db, clock, kernel: this.kernel(db, descriptor, clock, origin) });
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
  regionIds() {
    return [...this.nodes.keys()];
  }
  /** Region のディスクに実際に残っている表。退役が本当にデータを消したかを見る。 */
  storedTables(id: string) {
    return this.nodes.get(id)!.db.exec("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name").map((r) => r.name);
  }
  /**
   * RegionDO のアラームが行う保守の 1 回分: WAL を R2 へ流し、必要なら .sst を置き、読まれなくなった世代と墓標を落とす。
   * 開いている取引の時刻 (pins) と保持期間の両方を守る。途中で退役した Region では何もせず終わる。
   */
  async maintain(id: string, opts: { sst: boolean; retentionMs: number; pins: Iterable<HlcBytes> }) {
    const done = { dropped: 0, tombstones: 0 };
    try {
      await flushRegionWalToR2(this.rpc, this.r2, id);
      const sst = opts.sst ? await buildRegionSst(this.rpc, this.r2, id) : undefined;
      const region = this.region(id);
      if (region.lifecycle === "retired") return done;
      // GC は DO の中の 1 回の同期実行なので RPC を挟まない。
      const pin = [...opts.pins].sort(compareHlc)[0] ?? null;
      const retention = encodeHlc(decodeHlc(region.issue()).physicalMs - opts.retentionMs, 0);
      while (region.store.gcOldestGeneration(retention, pin)) done.dropped++;
      if (sst) done.tombstones = region.store.gcObsoleteTombstones(sst.seq, region.store.lowWater);
    } catch (e) {
      if (!(e instanceof NotOwnerError)) throw e;
    }
    return done;
  }
  newClient() {
    return new DistributedTxnClient({
      runtime: this.rt,
      rpc: this.rpc,
      maxBatchRows: this.opts.maxBatchRows,
      intentTtlMs: this.opts.intentTtlMs,
      tx: this.txRpc,
      meta: this.metaRpc,
    });
  }
  region(id: string) {
    return this.nodes.get(id)!.kernel;
  }
  restartRegion(id: string) {
    this.trace.push("restart " + id);
    const node = this.nodes.get(id)!;
    node.db = node.db.crashRestart();
    node.kernel = this.kernel(node.db, node.descriptor, node.clock);
  }
  restartMeta() {
    this.trace.push("restart meta");
    this.meta = new MetaKernel(this.metaDb.crashRestart(), undefined, { clock: this.metaClock, faults: this.opts.faults });
  }
  async restartTx() {
    this.trace.push("restart tx");
    this.tx.close();
    this.tx = this.coordinator(this.txDb.crashRestart());
    await this.tx.recoverOnRestart(this.rpc, this.metaRpc);
  }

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
      const restartRate = id === "tx" ? opts.txRestartRate : id === "meta" ? (opts.metaRestartRate ?? opts.restartRate) : opts.restartRate;
      if (this.network.bool(restartRate ?? 0)) {
        if (id === "tx") await this.restartTx();
        else if (id === "meta") this.restartMeta();
        else this.restartRegion(id);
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

  readonly rpc: RegionRpc = <K extends RegionMethod>(id: string, method: K, ...args: Parameters<RegionKernel[K]>) => {
    const req: unknown = args[0];
    return this.dispatch(id, method,
      () => Reflect.apply(this.region(id)[method], this.region(id), args) as ReturnType<RegionKernel[K]>,
      req && typeof req === "object" && "txId" in req ? String(req.txId) : "");
  };

  readonly metaRpc = Object.fromEntries(
    META_METHODS.map((method) => [
      method,
      (...args: unknown[]) =>
        this.dispatch("meta", method, () => Reflect.apply(this.meta[method], this.meta, args),
          /Ddl$|Split$/.test(method) && typeof args[0] === "string" ? args[0] : ""),
    ]),
  ) as unknown as MetaRpc;

  readonly txRpc: TxRpc = {
    register: (...args) => this.dispatch("tx", "register", () => this.tx.register(...args), args[0]),
    decideAbort: (id) => this.dispatch("tx", "decideAbort", () => this.tx.decideAbort(id), id),
    decideCommit: (id, ts) => this.dispatch("tx", "decideCommit", () => this.tx.decideCommit(id, ts), id),
    inquireOrAbortExpired: (id, now) => this.dispatch("tx", "inquireOrAbortExpired", () => this.tx.inquireOrAbortExpired(id, now), id),
    driveFinalize: (id, reply) => this.dispatch("tx", "driveFinalize", () => this.tx.driveFinalize(id, this.rpc, this.metaRpc, reply), id),
    forget: (id) => this.dispatch("tx", "forget", () => this.tx.forget(id), id),
  };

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
        if (i >= 1_000_000) throw Error("simulation stalled");
        // RPC の継続を流し切る前に次の期限アラームまで仮想時計を飛ばさない。
        await new Promise<void>((resolve) => process.nextTick(resolve));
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
    for (const node of this.nodes.values()) node.db.close();
    this.txDb.close();
    this.metaDb.close();
  }
}
