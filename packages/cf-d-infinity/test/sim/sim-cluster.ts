import { KEY_PREFIX_DATA } from "../../src/codec/key";
import {
  KEYSPACE_END,
  KEYSPACE_START,
  type CoprocessorPlanBase,
  type CoprocessorRunner,
  type RegionDescriptor,
} from "../../src/contracts/phase1";
import { MetaKernel } from "../../src/meta/meta-kernel";
import {
  RegionKernel,
  type RegionFaults,
  type RegionMethod,
  type RegionRpc,
} from "../../src/region/region-kernel";
import { sleep } from "../../src/runtime";
import { DistributedTxnClient } from "../../src/txn/txn-client";
import { ResponseLost, TxDO, type TxFaults } from "../../src/txn/txdo";
import { SqliteBackend } from "./sqlite-backend";
import { VirtualRuntime, type VirtualClock } from "./virtual-runtime";

export type Faults = RegionFaults & TxFaults;
interface Options<P extends CoprocessorPlanBase> {
  seed?: number;
  regions?: 1 | 2 | 4 | 8;
  skewMs?: readonly number[];
  faults?: Faults;
  maxDelayMs?: number;
  duplicateRate?: number;
  dropRate?: number;
  restartRate?: number;
  coprocessorRunner?: CoprocessorRunner<P>;
  maxBatchRows?: number;
  genMaxBatches?: number;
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

export class SimCluster<P extends CoprocessorPlanBase = CoprocessorPlanBase> {
  readonly rt: VirtualRuntime;
  readonly trace: string[] = [];
  private readonly nodes = new Map<string, Node>();
  private readonly txDb = new SqliteBackend();
  private readonly metaDb = new SqliteBackend();
  private readonly dropped = new Set<string>();
  readonly client: DistributedTxnClient;
  tx: TxDO;
  meta: MetaKernel;

  constructor(private readonly opts: Options<P> = {}) {
    this.rt = new VirtualRuntime(opts.seed ?? 1);
    const n = opts.regions ?? 4;
    const cut = (i: number) =>
      i === 0 ? KEYSPACE_START : i === n ? KEYSPACE_END : Uint8Array.of(KEY_PREFIX_DATA, (i * 256) / n);
    for (let i = 0; i < n; i++) {
      const descriptor = { regionId: "r" + i, routeEpoch: 1, span: { startKey: cut(i), endKey: cut(i + 1) } };
      const clock = this.rt.makeClock(opts.skewMs?.[i] ?? i * 7);
      const db = new SqliteBackend();
      this.nodes.set(descriptor.regionId, { descriptor, db, clock, kernel: this.kernel(db, descriptor, clock) });
    }
    this.meta = new MetaKernel(
      this.metaDb,
      [...this.nodes.values()].map((n) => n.descriptor),
    );
    this.tx = new TxDO(this.txDb, opts.faults);
    this.client = this.newClient();
  }
  private kernel(db: SqliteBackend, descriptor: RegionDescriptor, clock: VirtualClock) {
    return new RegionKernel(db, descriptor, clock, {
      faults: this.opts.faults,
      genMaxBatches: this.opts.genMaxBatches,
      coprocessorRunner: this.opts.coprocessorRunner as CoprocessorRunner | undefined,
    });
  }
  newClient() {
    const cluster = this;
    return new DistributedTxnClient({
      runtime: this.rt,
      rpc: this.rpc,
      maxBatchRows: this.opts.maxBatchRows,
      get tx() {
        return cluster.tx;
      },
      get meta() {
        return cluster.meta;
      },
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
    this.meta = new MetaKernel(this.metaDb.crashRestart());
  }
  async restartTx() {
    this.trace.push("restart tx");
    this.tx = new TxDO(this.txDb.crashRestart(), this.opts.faults);
    await this.tx.recoverOnRestart(this.rpc, this.meta);
  }

  // 遅延後に宛先を引き直す。再起動前の JS インスタンスに配達しない。
  readonly rpc: RegionRpc = async <K extends RegionMethod>(
    id: string,
    method: K,
    ...args: Parameters<RegionKernel[K]>
  ) => {
    const { opts, rt } = this;
    if (opts.maxDelayMs) await sleep(rt, rt.rng.int(0, opts.maxDelayMs + 1));
    const request = args[0];
    const token = id + " " + method + " " + (request && "txId" in request ? request.txId : "");
    this.trace.push(rt.now() + " " + token);
    const send = () =>
      Reflect.apply(this.region(id)[method], this.region(id), args) as ReturnType<RegionKernel[K]>;
    const response = send();
    if (rt.rng.bool(opts.restartRate ?? 0)) this.restartRegion(id);
    if (rt.rng.bool(opts.duplicateRate ?? 0)) {
      this.trace.push("duplicate " + token);
      send();
    }
    // 1 メッセージにつき最初の応答のみ捨て、再送時は必ず応答を返す。
    if (request && "txId" in request && !this.dropped.has(token) && rt.rng.bool(opts.dropRate ?? 0)) {
      this.dropped.add(token);
      this.trace.push("lost " + token);
      throw new ResponseLost(token);
    }
    return response;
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
    for (let i = 0; !done; i++) {
      if (i >= 100_000) throw Error("simulation stalled");
      await this.rt.step();
    }
    return task;
  }

  close() {
    for (const node of this.nodes.values()) node.db.close();
    this.txDb.close();
    this.metaDb.close();
  }
}
