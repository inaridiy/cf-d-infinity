// MetaDO: 経路・カタログ・Split の決定・rowid の採番の唯一の権威 (クラスタに 1 つ。名前は "meta")。
//
// MetaKernel を包むだけの DO と、協調側が消えた仕事 (オンライン DDL・DROP TABLE の掃除・Split) を片付けるアラーム
// (src/meta/meta-alarm.ts)。DDL と Split の状態を変える要求を受けるたびに、片付ける仕事があればアラームを予約する。

import { DurableObject } from "cloudflare:workers";
import type { RegionDescriptor } from "../contracts/phase1";
import { MetaAlarmMultiplexer, type MetaAlarmOptions, type MetaAlarmReport } from "../meta/meta-alarm";
import { MetaKernel, type MetaRpc } from "../meta/meta-kernel";
import type { R2BucketBackend } from "../r2/r2-backend";
import type { RegionRpc } from "../region/region-kernel";
import { systemRuntime, type Runtime } from "../runtime";
import { SplitCoordinator, type SplitServices } from "../split/split-coordinator";
import type { SqliteKvBackend } from "../storage/backend";
import type { AlarmScheduler } from "../txn/tx-alarm";
import { DistributedTxnClient } from "../txn/txn-client";
import type { TxRpc } from "../txn/txdo";
import { WorkerCache } from "../txn/worker-cache";
import { cloudflareR2 } from "./r2-bucket-adapter";
import { doAlarmScheduler } from "./region-do";
import { cloudflareSqlite } from "./sqlite-storage-adapter";
import {
  catalogLeaseMsOf,
  kernelEnvelope,
  localMetaRpc,
  META_METHODS,
  META_WORK_METHODS,
  PRODUCTION_CATALOG_LEASE_MS,
  provisionOverStubs,
  servicesFromEnv,
  type DinfEnv,
  type KernelEnvelope,
  type NamespaceLike,
  type RegionStubLike,
} from "./worker-rpc";

const META_METHOD_SET: ReadonlySet<string> = new Set(META_METHODS);

/** DINF_INITIAL_ROUTES (JSON) を読む。[{ regionId, start, end }] で、start と end は 16 進のキー。経路の epoch は 1。 */
export function parseInitialRoutes(json: string | undefined): RegionDescriptor[] | undefined {
  if (!json) return undefined;
  const raw = JSON.parse(json) as { regionId: string; start: string; end: string }[];
  const hex = (s: string) => Uint8Array.from(s.match(/../g) ?? [], (h) => parseInt(h, 16));
  return raw.map((r) => ({ regionId: r.regionId, routeEpoch: 1, span: { startKey: hex(r.start), endKey: hex(r.end) } }));
}

export interface MetaHostDeps {
  readonly db: SqliteKvBackend;
  readonly scheduler: AlarmScheduler;
  readonly runtime: Runtime;
  readonly rpc: RegionRpc;
  readonly tx: TxRpc;
  readonly r2: R2BucketBackend;
  readonly provision: SplitServices["provision"];
  readonly initialRoutes?: readonly RegionDescriptor[];
  readonly alarm?: MetaAlarmOptions;
  readonly catalogLeaseMs?: number;
}

/** MetaDO の中身 (Cloudflare の型に依らない。試験は直接これを使う)。 */
export class MetaHost {
  readonly kernel: MetaKernel;
  readonly meta: MetaRpc;
  readonly mux: MetaAlarmMultiplexer;
  private client?: DistributedTxnClient;

  constructor(private readonly deps: MetaHostDeps) {
    this.kernel = new MetaKernel(deps.db, deps.initialRoutes, { clock: deps.runtime });
    const kernel = this.kernel;
    this.meta = localMetaRpc(() => kernel);
    this.mux = new MetaAlarmMultiplexer(
      {
        runtime: deps.runtime,
        db: deps.db,
        meta: this.meta,
        scheduler: deps.scheduler,
        stepDdl: (maxPages) => this.ddlClient().stepOnlineDdl(maxPages),
        recoverSplits: (meta) => new SplitCoordinator({ ...this.splitServices(), meta }).recover(),
      },
      deps.alarm,
    );
  }

  splitServices(): SplitServices {
    const { runtime, rpc, tx, r2, provision } = this.deps;
    return { runtime, rpc, meta: this.meta, tx, r2, provision };
  }

  /** アラームが DDL を進めるときの取引の入口。MetaDO 自身への問い合わせは RPC を介さない。 */
  private ddlClient() {
    const { runtime, rpc, tx, catalogLeaseMs } = this.deps;
    this.client ??= new DistributedTxnClient({
      runtime,
      rpc,
      meta: this.meta,
      tx,
      cache: new WorkerCache(this.meta, runtime, {
        workerId: "meta-alarm",
        catalogLeaseMs: catalogLeaseMs ?? PRODUCTION_CATALOG_LEASE_MS,
      }),
    });
    return this.client;
  }

  call(method: string, args: unknown[]): Promise<KernelEnvelope<unknown>> {
    return kernelEnvelope(async () => {
      if (!META_METHOD_SET.has(method)) throw new TypeError(`unknown meta method: ${method}`);
      const { kernel } = this;
      const result = Reflect.apply((kernel as unknown as Record<string, (...a: unknown[]) => unknown>)[method]!, kernel, args);
      if (META_WORK_METHODS.has(method)) await this.mux.ensureArmed();
      return result;
    });
  }

  alarm(): Promise<MetaAlarmReport> {
    return this.mux.alarm();
  }
}

/** MetaDO の DO (wrangler.jsonc の class_name)。 */
export class DinfMeta extends DurableObject<DinfEnv> {
  private readonly host: MetaHost;

  constructor(ctx: DurableObjectState, env: DinfEnv) {
    super(ctx, env);
    const runtime = systemRuntime;
    const { rpc, tx } = servicesFromEnv(env, runtime);
    this.host = new MetaHost({
      db: cloudflareSqlite(ctx.storage),
      scheduler: doAlarmScheduler(ctx.storage),
      runtime,
      rpc,
      tx,
      r2: cloudflareR2(env.DINF_R2, { runtime }),
      provision: provisionOverStubs(env.DINF_REGION as unknown as NamespaceLike<RegionStubLike>, { runtime }),
      catalogLeaseMs: catalogLeaseMsOf(env),
      ...(env.DINF_INITIAL_ROUTES ? { initialRoutes: parseInitialRoutes(env.DINF_INITIAL_ROUTES) } : {}),
    });
    // 予約の有無を読むのは最初の要求の前に済ませる (再起動の後もアラームが残っていれば、それに任せる)。
    void ctx.blockConcurrencyWhile(() => this.host.mux.ensureArmed());
  }

  call(method: string, args: unknown[]) {
    return this.host.call(method, args);
  }
  async alarm() {
    await this.host.alarm();
  }
}
