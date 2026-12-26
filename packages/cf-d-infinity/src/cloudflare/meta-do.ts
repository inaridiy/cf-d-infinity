// MetaDO: 経路・カタログ・Split の決定・rowid の採番の唯一の権威 (クラスタに 1 つ。名前は "meta")。
//
// MetaKernel を包むだけの DO と、協調側が消えた仕事 (オンライン DDL・DROP TABLE の掃除) を片付け、Split を始めるアラーム
// (src/meta/meta-alarm.ts)。DDL と Split の状態を変える要求と、分割の希望を受けるたびに、アラームの予約を見直す。

import { DurableObject } from "cloudflare:workers";
import { HASH_SLOTS, isPastLastSlot } from "../codec/key";
import { REGION_ID_RE, type RegionDescriptor } from "../contracts/phase1";
import type { AlarmScheduler } from "../do-alarm";
import { MetaAlarmMultiplexer, metaWorkNeedsAlarm, type MetaAlarmOptions, type MetaAlarmReport } from "../meta/meta-alarm";
import { MetaKernel, type MetaRpc } from "../meta/meta-kernel";
import type { R2BucketBackend } from "../r2/r2-backend";
import type { RegionRpc } from "../region/region-kernel";
import { systemRuntime, type Runtime } from "../runtime";
import type { SplitServices } from "../split/split-coordinator";
import type { SqliteKvBackend } from "../storage/backend";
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
  META_OBJECT_NAME,
  META_WORK_METHODS,
  prefixedDoName,
  PRODUCTION_CATALOG_LEASE_MS,
  provisionOverStubs,
  r2KeyPrefixOf,
  servicesFromEnv,
  splitThresholdBytesOf,
  transportOptionsFromEnv,
  type DinfEnv,
  type KernelEnvelope,
  type NamespaceLike,
  type RegionStubLike,
} from "./worker-rpc";

const META_METHOD_SET: ReadonlySet<string> = new Set(META_METHODS);

const EVEN_HEX_RE = /^([0-9a-fA-F]{2})+$/;

function parseRouteHex(value: unknown, field: "start" | "end", index: number): Uint8Array {
  if (typeof value !== "string" || !EVEN_HEX_RE.test(value)) {
    throw new RangeError(`DINF_INITIAL_ROUTES[${index}].${field} must be a non-empty even-length hex string`);
  }
  const out = new Uint8Array(value.length / 2);
  for (let i = 0; i < out.length; i++) {
    out[i] = parseInt(value.slice(i * 2, i * 2 + 2), 16);
  }
  if (isPastLastSlot(out)) {
    throw new RangeError(`DINF_INITIAL_ROUTES[${index}].${field} is inside a table but past its last slot (the slot byte must be below ${HASH_SLOTS}): no row of the table would be to its right`);
  }
  return out;
}

/**
 * DINF_INITIAL_ROUTES (JSON) を読む。`[{ regionId, start, end }]` で、`start` と `end` は偶数桁の純粋な 16 進文字列。
 * 経路の epoch は 1。壊れた JSON や不正な 16 進表記 (0x 接頭辞・奇数桁・非 16 進文字など) は黙って 0 化せず RangeError で断る。
 * 表を分けるつもりで、どの slot にも当たらない所に置いた境も断る: slot を 256 で等分した経路は、行が 1/4 の Region に偏る。
 */
export function parseInitialRoutes(json: string | undefined): RegionDescriptor[] | undefined {
  if (json === undefined || json === "") return undefined;
  let raw: unknown;
  try {
    raw = JSON.parse(json);
  } catch (e) {
    throw new RangeError(`DINF_INITIAL_ROUTES is not valid JSON: ${(e as Error).message}`);
  }
  if (!Array.isArray(raw) || raw.length === 0) {
    throw new RangeError("DINF_INITIAL_ROUTES must be a non-empty JSON array");
  }
  return raw.map((entry, idx) => {
    if (!entry || typeof entry !== "object" || Array.isArray(entry)) {
      throw new RangeError(`DINF_INITIAL_ROUTES[${idx}] must be an object`);
    }
    const r = entry as Record<string, unknown>;
    if (typeof r.regionId !== "string" || !REGION_ID_RE.test(r.regionId)) {
      throw new RangeError(`DINF_INITIAL_ROUTES[${idx}].regionId must match [A-Za-z0-9_-]+`);
    }
    return {
      regionId: r.regionId,
      routeEpoch: 1,
      span: {
        startKey: parseRouteHex(r.start, "start", idx),
        endKey: parseRouteHex(r.end, "end", idx),
      },
    };
  });
}

export interface MetaHostDeps {
  readonly db: SqliteKvBackend;
  readonly scheduler: AlarmScheduler;
  readonly runtime: Runtime;
  readonly rpc: RegionRpc;
  readonly tx: TxRpc;
  readonly r2: R2BucketBackend;
  readonly provision: SplitServices["provision"];
  readonly initialRoutes?: readonly RegionDescriptor[] | (() => readonly RegionDescriptor[] | undefined);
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
        meta: this.meta,
        scheduler: deps.scheduler,
        stepDdl: (maxPages) => this.ddlClient().stepOnlineDdl(maxPages),
        splitServices: () => this.splitServices(),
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
      if (metaWorkNeedsAlarm(method, META_WORK_METHODS, this.deps.alarm?.faults)) await this.mux.ensureArmed();
      return result;
    });
  }

  alarm(): Promise<MetaAlarmReport> {
    return this.mux.alarm();
  }
}

/** MetaDO の DO (wrangler.jsonc の class_name)。 */
export class DinfMeta extends DurableObject<DinfEnv> {
  private readonly host?: MetaHost;
  private readonly activeInPrefix: boolean;

  constructor(ctx: DurableObjectState, env: DinfEnv) {
    super(ctx, env);
    this.activeInPrefix = ctx.id.equals(env.DINF_META.idFromName(prefixedDoName(env, META_OBJECT_NAME)));
    if (!this.activeInPrefix) {
      void ctx.blockConcurrencyWhile(() => ctx.storage.deleteAlarm());
      return;
    }
    const runtime = systemRuntime;
    const { rpc, tx } = servicesFromEnv(env, runtime);
    this.host = new MetaHost({
      db: cloudflareSqlite(ctx.storage),
      scheduler: doAlarmScheduler(ctx.storage),
      runtime,
      rpc,
      tx,
      r2: cloudflareR2(env.DINF_R2, { runtime, keyPrefix: r2KeyPrefixOf(env) }),
      provision: provisionOverStubs(
        env.DINF_REGION as unknown as NamespaceLike<RegionStubLike>,
        transportOptionsFromEnv(env, runtime),
      ),
      catalogLeaseMs: catalogLeaseMsOf(env),
      // Region の希望を進める閾値。Region の保守が望むときと同じ値を、始める直前の確かめ直しに使う。
      alarm: { splitThresholdBytes: splitThresholdBytesOf(env) },
      // 既存 DB の再起動時に壊れた環境変数で MetaDO が起動不能にならないよう、初回初期化時だけ解析する。
      initialRoutes: () => parseInitialRoutes(env.DINF_INITIAL_ROUTES),
    });
    // 予約の有無を読むのは最初の要求の前に済ませる (再起動の後もアラームが残っていれば、それに任せる)。
    void ctx.blockConcurrencyWhile(() => this.host!.mux.ensureArmed());
  }

  call(method: string, args: unknown[]) {
    if (!this.host) {
      return kernelEnvelope(() => {
        throw new Error("MetaDO belongs to a retired DINF_DO_NAME_PREFIX");
      });
    }
    return this.host.call(method, args);
  }
  async alarm() {
    if (!this.activeInPrefix || !this.host) {
      await this.ctx.storage.deleteAlarm();
      return;
    }
    await this.host.alarm();
  }
}
