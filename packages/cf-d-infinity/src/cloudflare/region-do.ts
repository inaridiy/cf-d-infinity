// RegionDO: 1 つの Region (キー区間) の同期 MVCC KV。RegionKernel を包むだけの DO と、保守のアラーム。
//
// - DO は Region の名前 (idFromName(regionId)) で引く。最初の Region は MetaDO の経路表に載っているものだけが自分で起き、
//   Split の子は協調側の provision でだけ作られる。どちらでもない名前への要求は、未初期化の NotOwnerError で断る
//   (誤った名前の DO にキー空間を持たせない)。起きた Region の名前と出自は、冷えた起動のために同じ SQLite に残す。
// - 書込を受けたら保守のアラームを起こす (まだ予約がなければ)。アラームは RegionMaintenance の 1 回分を実行し、次の予約を
//   決める。失敗しても予約を消さずに間をあけて試し直す (止めると WAL のフラッシュが黙って止まる)。

import { DurableObject } from "cloudflare:workers";
import type { CoprocessorRunner, RegionDescriptor } from "../contracts/phase1";
import { NotOwnerError } from "../errors";
import { runV2Coprocessor } from "../exec/coprocessor";
import type { MetaRpc } from "../meta/meta-kernel";
import type { R2BucketBackend } from "../r2/r2-backend";
import { RegionMaintenance, type MaintenanceReport, type RegionMaintenanceOptions } from "../region/maintenance";
import { RegionKernel, type ChildOrigin, type RegionMethod } from "../region/region-kernel";
import { executeRegionRpc, VolatileLockManager } from "../region/volatile-lock";
import { systemRuntime, type Runtime } from "../runtime";
import type { SqliteKvBackend } from "../storage/backend";
import type { AlarmScheduler } from "../txn/tx-alarm";
import type { TxRpc } from "../txn/txdo";
import { cloudflareR2 } from "./r2-bucket-adapter";
import { cloudflareSqlite } from "./sqlite-storage-adapter";
import {
  eraseRetentionMsOf,
  kernelEnvelope,
  prefixedDoName,
  r2KeyPrefixOf,
  REGION_METHODS,
  REGION_WRITE_METHODS,
  servicesFromEnv,
  splitThresholdBytesOf,
  type DinfEnv,
  type KernelEnvelope,
} from "./worker-rpc";

const BOOT_TABLE = "dinf_region_boot";
const REGION_METHOD_SET: ReadonlySet<string> = new Set(REGION_METHODS);
/** 保守が失敗したときに試し直すまでの間隔。 */
const MAINTENANCE_RETRY_MS = 5_000;

interface Boot {
  readonly descriptor: RegionDescriptor;
  readonly origin?: ChildOrigin;
}

function encodeBoot(b: Boot): string {
  const { descriptor: d, origin } = b;
  return JSON.stringify({
    regionId: d.regionId,
    routeEpoch: d.routeEpoch,
    span: [Array.from(d.span.startKey), Array.from(d.span.endKey)],
    ...(origin ? { origin } : {}),
  });
}
function decodeBoot(s: string): Boot {
  const o = JSON.parse(s) as { regionId: string; routeEpoch: number; span: [number[], number[]]; origin?: ChildOrigin };
  return {
    descriptor: {
      regionId: o.regionId,
      routeEpoch: o.routeEpoch,
      span: { startKey: new Uint8Array(o.span[0]), endKey: new Uint8Array(o.span[1]) },
    },
    ...(o.origin ? { origin: o.origin } : {}),
  };
}

export interface RegionHostDeps {
  readonly db: SqliteKvBackend;
  readonly scheduler: AlarmScheduler;
  readonly runtime: Runtime;
  readonly r2: R2BucketBackend;
  /** 最初の Region が自分の経路を引くための MetaDO。 */
  readonly meta: () => MetaRpc;
  /** 暗黙登録 2PC (Q2c) の期限切れ孤児予約を回収するための TxDO。 */
  readonly tx?: () => TxRpc;
  readonly coprocessorRunner?: CoprocessorRunner;
  readonly maintenance?: RegionMaintenanceOptions;
  /** MVCC の世代を閉じるまでの WAL の件数 (旧版は閉じた世代ごとに回収する)。既定は MvccStore の既定。 */
  readonly genMaxBatches?: number;
}

/** RegionDO の中身 (Cloudflare の型に依らない。試験は直接これを使う)。 */
export class RegionHost {
  private kernel?: RegionKernel;
  private locks?: VolatileLockManager;
  private maintenance?: RegionMaintenance;
  private boot?: Boot;
  private armedAt: number | null = null;

  constructor(private readonly deps: RegionHostDeps) {
    deps.db.exec(`CREATE TABLE IF NOT EXISTS ${BOOT_TABLE}(id INTEGER PRIMARY KEY CHECK(id=1), boot TEXT NOT NULL)`);
  }

  /** 冷えた起動。起きたことのある Region ならカーネルを作り、予約済みのアラームを読む。 */
  async start(): Promise<void> {
    const row = this.deps.db.exec(`SELECT boot FROM ${BOOT_TABLE} WHERE id=1`)[0];
    if (row) this.construct(decodeBoot(row.boot as string));
    this.armedAt = await this.deps.scheduler.get();
  }

  get regionId(): string | undefined {
    return this.boot?.descriptor.regionId;
  }

  private construct(boot: Boot) {
    const { db, runtime, r2 } = this.deps;
    const clock = { now: () => runtime.now() };
    this.kernel = new RegionKernel(db, boot.descriptor, clock, {
      ...(boot.origin ? { childOf: boot.origin } : {}),
      ...(this.deps.genMaxBatches !== undefined ? { genMaxBatches: this.deps.genMaxBatches } : {}),
      coprocessorRunner: (this.deps.coprocessorRunner ?? runV2Coprocessor) as CoprocessorRunner,
    });
    this.locks?.clearAll("closed");
    this.locks = new VolatileLockManager(runtime);
    this.boot = boot;
    const kernel = this.kernel;
    const locks = this.locks;
    this.maintenance = new RegionMaintenance(boot.descriptor.regionId, () => kernel, r2, db, runtime, {
      meta: this.deps.meta,
      ...(this.deps.tx ? { tx: this.deps.tx } : {}),
      onFinalizeTx: (txId, ts) => locks.releaseByTx(txId, ts),
      ...this.deps.maintenance,
    });
  }

  private remember(boot: Boot) {
    this.deps.db.exec(`INSERT OR IGNORE INTO ${BOOT_TABLE}(id, boot) VALUES(1, ?)`, encodeBoot(boot));
  }

  /** regionId のカーネル。まだなければ、MetaDO の経路表に載る最初の Region としてだけ起きる。 */
  private async ensure(regionId: string): Promise<RegionKernel> {
    if (this.kernel) {
      if (this.boot!.descriptor.regionId !== regionId)
        throw new NotOwnerError(regionId, 0, `this object serves region ${this.boot!.descriptor.regionId}`, true);
      return this.kernel;
    }
    const route = (await this.deps.meta().routes()).find((r) => r.regionId === regionId);
    // 経路を待つ間に provision が先に起こしたかもしれない。
    if (this.kernel) return this.ensure(regionId);
    if (!route || route.routeEpoch !== 1) throw new NotOwnerError(regionId, 0, `region ${regionId} is not provisioned`, true);
    const boot = { descriptor: route };
    this.remember(boot);
    this.construct(boot);
    return this.kernel!;
  }

  /** Region の RPC。誤りも封筒に包んで返す。 */
  call(regionId: string, method: string, args: unknown[]): Promise<KernelEnvelope<unknown>> {
    return kernelEnvelope(async () => {
      if (!REGION_METHOD_SET.has(method)) throw new TypeError(`unknown region method: ${method}`);
      await this.ensure(regionId);
      const result = await executeRegionRpc(() => this.kernel!, this.locks!, method as RegionMethod, args);
      if (REGION_WRITE_METHODS.has(method)) await this.armAfterWrite();
      return result;
    });
  }

  /** Split の子を水和待ちで作る。再送では既にある子 (破棄済みの墓標も含む) をそのまま使う。 */
  provision(child: RegionDescriptor, origin: ChildOrigin): Promise<KernelEnvelope<void>> {
    return kernelEnvelope(async () => {
      if (this.kernel) {
        if (this.boot!.descriptor.regionId !== child.regionId)
          throw new NotOwnerError(child.regionId, 0, `this object serves region ${this.boot!.descriptor.regionId}`, true);
        return;
      }
      const boot = { descriptor: child, origin };
      this.remember(boot);
      this.construct(boot);
    });
  }

  private async armAfterWrite() {
    if (!this.maintenance) return;
    const at = this.maintenance.afterWriteAt();
    if (this.armedAt !== null && this.armedAt <= at) return;
    this.armedAt = at;
    await this.deps.scheduler.set(at);
  }

  /** DO の alarm()。保守の 1 回分を実行し、次の予約を決める。 */
  async alarm(): Promise<MaintenanceReport | null> {
    this.armedAt = null;
    if (!this.maintenance) return null;
    let next: number | null = this.deps.runtime.now() + MAINTENANCE_RETRY_MS;
    try {
      const report = await this.maintenance.tick();
      next = report.nextAtMs;
      return report;
    } catch {
      // 失敗は次の実行で試し直す (R2 の一時的な失敗など)。
      return null;
    } finally {
      if (next !== null) {
        this.armedAt = next;
        await this.deps.scheduler.set(next);
      } else await this.deps.scheduler.clear();
    }
  }
}

export function doAlarmScheduler(storage: DurableObjectStorage): AlarmScheduler {
  return {
    get: () => storage.getAlarm(),
    set: (at) => storage.setAlarm(at),
    clear: () => storage.deleteAlarm(),
  };
}

/** Region の DO (wrangler.jsonc の class_name)。 */
export class DinfRegion extends DurableObject<DinfEnv> {
  private readonly host: RegionHost;
  private retiredPrefix = false;

  constructor(ctx: DurableObjectState, env: DinfEnv) {
    super(ctx, env);
    const runtime = systemRuntime;
    const services = servicesFromEnv(env, runtime);
    const eraseRetentionMs = eraseRetentionMsOf(env);
    // 壊れた値は、ここで (DO の構築で) 断る。MetaDO も同じ値を読む。
    const splitThresholdBytes = splitThresholdBytesOf(env);
    this.host = new RegionHost({
      db: cloudflareSqlite(ctx.storage),
      scheduler: doAlarmScheduler(ctx.storage),
      runtime,
      r2: cloudflareR2(env.DINF_R2, { runtime, keyPrefix: r2KeyPrefixOf(env) }),
      meta: () => services.meta,
      tx: () => services.tx,
      maintenance: { splitThresholdBytes, ...(eraseRetentionMs !== undefined ? { eraseRetentionMs } : {}) },
    });
    void ctx.blockConcurrencyWhile(async () => {
      await this.host.start();
      const regionId = this.host.regionId;
      if (regionId !== undefined && !ctx.id.equals(env.DINF_REGION.idFromName(prefixedDoName(env, regionId)))) {
        this.retiredPrefix = true;
        await ctx.storage.deleteAlarm();
      }
    });
  }

  call(regionId: string, method: string, args: unknown[]) {
    if (this.retiredPrefix) {
      return kernelEnvelope(() => {
        throw new NotOwnerError(regionId, 0, "region DO belongs to a retired DINF_DO_NAME_PREFIX", true);
      });
    }
    return this.host.call(regionId, method, args);
  }
  provision(child: RegionDescriptor, origin: ChildOrigin) {
    if (this.retiredPrefix) {
      return kernelEnvelope(() => {
        throw new NotOwnerError(child.regionId, 0, "region DO belongs to a retired DINF_DO_NAME_PREFIX", true);
      });
    }
    return this.host.provision(child, origin);
  }
  async alarm() {
    const regionId = this.host.regionId;
    if (
      this.retiredPrefix ||
      regionId === undefined ||
      !this.ctx.id.equals(this.env.DINF_REGION.idFromName(prefixedDoName(this.env, regionId)))
    ) {
      await this.ctx.storage.deleteAlarm();
      return;
    }
    await this.host.alarm();
  }
}
