// MppExecutorDO (DINF_MPP_EXECUTOR): 分散問い合わせの Map / Reduce の 1 タスクを実行する DO (src/mpp/mpp-executor.ts)。
//
// - Workers の 1 つの要求が同時に開ける外への接続は 6 本まで。並列のタスクを 1 つの Worker で回すと、R2 と Region への
//   読取が 6 本の枠を取り合う。タスクごとに別の DO で実行すれば、それぞれが自分の枠を持つ。
// - タスクは有界の固定ストライププール (既定 64 本: mpp-stripe-0..63) へ順に振り分ける (executorRpcOverStubs)。
//   同じタスクをやり直すときや並列タスクでは別のストライプを選ぶので、止まった前の試行と同じ DO に並ばず、各タスクが
//   独立した 6 接続枠を持ちつつ、温まった DO と WorkerCache (経路・カタログ) を再利用できる。
//   MppExecutor は永続状態を持たないので、DO の SQLite も使わない。いつ消えても、協調側が別の試行を始めればよい。
// - 誤りは封筒 (kernelEnvelope) に包んで返す。

import { DurableObject } from "cloudflare:workers";
import type { BackupExportTask, RestoreHydrateTask } from "../backup/parts";
import { MppExecutor, type BackupExecutorRpc, type ExecutorRpc, type MapTask, type MppExecutorServices } from "../mpp/mpp-executor";
import type { MppServices } from "../mpp/mpp-planner";
import type { SnapshotOptions } from "../mpp/r2-snapshot";
import { systemRuntime, type Runtime } from "../runtime";
import { WorkerCache } from "../txn/worker-cache";
import { queryRpcOverStubs, type DinfMppEnv } from "./query-do";
import { cloudflareR2 } from "./r2-bucket-adapter";
import {
  catalogLeaseMsOf,
  kernelEnvelope,
  r2KeyPrefixOf,
  servicesFromEnv,
  stubOf,
  transportOptionsFromEnv,
  unwrapKernel,
  withRetry,
  type DinfServices,
  type KernelEnvelope,
  type KernelStubLike,
  type NamespaceLike,
  type TransportOptions,
} from "./worker-rpc";

/** MppExecutorDO の RPC のメソッド。 */
export const MPP_EXECUTOR_METHODS = ["runMap", "runReduce", "runBackup", "runRestore"] as const satisfies readonly (
  | keyof ExecutorRpc
  | keyof BackupExecutorRpc
)[];

export interface MppExecutorHostDeps {
  /** 実行に使う一式。最初のタスクが届いたときに 1 度だけ作る (Workers は大域の評価中と構築中の乱数を嫌う)。 */
  readonly services: () => MppExecutorServices;
  readonly options?: SnapshotOptions;
}

/** MppExecutorDO の中身 (Cloudflare の型に依らない。試験は直接これを使う)。 */
export class MppExecutorHost {
  private executor?: MppExecutor;

  constructor(private readonly deps: MppExecutorHostDeps) {}

  private get exec(): MppExecutor {
    this.executor ??= new MppExecutor(this.deps.services(), this.deps.options);
    return this.executor;
  }

  /** タスクの RPC。誤りも封筒に包んで返す。 */
  call(method: string, args: unknown[]): Promise<KernelEnvelope<unknown>> {
    return kernelEnvelope(async () => {
      switch (method) {
        case "runMap":
          return this.exec.runMap(args[0] as MapTask);
        case "runReduce":
          return this.exec.runReduce(args[0] as string);
        case "runBackup":
          return this.exec.runBackup(args[0] as BackupExportTask);
        case "runRestore":
          return this.exec.runRestore(args[0] as RestoreHydrateTask);
        default:
          throw new TypeError(`unknown executor method: ${method}`);
      }
    });
  }
}

/** MppExecutorDO のストライプ数。並列タスクの独立した接続枠・再試行時の別 DO 逃避・ウォーム再利用を両立する。 */
export const DEFAULT_MPP_EXECUTOR_STRIPES = 64;

/**
 * MppExecutorDO への RPC。有界の固定ストライププール (`mpp-stripe-0..N-1`) へラウンドロビンで振り分ける。
 * 並列タスクと再送のたびに別のストライプを選ぶため、止まった試行と同じ DO に並ばず、独立した外向き接続枠を保ちながら
 * 温まった DO と WorkerCache を再利用できる。runMap と runReduce は何度実行してもよいので、輸送の失敗は送り直す。
 */
export function executorRpcOverStubs(
  ns: NamespaceLike<KernelStubLike>,
  opts: TransportOptions,
  stripes = DEFAULT_MPP_EXECUTOR_STRIPES,
): ExecutorRpc & BackupExecutorRpc {
  if (!Number.isSafeInteger(stripes) || stripes < 1) {
    throw new RangeError(`MPP executor stripes must be a positive safe integer: ${stripes}`);
  }
  // isolate ごとの開始位置を散らし、複数 Worker が一斉に 0 番へ寄るのを避ける。
  let cursor = Math.floor(opts.runtime.random() * stripes);
  const nextName = () => {
    const idx = cursor % stripes;
    cursor = (idx + 1) % stripes;
    return `mpp-stripe-${idx}`;
  };
  const send = async (method: (typeof MPP_EXECUTOR_METHODS)[number], arg: unknown) =>
    unwrapKernel(await withRetry(opts, () => stubOf(ns, nextName(), opts).call(method, [arg])));
  return {
    runMap: (task) => send("runMap", task) as Promise<boolean>,
    runReduce: (queryId) => send("runReduce", queryId) as ReturnType<ExecutorRpc["runReduce"]>,
    // バックアップと復元の実行も、同じ DO の集まりへ振り分ける。どちらも何度実行してもよい。
    runBackup: (task) => send("runBackup", task) as ReturnType<BackupExecutorRpc["runBackup"]>,
    runRestore: (task) => send("runRestore", task) as Promise<number>,
  };
}

/** 環境の束縛から、Tier 2 の問い合わせを進める側 (MppEngine) の一式を作る。cache は Worker の写し (isolate に 1 つ)。 */
export function mppServicesFromEnv(env: DinfMppEnv, base: DinfServices, cache: WorkerCache): MppServices {
  const opts = transportOptionsFromEnv(env, base.runtime);
  return {
    ...base,
    cache,
    query: queryRpcOverStubs(env.DINF_QUERY as unknown as NamespaceLike<KernelStubLike>, opts),
    executor: executorRpcOverStubs(env.DINF_MPP_EXECUTOR as unknown as NamespaceLike<KernelStubLike>, opts),
  };
}

/** 環境の束縛から、タスクを実行する側 (MppExecutor) の一式を作る。経路とカタログの写しは DO ごとに持つ。 */
export function mppExecutorServicesFromEnv(env: DinfMppEnv, runtime: Runtime): MppExecutorServices {
  const base = servicesFromEnv(env, runtime);
  return {
    ...base,
    r2: cloudflareR2(env.DINF_R2, { runtime, keyPrefix: r2KeyPrefixOf(env) }),
    // バックアップの置き場は接頭辞の外にある。別の接頭辞で配置した Worker が読める。
    backups: cloudflareR2(env.DINF_R2, { runtime }),
    cache: new WorkerCache(base.meta, runtime, { workerId: `mpp-${runtime.uuid()}`, catalogLeaseMs: catalogLeaseMsOf(env) }),
    query: queryRpcOverStubs(env.DINF_QUERY as unknown as NamespaceLike<KernelStubLike>, transportOptionsFromEnv(env, runtime)),
  };
}

/** MppExecutorDO の DO (wrangler.jsonc の class_name)。 */
export class DinfMppExecutor extends DurableObject<DinfMppEnv> {
  private readonly host: MppExecutorHost;

  constructor(ctx: DurableObjectState, env: DinfMppEnv) {
    super(ctx, env);
    const runtime = systemRuntime;
    this.host = new MppExecutorHost({ services: () => mppExecutorServicesFromEnv(env, runtime) });
  }

  call(method: string, args: unknown[]) {
    return this.host.call(method, args);
  }
}
