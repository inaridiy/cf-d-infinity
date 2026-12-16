// MppExecutorDO (DINF_MPP_EXECUTOR): 分散問い合わせの Map / Reduce の 1 タスクを実行する DO (src/mpp/mpp-executor.ts)。
//
// - Workers の 1 つの要求が同時に開ける外への接続は 6 本まで。並列のタスクを 1 つの Worker で回すと、R2 と Region への
//   読取が 6 本の枠を取り合う。タスクごとに別の DO で実行すれば、それぞれが自分の枠を持つ。
// - タスクは要求ごとに新しい名前の DO へ送る (executorRpcOverStubs)。同じタスクをやり直すとき、止まった前の試行と同じ DO に
//   並ばない。MppExecutor は状態を持たないので、DO の SQLite も使わない。いつ消えても、協調側が別の試行を始めればよい。
// - 誤りは封筒 (kernelEnvelope) に包んで返す。

import { DurableObject } from "cloudflare:workers";
import { MppExecutor, type ExecutorRpc, type MapTask, type MppExecutorServices } from "../mpp/mpp-executor";
import type { MppServices } from "../mpp/mpp-planner";
import type { SnapshotOptions } from "../mpp/r2-snapshot";
import { systemRuntime, type Runtime } from "../runtime";
import { WorkerCache } from "../txn/worker-cache";
import { queryRpcOverStubs, type DinfMppEnv } from "./query-do";
import { cloudflareR2 } from "./r2-bucket-adapter";
import {
  catalogLeaseMsOf,
  kernelEnvelope,
  servicesFromEnv,
  unwrapKernel,
  withRetry,
  type DinfServices,
  type KernelEnvelope,
  type KernelStubLike,
  type NamespaceLike,
  type TransportOptions,
} from "./worker-rpc";

/** MppExecutorDO の RPC のメソッド。 */
export const MPP_EXECUTOR_METHODS = ["runMap", "runReduce"] as const satisfies readonly (keyof ExecutorRpc)[];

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
        default:
          throw new TypeError(`unknown executor method: ${method}`);
      }
    });
  }
}

/**
 * MppExecutorDO への RPC。要求ごとに新しい名前の DO へ送るので、並列のタスクはそれぞれ自分の外向きの接続の枠を持つ。
 * runMap と runReduce は何度実行してもよい (試行ごとに名前を作り、勝者の枠は QueryDO が 1 つに決める) ので、輸送の失敗は送り直す。
 */
export function executorRpcOverStubs(ns: NamespaceLike<KernelStubLike>, opts: TransportOptions): ExecutorRpc {
  const send = async (method: (typeof MPP_EXECUTOR_METHODS)[number], arg: unknown) => {
    const name = `mpp-${opts.runtime.uuid()}`;
    return unwrapKernel(await withRetry(opts, () => ns.get(ns.idFromName(name) as never).call(method, [arg])));
  };
  return {
    runMap: (task) => send("runMap", task) as Promise<boolean>,
    runReduce: (queryId) => send("runReduce", queryId) as ReturnType<ExecutorRpc["runReduce"]>,
  };
}

/** 環境の束縛から、Tier 2 の問い合わせを進める側 (MppEngine) の一式を作る。cache は Worker の写し (isolate に 1 つ)。 */
export function mppServicesFromEnv(env: DinfMppEnv, base: DinfServices, cache: WorkerCache): MppServices {
  const opts = { runtime: base.runtime };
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
    r2: cloudflareR2(env.DINF_R2, { runtime }),
    cache: new WorkerCache(base.meta, runtime, { workerId: `mpp-${runtime.uuid()}`, catalogLeaseMs: catalogLeaseMsOf(env) }),
    query: queryRpcOverStubs(env.DINF_QUERY as unknown as NamespaceLike<KernelStubLike>, { runtime }),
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
