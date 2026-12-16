// QueryDO (DINF_QUERY): 分散問い合わせ 1 つの協調側 (src/mpp/query-do.ts の QueryDO) を包むだけの DO と、保守のアラーム。
//
// - DO は queryId の名前 (idFromName(queryId)) で引く。問い合わせ 1 つの勝者・答え・Exchange の出力の届け出は、1 つの DO の
//   SQLite にだけある。QueryDO はメモリに何も持たないので、DO が退去・再起動しても答えは変わらない。
// - 問い合わせを始めたら (beginQuery) 保守のアラームを起こす。アラームは QueryDO.maintain の 1 回分 (期限を過ぎた問い合わせを
//   失敗にし、要らない Exchange の出力を R2 から消し、保持期間を過ぎた答えを忘れる) を実行し、まだ何か残っていれば次を予約し、
//   何も残っていなければ止まる。失敗しても予約を消さずに間をあけて試し直す (止めると R2 の出力が残り続ける)。
// - 誤りは封筒 (kernelEnvelope) に包んで返す。Workers の RPC は誤りのクラスと独自の欄を運ばないが、MPP の層は誤りの
//   クラス (ResourceLimitError など) で分岐する。

import { DurableObject } from "cloudflare:workers";
import type { MppFaults } from "../mpp/exchange";
import { QueryDO, QUERY_RETENTION_MS, type QueryRpc } from "../mpp/query-do";
import type { R2BucketBackend } from "../r2/r2-backend";
import { systemRuntime, type Runtime } from "../runtime";
import type { SqliteKvBackend } from "../storage/backend";
import type { AlarmScheduler } from "../txn/tx-alarm";
import { cloudflareR2 } from "./r2-bucket-adapter";
import { doAlarmScheduler } from "./region-do";
import { cloudflareSqlite } from "./sqlite-storage-adapter";
import {
  kernelEnvelope,
  unwrapKernel,
  withRetry,
  type DinfEnv,
  type KernelEnvelope,
  type KernelStubLike,
  type NamespaceLike,
  type TransportOptions,
} from "./worker-rpc";

/** 分散問い合わせ (Tier 2) の束縛を足した環境。名前は DINF_ で始める。 */
export interface DinfMppEnv extends DinfEnv {
  /** 問い合わせ 1 つの協調側 (DinfQuery)。 */
  readonly DINF_QUERY: DurableObjectNamespace;
  /** Map / Reduce の 1 タスクを実行する DO (DinfMppExecutor)。 */
  readonly DINF_MPP_EXECUTOR: DurableObjectNamespace;
}

/** QueryDO の RPC (QueryRpc) のメソッド。どれも最初の引数が queryId で、何度届いても答えは変わらない。 */
export const QUERY_METHODS = [
  "beginQuery",
  "progress",
  "registerAttempt",
  "registerAttemptCommit",
  "startReduce",
  "publishResult",
  "failQuery",
  "cancelQuery",
  "gcQueryExchange",
] as const satisfies readonly (keyof QueryRpc)[];
const QUERY_METHOD_SET: ReadonlySet<string> = new Set(QUERY_METHODS);

/** 保守のアラームの間隔。答えの保持期間 (1 時間) の間、要らない出力の回収と期限の検査をこの間隔で繰り返す。 */
export const QUERY_MAINTAIN_INTERVAL_MS = 60_000;
/** 保守が失敗したときに試し直すまでの間隔。 */
const MAINTAIN_RETRY_MS = 5_000;

export interface QueryHostDeps {
  readonly db: SqliteKvBackend;
  readonly scheduler: AlarmScheduler;
  readonly runtime: Runtime;
  readonly r2: R2BucketBackend;
  /** 保守のアラームの間隔。既定 QUERY_MAINTAIN_INTERVAL_MS。 */
  readonly maintainIntervalMs?: number;
  /** 終わった問い合わせの答えを覚えておく期間。既定 QUERY_RETENTION_MS。 */
  readonly retentionMs?: number;
  readonly faults?: MppFaults;
}

/** QueryDO の DO の中身 (Cloudflare の型に依らない。試験は直接これを使う)。 */
export class QueryHost {
  readonly query: QueryDO;
  private armedAt: number | null = null;

  constructor(private readonly deps: QueryHostDeps) {
    this.query = new QueryDO(deps.db, deps.runtime, deps.faults);
  }

  /** 冷えた起動。予約済みのアラームを読む (アラームは DO の記憶に残る)。 */
  async start(): Promise<void> {
    this.armedAt = await this.deps.scheduler.get();
  }

  private get interval(): number {
    return this.deps.maintainIntervalMs ?? QUERY_MAINTAIN_INTERVAL_MS;
  }

  /** QueryDO の RPC。誤りも封筒に包んで返す。 */
  call(method: string, args: unknown[]): Promise<KernelEnvelope<unknown>> {
    return kernelEnvelope(async () => {
      if (!QUERY_METHOD_SET.has(method)) throw new TypeError(`unknown query method: ${method}`);
      const { query } = this;
      const result =
        method === "gcQueryExchange"
          ? await query.gcQueryExchange(args[0] as string, this.deps.r2)
          : Reflect.apply((query as unknown as Record<string, (...a: unknown[]) => unknown>)[method]!, query, args);
      if (method === "beginQuery") await this.arm();
      return result;
    });
  }

  private async arm() {
    if (this.armedAt !== null) return;
    const at = this.deps.runtime.now() + this.interval;
    this.armedAt = at;
    await this.deps.scheduler.set(at);
  }

  /** DO の alarm()。保守の 1 回分を実行し、まだ問い合わせが残っていれば次を予約する。返り値は残っている問い合わせの数。 */
  async alarm(): Promise<number | null> {
    this.armedAt = null;
    const { runtime, scheduler, r2 } = this.deps;
    let next: number | null = runtime.now() + MAINTAIN_RETRY_MS;
    try {
      const left = await this.query.maintain(r2, this.deps.retentionMs ?? QUERY_RETENTION_MS);
      next = left > 0 ? runtime.now() + this.interval : null;
      return left;
    } catch {
      // 失敗は次の実行で試し直す (R2 の一時的な失敗など)。
      return null;
    } finally {
      if (next !== null) {
        this.armedAt = next;
        await scheduler.set(next);
      } else await scheduler.clear();
    }
  }
}

/** 名前の決まった DO の stub。 */
function stubOf<S>(ns: NamespaceLike<S>, name: string): S {
  return ns.get(ns.idFromName(name) as never);
}

/** QueryDO への RPC。問い合わせごとに queryId の名前の DO へ送る。どのメソッドも何度届いてもよいので、輸送の失敗は送り直す。 */
export function queryRpcOverStubs(ns: NamespaceLike<KernelStubLike>, opts: TransportOptions): QueryRpc {
  return Object.fromEntries(
    QUERY_METHODS.map((m) => [
      m,
      async (...args: unknown[]) => unwrapKernel(await withRetry(opts, () => stubOf(ns, String(args[0])).call(m, args))),
    ]),
  ) as unknown as QueryRpc;
}

/** QueryDO の DO (wrangler.jsonc の class_name)。 */
export class DinfQuery extends DurableObject<DinfMppEnv> {
  private readonly host: QueryHost;

  constructor(ctx: DurableObjectState, env: DinfMppEnv) {
    super(ctx, env);
    const runtime = systemRuntime;
    this.host = new QueryHost({
      db: cloudflareSqlite(ctx.storage),
      scheduler: doAlarmScheduler(ctx.storage),
      runtime,
      r2: cloudflareR2(env.DINF_R2, { runtime }),
    });
    void ctx.blockConcurrencyWhile(() => this.host.start());
  }

  call(method: string, args: unknown[]) {
    return this.host.call(method, args);
  }
  async alarm() {
    await this.host.alarm();
  }
}
