// QueryDO (DINF_QUERY): 分散問い合わせ 1 つの協調側 (src/mpp/query-do.ts の QueryDO) を包むだけの DO と、保守のアラーム。
//
// - DO は queryId の名前 (idFromName(queryId)) で引く。問い合わせ 1 つの勝者・答え・Exchange の出力の届け出は、1 つの DO の
//   SQLite にだけある。QueryDO はメモリに何も持たないので、DO が退去・再起動しても答えは変わらない。
// - 表を作った呼び出し (beginQuery に限らない) の後は、保守のアラームを必ず予約しておく。アラームは QueryDO.maintain の 1 回分
//   (期限を過ぎた問い合わせを失敗にし、要らない Exchange の出力を R2 から消し、保持期間を過ぎた答えを忘れる) を実行し、まだ何か
//   残っていれば次を予約する。失敗しても予約を消さずに間をあけて試し直す (止めると R2 の出力が残り続ける)。
// - 何も残っていなければアラームを外し、DO の記憶を全て消して (ctx.storage.deleteAll()) 止まる。空の表も課金される記憶なので、
//   queryId ごとの DO に残し続けない。消した後に呼び出しが来れば、表を作り直す (その呼び出しがまたアラームを予約する)。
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
  /** DO の記憶を全て消す (本番は ctx.storage.deleteAll())。保守が何も残っていないと見たときに呼ぶ。省けば空の表を残す。 */
  readonly wipe?: () => Promise<void>;
}

/** QueryDO の DO の中身 (Cloudflare の型に依らない。試験は直接これを使う)。 */
export class QueryHost {
  /** 問い合わせの記録。最初に使うときに開く (表を作る)。記憶を消したら null に戻す。 */
  private records: QueryDO | null = null;
  /** この実体が記憶を消してから、まだ誰も記録を開いていない。冷えた起動 (records が null なだけ) とは区別する。 */
  private wiped = false;
  private armedAt: number | null = null;

  constructor(private readonly deps: QueryHostDeps) {}

  /** 問い合わせの記録。記憶を消した後なら表を作り直す。 */
  get query(): QueryDO {
    if (this.records === null) {
      this.records = new QueryDO(this.deps.db, this.deps.runtime, this.deps.faults);
      this.wiped = false;
    }
    return this.records;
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
      try {
        if (!QUERY_METHOD_SET.has(method)) throw new TypeError(`unknown query method: ${method}`);
        const { query } = this;
        return method === "gcQueryExchange"
          ? await query.gcQueryExchange(args[0] as string, this.deps.r2)
          : Reflect.apply((query as unknown as Record<string, (...a: unknown[]) => unknown>)[method]!, query, args);
      } finally {
        // 表を開いた呼び出しは、成否や問い合わせの有無に関わらずアラームを予約する。記憶を消すのは保守のアラームだけなので、
        // 予約のないまま表を残すと、その DO の記憶はいつまでも消えない。
        if (this.records !== null) await this.arm();
      }
    });
  }

  private async arm() {
    if (this.armedAt !== null) return;
    const at = this.deps.runtime.now() + this.interval;
    await this.deps.scheduler.set(at);
    this.armedAt = at;
  }

  private async schedule(delayMs: number) {
    const at = this.deps.runtime.now() + delayMs;
    this.armedAt = at;
    await this.deps.scheduler.set(at);
  }

  /**
   * DO の alarm()。保守の 1 回分を実行し、まだ問い合わせが残っていれば次を予約する。何も残っていなければアラームを外し、
   * 記憶を全て消す。返り値は残っている問い合わせの数 (失敗したら null)。
   */
  async alarm(): Promise<number | null> {
    this.armedAt = null;
    // 記憶を消した後に届いたアラーム (アラームは重ねて届くことがある) は、表を作り直さずに止まる。
    if (this.wiped) {
      await this.deps.scheduler.clear();
      return 0;
    }
    try {
      const left = await this.query.maintain(this.deps.r2, this.deps.retentionMs ?? QUERY_RETENTION_MS);
      if (left > 0) await this.schedule(this.interval);
      else await this.retire();
      return left;
    } catch {
      // 失敗は次の実行で試し直す (R2 の一時的な失敗、記憶を消す途中の失敗など)。
      await this.schedule(MAINTAIN_RETRY_MS);
      return null;
    }
  }

  /**
   * 何も残っていない。アラームを外してから記憶を全て消す。maintain が残りを数えてからここまでの間は DO の記憶の操作だけなので、
   * 新しい呼び出しは割り込まない (DO の入力の門)。消すのに失敗すれば records は null のままで、次のアラームが表を開き直して
   * (CREATE TABLE IF NOT EXISTS) 保守からやり直す。消した印 (wiped) は、消し終えたときにだけ立てる。
   */
  private async retire() {
    await this.deps.scheduler.clear();
    if (!this.deps.wipe) return;
    this.records = null;
    await this.deps.wipe();
    this.wiped = true;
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
      // 保持期間を過ぎて何も残らなくなった DO の記憶 (4 つの表) を残さない。
      wipe: () => ctx.storage.deleteAll(),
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
