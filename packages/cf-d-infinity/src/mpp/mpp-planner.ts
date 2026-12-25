// Tier 2 の分散問い合わせの計画と進行 (I7、Q6・Q8)。
//
// 1. カタログの版 E を先に取り、E で計画する。時刻を先に決めると、その後に public になった索引を読んでしまう。
// 2. 対象の全 Region に E を確かめさせながら時刻を発行させ、最大値を pinTs にして全 Region で固定する。始まる前に OK を
//    返した確定は、どの Region のものも pinTs 以前になる。1 つでも断られたら、全て捨ててカタログから取り直す。
// 3. 走査 1 つを 1 つの段、Region ごとの区間を 1 つのタスクにして Map を配り、全タスクの勝者が揃ったら Reduce を 1 つ走らせる。
//
// ここにあるのは進行役だけで、答えは持たない。消えても、同じ queryId で呼び直せば QueryDO の記録から続きを進められる。

import { ConnectionState, canEvalOnRegion } from "../sql/connection-funcs";
import type { CatalogSnapshot, KeySpan } from "../contracts/phase1";
import { toRows } from "../batch";
import { encodeDataTableSpan } from "../codec/key";
import { ConflictError, SnapshotTooOldError, SqlError, StaleSchemaError, UnsupportedError } from "../errors";
import { DEFAULT_MAX_OPERATOR_BYTES } from "../exec/coprocessor";
import { hlcZero, type HlcBytes } from "../hlc";
import { sleep } from "../runtime";
import { bindAstStatementWithMeta } from "../sql/binder";
import { exprContainsSubquery, exprHasOuterRef, mapAggCallExprs, mapExpr, type BoundExpr } from "../sql/expr";
import { optimizeAndPlan, type OptimizeOptions } from "../sql/optimizer";
import { parseSql } from "../sql/parser";
import { mapRecursive, mapWindowCallExprs, type LogicalPlan, type PhysicalPlan, type V2CoprocessorPlan } from "../sql/plan";
import { clip, drainPool, maxTs, MAX_REGION_CONCURRENCY, pushToResolve } from "../txn/fan-out";
import type { SqlValue } from "../value";
import { decodeExchange, evalFailureOf, type EvalFailure, type TaskId } from "./exchange";
import type { ExecutorRpc } from "./mpp-executor";
import type { QueryAnswer, QueryProgress, QueryRpc } from "./query-do";
import { DEFAULT_PIN_TTL_MS, holdSnapshot, visitRegions, type PinServices, type SnapshotAt, type SnapshotOptions } from "./r2-snapshot";

// ---- 計画 ----

export type ExchangeScan = Extract<PhysicalPlan, { kind: "coprocessor_scan" }>;
type ScanPlan = Extract<PhysicalPlan, { kind: "coprocessor_scan" | "table_scan" | "index_scan" | "index_lookup" }>;

/** 計画の全ての走査を、式の中の副問い合わせも含めて決まった順に onScan で置き換える。 */
function mapScans(plan: PhysicalPlan, onScan: (scan: ScanPlan) => PhysicalPlan, onQuery: (query: LogicalPlan) => PhysicalPlan): PhysicalPlan {
  const go = (p: PhysicalPlan) => mapScans(p, onScan, onQuery);
  const ex = (e: BoundExpr) =>
    mapExpr(e, (x) =>
      x.kind === "scalar_subquery" || x.kind === "exists_subquery" || x.kind === "in_subquery"
        ? { ...x, physical: go(x.physical ?? onQuery(x.query)) }
        : x,
    );
  const opt = (e: BoundExpr | undefined) => e && ex(e);
  switch (plan.kind) {
    case "empty":
      return plan;
    case "coprocessor_scan":
      return onScan(plan);
    case "fts_scan":
      throw new UnsupportedError("FTS5 queries in MPP mode");
    case "table_scan":
    case "index_scan":
    case "index_lookup":
      return onScan({ ...plan, residualFilter: opt(plan.residualFilter) });
    case "values":
      return { ...plan, rows: plan.rows.map((r) => r.map(ex)) };
    case "filter":
      return { ...plan, input: go(plan.input), predicate: ex(plan.predicate) };
    case "project":
      return { ...plan, input: go(plan.input), exprs: plan.exprs.map(ex) };
    case "hash_join":
      return {
        ...plan,
        left: go(plan.left),
        right: go(plan.right),
        leftKeys: plan.leftKeys.map(ex),
        rightKeys: plan.rightKeys.map(ex),
        residualCondition: opt(plan.residualCondition),
      };
    case "index_lookup_join":
      // MPP (R2 走査) では索引の 1 件引きを行わず、右側の元の走査を使った HashJoin へ戻す。
      return {
        kind: "hash_join",
        joinType: plan.joinType,
        lazyBuild: true,
        left: go(plan.left),
        right: go(plan.rightFallback),
        leftKeys: plan.leftKeys.map(ex),
        rightKeys: plan.rightKeys.map(ex),
        keyCollations: plan.keyCollations,
        keyAffinities: plan.keyAffinities,
        residualCondition: opt(plan.residualCondition),
        buildOnce: plan.buildOnce,
        schema: plan.schema,
      };
    case "table_func":
      return { ...plan, input: go(plan.input), args: plan.args.map(ex), condition: opt(plan.condition) };
    case "nested_loop_join":
      return { ...plan, left: go(plan.left), right: go(plan.right), condition: opt(plan.condition) };
    case "hash_agg":
      return {
        ...plan,
        input: go(plan.input),
        groupBy: plan.groupBy.map(ex),
        aggregates: plan.aggregates.map((a) => mapAggCallExprs(a, ex)),
        bareExprs: plan.bareExprs.map(ex),
      };
    case "sort":
      return { ...plan, input: go(plan.input), orderBy: plan.orderBy.map((o) => ({ ...o, expr: ex(o.expr) })) };
    case "top_n": {
      // 走査を置き換えた後の行は、索引の順には届かない (索引引きは全表走査になり、タスクの答えは届いた順に並ぶ)。
      // 「入力は並んでいる」という前提を外して、全部の行から上位を選ばせる。残すと、先に届いた行で打ち切って違う行を返す。
      const { primaryKeyPresorted: _presorted, presortedKeys: _keys, readBound: _bound, ...unordered } = plan;
      return { ...unordered, input: go(plan.input), orderBy: plan.orderBy.map((o) => ({ ...o, expr: ex(o.expr) })) };
    }
    case "limit":
      return { ...plan, input: go(plan.input), limit: ex(plan.limit), offset: opt(plan.offset) };
    case "distinct":
      return { ...plan, input: go(plan.input) };
    case "compound":
      return { ...plan, left: go(plan.left), right: go(plan.right) };
    case "window":
      return { ...plan, input: go(plan.input), calls: plan.calls.map((c) => mapWindowCallExprs(c, ex)) };
    case "recursive":
      return mapRecursive<PhysicalPlan>(plan, go, ex);
    case "step_cache":
    case "shared":
      return { ...plan, input: go(plan.input) };
    case "working_scan":
      return plan;
    // 走査を置き換えた後は、項目を束で読めない。表を読んで上位を選ぶ計画 (同じ出力) にする。
    case "ordered_filter":
      return go(plan.fallback);
  }
}

/**
 * Tier 1 の物理計画を、走査の葉が全て Coprocessor の走査である計画にする。索引を引いて行を 1 つずつ取りに行く走査は
 * R2 では遅いので、同じ条件の全表走査に替える。Coprocessor に渡せない条件 (副問い合わせと外側の列) は Reduce で評価する。
 */
export function toExchangePlan(plan: PhysicalPlan, opts: OptimizeOptions): PhysicalPlan {
  const empty = (schema: PhysicalPlan["schema"]): PhysicalPlan => ({ kind: "empty", schema });
  const convert = (scan: ScanPlan): PhysicalPlan => {
    const { schema } = scan;
    if (scan.kind === "coprocessor_scan") return { ...scan, fallbackPlan: empty(schema) };
    const { residualFilter: filter, table } = scan;
    const pushable = filter && canEvalOnRegion(filter);
    const covering = scan.kind === "index_scan";
    const coprocessorPlan: V2CoprocessorPlan = {
      kind: "v2_scan",
      outputTypes: schema.map(() => "mixed"),
      table,
      ...(covering
        ? { scanKind: "index_covering", index: scan.index, indexOutputMap: scan.outputMap, outputSlots: [], reverse: scan.reverse }
        : { scanKind: "table", outputSlots: scan.outputSlots }),
      exactHeaderMatched: scan.kind !== "index_lookup" && scan.exactHeaderMatched,
      filter: pushable ? filter : undefined,
      maxMemoryBytes: opts.maxMemoryBytes,
      params: opts.params ?? [],
      nowMs: opts.nowMs,
    };
    const spans = scan.kind === "index_lookup" ? [encodeDataTableSpan(table.tableId)] : scan.spans;
    const input: PhysicalPlan = { kind: "coprocessor_scan", spans, coprocessorPlan, fallbackPlan: empty(schema), schema };
    return !filter || pushable ? input : { kind: "filter", input, predicate: filter, schema };
  };
  return mapScans(plan, convert, (query) => optimizeAndPlan(query, opts));
}
/** 計画の走査を決まった順に並べる。順番がそのまま段の番号になる。 */
export function scansOf(plan: PhysicalPlan): ExchangeScan[] {
  const scans: ExchangeScan[] = [];
  mapScans(
    plan,
    (scan) => {
      if (scan.kind !== "coprocessor_scan") throw Error("not an exchange plan");
      scans.push(scan);
      return scan;
    },
    () => {
      throw Error("the subquery has no physical plan");
    },
  );
  return scans;
}

/** QueryDO に預ける問い合わせの中身。これだけで、どの協調側も続きを進められる。 */
export interface QuerySpec {
  readonly plan: PhysicalPlan;
  readonly params: readonly SqlValue[];
  readonly nowMs: number;
  readonly maxMemoryBytes?: number;
  readonly at: SnapshotAt;
  /** 段ごとの、タスクが受け持つ区間。 */
  readonly stages: readonly (readonly (readonly KeySpan[])[])[];
}
// 計画は木で、値は SqlValue とバイト列だけ。JSON が失う int64・バイト列・非有限の実数・-0.0 には印を付ける。
export function encodeQuerySpec(spec: QuerySpec): Uint8Array {
  const text = JSON.stringify(spec, (_, v) => {
    if (typeof v === "bigint") return { $int: String(v) };
    if (v instanceof Uint8Array) return { $bytes: Array.from(v) };
    if (typeof v === "number" && (!Number.isFinite(v) || Object.is(v, -0))) return { $real: Object.is(v, -0) ? "-0" : String(v) };
    return v;
  });
  return new TextEncoder().encode(text);
}
export function decodeQuerySpec(bytes: Uint8Array): QuerySpec {
  return JSON.parse(new TextDecoder().decode(bytes), (_, v) => {
    if (!v || typeof v !== "object") return v;
    if ("$int" in v) return BigInt(v.$int);
    if ("$bytes" in v) return Uint8Array.from(v.$bytes);
    return "$real" in v ? Number(v.$real) : v;
  });
}

// ---- 進行 ----

export interface MppServices extends PinServices {
  readonly query: QueryRpc;
  readonly executor: ExecutorRpc;
}
export interface MppOptions extends SnapshotOptions {
  /**
   * 1 つの試行を待つ時間。過ぎても失敗とは限らないので、元の試行はそのまま、別の試行を並べて走らせる。固定の期限 (pinTtlMs)
   * を超えられない。読んでいる間に Region が分割されると、親の固定はもう延ばせず、期限が切れれば .sst は R2 から消える。
   */
  readonly attemptTimeoutMs?: number;
  readonly maxAttempts?: number;
  /** 問い合わせ全体の期限。進行役が消えたまま残った問い合わせを、QueryDO が失敗にする。 */
  readonly queryTimeoutMs?: number;
  readonly maxMemoryBytes?: number;
}
const DEFAULT_ATTEMPT_TIMEOUT_MS = 5 * 60_000;
const DEFAULT_MAX_ATTEMPTS = 5;
const DEFAULT_QUERY_TIMEOUT_MS = 30 * 60_000;
/** 時刻が古すぎる、版が替わったなど、最初からやり直せば済む失敗を、利用者に見せる前にやり直す回数。 */
const MAX_RESTARTS = 8;

/** 問い合わせを諦めた理由を、QueryDO に残す形にする。SQLITE_BUSY なら、利用者は新しい問い合わせとしてやり直せる。 */
function failureOf(e: unknown): EvalFailure {
  if (e instanceof SqlError) return { message: e.message, code: e.code };
  return { message: (e as Error).message, code: e instanceof StaleSchemaError ? "SQLITE_BUSY" : "SQLITE_INTERNAL" };
}

export interface MppResult {
  readonly columns: string[];
  readonly rows: SqlValue[][];
  readonly queryId: string;
  /** 結果が表す時刻。 */
  readonly snapshotTs: HlcBytes;
}
export interface MppRunOptions {
  /** 同じ名前で呼び直すと、最初の答えを返すか、続きを進める。省けば新しい問い合わせになる。 */
  readonly queryId?: string;
  readonly minReadTs?: HlcBytes;
}

export class MppEngine {
  constructor(
    private readonly services: MppServices,
    private readonly options: MppOptions = {},
  ) {
    const { pinTtlMs = DEFAULT_PIN_TTL_MS, attemptTimeoutMs = DEFAULT_ATTEMPT_TIMEOUT_MS } = options;
    if (!(pinTtlMs >= attemptTimeoutMs)) throw new RangeError("pinTtlMs must be >= attemptTimeoutMs");
  }

  /** SELECT を 1 つ、R2 のスナップショットから実行する。 */
  async run(sql: string, params: readonly SqlValue[] = [], opts: MppRunOptions = {}): Promise<MppResult> {
    const { query, runtime } = this.services;
    for (let restart = 0; ; restart++) {
      const queryId = opts.queryId ?? runtime.uuid();
      let begun = opts.queryId === undefined ? null : await query.progress(queryId);
      let heldAt = -Infinity;
      try {
        if (!begun) {
          begun = await this.begin(queryId, sql, params, opts.minReadTs);
          heldAt = runtime.now();
        }
        return this.resultOf(queryId, begun, await this.drive(queryId, begun, heldAt));
      } catch (e) {
        if (e instanceof StaleSchemaError) await this.renewCatalog(e);
        // 始めた後の失敗は QueryDO に残る答えなので、名前を指定した問い合わせではそのまま返す。
        if (evalFailureOf(e) || (begun && opts.queryId !== undefined) || restart >= MAX_RESTARTS) throw e;
        await sleep(runtime, Math.ceil(2 ** restart * (0.5 + runtime.random() / 2)));
      }
    }
  }
  /** 問い合わせを取り消す。既に答えが決まっていれば、その答えを変えない。 */
  async cancel(queryId: string): Promise<QueryAnswer["state"]> {
    return (await this.services.query.cancelQuery(queryId)).state;
  }

  /**
   * 手元の版を捨てる。全 Region に適用した後、公開の前に止まった DDL があれば、代わりに公開まで進める。誰かがそうしない限り、
   * MetaDO はどの Region も受け付けない版を返し続ける。
   */
  private async renewCatalog({ actualEpoch }: StaleSchemaError) {
    const { meta, cache } = this.services;
    const pending = await meta.pendingDdlTxId();
    if (pending !== null) await pushToResolve(this.services, pending);
    cache.catalog.drop(actualEpoch);
  }

  private resultOf(queryId: string, { spec }: QueryProgress, answer: QueryAnswer): MppResult {
    switch (answer.state) {
      case "completed": {
        const { plan, at } = decodeQuerySpec(spec);
        const rows = decodeExchange(answer.result).batches.flatMap(toRows);
        this.services.cache.observe(at.pinTs);
        return { columns: plan.schema.map((c) => c.name), rows, queryId, snapshotTs: at.pinTs };
      }
      case "failed":
        throw new SqlError(answer.error.message, answer.error.code);
      case "cancelled":
        throw new SqlError("the distributed query was cancelled", "SQLITE_INTERRUPT");
      case "running":
        throw Error("the distributed query has no answer yet");
    }
  }

  // ---- 開始 ----

  private async bind(sql: string): Promise<{ plan: LogicalPlan; catalog: CatalogSnapshot }> {
    const asts = parseSql(sql);
    if (asts.length !== 1) throw new UnsupportedError("a distributed query must be a single statement");
    const against = (catalog: CatalogSnapshot) => {
      const { stmt } = bindAstStatementWithMeta(asts[0]!, catalog);
      if (stmt.kind !== "query") throw new UnsupportedError("only SELECT can run as a distributed query");
      return { plan: stmt.plan, catalog };
    };
    const { catalog: copies } = this.services.cache;
    const held = await copies.get();
    try {
      return against(held);
    } catch (e) {
      // 手元の版が古いだけかもしれない。
      const fresh = await copies.reload();
      if (fresh.schemaEpoch === held.schemaEpoch) throw e;
      return against(fresh);
    }
  }
  private async begin(queryId: string, sql: string, params: readonly SqlValue[], minReadTs?: HlcBytes): Promise<QueryProgress> {
    const { cache, rpc, runtime, query } = this.services;
    const { maxMemoryBytes = DEFAULT_MAX_OPERATOR_BYTES } = this.options;
    const { plan: logical, catalog } = await this.bind(sql);
    const { schemaEpoch } = catalog;
    const nowMs = runtime.now();
    const opts: OptimizeOptions = { params, nowMs, maxMemoryBytes, connection: new ConnectionState(runtime) };
    const plan = toExchangePlan(optimizeAndPlan(logical, opts), opts);
    const scans = scansOf(plan);
    const spans = scans.flatMap((s) => s.spans);

    const floors = [minReadTs, cache.observedTs].filter((ts) => ts !== undefined);
    const floor = floors.length ? maxTs(floors) : undefined;
    const clocks = await visitRegions(this.services, spans, MAX_REGION_CONCURRENCY, async ({ regionId, routeEpoch }, part) => {
      const res = await rpc(regionId, "probe", { routeEpoch, schemaEpoch, minReadTs: floor, spans: part });
      return res.readTs!;
    });
    const pinTs = clocks.length ? maxTs(clocks.map((c) => c.value)) : (floor ?? hlcZero);
    const at: SnapshotAt = { pinId: queryId + "@" + runtime.uuid(), pinTs, schemaEpoch };
    try {
      const held = await this.hold(at, spans, MAX_REGION_CONCURRENCY);
      const stages = scans.map((scan) =>
        held.map(({ region }) => clip(scan.spans, region.span)).filter((part) => part.length),
      );
      const spec = encodeQuerySpec({ plan, params, nowMs, maxMemoryBytes, at, stages });
      const deadline = runtime.now() + (this.options.queryTimeoutMs ?? DEFAULT_QUERY_TIMEOUT_MS);
      const begun = await query.beginQuery(queryId, spec, stages.map((tasks) => tasks.length), deadline);
      // 同じ名前で先に始めた進行役がいれば、その計画と時刻に乗る。
      if (decodeQuerySpec(begun.spec).at.pinId !== at.pinId) await this.release(at, spans);
      return begun;
    } catch (e) {
      await this.release(at, spans);
      throw e;
    }
  }
  private hold(at: SnapshotAt, spans: readonly KeySpan[], concurrency: number) {
    const { services, options } = this;
    return visitRegions(services, spans, concurrency, (region, part) =>
      holdSnapshot(services, region, at, part, options),
    );
  }
  /** 届かなければ期限で外れるので、失敗しても待たない。 */
  private async release({ pinId }: SnapshotAt, spans: readonly KeySpan[]) {
    const { rpc } = this.services;
    await visitRegions(this.services, spans, MAX_REGION_CONCURRENCY, ({ regionId }) => rpc(regionId, "releaseSnapshotPin", pinId)).catch(() => {});
  }

  // ---- Map と Reduce ----

  /** heldAt は、全 Region の固定を最後に確かめた時刻。 */
  private async drive(queryId: string, { answer, spec, missing }: QueryProgress, heldAt: number): Promise<QueryAnswer> {
    if (answer.state !== "running") return answer;
    const { query, runtime } = this.services;
    const { plan, at, stages } = decodeQuerySpec(spec);
    const scans = scansOf(plan);
    const spans = scans.flatMap((s) => s.spans);
    const { pinTtlMs = DEFAULT_PIN_TTL_MS } = this.options;
    const keepPins = async (concurrency: number) => {
      if (runtime.now() - heldAt < pinTtlMs / 2) return;
      heldAt = runtime.now();
      await this.hold(at, spans, concurrency);
    };
    try {
      if (missing.length) await keepPins(MAX_REGION_CONCURRENCY);
      await drainPool([...missing], MAX_REGION_CONCURRENCY, async (task) => {
        // 他の作業者が実行器を待っている間なので、1 本ずつ延ばす。
        await keepPins(1);
        await this.map(task, at, stages[task.stageId]![task.taskId]!, scans[task.stageId]!.coprocessorPlan);
      });
      return await this.reduce(queryId);
    } catch (e) {
      // 時刻が古すぎるなどの失敗も、この queryId の答えとして残す。誰がいつ尋ねても同じ答えになる。
      const final = await query.failQuery(queryId, failureOf(e));
      if (e instanceof StaleSchemaError) await this.renewCatalog(e);
      return final;
    } finally {
      await this.release(at, spans);
      // 残りは QueryDO のアラームが消す。
      await query.gcQueryExchange(queryId).catch(() => {});
    }
  }
  /** 試行を、勝者が決まるまで繰り返す。 */
  private async map({ queryId, stageId, taskId }: TaskId, at: SnapshotAt, spans: readonly KeySpan[], plan: V2CoprocessorPlan) {
    await this.retrying(async () =>
      (await this.services.executor.runMap({ queryId, stageId, taskId, at, spans, plan })) ? true : undefined,
    );
  }
  private reduce(queryId: string): Promise<QueryAnswer> {
    return this.retrying(async () => {
      const answer = await this.services.executor.runReduce(queryId);
      return answer.state === "running" ? undefined : answer;
    });
  }
  /** run を、答えが出るまで繰り返す。応答がないだけの実行は、止まったとも続いているとも決めつけない。 */
  private async retrying<T>(run: () => Promise<T | undefined>): Promise<T> {
    const { runtime } = this.services;
    const { maxAttempts = DEFAULT_MAX_ATTEMPTS, attemptTimeoutMs = DEFAULT_ATTEMPT_TIMEOUT_MS } = this.options;
    let last: unknown = new ConflictError("the executor does not answer");
    for (let attempt = 0; attempt < maxAttempts; attempt++) {
      if (attempt) await sleep(runtime, Math.ceil(2 ** attempt * (0.5 + runtime.random() / 2)));
      try {
        const result = await this.within(attemptTimeoutMs, run());
        if (result !== undefined) return result;
      } catch (e) {
        if (evalFailureOf(e) || e instanceof StaleSchemaError || e instanceof SnapshotTooOldError) throw e;
        last = e;
      }
    }
    throw last;
  }
  private within<T>(ms: number, work: Promise<T>): Promise<T | undefined> {
    const { runtime } = this.services;
    return new Promise((resolve, reject) => {
      const timer = runtime.after(ms, () => resolve(undefined));
      work.then(resolve, reject).finally(() => runtime.cancel(timer));
    });
  }
}
