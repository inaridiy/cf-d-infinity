// SQL Worker 非同期 BatchOperator 実行層。
//
// 設計:
// - `coprocessor.ts` の共有同期カーネル (`filterBatchSync`, `projectBatchSync`, `SyncHashAggState`,
//   `SyncTopNState`) をそのまま再利用し、非同期サブクエリを含む場合のみ
//   `evalExprAsync` へフォールバックする。
// - `PhysicalCoprocessorScan` は `txn.hasStagedWritesIn(spans)` が false のとき `txn.execCoprocessor` で
//   RegionDO へ押し下げ実行し、対象区間内に未確定書込があるとき (RYOW) のみ `fallbackPlan` へ切替える。
// - 非相関サブクエリは 1 クエリ実行内でメモ化し、相関サブクエリは `outerRows` を渡して行ごとに評価する。

import { canEvalOnRegion } from "../sql/connection-funcs";
import {
  DEFAULT_BATCH_SIZE,
  compact,
  emptyBatch,
  estimateBytes,
  fromRows,
  getColumnValue,
  slice,
  toRows,
  withSelection,
  type Batch,
  type BatchOperator,
} from "../batch";
import { encodeDataKeyForUniquePayload, encodeUniquePointKey, indexKeyHeader, keyFollowOf, sharesRowSpace, solePointKey } from "../codec/index-entry";
import { decodeRawRow } from "../codec/row";
import { decodeMatchingTableRowsAsync, estimateHydratedRowBytes, peekTableRows, TOAST_ROW_THRESHOLD_BYTES, toastHydrationBudget } from "../codec/toast";
import {
  compareBytes,
  concatBytes,
  DATA_KEY_HEADER_LEN,
  decodeKeyTuple,
  encodeDataRowKey,
  encodeDataSlotPrefix,
  encodeKeyTuple,
  isOverflowKey,
  encodeKeyValue,
  nextKeyAfter,
  prefixEnd,
  slotOf,
} from "../codec/key";
import { FOLLOW_BATCH_KEYS, type IndexSchema, type KeyFollow, type KeySpan, type KvEntry, type TableSchema, type TxnHandle } from "../contracts/phase1";
import { ResourceLimitError, SqlError } from "../errors";
import {
  compareOrderByKeys,
  compareValues,
  sqlInt,
  sqlNull,
  sqlReal,
  type Affinity,
  type Collation,
  type SqlValue,
} from "../value";
import {
  aggCallExprs,
  aggInputExprs,
  applyComparisonAffinity,
  comparisonAffinity,
  compareWithAffinity,
  evalExprAsync,
  evalLimit,
  evalExprSync,
  collectColRefs,
  exprContainsSubquery,
  mapExpr,
  exprHasOuterRef,
  passes,
  passesSync,
  tupleHashKey,
  type BoundExpr,
  type EvalContext,
  type SubqueryRunner,
} from "../sql/expr";
import { isEvalError, isPure } from "../sql/fallible";
import { castToRealValue } from "../sql/functions";
import { jsonTableRows } from "../sql/json";
import { optimizeAndPlan, type OptimizeOptions } from "../sql/optimizer";
import { bindOuterComparisons } from "../sql/outer-binding";
import { dedupeSortedKeys, normalizeSpans } from "../sql/optimizer-spans";
import type { JoinLookupTarget, KeyOrderReadBound, LogicalPlan, OrderByItem, PhysicalPlan, V2CoprocessorPlan } from "../sql/plan";
import { MAX_REGION_CONCURRENCY } from "../txn/fan-out";
import {
  DEFAULT_MAX_OPERATOR_BYTES,
  SyncHashAggState,
  SyncTopNState,
  buildDataRowKeyFromIndexEntry,
  decodeIndexCoveringRow,
  estimateRowBytes,
  filterBatchSync,
  matchesDataHeader,
  nullnessOnly,
  projectBatchSync,
} from "./coprocessor";
import { FtsScanOperator } from "./fts-scan";
import { RecursiveOperator, WorkingScanOperator } from "./recursive";
import { WindowOperator } from "./window";

export interface UncorrelatedCacheEntry {
  readonly rows: SqlValue[][];
  readonly complete: boolean;
  /** 何か所かで読む CTE の行なら、その行が持つ列 (`Shared.columns`)。 */
  readonly columns?: readonly number[];
}

export interface ExecRuntime {
  readonly txn: TxnHandle;
  readonly params: readonly SqlValue[];
  readonly nowMs?: number;
  readonly outerRows?: readonly (readonly SqlValue[])[];
  readonly optOptions?: OptimizeOptions;
  readonly maxMemoryBytes?: number;
  /** 文の中で 1 度だけ実行するものの結果。相関のない副問い合わせは計画で、乱数を含む CTE は番号 (`Shared.key`) で引く。 */
  readonly uncorrelatedCache?: Map<LogicalPlan | number, UncorrelatedCacheEntry>;
  /**
   * 計画の走査が、この実行だけが知る入力 (分散問い合わせの Exchange の段) に結び付いている。副問い合わせを評価のときに
   * 計画し直すと、その入力にない走査が現れるので、渡された物理計画だけを使う。
   */
  readonly fixedPlans?: boolean;
  /** 再帰 CTE の腕が読む作業表の行 (`workId` ごと)。 */
  readonly workTables?: ReadonlyMap<number, readonly SqlValue[][]>;
  /** 再帰 CTE の腕の中で、展開をまたいで使い回すもの (計画の節ごとのハッシュ表や行)。 */
  readonly stepCache?: Map<PhysicalPlan, unknown>;
  /**
   * 見つけた行を、呼出元がこの後で読む (UPDATE・DELETE の行探し)。宣言した主キーの索引の項目だけで答える点読取も、項目の指す行を
   * 一緒に読んでおく (batchGet の follow)。SELECT は付けない: 項目だけで答える読取の読取集合に、行のキーを足さない。
   */
  readonly rowsFollow?: boolean;
  /** 走査 scan の出力の位置のうち、「NULL かどうか」しか見られないもの (nullOnlyBelow)。すぐ上の射影が、下の演算子にだけ渡す。 */
  readonly nullOnly?: { readonly scan: PhysicalPlan; readonly slots: ReadonlySet<number> };
  /**
   * 走査 scan の上の上位 n 件の、並び (scan の出力の列で書いたもの) と n (topNBelow)。上位 n 件が、下の演算子にだけ渡す。
   * 走査は、上位 n 件に残らない行の大きい値を読まず、その行を上へ渡さない。
   */
  readonly topN?: { readonly scan: PhysicalPlan; readonly orderBy: readonly OrderByItem[]; readonly n: number };
}

/** 計画の FROM にある節のうち、読まれるのを待たずに作るもの (plan.ts の Shared.eager) を作る。その計画を初めて評価する時に呼ぶ。 */
export async function buildEager(plan: PhysicalPlan, rt: ExecRuntime): Promise<void> {
  if (plan.kind === "shared") return void (plan.eager && (await sharedRows(plan, rt)));
  if ("input" in plan) await buildEager(plan.input, rt);
  if ("left" in plan) await buildEager(plan.left, rt);
  if ("right" in plan) await buildEager(plan.right, rt);
  if ("arms" in plan) for (const arm of plan.arms) await buildEager(arm, rt);
}

/** 覚える節の行。まだ作っていなければ作る。 */
async function sharedRows(plan: Extract<PhysicalPlan, { kind: "shared" }>, rt: ExecRuntime): Promise<UncorrelatedCacheEntry> {
  const cache = rt.uncorrelatedCache!;
  let entry = cache.get(plan.key);
  if (!entry) {
    await buildEager(plan.input, rt);
    entry = { rows: await collectPlanRows(plan.input, { ...rt, outerRows: undefined }), complete: true, columns: plan.columns };
    cache.set(plan.key, entry);
  }
  return entry;
}

/** `ExecRuntime` から `EvalContext` (非相関サブクエリキャッシュ統合済み) を構築する。 */
export function buildEvalContext(rt: ExecRuntime): EvalContext {
  const cache = rt.uncorrelatedCache ?? new Map<LogicalPlan | number, UncorrelatedCacheEntry>();
  const subqueryRunner: SubqueryRunner = {
    async runSubquery(
      query: LogicalPlan,
      physical: PhysicalPlan | undefined,
      outerRows: readonly (readonly SqlValue[])[],
      maxRows?: number,
      correlated = false,
      rebind = false,
    ): Promise<SqlValue[][]> {
      if (!correlated) {
        const hit = cache.get(query);
        if (hit) {
          if (maxRows === undefined && hit.complete) return hit.rows;
          if (maxRows !== undefined && (hit.complete || hit.rows.length >= maxRows)) {
            return hit.rows.slice(0, maxRows);
          }
        }
      }
      const planOptions = { ...rt.optOptions, params: rt.params, nowMs: rt.nowMs, maxMemoryBytes: rt.maxMemoryBytes };
      // 外側の値が分かったので、内側の列との比較を定数にして計画し直す。範囲の条件も索引の区間になる。
      // 物理計画を持たない相関副問い合わせ (UPDATE の SET や RETURNING の中) は、もともと評価のたびに計画している。
      // 分散問い合わせの Reduce は、計画の走査を Exchange の段に対応させてあるので、決まった物理計画から外れてはならない
      // (`fixedPlans`)。
      const bind = !rt.fixedPlans && !rt.optOptions?.disableOptimizations && (rebind || (correlated && !physical));
      const plan = bind
        ? optimizeAndPlan(bindOuterComparisons(query, { params: rt.params, nowMs: rt.nowMs, outerRows }), planOptions)
        : (physical ?? optimizeAndPlan(query, planOptions));
      const subRt: ExecRuntime = {
        ...rt,
        outerRows,
        uncorrelatedCache: cache,
        // 相関副問い合わせは外側の行ごとに答えが変わる。
        stepCache: undefined,
      };
      await buildEager(plan, subRt);
      const rows = await collectPlanRows(plan, subRt, maxRows);
      if (!correlated) {
        const complete = maxRows === undefined || rows.length < maxRows;
        const prev = cache.get(query);
        if (!prev || (!prev.complete && (complete || rows.length > prev.rows.length))) {
          cache.set(query, { rows, complete });
        }
      }
      return rows;
    },
  };
  return {
    params: rt.params,
    outerRows: rt.outerRows,
    nowMs: rt.nowMs,
    connection: rt.optOptions?.connection,
    subqueryRunner,
  };
}

/** 物理計画から全行を収集する (クエリ最終結果・サブクエリ評価・DML 対象実体化用)。 */
export async function collectPlanRows(
  plan: PhysicalPlan,
  rt: ExecRuntime,
  maxRows?: number,
  /** 大き過ぎる時の誤りで、何が大きいかを言う語。 */
  what = "materialized result",
): Promise<SqlValue[][]> {
  const op = buildOperator(plan, rt);
  await op.open();
  const out: SqlValue[][] = [];
  const maxBytes = rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
  let approxBytes = 0;
  try {
    for (;;) {
      const batch = await op.next();
      if (!batch) break;
      if (batch.rowCount === 0) continue;
      const rows = toRows(batch);
      if (maxRows !== undefined && out.length + rows.length >= maxRows) {
        const need = maxRows - out.length;
        for (let i = 0; i < need; i++) {
          const r = rows[i]!;
          approxBytes += estimateRowBytes(r);
          if (approxBytes > maxBytes) {
            throw new ResourceLimitError(
              `${what} memory limit exceeded (${approxBytes} > ${maxBytes} bytes)`,
            );
          }
          out.push(r);
        }
        break;
      }
      approxBytes += estimateBytes(batch);
      if (approxBytes > maxBytes) {
        throw new ResourceLimitError(
          `${what} memory limit exceeded (${approxBytes} > ${maxBytes} bytes)`,
        );
      }
      for (const r of rows) out.push(r);
    }
  } finally {
    await op.close();
  }
  return out;
}

function readRowInto(batch: Batch, logicalRow: number, out: SqlValue[]): void {
  const phys = batch.selection ? batch.selection[logicalRow]! : logicalRow;
  for (let c = 0; c < batch.columns.length; c++) {
    out[c] = getColumnValue(batch.columns[c]!, phys);
  }
}

// ---- 個別 BatchOperator 実装 ----

class EmptyOperator implements BatchOperator {
  open(): void {}
  async next(): Promise<Batch | null> {
    return null;
  }
  close(): void {}
}

class ValuesOperator implements BatchOperator {
  private emitted = false;
  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "values" }>,
    private readonly rt: ExecRuntime,
  ) {}
  open(): void {
    this.emitted = false;
  }
  async next(): Promise<Batch | null> {
    if (this.emitted) return null;
    this.emitted = true;
    if (this.plan.rows.length === 0) return null;
    const ctx = buildEvalContext(this.rt);
    const outRows: SqlValue[][] = [];
    for (const exprRow of this.plan.rows) {
      const vals: SqlValue[] = new Array(exprRow.length);
      for (let c = 0; c < exprRow.length; c++) {
        vals[c] = await evalExprAsync(exprRow[c]!, [], ctx);
      }
      outRows.push(vals);
    }
    return fromRows(outRows);
  }
  close(): void {}
}

/**
 * 点読取に替える走査の、区間の数の上限。batchGet が 1 つの Region へ 1 回の RPC で送るキーの数
 * (DEFAULT_BATCH_GET_CHUNK_SIZE) と同じにして、Coprocessor の走査より RPC が増えないようにする。
 */
const POINT_SCAN_MAX_KEYS = 256;

/**
 * 走査の区間のどれもがキーを 1 つしか持てないとき (主キーか一意索引の全列の等値)、そのキーを走査の順に返す。
 *
 * そういう走査は点読取で読む。取引がそのキーを既に読んでいれば RPC を送らずに済み、ここで読んだ値は後の文が使える
 * (覚えるのは取引のクライアントだけで、演算子は何も持たない)。SELECT の索引引き (`index_lookup.pointKeys`) と同じキーを
 * 同じ道で読むので、「読んでから書く」の UPDATE / DELETE が行を探し直さない。
 */
function pointKeysOfScan(scan: Extract<PhysicalPlan, { kind: "table_scan" | "index_scan" }>): Uint8Array[] | null {
  const { spans, table } = scan;
  if (spans.length === 0 || spans.length > POINT_SCAN_MAX_KEYS) return null;
  const index = scan.kind === "index_scan" ? scan.index : undefined;
  if (index && index.kind !== "unique") return null;
  const keys: Uint8Array[] = [];
  for (const span of spans) {
    const key = solePointKey(table, index, span);
    if (!key) return null;
    keys.push(key);
  }
  return scan.kind === "index_scan" && scan.reverse ? keys.reverse() : keys;
}

/**
 * 表の行と同じ `d/` にある索引 (ローカル索引、宣言した主キーの索引) の区間は、slot ごとに分かれている。Worker が自分で読むとき
 * (取引の中で、同じ区間に書いた後) に、区間の数だけ直列に往復しないよう、全部の区間を 1 つの走査として読む。答えは、区間を順に
 * 読んだものと同じ。取引がまとめて読めないか、区間が 1 つなら undefined。
 */
function scansTogether(txn: TxnHandle, index: IndexSchema, spans: readonly KeySpan[]): TxnHandle["scanKvSpans"] {
  return txn.scanKvSpans && spans.length > 1 && sharesRowSpace(index) ? txn.scanKvSpans.bind(txn) : undefined;
}

/**
 * 宣言した主キーの索引を、鍵の先頭の列の値を決めて読む走査 (`WHERE request_id = ?`) の follow。その値の項目は 1 つの slot に
 * 並び、行も同じ slot にあることが多いので、項目を読む Region に行も読ませる。ほかの索引と、先頭の列が決まらない走査は undefined。
 */
function prefixFollow(table: TableSchema, index: IndexSchema, fixedCols: number | undefined, rt: ExecRuntime): KeyFollow | undefined {
  return (fixedCols ?? 0) >= 1 && !rt.optOptions?.disableOptimizations ? keyFollowOf(table, index) : undefined;
}

/**
 * 走査の上の上位 n 件に、今までに残っている行の鍵。走査を通して持つ (行の束ごとに作り直さない)。
 *
 * 比べ方と同じ順位の扱いは、上の TopNOperator と同じ SyncTopNState がする (同じ鍵なら、先に来た行が残る)。走査が上へ渡すのは、
 * ここに入れた行の一部で、順は変えない。上の上位 n 件が最後に選ぶ行は、どれも、来た時点でここの上位 n 件に入っている。
 * ここに入れるのは、選ぶ段 (chooseLate) を通った束の行だけでよい: 入れる行が少なければ、残す行が増えるだけである。
 */
class LateTopN {
  private readonly state: SyncTopNState;
  constructor(
    private readonly orderBy: readonly OrderByItem[],
    n: number,
    private readonly ctx: EvalContext,
    maxBytes: number,
  ) {
    this.state = new SyncTopNState(orderBy, n, maxBytes);
  }
  /** rows のうち添字 among の行を順に入れ、束の終わりにまだ上位に残っている行の添字を、昇順で返す。 */
  admit(rows: readonly SqlValue[][], among: readonly number[]): number[] {
    const entered = new Map<SqlValue[], number>();
    for (const i of among) {
      const keys = this.orderBy.map((o) => evalExprSync(o.expr, rows[i]!, this.ctx));
      // 行の代わりに、空の印を入れる (行そのものは、上の上位 n 件が持つ)。
      const mark: SqlValue[] = [];
      if (this.state.feedRow(mark, keys)) entered.set(mark, i);
    }
    const kept: number[] = [];
    for (const mark of this.state.heldRows()) {
      const i = entered.get(mark);
      if (i !== undefined) kept.push(i);
    }
    return kept.sort((a, b) => a - b);
  }
}

/**
 * 行を取り出すときに当てる条件 (decodeMatchingTableRowsAsync の keep)。条件が読む出力の位置だけを、先に取り出させる。
 * 副問い合わせを持つ条件は、中からこの行のどの列を読むかがここからは分からないので、全部の列を先に取り出す。
 */
function keepOf(filter: BoundExpr | undefined, width: number, ctx: EvalContext) {
  if (!filter) return undefined;
  const refs = new Set<number>();
  if (exprContainsSubquery(filter)) for (let i = 0; i < width; i++) refs.add(i);
  else collectColRefs(filter, refs);
  return { indices: [...refs], passes: (row: SqlValue[]) => passes(filter, row, ctx) };
}

/**
 * 上位 n 件の下の走査の「選ぶ段」: 生の行の束 entries から、残りの条件に合い、走査を通した上位 n 件 (top) にまだ残る行の添字を、
 * 昇順で返す。行の外に置いた値は 1 つも読まない。残った行は「読む段」が、水和の予算で切って読む (条件は、もう当てない)。
 *
 * 行を選ぶことと値を読むことを分けるのは、Worker が 1 度に持つ値を、水和の予算と 1 行分までに保つため: 選ぶのに値を読むと、
 * 行を多く見るために、束の全部の値を 1 度に持つことになる。
 *
 * 絞らないとき null (束の全部を、条件も当てずに、読む段へ渡す。上位 n 件には入れない: 入れる行が少なければ、残す行が増える
 * だけである):
 * - 条件か並びの読む列に、行の外の値を持つ行がある (選ぶのに、値が要る)。
 * - VIRTUAL 列を出すのに、元の列が要る。
 * - 条件が副問い合わせを持つ (行のどの列を読むかが分からない)。
 */
async function chooseLate(
  table: TableSchema,
  entries: readonly { readonly value: Uint8Array }[],
  outputSlots: readonly number[],
  filter: BoundExpr | undefined,
  late: NonNullable<ExecRuntime["topN"]>,
  top: LateTopN,
  nullOnly: ReadonlySet<number> | undefined,
  ctx: EvalContext,
): Promise<number[] | null> {
  if (filter && exprContainsSubquery(filter)) return null;
  const needed = new Set<number>();
  if (filter) collectColRefs(filter, needed);
  for (const o of late.orderBy) collectColRefs(o.expr, needed);
  const rows = peekTableRows(table, entries, outputSlots, needed, nullOnly);
  if (!rows) return null;
  const kept: number[] = [];
  for (let i = 0; i < rows.length; i++) if (!filter || (await passes(filter, rows[i]!, ctx))) kept.push(i);
  return top.admit(rows, kept);
}

/**
 * 上位 n 件 top の下の、行を鍵で引く走査と、その出力の列で書いた並び、n (= LIMIT + OFFSET)。渡してよい場所は、ここだけで決める。
 *
 * 渡すのは、top から射影だけを通って走査に着くときだけ。間に条件、結合、集約、DISTINCT、窓関数があれば、走査の行がそのまま top に
 * 届くとは限らないので渡さない (走査の中の残りの条件は、走査が上位 n 件より先に当てる)。Region が上位 n 件まで行う走査を、
 * 取引の中で Worker が自分で読むとき (fallbackPlan) も、同じ決まりで辿る。
 *
 * 渡さない式 (並びの式と、間の射影の式。決まりは sql/fallible.ts の isPure の 1 つ):
 * - 副問い合わせか乱数を含むとき (行ごとに評価する回数と順が変わる)。
 * - 行の値によって誤りになりうるとき。走査が上位 n 件に残らない行を落とすと、その行の式は評価
 *   されなくなる。ここに来る上位 n 件 (入力が並びの順に届かないもの) は、今は候補の全部の行で評価して誤りにする (どの配置でも
 *   同じ)。落とすようにすると、誤りになるかどうかが、行の届く順 (索引の順、slot の順) で決まるようになる。SQLite も、上位に入りえない行の式は評価しないので、届く順で答えが変わる
 *   (`SELECT id, abs(v) … ORDER BY title LIMIT 1` は答え、`ORDER BY title DESC LIMIT 1` は誤りになる)。配置で変わらないほうを
 *   選んで、渡さない。
 * - 入力が並びの先頭の項の順に届く上位 n 件 (primaryKeyPresorted)。上の上位 n 件は、鍵が悪くなった行を見て読むのをやめる。
 *   走査がその行を落とすと、やめ時が分からなくなる。
 */
function topNBelow(top: Extract<PhysicalPlan, { kind: "top_n" }>, faults: OptimizeOptions["execFaults"]): ExecRuntime["topN"] {
  if (top.primaryKeyPresorted) return undefined;
  let orderBy = top.orderBy;
  for (let p = top.input; ; ) {
    if (p.kind === "table_scan" || p.kind === "index_lookup") {
      if (!orderBy.every((o) => isPure(o.expr))) return undefined;
      return { scan: p, orderBy, n: top.limit + (faults?.lateTopNIgnoresOffset ? 0 : top.offset) };
    }
    if (p.kind === "project") {
      const { exprs } = p;
      if (!exprs.every(isPure)) return undefined;
      // 並びの式を、射影の下の列で書き直す。
      orderBy = orderBy.map((o) => ({ ...o, expr: mapExpr(o.expr, (e) => (e.kind === "col" && (e.outerDepth ?? 0) === 0 ? exprs[e.index]! : e)) }));
      p = p.input;
    } else if (p.kind === "coprocessor_scan") p = p.fallbackPlan;
    else if (p.kind === "filter" && faults?.lateTopNThroughFilter) p = p.input;
    else return undefined;
  }
}

/**
 * 射影の下の走査と、その出力のうち「NULL かどうか」しか見られない位置。その列の大きい値は読まない: 行の外に置いた値は必ず NULL で
 * ないので、行の中の印だけで決まる。
 *
 * 射影から、条件・並べ替え・上位 n 件・LIMIT だけを通って走査に着くとき、走査の出力を見る式は、その間の節と射影の式で全部である
 * (射影より上は、射影の結果しか見ない)。その全部で、列が `IS NULL` / `IS NOT NULL` の中にしか現れなければ、値は要らない。
 * 式が副問い合わせを持つ、間にほかの節 (結合、集約、DISTINCT) がある、のどれかなら undefined。
 *
 * 答えはこの射影の下でだけ正しいので、計画の節に書き残さず、下の演算子を組み立てる時に渡す (`ExecRuntime.nullOnly`)。
 */
function nullOnlyBelow(project: Extract<PhysicalPlan, { kind: "project" }>): ExecRuntime["nullOnly"] {
  const exprs: BoundExpr[] = [...project.exprs];
  for (let p = project.input; ; ) {
    if (p.kind === "table_scan" || p.kind === "index_lookup") {
      if (p.residualFilter) exprs.push(p.residualFilter);
      const slots = nullnessOnly(exprs);
      return slots && { scan: p, slots };
    }
    if (p.kind === "coprocessor_scan") p = p.fallbackPlan;
    else if (p.kind === "filter") {
      exprs.push(p.predicate);
      p = p.input;
    } else if (p.kind === "sort" || p.kind === "top_n") {
      exprs.push(...p.orderBy.map((o) => o.expr));
      p = p.input;
    } else if (p.kind === "limit") p = p.input;
    else return undefined;
  }
}

/** 点読取で読んだ、存在するキーの項目。 */
async function* pointEntries(txn: TxnHandle, keys: readonly Uint8Array[], follow?: KeyFollow): AsyncGenerator<KvEntry> {
  const values = await txn.batchGet(keys, follow ? { follow } : undefined);
  for (let i = 0; i < keys.length; i++) {
    const value = values[i];
    if (value) yield { key: keys[i]!, value };
  }
}

class TableScanOperator implements BatchOperator {
  private spanIdx = 0;
  private iter: AsyncIterator<import("../contracts/phase1").KvEntry> | null = null;
  /** 区間のどれもがキーを 1 つしか持てないときの、まだ読んでいないキー。 */
  private points: Uint8Array[] | null = null;
  private readonly ctx: EvalContext;
  private readonly keep: ReturnType<typeof keepOf>;
  /** 上の上位 n 件から、並びと n を受け取っている。 */
  private readonly late: ExecRuntime["topN"];
  /** 走査を通した上位 n 件の鍵 (late があるとき)。走査を開くたびに作り直す。 */
  private top: LateTopN | undefined;
  /** 選ぶ段を通って、まだ値を読んでいない行 (late があるとき)。checked は、残りの条件を当て終えているか。 */
  private chosen: { entries: KvEntry[]; ests: number[]; checked: boolean } | null = null;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "table_scan" }>,
    private readonly rt: ExecRuntime,
  ) {
    this.ctx = buildEvalContext(rt);
    this.keep = keepOf(plan.residualFilter, plan.outputSlots.length, this.ctx);
    this.late = rt.topN?.scan === plan ? rt.topN : undefined;
  }

  open(): void {
    this.spanIdx = 0;
    this.iter = null;
    this.top = this.late && new LateTopN(this.late.orderBy, this.late.n, this.ctx, this.rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES);
    this.chosen = null;
    this.points = pointKeysOfScan(this.plan);
  }

  async next(): Promise<Batch | null> {
    const budget = toastHydrationBudget(this.rt.maxMemoryBytes);
    const rows: SqlValue[][] = [];
    let batchBytes = 0;
    const nullOnly = this.rt.nullOnly?.scan === this.plan ? this.rt.nullOnly.slots : undefined;
    while (rows.length < DEFAULT_BATCH_SIZE && (rows.length === 0 || batchBytes < budget)) {
      let rawEntries: KvEntry[] = [];
      let estBytes = 0;
      let checked = false;
      if (this.chosen) {
        // 選ぶ段を通った行の続き。水和した大きさが予算に届く所までを読む。
        const { entries, ests } = this.chosen;
        let take = 0;
        while (take < entries.length && (take === 0 || estBytes < budget)) estBytes += ests[take++]!;
        rawEntries = entries.splice(0, take);
        ests.splice(0, take);
        checked = this.chosen.checked;
        if (entries.length === 0) this.chosen = null;
      } else {
        /** 行ごとの、水和した大きさの見積り。 */
        const ests: number[] = [];
        let rawBytes = 0;
        while (rawEntries.length < DEFAULT_BATCH_SIZE - rows.length) {
          // 束は、水和した大きさが予算に届く所で切る。上位 n 件に残る行を先に選ぶときは、生の行の大きさで切る: 値を読むのは
          // 残った行だけなので、行を多く見てから選べる。
          if (rawEntries.length > 0 && (this.top ? rawBytes : estBytes) >= budget) break;
          if (!this.iter) {
            if (this.points) {
              this.iter = pointEntries(this.rt.txn, this.points);
              this.points = null;
              this.spanIdx = this.plan.spans.length;
            } else {
              if (this.spanIdx >= this.plan.spans.length) break;
              const sp = this.plan.spans[this.spanIdx++]!;
              // 区間がヘッダまで決まっていない走査 (表の全部) は、同じ区間に並ぶ索引の項目を、Region に読み飛ばさせる。
              const only = this.plan.exactHeaderMatched ? {} : { only: { tableId: this.plan.table.tableId, kind: 0 } };
              this.iter = this.rt.txn.scanKv(sp, only)[Symbol.asyncIterator]();
            }
          }
          const step = await this.iter.next();
          if (step.done) {
            this.iter = null;
            continue;
          }
          const entry = step.value;
          if (!this.plan.exactHeaderMatched) {
            if (!matchesDataHeader(entry.key, this.plan.table.tableId, 0)) continue;
          }
          const est = estimateHydratedRowBytes(this.plan.table, decodeRawRow(entry.value), entry.value.byteLength, this.plan.outputSlots);
          ests.push(est);
          estBytes += est;
          rawBytes += entry.value.byteLength;
          rawEntries.push(entry);
        }
        if (rawEntries.length === 0) break;
        if (this.top) {
          // 選ぶ段。束に読む大きい値がなければ、絞っても読む量は減らないので、そのまま読む段へ渡す。
          const pending = rawEntries.some((e, i) => ests[i]! > e.value.byteLength);
          const kept = pending ? await chooseLate(this.plan.table, rawEntries, this.plan.outputSlots, this.plan.residualFilter, this.late!, this.top, nullOnly, this.ctx) : null;
          this.chosen = { entries: kept ? kept.map((i) => rawEntries[i]!) : rawEntries, ests: kept ? kept.map((i) => ests[i]!) : ests, checked: kept !== null };
          if (this.chosen.entries.length === 0) this.chosen = null;
          continue;
        }
      }
      // 読む段。残りの条件が読む列だけを先に取り出し、条件に合った行だけ、ほかの大きい値を読む (選ぶ段で当て終えていれば、当てない)。
      const decodedBatch = await decodeMatchingTableRowsAsync(this.rt.txn, this.plan.table, rawEntries, this.plan.outputSlots, {
        maxBatchBytes: budget,
        nullOnly,
        keep: checked ? undefined : this.keep,
      });
      batchBytes += estBytes;
      for (const decoded of decodedBatch) rows.push(decoded);
    }
    if (rows.length === 0) return null;
    return fromRows(rows);
  }

  async close(): Promise<void> {
    if (this.iter?.return) await this.iter.return();
    this.iter = null;
  }
}

class IndexScanOperator implements BatchOperator {
  private spanIdx = 0;
  /** これまでに返した束の数。 */
  private batches = 0;
  private iter: AsyncIterator<import("../contracts/phase1").KvEntry> | null = null;
  /** 区間のどれもがキーを 1 つしか持てないときの、まだ読んでいないキー。 */
  private points: Uint8Array[] | null = null;
  private readonly ctx: EvalContext;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "index_scan" }>,
    private readonly rt: ExecRuntime,
  ) {
    this.ctx = buildEvalContext(rt);
  }

  open(): void {
    this.spanIdx = 0;
    this.iter = null;
    this.batches = 0;
    this.points = pointKeysOfScan(this.plan);
  }

  async next(): Promise<Batch | null> {
    const rows: SqlValue[][] = [];
    // 上位 K 件で止まる走査は、小さい束から返す (読み切る前に、上の TopN が止められるように)。束は返すたびに倍にする。
    const target =
      this.plan.topKHint === undefined
        ? DEFAULT_BATCH_SIZE
        : Math.min(DEFAULT_BATCH_SIZE, orderedPageRows(this.plan.topKHint) * 2 ** Math.min(this.batches++, 8));
    while (rows.length < target) {
      if (!this.iter) {
        if (this.points) {
          this.iter = pointEntries(this.rt.txn, this.points, this.rt.rowsFollow ? keyFollowOf(this.plan.table, this.plan.index) : undefined);
          this.points = null;
          this.spanIdx = this.plan.spans.length;
        } else {
          if (this.spanIdx >= this.plan.spans.length) break;
          const { spans, reverse } = this.plan;
          // 上位 K 件で止まる走査 (取引の中で、Region の TopN を使えないとき) は、小さいページから読む。
          const opts = { reverse, ...(this.plan.topKHint !== undefined ? { pageRows: orderedPageRows(this.plan.topKHint) } : {}) };
          const together = scansTogether(this.rt.txn, this.plan.index, spans);
          if (together) {
            this.spanIdx = spans.length;
            this.iter = together(spans, opts)[Symbol.asyncIterator]();
          } else {
            const at = this.spanIdx++;
            this.iter = this.rt.txn.scanKv(spans[reverse ? spans.length - 1 - at : at]!, opts)[Symbol.asyncIterator]();
          }
        }
      }
      const step = await this.iter.next();
      if (step.done) {
        this.iter = null;
        continue;
      }
      const entry = step.value;
      if (!this.plan.exactHeaderMatched && sharesRowSpace(this.plan.index)) {
        if (!matchesDataHeader(entry.key, this.plan.table.tableId, this.plan.index.indexId)) {
          continue;
        }
      }
      const decoded = decodeIndexCoveringRow(entry.value, this.plan.index, this.plan.outputMap, { key: entry.key, table: this.plan.table });
      if (this.plan.residualFilter && !(await passes(this.plan.residualFilter, decoded, this.ctx))) continue;
      rows.push(decoded);
    }
    if (rows.length === 0) return null;
    return fromRows(rows);
  }

  async close(): Promise<void> {
    if (this.iter?.return) await this.iter.return();
    this.iter = null;
  }
}

/**
 * 索引引き 1 回の束で batchGet に渡す行キーの上限。当たり 1 件ごとに点読取の RPC を直列に送らず、
 * 束ねて Region ごとに 1 RPC で読む (DistributedTxnHandle の 1 RPC あたりの上限と揃える)。
 */
export const INDEX_LOOKUP_BATCH_SIZE = 256;
/** 上位 K 件で止まる索引引きが、索引の項目を K より余分に読む行数の下限。 */
const INDEX_LOOKUP_SPARE_ROWS = 4;
/**
 * 上位 K 件で止まる索引の走査が読む、最初のページの行数。残余の条件で数行落ちても 1 ページで済むように少し多く取る。
 * 足りなければ続きのページを 4 倍ずつ大きくするので、読む行は K に比例する。
 */
const orderedPageRows = (topK: number) => topK + (topK >> 2) + INDEX_LOOKUP_SPARE_ROWS;

/**
 * 索引区間群または unique 厳密点キー列から、対応する本体データ行キー (`d/...`) を走査順に返す共有ストリーム。
 * - unique 点キーが揃っていれば `batchGet` で束ねて読む (取引内点読取キャッシュも効く)。
 * - 未確定書込と交差しない複数/単一区間は `execCoprocessor` (`scanKind: "index_keys"`) で Region ごとに 1 RPC へ束ねる。
 * - 未確定書込と交差する場合 (RYOW) または最適化無効時は `scanKv` へフォールバックする。
 */
async function* streamIndexDataKeys(
  table: TableSchema,
  index: IndexSchema,
  spans: readonly KeySpan[],
  pointKeys: readonly Uint8Array[] | undefined,
  exactHeaderMatched: boolean,
  reverse: boolean,
  rt: ExecRuntime,
  exactLimit?: number,
  pointWindow = INDEX_LOOKUP_BATCH_SIZE,
  /** 途中で止まることの多い走査の、最初のページの行数 (CoprocessorPlanBase.pageRows)。 */
  pageRows?: number,
  /**
   * 区間の項目を読む Region に、その指す行も一緒に読ませる (prefixFollow の返すもの)。項目の走査と行の読取が、1 往復になる。
   * 行を運ぶのは Region の scan なので、Coprocessor は使わない。
   */
  follow?: KeyFollow,
): AsyncGenerator<Uint8Array> {
  if (exactLimit !== undefined && exactLimit <= 0) return;
  let remaining = exactLimit;

  if (pointKeys && pointKeys.length > 0 && index.kind === "unique") {
    const ordered = reverse ? [...pointKeys].reverse() : pointKeys;
    // 宣言した主キーの索引の項目は、行と同じ Region にあることが多い。項目を読む Region に、行も一緒に読ませる
    // (行は取引が覚えるので、この後の行の読取は RPC を送らない)。
    const follow = keyFollowOf(table, index);
    const window = follow ? Math.min(pointWindow, FOLLOW_BATCH_KEYS) : pointWindow;
    for (let i = 0; i < ordered.length; i += window) {
      const entries = await rt.txn.batchGet(ordered.slice(i, i + window), follow ? { follow } : undefined);
      for (const entry of entries) {
        if (entry !== null) {
          yield encodeDataKeyForUniquePayload(table, index, entry);
          if (remaining !== undefined && --remaining <= 0) return;
        }
      }
    }
    return;
  }
  if (spans.length === 0) return;

  // 取引が索引の項目を書いていても、Region には書いた項目を除かせて読ませ、書いた項目を索引の順に挟む (ownWritesIn)。
  const own: OwnWrites =
    follow || rt.optOptions?.disableOptimizations
      ? "worker"
      : ownWritesIn(rt.txn, spans, !exactHeaderMatched && sharesRowSpace(index) ? { tableId: table.tableId, kind: index.indexId } : undefined);
  if (own !== "worker") {
    const coproPlan: V2CoprocessorPlan = {
      kind: "v2_scan",
      outputTypes: own === null ? ["blob"] : ["blob", "blob"],
      scanKind: "index_keys",
      table,
      index,
      exactHeaderMatched,
      outputSlots: [],
      reverse,
      ...(exactLimit !== undefined ? { limit: exactLimit } : pageRows !== undefined ? { pageRows } : {}),
      // 書いた項目を挟む位置を決めるために、Region が返す項目のキーも受け取る。
      ...(own === null ? {} : { withEntryKey: true }),
      maxMemoryBytes: rt.maxMemoryBytes,
      params: rt.params,
      nowMs: rt.nowMs,
    };
    // 書いた項目 (削除を除く) を、読む順に並べたもの。Region の項目より手前のものから、順に挟む。
    const mine = own === null ? [] : reverse ? [...own.puts].reverse() : own.puts;
    let at = 0;
    const before = (entryKey: Uint8Array) => (reverse ? compareBytes(mine[at]!.key, entryKey) > 0 : compareBytes(mine[at]!.key, entryKey) < 0);
    const planFor = own === null ? () => coproPlan : (region: KeySpan) => ({ ...coproPlan, excludeKeys: excludedIn(own.exclude, region) });
    for await (const batch of rt.txn.execCoprocessor(spans, planFor)) {
      const col = batch.columns[0];
      if (!col) continue;
      const entryCol = batch.columns[1];
      const sel = batch.selection;
      for (let r = 0; r < batch.rowCount; r++) {
        const v = getColumnValue(col, sel ? sel[r]! : r);
        if (!v || v.tag !== "blob") continue;
        const entryKey = entryCol ? getColumnValue(entryCol, sel ? sel[r]! : r) : null;
        while (at < mine.length && entryKey?.tag === "blob" && before(entryKey.value)) {
          yield buildDataRowKeyFromIndexEntry(mine[at++]!, table, index);
          if (remaining !== undefined && --remaining <= 0) return;
        }
        yield v.value;
        if (remaining !== undefined && --remaining <= 0) return;
      }
    }
    for (; at < mine.length; at++) {
      yield buildDataRowKeyFromIndexEntry(mine[at]!, table, index);
      if (remaining !== undefined && --remaining <= 0) return;
    }
    return;
  }

  const together = scansTogether(rt.txn, index, spans);
  const runs = together ? [spans] : spans.map((sp) => [sp]);
  for (let i = 0; i < runs.length; i++) {
    const run = reverse ? runs[runs.length - 1 - i]! : runs[i]!;
    // 読む行数が決まっていれば、それを最初のページの行数にする (未確定の削除で足りなければ、次のページを読む)。
    const scanOpts = {
      ...(remaining !== undefined && exactHeaderMatched ? { reverse, limit: remaining, pageRows: remaining } : { reverse, ...(pageRows !== undefined ? { pageRows } : {}) }),
      ...(follow ? { follow } : {}),
    };
    for await (const entry of together ? together(run, scanOpts) : rt.txn.scanKv(run[0]!, scanOpts)) {
      if (!exactHeaderMatched && sharesRowSpace(index)) {
        if (!matchesDataHeader(entry.key, table.tableId, index.indexId)) continue;
      }
      yield buildDataRowKeyFromIndexEntry(entry, table, index);
      if (remaining !== undefined && --remaining <= 0) return;
    }
  }
}

class IndexLookupOperator implements BatchOperator {
  private keyIter: AsyncGenerator<Uint8Array> | null = null;
  private pendingPairs: { readonly key: Uint8Array; readonly value: Uint8Array; readonly estBytes: number }[] = [];
  private readonly ctx: EvalContext;
  /** これまでに本体を読んだ回数。上位 K 件のヒントで束を小さく始めたとき、束を広げるのに使う。 */
  private pulls = 0;

  private readonly keep: ReturnType<typeof keepOf>;
  /** 上の上位 n 件から、並びと n を受け取っている。 */
  private readonly late: ExecRuntime["topN"];
  /** 走査を通した上位 n 件の鍵 (late があるとき)。走査を開くたびに作り直す。 */
  private top: LateTopN | undefined;
  /** pendingPairs の行は、選ぶ段で残りの条件を当て終えている。 */
  private pendingChecked = false;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "index_lookup" }>,
    private readonly rt: ExecRuntime,
  ) {
    this.ctx = buildEvalContext(rt);
    this.keep = keepOf(plan.residualFilter, plan.outputSlots.length, this.ctx);
    this.late = rt.topN?.scan === plan ? rt.topN : undefined;
  }

  async open(): Promise<void> {
    if (this.keyIter) await this.keyIter.return(undefined);
    this.keyIter = null;
    this.pendingPairs = [];
    this.pulls = 0;
    this.top = this.late && new LateTopN(this.late.orderBy, this.late.n, this.ctx, this.rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES);
    this.pendingChecked = false;
  }

  /** 索引を走査順に進め、当たった行キーを最大 max 件集める。空なら索引の終わり。 */
  private async pullDataKeys(max: number): Promise<Uint8Array[]> {
    if (!this.keyIter) {
      this.keyIter = streamIndexDataKeys(
        this.plan.table,
        this.plan.index,
        this.plan.spans,
        this.plan.pointKeys,
        this.plan.exactHeaderMatched,
        this.plan.reverse,
        this.rt,
        this.plan.exactLimit,
        INDEX_LOOKUP_BATCH_SIZE,
        // 上位 K 件で止まる走査は、索引の項目を先読みしない。残余の条件が行を落としても、読む行は K に比例する。
        this.plan.topKHint !== undefined ? orderedPageRows(this.plan.topKHint) : undefined,
        prefixFollow(this.plan.table, this.plan.index, this.plan.eqCols, this.rt),
      );
    }
    const keys: Uint8Array[] = [];
    while (keys.length < max) {
      const step = await this.keyIter.next();
      if (step.done) break;
      keys.push(step.value);
    }
    return keys;
  }

  async next(): Promise<Batch | null> {
    const budget = toastHydrationBudget(this.rt.maxMemoryBytes);
    const rows: SqlValue[][] = [];
    let emittedBytes = 0;
    const hintBatchCap =
      this.plan.exactLimit ??
      (this.plan.topKHint !== undefined
        ? Math.max(1, this.plan.topKHint + 1)
        : INDEX_LOOKUP_BATCH_SIZE);
    // 上位 K 件のヒントがあれば、K 行そろったところで一度返す (上の TopN が、足りるかどうかを決める)。
    const batchTarget = Math.min(DEFAULT_BATCH_SIZE, this.plan.exactLimit ?? Math.max(1, this.plan.topKHint ?? INDEX_LOOKUP_BATCH_SIZE));
    const nullOnly = this.rt.nullOnly?.scan === this.plan ? this.rt.nullOnly.slots : undefined;
    while (rows.length < batchTarget && (rows.length === 0 || emittedBytes < budget)) {
      if (this.pendingPairs.length === 0) {
        // 本体行の batchGet 自体は Region 側 1 MiB 応答上限と TOAST ポインタ (29B) で小さく収まるため、
        // 小行 256 件 (または上位 TopN の有界ヒント幅) を 1 RPC でまとめ読みしつつ、水和束 (sub) だけを budget 以下に切る。
        // 残余の条件が行を落とすと、ヒントの件数ちょうどでは足りず、足りない分を 1 件ずつ読み足す往復が続く。
        // 読むたびに束を倍にして、往復の数を、読む行の数の対数に抑える (読み過ぎは高々 2 倍)。
        const pullLimit =
          this.plan.exactLimit !== undefined || this.plan.topKHint === undefined
            ? Math.min(INDEX_LOOKUP_BATCH_SIZE, hintBatchCap, batchTarget - rows.length)
            : Math.min(INDEX_LOOKUP_BATCH_SIZE, hintBatchCap * 2 ** Math.min(this.pulls, 8));
        this.pulls++;
        const dataKeys = await this.pullDataKeys(pullLimit);
        if (dataKeys.length === 0) break;
        const rawRows = await this.rt.txn.batchGet(dataKeys);
        for (let i = 0; i < rawRows.length; i++) {
          const rawRow = rawRows[i];
          if (!rawRow) continue;
          const estBytes = estimateHydratedRowBytes(this.plan.table, decodeRawRow(rawRow), rawRow.byteLength, this.plan.outputSlots);
          this.pendingPairs.push({ key: dataKeys[i]!, value: rawRow, estBytes });
        }
        this.pendingChecked = false;
        // 選ぶ段: 上位 n 件に残る行を、値を読む前に選ぶ。束に読む大きい値がなければ、絞っても読む量は減らないので、そのまま渡す。
        if (this.top && this.pendingPairs.some((p) => p.estBytes > p.value.byteLength)) {
          const kept = await chooseLate(this.plan.table, this.pendingPairs, this.plan.outputSlots, this.plan.residualFilter, this.late!, this.top, nullOnly, this.ctx);
          if (kept) {
            this.pendingPairs = kept.map((i) => this.pendingPairs[i]!);
            this.pendingChecked = true;
          }
        }
        if (this.pendingPairs.length === 0) continue;
      }
      // 1 回の水和束が budget を超えない範囲だけ切り出し、LIMIT 早期打切り時の過剰水和を防ぐ。
      let take = 0;
      let chunkBytes = 0;
      while (take < this.pendingPairs.length) {
        const b = this.pendingPairs[take]!.estBytes;
        if (take > 0 && chunkBytes + b > budget) break;
        chunkBytes += b;
        take++;
      }
      const sub = this.pendingPairs.splice(0, take);
      // 読む段。残りの条件が読む列だけを先に取り出し、条件に合った行だけ、ほかの大きい値を読む (選ぶ段で当て終えていれば、当てない)。
      const decodedBatch = await decodeMatchingTableRowsAsync(this.rt.txn, this.plan.table, sub, this.plan.outputSlots, {
        maxBatchBytes: budget,
        nullOnly,
        keep: this.pendingChecked ? undefined : this.keep,
      });
      emittedBytes += chunkBytes;
      for (const decoded of decodedBatch) rows.push(decoded);
    }
    if (rows.length === 0) return null;
    return fromRows(rows);
  }

  async close(): Promise<void> {
    if (this.keyIter) await this.keyIter.return(undefined);
    this.keyIter = null;
    this.pendingPairs = [];
  }
}

/** Worker が自分で読む計画 (`fallbackPlan`) の、いちばん下の走査。条件と射影の他に何かが挟まっていれば null。 */
function scanOfFallback(plan: PhysicalPlan): Extract<PhysicalPlan, { kind: "table_scan" | "index_scan" }> | null {
  for (let p = plan; ; p = p.input) {
    if (p.kind === "table_scan" || p.kind === "index_scan") return p;
    if (p.kind !== "filter" && p.kind !== "project") return null;
  }
}

/** 取引が書いた鍵を Region に除かせる走査の上限 (鍵の数と、鍵の大きさの合計)。超えれば、Worker が自分で読んで書込を重ねる。 */
export const EXCLUDE_MAX_KEYS = 4_096;
export const EXCLUDE_MAX_BYTES = 256 * 1024;

/**
 * 取引の確定していない書込が、Coprocessor の走査に掛かるときの読み方。
 * - null: 掛からない。そのまま Region に読ませる。
 * - "worker": Worker が自分で区間を読んで書込を重ねる (`fallbackPlan`)。条件も集約も上位 n 件も Worker が行を受け取って評価する。
 * - exclude と puts: Region には書いた鍵 (exclude) を無いものとして読ませ、Worker が書いた値 (puts。削除は入らない) に同じ
 *   条件と式を当てて、Region の答えに足す。Region の仕事 (条件、集約、上位 n 件、LIMIT で止まること) は変わらない。
 */
type OwnWrites = null | "worker" | { readonly exclude: readonly Uint8Array[]; readonly puts: readonly KvEntry[] };

/**
 * 不変条件: 取引は、自分の書込を読む (Read-Your-Own-Writes)。書いた鍵の値は Worker だけが知っているので、その鍵については
 * Region の値を使わない。持ち場は、Coprocessor の走査を開く所 (CoprocessorScanOperator と、その上の集約・上位 n 件)。
 *
 * Region に除かせるのは、上限 (EXCLUDE_MAX_KEYS、EXCLUDE_MAX_BYTES) に収まるときだけ。索引の順に読んで途中で止まる走査で、
 * 上位 n 件を Region に任せていないもの (fallbackPlan の走査が topKHint を持つ) は、Worker が書込を重ねて順に読めば同じように
 * 止まれるので、そのままにする: Region の答えに後から行を足すと、順が崩れて止まれなくなる。
 * 読取集合は変わらない: 走査の区間 (か、上の上位 n 件が決めた範囲) が載る。除いた鍵は区間の中にあるが、その値は使っていない。
 */
function ownWritesUnder(plan: Extract<PhysicalPlan, { kind: "coprocessor_scan" }>, txn: TxnHandle): OwnWrites {
  if (!txn.hasStagedWritesIn(plan.spans)) return null;
  const cp = plan.coprocessorPlan;
  const scan = scanOfFallback(plan.fallbackPlan);
  if (scan === null) return "worker";
  if (cp.topN === undefined && cp.partialAgg === undefined && scan.kind === "index_scan" && scan.topKHint !== undefined) return "worker";
  const kind = cp.exactHeaderMatched ? undefined : cp.scanKind === "table" ? 0 : cp.index && sharesRowSpace(cp.index) ? cp.index.indexId : undefined;
  return ownWritesIn(txn, plan.spans, kind === undefined ? undefined : { tableId: cp.table.tableId, kind });
}

/**
 * 取引の確定していない書込のうち、区間 spans の走査が読むキーに掛かるもの (OwnWrites)。only は、表の区間の全部を読む走査の
 * 読みたい kind: 同じ区間に並ぶ、ほかの kind (行を読むなら索引の項目) への書込は、走査に関わらない。TOAST のチャンクは行の値が
 * 指すもので、走査は読まない。
 */
function ownWritesIn(txn: TxnHandle, spans: readonly KeySpan[], only?: { readonly tableId: number; readonly kind: number }): OwnWrites {
  if (!txn.hasStagedWritesIn(spans)) return null;
  const ops = txn.stagedWritesIn?.(spans, 8 * EXCLUDE_MAX_KEYS);
  if (!ops) return "worker";
  const mine = ops.filter((op) => !isOverflowKey(op.key) && (only === undefined || matchesDataHeader(op.key, only.tableId, only.kind)));
  if (mine.length === 0) return null;
  if (mine.length > EXCLUDE_MAX_KEYS || mine.reduce((n, op) => n + op.key.length, 0) > EXCLUDE_MAX_BYTES) return "worker";
  return { exclude: mine.map((op) => op.key), puts: mine.filter((op) => op.kind === "put") };
}

/** 除く鍵 exclude (昇順) のうち、Region の区間に入るもの。要求には、その Region が読みうる鍵だけを載せる。 */
const excludedIn = (exclude: readonly Uint8Array[], region: KeySpan): Uint8Array[] =>
  exclude.filter((key) => compareBytes(key, region.startKey) >= 0 && compareBytes(key, region.endKey) < 0);

/**
 * 取引が書いた値 (puts。キーの昇順) だけを走査が返す、取引の見え方。Worker が自分で読む計画 (`fallbackPlan`) をこの上で流すと、
 * 書いた行に、Region と同じ条件と式を当てた行が出る。走査の他 (TOAST のチャンクの点読取など) は、元の取引がそのまま答える。
 * 読取集合には何も載せない: 区間は、Region に送った走査が載せる。
 */
function ownWritesOnly(txn: TxnHandle, puts: readonly KvEntry[]): TxnHandle {
  const scan = async function* (spans: readonly KeySpan[], opts?: { reverse?: boolean; limit?: number }): AsyncIterable<KvEntry> {
    let left = opts?.limit ?? Infinity;
    const ordered = opts?.reverse ? [...spans].reverse() : spans;
    for (const span of ordered) {
      const inside = puts.filter((e) => compareBytes(e.key, span.startKey) >= 0 && compareBytes(e.key, span.endKey) < 0);
      for (const entry of opts?.reverse ? inside.reverse() : inside) {
        if (left-- <= 0) return;
        yield entry;
      }
    }
  };
  return new Proxy(txn, {
    get(target, prop) {
      if (prop === "scanKv") return (span: KeySpan, opts?: { reverse?: boolean; limit?: number }) => scan([span], opts);
      if (prop === "scanKvSpans") return scan;
      const value: unknown = Reflect.get(target, prop, target);
      return typeof value === "function" ? (value as (...args: unknown[]) => unknown).bind(target) : value;
    },
  });
}

/**
 * Coprocessor 押し下げをバイパスして Worker 側 `fallbackPlan` へ切替えるべきか (RYOW / 点読取)。
 * Region の境目が slot の途中にあっても押し下げる: 行とその TOAST のチャンクは、必ず同じ Region にある。
 *
 * 取引の書込が走査に掛かっても、Region に書いた鍵を除かせて読めるなら、押し下げたままにする (ownWritesUnder)。
 * 書ける取引の中で、走査がキーを数個の点で読めるなら、Region に計画を送らず、Worker が点読取で読む (pointKeysOfScan)。読む行は
 * 同じで、RPC も増えない。ただし 64 KiB を超える値 (TOAST) を持つ行は、値を取りに行く往復が 1 つ増える。
 * 区間は Worker が読む側の走査のもので判定する (Coprocessor に渡す区間は、slot ごとに分けた別のものでありうる)。
 */
function shouldBypassCoprocessor(
  plan: Extract<PhysicalPlan, { kind: "coprocessor_scan" }>,
  txn: TxnHandle,
  own: OwnWrites = ownWritesUnder(plan, txn),
): boolean {
  if (own === "worker") return true;
  // 書かない取引 (autocommit の SELECT) では、読んだ値を後で使う文がない。Region に任せれば、大きい値 (TOAST) も同じ往復で組み立てる。
  if (txn.readOnly) return false;
  const scan = scanOfFallback(plan.fallbackPlan);
  return scan !== null && pointKeysOfScan(scan) !== null;
}

/** 計画 (条件と射影を通して) の下の Coprocessor の走査が、Region の答えの後ろに、取引の書いた行を足すか。 */
function addsOwnWrites(plan: PhysicalPlan, txn: TxnHandle): boolean {
  for (let p = plan; ; p = p.input) {
    if (p.kind === "coprocessor_scan") {
      const own = ownWritesUnder(p, txn);
      return own !== null && own !== "worker" && own.puts.length > 0 && !shouldBypassCoprocessor(p, txn, own);
    }
    if (p.kind !== "filter" && p.kind !== "project") return false;
  }
}

class CoprocessorScanOperator implements BatchOperator {
  private iter: AsyncIterator<Batch> | null = null;
  private fallbackOp: BatchOperator | null = null;
  /** 取引が書いた値のうち、Region の答えの後に足すもの (まだ足していなければ)。 */
  private mine: readonly KvEntry[] | null = null;
  private mineOp: BatchOperator | null = null;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "coprocessor_scan" }>,
    private readonly rt: ExecRuntime,
  ) {}

  async open(): Promise<void> {
    const own = ownWritesUnder(this.plan, this.rt.txn);
    if (shouldBypassCoprocessor(this.plan, this.rt.txn, own)) {
      this.fallbackOp = buildOperator(this.plan.fallbackPlan, this.rt);
      await this.fallbackOp.open();
      return;
    }
    const coproPlan = {
      ...this.plan.coprocessorPlan,
      params: this.rt.params,
      nowMs: this.rt.nowMs,
      maxMemoryBytes: this.rt.maxMemoryBytes ?? this.plan.coprocessorPlan.maxMemoryBytes,
    };
    const exclude = own === null || own === "worker" ? null : own.exclude;
    this.mine = own === null || own === "worker" || own.puts.length === 0 ? null : own.puts;
    // 除く鍵は、要求を送る Region の区間に入るものだけを載せる。
    const planFor = exclude === null ? () => coproPlan : (region: KeySpan) => ({ ...coproPlan, excludeKeys: excludedIn(exclude, region) });
    this.iter = this.rt.txn
      // 読んだ区間を載せない走査は、すぐ上の上位 n 件が、答えを決めた範囲だけを読取集合に載せる (top_n.readBound)。
      .execCoprocessor(this.plan.spans, planFor, this.plan.unrecordedReads ? { recordReadSpan: false } : undefined)
      [Symbol.asyncIterator]();
  }

  async next(): Promise<Batch | null> {
    if (this.fallbackOp) {
      return this.fallbackOp.next();
    }
    if (this.iter) {
      for (;;) {
        const step = await this.iter.next();
        if (step.done) break;
        if (step.value.rowCount > 0) return step.value;
      }
      this.iter = null;
    }
    return this.nextOfMine();
  }

  /**
   * 取引が書いた行に、Region と同じ条件と式を当てたもの。Region の答えを全部渡した後で、求められてから評価する: LIMIT で
   * 止まる文は、ここまで来ないので、書いた行の式が誤りになるものでも誤りにならない。
   * 集約を Region に任せた走査では、書いた行を同じ式で部分集約した 1 束を返す (上の集約が、Region の束と合わせる)。上位 n 件を
   * 任せた走査では、行をそのまま返す (上の上位 n 件が、Region の上位と合わせて選び直す)。
   */
  private async nextOfMine(): Promise<Batch | null> {
    if (this.mine === null) return null;
    if (this.mineOp === null) {
      this.mineOp = buildOperator(this.plan.fallbackPlan, { ...this.rt, txn: ownWritesOnly(this.rt.txn, this.mine) });
      await this.mineOp.open();
    }
    const agg = this.plan.coprocessorPlan.partialAgg;
    if (!agg) {
      for (;;) {
        const batch = await this.mineOp.next();
        if (batch === null) break;
        if (batch.rowCount > 0) return batch;
      }
      this.mine = null;
      return null;
    }
    const ctx: EvalContext = { params: this.rt.params, nowMs: this.rt.nowMs };
    const state = new SyncHashAggState(agg.groupBy, agg.groupCollations, agg.aggregates, agg.bareExprs ?? [], agg.hasGroupBy, this.rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES);
    let rows = 0;
    for (let batch; (batch = await this.mineOp.next()) !== null; ) {
      for (const row of toRows(batch)) {
        state.feedRow(row, ctx);
        rows++;
      }
    }
    this.mine = null;
    // 当たる行が無ければ、足すものは無い (GROUP BY のない集約の「0 行」の束は、Region が返している)。
    return rows > 0 ? compact(state.emitPartialBatch()) : null;
  }

  async close(): Promise<void> {
    if (this.fallbackOp) {
      await this.fallbackOp.close();
      this.fallbackOp = null;
    }
    if (this.mineOp) {
      await this.mineOp.close();
      this.mineOp = null;
    }
    this.mine = null;
    if (this.iter?.return) await this.iter.return();
    this.iter = null;
  }
}

/**
 * 子のバッチの各行に式を掛ける演算子。途中の行が誤りなら、まず手前の行の結果を渡し、誤りは次に求められたときに投げる。
 *
 * まとめて計算すると、上の LIMIT が要らない行の誤りも起きる。どこまでが 1 つのバッチかは Region の分かれ方で変わるので、すぐに
 * 投げると、同じ文が行の置き場所で落ちたり通ったりする。
 */
abstract class RowwiseOperator implements BatchOperator {
  private held: { readonly error: unknown } | null = null;

  constructor(private readonly child: BatchOperator) {}

  protected abstract evaluate(batch: Batch): Promise<Batch>;

  async open(): Promise<void> {
    this.held = null;
    await this.child.open();
  }

  async next(): Promise<Batch | null> {
    for (;;) {
      if (this.held) throw this.held.error;
      const batch = await this.child.next();
      if (!batch) return null;
      if (batch.rowCount === 0) continue;
      const out = await this.evaluate(batch).catch((error: unknown) => this.before(batch, error));
      if (out.rowCount > 0) return out;
    }
  }

  /** error になる行より手前の結果。 */
  private async before(batch: Batch, error: unknown): Promise<Batch> {
    if (!isEvalError(error)) throw error;
    this.held = { error };
    const rows: SqlValue[][] = [];
    for (let r = 0; r < batch.rowCount; r++) {
      const one = await this.evaluate(withSelection(batch, Uint32Array.of(r))).catch(() => null);
      if (!one) break;
      rows.push(...toRows(one));
    }
    return fromRows(rows);
  }

  async close(): Promise<void> {
    await this.child.close();
  }
}

class FilterOperator extends RowwiseOperator {
  private readonly ctx: EvalContext;
  private readonly hasSub: boolean;

  constructor(
    child: BatchOperator,
    private readonly predicate: BoundExpr,
    rt: ExecRuntime,
  ) {
    super(child);
    this.ctx = buildEvalContext(rt);
    this.hasSub = exprContainsSubquery(predicate);
  }

  protected async evaluate(batch: Batch): Promise<Batch> {
    if (!this.hasSub) return filterBatchSync(batch, this.predicate, this.ctx);
    const passed: number[] = [];
    const scratch: SqlValue[] = new Array(batch.columns.length);
    for (let r = 0; r < batch.rowCount; r++) {
      readRowInto(batch, r, scratch);
      if (await passes(this.predicate, scratch, this.ctx)) passed.push(r);
    }
    return withSelection(batch, new Uint32Array(passed));
  }
}

class ProjectOperator extends RowwiseOperator {
  private readonly ctx: EvalContext;
  private readonly hasSub: boolean;

  constructor(
    child: BatchOperator,
    private readonly exprs: readonly BoundExpr[],
    rt: ExecRuntime,
  ) {
    super(child);
    this.ctx = buildEvalContext(rt);
    this.hasSub = exprs.some(exprContainsSubquery);
  }

  protected async evaluate(batch: Batch): Promise<Batch> {
    if (!this.hasSub) {
      return projectBatchSync(batch, this.exprs, this.ctx);
    }
    const rows: SqlValue[][] = new Array(batch.rowCount);
    const scratch: SqlValue[] = new Array(batch.columns.length);
    for (let r = 0; r < batch.rowCount; r++) {
      readRowInto(batch, r, scratch);
      const outRow: SqlValue[] = new Array(this.exprs.length);
      for (let c = 0; c < this.exprs.length; c++) {
        outRow[c] = await evalExprAsync(this.exprs[c]!, scratch, this.ctx);
      }
      rows[r] = outRow;
    }
    return fromRows(rows);
  }
}

/** HashJoin キーの SQLite 親和性正規化 (左右両側に同じ比較親和性 `comparisonAffinity` を適用)。 */
function coerceHashJoinSide(
  val: SqlValue,
  myAff: Affinity | null,
  otherAff: Affinity | null,
): SqlValue {
  return applyComparisonAffinity(val, comparisonAffinity(myAff, otherAff));
}

/** 左右の結合鍵 (先頭 n 個) が SQLite の `=` と親和性・照合規則で一致するか判定する (HashJoin / IndexLookupJoin 共有)。 */
function joinKeysEqual(
  lKeys: readonly SqlValue[],
  rKeys: readonly SqlValue[],
  affinities: readonly { readonly left: Affinity | null; readonly right: Affinity | null }[],
  collations: readonly Collation[],
  n: number,
): boolean {
  for (let i = 0; i < n; i++) {
    const lv = lKeys[i] ?? null;
    const rv = rKeys[i] ?? null;
    if (lv === null || rv === null) return false;
    const aff = affinities[i]!;
    if (compareWithAffinity(lv, rv, aff.left, aff.right, collations[i]!) !== 0) return false;
  }
  return true;
}

/**
 * IndexLookupJoin の読取窓。1 往復で読む行数を 16 から 8 倍ずつ 1,024 まで広げる。
 * 往復の数は、読む行数に比例させず、はじめは対数で、その後も 1,024 行に 1 回に抑える (batchGet は窓の中を Region ごとに
 * 256 件ずつ、最大 MAX_REGION_CONCURRENCY 本で並べて送る)。小さく始めるのは、LIMIT で早く止まる文に読み過ぎをさせず、
 * 行の大きさを知らないまま大きな行を束ねないためである。
 */
const ILJ_WINDOW_START = 16;
const ILJ_WINDOW_GROWTH = 8;
const ILJ_WINDOW_MAX = MAX_REGION_CONCURRENCY * INDEX_LOOKUP_BATCH_SIZE;

/**
 * IndexLookupJoin が内側をこの回数だけ往復しても入力が続くとき、`plan.rightFallback` を有界メモリ内で
 * ハッシュ表化するプローブを試み、収まれば残余の外側行をメモリ内 HashJoin へ切り替えて内側の反復 RPC を止める。
 * 外側の行数ではなく往復で決めるのは、1 対多の結合では外側が小さくても内側の読取が続くためである。
 * 右表が予算を超える場合はプローブを即座に破棄し、そのままストリーミング ILJ を継続する (Audit 1 P2-2)。
 */
const ILJ_HASH_FALLBACK_INNER_TRIPS = 8;
const ILJ_HASH_FALLBACK_MAX_BUILD_BYTES = 8 * 1024 * 1024;

/** IndexLookupJoin: 外側 (左) を小バッチで読み、右側 PK/索引へ束ねて引き当て、右表全件をメモリに載せない。 */
class IndexLookupJoinOperator implements BatchOperator {
  private readonly leftOp: BatchOperator;
  private readonly ctx: EvalContext;
  private readonly maxBytes: number;
  private readonly rightFilterHasSub: boolean;
  private stream: AsyncGenerator<Batch> | null = null;
  /** 次の 1 往復で読む本体行の上限 (ILJ_WINDOW_*)。観測した行の大きさでさらに絞る。 */
  private window: number;
  /** 上の演算子が出力を必ず最後まで読むか (buildOperator の drained)。 */
  private readonly drained: boolean;
  /** これまでに読んだ本体行の、水和込みの平均の大きさ。 */
  private avgRowBytes = 0;
  private rowsSeen = 0;
  private innerTrips = 0;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "index_lookup_join" }>,
    private readonly rt: ExecRuntime,
    drained: boolean,
  ) {
    // 外側順を保つ結合の上には、早く止まる TopN がいる。ただし、外側がその上位 n 件そのものなら、全部読む。
    this.drained = plan.outerAllRead === true || (drained && plan.preserveOuterOrder !== true);
    this.window = this.initialWindow();
    this.leftOp = buildOperator(plan.left, rt, this.drained);
    this.ctx = buildEvalContext(rt);
    this.maxBytes = rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
    this.rightFilterHasSub =
      plan.rightResidualFilter !== undefined && exprContainsSubquery(plan.rightResidualFilter);
  }

  async open(): Promise<void> {
    if (this.stream) await this.stream.return(undefined);
    this.stream = null;
    this.window = this.initialWindow();
    this.avgRowBytes = this.rowsSeen = this.innerTrips = 0;
    await this.leftOp.open();
  }

  /** 最後まで読むと決まっている結合は、小さく始めても往復が増えるだけなので、はじめから最大の窓で読む。 */
  private initialWindow(): number {
    return this.drained ? ILJ_WINDOW_MAX : ILJ_WINDOW_START;
  }

  /**
   * 上へ渡す行の束の大きさ。早く止まりうる文では、直前に読んだ窓 (読むたびに広がるので、今の窓の 1 段前) の大きさで渡す。
   * 1,024 行たまるまで待つと、1 行で足りる EXISTS や LIMIT のために、当たった行を 1,024 行まで読み進めてしまう。
   */
  private flushRows(): number {
    return this.window >= ILJ_WINDOW_MAX ? DEFAULT_BATCH_SIZE : Math.max(1, Math.floor(this.window / ILJ_WINDOW_GROWTH));
  }

  /**
   * 次に束ねる本体行の数。大きさを知る前は窓の初期値 (最後まで読む結合なら、どの行も本体の最大の大きさでも演算子の上限に
   * 収まる数。32 MiB で 64 行)、知った後は 1 往復分が水和の予算に収まる数を超えない。
   */
  private dataWindow(budget: number): number {
    if (this.rowsSeen === 0) return this.drained ? Math.max(ILJ_WINDOW_START, Math.floor(this.maxBytes / TOAST_ROW_THRESHOLD_BYTES)) : ILJ_WINDOW_START;
    return Math.max(1, Math.min(this.window, Math.floor(budget / this.avgRowBytes)));
  }

  private async passesRightFilter(row: SqlValue[]): Promise<boolean> {
    const f = this.plan.rightResidualFilter;
    return !f || (this.rightFilterHasSub ? passes(f, row, this.ctx) : passesSync(f, row, this.ctx));
  }
  /** 右の行を取り出すときの条件。条件の読む列を先に取り出し、合った行だけ、ほかの大きい値を読む。 */
  private rightKeepCache?: { readonly keep: ReturnType<typeof keepOf> };
  private get rightKeep() {
    this.rightKeepCache ??= { keep: keepOf(this.plan.rightResidualFilter, this.plan.target.outputSlots.length, this.ctx) };
    return this.rightKeepCache.keep;
  }

  private async *fetchDataRowsInChunks(keys: AsyncIterable<Uint8Array> | readonly Uint8Array[]): AsyncGenerator<SqlValue[]> {
    const { table, outputSlots } = this.plan.target;
    const budget = toastHydrationBudget(this.maxBytes);
    const pending: Uint8Array[] = [];
    const flush = async function* (self: IndexLookupJoinOperator): AsyncGenerator<SqlValue[]> {
      if (pending.length === 0) return;
      const batchKeys = pending.splice(0, pending.length);
      const rawRows = await self.rt.txn.batchGet(batchKeys);
      self.innerTrips++;
      self.window = Math.min(ILJ_WINDOW_MAX, self.window * ILJ_WINDOW_GROWTH);
      const pairs: { readonly key: Uint8Array; readonly value: Uint8Array; readonly estBytes: number }[] = [];
      for (let i = 0; i < rawRows.length; i++) {
        const raw = rawRows[i];
        if (!raw) continue;
        const estBytes = estimateHydratedRowBytes(table, decodeRawRow(raw), raw.byteLength, outputSlots);
        self.avgRowBytes += (estBytes - self.avgRowBytes) / ++self.rowsSeen;
        pairs.push({ key: batchKeys[i]!, value: raw, estBytes });
      }
      // TOAST ポインタを持つ初回チャンクでも 1 回の水和束が budget 以下になるよう小分けに yield し、LIMIT 打切りを効かせる。
      let at = 0;
      while (at < pairs.length) {
        let end = at;
        let sum = 0;
        while (end < pairs.length) {
          const b = pairs[end]!.estBytes;
          if (end > at && sum + b > budget) break;
          sum += b;
          end++;
        }
        yield* await decodeMatchingTableRowsAsync(self.rt.txn, table, pairs.slice(at, end), outputSlots, { maxBatchBytes: budget, keep: self.rightKeep });
        at = end;
      }
    };
    const isSync = Array.isArray(keys);
    if (isSync) {
      let i = 0;
      while (i < keys.length) {
        const size = this.dataWindow(budget);
        for (let k = 0; k < size && i < keys.length; k++) pending.push(keys[i++]!);
        yield* flush(this);
      }
      return;
    }
    for await (const key of keys as AsyncIterable<Uint8Array>) {
      pending.push(key);
      if (pending.length >= this.dataWindow(budget)) {
        yield* flush(this);
      }
    }
    yield* flush(this);
  }

  private async *streamRightRows(
    pointKeys: readonly Uint8Array[],
    spans: readonly KeySpan[],
  ): AsyncGenerator<SqlValue[]> {
    const target: JoinLookupTarget = this.plan.target;
    const { table, index, isExactPoint, coveringMap, outputSlots, schema } = target;
    if (isExactPoint) {
      const deduped = dedupeSortedKeys(pointKeys);
      if (deduped.length === 0) return;
      if (!index) {
        yield* this.fetchDataRowsInChunks(deduped);
        return;
      }
      if (coveringMap) {
        for (let i = 0; i < deduped.length; i += ILJ_WINDOW_MAX) {
          const raw = await this.rt.txn.batchGet(deduped.slice(i, i + ILJ_WINDOW_MAX));
          this.innerTrips++;
          for (const entry of raw) {
            if (!entry) continue;
            const decoded = decodeIndexCoveringRow(entry, index, coveringMap);
            if (await this.passesRightFilter(decoded)) yield decoded;
          }
        }
        return;
      }
      yield* this.fetchDataRowsInChunks(streamIndexDataKeys(table, index, [], deduped, true, false, this.rt, undefined, ILJ_WINDOW_MAX));
      return;
    }

    const norm = normalizeSpans(spans);
    if (norm.length === 0) return;
    this.innerTrips++;

    if (!index || coveringMap) {
      // 取引が区間の行 (か項目) を書いていても、Region には書いた鍵を除かせて読ませ、書いた値を後から足す (ownWritesIn)。
      const own: OwnWrites = this.rt.optOptions?.disableOptimizations ? "worker" : ownWritesIn(this.rt.txn, norm);
      if (own !== "worker") {
        const rf = this.plan.rightResidualFilter;
        const pushFilter = rf !== undefined && canEvalOnRegion(rf);
        const coproPlan: V2CoprocessorPlan = index
          ? {
              kind: "v2_scan",
              outputTypes: schema.map(() => "mixed"),
              scanKind: "index_covering",
              table,
              index,
              exactHeaderMatched: true,
              outputSlots: [],
              indexOutputMap: coveringMap,
              ...(pushFilter ? { filter: rf } : {}),
              maxMemoryBytes: this.maxBytes,
              params: this.rt.params,
              nowMs: this.rt.nowMs,
            }
          : {
              kind: "v2_scan",
              outputTypes: schema.map(() => "mixed"),
              scanKind: "table",
              table,
              exactHeaderMatched: true,
              outputSlots,
              ...(pushFilter ? { filter: rf } : {}),
              maxMemoryBytes: this.maxBytes,
              params: this.rt.params,
              nowMs: this.rt.nowMs,
            };
        const planFor = own === null ? () => coproPlan : (region: KeySpan) => ({ ...coproPlan, excludeKeys: excludedIn(own.exclude, region) });
        for await (const batch of this.rt.txn.execCoprocessor(norm, planFor)) {
          for (const row of toRows(batch)) {
            if (pushFilter || (await this.passesRightFilter(row))) yield row;
          }
        }
        if (own === null || own.puts.length === 0) return;
        // 取引の書いた行。条件は、Region に任せたものも含めて、ここで当てる。
        const mine = index
          ? own.puts.map((entry) => decodeIndexCoveringRow(entry.value, index, coveringMap!))
          : null;
        if (mine) {
          for (const row of mine) if (await this.passesRightFilter(row)) yield row;
        } else {
          yield* await decodeMatchingTableRowsAsync(this.rt.txn, table, [...own.puts], outputSlots, { maxBatchBytes: toastHydrationBudget(this.maxBytes), keep: this.rightKeep });
        }
        return;
      }
      const scanBudget = toastHydrationBudget(this.maxBytes);
      for (const sp of norm) {
        const pendingEntries: KvEntry[] = [];
        let pendingBytes = 0;
        for await (const entry of this.rt.txn.scanKv(sp)) {
          if (index) {
            const decoded = decodeIndexCoveringRow(entry.value, index, coveringMap!);
            if (await this.passesRightFilter(decoded)) yield decoded;
          } else {
            pendingBytes += estimateHydratedRowBytes(table, decodeRawRow(entry.value), entry.value.byteLength, outputSlots);
            pendingEntries.push(entry);
            if (pendingEntries.length >= DEFAULT_BATCH_SIZE || pendingBytes >= scanBudget) {
              yield* await decodeMatchingTableRowsAsync(this.rt.txn, table, pendingEntries.splice(0), outputSlots, { maxBatchBytes: scanBudget, keep: this.rightKeep });
              pendingBytes = 0;
            }
          }
        }
        if (pendingEntries.length > 0) {
          yield* await decodeMatchingTableRowsAsync(this.rt.txn, table, pendingEntries, outputSlots, { maxBatchBytes: scanBudget, keep: this.rightKeep });
        }
      }
      return;
    }

    // 結合の鍵は索引の先頭からの列なので、宣言した主キーの索引なら、区間はどれも先頭の列の値が決まっている。
    yield* this.fetchDataRowsInChunks(
      streamIndexDataKeys(table, index, norm, undefined, true, false, this.rt, undefined, undefined, undefined, prefixFollow(table, index, target.keySources.length, this.rt)),
    );
  }

  private async *run(): AsyncGenerator<Batch> {
    const { leftKeys, rightKeys, keyCollations, keyAffinities, joinType, target, residualCondition } = this.plan;
    const preserveOuterOrder = this.plan.preserveOuterOrder === true;
    // 準結合は、一致した左の行 (SEMI) か、一致しなかった左の行 (ANTI) だけを 1 回ずつ出す。
    const semi = joinType === "SEMI" || joinType === "ANTI";
    const kLen = leftKeys.length;
    const rightWidth = target.schema.length;
    const nullRight: SqlValue[] = Array.from({ length: rightWidth }, () => null);
    const keySpecs = target.index ? target.index.keyColumns : target.table.pkColumns;
    const dirs = target.keySources.map((_, i) => keySpecs[i]!.dir);
    const colls = target.keySources.map((_, i) => keySpecs[i]!.collation);
    const flushBytes = Math.max(64 * 1024, Math.floor(toastHydrationBudget(this.maxBytes) / 2));
    const outerByteBudget = Math.max(64 * 1024, Math.floor(this.maxBytes / 4));

    let leftBuf: SqlValue[][] = [];
    let leftPos = 0;
    let leftDone = false;
    let targetOuterRows = this.initialWindow();
    let fallbackHash: Map<string, { readonly row: SqlValue[]; readonly rawKeys: SqlValue[] }[]> | null = null;
    let fallbackAborted = false;

    const tryBuildRightFallback = async (): Promise<
      Map<string, { readonly row: SqlValue[]; readonly rawKeys: SqlValue[] }[]> | null
    > => {
      const buildBudget = Math.max(
        64 * 1024,
        Math.min(Math.floor(this.maxBytes / 2), ILJ_HASH_FALLBACK_MAX_BUILD_BYTES),
      );
      const rightOp = buildOperator(this.plan.rightFallback, this.rt, true);
      const table = new Map<string, { readonly row: SqlValue[]; readonly rawKeys: SqlValue[] }[]>();
      let buildBytes = 0;
      await rightOp.open();
      try {
        for (;;) {
          const batch = await rightOp.next();
          if (!batch) break;
          for (const rRow of toRows(batch)) {
            const rawRKeys: SqlValue[] = new Array(kLen);
            const normRKeys: SqlValue[] = new Array(kLen);
            let hasNull = false;
            for (let k = 0; k < kLen; k++) {
              const v = evalExprSync(rightKeys[k]!, rRow, this.ctx);
              rawRKeys[k] = v;
              if (v === null || (v.tag === "real" && Number.isNaN(v.value))) {
                hasNull = true;
                break;
              }
              const aff = keyAffinities[k]!;
              const norm = coerceHashJoinSide(v, aff.right, aff.left);
              if (norm === null || (norm.tag === "real" && Number.isNaN(norm.value))) {
                hasNull = true;
                break;
              }
              normRKeys[k] = norm;
            }
            if (hasNull) continue;
            buildBytes += estimateRowBytes(rRow) + 64;
            if (buildBytes > buildBudget) return null;
            const hKey = tupleHashKey(normRKeys, keyCollations);
            let bucket = table.get(hKey);
            if (!bucket) {
              bucket = [];
              table.set(hKey, bucket);
            }
            bucket.push({ row: rRow, rawKeys: rawRKeys });
          }
        }
        return table;
      } catch (e) {
        if (e instanceof ResourceLimitError) return null;
        throw e;
      } finally {
        await rightOp.close();
      }
    };

    const pullOuterBatch = async (): Promise<SqlValue[][]> => {
      const batch: SqlValue[][] = [];
      let bytes = 0;
      while (batch.length < targetOuterRows) {
        while (leftPos >= leftBuf.length) {
          // 外側順保持モード (presorted TopN 配下) では下流の小チャンク以上を先読みしない。
          if (leftDone || (preserveOuterOrder && batch.length > 0)) return batch;
          const next = await this.leftOp.next();
          if (!next) {
            leftDone = true;
            return batch;
          }
          if (next.rowCount === 0) continue;
          leftBuf = toRows(next);
          leftPos = 0;
        }
        const row = leftBuf[leftPos]!;
        const rb = estimateRowBytes(row);
        if (batch.length > 0 && bytes + rb > outerByteBudget) break;
        leftPos++;
        batch.push(row);
        bytes += rb;
      }
      targetOuterRows = Math.min(ILJ_WINDOW_MAX, targetOuterRows * ILJ_WINDOW_GROWTH);
      return batch;
    };

    const outBuf: SqlValue[][] = [];
    let outBytes = 0;
    const emit = (row: SqlValue[]) => {
      outBuf.push(row);
      outBytes += estimateRowBytes(row);
    };

    for (;;) {
      const outerRows = await pullOuterBatch();
      if (outerRows.length === 0) break;

      if (!fallbackHash && !fallbackAborted && this.innerTrips >= ILJ_HASH_FALLBACK_INNER_TRIPS) {
        const built = await tryBuildRightFallback();
        if (built) fallbackHash = built;
        else fallbackAborted = true;
      }

      if (fallbackHash) {
        for (let i = 0; i < outerRows.length; i++) {
          const lRow = outerRows[i]!;
          const rawLKeys: SqlValue[] = new Array(kLen);
          const normLKeys: SqlValue[] = new Array(kLen);
          let hasNull = false;
          for (let k = 0; k < kLen; k++) {
            const v = evalExprSync(leftKeys[k]!, lRow, this.ctx);
            rawLKeys[k] = v;
            if (v === null || (v.tag === "real" && Number.isNaN(v.value))) {
              hasNull = true;
              break;
            }
            const aff = keyAffinities[k]!;
            const norm = coerceHashJoinSide(v, aff.left, aff.right);
            if (norm === null || (norm.tag === "real" && Number.isNaN(norm.value))) {
              hasNull = true;
              break;
            }
            normLKeys[k] = norm;
          }
          let rowMatched = false;
          if (!hasNull) {
            const rBucket = fallbackHash.get(tupleHashKey(normLKeys, keyCollations));
            if (rBucket) {
              for (const rEntry of rBucket) {
                if (!joinKeysEqual(rawLKeys, rEntry.rawKeys, keyAffinities, keyCollations, kLen)) continue;
                const combined = [...lRow, ...rEntry.row];
                if (residualCondition && !(await passes(residualCondition, combined, this.ctx))) continue;
                rowMatched = true;
                if (semi) break;
                emit(combined);
                if (!preserveOuterOrder && (outBuf.length >= this.flushRows() || outBytes >= flushBytes)) {
                  yield fromRows(outBuf.splice(0, outBuf.length));
                  outBytes = 0;
                }
              }
            }
          }
          if (semi ? rowMatched === (joinType === "SEMI") : !rowMatched && joinType === "LEFT") {
            emit(semi ? lRow : [...lRow, ...nullRight]);
            if (!preserveOuterOrder && (outBuf.length >= this.flushRows() || outBytes >= flushBytes)) {
              yield fromRows(outBuf.splice(0, outBuf.length));
              outBytes = 0;
            }
          }
        }
        if (preserveOuterOrder && outBuf.length > 0) {
          yield fromRows(outBuf.splice(0, outBuf.length));
          outBytes = 0;
        }
        continue;
      }

      // 現在の外側小バッチだけをハッシュ表化し、重複する探索キーをまとめて 1 回だけ引く。
      const outerBuckets = new Map<string, { idx: number; row: SqlValue[]; rawKeys: SqlValue[] }[]>();
      const matched = joinType === "LEFT" || semi ? new Uint8Array(outerRows.length) : null;
      /** 準結合で、まだ一致を見つけていない左の行の数。0 になれば右の残りは読まない。 */
      let undecided = 0;
      const pointKeys: Uint8Array[] = [];
      const spans: KeySpan[] = [];

      for (let i = 0; i < outerRows.length; i++) {
        const lRow = outerRows[i]!;
        const rawLKeys: SqlValue[] = new Array(kLen);
        const normLKeys: SqlValue[] = new Array(kLen);
        let hasNull = false;
        for (let k = 0; k < kLen; k++) {
          const v = evalExprSync(leftKeys[k]!, lRow, this.ctx);
          rawLKeys[k] = v;
          if (v === null || (v.tag === "real" && Number.isNaN(v.value))) {
            hasNull = true;
            break;
          }
          const aff = keyAffinities[k]!;
          const norm = coerceHashJoinSide(v, aff.left, aff.right);
          if (norm === null || (norm.tag === "real" && Number.isNaN(norm.value))) {
            hasNull = true;
            break;
          }
          normLKeys[k] = norm;
        }
        if (hasNull) continue;

        const hKey = tupleHashKey(normLKeys, keyCollations);
        let bucket = outerBuckets.get(hKey);
        if (!bucket) {
          bucket = [];
          outerBuckets.set(hKey, bucket);
        }
        bucket.push({ idx: i, row: lRow, rawKeys: rawLKeys });
        undecided++;

        const probeVals: SqlValue[] = target.keySources.map((src) =>
          src.kind === "const" ? src.value : normLKeys[src.joinKeyIdx]!,
        );
        if (target.isExactPoint) {
          if (!target.index) {
            pointKeys.push(
              encodeDataRowKey(target.table.tableId, slotOf(target.table, probeVals[0]!, colls[0]!), probeVals, dirs, colls),
            );
          } else {
            pointKeys.push(encodeUniquePointKey(target.table, target.index, probeVals));
          }
        } else {
          const hdr = !target.index
            ? encodeDataSlotPrefix(target.table.tableId, slotOf(target.table, probeVals[0]!, colls[0]!), 0)
            : indexKeyHeader(target.table, target.index, probeVals[0]!);
          const prefix = concatBytes([hdr, encodeKeyTuple(probeVals, dirs, colls)]);
          const endKey = prefixEnd(prefix);
          if (endKey) spans.push({ startKey: prefix, endKey });
        }
      }

      const orderedOut: (SqlValue[][] | null)[] | null = preserveOuterOrder && !semi
        ? new Array<SqlValue[][] | null>(outerRows.length).fill(null)
        : null;

      if (outerBuckets.size > 0) {
        for await (const rRow of this.streamRightRows(pointKeys, spans)) {
          const rawRKeys: SqlValue[] = new Array(kLen);
          const normRKeys: SqlValue[] = new Array(kLen);
          let hasNull = false;
          for (let k = 0; k < kLen; k++) {
            const v = evalExprSync(rightKeys[k]!, rRow, this.ctx);
            rawRKeys[k] = v;
            if (v === null || (v.tag === "real" && Number.isNaN(v.value))) {
              hasNull = true;
              break;
            }
            const aff = keyAffinities[k]!;
            normRKeys[k] = coerceHashJoinSide(v, aff.right, aff.left);
          }
          if (hasNull) continue;
          const bucket = outerBuckets.get(tupleHashKey(normRKeys, keyCollations));
          if (!bucket) continue;
          for (const outer of bucket) {
            if (semi && matched![outer.idx] === 1) continue;
            if (!joinKeysEqual(outer.rawKeys, rawRKeys, keyAffinities, keyCollations, kLen)) continue;
            const combined = [...outer.row, ...rRow];
            if (residualCondition && !(await passes(residualCondition, combined, this.ctx))) continue;
            if (matched) matched[outer.idx] = 1;
            if (semi) {
              undecided--;
              continue;
            }
            if (orderedOut) {
              let slot = orderedOut[outer.idx];
              if (!slot) {
                slot = [];
                orderedOut[outer.idx] = slot;
              }
              slot.push(combined);
            } else {
              emit(combined);
              if (outBuf.length >= this.flushRows() || outBytes >= flushBytes) {
                yield fromRows(outBuf.splice(0, outBuf.length));
                outBytes = 0;
              }
            }
          }
          if (semi && undecided === 0) break;
        }
      }

      if (orderedOut) {
        for (let i = 0; i < outerRows.length; i++) {
          const hits = orderedOut[i];
          if (hits && hits.length > 0) {
            for (const row of hits) emit(row);
          } else if (joinType === "LEFT") {
            emit([...outerRows[i]!, ...nullRight]);
          }
        }
        // 外側順保持時は小バッチ単位で即 yield し、上位 TopN が次チャンクを引く前に打ち切れるようにする。
        if (outBuf.length > 0) {
          yield fromRows(outBuf.splice(0, outBuf.length));
          outBytes = 0;
        }
      } else if (matched) {
        const wanted = joinType === "SEMI" ? 1 : 0;
        for (let i = 0; i < outerRows.length; i++) {
          if (matched[i] === wanted) {
            emit(semi ? outerRows[i]! : [...outerRows[i]!, ...nullRight]);
            if (outBuf.length >= this.flushRows() || outBytes >= flushBytes) {
              yield fromRows(outBuf.splice(0, outBuf.length));
              outBytes = 0;
            }
          }
        }
        if (preserveOuterOrder && outBuf.length > 0) {
          yield fromRows(outBuf.splice(0, outBuf.length));
          outBytes = 0;
        }
      }
    }

    if (outBuf.length > 0) {
      yield fromRows(outBuf.splice(0, outBuf.length));
    }
  }

  async next(): Promise<Batch | null> {
    if (!this.stream) this.stream = this.run();
    const step = await this.stream.next();
    return step.done ? null : step.value;
  }

  async close(): Promise<void> {
    if (this.stream) await this.stream.return(undefined);
    this.stream = null;
    await this.leftOp.close();
  }
}

/** 右 (build) 側の 1 行。`inNull` は ANTI_NULL_AWARE で IN 値が NULL の行。 */
interface HashBuildEntry {
  readonly row: SqlValue[] | null;
  readonly keys: SqlValue[];
  readonly inNull: boolean;
}

/** 右の行から作ったハッシュ表。 */
class HashBuild {
  readonly hashTable = new Map<string, HashBuildEntry[]>();
  /** ANTI_NULL_AWARE: 相関の鍵だけで引く表 (IN 値が NULL の行も含む)。 */
  readonly corrTable = new Map<string, HashBuildEntry[]>();
  /** FULL: 鍵が NULL で表に入らない行も含む、右の全部の行。 */
  readonly all: HashBuildEntry[] = [];
}

class HashJoinOperator implements BatchOperator {
  private build = new HashBuild();
  private built = false;
  /** 再帰の腕の中で使い回す表の置き場所 (`buildOnce`)。 */
  private readonly shared: Map<PhysicalPlan, unknown> | undefined;
  private outBuf: SqlValue[][] = [];
  private outCursor = 0;
  private leftOp: BatchOperator;
  private rightOp: BatchOperator;
  private readonly ctx: EvalContext;
  private readonly maxBytes: number;
  private readonly semi: boolean;
  /** FULL: 左のどれかの行と一致した右の行。左を読み切ったら、残りを左を NULL にして出す。 */
  private readonly matchedRight = new Set<HashBuildEntry>();
  private rightEmitted = false;
  /** lazyBuild で先に読んだ左の 1 バッチ。 */
  private pendingLeft: Batch | null = null;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "hash_join" }>,
    private readonly rt: ExecRuntime,
    drained: boolean,
  ) {
    this.shared = plan.buildOnce ? rt.stepCache : undefined;
    this.leftOp = buildOperator(plan.left, rt, drained);
    this.rightOp = this.shared?.has(plan) ? new EmptyOperator() : buildOperator(plan.right, rt, true);
    this.ctx = buildEvalContext(rt);
    this.maxBytes = rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
    this.semi = plan.joinType === "SEMI" || plan.joinType === "ANTI" || plan.joinType === "ANTI_NULL_AWARE";
  }

  async open(): Promise<void> {
    const kept = this.shared?.get(this.plan) as HashBuild | undefined;
    this.build = kept ?? new HashBuild();
    this.built = kept !== undefined;
    this.outBuf = [];
    this.outCursor = 0;
    this.matchedRight.clear();
    this.rightEmitted = false;
    this.pendingLeft = null;
    await this.leftOp.open();
    await this.rightOp.open();
  }

  private async buildRight(): Promise<void> {
    if (this.built) return;
    this.built = true;
    // 結合に直した副問い合わせは、右を作る時が、初めて評価する時である。
    if (this.plan.lazyBuild) await buildEager(this.plan.right, this.rt);
    const kLen = this.plan.rightKeys.length;
    const nullAware = this.plan.joinType === "ANTI_NULL_AWARE";
    const corrLen = nullAware ? kLen - 1 : kLen;
    // 準結合で残差条件が無ければ右の行そのものは要らない (鍵だけ持つ)。
    const keepRows = !this.semi || this.plan.residualCondition !== undefined;
    let approxBytes = 0;
    const charge = (n: number) => {
      approxBytes += n;
      if (approxBytes > this.maxBytes) {
        throw new ResourceLimitError(
          `hash join build memory limit exceeded (${approxBytes} > ${this.maxBytes} bytes)`,
        );
      }
    };
    for (;;) {
      const batch = await this.rightOp.next();
      if (!batch) break;
      if (keepRows) charge(estimateBytes(batch));
      const rows = toRows(batch);
      for (const rRow of rows) {
        const rawKeys: SqlValue[] = new Array(kLen);
        const normKeys: SqlValue[] = new Array(kLen);
        let corrNull = false;
        let inNull = false;
        for (let i = 0; i < kLen; i++) {
          const v = evalExprSync(this.plan.rightKeys[i]!, rRow, this.ctx);
          if (v === null) {
            if (nullAware && i === kLen - 1) {
              inNull = true;
              rawKeys[i] = null;
              normKeys[i] = null;
              continue;
            }
            corrNull = true;
            break;
          }
          rawKeys[i] = v;
          const aff = this.plan.keyAffinities[i]!;
          normKeys[i] = coerceHashJoinSide(v, aff.right, aff.left);
        }
        // 鍵が NULL の行はどの左の行とも一致しない (`=` が NULL)。
        if (corrNull) {
          if (this.plan.joinType === "FULL") this.build.all.push({ row: rRow, keys: [], inNull: false });
          continue;
        }
        const entry: HashBuildEntry = { row: keepRows ? rRow : null, keys: rawKeys, inNull };
        if (this.plan.joinType === "FULL") this.build.all.push(entry);
        if (!keepRows) charge(estimateRowBytes(rawKeys));
        if (nullAware) {
          const cKey = tupleHashKey(normKeys.slice(0, corrLen), this.plan.keyCollations.slice(0, corrLen));
          let cb = this.build.corrTable.get(cKey);
          if (!cb) {
            cb = [];
            this.build.corrTable.set(cKey, cb);
            charge(64 + cKey.length * 2);
          }
          cb.push(entry);
          if (inNull) continue;
        }
        const hKey = tupleHashKey(normKeys, this.plan.keyCollations);
        let bucket = this.build.hashTable.get(hKey);
        if (!bucket) {
          bucket = [];
          this.build.hashTable.set(hKey, bucket);
          charge(64 + hKey.length * 2);
        }
        bucket.push(entry);
      }
    }
    this.shared?.set(this.plan, this.build);
  }

  /** 右の候補が左の鍵 (先頭 n 個) と SQLite の `=` で一致するか。 */
  private keysEqual(lKeys: readonly SqlValue[], cand: HashBuildEntry, n: number): boolean {
    return joinKeysEqual(lKeys, cand.keys, this.plan.keyAffinities, this.plan.keyCollations, n);
  }

  private async nextLeftBatch(): Promise<Batch | null> {
    if (this.pendingLeft) {
      const b = this.pendingLeft;
      this.pendingLeft = null;
      return b;
    }
    return this.leftOp.next();
  }

  async next(): Promise<Batch | null> {
    if (!this.built && this.plan.lazyBuild) {
      // 左が空なら右を評価しない (入れ子の相関評価と同じく、内側の走査・誤り・資源上限を起こさない)。
      let first: Batch | null;
      do {
        first = await this.leftOp.next();
      } while (first && first.rowCount === 0);
      if (!first) return null;
      this.pendingLeft = first;
    }
    await this.buildRight();
    const kLen = this.plan.leftKeys.length;
    const rightWidth = this.plan.right.schema.length;
    const nullRight: SqlValue[] = Array.from({ length: rightWidth }, () => null);
    const joinType = this.plan.joinType;
    const nullAware = joinType === "ANTI_NULL_AWARE";

    while (this.outBuf.length - this.outCursor < DEFAULT_BATCH_SIZE) {
      const batch = await this.nextLeftBatch();
      if (!batch) break;
      const leftRows = toRows(batch);
      for (const lRow of leftRows) {
        const rawLKeys: SqlValue[] = new Array(kLen);
        const normLKeys: SqlValue[] = new Array(kLen);
        let hasNull = false;
        for (let i = 0; i < kLen; i++) {
          const v = evalExprSync(this.plan.leftKeys[i]!, lRow, this.ctx);
          rawLKeys[i] = v;
          if (v === null) {
            hasNull = true;
            normLKeys[i] = null;
            continue;
          }
          const aff = this.plan.keyAffinities[i]!;
          normLKeys[i] = coerceHashJoinSide(v, aff.left, aff.right);
        }

        if (nullAware) {
          if (this.passesNotIn(rawLKeys, normLKeys, kLen)) this.outBuf.push(lRow);
          continue;
        }

        let matchedAny = false;
        if (!hasNull) {
          const hKey = tupleHashKey(normLKeys, this.plan.keyCollations);
          const bucket = this.build.hashTable.get(hKey);
          if (bucket) {
            for (const cand of bucket) {
              if (!this.keysEqual(rawLKeys, cand, kLen)) continue;
              const combined = cand.row ? [...lRow, ...cand.row] : lRow;
              if (this.plan.residualCondition && !(await passes(this.plan.residualCondition, combined, this.ctx))) continue;
              matchedAny = true;
              if (joinType === "FULL") this.matchedRight.add(cand);
              if (this.semi) break;
              this.outBuf.push(combined);
            }
          }
        }
        if (joinType === "SEMI") {
          if (matchedAny) this.outBuf.push(lRow);
        } else if (joinType === "ANTI") {
          if (!matchedAny) this.outBuf.push(lRow);
        } else if (!matchedAny && (joinType === "LEFT" || joinType === "FULL")) {
          this.outBuf.push([...lRow, ...nullRight]);
        }
      }
    }
    if (joinType === "FULL" && !this.rightEmitted && this.outBuf.length - this.outCursor < DEFAULT_BATCH_SIZE) {
      this.rightEmitted = true;
      const nullLeft: SqlValue[] = Array.from({ length: this.plan.left.schema.length }, () => null);
      for (const e of this.build.all) if (!this.matchedRight.has(e)) this.outBuf.push([...nullLeft, ...e.row!]);
    }

    const avail = this.outBuf.length - this.outCursor;
    if (avail <= 0) return null;
    const take = Math.min(avail, DEFAULT_BATCH_SIZE);
    const chunk = this.outBuf.slice(this.outCursor, this.outCursor + take);
    this.outCursor += take;
    if (this.outCursor >= this.outBuf.length) {
      this.outBuf = [];
      this.outCursor = 0;
    }
    return fromRows(chunk);
  }

  /**
   * `lhs NOT IN (SELECT v ... WHERE corr)` が真か (WHERE で行を残すか)。最後の鍵が IN の値。
   * S = 相関の鍵で一致する右の行。S が空なら真。lhs が NULL・S に一致する値がある・S に NULL がある、なら偽か NULL。
   */
  private passesNotIn(rawLKeys: readonly SqlValue[], normLKeys: readonly SqlValue[], kLen: number): boolean {
    const corrLen = kLen - 1;
    for (let i = 0; i < corrLen; i++) if (rawLKeys[i] === null) return true;
    const cKey = tupleHashKey(normLKeys.slice(0, corrLen), this.plan.keyCollations.slice(0, corrLen));
    const group = (this.build.corrTable.get(cKey) ?? []).filter((c) => this.keysEqual(rawLKeys, c, corrLen));
    if (group.length === 0) return true;
    if (rawLKeys[kLen - 1] === null) return false;
    const bucket = this.build.hashTable.get(tupleHashKey(normLKeys, this.plan.keyCollations)) ?? [];
    if (bucket.some((c) => this.keysEqual(rawLKeys, c, kLen))) return false;
    return !group.some((c) => c.inNull);
  }

  async close(): Promise<void> {
    await this.leftOp.close();
    await this.rightOp.close();
    this.build = new HashBuild();
  }
}

class NestedLoopJoinOperator implements BatchOperator {
  private rightRows: SqlValue[][] = [];
  private rightLoaded = false;
  /** FULL: 左のどれかの行と一致した右の行。左を読み切ったら、残りを左を NULL にして出す。 */
  private readonly matchedRight = new Set<SqlValue[]>();
  private rightEmitted = false;
  private leftOp: BatchOperator;
  private rightOp: BatchOperator;
  private outBuf: SqlValue[][] = [];
  private outCursor = 0;
  private readonly ctx: EvalContext;
  private readonly maxBytes: number;
  /** 再帰の腕の中で使い回す右の行の置き場所 (`buildOnce`)。 */
  private readonly shared: Map<PhysicalPlan, unknown> | undefined;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "nested_loop_join" }>,
    rt: ExecRuntime,
    drained: boolean,
  ) {
    this.shared = plan.buildOnce ? rt.stepCache : undefined;
    this.leftOp = buildOperator(plan.left, rt, drained);
    this.rightOp = this.shared?.has(plan) ? new EmptyOperator() : buildOperator(plan.right, rt, true);
    this.ctx = buildEvalContext(rt);
    this.maxBytes = rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
  }

  async open(): Promise<void> {
    const kept = this.shared?.get(this.plan) as SqlValue[][] | undefined;
    this.rightRows = kept ?? [];
    this.rightLoaded = kept !== undefined;
    this.matchedRight.clear();
    this.rightEmitted = false;
    this.outBuf = [];
    this.outCursor = 0;
    await this.leftOp.open();
    await this.rightOp.open();
  }

  private async loadRight(): Promise<void> {
    if (this.rightLoaded) return;
    this.rightLoaded = true;
    let approxBytes = 0;
    for (;;) {
      const rb = await this.rightOp.next();
      if (!rb) break;
      approxBytes += estimateBytes(rb);
      if (approxBytes > this.maxBytes) {
        throw new ResourceLimitError(
          `nested loop join memory limit exceeded (${approxBytes} > ${this.maxBytes} bytes)`,
        );
      }
      for (const r of toRows(rb)) this.rightRows.push(r);
    }
    this.shared?.set(this.plan, this.rightRows);
  }

  async next(): Promise<Batch | null> {
    const rightWidth = this.plan.right.schema.length;
    const nullRight: SqlValue[] = Array.from({ length: rightWidth }, () => null);

    while (this.outBuf.length - this.outCursor < DEFAULT_BATCH_SIZE) {
      const lb = await this.leftOp.next();
      if (!lb) break;
      if (lb.rowCount === 0) continue;
      // 左に行がなければ右は読まない。右の式の誤りも、SQLite と同じく出ない (HashJoin の lazyBuild と同じ)。
      await this.loadRight();
      const leftRows = toRows(lb);
      for (const lRow of leftRows) {
        let matchedAny = false;
        for (const rRow of this.rightRows) {
          const combined = [...lRow, ...rRow];
          if (this.plan.condition && !(await passes(this.plan.condition, combined, this.ctx))) continue;
          matchedAny = true;
          if (this.plan.joinType === "FULL") this.matchedRight.add(rRow);
          this.outBuf.push(combined);
        }
        if (!matchedAny && (this.plan.joinType === "LEFT" || this.plan.joinType === "FULL")) {
          this.outBuf.push([...lRow, ...nullRight]);
        }
      }
    }
    if (this.plan.joinType === "FULL" && !this.rightEmitted && this.outBuf.length - this.outCursor < DEFAULT_BATCH_SIZE) {
      this.rightEmitted = true;
      await this.loadRight(); // 左に行がなくても、右の行は全て出る。
      const nullLeft: SqlValue[] = Array.from({ length: this.plan.left.schema.length }, () => null);
      for (const r of this.rightRows) if (!this.matchedRight.has(r)) this.outBuf.push([...nullLeft, ...r]);
    }

    const avail = this.outBuf.length - this.outCursor;
    if (avail <= 0) return null;
    const take = Math.min(avail, DEFAULT_BATCH_SIZE);
    const chunk = this.outBuf.slice(this.outCursor, this.outCursor + take);
    this.outCursor += take;
    if (this.outCursor >= this.outBuf.length) {
      this.outBuf = [];
      this.outCursor = 0;
    }
    return fromRows(chunk);
  }

  async close(): Promise<void> {
    await this.leftOp.close();
    await this.rightOp.close();
    this.rightRows = [];
  }
}

/**
 * 表値関数 (json_each / json_tree)。入力の 1 行ごとに引数を評価し、関数の行をつなぐ。関数の行は 1 つずつ作るので、
 * 上の LIMIT が満ちれば残りは作らない。
 */
class TableFuncOperator implements BatchOperator {
  private readonly ctx: EvalContext;
  private readonly needed: ReadonlySet<number>;
  private input: SqlValue[][] = [];
  private cursor = 0;
  private current: { readonly left: SqlValue[]; readonly rows: Iterator<SqlValue[]>; matched: boolean } | null = null;

  constructor(
    private readonly child: BatchOperator,
    private readonly plan: Extract<PhysicalPlan, { kind: "table_func" }>,
    rt: ExecRuntime,
  ) {
    this.ctx = buildEvalContext(rt);
    this.needed = new Set(plan.columns);
  }

  async open(): Promise<void> {
    this.input = [];
    this.cursor = 0;
    this.current = null;
    await this.child.open();
  }

  /** 次の入力の行へ進む。入力が尽きたら false。 */
  private async advance(): Promise<boolean> {
    while (this.cursor >= this.input.length) {
      const batch = await this.child.next();
      if (!batch) return false;
      this.input = toRows(batch);
      this.cursor = 0;
    }
    const left = this.input[this.cursor++]!;
    const args: SqlValue[] = [];
    for (const a of this.plan.args) args.push(await evalExprAsync(a, left, this.ctx));
    this.current = { left, rows: jsonTableRows(this.plan.func, args[0] ?? null, args[1], this.needed), matched: false };
    return true;
  }

  async next(): Promise<Batch | null> {
    const out: SqlValue[][] = [];
    while (out.length < DEFAULT_BATCH_SIZE) {
      if (!this.current && !(await this.advance())) break;
      const cur = this.current!;
      const r = cur.rows.next();
      if (r.done) {
        if (!cur.matched && this.plan.joinType === "LEFT") out.push([...cur.left, ...this.plan.columns.map(() => null)]);
        this.current = null;
        continue;
      }
      const row = [...cur.left, ...this.plan.columns.map((c) => r.value[c]!)];
      if (this.plan.condition && !(await passes(this.plan.condition, row, this.ctx))) continue;
      cur.matched = true;
      out.push(row);
    }
    return out.length === 0 ? null : fromRows(out);
  }

  async close(): Promise<void> {
    this.input = [];
    this.current = null;
    await this.child.close();
  }
}

class HashAggOperator implements BatchOperator {
  private childOp: BatchOperator | null = null;
  private effectiveMode: "full" | "final" = "full";
  private emitted = false;
  private readonly ctx: EvalContext;
  private readonly maxBytes: number;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "hash_agg" }>,
    private readonly rt: ExecRuntime,
  ) {
    this.ctx = buildEvalContext(rt);
    this.maxBytes = rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
  }

  async open(): Promise<void> {
    this.emitted = false;
    // 2 段階集約 (mode === "final") でも、Coprocessor をバイパスする場合 (RYOW / 点読取) は
    // fallbackPlan から生行を受け取って full 集約へ切替える。
    if (
      this.plan.mode === "final" &&
      this.plan.input.kind === "coprocessor_scan" &&
      shouldBypassCoprocessor(this.plan.input, this.rt.txn)
    ) {
      this.effectiveMode = "full";
      this.childOp = buildOperator(this.plan.input.fallbackPlan, this.rt, true);
    } else {
      this.effectiveMode = this.plan.mode;
      this.childOp = buildOperator(this.plan.input, this.rt, true);
    }
    await this.childOp.open();
  }

  async next(): Promise<Batch | null> {
    if (this.emitted || !this.childOp) return null;
    this.emitted = true;

    const makeState = () =>
      new SyncHashAggState(
        this.plan.groupBy,
        this.plan.groupCollations,
        this.plan.aggregates,
        this.plan.bareExprs,
        this.plan.hasGroupBy,
        this.maxBytes,
      );

    let state = makeState();
    const canFallback =
      this.effectiveMode === "final" &&
      this.plan.input.kind === "coprocessor_scan" &&
      this.plan.input.coprocessorPlan.partialAgg !== undefined &&
      this.plan.input.fallbackPlan.kind !== "empty";

    const ok = await this.drainInto(state, canFallback);
    if (!ok) {
      // Region 単体の部分集約出力が 1 RPC 上限 (16 MiB) を超えた。
      // 規則 4 (配置非依存) のため、1 MiB ページ分割走査 (fallbackPlan) へ切り替えて
      // Worker 側の配置非依存メモリ上限 (32 MiB) で全集約を行う。
      await this.childOp.close();
      this.effectiveMode = "full";
      this.childOp = buildOperator(
        (this.plan.input as Extract<PhysicalPlan, { kind: "coprocessor_scan" }>).fallbackPlan,
        this.rt,
        true,
      );
      await this.childOp.open();
      state = makeState();
      await this.drainInto(state, false);
    }

    const finalBatch = state.emitFinalBatch();
    return finalBatch.rowCount === 0 ? null : finalBatch;
  }

  /** childOp を最後まで読み state へ流し込む。押し下げ超過で切替可能なら false を返す。 */
  private async drainInto(state: SyncHashAggState, allowFallback: boolean): Promise<boolean> {
    const hasSub =
      this.effectiveMode === "full" &&
      (this.plan.groupBy.some(exprContainsSubquery) ||
        this.plan.bareExprs.some(exprContainsSubquery) ||
        this.plan.aggregates.some((a) => aggCallExprs(a).some(exprContainsSubquery)));

    for (;;) {
      let batch: Batch | null;
      try {
        batch = await this.childOp!.next();
      } catch (e) {
        if (allowFallback && e instanceof ResourceLimitError) return false;
        throw e;
      }
      if (!batch) return true;
      if (batch.rowCount === 0) continue;
      if (this.effectiveMode === "final") {
        state.mergePartialBatch(batch);
      } else if (!hasSub) {
        state.feedBatch(batch, this.ctx);
      } else {
        const rows = toRows(batch);
        for (const row of rows) {
          await this.feedRowAsync(state, row);
        }
      }
    }
  }

  private async feedRowAsync(state: SyncHashAggState, row: SqlValue[]): Promise<void> {
    const gVals: SqlValue[] = new Array(this.plan.groupBy.length);
    for (let i = 0; i < this.plan.groupBy.length; i++) {
      gVals[i] = await evalExprAsync(this.plan.groupBy[i]!, row, this.ctx);
    }
    const bareVals: SqlValue[] = new Array(this.plan.bareExprs.length);
    for (let i = 0; i < this.plan.bareExprs.length; i++) {
      bareVals[i] = await evalExprAsync(this.plan.bareExprs[i]!, row, this.ctx);
    }
    const evaledArgs: SqlValue[][] = [];
    const filterPassed: boolean[] = [];
    for (const agg of this.plan.aggregates) {
      filterPassed.push(!agg.filter || (await passes(agg.filter, row, this.ctx)));
      if (agg.isStar) {
        evaledArgs.push([]);
      } else {
        const vals: SqlValue[] = [];
        if (filterPassed[filterPassed.length - 1]) {
          for (const e of aggInputExprs(agg)) vals.push(await evalExprAsync(e, row, this.ctx));
        }
        evaledArgs.push(vals);
      }
    }
    state.feedResolvedRow(gVals, bareVals, evaledArgs, filterPassed);
  }

  async close(): Promise<void> {
    if (this.childOp) await this.childOp.close();
    this.childOp = null;
  }
}

class SortOperator implements BatchOperator {
  private sortedRows: SqlValue[][] = [];
  private cursor = 0;
  private loaded = false;
  private readonly ctx: EvalContext;
  private readonly hasSub: boolean;
  private readonly maxBytes: number;

  constructor(
    private readonly child: BatchOperator,
    private readonly orderBy: readonly OrderByItem[],
    rt: ExecRuntime,
  ) {
    this.ctx = buildEvalContext(rt);
    this.hasSub = orderBy.some((o) => exprContainsSubquery(o.expr));
    this.maxBytes = rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
  }

  async open(): Promise<void> {
    this.sortedRows = [];
    this.cursor = 0;
    this.loaded = false;
    await this.child.open();
  }

  async next(): Promise<Batch | null> {
    if (!this.loaded) {
      this.loaded = true;
      const entries: { row: SqlValue[]; keys: SqlValue[]; seq: number }[] = [];
      let seq = 0;
      let approxBytes = 0;
      for (;;) {
        const batch = await this.child.next();
        if (!batch) break;
        approxBytes += estimateBytes(batch);
        if (approxBytes > this.maxBytes) {
          throw new ResourceLimitError(
            `sort memory limit exceeded (${approxBytes} > ${this.maxBytes} bytes)`,
          );
        }
        const rows = toRows(batch);
        for (const row of rows) {
          const keys: SqlValue[] = new Array(this.orderBy.length);
          for (let k = 0; k < this.orderBy.length; k++) {
            keys[k] = this.hasSub
              ? await evalExprAsync(this.orderBy[k]!.expr, row, this.ctx)
              : evalExprSync(this.orderBy[k]!.expr, row, this.ctx);
          }
          approxBytes += estimateRowBytes(keys);
          entries.push({ row, keys, seq: seq++ });
        }
        if (approxBytes > this.maxBytes) {
          throw new ResourceLimitError(
            `sort memory limit exceeded (${approxBytes} > ${this.maxBytes} bytes)`,
          );
        }
      }
      entries.sort((a, b) => {
        const cmp = compareOrderByKeys(a.keys, b.keys, this.orderBy);
        return cmp !== 0 ? cmp : a.seq - b.seq;
      });
      this.sortedRows = entries.map((e) => e.row);
    }

    if (this.cursor >= this.sortedRows.length) return null;
    const chunk = this.sortedRows.slice(this.cursor, this.cursor + DEFAULT_BATCH_SIZE);
    this.cursor += chunk.length;
    return fromRows(chunk);
  }

  async close(): Promise<void> {
    await this.child.close();
    this.sortedRows = [];
  }
}

class TopNOperator implements BatchOperator {
  private emitted = false;
  private childOp: BatchOperator;
  private readonly ctx: EvalContext;
  private readonly hasSub: boolean;
  private readonly maxBytes: number;
  /** 入力が、並びの順に届かない (`primaryKeyPresorted` を当てにできない)。 */
  private unordered = false;

  constructor(
    private readonly initialChild: BatchOperator,
    private readonly plan: Extract<PhysicalPlan, { kind: "top_n" }>,
    private readonly rt: ExecRuntime,
  ) {
    this.childOp = initialChild;
    this.ctx = buildEvalContext(rt);
    this.hasSub = plan.orderBy.some((o) => exprContainsSubquery(o.expr));
    this.maxBytes = rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
  }

  async open(): Promise<void> {
    this.emitted = false;
    this.unordered = addsOwnWrites(this.plan.input, this.rt.txn);
    this.childOp = this.initialChild;
    await this.childOp.open();
  }

  async next(): Promise<Batch | null> {
    if (this.emitted) return null;
    this.emitted = true;
    const cap = this.plan.limit + this.plan.offset;
    if (this.plan.limit <= 0) return null;
    let state = new SyncTopNState(this.plan.orderBy, cap, this.maxBytes);
    const canFallback =
      this.plan.input.kind === "coprocessor_scan" &&
      this.plan.input.coprocessorPlan.topN !== undefined &&
      this.plan.input.fallbackPlan.kind !== "empty";

    const ok = await this.drainInto(state, canFallback);
    if (!ok) {
      // Region 単体の上位 N 件押し下げ出力が 1 RPC 上限 (16 MiB) を超えた。
      // 規則 4 (配置非依存) のため、topN を外した 1 MiB ページ分割 Coprocessor 走査へ切り替え、
      // Worker 側の配置非依存メモリ上限 (32 MiB) で上位 N 件を確定する。
      await this.childOp.close();
      const input = this.plan.input as Extract<PhysicalPlan, { kind: "coprocessor_scan" }>;
      const { topN: _drop, ...streamingCopro } = input.coprocessorPlan;
      this.childOp = buildOperator({ ...input, coprocessorPlan: streamingCopro }, this.rt);
      await this.childOp.open();
      state = new SyncTopNState(this.plan.orderBy, cap, this.maxBytes);
      await this.drainInto(state, false);
    }
    // 行を返す前に、答えを決めた範囲を読取集合に載せる。
    if (this.plan.readBound) {
      const { spans, lastRowAt } = decidedSpans(this.plan.readBound, state.lastKeys());
      this.rt.txn.recordReads?.(spans, lastRowAt);
    }

    const out = state.emitBatch(this.plan.offset, this.plan.schema.length);
    return out.rowCount === 0 ? null : out;
  }

  private async drainInto(state: SyncTopNState, allowFallback: boolean): Promise<boolean> {
    // 入力の走査が、取引の書いた行を Region の答えの後ろに足すなら、入力は並んでいない: 全部の行から選び直す。
    const presortedKeys = this.plan.primaryKeyPresorted && !this.unordered ? (this.plan.presortedKeys ?? 1) : 0;
    for (;;) {
      let batch: Batch | null;
      try {
        batch = await this.childOp.next();
      } catch (e) {
        if (allowFallback && e instanceof ResourceLimitError) return false;
        throw e;
      }
      if (!batch) return true;
      if (batch.rowCount === 0) continue;
      if (!this.hasSub && presortedKeys === 0) {
        state.feedBatch(batch, this.ctx);
      } else {
        const cols = batch.columns.length;
        for (let r = 0; r < batch.rowCount; r++) {
          const row: SqlValue[] = new Array(cols);
          readRowInto(batch, r, row);
          const keys: SqlValue[] = new Array(this.plan.orderBy.length);
          for (let k = 0; k < this.plan.orderBy.length; k++) {
            keys[k] = this.hasSub
              ? await evalExprAsync(this.plan.orderBy[k]!.expr, row, this.ctx)
              : evalExprSync(this.plan.orderBy[k]!.expr, row, this.ctx);
          }
          if (presortedKeys > 0 && state.isExhaustedAt(keys, presortedKeys)) {
            // 入力は先頭の presortedKeys 項の順に並んでいるので、以後の行は答えに入らない。
            await this.childOp.close();
            return true;
          }
          state.feedRow(row, keys);
          if (presortedKeys === this.plan.orderBy.length && state.isFull()) {
            // 全ての項の順に並んだ入力では、上位が埋まった時点で答えが決まる。次の行を見るために読み足さない。
            await this.childOp.close();
            return true;
          }
        }
      }
    }
  }

  async close(): Promise<void> {
    await this.childOp.close();
  }
}

/**
 * 主キーの順に読んで上位 n 件で止まった走査が、答えを決めた範囲 (`KeyOrderReadBound`)。
 *
 * `last` は、残した行のうち並びの最後の行の ORDER BY の鍵。答えは、どの区間でも「読み始めた端から、その行の主キーまで」の
 * 行だけで決まる: そこに行が増えるか減るかすれば答えが変わり、その先に何が書かれても変わらない。行が上限に満たないとき
 * (`last` が null) と、鍵から主キーが分からないときは、区間の全体を返す。
 */
export function decidedSpans(
  bound: KeyOrderReadBound,
  last: readonly SqlValue[] | null,
): { readonly spans: KeySpan[]; /** 区間のどちらの端が、答えを決めた最後の行か。区間の全体なら undefined。 */ readonly lastRowAt?: "start" | "end" } {
  const cuts = cutsAtLastRow(bound, last);
  if (!cuts) return { spans: [...bound.spans] };
  const out: KeySpan[] = [];
  for (const { span, at } of cuts) {
    const decided = bound.reverse
      ? { startKey: compareBytes(at, span.startKey) > 0 ? at : span.startKey, endKey: span.endKey }
      : { startKey: span.startKey, endKey: compareBytes(nextKeyAfter(at), span.endKey) < 0 ? nextKeyAfter(at) : span.endKey };
    if (compareBytes(decided.startKey, decided.endKey) < 0) out.push(decided);
  }
  return { spans: out, lastRowAt: bound.reverse ? "start" : "end" };
}

/**
 * `decidedSpans` の残り: 並びの順で `last` の行より後ろにある部分。束で読む走査 (ordered_filter) が、次の束の読む区間にする。
 * 2 つを合わせると元の区間になり、重ならない。鍵から境を作れないときは null。
 */
export function restSpans(bound: KeyOrderReadBound, last: readonly SqlValue[]): KeySpan[] | null {
  const cuts = cutsAtLastRow(bound, last);
  if (!cuts) return null;
  const out: KeySpan[] = [];
  for (const { span, at } of cuts) {
    const rest = bound.reverse
      ? { startKey: span.startKey, endKey: compareBytes(at, span.endKey) < 0 ? at : span.endKey }
      : { startKey: compareBytes(nextKeyAfter(at), span.startKey) > 0 ? nextKeyAfter(at) : span.startKey, endKey: span.endKey };
    if (compareBytes(rest.startKey, rest.endKey) < 0) out.push(rest);
  }
  return out;
}

/** 区間ごとの、`last` の行のキー (その slot での境)。行が上限に満たない (`last` が null) か、鍵から主キーが分からなければ null。 */
function cutsAtLastRow(bound: KeyOrderReadBound, last: readonly SqlValue[] | null): { readonly span: KeySpan; readonly at: Uint8Array }[] | null {
  const { table, index, spans, fixedCols, pkTerms } = bound;
  const keys = index ? index.keyColumns : table.pkColumns;
  if (!last || pkTerms.some((term, i) => i >= fixedCols && term < 0)) return null;
  const values = keys.slice(fixedCols).map((_, i) => last[pkTerms[fixedCols + i]!] ?? null);
  const parts = keys.slice(fixedCols).map((c, i) => encodeKeyValue(values[i]!, c.dir, c.collation));
  if (index) {
    // 項目のキーは、鍵の符号の後ろに 0x00 か、NULL を含む鍵なら 0x01 と rowid を持つ (uniqueTail と同じ)。
    if (values.some((v) => v === null || (v.tag === "real" && Number.isNaN(v.value)))) {
      const rowid = last[bound.rowidTerm ?? -1];
      if (!rowid) return null;
      const pk = table.pkColumns[0]!;
      parts.push(new Uint8Array([0x01]), encodeKeyValue(rowid, pk.dir, pk.collation));
    } else {
      parts.push(new Uint8Array([0x00]));
    }
  }
  const tail = concatBytes(parts);
  const fixedDirs = keys.slice(0, fixedCols).map((c) => c.dir);
  return spans.map((span) => {
    // 区間の鍵は「ヘッダ | 固定された列 | …」で始まる。その後ろに、最後の行の残りの列を続けると、その slot での境になる。
    const prefixLen = fixedCols > 0 ? decodeKeyTuple(span.startKey, fixedCols, DATA_KEY_HEADER_LEN, fixedDirs).nextOffset : DATA_KEY_HEADER_LEN;
    return { span, at: concatBytes([span.startKey.subarray(0, prefixLen), tail]) };
  });
}

class LimitOperator implements BatchOperator {
  private limitNum = -1;
  private offsetNum = 0;
  private skipped = 0;
  private emitted = 0;
  private initialized = false;
  private readonly ctx: EvalContext;

  constructor(
    private readonly child: BatchOperator,
    private readonly limitExpr: BoundExpr,
    private readonly offsetExpr: BoundExpr | undefined,
    rt: ExecRuntime,
  ) {
    this.ctx = buildEvalContext(rt);
  }

  async open(): Promise<void> {
    this.skipped = 0;
    this.emitted = 0;
    this.initialized = false;
    await this.child.open();
  }

  private async initBounds(): Promise<void> {
    if (this.initialized) return;
    this.initialized = true;
    const { limit, offset } = await evalLimit(this.limitExpr, this.offsetExpr, this.ctx);
    this.limitNum = limit;
    this.offsetNum = offset;
  }

  async next(): Promise<Batch | null> {
    await this.initBounds();
    if (this.limitNum === 0) return null;
    if (this.limitNum > 0 && this.emitted >= this.limitNum) return null;

    for (;;) {
      const batch = await this.child.next();
      if (!batch) return null;
      if (batch.rowCount === 0) continue;

      let start = 0;
      if (this.skipped < this.offsetNum) {
        const needSkip = this.offsetNum - this.skipped;
        if (batch.rowCount <= needSkip) {
          this.skipped += batch.rowCount;
          continue;
        }
        start = needSkip;
        this.skipped = this.offsetNum;
      }

      const avail = batch.rowCount - start;
      const take =
        this.limitNum < 0 ? avail : Math.min(avail, this.limitNum - this.emitted);
      if (take <= 0) return null;
      this.emitted += take;
      return slice(batch, start, take);
    }
  }

  async close(): Promise<void> {
    await this.child.close();
  }
}

class DistinctOperator implements BatchOperator {
  private readonly seen = new Set<string>();
  private readonly collations: readonly Collation[];
  private readonly keyCount: number;
  private readonly maxBytes: number;
  private approxBytes = 0;

  constructor(
    private readonly child: BatchOperator,
    plan: Extract<PhysicalPlan, { kind: "distinct" }>,
    rt: ExecRuntime,
  ) {
    this.keyCount = plan.keyCount ?? plan.schema.length;
    this.collations = plan.schema.slice(0, this.keyCount).map((c) => c.collation);
    this.maxBytes = rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
  }

  async open(): Promise<void> {
    this.seen.clear();
    this.approxBytes = 0;
    await this.child.open();
  }

  async next(): Promise<Batch | null> {
    for (;;) {
      const batch = await this.child.next();
      if (!batch) return null;
      if (batch.rowCount === 0) continue;
      const keep: number[] = [];
      const scratch: SqlValue[] = new Array(batch.columns.length);
      const keyWidth = Math.min(this.keyCount, batch.columns.length);
      for (let r = 0; r < batch.rowCount; r++) {
        readRowInto(batch, r, scratch);
        const keyVals = keyWidth === scratch.length ? scratch : scratch.slice(0, keyWidth);
        const key = tupleHashKey(keyVals, this.collations);
        if (!this.seen.has(key)) {
          this.seen.add(key);
          this.approxBytes += 48 + key.length * 2;
          if (this.approxBytes > this.maxBytes) {
            throw new ResourceLimitError(
              `distinct memory limit exceeded (${this.approxBytes} > ${this.maxBytes} bytes)`,
            );
          }
          keep.push(r);
        }
      }
      if (keep.length > 0) return withSelection(batch, new Uint32Array(keep));
    }
  }

  async close(): Promise<void> {
    await this.child.close();
    this.seen.clear();
  }
}

class CompoundOperator implements BatchOperator {
  private leftOp: BatchOperator;
  private rightOp: BatchOperator;
  private rows: SqlValue[][] | null = null;
  private cursor = 0;
  private readonly collations: readonly Collation[];
  private readonly maxBytes: number;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "compound" }>,
    rt: ExecRuntime,
  ) {
    this.leftOp = buildOperator(plan.left, rt, true);
    this.rightOp = buildOperator(plan.right, rt, true);
    this.collations = plan.schema.map((c) => c.collation);
    this.maxBytes = rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
  }

  async open(): Promise<void> {
    this.rows = null;
    this.cursor = 0;
    await this.leftOp.open();
    await this.rightOp.open();
  }

  /** 照合で等しい行を 1 つにまとめ、後から来た行を残す (位置は最初に現れたところ)。 */
  private lastByKey(rows: readonly SqlValue[][]): Map<string, SqlValue[]> {
    const kept = new Map<string, SqlValue[]>();
    for (const r of rows) kept.set(tupleHashKey(r, this.collations), r);
    return kept;
  }

  private async drain(op: BatchOperator, budget: { bytes: number }): Promise<SqlValue[][]> {
    const out: SqlValue[][] = [];
    for (;;) {
      const b = await op.next();
      if (!b) break;
      budget.bytes += estimateBytes(b);
      if (budget.bytes > this.maxBytes) {
        throw new ResourceLimitError(
          `compound memory limit exceeded (${budget.bytes} > ${this.maxBytes} bytes)`,
        );
      }
      for (const r of toRows(b)) out.push(r);
    }
    return out;
  }

  async next(): Promise<Batch | null> {
    if (this.rows === null) {
      const budget = { bytes: 0 };
      const leftRows = await this.drain(this.leftOp, budget);
      const rightRows = await this.drain(this.rightOp, budget);

      switch (this.plan.op) {
        case "UNION ALL":
          this.rows = [...leftRows, ...rightRows];
          break;
        // UNION / INTERSECT / EXCEPT の重複排除は SQLite と同じく、照合で等しい行のうち後から来た行を残す
        // (SQLite は一時索引へ上書き挿入する)。順序は最初に現れた位置のまま (ORDER BY が無ければ順序は任意)。
        case "UNION": {
          const kept = this.lastByKey(leftRows);
          for (const r of rightRows) kept.set(tupleHashKey(r, this.collations), r);
          this.rows = [...kept.values()];
          break;
        }
        case "INTERSECT":
        case "EXCEPT": {
          const rightKeys = new Set<string>(rightRows.map((r) => tupleHashKey(r, this.collations)));
          const wantInRight = this.plan.op === "INTERSECT";
          const out: SqlValue[][] = [];
          for (const [k, r] of this.lastByKey(leftRows)) {
            if (rightKeys.has(k) === wantInRight) out.push(r);
          }
          this.rows = out;
          break;
        }
      }
    }

    if (this.cursor >= this.rows.length) return null;
    const chunk = this.rows.slice(this.cursor, this.cursor + DEFAULT_BATCH_SIZE);
    this.cursor += chunk.length;
    return fromRows(chunk);
  }

  async close(): Promise<void> {
    await this.leftOp.close();
    await this.rightOp.close();
    this.rows = null;
  }
}

/** 再帰の腕の中で作業表に依らない入力。最初の展開で全部読み、以後は覚えた行を返す。 */
class StepCacheOperator implements BatchOperator {
  private rows: SqlValue[][] | null = null;
  private cursor = 0;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "step_cache" }>,
    private readonly rt: ExecRuntime,
  ) {}
  open(): void {
    this.cursor = 0;
  }
  async next(): Promise<Batch | null> {
    this.rows ??= (this.rt.stepCache?.get(this.plan) as SqlValue[][] | undefined) ?? null;
    if (!this.rows) {
      this.rows = await collectPlanRows(this.plan.input, this.rt);
      this.rt.stepCache?.set(this.plan, this.rows);
    }
    const chunk = this.rows.slice(this.cursor, this.cursor + DEFAULT_BATCH_SIZE);
    this.cursor += chunk.length;
    return chunk.length > 0 ? fromRows(chunk) : null;
  }
  close(): void {}
}

/**
 * 並びを持つ項目の列を束で読み、その行に条件を当て、当たる行を並びの順に need 件まで返す (plan.ts の ordered_filter)。
 *
 * 束は 2 段で読む。まず、項目の出どころ (`source`) の「続きの区間から、並びの順に size 件」の走査で、束の項目を決める。
 * その上位 n 件 (top_n.readBound) が、次の RPC を送る前に、束が答えを決めた範囲を読取集合に載せる。次に、表を読む計画
 * (`once`) の区間を、その項目が指す行のキー (点) に絞って流す。Region が行に条件を当て、自分の上位 need 件だけを返すので、
 * 往復は束の大きさに依らず 2 段で、当たらない行も、当たりすぎた行も、Worker へ来ない。
 *
 * 次の束は、最後の項目の先から読む (restSpans)。最初の束は小さく、次からは、それまでの当たりの割合から残りに要る項目を
 * 見積もって決める。見積もりが予算に収まらないか、予算を使い切ったら、束で読むのをやめて、表を 1 度読む計画 (`once` を
 * そのまま) で答えを最初から作り直す。束で読んだ分は答えに使わないので、どこで切り替えても答えは 1 つの計画のものになる。
 */
class OrderedFilterOperator implements BatchOperator {
  private done = false;
  private readonly ctx: EvalContext;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "ordered_filter" }>,
    private readonly rt: ExecRuntime,
  ) {
    this.ctx = buildEvalContext(rt);
  }

  open(): void {
    this.done = false;
  }

  async next(): Promise<Batch | null> {
    if (this.done) return null;
    this.done = true;
    const rows = await this.collect();
    return rows.length > 0 ? fromRows(rows) : null;
  }

  private async collect(): Promise<SqlValue[][]> {
    const { plan, rt } = this;
    const { source, need } = plan;
    if (need <= 0) return [];
    // 取引が読む項目の区間に書いていても、束の走査 (項目も行も) が、書いた鍵を Region に除かせて、書いた値を足す
    // (CoprocessorScanOperator)。書いた鍵が多すぎて除かせられないときだけ、束で読む前の読み方 (Worker が書込を重ねる) にする:
    // 束ごとに Worker が残りの項目を読み直すことになるので。
    if (ownWritesIn(rt.txn, source.readBound.spans) === "worker") return collectPlanRows(plan.written, rt);
    const found: SqlValue[][] = [];
    let spans: readonly KeySpan[] = source.readBound.spans;
    let size = plan.first;
    let examined = 0;
    for (;;) {
      const entries = await collectPlanRows(this.entriesPlan(spans, size), rt, undefined, "ordered read batch");
      examined += entries.length;
      for (const row of await this.matchingRows(entries)) {
        found.push(row);
        if (found.length === need) return found;
      }
      // 束が埋まらなければ、項目はもう無い。
      if (entries.length < size) return found;
      const last = entries[entries.length - 1]!;
      const rest = restSpans({ ...source.readBound, spans }, source.orderBy.map((o) => evalExprSync(o.expr, last, this.ctx)));
      if (rest === null) break;
      if (rest.length === 0) return found;
      // 次の束。残りに要る項目を、それまでの当たりの割合から見積もる (2 倍の余裕)。当たりがまだ無ければ、次の 1 件で当たると見る。
      // 予算に収まらないなら、束で読むのをやめる。ただし最初の束だけでは、薄いのか、たまたま当たらなかったのかが分からないので、
      // 当たりの無い最初の束の後は、収まらなくても、予算の残りまで読んでみる。
      const room = plan.budget - examined;
      const estimate = Math.ceil((2 * (need - found.length) * examined) / Math.max(found.length, 1));
      if (room <= 0 || (estimate > room && (found.length > 0 || examined > plan.first))) break;
      spans = rest;
      // 見積もりが外れても束の数が対数で済むように、前の束の倍 (当たりが無ければ 4 倍) より小さくはしない。
      size = Math.min(Math.max(estimate, size * (found.length > 0 ? 2 : 4)), room);
    }
    return collectPlanRows(plan.once, rt);
  }

  /** 区間 spans の先頭から、並びの順に size 件の項目を読む計画。読んだ区間は、上位 n 件が「束の最後の項目まで」に縮めて載せる。 */
  private entriesPlan(spans: readonly KeySpan[], size: number): PhysicalPlan {
    const { entries, orderBy, readBound } = this.plan.source;
    const topN = { orderBy, limit: size, primaryKeyPresorted: true, presortedKeys: orderBy.length };
    return {
      kind: "top_n",
      input: { ...entries, spans, coprocessorPlan: { ...entries.coprocessorPlan, topN }, unrecordedReads: true },
      orderBy,
      limit: size,
      offset: 0,
      readBound: { ...readBound, spans },
      schema: entries.schema,
    };
  }

  /** 束の項目が指す行のうち、条件に当たるものの、並びの順の先頭 need 件。 */
  private async matchingRows(entries: readonly SqlValue[][]): Promise<SqlValue[][]> {
    if (entries.length === 0) return [];
    const { plan } = this;
    const { table } = plan.source.readBound;
    const pk = table.pkColumns[0]!;
    const keys = entries.map((entry) => {
      const rowid = entry[plan.entryRowidAt];
      if (rowid?.tag !== "int") throw new Error("internal: an index entry without a rowid");
      return encodeDataRowKey(table.tableId, slotOf(table, rowid, pk.collation), [rowid], [pk.dir], [pk.collation]);
    });
    keys.sort(compareBytes);
    const points = keys.map((key) => ({ startKey: key, endKey: nextKeyAfter(key) }));
    const at = (scan: PhysicalPlan): PhysicalPlan => {
      if (scan.kind === "top_n") return { ...scan, input: at(scan.input) };
      if (scan.kind === "coprocessor_scan") return { ...scan, spans: points, fallbackPlan: at(scan.fallbackPlan) };
      if (scan.kind === "table_scan") return { ...scan, spans: points };
      throw new Error(`internal: ordered_filter over ${scan.kind}`);
    };
    return collectPlanRows(at(plan.once), this.rt, undefined, "ordered read batch");
  }

  close(): void {}
}

/** 何か所かで読む CTE の中身 (plan.ts の Shared)。最初に読まれたときに全部の行を作り、文の終わりまで覚える。 */
class SharedOperator implements BatchOperator {
  private cursor = 0;
  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "shared" }>,
    private readonly rt: ExecRuntime,
  ) {}
  open(): void {
    this.cursor = 0;
  }
  async next(): Promise<Batch | null> {
    const entry = await sharedRows(this.plan, this.rt);
    const { columns } = this.plan;
    // 同じ CTE の節は同じ列を持つ (列の刈り込みが保つ)。破れていたら、違う列を読む前に止める。
    const kept = entry.columns;
    if (kept?.length !== columns?.length || kept?.some((c, i) => c !== columns![i])) {
      throw new Error(`internal: references of a shared CTE keep different columns ([${kept ?? "all"}] and [${columns ?? "all"}])`);
    }
    const chunk = entry.rows.slice(this.cursor, this.cursor + DEFAULT_BATCH_SIZE);
    this.cursor += chunk.length;
    return chunk.length > 0 ? fromRows(chunk) : null;
  }
  close(): void {}
}

// ---- 演算子ツリービルダー ----

/**
 * `drained` は「呼び手がこの演算子の出力を必ず最後まで読む」ことを表す。集約・整列・ハッシュ表の構築のように
 * 入力を読み切る演算子が子へ真を渡し、行を通すだけの演算子は受け取った値をそのまま渡す。LIMIT と、途中で
 * 打ち切れる TopN は偽を渡す。真なら IndexLookupJoin は読み過ぎを心配せず、はじめから広い窓で読む。
 */
export function buildOperator(plan: PhysicalPlan, rt: ExecRuntime, drained = false): BatchOperator {
  switch (plan.kind) {
    case "empty":
      return new EmptyOperator();
    case "values":
      return new ValuesOperator(plan, rt);
    case "fts_scan":
      return new FtsScanOperator(plan, rt);
    case "table_scan":
      return new TableScanOperator(plan, rt);
    case "index_scan":
      return new IndexScanOperator(plan, rt);
    case "index_lookup":
      return new IndexLookupOperator(plan, rt);
    case "coprocessor_scan":
      return new CoprocessorScanOperator(plan, rt);
    case "filter":
      return new FilterOperator(buildOperator(plan.input, rt, drained), plan.predicate, rt);
    case "project": {
      const nullOnly = nullOnlyBelow(plan);
      return new ProjectOperator(buildOperator(plan.input, nullOnly ? { ...rt, nullOnly } : rt, drained), plan.exprs, rt);
    }
    case "hash_join":
      return new HashJoinOperator(plan, rt, drained);
    case "index_lookup_join":
      return new IndexLookupJoinOperator(plan, rt, drained);
    case "nested_loop_join":
      return new NestedLoopJoinOperator(plan, rt, drained);
    case "table_func":
      return new TableFuncOperator(buildOperator(plan.input, rt, drained), plan, rt);
    case "hash_agg":
      return new HashAggOperator(plan, rt);
    case "sort":
      return new SortOperator(buildOperator(plan.input, rt, true), plan.orderBy, rt);
    case "top_n": {
      const topN = rt.optOptions?.disableOptimizations ? undefined : topNBelow(plan, rt.optOptions?.execFaults);
      return new TopNOperator(buildOperator(plan.input, topN ? { ...rt, topN } : rt, plan.primaryKeyPresorted !== true), plan, rt);
    }
    case "limit":
      return new LimitOperator(buildOperator(plan.input, rt), plan.limit, plan.offset, rt);
    case "distinct":
      return new DistinctOperator(buildOperator(plan.input, rt, drained), plan, rt);
    case "compound":
      return new CompoundOperator(plan, rt);
    case "window":
      return new WindowOperator(
        buildOperator(plan.input, rt, true),
        plan,
        buildEvalContext(rt),
        rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES,
      );
    case "recursive":
      return new RecursiveOperator(
        plan,
        rt,
        buildEvalContext(rt),
        rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES,
        (p, armRt) => buildOperator(p, armRt, true),
      );
    case "working_scan":
      return new WorkingScanOperator(rt.workTables?.get(plan.workId) ?? []);
    case "step_cache":
      return new StepCacheOperator(plan, rt);
    case "shared":
      return new SharedOperator(plan, rt);
    case "ordered_filter":
      return new OrderedFilterOperator(plan, rt);
  }
}

export { compareValues, emptyBatch };
