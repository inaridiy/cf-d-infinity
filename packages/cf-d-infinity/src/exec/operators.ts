// SQL Worker 非同期 BatchOperator 実行層。
//
// 設計:
// - `coprocessor.ts` の共有同期カーネル (`filterBatchSync`, `projectBatchSync`, `SyncHashAggState`,
//   `SyncTopNState`, `compareOrderByKeys`) をそのまま再利用し、非同期サブクエリを含む場合のみ
//   `evalExprAsync` へフォールバックする。
// - `PhysicalCoprocessorScan` は `txn.hasStagedWrites()` が false のとき `txn.execCoprocessor` で
//   RegionDO へ押し下げ実行し、取引内に未確定書込があるとき (RYOW) は自動で `fallbackPlan` へ切替える。
// - 非相関サブクエリは 1 クエリ実行内でメモ化し、相関サブクエリは `outerRows` を渡して行ごとに評価する。

import {
  DEFAULT_BATCH_SIZE,
  emptyBatch,
  fromRows,
  getColumnValue,
  slice,
  toRows,
  withSelection,
  type Batch,
  type BatchOperator,
} from "../batch";
import type { TxnHandle } from "../contracts/phase1";
import {
  applyAffinity,
  compareValues,
  type Affinity,
  type Collation,
  type SqlValue,
} from "../value";
import {
  castToInt64,
  compareWithAffinity,
  evalExprAsync,
  evalExprSync,
  exprContainsSubquery,
  toSqliteBool,
  tupleHashKey,
  type BoundExpr,
  type EvalContext,
  type SubqueryRunner,
} from "../sql/expr";
import { optimizeAndPlan, type OptimizeOptions } from "../sql/optimizer";
import type { LogicalPlan, OrderByItem, PhysicalPlan } from "../sql/plan";
import {
  SyncHashAggState,
  SyncTopNState,
  buildDataRowKeyFromIndexEntry,
  compareOrderByKeys,
  decodeIndexCoveringRow,
  decodeTableRowSlots,
  filterBatchSync,
  matchesDataHeader,
  projectBatchSync,
} from "./coprocessor";

export interface ExecRuntime {
  readonly txn: TxnHandle;
  readonly params: readonly SqlValue[];
  readonly nowMs?: number;
  readonly outerRows?: readonly (readonly SqlValue[])[];
  readonly optOptions?: OptimizeOptions;
  readonly uncorrelatedCache?: Map<LogicalPlan, SqlValue[][]>;
}

/** `ExecRuntime` から `EvalContext` (サブクエリ実行器付き) を構築する。 */
export function buildEvalContext(rt: ExecRuntime): EvalContext {
  const cache = rt.uncorrelatedCache ?? new Map<LogicalPlan, SqlValue[][]>();
  const subqueryRunner: SubqueryRunner = {
    async runSubquery(
      query: LogicalPlan,
      physical: PhysicalPlan | undefined,
      outerRows: readonly (readonly SqlValue[])[],
      maxRows?: number,
    ): Promise<SqlValue[][]> {
      const plan =
        physical ??
        optimizeAndPlan(query, {
          ...rt.optOptions,
          params: rt.params,
          nowMs: rt.nowMs,
        });
      const subRt: ExecRuntime = {
        ...rt,
        outerRows,
        uncorrelatedCache: cache,
      };
      // 非相関サブクエリ (outerRows 参照なし) のキャッシュは呼び出し元の correlated フラグで管理するが、
      // 念のためここでは outerRows を考慮しつつ直接実行またはキャッシュ参照する。
      return collectPlanRows(plan, subRt, maxRows);
    },
  };
  return {
    params: rt.params,
    outerRows: rt.outerRows,
    nowMs: rt.nowMs,
    subqueryRunner,
  };
}

/** 物理計画から全行を収集する (クエリ最終結果・サブクエリ評価用)。 */
export async function collectPlanRows(
  plan: PhysicalPlan,
  rt: ExecRuntime,
  maxRows?: number,
): Promise<SqlValue[][]> {
  const op = buildOperator(plan, rt);
  await op.open();
  const out: SqlValue[][] = [];
  try {
    for (;;) {
      const batch = await op.next();
      if (!batch) break;
      if (batch.rowCount === 0) continue;
      const rows = toRows(batch);
      if (maxRows !== undefined && out.length + rows.length >= maxRows) {
        const need = maxRows - out.length;
        for (let i = 0; i < need; i++) out.push(rows[i]!);
        break;
      }
      for (const r of rows) out.push(r);
    }
  } finally {
    await op.close();
  }
  return out;
}

/** サブクエリ評価を伴う式で非相関サブクエリをメモ化するラッパ付き EvalContext。 */
function makeCachedEvalContext(rt: ExecRuntime): EvalContext {
  const cache = rt.uncorrelatedCache ?? new Map<LogicalPlan, SqlValue[][]>();
  const base = buildEvalContext({ ...rt, uncorrelatedCache: cache });
  const innerRunner = base.subqueryRunner!;
  const wrappedRunner: SubqueryRunner = {
    async runSubquery(query, physical, outerRows, maxRows) {
      // maxRows 指定なし (IN 等) や scalar (maxRows=1) のキャッシュキー
      return innerRunner.runSubquery(query, physical, outerRows, maxRows);
    },
  };
  return { ...base, subqueryRunner: wrappedRunner };
}

/** 非相関サブクエリを 1 回だけ評価して式ツリー内でキャッシュする補助ヘルパ。 */
async function evalExprWithCache(
  expr: BoundExpr,
  row: readonly SqlValue[],
  ctx: EvalContext,
  rt: ExecRuntime,
): Promise<SqlValue> {
  if (!exprContainsSubquery(expr)) {
    return evalExprSync(expr, row, ctx);
  }
  const cache = rt.uncorrelatedCache;
  if (!cache) return evalExprAsync(expr, row, ctx);

  // 非相関サブクエリのみキャッシュ付き runner で実行する
  const cachedCtx: EvalContext = {
    ...ctx,
    subqueryRunner: {
      async runSubquery(query, physical, outerRows, maxRows) {
        const plan =
          physical ??
          optimizeAndPlan(query, {
            ...rt.optOptions,
            params: rt.params,
            nowMs: rt.nowMs,
          });
        // 相関サブクエリはキャッシュしない
        const isCorrelated = exprHasCorrelatedQuery(expr, query);
        if (!isCorrelated && maxRows === undefined) {
          const hit = cache.get(query);
          if (hit) return hit;
          const rows = await collectPlanRows(plan, { ...rt, outerRows, uncorrelatedCache: cache });
          cache.set(query, rows);
          return rows;
        }
        if (!isCorrelated && maxRows === 1) {
          const hit = cache.get(query);
          if (hit) return hit.slice(0, 1);
          const rows = await collectPlanRows(plan, { ...rt, outerRows, uncorrelatedCache: cache }, 1);
          cache.set(query, rows);
          return rows;
        }
        return collectPlanRows(plan, { ...rt, outerRows, uncorrelatedCache: cache }, maxRows);
      },
    },
  };
  return evalExprAsync(expr, row, cachedCtx);
}

function exprHasCorrelatedQuery(expr: BoundExpr, target: LogicalPlan): boolean {
  switch (expr.kind) {
    case "scalar_subquery":
    case "exists_subquery":
      return expr.query === target ? expr.correlated : false;
    case "in_subquery":
      if (expr.query === target) return expr.correlated;
      return exprHasCorrelatedQuery(expr.expr, target);
    case "literal":
    case "param":
    case "col":
      return false;
    case "unary":
    case "collate":
    case "is_null":
    case "cast":
      return exprHasCorrelatedQuery(expr.expr, target);
    case "binary":
      return (
        exprHasCorrelatedQuery(expr.left, target) || exprHasCorrelatedQuery(expr.right, target)
      );
    case "like":
      return (
        exprHasCorrelatedQuery(expr.expr, target) ||
        exprHasCorrelatedQuery(expr.pattern, target) ||
        (expr.escape !== undefined && exprHasCorrelatedQuery(expr.escape, target))
      );
    case "between":
      return (
        exprHasCorrelatedQuery(expr.expr, target) ||
        exprHasCorrelatedQuery(expr.low, target) ||
        exprHasCorrelatedQuery(expr.high, target)
      );
    case "in_list":
      return (
        exprHasCorrelatedQuery(expr.expr, target) ||
        expr.list.some((it) => exprHasCorrelatedQuery(it, target))
      );
    case "case":
      return (
        (expr.base !== undefined && exprHasCorrelatedQuery(expr.base, target)) ||
        expr.whens.some(
          (w) =>
            exprHasCorrelatedQuery(w.cond, target) || exprHasCorrelatedQuery(w.result, target),
        ) ||
        (expr.elseExpr !== undefined && exprHasCorrelatedQuery(expr.elseExpr, target))
      );
    case "func":
      return expr.args.some((a) => exprHasCorrelatedQuery(a, target));
  }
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
    const ctx = makeCachedEvalContext(this.rt);
    const outRows: SqlValue[][] = [];
    for (const exprRow of this.plan.rows) {
      const vals: SqlValue[] = new Array(exprRow.length);
      for (let c = 0; c < exprRow.length; c++) {
        vals[c] = await evalExprWithCache(exprRow[c]!, [], ctx, this.rt);
      }
      outRows.push(vals);
    }
    return fromRows(outRows);
  }
  close(): void {}
}

class TableScanOperator implements BatchOperator {
  private spanIdx = 0;
  private iter: AsyncIterator<import("../contracts/phase1").KvEntry> | null = null;
  private readonly ctx: EvalContext;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "table_scan" }>,
    private readonly rt: ExecRuntime,
  ) {
    this.ctx = makeCachedEvalContext(rt);
  }

  open(): void {
    this.spanIdx = 0;
    this.iter = null;
  }

  async next(): Promise<Batch | null> {
    const rows: SqlValue[][] = [];
    while (rows.length < DEFAULT_BATCH_SIZE) {
      if (!this.iter) {
        if (this.spanIdx >= this.plan.spans.length) break;
        const sp = this.plan.spans[this.spanIdx++]!;
        this.iter = this.rt.txn.scanKv(sp)[Symbol.asyncIterator]();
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
      const decoded = decodeTableRowSlots(entry.value, this.plan.table, this.plan.outputSlots);
      if (this.plan.residualFilter) {
        const keep = toSqliteBool(
          await evalExprWithCache(this.plan.residualFilter, decoded, this.ctx, this.rt),
        );
        if (keep !== true) continue;
      }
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

class IndexScanOperator implements BatchOperator {
  private spanIdx = 0;
  private iter: AsyncIterator<import("../contracts/phase1").KvEntry> | null = null;
  private readonly ctx: EvalContext;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "index_scan" }>,
    private readonly rt: ExecRuntime,
  ) {
    this.ctx = makeCachedEvalContext(rt);
  }

  open(): void {
    this.spanIdx = 0;
    this.iter = null;
  }

  async next(): Promise<Batch | null> {
    const rows: SqlValue[][] = [];
    while (rows.length < DEFAULT_BATCH_SIZE) {
      if (!this.iter) {
        if (this.spanIdx >= this.plan.spans.length) break;
        const sp = this.plan.spans[this.spanIdx++]!;
        this.iter = this.rt.txn
          .scanKv(sp, { reverse: this.plan.reverse })
          [Symbol.asyncIterator]();
      }
      const step = await this.iter.next();
      if (step.done) {
        this.iter = null;
        continue;
      }
      const entry = step.value;
      if (!this.plan.exactHeaderMatched && this.plan.index.kind === "local") {
        if (!matchesDataHeader(entry.key, this.plan.table.tableId, this.plan.index.indexId)) {
          continue;
        }
      }
      const decoded = decodeIndexCoveringRow(entry.value, this.plan.index, this.plan.outputMap);
      if (this.plan.residualFilter) {
        const keep = toSqliteBool(
          await evalExprWithCache(this.plan.residualFilter, decoded, this.ctx, this.rt),
        );
        if (keep !== true) continue;
      }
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

class IndexLookupOperator implements BatchOperator {
  private spanIdx = 0;
  private iter: AsyncIterator<import("../contracts/phase1").KvEntry> | null = null;
  private readonly ctx: EvalContext;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "index_lookup" }>,
    private readonly rt: ExecRuntime,
  ) {
    this.ctx = makeCachedEvalContext(rt);
  }

  open(): void {
    this.spanIdx = 0;
    this.iter = null;
  }

  async next(): Promise<Batch | null> {
    const rows: SqlValue[][] = [];
    while (rows.length < DEFAULT_BATCH_SIZE) {
      if (!this.iter) {
        if (this.spanIdx >= this.plan.spans.length) break;
        const sp = this.plan.spans[this.spanIdx++]!;
        this.iter = this.rt.txn
          .scanKv(sp, { reverse: this.plan.reverse })
          [Symbol.asyncIterator]();
      }
      const step = await this.iter.next();
      if (step.done) {
        this.iter = null;
        continue;
      }
      const entry = step.value;
      if (!this.plan.exactHeaderMatched && this.plan.index.kind === "local") {
        if (!matchesDataHeader(entry.key, this.plan.table.tableId, this.plan.index.indexId)) {
          continue;
        }
      }
      const dataKey = buildDataRowKeyFromIndexEntry(entry, this.plan.table, this.plan.index);
      const rawRow = await this.rt.txn.getPoint(dataKey);
      if (!rawRow) continue;
      const decoded = decodeTableRowSlots(rawRow, this.plan.table, this.plan.outputSlots);
      if (this.plan.residualFilter) {
        const keep = toSqliteBool(
          await evalExprWithCache(this.plan.residualFilter, decoded, this.ctx, this.rt),
        );
        if (keep !== true) continue;
      }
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

class CoprocessorScanOperator implements BatchOperator {
  private iter: AsyncIterator<Batch> | null = null;
  private fallbackOp: BatchOperator | null = null;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "coprocessor_scan" }>,
    private readonly rt: ExecRuntime,
  ) {}

  async open(): Promise<void> {
    // 未確定書込バッファがある取引では RYOW を保証するため自動で fallbackPlan へ切替える。
    if (this.rt.txn.hasStagedWrites()) {
      this.fallbackOp = buildOperator(this.plan.fallbackPlan, this.rt);
      await this.fallbackOp.open();
      return;
    }
    const coproPlan = {
      ...this.plan.coprocessorPlan,
      params: this.rt.params,
      nowMs: this.rt.nowMs,
    };
    this.iter = this.rt.txn
      .execCoprocessor(this.plan.spans, () => coproPlan)
      [Symbol.asyncIterator]();
  }

  async next(): Promise<Batch | null> {
    if (this.fallbackOp) {
      return this.fallbackOp.next();
    }
    if (!this.iter) return null;
    for (;;) {
      const step = await this.iter.next();
      if (step.done) return null;
      if (step.value.rowCount > 0) return step.value;
    }
  }

  async close(): Promise<void> {
    if (this.fallbackOp) {
      await this.fallbackOp.close();
      this.fallbackOp = null;
    }
    if (this.iter?.return) await this.iter.return();
    this.iter = null;
  }
}

class FilterOperator implements BatchOperator {
  private readonly ctx: EvalContext;
  private readonly hasSub: boolean;

  constructor(
    private readonly child: BatchOperator,
    private readonly predicate: BoundExpr,
    private readonly rt: ExecRuntime,
  ) {
    this.ctx = makeCachedEvalContext(rt);
    this.hasSub = exprContainsSubquery(predicate);
  }

  async open(): Promise<void> {
    await this.child.open();
  }

  async next(): Promise<Batch | null> {
    for (;;) {
      const batch = await this.child.next();
      if (!batch) return null;
      if (batch.rowCount === 0) continue;
      if (!this.hasSub) {
        const filtered = filterBatchSync(batch, this.predicate, this.ctx);
        if (filtered.rowCount > 0) return filtered;
        continue;
      }
      const passed: number[] = [];
      const scratch: SqlValue[] = new Array(batch.columns.length);
      for (let r = 0; r < batch.rowCount; r++) {
        readRowInto(batch, r, scratch);
        const v = await evalExprWithCache(this.predicate, scratch, this.ctx, this.rt);
        if (toSqliteBool(v) === true) passed.push(r);
      }
      if (passed.length > 0) {
        return withSelection(batch, new Uint32Array(passed));
      }
    }
  }

  async close(): Promise<void> {
    await this.child.close();
  }
}

class ProjectOperator implements BatchOperator {
  private readonly ctx: EvalContext;
  private readonly hasSub: boolean;

  constructor(
    private readonly child: BatchOperator,
    private readonly exprs: readonly BoundExpr[],
    private readonly rt: ExecRuntime,
  ) {
    this.ctx = makeCachedEvalContext(rt);
    this.hasSub = exprs.some(exprContainsSubquery);
  }

  async open(): Promise<void> {
    await this.child.open();
  }

  async next(): Promise<Batch | null> {
    const batch = await this.child.next();
    if (!batch) return null;
    if (!this.hasSub) {
      return projectBatchSync(batch, this.exprs, this.ctx);
    }
    const rows: SqlValue[][] = new Array(batch.rowCount);
    const scratch: SqlValue[] = new Array(batch.columns.length);
    for (let r = 0; r < batch.rowCount; r++) {
      readRowInto(batch, r, scratch);
      const outRow: SqlValue[] = new Array(this.exprs.length);
      for (let c = 0; c < this.exprs.length; c++) {
        outRow[c] = await evalExprWithCache(this.exprs[c]!, scratch, this.ctx, this.rt);
      }
      rows[r] = outRow;
    }
    return fromRows(rows);
  }

  async close(): Promise<void> {
    await this.child.close();
  }
}

/** HashJoin キーの SQLite 親和性正規化 (左右両側に同じ比較親和性を適用)。 */
function coerceHashJoinSide(
  val: SqlValue,
  myAff: Affinity | null,
  otherAff: Affinity | null,
): SqlValue {
  const isNumMe = myAff === "INTEGER" || myAff === "REAL" || myAff === "NUMERIC";
  const isNumOther = otherAff === "INTEGER" || otherAff === "REAL" || otherAff === "NUMERIC";
  const isNoneMe = myAff === null || myAff === "BLOB";
  if (isNumOther && (myAff === "TEXT" || isNoneMe)) {
    return applyAffinity(val, "NUMERIC");
  }
  if (!isNumMe && otherAff === "TEXT" && isNoneMe) {
    return applyAffinity(val, "TEXT");
  }
  return val;
}

class HashJoinOperator implements BatchOperator {
  private hashTable = new Map<string, { row: SqlValue[]; keys: SqlValue[] }[]>();
  private built = false;
  private outBuf: SqlValue[][] = [];
  private outCursor = 0;
  private leftOp: BatchOperator;
  private rightOp: BatchOperator;
  private readonly ctx: EvalContext;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "hash_join" }>,
    private readonly rt: ExecRuntime,
  ) {
    this.leftOp = buildOperator(plan.left, rt);
    this.rightOp = buildOperator(plan.right, rt);
    this.ctx = makeCachedEvalContext(rt);
  }

  async open(): Promise<void> {
    this.hashTable.clear();
    this.built = false;
    this.outBuf = [];
    this.outCursor = 0;
    await this.leftOp.open();
    await this.rightOp.open();
  }

  private async buildRight(): Promise<void> {
    if (this.built) return;
    this.built = true;
    const kLen = this.plan.rightKeys.length;
    for (;;) {
      const batch = await this.rightOp.next();
      if (!batch) break;
      const rows = toRows(batch);
      for (const rRow of rows) {
        const rawKeys: SqlValue[] = new Array(kLen);
        const normKeys: SqlValue[] = new Array(kLen);
        let hasNull = false;
        for (let i = 0; i < kLen; i++) {
          const v = evalExprSync(this.plan.rightKeys[i]!, rRow, this.ctx);
          if (v === null) {
            hasNull = true;
            break;
          }
          rawKeys[i] = v;
          const aff = this.plan.keyAffinities[i]!;
          normKeys[i] = coerceHashJoinSide(v, aff.right, aff.left);
        }
        if (hasNull) continue;
        const hKey = tupleHashKey(normKeys, this.plan.keyCollations);
        let bucket = this.hashTable.get(hKey);
        if (!bucket) {
          bucket = [];
          this.hashTable.set(hKey, bucket);
        }
        bucket.push({ row: rRow, keys: rawKeys });
      }
    }
  }

  async next(): Promise<Batch | null> {
    await this.buildRight();
    const kLen = this.plan.leftKeys.length;
    const rightWidth = this.plan.right.schema.length;
    const nullRight: SqlValue[] = Array.from({ length: rightWidth }, () => null);

    while (this.outBuf.length - this.outCursor < DEFAULT_BATCH_SIZE) {
      const batch = await this.leftOp.next();
      if (!batch) break;
      const leftRows = toRows(batch);
      for (const lRow of leftRows) {
        const rawLKeys: SqlValue[] = new Array(kLen);
        const normLKeys: SqlValue[] = new Array(kLen);
        let hasNull = false;
        for (let i = 0; i < kLen; i++) {
          const v = evalExprSync(this.plan.leftKeys[i]!, lRow, this.ctx);
          if (v === null) {
            hasNull = true;
            break;
          }
          rawLKeys[i] = v;
          const aff = this.plan.keyAffinities[i]!;
          normLKeys[i] = coerceHashJoinSide(v, aff.left, aff.right);
        }

        let matchedAny = false;
        if (!hasNull) {
          const hKey = tupleHashKey(normLKeys, this.plan.keyCollations);
          const bucket = this.hashTable.get(hKey);
          if (bucket) {
            for (const cand of bucket) {
              let eq = true;
              for (let i = 0; i < kLen; i++) {
                const aff = this.plan.keyAffinities[i]!;
                if (
                  compareWithAffinity(
                    rawLKeys[i]!,
                    cand.keys[i]!,
                    aff.left,
                    aff.right,
                    this.plan.keyCollations[i]!,
                  ) !== 0
                ) {
                  eq = false;
                  break;
                }
              }
              if (!eq) continue;
              const combined = [...lRow, ...cand.row];
              if (this.plan.residualCondition) {
                const ok = toSqliteBool(
                  await evalExprWithCache(this.plan.residualCondition, combined, this.ctx, this.rt),
                );
                if (ok !== true) continue;
              }
              matchedAny = true;
              this.outBuf.push(combined);
            }
          }
        }
        if (!matchedAny && this.plan.joinType === "LEFT") {
          this.outBuf.push([...lRow, ...nullRight]);
        }
      }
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
    this.hashTable.clear();
  }
}

class NestedLoopJoinOperator implements BatchOperator {
  private rightRows: SqlValue[][] = [];
  private rightLoaded = false;
  private leftOp: BatchOperator;
  private rightOp: BatchOperator;
  private outBuf: SqlValue[][] = [];
  private outCursor = 0;
  private readonly ctx: EvalContext;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "nested_loop_join" }>,
    private readonly rt: ExecRuntime,
  ) {
    this.leftOp = buildOperator(plan.left, rt);
    this.rightOp = buildOperator(plan.right, rt);
    this.ctx = makeCachedEvalContext(rt);
  }

  async open(): Promise<void> {
    this.rightRows = [];
    this.rightLoaded = false;
    this.outBuf = [];
    this.outCursor = 0;
    await this.leftOp.open();
    await this.rightOp.open();
  }

  async next(): Promise<Batch | null> {
    if (!this.rightLoaded) {
      this.rightLoaded = true;
      for (;;) {
        const rb = await this.rightOp.next();
        if (!rb) break;
        for (const r of toRows(rb)) this.rightRows.push(r);
      }
    }

    const rightWidth = this.plan.right.schema.length;
    const nullRight: SqlValue[] = Array.from({ length: rightWidth }, () => null);

    while (this.outBuf.length - this.outCursor < DEFAULT_BATCH_SIZE) {
      const lb = await this.leftOp.next();
      if (!lb) break;
      const leftRows = toRows(lb);
      for (const lRow of leftRows) {
        let matchedAny = false;
        for (const rRow of this.rightRows) {
          const combined = [...lRow, ...rRow];
          if (this.plan.condition) {
            const ok = toSqliteBool(
              await evalExprWithCache(this.plan.condition, combined, this.ctx, this.rt),
            );
            if (ok !== true) continue;
          }
          matchedAny = true;
          this.outBuf.push(combined);
        }
        if (!matchedAny && this.plan.joinType === "LEFT") {
          this.outBuf.push([...lRow, ...nullRight]);
        }
      }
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

class HashAggOperator implements BatchOperator {
  private childOp: BatchOperator | null = null;
  private effectiveMode: "full" | "final" = "full";
  private emitted = false;
  private readonly ctx: EvalContext;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "hash_agg" }>,
    private readonly rt: ExecRuntime,
  ) {
    this.ctx = makeCachedEvalContext(rt);
  }

  async open(): Promise<void> {
    this.emitted = false;
    // 2 段階集約 (mode === "final") でも未確定書込がある取引では RYOW 確保のため
    // fallbackPlan から生行を受け取って full 集約を実行する。
    if (
      this.plan.mode === "final" &&
      this.plan.input.kind === "coprocessor_scan" &&
      this.rt.txn.hasStagedWrites()
    ) {
      this.effectiveMode = "full";
      this.childOp = buildOperator(this.plan.input.fallbackPlan, this.rt);
    } else {
      this.effectiveMode = this.plan.mode;
      this.childOp = buildOperator(this.plan.input, this.rt);
    }
    await this.childOp.open();
  }

  async next(): Promise<Batch | null> {
    if (this.emitted || !this.childOp) return null;
    this.emitted = true;

    const state = new SyncHashAggState(
      this.plan.groupBy,
      this.plan.groupCollations,
      this.plan.aggregates,
      this.plan.bareExprs,
      this.plan.hasGroupBy,
    );

    const hasSub =
      this.effectiveMode === "full" &&
      (this.plan.groupBy.some(exprContainsSubquery) ||
        this.plan.bareExprs.some(exprContainsSubquery) ||
        this.plan.aggregates.some(
          (a) =>
            a.args.some(exprContainsSubquery) ||
            (a.filter !== undefined && exprContainsSubquery(a.filter)),
        ));

    for (;;) {
      const batch = await this.childOp.next();
      if (!batch) break;
      if (batch.rowCount === 0) continue;
      if (this.effectiveMode === "final") {
        state.mergePartialBatch(batch);
      } else if (!hasSub) {
        state.feedBatch(batch, this.ctx);
      } else {
        // サブクエリを含む集約式は非同期で評価してから手動投入
        const rows = toRows(batch);
        for (const row of rows) {
          await this.feedRowAsync(state, row);
        }
      }
    }

    const finalBatch = state.emitFinalBatch();
    return finalBatch.rowCount === 0 ? null : finalBatch;
  }

  private async feedRowAsync(state: SyncHashAggState, row: SqlValue[]): Promise<void> {
    // 非同期部分のみ事前解決して疑似定数式として SyncHashAggState に流すのは煩雑なため、
    // サブクエリを含む場合も直接同等の評価を行う。
    const gVals: SqlValue[] = new Array(this.plan.groupBy.length);
    for (let i = 0; i < this.plan.groupBy.length; i++) {
      gVals[i] = await evalExprWithCache(this.plan.groupBy[i]!, row, this.ctx, this.rt);
    }
    const bareVals: SqlValue[] = new Array(this.plan.bareExprs.length);
    for (let i = 0; i < this.plan.bareExprs.length; i++) {
      bareVals[i] = await evalExprWithCache(this.plan.bareExprs[i]!, row, this.ctx, this.rt);
    }
    // 評価済み値を結合した擬似行を作り、同期ステートへ注入する専用パス
    const evaledArgs: SqlValue[][] = [];
    const filterPassed: boolean[] = [];
    for (const agg of this.plan.aggregates) {
      if (agg.filter) {
        const ok = toSqliteBool(await evalExprWithCache(agg.filter, row, this.ctx, this.rt));
        filterPassed.push(ok === true);
      } else {
        filterPassed.push(true);
      }
      if (agg.isStar) {
        evaledArgs.push([]);
      } else {
        const vals: SqlValue[] = new Array(agg.args.length);
        for (let a = 0; a < agg.args.length; a++) {
          vals[a] = await evalExprWithCache(agg.args[a]!, row, this.ctx, this.rt);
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

  constructor(
    private readonly child: BatchOperator,
    private readonly orderBy: readonly OrderByItem[],
    private readonly rt: ExecRuntime,
  ) {
    this.ctx = makeCachedEvalContext(rt);
    this.hasSub = orderBy.some((o) => exprContainsSubquery(o.expr));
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
      for (;;) {
        const batch = await this.child.next();
        if (!batch) break;
        const rows = toRows(batch);
        for (const row of rows) {
          const keys: SqlValue[] = new Array(this.orderBy.length);
          for (let k = 0; k < this.orderBy.length; k++) {
            keys[k] = this.hasSub
              ? await evalExprWithCache(this.orderBy[k]!.expr, row, this.ctx, this.rt)
              : evalExprSync(this.orderBy[k]!.expr, row, this.ctx);
          }
          entries.push({ row, keys, seq: seq++ });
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
  private readonly ctx: EvalContext;
  private readonly hasSub: boolean;

  constructor(
    private readonly child: BatchOperator,
    private readonly plan: Extract<PhysicalPlan, { kind: "top_n" }>,
    private readonly rt: ExecRuntime,
  ) {
    this.ctx = makeCachedEvalContext(rt);
    this.hasSub = plan.orderBy.some((o) => exprContainsSubquery(o.expr));
  }

  async open(): Promise<void> {
    this.emitted = false;
    await this.child.open();
  }

  async next(): Promise<Batch | null> {
    if (this.emitted) return null;
    this.emitted = true;
    const cap = this.plan.limit + this.plan.offset;
    if (this.plan.limit <= 0) return null;
    const state = new SyncTopNState(this.plan.orderBy, cap);
    for (;;) {
      const batch = await this.child.next();
      if (!batch) break;
      if (batch.rowCount === 0) continue;
      if (!this.hasSub) {
        state.feedBatch(batch, this.ctx);
      } else {
        for (const row of toRows(batch)) {
          const keys: SqlValue[] = new Array(this.plan.orderBy.length);
          for (let k = 0; k < this.plan.orderBy.length; k++) {
            keys[k] = await evalExprWithCache(this.plan.orderBy[k]!.expr, row, this.ctx, this.rt);
          }
          state.feedRow(row, keys);
        }
      }
    }
    const out = state.emitBatch(this.plan.offset, this.plan.schema.length);
    return out.rowCount === 0 ? null : out;
  }

  async close(): Promise<void> {
    await this.child.close();
  }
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
    private readonly rt: ExecRuntime,
  ) {
    this.ctx = makeCachedEvalContext(rt);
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
    const lv = await evalExprWithCache(this.limitExpr, [], this.ctx, this.rt);
    if (lv === null) {
      this.limitNum = -1;
    } else {
      const n = Number(castToInt64(lv));
      // SQLite: 負の LIMIT は上限なし
      this.limitNum = n < 0 ? -1 : n;
    }
    if (this.offsetExpr) {
      const ov = await evalExprWithCache(this.offsetExpr, [], this.ctx, this.rt);
      if (ov === null) {
        this.offsetNum = 0;
      } else {
        const n = Number(castToInt64(ov));
        this.offsetNum = n < 0 ? 0 : n;
      }
    } else {
      this.offsetNum = 0;
    }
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
  constructor(private readonly child: BatchOperator) {}

  async open(): Promise<void> {
    this.seen.clear();
    await this.child.open();
  }

  async next(): Promise<Batch | null> {
    for (;;) {
      const batch = await this.child.next();
      if (!batch) return null;
      if (batch.rowCount === 0) continue;
      const keep: number[] = [];
      const scratch: SqlValue[] = new Array(batch.columns.length);
      for (let r = 0; r < batch.rowCount; r++) {
        readRowInto(batch, r, scratch);
        const key = tupleHashKey(scratch);
        if (!this.seen.has(key)) {
          this.seen.add(key);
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

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "compound" }>,
    rt: ExecRuntime,
  ) {
    this.leftOp = buildOperator(plan.left, rt);
    this.rightOp = buildOperator(plan.right, rt);
  }

  async open(): Promise<void> {
    this.rows = null;
    this.cursor = 0;
    await this.leftOp.open();
    await this.rightOp.open();
  }

  private async drain(op: BatchOperator): Promise<SqlValue[][]> {
    const out: SqlValue[][] = [];
    for (;;) {
      const b = await op.next();
      if (!b) break;
      for (const r of toRows(b)) out.push(r);
    }
    return out;
  }

  async next(): Promise<Batch | null> {
    if (this.rows === null) {
      const leftRows = await this.drain(this.leftOp);
      const rightRows = await this.drain(this.rightOp);

      switch (this.plan.op) {
        case "UNION ALL":
          this.rows = [...leftRows, ...rightRows];
          break;
        case "UNION": {
          const seen = new Set<string>();
          const out: SqlValue[][] = [];
          for (const r of leftRows) {
            const k = tupleHashKey(r);
            if (!seen.has(k)) {
              seen.add(k);
              out.push(r);
            }
          }
          for (const r of rightRows) {
            const k = tupleHashKey(r);
            if (!seen.has(k)) {
              seen.add(k);
              out.push(r);
            }
          }
          this.rows = out;
          break;
        }
        case "INTERSECT": {
          const rightKeys = new Set<string>(rightRows.map((r) => tupleHashKey(r)));
          const emitted = new Set<string>();
          const out: SqlValue[][] = [];
          for (const r of leftRows) {
            const k = tupleHashKey(r);
            if (rightKeys.has(k) && !emitted.has(k)) {
              emitted.add(k);
              out.push(r);
            }
          }
          this.rows = out;
          break;
        }
        case "EXCEPT": {
          const rightKeys = new Set<string>(rightRows.map((r) => tupleHashKey(r)));
          const emitted = new Set<string>();
          const out: SqlValue[][] = [];
          for (const r of leftRows) {
            const k = tupleHashKey(r);
            if (!rightKeys.has(k) && !emitted.has(k)) {
              emitted.add(k);
              out.push(r);
            }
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

// ---- 演算子ツリービルダー ----

export function buildOperator(plan: PhysicalPlan, rt: ExecRuntime): BatchOperator {
  switch (plan.kind) {
    case "empty":
      return new EmptyOperator();
    case "values":
      return new ValuesOperator(plan, rt);
    case "table_scan":
      return new TableScanOperator(plan, rt);
    case "index_scan":
      return new IndexScanOperator(plan, rt);
    case "index_lookup":
      return new IndexLookupOperator(plan, rt);
    case "coprocessor_scan":
      return new CoprocessorScanOperator(plan, rt);
    case "filter":
      return new FilterOperator(buildOperator(plan.input, rt), plan.predicate, rt);
    case "project":
      return new ProjectOperator(buildOperator(plan.input, rt), plan.exprs, rt);
    case "hash_join":
      return new HashJoinOperator(plan, rt);
    case "nested_loop_join":
      return new NestedLoopJoinOperator(plan, rt);
    case "hash_agg":
      return new HashAggOperator(plan, rt);
    case "sort":
      return new SortOperator(buildOperator(plan.input, rt), plan.orderBy, rt);
    case "top_n":
      return new TopNOperator(buildOperator(plan.input, rt), plan, rt);
    case "limit":
      return new LimitOperator(buildOperator(plan.input, rt), plan.limit, plan.offset, rt);
    case "distinct":
      return new DistinctOperator(buildOperator(plan.input, rt));
    case "compound":
      return new CompoundOperator(plan, rt);
  }
}

export { compareValues, emptyBatch };
