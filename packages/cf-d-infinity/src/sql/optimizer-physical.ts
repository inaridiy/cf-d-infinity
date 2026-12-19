// 最適化器の Pass 5: 物理計画の生成。Coprocessor 押し下げ・2 段階 Partial/Final 集約分割・HashJoin 選択・
// TopN 融合を行い、走査は `optimizer-spans.ts` の索引選択に任せる。論理パスを掛けてから物理化する入口
// `optimizeAndPlan` もここに置く (式内のサブクエリを物理化するときに再帰で呼ぶため)。
//
// `disableOptimizations: true` を渡すと全パスを無効化し、全表走査 + NestedLoopJoin の素朴な物理計画を
// 出力する (最適化等価性テストでオラクル突合に使う)。

import type { ColumnType } from "../batch";
import type { Affinity, Collation } from "../value";
import {
  collectColRefs,
  exprAffinity,
  exprContainsSubquery,
  exprHasOuterRef,
  isDecomposableAgg,
  mapExpr,
  remapExprCols,
  resolveComparisonCollation,
  type BoundAggCall,
  type BoundExpr,
} from "./expr";
import {
  mapWindowCallExprs,
  type LogicalPlan,
  type OrderByItem,
  type OutputColumn,
  type PhysicalPlan,
  type V2CoprocessorPlan,
} from "./plan";
import {
  combineConjuncts,
  isPushableSimplePred,
  optimizeLogicalPlan,
  splitConjuncts,
  type OptimizeOptions,
} from "./optimizer-logical";
import { selectAccessPathForScan, selectLookupAccessForJoin } from "./optimizer-spans";

// ---- Pass 5: 物理プラン生成 + HashJoin + TopN 融合 + Coprocessor 押し下げ ----

function columnTypesForSchema(schema: readonly OutputColumn[]): ColumnType[] {
  return schema.map(() => "mixed");
}

function isFtsLogicalScan(scan: Extract<LogicalPlan, { kind: "scan" }>): boolean {
  return (scan.ftsMatches && scan.ftsMatches.length > 0) || scan.columns.some((c) => c.ftsScore !== undefined);
}

/**
 * IndexLookupJoin の外側 (左) として選択的・有界とみなせるか判定する。
 * 無条件の全表走査 × 全表走査は従来の HashJoin を保つ (全行に対する索引引き増幅を防ぐ)。
 */
function isSelectiveOuter(logical: LogicalPlan, physical: PhysicalPlan): boolean {
  if (
    physical.kind === "index_lookup_join" ||
    physical.kind === "fts_scan" ||
    physical.kind === "empty" ||
    physical.kind === "values"
  ) {
    return true;
  }
  switch (logical.kind) {
    case "empty":
    case "values":
    case "filter":
    case "limit":
    case "semi_join":
      return true;
    case "scan":
      return isFtsLogicalScan(logical) || logical.predicates.length > 0;
    case "project":
    case "sort":
    case "distinct": {
      const inner = "input" in physical ? physical.input : physical;
      return isSelectiveOuter(logical.input, inner);
    }
    case "subquery_scan":
      return isSelectiveOuter(logical.input, physical);
    case "join":
      return (
        logical.condition !== undefined &&
        (isSelectiveOuter(logical.left, physical.kind === "hash_join" ? physical.left : physical) ||
          (logical.joinType !== "LEFT" &&
            isSelectiveOuter(logical.right, physical.kind === "hash_join" ? physical.right : physical)))
      );
    case "aggregate":
    case "window":
    case "compound":
      return false;
  }
}

function canPushExprToCoprocessor(expr: BoundExpr): boolean {
  return !exprContainsSubquery(expr) && !exprHasOuterRef(expr);
}

function wrapInCoprocessorIfEligible(
  scan: Extract<PhysicalPlan, { kind: "table_scan" | "index_scan" }>,
  opts: OptimizeOptions,
): PhysicalPlan {
  if (opts.disableOptimizations) return scan;
  if (scan.residualFilter && !canPushExprToCoprocessor(scan.residualFilter)) {
    return scan;
  }

  const coproPlan: V2CoprocessorPlan =
    scan.kind === "table_scan"
      ? {
          kind: "v2_scan",
          outputTypes: columnTypesForSchema(scan.schema),
          scanKind: "table",
          table: scan.table,
          exactHeaderMatched: scan.exactHeaderMatched,
          outputSlots: scan.outputSlots,
          filter: scan.residualFilter,
          maxMemoryBytes: opts.maxMemoryBytes,
          params: opts.params ?? [],
          nowMs: opts.nowMs,
        }
      : {
          kind: "v2_scan",
          outputTypes: columnTypesForSchema(scan.schema),
          scanKind: "index_covering",
          table: scan.table,
          index: scan.index,
          exactHeaderMatched: scan.exactHeaderMatched,
          outputSlots: [],
          indexOutputMap: scan.outputMap,
          reverse: scan.reverse,
          filter: scan.residualFilter,
          maxMemoryBytes: opts.maxMemoryBytes,
          params: opts.params ?? [],
          nowMs: opts.nowMs,
        };

  return {
    kind: "coprocessor_scan",
    spans: scan.spans,
    coprocessorPlan: coproPlan,
    fallbackPlan: scan,
    schema: scan.schema,
  };
}

/** 式内のサブクエリに対しても物理計画を添付する (単一汎用ビジタ `mapExpr` 経由)。 */
function attachPhysicalSubqueries(expr: BoundExpr, opts: OptimizeOptions): BoundExpr {
  return mapExpr(expr, (e) => {
    if (e.kind === "scalar_subquery" || e.kind === "exists_subquery" || e.kind === "in_subquery") {
      return { ...e, physical: optimizeAndPlan(e.query, opts) };
    }
    return e;
  });
}

function lowerToPhysical(plan: LogicalPlan, opts: OptimizeOptions): PhysicalPlan {
  const disable = Boolean(opts.disableOptimizations);
  const physExpr = (e: BoundExpr) => attachPhysicalSubqueries(e, opts);

  switch (plan.kind) {
    case "empty":
      return { kind: "empty", schema: plan.schema };

    case "values":
      return {
        kind: "values",
        rows: plan.rows.map((r) => r.map(physExpr)),
        schema: plan.schema,
      };

    case "scan": {
      if ((plan.ftsMatches && plan.ftsMatches.length > 0) || plan.columns.some((c) => c.ftsScore !== undefined)) {
        const residual = combineConjuncts(plan.predicates);
        return {
          kind: "fts_scan",
          table: plan.table,
          columns: plan.columns,
          matches: plan.ftsMatches ?? [],
          residualFilter: residual ? physExpr(residual) : undefined,
          schema: plan.schema,
        };
      }
      const access = selectAccessPathForScan(plan, disable);
      if (access.kind === "table_scan" || access.kind === "index_scan") {
        const withSub: typeof access = {
          ...access,
          residualFilter: access.residualFilter ? physExpr(access.residualFilter) : undefined,
        };
        return wrapInCoprocessorIfEligible(withSub, opts);
      }
      if (access.kind === "index_lookup") {
        return {
          ...access,
          residualFilter: access.residualFilter ? physExpr(access.residualFilter) : undefined,
        };
      }
      return access;
    }

    case "filter": {
      const input = lowerToPhysical(plan.input, opts);
      const pred = physExpr(plan.predicate);
      if (
        !disable &&
        input.kind === "coprocessor_scan" &&
        !input.coprocessorPlan.project &&
        !input.coprocessorPlan.partialAgg &&
        !input.coprocessorPlan.topN &&
        input.coprocessorPlan.limit === undefined &&
        canPushExprToCoprocessor(pred)
      ) {
        const mergedFilter = combineConjuncts(
          input.coprocessorPlan.filter ? [input.coprocessorPlan.filter, pred] : [pred],
        )!;
        return {
          ...input,
          coprocessorPlan: { ...input.coprocessorPlan, filter: mergedFilter },
          fallbackPlan: { kind: "filter", input: input.fallbackPlan, predicate: pred, schema: plan.schema },
        };
      }
      return { kind: "filter", input, predicate: pred, schema: plan.schema };
    }

    case "project": {
      const input = lowerToPhysical(plan.input, opts);
      const exprs = plan.exprs.map(physExpr);
      if (
        !disable &&
        input.kind === "coprocessor_scan" &&
        !input.coprocessorPlan.project &&
        !input.coprocessorPlan.partialAgg &&
        !input.coprocessorPlan.topN &&
        input.coprocessorPlan.limit === undefined &&
        exprs.every(canPushExprToCoprocessor)
      ) {
        return {
          ...input,
          coprocessorPlan: {
            ...input.coprocessorPlan,
            project: exprs,
            outputTypes: columnTypesForSchema(plan.schema),
          },
          fallbackPlan: { kind: "project", input: input.fallbackPlan, exprs, schema: plan.schema },
          schema: plan.schema,
        };
      }
      return { kind: "project", input, exprs, schema: plan.schema };
    }

    case "join": {
      const left = lowerToPhysical(plan.left, opts);
      const right = lowerToPhysical(plan.right, opts);
      const cond = plan.condition ? physExpr(plan.condition) : undefined;

      if (!disable && cond && (plan.joinType === "INNER" || plan.joinType === "LEFT")) {
        const leftWidth = left.schema.length;
        const leftKeys: BoundExpr[] = [];
        const rightKeys: BoundExpr[] = [];
        const keyCollations: Collation[] = [];
        const keyAffinities: { left: Affinity | null; right: Affinity | null }[] = [];
        const residuals: BoundExpr[] = [];

        for (const c of splitConjuncts(cond)) {
          if (c.kind === "binary" && c.op === "=" && isPushableSimplePred(c)) {
            const lRefs = new Set<number>();
            const rRefs = new Set<number>();
            collectColRefs(c.left, lRefs);
            collectColRefs(c.right, rRefs);
            const lInLeft = lRefs.size > 0 && [...lRefs].every((i) => i < leftWidth);
            const lInRight = lRefs.size > 0 && [...lRefs].every((i) => i >= leftWidth);
            const rInLeft = rRefs.size > 0 && [...rRefs].every((i) => i < leftWidth);
            const rInRight = rRefs.size > 0 && [...rRefs].every((i) => i >= leftWidth);

            if (lInLeft && rInRight) {
              leftKeys.push(c.left);
              rightKeys.push(remapExprCols(c.right, (i) => i - leftWidth));
              keyCollations.push(resolveComparisonCollation(c.left, c.right));
              keyAffinities.push({ left: exprAffinity(c.left), right: exprAffinity(c.right) });
              continue;
            }
            if (lInRight && rInLeft) {
              leftKeys.push(c.right);
              rightKeys.push(remapExprCols(c.left, (i) => i - leftWidth));
              // 照合は書かれた向きのまま決める (左の列が優先、SQLite 7.2)。鍵の左右を入れ替えても変えない。
              keyCollations.push(resolveComparisonCollation(c.left, c.right));
              keyAffinities.push({ left: exprAffinity(c.right), right: exprAffinity(c.left) });
              continue;
            }
          }
          residuals.push(c);
        }

        if (leftKeys.length > 0) {
          // 右側が通常ベース表スキャンで左が選択的かつ右側 PK/公開非部分索引の先頭を安全に引けるなら、
          // 右表全件のハッシュ構築を避けて IndexLookupJoin を選ぶ (DINF-R1)。
          if (
            plan.right.kind === "scan" &&
            !isFtsLogicalScan(plan.right) &&
            right.kind !== "empty" &&
            isSelectiveOuter(plan.left, left)
          ) {
            const target = selectLookupAccessForJoin(plan.right, rightKeys, keyCollations, keyAffinities);
            if (target) {
              const rightRes = combineConjuncts(plan.right.predicates);
              return {
                kind: "index_lookup_join",
                joinType: plan.joinType,
                left,
                target,
                rightResidualFilter: rightRes ? physExpr(rightRes) : undefined,
                rightFallback: right,
                leftKeys,
                rightKeys,
                keyCollations,
                keyAffinities,
                residualCondition: combineConjuncts(residuals),
                schema: plan.schema,
              };
            }
          }
          return {
            kind: "hash_join",
            joinType: plan.joinType,
            // INNER / LEFT でも左が空なら右を一切構築・走査しない (DINF-R1)。
            lazyBuild: true,
            left,
            right,
            leftKeys,
            rightKeys,
            keyCollations,
            keyAffinities,
            residualCondition: combineConjuncts(residuals),
            schema: plan.schema,
          };
        }
      }

      return {
        kind: "nested_loop_join",
        joinType: plan.joinType,
        left,
        right,
        condition: cond,
        schema: plan.schema,
      };
    }

    case "aggregate": {
      const input = lowerToPhysical(plan.input, opts);
      const groupBy = plan.groupBy.map(physExpr);
      const aggregates: BoundAggCall[] = plan.aggregates.map((a) => ({
        ...a,
        args: a.args.map(physExpr),
        filter: a.filter ? physExpr(a.filter) : undefined,
      }));
      const bareExprs = plan.bareExprs.map(physExpr);

      // 2 段階 Partial/Final 集約の Coprocessor 押し下げ判定
      // 裸列 (単一 MIN/MAX の勝者行など) も Partial->Final 間で伝播できるため押し下げ可能。
      const canPushPartialAgg =
        !disable &&
        input.kind === "coprocessor_scan" &&
        !input.coprocessorPlan.partialAgg &&
        !input.coprocessorPlan.topN &&
        input.coprocessorPlan.limit === undefined &&
        bareExprs.every(canPushExprToCoprocessor) &&
        groupBy.every(canPushExprToCoprocessor) &&
        aggregates.every(
          (a) =>
            isDecomposableAgg(a) &&
            a.args.every(canPushExprToCoprocessor) &&
            (a.filter === undefined || canPushExprToCoprocessor(a.filter)),
        );

      if (canPushPartialAgg) {
        const partialSchema: readonly OutputColumn[] = plan.schema;
        const partialCopro: PhysicalPlan = {
          kind: "coprocessor_scan",
          spans: input.spans,
          coprocessorPlan: {
            ...input.coprocessorPlan,
            partialAgg: {
              groupBy,
              groupCollations: plan.groupCollations,
              aggregates,
              bareExprs,
              hasGroupBy: plan.hasGroupBy,
            },
            outputTypes: columnTypesForSchema(partialSchema),
          },
          fallbackPlan: input.fallbackPlan,
          schema: partialSchema,
        };
        return {
          kind: "hash_agg",
          input: partialCopro,
          groupBy,
          groupCollations: plan.groupCollations,
          aggregates,
          bareExprs,
          hasGroupBy: plan.hasGroupBy,
          mode: "final",
          schema: plan.schema,
        };
      }

      return {
        kind: "hash_agg",
        input,
        groupBy,
        groupCollations: plan.groupCollations,
        aggregates,
        bareExprs,
        hasGroupBy: plan.hasGroupBy,
        mode: "full",
        schema: plan.schema,
      };
    }

    case "sort": {
      const input = lowerToPhysical(plan.input, opts);
      const orderBy: OrderByItem[] = plan.orderBy.map((o) => ({ ...o, expr: physExpr(o.expr) }));
      return { kind: "sort", input, orderBy, schema: plan.schema };
    }

    case "limit": {
      const limitExpr = physExpr(plan.limit);
      const offsetExpr = plan.offset ? physExpr(plan.offset) : undefined;

      // Sort + 定数非負 Limit/Offset -> TopN 融合 (+ 可能なら Coprocessor へ局所 TopN 押し下げ)
      if (
        !disable &&
        plan.input.kind === "sort" &&
        limitExpr.kind === "literal" &&
        limitExpr.value !== null &&
        limitExpr.value.tag === "int" &&
        limitExpr.value.value >= 0n &&
        limitExpr.value.value <= 1_000_000n &&
        (offsetExpr === undefined ||
          (offsetExpr.kind === "literal" &&
            offsetExpr.value !== null &&
            offsetExpr.value.tag === "int" &&
            offsetExpr.value.value >= 0n &&
            offsetExpr.value.value <= 1_000_000n))
      ) {
        const limitNum = Number(limitExpr.value.value);
        const offsetNum =
          offsetExpr && offsetExpr.kind === "literal" && offsetExpr.value?.tag === "int"
            ? Number(offsetExpr.value.value)
            : 0;
        const sortChild = lowerToPhysical(plan.input.input, opts);
        const orderBy: OrderByItem[] = plan.input.orderBy.map((o) => ({
          ...o,
          expr: physExpr(o.expr),
        }));

        if (
          sortChild.kind === "coprocessor_scan" &&
          !sortChild.coprocessorPlan.partialAgg &&
          !sortChild.coprocessorPlan.topN &&
          sortChild.coprocessorPlan.limit === undefined &&
          orderBy.every((o) => canPushExprToCoprocessor(o.expr))
        ) {
          const regionCap = limitNum + offsetNum;
          const pushed: PhysicalPlan = {
            ...sortChild,
            coprocessorPlan: {
              ...sortChild.coprocessorPlan,
              topN: { orderBy, limit: regionCap },
            },
            fallbackPlan: sortChild.fallbackPlan,
          };
          return {
            kind: "top_n",
            input: pushed,
            orderBy,
            limit: limitNum,
            offset: offsetNum,
            schema: plan.schema,
          };
        }

        return {
          kind: "top_n",
          input: sortChild,
          orderBy,
          limit: limitNum,
          offset: offsetNum,
          schema: plan.schema,
        };
      }

      const input = lowerToPhysical(plan.input, opts);
      // 単純定数 LIMIT (+ OFFSET) は各 Region Coprocessor にも上限を押し下げ、余分な走査を省く。
      if (
        !disable &&
        input.kind === "coprocessor_scan" &&
        !input.coprocessorPlan.partialAgg &&
        !input.coprocessorPlan.topN &&
        input.coprocessorPlan.limit === undefined &&
        limitExpr.kind === "literal" &&
        limitExpr.value !== null &&
        limitExpr.value.tag === "int" &&
        limitExpr.value.value >= 0n &&
        limitExpr.value.value <= 1_000_000n &&
        (offsetExpr === undefined ||
          (offsetExpr.kind === "literal" &&
            offsetExpr.value !== null &&
            offsetExpr.value.tag === "int" &&
            offsetExpr.value.value >= 0n &&
            offsetExpr.value.value <= 1_000_000n))
      ) {
        const limitNum = Number(limitExpr.value.value);
        const offsetNum =
          offsetExpr && offsetExpr.kind === "literal" && offsetExpr.value?.tag === "int"
            ? Number(offsetExpr.value.value)
            : 0;
        const pushed: PhysicalPlan = {
          ...input,
          coprocessorPlan: {
            ...input.coprocessorPlan,
            limit: limitNum + offsetNum,
          },
        };
        return {
          kind: "limit",
          input: pushed,
          limit: limitExpr,
          offset: offsetExpr,
          schema: plan.schema,
        };
      }
      return {
        kind: "limit",
        input,
        limit: limitExpr,
        offset: offsetExpr,
        schema: plan.schema,
      };
    }

    case "distinct":
      return {
        kind: "distinct",
        input: lowerToPhysical(plan.input, opts),
        ...(plan.keyCount !== undefined ? { keyCount: plan.keyCount } : {}),
        schema: plan.schema,
      };

    case "compound":
      return {
        kind: "compound",
        op: plan.op,
        left: lowerToPhysical(plan.left, opts),
        right: lowerToPhysical(plan.right, opts),
        schema: plan.schema,
      };

    case "subquery_scan":
      return lowerToPhysical(plan.input, opts);

    case "semi_join":
      return {
        kind: "hash_join",
        joinType: plan.joinType,
        lazyBuild: true,
        left: lowerToPhysical(plan.left, opts),
        right: lowerToPhysical(plan.right, opts),
        leftKeys: plan.leftKeys,
        rightKeys: plan.rightKeys,
        keyCollations: plan.keyCollations,
        keyAffinities: plan.keyAffinities,
        residualCondition: plan.residual ? physExpr(plan.residual) : undefined,
        schema: plan.schema,
      };

    case "window":
      return {
        kind: "window",
        input: lowerToPhysical(plan.input, opts),
        calls: plan.calls.map((c) => mapWindowCallExprs(c, physExpr)),
        schema: plan.schema,
      };
  }
}

/** 論理計画を最適化し、実行可能な PhysicalPlan を生成する。 */
export function optimizeAndPlan(
  plan: LogicalPlan,
  opts: OptimizeOptions = {},
): PhysicalPlan {
  const optimized = optimizeLogicalPlan(plan, opts);
  return lowerToPhysical(optimized, opts);
}
