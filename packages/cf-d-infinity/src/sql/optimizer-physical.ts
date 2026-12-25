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
 * `TopN` の第 1 ORDER BY キーが FTS5 の `bm25()` / `rank` 列を指すとき、`fts_scan` まで押し下げて
 * スコア順ストリーム化 (`scoreOrder`) と `exact-point IndexLookupJoin` の外側順保持を有効にする。
 */
function tryPushFtsScoreOrder(
  plan: PhysicalPlan,
  colIdx: number,
  order: {
    readonly dir: OrderByItem["dir"];
    readonly collation: Collation;
    readonly nulls?: OrderByItem["nulls"];
    readonly topKHint: number;
  },
): PhysicalPlan | null {
  switch (plan.kind) {
    case "fts_scan": {
      if (plan.matches.length === 0) return null;
      const spec = plan.columns[colIdx];
      if (!spec?.ftsScore) return null;
      return {
        ...plan,
        scoreOrder: {
          scoreColIdx: colIdx,
          dir: order.dir,
          collation: order.collation,
          ...(order.nulls !== undefined ? { nulls: order.nulls } : {}),
          topKHint: order.topKHint,
        },
      };
    }
    case "filter": {
      const inner = tryPushFtsScoreOrder(plan.input, colIdx, order);
      return inner ? { ...plan, input: inner } : null;
    }
    case "project": {
      const expr = plan.exprs[colIdx];
      if (!expr || expr.kind !== "col" || (expr.outerDepth ?? 0) !== 0) return null;
      const inner = tryPushFtsScoreOrder(plan.input, expr.index, order);
      return inner ? { ...plan, input: inner } : null;
    }
    case "index_lookup_join": {
      if (!plan.target.isExactPoint || colIdx >= plan.left.schema.length) return null;
      const inner = tryPushFtsScoreOrder(plan.left, colIdx, order);
      return inner ? { ...plan, left: inner, preserveOuterOrder: true } : null;
    }
    default:
      return null;
  }
}

/**
 * `TopN` の第 1 ORDER BY キーが索引走査 (`index_lookup` / `index_scan` / `coprocessor_scan(index_covering)`)
 * の単調キー順と一致するとき、走査方向 (`reverse`) と読取上限ヒントを押し下げて `O(limit + offset)` 早期打切りを有効化する。
 * 区間は昇順で互いに素 (`normalizeSpans`) なので、`IN` で複数に分かれていても、つなげて読めば索引順のままである。
 */
function tryPushIndexOrderToScan(
  plan: PhysicalPlan,
  colIdx: number,
  order: {
    readonly dir: OrderByItem["dir"];
    readonly collation: Collation;
    readonly nulls?: OrderByItem["nulls"];
    readonly topKHint: number;
    readonly singleOrderKey: boolean;
  },
  hasFilterAbove = false,
): { readonly plan: PhysicalPlan; readonly reverse: boolean } | null {
  // Memcomparable キー符号化は ASC で NULL 先頭 (`0x00`)、DESC (または reverse) で NULL 末尾になる (SQLite 既定と同一)。
  if (order.dir === "ASC" && order.nulls === "LAST") return null;
  if (order.dir === "DESC" && order.nulls === "FIRST") return null;

  switch (plan.kind) {
    case "filter": {
      const inner = tryPushIndexOrderToScan(plan.input, colIdx, order, true);
      return inner ? { plan: { ...plan, input: inner.plan }, reverse: inner.reverse } : null;
    }
    case "project": {
      const expr = plan.exprs[colIdx];
      if (!expr || expr.kind !== "col" || (expr.outerDepth ?? 0) !== 0) return null;
      const inner = tryPushIndexOrderToScan(plan.input, expr.index, order, hasFilterAbove);
      return inner ? { plan: { ...plan, input: inner.plan }, reverse: inner.reverse } : null;
    }
    case "index_scan": {
      const outSrc = plan.outputMap[colIdx];
      if (outSrc?.source !== "index_value") return null;
      const targetSlot = plan.index.keyColumns[outSrc.index]?.slotIndex;
      if (targetSlot === undefined || targetSlot < 0) return null;
      const singlePrefix = plan.singleValuePrefixCols ?? 0;
      const maxK = Math.min(singlePrefix, plan.index.keyColumns.length - 1);
      for (let k = plan.index.kind === "local" ? 1 : 0; k <= maxK; k++) {
        const keySpec = plan.index.keyColumns[k]!;
        if (keySpec.slotIndex === targetSlot && keySpec.collation === order.collation) {
          const wantReverse = order.dir !== keySpec.dir;
          return { plan: { ...plan, reverse: wantReverse }, reverse: wantReverse };
        }
      }
      return null;
    }
    case "index_lookup": {
      if (plan.pointKeys && plan.pointKeys.length > 0) return null;
      const targetSlot = plan.outputSlots[colIdx];
      if (targetSlot === undefined || targetSlot < 0) return null;
      const singlePrefix = plan.singleValuePrefixCols ?? 0;
      const maxK = Math.min(singlePrefix, plan.index.keyColumns.length - 1);
      for (let k = plan.index.kind === "local" ? 1 : 0; k <= maxK; k++) {
        const keySpec = plan.index.keyColumns[k]!;
        if (keySpec.slotIndex === targetSlot && keySpec.collation === order.collation) {
          const wantReverse = order.dir !== keySpec.dir;
          const canExactLimit =
            order.singleOrderKey && !hasFilterAbove && plan.residualFilter === undefined;
          return {
            plan: {
              ...plan,
              reverse: wantReverse,
              topKHint: order.topKHint,
              ...(canExactLimit ? { exactLimit: order.topKHint } : {}),
            },
            reverse: wantReverse,
          };
        }
      }
      return null;
    }
    case "coprocessor_scan": {
      if (
        plan.coprocessorPlan.scanKind !== "index_covering" ||
        plan.coprocessorPlan.partialAgg !== undefined ||
        plan.coprocessorPlan.topN !== undefined ||
        plan.coprocessorPlan.limit !== undefined
      ) {
        return null;
      }
      const fbRes = tryPushIndexOrderToScan(
        plan.fallbackPlan,
        colIdx,
        order,
        hasFilterAbove || plan.coprocessorPlan.filter !== undefined,
      );
      if (!fbRes) return null;
      return {
        plan: {
          ...plan,
          coprocessorPlan: { ...plan.coprocessorPlan, reverse: fbRes.reverse },
          fallbackPlan: fbRes.plan,
        },
        reverse: fbRes.reverse,
      };
    }
    default:
      return null;
  }
}

/**
 * IndexLookupJoin の外側として選択的・有界とみなせる物理計画か判定する。
 * 非選択的な残余フィルタだけの全表走査 (例: `WHERE deleted_at IS NULL` で索引なし・上位 LIMIT なし) では
 * 過剰発火させず、PK/索引スパン絞り込み済み・FTS・定数有界入力・LIMIT/TopN 付きに限定する。
 */
function isSelectiveOuter(physical: PhysicalPlan): boolean {
  switch (physical.kind) {
    case "empty":
    case "values":
    case "fts_scan":
    case "index_lookup":
    case "index_lookup_join":
    case "limit":
    case "top_n":
      return true;
    case "table_scan":
    case "index_scan":
      return physical.narrowed === true;
    case "coprocessor_scan": {
      const cp = physical.coprocessorPlan;
      if (cp.limit !== undefined || cp.topN !== undefined) return true;
      return isSelectiveOuter(physical.fallbackPlan);
    }
    case "project":
    case "filter":
    case "sort":
    case "distinct":
      return isSelectiveOuter(physical.input);
    case "hash_join":
      return (
        isSelectiveOuter(physical.left) ||
        (physical.joinType === "INNER" && isSelectiveOuter(physical.right))
      );
    // 集約と窓は、入力より多くの行を出さない。GROUP BY のない集約は、いつも 1 行。
    case "hash_agg":
      return !physical.hasGroupBy || isSelectiveOuter(physical.input);
    case "window":
      return isSelectiveOuter(physical.input);
    case "compound":
      return isSelectiveOuter(physical.left) && (physical.op === "INTERSECT" || physical.op === "EXCEPT" || isSelectiveOuter(physical.right));
    case "nested_loop_join":
      return false;
  }
}

/** 右がベース表の走査で、結合の鍵から主キーか索引を引けるなら、その行だけを読む IndexLookupJoin にする。 */
function lookupRightScan(
  scan: LogicalPlan,
  right: PhysicalPlan,
  physExpr: (e: BoundExpr) => BoundExpr,
  join: Omit<Extract<PhysicalPlan, { kind: "index_lookup_join" }>, "kind" | "target" | "rightResidualFilter" | "rightFallback">,
): PhysicalPlan | null {
  if (scan.kind !== "scan" || isFtsLogicalScan(scan) || right.kind === "empty") return null;
  const target = selectLookupAccessForJoin(scan, join.rightKeys, join.keyCollations, join.keyAffinities);
  if (!target) return null;
  const rightRes = combineConjuncts(scan.predicates);
  return {
    kind: "index_lookup_join",
    target,
    rightResidualFilter: rightRes ? physExpr(rightRes) : undefined,
    rightFallback: right,
    ...join,
  };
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

function lowerToPhysical(plan: LogicalPlan, opts: OptimizeOptions, underLimit = false): PhysicalPlan {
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
      const input = lowerToPhysical(plan.input, opts, underLimit);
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
      const input = lowerToPhysical(plan.input, opts, underLimit);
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
      const left = lowerToPhysical(plan.left, opts, false);
      const right = lowerToPhysical(plan.right, opts, false);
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
          const tryLookupRight = (): PhysicalPlan | null =>
            lookupRightScan(plan.right, right, physExpr, {
              joinType: plan.joinType as "INNER" | "LEFT",
              left,
              leftKeys,
              rightKeys,
              keyCollations,
              keyAffinities,
              residualCondition: combineConjuncts(residuals),
              schema: plan.schema,
            });
          const tryLookupLeftSwapped = (): PhysicalPlan | null => {
            if (
              plan.joinType !== "INNER" ||
              plan.left.kind !== "scan" ||
              isFtsLogicalScan(plan.left) ||
              left.kind === "empty"
            ) {
              return null;
            }
            const swappedAffinities = keyAffinities.map((a) => ({ left: a.right, right: a.left }));
            const target = selectLookupAccessForJoin(plan.left, leftKeys, keyCollations, swappedAffinities);
            if (!target) return null;
            const rightWidth = right.schema.length;
            const leftRes = combineConjuncts(plan.left.predicates);
            const swappedResiduals = residuals.map((r) =>
              remapExprCols(r, (i) => (i < leftWidth ? i + rightWidth : i - leftWidth)),
            );
            const lookupJoin: PhysicalPlan = {
              kind: "index_lookup_join",
              joinType: "INNER",
              left: right,
              target,
              rightResidualFilter: leftRes ? physExpr(leftRes) : undefined,
              rightFallback: left,
              leftKeys: rightKeys,
              rightKeys: leftKeys,
              keyCollations,
              keyAffinities: swappedAffinities,
              residualCondition: combineConjuncts(swappedResiduals),
              schema: [...right.schema, ...left.schema],
            };
            // 元の列順 `[leftCols, rightCols]` を射影で復元する。
            const restoreExprs: BoundExpr[] = [
              ...left.schema.map(
                (col, i): BoundExpr => ({
                  kind: "col",
                  index: rightWidth + i,
                  affinity: col.affinity,
                  collation: col.collation,
                  name: col.name,
                }),
              ),
              ...right.schema.map(
                (col, i): BoundExpr => ({
                  kind: "col",
                  index: i,
                  affinity: col.affinity,
                  collation: col.collation,
                  name: col.name,
                }),
              ),
            ];
            return { kind: "project", input: lookupJoin, exprs: restoreExprs, schema: plan.schema };
          };

          const leftSelective = isSelectiveOuter(left);
          const rightSelective = isSelectiveOuter(right);
          // 1) 真に選択的な側を優先して外側にする (上位 LIMIT がある場合も非選択左より選択右を優先)。
          if (leftSelective) {
            const p = tryLookupRight();
            if (p) return p;
          }
          if (rightSelective) {
            const p = tryLookupLeftSwapped();
            if (p) return p;
          }
          // 2) どちらも非選択でも上位に有界 LIMIT があれば早期終了のため IndexLookupJoin を試す。
          if (underLimit) {
            const p = tryLookupRight() ?? tryLookupLeftSwapped();
            if (p) return p;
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

        const primary = orderBy[0];
        const primaryColOrder =
          primary && primary.expr.kind === "col" && (primary.expr.outerDepth ?? 0) === 0
            ? {
                colIdx: primary.expr.index,
                dir: primary.dir,
                collation: primary.collation,
                nulls: primary.nulls,
                topKHint: limitNum + offsetNum,
                singleOrderKey: orderBy.length === 1,
              }
            : null;

        if (
          sortChild.kind === "coprocessor_scan" &&
          !sortChild.coprocessorPlan.partialAgg &&
          !sortChild.coprocessorPlan.topN &&
          sortChild.coprocessorPlan.limit === undefined &&
          orderBy.every((o) => canPushExprToCoprocessor(o.expr))
        ) {
          const regionCap = limitNum + offsetNum;
          const idxOriented = primaryColOrder
            ? tryPushIndexOrderToScan(sortChild, primaryColOrder.colIdx, primaryColOrder)
            : null;
          const baseCopro = (idxOriented?.plan ?? sortChild) as Extract<
            PhysicalPlan,
            { kind: "coprocessor_scan" }
          >;
          const presorted = idxOriented !== null;
          const pushed: PhysicalPlan = {
            ...baseCopro,
            coprocessorPlan: {
              ...baseCopro.coprocessorPlan,
              topN: {
                orderBy,
                limit: regionCap,
                ...(presorted ? { primaryKeyPresorted: true } : {}),
              },
            },
            fallbackPlan: baseCopro.fallbackPlan,
          };
          return {
            kind: "top_n",
            input: pushed,
            orderBy,
            limit: limitNum,
            offset: offsetNum,
            ...(presorted ? { primaryKeyPresorted: true } : {}),
            schema: plan.schema,
          };
        }

        if (primaryColOrder) {
          const ftsPushed = tryPushFtsScoreOrder(sortChild, primaryColOrder.colIdx, {
            dir: primaryColOrder.dir,
            collation: primaryColOrder.collation,
            nulls: primaryColOrder.nulls,
            topKHint: primaryColOrder.topKHint,
          });
          if (ftsPushed) {
            return {
              kind: "top_n",
              input: ftsPushed,
              orderBy,
              limit: limitNum,
              offset: offsetNum,
              primaryKeyPresorted: true,
              schema: plan.schema,
            };
          }
          const idxPushed = tryPushIndexOrderToScan(
            sortChild,
            primaryColOrder.colIdx,
            primaryColOrder,
          );
          if (idxPushed) {
            return {
              kind: "top_n",
              input: idxPushed.plan,
              orderBy,
              limit: limitNum,
              offset: offsetNum,
              primaryKeyPresorted: true,
              schema: plan.schema,
            };
          }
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

      const hasBoundedLimit =
        limitExpr.kind === "literal" &&
        limitExpr.value !== null &&
        limitExpr.value.tag === "int" &&
        limitExpr.value.value >= 0n &&
        limitExpr.value.value <= 1_000_000n;
      const input = lowerToPhysical(plan.input, opts, hasBoundedLimit);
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
      return lowerToPhysical(plan.input, opts, underLimit);

    case "semi_join": {
      const { joinType, leftKeys, rightKeys, keyCollations, keyAffinities, schema } = plan;
      const left = lowerToPhysical(plan.left, opts);
      const right = lowerToPhysical(plan.right, opts);
      const residualCondition = plan.residual ? physExpr(plan.residual) : undefined;
      const keys = { left, leftKeys, rightKeys, keyCollations, keyAffinities, residualCondition, schema };
      // 外側が絞れているか、上位の LIMIT で早く止まるなら、内側は要る行だけを索引で引く (INNER / LEFT と同じ判断)。
      if (!disable && joinType !== "ANTI_NULL_AWARE" && (underLimit || isSelectiveOuter(left))) {
        const lookup = lookupRightScan(plan.right, right, physExpr, { ...keys, joinType });
        if (lookup) return lookup;
      }
      return { kind: "hash_join", joinType, lazyBuild: true, right, ...keys };
    }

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
