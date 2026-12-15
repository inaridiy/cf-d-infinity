// モジュール式ルールベース最適化器 & 物理プランナ。
//
// 5 つの独立な純粋変換パスで構成する:
//   1. 定数畳み込み & 簡約 (Constant Folding & Simplification)
//   2. 述語押し下げ (Predicate Pushdown — LEFT JOIN の NULL 補完意味論を厳密保存)
//   3. 列プルーニング (Column Pruning — 相関サブクエリの外側参照を破壊しない)
//   4. Memcomparable 索引選択 & 厳密 KeySpan 範囲抽出 (Carbon Gate ASC/DESC NULL・接頭辞上限規則準拠)
//   5. Coprocessor 押し下げ・2 段階 Partial/Final 集約分割・HashJoin 選択・TopN 融合
//
// `disableOptimizations: true` を渡すと全パスを無効化し、全表走査 + NestedLoopJoin の
// 素朴な物理計画を出力する (最適化等価性テストでオラクル突合に使う)。

import type { ColumnType } from "../batch";
import {
  KEY_PREFIX_DATA,
  compareBytes,
  concatBytes,
  encodeDataTablePrefix,
  encodeGlobalIndexPrefix,
  encodeKeyValue,
  encodeLocalIndexPrefix,
  encodeUniqueIndexPrefix,
  prefixEnd,
  slot16Of,
} from "../codec/key";
import type { IndexColumnSpec, IndexSchema, KeySpan, TableSchema } from "../contracts/phase1";
import {
  applyAffinity,
  sqlInt,
  type Affinity,
  type Collation,
  type SqlValue,
} from "../value";
import {
  collectColRefs,
  evalExprSync,
  exprAffinity,
  exprCollation,
  exprContainsSubquery,
  exprHasOuterRef,
  isDecomposableAgg,
  remapExprCols,
  resolveComparisonCollation,
  toSqliteBool,
  type BoundAggCall,
  type BoundExpr,
  type EvalContext,
} from "./expr";
import type {
  IndexOutputSource,
  LogicalPlan,
  OrderByItem,
  OutputColumn,
  PhysicalPlan,
  ScanColumnSpec,
  V2CoprocessorPlan,
} from "./plan";

export interface OptimizeOptions {
  readonly params?: readonly SqlValue[];
  readonly nowMs?: number;
  /** true のとき全最適化 (索引・Coprocessor・押し下げ・HashJoin・TopN) を無効化する。 */
  readonly disableOptimizations?: boolean;
}

const DATA_KEYSPACE_SPAN: KeySpan = {
  startKey: new Uint8Array([KEY_PREFIX_DATA]),
  endKey: new Uint8Array([KEY_PREFIX_DATA + 1]),
};

const NON_DETERMINISTIC_FUNCS = new Set([
  "current_date",
  "current_time",
  "current_timestamp",
]);

// ---- 補助ユーティリティ ----

function splitConjuncts(expr: BoundExpr): BoundExpr[] {
  if (expr.kind === "binary" && expr.op === "AND") {
    return [...splitConjuncts(expr.left), ...splitConjuncts(expr.right)];
  }
  return [expr];
}

function combineConjuncts(exprs: readonly BoundExpr[]): BoundExpr | undefined {
  if (exprs.length === 0) return undefined;
  let acc = exprs[0]!;
  for (let i = 1; i < exprs.length; i++) {
    acc = { kind: "binary", op: "AND", left: acc, right: exprs[i]! };
  }
  return acc;
}

function isPureConstantExpr(expr: BoundExpr, foldParams: boolean): boolean {
  switch (expr.kind) {
    case "literal":
      return true;
    case "param":
      return foldParams;
    case "col":
    case "scalar_subquery":
    case "exists_subquery":
    case "in_subquery":
      return false;
    case "unary":
    case "collate":
    case "is_null":
    case "cast":
      return isPureConstantExpr(expr.expr, foldParams);
    case "binary":
      return isPureConstantExpr(expr.left, foldParams) && isPureConstantExpr(expr.right, foldParams);
    case "like":
      return (
        isPureConstantExpr(expr.expr, foldParams) &&
        isPureConstantExpr(expr.pattern, foldParams) &&
        (expr.escape === undefined || isPureConstantExpr(expr.escape, foldParams))
      );
    case "between":
      return (
        isPureConstantExpr(expr.expr, foldParams) &&
        isPureConstantExpr(expr.low, foldParams) &&
        isPureConstantExpr(expr.high, foldParams)
      );
    case "in_list":
      return (
        isPureConstantExpr(expr.expr, foldParams) &&
        expr.list.every((it) => isPureConstantExpr(it, foldParams))
      );
    case "case":
      return (
        (expr.base === undefined || isPureConstantExpr(expr.base, foldParams)) &&
        expr.whens.every(
          (w) => isPureConstantExpr(w.cond, foldParams) && isPureConstantExpr(w.result, foldParams),
        ) &&
        (expr.elseExpr === undefined || isPureConstantExpr(expr.elseExpr, foldParams))
      );
    case "func":
      if (NON_DETERMINISTIC_FUNCS.has(expr.name)) return false;
      return expr.args.every((a) => isPureConstantExpr(a, foldParams));
  }
}

function exprHasCorrelatedSubquery(expr: BoundExpr): boolean {
  switch (expr.kind) {
    case "scalar_subquery":
    case "exists_subquery":
      return expr.correlated;
    case "in_subquery":
      return expr.correlated || exprHasCorrelatedSubquery(expr.expr);
    case "literal":
    case "param":
    case "col":
      return false;
    case "unary":
    case "collate":
    case "is_null":
    case "cast":
      return exprHasCorrelatedSubquery(expr.expr);
    case "binary":
      return exprHasCorrelatedSubquery(expr.left) || exprHasCorrelatedSubquery(expr.right);
    case "like":
      return (
        exprHasCorrelatedSubquery(expr.expr) ||
        exprHasCorrelatedSubquery(expr.pattern) ||
        (expr.escape !== undefined && exprHasCorrelatedSubquery(expr.escape))
      );
    case "between":
      return (
        exprHasCorrelatedSubquery(expr.expr) ||
        exprHasCorrelatedSubquery(expr.low) ||
        exprHasCorrelatedSubquery(expr.high)
      );
    case "in_list":
      return exprHasCorrelatedSubquery(expr.expr) || expr.list.some(exprHasCorrelatedSubquery);
    case "case":
      return (
        (expr.base !== undefined && exprHasCorrelatedSubquery(expr.base)) ||
        expr.whens.some(
          (w) => exprHasCorrelatedSubquery(w.cond) || exprHasCorrelatedSubquery(w.result),
        ) ||
        (expr.elseExpr !== undefined && exprHasCorrelatedSubquery(expr.elseExpr))
      );
    case "func":
      return expr.args.some(exprHasCorrelatedSubquery);
  }
}

function mapExprSubqueries(
  expr: BoundExpr,
  fn: (sub: LogicalPlan) => LogicalPlan,
): BoundExpr {
  switch (expr.kind) {
    case "scalar_subquery":
      return { ...expr, query: fn(expr.query) };
    case "exists_subquery":
      return { ...expr, query: fn(expr.query) };
    case "in_subquery":
      return {
        ...expr,
        expr: mapExprSubqueries(expr.expr, fn),
        query: fn(expr.query),
      };
    case "literal":
    case "param":
    case "col":
      return expr;
    case "unary":
      return { ...expr, expr: mapExprSubqueries(expr.expr, fn) };
    case "binary":
      return {
        ...expr,
        left: mapExprSubqueries(expr.left, fn),
        right: mapExprSubqueries(expr.right, fn),
      };
    case "like":
      return {
        ...expr,
        expr: mapExprSubqueries(expr.expr, fn),
        pattern: mapExprSubqueries(expr.pattern, fn),
        escape: expr.escape ? mapExprSubqueries(expr.escape, fn) : undefined,
      };
    case "collate":
      return { ...expr, expr: mapExprSubqueries(expr.expr, fn) };
    case "is_null":
      return { ...expr, expr: mapExprSubqueries(expr.expr, fn) };
    case "between":
      return {
        ...expr,
        expr: mapExprSubqueries(expr.expr, fn),
        low: mapExprSubqueries(expr.low, fn),
        high: mapExprSubqueries(expr.high, fn),
      };
    case "in_list":
      return {
        ...expr,
        expr: mapExprSubqueries(expr.expr, fn),
        list: expr.list.map((e) => mapExprSubqueries(e, fn)),
      };
    case "case":
      return {
        ...expr,
        base: expr.base ? mapExprSubqueries(expr.base, fn) : undefined,
        whens: expr.whens.map((w) => ({
          cond: mapExprSubqueries(w.cond, fn),
          result: mapExprSubqueries(w.result, fn),
        })),
        elseExpr: expr.elseExpr ? mapExprSubqueries(expr.elseExpr, fn) : undefined,
      };
    case "cast":
      return { ...expr, expr: mapExprSubqueries(expr.expr, fn) };
    case "func":
      return { ...expr, args: expr.args.map((a) => mapExprSubqueries(a, fn)) };
  }
}

// ---- Pass 1: 定数畳み込み & 簡約 ----

function foldExpr(expr: BoundExpr, evalCtx: EvalContext, foldParams: boolean): BoundExpr {
  // 先に子式を畳み込む
  let cur: BoundExpr = expr;
  switch (expr.kind) {
    case "literal":
      return expr;
    case "param":
      return foldParams ? { kind: "literal", value: evalCtx.params[expr.index] ?? null } : expr;
    case "col":
      return expr;
    case "unary":
      cur = { ...expr, expr: foldExpr(expr.expr, evalCtx, foldParams) };
      break;
    case "binary": {
      const left = foldExpr(expr.left, evalCtx, foldParams);
      const right = foldExpr(expr.right, evalCtx, foldParams);
      if (expr.op === "AND") {
        if (left.kind === "literal") {
          const lb = toSqliteBool(left.value);
          if (lb === false) return { kind: "literal", value: sqlInt(0n) };
          if (lb === true && right.kind === "literal") {
            const rb = toSqliteBool(right.value);
            return { kind: "literal", value: rb === null ? null : sqlInt(rb ? 1n : 0n) };
          }
        }
        if (right.kind === "literal") {
          const rb = toSqliteBool(right.value);
          if (rb === false) return { kind: "literal", value: sqlInt(0n) };
        }
      } else if (expr.op === "OR") {
        if (left.kind === "literal") {
          const lb = toSqliteBool(left.value);
          if (lb === true) return { kind: "literal", value: sqlInt(1n) };
        }
        if (right.kind === "literal") {
          const rb = toSqliteBool(right.value);
          if (rb === true) return { kind: "literal", value: sqlInt(1n) };
        }
      }
      cur = { ...expr, left, right };
      break;
    }
    case "like":
      cur = {
        ...expr,
        expr: foldExpr(expr.expr, evalCtx, foldParams),
        pattern: foldExpr(expr.pattern, evalCtx, foldParams),
        escape: expr.escape ? foldExpr(expr.escape, evalCtx, foldParams) : undefined,
      };
      break;
    case "collate":
      cur = { ...expr, expr: foldExpr(expr.expr, evalCtx, foldParams) };
      break;
    case "is_null":
      cur = { ...expr, expr: foldExpr(expr.expr, evalCtx, foldParams) };
      break;
    case "between":
      cur = {
        ...expr,
        expr: foldExpr(expr.expr, evalCtx, foldParams),
        low: foldExpr(expr.low, evalCtx, foldParams),
        high: foldExpr(expr.high, evalCtx, foldParams),
      };
      break;
    case "in_list":
      cur = {
        ...expr,
        expr: foldExpr(expr.expr, evalCtx, foldParams),
        list: expr.list.map((it) => foldExpr(it, evalCtx, foldParams)),
      };
      break;
    case "case":
      cur = {
        ...expr,
        base: expr.base ? foldExpr(expr.base, evalCtx, foldParams) : undefined,
        whens: expr.whens.map((w) => ({
          cond: foldExpr(w.cond, evalCtx, foldParams),
          result: foldExpr(w.result, evalCtx, foldParams),
        })),
        elseExpr: expr.elseExpr ? foldExpr(expr.elseExpr, evalCtx, foldParams) : undefined,
      };
      break;
    case "cast":
      cur = { ...expr, expr: foldExpr(expr.expr, evalCtx, foldParams) };
      break;
    case "func":
      cur = { ...expr, args: expr.args.map((a) => foldExpr(a, evalCtx, foldParams)) };
      break;
    case "scalar_subquery":
      return { ...expr, query: passConstantFold(expr.query, evalCtx, foldParams) };
    case "exists_subquery":
      return { ...expr, query: passConstantFold(expr.query, evalCtx, foldParams) };
    case "in_subquery":
      return {
        ...expr,
        expr: foldExpr(expr.expr, evalCtx, foldParams),
        query: passConstantFold(expr.query, evalCtx, foldParams),
      };
  }

  // CAST / COLLATE は親和性・照合順序メタデータを保持するため、定数化しても比較元親和性を壊さない
  // 単独リテラル化のみ安全 (CAST('1' AS TEXT) = 1 で CAST の TEXT 親和性が効くため、
  // cast / collate 自体は外側が親和性・照合順序を参照し得るので畳み込まない)。
  if (cur.kind === "cast" || cur.kind === "collate") {
    return cur;
  }

  if (isPureConstantExpr(cur, foldParams)) {
    try {
      const val = evalExprSync(cur, [], evalCtx);
      return { kind: "literal", value: val };
    } catch {
      // 実行時エラー (例: abs(INT64_MIN)) は未到達分岐の可能性があるため畳み込まない
      return cur;
    }
  }
  return cur;
}

export function passConstantFold(
  plan: LogicalPlan,
  evalCtx: EvalContext,
  foldParams: boolean,
): LogicalPlan {
  const f = (e: BoundExpr) => foldExpr(e, evalCtx, foldParams);

  switch (plan.kind) {
    case "empty":
      return plan;
    case "values":
      return { ...plan, rows: plan.rows.map((r) => r.map(f)) };
    case "scan": {
      const preds = plan.predicates.map(f);
      const kept: BoundExpr[] = [];
      for (const p of preds) {
        if (p.kind === "literal") {
          const b = toSqliteBool(p.value);
          if (b !== true) return { kind: "empty", schema: plan.schema };
          continue;
        }
        kept.push(p);
      }
      return { ...plan, predicates: kept };
    }
    case "filter": {
      const input = passConstantFold(plan.input, evalCtx, foldParams);
      if (input.kind === "empty") return { kind: "empty", schema: plan.schema };
      const pred = f(plan.predicate);
      if (pred.kind === "literal") {
        const b = toSqliteBool(pred.value);
        return b === true ? input : { kind: "empty", schema: plan.schema };
      }
      return { ...plan, input, predicate: pred };
    }
    case "project": {
      const input = passConstantFold(plan.input, evalCtx, foldParams);
      if (input.kind === "empty") return { kind: "empty", schema: plan.schema };
      return { ...plan, input, exprs: plan.exprs.map(f) };
    }
    case "join": {
      const left = passConstantFold(plan.left, evalCtx, foldParams);
      const right = passConstantFold(plan.right, evalCtx, foldParams);
      const cond = plan.condition ? f(plan.condition) : undefined;
      if (left.kind === "empty") return { kind: "empty", schema: plan.schema };
      if (right.kind === "empty" && plan.joinType !== "LEFT") {
        return { kind: "empty", schema: plan.schema };
      }
      if (cond && cond.kind === "literal" && toSqliteBool(cond.value) !== true && plan.joinType !== "LEFT") {
        return { kind: "empty", schema: plan.schema };
      }
      return { ...plan, left, right, condition: cond };
    }
    case "aggregate": {
      const input = passConstantFold(plan.input, evalCtx, foldParams);
      const groupBy = plan.groupBy.map(f);
      const aggregates: BoundAggCall[] = plan.aggregates.map((a) => ({
        ...a,
        args: a.args.map(f),
        filter: a.filter ? f(a.filter) : undefined,
      }));
      const bareExprs = plan.bareExprs.map(f);
      if (input.kind === "empty" && plan.hasGroupBy) {
        return { kind: "empty", schema: plan.schema };
      }
      return { ...plan, input, groupBy, aggregates, bareExprs };
    }
    case "sort": {
      const input = passConstantFold(plan.input, evalCtx, foldParams);
      if (input.kind === "empty") return { kind: "empty", schema: plan.schema };
      return {
        ...plan,
        input,
        orderBy: plan.orderBy.map((o) => ({ ...o, expr: f(o.expr) })),
      };
    }
    case "limit": {
      const input = passConstantFold(plan.input, evalCtx, foldParams);
      const limit = f(plan.limit);
      const offset = plan.offset ? f(plan.offset) : undefined;
      if (input.kind === "empty") return { kind: "empty", schema: plan.schema };
      if (limit.kind === "literal" && limit.value !== null && limit.value.tag === "int" && limit.value.value === 0n) {
        return { kind: "empty", schema: plan.schema };
      }
      return { ...plan, input, limit, offset };
    }
    case "distinct": {
      const input = passConstantFold(plan.input, evalCtx, foldParams);
      if (input.kind === "empty") return { kind: "empty", schema: plan.schema };
      return { ...plan, input };
    }
    case "compound":
      return {
        ...plan,
        left: passConstantFold(plan.left, evalCtx, foldParams),
        right: passConstantFold(plan.right, evalCtx, foldParams),
      };
    case "subquery_scan": {
      const input = passConstantFold(plan.input, evalCtx, foldParams);
      if (input.kind === "empty") return { kind: "empty", schema: plan.schema };
      return { ...plan, input };
    }
  }
}

// ---- Pass 2: 述語押し下げ (LEFT JOIN 厳密保全) ----

function isPushableSimplePred(expr: BoundExpr): boolean {
  return !exprContainsSubquery(expr) && !exprHasOuterRef(expr);
}

function pushFilterIntoPlan(plan: LogicalPlan, conjuncts: readonly BoundExpr[]): LogicalPlan {
  if (conjuncts.length === 0) return plan;

  switch (plan.kind) {
    case "scan": {
      const pushable: BoundExpr[] = [];
      const stay: BoundExpr[] = [];
      for (const c of conjuncts) {
        if (isPushableSimplePred(c)) pushable.push(c);
        else stay.push(c);
      }
      const nextScan: LogicalPlan =
        pushable.length > 0 ? { ...plan, predicates: [...plan.predicates, ...pushable] } : plan;
      const rem = combineConjuncts(stay);
      return rem ? { kind: "filter", input: nextScan, predicate: rem, schema: plan.schema } : nextScan;
    }

    case "filter":
      return pushFilterIntoPlan(plan.input, [...splitConjuncts(plan.predicate), ...conjuncts]);

    case "join": {
      const leftWidth = plan.left.schema.length;
      const leftPush: BoundExpr[] = [];
      const rightPush: BoundExpr[] = [];
      const joinCondAdd: BoundExpr[] = [];
      const stayAbove: BoundExpr[] = [];

      for (const c of conjuncts) {
        if (!isPushableSimplePred(c)) {
          stayAbove.push(c);
          continue;
        }
        const refs = new Set<number>();
        collectColRefs(c, refs);
        let touchesLeft = false;
        let touchesRight = false;
        for (const r of refs) {
          if (r < leftWidth) touchesLeft = true;
          else touchesRight = true;
        }

        if (plan.joinType === "LEFT") {
          // 重要: LEFT JOIN の上 (WHERE) の条件は、左辺単独の述語のみ左子へ押し下げ可能。
          // 右辺単独 (`b.x IS NULL` 等) や両辺参照は絶対に下ろしてはならない。
          if (touchesLeft && !touchesRight) {
            leftPush.push(c);
          } else {
            stayAbove.push(c);
          }
        } else {
          // INNER / CROSS JOIN: 左単独→左子、右単独→右子、両辺→JOIN 条件
          if (touchesLeft && !touchesRight) {
            leftPush.push(c);
          } else if (touchesRight && !touchesLeft) {
            rightPush.push(remapExprCols(c, (i) => i - leftWidth));
          } else if (touchesLeft && touchesRight) {
            joinCondAdd.push(c);
          } else {
            // 定数・無列参照述語は上に残す
            stayAbove.push(c);
          }
        }
      }

      const newLeft = pushFilterIntoPlan(plan.left, leftPush);
      const newRight = pushFilterIntoPlan(plan.right, rightPush);
      const mergedCond = combineConjuncts([
        ...(plan.condition ? splitConjuncts(plan.condition) : []),
        ...joinCondAdd,
      ]);
      const nextJoinType =
        plan.joinType === "CROSS" && mergedCond !== undefined ? "INNER" : plan.joinType;
      let nextPlan: LogicalPlan = {
        ...plan,
        joinType: nextJoinType,
        left: newLeft,
        right: newRight,
        condition: mergedCond,
      };
      const rem = combineConjuncts(stayAbove);
      if (rem) {
        nextPlan = { kind: "filter", input: nextPlan, predicate: rem, schema: plan.schema };
      }
      return nextPlan;
    }

    case "project": {
      // すべての参照列が単純列参照に写る述語のみ Project の下へ押し下げる。
      const pushDown: BoundExpr[] = [];
      const stay: BoundExpr[] = [];
      for (const c of conjuncts) {
        if (!isPushableSimplePred(c)) {
          stay.push(c);
          continue;
        }
        const refs = new Set<number>();
        collectColRefs(c, refs);
        let canPush = refs.size > 0;
        for (const r of refs) {
          const target = plan.exprs[r];
          if (!target || target.kind !== "col" || (target.outerDepth ?? 0) > 0) {
            canPush = false;
            break;
          }
        }
        if (canPush) {
          const remapped = remapExprCols(c, (r) => (plan.exprs[r] as Extract<BoundExpr, { kind: "col" }>).index);
          pushDown.push(remapped);
        } else {
          stay.push(c);
        }
      }
      const nextInput = pushFilterIntoPlan(plan.input, pushDown);
      let next: LogicalPlan = { ...plan, input: nextInput };
      const rem = combineConjuncts(stay);
      if (rem) {
        next = { kind: "filter", input: next, predicate: rem, schema: plan.schema };
      }
      return next;
    }

    default: {
      const pred = combineConjuncts(conjuncts)!;
      return { kind: "filter", input: plan, predicate: pred, schema: plan.schema };
    }
  }
}

export function passPredicatePushdown(plan: LogicalPlan): LogicalPlan {
  const pushSub = (e: BoundExpr) => mapExprSubqueries(e, passPredicatePushdown);

  switch (plan.kind) {
    case "scan":
    case "empty":
      return plan;
    case "values":
      return { ...plan, rows: plan.rows.map((r) => r.map(pushSub)) };
    case "filter": {
      const optInput = passPredicatePushdown(plan.input);
      const pred = pushSub(plan.predicate);
      return pushFilterIntoPlan(optInput, splitConjuncts(pred));
    }
    case "project":
      return {
        ...plan,
        input: passPredicatePushdown(plan.input),
        exprs: plan.exprs.map(pushSub),
      };
    case "join": {
      let left = passPredicatePushdown(plan.left);
      let right = passPredicatePushdown(plan.right);
      let cond = plan.condition ? pushSub(plan.condition) : undefined;
      // JOIN 自身の ON 句の単一側述語を子へ押し下げ (LEFT JOIN は右辺のみ可、左辺は不可!)
      if (cond) {
        const leftWidth = left.schema.length;
        const leftPush: BoundExpr[] = [];
        const rightPush: BoundExpr[] = [];
        const keepInOn: BoundExpr[] = [];
        for (const c of splitConjuncts(cond)) {
          if (!isPushableSimplePred(c)) {
            keepInOn.push(c);
            continue;
          }
          const refs = new Set<number>();
          collectColRefs(c, refs);
          let touchesLeft = false;
          let touchesRight = false;
          for (const r of refs) {
            if (r < leftWidth) touchesLeft = true;
            else touchesRight = true;
          }
          if (plan.joinType === "LEFT") {
            // LEFT JOIN ON 句の右単独述語は右表に押し下げて完全に等価。左単独は ON に残す。
            if (touchesRight && !touchesLeft) {
              rightPush.push(remapExprCols(c, (i) => i - leftWidth));
            } else {
              keepInOn.push(c);
            }
          } else {
            if (touchesLeft && !touchesRight) leftPush.push(c);
            else if (touchesRight && !touchesLeft) {
              rightPush.push(remapExprCols(c, (i) => i - leftWidth));
            } else keepInOn.push(c);
          }
        }
        left = pushFilterIntoPlan(left, leftPush);
        right = pushFilterIntoPlan(right, rightPush);
        cond = combineConjuncts(keepInOn);
      }
      return { ...plan, left, right, condition: cond };
    }
    case "aggregate":
      return {
        ...plan,
        input: passPredicatePushdown(plan.input),
        groupBy: plan.groupBy.map(pushSub),
        aggregates: plan.aggregates.map((a) => ({
          ...a,
          args: a.args.map(pushSub),
          filter: a.filter ? pushSub(a.filter) : undefined,
        })),
        bareExprs: plan.bareExprs.map(pushSub),
      };
    case "sort":
      return {
        ...plan,
        input: passPredicatePushdown(plan.input),
        orderBy: plan.orderBy.map((o) => ({ ...o, expr: pushSub(o.expr) })),
      };
    case "limit":
      return {
        ...plan,
        input: passPredicatePushdown(plan.input),
        limit: pushSub(plan.limit),
        offset: plan.offset ? pushSub(plan.offset) : undefined,
      };
    case "distinct":
      return { ...plan, input: passPredicatePushdown(plan.input) };
    case "compound":
      return {
        ...plan,
        left: passPredicatePushdown(plan.left),
        right: passPredicatePushdown(plan.right),
      };
    case "subquery_scan":
      return { ...plan, input: passPredicatePushdown(plan.input) };
  }
}

// ---- Pass 3: 列プルーニング ----

function fullColSet(width: number): Set<number> {
  const s = new Set<number>();
  for (let i = 0; i < width; i++) s.add(i);
  return s;
}

function identityMap(width: number): Map<number, number> {
  const m = new Map<number, number>();
  for (let i = 0; i < width; i++) m.set(i, i);
  return m;
}

function prunePlan(
  plan: LogicalPlan,
  needed: Set<number>,
): { plan: LogicalPlan; indexMap: Map<number, number> } {
  const pruneSub = (e: BoundExpr) => mapExprSubqueries(e, passColumnPruning);

  switch (plan.kind) {
    case "scan": {
      const keepSet = new Set<number>(needed);
      for (const p of plan.predicates) collectColRefs(p, keepSet);
      const keptIndices = [...keepSet].filter((i) => i >= 0 && i < plan.columns.length).sort((a, b) => a - b);
      const indexMap = new Map<number, number>();
      const newCols: ScanColumnSpec[] = [];
      const newSchema: OutputColumn[] = [];
      for (let newIdx = 0; newIdx < keptIndices.length; newIdx++) {
        const oldIdx = keptIndices[newIdx]!;
        indexMap.set(oldIdx, newIdx);
        newCols.push(plan.columns[oldIdx]!);
        newSchema.push(plan.schema[oldIdx]!);
      }
      const newPreds = plan.predicates.map((p) =>
        remapExprCols(pruneSub(p), (i) => indexMap.get(i) ?? i),
      );
      return {
        plan: { ...plan, columns: newCols, predicates: newPreds, schema: newSchema },
        indexMap,
      };
    }

    case "filter": {
      const pred = pruneSub(plan.predicate);
      const childNeeded = exprHasCorrelatedSubquery(pred)
        ? fullColSet(plan.input.schema.length)
        : new Set<number>(needed);
      collectColRefs(pred, childNeeded);
      const childRes = prunePlan(plan.input, childNeeded);
      const remappedPred = remapExprCols(pred, (i) => childRes.indexMap.get(i) ?? i);
      return {
        plan: {
          ...plan,
          input: childRes.plan,
          predicate: remappedPred,
          schema: childRes.plan.schema,
        },
        indexMap: childRes.indexMap,
      };
    }

    case "project": {
      const exprs = plan.exprs.map(pruneSub);
      const keptIndices = [...needed]
        .filter((i) => i >= 0 && i < exprs.length)
        .sort((a, b) => a - b);
      const keptExprs = keptIndices.map((i) => exprs[i]!);
      const hasCorr = keptExprs.some(exprHasCorrelatedSubquery);
      const childNeeded = hasCorr ? fullColSet(plan.input.schema.length) : new Set<number>();
      for (const e of keptExprs) collectColRefs(e, childNeeded);
      const childRes = prunePlan(plan.input, childNeeded);
      const remappedExprs = keptExprs.map((e) =>
        remapExprCols(e, (i) => childRes.indexMap.get(i) ?? i),
      );
      const newSchema = keptIndices.map((i) => plan.schema[i]!);
      const outMap = new Map<number, number>();
      for (let pos = 0; pos < keptIndices.length; pos++) {
        outMap.set(keptIndices[pos]!, pos);
      }
      return {
        plan: {
          ...plan,
          input: childRes.plan,
          exprs: remappedExprs,
          schema: newSchema,
        },
        indexMap: outMap,
      };
    }

    case "join": {
      const cond = plan.condition ? pruneSub(plan.condition) : undefined;
      const leftWidth = plan.left.schema.length;
      const rightWidth = plan.right.schema.length;
      const allNeeded =
        cond && exprHasCorrelatedSubquery(cond)
          ? fullColSet(leftWidth + rightWidth)
          : new Set<number>(needed);
      if (cond) collectColRefs(cond, allNeeded);

      const leftNeeded = new Set<number>();
      const rightNeeded = new Set<number>();
      for (const i of allNeeded) {
        if (i < leftWidth) leftNeeded.add(i);
        else rightNeeded.add(i - leftWidth);
      }

      const leftRes = prunePlan(plan.left, leftNeeded);
      const rightRes = prunePlan(plan.right, rightNeeded);
      const newLeftWidth = leftRes.plan.schema.length;
      const combinedMap = new Map<number, number>();
      for (const [oldI, newI] of leftRes.indexMap) combinedMap.set(oldI, newI);
      for (const [oldR, newR] of rightRes.indexMap) {
        combinedMap.set(leftWidth + oldR, newLeftWidth + newR);
      }
      const remappedCond = cond
        ? remapExprCols(cond, (i) => combinedMap.get(i) ?? i)
        : undefined;
      return {
        plan: {
          ...plan,
          left: leftRes.plan,
          right: rightRes.plan,
          condition: remappedCond,
          schema: [...leftRes.plan.schema, ...rightRes.plan.schema],
        },
        indexMap: combinedMap,
      };
    }

    case "aggregate": {
      const groupBy = plan.groupBy.map(pruneSub);
      const aggregates = plan.aggregates.map((a) => ({
        ...a,
        args: a.args.map(pruneSub),
        filter: a.filter ? pruneSub(a.filter) : undefined,
      }));
      const bareExprs = plan.bareExprs.map(pruneSub);
      const hasCorr =
        groupBy.some(exprHasCorrelatedSubquery) ||
        aggregates.some(
          (a) =>
            a.args.some(exprHasCorrelatedSubquery) ||
            (a.filter !== undefined && exprHasCorrelatedSubquery(a.filter)),
        ) ||
        bareExprs.some(exprHasCorrelatedSubquery);
      const childNeeded = hasCorr ? fullColSet(plan.input.schema.length) : new Set<number>();
      for (const g of groupBy) collectColRefs(g, childNeeded);
      for (const a of aggregates) {
        for (const arg of a.args) collectColRefs(arg, childNeeded);
        if (a.filter) collectColRefs(a.filter, childNeeded);
      }
      for (const b of bareExprs) collectColRefs(b, childNeeded);

      const childRes = prunePlan(plan.input, childNeeded);
      const remap = (e: BoundExpr) => remapExprCols(e, (i) => childRes.indexMap.get(i) ?? i);
      return {
        plan: {
          ...plan,
          input: childRes.plan,
          groupBy: groupBy.map(remap),
          aggregates: aggregates.map((a) => ({
            ...a,
            args: a.args.map(remap),
            filter: a.filter ? remap(a.filter) : undefined,
          })),
          bareExprs: bareExprs.map(remap),
        },
        indexMap: identityMap(plan.schema.length),
      };
    }

    case "sort": {
      const orderBy = plan.orderBy.map((o) => ({ ...o, expr: pruneSub(o.expr) }));
      const childNeeded = orderBy.some((o) => exprHasCorrelatedSubquery(o.expr))
        ? fullColSet(plan.input.schema.length)
        : new Set<number>(needed);
      for (const o of orderBy) collectColRefs(o.expr, childNeeded);
      const childRes = prunePlan(plan.input, childNeeded);
      const remappedOrder = orderBy.map((o) => ({
        ...o,
        expr: remapExprCols(o.expr, (i) => childRes.indexMap.get(i) ?? i),
      }));
      return {
        plan: { ...plan, input: childRes.plan, orderBy: remappedOrder, schema: childRes.plan.schema },
        indexMap: childRes.indexMap,
      };
    }

    case "limit": {
      const childRes = prunePlan(plan.input, needed);
      return {
        plan: {
          ...plan,
          input: childRes.plan,
          limit: pruneSub(plan.limit),
          offset: plan.offset ? pruneSub(plan.offset) : undefined,
          schema: childRes.plan.schema,
        },
        indexMap: childRes.indexMap,
      };
    }

    case "distinct": {
      const childRes = prunePlan(plan.input, fullColSet(plan.input.schema.length));
      return {
        plan: { ...plan, input: childRes.plan, schema: childRes.plan.schema },
        indexMap: childRes.indexMap,
      };
    }

    case "compound": {
      const leftRes = prunePlan(plan.left, fullColSet(plan.left.schema.length));
      const rightRes = prunePlan(plan.right, fullColSet(plan.right.schema.length));
      return {
        plan: { ...plan, left: leftRes.plan, right: rightRes.plan },
        indexMap: identityMap(plan.schema.length),
      };
    }

    case "subquery_scan": {
      const childRes = prunePlan(plan.input, needed);
      return {
        plan: {
          ...plan,
          input: childRes.plan,
          schema: childRes.plan.schema.map((c) => ({ ...c, tableName: plan.alias || c.tableName })),
        },
        indexMap: childRes.indexMap,
      };
    }

    case "values":
      return {
        plan: { ...plan, rows: plan.rows.map((r) => r.map(pruneSub)) },
        indexMap: identityMap(plan.schema.length),
      };

    case "empty":
      return { plan, indexMap: identityMap(plan.schema.length) };
  }
}

export function passColumnPruning(plan: LogicalPlan): LogicalPlan {
  return prunePlan(plan, fullColSet(plan.schema.length)).plan;
}

// ---- Pass 4: Memcomparable 索引選択 & KeySpan 範囲抽出 ----

interface ColConstraint {
  eq?: SqlValue;
  isNull?: boolean;
  inValues?: SqlValue[];
  lowers: { value: SqlValue; inclusive: boolean }[];
  uppers: { value: SqlValue; inclusive: boolean }[];
  impossible?: boolean;
}

/** 述語リストから単一スキャン出力列ごとの等値/範囲/IN/IS NULL 制約を抽出する。 */
function extractColumnConstraints(
  predicates: readonly BoundExpr[],
  scanCols: readonly ScanColumnSpec[],
  targetCollationByColIdx: ReadonlyMap<number, Collation>,
): Map<number, ColConstraint> {
  const byCol = new Map<number, ColConstraint>();
  const get = (idx: number): ColConstraint => {
    let c = byCol.get(idx);
    if (!c) {
      c = { lowers: [], uppers: [] };
      byCol.set(idx, c);
    }
    return c;
  };

  /** 列親和性を適用した比較リテラル値を返す。 */
  const coerceLiteralForCol = (col: ScanColumnSpec, val: SqlValue): SqlValue => {
    if (val === null) return null;
    if (col.affinity === "INTEGER" || col.affinity === "REAL" || col.affinity === "NUMERIC") {
      return applyAffinity(val, "NUMERIC");
    }
    if (col.affinity === "TEXT") {
      return applyAffinity(val, "TEXT");
    }
    return val;
  };

  const flipOp = (op: string): string => {
    switch (op) {
      case "<":
        return ">";
      case "<=":
        return ">=";
      case ">":
        return "<";
      case ">=":
        return "<=";
      default:
        return op;
    }
  };

  const applyBound = (
    colIdx: number,
    op: "=" | "<" | "<=" | ">" | ">=" | "IS",
    litVal: SqlValue,
    cmpCollation: Collation,
  ) => {
    const expectedColl = targetCollationByColIdx.get(colIdx);
    if (expectedColl === undefined || cmpCollation !== expectedColl) return;
    const col = scanCols[colIdx]!;
    const c = get(colIdx);

    if (op === "IS") {
      if (litVal === null) {
        c.isNull = true;
      } else {
        c.eq = coerceLiteralForCol(col, litVal);
      }
      return;
    }
    if (litVal === null) {
      // col = NULL / col < NULL は常に偽
      c.impossible = true;
      return;
    }
    const coerced = coerceLiteralForCol(col, litVal);
    if (op === "=") {
      c.eq = coerced;
    } else if (op === ">" || op === ">=") {
      c.lowers.push({ value: coerced, inclusive: op === ">=" });
    } else if (op === "<" || op === "<=") {
      c.uppers.push({ value: coerced, inclusive: op === "<=" });
    }
  };

  for (const pred of predicates) {
    if (pred.kind === "is_null" && !pred.negated && pred.expr.kind === "col" && (pred.expr.outerDepth ?? 0) === 0) {
      const colIdx = pred.expr.index;
      if (targetCollationByColIdx.has(colIdx)) {
        get(colIdx).isNull = true;
      }
      continue;
    }

    if (pred.kind === "between" && !pred.negated && pred.expr.kind === "col" && (pred.expr.outerDepth ?? 0) === 0) {
      const colIdx = pred.expr.index;
      if (pred.low.kind === "literal" && pred.high.kind === "literal") {
        const collL = resolveComparisonCollation(pred.expr, pred.low);
        const collH = resolveComparisonCollation(pred.expr, pred.high);
        applyBound(colIdx, ">=", pred.low.value, collL);
        applyBound(colIdx, "<=", pred.high.value, collH);
      }
      continue;
    }

    if (pred.kind === "in_list" && !pred.negated && pred.expr.kind === "col" && (pred.expr.outerDepth ?? 0) === 0) {
      const colIdx = pred.expr.index;
      const expectedColl = targetCollationByColIdx.get(colIdx);
      if (expectedColl !== undefined && exprCollation(pred.expr) === expectedColl) {
        const col = scanCols[colIdx]!;
        if (pred.list.every((it) => it.kind === "literal")) {
          const vals: SqlValue[] = [];
          for (const it of pred.list) {
            const v = (it as Extract<BoundExpr, { kind: "literal" }>).value;
            if (v !== null) vals.push(coerceLiteralForCol(col, v));
          }
          if (vals.length === 0) get(colIdx).impossible = true;
          else get(colIdx).inValues = vals;
        }
      }
      continue;
    }

    if (pred.kind === "binary") {
      const op = pred.op;
      if (op === "=" || op === "<" || op === "<=" || op === ">" || op === ">=" || op === "IS") {
        const coll = resolveComparisonCollation(pred.left, pred.right);
        if (pred.left.kind === "col" && (pred.left.outerDepth ?? 0) === 0 && pred.right.kind === "literal") {
          applyBound(pred.left.index, op, pred.right.value, coll);
        } else if (pred.right.kind === "col" && (pred.right.outerDepth ?? 0) === 0 && pred.left.kind === "literal") {
          applyBound(pred.right.index, flipOp(op) as "=" | "<" | "<=" | ">" | ">=" | "IS", pred.left.value, coll);
        }
      }
    }
  }

  return byCol;
}

function maxBytes(a: Uint8Array, b: Uint8Array): Uint8Array {
  return compareBytes(a, b) >= 0 ? a : b;
}

function minBytes(a: Uint8Array, b: Uint8Array): Uint8Array {
  return compareBytes(a, b) <= 0 ? a : b;
}

/**
 * 接頭辞 `prefix` に対し、単一列 (dir, collation) の範囲制約から Memcomparable 半開区間 [startKey, endKey) を構成する。
 *
 * Carbon Gate 境界規則を厳密に適用:
 * - ASC: `<` / `<=` では NULL (`0x00`) を除外するため下限を `prefixEnd(concat(prefix, [0x00]))` に引き上げる。
 * - DESC: `<` / `<=` では NULL (`0xff`) を除外するため排他上限を `concat(prefix, [0xff])` に制限する。
 * - DESC: `>=` (`enc(a, DESC) <= enc(v, DESC)`) では後続列を切り捨てないよう排他上限に `prefixEnd(concat(prefix, enc(v, DESC)))` を使う。
 */
function buildSingleColSpan(
  prefix: Uint8Array,
  spec: IndexColumnSpec,
  c: ColConstraint,
): KeySpan | null {
  const defaultUpper = prefixEnd(prefix);
  if (!defaultUpper) return null;
  if (c.impossible) return null;

  if (c.isNull) {
    const nullBytes = encodeKeyValue(null, spec.dir, spec.collation);
    const startKey = concatBytes([prefix, nullBytes]);
    const endKey = spec.dir === "DESC" ? defaultUpper : (prefixEnd(startKey) ?? defaultUpper);
    return compareBytes(startKey, endKey) < 0 ? { startKey, endKey } : null;
  }

  if (c.eq !== undefined) {
    const ev = encodeKeyValue(c.eq, spec.dir, spec.collation);
    const startKey = concatBytes([prefix, ev]);
    const endKey = prefixEnd(startKey);
    if (!endKey || compareBytes(startKey, endKey) >= 0) return null;
    return { startKey, endKey };
  }

  let lo: Uint8Array = prefix;
  let hi: Uint8Array = defaultUpper;

  if (spec.dir === "ASC") {
    const nonNullLo = prefixEnd(concatBytes([prefix, new Uint8Array([0x00])]))!;
    for (const lower of c.lowers) {
      const ev = encodeKeyValue(lower.value, "ASC", spec.collation);
      const bound = concatBytes([prefix, ev]);
      lo = maxBytes(lo, lower.inclusive ? bound : (prefixEnd(bound) ?? defaultUpper));
    }
    for (const upper of c.uppers) {
      // ASC の < / <= は NULL (0x00) を除外する。
      lo = maxBytes(lo, nonNullLo);
      const ev = encodeKeyValue(upper.value, "ASC", spec.collation);
      const bound = concatBytes([prefix, ev]);
      hi = minBytes(hi, upper.inclusive ? (prefixEnd(bound) ?? defaultUpper) : bound);
    }
  } else {
    // DESC: NULL は 0xff (上限側) に位置し、値の順序が反転する。
    const nonNullHi = concatBytes([prefix, new Uint8Array([0xff])]);
    for (const lower of c.lowers) {
      // a >= v  <=>  enc(a, DESC) <= enc(v, DESC) -> 排他上限は prefixEnd(prefix + enc(v, DESC))
      // a >  v  <=>  enc(a, DESC) <  enc(v, DESC) -> 排他上限は prefix + enc(v, DESC)
      const ev = encodeKeyValue(lower.value, "DESC", spec.collation);
      const bound = concatBytes([prefix, ev]);
      hi = minBytes(hi, lower.inclusive ? (prefixEnd(bound) ?? defaultUpper) : bound);
    }
    for (const upper of c.uppers) {
      // a <= v  <=>  enc(a, DESC) >= enc(v, DESC) かつ a IS NOT NULL (< 0xff)
      // a <  v  <=>  enc(a, DESC) >  enc(v, DESC) かつ a IS NOT NULL (< 0xff)
      const ev = encodeKeyValue(upper.value, "DESC", spec.collation);
      const bound = concatBytes([prefix, ev]);
      lo = maxBytes(lo, upper.inclusive ? bound : (prefixEnd(bound) ?? defaultUpper));
      hi = minBytes(hi, nonNullHi);
    }
  }

  return compareBytes(lo, hi) < 0 ? { startKey: lo, endKey: hi } : null;
}

/** 複数列キー仕様と制約マップから、ソート・重複排除済みの半開区間列 `KeySpan[]` を生成する。 */
function buildSpansForKeySpecs(
  basePrefix: Uint8Array,
  keySpecs: readonly IndexColumnSpec[],
  slotToScanIdx: ReadonlyMap<number, number>,
  constraints: ReadonlyMap<number, ColConstraint>,
): { spans: KeySpan[]; matchedCols: number; isPoint: boolean; impossible: boolean } {
  const defaultUpper = prefixEnd(basePrefix);
  if (!defaultUpper) return { spans: [], matchedCols: 0, isPoint: false, impossible: true };

  // 先頭列から連続する等値 (および最大 1 列の IN リスト展開) を辿り、最後の列で範囲制約を適用する。
  let prefixes: Uint8Array[] = [basePrefix];
  let matchedCols = 0;

  for (let i = 0; i < keySpecs.length; i++) {
    const spec = keySpecs[i]!;
    const scanIdx = slotToScanIdx.get(spec.slotIndex);
    if (scanIdx === undefined) break;
    const c = constraints.get(scanIdx);
    if (!c) break;
    if (c.impossible) return { spans: [], matchedCols: i + 1, isPoint: false, impossible: true };

    if (c.eq !== undefined && !c.isNull) {
      const ev = encodeKeyValue(c.eq, spec.dir, spec.collation);
      prefixes = prefixes.map((p) => concatBytes([p, ev]));
      matchedCols++;
      continue;
    }
    if (c.isNull) {
      const ev = encodeKeyValue(null, spec.dir, spec.collation);
      prefixes = prefixes.map((p) => concatBytes([p, ev]));
      matchedCols++;
      continue;
    }
    if (c.inValues && c.inValues.length > 0 && prefixes.length * c.inValues.length <= 64) {
      const next: Uint8Array[] = [];
      for (const p of prefixes) {
        for (const v of c.inValues) {
          next.push(concatBytes([p, encodeKeyValue(v, spec.dir, spec.collation)]));
        }
      }
      prefixes = next;
      matchedCols++;
      continue;
    }
    if (c.lowers.length > 0 || c.uppers.length > 0) {
      const spans: KeySpan[] = [];
      for (const p of prefixes) {
        const sp = buildSingleColSpan(p, spec, c);
        if (sp) spans.push(sp);
      }
      return {
        spans: normalizeSpans(spans),
        matchedCols: matchedCols + 1,
        isPoint: false,
        impossible: spans.length === 0,
      };
    }
    break;
  }

  const spans: KeySpan[] = [];
  for (const p of prefixes) {
    const endKey = prefixEnd(p);
    if (endKey && compareBytes(p, endKey) < 0) {
      spans.push({ startKey: p, endKey });
    }
  }
  const isPoint = matchedCols === keySpecs.length && spans.length === 1;
  return {
    spans: normalizeSpans(spans),
    matchedCols,
    isPoint,
    impossible: spans.length === 0,
  };
}

/** 区間列を startKey 順に整列し、重なり・隣接区間を統合する。 */
function normalizeSpans(spans: readonly KeySpan[]): KeySpan[] {
  if (spans.length <= 1) return [...spans];
  const sorted = [...spans].sort((a, b) => compareBytes(a.startKey, b.startKey));
  const merged: KeySpan[] = [sorted[0]!];
  for (let i = 1; i < sorted.length; i++) {
    const cur = sorted[i]!;
    const prev = merged[merged.length - 1]!;
    if (compareBytes(cur.startKey, prev.endKey) <= 0) {
      if (compareBytes(cur.endKey, prev.endKey) > 0) {
        merged[merged.length - 1] = { startKey: prev.startKey, endKey: cur.endKey };
      }
    } else {
      merged.push(cur);
    }
  }
  return merged;
}

/** 索引が scan の必要全列を無損失カバーできるか判定し、出力マッピングを返す。 */
function buildCoveringOutputMap(
  scan: Extract<LogicalPlan, { kind: "scan" }>,
  index: IndexSchema,
): IndexOutputSource[] | null {
  const idxSlotPos = new Map<number, number>();
  for (let i = 0; i < index.keyColumns.length; i++) {
    const slot = index.keyColumns[i]!.slotIndex;
    if (!idxSlotPos.has(slot)) idxSlotPos.set(slot, i);
  }
  // unique 索引 (`u/`) は value = encodeRow([...uniqueValues, ...pkValues]) のため PK 列も無損失カバー可能。
  const pkSlotPos = new Map<number, number>();
  if (index.kind === "unique") {
    for (let i = 0; i < scan.table.pkColumns.length; i++) {
      const slot = scan.table.pkColumns[i]!.slotIndex;
      if (!pkSlotPos.has(slot)) pkSlotPos.set(slot, i);
    }
  }

  const out: IndexOutputSource[] = [];
  for (const col of scan.columns) {
    const ip = idxSlotPos.get(col.slotIndex);
    if (ip !== undefined) {
      out.push({ source: "index_value", index: ip });
      continue;
    }
    const pp = pkSlotPos.get(col.slotIndex);
    if (pp !== undefined) {
      out.push({ source: "pk_value", index: pp });
      continue;
    }
    return null;
  }
  return out;
}

interface AccessPlanCandidate {
  readonly score: number;
  readonly plan: PhysicalPlan;
}

function selectAccessPathForScan(
  scan: Extract<LogicalPlan, { kind: "scan" }>,
  disableOptimizations: boolean,
): PhysicalPlan {
  const table = scan.table;
  const outputSlots = scan.columns.map((c) => c.slotIndex);
  const residualFilter = combineConjuncts(scan.predicates);

  const fullScanPlan: PhysicalPlan = {
    kind: "table_scan",
    table,
    spans: [DATA_KEYSPACE_SPAN],
    exactHeaderMatched: false,
    outputSlots,
    residualFilter,
    schema: scan.schema,
  };

  if (disableOptimizations) return fullScanPlan;

  const slotToScanIdx = new Map<number, number>();
  for (let i = 0; i < scan.columns.length; i++) {
    slotToScanIdx.set(scan.columns[i]!.slotIndex, i);
  }

  const candidates: AccessPlanCandidate[] = [{ score: 10, plan: fullScanPlan }];

  // 1. 主キー (`d/`) アクセス候補 (pk[0] の等値または IN が揃うときのみ exact slot16 を特定可能)
  if (table.pkColumns.length > 0 && scan.predicates.length > 0) {
    const pkCollationMap = new Map<number, Collation>();
    for (const pkc of table.pkColumns) {
      const si = slotToScanIdx.get(pkc.slotIndex);
      if (si !== undefined) pkCollationMap.set(si, pkc.collation);
    }
    const pkConstraints = extractColumnConstraints(scan.predicates, scan.columns, pkCollationMap);
    const pk0 = table.pkColumns[0]!;
    const pk0ScanIdx = slotToScanIdx.get(pk0.slotIndex);
    const pk0Con = pk0ScanIdx !== undefined ? pkConstraints.get(pk0ScanIdx) : undefined;

    if (pk0Con?.impossible) {
      return { kind: "empty", schema: scan.schema };
    }

    const pk0Values: SqlValue[] | null =
      pk0Con?.eq !== undefined
        ? [pk0Con.eq]
        : pk0Con?.isNull
          ? [null]
          : pk0Con?.inValues && pk0Con.inValues.length <= 64
            ? pk0Con.inValues
            : null;

    if (pk0Values !== null) {
      const spans: KeySpan[] = [];
      let totalMatched = 1;
      let isPoint = true;
      for (const v0 of pk0Values) {
        const slot = slot16Of(v0, pk0.collation);
        const hdr = encodeDataTablePrefix(slot, table.tableId);
        const prefixWithPk0 = concatBytes([hdr, encodeKeyValue(v0, pk0.dir, pk0.collation)]);
        if (table.pkColumns.length === 1) {
          const endKey = prefixEnd(prefixWithPk0);
          if (endKey && compareBytes(prefixWithPk0, endKey) < 0) {
            spans.push({ startKey: prefixWithPk0, endKey });
          }
        } else {
          const tailRes = buildSpansForKeySpecs(
            prefixWithPk0,
            table.pkColumns.slice(1),
            slotToScanIdx,
            pkConstraints,
          );
          if (!tailRes.impossible) {
            spans.push(...tailRes.spans);
            totalMatched = Math.max(totalMatched, 1 + tailRes.matchedCols);
            if (!tailRes.isPoint) isPoint = false;
          }
        }
      }
      const norm = normalizeSpans(spans);
      if (norm.length === 0) return { kind: "empty", schema: scan.schema };
      const score = isPoint && norm.length === 1 ? 100 : 75 + totalMatched * 5;
      candidates.push({
        score,
        plan: {
          kind: "table_scan",
          table,
          spans: norm,
          exactHeaderMatched: true,
          outputSlots,
          residualFilter,
          schema: scan.schema,
        },
      });
    }
  }

  // 2. 二次索引 (`u/` / `g/` / `local d/`) アクセス候補
  for (const index of table.indexes) {
    if (index.state !== "public" || index.keyColumns.length === 0) continue;
    const idxCollationMap = new Map<number, Collation>();
    for (const ic of index.keyColumns) {
      const si = slotToScanIdx.get(ic.slotIndex);
      if (si !== undefined) idxCollationMap.set(si, ic.collation);
    }
    const idxConstraints = extractColumnConstraints(scan.predicates, scan.columns, idxCollationMap);
    const coveringMap = buildCoveringOutputMap(scan, index);

    if (index.kind === "local") {
      // ローカル索引は先頭列 (= pk[0]) の等値/IN が必要
      const c0 = index.keyColumns[0]!;
      const c0Idx = slotToScanIdx.get(c0.slotIndex);
      const c0Con = c0Idx !== undefined ? idxConstraints.get(c0Idx) : undefined;
      if (c0Con?.impossible) return { kind: "empty", schema: scan.schema };
      const c0Vals: SqlValue[] | null =
        c0Con?.eq !== undefined
          ? [c0Con.eq]
          : c0Con?.isNull
            ? [null]
            : c0Con?.inValues && c0Con.inValues.length <= 64
              ? c0Con.inValues
              : null;
      if (!c0Vals) continue;

      const spans: KeySpan[] = [];
      let matchedCols = 1;
      for (const v0 of c0Vals) {
        const slot = slot16Of(v0, c0.collation);
        const hdr = encodeLocalIndexPrefix(slot, table.tableId, index.indexId);
        const prefixWith0 = concatBytes([hdr, encodeKeyValue(v0, c0.dir, c0.collation)]);
        const tailRes = buildSpansForKeySpecs(
          prefixWith0,
          index.keyColumns.slice(1),
          slotToScanIdx,
          idxConstraints,
        );
        if (!tailRes.impossible) {
          spans.push(...tailRes.spans);
          matchedCols = Math.max(matchedCols, 1 + tailRes.matchedCols);
        }
      }
      const norm = normalizeSpans(spans);
      if (norm.length === 0) return { kind: "empty", schema: scan.schema };
      const baseScore = coveringMap ? 82 : 68;
      candidates.push({
        score: baseScore + matchedCols * 3,
        plan: coveringMap
          ? {
              kind: "index_scan",
              table,
              index,
              spans: norm,
              reverse: false,
              exactHeaderMatched: true,
              outputMap: coveringMap,
              residualFilter,
              schema: scan.schema,
            }
          : {
              kind: "index_lookup",
              table,
              index,
              spans: norm,
              reverse: false,
              exactHeaderMatched: true,
              outputSlots,
              residualFilter,
              schema: scan.schema,
            },
      });
      continue;
    }

    // グローバル索引 (`g/`) または 一意索引 (`u/`)
    const hdr =
      index.kind === "unique"
        ? encodeUniqueIndexPrefix(table.tableId, index.indexId)
        : encodeGlobalIndexPrefix(table.tableId, index.indexId);
    const spanRes = buildSpansForKeySpecs(hdr, index.keyColumns, slotToScanIdx, idxConstraints);
    if (spanRes.impossible) return { kind: "empty", schema: scan.schema };
    if (spanRes.matchedCols === 0 && !coveringMap) continue;

    let score: number;
    if (index.kind === "unique" && spanRes.isPoint) {
      score = coveringMap ? 98 : 94;
    } else if (spanRes.matchedCols > 0) {
      score = (coveringMap ? 85 : 70) + spanRes.matchedCols * 3;
    } else {
      // 全件カバーリング索引走査 (d/ 広域走査より g/u の単一テーブル範囲のほうが有利)
      score = 25;
    }

    candidates.push({
      score,
      plan: coveringMap
        ? {
            kind: "index_scan",
            table,
            index,
            spans: spanRes.spans,
            reverse: false,
            exactHeaderMatched: true,
            outputMap: coveringMap,
            residualFilter,
            schema: scan.schema,
          }
        : {
            kind: "index_lookup",
            table,
            index,
            spans: spanRes.spans,
            reverse: false,
            exactHeaderMatched: true,
            outputSlots,
            residualFilter,
            schema: scan.schema,
          },
    });
  }

  candidates.sort((a, b) => b.score - a.score);
  return candidates[0]!.plan;
}

// ---- Pass 5: 物理プラン生成 + HashJoin + TopN 融合 + Coprocessor 押し下げ ----

function columnTypesForSchema(schema: readonly OutputColumn[]): ColumnType[] {
  return schema.map(() => "mixed");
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

/** 式内のサブクエリに対しても物理計画を添付する。 */
function attachPhysicalSubqueries(expr: BoundExpr, opts: OptimizeOptions): BoundExpr {
  switch (expr.kind) {
    case "scalar_subquery":
      return { ...expr, physical: optimizeAndPlan(expr.query, opts) };
    case "exists_subquery":
      return { ...expr, physical: optimizeAndPlan(expr.query, opts) };
    case "in_subquery":
      return {
        ...expr,
        expr: attachPhysicalSubqueries(expr.expr, opts),
        physical: optimizeAndPlan(expr.query, opts),
      };
    case "literal":
    case "param":
    case "col":
      return expr;
    case "unary":
      return { ...expr, expr: attachPhysicalSubqueries(expr.expr, opts) };
    case "binary":
      return {
        ...expr,
        left: attachPhysicalSubqueries(expr.left, opts),
        right: attachPhysicalSubqueries(expr.right, opts),
      };
    case "like":
      return {
        ...expr,
        expr: attachPhysicalSubqueries(expr.expr, opts),
        pattern: attachPhysicalSubqueries(expr.pattern, opts),
        escape: expr.escape ? attachPhysicalSubqueries(expr.escape, opts) : undefined,
      };
    case "collate":
      return { ...expr, expr: attachPhysicalSubqueries(expr.expr, opts) };
    case "is_null":
      return { ...expr, expr: attachPhysicalSubqueries(expr.expr, opts) };
    case "between":
      return {
        ...expr,
        expr: attachPhysicalSubqueries(expr.expr, opts),
        low: attachPhysicalSubqueries(expr.low, opts),
        high: attachPhysicalSubqueries(expr.high, opts),
      };
    case "in_list":
      return {
        ...expr,
        expr: attachPhysicalSubqueries(expr.expr, opts),
        list: expr.list.map((e) => attachPhysicalSubqueries(e, opts)),
      };
    case "case":
      return {
        ...expr,
        base: expr.base ? attachPhysicalSubqueries(expr.base, opts) : undefined,
        whens: expr.whens.map((w) => ({
          cond: attachPhysicalSubqueries(w.cond, opts),
          result: attachPhysicalSubqueries(w.result, opts),
        })),
        elseExpr: expr.elseExpr ? attachPhysicalSubqueries(expr.elseExpr, opts) : undefined,
      };
    case "cast":
      return { ...expr, expr: attachPhysicalSubqueries(expr.expr, opts) };
    case "func":
      return { ...expr, args: expr.args.map((a) => attachPhysicalSubqueries(a, opts)) };
  }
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
              keyCollations.push(resolveComparisonCollation(c.right, c.left));
              keyAffinities.push({ left: exprAffinity(c.right), right: exprAffinity(c.left) });
              continue;
            }
          }
          residuals.push(c);
        }

        if (leftKeys.length > 0) {
          return {
            kind: "hash_join",
            joinType: plan.joinType,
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
      const canPushPartialAgg =
        !disable &&
        input.kind === "coprocessor_scan" &&
        !input.coprocessorPlan.partialAgg &&
        !input.coprocessorPlan.topN &&
        input.coprocessorPlan.limit === undefined &&
        bareExprs.length === 0 &&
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
              hasGroupBy: plan.hasGroupBy,
            },
            outputTypes: columnTypesForSchema(partialSchema),
          },
          // RYOW フォールバック時は Worker 側で単一段階 (full) 集約を実行させるため、
          // Partial ではなく入力をそのまま返させる。
          // そのため PhysicalHashAgg 側は input が coprocessor_scan で実際に Copro 経路を走った場合のみ
          // final マージ、fallback に切り替わった場合は full 実行する設計にする (後段 operators.ts で統一処理)。
          fallbackPlan: input.fallbackPlan,
          schema: partialSchema,
        };
        return {
          kind: "hash_agg",
          input: partialCopro,
          groupBy,
          groupCollations: plan.groupCollations,
          aggregates,
          bareExprs: [],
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
      return {
        kind: "limit",
        input,
        limit: limitExpr,
        offset: offsetExpr,
        schema: plan.schema,
      };
    }

    case "distinct":
      return { kind: "distinct", input: lowerToPhysical(plan.input, opts), schema: plan.schema };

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
  }
}

/** 論理計画に全最適化パスを適用して論理計画を返す (EXPLAIN / テスト用)。 */
export function optimizeLogicalPlan(
  plan: LogicalPlan,
  opts: OptimizeOptions = {},
): LogicalPlan {
  if (opts.disableOptimizations) return plan;
  const evalCtx: EvalContext = { params: opts.params ?? [], nowMs: opts.nowMs };
  const foldParams = opts.params !== undefined;
  let cur = passConstantFold(plan, evalCtx, foldParams);
  cur = passPredicatePushdown(cur);
  cur = passColumnPruning(cur);
  return cur;
}

/** 論理計画を最適化し、実行可能な PhysicalPlan を生成する。 */
export function optimizeAndPlan(
  plan: LogicalPlan,
  opts: OptimizeOptions = {},
): PhysicalPlan {
  const optimized = optimizeLogicalPlan(plan, opts);
  return lowerToPhysical(optimized, opts);
}
