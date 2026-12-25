// 索引で引ける列と乱数との比較 (`WHERE id = abs(random()) % 100 + 1`) は、乱数を文に 1 度だけ引く。
//
// SQLite は、こういう条件を索引の探索の始点にするので、右辺は 1 度しか評価されない。1 行を無作為に選ぶ書き方として使われて
// いる。行ごとに引き直すと、当たる行が 0 行にも数行にもなるうえ、表を全部読む。索引で引けない列との比較は、SQLite でも行ごとに
// 引き直す (`WHERE weight > abs(random()) % 100` は、行ごとの抽選である)。
//
// 最適化をしない実行でも答えの性質が変わらないように、最初に走る。相関副問い合わせの中では、計画を外側の行の間で使い回すので、引かずに行ごとの評価に残す。

import type { EvalContext } from "./expr-ir";
import { mapExpr, someExpr, type BoundExpr } from "./expr-ir";
import { VOLATILE_FUNCS, isVolatile, planIsVolatile } from "./connection-funcs";
import { planHasOuterRef } from "./binder-scope";
import { evalExprSync } from "./expr";
import { indexVisibleToQueries } from "./index-states";
import { combineConjuncts, foldConstantExpr, splitConjuncts } from "./optimizer-logical";
import type { LogicalPlan } from "./plan";

const SEEK_OPS: ReadonlySet<string> = new Set(["=", "IS", "<", "<=", ">", ">="]);

/** 計画の出力の列が、主キーか索引の先頭の列そのものか。 */
function leadsKey(plan: LogicalPlan, index: number): boolean {
  switch (plan.kind) {
    case "scan": {
      const slot = plan.columns[index]?.slotIndex;
      const { table } = plan;
      return (
        slot !== undefined &&
        (table.pkColumns[0]?.slotIndex === slot ||
          table.indexes.some((x) => indexVisibleToQueries(x) && x.keyColumns[0]?.slotIndex === slot))
      );
    }
    case "filter":
    case "subquery_scan":
      return leadsKey(plan.input, index);
    case "table_func":
      return index < plan.input.schema.length && leadsKey(plan.input, index);
    case "project": {
      const e = plan.exprs[index];
      return e?.kind === "col" && (e.outerDepth ?? 0) === 0 && leadsKey(plan.input, e.index);
    }
    case "join": {
      const width = plan.left.schema.length;
      return index < width ? leadsKey(plan.left, index) : leadsKey(plan.right, index - width);
    }
    default:
      return false;
  }
}

/** 行に依らず、乱数を含む式。 */
const drawable = (e: BoundExpr): boolean =>
  isVolatile(e) && !someExpr(e, (n) => n.kind === "col" || ("query" in n && n.kind !== "scalar_subquery") || (n.kind === "scalar_subquery" && n.correlated));

export function passVolatileSeek(plan: LogicalPlan, ctx: EvalContext, foldParams: boolean): LogicalPlan {
  if (!ctx.connection || !planIsVolatile(plan) || planHasOuterRef(plan)) return plan;

  const draw = (e: BoundExpr): BoundExpr => {
    const drawn = mapExpr(foldConstantExpr(e, ctx, foldParams), (n) =>
      n.kind === "func" && VOLATILE_FUNCS.has(n.name) && n.args.every((a) => a.kind === "literal")
        ? { kind: "literal", value: evalExprSync(n, [], ctx) }
        : n,
    );
    return foldConstantExpr(drawn, ctx, foldParams);
  };
  const conjunct = (c: BoundExpr, input: LogicalPlan): BoundExpr => {
    const isKey = (e: BoundExpr) => e.kind === "col" && (e.outerDepth ?? 0) === 0 && leadsKey(input, e.index);
    if (c.kind === "binary" && SEEK_OPS.has(c.op)) {
      if (isKey(c.left) && drawable(c.right)) return { ...c, right: draw(c.right) };
      if (isKey(c.right) && drawable(c.left)) return { ...c, left: draw(c.left) };
    }
    if (c.kind === "between" && !c.negated && isKey(c.expr)) {
      return { ...c, low: drawable(c.low) ? draw(c.low) : c.low, high: drawable(c.high) ? draw(c.high) : c.high };
    }
    return c;
  };
  const conjuncts = (e: BoundExpr, input: LogicalPlan): BoundExpr => combineConjuncts(splitConjuncts(e).map((c) => conjunct(c, input)))!;
  const visit = (p: LogicalPlan): LogicalPlan => {
    if (p.kind === "scan") return { ...p, predicates: p.predicates.map((c) => conjunct(c, p)) };
    if (p.kind === "filter") return { ...p, input: visit(p.input), predicate: conjuncts(p.predicate, p.input) };
    if (p.kind === "join") return { ...p, left: visit(p.left), right: visit(p.right), ...(p.condition ? { condition: conjuncts(p.condition, p) } : {}) };
    if ("left" in p) return { ...p, left: visit(p.left), right: visit(p.right) };
    if ("input" in p) return { ...p, input: visit(p.input) };
    return p;
  };
  return visit(plan);
}
