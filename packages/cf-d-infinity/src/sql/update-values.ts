// UPDATE の SET の値が、どの行も書き換えないうちに決まるかを判定する。
//
// SQLite は行を 1 つずつ書き換えながら、次の行の SET を評価する。だから SET の副問い合わせが更新する表を読むと、先に書き換わった
// 行が見える。例外は、文の中で 1 度しか作られないもので、書き換えが始まる前の中身のまま変わらない:
// - 相関のない副問い合わせ
// - 列を `=` で外側の値と比べる、外へ開けない導出表か CTE (SQLite は自動索引を 1 度だけ作る)。たとえば番号の振り直し
//   `WITH n AS (SELECT id, row_number() OVER (…) AS r FROM t) UPDATE t SET pos = (SELECT r FROM n WHERE n.id = t.id)`
//
// 更新する表をそのほかの形で読まなければ、値は書き換えの前に全部決めてよい。行ごとに副問い合わせを走らせずに、対象の行を選ぶ
// 計画の中で (非相関化した結合で) まとめて求められる。

import { exprHasOuterRef, forEachExpr, type BoundExpr } from "./expr-ir";
import { planHasOuterRef } from "./binder-scope";
import { splitConjuncts } from "./optimizer-logical";
import { mapPlanExprsAtDepth, type LogicalPlan } from "./plan";

/** `exprs` を、`tableId` の行を書き換える前にまとめて評価してよいか。 */
export function valuesFixedBeforeWrites(exprs: readonly BoundExpr[], tableId: number): boolean {
  return !exprs.some((e) => exprSeesWrites(e, tableId));
}

function exprSeesWrites(expr: BoundExpr, tableId: number): boolean {
  let sees = false;
  forEachExpr(expr, (e) => {
    if (e.kind !== "scalar_subquery" && e.kind !== "exists_subquery" && e.kind !== "in_subquery") return;
    if (e.correlated && planSeesWrites(e.query, tableId)) sees = true;
  });
  return sees;
}

function planSeesWrites(plan: LogicalPlan, tableId: number): boolean {
  if (plan.kind === "scan" && plan.tableId === tableId) return true;
  if (plan.kind === "filter" && plan.input.kind === "subquery_scan" && builtOnce(plan.input, plan.predicate)) {
    return exprSeesWrites(plan.predicate, tableId);
  }
  if (children(plan).some((p) => planSeesWrites(p, tableId))) return true;
  return ownExprs(plan).some((e) => exprSeesWrites(e, tableId));
}

/** 導出表が 1 度だけ作られるか: 相関がなく、外へ開けず、列のどれかを外側の値と `=` で比べている。 */
function builtOnce(derived: Extract<LogicalPlan, { kind: "subquery_scan" }>, predicate: BoundExpr): boolean {
  const isColumn = (e: BoundExpr) => e.kind === "col" && !e.outerDepth;
  const isOuter = (e: BoundExpr) => {
    let local = false;
    forEachExpr(e, (n) => {
      if (isColumn(n) || n.kind === "scalar_subquery" || n.kind === "exists_subquery" || n.kind === "in_subquery") local = true;
    });
    return !local && exprHasOuterRef(e);
  };
  return (
    !planHasOuterRef(derived.input) &&
    !flattens(derived.input) &&
    splitConjuncts(predicate).some(
      (c) => c.kind === "binary" && c.op === "=" && ((isColumn(c.left) && isOuter(c.right)) || (isColumn(c.right) && isOuter(c.left))),
    )
  );
}

/** SQLite が外の問い合わせへ開く形か (flattenSubquery)。開いた導出表は、行ごとに元の表を読む。 */
function flattens(plan: LogicalPlan): boolean {
  switch (plan.kind) {
    case "scan":
      return true;
    case "project":
    case "filter":
    case "sort":
    case "subquery_scan":
      return flattens(plan.input);
    case "join":
      return flattens(plan.left) && flattens(plan.right);
    case "compound":
      return plan.op === "UNION ALL" && flattens(plan.left) && flattens(plan.right);
    default:
      return false;
  }
}

function children(plan: LogicalPlan): LogicalPlan[] {
  return [
    ...("input" in plan ? [plan.input] : []),
    ...("left" in plan ? [plan.left, plan.right] : []),
    ...("arms" in plan ? plan.arms : []),
  ];
}

/** その節だけが持つ式 (入力の計画の式は含まない)。 */
function ownExprs(plan: LogicalPlan): BoundExpr[] {
  const none: LogicalPlan = { kind: "empty", schema: [] };
  const alone = {
    ...plan,
    ...("input" in plan ? { input: none } : {}),
    ...("left" in plan ? { left: none, right: none } : {}),
    ...("arms" in plan ? { arms: [] } : {}),
  } as LogicalPlan;
  const out: BoundExpr[] = [];
  mapPlanExprsAtDepth(alone, 0, (e) => {
    out.push(e);
    return e;
  });
  return out;
}
