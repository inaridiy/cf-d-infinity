// 行値 `(a, b, …)` の束縛。
//
// 行値は独立した値を持たず、比較・BETWEEN・IS・IN・CASE・SET の中だけに現れる (SQLite と同じ。他の場所では
// "row value misused")。束縛の時に、列ごとの比較の AND / OR に直す。式の種類を増やさないので、述語の押し下げ・
// Coprocessor・索引の範囲 (`optimizer-spans.ts` が OR を枝ごとの区間に分ける) がそのまま使える。
//
// - `=` は AND、`!=` は OR。`(1, NULL) = (2, NULL)` は、先頭が違うので NULL ではなく 0 (3 値論理の AND がそのまま表す)。
// - `(a, b) < (x, y)` は `a < x OR (a = x AND b < y)`。NULL が混ざるときの値も SQLite と同じになる。
// - `IN (SELECT …)` は、`in_subquery` の `rest` に 2 列目以降を持たせる。`IN ((1, 2), …)` は `IN (VALUES (1, 2), …)` と同じもの
//   (SQLite の sqlite3ExprListToValues)。左辺は 1 度だけ評価し、右辺は全部の組を評価して、列の親和性と照合は VALUES の列から取る。
//   定数だけの一覧は、答えが変わらないときに限って比較の OR に開き、索引で引けるようにする。

import { SqlError } from "../errors";
import {
  BindState,
  bindExpr,
  planHasOuterRef,
  type BindExprOptions,
  type BindScope,
  subqueryScopes,
} from "./binder-scope";
import { isVolatile } from "./connection-funcs";
import { isNonThrowing } from "./decorrelate";
import { evalExprSync } from "./expr";
import { exprAffinity, exprCollationInfo, isBindTimeConstant, type BinaryOp, type BoundExpr } from "./expr-ir";
import { dropSortedSubtype } from "./json-subtype";
import type { Node } from "./parser";
import { subqueryResultColumn, type LogicalPlan } from "./plan";

/** 括弧を全部外した中身 (副問い合わせと行値の括弧も外す)。 */
function insideParens(node: Node): Node {
  let cur = node;
  while (cur.type === "paren_expr") cur = cur.expr;
  return cur;
}

/** 書かれた行値 `(x, y, …)` の項。1 項だけの括弧と、行値でない式は null。 */
export function rowValueItems(node: Node): Node[] | null {
  if (node.type !== "paren_expr") return null;
  const inner = insideParens(node);
  return inner.type === "list_expr" ? (inner.items as Node[]) : null;
}

export const rowValueMisused = (): SqlError => new SqlError("row value misused");

/** 副問い合わせの列 `column` の値。行値の各列は同じ `query` を指す (1 列だけなら `column` を持たない)。 */
export function scalarSubquery(query: LogicalPlan, column?: number): Extract<BoundExpr, { kind: "scalar_subquery" }> {
  return {
    kind: "scalar_subquery",
    query: dropSortedSubtype(query),
    correlated: planHasOuterRef(query),
    outputAffinity: subqueryResultColumn(query, column).affinity,
    ...(column !== undefined ? { column } : {}),
  };
}

/** 行値として読んだ式の各列。`(x, y)` はその項、`(SELECT x, y …)` は副問い合わせの各列、それ以外は 1 列の式。 */
export function bindRowOperand(node: Node, scope: BindScope, state: BindState, opts: BindExprOptions): BoundExpr[] {
  const items = rowValueItems(node);
  if (items) return items.map((it) => bindExpr(it, scope, state, opts));
  if (node.type === "paren_expr") {
    const inner = insideParens(node);
    if (inner.type === "select_stmt" || inner.type === "compound_select_stmt") {
      const query = state.hooks.bindQueryNode(inner, state, subqueryScopes(scope, opts));
      return query.schema.length === 1
        ? [scalarSubquery(query)]
        : query.schema.map((_, column) => scalarSubquery(query, column));
    }
  }
  return [bindExpr(node, scope, state, opts)];
}

/** 式を op でつなぐ。長い並びでも木の深さが対数で済むように、半分ずつにする。 */
export function combineBalanced(op: "AND" | "OR", exprs: readonly BoundExpr[]): BoundExpr {
  if (exprs.length === 1) return exprs[0]!;
  const mid = exprs.length >>> 1;
  return { kind: "binary", op, left: combineBalanced(op, exprs.slice(0, mid)), right: combineBalanced(op, exprs.slice(mid)) };
}

/** 両辺の列数が合わない比較の誤り。片方が 1 列だけの副問い合わせ・式でも、SQLite は行値の誤用と言う。 */
function checkSameWidth(left: readonly BoundExpr[], right: readonly BoundExpr[]): void {
  if (left.length === right.length) return;
  // 1 列の式と 2 列以上の副問い合わせは、副問い合わせの列数の誤りになる。
  for (const [a, b] of [[left, right], [right, left]] as const) {
    const first = b[0]!;
    if (a.length === 1 && a[0]!.kind !== "scalar_subquery" && first.kind === "scalar_subquery" && first.column !== undefined) {
      throw new SqlError(`sub-select returns ${b.length} columns - expected 1`);
    }
  }
  throw rowValueMisused();
}

/** 列ごとに束縛した両辺の比較 `left op right`。1 列どうしなら普通の比較になる。 */
export function compareRows(op: BinaryOp, left: readonly BoundExpr[], right: readonly BoundExpr[]): BoundExpr {
  checkSameWidth(left, right);
  const at = (o: BinaryOp, i: number): BoundExpr => ({ kind: "binary", op: o, left: left[i]!, right: right[i]! });
  const last = left.length - 1;
  switch (op) {
    case "=":
    case "IS":
      return combineBalanced("AND", left.map((_, i) => at(op, i)));
    case "!=":
    case "IS NOT":
      return combineBalanced("OR", left.map((_, i) => at(op, i)));
    case "<":
    case "<=":
    case ">":
    case ">=": {
      // 最後の列だけが等しい場合を含みうる。それより前の列は、狭義の大小か、等しくて次の列へ進むか。
      const strict: BinaryOp = op[0] as "<" | ">";
      let acc = at(op, last);
      for (let i = last - 1; i >= 0; i--) {
        acc = { kind: "binary", op: "OR", left: at(strict, i), right: { kind: "binary", op: "AND", left: at("=", i), right: acc } };
      }
      return acc;
    }
    default:
      throw rowValueMisused();
  }
}

/** `left [NOT] IN (定数の組のリスト)` を比較の OR に開く。 */
function inRowList(left: readonly BoundExpr[], rows: readonly (readonly BoundExpr[])[], negated: boolean): BoundExpr {
  if (rows.length === 0) return { kind: "in_list", expr: left[0]!, list: [], negated };
  const any = combineBalanced("OR", rows.map((r) => compareRows("=", left, r)));
  return negated ? { kind: "unary", op: "NOT", expr: any } : any;
}

/** 文面に並んだ組は、これを超えると OR に展開せず、副問い合わせとして突き合わせる。 */
const MAX_EXPANDED_ROWS = 1_000;

/** 親和性も照合も持たない定数なら、その値 (引数はそのまま)。他の式と、評価が誤りになる式は null。 */
function constantOf(e: BoundExpr): BoundExpr | null {
  if (e.kind === "literal" || e.kind === "param") return e;
  if (!isBindTimeConstant(e) || exprAffinity(e) !== null || exprCollationInfo(e)) return null;
  try {
    return { kind: "literal", value: evalExprSync(e, []) };
  } catch {
    return null;
  }
}

/** `left` を組ごとに評価し直しても、読み飛ばしても、答えが変わらないか。 */
const repeatable = (left: readonly BoundExpr[]): boolean => left.every((e) => isNonThrowing(e) && !isVolatile(e));

/** 2 列以上の行値を左辺に持つ `IN (副問い合わせ)`。 */
export function inRowSubquery(left: readonly BoundExpr[], query: LogicalPlan, negated: boolean): BoundExpr {
  if (query.schema.length !== left.length) {
    throw new SqlError(`sub-select returns ${query.schema.length} columns - expected ${left.length}`);
  }
  if (query.kind === "values" && query.rows.length <= MAX_EXPANDED_ROWS && repeatable(left)) {
    const rows = query.rows.map((r) => r.map(constantOf));
    if (rows.every((r): r is BoundExpr[] => r.every((e) => e !== null))) return inRowList(left, rows, negated);
  }
  const [first, ...rest] = left.map((expr, i) => {
    const rhs = subqueryResultColumn(query, i);
    return { expr, rhsAffinity: rhs.affinity, rhsCollation: rhs.collation };
  });
  return { kind: "in_subquery", ...first!, rest, query, negated, correlated: planHasOuterRef(query) };
}

/** 行値を左辺に持つ `IN (…)` のリスト。各要素は同じ列数の行値でなければならない。 */
export function bindInRowList(
  left: readonly BoundExpr[],
  elements: readonly Node[],
  negated: boolean,
  scope: BindScope,
  state: BindState,
  opts: BindExprOptions,
): BoundExpr {
  if (elements.length === 0) return inRowList(left, [], negated);
  const rows = elements.map((el): Node => {
    const items = rowValueItems(el);
    const n = items?.length ?? 1;
    if (n !== left.length) {
      throw new SqlError(`IN(...) element has ${n} term${n === 1 ? "" : "s"} - expected ${left.length}`);
    }
    return { type: "paren_expr", expr: { type: "list_expr", items: items! } };
  });
  const values: Node = { type: "select_stmt", clauses: [{ type: "values_clause", values: { type: "list_expr", items: rows } }] };
  return inRowSubquery(left, state.hooks.bindQueryNode(values, state, subqueryScopes(scope, opts)), negated);
}
