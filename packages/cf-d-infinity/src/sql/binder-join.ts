// FROM の結合 (INNER / LEFT / RIGHT / FULL / CROSS、NATURAL、USING) の束縛。
//
// RIGHT JOIN は左右を入れ替えた LEFT JOIN にし、列の並びを射影で戻す。計画の結合は INNER・LEFT・CROSS・FULL だけになる。
//
// USING と NATURAL で 1 つになった列は、式が指す列を書き換えない。右の表の列に「この名前で結ばれた」印 (`using`) を付け、
// 修飾のない名前を解くとき (`mergedColumns`) と `*` を開くときに、SQLite の lookupName と同じ規則で決める:
// INNER / LEFT なら左の列、RIGHT なら右の列、FULL なら両方の coalesce。

import { SqlError, UnsupportedError } from "../errors";
import { asciiFold, sqlInt } from "../value";
import {
  bindExpr,
  extractKeywords,
  mergedColumns,
  mergedExpr,
  type BindScope,
  type BindState,
  type RowidSource,
  type ClauseAggregate,
  type SelectAlias,
  type ScopeColumn,
} from "./binder-scope";
import type { BoundExpr } from "./expr-ir";
import { combineConjuncts } from "./optimizer-logical";
import type { Node } from "./parser";
import { colRefOfOutput, type JoinType, type LogicalPlan } from "./plan";

export interface BoundFromResult {
  readonly plan: LogicalPlan;
  readonly scope: BindScope;
  /**
   * 表値関数で、引数が左の行に依る。input なら左の計画を関数の入力にする。on なら `引数の列 = value` を結合の条件に足す
   * (value は左の表の列の上の式)。
   */
  readonly lateral?: { readonly kind: "input" } | { readonly kind: "on"; readonly argColumn: number; readonly value: BoundExpr };
}

/** FROM の全体に関わる事柄。 */
export interface FromContext {
  /** RIGHT / FULL の結合がある。 */
  readonly rightJoins: boolean;
  /** ON から見える SELECT の別名。 */
  readonly aliases?: ReadonlyMap<string, SelectAlias>;
  /** ON に書いた集約の控え (BindExprOptions.clauseAggregates)。 */
  readonly clauseAggregates?: ClauseAggregate[];
}

/** 表の形の PRAGMA の、引数の列が引数と同じ名前かの条件。 */
export const pragmaArgEquals = (argColumn: number, value: BoundExpr): BoundExpr => ({
  kind: "binary",
  op: "=",
  left: { kind: "col", index: argColumn, affinity: "TEXT", collation: "NOCASE", name: "arg" },
  right: value,
});

export type JoinKind = JoinType | "RIGHT";

interface JoinOperator {
  readonly kind: JoinKind;
  readonly natural: boolean;
}

/** 結合の語の並び (SQLite の sqlite3JoinType)。`LEFT RIGHT` は FULL と同じ。 */
export function parseJoinOperator(operator: Node | string): JoinOperator {
  if (operator === ",") return { kind: "CROSS", natural: false };
  const kws = extractKeywords(operator as Node).filter((k) => k !== "JOIN");
  const has = (k: string) => kws.includes(k);
  const left = has("LEFT") || has("FULL");
  const right = has("RIGHT") || has("FULL");
  const inner = has("INNER") || has("CROSS");
  if ((inner && (left || right || has("OUTER"))) || (has("OUTER") && !left && !right)) {
    throw new SqlError(`unknown join type: ${kws.join(" ")}`);
  }
  const kind = left && right ? "FULL" : right ? "RIGHT" : left ? "LEFT" : has("CROSS") ? "CROSS" : "INNER";
  return { kind, natural: has("NATURAL") };
}

/** FROM の木 (副問い合わせの中を除く) に RIGHT か FULL の結合があるか。 */
export function hasRightJoin(node: Node): boolean {
  switch (node.type) {
    case "join_expr": {
      const { kind } = parseJoinOperator(node.operator);
      return kind === "RIGHT" || kind === "FULL" || hasRightJoin(node.left) || hasRightJoin(node.right);
    }
    case "alias":
    case "paren_expr":
      return hasRightJoin(node.expr);
    default:
      return false;
  }
}

/** USING / NATURAL で結ぶ列の名前 (右の表の宣言のまま、または USING に書かれたまま)。 */
function usingNames(node: Node, natural: boolean, left: BindScope, right: BindScope): string[] {
  const spec = node.specification as Node | undefined;
  if (natural) {
    if (spec) throw new SqlError("a NATURAL join may not have an ON or USING clause");
    const names = new Map<string, string>();
    for (const c of right.columns) {
      if (c.ftsHidden !== undefined || c.hiddenFromStar || names.has(c.colName)) continue;
      if (left.columns.some((l) => l.ftsHidden === undefined && !l.declaredHidden && l.colName === c.colName)) names.set(c.colName, c.origColName);
    }
    return [...names.values()];
  }
  if (spec?.type !== "join_using_specification") return [];
  return (spec.expr.expr.items as Node[]).map((id) => id.name as string);
}

/** 左にある同じ名前の列。RIGHT / FULL を含む FROM では、どれも USING で結ばれていなければならず、全部の coalesce になる。 */
function leftUsingColumn(name: string, columns: readonly ScopeColumn[], rightJoins: boolean): BoundExpr | null {
  const folded = asciiFold(name);
  const matches = columns.filter((c) => c.ftsHidden === undefined && c.colName === folded);
  if (matches.length === 0) return null;
  if (!rightJoins) return mergedExpr([matches[0]!], 0);
  if (matches.slice(1).some((c) => !c.using)) throw new SqlError(`ambiguous reference to ${name} in USING()`);
  return asUsingColumn(mergedExpr(matches, 0));
}

const asUsingColumn = (e: BoundExpr): BoundExpr => (e.kind === "func" ? { ...e, usingColumn: true } : e);

export function bindJoin(
  node: Node,
  left: BoundFromResult,
  right: BoundFromResult,
  state: BindState,
  outerScopes: readonly BindScope[],
  { rightJoins, aliases, clauseAggregates }: FromContext,
): BoundFromResult {
  const { kind, natural } = parseJoinOperator(node.operator);
  const leftWidth = left.plan.schema.length;
  const rightWidth = right.plan.schema.length;
  const swapped = kind === "RIGHT";
  const outerLeft = kind === "RIGHT" || kind === "FULL";
  const outerRight = kind === "LEFT" || kind === "FULL";

  // 条件は、計画の結合が見る並び (RIGHT なら右の表が先) で束縛する。
  const scopeAt = (leftShift: number, rightShift: number): BindScope => {
    const column = (c: ScopeColumn, by: number): ScopeColumn =>
      c.ftsHidden === undefined ? { ...c, index: c.index + by } : c;
    const rowid = (r: RowidSource, by: number): RowidSource => ({ ...r, materialize: () => r.materialize() + by });
    return {
      columns: [
        ...left.scope.columns.map((c) => ({
          ...column(c, leftShift),
          ...(outerLeft ? { nullableFromOuterJoin: true, leftOfRightJoin: true } : {}),
        })),
        ...right.scope.columns.map((c) => ({
          ...column(c, rightShift),
          ...(outerRight ? { nullableFromOuterJoin: true } : {}),
        })),
      ],
      rowidSources: [
        ...left.scope.rowidSources.map((r) => rowid(r, leftShift)),
        ...right.scope.rowidSources.map((r) => rowid(r, rightShift)),
      ],
      outerScopes,
    };
  };
  const on = scopeAt(swapped ? rightWidth : 0, swapped ? 0 : leftWidth);
  const split = left.scope.columns.length;

  const names = usingNames(node, natural, left.scope, right.scope);
  const equalities = names.map((name): BoundExpr => {
    const l = leftUsingColumn(name, on.columns.slice(0, split), rightJoins);
    const r = mergedColumns({ ...on, columns: on.columns.slice(split) }, asciiFold(name), undefined);
    if (!l || r.columns.length === 0) {
      throw new SqlError(`cannot join using column ${name} - column not present in both tables`);
    }
    return { kind: "binary", op: "=", left: l, right: asUsingColumn(mergedExpr(r.ambiguous ? [r.columns[0]!] : r.columns, 0)) };
  });
  let condition: BoundExpr | undefined =
    node.specification?.type === "join_on_specification"
      ? bindExpr(node.specification.expr, aliases ? { ...on, aliases } : on, state, { allowAgg: false, clauseAggregates })
      : combineConjuncts(equalities);
  // 左の行がない出力 (RIGHT / FULL) では、引数の値が決まらない。
  if (right.lateral && outerLeft) throw new UnsupportedError(`${kind} JOIN with a table-valued function that refers to the table on its left`);
  if (right.lateral?.kind === "on") {
    condition = combineConjuncts([...(condition ? [condition] : []), pragmaArgEquals(leftWidth + right.lateral.argColumn, right.lateral.value)]);
  }

  let joinType: JoinType = kind === "RIGHT" ? "LEFT" : kind;
  if (joinType === "CROSS" && condition !== undefined) joinType = "INNER";
  if ((joinType === "LEFT" || joinType === "FULL") && condition === undefined) {
    condition = { kind: "literal", value: sqlInt(1n) };
  }

  const schema = [...left.plan.schema, ...right.plan.schema];
  let plan: LogicalPlan;
  if (right.lateral?.kind === "input" && right.plan.kind === "table_func") {
    // 引数が左の表の列を指す表値関数は、左の行を入力にする 1 つの節になる。
    const outer = joinType === "LEFT";
    plan = { ...right.plan, input: left.plan, joinType: outer ? "LEFT" : "INNER", ...(outer && condition ? { condition } : {}), schema };
    if (!outer && condition) plan = { kind: "filter", input: plan, predicate: condition, schema };
  } else if (swapped) {
    const joined: LogicalPlan = {
      kind: "join",
      joinType,
      left: right.plan,
      right: left.plan,
      condition,
      schema: [...right.plan.schema, ...left.plan.schema],
    };
    plan = {
      kind: "project",
      input: joined,
      exprs: schema.map((c, i) => colRefOfOutput(i < leftWidth ? i + rightWidth : i - leftWidth, c)),
      schema,
    };
  } else {
    plan = { kind: "join", joinType, left: left.plan, right: right.plan, condition, schema };
  }

  // 右が括弧の結合で同じ名前の列を 2 つ以上持つとき、結ばれるのは最初の 1 つ。残りは `*` に出て、修飾のない名前は
  // INNER / LEFT では左の列のまま、RIGHT / FULL では曖昧になる (SQLite と同じ)。
  const unjoined = new Set(names.map(asciiFold));
  const joinedBy = new Set(unjoined);
  const scope = scopeAt(0, leftWidth);
  return {
    plan,
    scope: {
      ...scope,
      columns: scope.columns.map((c, i) => {
        if (i < split || c.ftsHidden !== undefined || c.using !== undefined || !joinedBy.has(c.colName)) return c;
        if (unjoined.delete(c.colName)) {
          return { ...c, hiddenFromStar: true, using: kind === "RIGHT" ? "right" : kind === "FULL" ? "full" : "left" };
        }
        return outerLeft ? c : { ...c, qualifiedOnly: true };
      }),
    },
  };
}

/**
 * `*` か `表.*` が開いた列 `c` を読む式。後ろの RIGHT / FULL の結合が USING でこの列を 1 つにしていれば、修飾のない名前と
 * 同じ式になる (SQLite の selectExpander)。
 */
export function starColumnExpr(c: ScopeColumn, scope: BindScope): BoundExpr {
  const at = scope.columns.indexOf(c);
  const merged = c.leftOfRightJoin && scope.columns.some((d, i) => i > at && d.using !== undefined && d.colName === c.colName);
  if (!merged) return mergedExpr([c], 0);
  const m = mergedColumns(scope, c.colName, undefined);
  if (m.ambiguous) throw new SqlError(`ambiguous column name: ${c.origColName}`);
  return mergedExpr(m.columns, 0);
}
