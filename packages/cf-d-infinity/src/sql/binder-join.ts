// FROM の結合 (INNER / LEFT / RIGHT / FULL / CROSS、NATURAL、USING) の束縛。
//
// RIGHT JOIN は左右を入れ替えた LEFT JOIN にし、列の並びを射影で戻す。計画の結合は INNER・LEFT・CROSS・FULL だけになる。
//
// USING と NATURAL で 1 つになった列は、式が指す列を書き換えない。結合の項 (`JoinItem`) に「この名前で結ばれた」印 (`using`)
// を付け、修飾のない名前を解くとき (`matchName`) と `*` を開くときに、SQLite の lookupName と同じ規則で決める:
// INNER / LEFT なら左の列、RIGHT なら右の列、FULL なら両方の coalesce。右の括弧の結合は 1 つの項で、中で決まった列を値に持つ。

import { SqlError, UnsupportedError } from "../errors";
import { asciiFold, sqlInt } from "../value";
import {
  bindExpr,
  extractKeywords,
  matchName,
  mergedExpr,
  type BindScope,
  type BindState,
  type JoinItem,
  type NameMatch,
  type RowidSource,
  type ClauseAggregate,
  type SelectAlias,
  type StarColumn,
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
  /** この結合の並びに RIGHT / FULL がある (右の括弧の中は別の並び)。 */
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
  /** `CROSS` と書かれている (`,` は含まない)。 */
  readonly cross: boolean;
}

/** 結合の語の並び (SQLite の sqlite3JoinType)。`LEFT RIGHT` は FULL と同じ。 */
export function parseJoinOperator(operator: Node | string): JoinOperator {
  if (operator === ",") return { kind: "CROSS", natural: false, cross: false };
  const kws = extractKeywords(operator as Node).filter((k) => k !== "JOIN");
  const has = (k: string) => kws.includes(k);
  const left = has("LEFT") || has("FULL");
  const right = has("RIGHT") || has("FULL");
  const inner = has("INNER") || has("CROSS");
  if ((inner && (left || right || has("OUTER"))) || (has("OUTER") && !left && !right)) {
    throw new SqlError(`unknown join type: ${kws.join(" ")}`);
  }
  const kind = left && right ? "FULL" : right ? "RIGHT" : left ? "LEFT" : has("CROSS") ? "CROSS" : "INNER";
  return { kind, natural: has("NATURAL"), cross: has("CROSS") };
}

/** 結合の並び (右の括弧と副問い合わせの中を除く) に RIGHT か FULL があるか。 */
export function hasRightJoin(node: Node): boolean {
  switch (node.type) {
    case "join_expr": {
      const { kind } = parseJoinOperator(node.operator);
      return kind === "RIGHT" || kind === "FULL" || hasRightJoin(node.left);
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

export const itemsOf = (scope: BindScope): readonly JoinItem[] => scope.items ?? [{ start: 0, end: scope.columns.length }];

/** 前に `by` 列を置いたスコープでの項。 */
export function shiftItem(item: JoinItem, by: number): JoinItem {
  const moved = (at: readonly number[]) => at.map((i) => i + by);
  return {
    ...item,
    start: item.start + by,
    end: item.end + by,
    ...(item.nested && {
      nested: {
        names: new Map([...item.nested.names].map(([name, m]) => [name, { ...m, at: moved(m.at) }])),
        star: item.nested.star.map((c) => ({ at: c.at + by, value: moved(c.value) })),
      },
    }),
  };
}

/** USING の比較で項の値になる列。同じ名前が 2 つ以上あれば最初のもの。 */
const firstMatch = (m: NameMatch): readonly number[] => (m.ambiguous ? m.at.slice(0, 1) : m.at);

/** 左にある同じ名前の列 (項ごと)。RIGHT / FULL を含む並びでは、どの項も USING で結ばれていなければならず、全部の coalesce になる。 */
function leftUsingColumns(name: string, left: BindScope, rightJoins: boolean): readonly (readonly number[])[] {
  const folded = asciiFold(name);
  const at: (readonly number[])[] = [];
  for (const item of itemsOf(left)) {
    const own = firstMatch(matchName({ ...left, items: [item] }, folded, undefined));
    if (own.length === 0 || left.columns[own[0]!]!.ftsHidden !== undefined) continue;
    if (at.length > 0 && !item.using?.names.has(folded)) throw new SqlError(`ambiguous reference to ${name} in USING()`);
    at.push(own);
    if (!rightJoins) break;
  }
  return at;
}

/** 右の表を 1 つの項にする。結合なら、中で解いた名前を持たせる。 */
function rightItem(right: BindScope, start: number): JoinItem {
  const range = { start: 0, end: right.columns.length };
  if (!right.items) return shiftItem(range, start);
  const names = new Map(right.columns.map((c) => [c.colName, matchName(right, c.colName, undefined)]));
  return shiftItem({ ...range, nested: { names, star: nestedStar(right, right.items) } }, start);
}

export function bindJoin(
  node: Node,
  left: BoundFromResult,
  right: BoundFromResult,
  state: BindState,
  outerScopes: readonly BindScope[],
  { rightJoins, aliases, clauseAggregates }: FromContext,
): BoundFromResult {
  const { kind, natural, cross } = parseJoinOperator(node.operator);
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
          ...(outerLeft ? { nullableFromOuterJoin: true } : {}),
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
      items: [
        ...itemsOf(left.scope).map((i) => (outerLeft ? { ...i, leftOfRightJoin: true } : i)),
        joined.size > 0 ? { ...rightAsItem, using: { kind: usingKind, names: joined } } : rightAsItem,
      ],
    };
  };
  const split = left.scope.columns.length;
  const names = usingNames(node, natural, left.scope, right.scope);
  const joined: ReadonlySet<string> = new Set(names.map(asciiFold));
  const usingKind = kind === "RIGHT" ? "right" : kind === "FULL" ? "full" : "left";
  const rightAsItem = rightItem(right.scope, split);
  const on = scopeAt(swapped ? rightWidth : 0, swapped ? 0 : leftWidth);

  const equalities = names.map((name): BoundExpr => {
    const l = leftUsingColumns(name, left.scope, rightJoins);
    const r = firstMatch(matchName(right.scope, asciiFold(name), undefined));
    if (l.length === 0 || r.length === 0) {
      throw new SqlError(`cannot join using column ${name} - column not present in both tables`);
    }
    // 括弧の中で 1 つになった列は、ただの coalesce() と同じで親和性を持たない。左の項どうしの coalesce だけが最初の列のものを持つ。
    const value = (at: readonly number[], by: number) => mergedExpr(at.map((i) => on.columns[i + by]!), 0);
    const args = l.map((at) => value(at, 0));
    return {
      kind: "binary",
      op: "=",
      left: args.length === 1 ? args[0]! : { kind: "func", name: "coalesce", args, usingColumn: true },
      right: value(r, split),
    };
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
    plan = { kind: "join", joinType, left: left.plan, right: right.plan, condition, ...(cross ? { orderPinned: true } : {}), schema };
  }

  return { plan, scope: scopeAt(0, leftWidth) };
}

/** `*` が開く列。USING で 1 つになった列は左の項だけに出る。 */
function starOf(scope: BindScope, items: readonly JoinItem[]): StarColumn[] {
  const out: StarColumn[] = [];
  items.forEach((item, index) => {
    const joined = new Set(item.using?.names);
    for (const c of itemStar(scope, item)) {
      // 右が括弧の結合で同じ名前の列を 2 つ以上持つとき、結ばれるのは最初の 1 つ。残りは出る。
      if (joined.delete(scope.columns[c.at]!.colName)) continue;
      out.push({ at: c.at, value: mergedLater(scope, items, index, c.at) ?? c.value });
    }
  });
  return out;
}

/** 右の括弧の結合が `*` に出す列。次の結合が USING で 1 つにする列を、項の列より先に並べる (SQLite の SF_NestedFrom)。 */
function nestedStar(scope: BindScope, items: readonly JoinItem[]): StarColumn[] {
  const out: StarColumn[] = [];
  const merged = new Set<string>();
  items.forEach((item, index) => {
    const next = items[index + 1]?.using?.names;
    for (const name of next ?? []) {
      const { at, ambiguous } = matchName(scope, name, undefined);
      if (ambiguous) throw new SqlError(`ambiguous column name: ${scope.columns[at[0]!]!.origColName}`);
      if (!merged.has(name)) out.push({ at: at[0]!, value: at });
      merged.add(name);
    }
    out.push(...itemStar(scope, item).filter((c) => {
      const name = scope.columns[c.at]!.colName;
      return !next?.has(name) && !item.using?.names.has(name);
    }));
  });
  return out;
}

function itemStar(scope: BindScope, item: JoinItem): readonly StarColumn[] {
  if (item.nested) return item.nested.star;
  const out: StarColumn[] = [];
  for (let i = item.start; i < item.end; i++) if (!scope.columns[i]!.hiddenFromStar) out.push({ at: i, value: [i] });
  return out;
}

/** 後ろの RIGHT / FULL の結合が USING でこの列を 1 つにしていれば、その値の列 (修飾のない名前と同じ)。 */
function mergedLater(scope: BindScope, items: readonly JoinItem[], index: number, at: number): readonly number[] | undefined {
  const c = scope.columns[at]!;
  if (!items[index]!.leftOfRightJoin || !items.slice(index + 1).some((i) => i.using?.names.has(c.colName))) return undefined;
  const m = matchName(scope, c.colName, undefined);
  if (m.ambiguous) throw new SqlError(`ambiguous column name: ${c.origColName}`);
  return m.at;
}

export interface StarExpansion {
  readonly column: ScopeColumn;
  readonly expr: BoundExpr;
}

const expand = (scope: BindScope, { at, value }: StarColumn): StarExpansion => ({
  column: scope.columns[at]!,
  expr: mergedExpr(value.map((i) => scope.columns[i]!), 0),
});

/** `*` を開く (SQLite の selectExpander)。 */
export const expandStar = (scope: BindScope): StarExpansion[] => starOf(scope, itemsOf(scope)).map((c) => expand(scope, c));

/** `表.*` を開く。右の括弧の中の表は、後ろの結合で 1 つになっていてもその表の列のまま。 */
export function expandTableStar(scope: BindScope, foldedTable: string): StarExpansion[] {
  const items = itemsOf(scope);
  const out: StarExpansion[] = [];
  items.forEach((item, index) => {
    for (let at = item.start; at < item.end; at++) {
      const c = scope.columns[at]!;
      if (c.tableAlias !== foldedTable || c.ftsHidden !== undefined || c.declaredHidden) continue;
      out.push(expand(scope, { at, value: (item.nested ? undefined : mergedLater(scope, items, index, at)) ?? [at] }));
    }
  });
  return out;
}
