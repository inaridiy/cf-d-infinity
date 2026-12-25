// 相関副問い合わせの、外側の値の束縛 (最適化の一部。`disableOptimizations` では使わない)。
//
// 入れ子のまま評価する相関副問い合わせは、外側の行ごとに内側の計画を走らせる。内側の走査の範囲は計画のときに決まるので、
// `内側の列 < 外側の値` のような条件は残余のフィルタにしかならず、行ごとに内側の表を読み切っていた
// (等値だけは correlated-lookup.ts が索引引きに直す)。
//
// 評価のときには、外側の値は定数である。そこで、比較の片辺が内側の裸の列、もう片辺が外側への参照だけでできているとき、
// 外側の辺をその値のリテラルに置き換えてから、内側を計画し直す。置き換えた後の条件は普通の `列 op 定数` なので、
// 索引の範囲・OR からの制約・部分索引・Region への条件の押し下げは、すべて普通の文と同じ経路が受け持つ。
//
// 置き換えるのは、比較の結果が変わらないと言えるときだけである:
// - 親和性: 元の比較が外側の値にだけ変換を掛ける (か、どちらにも掛けない) とき。変換した値をリテラルにする。
//   内側の列の値に変換が掛かる比較 (TEXT の列と数値の外側) は、リテラルにすると列の親和性がリテラルに掛かって逆になる。
// - 照合: 置き換えた後の比較が、元と同じ照合になるとき (外側が左辺の列で照合を持つ場合などは変わる)。
// - 外側の式が誤りを投げるときは、元のまま残す (内側の行に条件が届いたときにだけ投げるという挙動を変えない)。

import { bytesEqual } from "../codec/key";
import { applyAffinity, type Affinity, type SqlValue } from "../value";
import {
  comparisonAffinity,
  evalExprSync,
  exprAffinity,
  exprContainsSubquery,
  exprHasOuterRef,
  resolveComparisonCollation,
  someExpr,
  type BoundExpr,
  type EvalContext,
} from "./expr";
import type { TableSchema } from "../contracts/phase1";
import { isVolatile } from "./connection-funcs";
import { indexVisibleToQueries } from "./index-states";
import type { LogicalPlan } from "./plan";

type Comparison = Extract<BoundExpr, { kind: "binary" }>;

const COMPARISONS = new Set(["=", "<", "<=", ">", ">="]);
const RANGES = new Set(["<", "<=", ">", ">="]);

const isLocalColumn = (e: BoundExpr): e is Extract<BoundExpr, { kind: "col" }> =>
  e.kind === "col" && (e.outerDepth ?? 0) === 0 && e.affinity !== null;

/**
 * 内側の列を含まず、外側への参照だけでできている式か。乱数を含む式は、内側の行ごとに違う値になるので、
 * 1 度の評価の値に置き換えられない。
 */
const isOuterOnly = (e: BoundExpr) =>
  exprHasOuterRef(e) && !exprContainsSubquery(e) && !isVolatile(e) && !someExpr(e, (n) => n.kind === "col" && (n.outerDepth ?? 0) === 0);

function sameValue(a: SqlValue, b: SqlValue): boolean {
  if (a === null || b === null) return a === b;
  if (a.tag !== b.tag) return false;
  return a.tag === "blob" ? bytesEqual(a.value, (b as typeof a).value) : a.value === (b as typeof a).value;
}

/** 外側の値を、元の比較が掛ける変換を済ませたリテラルにする。比較の結果が変わりうるなら null。 */
function literalFor(columnAffinity: Affinity, outer: BoundExpr, ctx: EvalContext): BoundExpr | null {
  let value: SqlValue;
  try {
    value = evalExprSync(outer, [], ctx);
  } catch {
    return null;
  }
  const numeric = columnAffinity === "INTEGER" || columnAffinity === "REAL" || columnAffinity === "NUMERIC";
  const conversion = comparisonAffinity(columnAffinity, exprAffinity(outer));
  if (conversion === "NUMERIC") {
    // 内側の列が数値でなければ、変換は内側の値に掛かる。
    if (!numeric) return null;
    return { kind: "literal", value: applyAffinity(value, "NUMERIC") };
  }
  if (conversion === "TEXT") {
    if (columnAffinity !== "TEXT") return null;
    return { kind: "literal", value: applyAffinity(value, "TEXT") };
  }
  // 元の比較は変換しない。リテラルにすると列の親和性がリテラルに掛かるので、それが何も変えないときだけ置き換える。
  const applied = numeric ? applyAffinity(value, "NUMERIC") : columnAffinity === "TEXT" ? applyAffinity(value, "TEXT") : value;
  return sameValue(applied, value) ? { kind: "literal", value } : null;
}

function bindComparison(e: Comparison, ctx: EvalContext): BoundExpr {
  const outerOnRight = isLocalColumn(e.left) && isOuterOnly(e.right);
  if (!outerOnRight && !(isLocalColumn(e.right) && isOuterOnly(e.left))) return e;
  const column = (outerOnRight ? e.left : e.right) as Extract<BoundExpr, { kind: "col" }>;
  const literal = literalFor(column.affinity!, outerOnRight ? e.right : e.left, ctx);
  if (!literal) return e;
  const bound: Comparison = outerOnRight ? { ...e, right: literal } : { ...e, left: literal };
  return resolveComparisonCollation(bound.left, bound.right) === resolveComparisonCollation(e.left, e.right) ? bound : e;
}

function bindExpr(e: BoundExpr, ctx: EvalContext): BoundExpr {
  if (e.kind === "binary" && (e.op === "AND" || e.op === "OR")) {
    const left = bindExpr(e.left, ctx);
    const right = bindExpr(e.right, ctx);
    return left === e.left && right === e.right ? e : { ...e, left, right };
  }
  if (e.kind === "binary" && COMPARISONS.has(e.op)) return bindComparison(e, ctx);
  if (e.kind === "between" && isLocalColumn(e.expr)) {
    // `x BETWEEN lo AND hi` は `x >= lo AND x <= hi` と同じ 2 つの比較。
    const bindBound = (bound: BoundExpr): BoundExpr => {
      if (!isOuterOnly(bound)) return bound;
      const cmp = bindComparison({ kind: "binary", op: ">=", left: e.expr, right: bound }, ctx) as Comparison;
      return cmp.right;
    };
    const low = bindBound(e.low);
    const high = bindBound(e.high);
    return low === e.low && high === e.high ? e : { ...e, low, high };
  }
  return e;
}

/** 式が見る行 (計画 input の出力) の列 index が、表の列をそのまま通したものなら、その表と slot。 */
function tableColumnOf(plan: LogicalPlan, index: number): { readonly table: TableSchema; readonly slotIndex: number } | null {
  switch (plan.kind) {
    case "scan": {
      const column = plan.columns[index];
      return column && column.ftsScore === undefined && column.slotIndex >= 0 ? { table: plan.table, slotIndex: column.slotIndex } : null;
    }
    case "filter":
    case "sort":
    case "limit":
    case "distinct":
      return tableColumnOf(plan.input, index);
    case "join": {
      const width = plan.left.schema.length;
      return index < width ? tableColumnOf(plan.left, index) : tableColumnOf(plan.right, index - width);
    }
    default:
      return null;
  }
}

/** 主キーか、問い合わせから見える索引の列か。範囲の条件が、読む区間を狭めうる。 */
function isKeyColumn(at: { readonly table: TableSchema; readonly slotIndex: number } | null): boolean {
  if (!at) return false;
  const { table, slotIndex } = at;
  return (
    table.pkColumns.some((c) => c.slotIndex === slotIndex) ||
    table.indexes.some((ix) => indexVisibleToQueries(ix) && ix.keyColumns.some((c) => !c.expr && c.slotIndex === slotIndex))
  );
}

/**
 * 束縛で内側の走査の範囲が変わりうる条件か: 内側の表の、主キーか索引の列と、外側の式の、範囲の比較を含む。
 * 索引のない列への範囲は、束縛しても読む行が変わらない。行ごとに計画し直す分だけ遅くなるので、数えない。
 */
function hasBindableRange(e: BoundExpr, rows: LogicalPlan): boolean {
  const keyed = (column: BoundExpr, outer: BoundExpr) => isLocalColumn(column) && isOuterOnly(outer) && isKeyColumn(tableColumnOf(rows, column.index));
  if (e.kind === "binary" && (e.op === "AND" || e.op === "OR")) return hasBindableRange(e.left, rows) || hasBindableRange(e.right, rows);
  if (e.kind === "binary" && RANGES.has(e.op)) return keyed(e.left, e.right) || keyed(e.right, e.left);
  return e.kind === "between" && (keyed(e.expr, e.low) || keyed(e.expr, e.high));
}

/**
 * 計画の Filter と結合条件を、同じ問い合わせの段の中だけたどる。導出表・複合・入れ子の副問い合わせの中には入らない
 * (外側への参照の深さが、その段からの数え方になる)。
 */
function mapConditions(plan: LogicalPlan, fn: (e: BoundExpr, rows: LogicalPlan) => BoundExpr): LogicalPlan {
  switch (plan.kind) {
    case "filter": {
      const input = mapConditions(plan.input, fn);
      const predicate = fn(plan.predicate, plan.input);
      return input === plan.input && predicate === plan.predicate ? plan : { ...plan, input, predicate };
    }
    case "join": {
      const left = mapConditions(plan.left, fn);
      const right = mapConditions(plan.right, fn);
      const condition = plan.condition ? fn(plan.condition, plan) : undefined;
      return left === plan.left && right === plan.right && condition === plan.condition ? plan : { ...plan, left, right, condition };
    }
    case "project":
    case "aggregate":
    case "sort":
    case "limit":
    case "distinct":
    case "window": {
      const input = mapConditions(plan.input, fn);
      return input === plan.input ? plan : { ...plan, input };
    }
    default:
      return plan;
  }
}

/** 相関副問い合わせを、外側の行ごとに計画し直す値打ちがあるか。等値だけの相関は、計画のときに索引引きへ直っている。 */
export function hasBindableOuterRange(plan: LogicalPlan): boolean {
  let found = false;
  mapConditions(plan, (e, rows) => {
    if (hasBindableRange(e, rows)) found = true;
    return e;
  });
  return found;
}

/** 外側の値が分かった評価の時点で、内側の列との比較の外側の辺をリテラルに置き換える。 */
export function bindOuterComparisons(plan: LogicalPlan, ctx: EvalContext): LogicalPlan {
  return mapConditions(plan, (e) => bindExpr(e, ctx));
}
