// UPDATE の SET が更新する表そのものを読むとき、どの時点の行を見るかを決める。
//
// SQLite は行を主キーの順に 1 つずつ書き換えながら、次の行の SET を評価する。だから SET の副問い合わせが更新する表を読むと、先に
// 書き換わった行が見える。例外は、文の中で 1 度しか作られず、作られた時の中身のまま変わらないものである:
// - 相関のない副問い合わせ
// - 列を `=` で外側の値と比べる、外へ開けない導出表か CTE (SQLite は自動索引を 1 度だけ作る)。たとえば番号の振り直し
//   `WITH n AS (SELECT id, row_number() OVER (…) AS r FROM t) UPDATE t SET pos = (SELECT r FROM n WHERE n.id = t.id)`
//
// ただし「1 度」は、初めて要る時である。最初の行で必ず評価される所 (`first`) にあれば、書き換えが始まる前の中身になる。CASE の後の
// 枝や coalesce の後の引数にあれば、何行か書き換えた後の中身になることがある。
//
// どの副問い合わせも書き換え前の中身を見るか、初めて走るまで表を変えないなら、値は先に全部決めてよい (valuesFixedBeforeWrites)。行ごとに副問い合わせを走らせずに、
// 対象の行を選ぶ計画の中で (非相関化した結合で) まとめて求められる。そうでなければ、行ごとに評価する。

import { exprHasOuterRef, mapChildExprs, mapExpr, someExpr, type BoundExpr } from "./expr-ir";
import { evaluationOrder, LAZY_FUNCS, nullDecides } from "./expr";
import { planHasOuterRef } from "./binder-scope";
import { readsRowsAsStored } from "./decorrelate";
import { splitConjuncts } from "./optimizer-logical";
import { mapPlanExprsAtDepth, type LogicalPlan } from "./plan";

type SubqueryScan = Extract<LogicalPlan, { kind: "subquery_scan" }>;

interface Assignment {
  readonly column: { readonly slotIndex: number };
  readonly expr: BoundExpr;
}

/** SET の値を、`tableId` の行を書き換える前にまとめて評価してよいか。 */
export function valuesFixedBeforeWrites(assignments: readonly Assignment[], tableId: number): boolean {
  if (!assignments.some((a) => exprSeesWrites(a.expr, tableId, true))) return true;
  return assignments.length === 1 && unchangedUntilRead(assignments[0]!.expr, assignments[0]!.column.slotIndex, tableId);
}

/**
 * 更新する表を読む部分を評価しない行では、列 `slot` に元の値をそのまま入れるか。それなら、その部分を初めて評価するまで表は変わらず、
 * 先にまとめて評価しても同じ中身を見る。`pos = CASE WHEN g = 1 THEN (番号) ELSE pos END` と `pos = coalesce(pos, (最大) + 1)` が当たる。
 */
function unchangedUntilRead(e: BoundExpr, slot: number, tableId: number): boolean {
  const same = (x: BoundExpr) => x.kind === "col" && !x.outerDepth && x.index === slot;
  const reads = (x: BoundExpr) => someExpr(x, (n) => "query" in n && planReads(n.query, tableId));
  const fixedOnceRun = (x: BoundExpr) => !exprSeesWrites(x, tableId, true);
  /** どれか 1 つだけを評価する枝。 */
  const branches = (conds: readonly BoundExpr[], results: readonly BoundExpr[]) => {
    const reading = results.filter(reads);
    return !conds.some(reads) && reading.length === 1 && fixedOnceRun(reading[0]!) && results.every((r) => r === reading[0] || same(r));
  };
  if (e.kind === "case" && e.elseExpr)
    return branches([...(e.base ? [e.base] : []), ...e.whens.map((w) => w.cond)], [...e.whens.map((w) => w.result), e.elseExpr]);
  if (e.kind !== "func") return false;
  if (e.name === "iif" && e.args.length === 3) return branches(e.args.slice(0, 1), e.args.slice(1));
  if (e.name !== "coalesce" && e.name !== "ifnull") return false;
  // 左から順に、NULL でない値に当たるまで評価する。
  const at = e.args.findIndex(reads);
  return at >= 0 && e.args.slice(0, at).every(same) && fixedOnceRun(e.args[at]!) && !e.args.slice(at + 1).some(reads);
}

/** `first`: この式は、最初の行で必ず評価される。 */
function exprSeesWrites(e: BoundExpr, tableId: number, first: boolean): boolean {
  if ("query" in e) {
    if (e.correlated ? planSeesWrites(e.query, tableId, first) : !first && planReads(e.query, tableId)) return true;
  }
  const always = first ? evaluatedAlways(e) : [];
  let sees = false;
  mapChildExprs(e, (child) => {
    sees ||= exprSeesWrites(child, tableId, always.includes(child));
    return child;
  });
  return sees;
}

/** 式が評価されるときに、必ず評価される子。残りは、ほかの子の値によって飛ばされうる。 */
function evaluatedAlways(e: BoundExpr): readonly BoundExpr[] {
  switch (e.kind) {
    case "case":
      return [...(e.base ? [e.base] : []), e.whens[0]!.cond];
    case "between":
      return [e.expr, e.low];
    case "in_list":
      return [e.expr];
    case "binary": {
      const [head, last] = evaluationOrder(e);
      const runsBoth = e.op !== "AND" && e.op !== "OR" && (!nullDecides(e.op) || (head.kind === "literal" && head.value !== null));
      return runsBoth ? [head, last] : [head];
    }
    case "func":
      return LAZY_FUNCS.has(e.name) ? e.args.slice(0, 1) : e.args;
    default: {
      const all: BoundExpr[] = [];
      mapChildExprs(e, (child) => (all.push(child), child));
      return all;
    }
  }
}
const isSubquery = (e: BoundExpr) => "query" in e;

/** 計画のどこか (副問い合わせの中も含む) で、表を読むか。 */
function planReads(plan: LogicalPlan, tableId: number): boolean {
  return (
    (plan.kind === "scan" && plan.tableId === tableId) ||
    children(plan).some((p) => planReads(p, tableId)) ||
    ownExprs(plan).some((e) => someExpr(e, (n) => "query" in n && planReads(n.query, tableId)))
  );
}

/** 相関のある副問い合わせの計画。中の式は、行がなければ評価されないので、最初の行で必ず評価されるとは言えない。 */
function planSeesWrites(plan: LogicalPlan, tableId: number, first: boolean): boolean {
  if (plan.kind === "scan" && plan.tableId === tableId) return true;
  if (plan.kind === "filter" && plan.input.kind === "subquery_scan" && builtOnce(plan.input, plan.predicate))
    return (!first && planReads(plan.input, tableId)) || exprSeesWrites(plan.predicate, tableId, false);
  const below = children(plan);
  return (
    below.some((p) => planSeesWrites(p, tableId, first && below.length === 1)) || ownExprs(plan).some((e) => exprSeesWrites(e, tableId, false))
  );
}

/**
 * 導出表が 1 度だけ作られるか: 相関がなく、外へ開けず、列のどれかを外側の値と `=` で比べている。行が少ないと分かっている導出表に
 * SQLite は索引を作らず、行ごとに作り直す。外側の値だけの条件があると、偽の間は作られない。
 */
function builtOnce(derived: SubqueryScan, predicate: BoundExpr): boolean {
  const isColumn = (e: BoundExpr) => e.kind === "col" && !e.outerDepth;
  const isLocal = (e: BoundExpr) => someExpr(e, (n) => isColumn(n) || isSubquery(n));
  const isOuter = (e: BoundExpr) => !isLocal(e) && exprHasOuterRef(e);
  const terms = splitConjuncts(predicate);
  return (
    !planHasOuterRef(derived.input) &&
    !readsRowsAsStored(derived.input) &&
    !hasFewRows(derived.input) &&
    terms.every(isLocal) &&
    terms.some((c) => c.kind === "binary" && c.op === "=" && ((isColumn(c.left) && isOuter(c.right)) || (isColumn(c.right) && isOuter(c.left))))
  );
}

/** SQLite が索引を作らないほど行が少ないと、計画だけから分かるか。1 行の集約と、小さい LIMIT。 */
function hasFewRows(plan: LogicalPlan): boolean {
  switch (plan.kind) {
    case "aggregate":
      return !plan.hasGroupBy;
    case "limit":
      return (plan.limit.kind === "literal" && plan.limit.value?.tag === "int" && plan.limit.value.value >= 0n && plan.limit.value.value < 8n) || hasFewRows(plan.input);
    case "project":
    case "filter":
    case "sort":
    case "distinct":
    case "window":
    case "subquery_scan":
      return hasFewRows(plan.input);
    default:
      return false;
  }
}

/**
 * 行ごとに評価する SET のために、相関のある副問い合わせの中で「1 度だけ作られるもの」(導出表と、相関のない副問い合わせ) が更新する
 * 表を読むなら、初めて読まれた時の行を文の終わりまで覚える節 (plan.ts の Shared) に挟む。外側の行ごとに計画し直すので、挟まないと、
 * そのたびに作り直して、途中まで書き換わった行を見る。
 */
export function keepBuiltOnce(exprs: readonly BoundExpr[], tableId: number): BoundExpr[] {
  // 束縛器が CTE に付ける番号は 1 から増えるので、負の数はぶつからない。
  let key = 0;
  const once = (input: LogicalPlan): LogicalPlan =>
    planReads(input, tableId) ? { kind: "shared", key: --key, input, always: true, schema: input.schema } : input;
  const inPlan = (plan: LogicalPlan): LogicalPlan => mapPlanExprsAtDepth(keepDerived(plan), 0, (e) => inExpr(e, true));
  const keepDerived = (plan: LogicalPlan): LogicalPlan => {
    if (plan.kind === "filter" && plan.input.kind === "subquery_scan" && builtOnce(plan.input, plan.predicate))
      return { ...plan, input: { ...plan.input, input: once(plan.input.input) } };
    if ("left" in plan) return { ...plan, left: keepDerived(plan.left), right: keepDerived(plan.right) };
    return "input" in plan ? { ...plan, input: keepDerived(plan.input) } : plan;
  };
  /** `nested`: 相関のある副問い合わせの中。外にある相関のない副問い合わせは、式の評価が覚える。 */
  const inExpr = (expr: BoundExpr, nested: boolean): BoundExpr =>
    mapExpr(expr, (e) => (!("query" in e) ? e : e.correlated ? { ...e, query: inPlan(e.query) } : nested ? { ...e, query: once(e.query) } : e));
  return exprs.map((e) => inExpr(e, false));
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
