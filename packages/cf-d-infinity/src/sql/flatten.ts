// 導出表 (FROM の副問い合わせ・CTE・VIEW) を、それを読む問い合わせに溶かす最適化パス。`disableOptimizations` では走らない。
//
//   Filter(a = 1, SubqueryScan(Project([x.a, x.b + 1], Filter(x.d, Scan(x)))))
//     →  Project([x.a, x.b + 1], Filter(x.a = 1, Filter(x.d, Scan(x))))
//
// 後のパス (押し下げ・非相関化・索引選択・Coprocessor) は「走査・絞り込み・結合・射影」の決まった並びを探すので、間に射影が
// 挟まるだけで索引も LIMIT の打ち切りも効かなくなる。導出表の中の射影を外へ出し、外側の射影と 1 つにまとめれば、VIEW を読む文は
// 書き下した文と同じ計画になる。
//
// 進め方: 下から順に見て、導出表の中身が射影なら SubqueryScan(Project(E, x)) のまま「開いた導出表」として上に渡す。受け取った節 N は、
// 列の参照を E の式に置き換えて x の上に移り、射影をさらに上へ渡す。射影か集約に着いたら、そこで 1 つになる。
//
// 置き換えられないとき (E が副問い合わせか乱数を含む、LEFT JOIN の右で NULL の行を補う前後で値が変わる) は、導出表をそのまま残す。
// 答えは同じで、導出表の境目が残るだけである。
//
// 並べ替え: SQL は、結合の入力や、上で並べ直す入力の順序を定めない。SQLite と同じく、そこにある導出表の ORDER BY (LIMIT の
// ないもの) は捨てる。

import { readsConnection } from "./connection-funcs";
import { collectColRefs } from "./expr";
import { exprContainsSubquery, exprHasOuterRef, mapAggCallExprs, mapExpr, mapExprTopDown, someExpr, type BoundExpr } from "./expr-ir";
import { combineConjuncts, splitConjuncts } from "./optimizer-logical";
import {
  colRefOfOutput,
  mapPlanExprsAtDepth,
  mapRecursive,
  mapWindowCallExprs,
  windowCallExprs,
  type LogicalPlan,
} from "./plan";

type Col = Extract<BoundExpr, { kind: "col" }>;
type Project = Extract<LogicalPlan, { kind: "project" }>;
type Join = Extract<LogicalPlan, { kind: "join" }>;

/** 計画の中 (副問い合わせの中も含む) に導出表があるか。 */
function hasDerivedTable(plan: LogicalPlan): boolean {
  let found = false;
  const visit = (p: LogicalPlan): void => {
    if (found) return;
    if (p.kind === "subquery_scan") found = true;
    else if ("input" in p) {
      visit(p.input);
      if (p.kind === "recursive") p.arms.forEach(visit);
    }
    else if ("left" in p) (visit(p.left), visit(p.right));
  };
  visit(plan);
  if (found) return true;
  mapPlanExprsAtDepth(plan, 0, (e) => {
    someExpr(e, (n) => (found ||= "query" in n && hasDerivedTable(n.query)));
    return e;
  });
  return found;
}

/**
 * 導出表を溶かした計画を返す。prune は列の刈り込みで、先に使わない列の式を落としておく (LEFT JOIN の右の導出表は、残った列が
 * 全て表の列なら溶かせる)。
 */
export function passFlatten(plan: LogicalPlan, prune: (plan: LogicalPlan) => LogicalPlan): LogicalPlan {
  return hasDerivedTable(plan) ? flatten(prune(plan), false) : plan;
}

/** 開いた導出表なら、その射影。 */
const opened = (p: LogicalPlan): Project | null =>
  p.kind === "project" ? p : p.kind === "subquery_scan" && p.input.kind === "project" ? p.input : null;
const open = (exprs: readonly BoundExpr[], schema: LogicalPlan["schema"], input: LogicalPlan): LogicalPlan => ({
  kind: "subquery_scan",
  alias: "",
  schema,
  input: { kind: "project", input, exprs, schema },
});

const isLocalCol = (e: BoundExpr): e is Col => e.kind === "col" && (e.outerDepth ?? 0) === 0;
/** 参照のある場所へ移しても、何度書いても、値の変わらない式か。 */
const isMovable = (e: BoundExpr): boolean => !exprContainsSubquery(e) && !readsConnection(e);

/** 入力の行 (depth 段だけ外側の行) を指す列参照を replace で置き換える。相関副問い合わせの中の参照も含む。 */
export function mapInputCols(expr: BoundExpr, replace: (col: Col, depth: number) => BoundExpr, depth = 0): BoundExpr {
  const inQuery = (q: LogicalPlan) => mapPlanExprsAtDepth(q, depth + 1, (e, d) => mapInputCols(e, replace, d));
  return mapExprTopDown(expr, (n) => {
    if (n.kind === "col") return (n.outerDepth ?? 0) === depth ? replace(n, depth) : n;
    if (n.kind === "scalar_subquery" || n.kind === "exists_subquery") return { ...n, query: inQuery(n.query) };
    if (n.kind === "in_subquery") {
      const rest = n.rest?.map((c) => ({ ...c, expr: mapInputCols(c.expr, replace, depth) }));
      return { ...n, expr: mapInputCols(n.expr, replace, depth), ...(rest ? { rest } : {}), query: inQuery(n.query) };
    }
    return null;
  });
}

const shiftCols = (e: BoundExpr, by: number): BoundExpr => (by === 0 ? e : mapInputCols(e, (c) => ({ ...c, index: c.index + by })));

/** 射影 exprs の出力を指す式を、射影の入力を指す式に直す。直せない列を指していれば null。 */
export function through(expr: BoundExpr, exprs: readonly BoundExpr[]): BoundExpr | null {
  let ok = true;
  const out = mapInputCols(expr, (col, depth) => {
    const e = exprs[col.index];
    if (!e) return (ok = false), col;
    // 比較に使う親和性と照合は、参照が持つもの (導出表の列のもの) のままにする。表の列と同じなら、位置だけを替える。
    if (isLocalCol(e) && e.affinity === col.affinity && e.collation === col.collation) return { ...col, index: e.index };
    if (!isMovable(e)) return (ok = false), col;
    const moved = depth === 0 ? e : mapExpr(e, (n) => (n.kind === "col" ? { ...n, outerDepth: (n.outerDepth ?? 0) + depth } : n));
    return { kind: "derived_col", expr: moved, affinity: col.affinity, collation: col.collation };
  });
  return ok ? out : null;
}

function throughAll(list: readonly BoundExpr[], exprs: readonly BoundExpr[]): BoundExpr[] | null {
  const out: BoundExpr[] = [];
  for (const e of list) {
    const moved = through(e, exprs);
    if (!moved) return null;
    out.push(moved);
  }
  return out;
}

const conjunctsOf = (e: BoundExpr | undefined): BoundExpr[] => (e ? splitConjuncts(e) : []);

/** free は、この計画の行の順序が上の答えに影響しないこと。 */
function flatten(plan: LogicalPlan, free: boolean): LogicalPlan {
  const q = (e: BoundExpr): BoundExpr => mapExpr(e, (n) => ("query" in n ? { ...n, query: flatten(n.query, false) } : n));
  switch (plan.kind) {
    case "scan":
    case "empty":
      return plan;
    case "values":
      return { ...plan, rows: plan.rows.map((r) => r.map(q)) };
    // 別の参照と行を分け合うので、外側に溶かさない。読む場所が 1 つだけと分かった CTE (Shared.uses) は、分け合う相手が
    // いないので、節を外して普通の導出表として扱う。
    case "shared":
      if (!plan.always && plan.uses && plan.uses.count < 2) return flatten(plan.input, free);
      return { ...plan, input: flatten(plan.input, false) };
    case "subquery_scan": {
      const input = flatten(plan.input, free);
      return input.kind === "subquery_scan" ? input : { ...plan, input };
    }
    case "filter":
      return flattenFilter({ ...plan, input: flatten(plan.input, free), predicate: q(plan.predicate) });
    case "project":
      return flattenProject({ ...plan, input: flatten(plan.input, free), exprs: plan.exprs.map(q) });
    case "join": {
      const next: Join = { ...plan, left: flatten(plan.left, true), right: flatten(plan.right, true) };
      return flattenJoin(plan.condition ? { ...next, condition: q(plan.condition) } : next);
    }
    case "aggregate": {
      const mapped = mapAggregate(plan, q)!;
      const input = flatten(plan.input, false);
      const p = opened(input);
      const merged = p && mapAggregate(mapped, (e) => through(e, p.exprs));
      return merged ? { ...merged, input: p.input } : { ...mapped, input };
    }
    case "window": {
      const calls = plan.calls.map((c) => mapWindowCallExprs(c, q));
      const input = flatten(plan.input, false);
      const p = opened(input);
      if (!p || calls.some((c) => windowCallExprs(c).some((e) => through(e, p.exprs) === null))) return { ...plan, input, calls };
      const width = p.input.schema.length;
      const outputs = plan.schema.slice(input.schema.length);
      return open(
        [...p.exprs, ...outputs.map((c, i) => colRefOfOutput(width + i, c))],
        plan.schema,
        {
          ...plan,
          input: p.input,
          calls: calls.map((c) => mapWindowCallExprs(c, (e) => through(e, p.exprs)!)),
          schema: [...p.input.schema, ...outputs],
        },
      );
    }
    case "sort":
      if (free) return flatten(plan.input, true);
      return { ...plan, input: flatten(plan.input, true), orderBy: plan.orderBy.map((o) => ({ ...o, expr: q(o.expr) })) };
    case "limit":
      return { ...plan, input: flatten(plan.input, false), limit: q(plan.limit), ...(plan.offset ? { offset: q(plan.offset) } : {}) };
    case "distinct":
      return { ...plan, input: flatten(plan.input, false) };
    case "table_func":
      return flattenTableFunc({
        ...plan,
        input: flatten(plan.input, false),
        args: plan.args.map(q),
        ...(plan.condition ? { condition: q(plan.condition) } : {}),
      });
    case "recursive":
      return mapRecursive(plan, (p) => flatten(p, false), q);
    case "working_scan":
      return plan;
    case "compound":
    case "semi_join":
      return { ...plan, left: flatten(plan.left, false), right: flatten(plan.right, false) };
  }
}

type Aggregate = Extract<LogicalPlan, { kind: "aggregate" }>;
function mapAggregate(plan: Aggregate, fn: (e: BoundExpr) => BoundExpr | null): Aggregate | null {
  let ok = true;
  const f = (e: BoundExpr): BoundExpr => fn(e) ?? ((ok = false), e);
  const next: Aggregate = {
    ...plan,
    groupBy: plan.groupBy.map(f),
    aggregates: plan.aggregates.map((a) => mapAggCallExprs(a, f)),
    bareExprs: plan.bareExprs.map(f),
  };
  return ok ? next : null;
}

function flattenFilter(plan: Extract<LogicalPlan, { kind: "filter" }>): LogicalPlan {
  const p = opened(plan.input);
  if (!p) return plan;
  const stay: BoundExpr[] = [];
  const down: BoundExpr[] = [];
  for (const c of conjunctsOf(plan.predicate)) {
    const moved = through(c, p.exprs);
    if (moved) down.push(moved);
    else stay.push(c);
  }
  const predicate = combineConjuncts(down);
  if (!predicate) return plan;
  const next = open(p.exprs, p.schema, { kind: "filter", input: p.input, predicate, schema: p.input.schema });
  const rest = combineConjuncts(stay);
  return rest ? { ...plan, input: next, predicate: rest } : next;
}

function flattenProject(plan: Project): LogicalPlan {
  const p = opened(plan.input);
  if (!p) return plan;
  // 動かせない式 (副問い合わせ・乱数) も、出力の列として 1 度だけ読むなら、そのまま出力の式になる。
  const uses = new Map<number, number>();
  for (const e of plan.exprs) mapInputCols(e, (c) => (uses.set(c.index, (uses.get(c.index) ?? 0) + 1), c));
  const exprs: BoundExpr[] = [];
  for (const e of plan.exprs) {
    const source = isLocalCol(e) ? p.exprs[e.index] : undefined;
    const moved = source && (isMovable(source) || uses.get((e as Col).index) === 1) ? source : through(e, p.exprs);
    if (!moved) return plan;
    exprs.push(moved);
  }
  return { ...plan, input: p.input, exprs };
}

function flattenJoin(plan: Join): LogicalPlan {
  let l = opened(plan.left);
  let r = opened(plan.right);
  // LEFT JOIN の右と FULL JOIN の両側の行は、相手がなければ全て NULL になる。式は NULL の行からも値を作り得るので、列だけの射影に限る。
  const nullable = (p: Project | null) => p !== null && !p.exprs.every(isLocalCol);
  if (plan.joinType === "FULL" && nullable(l)) l = null;
  if ((plan.joinType === "LEFT" || plan.joinType === "FULL") && nullable(r)) r = null;
  if (!l && !r) return rotateJoin(plan);
  const left = l ? l.input : plan.left;
  const right = r ? r.input : plan.right;
  const width = left.schema.length;
  const columns = (p: Project | null, side: LogicalPlan) => p?.exprs ?? side.schema.map((c, i) => colRefOfOutput(i, c));
  const exprs = [...columns(l, plan.left), ...columns(r, plan.right).map((e) => shiftCols(e, width))];
  const condition = plan.condition && through(plan.condition, exprs);
  if (condition === null) return plan;
  const { condition: _, ...rest } = plan;
  const joined = rotateJoin({ ...rest, left, right, schema: [...left.schema, ...right.schema], ...(condition ? { condition } : {}) });
  return open(exprs, plan.schema, joined);
}

/** 左の行を入力にする表値関数。関数の列は、入力の列の後ろに続く。 */
function flattenTableFunc(plan: Extract<LogicalPlan, { kind: "table_func" }>): LogicalPlan {
  const p = opened(plan.input);
  const args = p && throughAll(plan.args, p.exprs);
  if (!args) return plan;
  const outputs = plan.schema.slice(plan.input.schema.length);
  const exprs = [...p.exprs, ...outputs.map((c, i) => colRefOfOutput(p.input.schema.length + i, c))];
  const condition = plan.condition && through(plan.condition, exprs);
  if (condition === null) return plan;
  return open(exprs, plan.schema, { ...plan, input: p.input, args, ...(condition ? { condition } : {}), schema: [...p.input.schema, ...outputs] });
}

/**
 * `A ⋈ (B ⋈ C)` を、書き下した `A JOIN B JOIN C` と同じ `(A ⋈ B) ⋈ C` に直す。索引で引く結合は、右が 1 つの表のときだけ選べる。
 * 列の並びは変わらない。A と B を結ぶ条件がなければ、直積になるので直さない。
 */
function rotateJoin(plan: Join): Join {
  const { left: a, right: bc } = plan;
  if (plan.joinType === "LEFT" || plan.joinType === "FULL" || bc.kind !== "join" || bc.joinType === "FULL") return plan;
  const { left: b, right: c } = bc;
  const wa = a.schema.length;
  const wab = wa + b.schema.length;
  const refs = (e: BoundExpr): number[] | null => {
    if (exprContainsSubquery(e) || exprHasOuterRef(e)) return null;
    const out = new Set<number>();
    collectColRefs(e, out);
    return [...out];
  };
  const within = (e: BoundExpr) => refs(e)?.every((i) => i < wab) ?? false;
  const links = (e: BoundExpr) => within(e) && refs(e)!.some((i) => i < wa) && refs(e)!.some((i) => i >= wa);
  const outer = conjunctsOf(plan.condition);
  const inner = conjunctsOf(bc.condition).map((e) => shiftCols(e, wa));
  // 内側が LEFT JOIN なら、C を見る条件を結合の前には掛けられない。
  if (!outer.some(links) || (bc.joinType === "LEFT" && !outer.every(within))) return plan;
  // `CROSS JOIN` の印は、組み直した結合のどちらにも残す。
  const pinned = plan.orderPinned || bc.orderPinned ? { orderPinned: true } : {};
  const join = (joinType: Join["joinType"], left: LogicalPlan, right: LogicalPlan, on: BoundExpr[]): Join => {
    const condition = combineConjuncts(on);
    const schema = [...left.schema, ...right.schema];
    return { kind: "join", joinType: joinType === "LEFT" ? "LEFT" : condition ? "INNER" : "CROSS", left, right, schema, ...(condition ? { condition } : {}), ...pinned };
  };
  if (bc.joinType === "LEFT") return join("LEFT", rotateJoin(join("INNER", a, b, outer)), c, inner);
  const all = [...outer, ...inner];
  return join("INNER", rotateJoin(join("INNER", a, b, all.filter(within))), c, all.filter((e) => !within(e)));
}
