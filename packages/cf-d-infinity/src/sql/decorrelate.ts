// 相関副問い合わせの非相関化 (最適化パス。`disableOptimizations` では走らない)。
//
// 外側の行ごとに内側の計画を評価する入れ子の形を、結合 1 回に直す。
// - WHERE の最上位の連言にある EXISTS / NOT EXISTS → ハッシュ準結合 SEMI / ANTI。
// - IN (副問い合わせ) → SEMI。NOT IN → ANTI_NULL_AWARE (SQLite の NULL の 3 値論理をそのまま保つ)。
//   非相関の IN / NOT IN も相関の鍵が 0 個の場合として同じ演算子にする。
// - 相関スカラー集約 (SELECT count(*) / total / avg / min / max ... WHERE 内側 = 外側) → 内側の鍵で先に
//   GROUP BY した HashAgg との LEFT JOIN。一致する群が無い外側の行には空集合の集約値 (count → 0、
//   total → 0.0、他は NULL) を返す。
//
// 書き換えは内側の形が許可リストに合うときだけ行い、それ以外は入れ子の評価に残す:
// - 内側の最上位から順に、射影・DISTINCT・ORDER BY (EXISTS / IN のみ) と WHERE の Filter だけを剥がす。
//   LIMIT / OFFSET、外側への参照を持つ集約や窓、2 段以上外への参照、入れ子の相関副問い合わせは書き換えない。
// - 相関の条件は `内側の式 = 外側の式` だけを鍵にする。照合は書かれた向きで決め (`resolveComparisonCollation`)、
//   親和性は両辺のものをそのまま鍵に持つので、比較は入れ子の `=` と同じ。それ以外の相関条件は残差
//   (SEMI / ANTI のみ。NOT IN とスカラー集約では書き換えない)。
// - スカラー集約は「群の等しさ = 比較の等しさ」のときだけ先に集約できる。群の照合を比較の照合にそろえ、
//   内側の鍵の値に親和性変換が掛かる組 (外側が数値で内側が TEXT / 親和性なし、外側が TEXT で内側が親和性なし)
//   は書き換えない。また、外側のどの行も参照しない群まで評価するので、評価で誤りを起こしうる集約は書き換えない:
//   sum() (int64 の溢れ)、group_concat (順序依存)、誤りを投げうる関数・演算子を引数や FILTER に持つもの。
// - 書き換えた結合は左に行が無ければ右を作らない (lazyBuild)。
// - 外側の入力 X は書き換え後も出力の先頭列のままにする (同じ Filter / Project の複数の副問い合わせを順に直せる)。

import { createAggAccumulator } from "./aggregates";
import {
  exprAffinity,
  exprCollationInfo,
  exprContainsSubquery,
  exprHasOuterRef,
  mapExpr,
  mapExprTopDown,
  resolveComparisonCollation,
  someExpr,
  type BoundAggCall,
  type BoundExpr,
} from "./expr-ir";
import { planHasOuterRef } from "./binder-scope";
import type { Affinity, Collation } from "../value";
import type { HashKeyAffinity, LogicalPlan, OutputColumn, SemiJoinType } from "./plan";

function splitConjuncts(expr: BoundExpr): BoundExpr[] {
  if (expr.kind === "binary" && expr.op === "AND") {
    return [...splitConjuncts(expr.left), ...splitConjuncts(expr.right)];
  }
  return [expr];
}

function combineConjuncts(exprs: readonly BoundExpr[]): BoundExpr | undefined {
  if (exprs.length === 0) return undefined;
  let acc = exprs[0]!;
  for (let i = 1; i < exprs.length; i++) acc = { kind: "binary", op: "AND", left: acc, right: exprs[i]! };
  return acc;
}

function identityCols(schema: readonly OutputColumn[]): BoundExpr[] {
  return schema.map((c, i) => ({ kind: "col", index: i, affinity: c.affinity, collation: c.collation, name: c.name }));
}

/** 1 段外 (outerDepth = 1) の参照を現在の行 (outerDepth = 0) へ付け替える。2 段以上外は呼び出し側で除いてある。 */
function rebaseOuterToLocal(e: BoundExpr): BoundExpr {
  return mapExpr(e, (n) => {
    if (n.kind !== "col" || (n.outerDepth ?? 0) !== 1) return n;
    const { outerDepth: _d, ...rest } = n;
    return rest;
  });
}

function hasLocalCols(e: BoundExpr): boolean {
  return someExpr(e, (n) => n.kind === "col" && (n.outerDepth ?? 0) === 0);
}

function hasDeepOuterRef(e: BoundExpr): boolean {
  return someExpr(e, (n) => n.kind === "col" && (n.outerDepth ?? 0) >= 2);
}

const NUMERIC_AFFINITIES = new Set<Affinity>(["INTEGER", "REAL", "NUMERIC"]);
const isNumeric = (a: Affinity | null) => a !== null && NUMERIC_AFFINITIES.has(a);
const isNone = (a: Affinity | null) => a === null || a === "BLOB";

/** 誤りを投げない式だけからなるか (スカラー集約の引数・FILTER 用の許可リスト)。 */
const NON_THROWING_FUNCS = new Set([
  "coalesce",
  "ifnull",
  "nullif",
  "iif",
  "typeof",
  "length",
  "lower",
  "upper",
  "trim",
  "ltrim",
  "rtrim",
  "instr",
  "replace",
  "hex",
  "quote",
  "sign",
]);
function isNonThrowing(e: BoundExpr): boolean {
  return !someExpr(e, (n) => {
    switch (n.kind) {
      case "literal":
      case "param":
      case "col":
      case "unary":
      case "collate":
      case "is_null":
      case "between":
      case "in_list":
      case "case":
      case "cast":
        return false;
      case "binary":
        return n.op === "->" || n.op === "->>";
      case "like":
        return n.escape !== undefined;
      case "func":
        return !NON_THROWING_FUNCS.has(n.name);
      default:
        return true;
    }
  });
}

interface KeyPair {
  /** 外側の式 (現在の行へ付け替え済み、X の列を指す)。 */
  readonly outer: BoundExpr;
  /** 内側の式 (内側の基底の列を指す)。 */
  readonly inner: BoundExpr;
  /** 書かれた向きで内側が左辺だったか。 */
  readonly innerOnLeft: boolean;
  readonly collation: Collation;
  readonly outerAff: Affinity | null;
  readonly innerAff: Affinity | null;
}

interface InnerShape {
  /** 鍵以外の内側だけの条件を載せた右側の計画。 */
  readonly right: LogicalPlan;
  readonly keys: KeyPair[];
  /** 鍵以外の相関条件 (外側は付け替え前の outerDepth = 1、内側は 0)。 */
  readonly residual: BoundExpr[];
}

/**
 * Filter の連なりを剥がして基底まで下り、連言を「内側だけ」「鍵」「残差」に分ける。
 * 基底 (と剥がした Filter の内側だけの条件) に外側への参照があれば null。
 */
function analyzeFilterChain(node: LogicalPlan): InnerShape | null {
  const conjuncts: BoundExpr[] = [];
  let cur = node;
  while (cur.kind === "filter") {
    conjuncts.push(...splitConjuncts(cur.predicate));
    cur = cur.input;
  }
  const base = cur;
  if (planHasOuterRef(base)) return null;
  const local: BoundExpr[] = [];
  const keys: KeyPair[] = [];
  const residual: BoundExpr[] = [];
  for (const c of conjuncts) {
    if (!exprHasOuterRef(c)) {
      local.push(c);
      continue;
    }
    if (exprContainsSubquery(c) || hasDeepOuterRef(c)) return null;
    if (c.kind === "binary" && c.op === "=") {
      const lLocal = hasLocalCols(c.left);
      const rLocal = hasLocalCols(c.right);
      const lOuter = exprHasOuterRef(c.left);
      const rOuter = exprHasOuterRef(c.right);
      const collation = resolveComparisonCollation(c.left, c.right);
      if (lLocal && !lOuter && rOuter && !rLocal) {
        keys.push({
          outer: rebaseOuterToLocal(c.right),
          inner: c.left,
          innerOnLeft: true,
          collation,
          outerAff: exprAffinity(c.right),
          innerAff: exprAffinity(c.left),
        });
        continue;
      }
      if (rLocal && !rOuter && lOuter && !lLocal) {
        keys.push({
          outer: rebaseOuterToLocal(c.left),
          inner: c.right,
          innerOnLeft: false,
          collation,
          outerAff: exprAffinity(c.left),
          innerAff: exprAffinity(c.right),
        });
        continue;
      }
    }
    residual.push(c);
  }
  const pred = combineConjuncts(local);
  const right: LogicalPlan = pred ? { kind: "filter", input: base, predicate: pred, schema: base.schema } : base;
  return { right, keys, residual };
}

/** 残差を準結合の結合行 (左 = X の leftWidth 列、右 = 内側) の上の式に直す。 */
function residualOnCombined(residual: readonly BoundExpr[], leftWidth: number): BoundExpr | undefined {
  const mapped = residual.map((r) =>
    mapExpr(r, (n) => {
      if (n.kind !== "col") return n;
      const d = n.outerDepth ?? 0;
      if (d === 0) return { ...n, index: n.index + leftWidth };
      if (d === 1) {
        const { outerDepth: _d, ...rest } = n;
        return rest;
      }
      return n;
    }),
  );
  return combineConjuncts(mapped);
}

/** EXISTS / IN の内側から、値に影響しない射影・DISTINCT・ORDER BY を剥がす。IN では射影の 1 式を返す。 */
function stripForSemi(
  q: LogicalPlan,
  mode: "exists" | "in",
): { node: LogicalPlan; inValue?: BoundExpr } | null {
  let node = q;
  while (node.kind === "distinct" || node.kind === "sort" || (mode === "exists" && node.kind === "project")) {
    if (node.kind === "project" && node.exprs.some((e) => exprHasOuterRef(e) || exprContainsSubquery(e))) {
      return null;
    }
    node = node.input;
  }
  if (mode === "exists") return { node };
  if (node.kind !== "project" || node.exprs.length !== 1) return null;
  const v = node.exprs[0]!;
  if (exprHasOuterRef(v) || exprContainsSubquery(v)) return null;
  return { node: node.input, inValue: v };
}

/** 連言 1 つを X との準結合に直せれば、その計画 (出力は X と同じ列) を返す。 */
function trySemiJoin(c: BoundExpr, x: LogicalPlan): LogicalPlan | null {
  let e = c;
  let flip = false;
  if (e.kind === "unary" && e.op === "NOT" && e.expr.kind === "exists_subquery") {
    e = e.expr;
    flip = true;
  }
  const leftWidth = x.schema.length;
  if (e.kind === "exists_subquery") {
    if (!e.correlated) return null;
    const stripped = stripForSemi(e.query, "exists");
    if (!stripped) return null;
    const shape = analyzeFilterChain(stripped.node);
    if (!shape || shape.keys.length === 0) return null;
    if (shape.keys.some((k) => exprContainsSubquery(k.outer) || exprContainsSubquery(k.inner))) return null;
    const anti = e.negated !== flip;
    return buildSemiJoin(anti ? "ANTI" : "SEMI", x, shape.right, shape.keys, residualOnCombined(shape.residual, leftWidth));
  }
  if (e.kind === "in_subquery") {
    if (exprContainsSubquery(e.expr) || exprHasOuterRef(e.expr)) return null;
    const stripped = stripForSemi(e.query, "in");
    if (!stripped) return null;
    const shape = analyzeFilterChain(stripped.node);
    if (!shape) return null;
    if (e.negated && shape.residual.length > 0) return null;
    if (shape.keys.some((k) => exprContainsSubquery(k.outer) || exprContainsSubquery(k.inner))) return null;
    const lhsInfo = exprCollationInfo(e.expr);
    const inKey: KeyPair = {
      outer: e.expr,
      inner: stripped.inValue!,
      innerOnLeft: false,
      collation: lhsInfo ? lhsInfo.collation : e.rhsCollation,
      outerAff: exprAffinity(e.expr),
      innerAff: e.rhsAffinity,
    };
    return buildSemiJoin(
      e.negated ? "ANTI_NULL_AWARE" : "SEMI",
      x,
      shape.right,
      [...shape.keys, inKey],
      e.negated ? undefined : residualOnCombined(shape.residual, leftWidth),
    );
  }
  return null;
}

function buildSemiJoin(
  joinType: SemiJoinType,
  left: LogicalPlan,
  right: LogicalPlan,
  keys: readonly KeyPair[],
  residual: BoundExpr | undefined,
): LogicalPlan {
  const keyAffinities: HashKeyAffinity[] = keys.map((k) => ({ left: k.outerAff, right: k.innerAff }));
  return {
    kind: "semi_join",
    joinType,
    left,
    right,
    leftKeys: keys.map((k) => k.outer),
    rightKeys: keys.map((k) => k.inner),
    keyCollations: keys.map((k) => k.collation),
    keyAffinities,
    ...(residual ? { residual } : {}),
    schema: left.schema,
  };
}

/** 内側の鍵の値に親和性変換が掛かるか (掛かると群の等しさと比較の等しさがずれる)。 */
function innerSideCoerced(k: KeyPair): boolean {
  if (isNumeric(k.outerAff) && (k.innerAff === "TEXT" || isNone(k.innerAff))) return true;
  if (k.outerAff === "TEXT" && isNone(k.innerAff)) return true;
  return false;
}

const PREGROUPABLE_AGGS = new Set(["count", "total", "avg", "min", "max"]);

/**
 * 相関スカラー集約を X との LEFT JOIN に直す。成功すれば新しい X (先頭は元の X の列、最後に値の列) と、
 * 副問い合わせの代わりに使う列参照を返す。
 */
function tryScalarAggregate(
  sub: Extract<BoundExpr, { kind: "scalar_subquery" }>,
  x: LogicalPlan,
): { plan: LogicalPlan; ref: BoundExpr } | null {
  if (!sub.correlated) return null;
  const proj = sub.query;
  if (proj.kind !== "project" || proj.exprs.length !== 1) return null;
  const out = proj.exprs[0]!;
  const agg = proj.input;
  if (out.kind !== "col" || (out.outerDepth ?? 0) !== 0) return null;
  if (agg.kind !== "aggregate" || agg.hasGroupBy || agg.groupBy.length > 0 || agg.bareExprs.length > 0) return null;
  const call: BoundAggCall | undefined = agg.aggregates[out.index];
  if (!call || !PREGROUPABLE_AGGS.has(call.func)) return null;
  const callExprs = [...call.args, ...(call.filter ? [call.filter] : [])];
  if (callExprs.some((a) => exprHasOuterRef(a) || exprContainsSubquery(a) || !isNonThrowing(a))) return null;
  const shape = analyzeFilterChain(agg.input);
  if (!shape || shape.keys.length === 0 || shape.residual.length > 0) return null;
  if (shape.keys.some((k) => innerSideCoerced(k) || exprContainsSubquery(k.outer) || exprContainsSubquery(k.inner))) {
    return null;
  }

  const xWidth = x.schema.length;
  const nKeys = shape.keys.length;
  const grouped: LogicalPlan = {
    kind: "aggregate",
    input: shape.right,
    groupBy: shape.keys.map((k) => k.inner),
    groupCollations: shape.keys.map((k) => k.collation),
    aggregates: [call],
    bareExprs: [],
    hasGroupBy: true,
    schema: [
      ...shape.keys.map((k, g) => ({
        name: `__dc_grp_${g}`,
        affinity: k.innerAff ?? "BLOB",
        collation: k.collation,
        hasCollation: true,
      })),
      { name: "__dc_agg", affinity: (call.func === "count" ? "INTEGER" : "NUMERIC") as Affinity, collation: call.collation },
    ],
  };
  // 結合条件は元の `=` と同じ向き・同じ照合の情報で書く (内側の列は元の内側の式の照合を引き継ぐ)。
  const condition = combineConjuncts(
    shape.keys.map((k, g): BoundExpr => {
      const info = exprCollationInfo(k.inner);
      const col: BoundExpr = {
        kind: "col",
        index: xWidth + g,
        affinity: k.innerAff ?? "BLOB",
        collation: info?.collation ?? "BINARY",
        ...(info ? {} : { noCollation: true }),
      };
      const innerRef: BoundExpr = info?.explicit ? { kind: "collate", expr: col, collation: info.collation } : col;
      return k.innerOnLeft
        ? { kind: "binary", op: "=", left: innerRef, right: k.outer }
        : { kind: "binary", op: "=", left: k.outer, right: innerRef };
    }),
  )!;
  const joined: LogicalPlan = {
    kind: "join",
    joinType: "LEFT",
    left: x,
    right: grouped,
    condition,
    lazyBuild: true,
    schema: [...x.schema, ...grouped.schema],
  };
  const emptyValue = createAggAccumulator(call).finalize();
  const valueExpr: BoundExpr = {
    kind: "case",
    whens: [
      {
        cond: { kind: "is_null", expr: { kind: "col", index: xWidth, affinity: "BLOB", collation: "BINARY" }, negated: false },
        result: { kind: "literal", value: emptyValue },
      },
    ],
    elseExpr: { kind: "col", index: xWidth + nKeys, affinity: "BLOB", collation: "BINARY", noCollation: true },
  };
  const affinity: Affinity = sub.outputAffinity ?? "BLOB";
  const plan: LogicalPlan = {
    kind: "project",
    input: joined,
    exprs: [...identityCols(x.schema), valueExpr],
    schema: [...x.schema, { name: "__dc_value", affinity, collation: sub.outputCollation, hasCollation: true }],
  };
  return { plan, ref: { kind: "col", index: xWidth, affinity, collation: sub.outputCollation } };
}

/** X が集約 (と HAVING) の出力なら true。集約クエリの出力式の副問い合わせは外側参照の意味が確かでないので直さない。 */
function hostIsAggregate(x: LogicalPlan): boolean {
  let cur = x;
  while (cur.kind === "filter" || cur.kind === "window") cur = cur.input;
  return cur.kind === "aggregate";
}

/** 式の中の相関スカラー集約を (副問い合わせの中へは入らずに) LEFT JOIN へ直し、X を更新する。 */
function rewriteScalarSubqueries(e: BoundExpr, state: { x: LogicalPlan; changed: boolean }): BoundExpr {
  return mapExprTopDown(e, (n) => {
    if (n.kind === "exists_subquery" || n.kind === "in_subquery") return n;
    if (n.kind !== "scalar_subquery") return null;
    const r = tryScalarAggregate(n, state.x);
    if (!r) return n;
    state.x = r.plan;
    state.changed = true;
    return r.ref;
  });
}

function decorrelateFilter(plan: Extract<LogicalPlan, { kind: "filter" }>): LogicalPlan {
  const x0 = plan.input;
  if (hostIsAggregate(x0)) return plan;
  const state = { x: x0, changed: false };
  const remaining: BoundExpr[] = [];
  for (const c of splitConjuncts(plan.predicate)) {
    const sj = trySemiJoin(c, state.x);
    if (sj) {
      state.x = sj;
      state.changed = true;
      continue;
    }
    remaining.push(c);
  }
  const rewritten = remaining.map((c) => rewriteScalarSubqueries(c, state));
  if (!state.changed) return plan;
  let out = state.x;
  const pred = combineConjuncts(rewritten);
  if (pred) out = { kind: "filter", input: out, predicate: pred, schema: out.schema };
  if (out.schema.length !== x0.schema.length) {
    out = { kind: "project", input: out, exprs: identityCols(x0.schema), schema: plan.schema };
  }
  return out;
}

function decorrelateProject(plan: Extract<LogicalPlan, { kind: "project" }>): LogicalPlan {
  if (hostIsAggregate(plan.input)) return plan;
  const state = { x: plan.input, changed: false };
  const exprs = plan.exprs.map((e) => rewriteScalarSubqueries(e, state));
  if (!state.changed) return plan;
  return { ...plan, input: state.x, exprs };
}

/** 計画を下から順に非相関化する。副問い合わせの中は、その計画を最適化するときに同じパスが直す。 */
export function passDecorrelate(plan: LogicalPlan): LogicalPlan {
  switch (plan.kind) {
    case "scan":
    case "values":
    case "empty":
      return plan;
    case "filter":
      return decorrelateFilter({ ...plan, input: passDecorrelate(plan.input) });
    case "project":
      return decorrelateProject({ ...plan, input: passDecorrelate(plan.input) });
    case "join":
    case "compound":
    case "semi_join":
      return { ...plan, left: passDecorrelate(plan.left), right: passDecorrelate(plan.right) };
    case "aggregate":
    case "sort":
    case "limit":
    case "distinct":
    case "subquery_scan":
    case "window":
      return { ...plan, input: passDecorrelate(plan.input) };
  }
}
