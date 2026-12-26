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
// - 集約のないスカラー副問い合わせでも、内側が番号や集計を作る導出表なら、鍵ごとの最初の行を先に取っておく (同じ LEFT JOIN)。
// - 先に集約すると内側を全部読む。外側が数行と決まっていて内側を索引で引けるなら、行ごとの評価に残すほうが読む行が
//   少ない (`keepNested`)。残した評価の内側は `correlated-lookup.ts` が索引引きに直す。
// - 書き換えた結合は左に行が無ければ右を作らない (lazyBuild)。
// - 外側の入力 X は書き換え後も出力の先頭列のままにする (同じ Filter / Project の複数の副問い合わせを順に直せる)。

import { rowsDetermined } from "./determined";
import { createAggAccumulator } from "./aggregates";
import { distinctForComparison } from "./constant-rows";
import {
  aggCallExprs,
  colRefPreserving,
  comparisonAffinity,
  exprAffinity,
  exprCollationInfo,
  exprContainsSubquery,
  exprHasOuterRef,
  exprTypeMask,
  mapExpr,
  mapExprTopDown,
  remapExprCols,
  resolveCollationPair,
  resolveComparisonCollation,
  someExpr,
  type BoundAggCall,
  type BoundExpr,
} from "./expr-ir";
import { evaluatedAlways } from "./expr";
import { canFail } from "./fallible";
import { planHasOuterRef } from "./binder-scope";
import { planIsVolatile } from "./connection-funcs";
import type { Affinity, Collation, SqlValue } from "../value";
import { mapRecursive, type HashKeyAffinity, type LogicalPlan, type OutputColumn, type SemiJoinType } from "./plan";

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

export function identityCols(schema: readonly OutputColumn[]): BoundExpr[] {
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

export function hasLocalCols(e: BoundExpr): boolean {
  return someExpr(e, (n) => n.kind === "col" && (n.outerDepth ?? 0) === 0);
}

function hasDeepOuterRef(e: BoundExpr): boolean {
  return someExpr(e, (n) => n.kind === "col" && (n.outerDepth ?? 0) >= 2);
}

const NUMERIC_AFFINITIES = new Set<Affinity>(["INTEGER", "REAL", "NUMERIC"]);
const isNumeric = (a: Affinity | null) => a !== null && NUMERIC_AFFINITIES.has(a);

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
  // 相関する副問い合わせは外側の行ごとに乱数を引き直す。結合に直すと、内側の行ごとに 1 度しか引かない。
  if (planHasOuterRef(node) && planIsVolatile(node)) return null;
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

/** IN の 1 列の比べ方。 */
interface InComparison {
  readonly aff: "NUMERIC" | "TEXT" | null;
  readonly collation: Collation;
}

/**
 * DISTINCT が 1 つにまとめる値は、IN の比べ方でも必ず互いに等しいか。等しければ、DISTINCT を剥がしても IN の答えは変わらない。
 * まとめるのは、列の照合で等しい文字列 (`'a'` と `'A'`) と、数として等しい整数と実数 (`1` と `1.0`)。後者は、TEXT に直して比べると
 * `'1'` と `'1.0'` に分かれる。
 */
function distinctInvisibleTo(cmp: InComparison, merged: Collation, value: BoundExpr): boolean {
  if (merged !== "BINARY" && merged !== cmp.collation) return false;
  return cmp.aff !== "TEXT" || exprAffinity(value) === "TEXT" || (exprTypeMask(value) & 0x01) === 0;
}

/** EXISTS / IN の内側から、答えに影響しない射影・DISTINCT・ORDER BY を剥がす。IN では射影の式 (行値なら 2 つ以上) を返す。 */
function stripForSemi(
  q: LogicalPlan,
  mode: "exists" | "in",
  comparisons: readonly InComparison[] = [],
): { node: LogicalPlan; inValues: readonly BoundExpr[] } | null {
  let node = q;
  const merges: Collation[][] = [];
  while (node.kind === "distinct" || node.kind === "sort" || (mode === "exists" && node.kind === "project")) {
    if (node.kind === "project" && node.exprs.some((e) => exprHasOuterRef(e) || exprContainsSubquery(e))) {
      return null;
    }
    if (node.kind === "distinct") merges.push(node.schema.map((c) => c.collation));
    node = node.input;
  }
  if (mode === "exists") return { node, inValues: [] };
  if (node.kind !== "project" || node.exprs.some((v) => exprHasOuterRef(v) || exprContainsSubquery(v))) return null;
  const { exprs } = node;
  if (merges.some((collations) => !comparisons.every((c, i) => distinctInvisibleTo(c, collations[i]!, exprs[i]!)))) return null;
  return { node: node.input, inValues: exprs };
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
    const columns = [e, ...(e.rest ?? [])];
    if (columns.some((c) => exprContainsSubquery(c.expr) || exprHasOuterRef(c.expr))) return null;
    // 行値の NOT IN は、列ごとに NULL と違いを見分ける必要がある。ANTI_NULL_AWARE の鍵 1 つでは表せないので、評価に残す。
    if (e.negated && columns.length > 1) return null;
    const collations = columns.map((c) => resolveCollationPair(exprCollationInfo(c.expr), c.rhsCollation));
    const comparisons = columns.map((c, i) => ({ aff: comparisonAffinity(exprAffinity(c.expr), c.rhsAffinity), collation: collations[i]! }));
    const stripped = stripForSemi(e.query, "in", comparisons);
    if (!stripped) return null;
    const shape = analyzeFilterChain(stripped.node);
    if (!shape) return null;
    if (e.negated && shape.residual.length > 0) return null;
    if (shape.keys.some((k) => exprContainsSubquery(k.outer) || exprContainsSubquery(k.inner))) return null;
    const inKeys = columns.map((c, i): KeyPair => ({
      outer: c.expr,
      inner: stripped.inValues[i]!,
      innerOnLeft: false,
      collation: collations[i]!,
      outerAff: exprAffinity(c.expr),
      innerAff: c.rhsAffinity,
    }));
    if (!e.negated && inKeys.length === 1 && shape.keys.length === 0 && shape.residual.length === 0) {
      const driven = joinFromValues(shape.right, inKeys[0]!, x);
      if (driven) return driven;
    }
    return buildSemiJoin(
      e.negated ? "ANTI_NULL_AWARE" : "SEMI",
      x,
      shape.right,
      [...shape.keys, ...inKeys],
      e.negated ? undefined : residualOnCombined(shape.residual, leftWidth),
    );
  }
  return null;
}

/**
 * 右が値の並びだけの IN は、重複を除いた値を左に置く内部結合にする。準結合は X を全部読むが、値の側から始めれば
 * X の索引で要る行だけを引ける。値が重複しないので、X の同じ行が 2 度出ることはない。
 */
function joinFromValues(right: LogicalPlan, key: KeyPair, x: LogicalPlan): LogicalPlan | null {
  if (right.kind !== "values" || key.inner.kind !== "col") return null;
  const at = key.inner.index;
  const values: SqlValue[] = [];
  for (const r of right.rows) {
    const v = r[at];
    if (v?.kind !== "literal") return null;
    values.push(v.value);
  }
  const distinct = distinctForComparison(values, comparisonAffinity(key.outerAff, key.innerAff), key.collation);
  const schema = [...right.schema.slice(at, at + 1), ...x.schema];
  const join: LogicalPlan = {
    kind: "join",
    joinType: "INNER",
    left: { kind: "values", rows: distinct.map((value) => [{ kind: "literal", value }]), schema: schema.slice(0, 1) },
    right: x,
    condition: {
      kind: "binary",
      op: "=",
      left: remapExprCols(key.outer, (i) => i + 1),
      // 照合は IN の両辺から決めてある。`=` が選び直さないように、明示の照合として書く。
      right: { kind: "col", index: 0, affinity: key.innerAff, collation: key.collation, collationExplicit: true },
    },
    schema,
  };
  return { kind: "project", input: join, exprs: identityCols(x.schema).map((c) => remapExprCols(c, (i) => i + 1)), schema: x.schema };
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

/** 内側の鍵の値に親和性変換が掛かるか (掛かると群の等しさと比較の等しさがずれる)。比較と同じ `comparisonAffinity`。 */
function innerSideCoerced(k: KeyPair): boolean {
  const aff = comparisonAffinity(k.outerAff, k.innerAff);
  if (aff === "NUMERIC") return !isNumeric(k.innerAff);
  if (aff === "TEXT") return k.innerAff !== "TEXT";
  return false;
}

/** 外側の計画と、相関スカラー集約の入力を受け取り、行ごとの評価に残すほうがよければ true。 */
export type KeepNested = (outer: LogicalPlan, inner: LogicalPlan) => boolean;
/** 計画が索引か主キーで絞れていて、出す行が少ないと見込めれば true。 */
export type IsSelective = (plan: LogicalPlan) => boolean;

/** 外側の鍵の値に親和性変換が掛かるか (掛かると、鍵の重複を除く等しさと比較の等しさがずれる)。 */
function outerSideCoerced(k: KeyPair): boolean {
  const aff = comparisonAffinity(k.outerAff, k.innerAff);
  if (aff === "NUMERIC") return !isNumeric(k.outerAff);
  if (aff === "TEXT") return k.outerAff !== "TEXT";
  return false;
}

/**
 * 先に集約する内側を、外側に出てくる鍵だけに絞る。
 *
 * 先に集約すると内側を全部読む。外側が索引で絞れているとき (`WHERE author_id = ?` の投稿ごとのコメント数など) は、
 * 外側の鍵を重複なく取り出し、それを外側にして内側を結合してから集約する。物理化は、外側が選択的なので
 * IndexLookupJoin を選び、内側は鍵に当たる行だけを索引で読む:
 *
 *   Aggregate(内側)  →  Aggregate(Project(内側の列, Join(INNER, Distinct(Project(X, 外側の鍵)), 内側)))
 *
 * X は 2 度評価される (鍵を取り出す側と、集約の値を結び付ける側)。行の集まりが読む時刻のデータだけで決まる X
 * (determined.ts の rowsDetermined) に限る。同じ時刻の読取でも、鍵を取り出す側は鍵の列だけに刈られて別の索引を読む
 * ことがあり、順のない LIMIT のような X は 2 度で違う行を選ぶ。そうなると、値が結び付かずに空の集約の値 (count なら 0) になる。
 * 鍵の重複は比較の照合で除く。外側の値に親和性変換が掛かる比較は、変換の前後で等しさが変わるので絞らない。
 */
function reduceInnerByOuterKeys(x: LogicalPlan, shape: InnerShape): LogicalPlan | null {
  // X を 2 度評価する (鍵を取り出す側は鍵の列だけに刈られ、別の索引を読むことがある)。どの行を返すかが読む時刻のデータ
  // だけで決まらない X (順のない LIMIT、乱数、窓関数、集約の外の列) は、2 度で違う行になり、値が別の行のものになる。
  if (shape.keys.some(outerSideCoerced) || planIsVolatile(x) || !rowsDetermined(x)) return null;
  const width = shape.keys.length;
  const keySchema: OutputColumn[] = shape.keys.map((k, i) => ({
    name: `__dc_key_${i}`,
    affinity: k.outerAff,
    collation: k.collation,
    hasCollation: true,
  }));
  const keys: LogicalPlan = {
    kind: "distinct",
    input: { kind: "project", input: x, exprs: shape.keys.map((k) => k.outer), schema: keySchema },
    schema: keySchema,
  };
  // 結合条件は元の `=` と同じ向き・同じ照合の情報で書く。
  const condition = combineConjuncts(
    shape.keys.map((k, i): BoundExpr => {
      const outerRef = colRefPreserving(i, k.outer);
      const innerRef = remapExprCols(k.inner, (c) => c + width);
      return k.innerOnLeft
        ? { kind: "binary", op: "=", left: innerRef, right: outerRef }
        : { kind: "binary", op: "=", left: outerRef, right: innerRef };
    }),
  )!;
  const inner = shape.right;
  const join: LogicalPlan = { kind: "join", joinType: "INNER", left: keys, right: inner, condition, schema: [...keySchema, ...inner.schema] };
  return {
    kind: "project",
    input: join,
    exprs: identityCols(inner.schema).map((e) => remapExprCols(e, (c) => c + width)),
    schema: inner.schema,
  };
}

const PREGROUPABLE_AGGS = new Set(["count", "total", "avg", "min", "max"]);

/**
 * スカラー副問い合わせの値の決まり方: 集約 1 つ (`call`) か、最初の行の式 (`first`)。どちらでもなければ null。
 * `first` は、入力がその場で作られる導出表 (番号の振り直しや集計) のときだけにする。行ごとに評価すると、そのたびに導出表を全部
 * 作り直す。表をそのまま読む形は、索引で引くほうが速く、最初の行も索引の順で決まるので、行ごとの評価に残す。
 */
function scalarValue(query: LogicalPlan): { readonly call?: BoundAggCall; readonly first?: BoundExpr; readonly input: LogicalPlan } | null {
  if (query.kind !== "project" || query.exprs.length !== 1) return null;
  const out = query.exprs[0]!;
  const { input } = query;
  if (input.kind === "aggregate" && !input.hasGroupBy) {
    if (input.groupBy.length > 0 || input.bareExprs.length > 0 || out.kind !== "col" || (out.outerDepth ?? 0) !== 0) return null;
    const call = input.aggregates[out.index];
    return call && PREGROUPABLE_AGGS.has(call.func) ? { call, input: input.input } : null;
  }
  let base = input;
  while (base.kind === "filter") base = base.input;
  return readsRowsAsStored(base) ? null : { first: out, input };
}

/** 表の行を (絞り込みと列の計算だけで) そのまま出す計画か。SQLite が外の問い合わせへ開く導出表 (flattenSubquery) に当たる。 */
export function readsRowsAsStored(plan: LogicalPlan): boolean {
  switch (plan.kind) {
    case "scan":
      return true;
    case "project":
    case "filter":
    case "sort":
    case "subquery_scan":
      return readsRowsAsStored(plan.input);
    case "join":
      return readsRowsAsStored(plan.left) && readsRowsAsStored(plan.right);
    case "compound":
      return plan.op === "UNION ALL" && readsRowsAsStored(plan.left) && readsRowsAsStored(plan.right);
    default:
      return false;
  }
}

/**
 * 相関スカラー副問い合わせを X との LEFT JOIN に直す。成功すれば新しい X (先頭は元の X の列、最後に値の列) と、
 * 副問い合わせの代わりに使う列参照を返す。
 */
function tryScalarAggregate(
  sub: Extract<BoundExpr, { kind: "scalar_subquery" }>,
  x: LogicalPlan,
  keepNested: KeepNested,
  isSelective: IsSelective,
): { plan: LogicalPlan; ref: BoundExpr } | null {
  if (!sub.correlated) return null;
  const value = scalarValue(sub.query);
  if (!value) return null;
  const { call, first, input } = value;
  if ((call ? aggCallExprs(call) : [first!]).some((a) => exprHasOuterRef(a) || exprContainsSubquery(a) || canFail(a))) return null;
  const shape = analyzeFilterChain(input);
  if (!shape || shape.keys.length === 0 || shape.residual.length > 0) return null;
  if (shape.keys.some((k) => innerSideCoerced(k) || exprContainsSubquery(k.outer) || exprContainsSubquery(k.inner))) {
    return null;
  }

  if (keepNested(x, input)) return null;

  const xWidth = x.schema.length;
  const nKeys = shape.keys.length;
  const grouped: LogicalPlan = {
    kind: "aggregate",
    input: (isSelective(x) ? reduceInnerByOuterKeys(x, shape) : null) ?? shape.right,
    groupBy: shape.keys.map((k) => k.inner),
    groupCollations: shape.keys.map((k) => k.collation),
    aggregates: call ? [call] : [],
    bareExprs: call ? [] : [first!],
    hasGroupBy: true,
    schema: [
      ...shape.keys.map((k, g) => ({
        name: `__dc_grp_${g}`,
        affinity: k.innerAff,
        collation: k.collation,
        hasCollation: true,
      })),
      // 値は親和性も照合も持たない (副問い合わせの値の親和性は、下で付ける)。
      { name: "__dc_agg", affinity: null, collation: "BINARY", hasCollation: false },
    ],
  };
  // 結合条件は元の `=` と同じ向き・同じ照合の情報で書く (内側の列は元の内側の式の照合を引き継ぐ)。
  const condition = combineConjuncts(
    shape.keys.map((k, g): BoundExpr => {
      const innerRef = colRefPreserving(xWidth + g, k.inner);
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
  const emptyValue = call ? createAggAccumulator(call).finalize() : null;
  const valueExpr: BoundExpr = {
    kind: "case",
    whens: [
      {
        cond: { kind: "is_null", expr: { kind: "col", index: xWidth, affinity: null, collation: "BINARY", noCollation: true }, negated: false },
        result: { kind: "literal", value: emptyValue },
      },
    ],
    elseExpr: { kind: "col", index: xWidth + nKeys, affinity: null, collation: "BINARY", noCollation: true },
  };
  // 副問い合わせの値は副問い合わせの式と同じく、結果式の親和性を持ち照合を持たない。
  const affinity = sub.outputAffinity;
  const plan: LogicalPlan = {
    kind: "project",
    input: joined,
    exprs: [...identityCols(x.schema), valueExpr],
    schema: [...x.schema, { name: "__dc_value", affinity, collation: "BINARY", hasCollation: false }],
  };
  return { plan, ref: { kind: "col", index: xWidth, affinity, collation: "BINARY", noCollation: true } };
}

/** 式を評価すれば必ず走る副問い合わせ。 */
function subqueriesAlwaysRun(e: BoundExpr, out = new Set<BoundExpr>()): ReadonlySet<BoundExpr> {
  if ("query" in e) out.add(e);
  for (const child of evaluatedAlways(e)) subqueriesAlwaysRun(child, out);
  return out;
}

const readsEager = (p: LogicalPlan): boolean => (p.kind === "shared" ? p.eager === true : ("input" in p && readsEager(p.input)) || ("left" in p && (readsEager(p.left) || readsEager(p.right))));

/** 式の中の相関スカラー集約を (副問い合わせの中へは入らずに) LEFT JOIN へ直し、X を更新する。 */
function rewriteScalarSubqueries(
  e: BoundExpr,
  state: { x: LogicalPlan; changed: boolean },
  keepNested: KeepNested,
  isSelective: IsSelective,
): BoundExpr {
  const always = subqueriesAlwaysRun(e);
  return mapExprTopDown(e, (n) => {
    if (n.kind === "exists_subquery" || n.kind === "in_subquery") return n;
    if (n.kind !== "scalar_subquery") return null;
    // 結合に直すと、評価しないはずの行でも走る。作る時で中身が変わる節 (Shared.eager) を読むなら、評価されない枝の中では直さない。
    if (!always.has(n) && readsEager(n.query)) return n;
    const r = tryScalarAggregate(n, state.x, keepNested, isSelective);
    if (!r) return n;
    state.x = r.plan;
    state.changed = true;
    return r.ref;
  });
}

function decorrelateFilter(plan: Extract<LogicalPlan, { kind: "filter" }>, keepNested: KeepNested, isSelective: IsSelective): LogicalPlan {
  const x0 = plan.input;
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
  const rewritten = remaining.map((c) => rewriteScalarSubqueries(c, state, keepNested, isSelective));
  if (!state.changed) return plan;
  let out = state.x;
  const pred = combineConjuncts(rewritten);
  if (pred) out = { kind: "filter", input: out, predicate: pred, schema: out.schema };
  if (out.schema.length !== x0.schema.length) {
    out = { kind: "project", input: out, exprs: identityCols(x0.schema), schema: plan.schema };
  }
  return out;
}

function decorrelateProject(plan: Extract<LogicalPlan, { kind: "project" }>, keepNested: KeepNested, isSelective: IsSelective): LogicalPlan {
  const state = { x: plan.input, changed: false };
  const exprs = plan.exprs.map((e) => rewriteScalarSubqueries(e, state, keepNested, isSelective));
  if (!state.changed) return plan;
  return { ...plan, input: state.x, exprs };
}

/** 計画を下から順に非相関化する。副問い合わせの中は、その計画を最適化するときに同じパスが直す。 */
export function passDecorrelate(plan: LogicalPlan, keepNested: KeepNested, isSelective: IsSelective = () => false): LogicalPlan {
  const sub = (p: LogicalPlan) => passDecorrelate(p, keepNested, isSelective);
  switch (plan.kind) {
    case "scan":
    case "values":
    case "empty":
    case "working_scan":
      return plan;
    case "recursive":
      return mapRecursive<LogicalPlan>(plan, sub, (e) => e);
    case "filter":
      return decorrelateFilter({ ...plan, input: sub(plan.input) }, keepNested, isSelective);
    case "project":
      return decorrelateProject({ ...plan, input: sub(plan.input) }, keepNested, isSelective);
    case "join":
    case "compound":
    case "semi_join":
      return { ...plan, left: sub(plan.left), right: sub(plan.right) };
    case "aggregate":
    case "sort":
    case "limit":
    case "distinct":
    case "subquery_scan":
    case "shared":
    case "table_func":
    case "window":
      return { ...plan, input: sub(plan.input) };
  }
}
