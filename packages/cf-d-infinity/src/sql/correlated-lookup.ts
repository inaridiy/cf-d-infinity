// 入れ子のまま評価する相関副問い合わせの、内側の索引引き (最適化パス。`disableOptimizations` では走らない)。
//
// SELECT の列・CASE・OR の中の EXISTS や、LIMIT を持つスカラー副問い合わせは、外側の行ごとに内側の計画を評価する。
// 内側の走査の範囲は計画のときに決まるので、`内側の列 = 外側の値` は残余のフィルタにしかならず、行ごとに内側の表を
// 全部読んでいた。このパスは、その条件を「外側の値 1 行の VALUES」と内側の表の INNER JOIN に直す:
//
//   Filter(i.k = outer.k, Scan(i))  →  Project(i.*, Join(INNER, Values(outer.k), Scan(i), v.k = i.k))
//
// VALUES は外側として選択的なので、物理化は必ず IndexLookupJoin を選ぶ。照合・親和性・NULL の扱い、読んだ範囲の記録、
// 未確定の書込の重ね合わせは、すべて普通の結合と同じ経路が受け持つ。ここに新しい実行の仕組みは無い。
//
// 直すのは、次をすべて満たす条件だけである。それ以外は元のフィルタに残る:
// - 連言の 1 つで、片辺が内側の列か式索引のキーの式、もう片辺が外側への参照だけの `=`。
// - 外側の式が副問い合わせを含まず、誤りを投げない (内側が 0 行のとき、元の形では評価されない)。
// - `selectLookupAccessForJoin` がその列から主キーか索引を引けると答える (引けなければ、読む行は減らない)。
// 条件は、結合では列を持つ側へ下ろす。LEFT JOIN では、WHERE の条件は左へ、ON の条件は右へだけ下ろせる。

import {
  colRefPreserving,
  collectColRefs,
  exprAffinity,
  exprContainsSubquery,
  exprHasOuterRef,
  remapExprCols,
  resolveComparisonCollation,
  type BoundExpr,
} from "./expr-ir";
import { hasLocalCols, identityCols } from "./decorrelate";
import { canFail } from "./fallible";
import { combineConjuncts, splitConjuncts } from "./optimizer-logical";
import { indexUnionOf, isIndexedExpr, pointRowBound, selectAccessPathForScan, selectLookupAccessForJoin } from "./optimizer-spans";
import { mapRecursive, outputColumnOf, readsFtsIndex, type LogicalPlan } from "./plan";

type ScanPlan = Extract<LogicalPlan, { kind: "scan" }>;

/** `内側の列 (か式) = 外側の値` の 1 条件。`eq` は条件を結び付ける計画の出力列の上の式。 */
interface OuterKey {
  /** 元の計画の連言。結び付いたら、元のフィルタから除く。 */
  readonly origin: BoundExpr;
  readonly eq: Extract<BoundExpr, { kind: "binary" }>;
  /** 内側の辺。`eq` と同じ出力列の上の式で、外側への参照を持たない。 */
  readonly inner: BoundExpr;
  readonly innerOnLeft: boolean;
}

function asOuterKey(c: BoundExpr): OuterKey | null {
  if (c.kind !== "binary" || c.op !== "=") return null;
  const isInner = (e: BoundExpr) => hasLocalCols(e) && !exprHasOuterRef(e) && !exprContainsSubquery(e);
  const isOuter = (e: BoundExpr) =>
    exprHasOuterRef(e) && !hasLocalCols(e) && !exprContainsSubquery(e) && !canFail(e);
  const innerOnLeft = isInner(c.left) && isOuter(c.right);
  if (!innerOnLeft && !(isInner(c.right) && isOuter(c.left))) return null;
  return { origin: c, eq: c, inner: innerOnLeft ? c.left : c.right, innerOnLeft };
}

/** 内側の辺が読む列が、全て test を満たすか。 */
function readsOnly(k: OuterKey, test: (i: number) => boolean): boolean {
  const refs = new Set<number>();
  collectColRefs(k.inner, refs);
  return [...refs].every(test);
}

function remapKey(k: OuterKey, remap: (i: number) => number): OuterKey {
  const eq = remapExprCols(k.eq, remap) as OuterKey["eq"];
  return { ...k, eq, inner: k.innerOnLeft ? eq.left : eq.right };
}

function lookupTarget(scan: ScanPlan, keys: readonly OuterKey[]) {
  if (readsFtsIndex(scan)) return null;
  return selectLookupAccessForJoin(
    scan,
    keys.map((k) => k.inner),
    keys.map((k) => resolveComparisonCollation(k.eq.left, k.eq.right)),
    keys.map((k) => ({ left: exprAffinity(k.innerOnLeft ? k.eq.right : k.eq.left), right: exprAffinity(k.inner) })),
  );
}

/** 条件を、列を持つ走査まで下ろして索引引きに直す。直せた条件の `origin` を `bound` に入れる。出力の列は変えない。 */
function bindKeys(plan: LogicalPlan, allKeys: readonly OuterKey[], bound: Set<BoundExpr>): LogicalPlan {
  // 式は、索引のキーであるものだけを結合に移す。索引にある式は、どの行でも誤りを投げずに評価できると分かっている。
  const keys = plan.kind === "scan" ? allKeys.filter((k) => k.inner.kind === "col" || isIndexedExpr(plan, k.inner)) : allKeys;
  if (keys.length === 0) return plan;
  switch (plan.kind) {
    case "scan": {
      if (!lookupTarget(plan, keys)) return plan;
      const outerExprs = keys.map((k) => (k.innerOnLeft ? k.eq.right : k.eq.left));
      const values: LogicalPlan = {
        kind: "values",
        rows: [outerExprs],
        schema: outerExprs.map((e, i) => outputColumnOf(`__outer_${i}`, e)),
      };
      const width = keys.length;
      // 比較は書かれた向きのまま書く (照合は左の列が優先、SQLite 7.2)。
      const condition = combineConjuncts(
        keys.map((k, i): BoundExpr => {
          const outer = colRefPreserving(i, outerExprs[i]!);
          const inner = remapExprCols(k.inner, (i) => i + width);
          return { ...k.eq, left: k.innerOnLeft ? inner : outer, right: k.innerOnLeft ? outer : inner };
        }),
      )!;
      for (const k of keys) bound.add(k.origin);
      const join: LogicalPlan = {
        kind: "join",
        joinType: "INNER",
        left: values,
        right: plan,
        condition,
        schema: [...values.schema, ...plan.schema],
      };
      return {
        kind: "project",
        input: join,
        exprs: identityCols(plan.schema).map((e) => remapExprCols(e, (i) => i + width)),
        schema: plan.schema,
      };
    }
    case "filter":
      return { ...plan, input: bindKeys(plan.input, keys, bound) };
    case "join": {
      if (plan.joinType === "FULL") return plan;
      const w = plan.left.schema.length;
      const left = bindKeys(plan.left, keys.filter((k) => readsOnly(k, (i) => i < w)), bound);
      if (plan.joinType === "LEFT") return { ...plan, left };
      const right = bindKeys(
        plan.right,
        keys.filter((k) => readsOnly(k, (i) => i >= w)).map((k) => remapKey(k, (i) => i - w)),
        bound,
      );
      return { ...plan, left, right };
    }
    case "table_func":
      return { ...plan, input: bindKeys(plan.input, keys.filter((k) => readsOnly(k, (i) => i < plan.input.schema.length)), bound) };
    case "project": {
      const source = (i: number) => {
        const e = plan.exprs[i];
        return e?.kind === "col" && (e.outerDepth ?? 0) === 0 ? e.index : undefined;
      };
      const passing = keys
        .filter((k) => readsOnly(k, (i) => source(i) !== undefined))
        .map((k) => remapKey(k, (i) => source(i)!));
      return { ...plan, input: bindKeys(plan.input, passing, bound) };
    }
    default:
      return plan;
  }
}

const outerKeysOf = (conjuncts: readonly BoundExpr[]) => conjuncts.flatMap((c) => asOuterKey(c) ?? []);

function bindFilter(plan: Extract<LogicalPlan, { kind: "filter" }>): LogicalPlan {
  const conjuncts = splitConjuncts(plan.predicate);
  const bound = new Set<BoundExpr>();
  const input = bindKeys(plan.input, outerKeysOf(conjuncts), bound);
  if (bound.size === 0) return plan;
  const rest = combineConjuncts(conjuncts.filter((c) => !bound.has(c)));
  return rest ? { ...plan, input, predicate: rest } : input;
}

function bindJoin(plan: Extract<LogicalPlan, { kind: "join" }>): LogicalPlan {
  if (!plan.condition || plan.joinType === "FULL") return plan;
  const conjuncts = splitConjuncts(plan.condition);
  const keys = outerKeysOf(conjuncts);
  const w = plan.left.schema.length;
  const bound = new Set<BoundExpr>();
  const onRight = keys.filter((k) => readsOnly(k, (i) => i >= w)).map((k) => remapKey(k, (i) => i - w));
  const right = bindKeys(plan.right, onRight, bound);
  const left =
    plan.joinType === "LEFT" ? plan.left : bindKeys(plan.left, keys.filter((k) => readsOnly(k, (i) => i < w)), bound);
  if (bound.size === 0) return plan;
  return { ...plan, left, right, condition: combineConjuncts(conjuncts.filter((c) => !bound.has(c))) };
}

/** 計画の中の `内側の列 = 外側の値` を索引引きに直す。外側への参照を持たない計画は変わらない。 */
export function passCorrelatedLookup(plan: LogicalPlan): LogicalPlan {
  switch (plan.kind) {
    case "scan":
    case "values":
    case "empty":
    case "working_scan":
      return plan;
    case "recursive":
      return mapRecursive<LogicalPlan>(plan, passCorrelatedLookup, (e) => e);
    case "filter":
      return bindFilter({ ...plan, input: passCorrelatedLookup(plan.input) });
    case "join":
      return bindJoin({ ...plan, left: passCorrelatedLookup(plan.left), right: passCorrelatedLookup(plan.right) });
    case "compound":
    case "semi_join":
      return { ...plan, left: passCorrelatedLookup(plan.left), right: passCorrelatedLookup(plan.right) };
    case "project":
    case "aggregate":
    case "sort":
    case "limit":
    case "distinct":
    case "subquery_scan":
    case "shared":
    case "table_func":
    case "window":
      return { ...plan, input: passCorrelatedLookup(plan.input) };
  }
}

/** 行ごとの評価は 1 行ずつ往復するので、これより多い外側は、内側を 1 度に読んで集約するほうに任せる。 */
const NESTED_LOOKUP_MAX_OUTER_ROWS = 8;

/** 計画の出す行の数の上限。主キーか一意索引の等値で決まる走査、LIMIT、GROUP BY のない集約から分かる。分からなければ Infinity。 */
export function outerRowBound(plan: LogicalPlan): number {
  switch (plan.kind) {
    case "scan":
      return pointRowBound(plan) ?? Infinity;
    case "values":
      return plan.rows.length;
    case "empty":
      return 0;
    case "limit": {
      const l = plan.limit;
      const n = l.kind === "literal" && l.value?.tag === "int" && l.value.value >= 0n ? Number(l.value.value) : Infinity;
      return Math.min(n, outerRowBound(plan.input));
    }
    case "semi_join":
      return outerRowBound(plan.left);
    case "filter":
    case "project":
    case "sort":
    case "distinct":
    case "subquery_scan":
    case "shared":
    case "window":
      return outerRowBound(plan.input);
    case "aggregate":
      return plan.hasGroupBy ? outerRowBound(plan.input) : 1;
    case "join":
      if (plan.joinType === "FULL") return Infinity;
      // LEFT JOIN は、右が 0 行でも左の行を残す。
      return outerRowBound(plan.left) * Math.max(1, outerRowBound(plan.right));
    case "table_func":
      return outerRowBound(plan.input) === 0 ? 0 : Infinity;
    case "compound":
      return outerRowBound(plan.left) + outerRowBound(plan.right);
    case "recursive":
    case "working_scan":
      return Infinity;
  }
}

/** 相関スカラー集約を入れ子に残すか: 外側が数行までと決まっていて、内側を索引で引けるとき。 */
export function keepNestedForLookup(outer: LogicalPlan, inner: LogicalPlan): boolean {
  if (inner.kind !== "filter" || outerRowBound(outer) > NESTED_LOOKUP_MAX_OUTER_ROWS) return false;
  const bound = new Set<BoundExpr>();
  bindKeys(inner.input, outerKeysOf(splitConjuncts(inner.predicate)), bound);
  return bound.size > 0;
}

/**
 * 計画が主キーか索引の列への条件で絞れていて、出す行が少ないと見込めるか。物理化が IndexLookupJoin の外側を
 * 選ぶときの判断 (`isSelectiveOuter`) の、論理計画での写し。
 */
export function isSelectivePlan(plan: LogicalPlan): boolean {
  switch (plan.kind) {
    case "scan": {
      if (readsFtsIndex(plan)) return (plan.ftsMatches?.length ?? 0) > 0;
      const access = selectAccessPathForScan(plan, false);
      // 列をまたぐ OR は、物理化のときに索引ごとの読取の和になる。
      if (access.kind === "empty" || indexUnionOf(plan, access)) return true;
      if (access.kind === "index_lookup" || access.kind === "index_scan") return access.keyConstrained === true;
      return access.kind === "table_scan" && access.narrowed === true;
    }
    case "values":
    case "empty":
      return true;
    // 再帰 CTE と表関数は、何行出すか分からない。
    case "recursive":
    case "working_scan":
    case "table_func":
      return false;
    case "limit":
      return Number.isFinite(outerRowBound(plan)) || isSelectivePlan(plan.input);
    case "filter":
    case "project":
    case "sort":
    case "distinct":
    case "subquery_scan":
    case "shared":
    case "window":
      return isSelectivePlan(plan.input);
    case "aggregate":
      return !plan.hasGroupBy || isSelectivePlan(plan.input);
    case "join":
    case "semi_join":
      return isSelectivePlan(plan.left);
    case "compound":
      return isSelectivePlan(plan.left) && isSelectivePlan(plan.right);
  }
}
