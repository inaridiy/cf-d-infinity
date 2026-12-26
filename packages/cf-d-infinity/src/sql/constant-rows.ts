// 表を読まない計画 (json_each に定数の配列を渡したものなど) を、計画の段階で評価する。
//
// `t.id IN (SELECT value FROM json_each(?))` は、長さの決まらない値の並びを 1 つの引数で渡すときの書き方である。準結合として
// 実行すると、右の行を集めてから t を全部読む。右がここで値の並びに決まれば、`t.id IN (v1, v2, ...)` と同じ計画になり、
// 索引で要る行だけを引ける。
//
// 評価が誤りになったら畳まない。実行のときに同じ誤りが出るか、SQLite と同じく評価されずに済む。

import type { Collation, SqlValue } from "../value";
import { comparisonAffinity, exprAffinity, exprCollationInfo, exprContainsSubquery, exprHasOuterRef, resolveCollationPair, someExpr, type BoundExpr } from "./expr-ir";
import { evalExprSync, passesSync, type EvalContext } from "./expr";
import { isFixedInStatement } from "./connection-funcs";
import { canFail } from "./fallible";
import { applyComparisonAffinity } from "./functions";
import { tupleHashKey, valueHashKey } from "./aggregates";
import { jsonTableRows } from "./json";
import { fitsInSpans } from "./optimizer-spans";
import type { LogicalPlan, OutputColumn } from "./plan";

type InSubquery = Extract<BoundExpr, { kind: "in_subquery" }>;

/** 行の値だけで決まる式か。引数の値を畳めない計画 (EXPLAIN など) では、引数を含む式も決まらない。 */
function evaluable(e: BoundExpr, ctx: EvalContext, foldParams: boolean): boolean {
  if (exprContainsSubquery(e) || exprHasOuterRef(e)) return false;
  return !someExpr(e, (n) => (n.kind === "param" && !foldParams) || (n.kind === "func" && !isFixedInStatement(n.name, ctx)));
}

/**
 * 重複の除去が、全く同じ行しかまとめないなら、行をそのまま返す。違う値 (`'a'` と `'A'`、`1` と `1.0`) をまとめるなら null:
 * どれが残るかは並びで決まり、残らなかった値が、後の比較では残った値と等しくないことがある。
 */
function mergesOnlyIdentical(rows: SqlValue[][] | null, schema: readonly OutputColumn[]): SqlValue[][] | null {
  if (!rows) return null;
  const collations = schema.map((c) => c.collation);
  const stored = new Map<string, string>();
  for (const r of rows) {
    const key = tupleHashKey(r, collations);
    const exact = r.map((v) => `${v?.tag}`).join() + tupleHashKey(r);
    if ((stored.get(key) ?? exact) !== exact) return null;
    stored.set(key, exact);
  }
  return rows;
}

/** 集合としての行。IN の右辺に使うので、並びと重複は問わない。表を読む計画と、行の数や値を並びで決める計画は null。 */
function constantRows(plan: LogicalPlan, ctx: EvalContext, foldParams: boolean): SqlValue[][] | null {
  const ok = (exprs: readonly BoundExpr[]) => exprs.every((e) => evaluable(e, ctx, foldParams));
  const evalRow = (exprs: readonly BoundExpr[], row: readonly SqlValue[]) => exprs.map((e) => evalExprSync(e, row, ctx));
  switch (plan.kind) {
    case "empty":
      return [];
    case "values":
      return plan.rows.every(ok) ? plan.rows.map((r) => evalRow(r, [])) : null;
    case "project":
      return ok(plan.exprs) ? (constantRows(plan.input, ctx, foldParams)?.map((r) => evalRow(plan.exprs, r)) ?? null) : null;
    case "filter":
      return ok([plan.predicate])
        ? (constantRows(plan.input, ctx, foldParams)?.filter((r) => passesSync(plan.predicate, r, ctx)) ?? null)
        : null;
    case "table_func": {
      if (plan.joinType === "LEFT" || !ok(plan.args)) return null;
      const input = constantRows(plan.input, ctx, foldParams);
      if (!input) return null;
      const needed = new Set(plan.columns);
      const out: SqlValue[][] = [];
      for (const left of input) {
        const args = evalRow(plan.args, left);
        for (const r of jsonTableRows(plan.func, args[0] ?? null, args[1], needed)) out.push([...left, ...plan.columns.map((c) => r[c]!)]);
      }
      return out;
    }
    case "distinct":
      return plan.keyCount === undefined ? mergesOnlyIdentical(constantRows(plan.input, ctx, foldParams), plan.schema) : null;
    case "sort":
    case "subquery_scan":
      return constantRows(plan.input, ctx, foldParams);
    case "compound": {
      if (plan.op !== "UNION" && plan.op !== "UNION ALL") return null;
      const left = constantRows(plan.left, ctx, foldParams);
      const right = left && constantRows(plan.right, ctx, foldParams);
      const both = left && right ? [...left, ...right] : null;
      return plan.op === "UNION" ? mergesOnlyIdentical(both, plan.schema) : both;
    }
    default:
      return null;
  }
}

const literal = (value: SqlValue): BoundExpr => ({ kind: "literal", value });

/** 表値関数から値を取る IN の右辺が値の並びに決まるなら、値の IN か、値だけの副問い合わせに直す。 */
export function foldInSubquery(e: InSubquery, ctx: EvalContext, foldParams: boolean): BoundExpr {
  if (e.correlated || e.rest || !usesTableFunc(e.query)) return e;
  // 値の IN は、値が 1 つも無ければ左辺を評価しない (SQLite の `IN ()` と同じ)。副問い合わせの IN は、行が無くても評価する。
  const leftMustRun = canFail(e.expr) || exprContainsSubquery(e.expr);
  let rows: SqlValue[][] | null;
  try {
    rows = constantRows(e.query, ctx, foldParams);
  } catch {
    return e;
  }
  if (!rows || (rows.length === 0 && leftMustRun)) return e;

  const left = exprAffinity(e.expr);
  const aff = comparisonAffinity(left, e.rhsAffinity);
  const collation = resolveCollationPair(exprCollationInfo(e.expr), e.rhsCollation);
  const values = distinctForComparison(rows.map((r) => r[0] ?? null), aff, collation);

  // 値の IN は左辺の親和性だけで比べ、副問い合わせの IN は右の列の親和性も使う。同じ答えになるときだけ値の IN にする。
  if (fitsInSpans(values) && (exprCollationInfo(e.expr)?.collation ?? "BINARY") === collation) {
    const asList = comparisonAffinity(left, null);
    // TEXT の列は数値を持たないので、右の数値はどの行とも等しくない。ただし全部を除くと、NULL IN (空) が偽になってしまう。
    const list = asList === aff ? values : asList === "TEXT" && aff === null ? values.filter((v) => v === null || v.tag === "text" || v.tag === "blob") : [];
    if (list.length > 0 || values.length === 0) return { kind: "in_list", expr: e.expr, list: list.map(literal), negated: e.negated };
  }
  // 区間に開くには多すぎる値は、準結合の右に置く (decorrelate.ts が、値から引く結合に直す)。
  const schema = e.query.schema.slice(0, 1);
  const col = schema[0]!;
  return {
    ...e,
    query: {
      kind: "project",
      input: { kind: "values", rows: values.map((v) => [literal(v)]), schema },
      exprs: [{ kind: "col", index: 0, affinity: col.affinity, collation: col.collation, name: col.name }],
      schema,
    },
  };
}

/** `=` で互いに等しくなる値を 1 つにまとめる。 */
export function distinctForComparison(values: readonly SqlValue[], aff: "NUMERIC" | "TEXT" | null, collation: Collation): SqlValue[] {
  const seen = new Map<string, SqlValue>();
  for (const v of values) {
    const k = valueHashKey(applyComparisonAffinity(v, aff), collation);
    if (!seen.has(k)) seen.set(k, v);
  }
  return [...seen.values()];
}

function usesTableFunc(plan: LogicalPlan): boolean {
  switch (plan.kind) {
    case "table_func":
      return true;
    case "project":
    case "filter":
    case "distinct":
    case "sort":
    case "subquery_scan":
      return usesTableFunc(plan.input);
    case "compound":
      return usesTableFunc(plan.left) || usesTableFunc(plan.right);
    default:
      return false;
  }
}
