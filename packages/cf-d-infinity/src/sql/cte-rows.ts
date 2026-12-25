// CTE の中身を参照ごとに評価したとき、参照によって違う行になりうるか。
//
// 不変条件: 1 つの文の中で、同じ CTE のどの参照も同じ行を見る (SQLite は、2 度以上読まれる CTE を一時表に書く)。
// D∞ は CTE を参照ごとに外側へ溶かして評価する。参照ごとに読む列が違うと別の索引を読むので、どの行を返すかが読む順に依る
// 中身は、参照ごとに違う行になる。そういう中身だけを、1 度だけ評価する節 (plan.ts の Shared) に包む (binder-cte.ts)。
// 包むと、外側の条件を中へ下ろせなくなり、行を全部手元に持つ。だから、決まると言える形は包まない。
//
// 違う行になりうるもの:
// - 残す行の決まらない LIMIT / OFFSET。決まるのは:
//   - すぐ下の並べ替えが行を 1 つの順に決めている (1 つの表を読む ORDER BY は、主キーで順が決まる。tie-order.ts)
//   - 入力が高々 1 行 (主キーか一意索引の等値、GROUP BY のない集約)。LIMIT は何も選ばない
//   - OFFSET がなく、入力の行数の上限が LIMIT 以下
//   - EXISTS の中身のいちばん外の LIMIT / OFFSET。行があるかどうかだけが使われ、行の数は読む順に依らない
// - 同じ順位の行の順で値が変わる窓関数 (row_number、ntile、lag / lead、first_value など、ROWS の枠の集約)。決まるのは:
//   - rank / dense_rank / percent_rank / cume_dist (同じ順位の行は同じ値)
//   - 窓の ORDER BY が行を 1 つの順に決めている (主キーの全列を含む)
//   - ORDER BY がなく、区分の全部の行を枠にする集約 (区分のどの行も同じ値。並べる順で値が変わる group_concat などを除く)
//   窓の上の条件は、もともと窓の下へ下ろさない (optimizer-logical.ts)。包んでも、下ろせる条件は減らない
// 見ないもの (違う行になりうるが、包まない):
// - 集約の外の列 (`SELECT owner, id FROM t GROUP BY owner` の id)。包むと `WHERE owner = ?` を下ろせなくなる
// - スカラー副問い合わせが何行も当たるときの「最初の 1 行」。その副問い合わせの計画は参照に依らず同じなので、同じ行を取る
// 乱数を含む中身は、ここではなく binder-cte.ts が、いつも包む。

import { passPredicatePushdown } from "./optimizer-logical";
import { outerRowBound } from "./correlated-lookup";
import { mapPlanExprsAtDepth, type LogicalPlan, type WindowCall } from "./plan";
import { someExpr } from "./expr";
import { keyOrdered, orderDecidesRows, passTieOrder } from "./tie-order";

type Limit = Extract<LogicalPlan, { kind: "limit" }>;

function limitDecided(plan: Limit): boolean {
  if (plan.input.kind === "sort" && orderDecidesRows(plan.input)) return true;
  const bound = outerRowBound(plan.input);
  if (bound <= 1) return true;
  const n = plan.limit.kind === "literal" && plan.limit.value?.tag === "int" ? Number(plan.limit.value.value) : NaN;
  return plan.offset === undefined && n >= 0 && bound <= n;
}

const TIE_INSENSITIVE = new Set(["rank", "dense_rank", "percent_rank", "cume_dist"]);
const WHOLE_PARTITION_AGGREGATES = new Set(["count", "sum", "total", "avg", "min", "max"]);

function windowCallDecided(call: WindowCall, input: LogicalPlan): boolean {
  if (TIE_INSENSITIVE.has(call.func)) return true;
  const { orderBy, frame } = call.spec;
  if (orderBy.length > 0) return keyOrdered(input, orderBy);
  const whole =
    frame.start.kind === "unbounded_preceding" &&
    (frame.end.kind === "unbounded_following" || (frame.units !== "ROWS" && frame.end.kind === "current_row")) &&
    (frame.exclude === undefined || frame.exclude === "NO OTHERS");
  return whole && WHOLE_PARTITION_AGGREGATES.has(call.func);
}

/** 節のすぐ下の計画。 */
function childPlans(plan: LogicalPlan): readonly LogicalPlan[] {
  switch (plan.kind) {
    case "scan":
    case "values":
    case "empty":
    case "working_scan":
      return [];
    case "join":
    case "compound":
    case "semi_join":
      return [plan.left, plan.right];
    case "recursive":
      return [plan.input, ...plan.arms];
    default:
      return [plan.input];
  }
}

/** existence: 行があるかどうかだけが使われる (EXISTS の中身のいちばん外)。 */
function varies(plan: LogicalPlan, existence: boolean): boolean {
  if (existence && (plan.kind === "limit" || plan.kind === "sort" || plan.kind === "project" || plan.kind === "subquery_scan")) {
    // 射影の式の中の副問い合わせは、行の数を変えない。
    return varies(plan.input, true);
  }
  if (plan.kind === "limit" && !limitDecided(plan)) return true;
  if (plan.kind === "window" && !plan.calls.every((call) => windowCallDecided(call, plan.input))) return true;
  if (childPlans(plan).some((child) => varies(child, false))) return true;
  // この節の式の中の副問い合わせ。
  let found = false;
  mapPlanExprsAtDepth({ ...plan, ...shallow(plan) } as LogicalPlan, 0, (e) => {
    found ||= someExpr(e, (n) => "query" in n && varies(n.query, n.kind === "exists_subquery"));
    return e;
  });
  return found;
}

/** 節そのものの式だけを見るために、下の計画を空にした写し (下は childPlans で別に見る)。 */
function shallow(plan: LogicalPlan): Partial<Record<"input" | "left" | "right" | "arms", unknown>> {
  const empty: LogicalPlan = { kind: "empty", schema: [] };
  switch (plan.kind) {
    case "scan":
    case "values":
    case "empty":
    case "working_scan":
      return {};
    case "join":
    case "compound":
    case "semi_join":
      return { left: empty, right: empty };
    case "recursive":
      return { input: empty, arms: [] };
    default:
      return { input: empty };
  }
}

/**
 * CTE の中身を参照ごとに評価すると、参照によって違う行になりうるか (上の規則)。
 * 同じ順位の行の順を主キーで決めるパスと、条件の押し下げを通した形で見る (行数の上限は、走査に下りた条件から分かる)。
 */
export function rowsVaryByReference(body: LogicalPlan): boolean {
  return varies(passPredicatePushdown(passTieOrder(body)), false);
}
