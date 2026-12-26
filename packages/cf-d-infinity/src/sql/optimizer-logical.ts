// 最適化器の論理書換え (Pass 1-3) と、論理計画に全論理パスを掛ける入口 `optimizeLogicalPlan`。
//
//   1. 定数畳み込み & 簡約 (Constant Folding & Simplification)
//   2. 述語押し下げ (Predicate Pushdown — LEFT JOIN の NULL 補完意味論を厳密保存)
//   3. 列プルーニング (Column Pruning — 相関サブクエリの外側参照を破壊しない)
//
// 最初に導出表と VIEW を外側へ溶かし (`flatten.ts`)、押し下げの後に非相関化 (`decorrelate.ts`) を挟む。索引選択は `optimizer-spans.ts`、物理化は
// `optimizer-physical.ts`、外から使う名前は `optimizer.ts` がまとめて公開する。

import {
  sqlInt,
  type SqlValue,
} from "../value";
import {
  aggCallExprs,
  collectColRefs,
  comparisonAffinity,
  evalExprSync,
  exprAffinity,
  exprCollationInfo,
  exprContainsSubquery,
  exprHasOuterRef,
  mapAggCallExprs,
  mapChildExprs,
  mapExpr,
  remapExprCols,
  resolveCollationPair,
  someExpr,
  toSqliteBool,
  type BoundExpr,
  type EvalContext,
} from "./expr";
import { isFixedInStatement, isVolatile, type ConnectionState } from "./connection-funcs";
import { canFail, narrowing } from "./fallible";
import { isEvaluatedOnWrite } from "./optimizer-spans";
import { passTieOrder } from "./tie-order";
import { passVolatileSeek } from "./volatile-seek";
import { isSelectivePlan, keepNestedForLookup, passCorrelatedLookup } from "./correlated-lookup";
import { foldInSubquery } from "./constant-rows";
import { passDecorrelate } from "./decorrelate";
import { passJoinStart } from "./join-start";
import { passRecursiveJoinOrder } from "./recursive-join-order";
import { mapInputCols, passFlatten, through } from "./flatten";
import {
  colRefOfOutput,
  mapRecursive,
  mapWindowCallExprs,
  windowCallExprs,
  type LogicalPlan,
  type OutputColumn,
  type ScanColumnSpec,
} from "./plan";

export interface ExecFaults {
  /** 上位 n 件の並びと n を、間に条件の節がある走査にも渡す (条件で落ちる行が、上位 n 件の枠を取る)。 */
  lateTopNThroughFilter?: boolean;
  /** 走査に渡す n に、OFFSET を足さない。 */
  lateTopNIgnoresOffset?: boolean;
}

export interface OptimizeOptions {
  readonly params?: readonly SqlValue[];
  readonly nowMs?: number;
  /** 文を実行する接続。なければ `changes()` などを畳まない (EXPLAIN など)。 */
  readonly connection?: ConnectionState;
  /** true のとき全最適化 (索引・Coprocessor・押し下げ・HashJoin・TopN) を無効化する。 */
  readonly disableOptimizations?: boolean;
  /** 実行の側の故障スイッチ (試験が、検査の効き目を確かめるのに使う)。 */
  readonly execFaults?: ExecFaults;
  /** ブロッキング演算子・Coprocessor 状態のメモリ上限 (バイト)。 */
  readonly maxMemoryBytes?: number;
  /**
   * 項目を束で読んで条件に当てる読み方 (plan.ts の ordered_filter) の、最初の束の項目の数と、束で読む項目の総数の上限。
   * 省けば、最初の束は 64 件 (LIMIT + OFFSET の 4 倍がそれより大きければ、そちら)、上限は 4,096 件。試験が小さくして、
   * 数十行の表でも「束を重ねる」「予算を超えて、表を 1 度読む計画に切り替わる」道を通す。
   */
  readonly orderedFilter?: { readonly first?: number; readonly budget?: number };
  /**
   * 内部結合を読み始める表の選び直し (join-start.ts) を、試験が切り替える。"written" は選び直さない (書いた順のまま。
   * 前後の費用を比べる)。"unmapped" は障害スイッチで、並べ直した結合の列を元の並びに戻さない (答えの検査が見つけることを確かめる)。
   */
  readonly joinStart?: "written" | "unmapped";
}

// ---- 補助ユーティリティ ----

export function splitConjuncts(expr: BoundExpr): BoundExpr[] {
  if (expr.kind === "binary" && expr.op === "AND") {
    return [...splitConjuncts(expr.left), ...splitConjuncts(expr.right)];
  }
  return [expr];
}

export function combineConjuncts(exprs: readonly BoundExpr[]): BoundExpr | undefined {
  if (exprs.length === 0) return undefined;
  let acc = exprs[0]!;
  for (let i = 1; i < exprs.length; i++) {
    acc = { kind: "binary", op: "AND", left: acc, right: exprs[i]! };
  }
  return acc;
}

/**
 * 列にも副問い合わせにも依らず、文の間は値の変わらない式か。日時関数は文の時刻 (`nowMs`) が決まっていれば定数である。
 * 実行も同じ `nowMs` を使うので、畳み込むと `created_at > datetime('now', '-7 days')` が索引の範囲になる。
 */
function isPureConstantExpr(expr: BoundExpr, evalCtx: EvalContext, foldParams: boolean): boolean {
  return !someExpr(expr, (e) => {
    if (e.kind === "param") return !foldParams;
    if (
      e.kind === "col" ||
      e.kind === "scalar_subquery" ||
      e.kind === "exists_subquery" ||
      e.kind === "in_subquery"
    ) {
      return true;
    }
    if (e.kind === "func") return !isFixedInStatement(e.name, evalCtx);
    return false;
  });
}

function exprHasCorrelatedSubquery(expr: BoundExpr): boolean {
  return someExpr(
    expr,
    (e) =>
      (e.kind === "scalar_subquery" ||
        e.kind === "exists_subquery" ||
        e.kind === "in_subquery") &&
      e.correlated,
  );
}

function mapExprSubqueries(
  expr: BoundExpr,
  fn: (sub: LogicalPlan) => LogicalPlan,
): BoundExpr {
  return mapExpr(expr, (e) => {
    if (e.kind === "scalar_subquery" || e.kind === "exists_subquery" || e.kind === "in_subquery") {
      return { ...e, query: fn(e.query) };
    }
    return e;
  });
}

// ---- Pass 1: 定数畳み込み & 簡約 ----

/**
 * 比較 `x op CAST(定数)` を、同じ答えになる `x op 値` に直す。CAST・COLLATE・導出表の列 (TRIGGER の NEW.c もこれ) は、親和性と照合を
 * 比較に伝えるために値だけにはしないが、比べる相手が決まれば、効くかどうかも決まる。値にすれば、索引の区間になる。
 *
 * 外せるのは、比較に掛かる親和性と照合が、値だけと比べるときと同じ場合に限る。TEXT の列と、親和性はあっても数値でない式との比較は、
 * どちらの値も変換しない。値だけなら TEXT に直すが、値がもう数値でなければ同じことになる。
 */
function plainOperand(x: BoundExpr, c: BoundExpr, constantFirst: boolean, evalCtx: EvalContext, foldParams: boolean): BoundExpr | null {
  if (c.kind !== "cast" && c.kind !== "collate" && c.kind !== "derived_col") return null;
  if (!isPureConstantExpr(c, evalCtx, foldParams)) return null;
  const [cx, cc] = [exprCollationInfo(x), exprCollationInfo(c)];
  if ((constantFirst ? resolveCollationPair(cc, cx) : resolveCollationPair(cx, cc)) !== (cx?.collation ?? "BINARY")) return null;
  let value: SqlValue;
  try {
    value = evalExprSync(c, [], evalCtx);
  } catch {
    return null; // 評価の誤りは、行に届いたときに起きる
  }
  const [wrapped, plain] = [comparisonAffinity(exprAffinity(x), exprAffinity(c)), comparisonAffinity(exprAffinity(x), null)];
  const isNumber = value !== null && value.tag !== "text" && value.tag !== "blob";
  return wrapped === plain || (wrapped === null && plain === "TEXT" && !isNumber) ? { kind: "literal", value } : null;
}

/** 比較の片側だけが定数なら、その側を値に直す。 */
function plainComparison(e: BoundExpr, evalCtx: EvalContext, foldParams: boolean): BoundExpr {
  if (e.kind === "binary" && COMPARISONS.has(e.op)) {
    const right = plainOperand(e.left, e.right, false, evalCtx, foldParams);
    if (right) return { ...e, right };
    const left = plainOperand(e.right, e.left, true, evalCtx, foldParams);
    return left ? { ...e, left } : e;
  }
  if (e.kind === "between") {
    const plain = (bound: BoundExpr) => plainOperand(e.expr, bound, false, evalCtx, foldParams) ?? bound;
    return { ...e, low: plain(e.low), high: plain(e.high) };
  }
  if (e.kind === "in_list") {
    // IN の並びは、左辺の親和性と照合だけで比べる。並びの式の明示の COLLATE だけは効くので、残す。
    const plain = (c: BoundExpr): BoundExpr =>
      (c.kind === "cast" || c.kind === "derived_col") && exprCollationInfo(c)?.explicit !== true ? { kind: "literal", value: evalExprSync(c, [], evalCtx) } : c;
    if (!e.list.every((c) => isPureConstantExpr(c, evalCtx, foldParams))) return e;
    try {
      return { ...e, list: e.list.map(plain) };
    } catch {
      return e;
    }
  }
  return e;
}

const COMPARISONS: ReadonlySet<string> = new Set(["=", "!=", "<", "<=", ">", ">=", "IS", "IS NOT"]);

export function foldConstantExpr(expr: BoundExpr, evalCtx: EvalContext, foldParams: boolean): BoundExpr {
  if (expr.kind === "literal" || expr.kind === "col") return expr;
  if (expr.kind === "param") {
    return foldParams ? { kind: "literal", value: evalCtx.params[expr.index] ?? null } : expr;
  }
  if (expr.kind === "scalar_subquery" || expr.kind === "exists_subquery") {
    return { ...expr, query: passConstantFold(expr.query, evalCtx, foldParams) };
  }
  if (expr.kind === "in_subquery") {
    const folded = mapChildExprs(expr, (child) => foldConstantExpr(child, evalCtx, foldParams)) as typeof expr;
    return foldInSubquery({ ...folded, query: passConstantFold(expr.query, evalCtx, foldParams) }, evalCtx, foldParams);
  }

  let cur = mapChildExprs(expr, (child) => foldConstantExpr(child, evalCtx, foldParams));

  if (cur.kind === "binary") {
    const { left, right } = cur;
    if (cur.op === "AND") {
      if (left.kind === "literal") {
        const lb = toSqliteBool(left.value);
        if (lb === false) return { kind: "literal", value: sqlInt(0n) };
        if (lb === true && right.kind === "literal") {
          const rb = toSqliteBool(right.value);
          return { kind: "literal", value: rb === null ? null : sqlInt(rb ? 1n : 0n) };
        }
      }
      if (right.kind === "literal" && toSqliteBool(right.value) === false) {
        return { kind: "literal", value: sqlInt(0n) };
      }
    } else if (cur.op === "OR") {
      if (left.kind === "literal" && toSqliteBool(left.value) === true) {
        return { kind: "literal", value: sqlInt(1n) };
      }
      if (right.kind === "literal" && toSqliteBool(right.value) === true) {
        return { kind: "literal", value: sqlInt(1n) };
      }
    }
  }

  // CAST / COLLATE / 導出表の列は、親和性・照合順序メタデータを保持するため単独リテラル化しない。
  if (cur.kind === "cast" || cur.kind === "collate" || cur.kind === "derived_col") {
    return cur;
  }

  cur = plainComparison(cur, evalCtx, foldParams);

  if (isPureConstantExpr(cur, evalCtx, foldParams)) {
    try {
      const val = evalExprSync(cur, [], evalCtx);
      const literal: BoundExpr = { kind: "literal", value: val };
      // `'ABC' || ('' COLLATE NOCASE)` の照合は、それを比べる式に効く。値だけにすると失われるので、包んで残す。
      const coll = val?.tag === "text" ? exprCollationInfo(cur) : null;
      return coll === null ? literal : { kind: "collate", expr: literal, collation: coll.collation };
    } catch {
      return cur;
    }
  }
  return cur;
}

/**
 * AND の項のうち、行に依らず決まったものを先に見る。真なら要らず、1 つでも真でなければ 1 行も残らない (null)。SQLite も、行を読む前に
 * これを調べる。残りの項を評価しないので、`? AND json_extract(x, '$.a') = 1` は、? が NULL なら JSON でない行に当たらない。
 */
function constantTermsFirst(terms: readonly BoundExpr[]): BoundExpr[] | null {
  const known = (e: BoundExpr) => (e.kind === "literal" ? toSqliteBool(e.value) === true : undefined);
  return terms.some((e) => known(e) === false) ? null : terms.filter((e) => known(e) === undefined);
}

export function passConstantFold(
  plan: LogicalPlan,
  evalCtx: EvalContext,
  foldParams: boolean,
): LogicalPlan {
  const f = (e: BoundExpr) => foldConstantExpr(e, evalCtx, foldParams);

  switch (plan.kind) {
    case "empty":
      return plan;
    case "values":
      return { ...plan, rows: plan.rows.map((r) => r.map(f)) };
    case "scan": {
      const predicates = constantTermsFirst(plan.predicates.map(f));
      return predicates ? { ...plan, predicates } : { kind: "empty", schema: plan.schema };
    }
    case "filter": {
      const input = passConstantFold(plan.input, evalCtx, foldParams);
      if (input.kind === "empty") return { kind: "empty", schema: plan.schema };
      const terms = constantTermsFirst(splitConjuncts(f(plan.predicate)));
      if (!terms) return { kind: "empty", schema: plan.schema };
      const predicate = combineConjuncts(terms);
      return predicate ? { ...plan, input, predicate } : input;
    }
    case "project": {
      const input = passConstantFold(plan.input, evalCtx, foldParams);
      if (input.kind === "empty") return { kind: "empty", schema: plan.schema };
      return { ...plan, input, exprs: plan.exprs.map(f) };
    }
    case "join": {
      const left = passConstantFold(plan.left, evalCtx, foldParams);
      const right = passConstantFold(plan.right, evalCtx, foldParams);
      const cond = plan.condition ? f(plan.condition) : undefined;
      if (plan.joinType === "FULL") return { ...plan, left, right, condition: cond };
      if (left.kind === "empty") return { kind: "empty", schema: plan.schema };
      if (right.kind === "empty" && plan.joinType !== "LEFT") {
        return { kind: "empty", schema: plan.schema };
      }
      if (cond && plan.joinType !== "LEFT" && !constantTermsFirst(splitConjuncts(cond))) {
        return { kind: "empty", schema: plan.schema };
      }
      return { ...plan, left, right, condition: cond };
    }
    case "aggregate": {
      const input = passConstantFold(plan.input, evalCtx, foldParams);
      const groupBy = plan.groupBy.map(f);
      const aggregates = plan.aggregates.map((a) => mapAggCallExprs(a, f));
      const bareExprs = plan.bareExprs.map(f);
      if (input.kind === "empty" && plan.hasGroupBy) {
        return { kind: "empty", schema: plan.schema };
      }
      return { ...plan, input, groupBy, aggregates, bareExprs };
    }
    case "sort": {
      const input = passConstantFold(plan.input, evalCtx, foldParams);
      if (input.kind === "empty") return { kind: "empty", schema: plan.schema };
      return {
        ...plan,
        input,
        orderBy: plan.orderBy.map((o) => ({ ...o, expr: f(o.expr) })),
      };
    }
    case "limit": {
      const input = passConstantFold(plan.input, evalCtx, foldParams);
      const limit = f(plan.limit);
      const offset = plan.offset ? f(plan.offset) : undefined;
      // 行がなくても、整数でない LIMIT / OFFSET は誤りになる。
      const isInt = (e: BoundExpr | undefined) => !e || (e.kind === "literal" && e.value?.tag === "int");
      if (input.kind === "empty" && isInt(limit) && isInt(offset)) return { kind: "empty", schema: plan.schema };
      if (limit.kind === "literal" && limit.value !== null && limit.value.tag === "int" && limit.value.value === 0n) {
        return { kind: "empty", schema: plan.schema };
      }
      return { ...plan, input, limit, offset };
    }
    case "distinct": {
      const input = passConstantFold(plan.input, evalCtx, foldParams);
      if (input.kind === "empty") return { kind: "empty", schema: plan.schema };
      return { ...plan, input };
    }
    case "compound":
      return {
        ...plan,
        left: passConstantFold(plan.left, evalCtx, foldParams),
        right: passConstantFold(plan.right, evalCtx, foldParams),
      };
    case "subquery_scan": {
      const input = passConstantFold(plan.input, evalCtx, foldParams);
      if (input.kind === "empty") return { kind: "empty", schema: plan.schema };
      return { ...plan, input };
    }
    // 中身が空と分かっても節は残す。同じ CTE の別の参照と、覚えた行の列を揃える。
    case "shared":
      return { ...plan, input: passConstantFold(plan.input, evalCtx, foldParams) };
    case "table_func": {
      const input = passConstantFold(plan.input, evalCtx, foldParams);
      if (input.kind === "empty") return { kind: "empty", schema: plan.schema };
      return { ...plan, input, args: plan.args.map(f), ...(plan.condition ? { condition: f(plan.condition) } : {}) };
    }
    case "window": {
      const input = passConstantFold(plan.input, evalCtx, foldParams);
      if (input.kind === "empty") return { kind: "empty", schema: plan.schema };
      return { ...plan, input, calls: plan.calls.map((c) => mapWindowCallExprs(c, f)) };
    }
    case "semi_join": {
      const left = passConstantFold(plan.left, evalCtx, foldParams);
      const right = passConstantFold(plan.right, evalCtx, foldParams);
      if (left.kind === "empty") return { kind: "empty", schema: plan.schema };
      return {
        ...plan,
        left,
        right,
        leftKeys: plan.leftKeys.map(f),
        rightKeys: plan.rightKeys.map(f),
        residual: plan.residual ? f(plan.residual) : undefined,
      };
    }
    case "recursive": {
      const next = mapRecursive<LogicalPlan>(plan, (p) => passConstantFold(p, evalCtx, foldParams), f);
      return next.input.kind === "empty" ? { kind: "empty", schema: plan.schema } : next;
    }
    case "working_scan":
      return plan;
  }
}

// ---- Pass 2: 述語押し下げ (LEFT JOIN 厳密保全) ----

export function isPushableSimplePred(expr: BoundExpr): boolean {
  return !exprContainsSubquery(expr) && !exprHasOuterRef(expr);
}

/** `c` が真なら NULL でない列の番号。比較と IS NOT NULL だけを見る。 */
function nonNullColumn(c: BoundExpr): number[] {
  const local = (e: BoundExpr) => (e.kind === "col" && (e.outerDepth ?? 0) === 0 ? [e.index] : []);
  if (c.kind === "is_null" && c.negated) return local(c.expr);
  if (c.kind === "binary" && ["=", "!=", "<", "<=", ">", ">="].includes(c.op)) return [...local(c.left), ...local(c.right)];
  return [];
}

/**
 * 上の条件が、片側を NULL で埋めた行を必ず落とすなら、FULL JOIN を LEFT / RIGHT / INNER に弱める (SQLite の外部結合の
 * 弱化)。弱めれば、条件を表まで下ろせて、相手を索引で引ける。弱められなければ null。
 */
function reduceFullJoin(plan: Extract<LogicalPlan, { kind: "join" }>, conjuncts: readonly BoundExpr[]): LogicalPlan | null {
  const w = plan.left.schema.length;
  const known = conjuncts.flatMap(nonNullColumn);
  const keepsLeft = !known.some((i) => i >= w);
  const keepsRight = !known.some((i) => i < w);
  if (keepsLeft && keepsRight) return null;
  if (!keepsRight) return { ...plan, joinType: keepsLeft ? "LEFT" : "INNER" };
  // RIGHT JOIN。副問い合わせの中の外側参照は付け替えられないので、そのときは弱めない。
  if (plan.condition && exprContainsSubquery(plan.condition)) return null;
  const r = plan.right.schema.length;
  const swap = (i: number) => (i < w ? i + r : i - w);
  const joined: LogicalPlan = {
    kind: "join",
    joinType: "LEFT",
    left: plan.right,
    right: plan.left,
    ...(plan.condition ? { condition: remapExprCols(plan.condition, swap) } : {}),
    schema: [...plan.right.schema, ...plan.left.schema],
  };
  return {
    kind: "project",
    input: joined,
    exprs: plan.schema.map((c, i) => colRefOfOutput(swap(i), c)),
    schema: plan.schema,
  };
}

/** 表値関数の行に依らず、入力の行だけで決まる条件か。外側の行を見る条件は、引数も見るときだけ下ろす (非相関化を妨げない)。 */
const guardsTableFunc = (plan: Extract<LogicalPlan, { kind: "table_func" }>, c: BoundExpr): boolean =>
  colsOf(c).every((i) => i < plan.input.schema.length) &&
  !exprHasCorrelatedSubquery(c) &&
  (!exprHasOuterRef(c) || plan.args.some(exprHasOuterRef));

/** 結合の片側 side に掛ける条件が、誤りになりうるか。 */
function failsOn(side: LogicalPlan, c: BoundExpr): boolean {
  if (side.kind === "filter") return failsOn(side.input, c);
  return canFail(c, side.kind === "scan" ? (e) => isEvaluatedOnWrite(side, e) : undefined);
}

/** 条件 moved (元は c) を下ろす。誤りになりうるなら、下では行を絞るだけにして、元の条件を stay に残す (fallible.ts)。 */
function lower(side: LogicalPlan, c: BoundExpr, moved: BoundExpr, down: BoundExpr[], stay: BoundExpr[]): void {
  const fails = failsOn(side, moved);
  if (fails) stay.push(c);
  if (!fails) down.push(moved);
  else if (!isVolatile(moved)) down.push(narrowing(moved));
}

function pushFilterIntoPlan(plan: LogicalPlan, conjuncts: readonly BoundExpr[]): LogicalPlan {
  if (conjuncts.length === 0) return plan;

  switch (plan.kind) {
    case "scan": {
      const guarded = conjuncts.some((c) => !isPushableSimplePred(c));
      const pushable: BoundExpr[] = [];
      const stay: BoundExpr[] = [];
      for (const c of conjuncts) {
        // 上に残る条件 (副問い合わせ) が、誤りになりうる条件を守っていることがある。
        if (!isPushableSimplePred(c)) stay.push(c);
        else if (guarded) lower(plan, c, c, pushable, stay);
        else pushable.push(c);
      }
      const nextScan: LogicalPlan =
        pushable.length > 0 ? { ...plan, predicates: [...plan.predicates, ...pushable] } : plan;
      const rem = combineConjuncts(stay);
      return rem ? { kind: "filter", input: nextScan, predicate: rem, schema: plan.schema } : nextScan;
    }

    case "filter":
      return pushFilterIntoPlan(plan.input, [...splitConjuncts(plan.predicate), ...conjuncts]);

    case "join": {
      if (plan.joinType === "FULL") {
        const reduced = reduceFullJoin(plan, conjuncts);
        if (reduced) return pushFilterIntoPlan(reduced, conjuncts);
        return { kind: "filter", input: plan, predicate: combineConjuncts(conjuncts)!, schema: plan.schema };
      }
      const leftWidth = plan.left.schema.length;
      const leftPush: BoundExpr[] = [];
      const rightPush: BoundExpr[] = [];
      const joinCondAdd: BoundExpr[] = [];
      const stayAbove: BoundExpr[] = [];

      for (const c of conjuncts) {
        if (!isPushableSimplePred(c)) {
          stayAbove.push(c);
          continue;
        }
        const refs = new Set<number>();
        collectColRefs(c, refs);
        let touchesLeft = false;
        let touchesRight = false;
        for (const r of refs) {
          if (r < leftWidth) touchesLeft = true;
          else touchesRight = true;
        }

        if (plan.joinType === "LEFT") {
          // 重要: LEFT JOIN の上 (WHERE) の条件は、左辺単独の述語のみ左子へ押し下げ可能。
          // 右辺単独 (`b.x IS NULL` 等) や両辺参照は絶対に下ろしてはならない。
          if (touchesLeft && !touchesRight) {
            lower(plan.left, c, c, leftPush, stayAbove);
          } else {
            stayAbove.push(c);
          }
        } else {
          // INNER / CROSS JOIN: 左単独→左子、右単独→右子、両辺→JOIN 条件
          if (touchesLeft && !touchesRight) {
            lower(plan.left, c, c, leftPush, stayAbove);
          } else if (touchesRight && !touchesLeft) {
            lower(plan.right, c, remapExprCols(c, (i) => i - leftWidth), rightPush, stayAbove);
          } else if (touchesLeft && touchesRight) {
            joinCondAdd.push(c);
          } else {
            // 定数・無列参照述語は上に残す
            stayAbove.push(c);
          }
        }
      }

      const newLeft = pushFilterIntoPlan(plan.left, leftPush);
      const newRight = pushFilterIntoPlan(plan.right, rightPush);
      const mergedCond = combineConjuncts([
        ...(plan.condition ? splitConjuncts(plan.condition) : []),
        ...joinCondAdd,
      ]);
      const nextJoinType =
        plan.joinType === "CROSS" && mergedCond !== undefined ? "INNER" : plan.joinType;
      let nextPlan: LogicalPlan = {
        ...plan,
        joinType: nextJoinType,
        left: newLeft,
        right: newRight,
        condition: mergedCond,
      };
      const rem = combineConjuncts(stayAbove);
      if (rem) {
        nextPlan = { kind: "filter", input: nextPlan, predicate: rem, schema: plan.schema };
      }
      return nextPlan;
    }

    case "table_func": {
      // 関数の行に依らない条件は、文書を開く前に決める (`json_valid(NEW.ids)` のように、入力の列も見ないものを含む)。LEFT でも、入力の行を
      // 落とす条件なので同じである。
      const down: BoundExpr[] = [];
      const stay: BoundExpr[] = [];
      for (const c of conjuncts) {
        (guardsTableFunc(plan, c) ? down : stay).push(c);
      }
      const next: LogicalPlan = { ...plan, input: pushFilterIntoPlan(plan.input, down) };
      const rem = combineConjuncts(stay);
      return rem ? { kind: "filter", input: next, predicate: rem, schema: plan.schema } : next;
    }

    case "project": {
      // 射影の式で書き直せる述語を、射影の下へ押し下げる。
      const stay: BoundExpr[] = [];
      const down: BoundExpr[] = [];
      for (const c of conjuncts) {
        const moved = isPushableSimplePred(c) && colsOf(c).length > 0 ? through(c, plan.exprs) : null;
        if (moved && isPushableSimplePred(moved)) down.push(moved);
        else stay.push(c);
      }
      return pushFilterAbove({ ...plan, input: pushFilterIntoPlan(plan.input, down) }, stay);
    }

    // 導出表・CTE (ビューを書き下したもの) の外に書いた条件は、中へ下ろす。中身が射影なら、列をそのまま通す条件が
    // さらに走査まで下りて、索引の範囲になる。下ろせない形 (LIMIT・集約・窓・複合) の上には、Filter として残る。
    case "subquery_scan":
      return { ...plan, input: pushFilterIntoPlan(plan.input, conjuncts) };

    // 並べ替えと、全列での DISTINCT は、行を選ぶ条件と順序を入れ替えられる。
    case "sort":
      return { ...plan, input: pushFilterIntoPlan(plan.input, conjuncts) };
    case "distinct":
      if (plan.keyCount !== undefined) return { kind: "filter", input: plan, predicate: combineConjuncts(conjuncts)!, schema: plan.schema };
      return { ...plan, input: pushFilterIntoPlan(plan.input, conjuncts) };

    // 集約の上の条件のうち、GROUP BY の列だけを見るものは、集約の前に掛けても残る組は同じである (照合で違う値が 1 組に
    // まとまる列では、組の代表の値が変わるので下ろさない)。
    case "aggregate": {
      if (!plan.hasGroupBy) break;
      const keys = plan.groupBy.map((g, i) => (plan.groupCollations[i] === "BINARY" ? plainCol(g) : null));
      const [down, stay] = partition(conjuncts, (c) => isPushableSimplePred(c) && colsOf(c).every((i) => keys[i]));
      if (down.length === 0) break;
      const input = pushFilterIntoPlan(plan.input, down.map((c) => remapExprCols(c, (i) => keys[i]!.index)));
      return pushFilterAbove({ ...plan, input }, stay);
    }

    // 複合問い合わせでは、両方の腕に掛ける。重複を除く複合では、照合で違う値が 1 行にまとまる列の条件は下ろさない。
    case "compound": {
      const merges = (c: BoundExpr) => plan.op !== "UNION ALL" && someExpr(c, (e) => e.kind === "col" && e.collation !== "BINARY");
      const [down, stay] = partition(conjuncts, (c) => isPushableSimplePred(c) && colsOf(c).length > 0 && !merges(c));
      if (down.length === 0) break;
      const next = { ...plan, left: pushFilterIntoPlan(plan.left, down), right: pushFilterIntoPlan(plan.right, down) };
      return pushFilterAbove(next, stay);
    }
  }
  return pushFilterAbove(plan, conjuncts);
}

function pushFilterAbove(plan: LogicalPlan, conjuncts: readonly BoundExpr[]): LogicalPlan {
  const predicate = combineConjuncts(conjuncts);
  return predicate ? { kind: "filter", input: plan, predicate, schema: plan.schema } : plan;
}

type ColExpr = Extract<BoundExpr, { kind: "col" }>;
/** この計画の入力の列そのものなら、その列参照。 */
const plainCol = (e: BoundExpr | undefined): ColExpr | null => (e?.kind === "col" && (e.outerDepth ?? 0) === 0 ? e : null);

function colsOf(e: BoundExpr): number[] {
  const refs = new Set<number>();
  collectColRefs(e, refs);
  return [...refs];
}

function partition<T>(items: readonly T[], pred: (x: T) => boolean): [T[], T[]] {
  const yes: T[] = [];
  const no: T[] = [];
  for (const x of items) (pred(x) ? yes : no).push(x);
  return [yes, no];
}

export function passPredicatePushdown(plan: LogicalPlan): LogicalPlan {
  const pushSub = (e: BoundExpr) => mapExprSubqueries(e, passPredicatePushdown);

  switch (plan.kind) {
    case "scan":
    case "empty":
    case "working_scan":
      return plan;
    case "recursive":
      return mapRecursive<LogicalPlan>(plan, passPredicatePushdown, pushSub);
    case "values":
      return { ...plan, rows: plan.rows.map((r) => r.map(pushSub)) };
    case "filter": {
      const optInput = passPredicatePushdown(plan.input);
      const pred = pushSub(plan.predicate);
      return pushFilterIntoPlan(optInput, splitConjuncts(pred));
    }
    case "project":
      return {
        ...plan,
        input: passPredicatePushdown(plan.input),
        exprs: plan.exprs.map(pushSub),
      };
    case "join": {
      let left = passPredicatePushdown(plan.left);
      let right = passPredicatePushdown(plan.right);
      let cond = plan.condition ? pushSub(plan.condition) : undefined;
      // JOIN 自身の ON 句の単一側述語を子へ押し下げ (LEFT JOIN は右辺のみ可、左辺は不可!)
      if (cond) {
        const leftWidth = left.schema.length;
        const leftPush: BoundExpr[] = [];
        const rightPush: BoundExpr[] = [];
        const keepInOn: BoundExpr[] = [];
        for (const c of splitConjuncts(cond)) {
          if (!isPushableSimplePred(c)) {
            keepInOn.push(c);
            continue;
          }
          const refs = new Set<number>();
          collectColRefs(c, refs);
          let touchesLeft = false;
          let touchesRight = false;
          for (const r of refs) {
            if (r < leftWidth) touchesLeft = true;
            else touchesRight = true;
          }
          if (plan.joinType === "FULL") {
            // どちらの行も残るので、ON の条件はどちらの表にも下ろせない。
            keepInOn.push(c);
          } else if (plan.joinType === "LEFT") {
            // LEFT JOIN ON 句の右単独述語は右表に押し下げて完全に等価。左単独は ON に残す。
            if (touchesRight && !touchesLeft) {
              lower(right, c, remapExprCols(c, (i) => i - leftWidth), rightPush, keepInOn);
            } else {
              keepInOn.push(c);
            }
          } else {
            if (touchesLeft && !touchesRight) lower(left, c, c, leftPush, keepInOn);
            else if (touchesRight && !touchesLeft) {
              lower(right, c, remapExprCols(c, (i) => i - leftWidth), rightPush, keepInOn);
            } else keepInOn.push(c);
          }
        }
        left = pushFilterIntoPlan(left, leftPush);
        right = pushFilterIntoPlan(right, rightPush);
        cond = combineConjuncts(keepInOn);
      }
      return { ...plan, left, right, condition: cond };
    }
    case "aggregate":
      return {
        ...plan,
        input: passPredicatePushdown(plan.input),
        groupBy: plan.groupBy.map(pushSub),
        aggregates: plan.aggregates.map((a) => mapAggCallExprs(a, pushSub)),
        bareExprs: plan.bareExprs.map(pushSub),
      };
    case "sort":
      return {
        ...plan,
        input: passPredicatePushdown(plan.input),
        orderBy: plan.orderBy.map((o) => ({ ...o, expr: pushSub(o.expr) })),
      };
    case "limit":
      return {
        ...plan,
        input: passPredicatePushdown(plan.input),
        limit: pushSub(plan.limit),
        offset: plan.offset ? pushSub(plan.offset) : undefined,
      };
    case "distinct":
      return { ...plan, input: passPredicatePushdown(plan.input) };
    case "compound":
      return {
        ...plan,
        left: passPredicatePushdown(plan.left),
        right: passPredicatePushdown(plan.right),
      };
    case "subquery_scan":
    case "shared":
      return { ...plan, input: passPredicatePushdown(plan.input) };
    case "semi_join":
      return {
        ...plan,
        left: passPredicatePushdown(plan.left),
        right: passPredicatePushdown(plan.right),
      };
    case "table_func": {
      const next = { ...plan, input: passPredicatePushdown(plan.input), args: plan.args.map(pushSub), condition: undefined };
      const on = plan.condition ? splitConjuncts(pushSub(plan.condition)) : [];
      // LEFT JOIN の ON は、偽でも入力の行を残すので、そのままにする。
      return plan.joinType === "LEFT" ? { ...next, condition: combineConjuncts(on) } : pushFilterIntoPlan(next, on);
    }
    case "window":
      // 窓の上の述語は窓の下へ押し下げない (窓関数の値は区分の全行に依存する)。
      return {
        ...plan,
        input: passPredicatePushdown(plan.input),
        calls: plan.calls.map((c) => mapWindowCallExprs(c, pushSub)),
      };
  }
}

// ---- Pass 3: 列プルーニング ----

function fullColSet(width: number): Set<number> {
  const s = new Set<number>();
  for (let i = 0; i < width; i++) s.add(i);
  return s;
}

function identityMap(width: number): Map<number, number> {
  const m = new Map<number, number>();
  for (let i = 0; i < width; i++) m.set(i, i);
  return m;
}

/**
 * 何か所かで読む CTE (Shared) の、覚える列を決めるための状態。1 つの計画の刈り込みの間だけ使う。
 *
 * 不変条件: 同じ CTE の節は、全部が同じ中身と同じ列を持つ (どの参照が先に走っても、覚えた行をどの参照も読める)。
 * 覚える列は、どれかの参照が読む列の和にする。参照ごとの読む列は、上から下へ刈り込みを進めて初めて分かるので、
 * 同じ計画を何度か辿る:
 * - plain: 普通の刈り込み。列の決まっていない Shared があったことだけを覚える (無ければ、これで終わり)
 * - census: Shared ごとに、この計画にある参照の番号 (Shared.ref) を集める。束縛した参照 (Shared.uses) が全部ここに
 *   揃っている CTE だけ、列を決める。揃っていない CTE (別に計画する部分にも参照がある。UPDATE の SET の式など) は、
 *   その部分が何を読むかをここからは知れないので、全部の列を覚えたままにする
 * - needs: 参照ごとの読む列を集めて和を取る。中身は、その和で刈って辿る (中にある別の Shared の読む列が決まる)。
 *   和が増えなくなるまで繰り返す
 * - apply: 最初に出会った参照の中身を和で刈り、同じ CTE のほかの参照にも、その同じ中身と列の対応を使う
 */
interface SharedColumns {
  phase: "plain" | "census" | "needs" | "apply";
  undecided: boolean;
  readonly refs: Map<number, Set<number>>;
  readonly complete: Set<number>;
  readonly needs: Map<number, Set<number>>;
  grew: boolean;
  readonly decided: Map<number, { readonly input: LogicalPlan; readonly indexMap: Map<number, number>; readonly columns: readonly number[] }>;
}

const pruneAll = (plan: LogicalPlan, ctx: SharedColumns): LogicalPlan => prunePlan(plan, fullColSet(plan.schema.length), ctx).plan;

function pruneShared(
  plan: Extract<LogicalPlan, { kind: "shared" }>,
  needed: Set<number>,
  ctx: SharedColumns,
): { plan: LogicalPlan; indexMap: Map<number, number> } {
  const width = plan.schema.length;
  const whole = () => ({ plan: { ...plan, input: pruneAll(plan.input, ctx) }, indexMap: identityMap(width) });
  // 列を決めた後の節 (副問い合わせを計画し直すときなど) は、中だけを刈る。
  if (plan.columns || plan.ref === undefined || !plan.uses) return whole();
  switch (ctx.phase) {
    case "plain":
      ctx.undecided = true;
      return whole();
    case "census": {
      const refs = ctx.refs.get(plan.key) ?? new Set<number>();
      ctx.refs.set(plan.key, refs.add(plan.ref));
      if (refs.size === plan.uses.count) ctx.complete.add(plan.key);
      return whole();
    }
    case "needs": {
      if (!ctx.complete.has(plan.key)) return whole();
      const union = ctx.needs.get(plan.key) ?? new Set<number>();
      ctx.needs.set(plan.key, union);
      for (const i of needed) {
        if (i < 0 || i >= width || union.has(i)) continue;
        union.add(i);
        ctx.grew = true;
      }
      prunePlan(plan.input, new Set(union), ctx);
      return { plan, indexMap: identityMap(width) };
    }
    case "apply": {
      if (!ctx.complete.has(plan.key)) return whole();
      let decided = ctx.decided.get(plan.key);
      if (!decided) {
        const res = prunePlan(plan.input, new Set(ctx.needs.get(plan.key)), ctx);
        const columns: number[] = res.plan.schema.map(() => -1);
        for (const [from, to] of res.indexMap) if (to < columns.length && columns[to] === -1) columns[to] = from;
        decided = { input: res.plan, indexMap: res.indexMap, columns };
        ctx.decided.set(plan.key, decided);
      }
      return { plan: { ...plan, input: decided.input, columns: decided.columns, schema: decided.input.schema }, indexMap: decided.indexMap };
    }
  }
}

/**
 * 式が読む入力の列を out に足す。相関副問い合わせの中から入力の行を指す参照 (入れ子の深さと同じ outerDepth の列) も含む。
 * 刈り込みは、これで集めた列だけを残す。相関副問い合わせを持つ式の下でも、読まない列は落ちる。
 */
function collectInputCols(expr: BoundExpr, out: Set<number>): void {
  if (!exprHasCorrelatedSubquery(expr)) return collectColRefs(expr, out);
  mapInputCols(expr, (col) => (out.add(col.index), col));
}

/** 式が読む入力の列の位置を書き換える。相関副問い合わせの中の参照も書き換える。 */
function remapInputCols(expr: BoundExpr, remap: (index: number) => number): BoundExpr {
  if (!exprHasCorrelatedSubquery(expr)) return remapExprCols(expr, remap);
  return mapInputCols(expr, (col) => {
    const to = remap(col.index);
    return to === col.index ? col : { ...col, index: to };
  });
}

function prunePlan(
  plan: LogicalPlan,
  needed: Set<number>,
  ctx: SharedColumns,
): { plan: LogicalPlan; indexMap: Map<number, number> } {
  const pruneSub = (e: BoundExpr) => mapExprSubqueries(e, (q) => pruneAll(q, ctx));

  switch (plan.kind) {
    case "scan": {
      const keepSet = new Set<number>(needed);
      for (const p of plan.predicates) collectInputCols(p, keepSet);
      const keptIndices = [...keepSet].filter((i) => i >= 0 && i < plan.columns.length).sort((a, b) => a - b);
      const indexMap = new Map<number, number>();
      const newCols: ScanColumnSpec[] = [];
      const newSchema: OutputColumn[] = [];
      for (let newIdx = 0; newIdx < keptIndices.length; newIdx++) {
        const oldIdx = keptIndices[newIdx]!;
        indexMap.set(oldIdx, newIdx);
        newCols.push(plan.columns[oldIdx]!);
        newSchema.push(plan.schema[oldIdx]!);
      }
      const newPreds = plan.predicates.map((p) =>
        remapInputCols(pruneSub(p), (i) => indexMap.get(i) ?? i),
      );
      return {
        plan: { ...plan, columns: newCols, predicates: newPreds, schema: newSchema },
        indexMap,
      };
    }

    case "filter": {
      const pred = pruneSub(plan.predicate);
      const childNeeded = new Set<number>(needed);
      collectInputCols(pred, childNeeded);
      const childRes = prunePlan(plan.input, childNeeded, ctx);
      const remappedPred = remapInputCols(pred, (i) => childRes.indexMap.get(i) ?? i);
      return {
        plan: {
          ...plan,
          input: childRes.plan,
          predicate: remappedPred,
          schema: childRes.plan.schema,
        },
        indexMap: childRes.indexMap,
      };
    }

    case "project": {
      const exprs = plan.exprs.map(pruneSub);
      const keptIndices = [...needed]
        .filter((i) => i >= 0 && i < exprs.length)
        .sort((a, b) => a - b);
      const keptExprs = keptIndices.map((i) => exprs[i]!);
      const childNeeded = new Set<number>();
      for (const e of keptExprs) collectInputCols(e, childNeeded);
      const childRes = prunePlan(plan.input, childNeeded, ctx);
      const remappedExprs = keptExprs.map((e) =>
        remapInputCols(e, (i) => childRes.indexMap.get(i) ?? i),
      );
      const newSchema = keptIndices.map((i) => plan.schema[i]!);
      const outMap = new Map<number, number>();
      for (let pos = 0; pos < keptIndices.length; pos++) {
        outMap.set(keptIndices[pos]!, pos);
      }
      return {
        plan: {
          ...plan,
          input: childRes.plan,
          exprs: remappedExprs,
          schema: newSchema,
        },
        indexMap: outMap,
      };
    }

    case "join": {
      const cond = plan.condition ? pruneSub(plan.condition) : undefined;
      const leftWidth = plan.left.schema.length;
      const allNeeded = new Set<number>(needed);
      if (cond) collectInputCols(cond, allNeeded);

      const leftNeeded = new Set<number>();
      const rightNeeded = new Set<number>();
      for (const i of allNeeded) {
        if (i < leftWidth) leftNeeded.add(i);
        else rightNeeded.add(i - leftWidth);
      }

      const leftRes = prunePlan(plan.left, leftNeeded, ctx);
      const rightRes = prunePlan(plan.right, rightNeeded, ctx);
      const newLeftWidth = leftRes.plan.schema.length;
      const combinedMap = new Map<number, number>();
      for (const [oldI, newI] of leftRes.indexMap) combinedMap.set(oldI, newI);
      for (const [oldR, newR] of rightRes.indexMap) {
        combinedMap.set(leftWidth + oldR, newLeftWidth + newR);
      }
      const remappedCond = cond
        ? remapInputCols(cond, (i) => combinedMap.get(i) ?? i)
        : undefined;
      return {
        plan: {
          ...plan,
          left: leftRes.plan,
          right: rightRes.plan,
          condition: remappedCond,
          schema: [...leftRes.plan.schema, ...rightRes.plan.schema],
        },
        indexMap: combinedMap,
      };
    }

    case "aggregate": {
      const groupBy = plan.groupBy.map(pruneSub);
      const aggregates = plan.aggregates.map((a) => mapAggCallExprs(a, pruneSub));
      const bareExprs = plan.bareExprs.map(pruneSub);
      const childNeeded = new Set<number>();
      for (const g of groupBy) collectInputCols(g, childNeeded);
      for (const a of aggregates) for (const e of aggCallExprs(a)) collectInputCols(e, childNeeded);
      for (const b of bareExprs) collectInputCols(b, childNeeded);

      const childRes = prunePlan(plan.input, childNeeded, ctx);
      const remap = (e: BoundExpr) => remapInputCols(e, (i) => childRes.indexMap.get(i) ?? i);
      return {
        plan: {
          ...plan,
          input: childRes.plan,
          groupBy: groupBy.map(remap),
          aggregates: aggregates.map((a) => mapAggCallExprs(a, remap)),
          bareExprs: bareExprs.map(remap),
        },
        indexMap: identityMap(plan.schema.length),
      };
    }

    case "sort": {
      const orderBy = plan.orderBy.map((o) => ({ ...o, expr: pruneSub(o.expr) }));
      const childNeeded = new Set<number>(needed);
      for (const o of orderBy) collectInputCols(o.expr, childNeeded);
      const childRes = prunePlan(plan.input, childNeeded, ctx);
      const remappedOrder = orderBy.map((o) => ({
        ...o,
        expr: remapInputCols(o.expr, (i) => childRes.indexMap.get(i) ?? i),
      }));
      return {
        plan: { ...plan, input: childRes.plan, orderBy: remappedOrder, schema: childRes.plan.schema },
        indexMap: childRes.indexMap,
      };
    }

    case "limit": {
      const childRes = prunePlan(plan.input, needed, ctx);
      return {
        plan: {
          ...plan,
          input: childRes.plan,
          limit: pruneSub(plan.limit),
          offset: plan.offset ? pruneSub(plan.offset) : undefined,
          schema: childRes.plan.schema,
        },
        indexMap: childRes.indexMap,
      };
    }

    case "distinct": {
      const childRes = prunePlan(plan.input, fullColSet(plan.input.schema.length), ctx);
      return {
        plan: { ...plan, input: childRes.plan, schema: childRes.plan.schema },
        indexMap: childRes.indexMap,
      };
    }

    case "compound": {
      const leftRes = prunePlan(plan.left, fullColSet(plan.left.schema.length), ctx);
      const rightRes = prunePlan(plan.right, fullColSet(plan.right.schema.length), ctx);
      return {
        plan: { ...plan, left: leftRes.plan, right: rightRes.plan },
        indexMap: identityMap(plan.schema.length),
      };
    }

    // 参照ごとに要る列が違っても、覚える行は 1 つなので、どれかの参照が読む列を残す。
    case "shared":
      return pruneShared(plan, needed, ctx);

    case "subquery_scan": {
      const childRes = prunePlan(plan.input, needed, ctx);
      return {
        plan: {
          ...plan,
          input: childRes.plan,
          schema: childRes.plan.schema.map((c) => ({ ...c, tableName: plan.alias || c.tableName })),
        },
        indexMap: childRes.indexMap,
      };
    }

    case "table_func": {
      const args = plan.args.map(pruneSub);
      const condition = plan.condition ? pruneSub(plan.condition) : undefined;
      const width = plan.input.schema.length;
      const used = new Set<number>(needed);
      if (condition) collectInputCols(condition, used);
      const inputNeeded = new Set([...used].filter((i) => i >= 0 && i < width));
      for (const a of args) collectInputCols(a, inputNeeded);
      const childRes = prunePlan(plan.input, inputNeeded, ctx);
      const kept = plan.columns.map((_, i) => i).filter((i) => used.has(width + i));
      const indexMap = new Map(childRes.indexMap);
      kept.forEach((i, at) => indexMap.set(width + i, childRes.plan.schema.length + at));
      const remapIn = (e: BoundExpr) => remapInputCols(e, (i) => childRes.indexMap.get(i) ?? i);
      return {
        plan: {
          ...plan,
          input: childRes.plan,
          args: args.map(remapIn),
          ...(condition ? { condition: remapInputCols(condition, (i) => indexMap.get(i) ?? i) } : {}),
          columns: kept.map((i) => plan.columns[i]!),
          schema: [...childRes.plan.schema, ...kept.map((i) => plan.schema[width + i]!)],
        },
        indexMap,
      };
    }

    case "values":
      return {
        plan: { ...plan, rows: plan.rows.map((r) => r.map(pruneSub)) },
        indexMap: identityMap(plan.schema.length),
      };

    case "empty":
    case "working_scan":
      return { plan, indexMap: identityMap(plan.schema.length) };

    case "recursive":
      // 列は展開と重複の判定に使うので、上が読まなくても全部残す。
      return {
        plan: mapRecursive<LogicalPlan>(plan, (p) => pruneAll(p, ctx), pruneSub),
        indexMap: identityMap(plan.schema.length),
      };

    case "semi_join": {
      const leftWidth = plan.left.schema.length;
      const leftNeeded = new Set<number>([...needed].filter((i) => i >= 0 && i < leftWidth));
      const rightNeeded = new Set<number>();
      for (const k of plan.leftKeys) collectInputCols(k, leftNeeded);
      for (const k of plan.rightKeys) collectInputCols(k, rightNeeded);
      if (plan.residual) {
        const refs = new Set<number>();
        collectInputCols(plan.residual, refs);
        for (const i of refs) {
          if (i < leftWidth) leftNeeded.add(i);
          else rightNeeded.add(i - leftWidth);
        }
      }
      const leftRes = prunePlan(plan.left, leftNeeded, ctx);
      const rightRes = prunePlan(plan.right, rightNeeded, ctx);
      const newLeftWidth = leftRes.plan.schema.length;
      const remapL = (e: BoundExpr) => remapInputCols(e, (i) => leftRes.indexMap.get(i) ?? i);
      const remapR = (e: BoundExpr) => remapInputCols(e, (i) => rightRes.indexMap.get(i) ?? i);
      const residual = plan.residual
        ? remapInputCols(plan.residual, (i) =>
            i < leftWidth
              ? (leftRes.indexMap.get(i) ?? i)
              : newLeftWidth + (rightRes.indexMap.get(i - leftWidth) ?? i - leftWidth),
          )
        : undefined;
      return {
        plan: {
          ...plan,
          left: leftRes.plan,
          right: rightRes.plan,
          leftKeys: plan.leftKeys.map(remapL),
          rightKeys: plan.rightKeys.map(remapR),
          residual,
          schema: leftRes.plan.schema,
        },
        indexMap: leftRes.indexMap,
      };
    }

    case "window": {
      // 窓の結果列はすべて残し、入力列は上が使う列と窓の式が使う列だけ残す。
      const calls = plan.calls.map((c) => mapWindowCallExprs(c, pruneSub));
      const inputWidth = plan.input.schema.length;
      const exprs = calls.flatMap(windowCallExprs);
      const childNeeded = new Set<number>([...needed].filter((i) => i >= 0 && i < inputWidth));
      for (const e of exprs) collectInputCols(e, childNeeded);
      const childRes = prunePlan(plan.input, childNeeded, ctx);
      const newInputWidth = childRes.plan.schema.length;
      const remap = (e: BoundExpr) => remapInputCols(e, (i) => childRes.indexMap.get(i) ?? i);
      const indexMap = new Map<number, number>(childRes.indexMap);
      for (let k = 0; k < calls.length; k++) indexMap.set(inputWidth + k, newInputWidth + k);
      return {
        plan: {
          ...plan,
          input: childRes.plan,
          calls: calls.map((c) => mapWindowCallExprs(c, remap)),
          schema: [...childRes.plan.schema, ...plan.schema.slice(inputWidth)],
        },
        indexMap,
      };
    }
  }
}

// ---- 1 つの min / max を、索引の端の 1 行にする ----

/**
 * `SELECT max(c) FROM t WHERE g = ?` は、(g, c) の索引があれば端の 1 行で答えられる。集約のままでは、当たる行を
 * 全部読んでから最大を取っていた。集約の入力を「NULL でない行を、その列の順に並べた先頭の 1 行」に絞る:
 *
 *   Aggregate(max(c), X)  →  Aggregate(max(c), Limit(1, Sort(c DESC, Filter(c IS NOT NULL, X))))
 *
 * 並べ替えと LIMIT は TopN になり、索引の順が使えれば走査は 1 行で止まる。使えなくても、Region ごとの上位 1 行で済む。
 * 直すのは、値が等しければ表現も同じになる列だけである (BINARY の照合で、親和性が TEXT か数値)。照合や型をまたいで
 * 等しい値 ('a' と 'A'、1 と 1.0) があると、どちらを返すかが読む順で変わる。入力は 1 つの表の走査に限る。
 */
function passMinMaxToTopOne(plan: LogicalPlan): LogicalPlan {
  const sub = passMinMaxToTopOne;
  switch (plan.kind) {
    case "scan":
    case "values":
    case "empty":
    case "working_scan":
      return plan;
    case "recursive":
      return mapRecursive<LogicalPlan>(plan, sub, (e) => e);
    case "join":
    case "compound":
    case "semi_join":
      return { ...plan, left: sub(plan.left), right: sub(plan.right) };
    case "filter":
    case "project":
    case "sort":
    case "limit":
    case "distinct":
    case "subquery_scan":
    case "shared":
    case "table_func":
    case "window":
      return { ...plan, input: sub(plan.input) };
    case "aggregate": {
      const call = plan.aggregates[0];
      const arg = call?.args[0];
      let base = plan.input;
      while (base.kind === "filter") base = base.input;
      if (
        plan.hasGroupBy ||
        plan.groupBy.length > 0 ||
        plan.bareExprs.length > 0 ||
        plan.aggregates.length !== 1 ||
        !call ||
        (call.func !== "min" && call.func !== "max") ||
        call.filter !== undefined ||
        call.args.length !== 1 ||
        !arg ||
        arg.kind !== "col" ||
        (arg.outerDepth ?? 0) !== 0 ||
        call.collation !== "BINARY" ||
        arg.affinity === null ||
        arg.affinity === "BLOB" ||
        base.kind !== "scan" ||
        (base.ftsMatches?.length ?? 0) > 0 ||
        planHasCorrelatedCondition(plan.input)
      ) {
        return { ...plan, input: sub(plan.input) };
      }
      const present = pushFilterIntoPlan(plan.input, [{ kind: "is_null", expr: arg, negated: true }]);
      const sorted: LogicalPlan = {
        kind: "sort",
        input: present,
        orderBy: [{ expr: arg, dir: call.func === "min" ? "ASC" : "DESC", collation: call.collation }],
        anyOrderAmongTies: true,
        schema: present.schema,
      };
      return { ...plan, input: { kind: "limit", input: sorted, limit: { kind: "literal", value: sqlInt(1n) }, schema: present.schema } };
    }
  }
}

/** Filter の連なりに、外側への参照か副問い合わせを持つ条件があるか。 */
function planHasCorrelatedCondition(plan: LogicalPlan): boolean {
  for (let cur = plan; cur.kind === "filter"; cur = cur.input) {
    if (exprContainsSubquery(cur.predicate) || exprHasOuterRef(cur.predicate)) return true;
  }
  return false;
}

/**
 * 使わない列を落とす。shareColumns が真なら、何か所かで読む CTE (Shared) の覚える列も決める (SharedColumns)。
 * 決めるのは、ほかの書換えが全部済んだ後の 1 度だけにする (相関副問い合わせが結合になった後のほうが、読む列が少ない)。
 */
export function passColumnPruning(plan: LogicalPlan, shareColumns = true): LogicalPlan {
  const ctx: SharedColumns = { phase: "plain", undecided: false, refs: new Map(), complete: new Set(), needs: new Map(), grew: false, decided: new Map() };
  const plain = pruneAll(plan, ctx);
  if (!ctx.undecided || !shareColumns) return plain;
  ctx.phase = "census";
  pruneAll(plan, ctx);
  if (ctx.complete.size === 0) return plain;
  ctx.phase = "needs";
  do {
    ctx.grew = false;
    pruneAll(plan, ctx);
  } while (ctx.grew);
  ctx.phase = "apply";
  return pruneAll(plan, ctx);
}
/** 論理計画に全最適化パスを適用して論理計画を返す (EXPLAIN / テスト用)。 */
export function optimizeLogicalPlan(
  plan: LogicalPlan,
  opts: OptimizeOptions = {},
): LogicalPlan {
  const evalCtx: EvalContext = { params: opts.params ?? [], nowMs: opts.nowMs, connection: opts.connection };
  const foldParams = opts.params !== undefined;
  // 同じ順位の行の順は、最適化を止めた計画でも同じにする。どの書換えよりも前に決める。
  const drawn = passVolatileSeek(passTieOrder(plan), evalCtx, foldParams);
  if (opts.disableOptimizations) return drawn;
  // 導出表と VIEW を外側の問い合わせに溶かす。後のパスは、書き下した問い合わせと同じ形を見る。
  const flat = passFlatten(drawn, (p) => passColumnPruning(p, false));
  let cur = passPredicatePushdown(passConstantFold(flat, evalCtx, foldParams));
  // 導出表の定数の列 (`'old' AS src`) への条件は、腕の中へ下りて初めて定数になる。決して成り立たない腕は、ここで落ちる。
  if (flat !== drawn) cur = passConstantFold(cur, evalCtx, foldParams);
  cur = passRecursiveJoinOrder(cur);
  if (opts.joinStart !== "written") cur = passJoinStart(cur, opts.joinStart === "unmapped");
  // 押し下げの後 (内側の局所条件が走査へ下りた形) で非相関化し、その後で列を刈る。
  cur = passDecorrelate(cur, keepNestedForLookup, isSelectivePlan);
  // 自分が相関副問い合わせの中身なら、入れ子のまま評価される。外側の値で内側を索引引きする形に直す。
  cur = passCorrelatedLookup(cur);
  cur = passMinMaxToTopOne(cur);
  cur = passColumnPruning(cur);
  return cur;
}
