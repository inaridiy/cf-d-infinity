// Pure TypeScript による SQLite 厳密 5 型式評価コア + モジュール再エクスポートファサード。
//
// 設計原則:
// - 実行時 SQLite WASM に一切依存しない (Pure TypeScript 100%)。
// - RegionDO 同期 Coprocessor (`exec/coprocessor.ts`) と Worker 非同期 Batch Executor (`exec/operators.ts`) の
//   双方で完全に同一の式評価器を共有する (単一正規実装)。
// - 型・ビジタは `expr-ir.ts`、変換・スカラー関数は `functions.ts`、集約は `aggregates.ts` に分離し、
//   このファイルは公開 API の安定性を保つため全シンボルを再エクスポートする。

import { SqlError, UnsupportedError } from "../errors";
import {
  INT64_MAX,
  INT64_MIN,
  compareValues,
  sqlInt,
  sqlReal,
  sqlText,
  type Collation,
  type SqlValue,
} from "../value";
import {
  EMPTY_EVAL_CTX,
  exprAffinity,
  exprCollation,
  exprCollationInfo,
  exprContainsSubquery,
  mapChildExprs,
  resolveCollationPair,
  resolveComparisonCollation,
  resolveFuncCollation,
  someExpr,
  type BinaryOp,
  type BoundExpr,
  type EvalContext,
} from "./expr-ir";
import {
  TWO_POW_63_FLOAT,
  applyInListAffinity,
  castSqlValue,
  castToInt64,
  castToTextValue,
  compareWithAffinity,
  evalScalarFunc,
  matchSqliteGlob,
  matchSqliteLike,
  numerifyForArithmetic,
  requireInt64,
  toSqliteBool,
} from "./functions";
import { NARROW_FUNC, isEvalError } from "./fallible";
import { evalJsonArrow } from "./json";

export * from "./expr-ir";
export * from "./functions";
export * from "./aggregates";

// ---- 算術・ビット・比較演算子 ----

function evalArithmetic(
  op: "+" | "-" | "*" | "/" | "%",
  lv: SqlValue,
  rv: SqlValue,
): SqlValue {
  if (lv === null || rv === null) return null;
  const a = numerifyForArithmetic(lv);
  const b = numerifyForArithmetic(rv);

  if (op === "%") {
    const ia = castToInt64(a);
    const ib = castToInt64(b);
    if (ib === 0n) return null;
    const rem = ia === INT64_MIN && ib === -1n ? 0n : ia % ib;
    if (a.tag === "real" || b.tag === "real") {
      return sqlReal(Number(rem));
    }
    return sqlInt(rem);
  }

  if (a.tag === "int" && b.tag === "int") {
    switch (op) {
      case "+": {
        const res = a.value + b.value;
        if (res >= INT64_MIN && res <= INT64_MAX) return sqlInt(res);
        return sqlReal(Number(a.value) + Number(b.value));
      }
      case "-": {
        const res = a.value - b.value;
        if (res >= INT64_MIN && res <= INT64_MAX) return sqlInt(res);
        return sqlReal(Number(a.value) - Number(b.value));
      }
      case "*": {
        const res = a.value * b.value;
        if (res >= INT64_MIN && res <= INT64_MAX) return sqlInt(res);
        return sqlReal(Number(a.value) * Number(b.value));
      }
      case "/": {
        if (b.value === 0n) return null;
        if (a.value === INT64_MIN && b.value === -1n) {
          return sqlReal(TWO_POW_63_FLOAT);
        }
        return sqlInt(a.value / b.value);
      }
    }
  }

  const fa = a.tag === "real" ? a.value : Number(a.value);
  const fb = b.tag === "real" ? b.value : Number(b.value);
  switch (op) {
    case "+":
      return sqlReal(fa + fb);
    case "-":
      return sqlReal(fa - fb);
    case "*":
      return sqlReal(fa * fb);
    case "/":
      if (fb === 0) return null;
      return sqlReal(fa / fb);
  }
}

function evalBitwise(op: "&" | "|" | "<<" | ">>", lv: SqlValue, rv: SqlValue): SqlValue {
  if (lv === null || rv === null) return null;
  const a = castToInt64(lv);
  const b = castToInt64(rv);
  switch (op) {
    case "&":
      return sqlInt(BigInt.asIntN(64, a & b));
    case "|":
      return sqlInt(BigInt.asIntN(64, a | b));
    case "<<": {
      if (b >= 64n) return sqlInt(0n);
      if (b <= -64n) return sqlInt(a < 0n ? -1n : 0n);
      if (b < 0n) return sqlInt(BigInt.asIntN(64, a >> -b));
      return sqlInt(BigInt.asIntN(64, a << b));
    }
    case ">>": {
      if (b >= 64n) return sqlInt(a < 0n ? -1n : 0n);
      if (b <= -64n) return sqlInt(0n);
      if (b < 0n) return sqlInt(BigInt.asIntN(64, a << -b));
      return sqlInt(BigInt.asIntN(64, a >> b));
    }
  }
}

function readColumnFromRow(
  expr: Extract<BoundExpr, { kind: "col" }>,
  row: readonly SqlValue[],
  ctx: EvalContext,
): SqlValue {
  const depth = expr.outerDepth ?? 0;
  if (depth === 0) {
    return row[expr.index] ?? null;
  }
  const outer = ctx.outerRows?.[depth - 1];
  if (!outer) {
    throw new SqlError(`internal error: missing outer scope depth ${depth}`);
  }
  return outer[expr.index] ?? null;
}

function evalBinaryValues(
  op: BinaryOp,
  leftExpr: BoundExpr,
  rightExpr: BoundExpr,
  lv: SqlValue,
  rv: SqlValue,
): SqlValue {
  switch (op) {
    case "+":
    case "-":
    case "*":
    case "/":
    case "%":
      return evalArithmetic(op, lv, rv);

    case "||":
      if (lv === null || rv === null) return null;
      return sqlText(castToTextValue(lv) + castToTextValue(rv));

    case "&":
    case "|":
    case "<<":
    case ">>":
      return evalBitwise(op, lv, rv);

    case "->":
    case "->>":
      return evalJsonArrow(op, lv, rv);

    case "IS":
    case "IS NOT": {
      if (lv === null && rv === null) return sqlInt(op === "IS" ? 1n : 0n);
      if (lv === null || rv === null) return sqlInt(op === "IS" ? 0n : 1n);
      const coll = resolveComparisonCollation(leftExpr, rightExpr);
      const cmp = compareWithAffinity(lv, rv, exprAffinity(leftExpr), exprAffinity(rightExpr), coll);
      return sqlInt((op === "IS" ? cmp === 0 : cmp !== 0) ? 1n : 0n);
    }

    case "=":
    case "!=":
    case "<":
    case "<=":
    case ">":
    case ">=": {
      if (lv === null || rv === null) return null;
      const coll = resolveComparisonCollation(leftExpr, rightExpr);
      const cmp = compareWithAffinity(lv, rv, exprAffinity(leftExpr), exprAffinity(rightExpr), coll);
      switch (op) {
        case "=":
          return sqlInt(cmp === 0 ? 1n : 0n);
        case "!=":
          return sqlInt(cmp !== 0 ? 1n : 0n);
        case "<":
          return sqlInt(cmp < 0 ? 1n : 0n);
        case "<=":
          return sqlInt(cmp <= 0 ? 1n : 0n);
        case ">":
          return sqlInt(cmp > 0 ? 1n : 0n);
        case ">=":
          return sqlInt(cmp >= 0 ? 1n : 0n);
      }
    }

    case "AND":
    case "OR":
      throw new SqlError(`unreachable logical op ${op}`);
  }
}

/**
 * IN (list) の照合順序解決 (SQLite `expr.c` 準拠):
 * - 通常は左辺の照合順序 (`exprCollation(lhs)`) のみを使用する。
 * - 右辺が列参照やサブクエリを含まない定数 1 要素かつ明示 COLLATE を持つ場合 (例: `'abc' IN ('ABC' COLLATE NOCASE)`)
 *   は SQLite が等値比較に折り畳むため `resolveComparisonCollation(lhs, list[0])` を使う。
 */
function resolveInListCollation(lhs: BoundExpr, list: readonly BoundExpr[]): Collation {
  if (list.length === 1) {
    const item = list[0]!;
    const itemColl = exprCollationInfo(item);
    const isConst = !someExpr(
      item,
      (e) =>
        e.kind === "col" ||
        e.kind === "scalar_subquery" ||
        e.kind === "exists_subquery" ||
        e.kind === "in_subquery",
    );
    if (isConst && itemColl?.explicit) {
      return resolveComparisonCollation(lhs, item);
    }
  }
  return exprCollation(lhs);
}

function resolveFuncEvalCollation(expr: Extract<BoundExpr, { kind: "func" }>): Collation {
  if (expr.name === "nullif" || expr.name === "min" || expr.name === "max") {
    return resolveFuncCollation(expr.args);
  }
  return "BINARY";
}

/**
 * 引数を左から順に、要る分だけ評価する関数 (SQLite では関数呼び出しではなく分岐になる)。選ばれなかった引数の誤り
 * (`coalesce(doc, json(bad))`) は起きず、副問い合わせも走らない。戻り値は次に評価する引数の番号か、決まった結果。
 * known は、ここまでに評価した最後の引数の値。
 */
type LazyStep = { readonly eval: number } | { readonly result: SqlValue };
export const LAZY_FUNCS: ReadonlySet<string> = new Set(["coalesce", "ifnull", "iif"]);

/** iif の at 番目の引数は条件か。条件は偶数番目で、最後に余った引数は ELSE の値である。 */
const isIifCond = (name: string, argCount: number, at: number): boolean => name === "iif" && at % 2 === 0 && at + 1 < argCount;

/** known は、引数 at が条件ならその真偽 (1 / 0)、値ならその値。 */
function nextLazyStep(name: string, argCount: number, at: number, known: SqlValue): LazyStep {
  if (at < 0) return { eval: 0 };
  if (name !== "iif") {
    if (known !== null || at + 1 === argCount) return { result: known };
    return { eval: at + 1 };
  }
  if (!isIifCond(name, argCount, at)) return { result: known };
  if (toSqliteBool(known) === true) return { eval: at + 1 };
  return at + 2 < argCount ? { eval: at + 2 } : { result: null };
}

/**
 * 2 項演算の項を、評価する順に返す。副問い合わせのある側を後にし、先の側で答えが決まれば走らせない (計算と比較は NULL、AND は偽、
 * OR は真)。SQLite の exprEvalRhsFirst と同じ順である。UPDATE の SET が更新する表を読むとき、副問い合わせがいつ初めて走るかで
 * 見える行が変わるので、順まで揃える (dml-subqueries.ts)。`->` と `->>` は SQLite では関数で、両辺を左から評価する。
 */
export function evaluationOrder(e: Extract<BoundExpr, { kind: "binary" }>): readonly [BoundExpr, BoundExpr] {
  return !isJsonArrow(e.op) && exprContainsSubquery(e.left) && !exprContainsSubquery(e.right) ? [e.right, e.left] : [e.left, e.right];
}
const isJsonArrow = (op: BinaryOp) => op === "->" || op === "->>";
/** 先に評価した側が NULL なら、答えも NULL に決まる演算か。 */
export const nullDecides = (op: BinaryOp): boolean => op !== "IS" && op !== "IS NOT" && !isJsonArrow(op);

/** 式が評価されるときに、必ず評価される子。残りは、ほかの子の値によって飛ばされうる。 */
export function evaluatedAlways(e: BoundExpr): readonly BoundExpr[] {
  switch (e.kind) {
    case "case":
      return [...(e.base ? [e.base] : []), e.whens[0]!.cond];
    case "between":
      return [e.expr, e.low];
    case "in_list":
      return [e.expr, ...e.list.slice(0, 1)];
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

/**
 * 式を条件として見る (WHERE・ON・CASE WHEN・iif・FILTER・CHECK・部分索引・WHEN)。NULL は nullAs とみなす。CHECK だけが真とみなす。
 *
 * SQLite の sqlite3ExprIfTrue / IfFalse と同じく、左から順に見て、決まったら残りを評価しない。値としての AND は NULL と偽を
 * 見分けるために右も評価するが、条件では NULL もその場で決まる。`k = 'json' AND json_extract(j, '$.x') = 1` は、k が NULL の行の
 * j を読まない。評価した項の誤りは必ず投げる。
 */
export function passesSync(cond: BoundExpr, row: readonly SqlValue[], ctx: EvalContext = EMPTY_EVAL_CTX, nullAs = false): boolean {
  if (cond.kind === "unary" && cond.op === "NOT") return !passesSync(cond.expr, row, ctx, !nullAs);
  if (cond.kind === "binary" && (cond.op === "AND" || cond.op === "OR")) {
    const left = passesSync(cond.left, row, ctx, nullAs);
    return left === (cond.op === "AND") ? passesSync(cond.right, row, ctx, nullAs) : left;
  }
  return toSqliteBool(evalExprSync(cond, row, ctx)) ?? nullAs;
}

/**
 * passesSync と同じ。副問い合わせを含んでよい。一番外の AND は書かれた順に見る: SQLite は WHERE を項に分けて別々に見るので、前の項で
 * 落ちた行の、後の項の誤りは出ない。項の中の AND と OR は、式の評価の順に見る。
 */
export async function passes(cond: BoundExpr, row: readonly SqlValue[], ctx: EvalContext = EMPTY_EVAL_CTX, nullAs = false): Promise<boolean> {
  if (cond.kind !== "binary" || cond.op !== "AND") return holds(cond, row, ctx, nullAs);
  return (await passes(cond.left, row, ctx, nullAs)) && passes(cond.right, row, ctx, nullAs);
}

/** 式の中の条件 (CASE WHEN・iif) を見る。 */
async function holds(cond: BoundExpr, row: readonly SqlValue[], ctx: EvalContext, nullAs = false): Promise<boolean> {
  if (!exprContainsSubquery(cond)) return passesSync(cond, row, ctx, nullAs);
  if (cond.kind === "unary" && cond.op === "NOT") return !(await holds(cond.expr, row, ctx, !nullAs));
  if (cond.kind === "binary" && (cond.op === "AND" || cond.op === "OR")) {
    const [first, second] = evaluationOrder(cond);
    const known = await holds(first, row, ctx, nullAs);
    return known === (cond.op === "AND") ? holds(second, row, ctx, nullAs) : known;
  }
  return toSqliteBool(await evalExprAsync(cond, row, ctx)) ?? nullAs;
}

// ---- 同期・非同期式評価器 (RegionDO Coprocessor / Worker 共有コア) ----

/** サブクエリを含まない式を同期評価する (RegionDO Coprocessor および高速 Worker パス共有)。 */
export function evalExprSync(
  expr: BoundExpr,
  row: readonly SqlValue[],
  ctx: EvalContext = EMPTY_EVAL_CTX,
): SqlValue {
  switch (expr.kind) {
    case "literal":
      return expr.value;

    case "param":
      return ctx.params[expr.index] ?? null;

    case "col":
      return readColumnFromRow(expr, row, ctx);

    case "collate":
    case "derived_col":
      return evalExprSync(expr.expr, row, ctx);

    case "is_null": {
      const v = evalExprSync(expr.expr, row, ctx);
      const isN = v === null;
      return sqlInt((expr.negated ? !isN : isN) ? 1n : 0n);
    }

    case "unary": {
      const v = evalExprSync(expr.expr, row, ctx);
      if (v === null) return null;
      switch (expr.op) {
        case "+":
          return v;
        case "-": {
          const num = numerifyForArithmetic(v);
          if (num.tag === "int") {
            if (num.value === INT64_MIN) return sqlReal(TWO_POW_63_FLOAT);
            return sqlInt(-num.value);
          }
          return sqlReal(-num.value);
        }
        case "~":
          return sqlInt(BigInt.asIntN(64, ~castToInt64(v)));
        case "NOT": {
          const b = toSqliteBool(v);
          return b === null ? null : sqlInt(b ? 0n : 1n);
        }
      }
    }

    case "binary": {
      if (expr.op === "AND") {
        // 値としての AND と OR は、SQLite と同じく両方を評価する (左で決まっても、右の誤りは出る)。
        const lb = toSqliteBool(evalExprSync(expr.left, row, ctx));
        const rb = toSqliteBool(evalExprSync(expr.right, row, ctx));
        if (lb === false || rb === false) return sqlInt(0n);
        if (lb === null || rb === null) return null;
        return sqlInt(1n);
      }
      if (expr.op === "OR") {
        const lb = toSqliteBool(evalExprSync(expr.left, row, ctx));
        const rb = toSqliteBool(evalExprSync(expr.right, row, ctx));
        if (lb === true || rb === true) return sqlInt(1n);
        if (lb === null || rb === null) return null;
        return sqlInt(0n);
      }
      const lv = evalExprSync(expr.left, row, ctx);
      const rv = evalExprSync(expr.right, row, ctx);
      return evalBinaryValues(expr.op, expr.left, expr.right, lv, rv);
    }

    case "like": {
      const lv = evalExprSync(expr.expr, row, ctx);
      const pv = evalExprSync(expr.pattern, row, ctx);
      const ev = expr.escape ? evalExprSync(expr.escape, row, ctx) : undefined;
      if (lv === null || pv === null || (expr.escape !== undefined && ev === null)) return null;
      let matched: boolean;
      if (expr.op === "LIKE") {
        let escChar: string | undefined;
        if (ev !== undefined && ev !== null) {
          const es = castToTextValue(ev);
          if (Array.from(es).length !== 1) {
            throw new SqlError("ESCAPE expression must be a single character");
          }
          escChar = es;
        }
        matched = matchSqliteLike(castToTextValue(lv), castToTextValue(pv), escChar);
      } else {
        matched = matchSqliteGlob(castToTextValue(lv), castToTextValue(pv));
      }
      return sqlInt((expr.negated ? !matched : matched) ? 1n : 0n);
    }

    case "between": {
      const v = evalExprSync(expr.expr, row, ctx);
      const lo = evalExprSync(expr.low, row, ctx);
      const hi = evalExprSync(expr.high, row, ctx);
      const ge = evalBinaryValues(">=", expr.expr, expr.low, v, lo);
      const le = evalBinaryValues("<=", expr.expr, expr.high, v, hi);
      const bGe = toSqliteBool(ge);
      const bLe = toSqliteBool(le);
      let inRange: boolean | null;
      if (bGe === false || bLe === false) inRange = false;
      else if (bGe === null || bLe === null) inRange = null;
      else inRange = true;
      if (inRange === null) return null;
      return sqlInt((expr.negated ? !inRange : inRange) ? 1n : 0n);
    }

    case "in_list": {
      if (expr.list.length === 0) {
        return sqlInt(expr.negated ? 1n : 0n);
      }
      const lv = evalExprSync(expr.expr, row, ctx);
      const lhsAff = exprAffinity(expr.expr);
      const coll = resolveInListCollation(expr.expr, expr.list);
      let sawNull = false;
      for (const item of expr.list) {
        // 左辺が NULL でどれとも等しくないと分かっていても、SQLite は要素を評価する (誤りになる値は誤りになる)。
        const rv = evalExprSync(item, row, ctx);
        if (lv === null || rv === null) {
          sawNull = true;
          continue;
        }
        const coerced = applyInListAffinity(rv, lhsAff);
        if (compareValues(lv, coerced, coll) === 0) {
          return sqlInt(expr.negated ? 0n : 1n);
        }
      }
      if (sawNull) return null;
      return sqlInt(expr.negated ? 1n : 0n);
    }

    case "case": {
      if (expr.base !== undefined) {
        const baseVal = evalExprSync(expr.base, row, ctx);
        const baseAff = exprAffinity(expr.base);
        for (const w of expr.whens) {
          // base が NULL でどれとも等しくないと分かっていても、SQLite は WHEN の値を評価する (誤りになる値は誤りになる)。
          const wv = evalExprSync(w.cond, row, ctx);
          if (baseVal === null || wv === null) continue;
          const coll = resolveComparisonCollation(expr.base, w.cond);
          if (compareWithAffinity(baseVal, wv, baseAff, exprAffinity(w.cond), coll) === 0) {
            return evalExprSync(w.result, row, ctx);
          }
        }
      } else {
        for (const w of expr.whens) {
          if (passesSync(w.cond, row, ctx)) return evalExprSync(w.result, row, ctx);
        }
      }
      return expr.elseExpr ? evalExprSync(expr.elseExpr, row, ctx) : null;
    }

    case "cast": {
      const v = evalExprSync(expr.expr, row, ctx);
      return castSqlValue(v, expr.targetAffinity);
    }

    case "func": {
      if (expr.name === NARROW_FUNC) {
        try {
          return sqlInt(passesSync(expr.args[0]!, row, ctx) ? 1n : 0n);
        } catch (e) {
          if (!isEvalError(e)) throw e;
          return sqlInt(1n);
        }
      }
      if (LAZY_FUNCS.has(expr.name)) {
        let step = nextLazyStep(expr.name, expr.args.length, -1, null);
        while ("eval" in step) {
          const arg = expr.args[step.eval]!;
          const v = isIifCond(expr.name, expr.args.length, step.eval) ? sqlInt(passesSync(arg, row, ctx) ? 1n : 0n) : evalExprSync(arg, row, ctx);
          step = nextLazyStep(expr.name, expr.args.length, step.eval, v);
        }
        return step.result;
      }
      const argVals: SqlValue[] = new Array(expr.args.length);
      for (let i = 0; i < expr.args.length; i++) {
        argVals[i] = evalExprSync(expr.args[i]!, row, ctx);
      }
      return evalScalarFunc(expr.name, argVals, ctx, resolveFuncEvalCollation(expr));
    }

    case "scalar_subquery":
    case "exists_subquery":
    case "in_subquery":
      throw new UnsupportedError("subquery cannot be evaluated synchronously in coprocessor");
  }
}

/**
 * サブクエリ (スカラー / IN / EXISTS、相関・非相関とも) を含み得る式を非同期評価する。
 * サブクエリを含まない式は即座に同期版へ委譲する。
 */
export async function evalExprAsync(
  expr: BoundExpr,
  row: readonly SqlValue[],
  ctx: EvalContext = EMPTY_EVAL_CTX,
): Promise<SqlValue> {
  if (!exprContainsSubquery(expr)) {
    return evalExprSync(expr, row, ctx);
  }
  const nextOuter = ctx.outerRows ? [row, ...ctx.outerRows] : [row];

  switch (expr.kind) {
    case "collate":
    case "derived_col":
      return evalExprAsync(expr.expr, row, ctx);

    case "is_null": {
      const v = await evalExprAsync(expr.expr, row, ctx);
      const isN = v === null;
      return sqlInt((expr.negated ? !isN : isN) ? 1n : 0n);
    }

    case "unary": {
      const v = await evalExprAsync(expr.expr, row, ctx);
      if (v === null) return null;
      switch (expr.op) {
        case "+":
          return v;
        case "-": {
          const num = numerifyForArithmetic(v);
          if (num.tag === "int") {
            if (num.value === INT64_MIN) return sqlReal(TWO_POW_63_FLOAT);
            return sqlInt(-num.value);
          }
          return sqlReal(-num.value);
        }
        case "~":
          return sqlInt(BigInt.asIntN(64, ~castToInt64(v)));
        case "NOT": {
          const b = toSqliteBool(v);
          return b === null ? null : sqlInt(b ? 0n : 1n);
        }
      }
    }

    case "binary": {
      const [first, second] = evaluationOrder(expr);
      const fv = await evalExprAsync(first, row, ctx);
      if (expr.op === "AND" || expr.op === "OR") {
        const decides = expr.op === "OR";
        const fb = toSqliteBool(fv);
        if (fb === decides) return sqlInt(decides ? 1n : 0n);
        const sb = toSqliteBool(await evalExprAsync(second, row, ctx));
        if (sb === decides) return sqlInt(decides ? 1n : 0n);
        return fb === null || sb === null ? null : sqlInt(decides ? 0n : 1n);
      }
      if (fv === null && nullDecides(expr.op)) return null;
      const sv = await evalExprAsync(second, row, ctx);
      return first === expr.left ? evalBinaryValues(expr.op, expr.left, expr.right, fv, sv) : evalBinaryValues(expr.op, expr.left, expr.right, sv, fv);
    }

    case "like": {
      const lv = await evalExprAsync(expr.expr, row, ctx);
      const pv = await evalExprAsync(expr.pattern, row, ctx);
      const ev = expr.escape ? await evalExprAsync(expr.escape, row, ctx) : undefined;
      if (lv === null || pv === null || (expr.escape !== undefined && ev === null)) return null;
      let matched: boolean;
      if (expr.op === "LIKE") {
        let escChar: string | undefined;
        if (ev !== undefined && ev !== null) {
          const es = castToTextValue(ev);
          if (Array.from(es).length !== 1) {
            throw new SqlError("ESCAPE expression must be a single character");
          }
          escChar = es;
        }
        matched = matchSqliteLike(castToTextValue(lv), castToTextValue(pv), escChar);
      } else {
        matched = matchSqliteGlob(castToTextValue(lv), castToTextValue(pv));
      }
      return sqlInt((expr.negated ? !matched : matched) ? 1n : 0n);
    }

    case "between": {
      const v = await evalExprAsync(expr.expr, row, ctx);
      const lo = await evalExprAsync(expr.low, row, ctx);
      const hi = await evalExprAsync(expr.high, row, ctx);
      const ge = evalBinaryValues(">=", expr.expr, expr.low, v, lo);
      const le = evalBinaryValues("<=", expr.expr, expr.high, v, hi);
      const bGe = toSqliteBool(ge);
      const bLe = toSqliteBool(le);
      let inRange: boolean | null;
      if (bGe === false || bLe === false) inRange = false;
      else if (bGe === null || bLe === null) inRange = null;
      else inRange = true;
      if (inRange === null) return null;
      return sqlInt((expr.negated ? !inRange : inRange) ? 1n : 0n);
    }

    case "in_list": {
      if (expr.list.length === 0) return sqlInt(expr.negated ? 1n : 0n);
      const lv = await evalExprAsync(expr.expr, row, ctx);
      const lhsAff = exprAffinity(expr.expr);
      const coll = resolveInListCollation(expr.expr, expr.list);
      let sawNull = false;
      for (const item of expr.list) {
        // 左辺が NULL でどれとも等しくないと分かっていても、SQLite は要素を評価する (誤りになる値は誤りになる)。
        const rv = await evalExprAsync(item, row, ctx);
        if (lv === null || rv === null) {
          sawNull = true;
          continue;
        }
        const coerced = applyInListAffinity(rv, lhsAff);
        if (compareValues(lv, coerced, coll) === 0) {
          return sqlInt(expr.negated ? 0n : 1n);
        }
      }
      if (sawNull) return null;
      return sqlInt(expr.negated ? 1n : 0n);
    }

    case "case": {
      if (expr.base !== undefined) {
        const baseVal = await evalExprAsync(expr.base, row, ctx);
        const baseAff = exprAffinity(expr.base);
        for (const w of expr.whens) {
          // base が NULL でどれとも等しくないと分かっていても、SQLite は WHEN の値を評価する (誤りになる値は誤りになる)。
          const wv = await evalExprAsync(w.cond, row, ctx);
          if (baseVal === null || wv === null) continue;
          const coll = resolveComparisonCollation(expr.base, w.cond);
          if (compareWithAffinity(baseVal, wv, baseAff, exprAffinity(w.cond), coll) === 0) {
            return evalExprAsync(w.result, row, ctx);
          }
        }
      } else {
        for (const w of expr.whens) {
          if (await holds(w.cond, row, ctx)) return evalExprAsync(w.result, row, ctx);
        }
      }
      return expr.elseExpr ? evalExprAsync(expr.elseExpr, row, ctx) : null;
    }

    case "cast": {
      const v = await evalExprAsync(expr.expr, row, ctx);
      return castSqlValue(v, expr.targetAffinity);
    }

    case "func": {
      if (LAZY_FUNCS.has(expr.name)) {
        let step = nextLazyStep(expr.name, expr.args.length, -1, null);
        while ("eval" in step) {
          const arg = expr.args[step.eval]!;
          const v = isIifCond(expr.name, expr.args.length, step.eval)
            ? sqlInt((await holds(arg, row, ctx)) ? 1n : 0n)
            : await evalExprAsync(arg, row, ctx);
          step = nextLazyStep(expr.name, expr.args.length, step.eval, v);
        }
        return step.result;
      }
      const argVals: SqlValue[] = new Array(expr.args.length);
      for (let i = 0; i < expr.args.length; i++) {
        argVals[i] = await evalExprAsync(expr.args[i]!, row, ctx);
      }
      return evalScalarFunc(expr.name, argVals, ctx, resolveFuncEvalCollation(expr));
    }

    case "scalar_subquery": {
      if (!ctx.subqueryRunner) throw new SqlError("missing subqueryRunner in EvalContext");
      const rows = await ctx.subqueryRunner.runSubquery(
        expr.query,
        expr.physical,
        nextOuter,
        1,
        expr.correlated,
        expr.rebind,
      );
      if (rows.length === 0) return null;
      return rows[0]![expr.column ?? 0] ?? null;
    }

    case "exists_subquery": {
      if (!ctx.subqueryRunner) throw new SqlError("missing subqueryRunner in EvalContext");
      const rows = await ctx.subqueryRunner.runSubquery(
        expr.query,
        expr.physical,
        nextOuter,
        1,
        expr.correlated,
        expr.rebind,
      );
      const exists = rows.length > 0;
      return sqlInt((expr.negated ? !exists : exists) ? 1n : 0n);
    }

    case "in_subquery": {
      if (!ctx.subqueryRunner) throw new SqlError("missing subqueryRunner in EvalContext");
      const rows = await ctx.subqueryRunner.runSubquery(
        expr.query,
        expr.physical,
        nextOuter,
        undefined,
        expr.correlated,
        expr.rebind,
      );
      // 行値なら 2 列以上。列ごとの比較の AND を取り、どれか 1 つでも「違う」なら、NULL があってもその行は当たらない。
      const columns = [expr, ...(expr.rest ?? [])];
      const left: SqlValue[] = [];
      for (const c of columns) left.push(await evalExprAsync(c.expr, row, ctx));
      // 右の行が無ければ、左が NULL でも偽 (NOT IN なら真)。左は、答えに要らなくても評価する: SQLite は左の誤りを出し、左の副問い合わせも走らせる。
      if (rows.length === 0) return sqlInt(expr.negated ? 1n : 0n);
      if (columns.length === 1 && left[0] === null) return null;
      const lhsAffinities = columns.map((c) => exprAffinity(c.expr));
      const collations = columns.map((c) => resolveCollationPair(exprCollationInfo(c.expr), c.rhsCollation));
      let sawNull = false;
      nextRow: for (const r of rows) {
        let rowNull = false;
        for (let i = 0; i < columns.length; i++) {
          const lv = left[i]!;
          const rv = r[i] ?? null;
          if (lv === null || rv === null) rowNull = true;
          else if (compareWithAffinity(lv, rv, lhsAffinities[i]!, columns[i]!.rhsAffinity, collations[i]!) !== 0) {
            continue nextRow;
          }
        }
        if (!rowNull) return sqlInt(expr.negated ? 0n : 1n);
        sawNull = true;
      }
      if (sawNull) return null;
      return sqlInt(expr.negated ? 1n : 0n);
    }

    default:
      return evalExprSync(expr, row, ctx);
  }
}

/** LIMIT と OFFSET の値。負の LIMIT は上限なし (-1)、負の OFFSET は 0。LIMIT 0 なら OFFSET は評価しない (SQLite と同じ)。 */
export async function evalLimit(
  limitExpr: BoundExpr | undefined,
  offsetExpr: BoundExpr | undefined,
  ctx: EvalContext,
): Promise<{ limit: number; offset: number }> {
  const limit = limitExpr ? Math.max(-1, Number(requireInt64(await evalExprAsync(limitExpr, [], ctx)))) : -1;
  const offset = offsetExpr && limit !== 0 ? Math.max(0, Number(requireInt64(await evalExprAsync(offsetExpr, [], ctx)))) : 0;
  return { limit, offset };
}
