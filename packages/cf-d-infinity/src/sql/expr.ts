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
const LAZY_FUNCS: ReadonlySet<string> = new Set(["coalesce", "ifnull", "iif"]);

function nextLazyStep(name: string, argCount: number, at: number, known: SqlValue): LazyStep {
  if (at < 0) return { eval: 0 };
  if (name !== "iif") {
    if (known !== null || at + 1 === argCount) return { result: known };
    return { eval: at + 1 };
  }
  // 条件は偶数番目。値と、最後に余った ELSE は、評価したらそれが結果である。
  if (at % 2 === 1 || at + 1 === argCount) return { result: known };
  if (toSqliteBool(known) === true) return { eval: at + 1 };
  return at + 2 < argCount ? { eval: at + 2 } : { result: null };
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
        const lb = toSqliteBool(evalExprSync(expr.left, row, ctx));
        if (lb === false) return sqlInt(0n);
        const rb = toSqliteBool(evalExprSync(expr.right, row, ctx));
        if (rb === false) return sqlInt(0n);
        if (lb === null || rb === null) return null;
        return sqlInt(1n);
      }
      if (expr.op === "OR") {
        const lb = toSqliteBool(evalExprSync(expr.left, row, ctx));
        if (lb === true) return sqlInt(1n);
        const rb = toSqliteBool(evalExprSync(expr.right, row, ctx));
        if (rb === true) return sqlInt(1n);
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
      if (lv === null) return null;
      const lhsAff = exprAffinity(expr.expr);
      const coll = resolveInListCollation(expr.expr, expr.list);
      let sawNull = false;
      for (const item of expr.list) {
        const rv = evalExprSync(item, row, ctx);
        if (rv === null) {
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
        if (baseVal !== null) {
          const baseAff = exprAffinity(expr.base);
          for (const w of expr.whens) {
            const wv = evalExprSync(w.cond, row, ctx);
            if (wv === null) continue;
            const coll = resolveComparisonCollation(expr.base, w.cond);
            if (compareWithAffinity(baseVal, wv, baseAff, exprAffinity(w.cond), coll) === 0) {
              return evalExprSync(w.result, row, ctx);
            }
          }
        }
      } else {
        for (const w of expr.whens) {
          const cv = toSqliteBool(evalExprSync(w.cond, row, ctx));
          if (cv === true) {
            return evalExprSync(w.result, row, ctx);
          }
        }
      }
      return expr.elseExpr ? evalExprSync(expr.elseExpr, row, ctx) : null;
    }

    case "cast": {
      const v = evalExprSync(expr.expr, row, ctx);
      return castSqlValue(v, expr.targetAffinity);
    }

    case "func": {
      if (LAZY_FUNCS.has(expr.name)) {
        let step = nextLazyStep(expr.name, expr.args.length, -1, null);
        while ("eval" in step) {
          const v = evalExprSync(expr.args[step.eval]!, row, ctx);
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
      if (expr.op === "AND") {
        const lb = toSqliteBool(await evalExprAsync(expr.left, row, ctx));
        if (lb === false) return sqlInt(0n);
        const rb = toSqliteBool(await evalExprAsync(expr.right, row, ctx));
        if (rb === false) return sqlInt(0n);
        if (lb === null || rb === null) return null;
        return sqlInt(1n);
      }
      if (expr.op === "OR") {
        const lb = toSqliteBool(await evalExprAsync(expr.left, row, ctx));
        if (lb === true) return sqlInt(1n);
        const rb = toSqliteBool(await evalExprAsync(expr.right, row, ctx));
        if (rb === true) return sqlInt(1n);
        if (lb === null || rb === null) return null;
        return sqlInt(0n);
      }
      const lv = await evalExprAsync(expr.left, row, ctx);
      const rv = await evalExprAsync(expr.right, row, ctx);
      return evalBinaryValues(expr.op, expr.left, expr.right, lv, rv);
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
      if (lv === null) return null;
      const lhsAff = exprAffinity(expr.expr);
      const coll = resolveInListCollation(expr.expr, expr.list);
      let sawNull = false;
      for (const item of expr.list) {
        const rv = await evalExprAsync(item, row, ctx);
        if (rv === null) {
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
        if (baseVal !== null) {
          const baseAff = exprAffinity(expr.base);
          for (const w of expr.whens) {
            const wv = await evalExprAsync(w.cond, row, ctx);
            if (wv === null) continue;
            const coll = resolveComparisonCollation(expr.base, w.cond);
            if (compareWithAffinity(baseVal, wv, baseAff, exprAffinity(w.cond), coll) === 0) {
              return evalExprAsync(w.result, row, ctx);
            }
          }
        }
      } else {
        for (const w of expr.whens) {
          const cv = toSqliteBool(await evalExprAsync(w.cond, row, ctx));
          if (cv === true) {
            return evalExprAsync(w.result, row, ctx);
          }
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
          const v = await evalExprAsync(expr.args[step.eval]!, row, ctx);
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
      );
      if (rows.length === 0) return sqlInt(expr.negated ? 1n : 0n);
      // 行値なら 2 列以上。列ごとの比較の AND を取り、どれか 1 つでも「違う」なら、NULL があってもその行は当たらない。
      const columns = [expr, ...(expr.rest ?? [])];
      const left: SqlValue[] = [];
      for (const c of columns) left.push(await evalExprAsync(c.expr, row, ctx));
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
