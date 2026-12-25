// 表の 1 行に束縛した式 (`RowExprSpec`) の評価。CHECK・式索引・部分索引・生成列のように、行を書くときにその行の値だけから決まるもの。
//
// どこに書かれた式でも、カタログへの保存の形と評価の規則をここに 1 か所だけ置く (規則 1)。束縛は binder-row-expr.ts。
// 時刻や現地時刻を読む日時関数は誤りになる (SQLite の sqlite3NotPureFunc)。同じ行からは、いつどこで評価しても同じ値になる。

import type { CheckConstraintSpec, RowExprSpec } from "../contracts/phase1";
import type { SqlValue } from "../value";
import { isLateFunc } from "./connection-funcs";
import { evalExprSync, toSqliteBool } from "./expr";
import { someExpr, type ConnectionView, type EvalContext } from "./expr-ir";
import { dequoteLeading } from "./lexer";

/** 行の式を書ける場所。prohibited と pureIn は SQLite の誤りの文言に出る名前。 */
export const ROW_EXPR_USES = {
  check: { prohibited: "CHECK constraints", pureIn: "a CHECK constraint", deterministic: false, bareColumns: false },
  /** bareColumns: 列は表の名前を付けずに書き、暗黙の rowid は見えない。 */
  index_expr: { prohibited: "index expressions", pureIn: "an index", deterministic: true, bareColumns: true },
  generated: { prohibited: "generated columns", pureIn: "a generated column", deterministic: true, bareColumns: true },
  partial_index: { prohibited: "partial index WHERE clauses", pureIn: "an index", deterministic: true, bareColumns: false },
} as const;
export type RowExprUse = keyof typeof ROW_EXPR_USES;

/** 行の式を評価する文脈。`nowMs` と `connection` は CHECK だけが読む (SQLite は CHECK に CURRENT_* も random() も許す)。 */
export function rowExprContext(use: RowExprUse, nowMs?: number, connection?: ConnectionView): EvalContext {
  return { params: [], pureIn: ROW_EXPR_USES[use].pureIn, ...(nowMs !== undefined ? { nowMs } : {}), ...(connection ? { connection } : {}) };
}

/** 行の式の値。`slots` は表の全物理スロットの値。 */
export function evalRowExpr(spec: Pick<RowExprSpec, "expr">, slots: readonly SqlValue[], ctx: EvalContext): SqlValue {
  return evalExprSync(spec.expr, slots, ctx);
}

/**
 * CHECK の誤りの文言に出る名前。名前がなければ文面で、文面が引用符で始まるときは、SQLite と同じく最初の引用の中身だけになる
 * (`CHECK ("a" > 0)` は `a`)。
 */
export function checkLabel(check: CheckConstraintSpec): string {
  return check.name ?? dequoteLeading(check.text);
}

/** CHECK を満たすか。NULL は満たす。 */
export function checkPasses(check: CheckConstraintSpec, slots: readonly SqlValue[], ctx: EvalContext): boolean {
  return toSqliteBool(evalRowExpr(check, slots, ctx)) !== false;
}

/**
 * `known` にある列の値だけで CHECK が決まるなら、満たすかどうかを返す。他の列にも依るなら "depends_on_row"。
 * 時刻や乱数に依る CHECK も行ごとに確かめる。
 */
export function checkHoldsForDefaults(
  check: CheckConstraintSpec,
  known: ReadonlyMap<number, SqlValue>,
): boolean | "depends_on_row" {
  const slots: SqlValue[] = [];
  for (const [slot, value] of known) slots[slot] = value;
  const depends = someExpr(
    check.expr,
    (e) => (e.kind === "col" && !known.has(e.index)) || (e.kind === "func" && isLateFunc(e.name)),
  );
  return depends ? "depends_on_row" : checkPasses(check, slots, rowExprContext("check"));
}
