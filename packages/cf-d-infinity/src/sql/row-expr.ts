// 表の 1 行に束縛した式 (`RowExprSpec`)。CHECK のように、行を書くときにその行の値だけから評価するもの。
//
// どこに書かれた式でも、束縛の規則・カタログへの保存の形・評価の規則をここに 1 か所だけ置く (規則 1)。
// - 束縛: 列参照は表の物理 `slotIndex`。副問い合わせ・引数・集約・窓関数は、SQLite と同じ文言で定義の時に断る。
//   引数の数の誤りも、行を書く時まで遅らせずに定義の時に断る。
// - 評価: 時刻や現地時刻を読む日時関数は誤りになる (SQLite の sqlite3NotPureFunc)。同じ行からはいつどこで評価しても
//   同じ値になる。

import type { CatalogSnapshot, CheckConstraintSpec, RowExprSpec, TableSchema } from "../contracts/phase1";
import { SqlError } from "../errors";
import type { SqlValue } from "../value";
import { BindState, astContainsSubquery, bindExpr, makePhysicalTableScope, type BindScope } from "./binder-scope";
import { TIME_FUNCS } from "./datetime";
import { evalExprSync, toSqliteBool } from "./expr";
import { forEachExpr, someExpr, type BoundExpr, type EvalContext } from "./expr-ir";
import { dequoteLeading } from "./lexer";
import type { Node } from "./parser";

/** 行の式を書ける場所。値は SQLite の誤りの文言に出る名前。 */
const USES = {
  check: { prohibited: "CHECK constraints", pureIn: "a CHECK constraint" },
} as const;
export type RowExprUse = keyof typeof USES;

const EMPTY_CATALOG: CatalogSnapshot = { schemaEpoch: 0, tablesById: new Map(), tablesByFoldedName: new Map() };

/** 列の名前を解決するのに要る表の形。まだ作っていない表 (CREATE TABLE) の式も束縛できるように、全体は求めない。 */
export type RowExprTable = Pick<TableSchema, "name" | "rowidMode"> & {
  readonly columns: readonly Pick<TableSchema["columns"][number], "name" | "slotIndex" | "affinity" | "collation">[];
  readonly pkColumns: readonly Pick<TableSchema["pkColumns"][number], "slotIndex">[];
};

/** 式 `node` を表 `table` の行に束縛する。`text` は書いたままの文面。 */
export function bindRowExpr(node: Node, text: string, table: RowExprTable, use: RowExprUse): RowExprSpec {
  const { prohibited } = USES[use];
  const noSubquery = (): never => {
    throw new SqlError(`subqueries prohibited in ${prohibited}`);
  };
  if (astContainsSubquery(node)) noSubquery();
  const scope: BindScope = { ...makePhysicalTableScope(table as TableSchema, table.name), outerScopes: [] };
  // `a IN 表名` も副問い合わせである。
  const state = new BindState(EMPTY_CATALOG, { bindQueryNode: noSubquery, bindTableRefToScan: noSubquery });
  const expr = bindExpr(node, scope, state, { allowAgg: false });
  forEachExpr(expr, (e) => {
    if (e.kind === "param") throw new SqlError(`parameters prohibited in ${prohibited}`);
    if (e.kind === "func") assertArity(e);
  });
  return { expr, text };
}

/** 引数の数が合わない関数を断る。数の検査は関数の評価が持つので、NULL の引数で 1 度評価して、その誤りだけを拾う。 */
function assertArity(e: Extract<BoundExpr, { kind: "func" }>): void {
  try {
    evalExprSync({ ...e, args: e.args.map(() => ({ kind: "literal", value: null })) }, [], { params: [], nowMs: 0 });
  } catch (err) {
    if (err instanceof SqlError && err.message.startsWith("wrong number of arguments")) throw err;
  }
}

/** 行の式を評価する文脈。`nowMs` は CHECK の中の CURRENT_* だけが読む。 */
export function rowExprContext(use: RowExprUse, nowMs?: number): EvalContext {
  return { params: [], pureIn: USES[use].pureIn, ...(nowMs !== undefined ? { nowMs } : {}) };
}

/** 行の式の値。`slots` は表の全物理スロットの値。 */
export function evalRowExpr(spec: RowExprSpec, slots: readonly SqlValue[], ctx: EvalContext): SqlValue {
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
 * 時刻に依る CHECK も行ごとに確かめる。
 */
export function checkHoldsForDefaults(
  check: CheckConstraintSpec,
  known: ReadonlyMap<number, SqlValue>,
): boolean | "depends_on_row" {
  const slots: SqlValue[] = [];
  for (const [slot, value] of known) slots[slot] = value;
  const depends = someExpr(
    check.expr,
    (e) => (e.kind === "col" && !known.has(e.index)) || (e.kind === "func" && TIME_FUNCS.has(e.name)),
  );
  return depends ? "depends_on_row" : checkPasses(check, slots, rowExprContext("check"));
}
