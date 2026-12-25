// 表の 1 行に束縛した式 (`RowExprSpec`) の束縛。CHECK・式索引・部分索引の述語・生成列が同じ規則を使う。評価は row-expr.ts。
//
// 列参照は表の物理 `slotIndex` にする。副問い合わせ・引数・集約・窓関数は、SQLite と同じ文言で定義の時に断る。
// 引数の数の誤りも、行を書く時まで遅らせずに定義の時に断る。

import type { CatalogSnapshot, RowExprSpec, TableSchema } from "../contracts/phase1";
import { SqlError } from "../errors";
import { asciiFold } from "../value";
import { BindState, astContainsSubquery, bindExpr, makePhysicalTableScope, type BindScope, type NameRecorder } from "./binder-scope";
import { CONNECTION_FUNCS, VOLATILE_FUNCS } from "./connection-funcs";
import { evalExprSync } from "./expr";
import { forEachExpr, type BoundExpr } from "./expr-ir";
import type { Node } from "./parser";
import { ROW_EXPR_USES, type RowExprUse } from "./row-expr";

const EMPTY_CATALOG: CatalogSnapshot = { schemaEpoch: 0, tablesById: new Map(), tablesByFoldedName: new Map() };

/** 呼ぶたびに値が変わり得るか、行の値だけでは決まらない関数 (SQLite の SQLITE_FUNC_CONSTANT でないもの)。 */
const NON_DETERMINISTIC: ReadonlySet<string> = new Set([
  ...VOLATILE_FUNCS, ...CONNECTION_FUNCS, "sqlite_version", "sqlite_source_id",
  "current_date", "current_time", "current_timestamp",
]);

/** 列の名前を解決するのに要る表の形。まだ作っていない表 (CREATE TABLE) の式も束縛できるように、全体は求めない。 */
export type RowExprTable = Pick<TableSchema, "name" | "rowidMode"> & {
  readonly columns: readonly Pick<TableSchema["columns"][number], "name" | "slotIndex" | "affinity" | "collation">[];
  readonly pkColumns: readonly Pick<TableSchema["pkColumns"][number], "slotIndex">[];
};

/**
 * 式 `node` を表 `table` の行に束縛する。`text` は書いたままの文面。`names` を渡せば、式の中の列の名前を控える (ALTER TABLE の
 * 改名が使う。そのときの `table` は、列の番号も揃った既にある表であること)。
 */
export function bindRowExpr(node: Node, text: string, table: RowExprTable, use: RowExprUse, names?: NameRecorder): RowExprSpec {
  const { prohibited, deterministic, bareColumns } = ROW_EXPR_USES[use];
  const noSubquery = (): never => {
    throw new SqlError(`subqueries prohibited in ${prohibited}`);
  };
  if (astContainsSubquery(node)) noSubquery();
  forEachNode(node, (n) => {
    if (bareColumns && n.type === "member_expr") throw new SqlError(`the "." operator prohibited in ${prohibited}`);
    if (deterministic && n.type === "func_call" && NON_DETERMINISTIC.has(asciiFold(String(n.name?.name ?? ""))))
      throw new SqlError(`non-deterministic functions prohibited in ${prohibited}`);
  });
  const physical = makePhysicalTableScope(table as TableSchema, table.name);
  const scope: BindScope = { columns: physical.columns, rowidSources: bareColumns ? [] : physical.rowidSources, outerScopes: [] };
  // `a IN 表名` も副問い合わせである。
  const state = new BindState(EMPTY_CATALOG, { bindQueryNode: noSubquery, bindTableRefToScan: noSubquery }, undefined, undefined, undefined, names);
  const expr = bindExpr(node, scope, state, { allowAgg: false });
  forEachExpr(expr, (e) => {
    if (e.kind === "param") throw new SqlError(`parameters prohibited in ${prohibited}`);
    if (e.kind !== "func") return;
    if (deterministic && NON_DETERMINISTIC.has(e.name)) throw new SqlError(`non-deterministic functions prohibited in ${prohibited}`);
    assertArity(e);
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

function forEachNode(node: Node, visit: (n: Node) => void): void {
  if (typeof node.type === "string") visit(node);
  for (const [key, child] of Object.entries(node)) {
    if (key === "range" || child === null || typeof child !== "object") continue;
    if (Array.isArray(child)) child.forEach((c) => c && typeof c === "object" && forEachNode(c, visit));
    else forEachNode(child as Node, visit);
  }
}
