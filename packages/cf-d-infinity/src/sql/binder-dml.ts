// DML バインダ (`INSERT` / `UPSERT (ON CONFLICT DO UPDATE)` / `UPDATE` / `DELETE` / `RETURNING`)。
//
// 設計原則 (規則 1):
// - `ON CONFLICT DO UPDATE` の `excluded.*` は `ScopeColumn.qualifiedOnly = true` として
//   単一スコープに格納し、通常と完全に同一の `bindExpr` を呼び出す。
//   これにより `IS DISTINCT FROM`, `BETWEEN`, `IN`, `LIKE`, 相関サブクエリ等の全構文で
//   `excluded.*` が漏れなく正しく解決される。

import type { ColumnSchema, IndexColumnSpec, IndexSchema, TableSchema } from "../contracts/phase1";
import { SqlError, UnsupportedError } from "../errors";
import { asciiFold, type Collation } from "../value";
import {
  bindFromItem,
  bindLimitClause,
  bindQueryNode,
  bindSimpleOrderByClause,
  bindSingleSelect,
  requireIndex,
} from "./binder-query";
import { itemsOf, shiftItem } from "./binder-join";
import {
  BindState,
  astContainsAggregate,
  astContainsSubquery,
  bindExpr,
  ordinal,
  resultColumnName,
  makePhysicalTableScope,
  parseConflictAction,
  unwrapSchemaObject,
  stripCollate,
  type BindScope,
} from "./binder-scope";
import { bindRowOperand, rowValueItems } from "./binder-row-values";
import { astContainsWindow } from "./binder-window";
import { exprEquals, type BoundExpr } from "./expr-ir";
import { bindFtsContent, constantsAt, ftsRenewalInTrigger, ftsRenewalOf, isExternalContent } from "./fts-content";
import { indexVisibleToQueries } from "./index-states";
import { bindWithClause } from "./binder-cte";
import { dropJsonSubtype } from "./json-subtype";
import type { Node } from "./parser";
import {
  outputColumnOf,
  type BoundAssignment,
  type BoundDeleteStmt,
  type BoundInsertStmt,
  type BoundReturningSpec,
  type BoundUpdateStmt,
  type BoundUpsertClause,
  type BoundUpsertTarget,
  type ConflictAction,
  type LogicalPlan,
  type OutputColumn,
  colRefOfOutput,
} from "./plan";
import { writableTable } from "./schema-relations";
import { nameNode } from "./schema-text";
import { rowTriggers } from "./triggers";

/** 書き先の表。 */
function bindTarget(node: Node, state: BindState): TableSchema {
  const table = writableTable(unwrapSchemaObject(node).name, state.catalog, state.trigger !== undefined);
  state.names?.table(nameNode(node), table.tableId);
  return table;
}

/** 列の名前だけを書く所 (INSERT の列の並び、SET、ON CONFLICT) の名前を控える。 */
function noteColumn(id: Node, table: TableSchema, column: ColumnSchema, state: BindState): void {
  state.names?.column(id, { tableId: table.tableId, columnId: column.columnId, named: false });
}

/**
 * INSERT の列の並びと SET の列。名前を集めるだけの束縛 (ALTER TABLE) では、ない列も通す。SQLite の ALTER TABLE は TRIGGER の
 * 書き先の列を確かめず、`DROP COLUMN` の後にその TRIGGER を動かした文が失敗する。
 */
function assignedColumn(id: Node, table: TableSchema, state: BindState, missing: string, generated: string): ColumnSchema {
  const column = resolveWritableColumn(table, id.name as string);
  if (!column) {
    if (state.names) return { ...table.columns[0]!, columnId: -1, name: id.name as string, generated: undefined };
    throw new SqlError(missing);
  }
  if (column.generated) throw new SqlError(`${generated} generated column "${column.name}"`);
  noteColumn(id, table, column, state);
  return column;
}

/** RETURNING の列は、文が付けた別名ではなく実際の表名で修飾する (SQLite と同じ)。 */
function bindReturningClause(returningNode: Node, table: TableSchema, state: BindState): BoundReturningSpec {
  const alias = table.name;
  const { columns, rowidSources } = makePhysicalTableScope(table, alias);
  const scope: BindScope = { columns, rowidSources, outerScopes: [] };
  const exprs: BoundExpr[] = [];
  const schema: OutputColumn[] = [];
  state.paramCounter.inReturning = true;

  for (const rc of returningNode.columns.items as Node[]) {
    if (rc.type === "all_columns") {
      for (const c of columns) {
        exprs.push({
          kind: "col",
          index: c.index,
          affinity: c.affinity,
          collation: c.collation,
          name: c.origColName,
        });
        schema.push({
          name: c.origColName,
          tableName: alias,
          affinity: c.affinity,
          collation: c.collation,
          hasCollation: true,
        });
      }
    } else if (rc.type === "member_expr" && rc.property.type === "all_columns") {
      throw new SqlError('RETURNING may not use "TABLE.*" wildcards');
    } else {
      const exprNode = rc.type === "alias" ? rc.expr : rc;
      if (astContainsAggregate(exprNode)) {
        throw new SqlError("misuse of aggregate in RETURNING clause");
      }
      const bound = bindExpr(exprNode, scope, state, { allowAgg: false });
      const outName = rc.type === "alias" ? (rc.alias.name as string) : resultColumnName(rc, bound, scope);
      exprs.push(bound);
      schema.push(outputColumnOf(outName, bound));
    }
  }
  return { exprs, schema };
}

/** `UPDATE` と `DO UPDATE` の SET 節。`SET (a, b) = 行値` は列ごとの代入に直す。 */
function bindSetAssignments(setClause: Node, table: TableSchema, scope: BindScope, state: BindState): BoundAssignment[] {
  const assignments: BoundAssignment[] = [];
  const resolve = (id: Node): ColumnSchema =>
    ftsHiddenColumn(table, id.name as string)
      ? FTS_HIDDEN_COLUMN
      : assignedColumn(id, table, state, `no such column: ${id.name}`, "cannot UPDATE");
  for (const item of setClause.assignments.items as Node[]) {
    const names = setNames(item);
    if (astContainsAggregate(item.expr)) {
      throw new SqlError("misuse of aggregate in SET clause");
    }
    const bindValues = () =>
      names.length === 1
        ? [bindExpr(item.expr, scope, state, { allowAgg: false })]
        : bindRowOperand(item.expr, scope, state, { allowAgg: false });
    const items = rowValueItems(item.expr);
    if (names.length > 1 && items && items.length !== names.length) {
      throw new SqlError(`${names.length} columns assigned ${items.length} values`);
    }
    const columns = names.map(resolve);
    const values = bindValues();
    if (values.length !== columns.length) {
      throw new SqlError(`${columns.length} columns assigned ${values.length} values`);
    }
    columns.forEach((column, i) => {
      // FTS5 の隠し列に入れた値は捨てられる (命令として読まれるのは INSERT だけ)。
      if (column !== FTS_HIDDEN_COLUMN) assignments.push({ column, expr: values[i]! });
    });
  }
  return assignments;
}

const setNames = (item: Node): Node[] => (item.column.type === "identifier" ? [item.column] : (item.column.expr.items as Node[]));

/** SET が書いた列の名前。TRIGGER の UPDATE OF とは綴りで比べるので、`rowid` を INTEGER PRIMARY KEY の列の名前に直さない (SQLite と同じ)。 */
const assignedNames = (setClause: Node): string[] => (setClause.assignments.items as Node[]).flatMap(setNames).map((id) => id.name as string);

/** FTS5 表の隠し列。表名の列は INSERT で命令を受け取り、`rank` はその引数になる。 */
function ftsHiddenColumn(table: TableSchema, name: string): "command" | "rank" | undefined {
  if (!table.fts) return undefined;
  const folded = asciiFold(name);
  return folded === asciiFold(table.name) ? "command" : folded === "rank" ? "rank" : undefined;
}

/** UPDATE / DELETE の文から、FTS5 表の対象行の rowid を出す問い合わせを作る。WHERE に MATCH を書ける。 */
function bindFtsTargets(from: Node, clauses: readonly (Node | undefined)[], state: BindState): LogicalPlan {
  const rowid = { type: "identifier", name: "rowid", text: "rowid" };
  const select = { type: "select_clause", modifiers: [], columns: { type: "list_expr", items: [rowid] } };
  return bindSingleSelect(
    { type: "select_stmt", clauses: [select, { type: "from_clause", expr: from }, ...clauses.filter(Boolean)] },
    state,
    [],
  );
}

const ROWID_ALIASES: ReadonlySet<string> = new Set(["rowid", "_rowid_", "oid"]);

/**
 * INSERT と SET の列名・ON CONFLICT 対象の列名を解決する。ユーザ列に同じ名前がなければ、`rowid` / `_rowid_` / `oid`
 * (ASCII 大文字小文字無視) は SQLite と同じく rowid を指す: IPK 表ではその列、hidden rowid 表では
 * スロット 0 の隠し rowid (columnId 0, INTEGER)。WITHOUT ROWID 表には rowid がないので解決しない。
 */
function resolveWritableColumn(table: TableSchema, name: string): ColumnSchema | undefined {
  const folded = asciiFold(name);
  const col = table.columns.find((c) => asciiFold(c.name) === folded);
  if (col) return col;
  if (!ROWID_ALIASES.has(folded)) return undefined;
  if (table.rowidMode === "ipk") {
    return table.columns.find((c) => c.columnId === table.pkColumns[0]!.columnId);
  }
  if (table.rowidMode === "hidden_rowid") {
    return {
      columnId: 0,
      name: "rowid",
      slotIndex: 0,
      declaredType: "INTEGER",
      affinity: "INTEGER",
      collation: "BINARY",
      notNull: false,
      defaultValue: null,
    };
  }
  return undefined;
}

/** 隠し列の値の入れ先。行には入らないので、行のスロットを指さない。 */
const FTS_HIDDEN_COLUMN: ColumnSchema = {
  columnId: -1,
  name: "",
  slotIndex: -1,
  declaredType: "",
  affinity: "BLOB",
  collation: "BINARY",
  notNull: false,
  defaultValue: null,
};

/** ON CONFLICT の対象の 1 項。列か、式索引のキーに当てる式。 */
type ConflictTargetColumn = { readonly collation?: Collation } & ({ readonly slotIndex: number } | { readonly expr: BoundExpr });

function targetMatchesColumns(
  target: readonly ConflictTargetColumn[],
  cols: readonly IndexColumnSpec[],
): boolean {
  if (target.length !== cols.length) return false;
  const matches = (t: ConflictTargetColumn, c: IndexColumnSpec) =>
    ("expr" in t ? c.expr !== undefined && exprEquals(t.expr, c.expr.expr) : c.expr === undefined && t.slotIndex === c.slotIndex) &&
    (t.collation === undefined || t.collation === c.collation);
  // 対象の項は、索引の列と 1 対 1 に、順を問わず当たること。
  return cols.every((c) => target.some((t) => matches(t, c))) && target.every((t) => cols.some((c) => matches(t, c)));
}

/**
 * ON CONFLICT ターゲットを束縛時に 1 つの制約 (`pk` か `indexId`) へ解決する (規則 1)。
 * - rowid 表 (`ipk` / `hidden_rowid`): rowid/IPK を先頭に検査し (明示 COLLATE がある場合は SQLite と同じく不一致)、
 *   続いて可視な一意索引を作成の逆順 (新しい順) に検査する (`hidden_rowid` の TEXT PK は索引配列に作成順で並ぶ)。
 * - WITHOUT ROWID: `pkConstraintOrder` 位置に PK を差し込んだ後、一意かつ可視な候補だけを残して逆順に検査する。
 * - 非部分の PK / 一意索引では `targetWhereExpr` を無視し (SQLite 互換)、部分一意索引のみ `exprEquals` を要求する。
 */
function resolveConflictTarget(
  table: TableSchema,
  target: readonly ConflictTargetColumn[],
  targetWhereExpr: BoundExpr | undefined,
): BoundUpsertTarget | undefined {
  const indexMatches = (idx: IndexSchema): boolean => {
    if (!targetMatchesColumns(target, idx.keyColumns)) return false;
    if (idx.whereExpr === undefined) return true;
    return targetWhereExpr !== undefined && exprEquals(idx.whereExpr, targetWhereExpr);
  };

  if (table.rowidMode === "without_rowid") {
    type Candidate = { readonly kind: "pk" } | { readonly kind: "index"; readonly idx: IndexSchema };
    const created: (Candidate | undefined)[] = table.indexes.map((idx) =>
      // F1: 構築中 (public 前) の索引は利用者からはまだ存在しないので、ON CONFLICT の対象にならない。
      idx.kind === "unique" && indexVisibleToQueries(idx) ? { kind: "index", idx } : undefined,
    );
    created.splice(Math.min(table.pkConstraintOrder ?? 0, created.length), 0, { kind: "pk" });
    for (let i = created.length - 1; i >= 0; i--) {
      const c = created[i];
      if (!c) continue;
      if (c.kind === "pk") {
        if (targetMatchesColumns(target, table.pkColumns)) return { kind: "pk" };
      } else if (indexMatches(c.idx)) {
        return { kind: "index", indexId: c.idx.indexId };
      }
    }
    return undefined;
  }

  // INTEGER PRIMARY KEY / 暗黙 rowid は明示 COLLATE を付けたターゲットには一致しない (SQLite 実測)。
  if (
    target.every((t) => t.collation === undefined) &&
    targetMatchesColumns(target, table.pkColumns)
  ) {
    return { kind: "pk" };
  }
  for (let i = table.indexes.length - 1; i >= 0; i--) {
    const idx = table.indexes[i]!;
    if (idx.kind === "unique" && indexVisibleToQueries(idx) && indexMatches(idx)) {
      return { kind: "index", indexId: idx.indexId };
    }
  }
  return undefined;
}

/** override は、この文が TRIGGER の本体にあるとき、TRIGGER を動かした文の OR 句。 */
export function bindInsertStmt(stmt: Node, state: BindState, override?: ConflictAction): BoundInsertStmt {
  const clauses = stmt.clauses as Node[];
  let activeState = state;
  let insertClause: Node | undefined;
  let defaultValues = false;
  let sourceNode: Node | undefined;
  const upsertNodes: Node[] = [];
  let returningNode: Node | undefined;

  for (const cl of clauses) {
    switch (cl.type) {
      case "with_clause":
        activeState = bindWithClause(cl, state);
        break;
      case "insert_clause":
        insertClause = cl;
        break;
      case "default_values":
        defaultValues = true;
        break;
      case "values_clause":
      case "select_stmt":
      case "compound_select_stmt":
        sourceNode = cl;
        break;
      case "upsert_clause":
        upsertNodes.push(cl);
        break;
      case "returning_clause":
        returningNode = cl;
        break;
      default:
        throw new UnsupportedError(`INSERT clause "${cl.type}"`);
    }
  }

  if (!insertClause) throw new SqlError("missing INSERT clause");
  const isReplace = String(insertClause.insertKw?.name ?? "").toUpperCase() === "REPLACE";
  const written = parseConflictAction(insertClause.orAction, isReplace);
  const conflictAction = override ?? written;

  let targetTableNode = insertClause.table;
  let aliasName: string | undefined;
  if (targetTableNode.type === "alias") {
    aliasName = targetTableNode.alias.name as string;
    targetTableNode = targetTableNode.expr;
  }
  const table = bindTarget(targetTableNode, activeState);
  if (table.fts && upsertNodes.length > 0) {
    throw new SqlError(`UPSERT not implemented for virtual table "${table.name}"`);
  }
  const effectiveAlias = aliasName ?? table.name;

  let targetColumns: ColumnSchema[];
  const ftsHidden: { command?: number; rank?: number } = {};
  if (insertClause.columns) {
    const colIds = insertClause.columns.expr.items as Node[];
    targetColumns = colIds.map((id, i) => {
      const hidden = ftsHiddenColumn(table, id.name as string);
      if (hidden) {
        ftsHidden[hidden] ??= i;
        return { ...FTS_HIDDEN_COLUMN, name: id.name as string };
      }
      return assignedColumn(id, table, activeState, `table ${table.name} has no column named ${id.name}`, "cannot INSERT into");
    });
    if (ftsHidden.command !== undefined && returningNode) {
      // SQLite は命令の行にも rowid -1 の行を返す。意味のある値ではないので、書いた時点で断る。
      throw new UnsupportedError("RETURNING on an FTS5 special command");
    }
  } else {
    targetColumns = table.columns.filter((c) => !c.generated);
  }

  let sourcePlan: LogicalPlan | undefined;
  if (!defaultValues) {
    if (!sourceNode) throw new SqlError("INSERT requires VALUES or SELECT");
    if (sourceNode.type === "values_clause") {
      sourcePlan = bindSingleSelect({ type: "select_stmt", clauses: [sourceNode] }, activeState, []);
    } else {
      sourcePlan = bindQueryNode(sourceNode, activeState, []);
    }
    if (state.trigger && ftsHidden.command !== undefined) {
      const renewal = constantsAt(sourcePlan, ftsHidden.command).map((v) => ftsRenewalOf(table, v)).find(Boolean);
      if (renewal) throw ftsRenewalInTrigger(renewal);
    }
    // 1 行の VALUES のほかは、値を一度書いてから入れるので、RETURNING の式に JSON の印は届かない。
    if (sourcePlan.kind !== "values" || sourcePlan.rows.length > 1) sourcePlan = dropJsonSubtype(sourcePlan, true);
    if (sourcePlan.schema.length !== targetColumns.length) {
      throw new SqlError(
        insertClause.columns
          ? `${sourcePlan.schema.length} values for ${targetColumns.length} columns`
          : `table ${table.name} has ${targetColumns.length} columns but ${sourcePlan.schema.length} values were supplied`,
      );
    }
  }

  // 2 度書いた列には、先の値を入れる。INTEGER PRIMARY KEY だけは後の値になる (sqlite3Insert の aTabColMap と ipkColumn)。
  if (sourcePlan && new Set(targetColumns).size < targetColumns.length) {
    const ipk = table.rowidMode === "ipk" ? table.pkColumns[0]!.slotIndex : -1;
    const kept = targetColumns.flatMap((c, i) =>
      (c.slotIndex === ipk ? targetColumns.lastIndexOf(c) : targetColumns.indexOf(c)) === i ? [i] : [],
    );
    const schema = kept.map((i) => sourcePlan!.schema[i]!);
    sourcePlan = { kind: "project", input: sourcePlan, exprs: kept.map((i, at) => colRefOfOutput(i, schema[at]!)), schema };
    targetColumns = kept.map((i) => targetColumns[i]!);
  }

  // ON CONFLICT (UPSERT): `excluded.*` を `qualifiedOnly: true` として単一スコープに載せ `bindExpr` を直接使う。
  const slotCount = table.physicalSlots.length;
  const targetScope = makePhysicalTableScope(table, effectiveAlias, 0, false);
  const upserts: BoundUpsertClause[] = upsertNodes.map((u, nth) => {
    if (u.where && !u.conflictTarget) {
      throw new SqlError("ON CONFLICT WHERE requires a conflict target");
    }
    let targetConstraint: BoundUpsertTarget | undefined;
    if (u.conflictTarget) {
      const targetCols: ConflictTargetColumn[] = (u.conflictTarget.expr.items as Node[]).map((it) => {
        const { expr: e, collation } = stripCollate(it.expr);
        const withCollation = collation !== undefined ? { collation } : {};
        if (e.type === "identifier") {
          const col = resolveWritableColumn(table, e.name as string);
          if (!col) throw new SqlError(`no such column: ${e.name}`);
          noteColumn(e, table, col, activeState);
          return { slotIndex: col.slotIndex, ...withCollation };
        }
        if (astContainsSubquery(e)) throw new UnsupportedError("subquery in ON CONFLICT target");
        const scope: BindScope = { columns: targetScope.columns, rowidSources: targetScope.rowidSources, outerScopes: [] };
        const expr = bindExpr(e, scope, activeState, { allowAgg: false });
        // `t.a` のように表の名前を付けた列も、列である。
        return expr.kind === "col" ? { slotIndex: expr.index, ...withCollation } : { expr, ...withCollation };
      });
      let targetWhereExpr: BoundExpr | undefined;
      if (u.where) {
        const whereExprNode = u.where.expr as Node;
        // 完全な UNIQUE に対して SQLite はターゲット WHERE 内の副問い合わせも受理して無視するが、D∞ では静的に拒否する。
        if (astContainsSubquery(whereExprNode)) {
          throw new UnsupportedError("subquery in ON CONFLICT target WHERE clause");
        }
        if (astContainsAggregate(whereExprNode)) {
          throw new SqlError("misuse of aggregate in WHERE clause");
        }
        if (astContainsWindow(whereExprNode)) {
          throw new SqlError("misuse of window function in WHERE clause");
        }
        const conflictWhereScope: BindScope = {
          columns: targetScope.columns,
          rowidSources: targetScope.rowidSources,
          outerScopes: [],
        };
        targetWhereExpr = bindExpr(whereExprNode, conflictWhereScope, activeState, { allowAgg: false });
      }
      targetConstraint = resolveConflictTarget(table, targetCols, targetWhereExpr);
      if (!targetConstraint) {
        // 句が 2 つ以上あれば、SQLite は何番目の句かを付ける。
        const which = upsertNodes.length > 1 ? `${ordinal(nth + 1)} ` : "";
        throw new SqlError(`${which}ON CONFLICT clause does not match any PRIMARY KEY or UNIQUE constraint`);
      }
    }
    if (u.action.type === "upsert_action_nothing") {
      return { ...(targetConstraint ? { targetConstraint } : {}), action: "NOTHING" };
    }

    const excludedScope = makePhysicalTableScope(table, "excluded", slotCount, true);
    const upsertScope: BindScope = {
      columns: [...targetScope.columns, ...excludedScope.columns],
      rowidSources: [...targetScope.rowidSources, ...excludedScope.rowidSources],
      outerScopes: [],
    };
    const assignments = bindSetAssignments(u.action.set, table, upsertScope, activeState);
    if (u.action.where && astContainsAggregate(u.action.where.expr)) {
      throw new SqlError("misuse of aggregate in WHERE clause");
    }
    const where = u.action.where
      ? bindExpr(u.action.where.expr, upsertScope, activeState, { allowAgg: false })
      : undefined;
    // DO UPDATE は、文の OR 句に依らず ABORT で更新する。その TRIGGER の本体の文も同じになる (SQLite の OE_Abort)。
    const triggers = rowTriggers(table, "UPDATE", state, "ABORT", assignedNames(u.action.set));
    return { ...(targetConstraint ? { targetConstraint } : {}), action: "UPDATE", assignments, where, ...(triggers ? { triggers } : {}) };
  });

  const returning = returningNode
    ? bindReturningClause(returningNode, table, activeState)
    : undefined;

  const triggers = rowTriggers(table, "INSERT", state, conflictAction);
  return {
    ...(triggers ? { triggers } : {}),
    kind: "insert",
    table,
    targetColumns,
    defaultValues,
    source: sourcePlan,
    conflictAction,
    upserts,
    returning,
    ...(ftsHidden.command !== undefined || ftsHidden.rank !== undefined ? { ftsHidden } : {}),
    ...ftsContentOf(table, activeState),
  };
}

const ftsContentOf = (table: TableSchema, state: BindState) =>
  isExternalContent(table) ? { ftsContent: bindFtsContent(table, state) } : {};

function buildPhysicalOutputSchema(table: TableSchema): OutputColumn[] {
  return table.physicalSlots.map((ps) => {
    const c = table.columns.find((col) => col.slotIndex === ps.slotIndex);
    return {
      name: c?.name ?? "rowid",
      affinity: c?.affinity ?? "INTEGER",
      collation: c?.collation ?? "BINARY",
      hasCollation: true,
    };
  });
}

/**
 * UPDATE … FROM の相手に、更新する表が同じ呼び名でもう一度あるか。結ぶ条件を書けないので SQLite は断る。通すと、相手のどれかの行の
 * 値で全ての行を書き換えてしまう。
 */
function repeatsTarget(node: Node, table: TableSchema, alias: string | undefined, state: BindState): boolean {
  switch (node.type) {
    case "join_expr":
      return repeatsTarget(node.left, table, alias, state) || repeatsTarget(node.right, table, alias, state);
    case "paren_expr":
      return repeatsTarget(node.expr, table, alias, state);
    case "indexed_table":
    case "not_indexed_table":
      return repeatsTarget(node.table, table, alias, state);
  }
  const source = node.type === "alias" ? node.expr : node;
  if (source.type !== "identifier" && source.type !== "member_expr") return false;
  const name = asciiFold(unwrapSchemaObject(source).name);
  const sourceAlias = node.type === "alias" ? asciiFold(node.alias.name) : undefined;
  return name === asciiFold(table.name) && !state.ctes.has(name) && sourceAlias === (alias === undefined ? undefined : asciiFold(alias));
}

export function bindUpdateStmt(stmt: Node, state: BindState, override?: ConflictAction): BoundUpdateStmt {
  const clauses = stmt.clauses as Node[];
  let activeState = state;
  let updateClause: Node | undefined;
  let setClause: Node | undefined;
  let fromClause: Node | undefined;
  let whereClause: Node | undefined;
  let orderByClause: Node | undefined;
  let limitClause: Node | undefined;
  let returningClause: Node | undefined;

  for (const cl of clauses) {
    switch (cl.type) {
      case "with_clause":
        activeState = bindWithClause(cl, state);
        break;
      case "update_clause":
        updateClause = cl;
        break;
      case "set_clause":
        setClause = cl;
        break;
      case "from_clause":
        fromClause = cl;
        break;
      case "where_clause":
        whereClause = cl;
        break;
      case "order_by_clause":
        orderByClause = cl;
        break;
      case "limit_clause":
        limitClause = cl;
        break;
      case "returning_clause":
        returningClause = cl;
        break;
      default:
        throw new UnsupportedError(`UPDATE clause "${cl.type}"`);
    }
  }

  if (!updateClause || !setClause) throw new SqlError("incomplete UPDATE statement");
  const written = parseConflictAction(updateClause.orAction, false);
  const conflictAction = override ?? written;
  let targetNode = updateClause.tables.items[0] as Node;
  const fromNode = targetNode;
  if (targetNode.type === "indexed_table" || targetNode.type === "not_indexed_table") {
    targetNode = targetNode.table;
  }
  let aliasName: string | undefined;
  if (targetNode.type === "alias") {
    aliasName = targetNode.alias.name as string;
    targetNode = targetNode.expr;
  }
  const table = bindTarget(targetNode, activeState);
  if (fromNode.type === "indexed_table") requireIndex(fromNode, table);
  if (table.fts && returningClause) {
    throw new SqlError("UPDATE RETURNING is not available on virtual tables");
  }
  const effectiveAlias = aliasName ?? table.name;

  // UPDATE … FROM: SQLite と同じく、相手の表の ON・副問い合わせからは更新する表が見えない。SET と WHERE からは両方見える。
  if (fromClause && (orderByClause || limitClause)) {
    throw new UnsupportedError("ORDER BY / LIMIT in UPDATE ... FROM");
  }
  const from = fromClause ? bindFromItem(fromClause.expr, activeState, []) : undefined;
  if (from && (table.fts || from.scope.columns.some((c) => c.ftsHidden !== undefined))) {
    throw new UnsupportedError("FTS5 table in UPDATE ... FROM (wrap it in a subquery)");
  }
  const slotCount = table.physicalSlots.length;
  const target = makePhysicalTableScope(table, effectiveAlias);
  const scope: BindScope = {
    columns: [
      ...target.columns,
      ...(from?.scope.columns ?? []).map((c) => ({ ...c, index: c.index + slotCount })),
    ],
    rowidSources: [
      ...target.rowidSources,
      ...(from?.scope.rowidSources ?? []).map((r) => ({ ...r, materialize: () => r.materialize() + slotCount })),
    ],
    // 更新する表は、FROM の並びの先頭の項になる。
    ...(from && { items: [{ start: 0, end: target.columns.length }, ...itemsOf(from.scope).map((i) => shiftItem(i, target.columns.length))] }),
    outerScopes: [],
  };
  if (from && (setClause.assignments.items as Node[]).some((a) => astContainsAggregate(a.expr))) {
    throw new UnsupportedError("aggregate function in the SET clause of UPDATE ... FROM");
  }

  const assignments = bindSetAssignments(setClause, table, scope, activeState);
  if (table.fts) {
    return {
      kind: "update",
      table,
      alias: effectiveAlias,
      conflictAction,
      assignments,
      targetPlan: bindFtsTargets(fromNode, [whereClause, orderByClause, limitClause], activeState),
      ...ftsContentOf(table, activeState),
    };
  }
  let where: BoundExpr | undefined;
  if (whereClause) {
    if (astContainsAggregate(whereClause.expr)) {
      throw new SqlError("misuse of aggregate in WHERE clause");
    }
    where = bindExpr(whereClause.expr, scope, activeState, { allowAgg: false });
  }
  const outSchema = buildPhysicalOutputSchema(table);
  const orderBy = orderByClause
    ? bindSimpleOrderByClause(
        orderByClause,
        (e) => bindExpr(e, scope, activeState, { allowAgg: false }),
        outSchema,
      )
    : undefined;
  const lim = limitClause ? bindLimitClause(limitClause, activeState) : undefined;
  // SQLite は、式の名前を解いた後でこれを確かめる (両方が誤りなら、名前の誤りになる)。
  if (fromClause && repeatsTarget(fromClause.expr, table, aliasName, activeState)) {
    throw new SqlError(`target object/alias may not appear in FROM clause: ${effectiveAlias}`);
  }
  const returning = returningClause
    ? bindReturningClause(returningClause, table, activeState)
    : undefined;

  const triggers = rowTriggers(table, "UPDATE", state, conflictAction, assignedNames(setClause));
  return {
    ...(triggers ? { triggers } : {}),
    kind: "update",
    table,
    alias: effectiveAlias,
    conflictAction,
    ...(from ? { from: from.plan } : {}),
    assignments,
    where,
    orderBy,
    limit: lim?.limit,
    offset: lim?.offset,
    returning,
  };
}

export function bindDeleteStmt(stmt: Node, state: BindState): BoundDeleteStmt {
  const clauses = stmt.clauses as Node[];
  let activeState = state;
  let deleteClause: Node | undefined;
  let whereClause: Node | undefined;
  let orderByClause: Node | undefined;
  let limitClause: Node | undefined;
  let returningClause: Node | undefined;

  for (const cl of clauses) {
    switch (cl.type) {
      case "with_clause":
        activeState = bindWithClause(cl, state);
        break;
      case "delete_clause":
        deleteClause = cl;
        break;
      case "where_clause":
        whereClause = cl;
        break;
      case "order_by_clause":
        orderByClause = cl;
        break;
      case "limit_clause":
        limitClause = cl;
        break;
      case "returning_clause":
        returningClause = cl;
        break;
      default:
        throw new UnsupportedError(`DELETE clause "${cl.type}"`);
    }
  }

  if (!deleteClause) throw new SqlError("incomplete DELETE statement");
  let targetNode = deleteClause.tables.items[0] as Node;
  const fromNode = targetNode;
  if (targetNode.type === "indexed_table" || targetNode.type === "not_indexed_table") {
    targetNode = targetNode.table;
  }
  let aliasName: string | undefined;
  if (targetNode.type === "alias") {
    aliasName = targetNode.alias.name as string;
    targetNode = targetNode.expr;
  }
  const table = bindTarget(targetNode, activeState);
  if (fromNode.type === "indexed_table") requireIndex(fromNode, table);
  if (table.fts && returningClause) {
    throw new SqlError("DELETE RETURNING is not available on virtual tables");
  }
  const effectiveAlias = aliasName ?? table.name;
  if (table.fts) {
    return {
      kind: "delete",
      table,
      alias: effectiveAlias,
      targetPlan: bindFtsTargets(fromNode, [whereClause, orderByClause, limitClause], activeState),
      ...ftsContentOf(table, activeState),
    };
  }

  const { columns, rowidSources } = makePhysicalTableScope(table, effectiveAlias);
  const scope: BindScope = { columns, rowidSources, outerScopes: [] };

  let where: BoundExpr | undefined;
  if (whereClause) {
    if (astContainsAggregate(whereClause.expr)) {
      throw new SqlError("misuse of aggregate in WHERE clause");
    }
    where = bindExpr(whereClause.expr, scope, activeState, { allowAgg: false });
  }
  const outSchema = buildPhysicalOutputSchema(table);
  const orderBy = orderByClause
    ? bindSimpleOrderByClause(
        orderByClause,
        (e) => bindExpr(e, scope, activeState, { allowAgg: false }),
        outSchema,
      )
    : undefined;
  const lim = limitClause ? bindLimitClause(limitClause, activeState) : undefined;
  const returning = returningClause
    ? bindReturningClause(returningClause, table, activeState)
    : undefined;

  const triggers = rowTriggers(table, "DELETE", state, undefined);
  return {
    ...(triggers ? { triggers } : {}),
    kind: "delete",
    table,
    alias: effectiveAlias,
    where,
    orderBy,
    limit: lim?.limit,
    offset: lim?.offset,
    returning,
  };
}
