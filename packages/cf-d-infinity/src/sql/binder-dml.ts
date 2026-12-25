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
  bindLimitClause,
  bindQueryNode,
  bindSimpleOrderByClause,
  bindSingleSelect,
  bindWithClause,
} from "./binder-query";
import {
  BindState,
  astContainsAggregate,
  astContainsSubquery,
  bindExpr,
  resultColumnName,
  makePhysicalTableScope,
  parseConflictAction,
  unwrapSchemaObject,
  stripCollate,
  type BindScope,
} from "./binder-scope";
import { astContainsWindow } from "./binder-window";
import { exprEquals, type BoundExpr } from "./expr-ir";
import { indexVisibleToQueries } from "./index-states";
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
  type LogicalPlan,
  type OutputColumn,
} from "./plan";

function bindReturningClause(
  returningNode: Node,
  table: TableSchema,
  alias: string,
  state: BindState,
): BoundReturningSpec {
  const { columns, rowidSources } = makePhysicalTableScope(table, alias);
  const scope: BindScope = { columns, rowidSources, outerScopes: [] };
  const exprs: BoundExpr[] = [];
  const schema: OutputColumn[] = [];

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
      if (asciiFold(rc.object.name) !== asciiFold(alias)) {
        throw new SqlError(`no such table: ${rc.object.name}`);
      }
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

function bindSetAssignments(
  setClause: Node,
  table: TableSchema,
  bindValue: (exprNode: Node) => BoundExpr,
): BoundAssignment[] {
  const assignments: BoundAssignment[] = [];
  for (const item of setClause.assignments.items as Node[]) {
    if (item.column.type !== "identifier") {
      throw new UnsupportedError("multi-column SET (a, b) = (...)");
    }
    const colName = item.column.name as string;
    if (table.fts) {
      const folded = asciiFold(colName);
      if (folded === asciiFold(table.name)) {
        throw new UnsupportedError("FTS5 special commands");
      }
      if (folded === "rank") {
        throw new SqlError(`cannot modify FTS5 hidden column: ${colName}`);
      }
    }
    const col = table.columns.find((c) => asciiFold(c.name) === asciiFold(colName));
    if (!col) throw new SqlError(`no such column: ${colName}`);
    if (col.generated) throw new SqlError(`cannot UPDATE generated column "${col.name}"`);
    if (astContainsAggregate(item.expr)) {
      throw new SqlError("misuse of aggregate in SET clause");
    }
    assignments.push({ column: col, expr: bindValue(item.expr) });
  }
  return assignments;
}

const ROWID_ALIASES: ReadonlySet<string> = new Set(["rowid", "_rowid_", "oid"]);

/**
 * INSERT の列名・ON CONFLICT 対象の列名を解決する。ユーザ列に同じ名前がなければ、`rowid` / `_rowid_` / `oid`
 * (ASCII 大文字小文字無視) は SQLite と同じく rowid を指す: IPK 表ではその列、hidden rowid 表では
 * スロット 0 の隠し rowid (columnId 0, INTEGER)。WITHOUT ROWID 表には rowid がないので解決しない。
 */
function resolveInsertColumn(table: TableSchema, name: string): ColumnSchema | undefined {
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

export function bindInsertStmt(stmt: Node, state: BindState): BoundInsertStmt {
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
        activeState = bindWithClause(cl, state, []);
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
  const conflictAction = parseConflictAction(insertClause.orAction, isReplace);

  let targetTableNode = insertClause.table;
  let aliasName: string | undefined;
  if (targetTableNode.type === "alias") {
    aliasName = targetTableNode.alias.name as string;
    targetTableNode = targetTableNode.expr;
  }
  const { name: tableName } = unwrapSchemaObject(targetTableNode);
  const table = activeState.catalog.tablesByFoldedName.get(asciiFold(tableName));
  if (!table) throw new SqlError(`no such table: ${tableName}`);
  if (table.fts && upsertNodes.length > 0) {
    throw new SqlError(`UPSERT not implemented for virtual table "${table.name}"`);
  }
  const effectiveAlias = aliasName ?? table.name;

  let targetColumns: ColumnSchema[];
  if (insertClause.columns) {
    const colIds = insertClause.columns.expr.items as Node[];
    targetColumns = colIds.map((id) => {
      if (table.fts) {
        const folded = asciiFold(id.name as string);
        if (folded === asciiFold(table.name)) {
          throw new UnsupportedError("FTS5 special commands");
        }
        if (folded === "rank") {
          throw new SqlError(`cannot INSERT into FTS5 hidden column: ${id.name}`);
        }
      }
      const col = resolveInsertColumn(table, id.name as string);
      if (!col) throw new SqlError(`table ${table.name} has no column named ${id.name}`);
      if (col.generated) throw new SqlError(`cannot INSERT into generated column "${col.name}"`);
      return col;
    });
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
    if (sourcePlan.schema.length !== targetColumns.length) {
      throw new SqlError(
        insertClause.columns
          ? `${sourcePlan.schema.length} values for ${targetColumns.length} columns`
          : `table ${table.name} has ${targetColumns.length} columns but ${sourcePlan.schema.length} values were supplied`,
      );
    }
  }

  // ON CONFLICT (UPSERT): `excluded.*` を `qualifiedOnly: true` として単一スコープに載せ `bindExpr` を直接使う。
  const slotCount = table.physicalSlots.length;
  const targetScope = makePhysicalTableScope(table, effectiveAlias, 0, false);
  const upserts: BoundUpsertClause[] = upsertNodes.map((u) => {
    if (u.where && !u.conflictTarget) {
      throw new SqlError("ON CONFLICT WHERE requires a conflict target");
    }
    let targetConstraint: BoundUpsertTarget | undefined;
    if (u.conflictTarget) {
      const targetCols: ConflictTargetColumn[] = (u.conflictTarget.expr.items as Node[]).map((it) => {
        const { expr: e, collation } = stripCollate(it.expr);
        const withCollation = collation !== undefined ? { collation } : {};
        if (e.type === "identifier") {
          const col = resolveInsertColumn(table, e.name as string);
          if (!col) throw new SqlError(`no such column: ${e.name}`);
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
        throw new SqlError("ON CONFLICT clause does not match any PRIMARY KEY or UNIQUE constraint");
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
    const bindUpsertExpr = (exprNode: Node): BoundExpr =>
      bindExpr(exprNode, upsertScope, activeState, { allowAgg: false });
    const assignments = bindSetAssignments(u.action.set, table, bindUpsertExpr);
    if (u.action.where && astContainsAggregate(u.action.where.expr)) {
      throw new SqlError("misuse of aggregate in WHERE clause");
    }
    const where = u.action.where ? bindUpsertExpr(u.action.where.expr) : undefined;
    return { ...(targetConstraint ? { targetConstraint } : {}), action: "UPDATE", assignments, where };
  });

  const returning = returningNode
    ? bindReturningClause(returningNode, table, effectiveAlias, activeState)
    : undefined;

  return {
    kind: "insert",
    table,
    targetColumns,
    defaultValues,
    source: sourcePlan,
    conflictAction,
    upserts,
    returning,
  };
}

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

export function bindUpdateStmt(stmt: Node, state: BindState): BoundUpdateStmt {
  const clauses = stmt.clauses as Node[];
  let activeState = state;
  let updateClause: Node | undefined;
  let setClause: Node | undefined;
  let whereClause: Node | undefined;
  let orderByClause: Node | undefined;
  let limitClause: Node | undefined;
  let returningClause: Node | undefined;

  for (const cl of clauses) {
    switch (cl.type) {
      case "with_clause":
        activeState = bindWithClause(cl, state, []);
        break;
      case "update_clause":
        updateClause = cl;
        break;
      case "set_clause":
        setClause = cl;
        break;
      case "from_clause":
        throw new UnsupportedError("UPDATE ... FROM");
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
  const conflictAction = parseConflictAction(updateClause.orAction, false);
  let targetNode = updateClause.tables.items[0] as Node;
  if (targetNode.type === "indexed_table" || targetNode.type === "not_indexed_table") {
    targetNode = targetNode.table;
  }
  let aliasName: string | undefined;
  if (targetNode.type === "alias") {
    aliasName = targetNode.alias.name as string;
    targetNode = targetNode.expr;
  }
  const { name: tableName } = unwrapSchemaObject(targetNode);
  const table = activeState.catalog.tablesByFoldedName.get(asciiFold(tableName));
  if (!table) throw new SqlError(`no such table: ${tableName}`);
  if (table.fts && returningClause) {
    throw new SqlError("UPDATE RETURNING is not available on virtual tables");
  }
  const effectiveAlias = aliasName ?? table.name;

  const { columns, rowidSources } = makePhysicalTableScope(table, effectiveAlias);
  const scope: BindScope = { columns, rowidSources, outerScopes: [] };

  const assignments = bindSetAssignments(setClause, table, (e) =>
    bindExpr(e, scope, activeState, { allowAgg: false }),
  );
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
  const lim = limitClause ? bindLimitClause(limitClause, scope, activeState) : undefined;
  const returning = returningClause
    ? bindReturningClause(returningClause, table, effectiveAlias, activeState)
    : undefined;

  return {
    kind: "update",
    table,
    alias: effectiveAlias,
    conflictAction,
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
        activeState = bindWithClause(cl, state, []);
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
  if (targetNode.type === "indexed_table" || targetNode.type === "not_indexed_table") {
    targetNode = targetNode.table;
  }
  let aliasName: string | undefined;
  if (targetNode.type === "alias") {
    aliasName = targetNode.alias.name as string;
    targetNode = targetNode.expr;
  }
  const { name: tableName } = unwrapSchemaObject(targetNode);
  const table = activeState.catalog.tablesByFoldedName.get(asciiFold(tableName));
  if (!table) throw new SqlError(`no such table: ${tableName}`);
  if (table.fts && returningClause) {
    throw new SqlError("DELETE RETURNING is not available on virtual tables");
  }
  const effectiveAlias = aliasName ?? table.name;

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
  const lim = limitClause ? bindLimitClause(limitClause, scope, activeState) : undefined;
  const returning = returningClause
    ? bindReturningClause(returningClause, table, effectiveAlias, activeState)
    : undefined;

  return {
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
