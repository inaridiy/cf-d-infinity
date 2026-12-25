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
  extractKeywords,
  makePhysicalTableScope,
  parseCollationName,
  parseConflictAction,
  unwrapSchemaObject,
  type BindScope,
} from "./binder-scope";
import { astContainsWindow } from "./binder-window";
import { exprEquals, type BoundExpr } from "./expr-ir";
import { bindFtsContent, isExternalContent } from "./fts-content";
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
    if (ftsHiddenColumn(table, colName)) {
      // 値は捨てられる (命令として読まれるのは INSERT だけ)。式の誤りだけは、束縛して見つける。
      bindValue(item.expr);
      continue;
    }
    const col = table.fts
      ? resolveInsertColumn(table, colName)
      : table.columns.find((c) => asciiFold(c.name) === asciiFold(colName));
    if (!col) throw new SqlError(`no such column: ${colName}`);
    if (astContainsAggregate(item.expr)) {
      throw new SqlError("misuse of aggregate in SET clause");
    }
    assignments.push({ column: col, expr: bindValue(item.expr) });
  }
  return assignments;
}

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

interface ConflictTargetColumn {
  readonly slotIndex: number;
  readonly collation?: Collation;
}

function targetMatchesColumns(
  target: readonly ConflictTargetColumn[],
  cols: readonly IndexColumnSpec[],
): boolean {
  if (target.length !== cols.length) return false;
  const bySlot = new Map<number, Collation | undefined>();
  for (const t of target) {
    if (bySlot.has(t.slotIndex)) return false;
    bySlot.set(t.slotIndex, t.collation);
  }
  return cols.every((c) => {
    if (!bySlot.has(c.slotIndex)) return false;
    const req = bySlot.get(c.slotIndex);
    return req === undefined || req === c.collation;
  });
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
  const ftsHidden: { command?: number; rank?: number } = {};
  if (insertClause.columns) {
    const colIds = insertClause.columns.expr.items as Node[];
    targetColumns = colIds.map((id, i) => {
      const hidden = ftsHiddenColumn(table, id.name as string);
      if (hidden) {
        ftsHidden[hidden] ??= i;
        return { ...FTS_HIDDEN_COLUMN, name: id.name as string };
      }
      const col = resolveInsertColumn(table, id.name as string);
      if (!col) throw new SqlError(`table ${table.name} has no column named ${id.name}`);
      return col;
    });
    if (ftsHidden.command !== undefined && returningNode) {
      // SQLite は命令の行にも rowid -1 の行を返す。意味のある値ではないので、書いた時点で断る。
      throw new UnsupportedError("RETURNING on an FTS5 special command");
    }
  } else {
    targetColumns = [...table.columns];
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
      throw new SqlError(`${sourcePlan.schema.length} values for ${targetColumns.length} columns`);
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
        let explicitCollation: Collation | undefined;
        let e = it.expr;
        while (e.type === "paren_expr") e = e.expr;
        if (e.type === "binary_expr" && extractKeywords(e.operator)[0] === "COLLATE") {
          explicitCollation = parseCollationName(e.right.name);
          e = e.left;
          while (e.type === "paren_expr") e = e.expr;
        }
        if (e.type !== "identifier") {
          throw new UnsupportedError("expression conflict target in ON CONFLICT");
        }
        const col = resolveInsertColumn(table, e.name as string);
        if (!col) throw new SqlError(`no such column: ${e.name}`);
        return explicitCollation !== undefined
          ? { slotIndex: col.slotIndex, collation: explicitCollation }
          : { slotIndex: col.slotIndex };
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
  const fromNode = targetNode;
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
  const fromNode = targetNode;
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
