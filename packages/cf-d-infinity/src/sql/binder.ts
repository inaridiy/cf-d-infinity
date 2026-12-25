// SQL AST → BoundStatement / LogicalPlan バインダ公開ファサード。
//
// 責務分割:
// - `binder-scope.ts`: スコープ (`ScopeColumn.qualifiedOnly`), パラメータ上限, 単一 `bindExpr`
// - `binder-ddl.ts`: DDL → `CatalogDdlMutation` + 規則 4 静的拒否
// - `binder-query.ts`: SELECT / CTE / Compound / 集約後段リライト / 統一 ORDER BY
// - `binder-dml.ts`: INSERT / UPSERT / UPDATE / DELETE / RETURNING
// - `pragma.ts`: PRAGMA (カタログの写しから作る読取の問い合わせ) と、その表の形
// - このファイル: 文の振り分け

import type { CatalogSnapshot } from "../contracts/phase1";
import { SqlError, UnsupportedError } from "../errors";
import { bindAlterTable, bindCreateIndex, bindCreateTable, rejectReservedName } from "./binder-ddl";
import { bindDeleteStmt, bindInsertStmt, bindUpdateStmt } from "./binder-dml";
import { QUERY_BINDER_HOOKS, bindQueryNode } from "./binder-query";
import { BindState, MAX_PARAM_INDEX, unwrapSchemaObject } from "./binder-scope";
import { constraintListOrder } from "./index-states";
import { bindCreateTableAs, createTableAsQuery } from "./create-table-as";
import { parseSql, type Node } from "./parser";
import type { BoundStatement } from "./plan";
import { bindMaintenance } from "./maintenance-statements";
import { bindPragma } from "./pragma";
import { rejectSchemaTable } from "./schema-relations";
import { bindCreateTrigger } from "./triggers";
import { checkNewView } from "./views";

export { MAX_PARAM_INDEX };
export type { BoundStatement };

export interface BoundStatementWithMeta {
  readonly stmt: BoundStatement;
  /** この文が消費した最大パラメータ数 (複数文バッチ実行での params スライスに使用)。 */
  readonly paramCount: number;
}

/** 単一 AST 節をカタログに対してバインドし、消費パラメータ数と合わせて返す。 */
export function bindAstStatementWithMeta(
  ast: Node,
  catalog: CatalogSnapshot,
): BoundStatementWithMeta {
  const state = new BindState(catalog, QUERY_BINDER_HOOKS);
  const stmt = bindAstWithState(ast, catalog, state);
  // 引数の数は SQLite の sqlite3_bind_parameter_count (文面の最大の番号) で、束縛しなかった式の引数も数える。
  const parsed = typeof ast.paramCount === "number" ? (ast.paramCount as number) : 0;
  return { stmt, paramCount: Math.max(parsed, state.nextParamIdx) };
}

function bindAstWithState(
  ast: Node,
  catalog: CatalogSnapshot,
  state: BindState,
): BoundStatement {
  switch (ast.type) {
    case "select_stmt":
    case "compound_select_stmt":
      return { kind: "query", plan: bindQueryNode(ast, state, []) };

    case "create_table_stmt":
    {
      const query = createTableAsQuery(ast);
      return query ? bindCreateTableAs(ast, query, catalog, state) : { kind: "ddl", mutation: bindCreateTable(ast) };
    }

    case "drop_table_stmt": {
      const { name } = unwrapSchemaObject(ast.tables.items[0]);
      rejectSchemaTable(name, "dropped");
      return {
        kind: "ddl",
        mutation: { kind: "drop_table", name, ifExists: Boolean(ast.ifExistsKw) },
      };
    }

    case "alter_table_stmt":
      return { kind: "ddl", mutation: bindAlterTable(ast, catalog) };

    case "create_index_stmt":
      return { kind: "ddl", mutation: bindCreateIndex(ast, catalog) };

    case "drop_index_stmt": {
      const { name } = unwrapSchemaObject(ast.indexes.items[0]);
      return {
        kind: "ddl",
        mutation: { kind: "drop_index", name, ifExists: Boolean(ast.ifExistsKw) },
      };
    }

    case "create_view_stmt": {
      const { name } = unwrapSchemaObject(ast.name);
      rejectReservedName(name);
      checkNewView(ast, name, catalog);
      return {
        kind: "ddl",
        mutation: { kind: "create_view", name, ifNotExists: Boolean(ast.ifNotExistsKw), sql: ast.schemaSql as string },
      };
    }

    case "drop_view_stmt": {
      const { name } = unwrapSchemaObject(ast.views.items[0]);
      rejectSchemaTable(name, "dropped");
      return { kind: "ddl", mutation: { kind: "drop_view", name, ifExists: Boolean(ast.ifExistsKw) } };
    }

    case "create_trigger_stmt": {
      const { name, ...trigger } = bindCreateTrigger(ast, catalog);
      rejectReservedName(name);
      return { kind: "ddl", mutation: { kind: "create_trigger", name, ifNotExists: Boolean(ast.ifNotExistsKw), ...trigger } };
    }

    case "drop_trigger_stmt": {
      const { name } = unwrapSchemaObject(ast.trigger);
      return { kind: "ddl", mutation: { kind: "drop_trigger", name, ifExists: Boolean(ast.ifExistsKw) } };
    }

    case "insert_stmt":
      return bindInsertStmt(ast, state);

    case "update_stmt":
      return bindUpdateStmt(ast, state);

    case "delete_stmt":
      return bindDeleteStmt(ast, state);

    case "start_transaction_stmt": {
      const bh = String(ast.behaviorKw?.name ?? "DEFERRED").toUpperCase();
      return {
        kind: "begin",
        behavior: bh === "IMMEDIATE" ? "IMMEDIATE" : bh === "EXCLUSIVE" ? "EXCLUSIVE" : "DEFERRED",
      };
    }

    case "commit_transaction_stmt":
      return { kind: "commit" };

    case "rollback_transaction_stmt":
      return {
        kind: "rollback",
        savepoint: ast.savepoint ? (ast.savepoint.savepoint.name as string) : undefined,
      };

    case "savepoint_stmt":
      return { kind: "savepoint", name: ast.savepoint.name as string };

    case "release_savepoint_stmt":
      return { kind: "release", name: ast.savepoint.name as string };

    case "explain_stmt":
      return {
        kind: "explain",
        queryPlan: Boolean(ast.queryPlanKw),
        inner: bindAstWithState(ast.statement, catalog, state),
      };

    // 規則 4: 非対応の SQL 文を構文だけで静的に拒否する
    case "attach_database_stmt":
    case "detach_database_stmt":
      throw new UnsupportedError("ATTACH / DETACH DATABASE");
    case "pragma_stmt":
      return bindPragma(ast, catalog, (sql) => bindSingleStatement(sql, catalog));
    case "vacuum_stmt":
    case "analyze_stmt":
    case "reindex_stmt":
      return bindMaintenance(ast, catalog);

    default:
      throw new UnsupportedError(`statement "${ast.type}"`);
  }
}

/** 単一 AST 節を現在のカタログスナップショットに対してバインドする。 */
export function bindAstStatement(ast: Node, catalog: CatalogSnapshot): BoundStatement {
  return bindAstStatementWithMeta(ast, catalog).stmt;
}

/** 1 本以上の SQL 文を構文解析し、カタログに対してバインド済み IR 列を返す。 */
export function bindSql(sql: string, catalog: CatalogSnapshot): BoundStatement[] {
  const asts = parseSql(sql);
  return asts.map((ast) => bindAstStatement(ast, catalog));
}

/** 単一 SQL 文をバインドする。複数文や空入力は SqlError を投げる。 */
export function bindSingleStatement(sql: string, catalog: CatalogSnapshot): BoundStatement {
  const stmts = bindSql(sql, catalog);
  if (stmts.length === 0) throw new SqlError("empty SQL statement");
  if (stmts.length > 1) throw new SqlError("expected a single SQL statement");
  return stmts[0]!;
}

/** 公開エイリアス (`bindStatement` / `bindStatements`)。 */
export const bindStatement = bindSingleStatement;
export const bindStatements = bindSql;
