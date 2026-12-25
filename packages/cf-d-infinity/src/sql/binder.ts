// SQL AST → BoundStatement / LogicalPlan バインダ公開ファサード。
//
// 責務分割:
// - `binder-scope.ts`: スコープ (`ScopeColumn.qualifiedOnly`), パラメータ上限, 単一 `bindExpr`
// - `binder-ddl.ts`: DDL → `CatalogDdlMutation` + 規則 4 静的拒否
// - `binder-query.ts`: SELECT / CTE / Compound / 集約後段リライト / 統一 ORDER BY
// - `binder-dml.ts`: INSERT / UPSERT / UPDATE / DELETE / RETURNING
// - このファイル: 文の振り分けと、ORM が使う PRAGMA (カタログの写しから作る読取の問い合わせ)

import { type ConflictAction, EXPR_COLUMN_ID, type CatalogSnapshot, type IndexColumnSpec, type IndexSchema, type TableSchema } from "../contracts/phase1";
import { SqlError, UnsupportedError } from "../errors";
import { asciiFold, formatSqliteReal, sqlInt, sqlNull, sqlText, type SqlValue } from "../value";
import { bindAlterTable, bindCreateIndex, bindCreateTable } from "./binder-ddl";
import { bindDeleteStmt, bindInsertStmt, bindUpdateStmt } from "./binder-dml";
import { QUERY_BINDER_HOOKS, bindQueryNode } from "./binder-query";
import { BindState, MAX_PARAM_INDEX, unwrapSchemaObject } from "./binder-scope";
import { constraintListOrder } from "./index-states";
import { parseSql, type Node } from "./parser";
import type { LogicalPlan, OutputColumn, BoundStatement } from "./plan";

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
      return { kind: "ddl", mutation: bindCreateTable(ast) };

    case "drop_table_stmt": {
      const { name } = unwrapSchemaObject(ast.tables.items[0]);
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
    case "create_trigger_stmt":
    case "drop_trigger_stmt":
      throw new UnsupportedError("TRIGGER statements");
    case "create_view_stmt":
    case "drop_view_stmt":
      throw new UnsupportedError("VIEW statements");
    case "attach_database_stmt":
    case "detach_database_stmt":
      throw new UnsupportedError("ATTACH / DETACH DATABASE");
    case "pragma_stmt":
      return bindPragma(ast, catalog);
    case "vacuum_stmt":
      throw new UnsupportedError("VACUUM");
    case "analyze_stmt":
      throw new UnsupportedError("ANALYZE");
    case "reindex_stmt":
      throw new UnsupportedError("REINDEX");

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

// ---- PRAGMA ----
//
// ORM (Drizzle・drizzle-kit) が使う PRAGMA だけを受け付け、束縛に使ったカタログの写しから作る読取の問い合わせ
// (values / empty の計画) にする。Region を 1 つも読まないので、行がどのシャードにあっても答えは同じになる (規則 4)。
// それ以外の PRAGMA は、名前と形だけで UnsupportedError にする (開発中にいつも同じく失敗する)。
//
// - table_info(表): [cid, name, type, notnull, dflt_value, pk]。cid は表の列の並び (DROP COLUMN の後は詰める) の位置。
//   type は書いたままの型の名前で、SQLite と同じく標準の型の名前 (INT・INTEGER・REAL・TEXT・BLOB・ANY) だけ大文字にする。
//   pk は主キーの何番目の列か (主キーでなければ 0)。生成列は並べず、cid も詰める (SQLite と同じ)。
// - table_xinfo(表): table_info に生成列も並べ、最後に hidden (普通の列は 0、VIRTUAL は 2、STORED は 3) を足したもの。
// - index_list(表): [seq, name, unique, origin, partial]。public の索引だけを、SQLite と同じく作った順の逆に並べる。
//   origin は CREATE INDEX が "c"、UNIQUE 制約が "u"、主キーが "pk"。WITHOUT ROWID の主キーは d/ キーそのもので
//   IndexSchema を持たないが、SQLite と同じく sqlite_autoindex_<表>_<N> の索引として作った位置に並べる。
// - index_info(索引): [seqno, cid, name]。WITHOUT ROWID の表の名前を渡せば主キーの列を返す (SQLite と同じ)。
// - foreign_keys・defer_foreign_keys: D∞ は外部キー制約を持てない (CREATE TABLE が形で断る) ので、読めば常に 0、
//   代入 (ON・OFF・真偽の値) は何もしない。drizzle-kit の移行が文の前後に書く `PRAGMA foreign_keys=OFF/ON` をそのまま流せる。
//
// SQLite と違うところ (カタログが持たないもの):
// - dflt_value は DEFAULT の文面ではなく、列の親和性を当てた後の値を SQL の literal に書いたもの。`DEFAULT 0`・
//   `DEFAULT 'x'`・`DEFAULT 1.5`・`DEFAULT -3` は SQLite と同じになるが、`DEFAULT 1e3` は 1000.0、`DEFAULT true` は 1、
//   `INTEGER DEFAULT '5'` は 5、`DEFAULT NULL` は NULL (SQLite は文字列 "NULL") になる。日時関数を含む DEFAULT
//   (`CURRENT_TIMESTAMP`・`(unixepoch())`) は、SQLite と同じく書いたままの文面を返す。
// - foreign_keys を ON にしても読めば 0 のまま (制約がないので、検査するものがない)。
// - 問い合わせは束縛した時のカタログの写し (Worker の借用) を読む。他の Worker の DDL は借用が切れるまで見えない
//   (同じ接続の DDL の後は新しい写しを読む)。

const TABLE_INFO_COLUMNS = ["cid", "name", "type", "notnull", "dflt_value", "pk"];
const TABLE_XINFO_COLUMNS = [...TABLE_INFO_COLUMNS, "hidden"];
const INDEX_LIST_COLUMNS = ["seq", "name", "unique", "origin", "partial"];
const INDEX_INFO_COLUMNS = ["seqno", "cid", "name"];
const FOREIGN_KEY_PRAGMAS = new Set(["foreign_keys", "defer_foreign_keys"]);
/** SQLite (3.37 から) が大文字の決まった綴りで持つ型の名前 (sqlite3StdType)。 */
const STANDARD_TYPES = new Set(["ANY", "BLOB", "INT", "INTEGER", "REAL", "TEXT"]);
/** 真偽の値として読む語 (SQLite の sqlite3GetBoolean)。 */
const BOOLEAN_WORDS: ReadonlyMap<string, boolean> = new Map([
  ["on", true], ["yes", true], ["true", true], ["off", false], ["no", false], ["false", false],
]);

type PragmaCell = SqlValue;

/** PRAGMA の結果 (列は親和性なし。値ごとに型が変わる列 (dflt_value) があるので、型の集合は決めない)。 */
function pragmaResult(columns: readonly string[], rows: readonly (readonly PragmaCell[])[]): BoundStatement {
  const schema: OutputColumn[] = columns.map((name) => ({ name, affinity: null, collation: "BINARY", hasCollation: false }));
  const plan: LogicalPlan =
    rows.length === 0
      ? { kind: "empty", schema }
      : { kind: "values", rows: rows.map((r) => r.map((value) => ({ kind: "literal", value }) as const)), schema };
  return { kind: "query", plan };
}

/** PRAGMA の値の節 (数・文字列・引用した名前・語) を文面にする。語は構文解析が大文字にした name ではなく、書いたままの text。 */
function pragmaValueText(node: Node): string {
  switch (node.type) {
    case "string_literal":
      return node.value as string;
    case "identifier":
      return node.name as string;
    case "prefix_op_expr":
      return `${node.operator}${node.expr.text}`;
    default:
      return String(node.text ?? node.name);
  }
}

function pragmaBoolean(node: Node, pragma: string): boolean {
  if (node.type === "number_literal" || node.type === "prefix_op_expr") {
    const n = Number(pragmaValueText(node));
    if (Number.isFinite(n)) return n !== 0;
  }
  const b = BOOLEAN_WORDS.get(asciiFold(pragmaValueText(node)));
  if (b === undefined) throw new UnsupportedError(`PRAGMA ${pragma} = ${pragmaValueText(node)}`);
  return b;
}

/** 列の型の名前 (PRAGMA table_info の type)。 */
function pragmaTypeName(declaredType: string): string {
  const upper = declaredType.toUpperCase();
  return STANDARD_TYPES.has(upper) ? upper : declaredType;
}

/** 正規化済みの既定値を SQL の literal の文面にする (PRAGMA table_info の dflt_value)。既定値がなければ NULL。 */
function defaultValueText(v: SqlValue): SqlValue {
  if (v === null) return sqlNull();
  switch (v.tag) {
    case "int":
      return sqlText(v.value.toString());
    case "real":
      return sqlText(formatSqliteReal(v.value));
    case "text":
      return sqlText(`'${v.value.replaceAll("'", "''")}'`);
    case "blob": {
      let hex = "";
      for (const b of v.value) hex += b.toString(16).padStart(2, "0").toUpperCase();
      return sqlText(`X'${hex}'`);
    }
  }
}

/** 表の列の位置 (cid)。rowid (columnId 0) と見つからない列は -1、式索引の式は -2。 */
function cidOf(table: TableSchema, columnId: number): number {
  if (columnId === EXPR_COLUMN_ID) return columnId;
  return columnId === 0 ? -1 : table.columns.findIndex((c) => c.columnId === columnId);
}

/** 主キーの列 (pk の位置を決める並び)。rowid 表の宣言した主キーは origin "pk" の索引が持つ。 */
function primaryKeyColumns(table: TableSchema): readonly IndexColumnSpec[] {
  if (table.rowidMode === "hidden_rowid") return table.indexes.find((i) => i.origin === "pk")?.keyColumns ?? [];
  return table.pkColumns;
}

interface PragmaIndex {
  readonly name: string;
  readonly unique: boolean;
  readonly origin: "c" | "u" | "pk";
  readonly partial: boolean;
  readonly onConflict?: ConflictAction;
  readonly keyColumns: readonly IndexColumnSpec[];
}

/** WITHOUT ROWID の主キーの自動索引の名前。番号は主キーより先に作った索引の数 + 1 (binder-ddl の自動索引の番号と同じ)。 */
function withoutRowidPkName(table: TableSchema): string {
  return `sqlite_autoindex_${table.name}_${(table.pkConstraintOrder ?? 0) + 1}`;
}

/** 表の public の索引を、作った順に並べる。WITHOUT ROWID の主キーは作った位置 (pkConstraintOrder) に置く。 */
function indexesInCreationOrder(table: TableSchema): PragmaIndex[] {
  const of = (i: IndexSchema): PragmaIndex => ({
    name: i.name,
    unique: i.kind === "unique",
    origin: i.origin === "pk" ? "pk" : i.origin === "unique_constraint" ? "u" : "c",
    partial: i.whereExpr !== undefined,
    onConflict: i.onConflict,
    keyColumns: i.keyColumns,
  });
  const out: (PragmaIndex | null)[] = table.indexes.map((i) => (i.state === "public" ? of(i) : null));
  if (table.rowidMode === "without_rowid") {
    const pk: PragmaIndex = { name: withoutRowidPkName(table), unique: true, origin: "pk", partial: false, onConflict: table.pkOnConflict, keyColumns: table.pkColumns };
    out.splice(Math.min(table.pkConstraintOrder ?? 0, out.length), 0, pk);
  }
  return out.filter((i): i is PragmaIndex => i !== null);
}

/** table_info の行。`extended` (table_xinfo) なら生成列も並べ、最後の列 hidden に 2 (VIRTUAL) か 3 (STORED) を出す。 */
function tableInfoRows(table: TableSchema, extended: boolean): PragmaCell[][] {
  const pk = primaryKeyColumns(table);
  return table.columns.filter((c) => extended || !c.generated).map((c, cid) => {
    const pkPos = pk.findIndex((k) => k.columnId === c.columnId);
    return [
      sqlInt(BigInt(cid)),
      sqlText(c.name),
      sqlText(pragmaTypeName(c.declaredType)),
      sqlInt(c.notNull ? 1n : 0n),
      c.defaultExpr ? sqlText(c.defaultExpr.text) : defaultValueText(c.defaultValue),
      sqlInt(BigInt(pkPos + 1)),
      ...(extended ? [sqlInt(c.generated ? (c.generated.stored ? 3n : 2n) : 0n)] : []),
    ];
  });
}

function indexListRows(table: TableSchema): PragmaCell[][] {
  return constraintListOrder(indexesInCreationOrder(table))
    .map((i, seq) => [sqlInt(BigInt(seq)), sqlText(i.name), sqlInt(i.unique ? 1n : 0n), sqlText(i.origin), sqlInt(i.partial ? 1n : 0n)]);
}

function indexInfoRows(catalog: CatalogSnapshot, name: string): PragmaCell[][] {
  const folded = asciiFold(name);
  for (const table of catalog.tablesById.values()) {
    const hit =
      indexesInCreationOrder(table).find((i) => asciiFold(i.name) === folded) ??
      // WITHOUT ROWID の表の名前は、その主キーの索引を指す (SQLite と同じ)。
      (table.rowidMode === "without_rowid" && asciiFold(table.name) === folded ? { keyColumns: table.pkColumns } : undefined);
    if (!hit) continue;
    return hit.keyColumns.map((k, seqno) => {
      const cid = cidOf(table, k.columnId);
      return [sqlInt(BigInt(seqno)), sqlInt(BigInt(cid)), cid < 0 ? sqlNull() : sqlText(table.columns[cid]!.name)];
    });
  }
  return [];
}

function bindPragma(ast: Node, catalog: CatalogSnapshot): BoundStatement {
  const p = ast.pragma as Node;
  const [nameNode, value]: [Node, Node | undefined] =
    p.type === "pragma_assignment" ? [p.name, p.value] : p.type === "pragma_func_call" ? [p.name, p.args.expr] : [p, undefined];
  // スキーマの名前は main (と、何も持たない temp) だけ。SQLite と同じく、PRAGMA の名前より先に調べる。
  let schemaName: string | undefined;
  let pragmaName: string;
  if (nameNode.type === "member_expr") {
    schemaName = nameNode.object.name as string;
    pragmaName = nameNode.property.name as string;
  } else pragmaName = nameNode.name as string;
  const schema = schemaName === undefined ? "main" : asciiFold(schemaName);
  if (schema !== "main" && schema !== "temp") throw new SqlError(`unknown database ${schemaName}`);
  const pragma = asciiFold(pragmaName);

  if (FOREIGN_KEY_PRAGMAS.has(pragma)) {
    if (value === undefined) return pragmaResult([pragma], [[sqlInt(0n)]]);
    pragmaBoolean(value, pragma);
    return pragmaResult([], []);
  }

  // 引数のない形と temp (表を持たない) は、列だけの空の結果 (SQLite と同じ)。
  const lookup = (columns: readonly string[], rows: (arg: string) => PragmaCell[][]): BoundStatement =>
    pragmaResult(columns, value === undefined || schema === "temp" ? [] : rows(pragmaValueText(value)));
  switch (pragma) {
    case "table_info":
    case "table_xinfo": {
      const extended = pragma === "table_xinfo";
      return lookup(extended ? TABLE_XINFO_COLUMNS : TABLE_INFO_COLUMNS, (name) => {
        const table = catalog.tablesByFoldedName.get(asciiFold(name));
        return table ? tableInfoRows(table, extended) : [];
      });
    }
    case "index_list":
      return lookup(INDEX_LIST_COLUMNS, (name) => {
        const table = catalog.tablesByFoldedName.get(asciiFold(name));
        return table ? indexListRows(table) : [];
      });
    case "index_info":
      return lookup(INDEX_INFO_COLUMNS, (name) => indexInfoRows(catalog, name));
    default:
      throw new UnsupportedError(`PRAGMA ${pragmaName}`);
  }
}
