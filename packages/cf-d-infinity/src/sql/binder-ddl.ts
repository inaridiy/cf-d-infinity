// DDL AST → `CatalogDdlMutation` バインダ (`CREATE/DROP/ALTER TABLE`, `CREATE/DROP INDEX`)。
//
// 規則 4 静的ゲート: TEMP/VIRTUAL TABLE, FOREIGN KEY,
// ON CONFLICT FAIL/ROLLBACK, ALTER DROP/RENAME COLUMN を構文のみで決定的に拒否する。

import type { SortDirection } from "../codec/key";
import type {
  CatalogDdlMutation,
  CatalogSnapshot,
  CheckConstraintSpec,
  ConflictAction,
  DefaultExprSpec,
  FtsTableSpec,
  IndexKind,
  NewColumnSpec,
  NewIndexColumnRef,
  NewKeyColumnRef,
  NewInlineIndexSpec,
  RowidMode,
  TableSchema,
} from "../contracts/phase1";
import { SqlError, UnsupportedError } from "../errors";
import {
  applyAffinity,
  asciiFold,
  sqlBlob,
  sqlInt,
  sqlNull,
  sqlText,
  type Affinity,
  type Collation,
  type SqlValue,
} from "../value";
import {
  BindState,
  bindExpr,
  extractDeclaredType,
  extractKeywords,
  parseCollationName,
  parseConstraintConflict,
  parseDirection,
  parseNumberLiteralText,
  stripCollate,
  unwrapSchemaObject,
  type BindScope,
  type NameRecorder,
} from "./binder-scope";
import { evalExprSync } from "./expr";
import { isBindTimeConstant, someExpr, type BoundExpr } from "./expr-ir";
import { tokenize, unquote, type Token } from "./lexer";
import type { Node } from "./parser";
import { rejectSchemaTable } from "./schema-relations";
import { orderGeneratedColumns } from "../codec/generated";
import { bindRowExpr, type RowExprTable } from "./binder-row-expr";
import { checkHoldsForDefaults } from "./row-expr";
import { foreignKeysOf, foreignKeysOfColumn } from "./foreign-keys";
import { declaredAffinity, fitsStrictType, strictTypeProblem } from "./strict";

/** まだ束縛していない CHECK。列が全て出揃ってから束縛する (後ろの列も参照できる)。 */
interface PendingCheck {
  readonly name?: string;
  readonly node: Node;
  readonly text: string;
}

/** まだ束縛していない生成列の式。 */
interface PendingGenerated {
  readonly node: Node;
  readonly text: string;
  readonly stored: boolean;
}

/** 列の式を、全ての列 `table.columns` が見える所で束縛する。循環は断る。 */
function bindGenerated<C extends NewColumnSpec & { readonly slotIndex: number }>(
  columns: readonly { readonly column: C; readonly pending?: PendingGenerated }[],
  table: RowExprTable,
  names?: NameRecorder,
): (C & NewColumnSpec)[] {
  const bound = columns.map(({ column, pending }) =>
    pending ? { ...column, generated: { ...bindRowExpr(pending.node, pending.text, table, "generated", names), stored: pending.stored } } : column,
  );
  const { loop } = orderGeneratedColumns(bound);
  if (loop) throw new SqlError(`generated column loop on "${loop.name}"`);
  return bound;
}

function pendingCheck(c: Node, name: string | undefined): PendingCheck {
  return { node: c.expr, text: c.span as string, ...(name !== undefined ? { name } : {}) };
}

function bindChecks(pending: readonly PendingCheck[], table: RowExprTable, names?: NameRecorder): CheckConstraintSpec[] {
  return pending.map((c) => ({
    ...bindRowExpr(c.node, c.text, table, "check", names),
    ...(c.name !== undefined ? { name: c.name } : {}),
  }));
}

/** 制約の節から `CONSTRAINT <名前>` の名前を取り出す。 */
function constraintName(rawC: Node): string | undefined {
  return rawC.type === "constraint" ? (rawC.name?.name.name as string | undefined) : undefined;
}

const GENERATED_PRIMARY_KEY = "generated columns cannot be part of the PRIMARY KEY";

function bindColumnDefinition(colNode: Node, strict: boolean): {
  spec: NewColumnSpec;
  isPrimaryKey: boolean;
  pkDir: SortDirection;
  isAutoIncrement: boolean;
  pkOnConflict?: ConflictAction;
  /** 列に書いた UNIQUE ごとの ON CONFLICT 句。 */
  uniques: readonly (ConflictAction | undefined)[];
  isExactIntegerType: boolean;
  checks: readonly PendingCheck[];
  generated?: PendingGenerated;
} {
  const name = colNode.name.name as string;
  const { declaredType, hasParams } = extractDeclaredType(colNode.dataType);
  const affinity = declaredAffinity(declaredType, strict);
  const isExactIntegerType = !hasParams && asciiFold(declaredType) === "integer";

  let collation: Collation = "BINARY";
  let notNull = false;
  let defaultValue: SqlValue = null;
  let defaultExpr: DefaultExprSpec | undefined;
  let defaultText: string | undefined;
  let isPrimaryKey = false;
  let pkDir: SortDirection = "ASC";
  let isAutoIncrement = false;
  let pkOnConflict: ConflictAction | undefined;
  let notNullConflict: ConflictAction | undefined;
  const uniques: (ConflictAction | undefined)[] = [];
  let hasDefault = false;
  let generated: PendingGenerated | undefined;
  const checks: PendingCheck[] = [];
  // SQLite は列の中で最後に書かれた CONSTRAINT の名前を、次の名前が来るまで後ろの制約にも使う。
  let currentName: string | undefined;

  for (const rawC of colNode.constraints as Node[]) {
    const c = rawC.type === "constraint" ? rawC.constraint : rawC;
    currentName = constraintName(rawC) ?? currentName;
    switch (c.type) {
      case "constraint_not_null":
        notNullConflict = parseConstraintConflict(c.clauses);
        notNull = true;
        break;
      case "constraint_null":
        break;
      case "constraint_collate":
        collation = parseCollationName(c.collation.name);
        break;
      case "constraint_primary_key":
        pkOnConflict = parseConstraintConflict(c.clauses);
        isPrimaryKey = true;
        pkDir = parseDirection(c.direction);
        break;
      case "constraint_auto_increment":
        isAutoIncrement = true;
        break;
      case "constraint_unique":
        uniques.push(parseConstraintConflict(c.clauses));
        break;
      case "constraint_default": {
        if (generated) throw new SqlError("cannot use DEFAULT on a generated column");
        hasDefault = true;
        const exprNode = c.expr.type === "paren_expr" ? c.expr.expr : c.expr;
        // DEFAULT を 2 度書けば、後が勝つ (SQLite と同じ)。
        defaultText = c.span as string;
        defaultExpr = bindTimeDefault(exprNode, defaultText);
        defaultValue = defaultExpr ? null : evalConstantDefault(exprNode, affinity);
        break;
      }
      case "constraint_generated":
        if (hasDefault || generated) throw new SqlError(`error in generated column "${name}"`);
        generated = { node: c.expr, text: c.span as string, stored: (c.storageKw ? extractKeywords(c.storageKw)[0] : undefined) === "STORED" };
        break;
      case "constraint_check":
        checks.push(pendingCheck(c, currentName));
        break;
      case "references_specification":
        // 覚えるだけの宣言 (foreign-keys.ts)。文面に残り、形は foreignKeysOf が見る。
        break;
      default:
        throw new UnsupportedError(`column constraint "${c.type}"`);
    }
  }

  if (generated && isPrimaryKey) throw new SqlError(GENERATED_PRIMARY_KEY);
  return {
    ...(generated ? { generated } : {}),
    spec: {
      name,
      declaredType,
      affinity,
      collation,
      notNull,
      defaultValue,
      ...(defaultExpr ? { defaultExpr } : {}),
      ...(notNullConflict ? { notNullConflict } : {}),
      ...(defaultText !== undefined ? { defaultText } : {}),
    },
    isPrimaryKey,
    pkOnConflict,
    pkDir,
    isAutoIncrement,
    uniques,
    isExactIntegerType,
    checks,
  };
}

/**
 * 列の DEFAULT 定数式を評価し、列の親和性を適用した正規化値を返す。
 * SQLite は短い (列追加前の) 行の既定値にも親和性を適用して読むため (`INTEGER DEFAULT '42'` は INTEGER 42)、
 * カタログの `defaultValue` は常に親和性適用済みとし、ADD COLUMN の旧行補完・索引バックフィル・INSERT で同じ値を使う。
 */
function evalConstantDefault(exprNode: Node, affinity: Affinity): SqlValue {
  return applyAffinity(evalConstantDefaultRaw(exprNode), affinity);
}

function evalConstantDefaultRaw(exprNode: Node): SqlValue {
  if (exprNode.type === "null_literal") return sqlNull();
  if (exprNode.type === "boolean_literal") return sqlInt(exprNode.value ? 1n : 0n);
  if (exprNode.type === "string_literal") return sqlText(exprNode.value);
  if (exprNode.type === "blob_literal") return sqlBlob(new Uint8Array(exprNode.value));
  if (exprNode.type === "number_literal") return parseNumberLiteralText(exprNode.text, false);
  if (
    exprNode.type === "prefix_op_expr" &&
    (exprNode.operator === "-" || exprNode.operator === "+") &&
    exprNode.expr.type === "number_literal"
  ) {
    return parseNumberLiteralText(exprNode.expr.text, exprNode.operator === "-");
  }
  if (exprNode.type === "identifier") {
    return sqlText(exprNode.name);
  }
  return evalExprSync(bindDefaultExpr(exprNode), []);
}

/** 列も表も見えない所で DEFAULT の式を束縛する。引数 (`?`) は、後の INSERT の引数を読まないように断る (SQLite も断る)。 */
function bindDefaultExpr(exprNode: Node): BoundExpr {
  const emptyScope: BindScope = { columns: [], rowidSources: [], outerScopes: [] };
  const emptyCatalog: CatalogSnapshot = {
    schemaEpoch: 0,
    tablesById: new Map(),
    tablesByFoldedName: new Map(),
  };
  const expr = bindExpr(exprNode, emptyScope, new BindState(emptyCatalog), { allowAgg: false });
  if (someExpr(expr, (e) => e.kind === "param")) throw new SqlError("default value of column is not constant");
  return expr;
}

/** 日時関数を含む DEFAULT は、値にせず式のまま持つ。含まなければ undefined (定数として扱う)。 */
function bindTimeDefault(exprNode: Node, text: string): DefaultExprSpec | undefined {
  if (exprNode.type === "identifier" || exprNode.type.endsWith("_literal")) return undefined;
  const expr = bindDefaultExpr(exprNode);
  return isBindTimeConstant(expr) ? undefined : { expr, text };
}

/** SQLite と同じく `sqlite_` で始まる表・索引名 (ASCII 大文字小文字無視) は内部用として拒否する。 */
export function rejectReservedName(name: string): void {
  if (asciiFold(name).startsWith("sqlite_")) {
    throw new SqlError(`object name reserved for internal use: ${name}`);
  }
}

/** 索引の項が列を指すなら、その名前。SQLite では、文字列だけの項も列の名前として読む。 */
function indexedColumnName(expr: Node): string | undefined {
  return expr.type === "identifier" ? expr.name : expr.type === "string_literal" ? expr.value : undefined;
}

/** 列を直に指す字句 (キーの列の名前) を控える所。ALTER TABLE の改名だけが渡す。 */
type NoteColumn = ((id: Node, columnName: string) => void) | undefined;

function noteColumnsOf(table: TableSchema, names: NameRecorder): NoteColumn {
  const ids = new Map(table.columns.map((c) => [asciiFold(c.name), c.columnId]));
  return (id, columnName) => names.column(id, { tableId: table.tableId, columnId: ids.get(asciiFold(columnName))!, named: true });
}

/** 主キーと UNIQUE 制約の 1 列。 */
function parseKeyColumnSpec(idxSpec: Node, colMap: ReadonlyMap<string, NewColumnSpec>, note: NoteColumn): NewKeyColumnRef {
  const { expr, collation } = stripCollate(idxSpec.expr);
  const name = indexedColumnName(expr);
  if (name === undefined) {
    if (expr.type === "member_expr") throw new SqlError('the "." operator prohibited in index expressions');
    throw new SqlError("expressions prohibited in PRIMARY KEY and UNIQUE constraints");
  }
  const col = colMap.get(asciiFold(name));
  if (!col) throw new SqlError(`no such column: ${name}`);
  note?.(expr, col.name);
  return { columnName: col.name, dir: parseDirection(idxSpec.direction), collation: collation ?? col.collation };
}

/**
 * CREATE INDEX の 1 列。列の名前でなければ式として束縛する。外側の COLLATE は索引の照合順序になり、式の値は変えない。
 * 式の照合順序は、中の列に依らず BINARY が既定である (sqlite3CreateIndex)。
 */
function parseIndexColumnSpec(
  idxSpec: Node,
  colMap: ReadonlyMap<string, NewColumnSpec>,
  table: TableSchema,
  names: NameRecorder | undefined,
): NewIndexColumnRef {
  const { expr, collation } = stripCollate(idxSpec.expr);
  const name = indexedColumnName(expr);
  if (name !== undefined && (expr.type === "string_literal" || colMap.has(asciiFold(name)))) 
    return parseKeyColumnSpec(idxSpec, colMap, names && noteColumnsOf(table, names));
  return {
    dir: parseDirection(idxSpec.direction),
    collation: collation ?? "BINARY",
    expr: bindRowExpr(expr, idxSpec.span as string, table, "index_expr", names),
  };
}

function tokenValue(t: Token): string {
  return t.kind === "quoted" || t.kind === "string" ? unquote(t.text) : t.text;
}

function parseFts5TokenizerOption(rawTokens: readonly Token[]): {
  tokenizer: "unicode61" | "trigram";
  removeDiacritics?: 0 | 1;
  caseSensitive?: 0 | 1;
} {
  if (rawTokens.length === 0) throw new SqlError("fts5: empty tokenize option");
  const args: string[] = [];
  if (rawTokens.length === 1 && (rawTokens[0]!.kind === "string" || rawTokens[0]!.kind === "quoted")) {
    const inner = tokenize(unquote(rawTokens[0]!.text)).filter((t) => t.kind !== "eof");
    for (const t of inner) {
      if (t.kind === "op") throw new UnsupportedError(`fts5 tokenize syntax "${t.text}"`);
      args.push(tokenValue(t));
    }
  } else {
    for (const t of rawTokens) {
      if (t.kind === "op") throw new UnsupportedError(`fts5 tokenize syntax "${t.text}"`);
      args.push(tokenValue(t));
    }
  }
  if (args.length === 0) throw new SqlError("fts5: empty tokenize option");
  const tokName = asciiFold(args[0]!);
  if (tokName === "unicode61") {
    let removeDiacritics: 0 | 1 = 1;
    for (let i = 1; i < args.length; i += 2) {
      const key = asciiFold(args[i]!);
      const val = args[i + 1];
      if (key === "remove_diacritics") {
        if (val === "0" || val === "1") {
          removeDiacritics = val === "0" ? 0 : 1;
        } else {
          throw new UnsupportedError(`fts5 unicode61 remove_diacritics "${val ?? ""}"`);
        }
      } else {
        throw new UnsupportedError(`fts5 unicode61 option "${args[i]}"`);
      }
    }
    return { tokenizer: "unicode61", removeDiacritics };
  }
  if (tokName === "trigram") {
    let caseSensitive: 0 | 1 = 0;
    for (let i = 1; i < args.length; i += 2) {
      const key = asciiFold(args[i]!);
      const val = args[i + 1];
      if (key === "case_sensitive") {
        if (val === "0" || val === "1") {
          caseSensitive = val === "0" ? 0 : 1;
        } else {
          throw new UnsupportedError(`fts5 trigram case_sensitive "${val ?? ""}"`);
        }
      } else {
        throw new UnsupportedError(`fts5 trigram option "${args[i]}"`);
      }
    }
    return { tokenizer: "trigram", caseSensitive };
  }
  throw new UnsupportedError(`fts5 tokenizer "${args[0]}"`);
}

function bindCreateVirtualTable(stmt: Node): CreateOf<"create_table"> {
  const { name } = unwrapSchemaObject(stmt.name);
  rejectReservedName(name);
  const ifNotExists = Boolean(stmt.ifNotExistsKw);
  const clauses = (stmt.clauses ?? []) as Node[];
  if (clauses.length !== 1 || clauses[0]!.type !== "create_table_using_clause") {
    throw new UnsupportedError("CREATE VIRTUAL TABLE without USING clause");
  }
  const mod = clauses[0]!.module as Node;
  let modName: string;
  let rawText = "";
  if (mod.type === "func_call") {
    modName = String(mod.name?.name ?? "");
    rawText = typeof mod.args?.expr?.text === "string" ? mod.args.expr.text : "";
  } else if (mod.type === "identifier") {
    modName = String(mod.name ?? "");
  } else {
    throw new UnsupportedError(`virtual table module "${mod.type}"`);
  }
  if (asciiFold(modName) !== "fts5") {
    throw new UnsupportedError(`CREATE VIRTUAL TABLE USING ${modName}`);
  }

  const allTokens = tokenize(rawText).filter((t) => t.kind !== "eof");
  if (allTokens.length === 0) {
    throw new SqlError(`vtable constructor failed: ${name}`);
  }
  const segments: Token[][] = [];
  let cur: Token[] = [];
  let depth = 0;
  for (const t of allTokens) {
    if (t.kind === "op" && t.text === "(") depth++;
    else if (t.kind === "op" && t.text === ")") depth = Math.max(0, depth - 1);
    if (depth === 0 && t.kind === "op" && t.text === ",") {
      if (cur.length === 0) throw new SqlError(`vtable constructor failed: ${name}`);
      segments.push(cur);
      cur = [];
      continue;
    }
    cur.push(t);
  }
  if (cur.length === 0) throw new SqlError(`vtable constructor failed: ${name}`);
  segments.push(cur);

  const foldedTable = asciiFold(name);
  const seenCols = new Set<string>();
  const columns: NewColumnSpec[] = [];
  const indexedColumns: boolean[] = [];
  let tokSpec: ReturnType<typeof parseFts5TokenizerOption> = { tokenizer: "unicode61", removeDiacritics: 1 };
  let seenTokenize = false;

  for (const seg of segments) {
    const eqIdx = seg.findIndex((t) => t.kind === "op" && t.text === "=");
    if (eqIdx >= 0) {
      if (eqIdx !== 1 || (seg[0]!.kind !== "word" && seg[0]!.kind !== "quoted" && seg[0]!.kind !== "string")) {
        throw new SqlError(`vtable constructor failed: ${name}`);
      }
      const optKey = asciiFold(tokenValue(seg[0]!));
      if (optKey !== "tokenize") {
        throw new UnsupportedError(`fts5 option "${tokenValue(seg[0]!)}"`);
      }
      if (seenTokenize) {
        throw new SqlError(`vtable constructor failed: ${name}`);
      }
      seenTokenize = true;
      tokSpec = parseFts5TokenizerOption(seg.slice(2));
      continue;
    }
    const first = seg[0]!;
    if (first.kind !== "word" && first.kind !== "quoted" && first.kind !== "string") {
      throw new SqlError(`vtable constructor failed: ${name}`);
    }
    const colName = tokenValue(first);
    const foldedCol = asciiFold(colName);
    if (foldedCol === "rank" || foldedCol === "rowid") {
      throw new SqlError(`reserved fts5 column name: ${colName}`);
    }
    if (foldedCol === foldedTable || seenCols.has(foldedCol)) {
      throw new SqlError(`vtable constructor failed: ${name}`);
    }
    let indexed = true;
    if (seg.length === 2 && seg[1]!.kind === "word" && seg[1]!.upper === "UNINDEXED") {
      indexed = false;
    } else if (seg.length > 1) {
      throw new UnsupportedError(`fts5 column option "${seg.slice(1).map((t) => t.text).join(" ")}"`);
    }
    seenCols.add(foldedCol);
    indexedColumns.push(indexed);
    // SQLite の FTS5 列は PRAGMA table_info で type='' / notnull=0 / dflt_value=NULL / pk=0 (NONE/BLOB 親和性)。
    columns.push({
      name: colName,
      declaredType: "",
      affinity: "BLOB",
      collation: "BINARY",
      notNull: false,
      defaultValue: null,
    });
  }

  if (columns.length === 0) {
    throw new SqlError(`vtable constructor failed: ${name}`);
  }
  const fts: FtsTableSpec = { ...tokSpec, indexedColumns };
  return {
    kind: "create_table",
    name,
    ifNotExists,
    rowidMode: "hidden_rowid",
    columns,
    pkColumns: [],
    uniqueIndexes: [],
    fts,
    sql: stmt.schemaSql as string,
  };
}

type CreateOf<K extends "create_table" | "create_index"> = Extract<CatalogDdlMutation, { readonly kind: K }>;

/**
 * existing は、既にある表の文面 (ALTER TABLE が書き換えたもの) を調べ直すときだけ渡す。式をその表の物理の位置に束縛し、文面の
 * 中の列の名前を names に控える。
 */
export function bindCreateTable(
  stmt: Node,
  existing?: { readonly table: TableSchema; readonly names: NameRecorder },
): CreateOf<"create_table"> {
  const note = existing && noteColumnsOf(existing.table, existing.names);
  if (stmt.kind) {
    const kw = String(stmt.kind.kindKw?.name ?? "").toUpperCase();
    if (kw === "VIRTUAL") {
      return bindCreateVirtualTable(stmt);
    }
    throw new UnsupportedError(`CREATE ${kw} TABLE`);
  }
  if (stmt.clauses && stmt.clauses.length > 0) {
    throw new UnsupportedError("CREATE TABLE AS SELECT / USING");
  }
  const { name } = unwrapSchemaObject(stmt.name);
  rejectReservedName(name);
  const ifNotExists = Boolean(stmt.ifNotExistsKw);

  let withoutRowid = false;
  let strict = false;
  if (stmt.options) {
    for (const opt of stmt.options.items as Node[]) {
      // 他の指定は、構文解析が断る。
      if (extractKeywords(opt.name)[0] === "STRICT") strict = true;
      else withoutRowid = true;
    }
  }

  const elements = stmt.columns.expr.items as Node[];
  const parsedCols: ReturnType<typeof bindColumnDefinition>[] = [];
  const colMap = new Map<string, NewColumnSpec>();
  const colMetaMap = new Map<string, ReturnType<typeof bindColumnDefinition>>();
  const tableConstraints: Node[] = [];

  for (const el of elements) {
    if (el.type === "column_definition") {
      const parsed = bindColumnDefinition(el, strict);
      const folded = asciiFold(parsed.spec.name);
      if (colMap.has(folded)) {
        throw new SqlError(`duplicate column name: ${parsed.spec.name}`);
      }
      parsedCols.push(parsed);
      colMap.set(folded, parsed.spec);
      note?.(el.name, parsed.spec.name);
      colMetaMap.set(folded, parsed);
    } else {
      tableConstraints.push(el);
    }
  }

  if (parsedCols.length === 0) {
    throw new SqlError(`table "${name}" must have at least one column`);
  }

  // 制約は SQLite が自動索引を作る順 (列定義の制約を列順に、続けて表制約を宣言順に) で並べる。
  // SQLite は一意性の検査をこの作成順の逆順で行い、UPSERT・エラー表示・OR REPLACE の対象がそれに従うため、
  // `uniqueIndexes` の並びはこの作成順をそのまま保つ (主キーの位置は "pk" で印を付け、後で索引か d/ キーに決める)。
  type PendingConstraint = { readonly kind: "pk" | "unique"; readonly columns: readonly NewKeyColumnRef[]; readonly onConflict?: ConflictAction };
  const pending: PendingConstraint[] = [];
  let declaredPk: NewKeyColumnRef[] | null = null;
  let pkAutoIncrement = false;
  // 主キーを列制約で宣言したか (表制約 `PRIMARY KEY (...)` なら false)。WITHOUT ROWID の主キー作成順に効く。
  let pkAtColumn = false;
  // 列の CHECK が先で、表の CHECK が後 (宣言の順)。ON CONFLICT 句は、SQLite と同じく読んで捨てる。
  const pendingChecks: PendingCheck[] = parsedCols.flatMap((pc) => pc.checks);

  for (const pc of parsedCols) {
    if (pc.isPrimaryKey) {
      if (declaredPk !== null) {
        throw new SqlError(`table "${name}" has more than one primary key`);
      }
      declaredPk = [
        {
          columnName: pc.spec.name,
          dir: pc.pkDir,
          collation: pc.spec.collation,
        },
      ];
      pkAutoIncrement = pc.isAutoIncrement;
      pkAtColumn = true;
      pending.push({ kind: "pk", columns: declaredPk, onConflict: pc.pkOnConflict });
    } else if (pc.isAutoIncrement) {
      throw new SqlError("AUTOINCREMENT is only allowed on an INTEGER PRIMARY KEY");
    }
    for (const onConflict of pc.uniques)
      pending.push({ kind: "unique", columns: [{ columnName: pc.spec.name, dir: "ASC", collation: pc.spec.collation }], onConflict });
  }

  for (const rawC of tableConstraints) {
    const c = rawC.type === "constraint" ? rawC.constraint : rawC;
    switch (c.type) {
      case "constraint_primary_key": {
        const onConflict = parseConstraintConflict(c.clauses);
        if (declaredPk !== null) {
          throw new SqlError(`table "${name}" has more than one primary key`);
        }
        const items = c.columns.expr.items as Node[];
        declaredPk = items.map((it) => parseKeyColumnSpec(it, colMap, note));
        if (declaredPk.some((k) => colMetaMap.get(asciiFold(k.columnName))!.generated)) throw new SqlError(GENERATED_PRIMARY_KEY);
        pending.push({ kind: "pk", columns: declaredPk, onConflict });
        break;
      }
      case "constraint_unique": {
        const items = c.columns.expr.items as Node[];
        const columns = items.map((it) => parseKeyColumnSpec(it, colMap, note));
        pending.push({ kind: "unique", columns, onConflict: parseConstraintConflict(c.clauses) });
        break;
      }
      case "constraint_check":
        pendingChecks.push(pendingCheck(c, constraintName(rawC)));
        break;
      case "constraint_name":
        break;
      case "constraint_foreign_key":
        break;
      default:
        throw new UnsupportedError(`table constraint "${c.type}"`);
    }
  }

  foreignKeysOf(stmt);

  if (strict) {
    for (const { spec } of parsedCols) {
      const problem = strictTypeProblem(name, spec);
      if (problem) throw new SqlError(problem);
    }
  }

  let rowidMode: RowidMode;
  let pkColumns: NewKeyColumnRef[] = [];

  if (withoutRowid) {
    if (!declaredPk || declaredPk.length === 0) {
      throw new SqlError(`PRIMARY KEY missing on table ${name}`);
    }
    if (pkAutoIncrement) {
      throw new SqlError("AUTOINCREMENT not allowed on WITHOUT ROWID tables");
    }
    rowidMode = "without_rowid";
    pkColumns = declaredPk;
  } else if (declaredPk && declaredPk.length === 1) {
    const pkCol = declaredPk[0]!;
    const meta = colMetaMap.get(asciiFold(pkCol.columnName))!;
    if (meta.isExactIntegerType && pkCol.dir === "ASC") {
      rowidMode = "ipk";
      pkColumns = [{ columnName: pkCol.columnName, dir: "ASC", collation: "BINARY" }];
    } else {
      if (pkAutoIncrement) {
        throw new SqlError("AUTOINCREMENT is only allowed on an INTEGER PRIMARY KEY");
      }
      rowidMode = "hidden_rowid";
    }
  } else {
    rowidMode = "hidden_rowid";
  }

  // 自動索引名は SQLite と同じく作成順の通し番号 (INTEGER PRIMARY KEY は索引を作らないので番号を使わない)。
  // WITHOUT ROWID の主キーは d/ キーそのものなので索引は作らないが、SQLite と名前を揃えるため番号は使う。
  const ipkFolded = rowidMode === "ipk" ? asciiFold(pkColumns[0]!.columnName) : undefined;
  const uniqueIndexes: NewInlineIndexSpec[] = [];
  // WITHOUT ROWID の主キーが作成順で何番目か (`TableSchema.pkConstraintOrder`)。SQLite は主キーを宣言位置で索引に
  // するが、単一列で型がちょうど INTEGER の主キー (列制約なら DESC 以外、表制約なら向きを問わない。rowid 表で
  // INTEGER PRIMARY KEY になる形) は宣言時には rowid 別名として扱い、表の定義を閉じるときに索引にするため、
  // 全ての UNIQUE の後に作られる。
  let pkConstraintOrder: number | undefined;
  // 定義を閉じるときに索引にする WITHOUT ROWID の主キー。SQLite は自動索引の番号もそのとき (全ての UNIQUE の後) に振るので、
  // 宣言の位置では番号を使わない (`k INTEGER PRIMARY KEY, u UNIQUE` の u は sqlite_autoindex_<表>_1)。
  let pkDeferred = false;
  if (rowidMode === "without_rowid") {
    const pk0 = pkColumns[0]!;
    pkDeferred =
      pkColumns.length === 1 &&
      colMetaMap.get(asciiFold(pk0.columnName))!.isExactIntegerType &&
      (!pkAtColumn || pk0.dir === "ASC");
  }
  // 同じ列と照合順序の UNIQUE と主キーは 1 つの索引になり、番号も使わない (sqlite3CreateIndex)。ON CONFLICT 句は書いた方が勝ち、
  // 違う句を書けば誤りになる。
  const made: { pk: boolean; readonly columns: readonly NewKeyColumnRef[]; onConflict?: ConflictAction }[] = [];
  const pkClause = pending.find((pc) => pc.kind === "pk")?.onConflict;
  const inOrder = pkDeferred ? [...pending.filter((pc) => pc.kind === "unique"), ...pending.filter((pc) => pc.kind === "pk")] : pending;
  for (const { kind, columns, onConflict } of inOrder) {
    if (rowidMode === "ipk") {
      if (kind === "pk") continue;
      // INTEGER PRIMARY KEY 列単独の UNIQUE は d/ キーと同じ制約なので索引を作らない。ON CONFLICT 句があれば、検査の順が違うので作る。
      const sameAsPk = columns.length === 1 && asciiFold(columns[0]!.columnName) === ipkFolded;
      if (sameAsPk && !onConflict && !pkClause) continue;
    }
    const same = made.find(
      (m) =>
        m.columns.length === columns.length &&
        m.columns.every((c, i) => asciiFold(c.columnName) === asciiFold(columns[i]!.columnName) && c.collation === columns[i]!.collation),
    );
    if (!same) {
      made.push({ pk: kind === "pk", columns, onConflict });
      continue;
    }
    if (same.onConflict && onConflict && same.onConflict !== onConflict) throw new SqlError("conflicting ON CONFLICT clauses specified");
    same.onConflict ??= onConflict;
    same.pk ||= kind === "pk";
  }
  // WITHOUT ROWID の主キーは d/ キーそのものなので索引は作らないが、作成順の位置は覚え、番号も使う。
  const pkMade = made.findIndex((m) => m.pk);
  if (rowidMode === "without_rowid") pkConstraintOrder = pkMade;
  const pkOnConflict = rowidMode === "ipk" ? pkClause : made[pkMade]?.onConflict;
  // ABORT は既定と同じなので、カタログには書かない。
  const stored = <K extends string>(action: ConflictAction | undefined, key: K) =>
    (action && action !== "ABORT" ? { [key]: action } : {}) as { readonly [P in K]?: ConflictAction };
  made.forEach((m, i) => {
    if (m.pk && rowidMode === "without_rowid") return;
    const origin = m.pk ? "pk" : "unique_constraint";
    uniqueIndexes.push({ name: `sqlite_autoindex_${name}_${i + 1}`, kind: "unique", origin, columns: m.columns, ...stored(m.onConflict, "onConflict") });
  });

  // STRICT 表では、rowid でない主キーの列も NOT NULL になる。
  const pkFoldedSet = new Set(
    rowidMode === "without_rowid" || (strict && rowidMode === "hidden_rowid") ? declaredPk?.map((c) => asciiFold(c.columnName)) : [],
  );
  const finalColumns: NewColumnSpec[] = parsedCols.map((pc) => {
    if (pkFoldedSet.has(asciiFold(pc.spec.name)) && !pc.spec.notNull) {
      return { ...pc.spec, notNull: true };
    }
    return pc.spec;
  });

  // 物理スロットの割り当ては MetaDO (`mutate` の create_table) と同じ: 隠し rowid があれば先頭がそれで、後は宣言の順。
  const firstSlot = rowidMode === "hidden_rowid" ? 1 : 0;
  const slotOf = (columnName: string) =>
    firstSlot + finalColumns.findIndex((c) => asciiFold(c.name) === asciiFold(columnName));
  // 既にある表の文面なら、列の番号と位置はその表のもの (DROP COLUMN の後は、宣言の順と物理の位置がずれる)。
  const placed = finalColumns.map((c, i) => {
    const at = existing?.table.columns[i];
    return { ...c, slotIndex: firstSlot + i, ...(at && { columnId: at.columnId, slotIndex: at.slotIndex }) };
  });
  const rowTable: RowExprTable = {
    ...existing?.table,
    name,
    rowidMode,
    columns: placed,
    pkColumns: existing?.table.pkColumns ?? pkColumns.map((c) => ({ slotIndex: slotOf(c.columnName) })),
  };
  const checks = bindChecks(pendingChecks, rowTable, existing?.names);
  const columns = bindGenerated(placed.map((column, i) => ({ column, pending: parsedCols[i]!.generated })), rowTable, existing?.names).map(
    ({ slotIndex: _, ...spec }) => spec,
  );
  if (columns.every((c) => c.generated)) throw new SqlError("must have at least one non-generated column");

  return {
    kind: "create_table",
    name,
    ifNotExists,
    rowidMode,
    columns,
    pkColumns,
    uniqueIndexes,
    ...(pkConstraintOrder !== undefined ? { pkConstraintOrder } : {}),
    sql: stmt.schemaSql as string,
    ...(checks.length > 0 ? { checks } : {}),
    ...(rowidMode !== "hidden_rowid" ? stored(pkOnConflict, "pkOnConflict") : {}),
    ...(strict ? { strict } : {}),
  };
}

/** names を渡せば、文面の中の列の名前を控える (ALTER TABLE の改名が使う)。 */
export function bindCreateIndex(stmt: Node, catalog: CatalogSnapshot, names?: NameRecorder): CreateOf<"create_index"> {
  const clauses = (stmt.clauses ?? []) as Node[];
  let whereNode: Node | undefined;
  for (const cl of clauses) {
    if (cl.type === "where_clause" && !whereNode) {
      whereNode = cl;
    } else {
      throw new UnsupportedError(`CREATE INDEX clause "${cl.type}"`);
    }
  }
  const { name } = unwrapSchemaObject(stmt.name);
  rejectReservedName(name);
  const tableName = stmt.table.name as string;
  const ifNotExists = Boolean(stmt.ifNotExistsKw);
  const isUnique = Boolean(stmt.indexTypeKw);

  rejectSchemaTable(tableName, "indexed");
  if (catalog.viewsByFoldedName?.has(asciiFold(tableName))) throw new SqlError("views may not be indexed");
  const table = catalog.tablesByFoldedName.get(asciiFold(tableName));
  if (!table) {
    throw new SqlError(`no such table: main.${tableName}`);
  }
  if (table.fts) {
    throw new SqlError("virtual tables may not be indexed");
  }

  const colMap = new Map<string, NewColumnSpec>();
  for (const col of table.columns) {
    colMap.set(asciiFold(col.name), {
      name: col.name,
      declaredType: col.declaredType,
      affinity: col.affinity,
      collation: col.collation,
      notNull: col.notNull,
      defaultValue: col.defaultValue,
    });
  }

  const items = stmt.columns.expr.items as Node[];
  const cols = items.map((it) => parseIndexColumnSpec(it, colMap, table, names));
  if (cols.length === 0) {
    throw new SqlError("index must specify at least one column");
  }

  let kind_: IndexKind;
  if (isUnique) {
    kind_ = "unique";
  } else if (whereNode) {
    // 非一意の部分索引は主キー先頭列なし (`WHERE status = 'failed'` 等) でも該当行だけを
    // 走査できるよう `g/` (global) へ置く (`local` だと `d/` 全行と交互配置され全表走査になる)。
    kind_ = "global";
  } else {
    const firstIdxCol = cols[0]!;
    const tableCol = table.columns.find((c) => c.name === firstIdxCol.columnName);
    const pk0 = table.pkColumns[0];
    if (
      table.rowidMode !== "hidden_rowid" &&
      pk0 !== undefined &&
      tableCol !== undefined &&
      pk0.columnId === tableCol.columnId &&
      pk0.collation === firstIdxCol.collation
    ) {
      kind_ = "local";
    } else {
      kind_ = "global";
    }
  }

  const where = whereNode ? bindRowExpr(whereNode.expr, whereNode.span as string, table, "partial_index", names) : undefined;

  return {
    kind: "create_index",
    name,
    tableName: table.name,
    tableId: table.tableId,
    ifNotExists,
    kind_,
    columns: cols,
    ...(where !== undefined ? { whereExpr: where.expr, whereText: where.text } : {}),
    sql: stmt.schemaSql as string,
  };
}

/**
 * ADD COLUMN の列と、その行に束縛する式 (CHECK と生成列)。SQLite は、既にある行がその列を持てるかも確かめる。
 * - 新しい列だけに依る CHECK なら、どの行でも値は DEFAULT で同じなので、行を読まずに 1 度の評価で決まる。満たさなければ、表が
 *   空のときだけ足せる
 * - 他の列にも依る CHECK と、生成列の NOT NULL は、行を読んで確かめる
 */
function bindAddedColumn(
  { spec, checks: pending, generated }: ReturnType<typeof bindColumnDefinition>,
  tableName: string,
  catalog: CatalogSnapshot,
): Pick<Extract<CatalogDdlMutation, { kind: "add_column" }>, "column" | "boundTo" | "checks" | "verifyRows" | "requireEmpty"> {
  // 既にある行に入れる値がない列は、SQLite と同じく、表が空のときだけ足せる。
  let requireEmpty: string | undefined;
  if (spec.notNull && spec.defaultValue === null && !spec.defaultExpr && !generated) requireEmpty = "Cannot add a NOT NULL column with default value NULL";
  else if (spec.defaultExpr) requireEmpty = "Cannot add a column with non-constant default";
  else if (generated?.stored) requireEmpty = "cannot add a STORED column";
  const target = catalog.tablesByFoldedName.get(asciiFold(tableName));
  if (target?.strict) {
    const problem = strictTypeProblem(target.name, spec);
    if (problem) throw new SqlError(`error in table ${target.name} after add column: ${problem}`);
    if (!fitsStrictType(spec.declaredType, spec.defaultValue)) requireEmpty ??= "type mismatch on DEFAULT";
  }
  if (pending.length === 0 && !generated && requireEmpty === undefined) return { column: spec };
  if (catalog.viewsByFoldedName?.has(asciiFold(tableName))) throw new SqlError("Cannot add a column to a view");
  const table = catalog.tablesByFoldedName.get(asciiFold(tableName));
  if (!table) throw new SqlError(`no such table: ${tableName}`);
  const slotIndex = table.physicalSlots.length;
  const added = { ...spec, slotIndex };
  const rowTable: RowExprTable = { ...table, columns: [...table.columns, added] };
  const checks = bindChecks(pending, rowTable);
  const { slotIndex: _, ...column } = bindGenerated<NewColumnSpec & { slotIndex: number }>(
    [...table.columns.map((column) => ({ column })), { column: added, pending: generated }],
    rowTable,
  ).at(-1)!;
  let verifyRows = generated !== undefined && (spec.notNull || table.strict === true);
  for (const check of checks) {
    const verdict = checkHoldsForDefaults(check, new Map(generated ? [] : [[slotIndex, spec.defaultValue]]));
    if (verdict === false) requireEmpty ??= "CHECK constraint failed";
    if (verdict === "depends_on_row") verifyRows = true;
  }
  return {
    column,
    boundTo: { tableId: table.tableId, slotCount: slotIndex },
    ...(checks.length > 0 ? { checks } : {}),
    ...(verifyRows || requireEmpty !== undefined ? { verifyRows: true } : {}),
    ...(requireEmpty !== undefined ? { requireEmpty } : {}),
  };
}

export function bindAlterTable(stmt: Node, catalog: CatalogSnapshot): CatalogDdlMutation {
  const { name: tableName } = unwrapSchemaObject(stmt.table);
  rejectSchemaTable(tableName, "altered");
  const action = stmt.actions.items[0] as Node;
  switch (action.type) {
    case "alter_action_rename":
      rejectReservedName(action.newName.name as string);
      return {
        kind: "rename_table",
        oldName: tableName,
        newName: action.newName.name as string,
      };
    case "alter_action_add_column": {
      const strict = catalog.tablesByFoldedName.get(asciiFold(tableName))?.strict === true;
      const parsed = bindColumnDefinition(action.column, strict);
      foreignKeysOfColumn(action.column);
      if (parsed.isPrimaryKey) {
        throw new SqlError("Cannot add a PRIMARY KEY column");
      }
      if (parsed.uniques.length > 0) {
        throw new SqlError("Cannot add a UNIQUE column");
      }
      return {
        kind: "add_column",
        tableName,
        ...bindAddedColumn(parsed, tableName, catalog),
        columnSql: action.column.schemaSql as string,
      };
    }
    case "alter_action_drop_column":
      return { kind: "drop_column", tableName, columnName: action.column.name as string };
    case "alter_action_rename_column":
      return {
        kind: "rename_column",
        tableName,
        oldName: action.oldName.name as string,
        newName: action.newName.name as string,
        // SQLite は、書き換える文面でも、新しい名前を文で引用したかどうかに倣う。
        quoted: (action.newName.range[1] as number) - (action.newName.range[0] as number) !== (action.newName.name as string).length,
      };
    default:
      throw new UnsupportedError(`ALTER TABLE action "${action.type}"`);
  }
}
