// 表・索引・VIEW の定義の文面 (`sqlite_master` の sql 列)。
//
// SQLite は CREATE の文面を、`CREATE TABLE ` のように決まった頭を付け直しただけで、書いたまま持つ。ALTER TABLE は、その文面の
// 字句だけを差し替える。ここも同じにする: 構文木は「どの字句か」を探すためだけに使い、文面を木から組み立て直さない。
//
// 文面のないカタログ (この欄ができる前の版) には、定義から文面を作る (`tableText`・`indexText`)。
// ここは構文解析だけに依り、束縛も実行も知らない (MetaDO の `mutate` からも呼ぶ)。

import type { CatalogSnapshot, ColumnSchema, IndexColumnSpec, IndexSchema, TableSchema } from "../contracts/phase1";
import { SqlError } from "../errors";
import type { SqlValue } from "../value";
import type { BoundExpr } from "./expr-ir";
import { Scanner } from "./lexer";
import { parseSql, type Node } from "./parser";

// ---- 文面の部品 ----

/** 識別子を引用符で囲んだ文面 (SQLite の `"%w"`)。 */
export const quoteIdent = (name: string): string => `"${name.replaceAll('"', '""')}"`;

/** SQLite の予約語 (parse.y の %fallback で名前にもなる語を含む)。 */
export const KEYWORDS: ReadonlySet<string> = new Set(`ABORT ACTION ADD AFTER ALL ALTER ALWAYS ANALYZE AND AS ASC ATTACH AUTOINCREMENT
  BEFORE BEGIN BETWEEN BY CASCADE CASE CAST CHECK COLLATE COLUMN COMMIT CONFLICT CONSTRAINT CREATE CROSS CURRENT CURRENT_DATE
  CURRENT_TIME CURRENT_TIMESTAMP DATABASE DEFAULT DEFERRABLE DEFERRED DELETE DESC DETACH DISTINCT DO DROP EACH ELSE END ESCAPE EXCEPT
  EXCLUDE EXCLUSIVE EXISTS EXPLAIN FAIL FILTER FIRST FOLLOWING FOR FOREIGN FROM FULL GENERATED GLOB GROUP GROUPS HAVING IF IGNORE
  IMMEDIATE IN INDEX INDEXED INITIALLY INNER INSERT INSTEAD INTERSECT INTO IS ISNULL JOIN KEY LAST LEFT LIKE LIMIT MATCH MATERIALIZED
  NATURAL NO NOT NOTHING NOTNULL NULL NULLS OF OFFSET ON OR ORDER OTHERS OUTER OVER PARTITION PLAN PRAGMA PRECEDING PRIMARY QUERY RAISE
  RANGE RECURSIVE REFERENCES REGEXP REINDEX RELEASE RENAME REPLACE RESTRICT RETURNING RIGHT ROLLBACK ROW ROWS SAVEPOINT SELECT SET TABLE
  TEMP TEMPORARY THEN TIES TO TRANSACTION TRIGGER UNBOUNDED UNION UNIQUE UPDATE USING VACUUM VALUES VIEW VIRTUAL WHEN WHERE WINDOW WITH
  WITHOUT`.split(/\s+/));

/** 要る時だけ引用符で囲んだ識別子 (SQLite の identPut)。 */
const minimalIdent = (name: string): string =>
  /^[A-Za-z_][A-Za-z0-9_]*$/.test(name) && !KEYWORDS.has(name.toUpperCase()) ? name : quoteIdent(name);

/** `CREATE TABLE … AS SELECT` が作る表の文面 (SQLite の createTableStmt)。名前が長ければ 1 列を 1 行に書く。 */
export function newTableText(name: string, columns: readonly { readonly name: string; readonly type: string }[]): string {
  const width = (ident: string) => new TextEncoder().encode(quoteIdent(ident)).length;
  const short = columns.reduce((n, c) => n + width(c.name) + 5, width(name)) < 50;
  const [first, next, end] = short ? ["", ",", ")"] : ["\n  ", ",\n  ", "\n)"];
  return `CREATE TABLE ${minimalIdent(name)}(${first}${columns.map((c) => minimalIdent(c.name) + (c.type && ` ${c.type}`)).join(next)}${end}`;
}

/** 値を SQL の literal にした文面。 */
export function literalText(v: SqlValue): string {
  if (v === null) return "NULL";
  switch (v.tag) {
    case "int":
      return v.value.toString();
    case "real":
      if (!Number.isFinite(v.value)) return v.value > 0 ? "9e999" : "-9e999";
      return Object.is(v.value, -0) ? "-0.0" : /[.e]/.test(String(v.value)) ? String(v.value) : `${v.value}.0`;
    case "text":
      return `'${v.value.replaceAll("'", "''")}'`;
    case "blob": {
      let hex = "";
      for (const b of v.value) hex += b.toString(16).padStart(2, "0").toUpperCase();
      return `X'${hex}'`;
    }
  }
}

/** 文面の一部の差し替え。start と end は元の文面での位置。 */
export interface TextEdit {
  readonly start: number;
  readonly end: number;
  readonly text: string;
}

/** 重ならない差し替えをまとめて行う。同じ字句への同じ差し替えが 2 度来ても 1 度だけ行う。 */
export function applyEdits(sql: string, edits: readonly TextEdit[]): string {
  let out = "";
  let at = 0;
  for (const e of [...edits].sort((a, b) => a.start - b.start)) {
    if (e.start < at) continue;
    out += sql.slice(at, e.start) + e.text;
    at = e.end;
  }
  return out + sql.slice(at);
}

/**
 * 名前の字句 1 つを newName に替える差し替え。SQLite の renameEditSql と同じく、元が引用されていないときだけ newName を裸で書き、
 * それ以外 (元が引用されている、または quoted) は引用して書く。
 */
export function renameToken(sql: string, id: Node, newName: string, quoted: boolean): TextEdit {
  const [start, end] = id.range as [number, number];
  const bare = !quoted && /[A-Za-z0-9_$\u0080-\uffff]/.test(sql[start]!);
  const text = bare ? newName : quoteIdent(newName) + (sql[end] === '"' ? " " : "");
  return { start, end, text };
}

/** 定義の文面を構文木にする。 */
export function parseSchemaText(sql: string): Node {
  const [ast, ...rest] = parseSql(sql);
  if (!ast || rest.length > 0) throw new SqlError(`malformed schema text: ${sql}`);
  return ast;
}

/** `スキーマ.名前` の、名前の節。 */
export const nameNode = (n: Node): Node => (n.type === "member_expr" ? n.property : n);

/** from より後ろの最初の字句の始まり。 */
function nextTokenStart(sql: string, from: number): number {
  const s = new Scanner(sql);
  s.end = from;
  s.next();
  return s.start;
}

/** CREATE TABLE の列の定義の並びの、終わりの位置 (表の制約の前の `,` か、閉じる括弧)。SQLite の addColOffset。 */
function columnsEnd(sql: string, create: Node): number {
  const columns = (create.columns.expr.items as Node[]).filter((el) => el.type === "column_definition");
  return nextTokenStart(sql, columns.at(-1)!.range[1]);
}

// ---- ALTER TABLE の書き換え ----

/** `ADD COLUMN columnSql` の後の表の文面。列は、表の制約より前に入る。 */
export function addColumnText(sql: string, columnSql: string): string {
  const at = columnsEnd(sql, parseSchemaText(sql));
  return `${sql.slice(0, at)}, ${columnSql}${sql.slice(at)}`;
}

/** 表の文面のうち、列の定義に書いた CHECK の数。検査は文面の順なので、足した列の CHECK はこの後、表の制約の前に入る。 */
export function columnCheckCount(sql: string): number {
  const constraints = (parseSchemaText(sql).columns.expr.items as Node[]).flatMap((el) => (el.type === "column_definition" ? (el.constraints as Node[]) : []));
  return constraints.filter((c) => (c.type === "constraint" ? c.constraint : c).type === "constraint_check").length;
}

/** index 番目 (0 から) の列を消した後の、表の文面。次の列の手前まで、最後の列なら前の `,` から消す (SQLite の dropColumnFunc)。 */
export function dropColumnText(sql: string, index: number): string {
  const create = parseSchemaText(sql);
  const columns = (create.columns.expr.items as Node[]).filter((el) => el.type === "column_definition");
  const start = columns[index]!.name.range[0] as number;
  if (index < columns.length - 1) return sql.slice(0, start) + sql.slice(columns[index + 1]!.name.range[0]);
  return sql.slice(0, sql.lastIndexOf(",", start)) + sql.slice(columnsEnd(sql, create));
}

// ---- 定義から文面を作る ----

function columnText(c: ColumnSchema, unique: boolean): string {
  let s = quoteIdent(c.name);
  if (c.declaredType) s += ` ${c.declaredType}`;
  if (c.collation !== "BINARY") s += ` COLLATE ${c.collation}`;
  if (c.notNull) s += " NOT NULL";
  if (c.defaultExpr) s += ` DEFAULT (${c.defaultExpr.text})`;
  else if (c.defaultText !== undefined) s += ` DEFAULT (${c.defaultText})`;
  else if (c.defaultValue !== null) s += ` DEFAULT ${literalText(c.defaultValue)}`;
  if (c.generated) s += ` GENERATED ALWAYS AS (${c.generated.text}) ${c.generated.stored ? "STORED" : "VIRTUAL"}`;
  return unique ? `${s} UNIQUE` : s;
}

function keyText(table: TableSchema, keys: readonly IndexColumnSpec[]): string {
  return keys
    .map((k) => {
      if (k.expr) return `${k.expr.text}${k.collation !== "BINARY" ? ` COLLATE ${k.collation}` : ""}${k.dir === "DESC" ? " DESC" : ""}`;
      const c = table.columns.find((col) => col.columnId === k.columnId);
      if (!c) throw new SqlError(`malformed index on table ${table.name}`);
      return quoteIdent(c.name) + (k.collation !== c.collation ? ` COLLATE ${k.collation}` : "") + (k.dir === "DESC" ? " DESC" : "");
    })
    .join(", ");
}

/** 部分索引の述語 (許した形だけ。`validatePartialIndexPredicate`) の文面。 */
function predicateText(table: TableSchema, e: BoundExpr): string {
  const p = (x: BoundExpr) => predicateText(table, x);
  switch (e.kind) {
    case "literal":
      return literalText(e.value);
    case "col":
      return quoteIdent(table.columns.find((c) => c.slotIndex === e.index)?.name ?? "rowid");
    case "unary":
      return `(${e.op} ${p(e.expr)})`;
    case "binary":
      return `(${p(e.left)} ${e.op} ${p(e.right)})`;
    case "collate":
      return `(${p(e.expr)} COLLATE ${e.collation})`;
    case "is_null":
      return `(${p(e.expr)} IS ${e.negated ? "NOT " : ""}NULL)`;
    case "between":
      return `(${p(e.expr)} ${e.negated ? "NOT " : ""}BETWEEN ${p(e.low)} AND ${p(e.high)})`;
    case "in_list":
      return `(${p(e.expr)} ${e.negated ? "NOT " : ""}IN (${e.list.map(p).join(", ")}))`;
    default:
      throw new SqlError(`malformed partial index predicate (${e.kind}) on table ${table.name}`);
  }
}

/** 文面を持たない表の CREATE TABLE。主キーと UNIQUE は、自動索引の番号が変わらない順に表の制約として書く。 */
export function tableText(table: TableSchema): string {
  if (table.fts) {
    const { fts } = table;
    const args = table.columns.map((c, i) => quoteIdent(c.name) + (fts.indexedColumns[i] === false ? " UNINDEXED" : ""));
    const text = (s: string) => `'${s.replaceAll("'", "''")}'`;
    if (fts.tokenize?.length) args.push(`tokenize = ${quoteIdent(fts.tokenize.map((t) => (/^\w+$/.test(t) ? t : text(t))).join(" "))}`);
    else if (!fts.tokenize) {
      args.push(
        fts.tokenizer === "trigram"
          ? `tokenize = 'trigram case_sensitive ${fts.caseSensitive ?? 0}'`
          : `tokenize = 'unicode61 remove_diacritics ${fts.removeDiacritics ?? 1}'`,
      );
    }
    if (fts.content) args.push(`content = ${text(fts.content.table)}`, ...(fts.content.table ? [`content_rowid = ${text(fts.content.rowid)}`] : []));
    if (fts.contentlessDelete) args.push("contentless_delete = 1");
    return `CREATE VIRTUAL TABLE ${quoteIdent(table.name)} USING fts5(${args.join(", ")})`;
  }
  const parts = table.columns.map((c) => columnText(c, false));
  const constraints = table.indexes
    .filter((i) => (i.origin ?? "user") !== "user")
    .map((i) => `${i.origin === "pk" ? "PRIMARY KEY" : "UNIQUE"} (${keyText(table, i.keyColumns)})`);
  if (table.rowidMode !== "hidden_rowid") constraints.splice(table.pkConstraintOrder ?? 0, 0, `PRIMARY KEY (${keyText(table, table.pkColumns)})`);
  for (const c of table.checks ?? []) constraints.push(`${c.name !== undefined ? `CONSTRAINT ${quoteIdent(c.name)} ` : ""}CHECK (${c.text})`);
  return `CREATE TABLE ${quoteIdent(table.name)} (${[...parts, ...constraints].join(", ")})${table.rowidMode === "without_rowid" ? " WITHOUT ROWID" : ""}`;
}

/** 文面を持たない索引の CREATE INDEX。自動索引なら null (SQLite でも sql は NULL)。 */
export function indexText(table: TableSchema, index: IndexSchema, whereText?: string): string | null {
  if ((index.origin ?? "user") !== "user") return null;
  return `CREATE ${index.kind === "unique" ? "UNIQUE " : ""}INDEX ${quoteIdent(index.name)} ON ${quoteIdent(table.name)} (${keyText(table, index.keyColumns)})${whereText ? ` WHERE ${whereText}` : ""}`;
}

// ---- sqlite_master の行 ----

/** 定義 1 つ (`sqlite_master` の 1 行)。 */
export interface SchemaObject {
  readonly rowid: number;
  readonly type: "table" | "index" | "view" | "trigger";
  readonly name: string;
  readonly tableName: string;
  readonly sql: string | null;
  /** 行を持つ木があるか。仮想表と VIEW の rootpage は 0。 */
  readonly stored: boolean;
}

/**
 * 全ての定義に、文面 (`sql`) と `sqlite_master` の rowid (`schemaRowid`) を揃える。どちらも無い古いカタログでは、表を tableId の
 * 順に、索引をその表の直後に並べる (どちらを先に作ったかは残っていない)。揃っている定義は、そのまま返す。
 */
export function completeDefinitions(tables: readonly TableSchema[]): TableSchema[] {
  let legacy = 0;
  return tables.map((t) => {
    if (t.sql !== undefined && t.schemaRowid !== undefined && t.indexes.every((i) => i.schemaRowid !== undefined)) return t;
    const schemaRowid = t.schemaRowid ?? ++legacy;
    const indexes = t.indexes.map((i) => {
      if (i.schemaRowid !== undefined) return i;
      const sql = i.sql ?? indexText(t, i, i.whereExpr && (i.whereText ?? predicateText(t, i.whereExpr)));
      return { ...i, schemaRowid: ++legacy, ...(sql !== null ? { sql } : {}) };
    });
    return { ...t, sql: t.sql ?? tableText(t), schemaRowid, indexes };
  });
}

/** 次に作る定義の rowid (SQLite と同じく、今ある最大 + 1)。 */
export function nextSchemaRowid(tables: readonly TableSchema[], others: readonly { readonly schemaRowid: number }[] = []): number {
  const used = [...others.map((v) => v.schemaRowid), ...tables.flatMap((t) => [t.schemaRowid ?? 0, ...t.indexes.map((i) => i.schemaRowid ?? 0)])];
  return used.reduce((m, r) => Math.max(m, r), 0) + 1;
}

/** `sqlite_master` に見える定義を rowid の順に並べる。作りかけ・外しかけの索引 (public でないもの) は見せない。 */
export function schemaObjects(catalog: Pick<CatalogSnapshot, "tablesById" | "viewsByFoldedName" | "triggers">): SchemaObject[] {
  const out: SchemaObject[] = [];
  for (const t of completeDefinitions([...catalog.tablesById.values()])) {
    out.push({ rowid: t.schemaRowid!, type: "table", name: t.name, tableName: t.name, sql: t.sql!, stored: !t.fts });
    for (const i of t.indexes)
      if (i.state === "public")
        out.push({ rowid: i.schemaRowid!, type: "index", name: i.name, tableName: t.name, sql: i.sql ?? null, stored: true });
  }
  for (const v of catalog.viewsByFoldedName?.values() ?? [])
    out.push({ rowid: v.schemaRowid, type: "view", name: v.name, tableName: v.name, sql: v.sql, stored: false });
  for (const t of catalog.triggers ?? [])
    out.push({ rowid: t.schemaRowid, type: "trigger", name: t.name, tableName: catalog.tablesById.get(t.tableId!)!.name, sql: t.sql, stored: false });
  return out.sort((a, b) => a.rowid - b.rowid);
}
