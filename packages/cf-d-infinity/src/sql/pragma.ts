// PRAGMA の文と、同じ答えを返す表の形 (`pragma_table_info('t')`)。
//
// どちらも、束縛に使ったカタログの写しから作る読取の問い合わせ (values / empty の計画) にする。Region を 1 つも読まないので、
// 行がどのシャードにあっても答えは同じになる (規則 4)。写しは Worker の借用なので、他の Worker の DDL は借用が切れるまで
// 見えないことがある (同じ接続の DDL の後は新しい写しを読む)。
//
// PRAGMA は 3 つに分ける (一覧は docs/overview.md の表)。
// - 答えるもの: カタログにあるもの (表・列・索引・user_version) と、値が決まっているもの (encoding)。
// - 受けるだけのもの: D∞ に対応する設定がなく、効かなくても、文の答えも耐久性も求めたものより弱くならない設定
//   (journal_mode・synchronous・cache_size など)。結果の列と行の形は SQLite に合わせ、値は D∞ での実際 (変わらない値) を返す。
// - 断るもの: 黙って受けると誤解を招くもの。検査していない integrity_check の "ok"、量れない page_count、守れない
//   query_only=ON など。知らない名前も断る (SQLite は黙って何もしない)。

import { EXPR_COLUMN_ID, type CatalogSnapshot, type ConflictAction, type IndexColumnSpec, type IndexSchema, type TableSchema, type ViewSchema } from "../contracts/phase1";
import { SqlError, UnsupportedError } from "../errors";
import { asciiFold, sqlInt, sqlNull, sqlText, type Affinity, type SqlValue } from "../value";
import { constraintListOrder } from "./index-states";
import type { Node } from "./parser";
import type { BoundStatement, LogicalPlan, OutputColumn } from "./plan";
import { foreignKeyCheckSql, tableForeignKeys } from "./foreign-keys";
import { literalText } from "./schema-text";
import { viewColumns } from "./views";

type Row = readonly SqlValue[];
const int = (n: number | bigint | boolean): SqlValue => sqlInt(BigInt(n));

/** 値だけの行の計画。列の親和性は affinities に書いたものだけが持つ (値ごとに型の変わる列があるため)。 */
export function rowsPlan(columns: readonly string[], rows: readonly Row[], affinities?: readonly (Affinity | null)[]): LogicalPlan {
  const schema: OutputColumn[] = columns.map((name, i) => ({ name, affinity: affinities?.[i] ?? null, collation: "BINARY", hasCollation: false }));
  if (rows.length === 0) return { kind: "empty", schema };
  return { kind: "values", rows: rows.map((r) => r.map((value) => ({ kind: "literal", value }) as const)), schema };
}

// ---- 1. カタログの読み方 ----

/** SQLite (3.37 から) が大文字の決まった綴りで持つ型の名前 (sqlite3StdType)。 */
const STANDARD_TYPES = new Set(["ANY", "BLOB", "INT", "INTEGER", "REAL", "TEXT"]);

/** 列の型の名前 (table_info の type)。書いたままだが、標準の型の名前だけは大文字にする。 */
function typeName(declaredType: string): string {
  const upper = declaredType.toUpperCase();
  return STANDARD_TYPES.has(upper) ? upper : declaredType;
}

/** 表の列の位置 (cid。DROP COLUMN の後は詰める)。rowid (columnId 0) と見つからない列は -1、式索引の式は -2。 */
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

/**
 * 表の public の索引を、作った順に並べる。WITHOUT ROWID の主キーは d/ キーそのもので IndexSchema を持たないが、SQLite と同じく
 * sqlite_autoindex_<表>_<N> の索引として、作った位置 (pkConstraintOrder) に置く。
 */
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

/** 名前の指す索引。WITHOUT ROWID の表の名前は、その主キーの索引を指す (SQLite と同じ)。 */
function findIndex(catalog: CatalogSnapshot, name: string): { table: TableSchema; index: PragmaIndex } | undefined {
  const folded = asciiFold(name);
  for (const table of catalog.tablesById.values()) {
    const all = indexesInCreationOrder(table);
    const index =
      all.find((i) => asciiFold(i.name) === folded) ??
      (table.rowidMode === "without_rowid" && asciiFold(table.name) === folded ? all.find((i) => i.origin === "pk") : undefined);
    if (index) return { table, index };
  }
  return undefined;
}

// ---- 2. 表・索引を引数に取る PRAGMA ----

/** 引数 (表か索引の名前) を取り、行の並びを返す PRAGMA。 */
interface CatalogPragma {
  readonly columns: readonly string[];
  /** 名前 1 つの答え。引数を書かなければ undefined が来る (all がなければ空の結果)。 */
  readonly rows: (catalog: CatalogSnapshot, name: string) => Row[];
  /** 引数を書かなかったときの答え。 */
  readonly all?: (catalog: CatalogSnapshot) => Row[];
  /** 答えのある名前の全て (表の形で、引数が行ごとに変わるときに使う)。 */
  readonly names: (catalog: CatalogSnapshot) => string[];
}

const views = (catalog: CatalogSnapshot) => [...(catalog.viewsByFoldedName?.values() ?? [])];
const tableNames = (catalog: CatalogSnapshot) => [
  ...SCHEMA_TABLES,
  ...[...catalog.tablesById.values()].map((t) => t.name),
  // 元の表がなくて読めない VIEW は、どの名前にも一致しなかったことにする (名前を直に書いた PRAGMA は誤りになる)。
  ...views(catalog).flatMap((v) => (isReadable(v, catalog) ? [v.name] : [])),
];
function isReadable(view: ViewSchema, catalog: CatalogSnapshot): boolean {
  try {
    viewColumns(view, catalog);
    return true;
  } catch (e) {
    if (e instanceof SqlError) return false;
    throw e;
  }
}
const indexNames = (catalog: CatalogSnapshot) =>
  [...catalog.tablesById.values()].flatMap((t) => [
    ...(t.rowidMode === "without_rowid" ? [t.name] : []),
    ...indexesInCreationOrder(t).map((i) => i.name),
  ]);

/** 定義の一覧の表 (SQLite の sqlite_schema)。temp のほうは、D∞ が一時表を持たないので常に空。 */
export const SCHEMA_TABLES = ["sqlite_schema", "sqlite_master", "sqlite_temp_schema", "sqlite_temp_master"] as const;
export const isSchemaTable = (name: string): boolean => (SCHEMA_TABLES as readonly string[]).includes(asciiFold(name));
export const SCHEMA_TABLE_COLUMNS: readonly (readonly [string, string, Affinity])[] = [
  ["type", "TEXT", "TEXT"],
  ["name", "TEXT", "TEXT"],
  ["tbl_name", "TEXT", "TEXT"],
  ["rootpage", "INT", "INTEGER"],
  ["sql", "TEXT", "TEXT"],
];

/** 列の一覧 [cid, name, type, notnull, dflt_value, pk, hidden]。hidden は 0 が普通の列、1 が仮想表の隠し列。 */
function columnRows(catalog: CatalogSnapshot, name: string): Row[] {
  if (isSchemaTable(name)) return SCHEMA_TABLE_COLUMNS.map(([col, type], cid) => [int(cid), sqlText(col), sqlText(type), int(0), sqlNull(), int(0), int(0)]);
  const view = catalog.viewsByFoldedName?.get(asciiFold(name));
  if (view)
    return viewColumns(view, catalog).map((c, cid) => [int(cid), sqlText(c.name), sqlText(typeName(c.type)), int(0), sqlNull(), int(0), int(0)]);
  const table = catalog.tablesByFoldedName.get(asciiFold(name));
  if (!table) return [];
  // hidden は、普通の列が 0、生成列は VIRTUAL が 2、STORED が 3。
  const pk = primaryKeyColumns(table);
  const rows = table.columns.map((c, cid) => [
    int(cid),
    sqlText(c.name),
    sqlText(typeName(c.declaredType)),
    int(c.notNull),
    c.defaultText !== undefined
      ? sqlText(c.defaultText)
      : c.defaultExpr
        ? sqlText(c.defaultExpr.text)
        : c.defaultValue === null
          ? sqlNull()
          : sqlText(literalText(c.defaultValue)),
    int(pk.findIndex((k) => k.columnId === c.columnId) + 1),
    int(c.generated ? (c.generated.stored ? 3 : 2) : 0),
  ]);
  if (table.fts)
    for (const hidden of [table.name, "rank"]) rows.push([int(rows.length), sqlText(hidden), sqlText(""), int(0), sqlNull(), int(0), int(1)]);
  return rows;
}

const HIDDEN = 6;
const isShown = (r: Row) => r[HIDDEN]?.tag === "int" && r[HIDDEN].value === 0n;

function tableListRow(table: TableSchema): Row {
  return [
    sqlText("main"),
    sqlText(table.name),
    sqlText(table.fts ? "virtual" : "table"),
    int(table.columns.length + (table.fts ? 2 : 0)),
    int(table.rowidMode === "without_rowid"),
    int(table.strict === true),
  ];
}
const viewListRow = (view: ViewSchema, catalog: CatalogSnapshot): Row => [
  sqlText("main"),
  sqlText(view.name),
  sqlText("view"),
  int(viewColumns(view, catalog).length),
  int(0),
  int(0),
];
const SCHEMA_LIST_ROWS: Row[] = [
  [sqlText("main"), sqlText("sqlite_schema"), sqlText("table"), int(5), int(0), int(0)],
  [sqlText("temp"), sqlText("sqlite_temp_schema"), sqlText("table"), int(5), int(0), int(0)],
];

/** 索引の列 [seqno, cid, name, desc, coll, key]。key = 0 は、行を指すために後ろに付く列 (rowid か主キー)。 */
function indexColumnRows(catalog: CatalogSnapshot, name: string): Row[] {
  const hit = findIndex(catalog, name);
  if (!hit) return [];
  const { table, index } = hit;
  const withoutRowid = table.rowidMode === "without_rowid";
  const row = (k: IndexColumnSpec, seqno: number, key: boolean): Row => {
    const cid = cidOf(table, k.columnId);
    // WITHOUT ROWID の主キーの向きは、SQLite では rowid 表と違って表に出ない (常に 0)。
    const desc = k.dir === "DESC" && !(withoutRowid && index.origin === "pk");
    return [int(seqno), int(cid), cid < 0 ? sqlNull() : sqlText(table.columns[cid]!.name), int(desc), sqlText(k.collation), int(key)];
  };
  const keys = index.keyColumns;
  const has = (k: IndexColumnSpec) => keys.some((q) => q.columnId === k.columnId && q.collation === k.collation);
  const rest: IndexColumnSpec[] = !withoutRowid
    ? [{ columnId: 0, slotIndex: 0, dir: "ASC", collation: "BINARY" }]
    : index.origin === "pk"
      ? table.columns.filter((c) => !keys.some((k) => k.columnId === c.columnId)).map((c) => ({ ...c, dir: "ASC", collation: "BINARY" }))
      : table.pkColumns.filter((k) => !has(k)).map((k) => ({ ...k, dir: "ASC" }));
  return [...keys.map((k, i) => row(k, i, true)), ...rest.map((k, i) => row(k, keys.length + i, false))];
}

/** 外部キーの列 [id, seq, table, from, to, on_update, on_delete, match]。MATCH は、SQLite と同じく読み捨てて NONE と答える。 */
function foreignKeyRows(catalog: CatalogSnapshot, name: string): Row[] {
  const table = catalog.tablesByFoldedName.get(asciiFold(name));
  return (table ? tableForeignKeys(table) : []).flatMap((fk, id) =>
    fk.columns.map((column, seq) => [
      int(id),
      int(seq),
      sqlText(fk.parent.name),
      sqlText(table!.columns.find((c) => asciiFold(c.name) === asciiFold(column.name))!.name),
      fk.parentColumns ? sqlText(fk.parentColumns[seq]!.name) : sqlNull(),
      sqlText(fk.onUpdate),
      sqlText(fk.onDelete),
      sqlText("NONE"),
    ]),
  );
}

const TABLE_INFO = ["cid", "name", "type", "notnull", "dflt_value", "pk"];

const CATALOG_PRAGMAS: Readonly<Record<string, CatalogPragma>> = {
  // 生成列と FTS5 の隠し列は並べず、cid も詰める (SQLite と同じ)。
  table_info: {
    columns: TABLE_INFO,
    rows: (catalog, name) => columnRows(catalog, name).filter(isShown).map((r, cid) => [int(cid), ...r.slice(1, HIDDEN)]),
    names: tableNames,
  },
  table_xinfo: { columns: [...TABLE_INFO, "hidden"], rows: columnRows, names: tableNames },
  table_list: {
    columns: ["schema", "name", "type", "ncol", "wr", "strict"],
    rows: (catalog, name) => {
      const table = catalog.tablesByFoldedName.get(asciiFold(name));
      if (table) return [tableListRow(table)];
      const view = catalog.viewsByFoldedName?.get(asciiFold(name));
      if (view) return [viewListRow(view, catalog)];
      // SQLite は、引数では sqlite_master の名前だけを受け、答えには新しい名前を書く。
      const at = ["sqlite_master", "sqlite_temp_master"].indexOf(asciiFold(name));
      return SCHEMA_LIST_ROWS.slice(at, at < 0 ? 0 : at + 1);
    },
    all: (catalog) => [...views(catalog).map((v) => viewListRow(v, catalog)), ...[...catalog.tablesById.values()].map(tableListRow).reverse(), ...SCHEMA_LIST_ROWS],
    names: tableNames,
  },
  index_list: {
    columns: ["seq", "name", "unique", "origin", "partial"],
    rows: (catalog, name) => {
      const table = catalog.tablesByFoldedName.get(asciiFold(name));
      if (!table) return [];
      return constraintListOrder(indexesInCreationOrder(table)).map((i, seq) => [int(seq), sqlText(i.name), int(i.unique), sqlText(i.origin), int(i.partial)]);
    },
    names: tableNames,
  },
  index_info: {
    columns: ["seqno", "cid", "name"],
    rows: (catalog, name) => indexColumnRows(catalog, name).filter((r) => r[5]?.tag === "int" && r[5].value === 1n).map((r) => r.slice(0, 3)),
    names: indexNames,
  },
  index_xinfo: { columns: ["seqno", "cid", "name", "desc", "coll", "key"], rows: indexColumnRows, names: indexNames },
  foreign_key_list: {
    columns: ["id", "seq", "table", "from", "to", "on_update", "on_delete", "match"],
    rows: foreignKeyRows,
    names: tableNames,
  },
};

// ---- 3. 値 1 つの PRAGMA と、設定 ----

/** 引数を取らずに読む PRAGMA。値は 1 行に決まる。 */
interface ValuePragma {
  /** 結果の列。省けば PRAGMA の名前 1 つ。 */
  readonly columns?: readonly string[];
  readonly rows: (catalog: CatalogSnapshot) => Row[];
  /** 代入。省けば断る。"none" は何も返さず、"value" は SQLite と同じく代入の後の値を返す。 */
  readonly set?: { readonly accept: (value: Node, pragma: string) => boolean; readonly returns: "none" | "value" };
}

const any = () => true;
/** 真偽の設定で、want のほうだけを受ける (もう一方は、効かないと誤解を招くので断る)。 */
const only = (want: boolean) => (value: Node, pragma: string) => pragmaBoolean(value, pragma) === want;
const word = (...words: string[]) => (value: Node) => words.includes(asciiFold(pragmaValueText(value)));
const constant = (value: SqlValue, set?: ValuePragma["set"], columns?: readonly string[]): ValuePragma => ({
  ...(columns ? { columns } : {}),
  rows: () => [[value]],
  ...(set ? { set } : {}),
});
const NOOP = { accept: any, returns: "none" } as const;
const NOOP_VALUE = { accept: any, returns: "value" } as const;
const booleanNoop = { accept: (value: Node, pragma: string) => (pragmaBoolean(value, pragma), true), returns: "none" } as const;
const OFF_ONLY = { accept: only(false), returns: "none" } as const;

const VALUE_PRAGMAS: Readonly<Record<string, ValuePragma>> = {
  // 外部キーの宣言は覚えるだけで効かせない (foreign-keys.ts) ので、読めば常に 0、代入は何もしない。drizzle-kit の移行が文の
  // 前後に書く `PRAGMA foreign_keys=OFF/ON` をそのまま流せる。
  foreign_keys: constant(int(0), booleanNoop),
  defer_foreign_keys: constant(int(0), booleanNoop),
  // カタログにある値。user_version と application_id への代入は DDL として扱う (bindPragma)。
  user_version: { rows: (c) => [[int(c.userVersion ?? 0)]] },
  application_id: { rows: (c) => [[int(c.applicationId ?? 0)]] },
  schema_version: { rows: (c) => [[int(c.schemaEpoch)]] },
  database_list: { columns: ["seq", "name", "file"], rows: () => [[int(0), sqlText("main"), sqlText("")]] },
  collation_list: {
    columns: ["seq", "name"],
    rows: () => ["RTRIM", "NOCASE", "BINARY"].map((name, i) => [int(i), sqlText(name)]),
  },
  encoding: constant(sqlText("UTF-8"), { accept: word("utf-8", "utf8"), returns: "none" }),
  // 統計を持たないので、することがない。SQLite も、することがなければ行を返さない。
  optimize: { rows: () => [], set: NOOP_VALUE },
  analysis_limit: constant(int(0), NOOP_VALUE),
  // 耐久性と並行性。確定した書込は常に永続化され、読取は書込を止めない。
  journal_mode: constant(sqlText("wal"), NOOP_VALUE),
  synchronous: constant(int(2), NOOP),
  wal_autocheckpoint: constant(int(1000), NOOP_VALUE),
  wal_checkpoint: { columns: ["busy", "log", "checkpointed"], rows: () => [[int(0), int(0), int(0)]], set: NOOP_VALUE },
  journal_size_limit: constant(int(-1), NOOP_VALUE),
  locking_mode: constant(sqlText("normal"), { accept: word("normal"), returns: "value" }),
  // 書込の衝突は待たずに SQLITE_BUSY になるので、待ち時間は常に 0 と答える。
  busy_timeout: constant(int(0), NOOP_VALUE, ["timeout"]),
  read_uncommitted: constant(int(0), booleanNoop),
  // 大きさと置き場所。答えには影響しない。
  cache_size: constant(int(-2000), NOOP),
  mmap_size: constant(int(0), NOOP_VALUE),
  page_size: constant(int(4096), NOOP),
  temp_store: constant(int(0), NOOP),
  auto_vacuum: constant(int(0), NOOP),
  incremental_vacuum: { columns: [], rows: () => [], set: NOOP },
  shrink_memory: { columns: [], rows: () => [] },
  secure_delete: constant(int(0), NOOP_VALUE),
  cell_size_check: constant(int(0), booleanNoop),
  fullfsync: constant(int(0), booleanNoop),
  checkpoint_fullfsync: constant(int(0), booleanNoop),
  automatic_index: constant(int(1), booleanNoop),
  // TRIGGER がないので、再帰もない。
  recursive_triggers: constant(int(0), booleanNoop),
  // スキーマの中で使える関数に、副作用のあるものはない。
  trusted_schema: constant(int(1), booleanNoop),
  // 効かないと答えや書込が変わる設定は、既定の側だけを受ける。
  case_sensitive_like: { columns: [], rows: () => [], set: OFF_ONLY },
  ignore_check_constraints: constant(int(0), OFF_ONLY),
  legacy_alter_table: constant(int(0), OFF_ONLY),
  query_only: constant(int(0), OFF_ONLY),
  reverse_unordered_selects: constant(int(0), OFF_ONLY),
  writable_schema: constant(int(0), OFF_ONLY),
};

/** 断る理由を添えられる PRAGMA。ほかの知らない名前は、名前だけを出して断る。 */
const REFUSED: Readonly<Record<string, string>> = {
  integrity_check: "D∞ does not verify indexes against rows on request",
  quick_check: "D∞ does not verify rows on request",
  page_count: "D∞ has no page count; use DinfDatabase.regions() for storage sizes",
  freelist_count: "D∞ has no free pages; use DinfDatabase.regions() for storage sizes",
};
const refuse = (pragma: string): never => {
  const why = REFUSED[pragma];
  throw new UnsupportedError(`PRAGMA ${pragma}${why ? ` (${why})` : ""}`);
};

// ---- 4. 文 ----

const FOREIGN_KEY_CHECK = ["table", "rowid", "parent", "fkid"];

/** 真偽の値として読む語 (SQLite の sqlite3GetBoolean)。 */
const BOOLEAN_WORDS: ReadonlyMap<string, boolean> = new Map([
  ["on", true], ["yes", true], ["true", true], ["off", false], ["no", false], ["false", false],
]);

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

/** 32 bit の整数として読む。読めない文面と、範囲の外の数は 0 (SQLite の sqlite3Atoi)。 */
function pragmaInt32(node: Node): number {
  const text = pragmaValueText(node);
  const m = /^[+-]?(0[xX][0-9a-fA-F]+|\d+)/.exec(text);
  if (!m) return 0;
  const n = m[1]!.length > 2 && /^0x/i.test(m[1]!) ? (Number(m[1]) | 0) * (text[0] === "-" ? -1 : 1) : Number(m[0]);
  return Number.isSafeInteger(n) && n >= -0x8000_0000 && n <= 0x7fff_ffff ? n : 0;
}

/** 表を読む PRAGMA (foreign_key_check) は、問い合わせの文面を作って bindSql に束縛させる。 */
export function bindPragma(ast: Node, catalog: CatalogSnapshot, bindSql: (sql: string) => BoundStatement): BoundStatement {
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
  const query = (columns: readonly string[], rows: readonly Row[]): BoundStatement => ({ kind: "query", plan: rowsPlan(columns, rows) });

  const lookup = Object.hasOwn(CATALOG_PRAGMAS, pragma) ? CATALOG_PRAGMAS[pragma]! : undefined;
  if (lookup) {
    // temp は表を持たない。
    if (schema === "temp") return query(lookup.columns, []);
    return query(lookup.columns, value === undefined ? (lookup.all?.(catalog) ?? []) : lookup.rows(catalog, pragmaValueText(value)));
  }

  if (pragma === "foreign_key_check") {
    const named = value && catalog.tablesByFoldedName.get(asciiFold(pragmaValueText(value)));
    if (value && !named) throw new SqlError(`no such table: ${pragmaValueText(value)}`);
    const tables = schema === "temp" ? [] : named ? [named] : [...catalog.tablesById.values()].reverse();
    const sql = foreignKeyCheckSql(tables, catalog);
    return sql === undefined ? query(FOREIGN_KEY_CHECK, []) : bindSql(sql);
  }

  if (value !== undefined && (pragma === "user_version" || pragma === "application_id"))
    return { kind: "ddl", mutation: { kind: "set_header", field: pragma === "user_version" ? "userVersion" : "applicationId", value: pragmaInt32(value) } };

  const setting = Object.hasOwn(VALUE_PRAGMAS, pragma) ? VALUE_PRAGMAS[pragma]! : undefined;
  if (!setting) return refuse(pragma);
  const columns = setting.columns ?? [pragma];
  if (value === undefined) return query(columns, setting.rows(catalog));
  if (!setting.set?.accept(value, pragma)) throw new UnsupportedError(`PRAGMA ${pragma} = ${pragmaValueText(value)}`);
  return setting.set.returns === "value" ? query(columns, setting.rows(catalog)) : query([], []);
}

// ---- 5. 表の形 (`FROM pragma_table_info('t')`) ----

/** 表の形の PRAGMA。引数を書いたときは、argIndex の列 (どの名前の答えか) が引数と等しい行だけを残せばよい。 */
export interface PragmaRelation {
  readonly columns: readonly string[];
  readonly rows: readonly Row[];
  /** 引数を書いた形で、rows の各行の最後に付く列 (その行が答える名前) の位置。 */
  readonly argIndex?: number;
}

/**
 * `pragma_<名前>` という表。知らない名前なら undefined (SQLite では `no such table`)。
 *
 * 引数は、同じ FROM の前の表の列でもよい (`FROM sqlite_master m, pragma_table_info(m.name) p`)。答えは全てカタログにあるので、
 * 全ての名前の答えを並べた表を作り、引数との等値を結合の条件にする。行ごとに呼び直す演算子は要らない。
 */
export function pragmaRelation(name: string, catalog: CatalogSnapshot, hasArg: boolean): PragmaRelation | undefined {
  const folded = asciiFold(name);
  if (!folded.startsWith("pragma_")) return undefined;
  const pragma = folded.slice("pragma_".length);
  if (pragma === "foreign_key_check") throw new UnsupportedError("pragma_foreign_key_check() in FROM (run PRAGMA foreign_key_check)");
  const lookup = Object.hasOwn(CATALOG_PRAGMAS, pragma) ? CATALOG_PRAGMAS[pragma]! : undefined;
  if (lookup) {
    if (!hasArg) return { columns: lookup.columns, rows: lookup.all?.(catalog) ?? [] };
    // 同じ名前 (WITHOUT ROWID の表と索引など) が 2 度出ても、答えは 1 度だけ並べる。
    const names = new Map(lookup.names(catalog).map((n) => [asciiFold(n), n]));
    return {
      columns: lookup.columns,
      rows: [...names.values()].flatMap((n) => lookup.rows(catalog, n).map((r) => [...r, sqlText(n)])),
      argIndex: lookup.columns.length,
    };
  }
  const setting = Object.hasOwn(VALUE_PRAGMAS, pragma) ? VALUE_PRAGMAS[pragma]! : undefined;
  if (setting && (setting.columns ?? [pragma]).length > 0) {
    if (hasArg) throw new UnsupportedError(`${folded}() with an argument`);
    return { columns: setting.columns ?? [pragma], rows: setting.rows(catalog) };
  }
  if (Object.hasOwn(REFUSED, pragma)) return refuse(pragma);
  return undefined;
}
