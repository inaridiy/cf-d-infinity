// カタログから作る読取専用の表: `sqlite_master` (`sqlite_schema`) と、PRAGMA の表の形 (`pragma_table_info('t')`)。
//
// どれも、束縛に使ったカタログの写しにある行を並べた values の計画になる。結合・絞り込み・集約・副問い合わせは、ふつうの表と
// 同じ演算子がそのまま行うので、どの問い合わせにも書ける。取引の中では、写しはその取引の DDL を含む (txn.catalog)。

import type { CatalogSnapshot, TableSchema } from "../contracts/phase1";
import { SqlError, UnsupportedError } from "../errors";
import { asciiFold, sqlInt, sqlNull, sqlText, type Affinity, type SqlValue } from "../value";
import type { LogicalPlan, OutputColumn } from "./plan";
import { SCHEMA_TABLE_COLUMNS, isSchemaTable, pragmaRelation } from "./pragma";
import { schemaObjects } from "./schema-text";
import { viewColumns } from "./views";

/** 名前で読める読取専用の表。計画の列は、利用者に見える列・rowid・(引数があれば) 引数、の順に並ぶ。 */
export interface CatalogRelation {
  readonly plan: LogicalPlan;
  /** 利用者に見える列の数。rowid はこの位置にある。 */
  readonly width: number;
  /** 引数を書いた PRAGMA の、その行が答える名前の列。引数との等値 (NOCASE) を条件に加えて使う。 */
  readonly argIndex?: number;
}

interface RelationColumn {
  readonly name: string;
  readonly affinity: Affinity | null;
}

function relation(alias: string, columns: readonly RelationColumn[], rows: readonly (readonly SqlValue[])[], withArg = false): CatalogRelation {
  const all: RelationColumn[] = [...columns, { name: "rowid", affinity: "INTEGER" }, ...(withArg ? [{ name: "arg", affinity: "TEXT" } as const] : [])];
  const schema: OutputColumn[] = all.map((c) => ({ name: c.name, tableName: alias, affinity: c.affinity, collation: "BINARY", hasCollation: true }));
  const plan: LogicalPlan =
    rows.length === 0
      ? { kind: "empty", schema }
      : { kind: "values", rows: rows.map((r) => r.map((value) => ({ kind: "literal", value }) as const)), schema };
  return { plan, width: columns.length, ...(withArg ? { argIndex: columns.length + 1 } : {}) };
}

/** `sqlite_master` の行。temp のほうは、D∞ が一時表を持たないので常に空。 */
function schemaTable(name: string, alias: string, catalog: CatalogSnapshot): CatalogRelation {
  const columns = SCHEMA_TABLE_COLUMNS.map(([column, , affinity]) => ({ name: column, affinity }));
  if (asciiFold(name).startsWith("sqlite_temp_")) return relation(alias, columns, []);
  return relation(
    alias,
    columns,
    schemaObjects(catalog).map((o) => [
      sqlText(o.type),
      sqlText(o.name),
      sqlText(o.tableName),
      // D∞ にページはない。SQLite と同じく、行を持つ定義には重ならない正の数を、持たない定義には 0 を置く (1 は sqlite_master 自身)。
      sqlInt(o.stored ? BigInt(o.rowid + 1) : 0n),
      o.sql === null ? sqlNull() : sqlText(o.sql),
      sqlInt(BigInt(o.rowid)),
    ]),
  );
}

/** 名前の指すカタログの表。どれでもなければ undefined (利用者の表が先に引かれていること)。 */
export function catalogRelation(name: string, alias: string, catalog: CatalogSnapshot, hasArg = false): CatalogRelation | undefined {
  rejectSequenceTable(name);
  if (isSchemaTable(name)) return hasArg ? undefined : schemaTable(name, alias, catalog);
  const pragma = pragmaRelation(name, catalog, hasArg);
  if (!pragma) return undefined;
  // rowid は、1 つの引数の答えの中で 1 から数える。
  const seen = new Map<string, number>();
  const rows = pragma.rows.map((r) => {
    const arg = pragma.argIndex === undefined ? undefined : r[pragma.argIndex]!;
    const key = arg?.tag === "text" ? arg.value : "";
    const rowid = (seen.get(key) ?? 0) + 1;
    seen.set(key, rowid);
    return [...r.slice(0, pragma.columns.length), sqlInt(BigInt(rowid)), ...(arg !== undefined ? [arg] : [])];
  });
  return relation(alias, pragma.columns.map((n) => ({ name: n, affinity: null })), rows, pragma.argIndex !== undefined);
}

/** `sqlite_master` を書き換えようとした文を、SQLite と同じ文言で断る。DML と DDL の対象の名前を引く前に呼ぶ。 */
export function rejectSchemaTable(name: string, what: "modified" | "dropped" | "altered" | "indexed"): void {
  if (isSchemaTable(name))
    throw new SqlError(`table ${asciiFold(name).startsWith("sqlite_temp_") ? "sqlite_temp_master" : "sqlite_master"} may not be ${what}`);
}

/** AUTOINCREMENT の番号の表は持たない。「表がない」では書き間違いに見えるので、対応していないと言う。 */
function rejectSequenceTable(name: string): void {
  if (asciiFold(name) === "sqlite_sequence") throw new UnsupportedError("the sqlite_sequence table");
}

/** INSERT・UPDATE・DELETE の書き込み先の表。書けないものなら、SQLite と同じ文言で投げる。 */
export function writableTable(name: string, catalog: CatalogSnapshot, inTrigger = false): TableSchema {
  const table = catalog.tablesByFoldedName.get(asciiFold(name));
  if (table) return table;
  rejectSchemaTable(name, "modified");
  rejectSequenceTable(name);
  const view = catalog.viewsByFoldedName?.get(asciiFold(name));
  if (view) {
    // SQLite は、書けないことより先に、VIEW の中身の誤りを知らせる。
    viewColumns(view, catalog);
    throw new SqlError(`cannot modify ${view.name} because it is a view`);
  }
  // TRIGGER の本体の書き先は、TRIGGER のあるスキーマの表に決まっているので、SQLite はその名前を付けて知らせる。
  throw new SqlError(`no such table: ${inTrigger ? "main." : ""}${name}`);
}
