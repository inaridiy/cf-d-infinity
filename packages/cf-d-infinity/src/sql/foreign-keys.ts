// 外部キーの宣言。
//
// 宣言は受け取って覚えるが、効かせない。親のない行を書いても誤りにならず、ON DELETE・ON UPDATE の動作も起きない
// (SQLite の `PRAGMA foreign_keys = OFF` と同じ。D∞ ではこの設定を ON にできず、読めば常に 0)。
//
// 正本は CREATE TABLE の文面で、カタログには別に持たない。宣言を読むのは、CREATE TABLE の検査、PRAGMA foreign_key_list、
// 親のない行を探す PRAGMA foreign_key_check、名前の付け替え (alter-schema.ts) だけで、行の読み書きは見ない。

import type { CatalogSnapshot, TableSchema } from "../contracts/phase1";
import { SqlError } from "../errors";
import { asciiFold } from "../value";
import type { NameRecorder } from "./binder-scope";
import type { Node } from "./parser";
import { parseSchemaText, quoteIdent } from "./schema-text";

/** 名前と、文面の中のその位置。列の制約 (`a REFERENCES p`) の子の列には、制約の側に字句がない。 */
interface Name {
  readonly name: string;
  readonly node?: Node;
}

export interface ForeignKey {
  readonly columns: readonly Name[];
  readonly parent: Name;
  /** 省けば undefined で、親の主キーを指す。 */
  readonly parentColumns?: readonly Name[];
  readonly onUpdate: string;
  readonly onDelete: string;
}

const same = (a: string, b: string): boolean => asciiFold(a) === asciiFold(b);
const nameOf = (node: Node): Name => ({ name: node.name as string, node });

function foreignKey(columns: readonly Name[], references: Node): ForeignKey {
  const actions = { DELETE: "NO ACTION", UPDATE: "NO ACTION" };
  // 同じ種類を 2 度書けば、後が勝つ (SQLite と同じ)。
  for (const option of references.options as Node[]) {
    if (option.type !== "referential_action") continue;
    const words = ([] as Node[]).concat(option.actionKw).map((k) => String(k.name).toUpperCase());
    actions[String(option.eventKw.name).toUpperCase() as "DELETE" | "UPDATE"] = words.join(" ");
  }
  return {
    columns,
    parent: nameOf(references.table),
    ...(references.columns ? { parentColumns: (references.columns.expr.items as Node[]).map(nameOf) } : {}),
    onDelete: actions.DELETE,
    onUpdate: actions.UPDATE,
  };
}

/** CREATE TABLE か ADD COLUMN の列の定義 1 つに書いた外部キー。 */
export function foreignKeysOfColumn(column: Node): ForeignKey[] {
  const { name } = nameOf(column.name);
  return (column.constraints as Node[])
    .map((c) => (c.type === "constraint" ? c.constraint : c))
    .filter((c) => c.type === "references_specification")
    .map((c) => {
      const fk = foreignKey([{ name }], c);
      if (fk.parentColumns && fk.parentColumns.length !== 1)
        throw new SqlError(`foreign key on ${name} should reference only one column of table ${fk.parent.name}`);
      return fk;
    });
}

/** CREATE TABLE に書いた外部キーを、書いた順に並べる。形がおかしければ、SQLite と同じ文言で投げる。 */
export function foreignKeysOf(create: Node): ForeignKey[] {
  const elements = (create.columns?.expr.items ?? []) as Node[];
  const known = new Set(elements.filter((e) => e.type === "column_definition").map((e) => asciiFold(e.name.name)));
  return elements.flatMap((element) => {
    if (element.type === "column_definition") return foreignKeysOfColumn(element);
    const c = element.type === "constraint" ? element.constraint : element;
    if (c.type !== "constraint_foreign_key") return [];
    const fk = foreignKey((c.columns.expr.items as Node[]).map(nameOf), c.references);
    if (fk.parentColumns && fk.parentColumns.length !== fk.columns.length)
      throw new SqlError("number of columns in foreign key does not match the number of columns in the referenced table");
    const unknown = fk.columns.find((column) => !known.has(asciiFold(column.name)));
    if (unknown) throw new SqlError(`unknown column "${unknown.name}" in foreign key definition`);
    return [fk];
  });
}

const cache = new WeakMap<TableSchema, readonly ForeignKey[]>();

/** 表の外部キーを、PRAGMA の id の順 (後に書いたものが 0) に並べる。 */
export function tableForeignKeys(table: TableSchema): readonly ForeignKey[] {
  let found = cache.get(table);
  if (!found) cache.set(table, (found = table.sql === undefined || table.fts ? [] : foreignKeysOf(parseSchemaText(table.sql)).reverse()));
  return found;
}

/** 表の外部キーが指す、親の表と列の名前を names に控える。子の側の列も控える。 */
export function noteForeignKeys(table: TableSchema, create: Node, tables: readonly TableSchema[], names: NameRecorder): void {
  for (const fk of foreignKeysOf(create)) {
    const parent = tables.find((t) => same(t.name, fk.parent.name));
    if (parent) names.table(fk.parent.node!, parent.tableId);
    for (const [owner, columns] of [[table, fk.columns], [parent, fk.parentColumns ?? []]] as const)
      for (const { name, node } of columns) {
        const column = owner?.columns.find((c) => same(c.name, name));
        if (column && node) names.column(node, { tableId: owner!.tableId, columnId: column.columnId, named: true });
      }
  }
}

/** 外部キーが指す親の列。SQLite と同じく、主キーか、表の照合順序のままの一意索引でなければ、対応が取れない。 */
function parentKey(fk: ForeignKey, parent: TableSchema): readonly string[] | undefined {
  const width = fk.columns.length;
  const column = (columnId: number) => parent.columns.find((c) => c.columnId === columnId);
  const wanted = fk.parentColumns?.map((c) => asciiFold(c.name));
  const primary = parent.rowidMode === "hidden_rowid" ? parent.indexes.find((i) => i.origin === "pk")?.keyColumns : parent.pkColumns;
  if (!wanted) return primary?.length === width ? primary.map((k) => column(k.columnId)!.name) : undefined;
  const unique = parent.indexes.filter((i) => i.kind === "unique" && i.state === "public" && !i.whereExpr).map((i) => i.keyColumns);
  const found = [...(primary ? [primary] : []), ...unique].some(
    (key) =>
      key.length === width &&
      key.every((k) => {
        const c = column(k.columnId);
        return c !== undefined && k.collation === c.collation && wanted.includes(asciiFold(c.name));
      }),
  );
  return found ? fk.parentColumns!.map((c) => c.name) : undefined;
}

/**
 * PRAGMA foreign_key_check の答え [table, rowid, parent, fkid] を求める問い合わせ。外部キーを持つ表がなければ undefined。
 *
 * 宣言を効かせないので、親のない行はいつでもできる。行がどのシャードにあっても答えられるよう、普通の問い合わせとして組み立てる。
 */
export function foreignKeyCheckSql(tables: readonly TableSchema[], catalog: CatalogSnapshot): string | undefined {
  const text = (s: string) => `'${s.replaceAll("'", "''")}'`;
  const selects = tables.flatMap((table, t) => {
    const has = (name: string) => table.columns.some((c) => same(c.name, name));
    const rowid = table.rowidMode === "without_rowid" ? undefined : ["rowid", "_rowid_", "oid"].find((name) => !has(name));
    return tableForeignKeys(table).map((fk, id) => {
      const parent = catalog.tablesByFoldedName.get(asciiFold(fk.parent.name));
      const key = parent && parentKey(fk, parent);
      if (parent && !key) throw new SqlError(`foreign key mismatch - ${quoteIdent(table.name)} referencing ${quoteIdent(fk.parent.name)}`);
      const child = fk.columns.map((c) => `c.${quoteIdent(c.name)}`);
      const where = child.map((c) => `${c} IS NOT NULL`);
      // 親の表がなければ、NULL を含まない行は全て、親のない行である。
      if (key)
        where.push(`NOT EXISTS (SELECT 1 FROM ${quoteIdent(parent.name)} AS p WHERE ${key.map((k, i) => `p.${quoteIdent(k)} = ${child[i]}`).join(" AND ")})`);
      return `SELECT ${text(table.name)} AS "table", ${rowid ? `c.${rowid}` : "NULL"} AS rowid, ${text(fk.parent.name)} AS parent, ${id} AS fkid, ${t} AS t FROM ${quoteIdent(table.name)} AS c WHERE ${where.join(" AND ")}`;
    });
  });
  if (selects.length === 0) return undefined;
  return `SELECT "table", rowid, parent, fkid FROM (${selects.join(" UNION ALL ")}) ORDER BY t, rowid, fkid`;
}
