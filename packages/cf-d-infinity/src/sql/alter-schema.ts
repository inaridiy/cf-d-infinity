// ALTER TABLE の RENAME TO・RENAME COLUMN・DROP COLUMN が、残りの定義 (表自身の文面・索引・外部キーで指す表・VIEW) に及ぼす変更。
//
// 定義の正本は文面で、束縛した形 (部分索引の述語など) はそこから導く。だから手順は 1 つで済む:
//   1. 表・索引・VIEW の文面を束縛し、どの字句がどの列・表を指すかを控える (NameRecorder)
//   2. 指す先が変わる字句だけを差し替える
//   3. 差し替えた文面を束縛し直し、読めなくなる定義があれば、全体を断る
// SQLite の renameColumnFunc・renameTableFunc・renameTableTest も同じ手順で、誤りの文言もそれに揃える。
//
// 表の行に束縛する式 (CHECK・生成列・式索引・部分索引の述語) も同じ道を通る。定義に新しい種類の式が増えたら、`bindCreateTable` か
// `bindCreateIndex` が NameRecorder を渡して束縛し、`derived` に加えれば、改名も、消せない列の検査も、そのまま効く。
//
// MetaDO の `mutate` が、変更を重ねる相手の定義そのものに対して呼ぶ。Worker が古い写しから作った文面を送ることはない。

import type { CatalogSnapshot, ColumnSchema, IndexSchema, TableSchema, TriggerSchema, ViewSchema } from "../contracts/phase1";
import { SqlError, UnsupportedError } from "../errors";
import { asciiFold } from "../value";
import { bindCreateIndex, bindCreateTable } from "./binder-ddl";
import { QUERY_BINDER_HOOKS } from "./binder-query";
import { BindState, type NameRecorder, type NameSource } from "./binder-scope";
import type { Node } from "./parser";
import { noteForeignKeys, tableForeignKeys } from "./foreign-keys";
import { applyEdits, dropColumnText, nameNode, parseSchemaText, renameToken, type TextEdit } from "./schema-text";
import { bindTriggerNames } from "./triggers";
import { bindView } from "./views";

export interface SchemaDefinitions {
  readonly tables: readonly TableSchema[];
  readonly views: readonly ViewSchema[];
  readonly triggers: readonly TriggerSchema[];
}

const same = (a: string, b: string): boolean => asciiFold(a) === asciiFold(b);

/** 文面 1 つの中で、表と列を指す字句。 */
class Names implements NameRecorder {
  private readonly columns = new Map<Node, NameSource>();
  private readonly tables = new Map<Node, number>();
  column(id: Node, source: NameSource): void {
    this.columns.set(id, source);
  }
  table(id: Node, tableId: number): void {
    this.tables.set(id, tableId);
  }
  columnIds(tableId: number, columnId: number): Node[] {
    return [...this.columns].filter(([, s]) => s.tableId === tableId && s.columnId === columnId).map(([id]) => id);
  }
  tableIds(tableId: number): Node[] {
    return [...this.tables].filter(([, id]) => id === tableId).map(([id]) => id);
  }
}

/** 束縛した定義 1 つ。derived は、文面から導く形 (CHECK・生成列・式索引・部分索引の述語)。 */
interface BoundDefinition<D = unknown> {
  readonly names: Names;
  readonly derived: Partial<D>;
}

/** 表の文面を、CREATE TABLE として調べ直す。仮想表には列の定義がないので、名前だけを見る。 */
function bindTableText(table: TableSchema, tables: readonly TableSchema[]): BoundDefinition<TableSchema> {
  const names = new Names();
  const create = parseSchemaText(table.sql!);
  names.table(nameNode(create.name), table.tableId);
  if (table.fts) return { names, derived: {} };
  noteForeignKeys(table, create, tables, names);
  const { checks, columns } = bindCreateTable(create, { table, names });
  return {
    names,
    derived: {
      ...(checks || table.checks ? { checks: checks ?? [] } : {}),
      columns: table.columns.map((c, i) => (columns[i]!.generated ? { ...c, generated: columns[i]!.generated } : c)),
    },
  };
}

/** 別の表の文面のうち、外部キーが指す名前だけを控える。親の表が変わっても、子の表は読めるままなので、束縛し直さない。 */
function bindReferences(table: TableSchema, tables: readonly TableSchema[]): BoundDefinition<TableSchema> {
  const names = new Names();
  noteForeignKeys(table, parseSchemaText(table.sql!), tables, names);
  return { names, derived: {} };
}

/** 索引の文面を、CREATE INDEX として調べ直す。 */
function bindIndexText(index: IndexSchema, catalog: CatalogSnapshot): BoundDefinition<IndexSchema> {
  const names = new Names();
  const create = parseSchemaText(index.sql!);
  names.table(create.table, index.tableId);
  const { columns, whereExpr, whereText } = bindCreateIndex(create, catalog, names);
  return {
    names,
    derived: {
      keyColumns: index.keyColumns.map((k, i) => (columns[i]!.expr ? { ...k, expr: columns[i]!.expr } : k)),
      ...(whereExpr ? { whereExpr, whereText } : {}),
    },
  };
}

/**
 * 表 tableId とその索引、それを外部キーで指す表、全ての VIEW を、`sqlite_master` に並ぶ順に束縛する。束縛できない定義があれば、SQLite と同じ文言で投げる
 * (when は " after rename" か " after drop column"、変更の前なら空)。関係のない VIEW が元から壊れているだけでも、SQLite と同じく断る。
 */
function bindDefinitions(defs: SchemaDefinitions, tableId: number, when: string): Map<object, BoundDefinition> {
  const catalog: CatalogSnapshot = {
    schemaEpoch: 0,
    tablesById: new Map(defs.tables.map((t) => [t.tableId, t])),
    tablesByFoldedName: new Map(defs.tables.map((t) => [asciiFold(t.name), t])),
    viewsByFoldedName: new Map(defs.views.map((v) => [asciiFold(v.name), v])),
  };
  const table = catalog.tablesById.get(tableId)!;
  const jobs: { rowid: number; what: string; key: object; bind: () => BoundDefinition }[] = [
    { rowid: table.schemaRowid!, what: `table ${table.name}`, key: table, bind: () => bindTableText(table, defs.tables) },
  ];
  for (const index of table.indexes) {
    if (index.sql === undefined) continue;
    jobs.push({ rowid: index.schemaRowid!, what: `index ${index.name}`, key: index, bind: () => bindIndexText(index, catalog) });
  }
  for (const child of defs.tables) {
    if (child === table || !tableForeignKeys(child).some((fk) => same(fk.parent.name, table.name))) continue;
    jobs.push({ rowid: child.schemaRowid!, what: `table ${child.name}`, key: child, bind: () => bindReferences(child, defs.tables) });
  }
  for (const view of defs.views) {
    const bind = (): BoundDefinition => {
      const names = new Names();
      bindView(view, new BindState(catalog, QUERY_BINDER_HOOKS), names);
      return { names, derived: {} };
    };
    jobs.push({ rowid: view.schemaRowid, what: `view ${view.name}`, key: view, bind });
  }
  for (const trigger of defs.triggers) {
    const bind = (): BoundDefinition => {
      const names = new Names();
      bindTriggerNames(trigger, catalog, names);
      return { names, derived: {} };
    };
    jobs.push({ rowid: trigger.schemaRowid, what: `trigger ${trigger.name}`, key: trigger, bind });
  }
  const out = new Map<object, BoundDefinition>();
  for (const job of jobs.sort((a, b) => a.rowid - b.rowid)) {
    try {
      out.set(job.key, job.bind());
    } catch (e) {
      if (!(e instanceof SqlError) || e instanceof UnsupportedError) throw e;
      throw new SqlError(`error in ${job.what}${when}: ${e.message}`);
    }
  }
  return out;
}

/** table を changed に替え、文面を差し替えた定義を作り、読めることを確かめる。 */
function rewrite(
  defs: SchemaDefinitions,
  table: TableSchema,
  changed: Partial<TableSchema>,
  edits: (names: Names, sql: string) => TextEdit[],
): SchemaDefinitions {
  const bound = bindDefinitions(defs, table.tableId, "");
  const text = (key: object, sql: string) => applyEdits(sql, edits(bound.get(key)!.names, sql));
  const indexes = table.indexes.map((old, i) => {
    const index = changed.indexes?.[i] ?? old;
    return old.sql === undefined ? index : { ...index, sql: text(old, old.sql) };
  });
  const next: SchemaDefinitions = {
    tables: defs.tables.map((t) =>
      t === table ? { ...t, ...changed, sql: text(t, t.sql!), indexes } : bound.has(t) ? { ...t, sql: text(t, t.sql!) } : t,
    ),
    views: defs.views.map((v) => ({ ...v, sql: text(v, v.sql) })),
    triggers: defs.triggers.map((t) => ({ ...t, sql: text(t, t.sql) })),
  };
  return validated(next, table.tableId, " after rename");
}

/** 変更の後の定義が全て読めることを確かめ、文面から導く形を作り直す。 */
function validated(defs: SchemaDefinitions, tableId: number, when: string): SchemaDefinitions {
  const bound = bindDefinitions(defs, tableId, when);
  const derived = (t: TableSchema): TableSchema => ({
    ...t,
    ...bound.get(t)!.derived,
    indexes: t.indexes.map((i) => ({ ...i, ...bound.get(i)?.derived })),
  });
  return { ...defs, tables: defs.tables.map((t) => (t.tableId === tableId ? derived(t) : t)) };
}

/** `ALTER TABLE table RENAME TO newName`。制約の自動索引の名前は、表の名前を含むので一緒に替わる。 */
export function renameTable(defs: SchemaDefinitions, table: TableSchema, newName: string): SchemaDefinitions {
  const oldPrefix = `sqlite_autoindex_${table.name}_`;
  const indexes = table.indexes.map((i) =>
    (i.origin ?? "user") !== "user" && i.name.startsWith(oldPrefix)
      ? { ...i, name: `sqlite_autoindex_${newName}_${i.name.slice(oldPrefix.length)}` }
      : i,
  );
  return rewrite(defs, table, { name: newName, indexes }, (names, sql) =>
    names.tableIds(table.tableId).map((id) => renameToken(sql, id, newName, true)),
  );
}

function findColumn(table: TableSchema, name: string): ColumnSchema {
  const column = table.columns.find((c) => same(c.name, name));
  if (!column) throw new SqlError(`no such column: "${name}"`);
  return column;
}

/** `ALTER TABLE table RENAME COLUMN oldName TO newName`。quoted は、文で newName を引用して書いたか。 */
export function renameColumn(
  defs: SchemaDefinitions,
  table: TableSchema,
  oldName: string,
  newName: string,
  quoted: boolean,
): SchemaDefinitions {
  if (table.fts) throw new SqlError(`cannot rename columns of virtual table "${table.name}"`);
  const { columnId } = findColumn(table, oldName);
  const columns = table.columns.map((c) => (c.columnId === columnId ? { ...c, name: newName } : c));
  return rewrite(defs, table, { columns }, (names, sql) =>
    names.columnIds(table.tableId, columnId).map((id) => renameToken(sql, id, newName, quoted)),
  );
}

/**
 * `ALTER TABLE table DROP COLUMN name`。行は書き直さない。列のスロットを欠番にするので、残りの列のスロットは動かず、前の版で
 * 書いた行もそのまま読める。欠番の値は誰も読まず、その行の次の更新で NULL になる。
 */
export function dropColumn(defs: SchemaDefinitions, table: TableSchema, name: string): SchemaDefinitions {
  if (table.fts) throw new SqlError(`cannot drop column from virtual table "${table.name}"`);
  const { columnId } = findColumn(table, name);
  const inPrimaryKey =
    table.pkColumns.some((k) => k.columnId === columnId) ||
    table.indexes.some((i) => i.origin === "pk" && i.keyColumns.some((k) => k.columnId === columnId));
  if (inPrimaryKey) throw new SqlError(`cannot drop PRIMARY KEY column: "${name}"`);
  if (declaredUnique(table, name)) throw new SqlError(`cannot drop UNIQUE column: "${name}"`);
  if (table.columns.length === 1) throw new SqlError(`cannot drop column "${name}": no other columns exist`);
  bindDefinitions(defs, table.tableId, "");
  const changed: TableSchema = {
    ...table,
    sql: dropColumnText(table.sql!, table.columns.findIndex((c) => c.columnId === columnId)),
    columns: table.columns.filter((c) => c.columnId !== columnId),
    physicalSlots: table.physicalSlots.map((s) => (s.columnId === columnId ? { ...s, dropped: true, defaultValue: null } : s)),
  };
  // 索引・表の制約・VIEW が列を使っていれば、束縛し直したときの誤りになる。
  return validated({ ...defs, tables: defs.tables.map((t) => (t === table ? changed : t)) }, table.tableId, " after drop column");
}

/** 列の定義そのものに UNIQUE と書いた列か。表の制約の UNIQUE は、消した後の検査が別の文言で断る (SQLite と同じ)。 */
function declaredUnique(table: TableSchema, name: string): boolean {
  const elements = parseSchemaText(table.sql!).columns.expr.items as Node[];
  const column = elements.find((e) => e.type === "column_definition" && same(e.name.name, name));
  return (column?.constraints as Node[]).some((c) => (c.type === "constraint" ? c.constraint : c).type === "constraint_unique");
}
