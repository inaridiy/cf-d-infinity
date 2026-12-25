// CREATE TABLE … AS SELECT の束縛。SQLite (build.c の sqlite3EndTable) と同じく、SELECT の列から CREATE TABLE の文面を作り、
// 以後はその文面で普通の表を作ったのと同じに扱う。sqlite_master・PRAGMA・ALTER TABLE は、AS SELECT だったことを知らない。

import type { CatalogSnapshot } from "../contracts/phase1";
import { asciiFold, type Affinity } from "../value";
import { bindCreateTable, rejectReservedName } from "./binder-ddl";
import { bindQueryNode } from "./binder-query";
import { unwrapSchemaObject, type BindState } from "./binder-scope";
import type { Node } from "./parser";
import { AFFINITY_NAMES, derivedTableColumns, type BoundCreateTableAsStmt } from "./plan";
import { columnOrigin } from "./views";
import { newTableText, parseSchemaText } from "./schema-text";

/** `CREATE TABLE … AS SELECT` なら、その SELECT。 */
export const createTableAsQuery = (stmt: Node): Node | undefined =>
  !stmt.kind && stmt.clauses?.[0]?.type === "as_clause" ? stmt.clauses[0].expr : undefined;

/** 列の型の名前。親和性のない式と、BLOB 親和性の列には、型を書かない。 */
const typeName = (affinity: Affinity | null): string => (affinity === null || affinity === "BLOB" ? "" : AFFINITY_NAMES[affinity]);

export function bindCreateTableAs(stmt: Node, query: Node, catalog: CatalogSnapshot, state: BindState): BoundCreateTableAsStmt {
  const { name } = unwrapSchemaObject(stmt.name);
  rejectReservedName(name);
  const mutation = (columns: Parameters<typeof newTableText>[1]) =>
    ({ ...bindCreateTable(parseSchemaText(newTableText(name, columns))), ifNotExists: Boolean(stmt.ifNotExistsKw) }) as const;
  const folded = asciiFold(name);
  const taken =
    catalog.tablesByFoldedName.has(folded) ||
    catalog.viewsByFoldedName?.has(folded) ||
    [...catalog.tablesById.values()].some((t) => t.indexes.some((i) => asciiFold(i.name) === folded));
  // SQLite は、名前が既にあれば SELECT を見ない。断るか何もしないかは、カタログの変更規則 (mutate) が決める。実行の時に版が
  // 進んでいれば束縛からやり直すので、この仮の列の表ができることはない。
  if (taken) return { kind: "create_table_as", mutation: mutation([{ name: "x", type: "" }]) };
  const source = bindQueryNode(query, state, []);
  const columns = derivedTableColumns(source, undefined).map((c) => ({ name: c.name, type: typeName(c.affinity) }));
  return { kind: "create_table_as", mutation: mutation(columns), source, verbatim: columns.map((_, i) => columnOrigin(source, i)?.flexNum === true) };
}
