// DDL を束縛した時の表の形と、適用する時の照合 (I4)。
//
// CREATE INDEX の式と WHERE、ADD COLUMN の CHECK と生成列は、列の番号と置き場所を指す。文面も、束縛した時の列の名前で書かれている。
// 束縛してから適用するまでに別の DDL が列の名前や並びを変えていれば、そのまま適用すると、sqlite_master の文面と働きが食い違う。
// 自動確定・オンライン DDL・取引の中の DDL はどれもカタログの変更規則 (meta-kernel.ts の mutate) を通るので、照合はそこで 1 度だけ行う。
// 版の番号でなく形を比べるので、関係のない DDL と重なっただけの文はやり直しにならない。

import type { BoundTable, TableSchema } from "../contracts/phase1";

export function boundTableOf({ tableId, physicalSlots, columns }: TableSchema): BoundTable {
  return { tableId, slotCount: physicalSlots.length, columns: columns.map(({ columnId, name }) => ({ columnId, name })) };
}

/** 束縛した時から、表の列が変わっていないか。 */
export function isStillBound(table: TableSchema, bound: BoundTable): boolean {
  return (
    table.tableId === bound.tableId &&
    table.physicalSlots.length === bound.slotCount &&
    table.columns.length === bound.columns.length &&
    table.columns.every((c, i) => c.columnId === bound.columns[i]!.columnId && c.name === bound.columns[i]!.name)
  );
}
