import {
  encodeGlobalIndexKey,
  encodeLocalIndexKey,
  encodeUniqueIndexKey,
  KEY_PREFIX_DATA,
  KEY_PREFIX_GLOBAL_INDEX,
  KEY_PREFIX_UNIQUE_INDEX,
  slot16Of,
} from "../codec/key";
import { decodeRow, encodeRow } from "../codec/row";
import type { CatalogSnapshot, IndexSchema, TableSchema, TxnHandle, WriteOp } from "../contracts/phase1";
import { KEYSPACE_START, KEYSPACE_END } from "../contracts/phase1";
import { ConstraintError } from "../errors";

export const wholeSpace = { startKey: KEYSPACE_START, endKey: KEYSPACE_END };

export function header(key: Uint8Array) {
  const offset =
    key[0] === KEY_PREFIX_DATA
      ? 3
      : key[0] === KEY_PREFIX_GLOBAL_INDEX || key[0] === KEY_PREFIX_UNIQUE_INDEX
        ? 1
        : 0;
  if (!offset || key.length < offset + 8) return;
  const dv = new DataView(key.buffer, key.byteOffset + offset, 8);
  return { tableId: dv.getUint32(0), indexId: dv.getUint32(4), tupleOffset: offset + 8 };
}

function indexEntry(table: TableSchema, index: IndexSchema, value: Uint8Array): WriteOp {
  const decoded = decodeRow(value);
  const slots = table.physicalSlots.map((slot, i) => (i < decoded.length ? decoded[i]! : slot.defaultValue));
  const columns = index.keyColumns,
    pk = table.pkColumns;
  const keys = columns.map((c) => slots[c.slotIndex]!),
    ids = pk.map((c) => slots[c.slotIndex]!);
  const args = [
    table.tableId,
    index.indexId,
    keys,
    ids,
    columns.map((c) => c.dir),
    pk.map((c) => c.dir),
    columns.map((c) => c.collation),
    pk.map((c) => c.collation),
  ] as const;
  const key =
    index.kind === "unique"
      ? encodeUniqueIndexKey(...args)
      : index.kind === "global"
        ? encodeGlobalIndexKey(...args)
        : encodeLocalIndexKey(slot16Of(ids[0]!, pk[0]!.collation), ...args);
  return { kind: "put", key, value: encodeRow(index.kind === "unique" ? [...keys, ...ids] : keys) };
}

// 非オンライン DDL。全域を同一時刻で読み、読み終わるまでに並行した更新を prepare で検出する。
export async function ddlWrites(tx: TxnHandle, next: CatalogSnapshot): Promise<WriteOp[]> {
  const changes: WriteOp[] = [];
  const unique = new Set<string>();
  for await (const { key, value } of tx.scanKv(wholeSpace)) {
    const h = header(key);
    if (!h) continue;
    const prev = tx.catalog.tablesById.get(h.tableId),
      table = next.tablesById.get(h.tableId);
    if (!prev) continue;
    if (!table || (h.indexId !== 0 && !table.indexes.some((i) => i.indexId === h.indexId))) {
      changes.push({ kind: "delete", key });
    } else if (h.indexId === 0) {
      for (const index of table.indexes) {
        if (prev.indexes.some((i) => i.indexId === index.indexId)) continue;
        const op = indexEntry(table, index, value);
        if (index.kind === "unique") {
          // NULL を含むキーには既に主キーが付いている。
          const token = op.key.join(",");
          if (unique.has(token)) throw new ConstraintError("UNIQUE constraint failed: " + table.name);
          unique.add(token);
        }
        changes.push(op);
      }
    }
  }
  return changes;
}
