import {
  decodeDataKeyHeader,
  decodeIndexKeyHeader,
  encodeDataTableSpan,
  encodeGlobalIndexKey,
  encodeGlobalIndexPrefix,
  encodeIndexTableSpan,
  encodeLocalIndexKey,
  encodeUniqueIndexKey,
  encodeUniqueIndexPrefix,
  prefixSpan,
  slot16Of,
} from "../codec/key";
import { decodeRow, encodeRow } from "../codec/row";
import type { CatalogSnapshot, IndexSchema, KeySpan, KvEntry, TableSchema, TxnHandle, WriteOp } from "../contracts/phase1";
import { KEYSPACE_START, KEYSPACE_END } from "../contracts/phase1";
import { ConstraintError } from "../errors";

export const wholeSpace = { startKey: KEYSPACE_START, endKey: KEYSPACE_END };

/** `d/`・`g/`・`u/` キーの表 ID と索引 ID (`d/` の行データは 0)、および符号化タプルの開始位置。 */
export function header(key: Uint8Array) {
  const d = decodeDataKeyHeader(key);
  if (d) return { tableId: d.tableId, indexId: d.kind, tupleOffset: d.tupleOffset };
  const g = decodeIndexKeyHeader(key);
  if (g) return { tableId: g.tableId, indexId: g.indexId, tupleOffset: g.tupleOffset };
  return undefined;
}

/** 索引 1 本のエントリを全て含む最小の連続区間。ローカル索引は行と混ざるので、表の d/ 区間になる。 */
export function indexSpan({ kind, tableId, indexId }: IndexSchema): KeySpan {
  if (kind === "local") return encodeDataTableSpan(tableId);
  return prefixSpan((kind === "global" ? encodeGlobalIndexPrefix : encodeUniqueIndexPrefix)(tableId, indexId));
}

/** 行の値から作る索引エントリ。 */
export function indexEntry(table: TableSchema, index: IndexSchema, value: Uint8Array): KvEntry {
  const decoded = decodeRow(value);
  const slots = table.physicalSlots.map((slot, i) => (i < decoded.length ? decoded[i]! : slot.defaultValue));
  const columns = index.keyColumns,
    pk = table.pkColumns;
  const keys = columns.map((c) => slots[c.slotIndex]!),
    ids = pk.map((c) => slots[c.slotIndex]!);
  const tail = [
    keys,
    ids,
    columns.map((c) => c.dir),
    pk.map((c) => c.dir),
    columns.map((c) => c.collation),
    pk.map((c) => c.collation),
  ] as const;
  const key =
    index.kind === "unique"
      ? encodeUniqueIndexKey(table.tableId, index.indexId, ...tail)
      : index.kind === "global"
        ? encodeGlobalIndexKey(table.tableId, index.indexId, ...tail)
        : encodeLocalIndexKey(table.tableId, slot16Of(ids[0]!, pk[0]!.collation), index.indexId, ...tail);
  return { key, value: encodeRow(index.kind === "unique" ? [...keys, ...ids] : keys) };
}

// 索引の集合が変わる表、または消える表だけを読む。その表の d/ 区間 (行とローカル索引) と g/・u/ の表区間に限り、
// 他の表のキーには一切触れない (軸 B: テーブル隔離)。
function affectedSpans(prev: CatalogSnapshot, next: CatalogSnapshot): KeySpan[] {
  const spans: KeySpan[] = [];
  for (const before of prev.tablesById.values()) {
    const after = next.tablesById.get(before.tableId);
    const ids = (t: TableSchema | undefined) => (t?.indexes ?? []).map((i) => i.indexId).sort((a, b) => a - b).join();
    if (after && ids(before) === ids(after)) continue;
    spans.push(
      encodeDataTableSpan(before.tableId),
      encodeIndexTableSpan("global", before.tableId),
      encodeIndexTableSpan("unique", before.tableId),
    );
  }
  return spans;
}

// 非オンライン DDL (DROP TABLE と CREATE UNIQUE INDEX)。対象の表の区間だけを同一時刻で読み、読み終わるまでに並行した
// 更新を prepare で検出する。一意でない索引の作成と索引の削除は online-ddl.ts が行う。
export async function ddlWrites(tx: TxnHandle, next: CatalogSnapshot): Promise<WriteOp[]> {
  const changes: WriteOp[] = [];
  const unique = new Set<string>();
  for (const span of affectedSpans(tx.catalog, next)) {
    for await (const { key, value } of tx.scanKv(span)) {
      const h = header(key);
      if (!h) continue;
      const prev = tx.catalog.tablesById.get(h.tableId),
        table = next.tablesById.get(h.tableId);
      if (!prev) continue;
      if (!table) changes.push({ kind: "delete", key });
      else if (h.indexId === 0) {
        for (const index of table.indexes) {
          if (prev.indexes.some((i) => i.indexId === index.indexId)) continue;
          const entry = indexEntry(table, index, value);
          if (index.kind === "unique") {
            // NULL を含むキーには既に主キーが付いている。
            const token = entry.key.join(",");
            if (unique.has(token)) throw new ConstraintError("UNIQUE constraint failed: " + table.name);
            unique.add(token);
          }
          changes.push({ kind: "put", ...entry });
        }
      }
    }
  }
  return changes;
}
