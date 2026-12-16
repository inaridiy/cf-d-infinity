import { decodeFullTableRow, encodeIndexKeyAndPayload } from "../codec/index-entry";
import {
  bytesToHex,
  decodeDataKeyHeader,
  decodeIndexKeyHeader,
  encodeDataTableSpan,
  encodeGlobalIndexPrefix,
  encodeIndexTableSpan,
  encodeUniqueIndexPrefix,
  prefixSpan,
} from "../codec/key";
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

/** 行の値から作る索引エントリ (`src/codec/index-entry.ts` の単一規約へ委譲)。 */
export function indexEntry(table: TableSchema, index: IndexSchema, value: Uint8Array): KvEntry {
  const { key, value: payload } = encodeIndexKeyAndPayload(table, index, decodeFullTableRow(table, value));
  return { key, value: payload };
}

/** 表の全キー。行とローカル索引 (d/) と、グローバル索引 (g/)・一意索引 (u/) の 3 区間で、キーの順に並ぶ。 */
export function tableSpans(tableId: number): KeySpan[] {
  return [encodeDataTableSpan(tableId), encodeIndexTableSpan("global", tableId), encodeIndexTableSpan("unique", tableId)];
}

/**
 * CREATE UNIQUE INDEX が書くエントリ。新しい索引を持つ表の行だけを同一時刻で読み、他の表のキーには触れない (軸 B)。
 * 読み終わるまでに並行した更新は prepare で検出する。一意でない索引の作成と索引の削除は online-ddl.ts が行う。
 */
export async function uniqueIndexWrites(tx: TxnHandle, next: CatalogSnapshot): Promise<WriteOp[]> {
  const changes: WriteOp[] = [];
  const unique = new Set<string>();
  for (const table of next.tablesById.values()) {
    const known = tx.catalog.tablesById.get(table.tableId)?.indexes.map((i) => i.indexId);
    const added = known ? table.indexes.filter((i) => !known.includes(i.indexId)) : [];
    if (!added.length) continue;
    for await (const { key, value } of tx.scanKv(encodeDataTableSpan(table.tableId))) {
      // 同じ区間には、その表のローカル索引のエントリも並んでいる。
      if (header(key)?.indexId !== 0) continue;
      for (const index of added) {
        const entry = indexEntry(table, index, value);
        // NULL を含むキーには既に主キーが付いている。
        const token = bytesToHex(entry.key);
        if (unique.has(token)) throw new ConstraintError("UNIQUE constraint failed: " + table.name);
        unique.add(token);
        changes.push({ kind: "put", ...entry });
      }
    }
  }
  return changes;
}
