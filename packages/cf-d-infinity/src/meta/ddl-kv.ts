import { decodeFullTableRow, encodeIndexKeyAndPayload } from "../codec/index-entry";
import {
  bytesToHex,
  decodeDataKeyHeader,
  decodeFtsKeyHeader,
  decodeIndexKeyHeader,
  encodeDataTableSpan,
  encodeFtsTableSpan,
  encodeGlobalIndexPrefix,
  encodeIndexTableSpan,
  encodeUniqueIndexPrefix,
  prefixSpan,
} from "../codec/key";
import type { CatalogSnapshot, IndexSchema, KeySpan, KvEntry, TableSchema, TxnHandle, WriteOp } from "../contracts/phase1";
import { KEYSPACE_START, KEYSPACE_END } from "../contracts/phase1";
import { ConstraintError } from "../errors";

export const wholeSpace = { startKey: KEYSPACE_START, endKey: KEYSPACE_END };

/** `d/`・`f/`・`g/`・`u/` キーの表 ID・空間種別・索引 ID (`d/` の行データは 0、`f/` は -1)、およびタプル開始位置。 */
export function header(key: Uint8Array):
  | { readonly space: "d" | "f" | "g" | "u"; readonly tableId: number; readonly indexId: number; readonly tupleOffset: number }
  | undefined {
  const d = decodeDataKeyHeader(key);
  if (d) return { space: "d", tableId: d.tableId, indexId: d.kind, tupleOffset: d.tupleOffset };
  const f = decodeFtsKeyHeader(key);
  if (f) return { space: "f", tableId: f.tableId, indexId: -1, tupleOffset: f.tupleOffset };
  const g = decodeIndexKeyHeader(key);
  if (g) return { space: g.prefix === 0x67 ? "g" : "u", tableId: g.tableId, indexId: g.indexId, tupleOffset: g.tupleOffset };
  return undefined;
}

/** 索引 1 本のエントリを全て含む最小の連続区間。ローカル索引は行と混ざるので、表の d/ 区間になる。 */
export function indexSpan({ kind, tableId, indexId }: IndexSchema): KeySpan {
  if (kind === "local") return encodeDataTableSpan(tableId);
  return prefixSpan((kind === "global" ? encodeGlobalIndexPrefix : encodeUniqueIndexPrefix)(tableId, indexId));
}

/** 行の値から作る索引エントリ (`src/codec/index-entry.ts` の単一規約へ委譲)。部分索引の非該当行は `null`。 */
export function indexEntry(table: TableSchema, index: IndexSchema, value: Uint8Array): KvEntry | null {
  const ent = encodeIndexKeyAndPayload(table, index, decodeFullTableRow(table, value));
  return ent ? { key: ent.key, value: ent.value } : null;
}

/** 一意索引 index の値が 2 行で重なったときの誤り。文面は SQLite と DML の検査 (exec/dml.ts) に揃える。 */
export function uniqueViolation(table: TableSchema, { keyColumns }: IndexSchema): ConstraintError {
  const names = keyColumns.map(({ slotIndex }) => `${table.name}.${table.columns.find((c) => c.slotIndex === slotIndex)?.name ?? "rowid"}`);
  return new ConstraintError("UNIQUE constraint failed: " + names.join(", "));
}

/** 表の全キー。行とローカル索引 (d/)、FTS5 (f/)、グローバル索引 (g/)、一意索引 (u/) の 4 区間で、キーの順に並ぶ。 */
export function tableSpans(tableId: number): KeySpan[] {
  return [
    encodeDataTableSpan(tableId),
    encodeFtsTableSpan(tableId),
    encodeIndexTableSpan("global", tableId),
    encodeIndexTableSpan("unique", tableId),
  ];
}

/**
 * 取引の中の CREATE INDEX が書くエントリ (Q9)。新しい索引を持つ表の行だけを、取引の未確定の書込も含めて 1 つの時刻で読み、他の
 * 表のキーには触れない (軸 B)。読んだ区間は確定時に検証されるので、並行した更新を見落とさない。索引は取引の手元の版では
 * 最初から public で、以後の文が自分で保つ。取引の外の CREATE INDEX と DROP INDEX は online-ddl.ts が行う。
 */
export async function stagedIndexWrites(tx: TxnHandle, next: CatalogSnapshot): Promise<WriteOp[]> {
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
        if (!entry) continue;
        // 一意でない索引のキーと、NULL を含む一意キーには、主キーが付いているので重ならない。
        const token = bytesToHex(entry.key);
        if (unique.has(token)) throw uniqueViolation(table, index);
        unique.add(token);
        changes.push({ kind: "put", ...entry });
      }
    }
  }
  return changes;
}
