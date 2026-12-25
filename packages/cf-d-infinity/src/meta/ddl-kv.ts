import { fillVirtualColumns, storedSlotsFor } from "../codec/generated";
import {
  MAX_INDEX_KEY_BYTES,
  decodeFullRawTableRow,
  encodeIndexKeyAndPayload,
  indexMatchesRow,
  sharesRowSpace,
  uniqueErrorMessage,
} from "../codec/index-entry";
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
import { isToastPointer, type RawRowValue } from "../codec/row";
import { hydrateRawRowAsync } from "../codec/toast";
import type { CatalogDdlMutation, CatalogSnapshot, IndexSchema, KeySpan, KvEntry, TableSchema, TxnHandle, WriteOp } from "../contracts/phase1";
import { KEYSPACE_START, KEYSPACE_END } from "../contracts/phase1";
import { ConstraintError, ResourceLimitError, SqlError } from "../errors";
import { collectColRefs } from "../sql/expr";
import type { Runtime } from "../runtime";
import { ConnectionState } from "../sql/connection-funcs";
import { checkPasses, rowExprContext } from "../sql/row-expr";
import { fitsStrictType } from "../sql/strict";
import type { SqlValue } from "../value";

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

/** 索引 1 本のエントリを全て含む最小の連続区間。ローカル索引と宣言した主キーの索引は行と混ざるので、表の d/ 区間になる。 */
export function indexSpan(index: IndexSchema): KeySpan {
  const { kind, tableId, indexId } = index;
  if (sharesRowSpace(index)) return encodeDataTableSpan(tableId);
  return prefixSpan((kind === "global" ? encodeGlobalIndexPrefix : encodeUniqueIndexPrefix)(tableId, indexId));
}

/** 索引の WHERE 述語列・キー列・主キー列に TOAST ポインタがあれば必要な列だけを水和し、64 KiB 超キーは即座に拒否する。 */
export function precheckToastIndexSlots(table: TableSchema, raw: readonly RawRowValue[], index: IndexSchema): {
  readonly whereToastSlots: number[];
  readonly keyToastSlots: number[];
  readonly oversizedKey: boolean;
} {
  const whereSlots = new Set<number>();
  if (index.whereExpr) collectColRefs(index.whereExpr, whereSlots);
  const whereToastSlots: number[] = [];
  for (const s of storedSlotsFor(table, [...whereSlots])) if (isToastPointer(raw[s] ?? null)) whereToastSlots.push(s);
  const keySlotSet = new Set<number>();
  // 式と VIRTUAL 列がキーに入れるのは計算した値なので、読む列そのものの大きさは問わない。
  const exprSlots = new Set<number>();
  for (const ic of index.keyColumns) ic.expr ? collectColRefs(ic.expr.expr, exprSlots) : keySlotSet.add(ic.slotIndex);
  for (const s of keySlotSet) if (storedSlotsFor(table, [s])[0] !== s) exprSlots.add(s);
  for (const pk of table.pkColumns) keySlotSet.add(pk.slotIndex);
  const keyToastSlots: number[] = [];
  let oversizedKey = false;
  for (const s of keySlotSet) {
    const v = raw[s] ?? null;
    if (isToastPointer(v)) {
      if (v.byteLen > MAX_INDEX_KEY_BYTES) oversizedKey = true;
      else keyToastSlots.push(s);
    }
  }
  for (const s of storedSlotsFor(table, [...exprSlots])) if (!keySlotSet.has(s) && isToastPointer(raw[s] ?? null)) keyToastSlots.push(s);
  return { whereToastSlots, keyToastSlots, oversizedKey };
}

/** 行の値から作る索引エントリ (`src/codec/index-entry.ts` の単一規約へ委譲)。部分索引の非該当行は `null`。 */
export function indexEntry(table: TableSchema, index: IndexSchema, value: Uint8Array): KvEntry | null {
  const raw = decodeFullRawTableRow(table, value);
  const { whereToastSlots, keyToastSlots, oversizedKey } = precheckToastIndexSlots(table, raw, index);
  if (whereToastSlots.length > 0 || keyToastSlots.length > 0) {
    throw new Error("unhydrated TOAST column in synchronous indexEntry");
  }
  if (!indexMatchesRow(table, index, raw as import("../value").SqlValue[])) return null;
  if (oversizedKey) throw new ResourceLimitError(`index key exceeds ${MAX_INDEX_KEY_BYTES} bytes`);
  const ent = encodeIndexKeyAndPayload(table, index, raw as import("../value").SqlValue[]);
  return ent ? { key: ent.key, value: ent.value } : null;
}

/** `TxnHandle` 経由で TOAST 列を必要に応じて水和しながら索引エントリを作る (Q9 取引内 CREATE INDEX 用)。 */
export async function indexEntryAsync(
  txn: TxnHandle,
  table: TableSchema,
  index: IndexSchema,
  rowKey: Uint8Array,
  value: Uint8Array,
): Promise<KvEntry | null> {
  let raw: RawRowValue[] = decodeFullRawTableRow(table, value);
  const { whereToastSlots, keyToastSlots, oversizedKey } = precheckToastIndexSlots(table, raw, index);
  if (whereToastSlots.length > 0) {
    raw = await hydrateRawRowAsync(txn, rowKey, raw, whereToastSlots);
  }
  if (!indexMatchesRow(table, index, raw as import("../value").SqlValue[])) return null;
  if (oversizedKey) throw new ResourceLimitError(`index key exceeds ${MAX_INDEX_KEY_BYTES} bytes`);
  if (keyToastSlots.length > 0) {
    raw = await hydrateRawRowAsync(txn, rowKey, raw, keyToastSlots);
  }
  const ent = encodeIndexKeyAndPayload(table, index, raw as import("../value").SqlValue[]);
  return ent ? { key: ent.key, value: ent.value } : null;
}

/** 一意索引 index の値が 2 行で重なったときの誤り。文面は SQLite と DML の検査 (exec/dml.ts) に揃える。 */
export function uniqueViolation(table: TableSchema, { keyColumns, name }: IndexSchema): ConstraintError {
  return new ConstraintError(uniqueErrorMessage(table, keyColumns, name));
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
 * ADD COLUMN が足した制約 (CHECK と、生成列の NOT NULL) を、既にある行が満たすかを確かめる。取引の中の CREATE INDEX と同じく、表の行を 1 つの時刻で読み、読んだ
 * 区間が確定時に検証されるので、並行して書かれた行も見落とさない。
 */
export async function verifyAddedColumn(tx: TxnHandle, next: CatalogSnapshot, op: CatalogDdlMutation, runtime: Runtime): Promise<void> {
  if (op.kind !== "add_column" || !op.verifyRows) return;
  // 空かどうかの判断も、表の区間を読んだことが確定時に検証される。古い版の Worker が先に行を確定していれば、この取引は
  // 確定できない。後なら、その書込は締め切られた版として断られ、新しい列を知ってから書き直す。
  const table = next.tablesById.get(op.boundTo!.tableId)!;
  const { notNull, declaredType } = op.column;
  const added = op.column.generated && (notNull || table.strict) ? op.boundTo!.slotCount : undefined;
  const refs = new Set<number>(added === undefined ? [] : [added]);
  for (const check of op.checks ?? []) collectColRefs(check.expr, refs);
  const stored = storedSlotsFor(table, [...refs]);
  const ctx = rowExprContext("check", runtime.now(), new ConnectionState(runtime));
  // 行だけを読む。同じ区間に並ぶ索引の項目 (ローカル索引、宣言した主キーの索引) は、Region に読み飛ばさせる。
  for await (const { key, value } of tx.scanKv(encodeDataTableSpan(table.tableId), { only: { tableId: table.tableId, kind: 0 } })) {
    if (header(key)?.indexId !== 0) continue;
    if (op.requireEmpty !== undefined) throw new SqlError(op.requireEmpty);
    const raw = await hydrateRawRowAsync(tx, key, decodeFullRawTableRow(table, value), stored);
    const slots = fillVirtualColumns(table, raw as SqlValue[], refs);
    // 文言と種類は SQLite (sqlite3AlterFinishAddColumn) に揃える。制約の名前は出ない。
    if (added !== undefined) {
      if (notNull && slots[added] === null) throw new SqlError("NOT NULL constraint failed");
      if (table.strict && !fitsStrictType(declaredType, slots[added]!)) throw new ConstraintError("constraint failed");
    }
    if (op.checks?.some((c) => !checkPasses(c, slots, ctx))) throw new SqlError("CHECK constraint failed");
  }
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
    // 同じ区間には、行と同じ slot に置く索引の項目も並んでいる。Region には行だけを読ませ、自分の未確定の書込はここで選ぶ。
    for await (const { key, value } of tx.scanKv(encodeDataTableSpan(table.tableId), { only: { tableId: table.tableId, kind: 0 } })) {
      if (header(key)?.indexId !== 0) continue;
      for (const index of added) {
        const entry = await indexEntryAsync(tx, table, index, key, value);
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
