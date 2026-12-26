// 行データと索引エントリの符号化規約を 1 か所に集める (規則 1 / 不変条件 I5)。
//
// DML (行の書込と一意性検査)・Coprocessor (行の復号と索引からの行キー復元)・DDL (索引の backfill) は、同じ行から
// 同じバイト列を作らなければならない。どこか 1 か所だけ規約が変わると、索引と行が食い違ったまま気付かれない。
// そこで規約をここに置き、各層はこの関数だけを呼ぶ。
//
// 規約:
// - データ行 (`d/<tableId><slot>/0` + enc(pk)): `value = encodeRow(physicalSlots)`。
//   `slot` は主キー第 1 列の値 (その列の照合で正規化) から決める。
//   `ADD COLUMN` より前に書いた行は末尾のスロットを持たないので、復号時にカタログの既定値で補う。
// - ローカル索引 (`d/<tableId><slot>/<indexId>` + enc(idx) + enc(pk)): 行と同じ `slot` に置く。
//   `value = encodeRow(idxValues)`。
// - グローバル索引 (`g/<tableId><indexId>` + enc(idx) + enc(pk)): `value = encodeRow(idxValues)`。
// - 一意索引 (`u/<tableId><indexId>` + enc(idx) + 0x00、NULL か NaN を含むときは 0x01 + enc(pk)):
//   `value = encodeRow([...idxValues, ...pkValues])`。値側の主キーから対象の行キーを組み立てる。
// - 宣言した主キーの索引 (主キーを宣言した rowid の表の、origin "pk" の一意索引。`d/<tableId><slot>/<indexId>` + 一意索引と同じ後ろ):
//   値も一意索引と同じ。`slot` は鍵の先頭の列の値のハッシュ。その表の行の `slot` は rowid の下位の桁で、自動採番の rowid は
//   項目と同じ slot になるように作る (key.ts の placesRowsByRowid)。項目と行が同じ slot にあることは、読む側の前提にしない。

import {
  KEY_PREFIX_UNIQUE_INDEX,
  bytesEqual,
  decodeDataKeyHeader,
  decodeIndexKeyHeader,
  decodeKeyTuple,
  encodeDataRowKey,
  encodeGlobalIndexKey,
  encodeGlobalIndexPrefix,
  encodeKeyIndexKey,
  encodeLocalIndexKey,
  encodeLocalIndexPrefix,
  encodeUniqueIndexKey,
  encodeUniqueIndexPrefix,
  hashSlotOf,
  nextKeyAfter,
  placesRowsByRowid,
  prefixEnd,
  rowidSlot,
  slotOf,
} from "./key";
import {
  decodeRow,
  decodeRawRow,
  encodeRow,
  type RawRowValue,
} from "./row";
import { fillVirtualColumns, hasVirtualColumns, storedSlotsFor } from "./generated";
import type { IndexColumnSpec, IndexSchema, KeyFollow, KeySpan, TableSchema } from "../contracts/phase1";
import { ConflictError, PredicateEvalError, ResourceLimitError, SnapshotTooOldError } from "../errors";
import { collectColRefs, passesSync, type EvalContext } from "../sql/expr";
import { evalRowExpr, rowExprContext } from "../sql/row-expr";
import type { BoundExpr } from "../sql/expr-ir";
import type { SqlValue } from "../value";

/** 索引キー単体の最大バイト数 (64 KiB)。超えれば配置非依存に ResourceLimitError を返す (Q11)。 */
export const MAX_INDEX_KEY_BYTES = 64 * 1024;

/**
 * 宣言した主キーの索引か (主キーを宣言した rowid の表の、origin "pk" の一意索引)。
 * その項目は `u/` ではなく、鍵の先頭の列のハッシュの slot (`d | 表 | slot | indexId | …`) に置く。行もその slot に来るように rowid を
 * 採番する (key.ts の placesRowsByRowid) ので、鍵で 1 行を引く読取は 1 つの Region で済む。
 */
export function isKeyIndex(index: Pick<IndexSchema, "origin">): boolean {
  return index.origin === "pk";
}

/**
 * 行 rowSlots の、宣言した主キーの索引の項目を置く slot。rowid の採番に渡して、行を同じ slot に置く (key.ts の rowidOf)。
 * その索引のない表では undefined。
 */
export function keyEntrySlot(table: TableSchema, rowSlots: readonly SqlValue[]): number | undefined {
  if (!placesRowsByRowid(table)) return undefined;
  const index = table.indexes.find(isKeyIndex)!;
  const first = index.keyColumns[0]!;
  const keyRow = withVirtualColumns(table, rowSlots, () => indexKeySlots(index));
  return hashSlotOf(indexKeyValue(first, keyRow), first.collation);
}

/** 索引の項目が、表の行と同じ `d | 表 | slot | …` の空間にあるか (ローカル索引と、宣言した主キーの索引)。 */
export function sharesRowSpace(index: Pick<IndexSchema, "kind" | "origin">): boolean {
  return index.kind === "local" || isKeyIndex(index);
}

/**
 * 鍵の先頭の列の値が first の項目の、キーの頭 (鍵の値の手前まで)。slot に置く索引は、その値から slot が決まる:
 * ローカル索引は行の slot (先頭の列は主キーの先頭の列)、宣言した主キーの索引は値のハッシュの slot。
 */
export function indexKeyHeader(table: TableSchema, index: IndexSchema, first: SqlValue): Uint8Array {
  const collation = index.keyColumns[0]?.collation ?? "BINARY";
  if (index.kind === "local") return encodeLocalIndexPrefix(table.tableId, slotOf(table, first, collation), index.indexId);
  if (isKeyIndex(index)) return encodeLocalIndexPrefix(table.tableId, hashSlotOf(first, collation), index.indexId);
  return (index.kind === "unique" ? encodeUniqueIndexPrefix : encodeGlobalIndexPrefix)(table.tableId, index.indexId);
}

/** 一意索引の全列の値 (NULL も NaN も含まない) が決める、ただ 1 つのキー。 */
export function encodeUniquePointKey(table: TableSchema, index: IndexSchema, values: readonly SqlValue[]): Uint8Array {
  const dirs = index.keyColumns.map((k) => k.dir);
  const colls = index.keyColumns.map((k) => k.collation);
  return (isKeyIndex(index) ? encodeKeyIndexKey : encodeUniqueIndexKey)(table.tableId, index.indexId, values, [], dirs, [], colls);
}

/** 表 table の、宣言した主キーの索引 index を点で読むときの follow。その索引でなければ undefined。 */
export function keyFollowOf(table: TableSchema, index: IndexSchema | undefined): KeyFollow | undefined {
  return index && isKeyIndex(index) ? { tableId: table.tableId, indexId: index.indexId } : undefined;
}

/** follow (いくつかの表のものを並べてもよい) の指す索引の項目 (キーと値) から、その行のキーを作る。どの索引の項目でもなければ null。 */
export function rowKeyOfKeyEntry(follows: KeyFollow | readonly KeyFollow[], key: Uint8Array, value: Uint8Array): Uint8Array | null {
  const h = decodeDataKeyHeader(key);
  if (!h || h.kind === 0) return null;
  const follow = "tableId" in follows ? follows : follows.find((f) => f.tableId === h.tableId && f.indexId === h.kind);
  if (!follow || h.tableId !== follow.tableId || h.kind !== follow.indexId) return null;
  const values = decodeRow(value);
  const rowid = values[values.length - 1];
  if (!rowid || rowid.tag !== "int") return null;
  return encodeDataRowKey(follow.tableId, rowidSlot(rowid.value), [rowid]);
}

/** 索引エントリ 1 件のキーと値。 */
export interface IndexEntryEncoding {
  readonly key: Uint8Array;
  readonly value: Uint8Array;
  /**
   * 索引列の値が NULL か NaN を含むか。一意索引ではこのエントリが一意性を課さない (SQLite と同じく衝突しない)
   * ことを表す。
   */
  readonly hasNull: boolean;
}

/** 物理スロット `slot` の値。行がそのスロットを持たなければ (`ADD COLUMN` 前の行) カタログの既定値。 */
export function slotValueOrDefault(table: TableSchema, decoded: readonly SqlValue[], slot: number): SqlValue {
  return slot < decoded.length ? decoded[slot]! : (table.physicalSlots[slot]?.defaultValue ?? null);
}

/** 物理スロット `slot` の生値 (`ToastPointer` 含む)。行がそのスロットを持たなければカタログ既定値。 */
export function rawSlotValueOrDefault(table: TableSchema, decoded: readonly RawRowValue[], slot: number): RawRowValue {
  return slot < decoded.length ? decoded[slot]! : (table.physicalSlots[slot]?.defaultValue ?? null);
}

/** データ行の値を物理全スロットへ生復号する (`ToastPointer` を水和せずに保持)。 */
export function decodeFullRawTableRow(table: TableSchema, encodedRow: Uint8Array): RawRowValue[] {
  const decoded = decodeRawRow(encodedRow);
  const slotCount = table.physicalSlots.length;
  if (decoded.length === slotCount) return decoded;
  const out: RawRowValue[] = new Array(slotCount);
  for (let i = 0; i < slotCount; i++) out[i] = rawSlotValueOrDefault(table, decoded, i);
  return out;
}

/** データ行の値を物理全スロットへ復号する。末尾の欠けたスロットは `physicalSlots[i].defaultValue` で補う。 */
export function decodeFullTableRow(table: TableSchema, encodedRow: Uint8Array): SqlValue[] {
  const decoded = decodeRow(encodedRow);
  const slotCount = table.physicalSlots.length;
  if (decoded.length === slotCount) return decoded;
  const out: SqlValue[] = new Array(slotCount);
  for (let i = 0; i < slotCount; i++) out[i] = slotValueOrDefault(table, decoded, i);
  return out;
}

/** 主キーの値の並びからデータ行キー (`d/.../0` + enc(pk)) を作る。 */
export function encodeDataKeyForPk(table: TableSchema, pkValues: readonly SqlValue[]): Uint8Array {
  const pkDirs = table.pkColumns.map((c) => c.dir);
  const pkColls = table.pkColumns.map((c) => c.collation);
  const slot = slotOf(table, pkValues[0] ?? null, pkColls[0] ?? "BINARY");
  return encodeDataRowKey(table.tableId, slot, pkValues, pkDirs, pkColls);
}

/** 行の物理スロットからデータ行キーを作る。 */
export function encodeDataKeyForRow(table: TableSchema, rowSlots: readonly SqlValue[]): Uint8Array {
  return encodeDataKeyForPk(table, pkValuesOf(table, rowSlots));
}

/** 一意索引エントリの値 `[...uniqueValues, ...pkValues]` から、対象のデータ行キーを作る。 */
export function encodeDataKeyForUniquePayload(
  table: TableSchema,
  index: IndexSchema,
  payload: Uint8Array,
): Uint8Array {
  const decoded = decodeRow(payload);
  const start = index.keyColumns.length;
  return encodeDataKeyForPk(table, decoded.slice(start, start + table.pkColumns.length));
}

/**
 * 区間が持てるキーが 1 つだけなら、そのキーを返す。そうでなければ null。index がなければ表の行の区間、あれば一意索引の区間として読む。
 *
 * 主キーの全列を等値で決めた行の区間 `[行キー, prefixEnd)` と、一意索引の全列を NULL でない値で決めた区間
 * `[u/… enc(値), prefixEnd)` がそれに当たる。鍵の値の符号は自分の終わりを持つので、接頭辞から列の数だけ復号して余りがなければ、
 * その接頭辞で始まるキーは 1 つしかない: 行キーそのものか、0x00 で終わる一意索引のキーである (NULL を含む組だけが、後ろに主キーを付ける)。
 *
 * 読む側は、区間を走査する代わりにこのキーを点で読んでよい。答えを変える書込は必ずこのキーに書くので、読取集合が守るものも同じになる。
 */
export function solePointKey(table: TableSchema, index: IndexSchema | undefined, span: KeySpan): Uint8Array | null {
  const start = span.startKey;
  const end = prefixEnd(start);
  if (!end || !bytesEqual(end, span.endKey)) return null;
  try {
    if (!index) {
      const header = decodeDataKeyHeader(start);
      if (!header || header.tableId !== table.tableId || header.kind !== 0) return null;
      const pk = table.pkColumns;
      return decodeKeyTuple(start, pk.length, header.tupleOffset, pk.map((c) => c.dir)).nextOffset === start.length ? start : null;
    }
    if (index.kind !== "unique") return null;
    let header: { readonly tableId: number; readonly tupleOffset: number } | undefined;
    if (isKeyIndex(index)) {
      const h = decodeDataKeyHeader(start);
      header = h && h.kind === index.indexId ? h : undefined;
    } else {
      const h = decodeIndexKeyHeader(start);
      header = h && h.prefix === KEY_PREFIX_UNIQUE_INDEX && h.indexId === index.indexId ? h : undefined;
    }
    if (!header || header.tableId !== table.tableId) return null;
    const cols = index.keyColumns;
    const { values, nextOffset } = decodeKeyTuple(start, cols.length, header.tupleOffset, cols.map((c) => c.dir));
    if (nextOffset !== start.length || values.some((v) => v === null || (v.tag === "real" && Number.isNaN(v.value)))) return null;
    return nextKeyAfter(start);
  } catch {
    // 列の数だけ復号できない接頭辞 (途中までの等値、範囲の端) は、1 つのキーに決まらない。
    return null;
  }
}

const INDEX_CTX = rowExprContext("index_expr");

/** 行の値だけから決まる索引の式を評価する。評価の誤りは、行を直さない限り何度やっても同じなので、専用の型にして見分ける。 */
function forIndex<T>(evaluate: (ctx: EvalContext) => T): T {
  try {
    return evaluate(INDEX_CTX);
  } catch (e) {
    throw asPredicateError(e);
  }
}

function asPredicateError(e: unknown): unknown {
  if (e instanceof ConflictError || e instanceof SnapshotTooOldError || e instanceof PredicateEvalError) return e;
  return new PredicateEvalError(e instanceof Error ? e.message : String(e));
}

/** 索引のキー列 1 つの値。式の列は行から計算する。索引のキーを作る所は全てこれを通る。 */
export function indexKeyValue(column: IndexColumnSpec, rowSlots: readonly SqlValue[]): SqlValue {
  return column.expr ? forIndex((ctx) => evalRowExpr(column.expr!, rowSlots, ctx)) : (rowSlots[column.slotIndex] ?? null);
}

/** 索引のキー (列と式) が名指す、表の物理スロット。主キーの列は含まない。 */
function indexKeySlots(index: Pick<IndexSchema, "keyColumns">): Set<number> {
  const slots = new Set<number>();
  for (const c of index.keyColumns) c.expr ? collectColRefs(c.expr.expr, slots) : slots.add(c.slotIndex);
  return slots;
}

/** 索引のエントリを決めるのに読む、行が持つ物理スロット (キー列・キーの式・WHERE、VIRTUAL 列ならその元)。主キーの列は含まない。 */
export function indexSourceSlots(table: TableSchema, index: Pick<IndexSchema, "keyColumns" | "whereExpr">): ReadonlySet<number> {
  const slots = indexKeySlots(index);
  if (index.whereExpr) collectColRefs(index.whereExpr, slots);
  return new Set(storedSlotsFor(table, [...slots]));
}

/** 索引のために行の VIRTUAL 列を計算する。計算の誤りは、式索引の式の誤りと同じに扱う。 */
function withVirtualColumns(table: TableSchema, rowSlots: readonly SqlValue[], wanted: () => Iterable<number>): readonly SqlValue[] {
  if (!hasVirtualColumns(table)) return rowSlots;
  try {
    return fillVirtualColumns(table, rowSlots, wanted());
  } catch (e) {
    throw asPredicateError(e);
  }
}

/** 一意性の誤りの文言。式を 1 つでも持つ索引は、SQLite と同じく列ではなく索引の名前で呼ぶ。 */
export function uniqueErrorMessage(table: TableSchema, columns: readonly IndexColumnSpec[], indexName?: string): string {
  if (columns.some((c) => c.expr)) return `UNIQUE constraint failed: index '${(indexName ?? "").replaceAll("'", "''")}'`;
  const names = columns.map(({ slotIndex }) => `${table.name}.${table.columns.find((c) => c.slotIndex === slotIndex)?.name ?? "rowid"}`);
  return `UNIQUE constraint failed: ${names.join(", ")}`;
}

/** 行 `rowSlots` が部分索引 `index` の `WHERE` 述語を満たすか (非部分索引なら常に true)。 */
export function indexMatchesRow(
  table: TableSchema,
  index: IndexSchema,
  rowSlots: readonly SqlValue[],
): boolean {
  if (!index.whereExpr) return true;
  const slotCount = table.physicalSlots.length;
  let padded: readonly SqlValue[] = rowSlots;
  if (rowSlots.length < slotCount) {
    const out: SqlValue[] = new Array(slotCount);
    for (let i = 0; i < slotCount; i++) out[i] = slotValueOrDefault(table, rowSlots, i);
    padded = out;
  }
  const { whereExpr } = index;
  const refs = () => {
    const slots = new Set<number>();
    collectColRefs(whereExpr, slots);
    return slots;
  };
  const values = withVirtualColumns(table, padded, refs);
  return forIndex((ctx) => passesSync(whereExpr, values, ctx));
}

/**
 * 行の物理スロットから索引 `index` のエントリを作る (`local`・`global`・`unique` のいずれも)。部分索引の非該当行は `null`。
 * VIRTUAL 列の値はここで計算するので、呼ぶ側は `indexSourceSlots` の値だけを揃えればよい。
 */
export function encodeIndexKeyAndPayload(
  table: TableSchema,
  index: IndexSchema,
  rowSlots: readonly SqlValue[],
): IndexEntryEncoding | null {
  if (!indexMatchesRow(table, index, rowSlots)) return null;
  const keyRow = withVirtualColumns(table, rowSlots, () => indexKeySlots(index));
  const idxVals = index.keyColumns.map((ic) => indexKeyValue(ic, keyRow));
  const idxDirs = index.keyColumns.map((ic) => ic.dir);
  const idxColls = index.keyColumns.map((ic) => ic.collation);
  const pkVals = pkValuesOf(table, rowSlots);
  const pkDirs = table.pkColumns.map((pk) => pk.dir);
  const pkColls = table.pkColumns.map((pk) => pk.collation);
  const hasNull = idxVals.some((v) => v === null || (v.tag === "real" && Number.isNaN(v.value)));
  const tail = [idxVals, pkVals, idxDirs, pkDirs, idxColls, pkColls] as const;

  let key: Uint8Array;
  let value: Uint8Array;
  if (index.kind === "local") {
    const slot = slotOf(table, pkVals[0] ?? null, pkColls[0] ?? "BINARY");
    key = encodeLocalIndexKey(table.tableId, slot, index.indexId, ...tail);
    value = encodeRow(idxVals);
  } else if (index.kind === "global") {
    key = encodeGlobalIndexKey(table.tableId, index.indexId, ...tail);
    value = encodeRow(idxVals);
  } else {
    key = (isKeyIndex(index) ? encodeKeyIndexKey : encodeUniqueIndexKey)(table.tableId, index.indexId, ...tail);
    value = encodeRow([...idxVals, ...pkVals]);
  }
  if (key.byteLength > MAX_INDEX_KEY_BYTES) {
    throw new ResourceLimitError(`index key exceeds ${MAX_INDEX_KEY_BYTES} bytes`);
  }
  return { key, value, hasNull };
}

function pkValuesOf(table: TableSchema, rowSlots: readonly SqlValue[]): SqlValue[] {
  return table.pkColumns.map((pk) => rowSlots[pk.slotIndex] ?? null);
}
