// 同一 slot16 共置 TOAST (`DATA_KIND_OVERFLOW = 0xffff_ffff`) の単一担当層 (規則 1 / Q11 Part 2)。
//
// - 64 KiB を超える単一 TEXT/BLOB 列、または行全体が 512 KiB を超える場合の大きい列を、
//   同一 `(tableId, slot16)` 上の `d | tableId | slot16 | 0xffff_ffff | blobId(16B) | chunkIdx(4B)` チャンク (512 KiB)
//   へ外部化し、本体行には 25〜29 バイトの `ToastPointer` (`0x0a`/`0x0b`) を置く。
// - 各 `blobId` は 1 対 1 不変所有とし、`INSERT...SELECT`・自列コピー・`slot16` 変更 PK UPDATE では
//   必ず新規 `blobId` を発番する。同一 `slot16` 上の未変更列だけは既存ポインタを無水和で維持できる。
// - オーバーフローチャンクの読取は `recordReadSpan: false` で行い (本体行の ReadSpan が直列性を担保する)、
//   Read-Intent の肥大を防ぐ。

import type { SyncMvccReadable, TableSchema, TxnHandle, WriteOp } from "../contracts/phase1";
import { ResourceLimitError } from "../errors";
import type { HlcBytes } from "../hlc";
import { MAX_SINGLE_KV_OP_BYTES } from "../storage/backend";
import type { SqlValue } from "../value";
import { rawSlotValueOrDefault } from "./index-entry";
import {
  OVERFLOW_BLOB_ID_BYTES,
  decodeDataKeyHeader,
  encodeOverflowChunkKey,
} from "./key";
import {
  decodeRawRow,
  encodeRawRow,
  isToastPointer,
  type RawRowValue,
  type ToastPointer,
} from "./row";

/** 単一 TEXT/BLOB 列を外部化する閾値 (64 KiB)。 */
export const TOAST_COL_THRESHOLD_BYTES = 64 * 1024;
/** 行全体がこの閾値を超えると、大きい TEXT/BLOB 列から順に外部化して収める (512 KiB)。 */
export const TOAST_ROW_THRESHOLD_BYTES = 512 * 1024;
/** オーバーフローチャンク 1 件あたりの最大バイト数 (512 KiB)。 */
export const TOAST_CHUNK_BYTES = 512 * 1024;
/** 単一 TEXT/BLOB 列の最大サイズ (12 MiB)。16 MiB コミット上限に対し索引・他列の余白を残す。 */
export const MAX_TOAST_VALUE_BYTES = 12 * 1024 * 1024;
/** 行全体縮小時に外部化対象とする最小列サイズ (ポインタ 29B より明らかに大きい列のみ)。 */
const MIN_ROW_TOAST_BYTES = 128;

const utf8Encoder = new TextEncoder();
const utf8Decoder = new TextDecoder("utf-8", { fatal: false, ignoreBOM: true });

let fallbackBlobSeq = 1n;

/** TxnHandle が `newBlobId()` を持たないモック用の決定的フォールバック ID 生成 (乱数禁止)。 */
export function mintFallbackBlobId(): Uint8Array {
  const out = new Uint8Array(OVERFLOW_BLOB_ID_BYTES);
  const dv = new DataView(out.buffer);
  dv.setBigUint64(8, fallbackBlobSeq++, false);
  return out;
}

/** UUID 文字列 (`xxxxxxxx-xxxx-...`) を 16 バイト配列へ変換する (32 hex 桁)。 */
export function uuidToBytes16(uuid: string): Uint8Array {
  const hex = uuid.replace(/-/g, "");
  if (hex.length !== 32) throw new RangeError(`invalid uuid for blobId: ${uuid}`);
  const out = new Uint8Array(OVERFLOW_BLOB_ID_BYTES);
  for (let i = 0; i < 16; i++) out[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  return out;
}

/** SQLite `length(TEXT)` と同一の Unicode コードポイント数を数える (サロゲートペア対応)。 */
export function countUnicodeCodePoints(s: string): number {
  let count = 0;
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    if (c >= 0xd800 && c <= 0xdbff && i + 1 < s.length) {
      const next = s.charCodeAt(i + 1);
      if (next >= 0xdc00 && next <= 0xdfff) i++;
    }
    count++;
  }
  return count;
}

/** `ToastPointer` が指す全チャンクキーを `0..chunkCount-1` の順で返す。 */
export function toastPointerChunkKeys(tableId: number, slot16: number, ptr: ToastPointer): Uint8Array[] {
  const keys: Uint8Array[] = new Array(ptr.chunkCount);
  for (let i = 0; i < ptr.chunkCount; i++) {
    keys[i] = encodeOverflowChunkKey(tableId, slot16, ptr.blobId, i);
  }
  return keys;
}

/** 1 つ以上の `ToastPointer` の全チャンクを削除する `WriteOp` 列を作る。 */
export function buildToastDeleteOps(tableId: number, slot16: number, ptrs: readonly ToastPointer[]): WriteOp[] {
  const ops: WriteOp[] = [];
  for (const ptr of ptrs) {
    for (let i = 0; i < ptr.chunkCount; i++) {
      ops.push({ kind: "delete", key: encodeOverflowChunkKey(tableId, slot16, ptr.blobId, i) });
    }
  }
  return ops;
}

/** 生行タプル (`RawRowValue[]`) から全 `ToastPointer` を抽出する。 */
export function collectToastPointers(values: readonly RawRowValue[]): ToastPointer[] {
  const ptrs: ToastPointer[] = [];
  for (let i = 0; i < values.length; i++) {
    const v = values[i]!;
    if (isToastPointer(v)) ptrs.push(v);
  }
  return ptrs;
}

/**
 * 生行タプル (`RawRowValue[]`) を TOAST 外部化込みで符号化する。
 * - 既存の `ToastPointer` (同一 `slot16` の未変更列) はそのまま本体行に残し、チャンク書込を出さない。
 * - 単一列 > 64 KiB または行全体 > 512 KiB の inline TEXT/BLOB 列を 512 KiB チャンクへ分割し、新規 `blobId` を発番する。
 * - 単一列 > 12 MiB または外部化後の本体行 > `MAX_SINGLE_KV_OP_BYTES` は `ResourceLimitError` を投げる。
 */
export function encodeRowWithToast(opts: {
  readonly tableId: number;
  readonly slot16: number;
  readonly values: readonly RawRowValue[];
  readonly mintBlobId: () => Uint8Array;
}): { readonly mainValue: Uint8Array; readonly overflowOps: WriteOp[] } {
  const { tableId, slot16, values, mintBlobId } = opts;
  const out: RawRowValue[] = [...values];
  const overflowOps: WriteOp[] = [];
  const encodedInline = new Map<number, { readonly kind: "text" | "blob"; readonly bytes: Uint8Array; readonly text?: string }>();

  const externalize = (idx: number, kind: "text" | "blob", bytes: Uint8Array, text?: string) => {
    const blobId = mintBlobId();
    const chunkCount = Math.max(1, Math.ceil(bytes.byteLength / TOAST_CHUNK_BYTES));
    for (let c = 0; c < chunkCount; c++) {
      const start = c * TOAST_CHUNK_BYTES;
      const slice = bytes.slice(start, Math.min(start + TOAST_CHUNK_BYTES, bytes.byteLength));
      overflowOps.push({
        kind: "put",
        key: encodeOverflowChunkKey(tableId, slot16, blobId, c),
        value: slice,
      });
    }
    out[idx] =
      kind === "text"
        ? {
            tag: "toast_text",
            blobId,
            byteLen: bytes.byteLength,
            charLen: countUnicodeCodePoints(text!),
            chunkCount,
          }
        : {
            tag: "toast_blob",
            blobId,
            byteLen: bytes.byteLength,
            chunkCount,
          };
  };

  // 1. 単一列の上限検証と > 64 KiB 列の即時外部化。
  for (let i = 0; i < out.length; i++) {
    const v = out[i]!;
    if (v === null || isToastPointer(v)) continue;
    if (v.tag === "text") {
      // JS UTF-16 長 × 3 が UTF-8 最大長なので、小さい文字列は即時エンコードを省略しないが、12 MiB 上限は正確に測る。
      const bytes = utf8Encoder.encode(v.value);
      if (bytes.byteLength > MAX_TOAST_VALUE_BYTES) {
        throw new ResourceLimitError(`TEXT column exceeds ${MAX_TOAST_VALUE_BYTES} bytes`);
      }
      if (bytes.byteLength > TOAST_COL_THRESHOLD_BYTES) {
        externalize(i, "text", bytes, v.value);
      } else if (bytes.byteLength > MIN_ROW_TOAST_BYTES) {
        encodedInline.set(i, { kind: "text", bytes, text: v.value });
      }
    } else if (v.tag === "blob") {
      const bytes = v.value;
      if (bytes.byteLength > MAX_TOAST_VALUE_BYTES) {
        throw new ResourceLimitError(`BLOB column exceeds ${MAX_TOAST_VALUE_BYTES} bytes`);
      }
      if (bytes.byteLength > TOAST_COL_THRESHOLD_BYTES) {
        externalize(i, "blob", bytes);
      } else if (bytes.byteLength > MIN_ROW_TOAST_BYTES) {
        encodedInline.set(i, { kind: "blob", bytes });
      }
    }
  }

  // 2. 行全体が 512 KiB を超える場合は、大きい列から順に外部化して 512 KiB 以下に収める。
  let mainValue = encodeRawRow(out);
  if (mainValue.byteLength > TOAST_ROW_THRESHOLD_BYTES && encodedInline.size > 0) {
    const candidates = [...encodedInline.entries()].sort((a, b) => b[1].bytes.byteLength - a[1].bytes.byteLength);
    let est = mainValue.byteLength;
    for (const [idx, item] of candidates) {
      if (est <= TOAST_ROW_THRESHOLD_BYTES) break;
      externalize(idx, item.kind, item.bytes, item.text);
      est -= item.bytes.byteLength - 29;
    }
    mainValue = encodeRawRow(out);
  }
  if (mainValue.byteLength > MAX_SINGLE_KV_OP_BYTES) {
    throw new ResourceLimitError("row exceeds maximum inline KV value size even after TOAST externalization");
  }
  return { mainValue, overflowOps };
}

function assembleToastValue(ptr: ToastPointer, chunks: readonly Uint8Array[]): SqlValue {
  const raw = new Uint8Array(ptr.byteLen);
  let pos = 0;
  for (let i = 0; i < chunks.length; i++) {
    const ch = chunks[i]!;
    raw.set(ch, pos);
    pos += ch.byteLength;
  }
  if (pos !== ptr.byteLen) {
    throw new Error(`corrupted TOAST blob: expected ${ptr.byteLen} bytes, got ${pos}`);
  }
  return ptr.tag === "toast_text" ? { tag: "text", value: utf8Decoder.decode(raw) } : { tag: "blob", value: raw };
}

/** 同期読取面 (RegionDO Coprocessor / Tier-2 MPP) 上で `ToastPointer` 1 件を水和する。欠損時は null。 */
export function hydrateToastPointerSync(
  store: SyncMvccReadable,
  readTs: HlcBytes,
  tableId: number,
  slot16: number,
  ptr: ToastPointer,
): SqlValue | null {
  const chunks: Uint8Array[] = new Array(ptr.chunkCount);
  for (let i = 0; i < ptr.chunkCount; i++) {
    const ch = store.get(encodeOverflowChunkKey(tableId, slot16, ptr.blobId, i), readTs);
    if (ch === null) return null;
    chunks[i] = ch;
  }
  return assembleToastValue(ptr, chunks);
}

/**
 * 同期読取面上でデータ行の指定出力スロット列を復号・水和する (`outputSlots` 外の TOAST 列は一切読まない)。
 * mid-`slot16` 分割等でオーバーフローチャンクが局所に存在しない場合は null を返す。
 */
export function decodeTableRowSlotsSync(
  store: SyncMvccReadable,
  readTs: HlcBytes,
  rowKey: Uint8Array,
  entryValue: Uint8Array,
  table: TableSchema,
  outputSlots: readonly number[],
): SqlValue[] | null {
  if (outputSlots.length === 0) return [];
  const raw = decodeRawRow(entryValue);
  let slot16: number | undefined;
  const out: SqlValue[] = new Array(outputSlots.length);
  for (let i = 0; i < outputSlots.length; i++) {
    const v = rawSlotValueOrDefault(table, raw, outputSlots[i]!);
    if (!isToastPointer(v)) {
      out[i] = v;
      continue;
    }
    if (slot16 === undefined) {
      const h = decodeDataKeyHeader(rowKey);
      if (!h) throw new Error("corrupted row key without d/ header");
      slot16 = h.slot16;
    }
    const hydrated = hydrateToastPointerSync(store, readTs, table.tableId, slot16, v);
    if (hydrated === null) return null;
    out[i] = hydrated;
  }
  return out;
}

/**
 * Worker 側 `TxnHandle` 経由で生行タプルの指定スロット (省略時は全スロット) の `ToastPointer` を一括水和する。
 * `recordReadSpan: false` で取得するため、Read-Intent を肥大させない。
 */
export async function hydrateRawRowAsync(
  txn: TxnHandle,
  tableId: number,
  slot16: number,
  values: readonly RawRowValue[],
  targetIndices?: readonly number[],
): Promise<RawRowValue[]> {
  const indices = targetIndices ?? values.map((_, i) => i);
  const refs: { readonly colIdx: number; readonly ptr: ToastPointer; readonly offset: number }[] = [];
  const chunkKeys: Uint8Array[] = [];
  for (const colIdx of indices) {
    const v = values[colIdx];
    if (v !== undefined && isToastPointer(v)) {
      refs.push({ colIdx, ptr: v, offset: chunkKeys.length });
      for (let c = 0; c < v.chunkCount; c++) {
        chunkKeys.push(encodeOverflowChunkKey(tableId, slot16, v.blobId, c));
      }
    }
  }
  if (refs.length === 0) return [...values];
  const got = await txn.batchGet(chunkKeys, { recordReadSpan: false });
  const out: RawRowValue[] = [...values];
  for (const { colIdx, ptr, offset } of refs) {
    const chunks: Uint8Array[] = new Array(ptr.chunkCount);
    for (let c = 0; c < ptr.chunkCount; c++) {
      const ch = got[offset + c];
      if (!ch) throw new Error(`missing TOAST overflow chunk ${c} for table ${tableId}`);
      chunks[c] = ch;
    }
    out[colIdx] = assembleToastValue(ptr, chunks);
  }
  return out;
}

/**
 * 複数行の `outputSlots` を 1 回の `txn.batchGet(..., { recordReadSpan: false })` に束ねて水和・復号する。
 * `outputSlots` 内に TOAST ポインタが無ければ RPC 0 回で完了する。
 */
export async function decodeTableRowsBatchAsync(
  txn: TxnHandle,
  table: TableSchema,
  rows: readonly { readonly key: Uint8Array; readonly value: Uint8Array }[],
  outputSlots: readonly number[],
): Promise<SqlValue[][]> {
  if (rows.length === 0) return [];
  if (outputSlots.length === 0) return rows.map(() => []);
  const decodedRows: RawRowValue[][] = new Array(rows.length);
  const refs: { readonly rowIdx: number; readonly outIdx: number; readonly ptr: ToastPointer; readonly offset: number }[] = [];
  const chunkKeys: Uint8Array[] = [];

  for (let r = 0; r < rows.length; r++) {
    const { key, value } = rows[r]!;
    const raw = decodeRawRow(value);
    const projected: RawRowValue[] = new Array(outputSlots.length);
    let slot16: number | undefined;
    for (let i = 0; i < outputSlots.length; i++) {
      const v = rawSlotValueOrDefault(table, raw, outputSlots[i]!);
      projected[i] = v;
      if (isToastPointer(v)) {
        if (slot16 === undefined) {
          const h = decodeDataKeyHeader(key);
          if (!h) throw new Error("corrupted row key without d/ header");
          slot16 = h.slot16;
        }
        refs.push({ rowIdx: r, outIdx: i, ptr: v, offset: chunkKeys.length });
        for (let c = 0; c < v.chunkCount; c++) {
          chunkKeys.push(encodeOverflowChunkKey(table.tableId, slot16, v.blobId, c));
        }
      }
    }
    decodedRows[r] = projected;
  }

  if (refs.length === 0) return decodedRows as SqlValue[][];
  const got = await txn.batchGet(chunkKeys, { recordReadSpan: false });
  for (const { rowIdx, outIdx, ptr, offset } of refs) {
    const chunks: Uint8Array[] = new Array(ptr.chunkCount);
    for (let c = 0; c < ptr.chunkCount; c++) {
      const ch = got[offset + c];
      if (!ch) throw new Error(`missing TOAST overflow chunk ${c} for table ${table.tableId}`);
      chunks[c] = ch;
    }
    decodedRows[rowIdx]![outIdx] = assembleToastValue(ptr, chunks);
  }
  return decodedRows as SqlValue[][];
}
