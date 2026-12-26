// 行のキーの下に置く TOAST の単一担当層 (規則 1 / Q11 Part 2)。
//
// - 64 KiB を超える単一 TEXT/BLOB 列、または行全体が 512 KiB を超える場合の大きい列を、
//   `行のキー | 0x80 | blobId(16B) | chunkIdx(4B)` のチャンク (512 KiB) へ外部化し、本体行には 25〜29 バイトの
//   `ToastPointer` (`0x0a`/`0x0b`) を置く。チャンクは行のキーを接頭辞に持つので、キーの順で行のすぐ後ろに並び、
//   Region の境目は行とチャンクの間に置かれない (`rowStartOf`)。行を持つ Region は、必ずそのチャンクも持つ。
// - 各 `blobId` は 1 対 1 不変所有とし、`INSERT...SELECT`・自列コピー・行のキーが変わる PK UPDATE では
//   必ず新規 `blobId` を発番する。行のキーが同じなら、未変更列の既存ポインタを無水和で維持できる。
// - オーバーフローチャンクの読取は `recordReadSpan: false` で行い (本体行の ReadSpan が直列性を担保する)、
//   Read-Intent の肥大を防ぐ。

import type { SyncMvccReadable, TableSchema, TxnHandle, WriteOp } from "../contracts/phase1";
import { ResourceLimitError } from "../errors";
import type { HlcBytes } from "../hlc";
import { MAX_SINGLE_KV_OP_BYTES } from "../storage/backend";
import type { SqlValue } from "../value";
import { projectOutputSlots, storedSlotsFor } from "./generated";
import { rawSlotValueOrDefault } from "./index-entry";
import { OVERFLOW_BLOB_ID_BYTES, encodeOverflowChunkKey } from "./key";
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
/** Worker / Tier-2 側で 1 回の TOAST 水和バッチ (1 回の `batchGet` 等) に載せる既定バイト予算 (4 MiB)。 */
export const DEFAULT_TOAST_HYDRATION_BATCH_BYTES = 4 * 1024 * 1024;
/** 行全体縮小時に外部化対象とする最小列サイズ (ポインタ 29B より明らかに大きい列のみ)。 */
const MIN_ROW_TOAST_BYTES = 128;

/** 演算子メモリ上限 `maxMemoryBytes` に合わせた TOAST 水和 1 回分のバイト予算 (最小 1 チャンク = 512 KiB、最大 4 MiB)。 */
export function toastHydrationBudget(maxMemoryBytes?: number): number {
  const cap = maxMemoryBytes !== undefined ? Math.floor(maxMemoryBytes / 4) : DEFAULT_TOAST_HYDRATION_BATCH_BYTES;
  return Math.max(TOAST_CHUNK_BYTES, Math.min(DEFAULT_TOAST_HYDRATION_BATCH_BYTES, cap));
}

/** 1 行を `outputSlots` だけ水和したときの推定バイト数 (本体行バイト数 + それを得るのに読む TOAST の `byteLen` 合計)。 */
export function estimateHydratedRowBytes(
  table: TableSchema,
  raw: readonly RawRowValue[],
  rawBytes: number,
  outputSlots: readonly number[],
): number {
  let total = rawBytes;
  const slots = storedSlotsFor(table, outputSlots);
  for (let i = 0; i < slots.length; i++) {
    const v = raw[slots[i]!];
    if (v !== undefined && isToastPointer(v)) total += v.byteLen;
  }
  return total;
}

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

/** 1 つ以上の `ToastPointer` の全チャンクを削除する `WriteOp` 列を作る。 */
export function buildToastDeleteOps(rowKey: Uint8Array, ptrs: readonly ToastPointer[]): WriteOp[] {
  const ops: WriteOp[] = [];
  for (const ptr of ptrs) {
    for (let i = 0; i < ptr.chunkCount; i++) {
      ops.push({ kind: "delete", key: encodeOverflowChunkKey(rowKey, ptr.blobId, i) });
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
 * - 既存の `ToastPointer` (行のキーが同じ行の未変更列) はそのまま本体行に残し、チャンク書込を出さない。
 * - 単一列 > 64 KiB または行全体 > 512 KiB の inline TEXT/BLOB 列を 512 KiB チャンクへ分割し、新規 `blobId` を発番する。
 * - 単一列 > 12 MiB または外部化後の本体行 > `MAX_SINGLE_KV_OP_BYTES` は `ResourceLimitError` を投げる。
 */
export function encodeRowWithToast(opts: {
  /** 本体行のキー。チャンクはその下に置く。キー＋値の合計が単一 KV 上限以下かも、ここで確かめる。 */
  readonly rowKey: Uint8Array;
  readonly values: readonly RawRowValue[];
  readonly mintBlobId: () => Uint8Array;
  /** 外部化を禁止するスロット集合 (主キー列など。キー側と値を一致させ、索引構築で未水和にならないようにする)。 */
  readonly inlineOnlySlots?: ReadonlySet<number>;
}): { readonly mainValue: Uint8Array; readonly overflowOps: WriteOp[] } {
  const { rowKey, values, mintBlobId, inlineOnlySlots } = opts;
  const keyBytes = rowKey.byteLength;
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
        key: encodeOverflowChunkKey(rowKey, blobId, c),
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

  // 1. 単一列の上限検証と > 64 KiB 列の即時外部化 (主キー等の保護列は外部化しない)。
  for (let i = 0; i < out.length; i++) {
    const v = out[i]!;
    if (v === null || isToastPointer(v)) continue;
    const isProtected = inlineOnlySlots?.has(i) === true;
    if (v.tag === "text") {
      // JS UTF-16 長 × 3 が UTF-8 最大長なので、小さい文字列は即時エンコードを省略しないが、12 MiB 上限は正確に測る。
      const bytes = utf8Encoder.encode(v.value);
      if (bytes.byteLength > MAX_TOAST_VALUE_BYTES) {
        throw new ResourceLimitError(`TEXT column exceeds ${MAX_TOAST_VALUE_BYTES} bytes`);
      }
      if (isProtected) continue;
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
      if (isProtected) continue;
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
  // 1 + key + value + varint 余裕が MAX_SINGLE_KV_OP_BYTES を超える行を DML 時点で即拒否する。
  if (keyBytes + mainValue.byteLength + 16 > MAX_SINGLE_KV_OP_BYTES) {
    throw new ResourceLimitError("row exceeds maximum inline KV value size even after TOAST externalization");
  }
  return { mainValue, overflowOps };
}

/** 収集済みチャンク列から `ToastPointer` の元値を長さ検証付きで復元する (Coprocessor / Worker / Backfill 共通)。 */
export function assembleToastValue(ptr: ToastPointer, chunks: readonly Uint8Array[]): SqlValue {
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

/**
 * 値を読まずに済ませる大きい値の代わりに入れる、NULL でない値。その列を「NULL かどうか」でしか見ない文 (呼ぶ側が計画から確かめる)
 * だけが受け取るので、中身は使われない。
 */
const NOT_NULL_MARK: SqlValue = { tag: "blob", value: new Uint8Array(0) };

/** 行の大きい値を読む前に、応答のページに収まらないと分かった (decodeTableRowSlotsSync の admit)。 */
export const ROW_DOES_NOT_FIT = new Error("row does not fit in the response page");

/**
 * 行の大きい値のうち、今は読まずに、後で読むもの。Region の上位 n 件の走査が使う: 条件も並びも見ず、そのまま答えに載るだけの値は、
 * 上位 n 件が決まってから、残った行の分だけを読む。読まなかった位置には、NULL でない仮の値が入る。
 */
export interface DeferredValues {
  /** 後で読んでよい出力の位置。 */
  readonly positions: ReadonlySet<number>;
  /** 読まなかった値。呼ぶ側が、行ごとに空にしてから渡す。 */
  readonly taken: { readonly outIdx: number; readonly ptr: ToastPointer }[];
}

/** 行の大きい値を読む前の、「この行は応答のページに収まるか」の確かめ方。 */
export interface PageAdmission {
  /** 出力の位置のうち、値がそのまま応答に載るもの (null は全部)。式の中でだけ使う列は、応答に載る大きさが分からないので数えない。 */
  readonly straight: ReadonlySet<number> | null;
  /** largeBytes は、これから読む大きい値が応答に占める大きさの下限。 */
  fits(largeBytes: number): boolean;
}

/**
 * 行の外に置いた値を応答に載せたときの大きさの下限 (coprocessor.ts の transferValueBytes が、値を読んだ後に数える大きさ以下)。
 * 下限なので、これで収まらない行は、読んでも収まらない。
 * - BLOB はバイト数。
 * - 文字列は、文字 1 つが UTF-16 の 1 単位以上で、1 バイトに収まらない文字が 1 つでもあれば 1 単位が 2 バイトで運ばれる。
 *   UTF-8 のバイト数が文字の数の 2 倍を超えていれば、3 バイト以上の文字 (U+0800 以上) があるので、2 バイトで数える。
 */
export function transferLowerBound(ptr: ToastPointer): number {
  if (ptr.tag === "toast_blob") return 8 + ptr.byteLen;
  const chars = ptr.charLen ?? 0;
  return 8 + chars * (ptr.byteLen > chars * 2 ? 2 : 1);
}

/** 同期読取面 (RegionDO Coprocessor / Tier-2 MPP) 上で `ToastPointer` 1 件を水和する。欠損時は null。 */
export function hydrateToastPointerSync(
  store: SyncMvccReadable,
  readTs: HlcBytes,
  rowKey: Uint8Array,
  ptr: ToastPointer,
): SqlValue | null {
  const chunks: Uint8Array[] = new Array(ptr.chunkCount);
  for (let i = 0; i < ptr.chunkCount; i++) {
    const ch = store.get(encodeOverflowChunkKey(rowKey, ptr.blobId, i), readTs);
    if (ch === null) return null;
    chunks[i] = ch;
  }
  return assembleToastValue(ptr, chunks);
}

/**
 * 同期読取面上でデータ行の指定出力スロット列を復号・水和する (`outputSlots` 外の TOAST 列は一切読まない)。
 * チャンクが無ければ null を返す (行を持つ Region はチャンクも持つので、無いのは壊れているとき)。
 */
export function decodeTableRowSlotsSync(
  store: SyncMvccReadable,
  readTs: HlcBytes,
  rowKey: Uint8Array,
  entryValue: Uint8Array,
  table: TableSchema,
  outputSlots: readonly number[],
  /** 出力の位置のうち、文が「NULL かどうか」しか見ないもの (DecodeRowsOptions.nullOnly と同じ)。値を読まない。 */
  nullOnly?: ReadonlySet<number>,
  /** 大きい値を読む前に、行が応答のページに収まるかを確かめる。収まらなければ、何も読まずに ROW_DOES_NOT_FIT を投げる。 */
  admit?: PageAdmission,
  /** 今は読まずに、後で読む大きい値の位置。 */
  defer?: DeferredValues,
): SqlValue[] | null {
  if (outputSlots.length === 0) return [];
  const stored = storedSlotsFor(table, outputSlots);
  if (stored !== outputSlots) {
    const values = decodeTableRowSlotsSync(store, readTs, rowKey, entryValue, table, stored);
    return values && projectOutputSlots(table, stored, values, outputSlots);
  }
  const raw = decodeRawRow(entryValue);
  const out: SqlValue[] = new Array(outputSlots.length);
  if (admit) {
    let large = 0;
    for (let i = 0; i < outputSlots.length; i++) {
      const v = rawSlotValueOrDefault(table, raw, outputSlots[i]!);
      if (isToastPointer(v) && !nullOnly?.has(i) && (admit.straight === null || admit.straight.has(i))) large += transferLowerBound(v);
    }
    if (large > 0 && !admit.fits(large)) throw ROW_DOES_NOT_FIT;
  }
  for (let i = 0; i < outputSlots.length; i++) {
    const v = rawSlotValueOrDefault(table, raw, outputSlots[i]!);
    if (!isToastPointer(v)) {
      out[i] = v;
      continue;
    }
    if (nullOnly?.has(i)) {
      out[i] = NOT_NULL_MARK;
      continue;
    }
    if (defer?.positions.has(i)) {
      out[i] = NOT_NULL_MARK;
      defer.taken.push({ outIdx: i, ptr: v });
      continue;
    }
    const hydrated = hydrateToastPointerSync(store, readTs, rowKey, v);
    if (hydrated === null) return null;
    out[i] = hydrated;
  }
  return out;
}

/**
 * 同期読取面上でまず `filterOutIndices` のスロットだけを水和して `passes` を評価し、
 * 通過した行だけ残りの `outputSlots` を水和する (WHERE 落ち行の無駄な TOAST 読取を防ぐ)。
 * 必要なチャンクが無ければ null を返す。
 */
export function decodeTableRowSlotsFilteredSync(
  store: SyncMvccReadable,
  readTs: HlcBytes,
  rowKey: Uint8Array,
  entryValue: Uint8Array,
  table: TableSchema,
  outputSlots: readonly number[],
  filterOutIndices: readonly number[],
  passes: (partialRow: SqlValue[]) => boolean,
  nullOnly?: ReadonlySet<number>,
  /** 条件に合った行の、残りの大きい値を読む前に確かめる (decodeTableRowSlotsSync の admit と同じ)。 */
  admit?: PageAdmission,
  /** 今は読まずに、後で読む大きい値の位置 (条件の読む位置は入らない)。 */
  defer?: DeferredValues,
): { readonly matched: false } | { readonly matched: true; readonly row: SqlValue[] } | null {
  if (outputSlots.length === 0) return passes([]) ? { matched: true, row: [] } : { matched: false };
  if (storedSlotsFor(table, outputSlots) !== outputSlots) {
    // VIRTUAL 列を含む行も、条件に要る列だけを先に計算し、落ちた行の他の列は水和も計算もしない。
    const row: SqlValue[] = new Array(outputSlots.length).fill(null);
    const load = (indices: readonly number[]): boolean => {
      const values = decodeTableRowSlotsSync(store, readTs, rowKey, entryValue, table, indices.map((i) => outputSlots[i]!));
      values?.forEach((v, k) => (row[indices[k]!] = v));
      return values !== null;
    };
    const first = filterOutIndices.filter((i) => i >= 0 && i < outputSlots.length);
    if (!load(first)) return null;
    if (!passes(row)) return { matched: false };
    return load(outputSlots.flatMap((_, i) => (first.includes(i) ? [] : [i]))) ? { matched: true, row } : null;
  }
  const raw = decodeRawRow(entryValue);
  const resolveSlot = (outIdx: number): { ok: true; value: SqlValue } | { ok: false } => {
    const v = rawSlotValueOrDefault(table, raw, outputSlots[outIdx]!);
    if (!isToastPointer(v)) return { ok: true, value: v };
    if (nullOnly?.has(outIdx)) return { ok: true, value: NOT_NULL_MARK };
    if (defer?.positions.has(outIdx)) {
      defer.taken.push({ outIdx, ptr: v });
      return { ok: true, value: NOT_NULL_MARK };
    }
    const hydrated = hydrateToastPointerSync(store, readTs, rowKey, v);
    if (hydrated === null) return { ok: false };
    return { ok: true, value: hydrated };
  };

  const out: SqlValue[] = new Array(outputSlots.length).fill(null);
  const done = new Uint8Array(outputSlots.length);
  for (let k = 0; k < filterOutIndices.length; k++) {
    const i = filterOutIndices[k]!;
    if (i < 0 || i >= outputSlots.length || done[i]) continue;
    const r = resolveSlot(i);
    if (!r.ok) return null;
    out[i] = r.value;
    done[i] = 1;
  }
  if (!passes(out)) return { matched: false };
  if (admit) {
    let large = 0;
    for (let i = 0; i < outputSlots.length; i++) {
      if (done[i]) continue;
      const v = rawSlotValueOrDefault(table, raw, outputSlots[i]!);
      if (isToastPointer(v) && !nullOnly?.has(i) && (admit.straight === null || admit.straight.has(i))) large += transferLowerBound(v);
    }
    if (large > 0 && !admit.fits(large)) throw ROW_DOES_NOT_FIT;
  }
  for (let i = 0; i < outputSlots.length; i++) {
    if (done[i]) continue;
    const r = resolveSlot(i);
    if (!r.ok) return null;
    out[i] = r.value;
  }
  return { matched: true, row: out };
}

/** `chunkKeys` と各チャンクの推定サイズ `chunkBytes` を、1 回の `batchGet` 返却量が `maxBatchBytes` 以下になるよう分割取得する。 */
async function batchGetChunksBudgeted(
  txn: TxnHandle,
  chunkKeys: readonly Uint8Array[],
  chunkSizes: readonly number[],
  maxBatchBytes: number,
): Promise<(Uint8Array | null)[]> {
  if (chunkKeys.length === 0) return [];
  const budget = Math.max(TOAST_CHUNK_BYTES, maxBatchBytes);
  const out: (Uint8Array | null)[] = new Array(chunkKeys.length);
  let start = 0;
  while (start < chunkKeys.length) {
    let end = start;
    let sum = 0;
    while (end < chunkKeys.length) {
      const sz = chunkSizes[end]!;
      if (end > start && sum + sz > budget) break;
      sum += sz;
      end++;
    }
    const got = await txn.batchGet(chunkKeys.slice(start, end), { recordReadSpan: false, sizes: chunkSizes.slice(start, end) });
    for (let i = 0; i < got.length; i++) out[start + i] = got[i]!;
    start = end;
  }
  return out;
}

/**
 * Worker 側 `TxnHandle` 経由で生行タプルの指定スロット (省略時は全スロット) の `ToastPointer` を一括水和する。
 * `recordReadSpan: false` かつ `maxBatchBytes` 以下の束で取得するため、Read-Intent・メモリとも肥大させない。
 */
export async function hydrateRawRowAsync(
  txn: TxnHandle,
  rowKey: Uint8Array,
  values: readonly RawRowValue[],
  targetIndices?: readonly number[],
  maxBatchBytes = DEFAULT_TOAST_HYDRATION_BATCH_BYTES,
): Promise<RawRowValue[]> {
  const indices = targetIndices ?? values.map((_, i) => i);
  const refs: { readonly colIdx: number; readonly ptr: ToastPointer; readonly offset: number }[] = [];
  const chunkKeys: Uint8Array[] = [];
  const chunkSizes: number[] = [];
  for (const colIdx of indices) {
    const v = values[colIdx];
    if (v !== undefined && isToastPointer(v)) {
      refs.push({ colIdx, ptr: v, offset: chunkKeys.length });
      let rem = v.byteLen;
      for (let c = 0; c < v.chunkCount; c++) {
        chunkKeys.push(encodeOverflowChunkKey(rowKey, v.blobId, c));
        const sz = Math.min(TOAST_CHUNK_BYTES, Math.max(0, rem));
        chunkSizes.push(sz);
        rem -= sz;
      }
    }
  }
  if (refs.length === 0) return [...values];
  const got = await batchGetChunksBudgeted(txn, chunkKeys, chunkSizes, maxBatchBytes);
  const out: RawRowValue[] = [...values];
  for (const { colIdx, ptr, offset } of refs) {
    const chunks: Uint8Array[] = new Array(ptr.chunkCount);
    for (let c = 0; c < ptr.chunkCount; c++) {
      const ch = got[offset + c];
      if (!ch) throw new Error(`missing TOAST overflow chunk ${c}`);
      chunks[c] = ch;
    }
    out[colIdx] = assembleToastValue(ptr, chunks);
  }
  return out;
}

export interface DecodeRowsOptions {
  readonly maxBatchBytes?: number;
  /**
   * 出力の位置のうち、文が「NULL かどうか」しか見ないもの。行の外に置いた値は必ず NULL でないので、行の中の印 (置き場所を指す
   * もの) だけで決まる。チャンクを読まずに、NULL でない値を入れる。
   */
  readonly nullOnly?: ReadonlySet<number>;
}

/**
 * 複数行の `outputSlots` を 1 回あたり `maxBatchBytes` 以下の `txn.batchGet(..., { recordReadSpan: false })` に束ねて水和・復号する。
 * `outputSlots` 内に TOAST ポインタが無ければ RPC 0 回で完了する。
 */
export async function decodeTableRowsBatchAsync(
  txn: TxnHandle,
  table: TableSchema,
  rows: readonly { readonly key: Uint8Array; readonly value: Uint8Array }[],
  outputSlots: readonly number[],
  opts: DecodeRowsOptions = {},
): Promise<SqlValue[][]> {
  return decodeMatchingTableRowsAsync(txn, table, rows, outputSlots, opts);
}

/**
 * 生の行の束から、出力の位置 needed の列だけを、行の外に置いた値を 1 つも読まずに取り出す。ほかの位置は NULL のまま。
 * 値を読む前に行を選ぶ (上位 n 件に残らない行を落とす) のに使う。取り出せないときは null: needed の位置に行の外の値を持つ行が
 * ある、VIRTUAL 列を出すのに元の列が要る。nullOnly の位置は、行の外の値でも読まずに済む (DecodeRowsOptions.nullOnly)。
 */
export function peekTableRows(
  table: TableSchema,
  rows: readonly { readonly value: Uint8Array }[],
  outputSlots: readonly number[],
  needed: ReadonlySet<number>,
  nullOnly?: ReadonlySet<number>,
): SqlValue[][] | null {
  if (storedSlotsFor(table, outputSlots) !== outputSlots) return null;
  const out: SqlValue[][] = new Array(rows.length);
  for (let r = 0; r < rows.length; r++) {
    const raw = decodeRawRow(rows[r]!.value);
    const row: SqlValue[] = new Array(outputSlots.length).fill(null);
    for (const i of needed) {
      const v = rawSlotValueOrDefault(table, raw, outputSlots[i]!);
      if (!isToastPointer(v)) row[i] = v;
      else if (nullOnly?.has(i)) row[i] = NOT_NULL_MARK;
      else return null;
    }
    out[r] = row;
  }
  return out;
}

/**
 * 複数行を水和・復号し、条件 keep に合う行だけを返す (順は変えない)。keep を省けば、全部の行を返す。
 *
 * 不変条件: 行の外に置いた値のチャンクは、その値を使うと決まってから読む。条件が読む列 (keep.indices。出力の位置) だけを先に
 * 水和して条件を当て、残った行だけ、ほかの列を水和する。条件で落ちる行の大きい値は読まない (Region の走査の
 * decodeTableRowSlotsFilteredSync と同じ)。
 *
 * 往復は増やさない: 大きい値のない行では、RPC を送らない。条件の読む列に大きい値がなければ、チャンクを読むのは残った行の
 * 1 回だけ。条件の読む列にも、ほかの列にも大きい値があるときは、2 回に分けずに、今までどおり全部を 1 回で読む: 分ければ
 * 落ちた行の値は読まないが、行の束ごとに往復が 1 つ増える (大きい列そのものに条件がある文で測ると、1.5 MiB の条件の列と
 * 7.5 MiB の答えの列を読む文が 5 往復から 8 往復になり、条件で行が落ちる文でも、3 往復が 4 往復になって、読む量は 2 割減るだけ)。
 */
export async function decodeMatchingTableRowsAsync(
  txn: TxnHandle,
  table: TableSchema,
  rows: readonly { readonly key: Uint8Array; readonly value: Uint8Array }[],
  outputSlots: readonly number[],
  opts: DecodeRowsOptions & {
    readonly keep?: { readonly indices: readonly number[]; readonly passes: (row: SqlValue[]) => boolean | Promise<boolean> };
  } = {},
): Promise<SqlValue[][]> {
  if (rows.length === 0) return [];
  const { keep, nullOnly } = opts;
  const select = async (decoded: SqlValue[][]) => {
    if (!keep) return decoded;
    const out: SqlValue[][] = [];
    for (const row of decoded) if (await keep.passes(row)) out.push(row);
    return out;
  };
  if (outputSlots.length === 0) return select(rows.map(() => []));
  const stored = storedSlotsFor(table, outputSlots);
  if (stored !== outputSlots) {
    // VIRTUAL 列を含む行は、元になる列を全部取り出してから計算する (条件の読む列だけを先に、とはしない)。
    const decoded = await decodeMatchingTableRowsAsync(txn, table, rows, stored, { maxBatchBytes: opts.maxBatchBytes });
    return select(decoded.map((values) => projectOutputSlots(table, stored, values, outputSlots)));
  }
  interface Ref {
    readonly rowIdx: number;
    readonly outIdx: number;
    readonly ptr: ToastPointer;
  }
  const decodedRows: SqlValue[][] = new Array(rows.length);
  /** まだ読んでいない大きい値。条件が読む列のものと、ほかの列のもの。 */
  const first: Ref[] = [];
  const rest: Ref[] = [];
  const early = keep ? new Set(keep.indices) : null;
  for (let r = 0; r < rows.length; r++) {
    const raw = decodeRawRow(rows[r]!.value);
    const projected: SqlValue[] = new Array(outputSlots.length);
    for (let i = 0; i < outputSlots.length; i++) {
      const v = rawSlotValueOrDefault(table, raw, outputSlots[i]!);
      if (!isToastPointer(v)) projected[i] = v;
      else if (nullOnly?.has(i)) projected[i] = NOT_NULL_MARK;
      else {
        // 読むまでは NULL を置いておく。条件は、この位置を読まない。
        projected[i] = null;
        (early === null || early.has(i) ? first : rest).push({ rowIdx: r, outIdx: i, ptr: v });
      }
    }
    decodedRows[r] = projected;
  }
  const hydrate = async (refs: readonly Ref[]) => {
    if (refs.length === 0) return;
    const chunkKeys: Uint8Array[] = [];
    const chunkSizes: number[] = [];
    const offsets: number[] = [];
    for (const { rowIdx, ptr } of refs) {
      offsets.push(chunkKeys.length);
      let rem = ptr.byteLen;
      for (let c = 0; c < ptr.chunkCount; c++) {
        chunkKeys.push(encodeOverflowChunkKey(rows[rowIdx]!.key, ptr.blobId, c));
        const sz = Math.min(TOAST_CHUNK_BYTES, Math.max(0, rem));
        chunkSizes.push(sz);
        rem -= sz;
      }
    }
    const got = await batchGetChunksBudgeted(txn, chunkKeys, chunkSizes, opts.maxBatchBytes ?? DEFAULT_TOAST_HYDRATION_BATCH_BYTES);
    refs.forEach(({ rowIdx, outIdx, ptr }, k) => {
      const chunks: Uint8Array[] = new Array(ptr.chunkCount);
      for (let c = 0; c < ptr.chunkCount; c++) {
        const ch = got[offsets[k]! + c];
        if (!ch) throw new Error(`missing TOAST overflow chunk ${c} for table ${table.tableId}`);
        chunks[c] = ch;
      }
      decodedRows[rowIdx]![outIdx] = assembleToastValue(ptr, chunks);
    });
  };
  // 条件の読む列にも大きい値があるなら、分けずに全部を読む (往復を増やさない)。
  if (first.length > 0 && rest.length > 0) {
    // 行の順、列の順に戻す。チャンクを束に分ける所が、今までと同じになる。
    first.push(...rest.splice(0));
    first.sort((a, b) => a.rowIdx - b.rowIdx || a.outIdx - b.outIdx);
  }
  await hydrate(first);
  if (!keep) return decodedRows;
  const kept = new Uint8Array(rows.length);
  const out: SqlValue[][] = [];
  for (let r = 0; r < rows.length; r++) {
    if (await keep.passes(decodedRows[r]!)) {
      kept[r] = 1;
      out.push(decodedRows[r]!);
    }
  }
  await hydrate(rest.filter(({ rowIdx }) => kept[rowIdx] === 1));
  return out;
}
