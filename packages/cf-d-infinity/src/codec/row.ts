// 行タプルの無損失バイナリ符号化 (`encodeRow` / `decodeRow`)。
//
// 設計:
// - JSON を一切使わず、SQLite の 5 記憶クラスすべて (int64, -0.0 や ±Infinity を含む
//   IEEE-754 float64 の全ビット列, 埋め込み NUL を含む UTF-8 TEXT, 任意 BLOB, NULL) を
//   コンパクトかつ高速に無損失ラウンドトリップする。
// - 形式:
//     [colCount: uvarint] ( [tag: 1B] [payload] )*
//   タグ:
//     0x00: NULL (0B)
//     0x01: INT 0 (0B)
//     0x02: INT 1 (0B)
//     0x03: INT8 (1B signed)
//     0x04: INT16 (2B BE signed)
//     0x05: INT32 (4B BE signed)
//     0x06: INT64 (8B BE signed)
//     0x07: REAL64 (8B BE IEEE-754 float64)
//     0x08: TEXT (uvarint byteLen + UTF-8 bytes)
//     0x09: BLOB (uvarint byteLen + raw bytes)
//     0x0a: TOAST_TEXT (blobId: 16B + byteLen: u32 BE + charLen: u32 BE + chunkCount: u32 BE)
//     0x0b: TOAST_BLOB (blobId: 16B + byteLen: u32 BE + chunkCount: u32 BE)

import { INT64_MAX, INT64_MIN, type SqlValue } from "../value";
import { OVERFLOW_BLOB_ID_BYTES } from "./key";

const ROW_TAG_NULL = 0x00;
const ROW_TAG_INT_ZERO = 0x01;
const ROW_TAG_INT_ONE = 0x02;
const ROW_TAG_INT8 = 0x03;
const ROW_TAG_INT16 = 0x04;
const ROW_TAG_INT32 = 0x05;
const ROW_TAG_INT64 = 0x06;
const ROW_TAG_REAL64 = 0x07;
const ROW_TAG_TEXT = 0x08;
const ROW_TAG_BLOB = 0x09;
const ROW_TAG_TOAST_TEXT = 0x0a;
const ROW_TAG_TOAST_BLOB = 0x0b;

/** 外部化された大列を指す内部ポインタ (`SqlValue` 型は変更しない)。 */
export interface ToastPointer {
  readonly tag: "toast_text" | "toast_blob";
  readonly blobId: Uint8Array;
  readonly byteLen: number;
  /** `toast_text` の Unicode コードポイント数 (`length()` 用)。 */
  readonly charLen?: number;
  readonly chunkCount: number;
}
export type RawRowValue = SqlValue | ToastPointer;

export function isToastPointer(v: RawRowValue): v is ToastPointer {
  return v !== null && (v.tag === "toast_text" || v.tag === "toast_blob");
}

export function rowHasToastPointer(values: readonly RawRowValue[]): boolean {
  for (let i = 0; i < values.length; i++) if (isToastPointer(values[i]!)) return true;
  return false;
}

const utf8Encoder = new TextEncoder();
const utf8Decoder = new TextDecoder("utf-8", { fatal: false, ignoreBOM: true });

/** 符号なし LEB128 varint の符号化サイズ (バイト数) を返す。 */
export function uvarintSize(n: number): number {
  let v = n >>> 0;
  let size = 1;
  while (v >= 0x80) {
    v >>>= 7;
    size++;
  }
  return size;
}

function writeUvarint(out: Uint8Array, offset: number, n: number): number {
  let v = n >>> 0;
  let pos = offset;
  while (v >= 0x80) {
    out[pos++] = (v & 0x7f) | 0x80;
    v >>>= 7;
  }
  out[pos++] = v;
  return pos;
}

function readUvarint(bytes: Uint8Array, offset: number): { value: number; nextOffset: number } {
  let result = 0;
  let shift = 0;
  let pos = offset;
  for (;;) {
    if (pos >= bytes.length) {
      throw new RangeError("corrupted row: truncated varint");
    }
    const b = bytes[pos++]!;
    if (shift === 28 && (b & 0xf0) !== 0) {
      throw new RangeError("corrupted row: varint overflows uint32");
    }
    result |= (b & 0x7f) << shift;
    if ((b & 0x80) === 0) {
      return { value: result >>> 0, nextOffset: pos };
    }
    shift += 7;
  }
}

/** TOAST ポインタを含み得る生行タプル (`RawRowValue[]`) を無損失バイナリへ符号化する。 */
export function encodeRawRow(values: readonly RawRowValue[]): Uint8Array {
  const n = values.length;
  // TEXT の UTF-8 エンコード結果を一時保持し、1 回だけの配列確保で全列を書き込む。
  const encodedTexts: (Uint8Array | undefined)[] = new Array(n);

  let totalBytes = uvarintSize(n);
  for (let i = 0; i < n; i++) {
    const v = values[i]!;
    if (v === null) {
      totalBytes += 1;
    } else if (v.tag === "int") {
      const bi = v.value;
      if (bi < INT64_MIN || bi > INT64_MAX) {
        throw new RangeError(`encodeRow: int64 out of range: ${bi}`);
      }
      if (bi === 0n || bi === 1n) {
        totalBytes += 1;
      } else if (bi >= -128n && bi <= 127n) {
        totalBytes += 2;
      } else if (bi >= -32768n && bi <= 32767n) {
        totalBytes += 3;
      } else if (bi >= -2147483648n && bi <= 2147483647n) {
        totalBytes += 5;
      } else {
        totalBytes += 9;
      }
    } else if (v.tag === "real") {
      // NaN は SQLite と同じく NULL へ正規化して格納する。
      totalBytes += Number.isNaN(v.value) ? 1 : 9;
    } else if (v.tag === "text") {
      const utf8 = utf8Encoder.encode(v.value);
      encodedTexts[i] = utf8;
      totalBytes += 1 + uvarintSize(utf8.length) + utf8.length;
    } else if (v.tag === "blob") {
      totalBytes += 1 + uvarintSize(v.value.length) + v.value.length;
    } else if (v.tag === "toast_text") {
      if (v.blobId.length !== OVERFLOW_BLOB_ID_BYTES) throw new RangeError("encodeRawRow: invalid toast blobId");
      totalBytes += 1 + OVERFLOW_BLOB_ID_BYTES + 12;
    } else {
      if (v.blobId.length !== OVERFLOW_BLOB_ID_BYTES) throw new RangeError("encodeRawRow: invalid toast blobId");
      totalBytes += 1 + OVERFLOW_BLOB_ID_BYTES + 8;
    }
  }

  const out = new Uint8Array(totalBytes);
  const dv = new DataView(out.buffer, out.byteOffset, out.byteLength);
  let pos = writeUvarint(out, 0, n);

  for (let i = 0; i < n; i++) {
    const v = values[i]!;
    if (v === null) {
      out[pos++] = ROW_TAG_NULL;
    } else if (v.tag === "int") {
      const bi = v.value;
      if (bi === 0n) {
        out[pos++] = ROW_TAG_INT_ZERO;
      } else if (bi === 1n) {
        out[pos++] = ROW_TAG_INT_ONE;
      } else if (bi >= -128n && bi <= 127n) {
        out[pos++] = ROW_TAG_INT8;
        dv.setInt8(pos, Number(bi));
        pos += 1;
      } else if (bi >= -32768n && bi <= 32767n) {
        out[pos++] = ROW_TAG_INT16;
        dv.setInt16(pos, Number(bi), false);
        pos += 2;
      } else if (bi >= -2147483648n && bi <= 2147483647n) {
        out[pos++] = ROW_TAG_INT32;
        dv.setInt32(pos, Number(bi), false);
        pos += 4;
      } else {
        out[pos++] = ROW_TAG_INT64;
        dv.setBigInt64(pos, bi, false);
        pos += 8;
      }
    } else if (v.tag === "real") {
      if (Number.isNaN(v.value)) {
        out[pos++] = ROW_TAG_NULL;
      } else {
        out[pos++] = ROW_TAG_REAL64;
        dv.setFloat64(pos, v.value, false);
        pos += 8;
      }
    } else if (v.tag === "text") {
      const utf8 = encodedTexts[i]!;
      out[pos++] = ROW_TAG_TEXT;
      pos = writeUvarint(out, pos, utf8.length);
      out.set(utf8, pos);
      pos += utf8.length;
    } else if (v.tag === "blob") {
      out[pos++] = ROW_TAG_BLOB;
      pos = writeUvarint(out, pos, v.value.length);
      out.set(v.value, pos);
      pos += v.value.length;
    } else if (v.tag === "toast_text") {
      out[pos++] = ROW_TAG_TOAST_TEXT;
      out.set(v.blobId, pos);
      pos += OVERFLOW_BLOB_ID_BYTES;
      dv.setUint32(pos, v.byteLen, false);
      dv.setUint32(pos + 4, v.charLen ?? 0, false);
      dv.setUint32(pos + 8, v.chunkCount, false);
      pos += 12;
    } else {
      out[pos++] = ROW_TAG_TOAST_BLOB;
      out.set(v.blobId, pos);
      pos += OVERFLOW_BLOB_ID_BYTES;
      dv.setUint32(pos, v.byteLen, false);
      dv.setUint32(pos + 4, v.chunkCount, false);
      pos += 8;
    }
  }

  return out;
}

/** 行タプル (SqlValue[]) を無損失バイナリへ符号化する。 */
export function encodeRow(values: readonly SqlValue[]): Uint8Array {
  return encodeRawRow(values);
}

/** バイナリ表現から TOAST ポインタを含み得る生行タプル (`RawRowValue[]`) を無損失で復号する。 */
export function decodeRawRow(bytes: Uint8Array): RawRowValue[] {
  const dv = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const header = readUvarint(bytes, 0);
  const count = header.value;
  let pos = header.nextOffset;
  const out: RawRowValue[] = new Array(count);

  for (let i = 0; i < count; i++) {
    if (pos >= bytes.length) {
      throw new RangeError(`corrupted row: truncated before column ${i}`);
    }
    const tag = bytes[pos++]!;
    switch (tag) {
      case ROW_TAG_NULL:
        out[i] = null;
        break;
      case ROW_TAG_INT_ZERO:
        out[i] = { tag: "int", value: 0n };
        break;
      case ROW_TAG_INT_ONE:
        out[i] = { tag: "int", value: 1n };
        break;
      case ROW_TAG_INT8:
        if (pos + 1 > bytes.length) throw new RangeError("corrupted row: truncated int8");
        out[i] = { tag: "int", value: BigInt(dv.getInt8(pos)) };
        pos += 1;
        break;
      case ROW_TAG_INT16:
        if (pos + 2 > bytes.length) throw new RangeError("corrupted row: truncated int16");
        out[i] = { tag: "int", value: BigInt(dv.getInt16(pos, false)) };
        pos += 2;
        break;
      case ROW_TAG_INT32:
        if (pos + 4 > bytes.length) throw new RangeError("corrupted row: truncated int32");
        out[i] = { tag: "int", value: BigInt(dv.getInt32(pos, false)) };
        pos += 4;
        break;
      case ROW_TAG_INT64:
        if (pos + 8 > bytes.length) throw new RangeError("corrupted row: truncated int64");
        out[i] = { tag: "int", value: dv.getBigInt64(pos, false) };
        pos += 8;
        break;
      case ROW_TAG_REAL64: {
        if (pos + 8 > bytes.length) throw new RangeError("corrupted row: truncated real64");
        const num = dv.getFloat64(pos, false);
        pos += 8;
        out[i] = Number.isNaN(num) ? null : { tag: "real", value: num };
        break;
      }
      case ROW_TAG_TEXT: {
        const lenRes = readUvarint(bytes, pos);
        pos = lenRes.nextOffset;
        if (pos + lenRes.value > bytes.length) throw new RangeError("corrupted row: truncated text");
        const slice = bytes.subarray(pos, pos + lenRes.value);
        out[i] = { tag: "text", value: utf8Decoder.decode(slice) };
        pos += lenRes.value;
        break;
      }
      case ROW_TAG_BLOB: {
        const lenRes = readUvarint(bytes, pos);
        pos = lenRes.nextOffset;
        if (pos + lenRes.value > bytes.length) throw new RangeError("corrupted row: truncated blob");
        // 元の入力バッファから独立したコピーを返す (共有バッファ汚染を防ぐ)。
        out[i] = { tag: "blob", value: bytes.slice(pos, pos + lenRes.value) };
        pos += lenRes.value;
        break;
      }
      case ROW_TAG_TOAST_TEXT: {
        if (pos + OVERFLOW_BLOB_ID_BYTES + 12 > bytes.length)
          throw new RangeError("corrupted row: truncated toast text");
        const blobId = bytes.slice(pos, pos + OVERFLOW_BLOB_ID_BYTES);
        pos += OVERFLOW_BLOB_ID_BYTES;
        const byteLen = dv.getUint32(pos, false);
        const charLen = dv.getUint32(pos + 4, false);
        const chunkCount = dv.getUint32(pos + 8, false);
        pos += 12;
        out[i] = { tag: "toast_text", blobId, byteLen, charLen, chunkCount };
        break;
      }
      case ROW_TAG_TOAST_BLOB: {
        if (pos + OVERFLOW_BLOB_ID_BYTES + 8 > bytes.length)
          throw new RangeError("corrupted row: truncated toast blob");
        const blobId = bytes.slice(pos, pos + OVERFLOW_BLOB_ID_BYTES);
        pos += OVERFLOW_BLOB_ID_BYTES;
        const byteLen = dv.getUint32(pos, false);
        const chunkCount = dv.getUint32(pos + 4, false);
        pos += 8;
        out[i] = { tag: "toast_blob", blobId, byteLen, chunkCount };
        break;
      }
      default:
        throw new Error(`corrupted row: unknown column tag 0x${tag.toString(16)}`);
    }
  }

  if (pos !== bytes.length) {
    throw new Error(`corrupted row: ${bytes.length - pos} trailing byte(s)`);
  }
  return out;
}

/** バイナリ表現から行タプル (SqlValue[]) を無損失で復号する。未水和の TOAST ポインタがあれば例外にする。 */
export function decodeRow(bytes: Uint8Array): SqlValue[] {
  const raw = decodeRawRow(bytes);
  for (let i = 0; i < raw.length; i++) {
    if (isToastPointer(raw[i]!)) {
      throw new Error(`corrupted or unhydrated row: TOAST pointer at column ${i}`);
    }
  }
  return raw as SqlValue[];
}

/**
 * 複数の `encodeRow` 出力を 1 つの `encodeRow` バイナリへ結合する (multi-part WAL のパート統合用)。
 * パートが 1 つだけなら追加コピーなしでそのまま返す。
 */
export function mergeEncodedRows(parts: readonly Uint8Array[]): Uint8Array {
  if (parts.length === 0) return Uint8Array.of(0);
  if (parts.length === 1) return parts[0]!;
  let totalCols = 0;
  let totalPayloadBytes = 0;
  const payloads: Uint8Array[] = new Array(parts.length);
  for (let i = 0; i < parts.length; i++) {
    const part = parts[i]!;
    const header = readUvarint(part, 0);
    totalCols += header.value;
    const payload = part.subarray(header.nextOffset);
    payloads[i] = payload;
    totalPayloadBytes += payload.byteLength;
  }
  const out = new Uint8Array(uvarintSize(totalCols) + totalPayloadBytes);
  let pos = writeUvarint(out, 0, totalCols);
  for (let i = 0; i < payloads.length; i++) {
    const p = payloads[i]!;
    out.set(p, pos);
    pos += p.byteLength;
  }
  return out;
}
