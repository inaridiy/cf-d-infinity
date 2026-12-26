// SQLite 互換 Memcomparable キー符号化と D∞ v2 統一キー空間 (`d/`, `g/`, `u/`)。
//
// 不変条件 I5:
// 1. 任意の SqlValue a, b に対し、compareBytes(encodeKeyValue(a), encodeKeyValue(b)) === compareValues(a, b, "BINARY")。
// 2. SQLite で等価な数値 (例: 5n と 5.0、0n と -0.0、-2^63 と -9223372036854775808.0) は
//    完全に同一のバイト列へ符号化される。
// 3. すべての符号化結果は prefix-free (自己区切り) であり、複数列タプル連結および
//    DESC 列のビット反転 (byte ^ 0xff) の両方において全順序と復号可能性が保たれる。
//
// 数値統一符号化の設計:
//   任意の非ゼロ有限 int64 または float64 は、一意な二進正規表現
//     x = sign * (1 + f) * 2^e   (e ∈ [-1074, 1023], 0 <= f < 1)
//   を持ち、小数部 f の有効ビット数は最大 62 bit (int64 の 2^63 - 1 が 62 bit、float64 が 52 bit) である。
//   したがって f * 2^64 は常に 64-bit 符号なし整数 M に無損失で収まる。
//   固定長 11 バイト ([tag(1B)] [biased_exp(2B BE)] [M(8B BE)]、負数は exp+M をビット反転) に
//   符号化することで、int64 ∪ float64 全体に対して ℝ の全順序と同型かつ完全に prefix-free になる。

import {
  INT64_MAX,
  INT64_MIN,
  asciiFold,
  compareBytes,
  stripTrailingAsciiSpaces,
  type Collation,
  type SqlValue,
} from "../value";
import type { KeySpan } from "../contracts/phase1";

export { compareBytes };

export type SortDirection = "ASC" | "DESC";

// 値タグ (SQLite 全順序: NULL < -Inf < 負有限 < 0 < 正有限 < +Inf < TEXT < BLOB)
const TAG_NULL = 0x00;
const TAG_NEG_INF = 0x01;
const TAG_NEG_FINITE = 0x02;
const TAG_ZERO = 0x03;
const TAG_POS_FINITE = 0x04;
const TAG_POS_INF = 0x05;
const TAG_TEXT = 0x10;
const TAG_BLOB = 0x20;

const FINITE_EXP_BIAS = 1074;
const FINITE_ENCODED_LEN = 11;
const UINT64_MASK = 0xffff_ffff_ffff_ffffn;

// D∞ v2 統一キー空間の接頭辞
/**
 * 行データおよびローカル索引 (`d / table_id(4B) / slot(1B) / (0=row | index_id)(4B) / ...`)。
 * 表 ID を slot より前に置くので、1 つの表の全キーが連続区間 `[d|table_id, d|(table_id+1))` に収まる (軸 B)。
 * 大きな表はその区間の中で slot により均等に分かれ、連番の主キーでも右端の Region に偏らない。
 */
export const KEY_PREFIX_DATA = 0x64; // 'd'
/**
 * TOAST オーバーフローチャンクのキーで、行のキーの直後に置く印 (`行のキー | 0x80 | blobId(16B) | chunkIdx(4B)`)。
 * 鍵の値のタグ (昇順 0x00〜0x20、降順はその反転 0xdf〜0xff) のどれとも違うので、行のキーの後ろに値が続いているのとは見分けられる。
 */
export const OVERFLOW_MARK = 0x80;
/** TOAST オーバーフロー blobId の固定長 (16 バイト)。 */
export const OVERFLOW_BLOB_ID_BYTES = 16;
/** FTS5 転置索引・文書長・コーパス統計 (`f / table_id(4B) / subkind(1B) / ...`)。 */
export const KEY_PREFIX_FTS = 0x66; // 'f'
/** グローバル非一意索引 (`g / table_id / index_id / enc(idx) / enc(pk)`)。 */
export const KEY_PREFIX_GLOBAL_INDEX = 0x67; // 'g'
/** グローバル一意索引 (`u / table_id / index_id / enc(unique) / (0x00 | 0x01+enc(pk))`)。 */
export const KEY_PREFIX_UNIQUE_INDEX = 0x75; // 'u'

const utf8Encoder = new TextEncoder();
const utf8Decoder = new TextDecoder("utf-8", { fatal: false, ignoreBOM: true });

// 単一スレッド同期変換用の共有スクラッチバッファ (float64 ↔ uint64 ビット変換で都度確保を避ける)
const scratchBuf = new ArrayBuffer(8);
const scratchDv = new DataView(scratchBuf);

/** 2 つのバイト列が等しいか判定する。 */
export function bytesEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

const HEX_CODES = Uint8Array.from("0123456789abcdef", (c) => c.charCodeAt(0));
/**
 * バイト列を Map や Set の鍵にするための 16 進表記。1 文字ずつ足すと、つなぎ目の分だけ 8 倍のメモリを掴んだままに
 * なる (24 バイトの鍵で 616 バイト)。取引の書込 1 件ごとに 1 つ持つので、まとめて作る。
 */
export function bytesToHex(bytes: Uint8Array): string {
  const CHUNK = 4096;
  if (bytes.length > CHUNK) {
    const parts: string[] = [];
    for (let i = 0; i < bytes.length; i += CHUNK) parts.push(bytesToHex(bytes.subarray(i, i + CHUNK)));
    return parts.join("");
  }
  const codes = new Array<number>(bytes.length * 2);
  for (let i = 0; i < bytes.length; i++) {
    codes[2 * i] = HEX_CODES[bytes[i]! >> 4]!;
    codes[2 * i + 1] = HEX_CODES[bytes[i]! & 15]!;
  }
  return String.fromCharCode.apply(null, codes);
}

/** 複数の Uint8Array を 1 つに連結する。 */
export function concatBytes(parts: readonly Uint8Array[]): Uint8Array {
  let total = 0;
  for (const p of parts) total += p.length;
  const out = new Uint8Array(total);
  let pos = 0;
  for (const p of parts) {
    out.set(p, pos);
    pos += p.length;
  }
  return out;
}

/** 正の uint64 (1 <= u <= 2^63) の最上位ビット位置 k (2^k <= u < 2^(k+1)) を返す。 */
function highestBitIndexUint64(u: bigint): number {
  const hi = Number(u >> 32n);
  if (hi !== 0) return 63 - Math.clz32(hi);
  const lo = Number(u & 0xffff_ffffn);
  return 31 - Math.clz32(lo);
}

/** 非ゼロ有限数 (neg, e, M) を 11 バイト固定長の ASC 表現へ書き込む。 */
function encodeFiniteNumberAsc(neg: boolean, e: number, m: bigint): Uint8Array {
  const eb = e + FINITE_EXP_BIAS;
  const out = new Uint8Array(FINITE_ENCODED_LEN);
  const dv = new DataView(out.buffer, out.byteOffset, out.byteLength);
  if (neg) {
    out[0] = TAG_NEG_FINITE;
    dv.setUint16(1, ~eb & 0xffff, false);
    dv.setBigUint64(3, ~m & UINT64_MASK, false);
  } else {
    out[0] = TAG_POS_FINITE;
    dv.setUint16(1, eb, false);
    dv.setBigUint64(3, m, false);
  }
  return out;
}

/**
 * 任意バイト列を 0x00 -> 0x00 0xFF、終端 0x00 0x00 でエスケープ符号化する。
 * 埋め込み NUL を含んでもバイト辞書順と prefix-free 性の両方を厳密に保つ。
 */
function encodeEscapedBytesAsc(tag: number, raw: Uint8Array): Uint8Array {
  let zeros = 0;
  for (let i = 0; i < raw.length; i++) {
    if (raw[i] === 0) zeros++;
  }
  const out = new Uint8Array(1 + raw.length + zeros + 2);
  let p = 0;
  out[p++] = tag;
  for (let i = 0; i < raw.length; i++) {
    const b = raw[i]!;
    if (b === 0) {
      out[p++] = 0x00;
      out[p++] = 0xff;
    } else {
      out[p++] = b;
    }
  }
  out[p++] = 0x00;
  out[p++] = 0x00;
  return out;
}

/** 単一の SqlValue を Memcomparable バイト列へ符号化する (既定: ASC / BINARY)。 */
export function encodeKeyValue(
  v: SqlValue,
  dir: SortDirection = "ASC",
  collation: Collation = "BINARY",
): Uint8Array {
  let asc: Uint8Array;

  if (v === null) {
    asc = new Uint8Array([TAG_NULL]);
  } else if (v.tag === "int") {
    const n = v.value;
    if (n < INT64_MIN || n > INT64_MAX) {
      throw new RangeError(`int64 out of range in encodeKeyValue: ${n}`);
    }
    if (n === 0n) {
      asc = new Uint8Array([TAG_ZERO]);
    } else {
      const neg = n < 0n;
      const u = neg ? -n : n;
      const k = highestBitIndexUint64(u);
      // k === 0 (u=1) および k === 63 (u=2^63) は小数部ビットがすべて 0。
      const m = k === 0 || k === 63 ? 0n : (u - (1n << BigInt(k))) << BigInt(64 - k);
      asc = encodeFiniteNumberAsc(neg, k, m);
    }
  } else if (v.tag === "real") {
    const r = v.value;
    if (Number.isNaN(r)) {
      asc = new Uint8Array([TAG_NULL]);
    } else if (r === 0) {
      // +0.0 も -0.0 も 0n と同一の単一タグへ正規化する。
      asc = new Uint8Array([TAG_ZERO]);
    } else if (r === -Infinity) {
      asc = new Uint8Array([TAG_NEG_INF]);
    } else if (r === Infinity) {
      asc = new Uint8Array([TAG_POS_INF]);
    } else {
      scratchDv.setFloat64(0, r, false);
      const bits = scratchDv.getBigUint64(0, false);
      const neg = (bits >> 63n) !== 0n;
      const rawExp = Number((bits >> 52n) & 0x7ffn);
      const frac52 = bits & 0x000f_ffff_ffff_ffffn;
      let e: number;
      let m: bigint;
      if (rawExp > 0) {
        // 正規化数: (1 + frac52 / 2^52) * 2^(rawExp - 1023)
        e = rawExp - 1023;
        m = frac52 << 12n;
      } else {
        // 非正規化数: frac52 * 2^-1074
        const k = highestBitIndexUint64(frac52);
        e = -1074 + k;
        m = k === 0 ? 0n : (frac52 - (1n << BigInt(k))) << BigInt(64 - k);
      }
      asc = encodeFiniteNumberAsc(neg, e, m);
    }
  } else if (v.tag === "text") {
    let text = v.value;
    if (collation === "NOCASE") {
      text = asciiFold(text);
    } else if (collation === "RTRIM") {
      text = stripTrailingAsciiSpaces(text);
    }
    asc = encodeEscapedBytesAsc(TAG_TEXT, utf8Encoder.encode(text));
  } else {
    asc = encodeEscapedBytesAsc(TAG_BLOB, v.value);
  }

  if (dir === "DESC") {
    // 符号化が prefix-free であるため、全バイトのビット反転で順序が厳密に逆転し復号も一意に決まる。
    for (let i = 0; i < asc.length; i++) {
      asc[i] = asc[i]! ^ 0xff;
    }
  }
  return asc;
}

/** 有限数値ペイロード (neg, e, M) を SqlValue に復号する (int64 で厳密表現できる場合は int へ正規化)。 */
function decodeFiniteNumber(neg: boolean, e: number, m: bigint): SqlValue {
  // int64 厳密一致チェック
  if (e === 63 && neg && m === 0n) {
    return { tag: "int", value: INT64_MIN };
  }
  if (e >= 0 && e <= 62) {
    const shift = BigInt(64 - e);
    const lowMask = (1n << shift) - 1n;
    if ((m & lowMask) === 0n) {
      const u = (1n << BigInt(e)) | (m >> shift);
      return { tag: "int", value: neg ? -u : u };
    }
  }

  // IEEE-754 float64 復元
  const signBit = neg ? 1n << 63n : 0n;
  let bits: bigint;
  if (e >= -1022 && e <= 1023) {
    bits = signBit | (BigInt(e + 1023) << 52n) | (m >> 12n);
  } else if (e >= -1074 && e <= -1023) {
    const k = e + 1074;
    const frac52 = (1n << BigInt(k)) | (k === 0 ? 0n : m >> BigInt(64 - k));
    bits = signBit | frac52;
  } else {
    throw new Error(`corrupted key: finite exponent out of range (${e})`);
  }
  scratchDv.setBigUint64(0, bits, false);
  return { tag: "real", value: scratchDv.getFloat64(0, false) };
}

/** Memcomparable バイト列の offset 位置から 1 値を復号し、次の読取位置を返す。 */
export function decodeKeyValue(
  bytes: Uint8Array,
  offset = 0,
  dir: SortDirection = "ASC",
): { value: SqlValue; nextOffset: number } {
  if (offset < 0 || offset >= bytes.length) {
    throw new RangeError(`corrupted key: unexpected end of buffer at offset ${offset}`);
  }
  const xor = dir === "DESC" ? 0xff : 0x00;
  const tag = bytes[offset]! ^ xor;

  switch (tag) {
    case TAG_NULL:
      return { value: null, nextOffset: offset + 1 };
    case TAG_NEG_INF:
      return { value: { tag: "real", value: -Infinity }, nextOffset: offset + 1 };
    case TAG_ZERO:
      return { value: { tag: "int", value: 0n }, nextOffset: offset + 1 };
    case TAG_POS_INF:
      return { value: { tag: "real", value: Infinity }, nextOffset: offset + 1 };
    case TAG_NEG_FINITE:
    case TAG_POS_FINITE: {
      if (offset + FINITE_ENCODED_LEN > bytes.length) {
        throw new RangeError("corrupted key: truncated finite number");
      }
      const neg = tag === TAG_NEG_FINITE;
      // 負数は格納時に ~ を施しているため、DESC の xor と合成して一括復元する。
      const inv = (neg ? 0xff : 0x00) ^ xor;
      const eb = ((bytes[offset + 1]! ^ inv) << 8) | (bytes[offset + 2]! ^ inv);
      let m = 0n;
      for (let i = 0; i < 8; i++) {
        m = (m << 8n) | BigInt(bytes[offset + 3 + i]! ^ inv);
      }
      return {
        value: decodeFiniteNumber(neg, eb - FINITE_EXP_BIAS, m),
        nextOffset: offset + FINITE_ENCODED_LEN,
      };
    }
    case TAG_TEXT:
    case TAG_BLOB: {
      const out: number[] = [];
      let p = offset + 1;
      for (;;) {
        if (p >= bytes.length) {
          throw new RangeError("corrupted key: unterminated escaped sequence");
        }
        const b = bytes[p++]! ^ xor;
        if (b === 0x00) {
          if (p >= bytes.length) {
            throw new RangeError("corrupted key: truncated escape marker");
          }
          const next = bytes[p++]! ^ xor;
          if (next === 0x00) break;
          if (next === 0xff) {
            out.push(0x00);
          } else {
            throw new Error(`corrupted key: invalid escape byte 0x${next.toString(16)}`);
          }
        } else {
          out.push(b);
        }
      }
      const raw = new Uint8Array(out);
      const value: SqlValue =
        tag === TAG_TEXT ? { tag: "text", value: utf8Decoder.decode(raw) } : { tag: "blob", value: raw };
      return { value, nextOffset: p };
    }
    default:
      throw new Error(`corrupted key: unknown value tag 0x${tag.toString(16)}`);
  }
}

/** 複数列タプルを連結符号化する。 */
export function encodeKeyTuple(
  values: readonly SqlValue[],
  dirs?: readonly SortDirection[],
  collations?: readonly Collation[],
): Uint8Array {
  if (values.length === 0) return new Uint8Array(0);
  const parts: Uint8Array[] = new Array(values.length);
  for (let i = 0; i < values.length; i++) {
    parts[i] = encodeKeyValue(values[i]!, dirs?.[i] ?? "ASC", collations?.[i] ?? "BINARY");
  }
  return concatBytes(parts);
}

/** 複数列タプルを指定個数だけ復号する。 */
export function decodeKeyTuple(
  bytes: Uint8Array,
  count: number,
  offset = 0,
  dirs?: readonly SortDirection[],
): { values: SqlValue[]; nextOffset: number } {
  const values: SqlValue[] = new Array(count);
  let pos = offset;
  for (let i = 0; i < count; i++) {
    const res = decodeKeyValue(bytes, pos, dirs?.[i] ?? "ASC");
    values[i] = res.value;
    pos = res.nextOffset;
  }
  return { values, nextOffset: pos };
}

/**
 * offset にある 1 つの値の符号の、次の位置。向き (昇順・降順) は先頭のタグで分かるので、表の定義は要らない。
 * 値の符号として読めなければ (途中で切れている、タグでない) -1。
 */
export function skipKeyValue(bytes: Uint8Array, offset: number): number {
  if (offset >= bytes.length) return -1;
  const first = bytes[offset]!;
  const xor = first <= TAG_BLOB ? 0x00 : 0xff;
  switch (first ^ xor) {
    case TAG_NULL:
    case TAG_NEG_INF:
    case TAG_ZERO:
    case TAG_POS_INF:
      return offset + 1;
    case TAG_NEG_FINITE:
    case TAG_POS_FINITE:
      return offset + FINITE_ENCODED_LEN <= bytes.length ? offset + FINITE_ENCODED_LEN : -1;
    case TAG_TEXT:
    case TAG_BLOB:
      for (let p = offset + 1; p + 1 < bytes.length; p++) {
        if ((bytes[p]! ^ xor) !== 0x00) continue;
        const next = bytes[++p]! ^ xor;
        if (next === 0x00) return p + 1;
        if (next !== 0xff) return -1;
      }
      return -1;
    default:
      return -1;
  }
}

/**
 * 保存の形の番号。キーや値の形を変えたら上げる。MetaDO は作るときにこれを書き、起動のたびに確かめる: 前の形のデータベースを、
 * 今の形として読み違えない (MetaKernel)。バックアップの目録の形式 (BACKUP_FORMAT) も、一緒に上げる。
 *   1: 番号を持たない (slot の欄が 16 ビット、TOAST のチャンクが slot の末尾、宣言した主キーが `u/`)。
 *   2: slot の欄が 1 バイトで 64 個、TOAST のチャンクが行のキーの下。宣言した主キーの項目が、行と同じ `d/` の、鍵の先頭の列の
 *      ハッシュの slot にあり、その表の行は rowid の下位の桁の slot にある (placesRowsByRowid)。
 */
export const STORAGE_LAYOUT = 2;

/**
 * 値の正規 Memcomparable 表現の 16 ビットのハッシュ (0..65535)。正規表現の上で計算するので、SQLite で等しい値
 * (5n と 5.0、0n と -0.0、NOCASE の 'a' と 'A') は必ず同じ値になる。FNV-1a 32-bit + Murmur3 fmix32 で、連番でも一様に散る。
 */
export function hash16Of(val: SqlValue, collation: Collation = "BINARY"): number {
  const encoded = encodeKeyValue(val, "ASC", collation);
  let h = 0x811c9dc5;
  for (let i = 0; i < encoded.length; i++) {
    h ^= encoded[i]!;
    h = Math.imul(h, 0x01000193);
  }
  // Murmur3 32-bit finalizer (アバランシェ拡散)
  h ^= h >>> 16;
  h = Math.imul(h, 0x85ebca6b);
  h ^= h >>> 13;
  h = Math.imul(h, 0xc2b2ae35);
  h ^= h >>> 16;
  return ((h >>> 16) ^ h) & 0xffff;
}

/**
 * 1 つの表の slot の数。行は `d | 表 | slot | 主キー` に置く。1 つの slot の中は主キーの順なので、slot ごとに頭出しして併合すれば、
 * 主キーの範囲と順を表の大きさに依らずに読める。その読取は slot の数だけ頭出しするので、数は小さいほど安い (16・64・256 で測って、
 * 1 回の範囲の読取が 0.4〜0.9 ms・0.9〜1.7 ms・2.6〜4.1 ms、読取集合の区間が 16・64・256 個)。大きいほど、連番の挿入が多くの Region に
 * 散り、Region の境目が slot の途中に来るのが遅くなる (表 1 つが slot の数 × 144〜256 MiB を超えてから)。境目が slot の途中にあっても
 * 表の走査は Region が行うが、行とそのローカル索引の項目は別の Region に分かれうる。
 */
export const HASH_SLOTS = 64;

/** slot の番号の一覧 (昇順)。 */
export const SLOT_NUMBERS: readonly number[] = Array.from({ length: HASH_SLOTS }, (_, i) => i);

/** 値のハッシュで決まる slot の番号 (0..HASH_SLOTS-1)。 */
export function hashSlotOf(val: SqlValue, collation: Collation = "BINARY"): number {
  return hash16Of(val, collation) % HASH_SLOTS;
}

/** slotOf が見る、表の定義の一部。 */
export interface RowPlacement {
  readonly rowidMode?: string;
  readonly indexes?: readonly { readonly origin?: string }[];
}
const BY_ROWID = new WeakMap<object, boolean>();
/**
 * 行を、隠し rowid の下位の桁で決まる slot に置く表か: 主キーを宣言した rowid の表 (`id TEXT PRIMARY KEY`、複合主キー)。
 *
 * そういう表の行のキーは隠し rowid で、宣言した主キーは索引 (origin "pk") にある。その索引の項目を鍵の先頭の列のハッシュの slot に
 * 置き、rowid を `seq * HASH_SLOTS + その slot` と採番する (rowidOf) ので、鍵の項目と行は同じ slot に並ぶ。行の slot は rowid だけから
 * 決まるので、行を指すもの (二次索引の項目、FTS5、読取集合) は今までどおり rowid だけを持てばよい。rowid を明示した行と、鍵の
 * 先頭の列を書き換えた行は、鍵の項目と行が別の slot になる (読取は 2 段になるが、答えは同じ)。
 */
export function placesRowsByRowid(table: RowPlacement): boolean {
  let by = BY_ROWID.get(table);
  if (by === undefined) BY_ROWID.set(table, (by = table.rowidMode === "hidden_rowid" && (table.indexes?.some((i) => i.origin === "pk") ?? false)));
  return by;
}

/** rowid の下位の桁が表す slot の番号 (負の rowid も 0..HASH_SLOTS-1 に入る)。 */
export function rowidSlot(rowid: bigint): number {
  const n = BigInt(HASH_SLOTS);
  return Number(((rowid % n) + n) % n);
}

/** 採番の通し番号 seq と slot から作る隠し rowid。seq の順が rowid の順になる (挿入の順を保つ)。 */
export function rowidOf(seq: bigint, slot: number): bigint {
  return seq * BigInt(HASH_SLOTS) + BigInt(slot);
}

/** rowid の通し番号 (rowidOf の seq)。明示した rowid にも使う: それより大きい seq の rowid は、どの slot でもその rowid より大きい。 */
export function rowidSeq(rowid: bigint): bigint {
  return (rowid - BigInt(rowidSlot(rowid))) / BigInt(HASH_SLOTS);
}

/** 通し番号の上限。これを超えると、rowid が int64 に収まらない。 */
export const MAX_ROWID_SEQ = ((1n << 63n) - 1n) / BigInt(HASH_SLOTS) - 1n;

/**
 * 表 table の、主キーの先頭の列が val の行を置く slot の番号。
 * 行の鍵・ローカル索引の鍵・その行の TOAST のチャンクは、全てこの slot に置く。
 */
export function slotOf(table: RowPlacement, val: SqlValue, collation: Collation = "BINARY"): number {
  if (val !== null && val.tag === "int" && placesRowsByRowid(table)) return rowidSlot(val.value);
  return hashSlotOf(val, collation);
}

function assertSlot(v: number): void {
  if (!Number.isInteger(v) || v < 0 || v > 0xff) {
    throw new RangeError(`slot must be one byte (0..255), got ${v}`);
  }
}

function assertUint32(v: number, name: string): void {
  if (!Number.isInteger(v) || v < 0 || v > 0xffff_ffff) {
    throw new RangeError(`${name} must be uint32 (0..4294967295), got ${v}`);
  }
}

/** `d/` キーの固定ヘッダ長 (`d(1B) | tableId(4B) | slot(1B) | kind(4B)`)。 */
export const DATA_KEY_HEADER_LEN = 10;
/** `d/` キーのうち表を決める接頭辞の長さ (`d(1B) | tableId(4B)`)。 */
const DATA_KEY_TABLE_PREFIX_LEN = 5;

/** 表の `d/` の中の、どの slot の行も後ろに持たない位置か。Region の境をここに置いても、その表は分かれない。 */
export const isPastLastSlot = (key: Uint8Array): boolean =>
  key.length > DATA_KEY_TABLE_PREFIX_LEN && key[0] === KEY_PREFIX_DATA && key[DATA_KEY_TABLE_PREFIX_LEN]! >= HASH_SLOTS;
/** `g/` / `u/` キーの固定ヘッダ長 (`g|u(1B) | tableId(4B) | indexId(4B)`)。 */
export const INDEX_KEY_HEADER_LEN = 9;
/** `g/` / `u/` キーのうち表を決める接頭辞の長さ (`g|u(1B) | tableId(4B)`)。 */
const INDEX_KEY_TABLE_PREFIX_LEN = 5;
/** `f/` キーの固定ヘッダ長 (`f(1B) | tableId(4B) | subkind(1B)`)。 */
export const FTS_KEY_HEADER_LEN = 6;
/** `f/` キーのうち表を決める接頭辞の長さ (`f(1B) | tableId(4B)`)。 */
export const FTS_KEY_TABLE_PREFIX_LEN = 5;

/** `d/` キーの固定ヘッダ。kind は 0 = 行データ、それ以外はローカル索引の indexId。 */
export interface DataKeyHeader {
  readonly tableId: number;
  readonly slot: number;
  readonly kind: number;
  /** enc(keys) の開始位置 (常に DATA_KEY_HEADER_LEN)。 */
  readonly tupleOffset: typeof DATA_KEY_HEADER_LEN;
}

/** `f/` (FTS5) キーの固定ヘッダ。subkind: 1=posting, 2=doclen, 3=stats stripe。 */
export interface FtsKeyHeader {
  readonly tableId: number;
  readonly subkind: number;
  readonly tupleOffset: typeof FTS_KEY_HEADER_LEN;
}

/** `f/` キーの固定ヘッダ (`f(1B) | tableId(4B BE) | subkind(1B)`) を符号化する。 */
export function encodeFtsHeader(tableId: number, subkind: number): Uint8Array {
  assertUint32(tableId, "tableId");
  if (!Number.isInteger(subkind) || subkind < 0 || subkind > 0xff) {
    throw new RangeError(`subkind must be uint8 (0..255), got ${subkind}`);
  }
  const out = new Uint8Array(FTS_KEY_HEADER_LEN);
  const dv = new DataView(out.buffer);
  out[0] = KEY_PREFIX_FTS;
  dv.setUint32(1, tableId, false);
  out[5] = subkind;
  return out;
}

/** `f/` キーの固定ヘッダを復号する。`f/` でない、またはヘッダに満たないキーは undefined。 */
export function decodeFtsKeyHeader(key: Uint8Array): FtsKeyHeader | undefined {
  if (key.length < FTS_KEY_HEADER_LEN || key[0] !== KEY_PREFIX_FTS) return undefined;
  const dv = new DataView(key.buffer, key.byteOffset, FTS_KEY_HEADER_LEN);
  return { tableId: dv.getUint32(1, false), subkind: key[5]!, tupleOffset: FTS_KEY_HEADER_LEN };
}

/** 表 tableId の全 FTS5 キー (`f/`) を覆う半開区間。 */
export function encodeFtsTableSpan(tableId: number): KeySpan {
  return prefixSpan(encodeFtsHeader(tableId, 0).subarray(0, FTS_KEY_TABLE_PREFIX_LEN));
}

/**
 * FTS5 語 (UTF-8 バイト列) を `encodeKeyValue(sqlText(...))` と同じタグ・NUL エスケープで符号化する。
 * `withTerminator = false` のときは末尾の `0x00 0x00` を省き、接頭辞検索 (`x*`) の `prefixSpan` に使う。
 */
export function encodeFtsTermBytes(utf8: Uint8Array, withTerminator = true): Uint8Array {
  const full = encodeEscapedBytesAsc(TAG_TEXT, utf8);
  return withTerminator ? full : full.subarray(0, full.length - 2);
}

/** `g/` / `u/` キーの固定ヘッダ。 */
export interface IndexKeyHeader {
  readonly prefix: typeof KEY_PREFIX_GLOBAL_INDEX | typeof KEY_PREFIX_UNIQUE_INDEX;
  readonly tableId: number;
  readonly indexId: number;
  /** enc(idx_cols) の開始位置 (常に INDEX_KEY_HEADER_LEN)。 */
  readonly tupleOffset: typeof INDEX_KEY_HEADER_LEN;
}

// ---- 固定ヘッダの唯一の符号化・復号箇所 ----
// バイト位置を知るのは writeDataHeader / decodeDataKeyHeader (`d/`) と writeGlobalHeader / decodeIndexKeyHeader
// (`g/`・`u/`) だけにする。他のモジュールはバイト位置を書かず、必ず以下の公開関数を通す。

function writeDataHeader(tableId: number, slot: number, kind: number): Uint8Array {
  assertUint32(tableId, "tableId");
  assertSlot(slot);
  assertUint32(kind, "kind");
  const out = new Uint8Array(DATA_KEY_HEADER_LEN);
  const dv = new DataView(out.buffer);
  out[0] = KEY_PREFIX_DATA;
  dv.setUint32(1, tableId, false);
  out[5] = slot;
  dv.setUint32(6, kind, false);
  return out;
}

/** `d/` キーの固定ヘッダを復号する。`d/` でない、またはヘッダに満たないキーは undefined。 */
export function decodeDataKeyHeader(key: Uint8Array): DataKeyHeader | undefined {
  if (key.length < DATA_KEY_HEADER_LEN || key[0] !== KEY_PREFIX_DATA) return undefined;
  const dv = new DataView(key.buffer, key.byteOffset, DATA_KEY_HEADER_LEN);
  return {
    tableId: dv.getUint32(1, false),
    slot: key[5]!,
    kind: dv.getUint32(6, false),
    tupleOffset: DATA_KEY_HEADER_LEN,
  };
}

/** `g/` / `u/` キーの固定ヘッダを復号する。それ以外の接頭辞やヘッダに満たないキーは undefined。 */
export function decodeIndexKeyHeader(key: Uint8Array): IndexKeyHeader | undefined {
  const prefix = key[0];
  if (key.length < INDEX_KEY_HEADER_LEN) return undefined;
  if (prefix !== KEY_PREFIX_GLOBAL_INDEX && prefix !== KEY_PREFIX_UNIQUE_INDEX) return undefined;
  const dv = new DataView(key.buffer, key.byteOffset, INDEX_KEY_HEADER_LEN);
  return { prefix, tableId: dv.getUint32(1, false), indexId: dv.getUint32(5, false), tupleOffset: INDEX_KEY_HEADER_LEN };
}

function writeGlobalHeader(prefix: number, tableId: number, indexId: number): Uint8Array {
  assertUint32(tableId, "tableId");
  assertUint32(indexId, "indexId");
  const out = new Uint8Array(INDEX_KEY_HEADER_LEN);
  const dv = new DataView(out.buffer);
  out[0] = prefix;
  dv.setUint32(1, tableId, false);
  dv.setUint32(5, indexId, false);
  return out;
}

/** 接頭辞 prefix を持つ全キーの半開区間 `[prefix, prefixEnd(prefix))`。 */
export function prefixSpan(prefix: Uint8Array): KeySpan {
  const endKey = prefixEnd(prefix);
  if (!endKey) throw new RangeError("prefix has no finite upper bound");
  return { startKey: prefix.slice(), endKey };
}

/**
 * 表 tableId の行データとローカル索引の全体を覆う区間。
 * 全表走査・ReadSpan・DROP TABLE・索引のバックフィルはこの区間だけを読む。
 */
export function encodeDataTableSpan(tableId: number): KeySpan {
  return prefixSpan(writeDataHeader(tableId, 0, 0).subarray(0, DATA_KEY_TABLE_PREFIX_LEN));
}

/** 表 tableId の全グローバル索引 (`g/`) または全一意索引 (`u/`) を覆う区間。 */
export function encodeIndexTableSpan(kind: "global" | "unique", tableId: number): KeySpan {
  const header = writeGlobalHeader(kind === "global" ? KEY_PREFIX_GLOBAL_INDEX : KEY_PREFIX_UNIQUE_INDEX, tableId, 0);
  return prefixSpan(header.subarray(0, INDEX_KEY_TABLE_PREFIX_LEN));
}

/** `d | 表 | slot | …` の鍵の slot だけを替えた写し。同じ主キーの範囲を、slot の数だけ並べるときに使う。 */
export function withDataSlot(key: Uint8Array, slot: number): Uint8Array {
  assertSlot(slot);
  const out = key.slice();
  out[5] = slot;
  return out;
}

/**
 * 表 tableId の `d/` を kind の決まったキーだけ読む走査の、次に読む範囲。
 *
 * その kind のキーは、slot ごとに 1 つの連なり `[d | 表 | slot | kind, d | 表 | slot | kind + 1)` に並ぶ。前向きの走査が at 以降を
 * 読むなら、at 以降にキーを持ちうる最初の連なり (at がその中なら at から) を返す。逆順の走査が at より前を読むなら、at より前に
 * キーを持ちうる最後の連なり (at がその中なら at まで) を返す。もうなければ null。
 */
export function dataRunAt(tableId: number, kind: number, at: Uint8Array, reverse: boolean): KeySpan | null {
  const run = (slot: number): KeySpan => prefixSpan(writeDataHeader(tableId, slot, kind));
  const table = writeDataHeader(tableId, 0, 0).subarray(0, DATA_KEY_TABLE_PREFIX_LEN);
  // at が表の `d/` の中にあれば、その slot。表より前か後ろなら、端の slot から見る。
  const inTable = at.length > DATA_KEY_TABLE_PREFIX_LEN && compareBytes(at.subarray(0, DATA_KEY_TABLE_PREFIX_LEN), table) === 0;
  const before = compareBytes(at, table) <= 0;
  if (!reverse) {
    if (!inTable && !before) return null;
    for (let slot = inTable ? at[DATA_KEY_TABLE_PREFIX_LEN]! : 0; slot < HASH_SLOTS; slot++) {
      const { startKey, endKey } = run(slot);
      if (compareBytes(at, endKey) < 0) return { startKey: compareBytes(at, startKey) > 0 ? at : startKey, endKey };
    }
    return null;
  }
  if (!inTable && before) return null;
  for (let slot = inTable ? Math.min(at[DATA_KEY_TABLE_PREFIX_LEN]!, HASH_SLOTS - 1) : HASH_SLOTS - 1; slot >= 0; slot--) {
    const { startKey, endKey } = run(slot);
    if (compareBytes(at, startKey) > 0) return { startKey, endKey: compareBytes(at, endKey) < 0 ? at : endKey };
  }
  return null;
}

/** 1 つの slot の行データ (kind = 0) またはローカル索引 (kind = indexId) の接頭辞 (ヘッダの全体)。 */
export function encodeDataSlotPrefix(tableId: number, slot: number, kind = 0): Uint8Array {
  return writeDataHeader(tableId, slot, kind);
}

/** ローカル索引キー空間の接頭辞 (indexId >= 1。0 は行データ)。 */
export function encodeLocalIndexPrefix(tableId: number, slot: number, indexId: number): Uint8Array {
  if (indexId === 0) throw new RangeError("local indexId must be >= 1");
  return writeDataHeader(tableId, slot, indexId);
}

/** チャンクのキーで、行のキーの後ろに付く長さ (印 1B + blobId 16B + chunkIdx 4B)。 */
const OVERFLOW_SUFFIX_LEN = 1 + OVERFLOW_BLOB_ID_BYTES + 4;

/** key が行データ (`d | tableId | slot | 0 | …`) のキー空間にあるか。 */
function isRowSpaceKey(key: Uint8Array): boolean {
  return key.length > DATA_KEY_HEADER_LEN && key[0] === KEY_PREFIX_DATA && (key[6]! | key[7]! | key[8]! | key[9]!) === 0;
}

/**
 * 行データのキー空間のキーを、鍵の値を 1 つずつ読み飛ばしていき、値でないバイトに当たった位置を返す。最後まで値なら key.length。
 * 値の途中で切れていれば -1。行のキーは値だけでできているので、途中で止まるのは、その後ろに TOAST の印が続くキーだけである。
 */
function endOfKeyValues(key: Uint8Array): number {
  let at: number = DATA_KEY_HEADER_LEN;
  while (at < key.length) {
    const next = skipKeyValue(key, at);
    if (next < 0) return key[at] === OVERFLOW_MARK ? at : -1;
    at = next;
  }
  return at;
}

/**
 * key が TOAST オーバーフローチャンクのキー (`行のキー | 0x80 | blobId(16B) | chunkIdx(4B)`) なら、その行のキーの長さ。違えば -1。
 *
 * キーのバイト列だけで決まる (`MvccStore` は表の定義を知らずに `K_main ⊔ K_overflow` を別の B-tree に分ける。Q11)。書込のたびに
 * 呼ばれるので、ほとんどのキーは、印があるはずの位置の 1 バイトを見るだけで違うと分かる。その位置がたまたま 0x80 の行のキーは、
 * 鍵の値を読み飛ばして確かめる: 行のキーは最後まで値が続き、チャンクのキーは印の位置でちょうど値が終わる。
 */
function overflowRowKeyLength(key: Uint8Array): number {
  const mark = key.length - OVERFLOW_SUFFIX_LEN;
  if (mark <= DATA_KEY_HEADER_LEN || key[mark] !== OVERFLOW_MARK || !isRowSpaceKey(key)) return -1;
  return endOfKeyValues(key) === mark ? mark : -1;
}

/** key が TOAST オーバーフローチャンクのキーか。 */
export function isOverflowKey(key: Uint8Array): boolean {
  return overflowRowKeyLength(key) >= 0;
}

/** チャンクのキーが属する行のキー。チャンクのキーでなければ null。 */
export function rowKeyOfOverflowKey(key: Uint8Array): Uint8Array | null {
  const length = overflowRowKeyLength(key);
  return length < 0 ? null : key.subarray(0, length);
}

/** TOAST オーバーフローチャンクのキー: `行のキー | 0x80 | blobId(16B) | chunkIdx(4B)`。行のすぐ後ろ、次の行の手前に並ぶ。 */
export function encodeOverflowChunkKey(rowKey: Uint8Array, blobId: Uint8Array, chunkIdx: number): Uint8Array {
  if (blobId.length !== OVERFLOW_BLOB_ID_BYTES)
    throw new RangeError(`blobId must be ${OVERFLOW_BLOB_ID_BYTES} bytes`);
  assertUint32(chunkIdx, "chunkIdx");
  const out = new Uint8Array(rowKey.length + OVERFLOW_SUFFIX_LEN);
  out.set(rowKey, 0);
  out[rowKey.length] = OVERFLOW_MARK;
  out.set(blobId, rowKey.length + 1);
  new DataView(out.buffer).setUint32(rowKey.length + 1 + OVERFLOW_BLOB_ID_BYTES, chunkIdx, false);
  return out;
}

/** 1 つの行の全オーバーフローチャンクの区間 (`行のキー | 0x80 …`)。 */
export function encodeOverflowRowSpan(rowKey: Uint8Array): KeySpan {
  const prefix = new Uint8Array(rowKey.length + 1);
  prefix.set(rowKey, 0);
  prefix[rowKey.length] = OVERFLOW_MARK;
  return prefixSpan(prefix);
}

/**
 * 区間 `[startKey, endKey)` の全キーが、1 つの行のオーバーフローチャンクの中に収まるかを判定する
 * (K_main ⊔ K_overflow の単一判定規則、規則 1 / Q11)。チャンク 1 つの点区間と、1 つの行のチャンクの区間が `true` になる。
 * チャンクのキーから始まっても、次の行まで届く区間は `false` で、本体表 (`latest`) を読む。
 */
export function isPureOverflowSpan(span: KeySpan): boolean {
  const start = span.startKey;
  if (!isRowSpaceKey(start)) return false;
  const mark = endOfKeyValues(start);
  if (mark < 0 || mark >= start.length) return false;
  return compareBytes(span.endKey, encodeOverflowRowSpan(start.subarray(0, mark)).endKey) <= 0;
}

/**
 * 境目に指されたキーを、行の頭へ切り下げる。行とその TOAST のチャンクの間、チャンクとチャンクの間には境目を置かない。
 *
 * 行のキーは `d | tableId | slot | 0` の後ろに主キーの値が pkColumns 個並んだもの。key がその後ろにさらにバイトを持つなら、
 * その行のキーまで切り詰める。主キーの列の数が分からないとき (表がまだない) は 1 と見る: 値 1 つの後ろで切れば、主キーが
 * 何列の表でも、行の途中にはならない。行データでないキー (ローカル索引、`g/`・`u/`・`f/`) と、値が揃う前で終わるキーはそのまま返す。
 */
export function rowStartOf(key: Uint8Array, pkColumns = 1): Uint8Array {
  if (!isRowSpaceKey(key)) return key;
  let at: number = DATA_KEY_HEADER_LEN;
  for (let i = 0; i < pkColumns; i++) {
    at = skipKeyValue(key, at);
    if (at < 0) return key;
  }
  return at < key.length ? key.subarray(0, at) : key;
}

/** グローバル索引キー空間の接頭辞: `g | tableId(4B) | indexId(4B)`。 */
export function encodeGlobalIndexPrefix(tableId: number, indexId: number): Uint8Array {
  return writeGlobalHeader(KEY_PREFIX_GLOBAL_INDEX, tableId, indexId);
}

/** 一意索引キー空間の接頭辞: `u | tableId(4B) | indexId(4B)`。 */
export function encodeUniqueIndexPrefix(tableId: number, indexId: number): Uint8Array {
  return writeGlobalHeader(KEY_PREFIX_UNIQUE_INDEX, tableId, indexId);
}

/** データ行キー: 行データの接頭辞 (kind = 0) に enc(pkValues) を続ける。 */
export function encodeDataRowKey(
  tableId: number,
  slot: number,
  pkValues: readonly SqlValue[],
  pkDirs?: readonly SortDirection[],
  pkCollations?: readonly Collation[],
): Uint8Array {
  return concatBytes([
    encodeDataSlotPrefix(tableId, slot, 0),
    encodeKeyTuple(pkValues, pkDirs, pkCollations),
  ]);
}

/**
 * ローカル索引キー (同一 slot 上で行データと共置される):
 * 接頭辞 (kind = indexId) | enc(idxValues) | enc(pkValues)
 */
export function encodeLocalIndexKey(
  tableId: number,
  slot: number,
  indexId: number,
  idxValues: readonly SqlValue[],
  pkValues: readonly SqlValue[],
  idxDirs?: readonly SortDirection[],
  pkDirs?: readonly SortDirection[],
  idxCollations?: readonly Collation[],
  pkCollations?: readonly Collation[],
): Uint8Array {
  return concatBytes([
    encodeLocalIndexPrefix(tableId, slot, indexId),
    encodeKeyTuple(idxValues, idxDirs, idxCollations),
    encodeKeyTuple(pkValues, pkDirs, pkCollations),
  ]);
}

/**
 * 宣言した主キーの索引 (行と同じ slot に置く一意索引) のキー:
 * `d | tableId | slot | indexId | enc(uniqueValues) | (NULL あり ? 0x01 + enc(pk) : 0x00)`
 *
 * slot は鍵の先頭の列のハッシュ (hashSlotOf)。値の後ろは `u/` の一意索引と同じで、NULL を含まない値は 1 つのキーに決まる。
 */
export function encodeKeyIndexKey(
  tableId: number,
  indexId: number,
  uniqueValues: readonly SqlValue[],
  pkValuesForNull: readonly SqlValue[],
  uniqueDirs?: readonly SortDirection[],
  pkDirs?: readonly SortDirection[],
  uniqueCollations?: readonly Collation[],
  pkCollations?: readonly Collation[],
): Uint8Array {
  const slot = hashSlotOf(uniqueValues[0] ?? null, uniqueCollations?.[0] ?? "BINARY");
  return concatBytes([
    encodeLocalIndexPrefix(tableId, slot, indexId),
    uniqueTail(uniqueValues, pkValuesForNull, uniqueDirs, pkDirs, uniqueCollations, pkCollations),
  ]);
}

/** 一意索引のキーの、ヘッダより後ろ: `enc(uniqueValues) | (NULL あり ? 0x01 + enc(pk) : 0x00)`。 */
function uniqueTail(
  uniqueValues: readonly SqlValue[],
  pkValuesForNull: readonly SqlValue[],
  uniqueDirs?: readonly SortDirection[],
  pkDirs?: readonly SortDirection[],
  uniqueCollations?: readonly Collation[],
  pkCollations?: readonly Collation[],
): Uint8Array {
  const hasNull = uniqueValues.some((v) => v === null || (v.tag === "real" && Number.isNaN(v.value)));
  const uniqEnc = encodeKeyTuple(uniqueValues, uniqueDirs, uniqueCollations);
  if (!hasNull) return concatBytes([uniqEnc, new Uint8Array([0x00])]);
  return concatBytes([uniqEnc, new Uint8Array([0x01]), encodeKeyTuple(pkValuesForNull, pkDirs, pkCollations)]);
}

/**
 * グローバル非一意索引キーを組み立てる:
 * `g(0x67) | tableId(4B BE) | indexId(4B BE) | enc(idxValues) | enc(pkValues)`
 */
export function encodeGlobalIndexKey(
  tableId: number,
  indexId: number,
  idxValues: readonly SqlValue[],
  pkValues: readonly SqlValue[],
  idxDirs?: readonly SortDirection[],
  pkDirs?: readonly SortDirection[],
  idxCollations?: readonly Collation[],
  pkCollations?: readonly Collation[],
): Uint8Array {
  return concatBytes([
    encodeGlobalIndexPrefix(tableId, indexId),
    encodeKeyTuple(idxValues, idxDirs, idxCollations),
    encodeKeyTuple(pkValues, pkDirs, pkCollations),
  ]);
}

/**
 * グローバル一意索引キーを組み立てる:
 * `u(0x75) | tableId(4B BE) | indexId(4B BE) | enc(uniqueValues) | (NULL あり ? 0x01 + enc(pk) : 0x00)`
 *
 * SQLite では UNIQUE 制約において NULL 同士は互いに異なるとみなされるため、
 * uniqueValues に 1 つでも NULL (または NaN) を含む場合は 0x01 + enc(pkValuesForNull) を末尾に付与して
 * 行ごとに独立キーとし、すべて非 NULL の場合は 0x00 終端で KV 上の一意性を直接強制する。
 */
export function encodeUniqueIndexKey(
  tableId: number,
  indexId: number,
  uniqueValues: readonly SqlValue[],
  pkValuesForNull: readonly SqlValue[],
  uniqueDirs?: readonly SortDirection[],
  pkDirs?: readonly SortDirection[],
  uniqueCollations?: readonly Collation[],
  pkCollations?: readonly Collation[],
): Uint8Array {
  return concatBytes([
    encodeUniqueIndexPrefix(tableId, indexId),
    uniqueTail(uniqueValues, pkValuesForNull, uniqueDirs, pkDirs, uniqueCollations, pkCollations),
  ]);
}

/**
 * 半開区間 `[prefix, prefixEnd(prefix))` 走査のための排他上限キーを返す。
 * prefix が空または全バイト 0xFF の場合は有限の上限が存在しないため null を返す。
 */
export function prefixEnd(prefix: Uint8Array): Uint8Array | null {
  for (let i = prefix.length - 1; i >= 0; i--) {
    if (prefix[i]! < 0xff) {
      const out = prefix.slice(0, i + 1);
      out[i] = out[i]! + 1;
      return out;
    }
  }
  return null;
}

/** key より厳密に大きい最小のバイト列 (末尾に 0x00 を付加) を返す。 */
export function nextKeyAfter(key: Uint8Array): Uint8Array {
  const out = new Uint8Array(key.length + 1);
  out.set(key, 0);
  out[key.length] = 0x00;
  return out;
}
