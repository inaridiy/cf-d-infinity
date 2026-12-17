// SUM / TOTAL / AVG 共通の正確な可換和 (規則 4: 行の配置・部分和の切れ目・走査順に依らない)。
//
// 設計:
// - 有限の float64 はすべて 2^-1074 の整数倍 (2 進の有限小数) なので、和を `fixed * 2^-1074` の BigInt 固定小数点で
//   丸めなしに保持する。加算は整数の加算なので結合的・可換的であり、Region 数や分割境界で値が変わらない。
//   Shewchuk の float64 展開は途中の和が float64 の範囲を超えると (例: 1e308 + 1e308 - 1e308) Inf/NaN に崩れ、
//   順序依存になるため採らない。固定小数点なら途中の桁溢れも起きない。
// - 整数入力は `intSum` (BigInt) に別に積む。整数だけの sum() は int64 範囲検査と INTEGER 結果に使い、
//   実数と混ざる場合は確定時に `intSum << 1074` として固定小数点へ合流させ、最後に 1 回だけ最近接偶数丸めする。
// - ±Infinity / NaN は固定小数点に入らないので旗で数える (+Inf と -Inf が両方あれば NaN = SQL では NULL)。
// - 状態の大きさは入力数に対して対数的にしか増えない (|fixed| < 2^(2098 + log2 件数))。資源上限は不要。
//
// SQLite 3.43 以降は Kahan-Babuska-Neumaier 補償和で近似するため、ほとんどの入力で正確な丸め結果と一致するが、
// 途中で float64 の範囲を超える入力 (1e308, 1e308, -1e308 で SQLite は Inf) では SQLite が走査順依存になり一致しない。
// その場合は配置非依存 (規則 4) を優先する。

import { INT64_MAX, INT64_MIN, type SqlValue } from "../value";
import { castToRealValue } from "./functions";

/** 固定小数点の 1 単位 = 2^-1074 (float64 の最小非正規数)。 */
const FIXED_SCALE_BITS = 1074n;

const f64View = new DataView(new ArrayBuffer(8));

/** 有限 float64 を `x * 2^1074` の BigInt へ丸めなしで変換する。 */
export function float64ToFixed(x: number): bigint {
  f64View.setFloat64(0, x, false);
  const hi = f64View.getUint32(0, false);
  const lo = f64View.getUint32(4, false);
  const exp = (hi >>> 20) & 0x7ff;
  // 仮数部 52 bit は 2^53 未満なので Number で正確に組み立ててから BigInt にする。
  const frac = BigInt((hi & 0xfffff) * 4294967296 + lo);
  let mag: bigint;
  if (exp === 0) {
    mag = frac; // 非正規数: frac * 2^-1074
  } else {
    // 正規数: (2^52 + frac) * 2^(exp - 1075) = (2^52 + frac) * 2^(exp - 1) * 2^-1074
    mag = (frac | (1n << 52n)) << BigInt(exp - 1);
  }
  return hi >>> 31 ? -mag : mag;
}

/** 2^k を float64 で正確に作る (k > 1023 は +Infinity、k < -1074 は 0)。 */
function pow2(k: number): number {
  if (k > 1023) return Infinity;
  if (k < -1074) return 0;
  if (k >= -1022) {
    f64View.setUint32(0, (k + 1023) << 20, false);
    f64View.setUint32(4, 0, false);
  } else {
    // 非正規数: 仮数部の bit (k + 1074) だけを立てる。
    const bit = k + 1074;
    if (bit >= 32) {
      f64View.setUint32(0, 1 << (bit - 32), false);
      f64View.setUint32(4, 0, false);
    } else {
      f64View.setUint32(0, 0, false);
      f64View.setUint32(4, 2 ** bit, false);
    }
  }
  return f64View.getFloat64(0, false);
}

function bitLength(mag: bigint): number {
  return mag === 0n ? 0 : mag.toString(2).length;
}

/** `fixed * 2^-1074` を最近接偶数丸めで float64 へ 1 回だけ丸める (範囲外は ±Infinity)。 */
export function fixedToFloat64(fixed: bigint): number {
  if (fixed === 0n) return 0;
  const neg = fixed < 0n;
  const mag = neg ? -fixed : fixed;
  const len = bitLength(mag);
  let out: number;
  if (len <= 53) {
    // 53 bit 以下は float64 で正確に表せ、2^-1074 倍も正確 (非正規数の格子そのもの)。
    out = Number(mag) * pow2(-1074);
  } else {
    const shift = len - 53;
    const bigShift = BigInt(shift);
    let q = mag >> bigShift;
    const rem = mag & ((1n << bigShift) - 1n);
    const half = 1n << (bigShift - 1n);
    if (rem > half || (rem === half && (q & 1n) === 1n)) q += 1n;
    // q <= 2^53 は Number で正確。2 の冪倍は結果が表せる限り正確で、超えれば IEEE どおり Infinity になる。
    out = Number(q) * pow2(shift - 1074);
  }
  return neg ? -out : out;
}

const PURE_INT_RE = /^[+-]?[0-9]+$/;

function isAsciiSpace(code: number): boolean {
  return code === 0x20 || (code >= 0x09 && code <= 0x0d);
}

/**
 * SQLite の sum()/total()/avg() が 1 入力をどう数えるか (`sqlite3_value_numeric_type` + `sqlite3_value_double`)。
 * - INTEGER、および全体が int64 に収まる整数表記の TEXT (前後の ASCII 空白可) は整数として積む。
 * - それ以外 (REAL、'12.0'・'1e2'・'12abc'・'abc' などの TEXT、すべての BLOB) は実数として、先頭の数値接頭辞の値を積む。
 *   非数値 TEXT も実数 0.0 として数えるため、結果は REAL になる。
 */
export function classifySumInput(
  v: Exclude<SqlValue, null>,
): { readonly isInt: true; readonly int: bigint } | { readonly isInt: false; readonly real: number } {
  switch (v.tag) {
    case "int":
      return { isInt: true, int: v.value };
    case "real":
      return { isInt: false, real: v.value };
    case "text": {
      const s = v.value;
      let start = 0;
      let end = s.length;
      while (start < end && isAsciiSpace(s.charCodeAt(start))) start++;
      while (end > start && isAsciiSpace(s.charCodeAt(end - 1))) end--;
      const trimmed = s.slice(start, end);
      if (PURE_INT_RE.test(trimmed)) {
        let p = trimmed.charCodeAt(0) === 43 || trimmed.charCodeAt(0) === 45 ? 1 : 0;
        while (p < trimmed.length && trimmed.charCodeAt(p) === 48) p++;
        // 先頭ゼロを除いて 20 桁以上は int64 を超えるため BigInt を作らない。
        if (trimmed.length - p <= 19) {
          const bi = BigInt(trimmed);
          if (bi >= INT64_MIN && bi <= INT64_MAX) return { isInt: true, int: bi };
        }
      }
      return { isInt: false, real: castToRealValue(v) };
    }
    case "blob":
      return { isInt: false, real: castToRealValue(v) };
  }
}

const FLAG_FLOAT = 0x01;
const FLAG_POS_INF = 0x02;
const FLAG_NEG_INF = 0x04;
const FLAG_NAN = 0x08;
const PARTIAL_VERSION = 0x01;

/** SUM / TOTAL / AVG が共有する正確な和の状態 (部分集約として無損失に符号化・合流できる可換モノイド)。 */
export class ExactSumState {
  /** NULL でない入力の件数。 */
  count = 0n;
  /** 整数入力の厳密和。 */
  intSum = 0n;
  /** 有限な実数入力の厳密和 (単位 2^-1074)。 */
  fixed = 0n;
  /** 整数でない入力 (REAL・非整数 TEXT・BLOB) を 1 つでも含むか。 */
  isFloat = false;
  posInf = false;
  negInf = false;
  nan = false;

  add(v: Exclude<SqlValue, null>): void {
    this.count += 1n;
    const c = classifySumInput(v);
    if (c.isInt) {
      this.intSum += c.int;
      return;
    }
    this.isFloat = true;
    const r = c.real;
    if (Number.isFinite(r)) {
      if (r !== 0) this.fixed += float64ToFixed(r);
    } else if (Number.isNaN(r)) {
      this.nan = true;
    } else if (r > 0) {
      this.posInf = true;
    } else {
      this.negInf = true;
    }
  }

  merge(o: ExactSumState): void {
    this.count += o.count;
    this.intSum += o.intSum;
    this.fixed += o.fixed;
    this.isFloat ||= o.isFloat;
    this.posInf ||= o.posInf;
    this.negInf ||= o.negInf;
    this.nan ||= o.nan;
  }

  /** 整数と実数を合わせた厳密和を float64 へ 1 回だけ丸める (+Inf と -Inf の混在・NaN は NaN)。 */
  toFloat64(): number {
    if (this.nan || (this.posInf && this.negInf)) return NaN;
    if (this.posInf) return Infinity;
    if (this.negInf) return -Infinity;
    if (this.fixed === 0n) return Number(this.intSum); // Number(BigInt) は最近接偶数丸め
    return fixedToFloat64((this.intSum << FIXED_SCALE_BITS) + this.fixed);
  }

  /**
   * 状態のおおよそのバイト数 (資源上限の見積り用)。|fixed| は 2^(2098 + log2 件数) 未満なので定数で上から押さえる
   * (行ごとに BigInt の桁数を数えない)。
   */
  estimateBytes(): number {
    return 96 + 2 * 288;
  }

  /** `[ver | flags | count(8B BE) | int(sign, len u16, mag) | fixed(sign, len u16, mag)]` に無損失で符号化する。 */
  encode(): Uint8Array {
    const intMag = encodeMagnitude(this.intSum < 0n ? -this.intSum : this.intSum);
    const fixedMag = encodeMagnitude(this.fixed < 0n ? -this.fixed : this.fixed);
    const out = new Uint8Array(2 + 8 + 3 + intMag.length + 3 + fixedMag.length);
    const dv = new DataView(out.buffer);
    out[0] = PARTIAL_VERSION;
    out[1] =
      (this.isFloat ? FLAG_FLOAT : 0) |
      (this.posInf ? FLAG_POS_INF : 0) |
      (this.negInf ? FLAG_NEG_INF : 0) |
      (this.nan ? FLAG_NAN : 0);
    dv.setBigUint64(2, this.count, false);
    let p = 10;
    for (const [neg, mag] of [
      [this.intSum < 0n, intMag],
      [this.fixed < 0n, fixedMag],
    ] as const) {
      out[p] = neg ? 1 : 0;
      dv.setUint16(p + 1, mag.length, false);
      out.set(mag, p + 3);
      p += 3 + mag.length;
    }
    return out;
  }

  static decode(bytes: Uint8Array): ExactSumState {
    if (bytes.length < 10 || bytes[0] !== PARTIAL_VERSION) {
      throw new Error("invalid SUM/TOTAL/AVG partial state");
    }
    const dv = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const s = new ExactSumState();
    const flags = bytes[1]!;
    s.isFloat = (flags & FLAG_FLOAT) !== 0;
    s.posInf = (flags & FLAG_POS_INF) !== 0;
    s.negInf = (flags & FLAG_NEG_INF) !== 0;
    s.nan = (flags & FLAG_NAN) !== 0;
    s.count = dv.getBigUint64(2, false);
    let p = 10;
    const readSigned = (): bigint => {
      if (p + 3 > bytes.length) throw new Error("invalid SUM/TOTAL/AVG partial state");
      const neg = bytes[p] === 1;
      const len = dv.getUint16(p + 1, false);
      if (p + 3 + len > bytes.length) throw new Error("invalid SUM/TOTAL/AVG partial state");
      const mag = decodeMagnitude(bytes.subarray(p + 3, p + 3 + len));
      p += 3 + len;
      return neg ? -mag : mag;
    };
    s.intSum = readSigned();
    s.fixed = readSigned();
    if (p !== bytes.length) throw new Error("invalid SUM/TOTAL/AVG partial state");
    return s;
  }
}

/** 非負 BigInt のビッグエンディアン最小バイト列 (0n は空配列)。 */
function encodeMagnitude(mag: bigint): Uint8Array {
  if (mag === 0n) return new Uint8Array(0);
  let hex = mag.toString(16);
  if (hex.length % 2 === 1) hex = "0" + hex;
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++) out[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  return out;
}

function decodeMagnitude(bytes: Uint8Array): bigint {
  if (bytes.length === 0) return 0n;
  let hex = "";
  for (let i = 0; i < bytes.length; i++) hex += bytes[i]!.toString(16).padStart(2, "0");
  return BigInt("0x" + hex);
}
