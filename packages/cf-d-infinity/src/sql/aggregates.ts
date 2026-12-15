// 2 段階集約アキュムレータ (`CountAcc`, `SumAcc`, `AvgAcc`, `MinMaxAcc`, `GroupConcatAcc`) と
// GROUP BY / DISTINCT / HashJoin 用の正規ハッシュキー生成。
//
// 設計原則:
// - `SumAcc` は整数成分を任意精度 `BigInt` (`intSum`)、実数成分を `realSum` (`isReal` フラグ付き) で
//   別個に保持し、`encodePartial()` で両方を無損失シリアライズ、int64 範囲検査は `finalize()` のみで行う。
//   これにより複数 Region 間の合算が完全な可換モノイドとなり、行配置によるオーバーフロー反転・値欠落を防ぐ (規則 4)。
// - `MinMaxAcc.step()` / `mergePartial()` は新しい勝者を採用したときに `true` を返し、
//   単一 MIN/MAX クエリの裸列 (`bareValues`) 追跡を 1 段階・2 段階の双方で厳密に同期する。

import { SqlError } from "../errors";
import {
  INT64_MAX,
  INT64_MIN,
  asciiFold,
  compareValues,
  sqlBlob,
  sqlInt,
  sqlReal,
  sqlText,
  type Collation,
  type SqlValue,
} from "../value";
import type { BoundAggCall } from "./expr-ir";
import {
  NEG_TWO_POW_63_FLOAT,
  TWO_POW_63_FLOAT,
  bytesToUpperHex,
  castToTextValue,
  numerifyForArithmetic,
} from "./functions";

/**
 * 2 段階集約アキュムレータ。
 * `encodePartial()` / `mergePartial()` で RegionDO Coprocessor から Worker へ部分状態を無損失転送する。
 */
export interface AggAccumulator {
  /** 1 行を投入する。`MinMaxAcc` が新たな勝者を採用した場合は true を返す。 */
  step(args: readonly SqlValue[]): boolean;
  /** 同種集約の部分状態 (`encodePartial()` の出力) を合算する。`MinMaxAcc` が勝者を更新したら true。 */
  mergePartial(partial: SqlValue): boolean;
  /** Coprocessor 出口用の中間状態を 1 つの SqlValue としてシリアライズする。 */
  encodePartial(): SqlValue;
  /** 最終集約値を出力する。 */
  finalize(): SqlValue;
  /** 内部状態のおおよそのメモリ占有量 (バイト、資源上限判定用)。 */
  estimateBytes(): number;
}

/** GROUP BY / DISTINCT / 集約 DISTINCT 用の正規ハッシュキー文字列を生成する。 */
export function valueHashKey(v: SqlValue, collation: Collation = "BINARY"): string {
  if (v === null) return "N";
  switch (v.tag) {
    case "int":
      // 整数と等価な float64 (例: 5n と 5.0) が同一キーに衝突するよう数値正規化する。
      return `M:${v.value.toString()}`;
    case "real": {
      const r = v.value;
      if (Number.isNaN(r)) return "N";
      if (r === 0) return "M:0";
      if (
        Number.isFinite(r) &&
        r > NEG_TWO_POW_63_FLOAT &&
        r < TWO_POW_63_FLOAT &&
        Math.trunc(r) === r
      ) {
        return `M:${BigInt(r).toString()}`;
      }
      if (r === NEG_TWO_POW_63_FLOAT) return `M:${INT64_MIN.toString()}`;
      return `F:${r}`;
    }
    case "text": {
      const s =
        collation === "NOCASE"
          ? asciiFold(v.value)
          : collation === "RTRIM"
            ? v.value.replace(/ +$/, "")
            : v.value;
      return `T:${s}`;
    }
    case "blob":
      return `B:${bytesToUpperHex(v.value)}`;
  }
}

/** 複数列タプルの正規ハッシュキー (GROUP BY / DISTINCT / HashJoin 用)。 */
export function tupleHashKey(values: readonly SqlValue[], collations?: readonly Collation[]): string {
  let out = "";
  for (let i = 0; i < values.length; i++) {
    const part = valueHashKey(values[i]!, collations?.[i] ?? "BINARY");
    out += `${part.length}:${part};`;
  }
  return out;
}

/** 非負 BigInt のビッグエンディアン最小バイト列への符号化 (0n -> 空配列)。 */
function encodeBigUintMagnitude(mag: bigint): Uint8Array {
  if (mag === 0n) return new Uint8Array(0);
  const bytes: number[] = [];
  let cur = mag;
  while (cur > 0n) {
    bytes.push(Number(cur & 0xffn));
    cur >>= 8n;
  }
  bytes.reverse();
  return new Uint8Array(bytes);
}

/** ビッグエンディアン符号なしバイト列から BigInt を復元する。 */
function decodeBigUintMagnitude(bytes: Uint8Array): bigint {
  let mag = 0n;
  for (let i = 0; i < bytes.length; i++) {
    mag = (mag << 8n) | BigInt(bytes[i]!);
  }
  return mag;
}

function estimateSqlValueBytes(v: SqlValue): number {
  if (v === null) return 8;
  switch (v.tag) {
    case "int":
    case "real":
      return 24;
    case "text":
      return 32 + v.value.length * 2;
    case "blob":
      return 40 + v.value.byteLength;
  }
}

class CountAcc implements AggAccumulator {
  private count = 0n;
  private readonly seen?: Set<string>;
  private seenBytes = 0;

  constructor(
    private readonly isStar: boolean,
    distinct: boolean,
    private readonly collation: Collation,
  ) {
    if (distinct) this.seen = new Set();
  }

  step(args: readonly SqlValue[]): boolean {
    if (this.isStar) {
      this.count += 1n;
      return false;
    }
    const v = args[0] ?? null;
    if (v === null) return false;
    if (this.seen) {
      const k = valueHashKey(v, this.collation);
      if (this.seen.has(k)) return false;
      this.seen.add(k);
      this.seenBytes += 48 + k.length * 2;
    }
    this.count += 1n;
    return false;
  }

  mergePartial(partial: SqlValue): boolean {
    if (partial !== null && partial.tag === "int") {
      this.count += partial.value;
    }
    return false;
  }

  encodePartial(): SqlValue {
    return sqlInt(this.count);
  }

  finalize(): SqlValue {
    return sqlInt(this.count);
  }

  estimateBytes(): number {
    return 48 + this.seenBytes;
  }
}

/**
 * SUM / TOTAL アキュムレータ。
 * `sum` モードでは整数を任意精度 `BigInt` (`intSum`)、実数を `realSum` (`isReal`) として分離保持し、
 * `encodePartial()` に `[flags(1B) | realSum(8B BE) | |intSum|(BE bytes)]` の完全状態を書き出す。
 * `[INT64_MIN, INT64_MAX]` のオーバーフロー判定は全 Region 合算後の `finalize()` のみで実行する。
 */
class SumAcc implements AggAccumulator {
  private hasValue = false;
  private isReal = false;
  private intSum = 0n;
  private realSum = 0.0;
  private readonly seen?: Set<string>;
  private seenBytes = 0;

  constructor(
    private readonly mode: "sum" | "total",
    distinct: boolean,
    private readonly collation: Collation,
  ) {
    if (distinct) this.seen = new Set();
  }

  private addNumeric(v: Exclude<SqlValue, null>): void {
    const num = numerifyForArithmetic(v);
    this.hasValue = true;
    if (this.mode === "total") {
      this.isReal = true;
      this.realSum += num.tag === "real" ? num.value : Number(num.value);
      return;
    }
    if (num.tag === "real") {
      this.isReal = true;
      this.realSum += num.value;
      return;
    }
    // 整数値は常に厳密 BigInt に加算 (実数混在時も finalize() まで丸め誤差・桁落ちを遅らせる)。
    this.intSum += num.value;
  }

  step(args: readonly SqlValue[]): boolean {
    const v = args[0] ?? null;
    if (v === null) return false;
    if (this.seen) {
      const k = valueHashKey(v, this.collation);
      if (this.seen.has(k)) return false;
      this.seen.add(k);
      this.seenBytes += 48 + k.length * 2;
    }
    this.addNumeric(v);
    return false;
  }

  mergePartial(partial: SqlValue): boolean {
    if (partial === null) return false;
    if (this.mode === "total") {
      this.addNumeric(partial);
      return false;
    }
    if (partial.tag === "blob" && partial.value.byteLength >= 9) {
      const bytes = partial.value;
      const flags = bytes[0]!;
      const pIsReal = (flags & 0x01) !== 0;
      const intNeg = (flags & 0x02) !== 0;
      const dv = new DataView(bytes.buffer, bytes.byteOffset, 9);
      const pRealSum = dv.getFloat64(1, false);
      const mag = decodeBigUintMagnitude(bytes.subarray(9));
      const pIntSum = intNeg ? -mag : mag;

      this.hasValue = true;
      if (pIsReal) this.isReal = true;
      this.intSum += pIntSum;
      this.realSum += pRealSum;
      return false;
    }
    // フォールバック: 生の数値が直接渡された場合
    this.addNumeric(partial);
    return false;
  }

  encodePartial(): SqlValue {
    if (!this.hasValue) return null;
    if (this.mode === "total") return sqlReal(this.realSum);
    const intNeg = this.intSum < 0n;
    const magBytes = encodeBigUintMagnitude(intNeg ? -this.intSum : this.intSum);
    const out = new Uint8Array(9 + magBytes.length);
    out[0] = (this.isReal ? 0x01 : 0x00) | (intNeg ? 0x02 : 0x00);
    const dv = new DataView(out.buffer);
    dv.setFloat64(1, this.realSum, false);
    out.set(magBytes, 9);
    return sqlBlob(out);
  }

  finalize(): SqlValue {
    if (!this.hasValue) {
      return this.mode === "total" ? sqlReal(0.0) : null;
    }
    if (this.mode === "total") {
      return sqlReal(this.realSum);
    }
    if (this.isReal) {
      return sqlReal(Number(this.intSum) + this.realSum);
    }
    if (this.intSum < INT64_MIN || this.intSum > INT64_MAX) {
      throw new SqlError("integer overflow");
    }
    return sqlInt(this.intSum);
  }

  estimateBytes(): number {
    return 80 + this.seenBytes;
  }
}

class AvgAcc implements AggAccumulator {
  private sum = 0.0;
  private count = 0n;
  private readonly seen?: Set<string>;
  private seenBytes = 0;

  constructor(
    distinct: boolean,
    private readonly collation: Collation,
  ) {
    if (distinct) this.seen = new Set();
  }

  step(args: readonly SqlValue[]): boolean {
    const v = args[0] ?? null;
    if (v === null) return false;
    if (this.seen) {
      const k = valueHashKey(v, this.collation);
      if (this.seen.has(k)) return false;
      this.seen.add(k);
      this.seenBytes += 48 + k.length * 2;
    }
    const num = numerifyForArithmetic(v);
    this.sum += num.tag === "real" ? num.value : Number(num.value);
    this.count += 1n;
    return false;
  }

  mergePartial(partial: SqlValue): boolean {
    if (partial === null || partial.tag !== "blob" || partial.value.byteLength !== 16) return false;
    const dv = new DataView(partial.value.buffer, partial.value.byteOffset, 16);
    this.sum += dv.getFloat64(0, false);
    this.count += dv.getBigInt64(8, false);
    return false;
  }

  encodePartial(): SqlValue {
    if (this.count === 0n) return null;
    const buf = new Uint8Array(16);
    const dv = new DataView(buf.buffer);
    dv.setFloat64(0, this.sum, false);
    dv.setBigInt64(8, this.count, false);
    return sqlBlob(buf);
  }

  finalize(): SqlValue {
    if (this.count === 0n) return null;
    return sqlReal(this.sum / Number(this.count));
  }

  estimateBytes(): number {
    return 64 + this.seenBytes;
  }
}

class MinMaxAcc implements AggAccumulator {
  private best: SqlValue = null;

  constructor(
    private readonly isMin: boolean,
    private readonly collation: Collation,
  ) {}

  step(args: readonly SqlValue[]): boolean {
    const v = args[0] ?? null;
    if (v === null) return false;
    if (this.best === null) {
      this.best = v;
      return true;
    }
    const cmp = compareValues(v, this.best, this.collation);
    if (this.isMin ? cmp < 0 : cmp > 0) {
      this.best = v;
      return true;
    }
    return false;
  }

  mergePartial(partial: SqlValue): boolean {
    return this.step([partial]);
  }

  encodePartial(): SqlValue {
    return this.best;
  }

  finalize(): SqlValue {
    return this.best;
  }

  estimateBytes(): number {
    return 48 + estimateSqlValueBytes(this.best);
  }
}

class GroupConcatAcc implements AggAccumulator {
  private readonly items: string[] = [];
  private readonly seps: string[] = [];
  private readonly seen?: Set<string>;
  private textBytes = 0;
  private seenBytes = 0;

  constructor(
    distinct: boolean,
    private readonly collation: Collation,
  ) {
    if (distinct) this.seen = new Set();
  }

  step(args: readonly SqlValue[]): boolean {
    const v = args[0] ?? null;
    if (v === null) return false;
    if (this.seen) {
      const k = valueHashKey(v, this.collation);
      if (this.seen.has(k)) return false;
      this.seen.add(k);
      this.seenBytes += 48 + k.length * 2;
    }
    const sepArg = args.length >= 2 ? args[1]! : sqlText(",");
    const sep = sepArg === null ? "" : castToTextValue(sepArg);
    const str = castToTextValue(v);
    if (this.items.length > 0) {
      this.seps.push(sep);
      this.textBytes += 24 + sep.length * 2;
    }
    this.items.push(str);
    this.textBytes += 24 + str.length * 2;
    return false;
  }

  mergePartial(partial: SqlValue): boolean {
    if (partial === null) return false;
    const str = castToTextValue(partial);
    if (this.items.length > 0) {
      this.seps.push(",");
      this.textBytes += 26;
    }
    this.items.push(str);
    this.textBytes += 24 + str.length * 2;
    return false;
  }

  encodePartial(): SqlValue {
    return this.finalize();
  }

  finalize(): SqlValue {
    if (this.items.length === 0) return null;
    let out = this.items[0]!;
    for (let i = 1; i < this.items.length; i++) {
      out += (this.seps[i - 1] ?? ",") + this.items[i]!;
    }
    return sqlText(out);
  }

  estimateBytes(): number {
    return 80 + this.textBytes + this.seenBytes;
  }
}

/** 集約定義からアキュムレータを生成する。 */
export function createAggAccumulator(call: BoundAggCall): AggAccumulator {
  switch (call.func) {
    case "count":
      return new CountAcc(call.isStar, call.distinct, call.collation);
    case "sum":
      return new SumAcc("sum", call.distinct, call.collation);
    case "total":
      return new SumAcc("total", call.distinct, call.collation);
    case "avg":
      return new AvgAcc(call.distinct, call.collation);
    case "min":
      return new MinMaxAcc(true, call.collation);
    case "max":
      return new MinMaxAcc(false, call.collation);
    case "group_concat":
      return new GroupConcatAcc(call.distinct, call.collation);
  }
}

/** この集約が RegionDO Coprocessor での 2 段階 Partial/Final 分割に安全に対応できるか。 */
export function isDecomposableAgg(call: BoundAggCall): boolean {
  // DISTINCT や GROUP_CONCAT (順序・可変区切り依存) は 2 段階分割しない。
  if (call.distinct) return false;
  return call.func !== "group_concat";
}
