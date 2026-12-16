// 2 段階集約アキュムレータ (`CountAcc`, `SumAcc`, `MinMaxAcc`, `GroupConcatAcc`) と
// GROUP BY / DISTINCT / HashJoin 用の正規ハッシュキー生成。
//
// 設計原則:
// - `SumAcc` (SUM / TOTAL / AVG) は `ExactSumState` (`exact-sum.ts`) に整数と実数の厳密和を分けて持ち、
//   `encodePartial()` で無損失に運び、丸めと int64 範囲検査は `finalize()` で 1 回だけ行う。
//   これにより複数 Region 間の合算が完全な可換モノイドとなり、行配置で値・型・溢れの判定が変わらない (規則 4)。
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
import { ExactSumState } from "./exact-sum";
import type { BoundAggCall } from "./expr-ir";
import {
  NEG_TWO_POW_63_FLOAT,
  TWO_POW_63_FLOAT,
  bytesToUpperHex,
  castToTextValue,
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
 * SUM / TOTAL / AVG アキュムレータ。和は `ExactSumState` (整数の厳密和 + 2^-1074 固定小数点の実数厳密和) で持ち、
 * 部分集約は `ExactSumState.encode()` の BLOB で無損失に運ぶ。丸めは `finalize()` で 1 回だけ行うため、
 * Region 数・分割境界・走査順に依らず同じ値になる (規則 4)。
 * sum() の int64 範囲検査も全 Region 合算後の `finalize()` だけで行う。
 */
class SumAcc implements AggAccumulator {
  private readonly state = new ExactSumState();
  private readonly seen?: Set<string>;
  private seenBytes = 0;

  constructor(
    private readonly mode: "sum" | "total" | "avg",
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
    this.state.add(v);
    return false;
  }

  mergePartial(partial: SqlValue): boolean {
    if (partial === null) return false;
    if (partial.tag !== "blob") {
      throw new Error(`invalid ${this.mode}() partial state: ${partial.tag}`);
    }
    this.state.merge(ExactSumState.decode(partial.value));
    return false;
  }

  encodePartial(): SqlValue {
    if (this.state.count === 0n) return null;
    return sqlBlob(this.state.encode());
  }

  finalize(): SqlValue {
    const st = this.state;
    switch (this.mode) {
      case "total":
        return sqlReal(st.count === 0n ? 0.0 : st.toFloat64());
      case "avg":
        // SQLite と同じく、丸めた和を件数で割る (厳密な商ではない)。
        return st.count === 0n ? null : sqlReal(st.toFloat64() / Number(st.count));
      case "sum":
        if (st.count === 0n) return null;
        if (st.isFloat) return sqlReal(st.toFloat64());
        if (st.intSum < INT64_MIN || st.intSum > INT64_MAX) {
          throw new SqlError("integer overflow");
        }
        return sqlInt(st.intSum);
    }
  }

  estimateBytes(): number {
    return this.state.estimateBytes() + this.seenBytes;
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
    case "total":
    case "avg":
      return new SumAcc(call.func, call.distinct, call.collation);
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
