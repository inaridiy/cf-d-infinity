// 集約アキュムレータ (`CountAcc`, `SumAcc`, `MinMaxAcc`, `GroupConcatAcc`, `JsonGroupAcc`, `OrderedAcc`) と
// GROUP BY / DISTINCT / HashJoin 用の正規ハッシュキー生成。
//
// 設計原則:
// - `SumAcc` (SUM / TOTAL / AVG) は `ExactSumState` (`exact-sum.ts`) に整数と実数の厳密和を分けて持ち、
//   `encodePartial()` で無損失に運び、丸めと int64 範囲検査は `finalize()` で 1 回だけ行う。
//   これにより複数 Region 間の合算が完全な可換モノイドとなり、行配置で値・型・溢れの判定が変わらない (規則 4)。
// - `MinMaxAcc.step()` / `mergePartial()` は新しい勝者を採用したときに `true` を返し、
//   単一 MIN/MAX クエリの裸列 (`bareValues`) 追跡を 1 段階・2 段階の双方で厳密に同期する。
// - 結果が入力の並びに依る集約 (`isOrderSensitive`) は部分集約に分けず、並びの決まった入力を Worker で 1 度だけ読む。
//   集約の中の ORDER BY は `OrderedAcc` が行を溜めて並べ替え、内側のアキュムレータへ渡す。

import { SqlError } from "../errors";
import {
  INT64_MAX,
  INT64_MIN,
  asciiFold,
  compareOrderByKeys,
  compareValues,
  sqlBlob,
  sqlInt,
  sqlReal,
  sqlText,
  type Collation,
  type SortKeySpec,
  type SqlValue,
} from "../value";
import { ExactSumState } from "./exact-sum";
import { exprEquals, type BoundAggCall } from "./expr-ir";
import {
  NEG_TWO_POW_63_FLOAT,
  TWO_POW_63_FLOAT,
  bytesToUpperHex,
  castToTextValue,
} from "./functions";
import { jsonTextOf, jsonTextResult, quoteJsonString } from "./json";

/**
 * 2 段階集約アキュムレータ。
 * `encodePartial()` / `mergePartial()` で RegionDO Coprocessor から Worker へ部分状態を無損失転送する。
 */
export interface AggAccumulator {
  /** 1 行を投入する。args は `aggInputExprs` の値 (引数、集約の中の ORDER BY の項)。`MinMaxAcc` が新たな勝者を採用した場合は true を返す。 */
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

/** json(b)_group_array / json(b)_group_object。値の JSON の文面を溜め、最後につなぐ。 */
class JsonGroupAcc implements AggAccumulator {
  private readonly items: string[] = [];
  private readonly seen?: Set<string>;
  private bytes = 0;
  private steps = 0;

  constructor(
    private readonly isObject: boolean,
    private readonly blob: boolean,
    distinct: boolean,
    private readonly collation: Collation,
  ) {
    if (distinct) this.seen = new Set();
  }

  step(args: readonly SqlValue[]): boolean {
    const first = args[0] ?? null;
    if (this.seen) {
      const k = valueHashKey(first, this.collation);
      if (this.seen.has(k)) return false;
      this.seen.add(k);
      this.bytes += 48 + k.length * 2;
    }
    this.steps++;
    let item: string;
    if (this.isObject) {
      // 名前が NULL の組は、値を見ずに捨てる。
      if (first === null) return false;
      item = `${quoteJsonString(castToTextValue(first).split("\0", 1)[0]!)}:${jsonTextOf(args[1] ?? null)}`;
    } else {
      item = jsonTextOf(first);
    }
    this.items.push(item);
    this.bytes += 24 + item.length * 2;
    return false;
  }

  mergePartial(): boolean {
    throw new Error("json group aggregates have no partial state");
  }

  encodePartial(): SqlValue {
    throw new Error("json group aggregates have no partial state");
  }

  finalize(): SqlValue {
    const body = this.items.join(",");
    // 行がないとき、jsonb_* も JSONB ではなく文面を返す (SQLite 3.51 と同じ)。
    return jsonTextResult(this.isObject ? `{${body}}` : `[${body}]`, this.blob && this.steps > 0);
  }

  estimateBytes(): number {
    return 80 + this.bytes;
  }
}

/**
 * 集約の中の ORDER BY。行を溜め、項の順に (同じなら入力の順に) 並べて内側へ渡す。
 * DISTINCT は並べ替える前に重複を除く。同じとみなす値 (照合の下で等しい文字列、1 と 1.0) のうち残すのは最初のもの。ただし
 * 項が引数そのもの (`f(DISTINCT x ORDER BY x)`) なら最後のもの (SQLite は項の索引への上書きで重複を除く)。
 */
class OrderedAcc implements AggAccumulator {
  private readonly rows: { readonly args: readonly SqlValue[]; readonly keys: readonly SqlValue[] }[] = [];
  /** DISTINCT のときの、値から rows の添字への対応。 */
  private readonly seen?: Map<string, number>;
  private readonly keepLast: boolean;
  private bytes = 80;

  constructor(
    private readonly inner: () => AggAccumulator,
    private readonly argCount: number,
    private readonly orderBy: readonly SortKeySpec[],
    distinct: "first" | "last" | null,
    private readonly collation: Collation,
  ) {
    if (distinct) this.seen = new Map();
    this.keepLast = distinct === "last";
  }

  step(input: readonly SqlValue[]): boolean {
    const row = { args: input.slice(0, this.argCount), keys: input.slice(this.argCount) };
    if (this.seen) {
      const k = valueHashKey(input[0] ?? null, this.collation);
      const at = this.seen.get(k);
      if (at !== undefined) {
        if (this.keepLast) this.rows[at] = row;
        return false;
      }
      this.seen.set(k, this.rows.length);
      this.bytes += 48 + k.length * 2;
    }
    this.rows.push(row);
    this.bytes += 48;
    for (const v of input) this.bytes += estimateSqlValueBytes(v);
    return false;
  }

  mergePartial(): boolean {
    throw new Error("ordered aggregates have no partial state");
  }

  encodePartial(): SqlValue {
    throw new Error("ordered aggregates have no partial state");
  }

  finalize(): SqlValue {
    const acc = this.inner();
    // Array.prototype.sort は安定なので、項が同じ行は入力の順のまま残る。
    for (const r of [...this.rows].sort((a, b) => compareOrderByKeys(a.keys, b.keys, this.orderBy))) acc.step(r.args);
    return acc.finalize();
  }

  estimateBytes(): number {
    return this.bytes;
  }
}

/** 結果が入力の並びに依る集約か。 */
function isOrderSensitive(call: BoundAggCall): boolean {
  switch (call.func) {
    case "count":
    case "sum":
    case "total":
    case "avg":
    case "min":
    case "max":
      return false;
    case "group_concat":
    case "json_group_array":
    case "json_group_object":
    case "jsonb_group_array":
    case "jsonb_group_object":
      return true;
  }
}

/** 集約定義からアキュムレータを生成する。 */
export function createAggAccumulator(call: BoundAggCall): AggAccumulator {
  if (call.orderBy && isOrderSensitive(call)) {
    const { orderBy, distinct, ...plain } = call;
    const keep = !distinct ? null : orderBy.length === 1 && exprEquals(orderBy[0]!.expr, call.args[0]!) ? "last" : "first";
    return new OrderedAcc(() => createAggAccumulator({ ...plain, distinct: false }), call.args.length, orderBy, keep, call.collation);
  }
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
    case "json_group_array":
    case "jsonb_group_array":
      return new JsonGroupAcc(false, call.func === "jsonb_group_array", call.distinct, call.collation);
    case "json_group_object":
    case "jsonb_group_object":
      return new JsonGroupAcc(true, call.func === "jsonb_group_object", false, call.collation);
  }
}

/** この集約が RegionDO Coprocessor での 2 段階 Partial/Final 分割に安全に対応できるか。 */
export function isDecomposableAgg(call: BoundAggCall): boolean {
  // DISTINCT と、並びに依る集約は 2 段階分割しない。
  return !call.distinct && !isOrderSensitive(call);
}
