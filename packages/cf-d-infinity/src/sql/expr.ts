// Pure TypeScript による SQLite 厳密 5 型式 IR・評価器・スカラー関数・2 段階集約アキュムレータ。
//
// 設計原則:
// - 実行時 SQLite WASM に一切依存しない (Pure TypeScript 100%)。
// - RegionDO 同期 Coprocessor (`exec/coprocessor.ts`) と Worker 非同期 Batch Executor (`exec/operators.ts`) の
//   双方で完全に同一の式評価器を共有する (単一正規実装)。
// - `Date.now` / `new Date` / `Math.random` 等の非決定 API は一切使用しない。
// - `CAST(expr AS type)` と `applyAffinity` を厳密に分離し、SQLite の 3 値論理・演算子親和性・
//   int64 オーバーフロー時の REAL 昇格・照合順序 (BINARY / NOCASE / RTRIM) を再現する。

import type { LogicalPlan, PhysicalPlan } from "./plan";
import { SqlError, UnsupportedError } from "../errors";
import {
  INT64_MAX,
  INT64_MIN,
  applyAffinity,
  asciiFold,
  compareBytes,
  compareValues,
  formatSqliteReal,
  sqlBlob,
  sqlInt,
  sqlNull,
  sqlReal,
  sqlText,
  typeofValue,
  type Affinity,
  type Collation,
  type SqlInt,
  type SqlReal,
  type SqlValue,
} from "../value";

const utf8Encoder = new TextEncoder();
const utf8Decoder = new TextDecoder("utf-8", { fatal: false });

const TWO_POW_63_FLOAT = 9223372036854775808.0;
const NEG_TWO_POW_63_FLOAT = -9223372036854775808.0;

// ---- 1. BoundExpr IR 定義 ----

export type UnaryOp = "-" | "+" | "~" | "NOT";

export type BinaryOp =
  | "+"
  | "-"
  | "*"
  | "/"
  | "%"
  | "||"
  | "&"
  | "|"
  | "<<"
  | ">>"
  | "="
  | "!="
  | "<"
  | "<="
  | ">"
  | ">="
  | "IS"
  | "IS NOT"
  | "AND"
  | "OR"
  | "->"
  | "->>";

export type AggFuncName =
  | "count"
  | "sum"
  | "total"
  | "avg"
  | "min"
  | "max"
  | "group_concat";

export interface BoundAggCall {
  readonly func: AggFuncName;
  readonly isStar: boolean;
  readonly distinct: boolean;
  readonly args: readonly BoundExpr[];
  readonly filter?: BoundExpr;
  readonly collation: Collation;
}

export interface BoundCaseWhen {
  readonly cond: BoundExpr;
  readonly result: BoundExpr;
}

export type BoundExpr =
  | { readonly kind: "literal"; readonly value: SqlValue }
  | { readonly kind: "param"; readonly index: number; readonly name?: string }
  | {
      readonly kind: "col";
      readonly index: number;
      readonly affinity: Affinity;
      readonly collation: Collation;
      readonly name?: string;
      /** 0 または未指定は現在行。>= 1 は相関サブクエリで外側スコープを参照する深さ。 */
      readonly outerDepth?: number;
    }
  | { readonly kind: "unary"; readonly op: UnaryOp; readonly expr: BoundExpr }
  | {
      readonly kind: "binary";
      readonly op: BinaryOp;
      readonly left: BoundExpr;
      readonly right: BoundExpr;
    }
  | {
      readonly kind: "like";
      readonly op: "LIKE" | "GLOB";
      readonly negated: boolean;
      readonly expr: BoundExpr;
      readonly pattern: BoundExpr;
      readonly escape?: BoundExpr;
    }
  | { readonly kind: "collate"; readonly expr: BoundExpr; readonly collation: Collation }
  | { readonly kind: "is_null"; readonly expr: BoundExpr; readonly negated: boolean }
  | {
      readonly kind: "between";
      readonly expr: BoundExpr;
      readonly low: BoundExpr;
      readonly high: BoundExpr;
      readonly negated: boolean;
    }
  | {
      readonly kind: "in_list";
      readonly expr: BoundExpr;
      readonly list: readonly BoundExpr[];
      readonly negated: boolean;
    }
  | {
      readonly kind: "case";
      readonly base?: BoundExpr;
      readonly whens: readonly BoundCaseWhen[];
      readonly elseExpr?: BoundExpr;
    }
  | {
      readonly kind: "cast";
      readonly expr: BoundExpr;
      readonly targetType: string;
      readonly targetAffinity: Affinity;
    }
  | { readonly kind: "func"; readonly name: string; readonly args: readonly BoundExpr[] }
  | {
      readonly kind: "scalar_subquery";
      readonly query: LogicalPlan;
      readonly physical?: PhysicalPlan;
      readonly correlated: boolean;
      readonly outputAffinity: Affinity | null;
      readonly outputCollation: Collation;
    }
  | {
      readonly kind: "exists_subquery";
      readonly query: LogicalPlan;
      readonly physical?: PhysicalPlan;
      readonly negated: boolean;
      readonly correlated: boolean;
    }
  | {
      readonly kind: "in_subquery";
      readonly expr: BoundExpr;
      readonly query: LogicalPlan;
      readonly physical?: PhysicalPlan;
      readonly negated: boolean;
      readonly correlated: boolean;
      readonly rhsAffinity: Affinity | null;
      readonly rhsCollation: Collation;
    };

/** サブクエリ実行コールバック (非同期 Worker 側のみ提供。同期 Coprocessor では未指定)。 */
export interface SubqueryRunner {
  runSubquery(
    query: LogicalPlan,
    physical: PhysicalPlan | undefined,
    outerRows: readonly (readonly SqlValue[])[],
    maxRows?: number,
  ): Promise<SqlValue[][]>;
}

/** 式評価の実行文脈。 */
export interface EvalContext {
  /** バインド引数 (0 始まり)。 */
  readonly params: readonly SqlValue[];
  /** 相関サブクエリ用の外側行スタック (インデックス 0 が直近の外側)。 */
  readonly outerRows?: readonly (readonly SqlValue[])[];
  /** サブクエリ評価器 (非同期パスでのみ設定)。 */
  readonly subqueryRunner?: SubqueryRunner;
  /** 決定的な基準時刻 (UTC エポック ms)。CURRENT_DATE/TIME/TIMESTAMP 用。 */
  readonly nowMs?: number;
}

export const EMPTY_EVAL_CTX: EvalContext = { params: [] };

// ---- 2. 式の静的性質 (親和性・照合順序・サブクエリ有無・参照列) ----

/** SQLite Section 4.2 に基づく式の親和性。単項 `+x` は親和性を剥がす (null を返す)。 */
export function exprAffinity(expr: BoundExpr): Affinity | null {
  switch (expr.kind) {
    case "col":
      return expr.affinity;
    case "cast":
      return expr.targetAffinity;
    case "collate":
      return exprAffinity(expr.expr);
    case "unary":
      // 単項 `+` は意図的に列親和性を剥ぐ (SQLite の `+col = '5'` イディオム)。
      return null;
    case "scalar_subquery":
      return expr.outputAffinity;
    default:
      return null;
  }
}

/** 式の照合順序と明示 COLLATE かどうかを返す。 */
export function exprCollationInfo(
  expr: BoundExpr,
): { collation: Collation; explicit: boolean } | null {
  switch (expr.kind) {
    case "collate":
      return { collation: expr.collation, explicit: true };
    case "col":
      return { collation: expr.collation, explicit: false };
    case "unary":
      if (expr.op === "+") return exprCollationInfo(expr.expr);
      return null;
    case "scalar_subquery":
      return { collation: expr.outputCollation, explicit: false };
    default:
      return null;
  }
}

/** 式が持つ照合順序 (未指定なら BINARY)。 */
export function exprCollation(expr: BoundExpr): Collation {
  return exprCollationInfo(expr)?.collation ?? "BINARY";
}

/** 2 項比較 `left op right` で使われる照合順序 (SQLite Section 7.2)。 */
export function resolveComparisonCollation(left: BoundExpr, right: BoundExpr): Collation {
  const l = exprCollationInfo(left);
  const r = exprCollationInfo(right);
  if (l?.explicit) return l.collation;
  if (r?.explicit) return r.collation;
  if (l) return l.collation;
  if (r) return r.collation;
  return "BINARY";
}

/** 式にサブクエリが含まれるか (Coprocessor 押し下げ可否・同期評価可否の判定用)。 */
export function exprContainsSubquery(expr: BoundExpr): boolean {
  switch (expr.kind) {
    case "scalar_subquery":
    case "exists_subquery":
    case "in_subquery":
      return true;
    case "literal":
    case "param":
    case "col":
      return false;
    case "unary":
    case "collate":
    case "is_null":
    case "cast":
      return exprContainsSubquery(expr.expr);
    case "binary":
      return exprContainsSubquery(expr.left) || exprContainsSubquery(expr.right);
    case "like":
      return (
        exprContainsSubquery(expr.expr) ||
        exprContainsSubquery(expr.pattern) ||
        (expr.escape !== undefined && exprContainsSubquery(expr.escape))
      );
    case "between":
      return (
        exprContainsSubquery(expr.expr) ||
        exprContainsSubquery(expr.low) ||
        exprContainsSubquery(expr.high)
      );
    case "in_list":
      return exprContainsSubquery(expr.expr) || expr.list.some(exprContainsSubquery);
    case "case":
      return (
        (expr.base !== undefined && exprContainsSubquery(expr.base)) ||
        expr.whens.some((w) => exprContainsSubquery(w.cond) || exprContainsSubquery(w.result)) ||
        (expr.elseExpr !== undefined && exprContainsSubquery(expr.elseExpr))
      );
    case "func":
      return expr.args.some(exprContainsSubquery);
  }
}

/** 式が外部スコープ参照 (outerDepth >= 1) を含むか判定する。 */
export function exprHasOuterRef(expr: BoundExpr): boolean {
  switch (expr.kind) {
    case "col":
      return (expr.outerDepth ?? 0) > 0;
    case "literal":
    case "param":
      return false;
    case "unary":
    case "collate":
    case "is_null":
    case "cast":
      return exprHasOuterRef(expr.expr);
    case "binary":
      return exprHasOuterRef(expr.left) || exprHasOuterRef(expr.right);
    case "like":
      return (
        exprHasOuterRef(expr.expr) ||
        exprHasOuterRef(expr.pattern) ||
        (expr.escape !== undefined && exprHasOuterRef(expr.escape))
      );
    case "between":
      return (
        exprHasOuterRef(expr.expr) ||
        exprHasOuterRef(expr.low) ||
        exprHasOuterRef(expr.high)
      );
    case "in_list":
      return exprHasOuterRef(expr.expr) || expr.list.some(exprHasOuterRef);
    case "case":
      return (
        (expr.base !== undefined && exprHasOuterRef(expr.base)) ||
        expr.whens.some((w) => exprHasOuterRef(w.cond) || exprHasOuterRef(w.result)) ||
        (expr.elseExpr !== undefined && exprHasOuterRef(expr.elseExpr))
      );
    case "func":
      return expr.args.some(exprHasOuterRef);
    case "scalar_subquery":
    case "exists_subquery":
      return expr.correlated;
    case "in_subquery":
      return exprHasOuterRef(expr.expr) || expr.correlated;
  }
}

/** 式が現在スコープ (outerDepth === 0) で参照する列インデックスを収集する。 */
export function collectColRefs(expr: BoundExpr, out: Set<number>): void {
  switch (expr.kind) {
    case "col":
      if ((expr.outerDepth ?? 0) === 0) out.add(expr.index);
      return;
    case "literal":
    case "param":
      return;
    case "unary":
    case "collate":
    case "is_null":
    case "cast":
      collectColRefs(expr.expr, out);
      return;
    case "binary":
      collectColRefs(expr.left, out);
      collectColRefs(expr.right, out);
      return;
    case "like":
      collectColRefs(expr.expr, out);
      collectColRefs(expr.pattern, out);
      if (expr.escape) collectColRefs(expr.escape, out);
      return;
    case "between":
      collectColRefs(expr.expr, out);
      collectColRefs(expr.low, out);
      collectColRefs(expr.high, out);
      return;
    case "in_list":
      collectColRefs(expr.expr, out);
      for (const item of expr.list) collectColRefs(item, out);
      return;
    case "case":
      if (expr.base) collectColRefs(expr.base, out);
      for (const w of expr.whens) {
        collectColRefs(w.cond, out);
        collectColRefs(w.result, out);
      }
      if (expr.elseExpr) collectColRefs(expr.elseExpr, out);
      return;
    case "func":
      for (const a of expr.args) collectColRefs(a, out);
      return;
    case "in_subquery":
      collectColRefs(expr.expr, out);
      return;
    case "scalar_subquery":
    case "exists_subquery":
      return;
  }
}

/** 現在スコープの列参照を写像関数で書き換える (列プルーニング・射影下押し用)。 */
export function remapExprCols(expr: BoundExpr, remap: (colIndex: number) => number): BoundExpr {
  switch (expr.kind) {
    case "col":
      if ((expr.outerDepth ?? 0) > 0) return expr;
      return { ...expr, index: remap(expr.index) };
    case "literal":
    case "param":
      return expr;
    case "unary":
      return { ...expr, expr: remapExprCols(expr.expr, remap) };
    case "binary":
      return {
        ...expr,
        left: remapExprCols(expr.left, remap),
        right: remapExprCols(expr.right, remap),
      };
    case "like":
      return {
        ...expr,
        expr: remapExprCols(expr.expr, remap),
        pattern: remapExprCols(expr.pattern, remap),
        escape: expr.escape ? remapExprCols(expr.escape, remap) : undefined,
      };
    case "collate":
      return { ...expr, expr: remapExprCols(expr.expr, remap) };
    case "is_null":
      return { ...expr, expr: remapExprCols(expr.expr, remap) };
    case "between":
      return {
        ...expr,
        expr: remapExprCols(expr.expr, remap),
        low: remapExprCols(expr.low, remap),
        high: remapExprCols(expr.high, remap),
      };
    case "in_list":
      return {
        ...expr,
        expr: remapExprCols(expr.expr, remap),
        list: expr.list.map((e) => remapExprCols(e, remap)),
      };
    case "case":
      return {
        ...expr,
        base: expr.base ? remapExprCols(expr.base, remap) : undefined,
        whens: expr.whens.map((w) => ({
          cond: remapExprCols(w.cond, remap),
          result: remapExprCols(w.result, remap),
        })),
        elseExpr: expr.elseExpr ? remapExprCols(expr.elseExpr, remap) : undefined,
      };
    case "cast":
      return { ...expr, expr: remapExprCols(expr.expr, remap) };
    case "func":
      return { ...expr, args: expr.args.map((a) => remapExprCols(a, remap)) };
    case "in_subquery":
      return { ...expr, expr: remapExprCols(expr.expr, remap) };
    case "scalar_subquery":
    case "exists_subquery":
      return expr;
  }
}

// ---- 3. 厳密 SQLite 型変換 (CAST / 算術 numerify / 真理値) ----

function isAsciiSpace(code: number): boolean {
  return code === 0x20 || (code >= 0x09 && code <= 0x0d);
}

function isAsciiDigit(code: number): boolean {
  return code >= 48 && code <= 57;
}

function asciiUpper(s: string): string {
  let out: string | null = null;
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    if (c >= 97 && c <= 122) {
      if (out === null) out = s.slice(0, i);
      out += String.fromCharCode(c - 32);
    } else if (out !== null) {
      out += s[i]!;
    }
  }
  return out ?? s;
}

/** 文字列先頭から SQLite の `sqlite3Atoi64` 相当で最長整数接頭辞を解析し int64 飽和変換する。 */
function parseLeadingInt64(s: string): bigint {
  let i = 0;
  const n = s.length;
  while (i < n && isAsciiSpace(s.charCodeAt(i))) i++;
  let neg = false;
  if (i < n) {
    const ch = s.charCodeAt(i);
    if (ch === 45) {
      neg = true;
      i++;
    } else if (ch === 43) {
      i++;
    }
  }
  const digitStart = i;
  while (i < n && isAsciiDigit(s.charCodeAt(i))) i++;
  if (i === digitStart) return 0n;

  // 先頭ゼロを飛ばす
  let p = digitStart;
  while (p < i && s.charCodeAt(p) === 48) p++;
  if (p === i) return 0n;
  if (i - p > 19) return neg ? INT64_MIN : INT64_MAX;
  const mag = BigInt(s.slice(p, i));
  if (neg) {
    const v = -mag;
    return v < INT64_MIN ? INT64_MIN : v;
  }
  return mag > INT64_MAX ? INT64_MAX : mag;
}

/**
 * 文字列先頭から SQLite の `sqlite3AtoF` 相当で最長浮動小数接頭辞を読み取る。
 * 返り値: `{ value: number; hasDotOrExp: boolean; validPrefix: boolean }`
 */
function parseLeadingReal(s: string): { value: number; hasDotOrExp: boolean; validPrefix: boolean } {
  let i = 0;
  const n = s.length;
  while (i < n && isAsciiSpace(s.charCodeAt(i))) i++;
  const start = i;
  if (i < n && (s.charCodeAt(i) === 43 || s.charCodeAt(i) === 45)) i++;

  let digits = 0;
  while (i < n && isAsciiDigit(s.charCodeAt(i))) {
    i++;
    digits++;
  }
  let hasDotOrExp = false;
  if (i < n && s.charCodeAt(i) === 46) {
    const dotPos = i;
    i++;
    let fracDigits = 0;
    while (i < n && isAsciiDigit(s.charCodeAt(i))) {
      i++;
      fracDigits++;
    }
    if (digits === 0 && fracDigits === 0) {
      return { value: 0.0, hasDotOrExp: false, validPrefix: false };
    }
    hasDotOrExp = true;
    void dotPos;
  } else if (digits === 0) {
    return { value: 0.0, hasDotOrExp: false, validPrefix: false };
  }

  // 指数部 ([eE][+-]?[0-9]+) は数字が 1 桁以上続く場合のみ消費する。
  if (i < n && (s.charCodeAt(i) === 101 || s.charCodeAt(i) === 69)) {
    let j = i + 1;
    if (j < n && (s.charCodeAt(j) === 43 || s.charCodeAt(j) === 45)) j++;
    let expDigits = 0;
    while (j < n && isAsciiDigit(s.charCodeAt(j))) {
      j++;
      expDigits++;
    }
    if (expDigits > 0) {
      i = j;
      hasDotOrExp = true;
    }
  }

  const slice = s.slice(start, i);
  const num = Number(slice);
  return {
    value: Number.isNaN(num) ? 0.0 : num,
    hasDotOrExp,
    validPrefix: true,
  };
}

/** 値を SQLite の TEXT へ明示変換する (NULL は呼び出し側で処理)。 */
export function castToTextValue(v: Exclude<SqlValue, null>): string {
  switch (v.tag) {
    case "text":
      return v.value;
    case "int":
      return v.value.toString();
    case "real":
      return formatSqliteReal(v.value);
    case "blob":
      return utf8Decoder.decode(v.value);
  }
}

/** 値を SQLite の BLOB へ明示変換する (NULL は呼び出し側で処理)。 */
export function castToBlobValue(v: Exclude<SqlValue, null>): Uint8Array {
  switch (v.tag) {
    case "blob":
      return v.value;
    case "text":
      return utf8Encoder.encode(v.value);
    case "int":
      return utf8Encoder.encode(v.value.toString());
    case "real":
      return utf8Encoder.encode(formatSqliteReal(v.value));
  }
}

/** 値を SQLite の INTEGER (int64 飽和) へ明示変換する。 */
export function castToInt64(v: Exclude<SqlValue, null>): bigint {
  switch (v.tag) {
    case "int":
      return v.value;
    case "real": {
      const r = v.value;
      if (r >= TWO_POW_63_FLOAT) return INT64_MAX;
      if (r <= NEG_TWO_POW_63_FLOAT) return INT64_MIN;
      return BigInt(Math.trunc(r));
    }
    case "text":
      return parseLeadingInt64(v.value);
    case "blob":
      return parseLeadingInt64(utf8Decoder.decode(v.value));
  }
}

/** 値を SQLite の REAL へ明示変換する。 */
export function castToRealValue(v: Exclude<SqlValue, null>): number {
  switch (v.tag) {
    case "real":
      return v.value;
    case "int":
      return Number(v.value);
    case "text":
      return parseLeadingReal(v.value).value;
    case "blob":
      return parseLeadingReal(utf8Decoder.decode(v.value)).value;
  }
}

/**
 * 算術演算 (`+`, `-`, `*`, `/`, 単項 `-`) 向けの SQLite `sqlite3VdbeMemNumerify` 変換。
 * TEXT/BLOB は先頭数値接頭辞を解析し、小数点/指数があれば REAL、純整数で int64 に収まれば INT、
 * 溢れれば REAL、数値接頭辞がなければ INT(0n) に変換する。
 */
function numerifyForArithmetic(v: Exclude<SqlValue, null>): SqlInt | SqlReal {
  if (v.tag === "int" || v.tag === "real") return v;
  const s = v.tag === "text" ? v.value : utf8Decoder.decode(v.value);
  const parsed = parseLeadingReal(s);
  if (!parsed.validPrefix) return { tag: "int", value: 0n };
  if (parsed.hasDotOrExp) {
    return { tag: "real", value: parsed.value };
  }
  // 整数接頭辞: int64 範囲内なら INT、溢れるなら REAL に昇格する。
  let i = 0;
  while (i < s.length && isAsciiSpace(s.charCodeAt(i))) i++;
  let neg = false;
  if (i < s.length && (s.charCodeAt(i) === 45 || s.charCodeAt(i) === 43)) {
    neg = s.charCodeAt(i) === 45;
    i++;
  }
  const dStart = i;
  while (i < s.length && isAsciiDigit(s.charCodeAt(i))) i++;
  let p = dStart;
  while (p < i && s.charCodeAt(p) === 48) p++;
  if (p === i) return { tag: "int", value: 0n };
  if (i - p <= 19) {
    const bi = neg ? -BigInt(s.slice(p, i)) : BigInt(s.slice(p, i));
    if (bi >= INT64_MIN && bi <= INT64_MAX) {
      return { tag: "int", value: bi };
    }
  }
  return { tag: "real", value: parsed.value };
}

/**
 * SQLite の明示 `CAST(expr AS type)`。`applyAffinity` とは規則が異なる:
 * - `CAST('123abc' AS INTEGER)` -> `123n`, `CAST('abc' AS INTEGER)` -> `0n`
 * - `CAST('12.5abc' AS REAL)` -> `12.5`, `CAST('abc' AS REAL)` -> `0.0`
 * - `CAST(5.0 AS NUMERIC)` -> `5.0` (REAL のまま)
 * - `CAST('12.0abc' AS NUMERIC)` -> `12n` (TEXT/BLOB は numerify 後に無損失整数化)
 */
export function castSqlValue(v: SqlValue, targetAffinity: Affinity): SqlValue {
  if (v === null) return null;
  if (v.tag === "real" && Number.isNaN(v.value)) return null;

  switch (targetAffinity) {
    case "BLOB":
      return sqlBlob(castToBlobValue(v));
    case "TEXT":
      return sqlText(castToTextValue(v));
    case "INTEGER":
      return sqlInt(castToInt64(v));
    case "REAL":
      return sqlReal(castToRealValue(v));
    case "NUMERIC": {
      if (v.tag === "int" || v.tag === "real") return v;
      const num = numerifyForArithmetic(v);
      if (num.tag === "int") return num;
      const r = num.value;
      if (Number.isFinite(r) && r > NEG_TWO_POW_63_FLOAT && r < TWO_POW_63_FLOAT && Math.trunc(r) === r) {
        return { tag: "int", value: BigInt(r) };
      }
      return num;
    }
  }
}

/** SQLite の真理値変換 (WHERE / AND / OR / NOT / CASE WHEN)。NULL は null (不明) を返す。 */
export function toSqliteBool(v: SqlValue): boolean | null {
  if (v === null) return null;
  switch (v.tag) {
    case "int":
      return v.value !== 0n;
    case "real":
      return Number.isNaN(v.value) ? null : v.value !== 0;
    case "text":
      return parseLeadingReal(v.value).value !== 0;
    case "blob":
      return parseLeadingReal(utf8Decoder.decode(v.value)).value !== 0;
  }
}

/** SQLite Section 4.2 の 2 項比較親和性を適用した上で全順序比較する。 */
export function compareWithAffinity(
  lv: SqlValue,
  rv: SqlValue,
  affL: Affinity | null,
  affR: Affinity | null,
  collation: Collation,
): -1 | 0 | 1 {
  const isNumL = affL === "INTEGER" || affL === "REAL" || affL === "NUMERIC";
  const isNumR = affR === "INTEGER" || affR === "REAL" || affR === "NUMERIC";
  const isNoneL = affL === null || affL === "BLOB";
  const isNoneR = affR === null || affR === "BLOB";

  let a = lv;
  let b = rv;
  if (isNumL && (affR === "TEXT" || isNoneR)) {
    b = applyAffinity(b, "NUMERIC");
  } else if (isNumR && (affL === "TEXT" || isNoneL)) {
    a = applyAffinity(a, "NUMERIC");
  } else if (affL === "TEXT" && isNoneR) {
    b = applyAffinity(b, "TEXT");
  } else if (affR === "TEXT" && isNoneL) {
    a = applyAffinity(a, "TEXT");
  }
  return compareValues(a, b, collation);
}

/** IN (list) の右辺要素に対して左辺の親和性のみを適用する (SQLite 仕様)。 */
function applyInListAffinity(rhs: SqlValue, lhsAff: Affinity | null): SqlValue {
  if (lhsAff === null || lhsAff === "BLOB") return rhs;
  if (lhsAff === "INTEGER" || lhsAff === "REAL" || lhsAff === "NUMERIC") {
    return applyAffinity(rhs, "NUMERIC");
  }
  return applyAffinity(rhs, lhsAff);
}

// ---- 4. 算術・ビット・パターン照合演算子 ----

function evalArithmetic(
  op: "+" | "-" | "*" | "/" | "%",
  lv: SqlValue,
  rv: SqlValue,
): SqlValue {
  if (lv === null || rv === null) return null;
  const a = numerifyForArithmetic(lv);
  const b = numerifyForArithmetic(rv);

  if (op === "%") {
    const ia = castToInt64(a);
    const ib = castToInt64(b);
    if (ib === 0n) return null;
    const rem = ia === INT64_MIN && ib === -1n ? 0n : ia % ib;
    // 片方でも REAL なら SQLite は REAL で剰余を返す。
    if (a.tag === "real" || b.tag === "real") {
      return sqlReal(Number(rem));
    }
    return sqlInt(rem);
  }

  if (a.tag === "int" && b.tag === "int") {
    switch (op) {
      case "+": {
        const res = a.value + b.value;
        if (res >= INT64_MIN && res <= INT64_MAX) return sqlInt(res);
        return sqlReal(Number(a.value) + Number(b.value));
      }
      case "-": {
        const res = a.value - b.value;
        if (res >= INT64_MIN && res <= INT64_MAX) return sqlInt(res);
        return sqlReal(Number(a.value) - Number(b.value));
      }
      case "*": {
        const res = a.value * b.value;
        if (res >= INT64_MIN && res <= INT64_MAX) return sqlInt(res);
        return sqlReal(Number(a.value) * Number(b.value));
      }
      case "/": {
        if (b.value === 0n) return null;
        if (a.value === INT64_MIN && b.value === -1n) {
          return sqlReal(TWO_POW_63_FLOAT);
        }
        return sqlInt(a.value / b.value);
      }
    }
  }

  const fa = a.tag === "real" ? a.value : Number(a.value);
  const fb = b.tag === "real" ? b.value : Number(b.value);
  switch (op) {
    case "+":
      return sqlReal(fa + fb);
    case "-":
      return sqlReal(fa - fb);
    case "*":
      return sqlReal(fa * fb);
    case "/":
      if (fb === 0) return null;
      return sqlReal(fa / fb);
  }
}

function evalBitwise(op: "&" | "|" | "<<" | ">>", lv: SqlValue, rv: SqlValue): SqlValue {
  if (lv === null || rv === null) return null;
  const a = castToInt64(lv);
  const b = castToInt64(rv);
  switch (op) {
    case "&":
      return sqlInt(BigInt.asIntN(64, a & b));
    case "|":
      return sqlInt(BigInt.asIntN(64, a | b));
    case "<<": {
      if (b >= 64n) return sqlInt(0n);
      if (b <= -64n) return sqlInt(a < 0n ? -1n : 0n);
      if (b < 0n) return sqlInt(BigInt.asIntN(64, a >> -b));
      return sqlInt(BigInt.asIntN(64, a << b));
    }
    case ">>": {
      if (b >= 64n) return sqlInt(a < 0n ? -1n : 0n);
      if (b <= -64n) return sqlInt(0n);
      if (b < 0n) return sqlInt(BigInt.asIntN(64, a << -b));
      return sqlInt(BigInt.asIntN(64, a >> b));
    }
  }
}

/** SQLite LIKE パターン照合 (ASCII 大文字小文字無視、'%' 任意長、'_' 1 コードポイント)。 */
export function matchSqliteLike(text: string, pattern: string, escapeChar?: string): boolean {
  const tChars = Array.from(asciiFold(text));
  const pRaw = Array.from(asciiFold(pattern));
  const esc = escapeChar !== undefined ? asciiFold(escapeChar) : undefined;

  // パターンをトークン列に分解する: { kind: "any" | "one" | "lit", ch?: string }
  const tokens: ({ kind: "any" } | { kind: "one" } | { kind: "lit"; ch: string })[] = [];
  for (let i = 0; i < pRaw.length; i++) {
    const ch = pRaw[i]!;
    if (esc !== undefined && ch === esc) {
      if (i + 1 < pRaw.length) {
        tokens.push({ kind: "lit", ch: pRaw[++i]! });
      } else {
        tokens.push({ kind: "lit", ch });
      }
    } else if (ch === "%") {
      if (tokens.length === 0 || tokens[tokens.length - 1]!.kind !== "any") {
        tokens.push({ kind: "any" });
      }
    } else if (ch === "_") {
      tokens.push({ kind: "one" });
    } else {
      tokens.push({ kind: "lit", ch });
    }
  }

  // 反復バックトラック (スタックオーバーフロー・指数爆発を防ぐ 2 ポインタ法)
  let ti = 0;
  let pi = 0;
  let starPi = -1;
  let starTi = 0;

  while (ti < tChars.length) {
    const tok = pi < tokens.length ? tokens[pi]! : undefined;
    if (tok && tok.kind === "one") {
      ti++;
      pi++;
    } else if (tok && tok.kind === "lit" && tok.ch === tChars[ti]) {
      ti++;
      pi++;
    } else if (tok && tok.kind === "any") {
      starPi = pi++;
      starTi = ti;
    } else if (starPi !== -1) {
      pi = starPi + 1;
      ti = ++starTi;
    } else {
      return false;
    }
  }
  while (pi < tokens.length && tokens[pi]!.kind === "any") pi++;
  return pi === tokens.length;
}

/** SQLite GLOB パターン照合 (大文字小文字区別、'*'、'?'、'[...]'/'[^...]')。 */
export function matchSqliteGlob(text: string, pattern: string): boolean {
  const t = Array.from(text);
  const p = Array.from(pattern);

  // パターンをトークン化
  type GlobTok =
    | { kind: "star" }
    | { kind: "qmark" }
    | { kind: "lit"; ch: string }
    | { kind: "class"; negated: boolean; singles: Set<string>; ranges: [number, number][] };

  const tokens: GlobTok[] = [];
  for (let i = 0; i < p.length; i++) {
    const ch = p[i]!;
    if (ch === "*") {
      if (tokens.length === 0 || tokens[tokens.length - 1]!.kind !== "star") {
        tokens.push({ kind: "star" });
      }
    } else if (ch === "?") {
      tokens.push({ kind: "qmark" });
    } else if (ch === "[") {
      let j = i + 1;
      let negated = false;
      if (j < p.length && p[j] === "^") {
        negated = true;
        j++;
      }
      const singles = new Set<string>();
      const ranges: [number, number][] = [];
      let closed = false;
      let first = true;
      while (j < p.length) {
        const c = p[j]!;
        if (c === "]" && !first) {
          closed = true;
          break;
        }
        first = false;
        if (j + 2 < p.length && p[j + 1] === "-" && p[j + 2] !== "]") {
          ranges.push([c.codePointAt(0)!, p[j + 2]!.codePointAt(0)!]);
          j += 3;
        } else {
          singles.add(c);
          j++;
        }
      }
      if (closed) {
        tokens.push({ kind: "class", negated, singles, ranges });
        i = j;
      } else {
        // 閉じ括弧がない場合は SQLite と同じく一致不能にする
        return false;
      }
    } else {
      tokens.push({ kind: "lit", ch });
    }
  }

  const matchClass = (tok: Extract<GlobTok, { kind: "class" }>, ch: string): boolean => {
    let hit = tok.singles.has(ch);
    if (!hit && tok.ranges.length > 0) {
      const cp = ch.codePointAt(0)!;
      for (const [lo, hi] of tok.ranges) {
        if (cp >= lo && cp <= hi) {
          hit = true;
          break;
        }
      }
    }
    return tok.negated ? !hit : hit;
  };

  let ti = 0;
  let pi = 0;
  let starPi = -1;
  let starTi = 0;

  while (ti < t.length) {
    const tok = pi < tokens.length ? tokens[pi]! : undefined;
    if (tok && tok.kind === "qmark") {
      ti++;
      pi++;
    } else if (tok && tok.kind === "lit" && tok.ch === t[ti]) {
      ti++;
      pi++;
    } else if (tok && tok.kind === "class" && matchClass(tok, t[ti]!)) {
      ti++;
      pi++;
    } else if (tok && tok.kind === "star") {
      starPi = pi++;
      starTi = ti;
    } else if (starPi !== -1) {
      pi = starPi + 1;
      ti = ++starTi;
    } else {
      return false;
    }
  }
  while (pi < tokens.length && tokens[pi]!.kind === "star") pi++;
  return pi === tokens.length;
}

// ---- 5. JSON パス抽出 (`json_extract` / `->` / `->>`) ----

type JsonPathStep = { kind: "key"; key: string } | { kind: "index"; index: number };

function parseJsonPath(pathStr: string, allowShorthand: boolean): JsonPathStep[] | null {
  if (pathStr === "$") return [];
  if (!pathStr.startsWith("$")) {
    if (!allowShorthand) return null;
    if (/^-?\d+$/.test(pathStr)) return [{ kind: "index", index: Number(pathStr) }];
    return [{ kind: "key", key: pathStr }];
  }
  const steps: JsonPathStep[] = [];
  let i = 1;
  while (i < pathStr.length) {
    const ch = pathStr[i]!;
    if (ch === ".") {
      i++;
      if (i < pathStr.length && pathStr[i] === '"') {
        i++;
        let key = "";
        while (i < pathStr.length && pathStr[i] !== '"') {
          if (pathStr[i] === "\\" && i + 1 < pathStr.length) {
            i++;
          }
          key += pathStr[i++];
        }
        if (i >= pathStr.length) return null;
        i++;
        steps.push({ kind: "key", key });
      } else {
        const start = i;
        while (i < pathStr.length && pathStr[i] !== "." && pathStr[i] !== "[") i++;
        if (i === start) return null;
        steps.push({ kind: "key", key: pathStr.slice(start, i) });
      }
    } else if (ch === "[") {
      i++;
      const close = pathStr.indexOf("]", i);
      if (close < 0) return null;
      const inside = pathStr.slice(i, close).trim();
      if (inside === "#") {
        steps.push({ kind: "index", index: -1 });
      } else if (/^#-\d+$/.test(inside)) {
        steps.push({ kind: "index", index: Number(inside.slice(1)) });
      } else if (/^\d+$/.test(inside)) {
        steps.push({ kind: "index", index: Number(inside) });
      } else {
        return null;
      }
      i = close + 1;
    } else {
      return null;
    }
  }
  return steps;
}

function traverseJson(root: unknown, steps: readonly JsonPathStep[]): { found: boolean; value: unknown } {
  let cur: unknown = root;
  for (const step of steps) {
    if (cur === null || cur === undefined) return { found: false, value: undefined };
    if (step.kind === "key") {
      if (typeof cur !== "object" || Array.isArray(cur)) return { found: false, value: undefined };
      const obj = cur as Record<string, unknown>;
      if (!Object.prototype.hasOwnProperty.call(obj, step.key)) return { found: false, value: undefined };
      cur = obj[step.key];
    } else {
      if (!Array.isArray(cur)) return { found: false, value: undefined };
      const idx = step.index < 0 ? cur.length + step.index : step.index;
      if (idx < 0 || idx >= cur.length) return { found: false, value: undefined };
      cur = cur[idx];
    }
  }
  return { found: true, value: cur };
}

function jsonValueToSql(v: unknown): SqlValue {
  if (v === null || v === undefined) return null;
  if (typeof v === "boolean") return sqlInt(v ? 1n : 0n);
  if (typeof v === "number") {
    if (Number.isInteger(v) && v >= -9007199254740991 && v <= 9007199254740991) {
      return sqlInt(BigInt(v));
    }
    return sqlReal(v);
  }
  if (typeof v === "string") return sqlText(v);
  return sqlText(JSON.stringify(v));
}

function evalJsonArrow(op: "->" | "->>", lv: SqlValue, rv: SqlValue): SqlValue {
  if (lv === null || rv === null) return null;
  const jsonText = castToTextValue(lv);
  let parsed: unknown;
  try {
    parsed = JSON.parse(jsonText);
  } catch {
    throw new SqlError("malformed JSON");
  }
  const pathStr = rv.tag === "int" ? `$[${rv.value.toString()}]` : castToTextValue(rv);
  const steps = parseJsonPath(pathStr, true);
  if (steps === null) throw new SqlError(`JSON path error near '${pathStr}'`);
  const res = traverseJson(parsed, steps);
  if (!res.found) return null;
  if (op === "->") {
    return sqlText(JSON.stringify(res.value));
  }
  return jsonValueToSql(res.value);
}

// ---- 6. UTC カレンダー変換 (Date 禁止のため Howard Hinnant アルゴリズムで純粋計算) ----

function formatUtcFromMs(ms: number): { date: string; time: string; timestamp: string } {
  const totalSec = Math.floor(ms / 1000);
  const secOfDay = ((totalSec % 86400) + 86400) % 86400;
  let z = Math.floor(totalSec / 86400) + 719468;
  const era = Math.floor((z >= 0 ? z : z - 146096) / 146097);
  const doe = z - era * 146097;
  const yoe = Math.floor((doe - Math.floor(doe / 1460) + Math.floor(doe / 36524) - Math.floor(doe / 146096)) / 365);
  let y = yoe + era * 400;
  const doy = doe - (365 * yoe + Math.floor(yoe / 4) - Math.floor(yoe / 100));
  const mp = Math.floor((5 * doy + 2) / 153);
  const d = doy - Math.floor((153 * mp + 2) / 5) + 1;
  const m = mp + (mp < 10 ? 3 : -9);
  if (m <= 2) y += 1;
  const hh = Math.floor(secOfDay / 3600);
  const mm = Math.floor((secOfDay % 3600) / 60);
  const ss = secOfDay % 60;
  const pad2 = (n: number) => String(n).padStart(2, "0");
  const pad4 = (n: number) => String(n).padStart(4, "0");
  const date = `${pad4(y)}-${pad2(m)}-${pad2(d)}`;
  const time = `${pad2(hh)}:${pad2(mm)}:${pad2(ss)}`;
  return { date, time, timestamp: `${date} ${time}` };
}

// ---- 7. スカラー組み込み関数 (約 55 関数) ----

function formatPrintf(fmt: string, args: readonly SqlValue[]): string {
  let out = "";
  let argIdx = 0;
  let i = 0;
  const nextArg = (): SqlValue => (argIdx < args.length ? args[argIdx++]! : null);

  while (i < fmt.length) {
    if (fmt[i] !== "%") {
      out += fmt[i++];
      continue;
    }
    i++;
    if (i >= fmt.length) break;
    if (fmt[i] === "%") {
      out += "%";
      i++;
      continue;
    }
    // フラグ: - + space # 0
    let leftAlign = false;
    let plusSign = false;
    let spaceSign = false;
    let zeroPad = false;
    let altForm = false;
    while (i < fmt.length) {
      const f = fmt[i]!;
      if (f === "-") leftAlign = true;
      else if (f === "+") plusSign = true;
      else if (f === " ") spaceSign = true;
      else if (f === "0") zeroPad = true;
      else if (f === "#") altForm = true;
      else break;
      i++;
    }
    // 幅
    let width = 0;
    if (fmt[i] === "*") {
      const wv = nextArg();
      width = wv === null ? 0 : Number(castToInt64(wv));
      if (width < 0) {
        leftAlign = true;
        width = -width;
      }
      i++;
    } else {
      while (i < fmt.length && isAsciiDigit(fmt.charCodeAt(i))) {
        width = width * 10 + (fmt.charCodeAt(i++) - 48);
      }
    }
    // 精度
    let precision = -1;
    if (fmt[i] === ".") {
      i++;
      if (fmt[i] === "*") {
        const pv = nextArg();
        precision = pv === null ? 0 : Number(castToInt64(pv));
        i++;
      } else {
        precision = 0;
        while (i < fmt.length && isAsciiDigit(fmt.charCodeAt(i))) {
          precision = precision * 10 + (fmt.charCodeAt(i++) - 48);
        }
      }
    }
    // 長さ修飾子 (l, ll, h) を読み飛ばす
    while (i < fmt.length && (fmt[i] === "l" || fmt[i] === "h")) i++;
    const spec = fmt[i++];
    if (!spec) break;

    const val = nextArg();
    let formatted = "";

    switch (spec) {
      case "d":
      case "i":
      case "u": {
        const iv = val === null ? 0n : castToInt64(val);
        let digits: string;
        let sign = "";
        if (spec === "u") {
          digits = BigInt.asUintN(64, iv).toString();
        } else if (iv < 0n) {
          sign = "-";
          digits = (-iv).toString();
        } else {
          if (plusSign) sign = "+";
          else if (spaceSign) sign = " ";
          digits = iv.toString();
        }
        if (precision >= 0) {
          digits = digits.padStart(precision, "0");
          zeroPad = false;
        }
        if (zeroPad && !leftAlign && width > sign.length + digits.length) {
          formatted = sign + digits.padStart(width - sign.length, "0");
        } else {
          formatted = sign + digits;
        }
        break;
      }
      case "x":
      case "X":
      case "o": {
        const iv = val === null ? 0n : BigInt.asUintN(64, castToInt64(val));
        const base = spec === "o" ? 8 : 16;
        let digits = iv.toString(base);
        if (spec === "X") digits = digits.toUpperCase();
        const prefix =
          altForm && iv !== 0n ? (spec === "o" ? "0" : spec === "X" ? "0X" : "0x") : "";
        if (precision >= 0) {
          digits = digits.padStart(precision, "0");
          zeroPad = false;
        }
        if (zeroPad && !leftAlign && width > prefix.length + digits.length) {
          formatted = prefix + digits.padStart(width - prefix.length, "0");
        } else {
          formatted = prefix + digits;
        }
        break;
      }
      case "f":
      case "e":
      case "E":
      case "g":
      case "G": {
        const rv = val === null ? 0.0 : castToRealValue(val);
        const prec = precision >= 0 ? precision : 6;
        let body: string;
        if (!Number.isFinite(rv)) {
          body = rv === Infinity ? "Inf" : rv === -Infinity ? "-Inf" : "NaN";
        } else if (spec === "f") {
          body = rv.toFixed(Math.min(prec, 100));
        } else if (spec === "e" || spec === "E") {
          body = rv.toExponential(Math.min(prec, 100));
          if (spec === "E") body = body.toUpperCase();
        } else {
          const p = Math.max(1, Math.min(prec, 100));
          body = rv.toPrecision(p);
          if (spec === "G") body = body.toUpperCase();
        }
        if (rv >= 0 && !body.startsWith("-")) {
          if (plusSign) body = "+" + body;
          else if (spaceSign) body = " " + body;
        }
        formatted = body;
        break;
      }
      case "s":
      case "z": {
        let s = val === null ? "" : castToTextValue(val);
        if (precision >= 0) s = Array.from(s).slice(0, precision).join("");
        formatted = s;
        break;
      }
      case "q":
      case "Q": {
        if (val === null) {
          formatted = spec === "Q" ? "NULL" : "(NULL)";
        } else {
          const s = castToTextValue(val).replaceAll("'", "''");
          formatted = spec === "Q" ? `'${s}'` : s;
        }
        break;
      }
      case "w": {
        const s = val === null ? "" : castToTextValue(val).replaceAll('"', '""');
        formatted = s;
        break;
      }
      case "c": {
        const s = val === null ? "" : castToTextValue(val);
        formatted = Array.from(s)[0] ?? "";
        break;
      }
      default:
        formatted = `%${spec}`;
        break;
    }

    if (width > formatted.length) {
      const padChar = zeroPad && !leftAlign && (spec === "f" || spec === "d" || spec === "i") ? "0" : " ";
      const pad = padChar.repeat(width - formatted.length);
      formatted = leftAlign ? formatted + pad : pad + formatted;
    }
    out += formatted;
  }
  return out;
}

function bytesToUpperHex(bytes: Uint8Array): string {
  let out = "";
  for (let i = 0; i < bytes.length; i++) {
    out += bytes[i]!.toString(16).toUpperCase().padStart(2, "0");
  }
  return out;
}

/**
 * SQLite 組み込みスカラー関数を評価する。
 * 関数名は呼び出し前に ASCII 小文字化 (`asciiFold`) されていること。
 */
export function evalScalarFunc(
  name: string,
  args: readonly SqlValue[],
  ctx: EvalContext = EMPTY_EVAL_CTX,
): SqlValue {
  switch (name) {
    case "abs": {
      if (args.length !== 1) throw new SqlError("wrong number of arguments to function abs()");
      const v = args[0]!;
      if (v === null) return null;
      if (v.tag === "int") {
        if (v.value === INT64_MIN) throw new SqlError("integer overflow");
        return sqlInt(v.value < 0n ? -v.value : v.value);
      }
      if (v.tag === "real") {
        return sqlReal(Math.abs(v.value));
      }
      // SQLite の abs(text/blob) は常に REAL を返す
      return sqlReal(Math.abs(castToRealValue(v)));
    }

    case "sign": {
      if (args.length !== 1) throw new SqlError("wrong number of arguments to function sign()");
      const v = args[0]!;
      if (v === null) return null;
      const num = applyAffinity(v, "NUMERIC");
      if (num === null) return null;
      if (num.tag === "int") return sqlInt(num.value > 0n ? 1n : num.value < 0n ? -1n : 0n);
      if (num.tag === "real") return sqlInt(num.value > 0 ? 1n : num.value < 0 ? -1n : 0n);
      return null;
    }

    case "round": {
      if (args.length < 1 || args.length > 2) {
        throw new SqlError("wrong number of arguments to function round()");
      }
      const v = args[0]!;
      if (v === null) return null;
      let digits = 0;
      if (args.length === 2) {
        const d = args[1]!;
        if (d === null) return null;
        digits = Math.max(0, Math.min(30, Number(castToInt64(d))));
      }
      const r = castToRealValue(v);
      if (!Number.isFinite(r)) return sqlReal(r);
      if (digits === 0) {
        // SQLite の round は 0.5 を 0 から遠い側 (half away from zero) へ丸める。
        const res = r >= 0 ? Math.floor(r + 0.5) : Math.ceil(r - 0.5);
        return sqlReal(res === 0 ? 0.0 : res);
      }
      if (Math.abs(r) > 4.503599627370496e15) return sqlReal(r);
      const factor = Math.pow(10, digits);
      const scaled = r * factor;
      const rounded = scaled >= 0 ? Math.floor(scaled + 0.5) : Math.ceil(scaled - 0.5);
      return sqlReal(rounded / factor);
    }

    case "coalesce": {
      if (args.length < 2) throw new SqlError("wrong number of arguments to function coalesce()");
      for (const a of args) {
        if (a !== null) return a;
      }
      return null;
    }

    case "ifnull": {
      if (args.length !== 2) throw new SqlError("wrong number of arguments to function ifnull()");
      return args[0] !== null ? args[0]! : args[1]!;
    }

    case "nullif": {
      if (args.length !== 2) throw new SqlError("wrong number of arguments to function nullif()");
      const a = args[0]!;
      const b = args[1]!;
      if (a === null) return null;
      if (b === null) return a;
      return compareValues(a, b, "BINARY") === 0 ? null : a;
    }

    case "iif": {
      if (args.length !== 3) throw new SqlError("wrong number of arguments to function iif()");
      const cond = toSqliteBool(args[0]!);
      return cond === true ? args[1]! : args[2]!;
    }

    case "typeof": {
      if (args.length !== 1) throw new SqlError("wrong number of arguments to function typeof()");
      return sqlText(typeofValue(args[0]!));
    }

    case "length": {
      if (args.length !== 1) throw new SqlError("wrong number of arguments to function length()");
      const v = args[0]!;
      if (v === null) return null;
      if (v.tag === "blob") return sqlInt(BigInt(v.value.byteLength));
      const s = castToTextValue(v);
      let count = 0;
      for (let i = 0; i < s.length; i++) {
        const c = s.charCodeAt(i);
        if (c >= 0xd800 && c <= 0xdbff && i + 1 < s.length) {
          const next = s.charCodeAt(i + 1);
          if (next >= 0xdc00 && next <= 0xdfff) i++;
        }
        count++;
      }
      return sqlInt(BigInt(count));
    }

    case "octet_length": {
      if (args.length !== 1) throw new SqlError("wrong number of arguments to function octet_length()");
      const v = args[0]!;
      if (v === null) return null;
      if (v.tag === "blob") return sqlInt(BigInt(v.value.byteLength));
      return sqlInt(BigInt(utf8Encoder.encode(castToTextValue(v)).byteLength));
    }

    case "lower": {
      if (args.length !== 1) throw new SqlError("wrong number of arguments to function lower()");
      const v = args[0]!;
      if (v === null) return null;
      return sqlText(asciiFold(castToTextValue(v)));
    }

    case "upper": {
      if (args.length !== 1) throw new SqlError("wrong number of arguments to function upper()");
      const v = args[0]!;
      if (v === null) return null;
      return sqlText(asciiUpper(castToTextValue(v)));
    }

    case "substr":
    case "substring": {
      if (args.length < 2 || args.length > 3) {
        throw new SqlError(`wrong number of arguments to function ${name}()`);
      }
      const v = args[0]!;
      const startArg = args[1]!;
      const lenArg = args.length === 3 ? args[2]! : undefined;
      if (v === null || startArg === null || (args.length === 3 && lenArg === null)) return null;

      let p1 = Number(castToInt64(startArg));
      let hasLen = args.length === 3;
      let p2 = hasLen ? Number(castToInt64(lenArg!)) : 0;

      const isBlob = v.tag === "blob";
      // SQLite func.c の substrFunc 仕様: 0 バイト BLOB (X'') は sqlite3_value_blob が NULL を返すため NULL になる。
      if (isBlob && v.value.byteLength === 0) return null;
      const total = isBlob ? v.value.byteLength : Array.from(castToTextValue(v)).length;
      const chars = isBlob ? null : Array.from(castToTextValue(v));

      // SQLite substrFunc の正確な境界規則
      let negLen = false;
      if (hasLen && p2 < 0) {
        p2 = -p2;
        negLen = true;
      }

      let startIdx: number;
      if (p1 < 0) {
        startIdx = total + p1;
        if (startIdx < 0) {
          if (hasLen && !negLen) {
            p2 += startIdx;
            if (p2 < 0) p2 = 0;
          }
          startIdx = 0;
        }
      } else if (p1 > 0) {
        startIdx = p1 - 1;
      } else {
        // p1 === 0 のときは長さから 1 減らして先頭 0 から開始 (SQLite 固有規則)
        if (hasLen && !negLen) {
          p2 -= 1;
          if (p2 < 0) p2 = 0;
        }
        startIdx = 0;
      }

      if (negLen) {
        // 負の長さは startIdx の直前から左へ p2 文字分
        const endIdx = Math.min(startIdx, total);
        const beginIdx = Math.max(0, startIdx - p2);
        if (beginIdx >= endIdx) return isBlob ? sqlBlob(new Uint8Array(0)) : sqlText("");
        return isBlob
          ? sqlBlob(v.value.slice(beginIdx, endIdx))
          : sqlText(chars!.slice(beginIdx, endIdx).join(""));
      }

      if (startIdx >= total) {
        return isBlob ? sqlBlob(new Uint8Array(0)) : sqlText("");
      }
      const endIdx = hasLen ? Math.min(total, startIdx + p2) : total;
      if (endIdx <= startIdx) {
        return isBlob ? sqlBlob(new Uint8Array(0)) : sqlText("");
      }
      return isBlob
        ? sqlBlob(v.value.slice(startIdx, endIdx))
        : sqlText(chars!.slice(startIdx, endIdx).join(""));
    }

    case "trim":
    case "ltrim":
    case "rtrim": {
      if (args.length < 1 || args.length > 2) {
        throw new SqlError(`wrong number of arguments to function ${name}()`);
      }
      const v = args[0]!;
      if (v === null) return null;
      if (args.length === 2 && args[1] === null) return null;
      const chars = Array.from(castToTextValue(v));
      const cutSet = new Set(args.length === 2 ? Array.from(castToTextValue(args[1]!)) : [" "]);
      let start = 0;
      let end = chars.length;
      if (name !== "rtrim") {
        while (start < end && cutSet.has(chars[start]!)) start++;
      }
      if (name !== "ltrim") {
        while (end > start && cutSet.has(chars[end - 1]!)) end--;
      }
      return sqlText(chars.slice(start, end).join(""));
    }

    case "replace": {
      if (args.length !== 3) throw new SqlError("wrong number of arguments to function replace()");
      if (args[0] === null || args[1] === null || args[2] === null) return null;
      const src = castToTextValue(args[0]!);
      const find = castToTextValue(args[1]!);
      const rep = castToTextValue(args[2]!);
      if (find.length === 0) return sqlText(src);
      return sqlText(src.replaceAll(find, rep));
    }

    case "instr": {
      if (args.length !== 2) throw new SqlError("wrong number of arguments to function instr()");
      const hay = args[0]!;
      const needle = args[1]!;
      if (hay === null || needle === null) return null;
      if (hay.tag === "blob" && needle.tag === "blob") {
        const hb = hay.value;
        const nb = needle.value;
        if (nb.length === 0) return sqlInt(1n);
        outer: for (let i = 0; i <= hb.length - nb.length; i++) {
          for (let j = 0; j < nb.length; j++) {
            if (hb[i + j] !== nb[j]) continue outer;
          }
          return sqlInt(BigInt(i + 1));
        }
        return sqlInt(0n);
      }
      const hs = castToTextValue(hay);
      const ns = castToTextValue(needle);
      if (ns.length === 0) return sqlInt(1n);
      const idx = hs.indexOf(ns);
      if (idx < 0) return sqlInt(0n);
      // UTF-16 オフセットからコードポイント位置 (1 始まり) へ変換
      let cpPos = 1;
      for (let i = 0; i < idx; i++) {
        const c = hs.charCodeAt(i);
        if (c >= 0xd800 && c <= 0xdbff && i + 1 < idx) {
          const next = hs.charCodeAt(i + 1);
          if (next >= 0xdc00 && next <= 0xdfff) i++;
        }
        cpPos++;
      }
      return sqlInt(BigInt(cpPos));
    }

    case "printf":
    case "format": {
      if (args.length < 1) throw new SqlError(`wrong number of arguments to function ${name}()`);
      const fmtArg = args[0]!;
      if (fmtArg === null) return null;
      return sqlText(formatPrintf(castToTextValue(fmtArg), args.slice(1)));
    }

    case "hex": {
      if (args.length !== 1) throw new SqlError("wrong number of arguments to function hex()");
      const v = args[0]!;
      if (v === null) return sqlText("");
      return sqlText(bytesToUpperHex(castToBlobValue(v)));
    }

    case "unhex": {
      if (args.length < 1 || args.length > 2) {
        throw new SqlError("wrong number of arguments to function unhex()");
      }
      if (args[0] === null || (args.length === 2 && args[1] === null)) return null;
      const src = castToTextValue(args[0]!);
      const ignore = args.length === 2 ? new Set(castToTextValue(args[1]!)) : null;
      const bytes: number[] = [];
      let hi = -1;
      for (let i = 0; i < src.length; i++) {
        const ch = src[i]!;
        const c = ch.charCodeAt(0);
        let nib = -1;
        if (c >= 48 && c <= 57) nib = c - 48;
        else if (c >= 65 && c <= 70) nib = c - 55;
        else if (c >= 97 && c <= 102) nib = c - 87;
        else if (ignore?.has(ch)) {
          if (hi !== -1) return null;
          continue;
        } else {
          return null;
        }
        if (hi === -1) {
          hi = nib;
        } else {
          bytes.push((hi << 4) | nib);
          hi = -1;
        }
      }
      if (hi !== -1) return null;
      return sqlBlob(new Uint8Array(bytes));
    }

    case "quote": {
      if (args.length !== 1) throw new SqlError("wrong number of arguments to function quote()");
      const v = args[0]!;
      if (v === null) return sqlText("NULL");
      switch (v.tag) {
        case "int":
          return sqlText(v.value.toString());
        case "real":
          if (v.value === Infinity) return sqlText("9.0e+999");
          if (v.value === -Infinity) return sqlText("-9.0e+999");
          return sqlText(formatSqliteReal(v.value));
        case "text":
          return sqlText(`'${v.value.replaceAll("'", "''")}'`);
        case "blob":
          return sqlText(`X'${bytesToUpperHex(v.value)}'`);
      }
    }

    case "unicode": {
      if (args.length !== 1) throw new SqlError("wrong number of arguments to function unicode()");
      const v = args[0]!;
      if (v === null) return null;
      const s = castToTextValue(v);
      if (s.length === 0) return null;
      const cp = s.codePointAt(0)!;
      // SQLite func.c の unicodeFunc は C 文字列先頭が NUL (0) のとき NULL を返す。
      if (cp === 0) return null;
      return sqlInt(BigInt(cp));
    }

    case "char": {
      let out = "";
      for (const a of args) {
        if (a === null) continue;
        const cp = Number(castToInt64(a));
        if (cp >= 0 && cp <= 0x10ffff) {
          out += String.fromCodePoint(cp);
        } else {
          out += "\ufffd";
        }
      }
      return sqlText(out);
    }

    case "zeroblob": {
      if (args.length !== 1) throw new SqlError("wrong number of arguments to function zeroblob()");
      const v = args[0]!;
      if (v === null) return sqlBlob(new Uint8Array(0));
      const n = Number(castToInt64(v));
      if (n <= 0) return sqlBlob(new Uint8Array(0));
      if (n > 16 * 1024 * 1024) throw new SqlError("string or blob too big");
      return sqlBlob(new Uint8Array(n));
    }

    case "min":
    case "max": {
      // スカラー版の min(a, b, ...) / max(a, b, ...): いずれかが NULL なら NULL を返す。
      // SQLite func.c の (cmp ^ mask) < 0 規則により、同値タイのときは min が後続を採用 (cmp <= 0)、
      // max が先頭を維持 (cmp > 0) する (例: min(0, 0.0) -> 0.0, max(0, 0.0) -> 0)。
      if (args.length < 2) throw new SqlError(`wrong number of arguments to function ${name}()`);
      let best = args[0]!;
      if (best === null) return null;
      for (let i = 1; i < args.length; i++) {
        const cur = args[i]!;
        if (cur === null) return null;
        const cmp = compareValues(cur, best, "BINARY");
        if (name === "min" ? cmp <= 0 : cmp > 0) best = cur;
      }
      return best;
    }

    case "like": {
      if (args.length < 2 || args.length > 3) {
        throw new SqlError("wrong number of arguments to function like()");
      }
      const pat = args[0]!;
      const txt = args[1]!;
      const esc = args.length === 3 ? args[2]! : undefined;
      if (pat === null || txt === null || (args.length === 3 && esc === null)) return null;
      let escChar: string | undefined;
      if (esc !== undefined) {
        const es = castToTextValue(esc);
        if (Array.from(es).length !== 1) {
          throw new SqlError("ESCAPE expression must be a single character");
        }
        escChar = es;
      }
      return sqlInt(matchSqliteLike(castToTextValue(txt), castToTextValue(pat), escChar) ? 1n : 0n);
    }

    case "glob": {
      if (args.length !== 2) throw new SqlError("wrong number of arguments to function glob()");
      const pat = args[0]!;
      const txt = args[1]!;
      if (pat === null || txt === null) return null;
      return sqlInt(matchSqliteGlob(castToTextValue(txt), castToTextValue(pat)) ? 1n : 0n);
    }

    case "concat": {
      let out = "";
      for (const a of args) {
        if (a !== null) out += castToTextValue(a);
      }
      return sqlText(out);
    }

    case "concat_ws": {
      if (args.length < 1) throw new SqlError("wrong number of arguments to function concat_ws()");
      const sepArg = args[0]!;
      if (sepArg === null) return null;
      const sep = castToTextValue(sepArg);
      const parts: string[] = [];
      for (let i = 1; i < args.length; i++) {
        const a = args[i]!;
        if (a !== null) parts.push(castToTextValue(a));
      }
      return sqlText(parts.join(sep));
    }

    case "json_extract": {
      if (args.length < 2) throw new SqlError("wrong number of arguments to function json_extract()");
      const docArg = args[0]!;
      if (docArg === null) return null;
      let root: unknown;
      try {
        root = JSON.parse(castToTextValue(docArg));
      } catch {
        throw new SqlError("malformed JSON");
      }
      if (args.length === 2) {
        const pArg = args[1]!;
        if (pArg === null) return null;
        const pathStr = castToTextValue(pArg);
        const steps = parseJsonPath(pathStr, false);
        if (steps === null) throw new SqlError(`JSON path error near '${pathStr}'`);
        const res = traverseJson(root, steps);
        return res.found ? jsonValueToSql(res.value) : null;
      }
      const arr: unknown[] = [];
      for (let i = 1; i < args.length; i++) {
        const pArg = args[i]!;
        if (pArg === null) {
          arr.push(null);
          continue;
        }
        const pathStr = castToTextValue(pArg);
        const steps = parseJsonPath(pathStr, false);
        if (steps === null) throw new SqlError(`JSON path error near '${pathStr}'`);
        const res = traverseJson(root, steps);
        arr.push(res.found ? res.value : null);
      }
      return sqlText(JSON.stringify(arr));
    }

    case "json_type": {
      if (args.length < 1 || args.length > 2) {
        throw new SqlError("wrong number of arguments to function json_type()");
      }
      if (args[0] === null) return null;
      let root: unknown;
      try {
        root = JSON.parse(castToTextValue(args[0]!));
      } catch {
        throw new SqlError("malformed JSON");
      }
      let target = root;
      if (args.length === 2) {
        if (args[1] === null) return null;
        const steps = parseJsonPath(castToTextValue(args[1]!), false);
        if (steps === null) throw new SqlError("JSON path error");
        const res = traverseJson(root, steps);
        if (!res.found) return null;
        target = res.value;
      }
      if (target === null) return sqlText("null");
      if (typeof target === "boolean") return sqlText(target ? "true" : "false");
      if (typeof target === "number") return sqlText(Number.isInteger(target) ? "integer" : "real");
      if (typeof target === "string") return sqlText("text");
      if (Array.isArray(target)) return sqlText("array");
      return sqlText("object");
    }

    case "json_valid": {
      if (args.length !== 1) throw new SqlError("wrong number of arguments to function json_valid()");
      if (args[0] === null) return null;
      try {
        JSON.parse(castToTextValue(args[0]!));
        return sqlInt(1n);
      } catch {
        return sqlInt(0n);
      }
    }

    case "json_array_length": {
      if (args.length < 1 || args.length > 2) {
        throw new SqlError("wrong number of arguments to function json_array_length()");
      }
      if (args[0] === null) return null;
      let root: unknown;
      try {
        root = JSON.parse(castToTextValue(args[0]!));
      } catch {
        throw new SqlError("malformed JSON");
      }
      let target = root;
      if (args.length === 2) {
        if (args[1] === null) return null;
        const steps = parseJsonPath(castToTextValue(args[1]!), false);
        if (steps === null) throw new SqlError("JSON path error");
        const res = traverseJson(root, steps);
        if (!res.found) return null;
        target = res.value;
      }
      if (!Array.isArray(target)) return sqlInt(0n);
      return sqlInt(BigInt(target.length));
    }

    case "current_date":
      return sqlText(formatUtcFromMs(ctx.nowMs ?? 0).date);
    case "current_time":
      return sqlText(formatUtcFromMs(ctx.nowMs ?? 0).time);
    case "current_timestamp":
      return sqlText(formatUtcFromMs(ctx.nowMs ?? 0).timestamp);

    // 数学拡張関数 (SQLite 3.35+ 組み込み相当)
    case "ceil":
    case "ceiling": {
      if (args.length !== 1) throw new SqlError(`wrong number of arguments to function ${name}()`);
      if (args[0] === null) return null;
      return sqlReal(Math.ceil(castToRealValue(args[0]!)));
    }
    case "floor": {
      if (args.length !== 1) throw new SqlError("wrong number of arguments to function floor()");
      if (args[0] === null) return null;
      return sqlReal(Math.floor(castToRealValue(args[0]!)));
    }
    case "trunc": {
      if (args.length !== 1) throw new SqlError("wrong number of arguments to function trunc()");
      if (args[0] === null) return null;
      return sqlReal(Math.trunc(castToRealValue(args[0]!)));
    }
    case "sqrt": {
      if (args.length !== 1) throw new SqlError("wrong number of arguments to function sqrt()");
      if (args[0] === null) return null;
      const r = castToRealValue(args[0]!);
      return r < 0 ? null : sqlReal(Math.sqrt(r));
    }
    case "pow":
    case "power": {
      if (args.length !== 2) throw new SqlError(`wrong number of arguments to function ${name}()`);
      if (args[0] === null || args[1] === null) return null;
      return sqlReal(Math.pow(castToRealValue(args[0]!), castToRealValue(args[1]!)));
    }
    case "mod": {
      if (args.length !== 2) throw new SqlError("wrong number of arguments to function mod()");
      if (args[0] === null || args[1] === null) return null;
      const b = castToRealValue(args[1]!);
      if (b === 0) return null;
      return sqlReal(castToRealValue(args[0]!) % b);
    }
    case "ln": {
      if (args.length !== 1) throw new SqlError("wrong number of arguments to function ln()");
      if (args[0] === null) return null;
      const r = castToRealValue(args[0]!);
      return r <= 0 ? null : sqlReal(Math.log(r));
    }
    case "log10": {
      if (args.length !== 1) throw new SqlError("wrong number of arguments to function log10()");
      if (args[0] === null) return null;
      const r = castToRealValue(args[0]!);
      return r <= 0 ? null : sqlReal(Math.log10(r));
    }
    case "log2": {
      if (args.length !== 1) throw new SqlError("wrong number of arguments to function log2()");
      if (args[0] === null) return null;
      const r = castToRealValue(args[0]!);
      return r <= 0 ? null : sqlReal(Math.log2(r));
    }
    case "log": {
      if (args.length < 1 || args.length > 2) {
        throw new SqlError("wrong number of arguments to function log()");
      }
      if (args[0] === null || (args.length === 2 && args[1] === null)) return null;
      if (args.length === 1) {
        const r = castToRealValue(args[0]!);
        return r <= 0 ? null : sqlReal(Math.log10(r));
      }
      const base = castToRealValue(args[0]!);
      const x = castToRealValue(args[1]!);
      if (base <= 0 || base === 1 || x <= 0) return null;
      return sqlReal(Math.log(x) / Math.log(base));
    }
    case "exp": {
      if (args.length !== 1) throw new SqlError("wrong number of arguments to function exp()");
      if (args[0] === null) return null;
      return sqlReal(Math.exp(castToRealValue(args[0]!)));
    }
    case "sin":
    case "cos":
    case "tan":
    case "asin":
    case "acos":
    case "atan":
    case "sinh":
    case "cosh":
    case "tanh":
    case "asinh":
    case "acosh":
    case "atanh": {
      if (args.length !== 1) throw new SqlError(`wrong number of arguments to function ${name}()`);
      if (args[0] === null) return null;
      const r = castToRealValue(args[0]!);
      return sqlReal((Math[name as "sin"] as (x: number) => number)(r));
    }
    case "atan2": {
      if (args.length !== 2) throw new SqlError("wrong number of arguments to function atan2()");
      if (args[0] === null || args[1] === null) return null;
      return sqlReal(Math.atan2(castToRealValue(args[0]!), castToRealValue(args[1]!)));
    }
    case "pi": {
      if (args.length !== 0) throw new SqlError("wrong number of arguments to function pi()");
      return sqlReal(Math.PI);
    }
    case "radians": {
      if (args.length !== 1) throw new SqlError("wrong number of arguments to function radians()");
      if (args[0] === null) return null;
      return sqlReal((castToRealValue(args[0]!) * Math.PI) / 180);
    }
    case "degrees": {
      if (args.length !== 1) throw new SqlError("wrong number of arguments to function degrees()");
      if (args[0] === null) return null;
      return sqlReal((castToRealValue(args[0]!) * 180) / Math.PI);
    }
    case "likelihood":
    case "likely":
    case "unlikely": {
      if (args.length < 1) throw new SqlError(`wrong number of arguments to function ${name}()`);
      return args[0]!;
    }
    case "sqlite_version":
      return sqlText("3.46.0");

    default:
      throw new SqlError(`no such function: ${name}`);
  }
}

/** 組み込み集約関数名か判定する (引数が 1 つなら min/max は集約、2 つ以上ならスカラー)。 */
export function isAggregateFuncName(foldedName: string, argCount: number): foldedName is AggFuncName {
  switch (foldedName) {
    case "count":
    case "sum":
    case "total":
    case "avg":
    case "group_concat":
      return true;
    case "min":
    case "max":
      return argCount === 1;
    default:
      return false;
  }
}

/** サポート済みスカラー関数名セット (Binder の静的検査でも参照できる)。 */
export const KNOWN_SCALAR_FUNCS = new Set<string>([
  "abs",
  "sign",
  "round",
  "coalesce",
  "ifnull",
  "nullif",
  "iif",
  "typeof",
  "length",
  "octet_length",
  "lower",
  "upper",
  "substr",
  "substring",
  "trim",
  "ltrim",
  "rtrim",
  "replace",
  "instr",
  "printf",
  "format",
  "hex",
  "unhex",
  "quote",
  "unicode",
  "char",
  "zeroblob",
  "min",
  "max",
  "like",
  "glob",
  "concat",
  "concat_ws",
  "json_extract",
  "json_type",
  "json_valid",
  "json_array_length",
  "current_date",
  "current_time",
  "current_timestamp",
  "ceil",
  "ceiling",
  "floor",
  "trunc",
  "sqrt",
  "pow",
  "power",
  "mod",
  "ln",
  "log10",
  "log2",
  "log",
  "exp",
  "sin",
  "cos",
  "tan",
  "asin",
  "acos",
  "atan",
  "sinh",
  "cosh",
  "tanh",
  "asinh",
  "acosh",
  "atanh",
  "atan2",
  "pi",
  "radians",
  "degrees",
  "likelihood",
  "likely",
  "unlikely",
  "sqlite_version",
]);

// ---- 8. 同期・非同期式評価器 (RegionDO Coprocessor / Worker 共有コア) ----

function readColumnFromRow(
  expr: Extract<BoundExpr, { kind: "col" }>,
  row: readonly SqlValue[],
  ctx: EvalContext,
): SqlValue {
  const depth = expr.outerDepth ?? 0;
  if (depth === 0) {
    return row[expr.index] ?? null;
  }
  const outer = ctx.outerRows?.[depth - 1];
  if (!outer) {
    throw new SqlError(`internal error: missing outer scope depth ${depth}`);
  }
  return outer[expr.index] ?? null;
}

function evalBinaryValues(
  op: BinaryOp,
  leftExpr: BoundExpr,
  rightExpr: BoundExpr,
  lv: SqlValue,
  rv: SqlValue,
): SqlValue {
  switch (op) {
    case "+":
    case "-":
    case "*":
    case "/":
    case "%":
      return evalArithmetic(op, lv, rv);

    case "||":
      if (lv === null || rv === null) return null;
      return sqlText(castToTextValue(lv) + castToTextValue(rv));

    case "&":
    case "|":
    case "<<":
    case ">>":
      return evalBitwise(op, lv, rv);

    case "->":
    case "->>":
      return evalJsonArrow(op, lv, rv);

    case "IS":
    case "IS NOT": {
      if (lv === null && rv === null) return sqlInt(op === "IS" ? 1n : 0n);
      if (lv === null || rv === null) return sqlInt(op === "IS" ? 0n : 1n);
      const coll = resolveComparisonCollation(leftExpr, rightExpr);
      const cmp = compareWithAffinity(lv, rv, exprAffinity(leftExpr), exprAffinity(rightExpr), coll);
      return sqlInt((op === "IS" ? cmp === 0 : cmp !== 0) ? 1n : 0n);
    }

    case "=":
    case "!=":
    case "<":
    case "<=":
    case ">":
    case ">=": {
      if (lv === null || rv === null) return null;
      const coll = resolveComparisonCollation(leftExpr, rightExpr);
      const cmp = compareWithAffinity(lv, rv, exprAffinity(leftExpr), exprAffinity(rightExpr), coll);
      switch (op) {
        case "=":
          return sqlInt(cmp === 0 ? 1n : 0n);
        case "!=":
          return sqlInt(cmp !== 0 ? 1n : 0n);
        case "<":
          return sqlInt(cmp < 0 ? 1n : 0n);
        case "<=":
          return sqlInt(cmp <= 0 ? 1n : 0n);
        case ">":
          return sqlInt(cmp > 0 ? 1n : 0n);
        case ">=":
          return sqlInt(cmp >= 0 ? 1n : 0n);
      }
    }

    case "AND":
    case "OR":
      // evalExprSync / evalExprAsync で短絡処理するためここには到達しない。
      throw new SqlError(`unreachable logical op ${op}`);
  }
}

/**
 * サブクエリを含まない式を同期評価する (RegionDO Coprocessor および高速 Worker パス共有)。
 */
export function evalExprSync(
  expr: BoundExpr,
  row: readonly SqlValue[],
  ctx: EvalContext = EMPTY_EVAL_CTX,
): SqlValue {
  switch (expr.kind) {
    case "literal":
      return expr.value;

    case "param":
      return ctx.params[expr.index] ?? null;

    case "col":
      return readColumnFromRow(expr, row, ctx);

    case "collate":
      return evalExprSync(expr.expr, row, ctx);

    case "is_null": {
      const v = evalExprSync(expr.expr, row, ctx);
      const isN = v === null;
      return sqlInt((expr.negated ? !isN : isN) ? 1n : 0n);
    }

    case "unary": {
      const v = evalExprSync(expr.expr, row, ctx);
      if (v === null) return null;
      switch (expr.op) {
        case "+":
          return v;
        case "-": {
          const num = numerifyForArithmetic(v);
          if (num.tag === "int") {
            if (num.value === INT64_MIN) return sqlReal(TWO_POW_63_FLOAT);
            return sqlInt(-num.value);
          }
          return sqlReal(-num.value);
        }
        case "~":
          return sqlInt(BigInt.asIntN(64, ~castToInt64(v)));
        case "NOT": {
          const b = toSqliteBool(v);
          return b === null ? null : sqlInt(b ? 0n : 1n);
        }
      }
    }

    case "binary": {
      if (expr.op === "AND") {
        const lb = toSqliteBool(evalExprSync(expr.left, row, ctx));
        if (lb === false) return sqlInt(0n);
        const rb = toSqliteBool(evalExprSync(expr.right, row, ctx));
        if (rb === false) return sqlInt(0n);
        if (lb === null || rb === null) return null;
        return sqlInt(1n);
      }
      if (expr.op === "OR") {
        const lb = toSqliteBool(evalExprSync(expr.left, row, ctx));
        if (lb === true) return sqlInt(1n);
        const rb = toSqliteBool(evalExprSync(expr.right, row, ctx));
        if (rb === true) return sqlInt(1n);
        if (lb === null || rb === null) return null;
        return sqlInt(0n);
      }
      const lv = evalExprSync(expr.left, row, ctx);
      const rv = evalExprSync(expr.right, row, ctx);
      return evalBinaryValues(expr.op, expr.left, expr.right, lv, rv);
    }

    case "like": {
      const lv = evalExprSync(expr.expr, row, ctx);
      const pv = evalExprSync(expr.pattern, row, ctx);
      const ev = expr.escape ? evalExprSync(expr.escape, row, ctx) : undefined;
      if (lv === null || pv === null || (expr.escape !== undefined && ev === null)) return null;
      let matched: boolean;
      if (expr.op === "LIKE") {
        let escChar: string | undefined;
        if (ev !== undefined && ev !== null) {
          const es = castToTextValue(ev);
          if (Array.from(es).length !== 1) {
            throw new SqlError("ESCAPE expression must be a single character");
          }
          escChar = es;
        }
        matched = matchSqliteLike(castToTextValue(lv), castToTextValue(pv), escChar);
      } else {
        matched = matchSqliteGlob(castToTextValue(lv), castToTextValue(pv));
      }
      return sqlInt((expr.negated ? !matched : matched) ? 1n : 0n);
    }

    case "between": {
      const v = evalExprSync(expr.expr, row, ctx);
      const lo = evalExprSync(expr.low, row, ctx);
      const hi = evalExprSync(expr.high, row, ctx);
      const ge = evalBinaryValues(">=", expr.expr, expr.low, v, lo);
      const le = evalBinaryValues("<=", expr.expr, expr.high, v, hi);
      const bGe = toSqliteBool(ge);
      const bLe = toSqliteBool(le);
      let inRange: boolean | null;
      if (bGe === false || bLe === false) inRange = false;
      else if (bGe === null || bLe === null) inRange = null;
      else inRange = true;
      if (inRange === null) return null;
      return sqlInt((expr.negated ? !inRange : inRange) ? 1n : 0n);
    }

    case "in_list": {
      if (expr.list.length === 0) {
        return sqlInt(expr.negated ? 1n : 0n);
      }
      const lv = evalExprSync(expr.expr, row, ctx);
      if (lv === null) return null;
      const lhsAff = exprAffinity(expr.expr);
      const coll = exprCollation(expr.expr);
      let sawNull = false;
      for (const item of expr.list) {
        const rv = evalExprSync(item, row, ctx);
        if (rv === null) {
          sawNull = true;
          continue;
        }
        const coerced = applyInListAffinity(rv, lhsAff);
        if (compareValues(lv, coerced, coll) === 0) {
          return sqlInt(expr.negated ? 0n : 1n);
        }
      }
      if (sawNull) return null;
      return sqlInt(expr.negated ? 1n : 0n);
    }

    case "case": {
      if (expr.base !== undefined) {
        const baseVal = evalExprSync(expr.base, row, ctx);
        if (baseVal !== null) {
          const baseAff = exprAffinity(expr.base);
          for (const w of expr.whens) {
            const wv = evalExprSync(w.cond, row, ctx);
            if (wv === null) continue;
            const coll = resolveComparisonCollation(expr.base, w.cond);
            if (compareWithAffinity(baseVal, wv, baseAff, exprAffinity(w.cond), coll) === 0) {
              return evalExprSync(w.result, row, ctx);
            }
          }
        }
      } else {
        for (const w of expr.whens) {
          const cv = toSqliteBool(evalExprSync(w.cond, row, ctx));
          if (cv === true) {
            return evalExprSync(w.result, row, ctx);
          }
        }
      }
      return expr.elseExpr ? evalExprSync(expr.elseExpr, row, ctx) : null;
    }

    case "cast": {
      const v = evalExprSync(expr.expr, row, ctx);
      return castSqlValue(v, expr.targetAffinity);
    }

    case "func": {
      const argVals: SqlValue[] = new Array(expr.args.length);
      for (let i = 0; i < expr.args.length; i++) {
        argVals[i] = evalExprSync(expr.args[i]!, row, ctx);
      }
      return evalScalarFunc(expr.name, argVals, ctx);
    }

    case "scalar_subquery":
    case "exists_subquery":
    case "in_subquery":
      throw new UnsupportedError("subquery cannot be evaluated synchronously in coprocessor");
  }
}

/**
 * サブクエリ (スカラー / IN / EXISTS、相関・非相関とも) を含み得る式を非同期評価する。
 * サブクエリを含まない式は即座に同期版へ委譲する。
 */
export async function evalExprAsync(
  expr: BoundExpr,
  row: readonly SqlValue[],
  ctx: EvalContext = EMPTY_EVAL_CTX,
): Promise<SqlValue> {
  if (!exprContainsSubquery(expr)) {
    return evalExprSync(expr, row, ctx);
  }
  const nextOuter = ctx.outerRows ? [row, ...ctx.outerRows] : [row];

  switch (expr.kind) {
    case "collate":
      return evalExprAsync(expr.expr, row, ctx);

    case "is_null": {
      const v = await evalExprAsync(expr.expr, row, ctx);
      const isN = v === null;
      return sqlInt((expr.negated ? !isN : isN) ? 1n : 0n);
    }

    case "unary": {
      const v = await evalExprAsync(expr.expr, row, ctx);
      if (v === null) return null;
      switch (expr.op) {
        case "+":
          return v;
        case "-": {
          const num = numerifyForArithmetic(v);
          if (num.tag === "int") {
            if (num.value === INT64_MIN) return sqlReal(TWO_POW_63_FLOAT);
            return sqlInt(-num.value);
          }
          return sqlReal(-num.value);
        }
        case "~":
          return sqlInt(BigInt.asIntN(64, ~castToInt64(v)));
        case "NOT": {
          const b = toSqliteBool(v);
          return b === null ? null : sqlInt(b ? 0n : 1n);
        }
      }
    }

    case "binary": {
      if (expr.op === "AND") {
        const lb = toSqliteBool(await evalExprAsync(expr.left, row, ctx));
        if (lb === false) return sqlInt(0n);
        const rb = toSqliteBool(await evalExprAsync(expr.right, row, ctx));
        if (rb === false) return sqlInt(0n);
        if (lb === null || rb === null) return null;
        return sqlInt(1n);
      }
      if (expr.op === "OR") {
        const lb = toSqliteBool(await evalExprAsync(expr.left, row, ctx));
        if (lb === true) return sqlInt(1n);
        const rb = toSqliteBool(await evalExprAsync(expr.right, row, ctx));
        if (rb === true) return sqlInt(1n);
        if (lb === null || rb === null) return null;
        return sqlInt(0n);
      }
      const lv = await evalExprAsync(expr.left, row, ctx);
      const rv = await evalExprAsync(expr.right, row, ctx);
      return evalBinaryValues(expr.op, expr.left, expr.right, lv, rv);
    }

    case "like": {
      const lv = await evalExprAsync(expr.expr, row, ctx);
      const pv = await evalExprAsync(expr.pattern, row, ctx);
      const ev = expr.escape ? await evalExprAsync(expr.escape, row, ctx) : undefined;
      if (lv === null || pv === null || (expr.escape !== undefined && ev === null)) return null;
      let matched: boolean;
      if (expr.op === "LIKE") {
        let escChar: string | undefined;
        if (ev !== undefined && ev !== null) {
          const es = castToTextValue(ev);
          if (Array.from(es).length !== 1) {
            throw new SqlError("ESCAPE expression must be a single character");
          }
          escChar = es;
        }
        matched = matchSqliteLike(castToTextValue(lv), castToTextValue(pv), escChar);
      } else {
        matched = matchSqliteGlob(castToTextValue(lv), castToTextValue(pv));
      }
      return sqlInt((expr.negated ? !matched : matched) ? 1n : 0n);
    }

    case "between": {
      const v = await evalExprAsync(expr.expr, row, ctx);
      const lo = await evalExprAsync(expr.low, row, ctx);
      const hi = await evalExprAsync(expr.high, row, ctx);
      const ge = evalBinaryValues(">=", expr.expr, expr.low, v, lo);
      const le = evalBinaryValues("<=", expr.expr, expr.high, v, hi);
      const bGe = toSqliteBool(ge);
      const bLe = toSqliteBool(le);
      let inRange: boolean | null;
      if (bGe === false || bLe === false) inRange = false;
      else if (bGe === null || bLe === null) inRange = null;
      else inRange = true;
      if (inRange === null) return null;
      return sqlInt((expr.negated ? !inRange : inRange) ? 1n : 0n);
    }

    case "in_list": {
      if (expr.list.length === 0) return sqlInt(expr.negated ? 1n : 0n);
      const lv = await evalExprAsync(expr.expr, row, ctx);
      if (lv === null) return null;
      const lhsAff = exprAffinity(expr.expr);
      const coll = exprCollation(expr.expr);
      let sawNull = false;
      for (const item of expr.list) {
        const rv = await evalExprAsync(item, row, ctx);
        if (rv === null) {
          sawNull = true;
          continue;
        }
        const coerced = applyInListAffinity(rv, lhsAff);
        if (compareValues(lv, coerced, coll) === 0) {
          return sqlInt(expr.negated ? 0n : 1n);
        }
      }
      if (sawNull) return null;
      return sqlInt(expr.negated ? 1n : 0n);
    }

    case "case": {
      if (expr.base !== undefined) {
        const baseVal = await evalExprAsync(expr.base, row, ctx);
        if (baseVal !== null) {
          const baseAff = exprAffinity(expr.base);
          for (const w of expr.whens) {
            const wv = await evalExprAsync(w.cond, row, ctx);
            if (wv === null) continue;
            const coll = resolveComparisonCollation(expr.base, w.cond);
            if (compareWithAffinity(baseVal, wv, baseAff, exprAffinity(w.cond), coll) === 0) {
              return evalExprAsync(w.result, row, ctx);
            }
          }
        }
      } else {
        for (const w of expr.whens) {
          const cv = toSqliteBool(await evalExprAsync(w.cond, row, ctx));
          if (cv === true) {
            return evalExprAsync(w.result, row, ctx);
          }
        }
      }
      return expr.elseExpr ? evalExprAsync(expr.elseExpr, row, ctx) : null;
    }

    case "cast": {
      const v = await evalExprAsync(expr.expr, row, ctx);
      return castSqlValue(v, expr.targetAffinity);
    }

    case "func": {
      const argVals: SqlValue[] = new Array(expr.args.length);
      for (let i = 0; i < expr.args.length; i++) {
        argVals[i] = await evalExprAsync(expr.args[i]!, row, ctx);
      }
      return evalScalarFunc(expr.name, argVals, ctx);
    }

    case "scalar_subquery": {
      if (!ctx.subqueryRunner) throw new SqlError("missing subqueryRunner in EvalContext");
      const rows = await ctx.subqueryRunner.runSubquery(expr.query, expr.physical, nextOuter, 1);
      if (rows.length === 0) return null;
      return rows[0]![0] ?? null;
    }

    case "exists_subquery": {
      if (!ctx.subqueryRunner) throw new SqlError("missing subqueryRunner in EvalContext");
      const rows = await ctx.subqueryRunner.runSubquery(expr.query, expr.physical, nextOuter, 1);
      const exists = rows.length > 0;
      return sqlInt((expr.negated ? !exists : exists) ? 1n : 0n);
    }

    case "in_subquery": {
      if (!ctx.subqueryRunner) throw new SqlError("missing subqueryRunner in EvalContext");
      const rows = await ctx.subqueryRunner.runSubquery(expr.query, expr.physical, nextOuter);
      // 右辺が空集合なら、左辺が NULL でも IN は 0・NOT IN は 1 (SQLite 厳密規則)。
      if (rows.length === 0) return sqlInt(expr.negated ? 1n : 0n);
      const lv = await evalExprAsync(expr.expr, row, ctx);
      if (lv === null) return null;
      const lhsAff = exprAffinity(expr.expr);
      const lhsCollInfo = exprCollationInfo(expr.expr);
      const coll = lhsCollInfo ? lhsCollInfo.collation : expr.rhsCollation;
      let sawNull = false;
      for (const r of rows) {
        const rv = r[0] ?? null;
        if (rv === null) {
          sawNull = true;
          continue;
        }
        if (compareWithAffinity(lv, rv, lhsAff, expr.rhsAffinity, coll) === 0) {
          return sqlInt(expr.negated ? 0n : 1n);
        }
      }
      if (sawNull) return null;
      return sqlInt(expr.negated ? 1n : 0n);
    }

    default:
      return evalExprSync(expr, row, ctx);
  }
}

// ---- 9. 2 段階集約アキュムレータ (Coprocessor PartialAgg + Worker FinalAgg 共通) ----

/**
 * 2 段階集約の部分状態。
 * `encodePartialState` / `decodePartialState` で `Batch` の `SqlValue` 列 (BLOB/INT/REAL 等) として
 * RegionDO Coprocessor から SQL Worker へシリアライズ転送し、複数リージョン間で無損失マージできる。
 */
export interface AggAccumulator {
  step(args: readonly SqlValue[]): void;
  /** 同種集約の部分結果 (encodePartial() の値) を合算する (2 段階集約用)。 */
  mergePartial(partial: SqlValue): void;
  /** Coprocessor 出口用の中間状態を 1 つの SqlValue として出力する。 */
  encodePartial(): SqlValue;
  /** 最終集約値を出力する。 */
  finalize(): SqlValue;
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
      if (Number.isFinite(r) && r > NEG_TWO_POW_63_FLOAT && r < TWO_POW_63_FLOAT && Math.trunc(r) === r) {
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

class CountAcc implements AggAccumulator {
  private count = 0n;
  private readonly seen?: Set<string>;
  constructor(
    private readonly isStar: boolean,
    distinct: boolean,
    private readonly collation: Collation,
  ) {
    if (distinct) this.seen = new Set();
  }
  step(args: readonly SqlValue[]): void {
    if (this.isStar) {
      this.count += 1n;
      return;
    }
    const v = args[0] ?? null;
    if (v === null) return;
    if (this.seen) {
      const k = valueHashKey(v, this.collation);
      if (this.seen.has(k)) return;
      this.seen.add(k);
    }
    this.count += 1n;
  }
  mergePartial(partial: SqlValue): void {
    if (partial !== null && partial.tag === "int") {
      this.count += partial.value;
    }
  }
  encodePartial(): SqlValue {
    return sqlInt(this.count);
  }
  finalize(): SqlValue {
    return sqlInt(this.count);
  }
}

class SumAcc implements AggAccumulator {
  private hasValue = false;
  private isReal = false;
  private intSum = 0n;
  private realSum = 0.0;
  private intOverflowed = false;
  private readonly seen?: Set<string>;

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
    if (this.isReal) {
      this.realSum += num.tag === "real" ? num.value : Number(num.value);
      return;
    }
    if (num.tag === "real") {
      this.isReal = true;
      this.realSum = Number(this.intSum) + num.value;
      this.intOverflowed = false;
      return;
    }
    const next = this.intSum + num.value;
    if (next < INT64_MIN || next > INT64_MAX) {
      this.intOverflowed = true;
    }
    this.intSum = next;
  }

  step(args: readonly SqlValue[]): void {
    const v = args[0] ?? null;
    if (v === null) return;
    if (this.seen) {
      const k = valueHashKey(v, this.collation);
      if (this.seen.has(k)) return;
      this.seen.add(k);
    }
    this.addNumeric(v);
  }

  mergePartial(partial: SqlValue): void {
    if (partial === null) return;
    if (partial.tag === "blob" && partial.value.length === 1 && partial.value[0] === 0xff) {
      // 部分集約で int64 オーバーフローを検知済み
      this.hasValue = true;
      if (!this.isReal) this.intOverflowed = true;
      return;
    }
    this.addNumeric(partial);
  }

  encodePartial(): SqlValue {
    if (!this.hasValue) return null;
    if (this.mode === "total") return sqlReal(this.realSum);
    if (this.isReal) return sqlReal(this.realSum);
    if (this.intOverflowed) return sqlBlob(new Uint8Array([0xff]));
    return sqlInt(this.intSum);
  }

  finalize(): SqlValue {
    if (!this.hasValue) {
      return this.mode === "total" ? sqlReal(0.0) : null;
    }
    if (this.mode === "total" || this.isReal) {
      return sqlReal(this.realSum);
    }
    if (this.intOverflowed) {
      throw new SqlError("integer overflow");
    }
    return sqlInt(this.intSum);
  }
}

class AvgAcc implements AggAccumulator {
  private sum = 0.0;
  private count = 0n;
  private readonly seen?: Set<string>;
  constructor(
    distinct: boolean,
    private readonly collation: Collation,
  ) {
    if (distinct) this.seen = new Set();
  }
  step(args: readonly SqlValue[]): void {
    const v = args[0] ?? null;
    if (v === null) return;
    if (this.seen) {
      const k = valueHashKey(v, this.collation);
      if (this.seen.has(k)) return;
      this.seen.add(k);
    }
    const num = numerifyForArithmetic(v);
    this.sum += num.tag === "real" ? num.value : Number(num.value);
    this.count += 1n;
  }
  mergePartial(partial: SqlValue): void {
    if (partial === null || partial.tag !== "blob" || partial.value.byteLength !== 16) return;
    const dv = new DataView(partial.value.buffer, partial.value.byteOffset, 16);
    this.sum += dv.getFloat64(0, false);
    this.count += dv.getBigInt64(8, false);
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
}

class MinMaxAcc implements AggAccumulator {
  private best: SqlValue = null;
  constructor(
    private readonly isMin: boolean,
    private readonly collation: Collation,
  ) {}
  step(args: readonly SqlValue[]): void {
    const v = args[0] ?? null;
    if (v === null) return;
    if (this.best === null) {
      this.best = v;
      return;
    }
    const cmp = compareValues(v, this.best, this.collation);
    if (this.isMin ? cmp < 0 : cmp > 0) {
      this.best = v;
    }
  }
  mergePartial(partial: SqlValue): void {
    this.step([partial]);
  }
  encodePartial(): SqlValue {
    return this.best;
  }
  finalize(): SqlValue {
    return this.best;
  }
}

class GroupConcatAcc implements AggAccumulator {
  private readonly items: string[] = [];
  private readonly seps: string[] = [];
  private readonly seen?: Set<string>;
  constructor(
    distinct: boolean,
    private readonly collation: Collation,
  ) {
    if (distinct) this.seen = new Set();
  }
  step(args: readonly SqlValue[]): void {
    const v = args[0] ?? null;
    if (v === null) return;
    if (this.seen) {
      const k = valueHashKey(v, this.collation);
      if (this.seen.has(k)) return;
      this.seen.add(k);
    }
    const sepArg = args.length >= 2 ? args[1]! : sqlText(",");
    const sep = sepArg === null ? "" : castToTextValue(sepArg);
    if (this.items.length > 0) this.seps.push(sep);
    this.items.push(castToTextValue(v));
  }
  mergePartial(partial: SqlValue): void {
    if (partial === null) return;
    if (this.items.length > 0) this.seps.push(",");
    this.items.push(castToTextValue(partial));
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
