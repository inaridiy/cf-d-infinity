// SQLite 厳密型変換 (CAST / numerify / 真理値 / 比較親和性)・パターン照合 (LIKE / GLOB)・
// JSON パス抽出・組み込みスカラー関数 (約 55 関数)。
//
// 設計原則:
// - `Date.now` / `new Date` / `Math.random` 等の非決定 API を一切使用しない。
// - `nullif`・スカラー `min`/`max` は引数式から解決された照合順序 (`collation`) を厳密に尊重する。

import { SqlError } from "../errors";
import {
  INT64_MAX,
  INT64_MIN,
  applyAffinity,
  asciiFold,
  compareValues,
  formatSqliteReal,
  sqlBlob,
  sqlInt,
  sqlReal,
  sqlText,
  typeofValue,
  type Affinity,
  type Collation,
  type SqlInt,
  type SqlReal,
  type SqlValue,
} from "../value";
import { EMPTY_EVAL_CTX, comparisonAffinity, type EvalContext } from "./expr-ir";

const utf8Encoder = new TextEncoder();
const utf8Decoder = new TextDecoder("utf-8", { fatal: false, ignoreBOM: true });

export const TWO_POW_63_FLOAT = 9223372036854775808.0;
export const NEG_TWO_POW_63_FLOAT = -9223372036854775808.0;

// ---- 1. 厳密 SQLite 型変換 (CAST / 算術 numerify / 真理値 / 比較親和性) ----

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

/** バイト列を大文字 16 進文字列へ変換する。 */
export function bytesToUpperHex(bytes: Uint8Array): string {
  let out = "";
  for (let i = 0; i < bytes.length; i++) {
    out += bytes[i]!.toString(16).toUpperCase().padStart(2, "0");
  }
  return out;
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

/** 文字列先頭から SQLite の `sqlite3AtoF` 相当で最長浮動小数接頭辞を読み取る。 */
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
 * 算術演算 (`+`, `-`, `*`, `/`, 単項 `-`)・集約 (`SUM`/`TOTAL`/`AVG`) 向けの
 * SQLite `sqlite3VdbeMemNumerify` 変換。
 */
export function numerifyForArithmetic(v: Exclude<SqlValue, null>): SqlInt | SqlReal {
  if (v.tag === "int" || v.tag === "real") return v;
  const s = v.tag === "text" ? v.value : utf8Decoder.decode(v.value);
  const parsed = parseLeadingReal(s);
  if (!parsed.validPrefix) return { tag: "int", value: 0n };
  if (parsed.hasDotOrExp) {
    return { tag: "real", value: parsed.value };
  }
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

/** SQLite の明示 `CAST(expr AS type)`。 */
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
  // SQLite の OP_Eq 等と同じく、比較の親和性 (`comparisonAffinity`) を両辺に掛けてから比べる。
  const aff = comparisonAffinity(affL, affR);
  if (aff === null) return compareValues(lv, rv, collation);
  return compareValues(applyComparisonAffinity(lv, aff), applyComparisonAffinity(rv, aff), collation);
}

/**
 * 比較の親和性を 1 つの値に掛ける (SQLite の OP_Eq 等)。NUMERIC は TEXT の値だけを数値へ、TEXT は数値だけを
 * TEXT へ変える。結合・準結合の鍵も同じ関数で正規化する。
 */
export function applyComparisonAffinity(v: SqlValue, aff: "NUMERIC" | "TEXT" | null): SqlValue {
  if (v === null || aff === null) return v;
  if (aff === "NUMERIC") return v.tag === "text" ? applyAffinity(v, "NUMERIC") : v;
  return v.tag === "int" || v.tag === "real" ? applyAffinity(v, "TEXT") : v;
}

/** IN (value list) の右辺要素に対して左辺の親和性のみを適用する (SQLite Section 4.2 仕様)。 */
export function applyInListAffinity(rhs: SqlValue, lhsAff: Affinity | null): SqlValue {
  if (lhsAff === null || lhsAff === "BLOB") return rhs;
  if (lhsAff === "INTEGER" || lhsAff === "REAL" || lhsAff === "NUMERIC") {
    return applyAffinity(rhs, "NUMERIC");
  }
  return applyAffinity(rhs, lhsAff);
}

// ---- 2. LIKE / GLOB パターン照合 ----

/** SQLite LIKE パターン照合 (ASCII 大文字小文字無視、'%' 任意長、'_' 1 コードポイント)。 */
export function matchSqliteLike(text: string, pattern: string, escapeChar?: string): boolean {
  const tChars = Array.from(asciiFold(text));
  const pRaw = Array.from(asciiFold(pattern));
  const esc = escapeChar !== undefined ? asciiFold(escapeChar) : undefined;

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

// ---- 3. JSON パス抽出 (`json_extract` / `->` / `->>`) ----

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

export function evalJsonArrow(op: "->" | "->>", lv: SqlValue, rv: SqlValue): SqlValue {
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

// ---- 4. UTC カレンダー変換 (Date 禁止のため Howard Hinnant アルゴリズムで純粋計算) ----

function formatUtcFromMs(ms: number): { date: string; time: string; timestamp: string } {
  const totalSec = Math.floor(ms / 1000);
  const secOfDay = ((totalSec % 86400) + 86400) % 86400;
  let z = Math.floor(totalSec / 86400) + 719468;
  const era = Math.floor((z >= 0 ? z : z - 146096) / 146097);
  const doe = z - era * 146097;
  const yoe = Math.floor(
    (doe - Math.floor(doe / 1460) + Math.floor(doe / 36524) - Math.floor(doe / 146096)) / 365,
  );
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

// ---- 5. スカラー組み込み関数 (約 55 関数) ----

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
      const padChar =
        zeroPad && !leftAlign && (spec === "f" || spec === "d" || spec === "i") ? "0" : " ";
      const pad = padChar.repeat(width - formatted.length);
      formatted = leftAlign ? formatted + pad : pad + formatted;
    }
    out += formatted;
  }
  return out;
}

/**
 * SQLite 組み込みスカラー関数を評価する。
 * 関数名は呼び出し前に ASCII 小文字化 (`asciiFold`) されていること。
 * `collation` は `nullif`・スカラー `min`/`max` で引数式から解決された照合順序を受け取る。
 */
export function evalScalarFunc(
  name: string,
  args: readonly SqlValue[],
  ctx: EvalContext = EMPTY_EVAL_CTX,
  collation: Collation = "BINARY",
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
      return compareValues(a, b, collation) === 0 ? null : a;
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
      const hasLen = args.length === 3;
      let p2 = hasLen ? Number(castToInt64(lenArg!)) : 0;

      const isBlob = v.tag === "blob";
      if (isBlob && v.value.byteLength === 0) return null;
      const total = isBlob ? v.value.byteLength : Array.from(castToTextValue(v)).length;
      const chars = isBlob ? null : Array.from(castToTextValue(v));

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
        if (hasLen && !negLen) {
          p2 -= 1;
          if (p2 < 0) p2 = 0;
        }
        startIdx = 0;
      }

      if (negLen) {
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
      // スカラー版の min(a, b, ...) / max(a, b, ...): いずれかが NULL なら NULL。
      // SQLite func.c の (cmp ^ mask) < 0 規則により、同値タイ時は min が後続採用 (cmp <= 0)、max が先頭維持 (cmp > 0)。
      if (args.length < 2) throw new SqlError(`wrong number of arguments to function ${name}()`);
      let best = args[0]!;
      if (best === null) return null;
      for (let i = 1; i < args.length; i++) {
        const cur = args[i]!;
        if (cur === null) return null;
        const cmp = compareValues(cur, best, collation);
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
