// SQLite 厳密 5 記憶クラス (NULL / INTEGER / REAL / TEXT / BLOB) と比較・照合順序・型親和性。
//
// 設計原則:
// - 実行時 SQLite WASM に依存せず、SQLite 3 の仕様 (Datatypes In SQLite Version 3) を
//   Pure TypeScript で厳密に再現する。
// - INTEGER は符号付き 64-bit BigInt [-2^63, 2^63 - 1] として保持し、2^53 超での丸めを許さない。
// - REAL は IEEE-754 float64 として保持する。NaN は SQLite と同じく常に NULL に正規化する。
// - TEXT は埋め込み NUL (\0) を含む任意の文字列を保持し、BINARY 比較は UTF-16 コード単位ではなく
//   厳密な UTF-8 バイト順 (memcmp 相当) で行う。

/** 符号付き 64-bit 整数の最小値 (-2^63)。 */
export const INT64_MIN = -9223372036854775808n;

/** 符号付き 64-bit 整数の最大値 (2^63 - 1)。 */
export const INT64_MAX = 9223372036854775807n;

/** float64 で厳密に表現できる 2^63 (9223372036854775808.0)。 */
const TWO_POW_63_FLOAT = 9223372036854775808.0;

/** float64 で厳密に表現できる -2^63 (-9223372036854775808.0)。 */
const NEG_TWO_POW_63_FLOAT = -9223372036854775808.0;

const utf8Encoder = new TextEncoder();

export type SqlNull = null;
export interface SqlInt {
  readonly tag: "int";
  readonly value: bigint;
}
export interface SqlReal {
  readonly tag: "real";
  readonly value: number;
}
export interface SqlText {
  readonly tag: "text";
  readonly value: string;
  /**
   * SQLite の JSON の印 (subtype)。JSON 関数の結果であることを、式の中で次の関数に伝える。
   * 値そのものではないので、比較・格納・重複の判定には使わない。導出表の列を越えるときに消える。
   */
  readonly json?: true;
}
export interface SqlBlob {
  readonly tag: "blob";
  readonly value: Uint8Array;
}

/** SQLite の 5 記憶クラスを表す判別可能共用体。 */
export type SqlValue = SqlNull | SqlInt | SqlReal | SqlText | SqlBlob;

/** 内部タグ名。 */
export type StorageClass = "null" | "int" | "real" | "text" | "blob";

/** SQLite の `typeof(x)` 関数が返す型名。 */
export type SqlTypeof = "null" | "integer" | "real" | "text" | "blob";

/** SQLite の組み込み照合順序。 */
export type Collation = "BINARY" | "NOCASE" | "RTRIM";

/** SQLite Section 3.1 の 5 種類の列親和性。 */
export type Affinity = "INTEGER" | "TEXT" | "BLOB" | "REAL" | "NUMERIC";

/** NULL 値を生成する。 */
export function sqlNull(): SqlNull {
  return null;
}

/** 符号付き 64-bit INTEGER 値を生成する。範囲外や非整数は RangeError を投げる。 */
export function sqlInt(value: bigint | number): SqlInt {
  let b: bigint;
  if (typeof value === "bigint") {
    b = value;
  } else {
    if (!Number.isInteger(value)) {
      throw new RangeError(`sqlInt requires an integer, got ${value}`);
    }
    b = BigInt(value);
  }
  if (b < INT64_MIN || b > INT64_MAX) {
    throw new RangeError(`sqlInt out of signed 64-bit range: ${b}`);
  }
  return { tag: "int", value: b };
}

/**
 * IEEE-754 float64 の REAL 値を生成する。
 * SQLite と同じく NaN は格納せず NULL に正規化する。-0.0 と ±Infinity はそのまま保持する。
 */
export function sqlReal(value: number): SqlReal | SqlNull {
  if (Number.isNaN(value)) return null;
  return { tag: "real", value };
}

/** UTF-8 TEXT 値を生成する (埋め込み NUL を保持する)。 */
export function sqlText(value: string): SqlText {
  return { tag: "text", value };
}

/** JSON の印の付いた TEXT 値を生成する。 */
export function sqlJsonText(value: string): SqlText {
  return { tag: "text", value, json: true };
}

/** BLOB 値を生成する。 */
export function sqlBlob(value: Uint8Array): SqlBlob {
  return { tag: "blob", value };
}

/** 値の内部記憶クラスを返す。 */
export function storageClassOf(v: SqlValue): StorageClass {
  return v === null ? "null" : v.tag;
}

/** SQLite の `typeof(v)` と同じ文字列を返す。 */
export function typeofValue(v: SqlValue): SqlTypeof {
  if (v === null) return "null";
  return v.tag === "int" ? "integer" : v.tag;
}

/**
 * SQLite の識別子照合および NOCASE で用いる ASCII 限定の小文字化 (A-Z -> a-z)。
 * JS の toLowerCase() は非 ASCII Unicode まで畳んでしまい SQLite と不一致になるため使わない。
 */
export function asciiFold(s: string): string {
  let out: string | null = null;
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    if (c >= 65 && c <= 90) {
      if (out === null) out = s.slice(0, i);
      out += String.fromCharCode(c + 32);
    } else if (out !== null) {
      out += s[i]!;
    }
  }
  return out ?? s;
}

/** ASCII 限定の大文字化 (a-z -> A-Z)。型名の親和性判定で使う。 */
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

/** RTRIM 照合順序向けに末尾の ASCII 空白 (0x20) のみを取り除く。 */
export function stripTrailingAsciiSpaces(s: string): string {
  let end = s.length;
  while (end > 0 && s.charCodeAt(end - 1) === 0x20) end--;
  return end === s.length ? s : s.slice(0, end);
}

/** 2 つのバイト列を符号なしバイト辞書順で比較する。 */
export function compareBytes(a: Uint8Array, b: Uint8Array): -1 | 0 | 1 {
  const n = Math.min(a.length, b.length);
  for (let i = 0; i < n; i++) {
    const ba = a[i]!;
    const bb = b[i]!;
    if (ba !== bb) return ba < bb ? -1 : 1;
  }
  if (a.length === b.length) return 0;
  return a.length < b.length ? -1 : 1;
}

/**
 * 2 つの文字列を SQLite の BINARY 照合順序 (= UTF-8 バイト列の memcmp) で比較する。
 * サロゲート (0xD800..0xDFFF) が出現するまでは配列確保なしで UTF-16 コード単位を直接比較し、
 * サロゲートが出た箇所から UTF-8 バイト列比較へ切り替えることで、補助面文字 (U+10000+) と
 * 私用領域 (U+E000..U+FFFF) の順序を SQLite と完全一致させる。
 */
export function compareTextBinary(a: string, b: string): -1 | 0 | 1 {
  const n = Math.min(a.length, b.length);
  for (let i = 0; i < n; i++) {
    const ca = a.charCodeAt(i);
    const cb = b.charCodeAt(i);
    if ((ca >= 0xd800 && ca <= 0xdfff) || (cb >= 0xd800 && cb <= 0xdfff)) {
      return compareBytes(utf8Encoder.encode(a.slice(i)), utf8Encoder.encode(b.slice(i)));
    }
    if (ca !== cb) return ca < cb ? -1 : 1;
  }
  if (a.length === b.length) return 0;
  return a.length < b.length ? -1 : 1;
}

/** 2 つの文字列を指定した SQLite 照合順序で比較する。 */
export function compareText(a: string, b: string, collation: Collation = "BINARY"): -1 | 0 | 1 {
  switch (collation) {
    case "BINARY":
      return compareTextBinary(a, b);
    case "NOCASE": {
      const n = Math.min(a.length, b.length);
      for (let i = 0; i < n; i++) {
        let ca = a.charCodeAt(i);
        let cb = b.charCodeAt(i);
        if ((ca >= 0xd800 && ca <= 0xdfff) || (cb >= 0xd800 && cb <= 0xdfff)) {
          return compareBytes(
            utf8Encoder.encode(asciiFold(a.slice(i))),
            utf8Encoder.encode(asciiFold(b.slice(i))),
          );
        }
        if (ca >= 65 && ca <= 90) ca += 32;
        if (cb >= 65 && cb <= 90) cb += 32;
        if (ca !== cb) return ca < cb ? -1 : 1;
      }
      if (a.length === b.length) return 0;
      return a.length < b.length ? -1 : 1;
    }
    case "RTRIM":
      return compareTextBinary(stripTrailingAsciiSpaces(a), stripTrailingAsciiSpaces(b));
  }
}

/**
 * 符号付き 64-bit 整数 i と IEEE-754 float64 r (非 NaN) を丸め誤差なしで厳密比較する。
 * SQLite の sqlite3IntFloatCompare と同等の全順序を与える:
 * - 9007199254740993n > 9007199254740992.0
 * - 9223372036854775807n < 9223372036854775808.0 (2^63)
 * - -9223372036854775808n == -9223372036854775808.0 (-2^63)
 */
export function compareIntReal(i: bigint, r: number): -1 | 0 | 1 {
  if (r >= TWO_POW_63_FLOAT) return -1;
  if (r < NEG_TWO_POW_63_FLOAT) return 1;
  // ここで -2^63 <= r < 2^63。Math.floor(r) は常に float64 で厳密な整数かつ int64 範囲内。
  const fl = Math.floor(r);
  const flBig = BigInt(fl);
  if (i < flBig) return -1;
  if (i > flBig) return 1;
  // i === floor(r)。r に小数部があれば i < r、なければ等しい (-0.0 === Math.floor(-0.0) も真)。
  return r === fl ? 0 : -1;
}

/** SQLite ソート順序における記憶クラスの順位 (NULL < 数値 < TEXT < BLOB)。 */
function sortClassRank(v: SqlValue): number {
  if (v === null) return 0;
  switch (v.tag) {
    case "int":
    case "real":
      return 1;
    case "text":
      return 2;
    case "blob":
      return 3;
  }
}

/**
 * 2 つの SqlValue を SQLite の全順序で比較する。
 * NULL < (INTEGER / REAL の統一数値順序) < TEXT < BLOB。
 * NaN が不正に渡された場合も SQLite 同様 NULL として扱う。
 */
export function compareValues(a: SqlValue, b: SqlValue, collation: Collation = "BINARY"): -1 | 0 | 1 {
  const na: SqlValue = a !== null && a.tag === "real" && Number.isNaN(a.value) ? null : a;
  const nb: SqlValue = b !== null && b.tag === "real" && Number.isNaN(b.value) ? null : b;

  const ra = sortClassRank(na);
  const rb = sortClassRank(nb);
  if (ra !== rb) return ra < rb ? -1 : 1;
  if (na === null || nb === null) return 0;

  if (na.tag === "int" && nb.tag === "int") {
    return na.value < nb.value ? -1 : na.value > nb.value ? 1 : 0;
  }
  if (na.tag === "real" && nb.tag === "real") {
    return na.value < nb.value ? -1 : na.value > nb.value ? 1 : 0;
  }
  if (na.tag === "int" && nb.tag === "real") {
    return compareIntReal(na.value, nb.value);
  }
  if (na.tag === "real" && nb.tag === "int") {
    return -compareIntReal(nb.value, na.value) as -1 | 0 | 1;
  }
  if (na.tag === "text" && nb.tag === "text") {
    return compareText(na.value, nb.value, collation);
  }
  if (na.tag === "blob" && nb.tag === "blob") {
    return compareBytes(na.value, nb.value);
  }
  return 0;
}

/**
 * SQLite Section 3.1 (Determination Of Column Affinity) に従い、
 * 宣言された型名から列親和性を決定する。
 */
export function columnAffinity(declaredType: string): Affinity {
  const upper = asciiUpper(declaredType);
  if (upper.includes("INT")) return "INTEGER";
  if (upper.includes("CHAR") || upper.includes("CLOB") || upper.includes("TEXT")) return "TEXT";
  if (upper === "" || upper.includes("BLOB")) return "BLOB";
  if (upper.includes("REAL") || upper.includes("FLOA") || upper.includes("DOUB")) return "REAL";
  return "NUMERIC";
}

/**
 * REAL 値を SQLite の `CAST(r AS TEXT)` / TEXT 親和性と同じ書式 (`%!.15g` 相当) で文字列化する。
 */
export function formatSqliteReal(r: number): string {
  if (r === Infinity) return "Inf";
  if (r === -Infinity) return "-Inf";
  if (r === 0) return "0.0";

  const neg = r < 0;
  const abs = neg ? -r : r;
  const expStr = abs.toExponential(14);
  const eIdx = expStr.indexOf("e");
  const mantRaw = expStr.slice(0, eIdx);
  const exp = Number(expStr.slice(eIdx + 1));
  const digits = mantRaw.replace(".", "");

  let end = digits.length;
  while (end > 1 && digits.charCodeAt(end - 1) === 48 /* '0' */) end--;
  const trimmed = digits.slice(0, end);

  let body: string;
  if (exp < -4 || exp >= 15) {
    const frac = trimmed.length === 1 ? "0" : trimmed.slice(1);
    const sign = exp >= 0 ? "+" : "-";
    const absExp = Math.abs(exp);
    const expPad = absExp < 10 ? `0${absExp}` : String(absExp);
    body = `${trimmed[0]}.${frac}e${sign}${expPad}`;
  } else if (exp >= 0) {
    const intLen = exp + 1;
    if (trimmed.length <= intLen) {
      body = `${trimmed}${"0".repeat(intLen - trimmed.length)}.0`;
    } else {
      body = `${trimmed.slice(0, intLen)}.${trimmed.slice(intLen)}`;
    }
  } else {
    body = `0.${"0".repeat(-exp - 1)}${trimmed}`;
  }
  return neg ? `-${body}` : body;
}

/** ASCII 空白文字 (SQLite の sqlite3Isspace: space, \t, \n, \v, \f, \r)。 */
function isAsciiSpace(code: number): boolean {
  return code === 0x20 || (code >= 0x09 && code <= 0x0d);
}

/** 文字列の両端から ASCII 空白のみを取り除く (非 ASCII 空白は残す)。 */
function trimAsciiSpace(s: string): string {
  let start = 0;
  let end = s.length;
  while (start < end && isAsciiSpace(s.charCodeAt(start))) start++;
  while (end > start && isAsciiSpace(s.charCodeAt(end - 1))) end--;
  return start === 0 && end === s.length ? s : s.slice(start, end);
}

const PURE_INT_RE = /^[+-]?[0-9]+$/;
const NUMERIC_REAL_RE = /^[+-]?(?:[0-9]+\.[0-9]*|\.[0-9]+|[0-9]+)(?:[eE][+-]?[0-9]+)?$/;

/**
 * SQLite の sqlite3VdbeIntegerAffinity と同一規則で REAL を INTEGER へ損失なく変換する。
 * SQLite は厳密不等式 `-2^63 < r < 2^63` を使うため、REAL の `-9223372036854775808.0` は
 * INTEGER へ変換されず REAL のまま残る点も一致させる。
 */
function realToIntIfLossless(r: number): SqlInt | SqlReal {
  if (Number.isFinite(r) && r > NEG_TWO_POW_63_FLOAT && r < TWO_POW_63_FLOAT && Math.trunc(r) === r) {
    return { tag: "int", value: BigInt(r) };
  }
  return { tag: "real", value: r };
}

/**
 * 文字列が SQLite の数値表記として完全に解釈できる場合のみ数値へ変換する (NUMERIC/INTEGER 親和性用)。
 * 解釈できない文字 (末尾のごみ・埋め込み NUL・16 進接頭辞・非 ASCII 空白等) が含まれれば null を返す。
 */
function parseSqliteNumericText(s: string): SqlInt | SqlReal | null {
  const trimmed = trimAsciiSpace(s);
  if (trimmed.length === 0) return null;

  if (PURE_INT_RE.test(trimmed)) {
    // 符号と先頭ゼロを除いて 20 桁以上なら必ず int64 を超えるため巨大な BigInt 生成を避ける。
    let p = trimmed.charCodeAt(0) === 43 || trimmed.charCodeAt(0) === 45 ? 1 : 0;
    while (p < trimmed.length && trimmed.charCodeAt(p) === 48) p++;
    if (trimmed.length - p <= 19) {
      const bi = BigInt(trimmed);
      if (bi >= INT64_MIN && bi <= INT64_MAX) {
        return { tag: "int", value: bi };
      }
    }
    // int64 を超える整数文字列は float64 に昇格する (さらに溢れれば ±Infinity)。
    return { tag: "real", value: Number(trimmed) };
  }

  if (NUMERIC_REAL_RE.test(trimmed)) {
    const num = Number(trimmed);
    if (Number.isNaN(num)) return null;
    return realToIntIfLossless(num);
  }

  return null;
}

/**
 * SQLite Section 3.4 (Type Affinity) に従い、値に列親和性を適用する。
 */
export function applyAffinity(v: SqlValue, affinity: Affinity): SqlValue {
  if (v === null) return null;
  if (v.tag === "real" && Number.isNaN(v.value)) return null;

  switch (affinity) {
    case "BLOB":
      return v;

    case "TEXT":
      if (v.tag === "int") return { tag: "text", value: v.value.toString() };
      if (v.tag === "real") return { tag: "text", value: formatSqliteReal(v.value) };
      return v;

    case "INTEGER":
    case "NUMERIC":
      if (v.tag === "int" || v.tag === "blob") return v;
      if (v.tag === "real") return realToIntIfLossless(v.value);
      // TEXT: 文字列全体が妥当な数値表記なら INTEGER または REAL に変換する。
      return parseSqliteNumericText(v.value) ?? v;

    case "REAL": {
      if (v.tag === "blob") return v;
      if (v.tag === "int") return { tag: "real", value: Number(v.value) };
      if (v.tag === "real") {
        // SQLite は REAL 親和性適用時に整数値 -0.0 を一度整数化して +0.0 へ正規化する。
        return { tag: "real", value: v.value === 0 ? 0.0 : v.value };
      }
      // TEXT: 数値表記なら REAL へ変換 (-0.0 は +0.0 に正規化)。
      const parsed = parseSqliteNumericText(v.value);
      if (parsed === null) return v;
      if (parsed.tag === "int") return { tag: "real", value: Number(parsed.value) };
      return { tag: "real", value: parsed.value === 0 ? 0.0 : parsed.value };
    }
  }
}

/** 並べ替えの 1 項の向き・照合・NULL の置き場所。 */
export interface SortKeySpec {
  readonly dir: "ASC" | "DESC";
  readonly collation: Collation;
  readonly nulls?: "FIRST" | "LAST";
}

/** 同期ソート比較: ORDER BY 指定 (ASC/DESC, collation, NULLS FIRST/LAST) で 2 キー配列を比較する。 */
export function compareOrderByKeys(
  a: readonly SqlValue[],
  b: readonly SqlValue[],
  orderBy: readonly SortKeySpec[],
): number {
  for (let i = 0; i < orderBy.length; i++) {
    const item = orderBy[i]!;
    const va = a[i] ?? null;
    const vb = b[i] ?? null;
    if (va === null && vb === null) continue;
    if (va === null || vb === null) {
      if (item.nulls === "FIRST") return va === null ? -1 : 1;
      if (item.nulls === "LAST") return va === null ? 1 : -1;
      // SQLite 既定: ASC では NULL 先頭、DESC では NULL 末尾
      const cmpNull = va === null ? -1 : 1;
      return item.dir === "DESC" ? -cmpNull : cmpNull;
    }
    const cmp = compareValues(va, vb, item.collation);
    if (cmp !== 0) return item.dir === "DESC" ? -cmp : cmp;
  }
  return 0;
}
