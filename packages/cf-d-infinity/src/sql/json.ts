// SQLite の JSON 関数と json_each / json_tree の、値の計算だけの実装。
//
// 設計: SQLite 3.45 以降の json.c と同じく、JSONB のバイト列をただ 1 つの内部表現にする。
//   文面 (JSON / JSON5) → JsonDoc.parse → JSONB → 参照・編集 → renderJson → 文面
// - JS の JSON.parse は使わない。2^53 を超える整数、数の綴り (`1.0`・`1e2`)、重複したキー、文字列のエスケープの綴りを失い、
//   JSON5 も読めず、json_error_position・json_valid のフラグ・json_each の id (JSONB の中の位置) も出せないからである。
// - 誤りの文言と、どの入力を誤りとするかも json.c に合わせる。食い違いは test/json-functions.test.ts が生成した式で見つける。
//
// JSON の印 (subtype):
// - SQLite は「この TEXT は JSON である」という印を値に付け、json_array などが、印のある引数を文字列ではなく要素として埋める。
// - ここでは SqlText.json がそれである。式の中では値と一緒に流れ、導出表の列を越えるときに消える (binder が消す)。

import { SqlError } from "../errors";
import {
  INT64_MAX,
  INT64_MIN,
  formatSqliteReal,
  sqlBlob,
  sqlInt,
  sqlJsonText,
  sqlReal,
  sqlText,
  type SqlValue,
} from "../value";

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: false, ignoreBOM: true });

// ---- JSONB の要素の種類 (下位 4 bit) ----

const T_NULL = 0;
const T_TRUE = 1;
const T_FALSE = 2;
const T_INT = 3;
const T_INT5 = 4;
const T_FLOAT = 5;
const T_FLOAT5 = 6;
const T_TEXT = 7;
const T_TEXTJ = 8;
const T_TEXT5 = 9;
const T_TEXTRAW = 10;
const T_ARRAY = 11;
const T_OBJECT = 12;

const TYPE_NAMES = [
  "null", "true", "false", "integer", "integer", "real", "real", "text", "text", "text", "text", "array", "object",
] as const;

const MAX_DEPTH = 1000;

/** 編集の種類。INS 以上は、無い経路を作る。 */
type EditMode = 0 | 1 | 2 | 3 | 4;
const EDIT_NONE = 0;
const EDIT_DEL = 1;
const EDIT_REPL = 2;
const EDIT_INS = 3;
const EDIT_SET = 4;

const LOOKUP_ERROR = -1;
const LOOKUP_NOTFOUND = -2;
const LOOKUP_PATHERROR = -3;

const malformed = (): SqlError => new SqlError("malformed JSON");

/** C の `%Q` と同じ引用。NUL で切れるのも同じである。 */
function badPath(path: string): SqlError {
  const nul = path.indexOf("\0");
  const p = nul < 0 ? path : path.slice(0, nul);
  return new SqlError(`bad JSON path: '${p.replaceAll("'", "''")}'`);
}

// ---- バイトの分類 ----

const isDigit = (c: number): boolean => c >= 48 && c <= 57;
const isXDigit = (c: number): boolean => isDigit(c) || (c >= 65 && c <= 70) || (c >= 97 && c <= 102);
const isAlpha = (c: number): boolean => (c >= 65 && c <= 90) || (c >= 97 && c <= 122);
const isAlnum = (c: number): boolean => isDigit(c) || isAlpha(c);
/** 文字列の中に、そのまま置けるバイト (制御文字・`"`・`'`・`\` 以外)。 */
const isOk = (c: number): boolean => c > 0x1f && c !== 0x22 && c !== 0x27 && c !== 0x5c;
const isSpace = (c: number): boolean => c === 0x20 || c === 0x09 || c === 0x0a || c === 0x0d;
const hexVal = (c: number): number => (c + 9 * (1 & (c >> 6))) & 0xf;
const hex4 = (z: Uint8Array, i: number): number =>
  (hexVal(z[i]!) << 12) | (hexVal(z[i + 1]!) << 8) | (hexVal(z[i + 2]!) << 4) | hexVal(z[i + 3]!);
const is2Hex = (z: Uint8Array, i: number): boolean => isXDigit(z[i]!) && isXDigit(z[i + 1]!);
const is4Hex = (z: Uint8Array, i: number): boolean => is2Hex(z, i) && is2Hex(z, i + 2);
/** JSON5 の引用符のないキーの、先頭の文字と続きの文字。 */
const isId1 = (c: number): boolean => isAlpha(c) || c === 0x5f || c === 0x24 || c >= 0x80;
const isId2 = (c: number): boolean => isId1(c) || isDigit(c);

/** C の文字列と同じく、終わりの先を読むと 0 が返る写しを作る。読み手は、終わりから高々 8 バイト先までしか見ない。 */
function zeroTerminated(bytes: Uint8Array): Uint8Array {
  const out = new Uint8Array(bytes.length + 16);
  out.set(bytes);
  return out;
}

function matchesNoCase(z: Uint8Array, i: number, lower: string): boolean {
  for (let k = 0; k < lower.length; k++) {
    const c = z[i + k]!;
    if ((c >= 65 && c <= 90 ? c + 32 : c) !== lower.charCodeAt(k)) return false;
  }
  return true;
}

function matches(z: Uint8Array, i: number, word: string): boolean {
  for (let k = 0; k < word.length; k++) if (z[i + k] !== word.charCodeAt(k)) return false;
  return true;
}

/** JSON5 の空白と注釈のバイト数。 */
function json5Whitespace(z: Uint8Array, at: number): number {
  let n = at;
  for (;;) {
    switch (z[n]) {
      case 0x09:
      case 0x0a:
      case 0x0b:
      case 0x0c:
      case 0x0d:
      case 0x20:
        n++;
        continue;
      case 0x2f: {
        if (z[n + 1] === 0x2a && z[n + 2] !== 0) {
          let j = n + 3;
          for (; z[j] !== 0x2f || z[j - 1] !== 0x2a; j++) if (!z[j]) return n - at;
          n = j + 1;
          continue;
        }
        if (z[n + 1] === 0x2f) {
          let j = n + 2;
          for (; z[j]; j++) {
            const c = z[j]!;
            if (c === 0x0a || c === 0x0d) break;
            if (c === 0xe2 && z[j + 1] === 0x80 && (z[j + 2] === 0xa8 || z[j + 2] === 0xa9)) {
              j += 2;
              break;
            }
          }
          n = j;
          if (z[n]) n++;
          continue;
        }
        return n - at;
      }
      case 0xc2:
        if (z[n + 1] !== 0xa0) return n - at;
        n += 2;
        continue;
      case 0xe1:
        if (z[n + 1] !== 0x9a || z[n + 2] !== 0x80) return n - at;
        n += 3;
        continue;
      case 0xe2: {
        const c = z[n + 2]!;
        const space =
          z[n + 1] === 0x80
            ? c >= 0x80 && (c <= 0x8a || c === 0xa8 || c === 0xa9 || c === 0xaf)
            : z[n + 1] === 0x81 && c === 0x9f;
        if (!space) return n - at;
        n += 3;
        continue;
      }
      case 0xe3:
        if (z[n + 1] !== 0x80 || z[n + 2] !== 0x80) return n - at;
        n += 3;
        continue;
      case 0xef:
        if (z[n + 1] !== 0xbb || z[n + 2] !== 0xbf) return n - at;
        n += 3;
        continue;
      default:
        return n - at;
    }
  }
}

/** JSON5 が数の代わりに許す名前。NaN の類は null になる。 */
const NAN_INF_NAMES = [
  { name: "inf", float: true },
  { name: "infinity", float: true },
  { name: "nan", float: false },
  { name: "qnan", float: false },
  { name: "snan", float: false },
] as const;

const INF_BYTES = encoder.encode("9e999");
const NEG_INF_BYTES = encoder.encode("-9e999");
const EMPTY_BYTES = new Uint8Array(0);

// ---- JSONB のバイト列 ----

/**
 * JSONB のバイト列と、その上の構文解析・編集。json.c の JsonParse に当たる。
 * `a` は容量で、使っているのは先頭の `n` バイトである。
 */
class JsonDoc {
  a: Uint8Array;
  n: number;
  /** a を書き換えてよいか。false なら、最初の編集で写しを作る。 */
  private owned: boolean;
  /** JSON5 だけの書き方が 1 つでもあった。 */
  nonStandard = false;
  /** 構文の誤りの位置 (入力のバイト)。 */
  errAt = 0;
  private depth = 0;
  /** この編集で増えたバイト数。外側の配列・オブジェクトの大きさを、戻りながら直すのに使う。 */
  delta = 0;
  edit: EditMode = EDIT_NONE;
  ins: Uint8Array = EMPTY_BYTES;
  /** 直前の lookup が見つけた値のキーの位置 (なければ 0)。 */
  label = 0;

  constructor(bytes: Uint8Array = EMPTY_BYTES, used = bytes.length, owned = false) {
    this.a = bytes;
    this.n = used;
    this.owned = owned;
  }

  bytes(): Uint8Array {
    return this.a.slice(0, this.n);
  }

  editableCopy(): JsonDoc {
    const d = new JsonDoc(this.bytes(), this.n, true);
    d.nonStandard = this.nonStandard;
    return d;
  }

  private reserve(size: number): void {
    if (this.owned && size <= this.a.length) return;
    const next = new Uint8Array(Math.max(size, this.a.length * 2, 64));
    next.set(this.a.subarray(0, this.n));
    this.a = next;
    this.owned = true;
  }

  // ---- 要素の見出し ----

  /** 位置 i の要素の [見出しの長さ, 中身の長さ]。範囲からはみ出せば見出しの長さは 0。 */
  size(i: number): readonly [number, number] {
    const [h, sz] = this.rawSize(i);
    if (h === 0) return [0, 0];
    if (i + h > this.n) return [0, 0];
    const end = i + sz + h;
    if (end > this.n && end > this.n - this.delta) return [0, 0];
    return [h, sz];
  }

  private rawSize(i: number): readonly [number, number] {
    const a = this.a;
    const x = a[i]! >> 4;
    if (x <= 11) return [1, x];
    if (x === 12) return [2, a[i + 1]!];
    if (x === 13) return [3, (a[i + 1]! << 8) | a[i + 2]!];
    if (x === 14) return [5, a[i + 1]! * 0x1000000 + ((a[i + 2]! << 16) | (a[i + 3]! << 8) | a[i + 4]!)];
    if (a[i + 1] || a[i + 2] || a[i + 3] || a[i + 4]) return [0, 0];
    return [9, a[i + 5]! * 0x1000000 + ((a[i + 6]! << 16) | (a[i + 7]! << 8) | a[i + 8]!)];
  }

  type(i: number): number {
    return i < this.a.length ? this.a[i]! & 0x0f : T_NULL;
  }

  append(type: number, size: number, payload?: Uint8Array): void {
    this.reserve(this.n + 9 + (payload ? size : 0));
    const a = this.a;
    let n = this.n;
    if (size <= 11) {
      a[n++] = type | (size << 4);
    } else if (size <= 0xff) {
      a[n++] = type | 0xc0;
      a[n++] = size;
    } else if (size <= 0xffff) {
      a[n++] = type | 0xd0;
      a[n++] = size >> 8;
      a[n++] = size;
    } else {
      a[n++] = type | 0xe0;
      a[n++] = size >>> 24;
      a[n++] = size >> 16;
      a[n++] = size >> 8;
      a[n++] = size;
    }
    if (payload) {
      a.set(payload.length === size ? payload : payload.subarray(0, size), n);
      n += size;
    }
    this.n = n;
  }

  /** 位置 i の要素の、中身の長さの記述を size に直す。見出しが伸び縮みした分だけ後ろを動かし、その差を返す。 */
  private setSize(i: number, size: number): number {
    const x = this.a[i]! >> 4;
    const extra = x <= 11 ? 0 : x === 12 ? 1 : x === 13 ? 2 : x === 14 ? 4 : 8;
    const needed = size <= 11 ? 0 : size <= 0xff ? 1 : size <= 0xffff ? 2 : 4;
    const d = needed - extra;
    if (d !== 0) {
      this.reserve(this.n + Math.max(d, 0));
      this.a.copyWithin(i + 1 + needed, i + 1 + extra, this.n);
      this.n += d;
    }
    const a = this.a;
    const t = a[i]! & 0x0f;
    if (needed === 0) a[i] = t | (size << 4);
    else {
      a[i] = t | (needed === 1 ? 0xc0 : needed === 2 ? 0xd0 : 0xe0);
      let s = size;
      for (let k = needed; k > 0; k--) {
        a[i + k] = s & 0xff;
        s = Math.floor(s / 256);
      }
    }
    return d;
  }

  // ---- 文面 → JSONB ----

  /** 全体が 1 つの JSON (JSON5 を含む) なら読んで true。z は zeroTerminated の結果。 */
  parse(z: Uint8Array, len: number): boolean {
    let i = this.parseValue(z, len, 0);
    if (i <= 0) return false;
    while (isSpace(z[i]!)) i++;
    if (z[i]) {
      i += json5Whitespace(z, i);
      if (z[i]) return false;
      this.nonStandard = true;
    }
    return true;
  }

  private fail(at: number): -1 {
    this.errAt = at;
    return -1;
  }

  /**
   * 位置 i から値を 1 つ読み、後ろに足す。次の位置を返す。
   * 値の代わりに区切りがあれば負の数: `}` -2、`]` -3、`,` -4、`:` -5 (位置は errAt)。終わりなら 0、誤りは -1。
   */
  parseValue(z: Uint8Array, len: number, start: number): number {
    let i = start;
    for (;;) {
      const c = z[i]!;
      switch (c) {
        case 0x7b:
          return this.parseObject(z, len, i);
        case 0x5b:
          return this.parseArray(z, len, i);
        case 0x27:
        case 0x22:
          return this.parseString(z, i);
        case 0x74:
          if (matches(z, i, "true") && !isAlnum(z[i + 4]!)) {
            this.append(T_TRUE, 0);
            return i + 4;
          }
          return this.fail(i);
        case 0x66:
          if (matches(z, i, "false") && !isAlnum(z[i + 5]!)) {
            this.append(T_FALSE, 0);
            return i + 5;
          }
          return this.fail(i);
        case 0x2b:
        case 0x2d:
        case 0x2e:
        case 0x30:
        case 0x31:
        case 0x32:
        case 0x33:
        case 0x34:
        case 0x35:
        case 0x36:
        case 0x37:
        case 0x38:
        case 0x39:
          return this.parseNumber(z, i);
        case 0x7d:
          this.errAt = i;
          return -2;
        case 0x5d:
          this.errAt = i;
          return -3;
        case 0x2c:
          this.errAt = i;
          return -4;
        case 0x3a:
          this.errAt = i;
          return -5;
        case 0:
          return 0;
        case 0x09:
        case 0x0a:
        case 0x0d:
        case 0x20:
          do i++;
          while (isSpace(z[i]!));
          continue;
        case 0x0b:
        case 0x0c:
        case 0x2f:
        case 0xc2:
        case 0xe1:
        case 0xe2:
        case 0xe3:
        case 0xef: {
          const w = json5Whitespace(z, i);
          if (w === 0) return this.fail(i);
          i += w;
          this.nonStandard = true;
          continue;
        }
        default: {
          if (matches(z, i, "null") && !isAlnum(z[i + 4]!)) {
            this.append(T_NULL, 0);
            return i + 4;
          }
          for (const k of NAN_INF_NAMES) {
            if (!matchesNoCase(z, i, k.name) || isAlnum(z[i + k.name.length]!)) continue;
            if (k.float) this.append(T_FLOAT, INF_BYTES.length, INF_BYTES);
            else this.append(T_NULL, 0);
            this.nonStandard = true;
            return i + k.name.length;
          }
          return this.fail(i);
        }
      }
    }
  }

  private parseObject(z: Uint8Array, len: number, i: number): number {
    const at = this.n;
    this.append(T_OBJECT, len - i);
    if (++this.depth > MAX_DEPTH) return this.fail(i);
    const bodyAt = this.n;
    let j = i + 1;
    for (; ; j++) {
      const keyAt = this.n;
      let x = this.parseValue(z, len, j);
      if (x <= 0) {
        if (x === -2) {
          j = this.errAt;
          if (this.n !== bodyAt) this.nonStandard = true;
          break;
        }
        // 引用符のないキー (JSON5)。
        j += json5Whitespace(z, j);
        const escape = (k: number): boolean => z[k] === 0x5c && z[k + 1] === 0x75 && is4Hex(z, k + 2);
        if (!isId1(z[j]!) && !escape(j)) {
          if (x !== -1) this.errAt = j;
          return -1;
        }
        let type = escape(j) ? T_TEXTJ : T_TEXT;
        let k = j + 1;
        for (;;) {
          if (isId2(z[k]!) && json5Whitespace(z, k) === 0) k++;
          else if (escape(k)) {
            type = T_TEXTJ;
            k++;
          } else break;
        }
        this.append(type, k - j, z.subarray(j, k));
        this.nonStandard = true;
        x = k;
      }
      const t = this.type(keyAt);
      if (t < T_TEXT || t > T_TEXTRAW) return this.fail(j);
      j = x;
      if (z[j] === 0x3a) j++;
      else {
        let k = j;
        while (isSpace(z[k]!)) k++;
        if (z[k] === 0x3a) j = k + 1;
        else {
          j = k;
          x = this.parseValue(z, len, j);
          if (x !== -5) {
            if (x !== -1) this.errAt = j;
            return -1;
          }
          j = this.errAt + 1;
        }
      }
      x = this.parseValue(z, len, j);
      if (x <= 0) {
        if (x !== -1) this.errAt = j;
        return -1;
      }
      const next = this.separator(z, len, x, 0x7d, -2);
      if (next === "error") return -1;
      j = this.sepAt;
      if (next === "end") break;
    }
    this.setSize(at, this.n - bodyAt);
    this.depth--;
    return j + 1;
  }

  private parseArray(z: Uint8Array, len: number, i: number): number {
    const at = this.n;
    this.append(T_ARRAY, len - i);
    const bodyAt = this.n;
    if (++this.depth > MAX_DEPTH) return this.fail(i);
    let j = i + 1;
    for (; ; j++) {
      const x = this.parseValue(z, len, j);
      if (x <= 0) {
        if (x === -3) {
          j = this.errAt;
          if (this.n !== bodyAt) this.nonStandard = true;
          break;
        }
        if (x !== -1) this.errAt = j;
        return -1;
      }
      const next = this.separator(z, len, x, 0x5d, -3);
      if (next === "error") return -1;
      j = this.sepAt;
      if (next === "end") break;
    }
    this.setSize(at, this.n - bodyAt);
    this.depth--;
    return j + 1;
  }

  /** separator が見つけた区切りの位置。 */
  private sepAt = 0;

  /** 要素の後ろの `,` か閉じ括弧を読む。JSON5 の空白と注釈が挟まる場合だけ parseValue に頼る。 */
  private separator(z: Uint8Array, len: number, from: number, close: number, closeCode: number): "next" | "end" | "error" {
    let j = from;
    while (isSpace(z[j]!)) j++;
    this.sepAt = j;
    if (z[j] === 0x2c) return "next";
    if (z[j] === close) return "end";
    const x = this.parseValue(z, len, j);
    if (x === -4 || x === closeCode) {
      this.sepAt = this.errAt;
      return x === -4 ? "next" : "end";
    }
    this.errAt = j;
    return "error";
  }

  private parseString(z: Uint8Array, i: number): number {
    const delim = z[i]!;
    if (delim === 0x27) this.nonStandard = true;
    let type = T_TEXT;
    let j = i + 1;
    for (;;) {
      while (isOk(z[j]!)) j++;
      let c = z[j]!;
      if (c === delim) break;
      if (c === 0x5c) {
        c = z[++j]!;
        if (
          c === 0x22 || c === 0x5c || c === 0x2f || c === 0x62 || c === 0x66 || c === 0x6e || c === 0x72 || c === 0x74 ||
          (c === 0x75 && is4Hex(z, j + 1))
        ) {
          if (type === T_TEXT) type = T_TEXTJ;
        } else if (
          c === 0x27 || c === 0x76 || c === 0x0a ||
          (c === 0x30 && !isDigit(z[j + 1]!)) ||
          (c === 0xe2 && z[j + 1] === 0x80 && (z[j + 2] === 0xa8 || z[j + 2] === 0xa9)) ||
          (c === 0x78 && is2Hex(z, j + 1))
        ) {
          type = T_TEXT5;
          this.nonStandard = true;
        } else if (c === 0x0d) {
          if (z[j + 1] === 0x0a) j++;
          type = T_TEXT5;
          this.nonStandard = true;
        } else return this.fail(j);
      } else if (c <= 0x1f) {
        if (c === 0) return this.fail(j);
        type = T_TEXT5;
        this.nonStandard = true;
      } else if (c === 0x22) {
        type = T_TEXT5;
      }
      j++;
    }
    this.append(type, j - 1 - i, z.subarray(i + 1, j));
    return j + 1;
  }

  private parseNumber(z: Uint8Array, i: number): number {
    // bit 0: JSON5 だけの書き方、bit 1: 小数。T_INT に足すと種類になる。
    let t = 0;
    let j: number;
    const finish = (end: number): number => {
      const from = z[i] === 0x2b ? i + 1 : i;
      this.append(T_INT + t, end - from, z.subarray(from, end));
      return end;
    };
    const c0 = z[i]!;
    if (c0 === 0x2e) {
      if (!isDigit(z[i + 1]!)) return this.fail(i);
      this.nonStandard = true;
      t = 3;
    } else {
      if (c0 === 0x2b) this.nonStandard = true;
      if (c0 === 0x30) {
        if ((z[i + 1] === 0x78 || z[i + 1] === 0x58) && isXDigit(z[i + 2]!)) {
          this.nonStandard = true;
          t = 1;
          for (j = i + 3; isXDigit(z[j]!); j++);
          return finish(j);
        }
        if (isDigit(z[i + 1]!)) return this.fail(i + 1);
      } else if (c0 < 0x30) {
        if (!isDigit(z[i + 1]!)) {
          if (matchesNoCase(z, i + 1, "inf")) {
            this.nonStandard = true;
            const inf = c0 === 0x2d ? NEG_INF_BYTES : INF_BYTES;
            this.append(T_FLOAT, inf.length, inf);
            return i + (matchesNoCase(z, i + 4, "inity") ? 9 : 4);
          }
          if (z[i + 1] !== 0x2e) return this.fail(i);
          this.nonStandard = true;
          t |= 1;
        } else if (z[i + 1] === 0x30) {
          if (isDigit(z[i + 2]!)) return this.fail(i + 1);
          if ((z[i + 2] === 0x78 || z[i + 2] === 0x58) && isXDigit(z[i + 3]!)) {
            this.nonStandard = true;
            t |= 1;
            for (j = i + 4; isXDigit(z[j]!); j++);
            return finish(j);
          }
        }
      }
    }
    let seenE = false;
    /** 直前が数字でない `.` で終わるとき。`5.` は JSON5 として許す。 */
    const danglingDot = (at: number): boolean => {
      if (z[at - 1]! >= 0x30) return true;
      if (z[at - 1] === 0x2e && at - 2 >= i && isDigit(z[at - 2]!)) {
        this.nonStandard = true;
        t |= 1;
        return true;
      }
      return false;
    };
    for (j = i + 1; ; j++) {
      let c = z[j]!;
      if (isDigit(c)) continue;
      if (c === 0x2e) {
        if (t & 2) return this.fail(j);
        t |= 2;
        continue;
      }
      if (c === 0x65 || c === 0x45) {
        if (!danglingDot(j)) return this.fail(j);
        if (seenE) return this.fail(j);
        t |= 2;
        seenE = true;
        c = z[j + 1]!;
        if (c === 0x2b || c === 0x2d) {
          j++;
          c = z[j + 1]!;
        }
        if (!isDigit(c)) return this.fail(j);
        continue;
      }
      break;
    }
    if (!danglingDot(j)) return this.fail(j);
    return finish(j);
  }

  // ---- 経路の参照と編集 ----

  arrayCount(root: number): number {
    let [h, sz] = this.size(root);
    const end = root + h + sz;
    let k = 0;
    for (let i = root + h; h > 0 && i < end; i += h + sz, k++) [h, sz] = this.size(i);
    return k;
  }

  /** 中身を編集した配列・オブジェクトの大きさを直す。 */
  adjustSize(root: number): void {
    const sz = this.rawSize(root)[1] + this.delta;
    this.delta += this.setSize(root, sz);
  }

  /** [at, at+del) を bytes に置き換える。数だけ渡せば、その長さの隙間を空ける。 */
  splice(at: number, del: number, bytes: Uint8Array | number): void {
    const insLen = typeof bytes === "number" ? bytes : bytes.length;
    const d = insLen - del;
    if (d < 0 && d >= -8 && typeof bytes !== "number" && bytes.length > 0) {
      this.reserve(this.n);
      if (overwriteInPlace(this.a, at, bytes, -d)) return;
    }
    this.reserve(this.n + Math.max(d, 0));
    if (d !== 0) {
      this.a.copyWithin(at + insLen, at + del, this.n);
      this.n += d;
      this.delta += d;
    }
    if (typeof bytes !== "number") this.a.set(bytes, at);
  }

  /**
   * 経路 path (zeroTerminated) の位置 p から先を、位置 root の要素からたどる。見つけた要素の位置か、負の LOOKUP_*。
   * edit が立っていれば、行き着いた先で消す・置き換える・作る。
   */
  lookup(root: number, path: Uint8Array, p: number, labelAt: number): number {
    if (path[p] === 0) {
      if (this.edit !== EDIT_NONE) {
        const [h, sz] = this.size(root);
        if (this.edit === EDIT_DEL) {
          const from = labelAt > 0 ? labelAt : root;
          this.splice(from, h + sz + (root - from), 0);
          root = from;
        } else if (this.edit !== EDIT_INS) this.splice(root, h + sz, this.ins);
      }
      this.label = labelAt;
      return root;
    }
    if (path[p] === 0x2e) return this.lookupKey(root, path, p + 1);
    if (path[p] === 0x5b) return this.lookupIndex(root, path, p);
    return LOOKUP_PATHERROR;
  }

  private lookupKey(root: number, path: Uint8Array, p: number): number {
    let key: Uint8Array;
    let rawKey = true;
    let next: number;
    if (path[p] === 0x22) {
      let i = p + 1;
      for (; path[i] && path[i] !== 0x22; i++) if (path[i] === 0x5c && path[i + 1] !== 0) i++;
      if (!path[i]) return LOOKUP_PATHERROR;
      key = path.subarray(p + 1, i);
      rawKey = !key.includes(0x5c);
      next = i + 1;
    } else {
      let i = p;
      for (; path[i] && path[i] !== 0x2e && path[i] !== 0x5b; i++);
      if (i === p) return LOOKUP_PATHERROR;
      key = path.subarray(p, i);
      next = i;
    }
    if (this.type(root) !== T_OBJECT) return LOOKUP_NOTFOUND;
    let [h, sz] = this.size(root);
    let j = root + h;
    const end = j + sz;
    while (j < end) {
      const lt = this.type(j);
      if (lt < T_TEXT || lt > T_TEXTRAW) return LOOKUP_ERROR;
      [h, sz] = this.size(j);
      if (h === 0) return LOOKUP_ERROR;
      const v = j + h + sz;
      if (v >= end) return LOOKUP_ERROR;
      if (labelEquals(key, rawKey, this.a.subarray(j + h, v), isRawText(lt))) {
        if (this.type(v) > T_OBJECT) return LOOKUP_ERROR;
        const [vh, vs] = this.size(v);
        if (vh === 0 || v + vh + vs > end) return LOOKUP_ERROR;
        const rc = this.lookup(v, path, next, j);
        if (this.delta) this.adjustSize(root);
        return rc;
      }
      if (this.type(v) > T_OBJECT) return LOOKUP_ERROR;
      [h, sz] = this.size(v);
      if (h === 0) return LOOKUP_ERROR;
      j = v + h + sz;
    }
    if (j > end) return LOOKUP_ERROR;
    if (this.edit < EDIT_INS) return LOOKUP_NOTFOUND;
    const [rc, value] = this.newValue(path, next);
    if (rc >= 0) {
      const label = new JsonDoc();
      label.append(rawKey ? T_TEXTRAW : T_TEXT5, key.length, key);
      this.splice(j, 0, label.n + value.length);
      this.a.set(label.a.subarray(0, label.n), j);
      this.a.set(value, j + label.n);
      this.adjustSize(root);
    }
    return rc;
  }

  private lookupIndex(root: number, path: Uint8Array, p: number): number {
    if (this.type(root) !== T_ARRAY) return LOOKUP_NOTFOUND;
    let [h, sz] = this.size(root);
    let k = 0;
    let i = p + 1;
    for (; isDigit(path[i]!); i++) k = (k * 10 + path[i]! - 48) % 0x100000000;
    if (i === p + 1 || path[i] !== 0x5d) {
      if (path[p + 1] !== 0x23) return LOOKUP_PATHERROR;
      k = this.arrayCount(root);
      i = p + 2;
      if (path[i] === 0x2d && isDigit(path[i + 1]!)) {
        let nn = 0;
        for (i++; isDigit(path[i]!); i++) nn = (nn * 10 + path[i]! - 48) % 0x100000000;
        if (nn > k) return LOOKUP_NOTFOUND;
        k -= nn;
      }
      if (path[i] !== 0x5d) return LOOKUP_PATHERROR;
    }
    let j = root + h;
    const end = j + sz;
    while (j < end) {
      if (k === 0) {
        const rc = this.lookup(j, path, i + 1, 0);
        if (this.delta) this.adjustSize(root);
        return rc;
      }
      k--;
      [h, sz] = this.size(j);
      if (h === 0) return LOOKUP_ERROR;
      j += h + sz;
    }
    if (j > end) return LOOKUP_ERROR;
    if (k > 0 || this.edit < EDIT_INS) return LOOKUP_NOTFOUND;
    const [rc, value] = this.newValue(path, i + 1);
    if (rc >= 0) this.splice(j, 0, value);
    if (this.delta) this.adjustSize(root);
    return rc;
  }

  /** 経路の残りのために作る値。残りがなければ ins、あれば空の配列かオブジェクトの中に作る。 */
  private newValue(path: Uint8Array, p: number): readonly [number, Uint8Array] {
    if (path[p] === 0) return [0, this.ins];
    const sub = new JsonDoc(Uint8Array.of(path[p] === 0x2e ? T_OBJECT : T_ARRAY));
    sub.edit = this.edit;
    sub.ins = this.ins;
    const rc = sub.lookup(0, path, p, 0);
    return [rc, sub.bytes()];
  }

  // ---- 検査 ----

  /** 位置 i から end までが正しい JSONB なら 0。誤りがあれば、その位置 + 1。 */
  validate(i: number, end: number, depth: number): number {
    if (depth > MAX_DEPTH) return i + 1;
    const [h, sz] = this.size(i);
    if (h === 0 || i + h + sz !== end) return i + 1;
    const z = this.a;
    const t = z[i]! & 0x0f;
    let j = i + h;
    const k = j + sz;
    switch (t) {
      case T_NULL:
      case T_TRUE:
      case T_FALSE:
        return h + sz === 1 ? 0 : i + 1;
      case T_INT:
        if (sz < 1) return i + 1;
        if (z[j] === 0x2d) {
          j++;
          if (sz < 2) return i + 1;
        }
        for (; j < k; j++) if (!isDigit(z[j]!)) return j + 1;
        return 0;
      case T_INT5:
        if (sz < 3) return i + 1;
        if (z[j] === 0x2d) {
          if (sz < 4) return i + 1;
          j++;
        }
        if (z[j] !== 0x30) return i + 1;
        if (z[j + 1] !== 0x78 && z[j + 1] !== 0x58) return j + 2;
        for (j += 2; j < k; j++) if (!isXDigit(z[j]!)) return j + 1;
        return 0;
      case T_FLOAT:
      case T_FLOAT5: {
        let seen = 0;
        if (sz < 2) return i + 1;
        if (z[j] === 0x2d) {
          j++;
          if (sz < 3) return i + 1;
        }
        if (z[j] === 0x2e) {
          if (t === T_FLOAT || !isDigit(z[j + 1]!)) return j + 1;
          j += 2;
          seen = 1;
        } else if (z[j] === 0x30 && t === T_FLOAT) {
          if (j + 3 > k) return j + 1;
          if (z[j + 1] !== 0x2e && z[j + 1] !== 0x65 && z[j + 1] !== 0x45) return j + 1;
          j++;
        }
        for (; j < k; j++) {
          const c = z[j]!;
          if (isDigit(c)) continue;
          if (c === 0x2e) {
            if (seen > 0) return j + 1;
            if (t === T_FLOAT && (j === k - 1 || !isDigit(z[j + 1]!))) return j + 1;
            seen = 1;
            continue;
          }
          if (c === 0x65 || c === 0x45) {
            if (seen === 2 || j === k - 1) return j + 1;
            if (z[j + 1] === 0x2b || z[j + 1] === 0x2d) {
              j++;
              if (j === k - 1) return j + 1;
            }
            seen = 2;
            continue;
          }
          return j + 1;
        }
        return seen === 0 ? i + 1 : 0;
      }
      case T_TEXT:
        for (; j < k; j++) if (!isOk(z[j]!) && z[j] !== 0x27) return j + 1;
        return 0;
      case T_TEXTJ:
      case T_TEXT5:
        for (; j < k; j++) {
          const c = z[j]!;
          if (isOk(c) || c === 0x27) continue;
          if (c !== 0x5c) {
            if (t === T_TEXTJ) return j + 1;
            continue;
          }
          if (j + 1 >= k) return j + 1;
          const e = z[j + 1]!;
          // `"\/bfnrt` (C の strchr なので NUL も当たる)。
          if (e === 0 || e === 0x22 || e === 0x5c || e === 0x2f || e === 0x62 || e === 0x66 || e === 0x6e || e === 0x72 || e === 0x74) {
            j++;
          } else if (e === 0x75) {
            if (j + 5 >= k || !is4Hex(z, j + 2)) return j + 1;
            j++;
          } else if (t !== T_TEXT5) {
            return j + 1;
          } else {
            const u = unescapeOne(z, j, k);
            if (u.char === INVALID_CHAR) return j + 1;
            j += u.size - 1;
          }
        }
        return 0;
      case T_TEXTRAW:
        return 0;
      case T_ARRAY:
      case T_OBJECT: {
        let count = 0;
        while (j < k) {
          const [ch, cs] = this.size(j);
          if (ch === 0 || j + ch + cs > k) return j + 1;
          if (t === T_OBJECT && (count & 1) === 0 && !isTextType(z[j]! & 0x0f)) return j + 1;
          const sub = this.validate(j, j + ch + cs, depth + 1);
          if (sub) return sub;
          count++;
          j += ch + cs;
        }
        return t === T_OBJECT && (count & 1) !== 0 ? j + 1 : 0;
      }
      default:
        return i + 1;
    }
  }
}

const isTextType = (t: number): boolean => t >= T_TEXT && t <= T_TEXTRAW;
/** エスケープを含まない綴りの文字列か。 */
const isRawText = (t: number): boolean => t === T_TEXT || t === T_TEXTRAW;

/**
 * 縮む置き換えを、見出しを長く書くことで、後ろを動かさずに済ませる (jsonBlobOverwrite)。
 * 速さだけの工夫だが、jsonb_* の返すバイト列に出るので合わせる。できなければ false。
 */
function overwriteInPlace(out: Uint8Array, at: number, ins: Uint8Array, d: number): boolean {
  if ((ins[0]! & 0x0f) <= 2) return false;
  const x = ins[0]! >> 4;
  let header: number;
  if (x <= 11) {
    if (((1 << d) & 0x116) === 0) return false;
    header = 1;
  } else if (x === 12) {
    if (((1 << d) & 0x8a) === 0) return false;
    header = 2;
  } else if (x === 13) {
    if (d !== 2 && d !== 6) return false;
    header = 3;
  } else if (x === 14) {
    if (d !== 4) return false;
    header = 5;
  } else return false;
  const width = d + header;
  const marks: Record<number, number> = { 2: 0xc0, 3: 0xd0, 5: 0xe0, 9: 0xf0 };
  out[at] = (ins[0]! & 0x0f) | marks[width]!;
  out.set(ins.subarray(header), at + width);
  let size = ins.length - header;
  for (let i = width - 1; i >= 1; i--) {
    out[at + i] = size & 0xff;
    size = Math.floor(size / 256);
  }
  return true;
}

// ---- 文字列のエスケープ ----

const INVALID_CHAR = 0x99999;

/** sqlite3Utf8ReadLimited。[文字, バイト数]。 */
function readUtf8(z: Uint8Array, i: number, end: number): readonly [number, number] {
  let c = z[i]!;
  let k = 1;
  if (c >= 0xc0) {
    c = c < 0xe0 ? c & 0x1f : c < 0xf0 ? c & 0x0f : c < 0xf8 ? c & 0x07 : c < 0xfc ? c & 0x03 : c < 0xfe ? c & 0x01 : 0;
    const max = Math.min(end - i, 4);
    for (; k < max && (z[i + k]! & 0xc0) === 0x80; k++) c = (c << 6) + (z[i + k]! & 0x3f);
  }
  return [c >>> 0, k];
}

/** 行をつなぐ `\` + 改行 (JSON5) が続くバイト数。 */
function lineContinuations(z: Uint8Array, at: number, end: number): number {
  let i = at;
  while (i + 1 < end) {
    if (z[i] !== 0x5c) break;
    if (z[i + 1] === 0x0a) i += 2;
    else if (z[i + 1] === 0x0d) i += i + 2 < end && z[i + 2] === 0x0a ? 3 : 2;
    else if (z[i + 1] === 0xe2 && i + 3 < end && z[i + 2] === 0x80 && (z[i + 3] === 0xa8 || z[i + 3] === 0xa9)) i += 4;
    else break;
  }
  return i - at;
}

/** 位置 i の `\` から始まるエスケープを 1 つ読む。 */
function unescapeOne(z: Uint8Array, i: number, end: number): { readonly char: number; readonly size: number } {
  const n = end - i;
  if (n < 2) return { char: INVALID_CHAR, size: n };
  switch (z[i + 1]) {
    case 0x75: {
      if (n < 6) return { char: INVALID_CHAR, size: n };
      const v = hex4(z, i + 2);
      if ((v & 0xfc00) === 0xd800 && n >= 12 && z[i + 6] === 0x5c && z[i + 7] === 0x75) {
        const lo = hex4(z, i + 8);
        if ((lo & 0xfc00) === 0xdc00) return { char: ((v & 0x3ff) << 10) + (lo & 0x3ff) + 0x10000, size: 12 };
      }
      return { char: v, size: 6 };
    }
    case 0x62:
      return { char: 0x08, size: 2 };
    case 0x66:
      return { char: 0x0c, size: 2 };
    case 0x6e:
      return { char: 0x0a, size: 2 };
    case 0x72:
      return { char: 0x0d, size: 2 };
    case 0x74:
      return { char: 0x09, size: 2 };
    case 0x76:
      return { char: 0x0b, size: 2 };
    case 0x30:
      return { char: n > 2 && isDigit(z[i + 2]!) ? INVALID_CHAR : 0, size: 2 };
    case 0x27:
    case 0x22:
    case 0x2f:
    case 0x5c:
      return { char: z[i + 1]!, size: 2 };
    case 0x78:
      if (n < 4) return { char: INVALID_CHAR, size: n };
      return { char: (hexVal(z[i + 2]!) << 4) | hexVal(z[i + 3]!), size: 4 };
    case 0xe2:
    case 0x0d:
    case 0x0a: {
      const skip = lineContinuations(z, i, end);
      if (skip === 0) return { char: INVALID_CHAR, size: n };
      if (skip === n) return { char: 0, size: n };
      if (z[i + skip] === 0x5c) {
        const u = unescapeOne(z, i + skip, end);
        return { char: u.char, size: skip + u.size };
      }
      const [c, k] = readUtf8(z, i + skip, end);
      return { char: c, size: skip + k };
    }
    default:
      return { char: INVALID_CHAR, size: 2 };
  }
}

/** 綴りの違う 2 つのキー (片方だけがエスケープを含む、など) が同じ文字列か。 */
function labelEquals(l: Uint8Array, rawL: boolean, r: Uint8Array, rawR: boolean): boolean {
  if (rawL && rawR) {
    if (l.length !== r.length) return false;
    for (let i = 0; i < l.length; i++) if (l[i] !== r[i]) return false;
    return true;
  }
  let i = 0;
  let j = 0;
  const next = (z: Uint8Array, at: number, raw: boolean): readonly [number, number] => {
    if (at >= z.length) return [0, at];
    if (!raw && z[at] === 0x5c) {
      const u = unescapeOne(z, at, z.length);
      return [u.char, at + u.size];
    }
    const [c, k] = readUtf8(z, at, z.length);
    return [c, at + k];
  };
  for (;;) {
    let a: number;
    let b: number;
    [a, i] = next(l, i, rawL);
    [b, j] = next(r, j, rawR);
    if (a !== b) return false;
    if (a === 0) return true;
  }
}

/** エスケープを解いた文字列。 */
function unescapeText(z: Uint8Array, from: number, end: number): string {
  // 解くと必ず短くなるか同じ長さなので、元の長さで足りる。
  const out = new Uint8Array(end - from);
  let o = 0;
  for (let i = from; i < end; ) {
    const c = z[i]!;
    if (c !== 0x5c) {
      out[o++] = c;
      i++;
      continue;
    }
    const { char: v, size } = unescapeOne(z, i, end);
    i += size;
    if (v <= 0x7f) out[o++] = v;
    else if (v <= 0x7ff) {
      out[o++] = 0xc0 | (v >> 6);
      out[o++] = 0x80 | (v & 0x3f);
    } else if (v < 0x10000) {
      out[o++] = 0xe0 | (v >> 12);
      out[o++] = 0x80 | ((v >> 6) & 0x3f);
      out[o++] = 0x80 | (v & 0x3f);
    } else if (v !== INVALID_CHAR) {
      out[o++] = 0xf0 | (v >> 18);
      out[o++] = 0x80 | ((v >> 12) & 0x3f);
      out[o++] = 0x80 | ((v >> 6) & 0x3f);
      out[o++] = 0x80 | (v & 0x3f);
    }
  }
  return decoder.decode(out.subarray(0, o));
}

const CONTROL_ESCAPES: Record<number, string> = { 8: "\\b", 9: "\\t", 10: "\\n", 12: "\\f", 13: "\\r" };

function escapeControl(c: number): string {
  return CONTROL_ESCAPES[c] ?? `\\u00${c < 16 ? "0" : "1"}${(c & 15).toString(16)}`;
}

/** 文字列を JSON の文字列の綴りにする。 */
export function quoteJsonString(s: string): string {
  // eslint-disable-next-line no-control-regex
  return `"${s.replace(/[\u0000-\u001f"\\]/g, (c) => (c === '"' || c === "\\" ? `\\${c}` : escapeControl(c.charCodeAt(0))))}"`;
}

// ---- JSONB → 文面 ----

/** 位置 i の要素の文面を out に足し、次の位置を返す。 */
function renderInto(doc: JsonDoc, i: number, out: string[]): number {
  const [h, sz] = doc.size(i);
  if (h === 0) throw malformed();
  const from = i + h;
  const end = from + sz;
  const z = doc.a;
  switch (z[i]! & 0x0f) {
    case T_NULL:
      out.push("null");
      return i + 1;
    case T_TRUE:
      out.push("true");
      return i + 1;
    case T_FALSE:
      out.push("false");
      return i + 1;
    case T_INT:
    case T_FLOAT:
      if (sz === 0) throw malformed();
      out.push(decoder.decode(z.subarray(from, end)));
      break;
    case T_INT5: {
      if (sz === 0) throw malformed();
      let k = from + 2;
      if (z[from] === 0x2d) {
        out.push("-");
        k++;
      } else if (z[from] === 0x2b) k++;
      let u = 0n;
      let overflow = false;
      for (; k < end; k++) {
        if (!isXDigit(z[k]!)) throw malformed();
        if (u >> 60n !== 0n) overflow = true;
        else u = u * 16n + BigInt(hexVal(z[k]!));
      }
      out.push(overflow ? "9.0e999" : u.toString());
      break;
    }
    case T_FLOAT5: {
      if (sz === 0) throw malformed();
      let s = "";
      let k = from;
      if (z[k] === 0x2d) {
        s = "-";
        k++;
      }
      if (z[k] === 0x2e) s += "0";
      for (; k < end; k++) {
        s += String.fromCharCode(z[k]!);
        if (z[k] === 0x2e && (k + 1 === end || !isDigit(z[k + 1]!))) s += "0";
      }
      out.push(s);
      break;
    }
    case T_TEXT:
    case T_TEXTJ:
      out.push('"', decoder.decode(z.subarray(from, end)), '"');
      break;
    case T_TEXT5:
      out.push('"', renderText5(z, from, end), '"');
      break;
    case T_TEXTRAW:
      out.push(quoteJsonString(decoder.decode(z.subarray(from, end))));
      break;
    case T_ARRAY: {
      out.push("[");
      let j = from;
      while (j < end) {
        if (j > from) out.push(",");
        j = renderInto(doc, j, out);
      }
      if (j > end) throw malformed();
      out.push("]");
      break;
    }
    case T_OBJECT: {
      out.push("{");
      let j = from;
      let x = 0;
      while (j < end) {
        if (x > 0) out.push(x & 1 ? ":" : ",");
        j = renderInto(doc, j, out);
        x++;
      }
      if (x & 1 || j > end) throw malformed();
      out.push("}");
      break;
    }
    default:
      throw malformed();
  }
  return end;
}

/** JSON5 の綴りの文字列の中身を、標準の JSON の綴りに直す。 */
function renderText5(z: Uint8Array, from: number, end: number): string {
  let s = "";
  let i = from;
  while (i < end) {
    let k = i;
    while (k < end && (isOk(z[k]!) || z[k] === 0x27)) k++;
    if (k > i) {
      s += decoder.decode(z.subarray(i, k));
      i = k;
      continue;
    }
    const c = z[i]!;
    if (c === 0x22) {
      s += '\\"';
      i++;
      continue;
    }
    if (c <= 0x1f) {
      s += escapeControl(c);
      i++;
      continue;
    }
    if (end - i < 2) throw malformed();
    switch (z[i + 1]) {
      case 0x27:
        s += "'";
        break;
      case 0x76:
        s += "\\u000b";
        break;
      case 0x78:
        if (end - i < 4) throw malformed();
        s += `\\u00${String.fromCharCode(z[i + 2]!, z[i + 3]!)}`;
        i += 2;
        break;
      case 0x30:
        s += "\\u0000";
        break;
      case 0x0d:
        if (end - i > 2 && z[i + 2] === 0x0a) i++;
        break;
      case 0x0a:
        break;
      case 0xe2:
        if (end - i < 4 || z[i + 2] !== 0x80 || (z[i + 3] !== 0xa8 && z[i + 3] !== 0xa9)) throw malformed();
        i += 2;
        break;
      default:
        s += `\\${String.fromCharCode(z[i + 1]!)}`;
    }
    i += 2;
  }
  return s;
}

function renderJson(doc: JsonDoc, i = 0): string {
  const out: string[] = [];
  renderInto(doc, i, out);
  return out.join("");
}

function renderPretty(doc: JsonDoc, i: number, indent: string, level: number, out: string[]): number {
  const [h, sz] = doc.size(i);
  if (h === 0) throw malformed();
  const t = doc.type(i);
  if (t !== T_ARRAY && t !== T_OBJECT) return renderInto(doc, i, out);
  let j = i + h;
  const end = j + sz;
  out.push(t === T_ARRAY ? "[" : "{");
  if (j < end) {
    out.push("\n");
    for (;;) {
      out.push(indent.repeat(level + 1));
      if (t === T_OBJECT) {
        j = renderInto(doc, j, out);
        if (j > end) throw malformed();
        out.push(": ");
      }
      j = renderPretty(doc, j, indent, level + 1, out);
      if (j >= end) break;
      out.push(",\n");
    }
    out.push("\n", indent.repeat(level));
  }
  out.push(t === T_ARRAY ? "]" : "}");
  return end;
}

// ---- SQL の値との行き来 ----

/** 値の文面 (SQLite の sqlite3_value_text)。 */
function valueText(v: Exclude<SqlValue, null>): string {
  switch (v.tag) {
    case "text":
      return v.value;
    case "int":
      return v.value.toString();
    case "real":
      return formatSqliteReal(v.value);
    case "blob":
      return decoder.decode(v.value);
  }
}

/** BLOB が JSONB に見えるか (jsonArgIsJsonb)。小さいものは中まで調べ、大きいものは外側の大きさだけを見る。 */
function asJsonb(v: SqlValue): JsonDoc | null {
  if (v === null || v.tag !== "blob" || v.value.length === 0) return null;
  const doc = new JsonDoc(v.value);
  const c = v.value[0]!;
  if ((c & 0x0f) > T_OBJECT) return null;
  const [h, sz] = doc.size(0);
  if (h === 0 || h + sz !== doc.n) return null;
  if ((c & 0x0f) <= T_FALSE && sz !== 0) return null;
  if (sz <= 7 && (c === 0x7b || c === 0x5b || isDigit(c)) && doc.validate(0, doc.n, 1) !== 0) return null;
  return doc;
}

/**
 * 直前に読んだ文面の JSONB。1 行の中で同じ列を何度も引く式 (`json_extract(d,'$.a'), json_extract(d,'$.b')`) が、
 * そのたびに全体を読み直さないためのもの。SQLite も 4 つ覚える。大きな文面は、覚えるだけで場所を取るので覚えない。
 */
const parseCache: { readonly text: string; readonly doc: JsonDoc }[] = [];
const PARSE_CACHE_ENTRIES = 4;
const PARSE_CACHE_MAX_CHARS = 256 * 1024;

function parseText(text: string): JsonDoc | null {
  for (const e of parseCache) if (e.text === text) return e.doc;
  const doc = parseBytes(encoder.encode(text));
  if (doc && text.length <= PARSE_CACHE_MAX_CHARS) {
    if (parseCache.length >= PARSE_CACHE_ENTRIES) parseCache.shift();
    parseCache.push({ text, doc });
  }
  return doc;
}

function parseBytes(bytes: Uint8Array): JsonDoc | null {
  const doc = new JsonDoc();
  return doc.parse(zeroTerminated(bytes), bytes.length) ? doc : null;
}

/** JSON を受け取る引数。JSON でなければ null。NULL は呼び手が先に除く。 */
function tryJsonArg(v: Exclude<SqlValue, null>): JsonDoc | null {
  if (v.tag === "blob") return asJsonb(v) ?? parseBytes(v.value);
  return parseText(valueText(v));
}

function jsonArg(v: Exclude<SqlValue, null>): JsonDoc {
  const doc = tryJsonArg(v);
  if (!doc) throw malformed();
  return doc;
}

/** 値を JSON の文面にする。印のある TEXT はそのまま、ほかの TEXT は文字列として引用する。 */
export function jsonTextOf(v: SqlValue): string {
  if (v === null) return "null";
  switch (v.tag) {
    case "int":
      return v.value.toString();
    case "real":
      if (v.value === Infinity) return "9.0e+999";
      if (v.value === -Infinity) return "-9.0e+999";
      return formatSqliteReal(v.value);
    case "text":
      return v.json ? v.value : quoteJsonString(v.value);
    case "blob": {
      const doc = asJsonb(v);
      if (!doc) throw new SqlError("JSON cannot hold BLOB values");
      return renderJson(doc);
    }
  }
}

/** json_set などが埋める値の JSONB。 */
function jsonbOf(v: SqlValue): Uint8Array {
  const doc = new JsonDoc();
  if (v === null) return Uint8Array.of(T_NULL);
  switch (v.tag) {
    case "blob": {
      const b = asJsonb(v);
      if (!b) throw new SqlError("JSON cannot hold BLOB values");
      return b.bytes();
    }
    case "text": {
      if (v.json) {
        const parsed = parseText(v.value);
        if (!parsed) throw malformed();
        return parsed.bytes();
      }
      const b = encoder.encode(v.value);
      doc.append(T_TEXTRAW, b.length, b);
      return doc.bytes();
    }
    case "real": {
      const b =
        v.value === Infinity ? INF_BYTES : v.value === -Infinity ? NEG_INF_BYTES : encoder.encode(formatSqliteReal(v.value));
      doc.append(T_FLOAT, b.length, b);
      return doc.bytes();
    }
    case "int": {
      const b = encoder.encode(v.value.toString());
      doc.append(T_INT, b.length, b);
      return doc.bytes();
    }
  }
}

/** 組み立てた JSON の文面を、関数の結果にする。jsonb_* は JSONB に直す (誤りがあっても、読めたところまでで返すのは SQLite と同じ)。 */
export function jsonTextResult(text: string, blob: boolean): SqlValue {
  if (!blob) return sqlJsonText(text);
  const bytes = encoder.encode(text);
  const doc = new JsonDoc();
  doc.parseValue(zeroTerminated(bytes), bytes.length, 0);
  return sqlBlob(doc.bytes());
}

function docResult(doc: JsonDoc, blob: boolean): SqlValue {
  if (blob) return sqlBlob(doc.bytes());
  doc.delta = 0;
  return sqlJsonText(renderJson(doc));
}

/** 位置 i の要素を SQL の値にする。配列とオブジェクトは、印の付いた JSON の文面か、JSONB になる。 */
function elementToSql(doc: JsonDoc, i: number, blob: boolean): SqlValue {
  const [h, sz] = doc.size(i);
  if (h === 0) throw malformed();
  const from = i + h;
  const end = from + sz;
  const t = doc.type(i);
  switch (t) {
    case T_NULL:
    case T_TRUE:
    case T_FALSE:
      if (sz) throw malformed();
      return t === T_NULL ? null : sqlInt(t === T_TRUE ? 1n : 0n);
    case T_INT:
    case T_INT5: {
      const s = decoder.decode(doc.a.subarray(from, end));
      const neg = s.startsWith("-");
      const digits = neg ? s.slice(1) : s;
      if (/^0[xX][0-9a-fA-F]*$/.test(digits)) {
        const hex = digits.slice(2).replace(/^0+/, "");
        if (hex.length > 16) throw malformed();
        const u = hex === "" ? 0n : BigInt(`0x${hex}`);
        if (u > INT64_MAX) return sqlReal(neg ? -Number(u) : Number(u));
        return sqlInt(neg ? -u : u);
      }
      if (!/^[0-9]+$/.test(digits)) throw malformed();
      const u = neg ? -BigInt(digits) : BigInt(digits);
      return u >= INT64_MIN && u <= INT64_MAX ? sqlInt(u) : sqlReal(Number(s));
    }
    case T_FLOAT:
    case T_FLOAT5: {
      const s = decoder.decode(doc.a.subarray(from, end));
      if (!/^[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$/.test(s)) throw malformed();
      return sqlReal(Number(s));
    }
    case T_TEXT:
    case T_TEXTRAW:
      return sqlText(decoder.decode(doc.a.subarray(from, end)));
    case T_TEXTJ:
    case T_TEXT5:
      return sqlText(unescapeText(doc.a, from, end));
    case T_ARRAY:
    case T_OBJECT:
      return blob ? sqlBlob(doc.a.slice(i, end)) : sqlJsonText(renderJson(new JsonDoc(doc.a.subarray(i, end))));
    default:
      throw malformed();
  }
}

// ---- 経路 ----

const cString = (s: string): string => {
  const nul = s.indexOf("\0");
  return nul < 0 ? s : s.slice(0, nul);
};

/** `$` で始まる経路をたどる。無ければ null。 */
function find(doc: JsonDoc, path: string): number | null {
  if (!path.startsWith("$")) throw badPath(path);
  return found(doc.lookup(0, zeroTerminated(encoder.encode(cString(path))), 1, 0), path);
}

function found(rc: number, path: string): number | null {
  if (rc >= 0) return rc;
  if (rc === LOOKUP_NOTFOUND) return null;
  throw rc === LOOKUP_ERROR ? malformed() : badPath(path);
}

/** `->` と `->>` の右辺。`$` で始まらないものは、番号かキーの名前として読む。 */
function findAbbreviated(doc: JsonDoc, v: Exclude<SqlValue, null>): number | null {
  const path = cString(valueText(v));
  if (path.startsWith("$")) return find(doc, path);
  let full: string;
  if (v.tag === "int") full = path.startsWith("-") ? `[#${path}]` : `[${path}]`;
  else if (/^[0-9A-Za-z_]*$/.test(path)) full = `.${path}`;
  else if (path.startsWith("[") && encoder.encode(path).length >= 3 && path.endsWith("]")) full = path;
  else full = `."${path}"`;
  return found(doc.lookup(0, zeroTerminated(encoder.encode(full)), 0, 0), path);
}

// ---- 関数 ----

export function evalJsonArrow(op: "->" | "->>", lv: SqlValue, rv: SqlValue): SqlValue {
  if (lv === null) return null;
  const doc = jsonArg(lv);
  if (rv === null) return null;
  const at = findAbbreviated(doc, rv);
  if (at === null) return null;
  if (op === "->") return sqlJsonText(renderJson(doc, at));
  return withoutSubtype(elementToSql(doc, at, false));
}

/** 印を外す関数。導出表の境に置く (json-subtype.ts)。binder の関数表にないので、利用者は書けない。 */
export const PLAIN_TEXT_FUNC = "$plain_text";

/** 値から JSON の印を外す。 */
export function withoutSubtype(v: SqlValue): SqlValue {
  return v !== null && v.tag === "text" && v.json ? sqlText(v.value) : v;
}

function jsonExtract(args: readonly SqlValue[], blob: boolean): SqlValue {
  if (args.length < 2 || args[0] === null) return null;
  const doc = jsonArg(args[0]!);
  const parts: string[] = [];
  for (const p of args.slice(1)) {
    if (p === null) return null;
    const at = find(doc, valueText(p));
    if (args.length === 2) return at === null ? null : elementToSql(doc, at, blob);
    parts.push(at === null ? "null" : renderJson(doc, at));
  }
  return jsonTextResult(`[${parts.join(",")}]`, blob);
}

function jsonEdit(name: string, mode: EditMode, args: readonly SqlValue[], blob: boolean): SqlValue {
  if (args.length < 1) return null;
  if ((args.length & 1) === 0) throw new SqlError(`json_${name}() needs an odd number of arguments`);
  if (args[0] === null) return null;
  const doc = jsonArg(args[0]!).editableCopy();
  for (let i = 1; i < args.length; i += 2) {
    const p = args[i]!;
    if (p === null) continue;
    const path = cString(valueText(p));
    if (!path.startsWith("$")) throw badPath(path);
    const value = jsonbOf(args[i + 1]!);
    if (path.length === 1) {
      if (mode === EDIT_REPL || mode === EDIT_SET) doc.splice(0, doc.n, value);
      continue;
    }
    doc.edit = mode;
    doc.ins = value;
    doc.delta = 0;
    find(doc, path);
  }
  return docResult(doc, blob);
}

function jsonRemove(args: readonly SqlValue[], blob: boolean): SqlValue {
  if (args.length < 1 || args[0] === null) return null;
  let doc = jsonArg(args[0]!);
  if (args.length > 1) doc = doc.editableCopy();
  for (const p of args.slice(1)) {
    if (p === null) return null;
    const path = cString(valueText(p));
    if (!path.startsWith("$")) throw badPath(path);
    if (path.length === 1) return null;
    doc.edit = EDIT_DEL;
    doc.delta = 0;
    find(doc, path);
  }
  return docResult(doc, blob);
}

/** RFC 7396 の MergePatch を、target の位置 ti の要素にその場で当てる (jsonMergePatch)。 */
function mergePatch(target: JsonDoc, ti: number, patch: JsonDoc, pi: number): void {
  if (patch.type(pi) !== T_OBJECT) {
    const [ph, ps] = patch.size(pi);
    const [th, ts] = target.size(ti);
    target.splice(ti, th + ts, patch.a.slice(pi, pi + ph + ps));
    return;
  }
  if (target.type(ti) !== T_OBJECT) {
    const [th, ts] = target.size(ti);
    target.splice(ti + th, ts, 0);
    target.a[ti] = (target.a[ti]! & 0xf0) | T_OBJECT;
  }
  const [ph, ps] = patch.size(pi);
  if (ph === 0) throw malformed();
  let pc = pi + ph;
  const pEnd = pc + ps;
  const [th, ts] = target.size(ti);
  if (th === 0) throw malformed();
  const tStart = ti + th;
  const tEndBefore = tStart + ts;
  while (pc < pEnd) {
    const pLabel = pc;
    const plt = patch.type(pLabel);
    if (!isTextType(plt)) throw malformed();
    const [plh, pls] = patch.size(pLabel);
    const pValue = pLabel + plh + pls;
    if (plh === 0 || pValue >= pEnd) throw malformed();
    const [pvh, pvs] = patch.size(pValue);
    pc = pValue + pvh + pvs;
    if (pvh === 0 || pc > pEnd) throw malformed();
    const key = patch.a.subarray(pLabel + plh, pValue);

    let tc = tStart;
    const tEnd = tEndBefore + target.delta;
    let tValue = 0;
    let tNext = 0;
    while (tc < tEnd) {
      const tlt = target.type(tc);
      if (!isTextType(tlt)) throw malformed();
      const [tlh, tls] = target.size(tc);
      tValue = tc + tlh + tls;
      if (tlh === 0 || tValue >= tEnd) throw malformed();
      const [tvh, tvs] = target.size(tValue);
      tNext = tValue + tvh + tvs;
      if (tvh === 0 || tNext > tEnd) throw malformed();
      if (labelEquals(key, isRawText(plt), target.a.subarray(tc + tlh, tValue), isRawText(tlt))) break;
      tc = tNext;
    }
    const nested = (at: number): void => {
      const saved = target.delta;
      target.delta = 0;
      mergePatch(target, at, patch, pValue);
      target.delta += saved;
    };
    const vt = patch.type(pValue);
    if (tc < tEnd) {
      if (vt === T_NULL) target.splice(tc, tNext - tc, 0);
      else nested(tValue);
    } else if (vt !== T_NULL) {
      if (vt !== T_OBJECT) target.splice(tEnd, 0, patch.a.slice(pLabel, pc));
      else {
        // 差し込む側のオブジェクトの中の null も消えるので、null を置いてから当てる。
        const label = new Uint8Array(pValue - pLabel + 1);
        label.set(patch.a.subarray(pLabel, pValue));
        target.splice(tEnd, 0, label);
        nested(tEnd + label.length - 1);
      }
    }
  }
  if (target.delta) target.adjustSize(ti);
}

function jsonPatch(args: readonly SqlValue[], blob: boolean): SqlValue {
  if (args[0] === null) return null;
  const target = jsonArg(args[0]!).editableCopy();
  if (args[1] === null) return null;
  const patch = jsonArg(args[1]!);
  mergePatch(target, 0, patch, 0);
  return docResult(target, blob);
}

function jsonObject(args: readonly SqlValue[], blob: boolean): SqlValue {
  if (args.length & 1) throw new SqlError("json_object() requires an even number of arguments");
  // 値の誤りより、キーの誤りが先に出る。
  const labels = args.filter((_, i) => i % 2 === 0).map((k) => {
    if (k === null || k.tag !== "text") throw new SqlError("json_object() labels must be TEXT");
    return k.value;
  });
  const parts: string[] = [];
  for (let i = 0; i < args.length; i += 2) {
    parts.push(`${quoteJsonString(labels[i / 2]!)}:${jsonTextOf(args[i + 1]!)}`);
  }
  return jsonTextResult(`{${parts.join(",")}}`, blob);
}

function jsonValid(args: readonly SqlValue[], toInt64: (v: Exclude<SqlValue, null>) => bigint): SqlValue {
  let flags = 1;
  if (args.length === 2) {
    const f = args[1] === null ? 0n : toInt64(args[1]!);
    if (f < 1n || f > 15n) throw new SqlError("FLAGS parameter to json_valid() must be between 1 and 15");
    flags = Number(f);
  }
  const v = args[0]!;
  if (v === null) return null;
  const b = asJsonb(v);
  if (b) return sqlInt(flags & 4 || (flags & 8 && b.validate(0, b.n, 1) === 0) ? 1n : 0n);
  if ((flags & 3) === 0) return sqlInt(0n);
  const doc = tryJsonArg(v);
  return sqlInt(doc && (flags & 2 || !doc.nonStandard) ? 1n : 0n);
}

function jsonErrorPosition(v: SqlValue): SqlValue {
  if (v === null) return null;
  const b = asJsonb(v);
  if (b) return sqlInt(BigInt(b.validate(0, b.n, 1)));
  const bytes = v.tag === "blob" ? v.value : encoder.encode(valueText(v));
  const z = zeroTerminated(bytes);
  const doc = new JsonDoc();
  if (doc.parse(z, bytes.length)) return sqlInt(0n);
  let pos = 1;
  for (let k = 0; k < doc.errAt; k++) if ((z[k]! & 0xc0) !== 0x80) pos++;
  return sqlInt(BigInt(pos));
}

/** 引数の数。[最小, 最大]。 */
const ARITY: Record<string, readonly [number, number]> = {
  json: [1, 1],
  json_array: [0, Infinity],
  json_array_length: [1, 2],
  json_error_position: [1, 1],
  json_extract: [0, Infinity],
  json_insert: [0, Infinity],
  json_object: [0, Infinity],
  json_patch: [2, 2],
  json_pretty: [1, 2],
  json_quote: [1, 1],
  json_remove: [0, Infinity],
  json_replace: [0, Infinity],
  json_set: [0, Infinity],
  json_type: [1, 2],
  json_valid: [1, 2],
  jsonb: [1, 1],
  jsonb_array: [0, Infinity],
  jsonb_extract: [0, Infinity],
  jsonb_insert: [0, Infinity],
  jsonb_object: [0, Infinity],
  jsonb_patch: [2, 2],
  jsonb_remove: [0, Infinity],
  jsonb_replace: [0, Infinity],
  jsonb_set: [0, Infinity],
};

export const JSON_SCALAR_FUNCS: readonly string[] = Object.keys(ARITY);
export const jsonFuncArity = (name: string): readonly [number, number] | undefined => ARITY[name];

/** 印の付いた TEXT を返し得る関数 (SQLite の SQLITE_RESULT_SUBTYPE)。 */
export const JSON_SUBTYPE_FUNCS: ReadonlySet<string> = new Set([
  "json", "json_array", "json_extract", "json_insert", "json_object", "json_patch", "json_quote", "json_remove",
  "json_replace", "json_set", "json_group_array", "json_group_object",
]);

export function evalJsonFunc(
  name: string,
  args: readonly SqlValue[],
  toInt64: (v: Exclude<SqlValue, null>) => bigint,
): SqlValue {
  const blob = name.startsWith("jsonb");
  const base = blob ? `json${name.slice(5)}` : name;
  switch (base) {
    case "json":
    case "json_remove":
      return jsonRemove(args, blob);
    case "json_array":
      return jsonTextResult(`[${args.map(jsonTextOf).join(",")}]`, blob);
    case "json_object":
      return jsonObject(args, blob);
    case "json_quote":
      return sqlJsonText(jsonTextOf(args[0]!));
    case "json_extract":
      return jsonExtract(args, blob);
    case "json_set":
      return jsonEdit("set", EDIT_SET, args, blob);
    case "json_insert":
      return jsonEdit("insert", EDIT_INS, args, blob);
    case "json_replace":
      return jsonEdit("replace", EDIT_REPL, args, blob);
    case "json_patch":
      return jsonPatch(args, blob);
    case "json_array_length": {
      if (args[0] === null) return null;
      const doc = jsonArg(args[0]!);
      if (args.length === 2 && args[1] === null) return null;
      const at = args.length === 2 ? find(doc, valueText(args[1]!)) : 0;
      if (at === null) return null;
      return sqlInt(doc.type(at) === T_ARRAY ? doc.arrayCount(at) : 0);
    }
    case "json_type": {
      if (args[0] === null) return null;
      const doc = jsonArg(args[0]!);
      if (args.length === 2 && args[1] === null) return null;
      const at = args.length === 2 ? find(doc, valueText(args[1]!)) : 0;
      return at === null ? null : sqlText(TYPE_NAMES[doc.type(at)] ?? "");
    }
    case "json_pretty": {
      if (args[0] === null) return null;
      const doc = jsonArg(args[0]!);
      const ind = args[1];
      const out: string[] = [];
      renderPretty(doc, 0, ind === undefined || ind === null ? "    " : cString(valueText(ind)), 0, out);
      return sqlText(out.join(""));
    }
    case "json_valid":
      return jsonValid(args, toInt64);
    case "json_error_position":
      return jsonErrorPosition(args[0]!);
    default:
      throw new SqlError(`no such function: ${name}`);
  }
}

// ---- json_each / json_tree ----

/** 表の列。後ろの 2 つは隠れた列 (`*` に出ない) で、引数そのものである。 */
export const JSON_EACH_COLUMNS = [
  "key", "value", "type", "atom", "id", "parent", "fullkey", "path", "json", "root",
] as const;
export const JSON_EACH_VISIBLE_COLUMNS = 8;
/** value の番号。印 (subtype) の付き得る、ただ 1 つの列。 */
export const JSON_EACH_VALUE = 1;
/** 行番号 (rowid) は、列の後ろに置く。 */
export const JSON_EACH_ROWID = JSON_EACH_COLUMNS.length;

export const JSON_TABLE_FUNCS: ReadonlySet<string> = new Set(["json_each", "json_tree", "jsonb_each", "jsonb_tree"]);

interface EachParent {
  readonly head: number;
  readonly value: number;
  readonly end: number;
  /** この要素に入る前の経路。 */
  readonly path: string;
  key: number;
}

/**
 * json_each / json_tree の行を、SQLite と同じ順に 1 つずつ返す。
 * needed は使う列 (JSON_EACH_COLUMNS の番号と JSON_EACH_ROWID)。使わない列は null にして、大きな値の文面を作らない。
 */
export function* jsonTableRows(
  func: string,
  json: SqlValue,
  rootArg: SqlValue | undefined,
  needed: ReadonlySet<number>,
): Generator<SqlValue[]> {
  if (json === null) return;
  const recursive = func.endsWith("_tree");
  const blob = func.startsWith("jsonb");
  // SQLite は、JSON を読んでから root を見る。
  const doc = jsonArg(json);
  if (rootArg === null) return;
  const root = rootArg === undefined ? "$" : cString(valueText(rootArg));
  if (!root.startsWith("$")) throw badPath(root);

  let start = 0;
  let i = 0;
  let type = 0;
  if (root.length > 1) {
    const rc = doc.lookup(0, zeroTerminated(encoder.encode(root)), 1, 0);
    if (rc === LOOKUP_NOTFOUND) return;
    if (rc < 0) throw badPath(root);
    start = rc;
    i = doc.label > 0 ? doc.label : rc;
    type = doc.label > 0 ? T_OBJECT : T_ARRAY;
  }
  let path = root;
  const parents: EachParent[] = [];
  const [h, sz] = doc.size(start);
  const end = start + h + sz;
  if (doc.type(start) >= T_ARRAY && !recursive) {
    i = start + h;
    type = doc.type(start);
    parents.push({ head: i, value: start, end, path, key: 0 });
  }
  let rowid = 0;

  const valueAt = (): number => {
    if (type !== T_OBJECT) return i;
    const [lh, ls] = doc.size(i);
    return i + lh + ls;
  };
  /** いまの行を指す 1 段分の経路。 */
  const step = (): string => {
    if (type === T_ARRAY) return `[${parents[parents.length - 1]!.key}]`;
    const [lh, ls] = doc.size(i);
    const name = cString(decoder.decode(doc.a.subarray(i + lh, i + lh + ls)));
    return /^[A-Za-z][0-9A-Za-z]*$/.test(name) ? `.${name}` : `."${name}"`;
  };
  /** 先頭の行の、親までの経路の長さ。root が深い経路のときだけ、最後の 1 段を落とす。 */
  const pathLength = (): number => {
    let n = path.length;
    if (rowid !== 0 || !recursive || n < 2) return n;
    while (n > 1) {
      n--;
      if (path[n] !== "[" && path[n] !== ".") continue;
      const x = doc.lookup(0, zeroTerminated(encoder.encode(path.slice(0, n))), 1, 0);
      if (x >= 0 && x + doc.size(x)[0] === i) break;
    }
    return n;
  };
  const key = (): SqlValue => {
    if (parents.length > 0) {
      return type === T_OBJECT ? elementToSql(doc, i, false) : sqlInt(parents[parents.length - 1]!.key);
    }
    if (root.length === 1) return null;
    const j = pathLength();
    if (j === root.length) return null;
    if (path[j] === "[") return sqlInt(BigInt(/^[0-9]+/.exec(path.slice(j + 1))?.[0] ?? "0"));
    return sqlText(path[j + 1] === '"' ? path.slice(j + 2, root.length - 1) : path.slice(j + 1, root.length));
  };

  while (i < end) {
    const v = valueAt();
    const row: SqlValue[] = new Array(JSON_EACH_ROWID + 1).fill(null);
    if (needed.has(0)) row[0] = key();
    if (needed.has(1)) row[1] = elementToSql(doc, v, blob);
    if (needed.has(2)) row[2] = sqlText(TYPE_NAMES[doc.type(v)] ?? "");
    if (needed.has(3) && doc.type(v) < T_ARRAY) row[3] = elementToSql(doc, v, false);
    if (needed.has(4)) row[4] = sqlInt(i);
    if (needed.has(5) && parents.length > 0 && recursive) row[5] = sqlInt(parents[parents.length - 1]!.head);
    if (needed.has(6)) row[6] = sqlText(parents.length > 0 ? path + step() : path);
    if (needed.has(7)) row[7] = sqlText(path.slice(0, pathLength()));
    if (needed.has(8)) row[8] = json.tag === "blob" && !asJsonb(json) ? sqlText(valueText(json)) : json.tag === "blob" ? json : sqlText(cString(valueText(json)));
    if (needed.has(9)) row[9] = sqlText(root);
    if (needed.has(JSON_EACH_ROWID)) row[JSON_EACH_ROWID] = sqlInt(rowid);
    yield row;

    const [vh, vs] = doc.size(v);
    if (vh === 0) throw malformed();
    if (recursive) {
      let levelChange = false;
      if (doc.type(v) >= T_ARRAY) {
        levelChange = true;
        const before = path;
        if (type && parents.length > 0) path += step();
        parents.push({ head: i, value: v, end: v + vh + vs, path: before, key: -1 });
        i = v + vh;
      } else i = v + vh + vs;
      while (parents.length > 0 && i >= parents[parents.length - 1]!.end) {
        path = parents.pop()!.path;
        levelChange = true;
      }
      if (levelChange) type = parents.length > 0 ? doc.type(parents[parents.length - 1]!.value) : 0;
    } else i = v + vh + vs;
    if (type === T_ARRAY && parents.length > 0) parents[parents.length - 1]!.key++;
    rowid++;
  }
}
