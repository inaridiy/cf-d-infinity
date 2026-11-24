// JS の値で届く引数の解読 (src/entry.ts の入口の不変条件)。Service Binding (src/entrypoint.ts) の引数は structured clone を通った値で、
// D1 互換の API (src/client/d1.ts) の引数は同じ isolate の値である。
import type { IntMode, TransactionMode } from "../binding";
import { BadRequest, field, list, shape, shown, shownText, sqlText, wholeNumber, ENTRY_LIMITS } from "../entry";
import type { ExportCursor } from "../transfer";
import type { Value } from "../types";
import { decodeElem, type Tuple } from "../value";

const INT64_MIN = -(2n ** 63n);
const INT64_MAX = 2n ** 63n - 1n;

/** 値でない引数の種類。誤りの文面に書く。 */
export const kindOf = (v: unknown): string => (Array.isArray(v) ? "an array" : typeof v === "object" ? "an object" : `a ${typeof v}`);

/**
 * 引数の値 (docs/design-values.md の「D1 互換の API、Service Binding、HTTP の JSON」)。D1 互換の API と Service Binding が使い、
 * HTTP の本文の値も最後にここを通る (src/decode/http.ts の jsonParams)。型と 64 ビットの範囲を、文を実行する前のここで閉じる
 * (Hrana の hranaValue と同じ)。前は最後の枝が素通しで、配列がキー文字列と要素の符号に BLOB として入り、object は符号の中の TypeError
 * になり、64 ビットの外の bigint は束縛のときに RangeError で落ちた (2026-11-16、計画書の未解決の問題 47)。
 *   - undefined と null は NULL。真偽値は INTEGER の 1 と 0。文字列は TEXT。
 *   - JS の数は、安全な整数なら INTEGER、ほかは REAL (持ち主の判断の 2。渡された double をそのまま入れる)。
 *   - bigint は INTEGER。64 ビットに収まらなければ断る。
 *   - Uint8Array と ArrayBuffer は、そのバイトの BLOB (D1 と同じ)。型つき配列と DataView も、Uint8Array にして、要素ではなく
 *     バイトを運ぶ。D1 (Miniflare 4.20260730 のローカルの D1 で確かめた) は Uint16Array を要素ごとに 1 バイトへ切り、DataView を
 *     空の BLOB にする。前の D∞ も、workerd で Uint16Array を要素ごとに切り、キー文字列を要素から作った。
 *   - ほか (配列、object、symbol、関数) は断る。前の D∞ は、どんな配列も符号の中で Uint8Array として読んだ。D1 は 0 から 255 の数の
 *     配列を BLOB として受け付けるので、D1 互換の API だけは、bind で d1Value を通して受け付ける。Service Binding と HTTP は、ここで
 *     配列を断る (Uint8Array で渡すか、HTTP なら文に x'...' と書く)。
 * i は引数の位置 (0 から)。誤りの文面には、SQLite と同じく 1 から数えた番号で書く。
 */
export function toValue(v: unknown, i = 0): Value {
  switch (typeof v) {
    case "undefined": return null;
    case "boolean": return v ? 1n : 0n;
    case "number": return Number.isSafeInteger(v) ? BigInt(v) : v;
    case "string": return v;
    case "bigint":
      if (v < INT64_MIN || v > INT64_MAX) throw new BadRequest(400, `parameter ${i + 1}: the integer ${v} does not fit in 64 bits`);
      return v;
  }
  if (v === null) return null;
  if (v instanceof Uint8Array) return v;
  if (v instanceof ArrayBuffer) return new Uint8Array(v.slice(0));
  if (ArrayBuffer.isView(v)) return new Uint8Array(v.buffer.slice(v.byteOffset, v.byteOffset + v.byteLength));
  throw new BadRequest(400, `parameter ${i + 1} is ${kindOf(v)}; a parameter must be null, a boolean, a number, a bigint, a string, or bytes (a Uint8Array, an ArrayBuffer or a typed array)`);
}

/**
 * D1 互換の API の引数 (Statement.bind)。D1 と同じく、数の配列を、そのバイトの BLOB として受け付ける (2026-11-16、持ち主から任された
 * 判断)。D1 の結果は BLOB を数の配列で返すので、D1 の結果を引数に戻すコードがそのまま動く。ほかの値は toValue で読む。
 * 受け付ける配列は、D1 (Miniflare 4.20260730.0 のローカルの D1 で測った) と同じく、どの要素も 0 以上 256 未満の JS の数である
 * もの。空の配列は空の BLOB。整数でない要素は、D1 と同じく 0 へ向けて切り捨てる (1.5 は 1、255.9 は 255、-0 は 0)。
 * 範囲の外の数 (256、-1、-0.5)、NaN、数でない要素 (文字列、bigint、真偽値、null、配列) は、D1 と同じく bind が断る。
 * 穴のある配列 (`[, 1]`) は、D1 は bind で通して実行のときに本文の誤りで落ちるが、ここでは bind が断る。
 */
export function d1Value(v: unknown, i = 0): Value {
  if (!Array.isArray(v)) return toValue(v, i);
  const bytes = new Uint8Array(v.length);
  for (let j = 0; j < v.length; j++) {
    // 穴は every や map が飛ばすので、番号で回して確かめる。
    const b: unknown = j in v ? v[j] : undefined;
    if (typeof b !== "number" || !(b >= 0 && b < 256)) {
      const what = !(j in v) ? "a hole" : typeof b === "number" || b === null || b === undefined ? String(b) : kindOf(b);
      throw new BadRequest(400, `parameter ${i + 1} is an array with ${what} at index ${j}; an array parameter is the bytes of a BLOB, so each element must be a number from 0 up to 255 (as in D1)`);
    }
    // Uint8Array への代入は、0 へ向けて切り捨てる (D1 と同じ)。
    bytes[j] = b;
  }
  return bytes;
}

/** Service Binding の文の引数。省略は引数なしである。穴のある配列の穴は NULL である (structured clone は穴を保つ)。 */
export function jsParams(v: unknown): Value[] {
  return v === undefined ? [] : Array.from(list(v, "params"), (x, i) => toValue(x, i));
}

/**
 * 要素 (src/value.ts。`i5`、`r5.0`、`tabc`、`b00FF`、null) で書いた引数 (DinfDatabase.queryElements)。要素でない引数と、64 ビットに
 * 収まらない INTEGER は断る。
 */
export function elementParams(v: unknown): Value[] {
  if (v === undefined) return [];
  return Array.from(list(v, "params"), (e, i): Value => {
    let x: Value;
    try {
      if (e !== null && typeof e !== "string") throw new Error();
      x = decodeElem(e);
    } catch {
      throw new BadRequest(400, `parameter ${i + 1} is not an element (i<digits>, r<real>, t<text>, b<hex> or null)`);
    }
    return typeof x === "bigint" ? toValue(x, i) : x;
  });
}

/** Service Binding の文の文面。呼び出し元は自分の Worker なので、長さの上限は掛けない (RPC の引数の上限が掛かる)。 */
export const jsSql = (v: unknown): string => sqlText(v, Infinity);

/** Service Binding の batch の文の列。1 つでも壊れていれば、何も実行せずに断る。 */
export function jsStatements(v: unknown): { sql: string; params: Value[] }[] {
  return Array.from(list(v, "statements"), (s, i) => {
    const o = shape(s, `statement ${i + 1}`);
    return { sql: jsSql(field(o, "sql")), params: jsParams(field(o, "params")) };
  });
}

/** 結果の INTEGER の形。省略は "number"。JSON で返す入口 (HTTP) は bigint を書けないので、json で "bigint" を断る。 */
export function intModeOf(v: unknown, json = false): IntMode {
  if (v === undefined) return "number";
  if (v === "bigint" && json) throw new BadRequest(400, `intMode "bigint": JSON cannot carry a bigint; use "string" to read every INTEGER as decimal digits`);
  if (v === "number" || v === "bigint" || v === "string") return v;
  throw new BadRequest(400, `intMode must be "number", "bigint" or "string", not ${shownText(v)}`);
}

/** 取引の始め方。前は、知らない値を "deferred" とした。 */
export function transactionMode(v: unknown): TransactionMode {
  if (v === undefined) return "write";
  if (v === "write" || v === "deferred") return v;
  throw new BadRequest(400, `the transaction mode must be "write" or "deferred", not ${shownText(v)}`);
}

/** 遅い文の記録の数。省略は 50。 */
export function slowLimit(v: unknown): number {
  if (v === undefined) return 50;
  if (typeof v !== "number" || !Number.isFinite(v)) throw new BadRequest(400, `limit must be a finite number, not ${shown(v)}`);
  return Math.max(1, Math.min(Math.trunc(v), ENTRY_LIMITS.slowQueries));
}

/** 要素のタプル。要素の中身は、書き出しの形式を持つ src/transfer.ts が解く。 */
const tuple = (v: unknown, what: string): Tuple =>
  Array.from(list(v, what), (e) => {
    if (e !== null && typeof e !== "string") throw new BadRequest(400, `${what}: ${shown(e)} is not an element (a string or null)`);
    return e;
  });

/** 取り込む行。行の形式の版と、行と列の数は、書き出しの形式を持つ src/transfer.ts が確かめる。 */
export function importArgs(table: unknown, columns: unknown, rows: unknown, format: unknown): { table: string; columns: string[]; rows: Tuple[]; format: number | undefined } {
  if (format !== undefined && typeof format !== "number") throw new BadRequest(400, `import: the export format must be a number, not ${shown(format)}`);
  if (typeof table !== "string") throw new BadRequest(400, `import: the table name must be a string, not ${shown(table)}`);
  const names = Array.from(list(columns, "import: columns"), (c) => {
    if (typeof c !== "string") throw new BadRequest(400, `import: a column name must be a string, not ${shown(c)}`);
    return c;
  });
  return { table, columns: names, rows: Array.from(list(rows, "import: rows"), (r, i) => tuple(r, `import row ${i + 1}`)), format };
}

/** 書き出しの頁の指定。 */
export function exportArgs(table: unknown, cursor: unknown, limit: unknown): { table: string; cursor: ExportCursor | null; limit: number } {
  if (typeof table !== "string") throw new BadRequest(400, `the table name must be a string, not ${shown(table)}`);
  const size = limit === undefined ? 1000 : wholeNumber(limit, "limit", 1);
  if (cursor === undefined || cursor === null) return { table, cursor: null, limit: size };
  const c = shape(cursor, "export cursor");
  const [after, seen] = [field(c, "after"), field(c, "seen")];
  return {
    table, limit: size,
    cursor: {
      shard: wholeNumber(field(c, "shard"), "export cursor: shard", 0),
      after: after === undefined || after === null ? null : tuple(after, "export cursor"),
      ...(seen === undefined ? {} : { seen: wholeNumber(seen, "export cursor: seen", 0) }),
    },
  };
}
