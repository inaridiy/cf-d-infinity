// 値を、SQLite がそのまま読んで同じ値に戻す SQL の文面にする (論理ダンプの値の書き方)。
//
// SQLite が見分ける違いを 1 つも落とさない: INTEGER と REAL (`1` と `1.0`)、64 ビットの整数、無限大、負のゼロ、BLOB、
// 引用符・改行・NUL を含む文字列。`sqlite3 .dump` は、NUL の後ろの文字列と、REAL の末尾の桁を落とすことがある。
//
// REAL の書き方は、SQLite が小数の literal を読む算術 (util.c の sqlite3AtoF) が正確でないことから決まる。
// - 3.51 は 2 倍精度 2 つの積で 10 の冪を掛ける。10^±100 を掛ける段に入る数 (17 桁で書くと 1e-84 より小さいか、1e+116 より
//   大きい数) は、最短の 10 進で書いても 16〜40% が隣の数に読まれる。その段に入らない数は、最短の 10 進から同じ数に戻る
//   (乱数の 80 万個で 0 件。test/logical-dump.test.ts が種ごとに確かめる)。
// - そこで、絶対値が 1e-60 以上 1e+60 未満の数だけを最短の 10 進で書き、外の数は、どの版でも誤差の出ない式で書く:
//   2^53 未満の整数と 2 の冪の積か商である。どちらの literal も正確に読まれ、IEEE 754 の乗除は、答えが表せるなら正確である。
// - x87 の long double で読む古い SQLite (Ubuntu 24.04 の 3.45.1 で測った) は、`0.184128` のような普通の小数も 1 万個に 1 個ほど
//   隣の数に読む。そこでも正確に戻したいときのために、全ての REAL を式で書く書き方 (exactReals) を持つ。

import type { SqlValue } from "../value";

/** 識別子を、必ず引用して書く。予約語とも、どの文字とも衝突しない。 */
export const quoteName = (name: string): string => `"${name.replaceAll('"', '""')}"`;

const HEX = Array.from({ length: 256 }, (_, b) => b.toString(16).padStart(2, "0").toUpperCase());
export function hexOf(bytes: Uint8Array): string {
  // 大きい BLOB でも、文字列の連結を 1 バイトごとに行わない。
  const parts: string[] = [];
  for (let at = 0; at < bytes.length; at += 8192) {
    let s = "";
    const end = Math.min(bytes.length, at + 8192);
    for (let i = at; i < end; i++) s += HEX[bytes[i]!]!;
    parts.push(s);
  }
  return parts.join("");
}

const utf8 = new TextEncoder();

const quote = (s: string): string => `'${s.replaceAll("'", "''")}'`;
/** 文字列 text に現れない目印。候補は `sqlite3` のシェルと同じ順に試す。どれも、自分の頭と尻が重ならない並びである。 */
function unusedMark(text: string, first: string, second: string, stem: string): string {
  if (!text.includes(first)) return first;
  if (!text.includes(second)) return second;
  for (let i = 0; ; i++) if (!text.includes(`(${stem}${i})`)) return `(${stem}${i})`;
}

/**
 * 文字列の literal。
 *
 * - NUL を含む文字列は、SQL の文面に書けない (SQLite の字句解析は NUL で文を終える)。UTF-8 のバイト列を BLOB で書いて TEXT に直す。
 *   型は text のままで、長さも変わらない。
 * - 改行と復帰は、`sqlite3 .dump` と同じく、文字列に現れない目印に置き換えて、replace() で戻す。`sqlite3` のシェルは、ファイルを
 *   行ごとに読むときに行末の CR LF を LF に変えるので、literal の中にそのまま書いた CR は消える (3.45.1 で確かめた)。改行のほうは
 *   そのまま通るが、ファイルの改行を変換する道具を通っても値が変わらないように、同じ形で書く。目印どうしと文字列の境目に
 *   目印と同じ並びができることはない (目印は文字列に現れず、頭と尻が重ならない)。
 */
export function textLiteral(s: string): string {
  if (s.includes("\u0000")) return `CAST(X'${hexOf(utf8.encode(s))}' AS TEXT)`;
  const lf = s.includes("\n") ? unusedMark(s, "\\n", "\\012", "lf") : null;
  const cr = s.includes("\r") ? unusedMark(s, "\\r", "\\015", "cr") : null;
  if (lf === null && cr === null) return quote(s);
  let out = quote(s.replaceAll("\n", lf ?? "\n").replaceAll("\r", cr ?? "\r"));
  if (cr !== null) out = `replace(${out},${quote(cr)},char(13))`;
  if (lf !== null) out = `replace(${out},${quote(lf)},char(10))`;
  return out;
}

export const blobLiteral = (b: Uint8Array): string => `X'${hexOf(b)}'`;

/** 2^52。16 桁の整数なので、どの読み方でも正確に読まれる。 */
const TWO_52 = "4503599627370496.0";
const buf = new DataView(new ArrayBuffer(8));

/**
 * 有限の数 x (0 でない) を、整数と 2 の冪の乗除だけで書く。x = ±m × 2^e (m は 2^53 未満の奇数) として、m に 2^52 以下の 2 の冪を
 * 順に掛けるか、順に割る。途中の値は、掛けるなら x より小さく、割るなら x より大きいので、溢れも桁落ちもしない。
 */
function exactReal(x: number): string {
  buf.setFloat64(0, x);
  const bits = buf.getBigUint64(0);
  const negative = bits >> 63n === 1n;
  const biased = Number((bits >> 52n) & 0x7ffn);
  let m = bits & 0xfffffffffffffn;
  let e: number;
  if (biased === 0) e = -1074;
  else {
    m |= 1n << 52n;
    e = biased - 1075;
  }
  while ((m & 1n) === 0n) {
    m >>= 1n;
    e++;
  }
  let out = `${negative ? "-" : ""}${m}`;
  const op = e < 0 ? "/" : "*";
  let left = Math.abs(e);
  // 整数だけの式は INTEGER になる。冪が 0 のときも、REAL の 1.0 を掛ける。
  if (left === 0) return `(${out}*1.0)`;
  for (; left >= 52; left -= 52) out += op + TWO_52;
  if (left > 0) out += `${op}${2 ** left}.0`;
  return `(${out})`;
}

/** 最短の 10 進の文面が、そのままで REAL として読まれる形か (小数点か指数がある)。 */
const decimal = (x: number): string => {
  const s = String(x);
  return /[.e]/.test(s) ? s : `${s}.0`;
};

/** REAL の literal。exact なら、整数でない数を全て式で書く。 */
export function realLiteral(x: number, exact = false): string {
  if (Number.isNaN(x)) return "NULL";
  if (x === Infinity) return "9e999";
  if (x === -Infinity) return "-9e999";
  if (x === 0) return Object.is(x, -0) ? "-0.0" : "0.0";
  const abs = Math.abs(x);
  // 2^53 未満の整数は、どの読み方でも正確に読まれる。
  if (Number.isInteger(x) && abs < 2 ** 53) return decimal(x);
  if (!exact && abs >= 1e-60 && abs < 1e60) return decimal(x);
  return exactReal(x);
}

export interface LiteralOptions {
  /** 整数でない REAL を、全て正確な式で書く。 */
  readonly exactReals?: boolean;
}

/** 値 1 つの literal。 */
export function valueLiteral(v: SqlValue, options: LiteralOptions = {}): string {
  if (v === null) return "NULL";
  switch (v.tag) {
    case "int":
      return v.value.toString();
    case "real":
      return realLiteral(v.value, options.exactReals);
    case "text":
      return textLiteral(v.value);
    case "blob":
      return blobLiteral(v.value);
  }
}
