// SQLite の printf() / format() と、REAL を 10 進の桁へ直す規則 (printf.c と util.c の sqlite3FpDecode)。
//
// JS の toFixed / toExponential / toPrecision は使わない。桁の選び方 (有効 16 桁で一度丸める、`!` で 26 桁まで)、指数の 2 桁、
// 末尾の 0 の落とし方が SQLite と違い、round() と quote() もこの規則の上に作られているためである。
import { ResourceLimitError, SqlError } from "../errors";
import type { SqlValue } from "../value";
import { castToInt64, castToRealValue, castToTextValue } from "./functions";

/** 1 つの幅か精度で作れる文字数の上限。`printf('%.2000000000c','x')` のような文で Worker のメモリを使い切らないため。 */
const MAX_FIELD_CHARS = 16 * 1024 * 1024;

const f64 = new Float64Array(1);
const u64 = new BigUint64Array(f64.buffer);
/** 仮数の下位 26 ビットを落とす (Dekker の分割)。 */
function high(x: number): number {
  f64[0] = x;
  u64[0] = u64[0]! & 0xfffffffffc000000n;
  return f64[0]!;
}

/** (x0 + x1) *= (y + yy)。倍精度 2 つで誤差まで持つ掛け算。 */
function dekkerMul2(x: [number, number], y: number, yy: number): void {
  const hx = high(x[0]);
  const tx = x[0] - hx;
  const hy = high(y);
  const ty = y - hy;
  const p = hx * hy;
  const q = hx * ty + tx * hy;
  const c = p + q;
  const cc = x[0] * yy + x[1] * y + (p - c + q + tx * ty);
  const r = c + cc;
  x[1] = c - r + cc;
  x[0] = r;
}

interface Decoded {
  readonly negative: boolean;
  /** 有限でなければ、その種類。 */
  readonly special?: "inf" | "nan";
  /** 末尾の 0 を落とした有効桁。 */
  digits: string;
  /** 小数点の左にある桁の数。 */
  dp: number;
}

/** round > 0 なら有効桁の数、round <= 0 なら小数点の下 -round 桁で丸める。 */
function fpDecode(value: number, round: number, maxDigits: number): Decoded {
  const negative = value < 0;
  const r = Math.abs(value);
  if (r === 0) return { negative: false, digits: "0", dp: 1 };
  if (!Number.isFinite(r)) return { negative, special: Number.isNaN(r) ? "nan" : "inf", digits: "", dp: 0 };
  const rr: [number, number] = [r, 0];
  let exp = 0;
  if (rr[0] > 9.223372036854774784e18) {
    for (; rr[0] > 9.223372036854774784e118; exp += 100) dekkerMul2(rr, 1.0e-100, -1.99918998026028836196e-117);
    for (; rr[0] > 9.223372036854774784e28; exp += 10) dekkerMul2(rr, 1.0e-10, -3.6432197315497741579e-27);
    for (; rr[0] > 9.223372036854774784e18; exp += 1) dekkerMul2(rr, 1.0e-1, -5.5511151231257827021e-18);
  } else {
    for (; rr[0] < 9.223372036854774784e-83; exp -= 100) dekkerMul2(rr, 1.0e100, -1.5902891109759918046e83);
    for (; rr[0] < 9.223372036854774784e7; exp -= 10) dekkerMul2(rr, 1.0e10, 0);
    for (; rr[0] < 9.22337203685477478e17; exp -= 1) dekkerMul2(rr, 1.0e1, 0);
  }
  let digits = (BigInt(Math.trunc(rr[0])) + BigInt(Math.trunc(rr[1]))).toString();
  let dp = digits.length + exp;
  let keep = round;
  if (keep <= 0) {
    keep = dp - keep;
    if (keep === 0 && digits[0]! >= "5") {
      keep = 1;
      digits = "0" + digits;
      dp++;
    }
  }
  if (keep > 0 && (keep < digits.length || digits.length > maxDigits)) {
    keep = Math.min(keep, maxDigits);
    const up = (digits[keep] ?? "0") >= "5";
    digits = digits.slice(0, keep);
    if (up) {
      const next = (BigInt(digits) + 1n).toString().padStart(digits.length, "0");
      if (next.length > digits.length) dp++;
      digits = next;
    }
  }
  // keep < 0 (最上位の桁より 2 つ以上左で丸める) では桁を残したまま返し、書式の側が小数点の下を切り捨てる。
  return { negative, digits: digits.replace(/(?<=.)0+$/, ""), dp };
}

interface Flags {
  readonly left: boolean;
  readonly sign: string;
  readonly alt: boolean;
  /** `!`。小数の桁を 26 まで出し、文字列の幅と精度を文字で数える。 */
  readonly bang: boolean;
  readonly zero: boolean;
  readonly comma: boolean;
}
const NO_FLAGS: Flags = { left: false, sign: "", alt: false, bang: false, zero: false, comma: false };

const groupThousands = (digits: string) => digits.replace(/\B(?=(\d{3})+$)/g, ",");

function formatFloat(value: number, spec: string, precisionArg: number, width: number, fl: Flags): string {
  let precision = precisionArg < 0 ? 6 : precisionArg;
  const lower = spec.toLowerCase();
  if (lower === "g" && precision === 0) precision = 1;
  const round = lower === "f" ? -precision : lower === "g" ? precision : precision + 1;
  let s = fpDecode(value, round, fl.bang ? 26 : 16);
  if (s.special === "nan") return fl.zero ? "null" : "NaN";
  if (s.special === "inf") {
    if (!fl.zero) return (s.negative ? "-" : fl.sign) + "Inf";
    s = { negative: s.negative, digits: "9", dp: 1000 };
  }
  const prefix = s.negative ? (fl.alt && !fl.sign && lower === "f" && s.dp <= round ? "" : "-") : fl.sign;
  const exp = s.dp - 1;
  let exponential = lower === "e";
  let trimZeros = fl.bang;
  if (lower === "g") {
    precision--;
    trimZeros = !fl.alt;
    if (exp < -4 || exp > precision) exponential = true;
    else precision -= exp;
  }
  const intDigits = exponential ? 1 : s.dp;
  const point = precision > 0 || fl.alt || fl.bang;
  let int = intDigits <= 0 ? "0" : s.digits.slice(0, intDigits).padEnd(intDigits, "0");
  if (fl.comma) int = groupThousands(int);
  let frac = "";
  if (precision > 0) {
    const lead = "0".repeat(Math.min(precision, Math.max(0, -intDigits)));
    frac = (lead + s.digits.slice(Math.max(0, intDigits))).slice(0, precision).padEnd(precision, "0");
  }
  if (trimZeros && point) {
    frac = frac.replace(/0+$/, "");
    if (frac === "" && fl.bang) frac = "0";
  }
  let body = int + (point && (frac !== "" || !trimZeros) ? "." + frac : "");
  if (exponential) {
    const e = String(Math.abs(exp)).padStart(2, "0");
    body += (spec === "E" || spec === "G" ? "E" : "e") + (exp < 0 ? "-" : "+") + e;
  }
  if (fl.zero && !fl.left) body = body.padStart(width - prefix.length, "0");
  return prefix + body;
}

function formatInteger(v: bigint, spec: string, precisionArg: number, width: number, fl: Flags): string {
  const signed = spec === "d" || spec === "i" || spec === "r";
  const prefix = signed ? (v < 0n ? "-" : fl.sign) : "";
  const abs = signed ? (v < 0n ? -v : v) : BigInt.asUintN(64, v);
  const radix = spec === "o" ? 8 : spec === "x" || spec === "X" || spec === "p" ? 16 : 10;
  let digits = abs.toString(radix);
  if (spec === "X" || spec === "p") digits = digits.toUpperCase();
  if (spec === "r") {
    const n = Number(abs % 100n);
    const last = n % 10;
    digits += last >= 4 || Math.floor(n / 10) === 1 ? "th" : (["th", "st", "nd", "rd"][last] ?? "th");
  }
  const precision = fl.zero ? Math.max(precisionArg, width - prefix.length) : precisionArg;
  digits = digits.padStart(precision, "0");
  if (fl.comma && (spec === "d" || spec === "i" || spec === "u")) digits = groupThousands(digits);
  const alt = !fl.alt || abs === 0n ? "" : spec === "o" ? "0" : spec === "x" || spec === "p" ? "0x" : spec === "X" ? "0X" : "";
  return alt + prefix + digits;
}

const utf8 = new TextEncoder();
const utf8Decoder = new TextDecoder("utf-8", { fatal: false, ignoreBOM: true });
const byteLength = (s: string) => (/^[\x00-\x7f]*$/.test(s) ? s.length : utf8.encode(s).length);

/** 先頭から precision だけ取る。`!` があれば文字で、なければ SQLite と同じく UTF-8 のバイトで数える。 */
function takeText(s: string, precision: number, chars: boolean): string {
  if (precision < 0) return s;
  if (chars) return Array.from(s).slice(0, precision).join("");
  return utf8Decoder.decode(utf8.encode(s).subarray(0, precision));
}

/** %q、%Q、%w の中身。`#` が付くと、制御文字と `\` を unistr() の書き方で逃がす。 */
function escapeText(text: string | null, spec: string, precision: number, fl: Flags): string {
  if (text === null) return takeText(spec === "Q" ? "NULL" : "(NULL)", precision, fl.bang);
  const s = takeText(text, precision, fl.bang);
  if (spec === "w") return s.replaceAll('"', '""');
  const quoted = s.replaceAll("'", "''");
  if (fl.alt && (spec === "q" || /[\x01-\x1f]/.test(s))) {
    const esc = quoted.replace(/[\\\x01-\x1f]/g, (c) => (c === "\\" ? "\\\\" : "\\u" + c.charCodeAt(0).toString(16).padStart(4, "0")));
    return spec === "Q" ? `unistr('${esc}')` : esc;
  }
  return spec === "Q" ? `'${quoted}'` : quoted;
}

/** quote() と unistr_quote() の TEXT。後者は、制御文字があるときだけ unistr() の呼び出しとして書く。 */
export const quoteText = (text: string, unistr: boolean): string => escapeText(text, "Q", -1, { ...NO_FLAGS, alt: unistr });

/** コードポイントの文字。TEXT に入れられないもの (代理対の片割れ、範囲の外) は U+FFFD にする。 */
export const charOf = (cp: number): string => (cp >= 0 && cp <= 0x10ffff && !(cp >= 0xd800 && cp <= 0xdfff) ? String.fromCodePoint(cp) : "\ufffd");

/** unistr() の逃がし: `\XXXX`、`\+XXXXXX`、`\uXXXX`、`\UXXXXXXXX`、`\\`。 */
export function unescapeUnistr(text: string): string {
  return text.replace(/\\(?:(\\)|([\da-fA-F]{4})|\+([\da-fA-F]{6})|u([\da-fA-F]{4})|U([\da-fA-F]{8})|)/g, (_, slash, ...hex) => {
    const digits = hex.slice(0, 4).find((h) => h !== undefined);
    if (!slash && digits === undefined) throw new SqlError("invalid Unicode escape");
    return slash ?? charOf(parseInt(digits, 16));
  });
}

const SPEC = /%([-+ #!0,]*)(\*|[1-9][0-9]*)?([-+ #!0,]*)(?:\.(\*|[0-9]*))?(?:ll|l)?/y;

/** SQLite の printf()。未知の変換に当たるとそこで打ち切り、それまでに何も書いていなければ NULL になる (SQLite と同じ)。 */
export function formatPrintf(format: string, args: readonly SqlValue[]): string | null {
  const nul = format.indexOf("\0");
  const fmt = nul < 0 ? format : format.slice(0, nul);
  let out = "";
  let wrote = false;
  let next = 0;
  const arg = (): SqlValue => args[next++] ?? null;
  const intArg = (): bigint => {
    const v = arg();
    return v === null ? 0n : castToInt64(v);
  };
  const textArg = (): string | null => {
    const v = arg();
    return v === null ? null : castToTextValue(v).split("\0", 1)[0]!;
  };
  const checkSize = (n: number): number => {
    if (n > MAX_FIELD_CHARS) throw new ResourceLimitError(`printf() width or precision exceeds ${MAX_FIELD_CHARS}`);
    return n;
  };
  /** C の (int) への切り詰め。 */
  const cInt = () => Number(BigInt.asIntN(32, intArg()));

  let i = 0;
  while (i < fmt.length) {
    const at = fmt.indexOf("%", i);
    if (at < 0) return out + fmt.slice(i);
    out += fmt.slice(i, at);
    wrote ||= at > i;
    if (at + 1 === fmt.length) return out + "%";
    SPEC.lastIndex = at;
    const m = SPEC.exec(fmt)!;
    const spec = fmt[SPEC.lastIndex];
    i = SPEC.lastIndex + 1;
    if (spec === undefined) return wrote ? out : null;
    const flags = m[1]! + m[3]!;
    let left = flags.includes("-");
    let width = 0;
    if (m[2] === "*") {
      width = cInt();
      if (width < 0) {
        left = true;
        width = -width;
      }
    } else if (m[2]) width = Number(m[2]);
    let precision = -1;
    if (m[4] === "*") precision = Math.abs(cInt());
    else if (m[4] !== undefined) precision = Number(m[4] || 0);
    checkSize(width);
    checkSize(precision);
    const sign = /[+ ](?!.*[+ ])/.exec(flags)?.[0] ?? "";
    const fl: Flags = {
      left, sign, alt: flags.includes("#"), bang: flags.includes("!"), zero: flags.includes("0"), comma: flags.includes(","),
    };

    let text: string;
    // 幅を文字で数える変換か。数の変換は ASCII だけなので、どちらでも同じ。
    let chars = fl.bang;
    switch (spec) {
      case "d": case "i": case "u": case "x": case "X": case "o": case "p": case "r":
        text = formatInteger(intArg(), spec, precision, width, fl);
        break;
      case "f": case "e": case "E": case "g": case "G": {
        const v = arg();
        text = formatFloat(v === null ? 0 : castToRealValue(v), spec, precision, width, fl);
        break;
      }
      case "c": {
        // 引数がないか NULL なら、NUL 1 文字になる。
        const s = textArg();
        text = (s ? Array.from(s)[0]! : "\0").repeat(Math.max(1, precision));
        chars = true;
        break;
      }
      case "s": case "z":
        text = takeText(textArg() ?? "", precision, fl.bang);
        break;
      case "q": case "Q": case "w":
        text = escapeText(textArg(), spec, precision, fl);
        break;
      case "%":
        text = "%";
        break;
      case "n":
        text = "";
        width = 0;
        break;
      default:
        return wrote ? out : null;
    }
    const pad = width - (chars ? Array.from(text).length : byteLength(text));
    if (pad > 0) text = left ? text + " ".repeat(pad) : " ".repeat(pad) + text;
    out += text;
    wrote = true;
    checkSize(out.length);
  }
  return wrote ? out : null;
}

/** round(X, N) の N > 0 の場合。SQLite は `%!.*f` の文字列を経由する。 */
export const roundReal = (x: number, digits: number): number => Number(formatFloat(x, "f", digits, 0, { ...NO_FLAGS, bang: true }));

/** quote(REAL)。15 桁で元の値に戻らなければ、20 桁の指数表記にする。 */
export function quoteReal(x: number): string {
  const fl: Flags = { ...NO_FLAGS, bang: true, zero: true };
  const short = formatFloat(x, "g", 15, 0, fl);
  return Number(short) === x ? short : formatFloat(x, "e", 20, 0, fl);
}
