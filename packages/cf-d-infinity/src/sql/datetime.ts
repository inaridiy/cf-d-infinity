// SQLite の日時関数 (date / time / datetime / julianday / unixepoch / strftime / timediff)。
//
// SQLite 3.51 の date.c (パブリックドメイン) の手順を、そのまま写す。日付の計算を独自に書き直すと、
// 月末のあふれ・負の年・小数秒の丸めで SQLite とずれるため、状態 (`DateTime`) と計算の順序も揃える。
//
// - 'now' は文 1 つの間で変わらない。時刻は `EvalContext.nowMs` (Runtime 由来) から来て、同じ値が Region や
//   QueryDO での評価にも渡るので、行がどのシャードにあっても結果は同じになる (規則 4)。
// - 'localtime' の現地時刻は常に UTC (Cloudflare Workers の時間帯は UTC)。評価する場所の設定には依らない。
// - 時刻はユリウス日のミリ秒 (`iJD`) を JS の number で持つ。有効な範囲 (最大 464269060799999) は 2^53 に収まる。

import { SqlError } from "../errors";
import { asciiFold, formatSqliteReal, sqlInt, sqlReal, sqlText, type SqlValue } from "../value";

/** 日時関数の名前。どれも 'now' を読み得る (引数の値で決まる) ので、時刻なしに定数とみなしてはいけない。 */
export const TIME_FUNCS: ReadonlySet<string> = new Set([
  "current_date",
  "current_time",
  "current_timestamp",
  "date",
  "time",
  "datetime",
  "julianday",
  "unixepoch",
  "strftime",
  "timediff",
]);

const DAY_MS = 86400000;
/** 1970-01-01 00:00:00 UTC のユリウス日 (ミリ秒)。 */
const UNIX_EPOCH_JD_MS = 210866760000000;
const MAX_JD_MS = 464269060799999;

interface DateTime {
  iJD: number;
  Y: number;
  M: number;
  D: number;
  h: number;
  m: number;
  tz: number;
  s: number;
  validJD: boolean;
  validYMD: boolean;
  validHMS: boolean;
  nFloor: number;
  rawS: boolean;
  isError: boolean;
  useSubsec: boolean;
  isUtc: boolean;
  isLocal: boolean;
}

const newDateTime = (): DateTime => ({
  iJD: 0, Y: 0, M: 0, D: 0, h: 0, m: 0, tz: 0, s: 0,
  validJD: false, validYMD: false, validHMS: false, nFloor: 0,
  rawS: false, isError: false, useSubsec: false, isUtc: false, isLocal: false,
});

/** 整数の割り算 (C と同じく 0 へ切り捨てる)。 */
const idiv = (a: number, b: number): number => Math.trunc(a / b);
const isDigit = (c: string | undefined): boolean => c !== undefined && c >= "0" && c <= "9";
const isSpace = (c: string | undefined): boolean => c !== undefined && c !== "" && " \t\n\v\f\r".includes(c);
const skipSpaces = (z: string, i: number): number => {
  while (isSpace(z[i])) i++;
  return i;
};
const equalsCi = (z: string, word: string): boolean => asciiFold(z) === word;

/** 文字列の全体 (前後の空白は許す) が数なら、その値を返す (sqlite3AtoF が正を返す場合)。 */
function wholeNumber(z: string): number | null {
  const t = /^[ \t\n\v\f\r]*([+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?)[ \t\n\v\f\r]*$/.exec(z);
  return t ? Number(t[1]) : null;
}

interface DigitSpec {
  readonly n: number;
  readonly min: number;
  readonly max: number;
  /** 直後に続く区切り。未指定なら最後の数で、後ろは見ない。 */
  readonly sep?: string;
}

/** 桁数の決まった数を順に読む。1 つでも読めなければ null。 */
function getDigits(z: string, at: number, specs: readonly DigitSpec[]): number[] | null {
  const out: number[] = [];
  let i = at;
  for (const { n, min, max, sep } of specs) {
    let val = 0;
    for (let k = 0; k < n; k++, i++) {
      if (!isDigit(z[i])) return null;
      val = val * 10 + (z.charCodeAt(i) - 48);
    }
    if (val < min || val > max || (sep !== undefined && z[i] !== sep)) return null;
    out.push(val);
    i++;
  }
  return out;
}

const YEAR_MAX = 14712;
const HH_MM: readonly DigitSpec[] = [{ n: 2, min: 0, max: 24, sep: ":" }, { n: 2, min: 0, max: 59 }];
const TZ_HH_MM: readonly DigitSpec[] = [{ n: 2, min: 0, max: 14, sep: ":" }, { n: 2, min: 0, max: 59 }];
const SS: readonly DigitSpec[] = [{ n: 2, min: 0, max: 59 }];
const YYYY_MM_DD: readonly DigitSpec[] = [
  { n: 4, min: 0, max: YEAR_MAX, sep: "-" },
  { n: 2, min: 1, max: 12, sep: "-" },
  { n: 2, min: 1, max: 31 },
];

/** 末尾の時間帯 (`Z`・`+HH:MM`・`-HH:MM`)。書いていないのは誤りではない。読めれば true。 */
function parseTimezone(z: string, at: number, p: DateTime): boolean {
  let i = skipSpaces(z, at);
  p.tz = 0;
  const c = z[i];
  if (c === undefined) return true;
  if (c === "Z" || c === "z") {
    i++;
    p.isLocal = false;
    p.isUtc = true;
  } else if (c === "+" || c === "-") {
    const hm = getDigits(z, i + 1, TZ_HH_MM);
    if (!hm) return false;
    i += 6;
    p.tz = (c === "-" ? -1 : 1) * (hm[1]! + hm[0]! * 60);
    if (p.tz === 0) {
      p.tz = 0; // -0 を残さない
      p.isLocal = false;
      p.isUtc = true;
    }
  } else {
    return false;
  }
  return skipSpaces(z, i) === z.length;
}

/** `HH:MM`・`HH:MM:SS`・`HH:MM:SS.FFF` と時間帯。読めれば true。 */
function parseHhMmSs(z: string, at: number, p: DateTime): boolean {
  const hm = getDigits(z, at, HH_MM);
  if (!hm) return false;
  let i = at + 5;
  let s = 0;
  let ms = 0;
  if (z[i] === ":") {
    i++;
    const sec = getDigits(z, i, SS);
    if (!sec) return false;
    s = sec[0]!;
    i += 2;
    if (z[i] === "." && isDigit(z[i + 1])) {
      let scale = 1;
      i++;
      while (isDigit(z[i])) {
        ms = ms * 10 + (z.charCodeAt(i) - 48);
        scale *= 10;
        i++;
      }
      ms /= scale;
      // ミリ秒未満の丸めで次の秒へ繰り上がらないように切り詰める (SQLite と同じ)。
      if (!(ms <= 0.999)) ms = 0.999;
    }
  }
  p.validJD = false;
  p.rawS = false;
  p.validHMS = true;
  p.h = hm[0]!;
  p.m = hm[1]!;
  p.s = s + ms;
  return parseTimezone(z, i, p);
}

function setError(p: DateTime): void {
  Object.assign(p, newDateTime());
  p.isError = true;
}

function clearYmdHmsTz(p: DateTime): void {
  p.validYMD = false;
  p.validHMS = false;
  p.tz = 0;
}

/** 年月日と時分秒からユリウス日を求める (グレゴリオ暦とみなす)。 */
function computeJD(p: DateTime): void {
  if (p.validJD) return;
  let Y = 2000;
  let M = 1;
  let D = 1;
  if (p.validYMD) {
    Y = p.Y;
    M = p.M;
    D = p.D;
  }
  if (Y < -4713 || Y > 9999 || p.rawS) {
    setError(p);
    return;
  }
  if (M <= 2) {
    Y--;
    M += 12;
  }
  const A = idiv(Y + 4800, 100);
  const B = 38 - A + idiv(A, 4);
  const X1 = idiv(36525 * (Y + 4716), 100);
  const X2 = idiv(306001 * (M + 1), 10000);
  p.iJD = Math.trunc((X1 + X2 + D + B - 1524.5) * DAY_MS);
  p.validJD = true;
  if (p.validHMS) {
    p.iJD += p.h * 3600000 + p.m * 60000 + Math.trunc(p.s * 1000 + 0.5);
    if (p.tz) {
      p.iJD -= p.tz * 60000;
      clearYmdHmsTz(p);
      p.isUtc = true;
      p.isLocal = false;
    }
  }
}

/** 日が月末を越えている日数 (修飾子 floor が戻す日数) を求める。 */
function computeFloor(p: DateTime): void {
  if (p.D <= 28 || [1, 3, 5, 7, 8, 10, 12].includes(p.M)) p.nFloor = 0;
  else if (p.M !== 2) p.nFloor = p.D === 31 ? 1 : 0;
  else if (p.Y % 4 !== 0 || (p.Y % 100 === 0 && p.Y % 400 !== 0)) p.nFloor = p.D - 28;
  else p.nFloor = p.D - 29;
}

function parseYyyyMmDd(z: string, p: DateTime): boolean {
  const neg = z[0] === "-";
  const at = neg ? 1 : 0;
  const ymd = getDigits(z, at, YYYY_MM_DD);
  if (!ymd) return false;
  let i = at + 10;
  while (isSpace(z[i]) || z[i] === "T") i++;
  if (!parseHhMmSs(z, i, p)) {
    if (i !== z.length) return false;
    p.validHMS = false;
  }
  p.validJD = false;
  p.validYMD = true;
  p.Y = neg ? -ymd[0]! : ymd[0]!;
  p.M = ymd[1]!;
  p.D = ymd[2]!;
  computeFloor(p);
  if (p.tz) computeJD(p);
  return true;
}

/**
 * 文の時刻。行に束縛した式 (CHECK など) の中では、読むと誤りになる文言を代わりに渡す (sqlite3NotPureFunc)。
 */
type Clock = number | undefined | { readonly denied: string };

/** 今の時刻と現地時刻は、行に束縛した式の中では使えない。 */
function assertPureAllowed(clock: Clock): asserts clock is number | undefined {
  if (typeof clock === "object") throw new SqlError(clock.denied);
}

function setToCurrent(p: DateTime, nowMs: Clock): boolean {
  assertPureAllowed(nowMs);
  // 時計なしで評価する経路があれば、黙って 1970 年にせず誤りにする。
  if (nowMs === undefined) throw new Error("internal: the current time was read without a statement clock");
  p.iJD = Math.trunc(nowMs) + UNIX_EPOCH_JD_MS;
  if (p.iJD <= 0) return false;
  p.validJD = true;
  p.isUtc = true;
  p.isLocal = false;
  clearYmdHmsTz(p);
  return true;
}

/** 数は、ユリウス日か 1970 年からの秒のどちらかである。範囲に入ればユリウス日とし、元の数も残しておく。 */
function setRawNumber(p: DateTime, r: number): void {
  p.s = r;
  p.rawS = true;
  if (r >= 0 && r < 5373484.5) {
    p.iJD = Math.trunc(r * DAY_MS + 0.5);
    p.validJD = true;
  }
}

function parseDateOrTime(z: string, p: DateTime, nowMs: Clock): boolean {
  if (parseYyyyMmDd(z, p) || parseHhMmSs(z, 0, p)) return true;
  if (equalsCi(z, "now")) return setToCurrent(p, nowMs);
  const r = wholeNumber(z);
  if (r !== null) {
    setRawNumber(p, r);
    return true;
  }
  if (equalsCi(z, "subsec") || equalsCi(z, "subsecond")) {
    p.useSubsec = true;
    return setToCurrent(p, nowMs);
  }
  return false;
}

const isValidJD = (iJD: number): boolean => iJD >= 0 && iJD <= MAX_JD_MS;

function computeYMD(p: DateTime): void {
  if (p.validYMD) return;
  if (!p.validJD) {
    p.Y = 2000;
    p.M = 1;
    p.D = 1;
  } else if (!isValidJD(p.iJD)) {
    setError(p);
    return;
  } else {
    const Z = idiv(p.iJD + 43200000, DAY_MS);
    const alpha = Math.trunc((Z + 32044.75) / 36524.25) - 52;
    const A = Z + 1 + alpha - idiv(alpha + 100, 4) + 25;
    const B = A + 1524;
    const C = Math.trunc((B - 122.1) / 365.25);
    const D = idiv(36525 * (C & 32767), 100);
    const E = Math.trunc((B - D) / 30.6001);
    p.D = B - D - Math.trunc(30.6001 * E);
    p.M = E < 14 ? E - 1 : E - 13;
    p.Y = p.M > 2 ? C - 4716 : C - 4715;
  }
  p.validYMD = true;
}

function computeHMS(p: DateTime): void {
  if (p.validHMS) return;
  computeJD(p);
  const dayMs = (p.iJD + 43200000) % DAY_MS;
  p.s = (dayMs % 60000) / 1000;
  const dayMin = idiv(dayMs, 60000);
  p.m = dayMin % 60;
  p.h = idiv(dayMin, 60);
  p.rawS = false;
  p.validHMS = true;
}

function computeYmdHms(p: DateTime): void {
  computeYMD(p);
  computeHMS(p);
}

/** 月を 1..12 に収め、はみ出した分を年へ移す。 */
function normalizeMonth(p: DateTime): void {
  const x = p.M > 0 ? idiv(p.M - 1, 12) : idiv(p.M - 12, 12);
  p.Y += x;
  p.M -= x * 12;
}

/** `NNN 単位` の修飾子。上限は、SQLite では float で持つ。 */
const UNITS: ReadonlyMap<string, { readonly limit: number; readonly seconds: number }> = new Map([
  ["second", { limit: Math.fround(4.6427e14), seconds: 1 }],
  ["minute", { limit: Math.fround(7.7379e12), seconds: 60 }],
  ["hour", { limit: Math.fround(1.2897e11), seconds: 3600 }],
  ["day", { limit: 5373485, seconds: 86400 }],
  ["month", { limit: 176546, seconds: 2592000 }],
  ["year", { limit: 14713, seconds: 31536000 }],
]);

/** 数から始まる修飾子 (`±YYYY-MM-DD [HH:MM]`・`±HH:MM[:SS.FFF]`・`NNN 単位`)。 */
function applyOffsetModifier(z: string, p: DateTime): boolean {
  let n = 1;
  for (; n < z.length; n++) {
    if (z[n] === ":" || isSpace(z[n])) break;
    if (z[n] === "-") {
      if (n === 5 && getDigits(z, 1, [{ n: 4, min: 0, max: YEAR_MAX }])) break;
      if (n === 6 && getDigits(z, 1, [{ n: 5, min: 0, max: YEAR_MAX }])) break;
    }
  }
  let r = wholeNumber(z.slice(0, n));
  if (r === null) return false;
  const sign = z[0]!;
  let timeAt = 0;
  let timeSep = n;
  if (z[n] === "-") {
    if (sign !== "+" && sign !== "-") return false;
    const ymd = getDigits(z, 1, [
      { n: n - 1, min: 0, max: YEAR_MAX, sep: "-" },
      { n: 2, min: 0, max: 12, sep: "-" },
      { n: 2, min: 0, max: 31 },
    ]);
    if (!ymd || ymd[1]! >= 12 || ymd[2]! >= 31) return false;
    const dir = sign === "-" ? -1 : 1;
    computeYmdHms(p);
    p.validJD = false;
    p.Y += dir * ymd[0]!;
    p.M += dir * ymd[1]!;
    normalizeMonth(p);
    computeFloor(p);
    computeJD(p);
    p.validHMS = false;
    p.validYMD = false;
    p.iJD += dir * ymd[2]! * DAY_MS;
    const end = n + 6;
    if (end === z.length) return true;
    if (!isSpace(z[end]) || !getDigits(z, end + 1, HH_MM)) return false;
    timeAt = end + 1;
    timeSep = timeAt + 2;
  }
  if (z[timeSep] === ":") {
    if (!isDigit(z[timeAt])) timeAt++;
    const tx = newDateTime();
    if (!parseHhMmSs(z, timeAt, tx)) return false;
    computeJD(tx);
    tx.iJD -= 43200000;
    tx.iJD -= idiv(tx.iJD, DAY_MS) * DAY_MS;
    computeJD(p);
    clearYmdHmsTz(p);
    p.iJD += sign === "-" ? -tx.iJD : tx.iJD;
    return true;
  }

  let unit = asciiFold(z.slice(skipSpaces(z, n)));
  if (unit.length < 3 || unit.length > 10) return false;
  if (unit.endsWith("s")) unit = unit.slice(0, -1);
  computeJD(p);
  const rounder = r < 0 ? -0.5 : 0.5;
  p.nFloor = 0;
  const spec = UNITS.get(unit);
  if (!spec || !(r > -spec.limit && r < spec.limit)) return false;
  if (unit === "month" || unit === "year") {
    const whole = Math.trunc(r);
    computeYmdHms(p);
    if (unit === "month") {
      p.M += whole;
      normalizeMonth(p);
    } else {
      p.Y += whole;
    }
    computeFloor(p);
    p.validJD = false;
    r -= whole;
  }
  computeJD(p);
  p.iJD += Math.trunc(r * 1000 * spec.seconds + rounder);
  clearYmdHmsTz(p);
  return true;
}

/** 修飾子を 1 つ当てる。`idx` は最初の修飾子が 1。読めなければ false (結果は NULL)。 */
function applyModifier(z: string, p: DateTime, idx: number, clock: Clock): boolean {
  if (z === "") return false;
  if (/^[+\-0-9]/.test(z)) return applyOffsetModifier(z, p);
  const word = asciiFold(z);
  if (word.startsWith("weekday ")) {
    const r = wholeNumber(z.slice(8));
    if (r === null || !(r >= 0 && r < 7) || !Number.isInteger(r)) return false;
    computeYmdHms(p);
    p.tz = 0;
    p.validJD = false;
    computeJD(p);
    let day = idiv(p.iJD + 129600000, DAY_MS) % 7;
    if (day > r) day -= 7;
    p.iJD += (r - day) * DAY_MS;
    clearYmdHmsTz(p);
    return true;
  }
  if (word.startsWith("start of ")) {
    if (!p.validJD && !p.validYMD && !p.validHMS) return false;
    computeYMD(p);
    p.validHMS = true;
    p.h = 0;
    p.m = 0;
    p.s = 0;
    p.rawS = false;
    p.tz = 0;
    p.validJD = false;
    switch (word.slice(9)) {
      case "year":
        p.M = 1;
        p.D = 1;
        return true;
      case "month":
        p.D = 1;
        return true;
      case "day":
        return true;
      default:
        return false;
    }
  }
  switch (word) {
    case "auto": {
      if (idx > 1) return false;
      if (!p.rawS || p.validJD) {
        p.rawS = false;
      } else if (p.s >= -210866760000 && p.s <= 253402300799) {
        const r = p.s * 1000 + UNIX_EPOCH_JD_MS;
        clearYmdHmsTz(p);
        p.iJD = Math.trunc(r + 0.5);
        p.validJD = true;
        p.rawS = false;
      }
      return true;
    }
    case "ceiling":
      computeJD(p);
      clearYmdHmsTz(p);
      p.nFloor = 0;
      return true;
    case "floor":
      computeJD(p);
      p.iJD -= p.nFloor * DAY_MS;
      clearYmdHmsTz(p);
      return true;
    case "julianday":
      if (idx > 1 || !p.validJD || !p.rawS) return false;
      p.rawS = false;
      return true;
    case "unixepoch": {
      if (!p.rawS || idx > 1) return false;
      const r = p.s * 1000 + UNIX_EPOCH_JD_MS;
      if (!(r >= 0 && r < MAX_JD_MS + 1)) return false;
      clearYmdHmsTz(p);
      p.iJD = Math.trunc(r + 0.5);
      p.validJD = true;
      p.rawS = false;
      return true;
    }
    // 現地時刻は UTC なので、localtime と utc は値を動かさない。範囲外の数に当てると SQLite は意味のない日付
    // (-4713-11-24 など) を返すが、ここでは誤りのままにする (結果は NULL)。
    case "localtime":
      assertPureAllowed(clock);
      computeJD(p);
      if (!p.isLocal) clearYmdHmsTz(p);
      p.isUtc = false;
      p.isLocal = true;
      return true;
    case "utc":
      assertPureAllowed(clock);
      if (!p.isUtc) {
        computeJD(p);
        if (p.isError) return false;
        // SQLite は状態を作り直すので、前に書いた subsec も消える。
        Object.assign(p, newDateTime(), { iJD: p.iJD, validJD: true, isUtc: true });
      }
      return true;
    case "subsec":
    case "subsecond":
      p.useSubsec = true;
      return true;
    default:
      return false;
  }
}

/** SQLite の C 文字列と同じく、NUL の手前までを読む。 */
function textArg(v: SqlValue): string | null {
  if (v === null) return null;
  let z: string;
  switch (v.tag) {
    case "text":
      z = v.value;
      break;
    case "int":
      z = v.value.toString();
      break;
    case "real":
      z = formatSqliteReal(v.value);
      break;
    case "blob":
      z = new TextDecoder("utf-8", { fatal: false }).decode(v.value);
      break;
  }
  const nul = z.indexOf("\0");
  return nul < 0 ? z : z.slice(0, nul);
}

/** 時刻の引数と修飾子を読む。NULL・読めない文字列・範囲外は null (関数の結果は NULL)。 */
function parseArgs(args: readonly SqlValue[], nowMs: Clock): DateTime | null {
  const p = newDateTime();
  if (args.length === 0) return setToCurrent(p, nowMs) ? p : null;
  const first = args[0]!;
  if (first === null) return null;
  if (first.tag === "int" || first.tag === "real") {
    setRawNumber(p, Number(first.value));
  } else if (!parseDateOrTime(textArg(first)!, p, nowMs)) {
    return null;
  }
  for (let i = 1; i < args.length; i++) {
    const z = textArg(args[i]!);
    if (z === null || !applyModifier(z, p, i, nowMs)) return null;
  }
  computeJD(p);
  if (p.isError || !isValidJD(p.iJD)) return null;
  // `2023-02-31` を `2023-03-03` に直す。
  if (args.length === 1 && p.validYMD && p.D > 28) p.validYMD = false;
  return p;
}

/** C の `%0<width>d` (符号も幅に数える)。 */
const zpad = (n: number, width: number): string =>
  n < 0 ? `-${String(-n).padStart(width - 1, "0")}` : String(n).padStart(width, "0");
const spad = (n: number): string => String(n).padStart(2, " ");

/** 年月日。SQLite の date() は年を 4 桁の数字で書き、負の年だけ符号を前に付ける。 */
const ymdText = (p: DateTime): string =>
  `${p.Y < 0 ? "-" : ""}${zpad(Math.abs(p.Y) % 10000, 4)}-${zpad(p.M, 2)}-${zpad(p.D, 2)}`;

function hmsText(p: DateTime): string {
  const hm = `${zpad(p.h, 2)}:${zpad(p.m, 2)}:`;
  if (!p.useSubsec) return hm + zpad(Math.trunc(p.s), 2);
  const ms = Math.trunc(1000 * p.s + 0.5);
  return `${hm}${zpad(idiv(ms, 1000), 2)}.${zpad(ms % 1000, 3)}`;
}

/**
 * C の `%.16g` (0 以上の値)。正しく四捨五入する。SQLite は 19 桁ほどの近似から丸めるので、ちょうど中間に近い値では
 * ごくまれに 16 桁目が 1 違う。
 */
function g16(x: number): string {
  if (x === 0) return "0";
  if (x >= 1e-4) {
    const s = x.toPrecision(16);
    return s.includes(".") ? s.replace(/\.?0+$/, "") : s;
  }
  const [mant, exp] = x.toExponential(15).split("e-") as [string, string];
  return `${mant.replace(/\.?0+$/, "")}e-${exp.padStart(2, "0")}`;
}

function daysAfterJan01(p: DateTime): number {
  const jan01: DateTime = { ...p, validJD: false, M: 1, D: 1 };
  computeJD(jan01);
  return idiv(p.iJD - jan01.iJD + 43200000, DAY_MS);
}
const daysAfterMonday = (p: DateTime): number => idiv(p.iJD + 43200000, DAY_MS) % 7;
const daysAfterSunday = (p: DateTime): number => idiv(p.iJD + 129600000, DAY_MS) % 7;

/** 同じ週の木曜 (ISO 週の年と番号を決める日)。 */
function thursdayOf(p: DateTime): DateTime {
  const y: DateTime = { ...p, iJD: p.iJD + (3 - daysAfterMonday(p)) * DAY_MS, validYMD: false };
  computeYMD(y);
  return y;
}

/** strftime の変換 1 つ。知らない文字は null (関数の結果は NULL)。 */
function formatField(cf: string | undefined, x: DateTime): string | null {
  switch (cf) {
    case "d": return zpad(x.D, 2);
    case "e": return spad(x.D);
    case "f": return Math.min(x.s, 59.999).toFixed(3).padStart(6, "0");
    case "F": return `${zpad(x.Y, 4)}-${zpad(x.M, 2)}-${zpad(x.D, 2)}`;
    case "G": return zpad(thursdayOf(x).Y, 4);
    case "g": return zpad(thursdayOf(x).Y % 100, 2);
    case "H": return zpad(x.h, 2);
    case "k": return spad(x.h);
    case "I":
    case "l": {
      const h = (x.h > 12 ? x.h - 12 : x.h) || 12;
      return cf === "I" ? zpad(h, 2) : spad(h);
    }
    case "j": return zpad(daysAfterJan01(x) + 1, 3);
    case "J": return g16(x.iJD / DAY_MS);
    case "m": return zpad(x.M, 2);
    case "M": return zpad(x.m, 2);
    case "p": return x.h >= 12 ? "PM" : "AM";
    case "P": return x.h >= 12 ? "pm" : "am";
    case "R": return `${zpad(x.h, 2)}:${zpad(x.m, 2)}`;
    case "s":
      return x.useSubsec
        ? ((x.iJD - UNIX_EPOCH_JD_MS) / 1000).toFixed(3)
        : String(idiv(x.iJD, 1000) - UNIX_EPOCH_JD_MS / 1000);
    case "S": return zpad(Math.trunc(x.s), 2);
    case "T": return `${zpad(x.h, 2)}:${zpad(x.m, 2)}:${zpad(Math.trunc(x.s), 2)}`;
    case "u": return String(daysAfterSunday(x) || 7);
    case "w": return String(daysAfterSunday(x));
    case "U": return zpad(idiv(daysAfterJan01(x) - daysAfterSunday(x) + 7, 7), 2);
    case "V": return zpad(idiv(daysAfterJan01(thursdayOf(x)), 7) + 1, 2);
    case "W": return zpad(idiv(daysAfterJan01(x) - daysAfterMonday(x) + 7, 7), 2);
    case "Y": return zpad(x.Y, 4);
    case "%": return "%";
    default: return null;
  }
}

function strftime(fmt: string, x: DateTime): string | null {
  computeYmdHms(x);
  let out = "";
  for (let i = 0; i < fmt.length; i++) {
    if (fmt[i] !== "%") {
      out += fmt[i];
      continue;
    }
    const field = formatField(fmt[++i], x);
    if (field === null) return null;
    out += field;
  }
  return out;
}

/** d2 に足すと d1 になる差 (`±YYYY-MM-DD HH:MM:SS.SSS`)。 */
function timediff(d1: DateTime, d2: DateTime): string {
  computeYmdHms(d1);
  computeYmdHms(d2);
  const forward = d1.iJD >= d2.iJD;
  const dir = forward ? 1 : -1;
  const recompute = (): void => {
    d2.validJD = false;
    computeJD(d2);
  };
  let Y = dir * (d1.Y - d2.Y);
  if (Y) {
    d2.Y = d1.Y;
    recompute();
  }
  let M = dir * (d1.M - d2.M);
  if (M < 0) {
    Y--;
    M += 12;
  }
  if (M !== 0) {
    d2.M = d1.M;
    recompute();
  }
  while (forward ? d1.iJD < d2.iJD : d1.iJD > d2.iJD) {
    M--;
    if (M < 0) {
      M = 11;
      Y--;
    }
    d2.M -= dir;
    if (d2.M < 1) {
      d2.M = 12;
      d2.Y--;
    } else if (d2.M > 12) {
      d2.M = 1;
      d2.Y++;
    }
    recompute();
  }
  // 残りの日数と時刻を、0000-01-01 からの日時として書き出す。
  d1.iJD = Math.abs(d1.iJD - d2.iJD) + 148699540800000;
  clearYmdHmsTz(d1);
  computeYmdHms(d1);
  return (
    `${forward ? "+" : "-"}${zpad(Y, 4)}-${zpad(M, 2)}-${zpad(d1.D - 1, 2)} ` +
    `${zpad(d1.h, 2)}:${zpad(d1.m, 2)}:${d1.s.toFixed(3).padStart(6, "0")}`
  );
}

/** 日時関数を評価する。`name` は `TIME_FUNCS` の 1 つで、引数の個数は呼び出し側が確かめる。 */
export function evalTimeFunc(
  name: string,
  args: readonly SqlValue[],
  stmtNowMs: number | undefined,
  pureIn?: string,
): SqlValue {
  // CURRENT_* は CHECK の中でも読める (他の場所では束縛の時に断る)。
  const nowMs: Clock =
    pureIn !== undefined && !name.startsWith("current_")
      ? { denied: `non-deterministic use of ${name}() in ${pureIn}` }
      : stmtNowMs;
  if (name === "strftime") {
    const fmt = args.length === 0 ? null : textArg(args[0]!);
    const x = fmt === null ? null : parseArgs(args.slice(1), nowMs);
    const out = x === null ? null : strftime(fmt!, x);
    return out === null ? null : sqlText(out);
  }
  if (name === "timediff") {
    const d1 = parseArgs(args.slice(0, 1), nowMs);
    const d2 = d1 && parseArgs(args.slice(1, 2), nowMs);
    return d1 && d2 ? sqlText(timediff(d1, d2)) : null;
  }
  const x = parseArgs(args, nowMs);
  if (!x) return null;
  switch (name) {
    case "julianday":
      return sqlReal(x.iJD / DAY_MS);
    case "unixepoch":
      return x.useSubsec
        ? sqlReal((x.iJD - UNIX_EPOCH_JD_MS) / 1000)
        : sqlInt(BigInt(idiv(x.iJD, 1000) - UNIX_EPOCH_JD_MS / 1000));
    case "date":
    case "current_date":
      computeYMD(x);
      return sqlText(ymdText(x));
    case "time":
    case "current_time":
      computeHMS(x);
      return sqlText(hmsText(x));
    default:
      computeYmdHms(x);
      return sqlText(`${ymdText(x)} ${hmsText(x)}`);
  }
}
