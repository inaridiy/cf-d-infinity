// FTS5 の組込みトークナイザ (unicode61・ascii・porter・trigram)。
//
// SQLite と同じく UTF-8 のバイト列の上で動く。porter は語をバイト単位で切り詰め、ascii は壊れた UTF-8 もそのまま語にするので、
// JS の文字列の上では同じ語にならない。highlight() と snippet() が使う元の文面での位置も、バイトで数える。

import type { FtsTableSpec } from "../contracts/phase1";
import { SqlError } from "../errors";
import { asciiFold } from "../value";
import { ftsCategoryCodes, ftsCategoryOf, ftsFold, isFtsDiacritic } from "./fts-tables";

/** term は呼出しごとに新しい配列。start と end は、元の文面でのバイト位置。 */
export type FtsTokenSink = (term: Uint8Array, start: number, end: number) => void;

export interface FtsTokenizer {
  tokenize(text: Uint8Array, emit: FtsTokenSink): void;
}

const utf8Encoder = new TextEncoder();
const utf8Decoder = new TextDecoder("utf-8", { fatal: false, ignoreBOM: true });

// ---- UTF-8 の読み書き (SQLite の READ_UTF8 / WRITE_UTF8) ----

/** 1 文字を読んで次の位置を返す読取器。壊れた並びの扱いも SQLite と同じ。 */
class Utf8Reader {
  pos = 0;
  constructor(private readonly src: Uint8Array) {}
  read(): number {
    const { src } = this;
    let c = src[this.pos++]!;
    if (c < 0xc0) return c;
    c = c < 0xe0 ? c & 0x1f : c < 0xf0 ? c & 0x0f : c < 0xf8 ? c & 0x07 : c < 0xfc ? c & 0x03 : c < 0xfe ? c & 0x01 : 0;
    while (this.pos < src.length && (src[this.pos]! & 0xc0) === 0x80) c = ((c << 6) | (src[this.pos++]! & 0x3f)) >>> 0;
    return c < 0x80 || (c & 0xfffff800) >>> 0 === 0xd800 || (c & 0xfffffffe) >>> 0 === 0xfffe ? 0xfffd : c;
  }
}

function pushUtf8(out: number[], c: number): void {
  if (c < 0x80) out.push(c);
  else if (c < 0x800) out.push(0xc0 | (c >> 6), 0x80 | (c & 0x3f));
  else if (c < 0x10000) out.push(0xe0 | (c >> 12), 0x80 | ((c >> 6) & 0x3f), 0x80 | (c & 0x3f));
  else out.push(0xf0 | ((c >> 18) & 0x07), 0x80 | ((c >> 12) & 0x3f), 0x80 | ((c >> 6) & 0x3f), 0x80 | (c & 0x3f));
}

// ---- 構成の引数 ----

const constructorError = (): SqlError => new SqlError("error in tokenizer constructor");

/** `名前 値` の並び。奇数個や知らない名前は SQLite と同じ誤りにする。 */
function* optionPairs(args: readonly string[], known: readonly string[]): Generator<[string, string]> {
  if (args.length % 2) throw constructorError();
  for (let i = 0; i < args.length; i += 2) {
    const name = asciiFold(args[i]!);
    if (!known.includes(name)) throw constructorError();
    yield [name, args[i + 1]!];
  }
}

function digitOption(value: string, max: number): number {
  if (value.length !== 1 || value < "0" || value > String(max)) throw constructorError();
  return Number(value);
}

// ---- unicode61 ----

class Unicode61Tokenizer implements FtsTokenizer {
  private removeDiacritics: 0 | 1 | 2 = 1;
  /** カテゴリの番号ごとの、語の文字か。 */
  private readonly categories = new Uint8Array(32);
  /** ASCII の文字ごとの、語の文字か。 */
  private readonly ascii = new Uint8Array(128);
  /** カテゴリの決める側と逆に扱う、ASCII の外の文字。 */
  private readonly exceptions = new Set<number>();

  constructor(args: readonly string[]) {
    const options = [...optionPairs(args, ["remove_diacritics", "tokenchars", "separators", "categories"])];
    this.setCategories(options.findLast(([name]) => name === "categories")?.[1] ?? "L* N* Co");
    for (const [name, value] of options) {
      if (name === "remove_diacritics") this.removeDiacritics = digitOption(value, 2) as 0 | 1 | 2;
      else if (name !== "categories") this.addExceptions(value, name === "tokenchars" ? 1 : 0);
    }
  }

  private setCategories(list: string): void {
    for (const name of list.split(/[ \t]+/)) {
      if (!name) continue;
      const codes = ftsCategoryCodes(name);
      if (!codes) throw constructorError();
      // SQLite は、1 語でも指定があれば、分類の無い文字 (番号 0) も語の文字にする。
      this.categories[0] = 1;
      for (const code of codes) this.categories[code] = 1;
    }
    for (let cp = 1; cp < 128; cp++) this.ascii[cp] = this.categories[ftsCategoryOf(cp)]!;
  }

  private addExceptions(chars: string, isToken: 0 | 1): void {
    const bytes = utf8Encoder.encode(chars);
    const reader = new Utf8Reader(bytes);
    while (reader.pos < bytes.length) {
      const cp = reader.read();
      if (cp < 128) this.ascii[cp] = isToken;
      else if (this.categories[ftsCategoryOf(cp)] !== isToken && !isFtsDiacritic(cp)) this.exceptions.add(cp);
    }
  }

  private isTokenChar(cp: number): boolean {
    if (cp < 128) return this.ascii[cp] === 1;
    return (this.categories[ftsCategoryOf(cp)] === 1) !== this.exceptions.has(cp);
  }

  tokenize(text: Uint8Array, emit: FtsTokenSink): void {
    const reader = new Utf8Reader(text);
    while (reader.pos < text.length) {
      const start = reader.pos;
      let cp = reader.read();
      if (!this.isTokenChar(cp)) continue;
      const out: number[] = [];
      let end = start;
      for (;;) {
        const folded = ftsFold(cp, this.removeDiacritics);
        if (folded) pushUtf8(out, folded);
        end = reader.pos;
        if (end >= text.length) break;
        cp = reader.read();
        if (this.isTokenChar(cp) || isFtsDiacritic(cp)) continue;
        break;
      }
      emit(Uint8Array.from(out), start, end);
    }
  }
}

// ---- ascii ----

class AsciiTokenizer implements FtsTokenizer {
  /** ASCII の外のバイトは、常に語の一部。 */
  private readonly tokenChars = new Uint8Array(256).fill(1, 128);

  constructor(args: readonly string[]) {
    for (let c = 0; c < 128; c++) this.tokenChars[c] = (c >= 48 && c <= 57) || (c >= 65 && c <= 90) || (c >= 97 && c <= 122) ? 1 : 0;
    for (const [name, value] of optionPairs(args, ["tokenchars", "separators"]))
      for (const b of utf8Encoder.encode(value)) if (b < 128) this.tokenChars[b] = name === "tokenchars" ? 1 : 0;
  }

  tokenize(text: Uint8Array, emit: FtsTokenSink): void {
    for (let i = 0; i < text.length; i++) {
      if (!this.tokenChars[text[i]!]) continue;
      const start = i;
      while (i < text.length && this.tokenChars[text[i]!]) i++;
      const term = text.slice(start, i);
      for (let k = 0; k < term.length; k++) if (term[k]! >= 65 && term[k]! <= 90) term[k]! += 32;
      emit(term, start, i);
    }
  }
}

// ---- porter ----

const PORTER_MAX_TOKEN = 64;
type PorterCond = (b: Uint8Array, n: number) => boolean;
type PorterRule = readonly [suffix: Uint8Array, output: Uint8Array, cond: PorterCond];

const isVowel = (c: number, yIsVowel: boolean): boolean =>
  c === 97 || c === 101 || c === 105 || c === 111 || c === 117 || (yIsVowel && c === 121);

/** 母音の並びと子音の並びの 1 組を読み飛ばした位置。組が無ければ 0。 */
function gobbleVC(b: Uint8Array, from: number, n: number, prevCons: boolean): number {
  let cons = prevCons;
  let i = from;
  for (; i < n; i++) if (!(cons = !isVowel(b[i]!, cons))) break;
  for (i++; i < n; i++) if ((cons = !isVowel(b[i]!, cons))) return i + 1;
  return 0;
}
const measureGt0: PorterCond = (b, n) => gobbleVC(b, 0, n, false) > 0;
const measureGt1: PorterCond = (b, n) => {
  const first = gobbleVC(b, 0, n, false);
  return first > 0 && gobbleVC(b, first, n, true) > 0;
};
const measureEq1: PorterCond = (b, n) => {
  const first = gobbleVC(b, 0, n, false);
  return first > 0 && gobbleVC(b, first, n, true) === 0;
};
/** 子音・母音・子音で終わり、最後が w / x / y でない。 */
const endsCvc: PorterCond = (b, n) => {
  const last = b[n - 1];
  if (last === 119 || last === 120 || last === 121) return false;
  let mask = 0;
  let cons = false;
  for (let i = 0; i < n; i++) {
    cons = !isVowel(b[i]!, cons);
    mask = ((mask << 1) | (cons ? 1 : 0)) & 7;
  }
  return mask === 5;
};
const hasVowel: PorterCond = (b, n) => {
  for (let i = 0; i < n; i++) if (isVowel(b[i]!, i > 0)) return true;
  return false;
};
const measureGt1AfterSt: PorterCond = (b, n) => (b[n - 1] === 115 || b[n - 1] === 116) && measureGt1(b, n);

const porterRules = (cond: PorterCond, spec: string, overrides: Readonly<Record<string, PorterCond>> = {}): PorterRule[] =>
  spec.split(" ").map((rule) => {
    const [suffix, output] = rule.split(":") as [string, string];
    return [utf8Encoder.encode(suffix), utf8Encoder.encode(output), overrides[suffix] ?? cond];
  });

const PORTER_STEP_1B = porterRules(hasVowel, "eed:ee ed: ing:", { eed: measureGt0 });
const PORTER_STEP_1B2 = porterRules(() => true, "at:ate bl:ble iz:ize");
const PORTER_STEP_2 = porterRules(
  measureGt0,
  "ational:ate tional:tion enci:ence anci:ance izer:ize logi:log bli:ble alli:al entli:ent eli:e ousli:ous ization:ize " +
    "ation:ate ator:ate alism:al iveness:ive fulness:ful ousness:ous aliti:al iviti:ive biliti:ble",
);
const PORTER_STEP_3 = porterRules(measureGt0, "ical:ic ness: icate:ic iciti:ic ful: ative: alize:al");
const PORTER_STEP_4 = porterRules(
  measureGt1,
  "al: ance: ence: er: ic: able: ible: ant: ement: ment: ent: ion: ou: ism: ate: iti: ous: ive: ize:",
  { ion: measureGt1AfterSt },
);

/** 語幹を作る間の作業領域。規則は、末尾が一致した最初の 1 つだけを見る。 */
class PorterStem {
  readonly b = new Uint8Array(PORTER_MAX_TOKEN + 8);
  n: number;
  constructor(term: Uint8Array) {
    this.b.set(term);
    this.n = term.length;
  }
  at(back: number): number {
    return this.b[this.n - back] ?? -1;
  }
  /** 一致した規則。条件を満たさず何も変えなかったときは undefined。 */
  apply(rules: readonly PorterRule[]): PorterRule | undefined {
    const { b } = this;
    for (const rule of rules) {
      const [suffix, output, cond] = rule;
      const stem = this.n - suffix.length;
      if (stem <= 0 || !suffix.every((c, i) => b[stem + i] === c)) continue;
      if (!cond(b, stem)) return undefined;
      b.set(output, stem);
      this.n = stem + output.length;
      return rule;
    }
    return undefined;
  }
}

function porterStem(term: Uint8Array): Uint8Array {
  if (term.length > PORTER_MAX_TOKEN || term.length < 3) return term;
  const s = new PorterStem(term);
  const { b } = s;
  // 1a: 複数形。
  if (s.at(1) === 115) {
    if (s.at(2) === 101) s.n -= (s.n > 4 && s.at(4) === 115 && s.at(3) === 115) || (s.n > 3 && s.at(3) === 105) ? 2 : 1;
    else if (s.at(2) !== 115) s.n -= 1;
  }
  // 1b: -ed と -ing。落としたときだけ、語幹の末尾を整える。
  const dropped = s.apply(PORTER_STEP_1B);
  if (dropped && dropped !== PORTER_STEP_1B[0] && !s.apply(PORTER_STEP_1B2)) {
    const c = s.at(1);
    if (!isVowel(c, false) && c !== 108 && c !== 115 && c !== 122 && c === s.at(2)) s.n--;
    else if (measureEq1(b, s.n) && endsCvc(b, s.n)) b[s.n++] = 101;
  }
  // 1c
  if (s.at(1) === 121 && hasVowel(b, s.n - 1)) b[s.n - 1] = 105;
  s.apply(PORTER_STEP_2);
  s.apply(PORTER_STEP_3);
  s.apply(PORTER_STEP_4);
  // 5a と 5b
  if (s.at(1) === 101 && (measureGt1(b, s.n - 1) || (measureEq1(b, s.n - 1) && !endsCvc(b, s.n - 1)))) s.n--;
  if (s.n > 1 && s.at(1) === 108 && s.at(2) === 108 && measureGt1(b, s.n - 1)) s.n--;
  return b.slice(0, s.n);
}

class PorterTokenizer implements FtsTokenizer {
  private readonly base: FtsTokenizer;
  constructor(args: readonly string[]) {
    const Base = TOKENIZERS.get(asciiFold(args[0] ?? "unicode61"));
    if (!Base) throw constructorError();
    this.base = new Base(args.slice(1));
  }
  tokenize(text: Uint8Array, emit: FtsTokenSink): void {
    this.base.tokenize(text, (term, start, end) => emit(porterStem(term), start, end));
  }
}

// ---- trigram ----

class TrigramTokenizer implements FtsTokenizer {
  private caseSensitive = false;
  private removeDiacritics: 0 | 2 = 0;

  constructor(args: readonly string[]) {
    for (const [name, value] of optionPairs(args, ["case_sensitive", "remove_diacritics"])) {
      if (name === "case_sensitive") this.caseSensitive = digitOption(value, 1) === 1;
      else this.removeDiacritics = digitOption(value, 2) ? 2 : 0;
    }
    if (this.caseSensitive && this.removeDiacritics) throw constructorError();
  }

  tokenize(text: Uint8Array, emit: FtsTokenSink): void {
    const reader = new Utf8Reader(text);
    const window: { readonly start: number; readonly bytes: readonly number[] }[] = [];
    for (;;) {
      // 0 になる文字 (NUL と、落とした区別符号) は飛ばす。
      let start = 0;
      let cp = 0;
      while (cp === 0 && (start = reader.pos) < text.length) {
        cp = reader.read();
        if (!this.caseSensitive) cp = ftsFold(cp, this.removeDiacritics);
      }
      if (window.length === 3) {
        emit(Uint8Array.from(window.flatMap((c) => c.bytes)), window[0]!.start, start);
        window.shift();
      }
      if (cp === 0) return;
      const bytes: number[] = [];
      pushUtf8(bytes, cp);
      window.push({ start, bytes });
    }
  }
}

const TOKENIZERS: ReadonlyMap<string, new (args: readonly string[]) => FtsTokenizer> = new Map<
  string,
  new (args: readonly string[]) => FtsTokenizer
>([
  ["unicode61", Unicode61Tokenizer],
  ["ascii", AsciiTokenizer],
  ["porter", PorterTokenizer],
  ["trigram", TrigramTokenizer],
]);

/** `tokenize=` の語の並びからトークナイザを作る。誤りは SQLite と同じ文面で投げる。 */
export function createFtsTokenizer(args: readonly string[]): FtsTokenizer {
  const name = args[0] ?? "unicode61";
  const Tokenizer = TOKENIZERS.get(asciiFold(name));
  if (!Tokenizer) throw new SqlError(`no such tokenizer: ${name}`);
  return new Tokenizer(args.slice(1));
}

const compiled = new WeakMap<FtsTableSpec, FtsTokenizer>();

/** 表の定義に対するトークナイザ。1 つの定義につき 1 度だけ作る。 */
export function ftsTokenizerOf(spec: FtsTableSpec): FtsTokenizer {
  let tokenizer = compiled.get(spec);
  if (!tokenizer) {
    tokenizer = createFtsTokenizer(ftsTokenizeArgs(spec));
    compiled.set(spec, tokenizer);
  }
  return tokenizer;
}

function ftsTokenizeArgs(spec: FtsTableSpec): readonly string[] {
  if (spec.tokenize) return spec.tokenize;
  return spec.tokenizer === "trigram"
    ? ["trigram", "case_sensitive", String(spec.caseSensitive ?? 0)]
    : ["unicode61", "remove_diacritics", String(spec.removeDiacritics ?? 1)];
}

/** 語を文字列で返す。語のバイト列が要らない所 (テスト) のためのもの。 */
export function tokenizeFtsText(text: string, spec: FtsTableSpec): string[] {
  const out: string[] = [];
  ftsTokenizerOf(spec).tokenize(utf8Encoder.encode(text), (term) => out.push(utf8Decoder.decode(term)));
  return out;
}
