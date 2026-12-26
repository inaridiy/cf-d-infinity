// SQL の文面を、届いた分から文に分ける (load が、ファイルを全部読まずに流すために使う)。
//
// 規則は SQLite の sqlite3_complete (complete.c) と同じ: 文は、引用・注釈の外の `;` で終わる。CREATE TRIGGER の本体の中の `;` では
// 終わらず、`;` の次に END が来て、その次が `;` のところで終わる。`sqlite3` のシェルがファイルを読む分け方である。
// src/sql/lexer.ts の Scanner は文面の全体を持っていないと読めないので、ここは分け目を見つけるだけにし、分けた文の中身は
// Scanner で読む (insertOf)。

import { Scanner } from "../sql/lexer";
import { INT64_MAX, INT64_MIN, type SqlValue } from "../value";

const enum Tk {
  Semi,
  Ws,
  Other,
  Explain,
  Create,
  Temp,
  Trigger,
  End,
}
/** sqlite3_complete の状態の表。1 が「文の切れ目」。行は状態、列は Tk。 */
const NEXT: readonly (readonly number[])[] = [
  [1, 0, 2, 3, 4, 2, 2, 2],
  [1, 1, 2, 3, 4, 2, 2, 2],
  [1, 2, 2, 2, 2, 2, 2, 2],
  [1, 3, 3, 2, 4, 2, 2, 2],
  [1, 4, 2, 2, 2, 4, 5, 2],
  [6, 5, 5, 5, 5, 5, 5, 5],
  [6, 6, 5, 5, 5, 5, 5, 7],
  [1, 7, 5, 5, 5, 5, 5, 5],
];
const KEYWORDS: Readonly<Record<string, Tk>> = {
  create: Tk.Create,
  trigger: Tk.Trigger,
  temp: Tk.Temp,
  temporary: Tk.Temp,
  end: Tk.End,
  explain: Tk.Explain,
};
const enum Mode {
  Normal,
  Quote,
  LineComment,
  BlockComment,
  Word,
}
const isIdChar = (c: number): boolean => (c >= 48 && c <= 57) || (c >= 65 && c <= 90) || (c >= 97 && c <= 122) || c === 95 || c === 36 || c >= 128;

/** ファイルの中の文 1 つ。 */
export interface SplitStatement {
  readonly sql: string;
  /** 文が始まる行 (1 から)。 */
  readonly line: number;
}

export class StatementSplitter {
  private state = 1;
  private mode = Mode.Normal;
  /** 引用を閉じる文字。 */
  private close = "";
  private word = "";
  /** 次の 1 文字を見ないと決まらない、末尾の 1 文字。 */
  private held = "";
  /** 今の文の、前の塊までの文面。 */
  private parts: string[] = [];
  /** 今の文に、空白と注釈でない字句があったか。 */
  private solid = false;
  private line = 1;
  private startLine = 1;

  /** 文面の続きを渡す。ここまでで終わった文を返す。 */
  push(chunk: string): SplitStatement[] {
    return this.scan(this.held + chunk, false);
  }
  /** 文面の終わり。`;` のない最後の文があれば返す (sqlite3 のシェルと同じく、それも実行する)。 */
  end(): SplitStatement[] {
    const out = this.scan(this.held, true);
    const rest = this.parts.join("");
    this.parts = [];
    if (this.solid) out.push({ sql: rest, line: this.startLine });
    this.solid = false;
    return out;
  }

  private token(tk: Tk) {
    if (tk !== Tk.Ws) this.solid = true;
    this.state = NEXT[this.state]![tk]!;
  }
  private endWord() {
    this.token(KEYWORDS[this.word.toLowerCase()] ?? Tk.Other);
    this.word = "";
    this.mode = Mode.Normal;
  }

  private scan(text: string, last: boolean): SplitStatement[] {
    const out: SplitStatement[] = [];
    const n = text.length;
    let start = 0;
    let i = 0;
    this.held = "";
    const lines = (from: number, to: number) => {
      for (let at = text.indexOf("\n", from); at >= 0 && at < to; at = text.indexOf("\n", at + 1)) this.line++;
    };
    let counted = 0;
    /** 文の最初の字句の位置で、その文の行の番号を決める。文面は、そこから始める (前の空白と注釈は捨てる)。 */
    const solidAt = (pos: number) => {
      if (this.solid) return;
      lines(counted, pos);
      counted = pos;
      this.startLine = this.line;
      this.parts = [];
      start = pos;
    };
    scan: while (i < n) {
      switch (this.mode) {
        case Mode.Quote: {
          const e = text.indexOf(this.close, i);
          if (e < 0) i = n;
          else {
            i = e + 1;
            this.mode = Mode.Normal;
          }
          break;
        }
        case Mode.LineComment: {
          const e = text.indexOf("\n", i);
          if (e < 0) i = n;
          else {
            i = e + 1;
            this.mode = Mode.Normal;
          }
          break;
        }
        case Mode.BlockComment: {
          const e = text.indexOf("*/", i);
          if (e >= 0) {
            i = e + 2;
            this.mode = Mode.Normal;
          } else if (!last && text.charCodeAt(n - 1) === 42 && n - 1 >= i) {
            // 末尾の `*` は、次の塊の `/` と合わせて注釈を閉じるかもしれない。
            this.held = "*";
            i = n;
            break scan;
          } else i = n;
          break;
        }
        case Mode.Word: {
          let j = i;
          while (j < n && isIdChar(text.charCodeAt(j))) j++;
          if (this.word.length <= 9) this.word += text.slice(i, Math.min(j, i + 10));
          i = j;
          if (j < n) this.endWord();
          break;
        }
        default: {
          const c = text.charCodeAt(i);
          if (c === 32 || c === 9 || c === 10 || c === 12 || c === 13) i++;
          else if (c === 59) {
            // `;`
            i++;
            const complete = this.solid;
            this.token(Tk.Semi);
            if (this.state === 1) {
              if (complete) {
                this.parts.push(text.slice(start, i));
                out.push({ sql: this.parts.join(""), line: this.startLine });
              }
              this.parts = [];
              this.solid = false;
              start = i;
            }
          } else if (c === 39 || c === 34 || c === 96 || c === 91) {
            // ' " ` [。引用符を 2 つ重ねた所は、閉じてすぐ開くのと同じに読める。
            this.close = c === 91 ? "]" : text[i]!;
            this.mode = Mode.Quote;
            solidAt(i);
            this.token(Tk.Other);
            i++;
          } else if (c === 45 || c === 47) {
            // `--` と `/*` は、次の 1 文字で決まる。
            if (i + 1 >= n && !last) {
              this.held = text[i]!;
              i = n;
              break scan;
            }
            const d = text.charCodeAt(i + 1);
            if (c === 45 && d === 45) {
              this.mode = Mode.LineComment;
              i += 2;
            } else if (c === 47 && d === 42) {
              this.mode = Mode.BlockComment;
              i += 2;
            } else {
              solidAt(i);
              this.token(Tk.Other);
              i++;
            }
          } else if (isIdChar(c)) {
            solidAt(i);
            this.solid = true;
            this.mode = Mode.Word;
          } else {
            solidAt(i);
            this.token(Tk.Other);
            i++;
          }
        }
      }
    }
    if (last && this.mode === Mode.Word) this.endWord();
    const kept = n - this.held.length;
    if (kept > start) this.parts.push(text.slice(start, kept));
    lines(counted, kept);
    return out;
  }
}

// ---- 文の読み方 ----

/** 文の、空白と注釈を除いた先頭の語 (大文字)。語でなければ ""。 */
export function leadingWords(sql: string, count: number): string[] {
  const s = new Scanner(sql);
  const out: string[] = [];
  while (out.length < count && s.next() && s.kind === "word") out.push(sql.slice(s.start, s.end).toUpperCase());
  return out;
}

/** 引用した名前と引用していない名前を、中身にする。 */
function nameOf(sql: string, s: Scanner): string | null {
  const text = sql.slice(s.start, s.end);
  if (s.kind === "word") return text;
  if (s.kind === "quoted") return text[0] === "[" ? text.slice(1, -1) : text.slice(1, -1).replaceAll(text[0]! + text[0]!, text[0]!);
  // SQLite は、名前の位置の文字列も名前として読む。
  if (s.kind === "string") return text.slice(1, -1).replaceAll("''", "'");
  return null;
}

const hexBytes = (hex: string): Uint8Array => {
  const out = new Uint8Array(hex.length >> 1);
  for (let i = 0; i < out.length; i++) out[i] = Number.parseInt(hex.substr(2 * i, 2), 16);
  return out;
};
const utf8 = new TextDecoder("utf-8", { fatal: true });

/** literal だけの 1 行の INSERT。値を束縛の引数にして送れる。 */
export interface LiteralInsert {
  /** 書き先の表の名前 (書いたままの大文字と小文字)。 */
  readonly table: string;
  /** 値を `?` に置き換えた文。 */
  readonly sql: string;
  readonly args: SqlValue[];
}

/**
 * 文が `INSERT [OR …] INTO 表 [(列, …)] VALUES (literal, …)` の 1 行なら、値を取り出す。そうでなければ、表の名前だけ (INSERT で
 * あれば) か null を返す。literal は、NULL、符号つきの 10 進の数、文字列、BLOB と、ダンプが文字列に使う 2 つの形:
 * `CAST(X'…' AS TEXT)` (NUL を含む文字列) と `replace('…', '目印', char(10))` (改行と復帰を含む文字列)。数は SQLite の規則で読む:
 * 小数点も指数もなく int64 に収まれば INTEGER、ほかは REAL。
 */
export function insertOf(sql: string): LiteralInsert | { readonly table: string } | null {
  const s = new Scanner(sql);
  const word = (): string => (s.kind === "word" ? sql.slice(s.start, s.end).toUpperCase() : "");
  const op = (text: string): boolean => s.kind === "op" && s.end - s.start === text.length && sql.startsWith(text, s.start);
  if (!s.next()) return null;
  const begin = s.start;
  const verb = word();
  if (verb !== "INSERT" && verb !== "REPLACE") return null;
  if (!s.next()) return null;
  if (verb === "INSERT" && word() === "OR") {
    if (!s.next() || !s.next()) return null;
  }
  if (word() !== "INTO" || !s.next()) return null;
  let table = nameOf(sql, s);
  if (table === null || !s.next()) return null;
  if (op(".")) {
    // スキーマの名前つき (main.t)。
    if (!s.next()) return null;
    table = nameOf(sql, s);
    if (table === null || !s.next()) return null;
  }
  const named = { table };
  if (op("(")) {
    // 列の名前の並び。名前だけなので、括弧は入れ子にならない。
    for (;;) {
      if (!s.next()) return named;
      if (op(")")) break;
      if (!op(",") && nameOf(sql, s) === null) return named;
    }
    if (!s.next()) return named;
  }
  if (word() !== "VALUES") return named;
  const head = s.end;
  if (!s.next() || !op("(")) return named;
  const args: SqlValue[] = [];
  const string = (): string => sql.slice(s.start + 1, s.end - 1).replaceAll("''", "'");
  /**
   * 今の字句から始まる文字列の値。literal か、`replace(文字列, '目印', char(番号))` (ダンプと `sqlite3 .dump` が、改行と復帰を
   * 含む文字列に使う形。入れ子になる)。そうでなければ undefined。読み終えた最後の字句で止まる。
   */
  const text = (): string | undefined => {
    if (s.kind === "string") return string();
    if (word() !== "REPLACE" || !s.next() || !op("(") || !s.next()) return undefined;
    const inner = text();
    if (inner === undefined || !s.next() || !op(",") || !s.next() || (s.kind as string) !== "string") return undefined;
    const mark = string();
    if (!s.next() || !op(",") || !s.next() || word() !== "CHAR" || !s.next() || !op("(") || !s.next() || (s.kind as string) !== "number") return undefined;
    const code = sql.slice(s.start, s.end);
    if (!/^\d{1,7}$/.test(code) || Number(code) > 0x10ffff) return undefined;
    if (!s.next() || !op(")") || !s.next() || !op(")")) return undefined;
    // SQLite の replace は、空の目印では何も変えない。
    return mark === "" ? inner : inner.replaceAll(mark, String.fromCodePoint(Number(code)));
  };
  for (;;) {
    if (!s.next()) return named;
    let negative = false;
    if (op("-") || op("+")) {
      negative = op("-");
      if (!s.next() || s.kind !== "number") return named;
    }
    const token = sql.slice(s.start, s.end);
    if (s.kind === "number") {
      if (/^\d+$/.test(token)) {
        const v = negative ? -BigInt(token) : BigInt(token);
        args.push(v >= INT64_MIN && v <= INT64_MAX ? { tag: "int", value: v } : { tag: "real", value: Number(v) });
      } else if (/^(\d+\.?\d*|\.\d+)(e[+-]?\d+)?$/i.test(token)) args.push({ tag: "real", value: negative ? -Number(token) : Number(token) });
      else return named;
    } else if (s.kind === "blob") args.push({ tag: "blob", value: hexBytes(token.slice(2, -1)) });
    else if (word() === "NULL") args.push(null);
    else if (word() === "CAST") {
      if (!s.next() || !op("(") || !s.next() || (s.kind as string) !== "blob") return named;
      const bytes = hexBytes(sql.slice(s.start + 2, s.end - 1));
      if (!s.next() || word() !== "AS" || !s.next() || word() !== "TEXT" || !s.next() || !op(")")) return named;
      try {
        args.push({ tag: "text", value: utf8.decode(bytes) });
      } catch {
        // UTF-8 でないバイト列は、文のまま送って、D∞ の CAST に任せる。
        return named;
      }
    } else {
      const value = text();
      if (value === undefined) return named;
      args.push({ tag: "text", value });
    }
    if (!s.next()) return named;
    if (op(")")) break;
    if (!op(",")) return named;
  }
  // 後ろに続くもの (2 行目、ON CONFLICT、RETURNING) があれば、文のまま送る。
  if (s.next() && !(op(";") && !s.next())) return named;
  return { table, sql: `${sql.slice(begin, head)}(${args.map(() => "?").join(",")})`, args };
}
