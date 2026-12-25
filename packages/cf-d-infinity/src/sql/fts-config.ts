// `CREATE VIRTUAL TABLE ... USING fts5(...)` の引数の読み取り。
//
// 引数は SQL ではなくモジュールが読む文面なので、SQLite の fts5_config.c と同じ読み方をする。オプション名は前方一致で省略でき
// (`tok=porter`)、値は 1 語か引用符の 1 つだけで、空白として飛ばすのは半角空白だけである。誤りの文面も同じにする。

import { createFtsTokenizer } from "../codec/fts-tokenizer";
import { SqlError } from "../errors";
import { asciiFold } from "../value";
import { tokenize } from "./lexer";

export interface Fts5Config {
  readonly columns: readonly { readonly name: string; readonly indexed: boolean }[];
  /** `tokenize=` の語の並び。指定が無ければ空 (unicode61)。 */
  readonly tokenize: readonly string[];
  /** 外部コンテンツ表の名前。空文字列は contentless。 */
  readonly content?: string;
  readonly contentRowid?: string;
  readonly contentlessDelete: boolean;
  readonly contentlessUnindexed: boolean;
  readonly columnsize: boolean;
  readonly locale: boolean;
  readonly tokendata: boolean;
  readonly detail: "full" | "column" | "none";
  /** `prefix=` の長さ。 */
  readonly prefix: readonly number[];
}

const MAX_PREFIX_INDEXES = 31;

const isBareword = (c: number): boolean =>
  (c >= 48 && c <= 57) || (c >= 65 && c <= 90) || (c >= 97 && c <= 122) || c === 95 || c === 0x1a || c >= 128;

function skipSpaces(s: string, i: number): number {
  while (s[i] === " ") i++;
  return i;
}

/** 語の次の位置。語が無ければ undefined。 */
function skipBareword(s: string, i: number): number | undefined {
  const start = i;
  while (i < s.length && isBareword(s.charCodeAt(i))) i++;
  return i > start ? i : undefined;
}

/** 引用符で始まる語を外す。閉じていなければ、終わりまでを中身とする (SQLite と同じ)。 */
function dequote(s: string, i: number): { text: string; next: number } {
  const close = s[i] === "[" ? "]" : s[i]!;
  let text = "";
  for (i++; i < s.length; i++) {
    if (s[i] !== close) text += s[i];
    else if (s[i + 1] === close) text += s[i++];
    else return { text, next: i + 1 };
  }
  return { text, next: i };
}

function word(s: string, i: number): { text: string; next: number; quoted: boolean } | undefined {
  if (s[i] !== undefined && "\"'[`".includes(s[i]!)) return { ...dequote(s, i), quoted: true };
  const next = skipBareword(s, i);
  return next === undefined ? undefined : { text: s.slice(i, next), next, quoted: false };
}

/** `'...'` の次の位置。閉じていなければ undefined。 */
function skipStringLiteral(s: string, i: number): number | undefined {
  for (i++; i < s.length; i++) {
    if (s[i] !== "'") continue;
    if (s[i + 1] !== "'") return i + 1;
    i++;
  }
  return undefined;
}

function parseTokenizeArgs(value: string): string[] {
  const args: string[] = [];
  for (let i = 0; i < value.length; ) {
    i = skipSpaces(value, i);
    const next = value[i] === "'" ? skipStringLiteral(value, i) : skipBareword(value, i);
    if (next === undefined) throw new SqlError("parse error in tokenize directive");
    args.push(value[i] === "'" ? dequote(value, i).text : value.slice(i, next));
    i = skipSpaces(value, next);
  }
  return args;
}

function parsePrefix(value: string, out: number[]): void {
  for (let i = 0, first = true; ; first = false) {
    i = skipSpaces(value, i);
    if (!first && value[i] === ",") i = skipSpaces(value, i + 1);
    else if (i >= value.length) return;
    if (!/[0-9]/.test(value[i] ?? "")) throw new SqlError("malformed prefix=... directive");
    if (out.length === MAX_PREFIX_INDEXES) throw new SqlError(`too many prefix indexes (max ${MAX_PREFIX_INDEXES})`);
    let n = 0;
    while (n < 1000 && /[0-9]/.test(value[i] ?? "")) n = n * 10 + Number(value[i++]);
    if (n <= 0 || n >= 1000) throw new SqlError("prefix length out of range (max 999)");
    out.push(n);
  }
}

function parseFlag(name: string, value: string): boolean {
  if (value !== "0" && value !== "1") throw new SqlError(`malformed ${name}=... directive`);
  return value === "1";
}

/** SQLite が前方一致で調べる順。`c=` は content に、`t=` は tokenize になる。 */
const OPTIONS = [
  "prefix",
  "tokenize",
  "content",
  "contentless_delete",
  "contentless_unindexed",
  "content_rowid",
  "columnsize",
  "locale",
  "detail",
  "tokendata",
] as const;

/** 仮想表の引数を、最も外側のカンマで分ける。空の引数は SQLite と同じく捨てる。 */
function splitModuleArgs(rawText: string): string[] {
  const args: string[] = [];
  let start = -1;
  let end = 0;
  let depth = 0;
  for (const t of tokenize(rawText)) {
    if (t.kind === "eof" || (depth === 0 && t.kind === "op" && t.text === ",")) {
      if (start >= 0) args.push(rawText.slice(start, end));
      start = -1;
      continue;
    }
    if (t.kind === "op" && t.text === "(") depth++;
    else if (t.kind === "op" && t.text === ")") depth--;
    if (start < 0) start = t.start;
    end = t.end;
  }
  return args;
}

/** 1 つの引数を、列の定義か `オプション=値` に分ける。 */
function parseArg(arg: string): { readonly name: string; readonly value?: string; readonly option: boolean } {
  const fail = (): SqlError => new SqlError(`parse error in "${arg}"`);
  const head = word(arg, 0);
  if (!head) throw fail();
  let i = skipSpaces(arg, head.next);
  const option = arg[i] === "=";
  if (option) {
    if (head.quoted) throw fail();
    i = skipSpaces(arg, i + 1);
  }
  if (i >= arg.length) return { name: head.text, option };
  const value = word(arg, i);
  if (!value || value.next < arg.length) throw fail();
  return { name: head.text, value: value.text, option };
}

export function parseFts5Config(tableName: string, rawText: string): Fts5Config {
  if (asciiFold(tableName) === "rank") throw new SqlError(`reserved fts5 table name: ${tableName}`);
  const columns: { name: string; indexed: boolean }[] = [];
  const prefix: number[] = [];
  let tokenizeArgs: string[] | undefined;
  let content: string | undefined;
  let contentRowid: string | undefined;
  let detail: Fts5Config["detail"] = "full";
  const flags = { contentlessDelete: false, contentlessUnindexed: false, columnsize: true, locale: false, tokendata: false };

  const setOption = (name: string, value: string): void => {
    const key = asciiFold(name);
    switch (OPTIONS.find((o) => o.startsWith(key))) {
      case "prefix":
        return parsePrefix(value, prefix);
      case "tokenize":
        if (tokenizeArgs) throw new SqlError("multiple tokenize=... directives");
        tokenizeArgs = parseTokenizeArgs(value);
        return;
      case "content":
        if (content !== undefined) throw new SqlError("multiple content=... directives");
        content = value;
        return;
      case "contentless_delete":
        flags.contentlessDelete = parseFlag("contentless_delete", value);
        return;
      case "contentless_unindexed":
        // SQLite はここで contentless_delete の名前を出す。
        flags.contentlessUnindexed = parseFlag("contentless_delete", value);
        return;
      case "content_rowid":
        if (contentRowid !== undefined) throw new SqlError("multiple content_rowid=... directives");
        contentRowid = value;
        return;
      case "columnsize":
        flags.columnsize = parseFlag("columnsize", value);
        return;
      case "locale":
        flags.locale = parseFlag("locale", value);
        return;
      case "detail": {
        const found = (["none", "full", "columns"] as const).filter((d) => d.startsWith(asciiFold(value)));
        if (found.length !== 1) throw new SqlError("malformed detail=... directive");
        detail = found[0] === "columns" ? "column" : found[0]!;
        return;
      }
      case "tokendata":
        flags.tokendata = parseFlag("tokendata", value);
        return;
      case undefined:
        throw new SqlError(`unrecognized option: "${name}"`);
    }
  };

  for (const arg of splitModuleArgs(rawText)) {
    const { name, value, option } = parseArg(arg);
    if (option) {
      setOption(name, value ?? "");
      continue;
    }
    const folded = asciiFold(name);
    if (folded === "rank" || folded === "rowid") throw new SqlError(`reserved fts5 column name: ${name}`);
    if (value !== undefined && asciiFold(value) !== "unindexed") throw new SqlError(`unrecognized column option: ${value}`);
    columns.push({ name, indexed: value === undefined });
  }
  if (flags.contentlessDelete && content !== "") throw new SqlError("contentless_delete=1 requires a contentless table");
  if (flags.contentlessDelete && !flags.columnsize) throw new SqlError("contentless_delete=1 is incompatible with columnsize=0");
  if (flags.contentlessUnindexed && content !== "") throw new SqlError("contentless_unindexed=1 requires a contentless table");
  createFtsTokenizer(tokenizeArgs ?? []);
  // 表と同じ名前の隠し列があるので、列の名前は表の名前とも重ねられない。
  const names = [tableName, ...columns.map((c) => c.name)].map(asciiFold);
  if (columns.length === 0 || new Set(names).size < names.length) throw new SqlError(`vtable constructor failed: ${tableName}`);
  return { columns, tokenize: tokenizeArgs ?? [], content, contentRowid, detail, prefix, ...flags };
}
