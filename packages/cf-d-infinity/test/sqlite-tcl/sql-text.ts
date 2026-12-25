// TCL から取り出した SQL の文面を、両方のエンジンへ同じ形で渡すための前処理。
import type { DatabaseSync } from "node:sqlite";
import { Scanner, unquote } from "../../src/sql/lexer";

export interface TextToken {
  kind: string;
  text: string;
  upper: string;
  start: number;
  end: number;
}

/** 文面を字句に分ける。TCL の変数 (`$::x`、`$a(b)`) は、SQLite の tokenize.c と同じく 1 つの引数として読む。 */
export function scan(sql: string): TextToken[] {
  const s = new Scanner(sql);
  const out: TextToken[] = [];
  while (s.next()) {
    const c = sql[s.start]!;
    let kind: string = s.kind;
    if (c === "$" || c === "@" || c === ":" || c === "#") {
      const m = /^[$@:#](?:[A-Za-z0-9_$\u0080-\uffff]|::)+(?:\([^)\s]*\))?/.exec(sql.slice(s.start, s.start + 200));
      if (m) {
        kind = "param";
        s.end = s.start + m[0].length;
      }
    }
    const text = sql.slice(s.start, s.end);
    out.push({ kind, text, upper: kind === "word" ? text.toUpperCase() : "", start: s.start, end: s.end });
  }
  return out;
}

/** 複数の文を 1 文ずつに分ける。CREATE TRIGGER は、sqlite3_complete と同じく `; END ;` までを 1 文とする。 */
export function splitStatements(sql: string): string[] {
  const out: string[] = [];
  let from = -1;
  let words: string[] = [];
  let trigger = false;
  let prev: TextToken | undefined;
  let prev2: TextToken | undefined;
  const push = (end: number) => {
    if (from >= 0) out.push(sql.slice(from, end));
    from = -1;
    words = [];
    trigger = false;
  };
  for (const t of scan(sql)) {
    if (t.text === ";") {
      if (!trigger || (prev?.upper === "END" && prev2?.text === ";")) push(t.start);
    } else {
      if (from < 0) from = t.start;
      if (words.length < 4) {
        words.push(t.upper);
        if (/^CREATE (TEMP |TEMPORARY )?TRIGGER$/.test(words.join(" "))) trigger = true;
      }
    }
    prev2 = prev;
    prev = t;
  }
  push(sql.length);
  return out;
}

export function paramNames(sql: string): string[] {
  return [...new Set(scan(sql).filter((t) => t.kind === "param").map((t) => t.text))];
}

/** 名前の付いた引数を ?1、?2… に付け替える。names は、返した番号の順の元の名前。 */
export function numberParams(sql: string): { sql: string; names: string[] } {
  const names: string[] = [];
  let out = "";
  let at = 0;
  for (const t of scan(sql)) {
    if (t.kind !== "param") continue;
    let i = t.text === "?" ? -1 : names.indexOf(t.text);
    if (i < 0) i = names.push(t.text) - 1;
    out += sql.slice(at, t.start) + "?" + (i + 1);
    at = t.end;
  }
  return { sql: out + sql.slice(at), names };
}

/**
 * SQLite のテストは、二重引用符の文字列 ("abc") を許す設定で書かれている。D∞ とオラクル (と Durable Objects の SQLite) は許さない。
 * オラクルが「文字列のつもりか」と聞いてきた語だけを、単引用符に直す。
 */
export function singleQuoteStrings(db: DatabaseSync, sql: string): string {
  let cur = sql;
  for (let i = 0; i < 200; i++) {
    let name: string | undefined;
    try {
      db.prepare(cur);
      return cur;
    } catch (e) {
      const m = /^no such column: "([\s\S]*)" - should this be a string literal in single-quotes\?$/.exec((e as Error).message);
      if (!m) return cur;
      name = m[1]!;
    }
    let out = "";
    let at = 0;
    const toks = scan(cur);
    for (const [k, t] of toks.entries()) {
      if (t.kind !== "quoted" || t.text[0] !== '"' || unquote(t.text) !== name) continue;
      if (toks[k - 1]?.text === "." || toks[k + 1]?.text === "." || toks[k - 1]?.upper === "AS") continue;
      out += cur.slice(at, t.start) + "'" + name.replaceAll("'", "''") + "'";
      at = t.end;
    }
    if (at === 0) return cur;
    cur = out + cur.slice(at);
  }
  return cur;
}

export interface Tail {
  /** 括弧の外の ORDER BY の項 (字句の並び)。なければ undefined。 */
  readonly orderBy?: readonly (readonly TextToken[])[];
  /** 括弧の外の LIMIT の位置。なければ undefined。 */
  readonly limitAt?: number;
}

/** 括弧の外にある ORDER BY と LIMIT。 */
export function selectTail(toks: readonly TextToken[]): Tail {
  let depth = 0;
  let orderBy: TextToken[][] | undefined;
  let limitAt: number | undefined;
  for (const [i, t] of toks.entries()) {
    if (t.text === "(") depth++;
    else if (t.text === ")") depth--;
    if (depth === 0 && t.upper === "LIMIT") limitAt = t.start;
    else if (depth === 0 && t.upper === "ORDER" && toks[i + 1]?.upper === "BY") orderBy = [[]];
    else if (orderBy && limitAt === undefined) {
      if (depth === 0 && t.text === ",") orderBy.push([]);
      else if (t.upper !== "BY" || orderBy.length > 1 || orderBy[0]!.length > 0) orderBy.at(-1)!.push(t);
    }
  }
  return { ...(orderBy ? { orderBy } : {}), ...(limitAt !== undefined ? { limitAt } : {}) };
}

/**
 * ORDER BY の項が、どれも結果の列を番号か名前で指しているときの、その列の番号。1 つでも式や照合があれば undefined。
 * これで取り出したキーの並びが同じなら、行の順の違いは同順位の中だけである。
 */
export function orderKeyColumns(tail: Tail, columns: readonly string[]): number[] | undefined {
  const out: number[] = [];
  for (const term of tail.orderBy ?? []) {
    const [first, ...rest] = term;
    if (!first || rest.some((t) => !/^(ASC|DESC|NULLS|FIRST|LAST)$/.test(t.upper))) return undefined;
    const i = first.kind === "number" ? Number(first.text) - 1 : columns.findIndex((c) => c.toLowerCase() === foldName(first));
    if (!Number.isInteger(i) || i < 0 || i >= columns.length) return undefined;
    out.push(i);
  }
  return out;
}

const NAME_WORD = /^(IF|NOT|EXISTS|TEMP|TEMPORARY|UNIQUE|VIRTUAL|OR|REPLACE|IGNORE|ABORT|FAIL|ROLLBACK|ONLY)$/;

/** 引用符を外して小文字にした識別子。 */
export const foldName = (t: TextToken): string => (t.kind === "quoted" ? unquote(t.text) : t.text).toLowerCase();

/** CREATE / DROP / ALTER が対象にする名前。ほかの文では undefined。 */
export function ddlTarget(toks: readonly TextToken[]): { verb: string; kind: string; name: string; on?: string } | undefined {
  const verb = toks[0]?.upper ?? "";
  if (verb !== "CREATE" && verb !== "DROP" && verb !== "ALTER") return undefined;
  let i = 1;
  while (NAME_WORD.test(toks[i]?.upper ?? "")) i++;
  const kind = toks[i]?.upper ?? "";
  i++;
  while (NAME_WORD.test(toks[i]?.upper ?? "")) i++;
  if (toks[i + 1]?.text === ".") i += 2;
  const t = toks[i];
  if (!t) return undefined;
  const on = toks.findIndex((x, k) => k > i && x.upper === "ON");
  const onTok = on < 0 ? undefined : toks[on + 1];
  return { verb, kind, name: foldName(t), ...(onTok ? { on: foldName(onTok) } : {}) };
}

/** INSERT / REPLACE / UPDATE / DELETE が書く表。WITH が前に付いてもよい。 */
export function dmlTarget(toks: readonly TextToken[]): string | undefined {
  let depth = 0;
  for (let i = 0; i < toks.length; i++) {
    const t = toks[i]!;
    if (t.text === "(") depth++;
    else if (t.text === ")") depth--;
    if (depth !== 0) continue;
    if (t.upper === "SELECT" || t.upper === "VALUES") return undefined;
    let k = -1;
    if (t.upper === "INTO") k = i + 1;
    else if (t.upper === "DELETE" && toks[i + 1]?.upper === "FROM") k = i + 2;
    else if (t.upper === "UPDATE") {
      k = i + 1;
      if (toks[k]?.upper === "OR") k += 2;
    }
    if (k < 0) continue;
    if (toks[k + 1]?.text === ".") k += 2;
    return toks[k] ? foldName(toks[k]!) : undefined;
  }
  return undefined;
}
