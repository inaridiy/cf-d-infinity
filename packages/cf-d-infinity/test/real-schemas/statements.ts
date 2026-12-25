// 実アプリの .sql を文に分け、使っている機能を数え、D∞ が断る句だけを外す。どれも字句 (src/sql/lexer.ts の Scanner) で読む。

import { Scanner } from "../../src/sql/lexer";

export interface Tok {
  readonly kind: string;
  readonly text: string;
  readonly upper: string;
  readonly start: number;
  readonly end: number;
}

export function lex(sql: string): Tok[] {
  const out: Tok[] = [];
  const sc = new Scanner(sql);
  while (sc.next()) {
    const text = sql.slice(sc.start, sc.end);
    out.push({ kind: sc.kind, text, upper: sc.kind === "word" ? text.toUpperCase() : "", start: sc.start, end: sc.end });
  }
  return out;
}

/** `;` で文に分ける。CREATE TRIGGER の本体 (BEGIN … END) の中の `;` では切らない。注釈だけの断片は捨てる。 */
export function splitStatements(sql: string): string[] {
  const out: string[] = [];
  let cur: Tok[] = [];
  let trigger = false;
  let caseDepth = 0;
  let bodyEnded = false; // 直前の字句が、CASE ではなく引き金の本体を閉じる END か
  const flush = (): void => {
    if (cur.length > 0) out.push(sql.slice(cur[0]!.start, cur[cur.length - 1]!.end));
    cur = [];
    trigger = false;
    caseDepth = 0;
    bodyEnded = false;
  };
  for (const t of lex(sql)) {
    if (t.kind === "op" && t.text === ";") {
      if (!trigger || bodyEnded) flush();
      else cur.push(t);
      continue;
    }
    cur.push(t);
    if (cur.length <= 3 && cur[0]!.upper === "CREATE" && t.upper === "TRIGGER") trigger = true;
    if (trigger && t.upper === "CASE") caseDepth++;
    bodyEnded = trigger && t.upper === "END" && caseDepth === 0;
    if (trigger && t.upper === "END" && caseDepth > 0) caseDepth--;
  }
  flush();
  return out;
}

/** 識別子の引用を外す。 */
export function bare(t: Tok | undefined): string {
  if (!t) return "";
  if (t.kind === "quoted") return t.text.slice(1, -1);
  return t.text;
}

/** toks[i] が `(` のとき、対応する `)` の添字を返す。 */
function closeParen(toks: readonly Tok[], i: number): number {
  let depth = 0;
  for (let j = i; j < toks.length; j++) {
    if (toks[j]!.text === "(") depth++;
    else if (toks[j]!.text === ")" && --depth === 0) return j;
  }
  return toks.length - 1;
}

/** D∞ が断る表定義の句のうち、外しても表が作れるもの。 */
export type StripKind = "check" | "foreign-key" | "generated" | "strict" | "constraint-on-conflict";

/** 指定した種類の句を文から外す。外す物がなければ null を返す。 */
export function strip(sql: string, kind: StripKind): string | null {
  const toks = lex(sql);
  const cuts: [number, number][] = [];
  const up = (i: number): string => toks[i]?.upper ?? "";
  // 直前の `CONSTRAINT 名` も一緒に外す。
  const from = (i: number): number => (up(i - 2) === "CONSTRAINT" ? i - 2 : i);
  for (let i = 0; i < toks.length; i++) {
    let end = -1;
    if (kind === "check" && up(i) === "CHECK" && toks[i + 1]?.text === "(") {
      end = closeParen(toks, i + 1);
    } else if (kind === "generated" && up(i) === "AS" && toks[i + 1]?.text === "(") {
      end = closeParen(toks, i + 1);
      if (up(end + 1) === "STORED" || up(end + 1) === "VIRTUAL") end++;
      cuts.push([up(i - 2) === "GENERATED" ? i - 2 : i, end]);
      i = end;
      continue;
    } else if (kind === "foreign-key" && (up(i) === "REFERENCES" || (up(i) === "FOREIGN" && up(i + 1) === "KEY"))) {
      let j = i;
      if (up(i) === "FOREIGN") j = closeParen(toks, i + 2) + 1;
      j += 1; // 親の表の名前
      if (toks[j + 1]?.text === "(") j = closeParen(toks, j + 1);
      for (;;) {
        if (up(j + 1) === "ON" && (up(j + 2) === "DELETE" || up(j + 2) === "UPDATE")) {
          j += up(j + 3) === "SET" || up(j + 3) === "NO" ? 4 : 3;
        } else if (up(j + 1) === "MATCH") j += 2;
        else if (up(j + 1) === "NOT" && up(j + 2) === "DEFERRABLE") j += 2;
        else if (up(j + 1) === "DEFERRABLE") j += 1;
        else if (up(j + 1) === "INITIALLY") j += 2;
        else break;
      }
      end = j;
    } else if (kind === "constraint-on-conflict" && up(i) === "ON" && up(i + 1) === "CONFLICT") {
      cuts.push([i, i + 2]);
      i += 2;
      continue;
    }
    if (end >= 0) {
      cuts.push([from(i), end]);
      i = end;
    }
  }
  if (kind === "strict") {
    let depth = 0;
    let closed = -1;
    toks.forEach((t, i) => {
      if (t.text === "(") depth++;
      else if (t.text === ")" && --depth === 0) closed = i;
    });
    const at = toks.findIndex((t, i) => i > closed && t.upper === "STRICT");
    if (at < 0) return null;
    // `STRICT, WITHOUT ROWID` と `WITHOUT ROWID, STRICT` の、余るコンマも外す。
    cuts.push([toks[at - 1]?.text === "," ? at - 1 : at, toks[at - 1]?.text !== "," && toks[at + 1]?.text === "," ? at + 1 : at]);
  }
  if (cuts.length === 0) return null;
  const gone = new Set<number>();
  for (const [a, b] of cuts) for (let i = a; i <= b; i++) gone.add(i);
  // 表の制約を丸ごと外すと、前後のコンマが余る。`, ,`・`, )`・`( ,` になったコンマを外す。
  const kept = toks.map((t, i) => ({ t, i })).filter((x) => !gone.has(x.i));
  const out: Tok[] = [];
  for (const { t } of kept) {
    const prev = out[out.length - 1];
    if (prev?.text === "," && (t.text === "," || t.text === ")")) out.pop();
    if (t.text === "," && prev?.text === "(") continue;
    out.push(t);
  }
  while (out[out.length - 1]?.text === ",") out.pop();
  // 元の空白を残す。字句ごとに空白を入れると、式の文面 (`-1` が `- 1`) が変わる。
  return out.map((t, i) => (i > 0 && out[i - 1]!.end === t.start ? "" : i > 0 ? " " : "") + t.text).join("");
}

/** 文字列を '' に、識別子を小文字にそろえた、正規表現で見るための文面。 */
function normalized(toks: readonly Tok[]): string {
  return toks
    .map((t) => (t.kind === "string" ? "''" : t.kind === "quoted" ? "id" : t.kind === "word" ? t.upper : t.text))
    .join(" ");
}

const isFuncName = (toks: readonly Tok[], i: number): boolean =>
  toks[i]!.kind === "word" && toks[i + 1]?.text === "(" && !["INTO", "TABLE", "REFERENCES", "ON", "UPDATE", "EXISTS", "USING", "INDEX"].includes(toks[i - 1]?.upper ?? "");

/** 文が使っている機能の名前。アプリごとの利用を数えるために使う。`functions` は SQLite が持つ関数の名前。 */
export function featuresOf(sql: string, functions: ReadonlySet<string>): Set<string> {
  const toks = lex(sql);
  const n = normalized(toks);
  const out = new Set<string>();
  const test = (name: string, re: RegExp): void => {
    if (re.test(n)) out.add(name);
  };
  if (/^CREATE (TEMP |TEMPORARY )?TABLE/.test(n) || /^ALTER TABLE/.test(n)) {
    for (const m of n.matchAll(/REFERENCES \S+(?: \.\s\S+)?(?: \( [^)]*\))?((?: ON (?:DELETE|UPDATE) (?:CASCADE|RESTRICT|SET NULL|SET DEFAULT|NO ACTION))*)/g)) {
      out.add("foreign key");
      for (const a of m[1]!.matchAll(/ON (DELETE|UPDATE) (CASCADE|RESTRICT|SET NULL|SET DEFAULT|NO ACTION)/g)) out.add(`foreign key ON ${a[1]} ${a[2]}`);
    }
    test("CHECK", /\bCHECK \(/);
    test("generated column", /\bAS \(.*\)( STORED| VIRTUAL)?|GENERATED ALWAYS/);
    if (out.has("generated column") && /^CREATE (TEMP )?TABLE .* AS (SELECT|WITH)/.test(n) && !/GENERATED ALWAYS/.test(n)) out.delete("generated column");
    test("STRICT", /\)[^()]*\bSTRICT\b[^()]*$/);
    test("WITHOUT ROWID", /\bWITHOUT ROWID\b/);
    test("AUTOINCREMENT", /\bAUTOINCREMENT\b/);
    test("deferrable foreign key", /(?<!NOT )\bDEFERRABLE INITIALLY DEFERRED\b/);
    test("COLLATE NOCASE column", /COLLATE NOCASE/);
    for (const m of n.matchAll(/\bDEFAULT (\( )?([+-] )?(\S+)( \()?/g)) {
      const v = m[3]!;
      if (/^(CURRENT_\w+)$/.test(v)) out.add(`default ${v}`);
      else if (m[1]) out.add(m[4] ? `default (${v.toLowerCase()}(…))` : "default (expression)");
      else if (v === "''" ) out.add("default text");
      else if (/^[\d.]/.test(v)) out.add("default number");
      else if (/^(TRUE|FALSE)$/.test(v)) out.add("default TRUE/FALSE");
      else if (v === "NULL") out.add("default NULL");
      else out.add(`default other (${v === "id" ? '"quoted"' : v.toLowerCase()})`);
    }
  }
  test("CREATE TABLE AS SELECT", /^CREATE (TEMP |TEMPORARY )?TABLE (IF NOT EXISTS )?\S+ AS\b/);
  test("TEMP table", /^CREATE (TEMP|TEMPORARY) /);
  test("ALTER TABLE ADD COLUMN", /^ALTER TABLE \S+ ADD\b/);
  test("ALTER TABLE DROP COLUMN", /^ALTER TABLE \S+ DROP\b/);
  test("ALTER TABLE RENAME COLUMN", /^ALTER TABLE \S+ RENAME (?!TO )/);
  test("ALTER TABLE RENAME TO", /^ALTER TABLE \S+ RENAME TO /);
  if (/^CREATE (UNIQUE )?INDEX/.test(n)) {
    if (/\) WHERE /.test(n)) out.add("partial index");
    const open = toks.findIndex((t) => t.text === "(");
    const body = normalized(toks.slice(open + 1, closeParen(toks, open)));
    if (/[()+*/|]|->|\bCASE\b/.test(body)) out.add("expression index");
  }
  test("view", /^CREATE (TEMP |TEMPORARY )?VIEW/);
  test("trigger", /^(CREATE (TEMP |TEMPORARY )?|DROP )TRIGGER/);
  if (/^CREATE VIRTUAL TABLE/.test(n)) {
    const mod = toks[toks.findIndex((t) => t.upper === "USING") + 1]?.text.toLowerCase() ?? "?";
    out.add(`virtual table ${mod}`);
    if (mod === "fts5") {
      if (/ CONTENT = '' /.test(`${n} `) ) out.add(/content\s*=\s*(''|"")/i.test(sql) ? "fts5 contentless" : "fts5 external content");
      else if (/content\s*=/i.test(sql)) out.add("fts5 external content");
      const tk = /tokenize\s*=\s*(['"])(.*?)\1/is.exec(sql)?.[2] ?? /tokenize\s*=\s*(\w+)/i.exec(sql)?.[1];
      out.add(`fts5 tokenizer ${tk ? tk.replace(/\s+/g, " ").toLowerCase() : "(default)"}`);
      if (/\bprefix\s*=/i.test(sql)) out.add("fts5 prefix");
    }
  }
  test("OVER (window function)", /\bOVER\b/);
  test("WITH RECURSIVE", /\bWITH RECURSIVE\b/);
  test("CTE", /\bWITH \S+( \([^)]*\))? AS\b/);
  if (/^(WITH|INSERT|REPLACE)/.test(n) && /\b(INSERT|REPLACE)\b/.test(n)) {
    test("INSERT OR REPLACE / REPLACE INTO", /\bINSERT OR REPLACE\b|^REPLACE INTO/);
    test("INSERT OR IGNORE", /\bINSERT OR IGNORE\b/);
    test("INSERT … SELECT", /\bINSERT\b.*\bSELECT\b/);
    test("ON CONFLICT DO NOTHING (no target)", /ON CONFLICT DO NOTHING/);
    test("ON CONFLICT (…) DO NOTHING", /ON CONFLICT \([^)]*\)( WHERE .*)? DO NOTHING/);
    test("ON CONFLICT (…) DO UPDATE", /DO UPDATE SET/);
    test("ON CONFLICT … DO UPDATE … WHERE", /DO UPDATE SET .* WHERE /);
    test("ON CONFLICT (…) WHERE target", /ON CONFLICT \([^)]*\) WHERE .* DO /);
  }
  test("RETURNING", /\bRETURNING\b/);
  if (/^(WITH .*)?UPDATE\b/.test(n)) {
    let depth = 0;
    let set = false;
    for (const t of toks) {
      if (t.text === "(") depth++;
      else if (t.text === ")") depth--;
      else if (depth === 0 && t.upper === "SET") set = true;
      else if (depth === 0 && set && t.upper === "FROM") out.add("UPDATE … FROM");
    }
    test("UPDATE SET (a, b) = …", /\bSET \(/);
  }
  test("LEFT JOIN", /\bLEFT (OUTER )?JOIN\b/);
  test("RIGHT / FULL JOIN", /\b(RIGHT|FULL) (OUTER )?JOIN\b/);
  test("UNION / INTERSECT / EXCEPT", /\b(UNION|INTERSECT|EXCEPT)\b/);
  test("EXISTS", /\bEXISTS \( SELECT/);
  test("IN (SELECT)", /\bIN \( SELECT/);
  test("LIKE", /\bLIKE\b/);
  test("GLOB", /\bGLOB\b/);
  test("MATCH", /(?<!REFERENCES .*)\bMATCH\b/);
  test("-> / ->>", / ->>? /);
  test("row value", /\( [\w.? ]+(?:, [\w.? ]+)+\) (?:[<>=]+|IN) \(/);
  test("FILTER (WHERE)", /\bFILTER \( WHERE/);
  test("sqlite_master / sqlite_schema", /SQLITE_(MASTER|SCHEMA)/);
  if (/^["`[]sqlite_(master|schema)/i.test(toks.find((t) => t.kind === "quoted" && /sqlite_(master|schema)/i.test(t.text))?.text ?? "")) out.add("sqlite_master / sqlite_schema");
  test("sqlite_sequence", /SQLITE_SEQUENCE/);
  test("INDEXED BY", /\b(NOT INDEXED|INDEXED BY)\b/);
  if (toks[0]?.upper === "PRAGMA") out.add(`PRAGMA ${bare(toks[1]).toLowerCase()}`);
  if (/^(BEGIN|COMMIT|END|ROLLBACK|SAVEPOINT|RELEASE)\b/.test(n)) out.add("explicit transaction / savepoint");
  if (/^(ANALYZE|VACUUM|REINDEX|ATTACH|DETACH|EXPLAIN)\b/.test(n)) out.add(toks[0]!.upper);
  toks.forEach((t, i) => {
    if (t.kind === "word" && functions.has(t.text.toLowerCase()) && isFuncName(toks, i)) out.add(`function ${t.text.toLowerCase()}`);
  });
  return out;
}

/** 文が呼ぶ関数の名前 (SQLite が持つものだけ)。 */
export function functionsOf(sql: string, functions: ReadonlySet<string>): string[] {
  const toks = lex(sql);
  return [...new Set(toks.flatMap((t, i) => (t.kind === "word" && functions.has(t.text.toLowerCase()) && isFuncName(toks, i) ? [t.text.toLowerCase()] : [])))];
}
