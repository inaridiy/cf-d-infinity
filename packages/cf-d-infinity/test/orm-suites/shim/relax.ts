// 先に直ると決まっている拒否の後ろに隠れた原因を見るための、文の緩和。ORM_SUITES_RELAX=fk,check で有効にする。
//
// 表の定義が断られると、後ろの文は全て「表がない」で落ち、次の原因が見えない。ここでは CREATE TABLE と
// ALTER TABLE ADD COLUMN から外部キーと CHECK の句だけを外して D∞ に渡す。結果は「その機能が入った後」の見込みであり、
// 制約そのものを確かめるテストの失敗は数に入れてはならない。
import { Scanner } from "../../../src/sql/lexer";
import { leadingKeyword } from "../../../src/api/wire";

interface Tok {
  readonly text: string;
  readonly upper: string;
  readonly start: number;
  readonly end: number;
}

function tokens(sql: string): Tok[] {
  const s = new Scanner(sql);
  const out: Tok[] = [];
  while (s.next()) {
    const text = sql.slice(s.start, s.end);
    out.push({ text, upper: s.kind === "word" ? text.toUpperCase() : "", start: s.start, end: s.end });
  }
  return out;
}

export function relax(sql: string, what: ReadonlySet<string>): string {
  const kw = leadingKeyword(sql);
  if (what.size === 0 || (kw !== "CREATE" && kw !== "ALTER")) return sql;
  const t = tokens(sql);
  const cuts: [number, number][] = [];
  const closeOf = (open: number) => {
    let depth = 0;
    for (let i = open; i < t.length; i++) {
      if (t[i]!.text === "(") depth++;
      else if (t[i]!.text === ")" && --depth === 0) return i;
    }
    return t.length - 1;
  };
  /** REFERENCES から始まる句の終わり (次の字句の位置)。 */
  const referencesEnd = (at: number) => {
    let j = at + 2;
    if (t[j]?.text === "(") j = closeOf(j) + 1;
    for (;;) {
      if (t[j]?.upper === "ON") {
        j += t[j + 2]?.upper === "SET" || t[j + 2]?.upper === "NO" ? 4 : 3;
      } else if (t[j]?.upper === "NOT" && t[j + 1]?.upper === "DEFERRABLE") j += 2;
      else if (t[j]?.upper === "DEFERRABLE") j += 1;
      else if (t[j]?.upper === "INITIALLY" || t[j]?.upper === "MATCH") j += 2;
      else return j;
    }
  };
  for (let i = 0; i < t.length; i++) {
    let end = -1;
    // FOREIGN KEY (…) REFERENCES …
    if (what.has("fk") && t[i]!.upper === "FOREIGN" && t[i + 1]?.upper === "KEY") end = referencesEnd(closeOf(i + 2) + 1);
    else if (what.has("fk") && t[i]!.upper === "REFERENCES") end = referencesEnd(i);
    else if (what.has("check") && t[i]!.upper === "CHECK" && t[i + 1]?.text === "(") end = closeOf(i + 1) + 1;
    if (end < 0) continue;
    let from = i;
    if (t[i - 2]?.upper === "CONSTRAINT") from = i - 2;
    // 表の制約なら、前の「,」も外す。
    if (t[from - 1]?.text === "," && (t[end]?.text === "," || t[end]?.text === ")")) from--;
    cuts.push([t[from]!.start, t[end - 1]!.end]);
    i = end - 1;
  }
  let out = "";
  let at = 0;
  for (const [a, b] of cuts) {
    out += sql.slice(at, a) + " ";
    at = b;
  }
  return out + sql.slice(at);
}
