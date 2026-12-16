// 引数の番号付け (入口の側)。
//
// SQLite は引数に文面の順で番号を振る: `?` は「それまでに振った最大の番号 + 1」、`?NNN` はその番号、`:a`・`@a`・`$a` は
// 初出で「最大 + 1」、2 回目以降は同じ番号。番号は構文解析が振り (src/sql/parser.ts の ParamNumbering)、実行層は
// それをそのまま使うので、文面は書き換えずに渡す。入口がするのは、D1・Hrana の名前つきの引数を同じ規則の番号へ
// 置いて、位置の引数の並びにすることだけである (番号の数え方は構文解析と同じ ParamNumbering を使う)。

import { Scanner } from "../sql/lexer";
import { ParamNumbering } from "../sql/parser";
import type { SqlValue } from "../value";
import type { WireStatement } from "./wire";

export interface ResolvedStatement {
  /** 実行する文面 (受け取ったまま)。 */
  readonly sql: string;
  /** 実行層へ渡す位置の引数。文が複数あれば、文ごとの引数を順につないだもの (SqlEngine.execute が文ごとに切り分ける)。 */
  readonly params: SqlValue[];
  /** 最初の文の引数の名前 (番号 - 1 の位置。位置の引数は null)。Hrana の describe が返す。 */
  readonly names: (string | null)[];
}

function lookupNamed(named: Readonly<Record<string, SqlValue>> | undefined, name: string): SqlValue | undefined {
  if (!named) return undefined;
  const own = (k: string) => (Object.prototype.hasOwnProperty.call(named, k) ? named[k] : undefined);
  const bare = name.slice(1);
  return own(name) ?? own(bare) ?? own(":" + bare) ?? own("@" + bare) ?? own("$" + bare);
}

/** 位置と名前の引数から、文面の番号どおりの位置の引数の並びを作る。引数のない番号は NULL (SQLite と同じ)。 */
export function resolveStatement(stmt: WireStatement): ResolvedStatement {
  const { sql, args = [], named } = stmt;
  const s = new Scanner(sql);
  const params: SqlValue[] = [];
  let names: (string | null)[] = [];
  let first = true;
  // 文ごとの番号の状態。
  let numbering = new ParamNumbering();
  let slotNames: (string | null)[] = [];
  const flush = () => {
    const max = numbering.max;
    for (let i = 0; i < max; i++) {
      const name = slotNames[i] ?? null;
      params.push((name !== null ? lookupNamed(named, name) : undefined) ?? args[i] ?? null);
    }
    if (first) names = Array.from({ length: max }, (_, i) => slotNames[i] ?? null);
    first = false;
    numbering = new ParamNumbering();
    slotNames = [];
  };
  while (s.next()) {
    if (s.kind === "op" && sql.charCodeAt(s.start) === 59 /* ; */) {
      flush();
      continue;
    }
    if (s.kind !== "param") continue;
    const text = sql.slice(s.start, s.end);
    const slot = numbering.assign(text);
    if (!text.startsWith("?")) slotNames[slot - 1] = text;
  }
  flush();
  return { sql, params, names };
}

/** 文面を、最上位の `;` で文ごとに切る (空の文は捨てる)。D1 の exec が文の数を数え、1 文ずつ流すのに使う。 */
export function splitStatements(sql: string): string[] {
  const s = new Scanner(sql);
  const parts: string[] = [];
  let from = 0;
  let any = false;
  while (s.next()) {
    if (s.kind === "op" && sql.charCodeAt(s.start) === 59) {
      if (any) parts.push(sql.slice(from, s.start));
      from = s.end;
      any = false;
    } else any = true;
  }
  if (any) parts.push(sql.slice(from));
  return parts;
}
