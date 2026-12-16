// 引数の番号付け (入口の側)。
//
// SQLite は引数に文面の順で番号を振る: `?` は「それまでに振った最大の番号 + 1」、`?NNN` はその番号、`:a`・`@a`・`$a` は
// 初出で「最大 + 1」、2 回目以降は同じ番号。実行層の束縛は式を束縛する順 (FROM・WHERE が SELECT の列より先) に番号を振るので、
// 位置の引数が文面の順とずれる (報告済みの欠陥。持ち主の層は Binder)。入口はどの引数も文面の順の明示番号 `?N` に書き換えて
// から渡す。`?N` は束縛の順に依らず同じ番号になるので、名前つきの引数もここで位置へ落とせる。

import { Scanner } from "../sql/lexer";
import type { SqlValue } from "../value";
import { DinfError, type WireStatement } from "./wire";

/** SQLite の SQLITE_MAX_VARIABLE_NUMBER と同じ上限 (src/sql/binder-scope.ts の MAX_PARAM_INDEX)。 */
const MAX_PARAM_INDEX = 10_000;

export interface ResolvedStatement {
  /** 引数を全て `?N` に書き換えた文面。 */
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

/** 文面の引数を `?N` に書き換え、位置と名前の引数から位置の引数の並びを作る。引数のない番号は NULL (SQLite と同じ)。 */
export function resolveStatement(stmt: WireStatement): ResolvedStatement {
  const { sql, args = [], named } = stmt;
  const s = new Scanner(sql);
  let out = "";
  let copied = 0;
  const params: SqlValue[] = [];
  let names: (string | null)[] = [];
  let first = true;
  // 文ごとの番号の状態。
  let max = 0;
  let byName = new Map<string, number>();
  let slotNames: (string | null)[] = [];
  const flush = () => {
    for (let i = 0; i < max; i++) {
      const name = slotNames[i] ?? null;
      params.push((name !== null ? lookupNamed(named, name) : undefined) ?? args[i] ?? null);
    }
    if (first) names = slotNames.slice(0, max).map((n) => n ?? null);
    first = false;
    max = 0;
    byName = new Map();
    slotNames = [];
  };
  while (s.next()) {
    if (s.kind === "op" && sql.charCodeAt(s.start) === 59 /* ; */) {
      flush();
      continue;
    }
    if (s.kind !== "param") continue;
    const text = sql.slice(s.start, s.end);
    let n: number;
    if (text === "?") n = max + 1;
    else if (text.startsWith("?")) {
      const digits = text.slice(1);
      n = /^\d{1,9}$/.test(digits) ? Number(digits) : NaN;
      if (!(n >= 1 && n <= MAX_PARAM_INDEX)) throw new DinfError(`variable number must be between ?1 and ?${MAX_PARAM_INDEX}`, "SQLITE_RANGE");
    } else {
      n = byName.get(text) ?? max + 1;
      byName.set(text, n);
      slotNames[n - 1] = text;
    }
    if (n > MAX_PARAM_INDEX) throw new DinfError(`too many SQL variables (max ${MAX_PARAM_INDEX})`, "SQLITE_RANGE");
    max = Math.max(max, n);
    out += sql.slice(copied, s.start) + "?" + n;
    copied = s.end;
  }
  flush();
  return { sql: out + sql.slice(copied), params, names };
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
