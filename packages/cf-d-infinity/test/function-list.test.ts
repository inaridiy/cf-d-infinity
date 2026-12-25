// SQLite の持つ関数の一覧 (PRAGMA function_list) と D∞ の突き合わせ。
//
// 関数は手で挙げると漏れるので、一覧は SQLite 自身から取る。どの関数も、NOT_HERE に理由つきで載っているか、下の値の組で SQLite と
// 同じ答え (値・型・誤りの文言) を返すかの、どちらかである。SQLite の版が上がって関数が増えれば、この試験が落ちて気付く。

import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "vitest";
import { CONNECTION_FUNCS, VOLATILE_FUNCS } from "../src/sql/connection-funcs";
import { DiffWorld, seedRange } from "./sim/diff-world";
import { SeededRng } from "./sim/virtual-runtime";

/** D∞ にない関数と、その理由。 */
const NOT_HERE: ReadonlyMap<string, string> = new Map([
  ...["bm25", "highlight", "snippet", "fts5", "fts5_get_locale", "fts5_insttoken", "fts5_locale", "fts5_source_id", "match", "fts3_tokenizer", "matchinfo", "offsets", "optimize"]
    .map((n) => [n, "全文検索の表と一緒にだけ使う"] as const),
  ...["rtreecheck", "rtreedepth", "rtreenode"].map((n) => [n, "R-Tree の仮想表がない"] as const),
  ...["sqlite_compileoption_get", "sqlite_compileoption_used", "sqlite_source_id"].map((n) => [n, "SQLite のビルドを答える関数で、D∞ には当たるものがない"] as const),
  ["load_extension", "拡張を読み込めない (SQLite も既定で拒む)"],
  ["sqlite_log", "SQLite のエラーログへ書く。D∞ にはログがない"],
]);
const notHere = (name: string) => NOT_HERE.has(name) || name.startsWith("geopoly_");

type Listed = { name: string; type: string; narg: number };
function sqliteFunctions(): Listed[] {
  const db = new DatabaseSync(":memory:");
  try {
    return db.prepare("SELECT DISTINCT name, type, narg FROM pragma_function_list ORDER BY 1, 3").all() as unknown as Listed[];
  } finally {
    db.close();
  }
}

/** 引数に入れる値。型と、文字列としての読まれ方の違うもの。 */
const VALUES = [
  "NULL", "0", "1", "-1", "3", "9223372036854775807", "-9223372036854775808", "0.5", "-2.5", "1e300", "'abc'", "'ABCé'", "''", "'12'", "' 3x'", "'a\\u00e9\\\\b'", "'\\zz'",
  "'%s-%d'", "'2024-02-29 12:34:56'", "'+1 day'", "'%Y-%m'", "'{\"a\":[1,2.0,\"x\"]}'", "'[1,2'", "'$.a'", "'$[0]'", "'1$&$$'", "x''", "x'616200'", "x'ff'", "char(7,39,92,10)",
];

/** 引数で答えの決まる関数。演算子として書く -> と ->>、`now` を読む日時の関数は、それぞれの試験で確かめる。 */
const SKIP_VALUES = new Set(["->", "->>", "current_date", "current_time", "current_timestamp", ...VOLATILE_FUNCS, ...CONNECTION_FUNCS]);
/** 数学関数は、使う数学ライブラリ (V8 と C) で最後の桁が違い得る。相対誤差がこれより小さければ同じとみなす。 */
const MATH = new Set(["acos", "acosh", "asin", "asinh", "atan", "atan2", "atanh", "cos", "cosh", "exp", "ln", "log", "log10", "log2", "pow", "power", "sin", "sinh", "tan", "tanh"]);
const ULP = 1e-15;

/**
 * 既知の違い。
 * - 多バイト文字の途中で切れた、または UTF-8 でない TEXT を、D∞ の TEXT は表せない
 * - TEXT の途中の NUL。SQLite は、NUL で止まる関数と止まらない関数がある (1 引数の関数は揃っている)
 * - 時刻の関数の引数なしは現在時刻
 */
const known = (sql: string) => /x'ff'|x'616200'.*,|,.*x'616200'/.test(sql) || /\b(date|time|datetime|julianday|unixepoch|strftime|timediff)\((\)|'%Y-%m'\)|'%s-%d'\)|)$/.test(sql);

describe("SQLite の関数の一覧", () => {
  const listed = sqliteFunctions();

  it("NOT_HERE にない関数は、D∞ でも呼べる", async () => {
    const w = new DiffWorld(1);
    try {
      const missing: string[] = [];
      for (const name of new Set(listed.map((f) => f.name))) {
        if (name.startsWith("->")) continue;
        const says = await w.engines[0]!.engine.run(`SELECT ${name}()`).then(() => "", (e: Error) => e.message);
        if (/no such (function|column)|unable to use function|^unsupported:/.test(says) !== notHere(name)) missing.push(`${name}: ${says}`);
      }
      expect(missing).toEqual([]);
    } finally {
      w.close();
    }
  });

  // 乱数の組では当たりにくい並び。
  it("replace() の置き換え先の $ は文字のまま", async () => {
    const w = new DiffWorld(1);
    try {
      for (const to of ["$&", "$$", "$1", "$`$$"]) await w.check(`SELECT replace('a-b', '-', '${to}')`);
    } finally {
      w.close();
    }
  });

  it.each(seedRange(1))("引数で答えの決まる関数は、値も誤りも SQLite と同じ (種 %i)", async (seed) => {
    const w = new DiffWorld(seed);
    const rng = new SeededRng(seed);
    const pick = () => VALUES[Math.floor(rng.nextFloat() * VALUES.length)]!;
    try {
      const stmts = new Set<string>();
      for (const f of listed) {
        if (f.type !== "s" || notHere(f.name) || SKIP_VALUES.has(f.name)) continue;
        const counts = f.narg < 0 ? [0, 1, 2, 3, 4] : [f.narg];
        for (const n of counts) {
          const calls = n === 0 ? [[]] : n === 1 ? VALUES.map((v) => [v]) : Array.from({ length: 60 }, () => Array.from({ length: n }, pick));
          for (const args of calls) {
            const call = `${f.name}(${args.join(", ")})`;
            if (known(call)) continue;
            // 端数の出た REAL は、SQLite の答えとの近さで比べる。型と NULL は、近さと一緒には崩れない。
            const want = MATH.has(f.name) ? w.oracle.run(`SELECT ${call}`).rows[0]![0] : null;
            const near = want?.tag === "real" && Number.isFinite(want.value) && !Number.isInteger(want.value);
            stmts.add(near ? `SELECT typeof(${call}), abs(${call} / ${want.value} - 1) < ${ULP}` : `SELECT ${call} AS v`);
          }
        }
      }
      const differs: string[] = [];
      for (const s of stmts) await w.check(s, [], { errorText: true }).catch((e: Error) => differs.push(e.message));
      expect(differs).toEqual([]);
    } finally {
      w.close();
    }
  });
});
