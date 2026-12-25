// 式の評価を SQLite と突き合わせる。SQLite 自身の Tcl テスト (test/sqlite-tcl/) で見つかった違いのうち、式だけで決まるもの。
//
// 同じ式を、定数 (計画時に畳み込まれる) と、表の列 (4 Region に分かれた行。Region 側で評価される) の両方で確かめる。

import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "vitest";
import { ResourceLimitError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { evalScalarFunc } from "../src/sql/functions";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlInt, sqlReal, sqlText, type SqlValue } from "../src/value";
import { SqliteOracle, compareStrictResults } from "./oracle/sqlite-oracle";
import { SimCluster } from "./sim/sim-cluster";
import { SeededRng } from "./sim/virtual-runtime";

/** 変数 x に入れる値。NULL、各型、数として読める文字列とそうでない文字列。 */
const VALUES = [
  "NULL", "0", "1", "2", "-3", "17", "9007199254740993", "9223372036854775807", "0.0", "0.5", "-2.5", "1.005", "40223.4999999999",
  "1e15", "1e100", "-1e-7", "9e999", "'abc'", "'ABC'", "''", "'0'", "'5.5'", "' 12 '", "'12abc'", "'-0.5x'", "'1e3'", "'9.223372036e15'",
  "x'3132'", "x''",
];

const EXPRESSIONS = {
  "IS TRUE / IS FALSE は真偽の検査": [
    "x IS TRUE", "x IS FALSE", "x IS NOT TRUE", "x IS NOT FALSE", "x IS (TRUE)", "x IS DISTINCT FROM TRUE",
    "x IS NOT DISTINCT FROM FALSE", "x IS TRUE COLLATE nocase", "TRUE IS x", "x = TRUE",
  ],
  "数学関数は、数として読めない値に NULL を返し、INTEGER を保つ": [
    ...["ceil", "ceiling", "floor", "trunc", "sqrt", "ln", "log", "log2", "log10", "radians", "degrees", "asin", "sign"].map((f) => `${f}(x)`),
    "pow(x, 2)", "pow(2, x)", "pow(1, x)", "pow(-1, x)", "mod(x, 3)", "mod(10, x)", "atan2(x, 1)", "log(x, 8)", "log(2, x)",
  ],
  "round / quote / CAST": ["round(x)", "round(x, 2)", "round(x, 12)", "quote(x)", "CAST(x AS NUMERIC)", "typeof(CAST(x AS NUMERIC))"],
  "printf": [
    "printf('%d|%5d|%-5d|%05d|%+d|%,d', x, x, x, x, x, x)", "printf('%f|%.3e|%g|%!.17g|%,.2f|%010.1f', x, x, x, x, x, x)",
    "printf('%x|%X|%o|%#x|%r', x, x, x, x, x)", "printf('%s|%10s|%-10s|%.2s', x, x, x, x)", "printf('%q|%Q|%w|%c', x, x, x, x)",
    "printf('%y', x)", "printf('a%y', x)", "printf('%s%n%%', x)", "printf('100%', x)", "printf('%d')", "printf('')", "format()",
  ],
  "LIKE の ESCAPE で終わるパターン": ["x LIKE 'abc' ESCAPE 'c'", "x LIKE '%c' ESCAPE 'c'", "x LIKE 'ab%b' ESCAPE 'b'", "x LIKE 'abb' ESCAPE 'b'", "x LIKE '%bb' ESCAPE 'b'"],
  "iif / if は条件と値の組をいくつでも取る": [
    "iif(x, 1)", "if(x, 1, 2)", "iif(x, 1, x IS NULL, 2)", "iif(x, 1, x IS NULL, 2, 3)", "likelihood(x, 0.5)", "0x000000000000000000001F",
  ],
  "式の中の COLLATE は比較に効く": [
    "'abc' = (x || '' COLLATE nocase)", "'abc' = ('ABC' || '' COLLATE nocase)", "'abc' = (x COLLATE nocase || '')", "'abc' = upper('abc' COLLATE nocase)",
  ],
};

async function withBoth(fn: (check: (sql: string) => Promise<void>) => Promise<void>) {
  const cluster = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions: 4, coprocessorRunner: runV2Coprocessor });
  const engine = new SqlEngine(cluster.client);
  const oracle = new SqliteOracle();
  try {
    await fn(async (sql) => {
      expect(compareStrictResults(oracle.run(sql), await engine.run(sql)), sql).toMatchObject({ ok: true });
    });
  } finally {
    oracle.close();
    cluster.close();
  }
}

describe("式の評価が SQLite と一致する", () => {
  for (const [title, exprs] of Object.entries(EXPRESSIONS))
    it(title, () =>
      withBoth(async (check) => {
        await check("CREATE TABLE t (id INTEGER PRIMARY KEY, x BLOB)");
        await check(`INSERT INTO t (x) VALUES ${VALUES.map((v) => `(${v})`).join(", ")}`);
        for (const e of exprs) {
          await check(`SELECT id, ${e} FROM t ORDER BY id`);
          for (const v of VALUES) await check(`SELECT ${e.replace(/\bx\b(?=\s|\)|,|$)/g, v)}`);
        }
        if (title.startsWith("IS TRUE"))
          for (const e of exprs) await check(`SELECT id FROM t WHERE ${e} ORDER BY id`);
      }),
    );

  it("SQLite が拒む引数と数の書き方は、同じ文面で拒む", async () => {
    const cluster = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions: 1, coprocessorRunner: runV2Coprocessor });
    const engine = new SqlEngine(cluster.client);
    const oracle = new SqliteOracle();
    try {
      for (const e of ["concat()", "concat_ws(',')", "iif(1)", "likelihood(1)", "likelihood(1, 2)", "likelihood(1, 1.5)", "floor()", "pow(1)", "log(1, 2, 3)", "-0x8000000000000000", "-0x08000000000000000"]) {
        let message = "";
        try {
          oracle.run(`SELECT ${e}`);
        } catch (err) {
          message = (err as Error).message;
        }
        expect(message, e).not.toBe("");
        await expect(engine.run(`SELECT ${e}`), e).rejects.toThrow(message);
      }
    } finally {
      oracle.close();
      cluster.close();
    }
  });

  it("幅と精度には上限がある", () => {
    expect(() => evalScalarFunc("printf", [sqlText("%.2000000000d"), sqlInt(1)])).toThrow(ResourceLimitError);
  });
});

// 書式と値の組は手で挙げきれないので、乱数で作る。確かめない組は 2 つで、どちらも既知の違い。
// - 多バイト文字の途中で切れる精度。SQLite は壊れた UTF-8 を返すが、D∞ の TEXT は表せない
// - 指数が極端な REAL の quote() と `%s`。SQLite の文字列 → REAL 変換と 15 桁への丸めの、最後の桁の誤差による
describe("printf / round / quote を乱数で突き合わせる", () => {
  it("20,000 組", () => {
    const rng = new SeededRng(20261225);
    const int = (n: number) => Math.floor(rng.nextFloat() * n);
    const pick = <T>(xs: readonly T[]): T => xs[int(xs.length)]!;
    const real = (): number =>
      pick([
        () => Math.round((rng.nextFloat() - 0.5) * 2e6) / pick([1, 8, 10, 100, 1000, 3]),
        () => (rng.nextFloat() - 0.5) * 10 ** (int(40) - 20),
        () => pick([0, 0.5, 1.5, 2.5, 9.995, 99.95, 999999.5, 1e15, 1e16, 1e17, 0.1, 1 / 3, 1e-5, 1e-4, Infinity, -Infinity]),
      ])();
    const value = (): SqlValue =>
      pick([() => sqlReal(real()), () => sqlInt(Math.trunc((rng.nextFloat() - 0.5) * 10 ** int(16))), () => sqlText(pick(["", "abc", "a'b\"c", "12abc", "-7.5e2z", "a\nb\\"])), () => null])();
    const call = (): [string, SqlValue[]] => {
      const kind = int(10);
      if (kind < 2) return ["round", [sqlReal(real()), sqlInt(int(33) - 1)]];
      if (kind < 3) return ["quote", [sqlReal(real())]];
      let format = "";
      for (let n = 1 + int(2); n > 0; n--) {
        format += pick(["", "x", "é"]) + "%" + [..."-+ #!0,"].filter(() => int(7) === 0).join("");
        format += pick(["", "", "1", "5", "12", "30", "*"]) + pick(["", "", ".", ".0", ".1", ".3", ".10", ".17", ".25", ".*"]);
        format += pick([..."diuxXofeEgGcsqQwzrpn%y", "lld", "ld"]);
      }
      const args = Array.from({ length: 6 }, () => (format.includes("*") ? sqlInt(int(40) - 10) : value()));
      return ["printf", [sqlText(format), ...args]];
    };

    const db = new DatabaseSync(":memory:");
    const different: string[] = [];
    for (let i = 0; i < 20_000; i++) {
      const [name, args] = call();
      // node:sqlite は NUL より後の文字を返さないので、TEXT は hex() で比べる。
      const stmt = db.prepare(`SELECT iif(typeof(v) = 'text', hex(v), v) AS v FROM (SELECT ${name}(${args.map(() => "?").join(", ")}) AS v)`);
      const expected = stmt.get(...args.map((a) => (a === null ? null : a.value)))!.v;
      const result = evalScalarFunc(name, args);
      const actual = result?.tag === "text" ? Buffer.from(result.value).toString("hex").toUpperCase() : (result?.value ?? null);
      if (!Object.is(expected, actual) && expected !== actual)
        different.push(`${name}(${args.map((a) => JSON.stringify(a === null ? null : String(a.value))).join(", ")}): ${JSON.stringify(expected)} / ${JSON.stringify(actual)}`);
    }
    db.close();
    expect(different).toEqual([]);
  });
});
