// 引数の束縛 (src/sql/cst.ts の bindParams) を、SQLite の番号の付け方と突き合わせる乱択の検査。
//
// 不変条件: 文の引数の場所 (`?`、`?N`、`:a`、`@a`、`$a`) の番号は SQLite が付けるものと同じで、位置の引数 args[i] は番号 i + 1 の場所に、
// 名前つきの引数は同じ名前の場所に入る。位置と名前の両方があれば、名前が勝つ (sqld は、位置の引数を番号で、名前つきの引数を名前で束縛する)。
// 番号の上限は SQLite の 32,766 で、番号の範囲の外は、SQLite と同じ文言で断る。持ち主は bindParams だけである。
//
// 番号は SQLite 自身に聞く。sql.js の Statement.bind(配列) は、番号 i + 1 に i 番目の値を束縛するので、番号ごとに違う値を渡して読むと、
// 出力の列 (引数の場所) ごとの番号が分かる。その番号から、D∞ の答えを求める。文は Hrana の pipeline (利用者の入口) から出す。
//
// 入口の生成器 (test/entry-fuzz.ts) は、位置の引数と名前つきの引数を両方持つ文と、大きな番号を作らなかった。どちらも、この検査が受け持つ。
import initSqlJs, { type SqlJsStatic } from "sql.js";
import { beforeAll, describe, expect, it } from "vitest";
import { Db } from "../src/client/db";
import { handlePipeline } from "../src/client/hrana";
import { prng, seedsOr, SimCluster } from "./sim";

let SQL: SqlJsStatic;
beforeAll(async () => {
  SQL = await initSqlJs();
});

/** 文の引数の場所の番号を、SQLite に聞く。番号の付けられない文なら、SQLite の誤り。 */
function numbersOf(sql: string, columns: number, most: number): number[] | Error {
  const db = new SQL.Database();
  try {
    const st = db.prepare(sql);
    // sql.js は、番号の数より多い値を `column index out of range` で断る。番号の数を聞く手がないので、通る数まで減らす。
    for (let count = most; ; count--) {
      try {
        st.bind(Array.from({ length: count }, (_v, i) => i + 1));
        break;
      } catch (e) {
        if (count === 0 || !/out of range/.test((e as Error).message)) throw e;
      }
    }
    st.step();
    const row = st.get() as number[];
    st.free();
    return row.slice(0, columns);
  } catch (e) {
    return e as Error;
  } finally {
    db.close();
  }
}

const int = (n: number) => ({ type: "integer" as const, value: String(n) });

describe("argument numbering, compared with SQLite", () => {
  for (const seed of seedsOr(Array.from({ length: 40 }, (_v, i) => i + 1))) {
    it(`binds positional and named arguments as SQLite numbers them (seed ${seed})`, async () => {
      const rnd = prng(seed);
      const pick = <T>(xs: readonly T[]): T => xs[Math.floor(rnd() * xs.length)]!;
      const c = new SimCluster({ shards: 2, seed });
      for (let k = 0; k < 12; k++) {
        const n = 1 + Math.floor(rnd() * 5);
        const spots = Array.from({ length: n }, () => {
          const kind = rnd();
          if (kind < 0.35) return "?";
          if (kind < 0.65) return `?${1 + Math.floor(rnd() * 6)}`;
          return pick([":a", "@a", "$a", ":b", "@b", ":a1", ":1"]);
        });
        const sql = `SELECT ${spots.map((s, i) => `${s} AS c${i}`).join(", ")}`;
        const numbers = numbersOf(sql, n, 40);
        // 位置の引数は、番号より少ないことも多いこともある。名前つきの引数は、文にない名前も混ぜる。
        const args = Array.from({ length: Math.floor(rnd() * 8) }, () => 100 + Math.floor(rnd() * 800));
        const named = new Map<string, number>();
        for (const name of [":a", "@a", "$a", ":b", "@b", ":a1", ":1", ":unused"]) if (rnd() < 0.4) named.set(name, 1000 + Math.floor(rnd() * 8000));
        const stmt = { sql, args: args.map(int), named_args: [...named].map(([name, v]) => ({ name, value: int(v) })) };
        const r = (await handlePipeline({ baton: null, requests: [{ type: "execute", stmt }] }, async (token) => new Db(c, { token }))).results[0] as
          { type: string; response?: { result: { rows: { type: string; value?: string }[][] } }; error?: { message: string } };
        if (numbers instanceof Error) throw new Error(`SQLite refuses ${sql}: ${numbers.message}`);
        // 番号 1 つは変数 1 つである。同じ番号を指す場所は、`:a` と `?1` のように書き方が違っても、同じ値を読む。
        const byNumber = new Map<number, number>();
        args.forEach((v, i) => byNumber.set(i + 1, v));
        spots.forEach((s, i) => {
          if (named.has(s)) byNumber.set(numbers[i]!, named.get(s)!);
        });
        const want = numbers.map((n) => (byNumber.has(n) ? { type: "integer", value: String(byNumber.get(n)) } : { type: "null" }));
        expect({ sql, args, named: [...named], got: r.response?.result.rows[0] ?? r.error?.message }).toEqual({ sql, args, named: [...named], got: want });
      }
    });
  }

  // 番号の上限は、SQLite の文言と、SQLite が受け付ける端を比べる。メモリを使い切る大きさも、値を作る前に断る。
  for (const n of ["0", "00", "32766", "32767", "032766", "40000", "300000000", "99999999999999999999"]) {
    it(`takes ?${n} as SQLite does`, async () => {
      const sql = `SELECT ?${n} AS a`;
      const expected = numbersOf(sql, 1, 1);
      const got = await new Db(new SimCluster({ shards: 2 })).query(sql, [7n]).then((r) => r.values, (e: Error) => e.message);
      if (expected instanceof Error) expect(got).toMatch(/variable number must be between \?1 and \?32766/);
      else expect(got).toEqual([[null]]);
    });
  }
  it("refuses a name after ?32766, which has no number left, as SQLite does", async () => {
    const sql = "SELECT ?32766 AS a, :b AS b";
    expect(numbersOf(sql, 2, 1)).toBeInstanceOf(Error);
    await expect(new Db(new SimCluster({ shards: 2 })).query(sql, { ":b": 1n })).rejects.toThrow(/too many SQL variables/);
  });
});
