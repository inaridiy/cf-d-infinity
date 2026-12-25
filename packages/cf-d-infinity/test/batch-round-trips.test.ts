// 規則 2 オラクル (I6): 1 つの要求で届いた文の束 (D1 の batch、Hrana の batch、1 要求で始まり終わる取引) の、直列の往復。
//
// 束の文は、最初から全部が Worker の手元にある。それでも今は、前の文の答えを待ってから次の文の RPC を送るので、往復は文の数に
// 比例する (test/txn-round-trips.test.ts が固定している 1 文ごとの段数の和)。ここでは、束の形と文の数ごとに、BEGIN から COMMIT
// までの直列の往復と RPC の数を固定する。先読み (束を流す前に、引数だけで決まる鍵をまとめて読む) を入れたら、ここの数が下がる。
//
// 数え方は test/cost/harness.ts: RPC 1 回が 1 ms、Worker の中の計算は 0 ms なので、同時に送った RPC は 1 段。
// 表は txn-round-trips と同じ考え方で、Region は 1 つと 4 つ (表 acct の slot の半分、g/、u/ で切る)。
//
//   STATS=1 npx vitest run test/batch-round-trips.test.ts     # 形ごとの段数と RPC を表にして出す

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX } from "../src/codec/key";
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import { CostBed, type Measure } from "./cost/harness";
import { spansFromCuts, tableSlotCuts } from "./sim/region-cuts";

/** 表 acct と usr に載せておく行の数。束ごとに、まだ触っていない鍵を使えるだけ要る (形 8 つ × 125 文)。 */
const ROWS = 1_100;
const id = (n: number) => `k${String(n).padStart(4, "0")}`;
const SETUP = [
  // ほかの索引のない表。鍵の読み・書き。
  "CREATE TABLE acct (id TEXT PRIMARY KEY, owner TEXT NOT NULL, bal INTEGER NOT NULL)",
  // 一意索引と普通の索引のある表。INSERT は、主キーと一意索引の空きを確かめる。
  "CREATE TABLE usr (id TEXT PRIMARY KEY, email TEXT NOT NULL UNIQUE, grp INTEGER)",
  "CREATE INDEX usr_grp ON usr (grp)",
  // 親と子 (外部キーは宣言しない)。
  "CREATE TABLE ord (id TEXT PRIMARY KEY, total INTEGER NOT NULL)",
  "CREATE TABLE line (ord_id TEXT NOT NULL, n INTEGER NOT NULL, sku TEXT, PRIMARY KEY (ord_id, n))",
  ...Array.from({ length: ROWS / 100 }, (_, p) => `INSERT INTO acct VALUES ${Array.from({ length: 100 }, (_, i) => `('${id(p * 100 + i)}', 'o${i % 7}', 100)`).join(", ")}`),
  ...Array.from({ length: ROWS / 100 }, (_, p) => `INSERT INTO usr VALUES ${Array.from({ length: 100 }, (_, i) => `('${id(p * 100 + i)}', 'e${p * 100 + i}@x', ${i % 5})`).join(", ")}`),
];

type Stmt = readonly [sql: string, params: readonly (string | number)[]];
interface Shape {
  readonly name: string;
  /** n 文の束。base は、束ごとに重ならない鍵の始まり。 */
  readonly stmts: (n: number, base: number) => Stmt[];
  /** 文の数 5・20・100 のときの [1 Region の段数, 4 Region の段数] (COMMIT を含む)。 */
  readonly trips: readonly (readonly [number, number])[];
}
const SIZES = [5, 20, 100] as const;
const each = (n: number, f: (i: number) => Stmt): Stmt[] => Array.from({ length: n }, (_, i) => f(i));

// 今の内訳 (文 1 つにつき):
// - 鍵の読み・書き換え・消去、INSERT: 点読取 1 回 (主キーの項目と行、一意索引の空き、採番する rowid の空きを 1 回で読む)。
// - INSERT … ON CONFLICT: 新しい行は 2 回 (項目を読み、次に採番した rowid の空きを読む)、既にある行は 1 回。
// - 一意索引で読む SELECT: 2 回 (索引の項目、次に行)。
// - 読んだ行を次の文で書き換える: 0 回 (取引が覚えている)。
// - COMMIT: 1 つの Region に収まれば 1 段、またげば 2 段。
const SHAPES: readonly Shape[] = [
  { name: "鍵で読む", stmts: (n, base) => each(n, (i) => ["SELECT * FROM acct WHERE id = ?", [id(base + i)]]), trips: [[5, 5], [20, 20], [100, 100]] },
  { name: "鍵で書き換える", stmts: (n, base) => each(n, (i) => ["UPDATE acct SET bal = bal + 1 WHERE id = ?", [id(base + i)]]), trips: [[6, 7], [21, 22], [101, 102]] },
  { name: "鍵で消す", stmts: (n, base) => each(n, (i) => ["DELETE FROM acct WHERE id = ?", [id(base + i)]]), trips: [[6, 7], [21, 22], [101, 102]] },
  {
    name: "入れる (主キーと一意索引の空きを確かめる)",
    stmts: (n, base) => each(n, (i) => ["INSERT INTO usr VALUES (?, ?, ?)", [`n${base + i}`, `n${base + i}@x`, i % 5]]),
    trips: [[6, 8], [21, 23], [101, 103]],
  },
  {
    name: "INSERT … ON CONFLICT DO UPDATE (半分は既にある)",
    stmts: (n, base) => each(n, (i) => ["INSERT INTO acct VALUES (?, ?, 1) ON CONFLICT (id) DO UPDATE SET bal = bal + excluded.bal", [i % 2 ? id(base + i) : `u${base + i}`, "o"]]),
    trips: [[9, 10], [31, 32], [151, 152]],
  },
  {
    name: "親 1 行と、その子",
    stmts: (n, base) => [["INSERT INTO ord VALUES (?, ?)", [`o${base}`, n]], ...each(n - 1, (i): Stmt => ["INSERT INTO line VALUES (?, ?, ?)", [`o${base}`, i, "sku"]])],
    trips: [[6, 6], [21, 21], [101, 101]],
  },
  {
    name: "SELECT だけ (鍵の読みと、一意索引の読みを交互に)",
    stmts: (n, base) => each(n, (i) => (i % 2 ? ["SELECT id, grp FROM usr WHERE email = ?", [`e${base + i}@x`]] : ["SELECT bal FROM acct WHERE id = ?", [id(base + i)]])),
    trips: [[7, 7], [30, 30], [150, 150]],
  },
  {
    name: "混在 (読んで、書き換えて、入れる)",
    stmts: (n, base) =>
      each(n, (i) =>
        i % 3 === 0
          ? ["SELECT bal FROM acct WHERE id = ?", [id(base + i)]]
          : i % 3 === 1
            ? ["UPDATE acct SET bal = bal - 1 WHERE id = ?", [id(base + i - 1)]]
            : ["INSERT INTO usr VALUES (?, ?, ?)", [`m${base + i}`, `m${base + i}@x`, 1]],
      ),
    trips: [[4, 5], [14, 15], [68, 69]],
  },
];

const value = (v: string | number): SqlValue => (typeof v === "number" ? sqlInt(v) : sqlText(v));
const LAYOUTS = [
  ["1 Region", () => spansFromCuts([])],
  ["4 Region", () => spansFromCuts([...tableSlotCuts([1], 2), Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX), Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX)])],
] as const;

describe("1 つの要求で届いた束の、直列の往復", () => {
  const beds: CostBed[] = [];
  beforeAll(async () => {
    for (const [, spans] of LAYOUTS) beds.push(await CostBed.of(SETUP, spans()));
    expect(beds.map((b) => b.cluster.meta.routes().length)).toEqual([1, 4]);
  });
  afterAll(() => beds.forEach((b) => b.close()));

  /** 束を BEGIN と COMMIT で包んで 1 つの要求として流す (EngineExecutor.batch と同じ段の並び)。SQLite にも同じ文を流す。 */
  const batch = async (bed: CostBed, stmts: readonly Stmt[]): Promise<Measure> => {
    const steps = [["BEGIN", []] as Stmt, ...stmts, ["COMMIT", []] as Stmt];
    const got: SqlValue[][][] = [];
    const m = await (bed as unknown as { observe(run: () => Promise<{ rows: SqlValue[][] }>): Promise<Measure> }).observe(async () => {
      await bed.engine.runSteps(steps.map(([sql, params]) => ({ statement: () => ({ sql, params: params.map(value) }), succeeded: (r) => got.push(r.rows) })));
      return { rows: [] };
    });
    expect(m.outcome, stmts[0]![0]).toEqual({ rows: [] });
    const want = steps.map(([sql, params]) => bed.oracle.run(sql, params.map(value)).rows);
    expect(JSON.stringify(got, (_, v) => (typeof v === "bigint" ? String(v) : v))).toBe(JSON.stringify(want, (_, v) => (typeof v === "bigint" ? String(v) : v)));
    return m;
  };

  for (const [at, shape] of SHAPES.entries())
    it(shape.name, async () => {
      const got: [number, number][] = [];
      const lines: string[] = [];
      // どの束も、まだ触っていない鍵を使う (消す束の後でも、読む鍵が残っている)。2 つの配置には同じ束を流す。
      let base = at * 130;
      expect(base + 125).toBeLessThanOrEqual(ROWS);
      for (const n of SIZES) {
        const stmts = shape.stmts(n, base);
        base += n;
        const [one, four] = [await batch(beds[0]!, stmts), await batch(beds[1]!, stmts)];
        got.push([one.trips, four.trips]);
        lines.push(`  ${String(n).padStart(3)} 文  1R: ${String(one.trips).padStart(3)} 段・RPC ${String(one.rpcs).padStart(3)} (${one.methods})   4R: ${String(four.trips).padStart(3)} 段・RPC ${String(four.rpcs).padStart(3)} (${four.methods})`);
      }
      if (process.env.STATS) console.log([shape.name, ...lines].join("\n"));
      expect(got, lines.join("\n")).toEqual(shape.trips);
    });
});
