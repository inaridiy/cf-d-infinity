// 規則 2 オラクル (I6): 1 つの要求で届いた文の束 (D1 の batch、Hrana の batch、1 要求で始まり終わる取引) の、直列の往復。
//
// 束の文は、最初から全部が Worker の手元にある。前の文の答えを待ってから次の文の RPC を送ると、往復は文の数に比例する
// (test/txn-round-trips.test.ts が固定している 1 文ごとの段数の和)。エンジンは、鍵が文と引数だけで決まる文の鍵を、束を流す前に
// まとめて読む (src/exec/batch-prefetch.ts)。ここでは、束の形と文の数ごとに、BEGIN から COMMIT までの直列の往復と RPC の数を
// 固定する: 往復は文の数に依らない。先読みを入れる前の数は、形ごとのコメントに残す。
//
// 数え方は test/cost/harness.ts: RPC 1 回が 1 ms、Worker の中の計算は 0 ms なので、同時に送った RPC は 1 段。
// 表は txn-round-trips と同じ考え方で、Region は 1 つと 4 つ (表 acct の slot の半分、g/、u/ で切る)。
//
//   STATS=1 npx vitest run test/batch-round-trips.test.ts     # 形ごとの段数と RPC を表にして出す

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX } from "../src/codec/key";
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import type { RequestStep } from "../src/exec/engine";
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

// 内訳:
// - 先読み: 1 段 (取引の最初の読取は 1 つの Region に 1 回ずつ送るので、Region をまたぐと 2 段)。読んだ値から決まる鍵
//   (一意索引の項目の指す行、採番し直した rowid の空き) があれば、もう 1 段。
// - 文: 0 段 (取引が覚えている)。
// - COMMIT: 書かなければ 0 段、1 つの Region に収まれば 1 段、またげば 2 段。
// 先読みを入れる前は、文 1 つにつき 1 段 (一意索引で読む SELECT は 2 段、読んだ行を次の文で書き換えるのは 0 段) で、文の数 n に
// 対して: 鍵で読む n、書き換える・消す・入れる・UPSERT・親と子 n + 1 (Region をまたぐと n + 2、入れるは n + 3)、SELECT だけ 1.5n、
// 混在 0.68n。
const SHAPES: readonly Shape[] = [
  { name: "鍵で読む", stmts: (n, base) => each(n, (i) => ["SELECT * FROM acct WHERE id = ?", [id(base + i)]]), trips: [[1, 2], [1, 2], [1, 2]] },
  { name: "鍵で書き換える", stmts: (n, base) => each(n, (i) => ["UPDATE acct SET bal = bal + 1 WHERE id = ?", [id(base + i)]]), trips: [[2, 4], [2, 4], [2, 4]] },
  { name: "鍵で消す", stmts: (n, base) => each(n, (i) => ["DELETE FROM acct WHERE id = ?", [id(base + i)]]), trips: [[2, 4], [2, 4], [2, 4]] },
  {
    name: "入れる (主キーと一意索引の空きを確かめる)",
    stmts: (n, base) => each(n, (i) => ["INSERT INTO usr VALUES (?, ?, ?)", [`n${base + i}`, `n${base + i}@x`, i % 5]]),
    // 100 文は 300 鍵で、1 つの Region への 1 回の RPC に載る数 (256) を超える。取引の最初の読取は 1 回ずつなので、1 段増える。
    trips: [[2, 4], [2, 4], [3, 4]],
  },
  {
    name: "INSERT … ON CONFLICT DO UPDATE (半分は既にある)",
    stmts: (n, base) => each(n, (i) => ["INSERT INTO acct VALUES (?, ?, 1) ON CONFLICT (id) DO UPDATE SET bal = bal + excluded.bal", [i % 2 ? id(base + i) : `u${base + i}`, "o"]]),
    // 2 回読む: 既にある行に当たった文は rowid を使わないので、新しい行の rowid が 1 回目の見積りからずれ、その空きを読み直す。
    trips: [[3, 5], [3, 5], [3, 5]],
  },
  {
    name: "親 1 行と、その子",
    stmts: (n, base) => [["INSERT INTO ord VALUES (?, ?)", [`o${base}`, n]], ...each(n - 1, (i): Stmt => ["INSERT INTO line VALUES (?, ?, ?)", [`o${base}`, i, "sku"]])],
    trips: [[2, 2], [2, 2], [2, 2]],
  },
  {
    name: "SELECT だけ (鍵の読みと、一意索引の読みを交互に)",
    stmts: (n, base) => each(n, (i) => (i % 2 ? ["SELECT id, grp FROM usr WHERE email = ?", [`e${base + i}@x`]] : ["SELECT bal FROM acct WHERE id = ?", [id(base + i)]])),
    // 2 回読む: 一意索引の項目を読んでから、その指す行を読む。
    trips: [[2, 3], [2, 3], [2, 3]],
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
    trips: [[2, 4], [2, 4], [2, 4]],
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

  it("鍵の数が 1 回の上限 (512) を超える束は、窓を分けて読む: 往復は、鍵の数 / 512 に比例する", async () => {
    // 400 文の INSERT は 1,200 鍵 (主キーの項目、一意索引の項目、採番する rowid の空き)。3 つの窓に分かれる。
    const stmts = each(400, (i): Stmt => ["INSERT INTO usr VALUES (?, ?, ?)", [`w${i}`, `w${i}@x`, i % 5]]);
    const [one, four] = [await batch(beds[0]!, stmts), await batch(beds[1]!, stmts)];
    if (process.env.STATS) console.log(`  400 文  1R: ${one.trips} 段・RPC ${one.rpcs} (${one.methods})   4R: ${four.trips} 段・RPC ${four.rpcs} (${four.methods})`);
    // 先読みを入れる前は 401 段と 403 段。
    expect([one.trips, four.trips]).toEqual([5, 6]);
  });
});

// 先読みは、文が読むはずの鍵を先に読む。束が途中で止まるか、前の文の書込で読む鍵が変わると、読んだ値は使われずに終わる。
// その費用を固定する: 余分に読む行は、先読みした鍵の数まで。往復は、先読みの 1 回分 (Region をまたげば 2 回分) まで。
// 先読みの RPC が失敗したときは、先読みをしない束と同じ費用になる (文が自分で読む)。
describe("使われない先読みと、失敗した先読みの費用", () => {
  /** 配置ごとに、先読みをする束・しない束・先読みの RPC が失敗する束。3 つに同じ文を流すので、データは揃ったまま。 */
  const beds: { on: CostBed; off: CostBed; failing: CostBed }[] = [];
  /** 行の大きい表 (1 行 20 KiB が 100 行で 2 MiB)。主キーを宣言した表 (行は項目と一緒に読まれる) と、行そのものが鍵の表。 */
  const BIG = [
    "CREATE TABLE doc (id TEXT PRIMARY KEY, n INTEGER NOT NULL, body TEXT)",
    "CREATE TABLE page (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, body TEXT)",
    ...Array.from({ length: 10 }, (_, p) => `INSERT INTO doc VALUES ${Array.from({ length: 10 }, (_, i) => `('${id(p * 10 + i)}', 0, '${"x".repeat(20_000)}')`).join(", ")}`),
    ...Array.from({ length: 10 }, (_, p) => `INSERT INTO page VALUES ${Array.from({ length: 10 }, (_, i) => `(${p * 10 + i + 1}, 0, '${"x".repeat(20_000)}')`).join(", ")}`),
    // 1 行が 80 KiB (列は 40 KiB ずつなので、行の外には出ない)。取引は、64 KiB を超える値を覚えない。
    "CREATE TABLE wide (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, a TEXT, b TEXT)",
    ...Array.from({ length: 20 }, (_, i) => `INSERT INTO wide VALUES (${i + 1}, 0, '${"a".repeat(40_000)}', '${"b".repeat(40_000)}')`),
  ];
  beforeAll(async () => {
    for (const [, spans] of LAYOUTS)
      beds.push({
        on: await CostBed.of([...SETUP, ...BIG], spans()),
        off: await CostBed.of([...SETUP, ...BIG], spans(), 1, { batchPrefetch: false }),
        failing: await CostBed.of([...SETUP, ...BIG], spans(), 1, { faults: { batchPrefetchFails: true } }),
      });
  });
  afterAll(() => beds.forEach((b) => Object.values(b).forEach((bed) => bed.close())));

  type Cost = readonly [rows: number, rpcs: number, trips: number, received: number];
  /** 束を流して、読んだ行・RPC・往復と、文ごとの答えか誤りを返す。誤りで止まった束は巻き戻す。 */
  const flow = async (bed: CostBed, steps: readonly (Stmt | { readonly skip: Stmt })[]): Promise<{ cost: Cost; answers: string }> => {
    const answers: string[] = [];
    const step = (s: Stmt | { readonly skip: Stmt }): RequestStep => {
      const [sql, params] = "skip" in s ? s.skip : s;
      return {
        statement: () => ({ sql, params: params.map(value) }),
        succeeded: (r) => answers.push(JSON.stringify(r.rows, (_, v) => (typeof v === "bigint" ? String(v) : v))),
        // Hrana の batch の条件付きの段: 前の段が失敗していれば流さない。ここでは、いつも流さない。
        ...("skip" in s ? { when: () => false } : {}),
      };
    };
    const m = await (bed as unknown as { observe(run: () => Promise<{ rows: SqlValue[][] }>): Promise<Measure> }).observe(async () => {
      try {
        await bed.engine.runSteps([step(["BEGIN", []]), ...steps.map(step), step(["COMMIT", []])]);
      } catch (e) {
        answers.push(`error: ${(e as Error).message}`);
        if (bed.engine.inTransaction()) await bed.engine.rollback();
      }
      return { rows: [] };
    });
    return { cost: [m.rows, m.rpcs, m.trips, m.received], answers: answers.join("\n") };
  };
  /** 3 つの束に同じ文を流し、配置ごとの [先読みあり, なし] の費用を返す。答えは 3 つとも同じ。 */
  const compare = async (steps: readonly (Stmt | { readonly skip: Stmt })[]) => {
    const out: { on: Cost; off: Cost; failing: Cost }[] = [];
    for (const b of beds) {
      const [on, off, failing] = [await flow(b.on, steps), await flow(b.off, steps), await flow(b.failing, steps)];
      expect(on.answers).toBe(off.answers);
      expect(failing.answers).toBe(off.answers);
      out.push({ on: on.cost, off: off.cost, failing: failing.cost });
    }
    if (process.env.STATS) console.log(out.map((o, i) => `  ${LAYOUTS[i]![0]}: あり ${o.on.join("/")}  なし ${o.off.join("/")}  失敗 ${o.failing.join("/")}  (行/RPC/段/受け取ったバイト)`).join("\n"));
    // 受け取ったバイトは、形ごとに確かめる。
    const three = (c: Cost): [number, number, number] => [c[0], c[1], c[2]];
    return out.map((o) => ({ on: three(o.on), off: three(o.off), failing: three(o.failing), bytes: { on: o.on[3], off: o.off[3] } }));
  };
  const updates = (from: number, n: number) => each(n, (i): Stmt => ["UPDATE acct SET bal = bal + 1 WHERE id = ?", [id(from + i)]]);

  it("最初の文が失敗して止まる束: 残りの 19 文の鍵 (項目と行) を読んだ分だけ増える", async () => {
    // 既にある鍵の INSERT で止まる。先読みは、20 文の鍵を読んでいる: INSERT の主キーの項目とその行、UPDATE 19 文の項目と行。
    const got = await compare([["INSERT INTO acct VALUES (?, 'o', 1)", [id(0)]], ...updates(1, 19)]);
    // 先読みなし: INSERT が主キーの項目を読み、当たった行を読んで、誤りになる (2 行、2 往復)。
    expect(got.map((g) => g.off)).toEqual([[2, 2, 2], [2, 2, 2]]);
    // 先読みあり: 20 の項目と 20 の行を 1 回で読む。余分は 38 行 (残りの 19 文の鍵の数)。往復は増えない。
    expect(got.map((g) => g.on)).toEqual([[40, 1, 1], [40, 2, 2]]);
    expect(got.map((g) => g.failing)).toEqual(got.map((g) => g.off));
  });

  it("後ろの段が流れない束 (Hrana の条件付きの段): 流れなかった 19 文の鍵を読んだ分だけ増える", async () => {
    const got = await compare([...updates(20, 1), ...updates(21, 19).map((skip) => ({ skip }))]);
    expect(got.map((g) => g.off)).toEqual([[3, 2, 2], [3, 2, 2]]);
    // 余分は 38 行 (流れなかった 19 文の項目と行)。往復は、Region をまたぐ配置で 1 つ増える (取引の最初の読取は 1 回ずつ送る)。
    expect(got.map((g) => g.on)).toEqual([[41, 2, 2], [41, 3, 3]]);
    expect(got.map((g) => g.failing)).toEqual(got.map((g) => g.off));
  });

  it("前の文が消した行を、後ろの文が鍵で読む束: 読んだ値は使われない (取引は自分の書込を先に見る)", async () => {
    // 範囲で消す文は先読みしない。後ろの 19 文は、消した行を鍵で読む: 先読みなしなら、自分の書込だけで答えて、何も読まない。
    const got = await compare([["DELETE FROM acct WHERE id >= ? AND id < ?", [id(40), id(60)]], ...each(19, (i): Stmt => ["SELECT bal FROM acct WHERE id = ?", [id(40 + i)]])]);
    const extra = got.map((g) => [g.on[0] - g.off[0], g.on[1] - g.off[1], g.on[2] - g.off[2]]);
    // 先に読んだのは 19 の項目と 19 の行。行は、消す文が自分で読むはずだったものなので、余分は項目の 19 行と、1 往復。
    expect(extra).toEqual([[19, 1, 1], [19, 1, 1]]);
    expect(got.map((g) => g.failing)).toEqual(got.map((g) => g.off));
  });

  // 取引が覚えられる値は 1 MiB まで。覚えられない分まで先に読むと、文がもう 1 度読むことになる (大きさの上限を入れる前は、
  // 受け取るバイトが doc で 1.5 倍、page で 2 倍になった)。先読みは 1 回に 512 KiB までを読み、続きは次の窓が読む: 2 MiB の束は
  // 5 つの窓に分かれ、受け取るバイトは増えず、往復は 102 から 6 になる。
  it.each([
    ["doc", (i: number) => id(i), [306, 7, 6], [300, 103, 102]],
    ["page", (i: number) => i + 1, [203, 7, 6], [200, 103, 102]],
  ] as const)("行の大きい表 %s の 100 行 (2 MiB) を書き換える束: 覚えられる分だけを先に読み、受け取るバイトは増えない", async (table, key, on, off) => {
    const got = await compare(each(100, (i): Stmt => [`UPDATE ${table} SET n = n + 1 WHERE id = ?`, [key(i)]]));
    expect(got.map((g) => g.on)).toEqual([on, on]);
    expect(got.map((g) => g.off)).toEqual([off, off]);
    for (const g of got) expect(g.bytes.on).toBeLessThanOrEqual(g.bytes.off);
    expect(got.map((g) => g.failing)).toEqual(got.map((g) => g.off));
  });

  it("取引が覚えない大きさの行 (80 KiB) の束: 最初の窓 (512 KiB まで) を読んだところで、先読みをやめる", async () => {
    const got = await compare(each(20, (i): Stmt => ["UPDATE wide SET n = n + 1 WHERE id = ?", [i + 1]]));
    // 先読みなし: 覚えられない行は、文が探すときと書くときに 1 度ずつ読む (1 文に 2 往復)。
    expect(got.map((g) => g.off)).toEqual([[60, 43, 42], [60, 43, 42]]);
    // 余分は、最初の窓で読んだ 6 行 (480 KiB) と 1 往復。その後は、文が自分で読む。
    expect(got.map((g) => g.on)).toEqual([[67, 44, 43], [67, 44, 43]]);
    for (const g of got) expect(g.bytes.on - g.bytes.off).toBeLessThanOrEqual(512 * 1024);
  });

  it("UPDATE・UPSERT・SELECT の混ざった 20 文の束: 先読みをしない束との比較", async () => {
    const got = await compare(
      each(20, (i): Stmt =>
        i % 3 === 0
          ? ["UPDATE acct SET bal = bal + 1 WHERE id = ?", [id(200 + i)]]
          : i % 3 === 1
            ? ["INSERT INTO acct VALUES (?, 'o', 1) ON CONFLICT (id) DO UPDATE SET bal = bal + excluded.bal", [i % 2 ? id(200 + i) : `x${i}`]]
            : ["SELECT id, grp FROM usr WHERE email = ?", [`e${200 + i}@x`]],
      ),
    );
    // 直列の往復は [先読みなし, あり] で、1 Region が 27 → 3、4 Region が 28 → 5。読む行は同じ。
    expect(got.map((g) => [g.off[2], g.on[2]])).toEqual([[27, 3], [28, 5]]);
    expect(got.map((g) => g.on[0])).toEqual(got.map((g) => g.off[0]));
  });

  it("先読みの RPC が失敗した束は、先読みをしない束と同じ費用で、同じ答えになる", async () => {
    const got = await compare(SHAPES[7]!.stmts(20, 100));
    expect(got.map((g) => g.failing)).toEqual(got.map((g) => g.off));
    expect(got.map((g) => g.on[2])).toEqual([2, 4]);
    for (const g of got) expect(g.on[0]).toBeLessThanOrEqual(g.off[0]);
  });
});
