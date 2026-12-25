// 宣言した主キーの順に読んで、鍵でない列の条件に当たる行を n 件取る文 (続きから読むページ送り) の読み方 (plan.ts の ordered_filter)。
//
//   SELECT * FROM jobs WHERE removed_at IS NULL AND id > 'k1' ORDER BY id LIMIT 20
//
// 主キーを宣言した rowid の表では、鍵の順は索引の項目にあり、条件は行を読むまで分からない。項目を並びの順に束で読み、束の行に
// Region が条件を当て、n 件当たれば止まる。当たりが薄ければ束を広げ、予算 (4,096 件の項目) に収まらなければ、表を 1 度読む計画で
// 答えを作り直す。読む行と往復は、表の大きさに依らない (当たらない条件は、表を 1 度読む分だけ)。
// 乱択の検査: test/cost-oracle.test.ts (SQLite が実際に調べた行と比べる)、test/key-order-serial.test.ts (読取集合)、
// test/declared-key-layout.test.ts (鍵の形)。

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { ConflictError } from "../src/errors";
import { SqlEngine } from "../src/exec/engine";
import { sleep } from "../src/runtime";
import type { SqlValue } from "../src/value";
import { CostBed, type Outcome } from "./cost/harness";
import { spansFromCuts, tableSlotCuts } from "./sim/region-cuts";

const text = (o: Outcome) => ("error" in o ? o.error : o.rows.map((r) => r.map((v: SqlValue) => (v === null ? "NULL" : String(v.value))).join("|")));
/** jobs の行。every 行に 1 行が removed_at IS NULL (0 なら 1 行もない)。 */
const jobs = (n: number, every: number) =>
  Array.from({ length: n / 500 }, (_, b) => {
    const rows = Array.from({ length: 500 }, (_, k) => {
      const i = b * 500 + k;
      return `('k${i}', ${i % 5}, ${every && i % every === 0 ? "NULL" : i}, printf('%.100c', 'b'))`;
    });
    return `INSERT INTO jobs VALUES ${rows.join(", ")}`;
  });
const DDL = "CREATE TABLE jobs (id TEXT PRIMARY KEY, st INT, removed_at INT, body TEXT)";
const PAGE = "SELECT * FROM jobs WHERE removed_at IS NULL AND id > 'k1' ORDER BY id LIMIT 20";
/** 鍵の範囲がない、同じ文。表を 1 度読む。 */
const FIRST = "SELECT * FROM jobs WHERE removed_at IS NULL ORDER BY id LIMIT 20";

describe("鍵の順に読んで、鍵でない列の条件に当てる: 読む行と往復は表の大きさに依らない", () => {
  // [当たる行の割合、往復の上限、読む行の上限]。2 Region。行の上限は、項目を Region ごとに読む分と、束の行。
  for (const [every, name, trips, rows] of [
    [2, "半分が当たる", 3, 500],
    [10, "10 行に 1 行が当たる", 5, 1_500],
    [100, "100 行に 1 行が当たる", 8, 16_000],
  ] as const)
    it(`${name}: 2,000 行でも 8,000 行でも同じ`, async () => {
      const costs: number[][] = [];
      for (const n of [2_000, 8_000]) {
        const bed = await CostBed.of([DDL, ...jobs(n, every)], spansFromCuts(tableSlotCuts([1], 2)));
        try {
          const got = await bed.measure(PAGE, "auto");
          expect(text(got.outcome)).toEqual(text(bed.sqlite(PAGE, "auto")));
          expect(await bed.explain(PAGE)).toContain("OrderedFilter");
          expect(got.trips, got.methods).toBeLessThanOrEqual(trips);
          expect(got.rows).toBeLessThanOrEqual(rows);
          costs.push([got.trips, got.rows]);
        } finally {
          bed.close();
        }
      }
      if (process.env.STATS) console.log(name, JSON.stringify(costs));
      // 往復は、表が 4 倍になっても増えない。
      expect(costs[1]![0]).toBeLessThanOrEqual(costs[0]![0]!);
    }, 120_000);

  it("当たらない条件: 束を 2 つ読んで見切りを付け、表を 1 度読んで終わる (往復は増えない)", async () => {
    for (const n of [2_000, 8_000]) {
      const bed = await CostBed.of([DDL, ...jobs(n, 0)], spansFromCuts(tableSlotCuts([1], 2)));
      try {
        const got = await bed.measure(PAGE, "auto");
        if (process.env.STATS) console.log("当たらない", n, got.trips, got.rows);
        expect(text(got.outcome)).toEqual([]);
        expect(got.trips, got.methods).toBeLessThanOrEqual(7);
        // 表を 1 度読む分 (行と、一定の数の項目) と、束の分 (Region ごとの項目と、束の行)。
        expect(got.rows).toBeLessThanOrEqual(n + 1_000 + 3 * 4_096);
      } finally {
        bed.close();
      }
    }
  }, 120_000);

  it("鍵の範囲がない文は、表を 1 度読む: 条件が薄くても、表が小さくても、往復は 2 段", async () => {
    for (const every of [2, 0]) {
      const bed = await CostBed.of([DDL, ...jobs(2_000, every)], spansFromCuts(tableSlotCuts([1], 2)));
      try {
        const got = await bed.measure(FIRST, "auto");
        expect(text(got.outcome)).toEqual(text(bed.sqlite(FIRST, "auto")));
        expect(got.trips, got.methods).toBeLessThanOrEqual(2);
        expect(got.rows).toBeLessThanOrEqual(2_000 + 1_000);
      } finally {
        bed.close();
      }
    }
  }, 120_000);

  it("条件が鍵だけの文は、上位 n 件の行を 1 度で引く (行の大きさを知らなくても、64 行までは分けない)", async () => {
    const bed = await CostBed.of([DDL, ...jobs(2_000, 2)], spansFromCuts(tableSlotCuts([1], 2)));
    try {
      for (const limit of [5, 20, 64]) {
        const sql = `SELECT * FROM jobs WHERE id > 'k1' ORDER BY id LIMIT ${limit}`;
        const got = await bed.measure(sql, "auto");
        expect(text(got.outcome)).toEqual(text(bed.sqlite(sql, "auto")));
        expect(got.trips, `${sql}: ${got.methods}`).toBeLessThanOrEqual(3);
      }
    } finally {
      bed.close();
    }
  }, 120_000);

  it("大きい行と大きい LIMIT: 束に当たる行が多くても、Region は上位 n 件だけを返す (メモリの上限を超えない)", async () => {
    // 束は LIMIT の 4 倍の項目を読む。当たった行を全部返すと 4,000 行 × 10 KB で、演算子の上限 (32 MiB) を超えて失敗していた。
    const rows = Array.from({ length: 10 }, (_, b) => `INSERT INTO jobs VALUES ${Array.from({ length: 500 }, (_, i) => `('k${b * 500 + i}', 0, NULL, printf('%.10000c', 'b'))`).join(", ")}`);
    const bed = await CostBed.of([DDL, ...rows], spansFromCuts(tableSlotCuts([1], 2)));
    try {
      const sql = "SELECT id, length(body) FROM (SELECT * FROM jobs WHERE removed_at IS NULL AND id > 'k1' ORDER BY id LIMIT 1000)";
      const got = await bed.measure("SELECT * FROM jobs WHERE removed_at IS NULL AND id > 'k1' ORDER BY id LIMIT 1000", "auto");
      expect("error" in got.outcome ? got.outcome.error : got.outcome.rows.length).toBe(1_000);
      expect(text((await bed.measure(sql, "auto")).outcome)).toEqual(text(bed.sqlite(sql, "auto")));
    } finally {
      bed.close();
    }
  }, 120_000);

  it("LIMIT がとても大きい文は、束に分けず、はじめから表を 1 度読む", async () => {
    const bed = await CostBed.of([DDL, ...jobs(1_000, 2)], spansFromCuts(tableSlotCuts([1], 2)));
    try {
      for (const [limit, plan] of [[10_000, true], [100_000, false]] as const) {
        const sql = `SELECT id FROM jobs WHERE removed_at IS NULL AND id > 'k1' ORDER BY id LIMIT ${limit}`;
        expect((await bed.explain(sql)).includes("OrderedFilter"), sql).toBe(plan);
        expect(text((await bed.measure(sql, "auto")).outcome)).toEqual(text(bed.sqlite(sql, "auto")));
      }
    } finally {
      bed.close();
    }
  }, 120_000);
});

describe("鍵の順に読んで、鍵でない列の条件に当てる: 答えは SQLite と同じ", () => {
  // 束を小さくして (最初の束は 2 件、予算は 40 件)、数十行の表でも束を重ね、続きの位置を鍵から作り、予算を超えて切り替わる。
  for (const [name, options] of [["既定の束", {}], ["小さい束", { orderedFilter: { first: 2, budget: 40 } }], ["すぐ切り替わる束", { orderedFilter: { first: 2, budget: 4 } }]] as const)
    describe(name, () => {
      let bed: CostBed;
      beforeAll(async () => {
        bed = await CostBed.of(
          [
            "CREATE TABLE a (k TEXT PRIMARY KEY, v INT, w TEXT)",
            "CREATE TABLE b (p TEXT NOT NULL, q INT NOT NULL, v INT, w TEXT, PRIMARY KEY (p, q DESC))",
            "CREATE TABLE c (k TEXT COLLATE NOCASE PRIMARY KEY, v INT, w TEXT)",
            "CREATE TABLE d (k INT PRIMARY KEY, v INT, w TEXT)",
            // NULL になりうる複合の鍵。同じ向きなら rowid まで並びが決まり、向きが混ざると決まらない (今までの計画のまま)。
            "CREATE TABLE e (p TEXT, q INT, v INT, w TEXT, PRIMARY KEY (p, q))",
            "CREATE TABLE f (p TEXT, q INT, v INT, w TEXT, PRIMARY KEY (p, q DESC))",
            ...["e", "f"].map((t) => `INSERT INTO ${t} VALUES ${Array.from({ length: 48 }, (_, i) => `(${i % 7 === 6 ? "NULL" : `'${"xyz"[i % 3]}'`}, ${i % 5 === 4 ? "NULL" : i}, ${i % 4}, 'w${i}')`).join(", ")}`),
            // 鍵が NULL の行は、何行でも入る。項目のキーは rowid まで持つ。
            `INSERT INTO a VALUES ${Array.from({ length: 60 }, (_, i) => `(${i % 9 === 8 ? "NULL" : `'k${String(i).padStart(2, "0")}'`}, ${i % 4}, 'w${i}')`).join(", ")}`,
            `INSERT INTO b VALUES ${Array.from({ length: 60 }, (_, i) => `('${"xyz"[i % 3]}', ${i}, ${i % 5}, 'w${i}')`).join(", ")}`,
            `INSERT INTO c VALUES ${Array.from({ length: 40 }, (_, i) => `('${i % 2 ? "K" : "k"}${String(i).padStart(2, "0")}', ${i % 3}, 'w${i}')`).join(", ")}`,
            `INSERT INTO d VALUES ${Array.from({ length: 60 }, (_, i) => `(${i * 7 - 100}, ${i % 6}, 'w${i}')`).join(", ")}`,
          ],
          spansFromCuts(tableSlotCuts([1, 2, 3, 4, 5, 6], 2)),
          1,
          options,
        );
      });
      afterAll(() => bed.close());

      for (const sql of [
        "SELECT * FROM a WHERE v = 1 AND k > 'k10' ORDER BY k LIMIT 5",
        "SELECT * FROM a WHERE v <> 1 ORDER BY k LIMIT 7 OFFSET 3",
        "SELECT * FROM a WHERE v = 2 ORDER BY k DESC LIMIT 6",
        "SELECT * FROM a WHERE v = 2 AND k < 'k40' ORDER BY k DESC LIMIT 4 OFFSET 1",
        // NULL の鍵が並びの先頭 (降順では末尾) に来る。
        "SELECT k, w FROM a WHERE v >= 0 ORDER BY k LIMIT 12",
        "SELECT k, w FROM a WHERE w <> 'w8' ORDER BY k DESC LIMIT 60",
        // 当たらない。
        "SELECT * FROM a WHERE v = 9 ORDER BY k LIMIT 3",
        "SELECT * FROM a WHERE v = 9 AND k > 'k01' ORDER BY k LIMIT 3",
        // 複合の鍵。2 つ目の列は DESC で宣言してある。
        "SELECT * FROM b WHERE v = 3 ORDER BY p, q DESC LIMIT 5",
        "SELECT * FROM b WHERE v <> 3 AND p >= 'y' ORDER BY p, q DESC LIMIT 6 OFFSET 2",
        "SELECT * FROM b WHERE v = 0 ORDER BY p DESC, q LIMIT 4",
        "SELECT * FROM b WHERE v = 0 AND p > 'x' ORDER BY p DESC, q LIMIT 4 OFFSET 3",
        // NOCASE の鍵: 'k02' と 'K03' は、大文字小文字を分けない順に並ぶ。
        "SELECT * FROM c WHERE v = 1 AND k > 'K05' ORDER BY k LIMIT 6",
        "SELECT * FROM c WHERE v = 0 ORDER BY k DESC LIMIT 5",
        // 整数の鍵 (rowid の別名ではない)。
        "SELECT * FROM d WHERE v = 5 AND k > -50 ORDER BY k LIMIT 4",
        "SELECT * FROM d WHERE v < 2 ORDER BY k DESC LIMIT 9 OFFSET 2",
        // NULL を含む複合の鍵: 同じ鍵の値の行が何行もあり、その中は rowid の順。
        "SELECT * FROM e WHERE v <> 2 ORDER BY p, q LIMIT 9",
        "SELECT * FROM e WHERE v = 1 AND p >= 'y' ORDER BY p DESC, q DESC LIMIT 6 OFFSET 1",
        // 項目だけで決まる条件 (鍵の列) は項目の走査が持ち、残りを行に当てる。
        "SELECT * FROM a WHERE k <> 'k12' AND v = 0 AND k > 'k05' ORDER BY k LIMIT 5",
      ])
        it(sql, async () => {
          const got = await bed.measure(sql, "auto");
          expect(text(got.outcome)).toEqual(text(bed.sqlite(sql, "auto")));
          // 鍵の範囲がなければ、表を 1 度読む。
          expect((await bed.explain(sql)).includes("OrderedFilter")).toBe(/ (k|p) (<|>|>=) /.test(sql));
        });

      it("NULL になりうる鍵で、列の向きが混ざった並びは、項目を 1 つに決めないので使わない", async () => {
        const sql = "SELECT * FROM f WHERE v <> 2 AND p > 'a' ORDER BY p, q DESC LIMIT 8";
        expect(await bed.explain(sql)).not.toContain("OrderedFilter");
        expect(text((await bed.measure(sql, "auto")).outcome)).toEqual(text(bed.sqlite(sql, "auto")));
      });

      it("取引の中: 書いていない範囲は同じ読み方、書いた範囲は書込を重ねて読む", async () => {
        await bed.begin();
        try {
          // 表 d に書いても、表 a の項目の区間は書いていない。
          for (const sql of ["UPDATE d SET v = v + 1 WHERE k = -100", "SELECT * FROM a WHERE v = 1 AND k > 'k10' ORDER BY k LIMIT 5"]) {
            expect(text((await bed.measure(sql, "txn")).outcome)).toEqual(text(bed.sqlite(sql, "txn")));
          }
          // 鍵でない列だけを書いた行: 項目は変わらないので同じ読み方で、行は書込を重ねて読む。
          // 行を足す・消す・鍵を書き換える: 項目の区間に書込があるので、束で読む前の読み方になる。
          for (const sql of [
            "UPDATE a SET v = 1 WHERE k = 'k13'",
            "SELECT * FROM a WHERE v = 1 AND k > 'k10' ORDER BY k LIMIT 5",
            "INSERT INTO a VALUES ('k105', 1, 'new')",
            "DELETE FROM a WHERE k = 'k11'",
            "UPDATE a SET k = 'k109' WHERE k = 'k17'",
            "SELECT * FROM a WHERE v = 1 AND k > 'k10' ORDER BY k LIMIT 5",
            "SELECT * FROM a WHERE v = 1 ORDER BY k DESC LIMIT 5 OFFSET 1",
          ]) {
            expect(text((await bed.measure(sql, "txn")).outcome), sql).toEqual(text(bed.sqlite(sql, "txn")));
          }
        } finally {
          await bed.end("ROLLBACK");
        }
      });
    });
});

describe("鍵の順に読んで、鍵でない列の条件に当てる: 使わない形と、読取集合", () => {
  let bed: CostBed;
  beforeAll(async () => {
    bed = await CostBed.of([DDL, "CREATE TABLE marks (id INTEGER PRIMARY KEY)", ...jobs(500, 2)], spansFromCuts(tableSlotCuts([1], 2)));
  });
  afterAll(() => bed.close());

  it("条件が誤りになりうる、副問い合わせを持つ、乱数を使うなら、今までの計画のまま", async () => {
    for (const sql of [
      // abs() は、いちばん小さい整数で誤りになる。どの行まで評価するかで、文が誤りになるかどうかが変わる。
      "SELECT * FROM jobs WHERE abs(st) >= 0 AND id > 'k1' ORDER BY id LIMIT 5",
      "SELECT * FROM jobs WHERE st = (SELECT min(st) FROM jobs) AND id > 'k1' ORDER BY id LIMIT 5",
      "SELECT * FROM jobs WHERE st < abs(random()) AND id > 'k1' ORDER BY id LIMIT 5",
    ]) {
      expect(await bed.explain(sql), sql).not.toContain("OrderedFilter");
      if (!/random/.test(sql)) expect(text((await bed.measure(sql, "auto")).outcome)).toEqual(text(bed.sqlite(sql, "auto")));
    }
  });

  it("並びが鍵の順でなければ使わない。鍵だけの条件は、項目だけで上位 n 件を決める", async () => {
    expect(await bed.explain("SELECT * FROM jobs WHERE removed_at IS NULL ORDER BY st, id LIMIT 5")).not.toContain("OrderedFilter");
    expect(await bed.explain("SELECT * FROM jobs WHERE id > 'k1' ORDER BY id LIMIT 5")).not.toContain("OrderedFilter");
  });

  /** 取引で read を読んでから別の表に書き、別の接続が other を確定する。read が決めた範囲に other が掛かれば、確定は競合になる。 */
  const conflicts = async (read: string, other: string): Promise<boolean> => {
    const c = bed.cluster;
    const t = new SqlEngine(c.newClient());
    await c.run(t.begin());
    await c.run(t.run(read));
    await c.run(t.run("INSERT INTO marks VALUES (NULL)"));
    await c.run(new SqlEngine(c.newClient()).run(other));
    await c.run(sleep(c.rt, 200));
    try {
      await c.run(t.commit());
      return false;
    } catch (e) {
      if (e instanceof ConflictError) return true;
      throw e;
    }
  };

  it("読取集合は、読んだ束の範囲と、その行だけ: その先に行が増えても競合しない", async () => {
    // 5 行は、最初の束 (64 件の項目) の中にある。束は 'k1' の次から 64 件目の項目までを載せる。
    const page = "SELECT id FROM jobs WHERE removed_at IS NULL AND id > 'k1' ORDER BY id LIMIT 5";
    const ids = text((await bed.measure(page, "auto")).outcome) as string[];
    expect(ids).toEqual(text(bed.sqlite(page, "auto")));
    // 束の範囲に行を足す (条件に当たらない行でも、束が調べた範囲の中)。
    expect(await conflicts(page, "INSERT INTO jobs VALUES ('k1000001', 0, NULL, 'x')")).toBe(true);
    // 束が読んだ行を書き換える (当たらなかった行が、当たるようになる)。
    expect(await conflicts(page, "UPDATE jobs SET removed_at = NULL WHERE id = 'k101'")).toBe(true);
    // 束の先に行を足す・書き換える。
    expect(await conflicts(page, "INSERT INTO jobs VALUES ('k9zz', 0, NULL, 'x')")).toBe(false);
    expect(await conflicts(page, "UPDATE jobs SET st = 9 WHERE id = 'k499'")).toBe(false);
    // 範囲の手前。
    expect(await conflicts(page, "INSERT INTO jobs VALUES ('a0', 0, NULL, 'x')")).toBe(false);
  });
});
