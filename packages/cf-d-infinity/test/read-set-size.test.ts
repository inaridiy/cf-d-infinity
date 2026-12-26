// 規則 2 オラクル: 1 つの取引が持つ、読んだ区間の数。
//
// 取引は、値を渡した区間を確定まで持ち、確定のときに Region に検証させる。主キーの範囲や順で読む文は、slot ごとに区間を 1 つ
// 持つので、1 文で 64 区間になる。まとめずに持つと、同じ文を繰り返すだけで Worker のメモリが文の数に比例して増え (区間 1 つが
// 約 0.55 KiB。主キーの順 + LIMIT の文を 2,000 回で 124 MiB)、確定の要求も、Region の検証の CPU も、2PC の予約の行も区間の数に
// 比例する。
//
// 取引は、区間が増えたら途中でまとめ (同じ区間、重なる区間、隣り合う区間は 1 つになる。検証する集合は変わらない)、まとめても
// 上限を超えるときは、同じ (表, 索引, slot) の中の区間を、間の鍵も含む 1 つに広げる (src/txn/read-set.ts)。広げた区間は、
// 元の区間を全部覆う: 検証する範囲が広くなるだけで、直列性は変わらない。代償は、本当は読んでいない鍵への書込との競合。

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { ConflictError } from "../src/errors";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { MAX_READ_SPANS } from "../src/txn/read-set";
import { CostBed } from "./cost/harness";
import { spansFromCuts, tableSlotCuts } from "./sim/region-cuts";
import { SimCluster } from "./sim/sim-cluster";

const ROWS = 4_000;
const id = (n: number) => `k${String(n).padStart(5, "0")}`;
const SETUP = [
  "CREATE TABLE t (id TEXT PRIMARY KEY, g INTEGER, v INTEGER)",
  "CREATE TABLE w (k INTEGER PRIMARY KEY, v INTEGER)",
  ...Array.from({ length: ROWS / 200 }, (_, p) => `INSERT INTO t VALUES ${Array.from({ length: 200 }, (_, i) => `('${id(p * 200 + i)}', ${(p * 200 + i) % 400}, 0)`).join(", ")}`),
];

interface Held {
  /** 検証する区間と、検証を求めない区間の数の合計。 */
  spans: number;
  /** 区間を広げた回数。 */
  widened: number;
}

describe("取引が持つ、読んだ区間の数", () => {
  let bed: CostBed;
  beforeAll(async () => {
    bed = await CostBed.of(SETUP, spansFromCuts([]));
  });
  afterAll(() => bed.close());

  const held = (): Held => {
    const txn = (bed.engine as unknown as { activeTxn: Record<"reads" | "unrecorded", { length?: number; size?: number; widened?: number }> }).activeTxn;
    const size = (x: { length?: number; size?: number }) => x.size ?? x.length ?? 0;
    return { spans: size(txn.reads) + size(txn.unrecorded), widened: (txn.reads.widened ?? 0) + (txn.unrecorded.widened ?? 0) };
  };
  /** 取引を開いて n 文を流し、確定の前に持っている区間を返す。取引は取り消す。 */
  const after = async (n: number, sql: (i: number) => string): Promise<Held> => {
    await bed.begin();
    try {
      for (let i = 0; i < n; i++) expect((await bed.measure(sql(i), "txn")).outcome).not.toHaveProperty("error");
      return held();
    } finally {
      await bed.end("ROLLBACK");
    }
  };

  it("同じ文を 600 回流しても、持つ区間は増えない", async () => {
    // 1 回で、検証する側と検証を求めない側に 64 区間ずつ載る。まとめなければ 76,800 区間。
    const h = await after(600, () => "SELECT id FROM t ORDER BY id LIMIT 20");
    expect(h.spans).toBeLessThanOrEqual(4_096);
    expect(h.widened).toBe(0);
  });

  it("違う範囲を 1,000 回読んでも、持つ区間は上限まで", async () => {
    // ページ送り。どのページも別の 64 区間を載せる。まとめるだけでは 128,000 区間のまま。
    const h = await after(1_000, (i) => `SELECT id FROM t WHERE id > '${id(i * 4)}' ORDER BY id LIMIT 4`);
    expect(h.spans).toBeLessThanOrEqual(2 * MAX_READ_SPANS);
    expect(h.widened).toBeGreaterThan(0);
  });

  it("30 文の取引 (1,920 区間) では、区間を広げない", async () => {
    const h = await after(30, (i) => `SELECT id FROM t WHERE id >= '${id(i * 100)}' AND id < '${id(i * 100 + 3)}'`);
    expect(h.spans).toBe(30 * 64);
    expect(h.widened).toBe(0);
  });
});

// 上限を小さくして、少ない文で区間を広げさせる。
describe("読んだ区間を広げた取引", () => {
  const cluster = async (regions: "1R" | "2R") => {
    const c = new SimCluster<V2CoprocessorPlan>({
      seed: 1,
      regionSpans: regions === "1R" ? spansFromCuts([]) : spansFromCuts(tableSlotCuts([1], 2)),
      coprocessorRunner: runV2Coprocessor,
      maxReadSpans: 8,
    });
    const engine = new SqlEngine(c.client);
    for (const sql of SETUP) await c.run(engine.run(sql));
    return { c, engine };
  };
  const ranges = (n: number) => Array.from({ length: n }, (_, i) => `SELECT id FROM t WHERE id >= '${id(i * 100)}' AND id < '${id(i * 100 + 3)}'`);
  const widenedOf = (engine: SqlEngine) => {
    const { reads } = (engine as unknown as { activeTxn: { reads: { spans(): unknown; widened: number } } }).activeTxn;
    reads.spans();
    return reads.widened;
  };

  it.each(["1R", "2R"] as const)("%s: 読んでいない鍵でも、広げた区間の中に書かれると競合する。外に書かれても競合しない", async (regions) => {
    const { c, engine } = await cluster(regions);
    try {
      const other = new SqlEngine(c.newClient());
      const attempt = async (write: string) =>
        c.run(
          (async () => {
            await engine.begin();
            // 鍵 k00000〜k00902 の間の、10 の範囲 (3 鍵ずつ) を読む。
            for (const sql of ranges(10)) await engine.run(sql);
            expect(widenedOf(engine)).toBeGreaterThan(0);
            await engine.run("INSERT INTO w VALUES (NULL, 1)");
            await other.run(write);
            try {
              await engine.commit();
              return "committed";
            } catch (e) {
              if (e instanceof ConflictError) return "conflict";
              throw e;
            }
          })(),
        );
      // 読んだ範囲の間に入る鍵 (読んではいない) を足す。主キーの項目が、広げた区間の中に入る。
      expect(await attempt(`INSERT INTO t VALUES ('${id(450)}x', 0, 0)`)).toBe("conflict");
      // 読んだ範囲のどれよりも後ろの鍵。どの slot でも、広げた区間の外にある。
      expect(await attempt(`INSERT INTO t VALUES ('${id(3_000)}x', 0, 0)`)).toBe("committed");
      // 行だけを書き換える (主キーの項目は変わらない)。読んだのは項目なので、広げても競合しない。
      expect(await attempt(`UPDATE t SET v = v + 1 WHERE id = '${id(451)}'`)).toBe("committed");
      // ほかの表への書込。
      expect(await attempt("INSERT INTO w VALUES (NULL, 2)")).toBe("committed");
    } finally {
      c.close();
    }
  });

  it("取引の中で作った表の区間は、広げても巻き込まない: 作った表を読み書きして確定できる", async () => {
    const { c, engine } = await cluster("2R");
    try {
      const rows = await c.run(
        (async () => {
          await engine.begin();
          for (const sql of ranges(10)) await engine.run(sql);
          await engine.run("CREATE TABLE made (id TEXT PRIMARY KEY, v INTEGER)");
          for (let i = 0; i < 40; i++) await engine.run(`INSERT INTO made VALUES ('${id(i)}', ${i})`);
          for (let i = 0; i < 10; i++) await engine.run(`SELECT id FROM made WHERE id >= '${id(i * 4)}' AND id < '${id(i * 4 + 2)}'`);
          for (const sql of ranges(20).slice(10)) await engine.run(sql);
          expect(widenedOf(engine)).toBeGreaterThan(0);
          await engine.commit();
          return (await engine.run("SELECT count(*), sum(v) FROM made")).rows;
        })(),
      );
      expect(rows.map((r) => r.map((v) => Number(v?.value)))).toEqual([[40, 780]]);
    } finally {
      c.close();
    }
  });
});
