// Region が 1 つの読取で同時に持つページの大きさ (規則 2 オラクル、資源の上限)。
//
// Region (Durable Object) の記憶は 128 MiB。カーソルは SQLite から行をページで読み、次のページを読むまで手元に持つ。
// 主キーの順に slot を併合する読取 (test/pk-order.test.ts) は、slot の数 (256) だけカーソルを同時に開くので、
// ページの大きさを 1 つのカーソルごとに決めていると、合計が Region の記憶を超える。
// MvccStore.cursorBytes が、開いているカーソルの持つ値の大きさの合計と、その最大を数える。ここで上限を確かめる。

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { MERGE_PAGE_BYTES, runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { CURSOR_PAGE_BYTES } from "../src/storage/mvcc-store";
import { SimCluster } from "./sim/sim-cluster";

const MIB = 1 << 20;
type Cluster = SimCluster<V2CoprocessorPlan>;

/** 文を流し、どの Region でも、同時に持ったページの大きさの最大を返す。 */
async function peakOf(c: Cluster, e: SqlEngine, sql: string): Promise<{ peak: number; rows: number }> {
  const stores = c.meta.routes().map((r) => c.region(r.regionId).store);
  for (const s of stores) s.cursorBytes.peak = s.cursorBytes.held;
  const { rows } = await c.run(e.run(sql));
  // 読み終えたら、何も持っていない。
  expect(stores.map((s) => s.cursorBytes.held), sql).toEqual(stores.map(() => 0));
  return { peak: Math.max(...stores.map((s) => s.cursorBytes.peak)), rows: rows.length };
}

describe("カーソルが同時に持つページの大きさ", () => {
  let c: Cluster;
  let e: SqlEngine;
  const ROWS = 3_000;
  beforeAll(async () => {
    c = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions: 1, coprocessorRunner: runV2Coprocessor });
    e = new SqlEngine(c.client);
    // p: 1 行 16 KB。slot ごとに 12 行ほど。
    await e.run("CREATE TABLE p (id INTEGER PRIMARY KEY, g INT, body TEXT)");
    for (let at = 0; at < ROWS; at += 100)
      await e.run(`INSERT INTO p SELECT value, value, printf('%.*c', 16000, 'x') FROM json_each('[${Array.from({ length: 100 }, (_, i) => at + i + 1).join(",")}]')`);
    // mixed: 小さい行が続いた後に、1 行 480 KB (60 KB の列が 8 つ。どの列も TOAST の閾値より小さく、行に入ったまま) が続く。
    await e.run(`CREATE TABLE mixed (owner INT, seq INT, ${Array.from({ length: 8 }, (_, i) => `c${i} TEXT`).join(", ")}, PRIMARY KEY (owner, seq)) WITHOUT ROWID`);
    await e.run(`INSERT INTO mixed (owner, seq, c0) SELECT 1, value, 'small' FROM json_each('[${Array.from({ length: 400 }, (_, i) => i).join(",")}]')`);
    for (let at = 0; at < 140; at += 10)
      await e.run(
        `INSERT INTO mixed SELECT 1, 1000 + value, ${Array.from({ length: 8 }, () => "printf('%.*c', 60000, 'y')").join(", ")} FROM json_each('[${Array.from({ length: 10 }, (_, i) => at + i).join(",")}]')`,
      );
  }, 300_000);
  afterAll(() => c.close());

  // 併合の読取。全部の区間のページを合わせて、MERGE_PAGE_BYTES まで。
  for (const sql of [
    "SELECT id FROM p ORDER BY id LIMIT 5",
    // 条件に当たる行が少ない。どの slot も深く読み進む。
    "SELECT id FROM p WHERE g > 2990 ORDER BY id LIMIT 5",
    "SELECT id FROM p ORDER BY id LIMIT 5 OFFSET 2900",
    "SELECT id FROM p ORDER BY id DESC LIMIT 5 OFFSET 2900",
    "SELECT max(id) FROM p WHERE g < 10",
  ])
    it(`併合: ${sql}`, async () => {
      const { peak, rows } = await peakOf(c, e, sql);
      expect(rows).toBeGreaterThan(0);
      expect(peak / MIB, `${(peak / MIB).toFixed(1)} MiB`).toBeLessThanOrEqual(MERGE_PAGE_BYTES / MIB);
    });

  // 普通の走査。カーソルは 1 つで、ページは CURSOR_PAGE_BYTES まで (それより大きい行は、1 行ずつ)。
  for (const sql of [
    "SELECT count(body) FROM p",
    "SELECT id, length(body) FROM p WHERE g > 2990",
    // 小さい行でページが伸びた後に、大きい行が続く。
    "SELECT count(c7) FROM mixed WHERE owner = 1",
    "SELECT seq, length(c7) FROM mixed WHERE owner = 1 AND seq >= 390",
  ])
    it(`走査: ${sql}`, async () => {
      const { peak } = await peakOf(c, e, sql);
      expect(peak / MIB, `${(peak / MIB).toFixed(1)} MiB`).toBeLessThanOrEqual(CURSOR_PAGE_BYTES / MIB + 0.5);
    });

  it("1 つの slot の中の併合も、大きい行をまとめて持たない", async () => {
    const { peak, rows } = await peakOf(c, e, "SELECT seq FROM mixed WHERE owner = 1 ORDER BY seq DESC LIMIT 3 OFFSET 130");
    expect(rows).toBe(3);
    expect(peak / MIB, `${(peak / MIB).toFixed(1)} MiB`).toBeLessThanOrEqual(CURSOR_PAGE_BYTES / MIB + 0.5);
  });
});
