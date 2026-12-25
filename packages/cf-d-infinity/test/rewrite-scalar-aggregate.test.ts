// 規則 2 オラクル (I6): 相関スカラー集約を先に集約するとき、外側が索引で絞れていれば、内側を外側の鍵だけに絞る
// (src/sql/decorrelate.ts の reduceInnerByOuterKeys)。乱択の検査は test/cost-oracle.test.ts。

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { SCHEMA, fixture } from "./cost/fixture";

describe("相関スカラー集約は、外側が絞れていれば内側の表を読み切らない", () => {
  let f: Awaited<ReturnType<typeof fixture>>;
  beforeAll(async () => {
    f = await fixture(SCHEMA);
  });
  afterAll(() => f.close());

  for (const sql of [
    // 外側は 20 行 (行ごとの評価に残す 8 行を超える)。
    "SELECT id, (SELECT count(*) FROM c WHERE c.p = p.id) FROM p WHERE at BETWEEN 1000 AND 1190 ORDER BY id",
    "SELECT id, (SELECT max(c.at) FROM c WHERE c.p = p.id), (SELECT count(*) FROM c WHERE c.p = p.id AND c.g = 1) FROM p WHERE name = 'n7' ORDER BY id",
    "SELECT id FROM c WHERE p IN (4, 5, 6, 7) AND at = (SELECT max(x.at) FROM c x WHERE x.p = c.p) ORDER BY id",
    // 外側に同じ鍵が重なる。
    "SELECT c.id, (SELECT count(*) FROM c x WHERE x.p = c.p) FROM c WHERE c.at BETWEEN 700 AND 900 ORDER BY c.id",
  ])
    it(sql, async () => {
      const { rows, plan } = await f.cost(sql);
      expect(plan).toContain("IndexLookupJoin");
      expect(rows, plan).toBeLessThanOrEqual(400);
    });

  // 内側を外側の鍵で絞る書換えは、外側の計画を 2 度評価する (鍵を取り出す側と、値を結び付ける側)。鍵の側は鍵の列だけに
  // 刈られて別の索引を読むので、どの行を返すかが決まっていない外側は、2 度で違う行になる。p の子は、どの行も 3 つ。
  for (const from of [
    "SELECT * FROM p LIMIT 20",
    "SELECT * FROM p LIMIT 20 OFFSET 50",
    "SELECT * FROM p WHERE at >= 0 LIMIT 20",
    "SELECT * FROM (SELECT x.*, row_number() OVER (PARTITION BY g ORDER BY g) AS r FROM p x) WHERE r <= 7",
  ])
    it(`返す行が決まっていない外側は絞らず、どの行の値も正しい: ${from}`, async () => {
      const { rows } = await f.engine.run(`SELECT p.id, p.name, (SELECT count(*) FROM c WHERE c.p = p.id) FROM (${from}) p`);
      expect(rows.length).toBeGreaterThan(8);
      expect(rows.filter((r) => String(r[2]?.value) !== "3")).toEqual([]);
      expect((await f.engine.explain(`SELECT p.id, p.name, (SELECT count(*) FROM c WHERE c.p = p.id) FROM (${from}) p`)).physical).not.toContain("IndexLookupJoin");
    });

  it("同じ順位の行がある ORDER BY ... LIMIT は、主キーで順が決まるので絞り、どの行の値も正しい", async () => {
    const sql = "SELECT p.id, p.name, (SELECT count(*) FROM c WHERE c.p = p.id) FROM (SELECT * FROM p ORDER BY g LIMIT 20) p";
    const { rows, plan } = await f.cost(sql, false);
    expect(plan).toContain("IndexLookupJoin");
    // 外側を 2 度読む分 (g の等しい 200 行を索引から 2 度) と、当たった 20 行の子。内側の 1,800 行は読み切らない。
    expect(rows).toBeLessThanOrEqual(2_000);
    expect((await f.engine.run(sql)).rows.filter((r) => String(r[2]?.value) !== "3")).toEqual([]);
  });

  it("外側が絞れていなければ、内側を 1 度読んで集約する (答えは同じ)", async () => {
    const { plan } = await f.cost("SELECT id, (SELECT count(*) FROM c WHERE c.p = p.id) FROM p WHERE name LIKE '%7' ORDER BY id");
    expect(plan).toContain("HashJoin");
  });
});
