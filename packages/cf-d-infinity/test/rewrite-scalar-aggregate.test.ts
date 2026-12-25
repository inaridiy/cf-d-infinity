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

  it("外側が絞れていなければ、内側を 1 度読んで集約する (答えは同じ)", async () => {
    const { plan } = await f.cost("SELECT id, (SELECT count(*) FROM c WHERE c.p = p.id) FROM p WHERE name LIKE '%7' ORDER BY id");
    expect(plan).toContain("HashJoin");
  });
});
