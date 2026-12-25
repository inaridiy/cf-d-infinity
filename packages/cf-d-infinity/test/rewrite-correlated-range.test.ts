// 規則 2 オラクル (I6): 相関の条件が範囲のとき、内側を外側の値で索引の区間にする (src/sql/outer-binding.ts)。
// 乱択の検査は test/cost-oracle.test.ts。分散問い合わせの Reduce では計画し直さない (test/q6-q8-mpp-replays.test.ts)。

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { SCHEMA, fixture } from "./cost/fixture";

describe("相関の範囲条件は、内側の表の大きさに依らない", () => {
  let f: Awaited<ReturnType<typeof fixture>>;
  beforeAll(async () => {
    f = await fixture(SCHEMA);
  });
  afterAll(() => f.close());

  for (const sql of [
    // 直前の行。
    "SELECT id, (SELECT max(x.at) FROM p x WHERE x.at < p.at) FROM p WHERE id IN (5, 300)",
    // 順位。
    "SELECT id, (SELECT count(*) FROM c x WHERE x.p = c.p AND x.at <= c.at) FROM c WHERE p = 9 ORDER BY id",
    // 近くに行があるか。
    "SELECT id FROM p WHERE id = 40 AND EXISTS (SELECT 1 FROM p x WHERE x.at > p.at AND x.at <= p.at + 30)",
    // 親ごとの最新。
    "SELECT id FROM c WHERE p = 12 AND NOT EXISTS (SELECT 1 FROM c x WHERE x.p = c.p AND x.at > c.at)",
    "SELECT id, CASE WHEN at BETWEEN 100 AND 200 THEN (SELECT count(*) FROM c x WHERE x.at BETWEEN p.at AND p.at + 50) END FROM p WHERE id = 15",
    "UPDATE p SET name = (SELECT x.name FROM p x WHERE x.at < p.at ORDER BY x.at DESC LIMIT 1) WHERE id = 50 RETURNING name",
  ])
    it(sql, async () => {
      const { rows, plan } = await f.cost(sql);
      expect(rows, plan).toBeLessThanOrEqual(64);
    });

  it("親和性の変換が内側の列に掛かる比較は、定数に置き換えない (答えは同じ)", async () => {
    // name は TEXT、at は INTEGER。`x.name < p.at` は name の値を数値にして比べる。
    await f.cost("SELECT id, (SELECT count(*) FROM p x WHERE x.name < p.at AND x.id <= 3) FROM p WHERE id = 2");
    await f.cost("SELECT id, (SELECT count(*) FROM p x WHERE x.at > p.name AND x.id <= 3) FROM p WHERE id = 2");
  });

  it("確かめた範囲に入る行の書込とは競合し、範囲の外の書込とは競合しない", async () => {
    const read = "SELECT (SELECT count(*) FROM p x WHERE x.at > p.at AND x.at <= p.at + 30) FROM p WHERE id = 40";
    expect(await f.conflicts(read, "INSERT INTO p VALUES (300001, 'r1@x', 'r', 0, 415)")).toBe(true);
    expect(await f.conflicts(read, "INSERT INTO p VALUES (300002, 'r2@x', 'r', 0, 5000)")).toBe(false);
  });
});
