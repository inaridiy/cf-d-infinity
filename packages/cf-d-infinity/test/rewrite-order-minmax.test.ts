// 規則 2 オラクル (I6): 並びで読める索引と、1 つの min / max。乱択の検査は test/cost-oracle.test.ts。
//
// - ORDER BY ... LIMIT は、その並びの索引を LIMIT の行数だけ読む。並びの等しい行の順は主キーで決まっている
//   (src/sql/tie-order.ts) ので、主キーを書いていない `ORDER BY at DESC LIMIT 5` も索引の順に読める。
// - 1 つの min / max は、索引の端の 1 行を読む。
// 同じ順位の行の順そのものの検査は test/tie-order.test.ts。

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { SCHEMA, fixture, inserts } from "./cost/fixture";

describe("並びで読める索引と min / max", () => {
  let f: Awaited<ReturnType<typeof fixture>>;
  beforeAll(async () => {
    f = await fixture([
      ...SCHEMA,
      "CREATE INDEX c_at_g0 ON c (at) WHERE g = 0",
      // 主キーが TEXT の表は、行の鍵が隠れた rowid になる。
      "CREATE TABLE h (k TEXT PRIMARY KEY, at INTEGER)",
      "CREATE INDEX h_at ON h (at)",
      ...inserts("h", 600, (i) => `('k${i}', ${i % 50})`),
    ]);
  });
  afterAll(() => f.close());

  for (const sql of [
    // 主キーを書いていない並び。at は行ごとに違う。
    "SELECT name FROM p ORDER BY at DESC LIMIT 5",
    "SELECT id, at FROM p WHERE g = 1 ORDER BY at DESC LIMIT 5",
    // 並びの等しい行がある (同じ name の行は 3 つ、同じ at の行は 12)。昇順の索引を並びの向きに読むので、SQLite と同じ順になる。
    "SELECT id, name FROM p ORDER BY name DESC LIMIT 20",
    "SELECT id, name FROM p ORDER BY name LIMIT 5 OFFSET 10",
    "SELECT k, at FROM h ORDER BY at DESC LIMIT 20",
    // 索引だけで答える。主キーは項目の鍵から読むので、行を取りに行かない。
    "SELECT at FROM h ORDER BY at LIMIT 20",
    // 部分索引。条件が索引の WHERE を満たすので、その索引の順に読む。
    "SELECT id FROM c WHERE g = 0 ORDER BY at DESC LIMIT 5",
    "SELECT id, name FROM p ORDER BY at DESC, id DESC LIMIT 5",
    "SELECT id, name FROM p ORDER BY at, id LIMIT 5 OFFSET 10",
    "SELECT id, at FROM p WHERE g = 1 ORDER BY at DESC, id DESC LIMIT 5",
    "SELECT max(at) FROM p",
    "SELECT min(at) FROM p WHERE g = 2",
    "SELECT max(at) FROM c WHERE p = 77",
    // 当たる行がないときは NULL。
    "SELECT max(at) FROM c WHERE p = 100000",
  ])
    it(sql, async () => {
      const { rows, plan } = await f.cost(sql);
      expect(rows, plan).toBeLessThanOrEqual(64);
    });

  it("取引の中で、同じ索引に未確定の書込があっても、読むのは LIMIT に比例する", async () => {
    await f.exec("BEGIN");
    await f.exec("INSERT INTO p VALUES (100000, 'new@x', 'new', 1, 5)");
    const { rows } = await f.cost("SELECT id, name FROM p ORDER BY at, id LIMIT 3");
    expect(rows).toBeLessThanOrEqual(64);
    await f.exec("ROLLBACK");
  });

  // 読取集合には、走査に渡した索引の区間が丸ごと入る (途中で止めても狭めない)。読まなかった所への書込とも競合するが、
  // 表を読み切っていた前と同じで、見落としはない。
  it("先頭の行より前に入る行、最大より大きい行の書込とは競合する", async () => {
    expect(await f.conflicts("SELECT id FROM p ORDER BY at, id LIMIT 3", "INSERT INTO p VALUES (200001, 'a@x', 'a', 0, 1)")).toBe(true);
    // 並びの等しい行の中で、返した行より前に入る行 (at = 49 の行は 12 あり、主キーの大きい順に 3 つ返した)。
    expect(await f.conflicts("SELECT k FROM h ORDER BY at DESC LIMIT 3", "INSERT INTO h VALUES ('zz', 49)")).toBe(true);
    expect(await f.conflicts("SELECT max(at) FROM p", "INSERT INTO p VALUES (200003, 'c@x', 'c', 0, 99999999)")).toBe(true);
  });
});
