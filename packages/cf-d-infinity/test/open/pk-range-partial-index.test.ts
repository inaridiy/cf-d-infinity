// 主キーの範囲で数行に絞れる文が、条件に合う部分索引の範囲を選び、表とともに読む行が増える (直していない)。
//
//   SELECT c FROM t WHERE id BETWEEN 7 AND 7 AND c > 1 AND v IS NOT NULL ORDER BY c
//
// SQLite は主キーの範囲 (rowid>? AND rowid<?) で 1 行を読む。D∞ は、`WHERE v IS NOT NULL` の部分索引 (c DESC) を `c > 1` の範囲で
// 読み、当たった項目の行を全部引く。費用オラクルの seed 4037 (22 番目の文) が見つけた。結合の順とは関係がない (表は 1 つ)。
// 直すなら: 読み方の候補の点数で、主キーの両側が閉じた範囲を、部分索引の片側だけの範囲より上にする (optimizer-spans.ts)。
//
//   OPEN=1 npx vitest run test/open/pk-range-partial-index.test.ts
//   COST_SEEDS=4037 npx vitest run test/cost-oracle.test.ts -t "seed 4037"

import { describe, expect, it } from "vitest";
import { CostBed } from "../cost/harness";
import { spansFromCuts } from "../sim/region-cuts";

describe("主キーの範囲と、条件に合う部分索引の範囲", () => {
  it("主キーの範囲で読む (読む行は表の大きさに依らない)", async () => {
    const rows = Array.from({ length: 600 }, (_, i) => `(${i + 1}, ${i % 90 + 2}, ${i % 7 ? i : "NULL"})`).join(", ");
    const bed = await CostBed.of(
      ["CREATE TABLE t (id INTEGER PRIMARY KEY, c INTEGER NOT NULL, v)", "CREATE INDEX t_c ON t (c)", "CREATE INDEX t_cd_part ON t (c DESC) WHERE v IS NOT NULL", `INSERT INTO t VALUES ${rows}`],
      spansFromCuts([]),
    );
    try {
      const sql = "SELECT c FROM t WHERE id BETWEEN 7 AND 7 AND c > 1 AND v IS NOT NULL ORDER BY c";
      const got = await bed.measure(sql, "auto");
      expect("rows" in got.outcome && got.outcome.rows.length).toBe(1);
      expect(got.rows, await bed.explain(sql)).toBeLessThanOrEqual(64);
    } finally {
      bed.close();
    }
  }, 120_000);
});
