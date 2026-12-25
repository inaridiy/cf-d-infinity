// 未修正の差異の再現 (SQLite の振る舞いを表明する)。持ち主の判断待ち。
//
// 不変条件 I5 (式の親和性)。持ち主: 導出表の列の束縛 (`src/sql/plan.ts` の `derivedTableColumns`)。
// SQLite は、導出表・CTE・VIEW の列の親和性が REAL だと、複合問い合わせのほかの腕が出した整数も、読むときに実数へ直す。
// D∞ は腕の値をそのまま渡すので、値は等しいが型が integer のままになる。配置には依らない。
// VIEW の乱数試験 (test/view-flatten-fuzz.test.ts。そこでは REAL の列を避けている) で発見した。

import { expect, it } from "vitest";
import { onAll } from "./helpers";

it("複合問い合わせの REAL の列は、整数を出す腕の値も実数として読む", async () => {
  const r = await onAll(
    ["CREATE TABLE u (d REAL)", "INSERT INTO u VALUES (2.5)"],
    "SELECT typeof(x) FROM (SELECT d AS x FROM u UNION ALL SELECT -1) ORDER BY x",
  );
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});
