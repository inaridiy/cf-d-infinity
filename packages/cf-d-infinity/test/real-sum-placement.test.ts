// 修正済み欠陥の回帰試験 (test/open/ から卒業。Phase 1 ゲート硬化 Track B で修正)。
//
// 不変条件 I6 (規則 4: 配置非依存) / I5 (SQLite 一致)。持ち主: Executor の集約 (`src/sql/aggregates.ts` の
// REAL 和と部分集約 → 最終集約の合流)。
// - 2 進で正確でない REAL の sum() が Region 数 (部分和の切れ目) によって最下位ビットまで変わる。
// - SQLite 3.43 以降の sum()/total()/avg() は Kahan-Babuska-Neumaier 補償和で、素朴な浮動小数加算と異なる。
// 直し方: 和を 2^-1074 単位の BigInt 固定小数点で正確に持ち、部分集約で無損失に運び、確定時に 1 回だけ丸める
// (`src/sql/exact-sum.ts`)。

import { expect, it } from "vitest";
import { onAll, values } from "./open/helpers";

it("REAL の sum() が 1 Region と 4 Region で同じ値になり、SQLite と一致する", async () => {
  const r = await onAll(
    ["CREATE TABLE ev (v INTEGER, r REAL)", `INSERT INTO ev VALUES ${values(40, (i) => `${(i * 13) % 17}, ${i}.0 / 3`)}`],
    "SELECT v, sum(r) FROM ev GROUP BY v ORDER BY v",
  );
  expect(r.fourRegions).toEqual(r.oneRegion);
  expect(r.oneRegion).toEqual(r.sqlite);
});

it("sum() / total() / avg() が SQLite と同じ補償和を返す", async () => {
  const r = await onAll(
    [
      "CREATE TABLE t (x REAL, b INTEGER)",
      "INSERT INTO t VALUES (0.1, 9223372036854775807), (0.2, -9223372036854775808), (0.3, NULL)",
    ],
    "SELECT sum(x), total(b), avg(b) FROM t",
  );
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});
