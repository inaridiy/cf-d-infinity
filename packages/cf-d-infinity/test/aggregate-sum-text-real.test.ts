// 修正済み欠陥の回帰試験 (test/open/ から卒業。Phase 1 ゲート硬化 Track B で修正)。
//
// 不変条件 I5 (SQLite 一致)。持ち主: Executor の集約 (`src/sql/aggregates.ts`)。
// SQLite の sum() は整数 (INTEGER と、全体が int64 の整数表記の TEXT) でも NULL でもない入力が一つでもあれば
// REAL を返す。非数値 TEXT だけの列でも 0.0 になる (`classifySumInput`)。
// 発見元: evidence/slt_lang_aggfunc.test の厳密差分 (InMem・1 Region・4 Region で同一)。

import { expect, it } from "vitest";
import { onAll } from "./open/helpers";

it("非数値 TEXT への sum() は REAL 0.0 を返す", async () => {
  const r = await onAll(
    ["CREATE TABLE t1 (x INTEGER, y VARCHAR(8))", "INSERT INTO t1 VALUES (1, 'true'), (0, 'false'), (NULL, 'NULL')"],
    "SELECT sum(y), sum(DISTINCT y), typeof(sum(y)) FROM t1",
  );
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});
