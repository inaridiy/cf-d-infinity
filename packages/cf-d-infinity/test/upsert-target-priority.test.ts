// 修正済み欠陥の回帰試験 (test/open/ から卒業。Phase 1 ゲート硬化 Track B で修正)。
//
// 不変条件 I5 (`ON CONFLICT` の SQLite 一致)。持ち主: Executor の DML (`src/exec/dml.ts` の `executeInsert`)。
// 新しい行が複数の一意制約で同じ既存行と衝突するとき、SQLite は UPSERT の対象制約を先に検査して DO UPDATE する。
// 修正前の D∞ は表の索引順で最初の衝突 (k 単独の UNIQUE) を採り、対象と合わないため ABORT していた。
// 直し方: 制約ごとの衝突を SQLite と同じ検査順 (`constraintCheckOrder`) で集め、最初の衝突で句を選ぶ。

import { expect, it } from "vitest";
import { onAll } from "./open/helpers";

it("ON CONFLICT(k, r) は k 単独の UNIQUE も同じ行と衝突するときに DO UPDATE を選ぶ", async () => {
  const r = await onAll(
    [
      "CREATE TABLE ev (k TEXT UNIQUE, v INTEGER, r REAL)",
      "CREATE UNIQUE INDEX ev_kr ON ev (k, r)",
      "INSERT INTO ev VALUES ('k1', 1, 0.25)",
    ],
    "INSERT INTO ev (k, v, r) VALUES ('k1', 5, 0.25) ON CONFLICT(k, r) DO UPDATE SET v = v + excluded.v RETURNING k, v, r",
  );
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});
