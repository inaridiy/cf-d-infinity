// 未修正の差異の再現 (SQLite の振る舞いを表明する)。持ち主の判断待ち。
//
// 不変条件 I5 (DML `RETURNING` 句の名前解決の SQLite 一致)。持ち主: Binder の DML (`src/sql/binder-dml.ts` の
// `RETURNING` 句束縛)。
// SQLite は `UPDATE t AS r ... RETURNING r.id` のように `RETURNING` 句で対象テーブルの別名修飾を許さず、
// 実テーブル名 (`t.id`) または無修飾 (`id`) のみを受理して `no such column: r.id` を返す。
// D∞ は `r.id` を受理してしまう（SQLite より緩い）。文の形だけで決まり、配置には依らない。
// `remake-rebabel` Step 2b (`BillingRepo.releaseFailedSourcingHolds`) の 3 者テストで発見した。

import { expect, it } from "vitest";
import { onAll } from "./helpers";

it("UPDATE ... AS r の RETURNING 句でテーブル別名修飾を拒否する", async () => {
  const r = await onAll(
    ["CREATE TABLE t (id TEXT PRIMARY KEY, s TEXT)", "INSERT INTO t VALUES ('a', 'held')"],
    "UPDATE t AS r SET s = 'released' WHERE r.id = 'a' RETURNING r.id",
  );
  expect(typeof r.sqlite).toBe("string");
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});
