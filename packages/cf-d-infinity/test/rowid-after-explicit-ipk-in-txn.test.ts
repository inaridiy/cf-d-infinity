// 修正済み差異の回帰試験 (test/open/ から卒業。Phase 1 ゲート硬化 Track A/B で修正)。
//
// 不変条件 I5 (SQLite 一致)。持ち主: `DistributedTxnHandle` / `InMemTxnHandle` の同一取引内 rowid 追跡。
// SQLite は同じ取引の中でも、明示 IPK (100) の直後の自動採番を max(rowid)+1 = 101 にする。

import { expect, it } from "vitest";
import { onAll } from "./open/helpers";

it("同じ取引で明示 IPK の後に自動採番すると max(rowid)+1 を採る", async () => {
  const r = await onAll(
    [
      "CREATE TABLE p (id INTEGER PRIMARY KEY, v TEXT)",
      "BEGIN",
      "INSERT INTO p VALUES (100, 'x')",
      "INSERT INTO p (v) VALUES ('auto'), ('auto2')",
      "COMMIT",
    ],
    "SELECT id, v FROM p ORDER BY id",
  );
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});
