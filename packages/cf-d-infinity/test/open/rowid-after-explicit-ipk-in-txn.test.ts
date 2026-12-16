// 未修正の差異の再現 (SQLite の振る舞いを表明する)。持ち主の判断待ち。
//
// 不変条件 I5 (SQLite 一致)。持ち主: `DistributedTxnHandle.allocateRowid` / `reserveRowids` (Lane 1-A) と
// INSERT の採番 (`src/exec/dml.ts`)。
// SQLite は同じ取引の中でも、明示 IPK (100) の直後の自動採番を max(rowid)+1 = 101 にする。D∞ は採番カウンタを
// COMMIT 時にしか明示値まで進めないため、同じ取引の中では 1, 2 を採る (衝突はせず、配置にも依らない)。
// 別の autocommit 文に分ければ SQLite と一致する (distributed-sql-e2e.test.ts)。

import { expect, it } from "vitest";
import { onAll } from "./helpers";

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
