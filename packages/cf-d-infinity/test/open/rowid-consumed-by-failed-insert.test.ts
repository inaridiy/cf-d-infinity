// 未修正の差異の再現 (SQLite の振る舞いを表明する)。持ち主の判断待ち。
//
// 不変条件 I5 (SQLite 一致)。持ち主: rowid 採番 (`TxnHandle.allocateRowid`。分散側は `DistributedTxnHandle` /
// `MetaKernel` の採番カウンタ (Lane 1-A)、InMem は `test/sim/inmem-txn.ts`)。
// SQLite は自動採番を max(rowid)+1 で決めるため、一意制約で挿入されなかった行は rowid を消費しない。D∞ は採番
// カウンタから払い出した値を返さないため、次の自動採番が 1 つ飛ぶ (SQLite 3、D∞ 4)。配置には依らない。
// 発見元: test/placement-equivalence.test.ts の Track B オラクル (制約索引の RENAME 試験) を作る過程。

import { expect, it } from "vitest";
import { onAll } from "./helpers";

it("一意制約で挿入されなかった行は rowid を消費しない", async () => {
  const r = await onAll(
    [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, u TEXT UNIQUE)",
      "INSERT INTO t VALUES (1, 'a'), (2, 'b')",
      "INSERT OR IGNORE INTO t (u) VALUES ('a')",
      "INSERT INTO t (u) VALUES ('c')",
    ],
    "SELECT id, u FROM t ORDER BY id",
  );
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});
