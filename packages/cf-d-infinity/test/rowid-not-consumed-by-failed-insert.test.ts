// 不変条件 I5 (SQLite 一致): 衝突を無視・更新へ回した行は自動採番の rowid を消費しない。
//
// 持ち主: rowid 採番 (`src/exec/dml.ts` の先読み)。OR IGNORE / ON CONFLICT では、衝突を調べた後に
// 実際に挿入する行の分だけ払い出す。文ごと失敗する素の INSERT は今も 1 つ飛ばす (README の「Rowids are unique」)。
// もとは test/open/ の再現で、複数行 DML の先読みをまとめた変更 (#44) で直った。

import { expect, it } from "vitest";
import { onAll } from "./open/helpers";

it.each([
  "INSERT OR IGNORE INTO t (u) VALUES ('a')",
  "INSERT OR IGNORE INTO t (u) VALUES ('a'), ('x'), ('b'), ('y')",
  "INSERT INTO t (u) VALUES ('a') ON CONFLICT (u) DO NOTHING",
  "INSERT INTO t (u) VALUES ('a') ON CONFLICT (u) DO UPDATE SET u = 'aa'",
])("挿入されなかった行は rowid を消費しない: %s", async (insert) => {
  const r = await onAll(
    [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, u TEXT UNIQUE)",
      "INSERT INTO t VALUES (1, 'a'), (2, 'b')",
      insert,
      "INSERT INTO t (u) VALUES ('c')",
    ],
    "SELECT id, u FROM t ORDER BY id",
  );
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});
