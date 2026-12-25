// 不変条件 I5 (DML `RETURNING` 句の名前解決の SQLite 一致)。持ち主: Binder の DML (`src/sql/binder-dml.ts` の `bindReturningClause`)。
// SQLite は `UPDATE t AS r ... RETURNING r.id` のように対象の表の別名で修飾した列を許さず、実際の表名 (`t.id`) か
// 修飾なし (`id`) だけを受け付ける。`t.*` も許さない (`*` だけ)。INSERT と DELETE でも同じ。

import { expect, it } from "vitest";
import { onAll } from "./open/helpers";

it("UPDATE ... AS r の RETURNING 句でテーブル別名修飾を拒否する", async () => {
  const r = await onAll(
    ["CREATE TABLE t (id TEXT PRIMARY KEY, s TEXT)", "INSERT INTO t VALUES ('a', 'held')"],
    "UPDATE t AS r SET s = 'released' WHERE r.id = 'a' RETURNING r.id",
  );
  expect(typeof r.sqlite).toBe("string");
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});

it.each([
  "UPDATE t AS r SET s = 'x' RETURNING t.id, s",
  "UPDATE t AS r SET s = 'x' RETURNING r.*",
  "UPDATE t SET s = 'x' RETURNING t.*",
  "DELETE FROM t AS r WHERE r.id = 'a' RETURNING r.id",
  "DELETE FROM t AS r WHERE r.id = 'a' RETURNING t.id, *",
  "INSERT INTO t AS r VALUES ('b', 'x') RETURNING r.id",
  "INSERT INTO t AS r VALUES ('a', 'x') ON CONFLICT (id) DO UPDATE SET s = r.s || excluded.s RETURNING t.id, t.s",
])("RETURNING の修飾: %s", async (query) => {
  const r = await onAll(["CREATE TABLE t (id TEXT PRIMARY KEY, s TEXT)", "INSERT INTO t VALUES ('a', 'held')"], query);
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});
