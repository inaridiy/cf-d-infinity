// 修正済み欠陥の回帰試験 (test/open/ から卒業。Phase 1 ゲート硬化 Track B で修正)。
//
// 不変条件 I6 (Binder: 受理するか、静的に `unsupported:` で拒否するか)。持ち主: Binder (`src/sql/binder-dml.ts`)。
// SQLite は rowid 表へ `INSERT INTO h (rowid, v)` で明示 rowid を与えられる。修正前の D∞ は
// "table h has no column named rowid" で拒否する。拒否するなら `unsupported:` であるべきで、受理するなら
// 明示値の後の自動採番が SQLite と同じ max(rowid)+1 になること。

import { expect, it } from "vitest";
import { onAll } from "./open/helpers";

it("hidden rowid 表へ明示 rowid を挿入し、その後の自動採番が SQLite と一致する", async () => {
  const r = await onAll(
    [
      "CREATE TABLE h (v TEXT)",
      "INSERT INTO h (rowid, v) VALUES (500, 'explicit')",
      "INSERT INTO h (v) VALUES ('auto')",
      "INSERT INTO h (oid, v) VALUES (7, 'explicit2')",
    ],
    "SELECT rowid, v FROM h ORDER BY rowid",
  ).catch((e: Error) => ({ sqlite: "ok", oneRegion: e.message, fourRegions: e.message }));
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});
