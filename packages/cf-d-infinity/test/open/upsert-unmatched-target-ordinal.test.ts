// 未修正の差異の再現 (SQLite の振る舞いを表明する)。持ち主の判断待ち。
//
// 不変条件 I5 (`ON CONFLICT` のエラー表示の SQLite 一致)。持ち主: Binder の DML (`src/sql/binder-dml.ts` の
// ON CONFLICT 対象の解決)。
// ON CONFLICT 句が 2 つ以上あるとき、SQLite は一意制約に合わない対象を持つ句を「何番目の句か」付きで報告する
// ("1st ON CONFLICT clause does not match ...")。句が 1 つだけなら番号は付かない。D∞ は常に番号なしで報告する。
// 文の形だけで決まり、配置には依らない。Track G3 (`[SF-5]` の回帰試験を広げたとき) に見つかった。

import { expect, it } from "vitest";
import { onAll } from "./helpers";

it.each([
  "INSERT INTO t VALUES (1, 2, 3) ON CONFLICT (v) DO NOTHING ON CONFLICT DO NOTHING",
  "INSERT INTO t VALUES (1, 2, 3) ON CONFLICT (a) DO NOTHING ON CONFLICT (v) DO NOTHING ON CONFLICT DO NOTHING",
])("複数の ON CONFLICT 句で対象が合わない句の番号を報告する: %s", async (query) => {
  const r = await onAll(["CREATE TABLE t (a INTEGER UNIQUE, b INTEGER UNIQUE, v)"], query);
  expect(typeof r.sqlite).toBe("string");
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});
