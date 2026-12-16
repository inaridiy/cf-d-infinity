// 未対応の SQLite の振る舞いの再現 (SQLite の振る舞いを表明する)。持ち主の判断待ち。
//
// 不変条件: 集約の所属 (どの段の問い合わせの集約か)。持ち主: Binder (`src/sql/binder-scope.ts` の集約の束縛と
// `src/sql/binder-query.ts` の集約クエリ判定)。
// SQLite は引数 (と FILTER) が外側の問い合わせの列だけを参照する集約を、その外側の問い合わせの集約として扱う
// (sqlite3ReferencesSrcList で所属を外へ移し、外側を集約クエリにする)。D∞ は集約を書かれた段の問い合わせに
// 属させるので、所属替えが要る形は文の形とスキーマだけで決まる UnsupportedError にしている (規則 4、
// test/sql-compat-audit.test.ts)。配置には依らない。
// 直すには、束縛時に集約の所属段を決め、外側の集約収集器へ登録して外側参照 (outerDepth) の集約スロットとして返し、
// 外側の集約クエリ判定 (`isAggQuery`) を AST ではなく束縛の結果で決める必要がある。

import { expect, it } from "vitest";
import { onAll } from "./helpers";

const SETUP = [
  "CREATE TABLE o(id INTEGER PRIMARY KEY, k INTEGER, v INTEGER)",
  "CREATE TABLE i(id INTEGER PRIMARY KEY, k INTEGER, w INTEGER)",
  "INSERT INTO o VALUES (1, 1, 10), (2, 1, 20), (3, 2, 30), (4, 3, 40)",
  "INSERT INTO i VALUES (1, 1, 5), (2, 2, 6), (3, 2, 7), (4, 4, 8)",
];

it("集約クエリの出力式の副問い合わせの中の sum(o.v) は外側の群ごとの集約になる", async () => {
  const r = await onAll(SETUP, "SELECT k, (SELECT count(*) FROM i WHERE i.w * 5 < sum(o.v)) FROM o GROUP BY k ORDER BY k");
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});

it("外側の列だけの集約は外側の問い合わせを集約クエリにする (結果は 1 行)", async () => {
  const r = await onAll(SETUP, "SELECT (SELECT sum(o.v) FROM i) FROM o");
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});
