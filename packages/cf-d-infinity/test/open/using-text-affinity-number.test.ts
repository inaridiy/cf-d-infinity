// 未修正の差異の再現 (SQLite の振る舞いを表明する)。持ち主の判断待ち。
//
// 不変条件 I5 (式の親和性)。持ち主: 等値結合のキー (`src/sql/optimizer-logical.ts` と結合の実行)。
// USING の左の coalesce(a.k, b.k) は a.k の TEXT の親和性を持つが、値は型のない b.k の数値のことがある。相手が親和性のない式
// (括弧の中の FULL JOIN で 1 つになった列) だと、SQLite はどちらかが文字列のときだけ両方を文字列にするので、5 と 5.0 が等しい。
// D∞ はキーを片側ずつ直すので '5.0' と 5 を比べ、結ばれない。配置には依らない。
// 結合の乱数試験 (test/outer-joins.test.ts。そこではこの形を避けている) の seed 19 で発見した。

import { expect, it } from "vitest";
import { onAll } from "./helpers";

it("TEXT の親和性を持つ USING の coalesce が数値を持つとき、数値どうしとして比べる", async () => {
  const r = await onAll(
    [
      "CREATE TABLE a (k TEXT)",
      "CREATE TABLE b (k)",
      "CREATE TABLE c (k)",
      "CREATE TABLE d (k)",
      "INSERT INTO b VALUES (5)",
      "INSERT INTO c VALUES (5.0)",
    ],
    "SELECT b.k, c.k FROM a RIGHT JOIN b USING (k) FULL JOIN (c FULL JOIN d USING (k)) USING (k) ORDER BY 1, 2",
  );
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});
