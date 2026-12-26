// 既知の差異の再現 (SQLite の振る舞いを表明する)。D∞ のほうが正確な値なので、SQLite に合わせない (docs/overview.md の Known differences)。
//
// 不変条件 I5 (値の変換)。持ち主: REAL を文字列にする関数 (`src/value.ts` の `formatSqliteReal`)。
// SQLite 3.51 は、REAL を 15 桁の文字列にするとき、10 の冪を 2 倍精度 2 つの積で掛けて桁を取り出す (util.c の sqlite3FpDecode)。
// 指数の大きい数 (10^±100 を掛ける段に入る数) では、その 15 桁目が、正確な値を丸めた桁と違うことがある。D∞ は正確な値を
// 丸めるので、`CAST(x AS TEXT)`・`x || ''`・`length(x)`・TEXT の列への代入が、そういう数で SQLite と 1 桁違う。配置には依らない。
// 論理ダンプの往復の試験 (test/logical-dump.test.ts の種 332。生成列が REAL の文字列の長さを取っていた) で発見した。
// 数は、どちらも正確に読む式で書く (小数の literal は、SQLite がこの指数では読み違える)。

import { expect, it } from "vitest";
import { realLiteral } from "../../src/dump/sql-text";
import { onAll } from "./helpers";

it("指数の大きい REAL を文字列にすると、SQLite と同じ 15 桁になる", async () => {
  const x = realLiteral(9.669185366303295e232, true);
  const r = await onAll([], `SELECT CAST(${x} AS TEXT), length(${x}), typeof(${x})`);
  // SQLite 3.51.3 は '9.66918536630329e+232' (21 文字)。正確な値を丸めると '9.6691853663033e+232' (20 文字)。
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});
