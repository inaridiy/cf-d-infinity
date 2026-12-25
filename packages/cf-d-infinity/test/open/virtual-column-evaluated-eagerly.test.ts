// 未修正の差異の再現 (SQLite の振る舞いを表明する)。持ち主の判断待ち。
//
// 不変条件 I6 (式の評価は 1 つで、SQLite と同じ)。持ち主: 行の復号と式の評価の境目 (`src/codec/generated.ts` と `src/sql/expr.ts`)。
// VIRTUAL の生成列は、式がその列を読んだ所で計算するもの (SQLite)。D∞ は、行を復号するときに、問い合わせの使う VIRTUAL 列を全て
// 先に計算する (codec/generated.ts の fillVirtualColumns)。そのため、短絡や CASE で読まれないはずの行の誤りが問い合わせ全体を
// 失敗させる。ADD COLUMN で足した列は、前からある行で計算できないことがあるので、`json_valid(a) AND x = 3` のような守りが効かない。
//
// 表の置き方と Tier 1・Tier 2 には依らず、どこでも同じ誤りになる。同じ式を列にせずに書けば、SQLite と一致する。
// 見つけた試験: q6-q8-mpp-replays › 前からある行で計算できない VIRTUAL 列は…

import { afterAll, describe, expect, it } from "vitest";
import { SqlEngine } from "../../src/exec/engine";
import { compareStrictResults, SqliteOracle } from "../oracle/sqlite-oracle";
import { InMemTxnClient } from "../sim/inmem-txn";

describe("VIRTUAL 列は、式が読んだときにだけ計算する", () => {
  const oracle = new SqliteOracle();
  afterAll(() => oracle.close());

  it.each([
    "SELECT id FROM t WHERE n > 1 AND x = 3",
    "SELECT count(*) FROM t WHERE json_valid(a) AND x = 3",
    "SELECT id FROM t WHERE n = 1 OR x = 3",
    "SELECT id, iif(json_valid(a), x, 'bad') FROM t",
    "UPDATE t SET n = n WHERE json_valid(a) AND x = 3",
  ])("%s", async (sql) => {
    const e = new SqlEngine(new InMemTxnClient());
    for (const s of ["DROP TABLE IF EXISTS t", "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, n INT)", `INSERT INTO t VALUES (1, '{', 1), (2, '{"x":3}', 2)`, "ALTER TABLE t ADD COLUMN x AS (json_extract(a, '$.x'))"]) {
      oracle.run(s);
      await e.run(s);
    }
    const { ok, diff } = compareStrictResults(oracle.run(sql), await e.run(sql));
    expect(ok, diff).toBe(true);
  });
});
