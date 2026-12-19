// 未修正の差異の再現 (SQLite の振る舞いを表明する)。持ち主の判断待ち。
//
// 不変条件 I5 (DML `INSERT OR IGNORE/REPLACE ... ON CONFLICT DO UPDATE` の SQLite 一致)。
// 持ち主: DML 実行層 (`src/exec/dml.ts` の競合解決順序)。
// SQLite は `INSERT OR IGNORE/REPLACE ... ON CONFLICT (a) DO UPDATE SET b = ...` で、
// `ON CONFLICT (a)` の DO UPDATE 実行中に別の一意制約 (b) へ衝突したとき、文頭の `OR IGNORE` / `OR REPLACE`
// 句を適用せず `UNIQUE constraint failed: t.b` (ABORT) を返す。
// D∞ は DO UPDATE 中の副次制約衝突にも `OR IGNORE` / `OR REPLACE` を適用して成功してしまう。
// 文の形だけで決まり、配置には依らない。Audit 1/3 (P3-3) で検出した既存差異。

import { expect, it } from "vitest";
import { onAll } from "./helpers";

const SETUP = [
  "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT UNIQUE, b TEXT UNIQUE, c INTEGER)",
  "INSERT INTO t VALUES (1, 'a1', 'b1', 1), (2, 'a2', 'b2', 2)",
];

it("INSERT OR IGNORE ... ON CONFLICT (a) DO UPDATE の別一意制約衝突を SQLite と一致させる", async () => {
  const r = await onAll(
    SETUP,
    "INSERT OR IGNORE INTO t (a, b, c) VALUES ('a1', 'zz', 9) ON CONFLICT (a) DO UPDATE SET b = 'b2'",
  );
  expect(typeof r.sqlite).toBe("string");
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});

it("INSERT OR REPLACE ... ON CONFLICT (a) DO UPDATE の別一意制約衝突を SQLite と一致させる", async () => {
  const r = await onAll(
    SETUP,
    "INSERT OR REPLACE INTO t (a, b, c) VALUES ('a1', 'zz', 9) ON CONFLICT (a) DO UPDATE SET b = 'b2'",
  );
  expect(typeof r.sqlite).toBe("string");
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});
