// 不変条件 I5 (`INSERT OR IGNORE/REPLACE ... ON CONFLICT DO UPDATE` の SQLite 一致)。持ち主: DML 実行層 (`src/exec/dml.ts`)。
// 文頭の `OR IGNORE` / `OR REPLACE` は挿入だけに効く。`ON CONFLICT (a)` の DO UPDATE の最中に別の制約 (一意・NOT NULL) に
// 当たったら、SQLite は常に ABORT にする。

import { expect, it } from "vitest";
import { onAll } from "./open/helpers";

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

it.each([
  "INSERT OR IGNORE INTO t VALUES (9, 'a1', 'zz', 9) ON CONFLICT (a) DO UPDATE SET c = NULL",
  "INSERT OR REPLACE INTO t VALUES (9, 'a1', 'zz', 9) ON CONFLICT (a) DO UPDATE SET c = NULL",
  "INSERT OR IGNORE INTO t VALUES (8, 'a8', 'b8', NULL), (9, 'a1', 'zz', 9) ON CONFLICT (a) DO UPDATE SET b = 'bb' RETURNING *",
  "INSERT OR REPLACE INTO t VALUES (1, 'a2', 'q', 9) ON CONFLICT (b) DO UPDATE SET c = 5 RETURNING *",
])("DO UPDATE の外では OR の動作が、中では ABORT が効く: %s", async (query) => {
  const setup = [SETUP[0]!.replace("c INTEGER", "c INTEGER NOT NULL"), SETUP[1]!];
  const r = await onAll(setup, query);
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});
