// 修正済み欠陥の回帰試験 (test/open/ から卒業。Phase 1 ゲート硬化 Track B で修正)。
//
// 不変条件 I5 (`ON CONFLICT` の SQLite 一致)。持ち主: Executor の DML (`src/exec/dml.ts` の `executeInsert`)。
// 新しい行が複数の一意制約で同じ既存行と衝突するとき、SQLite は UPSERT の対象制約を先に検査して DO UPDATE する。
// 修正前の D∞ は表の索引順で最初の衝突 (k 単独の UNIQUE) を採り、対象と合わないため ABORT していた。
// 直し方: 制約ごとの衝突を SQLite と同じ検査順 (`constraintCheckOrder`) で集め、最初の衝突で句を選ぶ。

import { expect, it } from "vitest";
import { onAll } from "./open/helpers";

it("ON CONFLICT(k, r) は k 単独の UNIQUE も同じ行と衝突するときに DO UPDATE を選ぶ", async () => {
  const r = await onAll(
    [
      "CREATE TABLE ev (k TEXT UNIQUE, v INTEGER, r REAL)",
      "CREATE UNIQUE INDEX ev_kr ON ev (k, r)",
      "INSERT INTO ev VALUES ('k1', 1, 0.25)",
    ],
    "INSERT INTO ev (k, v, r) VALUES ('k1', 5, 0.25) ON CONFLICT(k, r) DO UPDATE SET v = v + excluded.v RETURNING k, v, r",
  );
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});

it("ON CONFLICT(uniq) は別行の PK 衝突より対象 UNIQUE を優先して行 1 を更新する (Q5 発見ケース)", async () => {
  const r = await onAll(
    [
      "CREATE TABLE t(pk INTEGER PRIMARY KEY, v INTEGER, uniq INTEGER UNIQUE)",
      "INSERT INTO t VALUES (1, 1, 1), (2, 1, NULL)",
      "INSERT INTO t VALUES (2, 1, 1) ON CONFLICT(uniq) DO UPDATE SET v = 2",
    ],
    "SELECT pk, v, uniq FROM t ORDER BY pk",
  );
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);
});

it("SimCluster でも RENAME TABLE 後の旧名再作成と改名後 autoindex の DROP 拒否が SQLite と一致する", async () => {
  const r = await onAll(
    [
      "CREATE TABLE t1 (id INTEGER PRIMARY KEY, u TEXT UNIQUE)",
      "INSERT INTO t1 VALUES (1, 'a')",
      "ALTER TABLE t1 RENAME TO t2",
      "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v TEXT UNIQUE)",
      "INSERT INTO t1 VALUES (1, 'b')",
    ],
    "SELECT t2.u, t1.v FROM t2 JOIN t1 ON t2.id = t1.id",
  );
  expect(r.oneRegion).toEqual(r.sqlite);
  expect(r.fourRegions).toEqual(r.sqlite);

  const drop = await onAll(
    [
      "CREATE TABLE t1 (id INTEGER PRIMARY KEY, u TEXT UNIQUE)",
      "ALTER TABLE t1 RENAME TO t2",
    ],
    "DROP INDEX sqlite_autoindex_t2_1",
  );
  expect(typeof drop.sqlite).toBe("string");
  expect(drop.oneRegion).toEqual(drop.sqlite);
  expect(drop.fourRegions).toEqual(drop.sqlite);
});
