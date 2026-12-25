// 修正済み欠陥の回帰試験 (test/open/ から卒業。Phase 1 ゲート硬化 Track B で修正)。
//
// 不変条件 I5 (`ON CONFLICT` の SQLite 一致)。持ち主: Executor の DML (`src/exec/dml.ts` の `executeInsert`)。
// 新しい行が複数の一意制約で同じ既存行と衝突するとき、SQLite は UPSERT の対象制約を先に検査して DO UPDATE する。
// 修正前の D∞ は表の索引順で最初の衝突 (k 単独の UNIQUE) を採り、対象と合わないため ABORT していた。
// 直し方: 制約ごとの衝突を SQLite と同じ検査順 (`constraintCheckOrder`) で集め、最初の衝突で句を選ぶ。

import { expect, it } from "vitest";
import { onAll } from "./open/helpers";
import { DiffWorld } from "./sim/diff-world";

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

// 句をどの順に並べ、どの制約に衝突しても、SQLite と同じ句が選ばれる。rowid (INTEGER PRIMARY KEY) を対象にする句は、
// 先頭でなければ、その句の順番で検査する。
for (const [name, create] of [
  ["INTEGER PRIMARY KEY", "CREATE TABLE t (a INTEGER PRIMARY KEY, b, c UNIQUE, d UNIQUE)"],
  ["WITHOUT ROWID", "CREATE TABLE t (c UNIQUE, a INTEGER PRIMARY KEY, b, d UNIQUE) WITHOUT ROWID"],
  ["隠れた rowid", "CREATE TABLE t (a UNIQUE, b, c UNIQUE, d UNIQUE)"],
] as const)
  it(`ON CONFLICT 句の全ての並びと衝突の組合せで、同じ句が選ばれる (${name})`, async () => {
    const w = new DiffWorld(1);
    try {
      await w.check(create);
      const orders = (xs: string[]): string[][] => [[], ...xs.flatMap((x) => orders(xs.filter((y) => y !== x)).map((r) => [x, ...r]))];
      for (const order of orders(["a", "c", "d"]).filter((o) => o.length > 0))
        for (const tail of ["", " ON CONFLICT DO NOTHING"])
          for (let hit = 1; hit < 8; hit++) {
            const at = (bit: number, value: number) => (hit & bit ? value : value + 90);
            const clauses = order.map((c) => `ON CONFLICT(${c}) DO UPDATE SET b = '${c}'`).join(" ");
            await w.checkAll([
              "DELETE FROM t",
              "INSERT INTO t (a, b, c, d) VALUES (1, 'x', 3, 4), (2, 'y', 5, 6)",
              // 別々の行と衝突させ、どの行を書き換えたかも比べる。
              `INSERT INTO t (a, b, c, d) VALUES (${at(1, 1)}, 'n', ${at(2, 5)}, ${at(4, 4)}) ${clauses}${tail}`,
              "SELECT a, b, c, d FROM t ORDER BY a",
            ]);
          }
    } finally {
      w.close();
    }
  });
