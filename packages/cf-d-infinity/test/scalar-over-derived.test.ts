// 行ごとに導出表 (番号・集計・重複除去・LIMIT) を引く相関スカラー副問い合わせを、SQLite と厳密に比べる。
//
// D∞ は導出表を 1 度だけ作り、鍵ごとの最初の行を結合する (`src/sql/decorrelate.ts` の `scalarValue`)。確かめること:
// - 相手がない・NULL の鍵・型や照合の違う鍵・同じ鍵の行が 2 つ以上あるとき
// - 副問い合わせを CASE や WHERE の中に書いたとき
// - 読む行の数が、行数の積にならない (規則 6)

import { expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { DiffWorld, seedRange } from "./sim/diff-world";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";
import { SeededRng } from "./sim/virtual-runtime";

// [導出表, 鍵の列の候補, 外側の式の候補]。どれも、1 つの外側の行に当たる行は多くても 1 つ。SQLite の答えが計画に依らない。
const FROM_ID = ["t.id", "t.g", "t.g + 1", "t.a", "t.v", "t.n", "CAST(t.g AS TEXT)"];
const UNIQUE: readonly (readonly [string, readonly string[], readonly string[]])[] = [
  ["SELECT KEY AS k, row_number() OVER (ORDER BY v DIR, id) AS r, v FROM s", ["id", "-id", "id || ''"], FROM_ID],
  ["SELECT KEY AS k, rank() OVER (PARTITION BY g ORDER BY v DIR) AS r, v FROM s", ["id", "id + 1"], FROM_ID],
  ["SELECT KEY AS k, id AS r, v FROM s ORDER BY id DIR LIMIT 7", ["id", "id * 2"], FROM_ID],
  ["SELECT KEY AS k, id AS r, v FROM s WHERE g > 0 ORDER BY id DIR LIMIT 5 OFFSET 2", ["id"], FROM_ID],
  ["SELECT KEY AS k, count(*) AS r, max(id) AS v FROM s GROUP BY KEY", ["g", "g + 1", "lower(n)"], ["t.g", "t.id", "lower(t.n)", "t.g + 1"]],
  // 等しいが同じでない値 (1 と 1.0) の群は、どちらを代表にするかが読む順で決まる。値は数だけを比べる。
  ["SELECT KEY AS k, count(*) AS r, count(v) AS v FROM s GROUP BY KEY", ["a", "v"], ["t.a", "t.v", "+t.a"]],
];
// 1 つの外側の行に 2 つ以上当たる導出表。SQLite は自動の索引の順で最初の行を取るので、当たった行のどれかであることだけを比べる。
const MANY = [
  "SELECT KEY AS k, row_number() OVER (ORDER BY id DIR) AS r, v FROM s",
  "SELECT lower(n) AS k, g AS r, min(v) AS v FROM s GROUP BY lower(n), g",
  "SELECT KEY AS k, id AS r, v FROM s ORDER BY id DIR LIMIT 9",
];
const VALUES = ["r", "v", "coalesce(v, 'none')", "r || ':' || v", "typeof(v)", "1"];
const STATEMENTS = [
  "SELECT id, (SUB) FROM t ORDER BY id",
  "SELECT id, typeof((SUB)), (SUB) = g FROM t ORDER BY id",
  "SELECT id, CASE WHEN g > 1 THEN (SUB) ELSE 'x' END FROM t ORDER BY id",
  "SELECT id FROM t WHERE (SUB) > 2 ORDER BY id",
  "SELECT id FROM t WHERE (SUB) IS NULL ORDER BY id",
  "SELECT count(*), sum((SUB)) FROM t",
  "SELECT g, max(id), (SUB) FROM t GROUP BY g ORDER BY g",
  "SELECT t.id, (SUB) FROM t LEFT JOIN s AS y ON y.id = t.g ORDER BY t.id",
];

for (const seed of seedRange(12))
  it(`seed ${seed}`, async () => {
    const w = new DiffWorld(seed);
    try {
      const rng = new SeededRng(seed * 23 + 5);
      const pick = <T>(xs: readonly T[]): T => xs[rng.int(0, xs.length)]!;
      const any = () => pick(["NULL", "1", "2", "'1'", "'2'", "1.0", "2.5", "'a'", "'A'", "x'31'"]);
      const text = () => pick(["NULL", "'a'", "'A'", "'b'", "'B'", "'1'"]);
      const rows = (n: number) => Array.from({ length: n }, (_, i) => `(${i + 1}, ${pick(["NULL", "0", "1", "2", "3"])}, ${any()}, ${text()}, ${any()})`).join(", ");
      const cond = (outer: string) =>
        pick([`d.k = ${outer}`, `${outer} = d.k`, `d.k = ${outer} AND d.r > 1`, `d.k = ${outer} AND d.v IS NOT NULL`]);
      const cols = "(id INTEGER PRIMARY KEY, g INTEGER, a, n TEXT COLLATE NOCASE, v)";
      await w.checkAll([`CREATE TABLE t ${cols}`, `CREATE TABLE s ${cols}`, `INSERT INTO t VALUES ${rows(12)}`, `INSERT INTO s VALUES ${rows(14)}`]);
      for (let i = 0; i < 25; i++) {
        if (i === 12) await w.checkAll(["BEGIN", `INSERT INTO s VALUES (40, 1, 1, 'a', 9), (41, 2, 'a', 'B', 8)`, "DELETE FROM s WHERE id = 2"]);
        const [derived, keys, outers] = pick(UNIQUE);
        const sub = `SELECT ${pick(VALUES)} FROM (${derived.replaceAll("KEY", pick(keys)).replaceAll("DIR", pick(["ASC", "DESC"]))}) AS d WHERE ${cond(pick(outers))}`;
        await w.check(pick(STATEMENTS).replaceAll("SUB", sub));

        const many = pick(MANY).replaceAll("KEY", pick(["g", "a", "n", "lower(n)"])).replaceAll("DIR", pick(["ASC", "DESC"]));
        const from = `FROM (${many}) AS d WHERE ${cond(pick(["t.g", "t.a", "t.n", "t.v", "t.n COLLATE BINARY"]))}`;
        await w.check(`SELECT id, (SELECT coalesce(v, 'none') ${from}) IN (SELECT coalesce(v, 'none') ${from}), (SELECT 1 ${from}) FROM t ORDER BY id`);
      }
      await w.check("ROLLBACK");
    } finally {
      w.close();
    }
  });

it("導出表は 1 度だけ作る", async () => {
  const probe = new StorageProbe();
  const c = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions: 2, coprocessorRunner: runV2Coprocessor, storageProbe: probe });
  try {
    const e = new SqlEngine(c.client);
    await e.run("CREATE TABLE b (id INTEGER PRIMARY KEY, g INTEGER, p INTEGER)");
    await e.run(`INSERT INTO b VALUES ${Array.from({ length: 300 }, (_, i) => `(${i}, ${i % 7}, ${(i * 7) % 301})`).join(", ")}`);
    for (const [sql, max] of [
      ["SELECT id, (SELECT r FROM (SELECT id AS rid, row_number() OVER (ORDER BY p) AS r FROM b) AS n WHERE n.rid = b.id) FROM b", 600],
      ["SELECT id, (SELECT m FROM (SELECT g, max(p) AS m FROM b GROUP BY g) AS n WHERE n.g = b.g) FROM b", 600],
      // 書き換える 300 行を読み直す分を足す。
      ["WITH n AS (SELECT id, row_number() OVER (ORDER BY p) AS r FROM b) UPDATE b SET p = (SELECT r FROM n WHERE n.id = b.id)", 1300],
    ] as const) {
      probe.reset();
      await e.run(sql);
      expect(probe.accesses.reduce((n, a) => n + a.rows.length, 0), sql).toBeLessThanOrEqual(max);
    }
  } finally {
    c.close();
  }
});
