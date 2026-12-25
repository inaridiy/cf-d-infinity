// 集約の持ち主を SQLite と厳密に比べる。
//
// 集約は、引数・FILTER・ORDER BY が指す列のうち、いちばん内側の段の問い合わせのもの (sqlite3ReferencesSrcList)。副問い合わせに
// 書いた `sum(o.v)` が外側の群ごとの集約になり、外側の問い合わせを集約の問い合わせにもする。確かめること:
// - 列・HAVING・ORDER BY・WHERE・ON・導出表・CTE・窓関数の引数の中の、1 段と 2 段外の集約
// - 列に書いた集約が全部外側のものなら、その段は集約しない (行がなければ NULL)
// - 集約した列の別名を、HAVING と ORDER BY の副問い合わせから読むこと
// - 集約を書けない場所の誤り

import { it } from "vitest";
import { DiffWorld, seedRange } from "./sim/diff-world";
import { SeededRng } from "./sim/virtual-runtime";

async function world(seed: number, fn: (w: DiffWorld) => Promise<void>) {
  const w = new DiffWorld(seed);
  try {
    await fn(w);
  } finally {
    w.close();
  }
}

for (const seed of seedRange(12))
  it(`seed ${seed}`, () =>
    world(seed, async (w) => {
      const rng = new SeededRng(seed * 31 + 7);
      const pick = <T>(xs: readonly T[]): T => xs[rng.int(0, xs.length)]!;
      const row = (n: number, id: number) => `(${id}, ${pick(["NULL", "0", "1", "2"])}, ${pick(["NULL", "1", "2.5", "'3'", "'x'", `${n}`, "7"])})`;
      const rows = (n: number, from = 1) => Array.from({ length: n }, (_, i) => row(n, i + from)).join(", ");
      await w.checkAll([
        "CREATE TABLE o (id INTEGER PRIMARY KEY, k INTEGER, v)",
        "CREATE TABLE i (id INTEGER PRIMARY KEY, k INTEGER, w)",
        "CREATE TABLE none (id INTEGER PRIMARY KEY, w)",
        `INSERT INTO o VALUES ${rows(10)}`,
        `INSERT INTO i VALUES ${rows(6)}`,
      ]);
      // 外側の集約。o.k は群の列なので、どの行を読んでも同じ。
      const outer = () =>
        pick(["sum(o.v)", "count(o.v)", "max(o.v)", "min(o.id)", "total(o.id + o.k)", "count(DISTINCT o.v)", "sum(o.id) FILTER (WHERE o.v > 1)", "group_concat(o.id, '-' ORDER BY o.id DESC)", "sum(o.id * (SELECT 2))", "sum((SELECT o.id + 1))"]);
      const inner = () => pick(["sum(i.w)", "count(*)", "max(i.id + o.k)", "count(i.w) FILTER (WHERE i.w > o.k)", "sum(i.id)", "sum(1)"]);
      const both = () => pick([outer, outer, inner])();
      const sub = (): string =>
        pick([
          () => `(SELECT ${outer()} FROM i)`,
          () => `(SELECT ${outer()})`,
          () => `(SELECT ${outer()} FROM none)`,
          () => `(SELECT ${outer()} FROM i WHERE i.w = 99)`,
          () => `(SELECT coalesce(${both()}, 'z') || '/' || coalesce(${both()}, 'z') || count(*) FROM i)`,
          () => `(SELECT ${inner()} FROM i WHERE i.id < ${outer()})`,
          () => `(SELECT count(*) FROM i JOIN i AS j ON i.k = j.k AND j.id <= ${outer()})`,
          () => `(SELECT count(*) FROM i LEFT JOIN i AS j ON i.id = j.id AND j.id <= ${outer()} WHERE j.id IS NULL)`,
          () => `(SELECT count(*) FROM i GROUP BY i.k HAVING count(*) >= ${outer()} ORDER BY count(*), i.k LIMIT 1)`,
          () => `(SELECT z FROM (SELECT ${outer()} AS z))`,
          () => `(WITH c AS (SELECT ${outer()} AS z) SELECT z FROM c)`,
          () => `(SELECT (SELECT ${outer()}) FROM i LIMIT 1)`,
          () => `(SELECT (SELECT ${both()} FROM i AS q) FROM i ORDER BY i.id LIMIT 1)`,
          () => `(SELECT ${outer()} UNION SELECT ${outer()} ORDER BY 1 LIMIT 1)`,
          () => `(${outer()} IN (SELECT ${outer()} FROM i))`,
          () => `EXISTS (SELECT ${outer()} FROM none)`,
          () => `(SELECT max(${outer()}) OVER () FROM i LIMIT 1)`,
          () => `(1, ${outer()}) = (SELECT 1, ${outer()})`,
        ])();
      const byGroup = () => `SELECT k, ${sub()}${pick(["", ", count(*)", `, ${sub()}`])} FROM o`;
      for (let n = 0; n < 30; n++) {
        if (n === 15) await w.checkAll(["BEGIN", `INSERT INTO o VALUES ${rows(3, 50)}`, "DELETE FROM o WHERE id = 2"]);
        await w.check(`${byGroup()}${pick(["", "", " WHERE id > 3", " WHERE v IN (SELECT w FROM i)"])} GROUP BY k${pick(["", ` HAVING ${sub()} IS NOT NULL`])} ORDER BY k`);
        // 群がなければ、集約の外の o.k がどの行のものかは決まらない。
        await w.check(`SELECT ${sub().replaceAll("o.k", "1")} FROM o${pick(["", " WHERE id > 4", " WHERE 0"])}`);
        await w.check(`SELECT k, count(*) AS n, max(id) AS m FROM o GROUP BY k HAVING ${pick(["(SELECT n) > 1", "EXISTS (SELECT 1 FROM i WHERE i.id = n)", "m IN (SELECT i.id + n FROM i)", "(SELECT count(*) FROM i WHERE i.id < m) > 2"])} ORDER BY (SELECT ${pick(["-n", "m", "n + m"])}), k`);
        await w.check(`SELECT k FROM o GROUP BY k ORDER BY ${sub()}, k`);
      }
      await w.check("ROLLBACK");
    }));

it("集約を書けない場所と、集約でない問い合わせの HAVING", () =>
  world(1, async (w) => {
    await w.checkAll(["CREATE TABLE o (id INTEGER PRIMARY KEY, k INTEGER, v)", "CREATE TABLE i (id INTEGER PRIMARY KEY, w)", "INSERT INTO o VALUES (1, 1, 5), (2, 1, 6)", "INSERT INTO i VALUES (1, 1)"]);
    await w.checkAll(
      [
        "SELECT id FROM o WHERE (SELECT sum(o.v)) > 1",
        "SELECT id FROM o WHERE id IN (SELECT max(o.v) FROM i)",
        "SELECT id FROM o ORDER BY (SELECT sum(o.v) FROM i)",
        "SELECT o.id FROM o JOIN i ON i.id = (SELECT max(o.v))",
        "SELECT k, sum((SELECT max(o.v))) FROM o GROUP BY k",
        "SELECT k, EXISTS (SELECT 1 FROM i WHERE w = count(o.id)) FROM o GROUP BY k",
        "SELECT k, (SELECT count(*) FROM i WHERE i.w < sum(i.w)) FROM o GROUP BY k",
        "SELECT 1 FROM o WHERE count(*) > 1",
        "SELECT count(*) FROM o WHERE count(*) > 1",
        "SELECT 1 FROM o JOIN i ON count(*)",
        "SELECT max(o.id) FROM o LEFT JOIN i ON sum(w)",
        "SELECT sum(max(v)) FROM o",
        "SELECT id FROM o ORDER BY count(*)",
        "SELECT k, count(*) AS n, (SELECT n) FROM o GROUP BY k",
        "SELECT 1 FROM o HAVING 1",
        "SELECT 1 FROM o HAVING count(*) > 0",
        "SELECT id FROM o HAVING (SELECT sum(o.v) FROM i)",
        "UPDATE o SET v = (SELECT sum(o.v) FROM i)",
        "DELETE FROM o WHERE (SELECT sum(o.v) FROM i)",
      ],
      { errorText: true },
    );
    await w.checkAll([
      "SELECT id, sum(v) AS s FROM o WHERE (SELECT s) > 1",
      "CREATE TABLE d (a DEFAULT ((SELECT 1)))",
      "SELECT * FROM o ORDER BY id",
    ]);
  }));
