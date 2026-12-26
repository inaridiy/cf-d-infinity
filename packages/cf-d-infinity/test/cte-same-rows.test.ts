// 1 つの文の中で、同じ CTE のどの参照も同じ行を見る (binder-cte.ts の shareAcrossReferences、cte-rows.ts)。
//
// SQLite は 2 度以上読まれる CTE を 1 度だけ評価する。D∞ は参照ごとに評価するので、読む順で行が変わりうる中身 (残す行の
// 決まらない LIMIT、同じ順位の行に番号を振る窓関数、乱数) は、2 か所以上で読まれるときに 1 度だけ評価する節に包む。
// 包むと外側の条件を中へ下ろせなくなるので、行が決まる中身は包まない。乱択の検査は test/cost-oracle.test.ts (Stmt.sameColumns)。
//
// 包んだ中身の行は、文の終わりまで手元に持つ。持つのは、どれかの参照が読む列だけにする (optimizer-logical.ts の
// SharedColumns)。同じ CTE の節は、全部が同じ中身と同じ列を持つので、どの参照が先に走っても同じ答えになる。

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";

for (const regions of [1, 4] as const)
  describe(`同じ CTE の参照は同じ行を見る: Region ${regions}`, () => {
    let c: SimCluster<V2CoprocessorPlan>;
    let e: SqlEngine;
    const probe = new StorageProbe();
    const one = async (sql: string) => String((await c.run(e.run(sql))).rows[0]![0]!.value);
    const plan = async (sql: string) => (await e.explain(sql)).physical;
    const rowsRead = async (sql: string) => {
      probe.reset();
      await c.run(e.run(sql));
      return probe.accesses.reduce((n, a) => n + a.rows.length, 0);
    };
    /** v の行のうち、もう 1 つの参照の中に自分と同じ鍵の行を持つものの数。x は title も読み、y は id だけを読む。 */
    const partners = (body: string) => `WITH v AS (${body}) SELECT count(*) FROM v x WHERE x.title <> '' AND EXISTS (SELECT 1 FROM v y WHERE y.id = x.id)`;
    beforeAll(async () => {
      c = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions, coprocessorRunner: runV2Coprocessor, storageProbe: probe });
      e = new SqlEngine(c.client);
      // t: 主キーが TEXT の表。行は隠れた rowid の順、(a, id) の索引は a の順に並ぶ。c: t の 1 行につき 3 行。
      // u: (owner, seq) の一意索引が、title を読まない参照の列を全部持つ。
      for (const sql of [
        "CREATE TABLE t (id TEXT PRIMARY KEY, a INT, title TEXT, owner INT)",
        "CREATE INDEX t_a ON t (a, id)",
        "CREATE INDEX t_owner ON t (owner)",
        "CREATE TABLE c (id INTEGER PRIMARY KEY, pid TEXT, body TEXT, at INT)",
        "CREATE INDEX c_pid ON c (pid, at)",
        "CREATE TABLE u (id INTEGER PRIMARY KEY, owner INT, seq INT, title TEXT)",
        "CREATE UNIQUE INDEX u_owner_seq ON u (owner, seq)",
        `INSERT INTO t VALUES ${Array.from({ length: 300 }, (_, i) => `('p${i + 1}', ${((i + 1) * 7919) % 1000}, 't${i + 1}', ${i % 30})`).join(", ")}`,
        `INSERT INTO c VALUES ${Array.from({ length: 900 }, (_, i) => `(${i + 1}, 'p${(i % 300) + 1}', 'b${i}', ${i % 7})`).join(", ")}`,
        `INSERT INTO u VALUES ${Array.from({ length: 300 }, (_, i) => `(${i + 1}, ${i % 30}, ${(i * 7) % 300}, 't${i}')`).join(", ")}`,
      ])
        await e.run(sql);
    });
    afterAll(() => c.close());

    describe("読む順で行が変わりうる中身は、1 度だけ評価する", () => {
      for (const [body, rows] of [
        ["SELECT id, a, title FROM t LIMIT 20", "20"],
        ["SELECT id, a, title FROM t WHERE a >= 0 LIMIT 20 OFFSET 30", "20"],
        // 相関が中身の中で終わる副問い合わせ。CTE の外の行には依らない。
        ["SELECT t.id, t.title, (SELECT count(*) FROM c WHERE c.pid = t.id) AS n FROM t LIMIT 20", "20"],
        ["SELECT t.id, t.title FROM t WHERE EXISTS (SELECT 1 FROM c WHERE c.pid = t.id) LIMIT 20", "20"],
        // 乱数の順。相関副問い合わせがあっても、1 度だけ評価する。
        ["SELECT t.id, t.title, (SELECT count(*) FROM c WHERE c.pid = t.id) AS n FROM t ORDER BY random() LIMIT 20", "20"],
        // 中の副問い合わせの LIMIT が、どの行を取るかを決めていない。
        ["SELECT id, title FROM t WHERE a > (SELECT at FROM c LIMIT 1 OFFSET 5) LIMIT 300", null],
        // 同じ順位の行に番号を振る窓関数 (1 つの参照は、一意索引だけで答えられる)。
        ["SELECT * FROM (SELECT id, owner, seq, title, row_number() OVER (PARTITION BY owner ORDER BY seq % 2) AS r FROM u) WHERE r = 1", "30"],
        ["SELECT * FROM (SELECT id, owner, seq, title, row_number() OVER (ORDER BY owner) AS r FROM u) WHERE r <= 20", "20"],
        ["SELECT * FROM (SELECT id, owner, title, lag(id) OVER (ORDER BY owner) AS prev FROM u) WHERE prev % 3 = 0", null],
      ] as const)
        it(body, async () => {
          const all = await one(`WITH v AS (${body}) SELECT count(*) FROM v`);
          if (rows !== null) expect(all).toBe(rows);
          expect(await one(partners(body))).toBe(all);
          expect(await one(`WITH v AS (${body}) SELECT count(*) FROM v x JOIN v y ON y.id = x.id WHERE x.title <> ''`)).toBe(all);
          expect(await plan(partners(body))).toContain("Shared");
        });
    });

    describe("行が決まる中身は包まず、外側の条件が索引まで届く", () => {
      // owner = 7 の行は 10。包むと、t を全部読んで手元に持つ。
      const narrowed = (body: string) => `WITH v AS (${body}) SELECT x.title, y.a FROM v x JOIN v y ON y.id = x.id WHERE x.owner = 7 AND y.owner = 7`;
      for (const body of [
        // 高々 1 行の副問い合わせの LIMIT は、何も選ばない。
        "SELECT * FROM t WHERE a > (SELECT at FROM c WHERE id = 3 LIMIT 1)",
        "SELECT * FROM t WHERE a > (SELECT max(at) FROM c LIMIT 1)",
        // EXISTS は、行があるかどうかだけを使う。
        "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM c LIMIT 1)",
        "SELECT * FROM t WHERE EXISTS (SELECT body FROM c ORDER BY at LIMIT 3 OFFSET 2)",
      ])
        it(body, async () => {
          const sql = narrowed(body);
          const physical = await plan(sql);
          expect(physical).not.toContain("Shared");
          // どちらの参照も、owner の索引で t を読む (t を読み切らない)。
          expect(physical.match(/t\.t_owner|idx:t_owner/g)?.length, physical).toBe(2);
          expect((await c.run(e.run(sql))).rows.length).toBe(10);
          // 中の副問い合わせが c を読む分 (参照ごとに、多くて 900 行) を除けば、t から読むのは当たる 10 行とその索引の項目。
          expect(await rowsRead(sql)).toBeLessThanOrEqual(2 * 900 + 120);
        });

      for (const body of [
        // 1 つの表を読む ORDER BY ... LIMIT は、同じ順位の行の順が主キーで決まる。
        "SELECT id, a, title, owner FROM t ORDER BY owner LIMIT 20",
        // 入力が LIMIT より少ない。
        "SELECT id, a, title FROM t WHERE id IN ('p1', 'p2', 'p3') LIMIT 5",
        // 同じ順位の行が同じ値になる窓関数、順が 1 つに決まる窓、区分の全部を数える集約。
        "SELECT id, title, rank() OVER (ORDER BY owner) AS r FROM u",
        "SELECT * FROM (SELECT id, title, row_number() OVER (ORDER BY owner, id) AS r FROM u) WHERE r <= 20",
        "SELECT id, title, count(*) OVER (PARTITION BY owner) AS n FROM u",
      ])
        it(`${body} (どの参照も同じ行)`, async () => {
          const all = await one(`WITH v AS (${body}) SELECT count(*) FROM v`);
          expect(await one(partners(body))).toBe(all);
          expect(await plan(partners(body))).not.toContain("Shared");
        });
    });

    it("1 か所でしか読まれない CTE は、包まない (行を全部手元に持たない)", async () => {
      expect(await plan("WITH v AS (SELECT id, a, title FROM t LIMIT 20) SELECT title FROM v WHERE a > 5")).not.toContain("Shared");
      expect(await plan("WITH v AS (SELECT id, title, row_number() OVER (ORDER BY owner) AS r FROM u) SELECT title FROM v WHERE r <= 3")).not.toContain("Shared");
    });

    it("LIMIT のない CTE (GROUP BY) は包まず、外側の条件が中へ下りる", async () => {
      const sql = "WITH v AS (SELECT owner, count(*) AS n, max(a) AS top FROM t GROUP BY owner) SELECT x.n, y.top FROM v x JOIN v y ON y.owner = x.owner WHERE x.owner = 7";
      expect(await plan(sql)).not.toContain("Shared");
      expect((await c.run(e.run(sql))).rows.map((r) => String(r[0]!.value))).toEqual(["10"]);
    });
  });

describe("包んだ CTE は、どれかの参照が読む列だけを覚える", () => {
  let c: SimCluster<V2CoprocessorPlan>;
  let e: SqlEngine;
  const rows = async (sql: string) => (await c.run(e.run(sql))).rows.map((r) => r.map((v) => (v === null ? null : String(v.value))));
  beforeAll(async () => {
    c = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions: 2, coprocessorRunner: runV2Coprocessor });
    e = new SqlEngine(c.client);
    // posts: 10,000 行、body は 1 行 4 KB。全部の列を覚えると 40 MB になり、演算子の記憶の上限 (32 MiB) を超える。
    await e.run("CREATE TABLE posts (id INTEGER PRIMARY KEY, owner INT, at INT, body TEXT)");
    await e.run("CREATE TABLE o (id INTEGER PRIMARY KEY, x INT, y INT)");
    await e.run("INSERT INTO o VALUES (1, 0, 0), (2, 0, 0)");
    for (let b = 0; b < 20; b++)
      await c.run(e.run(`INSERT INTO posts VALUES ${Array.from({ length: 500 }, (_, i) => `(${b * 500 + i + 1}, ${i % 50}, ${i % 7}, printf('%.4000c', 'x'))`).join(", ")}`));
  }, 120_000);
  afterAll(() => c.close());

  for (const [sql, want] of [
    // どの参照も body を読まない。
    ["WITH v AS (SELECT *, row_number() OVER (PARTITION BY owner ORDER BY at) AS r FROM posts) SELECT count(*) FROM v x JOIN v y ON y.id = x.id WHERE x.r = 1 AND y.r = 1", [["50"]]],
    ["WITH v AS (SELECT * FROM posts LIMIT 10000) SELECT count(*) FROM v x JOIN v y ON y.id = x.id", [["10000"]]],
    // 相関副問い合わせを持つ式の下の参照。相関副問い合わせが読む列 (id、owner) だけが残る。
    ["WITH v AS (SELECT * FROM posts LIMIT 10000) SELECT count(*) FROM v x WHERE EXISTS (SELECT 1 FROM v y WHERE y.id = x.id)", [["10000"]]],
    ["WITH v AS (SELECT * FROM posts LIMIT 10000) SELECT (SELECT count(*) FROM v x WHERE EXISTS (SELECT 1 FROM v y WHERE y.id = x.id))", [["10000"]]],
    ["WITH v AS (SELECT * FROM posts LIMIT 10000) SELECT x.id, (SELECT count(*) FROM v y WHERE y.owner = x.owner) FROM v x WHERE x.id <= 2 ORDER BY x.id", [["1", "200"], ["2", "200"]]],
    // 乱数の CTE (前から 1 度だけ評価している)。
    ["WITH v AS (SELECT * FROM posts ORDER BY random() LIMIT 10000) SELECT count(*) FROM v x JOIN v y ON y.id = x.id", [["10000"]]],
    // 包んだ CTE の中の、別の包んだ CTE。
    ["WITH v AS (SELECT * FROM posts LIMIT 10000), w AS (SELECT * FROM v LIMIT 9000) SELECT count(*) FROM w x JOIN w y ON y.id = x.id JOIN v z ON z.id = x.id", [["9000"]]],
  ] as const)
    // 覚えた 1 万行を行ごとに読む相関副問い合わせは、1 億行を見る (単独で 15 秒ほど)。ほかの試験と並ぶと 30 秒を超える。
    it(sql, async () => expect(await rows(sql)).toEqual(want), 120_000);

  it("参照ごとに読む列が違っても、どの参照が先に走っても、同じ行の同じ列を読む", async () => {
    // owner だけを読む参照、at だけを読む参照、両方を読む参照。覚える列は id、owner、at で、列の位置はどの参照でも同じ。
    const parts = [
      "(SELECT sum(x.id) FROM v x WHERE x.owner >= 0)",
      "(SELECT sum(y.id) FROM v y WHERE y.at >= 0)",
      "(SELECT sum(x.id) FROM v x JOIN v y ON y.id = x.id WHERE x.owner * 7 + y.at = y.owner * 7 + x.at)",
      "(SELECT sum(id) FROM v)",
    ];
    for (const order of [[0, 1, 2, 3], [3, 2, 1, 0], [1, 3, 0, 2], [2, 0, 3, 1]]) {
      const [row] = await rows(`WITH v AS (SELECT * FROM posts WHERE owner < 40 LIMIT 100) SELECT (SELECT count(*) FROM v), ${order.map((i) => parts[i]).join(", ")}`);
      expect(row![0]).toBe("100");
      expect(new Set(row!.slice(1)).size, String(row)).toBe(1);
    }
  });

  it("別々に計画する部分 (UPDATE の SET の式と WHERE) に参照が分かれていても、同じ行を見る", async () => {
    // SET の式の副問い合わせは、1 つずつ別に計画する。ほかの部分が何を読むかは分からないので、全部の列を覚える。
    await c.run(e.run("WITH v AS (SELECT id, owner, at FROM posts ORDER BY random() LIMIT 1) UPDATE o SET x = (SELECT id FROM v), y = (SELECT owner * 10 + at FROM v) WHERE id = 1 AND EXISTS (SELECT 1 FROM v WHERE at >= 0)"));
    expect(await rows("SELECT o.y = (SELECT owner * 10 + at FROM posts WHERE posts.id = o.x) FROM o WHERE id = 1")).toEqual([["1"]]);
    await c.run(e.run("WITH v AS (SELECT id, owner, at FROM posts LIMIT 5) UPDATE o SET x = (SELECT count(*) FROM v WHERE owner >= 0), y = (SELECT count(*) FROM v a JOIN v b ON b.id = a.id WHERE b.at >= 0) WHERE id = 2 AND 5 = (SELECT count(*) FROM v)"));
    expect(await rows("SELECT x, y FROM o WHERE id = 2")).toEqual([["5", "5"]]);
  });
});
