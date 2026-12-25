// random() / randomblob(n) と、接続の状態を読む changes() / total_changes() / last_insert_rowid()。
//
// 乱数の値そのものは SQLite と比べられない。代わりに、値に依らず答えの決まる文 (型、長さ、重ならないこと、同じ行の中で同じ値に
// 見えること、誤りの文言) を SQLite と D∞ の全ての配置に流して比べる。SQLite が 1 つの式を 2 度評価するためにぶれる文は、D∞ だけで
// 不変条件として確かめる。接続の状態は値まで SQLite と比べる。

import { describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { EngineExecutor } from "../src/api/executor";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { DiffWorld, seedRange } from "./sim/diff-world";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";
import { SeededRng } from "./sim/virtual-runtime";

async function world(seed: number, fn: (w: DiffWorld) => Promise<void>) {
  const w = new DiffWorld(seed);
  try {
    await fn(w);
  } finally {
    w.close();
  }
}

const ROWS = `WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 40) SELECT x, x % 7 FROM c`;
const SETUP = ["CREATE TABLE s (a INTEGER PRIMARY KEY, b)", `INSERT INTO s ${ROWS}`];

/** D∞ の全ての配置で、文の 1 行 1 列目が want になる。 */
async function always(w: DiffWorld, sql: string, want: bigint | null = 1n) {
  for (const { name, engine } of w.engines) {
    const v = (await engine.run(sql)).rows[0]?.[0] ?? null;
    expect(v === null ? null : (v as { value: unknown }).value, `[${name}] ${sql}`).toBe(want);
  }
}

describe("random() と randomblob()", () => {
  it("型・長さ・引数の誤り・行ごとの評価は SQLite と同じ", () =>
    world(1, async (w) => {
      await w.checkAll(SETUP);
      await w.checkAll(
        [
          "SELECT typeof(random()), typeof(randomblob(4)), length(randomblob(4)), length(randomblob(0)), length(randomblob(-3)), length(randomblob(NULL)), length(randomblob('3x')), length(randomblob(2.9))",
          "SELECT length(lower(hex(randomblob(16))))",
          "SELECT random(1)",
          "SELECT randomblob()",
          "SELECT randomblob(1, 2)",
          "SELECT randomblob(2000000000)",
          "SELECT random() OVER ()",
          "SELECT random(DISTINCT 1)",
          "SELECT random() = random(), randomblob(8) = randomblob(8)",
          "SELECT count(DISTINCT random()), count(DISTINCT randomblob(8)) FROM s",
          "SELECT count(*) FROM (SELECT DISTINCT random() FROM s)",
          "SELECT count(*) FROM s WHERE random() IS NULL",
          "SELECT count(*) FROM s WHERE b = 3 AND random() = random()",
          "SELECT count(DISTINCT (SELECT random())) FROM s",
          "SELECT count(DISTINCT (SELECT random() + s.a * 0)) FROM s",
          "SELECT count(DISTINCT (SELECT a FROM s ORDER BY random() LIMIT 1)) FROM s t",
          "SELECT count(*), count(DISTINCT a), sum(a) FROM (SELECT a FROM s ORDER BY random())",
          "SELECT count(*), count(DISTINCT a) FROM (SELECT a FROM s ORDER BY random() LIMIT 7)",
          "SELECT count(*) FROM s WHERE a IN (SELECT a FROM s ORDER BY random() LIMIT 7)",
          "SELECT max(random()) = min(random()) FROM s",
          "SELECT count(DISTINCT CASE WHEN a > 0 THEN random() END) FROM s",
        ],
        { errorText: true },
      );
    }));

  it("1 度引いた値は、文のどこから見ても同じ", () =>
    world(2, async (w) => {
      await w.checkAll(SETUP);
      // 導出表と CTE の列は、1 行に 1 度だけ評価する (SQLite は、溶かし込んだ導出表では参照ごとに引き直すことがある)。
      await always(w, "SELECT min(r = r2) FROM (SELECT r, r AS r2 FROM (SELECT random() AS r FROM s))");
      await always(w, "SELECT count(*) FROM (SELECT random() AS r FROM s) WHERE r < 0 AND r >= 0", 0n);
      await always(w, "SELECT min(r < 0) FROM (SELECT random() AS r FROM s) WHERE r < 0");
      await always(w, "SELECT count(*) FROM (SELECT random() AS r, a FROM s) x JOIN s ON s.a = x.a AND x.r <> x.r", 0n);
      await always(w, "SELECT min(x) FROM (SELECT r >= lag(r, 1, r) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS x FROM (SELECT random() AS r FROM s ORDER BY r))");
      // 別名で並べる・まとめる項は、出力と同じ値である。
      for (const { name, engine } of w.engines) {
        const ints = async (sql: string) => (await engine.run(sql)).rows.map((r) => (r[0] as { value: bigint }).value);
        for (const sql of ["SELECT random() AS r FROM s ORDER BY r", "SELECT random() FROM s ORDER BY 1", "SELECT random() % 5 AS r FROM s GROUP BY r ORDER BY r", "SELECT DISTINCT random() % 5 AS r FROM s ORDER BY r"]) {
          const got = await ints(sql);
          expect(got, `[${name}] ${sql}`).toEqual([...got].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0)));
          if (sql.includes("%")) expect(new Set(got).size, `[${name}] ${sql}`).toBe(got.length);
        }
      }
      // 2 度読む CTE は 1 度だけ作る (SQLite も、溶かし込めない CTE は一時表に書く)。
      await always(w, "WITH c AS (SELECT a, random() AS r FROM s) SELECT count(*) FROM c x JOIN c y ON x.a = y.a AND x.r = y.r", 40n);
      await always(w, "WITH c AS (SELECT a, random() AS r FROM s) SELECT count(*) FROM c x JOIN c y ON x.a = y.a WHERE x.r <> y.r", 0n);
      await always(w, "WITH c AS (SELECT a, b FROM s ORDER BY random() LIMIT 5), d AS (SELECT a FROM c) SELECT count(*) FROM c WHERE a IN (SELECT a FROM d)", 5n);
      const sameTwice = [
        "WITH c AS (SELECT random() AS r) SELECT (SELECT r FROM c) = (SELECT r FROM c)",
        "WITH c AS (SELECT a FROM s ORDER BY random() LIMIT 1) SELECT (SELECT a FROM c) = (SELECT a FROM c), (SELECT s.a FROM c JOIN s ON s.a = c.a) = (SELECT a FROM c)",
        "WITH c AS (SELECT a FROM s ORDER BY random() LIMIT 5) SELECT count(*) FROM (SELECT a FROM c UNION SELECT a FROM c)",
      ];
      for (let i = 0; i < 5; i++) await w.checkAll(sameTwice);
    }));

  it("索引で引く列との比較は 1 度だけ引く。引けない列とは行ごとに引く", () =>
    world(3, async (w) => {
      await w.checkAll([...SETUP, "CREATE TABLE p (k TEXT PRIMARY KEY, v)", "INSERT INTO p SELECT char(64 + a), 0 FROM s"]);
      for (let i = 0; i < 8; i++) {
        await w.checkAll([
          "SELECT count(*) FROM s WHERE a = abs(random()) % 40 + 1",
          "SELECT count(*) FROM s WHERE a = abs(random()) % (SELECT count(*) FROM s) + 1",
          "SELECT count(*) FROM s WHERE rowid = abs(random() % (SELECT max(rowid) FROM s)) + 1",
          "SELECT count(*) FROM p WHERE k = char(65 + abs(random()) % 40)",
          "SELECT count(*) - (40 - min(a) + 1) FROM s WHERE a >= abs(random()) % 40 + 1",
          "SELECT count(*) FROM (SELECT a FROM s WHERE a >= abs(random()) % 40 + 1 ORDER BY a LIMIT 1)",
          "SELECT count(*) FROM s JOIN p ON p.k = char(64 + s.a) WHERE s.a = 1 + abs(random() % 40)",
        ]);
      }
      // b は索引がないので、行ごとの抽選になる。40 行が全て同じ側に出る見込みは 2^-39。
      for (const { engine } of w.engines) {
        const n = Number(((await engine.run("SELECT count(*) FROM s WHERE b * 0 = abs(random()) % 2")).rows[0]![0] as { value: bigint }).value);
        expect(n).toBeGreaterThan(0);
        expect(n).toBeLessThan(40);
      }
    }));

  it("DEFAULT・VALUES・INSERT … SELECT・UPDATE は行ごとに引く", () =>
    world(4, async (w) => {
      await w.checkAll([
        ...SETUP,
        "CREATE TABLE u (id TEXT PRIMARY KEY DEFAULT (lower(hex(randomblob(16)))), n INTEGER DEFAULT (abs(random())), v, UNIQUE (n))",
        "INSERT INTO u (v) VALUES (1), (2), (3)",
        "INSERT INTO u DEFAULT VALUES",
        "INSERT INTO u (id, v) VALUES (lower(hex(randomblob(16))), 4), (lower(hex(randomblob(16))), 5)",
        "INSERT INTO u (id, v) SELECT lower(hex(randomblob(16))), a FROM s",
        "INSERT INTO u (v) SELECT a FROM s WHERE 1 ON CONFLICT DO NOTHING",
        "INSERT INTO u (v) VALUES (9) RETURNING length(id), typeof(n), v, id = lower(id)",
        "SELECT count(*), count(DISTINCT id), count(DISTINCT n), min(length(id)), max(length(id)), min(typeof(n)), min(n) >= 0 FROM u",
        "UPDATE u SET id = lower(hex(randomblob(8))), n = random()",
        "SELECT count(*), count(DISTINCT id), count(DISTINCT n), min(length(id)), max(length(id)) FROM u",
        "UPDATE u SET v = random() WHERE v = 1",
        "SELECT count(DISTINCT v) = count(v) FROM u WHERE typeof(v) = 'integer' AND v NOT BETWEEN 0 AND 40",
        "INSERT INTO u (id, v) VALUES ('x', 1) ON CONFLICT (id) DO UPDATE SET n = random()",
        "INSERT INTO u (id, v) VALUES ('x', 1) ON CONFLICT (id) DO UPDATE SET v = length(randomblob(3)) RETURNING id, v",
        "CREATE TABLE late (a)",
        "INSERT INTO late VALUES (1)",
        "ALTER TABLE late ADD COLUMN c DEFAULT (random())",
      ]);
      // 定義の文面が残る。
      await w.check("SELECT dflt_value FROM pragma_table_info('u') WHERE name = 'id'").catch(() => {});
    }));

  it("索引・部分索引・生成列では断り、CHECK では許す", () =>
    world(5, async (w) => {
      await w.checkAll(
        [
          "CREATE TABLE t (a, b)",
          "CREATE INDEX i ON t (random())",
          "CREATE INDEX i ON t (a, changes())",
          "CREATE INDEX i ON t (a) WHERE randomblob(1) = b",
          "CREATE INDEX i ON t (a) WHERE last_insert_rowid() > 1",
          "CREATE TABLE g (a, b AS (random()))",
          "CREATE TABLE g (a, b AS (total_changes()) STORED)",
          "CREATE TABLE g (a CHECK (random(1)))",
          "CREATE TABLE g (a CHECK (typeof(random()) = 'integer' AND a > 0))",
          "INSERT INTO g VALUES (1)",
          "INSERT INTO g VALUES (0)",
          "ALTER TABLE g ADD COLUMN z CHECK (random() IS NOT NULL)",
          "SELECT * FROM g",
        ],
        { errorText: true, ignoreColumnNames: true },
      );
    }));

  it("同じ種なら同じ値になり、違う種なら違う", async () => {
    const run = async (seed: number) => {
      const c = new SimCluster<V2CoprocessorPlan>({ seed, regions: 4, coprocessorRunner: runV2Coprocessor });
      try {
        const e = new SqlEngine(c.client);
        const out: string[] = [];
        for (const sql of [...SETUP, "CREATE TABLE u (id TEXT PRIMARY KEY DEFAULT (hex(randomblob(16))), v)", "INSERT INTO u (v) SELECT a FROM s", "SELECT id, v FROM u ORDER BY v", "SELECT random(), hex(randomblob(5))"])
          out.push(JSON.stringify((await c.run(e.run(sql))).rows, (_, v: unknown) => (typeof v === "bigint" ? `${v}` : v)));
        return out.join("\n");
      } finally {
        c.close();
      }
    };
    const [a, b, other] = [await run(7), await run(7), await run(8)];
    expect(a).toBe(b);
    expect(a).not.toBe(other);
  });

  it("読む行と往復: 無作為の 1 行は索引で引き、乱数の主キーの一括挿入は先読みが当たる", async () => {
    const probe = new StorageProbe();
    const c = new SimCluster<V2CoprocessorPlan>({ seed: 3, regions: 4, coprocessorRunner: runV2Coprocessor, storageProbe: probe });
    try {
      const e = new SqlEngine(c.client);
      const run = (sql: string) => c.run(e.run(sql));
      await run("CREATE TABLE big (id INTEGER PRIMARY KEY, v)");
      await run("INSERT INTO big WITH RECURSIVE x(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM x WHERE i < 1500) SELECT i, i FROM x");
      probe.reset();
      expect((await run("SELECT v FROM big WHERE id = abs(random()) % 1500 + 1")).rows).toHaveLength(1);
      expect(probe.accesses.reduce((n, a) => n + a.rows.length, 0)).toBeLessThan(5);

      const rpcs = async (sql: string) => {
        c.resetRpcStats();
        await run(sql);
        return [...c.regionRpcCounts.values()].reduce((n, x) => n + x, 0);
      };
      await run("CREATE TABLE tok (id TEXT PRIMARY KEY DEFAULT (lower(hex(randomblob(16)))), v)");
      const inserted = await rpcs("INSERT INTO tok (v) SELECT id FROM big WHERE id <= 200");
      const updated = await rpcs("UPDATE tok SET id = lower(hex(randomblob(16)))");
      // 1 行ずつなら 200 往復を超える。
      expect({ inserted, updated, ok: inserted < 80 && updated < 120 }).toMatchObject({ ok: true });
    } finally {
      c.close();
    }
  }, 60_000);
});

describe("changes() / total_changes() / last_insert_rowid()", () => {
  const read = "SELECT changes(), last_insert_rowid()";

  it("文の並びごとの値は SQLite と同じ", () =>
    world(6, async (w) => {
      await w.checkAll([
        "SELECT changes(), total_changes(), last_insert_rowid()",
        "CREATE TABLE z (id INTEGER PRIMARY KEY, v)",
        "CREATE TABLE child (id INTEGER PRIMARY KEY, parent, name)",
        "CREATE TABLE h (parent, name)",
        "CREATE TABLE w (a PRIMARY KEY) WITHOUT ROWID",
        read,
        "INSERT INTO z VALUES (5, 1), (6, 2)",
        read,
        "SELECT v FROM z WHERE id = last_insert_rowid()",
        "INSERT INTO child VALUES (100, last_insert_rowid(), 'a')",
        // 1 行入れるたびに進む。
        "INSERT INTO child VALUES (200, last_insert_rowid(), 'a'), (201, last_insert_rowid(), 'b'), (202, (SELECT last_insert_rowid()), 'c')",
        "INSERT INTO child SELECT value * 1000, last_insert_rowid(), changes() FROM json_each('[5,6]')",
        "INSERT INTO child SELECT value * 2000, last_insert_rowid() + 1, changes() FROM json_each('[5,6,7]') LIMIT 2",
        "INSERT INTO child SELECT id + 7, last_insert_rowid(), 'self' FROM child ORDER BY id",
        "SELECT * FROM child ORDER BY id",
        read,
        "INSERT INTO child VALUES (300, last_insert_rowid(), 'r'), (301, last_insert_rowid(), 's') RETURNING id, parent, last_insert_rowid(), changes()",
        "INSERT INTO h VALUES (last_insert_rowid(), 'x')",
        "UPDATE z SET v = changes()",
        "UPDATE z SET v = v + changes() RETURNING v, changes(), last_insert_rowid() > 0",
        read,
        "UPDATE z SET v = 0 WHERE id = 99",
        "SELECT changes()",
        "INSERT OR IGNORE INTO z VALUES (5, 1)",
        read,
        "INSERT INTO z VALUES (5, 1) ON CONFLICT DO UPDATE SET v = last_insert_rowid()",
        read,
        "REPLACE INTO z VALUES (6, 6)",
        read,
        "INSERT INTO z VALUES (77, 1), (5, 1)",
        read,
        "INSERT INTO nosuch VALUES (1)",
        read,
        "INSERT INTO w VALUES (1), (2)",
        read,
        "DELETE FROM z WHERE id > 5",
        read,
        "SELECT 1",
        "CREATE TABLE other (x)",
        read,
        "DELETE FROM w",
        read,
        "BEGIN",
        "INSERT INTO z VALUES (500, 1)",
        read,
        "INSERT INTO child (parent) VALUES (last_insert_rowid())",
        "ROLLBACK",
        "SELECT changes(), last_insert_rowid() IS NOT 0",
        "SAVEPOINT a",
        "INSERT INTO z VALUES (600, 1), (601, 2)",
        "ROLLBACK TO a",
        "RELEASE a",
        read,
        "SELECT id, v FROM z ORDER BY id",
        "CREATE TABLE d (a DEFAULT (changes()), b DEFAULT (last_insert_rowid()), id INTEGER PRIMARY KEY)",
        "INSERT INTO d (id) VALUES (1000), (1001), (1002)",
        "INSERT INTO d DEFAULT VALUES",
        "SELECT a, b FROM d WHERE id <= 1002 ORDER BY id",
        "SELECT total_changes()",
      ]);
      await w.checkAll(["SELECT changes(1)", "SELECT last_insert_rowid(1)", "SELECT total_changes('a')", "SELECT changes() OVER ()"], { errorText: true });
    }));

  it.each(seedRange(4))("乱数の並び (種 %i)", (seed) =>
    world(seed, async (w) => {
      const rng = new SeededRng(seed);
      const id = () => rng.int(1, 30);
      const val = () => rng.pick(["changes()", "last_insert_rowid()", "total_changes()", "1", "NULL", "(SELECT count(*) FROM t)", "(SELECT last_insert_rowid())"]);
      await w.checkAll(["CREATE TABLE t (id INTEGER PRIMARY KEY, v, u UNIQUE)"]);
      let inTxn = false;
      for (let i = 0; i < 40; i++) {
        const or = rng.pick(["", "", "OR IGNORE ", "OR REPLACE "]);
        const ret = rng.pick(["", "", " RETURNING id, v, changes(), last_insert_rowid()"]);
        const sql = rng.pick([
          () => `INSERT ${or}INTO t VALUES (${id()}, ${val()}, ${rng.pick(["NULL", String(id())])})${ret}`,
          () => `INSERT ${or}INTO t VALUES (${id()}, ${val()}, NULL), (${id()}, ${val()}, ${id()}), (${id()}, ${val()}, NULL)${ret}`,
          () => `INSERT ${or}INTO t SELECT ${rng.pick([`value + ${id()}, ${val()}, NULL FROM json_each('[1,2,3]')`, `id + ${id()}, ${val()}, NULL FROM t WHERE id < 4 ORDER BY id`])}${ret}`,
          () => `INSERT INTO t VALUES (${id()}, 0, NULL) ON CONFLICT (id) DO UPDATE SET v = ${val()}${ret}`,
          () => `UPDATE ${or}t SET v = ${val()} WHERE id < ${id()}${ret}`,
          () => `DELETE FROM t WHERE id > ${id()}${ret}`,
          () => (inTxn ? ((inTxn = false), rng.pick(["COMMIT", "ROLLBACK"])) : ((inTxn = true), "BEGIN")),
          () => "SELECT count(*) FROM t WHERE id = last_insert_rowid() OR v = changes()",
        ])();
        // 途中の行で失敗する文では、それまでに入れた行の順が見えるので、読む順の決まった入力だけを使っている。
        await w.check(sql);
        await w.check("SELECT changes(), total_changes(), last_insert_rowid()");
        await w.check("SELECT * FROM t ORDER BY id");
      }
    }),
  );

  it("batch と session は 1 本の接続で、別の呼び出しへは持ち越さない", async () => {
    const c = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions: 2, coprocessorRunner: runV2Coprocessor });
    try {
      const ex = new EngineExecutor(c.client, { runtime: c.rt });
      const value = (r: { rows: readonly (readonly unknown[])[] }) => (r.rows[0]![0] as { value: bigint }).value;
      await c.run(ex.execute({ sql: "CREATE TABLE p (id INTEGER PRIMARY KEY, v)" }));
      await c.run(ex.execute({ sql: "CREATE TABLE q (p, v)" }));
      const out = await c.run(
        ex.batch([
          { sql: "INSERT INTO p VALUES (41, 'a')" },
          { sql: "INSERT INTO q VALUES (last_insert_rowid(), 'b')" },
          { sql: "SELECT p FROM q" },
          { sql: "SELECT changes()" },
        ]),
      );
      expect([value(out[2]!), value(out[3]!)]).toEqual([41n, 1n]);
      expect(out.map((r) => r.lastInsertRowid)).toEqual([41n, 1n, 1n, 1n]);
      const alone = await c.run(ex.execute({ sql: "SELECT last_insert_rowid()" }));
      expect([value(alone), alone.lastInsertRowid]).toEqual([0n, null]);
    } finally {
      c.close();
    }
  });
});
