// CHECK 制約の検証: SQLite と同じ行を受け入れ、同じ文言で断ること。表の置き方・取引の内外で変わらないこと。
//
// 個別の文に加えて、制約と行と文を乱択で作って突き合わせる。

import { describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { sleep } from "../src/runtime";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { expectSameEverywhere } from "./oracle/placement-diff";
import { retryable } from "./sim/ddl-workload";
import { SimCluster } from "./sim/sim-cluster";
import { SeededRng } from "./sim/virtual-runtime";

describe("CHECK 制約", () => {
  it("列と表の CHECK を、名前の有無に依らず強制する。NULL は満たす", async () => {
    const outcomes = await expectSameEverywhere([
      "CREATE TABLE t (id INTEGER PRIMARY KEY, status TEXT CHECK (status IN ('a', 'b')), n INTEGER CONSTRAINT positive CHECK (n > 0), lo INT, hi INT, CHECK (lo <= hi), CONSTRAINT span CHECK (hi - lo < 100))",
      "INSERT INTO t VALUES (1, 'a', 1, 1, 2)",
      "INSERT INTO t VALUES (2, 'c', 1, 1, 2)",
      "INSERT INTO t VALUES (2, 'a', 0, 1, 2)",
      "INSERT INTO t VALUES (2, 'a', 1, 3, 2)",
      "INSERT INTO t VALUES (2, 'a', 1, 0, 100)",
      "INSERT INTO t VALUES (2, NULL, NULL, NULL, 5)",
      // 親和性を適用した後の値で評価する
      "INSERT INTO t VALUES (3, 'b', '7', '1', '2')",
      "INSERT INTO t VALUES (4, 'b', 'x', 1, 2)",
      "INSERT INTO t VALUES (5, 'b', '-1', 1, 2)",
      // 複数行の文は、1 行でも満たさなければ何も残さない
      "INSERT INTO t VALUES (10, 'a', 1, 1, 2), (11, 'z', 1, 1, 2), (12, 'a', 1, 1, 2)",
      "SELECT * FROM t ORDER BY id",
      "UPDATE t SET n = n - 1",
      "UPDATE t SET n = n + 1 RETURNING id, n",
      "UPDATE t SET hi = 0 WHERE id = 1",
      "UPDATE t SET lo = 200, hi = 201 WHERE id = 1",
      "SELECT * FROM t ORDER BY id",
    ]);
    expect(outcomes.filter((o) => "error" in o && o.error.startsWith("CHECK constraint failed: ")).length).toBeGreaterThan(5);
  });

  it("誤りの名前は、制約の名前か、書いたままの式になる", async () => {
    await expectSameEverywhere([
      `CREATE TABLE a (x CHECK (  (x  >  0)  ))`, "INSERT INTO a VALUES (0)",
      `CREATE TABLE b ("x y" CHECK ("x y" > 0))`, "INSERT INTO b VALUES (0)",
      `CREATE TABLE c (x CONSTRAINT "my ""check""" CHECK (x > 0))`, "INSERT INTO c VALUES (0)",
      `CREATE TABLE d (x CHECK ('it''s' = x))`, "INSERT INTO d VALUES (0)",
      `CREATE TABLE e (x CHECK (x /* 正 */ > 0))`, "INSERT INTO e VALUES (0)",
      // Drizzle の check() が書く形
      'CREATE TABLE "g" ("id" integer PRIMARY KEY NOT NULL, "age" integer, CONSTRAINT "age_check" CHECK("g"."age" > 21))', "INSERT INTO g VALUES (1, 21)", "INSERT INTO g VALUES (1, 22)",
      // CONSTRAINT の名前は、同じ列の後ろの制約にも効く
      `CREATE TABLE f (x CONSTRAINT nn NOT NULL CHECK (x > 0))`, "INSERT INTO f VALUES (0)",
    ]);
  });

  it("NOT NULL の後、一意性の前に、宣言の順で評価する。OR IGNORE は飛ばし、OR REPLACE は断る", async () => {
    await expectSameEverywhere([
      "CREATE TABLE t (id INTEGER PRIMARY KEY, a INT CHECK (a > 0), b TEXT NOT NULL, u INT UNIQUE, CONSTRAINT second CHECK (a < 10), CONSTRAINT third CHECK (a <> 5 AND u < 100))",
      "INSERT INTO t VALUES (1, 1, 'x', 1), (2, 2, 'y', 2)",
      "INSERT INTO t VALUES (1, 0, NULL, 1)",
      "INSERT INTO t VALUES (1, 0, 'x', 1)",
      "INSERT INTO t VALUES (1, 50, 'x', 500)",
      "INSERT OR IGNORE INTO t VALUES (3, 0, 'x', 3), (4, 4, 'x', 4), (5, 5, 'x', 5), (6, 6, NULL, 6)",
      "INSERT OR REPLACE INTO t VALUES (1, 0, 'x', 1)",
      "INSERT OR REPLACE INTO t VALUES (1, 9, 'x', 2)",
      "INSERT OR ABORT INTO t VALUES (7, 0, 'x', 7)",
      "UPDATE OR IGNORE t SET a = a + 5",
      "SELECT * FROM t ORDER BY id",
      "UPDATE OR REPLACE t SET a = 11",
      "SELECT * FROM t ORDER BY id",
    ]);
  });

  it("UPSERT は、挿入しようとした行と、更新した行の両方に掛ける", async () => {
    await expectSameEverywhere([
      "CREATE TABLE t (id INTEGER PRIMARY KEY, k TEXT UNIQUE, n INT CHECK (n > 0), m INT CHECK (m < 10))",
      "INSERT INTO t VALUES (1, 'a', 1, 1)",
      // 衝突する行でも、挿入しようとした値が満たさなければ誤り
      "INSERT INTO t VALUES (1, 'a', 0, 1) ON CONFLICT (id) DO UPDATE SET n = 5",
      "INSERT INTO t VALUES (1, 'a', 0, 1) ON CONFLICT DO NOTHING",
      "INSERT INTO t VALUES (2, 'a', 3, 1) ON CONFLICT (k) DO UPDATE SET n = excluded.n",
      "INSERT INTO t VALUES (2, 'a', 3, 1) ON CONFLICT (k) DO UPDATE SET n = n - 5",
      "INSERT OR IGNORE INTO t VALUES (2, 'a', 3, 1) ON CONFLICT (k) DO UPDATE SET n = n - 5",
      "INSERT INTO t VALUES (3, 'b', 3, 1), (4, 'b', 3, 1) ON CONFLICT (k) DO UPDATE SET m = m + 20",
      "SELECT * FROM t ORDER BY id",
    ]);
  });

  it("rowid・WITHOUT ROWID・照合順序・関数・大きな値を使える", async () => {
    const big = "x".repeat(40_000);
    await expectSameEverywhere([
      "CREATE TABLE r (a INT, CHECK (rowid < 3), CHECK (r.a <> rowid))",
      // 断った行も自動採番の rowid を飛ばし得る (文書に書いた差異) ので、断られる行の rowid は明示する。
      "INSERT INTO r VALUES (9)", "INSERT INTO r (rowid, a) VALUES (2, 2)", "INSERT OR IGNORE INTO r (rowid, a) VALUES (2, 2), (3, 7), (2, 8)",
      "INSERT INTO r VALUES (5)",
      "SELECT rowid, a FROM r ORDER BY rowid",
      "CREATE TABLE w (a TEXT COLLATE NOCASE, b INT, PRIMARY KEY (b, a), CHECK (a = 'ABC' OR length(a) > 5)) WITHOUT ROWID",
      "INSERT INTO w VALUES ('abc', 1)", "INSERT INTO w VALUES ('abd', 1)", "UPDATE w SET a = 'q'", "UPDATE w SET b = 2",
      "SELECT * FROM w",
      "CREATE TABLE j (id INTEGER PRIMARY KEY, body TEXT CHECK (json_valid(body)), big TEXT, n INT, CHECK (length(big) > n))",
      `INSERT INTO j VALUES (1, '{}', '${big}', 5)`, "INSERT INTO j VALUES (2, '{', 'x', 0)",
      "UPDATE j SET n = 39999", "UPDATE j SET n = 40000", "INSERT INTO j VALUES (1, '[]', 'zz', 1) ON CONFLICT (id) DO UPDATE SET n = 50000",
      "SELECT id, n, length(big) FROM j",
      "CREATE TABLE g (e TEXT CHECK (e LIKE '%@%' AND e GLOB '*.*' AND CASE WHEN e = 'a@b.c' THEN 0 ELSE 1 END))",
      "INSERT INTO g VALUES ('u@h.d')", "INSERT INTO g VALUES ('a@b.c')", "INSERT INTO g VALUES ('u@h')",
      // 評価の途中の誤りは、CHECK の失敗ではなくその誤りになる
      "CREATE TABLE x (b TEXT, CHECK (json_extract(b, '$.a') > 0))", "INSERT INTO x VALUES ('{')", "INSERT INTO x VALUES ('{\"a\":0}')",
      "INSERT INTO x VALUES ('{\"a\":1}')",
    ]);
  });

  it("時刻を読む日時関数は、行を書くときに断る。副問い合わせ・引数・集約・知らない名前は、表を作るときに断る", async () => {
    await expectSameEverywhere([
      "CREATE TABLE a (x TEXT CHECK (x < date('now')))", "INSERT INTO a VALUES ('2000-01-01')",
      "CREATE TABLE b (x TEXT CHECK (date(x) IS NOT NULL))", "INSERT INTO b VALUES ('2000-01-01')", "INSERT INTO b VALUES ('zz')",
      "INSERT INTO b VALUES ('now')",
      "CREATE TABLE c (x TEXT CHECK (x < CURRENT_TIMESTAMP))", "INSERT INTO c VALUES ('2000-01-01')", "INSERT INTO c VALUES ('9999-01-01')",
      "CREATE TABLE d (x CHECK (x IN (SELECT 1)))", "CREATE TABLE d (x CHECK (x IN a))", "CREATE TABLE d (x CHECK (EXISTS (SELECT 1)))",
      "CREATE TABLE d (x CHECK (x > ?))", "CREATE TABLE d (x CHECK (count(x) > 0))", "CREATE TABLE d (x CHECK (nosuch > 0))",
      "CREATE TABLE d (x CHECK (nosuch(x)))", "CREATE TABLE d (x CHECK (length(x, x)))", "CREATE TABLE d (x CHECK (other.x))",
      "CREATE TABLE d (x INT PRIMARY KEY CHECK (rowid > 0)) WITHOUT ROWID",
    ]);
  });

  it("ADD COLUMN の CHECK は、既にある行も確かめる", async () => {
    await expectSameEverywhere([
      "CREATE TABLE t (id INTEGER PRIMARY KEY, a INT)",
      "INSERT INTO t VALUES (1, 1), (2, 2), (3, 30), (4, 4)",
      "ALTER TABLE t ADD COLUMN b INT CHECK (b > 0)",
      "ALTER TABLE t ADD COLUMN c INT DEFAULT 5 CHECK (c > a)",
      "ALTER TABLE t ADD COLUMN c INT DEFAULT 5 CHECK (c > 9)",
      "ALTER TABLE t ADD COLUMN c INT DEFAULT 5 CONSTRAINT near CHECK (c + a < 36)",
      "INSERT INTO t (id, a, c) VALUES (5, 30, 6)", "INSERT INTO t (id, a, b) VALUES (5, 30, 0)", "INSERT INTO t (id, a) VALUES (6, 31)",
      "UPDATE t SET a = a + 1", "UPDATE t SET a = a - 1",
      "SELECT * FROM t ORDER BY id",
    ]);
  });

  it("乱択の制約と行で、SQLite と同じ行だけが残る", async () => {
    const seeds = Array.from({ length: Number(process.env.CHECK_SEEDS ?? 12) }, (_, i) => i + 1);
    for (const seed of seeds) await expectSameEverywhere(randomScript(new SeededRng(seed)), { seed });
  });

  it("ADD COLUMN の検証と並行して書かれた、制約を破る行を見落とさない", async () => {
    const seen = { added: 0, writtenFirst: 0 };
    for (let seed = 1; seed <= 60; seed++) {
      const c = new SimCluster<V2CoprocessorPlan>({ seed, regions: 4, splitTables: [1], maxDelayMs: 4, coprocessorRunner: runV2Coprocessor });
      try {
        const rng = new SeededRng(seed);
        const [ddl, dml] = [new SqlEngine(c.newWorker()), new SqlEngine(c.newWorker())];
        await c.run(ddl.run("CREATE TABLE t (id INTEGER PRIMARY KEY, a INT)"));
        await c.run(ddl.run("INSERT INTO t VALUES (1, 1), (2, 2), (3, 3), (4, 4)"));
        await c.run(dml.run("SELECT * FROM t"));
        const settle = (p: Promise<unknown>) => p.then(() => null, (e: unknown) => e);
        // 書き手は、列の追加の前から後まで、いろいろな時点で書き始める。断られても取引ごと再試行してよい誤りなら続ける。
        const write = async () => {
          await sleep(c.rt, rng.int(0, 40));
          for (let i = 0; i < 20; i++) {
            const e = await settle(dml.run(`INSERT INTO t (id, a) VALUES (${seed * 7919}, 50)`));
            if (!retryable(e)) return e;
            await sleep(c.rt, 5);
          }
          return expect.fail("書き手が進まない");
        };
        const alter = async () => {
          await sleep(c.rt, rng.int(0, 10));
          return settle(ddl.run("ALTER TABLE t ADD COLUMN b INT DEFAULT 5 CHECK (a < b)"));
        };
        const [added, written] = await c.run(Promise.all([alter(), write()]));
        const rows = (await c.run(new SqlEngine(c.newWorker()).run("SELECT * FROM t WHERE a = 50"))).rows.length;
        if (added === null) {
          seen.added++;
          expect(rows, `seed ${seed}: 制約を破る行が残った`).toBe(0);
          expect(String(written)).toContain("CHECK constraint failed: a < b");
        } else {
          expect(retryable(added) || (added as Error).message === "CHECK constraint failed", String(added)).toBe(true);
          expect(written).toBe(null);
          seen.writtenFirst++;
        }
      } finally {
        c.close();
      }
    }
    // どちらの順も実際に起きていなければ、この試験は何も確かめていない。
    expect(seen.added).toBeGreaterThan(5);
    expect(seen.writtenFirst).toBeGreaterThan(5);
  });
});

/** 制約 1〜4 個を持つ表と、値・NULL・型違いを混ぜた 25 文。 */
function randomScript(rng: SeededRng): string[] {
  const pick = <T>(xs: readonly T[]): T => xs[rng.int(0, xs.length - 1)]!;
  const value = () => pick(["NULL", "0", "1", "2", "3", "-1", "1.5", "'1'", "'2.0'", "'a'", "'B'", "'b'", "x'61'", "''"]);
  const col = () => pick(["a", "b", "c", "id"]);
  const term = (): string =>
    pick([col, value, () => `${col()} + ${value()}`, () => `coalesce(${col()}, ${value()})`, () => `length(${col()})`, () => `typeof(${col()})`])();
  const cond = (depth = 0): string =>
    pick([
      () => `${term()} ${pick(["<", ">", "=", "<>", "<=", ">=", "IS", "IS NOT"])} ${term()}`,
      () => `${col()} ${pick(["IN", "NOT IN"])} (${value()}, ${value()}, ${value()})`,
      () => `${col()} BETWEEN ${value()} AND ${value()}`,
      () => `${col()} IS ${pick(["", "NOT "])}NULL`,
      () => (depth > 1 ? term() : `(${cond(depth + 1)}) ${pick(["AND", "OR", "OR"])} (${cond(depth + 1)})`),
      () => (depth > 1 ? term() : `NOT (${cond(depth + 1)})`),
    ])();
  const type = () => pick(["", "INT", "TEXT", "REAL", "NUMERIC", "TEXT COLLATE NOCASE"]);
  const colDef = (name: string) =>
    `${name} ${type()}${rng.int(0, 3) ? "" : " NOT NULL"}${rng.int(0, 3) ? "" : " UNIQUE"}${rng.int(0, 1) ? "" : ` CHECK (${cond()})`}`;
  const checks = Array.from({ length: rng.int(1, 2) }, (_, i) => `${rng.int(0, 1) ? `CONSTRAINT k${i} ` : ""}CHECK (${cond()})`);
  const id = pick(["id INTEGER PRIMARY KEY", "id INT", "id INT PRIMARY KEY"]);
  const out = [`CREATE TABLE t (${[id, ...["a", "b", "c"].map(colDef), ...checks].join(", ")})`];
  const or = () => pick(["", "", "OR IGNORE ", "OR REPLACE "]);
  const row = () => `(${rng.int(1, 6)}, ${value()}, ${value()}, ${value()})`;
  for (let i = 0; i < 25; i++)
    out.push(
      pick([
        () => `INSERT ${or()}INTO t VALUES ${Array.from({ length: rng.int(1, 3) }, row).join(", ")}`,
        () => `INSERT ${or()}INTO t VALUES ${row()}`,
        () => `INSERT INTO t VALUES ${row()} ON CONFLICT DO ${pick(["NOTHING", `UPDATE SET ${pick(["a", "b", "c"])} = ${pick(["excluded.a", value()])}`])}`,
        () => `UPDATE ${or()}t SET ${pick(["a", "b", "c"])} = ${term()} WHERE id = ${rng.int(1, 6)}`,
        () => `DELETE FROM t WHERE id = ${rng.int(1, 6)}`,
      ])(),
    );
  out.push("SELECT * FROM t");
  return out;
}
