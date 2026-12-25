// 列と表の制約の ON CONFLICT 句 (ABORT・IGNORE・REPLACE) の検証: どの制約が先に効き、どの行が残るかが SQLite と一致すること。
// 表の置き方・取引の内外で変わらないこと。FAIL と ROLLBACK は形で断る。

import { describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { expectSameEverywhere } from "./oracle/placement-diff";
import { randomWrite, rowExprGen, seedRange } from "./oracle/random-row-exprs";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";
import { SeededRng } from "./sim/virtual-runtime";

const ACTIONS = ["ABORT", "IGNORE", "REPLACE"] as const;

describe("制約の ON CONFLICT 句", () => {
  it.each(ACTIONS)("UNIQUE ON CONFLICT %s。文の OR 句と UPSERT の句が勝つ", async (action) => {
    await expectSameEverywhere([
      `CREATE TABLE t (id INTEGER PRIMARY KEY, u INT UNIQUE ON CONFLICT ${action}, n INT)`,
      "INSERT INTO t VALUES (1, 1, 1), (2, 2, 2)", "INSERT INTO t VALUES (3, 3, 3), (4, 1, 4), (5, 5, 5)", "SELECT * FROM t ORDER BY id",
      "INSERT OR IGNORE INTO t VALUES (6, 1, 6)", "INSERT OR REPLACE INTO t VALUES (6, 2, 6)", "INSERT OR ABORT INTO t VALUES (7, 2, 7)", "SELECT * FROM t ORDER BY id",
      "UPDATE t SET u = 2 WHERE id = 1", "UPDATE t SET u = 2 WHERE id = 4", "UPDATE OR ABORT t SET u = 2 WHERE id = 5", "UPDATE OR IGNORE t SET u = 2 WHERE id = 5", "SELECT * FROM t ORDER BY id",
      "INSERT INTO t VALUES (9, 2, 9) ON CONFLICT (u) DO UPDATE SET n = 99", "INSERT INTO t VALUES (9, 2, 9) ON CONFLICT DO NOTHING", "SELECT * FROM t ORDER BY id",
      // DO UPDATE の中では、制約の句も文の OR 句も効かず、誤りになる
      "INSERT INTO t VALUES (20, 20, 20)", "INSERT INTO t VALUES (20, 77, 9) ON CONFLICT (id) DO UPDATE SET u = 2", "INSERT OR REPLACE INTO t VALUES (20, 77, 9) ON CONFLICT (id) DO UPDATE SET u = 2",
      "INSERT OR IGNORE INTO t VALUES (20, 77, 9) ON CONFLICT (id) DO UPDATE SET u = 2", "INSERT INTO t VALUES (20, 2, 9) ON CONFLICT (id) DO NOTHING", "INSERT INTO t VALUES (21, 2, 9) ON CONFLICT (id) DO NOTHING",
      "SELECT * FROM t ORDER BY id",
    ]);
  });

  it("飛ばした行は、自動の rowid を使わない", async () => {
    await expectSameEverywhere([
      "CREATE TABLE t (id INTEGER PRIMARY KEY, a INT NOT NULL ON CONFLICT IGNORE, u INT UNIQUE ON CONFLICT IGNORE)", "INSERT INTO t (a, u) VALUES (NULL, 1), (1, 1), (2, 1), (3, 3)", "SELECT * FROM t ORDER BY id",
      "CREATE TABLE n (a INT NOT NULL ON CONFLICT IGNORE)", "INSERT INTO n VALUES (NULL), (1), (NULL), (2)", "SELECT rowid, a FROM n ORDER BY 1",
    ]);
  });

  it("DO UPDATE が別の一意制約を破れば、文が OR IGNORE や OR REPLACE でも誤りになる", async () => {
    await expectSameEverywhere([
      "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT UNIQUE, b TEXT UNIQUE, c INTEGER)", "INSERT INTO t VALUES (1, 'a1', 'b1', 1), (2, 'a2', 'b2', 2)",
      ...["", "OR IGNORE ", "OR REPLACE "].map((or) => `INSERT ${or}INTO t (a, b, c) VALUES ('a1', 'zz', 9) ON CONFLICT (a) DO UPDATE SET b = 'b2'`), "SELECT * FROM t ORDER BY id",
    ]);
  });

  it.each(ACTIONS)("NOT NULL ON CONFLICT %s。REPLACE は DEFAULT を入れ、DEFAULT がなければ誤り", async (action) => {
    await expectSameEverywhere([
      `CREATE TABLE t (id INTEGER PRIMARY KEY, a INT NOT NULL ON CONFLICT ${action} DEFAULT 5, b INT NOT NULL ON CONFLICT ${action}, c INT CHECK (c IS NOT a))`,
      "INSERT INTO t VALUES (1, NULL, 1, 1)", "INSERT INTO t VALUES (2, 1, NULL, 2)", "INSERT INTO t VALUES (3, 3, 3, 4), (4, NULL, NULL, 3)", "INSERT INTO t VALUES (5, NULL, 1, 5)",
      "SELECT * FROM t ORDER BY id", "UPDATE t SET a = NULL WHERE id = 3", "UPDATE t SET b = NULL WHERE id = 3",
      "INSERT INTO t VALUES (10, 1, 1, 9)", "INSERT INTO t VALUES (10, 9, 9, 8) ON CONFLICT (id) DO UPDATE SET a = NULL", "SELECT * FROM t ORDER BY id",
      "INSERT OR IGNORE INTO t VALUES (9, NULL, 1, 1)", "INSERT OR ABORT INTO t VALUES (9, NULL, 1, 1)", "INSERT OR REPLACE INTO t VALUES (9, NULL, 1, 1)", "INSERT OR REPLACE INTO t VALUES (9, 1, NULL, 2)",
      "UPDATE OR REPLACE t SET a = NULL WHERE id = 10", "UPDATE OR REPLACE t SET b = NULL WHERE id = 10", "SELECT * FROM t ORDER BY id",
      "INSERT INTO t VALUES (NULL, 7, 7, 1)", "SELECT a, b, c FROM t WHERE a = 7",
    ]);
  });

  it.each(ACTIONS)("PRIMARY KEY ON CONFLICT %s: INTEGER PRIMARY KEY・WITHOUT ROWID・索引になる主キー", async (action) => {
    await expectSameEverywhere([
      `CREATE TABLE t (id INTEGER PRIMARY KEY ON CONFLICT ${action}, u INT UNIQUE)`, "INSERT INTO t VALUES (1, 1), (2, 2)", "INSERT INTO t VALUES (3, 3), (1, 9), (4, 4)",
      "SELECT * FROM t ORDER BY id", "INSERT INTO t VALUES (2, 1)", "INSERT INTO t VALUES (1, 2)", "SELECT * FROM t ORDER BY id", "UPDATE t SET id = 2 WHERE id = 1", "SELECT * FROM t ORDER BY id",
      `CREATE TABLE w (a INT, b INT, u INT UNIQUE, PRIMARY KEY (a) ON CONFLICT ${action}) WITHOUT ROWID`, "INSERT INTO w VALUES (1, 1, 1), (2, 2, 2)",
      "INSERT INTO w VALUES (3, 3, 3), (1, 9, 9), (4, 4, 4)", "INSERT INTO w VALUES (1, 5, 2)", "INSERT INTO w (a, b) VALUES (2, 7)", "UPDATE w SET a = 2 WHERE a = 1", "SELECT * FROM w ORDER BY a",
      `CREATE TABLE x (a TEXT PRIMARY KEY ON CONFLICT ${action}, b)`, "INSERT INTO x VALUES ('a', 1), ('a', 2), ('b', 1)", "UPDATE x SET a = 'b' WHERE a = 'a'", "SELECT * FROM x ORDER BY a",
      `CREATE TABLE y (id INTEGER PRIMARY KEY ON CONFLICT ${action}, u INT UNIQUE ON CONFLICT IGNORE, v INT UNIQUE ON CONFLICT REPLACE)`, "INSERT INTO y VALUES (1, 1, 1), (2, 2, 2), (3, 3, 3)",
      "INSERT INTO y VALUES (1, 2, 5)", "INSERT INTO y VALUES (1, 5, 2)", "INSERT INTO y VALUES (4, 6, 3)", "SELECT * FROM y ORDER BY id",
    ]);
  });

  it("REPLACE の制約は、宣言の位置に依らず最後に検査する", async () => {
    await expectSameEverywhere([
      "CREATE TABLE t (id INTEGER PRIMARY KEY, a INT UNIQUE ON CONFLICT REPLACE, b INT UNIQUE, c INT UNIQUE ON CONFLICT IGNORE, d INT UNIQUE ON CONFLICT REPLACE)",
      "INSERT INTO t VALUES (1, 1, 1, 1, 1), (2, 2, 2, 2, 2), (3, 3, 3, 3, 3)",
      "INSERT INTO t VALUES (4, 1, 2, 4, 4)", "INSERT INTO t VALUES (4, 1, 4, 2, 4)", "INSERT INTO t VALUES (4, 1, 2, 3, 4)", "INSERT INTO t VALUES (3, 1, 4, 4, 4)", "SELECT * FROM t ORDER BY id",
      "INSERT INTO t VALUES (4, 1, 4, 4, 2)", "SELECT * FROM t ORDER BY id", "PRAGMA index_list(t)",
      "INSERT INTO t VALUES (5, 4, 3, 6, 6) ON CONFLICT (a) DO UPDATE SET d = d + 100", "INSERT INTO t VALUES (5, 4, 3, 6, 6) ON CONFLICT (b) DO NOTHING", "SELECT * FROM t ORDER BY id",
      "CREATE UNIQUE INDEX late ON t (c, d)", "PRAGMA index_list(t)", "INSERT OR REPLACE INTO t VALUES (3, 4, 9, 9, 9)", "SELECT * FROM t ORDER BY id",
      "CREATE TABLE w (k TEXT, n INT UNIQUE ON CONFLICT REPLACE, m INT UNIQUE, PRIMARY KEY (k) ON CONFLICT REPLACE) WITHOUT ROWID", "PRAGMA index_list(w)",
      "INSERT INTO w VALUES ('a', 1, 1), ('b', 2, 2), ('c', 3, 3)", "INSERT INTO w VALUES ('a', 2, 3)", "INSERT INTO w VALUES ('a', 2, 4)", "SELECT * FROM w ORDER BY k",
    ]);
  });

  it("同じ列の UNIQUE を 2 度書けば 1 つになり、句は書いた方が勝つ。違う句は断る", async () => {
    await expectSameEverywhere([
      "CREATE TABLE a (a INT UNIQUE ON CONFLICT REPLACE, UNIQUE (a) ON CONFLICT IGNORE)", "CREATE TABLE a (a INT PRIMARY KEY ON CONFLICT IGNORE, UNIQUE (a) ON CONFLICT REPLACE)",
      "CREATE TABLE a (x INT UNIQUE, y INT, UNIQUE (x) ON CONFLICT IGNORE, UNIQUE (y, x), UNIQUE (y, x DESC), UNIQUE (x, y))", "INSERT INTO a VALUES (1, 1), (1, 2), (2, 1)", "SELECT * FROM a ORDER BY x", "PRAGMA index_list(a)",
      "CREATE TABLE b (x TEXT PRIMARY KEY, UNIQUE (x), UNIQUE (x COLLATE NOCASE) ON CONFLICT REPLACE)", "INSERT INTO b VALUES ('a'), ('A')", "SELECT * FROM b", "PRAGMA index_list(b)",
      "CREATE TABLE c (x TEXT, y INT, UNIQUE (x) ON CONFLICT REPLACE, PRIMARY KEY (x), UNIQUE (y)) WITHOUT ROWID", "INSERT INTO c VALUES ('a', 1), ('a', 2)", "SELECT * FROM c", "PRAGMA index_list(c)",
      "CREATE TABLE d (a INT, CHECK (a > 0) ON CONFLICT IGNORE)", "INSERT INTO d VALUES (0)", "INSERT OR IGNORE INTO d VALUES (0)",
    ]);
  });

  it("生成列・ADD COLUMN・時刻の DEFAULT でも同じ", async () => {
    await expectSameEverywhere([
      "CREATE TABLE g (id INTEGER PRIMARY KEY, a INT, b INT AS (a % 2) UNIQUE ON CONFLICT REPLACE, c INT AS (a) NOT NULL ON CONFLICT IGNORE, d INT AS (nullif(a, 7)) NOT NULL ON CONFLICT REPLACE)",
      "INSERT INTO g VALUES (1, 1), (2, 3), (3, NULL), (4, 4)", "INSERT INTO g VALUES (5, 7)", "SELECT * FROM g ORDER BY id",
      "CREATE TABLE t (id INTEGER PRIMARY KEY)", "INSERT INTO t VALUES (1)", "ALTER TABLE t ADD COLUMN b INT NOT NULL ON CONFLICT REPLACE DEFAULT 5", "INSERT INTO t VALUES (2, NULL)", "UPDATE t SET b = NULL",
      "SELECT * FROM t ORDER BY id",
      "CREATE TABLE d (a TEXT NOT NULL ON CONFLICT REPLACE DEFAULT CURRENT_DATE, b INT NOT NULL ON CONFLICT REPLACE DEFAULT (1 + 1), k INT CHECK (b = 2), g AS (b * 10) NOT NULL)",
      "INSERT INTO d VALUES (NULL, NULL, 1)", "UPDATE d SET a = NULL, b = NULL", "SELECT typeof(a), length(a), b, g FROM d",
    ]);
  });

  it("FAIL と ROLLBACK は、書いた所に依らず形で断る", async () => {
    await expectSameEverywhere(["CREATE TABLE t (id INTEGER PRIMARY KEY)"], {
      refused: ["FAIL", "ROLLBACK"].flatMap((a) => [
        `CREATE TABLE x (a INT UNIQUE ON CONFLICT ${a})`, `CREATE TABLE x (a INT NOT NULL ON CONFLICT ${a})`, `CREATE TABLE x (a INT PRIMARY KEY ON CONFLICT ${a})`,
        `CREATE TABLE x (a INT, UNIQUE (a) ON CONFLICT ${a})`, `CREATE TABLE x (a INT, PRIMARY KEY (a) ON CONFLICT ${a})`, `ALTER TABLE t ADD COLUMN b INT NOT NULL ON CONFLICT ${a} DEFAULT 1`,
        `INSERT OR ${a} INTO t VALUES (1)`,
      ]),
    });
  });

  it.each(["IGNORE", "REPLACE"])("制約の %s は、文の OR 句と同じ行数と RPC で済む", async (action) => {
    const cost = async (clause: string, or: string) => {
      const probe = new StorageProbe();
      const c = new SimCluster<V2CoprocessorPlan>({ seed: 5, regions: 4, coprocessorRunner: runV2Coprocessor, storageProbe: probe });
      try {
        const run = (sql: string) => c.run(new SqlEngine(c.client).run(sql));
        const rows = (from: number, u: number) => Array.from({ length: 100 }, (_, i) => `(${from + i}, ${u + i}, 'x')`).join(", ");
        await run(`CREATE TABLE t (id INTEGER PRIMARY KEY, u INT UNIQUE${clause}, v TEXT)`);
        await run(`INSERT INTO t VALUES ${rows(0, 0)}`);
        probe.reset();
        const rpcs = () => [...c.regionRpcCounts.values()].reduce((a, b) => a + b, 0);
        const before = rpcs();
        await run(`INSERT ${or} INTO t VALUES ${rows(1000, 50)}`);
        return { read: probe.accesses.reduce((n, a) => n + a.rows.length, 0), rpcs: rpcs() - before };
      } finally {
        c.close();
      }
    };
    const [constraint, statement] = await Promise.all([cost(` ON CONFLICT ${action}`, ""), cost("", `OR ${action}`)]);
    if (process.env.STATS) console.log(action, JSON.stringify({ constraint, statement }));
    expect(constraint).toEqual(statement);
    expect(constraint.rpcs).toBeLessThan(40);
  });

  it("乱択の句と文で、SQLite と同じ行が残る", async () => {
    let ok = 0;
    const seeds = seedRange(process.env.CONFLICT_SEEDS, 15);
    for (const seed of seeds) {
      const rng = new SeededRng(seed * 104_729);
      const cols = ["a", "b", "c"];
      const g = rowExprGen(rng, cols);
      const on = () => g.pick(["", "", " ON CONFLICT ABORT", " ON CONFLICT IGNORE", " ON CONFLICT REPLACE", " ON CONFLICT REPLACE"]);
      // `DEFAULT NULL` は出さない。D∞ は DEFAULT なしと区別せず、2 つの列が NOT NULL を破る時に、誤りに出る列だけが変わる。
      const column = (c: string) =>
        `${c} ${g.type()}${g.pick(["", ` NOT NULL${on()}`])}${g.pick(["", ` DEFAULT ${g.pick(["0", "1", "'b'"])}`])}${g.pick(["", ` UNIQUE${on()}`, ` UNIQUE${on()}`])}`;
      const form = g.pick(["ipk", "pk", "without"] as const);
      const id = { ipk: `id INTEGER PRIMARY KEY${on()}`, pk: `id INT PRIMARY KEY${on()}`, without: `id INT PRIMARY KEY${on()}` }[form];
      const extra = g.pick(["", "", `, UNIQUE (${g.pick(cols)}, ${g.pick(["id", ...cols])})${on()}`, `, CHECK (${g.cond()})`]);
      const statements = [`CREATE TABLE t (${id}, ${cols.map(column).join(", ")}${extra})${form === "without" ? " WITHOUT ROWID" : ""}`];
      for (let i = 0; i < 30; i++) {
        const c = g.pick(cols);
        const row = () => `(${[rng.int(1, 7), ...cols.map(() => g.value())].join(", ")})`;
        statements.push(
          g.pick([
            () => randomWrite(rng, g, cols), () => randomWrite(rng, g, cols), () => `INSERT INTO t VALUES ${row()}`, () => `INSERT INTO t VALUES ${row()}, ${row()}, ${row()}`,
            () => `UPDATE t SET id = ${rng.int(1, 7)}, ${c} = ${g.value()} WHERE id = ${rng.int(1, 7)}`,
            () => `INSERT ${g.pick(["", "OR IGNORE ", "OR REPLACE "])}INTO t VALUES ${row()} ON CONFLICT (id) DO ${g.pick(["NOTHING", `UPDATE SET ${c} = ${g.value()}`])}`,
          ])(),
        );
        if (i % 6 === 5) statements.push("SELECT * FROM t ORDER BY id");
      }
      const outcomes = await expectSameEverywhere(statements, { seed });
      ok += outcomes.filter((o) => !("error" in o)).length;
    }
    expect(ok / seeds.length).toBeGreaterThan(12);
  });
});
