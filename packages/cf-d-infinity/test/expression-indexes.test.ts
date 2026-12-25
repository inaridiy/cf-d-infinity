// 式索引 (`CREATE [UNIQUE] INDEX ... ON t (lower(email))`) の検証。
//
// - 一意性・UPSERT・誤りの文言・PRAGMA が SQLite と一致し、表の置き方・取引の内外で変わらない
// - 取引の外の作成は、書込を止めない段階的な作成 (Q4/Q5) のまま、並行する書込と食い違わない
// - 問い合わせに同じ式が書かれていれば索引で引き、読む行が表の大きさに依らない
// - 索引を使っても使わなくても、答えは同じ

import { afterEach, describe, expect, it } from "vitest";
import { ConstraintError, SqlError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { sleep } from "../src/runtime";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { expectSameEverywhere } from "./oracle/placement-diff";
import { randomWrite, rowExprGen, seedRange } from "./oracle/random-row-exprs";
import { SqliteOracle, compareStrictResults } from "./oracle/sqlite-oracle";
import { publicIndexExact, strayEntries } from "./sim/ddl-oracles";
import { cluster, retry, worker } from "./sim/ddl-workload";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";
import { SeededRng } from "./sim/virtual-runtime";

const open: { close(): void }[] = [];
afterEach(() => {
  while (open.length) open.pop()!.close();
});
const own = <T extends { close(): void }>(x: T): T => (open.push(x), x);

describe("式索引", () => {
  it("一意性を、列と式を混ぜた索引・COLLATE・DESC・WHERE 付きでも課す", async () => {
    const outcomes = await expectSameEverywhere([
      "CREATE TABLE u (id INTEGER PRIMARY KEY, email TEXT, a INT, b TEXT, doc TEXT)",
      "INSERT INTO u VALUES (1, 'A@x', 1, NULL, '{\"k\":1}'), (2, 'b@x', 1, 'q', '{\"k\":2}')",
      "CREATE UNIQUE INDEX u_email ON u (lower(email))",
      "CREATE UNIQUE INDEX u_ab ON u (a, coalesce(b, ''))",
      "CREATE UNIQUE INDEX u_doc ON u (json_extract(doc, '$.k') DESC) WHERE a > 0",
      "INSERT INTO u VALUES (3, 'a@X', 2, NULL, '{\"k\":3}')",
      "INSERT INTO u VALUES (3, 'c@x', 1, NULL, '{\"k\":3}')",
      "INSERT INTO u VALUES (3, 'c@x', 1, '', '{\"k\":3}')",
      "INSERT INTO u VALUES (3, 'c@x', 2, NULL, '{\"k\":2}')",
      "INSERT INTO u VALUES (3, 'c@x', -2, NULL, '{\"k\":2}')",
      // NULL になる式は重なってよい
      "INSERT INTO u VALUES (4, NULL, 4, NULL, '{}'), (5, NULL, 5, NULL, '{}')",
      "UPDATE u SET email = 'B@X' WHERE id = 1",
      "UPDATE u SET email = 'a@X' WHERE id = 1",
      "UPDATE u SET a = 2 WHERE id = 3",
      "UPDATE OR IGNORE u SET email = 'z' WHERE id = 1", "UPDATE OR IGNORE u SET email = 'Z' WHERE id IN (1, 4)",
      "UPDATE OR REPLACE u SET a = 1, b = 'q' WHERE id = 5",
      "INSERT OR IGNORE INTO u VALUES (6, 'Z', 6, NULL, '{}'), (7, 'y', 7, NULL, '{}')",
      "INSERT OR REPLACE INTO u VALUES (8, 'Y', 8, NULL, '{}')",
      "DELETE FROM u WHERE id = 8",
      "INSERT INTO u VALUES (9, 'Y', 8, NULL, '{}')",
      "SELECT * FROM u ORDER BY id",
      "CREATE UNIQUE INDEX dup ON u (typeof(id))",
      "CREATE UNIQUE INDEX \"it's\" ON u (id % 100)", "INSERT INTO u VALUES (109, 'n', 109, NULL, '{}')",
      "PRAGMA index_info(u_ab)", "PRAGMA index_list(u)",
      "DROP INDEX u_email", "INSERT INTO u VALUES (10, 'y', 10, NULL, '{}')",
      "SELECT * FROM u ORDER BY id",
    ]);
    expect(outcomes.filter((o) => "error" in o && o.error.includes("index 'u_")).length).toBeGreaterThan(5);
  });

  it("UPSERT は、式で書いた対象を索引に当てる", async () => {
    await expectSameEverywhere([
      "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT)",
      "CREATE UNIQUE INDEX i ON t (lower(a))",
      "CREATE UNIQUE INDEX j ON t (lower(b) COLLATE NOCASE, id + 0)",
      "INSERT INTO t VALUES (1, 'A', '1')",
      "INSERT INTO t VALUES (2, 'a', '2') ON CONFLICT (lower(a)) DO UPDATE SET b = excluded.b",
      "INSERT INTO t VALUES (2, 'a', '3') ON CONFLICT ((LOWER(a))) DO UPDATE SET b = excluded.b",
      "INSERT INTO t VALUES (2, 'a', '4') ON CONFLICT (lower(t.a)) DO UPDATE SET b = excluded.b",
      "INSERT INTO t VALUES (2, 'a', '5') ON CONFLICT (lower(a) COLLATE BINARY) DO UPDATE SET b = excluded.b",
      "INSERT INTO t VALUES (2, 'a', '6') ON CONFLICT (lower(a) COLLATE NOCASE) DO UPDATE SET b = excluded.b",
      "INSERT INTO t VALUES (2, 'a', '6') ON CONFLICT (upper(a)) DO NOTHING",
      "INSERT INTO t VALUES (2, 'a', '6') ON CONFLICT (a) DO NOTHING",
      "INSERT INTO t VALUES (2, 'a', '6') ON CONFLICT (lower(a), id) DO NOTHING",
      "INSERT INTO t VALUES (2, 'a', '6') ON CONFLICT (lower(nosuch)) DO NOTHING",
      "INSERT INTO t VALUES (2, 'a', '6') ON CONFLICT (lower(a)) DO NOTHING",
      "INSERT INTO t VALUES (2, 'q', '6'), (3, 'Q', '7'), (4, 'r', '8') ON CONFLICT (lower(a)) DO UPDATE SET b = b || excluded.b",
      "INSERT INTO t VALUES (2, 'zz', '67') ON CONFLICT (id + 0, lower(b)) DO NOTHING",
      "SELECT * FROM t ORDER BY id",
    ]);
  });

  it("書けない式を、SQLite と同じ文言で断る", async () => {
    await expectSameEverywhere([
      "CREATE TABLE t (a, b)",
      ...["(SELECT 1)", "a IN (SELECT 1)", "a IN t", "?1", "count(a)", "row_number() OVER ()", "random()", "sqlite_version()", "current_date",
        "t.a", "lower(t.a)", "rowid", "rowid + 1", "nosuch(a)", "nosuch + 1", "'zz'", "length(a, a)"].map((e) => `CREATE INDEX i ON t (${e})`),
      "CREATE TABLE p (x, UNIQUE (lower(x)))", "CREATE TABLE p (x, PRIMARY KEY (lower(x)))", "CREATE TABLE p (x, UNIQUE (p.x))",
      "CREATE INDEX c1 ON t (1)", "CREATE INDEX c2 ON t ('a')", "CREATE INDEX c3 ON t ((a) COLLATE nocase)", "CREATE INDEX c4 ON t (true)",
      "PRAGMA index_info(c1)", "PRAGMA index_info(c2)", "PRAGMA index_info(c3)", "PRAGMA index_info(c4)",
      "INSERT INTO t VALUES (1, 2)", "SELECT * FROM t WHERE a = 1",
    ]);
  });

  it("式の評価の誤りは、行を書く文と、索引を作る文の誤りになる", async () => {
    await expectSameEverywhere([
      "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT)",
      "CREATE INDEX i ON t (json_extract(a, '$.x'))",
      "INSERT INTO t VALUES (1, '{')", "INSERT OR IGNORE INTO t VALUES (1, '{')",
      "INSERT INTO t VALUES (1, '{\"x\":1}')", "UPDATE t SET a = '['", "SELECT * FROM t",
      "DROP INDEX i", "INSERT INTO t VALUES (2, '{')",
      "CREATE INDEX i ON t (json_extract(a, '$.x'))",
      "UPDATE t SET a = '{\"x\":2}' WHERE id = 2",
      "CREATE INDEX i ON t (json_extract(a, '$.x'))",
      "SELECT id FROM t WHERE json_extract(a, '$.x') = 2",
      "DROP INDEX i", "CREATE INDEX d ON t (date(a))", "INSERT INTO t VALUES (3, 'now')",
    ]);
  });

  it("主キーが式に入る表・WITHOUT ROWID・TOAST に出る大きな値でも同じ", async () => {
    const big = "y".repeat(90_000);
    await expectSameEverywhere([
      "CREATE TABLE h (a INT)", "CREATE UNIQUE INDEX h1 ON h (a % 3)", "INSERT INTO h VALUES (1), (2)", "INSERT INTO h VALUES (4)",
      "INSERT OR REPLACE INTO h VALUES (5)", "SELECT a FROM h ORDER BY a",
      "CREATE TABLE w (k TEXT, v INT, PRIMARY KEY (k)) WITHOUT ROWID", "CREATE UNIQUE INDEX w1 ON w (upper(k), v)",
      "INSERT INTO w VALUES ('a', 1), ('A', 2)", "INSERT INTO w VALUES ('A', 1) ON CONFLICT (k) DO UPDATE SET v = 1", "SELECT * FROM w ORDER BY k",
      "CREATE TABLE d (id INTEGER PRIMARY KEY, body TEXT, n INT)",
      `INSERT INTO d VALUES (1, '{"k":"p","t":"${big}"}', 0), (2, '{"k":"q","t":"${big}"}', 0)`,
      "CREATE UNIQUE INDEX d1 ON d (json_extract(body, '$.k'))", "CREATE INDEX d2 ON d (length(body))",
      `INSERT INTO d VALUES (3, '{"k":"q","t":"${big}"}', 0)`,
      "UPDATE d SET n = n + 1", "UPDATE d SET id = id + 10",
      "SELECT id, n FROM d WHERE json_extract(body, '$.k') = 'q'", "SELECT id FROM d WHERE length(body) > 90000 ORDER BY id",
      "DELETE FROM d WHERE id = 11", `INSERT INTO d VALUES (1, '{"k":"p"}', 0)`, "SELECT id, n, length(body) FROM d ORDER BY id",
    ]);
  });

  it("乱択の表・索引・書込・問い合わせで SQLite と一致する", async () => {
    for (const seed of seedRange(process.env.INDEX_SEEDS, 15)) {
      const rng = new SeededRng(seed);
      const cols = ["a", "b", "c"];
      const g = rowExprGen(rng, cols);
      const id = g.pick(["id INTEGER PRIMARY KEY", "id INT UNIQUE", "id INT PRIMARY KEY"]);
      const keys = Array.from({ length: 3 }, () => g.computed());
      const index = (i: number) => {
        const parts = [keys[i]!, ...(rng.int(0, 2) ? [g.pick([...cols, keys[(i + 1) % 3]!])] : [])];
        if (rng.int(0, 4) === 0) parts.reverse();
        const list = parts.map((p) => `${p}${g.pick(["", "", " COLLATE NOCASE"])}${g.pick(["", " DESC"])}`);
        return `CREATE ${rng.int(0, 3) ? "" : "UNIQUE "}INDEX i${i} ON t (${list.join(", ")})`;
      };
      const query = () => {
        const key = g.pick(keys);
        const cond = g.pick([
          () => `${key} ${g.pick(["=", "<", ">=", "IS", "="])} ${g.value()}`,
          () => `${key} IN (${g.value()}, ${g.value()})`,
          () => `${key} BETWEEN ${g.value()} AND ${g.value()}`,
          () => `${key} = ${g.value()} COLLATE NOCASE`,
          () => `${key} IS NULL`,
          () => `${g.value()} > ${key}`,
        ])();
        return g.pick([
          () => `SELECT * FROM t WHERE ${cond}`,
          () => `SELECT * FROM t WHERE ${cond} AND ${g.cond()}`,
          () => `SELECT x.id, y.id FROM t x JOIN t y ON ${key.replace(/\b([abc])\b/g, "x.$1")} = ${key.replace(/\b([abc])\b/g, "y.$1")} WHERE x.id < 3`,
          () => `SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t y WHERE ${key.replace(/\b([abc])\b/g, "y.$1")} = t.a)`,
        ])();
      };
      const script = [
        `CREATE TABLE t (${[id, ...cols.map((c) => `${c} ${g.type()}`)].join(", ")})`,
        index(0),
        ...Array.from({ length: 10 }, () => randomWrite(rng, g, cols)),
        index(1), index(2),
        ...Array.from({ length: 30 }, () => (rng.int(0, 3) ? query() : randomWrite(rng, g, cols))),
      ];
      await expectSameEverywhere(script, { seed });
    }
  });

  it("同じ式の条件は索引で引き、読む行と往復が表の大きさに依らない", async () => {
    const cost = async (rows: number) => {
      const probe = new StorageProbe();
      const c = own(new SimCluster<V2CoprocessorPlan>({ seed: 5, regions: 1, coprocessorRunner: runV2Coprocessor, storageProbe: probe }));
      const e = new SqlEngine(c.client);
      const oracle = own(new SqliteOracle());
      const both = async (sql: string) => (oracle.run(sql), c.run(e.run(sql)));
      await both("CREATE TABLE u (id INTEGER PRIMARY KEY, email TEXT, team INT, doc TEXT)");
      await both("CREATE TABLE q (id INTEGER PRIMARY KEY, mail TEXT)");
      await both("CREATE UNIQUE INDEX u_email ON u (lower(email))");
      await both("CREATE INDEX u_doc ON u (team, json_extract(doc, '$.k'))");
      for (let at = 0; at < rows; at += 200)
        await both(`INSERT INTO u VALUES ${Array.from({ length: 200 }, (_, i) => `(${at + i}, 'User${at + i}@X', ${(at + i) % 7}, '{"k":${at + i}}')`).join(", ")}`);
      await both("INSERT INTO q VALUES (1, 'USER7@x'), (2, 'user9@x')");
      const out: Record<string, { read: number; rpcs: number }> = {};
      for (const sql of [
        "SELECT id FROM u WHERE lower(email) = 'user7@x'",
        "SELECT id FROM u WHERE lower(u.email) IN ('user7@x', 'user8@x', 'none')",
        "SELECT id FROM u WHERE team = 3 AND json_extract(doc, '$.k') BETWEEN 10 AND 30",
        "SELECT u.id FROM q JOIN u ON lower(u.email) = lower(q.mail) WHERE q.id IN (1, 2)",
        "SELECT q.id, (SELECT u.id FROM u WHERE lower(u.email) = lower(q.mail)) FROM q",
        "UPDATE u SET team = team WHERE lower(email) = 'user7@x' RETURNING id",
      ]) {
        const want = oracle.run(sql);
        await c.run(e.run(sql));
        probe.reset();
        const before = [...c.regionRpcCounts.values()].reduce((a, b) => a + b, 0);
        const got = await c.run(e.run(sql));
        out[sql] = {
          read: probe.accesses.reduce((n, a) => n + a.rows.length, 0),
          rpcs: [...c.regionRpcCounts.values()].reduce((a, b) => a + b, 0) - before,
        };
        const cmp = compareStrictResults(want, got, { sortMode: "rowsort" });
        expect(cmp.ok, `${sql}: ${cmp.diff}`).toBe(true);
        expect(want.rows.length, sql).toBeGreaterThan(0);
      }
      return out;
    };
    const [small, large] = [await cost(400), await cost(2000)];
    if (process.env.STATS) console.log(JSON.stringify(large, null, 1));
    for (const [sql, { read, rpcs }] of Object.entries(large)) {
      expect(read, sql).toBeLessThanOrEqual(25);
      expect(read, sql).toBeLessThanOrEqual(small[sql]!.read + 2);
      expect(rpcs, sql).toBeLessThanOrEqual(small[sql]!.rpcs);
    }
  });

  // 生成列の索引も、行から計算した値をキーに持つ点で同じなので、ここで一緒に確かめる。
  it.each([["式", "", "lower(a)"], ["生成列", ", k TEXT AS (lower(a))", "k"]])("書込を止めずに作っても、並行する書込と食い違わない (%s)", async (_, column, key) => {
    for (let seed = 1; seed <= 12; seed++) {
      for (const unique of [false, true]) {
        const { c, watch } = cluster({ seed, splitTables: [1], maxDelayMs: 4 });
        own(c);
        const rng = new SeededRng(seed);
        const setup = worker(c);
        await c.run(setup.run(`CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, n INT${column})`));
        await c.run(setup.run(`INSERT INTO t VALUES ${Array.from({ length: 40 }, (_, i) => `(${i}, 'K${i}', 0)`).join(", ")}`));
        const done = { ddl: false };
        const writer = async (w: number) => {
          const e = worker(c);
          for (let k = 0; !done.ddl || k < 10; k++) {
            const id = rng.int(0, 60);
            const sql = rng.pick([
              `INSERT INTO t VALUES (${id}, '${rng.pick(["k", "K"])}${id}', 0) ON CONFLICT DO UPDATE SET n = n + 1`,
              `UPDATE t SET a = upper(a), n = n + 1 WHERE id = ${id}`,
              `DELETE FROM t WHERE id = ${id}`,
              `UPDATE t SET a = '${rng.pick(["k", "K"])}${100 * w + k}' WHERE id = ${id}`,
            ]);
            await retry(c, rng, () => e.run(sql)).catch((err) => {
              if (!(unique && err instanceof ConstraintError)) throw err;
            });
          }
        };
        const build = async () => {
          await sleep(c.rt, rng.int(0, 10));
          await worker(c).run(`CREATE ${unique ? "UNIQUE " : ""}INDEX ix ON t (${key})`).finally(() => (done.ddl = true));
        };
        await c.run(Promise.all([build(), writer(1), writer(2)]));
        expect(watch.violations, `seed ${seed}`).toEqual([]);
        expect(publicIndexExact(c, "t", "ix"), `seed ${seed} unique=${unique}`).toBe(true);
        await c.run(setup.run("DROP INDEX ix"));
        expect(strayEntries(c)).toBe(0);
      }
    }
  });

  it("式を評価できない行があれば作成は失敗し、作成の間もその行の他の列は更新でき、跡を残さない", async () => {
    let updatedWhileBuilding = 0;
    let refusedMoves = 0;
    for (let seed = 1; seed <= 10; seed++) {
      for (const unique of [false, true]) {
        const { c } = cluster({ seed, splitTables: [1], maxDelayMs: 4 });
        own(c);
        const e = worker(c);
        await c.run(e.run("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, n INT)"));
        await c.run(e.run(`INSERT INTO t VALUES ${Array.from({ length: 30 }, (_, i) => `(${i}, '${i === 17 ? "{" : `{"x":${i}}`}', 0)`).join(", ")}`));
        const done = { ddl: false };
        const build = worker(c).run(`CREATE ${unique ? "UNIQUE " : ""}INDEX ix ON t (json_extract(a, '$.x'))`).then(
          () => expect.fail("作れてはならない"),
          (err: unknown) => {
            expect(err).toBeInstanceOf(SqlError);
            expect((err as Error).message).toBe("malformed JSON");
          },
        ).finally(() => (done.ddl = true));
        const rng = new SeededRng(seed);
        const update = async () => {
          const w = worker(c);
          for (let k = 0; !done.ddl; k++) {
            await retry(c, rng, () => w.run("UPDATE t SET n = n + 1 WHERE a = '{'"));
            if (!done.ddl && c.meta.activeOnlineDdl()) updatedWhileBuilding++;
            // 作成の途中で主キーを動かすと、走査が読み終えた側へ逃げ得る。それは断る (公開前に書き始める版より前なら通る)。
            await retry(c, rng, () => w.run(`UPDATE t SET id = ${100 + k} WHERE a = '{'`)).catch((e: Error) => {
              expect(e.message).toBe("malformed JSON");
              refusedMoves++;
            });
          }
        };
        await c.run(Promise.all([build, update()]));
        expect(c.meta.getCatalog().tablesByFoldedName.get("t")!.indexes).toEqual([]);
        expect(strayEntries(c)).toBe(0);
      }
    }
    expect(updatedWhileBuilding).toBeGreaterThan(20);
    expect(refusedMoves).toBeGreaterThan(20);
  });
});

