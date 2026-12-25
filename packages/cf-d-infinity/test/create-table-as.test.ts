// CREATE TABLE … AS SELECT の検証: 列の名前と型・sqlite_master の文面・行・rowid・接続の状態が SQLite と一致すること。
// 表と行は一緒に見えるか、どちらも見えないこと。Q9 (取引の中の DDL) の手順の上で、並行する書込・DDL・中止と組み合わせて確かめる。

import { afterEach, describe, expect, it } from "vitest";
import { ConflictError, ResourceLimitError } from "../src/errors";
import { SqlEngine } from "../src/exec/engine";
import { sleep } from "../src/runtime";
import { sqlInt, sqlText } from "../src/value";
import { expectSameEverywhere } from "./oracle/placement-diff";
import { rowExprGen, seedRange } from "./oracle/random-row-exprs";
import { SqliteOracle, compareStrictResults } from "./oracle/sqlite-oracle";
import { strayEntries } from "./sim/ddl-oracles";
import { cluster, json, worker, type Cluster } from "./sim/ddl-workload";
import { InMemTxnClient } from "./sim/inmem-txn";
import { SeededRng } from "./sim/virtual-runtime";

const SOURCE = [
  "CREATE TABLE s (id INTEGER PRIMARY KEY, a INT, b VARCHAR(10) COLLATE NOCASE NOT NULL DEFAULT 'q', c REAL, d BLOB, e, f DECIMAL(3,2), g BOOLEAN, h DATE, i AS (a+1), j ANY)",
  "INSERT INTO s (id,a,b,c,d,e,f,g,h,j) VALUES (5,1,'x',1.5,x'01',7,2,1,'2020',3), (9,2,'y',2,NULL,'t',2.5,0,NULL,NULL), (-3,NULL,'Z',-0.5,'t',1.0,'z',NULL,'2020-01-01','1')",
];
const definition = (name: string) => [
  `SELECT type, name, tbl_name, sql FROM sqlite_master WHERE name = '${name}'`, `SELECT * FROM pragma_table_info('${name}')`, `SELECT rowid, * FROM "${name.replaceAll('"', '""')}" ORDER BY rowid`,
];
/** 作る文ごとに、文面・列・rowid 付きの行を比べる。 */
const created = (selects: readonly string[]) => selects.flatMap((q, i) => [`CREATE TABLE t${i} AS ${q}`, ...definition(`t${i}`)]);

const open: { close(): void }[] = [];
afterEach(() => {
  for (const c of open.splice(0)) c.close();
});
const newCluster = (opts: Parameters<typeof cluster>[0] = {}) => {
  const made = cluster(opts);
  open.push(made.c);
  return made.c;
};
/** 予約も、どの表にも属さない行も残っていないこと。 */
function assertSettled(c: Cluster) {
  expect(c.meta.pendingDdlTxId()).toBeNull();
  expect(c.meta.nextTableSweep()).toBeNull();
  expect(strayEntries(c)).toBe(0);
}

describe("CREATE TABLE … AS SELECT", () => {
  it("列の名前・型・文面・行・rowid が SQLite と一致する", async () => {
    await expectSameEverywhere([
      ...SOURCE,
      ...created([
        "SELECT * FROM s ORDER BY id", "SELECT rowid, * FROM s ORDER BY id DESC", "SELECT _rowid_ FROM s ORDER BY 1", "SELECT a, b FROM s WHERE 0", "SELECT 1", "SELECT NULL", "SELECT 1 AS a, 'x' AS b, x'00' AS c, 1.5 AS d",
        "SELECT id+1, a, a, a AS A, b||'x', c+1 AS \"my col\", d AS \"q\"\"x\", e AS [select], 1, 'lit', NULL, CAST(a AS TEXT) z, CAST(a AS BLOB) zz, +a AS pa, (SELECT b FROM s WHERE id = 5) sub, CAST(1 AS NUMERIC), CAST(a AS INTEGER), CAST(a AS REAL) FROM s ORDER BY id",
        "SELECT count(*), max(a), min(b), sum(c), total(c), length(group_concat(b)) FROM s", "SELECT a, count(*) n FROM s GROUP BY a ORDER BY a", "SELECT DISTINCT b FROM s ORDER BY b",
        "SELECT a AS \"a:1\", a, a AS a, b AS \"b:7\", b AS \"b:7\", 1 AS \":1\", 1 AS \":1\" FROM s ORDER BY id",
        "SELECT x.*, y.a FROM s x JOIN s y ON x.id = y.id ORDER BY x.id", "SELECT * FROM s JOIN (SELECT id, 5 AS five FROM s) USING (id) ORDER BY id", "SELECT x.a, y.b FROM s x LEFT JOIN s y ON y.id = x.a ORDER BY x.id",
        "SELECT a, row_number() OVER (ORDER BY id) AS rn FROM s ORDER BY id", "SELECT * FROM (SELECT a, a, b FROM s) ORDER BY 1, 3", "SELECT b FROM s ORDER BY c LIMIT 2 OFFSET 1",
      ]),
    ]);
  });

  it("複合 SELECT・CTE・VALUES・VIEW・PRAGMA の表から作れる", async () => {
    await expectSameEverywhere([
      ...SOURCE, "CREATE VIEW v AS SELECT a, a*2 dbl, b FROM s", "CREATE VIEW w (p, q) AS SELECT b, c FROM s",
      ...created([
        "SELECT a, b FROM s UNION ALL SELECT b, a FROM s ORDER BY 1, 2", "SELECT a FROM s UNION SELECT b FROM s ORDER BY 1 DESC", "SELECT a FROM s UNION ALL SELECT id FROM s ORDER BY 1", "SELECT c FROM s UNION SELECT a FROM s ORDER BY 1",
        "SELECT a FROM s UNION ALL SELECT 'x' ORDER BY 1", "SELECT b FROM s UNION ALL SELECT 1 ORDER BY 1", "SELECT NULL UNION ALL SELECT a FROM s ORDER BY 1", "SELECT 1 UNION ALL SELECT a FROM s ORDER BY 1", "SELECT a FROM s EXCEPT SELECT 1 ORDER BY 1", "SELECT id FROM s INTERSECT SELECT 5",
        "WITH c(x) AS (SELECT a FROM s) SELECT * FROM c ORDER BY x", "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 9) SELECT i, i*i AS sq FROM n", "VALUES (1,2), (3,'x')", "VALUES (1)",
        "SELECT * FROM v ORDER BY a, b", "SELECT p AS z, q FROM w ORDER BY p, q", "SELECT * FROM (SELECT 1 AS \"true\", 2 AS \"FALSE\", 3 AS \"column2\")",
        // 最左が CAST の複合 SELECT は NUM の列になるが、1.0 は REAL のまま入る。
        "SELECT CAST(a AS REAL) AS x FROM s UNION SELECT c FROM s ORDER BY 1", "SELECT DISTINCT CAST(a AS REAL) AS x FROM s UNION ALL SELECT 2 ORDER BY 1, typeof(x)", "SELECT x, (SELECT 1) FROM (SELECT CAST(a AS REAL) x FROM s UNION SELECT a FROM s) ORDER BY 1",
        "SELECT CAST(a AS NUMERIC) + 0.0 AS x FROM s ORDER BY 1", "SELECT CAST(c AS NUMERIC) AS x FROM s ORDER BY 1", "SELECT name, type FROM pragma_table_info('s')", "SELECT type, name FROM sqlite_master WHERE type = 'view' ORDER BY name", "SELECT name, upper(name) FROM sqlite_schema WHERE type = 'table' AND name IN ('s', 't1') ORDER BY name",
      ]),
    ]);
  });

  it("名前の引用は SQLite と同じ: 予約語・数字で始まる名前・英数字以外を引用し、長い定義は改行する", async () => {
    const names = ["order", "key", "rowid", "text", "1x", "a b", "a$", "é", "日本", "", "_x", "A1", "within", "strict", "stored", "true", "x\"y", "it's"];
    const quoted = (n: string) => `"${n.replaceAll('"', '""')}"`;
    await expectSameEverywhere([
      ...names.filter((n) => n !== "").flatMap((n) => [`CREATE TABLE ${quoted(n)} AS SELECT 1 AS ${quoted(n)}`, "SELECT name, sql FROM sqlite_master ORDER BY rowid"]),
      `CREATE TABLE allnames AS SELECT ${names.map((n, i) => `${i} AS ${quoted(n)}`).join(", ")}`, "SELECT * FROM pragma_table_info('allnames')",
      // 長さの境目 (名前の長さは UTF-8 のバイト数で数える)
      ...[20, 21, 22, 23, 24, 25].flatMap((n) => [`CREATE TABLE w${n} AS SELECT 1 AS ${"c".repeat(n)}, 2 AS d`, `CREATE TABLE u${n} AS SELECT 1 AS "${"é".repeat(n / 2)}${"x".repeat(n % 2)}", 2 AS d`]),
      "CREATE   TABLE  spaced  AS   SELECT 1 a -- 後ろ", "CREATE TABLE main.qualified AS SELECT 1 a", "SELECT name, sql FROM sqlite_master ORDER BY rowid",
    ]);
  });

  it("すべての予約語を、SQLite と同じく引用する", async () => {
    const { KEYWORDS } = await import("../src/sql/schema-text");
    const oracle = new SqliteOracle();
    const engine = new SqlEngine(new InMemTxnClient());
    try {
      const words = [...KEYWORDS, "ROWID", "STRICT", "STORED", "TRUE", "FALSE", "WITHIN", "OID", "BLOB", "INTEGER", "HIDDEN", "NAME", "INT", "ANY", "PERCENT", "VALUE", "TYPE", "DATE", "USER"];
      expect(KEYWORDS.size).toBeGreaterThan(140);
      for (let i = 0; i < words.length; i += 30) {
        const sql = `CREATE TABLE k${i} AS SELECT ${words.slice(i, i + 30).map((w) => `1 AS "${w.toLowerCase()}"`).join(", ")}`;
        oracle.run(sql);
        await engine.run(sql);
      }
      const q = "SELECT sql FROM sqlite_master";
      expect(compareStrictResults(oracle.run(q), await engine.run(q)).ok).toBe(true);
      expect((await engine.run(q)).rows).toEqual(oracle.run(q).rows);
    } finally {
      oracle.close();
    }
  });

  it("名前が既にあれば SELECT を見ずに断り、IF NOT EXISTS なら何もしない", async () => {
    await expectSameEverywhere([
      ...SOURCE, "CREATE VIEW v AS SELECT 1", "CREATE INDEX ix ON s (a)", "CREATE TABLE t AS SELECT 1 AS a",
      ...["t", "T", "v", "ix", "s"].flatMap((n) => [`CREATE TABLE ${n} AS SELECT nosuch FROM nowhere`, `CREATE TABLE IF NOT EXISTS ${n} AS SELECT nosuch FROM nowhere`, `CREATE TABLE IF NOT EXISTS ${n} AS SELECT 2 AS b`]),
      "SELECT * FROM t", "CREATE TABLE IF NOT EXISTS n AS SELECT 3 AS c", "SELECT * FROM n", "CREATE TABLE sqlite_x AS SELECT nosuch", "CREATE TABLE self AS SELECT * FROM self", "CREATE TABLE z AS SELECT nosuch FROM s",
      "CREATE TABLE z (a) AS SELECT 1", "CREATE TABLE z AS (SELECT 1)", "CREATE TABLE z AS SELECT 1 WITHOUT ROWID", "SELECT name FROM sqlite_master ORDER BY rowid",
    ], { refused: ["CREATE TEMP TABLE z AS SELECT 1", "CREATE TABLE z AS SELECT * FROM s NOT INDEXED WHERE a REGEXP 'x'"].slice(0, 1) });
  });

  it("changes() と last_insert_rowid() は変わらない。行を作る途中で失敗すれば何も残らない", async () => {
    const state = "SELECT changes(), total_changes(), last_insert_rowid()";
    await expectSameEverywhere([
      ...SOURCE, "INSERT INTO s (id, a) VALUES (50, 5)", "CREATE TABLE t AS SELECT * FROM s", state, "INSERT INTO t (a) VALUES (1), (2)", state,
      "CREATE TABLE u AS SELECT changes() c, total_changes() t, last_insert_rowid() l", "SELECT * FROM u", state, "CREATE TABLE u2 AS VALUES (last_insert_rowid()), (last_insert_rowid())", "SELECT * FROM u2", state,
      "CREATE TABLE bad AS SELECT json(b) FROM s", state, "SELECT * FROM bad", "SELECT name FROM sqlite_master ORDER BY rowid", "CREATE TABLE bad AS SELECT 1 AS ok", "SELECT * FROM bad",
    ]);
  });

  it("作った表は普通の表として使える", async () => {
    await expectSameEverywhere([
      ...SOURCE, "CREATE TABLE t AS SELECT id, a, b, c FROM s ORDER BY id", "INSERT INTO t VALUES ('7', '8', 9, 10)", "SELECT rowid, *, typeof(id), typeof(b), typeof(c) FROM t ORDER BY rowid", "SELECT count(*) FROM t WHERE b = 'X'",
      "CREATE UNIQUE INDEX tu ON t (id)", "INSERT INTO t (id) VALUES (5)", "UPDATE t SET a = 100 WHERE id = 5", "DELETE FROM t WHERE id = 9", "ALTER TABLE t ADD COLUMN z INT DEFAULT 4", "ALTER TABLE t RENAME COLUMN a TO aa", "ALTER TABLE t DROP COLUMN c",
      "ALTER TABLE t RENAME TO tt", ...definition("tt"), "CREATE TABLE t AS SELECT * FROM tt ORDER BY rowid", ...definition("t"), "DROP TABLE tt", "SELECT * FROM t ORDER BY id",
    ]);
  });

  it("引数を使える。足りない引数は NULL になる", async () => {
    const oracle = new SqliteOracle();
    const c = newCluster();
    const engines = [new SqlEngine(new InMemTxnClient()), worker(c)];
    try {
      const steps: [string, ReturnType<typeof sqlInt>[]][] = [
        ["CREATE TABLE s (a INT, b TEXT)", []], ["INSERT INTO s VALUES (1, 'x'), (2, 'y')", []],
        ["CREATE TABLE t AS SELECT ?1 AS v, b, ? FROM s WHERE a = ?1", [sqlInt(2n), sqlInt(7n)]], ["SELECT * FROM t", []], ["SELECT sql FROM sqlite_master", []],
      ];
      for (const [sql, params] of steps) {
        const want = oracle.run(sql, params);
        for (const e of engines) expect(json((await c.run(e.run(sql, params))).rows), sql).toBe(json(want.rows));
      }
    } finally {
      oracle.close();
    }
  });

  it("取引の中では、手元の版と未確定の行から作り、SAVEPOINT と ROLLBACK で表も行も消える", async () => {
    await expectSameEverywhere([...SOURCE, "SAVEPOINT a", "INSERT INTO s (id, a) VALUES (70, 7)", "CREATE TABLE n (k INT)", "INSERT INTO n VALUES (1), (2)", "CREATE TABLE t AS SELECT s.a, n.k FROM s, n ORDER BY s.id, n.k",
      ...definition("t"), "SAVEPOINT b", "CREATE TABLE t2 AS SELECT k + 1 AS k FROM t ORDER BY rowid", "SELECT * FROM t2", "ROLLBACK TO b", "SELECT * FROM t2", "SELECT count(*) FROM t", "CREATE TABLE t2 AS SELECT 'again' AS x", "SELECT * FROM t2",
      "ROLLBACK TO a", "SELECT name FROM sqlite_master ORDER BY rowid", "SELECT count(*) FROM s", "CREATE TABLE t AS SELECT a FROM s ORDER BY id", "RELEASE a", ...definition("t"), "DROP TABLE s", "ALTER TABLE t RENAME TO s", ...definition("s")]);
    const c = newCluster();
    await c.run((async () => {
      const [e, other] = [worker(c), worker(c)];
      await e.run("CREATE TABLE s (id INTEGER PRIMARY KEY, a INT)");
      await e.run("INSERT INTO s VALUES (1, 1), (2, 2)");
      await e.run("BEGIN");
      await e.run("CREATE TABLE t AS SELECT * FROM s");
      expect((await e.run("SELECT count(*) FROM t")).rows).toEqual([[sqlInt(2n)]]);
      await expect(other.run("SELECT * FROM t")).rejects.toThrow("no such table: t");
      await e.run("ROLLBACK");
      await expect(e.run("SELECT * FROM t")).rejects.toThrow("no such table: t");
    })());
    assertSettled(c);
  });

  it("乱択の表と SELECT で、SQLite と一致する", async () => {
    for (const seed of seedRange(process.env.CTAS_SEEDS, 10)) {
      const rng = new SeededRng(seed * 7907);
      const cols = ["a", "b", "c"];
      const g = rowExprGen(rng, cols);
      const item = () => g.pick([() => g.pick(cols), () => g.pick(cols), () => `${g.computed()}${g.pick([" AS x", " AS a", " AS \"y z\""])}`, () => `CAST(${g.pick(cols)} AS ${g.pick(["TEXT", "INT", "REAL", "BLOB", "NUMERIC"])}) AS k`, () => g.value() + " AS v"])();
      const items = (n: number) => Array.from({ length: n }, item).join(", ");
      const rows = Array.from({ length: 6 }, (_, i) => `(${i}, ${g.value()}, ${g.value()}, ${g.value()})`).join(", ");
      const statements = [`CREATE TABLE s (id INTEGER PRIMARY KEY, ${cols.map((c) => `${c} ${g.type()}`).join(", ")})`, `INSERT INTO s VALUES ${rows}`];
      for (let i = 0; i < 5; i++) {
        const n = rng.int(1, 5);
        const where = g.pick(["", ` WHERE ${g.cond()}`]);
        // 複合 SELECT では、並べ替えで同じになる行 (0 と 0.0、'b' と 'B') の順が決まらないので、行と rowid を別に比べる。
        const q = g.pick([
          () => `SELECT ${items(n)} FROM s${where} ORDER BY id`, () => `SELECT ${items(n)} FROM s${where} ORDER BY id DESC LIMIT 3`,
          () => `SELECT * FROM (SELECT ${items(n)} FROM s UNION ALL SELECT ${items(n)} FROM s) ORDER BY ${Array.from({ length: n }, (_, k) => k + 1).join(", ")}`,
          () => `SELECT ${items(n)} FROM s UNION SELECT ${items(n)} FROM s ORDER BY ${Array.from({ length: n }, (_, k) => k + 1).join(", ")}`,
        ])();
        statements.push(`CREATE TABLE t${i} AS ${q}`, `SELECT sql FROM sqlite_master WHERE name = 't${i}'`, ...(q.includes("UNION") ? [`SELECT * FROM t${i}`, `SELECT count(*), min(rowid), max(rowid) FROM t${i}`] : [`SELECT rowid, * FROM t${i} ORDER BY rowid`]));
      }
      await expectSameEverywhere(statements, { seed });
    }
  });
});

describe("CREATE TABLE … AS SELECT の原子性 (Q9)", () => {
  const seeded = async (c: Cluster, rows = 8) => {
    const e = worker(c);
    await e.run("CREATE TABLE s (id INTEGER PRIMARY KEY, v INTEGER)");
    await e.run(`INSERT INTO s VALUES ${Array.from({ length: rows }, (_, i) => `(${i + 1}, 1)`).join(", ")}`);
    return e;
  };

  // 2 行の和を変えない書込が続く間に写す。写しが 1 つの時刻の中身なら、和はいつも同じになる。
  const copyWhileMoving = async (c: Cluster) => {
    await seeded(c);
    let stop = false;
    const mover = (async () => {
      const w = worker(c);
      for (let i = 0; !stop; i++) {
        await w.run(`UPDATE s SET v = v + CASE id WHEN ${(i % 8) + 1} THEN 1 ELSE -1 END WHERE id IN (${(i % 8) + 1}, ${((i + 3) % 8) + 1})`).catch(() => {});
        await sleep(c.rt, 3);
      }
    })();
    const sums: string[] = [];
    let copied = 0;
    for (let i = 0; i < 12; i++) {
      const e = worker(c);
      try {
        await e.run(`CREATE TABLE t${i} AS SELECT * FROM s`);
        copied++;
        sums.push(json((await e.run(`SELECT count(*), sum(v) FROM t${i}`)).rows));
      } catch (err) {
        if (!(err instanceof ConflictError)) throw err;
        await expect(e.run(`SELECT * FROM t${i}`)).rejects.toThrow("no such table");
      }
    }
    stop = true;
    await mover;
    return { copied, sums: new Set(sums) };
  };

  it("並行する書込の間に写しても、1 つの時刻の中身になる", async () => {
    for (const seed of [1, 2, 3]) {
      const c = newCluster({ seed });
      const { copied, sums } = await c.run(copyWhileMoving(c));
      expect(copied).toBeGreaterThan(3);
      expect([...sums]).toEqual([json([[sqlInt(8n), sqlInt(8n)]])]);
      assertSettled(c);
    }
  });

  it("書込が途切れない表を何台もの Worker が写しても、どれも利用者にエラーを返さない", async () => {
    for (const seed of [1, 2, 3]) {
      const c = newCluster({ seed, maxDelayMs: 10 });
      await c.run((async () => {
        await seeded(c, 40);
        let copying = 6;
        const writers = Array.from({ length: 6 }, async (_, n) => {
          const w = worker(c);
          for (let i = n; copying > 0; i++) {
            await w.run(`UPDATE s SET v = v + CASE id WHEN ${(i % 8) + 1} THEN 1 ELSE -1 END WHERE id IN (${(i % 8) + 1}, ${((i + 3) % 8) + 1})`);
            await sleep(c.rt, 1); // 休まないと仮想の時計が進まず、やり直しの待ちが明けない
          }
        });
        const before = (await worker(c).run("SELECT sum(v) FROM s")).rows;
        await Promise.all(Array.from({ length: 6 }, async (_, n) => {
          await worker(c).run(`CREATE TABLE copy${n} AS SELECT * FROM s`).finally(() => copying--);
        }));
        await Promise.all(writers);
        for (let n = 0; n < 6; n++) expect((await worker(c).run(`SELECT sum(v) FROM copy${n}`)).rows).toEqual(before);
      })());
      assertSettled(c);
    }
  });

  // 写した後、確定までに元の表が変われば、確定できない。空だった範囲への挿入も同じ (Q9 の serializableMigration)。
  it.each([false, true])("写した後に元の表が変われば確定できない。検証を外せば (lostConcurrentWrite=%s) 食い違う", async (fault) => {
    for (const write of ["UPDATE s SET v = 777 WHERE id = 3", "INSERT INTO s VALUES (100, 888)", "DELETE FROM s WHERE id = 1"]) {
      const c = newCluster({ faults: { lostConcurrentWrite: fault } });
      await c.run((async () => {
        const e = await seeded(c);
        const m = worker(c);
        await m.run("BEGIN");
        await m.run("CREATE TABLE t AS SELECT * FROM s");
        await e.run(write);
        const committed = await m.run("COMMIT").then(() => true, (err: unknown) => {
          if (!(err instanceof ConflictError)) throw err;
          return false;
        });
        expect(committed, write).toBe(fault);
      })());
      assertSettled(c);
    }
  });

  it("RPC の数は、取引の中で CREATE TABLE と INSERT … SELECT を流すのと同じで、行の数に比例しない", async () => {
    const cost = async (rows: number, statements: readonly string[]) => {
      const c = newCluster({ seed: 3 });
      return c.run((async () => {
        const e = await seeded(c, rows);
        const from = c.trace.length;
        for (const sql of statements) await e.run(sql);
        return c.trace.length - from;
      })());
    };
    const ctas = ["CREATE TABLE t AS SELECT * FROM s"];
    const byHand = ["BEGIN", "CREATE TABLE t (id INT, v INT)", "INSERT INTO t SELECT * FROM s", "COMMIT"];
    const counts = await Promise.all([cost(100, ctas), cost(100, byHand), cost(1000, ctas)]);
    if (process.env.STATS) console.log("RPC", counts);
    expect(counts[0]).toBeLessThanOrEqual(counts[1]!);
    expect(counts[2]).toBeLessThanOrEqual(counts[0]! + 4);
  });

  it("EXPLAIN は表を作らず、SELECT の計画を出す", async () => {
    const e = new SqlEngine(new InMemTxnClient());
    await e.run("CREATE TABLE s (a)");
    expect(json((await e.run("EXPLAIN QUERY PLAN CREATE TABLE t AS SELECT * FROM s")).rows)).toBe(json((await e.run("EXPLAIN QUERY PLAN SELECT * FROM s")).rows));
    await expect(e.run("SELECT * FROM t")).rejects.toThrow("no such table: t");
  });

  it("表が見えた読み手には、必ず全ての行が見える", async () => {
    const c = newCluster({ seed: 4 });
    const seen = await c.run((async () => {
      const e = await seeded(c, 40);
      let stop = false;
      const seen = new Set<string>();
      const readers = [0, 1, 2].map(async () => {
        const r = worker(c);
        while (!stop) {
          await r.run("SELECT count(*) FROM t").then(({ rows }) => seen.add(json(rows)), (err: Error) => seen.add(err.message));
          await sleep(c.rt, 1);
        }
      });
      for (let i = 0; i < 6; i++) {
        await e.run("CREATE TABLE t AS SELECT * FROM s");
        await sleep(c.rt, 10);
        await e.run("DROP TABLE t");
      }
      stop = true;
      await Promise.all(readers);
      return seen;
    })());
    expect([...seen].sort()).toEqual([json([[sqlInt(40n)]]), "no such table: t"].sort());
    assertSettled(c);
  });

  it("2 つの Worker が同じ名前で作れば、1 つだけが勝ち、中身は混ざらない。IF NOT EXISTS ならどちらも成功する", async () => {
    for (const seed of [1, 2, 3, 4, 5])
      for (const guard of ["", "IF NOT EXISTS "]) {
        const c = newCluster({ seed });
        await c.run((async () => {
          await seeded(c, 20);
          const outcomes = await Promise.all(
            [1, 2].map((n) =>
              worker(c).run(`CREATE TABLE ${guard}t AS SELECT id, ${n} AS who FROM s`).then(() => "ok", (e: Error) => e.message),
            ),
          );
          const { rows } = await worker(c).run("SELECT count(*), count(DISTINCT who) FROM t");
          expect(rows).toEqual([[sqlInt(20n), sqlInt(1n)]]);
          expect(outcomes.sort()).toEqual(guard ? ["ok", "ok"] : ["ok", "table t already exists"]);
        })());
        assertSettled(c);
      }
  });

  it("別の Worker が元の表を作り直した後の古い版からでも、新しい定義で作る", async () => {
    for (const inTxn of [false, true]) {
      const c = newCluster({ seed: 9 });
      await c.run((async () => {
        const e = await seeded(c, 3);
        const old = worker(c);
        await old.run("SELECT * FROM s");
        await e.run("DROP TABLE s");
        await e.run("CREATE TABLE s (x TEXT)");
        await e.run("INSERT INTO s VALUES ('new')");
        if (inTxn) await old.run("BEGIN");
        await old.run("CREATE TABLE t AS SELECT * FROM s");
        if (inTxn) await old.run("COMMIT");
        expect((await e.run("SELECT x FROM t")).rows).toEqual([[sqlText("new")]]);
      })());
      assertSettled(c);
    }
  });

  it("写す量は 16 MiB のコミット上限に縛られない。32 MiB を超える結果は資源の上限として断り、何も残さない", async () => {
    const c = newCluster({ seed: 11, regions: 1 });
    await c.run((async () => {
      const e = worker(c);
      await e.run("CREATE TABLE s (id INTEGER PRIMARY KEY, v BLOB)");
      for (let i = 0; i < 4; i++)
        await e.run(`INSERT INTO s WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 99) SELECT i + ${i * 100}, zeroblob(25000) FROM n`);
      await e.run("CREATE TABLE t AS SELECT x.v AS v, y.v AS w FROM s x JOIN s y ON y.id = x.id");
      expect((await e.run("SELECT count(*), sum(length(v) + length(w)) FROM t")).rows).toEqual([[sqlInt(400n), sqlInt(20_000_000n)]]);
      const tooLarge = e.run("CREATE TABLE u AS SELECT x.v FROM s x, s y WHERE y.id < 4");
      await expect(tooLarge).rejects.toThrow(ResourceLimitError);
      await expect(tooLarge).rejects.toThrow("the result of CREATE TABLE … AS SELECT");
      await expect(e.run("SELECT * FROM u")).rejects.toThrow("no such table: u");
    })());
    assertSettled(c);
  }, 60_000);
});
