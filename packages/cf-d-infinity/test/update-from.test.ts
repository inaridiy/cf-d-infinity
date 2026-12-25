// `UPDATE … FROM` と複数列の `SET (a, b) = …` を SQLite と厳密に比べる。
//
// - 結合・副問い合わせ・CTE・別名・RETURNING、NULL・型の混ざり・照合、未確定の書込、4 通りの配置
// - 1 行に複数の相手が当たるとき、SQLite はそのどれか 1 つを使う (どれかは決めていない)。答えが一意の文は厳密に比べ、
//   そうでない文は、当たった相手のどれかの値になっていることを確かめる
// - 相手が数行に決まっていれば、更新する表を全部は読まない (規則 6)

import { describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { DiffWorld, seedRange, show } from "./sim/diff-world";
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

const SCHEMA = [
  "CREATE TABLE t (id INTEGER PRIMARY KEY, a, b TEXT COLLATE NOCASE, k INTEGER, u TEXT UNIQUE)",
  "CREATE INDEX t_k ON t (k)",
  "CREATE TABLE s (id INTEGER PRIMARY KEY, k INTEGER, v, w TEXT)",
  "CREATE INDEX s_k ON s (k)",
  "CREATE TABLE w (x TEXT COLLATE NOCASE, y INTEGER, z, PRIMARY KEY (x, y)) WITHOUT ROWID",
  "CREATE TABLE h (p TEXT, q REAL)",
  "INSERT INTO t VALUES (1,10,'x',1,'u1'),(2,20.5,'Y',2,'u2'),(3,NULL,'z',3,'u3'),(4,'txt',NULL,NULL,NULL)",
  "INSERT INTO s VALUES (1,1,100,'p'),(2,2,'200','q'),(3,2,201.5,'R'),(4,NULL,x'00ff',NULL)",
  "INSERT INTO w VALUES ('X',1,'wx1'),('y',2,NULL),('Z',3,3.0)",
  "INSERT INTO h VALUES ('x',1.0),('1',2),(NULL,3)",
];
const TABLES = ["SELECT * FROM t ORDER BY id", "SELECT * FROM w ORDER BY x, y", "SELECT rowid, * FROM h ORDER BY rowid"];

const STATEMENTS = [
  // 一意の相手
  "UPDATE t SET a = s.v FROM s WHERE s.id = t.id RETURNING *",
  "UPDATE t SET a = s.v, b = s.w FROM s WHERE s.id = t.id AND t.k IS NOT NULL",
  "UPDATE t AS r SET a = s.v FROM s WHERE s.id = r.k RETURNING t.id, a, b AS bb",
  "UPDATE t SET a = t2.a FROM t AS t2 WHERE t2.id = t.id + 1 RETURNING id, a",
  "UPDATE t AS x SET a = t.b FROM t WHERE t.id = x.id",
  "UPDATE t SET a = q.m FROM (SELECT k, max(v) AS m FROM s GROUP BY k) AS q WHERE q.k = t.k RETURNING id, a",
  "UPDATE t SET b = c.v FROM (VALUES (1, 'one'), (3, 'three')) AS x JOIN (SELECT 1 AS i, 'c1' AS v UNION ALL SELECT 3, 'c3') c ON c.i = x.column1 WHERE x.column1 = t.id RETURNING id, b",
  "WITH c(i, v) AS (SELECT id, w FROM s) UPDATE t SET b = c.v FROM c WHERE c.i = t.id RETURNING id, b",
  "UPDATE t SET a = s.v || w.z FROM s LEFT JOIN w ON w.y = s.id WHERE s.id = t.id RETURNING id, a",
  "UPDATE t SET a = s.v FROM s JOIN w USING (id) WHERE s.id = t.id",
  "UPDATE t SET a = w.z FROM w WHERE w.x = t.b RETURNING id, a",
  "UPDATE t SET a = w.z FROM w WHERE t.b = w.x AND w.y = t.id RETURNING id, a",
  "UPDATE t SET a = h.rowid, k = h.q FROM h WHERE h.p = t.b RETURNING id, a, k",
  "UPDATE w SET z = t.a FROM t WHERE t.k = w.y RETURNING *",
  "UPDATE w SET y = y + 10, z = s.v FROM s WHERE s.id = w.y RETURNING *",
  "UPDATE h SET q = t.a FROM t WHERE t.b = h.p RETURNING *, rowid",
  "UPDATE h SET q = s.id FROM s WHERE s.id = h.rowid",
  "UPDATE t SET a = 7 FROM s WHERE s.id = 99 RETURNING *",
  "UPDATE t SET a = t.id FROM s WHERE s.id = 1",
  "UPDATE t SET a = 'all' FROM s",
  "UPDATE t SET a = s.id, a = s.v FROM s WHERE s.id = t.id",
  "UPDATE t SET k = t.k + s.k, a = t.k FROM s WHERE s.id = t.id RETURNING id, k, a",
  "UPDATE t SET a = (SELECT count(*) FROM s AS s2 WHERE s2.k = s.k), b = (SELECT max(t3.k) FROM t AS t3) FROM s WHERE s.id = t.id RETURNING id, a, b",
  "UPDATE t SET a = 1 FROM s WHERE s.id = t.id AND EXISTS (SELECT 1 FROM w WHERE w.y = t.id AND w.x = t.b)",
  "UPDATE t SET a = s.v FROM s WHERE s.id = t.id RETURNING (SELECT count(*) FROM t AS z WHERE z.id <= t.id)",
  "UPDATE t SET id = t.id + 100 FROM s WHERE s.id = t.id AND t.id < 3 RETURNING id",
  "UPDATE t SET id = t.id + 1 FROM s WHERE s.id = t.id",
  "UPDATE OR IGNORE t SET u = 'u2' FROM s WHERE s.id = t.id",
  "UPDATE OR REPLACE t SET u = 'u2' FROM s WHERE s.id = t.id AND s.id = 1 RETURNING id, u",
  "UPDATE t SET u = 'u3' FROM s WHERE s.id = t.id AND s.id = 1",
  "UPDATE t SET a = s.v FROM s NATURAL JOIN (SELECT 2 AS k) WHERE s.id = t.id",
  // USING / NATURAL で 1 つになった列を、修飾なしで読む
  ...["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"].flatMap((kind) => [
    `UPDATE t SET a = y FROM w ${kind} (SELECT 1 AS y UNION SELECT 4) AS c USING (y) WHERE y = t.id RETURNING id, a`,
    `UPDATE t SET a = y FROM (SELECT 'd' AS dummy), w NATURAL ${kind} (SELECT 1 AS y UNION SELECT 4) AS c WHERE y = t.id RETURNING id, a`,
    // 括弧の中で 1 つになった y そのものは、UPDATE の中でだけ SQLite が曖昧の誤りにする (SELECT では読める)。
    `UPDATE t SET a = z FROM (SELECT 1 AS o UNION SELECT 4) AS o LEFT JOIN (w ${kind} (SELECT 1 AS y, 'c' AS cv UNION SELECT 4, 'd') AS c USING (y)) ON c.y = o WHERE o = t.id RETURNING id, a`,
  ]),
  // 誤り
  "UPDATE t SET a = 1 FROM t WHERE t.id = 1",
  "UPDATE t SET a = 1 FROM s AS t WHERE t.id = 1",
  // 更新する表が同じ呼び名で相手にもある
  "UPDATE t SET a = 1 FROM t",
  "UPDATE T SET a = 1 FROM main.t",
  "UPDATE t SET a = s.v FROM s JOIN t",
  "UPDATE t SET a = 1 FROM s, (w JOIN t)",
  "UPDATE t AS x SET a = 1 FROM t AS X",
  "UPDATE t AS x SET a = 1 FROM t AS y WHERE x.id = y.id",
  "UPDATE t AS t SET a = 1 FROM t WHERE x = 1",
  "UPDATE t AS t SET a = 1 FROM t",
  "UPDATE t SET a = 1 FROM t AS t",
  "UPDATE t SET a = 1 FROM t INDEXED BY t_k",
  "UPDATE t SET a = 1 FROM (SELECT * FROM t)",
  "WITH t(z) AS (VALUES (5)) UPDATE t SET a = z FROM t",
  "UPDATE t SET a = id FROM s WHERE s.id = 1",
  "UPDATE t SET a = q.m FROM (SELECT t.k, 1 AS m) AS q",
  "UPDATE t SET a = q.m FROM s LEFT JOIN (SELECT 5 AS m) q ON q.m = t.id WHERE s.id = t.id",
  "UPDATE t SET a = s.v FROM s WHERE s.id = t.id RETURNING s.v",
  "UPDATE t SET a = s.v FROM s WHERE s.id = t.id RETURNING v",
  "UPDATE t SET nope = 1 FROM s",
  "UPDATE t SET s.v = 1 FROM s",
  "UPDATE t SET a = nope FROM s",
  "UPDATE t SET a = 1 FROM nope",
  "UPDATE t SET a = 1 FROM s WHERE count(*) > 1",
  // 複数列の SET
  "UPDATE t SET (a, b) = (k, a) RETURNING *",
  "UPDATE t SET (a, b) = (1, 2), k = 9 WHERE id = 1 RETURNING *",
  "UPDATE t SET (a, a) = (1, 2), a = a WHERE id = 1 RETURNING *",
  "UPDATE t SET (a) = 5 WHERE id = 1 RETURNING *",
  "UPDATE t SET (a) = (SELECT v FROM s WHERE s.id = t.id) RETURNING *",
  "UPDATE t SET (a, b) = (SELECT v, w FROM s WHERE s.k = t.k ORDER BY s.id DESC) RETURNING *",
  "UPDATE t SET (a, b, k) = (SELECT max(v), min(w), count(*) FROM s WHERE s.k >= t.k) RETURNING *",
  "UPDATE t SET (b, a) = (VALUES ('v1', 2.5)) WHERE k < 3 RETURNING *",
  "UPDATE t SET (a, b) = (SELECT w, v FROM s WHERE id = 2) RETURNING *",
  "UPDATE t SET (a, b) = (SELECT a, b FROM t AS o WHERE o.id = t.id % 3 + 1)",
  "UPDATE t SET (a, b) = (SELECT z, x || s.w FROM w WHERE w.y = s.k), k = s.id FROM s WHERE s.id = t.id RETURNING *",
  "UPDATE t SET (a, b) = (s.v, t.k) FROM s WHERE s.id = t.id RETURNING *",
  "UPDATE w SET (x, z) = (z, x) WHERE z IS NOT NULL RETURNING *",
  "UPDATE t SET (rowid, a) = (id + 50, 'moved') WHERE id = 4 RETURNING *",
  "UPDATE h SET rowid = rowid + 10 RETURNING rowid, p",
  "UPDATE h SET (oid, q) = (1, 0.5) WHERE p IS NULL",
  "UPDATE t SET (a, b) = (1, 2, 3)",
  "UPDATE t SET (a, b) = 5",
  "UPDATE t SET (a, b) = (SELECT v FROM s)",
  "UPDATE t SET (a, b) = (SELECT * FROM s)",
  "UPDATE t SET (a, nope) = (1, 2)",
  "INSERT INTO t (id, a, b) VALUES (1, 'n', 'm'), (8, 'e', 'f') ON CONFLICT (id) DO UPDATE SET (a, b) = (excluded.b, excluded.a) RETURNING *",
  "INSERT INTO t (id, a, b) VALUES (1, 'n', 'm') ON CONFLICT (id) DO UPDATE SET (a, b) = (SELECT v, excluded.a || w FROM s WHERE s.id = t.id) RETURNING *",
];

describe("UPDATE … FROM と複数列の SET は SQLite と同じ結果になる", () => {
  for (const mode of ["autocommit", "未確定の書込の上"] as const)
    it(mode, () =>
      world(3, async (w) => {
        await w.checkAll(SCHEMA);
        for (const sql of STATEMENTS) {
          await w.check("BEGIN");
          if (mode !== "autocommit") {
            await w.checkAll([
              "INSERT INTO t VALUES (7, 70, 'xx', 9, NULL)",
              "UPDATE s SET v = 'new' WHERE id = 1",
              "DELETE FROM s WHERE id = 3",
              "INSERT INTO s VALUES (7, 3, 700, 'z')",
              "INSERT INTO w VALUES ('n', 7, 7)",
            ]);
          }
          await w.check(sql, [], { errorText: / FROM |SET \(/.test(sql) && !/count\(\*\) > 1|SET s\.v/.test(sql) });
          for (const q of TABLES) await w.check(q);
          await w.check("ROLLBACK");
        }
        if (mode === "autocommit")
          for (const sql of STATEMENTS) {
            await w.check(sql);
            for (const q of TABLES) await w.check(q);
          }
      }));
});

describe("乱数で作った UPDATE … FROM", () => {
  for (const seed of seedRange(12))
    it(`seed ${seed}`, () =>
      world(seed, async (w) => {
        const rng = new SeededRng(seed);
        const pick = <T>(xs: readonly T[]): T => xs[rng.int(0, xs.length)]!;
        const val = () => pick(["NULL", "0", "1", "2", "3", "1.0", "2.5", "'1'", "'2'", "'a'", "'A'", "'b '", "x'61'", "''"]);
        const cols = (alias: string) => pick(["id", "n", "c", "x"].map((c) => `${alias}.${c}`));
        await w.checkAll([
          `CREATE TABLE l (id INTEGER PRIMARY KEY, n ${pick(["INTEGER", "NUMERIC", "REAL"])}, c TEXT COLLATE ${pick(["NOCASE", "BINARY", "RTRIM"])}, x)`,
          `CREATE TABLE r (id INTEGER PRIMARY KEY, n INTEGER, c TEXT, x)`,
          "CREATE TABLE m (id TEXT PRIMARY KEY, n, c, x) WITHOUT ROWID",
          ...(rng.int(0, 2) ? ["CREATE INDEX l_n ON l (n)", "CREATE INDEX r_c ON r (c, n)"] : []),
        ]);
        for (const [table, key] of [["l", (i: number) => `${i}`], ["r", (i: number) => `${i}`], ["m", (i: number) => `'${i}'`]] as const)
          await w.check(`INSERT INTO ${table} VALUES ${Array.from({ length: 9 }, (_, i) => `(${key(i)}, ${val()}, ${val()}, ${val()})`).join(", ")}`);
        const cond = (a: string, b: string) => `${cols(a)} ${pick(["=", "=", "=", "IS", "<", ">="])} ${rng.int(0, 3) ? cols(b) : val()}`;
        for (let i = 0; i < 25; i++) {
          const target = pick(["l", "m"]);
          const uniq = pick(["r.id = t.id", "t.id = r.id", "r.id = t.id + 1"]);
          const from = pick([
            "r",
            "r",
            `r LEFT JOIN (SELECT id AS i, n, c, x, count(*) FROM m GROUP BY id) q ON q.i = r.id AND ${cond("q", "r")}`,
            `(SELECT * FROM r WHERE ${cond("r", "r")}) AS r`,
          ]);
          const value = () => pick([cols("r"), cols("t"), `coalesce(${cols("r")}, ${cols("t")})`, val(), `(SELECT min(z.id) FROM m AS z WHERE ${cond("z", "r")})`]);
          const set = rng.int(0, 2) ? `n = ${value()}, c = ${value()}` : `(c, x) = (${value()}, ${value()}), n = ${value()}`;
          const where = `${uniq}${rng.int(0, 2) ? ` AND ${cond("t", "r")}` : ""}${rng.int(0, 3) ? "" : ` AND (${cond("r", "t")} OR ${cond("t", "t")})`}`;
          const txn = rng.int(0, 2) === 0;
          if (txn) await w.checkAll(["BEGIN", `UPDATE r SET n = ${val()} WHERE id = ${rng.int(0, 9)}`, `DELETE FROM r WHERE id = ${rng.int(0, 9)}`]);
          await w.check(`UPDATE ${target} AS t SET ${set} FROM ${from} WHERE ${where} RETURNING *`);
          await w.checkAll([`SELECT * FROM ${target} ORDER BY id`, ...(txn ? [pick(["COMMIT", "ROLLBACK"])] : [])]);
        }
      }));

  it("1 行に複数の相手が当たるときは、当たった相手のどれか 1 つを使う", () =>
    world(5, async (w) => {
      await w.checkAll(SCHEMA);
      await w.check("INSERT INTO s VALUES (11, 1, 'm1', NULL), (12, 1, 'm2', NULL), (13, 3, 'm3', NULL), (14, 3, 'm4', NULL)");
      for (const { name, engine } of w.engines) {
        const candidates = await engine.run("SELECT t.id, s.v, s.id FROM t JOIN s ON s.k = t.k");
        const res = await engine.run("UPDATE t SET (a, u) = (s.v, s.id) FROM s WHERE s.k = t.k RETURNING id, a, CAST(u AS INTEGER)");
        expect(res.changes, name).toBe(3);
        const allowed = new Set(candidates.rows.map((r) => show([r])));
        for (const r of res.rows) expect(allowed, name).toContain(show([r]));
      }
    }));
});

describe("行を書き換える順は SQLite と同じで、主キーのハッシュの順に依らない", () => {
  it("詰め直しと、先に書き換わった行を読む SET", () =>
    world(9, async (w) => {
      await w.checkAll([
        "CREATE TABLE p (id INTEGER PRIMARY KEY, pos INTEGER UNIQUE, v)",
        `INSERT INTO p VALUES ${Array.from({ length: 40 }, (_, i) => `(${i + 1}, ${i + 101}, ${i})`).join(", ")}`,
        "UPDATE p SET id = id - 1",
        "UPDATE p SET pos = pos - 1",
        "UPDATE p SET pos = pos - 1 WHERE pos > 120 AND pos < 0",
        "DELETE FROM p WHERE pos = 110",
        "UPDATE p SET pos = pos - 1 WHERE pos > 110",
        "UPDATE p SET pos = pos + 1 WHERE id > 20",
        "UPDATE p SET v = (SELECT max(v) FROM p AS q WHERE q.id < p.id)",
        "SELECT * FROM p ORDER BY id",
      ]);
    }));
});

describe("SET の副問い合わせが、更新する表そのものを読む", () => {
  // 先に書き換わった行が見える形 (数・最大 + 1・前の行) と、文の中で 1 度しか作られない形 (番号の振り直し・集計した導出表) がある。
  const LIVE = [
    "(SELECT count(*) FROM b AS x WHERE x.p < b.p)",
    "(SELECT count(*) FROM b AS x WHERE x.g = b.g AND x.p <= b.p)",
    "(SELECT max(x.p) + 1 FROM b AS x WHERE x.g = b.g)",
    "(SELECT max(p) + 1 FROM b)",
    "coalesce((SELECT x.p FROM b AS x WHERE x.id = b.id - 1), 0)",
    "coalesce((SELECT x.p FROM b AS x WHERE x.p < b.p ORDER BY x.p DESC LIMIT 1), -1)",
    "(SELECT q FROM (SELECT p * 2 AS q, id AS rid FROM b) AS n WHERE n.rid = b.id + 1)",
    "(SELECT count(*) FROM (SELECT p AS q FROM b) AS n WHERE n.q <= b.p)",
    "p + (SELECT count(*) FROM o WHERE o.bid = b.id)",
    "(SELECT o.v FROM o WHERE o.bid = b.id ORDER BY o.v DIR LIMIT 1)",
    "p + EXISTS (SELECT 1 FROM b AS x WHERE x.p = b.p + 1)",
    "p + (b.id IN (SELECT bid FROM o))",
  ];
  const ONCE = [
    "(SELECT r FROM (SELECT id AS rid, row_number() OVER (ORDER BY p DIR, id) AS r FROM b) AS n WHERE n.rid = b.id)",
    "(SELECT r FROM (SELECT id AS rid, row_number() OVER (PARTITION BY g ORDER BY p DIR, id) - 1 AS r FROM b) AS n WHERE b.id = n.rid)",
    "(WITH n AS (SELECT id AS rid, rank() OVER (ORDER BY p DIR) AS r FROM b) SELECT r FROM n WHERE rid = b.id)",
    "(SELECT m FROM (SELECT g AS gg, max(p) + 1 AS m FROM b GROUP BY g) AS n WHERE n.gg = b.g)",
    "(SELECT q FROM (SELECT DISTINCT p + 1 AS q, id AS rid FROM b) AS n WHERE n.rid = b.id)",
    "(SELECT r FROM n WHERE n.rid = b.id)",
    "coalesce((SELECT r FROM n WHERE n.rid = b.id), 0) + (SELECT count(*) FROM o)",
  ];
  for (const seed of seedRange(12))
    it(`seed ${seed}`, () =>
      world(seed, async (w) => {
        const rng = new SeededRng(seed * 19 + 2);
        const pick = <T>(xs: readonly T[]): T => xs[rng.int(0, xs.length)]!;
        // 主キーが TEXT の rowid 表を、SQLite は入れた順に書き換え、D∞ は鍵の順に書き換える。同じになるように鍵の順に入れる。
        const [pk, tail] = pick([["INTEGER", ""], ["TEXT", ""], ["TEXT", " WITHOUT ROWID"]] as const);
        const key = (i: number) => (pk === "TEXT" ? `'${i}'` : `${i}`);
        await w.checkAll([
          `CREATE TABLE b (id ${pk} PRIMARY KEY, g INTEGER, p INTEGER)${tail}`,
          `CREATE TABLE o (bid ${pk}, v INTEGER)`,
          `INSERT INTO o VALUES ${Array.from({ length: 8 }, () => `(${key(rng.int(1, 9))}, ${rng.int(0, 20)})`).join(", ")}`,
        ]);
        const indexed = rng.int(0, 2) === 1;
        if (indexed) await w.check("CREATE INDEX b_p ON b (g, p)");
        for (let i = 0; i < 25; i++) {
          await w.check("BEGIN");
          await w.check(`INSERT INTO b VALUES ${Array.from({ length: 9 }, (_, k) => `(${key(k + 1)}, ${rng.int(0, 3)}, ${pick([rng.int(0, 12), rng.int(0, 12), "NULL"])})`).join(", ")}`);
          // SQLite が導出表を 1 度だけ作るのは、対象の行を探しながら書き換えられるときに限る (RETURNING がなく、変える列の索引で
          // 探さず、WITHOUT ROWID でない)。D∞ はいつも 1 度だけ作るので、同じになる形だけを比べる。
          const once = rng.int(0, 2) === 1 && !tail;
          const value = pick(once ? ONCE : LIVE).replaceAll("DIR", pick(["ASC", "DESC"]));
          const set = pick([`p = ${value}`, `p = ${value}`, `g = g + 1, p = ${value}`, ...(once ? [] : ["(g, p) = (SELECT o.v, o.v + 1 FROM o WHERE o.bid = b.id ORDER BY o.v LIMIT 1)"])]);
          const where = pick(["", "", ...(once && indexed ? [] : [" WHERE g > 0"]), ...(once ? [] : [` WHERE id > ${key(4)}`])]);
          const n = once ? `WITH n AS (SELECT id AS rid, row_number() OVER (ORDER BY p ${pick(["ASC", "DESC"])}, id) AS r FROM b) ` : "";
          await w.check(`${n}UPDATE b SET ${set}${where}${once ? "" : " RETURNING *"}`);
          await w.checkAll(["SELECT * FROM b ORDER BY id", "ROLLBACK"]);
        }
      }));

  it("RETURNING の副問い合わせは、その行までを書いた表を読む", () =>
    world(3, async (w) => {
      await w.checkAll([
        "CREATE TABLE t (a INTEGER PRIMARY KEY, g INTEGER)",
        "CREATE INDEX t_g ON t (g)",
        "INSERT INTO t VALUES (1, 5), (2, 4), (3, 3), (9, 1), (7, 2) RETURNING a, (SELECT count(*) FROM t), (SELECT sum(x.g) FROM t AS x WHERE x.a <= t.a)",
        "UPDATE t SET g = g + 10 WHERE g > 1 RETURNING a, (SELECT sum(g) FROM t), (SELECT count(*) FROM t AS x WHERE x.g > t.g)",
        "INSERT INTO t VALUES (1, 0), (4, 0) ON CONFLICT DO UPDATE SET g = 100 RETURNING *, (SELECT max(g) FROM t), (SELECT count(*) FROM t)",
        "DELETE FROM t WHERE g > 11 RETURNING a, (SELECT count(*) FROM t), (SELECT max(a) FROM t)",
        "DELETE FROM t RETURNING a, (SELECT count(*) FROM t), EXISTS (SELECT 1 FROM t)",
      ]);
    }));

  it("一意制約に当たる行は、主キーの順で決まる", () =>
    world(4, async (w) => {
      for (const verb of ["UPDATE OR IGNORE", "UPDATE OR REPLACE"])
        for (const where of ["", " WHERE a > 0", " WHERE id > 2"])
          await w.checkAll([
            "DROP TABLE IF EXISTS u",
            "CREATE TABLE u (id INTEGER PRIMARY KEY, a UNIQUE)",
            "INSERT INTO u VALUES (1, 9), (2, 7), (3, 8), (4, 1), (5, 4)",
            `${verb} u SET a = 20${where}`,
            "SELECT * FROM u ORDER BY id",
          ]);
    }));

  it("ほかの表だけを読む副問い合わせは、索引で引く", async () => {
    const probe = new StorageProbe();
    const c = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions: 2, coprocessorRunner: runV2Coprocessor, storageProbe: probe });
    try {
      const e = new SqlEngine(c.client);
      await e.run("CREATE TABLE b (id INTEGER PRIMARY KEY, p INTEGER)");
      await e.run("CREATE TABLE o (id INTEGER PRIMARY KEY, bid INTEGER)");
      await e.run("CREATE INDEX o_bid ON o (bid)");
      await e.run(`INSERT INTO b VALUES ${Array.from({ length: 300 }, (_, i) => `(${i}, ${(i * 7) % 301})`).join(", ")}`);
      await e.run(`INSERT INTO o VALUES ${Array.from({ length: 600 }, (_, i) => `(${i}, ${i % 300})`).join(", ")}`);
      for (const [sql, max] of [
        ["UPDATE b SET p = (SELECT count(*) FROM o WHERE o.bid = b.id)", 1600],
        ["UPDATE b SET p = (SELECT count(*) FROM o WHERE o.bid = b.id) WHERE id = 9", 12],
      ] as const) {
        probe.reset();
        await e.run(sql);
        expect(probe.accesses.reduce((n, a) => n + a.rows.length, 0), sql).toBeLessThanOrEqual(max);
      }
    } finally {
      c.close();
    }
  });
});

describe("UPDATE … FROM は、相手が数行に決まっていれば表を全部読まない", () => {
  for (const [name, sql] of [
    ["Drizzle 風のまとめ更新", "UPDATE big SET v = x.column2 FROM (VALUES (5, 'a'), (900, 'b')) AS x WHERE x.column1 = big.id"],
    ["索引で引く相手", "UPDATE big SET v = src.v FROM src WHERE src.grp = 7 AND big.id = src.big_id"],
    ["更新する側が絞れている", "UPDATE big SET v = src.v FROM src WHERE big.id = 42 AND src.big_id = big.id"],
    ["SET の副問い合わせ", "UPDATE big SET (v, w) = (SELECT v, grp FROM src WHERE src.big_id = big.id) WHERE id IN (3, 4)"],
  ] as const)
    it(name, async () => {
      const probe = new StorageProbe();
      const c = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions: 2, coprocessorRunner: runV2Coprocessor, storageProbe: probe });
      try {
        const e = new SqlEngine(c.client);
        await e.run("CREATE TABLE big (id INTEGER PRIMARY KEY, v TEXT, w)");
        await e.run("CREATE TABLE src (id INTEGER PRIMARY KEY, grp INTEGER, big_id INTEGER, v TEXT)");
        await e.run("CREATE INDEX src_grp ON src (grp)");
        await e.run("CREATE INDEX src_big ON src (big_id)");
        await e.run(`INSERT INTO big VALUES ${Array.from({ length: 1000 }, (_, i) => `(${i}, 'v', 0)`).join(", ")}`);
        await e.run(`INSERT INTO src VALUES ${Array.from({ length: 1000 }, (_, i) => `(${i}, ${i % 200}, ${i}, 's${i}')`).join(", ")}`);
        probe.reset();
        c.resetRpcStats();
        await e.run(sql);
        expect(probe.accesses.reduce((n, a) => n + a.rows.length, 0)).toBeLessThanOrEqual(60);
      } finally {
        c.close();
      }
    });
});
