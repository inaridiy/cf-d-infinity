// RIGHT / FULL [OUTER] JOIN と、NATURAL / USING で 1 つになった列を SQLite と厳密に比べる。
//
// - 書き方ごとの答え・列名・誤り、USING で結んだ列の値と親和性・照合、`*` の開き方
// - 3〜4 表の乱数の結合 (種類・ON / USING / NATURAL・WHERE・集約・未確定の書込・4 通りの配置)
// - RIGHT は相手を索引で引き、FULL も WHERE で弱まれば索引で引く

import { describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { SqliteOracle, compareStrictResults } from "./oracle/sqlite-oracle";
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

describe("RIGHT / FULL JOIN は SQLite と同じ答えになる", () => {
  it("書き方ごとの答え・列名・誤り", () =>
    world(1, async (w) => {
      await w.checkAll([
        "CREATE TABLE a (id INTEGER, x TEXT, k)",
        "CREATE TABLE b (id INTEGER, y TEXT, k)",
        "CREATE TABLE c (id INTEGER, z TEXT, k COLLATE NOCASE)",
        "INSERT INTO a VALUES (1,'a1','p'),(2,'a2','q'),(3,'a3',NULL)",
        "INSERT INTO b VALUES (2,'b2','q'),(3,'b3','r'),(4,'b4',NULL)",
        "INSERT INTO c VALUES (4,'c4','P'),(2,'c2','q'),(5,'c5','s')",
      ]);
      await w.checkAll([
        "SELECT * FROM a RIGHT JOIN b ON a.id=b.id",
        "SELECT * FROM a FULL JOIN b ON a.id=b.id",
        "SELECT * FROM a FULL OUTER JOIN b USING(id)",
        "SELECT id, a.id, b.id, y FROM a FULL OUTER JOIN b USING(id)",
        "SELECT id, a.id, b.id FROM a RIGHT JOIN b USING(id)",
        "SELECT * FROM a NATURAL FULL JOIN b",
        "SELECT * FROM a NATURAL RIGHT JOIN b",
        "SELECT * FROM a FULL JOIN b USING(id) FULL JOIN c USING(id)",
        "SELECT id, a.id, b.id, c.id FROM a FULL JOIN b USING(id) FULL JOIN c USING(id)",
        "SELECT id, a.id, b.id, c.id FROM a FULL JOIN b USING(id) LEFT JOIN c USING(id)",
        "SELECT id, a.id, b.id, c.id FROM a LEFT JOIN b USING(id) RIGHT JOIN c USING(id)",
        "SELECT a.id, b.id, c.id FROM a LEFT JOIN b ON a.id=b.id RIGHT JOIN c ON c.id=b.id",
        "SELECT a.id, b.id, c.id FROM a RIGHT JOIN b ON a.id=b.id JOIN c ON c.id=b.id",
        "SELECT a.id, b.id, c.id FROM a, b RIGHT JOIN c ON c.id=b.id",
        "SELECT a.id, b.id, c.id FROM a RIGHT JOIN b ON 0 LEFT JOIN c ON c.id=b.id",
        "SELECT * FROM a RIGHT JOIN b",
        "SELECT * FROM a FULL JOIN b",
        "SELECT * FROM a FULL JOIN b ON 0",
        "SELECT * FROM a RIGHT JOIN b ON a.id=b.id AND b.id>2 WHERE a.id IS NULL",
        "SELECT * FROM a FULL JOIN b ON a.id=b.id AND a.id>2 AND b.k='r' WHERE b.id IS NOT NULL",
        "SELECT id FROM a FULL JOIN b USING(id) WHERE id > 1 ORDER BY id",
        "SELECT id FROM a FULL JOIN b USING(id) ORDER BY id DESC",
        "SELECT count(*), id FROM a FULL JOIN b USING(id) GROUP BY id",
        "SELECT rowid FROM a FULL JOIN b USING(id)",
        "SELECT a.rowid, b.rowid FROM a FULL JOIN b USING(id)",
        "SELECT k, a.k, c.k, k='P' FROM a FULL JOIN c USING(k)",
        "SELECT k, a.k, c.k, k='P' FROM c FULL JOIN a USING(k)",
        "SELECT k, typeof(k) FROM a RIGHT JOIN c USING(k) WHERE k='p'",
        "SELECT a.* FROM a FULL JOIN b USING(id)",
        "SELECT b.* FROM a FULL JOIN b USING(id)",
        "SELECT * FROM a FULL JOIN (SELECT * FROM b WHERE id>2) s USING(id)",
        "SELECT * FROM a FULL JOIN b USING(id, k)",
        "SELECT * FROM (a FULL JOIN b USING(id)) JOIN c USING(id)",
        "SELECT id FROM a JOIN b ON a.k=b.k",
        "SELECT id FROM a JOIN b USING(id)",
        "SELECT id, k FROM a JOIN b USING(id)",
        "SELECT id FROM a JOIN b USING(id) JOIN c ON c.z='c2'",
        "SELECT id FROM a JOIN b USING(id) JOIN c USING(id)",
        "SELECT (SELECT id) FROM a FULL JOIN b USING(id)",
        "SELECT 1 FROM a FULL JOIN b USING(id) WHERE EXISTS(SELECT 1 FROM c WHERE c.id=id)",
        "SELECT * FROM a OUTER JOIN b ON 1",
        "SELECT * FROM a LEFT OUTER JOIN b ON a.id=b.id WHERE b.id=2",
        "SELECT * FROM a NATURAL LEFT JOIN b",
        "SELECT * FROM a NATURAL JOIN b NATURAL JOIN c",
        "SELECT * FROM a LEFT RIGHT JOIN b ON 1",
        "SELECT * FROM a INNER OUTER JOIN b ON 1",
        "SELECT * FROM a CROSS LEFT JOIN b ON 1",
        "SELECT * FROM a RIGHT OUTER JOIN b ON a.id=b.id RIGHT OUTER JOIN c ON c.id=a.id",
        "SELECT * FROM a JOIN b USING(id) RIGHT JOIN c ON b.id=c.id AND a.id=c.id",
        "SELECT id FROM a FULL JOIN b USING(id) FULL JOIN c ON c.id=id",
        "SELECT * FROM a FULL JOIN b ON a.id=b.id JOIN c ON c.id = coalesce(a.id,b.id)",
        "SELECT * FROM (b JOIN c ON b.id=c.id) JOIN a ON a.id=b.id",
        "SELECT * FROM (b JOIN c ON b.id=c.id)",
        "SELECT id FROM a JOIN b ON a.id=b.id JOIN c USING(id)",
        "SELECT * FROM a JOIN b ON a.id=b.id JOIN c USING(id)",
        "SELECT * FROM a JOIN b ON a.id=b.id RIGHT JOIN c USING(id)",
        "SELECT * FROM a JOIN b ON a.id=b.id NATURAL RIGHT JOIN c",
        "SELECT * FROM a RIGHT JOIN b ON a.id=b.id JOIN c USING(id)",
        "SELECT * FROM a JOIN b ON a.id=b.id NATURAL JOIN c",
        "SELECT a.*, b.*, c.* FROM a LEFT JOIN b USING(id) FULL JOIN c USING(id)",
        "SELECT a.*, b.*, c.* FROM a FULL JOIN b USING(id) LEFT JOIN c USING(id)",
        "SELECT a.*, b.*, c.* FROM a RIGHT JOIN b USING(id) LEFT JOIN c USING(id)",
        "SELECT * FROM a RIGHT JOIN b USING(id) LEFT JOIN c USING(id)",
        "SELECT * FROM a NATURAL JOIN b USING(id)",
        "SELECT * FROM a NATURAL JOIN b ON 1",
        "SELECT * FROM a, b USING(id)",
        "SELECT * FROM a, b ON a.id=b.id",
        "SELECT * FROM a NATURAL CROSS JOIN b",
        "SELECT * FROM a FULL JOIN b USING(zz)",
        "SELECT * FROM a FULL JOIN b USING(x)",
        "SELECT * FROM a FULL JOIN b USING(id,id)",
        "SELECT max(id), id+1 FROM a FULL JOIN b USING(id)",
        "SELECT id FROM a FULL JOIN b USING(id) GROUP BY 1 HAVING id>1 ORDER BY id",
        "SELECT DISTINCT k FROM a FULL JOIN c USING(k) ORDER BY k",
        "SELECT (id), \"id\", id COLLATE NOCASE FROM a FULL JOIN b USING(id) ORDER BY 1 LIMIT 1",
        "SELECT * FROM a FULL JOIN b USING(id) WHERE a.id=2",
        "SELECT * FROM a FULL JOIN b USING(id) WHERE b.id=4 AND a.id IS NULL",
        "SELECT id = '2', a.id='2' FROM a FULL JOIN b USING(id) ORDER BY id",
        "SELECT * FROM a FULL JOIN b ON EXISTS(SELECT 1 FROM c WHERE c.id=a.id AND c.id=b.id)",
        "SELECT * FROM a RIGHT JOIN b ON EXISTS(SELECT 1 FROM c WHERE c.id=a.id AND c.id=b.id)",
        "SELECT * FROM (SELECT 1 AS p) RIGHT JOIN (SELECT 2 AS q) ON p=q",
        "SELECT * FROM a FULL JOIN b ON a.id=b.id WHERE a.x IS NOT NULL AND b.y IS NOT NULL",
        "SELECT * FROM a RIGHT JOIN b ON 1=1 WHERE 0",
        "SELECT count(*) FROM (SELECT * FROM a WHERE 0) FULL JOIN b ON 1",
        "SELECT count(*) FROM a FULL JOIN (SELECT * FROM b WHERE 0) ON 1",
        "SELECT count(*) FROM (SELECT * FROM a WHERE 0) RIGHT JOIN b ON 1",
        "SELECT count(*) FROM a RIGHT JOIN (SELECT * FROM b WHERE 0) ON 1",
        "SELECT a.rowid, a._rowid_, b.oid FROM a RIGHT JOIN b ON a.id=b.id",
        "SELECT a.id FROM a JOIN a USING(id)",
        "SELECT a.id FROM a RIGHT JOIN a USING(id)",
        "SELECT a.id FROM a JOIN a ON 1",
      ]);
      // 括弧で囲んだ結合の中の同じ名前の列を、SQLite は `id:1` のように呼ぶ。列名のほかは同じ。
      await w.checkAll(
        [
          "SELECT * FROM a JOIN (b RIGHT JOIN c ON b.id=c.id) ON a.id=b.id",
          "SELECT * FROM a LEFT JOIN (b FULL JOIN c ON b.id=c.id) ON a.id=b.id",
          "SELECT * FROM a JOIN (b JOIN c ON b.id=c.id) ON a.id=b.id",
          "SELECT * FROM a LEFT JOIN (b JOIN c ON b.id=c.id) ON a.id=b.id",
          "SELECT id FROM a LEFT JOIN (b JOIN c USING(id)) USING(id)",
          "SELECT * FROM a LEFT JOIN (b FULL JOIN c USING(id)) USING(id)",
          "SELECT * FROM a RIGHT JOIN (b FULL JOIN c USING(id)) USING(id)",
          "SELECT id,a.id,b.id,c.id FROM a RIGHT JOIN (b FULL JOIN c USING(id)) USING(id)",
          "SELECT id,a.id,b.id,c.id FROM a FULL JOIN (b FULL JOIN c USING(id)) USING(id)",
          "SELECT id,a.id,b.id,c.id FROM a FULL JOIN (b JOIN c USING(id)) USING(id)",
          "SELECT id FROM a FULL JOIN (b JOIN c ON b.id=c.id) USING(id)",
          "SELECT * FROM a FULL JOIN (b JOIN c ON b.id=c.id) USING(id)",
          "SELECT id FROM a RIGHT JOIN (b JOIN c ON b.id=c.id) USING(id)",
          "SELECT id FROM a LEFT JOIN (b JOIN c ON b.id=c.id) USING(id)",
          "SELECT id, b.id, c.id FROM a JOIN (b JOIN c ON b.id=c.id) USING(id)",
        ],
        { ignoreColumnNames: true },
      );
    }));

  it("USING で 1 つになった列の値・親和性・照合", () =>
    world(2, async (w) => {
      await w.checkAll([
        "CREATE TABLE a (id INTEGER, x TEXT, k)",
        "CREATE TABLE c (id TEXT, z TEXT, k TEXT COLLATE NOCASE)",
        "INSERT INTO a VALUES (1,'a1','p'),(2,'a2','q'),(3,'a3',NULL),(10,'e','w')",
        "INSERT INTO c VALUES ('4','c4','P'),('2','c2','q'),('5','c5','S')",
        "SELECT id, typeof(id), id='2', id=2, id='4', id<'3', id<3 FROM a FULL JOIN c USING(id)",
        "SELECT id, typeof(id), id='2', id=2, id='4', id<'3', id<3 FROM c FULL JOIN a USING(id)",
        "SELECT k, k='Q', k='s', k='W' FROM c FULL JOIN a USING(k)",
        "SELECT k, k='Q', k='s', k='W' FROM a FULL JOIN c USING(k)",
        "SELECT coalesce(c.k,a.k)='Q' FROM c FULL JOIN a USING(k)",
        "SELECT k FROM c FULL JOIN a USING(k) ORDER BY k",
        "SELECT coalesce(c.k,a.k) q FROM c FULL JOIN a USING(k) ORDER BY q",
        "SELECT DISTINCT k FROM (SELECT k FROM c FULL JOIN a USING(k) UNION ALL SELECT 'Q')",
        "SELECT k||'', count(*) FROM c FULL JOIN a USING(k) GROUP BY k",
        "SELECT k='Q', k<'R' FROM (SELECT k FROM c FULL JOIN a USING(k))",
        "SELECT id=2, id='2' FROM (SELECT id FROM a FULL JOIN c USING(id))",
        "SELECT id=2, id='2' FROM (SELECT coalesce(a.id,c.id) id FROM a FULL JOIN c USING(id))",
        "SELECT * FROM a FULL JOIN c USING(k) FULL JOIN (SELECT 'S' AS k UNION SELECT 'W') d USING(k)",
        "SELECT * FROM c FULL JOIN a USING(k) FULL JOIN (SELECT 'S' AS k UNION SELECT 'W') d USING(k)",
        "SELECT * FROM a FULL JOIN c USING(id) FULL JOIN (SELECT '5' AS id UNION SELECT '10') d USING(id)",
        "SELECT * FROM a RIGHT JOIN c USING(id) LEFT JOIN (SELECT '5' AS id UNION SELECT '10') d USING(id)",
        "SELECT * FROM a FULL JOIN c USING(id) FULL JOIN (SELECT 5 AS id UNION SELECT 10) d USING(id)",
        "SELECT group_concat(k) FROM (SELECT max(k) k FROM c FULL JOIN a USING(k))",
        "SELECT id FROM c FULL JOIN a USING(id) WHERE id IN (2, '4')",
        "SELECT id FROM c FULL JOIN a USING(id) WHERE id IN (SELECT id FROM c)",
      ]);
    }));

  // 括弧の結合は 1 つの表のように結ばれる。中の RIGHT / FULL の印を外の結合のものとして読むと、`a` が左の列でなくなる。
  // 4 表・3 つの結合の種類の全組合せで、修飾のない名前・`*`・`表.*`・曖昧の誤りを比べる。
  it("右の表が括弧の結合のとき、USING で 1 つになった列は外の結合の規則で決まる", () =>
    world(3, async (w) => {
      await w.checkAll([
        "CREATE TABLE a (k INT, av)",
        "CREATE TABLE b (k INT, bv)",
        "CREATE TABLE c (k INT, cv)",
        "CREATE TABLE d (k INT, dv)",
        "CREATE TABLE o (ov, k INT, oz)",
        "CREATE TABLE n (nv)",
        "INSERT INTO o VALUES (7,3,'o3'),(8,1,'o1')",
        "INSERT INTO n VALUES ('n')",
        "INSERT INTO a VALUES (1,'a1'),(3,'a3'),(4,'a4'),(NULL,'an')",
        "INSERT INTO b VALUES (2,'b2'),(3,'b3'),(NULL,'bn')",
        "INSERT INTO c VALUES (3,'c3'),(4,'c4'),(1,'c1'),(NULL,'cn')",
        "INSERT INTO d VALUES (1,'d1'),(5,'d5'),(3,'d3')",
      ]);
      const kinds = ["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"];
      const compare = (sql: string) => w.check(sql, [], { ordered: false, ignoreColumnNames: true });
      for (const x of kinds)
        for (const y of kinds) {
          for (const from of [
            `a ${x} (b ${y} c USING (k)) USING (k)`,
            `a NATURAL ${x} (b NATURAL ${y} c)`,
            `a ${x} (b ${y} c USING (k)) ON a.k = c.k`,
            `a ${x} (b ${y} c ON b.k = c.k) USING (k)`,
            // `*` の並びは、括弧の中では USING で 1 つになった列が先になる。
            `a ${x} (b ${y} o USING (k)) ON a.k = b.k`,
            `a ${x} (o ${y} b USING (k)) ON a.k = b.k`,
            `a ${x} (b ${y} o USING (k, ov)) ON a.k = b.k`,
            `a ${x} (c JOIN o ${y} b USING (k, ov)) ON a.k = b.k`,
            `a ${x} (n JOIN o ${y} b USING (k)) ON a.k = b.k`,
            `a ${x} (b JOIN n ${y} o USING (k)) ON a.k = b.k`,
          ])
            for (const cols of ["k", "*", "a.*", "b.*", "c.*, b.k", "a.k, b.k, c.k"]) await compare(`SELECT ${cols} FROM ${from}`);
          await compare(`SELECT * FROM a ${x} (b ${y} c USING (k)) ON k = 1`);
          for (const z of kinds)
            for (const from of [
              `a ${x} (b ${y} (c ${z} d USING (k)) USING (k)) USING (k)`,
              `a ${x} (b ${y} c USING (k)) USING (k) ${z} d USING (k)`,
              `(a ${x} b USING (k)) ${z} (c ${y} d USING (k)) USING (k)`,
            ])
              for (const cols of ["k, a.k, b.k, c.k, d.k", "*", "b.*, c.*"]) await compare(`SELECT ${cols} FROM ${from}`);
        }
    }));

  it("括弧の中で 1 つになった列を、外の USING が比べるときの親和性と照合", () =>
    world(4, async (w) => {
      const types = ["TEXT", "INTEGER", "", "TEXT COLLATE NOCASE"];
      for (const a of types)
        for (const b of types)
          for (const c of types) {
            await w.checkAll([
              "DROP TABLE IF EXISTS a",
              "DROP TABLE IF EXISTS b",
              "DROP TABLE IF EXISTS c",
              `CREATE TABLE a (k ${a}, av)`,
              `CREATE TABLE b (k ${b}, bv)`,
              `CREATE TABLE c (k ${c}, cv)`,
              "INSERT INTO a VALUES ('1',1),(2,2),('X',3)",
              "INSERT INTO b VALUES ('1',1),('x',2)",
              "INSERT INTO c VALUES ('2',1),(1,2),('X',3)",
            ]);
            for (const kind of ["LEFT", "RIGHT", "FULL"]) {
              await w.check(`SELECT av, bv, cv, k < 5 FROM a JOIN (b ${kind} JOIN c USING (k)) USING (k) ORDER BY 1, 2, 3`);
              await w.check(`SELECT av, bv, cv, k < 5 FROM a ${kind} JOIN b USING (k) JOIN c USING (k) ORDER BY 1, 2, 3`);
            }
          }
    }));

  for (const seed of seedRange(16))
    it(`乱数の結合 seed ${seed}`, () =>
      world(seed, async (w) => {
        const rng = new SeededRng(seed * 77 + 3);
        const pick = <T>(xs: readonly T[]) => xs[rng.int(0, xs.length)]!;
        const chance = (p: number) => rng.int(0, 100) < p;
        const val = () => pick(["1", "2", "3", "4", "5", "'2'", "'a'", "'A'", "NULL", "2.0"]);
        const tables = ["a", "b", "c", "d"];
        for (const t of tables) {
          const type = () => pick(["INTEGER", "TEXT", "TEXT COLLATE NOCASE", "", "REAL"]);
          const rows = rng.int(0, 8);
          await w.checkAll([
            `CREATE TABLE ${t} (pk INTEGER PRIMARY KEY, k ${type()}, j ${type()}, ${t}v)`.replace(chance(50) ? "pk INTEGER PRIMARY KEY, " : "\0", ""),
            ...(chance(50) ? [`CREATE INDEX ${t}_k ON ${t} (k)`] : []),
            ...(rows ? [`INSERT INTO ${t} (k, j, ${t}v) VALUES ${Array.from({ length: rows }, () => `(${val()}, ${val()}, ${val()})`).join(", ")}`] : []),
          ]);
        }
        const query = (): string => {
          const n = pick([2, 2, 3, 3, 4]);
          const used = tables.slice(0, n);
          let from = used[0]!;
          for (let i = 1; i < n; i++) {
            const t = used[i]!;
            const kind = pick(["RIGHT JOIN", "FULL JOIN", "FULL OUTER JOIN", "LEFT JOIN", "JOIN", "RIGHT OUTER JOIN"]);
            const left = pick(used.slice(0, i));
            const src = chance(15) ? `(SELECT * FROM ${t} WHERE k IS NOT NULL) AS ${t}` : t;
            const on = pick([
              () => `ON ${left}.k = ${t}.k`,
              () => `ON ${t}.j = ${left}.k AND ${t}.k <> ${val()}`,
              () => `ON ${left}.k = ${t}.k AND ${left}.j ${pick(["=", "<", "IS NOT"])} ${val()}`,
              () => `ON ${left}.j < ${t}.k`,
              () => `ON ${left}.k = ${t}.k OR ${t}.j IS NULL`,
              () => `ON EXISTS (SELECT 1 FROM a AS z WHERE z.k = ${t}.k AND z.j = ${left}.j)`,
              () => "USING (k)",
              () => "USING (k)",
              () => "USING (k, j)",
            ])();
            from = chance(8) ? `${from} NATURAL ${kind} ${src}` : `${from} ${kind} ${src} ${on}`;
          }
          // 後ろの 2 表を括弧に入れる。
          if (n > 2 && chance(25)) {
            const [t, u] = [used[n - 2]!, used[n - 1]!];
            const kind = () => pick(["RIGHT JOIN", "FULL JOIN", "LEFT JOIN", "JOIN"]);
            // 左が RIGHT / FULL だと、未修正の test/open/using-text-affinity-number.test.ts に当たる。
            const first = n === 4 ? `a ${pick(["JOIN", "LEFT JOIN"])} b USING (k)` : "a";
            const outer = pick(["USING (k)", "USING (k)", "USING (k, j)", `ON a.j = ${u}.k`]);
            from = `${first} ${kind()} (${t} ${kind()} ${u} ${pick(["USING (k)", `ON ${t}.k = ${u}.j`])}) ${outer}`;
          }
          const col = () => `${pick(used)}.${pick(["k", "j"])}`;
          const where = pick([
            () => "",
            () => "",
            () => ` WHERE ${col()} = ${val()}`,
            () => ` WHERE ${col()} IS NULL`,
            () => ` WHERE ${col()} IS NOT NULL AND ${col()} ${pick(["<", ">=", "!="])} ${val()}`,
            () => ` WHERE ${col()} > ${val()} OR ${col()} IS NULL`,
            () => ` WHERE k ${pick(["=", "<", "IS"])} ${val()}`,
            () => ` WHERE coalesce(${col()}, 1) = 1`,
          ])();
          return pick([
            () => `SELECT * FROM ${from}${where}`,
            () => `SELECT * FROM ${from}${where}`,
            () => `SELECT ${pick(used)}.*, ${col()} FROM ${from}${where}`,
            () => `SELECT k, ${col()}, ${col()} FROM ${from}${where}`,
            () => `SELECT count(*), count(${col()}), max(typeof(${col()})) FROM ${from}${where}`,
            // 2 と 2.0、'a' と 'A' が同じ群になるとき、どちらが k や max() として出るかは行の順で決まる。数と型だけを比べる。
            () => `SELECT count(*), count(k), count(${col()}) FROM ${from}${where} GROUP BY k`,
            () => `SELECT ${col()} AS q, ${col()} AS r, ${col()} AS s FROM ${from}${where} ORDER BY 1, 2, 3, hex(q), hex(r), hex(s), typeof(q), typeof(r), typeof(s) LIMIT 4`,
            () => `SELECT * FROM d WHERE k ${pick(["", "NOT "])}IN (SELECT ${col()} FROM ${from}${where})`,
            () => `SELECT dv, (SELECT count(*) FROM ${from} WHERE a.k = o.k) FROM d AS o`,
          ])();
        };
        // 曖昧な名前や同じ表の 2 度の参照は両方で誤りになる。誤りかどうかも比べる。
        for (let i = 0; i < 40; i++) {
          await w.check(query(), [], { ordered: false, ignoreColumnNames: true });
          if (i === 20) await w.checkAll(["BEGIN", "INSERT INTO a (k, j) VALUES (2, 3), (7, 7)", "DELETE FROM b WHERE k = 2", "UPDATE c SET k = 3 WHERE j IS NOT NULL"]);
          if (i === 32) await w.check(pick(["COMMIT", "ROLLBACK"]));
        }
      }));
});

describe("外部結合の費用", () => {
  it("RIGHT は相手を索引で引き、FULL も WHERE で弱まれば索引で引く。弱まらない FULL は両方を 1 度ずつ読む", async () => {
    const probe = new StorageProbe();
    const c = new SimCluster<V2CoprocessorPlan>({ seed: 3, regions: 2, coprocessorRunner: runV2Coprocessor, storageProbe: probe });
    const engine = new SqlEngine(c.client);
    const oracle = new SqliteOracle();
    try {
      for (const sql of [
        "CREATE TABLE u (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE p (id INTEGER PRIMARY KEY, uid INTEGER, body TEXT)",
        "CREATE INDEX p_uid ON p (uid)",
        `INSERT INTO u VALUES ${Array.from({ length: 400 }, (_, i) => `(${i}, 'n${i}')`).join(", ")}`,
        `INSERT INTO p VALUES ${Array.from({ length: 900 }, (_, i) => `(${i}, ${i % 450}, 'b${i}')`).join(", ")}`,
      ]) {
        oracle.run(sql);
        await engine.run(sql);
      }
      const cases: [string, number][] = [
        ["SELECT * FROM p RIGHT JOIN u ON p.uid = u.id WHERE u.id IN (3, 7)", 20],
        ["SELECT * FROM u RIGHT JOIN p ON p.uid = u.id WHERE p.id = 420", 8],
        ["SELECT * FROM u RIGHT JOIN p USING (id) WHERE id = 5", 8],
        ["SELECT * FROM u FULL JOIN p ON p.uid = u.id WHERE u.id = 9", 20],
        ["SELECT * FROM u FULL JOIN p ON p.uid = u.id WHERE p.id = 410", 8],
        ["SELECT * FROM u FULL JOIN p ON p.uid = u.id WHERE p.id = 410 AND u.name = 'x'", 8],
        ["SELECT count(*), count(u.id), count(p.id) FROM u FULL JOIN p ON p.uid = u.id", 1300],
      ];
      for (const [sql, max] of cases) {
        probe.reset();
        expect(compareStrictResults(oracle.run(sql), await engine.run(sql), { sortMode: "rowsort" }), sql).toMatchObject({ ok: true });
        expect(probe.accesses.reduce((n, a) => n + a.rows.length, 0), sql).toBeLessThanOrEqual(max);
      }
    } finally {
      oracle.close();
      c.close();
    }
  });
});
