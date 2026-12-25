// ORDER BY のない `INSERT … SELECT` は、SQLite が表を読む順に rowid を振る。D∞ の表の本体はハッシュの順に並ぶので、そのまま
// 入れると番号がハッシュの順になり、保存された後では直せない (src/sql/key-order.ts)。
//
// 比べるのは番号の順だけである (D∞ は、取り消した取引が使った番号を飛ばす)。SQLite の順は、索引の選び方で変わる。ここでは選びようのない形 (索引のない表、向きの決まる結合、等値で絞る索引) だけを比べる。

import { describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { DiffWorld, seedRange } from "./sim/diff-world";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";
import { SeededRng } from "./sim/virtual-runtime";

describe("INSERT … SELECT は SQLite と同じ順に番号を振る", () => {
  for (const seed of seedRange(16))
    it(`seed ${seed}`, async () => {
      const w = new DiffWorld(seed);
      try {
        const rng = new SeededRng(seed * 23 + 9);
        const pick = <T>(xs: readonly T[]): T => xs[rng.int(0, xs.length)]!;
        const rows = (n: number, row: (i: number) => string) => Array.from({ length: n }, (_, i) => row(i + 1)).join(", ");
        const word = () => pick(["'a'", "'B'", "'b'", "'c'", "'d'", "1", "2.5", "NULL"]);
        await w.checkAll([
          "CREATE TABLE t (a INTEGER PRIMARY KEY, g INTEGER, v)",
          "CREATE TABLE s (k INTEGER, z TEXT)",
          "CREATE TABLE r (x TEXT, y INTEGER, PRIMARY KEY (x DESC, y)) WITHOUT ROWID",
          "CREATE TABLE h (a INTEGER PRIMARY KEY, g INTEGER, v)",
          "CREATE INDEX h_g ON h (g)",
          `INSERT INTO t VALUES ${rows(14, (i) => `(${i * 3 - rng.int(0, 3)}, ${pick(["0", "1", "2", "3", "NULL"])}, ${word()})`)}`,
          `INSERT INTO s VALUES ${rows(8, () => `(${rng.int(0, 5)}, ${pick(["'p'", "'q'", "'P'", "'r'"])})`)}`,
          `INSERT INTO r VALUES ${rows(9, (i) => `('${"abc"[i % 3]}', ${i * 7 % 10})`)}`,
          "INSERT INTO h SELECT * FROM t",
        ]);
        // SQLite の計画が 1 つに決まる元だけを並べる。等値の結合は、使う列まで含む自動索引で引かれて列の順になるので、範囲の条件に
        // する。索引と主キーの列で組にしたり並べたりすると、その索引の順に読まれるので、`keyed` では避ける。
        const from = () =>
          pick([
            { source: "t", x: "t.g", y: "t.v" },
            { source: "t", x: "t.a", y: "t.v", keyed: true },
            { source: "s", x: "s.k", y: "s.z" },
            { source: "r", x: "r.y", y: "r.x", keyed: true },
            { source: "h WHERE g = 1", x: "g", y: "v", keyed: true },
            { source: "h WHERE g = 2 AND a > 5", x: "a", y: "v", keyed: true },
            { source: "t WHERE a > 9", x: "v", y: "g" },
            { source: "t WHERE g IN (1, 2)", x: "g", y: "v" },
            { source: "t WHERE t.g IN (SELECT k FROM s)", x: "t.g", y: "t.v" },
            { source: "t WHERE EXISTS (SELECT 1 FROM s WHERE s.k = t.g)", x: "t.g", y: "t.v" },
            { source: "t CROSS JOIN s", x: "t.v", y: "s.z" },
            { source: "t LEFT JOIN s ON s.k > t.g", x: "t.v", y: "s.z" },
            { source: "s LEFT JOIN t ON s.k > t.g AND t.a > 4", x: "s.z", y: "t.v" },
            { source: "r CROSS JOIN s ON s.k > r.y", x: "r.x", y: "s.z", keyed: true },
            { source: "(SELECT v AS q, g FROM t WHERE a > 3) AS d", x: "d.q", y: "d.g" },
            { source: "(SELECT v AS q, g FROM t WHERE a > 3) AS d LEFT JOIN s ON s.k < d.g", x: "d.q", y: "s.z" },
            { source: "(SELECT DISTINCT g FROM t) AS d LEFT JOIN s ON s.k < d.g", x: "d.g", y: "s.z" },
            // 結合に置いた導出表の ORDER BY を、SQLite は捨てる (外側に窓関数があるときだけは残す)。
            { source: "(SELECT v AS q, g FROM t ORDER BY v DESC) AS d CROSS JOIN s", x: "d.q", y: "s.z", keyed: true },
            { source: "t, json_each('[3, 1, 2]') AS j", x: "t.v", y: "j.value" },
          ] as const);
        const select = (): string => {
          const { source, x, y, ...rest } = from();
          const plain = [() => `SELECT ${x}, ${y} FROM ${source}`, () => `SELECT ${y}, ${x} FROM ${source}`, () => `SELECT ${x}, (SELECT count(*) FROM s WHERE s.k = ${x}) FROM ${source}`];
          if ("keyed" in rest) return pick(plain)();
          return pick([
            ...plain,
            () => `SELECT DISTINCT ${x}, ${y} FROM ${source}`,
            () => `SELECT ${x}, count(*) FROM ${source} GROUP BY ${x}`,
            () => `SELECT ${y}, count(*) FROM ${source} GROUP BY ${y}, ${x}`,
            () => `SELECT ${x}, ${y} FROM ${source} ORDER BY ${pick([x, y])}${pick(["", " DESC"])}`,
            () => `SELECT ${x}, row_number() OVER (ORDER BY ${y}) FROM ${source}`,
            () => `SELECT ${x}, count(*) OVER (PARTITION BY ${y} ORDER BY ${x} DESC) FROM ${source}`,
          ])();
        };
        await w.check("CREATE TABLE w (id INTEGER PRIMARY KEY, p, q, u UNIQUE)");
        for (let i = 0; i < 30; i++) {
          await w.check("BEGIN");
          if (i % 3 === 0) await w.checkAll(["INSERT INTO t VALUES (100, 1, 'new'), (0, NULL, 'b')", "DELETE FROM s WHERE k = 1"]);
          const plain = select();
          const source = pick([
            plain,
            plain,
            `SELECT * FROM (${select()}) AS o`,
            ...(/ ORDER BY | OVER /.test(plain) ? [] : [`${plain} ${pick(["UNION ALL", "UNION", "EXCEPT", "INTERSECT"])} SELECT g, v FROM t`, `WITH c AS (${plain}) SELECT * FROM c`]),
          ]);
          await w.check(`INSERT INTO w (p, q) ${source}`);
          await w.check(`SELECT row_number() OVER (ORDER BY id), p, q FROM w ORDER BY id -- ${source}`, [], { ignoreColumnNames: true });
          await w.check(`INSERT OR IGNORE INTO w (p, u) SELECT v, g FROM t`);
          await w.check("SELECT row_number() OVER (ORDER BY id), p, u FROM w WHERE u IS NOT NULL ORDER BY id");
          await w.check("ROLLBACK");
        }
      } finally {
        w.close();
      }
    });

  it("LIMIT のある文と、索引で絞る文は、並べるために表を全部は読まない", async () => {
    const probe = new StorageProbe();
    const c = new SimCluster<V2CoprocessorPlan>({ seed: 2, regions: 2, coprocessorRunner: runV2Coprocessor, storageProbe: probe });
    try {
      const e = new SqlEngine(c.client);
      await e.run("CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, v TEXT)");
      await e.run("CREATE INDEX t_g ON t (g)");
      await e.run("CREATE TABLE w (id INTEGER PRIMARY KEY, v TEXT)");
      await e.run(`INSERT INTO t VALUES ${Array.from({ length: 1000 }, (_, i) => `(${i}, ${i % 200}, 'v${i}')`).join(", ")}`);
      for (const [sql, max] of [
        ["INSERT INTO w (v) SELECT v FROM t LIMIT 5", 200],
        ["INSERT INTO w (v) SELECT v FROM t WHERE g = 7", 20],
        ["INSERT INTO w (v) SELECT v FROM t WHERE id IN (5, 900, 30)", 6],
        ["INSERT INTO w (v) SELECT v FROM t", 1000],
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
