// 定数を CAST・COLLATE・導出表の列で包んでも、値だけを書いたときと同じ索引の区間を読むこと (規則 2) と、答えが SQLite と同じこと。
//
// 包みは親和性と照合を比較に伝えるので、値だけに直せるのは、比べる相手に対して効かないときに限る。`WHERE id = CAST(? AS INTEGER)` は
// 直せるが、TEXT の列に対する CAST(... AS INTEGER) や、照合の違う COLLATE は直せない。TRIGGER の NEW.c も、列の照合を持つ同じ形の包みである。

import { describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlInt, sqlText } from "../src/value";
import { withEnv } from "./schema-env";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";

const VALUES = ["NULL", "0", "1", "2", "-1", "1.0", "1.5", "'1'", "'1.0'", "'a'", "'A'", "'b'", "''", "x'31'", "x'61'", "9007199254740993", "'1e0'"];
const COLUMNS = { i: "INTEGER", r: "REAL", n: "NUMERIC", t: "TEXT", tn: "TEXT COLLATE NOCASE", b: "BLOB", z: "" };
const WRAPPERS: readonly ((v: string) => string)[] = [
  (v) => `CAST(${v} AS INTEGER)`, (v) => `CAST(${v} AS TEXT)`, (v) => `CAST(${v} AS NUMERIC)`, (v) => `CAST(${v} AS BLOB)`,
  (v) => `${v} COLLATE NOCASE`, (v) => `(SELECT x FROM (SELECT ${v} AS x))`, (v) => `CAST(${v} COLLATE RTRIM AS TEXT)`,
];

describe("包んだ定数との比較", () => {
  it.each(Object.keys(COLUMNS))("列 %s: 索引があっても、答えは SQLite と同じ", (c) =>
    withEnv(9801, async (env) => {
      const names = Object.keys(COLUMNS);
      await env.same(
        `CREATE TABLE k(id INTEGER PRIMARY KEY, ${Object.entries(COLUMNS).map(([n, type]) => `${n} ${type}`).join(", ")})`,
        `CREATE INDEX kc ON k(${c})`, `CREATE INDEX kn ON k(${c} COLLATE NOCASE)`,
        `INSERT INTO k(${names.join(", ")}) VALUES ${VALUES.map((v) => `(${names.map(() => v).join(", ")})`).join(", ")}`,
      );
      const failures: string[] = [];
      for (const wrap of WRAPPERS)
        for (const v of VALUES) {
          const e = wrap(v);
          for (const p of [`${c} = ${e}`, `${e} > ${c}`, `${c} IS ${e}`, `${c} IN (${e}, ${v})`, `${c} BETWEEN ${e} AND ${wrap("'b'")}`]) {
            const d = await env.diff(`SELECT id FROM k WHERE ${p} ORDER BY id`);
            if (d) failures.push(d);
          }
        }
      expect(failures).toEqual([]);
    }));

  it("値だけに直せるものは、当たる行だけを読む", async () => {
    const probe = new StorageProbe();
    const c = new SimCluster<V2CoprocessorPlan>({ seed: 3, regions: 1, coprocessorRunner: runV2Coprocessor, storageProbe: probe });
    try {
      await c.run((async () => {
        const e = new SqlEngine(c.client);
        await e.run("CREATE TABLE k(id INTEGER PRIMARY KEY, t TEXT, n INTEGER)");
        await e.run("CREATE INDEX kt ON k(t)");
        await e.run("CREATE INDEX kv ON k(n)");
        await e.run(`INSERT INTO k VALUES ${Array.from({ length: 400 }, (_, i) => `(${i}, 'T${i}', ${i})`).join(", ")}`);
        const seeks: readonly (readonly [string, Parameters<SqlEngine["run"]>[1]])[] = [
          ["id = CAST(? AS INTEGER)", [sqlText("7")]], ["CAST(? AS INTEGER) = id", [sqlText("7")]], ["id IN (CAST(? AS INTEGER), CAST(? AS TEXT))", [sqlText("7"), sqlInt(8n)]],
          ["n BETWEEN CAST(? AS INTEGER) AND CAST(? AS INTEGER)", [sqlText("7"), sqlInt(9n)]], ["t = CAST(? AS TEXT)", [sqlText("T7")]], ["t = ? COLLATE BINARY", [sqlText("T7")]], ["n = CAST(? AS REAL) OR n = CAST(? AS TEXT)", [sqlInt(0n), sqlInt(7n)]],
        ];
        for (const [where, params] of seeks) {
          probe.reset();
          const { rows } = await e.run(`SELECT id FROM k WHERE ${where}`, params);
          expect(rows.length, where).toBeGreaterThan(0);
          expect(probe.accesses.reduce((n, a) => n + a.rows.length, 0), where).toBeLessThanOrEqual(10);
        }
      })());
    } finally {
      c.close();
    }
  });
});
