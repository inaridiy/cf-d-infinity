// 長い式と深い入れ子を、決まった上限まで受け取ること。上限を超えた文は、その時のスタックの残りによらず、いつも同じ誤りになる。
import { DatabaseSync } from "node:sqlite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { MAX_NESTING } from "../src/sql/parser";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { SimCluster } from "./sim/sim-cluster";

const SETUP = [
  "CREATE TABLE t(id INTEGER PRIMARY KEY, x, y)",
  "INSERT INTO t VALUES(-900000000000000000, 1, 'a'), (1, 2, 'b'), (2, NULL, 'c'), (900000000000000000, 0, 'd')",
];
const FORMS: Record<string, (e: string) => string> = {
  select: (e) => `SELECT id, ${e} FROM t ORDER BY id`,
  where: (e) => `SELECT id FROM t WHERE ${e} ORDER BY id`,
  group: (e) => `SELECT ${e}, count(*) FROM t GROUP BY 1 ORDER BY 1`,
  update: (e) => `UPDATE t SET y = y WHERE ${e} RETURNING id`,
};
const rep = (n: number, f: (i: number) => string) => Array.from({ length: n }, (_, i) => f(i)).join("");

describe("式の高さと入れ子の上限", () => {
  const oracle = new DatabaseSync(":memory:");
  let c: SimCluster<V2CoprocessorPlan>;
  let engine: SqlEngine;
  beforeAll(async () => {
    c = new SimCluster({ seed: 7, regions: 4, splitTables: [1], coprocessorRunner: runV2Coprocessor });
    engine = new SqlEngine(c.client);
    for (const sql of SETUP) {
      oracle.exec(sql);
      await c.run(engine.run(sql));
    }
  });
  afterAll(() => {
    c.close();
    oracle.close();
  });

  const mine = async (sql: string): Promise<unknown> => {
    try {
      const { rows } = await c.run(engine.run(sql));
      return rows.map((r) => r.map((v) => (v === null ? null : v.tag === "int" ? Number(v.value) : v.value)));
    } catch (e) {
      return (e as Error).message;
    }
  };
  const sqlite = (sql: string): unknown => {
    try {
      const st = oracle.prepare(sql);
      st.setReturnArrays(true);
      st.setReadBigInts(true);
      return (st.all() as unknown as unknown[][]).map((r) => r.map((v) => (typeof v === "bigint" ? Number(v) : v)));
    } catch (e) {
      return (e as Error).message;
    }
  };

  // ORM が作る長い条件。999 項までは SQLite と同じ結果、1,001 項は SQLite と同じ誤り。
  const chains: Record<string, (n: number) => string> = {
    or: (n) => `x = 0${rep(n - 2, (i) => ` OR id = ${i + 2}`)}`,
    and: (n) => `x${rep(n - 1, (i) => ` AND ${i + 1}`)}`,
    "and with NULL": (n) => `1${rep(n - 1, (i) => (i === 500 ? " AND x" : " AND 1"))}`,
    "plus and minus": (n) => `x${rep(n - 1, (i) => (i % 2 ? " - 1" : " + 2"))}`,
    concat: (n) => `y${rep(n - 1, () => " || 'z'")}`,
  };
  for (const [name, chain] of Object.entries(chains)) {
    for (const [form, f] of Object.entries(FORMS)) {
      it(`${name} の長い連なり (${form})`, async () => {
        const ok = f(chain(999));
        expect(Array.isArray(sqlite(ok))).toBe(true);
        expect(await mine(ok)).toEqual(sqlite(ok));
        const over = f(chain(1003));
        expect(sqlite(over)).toBe("Expression tree is too large (maximum depth 1000)");
        expect(await mine(over)).toBe(sqlite(over));
      });
    }
  }

  it("複合 SELECT は 500 項まで", async () => {
    const sql = (n: number) => `SELECT 0${rep(n - 1, (i) => ` UNION ALL SELECT ${i + 1}`)}`;
    expect(await mine(sql(500))).toEqual(sqlite(sql(500)));
    expect(sqlite(sql(501))).toBe("too many terms in compound SELECT");
    expect(await mine(sql(501))).toBe(sqlite(sql(501)));
  });

  // 上限ちょうどまでは通り、1 つ深いと資源の上限の誤りになる形。SQLite の上限は形によって違うので、値は手前の深さで比べる。
  const nestings: Record<string, (n: number) => string> = {
    paren: (n) => "(".repeat(n) + "x" + " + 1)".repeat(n),
    function: (n) => "abs(".repeat(n) + "x" + ")".repeat(n),
    subquery: (n) => "(SELECT ".repeat(n) + "x" + ")".repeat(n),
    case: (n) => "CASE WHEN x THEN ".repeat(n) + "1" + " END".repeat(n),
    not: (n) => "NOT ".repeat(n) + "x",
    equality: (n) => "x" + " = 1".repeat(n),
    is: (n) => "x" + " IS 1".repeat(n),
    between: (n) => "x" + " BETWEEN 0 AND 1".repeat(n),
    collate: (n) => "x" + " COLLATE nocase".repeat(n),
    "paren and equality": (n) => "(".repeat(n / 2) + "x" + " = 1)".repeat(n / 2),
  };
  for (const [name, nest] of Object.entries(nestings)) {
    it(`入れ子は ${MAX_NESTING} まで (${name})`, async () => {
      for (const f of Object.values(FORMS)) {
        expect(await mine(f(nest(20)))).toEqual(sqlite(f(nest(20))));
        expect(await mine(f(nest(MAX_NESTING)))).toBeInstanceOf(Array);
        expect(await mine(f(nest(MAX_NESTING + 2)))).toMatch(/^resource limit exceeded: expressions are nested more than 250 deep/);
      }
    });
  }
});
