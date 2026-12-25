// 書換えごとの決まった試験 (test/rewrite-*.test.ts) が使う小道具: 同じ文を D∞ と SQLite に流し、答えを比べ、
// D∞ が Region の SQLite から読んだ行と RPC を数える。表は d/・g/・u/ を別の Region に置く (本番と同じ分け方)。

import { expect } from "vitest";
import { KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX } from "../../src/codec/key";
import { ConflictError } from "../../src/errors";
import { runV2Coprocessor } from "../../src/exec/coprocessor";
import { SqlEngine } from "../../src/exec/engine";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import { SqliteOracle, compareStrictResults } from "../oracle/sqlite-oracle";
import { spansFromCuts } from "../sim/region-cuts";
import { SimCluster } from "../sim/sim-cluster";
import { StorageProbe } from "../sim/storage-probe";

export async function fixture(statements: readonly string[]) {
  const probe = new StorageProbe();
  const c = new SimCluster<V2CoprocessorPlan>({
    seed: 3,
    regionSpans: spansFromCuts([Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX), Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX)]),
    coprocessorRunner: runV2Coprocessor,
    storageProbe: probe,
  });
  const engine = new SqlEngine(c.client);
  const oracle = new SqliteOracle();
  for (const sql of statements) {
    oracle.db.exec(sql);
    await engine.run(sql);
  }
  /** 答えを SQLite と比べ (sorted でなければ行の順は問わない)、読んだ行と RPC を返す。 */
  const cost = async (sql: string, sorted = /ORDER BY/i.test(sql)) => {
    probe.reset();
    c.resetRpcStats();
    const got = await engine.run(sql);
    const cmp = compareStrictResults(oracle.run(sql), got, { sortMode: sorted ? "nosort" : "rowsort" });
    expect(cmp, `${sql}\n${cmp.diff ?? ""}`).toMatchObject({ ok: true });
    return {
      rows: probe.accesses.reduce((n, a) => n + a.rows.length, 0),
      rpcs: [...c.regionRpcCounts.values()].reduce((a, b) => a + b, 0),
      plan: (await engine.explain(sql)).physical,
    };
  };
  /**
   * 取引で read を読み、別の表に書いてから、別の接続が other を確定する。読んだ範囲に other が掛かっていれば、
   * 取引の確定は ConflictError になる (読んだものは取引の読取集合に入っている)。
   */
  const conflicts = async (read: string, other: string): Promise<boolean> => {
    const t = new SqlEngine(c.newClient());
    await t.begin();
    await t.run(read);
    await t.run("INSERT INTO marks VALUES (NULL)");
    await new SqlEngine(c.newClient()).run(other);
    try {
      await t.commit();
      return false;
    } catch (e) {
      if (e instanceof ConflictError) return true;
      throw e;
    }
  };
  /** D∞ と SQLite の両方で流す (答えは比べない)。 */
  const exec = async (sql: string) => {
    oracle.db.exec(sql);
    await engine.run(sql);
  };
  return { engine, exec, cost, conflicts, close: () => (oracle.close(), c.close()) };
}

/** `INSERT INTO t VALUES ...` を 300 行ずつに分ける。 */
export function inserts(table: string, n: number, row: (i: number) => string): string[] {
  const out: string[] = [];
  for (let at = 0; at < n; at += 300)
    out.push(`INSERT INTO ${table} VALUES ${Array.from({ length: Math.min(300, n - at) }, (_, k) => row(at + k + 1)).join(", ")}`);
  return out;
}

/** 親 600 行、子 1,800 行 (親ごとに 3 行)。子の g は 3 通りで、どの値も 600 行に当たる。 */
export const SCHEMA: readonly string[] = [
  "CREATE TABLE marks (id INTEGER PRIMARY KEY)",
  "CREATE TABLE p (id INTEGER PRIMARY KEY, email TEXT NOT NULL, name TEXT, g INTEGER, at INTEGER NOT NULL)",
  "CREATE UNIQUE INDEX p_email ON p (email)",
  "CREATE INDEX p_name ON p (name)",
  "CREATE INDEX p_g_at ON p (g, at)",
  "CREATE INDEX p_at ON p (at)",
  "CREATE TABLE c (id INTEGER PRIMARY KEY, p INTEGER, at INTEGER NOT NULL, g INTEGER, body TEXT)",
  "CREATE INDEX c_p_at ON c (p, at)",
  "CREATE INDEX c_at ON c (at)",
  ...inserts("p", 600, (i) => `(${i}, 'e${i}@x', 'n${i % 200}', ${i % 3}, ${i * 10})`),
  ...inserts("c", 1_800, (i) => `(${i}, ${((i - 1) % 600) + 1}, ${i * 7}, ${i % 3}, 'b${i}')`),
];
