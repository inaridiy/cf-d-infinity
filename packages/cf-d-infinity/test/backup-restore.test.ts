// バックアップと復元 (I8、Q12)。シミュレータで、取ったバックアップを別のクラスタへ戻し、SQLite と比べる。
import { describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { sleep } from "../src/runtime";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import type { SqlValue } from "../src/value";
import { compareStrictResults, SqliteOracle } from "./oracle/sqlite-oracle";
import { show } from "./sim/diff-world";
import { SimCluster } from "./sim/sim-cluster";

export type Cluster = SimCluster<V2CoprocessorPlan>;
export const cluster = (opts: ConstructorParameters<typeof SimCluster<V2CoprocessorPlan>>[0] = {}): Cluster =>
  new SimCluster<V2CoprocessorPlan>({ coprocessorRunner: runV2Coprocessor, ...opts });

/** 同じ問い合わせの答えが SQLite と一致することを確かめる。 */
export async function same(engine: SqlEngine, oracle: SqliteOracle, sql: string, params: readonly SqlValue[] = []) {
  const want = oracle.run(sql, params);
  const got = await engine.run(sql, params);
  const cmp = compareStrictResults(want, got, { sortMode: /\border\s+by\b/i.test(sql) ? "nosort" : "rowsort", checkColumnNames: false });
  if (!cmp.ok) throw new Error(`${sql}\n${cmp.diff}\nSQLite: ${show(want.rows).slice(0, 600)}\nD∞:     ${show(got.rows).slice(0, 600)}`);
}
/** 戻す先のクラスタ。時計は、取った側より後から始める (復元は、バックアップより後に行う)。 */
export async function emptyCluster(source: Cluster, opts: ConstructorParameters<typeof SimCluster<V2CoprocessorPlan>>[0] = {}) {
  const target = cluster({ regions: 1, backups: source.backups, prefix: "new", ...opts });
  await target.run(sleep(target.rt, source.rt.now() + 1000));
  return target;
}

describe("バックアップと復元", () => {
  it("取ったバックアップを、Region の数が違う別のクラスタへ戻すと、同じ表と索引になる", async () => {
    const source = cluster({ seed: 7, regions: 4, prefix: "old" });
    const sql = new SqlEngine(source.client);
    const oracle = new SqliteOracle();
    const both = async (text: string, params: readonly SqlValue[] = []) => {
      oracle.run(text, params);
      await sql.run(text, params);
    };
    try {
      await both("CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT, n INT)");
      await both("CREATE INDEX t_n ON t(n)");
      await both("CREATE TABLE u(k TEXT PRIMARY KEY, v TEXT) WITHOUT ROWID");
      for (let i = 0; i < 200; i++)
        await both("INSERT INTO t(name, n) VALUES(?, ?)", [{ tag: "text", value: "row" + i }, { tag: "int", value: BigInt(i % 7) }]);
      await both("INSERT INTO u VALUES('a','1'),('b','2')");
      await both("DELETE FROM t WHERE id % 10 = 0");
      const info = await source.run(source.backup({ partBytes: 1024 }).backup("first"));
      expect(info).toMatchObject({ id: "first", state: "complete", sourcePrefix: "old" });
      expect(await source.backup().list()).toEqual([info]);
      // 取った後の書込は、バックアップに入らない。
      await sql.run("UPDATE t SET n = 99");

      const target = await emptyCluster(source, { seed: 8 });
      try {
        const restored = await target.run(target.restorer().restore("first", { regions: 3 }));
        expect(restored).toMatchObject({ rows: info.rows, regions: 3 });
        expect(target.meta.routes().map((r) => r.regionId)).toEqual(["restore-first-0", "restore-first-1", "restore-first-2"]);
        const back = new SqlEngine(target.newWorker());
        const checks = [
          "SELECT * FROM t ORDER BY id",
          "SELECT id FROM t WHERE n = 3 ORDER BY id",
          "SELECT n, count(*) FROM t GROUP BY n ORDER BY n",
          "SELECT * FROM u ORDER BY k",
          "SELECT name, sql FROM sqlite_master ORDER BY name",
        ];
        for (const q of checks) await same(back, oracle, q);
        // 戻した後の書込は、戻した行を上書きし、新しい rowid は戻した行と重ならない。
        for (const text of ["UPDATE t SET name = 'x' WHERE id = 1", "INSERT INTO t(id, name, n) VALUES(10, 'again', 1)", "DELETE FROM u WHERE k = 'a'"]) {
          oracle.run(text);
          await back.run(text);
        }
        for (const q of checks) await same(back, oracle, q);
        // 自動で採番した rowid は、取った側が配った範囲より後になる (戻した行とも、消した行とも重ならない)。
        const { lastInsertRowid } = await back.run("INSERT INTO t(name, n) VALUES('new', 1)");
        expect(lastInsertRowid).toBeGreaterThan(200n);
        oracle.run("INSERT INTO t(id, name, n) VALUES(?, 'new', 1)", [{ tag: "int", value: lastInsertRowid! }]);
        for (const q of checks) await same(back, oracle, q);
        // 同じ id の復元は、済んでいれば何も変えない。別の id は断る。
        await target.run(target.restorer().restore("first"));
        for (const q of checks) await same(back, oracle, q);
      } finally {
        target.close();
      }
    } finally {
      source.close();
      oracle.close();
    }
  });
});
