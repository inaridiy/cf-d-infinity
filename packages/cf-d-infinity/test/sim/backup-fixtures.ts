// バックアップと復元の試験 (backup-*・q12-*・restore-split) が共有する、クラスタの作り方と SQLite との比べ方。
import { runV2Coprocessor } from "../../src/exec/coprocessor";
import type { SqlEngine } from "../../src/exec/engine";
import { sleep } from "../../src/runtime";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import type { SqlValue } from "../../src/value";
import { compareStrictResults, type SqliteOracle } from "../oracle/sqlite-oracle";
import { show } from "./diff-world";
import { SimCluster } from "./sim-cluster";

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
