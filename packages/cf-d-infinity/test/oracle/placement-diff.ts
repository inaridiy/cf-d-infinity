// 同じ文の列を、node:sqlite と、置き方の違う D∞ に流して、文ごとに突き合わせる照合器。
//
// 置き方は 4 つ: 1 Region、表を 4 つに割った 4 Region、同じ 4 Region で全ての文を 1 つの取引の中で実行するもの、メモリ内の
// 参照実装。値は記憶クラスまで、誤りは文言と種類 (制約違反かそれ以外か) まで比べる。D∞ が `unsupported:` で断る文は、
// 呼び出し側が `refused` で明示しない限り失敗にする。

import { expect } from "vitest";
import { ConstraintError, SqlError, UnsupportedError } from "../../src/errors";
import { runV2Coprocessor } from "../../src/exec/coprocessor";
import { SqlEngine } from "../../src/exec/engine";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import type { SqlValue } from "../../src/value";
import { indexDiff, strayEntries } from "../sim/ddl-oracles";
import { InMemTxnClient } from "../sim/inmem-txn";
import { SimCluster } from "../sim/sim-cluster";
import { SqliteOracle, compareStrictResults, formatStrictValue } from "./sqlite-oracle";

export type Outcome =
  | { readonly rows: SqlValue[][]; readonly columns: string[] }
  | { readonly error: string; readonly kind: "constraint" | "sql" | "unsupported" | "other" };

const show = (o: Outcome) =>
  "error" in o ? `${o.kind}: ${o.error}` : JSON.stringify(o.rows.map((r) => r.map(formatStrictValue)));

/** SQLite の結果コードの下位 8 ビットが 19 (SQLITE_CONSTRAINT) なら制約違反。 */
function oracleOutcome(oracle: SqliteOracle, sql: string): Outcome {
  try {
    return oracle.run(sql);
  } catch (e) {
    const { errcode, message } = e as { errcode?: number; message: string };
    return { error: message, kind: ((errcode ?? 0) & 0xff) === 19 ? "constraint" : "sql" };
  }
}

async function engineOutcome(run: () => Promise<{ columns: string[]; rows: SqlValue[][] }>): Promise<Outcome> {
  try {
    return await run();
  } catch (e) {
    const kind =
      e instanceof ConstraintError ? "constraint" : e instanceof UnsupportedError ? "unsupported" : e instanceof SqlError ? "sql" : "other";
    return { error: (e as Error).message, kind };
  }
}

/** 2 つの結果の違い。同じなら null。ORDER BY のない結果は行の順を問わない。 */
function difference(sql: string, want: Outcome, got: Outcome): string | null {
  const same =
    "error" in want || "error" in got
      ? "error" in want && "error" in got && want.error === got.error && want.kind === got.kind
      : compareStrictResults(want, got, { sortMode: /\border\s+by\b/i.test(sql) ? "nosort" : "rowsort" }).ok;
  return same ? null : `sqlite: ${show(want)}\n  d∞:     ${show(got)}`;
}

export interface PlacementDiffOptions {
  readonly seed?: number;
  /** SQLite は受け付けるが D∞ が文の形で断る文。どの置き方でも `unsupported:` になることを確かめ、SQLite には流さない。 */
  readonly refused?: readonly string[];
}

/** 文を順に流し、違えば文と置き方を添えて失敗させる。最後に、公開中の全ての索引が表の行と一致することも確かめる。 */
export async function expectSameEverywhere(statements: readonly string[], opts: PlacementDiffOptions = {}): Promise<Outcome[]> {
  const { seed = 1 } = opts;
  const oracle = new SqliteOracle();
  const nowMs = () => Date.now();
  const sim = (n: 1 | 4) =>
    new SimCluster<V2CoprocessorPlan>({
      seed: seed + n, regions: n, coprocessorRunner: runV2Coprocessor, maxBatchRows: 3,
      ...(n > 1 ? { splitTables: [1, 2, 3, 4] } : {}),
    });
  const clusters = [sim(1), sim(4), sim(4)];
  const inmem = new SqlEngine(new InMemTxnClient(), { nowMs });
  const engines = clusters.map((c) => new SqlEngine(c.client, { nowMs }));
  const targets = [
    { name: "1 Region", run: (sql: string) => clusters[0]!.run(engines[0]!.run(sql)) },
    { name: "4 Region", run: (sql: string) => clusters[1]!.run(engines[1]!.run(sql)) },
    { name: "4 Region の 1 つの取引", run: (sql: string) => clusters[2]!.run(engines[2]!.run(sql)) },
    { name: "メモリ内", run: (sql: string) => inmem.run(sql) },
  ];
  const outcomes: Outcome[] = [];
  const step = async (sql: string) => {
    const want = oracleOutcome(oracle, sql);
    outcomes.push(want);
    for (const t of targets) {
      const got = await engineOutcome(() => t.run(sql));
      const diff = difference(sql, want, got);
      if (diff) expect.fail(`[seed ${seed}] ${t.name}: ${sql}\n  ${diff}\n  これまでの文:\n${statements.slice(0, outcomes.length).join(";\n")}`);
    }
  };
  try {
    await targets[2]!.run("BEGIN");
    for (const sql of statements) await step(sql);
    for (const sql of opts.refused ?? [])
      for (const t of targets) {
        const got = await engineOutcome(() => t.run(sql));
        expect("error" in got && got.kind, `${t.name}: ${sql} → ${show(got)}`).toBe("unsupported");
      }
    await targets[2]!.run("COMMIT");
    // 取引を確定した後も、同じ行が見える。
    for (const { name } of oracle.run("SELECT name FROM sqlite_schema WHERE type = 'table'").rows.map(([v]) => ({ name: v! })))
      await step(`SELECT * FROM "${String(name.value)}"`);
    for (const [i, c] of clusters.entries()) {
      for (const t of c.meta.getCatalog().tablesById.values())
        for (const index of t.indexes)
          expect(indexDiff(c, t.name.toLowerCase(), index.name), `${targets[i]!.name}: ${t.name}.${index.name}`).toMatchObject({ missing: 0, orphans: 0 });
      expect(strayEntries(c), targets[i]!.name).toBe(0);
    }
    return outcomes;
  } finally {
    oracle.close();
    for (const c of clusters) c.close();
  }
}
