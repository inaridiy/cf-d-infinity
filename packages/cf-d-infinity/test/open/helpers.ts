// test/open/ の再現で共有する小道具: SQLite オラクルと 1 / 4 Region の SimCluster に同じ文を流す。

import { runV2Coprocessor } from "../../src/exec/coprocessor";
import { SqlEngine } from "../../src/exec/engine";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import type { SqlValue } from "../../src/value";
import { SqliteOracle } from "../oracle/sqlite-oracle";
import { SimCluster } from "../sim/sim-cluster";

export async function onAll(setup: readonly string[], query: string) {
  const oracle = new SqliteOracle();
  const clusters = ([1, 4] as const).map(
    (regions) =>
      new SimCluster<V2CoprocessorPlan>({ regions, coprocessorRunner: runV2Coprocessor, maxBatchRows: 3 }),
  );
  try {
    const engines = clusters.map((c) => new SqlEngine(c.client));
    for (const sql of setup) {
      oracle.run(sql);
      for (const e of engines) await e.run(sql);
    }
    const run = async (e: SqlEngine) => {
      try {
        return (await e.run(query)).rows;
      } catch (err) {
        return (err as Error).message;
      }
    };
    let sqlite: SqlValue[][] | string;
    try {
      sqlite = oracle.run(query).rows;
    } catch (err) {
      sqlite = (err as Error).message;
    }
    return { sqlite, oneRegion: await run(engines[0]!), fourRegions: await run(engines[1]!) };
  } finally {
    oracle.close();
    for (const c of clusters) c.close();
  }
}

export const values = (n: number, row: (i: number) => string) =>
  Array.from({ length: n }, (_, k) => `(${row(k)})`).join(", ");
