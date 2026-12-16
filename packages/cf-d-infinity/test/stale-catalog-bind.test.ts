// 軸 A の Worker カタログ写しと束縛の再取得 (不変条件 I4・I6)。
// 古い写しで束縛に失敗したとき、SqlEngine が 1 度だけ最新カタログを取り直して束縛し直す (開いた取引の中なら StaleSchemaError)。

import { expect, it } from "vitest";
import { StaleSchemaError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { SimCluster } from "./sim/sim-cluster";

it.each([
  ["新しい表", "CREATE TABLE u (id INTEGER PRIMARY KEY)", "SELECT * FROM u"],
  ["新しい列", "ALTER TABLE t ADD COLUMN c INTEGER DEFAULT 7", "SELECT c FROM t"],
  ["改名した表", "ALTER TABLE t RENAME TO t2", "SELECT id FROM t2"],
])("別の Worker の DDL が OK を返したら、カタログの写しを持つ Worker からも使える (%s)", async (_, ddl, query) => {
  const c = new SimCluster<V2CoprocessorPlan>({ regions: 4, coprocessorRunner: runV2Coprocessor });
  try {
    const [a, b] = [new SqlEngine(c.newWorker()), new SqlEngine(c.newWorker())];
    await a.run("CREATE TABLE t (id INTEGER PRIMARY KEY)");
    await b.run("SELECT * FROM t");
    await a.run(ddl);
    expect((await b.run(query)).rows).toEqual([]);
  } finally {
    c.close();
  }
});

it("開いた取引の中で古いカタログにより束縛が失敗したら StaleSchemaError にする", async () => {
  const c = new SimCluster<V2CoprocessorPlan>({ regions: 4, coprocessorRunner: runV2Coprocessor });
  try {
    const [a, b] = [new SqlEngine(c.newWorker()), new SqlEngine(c.newWorker())];
    await a.run("CREATE TABLE t (id INTEGER PRIMARY KEY)");
    await b.run("SELECT * FROM t");
    await b.run("BEGIN");
    await a.run("ALTER TABLE t ADD COLUMN c INTEGER DEFAULT 7");
    await expect(b.run("SELECT c FROM t")).rejects.toBeInstanceOf(StaleSchemaError);
    await b.run("ROLLBACK");
  } finally {
    c.close();
  }
});
