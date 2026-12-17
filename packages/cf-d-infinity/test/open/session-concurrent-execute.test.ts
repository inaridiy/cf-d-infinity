// 未修正の欠陥の再現 (SQLite / 接続内直列性の正しい振る舞いを表明する)。
//
// 不変条件 I2 (文単位の原子性・接続内直列性)。持ち主: `EngineSession` (`src/api/executor.ts:156`)。
// `EngineSession.execute` に待ち行列がないため、同一取引内で 2 つの DML 文を並行実行し片方が一意制約違反などで
// 失敗すると、失敗した文が開始位置の write-log 長まで書込バッファを切り詰める (`src/exec/dml.ts:501,591`,
// `src/txn/txn-client.ts:523`)。結果として並行実行して成功を返した他方の書込も `COMMIT` 後に失われる。
// 発見元: `remake-rebabel` Shadow 並走統合 Step 1 計画の Claude Fable 5.2 レビュー (P0-2)。
// ExecPlan: `.agents/execplans/2026-12-17-remake-rebabel-shadow-and-bm25.md` (未解決問題 5)。

import { afterEach, expect, it } from "vitest";
import { EngineExecutor } from "../../src/api/executor";
import { runV2Coprocessor } from "../../src/exec/coprocessor";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import { sqlText } from "../../src/value";
import { SimCluster } from "../sim/sim-cluster";

const clusters: SimCluster<V2CoprocessorPlan>[] = [];
afterEach(() => {
  while (clusters.length) clusters.pop()!.close();
});

it("同一 EngineSession 取引内で並行実行した 2 文の片方が一意違反でも、成功した他方の書込は COMMIT 後に失われない", async () => {
  const c = new SimCluster<V2CoprocessorPlan>({
    seed: 1,
    regions: 4,
    splitTables: [1],
    coprocessorRunner: runV2Coprocessor,
    maxBatchRows: 3,
  });
  clusters.push(c);

  const go = <T>(fn: () => Promise<T>) => c.run(fn());
  const executor = new EngineExecutor(c.client, { runtime: c.rt });

  await go(async () => {
    await executor.execute({ sql: "CREATE TABLE t (id INTEGER PRIMARY KEY, u TEXT UNIQUE)" });
    await executor.execute({ sql: "INSERT INTO t VALUES (1, 'dup')" });
  });

  const expectedIds = [1n];
  for (let i = 0; i < 40; i++) {
    const okId = BigInt(100 + i);
    const failId = BigInt(1000 + i);
    const succeeded = await go(async () => {
      const session = await executor.openSession();
      try {
        await session.execute({ sql: "BEGIN IMMEDIATE" });
        const [rOk, rFail] = await Promise.allSettled([
          session.execute({ sql: "INSERT INTO t VALUES (?, ?)", args: [{ tag: "int", value: okId }, sqlText(`ok-${i}`)] }),
          session.execute({ sql: "INSERT INTO t VALUES (?, ?)", args: [{ tag: "int", value: failId }, sqlText("dup")] }),
        ]);
        expect(rFail.status).toBe("rejected");
        await session.execute({ sql: "COMMIT" });
        return rOk.status === "fulfilled";
      } finally {
        await session.close();
      }
    });
    if (succeeded) expectedIds.push(okId);
  }

  const rows = await go(async () => {
    const res = await executor.execute({ sql: "SELECT id FROM t ORDER BY id" });
    return res.rows.map((r) => (r[0]?.tag === "int" ? r[0].value : null));
  });
  expect(rows).toEqual(expectedIds);
});
