// 不変条件 I4・I5 (持ち主は SqlEngine)。文は束縛に使ったカタログの版で実行しなければならない。
//
// 同じ Worker の別のセッションが、束縛と begin() の間でカタログの写しを新しくすることがある。そのまま実行すると、
// 古い索引の一覧から作った書込集合が新しい epoch を名乗り、Region の検査を通って索引エントリを取りこぼす。

import { expect, it } from "vitest";
import type { TxnClient, TxnHandle } from "../src/contracts/phase1";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlInt } from "../src/value";
import { SimCluster } from "./sim/sim-cluster";

it.each(["INSERT INTO t VALUES (9, 90)", "UPDATE t SET a = 90 WHERE id = 1", "DELETE FROM t WHERE id = 1", "SELECT id FROM t WHERE a = 10"])(
  "束縛と begin の間に索引が公開されても、文は 1 つの版で実行される: %s",
  async (sql) => {
    const c = new SimCluster<V2CoprocessorPlan>({ regions: 4, coprocessorRunner: runV2Coprocessor });
    try {
      const admin = new SqlEngine(c.client);
      await c.run(admin.run("CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)"));
      await c.run(admin.run("INSERT INTO t VALUES (1, 10), (2, 20)"));
      let pending: string | undefined = "CREATE UNIQUE INDEX t_a ON t (a)";
      const inner = c.client;
      const epochs: [bound: number, run: number][] = [];
      let bound = 0;
      const client: TxnClient = {
        runtime: inner.runtime,
        async getCatalog(opts) {
          const catalog = await inner.getCatalog(opts);
          bound = catalog.schemaEpoch;
          return catalog;
        },
        executeDdl: (op) => inner.executeDdl(op),
        async begin(opts): Promise<TxnHandle> {
          const ddl = pending;
          pending = undefined;
          if (ddl) await admin.run(ddl);
          const tx = await inner.begin(opts);
          const commit = tx.commit.bind(tx);
          tx.commit = () => {
            epochs.push([bound, tx.catalog.schemaEpoch]);
            return commit();
          };
          return tx;
        },
      };
      await c.run(new SqlEngine(client).run(sql));
      // 索引引きと全表走査が、どの行についても一致する。
      const scan = new SqlEngine(c.client, { disableOptimizations: true });
      const rows = (await c.run(scan.run("SELECT id, a FROM t ORDER BY id"))).rows;
      for (const a of [10n, 20n, 90n]) {
        const viaIndex = await c.run(admin.run("SELECT id FROM t WHERE a = ?", [sqlInt(a)]));
        const viaScan = rows.filter((r) => (r[1] as { value: bigint }).value === a).map((r) => [r[0]]);
        expect(viaIndex.rows, `a = ${a}`).toEqual(viaScan);
      }
      for (const [b, r] of epochs) expect(r).toBe(b);
    } finally {
      c.close();
    }
  },
);
