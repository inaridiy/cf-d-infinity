// I4 / Q7。並行試験の seed 1 で、Region の部分確定と MetaDO の公開の間に
// 古いカタログだけで再試行を使い切っていた。新しい epoch を見たら決定を公開まで進める。

import { expect, it } from "vitest";
import type { CatalogDdlMutation } from "../src/contracts/phase1";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { compareHlc, nextHlcAfter } from "../src/hlc";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlInt } from "../src/value";
import { success, SimCluster } from "./sim/sim-cluster";

const addColumn: CatalogDdlMutation = {
  kind: "add_column",
  tableName: "other",
  column: { name: "c1", declaredType: "INTEGER", affinity: "INTEGER", collation: "BINARY", notNull: false, defaultValue: null },
};

it("DDL が一方の Region で確定し MetaDO の公開前でも、autocommit 文は StaleSchemaError を漏らさず成功する", async () => {
  const c = new SimCluster<V2CoprocessorPlan>({ regions: 2, coprocessorRunner: runV2Coprocessor });
  try {
    const engine = new SqlEngine(c.client);
    await engine.run("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)");
    await engine.run("CREATE TABLE other (id INTEGER PRIMARY KEY)");
    await engine.run("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')");

    // executeDdl と同じ手順を、r1 の確定 ACK の直後 (r0 未確定・MetaDO 未公開) で止める。
    const epoch = c.meta.getCatalog().schemaEpoch;
    const plan = c.meta.planDdl(addColumn, epoch)!;
    const { readTs } = await c.client.begin();
    const routes = c.meta.routes();
    const txId = "ddl-window";
    const expiresAtMs = c.rt.now() + 30_000;
    c.tx.register(txId, readTs, routes.map((r) => r.regionId), expiresAtMs, true);
    c.meta.reserveDdl(txId, epoch, plan.candidate);
    const prepTs = routes.map(
      (r) =>
        success(c.region(r.regionId).prepare2pc({
          txId,
          readTs,
          routeEpoch: r.routeEpoch,
          schemaEpoch: epoch,
          expiresAtMs,
          newSchemaEpoch: epoch + 1,
          readSpans: [r.span],
          writeOps: [],
        })).prepTs,
    );
    const commitTs = nextHlcAfter(prepTs.sort(compareHlc)[1]!);
    c.tx.decideCommit(txId, commitTs);
    c.region("r1").finalize2pc({ txId, decision: "commit", commitTs });
    c.tx.recordParticipantAck(txId, "r1");

    // 全 Region を読む autocommit 文。r1 は epoch+1、カタログは epoch のまま。
    const res = await engine.run("SELECT count(*) FROM t");
    expect(res.rows).toEqual([[sqlInt(4n)]]);
    expect((await c.client.getCatalog()).schemaEpoch).toBe(epoch + 1);
  } finally {
    c.close();
  }
});
