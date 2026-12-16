// 未修正欠陥の再現 (正しい振る舞いを表明する)。
//
// 不変条件 I4 (DDL の公開) と SqlEngine のセッション契約 (autocommit 文は StaleSchemaError を内部で再試行する)。
// 持ち主: `DistributedTxnClient` / `MetaDO` のカタログ公開と `SqlEngine` の再試行の境界 (Lane 1-A ⇔ 1-B)。
//
// Q7 は DDL を「全 Region の ACK 後に MetaDO が公開」する。その間、確定済みの Region は新 epoch を名乗るが、
// `getCatalog()` は旧 epoch を返し続ける。SqlEngine は待たずに 3 回だけ再取得するため、全て同じ旧 epoch で失敗し、
// autocommit 文に StaleSchemaError が漏れる。並行試験 (distributed-sql-concurrent.test.ts の DDL シナリオ) で
// seed 1 から見つかった。読取が intent に阻まれたときに TxDO の決定を引いて確定を配り切るのと同じく、
// 新しい epoch の DDL が決定済みなら公開まで進めてから再束縛するのが正しい振る舞い。
// 直し方 (クライアントによる DDL の解決か、再試行の待ち) は Q7 に触れるため持ち主の判断が要る。

import { expect, it } from "vitest";
import type { CatalogDdlMutation } from "../../src/contracts/phase1";
import { runV2Coprocessor } from "../../src/exec/coprocessor";
import { SqlEngine } from "../../src/exec/engine";
import { compareHlc, nextHlcAfter } from "../../src/hlc";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import { sqlInt } from "../../src/value";
import { SimCluster } from "../sim/sim-cluster";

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
        c.region(r.regionId).prepare2pc({
          txId,
          readTs,
          routeEpoch: r.routeEpoch,
          schemaEpoch: epoch,
          expiresAtMs,
          newSchemaEpoch: epoch + 1,
          readSpans: [r.span],
          writeOps: [],
        }).prepTs,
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
