// 未修正の欠陥の再現 (正しい振る舞いを表明する)。軸 A で Worker がカタログの写しを持つようになって生じた。
//
// 不変条件 I4 (カタログ) と I6 (Binder)。持ち主: 文を束縛し直せる `SqlEngine` (`src/exec/engine.ts`)。
// 古い写しは Region が epoch で断ったときに取り直すが、束縛は Region に触れる前に行う。写しにない表や列を参照する文は、
// 別の Worker の DDL が OK を返した後でも "no such table" / "no such column" で失敗し、どの Region にも触れないので、
// この Worker が既知の表へ別の文を送るまで失敗し続ける。
// 直し方: 束縛が失敗したら、最新のカタログを 1 度だけ取り直し、epoch が進んでいれば束縛し直す。開いた取引の中なら
// StaleSchemaError にする。`TxnClient.getCatalog` に、写しを使わない指定が要る (契約の変更)。getCatalog を毎回
// MetaDO へ送る形では、test/scale-constant-rpc-budget.test.ts の予算を守れない。

import { expect, it } from "vitest";
import { runV2Coprocessor } from "../../src/exec/coprocessor";
import { SqlEngine } from "../../src/exec/engine";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import { SimCluster } from "../sim/sim-cluster";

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
