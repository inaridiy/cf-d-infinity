// 分割の鍵が、slot の途中になる (直していない。分割の担当の範囲)。
//
// Region が勧める分割の鍵 (`storageStats().suggestedSplitKey`、`MvccStore.findByteWeightedMidpointKey`) は、大きさの
// 真ん中にある行の鍵そのものである。行の鍵は `d | 表 | slot | 0 | 主キー` なので、必ず 1 つの slot の途中になる。
// slot の途中で分けた表は、表の走査を Coprocessor に渡せなくなる (`shouldBypassCoprocessor`。行と TOAST のチャンクが
// 別の Region に分かれうるため): 条件も上位 n 件も集約も Worker が行を読んで評価し、主キーの順の読取 (test/pk-order.test.ts)
// も表を読み切る。slot が 256 個の表は、2 つ以上の slot を持つ Region ならいつも slot の境で分けられる。
// 直すなら: 勧める鍵を、その行のある slot の頭 (`d | 表 | slot | 0`) に切り下げる (Region の区間の内側にあるとき)。
//
//   OPEN=1 npx vitest run test/open/split-key-mid-slot.test.ts

import { expect, it } from "vitest";
import { isMidSlotBoundary } from "../../src/codec/key";
import { runV2Coprocessor } from "../../src/exec/coprocessor";
import { SqlEngine } from "../../src/exec/engine";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import { SimCluster } from "../sim/sim-cluster";

it("Region が勧める分割の鍵は、slot の境にある", async () => {
  const c = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions: 1, coprocessorRunner: runV2Coprocessor });
  try {
    const e = new SqlEngine(c.client);
    await e.run("CREATE TABLE p (id INTEGER PRIMARY KEY, name TEXT)");
    await e.run(`INSERT INTO p VALUES ${Array.from({ length: 300 }, (_, i) => `(${i + 1}, 'name ${i}')`).join(", ")}`);
    const table = (await c.client.getCatalog()).tablesByFoldedName.get("p")!;
    const { suggestedSplitKey } = await c.rpc("r0", "storageStats");
    expect(suggestedSplitKey).not.toBeNull();
    expect(isMidSlotBoundary(suggestedSplitKey!, table.tableId)).toBeNull();
  } finally {
    c.close();
  }
});
