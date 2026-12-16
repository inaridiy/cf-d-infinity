// I1 / I2 (HLC の持ち主は src/hlc.ts)。Split の混沌試験を長く流して見つけた未修正の欠陥。
//
// HlcClock は再起動後、永続化した上限 (最後の値 + 最大 1 秒) から始める。クラスタで最も進んだ Region が再起動すると、
// その上限が読取時刻と確定時刻を通じて他の全 Region に伝わり、次に再起動した Region がさらに 1 秒上乗せする。
// 物理時刻が追いつく前に再起動が続くと (多数の Region を持つクラスタのデプロイ、頻繁な退避)、HLC は再起動の回数に比例して
// 物理時刻から離れる。差が MAX_CLOCK_AHEAD_MS (10 分) を超えた時点で、全ての読取と確定が ClockSkewError になる。
//
// 期待する振る舞い: ずれは再起動の回数に依らず、上限の刻み程度に収まる。

import { expect, it } from "vitest";
import { decodeHlc, HLC_CEILING_STEP_MS } from "../../src/hlc";
import { simDataKey } from "../sim/region-cuts";
import { SimCluster } from "../sim/sim-cluster";

it("Region が順に再起動しても、HLC は再起動の回数に比例して物理時刻から離れない", async () => {
  const c = new SimCluster({ regions: 8, skewMs: [0, 0, 0, 0, 0, 0, 0, 0] });
  try {
    for (let i = 0; i < 100; i++) {
      await c.rt.advanceBy(10);
      c.restartRegion("r" + (i % 8));
      const tx = await c.newClient().begin();
      tx.stageWrites([{ kind: "put", key: simDataKey((i % 8) * 32 + 1), value: Uint8Array.of(i) }]);
      await tx.commit();
    }
    const ahead = decodeHlc((await c.client.begin()).readTs).physicalMs - c.rt.now();
    expect(ahead).toBeLessThanOrEqual(2 * HLC_CEILING_STEP_MS);
  } finally {
    c.close();
  }
});
