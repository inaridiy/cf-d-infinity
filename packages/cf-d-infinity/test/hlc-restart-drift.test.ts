// I1 / I2 (HLC の持ち主は src/hlc.ts)。Split の混沌試験を長く流して見つけ、HlcClock.commit で修正した欠陥の回帰試験。
//
// HlcClock は再起動後、永続化した上限 (最後の値 + 最大 1 秒) から始める。修正前は、その時刻からさらに 1 秒先を次の上限に
// していた。時刻は読取と確定を通じて他の Region にも伝わるので、再起動が続くと (多数の Region を持つクラスタのデプロイ、
// 頻繁な退避)、HLC は再起動の回数に比例して物理時刻から離れた。差が MAX_CLOCK_AHEAD_MS (10 分) を超えれば全ての読取と
// 確定が ClockSkewError になり、それより前でも、不確実性窓の幅を超えた時点で OK 済みの書込を見落とす (Q2 の条件 5)。
//
// 期待する振る舞い: ずれは再起動の回数に依らず、上限の刻み程度に収まる。

import { expect, it } from "vitest";
import { decodeHlc, HLC_CEILING_STEP_MS } from "../src/hlc";
import { simDataKey } from "./sim/region-cuts";
import { SimCluster } from "./sim/sim-cluster";

it("Region が順に再起動しても、HLC は再起動の回数に比例して物理時刻から離れない", async () => {
  const c = new SimCluster({ regions: 8, skewMs: [0, 0, 0, 0, 0, 0, 0, 0] });
  try {
    const key = (i: number) => simDataKey((i % 8) * 32 + 1);
    for (let i = 0; i < 100; i++) {
      await c.rt.advanceBy(10);
      c.restartRegion("r" + (i % 8));
      // 直前に再起動した Region を読み、その時刻を次に再起動する Region への書込で運ぶ。
      const tx = await c.newClient().begin();
      await tx.getPoint(key(i));
      tx.stageWrites([{ kind: "put", key: key(i + 1), value: Uint8Array.of(i) }]);
      await tx.commit();
    }
    const clocks = c.regionIds().map((id) => c.region(id).current());
    clocks.push((await c.client.begin()).readTs);
    const ahead = Math.max(...clocks.map((ts) => decodeHlc(ts).physicalMs)) - c.rt.now();
    expect(ahead).toBeGreaterThan(0);
    expect(ahead).toBeLessThanOrEqual(2 * HLC_CEILING_STEP_MS);
  } finally {
    c.close();
  }
});
