// Tier 2 (分散問い合わせ) は、Tier 1 の計画の走査を R2 の全表走査に置き換える。置き換えた後の行は索引の順に届かないので、
// 上位 n 件の節が「入力は並んでいる」と思ったままだと、先に届いた行で打ち切って違う行を返す (規則 4: Tier 1 と同じ答え)。

import { describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { buildRegionSst, flushRegionWalToR2 } from "../src/r2/wal-sst";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import type { SqlValue } from "../src/value";
import { SimCluster } from "./sim/sim-cluster";

const show = (rows: readonly (readonly SqlValue[])[]) => rows.map((r) => r.map((v) => (v === null ? "NULL" : String(v.value))).join("|"));

describe("索引の順に読む上位 n 件", () => {
  it("Tier 2 は、索引の順を前提にせずに上位を選ぶ", async () => {
    // Tier 1 は (a, b) の索引を引いて、並んだ先頭の 3 行で止まる。
    const c = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions: 1, coprocessorRunner: runV2Coprocessor });
    try {
      const sql = new SqlEngine(c.client);
      await sql.run("CREATE TABLE w (k INT, a INT, b INT, PRIMARY KEY (k)) WITHOUT ROWID");
      await sql.run(`INSERT INTO w VALUES ${Array.from({ length: 40 }, (_, i) => `(${(i * 37) % 101}, ${i % 2}, ${i % 3})`).join(", ")}`);
      await sql.run("CREATE INDEX w_ab ON w (a, b)");
      for (const { regionId } of c.meta.routes()) {
        await flushRegionWalToR2(c.rpc, c.r2, regionId);
        await buildRegionSst(c.rpc, c.r2, regionId, c.rt.uuid(), 4_000);
      }
      for (const q of ["SELECT k, b FROM w WHERE a = 1 ORDER BY b, k LIMIT 3", "SELECT k, b FROM w WHERE a = 1 ORDER BY b DESC, k DESC LIMIT 3"]) {
        const tier1 = show((await c.run(sql.run(q))).rows);
        expect(tier1, q).toEqual(q.includes("DESC") ? ["84|2", "83|2", "63|2"] : ["9|0", "10|0", "29|0"]);
        expect(show((await c.run(c.mpp().run(q))).rows), q).toEqual(tier1);
      }
    } finally {
      c.close();
    }
  });
});
