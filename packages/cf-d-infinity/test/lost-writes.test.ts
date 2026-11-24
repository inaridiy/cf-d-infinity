// 生成器 26 (test/lost-writes.ts): 確定した書き込みが失われる欠陥の乱択検査。
//
// 5 つの形 (seed % 5) を既定の seed 1..20 (各形 4 回) で流し、利用者に見える結果 (点読み・全表読み・
// 確定した取引の直列再生との一致) だけで検証する。
//   FAULT=<スイッチ> SEEDS=1..40 npx vitest run --project sim --maxWorkers=2 test/lost-writes.test.ts -t "loses no committed write"
// で各スイッチの検出数 (seed 1..40、各形 8 回) を測れる。最後の節は、5 つのスイッチそれぞれが、
// 対応する形の全 seed (8/8) で利用者に見える書き込み欠損として落ちることを確かめる。
import { describe, expect, it } from "vitest";
import type { Faults } from "../src/types";
import { LOST_SHAPES, lostShapeOf, runLostWrite, type LostShape } from "./lost-writes";
import { REFERENCE_ONLY, seedsOr } from "./sim";

/** 各欠陥スイッチと、対応するモデルの赤と、当たる形。 */
const SWITCHES: { fault: keyof Faults; red: string; shapes: LostShape[] }[] = [
  { fault: "phase2BeforeSync", red: "m3_red", shapes: ["unsyncedAnchor"] },
  { fault: "gcUndone", red: "m10_red_gc_undone", shapes: ["gcUndone"] },
  { fault: "woundPrepared", red: "m9_red_wound_prepared", shapes: ["woundPrepared"] },
  { fault: "applyAfterMoved", red: "m5b_red_p2, m5b_red_p2_window", shapes: ["moveDuringFinalize", "returnDuringFinalize"] },
  { fault: "unmarkOnReturn", red: "m5c_red_clear_at_start", shapes: ["returnDuringFinalize"] },
];

describe("generator 26: committed writes are never lost across restarts, GC, wounds, and moves", () => {
  const shapes = new Map<LostShape, number>();
  for (const seed of seedsOr(Array.from({ length: 20 }, (_v, i) => i + 1))) {
    it(`loses no committed write (seed ${seed}, ${lostShapeOf(seed)})`, async () => {
      const r = await runLostWrite(seed);
      shapes.set(r.shape, (shapes.get(r.shape) ?? 0) + 1);
      if (process.env.TALLY) {
        console.info(`TALLY generator 26 seed ${seed} ${r.shape} (${r.variant}): txns=${r.txns.map((t) => `${t.name}:${t.status}`).join(",")} findings=${r.findings.length}`);
      }
      expect(r.findings.slice(0, 5), `${r.shape} (${r.variant})`).toEqual([]);
    });
  }

  it("ran every shape", () => {
    if (process.env.SEEDS) return;
    for (const s of LOST_SHAPES) expect(shapes.get(s) ?? 0, s).toBeGreaterThan(0);
  });

  it("is deterministic: the same seed gives the same RPCs and outcomes for every shape", async () => {
    for (const seed of [1, 2, 3, 4, 5]) {
      const a = await runLostWrite(seed);
      const b = await runLostWrite(seed);
      expect(a.fingerprint, `seed ${seed} (${a.shape})`).toBe(b.fingerprint);
      expect(a.findings, `seed ${seed} (${a.shape})`).toEqual(b.findings);
    }
  });

  // 欠陥スイッチを入れた検証。基準経路だけの実行では流さない。
  describe.skipIf(REFERENCE_ONLY)("finds every lost-write switch in seeds 1 to 40", () => {
    for (const s of SWITCHES) {
      it(`${s.fault} (${s.red}): every seed of ${s.shapes.join(", ")} fails with a user-visible lost write`, async () => {
        const failed: number[] = [];
        for (let seed = 1; seed <= 40; seed++) {
          if (!s.shapes.includes(lostShapeOf(seed))) continue;
          const r = await runLostWrite(seed, { [s.fault]: true });
          if (r.findings.length > 0) failed.push(seed);
          else expect.fail(`seed ${seed} (${r.shape}, ${r.variant}) passed with ${s.fault}`);
        }
        expect(failed.length).toBe(8 * s.shapes.length);
      }, 120_000);
    }
  });
});
