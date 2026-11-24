// 生成器 18 (test/lock-end.ts): 取引の終わりと範囲の移動の順を、形ごとに決め、ほかを seed の乱数で振って、終わった取引の行ロックが
// どのシャードにも残らないことを確かめる (不変条件 F の終わりの側、モデル specs/m23r_lock_end.qnt)。
//
// 形は 8 つで、seed を 8 で割った余りで決まる。既定の seed は、どの形も 2 回流す。`SEEDS=1..40` で、どの形も 5 回になる。
// 規則ごとの欠陥のスイッチは、決まった形で見つかる (下の表)。`FAULT=<スイッチ> SEEDS=1..40 npx vitest run test/lock-end.test.ts -t "stays"`
// で、seed ごとに見られる。最後の試験は、スイッチごとに、seed 1 から 40 のうちの、当たる形の seed が 1 つ残らず落ち、ほかの形の seed
// (転送の向きや再起動が重なって当たるものを除く) では直した実行と同じに通ることを確かめる。
import { describe, expect, it } from "vitest";
import type { Faults } from "../src/types";
import { END_SHAPES, endShapeOf, runLockEnd, type EndShape } from "./lock-end";
import { REFERENCE_ONLY, seedsOr } from "./sim";

/** 規則ごとの欠陥のスイッチと、M23r の赤と、当たる形。 */
const SWITCHES: { fault: keyof Faults; red: string; shapes: EndShape[] }[] = [
  { fault: "finalizeEndNotForwarded", red: "m23r_red_today", shapes: ["commit", "commitEarly", "commitRestart", "commitDrop"] },
  { fault: "noEarlyUnlock", red: "m23r_red_no_early", shapes: ["commitEarly"] },
  { fault: "carriedInMemory", red: "m23r_red_memory_record", shapes: ["commitRestart"] },
  { fault: "finalizeForwardUnchecked", red: "m23r_red_best_effort", shapes: ["commitDrop"] },
  { fault: "abortEndsTxn", red: "m23r_red_abort_ends", shapes: ["retry"] },
  { fault: "endKeepsIntentOwner", red: "m23rw_red_fwd_only, m23rw_red_restart", shapes: ["conflictMove", "conflictRestart"] },
  { fault: "endNotForwardedToIntents", red: "m23rw_red_strip_only", shapes: ["conflictAbort"] },
];

describe("generator 18: the end of a transaction around a range move", () => {
  const shapes = new Map<EndShape, number>();
  let chained = 0;
  for (const seed of seedsOr(Array.from({ length: 16 }, (_v, i) => i + 1))) {
    it(`stays without a row lock of an ended transaction (seed ${seed}, ${endShapeOf(seed)})`, async () => {
      const r = await runLockEnd(seed);
      shapes.set(r.shape, (shapes.get(r.shape) ?? 0) + 1);
      if (r.chained) chained++;
      if (process.env.TALLY) console.info(`TALLY generator 18 seed ${seed} ${r.shape}${r.chained ? " chained" : ""}: ${r.fingerprint} commit ${r.commit} ended ${r.leaks.ended} carried ${r.leaks.endedWithCarry} problems ${r.problems.length}`);
      expect(r.problems.slice(0, 3)).toEqual([]);
    });
  }
  it("ran every shape", () => {
    if (process.env.SEEDS) return;
    for (const s of END_SHAPES) expect(shapes.get(s) ?? 0, s).toBeGreaterThan(0);
    expect(chained).toBeGreaterThan(0);
  });
  it("is deterministic: the same seed gives the same RPCs", async () => {
    for (const seed of [3, 6]) expect((await runLockEnd(seed)).fingerprint).toBe((await runLockEnd(seed)).fingerprint);
  });

  // 欠陥を戻した実行。基準経路だけの実行では流さない (行ロックの挙動の検査で、文の経路に依らない)。
  describe.skipIf(REFERENCE_ONLY)("finds every rule's switch in seeds 1 to 40", () => {
    for (const s of SWITCHES) {
      it(`${s.fault} (${s.red}): every seed of ${s.shapes.join(", ")} fails`, async () => {
        const failed: number[] = [];
        for (let seed = 1; seed <= 40; seed++) {
          if (!s.shapes.includes(endShapeOf(seed))) continue;
          const r = await runLockEnd(seed, { [s.fault]: true });
          if (r.problems.length > 0) failed.push(seed);
          else expect.fail(`seed ${seed} (${r.shape}) passed with ${s.fault}`);
        }
        expect(failed.length).toBe(5 * s.shapes.length);
      }, 120000);
    }
  });
});
