// 生成器 10 (確定のやり直しと、遅れた abort。test/late-abort.ts の LateAborts)。test/history.ts の LateMoves (移動のメッセージの遅れ) とは
// 別の生成器で、試験の名前も分ける (scripts/fault-table.mjs の --name で選ぶとき、混ざらないように)。
//
// 既定の実行では、この切れの外の規則が持つ、知られた失敗を数えて伏せる。OPEN=1 では伏せない。
//   - やり直しの prepare が、同じ取引の、中止した試みの intent で断られる (OWN_ABORTED。シャードの prepare の規則。この切れの外)。
//   - 行ロックを取って読んだ範囲 (悲観の取引の書き込みも) が動いた、という競合 (不変条件 F。行ロックを運ぶ規則)。
// 書いた行が動いた、という競合 (M23k。溜めた書き込みを、行ごとに持たない) も、2026-11-18 に M23k を入れるまで伏せた。いまは伏せない。
import { describe, expect, it } from "vitest";
import { seedsOr } from "./sim";
import type { OwnCause } from "./history";
import { lateAbort, type LateAbortRun } from "./late-abort";

const OPEN = Boolean(process.env.OPEN);
const MASKED = new Set<OwnCause>([
  "own intent of an aborted attempt (OWN_ABORTED)",
  "read under a lock moved (invariant F)",
]);
const masked = (r: LateAbortRun) => !OPEN && r.outcome !== "committed" && MASKED.has(r.outcome);

const defaults = Array.from({ length: 16 }, (_v, i) => i + 1);
const memo = new Map<number, Promise<LateAbortRun>>();
const once = (seed: number) => {
  if (!memo.has(seed)) memo.set(seed, lateAbort(seed));
  return memo.get(seed)!;
};

describe("late aborts (Worker-rules generator no. 10): a commit refused by a move and retried before the abort arrives", () => {
  for (const seed of seedsOr(defaults)) {
    it(`commits the transaction nobody else wrote (seed ${seed})`, async () => {
      const r = await once(seed);
      // TALLY=1 で、seed ごとの結末を 1 行ずつ出す (seed の範囲を流して数えるため)。
      if (process.env.TALLY) console.info(`TALLY late-abort seed ${seed}: ${r.outcome} | ${r.shape}`);
      expect(r.wrong, r.shape).toEqual([]);
      if (!masked(r)) expect({ outcome: r.outcome, message: r.message.slice(0, 200) }, r.shape).toEqual({ outcome: "committed", message: "" });
    });
  }
  it("reaches the shapes: a refused and retried commit, and a retry that reaches a participant before its abort", async () => {
    const all = await Promise.all(defaults.map(once));
    const outcomes: Record<string, number> = {};
    for (const r of all) outcomes[r.outcome] = (outcomes[r.outcome] ?? 0) + 1;
    const hidden = all.filter(masked);
    console.info(
      `late aborts: ${all.filter((r) => r.refused).length} commits refused by a move, ${all.filter((r) => r.retried).length} retried, ` +
        `${all.filter((r) => r.abortHeld).length} with the abort held, ${all.filter((r) => r.retryBeforeAbort).length} retried before the abort arrived; ` +
        `outcomes ${JSON.stringify(outcomes)}; masked ${hidden.length}${hidden.length > 0 ? `: ${hidden.slice(0, 3).map((r) => `${r.shape}: ${r.message.slice(0, 100)}`).join(" || ")}` : ""}`,
    );
    expect({ refused: all.every((r) => r.refused), retried: all.some((r) => r.retried), early: all.some((r) => r.retryBeforeAbort) })
      .toEqual({ refused: true, retried: true, early: true });
    if (!OPEN) expect(hidden.length).toBeGreaterThan(0);
  });
});
