// 問題 66 (M23q: specs/m23q_resend_id.qnt / docs/design-refresh-across-move.md の「確定の再送と移動 (2026-11-18)」) の
// 乱択検査 (生成器 17)。
//
// 既定 (OPEN なし) では、未解決の問題 66 の症状 (確定した続きへの再送が拒否される noWrongRefusal、その 1 シャードの確定の形、
// 拒否した続きが移動後の再送で確定する refusalFinal) をマスクして件数を数え、どれも 1 回以上踏むことを確かめる。
// OPEN=1 ではマスクを外し、現在の実装で未解決の問題 66 が見つかることを確かめる。
import { describe, expect, it } from "vitest";
import {
  commitResendSeed,
  KNOWN_RESEND_LOCAL_REFUSED,
  KNOWN_RESEND_NOT_FINAL,
  KNOWN_RESEND_WRONG_REFUSAL,
  type ResendReport,
} from "./commit-resend";
import { seedsOr } from "./sim";

const OPEN = !!process.env.OPEN;
const TALLY = !!process.env.TALLY;
const DEFAULTS = Array.from({ length: 40 }, (_v, i) => i + 1);
const MASKED = new Set([KNOWN_RESEND_WRONG_REFUSAL, KNOWN_RESEND_NOT_FINAL, KNOWN_RESEND_LOCAL_REFUSED]);

describe("commit resend across range moves from the same Hrana baton (Generator 17 / M23q)", () => {
  const counts = new Map<string, number>();
  const shapes = {
    cont2: 0,
    single: 0,
    fresh: 0,
    stale: 0,
    concurrent: 0,
    slowPull: 0,
    splitAnchor: 0,
    splitBoth: 0,
    splitFanout: 0,
    splitToTwo: 0,
    returns: 0,
    begin: 0,
    immediate: 0,
    pessimisticCont2: 0,
    singleShard: 0,
    singleSideRead: 0,
    x2ReadOnly: 0,
    commitLocal: 0,
    commit: 0,
  };
  const tally = (r: ResendReport) => {
    const s = r.run.script;
    if (s.cont2) shapes.cont2++;
    else shapes.single++;
    if (s.resenderRouting === "fresh" || s.resenderRouting === "both") shapes.fresh++;
    if (s.resenderRouting === "stale" || s.resenderRouting === "both") shapes.stale++;
    if (s.concurrentResend) shapes.concurrent++;
    if (s.slowPullMs > 0) shapes.slowPull++;
    if (s.movePlan === "split_anchor") shapes.splitAnchor++;
    if (s.movePlan === "split_both") shapes.splitBoth++;
    if (s.movePlan === "split_fanout") shapes.splitFanout++;
    if (s.movePlan === "split_to_two") shapes.splitToTwo++;
    if (s.movePlan === "return") shapes.returns++;
    if (s.txShape === "begin") shapes.begin++;
    if (s.txShape === "immediate") shapes.immediate++;
    if (s.txShape !== "optimistic" && s.cont2) shapes.pessimisticCont2++;
    if (s.layout === "single") shapes.singleShard++;
    if (s.layout === "single" && s.sideRead) shapes.singleSideRead++;
    if (s.x2ReadOnly) shapes.x2ReadOnly++;
    for (const a of r.run.attempts) for (const m of a.rpcs) shapes[m === "commitLocal" ? "commitLocal" : "commit"]++;
    for (const f of r.findings) counts.set(f.kind, (counts.get(f.kind) ?? 0) + 1);
  };

  for (const seed of seedsOr(DEFAULTS)) {
    it(`seed ${seed}`, async () => {
      const r = await commitResendSeed(seed);
      tally(r);
      const unmasked = r.findings.filter((f) => OPEN || !MASKED.has(f.kind));
      if (TALLY) {
        console.log(
          `[gen17] seed=${seed} tx=${r.run.script.txShape} layout=${r.run.script.layout}${r.run.script.sideRead ? "+read" : ""}${r.run.script.x2ReadOnly ? "+x2ro" : ""} conc=${r.run.script.concurrentResend} move=${r.run.script.movePlan} timing=${r.run.script.timing} cont2=${r.run.script.cont2} route=${r.run.script.resenderRouting} slow=${r.run.script.slowPullMs} rpcs=${r.run.attempts.map((a) => `${a.label}:${a.kind}:${a.rpcs.join("+")}`).join(" ")} findings=${JSON.stringify(r.findings.map((f) => `${f.kind} :: ${f.detail}`))}`,
        );
      }
      expect(unmasked).toEqual([]);
    });
  }

  it("covers Problem 66 shapes and both masked symptoms", () => {
    if (TALLY) {
      console.log(`[gen17] total counts=${JSON.stringify(Object.fromEntries(counts))} shapes=${JSON.stringify(shapes)}`);
    }
    if (OPEN || process.env.SEEDS) return;
    expect(shapes.cont2).toBeGreaterThan(0);
    expect(shapes.single).toBeGreaterThan(0);
    expect(shapes.fresh).toBeGreaterThan(0);
    expect(shapes.stale).toBeGreaterThan(0);
    expect(shapes.splitAnchor).toBeGreaterThan(0);
    expect(shapes.splitBoth).toBeGreaterThan(0);
    expect(shapes.splitFanout).toBeGreaterThan(0);
    expect(shapes.splitToTwo).toBeGreaterThan(0);
    for (const k of ["returns", "begin", "immediate", "pessimisticCont2", "singleShard", "singleSideRead", "x2ReadOnly", "commitLocal", "commit", "concurrent", "slowPull"] as const) {
      expect(shapes[k], k).toBeGreaterThan(0);
    }
    expect(counts.get(KNOWN_RESEND_LOCAL_REFUSED) ?? 0).toBeGreaterThan(0);
    expect(counts.get(KNOWN_RESEND_WRONG_REFUSAL) ?? 0).toBeGreaterThan(0);
    expect(counts.get(KNOWN_RESEND_NOT_FINAL) ?? 0).toBeGreaterThan(0);
  });

  // 開き方と置き場所ごとに 1 つずつ、同じ seed の 2 回の実行が、答えも、時刻も、送った確定の要求も同じになることを確かめる。
  it("is deterministic for a given seed, for every opening and layout", async () => {
    const want = new Set(["optimistic/two", "optimistic/single", "begin/two", "begin/single", "immediate/two", "immediate/single"]);
    const { resendScript } = await import("./commit-resend");
    for (let seed = 1; seed <= 200 && want.size > 0; seed++) {
      const s = resendScript(seed);
      if (!want.delete(`${s.txShape}/${s.layout}`)) continue;
      const a = await commitResendSeed(seed);
      const b = await commitResendSeed(seed);
      expect(a, `seed ${seed}`).toEqual(b);
    }
    expect([...want]).toEqual([]);
  });
});
