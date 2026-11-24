// 問題 66 (M23q: specs/m23q_resend_id.qnt / docs/design-refresh-across-move.md の「確定の再送と index の作成の期限 (2026-11-18)」の 66) の
// 乱択検査 (生成器 17)。
//
// 2026-11-24 に案 A (取引の home、範囲表に依らない確定の鍵、home の記録をたどる送り直し) が入り、どの症状も伏せない。それまで伏せていた
// 3 つ (確定した続きへの送り直しが断られる、その 1 シャードの確定の形、断った続きが送り直しで確定する) は、欠陥のスイッチで外した規則を、
// 生成器が seed 1 から 40 のうちに見つけることで確かめる (下の表)。
import { describe, expect, it } from "vitest";
import { type ClientFaults } from "../src/client/db";
import { type Faults } from "../src/types";
import {
  commitResendSeed,
  RESEND_LOCAL_REFUSED,
  RESEND_NOT_FINAL,
  RESEND_WRONG_REFUSAL,
  resendScript,
  type ResendReport,
} from "./commit-resend";
import { seedsOr } from "./sim";

const TALLY = !!process.env.TALLY;
const DEFAULTS = Array.from({ length: 40 }, (_v, i) => i + 1);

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
      if (TALLY) {
        console.log(
          `[gen17] seed=${seed} tx=${r.run.script.txShape} layout=${r.run.script.layout}${r.run.script.sideRead ? "+read" : ""}${r.run.script.x2ReadOnly ? "+x2ro" : ""} conc=${r.run.script.concurrentResend} move=${r.run.script.movePlan} timing=${r.run.script.timing} cont2=${r.run.script.cont2} route=${r.run.script.resenderRouting} slow=${r.run.script.slowPullMs} rpcs=${r.run.attempts.map((a) => `${a.label}:${a.kind}:${a.rpcs.join("+")}`).join(" ")} findings=${JSON.stringify(r.findings.map((f) => `${f.kind} :: ${f.detail}`))}`,
        );
      }
      expect(r.findings).toEqual([]);
    });
  }

  it("covers the shapes of Problem 66", () => {
    if (TALLY) {
      console.log(`[gen17] total counts=${JSON.stringify(Object.fromEntries(counts))} shapes=${JSON.stringify(shapes)}`);
    }
    if (process.env.SEEDS) return;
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
  });

  // 開き方と置き場所ごとに 1 つずつ、同じ seed の 2 回の実行が、答えも、時刻も、送った確定の要求も同じになることを確かめる。
  it("is deterministic for a given seed, for every opening and layout", async () => {
    const want = new Set(["optimistic/two", "optimistic/single", "begin/two", "begin/single", "immediate/two", "immediate/single"]);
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

// 外した規則を、生成器が見つける。スイッチごとに、seed 1 から 40 のうちで、挙げた症状が 1 つは出る。数は、docs/model-coverage.md の
// 生成器 17 の表にある (SWITCHES=1 TALLY=1 で、40 個の seed を全部流して数える)。
describe("Generator 17 finds each rule of plan A when it is switched off", () => {
  const cases: { name: string; red: string; faults?: Faults; clientFaults?: ClientFaults; kinds: string[] }[] = [
    { name: "anchorFromParticipants", red: "m23q_red_anchor_moves", clientFaults: { anchorFromParticipants: true }, kinds: [RESEND_WRONG_REFUSAL, RESEND_NOT_FINAL, RESEND_LOCAL_REFUSED] },
    { name: "commitIdByPlacement", red: "m23q_red_fp_routing", clientFaults: { commitIdByPlacement: true }, kinds: [RESEND_WRONG_REFUSAL, RESEND_NOT_FINAL] },
    { name: "commitIdPerExecution", red: "m23q_red_unique, m23q_red_unique_cont2", clientFaults: { commitIdPerExecution: true }, kinds: [RESEND_WRONG_REFUSAL, RESEND_NOT_FINAL, RESEND_LOCAL_REFUSED] },
    { name: "recordedMoveAbortFinal", red: "m23q_red_no_rec", faults: { recordedMoveAbortFinal: true }, kinds: [RESEND_WRONG_REFUSAL, "noRouteFailure"] },
    { name: "localCommitUnrecorded", red: "m23q_local_red_no_rec", faults: { localCommitUnrecorded: true }, kinds: [RESEND_LOCAL_REFUSED, RESEND_WRONG_REFUSAL] },
    { name: "commitLocalAwayFromHome", red: "m23q_local_red_away", clientFaults: { commitLocalAwayFromHome: true }, kinds: [RESEND_LOCAL_REFUSED, RESEND_WRONG_REFUSAL] },
    { name: "localMovedSkipsNumber", red: "m23q_local_red_skip", clientFaults: { localMovedSkipsNumber: true }, kinds: [RESEND_LOCAL_REFUSED, RESEND_WRONG_REFUSAL] },
    // recordStepsCountDeadline (m23q_red_rec_deadline) と localRefusalUnrecorded (m23q_local_red_no_tomb) は、この生成器では出ない
    // (seed 1 から 40 で 0)。前者は、送り直しが、記録をたどる途中で自分の期限 (5 秒) を越える形が要り、後者は、1 シャードの確定を断った
    // 別の続きの intent が、断りの後、送り直しの前に、中止で消える形が要る。どちらも、決まった順の再生で確かめる
    // (test/commit-resend-across-move.test.ts)。
  ];
  for (const k of cases) {
    it(`${k.name} (${k.red})`, async () => {
      const all = !!process.env.SWITCHES;
      const hits = new Map<string, number>();
      let seeds = 0;
      for (let seed = 1; seed <= 40 && (all || seeds === 0); seed++) {
        const r = await commitResendSeed(seed, { ...(k.faults ? { faults: k.faults } : {}), ...(k.clientFaults ? { clientFaults: k.clientFaults } : {}) });
        if (r.findings.length > 0) seeds++;
        for (const f of r.findings) hits.set(f.kind, (hits.get(f.kind) ?? 0) + 1);
      }
      if (TALLY) console.log(`[gen17] switch=${k.name} seeds=${seeds} findings=${JSON.stringify(Object.fromEntries(hits))}`);
      expect(seeds).toBeGreaterThan(0);
      expect([...hits.keys()].filter((kind) => !k.kinds.includes(kind) && kind !== "noLostAck" && kind !== "writeOnce" && kind !== "quiescent")).toEqual([]);
    }, 300000);
  }
});
