// 入口の不変条件の乱択の検査 (test/entry-fuzz.ts)。本番の入口 (src/worker.ts と src/entrypoint.ts) を、シミュレータの上で流す。
//   SEEDS=1..300 npx vitest run --project sim test/entry-fuzz.test.ts        多くの seed を流す
//   ENTRY_REPORT=1 SEEDS=1..40 npx vitest run --project sim test/entry-fuzz.test.ts -t report   rule ごとの件数を書く (落とさない)
//   ENTRY_REPORT=1 SEEDS=1..20 npx vitest run --project sim test/entry-fuzz.test.ts -t faults   規則を 1 つずつ外した件数を書く (落とさない)
import { afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import * as entry from "../src/entry";
import type { Entries } from "./entry-world";
import { fuzz, summary, type FuzzResult } from "./entry-fuzz";
import { seedsOr } from "./sim";

vi.mock("cloudflare:workers", () => ({
  DurableObject: class {
    constructor(readonly ctx: unknown, readonly env: unknown) {}
  },
  RpcTarget: class {},
  WorkerEntrypoint: class {
    constructor(readonly ctx: unknown, readonly env: unknown) {}
  },
}));
vi.mock("../src/sql-wasm.wasm", () => ({ default: null }));

/** 古い commit (entryFaults がない) でも、この file をそのまま流せるようにする。 */
const faults = () => ((entry as unknown as { entryFaults?: Record<string, boolean> }).entryFaults ?? {});
const FAULTS: Record<string, string> = {
  plainNamedArgs: "refused-valid",
  missingSqlIsEmpty: "accepted-malformed",
  noCondDepth: "refused-with-effects",
  brokenStepRuns: "refused-with-effects",
  floatUnchecked: "unvalidated-shape",
  reopenStream: "accepted-malformed",
  serveClosedStream: "leak",
  closeOutOfTurn: "unanswered",
  serveEndedSocket: "refused-with-effects",
  releaseOnce: "leak",
  trustFrames: "recorded",
  anyToken: "accepted-malformed",
  duckStatements: "internal-error",
};

let entries: Entries;
beforeAll(async () => {
  const worker = await import("../src/worker");
  const entrypoint = await import("../src/entrypoint");
  const d1 = await import("../src/client/d1");
  const binding = await import("../src/binding");
  entries = { handle: worker.handle as never, DinfDatabase: entrypoint.DinfDatabase as never, D1Compatible: d1.D1Compatible as never, connect: binding.connect as never };
});

const shownFindings = (r: FuzzResult) => r.findings.slice(0, 12).map((f) => `${f.rule}: ${f.detail}`);

describe("malformed messages at the entry", () => {
  for (const seed of seedsOr([1, 2, 3, 4, 5, 6, 7, 8])) {
    it.skipIf(!!process.env.ENTRY_REPORT)(`seed ${seed}`, async () => {
      expect(shownFindings(await fuzz(entries, seed))).toEqual([]);
    }, 60_000);
  }

  it.skipIf(!process.env.ENTRY_REPORT)("report", async () => {
    const results: FuzzResult[] = [];
    for (const seed of seedsOr([1])) results.push(await fuzz(entries, seed));
    console.log(summary(results));
  }, 3_600_000);

  // 入口の規則を 1 つ外すと、生成器が見つける。見つける判定 (rule) も決めておき、別の理由で落ちていないことを確かめる。
  describe("taking one rule out of the entry", () => {
    afterEach(() => {
      for (const k of Object.keys(faults())) delete faults()[k];
    });
    for (const [name, rule] of Object.entries(FAULTS)) {
      it.skipIf(!!process.env.ENTRY_REPORT)(`${name} is found as ${rule}`, async () => {
        faults()[name] = true;
        let found = false;
        for (let seed = 1; seed <= 25 && !found; seed++) found = (await fuzz(entries, seed)).findings.some((f) => f.rule === rule);
        expect(found).toBe(true);
      }, 120_000);
    }
    it.skipIf(!process.env.ENTRY_REPORT)("report of the faults", async () => {
      for (const name of Object.keys(FAULTS)) {
        const results: FuzzResult[] = [];
        faults()[name] = true;
        for (const seed of seedsOr([1, 2, 3])) results.push(await fuzz(entries, seed));
        delete faults()[name];
        console.log(`${name}: ${summary(results)}`);
      }
    }, 3_600_000);
  });

  it.skipIf(!!process.env.ENTRY_REPORT)("the same seed gives the same run, down to every RPC", async () => {
    const [a, b] = [await fuzz(entries, 3), await fuzz(entries, 3)];
    expect(a.fingerprint).toBe(b.fingerprint);
  }, 60_000);
});
