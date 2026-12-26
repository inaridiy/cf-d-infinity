// 規則 2 オラクル (I6): 大きい値を持つ表の費用。仕組みと検査の中身は test/cost/large-values.ts。
//
// 行の外に置く値 (TOAST。64 KiB を超える列の値)、行の中に置いたままの大きい値 (1 行が約 420 KiB)、小さい値の混ざった表で、
// 生成した文を、単独と、書ける取引の中で測る。直していない原因は KNOWN_LARGE にあり、再現は test/open/large-value-costs.test.ts。
//
//   node scripts/sweep.mjs test/large-value-costs.test.ts 1 60 --procs 2
//   LARGE_SEEDS=7 STATS=1 npx vitest run test/large-value-costs.test.ts     # 文ごとの費用と、直していない原因の検出の数を出す

import { describe, expect, it, vi } from "vitest";
import { KNOWN_LARGE, formatLargeFinding, largeFailures, runLargeSeed, type LargeReport, type Mutation } from "./cost/large-values";

// Worker が 1 回の水和で持つ値の大きさを測るために、行を水和する関数を包む (test/cost/worker-held.ts)。
vi.mock("../src/codec/toast", async (importOriginal) => {
  const real = await importOriginal<typeof import("../src/codec/toast")>();
  const { measuring } = await import("./cost/worker-held");
  return { ...real, decodeMatchingTableRowsAsync: measuring(real.decodeMatchingTableRowsAsync) };
});

const SEEDS = (process.env.LARGE_SEEDS ?? "1,2,3,4").split(",").map(Number);

function print(report: LargeReport) {
  console.log(`seed ${report.seed}: ${report.key}, ${report.layout}`);
  for (const c of report.costs)
    console.log(
      `${String(c.index).padStart(3)} ${c.mode.padEnd(4)} ${c.shape.padEnd(22)} 行 ${String(c.cost.rows).padStart(4)} チャンク ${String(c.cost.chunks).padStart(3)}/${String(c.needChunks).padStart(3)} RPC ${String(c.cost.rpcs).padStart(3)} 段 ${String(c.cost.trips).padStart(3)} 受け取り ${String(c.cost.received).padStart(9)} 答え ${String(c.answerBytes).padStart(9)} 要る ${String(c.needBytes).padStart(9)} 持つ ${String(c.cost.held).padStart(8)} ${c.cost.methods}`,
    );
  const by = new Map<string, number>();
  for (const f of report.findings) by.set(`${f.kind} (${f.cause})`, (by.get(`${f.kind} (${f.cause})`) ?? 0) + 1);
  console.log([...by].map(([k, n]) => `${k} × ${n}`).join("\n"));
}

describe("費用オラクル: 大きい値を持つ表", () => {
  for (const seed of SEEDS)
    it(`seed ${seed}: 大きい列を読まない文はチャンクを読まず、読む文の往復と受け取る量は、読む値の大きさで決まる`, async () => {
      const report = await runLargeSeed(seed);
      if (process.env.STATS) print(report);
      // Worker が持つ量を測れている (水和する関数を包めていなければ、0 のまま)。
      expect(Math.max(...report.costs.map((c) => c.worker.output))).toBeGreaterThan(64 * 1024);
      // 大きい値を読む文も、読まない文も流れている。
      expect(report.costs.filter((c) => c.needChunks > 0).length).toBeGreaterThan(10);
      expect(report.costs.filter((c) => c.needChunks === 0).length).toBeGreaterThan(10);
      const failed = largeFailures(report);
      expect(failed.length, `${report.ddl.join(";\n")}\n\n${failed.slice(0, 6).map(formatLargeFinding).join("\n\n")}`).toBe(0);
    }, 300_000);

  // 直していない原因は、今も見つかっている (直ったら、KNOWN_LARGE から外して、再現を test/ に移す)。
  it("直していない原因の検出は、どれも今も出る", async () => {
    const seen = new Set<string>();
    // 種 10 は、表が Region に分かれる配置で、原因の全部が出る (top-n-per-region は、表が分かれていないと出ない)。
    for (const seed of [10]) for (const f of (await runLargeSeed(seed)).findings) seen.add(`${f.cause}: ${f.kind}`);
    const known = Object.entries(KNOWN_LARGE).flatMap(([cause, { kinds }]) => kinds.map((kind) => `${cause}: ${kind}`));
    expect([...seen].sort().join("\n")).toBe(known.sort().join("\n"));
  }, 300_000);

  // 陰性対照: 測る相手に変異を掛ける。変異のない同じ seed にはない検出が出ること。
  it.each([
    // 大きさの分かっている値を、応答に載る分ずつに分けて並べて読むのをやめる。応答が 1 MiB で切れるたびに、続きを直列に待つ。
    ["no-sizes", "trips-over", 1],
    // Region が、文の読まない列も行から取り出す。大きい列を読まない文が、チャンクを読む。
    ["no-prune", "chunks-unselected", 1],
    // Region の上位 n 件が、候補の全部の行の大きい値を読む。表が Region に分かれた配置 (種 4) でも見つかる。
    ["eager-top-n", "chunks-over-regions", 4],
  ] as const)("陰性対照 %s: %s が見つかる", async (mutation: Mutation, kind, seed) => {
    const key = (f: { kind: string; cause: string; index: number; mode: string }) => `${f.kind} ${f.cause} #${f.index} ${f.mode}`;
    const had = new Set((await runLargeSeed(seed)).findings.map(key));
    const report = await runLargeSeed(seed, { mutation });
    const fresh = report.findings.filter((f) => !had.has(key(f)));
    if (process.env.STATS) console.log(mutation, fresh.map(formatLargeFinding).join("\n"));
    expect(report.findings.filter((f) => f.kind === "answer")).toEqual([]);
    expect(fresh.filter((f) => f.kind === kind).length).toBeGreaterThan(0);
    // 変異は、直していない原因の検出に紛れない: 試験を落とす検出になる。
    expect(largeFailures(report).filter((f) => f.kind === kind).length).toBeGreaterThan(0);
  }, 300_000);
});
