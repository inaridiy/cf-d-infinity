// 規則 2 オラクル (I6): 乱択の費用オラクル。仕組みは test/cost/oracle.ts。
//
// 決まった seed をいくつか流す。もっと多くの seed は sweep で流す。
//
//   node scripts/sweep.mjs test/cost-oracle.test.ts 1 200
//   COST_SEEDS=17 npx vitest run test/cost-oracle.test.ts          # 落ちた seed の再現 (小さくした文と計画を出す)
//   COST_REPORT=/tmp/cost.jsonl ...                                # seed ごとの検出と費用を 1 行ずつ JSON で書き足す
//
// 文の数と詰め物の数は COST_STATEMENTS / COST_ROWS で変えられる。

import { appendFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import { DEFAULTS, failures, formatFinding, runAnswers, runSeed } from "./cost/oracle";

const SEEDS = (process.env.COST_SEEDS ?? "1,2,3,4").split(",").map(Number);
const options = {
  statements: Number(process.env.COST_STATEMENTS ?? DEFAULTS.statements),
  rows: Number(process.env.COST_ROWS ?? DEFAULTS.rows),
  shrink: process.env.COST_SHRINK !== "0",
};

describe("費用オラクル: SQLite が索引で引く文は、読む行と往復が表の大きさに依らない", () => {
  // オラクルが欠陥を見つけることの確認。最適化を止めると、どの文も表を読み切る。答えは変わらない。
  it("索引を使わない計画を見つける", async () => {
    const report = await runSeed(1, { statements: 16, rows: 100, shrink: false, disableOptimizations: true });
    expect(report.findings.filter((f) => f.kind === "answer" || f.kind === "txn-answer")).toEqual([]);
    const bounded = report.costs.filter((c) => c.bounded).length;
    const grows = new Set(report.findings.filter((f) => f.kind === "rows-grow").map((f) => f.index));
    // 主キーの 1 行を読む文だけは、最適化を止めても表を読み切らない。
    expect(grows.size).toBeGreaterThanOrEqual(bounded * 0.6);
  }, 120_000);

  for (const seed of SEEDS)
    it(`seed ${seed}`, async () => {
      const report = await runSeed(seed, options);
      if (process.env.COST_REPORT) appendFileSync(process.env.COST_REPORT, JSON.stringify(report) + "\n");
      const failed = failures(report);
      const message = [...report.repro, ...failed.map(formatFinding)].join("\n\n");
      expect(failed.length, `${report.ddl.join(";\n")}\n\n${message}`).toBe(0);
    }, 120_000);
});

describe("費用オラクル: Region の境目が slot の途中にあっても、表の走査は Region が行い、読む行は増えない", () => {
  // 行とその TOAST のチャンクは必ず同じ Region にあるので、slot の途中で分かれた表も Coprocessor に渡せる。
  // Worker が自分で読むと、主キーの範囲や順を読む文が、表を全部読むようになる (読む行 319 → 1,219)。その形が出るのは
  // `INTEGER PRIMARY KEY` の表を持つ seed なので、ここではそういう seed を流す (境目を理由に Worker が読んでいた頃は、どれも落ちた)。
  for (const seed of (process.env.COST_MID_SEEDS ?? "9,13,14").split(",").map(Number))
    it(`seed ${seed} (slot の途中の境目)`, async () => {
      const report = await runSeed(seed, { ...options, layout: "mid", shrink: false });
      const failed = failures(report);
      expect(failed.length, `${report.ddl.join(";\n")}\n\n${failed.map(formatFinding).join("\n\n")}`).toBe(0);
    }, 120_000);
});

describe("生成した文の答えは、複数の Region でも、未確定の書込を重ねた取引の中でも SQLite と一致する", () => {
  for (const seed of SEEDS)
    it(`答え seed ${seed}`, async () => {
      expect(await runAnswers(seed, Number(process.env.COST_ANSWER_STATEMENTS ?? 150))).toEqual([]);
    }, 120_000);
});
