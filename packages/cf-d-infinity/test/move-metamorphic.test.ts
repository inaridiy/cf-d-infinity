// 生成器 27 (test/move-metamorphic.ts): 範囲の移動に対するメタモルフィック検査のテスト。
//
// 既定の実行は 30 秒以内に収まる seed 数 (既定 20 seed) を流す。
// 番号のある既知の未解決問題 (67, 77, 78, 79, 80) は OPEN=1 でないとき伏せて数える。
// 番号のない未分類の発見は一切伏せない。
// 全量確認: SEEDS=1..300 OPEN=1 NODE_OPTIONS=--max-old-space-size=2500 nice -n 10 npx vitest run --maxWorkers=2 test/move-metamorphic.test.ts
import { describe, expect, it } from "vitest";
import {
  formatScript,
  makeMoveMetaScript,
  runMoveMetamorphic,
  shrinkMoveMetaScript,
  type Finding,
  type ProblemClass,
} from "./move-metamorphic";
import { seedsOr } from "./sim";

const OPEN = Boolean(process.env.OPEN);
const KNOWN_NUMBERED = new Set<ProblemClass>(["67", "77", "78", "79", "80"]);
const DEFAULT_SEEDS = Array.from({ length: 20 }, (_v, i) => i + 1);

function unmasked(findings: Finding[]): Finding[] {
  return OPEN ? findings : findings.filter((f) => !KNOWN_NUMBERED.has(f.cls));
}

describe("generator 27: metamorphic differential check for range moves", () => {
  it("is deterministic for a fixed seed", async () => {
    const a = await runMoveMetamorphic(1);
    const b = await runMoveMetamorphic(1);
    expect({ c: a.control.fingerprint, m: a.moved.fingerprint, f: a.findings }).toEqual({
      c: b.control.fingerprint,
      m: b.moved.fingerprint,
      f: b.findings,
    });
  }, 30_000);

  for (const seed of seedsOr(DEFAULT_SEEDS)) {
    it(`seed ${seed}: moves do not add failures, wrong rows, or unbounded waits`, async () => {
      const r = await runMoveMetamorphic(seed);
      const shown = unmasked(r.findings);
      if (process.env.TALLY) {
        const byCls: Record<string, number> = {};
        for (const f of r.findings) byCls[`${f.cls}:${f.category}`] = (byCls[`${f.cls}:${f.category}`] ?? 0) + 1;
        console.info(
          `TALLY gen27 seed=${seed} moves=${r.moved.moves.length} rpcs=${r.control.totalRpcs}/${r.moved.totalRpcs} ` +
            `findings=${r.findings.length} unmasked=${shown.length} classes=${JSON.stringify(byCls)}`,
        );
      }
      if (shown.length > 0) {
        const msg = [
          `seed ${seed} failed (${shown.length} unmasked finding(s)):`,
          ...shown.slice(0, 6).map((f) => `  [${f.cls}/${f.category}] ${f.detail}`),
          `--- script ---\n${formatScript(r.script)}`,
        ].join("\n");
        expect(shown, msg).toEqual([]);
      }
    }, 30_000);
  }

  if (process.env.SHRINK) {
    const targets = process.env.SHRINK.split(",").map((s) => Number(s.trim())).filter(Number.isFinite);
    for (const seed of targets) {
      it(`shrink seed ${seed}`, async () => {
        const init = makeMoveMetaScript(seed);
        const first = await runMoveMetamorphic(seed);
        const cats = new Set(first.findings.map((f) => `${f.cls}:${f.category}`));
        const shrunk = await shrinkMoveMetaScript(
          init,
          (r) => r.findings.some((f) => cats.has(`${f.cls}:${f.category}`)),
        );
        console.info(
          `\n=== SHRUNK seed ${seed} (${shrunk.evals} evals, ${init.units.length}->${shrunk.script.units.length} units, ` +
            `${init.moves.length}->${shrunk.script.moves.length} moves, ${init.delays.length}->${shrunk.script.delays.length} delays, ` +
            `${init.drops.length}->${shrunk.script.drops.length} drops, ${init.restarts.length}->${shrunk.script.restarts.length} restarts) ===\n` +
            `${formatScript(shrunk.script)}\n` +
            `findings:\n${shrunk.report.findings.map((f) => `  [${f.cls}/${f.category}] ${f.detail}`).join("\n")}\n`,
        );
        expect(shrunk.report.findings.length).toBeGreaterThan(0);
      }, 60_000);
    }
  }
});
