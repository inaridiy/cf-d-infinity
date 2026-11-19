// 問題 67 (M24e: specs/m24e_build_wound.qnt / docs/design-catalog-epoch.md の M24e) の乱択検査 (生成器 18)。
//
// 既定 (OPEN なし) では、未解決の問題 67 の 2 つの既知の欠陥:
//   - KNOWN_BUILD_WITHDRAWN (m24e_red_today: build の後に期限を見てやり直さずに SQLITE_BUSY で落ちる)
//   - KNOWN_LAZY_PREPARE (m24e_red_lazy: やり直しの prepared が waitUntil を過ぎて届き/起き、怠惰に適用されて確定する)
// をマスクして数え、4 つの形 (build_withdrawn, lazy_before_deadline, lazy_after_build, wound_after_deadline) と
// 両方のマスク件数が 1 以上あることを確かめる。
// OPEN=1 ではマスクを外し、現在のコードで両方が見つかることを確かめる。
import { describe, expect, it } from "vitest";
import {
  KNOWN_LAZY_PREPARE,
  lockBuildWoundSeed,
  type BuildWoundReport,
  type BuildWoundShape,
} from "./ddl-build-wound";
import { KNOWN_BUILD_WITHDRAWN } from "./ddl-lock-holders";
import { seedsOr } from "./sim";

const OPEN = !!process.env.OPEN;
const TALLY = !!process.env.TALLY;
const DEFAULTS = Array.from({ length: 24 }, (_v, i) => i + 1);
const MASKED = new Set([KNOWN_BUILD_WITHDRAWN, KNOWN_LAZY_PREPARE]);

describe("DDL index build wounded after lock loss across wait deadlines (Generator 18 / M24e)", () => {
  const counts = new Map<string, number>();
  const shapes: Record<BuildWoundShape, number> = {
    build_withdrawn: 0,
    lazy_before_deadline: 0,
    lazy_after_build: 0,
    wound_after_deadline: 0,
  };
  const tally = (r: BuildWoundReport) => {
    shapes[r.run.script.shape]++;
    for (const f of r.findings) counts.set(f.kind, (counts.get(f.kind) ?? 0) + 1);
  };

  for (const seed of seedsOr(DEFAULTS)) {
    it(`seed ${seed}`, async () => {
      const r = await lockBuildWoundSeed(seed);
      tally(r);
      const unmasked = r.findings.filter((f) => OPEN || !MASKED.has(f.kind));
      if (TALLY) {
        console.log(
          `[gen18] seed=${seed} shape=${r.run.script.shape} shards=${r.run.script.shards} by=${r.run.script.woundBy} build=${r.run.script.slowBuildMs} end=${r.run.script.endAtMs} ddl=${r.run.ddlResult.split(" ")[0]}@${r.run.ddlMs} wounds=${r.run.woundsAfterSignal} findings=${JSON.stringify(r.findings.map((f) => f.kind))}`,
        );
      }
      expect(unmasked).toEqual([]);
    });
  }

  it("covers all M24e shapes and hits both m24e_red_today and m24e_red_lazy", () => {
    if (TALLY) {
      console.log(`[gen18] total counts=${JSON.stringify(Object.fromEntries(counts))} shapes=${JSON.stringify(shapes)}`);
    }
    if (OPEN || process.env.SEEDS) return;
    expect(shapes.build_withdrawn).toBeGreaterThan(0);
    expect(shapes.lazy_before_deadline).toBeGreaterThan(0);
    expect(shapes.lazy_after_build).toBeGreaterThan(0);
    expect(shapes.wound_after_deadline).toBeGreaterThan(0);
    expect(counts.get(KNOWN_BUILD_WITHDRAWN) ?? 0).toBeGreaterThan(0);
    expect(counts.get(KNOWN_LAZY_PREPARE) ?? 0).toBeGreaterThan(0);
  });

  it("is deterministic for a given seed", async () => {
    const a = await lockBuildWoundSeed(2);
    const b = await lockBuildWoundSeed(2);
    expect(a).toEqual(b);
  });
});
