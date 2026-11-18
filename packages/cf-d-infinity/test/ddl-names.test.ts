// DDL の名前の解決の検査 (部品は test/ddl-names.ts。docs/design-unique-keys.md の「段 1 の続き」、未解決の問題 44 と 68)。表、index、
// view の名前を、大文字と小文字、引用、`main.` を変えて書いた DDL の列を、D∞ と SQLite に流して、文の結果、記録した表定義、行を比べる。
//
// `a91de81` (名前を書いてある綴りのまま表定義から引いていた) では、seed 1 から 2,000 の 1,989 個が落ちた。最後の試験は、その形を戻す
// スイッチ (ddlNamesAsWritten) で、この検査が落ちることを確かめる。既知の欠陥 (test/ddl-names.ts の knownOpen。どれも test/open/ に
// 再現がある) に当たる文は、流さずに数える。OPEN=1 では伏せない。
//
//   npx vitest run --project sim test/ddl-names.test.ts
//   SEEDS=1..2000 npx vitest run --project sim test/ddl-names.test.ts
//   FAULT=ddlNamesAsWritten npx vitest run --project sim test/ddl-names.test.ts
import { describe, expect, it } from "vitest";
import { ddlFaults } from "../src/sql/ddl";
import { REFUSALS, runNames } from "./ddl-names";
import { REFERENCE_ONLY, seedsOr } from "./sim";

const DEFAULTS = Array.from({ length: 150 }, (_v, i) => i + 1);
const seeds = seedsOr(DEFAULTS);

describe("DDL names resolved as SQLite resolves them", () => {
  const refused: Record<string, number> = {};
  const masked: Record<string, number> = {};
  let accepted = 0;
  let rejected = 0;
  for (const seed of seeds) {
    it(`seed ${seed}`, async () => {
      const r = await runNames(seed);
      accepted += r.accepted;
      rejected += r.rejected;
      for (const [id, n] of Object.entries(r.refused)) refused[id] = (refused[id] ?? 0) + n;
      for (const [id, n] of Object.entries(r.masked)) masked[id] = (masked[id] ?? 0) + n;
      // 違いの説明を、そのまま誤りの文にする (JSON の報告でも切れない。scripts/sweep.mjs の集計が読む)。
      if (r.problems.length > 0) throw new Error(`seed ${seed}, ${r.shards} shards: ${r.problems[0]}`);
    });
  }

  it("meets every listed refusal, and compares DDL that SQLite accepts and refuses", () => {
    console.log(`DDL-NAMES ${seeds.length} seeds: ${accepted} DDL accepted by both, ${rejected} refused by both; refused by shape ${JSON.stringify(refused)}; masked ${JSON.stringify(masked)}`);
    if (seeds !== DEFAULTS) return;
    for (const r of REFUSALS) expect(refused[r.id] ?? 0, r.id).toBeGreaterThan(0);
    expect(accepted).toBeGreaterThan(seeds.length * 3);
    expect(rejected).toBeGreaterThan(seeds.length);
  });

  // 検査が検査になっていることの確かめ。名前を書いてある綴りのまま引く形 (2026-11-18 まで) に戻すと、落ちる seed がある。
  // 基準経路だけの実行でも、DDL の解釈は同じなので落ちるが、通常の実行で確かめれば足りる。
  it.skipIf(REFERENCE_ONLY)("fails on names read as written (ddlNamesAsWritten)", async () => {
    const before = ddlFaults.namesAsWritten;
    ddlFaults.namesAsWritten = true;
    try {
      const failed: number[] = [];
      for (const seed of DEFAULTS.slice(0, 40)) if ((await runNames(seed)).problems.length > 0) failed.push(seed);
      console.log(`DDL-NAMES with ddlNamesAsWritten: ${failed.length} of 40 seeds fail, first ${failed.slice(0, 5).join(", ")}`);
      expect(failed.length).toBeGreaterThan(20);
    } finally {
      ddlFaults.namesAsWritten = before;
    }
  });
});
