// 未解決 (問題 44 と 68): DDL の名前の解決の検査 (部品は test/ddl-names.ts)。表、index、view の名前を、大文字と小文字、引用、`main.` を
// 変えて書いた DDL の列を、D∞ と SQLite に流して、文の結果、記録した表定義、行を比べる。
//
// いまの D∞ は、DDL の名前を書いたとおりの綴りで表定義から引くので、SQLite が通す文を断り、`main.` の付いた名前で落ちる。
// 直したら test/ へ移す。
//
//   OPEN=1 npx vitest run --project sim test/open/ddl-names.test.ts
//   SEEDS=1..2000 OPEN=1 npx vitest run --project sim test/open/ddl-names.test.ts
import { describe, expect, it } from "vitest";
import { REFUSALS, runNames } from "../ddl-names";
import { seedsOr } from "../sim";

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
});
