// 列の解決の検査 (docs/design-unique-keys.md の段 0 の (b))。DDL の解釈が表の制約と CREATE INDEX から読む列の名前と照合順序を、
// 同じ DDL を実行した SQLite の PRAGMA (table_xinfo、index_list、index_xinfo) と比べる。部品は test/unique-columns.ts にある。
//
// 段 1 で、表定義を記録する読み (Meta の読み) は、文を SQLite で実行して PRAGMA から読む読み (pragma) になった。段 0 が見つけた
// 3 つの欠陥の形を作る生成の指定は、その読みでは既定に入れる。
//   caseVariants    未解決の問題 31。表の制約と CREATE INDEX の列を、定義と違う大文字と小文字で書く。
//   tableCase       未解決の問題 44。CREATE INDEX の ON の表の名前を、定義と違う大文字と小文字で書く。
//   primaryKeyDesc  未解決の問題 45。列の定義の `INTEGER PRIMARY KEY DESC` (SQLite では rowid の別名にならない)。
// 構文木の読み (tree。scratch を渡さない parseDdl。試験だけが使う。2026-11-18 から、Worker の確かめ Db.assertReplays も PRAGMA の読みを
// 使う) は、名前を書いてある綴りのまま取るので、この 3 つの形で PRAGMA と食い違う。最後の 3 つの試験は、構文木の読みで、指定を入れるとこの検査が食い違いに気付くこと (検査が
// 検査になっていること) を確かめる。指定のない形では、2 つの読みは、断る形も記録する表定義も同じである (compareReadings)。
//
//   npx vitest run --project sim test/unique-columns.test.ts
//   SEEDS=1..5000 npx vitest run --project sim test/unique-columns.test.ts
import { describe, expect, it } from "vitest";
import { checkColumns, compareReadings, REFUSALS, type GenOptions } from "./unique-columns";
import { seedsOr } from "./sim";

const DEFAULTS = Array.from({ length: 400 }, (_v, i) => i + 1);
const seeds = seedsOr(DEFAULTS);
const KNOWN: { option: keyof GenOptions; what: string }[] = [
  { option: "caseVariants", what: "open problem 31 (a constraint column spelled in another case)" },
  { option: "tableCase", what: "open problem 44 (CREATE INDEX on a table name spelled in another case)" },
  { option: "primaryKeyDesc", what: "open problem 45 (INTEGER PRIMARY KEY DESC recorded as the rowid alias)" },
];
const ALL: GenOptions = { caseVariants: true, tableCase: true, primaryKeyDesc: true };

describe("constraint columns and collations read from SQLite's PRAGMA match SQLite's PRAGMA", () => {
  for (const [label, options] of [["names spelled as defined", {}], ["names spelled in other cases, and INTEGER PRIMARY KEY DESC", ALL]] as const) {
    const refused: Record<string, number> = {};
    let compared = 0;
    describe(label, () => {
      for (let k = 0; k < seeds.length; k += 100) {
        const chunk = seeds.slice(k, k + 100);
        it(`seeds ${chunk[0]} to ${chunk[chunk.length - 1]}`, () => {
          const problems: string[] = [];
          for (const seed of chunk) {
            const r = checkColumns(seed, options, "pragma");
            compared += r.compared;
            for (const [id, n] of Object.entries(r.refused)) refused[id] = (refused[id] ?? 0) + n;
            problems.push(...r.problems.map((p) => `seed ${seed}: ${p}`));
          }
          expect(problems.slice(0, 5)).toEqual([]);
        });
      }

      it("meets every listed refusal, and compares most statements", () => {
        // 断る形の一覧は、段 2 で減る。生成器がもう作らない形か、D∞ が受け付けるようになった形は、一覧から外す。
        console.log(`UNIQUE-COLUMNS ${label}, ${seeds.length} seeds: ${compared} statements compared; refused ${JSON.stringify(refused)}`);
        if (seeds !== DEFAULTS) return;
        for (const r of REFUSALS) expect(refused[r.id] ?? 0, r.id).toBeGreaterThan(0);
        expect(compared).toBeGreaterThan(seeds.length * 0.8);
      });
    });
  }
});

describe("the parse-tree reading and the PRAGMA reading", () => {
  it("refuse the same statements and record the same table definitions when every name is spelled as defined", () => {
    const problems = seeds.flatMap((seed) => compareReadings(seed).map((p) => `seed ${seed}: ${p}`));
    expect(problems.slice(0, 5)).toEqual([]);
  });

  for (const k of KNOWN) {
    it(`differ from SQLite's PRAGMA in the parse-tree reading for ${k.what} (${k.option})`, () => {
      const found = seeds.slice(0, 100).flatMap((seed) => checkColumns(seed, { [k.option]: true }, "tree").problems);
      console.log(`UNIQUE-COLUMNS tree reading with ${k.option}: ${found.length} problems in 100 seeds, first: ${found[0]}`);
      expect(found.length).toBeGreaterThan(0);
    });
  }
});
