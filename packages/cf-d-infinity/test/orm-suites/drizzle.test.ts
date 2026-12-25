// Drizzle ORM と drizzle-kit の、本物の SQLite のテストを D∞ に流す。上流のテストは入れていないので、取ってきたときだけ動く。
//
//   export ORM_SUITES_DIR=/path/to/scratch
//   node test/orm-suites/fetch.mjs
//   npx vitest run test/orm-suites/drizzle.test.ts      # 数だけを確かめる
//   node test/orm-suites/run.mjs                        # 原因の順位を出す
//
// expected.json は、これまでに通った数。減れば退行、増えたら書き換える。
// row-order は、ORDER BY のない読み取りの順に頼っていて落ちるテストの数。見分け方は run.mjs にあり、
// D∞ はその順を合わせないと決めている (docs/overview.md の違いの一覧)。applicable から dinf と row-order を引いた残りが、
// ほかの原因で落ちてよい数になる。
import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";

const dir = process.env.ORM_SUITES_DIR;
const ready = dir !== undefined && existsSync(join(dir, "src/drizzle")) && existsSync(join(dir, "node_modules/vitest"));
type Counts = Record<"applicable" | "dinf" | "dinf-nofk" | "row-order", number>;
const expected = JSON.parse(readFileSync(join(import.meta.dirname, "expected.json"), "utf8")) as Record<string, Counts>;

type Run = { passed: number; failures: { test: string }[]; rowOrder: string[] };

describe.skipIf(!ready)("Drizzle の本物のテスト", () => {
  it.each(Object.keys(expected))("%s: 通る数が減っていない", { timeout: 600_000 }, async (suite) => {
    // 型のない道具なので、読み込みは実行時に行う。
    const runner = "./run.mjs";
    const { runAll } = (await import(runner)) as {
      runAll(suite: string): Promise<{ applicable: number; runs: Record<string, Run> }>;
    };
    const r = await runAll(suite);
    const want = expected[suite]!;
    expect(r.applicable).toBe(want.applicable);
    expect(r.runs.dinf!.passed).toBeGreaterThanOrEqual(want.dinf);
    expect(r.runs["dinf-nofk"]!.passed).toBeGreaterThanOrEqual(want["dinf-nofk"]);
    const order = new Set(r.runs.dinf!.rowOrder);
    const others = r.runs.dinf!.failures.map((f) => f.test).filter((t) => !order.has(t));
    expect(others.length, others.join("\n")).toBeLessThanOrEqual(want.applicable - want.dinf - want["row-order"]);
  });
});
