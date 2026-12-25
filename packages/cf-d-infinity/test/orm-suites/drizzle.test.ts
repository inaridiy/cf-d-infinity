// Drizzle ORM と drizzle-kit の、本物の SQLite のテストを D∞ に流す。上流のテストは入れていないので、取ってきたときだけ動く。
//
//   export ORM_SUITES_DIR=/path/to/scratch
//   node test/orm-suites/fetch.mjs
//   npx vitest run test/orm-suites/drizzle.test.ts      # 数だけを確かめる
//   node test/orm-suites/run.mjs                        # 原因の順位を出す
//
// expected.json は、これまでに通った数。減れば退行、増えたら書き換える。
import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";

const dir = process.env.ORM_SUITES_DIR;
const ready = dir !== undefined && existsSync(join(dir, "src/drizzle")) && existsSync(join(dir, "node_modules/vitest"));
type Counts = Record<"applicable" | "dinf" | "dinf-nofk", number>;
const expected = JSON.parse(readFileSync(join(import.meta.dirname, "expected.json"), "utf8")) as Record<string, Counts>;

describe.skipIf(!ready)("Drizzle の本物のテスト", () => {
  it.each(Object.keys(expected))("%s: 通る数が減っていない", { timeout: 600_000 }, async (suite) => {
    // 型のない道具なので、読み込みは実行時に行う。
    const runner = "./run.mjs";
    const { runAll } = (await import(runner)) as {
      runAll(suite: string): Promise<{ applicable: number; runs: Record<string, { passed: number }> }>;
    };
    const r = await runAll(suite);
    const want = expected[suite]!;
    expect(r.applicable).toBe(want.applicable);
    expect(r.runs.dinf!.passed).toBeGreaterThanOrEqual(want.dinf);
    expect(r.runs["dinf-nofk"]!.passed).toBeGreaterThanOrEqual(want["dinf-nofk"]);
  });
});
