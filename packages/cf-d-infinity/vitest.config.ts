import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { defineConfig } from "vitest/config";

// D∞ v2 の試験設定。
// - test/open/ には未修正欠陥の再現を置く (`OPEN=1` のときのみ実行)。
// - miniflare を使う workerd 試験は sim の後に単一フォークで流す。
const open = process.env.OPEN ? [] : ["test/open/**"];

function collectTests(dir: string, prefix = "test"): string[] {
  if (!existsSync(dir)) return [];
  const out: string[] = [];
  for (const ent of readdirSync(dir, { withFileTypes: true })) {
    const rel = `${prefix}/${ent.name}`;
    if (ent.isDirectory()) {
      if (ent.name === "slt") continue;
      out.push(...collectTests(join(dir, ent.name), rel));
    } else if (ent.name.endsWith(".test.ts")) {
      out.push(rel);
    }
  }
  return out;
}

const allTests = collectTests(join(import.meta.dirname, "test"));
const workerd = allTests.filter((f) => /from "miniflare"/.test(readFileSync(join(import.meta.dirname, f), "utf8")));

export default defineConfig({
  test: {
    testTimeout: 30000,
    pool: "forks",
    projects: [
      {
        extends: true,
        test: {
          name: "sim",
          setupFiles: ["./test/sim/yield-between-tests.ts"],
          include: ["test/**/*.test.ts"],
          exclude: ["node_modules/**", "test/slt/**", ...workerd, ...open],
          sequence: { groupOrder: 0 },
        },
      },
      ...(workerd.length > 0
        ? [
            {
              extends: true,
              test: {
                name: "workerd",
                include: workerd,
                exclude: ["node_modules/**", ...open],
                sequence: { groupOrder: 1 },
                poolOptions: { forks: { singleFork: true } },
              },
            },
          ]
        : []),
    ],
  },
});
