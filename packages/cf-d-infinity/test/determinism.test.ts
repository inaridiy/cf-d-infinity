// src/ が非決定的な実時間・タイマー・乱数・UUID および禁止依存 (sql.js / node:sqlite) を
// 直接参照していないことを静的に検査し、VirtualRuntime の再現性を検証する。

import { readdirSync, readFileSync } from "node:fs";
import { join, relative } from "node:path";
import { describe, expect, it } from "vitest";
import { sleep } from "../src/runtime";
import { VirtualRuntime } from "./sim/virtual-runtime";

const SRC_DIR = join(import.meta.dirname, "../src");

function collectTsFiles(dir: string): string[] {
  const out: string[] = [];
  for (const ent of readdirSync(dir, { withFileTypes: true })) {
    const full = join(dir, ent.name);
    if (ent.isDirectory()) {
      out.push(...collectTsFiles(full));
    } else if (ent.name.endsWith(".ts")) {
      out.push(full);
    }
  }
  return out;
}

/** 注釈 (// と /* ... *\/) を空白に置換してコード本体のみを抽出する。 */
function stripComments(source: string): string {
  let out = "";
  let i = 0;
  const n = source.length;
  while (i < n) {
    const ch = source[i]!;
    const next = source[i + 1];
    if (ch === "/" && next === "/") {
      while (i < n && source[i] !== "\n") i++;
      continue;
    }
    if (ch === "/" && next === "*") {
      i += 2;
      while (i < n && !(source[i] === "*" && source[i + 1] === "/")) i++;
      i += 2;
      continue;
    }
    if (ch === "'" || ch === '"' || ch === "`") {
      const quote = ch;
      out += ch;
      i++;
      while (i < n) {
        const c = source[i]!;
        out += c;
        i++;
        if (c === "\\" && i < n) {
          out += source[i]!;
          i++;
          continue;
        }
        if (c === quote) break;
      }
      continue;
    }
    out += ch;
    i++;
  }
  return out;
}

const FORBIDDEN_PATTERNS: readonly { label: string; regex: RegExp }[] = [
  { label: "Date.now", regex: /\bDate\s*\.\s*now\b/ },
  { label: "new Date", regex: /\bnew\s+Date\b/ },
  { label: "setTimeout", regex: /\bsetTimeout\b/ },
  { label: "setInterval", regex: /\bsetInterval\b/ },
  { label: "clearTimeout", regex: /\bclearTimeout\b/ },
  { label: "clearInterval", regex: /\bclearInterval\b/ },
  { label: "Math.random", regex: /\bMath\s*\.\s*random\b/ },
  { label: "crypto.randomUUID", regex: /\bcrypto\s*\.\s*randomUUID\b/ },
  { label: "crypto.getRandomValues", regex: /\bgetRandomValues\b/ },
  { label: "performance.now", regex: /\bperformance\s*\.\s*now\b/ },
];

const FORBIDDEN_DEPS: readonly { label: string; regex: RegExp }[] = [
  { label: "sql.js", regex: /["']sql\.js["']/ },
  { label: "node:sqlite", regex: /["']node:sqlite["']/ },
];

describe("determinism static check", () => {
  it("forbids non-deterministic APIs and runtime SQLite imports across src/", () => {
    const files = collectTsFiles(SRC_DIR);
    expect(files.length).toBeGreaterThan(0);

    const violations: string[] = [];
    for (const file of files) {
      const rel = relative(SRC_DIR, file);
      const raw = readFileSync(file, "utf8");
      const code = stripComments(raw);

      for (const dep of FORBIDDEN_DEPS) {
        if (dep.regex.test(code)) {
          violations.push(`${rel}: forbidden dependency ${dep.label}`);
        }
      }

      if (rel === "runtime.ts") continue;

      for (const pat of FORBIDDEN_PATTERNS) {
        if (pat.regex.test(code)) {
          violations.push(`${rel}: forbidden direct call to ${pat.label}`);
        }
      }
    }

    expect(violations).toEqual([]);
  });
});

describe("VirtualRuntime", () => {
  it("reproduces identical random numbers, UUIDs, and timer ordering for the same seed", async () => {
    const runScenario = async (seed: number) => {
      const rt = new VirtualRuntime(seed, { startMs: 1_000_000 });
      const trace: string[] = [];

      const nums = Array.from({ length: 10 }, () => rt.random());
      const uuids = Array.from({ length: 5 }, () => rt.uuid());
      const bigs = Array.from({ length: 5 }, () => rt.rng.bigint64());

      const hCancel = rt.after(15, () => trace.push("cancelled"));
      rt.after(20, () => trace.push(`t20-a@${rt.now()}`));
      rt.after(10, () => {
        trace.push(`t10@${rt.now()}`);
        rt.after(10, () => trace.push(`t20-nested@${rt.now()}`));
      });
      rt.after(20, () => trace.push(`t20-b@${rt.now()}`));
      rt.cancel(hCancel);

      const sleepTask = (async () => {
        await sleep(rt, 25);
        trace.push(`sleep25@${rt.now()}`);
        await sleep(rt, 5);
        trace.push(`sleep30@${rt.now()}`);
      })();

      const steps = await rt.drain();
      await sleepTask;
      return { nums, uuids, bigs, trace, steps, finalMs: rt.now() };
    };

    const runA = await runScenario(42);
    const runB = await runScenario(42);
    const runC = await runScenario(43);

    expect(runA).toEqual(runB);
    expect(runA.nums).not.toEqual(runC.nums);
    expect(runA.uuids).not.toEqual(runC.uuids);
    expect(runA.uuids[0]).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
    expect(runA.trace).toEqual([
      "t10@1000010",
      "t20-a@1000020",
      "t20-b@1000020",
      "t20-nested@1000020",
      "sleep25@1000025",
      "sleep30@1000030",
    ]);
    expect(runA.finalMs).toBe(1_000_030);
  });

  it("supports advanceTo, advanceBy, step, and skewed VirtualClocks", async () => {
    const rt = new VirtualRuntime(7, { startMs: 5000 });
    const c1 = rt.makeClock(0);
    const c2 = rt.makeClock(250);
    const events: string[] = [];

    rt.after(100, () => events.push(`100:${c1.now()}:${c2.now()}`));
    rt.after(300, () => events.push(`300:${c1.now()}:${c2.now()}`));

    expect(rt.pendingCount()).toBe(2);
    expect(rt.nextFireAt()).toBe(5100);

    const fired1 = await rt.advanceBy(150);
    expect(fired1).toBe(1);
    expect(rt.now()).toBe(5150);
    expect(events).toEqual(["100:5100:5350"]);

    c2.setOffset(-100);
    const stepped = await rt.step();
    expect(stepped).toBe(true);
    expect(rt.now()).toBe(5300);
    expect(events).toEqual(["100:5100:5350", "300:5300:5200"]);
    expect(await rt.step()).toBe(false);
    expect(rt.nextFireAt()).toBeNull();
  });
});
