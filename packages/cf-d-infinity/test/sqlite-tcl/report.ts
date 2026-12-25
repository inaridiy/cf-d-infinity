// 文ごとの結果 (results/*.jsonl) を、原因の見出しごとに集計する。
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import type { Outcome } from "./compare";
import type { ScriptItem } from "./extract";

interface Group {
  v: string;
  key: string;
  statements: number;
  files: Set<string>;
  blocked: number;
  samples: { file: string; n: number; test?: string; sql?: string; detail?: string }[];
}

interface Input {
  readonly scripts: string;
  readonly results: string;
  readonly out: string;
  readonly names: readonly string[];
  readonly excluded: readonly (readonly [string, string])[];
  readonly version: string;
}

const lines = <T>(path: string): T[] =>
  existsSync(path) ? readFileSync(path, "utf8").split("\n").filter(Boolean).map((l) => JSON.parse(l) as T) : [];

export function writeReport(input: Input): string {
  const totals = new Map<string, number>();
  const groups = new Map<string, Group>();
  const skipped = new Map<string, number>();
  const truncated: string[] = [];
  const slow: string[] = [];
  const bump = (m: Map<string, number>, k: string, by = 1) => m.set(k, (m.get(k) ?? 0) + by);
  const group = (v: string, key: string): Group => {
    const id = `${v}: ${key}`;
    let g = groups.get(id);
    if (!g) groups.set(id, (g = { v, key, statements: 0, files: new Set(), blocked: 0, samples: [] }));
    return g;
  };
  let extracted = 0;
  let dqs = 0;
  for (const name of input.names) {
    for (const it of lines<ScriptItem>(join(input.scripts, name + ".jsonl"))) {
      if (it.k === "sql") {
        extracted++;
        if (it.dqs) dqs++;
      } else if (it.k === "skip") bump(skipped, /^(unresolved command: \S+( \S+)?|invalid command name \S+|can't read \S+)/.exec(it.why)?.[0] ?? it.why.slice(0, 60));
      else if (it.k === "end" && it.why !== "done") truncated.push(`${name} (${it.why.slice(0, 80)})`);
    }
    let last = 0;
    // 流し直したファイルでは、止まった文が末尾に足してある。
    for (const o of lines<Outcome & { done?: boolean; complete?: boolean; ms?: number }>(join(input.results, name + ".jsonl"))) {
      if (o.done) {
        if (!o.complete) truncated.push(`${name} (time limit after ${last} statements)`);
        if ((o.ms ?? 0) > 5000) slow.push(`${name} ${(o.ms! / 1000).toFixed(0)} s`);
        continue;
      }
      last = o.n;
      bump(totals, o.v);
      if (o.v === "blocked") {
        const g = groups.get(o.key ?? "");
        if (g) g.blocked++;
        else group("blocked", o.key ?? "").statements++;
        continue;
      }
      if (o.v === "match" && !o.note) continue;
      const g = group(o.note ?? o.v, o.key ?? "");
      g.statements++;
      g.files.add(name);
      g.samples.push({ file: name, n: o.n, ...(o.test ? { test: o.test } : {}), ...(o.sql ? { sql: o.sql } : {}), ...(o.detail ? { detail: o.detail } : {}) });
    }
  }
  const compared = [...totals.values()].reduce((a, b) => a + b, 0);
  const order = ["crash", "timeout", "wrong-answer", "wrong-error", "resource-limit", "refused", "error-text", "column-name", "unspecified", "blocked", "skipped", "harness-error"];
  const sorted = [...groups.values()].sort((a, b) => order.indexOf(a.v) - order.indexOf(b.v) || b.files.size - a.files.size || b.statements - a.statements);
  const head = [
    `${input.version}: ${input.names.length} files, ${extracted} statements extracted, ${compared} results`,
    ...[...totals].sort((a, b) => b[1] - a[1]).map(([k, n]) => `  ${k.padEnd(16)} ${String(n).padStart(7)}  ${((100 * n) / compared).toFixed(1)}%`),
    `  (${dqs} statements had "string" literals rewritten to 'string')`,
  ].join("\n");
  const oneLine = (s: string, n: number) => s.replace(/\s+/g, " ").replaceAll("|", "\\|").slice(0, n);
  const md = [
    "```", head, "```", "",
    "| class | cause | statements | files | blocked later | shortest example |",
    "|---|---|---|---|---|---|",
    ...sorted.map((g) => {
      const s = [...g.samples].sort((a, b) => (a.sql?.length ?? 1e9) - (b.sql?.length ?? 1e9))[0];
      return `| ${g.v} | ${oneLine(g.key, 160)} | ${g.statements} | ${g.files.size} | ${g.blocked} | ${s ? `\`${oneLine(s.sql ?? "", 200)}\` (${s.file} #${s.n}) ${oneLine(s.detail ?? "", 160)}` : ""} |`;
    }),
    "", "## Tcl bodies that were left", "",
    ...[...skipped].sort((a, b) => b[1] - a[1]).slice(0, 60).map(([k, n]) => `- ${n} × ${oneLine(k, 100)}`),
    "", "## Files that were cut short", "", ...truncated.map((t) => `- ${t}`),
    "", `Files that took more than 5 seconds: ${slow.join(", ") || "none"}`,
    "", "## Files left out", "",
    ...[...new Set(input.excluded.map(([, r]) => r))].map((r) => {
      const fs = input.excluded.filter(([, x]) => x === r).map(([f]) => f);
      return `- ${r} (${fs.length}): ${fs.join(", ")}`;
    }), "",
  ].join("\n");
  writeFileSync(join(input.out, "report.md"), md);
  writeFileSync(
    join(input.out, "summary.json"),
    JSON.stringify({ totals: Object.fromEntries(totals), groups: sorted.map((g) => ({ ...g, files: [...g.files] })) }, null, 1),
  );
  return head;
}
