#!/usr/bin/env node
// 実アプリの migration (.sql) を D∞ と SQLite の両方に流し、そのまま動くアプリの割合と、足りない機能の順位を出す。
//
//   node scripts/real-schemas.mjs <ディレクトリ> [--procs 4] [--seed 1] [--rows 12] [--rounds 3] [--out <報告先>] [--only <名前の一部>]
//
// <ディレクトリ> の下は `<アプリ>/migrations/*.sql` と、あれば `<アプリ>/queries.sql`。集めた .sql は他人の物なので、
// リポジトリには入れない。出力先 (既定は <ディレクトリ>/../report) に、アプリごとの JSON と summary.json / summary.md を書く。
import { spawn } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, readdirSync, rmSync, statSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { build } from "esbuild";

const args = process.argv.slice(2);
const flag = (name, fallback) => {
  const i = args.indexOf(name);
  return i < 0 ? fallback : args.splice(i, 2)[1];
};
const procs = Number(flag("--procs", "4"));
const seed = flag("--seed", "1");
const rows = flag("--rows", "12");
const rounds = flag("--rounds", "3");
const only = flag("--only", "");
const outFlag = flag("--out");
const stuckMs = Number(flag("--stuck", "15000")); // 1 つの問い合わせがこれより長く掛かれば、終わらない物として飛ばす
const root = args[0] && resolve(args[0]);
if (!root || !existsSync(root)) {
  console.error("usage: node scripts/real-schemas.mjs <directory of <app>/migrations/*.sql> [--procs n] [--seed n] [--rows n] [--rounds n] [--out dir] [--only text]");
  process.exit(2);
}
const out = resolve(outFlag ?? join(root, "..", "report"));
mkdirSync(join(out, "apps"), { recursive: true });
const bundle = join(out, "run.mjs");
await build({
  entryPoints: [join(import.meta.dirname, "../test/real-schemas/run.ts")],
  bundle: true, platform: "node", format: "esm", target: "node24", outfile: bundle, logLevel: "error",
});

const apps = readdirSync(root).filter((a) => existsSync(join(root, a, "migrations")) && a.includes(only));
const failed = [];
let next = 0;

/** 1 つのアプリを子プロセスで流す。終われば null、終わらない問い合わせがあればその文、ほかの誤りなら { error }。 */
function runApp(app, file) {
  const current = `${file}.current`;
  rmSync(current, { force: true });
  return new Promise((done) => {
    const p = spawn(process.execPath, ["--max-old-space-size=2048", "--no-warnings", bundle, join(root, app), file, seed, rows, rounds], { stdio: ["ignore", "ignore", "pipe"], timeout: 300_000 });
    let err = "";
    let stuck = null;
    const watch = setInterval(() => {
      if (!existsSync(current) || Date.now() - statSync(current).mtimeMs < stuckMs) return;
      stuck = readFileSync(current, "utf8");
      p.kill("SIGKILL");
    }, 1000);
    p.stderr.on("data", (b) => (err = (err + b).slice(-600)));
    p.on("close", (code) => {
      clearInterval(watch);
      rmSync(current, { force: true });
      done(code === 0 ? null : (stuck ?? { error: err.trim().split("\n").slice(-6).join(" / ") || "timeout" }));
    });
  });
}

await Promise.all(
  Array.from({ length: procs }, async () => {
    while (next < apps.length) {
      const app = apps[next++];
      const file = join(out, "apps", `${app}.json`);
      const skip = [];
      rmSync(`${file}.skip`, { force: true });
      for (;;) {
        const r = await runApp(app, file);
        if (r === null) break;
        if (typeof r !== "string" || skip.length >= 5) {
          failed.push([app, typeof r === "string" ? "too many queries that do not finish" : r.error]);
          break;
        }
        skip.push(r);
        writeFileSync(`${file}.skip`, JSON.stringify(skip));
      }
    }
  }),
);

const bad = new Set(failed.map(([a]) => a));
const reports = apps.filter((a) => !bad.has(a)).map((a) => JSON.parse(readFileSync(join(out, "apps", `${a}.json`), "utf8")));
const FK = "foreign keys";
/** 1 つの仕事でまとめて足す物は、順位では 1 つに数える。 */
const GROUPS = [
  [/^function json|^table-valued json_/, "JSON functions, json_each / json_tree"],
  [/^fts5 |^function (snippet|highlight)$/, "FTS5 options (external content, porter, remove_diacritics 2, …)"],
  [/^function random(blob)?$/, "random() / randomblob()"],
  [/^function (changes|total_changes|last_insert_rowid)$/, "changes() / last_insert_rowid()"],
  [/^(ALTER TABLE (DROP|RENAME) COLUMN)$/, "ALTER TABLE DROP / RENAME COLUMN"],
  [/^PRAGMA /, "other PRAGMAs"],
  [/^sqlite_(master|sequence)$|^table-valued pragma_/, "sqlite_master, sqlite_sequence, pragma_*()"],
];
const groupOf = (label) => GROUPS.find(([re]) => re.test(label))?.[1] ?? label;
const pct = (n) => `${n} (${((100 * n) / Math.max(1, reports.length)).toFixed(0)}%)`;
const blockersOf = (r, without = []) => [...new Set(Object.keys(r.blockers).map(groupOf))].filter((b) => !without.includes(b));
/** 移行だけでなく、取り出せた問い合わせが 1 つも断られないためにも要る機能。 */
const needsOf = (r, without = []) => [...new Set([...Object.keys(r.blockers), ...Object.keys(r.queries.refused)].map(groupOf))].filter((b) => !without.includes(b));
const count = (needs, have) => reports.filter((r) => needs(r, have).length === 0).length;
const loads = (have) => count(blockersOf, have);

/** 機能 → それを要するアプリの数と文の数。 */
function tally(pick) {
  const t = new Map();
  for (const r of reports) {
    for (const [k, n] of Object.entries(pick(r))) {
      const e = t.get(k) ?? { apps: 0, statements: 0 };
      e.apps++;
      e.statements += n;
      t.set(k, e);
    }
  }
  return [...t].map(([name, e]) => ({ name, ...e })).sort((a, b) => b.apps - a.apps || b.statements - a.statements);
}

/** 足すと動くアプリが最も増える順。1 つでは増えないときは、組で最も効率のよい物の中から、要するアプリが多い物を先に足す。 */
function order(start, needs = blockersOf) {
  const have = [...start];
  const steps = [];
  for (;;) {
    const open = reports.map((r) => needs(r, have)).filter((b) => b.length > 0);
    if (open.length === 0) break;
    // アプリを 1 つ動かすのに要る残りの組ごとに、動くようになる数 / 足す数 を比べる。
    let best = null;
    for (const set of open) {
      const gain = open.filter((b) => b.every((x) => set.includes(x))).length;
      const score = gain / set.length;
      if (!best || score > best.score || (score === best.score && set.length < best.set.length)) best = { set, score };
    }
    const need = (f) => open.filter((b) => b.includes(f)).length;
    for (const f of [...best.set].sort((a, b) => need(b) - need(a))) {
      have.push(f);
      steps.push({ feature: f, loads: count(needs, have) });
    }
  }
  return steps;
}

const blockers = tally((r) => r.blockers);
const grouped = tally((r) => {
  const g = {};
  for (const [k, n] of Object.entries(r.blockers)) g[groupOf(k)] = (g[groupOf(k)] ?? 0) + n;
  return g;
});
const soleWithoutFk = (f) => reports.filter((r) => { const b = blockersOf(r, [FK]); return b.length === 1 && b[0] === f; }).length;
const summary = {
  apps: reports.length, failed,
  statements: reports.reduce((s, r) => s + r.statements, 0),
  accepted: reports.reduce((s, r) => s + r.accepted, 0),
  sqliteRefused: reports.reduce((s, r) => s + r.sqliteRefused, 0),
  loadsAsIs: loads([]), loadsWithoutFk: loads([FK]),
  groups: grouped.map((b) => ({ ...b, only: soleWithoutFk(b.name) })), blockers,
  orderWithoutFk: order([FK]),
  worksAsIs: count(needsOf, []), worksWithoutFk: count(needsOf, [FK]), orderWithQueries: order([FK], needsOf),
  schemaFeatures: tally((r) => r.schemaFeatures), queryFeatures: tally((r) => r.queryFeatures),
  queries: {
    total: reports.reduce((s, r) => s + r.queries.total, 0), equal: reports.reduce((s, r) => s + r.queries.equal, 0),
    orderOnly: reports.reduce((s, r) => s + r.queries.orderOnly, 0), bothError: reports.reduce((s, r) => s + r.queries.bothError, 0),
    different: reports.reduce((s, r) => s + r.queries.different, 0), refused: tally((r) => r.queries.refused),
  },
  findings: Object.fromEntries(tally((r) => Object.fromEntries(r.findings.map((f) => [`${f.where}: ${f.kind}`, r.findings.filter((g) => g.where === f.where && g.kind === f.kind).length]))).map((x) => [x.name, x])),
};
writeFileSync(join(out, "summary.json"), JSON.stringify(summary, null, 1));
const table = (head, list) => [`| ${head.join(" | ")} |`, `|${head.map(() => "---").join("|")}|`, ...list.map((r) => `| ${r.join(" | ")} |`)].join("\n");
const md = [
  `Apps: ${reports.length}. Statements: ${summary.statements}, accepted unchanged: ${summary.accepted}, refused by SQLite too: ${summary.sqliteRefused}.`,
  `Whole history runs: as is ${pct(summary.loadsAsIs)}; with foreign key clauses stripped ${pct(summary.loadsWithoutFk)}.`,
  "", "## Blocking features", "", table(["feature", "apps", "statements", "only blocker (foreign keys stripped)"], summary.groups.map((b) => [b.name, b.apps, b.statements, b.only])),
  "", "### In detail", "", table(["refusal", "apps", "statements"], summary.blockers.map((b) => [b.name, b.apps, b.statements])),
  "", "## Best order, foreign key clauses stripped", "", table(["#", "feature", "apps that load"], summary.orderWithoutFk.map((s, i) => [i + 1, s.feature, pct(s.loads)])),
  "", "## Best order, counting refused queries too", "", `No refusal in the migrations or in the extracted queries: as is ${pct(summary.worksAsIs)}; with foreign key clauses stripped ${pct(summary.worksWithoutFk)}.`,
  "", table(["#", "feature", "apps without a refusal"], summary.orderWithQueries.map((s, i) => [i + 1, s.feature, pct(s.loads)])),
  "", "## Queries", "", `total ${summary.queries.total}, equal ${summary.queries.equal}, equal up to order ${summary.queries.orderOnly}, both fail ${summary.queries.bothError}, different ${summary.queries.different}`,
  "", table(["refused", "apps", "queries"], summary.queries.refused.map((b) => [b.name, b.apps, b.statements])),
  "", "## Findings", "", table(["kind", "apps", "count"], Object.values(summary.findings).map((b) => [b.name, b.apps, b.statements])),
  "", "## Feature use in schemas", "", table(["feature", "apps", "statements"], summary.schemaFeatures.map((b) => [b.name, b.apps, b.statements])),
  "", "## Feature use in queries", "", table(["feature", "apps", "queries"], summary.queryFeatures.map((b) => [b.name, b.apps, b.statements])),
].join("\n");
writeFileSync(join(out, "summary.md"), `${md}\n`);
console.log(md.split("\n## Feature use in schemas")[0]);
if (failed.length > 0) console.log("failed to run:", failed);
