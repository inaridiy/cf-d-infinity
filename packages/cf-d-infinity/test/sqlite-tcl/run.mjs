#!/usr/bin/env node
// SQLite 本家の TCL テストの SQL を D∞ と SQLite に流して比べ、原因ごとに集計する。
//
//   sh test/sqlite-tcl/fetch.sh                     # 初回だけ (git には入れない)
//   node test/sqlite-tcl/run.mjs                    # 全ファイル。結果は .cache/report.md と .cache/summary.json
//   node test/sqlite-tcl/run.mjs --files '^select'  # 名前で絞る
//   --jobs 4  並列数   --regions 1  Region を 1 つにする   --out DIR  結果の置き場   --reextract  SQL を取り出し直す
//
// 1 文が 20 秒返らなければ、そのプロセスを止めて timeout と数え、その文を飛ばしてファイルを流し直す。
import { buildSync } from "esbuild";
import { fork } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync, mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { basename, join, resolve } from "node:path";
import { pathToFileURL } from "node:url";

const here = import.meta.dirname;
const src = join(here, ".src");
const args = process.argv.slice(2);
const flag = (name) => {
  const i = args.indexOf(name);
  return i < 0 ? undefined : args.splice(i, 2)[1];
};
const has = (name) => {
  const i = args.indexOf(name);
  return i >= 0 && args.splice(i, 1).length > 0;
};
const filter = new RegExp(flag("--files") ?? ".");
const jobs = Number(flag("--jobs") ?? 4);
const regions = Number(flag("--regions") ?? 4);
const out = resolve(flag("--out") ?? join(here, ".cache"));
const reextract = has("--reextract");
if (args.length || !(jobs >= 1) || ![1, 4].includes(regions)) {
  console.error("usage: node test/sqlite-tcl/run.mjs [--files RE] [--jobs N] [--regions 1|4] [--out DIR] [--reextract]");
  process.exit(2);
}
if (!existsSync(join(src, "VERSION"))) {
  console.log("SQLite's test files are not fetched: run test/sqlite-tcl/fetch.sh first (skipped)");
  process.exit(0);
}
const STATEMENT_TIMEOUT_MS = 20_000;
const EXTRACT_TIMEOUT_MS = 60_000;

const scripts = join(here, ".cache", "scripts");
const results = join(out, "results");
const build = join(here, ".cache", "build");
// oracle の側は `ATTACH 'test.db2'` のような文でファイルを作る。作業ディレクトリを汚さないよう、捨てる場所で動かす。
const cwd = join(build, "cwd");
rmSync(cwd, { recursive: true, force: true });
for (const d of [scripts, results, build, cwd]) mkdirSync(d, { recursive: true });
buildSync({
  entryPoints: [join(here, "worker.ts"), join(here, "files.ts"), join(here, "report.ts")],
  bundle: true, format: "esm", platform: "node", target: "node24", outdir: build, outExtension: { ".js": ".mjs" }, sourcemap: "inline", logLevel: "warning",
});
const { exclusionReason } = await import(pathToFileURL(join(build, "files.mjs")).href);
const { writeReport } = await import(pathToFileURL(join(build, "report.mjs")).href);

const all = ["test", "fts5"].flatMap((d) => readdirSync(join(src, d)).filter((f) => f.endsWith(".test")).sort().map((f) => join(src, d, f)));
const excluded = all.map((f) => [basename(f, ".test"), exclusionReason(basename(f, ".test"))]).filter(([, r]) => r);
const files = all.filter((f) => !exclusionReason(basename(f, ".test")) && filter.test(basename(f, ".test")));

// 取り出しの道具が変わったら、取り出し直す。
const stamp = createHash("sha256");
for (const f of ["extract.tcl", "prelude.tcl", "extract.ts", "sql-text.ts"]) stamp.update(readFileSync(join(here, f)));
const stampFile = join(scripts, "STAMP");
const digest = stamp.digest("hex");
if (reextract || !existsSync(stampFile) || readFileSync(stampFile, "utf8") !== digest) {
  rmSync(scripts, { recursive: true, force: true });
  mkdirSync(scripts, { recursive: true });
  writeFileSync(stampFile, digest);
}

/** 子プロセス 1 つに仕事を渡し、終わるか、progress が timeoutMs 途絶えるまで待つ。 */
class Slot {
  child = null;
  spawn() {
    this.child = fork(join(build, "worker.mjs"), [], { cwd, execArgv: ["--max-old-space-size=1536", "--no-warnings", "--enable-source-maps"], stdio: ["ignore", "inherit", "inherit", "ipc"] });
  }
  run(job, timeoutMs) {
    if (!this.child) this.spawn();
    const child = this.child;
    let last = null;
    return new Promise((res) => {
      let timer;
      const end = (r) => {
        clearTimeout(timer);
        child.removeAllListeners();
        if (r.killed) {
          child.kill("SIGKILL");
          this.child = null;
        }
        res({ ...r, last });
      };
      const arm = () => {
        clearTimeout(timer);
        timer = setTimeout(() => end({ killed: "timeout" }), timeoutMs);
      };
      arm();
      child.on("message", (m) => {
        if (m.done) end({ error: m.error });
        else {
          last = m;
          arm();
        }
      });
      child.on("exit", (code, signal) => {
        this.child = null;
        end({ killed: `exited (${signal ?? code})` });
      });
      child.send(job);
    });
  }
  recycle() {
    this.stop();
    this.child = null;
  }
  stop() {
    this.child?.kill();
  }
}

async function one(slot, file) {
  const name = basename(file, ".test");
  const script = join(scripts, name + ".jsonl");
  if (!existsSync(script)) {
    const r = await slot.run({ kind: "extract", file, tclDir: here, out: script }, EXTRACT_TIMEOUT_MS);
    if (!existsSync(script)) {
      // 途中まで取り出せていれば、そこまでを使う。
      const partial = existsSync(script + ".tmp") ? readFileSync(script + ".tmp", "utf8") : "";
      const lines = partial.slice(0, partial.lastIndexOf("\n") + 1);
      writeFileSync(script, lines + JSON.stringify({ k: "end", why: `extraction ${r.killed ?? r.error}` }) + "\n");
    }
  }
  const result = join(results, name + ".jsonl");
  const skip = [];
  const extra = [];
  for (let attempt = 0; attempt < 8; attempt++) {
    const r = await slot.run({ kind: "compare", script, out: result, regions, skip }, STATEMENT_TIMEOUT_MS);
    if (r.error) extra.push({ n: r.last?.n ?? 0, v: "harness-error", key: r.error.split("\n").slice(0, 2).join(" "), sql: r.last?.sql });
    if (!r.killed) break;
    if (!r.last) {
      extra.push({ n: 0, v: "harness-error", key: String(r.killed) });
      break;
    }
    skip.push(r.last.n);
    extra.push({ n: r.last.n, v: r.killed === "timeout" ? "timeout" : "crash", key: r.killed === "timeout" ? "no answer" : `process ${r.killed}`, sql: r.last.sql });
    if (r.killed !== "timeout") break;
  }
  if (extra.length) writeFileSync(result, extra.map((e) => JSON.stringify(e) + "\n").join(""), { flag: "a" });
}

const started = Date.now();
const queue = [...files];
await Promise.all(
  Array.from({ length: jobs }, async () => {
    const slot = new Slot();
    let files = 0;
    for (let f = queue.shift(); f; f = queue.shift()) {
      await one(slot, f);
      // 大きなファイルの後にヒープが戻りきらないので、時々プロセスを入れ替える。
      if (++files % 20 === 0) slot.recycle();
    }
    slot.stop();
  }),
);
const text = writeReport({ scripts, results, out, names: files.map((f) => basename(f, ".test")), excluded, version: readFileSync(join(src, "VERSION"), "utf8").trim() });
console.log(text);
console.log(`${files.length} files in ${((Date.now() - started) / 1000).toFixed(0)} s; full report: ${join(out, "report.md")}`);
