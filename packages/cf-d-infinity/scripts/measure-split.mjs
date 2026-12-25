#!/usr/bin/env node
// 自動 Split の設計のための測定。閾値・子の大きさ・やり直しの間隔を決める数字を出す (specs/README.md の Q3b)。
//
//   node scripts/measure-split.mjs sim                 # シミュレータ: 要求の数・バイト数・ページ数 (決定的)
//   node scripts/measure-split.mjs sim 1,4,16,64       # 生きた行の大きさ (MiB) を指定
//   node scripts/measure-split.mjs workerd             # 手元の workerd (Miniflare): 時間・利用者から見た待ち・メモリ
//   node scripts/measure-split.mjs workerd 8,32,128
//   node scripts/measure-split.mjs workerd-ddl 128     # 分割の間に届いた CREATE TABLE が、今の作りでどう見えるか
//   node scripts/measure-split.mjs auto 256 --threshold 33554432   # 運用者が呼ばずに何世代か自動で割れる間の、利用者の文と MetaDO
//   node scripts/measure-split.mjs auto-ddl 100,1000,3000          # 既定の閾値の自動 Split の途中 (ms 後) に届いた CREATE TABLE
//   node scripts/measure-split.mjs probe               # workerd の databaseSize とアラームの性質
//
// どれも Cloudflare には触れない。結果は JSON で標準出力に出す (--out <file> でファイルにも書く)。
// シミュレータの時間は Node の CPU の時間、workerd の時間は 1 台の計算機の中の往復で、Cloudflare では DO・R2 への往復が上に乗る。
import { build } from "esbuild";
import { mkdirSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

const root = new URL("..", import.meta.url).pathname;
const args = process.argv.slice(2);
const flag = (name) => {
  const i = args.indexOf(name);
  return i < 0 ? undefined : args.splice(i, 2)[1];
};
const out = flag("--out");
// workerd の測定で、調整役の要求の前に入れる待ち (ms)。-1 で入れない。scripts/measure-split/workerd.ts の hopMs を参照。
const hop = Number(flag("--hop") ?? 0);
// auto の閾値 (DINF_SPLIT_THRESHOLD_BYTES)。
const threshold = Number(flag("--threshold") ?? 32 << 20);
const [mode = "sim", sizesArg] = args;
const sizes = sizesArg?.split(",").map(Number);

/** TypeScript の駆動部を束ねて読み込む。 */
async function load(entry) {
  // 束ねた物は、このパッケージの node_modules が見える場所に置く (.wrangler/ は git が無視する)。
  const dir = join(root, ".wrangler", `measure-${process.pid}`);
  mkdirSync(dir, { recursive: true });
  const outfile = join(dir, "driver.mjs");
  await build({
    entryPoints: [join(root, entry)],
    bundle: true,
    format: "esm",
    platform: "node",
    target: "node22",
    packages: "external",
    outfile,
    logLevel: "silent",
  });
  try {
    return await import(pathToFileURL(outfile).href);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

const result = { mode, at: new Date().toISOString(), node: process.version };
if (mode === "sim") {
  const { measureSplit, measureDelete } = await load("scripts/measure-split/sim.ts");
  result.splits = [];
  for (const mib of sizes ?? [1, 4, 16, 64]) {
    for (const writes of [false, true]) {
      const m = await measureSplit(mib, 1024, writes);
      result.splits.push(m);
      console.error(`sim split ${mib} MiB writes=${writes}: ${m.ms.whole.toFixed(0)} ms, ${m.rpcTotal} RPC, ${m.r2.put} PUT`);
    }
  }
  // 行が小さいと、同じ大きさでも行数が増える。全ての行を読む統計と、ページあたりの行数に効く。
  result.splits.push(await measureSplit(Math.min(16, Math.max(...(sizes ?? [16]))), 128, false));
  result.delete = await measureDelete(Math.min(16, Math.max(...(sizes ?? [16]))), 1024);
} else if (["workerd", "workerd-ddl", "probe", "auto", "auto-ddl"].includes(mode)) {
  const { measureWorkerd, probeWorkerd, measureAuto, measureAutoDdl } = await load("scripts/measure-split/workerd.ts");
  if (mode === "probe") result.probe = await probeWorkerd(root);
  else if (mode === "auto") {
    result.auto = await measureAuto(root, sizes?.[0] ?? 256, threshold);
    const a = result.auto;
    console.error(`auto: ${a.regions} regions, ${a.generations} generations, rows ${a.rowsAfter}/${a.rows}`);
    console.error(`statements: ${JSON.stringify(a.statements)}`);
    console.error(`meta ms: ${JSON.stringify(a.metaMs)}`);
    console.error(`stats pages: ${JSON.stringify(a.statsPages)}`);
  } else if (mode === "auto-ddl") {
    result.ddl = [];
    for (const afterMs of sizes ?? [100, 1000, 3000, 6000, 9000]) {
      const r = await measureAutoDdl(root, afterMs);
      result.ddl.push(r);
      console.error(`auto-ddl +${r.sentAtMs} ms: CREATE TABLE ${r.ddl.ok ? "ok" : r.ddl.error} in ${r.ddl.ms} ms; regions ${r.regionsAfter} after ${r.secondsUntilSplit} s`);
    }
  }
  else if (mode === "workerd-ddl") {
    result.splits = [];
    for (const mib of sizes ?? [128]) {
      const m = await measureWorkerd(root, mib, 1024, false, hop, 300);
      result.splits.push(m);
      console.error(`workerd split ${mib} MiB: ${m.ms.whole} ms; CREATE TABLE sent at +${m.ddlDuringSplit.sentAtMs} ms: ${JSON.stringify(m.ddlDuringSplit)}`);
    }
  } else {
    result.splits = [];
    for (const mib of sizes ?? [8, 32, 128]) {
      for (const writes of [false, true]) {
        const m = await measureWorkerd(root, mib, 1024, writes, hop);
        result.splits.push(m);
        console.error(`workerd split ${mib} MiB writes=${writes}: ${m.ms.whole} ms, frozen ${m.ms.freezeToPublic} ms`);
      }
    }
  }
} else {
  console.error("usage: node scripts/measure-split.mjs sim|workerd|workerd-ddl|auto|auto-ddl|probe [sizes] [--hop ms] [--threshold bytes] [--out file]");
  process.exit(2);
}
// 人が読む表 (標準エラー)。
const mib = (n) => (n / (1 << 20)).toFixed(1);
if (result.splits?.length) {
  console.error("\nlive MiB | row B | writes | db MiB before | children db MiB | whole ms | frozen ms | RPC | R2 put/get/list | R2 MiB put/get | peak held MiB | stats ms / pages, longest page ms");
  for (const m of result.splits)
    console.error(
      [
        mib(m.parent.liveBytes), m.rowBytes, m.concurrentWrites ? "yes" : "no",
        m.parent.databaseBytesLoaded === undefined ? mib(m.parent.databaseBytes) : `${mib(m.parent.databaseBytesLoaded)} -> ${mib(m.parent.databaseBytesMaintained)}`,
        m.children.map((c) => mib(c.databaseBytes)).join(" + "),
        Math.round(m.ms.whole), m.ms.freezeToPublic.toFixed(1), m.rpcTotal ?? "-",
        m.r2 ? `${m.r2.put}/${m.r2.get}/${m.r2.list}` : "-", m.r2 ? `${mib(m.r2.putBytes)}/${mib(m.r2.getBytes)}` : "-",
        m.coordinator ? mib(m.coordinator.peakInFlightBytes) : "-",
        m.statsMs ? `${m.statsMs.full.toFixed(1)}${m.statsMs.maxPage === undefined ? "" : ` / ${m.statsMs.pages} pages, longest ${m.statsMs.maxPage.toFixed(1)}`}` : "-",
      ].join(" | "),
    );
}
if (result.delete) {
  console.error("\nstep | live MiB | databaseBytes MiB | file MiB | free pages");
  for (const s of result.delete.steps) console.error([s.step, mib(s.liveBytes), mib(s.databaseBytes), mib(s.fileBytes), s.freePages].join(" | "));
}
const json = JSON.stringify(result, null, 2);
if (out) writeFileSync(out, json + "\n");
else console.log(json);
