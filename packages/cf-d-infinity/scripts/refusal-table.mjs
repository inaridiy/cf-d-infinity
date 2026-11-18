#!/usr/bin/env node
// 乱択の検査が数えた、断られた文と COMMIT の数を、誤りの種類ごとに足して表にする。変更の前と後を並べて比べるのに使う。
//
//   REFUSALS=/tmp/before.jsonl SEEDS=1..200 npx vitest run --project sim --maxWorkers=2 test/history.test.ts -t "generators 1 and 2"
//   (変更の後の木で、同じ命令を REFUSALS=/tmp/after.jsonl で流す)
//   node scripts/refusal-table.mjs /tmp/before.jsonl /tmp/after.jsonl
//
// 数えるのは test/setup.ts の REFUSALS の口である。試験ごとに、取引の文 (statement)、確定 (commit)、接続の文 (db statement と db COMMIT) の
// 結果を、誤りの種類 (ok、conflict、read too old、not owner、migrating、stale schema、group not arrived、reasks exhausted、busy (deadline)、
// other error) ごとに 1 行の JSON で書く。
// Worker の文の計画し直しと、読んだ範囲の分け直しの数 (src/client/db.ts の routingStats) も入る。
// ここでは、seed ごとの試験 (名前に「seed 数字」のある試験) だけを、名前から seed を除いた組ごとに足す。引数は、ファイルか、
// *.jsonl を置いたディレクトリで、いくつでも渡せる (左から順に並べる)。
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";

const inputs = process.argv.slice(2);
if (inputs.length === 0) {
  console.error("usage: node scripts/refusal-table.mjs <file.jsonl | dir> [<file.jsonl | dir> ...]");
  process.exit(2);
}

/** 組 (検査のファイル、基準経路の指定、seed を除いた試験の名前) -> 数え。 */
function load(input) {
  const files = statSync(input).isDirectory() ? readdirSync(input).filter((f) => f.endsWith(".jsonl")).sort().map((f) => join(input, f)) : [input];
  const groups = new Map();
  for (const file of files) {
    for (const line of readFileSync(file, "utf8").split("\n")) {
      if (!line.trim()) continue;
      let r;
      try {
        r = JSON.parse(line);
      } catch {
        continue; // 途中で止めた実行の、書きかけの行
      }
      if (!/seed \d+/.test(r.test)) continue;
      const name = `${r.file.replace(/\.test\.ts$/, "")}${r.reference ? ` [${r.reference}]` : ""} > ${r.test.replace(/\s*\(?seed \d+\)?/, "").slice(0, 110)}`;
      const g = groups.get(name) ?? { tests: 0, tally: {} };
      groups.set(name, g);
      g.tests++;
      for (const [k, n] of Object.entries(r.tally ?? {})) g.tally[k] = (g.tally[k] ?? 0) + n;
      for (const [k, n] of Object.entries(r.routing ?? {})) g.tally[`routing: ${k}`] = (g.tally[`routing: ${k}`] ?? 0) + n;
    }
  }
  return groups;
}

const data = inputs.map(load);
const names = [...new Set(data.flatMap((d) => [...d.keys()]))].sort();
const cell = (n) => String(n).padStart(8);
for (const name of names) {
  console.log(`\n${name}`);
  console.log(`  ${"seeded tests".padEnd(34)}${data.map((d) => cell(d.get(name)?.tests ?? 0)).join("")}`);
  const keys = [...new Set(data.flatMap((d) => Object.keys(d.get(name)?.tally ?? {})))].sort();
  for (const k of keys) console.log(`  ${k.padEnd(34)}${data.map((d) => cell(d.get(name)?.tally[k] ?? 0)).join("")}`);
}
