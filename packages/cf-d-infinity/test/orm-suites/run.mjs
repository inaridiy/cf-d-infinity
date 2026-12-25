// 取ってきた Drizzle のテストを、接続だけを差し替えて流し、結果を集計する。
//
//   ORM_SUITES_DIR=… node test/orm-suites/run.mjs [suite…]        suite = drizzle-orm | drizzle-kit
//
// 相手ごとに 1 回ずつ流す: upstream (上流の接続のまま)、sqlite (本物の SQLite を D∞ の入口の層の後ろに置く)、
// sqlite-reversed (同じ SQLite で、ORDER BY のない読み取りの順だけを逆にする)、dinf、
// dinf-nofk (表の定義から外部キーの句だけを外して D∞ へ渡す)、dinf-forecast (CHECK の句も外し、sqlite_master を読む文には
// 定義だけを写した SQLite が答える。作っている途中の機能が入った後に何が残るかの見込み)。
// 失敗の持ち主は upstream → sqlite → dinf の順に、どこで初めて落ちたかで決まる。外部キーは作成時に断ると決まっている
// ので、dinf ではその 1 つの拒否がほかの原因を全て隠す。原因の順位は dinf-nofk で付ける。
// sqlite-reversed でも落ちるテストと、GROUP BY などの結果の順だけが違うテストは、約束のない行の順に頼っている。D∞ はその順を
// SQLite に合わせないと決めているので、D∞ だけが誤りを返した文がなければ、直す対象ではなく、文書に書いた違い (rowOrder) として
// 分ける。
// 結果は $ORM_SUITES_DIR/out/<suite>.<相手>.json、流れた文は同じ場所の .corpus.jsonl に残る。
import { spawnSync } from "node:child_process";
import { copyFileSync, existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { causesOf, groupingOrderTests, readCorpus } from "./causes.mjs";
import { buildShim } from "./build-shim.mjs";
import { suitesDir } from "./paths.mjs";

const RELAX = { "dinf-nofk": "fk", "dinf-forecast": "fk,check,catalog" };
export const BACKENDS = ["upstream", "sqlite", "sqlite-reversed", "dinf", ...Object.keys(RELAX)];
export const SUITES = ["drizzle-orm", "drizzle-kit"];
const ROOTS = { "drizzle-orm": "src/drizzle/integration-tests", "drizzle-kit": "src/drizzle/drizzle-kit" };
export const fetched = () => existsSync(join(suitesDir, "src/drizzle")) && existsSync(join(suitesDir, "node_modules/vitest"));

/** 1 つの組を 1 つの相手で流し、テストの名前 → { status, message } を返す。 */
export function runSuite(suite, backend) {
  const out = join(suitesDir, "out");
  mkdirSync(out, { recursive: true });
  rmSync(join(suitesDir, "tmp"), { recursive: true, force: true });
  mkdirSync(join(suitesDir, "tmp"), { recursive: true });
  // 前処理は、取ってきた側の vitest を読む場所に置く。
  copyFileSync(join(import.meta.dirname, "vitest-setup.mjs"), join(suitesDir, "vitest-setup.mjs"));
  const base = join(out, `${suite}.${backend}`);
  rmSync(`${base}.corpus.jsonl`, { force: true });
  const r = spawnSync(
    process.execPath,
    [
      join(suitesDir, "node_modules/vitest/vitest.mjs"),
      "run",
      "--config",
      join(import.meta.dirname, "vitest.config.mjs"),
      "--reporter=json",
      `--outputFile=${base}.json`,
    ],
    {
      // 上流のテストは移行のファイルを、自分の package からの相対の道で読む。
      cwd: join(suitesDir, ROOTS[suite]),
      encoding: "utf8",
      maxBuffer: 1 << 28,
      env: {
        ...process.env,
        ORM_SUITES_DIR: suitesDir,
        ORM_SUITES_SUITE: suite,
        ORM_SUITES_LIBRARY: suite,
        ORM_SUITES_BACKEND: backend.startsWith("dinf") ? "dinf" : backend,
        ORM_SUITES_RELAX: RELAX[backend] ?? "",
        ORM_SUITES_SHIM: join(suitesDir, "shim"),
        ORM_SUITES_CORPUS: `${base}.corpus.jsonl`,
      },
    },
  );
  if (!existsSync(`${base}.json`)) throw new Error(`vitest wrote no report:\n${r.stdout}\n${r.stderr}`);
  const report = JSON.parse(readFileSync(`${base}.json`, "utf8"));
  const tests = new Map();
  for (const f of report.testResults) {
    const file = f.name.split("/tests/").pop();
    if (f.assertionResults.length === 0) tests.set(`${file} > (file)`, { status: "failed", message: f.message });
    for (const t of f.assertionResults)
      tests.set([file, ...t.ancestorTitles, t.title].join(" > "), { status: t.status, message: t.failureMessages?.[0] ?? null });
  }
  return tests;
}

const inOut = (name) => join(suitesDir, "out", name);

/** 全ての相手の結果を比べ、D∞ の 2 回それぞれの、通った数と失敗の原因を返す。 */
export async function runAll(suite) {
  await buildShim();
  const results = Object.fromEntries(BACKENDS.map((b) => [b, runSuite(suite, b)]));
  return summarize(suite, results);
}

export function summarize(suite, results) {
  const passed = (b, name) => results[b].get(name)?.status === "passed";
  const names = [...results.upstream.keys()];
  const applicable = names.filter((n) => passed("upstream", n));
  const corpus = (b) => readCorpus(inOut(`${suite}.${b}.corpus.jsonl`));
  const sqlite = corpus("sqlite");
  const runs = {};
  for (const b of BACKENDS.filter((x) => x.startsWith("dinf"))) {
    const failures = applicable
      .filter((n) => !passed(b, n))
      .map((n) => ({
        test: n,
        layer: passed("sqlite", n) ? "engine" : "api-or-shim",
        message: String((results[b].get(n) ?? {}).message ?? "no result").split("\n")[0].slice(0, 300),
      }));
    const causes = causesOf(failures, corpus(b), sqlite);
    const refused = new Set(causes.filter((c) => c.error).flatMap((c) => c.tests));
    const grouping = groupingOrderTests(corpus(b), sqlite);
    const needsOrder = (n) => !passed("sqlite-reversed", n) || grouping.has(n);
    const rowOrder = failures.map((f) => f.test).filter((n) => needsOrder(n) && !refused.has(n));
    runs[b] = { passed: applicable.length - failures.length, rowOrder, failures, causes };
  }
  const summary = {
    suite,
    total: names.length,
    applicable: applicable.length,
    notApplicable: names.filter((n) => !passed("upstream", n)).map((n) => ({ test: n, status: results.upstream.get(n).status })),
    runs,
  };
  writeFileSync(inOut(`${suite}.summary.json`), JSON.stringify(summary, null, 2));
  return summary;
}

export function print(r) {
  console.log(`${r.suite}: ${r.total} tests, ${r.applicable} applicable (the others are skipped or fail upstream)`);
  for (const [name, run] of Object.entries(r.runs))
    console.log(`  ${name}: ${run.passed}/${r.applicable} pass, ${run.rowOrder.length} need an unspecified row order`);
  for (const name of ["dinf-nofk", "dinf-forecast"]) printCauses(name, r.runs[name].causes);
}

function printCauses(name, causes) {
  console.log(`  -- ${name}`);
  for (const c of causes) {
    console.log(`  ${String(c.tests.length).padStart(4)} tests, ${String(c.statements).padStart(4)} statements  ${c.cause}`);
    console.log(`       e.g. ${c.tests[0]}`);
    if (!c.example) continue;
    console.log(`       ${c.example.sql.replace(/\s+/g, " ").trim().slice(0, 240)}`);
    if (c.example.dinf) console.log(`       sqlite ${c.example.sqlite.slice(0, 160)}\n       dinf   ${c.example.dinf.slice(0, 160)}`);
  }
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) {
  if (!fetched()) {
    console.error(`nothing fetched in ${suitesDir}; run fetch.mjs first`);
    process.exit(2);
  }
  const suites = process.argv.slice(2);
  for (const suite of suites.length > 0 ? suites : SUITES) print(await runAll(suite));
}
