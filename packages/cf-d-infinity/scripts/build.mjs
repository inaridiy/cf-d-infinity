// 公開する lib/ を作る。
//   lib/cloudflare.js  Worker に組み込む側 (DO のクラス、DinfDatabase、Hrana の HTTP の入口)
//   lib/client.js      アプリ側の薄いクライアント (connect。Service Binding の向こうの DinfDatabase を呼ぶ)
//   lib/dump.js        コマンド (bin/cli.js) の dump と load が Node で読む変換の部品。Worker には入らない
//   lib/types/         型定義
// 実行時の依存はない。lib/cloudflare.js が外から読むのは cloudflare:workers だけで、WASM も node_modules も束ねない。
// lib/client.js は SQL の字句解析・実行層・DO の部品を含まない。どれも esbuild の metafile の入力から確かめる。
import { execFileSync } from "node:child_process";
import { readdirSync, readFileSync, rmSync, statSync } from "node:fs";
import { gzipSync } from "node:zlib";
import { build } from "esbuild";
import { workerBundle } from "./esbuild-options.mjs";

rmSync("lib", { recursive: true, force: true });

const { metafile } = await build({
  entryPoints: { cloudflare: "src/cloudflare.ts", client: "src/binding.ts" },
  ...workerBundle,
  outdir: "lib",
  logLevel: "warning",
  metafile: true,
});
// コマンドの部品は Node で動く。バックアップの復号は src/ のものをそのまま束ねる (復号を 2 つ持たない)。
const tool = await build({
  entryPoints: { dump: "src/dump/index.ts" },
  bundle: true,
  format: "esm",
  platform: "node",
  target: "node20",
  outdir: "lib",
  logLevel: "warning",
  metafile: true,
});
execFileSync("npx", ["tsc", "-p", "tsconfig.build.json"], { stdio: "inherit" });

const fail = (msg) => {
  throw new Error(`build check failed: ${msg}`);
};
const inputsOf = (out) => Object.keys(metafile.outputs[out]?.inputs ?? fail(`${out} was not written`));

// 1. node_modules を束ねない (実行時の依存はない。ライセンスの混入も防ぐ)。
for (const out of ["lib/cloudflare.js", "lib/client.js"]) {
  const bundled = inputsOf(out).filter((p) => p.includes("node_modules/"));
  if (bundled.length) fail(`${out} bundles ${bundled.join(", ")}; the package has no runtime dependencies`);
}
// 2. WASM がない (入力にも出力にも、外部の import にも)。
const wasm = [...Object.keys(metafile.inputs), ...Object.keys(metafile.outputs)].filter((p) => p.endsWith(".wasm"));
if (wasm.length) fail(`WASM in the build: ${wasm.join(", ")}`);
if (readdirSync("lib", { recursive: true }).some((f) => String(f).endsWith(".wasm"))) fail("lib/ contains a .wasm file");
// 3. 外から読むのは cloudflare:workers だけ。lib/client.js はそれも読まない。
for (const [out, allowed] of [["lib/cloudflare.js", ["cloudflare:workers"]], ["lib/client.js", []]]) {
  const foreign = metafile.outputs[out].imports.filter((i) => i.external && !allowed.includes(i.path));
  if (foreign.length) fail(`${out} imports ${foreign.map((i) => i.path).join(", ")}`);
}
// 4. lib/client.js は実行層を含まない (Service Binding の向こうで実行する)。
const serverDirs = /^src\/(exec|sql|region|txn|meta|storage|r2|split|cloudflare|codec|mpp)\//;
const leaked = inputsOf("lib/client.js").filter((p) => serverDirs.test(p) || /^src\/api\/(executor|hrana|params)\.ts$/.test(p));
if (leaked.length) fail(`lib/client.js pulls in server code: ${leaked.join(", ")}`);
// 4b. lib/dump.js は、外から何も読まず、node_modules も Worker の配線 (src/cloudflare/) も束ねない。逆に、Worker の束は
//     変換の本体 (src/dump/dump.ts・load.ts) を含まない: Worker に足すのは、バックアップを読む口と採番を進める口だけである。
const toolOut = tool.metafile.outputs["lib/dump.js"] ?? fail("lib/dump.js was not written");
const toolInputs = Object.keys(toolOut.inputs);
if (toolOut.imports.some((i) => i.external)) fail(`lib/dump.js imports ${toolOut.imports.filter((i) => i.external).map((i) => i.path).join(", ")}`);
const strayTool = toolInputs.filter((p) => p.includes("node_modules/") || p.startsWith("src/cloudflare/"));
if (strayTool.length) fail(`lib/dump.js bundles ${strayTool.join(", ")}`);
const heavy = inputsOf("lib/cloudflare.js").filter((p) => /^src\/dump\/(dump|load|statements|sql-text|index)\.ts$/.test(p));
if (heavy.length) fail(`lib/cloudflare.js bundles the dump conversion: ${heavy.join(", ")}`);
// 5. SQLite を JS の外から持ち込まない (DO の SQLite だけを使う)。
const server = readFileSync("lib/cloudflare.js", "utf8");
if (/sql\.js|sql-wasm|node:sqlite|better-sqlite3/.test(server)) fail("lib/cloudflare.js refers to a bundled SQLite");

const size = (f) => {
  const bytes = statSync(f).size;
  return `${f} ${bytes} bytes (${gzipSync(readFileSync(f)).length} gzip)`;
};
console.log(`${size("lib/cloudflare.js")}, ${size("lib/client.js")}, ${size("lib/dump.js")}`);
