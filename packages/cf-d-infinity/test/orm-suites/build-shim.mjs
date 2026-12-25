// 差し替え (shim/) を、上流のテストがそのまま読める 1 ファイルずつに束ねる。
import { mkdirSync } from "node:fs";
import { join } from "node:path";
import { build } from "esbuild";
import { suitesDir } from "./paths.mjs";

export async function buildShim() {
  const src = join(import.meta.dirname, "shim");
  const out = join(suitesDir, "shim");
  mkdirSync(out, { recursive: true });
  const common = { bundle: true, platform: "node", target: "node22", logLevel: "warning", outdir: out, sourcemap: "inline" };
  const entry = (names) => names.map((n) => join(src, `${n}.ts`));
  const names = ["libsql", "d1", "better-sqlite3", "host"];
  await build({
    ...common,
    entryPoints: entry([...names, "host-worker"]),
    format: "esm",
    outExtension: { ".js": ".mjs" },
    banner: { js: `import { createRequire as __cr } from "node:module"; const require = __cr(import.meta.url);` },
  });
  await build({ ...common, entryPoints: entry(names), format: "cjs", outExtension: { ".js": ".cjs" } });
  // better-sqlite3 は module.exports がクラスそのものである。
  await build({
    ...common,
    entryPoints: entry(["better-sqlite3"]),
    format: "cjs",
    outExtension: { ".js": ".cjs" },
    footer: { js: "module.exports = Object.assign(module.exports.Database, module.exports);" },
  });
  return out;
}
