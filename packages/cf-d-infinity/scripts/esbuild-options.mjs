// Worker 向けに束ねるときの共通の設定。公開物 (scripts/build.mjs) と `npm run bundle` が同じものを使う。
// v2 の実行層は JS だけで書いてあり、SQLite の WASM も Node の組込みも使わない (DO の SQLite は ctx.storage.sql)。
/** @type {import("esbuild").BuildOptions} */
export const workerBundle = {
  bundle: true,
  format: "esm",
  platform: "browser",
  target: "es2023",
  external: ["cloudflare:workers"],
};
