import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { parse } from "jsonc-parser";
import { CLASSES, Conflict, DO_BINDINGS, R2_BINDING, apply, plan } from "../src/init.js";

const dir = (files = {}) => {
  const d = mkdtempSync(join(tmpdir(), "dinf-init-"));
  for (const [name, content] of Object.entries(files)) {
    mkdirSync(join(d, name, ".."), { recursive: true });
    writeFileSync(join(d, name), content);
  }
  return d;
};
const read = (d, f) => readFileSync(join(d, f), "utf8");
const run = (d, opts) => {
  const r = plan(d, opts);
  apply(r);
  return r;
};

const EXISTING = `{
  // my app
  "name": "my-app",
  "main": "src/index.ts", // entry
  "compatibility_date": "2026-07-01",
  "kv_namespaces": [{ "binding": "CACHE", "id": "abc" }],
  /* keep me */
  "vars": { "GREETING": "hi" },
}
`;
const APP = {
  "wrangler.jsonc": EXISTING,
  "package.json": `{\n  "name": "my-app",\n  "dependencies": {\n    "hono": "^4.0.0"\n  }\n}\n`,
  "src/index.ts": `export default { fetch: () => new Response("hi") };\n`,
};
const V2_BINDINGS = [
  { name: "DINF_REGION", class_name: "DinfRegion" },
  { name: "DINF_TX", class_name: "DinfTx" },
  { name: "DINF_META", class_name: "DinfMeta" },
  { name: "DINF_SESSION", class_name: "DinfSession" },
  { name: "DINF_QUERY", class_name: "DinfQuery" },
  { name: "DINF_MPP_EXECUTOR", class_name: "DinfMppExecutor" },
];
const V2_CLASSES = V2_BINDINGS.map((b) => b.class_name);
const EXPORT_LINE = `export { DinfDatabase, DinfMeta, DinfMppExecutor, DinfQuery, DinfRegion, DinfSession, DinfTx } from "./dinf";`;

test("the bindings and classes are those of the library's own wrangler.jsonc", () => {
  // ライブラリの wrangler.jsonc (src/cloudflare/worker-rpc.ts の DinfEnv と query-do.ts の DinfMppEnv が読む束縛) と食い違わない。
  const lib = parse(readFileSync(new URL("../../cf-d-infinity/wrangler.jsonc", import.meta.url), "utf8"));
  assert.deepEqual(DO_BINDINGS, lib.durable_objects.bindings);
  assert.deepEqual([...CLASSES].sort(), [...lib.migrations.flatMap((m) => m.new_sqlite_classes)].sort());
  assert.deepEqual(lib.r2_buckets.map((b) => b.binding), [R2_BINDING]);
  assert.equal(lib.triggers, undefined, "maintenance runs on Durable Object alarms, not on a Cron Trigger");
  assert.deepEqual(DO_BINDINGS, V2_BINDINGS);
});

test("adds everything to an existing Worker and keeps its comments and other settings", () => {
  const d = dir(APP);
  const r = run(d);
  const text = read(d, "wrangler.jsonc");
  for (const comment of ["// my app", "// entry", "/* keep me */"]) assert.ok(text.includes(comment), comment);
  const c = parse(text);
  assert.deepEqual(c.durable_objects.bindings, V2_BINDINGS);
  assert.deepEqual(c.migrations, [{ tag: "cf-d-infinity-v1", new_sqlite_classes: V2_CLASSES }]);
  assert.deepEqual(c.services, [{ binding: "DINF_DB", service: "my-app", entrypoint: "DinfDatabase" }]);
  assert.deepEqual(c.r2_buckets, [{ binding: "DINF_R2", bucket_name: "my-app-dinf" }]);
  assert.deepEqual(c.vars, { GREETING: "hi" }, "no vars are needed");
  assert.equal(c.triggers, undefined, "no Cron Trigger");
  assert.deepEqual(c.kv_namespaces, [{ binding: "CACHE", id: "abc" }]);

  const module = read(d, "src/dinf.ts");
  assert.match(module, /export \{ DinfDatabase, DinfMeta, DinfMppExecutor, DinfQuery, DinfRegion, DinfSession, DinfTx, connectLocal, connectMpp, handleDinfRequest \} from "cf-d-infinity\/cloudflare";/);
  assert.match(module, /export \{ connect \} from "cf-d-infinity\/client";/);
  assert.doesNotMatch(module, /DinfShard|DinfAutoscaler|autoscale/);
  const main = read(d, "src/index.ts");
  assert.ok(main.startsWith(APP["src/index.ts"]), "the user's code is untouched above the appended line");
  assert.ok(main.includes(EXPORT_LINE), main);
  assert.deepEqual(JSON.parse(read(d, "package.json")).dependencies, { hono: "^4.0.0", "cf-d-infinity": "^0.1.0-alpha.0" });
  assert.ok(r.next.some((n) => n.includes("npx wrangler r2 bucket create my-app-dinf")), "tells the user to create the bucket");
  assert.ok(r.next.some((n) => n.includes("connectLocal(env)")), "mentions the in-isolate entry point");
  assert.ok(!r.next.some((n) => /scheduled|autoscale/.test(n)));
});

test("a second run changes nothing", () => {
  const d = dir(APP);
  run(d);
  const before = Object.fromEntries(["wrangler.jsonc", "package.json", "src/index.ts", "src/dinf.ts"].map((f) => [f, read(d, f)]));
  const again = run(d);
  assert.equal(again.writes.length, 0);
  for (const [f, text] of Object.entries(before)) assert.equal(read(d, f), text, f);
});

test("appends to existing bindings, migrations, services and buckets instead of replacing them", () => {
  const d = dir({
    ...APP,
    "wrangler.jsonc": `{
  "name": "my-app",
  "main": "src/index.ts",
  "durable_objects": { "bindings": [{ "name": "ROOM", "class_name": "Room" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Room"] }],
  "services": [{ "binding": "AUTH", "service": "auth" }],
  "r2_buckets": [{ "binding": "ASSETS", "bucket_name": "assets" }],
  "triggers": { "crons": ["0 * * * *"] }
}
`,
  });
  run(d, { bucket: "my-db-data" });
  const c = parse(read(d, "wrangler.jsonc"));
  assert.deepEqual(c.durable_objects.bindings.map((b) => b.name), ["ROOM", ...V2_BINDINGS.map((b) => b.name)]);
  assert.deepEqual(c.migrations.map((m) => m.tag), ["v1", "cf-d-infinity-v1"]);
  assert.deepEqual(c.services.map((s) => s.binding), ["AUTH", "DINF_DB"]);
  assert.deepEqual(c.r2_buckets, [{ binding: "ASSETS", bucket_name: "assets" }, { binding: "DINF_R2", bucket_name: "my-db-data" }]);
  assert.deepEqual(c.triggers.crons, ["0 * * * *"], "the user's own Cron Triggers are kept and none is added");
});

test("keeps a DINF_R2 bucket binding that is already there, whatever its bucket", () => {
  const d = dir({ ...APP, "wrangler.jsonc": `{\n  "name": "my-app",\n  "main": "src/index.ts",\n  "r2_buckets": [{ "binding": "DINF_R2", "bucket_name": "mine" }]\n}\n` });
  const r = run(d);
  assert.deepEqual(parse(read(d, "wrangler.jsonc")).r2_buckets, [{ binding: "DINF_R2", bucket_name: "mine" }]);
  assert.ok(r.kept.some((k) => k.includes("DINF_R2")));
  assert.ok(r.next.some((n) => n.includes("npx wrangler r2 bucket create mine")));
});

// Durable Object のクラスの宣言には `migrations` と `exports` の 2 通りがある。`exports` の Durable Object の項目と
// `migrations` は、同じ Worker の設定に両方は書けない (Cloudflare が検証で拒む)。Workflow の項目は両立する。
// 出典 (2026-11-14 に確認): https://developers.cloudflare.com/durable-objects/reference/durable-objects-migrations/
const LIVE = { type: "durable-object", storage: "sqlite" };
const LIVE_ALL = Object.fromEntries(V2_CLASSES.map((c) => [c, LIVE]));
const USES_EXPORTS = `{
  // my app
  "name": "my-app",
  "main": "src/index.ts",
  "durable_objects": { "bindings": [{ "name": "ROOM", "class_name": "Room" }] },
  "exports": {
    // the chat room
    "Room": { "type": "durable-object", "storage": "sqlite" }, // live
    /* retired */
    "OldRoom": { "type": "durable-object", "state": "deleted" },
    "Mailer": { "type": "workflow", "name": "mailer" },
  },
}
`;

test("declares the classes in exports, and adds no migration, when the configuration declares Durable Object classes with exports", () => {
  const d = dir({ ...APP, "wrangler.jsonc": USES_EXPORTS });
  const r = run(d);
  const text = read(d, "wrangler.jsonc");
  for (const comment of ["// my app", "// the chat room", "// live", "/* retired */"]) assert.ok(text.includes(comment), comment);
  const c = parse(text);
  assert.equal(c.migrations, undefined, "a migration next to Durable Object exports is rejected by Cloudflare");
  assert.deepEqual(c.exports, {
    Room: LIVE,
    OldRoom: { type: "durable-object", state: "deleted" },
    Mailer: { type: "workflow", name: "mailer" },
    ...LIVE_ALL,
  });
  assert.deepEqual(c.durable_objects.bindings.map((b) => b.name), ["ROOM", ...V2_BINDINGS.map((b) => b.name)]);
  assert.deepEqual(c.services, [{ binding: "DINF_DB", service: "my-app", entrypoint: "DinfDatabase" }]);
  assert.ok(r.done.some((line) => line.includes("exports") && line.includes("DinfMppExecutor")), "reports the exports entries");
  assert.ok(!r.done.some((line) => line.includes("migration cf-d-infinity-v1")), "reports no migration");

  // 2 回目は何も変えない。
  const again = run(d);
  assert.equal(again.writes.length, 0);
  assert.equal(read(d, "wrangler.jsonc"), text);
  assert.ok(again.kept.some((line) => line.includes("exports")));
});

test("adds only the classes that exports does not declare yet", () => {
  const d = dir({ ...APP, "wrangler.jsonc": `{\n  "name": "my-app",\n  "main": "src/index.ts",\n  "exports": {\n    "DinfRegion": { "type": "durable-object", "state": "created", "storage": "sqlite" }\n  }\n}\n` });
  run(d);
  const c = parse(read(d, "wrangler.jsonc"));
  assert.equal(c.migrations, undefined);
  assert.deepEqual(c.exports, { ...LIVE_ALL, DinfRegion: { type: "durable-object", state: "created", storage: "sqlite" } });
});

test("still adds the migration when exports holds only Workflow entries", () => {
  // Workflow の項目は `migrations` と一緒に書ける。旧来の書き方のままにする。
  const d = dir({ ...APP, "wrangler.jsonc": `{\n  "name": "my-app",\n  "main": "src/index.ts",\n  "exports": { "Mailer": { "type": "workflow", "name": "mailer" } }\n}\n` });
  run(d);
  const c = parse(read(d, "wrangler.jsonc"));
  assert.deepEqual(c.migrations, [{ tag: "cf-d-infinity-v1", new_sqlite_classes: V2_CLASSES }]);
  assert.deepEqual(c.exports, { Mailer: { type: "workflow", name: "mailer" } });
});

test("follows exports when only an environment declares Durable Object classes with it", () => {
  // `migrations` は環境に継承されるので、最上位に足すと、`exports` を使う環境の設定が両方を持つことになる。
  const d = dir({ ...APP, "wrangler.jsonc": `{\n  "name": "my-app",\n  "main": "src/index.ts",\n  "env": {\n    "staging": { "exports": { "Room": { "type": "durable-object", "storage": "sqlite" } } }\n  }\n}\n` });
  run(d);
  const c = parse(read(d, "wrangler.jsonc"));
  assert.equal(c.migrations, undefined);
  assert.deepEqual(c.exports, LIVE_ALL);
  assert.deepEqual(c.env, { staging: { exports: { Room: LIVE } } });
});

test("refuses on a conflict and writes nothing at all", () => {
  const cases = {
    "a Durable Object binding with our name and another class": `"durable_objects": { "bindings": [{ "name": "DINF_META", "class_name": "Other" }] }`,
    "one of our classes bound under another name": `"durable_objects": { "bindings": [{ "name": "REGIONS", "class_name": "DinfRegion" }] }`,
    "the binding name taken by D1": `"d1_databases": [{ "binding": "DINF_DB", "database_id": "x" }]`,
    "the R2 binding name taken by KV": `"kv_namespaces": [{ "binding": "DINF_R2", "id": "x" }]`,
    "a Service Binding with our name pointing elsewhere": `"services": [{ "binding": "DINF_DB", "service": "other" }]`,
    "a migration that declares only some of the classes": `"migrations": [{ "tag": "v1", "new_sqlite_classes": ["DinfRegion"] }]`,
    "Durable Object exports and migrations together": `"exports": { "Room": { "type": "durable-object", "storage": "sqlite" } },\n  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Room"] }]`,
    "Durable Object exports in an environment and migrations at the top level": `"migrations": [{ "tag": "v1", "new_sqlite_classes": ["Room"] }],\n  "env": { "staging": { "exports": { "Room": { "type": "durable-object", "storage": "sqlite" } } } }`,
    "a tombstone for one of our classes in exports": `"exports": { "Room": { "type": "durable-object", "storage": "sqlite" }, "DinfMeta": { "type": "durable-object", "state": "deleted" } }`,
    "one of our classes on the key-value backend in exports": `"exports": { "DinfTx": { "type": "durable-object", "storage": "legacy-kv" } }`,
    "one of our class names used by a Workflow in exports": `"exports": { "DinfQuery": { "type": "workflow", "name": "q" } }`,
    "exports that is not an object": `"exports": ["Room"]`,
    "r2_buckets that is not an array": `"r2_buckets": { "binding": "DINF_R2" }`,
  };
  for (const [name, fragment] of Object.entries(cases)) {
    const files = { ...APP, "wrangler.jsonc": `{\n  "name": "my-app",\n  "main": "src/index.ts",\n  ${fragment}\n}\n` };
    const d = dir(files);
    assert.throws(() => run(d), Conflict, name);
    for (const [f, text] of Object.entries(files)) assert.equal(read(d, f), text, `${name}: ${f}`);
    assert.deepEqual(readdirSync(join(d, "src")), ["index.ts"], name);
  }
});

test("takes another binding name with --binding and another bucket with --bucket, and checks both", () => {
  const d = dir({ ...APP, "wrangler.jsonc": `{\n  "name": "my-app",\n  "main": "src/index.ts",\n  "d1_databases": [{ "binding": "DINF_DB", "database_id": "x" }]\n}\n` });
  const r = run(d, { binding: "BIG_DB", bucket: "big-db" });
  const c = parse(read(d, "wrangler.jsonc"));
  assert.deepEqual(c.services, [{ binding: "BIG_DB", service: "my-app", entrypoint: "DinfDatabase" }]);
  assert.deepEqual(c.r2_buckets, [{ binding: "DINF_R2", bucket_name: "big-db" }]);
  assert.ok(r.next.some((n) => n.includes("env.BIG_DB")));
  assert.throws(() => plan(dir(APP), { binding: "1x" }), /not a valid binding name/);
  assert.throws(() => plan(dir(APP), { bucket: "Bad_Bucket" }), /not a valid R2 bucket name/);
});

test("refuses wrangler.toml, broken JSON and a configuration without a name", () => {
  assert.throws(() => plan(dir({ "wrangler.toml": `name = "x"\n` })), /wrangler\.toml/);
  assert.throws(() => plan(dir({ "wrangler.jsonc": `{ "name": ` })), /not valid JSON/);
  assert.throws(() => plan(dir({ "wrangler.jsonc": `{ "main": "src/index.ts" }` })), /no "name"/);
});

test("creates a database Worker in an empty directory, and refuses to overwrite files there", () => {
  const d = dir();
  const r = run(d, { name: "My DB!" });
  const c = parse(read(d, "wrangler.jsonc"));
  assert.equal(c.name, "my-db");
  assert.equal(c.main, "src/index.ts");
  assert.equal(c.workers_dev, false);
  assert.equal(c.triggers, undefined);
  assert.equal(c.vars, undefined);
  assert.deepEqual(c.durable_objects.bindings, V2_BINDINGS);
  assert.deepEqual(c.migrations, [{ tag: "cf-d-infinity-v1", new_sqlite_classes: V2_CLASSES }]);
  assert.deepEqual(c.r2_buckets, [{ binding: "DINF_R2", bucket_name: "my-db-dinf" }]);
  const index = read(d, "src/index.ts");
  assert.match(index, /export \{ DinfDatabase, DinfMeta, DinfMppExecutor, DinfQuery, DinfRegion, DinfSession, DinfTx \} from "cf-d-infinity\/cloudflare";/);
  assert.match(index, /fetch: \(request: Request, env: DinfMppEnv\) => handleDinfRequest\(request, env\)/);
  assert.doesNotMatch(index, /export \{ default \}/, "cf-d-infinity/cloudflare has no default export");
  assert.match(read(d, ".dev.vars"), /^DINF_AUTH_TOKEN=dev-only-token$/m);
  assert.doesNotMatch(read(d, ".dev.vars"), /DINF_API_TOKEN|DINF_ADMIN_TOKEN/);
  assert.equal(JSON.parse(read(d, "package.json")).dependencies["cf-d-infinity"], "^0.1.0-alpha.0");
  assert.ok(r.next.some((n) => n.includes("npx wrangler r2 bucket create my-db-dinf")));
  assert.deepEqual(c.services, [{ binding: "DINF_DB", service: "my-db", entrypoint: "DinfDatabase" }]);
  // 2 回目は wrangler.jsonc があるので、既存のプロジェクトとして扱う。作った Worker は全部を持っているので、何も変えない。
  const before = Object.fromEntries(["wrangler.jsonc", "src/index.ts", "package.json"].map((f) => [f, read(d, f)]));
  const again = run(d);
  assert.equal(again.writes.length, 0, JSON.stringify(again.writes.map((w) => w.path)));
  for (const [f, text] of Object.entries(before)) assert.equal(read(d, f), text, f);
  assert.ok(!existsSync(join(d, "src/dinf.ts")), "the new Worker already exports the classes");

  const taken = dir({ "package.json": "{}" });
  assert.throws(() => plan(taken), /already exist: package\.json/);
});

test("in a cf project it leaves cloudflare.config.ts alone, prepares the code, and prints the configuration to add", () => {
  const CONFIG = `import { bindings, defineConfig } from "cf/config";
import * as entrypoint from "./src/worker.ts" with { type: "cf-worker" };

export default defineConfig({
\tworker: { name: "shop", compatibilityDate: "2026-11-04", entrypoint, env: { WORLD: bindings.text("World") } },
});
`;
  const files = { ...APP, "cloudflare.config.ts": CONFIG, "src/worker.ts": APP["src/index.ts"] };
  delete files["wrangler.jsonc"];
  delete files["src/index.ts"];
  const d = dir(files);
  const r = run(d);
  assert.equal(r.mode, "cf");
  assert.equal(read(d, "cloudflare.config.ts"), CONFIG);
  assert.match(read(d, "src/dinf.ts"), /from "cf-d-infinity\/cloudflare"/);
  assert.ok(read(d, "src/worker.ts").includes(EXPORT_LINE));
  assert.equal(JSON.parse(read(d, "package.json")).dependencies["cf-d-infinity"], "^0.1.0-alpha.0");
  const snippet = r.next.find((n) => n.includes("exports.durableObject"));
  assert.match(snippet, /DINF_DB: bindings\.worker\(\{ worker: "shop", exportName: "DinfDatabase" \}\)/);
  for (const b of V2_BINDINGS) {
    assert.match(snippet, new RegExp(`${b.class_name}: exports\\.durableObject\\(\\{ storage: "sqlite" \\}\\)`));
    assert.match(snippet, new RegExp(`${b.name}: bindings\\.durableObject\\(\\{ worker: "shop", exportName: "${b.class_name}" \\}\\)`));
  }
  assert.match(snippet, /DINF_R2/);
  assert.doesNotMatch(snippet, /triggers|DINF_SHARD_COUNT/);
  assert.ok(r.next.some((n) => n.includes("npx cf dev")));

  // 設定に足し終えた後の 2 回目は、何も書かず、足す内容も出さない。
  writeFileSync(join(d, "cloudflare.config.ts"), CONFIG.replace("env: {", "exports: { DinfRegion: 1 }, env: {"));
  const again = run(d);
  assert.equal(again.writes.length, 0);
  assert.ok(!again.next.some((n) => n.includes("exports.durableObject")));
});

test("the command line prints the plan, exits non-zero on a conflict, and supports --dry-run", () => {
  const bin = new URL("../bin.js", import.meta.url).pathname;
  const d = dir(APP);
  const dry = execFileSync("node", [bin, "init", "--dry-run"], { cwd: d, encoding: "utf8" });
  assert.match(dry, /dry run: nothing was written/);
  assert.equal(read(d, "wrangler.jsonc"), EXISTING);
  const out = execFileSync("node", [bin], { cwd: d, encoding: "utf8" });
  assert.match(out, /Added cf-d-infinity to this Worker/);
  assert.match(execFileSync("node", [bin], { cwd: d, encoding: "utf8" }), /Nothing to change/);
  const help = execFileSync("node", [bin, "--help"], { cwd: d, encoding: "utf8" });
  assert.match(help, /--bucket/);
  assert.doesNotMatch(help, /--shards|--no-autoscale|autoscal/);
  const bad = spawnSync("node", [bin, "--bucket", "NO"], { cwd: d, encoding: "utf8" });
  assert.equal(bad.status, 1);
  assert.match(bad.stderr, /Nothing was written/);
  const gone = spawnSync("node", [bin, "--shards", "4"], { cwd: d, encoding: "utf8" });
  assert.equal(gone.status, 1);
  assert.match(gone.stderr, /unknown argument --shards/);
});
