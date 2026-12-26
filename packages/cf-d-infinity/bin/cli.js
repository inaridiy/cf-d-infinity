#!/usr/bin/env node
// cf-d-infinity のコマンド。手元で動いている dev サーバ (wrangler dev でも cf dev でも) の D∞ を、Service Binding 越しに呼ぶ。
//   sql      文を実行して結果を表か JSON で出す (DinfDatabase.execute)
//   tables   表の名前を出す (DinfDatabase.tables)
//   schema   表ごとの列と索引を出す (PRAGMA table_info・index_list・index_info を DinfDatabase.execute で読む)
//   backup・backups・delete-backup・restore   バックアップを取る・並べる・消す・戻す (DinfDatabase の同じ名前の RPC)
//   dump     バックアップを、sqlite3 がそのまま実行できる SQL の文面にする (DinfDatabase.readBackup で目録と部品を読み、
//            ここで変換する。変換の中身は lib/dump.js = src/dump/)
//   load     SQL のファイルを、束に分けて流す (DinfDatabase.batch・execute・raiseRowid)
// 使い捨ての Worker を miniflare で立て、DinfDatabase への Service Binding を dev registry 経由で張る (--remote では、
// Wrangler の remote binding で配備済みの Worker へ張る)。HTTP の入口もトークンも使わない。binding を張れることが権限である。
import { spawn } from "node:child_process";
import { closeSync, createReadStream, createWriteStream, existsSync, fstatSync, mkdtempSync, openSync, readdirSync, readFileSync, readSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { createServer } from "node:net";
import { homedir, tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { pathToFileURL } from "node:url";

const HELP = `cf-d-infinity <command> [options]

Commands:
  sql [SQL]       run SQL and print the result. The SQL comes from the argument, --file, or standard input.
                  Several statements separated by ";" run in order on one connection (BEGIN ... COMMIT may span
                  them); the result of the last one is printed. A transaction left open is rolled back and exits with 1.
  tables          list the tables
  schema [TABLE]  print the columns and indexes of one table, or of every table
  backup [ID]     take a backup of the whole database at one point in time into R2. Without ID a name is made
                  from the time. Running it again with the same ID returns the finished backup, or starts over
  backups         list the backups. "incomplete" ones have no manifest: still running, or stopped half way
  delete-backup ID
                  delete a backup. Its ID cannot be used again
  restore ID      load a backup into this database, which must never have been used (deploy the Worker with a
                  new DINF_DO_NAME_PREFIX). Until it finishes, the database answers DINF_RESTORING. If it
                  stops half way, run it again with the same ID
  dump [ID]       write a backup as SQL text that sqlite3 runs as it is: tables, rows, then indexes and triggers.
                  Without ID a new backup is taken first, and its ID is printed. Reads the backup, not the live
                  database. The text goes to --output, or to standard output
  load [FILE]     run a SQL file (a dump, or the output of \`sqlite3 .dump\`) against this database, which must
                  be empty. Rows go in batches, each one transaction; BEGIN and COMMIT in the file are skipped.
                  It stops at the first statement that fails and names it; what ran before stays. Without
                  FILE the text is read from standard input

Options:
  --local         target the dev server running on this machine (the default)
  --remote        target the deployed Worker. Needs Wrangler in the project and \`wrangler login\`
  --worker <NAME> the Worker that exports DinfDatabase (default: "name" in ./wrangler.jsonc or ./cloudflare.config.ts)
  --file <PATH>   sql: read the statements from a file
  --param <V>     sql: a bound parameter for "?" placeholders; repeat for more. Digits are an INTEGER (exact to
                  64 bits), digits with a decimal point a REAL, null is NULL, anything else is TEXT
  --regions <N>   restore: the number of Regions to restore into (default: from the size of the backup)
  --output <PATH> dump: write the SQL text to this file. It appears under its name only when it is complete
  --exact-reals   dump: write every REAL that is not a whole number as an exact expression. Without it, numbers
                  from 1e-60 to 1e60 are written as decimals, which SQLite 3.51 reads back exactly; older
                  builds may read a few of them one unit in the last place off
  --force         load: load into a database that already has tables
  --json          print JSON instead of a table
  -h, --help      show this help
  -v, --version   show the version

Without --remote, start the project with \`wrangler dev\` or \`cf dev\` first. The command starts a throwaway
local Worker with a Service Binding to DinfDatabase, calls it, and exits. With --remote the binding is a remote
binding to the deployed Worker, so the SQL runs against production data. Nothing is deployed, and no HTTP
endpoint or token is involved either way.
`;

class Fail extends Error {}

function parseArgs(argv) {
  const out = { positional: [], params: [], json: false };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    const value = () => {
      if (i + 1 >= argv.length) throw new Fail(`${a} needs a value`);
      return argv[++i];
    };
    if (a === "--worker") out.worker = value();
    else if (a === "--file") out.file = value();
    else if (a === "--param") out.params.push(typed(value()));
    else if (a === "--regions") out.regions = Number(value());
    else if (a === "--output") out.output = value();
    else if (a === "--exact-reals") out.exactReals = true;
    else if (a === "--force") out.force = true;
    else if (a === "--json") out.json = true;
    else if (a === "--local") out.local = true;
    else if (a === "--remote") out.remote = true;
    else if (a === "-h" || a === "--help") out.help = true;
    else if (a === "-v" || a === "--version") out.version = true;
    else if (a.startsWith("--")) throw new Fail(`unknown option ${a}; see --help`);
    else if (out.command === undefined) out.command = a;
    else out.positional.push(a);
  }
  if (out.local && out.remote) throw new Fail("--local and --remote exclude each other");
  return out;
}

// ---- 値の受け渡し ----
//
// 使い捨ての Worker とコマンドのあいだは JSON なので、値は要素 (1 文字の型と文面) で運ぶ。JSON は bigint を書けず、
// 2^53 を超える整数を丸めるからである。INTEGER は "i" と 10 進の数字、REAL は "r" と 10 進の小数か指数の表記、TEXT は
// "t" と文字列、BLOB は "b" と 16 進、NULL は null。使い捨ての Worker は要素と SqlValue (src/value.ts) を相互に変える。

const INT64_MIN = -(2n ** 63n);
const INT64_MAX = 2n ** 63n - 1n;
/** REAL を要素の文字列にする。小数点も指数もなければ `.0` を足す。無限大は `9.0e+999`。 */
const realText = (x) => (x === Infinity ? "9.0e+999" : x === -Infinity ? "-9.0e+999" : ((s) => (/[.e]/.test(s) ? s : `${s}.0`))(String(x === 0 ? 0 : x)));

/**
 * --param の値を要素にする。数字だけなら INTEGER (64 ビットに収まらなければ、SQLite の literal と同じく REAL)、
 * 小数点のある数字は REAL、null は NULL、ほかは TEXT である。
 */
function typed(v) {
  if (v === "null") return null;
  if (/^-?\d+$/.test(v)) return BigInt(v) >= INT64_MIN && BigInt(v) <= INT64_MAX ? `i${BigInt(v)}` : `r${realText(Number(v))}`;
  if (/^-?\d+\.\d+$/.test(v)) return `r${realText(Number(v))}`;
  return `t${v}`;
}

// 使い捨ての Worker。要求 1 つで命令の列を順に実行し、最初の誤りで止める。
const CONSOLE_WORKER = `
const hex = (b) => Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("").toUpperCase();
const real = (x) => x === Infinity ? "9.0e+999" : x === -Infinity ? "-9.0e+999" : ((s) => /[.e]/.test(s) ? s : s + ".0")(String(x === 0 ? 0 : x));
const enc = (v) => v === null || v === undefined ? null
  : v.tag === "int" ? "i" + v.value
  : v.tag === "real" ? "r" + real(v.value)
  : v.tag === "text" ? "t" + v.value
  : "b" + hex(v.value);
const dec = (e) => e === null ? null
  : e[0] === "i" ? { tag: "int", value: BigInt(e.slice(1)) }
  : e[0] === "r" ? { tag: "real", value: Number(e.slice(1)) }
  : e[0] === "t" ? { tag: "text", value: e.slice(1) }
  : { tag: "blob", value: Uint8Array.from(e.slice(1).match(/../g) ?? [], (h) => parseInt(h, 16)) };
async function one(env, req) {
  if (req.op === "execute") {
    const session = await env.DINF_DB.openSession();
    try {
      const out = await session.execute({ sql: req.sql, args: req.args.map(dec) });
      if (!out.ok) return out;
      const r = out.value;
      return { ok: true, value: { columns: r.columns, rows: r.rows.map((row) => row.map(enc)), changes: r.changes, lastInsertRowid: r.lastInsertRowid === null ? null : "i" + r.lastInsertRowid, inTransaction: Boolean(r.inTransaction) } };
    } finally {
      try {
        await session.close();
      } finally {
        if (typeof session[Symbol.dispose] === "function") session[Symbol.dispose]();
      }
    }
  }
  if (req.op === "tables") return env.DINF_DB.tables();
  if (req.op === "backup") return env.DINF_DB.backup(req.id);
  if (req.op === "backups") return env.DINF_DB.backups();
  if (req.op === "deleteBackup") return env.DINF_DB.deleteBackup(req.id);
  if (req.op === "restore") return env.DINF_DB.restore(req.id, req.regions === undefined ? {} : { regions: req.regions });
  // load: 結果の行は返さない。
  if (req.op === "run") {
    const out = await env.DINF_DB.execute({ sql: req.sql, args: (req.args ?? []).map(dec) });
    return out.ok ? { ok: true, value: null } : out;
  }
  if (req.op === "batch") {
    const out = await env.DINF_DB.batch(req.stmts.map((s) => ({ sql: s.sql, args: (s.args ?? []).map(dec) })));
    return out.ok ? { ok: true, value: null } : out;
  }
  if (req.op === "raiseRowid") return env.DINF_DB.raiseRowid(req.table, BigInt(req.after));
  return { ok: false, error: { message: "unknown operation " + req.op, code: "SQLITE_MISUSE" } };
}
export default {
  async fetch(request, env) {
    const results = [];
    // dump: バックアップのオブジェクトの一部を、バイト列のまま返す。
    if (new URL(request.url).pathname === "/bytes") {
      try {
        const req = await request.json();
        const out = await env.DINF_DB.readBackup(req.id, req.key, req.offset, req.length);
        if (!out.ok) return Response.json({ error: out.error.message, code: out.error.code, results });
        return new Response(out.value.bytes, { headers: { "content-type": "application/octet-stream", "x-dinf-size": String(out.value.size) } });
      } catch (e) {
        return Response.json({ error: String((e && e.message) || e), results });
      }
    }
    try {
      for (const req of await request.json()) {
        const out = await one(env, req);
        if (!out.ok) return Response.json({ error: out.error.message, code: out.error.code, results });
        results.push(out.value);
      }
      return Response.json({ results });
    } catch (e) {
      return Response.json({ error: String((e && e.message) || e), results });
    }
  },
};`;

// ---- dev サーバを探して繋ぐ ----

/** コメントと末尾のカンマを許す JSON を読む。wrangler.jsonc から Worker の名前を取るためだけに使う。 */
function parseJsonc(text) {
  let out = "";
  for (let i = 0; i < text.length; i++) {
    const c = text[i];
    if (c === '"') {
      const start = i;
      for (i++; i < text.length && text[i] !== '"'; i++) if (text[i] === "\\") i++;
      out += text.slice(start, i + 1);
    } else if (c === "/" && text[i + 1] === "/") {
      while (i < text.length && text[i] !== "\n") i++;
      out += "\n";
    } else if (c === "/" && text[i + 1] === "*") {
      i = text.indexOf("*/", i + 2);
      if (i < 0) break;
      i++;
    } else out += c;
  }
  return JSON.parse(out.replace(/,(\s*[}\]])/g, "$1"));
}

/** DinfDatabase を export している Worker の名前。 */
function workerName(opts, cwd) {
  if (opts.worker) return opts.worker;
  for (const f of ["wrangler.jsonc", "wrangler.json"]) {
    if (!existsSync(join(cwd, f))) continue;
    const name = parseJsonc(readFileSync(join(cwd, f), "utf8")).name;
    if (typeof name === "string" && name) return name;
  }
  if (existsSync(join(cwd, "cloudflare.config.ts"))) {
    // TypeScript の設定は評価せず、文字列で書かれた名前だけを拾う。式で組み立てているなら --worker で渡す。
    const text = readFileSync(join(cwd, "cloudflare.config.ts"), "utf8");
    const m = /\bname\s*:\s*(["'`])([A-Za-z0-9_-]+)\1/.exec(text) ?? /\bconst\s+name\s*=\s*(["'`])([A-Za-z0-9_-]+)\1/.exec(text);
    if (m) return m[2];
  }
  throw new Fail("cannot tell which Worker to reach: run this in the project directory, or pass --worker <NAME>");
}

/** dev サーバが自分を登録するディレクトリの候補。Wrangler と cf は別の場所と形式を使う。 */
function registryCandidates() {
  const home = homedir();
  const config = process.env.XDG_CONFIG_HOME ?? join(home, ".config");
  const versions = (dir) => (existsSync(dir) ? readdirSync(dir, { withFileTypes: true }).filter((d) => d.isDirectory()).map((d) => join(dir, d.name)) : []);
  const cf = [process.env.CLOUDFLARE_DEV_REGISTRY_PATH, join(config, "cloudflare", "dev-registry"), join(home, "Library", "Preferences", "cloudflare", "dev-registry")]
    .filter(Boolean).flatMap((d) => [d, ...versions(d)]);
  const wrangler = [process.env.WRANGLER_REGISTRY_PATH, join(config, ".wrangler", "registry"), join(home, "Library", "Preferences", ".wrangler", "registry"), join(home, ".wrangler", "registry")]
    .filter(Boolean);
  return [...wrangler.map((path) => ({ path, tool: "wrangler" })), ...cf.map((path) => ({ path, tool: "cf" }))];
}

/** 利用者のプロジェクトに入っている miniflare を使う。dev サーバと同じ版でないと registry の形式が合わない。 */
async function loadMiniflare(cwd, tool) {
  const from = createRequire(join(cwd, "package.json"));
  const via = tool === "cf" ? ["@cloudflare/vite-plugin", "cf", "wrangler"] : ["wrangler", "@cloudflare/vite-plugin", "cf"];
  const tried = [];
  for (const pkg of [...via, null]) {
    try {
      const base = pkg === null ? from : createRequire(from.resolve(pkg));
      return await import(pathToFileURL(base.resolve("miniflare")).href);
    } catch {
      tried.push(pkg ?? "miniflare");
    }
  }
  throw new Fail(`cannot find miniflare in this project (looked through ${tried.join(", ")}). Install wrangler or cf here; the command uses the same local runtime as your dev server.`);
}

const freePort = () => new Promise((resolve, reject) => {
  const server = createServer();
  server.once("error", reject);
  server.listen(0, "127.0.0.1", () => {
    const { port } = server.address();
    server.close(() => resolve(port));
  });
});

/** 利用者のプロジェクトに入っている Wrangler の実行ファイル。 */
function wranglerBin(cwd) {
  try {
    let dir = dirname(createRequire(join(cwd, "package.json")).resolve("wrangler"));
    for (let i = 0; i < 6; i++, dir = dirname(dir)) {
      const pkg = join(dir, "package.json");
      if (existsSync(pkg) && JSON.parse(readFileSync(pkg, "utf8")).name === "wrangler") return join(dir, "bin", "wrangler.js");
    }
  } catch {}
  throw new Fail("--remote needs Wrangler in this project (npm i -D wrangler) and `wrangler login`. It uses Wrangler's remote bindings to reach the deployed Worker.");
}

/** 使い捨ての Worker の答えを読む。誤りなら code を添えて Fail にする。 */
function answer(json, worker) {
  if (json.error === undefined) return json.results;
  if (/not found\. Make sure it is running locally/.test(json.error)) {
    throw new Fail(`the dev server for "${worker}" is registered but does not answer. Restart \`wrangler dev\` or \`cf dev\`.`);
  }
  if (/does not export|no such entrypoint|DinfDatabase|does not (have|implement) a method/i.test(json.error)) {
    throw new Fail(`${json.error}\nThe Worker "${worker}" must export DinfDatabase from cf-d-infinity/cloudflare (v2) in its main module.`);
  }
  throw Object.assign(new Fail(json.code ? `${json.error} (${json.code})` : json.error), { code: json.code });
}

/** `/bytes` の答えを読む。誤りは JSON で来る。 */
async function slice(res, worker) {
  if (!(res.headers.get("content-type") ?? "").startsWith("application/octet-stream")) return answer(await res.json(), worker);
  return { size: Number(res.headers.get("x-dinf-size")), bytes: new Uint8Array(await res.arrayBuffer()) };
}

/**
 * 配備済みの Worker の DinfDatabase へ繋ぐ。使い捨ての Worker を手元の Wrangler の開発サーバで立て、Service Binding だけを
 * remote にする。何も配備しない。
 */
async function connectRemote(opts) {
  const cwd = process.cwd();
  const worker = workerName(opts, cwd);
  const bin = wranglerBin(cwd);
  const dir = mkdtempSync(join(tmpdir(), "dinf-console-"));
  const port = await freePort();
  writeFileSync(join(dir, "index.js"), CONSOLE_WORKER);
  writeFileSync(join(dir, "wrangler.jsonc"), JSON.stringify({
    name: "dinf-console", main: "index.js", compatibility_date: "2026-07-01",
    services: [{ binding: "DINF_DB", service: worker, entrypoint: "DinfDatabase", remote: true }],
  }));
  const child = spawn(process.execPath, [bin, "dev", "-c", join(dir, "wrangler.jsonc"), "--port", String(port), "--ip", "127.0.0.1"], {
    cwd, stdio: ["ignore", "pipe", "pipe"], env: { ...process.env, FORCE_COLOR: "0", NO_COLOR: "1" },
  });
  let log = "";
  const exited = new Promise((resolve) => child.once("exit", resolve));
  const close = async () => {
    child.kill("SIGTERM");
    await Promise.race([exited, new Promise((r) => setTimeout(r, 5000))]);
    rmSync(dir, { recursive: true, force: true });
  };
  try {
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Fail(`timed out waiting for the remote binding to "${worker}".\n${log.slice(-600)}`)), 90_000);
      const onData = (d) => {
        log += d;
        if (/Ready on http/.test(log)) {
          clearTimeout(timer);
          resolve();
        }
      };
      child.stdout.on("data", onData);
      child.stderr.on("data", onData);
      child.once("exit", (code) => {
        clearTimeout(timer);
        reject(new Fail(`Wrangler could not open a remote binding to "${worker}" (exit ${code}). Is the Worker deployed, and are you logged in (\`wrangler login\`)?\n${log.slice(-600)}`));
      });
    });
  } catch (e) {
    await close();
    throw e;
  }
  return {
    async send(requests) {
      const res = await fetch(`http://127.0.0.1:${port}/`, { method: "POST", body: JSON.stringify(requests) });
      const json = await res.json().catch(() => ({ error: `the throwaway Worker answered ${res.status} without JSON.\n${log.slice(-600)}` }));
      return answer(json, worker);
    },
    bytes: async (request) => slice(await fetch(`http://127.0.0.1:${port}/bytes`, { method: "POST", body: JSON.stringify(request) }), worker),
    close,
  };
}

/** 手元の dev サーバの DinfDatabase へ繋ぐ。使い捨ての Worker を 1 つ立て、閉じるまで使い回す。 */
async function connect(opts) {
  if (opts.remote) return connectRemote(opts);
  const cwd = process.cwd();
  const worker = workerName(opts, cwd);
  const found = registryCandidates().find((c) => existsSync(join(c.path, worker)));
  if (!found) {
    throw new Fail(`no dev server is running for the Worker "${worker}". Start it with \`wrangler dev\` or \`cf dev\` in its project, then run this again.`);
  }
  const m = await loadMiniflare(cwd, found.tool);
  const v4 = {
    unsafeDevRegistryPath: found.path,
    workers: [{
      name: "dinf-console",
      modules: [{ type: "ESModule", path: "console.mjs", contents: CONSOLE_WORKER }],
      compatibilityDate: "2026-07-01",
      serviceBindings: { DINF_DB: { name: worker, entrypoint: "DinfDatabase" } },
    }],
  };
  // miniflare 5 (cf が使う) は設定の形が変わった。4 の形から変換する関数を持っている。
  const mf = new m.Miniflare(m.convertV4MiniflareOptions ? m.convertV4MiniflareOptions(v4) : v4);
  return {
    async send(requests) {
      const res = await mf.dispatchFetch("http://dinf.internal/", { method: "POST", body: JSON.stringify(requests) });
      return answer(await res.json(), worker);
    },
    bytes: async (request) => slice(await mf.dispatchFetch("http://dinf.internal/bytes", { method: "POST", body: JSON.stringify(request) }), worker),
    close: () => mf.dispose(),
  };
}

/** 繋いで fn を実行し、必ず閉じる。 */
async function withConnection(opts, fn) {
  const conn = await connect(opts);
  try {
    return await fn(conn);
  } finally {
    await conn.close();
  }
}

// ---- 出力 ----

const hexOf = (b) => Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("").toUpperCase();

/** 要素を値に戻す。INTEGER は bigint、REAL は JS の数、BLOB は Uint8Array。 */
function value(e) {
  if (e === null || e === undefined) return null;
  const rest = e.slice(1);
  switch (e[0]) {
    case "i": return BigInt(rest);
    case "r": return Number(rest);
    case "t": return rest;
    case "b": return Uint8Array.from(rest.match(/../g) ?? [], (h) => parseInt(h, 16));
  }
  throw new Fail(`the Worker returned ${JSON.stringify(e).slice(0, 40)}, which is not a value; use the cf-d-infinity command of the same version as the Worker`);
}

const cell = (v) => (v === null || v === undefined ? "NULL"
  : v instanceof Uint8Array ? `X'${hexOf(v)}'` : typeof v === "number" ? (Number.isInteger(v) ? realText(v) : String(v)) : String(v));

/**
 * JSON.stringify(v, null, 2) と同じ形で書く。ただし INTEGER (bigint) は数字を全部書いた JSON の数にする (JSON の数は桁に上限がない。
 * JS で読み戻すと 2^53 を超える整数は丸まるので、正確に読むには reviver の context.source を使う)。REAL の無限大は `9.0e+999`、
 * BLOB は `{"$b": "16 進"}` である。
 */
function exactJson(v, indent = "") {
  const next = `${indent}  `;
  if (typeof v === "bigint") return String(v);
  if (typeof v === "number" && !Number.isFinite(v) && !Number.isNaN(v)) return realText(v);
  if (v instanceof Uint8Array) return exactJson({ $b: hexOf(v) }, indent);
  if (Array.isArray(v)) return v.length === 0 ? "[]" : `[\n${v.map((x) => next + exactJson(x ?? null, next)).join(",\n")}\n${indent}]`;
  if (v !== null && typeof v === "object") {
    const entries = Object.entries(v).filter(([, x]) => x !== undefined);
    return entries.length === 0 ? "{}" : `{\n${entries.map(([k, x]) => `${next}${JSON.stringify(k)}: ${exactJson(x, next)}`).join(",\n")}\n${indent}}`;
  }
  return JSON.stringify(v) ?? "null";
}

function table(columns, rows) {
  if (columns.length === 0) return "";
  const cells = rows.map((r) => r.map(cell));
  const width = columns.map((c, i) => Math.max(c.length, ...cells.map((r) => r[i].length)));
  const line = (r) => r.map((v, i) => v.padEnd(width[i])).join("  ").trimEnd();
  return [line(columns), line(width.map((w) => "-".repeat(w))), ...cells.map(line)].join("\n");
}

async function readStdin() {
  const chunks = [];
  for await (const c of process.stdin) chunks.push(c);
  return Buffer.concat(chunks).toString("utf8");
}

const execute = (sql, args = []) => ({ op: "execute", sql, args });
const quoted = (name) => `'${name.replaceAll("'", "''")}'`;

// ---- 命令 ----

async function sql(opts) {
  if (opts.file && opts.positional.length > 0) throw new Fail("give the SQL as an argument or with --file, not both");
  let text;
  if (opts.file) {
    try {
      text = readFileSync(opts.file, "utf8");
    } catch (e) {
      throw new Fail(`cannot read ${opts.file}: ${e.message}`);
    }
  } else text = opts.positional.length > 0 ? opts.positional.join(" ") : process.stdin.isTTY ? "" : await readStdin();
  if (text.trim() === "") throw new Fail("no SQL: pass it as an argument, with --file, or on standard input");
  const [r] = await withConnection(opts, (conn) => conn.send([execute(text, opts.params)]));
  if (r.inTransaction) {
    throw new Fail("transaction left open; rolled back (end with COMMIT to keep changes)");
  }
  const values = r.rows.map((row) => row.map(value));
  if (opts.json) {
    // 同名の列は後の列が勝つ (D1 と同じ)。
    const rows = values.map((row) => Object.fromEntries(r.columns.map((c, i) => [c, row[i]])));
    return console.log(exactJson({ columns: r.columns, rows, changes: r.changes, lastInsertRowid: value(r.lastInsertRowid) }));
  }
  if (r.columns.length > 0) {
    console.log(table(r.columns, values));
    console.log(`(${values.length} ${values.length === 1 ? "row" : "rows"})`);
  } else {
    console.log(`OK, ${r.changes} ${r.changes === 1 ? "row" : "rows"} changed`);
  }
}

async function tables(opts) {
  if (opts.positional.length > 0) throw new Fail("tables takes no argument");
  const [names] = await withConnection(opts, (conn) => conn.send([{ op: "tables" }]));
  console.log(opts.json ? JSON.stringify(names, null, 2) : names.join("\n"));
}

// ---- バックアップ ----

const when = (ms) => (ms === undefined ? null : new Date(ms).toISOString());
const backupRow = (b) => [b.id, b.state, when(b.createdAtMs), b.rows ?? null, b.bytes ?? null, b.parts ?? null];
const BACKUP_COLUMNS = ["id", "state", "taken", "rows", "bytes", "parts"];

async function backup(opts) {
  if (opts.positional.length > 1) throw new Fail("backup takes at most one ID");
  const [info] = await withConnection(opts, (conn) => conn.send([{ op: "backup", id: opts.positional[0] }]));
  console.log(opts.json ? JSON.stringify(info, null, 2) : table(BACKUP_COLUMNS, [backupRow(info)]));
}

async function backups(opts) {
  if (opts.positional.length > 0) throw new Fail("backups takes no argument");
  const [list] = await withConnection(opts, (conn) => conn.send([{ op: "backups" }]));
  console.log(opts.json ? JSON.stringify(list, null, 2) : list.length === 0 ? "(no backups)" : table(BACKUP_COLUMNS, list.map(backupRow)));
}

async function deleteBackup(opts) {
  if (opts.positional.length !== 1) throw new Fail("delete-backup takes one ID");
  const id = opts.positional[0];
  // 1 回の呼び出しが消す数には上限がある。残りがあれば続けて呼ぶ。
  const deleted = await withConnection(opts, async (conn) => {
    for (let total = 0; ; ) {
      const [r] = await conn.send([{ op: "deleteBackup", id }]);
      total += r.deleted;
      if (!r.more) return total;
    }
  });
  console.log(opts.json ? JSON.stringify({ id, deleted }, null, 2) : `deleted backup ${id} (${deleted} ${deleted === 1 ? "object" : "objects"})`);
}

async function restore(opts) {
  if (opts.positional.length !== 1) throw new Fail("restore takes one ID");
  if (opts.regions !== undefined && (!Number.isSafeInteger(opts.regions) || opts.regions < 1)) throw new Fail("--regions needs a positive integer");
  const [r] = await withConnection(opts, (conn) => conn.send([{ op: "restore", id: opts.positional[0], regions: opts.regions }]));
  console.log(opts.json ? JSON.stringify(r, null, 2) : `restored backup ${r.backupId}: ${r.rows} rows, ${r.bytes} bytes, into ${r.regions} ${r.regions === 1 ? "Region" : "Regions"}`);
}

// ---- 論理ダンプと読み込み ----

/** 変換の部品 (src/dump/ を束ねた lib/dump.js)。dump と load だけが読む。 */
async function dumpLibrary() {
  const file = new URL("../lib/dump.js", import.meta.url);
  if (!existsSync(file)) throw new Fail("lib/dump.js is missing: this checkout has not been built (npm run build)");
  return import(file.href);
}

/** 書き込みが済むまで待つ (書き出し先が遅ければ、読む側も止まる)。 */
const written = (stream, text) => new Promise((resolve, reject) => stream.write(text, (e) => (e ? reject(e) : resolve())));

async function dump(opts) {
  if (opts.positional.length > 1) throw new Fail("dump takes at most one backup ID");
  const lib = await dumpLibrary();
  const partial = opts.output === undefined ? undefined : `${opts.output}.partial`;
  const summary = await withConnection(opts, async (conn) => {
    let id = opts.positional[0];
    if (id === undefined) {
      const [info] = await conn.send([{ op: "backup" }]);
      id = info.id;
      console.error(`took backup ${id} to dump it; delete it with \`cf-d-infinity delete-backup ${id}\` when you no longer need it`);
    }
    const object = (key) => lib.readWholeBackupObject((offset, length) => conn.bytes({ id, key, offset, length }));
    const manifest = lib.decodeManifest(await object(null));
    if (manifest === "deleted") throw new Fail(`backup "${id}" was deleted`);
    const out = partial === undefined ? process.stdout : createWriteStream(partial);
    try {
      const done = await lib.writeDump(manifest, { readPart: object }, (text) => written(out, text), { exactReals: opts.exactReals });
      if (partial !== undefined) await new Promise((resolve, reject) => out.end((e) => (e ? reject(e) : resolve())));
      return done;
    } catch (e) {
      if (partial !== undefined) {
        out.destroy();
        rmSync(partial, { force: true });
      }
      // 部品が欠けている・目録と合わない、は利用者に伝える誤りである。
      if (e instanceof Fail || e?.code === undefined) throw e;
      throw new Fail(`${e.message} (${e.code})`);
    }
  });
  // 途中までのファイルを、完成したダンプと取り違えないように、書き終えてから名前を付ける。
  if (partial !== undefined) renameSync(partial, opts.output);
  for (const note of summary.notes) console.error(`warning: ${note.table}: ${note.message}`);
  const line = `dumped backup ${summary.backupId}: ${summary.tables} ${summary.tables === 1 ? "table" : "tables"}, ${summary.rows} ${summary.rows === 1 ? "row" : "rows"}${opts.output === undefined ? "" : ` -> ${opts.output}`}`;
  if (opts.json && opts.output !== undefined) console.log(JSON.stringify({ ...summary, output: opts.output }, null, 2));
  else console.error(line);
}

/** 値を、使い捨ての Worker へ運ぶ要素にする。負のゼロと無限大もそのまま戻る (Worker は Number で読む)。 */
const element = (v) => (v === null ? null
  : v.tag === "int" ? `i${v.value}`
  : v.tag === "real" ? `r${Object.is(v.value, -0) ? "-0" : String(v.value)}`
  : v.tag === "text" ? `t${v.value}`
  : `b${Buffer.from(v.value.buffer, v.value.byteOffset, v.value.byteLength).toString("hex")}`);

/**
 * BEGIN で始まるファイルが COMMIT で終わっているか。`sqlite3 .dump` も dump も全体を 1 つの取引に包むので、終わっていなければ、
 * 途中で切れたファイルか、失敗したダンプ (ROLLBACK で終わる) である。読み込みは取引 1 つに入らないので、流す前に確かめる。
 */
function assertWhole(file) {
  const fd = openSync(file, "r");
  try {
    const { size } = fstatSync(fd);
    const read = (position, length) => {
      const buf = Buffer.alloc(Math.min(length, size - position));
      readSync(fd, buf, 0, buf.length, position);
      return buf.toString("utf8");
    };
    if (!/^\s*BEGIN(\s+TRANSACTION)?\s*;/im.test(read(0, 4096))) return;
    if (!/\b(COMMIT|END)(\s+TRANSACTION)?\s*;\s*$/i.test(read(Math.max(0, size - 256), 256)))
      throw new Fail(`${file} begins a transaction but does not end with COMMIT: it is cut short, or the dump that wrote it failed. Nothing was loaded`);
  } finally {
    closeSync(fd);
  }
}

async function load(opts) {
  if (opts.positional.length > 1) throw new Fail("load takes one file");
  const file = opts.positional[0] ?? opts.file;
  if (file === undefined && process.stdin.isTTY) throw new Fail("no SQL: give a file, or pipe the text to standard input");
  if (file !== undefined) {
    if (!existsSync(file)) throw new Fail(`cannot read ${file}: no such file`);
    assertWhole(file);
  }
  const lib = await dumpLibrary();
  const started = Date.now();
  const summary = await withConnection(opts, async (conn) => {
    const wire = (stmt) => ({ sql: stmt.sql, args: (stmt.args ?? []).map(element) });
    const loader = new lib.Loader({
      objects: async () => Number(value((await conn.send([execute("SELECT count(*) FROM sqlite_master")]))[0].rows[0][0])),
      execute: async (stmt) => void (await conn.send([{ op: "run", ...wire(stmt) }])),
      batch: async (stmts) => void (await conn.send([{ op: "batch", stmts: stmts.map(wire) }])),
      raiseRowid: async (table, after) => void (await conn.send([{ op: "raiseRowid", table, after: String(after) }])),
    }, { force: opts.force });
    const input = file === undefined ? process.stdin : createReadStream(file, { highWaterMark: 1 << 20 });
    input.setEncoding("utf8");
    try {
      for await (const chunk of input) await loader.push(chunk);
      return await loader.finish();
    } catch (e) {
      if (e instanceof lib.LoadError) throw new Fail(e.message);
      throw e;
    }
  });
  const skipped = Object.entries(summary.skipped).map(([kind, n]) => `${n} ${kind}`).join(", ");
  if (opts.json) return console.log(JSON.stringify({ ...summary, seconds: (Date.now() - started) / 1000 }, null, 2));
  console.log(`loaded ${summary.statements} ${summary.statements === 1 ? "statement" : "statements"} in ${summary.batches} ${summary.batches === 1 ? "batch" : "batches"}${skipped ? ` (not run: ${skipped})` : ""}`);
}

/** 表の列 (PRAGMA table_info) と索引 (PRAGMA index_list と index_info) を読む。索引は SQLite と同じく作った順の逆。 */
async function describe(conn, names) {
  const pragmas = await conn.send(names.flatMap((t) => [execute(`PRAGMA table_info(${quoted(t)})`), execute(`PRAGMA index_list(${quoted(t)})`)]));
  const out = names.map((name, i) => {
    const info = pragmas[2 * i];
    if (info.rows.length === 0) throw new Fail(`no such table: ${name}`);
    const rows = (r) => r.rows.map((row) => Object.fromEntries(r.columns.map((c, j) => [c, value(row[j])])));
    return { table: name, columns: rows(info), indexes: rows(pragmas[2 * i + 1]) };
  });
  const indexes = out.flatMap((t) => t.indexes);
  const keys = indexes.length === 0 ? [] : await conn.send(indexes.map((x) => execute(`PRAGMA index_info(${quoted(x.name)})`)));
  indexes.forEach((x, i) => {
    x.columns = keys[i].rows.map((row) => value(row[keys[i].columns.indexOf("name")]));
  });
  return out.map((t) => ({
    table: t.table,
    columns: t.columns,
    indexes: t.indexes.map((x) => ({ name: x.name, unique: x.unique === 1n, origin: x.origin, partial: x.partial === 1n, columns: x.columns })),
  }));
}

const ORIGINS = { u: ", from a UNIQUE constraint", pk: ", from the PRIMARY KEY" };

async function schema(opts) {
  if (opts.positional.length > 1) throw new Fail("schema takes at most one table name");
  const described = await withConnection(opts, async (conn) => {
    const names = opts.positional.length === 1 ? opts.positional : (await conn.send([{ op: "tables" }]))[0];
    return describe(conn, names);
  });
  if (opts.json) return console.log(exactJson(described));
  const blocks = described.map((t) => [
    `table ${t.table}`,
    table(["cid", "name", "type", "notnull", "dflt_value", "pk"], t.columns.map((c) => [c.cid, c.name, c.type, c.notnull, c.dflt_value, c.pk])),
    ...t.indexes.map((x) => `${x.unique ? "unique " : ""}index ${x.name} (${x.columns.join(", ")})${ORIGINS[x.origin] ?? ""}`),
  ].join("\n"));
  console.log(blocks.join("\n\n"));
}

async function main(argv) {
  const opts = parseArgs(argv);
  if (opts.version) {
    const { version } = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8"));
    return console.log(version);
  }
  if (opts.help || opts.command === undefined) return console.log(HELP);
  if (opts.command === "sql") return sql(opts);
  if (opts.command === "tables") return tables(opts);
  if (opts.command === "schema") return schema(opts);
  if (opts.command === "backup") return backup(opts);
  if (opts.command === "backups") return backups(opts);
  if (opts.command === "delete-backup") return deleteBackup(opts);
  if (opts.command === "restore") return restore(opts);
  if (opts.command === "dump") return dump(opts);
  if (opts.command === "load") return load(opts);
  throw new Fail(`unknown command ${opts.command}; see --help`);
}

main(process.argv.slice(2)).catch((e) => {
  if (!(e instanceof Fail)) throw e;
  console.error(`cf-d-infinity: ${e.message}`);
  process.exitCode = 1;
});
