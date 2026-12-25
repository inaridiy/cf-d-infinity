// ORM のテストを、版を固定して取ってくる。置き場所は ORM_SUITES_DIR (既定は一時ディレクトリの下)。
// 上流のテストはこのリポジトリに入れない (各自のライセンスのまま、取ってきて動かす)。
//
//   node test/orm-suites/fetch.mjs
import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { suitesDir } from "./paths.mjs";

const REPOS = [{ name: "drizzle", url: "https://github.com/drizzle-team/drizzle-orm.git", tag: "0.45.4", commit: "eab8bedbb65d5429c54e612ddbd88aa23091d398" }];

// 上流の monorepo を丸ごと組み立てる代わりに、SQLite のテストと drizzle-kit の元のコードが読む物だけを入れる。
const DEPENDENCIES = {
  "@drizzle-team/brocli": "0.10.2",
  "@electric-sql/pglite": "0.2.12",
  "@hono/node-server": "1.19.6",
  "@hono/zod-validator": "0.2.2",
  "@libsql/client": "0.18.0",
  "@miniflare/d1": "2.14.4",
  "@miniflare/shared": "2.14.4",
  "@planetscale/database": "1.19.0",
  "async-retry": "1.3.3",
  "better-sqlite3": "12.4.1",
  camelcase: "7.0.1",
  chalk: "5.6.2",
  dockerode: "4.0.9",
  dotenv: "16.6.1",
  "drizzle-orm": "0.45.4",
  "env-paths": "3.0.0",
  esbuild: "0.25.12",
  gel: "2.1.1",
  "get-port": "6.1.2",
  glob: "8.1.0",
  hanji: "0.0.8",
  hono: "4.10.7",
  "json-diff": "1.0.6",
  keyv: "5.5.4",
  minimatch: "7.4.6",
  mysql2: "3.14.1",
  "node-fetch": "3.3.2",
  "ohm-js": "17.2.1",
  pg: "8.16.3",
  pluralize: "8.0.0",
  postgres: "3.4.7",
  semver: "7.7.3",
  "sql.js": "1.13.0",
  superjson: "2.2.6",
  uuid: "9.0.1",
  vitest: "3.2.4",
  ws: "8.18.3",
  zod: "3.25.76",
};

const run = (cmd, args, cwd) => execFileSync(cmd, args, { cwd, stdio: "inherit" });

mkdirSync(join(suitesDir, "src"), { recursive: true });
for (const { name, url, tag, commit } of REPOS) {
  const dir = join(suitesDir, "src", name);
  if (!existsSync(dir)) run("git", ["clone", "-q", "--depth", "1", "--branch", tag, url, dir]);
  const head = execFileSync("git", ["rev-parse", "HEAD"], { cwd: dir, encoding: "utf8" }).trim();
  if (head !== commit) throw new Error(`${name}: expected ${commit}, found ${head}`);
}
writeFileSync(join(suitesDir, "package.json"), JSON.stringify({ name: "orm-suites", private: true, type: "module", dependencies: DEPENDENCIES }, null, 2));
run("npm", ["install", "--no-audit", "--no-fund", "--legacy-peer-deps"], suitesDir);
console.log(`fetched into ${suitesDir}`);
