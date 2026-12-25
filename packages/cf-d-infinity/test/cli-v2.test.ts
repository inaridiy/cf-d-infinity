// bin/cli.js (cf-d-infinity のコマンド) を、手元の dev サーバに見立てた workerd (Miniflare) の上で端から端まで確かめる。
//
// 束ねた src/worker.ts を、wrangler dev と同じく dev registry に名前 ("cf-d-infinity"、wrangler.jsonc の name) を
// 登録して動かす。コマンドは利用者と同じく別のプロセスで起動し、使い捨ての Worker から DinfDatabase への Service Binding を
// registry 越しに張って呼ぶ。Cloudflare へは何も配備しない。

import { execFile } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { build } from "esbuild";
import { Miniflare } from "miniflare";
import { afterAll, beforeAll, describe, expect, it } from "vitest";

const root = new URL("..", import.meta.url).pathname;
const cli = join(root, "bin/cli.js");
const { name: workerName, version } = {
  name: (readFileSync(join(root, "wrangler.jsonc"), "utf8").match(/"name":\s*"([^"]+)"/) ?? [])[1]!,
  version: (JSON.parse(readFileSync(join(root, "package.json"), "utf8")) as { version: string }).version,
};

interface Run {
  readonly code: number | null;
  readonly stdout: string;
  readonly stderr: string;
}

/**
 * コマンドを別のプロセスで動かす。dev registry はこの試験だけのディレクトリを指し、HOME と XDG_CONFIG_HOME も空の
 * ディレクトリにする (手元で動いている本物の wrangler dev の registry を拾わない)。CLOUDFLARE_DEV_REGISTRY_PATH は
 * miniflare 5 が引数より優先して読むので渡さない。
 */
function run(registry: string, args: string[], input?: string): Promise<Run> {
  const { CLOUDFLARE_DEV_REGISTRY_PATH: _, ...env } = process.env;
  const home = join(registry, ".home");
  return new Promise((resolve) => {
    const child = execFile(
      process.execPath,
      [cli, ...args],
      { cwd: root, env: { ...env, WRANGLER_REGISTRY_PATH: registry, HOME: home, XDG_CONFIG_HOME: home, NO_COLOR: "1" }, timeout: 60_000 },
      (error, stdout, stderr) => resolve({ code: error ? ((error as { code?: number }).code ?? 1) : 0, stdout, stderr }),
    );
    if (input !== undefined) child.stdin!.end(input);
    else child.stdin!.end();
  });
}

describe("cf-d-infinity のコマンド (bin/cli.js)", () => {
  let registry: string;
  let empty: string;
  let mf: Miniflare;

  beforeAll(async () => {
    registry = mkdtempSync(join(tmpdir(), "dinf-cli-registry-"));
    empty = mkdtempSync(join(tmpdir(), "dinf-cli-empty-"));
    const server = (
      await build({
        entryPoints: [join(root, "src/worker.ts")],
        bundle: true,
        format: "esm",
        platform: "browser",
        target: "es2023",
        external: ["cloudflare:workers"],
        write: false,
        logLevel: "silent",
      })
    ).outputFiles![0]!.text;
    mf = new Miniflare({
      name: workerName,
      modules: true,
      script: server,
      compatibilityDate: "2026-07-01",
      unsafeDevRegistryPath: registry,
      durableObjects: {
        DINF_REGION: { className: "DinfRegion", useSQLite: true },
        DINF_TX: { className: "DinfTx", useSQLite: true },
        DINF_META: { className: "DinfMeta", useSQLite: true },
        DINF_SESSION: { className: "DinfSession", useSQLite: true },
        DINF_QUERY: { className: "DinfQuery", useSQLite: true },
        DINF_MPP_EXECUTOR: { className: "DinfMppExecutor", useSQLite: true },
      },
      r2Buckets: ["DINF_R2"],
    });
    await mf.ready;
  }, 120_000);

  afterAll(async () => {
    await mf?.dispose();
    rmSync(registry, { recursive: true, force: true });
    rmSync(empty, { recursive: true, force: true });
  });

  it("--help と --version は dev サーバなしで答え、知らない命令と選択肢は 1 で終わる", async () => {
    const help = await run(empty, ["--help"]);
    expect(help.code).toBe(0);
    for (const word of ["sql", "tables", "schema", "--param", "--json", "--remote", "--worker"]) expect(help.stdout).toContain(word);
    expect(help.stdout).not.toMatch(/\b(slow|status|export|import)\b/);
    expect((await run(empty, [])).stdout).toBe(help.stdout);
    const v = await run(empty, ["--version"]);
    expect(v).toMatchObject({ code: 0, stdout: `${version}\n` });
    const bad = await run(empty, ["status"]);
    expect(bad.code).toBe(1);
    expect(bad.stderr).toMatch(/unknown command status/);
    const opt = await run(empty, ["sql", "--nope", "SELECT 1"]);
    expect(opt.code).toBe(1);
    expect(opt.stderr).toMatch(/unknown option --nope/);
  });

  it("dev サーバが登録されていなければ、何をすればよいかを言って 1 で終わる", async () => {
    const r = await run(empty, ["sql", "SELECT 1"]);
    expect(r.code).toBe(1);
    expect(r.stderr).toMatch(new RegExp(`no dev server is running for the Worker "${workerName}"`));
    const other = await run(registry, ["--worker", "no-such-worker", "tables"]);
    expect(other.code).toBe(1);
    expect(other.stderr).toMatch(/no dev server is running for the Worker "no-such-worker"/);
  });

  it("sql: 文を実行し、表と JSON で結果を出す。引数は 64 ビットの整数・小数・NULL・文字列、文面は引数・--file・標準入力から", { timeout: 180_000 }, async () => {
    const create = await run(registry, ["sql", "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT NOT NULL, r REAL, b BLOB)"]);
    expect(create).toMatchObject({ code: 0, stdout: "OK, 0 rows changed\n" });
    expect((await run(registry, ["sql", "CREATE INDEX t_v ON t (v)"])).code).toBe(0);
    const ins = await run(registry, ["sql", "INSERT INTO t (id, v, r) VALUES (?, ?, ?)", "--param", "9223372036854775807", "--param", "big", "--param", "1.5"]);
    expect(ins).toMatchObject({ code: 0, stdout: "OK, 1 row changed\n" });
    expect((await run(registry, ["sql", "INSERT INTO t VALUES (2, 'two', NULL, x'00ff')"])).code).toBe(0);

    const table = await run(registry, ["sql", "SELECT id, v, r, b FROM t ORDER BY id"]);
    expect(table.code).toBe(0);
    expect(table.stdout).toBe(
      [
        "id                   v    r     b",
        "-------------------  ---  ----  -------",
        "2                    two  NULL  X'00FF'",
        "9223372036854775807  big  1.5   NULL",
        "(2 rows)",
        "",
      ].join("\n"),
    );

    // JSON は INTEGER を桁を落とさずに書く。
    const json = await run(registry, ["sql", "--json", "SELECT id, v, b FROM t WHERE id > ?", "--param", "2"]);
    expect(json.code).toBe(0);
    expect(json.stdout).toContain('"id": 9223372036854775807');
    expect(JSON.parse(json.stdout)).toMatchObject({ columns: ["id", "v", "b"], rows: [{ v: "big", b: null }], changes: 0 });

    // 複数の文は 1 つの接続で順に流れ、取引を挟める。最後の文の結果を出す。
    const multi = await run(registry, ["sql", "BEGIN; INSERT INTO t (id, v) VALUES (3, 'a'); INSERT INTO t (id, v) VALUES (4, 'b'); COMMIT; SELECT count(*) AS n FROM t"]);
    expect(multi).toMatchObject({ code: 0 });
    expect(multi.stdout).toBe("n\n-\n4\n(1 row)\n");

    const file = join(empty, "q.sql");
    writeFileSync(file, "SELECT v FROM t WHERE id = 3;\n");
    expect((await run(registry, ["sql", "--file", file])).stdout).toBe("v\n-\na\n(1 row)\n");
    expect((await run(registry, ["sql"], "SELECT v FROM t WHERE id = 4")).stdout).toBe("v\n-\nb\n(1 row)\n");
    expect((await run(registry, ["sql", "CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT)"])).code).toBe(0);
    const auto = await run(registry, ["sql", "--json", "INSERT INTO a (v) VALUES ('auto')"]);
    expect(JSON.parse(auto.stdout)).toEqual({ columns: [], rows: [], changes: 1, lastInsertRowid: 1 });
  });

  it("sql: 誤りは種類 (code) と一緒に標準エラーへ出して 1 で終わり、開いたままの取引は残さない", { timeout: 120_000 }, async () => {
    expect((await run(registry, ["sql", "CREATE TABLE e (id INTEGER PRIMARY KEY, v TEXT NOT NULL)"])).code).toBe(0);
    const nn = await run(registry, ["sql", "INSERT INTO e VALUES (1, NULL)"]);
    expect(nn.code).toBe(1);
    expect(nn.stderr).toMatch(/NOT NULL.*\(SQLITE_CONSTRAINT/);
    const missing = await run(registry, ["sql", "SELECT * FROM nope"]);
    expect(missing.code).toBe(1);
    expect(missing.stderr).toMatch(/no such table: nope/);
    // 未確定の取引を残したまま終わると、ロールバックして stderr へ通知し 1 で終わる ("OK," は出さない)。
    const openWrite = await run(registry, ["sql", "BEGIN; INSERT INTO e VALUES (2, 'x')"]);
    expect(openWrite.code).toBe(1);
    expect(openWrite.stdout).not.toMatch(/OK,/);
    expect(openWrite.stderr).toMatch(/rolled back/i);
    const openRead = await run(registry, ["sql", "BEGIN; INSERT INTO e VALUES (2, 'x'); SELECT count(*) AS n FROM e"]);
    expect(openRead.code).toBe(1);
    expect(openRead.stdout).not.toMatch(/OK,/);
    expect(openRead.stderr).toMatch(/rolled back/i);
    expect((await run(registry, ["sql", "SELECT count(*) AS n FROM e"])).stdout).toBe("n\n-\n0\n(1 row)\n");
    const none = await run(registry, ["sql", "--file", join(empty, "missing.sql")]);
    expect(none.code).toBe(1);
    const both = await run(registry, ["sql", "--file", join(empty, "q.sql"), "SELECT 1"]);
    expect(both).toMatchObject({ code: 1 });
    expect(both.stderr).toMatch(/not both/);
  });

  it("tables と schema: 表の名前と、表ごとの列と索引を出す", { timeout: 120_000 }, async () => {
    expect((await run(registry, ["sql", "CREATE TABLE s (a TEXT NOT NULL, b INTEGER DEFAULT 7, c, PRIMARY KEY (a, b), UNIQUE (c))"])).code).toBe(0);
    expect((await run(registry, ["sql", "CREATE INDEX s_c_b ON s (c, b)"])).code).toBe(0);
    const tables = await run(registry, ["tables"]);
    expect(tables.code).toBe(0);
    expect(tables.stdout.split("\n").filter(Boolean)).toEqual(expect.arrayContaining(["s", "t"]));
    expect(JSON.parse((await run(registry, ["tables", "--json"])).stdout)).toEqual(expect.arrayContaining(["s", "t"]));

    const schema = await run(registry, ["schema", "s"]);
    expect(schema.code).toBe(0);
    expect(schema.stdout).toBe(
      [
        "table s",
        "cid  name  type     notnull  dflt_value  pk",
        "---  ----  -------  -------  ----------  --",
        "0    a     TEXT     1        NULL        1",
        "1    b     INTEGER  0        7           2",
        "2    c              0        NULL        0",
        "index s_c_b (c, b)",
        "unique index sqlite_autoindex_s_2 (c), from a UNIQUE constraint",
        "unique index sqlite_autoindex_s_1 (a, b), from the PRIMARY KEY",
        "",
      ].join("\n"),
    );
    const json = JSON.parse((await run(registry, ["schema", "--json", "s"])).stdout) as { table: string; columns: { name: string }[]; indexes: { name: string; columns: string[] }[] }[];
    expect(json[0]!.table).toBe("s");
    expect(json[0]!.columns.map((c) => c.name)).toEqual(["a", "b", "c"]);
    expect(json[0]!.indexes.map((i) => [i.name, i.columns])).toEqual([
      ["s_c_b", ["c", "b"]],
      ["sqlite_autoindex_s_2", ["c"]],
      ["sqlite_autoindex_s_1", ["a", "b"]],
    ]);
    // 引数なしは全部の表。
    const all = await run(registry, ["schema"]);
    expect(all.stdout).toMatch(/^table s$/m);
    expect(all.stdout).toMatch(/^table t$/m);
    const nope = await run(registry, ["schema", "nope"]);
    expect(nope.code).toBe(1);
    expect(nope.stderr).toMatch(/no such table: nope/);
  });

  it("backup・backups・delete-backup・restore: バックアップを取り、並べ、消す。使われたデータベースへは戻せない", { timeout: 180_000 }, async () => {
    expect((await run(registry, ["sql", "CREATE TABLE IF NOT EXISTS bk (id INTEGER PRIMARY KEY, v TEXT)"])).code).toBe(0);
    expect((await run(registry, ["sql", "INSERT INTO bk (v) VALUES ('a'), ('b'), ('c')"])).code).toBe(0);
    const taken = await run(registry, ["backup", "cli-1", "--json"]);
    expect(taken.code, taken.stderr).toBe(0);
    const info = JSON.parse(taken.stdout) as { id: string; state: string; rows: number; parts: number };
    expect(info).toMatchObject({ id: "cli-1", state: "complete" });
    expect(info.rows).toBeGreaterThanOrEqual(3);
    // id を省くと、時刻から名前を作る。表で出す。
    const auto = await run(registry, ["backup"]);
    expect(auto.code, auto.stderr).toBe(0);
    expect(auto.stdout).toMatch(/^id\s+state\s+taken\s+rows\s+bytes\s+parts\n-+.*\n\d{8}T\d{9}Z-[0-9a-f]{8}\s+complete\s+\d{4}-/);
    const listed = JSON.parse((await run(registry, ["backups", "--json"])).stdout) as { id: string; state: string }[];
    expect(listed.map((b) => b.state)).toEqual(["complete", "complete"]);
    expect(listed.map((b) => b.id)).toContain("cli-1");

    // このデータベースには表があるので、戻せない。
    const refused = await run(registry, ["restore", "cli-1"]);
    expect(refused.code).toBe(1);
    expect(refused.stderr).toMatch(/never been used/);
    expect((await run(registry, ["restore", "cli-1", "--regions", "0"])).stderr).toMatch(/--regions needs a positive integer/);
    expect((await run(registry, ["restore"])).stderr).toMatch(/restore takes one ID/);

    const deleted = await run(registry, ["delete-backup", "cli-1"]);
    expect(deleted).toMatchObject({ code: 0, stdout: `deleted backup cli-1 (${info.parts} ${info.parts === 1 ? "object" : "objects"})\n` });
    expect((JSON.parse((await run(registry, ["backups", "--json"])).stdout) as unknown[]).length).toBe(1);
    const again = await run(registry, ["backup", "cli-1"]);
    expect(again.code).toBe(1);
    expect(again.stderr).toMatch(/was deleted/);
    expect((await run(registry, ["delete-backup", "nope"])).stderr).toMatch(/no such backup: nope/);
  });
});
