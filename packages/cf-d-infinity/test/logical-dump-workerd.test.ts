// `cf-d-infinity dump` と `load` を、本物の workerd (Miniflare) の上で、利用者と同じ道で端から端まで確かめる。
//
// 同じ Worker を 2 つ、別の名前で dev registry に登録する (中身の入った側と、空の側)。コマンドは別のプロセスで起動し、使い捨ての
// Worker から DinfDatabase への Service Binding を registry 越しに張る。ダンプの変換は、コマンドの側 (Node) で lib/dump.js が行う。
// ここでは、束ねた lib/dump.js と bin/cli.js を一時ディレクトリに並べて使う (利用者の node_modules/cf-d-infinity と同じ形)。

import { execFile } from "node:child_process";
import { copyFileSync, createWriteStream, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { build } from "esbuild";
import { Miniflare } from "miniflare";
import { afterAll, beforeAll, describe, expect, it } from "vitest";

const root = new URL("..", import.meta.url).pathname;
const SOURCE = "dinf-dump-source";
const TARGET = "dinf-dump-target";

interface Run {
  readonly code: number | null;
  readonly stdout: string;
  readonly stderr: string;
}

describe("cf-d-infinity dump と load (workerd)", () => {
  let dir: string;
  let registry: string;
  let cli: string;
  const servers: Miniflare[] = [];

  /** コマンドを別のプロセスで動かす (test/cli-v2.test.ts と同じ環境)。 */
  function run(args: string[], input?: string): Promise<Run> {
    const { CLOUDFLARE_DEV_REGISTRY_PATH: _, ...env } = process.env;
    const home = join(registry, ".home");
    return new Promise((resolve) => {
      const child = execFile(
        process.execPath,
        [cli, ...args],
        { cwd: root, env: { ...env, WRANGLER_REGISTRY_PATH: registry, HOME: home, XDG_CONFIG_HOME: home, NO_COLOR: "1" }, timeout: 170_000, maxBuffer: 64 << 20 },
        (error, stdout, stderr) => resolve({ code: error ? ((error as { code?: number }).code ?? 1) : 0, stdout, stderr }),
      );
      child.stdin!.end(input ?? "");
    });
  }
  const ok = async (args: string[], input?: string) => {
    const r = await run(args, input);
    expect(r.code, `${args.join(" ").slice(0, 200)}\n${r.stderr}`).toBe(0);
    return r;
  };
  const rows = async (worker: string, sql: string) => (JSON.parse((await ok(["sql", "--worker", worker, "--json", sql])).stdout) as { rows: Record<string, unknown>[] }).rows;

  beforeAll(async () => {
    dir = mkdtempSync(join(tmpdir(), "dinf-dump-cli-"));
    registry = join(dir, "registry");
    mkdirSync(registry);
    mkdirSync(join(dir, "pkg", "bin"), { recursive: true });
    cli = join(dir, "pkg", "bin", "cli.js");
    copyFileSync(join(root, "bin/cli.js"), cli);
    copyFileSync(join(root, "package.json"), join(dir, "pkg", "package.json"));
    await build({ entryPoints: { dump: join(root, "src/dump/index.ts") }, bundle: true, format: "esm", platform: "node", target: "node20", outdir: join(dir, "pkg", "lib"), logLevel: "silent" });
    const server = (
      await build({ entryPoints: [join(root, "src/worker.ts")], bundle: true, format: "esm", platform: "browser", target: "es2023", external: ["cloudflare:workers"], write: false, logLevel: "silent" })
    ).outputFiles![0]!.text;
    for (const name of [SOURCE, TARGET]) {
      const mf = new Miniflare({
        name,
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
      servers.push(mf);
    }
  }, 120_000);

  afterAll(async () => {
    for (const mf of servers) await mf.dispose();
    rmSync(dir, { recursive: true, force: true });
  });

  const CHECKS = [
    // コマンドの JSON は型を運ばない (INTEGER も REAL も数) ので、型は typeof で、値は文字列にして比べる。
    "SELECT id, typeof(v) AS ty, hex(CAST(v AS TEXT)) AS v, hex(b) AS b, n, twice FROM t ORDER BY id",
    "SELECT rowid AS r, k, length(big) AS len, substr(big, 1, 4) AS head FROM kv ORDER BY k",
    "SELECT rowid AS r, body FROM docs ORDER BY rowid",
    "SELECT rowid AS r FROM docs WHERE docs MATCH 'gamma' ORDER BY rowid",
    "SELECT * FROM evens ORDER BY id",
    "SELECT count(*) AS n FROM log",
    "SELECT type, name, tbl_name, sql FROM sqlite_master WHERE name NOT LIKE 'docs_%' AND name NOT LIKE 'sqlite_%' ORDER BY name",
    "PRAGMA user_version",
  ];

  it("dump: バックアップを取って SQL にし、sqlite3 と同じ SQLite がそのまま読む。load: 空のデータベースに流すと、同じ中身になる", { timeout: 300_000 }, async () => {
    for (const sql of [
      "CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, v, b BLOB, n INT, twice AS (n * 2))",
      "CREATE TABLE kv (k TEXT PRIMARY KEY, big TEXT)",
      "CREATE INDEX t_n ON t (n)",
      "CREATE VIRTUAL TABLE docs USING fts5(body)",
      "CREATE VIEW evens AS SELECT id, twice FROM t WHERE n % 2 = 0",
      "CREATE TABLE log (id INTEGER PRIMARY KEY, what TEXT)",
      "CREATE TRIGGER t_ai AFTER INSERT ON t BEGIN INSERT INTO log (what) VALUES ('t ' || new.id); END",
      "INSERT INTO t (v, b, n) VALUES (1, x'00ff', 1), (1.0, x'', 2), ('it''s; a\nline', NULL, 3), ('nul' || char(0) || 'x', x'00', 4), (9223372036854775807, NULL, 5), (-9e999, NULL, 6), (0.1, NULL, 7), (1e300, NULL, 8)",
      "DELETE FROM t WHERE id = 8",
      // 行の外に置く値 (64 KiB を超える) と、複数の部品にまたがる値 (1.5 MiB)。
      `INSERT INTO kv VALUES ('small', 'x'), ('toast', '${"é".repeat(40_000)}'), ('huge', '${"0123456789abcdef".repeat(100_000)}')`,
      "INSERT INTO docs (rowid, body) VALUES (1, 'alpha beta'), (20, 'beta gamma'), (3, 'gamma delta')",
      "PRAGMA user_version = 7",
    ])
      await ok(["sql", "--worker", SOURCE], sql); // 大きい文は引数に載らないので、標準入力で渡す

    const file = join(dir, "out.sql");
    const dumped = await ok(["dump", "--worker", SOURCE, "--output", file]);
    // id を省くと、バックアップを取ってから書き、その id を知らせる。
    const id = /took backup (\S+) to dump it/.exec(dumped.stderr)?.[1];
    expect(id, dumped.stderr).toMatch(/^\d{8}T\d{9}Z-[0-9a-f]{8}$/);
    expect(dumped.stderr).toMatch(/dumped backup \S+: 4 tables, 21 rows -> /);
    expect(existsSync(`${file}.partial`)).toBe(false);
    const text = readFileSync(file, "utf8");
    expect(text).toMatch(/^-- cf-d-infinity logical dump of backup /);
    expect(text.endsWith("COMMIT;\n")).toBe(true);
    // 同じバックアップは、id を渡せば何度でも同じ文面になる。標準出力にも書ける。
    const again = await ok(["dump", "--worker", SOURCE, id!]);
    expect(again.stdout).toBe(text);

    // SQLite がそのまま読み、D∞ の答えと同じ値を返す。
    const lite = new DatabaseSync(":memory:", { readBigInts: true });
    try {
      lite.exec(text);
      for (const sql of CHECKS) {
        const want = await rows(SOURCE, sql);
        const got = lite.prepare(sql).all() as Record<string, unknown>[];
        expect(got.map((r) => Object.fromEntries(Object.entries(r).map(([k, v]) => [k, typeof v === "bigint" ? Number(v) : v]))), sql).toEqual(want);
      }
      // AUTOINCREMENT の番号は、消した行 (8) より後から続く。
      const seq = lite.prepare("SELECT seq FROM sqlite_sequence WHERE name = 't'").get() as { seq: bigint };
      expect(seq.seq).toBeGreaterThanOrEqual(8n);
    } finally {
      lite.close();
    }

    // 空のデータベースへ読み込む。
    const loaded = await ok(["load", "--worker", TARGET, file]);
    expect(loaded.stdout).toMatch(/^loaded \d+ statements in \d+ batch(es)? \(not run: 2 transaction control\)\n$/);
    for (const sql of CHECKS) expect(await rows(TARGET, sql), sql).toEqual(await rows(SOURCE, sql));
    // 読み込みの間、トリガは動いていない (log の行は増えていない)。読み込んだ後は動く。次の id は、取った側が配った番号より後。
    const next = JSON.parse((await ok(["sql", "--worker", TARGET, "--json", "INSERT INTO t (v, n) VALUES ('after', 2)"])).stdout) as { lastInsertRowid: number };
    expect(next.lastInsertRowid).toBeGreaterThan(8);
    expect(await rows(TARGET, "SELECT count(*) AS n FROM log")).toEqual([{ n: 9 }]);

    // 2 度目は断る (行が 2 倍にならない)。--force なら流すが、表が既にあるので最初の文で止まり、その文を挙げる。
    const twice = await run(["load", "--worker", TARGET, file]);
    expect(twice.code).toBe(1);
    expect(twice.stderr).toMatch(/already has tables; load into an empty database/);
    const forced = await run(["load", "--worker", TARGET, "--force", file]);
    expect(forced.code).toBe(1);
    expect(forced.stderr).toMatch(/statement 3 \(line 5\) failed: .*already exists.*\n\s+CREATE TABLE t /);
    expect(await rows(TARGET, "SELECT count(*) AS n FROM t")).toEqual([{ n: 8 }]);
  });

  it("load: 途中で切れたファイルは流す前に断り、失敗した文は番号と行を挙げて止まる。dump: 無いバックアップと欠けた部品を断る", { timeout: 180_000 }, async () => {
    const cut = join(dir, "cut.sql");
    writeFileSync(cut, "PRAGMA foreign_keys=OFF;\nBEGIN TRANSACTION;\nCREATE TABLE never (a);\nINSERT INTO never VALUES(1);\n");
    const refused = await run(["load", "--worker", TARGET, "--force", cut]);
    expect(refused.code).toBe(1);
    expect(refused.stderr).toMatch(/does not end with COMMIT/);
    expect(await rows(TARGET, "SELECT count(*) AS n FROM sqlite_master WHERE name = 'never'")).toEqual([{ n: 0 }]);

    // 標準入力からも読む。3 つ目の INSERT が失敗する: 前の文は残り、後の文は流れない。
    const bad = await run(["load", "--worker", TARGET, "--force"], "CREATE TABLE part (a INTEGER PRIMARY KEY, b NOT NULL);\nINSERT INTO part VALUES(1, 'x');\nINSERT INTO part VALUES(2, 'y');\nINSERT INTO part\n  VALUES(3, NULL);\nINSERT INTO part VALUES(4, 'z');\n");
    expect(bad.code).toBe(1);
    expect(bad.stderr).toMatch(/statement 4 \(line 4\) failed: NOT NULL constraint failed: part\.b.*\n\s+INSERT INTO part VALUES\(3, NULL\);/);
    expect(await rows(TARGET, "SELECT a FROM part ORDER BY a")).toEqual([{ a: 1 }, { a: 2 }]);

    const none = await run(["dump", "--worker", SOURCE, "no-such-backup"]);
    expect(none.code).toBe(1);
    expect(none.stderr).toMatch(/no such backup: no-such-backup/);
    expect(none.stdout).toBe("");
  });

  // 測定。既定では走らない。`DUMP_MEASURE_WORKERD=10 npx vitest run test/logical-dump-workerd.test.ts -t 測定` (MB。1 つずつ流す)。
  // 行は 1 kB ほど。時間は、コマンドのプロセスを起こしてから終わるまで (使い捨ての Worker の起動を含む)。メモリは、コマンドの
  // プロセス (Node) の常駐の山 (/usr/bin/time の %M)。workerd の側のメモリは含まない。
  it.skipIf(!process.env.DUMP_MEASURE_WORKERD)("測定: workerd の上で、書き出す時間と読み込む時間", { timeout: 7_200_000 }, async () => {
    const size = Number(process.env.DUMP_MEASURE_WORKERD);
    const count = Math.ceil((size << 20) / 1000);
    const seed = join(dir, "seed.sql");
    const out = createWriteStream(seed);
    out.write("CREATE TABLE bulk (id INTEGER PRIMARY KEY, a INTEGER, r REAL, pad TEXT);\n");
    for (let i = 1; i <= count; i++)
      if (!out.write(`INSERT INTO bulk VALUES(${i},${i % 97},${i / 7},'${String.fromCharCode(97 + (i % 26)).repeat(930)}');\n`)) await new Promise<void>((resolve) => out.once("drain", () => resolve()));
    out.write("CREATE INDEX bulk_a ON bulk (a);\n");
    await new Promise<void>((resolve) => out.end(() => resolve()));
    /** コマンドを流して、所要時間 (秒) と、プロセスの常駐メモリの山 (MB) を取る。 */
    const timed = async (args: string[], nodeOptions = "") => {
      const { CLOUDFLARE_DEV_REGISTRY_PATH: _, ...env } = process.env;
      const home = join(registry, ".home");
      const started = performance.now();
      const r = await new Promise<Run>((resolve) =>
        execFile("/usr/bin/time", ["-f", "MAXRSS %M", process.execPath, cli, ...args], { cwd: root, env: { ...env, WRANGLER_REGISTRY_PATH: registry, HOME: home, XDG_CONFIG_HOME: home, NO_COLOR: "1", NODE_OPTIONS: nodeOptions }, timeout: 7_000_000, maxBuffer: 64 << 20 }, (error, stdout, stderr) =>
          resolve({ code: error ? ((error as { code?: number }).code ?? 1) : 0, stdout, stderr }),
        ).stdin!.end(),
      );
      expect(r.code, r.stderr.slice(-2000)).toBe(0);
      return { wallSeconds: +((performance.now() - started) / 1000).toFixed(1), rssMB: Math.round(Number(/MAXRSS (\d+)/.exec(r.stderr)![1]) / 1024), stdout: r.stdout };
    };
    const file = join(dir, "measure.sql");
    const seeded = await timed(["load", "--worker", SOURCE, "--json", seed]);
    const backup = await timed(["backup", "--worker", SOURCE, "m1", "--json"]);
    const dumped = await timed(["dump", "--worker", SOURCE, "m1", "--output", file]);
    // ヒープに上限を付けて、もう 1 度。上限なしの山は、まだ回収していないごみを含む。コマンドは、手元の実行環境 (miniflare) を読み込む
    // だけで 56 MB ほどのヒープを使う。その上に、書き出しは部品 1 つ分、読み込みは束 1 つ分を持つ。
    const capped = "--max-old-space-size=112";
    const dumpedCapped = await timed(["dump", "--worker", SOURCE, "m1", "--output", `${file}.2`], capped);
    expect(readFileSync(`${file}.2`).equals(readFileSync(file))).toBe(true);
    const loaded = await timed(["load", "--worker", TARGET, "--json", file], capped);
    expect(await rows(TARGET, "SELECT count(*) AS n, sum(a) AS a FROM bulk")).toEqual(await rows(SOURCE, "SELECT count(*) AS n, sum(a) AS a FROM bulk"));
    const lite = new DatabaseSync(":memory:");
    const liteStart = performance.now();
    lite.exec(readFileSync(file, "utf8"));
    const sqliteSeconds = +((performance.now() - liteStart) / 1000).toFixed(1);
    expect((lite.prepare("SELECT count(*) AS n FROM bulk").get() as { n: number }).n).toBe(count);
    lite.close();
    const strip = ({ wallSeconds, rssMB }: { wallSeconds: number; rssMB: number }) => ({ wallSeconds, rssMB });
    console.log(
      "MEASURE-DUMP-WORKERD " +
        JSON.stringify({ size, rows: count, seedFileMB: +(statSync(seed).size / 2 ** 20).toFixed(1), dumpFileMB: +(statSync(file).size / 2 ** 20).toFixed(1), parts: (JSON.parse(backup.stdout) as { parts: number }).parts, seedLoad: { ...strip(seeded), ...(JSON.parse(seeded.stdout) as object) }, backup: strip(backup), dump: strip(dumped), dumpWith112MBHeap: strip(dumpedCapped), loadWith112MBHeap: { ...strip(loaded), ...(JSON.parse(loaded.stdout) as object) }, sqliteSeconds }),
    );
  });

  it("help は dump と load を載せる", async () => {
    const help = await ok(["--help"]);
    for (const word of ["dump [ID]", "load [FILE]", "--output", "--exact-reals", "--force"]) expect(help.stdout).toContain(word);
  });
});
