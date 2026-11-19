// DDL の名前の解決 (docs/design-unique-keys.md の「段 1 の続き」) を、手元の workerd (Miniflare) の DO の SQLite で確かめる。
//
// シミュレータでは、Meta とシャードの SQLite は node:sqlite である。本番では、Meta は利用者の文をそのまま自分の DO の SQLite で実行して
// 読み (src/sql/resolve.ts の trialRead)、名前を DO の SQLite に比べさせ (findObject と sameName。`json_each` と `COLLATE NOCASE`)、
// シャードは `main.` を付けたままの文 (CREATE TABLE、シャードの中の CREATE INDEX と DROP INDEX の文面) を実行する。ここでは、`main.` と、
// 定義と違う大文字と小文字の名前の DDL を一回りさせ、行と表定義が SQLite のとおりになることを見る。
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { build } from "esbuild";
import { Miniflare } from "miniflare";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
// @ts-expect-error -- JavaScript のモジュール
import { workerBundle } from "../scripts/esbuild-options.mjs";

let mf: Miniflare;
let outDir: string;
const post = async (path: string, body: unknown) => {
  const r = await mf.dispatchFetch(`http://x${path}`, { method: "POST", body: JSON.stringify(body), headers: { authorization: "Bearer data-token" } });
  return { status: r.status, json: (await r.json().catch(() => null)) as Record<string, unknown> | null };
};
const ddl = async (sql: string) => {
  const r = await post("/ddl", { sql });
  return r.status === 200 ? "ok" : String(r.json?.error ?? r.status);
};
const rows = async (sql: string) => (await post("/sql", { sql, params: [] })).json?.rows;

beforeAll(async () => {
  outDir = mkdtempSync(join(tmpdir(), "dinf-ddl-names-"));
  const out = join(outDir, "worker.js");
  await build({ entryPoints: ["src/worker.ts"], ...workerBundle, outfile: out, external: ["cloudflare:workers", "*.wasm"], logLevel: "error" });
  mf = new Miniflare({
    modules: [
      { type: "ESModule", path: "dist/worker.js", contents: readFileSync(out, "utf8") },
      { type: "CompiledWasm", path: "dist/sql-wasm.wasm", contents: readFileSync("src/sql-wasm.wasm") },
    ],
    compatibilityDate: "2026-07-01",
    bindings: { DINF_SHARD_COUNT: "2", DINF_API_TOKEN: "data-token", DINF_ADMIN_TOKEN: "admin-token" },
    durableObjects: {
      DINF_SHARD: { className: "DinfShard", useSQLite: true },
      DINF_META: { className: "DinfMeta", useSQLite: true },
      DINF_AUTOSCALER: { className: "DinfAutoscaler", useSQLite: true },
    },
  });
}, 120_000);
afterAll(async () => {
  await mf?.dispose();
  if (outDir) rmSync(outDir, { recursive: true, force: true });
});

describe("DDL names on the Durable Object SQLite of local workerd", () => {
  it("creates, indexes, alters and drops through main. and names spelled in another case", async () => {
    // シャードをまたぐ UNIQUE (b) は、Meta の写しとシャードに内部の index の表を作る。
    expect(await ddl("CREATE TABLE main.x (id INTEGER PRIMARY KEY, a INTEGER, b TEXT UNIQUE)")).toBe("ok");
    expect((await post("/sql", { sql: "INSERT INTO x (id, a, b) VALUES (1, 1, 'p'), (2, 2, 'q')", params: [] })).status).toBe(200);
    expect(await ddl('CREATE INDEX "Main".i ON X (A)')).toBe("ok");
    // もうある index。何もしない。
    expect(await ddl("CREATE UNIQUE INDEX IF NOT EXISTS I ON x (a)")).toBe("ok");
    expect(await ddl("CREATE TABLE IF NOT EXISTS [MAIN].[X] (id INTEGER PRIMARY KEY)")).toBe("ok");
    expect(await ddl("ALTER TABLE MAIN.X ADD COLUMN c INTEGER DEFAULT 7")).toBe("ok");
    expect(await rows("SELECT id, a, b, c FROM x ORDER BY id")).toEqual([{ id: 1, a: 1, b: "p", c: 7 }, { id: 2, a: 2, b: "q", c: 7 }]);
    expect(await rows("SELECT type, name, tbl_name FROM sqlite_master WHERE name IN ('x', 'i') ORDER BY name")).toEqual([
      { type: "index", name: "i", tbl_name: "x" }, { type: "table", name: "x", tbl_name: "x" },
    ]);
    // シャードをまたぐ UNIQUE (b) は、`main.` を付けて作った表でも効く。
    expect((await post("/sql", { sql: "INSERT INTO x (id, a, b) VALUES (3, 3, 'p')", params: [] })).status).not.toBe(200);
    expect(await ddl("DROP INDEX main.I")).toBe("ok");
    expect(await ddl("DROP TABLE MAIN.x")).toBe("ok");
    expect(await rows("SELECT count(*) AS n FROM sqlite_master WHERE name IN ('x', 'i')")).toEqual([{ n: 0 }]);
    // 名前を作り直せる (内部の index の表も、表と一緒に消えた)。
    expect(await ddl("CREATE TABLE x (id INTEGER PRIMARY KEY, b TEXT UNIQUE)")).toBe("ok");
    expect((await post("/sql", { sql: "INSERT INTO X (id, b) VALUES (1, 'p')", params: [] })).status).toBe(200);
    expect(await rows("SELECT id, b FROM x")).toEqual([{ id: 1, b: "p" }]);
  }, 60_000);

  it("refuses temp. and unknown schemas as the simulator does", async () => {
    expect(await ddl("CREATE TABLE temp.y (a)")).toMatch(/^unsupported: TEMP tables/);
    expect(await ddl("CREATE VIEW temp.v AS SELECT 1")).toMatch(/^unsupported: TEMP views/);
    expect(await ddl("CREATE TABLE aux.y (a)")).toMatch(/^unknown database aux/);
    expect(await ddl("DROP TABLE IF EXISTS temp.y")).toBe("ok");
    expect(await ddl("DROP TABLE temp.y")).toMatch(/^no such table: temp\.y/);
  }, 60_000);

  it("handles views, RENAME TO and ASCII-only NOCASE on DO SQLite", async () => {
    expect(await ddl("CREATE VIEW main.v AS SELECT id, b FROM X")).toBe("ok");
    expect(await rows("SELECT id, b FROM V ORDER BY id")).toEqual([{ id: 1, b: "p" }]);
    expect(await ddl("DROP VIEW main.V")).toBe("ok");
    expect(await ddl("ALTER TABLE MAIN.X RENAME TO y")).toBe("ok");
    expect(await rows("SELECT id, b FROM Y ORDER BY id")).toEqual([{ id: 1, b: "p" }]);
    expect(await ddl("DROP TABLE Y")).toBe("ok");

    // DO の SQLite の COLLATE NOCASE も ASCII の大文字と小文字だけを畳む。
    expect(await ddl('CREATE TABLE "té" (id INTEGER PRIMARY KEY)')).toBe("ok");
    expect(await ddl('CREATE TABLE IF NOT EXISTS "Té" (id INTEGER PRIMARY KEY)')).toBe("ok");
    expect(await ddl('CREATE TABLE "tÉ" (id INTEGER PRIMARY KEY)')).toMatch(/^unsupported: the name tÉ differs from the table té/);
    expect(await ddl('DROP TABLE "Té"')).toBe("ok");
  }, 60_000);
});
