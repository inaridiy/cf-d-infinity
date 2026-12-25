// バックアップと復元を、本物の workerd (Miniflare) の上で端から端まで 1 往復させる (I8、Q12)。
//
// 同じ Worker を 2 つ動かす。片方は DINF_DO_NAME_PREFIX="old:"、もう片方は "new:" で、R2 のバケットは同じである。利用者の Worker は
// Service Binding で両方の DinfDatabase を呼ぶ。本番で「元へ戻す」ときの、接頭辞を替えた配置と同じ形になる。
// R2 の条件つき PUT・区切り付きの LIST・まとめての削除は、ここで初めて本物の R2 の実装に当たる。

import { join } from "node:path";
import { build } from "esbuild";
import { Miniflare } from "miniflare";
import { afterAll, beforeAll, describe, expect, it } from "vitest";

const root = new URL("..", import.meta.url).pathname;

const APP = `
const rows = (r) => r.rows.map((row) => row.map((v) => v === null ? null : v.tag === "int" ? Number(v.value) : v.tag === "blob" ? v.value.length : v.value));
async function sql(db, text) {
  const out = await db.execute({ sql: text, args: [] });
  if (!out.ok) throw Object.assign(new Error(out.error.message), { code: out.error.code });
  return rows(out.value);
}
const call = async (promise) => {
  const out = await promise;
  if (!out.ok) throw Object.assign(new Error(out.error.message), { code: out.error.code });
  return out.value;
};
const big = "y".repeat(80000);
const steps = {
  async seed(env) {
    await sql(env.OLD, "CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, n INTEGER, v TEXT, twice INTEGER AS (n * 2))");
    await sql(env.OLD, "CREATE INDEX t_n ON t (n)");
    await sql(env.OLD, "CREATE UNIQUE INDEX t_v ON t (v) WHERE n = 0");
    await sql(env.OLD, "CREATE VIRTUAL TABLE docs USING fts5(body)");
    await sql(env.OLD, "CREATE VIEW evens AS SELECT id, twice FROM t WHERE n % 2 = 0");
    await sql(env.OLD, "CREATE TABLE log (id INTEGER PRIMARY KEY, what TEXT)");
    await sql(env.OLD, "CREATE TRIGGER t_ai AFTER INSERT ON t BEGIN INSERT INTO log (what) VALUES ('t ' || new.id); END");
    for (let i = 0; i < 6; i++)
      await sql(env.OLD, "INSERT INTO t (n, v) VALUES " + Array.from({ length: 50 }, (_, k) => "(" + ((i * 50 + k) % 7) + ", 'row" + (i * 50 + k) + "')").join(", "));
    await sql(env.OLD, "UPDATE t SET v = '" + big + "' WHERE id = 3");
    await sql(env.OLD, "INSERT INTO docs (rowid, body) VALUES (1, 'alpha beta'), (2, 'beta gamma'), (3, 'gamma delta')");
    await sql(env.OLD, "DELETE FROM t WHERE id % 25 = 0");
    return {};
  },
  async split(env) {
    const [region] = await call(env.OLD.regions());
    return call(env.OLD.splitRegion(region.regionId));
  },
  // 測定用: 1 行 1 kB ほどの行を mb メガバイト分入れる。
  async bulk(env, q) {
    await sql(env.OLD, "CREATE TABLE IF NOT EXISTS bulk (id INTEGER PRIMARY KEY, a INTEGER, pad TEXT)");
    const from = Number(q.get("from")), to = Number(q.get("to"));
    for (let at = from; at < to; at += 200)
      await sql(env.OLD, "INSERT INTO bulk VALUES " + Array.from({ length: Math.min(200, to - at) }, (_, i) => "(" + (at + i + 1) + ", " + ((at + i) % 97) + ", '" + "p".repeat(940) + "')").join(", "));
    return {};
  },
  bulkCount: async (env, q) => sql(env[q.get("db")], "SELECT count(*) FROM bulk"),
  backup: (env, q) => call(env.OLD.backup(q.get("id") ?? undefined)),
  backups: (env, q) => call(env[q.get("db") ?? "OLD"].backups()),
  deleteBackup: (env, q) => call(env.OLD.deleteBackup(q.get("id"))),
  restore: (env, q) => call(env.NEW.restore(q.get("id"), { regions: Number(q.get("regions") ?? 1) })),
  write: (env) => sql(env.OLD, "UPDATE t SET n = 100 WHERE id < 10"),
  async read(env, q) {
    const db = env[q.get("db")];
    return {
      t: await sql(db, "SELECT count(*), sum(n), sum(twice), max(id) FROM t"),
      byIndex: await sql(db, "SELECT count(*) FROM t WHERE n = 3"),
      big: await sql(db, "SELECT length(v) FROM t WHERE id = 3"),
      docs: await sql(db, "SELECT rowid FROM docs WHERE docs MATCH 'gamma' ORDER BY rowid"),
      evens: await sql(db, "SELECT count(*) FROM evens"),
      log: await sql(db, "SELECT count(*) FROM log"),
      master: await sql(db, "SELECT name FROM sqlite_master WHERE name NOT LIKE 'docs_%' AND name NOT LIKE 'sqlite_%' ORDER BY name"),
      regions: (await call(db.regions())).length,
    };
  },
  async insert(env, q) {
    const out = await env[q.get("db")].execute({ sql: "INSERT INTO t (n, v) VALUES (1, 'after')", args: [] });
    if (!out.ok) throw new Error(out.error.message);
    return { id: Number(out.value.lastInsertRowid) };
  },
};
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    try {
      return Response.json({ ok: await steps[url.pathname.slice(1)](env, url.searchParams) });
    } catch (e) {
      return Response.json({ error: String(e.message), code: e.code });
    }
  },
};`;

describe("workerd の上のバックアップと復元", () => {
  let mf: Miniflare;
  const step = async (path: string) => {
    const res = await mf.dispatchFetch("http://app/" + path);
    return (await res.json()) as { ok?: any; error?: string; code?: string };
  };

  beforeAll(async () => {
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
    const dinf = (name: string, prefix: string) => ({
      name,
      modules: true,
      script: server,
      compatibilityDate: "2026-07-01",
      bindings: { DINF_DO_NAME_PREFIX: prefix },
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
    mf = new Miniflare({
      workers: [
        {
          name: "app",
          modules: true,
          script: APP,
          compatibilityDate: "2026-07-01",
          serviceBindings: { OLD: { name: "dinf-old", entrypoint: "DinfDatabase" }, NEW: { name: "dinf-new", entrypoint: "DinfDatabase" } },
        },
        dinf("dinf-old", "old:"),
        dinf("dinf-new", "new:"),
      ],
    });
    await mf.ready;
  }, 120_000);
  afterAll(async () => {
    await mf?.dispose();
  });

  it("取って、書いて、別の接頭辞へ戻すと、取った時点の表・索引・FTS5・VIEW・TOAST が読める", { timeout: 240_000 }, async () => {
    expect(await step("seed")).toEqual({ ok: {} });
    expect((await step("split")).ok.left.regionId).toBeTruthy();
    const before = (await step("read?db=OLD")).ok;
    expect(before.t).toEqual([[288, expect.any(Number), expect.any(Number), 299]]);
    expect(before.regions).toBe(2);

    const taken = (await step("backup?id=w1")).ok;
    expect(taken).toMatchObject({ id: "w1", state: "complete", sourcePrefix: "old:" });
    expect(taken.rows).toBeGreaterThan(288);
    // 同じ id の呼び直しは、同じ答えを返す。
    expect((await step("backup?id=w1")).ok).toEqual(taken);
    expect((await step("backups")).ok).toEqual([taken]);
    // 置き場は接頭辞の外にあり、別の接頭辞の Worker からも同じ一覧が見える。
    expect((await step("backups?db=NEW")).ok).toEqual([taken]);
    const bucket = await mf.getR2Bucket("DINF_R2", "dinf-old");
    const keys = (await bucket.list({ prefix: "backups/" })).objects.map((o) => o.key);
    expect(keys).toContain("backups/w1.manifest");
    expect(keys.filter((k) => k.startsWith("backups/w1/")).length).toBe(taken.parts);
    expect((await bucket.list({ prefix: "ns/old/backups/" })).objects).toEqual([]);

    // 取った後の書込は、バックアップに入らない。
    await step("write");
    const restored = (await step("restore?id=w1&regions=3")).ok;
    expect(restored).toMatchObject({ backupId: "w1", rows: taken.rows, pinTs: taken.pinTs });
    const after = (await step("read?db=NEW")).ok;
    expect({ ...after, regions: 0 }).toEqual({ ...before, regions: 0 });
    expect(after.regions).toBe(restored.regions);
    expect(after.big).toEqual([[80000]]);
    expect(after.docs).toEqual([[2], [3]]);
    // 戻した後の書込。AUTOINCREMENT の番号は、消した行の番号も含めて、戻した側が使った番号より後になる。
    expect((await step("insert?db=NEW")).ok.id).toBeGreaterThan(300);
    expect((await step("read?db=NEW")).ok.t[0][0]).toBe(289);
    // 同じ id の復元の呼び直しは、何も変えない。使われたデータベースへは戻せない。
    expect((await step("restore?id=w1")).ok).toMatchObject({ backupId: "w1" });
    expect((await step("read?db=NEW")).ok.t[0][0]).toBe(289);

    // 元のデータベースは、復元の前と同じ (取った後の書込を除く)。
    const old = (await step("read?db=OLD")).ok;
    expect(old.t[0][0]).toBe(288);
    expect(old.t[0][1]).not.toBe(before.t[0][1]);

    // 消すと、消した印だけが残る。id は使えなくなる。
    expect((await step("deleteBackup?id=w1")).ok).toEqual({ deleted: taken.parts, more: false });
    const left = (await bucket.list({ prefix: "backups/" })).objects.map((o) => [o.key, o.size]);
    expect(left).toEqual([["backups/w1.manifest", 0]]);
    expect((await step("backups")).ok).toEqual([]);
    expect((await step("backup?id=w1")).error).toMatch(/was deleted/);
  });

  // 測定。既定では走らない。`BACKUP_MEASURE_WORKERD=10,100 npx vitest run test/backup-restore-workerd.test.ts -t 測定`。
  // 先の試験が戻した先 ("new:") は使われているので、この測定は単独で走らせる。
  it.skipIf(!process.env.BACKUP_MEASURE_WORKERD)("測定: workerd の上で取る時間と戻す時間", { timeout: 3_600_000 }, async () => {
    const [size] = process.env.BACKUP_MEASURE_WORKERD!.split(",").map(Number) as [number];
    const rows = Math.ceil((size * (1 << 20)) / 1000);
    let t = performance.now();
    for (let at = 0; at < rows; at += 10_000) expect(await step(`bulk?from=${at}&to=${Math.min(rows, at + 10_000)}`)).toEqual({ ok: {} });
    const seedMs = performance.now() - t;
    t = performance.now();
    const cold = (await step("backup?id=cold")).ok;
    const coldMs = performance.now() - t;
    t = performance.now();
    const warm = (await step("backup?id=warm")).ok;
    const warmMs = performance.now() - t;
    t = performance.now();
    const restored = await step("restore?id=warm&regions=2");
    const restoreMs = performance.now() - t;
    expect((await step("bulkCount?db=NEW")).ok).toEqual([[rows]]);
    console.log("MEASURE-WORKERD " + JSON.stringify({ size, rows, seedMs: Math.round(seedMs), coldMs: Math.round(coldMs), warmMs: Math.round(warmMs), restoreMs: Math.round(restoreMs), parts: warm.parts, bytes: warm.bytes, coldParts: cold.parts, restored: restored.ok }));
  });
});
