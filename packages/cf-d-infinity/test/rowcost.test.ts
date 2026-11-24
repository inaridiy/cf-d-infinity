// 1 操作あたりの課金行数を、本物の workerd の DO SQLite で数える。ROWCOST=1 のときだけ動く。
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { Miniflare } from "miniflare";
import { afterAll, beforeAll, describe, expect, it } from "vitest";

let mf: Miniflare;
const post = async (path: string, body: unknown) => {
  const auth = path.startsWith("/admin/") ? "admin-test" : "test";
  const r = await mf.dispatchFetch(`http://x${path}`, { method: "POST", body: JSON.stringify(body), headers: { authorization: `Bearer ${auth}` } });
  const j = (await r.json()) as Record<string, unknown>;
  if (j.error) throw new Error(String(j.error));
  return j;
};
const N = 40;
type Stat = Record<string, { calls: number; rowsWritten: number; rowsRead: number }>;

const SHARDS = 4;

/**
 * 1 操作あたりの課金行数を返す。
 * シャードは HLC の上限を `__meta` に保存する。これは操作の数ではなく時間で決まり、シャードごとに毎秒 1 行までである。
 * 操作あたりの行数に混ぜると、計測が秒の境目を跨ぐかどうかで結果が揺れるので、分けて上限を検査する。
 */
async function measure(name: string, op: (i: number) => Promise<unknown>) {
  await post("/admin/rowstats", {});
  const t0 = Date.now();
  for (let i = 0; i < N; i++) await op(i);
  const seconds = (Date.now() - t0) / 1000;
  const s = (await post("/admin/rowstats", {})) as Stat;
  const clock = Object.entries(s).filter(([k]) => k.endsWith(" __meta")).reduce((a, [, v]) => a + v.rowsWritten, 0);
  const w = (Object.values(s).reduce((a, v) => a + v.rowsWritten, 0) - clock) / N;
  const parts = Object.entries(s).filter(([, v]) => v.rowsWritten > 0).sort((a, b) => b[1].rowsWritten - a[1].rowsWritten)
    .map(([k, v]) => `${k}=${(v.rowsWritten / N).toFixed(2)}`);
  // 読んだ行の数 (課金の対象)。利用者の表を読む文だけを数える (内部の表は名前が `__` で始まる)。
  const userReads = Object.entries(s).filter(([k]) => !/ __/.test(k)).reduce((a, [, v]) => a + v.rowsRead, 0) / N;
  const readParts = Object.entries(s).filter(([k, v]) => v.rowsRead > 0 && !/ __/.test(k)).map(([k, v]) => `${k}=${(v.rowsRead / N).toFixed(2)}`);
  console.log(`ROWCOST ${name}: ${w.toFixed(2)} rows/op + ${clock} clock rows in ${seconds.toFixed(2)} s  [${parts.join(", ")}]  read ${userReads.toFixed(2)} rows/op [${readParts.join(", ")}]`);
  expect(clock, `${name}: clock rows`).toBeLessThanOrEqual(SHARDS * (Math.ceil(seconds) + 1));
  return w;
}

beforeAll(async () => {
  execFileSync("npm", ["run", "-s", "bundle"], { stdio: "inherit" });
  mf = new Miniflare({
    modules: [
      { type: "ESModule", path: "dist/worker.js", contents: readFileSync("dist/worker.js", "utf8") },
      { type: "CompiledWasm", path: "dist/sql-wasm.wasm", contents: readFileSync("src/sql-wasm.wasm") },
    ],
    compatibilityDate: "2026-07-01",
    bindings: { DINF_SHARD_COUNT: String(SHARDS), DINF_API_TOKEN: "test", DINF_ADMIN_TOKEN: "admin-test" },
    durableObjects: {
      DINF_SHARD: { className: "DinfShard", useSQLite: true },
      DINF_META: { className: "DinfMeta", useSQLite: true },
      DINF_AUTOSCALER: { className: "DinfAutoscaler", useSQLite: true },
    },
  });
  await post("/ddl", { sql: "CREATE TABLE b(tenant_id INTEGER NOT NULL, id INTEGER NOT NULL, n INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (tenant_id,id))" });
  await post("/ddl", { sql: "CREATE TABLE u(tenant_id INTEGER NOT NULL, id INTEGER NOT NULL, email TEXT, PRIMARY KEY (tenant_id,id))" });
  await post("/ddl", { sql: "CREATE UNIQUE INDEX u_email ON u(email)" });
  for (let t = 1; t <= 200; t++) await post("/sql", { sql: "INSERT INTO b(tenant_id,id,n) VALUES (?,1,0)", params: [t] });
}, 120000);
afterAll(() => mf?.dispose());

describe.skipIf(!process.env.ROWCOST)("billed rows per operation", () => {
  it("measures", async () => {
    const sql = (s: string, params: unknown[]) => post("/sql", { sql: s, params });
    // 上限は本体の行 (主キーと rowid を持つ表は 2 行) と変更ログの 1 行。
    expect(await measure("insert (autocommit)", (i) => sql("INSERT INTO b(tenant_id,id,n) VALUES (?,2,0)", [i + 1]))).toBeLessThanOrEqual(3);
    expect(await measure("update by pk (autocommit)", (i) => sql("UPDATE b SET n = n + 1 WHERE tenant_id = ? AND id = 1", [(i % 200) + 1]))).toBeLessThanOrEqual(2);
    expect(await measure("read by pk", (i) => sql("SELECT n FROM b WHERE tenant_id = ? AND id = 1", [(i % 200) + 1]))).toBe(0);
    // 読みの課金 (読んだ行の数) は、型つきの読みに包んでも変わらない見込みである (docs/design-values.md の「費用」)。シャードの読みを
    // 包む前と後で同じになることを、ROWCOST の行の read で比べる。
    await measure("read one shard key, ordered", (i) => sql("SELECT id, n FROM b WHERE tenant_id = ? ORDER BY id", [(i % 200) + 1]));
    await measure("read every row (gathered)", () => sql("SELECT tenant_id, id, n FROM b ORDER BY tenant_id, id", []));
    await measure("aggregate over every shard (partial)", () => sql("SELECT count(*) AS c, sum(n) AS s FROM b", []));
    await measure("read by a non-key condition over every shard", () => sql("SELECT tenant_id, id FROM b WHERE n > 0 ORDER BY tenant_id", []));
    expect(await measure("batch: read + update same shard", (i) => post("/batch", { statements: [
      { sql: "SELECT n FROM b WHERE tenant_id = ? AND id = 1", params: [(i % 200) + 1] },
      { sql: "UPDATE b SET n = n + 1 WHERE tenant_id = ? AND id = 1", params: [(i % 200) + 1] }] }))).toBeLessThanOrEqual(3.2);
    await measure("batch: 2 updates, 2 tenants", (i) => post("/batch", { statements: [
      { sql: "UPDATE b SET n = n - 1 WHERE tenant_id = ? AND id = 1", params: [(i % 100) + 1] },
      { sql: "UPDATE b SET n = n + 1 WHERE tenant_id = ? AND id = 1", params: [(i % 100) + 101] }] }));
    // 対話的な取引 (Hrana の baton。BEGIN と UPDATE を 1 つの要求で、COMMIT を次の要求で送る)。1 シャードの確定で、文の下書きの 1 行、
    // 本体の適用の 1 行、変更ログの 1 行である (2026-11-24、手元の workerd。問題 66 の前も同じ)。確定を送り直せる取引 (問題 66 の home の規則) でも、参加者が home なら、行も往復も増やさない。
    const pipe = async (baton: string | null, sqls: string[]) => {
      const r = (await post("/v2/pipeline", { baton, requests: sqls.map((q) => ({ type: "execute", stmt: { sql: q } })) })) as { baton: string | null; results: { type: string; error?: { message: string } }[] };
      const bad = r.results.find((x) => x.type !== "ok");
      if (bad) throw new Error(bad.error?.message ?? "pipeline failed");
      return r.baton;
    };
    expect(await measure("interactive: begin + update, then commit (one shard)", async (i) => {
      const baton = await pipe(null, ["BEGIN", `UPDATE b SET n = n + 1 WHERE tenant_id = ${(i % 200) + 1} AND id = 1`]);
      await pipe(baton, ["COMMIT"]);
    })).toBeLessThanOrEqual(3);
    expect(await measure("interactive: savepoint + read + update, then commit (one shard)", async (i) => {
      const baton = await pipe(null, ["SAVEPOINT s", `SELECT n FROM b WHERE tenant_id = ${(i % 200) + 1} AND id = 1`, `UPDATE b SET n = n + 1 WHERE tenant_id = ${(i % 200) + 1} AND id = 1`]);
      await pipe(baton, ["COMMIT"]);
    })).toBeLessThanOrEqual(3);
    await measure("interactive: begin + 2 updates on 2 tenants, then commit", async (i) => {
      const baton = await pipe(null, ["BEGIN", `UPDATE b SET n = n - 1 WHERE tenant_id = ${(i % 100) + 1} AND id = 1`, `UPDATE b SET n = n + 1 WHERE tenant_id = ${(i % 100) + 101} AND id = 1`]);
      await pipe(baton, ["COMMIT"]);
    });
    await measure("insert with global unique index", (i) => sql("INSERT INTO u(tenant_id,id,email) VALUES (?,1,?)", [i + 1, `u${i}@x`]));
    // 主キーで 1 行に絞れない UPDATE は、RETURNING ではなく trigger で捕捉する。下書きの実行を巻き戻しても、捕捉が書いた行は課金される。
    // 1 行を変える文の捕捉が書くのは、共有の __cap の 1 行と __cap_on の 1 行である (docs/design-values.md の「費用」。段 1 までは、
    // 写しの表 __capv_<表> にも 1 行書いた)。テナント 101 から 140 は、行が 1 つずつである (上の INSERT は 1 から 40 に 2 つ目の行を
    // 足した)。下書きの UPDATE とその中の __cap への INSERT は、どちらも "UPDATE b" に数えられる。下書き 2 行、本体の適用 1 行、
    // __cap_on 1 行、変更ログ 1 行で 5 行になる (段 1 は 6 行。2026-11-14、手元の workerd)。
    const captured = await measure("update one row by shard key, captured by the trigger", (i) =>
      sql("UPDATE b SET n = n + 1 WHERE tenant_id = ? AND n >= 0", [(i % 40) + 101]));
    expect(captured, "rows billed by the trigger capture, the body and the log").toBeLessThanOrEqual(5);
  }, 300000);
});
