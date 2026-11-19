// 本物の workerd の上で worker.ts と WebSocket (Hrana) の入口の検証を確かめる。
// /sql, /ddl, /batch, /admin/ddl, /admin/slow, /v3/pipeline, WebSocket の不正入力と slowSink のクラスタ名を見る。
import { readFileSync } from "node:fs";
import { build } from "esbuild";
import { Miniflare } from "miniflare";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
// @ts-expect-error -- JavaScript のモジュール
import { workerBundle } from "../scripts/esbuild-options.mjs";

const BUNDLE = "dist/worker.entry-security.js";
const TOKEN = "test";
const ADMIN = "admin-test";

let mf: Miniflare;

const post = async (path: string, body: unknown, token = TOKEN) => {
  const r = await mf.dispatchFetch(`http://x${path}`, {
    method: "POST",
    body: JSON.stringify(body),
    headers: { authorization: `Bearer ${token}` },
  });
  return { status: r.status, json: (await r.json().catch(() => null)) as Record<string, unknown> | null };
};

/** WebSocket を開き、JSON メッセージのやり取りを行う小さな助け。 */
async function openWs(url: string) {
  const ws = new WebSocket(url, "hrana2");
  const inbox: Record<string, unknown>[] = [];
  let waiter: ((m: Record<string, unknown>) => void) | null = null;
  const closed = new Promise<{ code: number; reason: string }>((resolve) => {
    ws.addEventListener("close", (ev) => resolve({ code: ev.code, reason: ev.reason }));
  });
  ws.addEventListener("message", (ev) => {
    const msg = JSON.parse(String(ev.data)) as Record<string, unknown>;
    if (waiter) {
      const w = waiter;
      waiter = null;
      w(msg);
    } else inbox.push(msg);
  });
  await new Promise<void>((resolve, reject) => {
    ws.addEventListener("open", () => resolve());
    ws.addEventListener("error", () => reject(new Error("ws error")));
  });
  const next = () =>
    inbox.length > 0
      ? Promise.resolve(inbox.shift()!)
      : new Promise<Record<string, unknown>>((resolve) => {
          waiter = resolve;
        });
  const send = (m: unknown) => ws.send(typeof m === "string" ? m : JSON.stringify(m));
  return { ws, send, next, closed };
}

beforeAll(async () => {
  // 本番の worker.ts をそのまま束ねつつ、slowSink のクラスタ名を確認する経路だけ足す。
  await build({
    ...workerBundle,
    stdin: {
      contents: `
        import worker, { DinfAutoscaler, DinfMeta, DinfShard, dbFor, slowQueries } from "./src/worker";
        export { DinfAutoscaler, DinfMeta, DinfShard };
        export default {
          async fetch(request, env, ctx) {
            const url = new URL(request.url);
            if (url.pathname === "/__test/slow-custom") {
              const db = await dbFor(env, 0, (p) => ctx.waitUntil(p), "custom");
              await db.query("SELECT 1 AS n");
              return Response.json({ custom: await slowQueries(env, 10, "custom"), shard: await slowQueries(env, 10, "shard") });
            }
            return worker.fetch(request, env, ctx);
          },
          scheduled: worker.scheduled,
        };
      `,
      resolveDir: process.cwd(),
      loader: "ts",
    },
    outfile: BUNDLE,
    logLevel: "error",
    external: ["cloudflare:workers", "*.wasm"],
  });

  mf = new Miniflare({
    modules: [
      { type: "ESModule", path: "dist/worker.js", contents: readFileSync(BUNDLE, "utf8") },
      { type: "CompiledWasm", path: "dist/sql-wasm.wasm", contents: readFileSync("src/sql-wasm.wasm") },
    ],
    compatibilityDate: "2026-07-01",
    bindings: { DINF_SHARD_COUNT: "2", DINF_API_TOKEN: TOKEN, DINF_ADMIN_TOKEN: ADMIN, DINF_SLOW_QUERY_MS: "0" },
    durableObjects: {
      DINF_SHARD: { className: "DinfShard", useSQLite: true },
      DINF_META: { className: "DinfMeta", useSQLite: true },
      DINF_AUTOSCALER: { className: "DinfAutoscaler", useSQLite: true },
    },
  });
  await mf.ready;
}, 60000);

afterAll(async () => {
  await mf?.dispose();
});

describe("worker entrypoint input validation on workerd", () => {
  it("returns clean 400 errors instead of TypeError when sql or body is missing or non-string on /sql, /ddl, /batch, /admin/ddl", async () => {
    for (const path of ["/sql", "/ddl"]) {
      for (const body of [{}, { sql: 123 }, { sql: null }, null, [], "SELECT 1"]) {
        const r = await post(path, body);
        expect(r.status, `${path} ${JSON.stringify(body)}`).toBe(400);
        expect(String(r.json?.error ?? "")).not.toMatch(/Cannot read|is not a function|undefined/);
      }
    }

    for (const body of [{}, { statements: "abc" }, { statements: { length: 1 } }, { statements: [null] }, { statements: [{ sql: 123 }] }, null]) {
      const r = await post("/batch", body);
      expect(r.status, `/batch ${JSON.stringify(body)}`).toBe(400);
      expect(String(r.json?.error ?? "")).not.toMatch(/Cannot read|is not iterable|undefined/);
    }

    for (const body of [{}, { sql: 123 }, { sql: null }, null, []]) {
      const r = await post("/admin/ddl", body, ADMIN);
      expect(r.status, `/admin/ddl ${JSON.stringify(body)}`).toBe(400);
      expect(String(r.json?.error ?? "")).not.toMatch(/Cannot read|undefined/);
    }
  });

  it("validates /admin/slow limit as a finite number", async () => {
    for (const limit of ["abc", null, {}, [], true]) {
      const r = await post("/admin/slow", { limit }, ADMIN);
      expect(r.status, `limit=${JSON.stringify(limit)}`).toBe(400);
      expect(String(r.json?.error ?? "")).toMatch(/finite number/);
    }
    expect((await post("/admin/slow", { limit: 5 }, ADMIN)).status).toBe(200);
    expect((await post("/admin/slow", {}, ADMIN)).status).toBe(200);
  });

  it("validates /v3/pipeline requests array and evalCond depth", async () => {
    for (const body of [null, [], "x", {}, { baton: null, requests: "abc" }, { baton: null, requests: { length: 1 } }, { baton: 123, requests: [] }]) {
      const r = await post("/v3/pipeline", body);
      expect(r.status, `/v3/pipeline ${JSON.stringify(body)}`).toBe(400);
    }

    let deep: Record<string, unknown> = { type: "is_autocommit" };
    for (let i = 0; i < 200; i++) deep = { type: "not", cond: deep };
    const r = await post("/v3/pipeline", {
      baton: null,
      requests: [{ type: "batch", batch: { steps: [{ stmt: { sql: "SELECT 1" } }, { condition: deep, stmt: { sql: "SELECT 2" } }] } }],
    });
    expect(r.status).toBe(200);
    expect((r.json?.results as { type: string; error?: { code: string } }[])[0]).toMatchObject({
      type: "error",
      error: { code: "ARGS_INVALID" },
    });
  });

  it("handles malformed WebSocket messages and duplicate open_stream cleanly on real workerd", async () => {
    const wsBase = (await mf.ready).toString().replace(/^http/, "ws");

    // 非 object な JSON ("null") は 1003 で閉じて終わる。
    const s1 = await openWs(wsBase);
    s1.send("null");
    expect((await s1.closed).code).toBe(1003);

    // 不正な request / 重複 open_stream / 深い condition の後も同じ接続で次の要求が通る。
    const s2 = await openWs(wsBase);
    s2.send({ type: "hello", jwt: TOKEN });
    expect(await s2.next()).toEqual({ type: "hello_ok" });

    s2.send({ type: "request", request_id: 1, request: null });
    expect(await s2.next()).toMatchObject({ type: "response_error", request_id: 1 });

    s2.send({ type: "request", request_id: 2, request: { type: "open_stream", stream_id: 1 } });
    expect(await s2.next()).toEqual({ type: "response_ok", request_id: 2, response: { type: "open_stream" } });

    s2.send({ type: "request", request_id: 3, request: { type: "open_stream", stream_id: 1 } });
    expect(await s2.next()).toMatchObject({ type: "response_error", request_id: 3 });

    s2.send({ type: "request", request_id: 4, request: { type: "execute", stream_id: 1, stmt: { sql: "SELECT 42 AS n" } } });
    expect(await s2.next()).toMatchObject({
      type: "response_ok",
      request_id: 4,
      response: { type: "execute", result: { rows: [[{ type: "integer", value: "42" }]] } },
    });
    s2.ws.close();
    await s2.closed;
  });

  it("records slow queries under the configured cluster name instead of hardcoded 'shard'", async () => {
    const r = await mf.dispatchFetch("http://x/__test/slow-custom");
    const json = (await r.json()) as { custom: { sql: string }[]; shard: { sql: string }[] };
    // waitUntil の完了を少し待つ。
    let custom = json.custom;
    for (let i = 0; i < 20 && !custom.some((e) => e.sql === "SELECT 1 AS n"); i++) {
      await new Promise((res) => setTimeout(res, 50));
      const check = await post("/admin/slow", { cluster: "custom", limit: 10 }, ADMIN);
      custom = (check.json as unknown as { sql: string }[]) ?? [];
    }
    expect(custom.some((e) => e.sql === "SELECT 1 AS n")).toBe(true);
    const shard = (await post("/admin/slow", { cluster: "shard", limit: 100 }, ADMIN)).json as unknown as { sql: string }[];
    expect(shard.some((e) => e.sql === "SELECT 1 AS n")).toBe(false);
  });
});
