// 本物の workerd の上で worker.ts と WebSocket (Hrana) の入口の検証を確かめる。
// /sql, /ddl, /batch, /admin, /v3/pipeline, WebSocket の不正入力を、本物の JSON.parse、WebSocket、RPC の session で見る。
// 乱択の検査 (シミュレータ) は test/entry-fuzz.test.ts。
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
  await build({
    ...workerBundle,
    entryPoints: ["src/worker.ts"],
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
    bindings: { DINF_SHARD_COUNT: "2", DINF_API_TOKEN: TOKEN, DINF_ADMIN_TOKEN: ADMIN },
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

  it("answers the requests before a message that cannot be answered, closes with 1003, and releases the locks at once", async () => {
    expect((await post("/ddl", { sql: "CREATE TABLE es(id INTEGER PRIMARY KEY, v INTEGER)" })).status).toBe(200);
    expect((await post("/sql", { sql: "INSERT INTO es VALUES (1, 10)" })).status).toBe(200);
    const s = await openWs((await mf.ready).toString().replace(/^http/, "ws"));
    s.send({ type: "hello", jwt: TOKEN });
    s.send({ type: "request", request_id: 1, request: { type: "open_stream", stream_id: 1 } });
    s.send({ type: "request", request_id: 2, request: { type: "execute", stream_id: 1, stmt: { sql: "BEGIN IMMEDIATE" } } });
    s.send({ type: "request", request_id: 3, request: { type: "execute", stream_id: 1, stmt: { sql: "SELECT v FROM es WHERE id = 1" } } });
    s.send("null");
    s.send({ type: "request", request_id: 4, request: { type: "execute", stream_id: 1, stmt: { sql: "UPDATE es SET v = 99 WHERE id = 1" } } });
    s.send({ type: "request", request_id: 5, request: { type: "execute", stream_id: 1, stmt: { sql: "COMMIT" } } });
    expect(await s.next()).toEqual({ type: "hello_ok" });
    for (const id of [1, 2, 3]) expect(await s.next()).toMatchObject({ type: "response_ok", request_id: id });
    expect((await s.closed).code).toBe(1003);
    const t0 = Date.now();
    expect((await post("/sql", { sql: "UPDATE es SET v = v + 1 WHERE id = 1" })).status).toBe(200);
    expect(Date.now() - t0).toBeLessThan(3000); // 行ロックが残れば、期限 (5 秒) まで待つ
    expect((await post("/sql", { sql: "SELECT v FROM es" })).json?.rows).toEqual([{ v: 11 }]);
  });

  it("releases the locks of a socket that the client closes in the middle of its requests", async () => {
    expect((await post("/ddl", { sql: "CREATE TABLE IF NOT EXISTS ec(id INTEGER PRIMARY KEY, v INTEGER)" })).status).toBe(200);
    expect((await post("/sql", { sql: "INSERT INTO ec VALUES (1, 10)" })).status).toBe(200);
    for (const wait of [0, 1, 3, 10]) {
      const s = await openWs((await mf.ready).toString().replace(/^http/, "ws"));
      s.send({ type: "hello", jwt: TOKEN });
      s.send({ type: "request", request_id: 1, request: { type: "open_stream", stream_id: 1 } });
      s.send({ type: "request", request_id: 2, request: { type: "sequence", stream_id: 1, sql: "BEGIN IMMEDIATE; SELECT v FROM ec WHERE id = 1; SELECT v FROM ec WHERE id = 1" } });
      await new Promise((r) => setTimeout(r, wait));
      s.ws.close();
      await s.closed;
      const t0 = Date.now();
      expect((await post("/sql", { sql: "UPDATE ec SET v = v + 1 WHERE id = 1" })).status).toBe(200);
      expect(Date.now() - t0, `closed after ${wait} ms`).toBeLessThan(3000);
    }
  });

  it("closes with a code, and records nothing, on binary messages and on messages of unknown shapes", async () => {
    const base = (await mf.ready).toString().replace(/^http/, "ws");
    for (const raw of [new Uint8Array([0xff, 0xfe]), new Uint8Array(0), '{"type":"bogus"}', "", "{", '{"type":"request","request_id":"x"}']) {
      const s = await openWs(base);
      s.ws.send(raw);
      expect((await s.closed).code, String(raw)).toBe(1003);
    }
  });

  it("closes a socket whose hello does not arrive in time with 1008, and no other", async () => {
    const base = (await mf.ready).toString().replace(/^http/, "ws");
    const [silent, greeted] = [await openWs(base), await openWs(base)];
    greeted.send({ type: "hello", jwt: TOKEN });
    expect(await greeted.next()).toEqual({ type: "hello_ok" });
    expect((await silent.closed).code).toBe(1008);
    greeted.send({ type: "request", request_id: 1, request: { type: "open_stream", stream_id: 1 } });
    expect(await greeted.next()).toMatchObject({ type: "response_ok", request_id: 1 });
    greeted.ws.close();
  }, 20_000);

  it("refuses a token that is not a time, deep nesting and unknown paths with a 4xx", async () => {
    for (const token of ["5", -1, 1.5, {}, true]) expect((await post("/sql", { sql: "SELECT 1", token })).status, JSON.stringify(token)).toBe(400);
    expect((await post("/sql", { sql: "SELECT 1", token: null })).status).toBe(200);
    for (const [path, body, token] of [["/sql", "[".repeat(200_000), TOKEN], ["/sql", `{"sql":"SELECT 1","intMode":${"[".repeat(100_000)}${"]".repeat(100_000)}}`, TOKEN], ["/v3/pipeline", `{"baton":null,"requests":${"[".repeat(100_000)}${"]".repeat(100_000)}}`, TOKEN]] as const) {
      const r = await mf.dispatchFetch(`http://x${path}`, { method: "POST", body, headers: { authorization: `Bearer ${token}` } });
      const text = await r.text();
      // 入れ子の深い要求 1 つは、pipeline では、その要求の断りになる。
      expect([200, 400], text.slice(0, 200)).toContain(r.status);
      expect(text).not.toMatch(/Maximum call stack|Cannot read/);
    }
    expect((await post("/admin/nope", {}, ADMIN)).status).toBe(400);
    expect((await post("/nope", {})).status).toBe(404);
  });
});
