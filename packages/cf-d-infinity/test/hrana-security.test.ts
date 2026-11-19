// Hrana (HTTP pipeline と WebSocket) の入口の安全のテスト。
// 非 object な JSON、Promise チェーンの固着、evalCond の深さ上限、stream_id の検証と重複 open_stream、pipeline の形を確かめる。
import { describe, expect, it } from "vitest";
import { Db } from "../src/client/db";
import { batonSealer, handlePipeline, serveHranaSocket, type PipelineReq } from "../src/client/hrana";
import { BadRequest } from "../src/entry";
import { SimCluster } from "./sim";

type WsSent = Record<string, unknown>;

/** 最小のモック WebSocket。close() が呼ばれても message の発火を続けられるので、chain が固着していないことも確かめられる。 */
function mockSocket() {
  const listeners = new Map<string, ((ev: unknown) => void)[]>();
  const sent: WsSent[] = [];
  const closed: { code?: number; reason?: string }[] = [];
  const ws = {
    addEventListener(type: string, fn: (ev: unknown) => void) {
      const list = listeners.get(type) ?? [];
      list.push(fn);
      listeners.set(type, list);
    },
    send(data: string) {
      sent.push(JSON.parse(data) as WsSent);
    },
    close(code?: number, reason?: string) {
      closed.push({ code, reason });
    },
  };
  const emit = async (type: string, ev: unknown) => {
    for (const fn of listeners.get(type) ?? []) fn(ev);
    // マイクロタスク上の handle() と chain を進める。
    for (let i = 0; i < 10; i++) await Promise.resolve();
  };
  const emitMsg = (data: string) => emit("message", { data });
  return { ws: ws as unknown as WebSocket, sent, closed, emit, emitMsg };
}

const flush = async (n = 20) => {
  for (let i = 0; i < n; i++) await Promise.resolve();
};

describe("Hrana WebSocket security", () => {
  it("closes cleanly on non-object JSON without wedging the processing chain", async () => {
    const c = new SimCluster({ shards: 1 });
    const sock = mockSocket();
    serveHranaSocket(sock.ws, {
      authorize: (jwt) => jwt === "tok",
      open: async () => new Db(c),
    });

    for (const raw of ["null", "123", '"hello"', "true", "[1,2]"]) {
      await sock.emitMsg(raw);
    }
    expect(sock.closed).toHaveLength(5);
    for (const entry of sock.closed) expect(entry.code).toBe(1003);

    // 後続の正当なメッセージが固着せず処理されること。
    await sock.emitMsg(JSON.stringify({ type: "hello", jwt: "tok" }));
    await sock.emitMsg(JSON.stringify({ type: "request", request_id: 1, request: { type: "open_stream", stream_id: 1 } }));
    await sock.emitMsg(JSON.stringify({ type: "request", request_id: 2, request: { type: "execute", stream_id: 1, stmt: { sql: "SELECT 1 AS ok" } } }));
    await flush();

    expect(sock.sent[0]).toEqual({ type: "hello_ok" });
    expect(sock.sent[1]).toEqual({ type: "response_ok", request_id: 1, response: { type: "open_stream" } });
    expect(sock.sent[2]).toMatchObject({ type: "response_ok", request_id: 2, response: { type: "execute" } });
  });

  it("handles non-string hello jwt and malformed request objects without wedging chain", async () => {
    const c = new SimCluster({ shards: 1 });
    const sock = mockSocket();
    serveHranaSocket(sock.ws, {
      // string 前提の authorize でも TypeError で落ちないこと。
      authorize: (jwt) => {
        if (jwt !== null && typeof jwt !== "string") throw new TypeError("jwt must be string or null");
        return jwt === "tok";
      },
      open: async () => new Db(c),
    });

    await sock.emitMsg(JSON.stringify({ type: "hello", jwt: { length: 3 } }));
    expect(sock.sent.at(-1)).toMatchObject({ type: "hello_error", error: { code: "UNAUTHORIZED" } });

    await sock.emitMsg(JSON.stringify({ type: "hello", jwt: "tok" }));
    await sock.emitMsg(JSON.stringify({ type: "request", request_id: 10, request: null }));
    await sock.emitMsg(JSON.stringify({ type: "request", request_id: 11, request: { type: "open_stream", stream_id: 1 } }));
    await flush();

    expect(sock.sent.some((m) => m.type === "response_error" && m.request_id === 10)).toBe(true);
    expect(sock.sent.some((m) => m.type === "response_ok" && m.request_id === 11)).toBe(true);
  });

  it("validates stream_id and rejects duplicate open_stream without leaking locks", async () => {
    const c = new SimCluster({ shards: 2 });
    await new Db(c).ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)");
    await new Db(c).query("INSERT INTO t VALUES (1, 10)");

    const sock = mockSocket();
    serveHranaSocket(sock.ws, {
      authorize: () => true,
      open: async () => new Db(c),
    });

    await sock.emitMsg(JSON.stringify({ type: "hello", jwt: "ok" }));
    // 不正な stream_id はエラーになる。
    for (const badId of ["1", null, 1.5, NaN]) {
      await sock.emitMsg(JSON.stringify({ type: "request", request_id: 100, request: { type: "open_stream", stream_id: badId } }));
      expect(sock.sent.at(-1)).toMatchObject({ type: "response_error", request_id: 100 });
    }

    const waitId = async (id: number) => {
      for (let i = 0; i < 50 && !sock.sent.some((m) => m.request_id === id); i++) await c.sleep(1);
    };

    // ストリーム 1 で書き込み取引を開始し、行ロックを取る。
    await sock.emitMsg(JSON.stringify({ type: "request", request_id: 1, request: { type: "open_stream", stream_id: 1 } }));
    await sock.emitMsg(JSON.stringify({ type: "request", request_id: 2, request: { type: "execute", stream_id: 1, stmt: { sql: "BEGIN IMMEDIATE" } } }));
    await sock.emitMsg(JSON.stringify({ type: "request", request_id: 3, request: { type: "execute", stream_id: 1, stmt: { sql: "SELECT v FROM t WHERE id = 1" } } }));
    await waitId(3);
    expect(sock.sent.find((m) => m.request_id === 3)).toMatchObject({ type: "response_ok" });

    // 同じ stream_id=1 への重複 open_stream はエラーになり、元のストリームを壊さない。
    await sock.emitMsg(JSON.stringify({ type: "request", request_id: 4, request: { type: "open_stream", stream_id: 1 } }));
    await waitId(4);
    expect(sock.sent.find((m) => m.request_id === 4)).toMatchObject({ type: "response_error", request_id: 4 });

    // close_stream で元の取引の行ロックが即座に解放されること。
    await sock.emitMsg(JSON.stringify({ type: "request", request_id: 5, request: { type: "close_stream", stream_id: 1 } }));
    await waitId(5);
    await c.settle();
    expect(sock.sent.find((m) => m.request_id === 5)).toEqual({ type: "response_ok", request_id: 5, response: { type: "close_stream" } });

    const locks = [...c.cores.values()].reduce((n, core) => n + (core as unknown as { locks: Map<string, unknown> }).locks.size, 0);
    expect(locks).toBe(0);
  });
});

describe("Hrana pipeline and evalCond security", () => {
  it("enforces recursion depth limit on batch conditions instead of stack overflow", async () => {
    const c = new SimCluster({ shards: 1 });
    let deep: Record<string, unknown> = { type: "is_autocommit" };
    for (let i = 0; i < 200; i++) deep = { type: "not", cond: deep };

    const res = await handlePipeline(
      {
        baton: null,
        requests: [{
          type: "batch",
          batch: {
            steps: [
              { stmt: { sql: "SELECT 1" } },
              { condition: deep as never, stmt: { sql: "SELECT 2" } },
            ],
          },
        }],
      } as PipelineReq,
      async (token) => new Db(c, { token }),
    );
    expect(res.results[0]).toMatchObject({ type: "error", error: { code: "ARGS_INVALID" } });

    // 通常の深さ (例: 10) は引き続き動作する。
    let okCond: Record<string, unknown> = { type: "ok", step: 0 };
    for (let i = 0; i < 10; i++) okCond = { type: "not", cond: okCond };
    const ok = await handlePipeline(
      {
        baton: null,
        requests: [{
          type: "batch",
          batch: {
            steps: [
              { stmt: { sql: "SELECT 1" } },
              { condition: okCond as never, stmt: { sql: "SELECT 2" } },
            ],
          },
        }],
      } as PipelineReq,
      async (token) => new Db(c, { token }),
    );
    expect(ok.results[0]).toMatchObject({ type: "ok" });
  });

  it("rejects malformed pipeline requests and baton types cleanly", async () => {
    const c = new SimCluster({ shards: 1 });
    const open = async (token: number) => new Db(c, { token });

    for (const badReq of [null, 123, "x", [], {}, { baton: null, requests: "abc" }, { baton: null, requests: { length: 1 } }, { baton: 123, requests: [] }]) {
      await expect(handlePipeline(badReq as PipelineReq, open)).rejects.toBeInstanceOf(BadRequest);
    }

    // 署名部が base64 でない baton でも open() が例外を投げず BATON_INVALID を返す。
    const seal = batonSealer("secret");
    const invalidSig = await handlePipeline(
      { baton: "e30=.!!!!", requests: [{ type: "execute", stmt: { sql: "SELECT 1" } }] },
      open,
      seal,
    );
    expect(invalidSig.results[0]).toMatchObject({ type: "error", error: { code: "BATON_INVALID" } });
  });
});
