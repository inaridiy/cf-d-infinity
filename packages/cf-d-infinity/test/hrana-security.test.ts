// Hrana (HTTP の pipeline と WebSocket) の入口の、決まった場面 (src/decode/hrana.ts、src/client/hrana.ts)。乱択の検査は
// test/entry-fuzz.test.ts。ここでは、生成器が見つけた場面のうち、形の小さいものを、部品を直に呼んで残す。
import { describe, expect, it } from "vitest";
import { Db } from "../src/client/db";
import { batonSealer, handlePipeline, serveHranaSocket, type PipelineReq, type SocketOptions } from "../src/client/hrana";
import { BadRequest, ENTRY_LIMITS } from "../src/entry";
import { SimCluster } from "./sim";

type WsSent = Record<string, unknown>;

/** 最小のモック WebSocket。本物の workerd と同じく、自分で閉じた後に送ると投げる。 */
function mockSocket() {
  const listeners = new Map<string, ((ev: unknown) => void)[]>();
  const sent: WsSent[] = [];
  const closed: { code?: number; reason?: string }[] = [];
  const ws = {
    addEventListener(type: string, fn: (ev: unknown) => void) {
      listeners.set(type, [...(listeners.get(type) ?? []), fn]);
    },
    send(data: string) {
      if (closed.length > 0) throw new TypeError("Can't call WebSocket send() after close().");
      sent.push(JSON.parse(data) as WsSent);
    },
    close(code?: number, reason?: string) {
      closed.push({ code, reason });
    },
  };
  const emit = (type: string, ev: unknown = {}) => {
    for (const fn of listeners.get(type) ?? []) fn(ev);
  };
  return { ws: ws as unknown as WebSocket, sent, closed, emit, say: (m: unknown) => emit("message", { data: typeof m === "string" ? m : JSON.stringify(m) }) };
}

/** hello を済ませた接続と、記録された誤り。 */
function connect(c: SimCluster, o: Partial<SocketOptions> = {}) {
  const sock = mockSocket();
  const reported: unknown[] = [];
  let ends = 0;
  serveHranaSocket(sock.ws, { authorize: (jwt) => jwt === "tok", open: async () => new Db(c), report: (e) => void reported.push(e), onClose: () => void ends++, ...o });
  const request = (request_id: unknown, request: unknown) => sock.say({ type: "request", request_id, request });
  const answer = async (id: number) => {
    for (let i = 0; i < 200 && !sock.sent.some((m) => m.request_id === id); i++) await c.sleep(1);
    return sock.sent.find((m) => m.request_id === id);
  };
  return { ...sock, reported, request, answer, ends: () => ends };
}
const hello = { type: "hello", jwt: "tok" };
const sql = (text: string) => ({ type: "execute", stream_id: 1, stmt: { sql: text } });
const locks = (c: SimCluster) => [...c.cores.values()].reduce((n, core) => n + (core as unknown as { locks: Map<string, unknown> }).locks.size, 0);

async function lockTable(c: SimCluster) {
  await new Db(c).ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)");
  await new Db(c).query("INSERT INTO t VALUES (1, 10), (2, 20)");
}

describe("a message on a Hrana WebSocket that cannot be answered", () => {
  for (const raw of ["null", "123", '"hello"', "true", "[1,2]", "{", '{"type":"request"}', '{"type":"request","request_id":"1"}', '{"type":"bogus"}']) {
    it(`closes the socket with 1003 after the requests before it are answered, and runs nothing after it: ${raw}`, async () => {
      const c = new SimCluster({ shards: 2 });
      await lockTable(c);
      const s = connect(c);
      s.say(hello);
      s.request(1, { type: "open_stream", stream_id: 1 });
      s.request(2, sql("BEGIN IMMEDIATE"));
      s.request(3, sql("SELECT v FROM t WHERE id = 1"));
      s.say(raw);
      s.request(4, sql("UPDATE t SET v = 11 WHERE id = 1"));
      s.request(5, sql("COMMIT"));
      expect(await s.answer(3)).toMatchObject({ type: "response_ok" });
      await c.sleep(20);
      expect(s.closed).toEqual([{ code: 1003, reason: expect.any(String) }]);
      expect(s.sent.map((m) => m.request_id)).toEqual([undefined, 1, 2, 3]);
      // 相手の Close を待たずに、行ロックを手放す。
      expect(locks(c)).toBe(0);
      expect(s.ends()).toBe(1);
      expect(s.reported).toEqual([]);
      expect((await new Db(c).query("SELECT v FROM t WHERE id = 1")).values).toEqual([[10n]]);
    });
  }

  it("that is too big closes with 1009", async () => {
    const s = connect(new SimCluster({ shards: 1 }));
    s.say("x".repeat(ENTRY_LIMITS.wsMessage + 1));
    for (let i = 0; i < 10; i++) await Promise.resolve();
    expect(s.closed).toEqual([{ code: 1009, reason: "message too big" }]);
  });

  it("with an unknown type but a request_id is answered, and the connection goes on", async () => {
    const c = new SimCluster({ shards: 1 });
    const s = connect(c);
    s.say(hello);
    s.say({ type: "ping", request_id: 7 });
    s.request(8, { type: "open_stream", stream_id: 1 });
    expect(await s.answer(7)).toMatchObject({ type: "response_error", error: { code: "ARGS_INVALID" } });
    expect(await s.answer(8)).toMatchObject({ type: "response_ok" });
    expect(s.closed).toEqual([]);
  });
});

describe("a Hrana WebSocket", () => {
  it("refuses a hello whose jwt is not a string, and serves nothing after it", async () => {
    const c = new SimCluster({ shards: 1 });
    for (const jwt of [{ length: 3 }, 5, [], true, "wrong", undefined]) {
      const s = connect(c);
      s.say({ type: "hello", jwt });
      s.say(hello);
      s.request(1, { type: "open_stream", stream_id: 1 });
      await c.sleep(5);
      expect(s.sent).toEqual([{ type: "hello_error", error: { message: "unauthorized", code: "UNAUTHORIZED" } }]);
      expect(s.closed.map((x) => x.code)).toEqual([4001]);
      expect(s.reported).toEqual([]);
    }
  });

  it("answers a malformed request under its request_id and goes on", async () => {
    const c = new SimCluster({ shards: 2 });
    await lockTable(c);
    const s = connect(c);
    s.say(hello);
    s.request(1, { type: "open_stream", stream_id: 1 });
    const bad: unknown[] = [
      null, 5, "x", [], {}, { type: "bogus" }, { type: "open_stream", stream_id: "1" }, { type: "open_stream", stream_id: null }, { type: "open_stream", stream_id: 1.5 },
      { type: "open_stream", stream_id: 1 }, { type: "execute", stream_id: 1 }, { type: "execute", stream_id: 1, stmt: {} }, { type: "execute", stream_id: 1, stmt: { sql_id: 9 } },
      { type: "execute", stream_id: 9, stmt: { sql: "SELECT 1" } }, { type: "close", stream_id: 1 }, { type: "store_sql", sql_id: "1", sql: "SELECT 1" },
    ];
    bad.forEach((r, i) => s.request(100 + i, r));
    for (const i of bad.keys()) expect(await s.answer(100 + i), JSON.stringify(bad[i])).toMatchObject({ type: "response_error", error: { code: "ARGS_INVALID" } });
    s.request(2, sql("SELECT v FROM t WHERE id = 1"));
    expect(await s.answer(2)).toMatchObject({ type: "response_ok" });
    expect(s.closed).toEqual([]);
  });

  it("keeps the locks of the open stream when a duplicate open_stream is refused, and releases them at close_stream", async () => {
    const c = new SimCluster({ shards: 2 });
    await lockTable(c);
    const s = connect(c);
    s.say(hello);
    s.request(1, { type: "open_stream", stream_id: 1 });
    s.request(2, sql("BEGIN IMMEDIATE"));
    s.request(3, sql("SELECT v FROM t WHERE id = 1"));
    s.request(4, { type: "open_stream", stream_id: 1 });
    expect(await s.answer(4)).toMatchObject({ type: "response_error" });
    expect(locks(c)).toBe(1);
    s.request(5, { type: "close_stream", stream_id: 1 });
    expect(await s.answer(5)).toMatchObject({ type: "response_ok", response: { type: "close_stream" } });
    await c.settle();
    expect(locks(c)).toBe(0);
  });

  for (const how of ["close", "error"]) {
    it(`releases the locks that a request still running at the ${how} event takes after it`, async () => {
      const c = new SimCluster({ shards: 2 });
      await lockTable(c);
      const s = connect(c);
      s.say(hello);
      s.request(1, { type: "open_stream", stream_id: 1 });
      expect(await s.answer(1)).toMatchObject({ type: "response_ok" });
      let late = false;
      c.net.gate = async (m) => {
        if (m.method === "exec" && !late) {
          late = true;
          // 要求がシャードへ届く前に、接続が切れる。
          s.emit(how);
          await c.sleep(50);
        }
      };
      s.request(2, { type: "sequence", stream_id: 1, sql: "BEGIN IMMEDIATE; SELECT v FROM t WHERE id = 1" });
      s.request(3, { type: "open_stream", stream_id: 2 });
      s.request(4, { type: "execute", stream_id: 2, stmt: { sql: "UPDATE t SET v = 0" } });
      await c.sleep(200);
      expect(late).toBe(true);
      expect(locks(c)).toBe(0);
      expect(s.ends()).toBe(1);
      expect((await new Db(c).query("SELECT v FROM t ORDER BY id")).values).toEqual([[10n], [20n]]);
    });
  }

  it("records a failure that should not happen and closes with 1011, instead of leaving the client waiting", async () => {
    const s = connect(new SimCluster({ shards: 1 }), { authorize: () => { throw new TypeError("a defect"); } });
    s.say(hello);
    for (let i = 0; i < 10; i++) await Promise.resolve();
    expect(s.reported).toHaveLength(1);
    expect(s.closed).toEqual([{ code: 1011, reason: "internal error" }]);
    expect(s.ends()).toBe(1);
  });

  it("answers with an error when the response cannot be sent", async () => {
    const c = new SimCluster({ shards: 1 });
    const s = connect(c);
    const send = s.ws.send.bind(s.ws);
    (s.ws as unknown as { send(d: string): void }).send = (d) => {
      if (d.length > 200_000) throw new Error("message too large to send");
      send(d);
    };
    s.say(hello);
    s.request(1, { type: "open_stream", stream_id: 1 });
    s.request(2, sql("SELECT hex(zeroblob(200000)) AS big"));
    expect(await s.answer(2)).toMatchObject({ type: "response_error", error: { message: "message too large to send" } });
    s.request(3, sql("SELECT 1"));
    expect(await s.answer(3)).toMatchObject({ type: "response_ok" });
  });
});

const pipeline = async (c: SimCluster, requests: unknown[], baton: string | null = null) =>
  (await handlePipeline({ baton, requests } as PipelineReq, async (token) => new Db(c, { token }))) as {
    baton: string | null; results: { type: string; error?: { message: string; code: string }; response?: { result: { step_errors: ({ code: string } | null)[]; rows: unknown[][] } } }[];
  };

describe("a Hrana pipeline", () => {
  const nested = (n: number) => {
    let cond: Record<string, unknown> = { type: "is_autocommit" };
    for (let i = 0; i < n; i++) cond = { type: "not", cond };
    return cond;
  };
  const withCond = (condition: unknown) => ({ type: "batch", batch: { steps: [{ stmt: { sql: "INSERT INTO t VALUES (9, 9)" } }, { condition, stmt: { sql: "SELECT 2" } }] } });

  it("refuses a batch with a malformed condition before any step runs", async () => {
    const c = new SimCluster({ shards: 1 });
    await lockTable(c);
    for (const condition of [nested(ENTRY_LIMITS.condDepth + 1), nested(5_000), 5, [], {}, { type: "x" }, { type: "ok" }, { type: "ok", step: -1 }, { type: "not" }, { type: "and", conds: { length: 1 } }]) {
      const r = await pipeline(c, [withCond(condition)]);
      expect(r.results[0]).toMatchObject({ type: "error", error: { code: "ARGS_INVALID" } });
    }
    expect((await new Db(c).query("SELECT count(*) FROM t")).values).toEqual([[2n]]);
    expect((await pipeline(c, [withCond(nested(ENTRY_LIMITS.condDepth))])).results[0]).toMatchObject({ type: "ok" });
  });

  it("refuses a body that is not a pipeline, and a baton that is not a string", async () => {
    const c = new SimCluster({ shards: 1 });
    const open = async (token: number) => new Db(c, { token });
    for (const body of [null, 123, "x", [], {}, { baton: null, requests: "abc" }, { baton: null, requests: { length: 1 } }, { baton: 123, requests: [] }]) {
      await expect(handlePipeline(body, open)).rejects.toMatchObject({ name: "BadRequest", status: 400 });
    }
    await expect(handlePipeline({ baton: null, requests: new Array(ENTRY_LIMITS.statements + 1).fill({}) }, open)).rejects.toMatchObject({ status: 413 });
    expect(new BadRequest(400, "x").code).toBe("ARGS_INVALID");
  });

  it("answers BATON_INVALID for a baton that cannot be read, whether the signature or the payload is wrong", async () => {
    const c = new SimCluster({ shards: 1 });
    const open = async (token: number) => new Db(c, { token });
    const seal = batonSealer("secret");
    const b64 = (s: string) => Buffer.from(s).toString("base64");
    const signed = await Promise.all(["", "!!", b64("{"), b64("null"), b64('{"session":5,"stored":[]}'), b64('{"session":{"token":"x","tx":null},"stored":[]}'), b64('{"session":{"token":1,"tx":null},"stored":[[1]]}')].map((p) => seal.seal(p)));
    for (const baton of ["", "x", ".", "e30=.!!!!", "e30=.AAAA", ...signed]) {
      const r = await handlePipeline({ baton, requests: [{ type: "execute", stmt: { sql: "SELECT 1" } }] }, open, seal);
      expect(r, baton).toEqual({ baton: null, base_url: null, results: [{ type: "error", error: { message: "invalid baton", code: "BATON_INVALID" } }] });
    }
  });

  it("refuses the requests after a close, which no later request could finish", async () => {
    const c = new SimCluster({ shards: 2 });
    await lockTable(c);
    const r = await pipeline(c, [{ type: "close" }, { type: "execute", stmt: { sql: "BEGIN IMMEDIATE" } }, { type: "execute", stmt: { sql: "SELECT v FROM t WHERE id = 1" } }]);
    expect(r.baton).toBe(null);
    expect(r.results.map((x) => x.error?.code)).toEqual([undefined, "STREAM_CLOSED", "STREAM_CLOSED"]);
    expect(locks(c)).toBe(0);
  });

  it("refuses a statement without sql and an sql_id that was not stored, instead of running an empty statement", async () => {
    const c = new SimCluster({ shards: 1 });
    const r = await pipeline(c, [
      { type: "execute", stmt: {} }, { type: "execute", stmt: { sql_id: 1 } }, { type: "sequence" }, { type: "describe", sql_id: 1 },
      { type: "store_sql", sql_id: 1, sql: "SELECT 5" }, { type: "execute", stmt: { sql_id: 1 } }, { type: "close_sql", sql_id: 1 }, { type: "execute", stmt: { sql_id: 1 } },
      { type: "batch", batch: { steps: [{ stmt: { sql_id: 1 } }, { stmt: { sql: "SELECT 1" } }] } },
    ]);
    expect(r.results.map((x) => x.type)).toEqual(["error", "error", "error", "error", "ok", "ok", "ok", "error", "ok"]);
    expect(r.results[8]!.response!.result.step_errors).toEqual([expect.objectContaining({ code: "ARGS_INVALID" }), null]);
  });

  it("binds only the names that were given", async () => {
    const c = new SimCluster({ shards: 1 });
    for (const name of ["toString", "constructor", "length", "__proto__"]) {
      const r = await pipeline(c, [{ type: "execute", stmt: { sql: `SELECT :${name} AS a, :b AS b`, named_args: [{ name: "b", value: { type: "integer", value: "2" } }] } }]);
      expect(r.results[0]!.response!.result.rows).toEqual([[{ type: "null" }, { type: "integer", value: "2" }]]);
    }
    const r = await pipeline(c, [{ type: "execute", stmt: { sql: "SELECT :__proto__ AS a, :length AS b", named_args: [{ name: "__proto__", value: { type: "blob", base64: "QUI=" } }] } }]);
    expect(r.results[0]!.response!.result.rows).toEqual([[{ type: "blob", base64: "QUI=" }, { type: "null" }]]);
  });
});
