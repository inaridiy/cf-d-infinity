// 入口の検査 (test/entry-fuzz.ts) の舞台。本番の入口 (src/worker.ts の handle、src/entrypoint.ts の DinfDatabase) を、そのまま、
// シミュレータのシャードと Meta の上で動かす。入口の部品 (handlePipeline など) だけを呼ぶと、部品のつなぎ目の欠陥が見えないからである。
//
// 実行は seed から決まる。worker.ts が直に使う実物 (Date.now、setTimeout、crypto.subtle、Request と Response の本文の読み) を、どれも
// 仮想の時計か、その場で答える偽物に替える。本物の非同期の入出力が 1 つでも混ざると、仮想の時計の出来事との前後が実行ごとに変わる。
//
// 偽物は、本物の workerd の決まりのうち、入口の誤りを見えなくする所だけを守る。
//   - 自分の側で閉じた WebSocket へ送ると、投げる。相手の Close が届くまで、close の出来事は起きない (相手が返さないこともある)。
//   - 捨てた RPC の session を呼ぶと、投げる。
//   - Service Binding の引数は structured clone を通る。
import { createHmac, timingSafeEqual } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import { Db } from "../src/client/db";
import { systemRuntime } from "../src/runtime";
import type { Value } from "../src/types";
import { SimCluster } from "./sim";

export const TOKEN = "data-token";
export const ADMIN = "admin-token";

/** 検査が見つけたもの。rule は破られた決まりの名前で、件数を数える単位である。 */
export interface Finding {
  rule: string;
  detail: string;
}

/** 試験が vi.mock の後で読み込んだ、入口のモジュール。 */
export interface Entries {
  handle(request: Request, env: never, ctx?: { waitUntil(p: Promise<unknown>): void }): Promise<Response>;
  DinfDatabase: new (ctx: unknown, env: unknown) => object;
  D1Compatible: new (db: Db, opts?: { intMode?: never }) => object;
  connect(binding: unknown, opts?: { intMode?: never }): object;
}

export interface Reply {
  status: number;
  text: string;
  json: unknown;
  /** 101 のときの、クライアントの側の WebSocket。 */
  webSocket?: ClientSocket;
}

class FakeResponse {
  readonly status: number;
  readonly headers: Record<string, string>;
  readonly webSocket?: ClientSocket;
  constructor(readonly body: string | null = null, init: { status?: number; headers?: Record<string, string>; webSocket?: ClientSocket } = {}) {
    this.status = init.status ?? 200;
    this.headers = init.headers ?? {};
    this.webSocket = init.webSocket;
  }
  static json(v: unknown, init?: { status?: number }): FakeResponse {
    return new FakeResponse(JSON.stringify(v), init);
  }
}

type Listener = (ev: unknown) => void;

/** worker の側の WebSocket。 */
export class ServerSocket {
  private listeners = new Map<string, Listener[]>();
  accepted = false;
  closed: { code?: number; reason?: string } | null = null;
  constructor(private peer: ClientSocket) {}
  accept(): void {
    this.accepted = true;
  }
  addEventListener(type: string, fn: Listener): void {
    this.listeners.set(type, [...(this.listeners.get(type) ?? []), fn]);
  }
  emit(type: string, ev: unknown): void {
    for (const fn of this.listeners.get(type) ?? []) fn(ev);
  }
  send(data: unknown): void {
    if (this.closed) throw new TypeError("Can't call WebSocket send() after close().");
    this.peer.received.push(JSON.parse(String(data)) as Record<string, unknown>);
  }
  close(code?: number, reason?: string): void {
    if (this.closed) return;
    this.closed = { code, reason };
    this.peer.onServerClose?.();
  }
}

/** 試験 (クライアント) の側の WebSocket。 */
export class ClientSocket {
  received: Record<string, unknown>[] = [];
  readonly server: ServerSocket = new ServerSocket(this);
  onServerClose: (() => void) | null = null;
  /** クライアントから切った (か、切れた)。 */
  gone = false;
  /** メッセージを届ける。待たない。 */
  send(data: unknown): void {
    this.server.emit("message", { data });
  }
  close(): void {
    if (this.gone) return;
    this.gone = true;
    this.server.emit("close", { code: 1000 });
  }
  /** Close を送らずに切れた。 */
  fail(): void {
    if (this.gone) return;
    this.gone = true;
    this.server.emit("error", { message: "disconnected" });
  }
}

/** 内部の関数の誤りの文面。利用者への答えに混じっていれば、確かめていない形が入口の奥へ届いた。 */
export const INTERNAL = new RegExp(
  [
    "Cannot (read|destructure|convert|mix|set|create|access)", "is not a (function|constructor)", "is not iterable", "is not an object", "(?<!an array with )undefined",
    "Maximum call stack", "Invalid (array|string|typed array|count)", "Wrong API use", "incompatible receiver", "called on (null|non-object)",
    "InvalidCharacter", "correctly encoded", "circular structure", "serialize a BigInt", "Unexpected (token|end)", "JSON at position", "NaN",
    "\\[object ", "\\[native code\\]", "could not be cloned", "out of range", "Symbol", "offset is out", "private member", "session used after dispose",
    "expected instance", "Illegal invocation",
  ].join("|"),
);
const DEFECTS = [TypeError, RangeError, ReferenceError, SyntaxError, URIError];
/** 誤りが、入口の断りでなく、内部の関数の誤りなら、その文面。 */
export function internal(e: unknown): string | null {
  const message = e instanceof Error ? e.message : typeof e === "string" ? e : null;
  if (DEFECTS.some((c) => e instanceof c)) return `${(e as Error).name}: ${message}`;
  return message !== null && INTERNAL.test(message) ? message : null;
}

const INT64 = 2n ** 63n;
const isValue = (v: unknown): v is Value =>
  v === null || typeof v === "string" || typeof v === "number" || v instanceof Uint8Array || (typeof v === "bigint" && v >= -INT64 && v < INT64);
const isRecord = (v: unknown): v is Record<string, unknown> => typeof v === "object" && v !== null && !Array.isArray(v);
/** Db へ渡してよい引数か。名前つきの引数は、ほかの object を prototype に持たない (持てば、渡していない名前が引ける)。 */
const isParams = (p: unknown): boolean => {
  if (Array.isArray(p)) return p.every((v, i) => i in p && isValue(v));
  if (!isRecord(p)) return false;
  const proto: unknown = Object.getPrototypeOf(p);
  return (proto === null || proto === Object.prototype) && Object.values(p).every(isValue);
};

const isTs = (t: unknown) => typeof t === "number" && Number.isSafeInteger(t) && t >= 0;

let runs = 0;
let hmacKey = "";

/** 1 回の実行の舞台。使い終わったら dispose する。 */
export class World {
  readonly c: SimCluster;
  readonly findings: Finding[] = [];
  readonly env: Record<string, unknown>;
  /** console.error に書かれたもの (入口が記録した誤り)。 */
  readonly recorded: string[] = [];
  /** 開いている RPC の session の数。 */
  sessions = 0;
  /** 消されていないタイマー (hello の期限、session の掃除)。 */
  readonly timers = new Set<object>();
  private undo: (() => void)[] = [];
  private background = new Set<Promise<unknown>>();
  private readonly run = ++runs;

  constructor(readonly entries: Entries, readonly seed: number, shards = 2) {
    const ids = Array.from({ length: shards }, (_v, i) => `shard-${i}`);
    this.c = new SimCluster({ seed, stored: { meta: new DatabaseSync(":memory:"), shards: new Map(ids.map((id) => [id, new DatabaseSync(":memory:")])) } });
    this.install();
    this.env = this.makeEnv(shards);
  }

  note(rule: string, detail: string): void {
    this.findings.push({ rule, detail: detail.slice(0, 600) });
  }

  // ---- 実物の差し替え ----

  private patch<T extends object, K extends keyof T>(target: T, key: K, value: T[K]): void {
    const was = Object.getOwnPropertyDescriptor(target, key);
    Object.defineProperty(target, key, { value, configurable: true, writable: true });
    this.undo.push(() => {
      if (was) Object.defineProperty(target, key, was);
      else delete target[key];
    });
  }

  private install(): void {
    const c = this.c;
    const g = globalThis as unknown as Record<string, unknown>;
    // worker.ts の表定義のキャッシュは isolate (ここではプロセス) に 1 つで、2 秒で捨てる。前の実行の表定義を使わないよう、実行ごとに
    // 時刻を大きくずらす。差だけが使われるので、同じ seed の実行は、何番目に流しても同じである。
    const base = this.run * 1e9;
    this.patch(Date, "now", () => base + c.runtime.now());
    this.patch(systemRuntime, "now", () => c.runtime.now());
    this.patch(systemRuntime, "after", (ms: number, fn: () => void) => c.runtime.after(ms, fn));
    this.patch(systemRuntime, "cancel", (h: unknown) => c.runtime.cancel(h));
    this.patch(systemRuntime, "random", () => c.runtime.random());
    this.patch(systemRuntime, "uuid", () => c.runtime.uuid());
    // タイマーは、仮想の時計では動かさない (hello の期限と session の掃除だけで、どちらも実行の結果を変えない)。消し忘れを数える。
    const start = () => {
      const h = {};
      this.timers.add(h);
      return h;
    };
    const stop = (h: unknown) => void this.timers.delete(h as object);
    this.patch(g, "setInterval", start);
    this.patch(g, "clearInterval", stop);
    this.patch(g, "setTimeout", start);
    this.patch(g, "clearTimeout", stop);
    this.patch(g, "Response", FakeResponse);
    this.patch(g, "WebSocketPair", function () {
      const client = new ClientSocket();
      return { 0: client, 1: client.server };
    });
    // crypto.subtle は本物の非同期なので、同じ答えをその場で返すものに替える。
    const hmac = (data: Uint8Array) => createHmac("sha256", hmacKey).update(data).digest();
    this.patch(globalThis.crypto, "subtle" as never, {
      importKey: async (_f: string, raw: Uint8Array) => void (hmacKey = Buffer.from(raw).toString()),
      sign: async (_a: string, _k: unknown, data: Uint8Array) => new Uint8Array(hmac(data)).buffer,
      verify: async (_a: string, _k: unknown, sig: Uint8Array, data: Uint8Array) => {
        const want = hmac(data);
        return sig.byteLength === want.byteLength && timingSafeEqual(want, Buffer.from(sig));
      },
    } as never);
    this.patch(console, "error", (...args: unknown[]) => void this.recorded.push(args.map(String).join(" ")));
    this.watchDb();
    // 誰も受け取らない失敗。1 つの要求の失敗が、接続の鎖を壊したまま残っている。
    const had = process.listeners("unhandledRejection");
    process.removeAllListeners("unhandledRejection");
    process.on("unhandledRejection", (e) => this.note("unhandled-rejection", String((e as Error)?.stack ?? e).slice(0, 300)));
    this.undo.push(() => {
      process.removeAllListeners("unhandledRejection");
      for (const l of had) process.on("unhandledRejection", l as never);
    });
  }

  /** 入口の奥 (Db) へ届く形を見る。入口を通った値だけが届くはずである。 */
  private watchDb(): void {
    const world = this;
    const proto = Db.prototype as unknown as Record<string, (...a: unknown[]) => unknown>;
    const wrap = (name: string, ok: (args: unknown[]) => boolean) => {
      const was = proto[name]!;
      this.patch(proto, name, function (this: unknown, ...args: unknown[]) {
        if (!ok(args)) world.note("unvalidated-shape", `Db.${name}(${args.map(show).join(", ")})`);
        return was.apply(this, args);
      });
    };
    wrap("query", ([sql, params]) => typeof sql === "string" && (params === undefined || isParams(params)));
    wrap("ddl", ([sql]) => typeof sql === "string");
    wrap("observe", ([ts]) => isTs(ts));
    wrap("restore", ([d]) => isRecord(d) && isTs(d.token) && (d.tx === null || isRecord(d.tx)));
    wrap("batch", ([list]) => Array.isArray(list) && list.every((s) => isRecord(s) && typeof s.sql === "string" && (s.params === undefined || isParams(s.params))));
  }

  private makeEnv(shards: number): Record<string, unknown> {
    const c = this.c;
    const world = this;
    const call = (id: string, method: string, req: unknown) => {
      if (method === "exportRows") {
        const q = req as { table: unknown; limit: unknown; skip: unknown; after: unknown };
        const whole = (n: unknown) => typeof n === "number" && Number.isSafeInteger(n) && n >= 0;
        if (typeof q.table !== "string" || !whole(q.limit) || !whole(q.skip) || !(q.after === null || Array.isArray(q.after))) world.note("unvalidated-shape", `shard.exportRows(${show(req)})`);
      }
      return (c.shard(id) as unknown as Record<string, (r: unknown) => Promise<unknown>>)[method]!(req);
    };
    const shard = (id: string) => ({
      call: (method: string, req: unknown) => call(id, method, req),
      session: async () => {
        world.sessions++;
        let open = true;
        return {
          call: async (method: string, req: unknown) => {
            if (!open) throw new Error("session used after dispose");
            return call(id, method, req);
          },
          [Symbol.dispose]() {
            if (open) world.sessions--;
            open = false;
          },
        };
      },
      rowStats: async () => ({ "SELECT t": { calls: 1, rowsWritten: 0, rowsRead: 1 } }),
    });
    const slow: unknown[] = [];
    const meta = {
      catalog: () => c.catalog(),
      catalogAt: (schema: number) => c.catalogAt(schema),
      epochsSince: (after: number) => c.meta.epochsSince(after),
      endMove: (epoch: number) => c.meta.endMove(epoch),
      prepare: (sql: string, _initial: string[], opts: object, basedOn?: number) => c.prepare(sql, opts, basedOn),
      commit: (epoch: number, acks: string[], at?: number) => c.commit(epoch, acks, at),
      abort: (epoch: number, reason: string, wound?: boolean) => c.abort(epoch, reason, wound),
      renew: (epoch: number) => c.renew(epoch),
      startMove: (m: never) => c.startMove(m),
      moves: () => c.moves(),
      allocate: (table: string, n: number, min?: number) => c.allocate(table, n, min),
      batonSecret: async () => "baton-secret",
      recordSlow: async (e: unknown) => void slow.push(e),
      slowQueries: async (limit: unknown) => {
        if (typeof limit !== "number" || !Number.isSafeInteger(limit)) world.note("unvalidated-shape", `meta.slowQueries(${show(limit)})`);
        return [];
      },
    };
    const name = (ns: string, f: (id: string) => unknown) => ({
      getByName: (id: unknown) => {
        // Durable Object の名前になる文字列。
        if (typeof id !== "string" || !/^[A-Za-z0-9_-]{1,80}$/.test(id)) world.note("unvalidated-shape", `${ns}.getByName(${show(id)})`);
        return f(id as string);
      },
    });
    return {
      DINF_SHARD: name("DINF_SHARD", shard), DINF_META: name("DINF_META", () => meta),
      DINF_AUTOSCALER: name("DINF_AUTOSCALER", () => ({ status: async () => ({ events: [] }) })),
      DINF_SHARD_COUNT: String(shards), DINF_API_TOKEN: TOKEN, DINF_ADMIN_TOKEN: ADMIN, DINF_BATON_SECRET: "baton-secret", DINF_SLOW_QUERY_MS: "off",
    };
  }

  // ---- 要求 ----

  private ctx = {
    waitUntil: (p: Promise<unknown>) => {
      this.background.add(p);
      const done = () => void this.background.delete(p);
      p.then(done, done);
    },
  };

  /** 仮想の時計で ms を過ぎても答えない要求は、答えない、とする。 */
  async within<T>(p: Promise<T>, ms = 40_000): Promise<T | "hung"> {
    const until = this.c.runtime.now() + ms;
    let out: { v: T } | { e: unknown } | null = null;
    p.then((v) => (out = { v }), (e: unknown) => (out = { e }));
    // 仮想の時計の出来事が 1 つもないと時計が進まないので、待ちを刻む。
    for (let step = 1; out === null && this.c.runtime.now() < until; step = Math.min(step * 2, 200)) await this.c.sleep(step);
    if (out === null) return "hung";
    if ("e" in out) throw (out as { e: unknown }).e;
    return (out as { v: T }).v;
  }

  /** 本番の HTTP の入口を呼ぶ。5xx と、答えない要求と、投げる入口を見つける。 */
  async http(path: string, body: string, o: { token?: string; headers?: Record<string, string> } = {}): Promise<Reply> {
    const headers: Record<string, string> = { authorization: `Bearer ${o.token ?? TOKEN}`, ...o.headers };
    const request = { url: `http://x${path}`, method: "POST", headers: { get: (k: string) => headers[k.toLowerCase()] ?? null }, text: async () => body };
    let res: unknown;
    try {
      res = await this.within(this.entries.handle(request as never, this.env as never, this.ctx));
    } catch (e) {
      this.note("status-5xx", `${path}: the entry threw ${String(e)} for ${body.slice(0, 200)}`);
      return { status: 500, text: String(e), json: null };
    }
    if (res === "hung") {
      this.note("unanswered", `${path}: no response for ${body.slice(0, 200)}`);
      return { status: 0, text: "", json: null };
    }
    const r = res as FakeResponse;
    if (r.status >= 500) this.note("status-5xx", `${path}: ${r.status} ${r.body?.slice(0, 200)} for ${body.slice(0, 200)}`);
    let json: unknown = null;
    try {
      json = r.body === null ? null : JSON.parse(r.body);
    } catch {
      // 本文が JSON でない答え (401 など)。
    }
    return { status: r.status, text: r.body ?? "", json, webSocket: r.webSocket };
  }

  async connect(): Promise<ClientSocket> {
    const r = await this.http("/", "", { headers: { upgrade: "websocket", "sec-websocket-protocol": "hrana2" } });
    return r.webSocket!;
  }

  /** Service Binding の入口。引数は structured clone を通る。 */
  binding(): Record<string, (...args: unknown[]) => Promise<unknown>> {
    const target = new this.entries.DinfDatabase(this.ctx, this.env) as Record<string, (...a: unknown[]) => unknown>;
    return rpc(target);
  }

  db(): Db {
    return new Db(this.c);
  }

  /** 全シャードの行ロックの数。 */
  locks(): number {
    return [...this.c.cores.values()].reduce((n, core) => n + (core as unknown as { locks: Map<string, unknown> }).locks.size, 0);
  }

  /** 後ろで動いている仕事を待つ。 */
  async settle(): Promise<void> {
    for (let i = 0; i < 20; i++) {
      await this.c.sleep(1);
      await this.c.settle();
      if (this.background.size === 0) return;
    }
  }

  /** RPC の数。行ロックの延長は、要求がなくても送られるので数えない。 */
  rpcs(): number {
    return this.c.net.log.filter((m) => m.method !== "renew").length;
  }

  async dispose(): Promise<void> {
    // 受け取られなかった失敗の知らせは、次の出来事の前に届く。
    await new Promise((r) => setImmediate(r));
    await new Promise((r) => setImmediate(r));
    for (const f of this.undo.reverse()) f();
  }
}

/** RPC の対象。関数の引数は structured clone を通り、返った RpcTarget (取引) も同じ形で呼べる。 */
function rpc(target: Record<string, (...a: unknown[]) => unknown>): Record<string, (...args: unknown[]) => Promise<unknown>> {
  return new Proxy({}, {
    get: (_t, name) => {
      if (name === "then" || name === "toJSON") return undefined;
      return async (...args: unknown[]) => {
        const out = await target[name as string]!(...(structuredClone(args) as unknown[]));
        return out !== null && typeof out === "object" && typeof (out as { commit?: unknown }).commit === "function" ? rpc(out as never) : out;
      };
    },
  }) as never;
}

/** 文面に書く値。 */
export function show(v: unknown): string {
  try {
    return (JSON.stringify(v, (_k, x: unknown) => (typeof x === "bigint" ? `${x}n` : typeof x === "function" ? "function" : x === undefined ? "undefined" : typeof x === "number" && !Number.isFinite(x) ? String(x) : x instanceof Uint8Array ? `<${x.length} bytes>` : x)) ?? String(v)).slice(0, 200);
  } catch (e) {
    return `<${(e as Error).message.slice(0, 40)}>`;
  }
}
