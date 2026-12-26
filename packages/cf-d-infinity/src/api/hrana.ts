// Hrana over HTTP (v2・v3 の JSON)。@libsql/client の HTTP の接続がそのまま話せる。
//
//   GET  /v2, /v3            版の確かめ (200)。/v3-protobuf などは 404 で、クライアントは v2 の JSON に落ちる。
//   POST /v2/pipeline, /v3/pipeline
//
// stream は SqlEngine 1 つ (接続 1 本) で、baton で続く。baton なしで来て close で終わる pipeline (@libsql/client の
// execute と batch) はその場で片付ける。取引を開いたまま返す stream は、後続の要求が同じ場所に届かなければならない。
// Worker の isolate は要求ごとに変わり得るので、置き場所 (HranaStreamHost) を差し替えられるようにしてある。試験は同じ
// isolate のメモリ、本番は baton に名前を埋めた DO (src/cloudflare/session-do.ts) に置く。置き場所が消えた stream は、
// 巻き戻したうえで Hrana の誤り (STREAM_EXPIRED) を返す。

import type { Runtime } from "../runtime";
import type { SqlValue } from "../value";
import type { EngineSession, SessionStep } from "./executor";
import { DinfError, errorCode, type WireResult, type WireStatement } from "./wire";

export type HranaVersion = 2 | 3;

/** pipeline の本文 (要求は解読前の JSON のまま運ぶ。DO へ渡すときもこの形)。 */
export interface PipelineRequestBody {
  readonly baton: string | null;
  readonly requests: readonly unknown[];
}
export interface PipelineResponseBody {
  baton: string | null;
  base_url: string | null;
  results: unknown[];
}

/** stream を持つ場所。pipeline 1 つを処理して応答の本文を返す。 */
export interface HranaStreamHost {
  pipeline(body: PipelineRequestBody, version: HranaVersion): Promise<PipelineResponseBody>;
}

/** pipeline の全体を断る誤り (HTTP の 4xx)。 */
export class HranaHttpError extends DinfError {
  constructor(
    readonly status: number,
    message: string,
    code: string,
  ) {
    super(message, code);
    this.name = "HranaHttpError";
  }
}

/** 本文の全体を断る誤りの code と HTTP の状態。RPC を越えて code だけが届いたときにも使う。 */
export function httpStatusOf(code: string): number {
  switch (code) {
    case "UNAUTHORIZED":
      return 401;
    case "STREAM_EXPIRED":
    case "BATON_INVALID":
    case "HRANA_PROTO_ERROR":
      return 400;
    default:
      return 500;
  }
}

// ---- 値 ----

const INT64_MIN = -(2n ** 63n);
const INT64_MAX = 2n ** 63n - 1n;

function isBase64(s: string): boolean {
  let n = s.length;
  let pad = 0;
  while (pad < 2 && n > 0 && s.charCodeAt(n - 1) === 61) {
    n--;
    pad++;
  }
  for (let i = 0; i < n; i++) {
    const c = s.charCodeAt(i);
    if (!((c >= 65 && c <= 90) || (c >= 97 && c <= 122) || (c >= 48 && c <= 57) || c === 43 || c === 47)) return false;
  }
  if (n % 4 === 1) return false;
  return pad === 0 || (n % 4 !== 0 && (n + pad) % 4 === 0);
}

export function base64ToBytes(s: string): Uint8Array | null {
  if (!isBase64(s)) return null;
  const bin = atob(s.padEnd(Math.ceil(s.length / 4) * 4, "="));
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

export function bytesToBase64(b: Uint8Array): string {
  let bin = "";
  for (let i = 0; i < b.length; i += 0x8000) bin += String.fromCharCode(...b.subarray(i, i + 0x8000));
  return btoa(bin);
}

const proto = (message: string) => new HranaHttpError(400, message, "HRANA_PROTO_ERROR");
const isObject = (v: unknown): v is Record<string, unknown> => typeof v === "object" && v !== null && !Array.isArray(v);
const field = (o: Record<string, unknown>, k: string): unknown => (Object.prototype.hasOwnProperty.call(o, k) ? o[k] : undefined);

/** Hrana の値を SqlValue にする。型の印と中身が合わなければ断る (sqld も本文を読めずに断る)。 */
export function hranaToSql(v: unknown, label: string): SqlValue {
  if (!isObject(v)) throw proto(`argument ${label} is not a Hrana value`);
  const type = field(v, "type");
  const value = field(v, "value");
  switch (type) {
    case "null":
      return null;
    case "integer": {
      if (typeof value !== "string" || !/^-?[0-9]+$/.test(value))
        throw proto(`argument ${label} is an integer whose "value" is not a string of decimal digits`);
      const digits = value.replace(/^-?0*(?=[0-9])/, "");
      const big = digits.length > 19 ? INT64_MAX + 1n : BigInt(value);
      if (big < INT64_MIN || big > INT64_MAX) throw proto(`argument ${label}: the integer does not fit in 64 bits`);
      return { tag: "int", value: big };
    }
    case "float":
      if (typeof value !== "number") throw proto(`argument ${label} is a float whose "value" is not a number`);
      return Number.isNaN(value) ? null : { tag: "real", value };
    case "text":
      if (typeof value !== "string") throw proto(`argument ${label} is a text whose "value" is not a string`);
      return { tag: "text", value };
    case "blob": {
      const b64 = field(v, "base64");
      const bytes = typeof b64 === "string" ? base64ToBytes(b64) : null;
      if (!bytes) throw proto(`argument ${label} is a blob whose "base64" is not base64`);
      return { tag: "blob", value: bytes };
    }
  }
  throw proto(`argument ${label} has an unknown type`);
}

export function sqlToHrana(v: SqlValue): Record<string, unknown> {
  if (v === null) return { type: "null" };
  switch (v.tag) {
    case "int":
      return { type: "integer", value: String(v.value) };
    case "real":
      return { type: "float", value: v.value };
    case "text":
      return { type: "text", value: v.value };
    case "blob":
      return { type: "blob", base64: bytesToBase64(v.value) };
  }
}

/**
 * 応答の JSON。JSON.stringify は -0 を 0 に、±Infinity を null にするが、REAL の値はどちらも持ち得る。-0 は "-0.0"、
 * ±Infinity は "±1e999" (JSON.parse が ±Infinity に読む数の表記) で書く。
 */
export function writeJson(v: unknown): string {
  if (v === null || v === undefined) return "null";
  switch (typeof v) {
    case "number":
      if (Object.is(v, -0)) return "-0.0";
      if (v === Infinity) return "1e999";
      if (v === -Infinity) return "-1e999";
      return Number.isNaN(v) ? "null" : JSON.stringify(v);
    case "string":
    case "boolean":
      return JSON.stringify(v);
    case "bigint":
      return JSON.stringify(String(v));
    case "object":
      if (Array.isArray(v)) return "[" + v.map(writeJson).join(",") + "]";
      return (
        "{" +
        Object.entries(v as Record<string, unknown>)
          .filter(([, x]) => x !== undefined)
          .map(([k, x]) => JSON.stringify(k) + ":" + writeJson(x))
          .join(",") +
        "}"
      );
  }
  return "null";
}

// ---- 要求 ----

type Cond =
  | { type: "ok" | "error"; step: number }
  | { type: "not"; cond: Cond }
  | { type: "and" | "or"; conds: Cond[] }
  | { type: "is_autocommit" };

const MAX_COND_DEPTH = 64;
const MAX_STORED_SQL = 1024;

function wholeNumber(v: unknown, what: string): number {
  if (typeof v !== "number" || !Number.isSafeInteger(v) || v < 0) throw proto(`${what} must be a non-negative integer`);
  return v;
}

function decodeCond(v: unknown, version: HranaVersion, depth = 0): Cond {
  if (depth > MAX_COND_DEPTH) throw proto("a batch condition is nested too deep");
  if (!isObject(v)) throw proto("a batch condition must be an object");
  const type = field(v, "type");
  switch (type) {
    case "ok":
    case "error":
      return { type, step: wholeNumber(field(v, "step"), "a condition's step") };
    case "not":
      return { type, cond: decodeCond(field(v, "cond"), version, depth + 1) };
    case "and":
    case "or": {
      const conds = field(v, "conds");
      if (!Array.isArray(conds)) throw proto("a condition's conds must be an array");
      return { type, conds: conds.map((c) => decodeCond(c, version, depth + 1)) };
    }
    case "is_autocommit":
      if (version < 3) throw proto("is_autocommit conditions need Hrana 3");
      return { type };
  }
  throw proto(`unknown batch condition type: ${String(type)}`);
}

function condSteps(c: Cond, out: number[] = []): number[] {
  if (c.type === "ok" || c.type === "error") out.push(c.step);
  else if (c.type === "not") condSteps(c.cond, out);
  else if (c.type === "and" || c.type === "or") for (const x of c.conds) condSteps(x, out);
  return out;
}

/** 1 つの stream (接続 1 本と、その上に保存した文)。 */
interface Stream {
  readonly id: string;
  readonly session: EngineSession;
  readonly sqls: Map<number, string>;
  seq: number;
  busy: boolean;
  timer: unknown;
}

function stmtResult(r: WireResult, wantRows: boolean, version: HranaVersion) {
  return {
    cols: r.columns.map((name) => ({ name, decltype: null })),
    rows: wantRows ? r.rows.map((row) => row.map(sqlToHrana)) : [],
    affected_row_count: r.changes,
    last_insert_rowid: r.lastInsertRowid === null ? null : String(r.lastInsertRowid),
    ...(version >= 3 ? { rows_read: r.rows.length, rows_written: r.changes, query_duration_ms: r.durationMs } : {}),
  };
}

function hranaError(e: unknown) {
  const message = e instanceof Error ? e.message : String(e);
  return { message, code: errorCode(e) };
}

/** 1 つの stream の上で要求を 1 つずつ処理する。 */
class StreamWorker {
  closed = false;
  constructor(
    private readonly stream: Stream,
    private readonly version: HranaVersion,
  ) {}

  private sqlOf(o: Record<string, unknown>): string {
    const sql = field(o, "sql");
    const id = field(o, "sql_id");
    if (typeof sql === "string") return sql;
    if (sql !== undefined && sql !== null) throw proto(`"sql" must be a string`);
    if (id !== undefined && id !== null) {
      const stored = this.stream.sqls.get(wholeNumber(id, "sql_id"));
      if (stored === undefined) throw new DinfError(`SQL text ${String(id)} is not stored on this stream`, "SQL_NOT_FOUND");
      return stored;
    }
    throw proto(`a statement needs "sql" or "sql_id"`);
  }

  private statement(v: unknown): { stmt: WireStatement; wantRows: boolean } {
    if (!isObject(v)) throw proto("stmt must be an object");
    const sql = this.sqlOf(v);
    const rawArgs = field(v, "args");
    const rawNamed = field(v, "named_args");
    const want = field(v, "want_rows");
    if (want !== undefined && want !== null && typeof want !== "boolean") throw proto("want_rows must be a boolean");
    const args = rawArgs === undefined || rawArgs === null ? [] : rawArgs;
    const named = rawNamed === undefined || rawNamed === null ? [] : rawNamed;
    if (!Array.isArray(args)) throw proto(`"args" must be an array`);
    if (!Array.isArray(named)) throw proto(`"named_args" must be an array`);
    const namedOut: Record<string, SqlValue> = Object.create(null);
    for (const a of named) {
      const name = isObject(a) ? field(a, "name") : undefined;
      if (!isObject(a) || typeof name !== "string") throw proto(`a named argument must be { name, value }`);
      namedOut[name] = hranaToSql(field(a, "value"), name);
    }
    return {
      stmt: { sql, args: args.map((x, i) => hranaToSql(x, String(i + 1))), named: namedOut },
      wantRows: want !== false,
    };
  }

  private async execute(v: unknown) {
    const { stmt, wantRows } = this.statement(v);
    return stmtResult(await this.stream.session.execute(stmt), wantRows, this.version);
  }

  private evalCond(c: Cond, results: unknown[], errors: unknown[], inTransaction: boolean): boolean {
    switch (c.type) {
      case "ok":
        return results[c.step] != null;
      case "error":
        return errors[c.step] != null;
      case "not":
        return !this.evalCond(c.cond, results, errors, inTransaction);
      case "and":
        return c.conds.every((x) => this.evalCond(x, results, errors, inTransaction));
      case "or":
        return c.conds.some((x) => this.evalCond(x, results, errors, inTransaction));
      case "is_autocommit":
        return !inTransaction;
    }
  }

  private async batch(v: unknown) {
    const steps = isObject(v) ? field(v, "steps") : undefined;
    if (!Array.isArray(steps)) throw proto("batch.steps must be an array");
    const decoded = steps.map((s, i) => {
      if (!isObject(s)) throw proto("a batch step must be an object");
      const c = field(s, "condition");
      const cond = c === undefined || c === null ? null : decodeCond(c, this.version);
      if (cond && condSteps(cond).some((n) => n >= i)) throw proto("a batch condition may only refer to earlier steps");
      return { cond, stmt: field(s, "stmt") };
    });
    const results: unknown[] = decoded.map(() => null);
    const errors: unknown[] = decoded.map(() => null);
    await this.stream.session.runSteps(
      decoded.map(({ cond, stmt }, i) => {
        let wantRows = true;
        return {
          ...(cond ? { when: (inTransaction) => this.evalCond(cond, results, errors, inTransaction) } : {}),
          statement: () => {
            const s = this.statement(stmt);
            wantRows = s.wantRows;
            return s.stmt;
          },
          succeeded: (r) => (results[i] = stmtResult(r, wantRows, this.version)),
          failed: (e) => {
            if (e instanceof HranaHttpError) throw e;
            errors[i] = hranaError(e);
          },
          restarted: () => (results[i] = errors[i] = null),
        } satisfies SessionStep;
      }),
    );
    return { step_results: results, step_errors: errors };
  }

  /** 要求 1 つ。応答か、要求の誤り (stream は続く) を返す。本文の全体を断る誤りは投げる。 */
  async request(r: unknown): Promise<unknown> {
    if (this.closed) return { type: "error", error: { message: "the stream is closed", code: "STREAM_CLOSED" } };
    try {
      if (!isObject(r)) throw proto("a request must be an object");
      const type = field(r, "type");
      const { session, sqls } = this.stream;
      switch (type) {
        case "close":
          this.closed = true;
          await session.close();
          return { type: "ok", response: { type: "close" } };
        case "execute":
          return { type: "ok", response: { type: "execute", result: await this.execute(field(r, "stmt")) } };
        case "batch":
          return { type: "ok", response: { type: "batch", result: await this.batch(field(r, "batch")) } };
        case "sequence": {
          await session.sequence(this.sqlOf(r));
          return { type: "ok", response: { type: "sequence" } };
        }
        case "describe": {
          const d = await session.describe(this.sqlOf(r));
          return {
            type: "ok",
            response: {
              type: "describe",
              result: {
                params: d.params.map((name) => ({ name })),
                cols: d.columns.map((name) => ({ name, decltype: null })),
                is_explain: d.isExplain,
                is_readonly: d.isReadonly,
              },
            },
          };
        }
        case "store_sql": {
          const id = wholeNumber(field(r, "sql_id"), "sql_id");
          const sql = field(r, "sql");
          if (typeof sql !== "string") throw proto(`store_sql needs "sql"`);
          if (!sqls.has(id) && sqls.size >= MAX_STORED_SQL)
            throw new DinfError(`a stream stores at most ${MAX_STORED_SQL} SQL texts`, "SQL_STORE_FULL");
          sqls.set(id, sql);
          return { type: "ok", response: { type: "store_sql" } };
        }
        case "close_sql":
          sqls.delete(wholeNumber(field(r, "sql_id"), "sql_id"));
          return { type: "ok", response: { type: "close_sql" } };
        case "get_autocommit":
          if (this.version < 3) throw proto("get_autocommit needs Hrana 3");
          return { type: "ok", response: { type: "get_autocommit", is_autocommit: !session.inTransaction() } };
      }
      throw proto(`unknown request type: ${String(type)}`);
    } catch (e) {
      return { type: "error", error: hranaError(e) };
    }
  }
}

export interface LocalHranaHostOptions {
  /** stream 1 つにつき新しい接続を作る。 */
  readonly openSession: () => EngineSession | Promise<EngineSession>;
  readonly runtime: Runtime;
  /** baton に埋める置き場所の名前 (本文の転送先を決める)。`.` を含まない。 */
  readonly hostKey?: string;
  /** 使われない stream を巻き戻して捨てるまでの時間。OLTP の保持期間 (OLTP_RETENTION_MS) より短くする。 */
  readonly idleTtlMs?: number;
  /** 同時に持つ stream の上限 (文書化した資源上限)。 */
  readonly maxStreams?: number;
}

export const DEFAULT_STREAM_IDLE_TTL_MS = 60_000;
const DEFAULT_MAX_STREAMS = 1024;

/** baton の形: `<置き場所>.<stream>.<番号>`。番号は応答ごとに進み、古い baton は使えない。 */
export function batonHost(baton: string): string | null {
  const parts = baton.split(".");
  return parts.length === 3 && parts[0] ? parts[0] : null;
}

/** メモリに stream を持つ置き場所。同じ isolate (試験・Service Binding の先) か、DO の中で使う。 */
export class LocalHranaHost implements HranaStreamHost {
  private readonly streams = new Map<string, Stream>();
  private readonly hostKey: string;
  private readonly idleTtlMs: number;
  private readonly maxStreams: number;

  constructor(private readonly opts: LocalHranaHostOptions) {
    this.hostKey = opts.hostKey ?? "local";
    if (this.hostKey.includes(".")) throw new RangeError("hostKey");
    this.idleTtlMs = opts.idleTtlMs ?? DEFAULT_STREAM_IDLE_TTL_MS;
    this.maxStreams = opts.maxStreams ?? DEFAULT_MAX_STREAMS;
  }

  get openStreams() {
    return this.streams.size;
  }

  private async drop(stream: Stream) {
    this.opts.runtime.cancel(stream.timer);
    if (this.streams.get(stream.id) === stream) this.streams.delete(stream.id);
    await stream.session.close();
  }

  private touch(stream: Stream) {
    const { runtime } = this.opts;
    runtime.cancel(stream.timer);
    stream.timer = runtime.after(this.idleTtlMs, () => {
      if (!stream.busy) void this.drop(stream);
    });
  }

  private find(baton: string): Stream {
    const [host, id, seq] = baton.split(".");
    if (host !== this.hostKey || !id || seq === undefined) throw new HranaHttpError(400, "the baton is not valid here", "BATON_INVALID");
    const stream = this.streams.get(id);
    if (!stream) throw new HranaHttpError(400, "the stream has expired; its transaction was rolled back", "STREAM_EXPIRED");
    if (stream.busy || String(stream.seq) !== seq)
      throw new HranaHttpError(400, "the baton was already used; batons are good for one request", "BATON_INVALID");
    return stream;
  }

  async pipeline(body: PipelineRequestBody, version: HranaVersion): Promise<PipelineResponseBody> {
    let stream: Stream;
    if (body.baton === null) {
      if (this.streams.size >= this.maxStreams)
        throw new HranaHttpError(503, `resource limit exceeded: more than ${this.maxStreams} open streams`, "RESOURCE_LIMIT");
      const id = this.opts.runtime.uuid();
      stream = { id, session: await this.opts.openSession(), sqls: new Map(), seq: 0, busy: false, timer: undefined };
      this.streams.set(id, stream);
    } else stream = this.find(body.baton);
    stream.busy = true;
    const worker = new StreamWorker(stream, version);
    const results: unknown[] = [];
    try {
      for (const r of body.requests) results.push(await worker.request(r));
    } catch (e) {
      // 本文の全体を断る誤りでは、stream を捨てる (取引は巻き戻す)。
      await this.drop(stream);
      throw e;
    } finally {
      stream.busy = false;
    }
    if (worker.closed) {
      await this.drop(stream);
      return { baton: null, base_url: null, results };
    }
    stream.seq++;
    this.touch(stream);
    return { baton: `${this.hostKey}.${stream.id}.${stream.seq}`, base_url: null, results };
  }

  /** 全ての stream を巻き戻して捨てる。 */
  async closeAll() {
    for (const s of [...this.streams.values()]) await this.drop(s);
  }
}

/** 本文の形を確かめる。壊れていれば本文の全体を断る。 */
export function decodePipelineBody(v: unknown): PipelineRequestBody {
  if (!isObject(v)) throw proto("the pipeline request body must be an object");
  const baton = field(v, "baton");
  const requests = field(v, "requests");
  if (baton !== undefined && baton !== null && typeof baton !== "string") throw proto("baton must be a string or null");
  if (!Array.isArray(requests)) throw proto("requests must be an array");
  return { baton: (baton as string | null | undefined) ?? null, requests };
}

/** 本文の中に close があれば、その stream はこの pipeline で終わる (後続の要求の置き場所は要らない)。 */
export function pipelineCloses(body: PipelineRequestBody): boolean {
  return body.requests.some((r) => isObject(r) && field(r, "type") === "close");
}

export interface HranaHandlerOptions {
  /** baton なしで来て、その pipeline で閉じる stream を処理する場所 (この要求の isolate)。 */
  readonly local: HranaStreamHost;
  /** 開いたまま返す stream の置き場所。baton (なければ null) から決める。 */
  readonly route: (baton: string | null) => HranaStreamHost;
  /** 与えれば `Authorization: Bearer <token>` を求める。 */
  readonly authToken?: string;
}

function json(status: number, body: unknown): Response {
  return new Response(writeJson(body), { status, headers: { "content-type": "application/json" } });
}

/** 秘密の比較で、一致した文字数が時間に出ないようにする。 */
function sameSecret(a: string, b: string): boolean {
  let diff = a.length ^ b.length;
  for (let i = 0; i < Math.max(a.length, b.length); i++) diff |= (a.charCodeAt(i) || 0) ^ (b.charCodeAt(i) || 0);
  return diff === 0;
}

/** Hrana の HTTP の要求を処理する。Hrana の道でなければ null (呼び出し側が 404 などを返す)。 */
export async function handleHrana(request: Request, opts: HranaHandlerOptions): Promise<Response | null> {
  const path = new URL(request.url).pathname.replace(/\/+$/, "");
  const m = /^\/v([23])(\/pipeline)?$/.exec(path);
  if (!m) return null;
  if (opts.authToken !== undefined) {
    const auth = request.headers.get("authorization") ?? "";
    const token = auth.startsWith("Bearer ") ? auth.slice(7) : "";
    // 空文字や空白のみのトークンは設定ミスとして常に拒否する (Bearer なしと一致させない)。
    if (!/\S/.test(opts.authToken) || !auth.startsWith("Bearer ") || !sameSecret(token, opts.authToken)) {
      return json(401, { message: "missing or wrong auth token", code: "UNAUTHORIZED" });
    }
  }
  const version = Number(m[1]) as HranaVersion;
  if (!m[2]) return request.method === "GET" ? new Response("", { status: 200 }) : json(405, { message: "use GET" });
  if (request.method !== "POST") return json(405, { message: "use POST" });
  let body: PipelineRequestBody;
  try {
    body = decodePipelineBody(await request.json());
  } catch (e) {
    return json(400, { message: e instanceof SyntaxError ? "the body is not JSON" : (e as Error).message, code: "HRANA_PROTO_ERROR" });
  }
  try {
    const host = body.baton === null && pipelineCloses(body) ? opts.local : opts.route(body.baton);
    return json(200, await host.pipeline(body, version));
  } catch (e) {
    const code = errorCode(e);
    const status = e instanceof HranaHttpError ? e.status : httpStatusOf(code);
    return json(status, { message: e instanceof Error ? e.message : String(e), code });
  }
}
