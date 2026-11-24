// Hrana の解読 (src/entry.ts の入口の不変条件)。HTTP の pipeline の本文、WebSocket のメッセージ、baton を、型のある値か断りにする。
// 受け付けるのは、@libsql/hrana-client が送る形 (v2 と v3 の JSON) を含む形である。知らない欄は読み飛ばす (Hrana の仕様)。
//
// 断りの単位は、答えを返せる最小のものにする。
//   pipeline の形 (requests が配列でない、baton が文字列でない)    本文の全体 (HTTP の 4xx)
//   要求 1 つ (種類、段の並び、条件、番号)                        その要求。同じ pipeline と接続のほかの要求と、取引は続く
//   batch の段の文 (文面、引数)                                   その段。段の誤りとして、後の段の条件に見える (sqld の引数の誤りと同じ)
//   答える request_id のない WebSocket のメッセージ               接続 (code を付けて閉じる)
import type { Db } from "../client/db";
import { BadRequest, decoded, ENTRY_LIMITS, entryFaults, field, isShape, list, shape, shown, shownText, sqlText, wholeNumber, type Decoded, type Shape } from "../entry";
import { decode } from "../shard/rows";
import type { Params } from "../sql/cst";
import type { Value } from "../types";

/** 文の文面か、保存した文の番号。 */
export type SqlRef = { readonly text: string } | { readonly stored: number };

export interface Stmt {
  readonly sql: SqlRef;
  readonly params: Params;
}

export type Cond =
  | { readonly type: "ok" | "error"; readonly step: number }
  | { readonly type: "not"; readonly cond: Cond }
  | { readonly type: "and" | "or"; readonly conds: readonly Cond[] }
  | { readonly type: "is_autocommit" };

export interface Step {
  readonly condition: Cond | null;
  readonly stmt: Decoded<Stmt>;
}

/** stream の上の要求。 */
export type StreamRequest =
  | { readonly type: "execute"; readonly stmt: Stmt }
  | { readonly type: "batch"; readonly steps: readonly Step[] }
  | { readonly type: "sequence" | "describe"; readonly sql: SqlRef }
  | { readonly type: "get_autocommit" };

/** 保存する文の要求。WebSocket では、stream でなく接続に属する。 */
export type SqlRequest = { readonly type: "store_sql"; readonly id: number; readonly sql: string } | { readonly type: "close_sql"; readonly id: number };

export type PipelineRequest = StreamRequest | SqlRequest | { readonly type: "close" };

export type SocketRequest =
  | { readonly type: "open_stream" | "close_stream"; readonly stream: number }
  | { readonly type: "on_stream"; readonly stream: number; readonly request: StreamRequest }
  | SqlRequest;

// ---- 値 ----

const INT64_MIN = -(2n ** 63n);
const INT64_MAX = 2n ** 63n - 1n;

/**
 * 標準の base64 (RFC 4648 の 4 節) か。末尾の埋め草 (`=`) は、あってもなくてもよい (前から、埋め草のない base64 も受け付けている)。
 * 正規表現で書くと、繰り返しが数 MB の文字列 (本文は 8 MB まで) でスタックを使い切るので、文字を 1 つずつ見る。
 */
function isBase64(s: string): boolean {
  let n = s.length;
  let pad = 0;
  while (pad < 2 && n > 0 && s.charCodeAt(n - 1) === 61 /* = */) {
    n--;
    pad++;
  }
  for (let i = 0; i < n; i++) {
    const c = s.charCodeAt(i);
    if (!((c >= 65 && c <= 90) || (c >= 97 && c <= 122) || (c >= 48 && c <= 57) || c === 43 || c === 47)) return false;
  }
  // 最後の組は 2 文字か 3 文字 (1 文字では 1 バイトにならない)。埋め草は、その組を 4 文字にする数だけ置ける。
  if (n % 4 === 1) return false;
  return pad === 0 || (n % 4 !== 0 && (n + pad) % 4 === 0);
}

/** base64 のバイト。base64 でなければ null。 */
export function base64Bytes(s: string): Uint8Array<ArrayBuffer> | null {
  if (!isBase64(s)) return null;
  return Uint8Array.from(atob(s.padEnd(Math.ceil(s.length / 4) * 4, "=")), (c) => c.charCodeAt(0));
}

/**
 * Hrana の値を値にする (計画書の未解決の問題 51)。型の印 (`type`) で枝を選び、値の JS の型が印と合うかを確かめる (2026-11-16 まで確かめず、
 * `float` の文字列が TEXT に、`float` の配列が BLOB になり、知らない type は undefined のまま束縛へ進んだ)。合わなければ断る。sqld は、
 * 型の印と値の合わない本文を JSON として読めず、pipeline の全体を HTTP 400 で断る。
 * label は誤りの文面に書く引数の名前で、位置の引数は 1 から数えた番号、名前つきの引数は名前である。
 */
function hranaValue(v: unknown, label: string): Value {
  const bad = (what: string) => new BadRequest(400, `argument ${label} ${what}`);
  if (!isShape(v)) throw bad(`is ${shown(v)}; a Hrana value is an object with a "type"`);
  const [type, value, base64] = [field(v, "type"), field(v, "value"), field(v, "base64")];
  switch (type) {
    case "null": return null;
    case "integer": {
      // 整数は 10 進の文字列で届く (JSON の数は 2^53 を超えると丸まる)。INTEGER (bigint) として正確に受け取る。
      if (typeof value !== "string") throw bad(`is an integer with ${shown(value)} in "value"; an integer carries its decimal digits as a string`);
      if (!/^-?[0-9]+$/.test(value)) throw bad(`is an integer whose "value" ${shownText(value)} is not decimal digits`);
      // 先頭の 0 を除いて 19 桁を超える整数は、BigInt にするまでもなく収まらない (数 MB の数字の BigInt は、秒の単位の計算になる)。
      const digits = value.replace(/^-?0*(?=[0-9])/, "");
      const big = digits.length > 19 ? INT64_MAX + 1n : BigInt(value);
      if (big < INT64_MIN || big > INT64_MAX) throw new BadRequest(400, `argument ${label}: the integer ${value.slice(0, 40)} does not fit in 64 bits`);
      return big;
    }
    // float は REAL である (JS の数)。sqld も float を REAL として束縛する。
    case "float":
      if (typeof value !== "number" && !entryFaults.floatUnchecked) throw bad(`is a float with ${shown(value)} in "value"; a float carries a number`);
      return value as number;
    case "text":
      if (typeof value !== "string") throw bad(`is a text with ${shown(value)} in "value"; a text carries a string`);
      return value;
    case "blob": {
      if (typeof base64 !== "string") throw bad(`is a blob with ${shown(base64)} in "base64"; a blob carries its bytes as a base64 string`);
      const bytes = base64Bytes(base64);
      if (bytes === null) throw bad(`is a blob whose "base64" is not base64`);
      return bytes;
    }
  }
  throw bad(`has ${type === undefined ? "no type" : `the type ${shownText(type)}`}; the types are null, integer, float, text and blob`);
}

/**
 * 文の引数。位置の引数 (`args`) と名前つきの引数 (`named_args`) の並び自体の形も確かめる。両方があれば、位置の引数を `?1`、`?2` の
 * 名前で渡す。名前つきの引数は、何も継がない object に入れる。Object.prototype を継ぐと、渡していない `:toString` が関数に束縛され、
 * `__proto__` の BLOB が prototype になる。
 */
function params(s: Shape): Params {
  const args = (key: string, what: string): readonly unknown[] => {
    const v = field(s, key);
    if (v === undefined || v === null) return [];
    if (!Array.isArray(v)) throw new BadRequest(400, `arguments: "${key}" is ${shown(v)}; it must be an array of ${what}`);
    return v;
  };
  const positional = args("args", "Hrana values");
  const namedArgs = args("named_args", "{ name, value }");
  if (namedArgs.length === 0) return positional.map((v, i) => hranaValue(v, String(i + 1)));
  const named = (entryFaults.plainNamedArgs ? {} : Object.create(null)) as Record<string, Value>;
  positional.forEach((v, i) => (named[`?${i + 1}`] = hranaValue(v, String(i + 1))));
  for (const a of namedArgs) {
    const name = isShape(a) ? field(a, "name") : undefined;
    if (!isShape(a) || typeof name !== "string") {
      throw new BadRequest(400, `arguments: a named argument is ${shown(a)}${isShape(a) ? " without a string \"name\"" : ""}; it must be { name, value }`);
    }
    named[name] = hranaValue(field(a, "value"), name);
  }
  return named;
}

// ---- 要求 ----

const sqlId = (v: unknown): number => wholeNumber(v, "sql_id");

/** 文面 (sql) か、保存した文の番号 (sql_id)。どちらもなければ断る (前は、空の文として実行した)。両方があれば、文面を使う。 */
function sqlRef(s: Shape): SqlRef {
  const [sql, id] = [field(s, "sql"), field(s, "sql_id")];
  const stored = id === undefined || id === null ? null : sqlId(id);
  if (sql !== undefined && sql !== null) return { text: sqlText(sql) };
  if (stored !== null) return { stored };
  if (entryFaults.missingSqlIsEmpty) return { text: "" };
  throw new BadRequest(400, `a statement needs "sql" or "sql_id"`);
}

function stmt(v: unknown): Stmt {
  const s = shape(v, "stmt");
  const rows = field(s, "want_rows");
  if (rows !== undefined && rows !== null && typeof rows !== "boolean") throw new BadRequest(400, `want_rows must be a boolean, not ${shown(rows)}`);
  return { sql: sqlRef(s), params: params(s) };
}

function cond(v: unknown, depth = 0): Cond {
  if (depth > ENTRY_LIMITS.condDepth && !entryFaults.noCondDepth) throw new BadRequest(400, `a batch condition is nested more than ${ENTRY_LIMITS.condDepth} deep`);
  const c = shape(v, "a batch condition");
  const type = field(c, "type");
  switch (type) {
    case "ok": case "error": return { type, step: wholeNumber(field(c, "step"), "a condition's step", 0) };
    case "not": return { type, cond: cond(field(c, "cond"), depth + 1) };
    case "and": case "or": return { type, conds: list(field(c, "conds"), "a condition's conds").map((x) => cond(x, depth + 1)) };
    case "is_autocommit": return { type };
  }
  throw new BadRequest(400, `unknown batch condition type: ${shownText(type)}`);
}

function step(v: unknown): Step {
  const s = shape(v, "a batch step");
  const condition = field(s, "condition");
  return { condition: condition === undefined || condition === null ? null : cond(condition), stmt: decoded(() => stmt(field(s, "stmt"))) };
}

/** stream の上の要求か、保存する文の要求。 */
function request(r: Shape): StreamRequest | SqlRequest {
  const type = field(r, "type");
  switch (type) {
    case "execute": return { type, stmt: stmt(field(r, "stmt")) };
    case "batch": {
      const steps = list(field(shape(field(r, "batch"), "batch"), "steps"), "batch steps", ENTRY_LIMITS.statements);
      if (entryFaults.brokenStepRuns) return { type, steps: steps.map((s): Step => { const d = decoded(() => step(s)); return d instanceof BadRequest ? { condition: null, stmt: d } : d; }) };
      return { type, steps: steps.map(step) };
    }
    case "sequence": case "describe": return { type, sql: sqlRef(r) };
    case "get_autocommit": return { type };
    case "store_sql": return { type, id: sqlId(field(r, "sql_id")), sql: sqlText(field(r, "sql")) };
    case "close_sql": return { type, id: sqlId(field(r, "sql_id")) };
  }
  throw new BadRequest(400, `unknown request type: ${shownText(type)}`);
}

export function decodePipeline(v: unknown): { baton: string | null; requests: Decoded<PipelineRequest>[] } {
  const b = shape(v, "pipeline request");
  const requests = list(field(b, "requests"), "pipeline requests", ENTRY_LIMITS.statements);
  const baton = field(b, "baton");
  if (baton !== undefined && baton !== null && typeof baton !== "string") throw new BadRequest(400, `baton must be a string or null, not ${shown(baton)}`);
  return {
    baton: baton ?? null,
    requests: requests.map((r) => decoded((): PipelineRequest => {
      const o = shape(r, "request");
      return field(o, "type") === "close" ? { type: "close" } : request(o);
    })),
  };
}

function socketRequest(v: unknown): SocketRequest {
  const r = shape(v, "request");
  const type = field(r, "type");
  const stream = () => wholeNumber(field(r, "stream_id"), "stream_id");
  if (type === "open_stream" || type === "close_stream") return { type, stream: stream() };
  const q = request(r);
  return q.type === "store_sql" || q.type === "close_sql" ? q : { type: "on_stream", stream: stream(), request: q };
}

/** WebSocket のメッセージ。violation は、答える request_id がなく、接続を閉じるほかにないメッセージである。 */
export type SocketMessage =
  | { readonly kind: "hello"; readonly jwt: Decoded<string | null> }
  | { readonly kind: "request"; readonly id: number; readonly request: Decoded<SocketRequest> }
  | { readonly kind: "violation"; readonly code: number; readonly reason: string };

/** data は、WebSocket の message の出来事の data である (文字列か ArrayBuffer)。 */
export function decodeSocketMessage(data: unknown): SocketMessage {
  const violation = (code: number, reason: string): SocketMessage => ({ kind: "violation", code, reason });
  if (typeof data !== "string" && !(data instanceof ArrayBuffer)) return violation(1003, "bad message");
  if ((typeof data === "string" ? data.length : data.byteLength) > ENTRY_LIMITS.wsMessage) return violation(1009, "message too big");
  let m: unknown;
  try {
    m = JSON.parse(typeof data === "string" ? data : new TextDecoder().decode(data));
  } catch {
    return violation(1003, "bad message");
  }
  if (!isShape(m) && !entryFaults.trustFrames) return violation(1003, "bad message");
  const o = m as Shape;
  const type = field(o, "type");
  if (type === "hello") {
    const jwt = field(o, "jwt") ?? null;
    return { kind: "hello", jwt: jwt === null || typeof jwt === "string" ? jwt : new BadRequest(400, `jwt must be a string or null, not ${shown(jwt)}`, "UNAUTHORIZED") };
  }
  const id = field(o, "request_id");
  if (typeof id !== "number" || !Number.isSafeInteger(id)) return violation(1003, type === "request" ? "bad request_id" : "unknown message type");
  if (type !== "request") return { kind: "request", id, request: new BadRequest(400, `unknown message type: ${shownText(type)}`) };
  return { kind: "request", id, request: decoded(() => socketRequest(field(o, "request"))) };
}

// ---- baton ----

/** baton の中身。取引 (tx) の中身は Db が書き、Db が読む (TxnDump。src/client/db.ts の Db.restore が、形式の版を見て読む)。 */
export interface Baton {
  session: ReturnType<Db["dump"]>;
  stored: [number, string][];
}

/**
 * baton の中身を読む。署名は確かめてあるので、中身はこの DB が書いたものだが、別の版の Worker が書いたものかもしれない (鍵は版を
 * またいで残る)。読めなければ null。
 */
export function decodeBaton(payload: string): Baton | null {
  const bytes = base64Bytes(payload);
  if (bytes === null) return null;
  let v: unknown;
  try {
    v = decode<unknown>(new TextDecoder().decode(bytes));
  } catch {
    return null;
  }
  const session = isShape(v) ? field(v, "session") : undefined;
  const stored = isShape(v) ? field(v, "stored") : undefined;
  if (!isShape(session) || !Array.isArray(stored)) return null;
  const tx = field(session, "tx");
  if (!Number.isSafeInteger(field(session, "token")) || !(tx === null || isShape(tx))) return null;
  if (!stored.every((e) => Array.isArray(e) && e.length === 2 && Number.isSafeInteger(e[0]) && typeof e[1] === "string")) return null;
  return { session, stored } as unknown as Baton;
}
