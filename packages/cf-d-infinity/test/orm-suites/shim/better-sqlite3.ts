// better-sqlite3 (同期の API) の差し替え。D∞ は別のスレッドで動かし、呼び出し側は応答が届くまで Atomics.wait で待つ。
// 1 つの Database が 1 本の接続で、取引もその上で続く。better-sqlite3 と同じく、JS の数は REAL として束縛する。
import { join } from "node:path";
import { MessageChannel, receiveMessageOnPort, Worker, type MessagePort } from "node:worker_threads";
import { copyBytes, type WireError, type WireResult } from "../../../src/api/wire";
import type { SqlValue } from "../../../src/value";
import type { HostRequest, HostResponse } from "./host-worker";
import { returnsRows, testName } from "./host";

const CALL_TIMEOUT_MS = 60_000;
let link: { port: MessagePort; flag: Int32Array; last: number } | undefined;

function call<T>(request: Omit<HostRequest, "test" | "id">): T {
  if (!link) {
    const { port1, port2 } = new MessageChannel();
    const flag = new Int32Array(new SharedArrayBuffer(4));
    const worker = new Worker(join(process.env.ORM_SUITES_SHIM!, "host-worker.mjs"), {
      workerData: { port: port2, flag },
      transferList: [port2],
    });
    worker.unref();
    port1.unref();
    link = { port: port1, flag, last: 0 };
  }
  // flag は最後に答えた要求の番号。古い要求の応答は読み捨てる。
  const id = ++link.last;
  link.port.postMessage({ ...request, id, test: testName() } satisfies HostRequest);
  for (let seen = Atomics.load(link.flag, 0); seen !== id; seen = Atomics.load(link.flag, 0))
    if (Atomics.wait(link.flag, 0, seen, CALL_TIMEOUT_MS) === "timed-out") throw new SqliteError("the D∞ worker did not answer", "SQLITE_BUSY");
  let message: HostResponse;
  do message = receiveMessageOnPort(link.port)!.message as HostResponse;
  while (message.id !== id);
  if (!message.ok) throw sqliteErrorOf(message.error);
  return message.value as T;
}

export class SqliteError extends Error {
  constructor(
    message: string,
    readonly code: string,
  ) {
    super(message);
    this.name = "SqliteError";
  }
}

/** better-sqlite3 は拡張の code を返す。入口の層は基本の code なので、文面から補う。 */
function sqliteErrorOf(e: WireError): SqliteError {
  if (e.code !== "SQLITE_CONSTRAINT") return new SqliteError(e.message, e.code);
  const kinds: [RegExp, string][] = [
    [/^UNIQUE/, "UNIQUE"],
    [/^NOT NULL/, "NOTNULL"],
    [/^FOREIGN KEY/, "FOREIGNKEY"],
    [/^CHECK/, "CHECK"],
  ];
  const kind = kinds.find(([re]) => re.test(e.message))?.[1];
  return new SqliteError(e.message, kind ? `SQLITE_CONSTRAINT_${kind}` : e.code);
}

function bindOne(v: unknown): SqlValue {
  if (v === null) return null;
  if (typeof v === "number") return Number.isNaN(v) ? null : { tag: "real", value: v };
  if (typeof v === "bigint") return { tag: "int", value: v };
  if (typeof v === "string") return { tag: "text", value: v };
  if (ArrayBuffer.isView(v) || v instanceof ArrayBuffer) return { tag: "blob", value: copyBytes(v) };
  throw new TypeError("SQLite3 can only bind numbers, strings, bigints, buffers, and null");
}

function bindAll(values: unknown[]) {
  const args: SqlValue[] = [];
  const named: Record<string, SqlValue> = {};
  for (const v of values) {
    if (Array.isArray(v)) args.push(...v.map(bindOne));
    else if (v && typeof v === "object" && !ArrayBuffer.isView(v) && !(v instanceof ArrayBuffer))
      for (const [k, x] of Object.entries(v)) named[k] = bindOne(x);
    else args.push(bindOne(v));
  }
  return { args, named };
}

class Statement {
  readonly reader: boolean;
  readonly readonly: boolean;
  private shape: "object" | "raw" | "pluck" = "object";
  private bigints: boolean;
  private bound: unknown[] | null = null;
  constructor(
    readonly database: Database,
    readonly source: string,
  ) {
    this.reader = returnsRows(source);
    this.readonly = /^\s*(select|values|explain|pragma)\b/i.test(source);
    this.bigints = database.bigints;
  }
  private execute(values: unknown[]): WireResult {
    const { args, named } = bindAll(this.bound ?? values);
    return call({ op: "execute", conn: this.database.conn, stmt: { sql: this.source, args, named } });
  }
  private value(v: SqlValue): unknown {
    if (v === null) return null;
    if (v.tag === "blob") return Buffer.from(v.value);
    return v.tag === "int" && !this.bigints ? Number(v.value) : v.value;
  }
  private rows(values: unknown[]): unknown[] {
    if (!this.reader) throw new TypeError("This statement does not return data. Use run() instead");
    const r = this.execute(values);
    return r.rows.map((row) => {
      if (this.shape === "raw") return row.map((v) => this.value(v));
      if (this.shape === "pluck") return this.value(row[0] ?? null);
      return Object.fromEntries(r.columns.map((c, i) => [c, this.value(row[i] ?? null)]));
    });
  }
  all(...values: unknown[]) {
    return this.rows(values);
  }
  get(...values: unknown[]) {
    return this.rows(values)[0];
  }
  *iterate(...values: unknown[]) {
    yield* this.rows(values);
  }
  run(...values: unknown[]) {
    const r = this.execute(values);
    if (r.lastInsertRowid !== null) this.database.lastRowid = r.lastInsertRowid;
    const id = this.database.lastRowid;
    return { changes: r.changes, lastInsertRowid: this.bigints ? id : Number(id) };
  }
  bind(...values: unknown[]) {
    this.bound = values;
    return this;
  }
  raw(on = true) {
    this.shape = on ? "raw" : "object";
    return this;
  }
  pluck(on = true) {
    this.shape = on ? "pluck" : "object";
    return this;
  }
  safeIntegers(on = true) {
    this.bigints = on;
    return this;
  }
  columns() {
    const d = call<{ columns: string[] }>({ op: "describe", conn: this.database.conn, sql: this.source });
    return d.columns.map((name) => ({ name, column: null, table: null, database: null, type: null }));
  }
}

export class Database {
  /** @internal */
  readonly conn: number;
  /** @internal */
  bigints = false;
  /** @internal */
  lastRowid = 0n;
  open = true;
  readonly memory: boolean;
  readonly readonly = false;
  readonly name: string;
  static SqliteError = SqliteError;

  constructor(name: string | Buffer = "") {
    this.name = typeof name === "string" ? name : ":memory:";
    this.memory = this.name === "" || this.name.includes(":memory:");
    this.conn = call({ op: "open", name: this.name });
  }
  get inTransaction(): boolean {
    return call({ op: "inTransaction", conn: this.conn });
  }
  prepare(sql: string) {
    if (!this.open) throw new TypeError("The database connection is not open");
    return new Statement(this, sql);
  }
  exec(sql: string) {
    call({ op: "sequence", conn: this.conn, sql });
    return this;
  }
  pragma(text: string, opts: { simple?: boolean } = {}) {
    const stmt = this.prepare(`PRAGMA ${text}`);
    if (!stmt.reader) return stmt.run() && [];
    return opts.simple ? stmt.pluck().get() : stmt.all();
  }
  transaction<A extends unknown[], R>(fn: (...args: A) => R) {
    const wrap =
      (begin: string) =>
      (...args: A): R => {
        const nested = this.inTransaction;
        this.exec(nested ? "SAVEPOINT _bs3" : begin);
        try {
          const out = fn(...args);
          this.exec(nested ? "RELEASE _bs3" : "COMMIT");
          return out;
        } catch (e) {
          if (this.inTransaction) this.exec(nested ? "ROLLBACK TO _bs3; RELEASE _bs3" : "ROLLBACK");
          throw e;
        }
      };
    return Object.assign(wrap("BEGIN"), {
      deferred: wrap("BEGIN DEFERRED"),
      immediate: wrap("BEGIN IMMEDIATE"),
      exclusive: wrap("BEGIN EXCLUSIVE"),
    });
  }
  defaultSafeIntegers(on = true) {
    this.bigints = on;
    return this;
  }
  /** 利用者定義の関数は D∞ にない。登録だけを受け付け、使った文が誤りになる。aggregate の有無で接続の種類を見分ける道具もある。 */
  function() {
    return this;
  }
  aggregate() {
    return this;
  }
  close() {
    if (this.open) call({ op: "close", conn: this.conn });
    this.open = false;
    return this;
  }
}
export default Database;
