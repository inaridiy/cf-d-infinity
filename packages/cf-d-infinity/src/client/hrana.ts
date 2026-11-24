// libSQL の Hrana over HTTP (v2 と v3 の JSON) と、over WebSocket (hrana2 の JSON) の実行。@libsql/client が接続先を変えるだけで動く。
// Worker は状態を持たないので、HTTP の取引の状態は baton に載せて持ち回る。
// 届いたものは src/decode/hrana.ts が解く。ここは解いた要求だけを実行し、形を確かめ直さない (src/entry.ts の入口の不変条件)。
import { base64Bytes, decodeBaton, decodePipeline, decodeSocketMessage, type Baton, type Cond, type PipelineRequest, type SocketRequest, type SqlRef, type SqlRequest, type Stmt, type StreamRequest } from "../decode/hrana";
import { BadRequest, ENTRY_LIMITS, entryFaults, type Decoded } from "../entry";
import { sleep } from "../runtime";
import { encode } from "../shard/rows";
import type { Value } from "../types";
import type { Db, QueryResult } from "./db";

type HValue =
  | { type: "null" }
  | { type: "integer"; value: string }
  | { type: "float"; value: number }
  | { type: "text"; value: string }
  | { type: "blob"; base64: string };

/** pipeline の本文の形。中身は decodePipeline が解く。 */
export interface PipelineReq {
  baton: string | null;
  requests: unknown[];
}

const toBase64 = (b: Uint8Array) => {
  let s = "";
  for (const x of b) s += String.fromCharCode(x);
  return btoa(s);
};

/** INTEGER は integer (10 進の文字列)、REAL は float で返す。整数の値の REAL も float で返り、sqld と同じである。 */
function toH(v: Value): HValue {
  if (v === null || v === undefined) return { type: "null" };
  if (typeof v === "string") return { type: "text", value: v };
  if (v instanceof Uint8Array) return { type: "blob", base64: toBase64(v) };
  if (typeof v === "bigint") return { type: "integer", value: String(v) };
  return { type: "float", value: v };
}

function stmtResult(r: QueryResult) {
  return {
    cols: r.columns.map((name) => ({ name, decltype: null })),
    rows: r.values.map((row) => row.map(toH)),
    affected_row_count: r.changes,
    last_insert_rowid: r.lastInsertRowid === null ? null : String(r.lastInsertRowid),
    replication_index: null,
    rows_read: 0,
    rows_written: r.changes,
    query_duration_ms: 0,
  };
}

const failure = (e: unknown) => {
  const message = e instanceof Error ? e.message : String(e);
  if (e instanceof BadRequest) return { message, code: e.code };
  return {
    message,
    code: /UNIQUE|NOT NULL|CHECK|constraint/i.test(message) ? "SQLITE_CONSTRAINT"
      : /^(conflict|read too old|not owner|migrating|upgrading)/.test(message) ? "SQLITE_BUSY" : "SQLITE_ERROR",
  };
};

/** 断られていれば投げる。 */
function accepted<T>(d: Decoded<T>): T {
  if (d instanceof BadRequest) throw d;
  return d;
}

/** 条件の値。results と errors は、終わった段の結果と誤り。まだない段は、成功でも失敗でもない。 */
function holds(c: Cond, results: readonly unknown[], errors: readonly unknown[], db: Db): boolean {
  switch (c.type) {
    case "ok": return results[c.step] !== null && results[c.step] !== undefined;
    case "error": return errors[c.step] !== null && errors[c.step] !== undefined;
    case "not": return !holds(c.cond, results, errors, db);
    case "and": return c.conds.every((x) => holds(x, results, errors, db));
    case "or": return c.conds.some((x) => holds(x, results, errors, db));
    case "is_autocommit": return !db.inTransaction;
  }
}

/** 接続 (WebSocket か baton) が保存した文。接続と baton に載り続けるので、数に上限を置く (入口の安全の確認、指摘 4 と 5)。 */
class StoredSql {
  private readonly sql: Map<number, string>;
  constructor(saved: readonly [number, string][] = []) {
    this.sql = new Map(saved);
  }
  dump(): [number, string][] {
    return [...this.sql];
  }
  run(r: SqlRequest) {
    if (r.type === "close_sql") this.sql.delete(r.id);
    else {
      if (!this.sql.has(r.id) && this.sql.size >= ENTRY_LIMITS.storedSql) throw new BadRequest(400, `at most ${ENTRY_LIMITS.storedSql} stored statements per connection`);
      this.sql.set(r.id, r.sql);
    }
    return { type: r.type };
  }
  find(ref: SqlRef): string | undefined {
    return "text" in ref ? ref.text : this.sql.get(ref.stored);
  }
  text(ref: SqlRef): string {
    const hit = this.find(ref);
    if (hit !== undefined || "text" in ref) return hit!;
    if (entryFaults.missingSqlIsEmpty) return "";
    throw new BadRequest(400, `no stored statement has the sql_id ${ref.stored}`);
  }
}

/** 解いた要求を 1 つ、stream の上で実行する。HTTP の pipeline と WebSocket で共用する。 */
async function runRequest(db: Db, r: StreamRequest, stored: StoredSql): Promise<{ type: string; [k: string]: unknown }> {
  const run = async (s: Stmt) => stmtResult(await db.query(stored.text(s.sql), s.params));
  switch (r.type) {
    case "execute": return { type: "execute", result: await run(r.stmt) };
    case "batch": {
      // BEGIN から始まる batch は文が全部分かっているので、競合したら丸ごとやり直せる。
      // ただし、途中の DDL が取引を確定した後は、前のほうの文がもう効いている。やり直すと 2 度実行するので、やり直さない
      // (Db.ddl、specs/m13_txn_schema_boundary.qnt の m13_red_retry_whole)。
      const first = r.steps[0]?.stmt;
      const replayable = !db.inTransaction && first !== undefined && !(first instanceof BadRequest) && /^\s*BEGIN\b/i.test(stored.find(first.sql) ?? "");
      let stepResults: (unknown | null)[] = [];
      let stepErrors: (unknown | null)[] = [];
      for (let attempt = 0; ; attempt++) {
        const boundaries = db.boundaries;
        stepResults = [];
        stepErrors = [];
        for (const [i, step] of r.steps.entries()) {
          stepResults[i] = null;
          stepErrors[i] = null;
          if (step.condition && !holds(step.condition, stepResults, stepErrors, db)) continue;
          try {
            stepResults[i] = await run(accepted(step.stmt));
          } catch (e) {
            stepErrors[i] = failure(e);
          }
        }
        const busy = stepErrors.some((e) => (e as { code?: string } | null)?.code === "SQLITE_BUSY");
        const settled = db.boundaries !== boundaries && !db.faults.replayAcrossSchemaChange;
        if (!replayable || !busy || settled || attempt >= 12) break;
        // 前の試行の行ロックを手放してからやり直す。手放さないと、やり直した取引が、自分の前の試行のロックを期限まで待つ。
        await db.abandon();
        await sleep(db.rt, db.rt.random() * Math.min(50, 2 ** attempt));
      }
      return { type: "batch", result: { step_results: stepResults, step_errors: stepErrors } };
    }
    case "sequence":
      await db.query(stored.text(r.sql));
      return { type: "sequence" };
    case "describe":
      return { type: "describe", result: { params: [], cols: [], is_explain: false, is_readonly: /^\s*SELECT/i.test(stored.text(r.sql)) } };
    case "get_autocommit":
      return { type: "get_autocommit", is_autocommit: !db.inTransaction };
  }
}

/**
 * stream を手放す。開いている取引は巻き戻す (sqld と同じ)。行ロックを残すと、ほかの接続の書き込みが期限まで待たされる。
 */
const release = async (db: Db): Promise<void> => {
  if (db.inTransaction) await db.abandon();
};

export interface BatonSeal {
  seal(payload: string): Promise<string>;
  /** 署名が正しければ中身を、そうでなければ null を返す。 */
  open(baton: string): Promise<string | null>;
}

/**
 * baton に HMAC-SHA256 の署名を付ける。baton は取引の read set、write set、読み取り時刻を運ぶので、
 * 改竄されると検証を飛ばせる (たとえば write の since を未来にする)。
 */
export function batonSealer(secret: string): BatonSeal {
  const key = crypto.subtle.importKey("raw", new TextEncoder().encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["sign", "verify"]);
  const mac = async (payload: string) =>
    toBase64(new Uint8Array(await crypto.subtle.sign("HMAC", await key, new TextEncoder().encode(payload))));
  return {
    seal: async (payload) => `${payload}.${await mac(payload)}`,
    open: async (baton) => {
      const at = baton.lastIndexOf(".");
      if (at < 0) return null;
      const payload = baton.slice(0, at);
      const sig = base64Bytes(baton.slice(at + 1));
      if (sig === null) return null;
      const ok = await crypto.subtle.verify("HMAC", await key, sig, new TextEncoder().encode(payload));
      return ok ? payload : null;
    },
  };
}

/** seal がないのは試験だけである (本番の worker.ts は、いつも署名する)。 */
export async function handlePipeline(body: unknown, open: (token: number) => Promise<Db>, seal?: BatonSeal) {
  const req = decodePipeline(body);
  let state: Baton | null = null;
  if (req.baton !== null) {
    const payload = seal ? await seal.open(req.baton) : req.baton;
    state = payload === null ? null : decodeBaton(payload);
    if (state === null) {
      const error = { message: "invalid baton", code: "BATON_INVALID" };
      return { baton: null, base_url: null, results: req.requests.map(() => ({ type: "error", error })) };
    }
  }
  const db = await open(state?.session.token ?? 0);
  if (state) await db.restore(state.session);
  const stored = new StoredSql(state?.stored);

  let closed = false;
  const run = async (r: PipelineRequest) => {
    // 閉じた stream の baton は返らない。続けて実行すると、開いた取引の行ロックを、誰も手放せない。
    if (closed && !entryFaults.serveClosedStream) throw new BadRequest(400, "the stream is closed: a request in this pipeline closed it", "STREAM_CLOSED");
    switch (r.type) {
      case "close":
        await release(db);
        closed = true;
        return { type: "close" };
      case "store_sql": case "close_sql": return stored.run(r);
      default: return runRequest(db, r, stored);
    }
  };
  const results = [];
  for (const r of req.requests) {
    try {
      results.push({ type: "ok", response: await run(accepted(r)) });
    } catch (e) {
      results.push({ type: "error", error: failure(e) });
    }
  }
  const payload = closed ? null : toBase64(new TextEncoder().encode(encode({ session: db.dump(), stored: stored.dump() } satisfies Baton)));
  const baton = payload === null ? null : seal ? await seal.seal(payload) : payload;
  return { baton, base_url: null, results };
}

export interface SocketOptions {
  authorize(jwt: string | null): boolean;
  open(): Promise<Db>;
  /** 接続が終わり、stream を全部手放した後に、1 度だけ呼ぶ。 */
  onClose?(): void;
  onHello?(): void;
  /** 接続が終わった後に続く後始末。Worker の waitUntil に預ける。 */
  background?(p: Promise<unknown>): void;
  /** 起きるはずのない失敗 (実行の失敗や断りは、答えになるので、ここへは来ない)。記録する。 */
  report?(e: unknown): void;
}

/**
 * Hrana over WebSocket (hrana2、JSON)。接続中のメッセージは Worker のリクエストとして課金されないので、
 * HTTP で 1 文ごとに払う $0.30 / 100 万が接続 1 回分になる。stream ごとに Db を持ち、取引の状態はメモリに置く。
 * 同じ接続のメッセージは、届いた順に 1 件ずつ処理する。
 *
 * 接続の終わりは end の 1 か所である (クライアントが閉じた、切れた、認証の誤り、答えられないメッセージ、hello の期限、起きるはずのない
 * 失敗)。終わった接続は、届いていた要求も実行しない。相手の Close を待たずに stream を手放す (相手が返さないこともある)。実行中の要求の
 * stream は、その要求が終わってから手放す (途中で手放すと、続きの文が取った行ロックが残る)。
 */
export function serveHranaSocket(ws: WebSocket, o: SocketOptions): { close(code: number, reason: string): void } {
  const streams = new Map<number, Db>();
  const stored = new StoredSql();
  let authed = false;
  let ended = false;
  /** いま実行している要求の stream。 */
  let busy: Db | null = null;
  let chain: Promise<void> = Promise.resolve();

  const end = (close?: { code: number; reason: string }) => {
    if (ended) return;
    ended = true;
    try {
      if (close) ws.close(close.code, close.reason);
    } catch (e) {
      o.report?.(e);
    }
    const idle = [...streams.values()].filter((db) => db !== busy || entryFaults.releaseOnce);
    const rest = entryFaults.releaseOnce ? Promise.resolve() : chain.then(() => Promise.all([...streams.values()].map(release)));
    const done = Promise.all([...idle.map(release), rest]).then(() => undefined, (e: unknown) => o.report?.(e)).then(() => o.onClose?.());
    o.background?.(done);
  };
  /** 起きるはずのない失敗。黙って捨てると、答えを待つ相手が止まる。記録して閉じる。 */
  const fail = (e: unknown) => {
    o.report?.(e);
    end({ code: 1011, reason: "internal error" });
  };
  const send = (m: unknown) => {
    if (!ended) ws.send(JSON.stringify(m));
  };

  const run = async (r: SocketRequest): Promise<unknown> => {
    switch (r.type) {
      case "open_stream": {
        // 開いている番号の上に開くと、開いている取引の行ロックが取り残される。
        if (streams.has(r.stream) && !entryFaults.reopenStream) throw new BadRequest(400, `stream already open: ${r.stream}`);
        if (streams.size >= ENTRY_LIMITS.wsStreams) throw new BadRequest(400, `at most ${ENTRY_LIMITS.wsStreams} streams per connection`);
        streams.set(r.stream, await o.open());
        return { type: r.type };
      }
      case "close_stream": {
        const db = streams.get(r.stream);
        if (db) await release(db);
        streams.delete(r.stream);
        return { type: r.type };
      }
      case "store_sql": case "close_sql": return stored.run(r);
      case "on_stream": {
        const db = streams.get(r.stream);
        if (!db) throw new BadRequest(400, `no such stream: ${r.stream}`);
        busy = db;
        try {
          return await runRequest(db, r.request, stored);
        } finally {
          busy = null;
        }
      }
    }
  };

  const answer = async (id: number, request: Decoded<SocketRequest>) => {
    try {
      if (!authed) throw new BadRequest(400, "hello first", "UNAUTHORIZED");
      const response = await run(accepted(request));
      send({ type: "response_ok", request_id: id, response });
    } catch (e) {
      // 実行の失敗か、断り。答えを書けなかったとき (送れない大きさなど) も、短い誤りで答える。それも送れなければ、fail が受ける。
      send({ type: "response_error", request_id: id, error: failure(e) });
    }
  };

  const take = async (m: ReturnType<typeof decodeSocketMessage>): Promise<void> => {
    if (ended && !entryFaults.serveEndedSocket) return;
    switch (m.kind) {
      case "hello":
        authed = !(m.jwt instanceof BadRequest) && o.authorize(m.jwt);
        o.onHello?.();
        if (authed) return send({ type: "hello_ok" });
        send({ type: "hello_error", error: { message: "unauthorized", code: "UNAUTHORIZED" } });
        return end({ code: 4001, reason: "unauthorized" });
      case "request": return answer(m.id, m.request);
      // 前の要求の答えを送ってから閉じる。
      case "violation": return end(m);
    }
  };

  ws.addEventListener("message", (ev) => {
    if (ended && !entryFaults.serveEndedSocket) return;
    if (entryFaults.closeOutOfTurn) {
      const now = decodeSocketMessage(ev.data);
      if (now.kind === "violation") return end(now);
    }
    chain = chain.then(() => {
      const m = decodeSocketMessage(ev.data);
      return take(m);
    }).catch(fail);
  });
  ws.addEventListener("close", () => end());
  ws.addEventListener("error", () => end());
  return { close: (code, reason) => end({ code, reason }) };
}
