// 同じ isolate の SqlEngine で文を実行する実行者 (SqlExecutorLike の実装)。Worker・Hrana の stream・Service Binding の入口が使う。
//
// - 自動確定の文と batch は、呼び出しごとに新しい SqlEngine を作る。並行する要求どうしが、片方の BEGIN に巻き込まれない。
// - 明示取引は openSession が返す接続 (1 つの SqlEngine) の上でだけ続く。
// - 読取の下限 (bookmark) は TxnClient を包んで渡す。取引を始めるたびに下限を minReadTs へ足し、確定と読取の時刻を覚える。

import { SqlEngine, type SqlQueryResult } from "../exec/engine";
import { bindAstStatementWithMeta } from "../sql/binder";
import { optimizeAndPlan } from "../sql/optimizer";
import { parseSql } from "../sql/parser";
import type { CatalogDdlMutation, TxnBehavior, TxnClient, TxnHandle } from "../contracts/phase1";
import { compareHlc, type HlcBytes } from "../hlc";
import type { Runtime } from "../runtime";
import { resolveStatement } from "./params";
import {
  DinfError,
  laterBookmark,
  type ExecOptions,
  type SqlExecutorLike,
  type SqlSessionLike,
  type WireResult,
  type WireStatement,
} from "./wire";

const HEX = "0123456789abcdef";

/** HLC (8 バイト) を bookmark (16 桁の 16 進) にする。 */
export function bookmarkOf(ts: HlcBytes): string {
  let s = "";
  for (const b of ts) s += HEX[b >> 4]! + HEX[b & 15]!;
  return s;
}

/** bookmark を HLC に戻す。この DB のものでない値 (D1 の bookmark や "first-primary") は下限なしとみなす。 */
export function bookmarkTs(bookmark: string | null | undefined): HlcBytes | undefined {
  if (!bookmark || !/^[0-9a-f]{16}$/.test(bookmark)) return undefined;
  const out = new Uint8Array(8);
  for (let i = 0; i < 8; i++) out[i] = parseInt(bookmark.slice(i * 2, i * 2 + 2), 16);
  return out;
}

/** 取引の時刻の下限を足し、見た時刻を覚える TxnClient。セッション 1 つ (D1 の Sessions API の 1 本) に 1 つ。 */
export class SessionTxnClient implements TxnClient {
  private floor?: HlcBytes;

  constructor(
    private readonly inner: TxnClient,
    bookmark?: string | null,
  ) {
    this.floor = bookmarkTs(bookmark);
  }

  /** これまでに見た最も新しい時刻。 */
  get bookmark(): string | null {
    return this.floor ? bookmarkOf(this.floor) : null;
  }
  get runtime(): Runtime {
    return this.inner.runtime;
  }

  private observe(ts: HlcBytes) {
    if (!this.floor || compareHlc(ts, this.floor) > 0) this.floor = ts;
  }

  getCatalog(opts?: { fresh?: boolean }) {
    return this.inner.getCatalog(opts);
  }
  executeDdl(op: CatalogDdlMutation) {
    return this.inner.executeDdl(op);
  }
  async begin(
    opts: { readOnly?: boolean; minReadTs?: HlcBytes; behavior?: TxnBehavior; lockKeys?: readonly Uint8Array[] } = {},
  ): Promise<TxnHandle> {
    const { floor } = this;
    const min = opts.minReadTs && floor ? (compareHlc(opts.minReadTs, floor) > 0 ? opts.minReadTs : floor) : (opts.minReadTs ?? floor);
    const handle = await this.inner.begin({ ...opts, ...(min ? { minReadTs: min } : {}) });
    this.observe(handle.readTs);
    // 確定の時刻だけを横取りし、残りはそのまま渡す。
    return new Proxy(handle, {
      get: (target, prop) => {
        if (prop === "commit")
          return async () => {
            const res = await target.commit();
            this.observe(res.commitTs);
            return res;
          };
        const v = Reflect.get(target, prop, target);
        return typeof v === "function" ? v.bind(target) : v;
      },
    });
  }
}

export interface EngineExecutorOptions {
  readonly runtime: Runtime;
  /** CURRENT_TIMESTAMP などの時刻。既定は runtime.now。 */
  readonly nowMs?: () => number;
  readonly maxMemoryBytes?: number;
}

function engineFor(client: TxnClient, opts: EngineExecutorOptions) {
  return new SqlEngine(client, {
    nowMs: opts.nowMs ?? (() => opts.runtime.now()),
    ...(opts.maxMemoryBytes !== undefined ? { maxMemoryBytes: opts.maxMemoryBytes } : {}),
  });
}

/**
 * 実行層の結果の last_insert_rowid (SQLite の sqlite3_last_insert_rowid)。
 * 挿入のない文や WITHOUT ROWID 表では null (D1 は meta.last_row_id を 0、Hrana は last_insert_rowid を null にする)。
 */
export function lastInsertRowidOf(res: SqlQueryResult): bigint | null {
  const id = (res as { readonly lastInsertRowid?: bigint | number | null }).lastInsertRowid;
  if (id === undefined || id === null) return null;
  return typeof id === "bigint" ? id : BigInt(id);
}

async function run(engine: SqlEngine, stmt: WireStatement, session: SessionTxnClient, runtime: Runtime): Promise<WireResult> {
  const started = runtime.now();
  const { sql, params } = resolveStatement(stmt);
  const res: SqlQueryResult = await engine.execute(sql, params);
  return {
    columns: res.columns,
    rows: res.rows,
    changes: res.changes ?? 0,
    lastInsertRowid: lastInsertRowidOf(res),
    durationMs: Math.max(0, runtime.now() - started),
    bookmark: session.bookmark,
  };
}

/**
 * 接続 1 本の last_insert_rowid。SQLite と同じく、行を入れなかった文は前の値を変えずに返す (libSQL・D1 の結果もそうなって
 * いて、Drizzle は batch の UPDATE の結果にこの値を見る)。まだ 1 行も入れていない接続では null のままにする。
 */
class LastInsertRowid {
  private last: bigint | null = null;
  carry(r: WireResult): WireResult {
    if (r.lastInsertRowid !== null) this.last = r.lastInsertRowid;
    return this.last === r.lastInsertRowid ? r : { ...r, lastInsertRowid: this.last };
  }
}

export interface StatementDescription {
  readonly params: (string | null)[];
  readonly columns: string[];
  readonly isExplain: boolean;
  readonly isReadonly: boolean;
}

/** SqlEngine 1 つを接続として貸す。接続内の操作は単一の FIFO キューで直列化する (I2)。 */
export class EngineSession implements SqlSessionLike {
  private readonly engine: SqlEngine;
  private readonly session: SessionTxnClient;
  private readonly rowid = new LastInsertRowid();
  private queue: Promise<void> = Promise.resolve();
  private closed = false;
  private closePromise: Promise<void> | null = null;

  constructor(
    client: TxnClient,
    private readonly opts: EngineExecutorOptions,
    bookmark?: string | null,
  ) {
    this.session = new SessionTxnClient(client, bookmark);
    this.engine = engineFor(this.session, opts);
  }

  inTransaction() {
    return this.engine.inTransaction();
  }
  get bookmark() {
    return this.session.bookmark;
  }

  /**
   * 到着時点でのみ `closed` を検査して FIFO キューへ積む。
   * `close()` 前に投入済みの操作は最後まで実行し、途中の失敗は呼び出し元だけに返して後続を止めない。
   */
  private enqueue<T>(fn: () => Promise<T>): Promise<T> {
    if (this.closed) return Promise.reject(new DinfError("the session is closed", "SQLITE_MISUSE"));
    const pending = this.queue.then(fn, fn);
    this.queue = pending.then(
      () => undefined,
      () => undefined,
    );
    return pending;
  }

  execute(stmt: WireStatement) {
    return this.enqueue(async () => {
      const result = this.rowid.carry(await run(this.engine, stmt, this.session, this.opts.runtime));
      return { ...result, inTransaction: this.engine.inTransaction() };
    });
  }

  /** 文を実行せずに、引数の名前と結果の列を調べる (Hrana の describe)。 */
  describe(sql: string): Promise<StatementDescription> {
    return this.enqueue(async () => {
      const { names } = resolveStatement({ sql });
      const asts = parseSql(sql);
      if (asts.length !== 1) throw new DinfError("describe takes exactly one statement", "SQLITE_MISUSE");
      const { stmt, paramCount } = bindAstStatementWithMeta(asts[0], await this.engine.currentCatalog());
      const inner = stmt.kind === "explain" ? stmt.inner : stmt;
      const columns =
        stmt.kind === "explain" ? ["plan"] : inner.kind === "query" ? optimizeAndPlan(inner.plan, {}).schema.map((c) => c.name) : [];
      const params = Array.from({ length: Math.max(paramCount, names.length) }, (_, i) => names[i] ?? null);
      return { params, columns, isExplain: stmt.kind === "explain", isReadonly: stmt.kind === "query" || stmt.kind === "explain" };
    });
  }

  /** 文面に引数がない複数の文を順に流す (Hrana の sequence)。 */
  sequence(sql: string) {
    return this.enqueue(async () => {
      await this.engine.execute(sql);
    });
  }

  close(): Promise<void> {
    if (this.closePromise) return this.closePromise;
    this.closed = true;
    const finish = async () => {
      if (this.engine.inTransaction()) await this.engine.rollback().catch(() => {});
    };
    const pending = this.queue.then(finish, finish);
    this.queue = pending.then(
      () => undefined,
      () => undefined,
    );
    this.closePromise = pending;
    return pending;
  }
}

/** SqlEngine を使う実行者。client は同じ Worker の全セッションで共有してよい (写しは WorkerCache が持つ)。 */
export class EngineExecutor implements SqlExecutorLike {
  constructor(
    private readonly client: TxnClient,
    private readonly opts: EngineExecutorOptions,
  ) {}

  async execute(stmt: WireStatement, opts: ExecOptions = {}): Promise<WireResult> {
    const session = new EngineSession(this.client, this.opts, opts.bookmark);
    try {
      const result = await session.execute(stmt);
      if (result.inTransaction)
        throw new DinfError("a transaction cannot stay open on an autocommit call; open a session for it", "SQLITE_MISUSE");
      const { inTransaction: _, ...rest } = result;
      return rest;
    } finally {
      await session.close();
    }
  }

  async batch(stmts: readonly WireStatement[], opts: ExecOptions = {}): Promise<WireResult[]> {
    if (stmts.length === 0) return [];
    // 1 文だけなら自動確定と同じ原子性になる。DDL の 1 文も通せる。
    if (stmts.length === 1) return [await this.execute(stmts[0]!, opts)];
    const session = new SessionTxnClient(this.client, opts.bookmark);
    const engine = engineFor(session, this.opts);
    const out: WireResult[] = [];
    const rowid = new LastInsertRowid();
    await engine.begin();
    try {
      for (const stmt of stmts) {
        const r = await run(engine, stmt, session, this.opts.runtime);
        if (!engine.inTransaction()) throw new DinfError("a batch statement ended the batch transaction", "SQLITE_MISUSE");
        out.push(rowid.carry(r));
      }
      await engine.commit();
    } catch (e) {
      if (engine.inTransaction()) await engine.rollback().catch(() => {});
      throw e;
    }
    // 確定の時刻を、全ての結果の bookmark に載せる。
    const bookmark = session.bookmark;
    return out.map((r) => ({ ...r, bookmark: laterBookmark(r.bookmark, bookmark) }));
  }

  async openSession(opts: ExecOptions = {}): Promise<EngineSession> {
    return new EngineSession(this.client, this.opts, opts.bookmark);
  }
}
