// Cloudflare D1 と同じ形の入口 (D1Database・D1PreparedStatement・D1Result)。drizzle-orm/d1 にそのまま渡せる。
//
// 実行者 (SqlExecutorLike) の形だけに依るので、同じ isolate のエンジン (src/api/executor.ts) の上でも、Service Binding の
// 向こう (src/binding.ts) の上でも同じに動く。このファイルは実行層を import しない。
//
// D1Database 1 つは SQLite の接続 1 本にあたる。BEGIN か SAVEPOINT で取引を開くと、その D1Database の後の文は、取引が
// 終わるまで同じ接続で実行する (Drizzle の db.transaction() は prepare("begin").run() から始める)。並行する要求ごとに別の
// 取引を使うなら、要求ごとに D1Database を作るか、transaction(fn) を使う。

import type { SqlValue } from "../value";
import {
  DinfError,
  intModeOf,
  jsToSql,
  laterBookmark,
  leadingKeyword,
  opensTransaction,
  rowArrays,
  rowidOut,
  rowObjects,
  type IntMode,
  type JsValue,
  type SqlExecutorLike,
  type SqlSessionLike,
  type WireResult,
  type WireStatement,
} from "./wire";

export interface D1Meta {
  duration: number;
  changes: number;
  /** この接続 (batch・取引・自動確定の 1 文) が、rowid を持つ表へ最後に入れた行の rowid。まだ入れていなければ 0。 */
  last_row_id: number | bigint | string;
  changed_db: boolean;
  size_after: number;
  rows_read: number;
  rows_written: number;
  served_by: string;
}
export interface D1Result<T = Record<string, JsValue>> {
  success: true;
  results: T[];
  meta: D1Meta;
}
export interface D1ExecResult {
  count: number;
  duration: number;
}
export interface D1Options {
  /** 結果の INTEGER の形。既定 "number" (JS の数に正確に収まらない INTEGER は誤りにする)。 */
  readonly intMode?: IntMode;
  /** この時刻より前を読まない。withSession が渡す。 */
  readonly bookmark?: string | null;
}
/** D1 の Sessions API の制約。bookmark か、下限なしで始める 2 つの名前。 */
export type D1SessionConstraint = "first-primary" | "first-unconstrained" | (string & {});

function meta(r: WireResult, mode: IntMode): D1Meta {
  return {
    duration: r.durationMs,
    changes: r.changes,
    last_row_id: rowidOut(r.lastInsertRowid, mode) ?? (mode === "bigint" ? 0n : mode === "string" ? "0" : 0),
    changed_db: r.changes > 0,
    size_after: 0,
    rows_read: r.rows.length,
    rows_written: r.changes,
    served_by: "cf-d-infinity",
  };
}

function d1Result<T>(r: WireResult, mode: IntMode): D1Result<T> {
  return { success: true, results: rowObjects(r, mode) as T[], meta: meta(r, mode) };
}

/** 文が開いた取引を、終わるまで続ける接続。COMMIT が失敗して取引が終わった接続は、アプリが後始末に送る ROLLBACK だけを待つ (open = false)。 */
interface Pinned {
  session: SqlSessionLike;
  open: boolean;
}

export class D1PreparedStatement {
  /** @internal */
  constructor(
    private readonly db: D1Database,
    readonly sql: string,
    readonly params: readonly SqlValue[] = [],
  ) {}

  /** 値でない引数は、文を実行する前のここで (同期で) 断る。数の配列は D1 と同じく BLOB である。 */
  bind(...values: unknown[]): D1PreparedStatement {
    return new D1PreparedStatement(this.db, this.sql, values.map((v, i) => jsToSql(v, i, true)));
  }

  /** @internal */
  statement(): WireStatement {
    return { sql: this.sql, args: this.params };
  }

  /** 文を 1 つも含まない文面は、D1 と同じ誤りにする (空の結果を返すと、組み立てに失敗した SQL に気づけない)。 */
  private async execute(): Promise<WireResult> {
    if (this.sql.trim() === "") throw new DinfError("D1_ERROR: No SQL statements detected.", "SQLITE_ERROR");
    if (splitTopLevel(this.sql).length === 0) throw new DinfError("D1_ERROR: SQL code did not contain a statement.", "SQLITE_ERROR");
    return this.db.runStatement(this.statement());
  }

  async all<T = Record<string, JsValue>>(): Promise<D1Result<T>> {
    return d1Result<T>(await this.execute(), this.db.intMode);
  }
  async run<T = Record<string, JsValue>>(): Promise<D1Result<T>> {
    return this.all<T>();
  }
  /** 最初の行 (column を渡せばその列の値)。行がなければ null。column がない列なら D1 と同じく誤り。 */
  async first<T = Record<string, JsValue>>(column?: string): Promise<T | null> {
    const r = await this.execute();
    const row = rowObjects({ columns: r.columns, rows: r.rows.slice(0, 1) }, this.db.intMode)[0];
    if (!row) return null;
    if (column === undefined) return row as T;
    if (!Object.prototype.hasOwnProperty.call(row, column))
      throw new DinfError(`D1_COLUMN_NOTFOUND: Column not found (${column})`, "SQLITE_ERROR");
    return row[column] as T;
  }
  async raw<T = JsValue[]>(opts?: { columnNames?: boolean }): Promise<T[]> {
    const r = await this.execute();
    const values = rowArrays(r, this.db.intMode);
    return (opts?.columnNames ? [[...r.columns], ...values] : values) as T[];
  }
}

export class D1Database {
  readonly intMode: IntMode;
  private bookmark: string | null;
  private pinned: Pinned | null = null;

  constructor(
    private readonly executor: SqlExecutorLike,
    opts: D1Options = {},
  ) {
    this.intMode = intModeOf(opts.intMode);
    this.bookmark = opts.bookmark ?? null;
  }

  prepare(sql: string): D1PreparedStatement {
    if (typeof sql !== "string") throw new DinfError("prepare() takes the SQL text as a string", "SQLITE_MISUSE");
    return new D1PreparedStatement(this, sql);
  }

  private seen(r: WireResult) {
    this.bookmark = laterBookmark(this.bookmark, r.bookmark);
    return r;
  }

  /** @internal 1 文を実行する。開いた取引があればその接続で、取引を開く文なら新しい接続で、ほかは自動確定で。 */
  async runStatement(stmt: WireStatement, { opens = opensTransaction(stmt.sql), many = false } = {}): Promise<WireResult> {
    let pinned = await this.openPinned(leadingKeyword(stmt.sql) === "ROLLBACK");
    const opened = !pinned;
    if (!pinned && opens) {
      pinned = this.pinned = { session: await this.executor.openSession({ bookmark: this.bookmark }), open: true };
    }
    if (!pinned) return this.seen(await this.executor.execute(stmt, { bookmark: this.bookmark }));
    try {
      const r = await pinned.session.execute(stmt);
      if (!r.inTransaction) await this.unpin(pinned);
      return this.seen(r);
    } catch (e) {
      // 取引を開く文自体が失敗した接続は、何も持たないので返す。ほかの文の失敗は、SQLite と同じく取引を終わらせない (COMMIT を除く)。
      if (opened && !many) await this.unpin(pinned);
      else pinned.open = await Promise.resolve(pinned.session.inTransaction()).catch(() => false);
      throw e;
    }
  }

  /** 開いた取引の接続。取引の終わった接続は、ROLLBACK を受けるとき (rollback) のほかは返す。残すと、後の batch が 1 取引にならない。 */
  private async openPinned(rollback = false): Promise<Pinned | null> {
    const { pinned } = this;
    if (!pinned || pinned.open || rollback) return pinned;
    await this.unpin(pinned);
    return null;
  }

  private async unpin(pinned: Pinned) {
    if (this.pinned === pinned) this.pinned = null;
    await pinned.session.close();
  }

  /**
   * D1 と同じく全文を 1 取引で実行する。どれかが失敗すれば何も残さない。DDL も含めてよい (取引の手元の版だけを変え、
   * COMMIT で一度に公開する。Q9)。
   */
  async batch<T = Record<string, JsValue>>(statements: D1PreparedStatement[]): Promise<D1Result<T>[]> {
    if (!Array.isArray(statements)) throw new DinfError("batch() takes an array of prepared statements", "SQLITE_MISUSE");
    const stmts = statements.map((s, i) => {
      if (!(s instanceof D1PreparedStatement))
        throw new DinfError(`statement ${i + 1} is not a prepared statement made by prepare()`, "SQLITE_MISUSE");
      return s.statement();
    });
    if (await this.openPinned()) {
      // 開いた取引の中の batch は、その取引に含める (SQLite の接続と同じ)。
      const out: D1Result<T>[] = [];
      for (const s of stmts) out.push(d1Result<T>(await this.runStatement(s), this.intMode));
      return out;
    }
    const results = await this.executor.batch(stmts, { bookmark: this.bookmark });
    return results.map((r) => d1Result<T>(this.seen(r), this.intMode));
  }

  /**
   * 引数のない文を順に実行する (取引にはしない。D1 と同じ)。全文を 1 つの要求で送る。文面が BEGIN から COMMIT までを含めば、
   * その取引は batch と同じく、競合しても始めからやり直される。
   */
  async exec(sql: string): Promise<D1ExecResult> {
    if (typeof sql !== "string") throw new DinfError("exec() takes the SQL text as a string", "SQLITE_MISUSE");
    const parts = splitTopLevel(sql);
    if (parts.length === 0) return { count: 0, duration: 0 };
    const r = await this.runStatement({ sql }, { opens: parts.some(opensTransaction), many: parts.length > 1 });
    return { count: parts.length, duration: r.durationMs };
  }

  /** D1 の Sessions API。bookmark はこの DB の時刻 (16 進の HLC)。ほかの値は下限なしで始める。 */
  withSession(constraintOrBookmark?: D1SessionConstraint): D1DatabaseSession {
    const start =
      constraintOrBookmark === undefined || constraintOrBookmark === "first-primary" || constraintOrBookmark === "first-unconstrained"
        ? this.bookmark
        : laterBookmark(this.bookmark, constraintOrBookmark);
    return new D1DatabaseSession(this.executor, { intMode: this.intMode, bookmark: start });
  }

  /** fn を 1 つの取引で実行する。fn が投げたら巻き戻す。再試行はしない。 */
  async transaction<T>(fn: (tx: D1Database) => Promise<T>, behavior: "DEFERRED" | "IMMEDIATE" = "DEFERRED"): Promise<T> {
    const tx = new D1Database(this.executor, { intMode: this.intMode, bookmark: this.bookmark });
    await tx.prepare(`BEGIN ${behavior}`).run();
    try {
      const out = await fn(tx);
      await tx.prepare("COMMIT").run();
      this.bookmark = laterBookmark(this.bookmark, tx.bookmark);
      return out;
    } catch (e) {
      if (tx.pinned) {
        await tx.prepare("ROLLBACK").run().catch(() => {});
        if (tx.pinned) await tx.unpin(tx.pinned);
      }
      throw e;
    }
  }

  /** D1 の dump は廃止された API で、ここでも提供しない。 */
  async dump(): Promise<ArrayBuffer> {
    throw new DinfError("unsupported: dump()", "UNSUPPORTED");
  }

  /** @internal */
  get currentBookmark() {
    return this.bookmark;
  }
}

/** D1 の D1DatabaseSession と同じ形。getBookmark が、このセッションで見た最も新しい時刻を返す。 */
export class D1DatabaseSession extends D1Database {
  getBookmark(): string | null {
    return this.currentBookmark;
  }
}

/**
 * 文面を最上位の `;` で切る (引用と注釈の中の `;` は切らない)。字句解析器を持ち込まないための最小の読み手で、
 * 誤った字句は切らずにそのまま残し、実行層の構文解析に断らせる。
 */
function splitTopLevel(sql: string): string[] {
  const parts: string[] = [];
  let from = 0;
  let i = 0;
  let content = false;
  const n = sql.length;
  while (i < n) {
    const c = sql[i]!;
    if (c === "-" && sql[i + 1] === "-") {
      const nl = sql.indexOf("\n", i);
      i = nl < 0 ? n : nl + 1;
      continue;
    }
    if (c === "/" && sql[i + 1] === "*") {
      const end = sql.indexOf("*/", i + 2);
      i = end < 0 ? n : end + 2;
      continue;
    }
    if (c === "'" || c === '"' || c === "`" || c === "[") {
      const close = c === "[" ? "]" : c;
      let j = i + 1;
      for (; j < n; j++) {
        if (sql[j] === close) {
          if (close !== "]" && sql[j + 1] === close) {
            j++;
            continue;
          }
          break;
        }
      }
      i = j + 1;
      content = true;
      continue;
    }
    if (c === ";") {
      if (content) parts.push(sql.slice(from, i));
      from = i + 1;
      content = false;
      i++;
      continue;
    }
    if (!/\s/.test(c)) content = true;
    i++;
  }
  if (content) parts.push(sql.slice(from));
  return parts;
}
