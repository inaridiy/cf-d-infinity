// 論理ダンプの読み込み: SQL のファイルを、届いた分から文に分けて、D∞ のデータベースへ流す。
//
// ここは文の送り方だけを決める。送り先 (LoadTarget) は、CLI では Service Binding の向こうの DinfDatabase、試験では同じ
// プロセスのエンジンである。
//
// - 行を入れる文 (INSERT・UPDATE・DELETE) は、束にして 1 つの取引で送る (batch)。束は文の数と大きさで切るので、1 回の確定が
//   Region の上限 (16 MiB) に届かない。束が失敗したら、その束の文を 1 つずつ送り直す: 束は全部か無かなので、何も入って
//   いない。大きさのせいで失敗した束はそれで通り、文のせいなら、その文で止まって名前を挙げられる。
// - literal だけの 1 行の INSERT は、値を束縛の引数にして送る。同じ表の行は同じ文面になり、12 MiB の BLOB も 16 進の文面
//   (2 倍の大きさ) にせずに運べる。
// - 定義を変える文は、束を送り切ってから、1 つずつ自動確定で送る。取引の中の CREATE INDEX は、索引の全部を 1 回の確定に
//   載せる (16 MiB の上限に掛かる) が、取引の外なら、ページに分けて作る。
// - ファイルの BEGIN と COMMIT は実行しない。`sqlite3 .dump` は全体を 1 つの取引に包むが、D∞ の 1 つの取引には入らない。
//   読み込みは、途中で止まると、そこまでの文が入ったまま残る。空のデータベースにしか読み込まないのは、そのためである。
// - `sqlite_sequence` への INSERT は、表の採番の位置を進める操作に読み替える (D∞ にその表はない)。

import type { WireStatement } from "../api/wire";
import { asciiFold, type SqlValue } from "../value";
import { insertOf, leadingWords, StatementSplitter, type SplitStatement } from "./statements";

export interface LoadTarget {
  /** 表・VIEW・トリガ・索引の数 (sqlite_master の行の数)。 */
  objects(): Promise<number>;
  /** 1 文を自動確定で実行する。 */
  execute(stmt: WireStatement): Promise<void>;
  /** 全文を 1 つの取引で実行する。1 文でも失敗すれば、何も残さない。 */
  batch(stmts: readonly WireStatement[]): Promise<void>;
  /** 表 table が自動で採番する rowid を、after より後にする。 */
  raiseRowid(table: string, after: bigint): Promise<void>;
}

export interface LoadOptions {
  /** 表のあるデータベースにも読み込む。 */
  readonly force?: boolean;
  /** 1 つの束に入れる文の数と、文面と値の大きさの上限。 */
  readonly batchStatements?: number;
  readonly batchBytes?: number;
}
export interface LoadSummary {
  /** 実行した文の数 (読み替えた文を含む)。 */
  readonly statements: number;
  /** 束の数。 */
  readonly batches: number;
  /** 実行しなかった文の種類と数。 */
  readonly skipped: Readonly<Record<string, number>>;
}

/** 読み込みを止めた誤り。どの文かを持つ。 */
export class LoadError extends Error {
  constructor(
    message: string,
    /** 文の番号 (1 から) と、その文が始まる行。 */
    readonly statement: number,
    readonly line: number,
    readonly sql: string,
    readonly code?: string,
  ) {
    super(message);
    this.name = "LoadError";
  }
}

export const DEFAULT_BATCH_STATEMENTS = 256;
export const DEFAULT_BATCH_BYTES = 1 << 20;

/** 文の文面の、誤りに載せる先頭。 */
const excerpt = (sql: string) => {
  const text = sql.trim().replace(/\s+/g, " ");
  return text.length > 160 ? `${text.slice(0, 160)}…` : text;
};
const sizeOf = (v: SqlValue): number => (v === null ? 1 : v.tag === "text" ? v.value.length * 2 : v.tag === "blob" ? v.value.length : 8);

interface Queued {
  readonly stmt: WireStatement;
  readonly at: SplitStatement;
  readonly ordinal: number;
}

export class Loader {
  private readonly splitter = new StatementSplitter();
  private queue: Queued[] = [];
  private queuedBytes = 0;
  private seen = 0;
  private statements = 0;
  private batches = 0;
  private readonly skipped: Record<string, number> = {};
  private checked = false;

  constructor(
    private readonly target: LoadTarget,
    private readonly options: LoadOptions = {},
  ) {}

  /** ファイルの続きを渡す。終わった文を送る (束が埋まった分まで)。 */
  async push(text: string): Promise<void> {
    for (const s of this.splitter.push(text)) await this.statement(s);
  }
  /** ファイルの終わり。残りを送って、数を返す。 */
  async finish(): Promise<LoadSummary> {
    for (const s of this.splitter.end()) await this.statement(s);
    await this.flush();
    return { statements: this.statements, batches: this.batches, skipped: this.skipped };
  }

  private skip(kind: string) {
    this.skipped[kind] = (this.skipped[kind] ?? 0) + 1;
  }
  private fail(e: unknown, at: SplitStatement, ordinal: number): never {
    const { message, code } = e as { message?: string; code?: string };
    throw new LoadError(`statement ${ordinal} (line ${at.line}) failed: ${message ?? String(e)}\n  ${excerpt(at.sql)}`, ordinal, at.line, at.sql, code);
  }

  private async statement(at: SplitStatement): Promise<void> {
    const ordinal = ++this.seen;
    if (!this.checked) {
      // 最初の文を送る前に 1 度だけ確かめる。2 度読み込むと、行が 2 倍になる。
      this.checked = true;
      if (!this.options.force && (await this.target.objects()) > 0)
        throw new LoadError(
          "the database already has tables; load into an empty database (a new DINF_DO_NAME_PREFIX), or pass --force to add to this one",
          ordinal, at.line, at.sql, "SQLITE_MISUSE",
        );
    }
    const [first = "", second = "", third = ""] = leadingWords(at.sql, 3);
    switch (first) {
      case "":
        // 語で始まらない文 (括弧で始まる SELECT など) は、そのまま送る。
        return this.alone(at, ordinal);
      case "BEGIN":
      case "COMMIT":
      case "END":
        return this.skip("transaction control");
      case "ROLLBACK":
        if (second === "TO") break;
        await this.flush();
        throw new LoadError(
          `statement ${ordinal} (line ${at.line}) is ROLLBACK: the file was written by a dump that met an error, so it is not a full copy. The statements before it were loaded`,
          ordinal, at.line, at.sql, "SQLITE_MISUSE",
        );
      case "INSERT":
      case "REPLACE": {
        const insert = insertOf(at.sql);
        const table = insert ? asciiFold(insert.table) : "";
        if (table === "sqlite_sequence") return this.sequence(at, ordinal, insert);
        if (/^sqlite_stat[1-4]$/.test(table)) return this.skip("sqlite_stat rows");
        return this.enqueue(insert && "args" in insert ? { sql: insert.sql, args: insert.args } : { sql: at.sql }, at, ordinal);
      }
      case "DELETE":
        // `sqlite3 .dump` は、番号を入れ直す前に sqlite_sequence を空にする。
        if (second === "FROM" && (third === "SQLITE_SEQUENCE" || /^SQLITE_STAT[1-4]$/.test(third))) return this.skip("sqlite_sequence and sqlite_stat deletes");
        return this.enqueue({ sql: at.sql }, at, ordinal);
      case "UPDATE":
        return this.enqueue({ sql: at.sql }, at, ordinal);
      case "ANALYZE":
        // D∞ は統計を持たない。
        return this.skip("ANALYZE");
    }
    return this.alone(at, ordinal);
  }

  /** `INSERT INTO sqlite_sequence VALUES('表', 番号)` を、採番の位置を進める操作にする。 */
  private async sequence(at: SplitStatement, ordinal: number, insert: ReturnType<typeof insertOf>): Promise<void> {
    const args = insert && "args" in insert ? insert.args : [];
    const [name, seq] = args;
    if (args.length !== 2 || name?.tag !== "text" || seq?.tag !== "int")
      this.fail(new Error("a row of sqlite_sequence must be written as VALUES('table', number)"), at, ordinal);
    await this.flush();
    try {
      await this.target.raiseRowid(name.value, seq.value);
    } catch (e) {
      this.fail(e, at, ordinal);
    }
    this.statements++;
  }

  private async enqueue(stmt: WireStatement, at: SplitStatement, ordinal: number): Promise<void> {
    const { batchStatements = DEFAULT_BATCH_STATEMENTS, batchBytes = DEFAULT_BATCH_BYTES } = this.options;
    const bytes = stmt.sql.length * 2 + (stmt.args ?? []).reduce((n, v) => n + sizeOf(v), 0);
    // 大きい文は、それだけの束にする。
    if (this.queue.length && this.queuedBytes + bytes > batchBytes) await this.flush();
    this.queue.push({ stmt, at, ordinal });
    this.queuedBytes += bytes;
    if (this.queue.length >= batchStatements || this.queuedBytes >= batchBytes) await this.flush();
  }

  private async alone(at: SplitStatement, ordinal: number): Promise<void> {
    await this.flush();
    try {
      await this.target.execute({ sql: at.sql });
    } catch (e) {
      this.fail(e, at, ordinal);
    }
    this.statements++;
  }

  private async flush(): Promise<void> {
    const queue = this.queue;
    if (!queue.length) return;
    this.queue = [];
    this.queuedBytes = 0;
    this.batches++;
    try {
      await this.target.batch(queue.map((q) => q.stmt));
    } catch (e) {
      const first = queue[0]!;
      const last = queue.at(-1)!;
      // 確定したかどうか分からない束を送り直すと、行が 2 倍になる。
      if ((e as { code?: string }).code === "COMMIT_OUTCOME_UNKNOWN" && queue.length > 1)
        throw new LoadError(
          `statements ${first.ordinal} to ${last.ordinal} (from line ${first.at.line}) were sent as one transaction and its outcome is unknown: ${(e as Error).message}\n  They may or may not be in the database. The statements before them are`,
          first.ordinal, first.at.line, first.at.sql, "COMMIT_OUTCOME_UNKNOWN",
        );
      if (queue.length === 1) this.fail(e, first.at, first.ordinal);
      for (const q of queue) {
        try {
          await this.target.batch([q.stmt]);
        } catch (single) {
          this.fail(single, q.at, q.ordinal);
        }
        this.statements++;
      }
      return;
    }
    this.statements += queue.length;
  }
}
