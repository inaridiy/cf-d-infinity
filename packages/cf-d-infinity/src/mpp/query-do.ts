// 分散問い合わせ 1 つの協調側 QueryDO (I7、Q8)。どの試行の出力を使うかと、利用者への答えを、1 つに決めて覚える。
//
// - Map の実行は何度やり直してもよい。空いている勝者の枠を最初に確保した試行だけが残り、後から変わらない。
// - Reduce に渡すのは、全タスクの勝者が揃った後の、勝者の出力だけ。
// - 成功・失敗・取消は、running から 1 度だけ選ぶ。結果も同じトランザクションで書くので、再起動しても、誰が何度尋ねても
//   同じ答えになる。終わった瞬間に、動いている Reduce は公開する権利を失う。
// - 試行は Exchange に書く前に自分のキーを届け出る。書いたまま消えた試行も、回収した後に届いた PUT も、LIST せずに消せる。
//
// メモリには何も持たない。判断に使うのは常に SQLite の行なので、再起動の前後で振る舞いは変わらない。

import { ResourceLimitError } from "../errors";
import type { Clock } from "../hlc";
import type { R2BucketBackend } from "../r2/r2-backend";
import { inChunks } from "../r2/wal-sst";
import { MAX_SQLITE_VALUE_BYTES, type SqliteKvBackend, type SqlRow } from "../storage/backend";
import { deliver } from "../txn/txdo";
import type { AttemptId, EvalFailure, MppFaults, TaskId } from "./exchange";

/** 答えを残す期間。この間は、同じ queryId の問い合わせに最初と同じ答えを返す。遅れて届く PUT もこの間に回収し終える。 */
export const QUERY_RETENTION_MS = 60 * 60_000;
/** 結果の大きさの上限。QueryDO への 1 回の RPC (32 MiB) に収める。 */
export const MAX_RESULT_BYTES = 24 * 1024 * 1024;
const RESULT_CHUNK_BYTES = 1 << 20;

/** 勝者の出力の在りか。 */
export interface ExchangeInput extends AttemptId {
  readonly key: string;
}
export type QueryAnswer =
  | { readonly state: "running" }
  /** inputs は、結果に実際に使った出力を書いた試行。 */
  | { readonly state: "completed"; readonly result: Uint8Array; readonly inputs: readonly AttemptId[] }
  | { readonly state: "failed"; readonly error: EvalFailure }
  | { readonly state: "cancelled" };
export interface QueryProgress {
  readonly answer: QueryAnswer;
  /** 問い合わせの中身。QueryDO は解釈しない。 */
  readonly spec: Uint8Array;
  /** まだ勝者のいないタスク。 */
  readonly missing: readonly TaskId[];
}
/** Reduce を始めてよいかの答え。token は、公開の権利を持つ 1 つの実行を表す。 */
export type ReduceGrant =
  | { readonly status: "granted"; readonly spec: Uint8Array; readonly inputs: readonly ExchangeInput[] }
  | { readonly status: "waiting"; readonly missing: readonly TaskId[] }
  | { readonly status: "ended"; readonly answer: QueryAnswer };

export class QueryDO {
  constructor(
    private readonly db: SqliteKvBackend,
    private readonly clock: Clock,
    private readonly faults: MppFaults = {},
  ) {
    db.transactionSync(() => {
      // stages は段ごとのタスクの数。ended_at_ms は終端の状態になった時刻。
      db.exec(`CREATE TABLE IF NOT EXISTS queries(query_id TEXT PRIMARY KEY, state TEXT NOT NULL, spec BLOB NOT NULL,
        stages TEXT NOT NULL, deadline_ms INTEGER NOT NULL, reduce_token TEXT, detail TEXT, ended_at_ms INTEGER)`);
      db.exec(`CREATE TABLE IF NOT EXISTS task_winners(query_id TEXT, stage_id INTEGER, task_id INTEGER,
        winning_attempt_id TEXT NOT NULL, exchange_key TEXT NOT NULL, PRIMARY KEY(query_id,stage_id,task_id))`);
      // stored は、書き終えたと本人が知らせたこと。それまでは、いつ PUT が届いてもおかしくない。
      db.exec(`CREATE TABLE IF NOT EXISTS attempt_objects(query_id TEXT, stage_id INTEGER, task_id INTEGER, attempt_id TEXT,
        exchange_key TEXT NOT NULL, stored INTEGER NOT NULL, PRIMARY KEY(query_id,stage_id,task_id,attempt_id))`);
      db.exec("CREATE TABLE IF NOT EXISTS query_results(query_id TEXT, idx INTEGER, data BLOB NOT NULL, PRIMARY KEY(query_id,idx))");
    });
  }

  private atomic<T>(fn: () => T): T {
    return this.db.transactionSync(fn);
  }
  private query(queryId: string): SqlRow | undefined {
    return this.db.exec("SELECT * FROM queries WHERE query_id=?", queryId)[0];
  }
  private answerOf(row: SqlRow): QueryAnswer {
    const detail = () => JSON.parse(row.detail as string);
    switch (row.state) {
      case "completed": {
        const chunks = this.db.exec("SELECT data FROM query_results WHERE query_id=? ORDER BY idx", row.query_id!);
        const parts = chunks.map((c) => c.data as Uint8Array);
        const result = new Uint8Array(parts.reduce((n, p) => n + p.length, 0));
        let at = 0;
        for (const p of parts) {
          result.set(p, at);
          at += p.length;
        }
        return { state: "completed", result, inputs: detail() };
      }
      case "failed":
        return { state: "failed", error: detail() };
      case "cancelled":
        return { state: "cancelled" };
      default:
        return { state: "running" };
    }
  }
  private winners(queryId: string): ExchangeInput[] {
    return this.db.exec("SELECT * FROM task_winners WHERE query_id=? ORDER BY stage_id,task_id", queryId).map((r) => ({
      queryId,
      stageId: r.stage_id as number,
      taskId: r.task_id as number,
      attemptId: r.winning_attempt_id as string,
      key: r.exchange_key as string,
    }));
  }
  private missing(row: SqlRow): TaskId[] {
    const queryId = row.query_id as string;
    const won = new Set(this.winners(queryId).map((w) => w.stageId + "/" + w.taskId));
    return (JSON.parse(row.stages as string) as number[]).flatMap((count, stageId) =>
      Array.from({ length: count }, (_, taskId) => ({ queryId, stageId, taskId })).filter(
        (t) => !won.has(t.stageId + "/" + t.taskId),
      ),
    );
  }

  /** 問い合わせを始める。同じ queryId が既にあれば中身は変えず、最初に始めたものの進みを返す。 */
  beginQuery(queryId: string, spec: Uint8Array, stages: readonly number[], deadlineMs: number): QueryProgress {
    if (spec.length > MAX_SQLITE_VALUE_BYTES - 1024) throw new ResourceLimitError("the query plan is too large");
    return this.atomic(() => {
      this.db.exec(
        "INSERT OR IGNORE INTO queries VALUES(?,'running',?,?,?,NULL,NULL,NULL)",
        queryId, spec, JSON.stringify(stages), deadlineMs,
      );
      return this.progress(queryId)!;
    });
  }
  /** 協調側が消えた後に、別の協調側が続きから始めるための全て。 */
  progress(queryId: string): QueryProgress | null {
    const row = this.query(queryId);
    return row ? { answer: this.answerOf(row), spec: row.spec as Uint8Array, missing: this.missing(row) } : null;
  }

  // ---- Map ----

  /** 試行がこれから書くキーを届け出る。もう出力が要らなければ false を返し、試行は何も書かずに終わる。 */
  registerAttempt(queryId: string, stageId: number, taskId: number, attemptId: string, exchangeKey: string): boolean {
    return this.atomic(() => {
      const row = this.query(queryId);
      if (row?.state !== "running") return false;
      if (!this.missing(row).some((t) => t.stageId === stageId && t.taskId === taskId)) return false;
      this.db.exec("INSERT OR IGNORE INTO attempt_objects VALUES(?,?,?,?,?,0)", queryId, stageId, taskId, attemptId, exchangeKey);
      return true;
    });
  }
  /**
   * 試行が書き終えた。空いている枠なら勝者にし、そのタスクの勝者を返す。何度届いても、後から別の試行が届いても、
   * 決まった勝者は変わらない。終わった問い合わせでは null を返す。
   */
  registerAttemptCommit(queryId: string, stageId: number, taskId: number, attemptId: string, exchangeKey: string): string | null {
    return this.atomic(() => {
      const known = this.db.exec(
        "SELECT 1 FROM attempt_objects WHERE query_id=? AND stage_id=? AND task_id=? AND attempt_id=?",
        queryId, stageId, taskId, attemptId,
      );
      this.db.exec(
        "UPDATE attempt_objects SET stored=1 WHERE query_id=? AND stage_id=? AND task_id=? AND attempt_id=?",
        queryId, stageId, taskId, attemptId,
      );
      if (known.length && this.query(queryId)?.state === "running")
        this.db.exec("INSERT OR IGNORE INTO task_winners VALUES(?,?,?,?,?)", queryId, stageId, taskId, attemptId, exchangeKey);
      const winner = this.db.exec(
        "SELECT winning_attempt_id AS id FROM task_winners WHERE query_id=? AND stage_id=? AND task_id=?",
        queryId, stageId, taskId,
      )[0];
      return (winner?.id as string | undefined) ?? null;
    });
  }

  // ---- Reduce ----

  /** token の実行に公開の権利を渡す。前の実行は途中で止まったとみなし、その権利を取り消す。 */
  startReduce(queryId: string, token: string): ReduceGrant {
    return this.atomic(() => {
      const row = this.query(queryId);
      if (!row) return { status: "ended", answer: { state: "cancelled" } };
      if (row.state !== "running") return { status: "ended", answer: this.answerOf(row) };
      const missing = this.missing(row);
      const winners = this.winners(queryId);
      if (missing.length && !(this.faults.publishBeforeAllTasks && winners.length)) return { status: "waiting", missing };
      this.db.exec("UPDATE queries SET reduce_token=? WHERE query_id=?", token, queryId);
      const inputs = this.faults.doubleCountRetry ? this.storedAttempts(queryId) : winners;
      return { status: "granted", spec: row.spec as Uint8Array, inputs };
    });
  }
  private storedAttempts(queryId: string): ExchangeInput[] {
    return this.db
      .exec("SELECT * FROM attempt_objects WHERE query_id=? AND stored=1 ORDER BY stage_id,task_id,attempt_id", queryId)
      .map((r) => ({
        queryId,
        stageId: r.stage_id as number,
        taskId: r.task_id as number,
        attemptId: r.attempt_id as string,
        key: r.exchange_key as string,
      }));
  }

  // ---- 終端 ----

  /** running から終端へ 1 度だけ移す。既に終わっていれば、書かずにその答えを返す。 */
  private close(queryId: string, state: "completed" | "failed" | "cancelled", detail: unknown, write?: () => void): QueryAnswer {
    const row = this.query(queryId);
    if (!row) return { state: "cancelled" };
    if (row.state === "running") {
      write?.();
      this.db.exec(
        "UPDATE queries SET state=?,detail=?,reduce_token=NULL,ended_at_ms=? WHERE query_id=?",
        state, detail === undefined ? null : JSON.stringify(detail), this.clock.now(), queryId,
      );
    }
    return this.answerOf(this.query(queryId)!);
  }
  /** Reduce の結果を公開する。権利を失った実行の結果は捨て、そのときの答えを返す。 */
  publishResult(queryId: string, token: string, result: Uint8Array, inputs: readonly AttemptId[]): QueryAnswer {
    if (result.length > MAX_RESULT_BYTES)
      throw new ResourceLimitError(`the query result is too large (${result.length} > ${MAX_RESULT_BYTES} bytes)`);
    return this.atomic(() => {
      const row = this.query(queryId);
      if (row?.state === "running" && row.reduce_token !== token) return { state: "running" };
      const from = inputs.map(({ stageId, taskId, attemptId }) => ({ queryId, stageId, taskId, attemptId }));
      return this.close(queryId, "completed", from, () => {
        for (let i = 0; i * RESULT_CHUNK_BYTES < result.length; i++) {
          const chunk = result.slice(i * RESULT_CHUNK_BYTES, (i + 1) * RESULT_CHUNK_BYTES);
          this.db.exec("INSERT INTO query_results VALUES(?,?,?)", queryId, i, chunk);
        }
      });
    });
  }
  failQuery(queryId: string, error: EvalFailure): QueryAnswer {
    return this.atomic(() => this.close(queryId, "failed", error));
  }
  cancelQuery(queryId: string): QueryAnswer {
    return this.atomic(() => this.close(queryId, "cancelled", undefined));
  }

  // ---- Exchange の回収 ----

  /**
   * 今消してよい出力。終わった問い合わせでは全て、続いている間は勝者の決まったタスクの敗者だけ。勝者のいないタスクには、
   * 完了の知らせだけが遅れている出力があり得るので触れない。
   */
  private garbage(queryId: string): SqlRow[] {
    const row = this.query(queryId);
    if (!row) return [];
    if (row.state !== "running") return this.db.exec("SELECT * FROM attempt_objects WHERE query_id=?", queryId);
    return this.db.exec(
      `SELECT a.* FROM attempt_objects a JOIN task_winners w USING(query_id,stage_id,task_id)
        WHERE query_id=? ${this.faults.gcActiveAttempt && row.reduce_token !== null ? "" : "AND a.attempt_id<>w.winning_attempt_id"}`,
      queryId,
    );
  }
  /**
   * 要らなくなった出力を R2 から消す。何度呼んでもよい。まだ書き終えたと聞いていない試行は、消した後に PUT が届くことが
   * あるので覚えておく。pending が 0 になるまで呼べば、遅れて届いた分も残らない。
   */
  async gcQueryExchange(queryId: string, r2: R2BucketBackend): Promise<{ deleted: number; pending: number }> {
    const dead = this.garbage(queryId);
    await inChunks(dead, (row) => deliver(() => r2.delete(row.exchange_key as string)));
    return this.atomic(() => {
      for (const { stage_id, task_id, attempt_id, stored } of dead)
        if (stored)
          this.db.exec(
            "DELETE FROM attempt_objects WHERE query_id=? AND stage_id=? AND task_id=? AND attempt_id=?",
            queryId, stage_id!, task_id!, attempt_id!,
          );
      const left = this.db.exec("SELECT count(*) AS n FROM attempt_objects WHERE query_id=?", queryId)[0]!;
      return { deleted: dead.length, pending: left.n as number };
    });
  }
  /**
   * QueryDO のアラームが行う保守の 1 回分。期限を過ぎても終わらない問い合わせを失敗にし、要らない出力を回収し、保持期間を
   * 過ぎた答えを忘れる。返り値が 0 になれば、この DO には何も残っていない。
   */
  async maintain(r2: R2BucketBackend, retentionMs = QUERY_RETENTION_MS): Promise<number> {
    const now = this.clock.now();
    for (const { query_id } of this.db.exec("SELECT query_id FROM queries WHERE state='running' AND deadline_ms<=?", now))
      this.failQuery(query_id as string, { message: "the distributed query timed out", code: "SQLITE_INTERRUPT" });
    for (const { query_id } of this.db.exec("SELECT query_id FROM queries ORDER BY query_id"))
      await this.gcQueryExchange(query_id as string, r2);
    return this.atomic(() => {
      for (const { query_id } of this.db.exec("SELECT query_id FROM queries WHERE ended_at_ms<=?", now - retentionMs))
        for (const table of ["queries", "task_winners", "attempt_objects", "query_results"])
          this.db.exec(`DELETE FROM ${table} WHERE query_id=?`, query_id!);
      return this.db.exec("SELECT count(*) AS n FROM queries")[0]!.n as number;
    });
  }
}

type QueryMethod =
  | "beginQuery"
  | "progress"
  | "registerAttempt"
  | "registerAttemptCommit"
  | "startReduce"
  | "publishResult"
  | "failQuery"
  | "cancelQuery";
export type QueryRpc = {
  [K in QueryMethod]: (...args: Parameters<QueryDO[K]>) => Promise<ReturnType<QueryDO[K]>>;
} & {
  gcQueryExchange(queryId: string): Promise<{ deleted: number; pending: number }>;
};
