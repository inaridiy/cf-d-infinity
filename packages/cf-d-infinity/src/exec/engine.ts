// D∞ v2 SQL 実行エンジンファサード (`SqlEngine`)。
//
// 設計:
// - `contracts/phase1.ts` の `TxnClient` / `TxnHandle` だけを通して動作し、
//   DO RPC / 2PC / WAL の内部を一切知らない (Lane 1-A との完全な疎結合)。
// - 暗黙 autocommit 文、明示 `BEGIN .. COMMIT / ROLLBACK`、`SAVEPOINT / ROLLBACK TO / RELEASE`、
//   DDL、`EXPLAIN / EXPLAIN QUERY PLAN`、複数文バッチ実行をサポートする。
// - `run(sql, params)` は `test/oracle/sqlite-oracle.ts` の `SqlEngine` インタフェースを満たし、
//   `sqllogictest` (`runSlt`) をそのまま厳密差分検証できる。

import type { CatalogSnapshot, TxnBehavior, TxnClient, TxnHandle } from "../contracts/phase1";
import { SqlError, StaleSchemaError } from "../errors";
import { compareHlc, type HlcBytes } from "../hlc";
import { systemRuntime, type Runtime } from "../runtime";
import { asciiFold, sqlText, type SqlValue } from "../value";
import { bindAstStatementWithMeta } from "../sql/binder";
import { ConnectionState } from "../sql/connection-funcs";
import { optimizeAndPlan, optimizeLogicalPlan, type OptimizeOptions } from "../sql/optimizer";
import type { ExecFaults } from "../sql/optimizer-logical";
import { withoutSubtype } from "../sql/json";
import { parseSql } from "../sql/parser";
import {
  formatLogicalPlan,
  formatPhysicalPlan,
  type BoundStatement,
} from "../sql/plan";
import { BATCH_PREFETCH_MAX_STATEMENTS, PROBE_CONNECTION, prefetchBatch, type ProbeRun } from "./batch-prefetch";
import { executeCreateTableAs, executeDelete, executeInsert, executeUpdate } from "./dml";
import { collectPlanRows, type ExecRuntime } from "./operators";
import { Unit, type Position, type UnitFaults } from "./unit-retry";

export interface SqlQueryResult {
  readonly columns: string[];
  readonly rows: SqlValue[][];
  readonly changes?: number;
  /** INSERT が最後に入れた行の rowid。INSERT 以外の文では未指定、入れた行がないか rowid のない表なら null。 */
  readonly lastInsertRowid?: bigint | null;
}

export interface SqlEngineOptions {
  /** true のときオプティマイザの全最適化を無効化する (等価性テスト用)。 */
  readonly disableOptimizations?: boolean;
  /** 決定的な時刻供給源 (CURRENT_DATE/TIME/TIMESTAMP 用)。 */
  readonly nowMs?: () => number;
  /** ブロッキング演算子・Coprocessor 状態・DML バッファのメモリ上限 (バイト)。 */
  readonly maxMemoryBytes?: number;
  /** 項目を束で読んで条件に当てる読み方の、束の大きさ (OptimizeOptions.orderedFilter)。試験が小さい表で、束を重ねる道と切り替わる道を通すのに使う。 */
  readonly orderedFilter?: OptimizeOptions["orderedFilter"];
  /** 内部結合を読み始める表の選び直しを、試験が切り替える (OptimizeOptions.joinStart)。 */
  readonly joinStart?: OptimizeOptions["joinStart"];
  /**
   * false にすると、束の先読み (batch-prefetch.ts) をしない。答えは同じで、往復が文の数に比例する。先読みの効き目を測る試験と、
   * 先読みを疑うときの切り分けに使う。
   */
  readonly batchPrefetch?: boolean;
  readonly faults?: UnitFaults & BatchPrefetchFaults & ExecFaults;
}

export interface BatchPrefetchFaults {
  /** 束の先読みの RPC が失敗する (鍵を集めた後で投げる)。先読みは捨てられ、文は今までどおりに読む。 */
  batchPrefetchFails?: boolean;
}

/** 1 つの要求の中の 1 段。文面に文が複数あれば順に実行し、最後の文の結果を段の結果とする。 */
export interface RequestStep {
  /** この段を実行するか。省けば必ず実行する。 */
  readonly when?: () => boolean;
  readonly statement: () => { readonly sql: string; readonly params?: readonly SqlValue[] };
  readonly succeeded?: (result: SqlQueryResult) => void;
  /** 失敗を受け取って次の段へ進む。省くか投げれば、要求はそこで止まる。 */
  readonly failed?: (error: unknown) => void;
  /** 段がやり直しになった。前の回の結果を捨てる。 */
  readonly restarted?: () => void;
  /**
   * 指定があれば、この段の文が取引を終えることと、続いた keepsTransaction の段の始まりより前からある SAVEPOINT へ戻ることや
   * 閉じることを、実行する前にこの誤りで断る (D1 の batch)。
   */
  readonly keepsTransaction?: () => Error;
}

type Ast = Parameters<typeof bindAstStatementWithMeta>[0];
interface StepText {
  readonly asts: readonly Ast[];
  readonly params: readonly SqlValue[];
}
/** 取引を必ず終える文か (確定するか、全体を巻き戻す)。 */
const endsTransaction = (ast: Ast) =>
  ast.type === "commit_transaction_stmt" || (ast.type === "rollback_transaction_stmt" && !ast.savepoint);
/** 取引を終えるかもしれない文か。SAVEPOINT を閉じる文は、それが最も外側なら取引を終える。 */
const mayEndTransaction = (ast: Ast) => endsTransaction(ast) || ast.type === "release_savepoint_stmt";

interface NamedSavepoint {
  readonly foldedName: string;
  readonly marker: number;
}

export class SqlEngine {
  private activeTxn: TxnHandle | null = null;
  private readonly savepoints: NamedSavepoint[] = [];
  /** 開いている取引が、BEGIN でなく SAVEPOINT で始まったか。その最も外側を RELEASE すると確定する (SQLite の isTransactionSavepoint)。 */
  private openedBySavepoint = false;
  private disableOptimizations: boolean;
  private readonly nowMsProvider?: () => number;
  private readonly maxMemoryBytes?: number;
  private readonly orderedFilter?: OptimizeOptions["orderedFilter"];
  private readonly joinStart?: OptimizeOptions["joinStart"];
  private readonly runtime: Runtime;
  private readonly faults: UnitFaults & BatchPrefetchFaults & ExecFaults;
  private readonly batchPrefetch: boolean;
  /** セッション内の直近確定時刻 (causal read-your-own-commits 用 minReadTs)。 */
  private lastCommitTs?: HlcBytes;
  /** changes()・last_insert_rowid()・random() の見るもの。この SqlEngine が 1 本の接続である。 */
  private readonly connection: ConnectionState;
  /** 直前の明示 COMMIT が失敗して自動ロールバック済みである場合 true。 */
  private lastCommitFailed = false;

  constructor(
    private readonly client: TxnClient,
    opts: SqlEngineOptions = {},
  ) {
    this.disableOptimizations = Boolean(opts.disableOptimizations);
    this.nowMsProvider = opts.nowMs;
    this.maxMemoryBytes = opts.maxMemoryBytes;
    this.orderedFilter = opts.orderedFilter;
    this.joinStart = opts.joinStart;
    this.runtime = client.runtime ?? systemRuntime;
    this.faults = opts.faults ?? {};
    this.batchPrefetch = opts.batchPrefetch !== false;
    this.connection = new ConnectionState(this.runtime);
  }

  /** この接続が最後に入れた行の rowid (SQLite の sqlite3_last_insert_rowid)。まだ 1 行も入れていなければ null。 */
  get lastInsertRowid(): bigint | null {
    return this.connection.lastInsertRowid;
  }

  /** テスト用: 最適化の有効/無効を動的に切り替える。 */
  setDisableOptimizations(disabled: boolean): void {
    this.disableOptimizations = disabled;
  }

  inTransaction(): boolean {
    return this.activeTxn !== null;
  }

  /** 開いた取引があればその未確定カタログ (staged DDL を含む)、なければ公開中のカタログを返す。 */
  currentCatalog(): Promise<CatalogSnapshot> {
    return this.activeTxn ? Promise.resolve(this.activeTxn.catalog) : this.client.getCatalog();
  }

  private recordCommitTs(ts: HlcBytes): void {
    if (!this.lastCommitTs || compareHlc(ts, this.lastCommitTs) > 0) {
      this.lastCommitTs = ts;
    }
  }

  private effectiveMinReadTs(requested?: HlcBytes): HlcBytes | undefined {
    if (!requested) return this.lastCommitTs;
    if (!this.lastCommitTs) return requested;
    return compareHlc(requested, this.lastCommitTs) >= 0 ? requested : this.lastCommitTs;
  }

  async begin(opts?: {
    readOnly?: boolean;
    behavior?: TxnBehavior;
    minReadTs?: HlcBytes;
    lockKeys?: readonly Uint8Array[];
  }): Promise<void> {
    if (this.activeTxn) {
      throw new SqlError("cannot start a transaction within a transaction");
    }
    this.lastCommitFailed = false;
    const minReadTs = this.effectiveMinReadTs(opts?.minReadTs);
    this.activeTxn = await this.client.begin({
      ...(opts?.readOnly !== undefined ? { readOnly: opts.readOnly } : {}),
      ...(opts?.behavior !== undefined ? { behavior: opts.behavior } : {}),
      ...(minReadTs !== undefined ? { minReadTs } : {}),
      ...(opts?.lockKeys?.length ? { lockKeys: opts.lockKeys } : {}),
    });
    this.savepoints.length = 0;
    this.openedBySavepoint = false;
  }

  async commit(): Promise<void> {
    if (!this.activeTxn) {
      throw new SqlError("cannot commit - no transaction is active");
    }
    const txn = this.activeTxn;
    this.activeTxn = null;
    this.savepoints.length = 0;
    try {
      const res = await txn.commit();
      this.lastCommitFailed = false;
      this.recordCommitTs(res.commitTs);
    } catch (err) {
      // 契約: TxnHandle.commit() が失敗した場合は内部で自動的にロールバック済み。
      // 直後にアプリケーションが定型エラー処理で `ROLLBACK` を送っても安全に受理する。
      this.lastCommitFailed = true;
      throw err;
    }
  }

  async rollback(): Promise<void> {
    if (!this.activeTxn) {
      if (this.lastCommitFailed) {
        this.lastCommitFailed = false;
        return;
      }
      throw new SqlError("cannot rollback - no transaction is active");
    }
    const txn = this.activeTxn;
    this.activeTxn = null;
    this.savepoints.length = 0;
    this.lastCommitFailed = false;
    await txn.rollback();
  }

  /** 論理計画・物理計画の人間可読なダンプを返す (デバッグ・テスト用)。 */
  async explain(
    sql: string,
    params: readonly SqlValue[] = [],
  ): Promise<{ logical: string; physical: string }> {
    const asts = parseSql(sql);
    if (asts.length !== 1) throw new SqlError("explain expects a single SQL statement");
    const catalog = this.activeTxn ? this.activeTxn.catalog : await this.client.getCatalog();
    const { stmt } = this.activeTxn
      ? await this.bind(asts[0]!, catalog, (fresh, held) => {
          throw new StaleSchemaError(held, fresh);
        })
      : await this.bind(asts[0]!, catalog);
    return this.formatExplain(stmt, params);
  }

  /** `test/oracle/sqlite-oracle.ts` の `SqlEngine.run` 互換入口。 */
  async run(sql: string, params: readonly SqlValue[] = []): Promise<SqlQueryResult> {
    return this.execute(sql, params);
  }

  /** 1 本以上の SQL 文を実行し、最後の文の結果を返す。 */
  async execute(sql: string, params: readonly SqlValue[] = []): Promise<SqlQueryResult> {
    let result: SqlQueryResult = { columns: [], rows: [] };
    await this.runSteps([{ statement: () => ({ sql, params }), succeeded: (r) => (result = r) }]);
    return result;
  }

  /**
   * 1 つの要求 (1 つの文面、D1 の batch、Hrana の batch) を実行する。やり直しは全てここで行う (Q2e)。
   *
   * 段の文は、取引の外ならそれぞれが 1 つの単位で、BEGIN (か SAVEPOINT) から COMMIT までは全体で 1 つの単位になる。境目は接続の
   * 状態で決める。取引が閉じた時点で単位は決着し、確定した文を 2 度実行することはない。要求の前から開いていた取引は、前の
   * 要求の答えを利用者が既に見ているので、単位にならず、やり直さない。要求の中で終わらない取引もやり直さない。
   */
  async runSteps(steps: readonly RequestStep[]): Promise<void> {
    const texts: StepText[] = [];
    const textOf = (step: number) => {
      if (!texts[step]) {
        const { sql, params = [] } = steps[step]!.statement();
        texts[step] = { asts: parseSql(sql), params };
      }
      return texts[step]!;
    };
    /** at の文か、その後ろに、取引を終える文があるか。 */
    const endsWithin = (at: Position) => {
      for (let step = at.step; step < steps.length; step++) {
        try {
          if (textOf(step).asts.slice(step === at.step ? at.stmt : 0).some(mayEndTransaction)) return true;
        } catch {
          // 読めない段は実行もできない。
        }
      }
      return false;
    };

    /** 先読みを済ませた所 (その取引で、この位置の手前まで)。 */
    let ahead: { readonly txn: TxnHandle; readonly step: number; readonly stmt: number } | null = null;
    /** 1 つの窓で空実行する文の数。行の大きい表で窓が途中で切れたら、次の窓は、読めた数の 2 倍までにする (空実行を無駄にしない)。 */
    let reach = BATCH_PREFETCH_MAX_STATEMENTS;
    /**
     * 開いている取引の中で、from から続く文の読む鍵を先に読む (batch-prefetch.ts)。窓は、取引の制御と DDL、束縛できない文、
     * 読めない段の手前まで。先読みは答えも誤りも変えない: 失敗は捨てて、文が自分で読む。
     */
    const prefetch = async (from: Position) => {
      const txn = this.activeTxn;
      if (!txn || txn.readOnly || !this.batchPrefetch || this.disableOptimizations) return;
      if (ahead?.txn === txn && (from.step < ahead.step || (from.step === ahead.step && from.stmt < ahead.stmt))) return;
      const runs: ProbeRun[] = [];
      /** runs と同じ並びの、その文の位置。 */
      const starts: { step: number; stmt: number }[] = [];
      let end = { step: from.step, stmt: from.stmt };
      window: for (let step = from.step; step < steps.length; step++) {
        let text: StepText;
        try {
          text = textOf(step);
        } catch {
          break;
        }
        let offset = step === from.step ? from.paramOffset : 0;
        for (let i = step === from.step ? from.stmt : 0; i < text.asts.length; i++) {
          end = { step, stmt: i };
          const probe = runs.length < reach ? this.probeOf(text.asts[i]!, text.params, offset, txn) : null;
          if (!probe) break window;
          if (probe.run) {
            runs.push(probe.run);
            starts.push(end);
          }
          offset += probe.paramCount;
        }
        end = { step: step + 1, stmt: 0 };
      }
      // 窓の終わりの文 (COMMIT など) では、もう 1 度ここへ来ても何もしない。その次の文から、新しい窓を始める。
      ahead = { txn, step: end.step, stmt: end.stmt + (end.step === from.step && end.stmt === from.stmt ? 1 : 0) };
      if (runs.length < 2) return;
      const done = await prefetchBatch(txn, runs, this.faults).catch(() => runs.length);
      if (done >= runs.length) reach = BATCH_PREFETCH_MAX_STATEMENTS;
      // 鍵の数か値の大きさの上限で止まったら、続きの文から次の窓を始める。
      else if (done > 0) [ahead, reach] = [{ txn, ...starts[done]! }, Math.max(2, done * 2)];
      // 最初の文の値も覚えられなかった (取引が覚えない大きさの行)。この要求では、もう先読みしない。
      else ahead = { txn, step: steps.length, stmt: 0 };
    };

    let at: Position = { step: 0, stmt: 0, paramOffset: 0 };
    let last: SqlQueryResult = { columns: [], rows: [] };
    let unit: Unit | null = null;
    /** 続いた keepsTransaction の段が始まったときに、開いていた SAVEPOINT の数。 */
    let outerSavepoints = 0;
    const next = () => {
      at = { step: at.step + 1, stmt: 0, paramOffset: 0 };
      last = { columns: [], rows: [] };
    };
    while (at.step < steps.length) {
      const step = steps[at.step]!;
      if (at.stmt === 0 && step.when && !step.when()) {
        next();
        continue;
      }
      if (at.stmt === 0 && step.keepsTransaction && !steps[at.step - 1]?.keepsTransaction) outerSavepoints = this.savepoints.length;
      try {
        const { asts, params } = textOf(at.step);
        if (at.stmt < asts.length) {
          if (step.keepsTransaction && this.leaves(asts[at.stmt]!, outerSavepoints)) throw step.keepsTransaction();
          if (!this.activeTxn || this.faults.retryOpenTransaction) unit ??= new Unit(at, this.connection, this.runtime, this.faults);
          await prefetch(at);
          const { result, paramCount } = await this.runStatement(asts[at.stmt]!, params, at.paramOffset, unit);
          last = result;
          at = { step: at.step, stmt: at.stmt + 1, paramOffset: at.paramOffset + paramCount };
          if (!this.activeTxn) unit = null;
          if (at.stmt < asts.length) continue;
        }
      } catch (e) {
        if (unit && (!this.activeTxn || endsWithin(at)) && (await unit.again(e))) {
          if (this.activeTxn) await this.rollback().catch(() => {});
          const from: Position = this.faults.restartRequest ? { step: 0, stmt: 0, paramOffset: 0 } : unit.start;
          if (!this.faults.staleStepResults) for (let i = from.step; i <= at.step; i++) steps[i]!.restarted?.();
          at = from;
          continue;
        }
        if (!this.activeTxn) unit = null;
        if (!step.failed) throw e;
        step.failed(e);
        next();
        continue;
      }
      // JSON の印は文の中だけのもので、結果には出さない。
      step.succeeded?.({ ...last, rows: last.rows.map((r) => r.map(withoutSubtype)) });
      next();
    }
  }

  /** 取引を終えるか、外側の outer 個の SAVEPOINT のどれかへ戻るか、それを閉じる文か。 */
  private leaves(ast: Ast, outer: number): boolean {
    if (endsTransaction(ast)) return true;
    const at = ast.type === "release_savepoint_stmt" ? ast : ast.type === "rollback_transaction_stmt" ? ast.savepoint : undefined;
    if (!at) return false;
    const idx = this.savepointIndex(at.savepoint.name as string);
    return idx >= 0 && idx < outer;
  }

  /** その名前の SAVEPOINT のうち、最も内側のものの位置。なければ -1。 */
  private savepointIndex(name: string): number {
    const target = asciiFold(name);
    return this.savepoints.findLastIndex((s) => s.foldedName === target);
  }

  private async runStatement(
    ast: Ast,
    params: readonly SqlValue[],
    offset: number,
    unit: Unit | null,
  ): Promise<{ result: SqlQueryResult; paramCount: number }> {
    for (;;) {
      const txn = this.activeTxn;
      const { stmt, paramCount, catalog } = txn
        ? await this.bind(ast, txn.catalog, (fresh, held) => {
            throw new StaleSchemaError(held, fresh);
          })
        : await this.bind(ast, await this.client.getCatalog());
      const own = paramCount === 0 && offset === 0 ? params : params.slice(offset, offset + paramCount);
      try {
        return { result: await this.executeBound(stmt, own, catalog, unit), paramCount };
      } catch (e) {
        // まだ何も読み書きしていない取引が、最初の DDL で最新の版に進んだ。以後は進まないので、束縛し直すのは 1 度で済む。
        if ((stmt.kind === "ddl" || stmt.kind === "create_table_as") && e instanceof StaleSchemaError && txn && txn.catalog.schemaEpoch !== catalog.schemaEpoch) continue;
        throw e;
      }
    }
  }

  /**
   * 束の先読みのために、文 ast を取引 txn の版に束縛して、空実行の仕方を返す。窓の終わりになる文 (取引の制御、DDL、束縛できない文)
   * は null。先読みしない形の文 (TRIGGER のある表、INSERT … SELECT、FTS5 の表) は、run が null。
   */
  private probeOf(ast: Ast, params: readonly SqlValue[], offset: number, txn: TxnHandle): { run: ProbeRun | null; paramCount: number } | null {
    let bound: ReturnType<typeof bindAstStatementWithMeta>;
    try {
      bound = bindAstStatementWithMeta(ast, txn.catalog);
    } catch {
      return null;
    }
    const { stmt, paramCount } = bound;
    if (stmt.kind !== "query" && stmt.kind !== "insert" && stmt.kind !== "update" && stmt.kind !== "delete") return null;
    if (stmt.kind !== "query" && (stmt.triggers || stmt.table.fts)) return { run: null, paramCount };
    if (stmt.kind === "insert" && ((!stmt.defaultValues && stmt.source?.kind !== "values") || stmt.upserts.some((u) => u.triggers))) return { run: null, paramCount };
    const own = paramCount === 0 && offset === 0 ? params : params.slice(offset, offset + paramCount);
    const run: ProbeRun = async (probe) => {
      const optOpts = { ...this.getOptOptions(own), connection: PROBE_CONNECTION };
      if (stmt.kind === "insert") await executeInsert(stmt, probe, own, optOpts, optOpts.nowMs);
      else if (stmt.kind === "update") await executeUpdate(stmt, probe, own, optOpts, optOpts.nowMs);
      else if (stmt.kind === "delete") await executeDelete(stmt, probe, own, optOpts, optOpts.nowMs);
      else {
        const rt: ExecRuntime = { txn: probe, params: own, nowMs: optOpts.nowMs, optOptions: optOpts, maxMemoryBytes: this.maxMemoryBytes, uncorrelatedCache: new Map() };
        await collectPlanRows(optimizeAndPlan(stmt.plan, optOpts), rt);
      }
    };
    return { run, paramCount };
  }

  private async bind(
    ast: Ast,
    catalog: CatalogSnapshot,
    onNewer?: (fresh: number, held: number) => never,
  ) {
    try {
      return { ...bindAstStatementWithMeta(ast, catalog), catalog };
    } catch (e) {
      const fresh = await this.client.getCatalog({ fresh: true });
      // 取引の中で DDL を実行していれば、手元の版は公開中の版より 1 つ先にある。
      if (fresh.schemaEpoch <= catalog.schemaEpoch) throw e;
      onNewer?.(fresh.schemaEpoch, catalog.schemaEpoch);
      return { ...bindAstStatementWithMeta(ast, fresh), catalog: fresh };
    }
  }

  /**
   * autocommit の 1 文のために取引を始める。束縛の後で同じ Worker のカタログが新しくなっていれば、束縛からやり直させる。
   * 古い版の索引の一覧から作った書込集合が新しい epoch を名乗ると、Region の検査を通って索引エントリを取りこぼす。
   */
  private async beginBound(
    bound: CatalogSnapshot,
    readOnly: boolean,
    lockKeys?: readonly Uint8Array[],
  ): Promise<TxnHandle> {
    const minReadTs = this.effectiveMinReadTs();
    const txn = await this.client.begin({
      readOnly,
      ...(minReadTs !== undefined ? { minReadTs } : {}),
      ...(lockKeys?.length ? { lockKeys } : {}),
    });
    if (txn.catalog.schemaEpoch === bound.schemaEpoch) return txn;
    await txn.rollback();
    throw new StaleSchemaError(bound.schemaEpoch, txn.catalog.schemaEpoch);
  }

  private getOptOptions(params: readonly SqlValue[]): OptimizeOptions {
    return {
      params,
      nowMs: this.nowMsProvider?.(),
      connection: this.connection,
      disableOptimizations: this.disableOptimizations,
      ...(this.faults.lateTopNThroughFilter || this.faults.lateTopNIgnoresOffset ? { execFaults: this.faults } : {}),
      ...(this.maxMemoryBytes !== undefined ? { maxMemoryBytes: this.maxMemoryBytes } : {}),
      ...(this.orderedFilter !== undefined ? { orderedFilter: this.orderedFilter } : {}),
      ...(this.joinStart !== undefined ? { joinStart: this.joinStart } : {}),
    };
  }

  private formatExplain(
    stmt: BoundStatement,
    params: readonly SqlValue[],
  ): { logical: string; physical: string } {
    const optOpts = this.getOptOptions(params);
    if (stmt.kind === "explain") {
      return this.formatExplain(stmt.inner, params);
    }
    if (stmt.kind === "create_table_as" && stmt.source) {
      return this.formatExplain({ kind: "query", plan: stmt.source }, params);
    }
    if (stmt.kind === "query") {
      const optLogical = optimizeLogicalPlan(stmt.plan, optOpts);
      const phys = optimizeAndPlan(stmt.plan, optOpts);
      return {
        logical: formatLogicalPlan(optLogical),
        physical: formatPhysicalPlan(phys),
      };
    }
    return {
      logical: `${stmt.kind.toUpperCase()}`,
      physical: `${stmt.kind.toUpperCase()}`,
    };
  }

  private async executeBound(
    stmt: BoundStatement,
    params: readonly SqlValue[],
    bound: CatalogSnapshot,
    unit: Unit | null,
  ): Promise<SqlQueryResult> {
    if (stmt.kind !== "rollback") {
      this.lastCommitFailed = false;
    }

    switch (stmt.kind) {
      case "begin":
        await this.begin({ behavior: stmt.behavior, lockKeys: unit?.lockKeys });
        return { columns: [], rows: [] };

      case "commit":
        await this.commit();
        return { columns: [], rows: [] };

      case "rollback": {
        if (stmt.savepoint !== undefined) {
          this.lastCommitFailed = false;
          if (!this.activeTxn) {
            throw new SqlError(`no such savepoint: ${stmt.savepoint}`);
          }
          const idx = this.savepointIndex(stmt.savepoint);
          if (idx < 0) throw new SqlError(`no such savepoint: ${stmt.savepoint}`);
          const sp = this.savepoints[idx]!;
          this.activeTxn.rollbackToSavepoint(sp.marker);
          // SQLite: ROLLBACK TO sp は sp 自身は残し、それより内側の savepoint を破棄する。
          this.savepoints.length = idx + 1;
          return { columns: [], rows: [] };
        }
        await this.rollback();
        return { columns: [], rows: [] };
      }

      case "savepoint": {
        if (!this.activeTxn) {
          const minReadTs = this.effectiveMinReadTs();
          this.activeTxn = await this.client.begin({
            ...(minReadTs !== undefined ? { minReadTs } : {}),
            ...(unit?.lockKeys.length ? { lockKeys: unit.lockKeys } : {}),
          });
          this.openedBySavepoint = true;
        }
        const marker = this.activeTxn.createSavepoint();
        this.savepoints.push({ foldedName: asciiFold(stmt.name), marker });
        return { columns: [], rows: [] };
      }

      case "release": {
        if (!this.activeTxn) {
          throw new SqlError(`no such savepoint: ${stmt.name}`);
        }
        const idx = this.savepointIndex(stmt.name);
        if (idx < 0) throw new SqlError(`no such savepoint: ${stmt.name}`);
        // 失敗したときの扱いも COMMIT と同じで、取引は巻き戻って終わっている。
        if (idx === 0 && this.openedBySavepoint) await this.commit();
        else {
          this.activeTxn.releaseSavepoint(this.savepoints[idx]!.marker);
          this.savepoints.length = idx;
        }
        return { columns: [], rows: [] };
      }

      case "ddl": {
        // 取引の中の DDL は、その取引の手元の版だけを変え、COMMIT で一度に公開する (Q9)。
        if (this.activeTxn) await this.activeTxn.stageDdl(stmt.mutation);
        else if (unit) await unit.runDdl(stmt.mutation, (op, requestId) => this.client.executeDdl(op, { requestId }));
        else await this.client.executeDdl(stmt.mutation);
        return { columns: [], rows: [] };
      }

      case "create_table_as": {
        const optOpts = this.getOptOptions(params);
        if (this.activeTxn) {
          await executeCreateTableAs(stmt, this.activeTxn, bound, params, optOpts);
          return { columns: [], rows: [] };
        }
        const txn = await this.beginBound(bound, false, unit?.lockKeys);
        try {
          await executeCreateTableAs(stmt, txn, bound, params, optOpts);
          this.recordCommitTs((await txn.commit()).commitTs);
          return { columns: [], rows: [] };
        } catch (err) {
          await txn.rollback().catch(() => {});
          throw err;
        }
      }

      case "maintenance":
        if (stmt.vacuum && this.activeTxn) throw new SqlError("cannot VACUUM from within a transaction");
        return { columns: [], rows: [] };

      case "explain": {
        const exp = this.formatExplain(stmt.inner, params);
        const lines = stmt.queryPlan
          ? exp.physical.split("\n")
          : [
              "-- LOGICAL --",
              ...exp.logical.split("\n"),
              "-- PHYSICAL --",
              ...exp.physical.split("\n"),
            ];
        return {
          columns: ["plan"],
          rows: lines.map((line) => [sqlText(line)]),
        };
      }

      case "query": {
        const optOpts = this.getOptOptions(params);
        const phys = optimizeAndPlan(stmt.plan, optOpts);
        const columns = phys.schema.map((c) => c.name);
        if (this.activeTxn) {
          const rt: ExecRuntime = {
            txn: this.activeTxn,
            params,
            nowMs: optOpts.nowMs,
            optOptions: optOpts,
            maxMemoryBytes: this.maxMemoryBytes,
            uncorrelatedCache: new Map(),
          };
          const rows = await collectPlanRows(phys, rt);
          return { columns, rows };
        }
        const txn = await this.beginBound(bound, true);
        try {
          const rt: ExecRuntime = {
            txn,
            params,
            nowMs: optOpts.nowMs,
            optOptions: optOpts,
            maxMemoryBytes: this.maxMemoryBytes,
            uncorrelatedCache: new Map(),
          };
          const rows = await collectPlanRows(phys, rt);
          const res = await txn.commit();
          this.recordCommitTs(res.commitTs);
          return { columns, rows };
        } catch (err) {
          await txn.rollback().catch(() => {});
          throw err;
        }
      }

      case "insert":
      case "update":
      case "delete": {
        const optOpts = this.getOptOptions(params);
        const runDml = async (txn: TxnHandle): Promise<SqlQueryResult> => {
          const res =
            stmt.kind === "insert"
              ? await executeInsert(stmt, txn, params, optOpts, optOpts.nowMs)
              : stmt.kind === "update"
                ? await executeUpdate(stmt, txn, params, optOpts, optOpts.nowMs)
                : await executeDelete(stmt, txn, params, optOpts, optOpts.nowMs);
          return {
            columns: res.columns,
            rows: res.rows,
            changes: res.changes,
            ...(res.lastInsertRowid !== undefined ? { lastInsertRowid: res.lastInsertRowid } : {}),
          };
        };

        const { connection } = this;
        // SQLite と同じく、文が終わってから数を替える (RETURNING の中の changes() は前の文の数)。失敗した文では 0 になる。
        const counted = (res: SqlQueryResult): SqlQueryResult => {
          connection.changes = BigInt(res.changes ?? 0);
          connection.totalChanges += connection.changes;
          return res;
        };
        try {
          if (this.activeTxn) return counted(await runDml(this.activeTxn));
          const txn = await this.beginBound(bound, false, unit?.lockKeys);
          try {
            const res = await runDml(txn);
            const commitRes = await txn.commit();
            this.recordCommitTs(commitRes.commitTs);
            return counted(res);
          } catch (err) {
            await txn.rollback().catch(() => {});
            throw err;
          }
        } catch (err) {
          connection.changes = 0n;
          throw err;
        }
      }
    }
  }
}
