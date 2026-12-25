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
import { ConflictError, SqlError, StaleSchemaError } from "../errors";
import { compareHlc, type HlcBytes } from "../hlc";
import { sleep, systemRuntime } from "../runtime";
import { asciiFold, sqlText, type SqlValue } from "../value";
import { bindAstStatementWithMeta } from "../sql/binder";
import { ConnectionState } from "../sql/connection-funcs";
import { optimizeAndPlan, optimizeLogicalPlan, type OptimizeOptions } from "../sql/optimizer";
import { withoutSubtype } from "../sql/json";
import { parseSql } from "../sql/parser";
import {
  formatLogicalPlan,
  formatPhysicalPlan,
  type BoundStatement,
} from "../sql/plan";
import { executeCreateTableAs, executeDelete, executeInsert, executeUpdate } from "./dml";
import { collectPlanRows, type ExecRuntime } from "./operators";

/** autocommit 文で StaleSchemaError を受けた際の最大自動再試行回数。 */
const MAX_STALE_SCHEMA_RETRIES = 3;
/** autocommit DML (INSERT/UPDATE/DELETE) の ConflictError 有界再試行上限と予算 (Q2d)。 */
const MAX_AUTOCOMMIT_DML_CONFLICT_RETRIES = 8;
const AUTOCOMMIT_DML_RETRY_BUDGET_MS = 5_000;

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
}

interface NamedSavepoint {
  readonly foldedName: string;
  readonly marker: number;
}

export class SqlEngine {
  private activeTxn: TxnHandle | null = null;
  private readonly savepoints: NamedSavepoint[] = [];
  private disableOptimizations: boolean;
  private readonly nowMsProvider?: () => number;
  private readonly maxMemoryBytes?: number;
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
    this.connection = new ConnectionState(client.runtime ?? systemRuntime);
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
    });
    this.savepoints.length = 0;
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
    const asts = parseSql(sql);
    if (asts.length === 0) return { columns: [], rows: [] };

    let lastResult: SqlQueryResult = { columns: [], rows: [] };
    let paramOffset = 0;

    for (const ast of asts) {
      if (this.activeTxn) {
        const txn = this.activeTxn;
        for (;;) {
          const { catalog } = txn;
          const { stmt, paramCount } = await this.bind(ast, catalog, (fresh, held) => {
            throw new StaleSchemaError(held, fresh);
          });
          const stmtParams =
            paramCount === 0 && paramOffset === 0
              ? params
              : params.slice(paramOffset, paramOffset + paramCount);
          try {
            lastResult = await this.executeBound(stmt, stmtParams, catalog);
          } catch (e) {
            // まだ何も読み書きしていない取引が、最初の DDL で最新の版に進んだ。以後は進まないので、束縛し直すのは 1 度で済む。
            if (stmt.kind === "create_table_as" && e instanceof StaleSchemaError && txn.catalog.schemaEpoch !== catalog.schemaEpoch) continue;
            throw e;
          }
          paramOffset += paramCount;
          break;
        }
        continue;
      }

      // autocommit 文: StaleSchemaError・読取専用 ConflictError・DML ConflictError を有界回数だけ再試行する。
      // CommitOutcomeUnknownError は ConflictError ではないため決して再試行しない (Q2d)。
      let attempt = 0;
      let conflicts = 0;
      let dmlConflicts = 0;
      const dmlStartedAtMs = this.client.runtime?.now() ?? 0;
      let pendingLockKeys: readonly Uint8Array[] | undefined;
      // やり直す文は、接続の状態も始めの値から見る。
      const connectionBefore = this.connection.save();
      for (;;) {
        connectionBefore.restore();
        const { stmt, paramCount, catalog } = await this.bind(ast, await this.client.getCatalog());
        const stmtParams =
          paramCount === 0 && paramOffset === 0
            ? params
            : params.slice(paramOffset, paramOffset + paramCount);
        try {
          lastResult = await this.executeBound(stmt, stmtParams, catalog, pendingLockKeys);
          paramOffset += paramCount;
          break;
        } catch (err) {
          if (stmt.kind === "query" && err instanceof ConflictError && !this.activeTxn && conflicts++ < 16) continue;
          const isDml = stmt.kind === "insert" || stmt.kind === "update" || stmt.kind === "delete" || stmt.kind === "create_table_as";
          if (isDml && err instanceof ConflictError && !this.activeTxn) {
            const rt = this.client.runtime;
            const withinBudget = !rt || rt.now() - dmlStartedAtMs < AUTOCOMMIT_DML_RETRY_BUDGET_MS;
            if (dmlConflicts < MAX_AUTOCOMMIT_DML_CONFLICT_RETRIES && withinBudget) {
              dmlConflicts++;
              if (err.conflictKeys?.length && stmt.kind !== "create_table_as") {
                pendingLockKeys = err.conflictKeys;
              } else if (rt) {
                const cap = Math.min(200, 5 * 2 ** Math.min(dmlConflicts, 6));
                await sleep(rt, Math.max(1, Math.round(cap * (0.5 + 0.5 * rt.random()))));
              }
              continue;
            }
          }
          if (
            err instanceof StaleSchemaError &&
            !this.activeTxn &&
            attempt < MAX_STALE_SCHEMA_RETRIES
          ) {
            attempt++;
            continue;
          }
          throw err;
        }
      }
    }
    // JSON の印は文の中だけのもので、結果には出さない。
    return { ...lastResult, rows: lastResult.rows.map((r) => r.map(withoutSubtype)) };
  }

  private async bind(
    ast: Parameters<typeof bindAstStatementWithMeta>[0],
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
      ...(this.maxMemoryBytes !== undefined ? { maxMemoryBytes: this.maxMemoryBytes } : {}),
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
    lockKeys?: readonly Uint8Array[],
  ): Promise<SqlQueryResult> {
    if (stmt.kind !== "rollback") {
      this.lastCommitFailed = false;
    }

    switch (stmt.kind) {
      case "begin":
        await this.begin({ behavior: stmt.behavior });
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
          const target = asciiFold(stmt.savepoint);
          let idx = -1;
          for (let i = this.savepoints.length - 1; i >= 0; i--) {
            if (this.savepoints[i]!.foldedName === target) {
              idx = i;
              break;
            }
          }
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
          this.activeTxn = await this.client.begin(
            minReadTs !== undefined ? { minReadTs } : undefined,
          );
        }
        const marker = this.activeTxn.createSavepoint();
        this.savepoints.push({ foldedName: asciiFold(stmt.name), marker });
        return { columns: [], rows: [] };
      }

      case "release": {
        if (!this.activeTxn) {
          throw new SqlError(`no such savepoint: ${stmt.name}`);
        }
        const target = asciiFold(stmt.name);
        let idx = -1;
        for (let i = this.savepoints.length - 1; i >= 0; i--) {
          if (this.savepoints[i]!.foldedName === target) {
            idx = i;
            break;
          }
        }
        if (idx < 0) throw new SqlError(`no such savepoint: ${stmt.name}`);
        this.savepoints.length = idx;
        return { columns: [], rows: [] };
      }

      case "ddl": {
        // 取引の中の DDL は、その取引の手元の版だけを変え、COMMIT で一度に公開する (Q9)。
        if (this.activeTxn) await this.activeTxn.stageDdl(stmt.mutation);
        else await this.client.executeDdl(stmt.mutation);
        return { columns: [], rows: [] };
      }

      case "create_table_as": {
        const optOpts = this.getOptOptions(params);
        if (this.activeTxn) {
          await executeCreateTableAs(stmt, this.activeTxn, bound, params, optOpts);
          return { columns: [], rows: [] };
        }
        const txn = await this.beginBound(bound, false);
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
          const txn = await this.beginBound(bound, false, lockKeys);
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
