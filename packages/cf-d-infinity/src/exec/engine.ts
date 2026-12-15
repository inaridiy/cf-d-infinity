// D∞ v2 SQL 実行エンジンファサード (`SqlEngine`)。
//
// 設計:
// - `contracts/phase1.ts` の `TxnClient` / `TxnHandle` だけを通して動作し、
//   DO RPC / 2PC / WAL の内部を一切知らない (Lane 1-A との完全な疎結合)。
// - 暗黙 autocommit 文、明示 `BEGIN .. COMMIT / ROLLBACK`、`SAVEPOINT / ROLLBACK TO / RELEASE`、
//   DDL、`EXPLAIN / EXPLAIN QUERY PLAN`、複数文バッチ実行をサポートする。
// - `run(sql, params)` は `test/oracle/sqlite-oracle.ts` の `SqlEngine` インタフェースを満たし、
//   `sqllogictest` (`runSlt`) をそのまま厳密差分検証できる。

import type { TxnClient, TxnHandle } from "../contracts/phase1";
import { SqlError, UnsupportedError } from "../errors";
import { asciiFold, sqlText, type SqlValue } from "../value";
import { bindAstStatement } from "../sql/binder";
import { optimizeAndPlan, optimizeLogicalPlan, type OptimizeOptions } from "../sql/optimizer";
import { parseSql } from "../sql/parser";
import {
  formatLogicalPlan,
  formatPhysicalPlan,
  type BoundStatement,
} from "../sql/plan";
import { executeDelete, executeInsert, executeUpdate } from "./dml";
import { collectPlanRows, type ExecRuntime } from "./operators";

export interface SqlQueryResult {
  readonly columns: string[];
  readonly rows: SqlValue[][];
  readonly changes?: number;
}

export interface SqlEngineOptions {
  /** true のときオプティマイザの全最適化を無効化する (等価性テスト用)。 */
  readonly disableOptimizations?: boolean;
  /** 決定的な時刻供給源 (CURRENT_DATE/TIME/TIMESTAMP 用)。 */
  readonly nowMs?: () => number;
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

  constructor(
    private readonly client: TxnClient,
    opts: SqlEngineOptions = {},
  ) {
    this.disableOptimizations = Boolean(opts.disableOptimizations);
    this.nowMsProvider = opts.nowMs;
  }

  /** テスト用: 最適化の有効/無効を動的に切り替える。 */
  setDisableOptimizations(disabled: boolean): void {
    this.disableOptimizations = disabled;
  }

  inTransaction(): boolean {
    return this.activeTxn !== null;
  }

  async begin(opts?: { readOnly?: boolean }): Promise<void> {
    if (this.activeTxn) {
      throw new SqlError("cannot start a transaction within a transaction");
    }
    this.activeTxn = await this.client.begin(opts);
    this.savepoints.length = 0;
  }

  async commit(): Promise<void> {
    if (!this.activeTxn) {
      throw new SqlError("cannot commit - no transaction is active");
    }
    const txn = this.activeTxn;
    this.activeTxn = null;
    this.savepoints.length = 0;
    await txn.commit();
  }

  async rollback(): Promise<void> {
    if (!this.activeTxn) {
      throw new SqlError("cannot rollback - no transaction is active");
    }
    const txn = this.activeTxn;
    this.activeTxn = null;
    this.savepoints.length = 0;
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
    const stmt = bindAstStatement(asts[0]!, catalog);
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
    for (const ast of asts) {
      const catalog = this.activeTxn ? this.activeTxn.catalog : await this.client.getCatalog();
      const stmt = bindAstStatement(ast, catalog);
      lastResult = await this.executeBound(stmt, params);
    }
    return lastResult;
  }

  private getOptOptions(params: readonly SqlValue[]): OptimizeOptions {
    return {
      params,
      nowMs: this.nowMsProvider?.(),
      disableOptimizations: this.disableOptimizations,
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
  ): Promise<SqlQueryResult> {
    switch (stmt.kind) {
      case "begin":
        await this.begin();
        return { columns: [], rows: [] };

      case "commit":
        await this.commit();
        return { columns: [], rows: [] };

      case "rollback": {
        if (stmt.savepoint !== undefined) {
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
          this.activeTxn = await this.client.begin();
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
        if (this.activeTxn) {
          throw new UnsupportedError("DDL inside an explicit transaction");
        }
        await this.client.executeDdl(stmt.mutation);
        return { columns: [], rows: [] };
      }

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
            uncorrelatedCache: new Map(),
          };
          const rows = await collectPlanRows(phys, rt);
          return { columns, rows };
        }
        const txn = await this.client.begin({ readOnly: true });
        try {
          const rt: ExecRuntime = {
            txn,
            params,
            nowMs: optOpts.nowMs,
            optOptions: optOpts,
            uncorrelatedCache: new Map(),
          };
          const rows = await collectPlanRows(phys, rt);
          await txn.commit();
          return { columns, rows };
        } catch (err) {
          await txn.rollback();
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
          return { columns: res.columns, rows: res.rows, changes: res.changes };
        };

        if (this.activeTxn) {
          return runDml(this.activeTxn);
        }
        const txn = await this.client.begin({ readOnly: false });
        try {
          const res = await runDml(txn);
          await txn.commit();
          return res;
        } catch (err) {
          await txn.rollback();
          throw err;
        }
      }
    }
  }
}
