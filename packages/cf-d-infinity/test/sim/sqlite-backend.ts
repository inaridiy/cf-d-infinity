import { DatabaseSync, type StatementSync } from "node:sqlite";
import type { SqlBinding, SqliteKvBackend, SqlRow } from "../../src/storage/backend";

// 準備済み文を接続ごとに使い回す。再起動後のカーネルも同じ接続 (ディスク役) を共有するため WeakMap に置く。
const statementCache = new WeakMap<DatabaseSync, Map<string, StatementSync>>();

export class SqliteBackend implements SqliteKvBackend {
  private depth = 0;

  constructor(private readonly db = new DatabaseSync(":memory:")) {}

  exec(sql: string, ...bindings: readonly SqlBinding[]): SqlRow[] {
    if (bindings.some((b) => typeof b === "bigint")) throw new TypeError("bigint binding unsupported");
    let cache = statementCache.get(this.db);
    if (!cache) statementCache.set(this.db, (cache = new Map()));
    // 表の作成・削除を伴う文は使い回さない (世代表 undo_<g> / wal_<g> は生成・破棄される)。
    if (/^\s*(CREATE|DROP|ALTER)\b/i.test(sql)) return this.db.prepare(sql).all(...bindings) as SqlRow[];
    let stmt = cache.get(sql);
    if (!stmt) cache.set(sql, (stmt = this.db.prepare(sql)));
    return stmt.all(...bindings) as SqlRow[];
  }

  transactionSync<T>(fn: () => T): T {
    const name = "atomic_" + this.depth++;
    this.db.exec("SAVEPOINT " + name);
    try {
      const result = fn();
      if (result instanceof Promise) throw new TypeError("transactionSync requires synchronous work");
      this.db.exec("RELEASE " + name);
      return result;
    } catch (e) {
      this.db.exec("ROLLBACK TO " + name + "; RELEASE " + name);
      throw e;
    } finally {
      this.depth--;
    }
  }

  // RPC 間で再起動する。接続はディスク役なので JS のカーネルだけを捨てる。
  crashRestart(): SqliteBackend {
    if (this.depth) throw new Error("crash during transaction");
    return new SqliteBackend(this.db);
  }

  close() {
    this.db.close();
  }
}
