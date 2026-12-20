import { DatabaseSync, type StatementSync } from "node:sqlite";
import { MAX_SQLITE_VALUE_BYTES, type SqlBinding, type SqliteKvBackend, type SqlRow } from "../../src/storage/backend";

// 準備済み文を接続ごとに使い回す。再起動後のカーネルも同じ接続 (ディスク役) を共有するため WeakMap に置く。
const statementCache = new WeakMap<DatabaseSync, Map<string, StatementSync>>();

export class SqliteBackend implements SqliteKvBackend {
  private depth = 0;

  constructor(private readonly db = new DatabaseSync(":memory:")) {}

  exec(sql: string, ...bindings: readonly SqlBinding[]): SqlRow[] {
    if (bindings.length > 100) throw new RangeError("too many SQL variables (maximum 100)");
    if (Buffer.byteLength(sql) > 100_000) throw new RangeError("SQL too long (maximum 100000 bytes)");
    for (const b of bindings) {
      if (typeof b === "bigint") throw new TypeError("bigint binding unsupported");
      if ((typeof b === "string" || b instanceof Uint8Array) && Buffer.byteLength(b) > MAX_SQLITE_VALUE_BYTES)
        throw new RangeError("string or blob too big");
    }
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

  databaseBytes(): number {
    const pageCount = (this.db.prepare("PRAGMA page_count").get() as { page_count?: number } | undefined)?.page_count ?? 0;
    const freeCount = (this.db.prepare("PRAGMA freelist_count").get() as { freelist_count?: number } | undefined)?.freelist_count ?? 0;
    const pageSize = (this.db.prepare("PRAGMA page_size").get() as { page_size?: number } | undefined)?.page_size ?? 4096;
    return Math.max(0, pageCount - freeCount) * pageSize;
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
