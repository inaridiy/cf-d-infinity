import { DatabaseSync } from "node:sqlite";
import type { SqlBinding, SqliteKvBackend, SqlRow } from "../../src/storage/backend";

export class SqliteBackend implements SqliteKvBackend {
  private depth = 0;

  constructor(private readonly db = new DatabaseSync(":memory:")) {}

  exec(sql: string, ...bindings: readonly SqlBinding[]): SqlRow[] {
    if (bindings.some((b) => typeof b === "bigint")) throw new TypeError("bigint binding unsupported");
    return this.db.prepare(sql).all(...bindings) as SqlRow[];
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
