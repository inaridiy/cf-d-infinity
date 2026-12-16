// docs/overview.md に記した workerd 実測の単一 BLOB 上限。WAL は 1 バッチを 1 BLOB に束縛する。
export const MAX_SQLITE_VALUE_BYTES = 2_200_000;

export type SqlBinding = Uint8Array | number | string | null;
export type SqlRow = Record<string, SqlBinding>;

export interface SqliteKvBackend {
  exec(sql: string, ...bindings: readonly SqlBinding[]): SqlRow[];
  transactionSync<T>(fn: () => T): T;
}

// DO が返す ArrayBuffer と内部の Uint8Array の違いを境界で吸収する。
// ビューの前後にあるバイトを束縛しないよう、入力も対象範囲だけ写す。
export function durableSqlite(storage: Pick<DurableObjectStorage, "sql" | "transactionSync">): SqliteKvBackend {
  return {
    transactionSync: (fn) => storage.transactionSync(fn),
    exec(sql, ...bindings) {
      const args = bindings.map((b) => (b instanceof Uint8Array ? new Uint8Array(b).buffer : b));
      return storage.sql
        .exec(sql, ...args)
        .toArray()
        .map((row) => {
          const result: SqlRow = {};
          for (const [k, v] of Object.entries(row)) result[k] = v instanceof ArrayBuffer ? new Uint8Array(v) : v;
          return result;
        });
    },
  };
}
