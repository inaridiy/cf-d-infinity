// docs/overview.md に記した workerd 実測の単一 BLOB 上限。
export const MAX_SQLITE_VALUE_BYTES = 2_200_000;
/**
 * 単一 KV 書込 (キー + 値) のエンコード上限。SQLite レコードヘッダや他列のオーバヘッドを考慮し、
 * workerd の 2.2 MB 上限に対して 200 KB の余白を残して決定的に ResourceLimitError を返す。
 */
export const MAX_SINGLE_KV_OP_BYTES = 2_000_000;
/** multi-part WAL (`wal_<gen>(seq, part)`) および `staged_writes` の 1 パートあたりの目安上限 (1 MiB)。 */
export const WAL_PART_TARGET_BYTES = 1 << 20;
/**
 * 1 コミットあたり 1 Region に適用できる書込合計の上限 (16 MiB)。
 * DO の RPC 上限 (32 MiB) の半分に抑え、`readUnflushedWal` と `applyReplay` を確実に収める。
 */
export const MAX_REGION_COMMIT_BYTES = 16 << 20;

export type SqlBinding = Uint8Array | number | string | null;
export type SqlRow = Record<string, SqlBinding>;

export interface SqliteKvBackend {
  exec(sql: string, ...bindings: readonly SqlBinding[]): SqlRow[];
  transactionSync<T>(fn: () => T): T;
  /** SQLite ストレージの現在の物理バイト数 (DO SQLite の databaseSize 等)。未対応環境では省略。 */
  databaseBytes?(): number;
}

// DO が返す ArrayBuffer と内部の Uint8Array の違いを境界で吸収する。
// ビューの前後にあるバイトを束縛しないよう、入力も対象範囲だけ写す。
export function durableSqlite(storage: Pick<DurableObjectStorage, "sql" | "transactionSync">): SqliteKvBackend {
  const sqlWithSize = storage.sql as unknown as { readonly databaseSize?: unknown };
  return {
    transactionSync: (fn) => storage.transactionSync(fn),
    ...(typeof sqlWithSize.databaseSize === "number"
      ? { databaseBytes: () => (storage.sql as unknown as { readonly databaseSize: number }).databaseSize }
      : {}),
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
