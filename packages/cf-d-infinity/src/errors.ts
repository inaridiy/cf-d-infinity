// D∞ v2 の型付きエラー階層。
//
// 規則 4: `UnsupportedError` は文の構文とスキーマ定義だけで決定的に返す (行の配置に依らない)。
// 資源の上限は `ResourceLimitError`、再試行可能な分散競合・切替は専用の型に分ける。

export class SqlError extends Error {
  constructor(
    message: string,
    readonly code: string = "SQLITE_ERROR",
  ) {
    super(message);
    this.name = "SqlError";
  }
}

/** 文の形またはスキーマ定義により静的に非対応と判定された誤り (規則 4)。 */
export class UnsupportedError extends SqlError {
  constructor(detail: string) {
    super(`unsupported: ${detail}`, "UNSUPPORTED");
    this.name = "UnsupportedError";
  }
}

/** 直列化競合・デッドロック回避 (no-wait)・ロック衝突。呼び出し側で取引ごと再試行できる。 */
export class ConflictError extends SqlError {
  constructor(detail: string) {
    super(`conflict: ${detail}`, "SQLITE_BUSY");
    this.name = "ConflictError";
  }
}

/** 要求のキー範囲または epoch が Region の所有範囲と一致しない。経路表を取り直して再送する。 */
export class NotOwnerError extends Error {
  constructor(
    readonly regionId: string,
    readonly epoch: number,
    message = `not owner of range on ${regionId} at epoch ${epoch}`,
  ) {
    super(message);
    this.name = "NotOwnerError";
  }
}

/** スキーマ epoch が古い。カタログを取り直して再計画 (開いた取引なら競合) する。 */
export class StaleSchemaError extends Error {
  constructor(
    readonly expectedEpoch: number,
    readonly actualEpoch: number,
  ) {
    super(`stale schema: request epoch ${expectedEpoch}, shard epoch ${actualEpoch}`);
    this.name = "StaleSchemaError";
  }
}

/** Split の短い Drain 窓による一時的拒否。短いバックオフ後に再試行する。 */
export class RetryableSplitError extends Error {
  constructor(
    readonly regionId: string,
    readonly retryAfterMs: number = 25,
  ) {
    super(`region ${regionId} draining for split; retry after ${retryAfterMs}ms`);
    this.name = "RetryableSplitError";
  }
}

/** 文書化された資源上限の超過 (規則 4 の明示的例外)。 */
export class ResourceLimitError extends SqlError {
  constructor(detail: string) {
    super(`resource limit exceeded: ${detail}`, "RESOURCE_LIMIT");
    this.name = "ResourceLimitError";
  }
}
