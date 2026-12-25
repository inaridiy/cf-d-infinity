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

/** ConflictError に添付する競合ホットキーの最大件数 (Worker ホットキー学習用)。 */
export const MAX_CONFLICT_KEYS = 4;
/** 単一競合キーの最大バイト長 (封筒サイズ保護)。 */
export const MAX_CONFLICT_KEY_BYTES = 256;

/** 直列化競合・デッドロック回避 (no-wait)・ロック衝突。呼び出し側で取引ごと再試行できる。 */
export class ConflictError extends SqlError {
  /** 競合が起きた代表的な KV キー (最大 4 件)。WorkerCache がホットキー学習に使う。 */
  readonly conflictKeys?: readonly Uint8Array[];
  constructor(detail: string, conflictKeys?: readonly Uint8Array[]) {
    super(`conflict: ${detail}`, "SQLITE_BUSY");
    this.name = "ConflictError";
    if (conflictKeys && conflictKeys.length > 0) {
      const kept: Uint8Array[] = [];
      for (const k of conflictKeys) {
        if (kept.length >= MAX_CONFLICT_KEYS) break;
        if (k.byteLength > 0 && k.byteLength <= MAX_CONFLICT_KEY_BYTES) kept.push(k.slice());
      }
      if (kept.length > 0) this.conflictKeys = kept;
    }
  }
}

/** 制約違反 (PRIMARY KEY / UNIQUE / NOT NULL / CHECK)。再試行せず即座に利用者へ返す。 */
export class ConstraintError extends SqlError {
  constructor(detail: string) {
    super(detail, "SQLITE_CONSTRAINT");
    this.name = "ConstraintError";
  }
}

/** 部分索引の WHERE 述語評価で起きた決定的な誤り。オンライン DDL の取消経路だけに使う (ConflictError 等と区別する)。 */
export class PredicateEvalError extends SqlError {
  constructor(detail: string) {
    super(detail, "SQLITE_ERROR");
    this.name = "PredicateEvalError";
  }
}

/** 要求の readTs が GC 済み (lowWater 未満) のためスナップショット読取不可。 */
export class SnapshotTooOldError extends SqlError {
  constructor(detail: string) {
    super(`snapshot too old: ${detail}`, "SQLITE_BUSY");
    this.name = "SnapshotTooOldError";
  }
}

/** 要求のキー範囲または epoch が Region の所有範囲と一致しない。経路表を取り直して再送する。 */
export class NotOwnerError extends Error {
  constructor(
    readonly regionId: string,
    readonly epoch: number,
    message = `not owner of range on ${regionId} at epoch ${epoch}`,
    readonly retiredOrUninitialized: boolean = false,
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

/**
 * 確定点 (commit1pc / decideCommit) 以降に輸送障害などで成否を確認できなかった誤り。
 * 確定済みの可能性があるため、冪等でない書込をそのまま再試行してはならない。
 */
export class CommitOutcomeUnknownError extends SqlError {
  constructor(detail = "commit outcome is unknown", options?: { readonly cause?: unknown }) {
    super(detail, "COMMIT_OUTCOME_UNKNOWN");
    this.name = "CommitOutcomeUnknownError";
    if (options?.cause !== undefined) this.cause = options.cause;
  }
}

/**
 * データベースがバックアップから復元されている途中 (Q12 の restoreAtomic)。MetaDO はカタログも経路も貸さない。
 * 取引の競合ではないので、実行層は自分ではやり直さない。復元が終われば、同じ要求がそのまま通る。
 */
/**
 * データベースが、この版とは別の保存の形 (キーと値の形) で書かれている。読み違えないように、何も読まずに断る。
 * 前の版で作ったデータベースは、この版では開けない (新しい接頭辞に作り直す)。
 */
export class StorageLayoutError extends SqlError {
  constructor(
    readonly written: number,
    readonly supported: number,
  ) {
    super(`this database was written with storage layout ${written}; this version reads layout ${supported} only`, "SQLITE_CORRUPT");
    this.name = "StorageLayoutError";
  }
}

export class DatabaseRestoringError extends SqlError {
  constructor(readonly backupId: string) {
    super(`the database is being restored from backup "${backupId}" and cannot be used until the restore completes`, "DINF_RESTORING");
    this.name = "DatabaseRestoringError";
  }
}
