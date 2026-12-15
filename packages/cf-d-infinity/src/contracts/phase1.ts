// D∞ v2 Phase 1 共有境界契約 (Lane 1-A Storage/Txn/Meta ⇔ Lane 1-B SQL/Optimizer/Executor)。
//
// 設計原則:
// - Lane 1-A (RegionDO / TxDO / MetaDO) は SQL AST・式・プランの具象型を一切知らない。
// - Lane 1-B (Binder / Optimizer / Expr / Batch Executor) は DO RPC・2PC・WAL の内部を一切知らない。
// - 両レーンはこのファイルの型だけで疎結合に繋ぐ。

import type { Batch, ColumnType } from "../batch";
import type { SortDirection } from "../codec/key";
import type { HlcBytes } from "../hlc";
import type { Affinity, Collation, SqlValue } from "../value";

// ---- 1. キー区間と KV 書込プリミティブ ----

/** 全ユーザキー空間 ('d' | 'g' | 'u') を覆う固定下限・排他上限 [0x00, 0xff)。 */
export const KEYSPACE_START = new Uint8Array([0x00]);
export const KEYSPACE_END = new Uint8Array([0xff]);

/** 半開区間 [startKey, endKey) (常に compareBytes(startKey, endKey) < 0)。点 k は [k, nextKeyAfter(k))。 */
export interface KeySpan {
  readonly startKey: Uint8Array;
  readonly endKey: Uint8Array;
}

export type WriteOp =
  | { readonly kind: "put"; readonly key: Uint8Array; readonly value: Uint8Array }
  | { readonly kind: "delete"; readonly key: Uint8Array };

export interface KvEntry {
  readonly key: Uint8Array;
  readonly value: Uint8Array;
}

// ---- 2. 不変整数 ID カタログスナップショット (MetaDO 発行 → Binder/Planner 参照) ----

export type RowidMode = "ipk" | "hidden_rowid" | "without_rowid";
export type IndexKind = "local" | "global" | "unique";
export type SchemaState = "absent" | "delete_only" | "write_only" | "reorg" | "public";

export interface ColumnSchema {
  readonly columnId: number;       // 不変 uint32 (>= 1)
  readonly name: string;           // 表示名 (照合は asciiFold(name))
  readonly slotIndex: number;      // encodeRow / decodeRow 内の不変物理位置
  readonly declaredType: string;
  readonly affinity: Affinity;
  readonly collation: Collation;
  readonly notNull: boolean;
  readonly defaultValue: SqlValue; // ADD COLUMN 時の旧行補完値 (式デフォルトは将来拡張)
}

export interface PhysicalSlotSchema {
  readonly slotIndex: number;
  readonly columnId: number;       // hidden_rowid スロットの場合は 0
  readonly dropped: boolean;
  readonly defaultValue: SqlValue;
}

export interface IndexColumnSpec {
  readonly columnId: number;       // hidden_rowid の場合は 0
  readonly slotIndex: number;
  readonly dir: SortDirection;
  readonly collation: Collation;
}

export interface IndexSchema {
  readonly indexId: number;        // 不変 uint32 (>= 1)
  readonly name: string;
  readonly tableId: number;
  readonly kind: IndexKind;
  readonly state: SchemaState;     // Phase 1 は "public"、Phase 2 F1 Online DDL で遷移
  readonly keyColumns: readonly IndexColumnSpec[];
}

export interface TableSchema {
  readonly tableId: number;        // 不変 uint32 (>= 1)
  readonly name: string;
  readonly rowidMode: RowidMode;
  /** d/ キーを構成する主キー列 (hidden_rowid 時は slotIndex=0, BINARY, ASC)。 */
  readonly pkColumns: readonly IndexColumnSpec[];
  readonly columns: readonly ColumnSchema[];
  readonly physicalSlots: readonly PhysicalSlotSchema[];
  readonly indexes: readonly IndexSchema[];
}

export interface CatalogSnapshot {
  readonly schemaEpoch: number;
  readonly tablesById: ReadonlyMap<number, TableSchema>;
  /** key は asciiFold(tableName) */
  readonly tablesByFoldedName: ReadonlyMap<string, TableSchema>;
}

// ---- 2b. MetaDO への型付き DDL ミューテーション ----

export interface NewColumnSpec {
  readonly name: string;
  readonly declaredType: string;
  readonly affinity: Affinity;
  readonly collation: Collation;
  readonly notNull: boolean;
  readonly defaultValue: SqlValue;
}

export interface NewIndexColumnRef {
  readonly columnName: string;
  readonly dir: SortDirection;
  readonly collation: Collation;
}

export interface NewInlineIndexSpec {
  readonly name: string;
  readonly kind: IndexKind;
  readonly columns: readonly NewIndexColumnRef[];
}

export type CatalogDdlMutation =
  | {
      readonly kind: "create_table";
      readonly name: string;
      readonly ifNotExists: boolean;
      readonly rowidMode: RowidMode;
      readonly columns: readonly NewColumnSpec[];
      /** rowidMode !== "hidden_rowid" のときの主キー列指定 (列名は columns の中から指定)。 */
      readonly pkColumns: readonly NewIndexColumnRef[];
      readonly uniqueIndexes: readonly NewInlineIndexSpec[];
    }
  | {
      readonly kind: "drop_table";
      readonly name: string;
      readonly ifExists: boolean;
    }
  | {
      readonly kind: "rename_table";
      readonly oldName: string;
      readonly newName: string;
    }
  | {
      readonly kind: "add_column";
      readonly tableName: string;
      readonly column: NewColumnSpec;
    }
  | {
      readonly kind: "create_index";
      readonly name: string;
      readonly tableName: string;
      readonly ifNotExists: boolean;
      readonly kind_: IndexKind;
      readonly columns: readonly NewIndexColumnRef[];
    }
  | {
      readonly kind: "drop_index";
      readonly name: string;
      readonly ifExists: boolean;
    };

// ---- 3. RegionDO 同期 MVCC 読取面 & Coprocessor 拡張点 ----

export interface SyncKvCursor {
  next(): KvEntry | null;
  close(): void;
}

export interface SyncMvccReadable {
  get(key: Uint8Array, readTs: HlcBytes): Uint8Array | null;
  openCursor(span: KeySpan, readTs: HlcBytes, reverse?: boolean): SyncKvCursor;
}

/** Lane 1-B が具体的な判別共用体として定義し、Lane 1-A は不透明ペイロードとして運ぶ。 */
export interface CoprocessorPlanBase {
  readonly kind: string;
  readonly outputTypes: readonly ColumnType[];
}

export interface CoprocessorExecResult {
  readonly batch: Batch;                  // 必ず compact() 済み
  readonly nextResumeKey: Uint8Array | null;
}

export type CoprocessorRunner<TPlan extends CoprocessorPlanBase = CoprocessorPlanBase> = (
  store: SyncMvccReadable,
  ownedSpan: KeySpan,
  readTs: HlcBytes,
  plan: TPlan,
  resumeKey: Uint8Array | null,
) => CoprocessorExecResult;

// ---- 4. ルーティング & RegionClient / TxnClient ----

export interface RegionDescriptor {
  readonly regionId: string;
  readonly routeEpoch: number;
  readonly span: KeySpan;
}

export interface KvScanReq {
  readonly schemaEpoch: number;
  readonly readTs: HlcBytes;
  readonly span: KeySpan;                 // 呼び出し側で region.span との交差に切り詰める
  readonly reverse?: boolean;
  readonly limit?: number;
}

export interface CoprocessorReq<TPlan extends CoprocessorPlanBase = CoprocessorPlanBase> {
  readonly schemaEpoch: number;
  readonly readTs: HlcBytes;
  readonly readSpans: readonly KeySpan[]; // Write-Intent 衝突検査対象 (全て region.span 内)
  readonly plan: TPlan;
  readonly resumeKey?: Uint8Array | null;
}

/**
 * 1 取引 (暗黙 autocommit / 明示 BEGIN..COMMIT 共通) のクライアントハンドル。
 * Lane 1-A が分散実装 (1PC/TxDO 2PC + Read-Intent + Write-Intent 解決 + 再ルーティング) を提供し、
 * Lane 1-B は自身の単体テストで軽量インメモリ実装を差し替えられる。
 */
export interface TxnHandle {
  readonly readTs: HlcBytes;
  readonly catalog: CatalogSnapshot;
  readonly readOnly: boolean;

  /**
   * 指定区間の可視 KV 行を走査する。
   * 自身の stageWrites バッファ (Read-Your-Own-Writes) を重ねた結果を返し、
   * recordReadSpan=true (既定) なら Read-Intent 検証区間に登録する。
   */
  scanKv(
    span: KeySpan,
    opts?: { reverse?: boolean; limit?: number; recordReadSpan?: boolean },
  ): AsyncIterable<KvEntry>;

  /**
   * 指定区間群をカバーする各 Region 上で CoprocessorPlan を実行し Batch ストリームを返す。
   * 未確定書込バッファを持つ場合は呼び出し側 (Executor) が scanKv 経路を選ぶか、
   * バッファ非重複を確認して呼ぶ。
   */
  execCoprocessor<TPlan extends CoprocessorPlanBase>(
    spans: readonly KeySpan[],
    buildPlanForRegion: (regionSpan: KeySpan) => TPlan,
    opts?: { recordReadSpan?: boolean },
  ): AsyncIterable<Batch>;

  /** 自身の未確定書込バッファを反映した点読取 (Read-Your-Own-Writes + 必要に応じ ReadSpan 登録)。 */
  getPoint(key: Uint8Array, opts?: { recordReadSpan?: boolean }): Promise<Uint8Array | null>;

  /** 自身の未確定書込バッファに未適用の変更があるか (Coprocessor 押し下げ可否の判定用)。 */
  hasStagedWrites(): boolean;

  /** 書込バッファへ put/delete を積む (COMMIT 時に 1PC または TxDO 2PC で原子適用)。 */
  stageWrites(ops: readonly WriteOp[]): void;

  /** SAVEPOINT (statement-level rollback / ON CONFLICT ABORT 用に書込・ReadSpan 位置を保存)。 */
  createSavepoint(): number;
  rollbackToSavepoint(marker: number): void;

  /** hidden_rowid / INTEGER PRIMARY KEY 自動採番用の単調一意 int64 を割り当てる。 */
  allocateRowid(tableId: number): Promise<bigint>;

  commit(): Promise<{ commitTs: HlcBytes }>;
  rollback(): Promise<void>;
}

export interface TxnClient {
  getCatalog(): Promise<CatalogSnapshot>;
  executeDdl(ddlOp: CatalogDdlMutation): Promise<CatalogSnapshot>;
  begin(opts?: { readOnly?: boolean; minReadTs?: HlcBytes }): Promise<TxnHandle>;
}
