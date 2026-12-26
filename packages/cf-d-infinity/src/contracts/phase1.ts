// D∞ v2 Phase 1 共有境界契約 (Lane 1-A Storage/Txn/Meta ⇔ Lane 1-B SQL/Optimizer/Executor)。
//
// 設計原則:
// - Lane 1-A (RegionDO / TxDO / MetaDO) は SQL AST・式・プランの具象型を解釈・評価しない
//   (例外として部分索引の `whereExpr` と列の `defaultExpr` は `BoundExpr` 型のまま不透明データとして MetaDO に
//   保存・往復させる)。
// - Lane 1-B (Binder / Optimizer / Expr / Batch Executor) は DO RPC・2PC・WAL の内部を一切知らない。
// - 両レーンはこのファイルの型だけで疎結合に繋ぐ。

import type { Batch, ColumnType } from "../batch";
import type { SortDirection } from "../codec/key";
import type { HlcBytes } from "../hlc";
import type { Runtime } from "../runtime";
import type { BoundExpr } from "../sql/expr-ir";
import type { Affinity, Collation, SqlValue } from "../value";

// ---- 1. キー区間と KV 書込プリミティブ ----

/** 全ユーザキー空間 ('d' | 'f' | 'g' | 'u') を覆う固定下限・排他上限 [0x00, 0xff)。 */
export const KEYSPACE_START = new Uint8Array([0x00]);
export const KEYSPACE_END = new Uint8Array([0xff]);
/** R2 キーの区切り (`/`) と衝突しない Region ID の書式。 */
export const REGION_ID_RE = /^[A-Za-z0-9_-]+$/;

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
export type IndexOrigin = "user" | "pk" | "unique_constraint";
export type SchemaState = "absent" | "delete_only" | "write_only" | "reorg" | "public";

/** 制約を満たさない行の扱い。文の OR 句と、制約の ON CONFLICT 句に書ける。 */
export type ConflictAction = "ABORT" | "IGNORE" | "REPLACE";

/** 時刻に依る DEFAULT (`CURRENT_TIMESTAMP`・`(unixepoch())` など)。INSERT のたびに、文の時刻で評価する。 */
export interface DefaultExprSpec {
  readonly expr: BoundExpr;
  /** 書いたままの文面 (外側の括弧を除く)。PRAGMA table_info の dflt_value に出す。 */
  readonly text: string;
}

/**
 * 表の 1 行に束縛した式 (`CHECK` など)。行を書くときに、その行だけから評価する (`sql/row-expr.ts`)。
 * 列参照の `index` は表の物理 `slotIndex` で、列の名前を変えても変わらない。文面 `text` は列の名前を含むので、
 * 名前を変える ALTER は `text` も書き直すこと。
 */
export interface RowExprSpec {
  readonly expr: BoundExpr;
  /** 書いたままの文面 (外側の括弧と前後の空白を除く)。 */
  readonly text: string;
}

/** `CHECK` 制約 1 つ。並びは宣言の順で、その順に評価する。 */
export interface CheckConstraintSpec extends RowExprSpec {
  /** `CONSTRAINT <名前>`。なければ、誤りの文言には文面を使う。 */
  readonly name?: string;
}

/**
 * 生成列 (`GENERATED ALWAYS AS`)。`stored` なら行と一緒に書き、そうでなければ (VIRTUAL) 行には NULL を置いて読むたびに計算する。
 * 値には列の親和性を掛ける。計算の順と、読むのに要る列は `codec/generated.ts` が決める。
 */
export interface GeneratedColumnSpec extends RowExprSpec {
  readonly stored: boolean;
}

export interface ColumnSchema {
  readonly columnId: number;       // 不変 uint32 (>= 1)
  readonly name: string;           // 表示名 (照合は asciiFold(name))
  readonly slotIndex: number;      // encodeRow / decodeRow 内の不変物理位置
  readonly declaredType: string;
  readonly affinity: Affinity;
  readonly collation: Collation;
  readonly notNull: boolean;
  readonly defaultValue: SqlValue; // 列の affinity 適用済み正規化値 (ADD COLUMN 時の旧行補完にもそのまま使う)
  readonly defaultExpr?: DefaultExprSpec; // あれば defaultValue は NULL (ADD COLUMN では、空の表にだけ付けられる)
  /** DEFAULT を書いたままの文面 (PRAGMA table_info の dflt_value)。この欄ができる前の版のカタログにはない。 */
  readonly defaultText?: string;
  readonly generated?: GeneratedColumnSpec; // あれば defaultValue は NULL
  readonly notNullConflict?: ConflictAction; // `NOT NULL ON CONFLICT ...`。省けば ABORT
}

export interface PhysicalSlotSchema {
  readonly slotIndex: number;
  readonly columnId: number;       // hidden_rowid スロットの場合は 0
  readonly dropped: boolean;
  readonly defaultValue: SqlValue; // 列の affinity 適用済み正規化値
}

/** 式索引のキー列の `columnId` (SQLite の XN_EXPR。PRAGMA index_info の cid にもなる)。 */
export const EXPR_COLUMN_ID = -2;

export interface IndexColumnSpec {
  readonly columnId: number;       // hidden_rowid の場合は 0、式なら EXPR_COLUMN_ID
  readonly slotIndex: number;      // 式なら -1
  readonly dir: SortDirection;
  readonly collation: Collation;
  /** 式索引のキー列。値は行からこの式で決まる (`indexKeyValue`)。`expr` は外側の COLLATE を除いたもの、`text` は書いたまま。 */
  readonly expr?: RowExprSpec;
}

export interface IndexSchema {
  readonly indexId: number;        // 不変 uint32 (>= 1)
  readonly name: string;
  readonly tableId: number;
  readonly kind: IndexKind;
  /** 索引の出自。未指定は "user"。制約由来 ("pk" | "unique_constraint") は DROP INDEX 不可かつユーザ索引名前空間と分離する。 */
  readonly origin?: IndexOrigin;
  readonly state: SchemaState;     // Phase 1 は "public"、Phase 2 F1 Online DDL で遷移
  readonly keyColumns: readonly IndexColumnSpec[];
  /** 部分索引 (`CREATE [UNIQUE] INDEX ... WHERE`) の束縛済み述語 (対象表の物理 `slotIndex` を参照)。 */
  readonly whereExpr?: BoundExpr;
  /** `sqlite_master` の sql。自動索引と、この欄ができる前の版のカタログにはない (sql/schema-text.ts が定義から作る)。 */
  readonly sql?: string;
  /** `sqlite_master` の rowid。表・索引・VIEW を通した作成の順 (SQLite と同じく、今ある最大 + 1)。 */
  readonly schemaRowid?: number;
  /** `whereExpr` の、書いたままの文面。この項目ができる前に作った索引にはない。 */
  readonly whereText?: string;
  /** `UNIQUE` / `PRIMARY KEY` の `ON CONFLICT` 句。省けば ABORT。 */
  readonly onConflict?: ConflictAction;
}

export interface FtsTableSpec {
  /** `tokenize=` の語の並び。空なら unicode61。以前のカタログの表には無く、その表は下の 3 つで決まる。 */
  readonly tokenize?: readonly string[];
  readonly tokenizer?: "unicode61" | "trigram";
  /** unicode61 用: 0 = 保持、1 = 除去 (既定 1)。 */
  readonly removeDiacritics?: 0 | 1;
  /** trigram 用: 0 = 大文字小文字を畳み込む (既定 0)、1 = 区別。 */
  readonly caseSensitive?: 0 | 1;
  /** `TableSchema.columns` の各列が索引対象か (UNINDEXED は false)。 */
  readonly indexedColumns: readonly boolean[];
  /**
   * 列の値をこの表に持たない FTS5 表 (`content=`)。列は、読むたびに `table` の `rowid` 列で引く。`table` が "" なら
   * contentless で、列は常に NULL。名前は SQLite と同じく、作った時に確かめず、使う時に解決する。
   */
  readonly content?: { readonly table: string; readonly rowid: string };
  /** contentless_delete=1。行ごとの語の一覧 (`f/` の 0x04) を持ち、元の値が無くても索引から消せる。 */
  readonly contentlessDelete?: true;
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
  /** FTS5 仮想表 (`CREATE VIRTUAL TABLE ... USING fts5(...)`) のメタデータ。通常表では未指定。 */
  readonly fts?: FtsTableSpec;
  /**
   * WITHOUT ROWID 表の主キーが一意性検査の作成順で何番目に入るか (`indexes` の先頭から数えて、主キーより先に
   * 作られた索引の数)。SQLite は WITHOUT ROWID の主キーも索引の 1 つとして作り、一意性を作成の逆順で検査する
   * ため、UPSERT の対象選択とエラー表示がこの位置に依る。未指定なら 0 (主キーが最初に作られた、つまり最後に検査)。
   * 表の作成時の索引 (`uniqueIndexes`) は消せず後から作る索引は後ろに付くので、この数は表の生涯を通じて変わらない。
   */
  readonly pkConstraintOrder?: number;
  /** `sqlite_master` の sql と rowid。`IndexSchema` の同じ欄と同じ。 */
  readonly sql?: string;
  readonly schemaRowid?: number;
  readonly checks?: readonly CheckConstraintSpec[];
  /** d/ キーになる主キー (INTEGER PRIMARY KEY と WITHOUT ROWID) の `ON CONFLICT` 句。省けば ABORT。 */
  readonly pkOnConflict?: ConflictAction;
  readonly strict?: boolean;
}

/** VIEW。定義は文面だけを持ち、読む文を束縛するたびに、その時点のカタログで展開する (SQLite と同じ)。 */
export interface ViewSchema {
  readonly name: string;
  /** `CREATE VIEW ...`。 */
  readonly sql: string;
  readonly schemaRowid: number;
}

/** TRIGGER。定義は文面だけを持ち、書く文を束縛するたびに、その時点のカタログで引く (SQLite と同じ)。 */
export interface TriggerSchema {
  readonly name: string;
  /** `CREATE TRIGGER ...`。 */
  readonly sql: string;
  readonly schemaRowid: number;
  /** 動かす表。 */
  readonly tableId?: number;
}

export interface CatalogSnapshot {
  readonly schemaEpoch: number;
  readonly tablesById: ReadonlyMap<number, TableSchema>;
  /** key は asciiFold(tableName) */
  readonly tablesByFoldedName: ReadonlyMap<string, TableSchema>;
  /** key は asciiFold(viewName)。VIEW が 1 つもなければ省く。 */
  readonly viewsByFoldedName?: ReadonlyMap<string, ViewSchema>;
  /** 1 つもなければ省く。 */
  readonly triggers?: readonly TriggerSchema[];
  /** `PRAGMA user_version` と `PRAGMA application_id` の値。書いていなければ 0。 */
  readonly userVersion?: number;
  readonly applicationId?: number;
}

// ---- 2b. MetaDO への型付き DDL ミューテーション ----

export interface NewColumnSpec {
  readonly name: string;
  readonly declaredType: string;
  readonly affinity: Affinity;
  readonly collation: Collation;
  readonly notNull: boolean;
  readonly defaultValue: SqlValue;
  readonly defaultExpr?: DefaultExprSpec;
  readonly defaultText?: string;
  readonly generated?: GeneratedColumnSpec;
  readonly notNullConflict?: ConflictAction;
}

/** 主キーと UNIQUE 制約の列。式は書けない。 */
export interface NewKeyColumnRef {
  readonly columnName: string;
  readonly dir: SortDirection;
  readonly collation: Collation;
  readonly expr?: undefined;
}

/** CREATE INDEX の列。列の名前か、表の行に束縛した式。 */
export type NewIndexColumnRef =
  | NewKeyColumnRef
  | { readonly expr: RowExprSpec; readonly dir: SortDirection; readonly collation: Collation; readonly columnName?: undefined };

export interface NewInlineIndexSpec {
  readonly name: string;
  readonly kind: IndexKind;
  readonly origin?: IndexOrigin;
  readonly columns: readonly NewKeyColumnRef[];
  readonly onConflict?: ConflictAction;
}

/**
 * 式や文面を列に束縛した DDL が、束縛した時に見た表の形。列の番号が同じなら、型・照合・置き場所も同じなので、番号と名前の並びで
 * 決まる。適用する時に違っていれば、式は別の列を指し、文面は今ない名前を残し得るので、束縛からやり直させる
 * (StaleSchemaError、src/sql/bound-table.ts)。
 */
export interface BoundTable {
  readonly tableId: number;
  /** 外した列も含む、物理の列の数。 */
  readonly slotCount: number;
  readonly columns: readonly { readonly columnId: number; readonly name: string }[];
}

export type CatalogDdlMutation =
  | {
      readonly kind: "create_table";
      readonly name: string;
      readonly ifNotExists: boolean;
      readonly rowidMode: RowidMode;
      readonly columns: readonly NewColumnSpec[];
      /** rowidMode !== "hidden_rowid" のときの主キー列指定 (列名は columns の中から指定)。 */
      readonly pkColumns: readonly NewKeyColumnRef[];
      readonly uniqueIndexes: readonly NewInlineIndexSpec[];
      /** WITHOUT ROWID 表のときだけ: `uniqueIndexes` のうち主キーより先に作られる数 (`TableSchema.pkConstraintOrder`)。 */
      readonly pkConstraintOrder?: number;
      readonly checks?: readonly CheckConstraintSpec[];
      readonly pkOnConflict?: ConflictAction;
      readonly strict?: boolean;
      /** FTS5 仮想表のときだけ設定される。 */
      readonly fts?: FtsTableSpec;
      /** SQLite が `sqlite_master` に持つ形の文面。省けば定義から作る。create_index の sql も同じ。 */
      readonly sql?: string;
    }
  | {
      readonly kind: "drop_table";
      readonly name: string;
      readonly ifExists: boolean;
    }
  | {
      /** 定義はそのままに、中身だけを空の新しい表 (新しい tableId) に替える。FTS5 の rebuild と delete-all が使う。 */
      readonly kind: "renew_table";
      readonly name: string;
      /** 替える前の tableId。違えば、束縛の後に作り直された別の表なので断る。 */
      readonly tableId: number;
    }
  | {
      readonly kind: "rename_table";
      readonly oldName: string;
      readonly newName: string;
    }
  | {
      readonly kind: "rename_column";
      readonly tableName: string;
      readonly oldName: string;
      readonly newName: string;
      /** newName を引用符で囲んで書いたか。書き換えた文面でも同じに書く。 */
      readonly quoted: boolean;
    }
  | { readonly kind: "drop_column"; readonly tableName: string; readonly columnName: string }
  | {
      readonly kind: "add_column";
      readonly tableName: string;
      readonly column: NewColumnSpec;
      /** 足す列の定義の文面。省けば表の文面を定義から作り直す。 */
      readonly columnSql?: string;
      /** 行に束縛した式を持つときに要る。 */
      readonly boundTo?: BoundTable;
      readonly checks?: readonly CheckConstraintSpec[];
      /** 既にある行が新しい制約を満たすかを、行を読んで確かめること。式だけで決まるなら付けない。 */
      readonly verifyRows?: boolean;
      /**
       * 表が空のときだけ足せる列 (既定値のない NOT NULL、時刻に依る DEFAULT など) を、行のある表で断る文言。空かどうかも行を読んで
       * 決めるので、verifyRows と一緒に付ける。
       */
      readonly requireEmpty?: string;
    }
  | {
      readonly kind: "create_index";
      readonly name: string;
      readonly tableName: string;
      /** 式か WHERE を持つときに要る。 */
      readonly boundTo?: BoundTable;
      readonly ifNotExists: boolean;
      readonly kind_: IndexKind;
      readonly columns: readonly NewIndexColumnRef[];
      readonly whereExpr?: BoundExpr;
      readonly sql?: string;
      readonly whereText?: string;
    }
  | {
      readonly kind: "drop_index";
      readonly name: string;
      readonly ifExists: boolean;
    }
  | { readonly kind: "create_view"; readonly name: string; readonly ifNotExists: boolean; readonly sql: string }
  | { readonly kind: "drop_view"; readonly name: string; readonly ifExists: boolean }
  | {
      readonly kind: "create_trigger";
      readonly name: string;
      readonly tableName: string;
      readonly time: "BEFORE" | "AFTER" | "INSTEAD OF";
      readonly ifNotExists: boolean;
      readonly sql: string;
    }
  | { readonly kind: "drop_trigger"; readonly name: string; readonly ifExists: boolean }
  | {
      /** `PRAGMA user_version = N` と `PRAGMA application_id = N`。SQLite と同じく取引に従い、ROLLBACK で戻る。 */
      readonly kind: "set_header";
      readonly field: "userVersion" | "applicationId";
      readonly value: number;
    };

// ---- 3. RegionDO 同期 MVCC 読取面 & Coprocessor 拡張点 ----

export interface SyncKvCursor {
  next(): KvEntry | null;
  close(): void;
}

/** カーソルの読み方の目安。持たない実装 (R2 のスナップショットなど) は無視してよい。 */
export interface CursorOptions {
  /** 最初に読む行数 (多くの区間の先頭だけを見る併合が 1 を渡す)。 */
  readonly firstRows?: number;
  /** このカーソルが手元に持つ値の大きさの上限。多くの区間を同時に読む側が、全体の予算を区間の数で割って渡す。 */
  readonly pageBytes?: number;
  /**
   * 区間は表 tableId の `d/` の中にあり、読みたいのは `d | 表 | slot | kind | …` のキーだけ (kind 0 は行、ほかは同じ slot に置く
   * 索引の項目)。カーソルは、ほかの kind のキーを読まずに飛ばしてよい。飛ばすとは限らないので、呼ぶ側も kind を確かめる
   * (この指定を知らない実装は、区間の全部を返す)。
   */
  readonly only?: KindFilter;
}

/** 表の `d/` の中の、1 つの kind (行なら 0、索引の項目なら indexId)。 */
export interface KindFilter {
  readonly tableId: number;
  readonly kind: number;
  /**
   * 最初から、slot ごとの、その kind の範囲に区切って読む (ほかの kind を 1 行も読まない代わりに、SQLite への文が slot ごとに
   * 1 つ要る)。長いと分かっている走査が渡す: 続きのページと、表の全部を読む索引の作成。省けば、読み捨てが
   * 上限 (SCAN_SKIP_BUDGET) を超えてから区切る。
   */
  readonly bounded?: boolean;
}

export interface SyncMvccReadable {
  get(key: Uint8Array, readTs: HlcBytes): Uint8Array | null;
  openCursor(span: KeySpan, readTs: HlcBytes, reverse?: boolean, opts?: CursorOptions): SyncKvCursor;
}

/** Lane 1-B が具体的な判別共用体として定義し、Lane 1-A は不透明ペイロードとして運ぶ。 */
export interface CoprocessorPlanBase {
  readonly kind: string;
  readonly outputTypes: readonly ColumnType[];
  /** true のとき複数 Region を逆順 (endKey 降順) に巡回し、Region 内も降順走査する。 */
  readonly reverse?: boolean;
  /**
   * 読む側が途中で止めることの多い走査 (索引の順に読み、上位 K 件が揃えば止まる) の、最初のページの行数。
   * 指定があれば、先読みをせず、ページを 4 倍ずつ大きくしながら読む。読み過ぎを最初のページまでに抑える。
   */
  readonly pageRows?: number;
  /**
   * 読み飛ばす鍵 (昇順)。取引がまだ確定していない書込を持つ鍵で、Region はそのキーの行や索引の項目を、無いものとして
   * 走査・条件・集約・上位 n 件を計算する。その鍵の今の値 (書いた値か、削除) は Worker が知っていて、Region の答えに足す。
   * Region が読んだことになるのは、今までどおり走査の区間である: 除いた鍵の下の値は使わないが、区間には入っている。
   * 一覧は、要求を送る Region の区間に入る鍵だけにし、合わせて 4,096 鍵・256 KiB まで (operators.ts の EXCLUDE_*)。
   */
  readonly excludeKeys?: readonly Uint8Array[];
}

export interface CoprocessorExecResult {
  readonly batch: Batch;                  // 必ず compact() 済み
  readonly nextResumeKey: Uint8Array | null;
}

/**
 * RegionDO 上の同期 Coprocessor 実行関数。
 * `readSpans` は呼び出し側で対象 Region の所有区間へ事前クリップ済み・startKey 昇順・互いに素であること。
 * `maxBatchRows` は 1 ページあたりの最大出力行数 (未指定時は DEFAULT_BATCH_SIZE)。
 * `maxBatchBytes` と `maxBlockingBytes` は `CoprocessorReq` と同じ。1 回の RPC に載せる大きさは RegionDO が決めて渡すので、
 * RPC を通さずに呼ぶ側 (R2 から読む MPP) では、省けば上限なしになる。
 */
export type CoprocessorRunner<TPlan extends CoprocessorPlanBase = CoprocessorPlanBase> = (
  store: SyncMvccReadable,
  readSpans: readonly KeySpan[],
  readTs: HlcBytes,
  plan: TPlan,
  resumeKey: Uint8Array | null,
  maxBatchRows?: number,
  maxBatchBytes?: number,
  maxBlockingBytes?: number,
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
  /** 応答に載せるキーと値の大きさの上限 (省けば 1 MiB)。1 行だけで超える行も、先頭なら返す。 */
  readonly maxBytes?: number;
}

export interface CoprocessorReq<TPlan extends CoprocessorPlanBase = CoprocessorPlanBase> {
  readonly schemaEpoch: number;
  readonly readTs: HlcBytes;
  readonly readSpans: readonly KeySpan[]; // Write-Intent 衝突検査対象 (全て region.span 内、昇順・互いに素)
  readonly plan: TPlan;
  readonly resumeKey?: Uint8Array | null;
  /** 1 ページあたりの最大出力行数 (未指定時は DEFAULT_BATCH_SIZE)。 */
  readonly maxBatchRows?: number;
  /** 1 ページに載せる行の大きさの上限 (省けば 1 MiB)。1 行だけで超える行も、先頭なら返す。 */
  readonly maxBatchBytes?: number;
  /**
   * ページに分けられない出力 (partialAgg と topN) の大きさの上限 (省けば 16 MiB)。超えれば ResourceLimitError。
   * 1 つの Region の出力に掛かる、規則 4 の例外としての資源の上限で、行が少ない Region に集まっているほど先に届く。
   */
  readonly maxBlockingBytes?: number;
}

/**
 * 点読取が、読んだ項目の指す行も一緒に読むための指定 (`batchGet` の follow)。宣言した主キーの索引の項目だけが当たる。
 * 項目の値は `encodeRow([...鍵の値, rowid])` で、行のキーは rowid だけから決まるので、Region は表の定義を知らずに行を引ける。
 */
export interface KeyFollow {
  readonly tableId: number;
  readonly indexId: number;
}

/**
 * follow を付けた 1 回の batchGet に渡すキーの数の上限。一緒に読んだ行は、次に行のキーを読む読取まで取引が持つ。持てる行の数には
 * 上限がある (txn-client.ts の MAX_FOLLOWED_ROWS) ので、行を使う前に読み進める数を、これで抑える。超えた行は、読み直しになるだけ。
 */
export const FOLLOW_BATCH_KEYS = 512;

/**
 * 複数行 INSERT が順に使う rowid の 1 つ: 明示した値 (bigint。以後の採番の下限を上げる)、自動採番 (null)、
 * slot を決めた自動採番 (number。allocateRowid の slot)。
 */
export type RowidStep = bigint | number | null;

/**
 * 1 取引 (暗黙 autocommit / 明示 BEGIN..COMMIT 共通) のクライアントハンドル。
 * Lane 1-A が分散実装 (1PC/TxDO 2PC + Read-Intent + Write-Intent 解決 + 再ルーティング) を提供し、
 * Lane 1-B は自身の単体テストで軽量インメモリ実装を差し替えられる。
 */
export interface TxnHandle {
  readonly readTs: HlcBytes;
  /** この取引の文を束縛する版。取引の中で DDL を実行した後は、それを反映した、この取引だけに見える版になる。 */
  readonly catalog: CatalogSnapshot;
  readonly readOnly: boolean;

  /**
   * 指定区間の可視 KV 行を走査する。
   * 自身の stageWrites バッファ (Read-Your-Own-Writes) を重ねた結果を返し、
   * recordReadSpan=true (既定) なら Read-Intent 検証区間に登録する。
   */
  scanKv(
    span: KeySpan,
    /**
     * pageRows: 途中で止まることの多い走査の、最初のページの行数 (`CoprocessorPlanBase.pageRows` と同じ)。
     * follow: 読んだ項目が宣言した主キーの索引のものなら、その指す行も同じ往復で読ませる (batchGet の follow と同じ規則: 行は
     * 返り値に載らず、取引が持って、行のキーを読む次の読取に答える。行が項目と別の Region にあれば、その読取が読みに行く)。
     * only: 表の `d/` の区間を読むときの、読みたい kind (行なら 0)。Region は、同じ区間に並ぶほかの kind (行と同じ slot に置く
     * 索引の項目) を読まずに飛ばす。自分の未確定の書込は kind を問わず重なるので、呼ぶ側も kind を確かめる。
     */
    opts?: { reverse?: boolean; limit?: number; recordReadSpan?: boolean; pageRows?: number; follow?: KeyFollow; only?: KindFilter },
  ): AsyncIterable<KvEntry>;
  /**
   * scanKv を、複数の区間 (昇順で互いに素) に続けて掛ける。答えは区間を順に (reverse なら後ろから) scanKv したものと同じで、1 つの
   * Region へは 1 回の RPC で済む。slot ごとに分かれた区間 (64 個) を、区間の数だけ直列に往復せずに読むためにある。
   * 持たない実装では、呼ぶ側が scanKv を区間ごとに呼ぶ (operators.ts の scanSpans)。
   */
  scanKvSpans?(
    spans: readonly KeySpan[],
    opts?: { reverse?: boolean; limit?: number; recordReadSpan?: boolean; pageRows?: number; follow?: KeyFollow; only?: KindFilter },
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

  /**
   * 複数キーの点読取を Region ごとに束ねて一括取得する (RYOW 反映・ReadSpan 登録・入力順保持)。
   * 返り値の i 番目は `keys[i]` の値 (なければ null)。重複キーはそれぞれの位置に同じ値を返す。
   *
   * `follow` を渡すと、宣言した主キーの索引の項目を読んだ Region が、その項目の指す行も同じ時刻で読んで返す (行がその Region に
   * あるとき)。行は返り値には載らない: 取引が項目と同じように覚え、行のキーも読取集合に載せるので、続けて行のキーを読む呼出は
   * RPC を送らずに答えを得る。行が別の Region にあれば、その呼出が今までどおり読みに行く (答えは同じで、往復が 1 つ増える)。
   * 項目が手元にあれば、その項目は尋ねない。その指す行は、ほかのキーのために RPC を送る Region が持つなら、相乗りで読む (`ride` と同じ)。
   * いくつかの表の項目を 1 回で読むときは、表ごとの follow を並べて渡す (束の先読み)。
   *
   * `ride` は、相乗りで読んでおくキー。この呼び出しが `keys` のために RPC を送る Region が持つものだけを、同じ RPC で読む
   * (そのために RPC を増やさない)。値は返さず、検証を求めない読取 (`recordReadSpan: false`) として取引が覚える。
   * `sizes` は、読む前に分かっている値の大きさ (`keys` と同じ並び。TOAST のチャンク)。RPC の分け方だけに使い、答えには関わらない。
   */
  batchGet(
    keys: readonly Uint8Array[],
    opts?: {
      recordReadSpan?: boolean;
      follow?: KeyFollow | readonly KeyFollow[];
      sizes?: readonly number[];
      ride?: readonly Uint8Array[];
    },
  ): Promise<(Uint8Array | null)[]>;

  /** 自身の未確定書込バッファに未適用の変更があるか。 */
  hasStagedWrites(): boolean;

  /**
   * 自身の未確定書込バッファ内に、指定 `spans` のいずれかと交差するキーへの変更があるか判定する。
   * Coprocessor 押し下げ可否の細粒度判定に使用する (無関係な表への書込で他表の押し下げを阻害しない)。
   */
  hasStagedWritesIn(spans: readonly KeySpan[]): boolean;
  /**
   * 自身の未確定書込バッファのうち、`spans` のどれかに入るキーへの最後の変更 (キーの昇順)。max を渡すと、それを超える数が
   * あった時点で null を返す (呼ぶ側は、書込を Region に除かせるのをやめて、自分で読んで重ねる)。
   * 持たない実装 (スナップショットを読む分散問い合わせ) では、呼ぶ側は hasStagedWritesIn だけで決める。
   */
  stagedWritesIn?(spans: readonly KeySpan[], max?: number): readonly WriteOp[] | null;
  /**
   * `recordReadSpan: false` で読んだ範囲のうち、答えを決めた区間を読取集合に載せる (確定のときに検証される)。
   * 読取集合を持たない実装 (スナップショットを読む分散問い合わせなど) は持たなくてよい。
   * lastRowAt は、区間のどちらの端が「答えを決めた最後の行」か (区間の全体を載せるときは渡さない)。試験の故障スイッチが使う。
   */
  recordReads?(spans: readonly KeySpan[], lastRowAt?: "start" | "end"): void;
  /** TOAST オーバーフロー用の 16 バイト一意 ID を決定的 Runtime から発番する (Q11)。 */
  newBlobId?(): Uint8Array;

  /** 書込バッファへ put/delete を積む (COMMIT 時に 1PC または TxDO 2PC で原子適用)。 */
  stageWrites(ops: readonly WriteOp[]): void;

  /**
   * SAVEPOINT (文単位ロールバック / 明示 SAVEPOINT 用に現在の書込ログ位置を返す)。
   * `rollbackToSavepoint(marker)` は未確定の `WriteOp` と、取引の中の DDL (`catalog`) を巻き戻す。
   * 記録済みの `ReadSpan` は Serializable 保証 (Savepoint Write-Skew 防止) のため一切切り詰めず単調保持する。
   * `releaseSavepoint(marker)` は、その位置とそれより後に取った位置へもう戻らないことを伝える。書込は残る。
   */
  createSavepoint(): number;
  rollbackToSavepoint(marker: number): void;
  releaseSavepoint(marker: number): void;

  /**
   * 取引の中で DDL を実行し、反映した後の `catalog` を返す (Q9)。公開するのは commit() で、それまで他の取引には見えない。
   * 以後の文は新しい `catalog` に束縛すること。失敗すれば何も変えず、取引は開いたまま続けられる。
   * 最初の DDL から取引の終わりまで、他の DDL は断られる (ConflictError)。
   *
   * まだ何も読み書きしていない取引の最初の DDL は、`catalog` を最新の版に進めてから行う。`boundEpoch` を渡せば、その後の版が
   * これと違うとき、DDL を行わずに StaleSchemaError にする。DDL と一緒に、同じ版に束縛した計画を実行する文が使う。
   */
  stageDdl(ddlOp: CatalogDdlMutation, boundEpoch?: number): Promise<CatalogSnapshot>;

  /**
   * hidden_rowid / INTEGER PRIMARY KEY 自動採番用の単調一意 int64 を割り当てる。
   * 主キーを宣言した rowid の表 (key.ts の placesRowsByRowid) では、rowid は `seq * slot の数 + slot` で、slot は鍵の項目を置く
   * slot (鍵の先頭の列のハッシュ) を渡す。seq が単調に増えるので、rowid の順は挿入の順のままである。
   */
  allocateRowid(tableId: number, slot?: number): Promise<bigint>;
  /**
   * 複数行 INSERT の事前一括空き確認用: 予約範囲を消費せずに後続の自動採番候補の `d/` キー列を返す。
   * after を渡すと、rowid を after まで使ったものとして、その次から見積もる (束の先読みが、前の文の採番に続ける)。
   */
  peekRowidKeys?(tableId: number, steps: readonly RowidStep[], after?: bigint): Promise<Uint8Array[]>;
  /**
   * key の点読取に、RPC を送らずに答えられるか (自分の未確定の書込、覚えている値)。答えは「今は手元にある」だけで、値は返さない。
   * 読んだことにはならないので、読取集合には何も載らない。先読みするかどうかを決めるのに使う。持たない実装は、常に手元にないとみなす。
   */
  hasLocal?(key: Uint8Array): boolean;
  /**
   * 後の点読取のために、keys を読んで覚えておく (`recordReadSpan: false` の batchGet と同じ RPC と規則)。値 (と follow の行) の
   * 合計が atMostBytes を超える手前まで読み、残りは読まない。どのキーを覚えたかは hasLocal で分かる。値を返さないのは、
   * 「読まなかった」と「無い」を取り違えないためである。持たない実装では、先読みをしない。
   */
  prefetch?(keys: readonly Uint8Array[], opts: { follow?: readonly KeyFollow[]; ride?: readonly Uint8Array[]; atMostBytes: number }): Promise<void>;

  /**
   * 未確定書込を 1PC または TxDO 2PC で原子コミットする。
   * 失敗 (ConflictError / StaleSchemaError 等) で reject した場合、ハンドルは内部の未確定書込と
   * ロックを破棄して終了状態 (アボート済み) へ遷移する。
   */
  commit(): Promise<{ commitTs: HlcBytes }>;
  /** 取引を破棄して終了する。すでに終了済みのハンドルに対しても冪等に成功する。 */
  rollback(): Promise<void>;
}

export type TxnBehavior = "DEFERRED" | "IMMEDIATE" | "EXCLUSIVE";

export interface TxnClient {
  /** 仮想時計・タイマー・乱数の供給源 (autocommit DML 有界再試行の予算計測に使う)。 */
  readonly runtime: Runtime;
  getCatalog(opts?: { fresh?: boolean }): Promise<CatalogSnapshot>;
  /** requestId は 1 つの文のやり直しで同じ値にする。オンライン DDL は、同じ番号の残ったジョブの続きをする (Q2e)。 */
  executeDdl(ddlOp: CatalogDdlMutation, opts?: { readonly requestId?: string }): Promise<CatalogSnapshot>;
  begin(opts?: {
    readOnly?: boolean;
    minReadTs?: HlcBytes;
    behavior?: TxnBehavior;
    /** 読取開始前に正規キー順で事前取得する揮発ロック対象キー (Q2d)。 */
    lockKeys?: readonly Uint8Array[];
  }): Promise<TxnHandle>;
}
