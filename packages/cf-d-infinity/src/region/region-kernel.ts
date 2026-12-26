import { bytesToHex, compareBytes, decodeDataKeyHeader, decodeIndexKeyHeader, nextKeyAfter } from "../codec/key";
import { rowKeyOfKeyEntry } from "../codec/index-entry";
import type {
  CoprocessorExecResult,
  CoprocessorReq,
  CoprocessorRunner,
  KeyFollow,
  KeySpan,
  KindFilter,
  KvEntry,
  KvScanReq,
  RegionDescriptor,
  WriteOp,
} from "../contracts/phase1";
import {
  ConflictError,
  MAX_CONFLICT_KEYS,
  NotOwnerError,
  ResourceLimitError,
  RetryableSplitError,
  StaleSchemaError,
} from "../errors";
import { compareHlc, decodeHlc, DEFAULT_MAX_CLOCK_OFFSET_MS, HlcClock, nextHlcAfter, type Clock, type HlcBytes } from "../hlc";
import { isSingleWriterTxId } from "../txn/fan-out";
import { MAX_REGION_COMMIT_BYTES, type SqliteKvBackend } from "../storage/backend";
import {
  decodeBatch,
  encodeBatch,
  validateBatchSize,
  lastWrites,
  MvccStore,
  type BackfillPin,
  type HydrationStep,
  type SnapshotPin,
  type SstRef,
  type StorageFaults,
  type StatsPage,
  type StatsTable,
  type StoreCursor,
  type StoreRows,
  type WalEntry,
} from "../storage/mvcc-store";
import type {
  AcquireVolatileLockRequest,
  AdvisoryLockHint,
  LockAcquireResult,
  ReleaseVolatileLocksRequest,
  VolatileLockFaults,
} from "./volatile-lock";

export interface RegionFaults extends StorageFaults, VolatileLockFaults {
  noReadIntent?: boolean;
  noHlcCeiling?: boolean;
  noEmptyCheck?: boolean;
  readThroughIntent?: boolean;
  /** Q2: 項目と一緒に読んだ行 (batchGet と scan の follow) のキーの、不確実性窓を調べない。 */
  followSkipsWindow?: boolean;
  /** Q3: 凍結した親が MetaDO の決定を待たず、自分の時計だけで再開する。 */
  parentSelfUnfence?: boolean;
  /** Q3: 共有 Read-Intent が残っていても凍結する。 */
  drainSkipsReadIntent?: boolean;
  /** Q3・Q12: 子が親の時計下限を吸収しない。復元した Region は、バックアップの時刻を下限として継がない。 */
  noClockInherit?: boolean;
  /** Q12: 時刻の固定が、その時刻より前の未決定の予約を待たない。バックアップは、後で確定する取引の片方だけを写す。 */
  pinIgnoresIntent?: boolean;
  /** Q3: 同じ親・epoch に 2 つの splitId を許す。 */
  duplicateSplit?: boolean;
  /** Q7: 未解決の Write-Intent を残したまま凍結・退役する。 */
  cutoverWithIntent?: boolean;
  /** Q7: 退役した親がデータを消さず、古い経路の読取に答え続ける。 */
  staleRouteDoubleRead?: boolean;
  /** Q7: 子が親の確定結果を引き継がない。 */
  lost1pcOutcomeOnSplit?: boolean;
  /** Q1: 再送が届き得る間に確定結果を回収する。 */
  gcEndedEarly?: boolean;
  /** Q2: Read-Refresh で版だけを検査し、引き上げ先より前の Write-Intent を無視する。 */
  refreshIgnoresIntent?: boolean;
  /** Q2: Read-Refresh で読取済みの Region の時計を進めない。 */
  refreshNoClock?: boolean;
  /** Q2: 再起動のたびに HLC が物理時計から離れていく (HlcClockOptions を参照)。 */
  hlcAheadOfWall?: boolean;
  /** Q7: 予約中の Split と非オンライン DDL が互いを見ない。 */
  ddlIgnoresSplit?: boolean;
  /** Q7: Split の子が、凍結した親が最後に持っていた F1 の 2 版の窓 (minSchemaEpoch, schemaEpoch) を継がない。 */
  splitLosesF1Window?: boolean;
  /** Q4: 直前の epoch の保持者を締め切らずに次の版を開く。 */
  twoStepEpochDrift?: boolean;
  /** Q9: 非オンライン DDL (CREATE TRIGGER) を確定しても、1 つ前の版の書込を受け付け続ける。 */
  ddlKeepsOldVersion?: boolean;
  /** Q6: 走査の固定に、まだ R2 に無い WAL の末尾を含めない。 */
  skipUnflushedTail?: boolean;
  /** Q6: 固定された .sst と WAL も R2 から回収する。 */
  gcDropsPinnedSst?: boolean;
  /** Q11: stagedChunkCount 指定時にチャンク欠損の検査を省き、残存チャンクだけで部分適用する。 */
  commitMissingStagedChunk?: boolean;
  /** Q11: staged_writes の TTL GC で prepared 保護を外し、2PC 予約中のチャンクも回収する。 */
  gcPreparedStagedChunk?: boolean;
  /** Q2b: Single-Writer の commitTs を prepTs のまま (次 HLC に進めず) 発行する。 */
  swCommitAtPrepTs?: boolean;
  /** Q2b: Read-Refresh が未解決の非オンライン DDL 柵 (next_epoch IS NOT NULL) を無視する。 */
  refreshIgnoresDdlFence?: boolean;
  /** Q12: 時刻の固定が、T より前に予約した未解決の非オンライン DDL を待たない。 */
  pinIgnoresDdlFence?: boolean;
}
/** hydrating は経路表に載る前の Split の子。公開前に誤って要求へ答えないよう active と区別する。 */
export type Lifecycle = "hydrating" | "active" | "draining" | "frozen" | "retired";
/** Region の状態と、行を読まずに分かる大きさ。 */
export interface RegionSizeSummary {
  readonly regionId: string;
  readonly routeEpoch: number;
  readonly lifecycle: Lifecycle;
  readonly span: KeySpan;
  readonly seq: number;
  readonly flushedSeq: number;
  readonly activeGenerations: number;
  readonly databaseBytes: number | null;
}
export interface ChildOrigin {
  readonly splitId: string;
  readonly parentRegionId: string;
  readonly schemaEpoch: number;
}
export interface RegionOptions {
  faults?: RegionFaults;
  genMaxBatches?: number;
  coprocessorRunner?: CoprocessorRunner;
  /** 初回の構築でだけ使う。指定した Region は水和が終わるまで要求を受け付けない。 */
  childOf?: ChildOrigin;
  /** 確定結果 (ended_txns) を残す期間。既定は OUTCOME_RETENTION_MS。 */
  endedRetentionMs?: number;
  /** 組み立て中の .sst を R2 の GC から守る期間。既定は SST_LEASE_MS。 */
  sstLeaseMs?: number;
}
/** 応答を失った確定を再送してよい期間。過ぎたら結果は不明として諦める。RPC の輸送層が行う再送もこの中に収める。 */
export const COMMIT_RETRY_BUDGET_MS = 60_000;
/**
 * 終わった取引の結果を残す期間。応答を失った確定の再送に、最初と同じ結果を返すためにある。退役した親の代わりに
 * 子が答える分も同じ期間だけ運ぶ。再送が届き得る期間に Region 間の時計のずれを足したものより長くなければ、
 * 再送を新しい取引とみなして 2 回適用してしまう (Q1 の appliedOnce)。
 */
export const OUTCOME_RETENTION_MS = 10 * 60_000;
/**
 * .sst の書き出しが最後に進んでから、R2 の GC に渡すまでの期間。1 ページの書き出しと PUT がこの間に終わればよいので、
 * .sst の大きさには依らない。書き終えた .sst を使うのは、固定を取った走査か Split で、どちらも GC が別に確かめる。
 */
export const SST_LEASE_MS = 10 * 60_000;
/** .sst の書き出しが次のページへ進まないまま、止まったとみなすまでの時間。 */
export const SST_STALL_MS = 30_000;
/** 書き出しの確定結果 1 件につき、取引 ID の他に数える大きさ。 */
const OUTCOME_OVERHEAD = 20;
/**
 * 読取の 1 回の応答 (scan・batchGet・execCoprocessor) に載せる大きさの既定値。DO の RPC の上限 (32 MiB) には、行の大きさにも、
 * 行がいくつの Region に分かれているかにも依らず届かない。
 */
export const DEFAULT_SCAN_BYTES = 1 << 20;
/** 分けて返せない Coprocessor の出力 (部分集約と上位 N 件) の上限。運ぶときに増える分を見込み、RPC の上限の半分に置く。 */
export const MAX_BLOCKING_COPROCESSOR_RPC_BYTES = 16 * 1024 * 1024;
/** 故障 parentSelfUnfence が勝手に再開するまでの時間。 */
export const SELF_UNFENCE_MS = 100;

/** 書き出しの続きの位置。版を全て出した後に、確定結果を終わった順に、出し始めた時点の最後 (end) まで出す。 */
export type SnapshotCursor = StoreCursor | { readonly in: "outcomes"; readonly after: number; readonly end: number };
export interface SnapshotRows extends StoreRows {
  outcomes: { txId: string; commitTs: HlcBytes; endedAtMs: number }[];
}
/** 書き出しの 1 ページと、それを写した時点の Region の状態。 */
export interface SnapshotPage extends SnapshotRows {
  regionId: string;
  span: KeySpan;
  seq: number;
  lowWater: HlcBytes;
  clockFloor: HlcBytes;
  schemaEpoch: number;
  next: SnapshotCursor | null;
}
/**
 * Region が受け付ける epoch の範囲 [minSchemaEpoch, schemaEpoch] と、進行中の backfill の固定 (Q4)。
 * 凍結した親では変わらないので、Split の子は FreezeResult の値をそのまま継げば、親が約束したことを守り続けられる。
 */
export interface SchemaWindow {
  schemaEpoch: number;
  minSchemaEpoch: number;
  backfill: BackfillPin | null;
}
/**
 * 凍結した親から子が継ぐ、R2 の走査の固定 (Q6)。親の行は退役で消えるので、以後は子が親の .sst と WAL を守り、固定が
 * 全て外れたら消す。retired は、R2 にまだ何か残っているかもしれない退役済みの祖先 (この親を含む)。
 *
 * pins は両方の子が継ぐ。固定した時刻の旧版は、どちらの子にも残さなければならない。retired は片方の子だけが継ぐ
 * (SplitCoordinator)。凍結した親に固定が増えることも、親の固定の期限が延びることもないので、継いだ pins だけで、親の列から何を
 * 消してよいかを 1 つの子が決められる。片付ける子が減っても、消す回が減るだけで、早く消えるようになるものはない。
 */
export interface SnapshotInheritance {
  pins: SnapshotPin[];
  retired: string[];
}
export interface FreezeResult extends SchemaWindow {
  snapshots: SnapshotInheritance;
  frozenSeq: number;
  clockFloor: HlcBytes;
  lowWater: HlcBytes;
}
interface Epoch {
  routeEpoch: number;
  schemaEpoch: number;
}
/** 取引の読取時刻。readTs がなければ、宛先の Region が自分の時計で発行し、応答に載せて返す。 */
export interface Snapshot {
  readTs?: HlcBytes;
  /** 発行する時刻の下限。同じ Worker が既に見た確定より後から始める。 */
  minReadTs?: HlcBytes;
  /** 不確実性窓の上端。(readTs, maxReadTs] に版があれば、値を返さずにその時刻を返す。窓を調べ終えた読取は省く。 */
  maxReadTs?: HlcBytes;
  /** 真のとき、不確実性窓を調べない読取でもこの Region の現在時計 clockTs を応答に載せる (Single-Writer Read-Fence 用)。 */
  wantClock?: boolean;
  /** ホットキーに対する get/batchGet 相乗り揮発ロック要求 (executeRegionRpc が処理する、Q2d)。 */
  advisoryLock?: AdvisoryLockHint;
}
export interface CommitRequest extends Epoch {
  txId: string;
  /** readSpans を読んだ時刻。何も読んでいない取引は持たない。 */
  readTs?: HlcBytes;
  minReadTs?: HlcBytes;
  readSpans: readonly KeySpan[];
  writeOps: readonly WriteOp[];
  /** `stageWriteChunk` で事前送出したチャンク数 (0 または省略時はインライン `writeOps` のみ)。 */
  stagedChunkCount?: number;
  /** この取引が保持する揮発ロックの所有者 ID。確定・中止時に executeRegionRpc が即時解放する (Q2d)。 */
  lockOwnerId?: string;
}
export interface PrepareRequest extends CommitRequest {
  expiresAtMs: number;
  newSchemaEpoch?: number;
}
/** `commit()` 開始後に 1 MiB を超える書込を分割して事前送出する 1 チャンク (Q11)。 */
export interface StagedWriteChunkRequest extends Epoch {
  txId: string;
  chunkIdx: number;
  writeOps: readonly WriteOp[];
  expiresAtMs: number;
}
export interface BackfillBatch extends Epoch {
  backfillId: string;
  /** 索引エントリの元になった表の時刻 S。 */
  snapshotTs: HlcBytes;
  entries: readonly KvEntry[];
}
export interface UniqueBackfillBatch extends Epoch {
  /** entries の元になった行を読んだ時刻。 */
  readTs: HlcBytes;
  entries: readonly KvEntry[];
  /** エントリの値のうち、先頭の索引列の数。その後ろが行の主キーになる。 */
  keyColumns: number;
}
export interface UniqueBackfillResult {
  /** 行から読み直す entries の位置。 */
  stale: number[];
  /** 読んだ時刻に、別の行が同じ値を持っていた entries の位置。 */
  duplicate: number | null;
  /** この Region の全ての版より後の時刻。これ以後の時刻で読み直せば、今ある版のせいで stale になることはもうない。 */
  clock: HlcBytes;
}
/** 掃除の 1 束。Region が自分の区間を先頭から走査し、キーも値も外へ出さずに消す。 */
interface SweepBatch extends Epoch {
  /** 掃除する区間のうち、まだ済んでいない部分。 */
  span: KeySpan;
  maxRows: number;
  maxBytes: number;
}
export interface IndexSweepBatch extends SweepBatch {
  /** ローカル索引のエントリは表の行と同じ区間に並ぶので、この索引のものだけを消す。 */
  indexId: number;
  /** 掃除の墓標を書く時刻。索引エントリを書く版の DML が確定した全ての時刻より後。 */
  sweepTs: HlcBytes;
}
export interface TableSweepBatch extends SweepBatch {
  /**
   * DROP TABLE の確定時刻。表の全ての版より後。null なら、公開されないまま中止した表 (Q9)。中止を記録した Region には
   * 書込がもう届かないので、Region ごとにその時点の時刻で消してよい。
   */
  sweepTs: HlcBytes | null;
}
export interface StagedBatch extends Epoch {
  /** 表を作った取引。 */
  txId: string;
  /** 同じ Region に送る束の番号。再送は同じ番号を使う。 */
  batch: number;
  writeOps: readonly WriteOp[];
}
export interface SnapshotPinRequest extends Epoch {
  /** 1 つの問い合わせの 1 つの pinTs につき 1 つ。同じ名前で取り直すと期限が延びる。 */
  pinId: string;
  pinTs: HlcBytes;
  expiresAtMs: number;
  /** 走査が読む区間。ここにある pinTs より前の Write-Intent を解決してから固定する。 */
  spans: readonly KeySpan[];
}
export interface SnapshotCaptureRequest extends SnapshotPinRequest {
  /** 応答に載せる WAL の末尾の大きさの上限。超えたら R2 へ流してから取り直させる。 */
  maxTailBytes: number;
  /**
   * .sst より後の確定が R2 にこの件数より多ければ、.sst を作り直してから取り直させる。重ねる量を減らす目安であって、
   * 正しさには関わらない。作る間にも WAL は伸びるので、作り直した後の要求では Infinity にする。
   */
  maxWalEntries: number;
  /** 固定済みの .sst を手放し、今の最も新しいものから選び直す。前の写しは、以後は読めなくなることがある。 */
  repin?: boolean;
  /** needs_sst と答えられた場合に作る .sst の名前。同じ Region の書き出しを重ねないよう、担当を答えと同時に決める。 */
  buildId: string;
}
/**
 * pinTs の時点を R2 だけから組み立てるための入力。.sst に、R2 の WAL (sst.seq, r2FlushedSeq] と tailEntries を
 * 重ねる。tailEntries は残りの (max(sst.seq, r2FlushedSeq), tailSeq] の全体で、固定と同時に写してある。親が直後に分割されて
 * 消えても、もう Region に尋ねることはない。
 */
export interface CapturedSnapshot extends Epoch {
  regionId: string;
  pinTs: HlcBytes;
  sst: SstRef;
  r2FlushedSeq: number;
  tailSeq: number;
  tailEntries: WalEntry[];
  lowWater: HlcBytes;
}
/** R2 の列から消してはならないもの。ここに無い .sst は、以後も使われることはない。 */
export interface R2Retention {
  ssts: readonly { readonly snapshotId: string; readonly seq: number }[];
  /** これより前の WAL は、どの .sst から読み始めても要らない。 */
  minKeepWalSeq: number;
  /** 答えた時点の seq。この後に始まる書き出しの seq は必ずこれ以上になる。 */
  seq: number;
}
export type Decision = { decision: "commit"; commitTs: HlcBytes } | { decision: "abort" };
interface IntentBlockers {
  status: "blocked_by_intent";
  blockingTxIds: string[];
  blockingRegionId: string;
  /** 各 blockingTxId の期限 (prepared.expires_at_ms)。暗黙登録 2PC の Push-to-Resolve が TxDO へ渡す。 */
  blockingExpiresAtMs?: Readonly<Record<string, number>>;
}
interface Stamp {
  /** この Region が発行した readTs。 */
  readTs?: HlcBytes;
  /** 窓を調べた時点のこの Region の時計。これより後の確定は、取引の開始より後のもの。 */
  clockTs?: HlcBytes;
  /** 相乗りした advisoryLock の取得に成功したか (Q2d)。 */
  lockGranted?: boolean;
}
export type ReadResult<T> = Stamp &
  (
    | { status: "ok"; value: T }
    | IntentBlockers
    | { status: "uncertainty_bump"; bumpTs: HlcBytes; bumpedValue?: T }
  );
type WriteResult<T> = ({ ok: true } & T) | ({ ok: false } & IntentBlockers);

export const point = (key: Uint8Array): KeySpan => ({ startKey: key, endKey: nextKeyAfter(key) });

// 入口から永続化まで同期実行する。別 DO の決定照会は必ず呼出元に戻して行う。
export class RegionKernel {
  readonly store: MvccStore;
  private hlc: HlcClock;
  private readonly faults: RegionFaults;
  private readonly owner: RegionDescriptor;
  private readonly endedRetentionMs: number;
  // 適用済みの全ての版の時刻の上限。これ以降の時刻からの変更の検査は、行を読まずに終わる。
  private applied: HlcBytes;

  constructor(
    private readonly db: SqliteKvBackend,
    descriptor: RegionDescriptor,
    private readonly clock: Clock,
    private readonly options: RegionOptions = {},
  ) {
    this.store = new MvccStore(db, { ...options, nowMs: () => clock.now() });
    this.faults = options.faults ?? {};
    this.endedRetentionMs = options.endedRetentionMs ?? OUTCOME_RETENTION_MS;
    if (this.endedRetentionMs <= COMMIT_RETRY_BUDGET_MS + DEFAULT_MAX_CLOCK_OFFSET_MS)
      throw RangeError("endedRetentionMs must outlast commit retries and clock skew");
    this.store.transact(() => {
      if (this.lifecycle === "retired") return;
      if (this.store.meta("region_span") === undefined) {
        const { startKey, endKey } = descriptor.span;
        this.store.setMeta("region_span", JSON.stringify([Array.from(startKey), Array.from(endKey)]));
        this.store.setMeta("region_id", descriptor.regionId);
        this.store.setMeta("route_epoch", descriptor.routeEpoch);
        this.setSchemaEpoch(options.childOf?.schemaEpoch ?? 1);
        if (options.childOf) {
          this.store.setMeta("lifecycle", "hydrating");
          this.store.setMeta("origin_split", options.childOf.splitId);
          this.store.setMeta("origin_region", options.childOf.parentRegionId);
        }
      }
      db.exec(
        `CREATE TABLE IF NOT EXISTS prepared(tx_id TEXT PRIMARY KEY, prep_ts BLOB NOT NULL, next_epoch INTEGER,
          req_epoch INTEGER NOT NULL, expires_at_ms INTEGER NOT NULL DEFAULT 0, sw_commit_ts BLOB)`,
      );
      // 既存 DO の prepared 表に expires_at_ms / sw_commit_ts 列が無ければ自動補完する (Q2b/Q2c)。
      const prepCols = new Set(db.exec("PRAGMA table_info(prepared)").map((r) => r.name as string));
      if (!prepCols.has("expires_at_ms")) db.exec("ALTER TABLE prepared ADD COLUMN expires_at_ms INTEGER NOT NULL DEFAULT 0");
      if (!prepCols.has("sw_commit_ts")) db.exec("ALTER TABLE prepared ADD COLUMN sw_commit_ts BLOB");
      db.exec(`CREATE TABLE IF NOT EXISTS intents(tx_id TEXT, kind TEXT, start_key BLOB, end_key BLOB,
        prep_ts BLOB, mutations_blob BLOB, expires_at_ms INTEGER, PRIMARY KEY(tx_id,kind,start_key,end_key))`);
      db.exec("CREATE INDEX IF NOT EXISTS by_span ON intents(start_key,end_key)");
      db.exec(`CREATE TABLE IF NOT EXISTS ended_txns(tx_id TEXT PRIMARY KEY, outcome TEXT, commit_ts BLOB,
        ended_at_ms INTEGER NOT NULL)`);
      db.exec(`CREATE TABLE IF NOT EXISTS staged_writes(tx_id TEXT NOT NULL, chunk_idx INTEGER NOT NULL,
        batch BLOB NOT NULL, expires_at_ms INTEGER NOT NULL, PRIMARY KEY(tx_id,chunk_idx))`);
      db.exec("CREATE TABLE IF NOT EXISTS retired_ancestors(region_id TEXT PRIMARY KEY, forget_after_ms INTEGER NOT NULL)");
    });
    const span = this.store.meta("region_span");
    if (span) {
      const [start, end] = JSON.parse(span as string);
      this.owner = {
        regionId: this.store.meta("region_id") as string,
        routeEpoch: this.store.meta("route_epoch") as number,
        span: { startKey: new Uint8Array(start), endKey: new Uint8Array(end) },
      };
      if (descriptor.regionId !== this.owner.regionId)
        throw new NotOwnerError(descriptor.regionId, descriptor.routeEpoch);
    } else this.owner = descriptor;
    this.hlc = this.loadClock();
    // 再起動前に適用した版は、永続化済みの上限より必ず前にある。
    this.applied = this.hlc.current();
  }

  private loadClock() {
    return new HlcClock(
      this.clock,
      this.faults.noHlcCeiling
        ? {}
        : {
            initialCeilingMs: this.store.meta("hlc_ceiling_ms") as number,
            persistCeiling: (ms) => this.store.setMeta("hlc_ceiling_ms", ms),
            hlcAheadOfWall: this.faults.hlcAheadOfWall,
          },
    );
  }
  private atomic<T>(fn: () => T): T {
    const ceiling = this.hlc.ceiling();
    try {
      return this.store.transact(fn);
    } catch (e) {
      // 上限更新も撤回された場合、メモリだけで未永続の上限を再利用しない。
      if (ceiling !== this.hlc.ceiling()) this.hlc = this.loadClock();
      throw e;
    }
  }

  get lifecycle(): Lifecycle {
    return this.store.meta("lifecycle") as Lifecycle;
  }
  private alive() {
    const state = this.lifecycle;
    if (state === "retired" || state === "hydrating")
      throw new NotOwnerError(this.owner.regionId, this.owner.routeEpoch, "region " + state, true);
  }
  private present() {
    if (this.lifecycle === "retired") this.alive();
  }
  // Drain 中は読取と既存取引の解決だけを続け、凍結中はどちらも新しい所有者が決まるまで待たせる。
  private accept(write: boolean) {
    this.alive();
    if (this.faults.parentSelfUnfence && this.lifecycle === "frozen") {
      if (this.clock.now() - (this.store.meta("frozen_at") as number) >= SELF_UNFENCE_MS)
        this.store.setMeta("lifecycle", "active");
    }
    if (this.lifecycle === "frozen" || (write && this.lifecycle === "draining"))
      throw new RetryableSplitError(this.owner.regionId);
  }
  issue(at?: HlcBytes) {
    this.alive();
    return at ? this.hlc.observe(at) : this.hlc.issue();
  }
  current() {
    this.alive();
    return this.hlc.current();
  }
  get schemaEpoch() {
    return this.store.meta("schema_epoch") as number;
  }
  get minSchemaEpoch() {
    return this.store.meta("min_schema_epoch") as number;
  }
  schemaWindow(): SchemaWindow {
    return { schemaEpoch: this.schemaEpoch, minSchemaEpoch: this.minSchemaEpoch, backfill: this.store.backfillPin };
  }
  /** 未決定の予約が作られた版。 */
  preparedEpochs(): number[] {
    return this.db.exec("SELECT DISTINCT req_epoch FROM prepared").map((r) => r.req_epoch as number);
  }
  /** 非オンライン DDL の切替 (Q7)。前の版は 1 つも受け付けない。 */
  private setSchemaEpoch(epoch: number) {
    this.store.setMeta("schema_epoch", epoch);
    if (!this.faults.ddlKeepsOldVersion) this.store.setMeta("min_schema_epoch", epoch);
  }

  /** 揮発ロック取得時の事前検査: active 状態・routeEpoch・schemaEpoch・所有区間を確かめる (Q2d)。 */
  checkLockTarget(req: Epoch & { key: Uint8Array }): void {
    this.accept(true);
    this.check(req, [point(req.key)]);
  }
  /** 揮発ロック引き渡し後の uncertainty_bump 返却前に読取側の状態と所有区間を確かめる (Q2d)。 */
  checkReadEpoch(req: Epoch, spans: readonly KeySpan[]): void {
    this.accept(false);
    this.check(req, spans);
  }

  private check(req: Epoch, spans: readonly KeySpan[]) {
    const { span, regionId, routeEpoch } = this.owner;
    if (
      req.routeEpoch !== routeEpoch ||
      spans.some(
        (s) =>
          compareBytes(s.startKey, s.endKey) >= 0 ||
          compareBytes(s.startKey, span.startKey) < 0 ||
          compareBytes(s.endKey, span.endKey) > 0,
      )
    ) {
      throw new NotOwnerError(regionId, routeEpoch);
    }
    // オンライン DDL の間は、公開中の版と 1 つ前の版の両方を受け付ける (Q4 の f1WindowSafe)。
    if (req.schemaEpoch < this.minSchemaEpoch) throw new StaleSchemaError(req.schemaEpoch, this.minSchemaEpoch);
    if (req.schemaEpoch > this.schemaEpoch) throw new StaleSchemaError(req.schemaEpoch, this.schemaEpoch);
  }

  // 確定時刻は全参加者の prep_ts より必ず後なので、時刻 T の読取は prep_ts が T 以上の書込を待たない。
  private blockers(spans: readonly KeySpan[], exclusive: boolean, readTs?: HlcBytes): string[] {
    const ids = new Set<string>();
    for (const s of spans) {
      const rows = this.db.exec(
        `SELECT tx_id FROM intents WHERE start_key<? AND end_key>? ${exclusive ? "" : "AND kind='write'"} ${readTs ? "AND prep_ts<?" : ""}`,
        s.endKey,
        s.startKey,
        ...(readTs ? [readTs] : []),
      );
      for (const row of rows) ids.add(row.tx_id as string);
    }
    return [...ids];
  }

  /** `ts` より前に予約した、未解決の非オンライン DDL。書込の予約を持たないことがあるので、`blockers` には現れない。 */
  private ddlBefore(ts: HlcBytes): string[] {
    return this.db.exec("SELECT tx_id FROM prepared WHERE next_epoch IS NOT NULL AND prep_ts<?", ts).map((row) => row.tx_id as string);
  }

  private expiryMap(txIds: readonly string[]): Record<string, number> | undefined {
    const out: Record<string, number> = {};
    let any = false;
    for (const txId of txIds) {
      const row = this.db.exec("SELECT expires_at_ms FROM prepared WHERE tx_id=?", txId)[0];
      const ms = row?.expires_at_ms as number | undefined;
      if (ms !== undefined && ms > 0) {
        out[txId] = ms;
        any = true;
      }
    }
    return any ? out : undefined;
  }

  private blocked(blockingTxIds: string[]): IntentBlockers {
    const blockingExpiresAtMs = this.expiryMap(blockingTxIds);
    return {
      status: "blocked_by_intent",
      blockingRegionId: this.owner.regionId,
      blockingTxIds,
      ...(blockingExpiresAtMs ? { blockingExpiresAtMs } : {}),
    };
  }

  private install(commitTs: HlcBytes, ops: readonly WriteOp[], txId?: string) {
    this.store.installInTransaction(commitTs, ops, txId);
    this.absorb(commitTs);
  }
  private absorb(ts: HlcBytes) {
    if (compareHlc(ts, this.applied) > 0) this.applied = ts;
  }
  /** spans の中で (after, upTo] に確定した最も新しい版の時刻。 */
  private newestIn(spans: readonly KeySpan[], after: HlcBytes, upTo: HlcBytes): HlcBytes | null {
    let newest: HlcBytes | null = null;
    if (compareHlc(this.applied, after) <= 0) return newest;
    for (const span of spans) {
      const ts = this.store.uncertaintyConflict(span, after, upTo);
      if (ts && (!newest || compareHlc(ts, newest) > 0)) newest = ts;
    }
    return newest;
  }

  // 取引が最初に触れる Region では、読取時刻の発行から読取までが 1 回の同期実行に収まる。発行した時刻は全ての
  // prep_ts より後なので、対象の Write-Intent は必ず解決してから読む (Q2 の条件 6)。予約に阻まれた応答にも発行済みの
  // 時刻を載せる。呼出側は同じ時刻で送り直すので、待つのは最初に見た予約だけで済み、書込が続いても終わる。
  //
  // covers は、この応答が値を返す区間。省けば spans の全部。予約は、値を返す分だけを調べればよい。窓は、応答が途中で切れても
  // 必ず spans の全部を調べる。呼出側は 1 度調べた宛先の窓を二度と尋ねないので、ここで残した分は誰も調べない。
  //
  // followed は、covers が値を読んで初めて分かった区間 (batchGet の follow が引いた行) を返す。covers の後で、その窓も調べる。
  private read<T>(
    req: Epoch & Snapshot,
    spans: readonly KeySpan[],
    fn: (ts: HlcBytes) => T,
    covers: (ts: HlcBytes) => readonly KeySpan[] = () => spans,
    followed?: () => readonly KeySpan[],
  ): ReadResult<T> {
    if (!(this.faults.staleRouteDoubleRead && this.lifecycle === "retired")) this.accept(false);
    this.check(req, spans);
    const ts = req.readTs ?? this.issue(req.minReadTs);
    const stamp: Stamp = req.readTs ? {} : { readTs: ts };
    this.store.assertReadable(ts);
    if (req.readTs && req.maxReadTs) {
      const bumpTs = this.newestIn(spans, ts, req.maxReadTs);
      stamp.clockTs = this.hlc.current();
      if (bumpTs) return { status: "uncertainty_bump", bumpTs, ...stamp };
    }
    const covered = covers(ts);
    if (followed && req.readTs && req.maxReadTs && !this.faults.followSkipsWindow) {
      const bumpTs = this.newestIn(followed(), ts, req.maxReadTs);
      if (bumpTs) return { status: "uncertainty_bump", bumpTs, ...stamp };
    }
    const blockingTxIds = this.faults.readThroughIntent ? [] : this.blockers(covered, false, ts);
    if (blockingTxIds.length) {
      if (req.wantClock && !stamp.clockTs) stamp.clockTs = this.hlc.current();
      return { ...this.blocked(blockingTxIds), ...stamp };
    }
    if (req.readTs) this.hlc.observe(ts);
    if (req.wantClock && !stamp.clockTs) stamp.clockTs = this.hlc.current();
    return { status: "ok", value: fn(ts), ...stamp };
  }
  get(req: Epoch & Snapshot & { key: Uint8Array }) {
    return this.read(req, [point(req.key)], (ts) => this.store.get(req.key, ts));
  }
  /**
   * 複数キーの点読取。返す値の Write-Intent を get と同じ規則で調べ、1 つでも阻まれれば断る。readTs の吸収は束全体で 1 回。
   * 値の i 番目は keys[i] の値 (なければ null)。値の合計が maxBytes (省けば 1 MiB) に収まる先頭の分だけを返すので、keys より
   * 短いことがある。1 件だけで超える値も、先頭なら返す。呼ぶ側は、返った件数の次のキーから、同じ readTs で読み続ける。
   *
   * follow を渡すと、読んだ値が宣言した主キーの索引の項目で、その指す行をこの Region が持つとき、行も同じ時刻で読んで rows の
   * i 番目に載せる (持たなければ null: 呼ぶ側が行の Region へ読みに行く)。行は「同じ時刻の、もう 1 つの点読取」で、予約と窓は
   * 項目と同じ規則で調べる (Q2)。行の大きさも maxBytes に数える。follow は、表ごとのものを並べて渡せる (いくつかの表の項目を
   * 1 回で読む束の先読み)。項目ごとの規則は同じ。
   */
  batchGet(
    req: Epoch & Snapshot & { keys: readonly Uint8Array[]; maxBytes?: number; follow?: KeyFollow | readonly KeyFollow[] },
  ): ReadResult<(Uint8Array | null)[]> & { rows?: (KvEntry | null)[] } {
    const { keys, maxBytes = DEFAULT_SCAN_BYTES, follow } = req;
    const spans = keys.map(point);
    const values: (Uint8Array | null)[] = [];
    const rows: (KvEntry | null)[] = [];
    const followed: KeySpan[] = [];
    const { span } = this.owner;
    const fill = (ts: HlcBytes) => {
      for (let bytes = 0; values.length < keys.length; ) {
        const key = keys[values.length]!;
        const value = this.store.get(key, ts);
        let row: KvEntry | null = null;
        const rowKey = follow && value ? rowKeyOfKeyEntry(follow, key, value) : null;
        if (rowKey && compareBytes(rowKey, span.startKey) >= 0 && compareBytes(rowKey, span.endKey) < 0) {
          const rowValue = this.store.get(rowKey, ts);
          if (rowValue) row = { key: rowKey, value: rowValue };
        }
        bytes += (value?.length ?? 0) + (row?.value.length ?? 0);
        if (values.length && bytes > maxBytes) break;
        values.push(value);
        rows.push(row);
        if (row) followed.push(point(row.key));
      }
      return [...spans.slice(0, values.length), ...followed];
    };
    const res = this.atomic(() => this.read(req, spans, () => values, fill, follow ? () => followed : undefined));
    return follow && res.status === "ok" ? { ...res, rows } : res;
  }
  /**
   * limit 行か maxBytes で切ったときだけ、応答に more を付ける。行数からは続きの有無が分からない。
   *
   * spans を渡すと、span の代わりにその区間 (昇順で互いに素) を順に (reverse なら後ろから) 続けて読む。同じ時刻の走査を 1 回の
   * RPC にまとめただけで、予約と窓は全部の区間を調べる。slot ごとに分かれた区間を、区間の数だけ往復せずに読むためにある。
   */
  scan(
    req: Omit<KvScanReq, "readTs" | "span"> & Epoch & Snapshot & { span?: KeySpan; spans?: readonly KeySpan[]; follow?: KeyFollow; only?: KindFilter },
  ): ReadResult<KvEntry[]> & { more?: true; rows?: (KvEntry | null)[] } {
    const { reverse, limit = Infinity, maxBytes = DEFAULT_SCAN_BYTES, follow, only } = req;
    // only: 表の `d/` の中の 1 つの kind だけを返す (行だけ、または 1 つの索引の項目だけ)。ほかの kind は、数えも返しもしない。
    const kept = (key: Uint8Array) => {
      const h = only && decodeDataKeyHeader(key);
      return !only || (h != null && h.tableId === only.tableId && h.kind === only.kind);
    };
    const spans = req.spans ?? [req.span!];
    const { span: own } = this.owner;
    let more = false;
    const entries: KvEntry[] = [];
    // follow: 読んだ項目が宣言した主キーの索引のもので、その指す行をこの Region が持つなら、行も同じ時刻で読んで rows の同じ位置に
    // 載せる (batchGet の follow と同じ規則。行の大きさも maxBytes に数える)。
    const rows: (KvEntry | null)[] = [];
    const followed: KeySpan[] = [];
    const fill = (ts: HlcBytes) => {
      let bytes = 0;
      for (let i = 0; i < spans.length && !more; i++) {
        const cur = this.store.openCursor(reverse ? spans[spans.length - 1 - i]! : spans[i]!, ts, reverse, only ? { only } : undefined);
        try {
          for (; !(more = entries.length >= limit); ) {
            const entry = cur.next();
            if (!entry) break;
            if (!kept(entry.key)) continue;
            let row: KvEntry | null = null;
            const rowKey = follow ? rowKeyOfKeyEntry(follow, entry.key, entry.value) : null;
            if (rowKey && compareBytes(rowKey, own.startKey) >= 0 && compareBytes(rowKey, own.endKey) < 0) {
              const value = this.store.get(rowKey, ts);
              if (value) row = { key: rowKey, value };
            }
            bytes += entry.key.length + entry.value.length + (row?.value.length ?? 0);
            if ((more = entries.length > 0 && bytes > maxBytes)) break;
            entries.push(entry);
            rows.push(row);
            if (row) followed.push(point(row.key));
          }
        } finally {
          cur.close();
        }
      }
      return entries;
    };
    // follow のない走査は、予約を調べてから読む。follow は、読んで初めて行のキーが分かるので、先に読んでから、行のキーの
    // 予約と窓も調べる (どちらも同じ同期の 1 歩の中で、同じ状態を読む)。
    const res = follow
      ? this.atomic(() => this.read(req, spans, () => entries, (ts) => (fill(ts), [...spans, ...followed]), () => followed))
      : this.read(req, spans, fill);
    const extra = { ...(more ? { more: true as const } : {}), ...(follow && res.status === "ok" ? { rows } : {}) };
    return { ...res, ...extra };
  }
  execCoprocessor(req: Omit<CoprocessorReq, "readTs"> & Epoch & Snapshot): ReadResult<CoprocessorExecResult> {
    return this.read(req, req.readSpans, (ts) => {
      const runner = this.options.coprocessorRunner;
      if (!runner) throw Error("missing coprocessor runner");
      const { maxBatchBytes = DEFAULT_SCAN_BYTES, maxBlockingBytes = MAX_BLOCKING_COPROCESSOR_RPC_BYTES } = req;
      const { readSpans, plan, resumeKey = null, maxBatchRows } = req;
      const res = runner(this.store, readSpans, ts, plan, resumeKey, maxBatchRows, maxBatchBytes, maxBlockingBytes);
      if (res.batch.selection !== undefined) throw Error("coprocessor batch is not compacted");
      return res;
    });
  }
  /**
   * 値を読まずに窓だけを調べる。多くの Region を巡る走査が、最初の行を渡す前に全ての宛先へ触れておくためにある。
   * 予約の解決は、後から実際に読む要求が行う。
   */
  probe(req: Epoch & Snapshot & { spans: readonly KeySpan[] }): ReadResult<null> {
    return this.read(req, req.spans, () => null, () => []);
  }
  /**
   * Read-Refresh。readTs で読んだ区間が bumpTs でも同じ値になるなら true を返し、以後の確定を bumpTs より後にする。
   * 読取時には無視できた予約も bumpTs 以下で確定し得るので、版に加えて prep_ts < bumpTs の予約も解決させる
   * (Q2 の条件 3・4)。旧版が回収済みで確かめられない場合も、変わったとみなす。
   */
  refresh(
    req: Epoch & { readTs: HlcBytes; bumpTs: HlcBytes; spans: readonly KeySpan[] },
  ): { status: "ok"; value: boolean; conflictKeys?: readonly Uint8Array[] } | IntentBlockers {
    this.accept(false);
    const { readTs, bumpTs, spans } = req;
    this.check(req, spans);
    const checked = this.faults.noEmptyCheck
      ? spans.filter((span) => {
          const cur = this.store.openCursor(span, readTs);
          try {
            return Boolean(cur.next());
          } finally {
            cur.close();
          }
        })
      : spans;
    if (compareHlc(readTs, this.store.lowWater) < 0) return { status: "ok", value: false };
    if (this.newestIn(checked, readTs, bumpTs)) {
      const conflictKeys: Uint8Array[] = [];
      for (const span of checked) {
        if (conflictKeys.length >= MAX_CONFLICT_KEYS) break;
        const k = this.store.changedKeySince(span, readTs);
        if (k) conflictKeys.push(k);
      }
      return conflictKeys.length ? { status: "ok", value: false, conflictKeys } : { status: "ok", value: false };
    }
    const ids = new Set(this.faults.refreshIgnoresIntent ? [] : this.blockers(checked, false, bumpTs));
    // 非オンライン DDL (Q7/Q9) は空の spans でも next_epoch の柵を持つ。Single-Writer の Read-Fence が
    // これをすり抜けて DDL の手前で確定しないよう、prep_ts < bumpTs の DDL 予約も解決させる (Q2b)。
    if (!this.faults.refreshIgnoresDdlFence) {
      for (const id of this.ddlBefore(bumpTs)) ids.add(id);
    }
    if (ids.size) return this.blocked([...ids]);
    if (!this.faults.refreshNoClock) this.hlc.observe(bumpTs);
    return { status: "ok", value: true };
  }

  private validate(req: CommitRequest, writes: KeySpan[], ddl = false): WriteResult<{ ts: HlcBytes }> {
    // DDL は全予約と排他。空の DDL も next_epoch だけで後続の書込を止める。
    const fences = this.db.exec("SELECT tx_id FROM prepared" + (ddl ? "" : " WHERE next_epoch IS NOT NULL"));
    const ids = new Set(fences.map((r) => r.tx_id as string));
    if (!ddl) {
      for (const id of this.blockers(writes, true)) ids.add(id);
      for (const id of this.blockers(req.readSpans, false)) ids.add(id);
    }
    if (ids.size) return { ok: false, ...this.blocked([...ids]) };
    const { readTs } = req;
    const floor =
      readTs && req.minReadTs
        ? compareHlc(readTs, req.minReadTs) >= 0
          ? readTs
          : req.minReadTs
        : (readTs ?? req.minReadTs);
    const ts = this.issue(floor);
    if (!readTs && req.readSpans.length) throw RangeError("read spans without a read timestamp");
    // 読んでいない書込先の版は検査しない。確定時刻はこの Region の全ての版より後なので順序は崩れず、検査すると、
    // 時計の進んだ Region への書込が、開始前に終わった確定を競合とみなして中止する (Q2)。
    for (const span of req.readSpans) {
      if (compareHlc(this.applied, readTs!) <= 0) break;
      if (this.faults.noEmptyCheck) {
        const cur = this.store.openCursor(span, readTs!);
        try {
          if (!cur.next()) continue;
        } finally {
          cur.close();
        }
      }
      const changed = this.store.changedKeySince(span, readTs!);
      if (changed) throw new ConflictError("read span changed", [changed]);
    }
    return { ok: true, ts };
  }

  private ended(txId: string): Decision | undefined {
    const row = this.db.exec("SELECT * FROM ended_txns WHERE tx_id=?", txId)[0];
    if (!row) return;
    if (row.outcome === "abort") return { decision: "abort" };
    const commitTs = row.commit_ts as HlcBytes;
    this.hlc.witnessCommitted(commitTs);
    return { decision: "commit", commitTs };
  }

  // HLC の物理部は再起動と時計の逆行を跨いで単調なので、保持期間もこれで測る。
  private nowMs() {
    return decodeHlc(this.hlc.current()).physicalMs;
  }
  private finish(txId: string, result: Decision) {
    this.db.exec(
      "INSERT INTO ended_txns VALUES(?,?,?,?)",
      txId,
      result.decision,
      result.decision === "commit" ? result.commitTs : null,
      this.nowMs(),
    );
    return result;
  }
  /**
   * 保持期間を過ぎた確定結果を、古い方から最大 limit 件まで回収する。行は終わった順に並ぶので、先頭だけを見れば足りる。
   * 水和で受け取った分は順序が前後するが、その間は回収が遅れるだけで、早すぎることはない。
   * 取引 ID が載った WAL が R2 に届くまでは残す。
   */
  gcEndedTxns(nowMs = this.nowMs(), limit = 1024): number {
    this.present();
    return this.store.transact(() => {
      const cutoff = this.faults.gcEndedEarly ? Infinity : nowMs - this.endedRetentionMs;
      const pending = this.store.unflushedTxIds();
      let removed = 0;
      for (const row of this.db.exec("SELECT tx_id,ended_at_ms FROM ended_txns ORDER BY rowid LIMIT ?", limit)) {
        if ((row.ended_at_ms as number) >= cutoff || pending.has(row.tx_id as string)) break;
        this.db.exec("DELETE FROM ended_txns WHERE tx_id=?", row.tx_id!);
        removed++;
      }
      return removed;
    });
  }

  /**
   * 大規模コミットの書込を `commit()` 開始後に分割して `staged_writes` へ事前送出する (Q11)。
   * - `SAVEPOINT` / DML 中には呼ばず、確定時にだけ使う。
   * - 同一 `(txId, chunkIdx)` の再送は冪等に上書きする。既に確定済みの再送は無視して後続 `commit1pc` の冪等応答へ譲る。
   * - Drain / Freeze 中は `RetryableSplitError` で拒否し、未 `prepare` の放置チャンクは Split Drain を止めない。
   */
  stageWriteChunk(req: StagedWriteChunkRequest): void {
    this.atomic(() => {
      this.alive();
      const prior = this.ended(req.txId);
      if (prior?.decision === "commit") return;
      if (prior) throw new ConflictError("transaction ended");
      if (this.prepared(req.txId)) throw new ConflictError("transaction already prepared");
      this.accept(true);
      if (!Number.isSafeInteger(req.chunkIdx) || req.chunkIdx < 0) throw new RangeError("invalid chunkIdx");
      if (!req.writeOps.length) throw new RangeError("empty staged write chunk");
      this.check(req, req.writeOps.map((op) => point(op.key)));
      const encoded = encodeBatch(req.writeOps);
      const existingBytes = this.db.exec(
        "SELECT ifnull(sum(length(batch)),0) AS n FROM staged_writes WHERE tx_id=? AND chunk_idx<>?",
        req.txId,
        req.chunkIdx,
      )[0]!.n as number;
      if (existingBytes + encoded.byteLength > MAX_REGION_COMMIT_BYTES + 4096)
        throw new ResourceLimitError("Region commit batch exceeds 16 MiB limit");
      this.db.exec(
        "INSERT OR REPLACE INTO staged_writes VALUES(?,?,?,?)",
        req.txId,
        req.chunkIdx,
        encoded,
        req.expiresAtMs,
      );
    });
  }

  private loadStagedOps(txId: string, stagedChunkCount: number): WriteOp[] {
    if (!Number.isSafeInteger(stagedChunkCount) || stagedChunkCount < 0)
      throw new RangeError("invalid stagedChunkCount");
    if (stagedChunkCount === 0) return [];
    const rows = this.db.exec(
      "SELECT chunk_idx, batch FROM staged_writes WHERE tx_id=? ORDER BY chunk_idx",
      txId,
    );
    if (
      !this.faults.commitMissingStagedChunk &&
      (rows.length !== stagedChunkCount || rows.some((r, i) => r.chunk_idx !== i))
    ) {
      throw new ConflictError("staged write chunk missing");
    }
    return rows.flatMap((r) => decodeBatch(r.batch as Uint8Array));
  }

  /**
   * 期限切れの未予約 `staged_writes` を回収する (Q11)。
   * `prepared` に登録済みの取引のチャンクは `finalize2pc` が消費するまで保護する。
   */
  gcStagedWrites(nowMs = this.clock.now()): number {
    this.present();
    return this.store.transact(() => {
      const before = this.db.exec("SELECT count(*) AS n FROM staged_writes")[0]!.n as number;
      if (this.faults.gcPreparedStagedChunk) {
        this.db.exec("DELETE FROM staged_writes WHERE expires_at_ms<=?", nowMs);
      } else {
        this.db.exec(
          "DELETE FROM staged_writes WHERE expires_at_ms<=? AND tx_id NOT IN (SELECT tx_id FROM prepared)",
          nowMs,
        );
      }
      const after = this.db.exec("SELECT count(*) AS n FROM staged_writes")[0]!.n as number;
      return before - after;
    });
  }

  hasStagedWrites(): boolean {
    if (this.lifecycle === "retired") return false;
    return !!this.db.exec("SELECT 1 FROM staged_writes LIMIT 1").length;
  }

  commit1pc(req: CommitRequest): WriteResult<{ commitTs: HlcBytes }> {
    return this.atomic(() => {
      this.alive();
      // 適用済みの再送には staged_writes 削除後・Drain・凍結中でも、水和で結果を継いだ子でも、最初と同じ答えを返す (Q11)。
      const prior = this.ended(req.txId);
      if (prior?.decision === "commit") return { ok: true, commitTs: prior.commitTs };
      if (prior || this.prepared(req.txId)) throw new ConflictError("transaction already registered");
      this.accept(true);
      const stagedOps = req.stagedChunkCount ? this.loadStagedOps(req.txId, req.stagedChunkCount) : [];
      const allOps = stagedOps.length ? [...stagedOps, ...req.writeOps] : req.writeOps;
      const ops = lastWrites(allOps);
      const writes = ops.map((op) => point(op.key));
      this.check(req, [...req.readSpans, ...writes]);
      const check = this.validate(req, writes);
      if (!check.ok) return check;
      const commitTs = check.ts;
      this.install(commitTs, ops, req.txId);
      if (req.stagedChunkCount) this.db.exec("DELETE FROM staged_writes WHERE tx_id=?", req.txId);
      this.finish(req.txId, { decision: "commit", commitTs });
      return { ok: true, commitTs };
    });
  }

  private prepared(txId: string) {
    return this.db.exec("SELECT * FROM prepared WHERE tx_id=?", txId)[0];
  }

  prepare2pc(req: PrepareRequest): WriteResult<{ prepTs: HlcBytes }> {
    return this.atomic(() => {
      const { txId, readSpans, newSchemaEpoch } = req;
      this.alive();
      if (this.ended(txId)) throw new ConflictError("transaction ended");
      const prev = this.prepared(txId);
      if (prev) return { ok: true, prepTs: prev.prep_ts as HlcBytes };
      this.accept(true);
      const stagedOps = req.stagedChunkCount ? this.loadStagedOps(txId, req.stagedChunkCount) : [];
      const inlineOps = lastWrites(req.writeOps);
      const ops = stagedOps.length ? lastWrites([...stagedOps, ...inlineOps]) : inlineOps;
      const writes = ops.map((op) => point(op.key));
      this.check(req, [...readSpans, ...writes]);
      // Q7 の DDL は全参加者で排他的に予約する。旧 epoch の予約は運ばない。
      if (newSchemaEpoch !== undefined && newSchemaEpoch !== this.schemaEpoch + 1) {
        throw new ConflictError("schema fence");
      }
      const check = this.validate(req, writes, newSchemaEpoch !== undefined);
      if (!check.ok) return check;
      const prepTs = check.ts;
      // 確定時の multi-part WAL が単一 Op 上限および 16 MiB コミット上限に収まることを割当ゼロで予約時に検証する。
      validateBatchSize(ops);
      this.db.exec(
        "INSERT INTO prepared VALUES(?,?,?,?,?,NULL)",
        txId,
        prepTs,
        newSchemaEpoch ?? null,
        req.schemaEpoch,
        req.expiresAtMs,
      );
      const inlineKeys = stagedOps.length && inlineOps.length ? new Set(inlineOps.map((op) => bytesToHex(op.key))) : null;
      const reserve = (s: KeySpan, op?: WriteOp, storeInline = true) => {
        this.db.exec(
          "INSERT OR IGNORE INTO intents VALUES(?,?,?,?,?,?,?)",
          txId,
          op ? "write" : "read",
          s.startKey,
          s.endKey,
          prepTs,
          op && storeInline ? encodeBatch([op]) : null,
          req.expiresAtMs,
        );
      };
      if (!this.faults.noReadIntent) for (const s of readSpans) reserve(s);
      // 事前ステージ済みの書込は staged_writes に既に永続化されており、intents にはロック区間だけを書いて二重書込を避ける (Q11)。
      ops.forEach((op, i) => {
        const storeInline = !stagedOps.length || (inlineKeys !== null && inlineKeys.has(bytesToHex(op.key)));
        reserve(writes[i]!, op, storeInline);
      });
      return { ok: true, prepTs };
    });
  }

  finalize2pc(req: Decision & { txId: string; lockOwnerId?: string }): Decision {
    return this.atomic(() => {
      this.alive();
      const { txId } = req;
      // 凍結後も退役までは、応答を失った TxDO に適用済みの結果を返し続ける。
      const prior = this.ended(txId);
      if (prior) return prior;
      const prep = this.prepared(txId);
      // F を決めた後の適用は子に届かない。予約がなければ中止の記録だけで、運んだデータには触れない。
      if (prep && this.lifecycle === "frozen") throw new RetryableSplitError(this.owner.regionId);
      if (req.decision === "commit") {
        // 確定の決定は全参加者の予約が揃った後にしか下らず、予約は決定の適用でしか消えない。
        // どちらもないのは、適用した後で結果を回収した場合だけ。
        if (!prep) return { decision: "commit", commitTs: req.commitTs };
        if (compareHlc(req.commitTs, prep.prep_ts as HlcBytes) <= 0) throw Error("invalid commit decision");
        this.hlc.witnessCommitted(req.commitTs);
        const stagedOps = this.db
          .exec("SELECT batch FROM staged_writes WHERE tx_id=? ORDER BY chunk_idx", txId)
          .flatMap((r) => decodeBatch(r.batch as Uint8Array));
        const inlineOps = this.db
          .exec("SELECT mutations_blob FROM intents WHERE tx_id=? AND kind='write' AND mutations_blob IS NOT NULL ORDER BY start_key", txId)
          .flatMap((r) => decodeBatch(r.mutations_blob as Uint8Array));
        const ops = stagedOps.length && inlineOps.length ? [...stagedOps, ...inlineOps] : stagedOps.length ? stagedOps : inlineOps;
        if (ops.length) this.install(req.commitTs, ops, txId);
        if (prep.next_epoch !== null) this.setSchemaEpoch(prep.next_epoch as number);
      }
      // abort が遅延した prepare に先着しても終了印を残し、staged_writes も同時に解放する。
      this.db.exec("DELETE FROM staged_writes WHERE tx_id=?", txId);
      this.db.exec("DELETE FROM intents WHERE tx_id=?", txId);
      this.db.exec("DELETE FROM prepared WHERE tx_id=?", txId);
      return this.finish(
        txId,
        req.decision === "commit" ? { decision: "commit", commitTs: req.commitTs } : { decision: "abort" },
      );
    });
  }

  /**
   * Single-Writer HLC Read-Fence (Q2b): 書込先が単一 Region W に閉じる分散取引の予約。
   * W 自身の readSpans を検証し、commitTs = nextHlcAfter(prepTs) を確定候補として固定し、
   * W の HLC を commitTs まで進めてから Write-Intent のみを永続化する (TxDO RPC 0 回・R_i 書込 0 回)。
   */
  prepareSingleWriter(req: PrepareRequest): WriteResult<{ prepTs: HlcBytes; commitTs: HlcBytes }> {
    return this.atomic(() => {
      const { txId, readSpans } = req;
      this.alive();
      if (!isSingleWriterTxId(txId)) throw new ConflictError("invalid single-writer txId");
      if (this.ended(txId)) throw new ConflictError("transaction ended");
      const prev = this.prepared(txId);
      if (prev) {
        const prepTs = prev.prep_ts as HlcBytes;
        const commitTs = (prev.sw_commit_ts as HlcBytes | null) ?? nextHlcAfter(prepTs);
        return { ok: true, prepTs, commitTs };
      }
      this.accept(true);
      const stagedOps = req.stagedChunkCount ? this.loadStagedOps(txId, req.stagedChunkCount) : [];
      const inlineOps = lastWrites(req.writeOps);
      const ops = stagedOps.length ? lastWrites([...stagedOps, ...inlineOps]) : inlineOps;
      const writes = ops.map((op) => point(op.key));
      this.check(req, [...readSpans, ...writes]);
      const check = this.validate(req, writes, false);
      if (!check.ok) return check;
      const prepTs = check.ts;
      const commitTs = this.faults.swCommitAtPrepTs ? prepTs : nextHlcAfter(prepTs);
      // W の時計を commitTs まで進め、以降に W 上で確定する別取引 (1PC 含む) が commitTs 以下に入り込まないようにする。
      this.hlc.observe(commitTs);
      validateBatchSize(ops);
      this.db.exec(
        "INSERT INTO prepared VALUES(?,?,NULL,?,?,?)",
        txId,
        prepTs,
        req.schemaEpoch,
        req.expiresAtMs,
        commitTs,
      );
      const inlineKeys = stagedOps.length && inlineOps.length ? new Set(inlineOps.map((op) => bytesToHex(op.key))) : null;
      const reserve = (s: KeySpan, op: WriteOp, storeInline: boolean) => {
        this.db.exec(
          "INSERT OR IGNORE INTO intents VALUES(?,?,?,?,?,?,?)",
          txId,
          "write",
          s.startKey,
          s.endKey,
          prepTs,
          storeInline ? encodeBatch([op]) : null,
          req.expiresAtMs,
        );
      };
      ops.forEach((op, i) => {
        const storeInline = !stagedOps.length || (inlineKeys !== null && inlineKeys.has(bytesToHex(op.key)));
        reserve(writes[i]!, op, storeInline);
      });
      return { ok: true, prepTs, commitTs };
    });
  }

  /**
   * Single-Writer HLC Read-Fence (Q2b): 全読取先 R_i の Read-Refresh 通過後に W へ確定適用する。
   * 先に resolveSingleWriter で中止されていれば ended_txns の abort を返し、二重結果にしない。
   */
  commitSingleWriter(req: { txId: string; commitTs: HlcBytes; lockOwnerId?: string }): Decision {
    return this.atomic(() => {
      this.alive();
      const { txId } = req;
      if (!isSingleWriterTxId(txId)) throw new ConflictError("invalid single-writer txId");
      const prior = this.ended(txId);
      if (prior) return prior;
      const prep = this.prepared(txId);
      if (prep && this.lifecycle === "frozen") throw new RetryableSplitError(this.owner.regionId);
      if (!prep) return { decision: "abort" };
      const expected = prep.sw_commit_ts as HlcBytes | null;
      if (expected && compareHlc(req.commitTs, expected) !== 0) throw Error("invalid single-writer commit timestamp");
      if (!this.faults.swCommitAtPrepTs && compareHlc(req.commitTs, prep.prep_ts as HlcBytes) <= 0)
        throw Error("invalid single-writer commit timestamp");
      this.hlc.witnessCommitted(req.commitTs);
      const stagedOps = this.db
        .exec("SELECT batch FROM staged_writes WHERE tx_id=? ORDER BY chunk_idx", txId)
        .flatMap((r) => decodeBatch(r.batch as Uint8Array));
      const inlineOps = this.db
        .exec("SELECT mutations_blob FROM intents WHERE tx_id=? AND kind='write' AND mutations_blob IS NOT NULL ORDER BY start_key", txId)
        .flatMap((r) => decodeBatch(r.mutations_blob as Uint8Array));
      const ops = stagedOps.length && inlineOps.length ? [...stagedOps, ...inlineOps] : stagedOps.length ? stagedOps : inlineOps;
      if (ops.length) this.install(req.commitTs, ops, txId);
      this.db.exec("DELETE FROM staged_writes WHERE tx_id=?", txId);
      this.db.exec("DELETE FROM intents WHERE tx_id=?", txId);
      this.db.exec("DELETE FROM prepared WHERE tx_id=?", txId);
      return this.finish(txId, { decision: "commit", commitTs: req.commitTs });
    });
  }

  /**
   * Single-Writer HLC Read-Fence (Q2b) の Push-to-Resolve / 保守回収。
   * 期限内かつ強制中止でなければ open を返し、期限切れまたは強制中止 (Worker 中止・Split Drain) なら
   * 予約と staged_writes を消して ended_txns に abort を刻み、以後の遅着 commitSingleWriter を永久に弾く。
   */
  resolveSingleWriter(req: { txId: string; abort?: boolean; lockOwnerId?: string }): { state: "open" } | Decision {
    return this.atomic(() => {
      this.alive();
      const { txId, abort = false } = req;
      if (!isSingleWriterTxId(txId)) throw new ConflictError("invalid single-writer txId");
      const prior = this.ended(txId);
      if (prior) return prior;
      const prep = this.prepared(txId);
      if (prep && this.lifecycle === "frozen") throw new RetryableSplitError(this.owner.regionId);
      if (!prep) return abort ? this.finish(txId, { decision: "abort" }) : { decision: "abort" };
      const expiresAtMs = prep.expires_at_ms as number;
      if (!abort && expiresAtMs > 0 && Math.max(this.clock.now(), this.nowMs()) < expiresAtMs) return { state: "open" };
      this.db.exec("DELETE FROM staged_writes WHERE tx_id=?", txId);
      this.db.exec("DELETE FROM intents WHERE tx_id=?", txId);
      this.db.exec("DELETE FROM prepared WHERE tx_id=?", txId);
      return this.finish(txId, { decision: "abort" });
    });
  }

  hasIntents() {
    this.alive();
    return !!this.db.exec("SELECT 1 FROM prepared LIMIT 1").length;
  }
  bumpSchemaEpoch(newEpoch: number) {
    this.store.transact(() => {
      this.accept(true);
      if (this.hasIntents()) throw new ConflictError("active intents");
      if (!Number.isSafeInteger(newEpoch) || newEpoch < this.schemaEpoch)
        throw new StaleSchemaError(newEpoch, this.schemaEpoch);
      this.setSchemaEpoch(newEpoch);
    });
  }

  // ---- オンライン DDL (Q4)。どの要求も、遅れて届いても二重に届いても、進んだ窓を戻さない ----

  private olderIntents(epoch: number): string[] {
    const rows = this.db.exec("SELECT tx_id FROM prepared WHERE req_epoch<? ORDER BY tx_id", epoch);
    return rows.map((r) => r.tx_id as string);
  }
  /**
   * minEpoch より前の版の要求を、これから先ずっと断る。受け付け済みの予約は確定し得るので、まだ残っていれば返す。
   * 空になるまで呼出側が解決して送り直す。1 度空になれば、その後に増えることはない。
   */
  fenceSchemaEpoch(minEpoch: number): {
    blockingTxIds: string[];
    blockingExpiresAtMs?: Readonly<Record<string, number>>;
    clock: HlcBytes;
  } {
    return this.atomic(() => {
      this.accept(false);
      if (!Number.isSafeInteger(minEpoch) || minEpoch > this.schemaEpoch)
        throw new StaleSchemaError(minEpoch, this.schemaEpoch);
      if (minEpoch > this.minSchemaEpoch) this.store.setMeta("min_schema_epoch", minEpoch);
      const blockingTxIds = this.olderIntents(minEpoch);
      const blockingExpiresAtMs = blockingTxIds.length ? this.expiryMap(blockingTxIds) : undefined;
      return {
        blockingTxIds,
        ...(blockingExpiresAtMs ? { blockingExpiresAtMs } : {}),
        clock: this.hlc.current(),
      };
    });
  }
  /**
   * 次の版を受け付け始める。全 Region が 1 つ前より古い版を締め切った後にだけ呼ぶ。
   * backfill はここで閉じ、固定も同時に外す。以後に届く再送は epoch が合わずに断られるので、墓標を回収してよい。
   * drainedTs は、前の版までの DML が確定した全ての時刻と、公開する索引のエントリの時刻 S より後の時刻。時計をそこまで
   * 進めてから開くので、次の版で始まる取引がそれより前の時刻で索引を読むことはない。
   */
  openSchemaEpoch(epoch: number, drainedTs: HlcBytes) {
    this.atomic(() => {
      this.accept(false);
      if (epoch <= this.schemaEpoch) return;
      const drained = this.minSchemaEpoch === epoch - 1 && !this.olderIntents(epoch - 1).length;
      if (epoch !== this.schemaEpoch + 1 || !(drained || this.faults.twoStepEpochDrift))
        throw new ConflictError("older schema epochs are not drained");
      this.store.setMeta("schema_epoch", epoch);
      this.store.setBackfillPin(null);
      this.hlc.witnessCommitted(drainedTs);
    });
  }
  /** 索引の走査に伴う要求は、この Region がまだその段階の版を最新としている間だけ受け付ける。 */
  private checkStage(req: Epoch, spans: readonly KeySpan[]) {
    this.check(req, spans);
    if (req.schemaEpoch !== this.schemaEpoch) throw new StaleSchemaError(req.schemaEpoch, this.schemaEpoch);
  }
  /**
   * 過ぎた固定の時刻 at (null なら今) の版を書く。check は要求の版と所有権を確かめ、plan は書くキーの区間と書込を決める。
   */
  private installAt<T>(
    at: HlcBytes | null,
    check: () => void,
    plan: (ts: HlcBytes) => { spans: readonly KeySpan[]; install: () => T },
  ): WriteResult<{ value: T }> {
    return this.atomic(() => {
      this.accept(true);
      check();
      const ts = at ?? this.issue();
      const { spans, install } = plan(ts);
      // ts より前に確定し得る予約は先に片付ける。ts 以降の予約は、確定すれば必ず ts より後の版になるので待たない。
      const blockingTxIds = this.blockers(spans, false, ts);
      if (blockingTxIds.length) return { ok: false, ...this.blocked(blockingTxIds) };
      // 以後の予約と確定を全て ts より後にしてから書く。
      this.hlc.observe(ts);
      const value = install();
      this.absorb(ts);
      return { ok: true, value };
    });
  }
  /**
   * この Region の現在時刻で版と墓標を固定し、その時刻を返す。S は全 Region の返り値の最大値にする。
   * reorg の公開後に発行するので、返す時刻は、索引を書かない版の DML が確定した全ての時刻より後になる。
   */
  pinBackfill(req: Epoch & { backfillId: string }): HlcBytes {
    return this.atomic(() => {
      this.accept(false);
      this.checkStage(req, []);
      const pin = this.store.backfillPin;
      if (pin?.id === req.backfillId) return pin.ts;
      const ts = this.issue();
      this.store.setBackfillPin({ id: req.backfillId, ts });
      return ts;
    });
  }
  applyBackfillBatch(req: BackfillBatch) {
    const { snapshotTs, entries, backfillId } = req;
    const spans = entries.map((e) => point(e.key));
    return this.installAt(snapshotTs, () => this.checkStage(req, spans), () => ({
      spans,
      install: () => this.store.installBackfillInTransaction(snapshotTs, entries, backfillId),
    }));
  }
  /**
   * 一意索引の backfill の 1 束 (Q4 の一意索引の条件 1・2)。u/ の Region だけで閉じる 1PC で、entries の元になった行を読んだ
   * 時刻から後にキーが変わっていないことを検証し、新しい確定時刻で書く。過去の時刻で書くと、その間に「キーが空いている」と
   * 読んだ DML の検証に掛からず、重複に気付かずに上書きされる。共有の予約も待つのは、その DML が先に確定し得るため。
   * 送り直しには、自分のエントリが既にある行として何もしないので、取引 ID は要らない。
   */
  applyUniqueBackfillBatch(req: UniqueBackfillBatch): WriteResult<{ value: UniqueBackfillResult }> {
    return this.atomic(() => {
      this.accept(true);
      const spans = req.entries.map((e) => point(e.key));
      this.checkStage(req, spans);
      const blockingTxIds = this.blockers(spans, true);
      if (blockingTxIds.length) return { ok: false, ...this.blocked(blockingTxIds) };
      const commitTs = this.issue(req.readTs);
      const { puts, stale, duplicate } = this.store.planUniqueBackfill(req.readTs, req.entries, req.keyColumns);
      if (puts.length) this.install(commitTs, puts);
      return { ok: true, value: { stale, duplicate, clock: commitTs } };
    });
  }
  /** 外した索引のエントリを、区間の先頭から 1 束だけ消し、続きの位置を返す。待つ相手は、消すキーを予約した取引だけ。 */
  sweepIndexBatch(req: IndexSweepBatch) {
    const { sweepTs, span, indexId, maxRows, maxBytes } = req;
    const dead = (key: Uint8Array) => (decodeDataKeyHeader(key)?.kind ?? decodeIndexKeyHeader(key)?.indexId) === indexId;
    return this.installAt(sweepTs, () => this.checkStage(req, [span]), (ts) => {
      const { keys, next } = this.store.planSweep(span, maxRows, maxBytes, dead);
      return { spans: keys.map(point), install: () => (this.store.eraseInTransaction(ts, keys), next) };
    });
  }
  /**
   * DROP TABLE した表の区間を先頭から 1 束だけ消し、続きの位置を返す。tableId は使い回さず、表を知る版は DROP の確定と
   * 同時に締め切ってあるので、この区間を読み書きする取引はもう現れない。だから後の DDL がどの版まで進んでいてもよい。
   */
  sweepTableBatch(req: TableSweepBatch) {
    const { sweepTs, span, maxRows, maxBytes } = req;
    return this.installAt(sweepTs, () => this.check(req, [span]), (ts) => {
      const { keys, next } = this.store.planSweep(span, maxRows, maxBytes);
      return { spans: [span], install: () => (this.store.eraseInTransaction(ts, keys), next) };
    });
  }

  // ---- 取引の中の DDL (Q9) ----

  /**
   * 取引が作ったばかりで、まだ誰も tableId を知らない表への書込を、確定の前に 1 束だけ書く。1 つの Region に書ける量が WAL の
   * 1 バッチを超えるときに使う。表は確定まで誰からも引けず、書くのもこの取引だけなので、検証も予約も要らない。
   * 中止を記録した後に届いた束は断る。受け付けると、掃除の済んだ表に行が残る (条件 6)。確定した後の再送も、新しい版を
   * 上書きしないよう断る。同じ番号の再送は 1 回だけ適用する。
   */
  stageUnpublishedBatch(req: StagedBatch): HlcBytes {
    return this.atomic(() => {
      this.alive();
      if (this.ended(req.txId)) throw new ConflictError("transaction ended");
      const id = `${req.txId}/${req.batch}`;
      const prior = this.ended(id);
      if (prior?.decision === "commit") return prior.commitTs;
      this.accept(true);
      this.check(req, req.writeOps.map((op) => point(op.key)));
      const commitTs = this.issue();
      this.install(commitTs, req.writeOps, id);
      this.finish(id, { decision: "commit", commitTs });
      return commitTs;
    });
  }

  /** 応答を失った 1PC の結果。退役した親に届いていた場合も、F まで再生した子が同じ答えを持つ。 */
  outcome(txId: string): Decision | null {
    return this.atomic(() => {
      this.alive();
      return this.ended(txId) ?? null;
    });
  }

  // ---- R2 への WAL と .sst ----

  // 凍結後に F まで流し切るため、退役前はどの状態でも読める。
  readUnflushedWal(afterSeq: number, limit: number, maxBytes?: number): WalEntry[] {
    this.present();
    return this.store.readUnflushedWal(afterSeq, limit, maxBytes);
  }
  markWalFlushed(seq: number) {
    this.present();
    this.store.markWalFlushed(seq);
  }
  status() {
    const retired = this.lifecycle === "retired";
    return {
      lifecycle: this.lifecycle,
      span: this.owner.span,
      seq: retired ? 0 : this.store.seq,
      flushedSeq: retired ? 0 : this.store.flushedSeq,
      /** 水和で入れ終えたページの数。復元 (Q12) の続きを進める者が、次に入れるページを知る。 */
      hydratedPages: retired ? 0 : ((this.store.meta("hydrated_pages") as number | undefined) ?? 0),
      /** 水和の最後のページまで入れ終えたか。 */
      hydrated: !retired && this.store.meta("base_seq") !== undefined,
    };
  }
  /** 行を読まずに分かる状態と大きさ (O(1))。行数・バイト数・分割キーは、呼ぶ側が storageStatsPage を回して数える。 */
  storageStats(): RegionSizeSummary {
    const retired = this.lifecycle === "retired";
    return {
      regionId: this.owner.regionId,
      routeEpoch: this.owner.routeEpoch,
      lifecycle: this.lifecycle,
      span: this.owner.span,
      seq: retired ? 0 : this.store.seq,
      flushedSeq: retired ? 0 : this.store.flushedSeq,
      ...(retired ? { activeGenerations: 0, databaseBytes: this.db.databaseBytes?.() ?? null } : this.store.storageStats()),
    };
  }
  /** 自分の区間の生きた行を、from から 1 ページ分だけ数える (MvccStore.statsPage)。退役した Region は空を返す。 */
  storageStatsPage(table: StatsTable, from: Uint8Array | null, maxRows: number): StatsPage {
    if (this.lifecycle === "retired") return { rows: 0, bytes: 0, tombstones: 0, checkpoints: [], next: null };
    return this.store.statsPage(this.owner.span, table, from, maxRows);
  }
  private get sstLeaseMs() {
    return this.options.sstLeaseMs ?? SST_LEASE_MS;
  }
  /**
   * .sst の材料を from の続きから maxBytes に収まるだけ返す。ページの間も確定は続けてよい (MvccStore.exportPage)。
   * 確定結果は最後に出す。書き出しを始めた後の確定の結果は WAL の再生でも渡るので、写っていてもいなくてもよい。
   * snapshotId を渡すと、そのページを登録するまで R2 の GC から守る。
   */
  exportSnapshotPage(from: SnapshotCursor | null, maxBytes: number, snapshotId?: string): SnapshotPage {
    this.alive();
    if (!(maxBytes > 0)) throw RangeError("maxBytes");
    const { store } = this;
    if (snapshotId !== undefined && !store.transact(() => store.leaseSst(snapshotId, !from, this.sstLeaseMs)))
      throw new ConflictError("the .sst build took too long");
    const state = {
      regionId: this.owner.regionId,
      span: this.owner.span,
      seq: store.seq,
      lowWater: store.lowWater,
      clockFloor: this.hlc.current(),
      schemaEpoch: this.schemaEpoch,
    };
    const rows = from?.in === "outcomes" ? { latest: [], undo: [], bytes: 0, next: null } : store.exportPage(from, maxBytes);
    const { latest, overflowLatest, undo, overflowUndo, next } = rows;
    const ov = {
      ...(overflowLatest?.length ? { overflowLatest } : {}),
      ...(overflowUndo?.length ? { overflowUndo } : {}),
    };
    const outcomes: SnapshotRows["outcomes"] = [];
    if (next) return { ...state, latest, undo, ...ov, outcomes, next };
    let { bytes } = rows;
    const end = from?.in === "outcomes" ? from.end : (this.db.exec("SELECT ifnull(max(rowid),0) AS n FROM ended_txns")[0]!.n as number);
    for (let after = from?.in === "outcomes" ? from.after : 0; ; ) {
      const ended = this.db.exec(
        `SELECT rowid AS at,* FROM ended_txns WHERE rowid>? AND rowid<=? AND outcome='commit' AND ended_at_ms>=?
         ORDER BY rowid LIMIT 256`,
        after,
        end,
        this.nowMs() - this.endedRetentionMs,
      );
      for (const r of ended) {
        const txId = r.tx_id as string;
        const size = txId.length + OUTCOME_OVERHEAD;
        if (bytes && bytes + size > maxBytes) return { ...state, latest, undo, ...ov, outcomes, next: { in: "outcomes", after, end } };
        bytes += size;
        outcomes.push({ txId, commitTs: r.commit_ts as HlcBytes, endedAtMs: r.ended_at_ms as number });
        after = r.at as number;
      }
      if (!ended.length) return { ...state, latest, undo, ...ov, outcomes, next: null };
    }
  }

  /** 全ページと目録を置き終えた .sst を、以後の走査の起点にする。 */
  registerSst(sst: SstRef) {
    this.alive();
    if (!this.store.transact(() => this.store.registerSst(sst, this.sstLeaseMs)))
      throw new ConflictError("the .sst build took too long");
  }

  // ---- R2 からの走査の固定 (Q6) ----

  /**
   * 以後 pinTs 以前の確定が増えないようにし、pinTs の版を期限まで残す。E の検査は、固定が成立するまで行う。成立した後に DDL が
   * 進んでも、時計は pinTs を過ぎているので、後の版が書く版も掃除の墓標も pinTs の結果を変えない。
   *
   * pinTs より前に予約した非オンライン DDL は、pinTs 以前の時刻で確定し、その時刻で掃除しうる。だから決着を待つ。待つ間は固定を
   * 残さないので、確定した後の取り直しは、E の検査で断られる (Q12 の backupCut)。
   */
  private pinTime(req: SnapshotPinRequest): IntentBlockers | null {
    this.accept(false);
    const { pinId, pinTs, spans } = req;
    const { regionId } = this.owner;
    const held = this.store.snapshotPins().filter((pin) => pin.pinId === pinId);
    if (held.some((pin) => compareHlc(pin.pinTs, pinTs) !== 0)) throw RangeError("a pin cannot move in time");
    this.check(held.length ? { ...req, schemaEpoch: this.schemaEpoch } : req, spans);
    this.store.assertReadable(pinTs);
    // 予約を調べる前に時計を進める。書込が途切れなくても、待つのは今ある予約だけで済む。
    this.hlc.observe(pinTs);
    const own = held.find((pin) => pin.regionId === regionId);
    const expiresAtMs = Math.max(req.expiresAtMs, own?.expiresAtMs ?? 0);
    const waitsFor = new Set([
      ...(this.faults.pinIgnoresIntent ? [] : this.blockers(spans, false, pinTs)),
      ...(this.faults.pinIgnoresDdlFence ? [] : this.ddlBefore(pinTs)),
    ]);
    if (!waitsFor.size || held.length) this.store.putSnapshotPin({ pinId, regionId, pinTs, expiresAtMs, sst: own?.sst ?? null });
    return waitsFor.size ? this.blocked([...waitsFor]) : null;
  }
  /** pinTs だけを固定する。多くの Region を読む問い合わせが、順番を待つ間に版を回収されないために先に取る。 */
  holdSnapshot(req: SnapshotPinRequest): { status: "ok" } | IntentBlockers {
    return this.atomic(() => this.pinTime(req) ?? { status: "ok" });
  }
  /**
   * pinTs を固定し、R2 から読むのに要るものを 1 回の同期実行で写す。取り直すと .sst は最初のまま、R2 に届いた位置と
   * 末尾は新しくなる。前に返した写しも、固定がある間は読み続けられる。
   */
  acquireSnapshotPin(
    req: SnapshotCaptureRequest,
  ):
    | { status: "ok"; snapshot: CapturedSnapshot }
    | { status: "needs_sst" | "building_sst" | "needs_flush" | "expired" }
    | IntentBlockers {
    return this.atomic(() => {
      const blocked = this.pinTime(req);
      if (blocked) return blocked;
      const { store } = this;
      const { regionId, routeEpoch } = this.owner;
      const pin = store.snapshotPins().find((p) => p.pinId === req.pinId && p.regionId === regionId);
      if (!pin) return { status: "expired" };
      const pinned = req.repin ? null : store.pinnedSst(pin);
      const sst = pinned ?? store.currentSst();
      // 選び直すのは重ねる版を減らすためなので、まだ R2 に届いていない分も数える。
      const newest = req.repin ? store.seq : store.flushedSeq;
      if (!sst || (!pinned && newest - sst.seq > req.maxWalEntries)) {
        if (store.claimSst(req.buildId, this.sstLeaseMs, Math.min(SST_STALL_MS, this.sstLeaseMs))) return { status: "needs_sst" };
        // 誰かが作っている。使える .sst があれば古いまま読み、なければ終わるのを待たせる。
        if (!sst || req.repin) return { status: "building_sst" };
      }
      const { flushedSeq: r2FlushedSeq, seq } = store;
      const skip = this.faults.skipUnflushedTail;
      const tailEntries = skip ? [] : store.walTail(sst.seq, req.maxTailBytes);
      if (!tailEntries) return { status: "needs_flush" };
      store.putSnapshotPin({ ...pin, sst: { snapshotId: sst.snapshotId, seq: sst.seq } });
      const tailSeq = skip ? Math.max(sst.seq, r2FlushedSeq) : seq;
      const { pinTs, schemaEpoch } = req;
      return {
        status: "ok",
        snapshot: { regionId, routeEpoch, schemaEpoch, pinTs, sst, r2FlushedSeq, tailSeq, tailEntries, lowWater: store.lowWater },
      };
    });
  }
  /** 問い合わせが終わった。親から継いだ分も外す。届かなくても期限で外れる。 */
  releaseSnapshotPin(pinId: string) {
    if (this.lifecycle !== "retired") this.store.transact(() => this.store.dropSnapshotPin(pinId));
  }
  /**
   * R2 の自分の列 (省略時) か、退役した祖先の列に残すもの。呼ぶ側は、消す候補を先に LIST してから尋ねる。順を逆にすると、
   * 尋ねた後に始まった書き出しのページまで、どこからも使われていないように見える。
   */
  r2Retention(ancestorId?: string): R2Retention {
    this.alive();
    const { store } = this;
    const ignorePins = !!this.faults.gcDropsPinnedSst;
    const own = store.retainSsts(ignorePins);
    const firstWal = (ssts: readonly { seq: number }[]) => Math.min(...ssts.map((s) => s.seq)) + 1;
    if (ancestorId === undefined)
      // .sst がまだ無い Region の WAL は、最初の .sst ができるまで全て残す。
      return { ssts: own, minKeepWalSeq: store.currentSst() ? firstWal(own) : 0, seq: store.seq };
    const pins = ignorePins ? [] : store.snapshotPins().filter((pin) => pin.regionId === ancestorId);
    const ssts = pins.flatMap((pin) => (pin.sst ? [pin.sst] : []));
    return { ssts, minKeepWalSeq: firstWal(ssts), seq: Infinity };
  }
  /** R2 にまだ何か残っているかもしれない退役済みの祖先。 */
  r2Ancestors(): string[] {
    this.alive();
    return this.db.exec("SELECT region_id FROM retired_ancestors ORDER BY region_id").map((r) => r.region_id as string);
  }
  /** 祖先の列が空になった。退役の直前に送られた PUT が遅れて届き得る間は、忘れずに次の回にも調べさせる。 */
  forgetR2Ancestor(ancestorId: string) {
    this.alive();
    this.db.exec("DELETE FROM retired_ancestors WHERE region_id=? AND forget_after_ms<=?", ancestorId, this.clock.now());
  }

  // ---- Split の子 (Q3: hydrate → catchUp → confirm) ----

  private inherit(txId: string, commitTs: HlcBytes, endedAtMs: number) {
    if (this.faults.lost1pcOutcomeOnSplit) return;
    this.db.exec("INSERT OR IGNORE INTO ended_txns VALUES(?,'commit',?,?)", txId, commitTs, endedAtMs);
  }
  installSnapshotPage(page: HydrationStep & SnapshotRows): number {
    return this.atomic(() => {
      this.present();
      if (this.lifecycle === "hydrating" && this.store.installHydratedPage(page, this.owner.span))
        for (const { txId, commitTs, endedAtMs } of page.outcomes) this.inherit(txId, commitTs, endedAtMs);
      return this.store.seq;
    });
  }
  applyReplay(entries: readonly WalEntry[]): number {
    return this.atomic(() => {
      this.present();
      if (this.lifecycle === "hydrating")
        for (const e of entries)
          if (this.store.applyReplayWalEntry(e.seq, e.commitTs, decodeBatch(e.batch), this.owner.span, e.txId) && e.txId)
            // 親での適用は確定時刻より後。子の時計の方が進んでいれば、その分だけ長く残す。
            this.inherit(e.txId, e.commitTs, Math.max(decodeHlc(e.commitTs).physicalMs, this.nowMs(), this.clock.now()));
      return this.store.seq;
    });
  }
  // 親の全発行時刻を吸収し、F まで揃っていることを確かめてから要求を受け付ける。経路の公開はこの後。
  // 版の窓と backfill の固定は、水和した時点の値ではなく、凍結した親の最終値を継ぐ。水和の後に親が締め切った版を、
  // 子が受け付け直してはならない。
  inheritClockFloor(
    clockFloor: HlcBytes,
    frozenSeq: number,
    window?: SchemaWindow & { snapshots?: SnapshotInheritance },
  ): HlcBytes {
    return this.atomic(() => {
      if (this.lifecycle === "hydrating") {
        if (this.store.seq !== frozenSeq)
          throw Error(`child is at seq ${this.store.seq}, parent froze at ${frozenSeq}`);
        if (!this.faults.noClockInherit) this.hlc.witnessCommitted(clockFloor);
        this.absorb(clockFloor);
        if (window && !this.faults.ddlIgnoresSplit && !this.faults.splitLosesF1Window) {
          this.store.setMeta("schema_epoch", window.schemaEpoch);
          this.store.setMeta("min_schema_epoch", window.minSchemaEpoch);
          this.store.setBackfillPin(window.backfill);
        }
        // 親の R2 の列は、切替が確定した後に子が片付ける。それまでは親が退役したとは限らない。
        for (const pin of window?.snapshots?.pins ?? []) this.store.putSnapshotPin(pin);
        for (const id of window?.snapshots?.retired ?? [])
          this.db.exec("INSERT OR REPLACE INTO retired_ancestors VALUES(?,?)", id, this.clock.now() + this.sstLeaseMs);
        this.store.setMeta("activated_seq", frozenSeq);
        this.store.setMeta("lifecycle", "active");
      }
      this.alive();
      return this.hlc.current();
    });
  }
  // MetaDO が SPLIT_ABORT を決めた後にだけ呼ぶ。経路に載ったことのない子なので、消しても失う確定はない。
  // 自分の確定か予約を持つ子は公開済みのはずで、呼び出し側の誤りとして断る。
  discardChild(splitId: string) {
    this.store.transact(() => {
      if (this.lifecycle === "retired") return;
      const ready = this.lifecycle === "active" && this.store.seq === this.store.meta("activated_seq");
      if (
        this.store.meta("origin_split") !== splitId ||
        !(this.lifecycle === "hydrating" || (ready && !this.hasIntents()))
      )
        throw new ConflictError("not an unpublished child of this split");
      this.wipe();
    });
  }

  // ---- Split の親 (Q3: drain → freeze → deliver) ----

  private sameSplit(splitId: string) {
    return this.store.meta("split_id") === splitId || !!this.faults.duplicateSplit;
  }
  beginDrain(splitId: string) {
    this.store.transact(() => {
      this.alive();
      // 中止後に遅れて届いた開始要求で、誰も解除しない Drain に入らない。
      if (this.store.meta("aborted_split:" + splitId)) throw new ConflictError("split aborted");
      if (this.lifecycle !== "active") {
        if (!this.sameSplit(splitId)) throw new ConflictError("another split is in progress");
        return;
      }
      this.store.setMeta("split_id", splitId);
      this.store.setMeta("lifecycle", "draining");
    });
  }
  /** 凍結を妨げている取引と期限。暗黙登録 2PC (Q2c) の Push-to-Resolve が期限を TxDO へ渡すために使う。 */
  drainBlockerExpiries(): { txId: string; expiresAtMs: number }[] {
    this.alive();
    if (this.faults.cutoverWithIntent) return [];
    const rows = this.db.exec(
      this.faults.drainSkipsReadIntent
        ? "SELECT DISTINCT i.tx_id AS tx_id, ifnull(p.expires_at_ms, 0) AS expires_at_ms FROM intents i LEFT JOIN prepared p ON p.tx_id=i.tx_id WHERE i.kind='write' ORDER BY i.tx_id"
        : "SELECT tx_id, expires_at_ms FROM prepared ORDER BY tx_id",
    );
    return rows.map((r) => ({ txId: r.tx_id as string, expiresAtMs: r.expires_at_ms as number }));
  }
  /** 凍結を妨げている取引。呼び出し側が TxDO に照会して決定を配り、空になるまで繰り返す。 */
  drainBlockers(): string[] {
    return this.drainBlockerExpiries().map((b) => b.txId);
  }
  /** 期限を過ぎた未決の prepared 予約 (暗黙登録 2PC・Single-Writer の孤児回収用)。 */
  listExpiredPrepared(nowMs = Math.max(this.clock.now(), this.nowMs()), limit = 64): { txId: string; expiresAtMs: number }[] {
    this.alive();
    if (this.lifecycle === "frozen") return [];
    return this.db
      .exec(
        "SELECT tx_id, expires_at_ms FROM prepared WHERE expires_at_ms>0 AND expires_at_ms<=? ORDER BY expires_at_ms, tx_id LIMIT ?",
        nowMs,
        limit,
      )
      .map((r) => ({ txId: r.tx_id as string, expiresAtMs: r.expires_at_ms as number }));
  }
  freeze(splitId: string): FreezeResult {
    return this.atomic(() => {
      this.alive();
      if (this.lifecycle === "active" || !this.sameSplit(splitId))
        throw new ConflictError("region is not draining for this split");
      if (this.lifecycle === "draining") {
        if (this.drainBlockers().length) throw new ConflictError("active intents");
        // 未 prepare の staged_writes は凍結時点で確定不能なので解放する (Q11)。
        this.db.exec("DELETE FROM staged_writes");
        // 以後は読取も確定も受けない。再送と再起動の後も同じ下限を返せるよう、この時点の値を残す。
        this.store.setMeta("frozen_clock", this.hlc.current());
        if (this.faults.parentSelfUnfence) this.store.setMeta("frozen_at", this.clock.now());
        this.store.setMeta("lifecycle", "frozen");
      }
      return {
        frozenSeq: this.store.seq,
        clockFloor: this.store.meta("frozen_clock") as HlcBytes,
        lowWater: this.store.lowWater,
        snapshots: { pins: this.store.snapshotPins(), retired: [...this.r2Ancestors(), this.owner.regionId] },
        ...this.schemaWindow(),
      };
    });
  }
  // MetaDO が SPLIT_ABORT を決めた後にだけ呼ぶ。親は自分の時計では決して再開しない (Q3 CE-1)。
  // 後の Split で退役していれば、再開させるものは残っていない。
  unfreeze(splitId: string) {
    this.store.transact(() => {
      if (this.lifecycle === "retired") return;
      this.store.setMeta("aborted_split:" + splitId, 1);
      if (this.lifecycle !== "active" && this.store.meta("split_id") === splitId)
        this.store.setMeta("lifecycle", "active");
    });
  }
  // MetaDO が SPLIT_COMMIT を決めた後にだけ呼ぶ。
  retireDeleteAll() {
    this.store.transact(() => {
      if (this.lifecycle === "retired") return;
      if (this.lifecycle !== "frozen" && !this.faults.cutoverWithIntent)
        throw new ConflictError("region is not frozen");
      if (this.hasIntents() && !this.faults.cutoverWithIntent && !this.faults.drainSkipsReadIntent)
        throw new ConflictError("active intents");
      if (this.faults.staleRouteDoubleRead) this.store.setMeta("lifecycle", "retired");
      else this.wipe();
    });
  }
  private wipe() {
    this.db.exec("DROP TABLE intents");
    this.db.exec("DROP TABLE prepared");
    this.db.exec("DROP TABLE ended_txns");
    this.db.exec("DROP TABLE IF EXISTS staged_writes");
    this.db.exec("DROP TABLE retired_ancestors");
    this.store.retireInTransaction();
  }
}

export type KernelRegionMethod =
  | "issue"
  | "get"
  | "batchGet"
  | "scan"
  | "execCoprocessor"
  | "probe"
  | "refresh"
  | "commit1pc"
  | "prepare2pc"
  | "finalize2pc"
  | "prepareSingleWriter"
  | "commitSingleWriter"
  | "resolveSingleWriter"
  | "stageWriteChunk"
  | "outcome"
  | "fenceSchemaEpoch"
  | "openSchemaEpoch"
  | "pinBackfill"
  | "applyBackfillBatch"
  | "applyUniqueBackfillBatch"
  | "sweepIndexBatch"
  | "sweepTableBatch"
  | "stageUnpublishedBatch"
  | "readUnflushedWal"
  | "markWalFlushed"
  | "status"
  | "storageStats"
  | "storageStatsPage"
  | "exportSnapshotPage"
  | "registerSst"
  | "holdSnapshot"
  | "acquireSnapshotPin"
  | "releaseSnapshotPin"
  | "r2Retention"
  | "r2Ancestors"
  | "forgetR2Ancestor"
  | "installSnapshotPage"
  | "applyReplay"
  | "inheritClockFloor"
  | "discardChild"
  | "beginDrain"
  | "drainBlockers"
  | "drainBlockerExpiries"
  | "listExpiredPrepared"
  | "freeze"
  | "unfreeze"
  | "retireDeleteAll";

export type RegionMethod = KernelRegionMethod | "acquireVolatileLock" | "releaseVolatileLocks";

type RegionMethodArgs<K extends RegionMethod> = K extends "acquireVolatileLock"
  ? [req: AcquireVolatileLockRequest]
  : K extends "releaseVolatileLocks"
    ? [req: ReleaseVolatileLocksRequest]
    : K extends KernelRegionMethod
      ? Parameters<RegionKernel[K]>
      : never;

type RegionMethodReturn<K extends RegionMethod> = K extends "acquireVolatileLock"
  ? LockAcquireResult
  : K extends "releaseVolatileLocks"
    ? void
    : K extends KernelRegionMethod
      ? ReturnType<RegionKernel[K]>
      : never;

export type RegionRpc = <K extends RegionMethod>(
  regionId: string,
  method: K,
  ...args: RegionMethodArgs<K>
) => Promise<RegionMethodReturn<K>>;
