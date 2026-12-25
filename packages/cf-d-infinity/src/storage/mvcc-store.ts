import { bytesEqual, bytesToHex, compareBytes, dataRunAt, decodeDataKeyHeader, isOverflowKey, isPureOverflowSpan, nextKeyAfter } from "../codec/key";
import { decodeRow, encodeRow, mergeEncodedRows, uvarintSize } from "../codec/row";
import type { CursorOptions, KeySpan, KvEntry, SyncKvCursor, SyncMvccReadable, WriteOp } from "../contracts/phase1";
import { ConflictError, ResourceLimitError, SnapshotTooOldError } from "../errors";
import { compareHlc, hlcMax, hlcZero, type HlcBytes } from "../hlc";
import {
  MAX_REGION_COMMIT_BYTES,
  MAX_SINGLE_KV_OP_BYTES,
  WAL_PART_TARGET_BYTES,
  type SqlBinding,
  type SqliteKvBackend,
  type SqlRow,
} from "./backend";

export interface StorageFaults {
  flushByC?: boolean;
  gcEarly?: boolean;
  ignoreTombstone?: boolean;
  /** Q3: .sst に旧版を含めず、最新版だけを子へ渡す。 */
  noHistorySst?: boolean;
  /** Q1: lowWater より新しい墓標も回収する。 */
  gcTombstoneEarly?: boolean;
  /** Q1: 更新と削除のたびに born_ts を上書きする。 */
  wrongBornTs?: boolean;
  /** Q2: 最新版だけで不確実性窓を判定する。 */
  windowLatestOnly?: boolean;
  /** Q4: backfill が S より新しい墓標を上書きする。 */
  backfillClobbersDelete?: boolean;
  /** Q4: 一意索引の backfill が、読んだ後の版には負け、それより前の版は持ち主を確かめずに上書きする。 */
  uniqueBackfillMissesDup?: boolean;
  /** Q11: multi-part WAL のフラッシュ読取で part = 0 だけを読み、後続パートを落とす。 */
  partialWalPartFlush?: boolean;
  /** Q11: 墓標回収で latest.seq <= flushedSeq の保護を外し、R2 未到達の墓標も回収する。 */
  gcUnflushedTombstone?: boolean;
  /** Q11: DROP TABLE 掃除 (planSweep) で overflow_latest を飛ばす。 */
  dropSkipsOverflow?: boolean;
  /** Q1 boundedErasure: 消去期限が来ても件数未満の稼働中世代を時間閉鎖しない。 */
  eraseNoTimeSeal?: boolean;
  /** Q1 boundedErasure: 旧版を持たない盲目墓標のために lowWater を前進させない。 */
  eraseUndoOnlyLowWater?: boolean;
  /** Q1 boundedErasure: DO SQLite の旧世代・墓標回収が完了する前に消去用 .sst を再構築する。 */
  eraseSstBeforeDoGc?: boolean;
  /** Q1 boundedErasure: 非現行 .sst の猶予が残っていても保守を停止し R2 回収を打ち切る。 */
  eraseSettleBeforeR2Sweep?: boolean;
}

export interface StorageStatsSummary {
  readonly liveRows: number;
  readonly liveBytes: number;
  readonly overflowChunks: number;
  readonly overflowBytes: number;
  readonly tombstones: number;
  readonly activeGenerations: number;
  readonly databaseBytes: number | null;
  readonly suggestedSplitKey: Uint8Array | null;
}
/** statsPage が数える表。行の本体と、TOAST のチャンク。 */
export type StatsTable = "latest" | "overflow_latest";
/** statsPage の 1 回が読む行数の上限。 */
export const MAX_STATS_PAGE_ROWS = 8192;
export interface StatsCheckpoint {
  readonly key: Uint8Array;
  /** ページの始めからこのキーまで (このキーを含む) の、生きた行の数。 */
  readonly rows: number;
  /** ページの始めからこのキーの手前まで (このキーを含まない) の、生きた行のバイト数。 */
  readonly before: number;
}
export interface StatsPage {
  /** このページの生きた行の数・バイト数 (キーと値の長さの和)・墓標の数。 */
  readonly rows: number;
  readonly bytes: number;
  readonly tombstones: number;
  readonly checkpoints: readonly StatsCheckpoint[];
  /** 続きを読む位置。null なら区間の終わりまで読んだ。 */
  readonly next: Uint8Array | null;
}
export interface StorageOptions {
  genMaxBatches?: number;
  faults?: StorageFaults;
  /** スナップショットの固定と .sst の猶予の期限を測る時計 (ms)。省けば期限は来ない。 */
  nowMs?: () => number;
}
export interface WalEntry {
  seq: number;
  commitTs: HlcBytes;
  batch: Uint8Array;
  /** このバッチを確定した取引。Split の子は再送への応答を再生時にここから引き継ぐ。 */
  txId?: string;
}
export interface RowVersion {
  key: Uint8Array;
  commitTs: HlcBytes;
  /** null は墓標。子が直近の削除を changedSince で検出できるよう落とさない。 */
  value: Uint8Array | null;
}
export interface LatestRow extends RowVersion {
  /** 回収されずに残る履歴の中でキーが最初に現れた時刻 (Q1)。 */
  bornTs: HlcBytes;
}
export interface UndoRow extends RowVersion {
  untilTs: HlcBytes;
}
/**
 * 進行中の索引 backfill の固定 (Q4)。ts 以降の時刻の読取に要る版と、ts 以降の墓標を、backfill が閉じるまで残す。
 * 固定がある間だけ、同じ id の backfill を受け付ける。
 */
export interface BackfillPin {
  readonly id: string;
  readonly ts: HlcBytes;
}
/**
 * R2 にある .sst のうち、この Region が中身を保証しているもの。seq までの確定は全て写っている。
 * index はページごとの種類とキーの範囲 (r2/wal-sst.ts の SstPageInfo)。ここでは中身を解釈せずに運ぶ。
 */
export interface SstRef {
  readonly snapshotId: string;
  readonly seq: number;
  readonly index: Uint8Array;
}
/**
 * Tier 2/3 の走査が読む時刻の固定 (Q6)。期限までの間、pinTs で見える版と墓標を残し、sst とそれより後の WAL を R2 に残す。
 * regionId は固定を取った Region。Split の子は、退役した親の固定をこの名前のまま継ぐ。
 */
export interface SnapshotPin {
  readonly pinId: string;
  readonly regionId: string;
  readonly pinTs: HlcBytes;
  readonly expiresAtMs: number;
  /** まだ時刻しか固定していなければ null。 */
  readonly sst: { readonly snapshotId: string; readonly seq: number } | null;
}
export interface StoreRows {
  latest: LatestRow[];
  overflowLatest?: LatestRow[];
  undo: UndoRow[];
  overflowUndo?: UndoRow[];
}
/** 書き出しの続きの位置。最新版 (latest -> overflow_latest) を全て出してから、旧版 (undo -> overflow_undo) を出す (Q3/Q11)。 */
export type StoreCursor =
  | { readonly in: "latest"; readonly from: Uint8Array }
  | { readonly in: "overflow_latest"; readonly from: Uint8Array }
  | { readonly in: "undo"; readonly gen: number; readonly end: number; readonly key: Uint8Array; readonly commitTs: HlcBytes }
  | { readonly in: "overflow_undo"; readonly gen: number; readonly end: number; readonly key: Uint8Array; readonly commitTs: HlcBytes };
export interface StorePage extends StoreRows {
  /** 載せた行の大きさの合計。 */
  bytes: number;
  next: StoreCursor | null;
}
/** 水和の 1 ページの素性。index は 0 から続き、last のページで子の状態が揃う。 */
export interface HydrationStep {
  /** 書き出し 1 回ごとに違う名前。別の書き出しのページを混ぜない。 */
  snapshotId: string;
  index: number;
  last: boolean;
  /** 書き出しを始めた時点の seq。ここまでの確定は全て写っている。再生はこの次から始める。 */
  seq: number;
  /** 書き出しを終えた時点の seq。(seq, through] の確定は、写っているキーと写っていないキーがある。 */
  through: number;
  lowWater: HlcBytes;
}

/** 書き出しの 1 行につき、キーと値の他に数える大きさ (時刻 2 つと長さ 2 つ)。 */
const ROW_OVERHEAD = 24;
/** 書き出しで 1 度に大きさを調べる行数。 */
const EXPORT_ROWS = 256;
const NO_KEY = new Uint8Array(0);
/** カーソルが SQLite から 1 度に読む行数の最初の値と上限、1 つのカーソルが手元に持つ値の大きさの上限。 */
const CURSOR_FIRST_ROWS = 8;
const CURSOR_MAX_ROWS = 128;
export const CURSOR_PAGE_BYTES = 1 << 20;
/**
 * kind を選ぶ走査 (CursorOptions.only) が、ページを続けて読んだまま読み捨ててよい行の数。超えたら、以後は slot ごとの、その kind の
 * 範囲に区切って読む。小さい表は超えないので、SQLite への文は増えない。大きい表の読み捨ては、これと 1 ページの行数までで止まる。
 */
export const SCAN_SKIP_BUDGET = 64;

export function inSpan(span: KeySpan, key: Uint8Array) {
  return compareBytes(key, span.startKey) >= 0 && compareBytes(key, span.endKey) < 0;
}

/** 1 件の WriteOp を `encodeRow` セルペアに符号化したときのバイト数 (先頭 colCount varint を除く)。 */
export function encodedWriteOpBytes(op: WriteOp): number {
  const keyBytes = 1 + uvarintSize(op.key.byteLength) + op.key.byteLength;
  const valBytes = op.kind === "put" ? 1 + uvarintSize(op.value.byteLength) + op.value.byteLength : 1;
  return keyBytes + valBytes;
}

function encodeBatchUnchecked(ops: readonly WriteOp[]): Uint8Array {
  return encodeRow(
    ops.flatMap((op) => [
      { tag: "blob" as const, value: op.key },
      op.kind === "put" ? { tag: "blob" as const, value: op.value } : null,
    ]),
  );
}

// 既存の行形式でキーと値を交互に格納する。削除は NULL、長さ 0 の値は BLOB。
// 単一 BLOB 上限 (MAX_SINGLE_KV_OP_BYTES) に収まる小バッチ・単一 Op の符号化に使う。
export function encodeBatch(ops: readonly WriteOp[]): Uint8Array {
  const batch = encodeBatchUnchecked(ops);
  if (batch.byteLength > MAX_SINGLE_KV_OP_BYTES)
    throw new ResourceLimitError("Region WAL batch exceeds SQLite BLOB limit");
  return batch;
}

/** `encodeBatchParts` と同一の単一 KV Op 上限・16 MiB コミット上限を割当ゼロで事前検証する (prepare 用)。 */
export function validateBatchSize(ops: readonly WriteOp[]): void {
  let totalPayload = 0;
  for (const op of ops) {
    const opBytes = encodedWriteOpBytes(op);
    if (1 + opBytes > MAX_SINGLE_KV_OP_BYTES)
      throw new ResourceLimitError("Region KV write exceeds single-value SQLite BLOB limit");
    totalPayload += opBytes;
    if (totalPayload > MAX_REGION_COMMIT_BYTES)
      throw new ResourceLimitError("Region commit batch exceeds 16 MiB limit");
  }
}

/**
 * 1 コミット分の WriteOp 列を、単一 BLOB 上限以下に収まる複数パート (`wal_<gen>(seq, part)`) へ分割して符号化する (Q11)。
 * - 空バッチでも 1 パート (`[0x00]`) を返し、全 `seq` に必ず `part = 0` が存在することを保つ。
 * - 単一 Op が `MAX_SINGLE_KV_OP_BYTES` を超えるか、合計が `MAX_REGION_COMMIT_BYTES` (16 MiB) を超えれば `ResourceLimitError`。
 */
export function encodeBatchParts(ops: readonly WriteOp[], targetPartBytes = WAL_PART_TARGET_BYTES): Uint8Array[] {
  if (ops.length === 0) return [encodeRow([])];
  const parts: Uint8Array[] = [];
  let cur: WriteOp[] = [];
  let curPayload = 0;
  let totalPayload = 0;
  for (const op of ops) {
    const opBytes = encodedWriteOpBytes(op);
    if (1 + opBytes > MAX_SINGLE_KV_OP_BYTES)
      throw new ResourceLimitError("Region KV write exceeds single-value SQLite BLOB limit");
    totalPayload += opBytes;
    if (totalPayload > MAX_REGION_COMMIT_BYTES)
      throw new ResourceLimitError("Region commit batch exceeds 16 MiB limit");
    const nextHeader = uvarintSize((cur.length + 1) * 2);
    if (cur.length > 0 && nextHeader + curPayload + opBytes > targetPartBytes) {
      parts.push(encodeBatchUnchecked(cur));
      cur = [];
      curPayload = 0;
    }
    cur.push(op);
    curPayload += opBytes;
  }
  if (cur.length > 0) parts.push(encodeBatchUnchecked(cur));
  return parts;
}

export function decodeBatch(bytes: Uint8Array): WriteOp[] {
  const cells = decodeRow(bytes);
  const ops: WriteOp[] = [];
  for (let i = 0; i < cells.length; i += 2) {
    const k = cells[i],
      v = cells[i + 1];
    if (k?.tag !== "blob" || (v !== null && v?.tag !== "blob")) throw Error("invalid mutation batch");
    ops.push(v === null ? { kind: "delete", key: k.value } : { kind: "put", key: k.value, value: v.value });
  }
  return ops;
}

export function lastWrites(ops: readonly WriteOp[]): WriteOp[] {
  return [...new Map(ops.map((op) => [bytesToHex(op.key), op])).values()];
}

export class MvccStore implements SyncMvccReadable {
  private readonly genMax: number;
  private readonly faults: StorageFaults;
  // meta_state の写し。書込は必ず setMeta を通し、撤回時は transact が丸ごと捨てて読み直す。
  private readonly cache = new Map<string, SqlBinding>();

  constructor(
    private readonly db: SqliteKvBackend,
    private readonly options: StorageOptions = {},
  ) {
    this.genMax = options.genMaxBatches ?? 1024;
    this.faults = options.faults ?? {};
    if (!Number.isSafeInteger(this.genMax) || this.genMax < 1) throw RangeError("genMaxBatches");
    this.transact(() => {
      db.exec("CREATE TABLE IF NOT EXISTS meta_state(k TEXT PRIMARY KEY, v BLOB)");
      this.reload();
      if (this.meta("lifecycle") === "retired") return;
      db.exec(
        "CREATE TABLE IF NOT EXISTS latest(key BLOB PRIMARY KEY, commit_ts BLOB NOT NULL, born_ts BLOB NOT NULL, deleted INTEGER NOT NULL, value BLOB, seq INTEGER NOT NULL DEFAULT 0)",
      );
      db.exec(
        "CREATE TABLE IF NOT EXISTS overflow_latest(key BLOB PRIMARY KEY, commit_ts BLOB NOT NULL, born_ts BLOB NOT NULL, deleted INTEGER NOT NULL, value BLOB, seq INTEGER NOT NULL DEFAULT 0)",
      );
      db.exec(`CREATE TABLE IF NOT EXISTS ssts(snapshot_id TEXT PRIMARY KEY, seq INTEGER NOT NULL, page_index BLOB,
        keep_until_ms INTEGER NOT NULL)`);
      db.exec(`CREATE TABLE IF NOT EXISTS snapshot_pins(pin_id TEXT, region_id TEXT, pin_ts BLOB NOT NULL,
        expires_at_ms INTEGER NOT NULL, sst_id TEXT, sst_seq INTEGER, PRIMARY KEY(pin_id,region_id))`);
      // 既存 DO の自動移行: スキーマ版 2 未満の初回起動時のみ実行し、毎起動の PRAGMA 走査を避ける。
      if (this.meta("seq") !== undefined && (this.meta("schema_v") as number | undefined) !== 2) {
        const latestCols = db.exec("PRAGMA table_info(latest)");
        if (!latestCols.some((c) => c.name === "seq")) {
          db.exec("ALTER TABLE latest ADD COLUMN seq INTEGER NOT NULL DEFAULT 0");
          // 未フラッシュ墓標を誤回収しないよう、既存の行は保守的に現在の seq 扱いとする。
          db.exec("UPDATE latest SET seq=?", this.seq);
        }
        // 旧版 DO の `tombstones(commit_ts)` 索引を `(commit_ts, seq)` へ張り替える。
        const idxInfo = db.exec("PRAGMA index_info(tombstones)");
        if (idxInfo.length > 0 && !idxInfo.some((c) => c.name === "seq")) {
          db.exec("DROP INDEX tombstones");
        }
        for (let g = this.oldest, end = this.active; g <= end; g++) {
          const walCols = db.exec(`PRAGMA table_info(wal_${g})`);
          if (walCols.length && !walCols.some((c) => c.name === "part")) {
            db.exec(`ALTER TABLE wal_${g} RENAME TO wal_${g}_v1`);
            db.exec(
              `CREATE TABLE wal_${g}(seq INTEGER NOT NULL, part INTEGER NOT NULL, commit_ts BLOB NOT NULL, batch BLOB NOT NULL, tx_id TEXT, PRIMARY KEY(seq,part))`,
            );
            db.exec(`INSERT INTO wal_${g} SELECT seq,0,commit_ts,batch,tx_id FROM wal_${g}_v1`);
            db.exec(`DROP TABLE wal_${g}_v1`);
          }
          db.exec(
            `CREATE TABLE IF NOT EXISTS overflow_undo_${g}(key BLOB, commit_ts BLOB, until_ts BLOB, deleted INTEGER, value BLOB, PRIMARY KEY(key,commit_ts))`,
          );
        }
        this.setMeta("schema_v", 2);
      }
      // 生きた行は索引に載らないので、通常の書込を増やさずに、回収の対象だけを時刻順に引ける。
      db.exec("CREATE INDEX IF NOT EXISTS tombstones ON latest(commit_ts,seq) WHERE deleted=1");
      db.exec("CREATE INDEX IF NOT EXISTS overflow_tombstones ON overflow_latest(commit_ts,seq) WHERE deleted=1");
      if (this.meta("seq") === undefined) {
        for (const k of ["seq", "flushed_seq", "dropped_gen", "hlc_ceiling_ms"]) this.setMeta(k, 0);
        this.setMeta("schema_v", 2);
        this.setMeta("lifecycle", "active");
        this.setMeta("low_water_ts", hlcZero);
        this.createGeneration(1);
      }
    });
  }

  private reload() {
    this.cache.clear();
    for (const row of this.db.exec("SELECT k,v FROM meta_state")) this.cache.set(row.k as string, row.v!);
  }
  // 入れ子の内側だけが撤回された場合も、外側が続きを正しい値で進められるようその場で読み直す。
  transact<T>(fn: () => T): T {
    try {
      return this.db.transactionSync(fn);
    } catch (e) {
      this.cache.clear();
      try {
        this.reload();
      } catch {
        // 初回の表作成自体が撤回された。構築は失敗するので写しは使われない。
      }
      throw e;
    }
  }
  meta(k: string): SqlBinding | undefined {
    return this.cache.get(k);
  }
  setMeta(k: string, v: SqlBinding) {
    this.db.exec("INSERT OR REPLACE INTO meta_state VALUES(?,?)", k, v);
    this.cache.set(k, v);
  }
  private number(k: string) {
    const value = this.meta(k);
    if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0)
      throw Error("invalid counter: " + k);
    return value;
  }
  get lowWater(): HlcBytes {
    return this.meta("low_water_ts") as HlcBytes;
  }
  get seq() {
    return this.number("seq");
  }
  get flushedSeq() {
    return this.number("flushed_seq");
  }
  get dirtyEraseSeq(): number {
    const v = this.meta("dirty_erase_seq");
    return typeof v === "number" ? v : 0;
  }
  get erasedSstSeq(): number {
    const v = this.meta("erased_sst_seq");
    return typeof v === "number" ? v : 0;
  }
  markErasedSstSeq(seq: number) {
    if (seq > this.erasedSstSeq) this.setMeta("erased_sst_seq", seq);
  }
  get activeGenStart(): number {
    return this.number("gen_start");
  }
  get faultSwitches(): Readonly<StorageFaults> {
    return this.faults;
  }
  private get oldest() {
    return this.number("dropped_gen") + 1;
  }
  private get active() {
    return this.number("active_gen");
  }

  private createGeneration(g: number) {
    this.db.exec(
      `CREATE TABLE undo_${g}(key BLOB, commit_ts BLOB, until_ts BLOB, deleted INTEGER, value BLOB, PRIMARY KEY(key,commit_ts))`,
    );
    this.db.exec(
      `CREATE TABLE overflow_undo_${g}(key BLOB, commit_ts BLOB, until_ts BLOB, deleted INTEGER, value BLOB, PRIMARY KEY(key,commit_ts))`,
    );
    this.db.exec(
      `CREATE TABLE wal_${g}(seq INTEGER NOT NULL, part INTEGER NOT NULL, commit_ts BLOB NOT NULL, batch BLOB NOT NULL, tx_id TEXT, PRIMARY KEY(seq,part))`,
    );
    this.setMeta("active_gen", g);
    this.setMeta("gen_start", this.seq + 1);
  }

  applyCommitBatch(commitTs: HlcBytes, ops: readonly WriteOp[]): number {
    return this.transact(() => this.installInTransaction(commitTs, ops));
  }

  // Region の確定記録と同じトランザクションに含める。世代は満杯になった時点で閉じる。
  // overlapping は、水和のページに既に写っているかもしれないバッチの再生。写っている版は飛ばし、WAL には全て残す。
  installInTransaction(commitTs: HlcBytes, ops: readonly WriteOp[], txId?: string, overlapping = false): number {
    if (commitTs.length !== 8) throw RangeError("invalid commit timestamp");
    const seq = this.seq + 1,
      g = this.active;
    if (!Number.isSafeInteger(seq)) throw RangeError("seq overflow");
    const batch = lastWrites(ops);
    const parts = encodeBatchParts(batch);
    let destructive = false;
    for (const op of batch) {
      const ov = isOverflowKey(op.key);
      const latestTbl = ov ? "overflow_latest" : "latest";
      const undoTbl = ov ? `overflow_undo_${g}` : `undo_${g}`;
      const prev = this.db.exec(`SELECT commit_ts,born_ts FROM ${latestTbl} WHERE key=?`, op.key)[0];
      if (prev || op.kind === "delete") destructive = true;
      if (prev) {
        if (compareHlc(prev.commit_ts as HlcBytes, commitTs) >= 0) {
          if (overlapping) continue;
          throw Error("non-monotone commit on key");
        }
        this.db.exec(
          `INSERT ${overlapping ? "OR IGNORE " : ""}INTO ${undoTbl} SELECT key,commit_ts,?,deleted,value FROM ${latestTbl} WHERE key=?`,
          commitTs,
          op.key,
        );
      }
      // 墓標を含む先の行があれば born_ts を引き継ぐ。行が無いか墓標を回収済みなら、この確定で生まれる。
      const bornTs = prev && !this.faults.wrongBornTs ? (prev.born_ts as HlcBytes) : commitTs;
      this.putLatest({ key: op.key, commitTs, bornTs, value: op.kind === "put" ? op.value : null }, seq, ov);
    }
    // 同一 seq の全パートを同一トランザクション内で同一世代へ書き、世代境界を跨がせない (Q11)。
    for (let part = 0; part < parts.length; part++) {
      this.db.exec(
        `INSERT INTO wal_${g} VALUES(?,?,?,?,?)`,
        seq,
        part,
        commitTs,
        parts[part]!,
        part === 0 ? (txId ?? null) : null,
      );
    }
    this.setMeta("seq", seq);
    if (destructive) this.setMeta("dirty_erase_seq", seq);
    if (seq - this.number("gen_start") + 1 >= this.genMax) this.createGeneration(g + 1);
    return seq;
  }

  // ---- 索引の backfill (Q4) ----

  get backfillPin(): BackfillPin | null {
    const id = this.meta("backfill_id");
    return typeof id === "string" ? { id, ts: this.meta("backfill_pin_ts") as HlcBytes } : null;
  }
  setBackfillPin(pin: BackfillPin | null) {
    this.setMeta("backfill_id", pin && pin.id);
    this.setMeta("backfill_pin_ts", pin && pin.ts);
  }
  /**
   * 時刻 S の表から作った索引エントリを S の版として書く。S 以降の版があるキーには触れない。その版は S より後の DML が
   * 書いた新しいエントリか墓標か、この backfill が既に書いたもの。墓標は、行が消えたことの唯一の記録でもある。
   * S より前から同じ値のエントリがあるキー (write_only の間の DML が書いたもの) も、S で読む値は変わらないので書かない。
   * 実際に書いた分だけを通常の確定と同じ形で WAL に残すので、R2 と Split の子は区別せずに再生できる。
   */
  installBackfillInTransaction(snapshotTs: HlcBytes, entries: readonly KvEntry[], backfillId: string) {
    const pin = this.backfillPin;
    if (pin?.id !== backfillId || compareHlc(snapshotTs, pin.ts) < 0) throw new ConflictError("backfill is closed");
    const ops = entries.filter(({ key, value }) => {
      const prev = this.db.exec("SELECT commit_ts,deleted,value FROM latest WHERE key=?", key)[0];
      const order = prev ? compareHlc(prev.commit_ts as HlcBytes, snapshotTs) : -1;
      if (order < 0) return !prev || !!prev.deleted || !bytesEqual(prev.value as Uint8Array, value);
      if (order === 0 || !prev?.deleted || !this.faults.backfillClobbersDelete) return false;
      this.db.exec("DELETE FROM latest WHERE key=?", key);
      return true;
    });
    if (ops.length) this.installInTransaction(snapshotTs, ops.map((op) => ({ kind: "put", ...op })));
  }
  /**
   * 一意索引の backfill の entries を 1 件ずつ見分ける (Q4 の一意索引の条件 1)。entries は、時刻 readTs に表の行から作ったもの。
   * u/ のキーは列の値だけなので、複数の行が 1 つのキーを取り合う。値の先頭 keyColumns 個の後ろが、持ち主の主キーになる。
   *
   * - 自分のエントリが既にあれば、その行は済んでいる。
   * - readTs より後にキーが変わっていれば、行も変わったかもしれないので、行から読み直させる (stale)。墓標が回収済みで
   *   変わったかどうか分からない場合と、同じ束の別の行が先にキーを取った場合も同じ。
   * - 変わっておらず、別の行のエントリが生きていれば、readTs の時点で 2 行が重複している (duplicate)。
   */
  planUniqueBackfill(readTs: HlcBytes, entries: readonly KvEntry[], keyColumns: number) {
    const ownerOf = (value: Uint8Array) => encodeRow(decodeRow(value).slice(keyColumns));
    const forgotten = compareHlc(readTs, this.lowWater) < 0;
    const missesDup = this.faults.uniqueBackfillMissesDup;
    const claimed = new Set<string>();
    const puts: WriteOp[] = [];
    const stale: number[] = [];
    for (const [i, { key, value }] of entries.entries()) {
      const prev = this.db.exec("SELECT commit_ts,deleted,value FROM latest WHERE key=?", key)[0];
      const live = prev && !prev.deleted ? (prev.value as Uint8Array) : undefined;
      if (live && bytesEqual(live, value)) continue;
      const changed = !!prev && compareHlc(prev.commit_ts as HlcBytes, readTs) > 0;
      if (missesDup && changed) continue;
      const id = bytesToHex(key);
      if (!missesDup) {
        if (changed || forgotten || claimed.has(id)) {
          stale.push(i);
          continue;
        }
        if (live && !bytesEqual(ownerOf(live), ownerOf(value))) return { puts: [], stale: [], duplicate: i };
      }
      claimed.add(id);
      puts.push({ kind: "put", key, value });
    }
    return { puts, stale, duplicate: null };
  }
  /**
   * 外した索引のエントリを、時刻 ts の墓標で消す。ts は、エントリを書く版の DML が全て決着した後の固定の時刻。
   * ローカル索引は表の行と同じ区間に並ぶので、そのつど新しい時刻で消すと、表を全て読んだ取引がその度に競合する。
   */
  eraseInTransaction(ts: HlcBytes, keys: readonly Uint8Array[]) {
    const live = keys.filter((key) => {
      const tbl = isOverflowKey(key) ? "overflow_latest" : "latest";
      const prev = this.db.exec(`SELECT commit_ts,deleted FROM ${tbl} WHERE key=?`, key)[0];
      return prev && !prev.deleted && compareHlc(prev.commit_ts as HlcBytes, ts) < 0;
    });
    if (live.length) this.installInTransaction(ts, live.map((key) => ({ kind: "delete", key })));
  }
  /**
   * span の先頭から、掃除の 1 束で消すキーと、続きの位置 (最後まで済めば null) を決める。dead を渡せば、それが認めるキーだけを
   * 消す。見るのは maxRows 行まで、消すのは墓標にするキーと undo へ移す値を合わせて maxBytes まで。値は読まず、大きさだけを見る。
   * `latest` と `overflow_latest` の両方をキー昇順にマージして掃除し、DROP TABLE 後の孤立チャンクを防ぐ (Q11)。
   */
  planSweep(
    span: KeySpan,
    maxRows: number,
    maxBytes: number,
    dead: (key: Uint8Array) => boolean = () => true,
  ): { keys: Uint8Array[]; next: Uint8Array | null } {
    const mainRows = this.db.exec(
      `SELECT key,deleted,length(key)+ifnull(length(value),0) AS size FROM latest
       WHERE key>=? AND key<? ORDER BY key LIMIT ?`,
      span.startKey,
      span.endKey,
      maxRows,
    );
    const ovRows = this.faults.dropSkipsOverflow
      ? []
      : this.db.exec(
          `SELECT key,deleted,length(key)+ifnull(length(value),0) AS size FROM overflow_latest
           WHERE key>=? AND key<? ORDER BY key LIMIT ?`,
          span.startKey,
          span.endKey,
          maxRows,
        );
    const rows: SqlRow[] = [];
    let mi = 0;
    let oi = 0;
    while (rows.length < maxRows && (mi < mainRows.length || oi < ovRows.length)) {
      const mr = mainRows[mi];
      const or = ovRows[oi];
      if (!or || (mr && compareBytes(mr.key as Uint8Array, or.key as Uint8Array) <= 0)) {
        rows.push(mr!);
        mi++;
      } else {
        rows.push(or);
        oi++;
      }
    }
    const moreExists = mi < mainRows.length || oi < ovRows.length || mainRows.length === maxRows || ovRows.length === maxRows;
    const keys: Uint8Array[] = [];
    let bytes = 0;
    let next = !moreExists || !rows.length ? null : nextKeyAfter(rows.at(-1)!.key as Uint8Array);
    for (const row of rows) {
      if (row.deleted || !dead(row.key as Uint8Array)) continue;
      bytes += row.size as number;
      if (keys.length && bytes > maxBytes) {
        next = row.key as Uint8Array;
        break;
      }
      keys.push(row.key as Uint8Array);
    }
    return { keys, next };
  }

  private putLatest(r: LatestRow, seq: number, overflow = isOverflowKey(r.key)) {
    const tbl = overflow ? "overflow_latest" : "latest";
    this.db.exec(
      `INSERT OR REPLACE INTO ${tbl}(key,commit_ts,born_ts,deleted,value,seq) VALUES(?,?,?,?,?,?)`,
      r.key,
      r.commitTs,
      r.bornTs,
      r.value === null ? 1 : 0,
      r.value,
      seq,
    );
  }

  assertReadable(ts: HlcBytes) {
    if (compareHlc(ts, this.lowWater) < 0) throw new SnapshotTooOldError("below region low water");
  }

  // 同じキーの上書き順は c 順なので、新しい世代から降りて最初の候補が勝つ。
  // 墓標も latest に残すため、過去に存在したキーは必ず latest から辿れる。
  // ts < born_ts なら undo を見ずに不在と答える。墓標の回収と再挿入を挟んで残った旧版も、これで除かれる。
  // 複数 Region の読取では、窓の上端が born_ts より前でなければ不在と決められない (Q2 の条件 2)。窓の中の版は
  // uncertaintyConflict が先に見つけるので、ここへは窓を調べ終えた時刻だけが来る。
  private visible(row: SqlRow, ts: HlcBytes, overflow = false): Uint8Array | null {
    const skip = this.faults.ignoreTombstone;
    if (compareHlc(row.commit_ts as HlcBytes, ts) <= 0 && !(skip && row.deleted))
      return row.value as Uint8Array | null;
    if (compareHlc(ts, row.born_ts as HlcBytes) < 0) return null;
    const first = this.oldest;
    const prefix = overflow ? "overflow_undo_" : "undo_";
    for (let g = this.active; g >= first; g--) {
      const old = this.db.exec(
        `SELECT value FROM ${prefix}${g} WHERE key=? AND commit_ts<=? ${skip ? "AND deleted=0" : ""} ORDER BY commit_ts DESC LIMIT 1`,
        row.key!,
        ts,
      )[0];
      if (old) return old.value as Uint8Array | null;
    }
    return null;
  }

  get(key: Uint8Array, ts: HlcBytes) {
    this.assertReadable(ts);
    const ov = isOverflowKey(key);
    const row = this.db.exec(`SELECT * FROM ${ov ? "overflow_latest" : "latest"} WHERE key=?`, key)[0];
    return row ? this.visible(row, ts, ov) : null;
  }

  private spanUsesOverflowTable(span: KeySpan): boolean {
    return isPureOverflowSpan(span);
  }

  /**
   * 開いているカーソルが手元に持つページの、値の大きさの合計 (held) と、その最大 (peak)。Region の記憶は 128 MiB しかなく、
   * 多くの区間を併合する読取は区間の数だけページを同時に持つので、読む行の数と同じく、試験が上限を確かめる費用である。
   */
  readonly cursorBytes = { held: 0, peak: 0 };
  private holdCursorBytes(delta: number) {
    const c = this.cursorBytes;
    c.held += delta;
    if (c.held > c.peak) c.peak = c.held;
  }

  /**
   * 区間を順に読むカーソル。SQLite からページで読み、手元に持つ値の大きさは `pageBytes` を超えない:
   * - 1 ページの行数を limit としたとき、値が pageBytes / limit より大きい行は、値を載せずに読む (鍵と版の時刻だけ)。
   *   その行の値は、行を返すときに 1 行だけ引く。ページに載る値は limit × (pageBytes / limit) までになる。
   * - 値を載せられない行があれば、次のページの行数を半分にする。ページが予算の 1 / growth に収まっていれば、growth 倍に伸ばす。
   * 小さい行でページが伸びた後に大きい行が続いても、区間をいくつ同時に読んでも、上限は変わらない。
   */
  openCursor(span: KeySpan, ts: HlcBytes, reverse = false, opts: CursorOptions = {}): SyncKvCursor {
    this.assertReadable(ts);
    const ov = this.spanUsesOverflowTable(span);
    const tbl = ov ? "overflow_latest" : "latest";
    const firstRows = opts.firstRows ?? CURSOR_FIRST_ROWS;
    const pageBytes = Math.max(1, Math.min(CURSOR_PAGE_BYTES, opts.pageBytes ?? CURSOR_PAGE_BYTES));
    let { startKey, endKey } = span;
    let page: SqlRow[] = [];
    let i = 0,
      closed = false;
    /** 今のページの値の大きさ。 */
    let holding = 0;
    const release = () => {
      closed = true;
      page = [];
      this.holdCursorBytes(-holding);
      holding = 0;
    };
    // 数件で読み終える走査が多い。小さなページから始める。
    let limit = Math.max(1, Math.min(CURSOR_MAX_ROWS, firstRows));
    // 1 行から始める走査 (多くの区間を併合する読取) は、区間ごとに数行しか要らないことが多い。ページを 2 倍ずつ伸ばす。
    const growth = firstRows < CURSOR_FIRST_ROWS ? 2 : 4;
    // kind を選ぶ走査 (opts.only)。表の `d/` は slot ごとに「行、同じ slot に置く索引の項目」と並ぶので、行だけを読む走査は、slot の
    // 数だけ項目の連なりに出会う。読み捨てが少ない間は、ページを続けて読んで捨てる (小さい表は、区切るより安い)。読み捨てた数が
    // SCAN_SKIP_BUDGET を超えたら、以後のページは、slot ごとの、その kind の連なりの中だけを読む (bounded)。
    const only = ov ? undefined : opts.only;
    const wanted = (key: Uint8Array) => {
      const h = decodeDataKeyHeader(key);
      return h != null && h.tableId === only!.tableId && h.kind === only!.kind;
    };
    let skipped = 0;
    let bounded = only?.bounded === true;
    return {
      next: () => {
        while (!closed) {
          if (i === page.length) {
            let [from, to] = [startKey, endKey];
            /** 今読んでいる連なり (bounded のとき)。読み切ったら、次の slot の連なりへ進む。 */
            let run: KeySpan | null = null;
            if (bounded) {
              run = dataRunAt(only!.tableId, only!.kind, reverse ? endKey : startKey, reverse);
              if (!run) break;
              if (compareBytes(run.startKey, from) > 0) from = run.startKey;
              if (compareBytes(run.endKey, to) < 0) to = run.endKey;
              if (compareBytes(from, to) >= 0) break;
            }
            page = this.db.exec(
              `SELECT key, commit_ts, born_ts, deleted, length(value) AS size, CASE WHEN length(value)<=? THEN value END AS value
               FROM ${tbl} WHERE key>=? AND key<? ORDER BY key ${reverse ? "DESC" : "ASC"} LIMIT ?`,
              Math.floor(pageBytes / limit),
              from,
              to,
              limit,
            );
            if (run && page.length < limit) {
              // この連なりは読み切った。次のページは、次の slot の連なりから。
              if (reverse) endKey = run.startKey;
              else startKey = run.endKey;
              if (!page.length) {
                i = 0;
                continue;
              }
              run = null;
            }
            if (!page.length) break;
            let bytes = 0;
            let withheld = 0;
            for (const r of page) {
              if (r.value !== null) bytes += (r.value as Uint8Array).length;
              else if (r.size !== null) withheld++;
            }
            this.holdCursorBytes(bytes - holding);
            holding = bytes;
            if (withheld > 0) limit = Math.max(1, limit >> 1);
            else if (bytes * growth <= pageBytes) limit = Math.min(CURSOR_MAX_ROWS, limit * growth);
            // 連なりを読み切ったページは、続きの位置をもう次の連なりに進めてある。
            if (!bounded || run) {
              const last = page.at(-1)!.key as Uint8Array;
              if (reverse) endKey = last;
              else startKey = nextKeyAfter(last);
            }
            i = 0;
          }
          let row = page[i++]!;
          if (only && !wanted(row.key as Uint8Array)) {
            // ほかの kind のキー。手元のページの残りは、読んでしまったものなので、そのまま見ていく。
            if (++skipped > SCAN_SKIP_BUDGET) bounded = true;
            continue;
          }
          // 値を載せなかった行。最新の版が見えるときだけ、その値を引く (古い版は visible が undo から引く)。
          if (row.value === null && row.size !== null && compareHlc(row.commit_ts as HlcBytes, ts) <= 0) {
            const { peak, held } = this.cursorBytes;
            this.cursorBytes.peak = Math.max(peak, held + (row.size as number));
            row = { ...row, value: this.db.exec(`SELECT value FROM ${tbl} WHERE key=?`, row.key!)[0]?.value ?? null };
          }
          const value = this.visible(row, ts, ov);
          if (value !== null) return { key: row.key as Uint8Array, value };
        }
        release();
        return null;
      },
      close: release,
    };
  }

  // 上限は参加 Region が全確定時刻を吸収してから発行した時計。従って最新だけで十分。
  changedKeySince(span: KeySpan, readTs: HlcBytes): Uint8Array | null {
    this.assertReadable(readTs);
    const tbl = this.spanUsesOverflowTable(span) ? "overflow_latest" : "latest";
    const row = this.db.exec(
      `SELECT key FROM ${tbl} WHERE key>=? AND key<? AND commit_ts>? LIMIT 1`,
      span.startKey,
      span.endKey,
      readTs,
    )[0];
    return row ? (row.key as Uint8Array) : null;
  }

  changedSince(span: KeySpan, readTs: HlcBytes): boolean {
    return this.changedKeySince(span, readTs) !== null;
  }

  /**
   * span の中で (readTs, maxReadTs] に確定した版のうち、最も新しいものの時刻。墓標も版に数える。なければ null。
   * 最新版が窓より後でも、その下の旧版が窓の中にあり得るので undo も調べる (Q2 の条件 2)。undo を引くのは、
   * 最新版が窓より後で、かつ窓の上端までに生まれていたキーだけ。
   */
  uncertaintyConflict(span: KeySpan, readTs: HlcBytes, maxReadTs: HlcBytes): HlcBytes | null {
    this.assertReadable(readTs);
    const ov = this.spanUsesOverflowTable(span);
    const tbl = ov ? "overflow_latest" : "latest";
    const undoPrefix = ov ? "overflow_undo_" : "undo_";
    const { startKey, endKey } = span;
    const newest = (sql: string, ...bindings: SqlBinding[]) => this.db.exec(sql, ...bindings)[0]?.t as HlcBytes | null;
    let found = newest(
      `SELECT max(commit_ts) AS t FROM ${tbl} WHERE key>=? AND key<? AND commit_ts>? AND commit_ts<=?`,
      startKey, endKey, readTs, maxReadTs,
    );
    if (this.faults.windowLatestOnly) return found;
    const buried = `SELECT 1 FROM ${tbl} WHERE key>=? AND key<? AND commit_ts>? AND born_ts<=? LIMIT 1`;
    if (!this.db.exec(buried, startKey, endKey, maxReadTs, maxReadTs).length) return found;
    for (let g = this.active, first = this.oldest; g >= first; g--) {
      const old = newest(
        `SELECT max(u.commit_ts) AS t FROM ${tbl} l JOIN ${undoPrefix}${g} u ON u.key=l.key
         WHERE l.key>=? AND l.key<? AND l.commit_ts>? AND l.born_ts<=? AND u.commit_ts>? AND u.commit_ts<=?`,
        startKey, endKey, maxReadTs, maxReadTs, readTs, maxReadTs,
      );
      if (old && (!found || compareHlc(old, found) > 0)) found = old;
    }
    return found;
  }

  /** after より後の未フラッシュの WAL を、limit 件かつ maxBytes まで返す。1 件で maxBytes を超えるバッチも、先頭なら返す。 */
  readUnflushedWal(afterSeq: number, limit: number, maxBytes = Infinity): WalEntry[] {
    const entries: WalEntry[] = [];
    let high = this.meta("high_c") as HlcBytes | undefined;
    const end = this.active,
      after = Math.max(afterSeq, this.flushedSeq);
    let bytes = 0;
    let full = false;
    for (let g = this.oldest; g <= end && entries.length < limit && !full; g++) {
      const remaining = limit - entries.length;
      const summary = this.db.exec(
        `SELECT seq, sum(length(batch)) AS size FROM wal_${g} WHERE seq>? GROUP BY seq ORDER BY seq LIMIT ?`,
        after,
        remaining,
      );
      if (!summary.length) continue;
      let count = summary.length;
      if (maxBytes !== Infinity) {
        // 大きなバッチを読む前に、載る論理 seq 件数をパート合計サイズで決める。
        count = 0;
        for (const { size } of summary) {
          if ((full = bytes > 0 && bytes + (size as number) > maxBytes)) break;
          bytes += size as number;
          count++;
        }
        if (!count) continue;
      }
      const firstSeq = summary[0]!.seq as number;
      const lastSeq = summary[count - 1]!.seq as number;
      const rows = this.db.exec(
        `SELECT seq, part, commit_ts, batch, tx_id FROM wal_${g} WHERE seq>=? AND seq<=? ${this.faults.partialWalPartFlush ? "AND part=0 " : ""}ORDER BY seq, part`,
        firstSeq,
        lastSeq,
      );
      // 同一 seq の全パートを統合し、呼び出し側へは論理 1 エントリとして返す (R2 DWL2 形式と完全互換)。
      let curSeq = -1;
      let curCommitTs: HlcBytes | undefined;
      let curTxId: string | null = null;
      let curParts: Uint8Array[] = [];
      const flushGroup = () => {
        if (curSeq < 0) return;
        const commitTs = curCommitTs!;
        if (!(this.faults.flushByC && high && compareHlc(commitTs, high) <= 0)) {
          entries.push({
            seq: curSeq,
            commitTs,
            batch: mergeEncodedRows(curParts),
            ...(curTxId === null ? {} : { txId: curTxId }),
          });
          high = commitTs;
        }
        curSeq = -1;
        curParts = [];
      };
      for (const row of rows) {
        const seq = row.seq as number;
        if (seq !== curSeq) {
          flushGroup();
          curSeq = seq;
          curCommitTs = row.commit_ts as HlcBytes;
          curTxId = row.tx_id as string | null;
        }
        curParts.push(row.batch as Uint8Array);
      }
      flushGroup();
    }
    return entries;
  }

  markWalFlushed(seq: number) {
    this.transact(() => {
      if (!Number.isSafeInteger(seq) || seq < 0 || seq > this.seq) throw RangeError("invalid WAL checkpoint");
      if (seq <= this.flushedSeq) return;
      if (this.faults.flushByC) {
        const high = this.readUnflushedWal(this.flushedSeq, seq - this.flushedSeq)
          .filter((e) => e.seq <= seq)
          .at(-1);
        if (high) this.setMeta("high_c", high.commitTs);
      }
      this.setMeta("flushed_seq", seq);
    });
  }

  // ---- R2 の .sst とスナップショットの固定 (Q6) ----

  private nowMs() {
    return this.options.nowMs?.() ?? 0;
  }
  /**
   * 組み立て中の .sst を keepMs の間 GC から守る。最初のページの前に begin で始め、ページごとに延ばす。
   * 猶予が切れて回収された組み立ては延ばせない。そのページは既に消えているかもしれない。
   */
  leaseSst(snapshotId: string, begin: boolean, keepMs: number): boolean {
    const until = this.nowMs() + keepMs;
    if (begin) this.db.exec("INSERT OR IGNORE INTO ssts VALUES(?,?,NULL,?)", snapshotId, this.seq, until);
    else if (!this.db.exec("SELECT 1 FROM ssts WHERE snapshot_id=?", snapshotId).length) return false;
    this.db.exec("UPDATE ssts SET keep_until_ms=max(keep_until_ms,?) WHERE snapshot_id=?", until, snapshotId);
    return true;
  }
  /** 全ページと目録が R2 に揃った .sst を登録する。より新しい .sst があれば、猶予の間だけ残す。 */
  registerSst({ snapshotId, seq, index }: SstRef, keepMs: number): boolean {
    if (!this.leaseSst(snapshotId, false, keepMs)) return false;
    this.db.exec("UPDATE ssts SET seq=?,page_index=? WHERE snapshot_id=?", seq, index, snapshotId);
    if (seq >= (this.currentSst()?.seq ?? 0)) this.setMeta("current_sst", snapshotId);
    return true;
  }
  private sst(snapshotId: string): SstRef | null {
    const row = this.db.exec("SELECT * FROM ssts WHERE snapshot_id=?", snapshotId)[0];
    return row ? { snapshotId, seq: row.seq as number, index: row.page_index as Uint8Array } : null;
  }
  /** 新しい固定が読む .sst。まだ 1 つもなければ null。 */
  currentSst(): SstRef | null {
    const id = this.meta("current_sst");
    return typeof id === "string" ? this.sst(id) : null;
  }
  /**
   * 書き出しの担当を 1 人に決める。この quietMs の間に進んだ別の書き出しがあれば断る。なければ snapshotId を担当にし、
   * 最初のページが来る前から猶予を始める。同じ snapshotId で何度頼んでもよい。
   */
  claimSst(snapshotId: string, keepMs: number, quietMs: number): boolean {
    const others = this.db.exec(
      "SELECT 1 FROM ssts WHERE page_index IS NULL AND snapshot_id<>? AND keep_until_ms>? LIMIT 1",
      snapshotId, this.nowMs() + keepMs - quietMs,
    );
    return !others.length && this.leaseSst(snapshotId, true, keepMs);
  }
  /** pin が指す .sst。固定がある間は回収されない。 */
  pinnedSst(pin: SnapshotPin): SstRef | null {
    return pin.sst && this.sst(pin.sst.snapshotId);
  }

  snapshotPins(): SnapshotPin[] {
    return this.db
      .exec("SELECT * FROM snapshot_pins WHERE expires_at_ms>? ORDER BY pin_id,region_id", this.nowMs())
      .map((r) => ({
        pinId: r.pin_id as string,
        regionId: r.region_id as string,
        pinTs: r.pin_ts as HlcBytes,
        expiresAtMs: r.expires_at_ms as number,
        sst: r.sst_id === null ? null : { snapshotId: r.sst_id as string, seq: r.sst_seq as number },
      }));
  }
  putSnapshotPin({ pinId, regionId, pinTs, expiresAtMs, sst }: SnapshotPin) {
    this.db.exec(
      "INSERT OR REPLACE INTO snapshot_pins VALUES(?,?,?,?,?,?)",
      pinId, regionId, pinTs, expiresAtMs, sst?.snapshotId ?? null, sst?.seq ?? null,
    );
  }
  dropSnapshotPin(pinId: string) {
    this.db.exec("DELETE FROM snapshot_pins WHERE pin_id=?", pinId);
  }
  /** 回収してはならない最も古い読取時刻。進行中の backfill (Q4) と走査の固定 (Q6) のうち最も古いもの。 */
  private oldestPin(): HlcBytes | null {
    const times = this.snapshotPins().map((pin) => pin.pinTs);
    if (this.backfillPin) times.push(this.backfillPin.ts);
    return times.reduce<HlcBytes | null>((a, b) => (a && compareHlc(a, b) <= 0 ? a : b), null);
  }
  /**
   * 期限の切れた固定と、猶予が切れてどこからも使われない .sst を忘れ、R2 に残す .sst を返す。忘れた .sst は
   * leaseSst でも registerSst でも戻せないので、返り値にないものは、この後いつ消してもよい。
   */
  retainSsts(ignorePins = false): { snapshotId: string; seq: number }[] {
    return this.transact(() => {
      this.db.exec("DELETE FROM snapshot_pins WHERE expires_at_ms<=?", this.nowMs());
      this.db.exec(
        `DELETE FROM ssts WHERE keep_until_ms<=? AND snapshot_id<>?
          ${ignorePins ? "" : "AND snapshot_id NOT IN (SELECT sst_id FROM snapshot_pins WHERE sst_id IS NOT NULL)"}`,
        this.nowMs(),
        this.meta("current_sst") ?? "",
      );
      return this.db
        .exec("SELECT snapshot_id,seq FROM ssts ORDER BY seq,snapshot_id")
        .map((r) => ({ snapshotId: r.snapshot_id as string, seq: r.seq as number }));
    });
  }

  /** current_sst 以外の旧 .sst がまだ ssts 表に残っているか (猶予または pin 待ち)。 */
  hasNonCurrentSsts(): boolean {
    const cur = (this.meta("current_sst") as string | undefined) ?? "";
    return this.db.exec("SELECT 1 FROM ssts WHERE snapshot_id<>? LIMIT 1", cur).length > 0;
  }

  /** 猶予と pin が切れて今すぐ retainSsts で回収できる非現行 .sst があるか。 */
  hasExpiredNonCurrentSsts(): boolean {
    const cur = (this.meta("current_sst") as string | undefined) ?? "";
    const now = this.nowMs();
    return (
      this.db.exec(
        `SELECT 1 FROM ssts WHERE snapshot_id<>? AND keep_until_ms<=?
         AND snapshot_id NOT IN (SELECT sst_id FROM snapshot_pins WHERE sst_id IS NOT NULL AND expires_at_ms>?) LIMIT 1`,
        cur,
        now,
        now,
      ).length > 0
    );
  }

  /** 残っている非現行 .sst が次に回収可能になる最早時刻 (ms)。無ければ null。 */
  nextNonCurrentSstReleaseMs(): number | null {
    const cur = (this.meta("current_sst") as string | undefined) ?? "";
    const now = this.nowMs();
    const rows = this.db.exec("SELECT snapshot_id, keep_until_ms FROM ssts WHERE snapshot_id<>?", cur);
    if (!rows.length) return null;
    let earliest = Infinity;
    for (const r of rows) {
      let releaseAt = r.keep_until_ms as number;
      const pinRow = this.db.exec(
        "SELECT max(expires_at_ms) AS m FROM snapshot_pins WHERE sst_id=? AND expires_at_ms>?",
        r.snapshot_id as string,
        now,
      )[0];
      if (typeof pinRow?.m === "number" && pinRow.m > releaseAt) releaseAt = pinRow.m;
      if (releaseAt < earliest) earliest = releaseAt;
    }
    return Number.isFinite(earliest) ? earliest : null;
  }

  private hasUndoInGen(g: number): boolean {
    return (
      this.db.exec(`SELECT 1 FROM undo_${g} LIMIT 1`).length > 0 ||
      this.db.exec(`SELECT 1 FROM overflow_undo_${g} LIMIT 1`).length > 0
    );
  }

  private hasHydratedUndoThrough(g: number, targetSeq: number): boolean {
    if (g !== 1) return false;
    const baseSeq = (this.meta("base_seq") as number | undefined) ?? 0;
    return baseSeq > 0 && baseSeq <= targetSeq && this.hasUndoInGen(1);
  }

  /** 稼働中世代が targetSeq 以下の消去対象データ (自前の WAL/undo または水和された旧版) を保持しているか。 */
  activeHasErasableThrough(targetSeq: number): boolean {
    if (targetSeq <= 0) return false;
    if (this.number("gen_start") <= targetSeq && this.seq >= this.number("gen_start")) return true;
    return this.hasHydratedUndoThrough(this.active, targetSeq);
  }

  /** 件数上限 genMax 未満でも、消去期限が来た非空の稼働中世代 (水和された旧版のみの初期世代を含む) を閉じる (Q1 boundedErasure 条件 1)。 */
  sealActiveGeneration(): boolean {
    if (this.faults.eraseNoTimeSeal) return false;
    return this.transact(() => {
      if (this.seq < this.number("gen_start") && !this.hasUndoInGen(this.active)) return false;
      this.createGeneration(this.active + 1);
      return true;
    });
  }

  /**
   * 旧版を持たない盲目墓標も回収できるよう、R2 フラッシュ済みかつ保持期間・pin 未満の墓標時刻まで
   * lowWater を前進させる (Q1 boundedErasure 条件 2)。
   */
  advanceLowWaterForTombstones(
    retentionTs: HlcBytes,
    minActiveReadPin: HlcBytes | null,
    maxSeq = this.flushedSeq,
  ): boolean {
    if (this.faults.eraseUndoOnlyLowWater) return false;
    return this.transact(() => {
      const upto = Math.min(maxSeq, this.flushedSeq);
      const pins = [minActiveReadPin, this.oldestPin()].filter((p): p is HlcBytes => p !== null);
      const pinBound = pins.reduce<HlcBytes>((a, b) => (compareHlc(a, b) <= 0 ? a : b), hlcMax);
      const low = this.lowWater;
      let target = low;
      for (const tbl of ["latest", "overflow_latest"] as const) {
        const row = this.db.exec(
          `SELECT max(commit_ts) AS t FROM ${tbl}
           WHERE deleted=1 AND seq<=? AND commit_ts>? AND commit_ts<=? AND commit_ts<?`,
          upto,
          low,
          retentionTs,
          pinBound,
        )[0];
        const cand = row?.t as HlcBytes | null;
        if (cand && compareHlc(cand, target) > 0) target = cand;
      }
      if (compareHlc(target, low) <= 0) return false;
      this.setMeta("low_water_ts", target);
      return true;
    });
  }

  /** targetSeq 以下の全世代表 (undo/wal・水和された初期世代旧版を含む) と全墓標が DO SQLite から消えているか (Q1 boundedErasure 条件 3)。 */
  isDoErasedThrough(targetSeq: number): boolean {
    if (targetSeq <= 0) return true;
    if (this.flushedSeq < targetSeq) return false;
    if (this.activeHasErasableThrough(targetSeq)) return false;
    for (let g = this.oldest; g < this.active; g++) {
      if (this.hasHydratedUndoThrough(g, targetSeq)) return false;
      if (this.db.exec(`SELECT 1 FROM wal_${g} WHERE seq<=? LIMIT 1`, targetSeq).length) return false;
    }
    if (this.db.exec("SELECT 1 FROM latest WHERE deleted=1 AND seq<=? LIMIT 1", targetSeq).length) return false;
    if (this.db.exec("SELECT 1 FROM overflow_latest WHERE deleted=1 AND seq<=? LIMIT 1", targetSeq).length) return false;
    return true;
  }

  /** 行を読まずに分かる大きさ (O(1))。行数・バイト数・分割キーは statsPage を回して数える。 */
  storageStats(): { activeGenerations: number; databaseBytes: number | null } {
    return {
      activeGenerations: Math.max(0, this.active - this.oldest + 1),
      databaseBytes: this.db.databaseBytes?.() ?? null,
    };
  }

  /**
   * 生きた行の数と大きさを、from から最大 maxRows 行だけ数える (状態を持たない。続きは next から)。Region は 1 スレッドなので、
   * 1 回の呼び出しが読む行数を抑え、全体を 1 回の同期の走査で読まない。行の値は読まず、長さだけを見る。
   *
   * checkpoints は、ページの最初の生きた行と、生きた行をおよそ 64 等分するキー。それぞれに、そのキーの手前までのバイト数が
   * 付く。呼ぶ側がページをまたいで足し、境目の候補にする (src/split/boundary.ts)。ページの間も書込は続くので、数は目安になる。
   */
  statsPage(span: KeySpan, table: StatsTable, from: Uint8Array | null, maxRows: number): StatsPage {
    if (table !== "latest" && table !== "overflow_latest") throw RangeError("stats table");
    const limit = Math.max(1, Math.min(MAX_STATS_PAGE_ROWS, Math.floor(maxRows)));
    const start = from && compareBytes(from, span.startKey) > 0 ? from : span.startKey;
    const rows = this.db.exec(
      `SELECT key, deleted, size, acc, rn, live, dead, cnt, pos FROM (
         SELECT key, deleted, size,
           sum(size) OVER (ORDER BY key ROWS UNBOUNDED PRECEDING) AS acc,
           sum(1 - deleted) OVER (ORDER BY key ROWS UNBOUNDED PRECEDING) AS rn,
           sum(1 - deleted) OVER () AS live, sum(deleted) OVER () AS dead, count(*) OVER () AS cnt,
           row_number() OVER (ORDER BY key) AS pos
         FROM (SELECT key, deleted, CASE WHEN deleted=0 THEN length(key)+ifnull(length(value),0) ELSE 0 END AS size
               FROM ${table} WHERE key>=? AND key<? ORDER BY key LIMIT ?)
       ) WHERE pos=cnt OR (deleted=0 AND (rn=1 OR rn % max(1, live/64) = 0)) ORDER BY key`,
      start,
      span.endKey,
      limit,
    );
    const last = rows.at(-1);
    if (!last) return { rows: 0, bytes: 0, tombstones: 0, checkpoints: [], next: null };
    const next = (last.cnt as number) < limit ? null : nextKeyAfter(last.key as Uint8Array);
    return {
      rows: last.live as number,
      bytes: last.acc as number,
      tombstones: last.dead as number,
      checkpoints: rows
        .filter((r) => r.deleted === 0)
        .map((r) => ({ key: r.key as Uint8Array, rows: r.rn as number, before: (r.acc as number) - (r.size as number) })),
      next: next && compareBytes(next, span.endKey) < 0 ? next : null,
    };
  }
  /** after より後の、まだ R2 に無い WAL の全体。大きさの合計が maxBytes を超えるなら、値を読まずに null を返す。 */
  walTail(after: number, maxBytes: number): WalEntry[] | null {
    const from = Math.max(after, this.flushedSeq);
    let bytes = 0;
    for (let g = this.oldest, end = this.active; g <= end; g++)
      bytes += this.db.exec(`SELECT ifnull(sum(length(batch)),0) AS n FROM wal_${g} WHERE seq>?`, from)[0]!.n as number;
    return bytes > maxBytes ? null : this.readUnflushedWal(from, this.seq - from);
  }

  // 読取時刻は他の Region の時計で決まることもある。retentionTs は、最も遅れた Region が今から発行する時刻と、
  // 続いている取引の readTs のどちらよりも前に置く。近すぎると、始まったばかりの読取が SnapshotTooOldError になる。
  // 進行中の backfill (Q4) と期限内の走査の固定 (Q6) が読む時刻も、呼出側が渡す固定と同じく lowWater の上限になる。
  gcOldestGeneration(retentionTs: HlcBytes, minActiveReadPin: HlcBytes | null): boolean {
    return this.transact(() => {
      const g = this.oldest;
      if (g === this.active || this.db.exec(`SELECT 1 FROM wal_${g} WHERE seq>? LIMIT 1`, this.flushedSeq).length)
        return false;
      const mainUntil = this.db.exec(`SELECT max(until_ts) AS t FROM undo_${g}`)[0]!.t as HlcBytes | null;
      const ovUntil = this.db.exec(`SELECT max(until_ts) AS t FROM overflow_undo_${g}`)[0]!.t as HlcBytes | null;
      const until =
        mainUntil && ovUntil
          ? compareBytes(mainUntil, ovUntil) >= 0
            ? mainUntil
            : ovUntil
          : (mainUntil ?? ovUntil);
      const low = this.lowWater;
      const floor = until && compareBytes(until, low) > 0 ? until : low;
      if (compareHlc(floor, retentionTs) > 0) return false;
      const pinned = [minActiveReadPin, this.oldestPin()].some((pin) => pin && compareHlc(floor, pin) > 0);
      if (pinned && !this.faults.gcEarly) return false;
      this.dropGeneration(g);
      this.setMeta("dropped_gen", g);
      if (!pinned) this.setMeta("low_water_ts", floor);
      return true;
    });
  }

  // ---- .sst の書き出しと水和 ----
  //
  // ページの間も確定は続くので、書き出した全体は一時点の状態ではない。それでも、始めた時点の seq の次から WAL を
  // 再生すれば親と同じ状態になる。1 つのキーの版は時刻順に増えるだけで、書かれた旧版は変わらないので、
  // - 最新版 v を写した後の版は、全て seq より後の WAL にある。v 以前の版は写した時点で undo に揃っている。
  //   だから最新版を先に、旧版を後に出す。逆にすると、その間に undo へ移った版がどちらからも漏れる。
  // - 最新版を出し終えた後に閉じた版は再生でも undo に入るので、旧版はその時点の世代までで足りる。書込がどれだけ
  //   速くても、書き出しが増え続ける旧版を追いかけることはない。
  // - 写した版と WAL の版は同じキーと時刻を持つので、再生で重なれば飛ばせる (installInTransaction の overlapping)。
  // - 途中で GC された旧版と墓標は、その時点の lowWater 以前のもの。子の lowWater には最後のページの値を使う。

  /** from の続きを maxBytes に収まるだけ返す。1 行で上限を超える行は、その行だけのページになる。 */
  exportPage(from: StoreCursor | null, maxBytes: number): StorePage {
    const page: StorePage = { latest: [], undo: [], bytes: 0, next: null };
    const overflowLatest: LatestRow[] = [];
    const overflowUndo: UndoRow[] = [];
    const finish = (next: StoreCursor | null): StorePage => ({
      ...page,
      ...(overflowLatest.length ? { overflowLatest } : {}),
      ...(overflowUndo.length ? { overflowUndo } : {}),
      next,
    });
    const version = (r: SqlRow): RowVersion => ({
      key: r.key as Uint8Array,
      commitTs: r.commit_ts as HlcBytes,
      value: r.value as Uint8Array | null,
    });
    // 大きな値を読む前に、載る行数を大きさだけで決める。full は、続きの行があるのに載らなかったこと。
    const take = (source: string, ...bindings: SqlBinding[]): { rows: SqlRow[]; full: boolean } => {
      const sizes = this.db.exec(
        `SELECT length(key)+ifnull(length(value),0) AS size FROM ${source} LIMIT ${EXPORT_ROWS}`,
        ...bindings,
      );
      let count = 0;
      for (const { size } of sizes) {
        const bytes = page.bytes + (size as number) + ROW_OVERHEAD;
        if (page.bytes && bytes > maxBytes) break;
        page.bytes = bytes;
        count++;
      }
      const rows = count ? this.db.exec(`SELECT * FROM ${source} LIMIT ?`, ...bindings, count) : [];
      return { rows, full: count < sizes.length };
    };

    if (!from || from.in === "latest") {
      for (let at = from?.from ?? NO_KEY; ; ) {
        const { rows, full } = take("latest WHERE key>=? ORDER BY key", at);
        for (const r of rows) page.latest.push({ ...version(r), bornTs: r.born_ts as HlcBytes });
        if (rows.length) at = nextKeyAfter(rows.at(-1)!.key as Uint8Array);
        if (full) return finish({ in: "latest", from: at });
        if (!rows.length) break;
      }
    }
    if (!from || from.in === "latest" || from.in === "overflow_latest") {
      for (let at = from?.in === "overflow_latest" ? from.from : NO_KEY; ; ) {
        const { rows, full } = take("overflow_latest WHERE key>=? ORDER BY key", at);
        for (const r of rows) overflowLatest.push({ ...version(r), bornTs: r.born_ts as HlcBytes });
        if (rows.length) at = nextKeyAfter(rows.at(-1)!.key as Uint8Array);
        if (full) return finish({ in: "overflow_latest", from: at });
        if (!rows.length) break;
      }
    }
    if (this.faults.noHistorySst) return finish(null);
    const lowWater = this.lowWater;
    if (from?.in !== "overflow_undo") {
      const start: Extract<StoreCursor, { in: "undo" }> = {
        in: "undo",
        gen: this.oldest,
        end: this.active,
        key: NO_KEY,
        commitTs: hlcZero,
      };
      let at: typeof start = from?.in === "undo" ? from : start;
      // 位置の世代が既に落ちていれば、残っている最も古い世代から続ける。
      if (at.gen < start.gen) at = { ...start, end: at.end };
      while (at.gen <= at.end) {
        const { rows, full } = take(
          `undo_${at.gen} WHERE (key,commit_ts)>(?,?) AND until_ts>? ORDER BY key,commit_ts`,
          at.key,
          at.commitTs,
          lowWater,
        );
        for (const r of rows) page.undo.push({ ...version(r), untilTs: r.until_ts as HlcBytes });
        const last = rows.length ? page.undo.at(-1)! : undefined;
        if (last) at = { ...at, key: last.key, commitTs: last.commitTs };
        if (full) return finish(at);
        if (!last) at = { ...start, gen: at.gen + 1, end: at.end };
      }
    }
    const ovStart: Extract<StoreCursor, { in: "overflow_undo" }> = {
      in: "overflow_undo",
      gen: this.oldest,
      end: this.active,
      key: NO_KEY,
      commitTs: hlcZero,
    };
    let ovAt: typeof ovStart = from?.in === "overflow_undo" ? from : ovStart;
    if (ovAt.gen < ovStart.gen) ovAt = { ...ovStart, end: ovAt.end };
    while (ovAt.gen <= ovAt.end) {
      const { rows, full } = take(
        `overflow_undo_${ovAt.gen} WHERE (key,commit_ts)>(?,?) AND until_ts>? ORDER BY key,commit_ts`,
        ovAt.key,
        ovAt.commitTs,
        lowWater,
      );
      for (const r of rows) overflowUndo.push({ ...version(r), untilTs: r.until_ts as HlcBytes });
      const last = rows.length ? overflowUndo.at(-1)! : undefined;
      if (last) ovAt = { ...ovAt, key: last.key, commitTs: last.commitTs };
      if (full) return finish(ovAt);
      if (!last) ovAt = { ...ovStart, gen: ovAt.gen + 1, end: ovAt.end };
    }
    return finish(null);
  }

  /**
   * 空の子に .sst の 1 ページを入れる。版の時刻と墓標は親のまま残し、以後の WAL だけを子の seq 列として R2 へ流す。
   * 届いたページの再送は無視する。途中まで再生した子を巻き戻さないため、揃った後はどのページも入れない。
   */
  installHydratedPage(step: HydrationStep & StoreRows, clipSpan: KeySpan): boolean {
    return this.transact(() => {
      if (this.meta("base_seq") !== undefined) {
        if ((this.meta("base_seq") as number) > step.seq) throw Error("snapshot older than the hydrated base");
        return false;
      }
      if (this.seq !== 0) throw Error("hydration target is not empty");
      const expected = (this.meta("hydrated_pages") as number | undefined) ?? 0;
      if (expected && this.meta("hydrated_from") !== step.snapshotId)
        throw new ConflictError("another snapshot is being hydrated");
      if (step.index < expected) return false;
      if (step.index !== expected) throw Error(`snapshot page gap: expected ${expected}, got ${step.index}`);
      let pageDirty = false;
      for (const r of step.latest) {
        if (inSpan(clipSpan, r.key)) {
          if (r.value === null) pageDirty = true;
          this.putLatest(r, step.seq, false);
        }
      }
      for (const r of step.overflowLatest ?? []) {
        if (inSpan(clipSpan, r.key)) {
          if (r.value === null) pageDirty = true;
          this.putLatest(r, step.seq, true);
        }
      }
      // 親も Split の子なら、水和と再生で重なった同じ旧版を 2 つの世代に持つことがある。
      const g = this.active;
      for (const r of step.undo)
        if (inSpan(clipSpan, r.key)) {
          pageDirty = true;
          this.db.exec(
            `INSERT OR IGNORE INTO undo_${g} VALUES(?,?,?,?,?)`,
            r.key,
            r.commitTs,
            r.untilTs,
            r.value === null ? 1 : 0,
            r.value,
          );
        }
      for (const r of step.overflowUndo ?? [])
        if (inSpan(clipSpan, r.key)) {
          pageDirty = true;
          this.db.exec(
            `INSERT OR IGNORE INTO overflow_undo_${g} VALUES(?,?,?,?,?)`,
            r.key,
            r.commitTs,
            r.untilTs,
            r.value === null ? 1 : 0,
            r.value,
          );
        }
      if (pageDirty) this.setMeta("hydrated_dirty", 1);
      this.setMeta("hydrated_from", step.snapshotId);
      this.setMeta("hydrated_pages", step.index + 1);
      if (!step.last) return true;
      for (const k of ["seq", "flushed_seq", "base_seq"]) this.setMeta(k, step.seq);
      if (this.meta("hydrated_dirty") === 1) {
        this.setMeta("dirty_erase_seq", Math.max(this.dirtyEraseSeq, step.seq));
        this.setMeta("hydrated_dirty", null);
      }
      this.setMeta("base_through", step.through);
      this.setMeta("gen_start", step.seq + 1);
      this.setMeta("low_water_ts", step.lowWater);
      return true;
    });
  }

  // Q3 の追従。担当外の更新だけのバッチでも seq を進め、凍結時の F と一致したことを確認できるようにする。
  applyReplayWalEntry(
    seq: number,
    commitTs: HlcBytes,
    ops: readonly WriteOp[],
    clipSpan: KeySpan,
    txId?: string,
  ): boolean {
    return this.transact(() => {
      if (seq <= this.seq) return false;
      if (seq !== this.seq + 1) throw Error(`WAL gap: expected ${this.seq + 1}, got ${seq}`);
      const overlapping = seq <= ((this.meta("base_through") as number | undefined) ?? 0);
      this.installInTransaction(commitTs, ops.filter((op) => inSpan(clipSpan, op.key)), txId, overlapping);
      return true;
    });
  }

  /** WAL がまだ R2 に届いていない取引。結果を捨てると、どこにも記録が残らない。 */
  unflushedTxIds(): Set<string> {
    const ids = new Set<string>();
    for (let g = this.oldest, end = this.active; g <= end; g++) {
      for (const row of this.db.exec(
        `SELECT tx_id FROM wal_${g} WHERE seq>? AND part=0 AND tx_id IS NOT NULL`,
        this.flushedSeq,
      )) {
        ids.add(row.tx_id as string);
      }
    }
    return ids;
  }

  /**
   * 長命な Region の墓標を 1 回につき最大 limit 件まで定数メモリで回収する (Q1・Q11)。
   * 対象は `lowWater` 以前かつ `oldestPin()` 未満、さらに `latest.seq <= flushedSeq` (R2 到達済み) の削除だけ。
   * WAL を一切読まずに SQLite の索引だけで判定するため、未フラッシュ multi-part WAL が大きくても DO メモリを圧迫しない。
   */
  gcTombstones(limit = 1024): number {
    return this.transact(() => {
      const low = this.faults.gcTombstoneEarly ? hlcMax : this.lowWater;
      const pin = this.oldestPin() ?? hlcMax;
      const sweep = (tbl: "latest" | "overflow_latest", budget: number): number => {
        if (budget <= 0) return 0;
        const dead = this.faults.gcUnflushedTombstone
          ? this.db.exec(
              `SELECT key FROM ${tbl} WHERE deleted=1 AND commit_ts<=? AND commit_ts<? ORDER BY commit_ts LIMIT ?`,
              low,
              pin,
              budget,
            )
          : this.db.exec(
              `SELECT key FROM ${tbl} WHERE deleted=1 AND commit_ts<=? AND commit_ts<? AND seq<=? ORDER BY commit_ts LIMIT ?`,
              low,
              pin,
              this.flushedSeq,
              budget,
            );
        for (const { key } of dead) this.db.exec(`DELETE FROM ${tbl} WHERE key=?`, key!);
        return dead.length;
      };
      // 本体と overflow に予算を公平配分し、余った枠を相手側へ回す (overflow 墓標の飢餓防止)。
      const half = Math.max(1, Math.floor(limit / 2));
      const mainFirst = sweep("latest", half);
      const ovRemoved = sweep("overflow_latest", limit - mainFirst);
      const mainExtra = mainFirst === half && mainFirst + ovRemoved < limit ? sweep("latest", limit - mainFirst - ovRemoved) : 0;
      return mainFirst + ovRemoved + mainExtra;
    });
  }

  private dropGeneration(g: number) {
    this.db.exec(`DROP TABLE undo_${g}`);
    this.db.exec(`DROP TABLE IF EXISTS overflow_undo_${g}`);
    this.db.exec(`DROP TABLE wal_${g}`);
  }

  retireInTransaction() {
    const end = this.active;
    for (let g = this.oldest; g <= end; g++) this.dropGeneration(g);
    for (const table of ["latest", "overflow_latest", "ssts", "snapshot_pins"])
      this.db.exec("DROP TABLE IF EXISTS " + table);
    this.db.exec("DELETE FROM meta_state");
    this.cache.clear();
    this.setMeta("lifecycle", "retired");
  }
}
