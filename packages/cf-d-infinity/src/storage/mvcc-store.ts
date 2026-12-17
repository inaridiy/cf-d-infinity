import { bytesEqual, bytesToHex, compareBytes, nextKeyAfter } from "../codec/key";
import { decodeRow, encodeRow } from "../codec/row";
import type { KeySpan, KvEntry, SyncKvCursor, SyncMvccReadable, WriteOp } from "../contracts/phase1";
import { ConflictError, ResourceLimitError, SnapshotTooOldError } from "../errors";
import { compareHlc, hlcMax, hlcZero, type HlcBytes } from "../hlc";
import { MAX_SQLITE_VALUE_BYTES, type SqlBinding, type SqliteKvBackend, type SqlRow } from "./backend";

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
  undo: UndoRow[];
}
/** 書き出しの続きの位置。最新版をキー順に全て出してから、旧版を世代 end まで世代の順に出す。 */
export type StoreCursor =
  | { readonly in: "latest"; readonly from: Uint8Array }
  | { readonly in: "undo"; readonly gen: number; readonly end: number; readonly key: Uint8Array; readonly commitTs: HlcBytes };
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
/** カーソルが SQLite から 1 度に読む行数の最初の値と上限、値の合計の目安。 */
const CURSOR_FIRST_ROWS = 8;
const CURSOR_MAX_ROWS = 128;
const CURSOR_PAGE_BYTES = 1 << 20;

export function inSpan(span: KeySpan, key: Uint8Array) {
  return compareBytes(key, span.startKey) >= 0 && compareBytes(key, span.endKey) < 0;
}

// 既存の行形式でキーと値を交互に格納する。削除は NULL、長さ 0 の値は BLOB。
export function encodeBatch(ops: readonly WriteOp[]): Uint8Array {
  const batch = encodeRow(
    ops.flatMap((op) => [
      { tag: "blob" as const, value: op.key },
      op.kind === "put" ? { tag: "blob" as const, value: op.value } : null,
    ]),
  );
  if (batch.byteLength > MAX_SQLITE_VALUE_BYTES)
    throw new ResourceLimitError("Region WAL batch exceeds SQLite BLOB limit");
  return batch;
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
        "CREATE TABLE IF NOT EXISTS latest(key BLOB PRIMARY KEY, commit_ts BLOB NOT NULL, born_ts BLOB NOT NULL, deleted INTEGER NOT NULL, value BLOB)",
      );
      db.exec(`CREATE TABLE IF NOT EXISTS ssts(snapshot_id TEXT PRIMARY KEY, seq INTEGER NOT NULL, page_index BLOB,
        keep_until_ms INTEGER NOT NULL)`);
      db.exec(`CREATE TABLE IF NOT EXISTS snapshot_pins(pin_id TEXT, region_id TEXT, pin_ts BLOB NOT NULL,
        expires_at_ms INTEGER NOT NULL, sst_id TEXT, sst_seq INTEGER, PRIMARY KEY(pin_id,region_id))`);
      // 生きた行は索引に載らないので、通常の書込を増やさずに、回収の対象だけを時刻順に引ける。
      db.exec("CREATE INDEX IF NOT EXISTS tombstones ON latest(commit_ts) WHERE deleted=1");
      if (this.meta("seq") === undefined) {
        for (const k of ["seq", "flushed_seq", "dropped_gen", "hlc_ceiling_ms"]) this.setMeta(k, 0);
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
      `CREATE TABLE wal_${g}(seq INTEGER PRIMARY KEY, commit_ts BLOB NOT NULL, batch BLOB NOT NULL, tx_id TEXT)`,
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
    const encoded = encodeBatch(batch);
    for (const op of batch) {
      const prev = this.db.exec("SELECT commit_ts,born_ts FROM latest WHERE key=?", op.key)[0];
      if (prev) {
        if (compareHlc(prev.commit_ts as HlcBytes, commitTs) >= 0) {
          if (overlapping) continue;
          throw Error("non-monotone commit on key");
        }
        this.db.exec(
          `INSERT ${overlapping ? "OR IGNORE " : ""}INTO undo_${g} SELECT key,commit_ts,?,deleted,value FROM latest WHERE key=?`,
          commitTs,
          op.key,
        );
      }
      // 墓標を含む先の行があれば born_ts を引き継ぐ。行が無いか墓標を回収済みなら、この確定で生まれる。
      const bornTs = prev && !this.faults.wrongBornTs ? (prev.born_ts as HlcBytes) : commitTs;
      this.putLatest({ key: op.key, commitTs, bornTs, value: op.kind === "put" ? op.value : null });
    }
    this.db.exec(`INSERT INTO wal_${g} VALUES(?,?,?,?)`, seq, commitTs, encoded, txId ?? null);
    this.setMeta("seq", seq);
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
      const prev = this.db.exec("SELECT commit_ts,deleted FROM latest WHERE key=?", key)[0];
      return prev && !prev.deleted && compareHlc(prev.commit_ts as HlcBytes, ts) < 0;
    });
    if (live.length) this.installInTransaction(ts, live.map((key) => ({ kind: "delete", key })));
  }
  /**
   * span の先頭から、掃除の 1 束で消すキーと、続きの位置 (最後まで済めば null) を決める。dead を渡せば、それが認めるキーだけを
   * 消す。見るのは maxRows 行まで、消すのは墓標にするキーと undo へ移す値を合わせて maxBytes まで。値は読まず、大きさだけを見る。
   */
  planSweep(
    span: KeySpan,
    maxRows: number,
    maxBytes: number,
    dead: (key: Uint8Array) => boolean = () => true,
  ): { keys: Uint8Array[]; next: Uint8Array | null } {
    const rows = this.db.exec(
      `SELECT key,deleted,length(key)+ifnull(length(value),0) AS size FROM latest
       WHERE key>=? AND key<? ORDER BY key LIMIT ?`,
      span.startKey,
      span.endKey,
      maxRows,
    );
    const keys: Uint8Array[] = [];
    let bytes = 0;
    let next = rows.length < maxRows ? null : nextKeyAfter(rows.at(-1)!.key as Uint8Array);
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

  private putLatest(r: LatestRow) {
    this.db.exec(
      "INSERT OR REPLACE INTO latest VALUES(?,?,?,?,?)",
      r.key,
      r.commitTs,
      r.bornTs,
      r.value === null ? 1 : 0,
      r.value,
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
  private visible(row: SqlRow, ts: HlcBytes): Uint8Array | null {
    const skip = this.faults.ignoreTombstone;
    if (compareHlc(row.commit_ts as HlcBytes, ts) <= 0 && !(skip && row.deleted))
      return row.value as Uint8Array | null;
    if (compareHlc(ts, row.born_ts as HlcBytes) < 0) return null;
    const first = this.oldest;
    for (let g = this.active; g >= first; g--) {
      const old = this.db.exec(
        `SELECT value FROM undo_${g} WHERE key=? AND commit_ts<=? ${skip ? "AND deleted=0" : ""} ORDER BY commit_ts DESC LIMIT 1`,
        row.key!,
        ts,
      )[0];
      if (old) return old.value as Uint8Array | null;
    }
    return null;
  }

  get(key: Uint8Array, ts: HlcBytes) {
    this.assertReadable(ts);
    const row = this.db.exec("SELECT * FROM latest WHERE key=?", key)[0];
    return row ? this.visible(row, ts) : null;
  }

  openCursor(span: KeySpan, ts: HlcBytes, reverse = false): SyncKvCursor {
    this.assertReadable(ts);
    let { startKey, endKey } = span;
    let page: SqlRow[] = [];
    let i = 0,
      closed = false;
    // 数件で読み終える走査が多く、値の大きい行もある。小さなページから始め、前のページの大きさを見て伸び縮みさせる。
    let limit = CURSOR_FIRST_ROWS;
    return {
      next: () => {
        while (!closed) {
          if (i === page.length) {
            page = this.db.exec(
              `SELECT * FROM latest WHERE key>=? AND key<? ORDER BY key ${reverse ? "DESC" : "ASC"} LIMIT ?`,
              startKey,
              endKey,
              limit,
            );
            if (!page.length) break;
            const bytes = page.reduce((n, r) => n + ((r.value as Uint8Array | null)?.length ?? 0), 0);
            limit = bytes > CURSOR_PAGE_BYTES ? Math.max(1, limit >> 2) : Math.min(CURSOR_MAX_ROWS, limit * 4);
            const last = page.at(-1)!.key as Uint8Array;
            if (reverse) endKey = last;
            else startKey = nextKeyAfter(last);
            i = 0;
          }
          const row = page[i++]!;
          const value = this.visible(row, ts);
          if (value !== null) return { key: row.key as Uint8Array, value };
        }
        closed = true;
        return null;
      },
      close() {
        closed = true;
        page = [];
      },
    };
  }

  // 上限は参加 Region が全確定時刻を吸収してから発行した時計。従って最新だけで十分。
  changedSince(span: KeySpan, readTs: HlcBytes): boolean {
    this.assertReadable(readTs);
    return !!this.db.exec(
      "SELECT 1 FROM latest WHERE key>=? AND key<? AND commit_ts>? LIMIT 1",
      span.startKey,
      span.endKey,
      readTs,
    ).length;
  }

  /**
   * span の中で (readTs, maxReadTs] に確定した版のうち、最も新しいものの時刻。墓標も版に数える。なければ null。
   * 最新版が窓より後でも、その下の旧版が窓の中にあり得るので undo も調べる (Q2 の条件 2)。undo を引くのは、
   * 最新版が窓より後で、かつ窓の上端までに生まれていたキーだけ。
   */
  uncertaintyConflict(span: KeySpan, readTs: HlcBytes, maxReadTs: HlcBytes): HlcBytes | null {
    this.assertReadable(readTs);
    const { startKey, endKey } = span;
    const newest = (sql: string, ...bindings: SqlBinding[]) => this.db.exec(sql, ...bindings)[0]?.t as HlcBytes | null;
    let found = newest(
      "SELECT max(commit_ts) AS t FROM latest WHERE key>=? AND key<? AND commit_ts>? AND commit_ts<=?",
      startKey, endKey, readTs, maxReadTs,
    );
    if (this.faults.windowLatestOnly) return found;
    const buried = "SELECT 1 FROM latest WHERE key>=? AND key<? AND commit_ts>? AND born_ts<=? LIMIT 1";
    if (!this.db.exec(buried, startKey, endKey, maxReadTs, maxReadTs).length) return found;
    for (let g = this.active, first = this.oldest; g >= first; g--) {
      const old = newest(
        `SELECT max(u.commit_ts) AS t FROM latest l JOIN undo_${g} u ON u.key=l.key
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
      let count = limit - entries.length;
      if (maxBytes !== Infinity) {
        // 大きなバッチを読む前に、載る件数を大きさだけで決める。
        const sizes = this.db.exec(`SELECT length(batch) AS size FROM wal_${g} WHERE seq>? ORDER BY seq LIMIT ?`, after, count);
        count = 0;
        for (const { size } of sizes) {
          if ((full = bytes > 0 && bytes + (size as number) > maxBytes)) break;
          bytes += size as number;
          count++;
        }
        if (!count) continue;
      }
      const rows = this.db.exec(`SELECT * FROM wal_${g} WHERE seq>? ORDER BY seq LIMIT ?`, after, count);
      for (const row of rows) {
        const commitTs = row.commit_ts as HlcBytes;
        if (this.faults.flushByC && high && compareHlc(commitTs, high) <= 0) continue;
        entries.push({
          seq: row.seq as number,
          commitTs,
          batch: row.batch as Uint8Array,
          ...(row.tx_id === null ? {} : { txId: row.tx_id as string }),
        });
        high = commitTs;
      }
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
      const until = this.db.exec(`SELECT max(until_ts) AS t FROM undo_${g}`)[0]!.t as HlcBytes | null;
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

    if (from?.in !== "undo") {
      for (let at = from?.from ?? NO_KEY; ; ) {
        const { rows, full } = take("latest WHERE key>=? ORDER BY key", at);
        for (const r of rows) page.latest.push({ ...version(r), bornTs: r.born_ts as HlcBytes });
        if (rows.length) at = nextKeyAfter(rows.at(-1)!.key as Uint8Array);
        if (full) return { ...page, next: { in: "latest", from: at } };
        if (!rows.length) break;
      }
    }
    if (this.faults.noHistorySst) return page;
    const lowWater = this.lowWater;
    const start: StoreCursor = { in: "undo", gen: this.oldest, end: this.active, key: NO_KEY, commitTs: hlcZero };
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
      if (full) return { ...page, next: at };
      if (!last) at = { ...start, gen: at.gen + 1, end: at.end };
    }
    return page;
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
      for (const r of step.latest) if (inSpan(clipSpan, r.key)) this.putLatest(r);
      // 親も Split の子なら、水和と再生で重なった同じ旧版を 2 つの世代に持つことがある。
      const g = this.active;
      for (const r of step.undo)
        if (inSpan(clipSpan, r.key))
          this.db.exec(
            `INSERT OR IGNORE INTO undo_${g} VALUES(?,?,?,?,?)`,
            r.key,
            r.commitTs,
            r.untilTs,
            r.value === null ? 1 : 0,
            r.value,
          );
      this.setMeta("hydrated_from", step.snapshotId);
      this.setMeta("hydrated_pages", step.index + 1);
      if (!step.last) return true;
      for (const k of ["seq", "flushed_seq", "base_seq"]) this.setMeta(k, step.seq);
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

  private unflushed(columns: string): SqlRow[] {
    const rows: SqlRow[] = [];
    for (let g = this.oldest, end = this.active; g <= end; g++)
      rows.push(...this.db.exec(`SELECT ${columns} FROM wal_${g} WHERE seq>? ORDER BY seq`, this.flushedSeq));
    return rows;
  }
  /** WAL がまだ R2 に届いていない取引。結果を捨てると、どこにも記録が残らない。 */
  unflushedTxIds(): Set<string> {
    return new Set(this.unflushed("tx_id").map((r) => r.tx_id as string));
  }

  /**
   * 長命な Region の墓標を 1 回につき最大 limit 件まで回収する。対象は lowWater 以前の削除だけ。それより前の時刻の
   * 読取は墓標を起点に旧版を探し、検証と Q4 の backfill は墓標を見て削除を知るので、この条件は省けない (Q1)。
   * lowWater は別キーの上書きでも進むので、隠していた旧版が後の世代の undo に残ることはある。再挿入後の born_ts が
   * それを除く。WAL が R2 に届いていない削除と、backfill (Q4) と走査 (Q6) の固定以降の墓標も残す。
   */
  gcTombstones(limit = 1024): number {
    return this.transact(() => {
      const pending = new Set<string>();
      for (const { batch } of this.unflushed("batch"))
        for (const op of decodeBatch(batch as Uint8Array)) if (op.kind === "delete") pending.add(bytesToHex(op.key));
      const dead = this.db.exec(
        "SELECT key FROM latest WHERE deleted=1 AND commit_ts<=? AND commit_ts<? ORDER BY commit_ts LIMIT ?",
        this.faults.gcTombstoneEarly ? hlcMax : this.lowWater,
        this.oldestPin() ?? hlcMax,
        limit + pending.size,
      );
      let removed = 0;
      for (const { key } of dead) {
        if (removed === limit) break;
        if (pending.has(bytesToHex(key as Uint8Array))) continue;
        this.db.exec("DELETE FROM latest WHERE key=?", key!);
        removed++;
      }
      return removed;
    });
  }

  private dropGeneration(g: number) {
    this.db.exec(`DROP TABLE undo_${g}`);
    this.db.exec(`DROP TABLE wal_${g}`);
  }

  retireInTransaction() {
    const end = this.active;
    for (let g = this.oldest; g <= end; g++) this.dropGeneration(g);
    for (const table of ["latest", "ssts", "snapshot_pins"]) this.db.exec("DROP TABLE " + table);
    this.db.exec("DELETE FROM meta_state");
    this.cache.clear();
    this.setMeta("lifecycle", "retired");
  }
}
