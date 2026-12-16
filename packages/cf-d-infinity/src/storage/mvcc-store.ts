import { compareBytes, nextKeyAfter } from "../codec/key";
import { decodeRow, encodeRow } from "../codec/row";
import type { KeySpan, SyncKvCursor, SyncMvccReadable, WriteOp } from "../contracts/phase1";
import { ResourceLimitError, SnapshotTooOldError } from "../errors";
import { compareHlc, hlcZero, type HlcBytes } from "../hlc";
import { MAX_SQLITE_VALUE_BYTES, type SqlBinding, type SqliteKvBackend, type SqlRow } from "./backend";

export interface StorageFaults {
  flushByC?: boolean;
  gcEarly?: boolean;
  ignoreTombstone?: boolean;
}
export interface StorageOptions {
  genMaxBatches?: number;
  faults?: StorageFaults;
}
export interface WalEntry {
  seq: number;
  commitTs: HlcBytes;
  batch: Uint8Array;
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
  return [...new Map(ops.map((op) => [op.key.join(","), op])).values()];
}

export class MvccStore implements SyncMvccReadable {
  private readonly genMax: number;
  private readonly faults: StorageFaults;

  constructor(
    private readonly db: SqliteKvBackend,
    options: StorageOptions = {},
  ) {
    this.genMax = options.genMaxBatches ?? 1024;
    this.faults = options.faults ?? {};
    if (!Number.isSafeInteger(this.genMax) || this.genMax < 1) throw RangeError("genMaxBatches");
    db.transactionSync(() => {
      db.exec("CREATE TABLE IF NOT EXISTS meta_state(k TEXT PRIMARY KEY, v BLOB)");
      if (this.meta("retired")) return;
      db.exec(
        "CREATE TABLE IF NOT EXISTS latest(key BLOB PRIMARY KEY, commit_ts BLOB NOT NULL, deleted INTEGER NOT NULL, value BLOB)",
      );
      if (this.meta("seq") === undefined) {
        for (const k of ["seq", "flushed_seq", "dropped_gen", "hlc_ceiling_ms", "retired"]) this.setMeta(k, 0);
        this.setMeta("low_water_ts", hlcZero);
        this.createGeneration(1);
      }
    });
  }

  meta(k: string): SqlBinding | undefined {
    return this.db.exec("SELECT v FROM meta_state WHERE k=?", k)[0]?.v;
  }
  setMeta(k: string, v: SqlBinding) {
    this.db.exec("INSERT OR REPLACE INTO meta_state VALUES(?,?)", k, v);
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
    this.db.exec(`CREATE TABLE wal_${g}(seq INTEGER PRIMARY KEY, commit_ts BLOB NOT NULL, batch BLOB NOT NULL)`);
    this.setMeta("active_gen", g);
    this.setMeta("gen_start", this.seq + 1);
  }

  applyCommitBatch(commitTs: HlcBytes, ops: readonly WriteOp[]): number {
    return this.db.transactionSync(() => this.installInTransaction(commitTs, ops));
  }

  // Region の確定記録と同じトランザクションに含める。世代は満杯になった時点で閉じる。
  installInTransaction(commitTs: HlcBytes, ops: readonly WriteOp[]): number {
    if (commitTs.length !== 8) throw RangeError("invalid commit timestamp");
    const seq = this.seq + 1,
      g = this.active;
    if (!Number.isSafeInteger(seq)) throw RangeError("seq overflow");
    const batch = lastWrites(ops);
    const encoded = encodeBatch(batch);
    for (const op of batch) {
      const prev = this.db.exec("SELECT commit_ts FROM latest WHERE key=?", op.key)[0];
      if (prev) {
        if (compareHlc(prev.commit_ts as HlcBytes, commitTs) >= 0) throw Error("non-monotone commit on key");
        this.db.exec(
          `INSERT INTO undo_${g} SELECT key,commit_ts,?,deleted,value FROM latest WHERE key=?`,
          commitTs,
          op.key,
        );
      }
      this.db.exec(
        "INSERT OR REPLACE INTO latest VALUES(?,?,?,?)",
        op.key,
        commitTs,
        op.kind === "delete" ? 1 : 0,
        op.kind === "put" ? op.value : null,
      );
    }
    this.db.exec(`INSERT INTO wal_${g} VALUES(?,?,?)`, seq, commitTs, encoded);
    this.setMeta("seq", seq);
    if (seq - this.number("gen_start") + 1 >= this.genMax) this.createGeneration(g + 1);
    return seq;
  }

  assertReadable(ts: HlcBytes) {
    if (compareHlc(ts, this.lowWater) < 0) throw new SnapshotTooOldError("below region low water");
  }

  // 同じキーの上書き順は c 順なので、新しい世代から降りて最初の候補が勝つ。
  // 墓標も latest に残すため、過去に存在したキーは必ず latest から辿れる。
  private visible(row: SqlRow, ts: HlcBytes): Uint8Array | null {
    const skip = this.faults.ignoreTombstone;
    if (compareHlc(row.commit_ts as HlcBytes, ts) <= 0 && !(skip && row.deleted))
      return row.value as Uint8Array | null;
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
    return {
      next: () => {
        while (!closed) {
          if (i === page.length) {
            page = this.db.exec(
              `SELECT * FROM latest WHERE key>=? AND key<? ORDER BY key ${reverse ? "DESC" : "ASC"} LIMIT 128`,
              startKey,
              endKey,
            );
            if (!page.length) break;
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

  readUnflushedWal(afterSeq: number, limit: number): WalEntry[] {
    const entries: WalEntry[] = [];
    let high = this.meta("high_c") as HlcBytes | undefined;
    const end = this.active,
      after = Math.max(afterSeq, this.flushedSeq);
    for (let g = this.oldest; g <= end && entries.length < limit; g++) {
      const rows = this.db.exec(
        `SELECT * FROM wal_${g} WHERE seq>? ORDER BY seq LIMIT ?`,
        after,
        limit - entries.length,
      );
      for (const row of rows) {
        const commitTs = row.commit_ts as HlcBytes;
        if (this.faults.flushByC && high && compareHlc(commitTs, high) <= 0) continue;
        entries.push({ seq: row.seq as number, commitTs, batch: row.batch as Uint8Array });
        high = commitTs;
      }
    }
    return entries;
  }

  markWalFlushed(seq: number) {
    this.db.transactionSync(() => {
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

  gcOldestGeneration(retentionTs: HlcBytes, minActiveReadPin: HlcBytes | null): boolean {
    return this.db.transactionSync(() => {
      const g = this.oldest;
      if (g === this.active || this.db.exec(`SELECT 1 FROM wal_${g} WHERE seq>? LIMIT 1`, this.flushedSeq).length)
        return false;
      const until = this.db.exec(`SELECT max(until_ts) AS t FROM undo_${g}`)[0]!.t as HlcBytes | null;
      const low = this.lowWater;
      const floor = until && compareBytes(until, low) > 0 ? until : low;
      if (compareHlc(floor, retentionTs) > 0) return false;
      const pinned = minActiveReadPin && compareHlc(floor, minActiveReadPin) > 0;
      if (pinned && !this.faults.gcEarly) return false;
      this.dropGeneration(g);
      this.setMeta("dropped_gen", g);
      if (!pinned) this.setMeta("low_water_ts", floor);
      return true;
    });
  }

  private dropGeneration(g: number) {
    this.db.exec(`DROP TABLE undo_${g}`);
    this.db.exec(`DROP TABLE wal_${g}`);
  }

  retireInTransaction() {
    const end = this.active;
    for (let g = this.oldest; g <= end; g++) this.dropGeneration(g);
    this.db.exec("DROP TABLE latest");
    this.db.exec("DELETE FROM meta_state");
    this.setMeta("retired", 1);
  }
}
