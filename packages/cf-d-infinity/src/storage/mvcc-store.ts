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
  /** Q3: .sst に旧版を含めず、最新版だけを子へ渡す。 */
  noHistorySst?: boolean;
}
export interface StorageOptions {
  genMaxBatches?: number;
  faults?: StorageFaults;
}
export interface WalEntry {
  seq: number;
  commitTs: HlcBytes;
  batch: Uint8Array;
  /** このバッチを確定した取引。Split の子は再送への応答を再生時にここから引き継ぐ。 */
  txId?: string;
}
export interface LatestRow {
  key: Uint8Array;
  commitTs: HlcBytes;
  /** null は墓標。子が直近の削除を changedSince で検出できるよう落とさない。 */
  value: Uint8Array | null;
}
export interface UndoRow extends LatestRow {
  untilTs: HlcBytes;
}
/** seq までを適用し終えた一時点の全状態。latest と undo はキー順 (undo は同一キー内で版の時刻順)。 */
export interface StoreSnapshot {
  seq: number;
  lowWater: HlcBytes;
  latest: LatestRow[];
  undo: UndoRow[];
}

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
  return [...new Map(ops.map((op) => [op.key.join(","), op])).values()];
}

export class MvccStore implements SyncMvccReadable {
  private readonly genMax: number;
  private readonly faults: StorageFaults;
  // meta_state の写し。書込は必ず setMeta を通し、撤回時は transact が丸ごと捨てて読み直す。
  private readonly cache = new Map<string, SqlBinding>();

  constructor(
    private readonly db: SqliteKvBackend,
    options: StorageOptions = {},
  ) {
    this.genMax = options.genMaxBatches ?? 1024;
    this.faults = options.faults ?? {};
    if (!Number.isSafeInteger(this.genMax) || this.genMax < 1) throw RangeError("genMaxBatches");
    this.transact(() => {
      db.exec("CREATE TABLE IF NOT EXISTS meta_state(k TEXT PRIMARY KEY, v BLOB)");
      this.reload();
      if (this.meta("lifecycle") === "retired") return;
      db.exec(
        "CREATE TABLE IF NOT EXISTS latest(key BLOB PRIMARY KEY, commit_ts BLOB NOT NULL, deleted INTEGER NOT NULL, value BLOB)",
      );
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
  installInTransaction(commitTs: HlcBytes, ops: readonly WriteOp[], txId?: string): number {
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
    this.db.exec(`INSERT INTO wal_${g} VALUES(?,?,?,?)`, seq, commitTs, encoded, txId ?? null);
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
        `SELECT value,until_ts FROM undo_${g} WHERE key=? AND commit_ts<=? ${skip ? "AND deleted=0" : ""} ORDER BY commit_ts DESC LIMIT 1`,
        row.key!,
        ts,
      )[0];
      // 回収済みの墓標を挟んで再挿入されたキーでは、ts の前に終わった版だけが残り得る。
      if (old) return skip || compareHlc(old.until_ts as HlcBytes, ts) > 0 ? (old.value as Uint8Array | null) : null;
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

  gcOldestGeneration(retentionTs: HlcBytes, minActiveReadPin: HlcBytes | null): boolean {
    return this.transact(() => {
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

  // .sst の元になる一時点の全状態。lowWater 以上の時刻から見える旧版だけを残す。
  exportSnapshot(): StoreSnapshot {
    const lowWater = this.lowWater;
    const row = (r: SqlRow): LatestRow => ({
      key: r.key as Uint8Array,
      commitTs: r.commit_ts as HlcBytes,
      value: r.value as Uint8Array | null,
    });
    const undo: UndoRow[] = [];
    if (!this.faults.noHistorySst) {
      for (let g = this.oldest, end = this.active; g <= end; g++)
        for (const r of this.db.exec(`SELECT * FROM undo_${g} WHERE until_ts>?`, lowWater))
          undo.push({ ...row(r), untilTs: r.until_ts as HlcBytes });
      undo.sort((a, b) => compareBytes(a.key, b.key) || compareHlc(a.commitTs, b.commitTs));
    }
    return { seq: this.seq, lowWater, latest: this.db.exec("SELECT * FROM latest ORDER BY key").map(row), undo };
  }

  // 子の初期状態。版の時刻と墓標を親のまま残し、以後の WAL だけを子の seq 列として R2 へ流す。
  // 同じ .sst の再送は無視する。途中まで再生した子を巻き戻さないため、空の子以外には入れない。
  installHydratedSnapshot(snapshot: StoreSnapshot, clipSpan: KeySpan): boolean {
    return this.transact(() => {
      if (this.meta("base_seq") !== undefined) {
        if ((this.meta("base_seq") as number) > snapshot.seq) throw Error("snapshot older than the hydrated base");
        return false;
      }
      if (this.seq !== 0) throw Error("hydration target is not empty");
      for (const r of snapshot.latest)
        if (inSpan(clipSpan, r.key))
          this.db.exec("INSERT INTO latest VALUES(?,?,?,?)", r.key, r.commitTs, r.value === null ? 1 : 0, r.value);
      const g = this.active;
      for (const r of snapshot.undo)
        if (inSpan(clipSpan, r.key))
          this.db.exec(
            `INSERT INTO undo_${g} VALUES(?,?,?,?,?)`,
            r.key,
            r.commitTs,
            r.untilTs,
            r.value === null ? 1 : 0,
            r.value,
          );
      for (const k of ["seq", "flushed_seq", "base_seq"]) this.setMeta(k, snapshot.seq);
      this.setMeta("gen_start", snapshot.seq + 1);
      this.setMeta("low_water_ts", snapshot.lowWater);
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
      this.installInTransaction(commitTs, ops.filter((op) => inSpan(clipSpan, op.key)), txId);
      return true;
    });
  }

  // 長命な Region の墓標を回収する。lowWater 以上の読取と検証から見て「行がない」と同じになったものだけが対象。
  // sstSeq より後に書かれた墓標は残す。その適用はまだ .sst に反映されていない。
  gcObsoleteTombstones(sstSeq: number, lowWater: HlcBytes): number {
    return this.transact(() => {
      const limit = compareHlc(lowWater, this.lowWater) < 0 ? lowWater : this.lowWater;
      const recent = new Set<string>();
      let next = sstSeq + 1;
      for (let g = this.oldest, end = this.active; g <= end; g++)
        for (const row of this.db.exec(`SELECT seq,batch FROM wal_${g} WHERE seq>? ORDER BY seq`, sstSeq)) {
          if (row.seq !== next++) return 0;
          for (const op of decodeBatch(row.batch as Uint8Array)) recent.add(op.key.join(","));
        }
      // 世代と共に落ちた WAL があれば、.sst 以後の墓標を区別できない。
      if (next !== this.seq + 1) return 0;
      let removed = 0;
      for (const { key } of this.db.exec("SELECT key FROM latest WHERE deleted=1 AND commit_ts<=?", limit)) {
        if (recent.has((key as Uint8Array).join(","))) continue;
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
    this.db.exec("DROP TABLE latest");
    this.db.exec("DELETE FROM meta_state");
    this.cache.clear();
    this.setMeta("lifecycle", "retired");
  }
}
