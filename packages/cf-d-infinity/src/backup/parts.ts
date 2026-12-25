// バックアップの部品を写す 1 回の実行と、復元先の Region へ入れる 1 回の実行 (I8、Q12)。どちらも MppExecutor の上で走る。
//
// 状態を持たない。1 回の実行は、R2 への要求の数と書いた量の上限まで進んで、続きの位置を返す。進行役は、その位置から次の
// 実行を頼む。1 つの Worker や DO が 1 回の呼び出しで出せる外向き要求の数が、データベースの大きさの上限にならない。
//
// 写す実行が守ること (exactCut・completeOnly)。
// - 行は、時刻を固定した Region の R2 のスナップショットからだけ読む (Q6 の captureSnapshot・readR2Snapshot)。固定は T より
//   前の予約の決着を待つので、読んだ行は、後からいつ読んでも同じ T の表である。
// - 返す部品は、頼まれた区間の先頭から続きの位置までを、隙間も重なりもなく覆う。途中で Region が分割されても、読みかけの
//   行を捨て、最後に置いた部品の終わりから、新しい経路で読み直す。
// - 部品を置いた後にだけ、その部品を結果に載せる。

import { bytesToHex, compareBytes } from "../codec/key";
import type { KeySpan, KvEntry, RegionDescriptor } from "../contracts/phase1";
import { ConflictError, RetryableSplitError, SqlError } from "../errors";
import type { HlcBytes } from "../hlc";
import {
  captureSnapshot,
  readR2Snapshot,
  SnapshotOverlayError,
  type SnapshotAt,
  type SnapshotEntries,
  type SnapshotOptions,
  type SnapshotServices,
} from "../mpp/r2-snapshot";
import type { BackupBucket, R2BucketBackend } from "../r2/r2-backend";
import { decodeSstPage, encodeSstPage, MissingR2ObjectError } from "../r2/wal-sst";
import { sleep } from "../runtime";
import type { LatestRow } from "../storage/mvcc-store";
import { assertReroutable, rerouteDelayMs } from "../txn/fan-out";
import { deliver } from "../txn/txdo";
import { keyAccepts, partKey, sha256Hex, type BackupFaults, type BackupFilter, type BackupPart, type Digest } from "./format";

export interface BackupPartServices extends SnapshotServices {
  /** バックアップの置き場 (接頭辞の外)。 */
  readonly backups: BackupBucket;
  readonly backupFaults?: BackupFaults;
  /** 省けば Web Crypto の SHA-256。 */
  readonly digest?: Digest;
}

/** 部品 1 つに載せる行の大きさの目安。復元は部品 1 つを 1 回の RPC で Region へ運ぶ。 */
export const DEFAULT_PART_BYTES = 4 << 20;
/** 1 回の実行が R2 に出す要求の数の目安。Workers の 1 回の呼び出しの上限 (1,000) の内側に、Region への RPC の分を残す。 */
export const DEFAULT_TASK_R2_OPS = 600;
/** 1 回の実行が書く量の目安。 */
export const DEFAULT_TASK_BYTES = 256 << 20;
/** 行 1 つにつき、キーと値の他に数える大きさ (.sst のページの形と同じ)。 */
const ROW_OVERHEAD = 24;
/** 同じ時刻で固定を取り直す回数の上限。 */
const MAX_SNAPSHOT_ATTEMPTS = 8;

export interface BackupExportTask {
  readonly backupId: string;
  readonly attempt: string;
  readonly at: SnapshotAt;
  /** 写す区間。この実行が進めるのは先頭からの一部でよい。 */
  readonly span: KeySpan;
  readonly filter: BackupFilter;
  readonly partBytes?: number;
  readonly maxR2Ops?: number;
  readonly maxBytes?: number;
}
export interface BackupExportResult {
  /** span の先頭から next (null なら span の終わり) までを、キー順に、隙間も重なりもなく覆う。 */
  readonly parts: readonly BackupPart[];
  readonly next: Uint8Array | null;
}

/** R2 への要求を数える。 */
function counting<B extends R2BucketBackend>(r2: B, count: { ops: number }): B {
  return new Proxy(r2, {
    get(target, prop, receiver) {
      const value = Reflect.get(target, prop, receiver) as unknown;
      if (typeof value !== "function") return value;
      return (...args: unknown[]) => {
        count.ops++;
        return (value as (...a: unknown[]) => unknown).apply(target, args);
      };
    },
  });
}

/** キー順の塊の列を、1 行ずつ先読みできる形にする。行ごとに await しない。 */
class Rows {
  private buf: readonly KvEntry[] = [];
  private at = 0;
  private done = false;
  constructor(private readonly source: AsyncIterator<SnapshotEntries>) {}
  async fill() {
    while (!this.done && this.at >= this.buf.length) {
      const next = await this.source.next();
      if (next.done) this.done = true;
      else {
        this.buf = next.value.entries;
        this.at = 0;
      }
    }
  }
  peek(): KvEntry | undefined {
    return this.buf[this.at];
  }
  take(): KvEntry {
    return this.buf[this.at++]!;
  }
  async close() {
    this.done = true;
    await this.source.return?.(undefined);
  }
}

export async function exportBackupRange(services: BackupPartServices, task: BackupExportTask, options: SnapshotOptions = {}): Promise<BackupExportResult> {
  const { runtime, cache, backupFaults: faults = {}, digest = sha256Hex } = services;
  const { backupId, attempt, at, span, partBytes = DEFAULT_PART_BYTES, maxR2Ops = DEFAULT_TASK_R2_OPS, maxBytes = DEFAULT_TASK_BYTES } = task;
  const count = { ops: 0 };
  const r2 = counting(services.r2, count);
  const backups = counting(services.backups, count);
  const scoped: SnapshotServices = { ...services, r2 };
  const accepts = keyAccepts(task.filter);
  const run = runtime.uuid();
  const pinTs: HlcBytes = at.pinTs;
  const parts: BackupPart[] = [];
  let written = 0;
  // 最後に置いた部品の終わり。ここより前は、もう読み直さない。
  let pos = span.startKey;
  let latest: LatestRow[] = [];
  let overflow: LatestRow[] = [];
  let bytes = 0;
  const flush = async (end: Uint8Array) => {
    const entry = { start: bytesToHex(pos), end: bytesToHex(end) };
    if (!latest.length && !overflow.length) parts.push({ ...entry, key: null, rows: 0, bytes: 0, sha256: null });
    else {
      const object = encodeSstPage({ latest, ...(overflow.length ? { overflowLatest: overflow } : {}), undo: [], outcomes: [] });
      const key = partKey(backupId, attempt, run, parts.length, pos, faults);
      const put = deliver(() => backups.put(key, object));
      if (faults.manifestBeforeParts) put.catch(() => {});
      else await put;
      parts.push({ ...entry, key, rows: latest.length + overflow.length, bytes: object.length, sha256: await digest(object) });
      written += object.length;
    }
    pos = end;
    latest = [];
    overflow = [];
    bytes = 0;
  };
  const spent = () => count.ops >= maxR2Ops || written >= maxBytes;

  let routes = await cache.routes.get();
  let repin = false;
  for (let reroutes = 0, misses = 0; compareBytes(pos, span.endKey) < 0; ) {
    const region = routes.find((r) => compareBytes(r.span.startKey, pos) <= 0 && compareBytes(pos, r.span.endKey) < 0);
    if (!region) throw new ConflictError("the routes do not cover the key space");
    const end = compareBytes(region.span.endKey, span.endKey) < 0 ? region.span.endKey : span.endKey;
    // 読みかけの行は、ここへ戻るたびに捨てる。pos から読み直すので、同じ行を 2 度載せない。
    latest = [];
    overflow = [];
    bytes = 0;
    try {
      const stopped = await exportRegion(scoped, region, { startKey: pos, endKey: end }, at, accepts, options, repin, async (row, isOverflow) => {
        if (bytes >= partBytes) {
          await flush(row.key);
          if (spent()) return false;
        }
        (isOverflow ? overflow : latest).push({ key: row.key, commitTs: pinTs, bornTs: pinTs, value: row.value });
        bytes += row.key.length + row.value.length + ROW_OVERHEAD;
        return true;
      });
      if (stopped) return { parts, next: pos };
      // Region の終わりで切る。部品の境目が Region の境目に揃う。
      await flush(end);
      if (spent() && compareBytes(pos, span.endKey) < 0) return { parts, next: pos };
    } catch (e) {
      if (e instanceof SnapshotOverlayError && !repin) {
        // 重ねる版が多すぎる。新しい .sst から固定を取り直す。
        repin = true;
      } else if (e instanceof MissingR2ObjectError) {
        // 読んでいた .sst か WAL が回収された。固定が生きていれば、取り直した写しから読める。
        if (++misses >= MAX_SNAPSHOT_ATTEMPTS) throw new ConflictError("the snapshot expires faster than it can be read");
        await sleep(runtime, misses);
      } else {
        assertReroutable(e, reroutes);
        const fresh = await cache.routes.renew(routes);
        if (e instanceof RetryableSplitError || fresh === routes || fresh.some((r) => r.regionId === region.regionId))
          await sleep(runtime, rerouteDelayMs(e, reroutes, runtime));
        routes = fresh;
        reroutes++;
      }
    }
  }
  return { parts, next: null };
}

/** 1 つの Region の区間を、行とチャンクをキー順に混ぜて読む。emit が false を返したら止めて true を返す。 */
async function exportRegion(
  services: SnapshotServices,
  region: RegionDescriptor,
  span: KeySpan,
  at: SnapshotAt,
  accepts: (key: Uint8Array) => boolean,
  options: SnapshotOptions,
  repin: boolean,
  emit: (row: KvEntry, overflow: boolean) => Promise<boolean>,
): Promise<boolean> {
  const { r2 } = services;
  const snapshot = await captureSnapshot(services, region, at, [span], options, repin);
  const scan = { spans: [span], accepts, maxOverlayBytes: options.maxOverlayBytes };
  const main = new Rows(readR2Snapshot(r2, snapshot, scan)[Symbol.asyncIterator]());
  const chunks = new Rows(readR2Snapshot(r2, snapshot, { ...scan, overflow: true })[Symbol.asyncIterator]());
  try {
    for (;;) {
      await main.fill();
      await chunks.fill();
      const a = main.peek();
      const b = chunks.peek();
      if (!a && !b) return false;
      const fromChunks = !a || (!!b && compareBytes(b.key, a.key) < 0);
      if (!(await emit(fromChunks ? chunks.take() : main.take(), fromChunks))) return true;
    }
  } finally {
    await main.close().catch(() => {});
    await chunks.close().catch(() => {});
  }
}

// ---- 復元 ----

export interface RestoreHydrateTask {
  readonly backupId: string;
  readonly pinTs: HlcBytes;
  readonly region: RegionDescriptor;
  /** この Region に入れる部品の一部 (オブジェクトのあるものだけ、キー順)。最初の要素が Region の first 番目のページになる。 */
  readonly parts: readonly BackupPart[];
  readonly first: number;
  /** この Region に入れるページの総数。0 なら、空のページを 1 つ入れて終える。 */
  readonly total: number;
}
/** 水和の書き出しの名前。復元は 1 つのバックアップからしか行わないので、Region ごとに 1 つに決まる。 */
export const restoreSnapshotId = (backupId: string) => `restore-${backupId}`;

/**
 * 部品を R2 から読み、SHA-256 と行数を確かめてから、Region の区間に掛かる行だけを水和のページとして入れる。入れ終えた
 * ページの数を返す。同じページを 2 度送っても、Region は 2 度目を無視する (Q3 の水和と同じ)。無い部品と合わない部品は
 * 失敗にする。空とみなして進めると、消されている途中のバックアップから一部だけの表ができる (restoreAtomic)。
 */
export async function hydrateRestoredRegion(services: BackupPartServices, task: RestoreHydrateTask): Promise<number> {
  const { rpc, backups, backupFaults: faults = {}, digest = sha256Hex } = services;
  const { region, pinTs, total, first } = task;
  const step = { snapshotId: restoreSnapshotId(task.backupId), seq: 0, through: 0, lowWater: pinTs };
  const inRegion = (r: LatestRow) => compareBytes(region.span.startKey, r.key) <= 0 && compareBytes(r.key, region.span.endKey) < 0;
  if (!total) {
    await rpc(region.regionId, "installSnapshotPage", { ...step, index: 0, last: true, latest: [], undo: [], outcomes: [] });
    return 1;
  }
  let done = first;
  for (const part of task.parts) {
    const object = await deliver(() => backups.get(part.key!));
    let rows: { latest: LatestRow[]; overflowLatest?: LatestRow[] } = { latest: [] };
    if (object) {
      const bytes = new Uint8Array(await object.arrayBuffer());
      if ((await digest(bytes)) !== part.sha256) throw new SqlError(`backup part ${part.key} does not match its manifest`, "SQLITE_CORRUPT");
      rows = decodeSstPage(bytes);
      if (rows.latest.length + (rows.overflowLatest?.length ?? 0) !== part.rows)
        throw new SqlError(`backup part ${part.key} does not hold the rows its manifest names`, "SQLITE_CORRUPT");
    } else if (!faults.restoreSkipsMissingPart) throw new SqlError(`backup part ${part.key} is missing; the backup was deleted`, "SQLITE_CORRUPT");
    const overflowLatest = (rows.overflowLatest ?? []).filter(inRegion);
    await rpc(region.regionId, "installSnapshotPage", {
      ...step,
      index: done,
      last: done === total - 1,
      latest: rows.latest.filter(inRegion),
      ...(overflowLatest.length ? { overflowLatest } : {}),
      undo: [],
      outcomes: [],
    });
    done++;
  }
  return done;
}
