// R2 の .sst と WAL、写し取った DO の WAL の末尾から、ある時刻 pinTs の表を組み立てる (I7、Q6)。
//
// Region に尋ねるのは固定を取る 1 回だけで、大量の読取は全て R2 に向かう。固定の手順と、何をいつまで残すかは
// region/region-kernel.ts の acquireSnapshotPin と r2Retention が持つ。ここが守るのは次の 3 つ。
//
// - snapshotEquivalence: 墓標を含む全ての版から pinTs 以下の最新版を選び、その後で削除を除く。
// - noSeqGap: .sst の次の seq から tailSeq まで、WAL を 1 つも飛ばさずに重ねる。欠けていれば読まずに失敗する。
// - 1 つの区間の行は、ちょうど 1 つの Region の 1 つの固定から読む。途中で失敗した読取の行は 1 行も使わない。
//
// Region 1 つ分の表はメモリに載らないことがある。pinTs で要る旧版と WAL だけを先に集め、最新版のページをキー順に流しながら
// 重ねる。1 ページ分ずつ SyncMvccReadable として渡すので、Region の中と同じ Coprocessor がそのまま動く。

import { bytesToHex, compareBytes, isOverflowKey, nextKeyAfter } from "../codec/key";
import type { KeySpan, KvEntry, RegionDescriptor, SyncMvccReadable } from "../contracts/phase1";
import { ConflictError, ResourceLimitError, RetryableSplitError } from "../errors";
import { compareHlc, type HlcBytes } from "../hlc";
import type { MetaRpc } from "../meta/meta-kernel";
import type { R2BucketBackend } from "../r2/r2-backend";
import { buildRegionSst, decodeSstIndex, flushRegionWalToR2, pageOverlaps, readSstPage, readWalSegment, walSegments } from "../r2/wal-sst";
import type { CapturedSnapshot, RegionRpc, SnapshotPinRequest } from "../region/region-kernel";
import { sleep, type Runtime } from "../runtime";
import { decodeBatch, inSpan, type LatestRow } from "../storage/mvcc-store";
import { assertReroutable, clip, drainPool, pushToResolve, rerouteDelayMs } from "../txn/fan-out";
import type { TxRpc } from "../txn/txdo";
import type { WorkerCache } from "../txn/worker-cache";
import type { MppFaults } from "./exchange";

export interface SnapshotServices {
  readonly runtime: Runtime;
  readonly rpc: RegionRpc;
  readonly meta: MetaRpc;
  readonly tx: TxRpc;
  readonly r2: R2BucketBackend;
  readonly cache: WorkerCache;
}
/** 固定を取るだけの側が要るもの。R2 は読まない。 */
export type PinServices = Omit<SnapshotServices, "r2">;
export interface SnapshotOptions {
  /** 固定の期限。問い合わせが続く間は延ばし続けるので、消えた問い合わせが版と R2 のオブジェクトを残す時間になる。 */
  readonly pinTtlMs?: number;
  /** 固定の応答に載せる WAL の末尾の上限。DO RPC の上限 32 MiB に、1 件 2.2 MB の WAL を足しても届かない大きさにする。 */
  readonly maxTailBytes?: number;
  /** .sst の後に重ねる確定がこの件数を超えたら、.sst を作り直す。R2 では多くの確定を 1 つのオブジェクトにまとめてある。 */
  readonly maxWalEntries?: number;
  /** 1 つの Region の走査が、行に重ねる版のために持つメモリの上限。超えたら .sst を作り直して重ねる分を減らす。 */
  readonly maxOverlayBytes?: number;
  readonly sstPageBytes?: number;
  /** pinTs より前の未決定の書込を待つ時間。予約の期限より長ければ、必ずどちらかに決まる。 */
  readonly intentWaitMs?: number;
}
export const DEFAULT_PIN_TTL_MS = 10 * 60_000;
const DEFAULT_MAX_TAIL_BYTES = 8 * 1024 * 1024;
const DEFAULT_MAX_WAL_ENTRIES = 4096;
const DEFAULT_INTENT_WAIT_MS = 60_000;
/** 他の実行器が作っている .sst の完成を確かめる間隔。 */
const BUILD_POLL_MS = 20;
const DEFAULT_MAX_OVERLAY_BYTES = 32 * 1024 * 1024;
/** 重ねる版 1 つにつき、キーと値の他に数える大きさ。 */
const VERSION_OVERHEAD = 128;
/** 先読みする R2 オブジェクトの数。実行器の外向き接続は 6 本までなので、QueryDO と Region の分を残す。 */
const READ_AHEAD = 4;

// ---- 区間を、今それを持つ Region に割り当てる ----

export interface RegionPart<T> {
  readonly region: RegionDescriptor;
  readonly spans: readonly KeySpan[];
  readonly value: T;
}
/**
 * spans を Region ごとに分けて work に渡し、結果をキー順に返す。Split で断られた分だけを、取り直した経路で分け直す。
 * 断られた work の結果は残らないので、どのキーも、結果の中のちょうど 1 つの要素が受け持つ。
 */
export async function visitRegions<T>(
  { cache, runtime }: Pick<PinServices, "cache" | "runtime">,
  spans: readonly KeySpan[],
  concurrency: number,
  work: (region: RegionDescriptor, spans: readonly KeySpan[]) => Promise<T>,
): Promise<RegionPart<T>[]> {
  const split = (within: readonly KeySpan[], routes: RegionDescriptor[], attempt: number) =>
    routes.flatMap((region) => {
      const part = clip(within, region.span);
      return part.length ? [{ region, spans: part, routes, attempt }] : [];
    });
  const done: RegionPart<T>[] = [];
  const jobs = split(spans, await cache.routes.get(), 0);
  await drainPool(jobs, concurrency, async ({ region, spans: part, routes, attempt }) => {
    try {
      done.push({ region, spans: part, value: await work(region, part) });
    } catch (e) {
      assertReroutable(e, attempt);
      const fresh = await cache.routes.renew(routes);
      if (e instanceof RetryableSplitError || fresh === routes || fresh.some((r) => r.regionId === region.regionId))
        await sleep(runtime, rerouteDelayMs(e, attempt, runtime));
      jobs.push(...split(part, fresh, attempt + 1));
    }
  });
  return done.sort((a, b) => compareBytes(a.region.span.startKey, b.region.span.startKey));
}

// ---- 固定 ----

/** 1 つの問い合わせの全ての走査が共有する時刻。schemaEpoch は、計画に使ったカタログの版。 */
export interface SnapshotAt {
  readonly pinId: string;
  readonly pinTs: HlcBytes;
  readonly schemaEpoch: number;
}
type Blocked = {
  status: "blocked_by_intent";
  blockingTxIds: string[];
  blockingRegionId: string;
  blockingExpiresAtMs?: Readonly<Record<string, number>>;
};

/** pinTs より前に予約された書込を決着させながら送る。時計は先に進んでいるので、待つ相手は増えない。 */
async function unblocked<T extends { status: string }>(
  services: PinServices,
  waitMs: number,
  send: () => Promise<T | Blocked>,
): Promise<Exclude<T, Blocked>> {
  const { runtime } = services;
  const giveUpAt = runtime.now() + waitMs;
  const unknownSeen = new Map<string, number>();
  let unknownStep = 1;
  for (;;) {
    const res = await send();
    if (!("blockingTxIds" in res)) return res as Exclude<T, Blocked>;
    let shouldSleepUnknown = false;
    for (const txId of res.blockingTxIds) {
      const expiresAtMs = res.blockingExpiresAtMs?.[txId];
      for (let step = 1; ; step = Math.min(step * 2, 64)) {
        const state = await pushToResolve(services, txId, {
          regionId: res.blockingRegionId,
          ...(expiresAtMs !== undefined ? { expiresAtMs } : {}),
        });
        if (state === "resolved") break;
        if (state === "unknown") {
          const seen = (unknownSeen.get(txId) ?? 0) + 1;
          unknownSeen.set(txId, seen);
          if (seen > 1) shouldSleepUnknown = true;
          break;
        }
        if (runtime.now() >= giveUpAt) throw new ConflictError("live intent");
        await sleep(runtime, Math.ceil(step * (0.5 + runtime.random() / 2)));
      }
    }
    if (shouldSleepUnknown) {
      if (runtime.now() >= giveUpAt) throw new ConflictError("live intent");
      await sleep(runtime, Math.ceil(unknownStep * (0.5 + runtime.random() / 2)));
      unknownStep = Math.min(unknownStep * 2, 64);
    }
  }
}
function pinRequest(
  { runtime }: PinServices,
  region: RegionDescriptor,
  at: SnapshotAt,
  spans: readonly KeySpan[],
  options: SnapshotOptions,
): SnapshotPinRequest {
  const expiresAtMs = runtime.now() + (options.pinTtlMs ?? DEFAULT_PIN_TTL_MS);
  return { pinId: at.pinId, pinTs: at.pinTs, schemaEpoch: at.schemaEpoch, routeEpoch: region.routeEpoch, expiresAtMs, spans };
}
/** pinTs の版だけを固定する。 */
export async function holdSnapshot(
  services: PinServices,
  region: RegionDescriptor,
  at: SnapshotAt,
  spans: readonly KeySpan[],
  options: SnapshotOptions = {},
): Promise<void> {
  await unblocked(services, options.intentWaitMs ?? DEFAULT_INTENT_WAIT_MS, () =>
    services.rpc(region.regionId, "holdSnapshot", pinRequest(services, region, at, spans, options)),
  );
}
/**
 * 固定を取り、R2 から読むための写しを受け取る。.sst がまだ無いか古すぎる Region では、作ってから取る。
 * repin は、固定済みの .sst では重ねる版が多すぎたときに、新しい .sst から取り直す。
 */
export async function captureSnapshot(
  services: SnapshotServices,
  region: RegionDescriptor,
  at: SnapshotAt,
  spans: readonly KeySpan[],
  options: SnapshotOptions = {},
  repin = false,
): Promise<CapturedSnapshot> {
  const { rpc, r2, runtime } = services;
  const { regionId } = region;
  const maxTailBytes = options.maxTailBytes ?? DEFAULT_MAX_TAIL_BYTES;
  let maxWalEntries = repin ? 0 : (options.maxWalEntries ?? DEFAULT_MAX_WAL_ENTRIES);
  const buildId = runtime.uuid();
  for (let attempt = 0; attempt < 16; attempt++) {
    const res = await unblocked(services, options.intentWaitMs ?? DEFAULT_INTENT_WAIT_MS, () =>
      rpc(regionId, "acquireSnapshotPin", {
        ...pinRequest(services, region, at, spans, options), maxTailBytes, maxWalEntries, buildId, repin,
      }),
    );
    if (res.status === "ok") return res.snapshot;
    if (res.status === "building_sst") {
      // 書き手が止まれば Region がそう答えなくなるので、待つ時間はここでは限らない。
      await sleep(runtime, BUILD_POLL_MS);
      attempt--;
      maxWalEntries = Infinity;
    } else if (res.status !== "expired") await flushRegionWalToR2(rpc, r2, regionId);
    if (res.status === "needs_sst") {
      await buildRegionSst(rpc, r2, regionId, buildId, options.sstPageBytes);
      maxWalEntries = Infinity;
    }
  }
  throw new ConflictError("the region is written faster than it reaches R2");
}

// ---- 読取 ----

/** 読む範囲。accepts を省けば spans の全てのキーを読む。 */
export interface SnapshotScan {
  /** 昇順で互いに素な区間。 */
  readonly spans: readonly KeySpan[];
  /** 表の区間にはローカル索引のエントリも並ぶ。計画が読まない種類のキーは、版を選ぶ前に除いてよい (Q6 の契約の 2)。 */
  readonly accepts?: (key: Uint8Array) => boolean;
  /**
   * true なら、本体の行の代わりに TOAST のチャンク (K_overflow) を読む。同じ区間の同じ時刻を、別の .sst のページから同じ規則で
   * 組み立てる。バックアップ (Q12) が、行と並べてチャンクを写すのに使う。
   */
  readonly overflow?: boolean;
  readonly maxOverlayBytes?: number;
  readonly faults?: MppFaults;
}
/** .sst に重ねる版がメモリの上限を超えた。.sst が新しくなれば減る。 */
export class SnapshotOverlayError extends ResourceLimitError {}

/** 可視の行だけをキー順に持つ、pinTs 専用の読取面。 */
export class SnapshotEntries implements SyncMvccReadable {
  constructor(
    private readonly pinTs: HlcBytes,
    readonly entries: readonly KvEntry[],
    private readonly overflow?: ReadonlyMap<string, Uint8Array>,
  ) {}
  /** key 以上の最初の位置。 */
  private seek(key: Uint8Array): number {
    let lo = 0;
    let hi = this.entries.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (compareBytes(this.entries[mid]!.key, key) < 0) lo = mid + 1;
      else hi = mid;
    }
    return lo;
  }
  private at(readTs: HlcBytes) {
    if (compareHlc(readTs, this.pinTs) !== 0) throw RangeError("an R2 snapshot only answers at its pinned time");
  }
  get(key: Uint8Array, readTs: HlcBytes) {
    this.at(readTs);
    if (this.overflow && isOverflowKey(key)) return this.overflow.get(bytesToHex(key)) ?? null;
    const entry = this.entries[this.seek(key)];
    return entry && compareBytes(entry.key, key) === 0 ? entry.value : null;
  }
  openCursor({ startKey, endKey }: KeySpan, readTs: HlcBytes, reverse = false) {
    this.at(readTs);
    let from = this.seek(startKey);
    let to = this.seek(endKey);
    return {
      next: () => (from >= to ? null : reverse ? this.entries[--to]! : this.entries[from++]!),
      close: () => void (from = to),
    };
  }
}

interface Version {
  readonly key: Uint8Array;
  readonly commitTs: HlcBytes;
  readonly value: Uint8Array | null;
  /** 上書きされた時刻。まだ上書きされていないか、分からなければ省く。 */
  readonly untilTs?: HlcBytes;
}
/** キーごとに pinTs 以下の最新版だけを残す。墓標も版として競わせ、削除を除くのは最後。 */
class Overlay {
  private readonly newest = new Map<string, Version>();
  private bytes = 0;
  constructor(
    private readonly pinTs: HlcBytes,
    private readonly maxBytes: number,
    private readonly faults: MppFaults,
  ) {}
  add(v: Version) {
    if (compareHlc(v.commitTs, this.pinTs) > 0) return;
    if (this.faults.tombstoneIgnoredInMerge && v.value === null) return;
    const id = bytesToHex(v.key);
    const old = this.newest.get(id);
    if (old && compareHlc(old.commitTs, v.commitTs) >= 0) return;
    this.newest.set(id, v);
    const size = ({ key, value }: Version) => VERSION_OVERHEAD + 3 * key.length + (value?.length ?? 0);
    this.bytes += size(v) - (old ? size(old) : 0);
    if (this.bytes > this.maxBytes)
      throw new SnapshotOverlayError(`the versions to merge with one region's .sst exceed ${this.maxBytes} bytes`);
  }
  sorted(): Version[] {
    return [...this.newest.values()].sort((a, b) => compareBytes(a.key, b.key));
  }
  /**
   * Q1 の可視性。latest は、.sst に写った時点のキーの最新版。Region の中では born_ts でも不在を決めるが、それが要るのは、
   * 墓標を回収して再挿入した後に旧版だけが残っている場合で、ここでは旧版の untilTs が同じことを表す。
   */
  visible(latest: LatestRow | undefined, over: Version | undefined): Uint8Array | null {
    const { pinTs, faults } = this;
    const inTime = latest && compareHlc(latest.commitTs, pinTs) <= 0 && !(faults.tombstoneIgnoredInMerge && latest.value === null);
    const winner: Version | undefined = inTime && !(over && compareHlc(over.commitTs, latest.commitTs) > 0) ? latest : over;
    // 上書きした版が見つからないのは、それが回収済みの墓標のとき。その削除は lowWater 以前に終わっている。
    if (winner?.untilTs && compareHlc(winner.untilTs, pinTs) <= 0 && !faults.tombstoneIgnoredInMerge) return null;
    return winner?.value ?? null;
  }
}

/** items を先読みしながら順に返す。途中でやめても、先読みの失敗を置き去りにしない。 */
async function* inOrder<T, R>(items: readonly T[], load: (item: T) => Promise<R>): AsyncGenerator<R> {
  const ahead: Promise<R>[] = [];
  for (let next = 0; next < items.length || ahead.length; ) {
    while (ahead.length < READ_AHEAD && next < items.length) {
      const request = load(items[next++]!);
      request.catch(() => {});
      ahead.push(request);
    }
    yield await ahead.shift()!;
  }
}

/** spans の中で pinTs に見える本体行・索引行を、キー順の塊に分けて返す。塊どうしのキーの範囲は重ならない。 */
export async function* readR2Snapshot(
  r2: R2BucketBackend,
  { regionId, pinTs, sst, r2FlushedSeq, tailSeq, tailEntries }: CapturedSnapshot,
  {
    spans,
    accepts = () => true,
    overflow = false,
    maxOverlayBytes = DEFAULT_MAX_OVERLAY_BYTES,
    faults = {},
  }: SnapshotScan,
): AsyncGenerator<SnapshotEntries> {
  const latestSection = overflow ? "overflow_latest" : "latest";
  const undoSection = overflow ? "overflow_undo" : "undo";
  const inAnySpan = (key: Uint8Array) => {
    let lo = 0;
    let hi = spans.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (compareBytes(spans[mid]!.endKey, key) <= 0) lo = mid + 1;
      else hi = mid;
    }
    return lo < spans.length && inSpan(spans[lo]!, key);
  };
  const wanted = (key: Uint8Array) => isOverflowKey(key) === overflow && inAnySpan(key) && accepts(key);
  // 確定結果のページと、spans に掛からない表や索引のページ、および読まない側 (本体か overflow) のページは開かない。
  const pages = decodeSstIndex(sst.index)
    .map((info, index) => ({ info, index }))
    .filter((p) => (p.info.section === latestSection || p.info.section === undoSection) && pageOverlaps(p.info, spans));
  const load = ({ index }: { index: number }) => readSstPage(r2, regionId, sst, index);

  const overlay = new Overlay(pinTs, maxOverlayBytes, faults);
  for await (const page of inOrder(pages.filter((p) => p.info.section === undoSection), load))
    for (const v of (overflow ? page.overflowUndo : page.undo) ?? []) if (wanted(v.key)) overlay.add(v);

  let seq = sst.seq;
  const apply = (entry: (typeof tailEntries)[number] | undefined) => {
    if (entry?.seq !== seq + 1) throw Error(`WAL gap in the snapshot of ${regionId}: expected ${seq + 1}, got ${entry?.seq}`);
    seq = entry.seq;
    if (compareHlc(entry.commitTs, pinTs) > 0) return;
    for (const op of decodeBatch(entry.batch)) {
      if (wanted(op.key)) overlay.add({ key: op.key, commitTs: entry.commitTs, value: op.kind === "put" ? op.value : null });
    }
  };
  // オブジェクトどうしの範囲は重なり得る。重なった seq は中身が同じなので、既に重ねた分を飛ばす。
  for await (const entries of inOrder(await walSegments(r2, regionId, sst.seq, r2FlushedSeq), (s) => readWalSegment(r2, s)))
    for (const entry of entries) if (entry.seq > seq && entry.seq <= r2FlushedSeq) apply(entry);
  for (const entry of tailEntries) apply(entry);
  if (seq !== tailSeq) throw Error(`WAL gap in the snapshot of ${regionId}: ends at ${seq}, expected ${tailSeq}`);

  const over = overlay.sorted();
  let at = 0;
  // 最新版のページはキー順に並ぶ。前のページの最後のキーより後からこのページの最後のキーまでが、1 つの塊の範囲になる。
  // .sst を書いた後に増えたキーは重ねる版の中だけにあり、その位置の塊に入る。
  const merge = (rows: readonly LatestRow[], last: Uint8Array | null) => {
    const entries: KvEntry[] = [];
    const emit = (key: Uint8Array, value: Uint8Array | null) => {
      if (value) entries.push({ key, value });
    };
    for (const row of rows) {
      if (!wanted(row.key)) continue;
      for (; at < over.length && compareBytes(over[at]!.key, row.key) < 0; at++) emit(over[at]!.key, overlay.visible(undefined, over[at]));
      const same = at < over.length && compareBytes(over[at]!.key, row.key) === 0 ? over[at++] : undefined;
      emit(row.key, overlay.visible(row, same));
    }
    for (; at < over.length && (!last || compareBytes(over[at]!.key, last) <= 0); at++) emit(over[at]!.key, overlay.visible(undefined, over[at]));
    return new SnapshotEntries(pinTs, entries);
  };
  for await (const page of inOrder(pages.filter((p) => p.info.section === latestSection), load)) {
    const latest = (overflow ? page.overflowLatest : page.latest) ?? [];
    yield merge(latest, latest.at(-1)!.key);
  }
  yield merge([], null);
}

/** `R2OverflowReader` の `.sst` ページキャッシュ上限 (小バッチ間で同一ページを再利用しつつピークメモリを抑える)。 */
const MAX_CACHED_OVERFLOW_SST_PAGES = 8;

/**
 * Tier-2 MPP 用の遅延・ポインタ駆動オーバーフロー読取器 (P1-1・P1-2(a)・P3-3 統一層)。
 * - 構築時は R2 GET を 0 回しか行わず、TOAST 列を要求しない問合せでは overflow `.sst` ページを一切開かない。
 * - `loadChunks(keys)` は本体走査区間ではなく `ToastPointer` が指す正確なチャンクキー群と重なるページだけを読むため、
 *   狭域 PK / `IN` 走査でも同一 `pinTs` で欠損なく解決できる (チャンクは、行を持つ Region のスナップショットに必ずある)。
 */
export class R2OverflowReader {
  private readonly ovLatestPages: readonly { readonly info: ReturnType<typeof decodeSstIndex>[number]; readonly index: number }[];
  private readonly ovUndoPages: readonly { readonly info: ReturnType<typeof decodeSstIndex>[number]; readonly index: number }[];
  private walLoaded = false;
  private walOverlay: Map<string, Version> | null = null;
  private readonly latestPageCache = new Map<number, readonly LatestRow[]>();

  constructor(
    private readonly r2: R2BucketBackend,
    private readonly snapshot: CapturedSnapshot,
    private readonly maxOverlayBytes = DEFAULT_MAX_OVERLAY_BYTES,
    private readonly faults: MppFaults = {},
  ) {
    const indexed = decodeSstIndex(snapshot.sst.index).map((info, index) => ({ info, index }));
    this.ovLatestPages = indexed.filter((p) => p.info.section === "overflow_latest");
    this.ovUndoPages = indexed.filter((p) => p.info.section === "overflow_undo");
  }

  private async ensureWalLoaded(): Promise<void> {
    if (this.walLoaded) return;
    this.walLoaded = true;
    const { regionId, pinTs, sst, r2FlushedSeq, tailSeq, tailEntries } = this.snapshot;
    if (sst.seq === tailSeq) return;
    const overlay = new Overlay(pinTs, this.maxOverlayBytes, this.faults);
    let seq = sst.seq;
    const apply = (entry: (typeof tailEntries)[number] | undefined) => {
      if (entry?.seq !== seq + 1) throw Error(`WAL gap in the snapshot of ${regionId}: expected ${seq + 1}, got ${entry?.seq}`);
      seq = entry.seq;
      if (compareHlc(entry.commitTs, pinTs) > 0) return;
      for (const op of decodeBatch(entry.batch)) {
        if (isOverflowKey(op.key)) {
          overlay.add({ key: op.key, commitTs: entry.commitTs, value: op.kind === "put" ? op.value : null });
        }
      }
    };
    for await (const entries of inOrder(await walSegments(this.r2, regionId, sst.seq, r2FlushedSeq), (s) => readWalSegment(this.r2, s)))
      for (const entry of entries) if (entry.seq > seq && entry.seq <= r2FlushedSeq) apply(entry);
    for (const entry of tailEntries) apply(entry);
    if (seq !== tailSeq) throw Error(`WAL gap in the snapshot of ${regionId}: ends at ${seq}, expected ${tailSeq}`);
    const sorted = overlay.sorted();
    if (sorted.length > 0) {
      this.walOverlay = new Map(sorted.map((v) => [bytesToHex(v.key), v]));
    }
  }

  private async loadLatestPage(index: number): Promise<readonly LatestRow[]> {
    const cached = this.latestPageCache.get(index);
    if (cached) return cached;
    const page = await readSstPage(this.r2, this.snapshot.regionId, this.snapshot.sst, index);
    const rows = page.overflowLatest ?? [];
    if (this.latestPageCache.size >= MAX_CACHED_OVERFLOW_SST_PAGES) {
      const oldest = this.latestPageCache.keys().next().value;
      if (oldest !== undefined) this.latestPageCache.delete(oldest);
    }
    this.latestPageCache.set(index, rows);
    return rows;
  }

  /** 指定されたオーバーフローチャンクキー群だけを `pinTs` 時点で解決して返す。 */
  async loadChunks(keys: readonly Uint8Array[]): Promise<Map<string, Uint8Array>> {
    const out = new Map<string, Uint8Array>();
    if (keys.length === 0) return out;
    const { regionId, pinTs, sst } = this.snapshot;

    const uniqueByHex = new Map<string, Uint8Array>();
    for (const k of keys) uniqueByHex.set(bytesToHex(k), k);
    const sortedKeys = [...uniqueByHex.values()].sort(compareBytes);
    const keySpans: KeySpan[] = sortedKeys.map((k) => ({ startKey: k, endKey: nextKeyAfter(k) }));

    await this.ensureWalLoaded();
    const ovOverlay = new Overlay(pinTs, this.maxOverlayBytes, this.faults);
    if (this.walOverlay) {
      for (const hex of uniqueByHex.keys()) {
        const v = this.walOverlay.get(hex);
        if (v) ovOverlay.add(v);
      }
    }
    const undoPages = this.ovUndoPages.filter((p) => pageOverlaps(p.info, keySpans));
    for await (const { overflowUndo = [] } of inOrder(undoPages, ({ index }) => readSstPage(this.r2, regionId, sst, index))) {
      for (const v of overflowUndo) if (uniqueByHex.has(bytesToHex(v.key))) ovOverlay.add(v);
    }

    const overByHex = new Map<string, Version>(ovOverlay.sorted().map((v) => [bytesToHex(v.key), v]));
    const latestPages = this.ovLatestPages.filter((p) => pageOverlaps(p.info, keySpans));
    const seenInLatest = new Set<string>();
    for await (const rows of inOrder(latestPages, ({ index }) => this.loadLatestPage(index))) {
      for (const row of rows) {
        const hex = bytesToHex(row.key);
        if (!uniqueByHex.has(hex)) continue;
        seenInLatest.add(hex);
        const val = ovOverlay.visible(row, overByHex.get(hex));
        if (val) out.set(hex, val);
      }
    }
    for (const [hex, v] of overByHex) {
      if (seenInLatest.has(hex)) continue;
      const val = ovOverlay.visible(undefined, v);
      if (val) out.set(hex, val);
    }
    return out;
  }
}
