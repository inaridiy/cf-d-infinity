// 分散問い合わせの 1 タスクを実行する MppExecutor (I7、Q8)。状態を持たず、いつ消えても、別の実行がやり直せばよい。
//
// - Map は 1 つの区間を R2 のスナップショットから読み、Region の中と同じ Coprocessor を通して Exchange に書く。
// - Reduce は、Region が答える場合と同じ物理計画を同じ演算子で実行する。違うのは、走査の葉が Region ではなく Exchange から
//   読むことだけなので、集約・結合・窓関数・並べ替えの意味が Tier 1 と分かれることがない (規則 4)。

import { ConnectionState } from "../sql/connection-funcs";
import { DEFAULT_BATCH_SIZE, estimateBytes, fromRows, type Batch } from "../batch";
import { compareBytes, decodeDataKeyHeader, encodeOverflowChunkKey, nextKeyAfter } from "../codec/key";
import { projectOutputSlots, storedSlotsFor } from "../codec/generated";
import { rawSlotValueOrDefault } from "../codec/index-entry";
import type { SqlValue } from "../value";
import { decodeRawRow, isToastPointer, type RawRowValue } from "../codec/row";
import { estimateHydratedRowBytes, toastHydrationBudget } from "../codec/toast";
import type { CoprocessorPlanBase, KeySpan, KvEntry, RegionDescriptor, SyncMvccReadable, TxnHandle } from "../contracts/phase1";
import type { BackupFaults, Digest } from "../backup/format";
import {
  exportBackupRange,
  hydrateRestoredRegion,
  type BackupExportResult,
  type BackupExportTask,
  type BackupPartServices,
  type RestoreHydrateTask,
} from "../backup/parts";
import { ConflictError, ResourceLimitError, SqlError, UnsupportedError } from "../errors";
import { DEFAULT_MAX_OPERATOR_BYTES, matchesDataHeader, runV2Coprocessor, SyncHashAggState, SyncTopNState } from "../exec/coprocessor";
import { collectPlanRows } from "../exec/operators";
import type { HlcBytes } from "../hlc";
import type { BackupBucket } from "../r2/r2-backend";
import { MissingR2ObjectError } from "../r2/wal-sst";
import { sleep } from "../runtime";
import { collectColRefs, passesSync } from "../sql/expr";
import type { V2CoprocessorPlan } from "../sql/plan";
import { clip } from "../txn/fan-out";

const inSpan = (span: KeySpan, key: Uint8Array) => compareBytes(span.startKey, key) <= 0 && compareBytes(key, span.endKey) < 0;
import {
  encodeExchange,
  evalFailureOf,
  exchangeKey,
  putExchange,
  readExchange,
  type AttemptId,
  type EvalFailure,
  type ExchangeObject,
  type MppFaults,
  type TaskId,
} from "./exchange";
import { decodeQuerySpec, scansOf } from "./mpp-planner";
import type { ExchangeInput, QueryAnswer, QueryRpc } from "./query-do";
import {
  captureSnapshot,
  R2OverflowReader,
  readR2Snapshot,
  SnapshotEntries,
  SnapshotOverlayError,
  visitRegions,
  type SnapshotAt,
  type SnapshotOptions,
  type SnapshotServices,
} from "./r2-snapshot";

export interface MppExecutorServices extends SnapshotServices {
  readonly query: QueryRpc;
  readonly faults?: MppFaults;
  /** バックアップの置き場 (Q12)。無ければ、バックアップと復元の実行を断る。 */
  readonly backups?: BackupBucket;
  readonly backupFaults?: BackupFaults;
  readonly digest?: Digest;
}
export interface MapTask extends TaskId {
  readonly at: SnapshotAt;
  /** このタスクが受け持つ区間。分割で複数の Region に分かれていても、1 つのタスクのまま読み切る。 */
  readonly spans: readonly KeySpan[];
  readonly plan: V2CoprocessorPlan;
}
export interface ExecutorRpc {
  /** 終わったときに、このタスクに勝者がいるか、問い合わせが既に終わっていれば true。 */
  runMap(task: MapTask): Promise<boolean>;
  runReduce(queryId: string): Promise<QueryAnswer>;
}
/** バックアップと復元 (Q12) の 1 回の実行。分散問い合わせと同じ実行器の上で走る。 */
export interface BackupExecutorRpc {
  /** バックアップの部品を、区間の先頭から、1 回の実行の上限まで写す (backup/parts.ts)。 */
  runBackup(task: BackupExportTask): Promise<BackupExportResult>;
  /** 復元先の Region に部品を入れる。入れ終えたページの数を返す。 */
  runRestore(task: RestoreHydrateTask): Promise<number>;
}

/** 同じ時刻で固定を取り直す回数の上限。 */
const MAX_SNAPSHOT_ATTEMPTS = 8;

/** 1 つの区間の塊ごとの Coprocessor の出力を、Region が 1 回で答えた場合と同じ形にまとめる。 */
class PartitionOutput {
  private readonly batches: Batch[] = [];
  private readonly agg?: SyncHashAggState;
  private readonly topN?: SyncTopNState;
  private rows = 0;
  private bytes = 0;

  constructor(private readonly plan: V2CoprocessorPlan) {
    const { partialAgg: agg, topN, maxMemoryBytes } = plan;
    if (agg)
      this.agg = new SyncHashAggState(agg.groupBy, agg.groupCollations, agg.aggregates, agg.bareExprs ?? [], agg.hasGroupBy, maxMemoryBytes);
    else if (topN) this.topN = new SyncTopNState(topN.orderBy, topN.limit, maxMemoryBytes);
  }
  /** LIMIT に届いて、続きの塊が要らなくなれば false。 */
  feed(store: SyncMvccReadable, spans: readonly KeySpan[], readTs: HlcBytes): boolean {
    const { plan } = this;
    const limited = plan.limit !== undefined && !this.agg && !this.topN;
    for (let resumeKey: Uint8Array | null = null; ; ) {
      if (limited && this.rows >= plan.limit!) return false;
      const rest: V2CoprocessorPlan = limited && !resumeKey ? { ...plan, limit: plan.limit! - this.rows } : plan;
      const { batch, nextResumeKey } = runV2Coprocessor(store, spans, readTs, rest, resumeKey);
      this.add(batch);
      if (!nextResumeKey) return true;
      resumeKey = nextResumeKey;
    }
  }
  private add(batch: Batch) {
    if (!batch.rowCount) return;
    const { params, nowMs, maxMemoryBytes = DEFAULT_MAX_OPERATOR_BYTES } = this.plan;
    if (this.agg) return this.agg.mergePartialBatch(batch);
    if (this.topN) return this.topN.feedBatch(batch, { params, nowMs });
    this.rows += batch.rowCount;
    this.bytes += estimateBytes(batch);
    if (this.bytes > maxMemoryBytes)
      throw new ResourceLimitError(`the output of one partition exceeds ${maxMemoryBytes} bytes`);
    this.batches.push(batch);
  }
  finish(): Batch[] {
    if (this.agg) return [this.agg.emitPartialBatch()];
    if (this.topN) return [this.topN.emitBatch(0, this.plan.outputTypes.length)];
    return this.batches;
  }
}

/** 走査の葉を Exchange の勝者から読む、Reduce 専用の読取面。計画に残っている読取は Coprocessor の走査だけ。 */
class ExchangeSource {
  /** 実際に読んだ出力。 */
  readonly used = new Map<string, AttemptId>();
  private readonly stages: ReadonlyMap<readonly KeySpan[], readonly ExchangeInput[]>;
  private readonly opened = new Set<readonly KeySpan[]>();
  private readonly cache = new Map<string, ExchangeObject>();
  private cachedBytes = 0;

  constructor(
    private readonly services: MppExecutorServices,
    scans: ReturnType<typeof scansOf>,
    inputs: readonly ExchangeInput[],
    private readonly maxCachedBytes: number,
  ) {
    // 段の番号は計画の中の走査の順番。演算子は自分の葉の spans をそのまま渡してくるので、それで葉を見分ける。
    this.stages = new Map(scans.map((scan, stageId) => [scan.spans, inputs.filter((i) => i.stageId === stageId)]));
  }
  hasStagedWritesIn() {
    return false;
  }
  async *execCoprocessor<T extends CoprocessorPlanBase>(
    spans: readonly KeySpan[],
    buildPlanForRegion: (span: KeySpan) => T,
  ): AsyncIterable<Batch> {
    const inputs = this.stages.get(spans);
    if (!inputs) throw Error("the scan is not a stage of this query");
    // 相関副問い合わせは同じ葉を行ごとに読み直す。2 回目からは、載る分だけ手元に残す。
    const again = this.opened.has(spans);
    this.opened.add(spans);
    const reverse = buildPlanForRegion({ startKey: new Uint8Array(0), endKey: new Uint8Array(0) }).reverse;
    for (const input of reverse ? [...inputs].reverse() : inputs) {
      const { from, batches, failure } = await this.load(input, again);
      this.used.set(input.key, from);
      for (const batch of batches) if (batch.rowCount) yield batch;
      if (failure) throw new SqlError(failure.message, failure.code);
    }
  }
  private async load(input: ExchangeInput, keep: boolean) {
    const hit = this.cache.get(input.key);
    if (hit) return hit;
    const object = await readExchange(this.services.r2, input, this.services.faults);
    const bytes = object.batches.reduce((n, b) => n + estimateBytes(b), 0);
    if (keep && this.cachedBytes + bytes <= this.maxCachedBytes) {
      this.cachedBytes += bytes;
      this.cache.set(input.key, object);
    }
    return object;
  }
}

export class MppExecutor implements ExecutorRpc, BackupExecutorRpc {
  constructor(
    private readonly services: MppExecutorServices,
    private readonly options: SnapshotOptions = {},
  ) {}

  // 試行の名前は実行のたびに作る。要求が 2 回届いても、2 つの実行が同じキーに書くことはない。
  async runMap(task: MapTask): Promise<boolean> {
    const { runtime, query, r2, faults } = this.services;
    const { queryId, stageId, taskId } = task;
    const attemptId = runtime.uuid();
    const id = { queryId, stageId, taskId, attemptId };
    const key = exchangeKey(id, faults);
    if (!(await query.registerAttempt(queryId, stageId, taskId, attemptId, key))) return true;
    const parts = await visitRegions(this.services, task.spans, 1, (region, spans) => this.readPartition(task, region, spans));
    const outputs = (task.plan.reverse ? parts.reverse() : parts).map((p) => p.value);
    // 誤りの後の行は、どの走査も読まない。
    const end = outputs.findIndex((o) => o.failure);
    const batches = (end < 0 ? outputs : outputs.slice(0, end + 1)).flatMap((o) => o.batches);
    await putExchange(r2, key, { from: id, batches, failure: outputs[end]?.failure });
    return (await query.registerAttemptCommit(queryId, stageId, taskId, attemptId, key)) !== null;
  }

  /** 1 つの Region が持つ分を読み切る。途中で固定を失えば、それまでの出力を全て捨て、同じ時刻で固定から取り直す。 */
  private async readPartition(task: MapTask, region: RegionDescriptor, spans: readonly KeySpan[]) {
    const { meta, faults } = this.services;
    const output = await this.scan(task, region, spans);
    if (!faults?.splitDoubleOrMiss) return output;
    const routes = await meta.routes();
    if (routes.some((r) => r.regionId === region.regionId)) return output;
    for (const r of routes) {
      const part = clip(spans, r.span);
      if (part.length) output.batches.push(...(await this.scan(task, r, part)).batches);
    }
    return output;
  }
  private async scan(
    { plan, at }: MapTask,
    region: RegionDescriptor,
    spans: readonly KeySpan[],
  ): Promise<{ batches: Batch[]; failure?: EvalFailure }> {
    const { runtime, r2, faults } = this.services;
    const isTable = plan.scanKind === "table";
    const kind = isTable ? 0 : plan.index!.kind === "local" ? plan.index!.indexId : undefined;
    const accepts = kind === undefined ? undefined : (key: Uint8Array) => matchesDataHeader(key, plan.table.tableId, kind);
    const { maxOverlayBytes } = this.options;
    const toastBudget = toastHydrationBudget(plan.maxMemoryBytes);
    const filterOutIndices: number[] | null = (() => {
      if (!isTable || !plan.filter || plan.outputSlots.length === 0) return null;
      const refs = new Set<number>();
      collectColRefs(plan.filter, refs);
      return [...refs];
    })();
    // 出力と条件の列を得るのに、行のどのスロットを読むか (VIRTUAL 列は計算の元の列)。
    const storedSlots = storedSlotsFor(plan.table, plan.outputSlots);
    const filterIndices = (filterOutIndices ?? []).filter((i) => i >= 0 && i < plan.outputSlots.length);
    const filterSlots = filterIndices.map((i) => plan.outputSlots[i]!);
    const filterStoredSlots = storedSlotsFor(plan.table, filterSlots);
    const evalCtx = { params: plan.params, nowMs: plan.nowMs };
    // 敵対的 mid-slot16 分割で隣接 Region に置かれたチャンクだけを必要時にキャッシュ付きで補完する。
    const neighborReaders = new Map<string, R2OverflowReader>();
    const fetchRemoteChunks = async (remoteKeys: readonly Uint8Array[]): Promise<Map<string, Uint8Array>> => {
      const merged = new Map<string, Uint8Array>();
      if (remoteKeys.length === 0) return merged;
      const keySpans = remoteKeys.map((k) => ({ startKey: k, endKey: nextKeyAfter(k) }));
      const parts = await visitRegions(this.services, keySpans, 1, async (nbRegion, nbSpans) => {
        let reader = neighborReaders.get(nbRegion.regionId);
        if (!reader) {
          const nbSnap = await captureSnapshot(this.services, nbRegion, at, nbSpans, this.options, false);
          reader = new R2OverflowReader(r2, nbSnap, maxOverlayBytes, faults);
          neighborReaders.set(nbRegion.regionId, reader);
        }
        const matchedKeys = remoteKeys.filter((k) => inSpan(nbRegion.span, k));
        return reader.loadChunks(matchedKeys);
      });
      for (const part of parts) {
        for (const [hex, val] of part.value) merged.set(hex, val);
      }
      return merged;
    };

    const collectNeededChunkKeys = (entries: readonly KvEntry[], raws: readonly RawRowValue[][]): Uint8Array[] => {
      const keys: Uint8Array[] = [];
      for (let eIdx = 0; eIdx < entries.length; eIdx++) {
        const entry = entries[eIdx]!;
        const raw = raws[eIdx]!;
        // WHERE フィルタが参照する列がすべてインラインなら、落ちる行の TOAST チャンクは R2 から読まない。
        if (filterOutIndices !== null && plan.filter) {
          const partial = new Array<SqlValue>(plan.outputSlots.length).fill(null);
          const values: SqlValue[] = [];
          for (const slot of filterStoredSlots) {
            const v = rawSlotValueOrDefault(plan.table, raw, slot);
            if (isToastPointer(v)) break;
            values.push(v);
          }
          if (values.length === filterStoredSlots.length) {
            try {
              const wanted = projectOutputSlots(plan.table, filterStoredSlots, values, filterSlots);
              filterIndices.forEach((i, k) => (partial[i] = wanted[k]!));
              if (!passesSync(plan.filter, partial, evalCtx)) continue;
            } catch {
              // 評価エラーは Coprocessor 側の正規エラー経路 (PartitionOutput) に任せる。
            }
          }
        }
        let slot16: number | undefined;
        for (const slot of storedSlots) {
          const v = rawSlotValueOrDefault(plan.table, raw, slot);
          if (!isToastPointer(v)) continue;
          if (slot16 === undefined) slot16 = decodeDataKeyHeader(entry.key)?.slot16 ?? 0;
          for (let c = 0; c < v.chunkCount; c++) {
            keys.push(encodeOverflowChunkKey(plan.table.tableId, slot16, v.blobId, c));
          }
        }
      }
      return keys;
    };

    let repin = false;
    for (let attempt = 1; ; attempt++) {
      const snapshot = await captureSnapshot(this.services, region, at, spans, this.options, repin);
      const localOverflow = new R2OverflowReader(r2, snapshot, maxOverlayBytes, faults);
      const output = new PartitionOutput(plan);
      try {
        let chunks: AsyncIterable<SnapshotEntries> | SnapshotEntries[] = readR2Snapshot(r2, snapshot, {
          spans,
          accepts,
          maxOverlayBytes,
          faults,
        });
        if (plan.reverse) {
          const all: SnapshotEntries[] = [];
          for await (const chunk of chunks) all.unshift(chunk);
          chunks = all;
        }
        for await (const chunk of chunks) {
          if (!isTable || plan.outputSlots.length === 0 || chunk.entries.length === 0) {
            if (!output.feed(chunk, spans, at.pinTs)) break;
            continue;
          }
          // 塊内の本体行に TOAST ポインタが無ければ、overflow ページを 1 回も開かず直接渡す。
          const raws: RawRowValue[][] = new Array(chunk.entries.length);
          let hasToast = false;
          for (let i = 0; i < chunk.entries.length; i++) {
            const raw = decodeRawRow(chunk.entries[i]!.value);
            raws[i] = raw;
            if (!hasToast) {
              hasToast = storedSlots.some((slot) => isToastPointer(rawSlotValueOrDefault(plan.table, raw, slot)));
            }
          }
          if (!hasToast) {
            if (!output.feed(chunk, spans, at.pinTs)) break;
            continue;
          }
          // TOAST を含む塊は推定水和バイト予算 (<= 4 MiB) ごとの小塊に分けて読み込み、ピークメモリを抑える。
          const slices: { start: number; end: number }[] = [];
          if (!plan.reverse) {
            let start = 0;
            while (start < chunk.entries.length) {
              let end = start;
              let bytes = 0;
              while (end < chunk.entries.length) {
                const rowBytes = estimateHydratedRowBytes(plan.table, raws[end]!, chunk.entries[end]!.value.byteLength, plan.outputSlots);
                if (end > start && bytes + rowBytes > toastBudget) break;
                bytes += rowBytes;
                end++;
              }
              slices.push({ start, end });
              start = end;
            }
          } else {
            let end = chunk.entries.length;
            while (end > 0) {
              let start = end;
              let bytes = 0;
              while (start > 0) {
                const rowBytes = estimateHydratedRowBytes(plan.table, raws[start - 1]!, chunk.entries[start - 1]!.value.byteLength, plan.outputSlots);
                if (start < end && bytes + rowBytes > toastBudget) break;
                bytes += rowBytes;
                start--;
              }
              slices.push({ start, end });
              end = start;
            }
          }
          let keepGoing = true;
          for (const { start, end } of slices) {
            const subEntries = chunk.entries.slice(start, end);
            const subRaws = raws.slice(start, end);
            const neededKeys = collectNeededChunkKeys(subEntries, subRaws);
            let ovMap: Map<string, Uint8Array> | undefined;
            if (neededKeys.length > 0) {
              const localKeys: Uint8Array[] = [];
              const remoteKeys: Uint8Array[] = [];
              for (const k of neededKeys) {
                if (inSpan(region.span, k)) localKeys.push(k);
                else remoteKeys.push(k);
              }
              ovMap = localKeys.length > 0 ? await localOverflow.loadChunks(localKeys) : new Map();
              if (remoteKeys.length > 0) {
                const remoteMap = await fetchRemoteChunks(remoteKeys);
                for (const [hex, val] of remoteMap) ovMap.set(hex, val);
              }
            }
            if (!output.feed(new SnapshotEntries(at.pinTs, subEntries, ovMap), spans, at.pinTs)) {
              keepGoing = false;
              break;
            }
          }
          if (!keepGoing) break;
        }
        return { batches: output.finish() };
      } catch (e) {
        if (e instanceof SnapshotOverlayError && !repin) {
          repin = true;
          continue;
        }
        const failure = evalFailureOf(e);
        if (failure) return { batches: plan.partialAgg || plan.topN ? [] : output.finish(), failure };
        if (!(e instanceof MissingR2ObjectError)) throw e;
        if (attempt >= MAX_SNAPSHOT_ATTEMPTS) throw new ConflictError("the snapshot expires faster than it can be read");
        await sleep(runtime, attempt);
      }
    }
  }

  private backupServices(): BackupPartServices {
    const { backups } = this.services;
    if (!backups) throw new UnsupportedError("this executor has no place for backups");
    return { ...this.services, backups };
  }
  runBackup(task: BackupExportTask): Promise<BackupExportResult> {
    return exportBackupRange(this.backupServices(), task, this.options);
  }
  runRestore(task: RestoreHydrateTask): Promise<number> {
    return hydrateRestoredRegion(this.backupServices(), task);
  }

  async runReduce(queryId: string): Promise<QueryAnswer> {
    const { query, runtime } = this.services;
    const token = runtime.uuid();
    const grant = await query.startReduce(queryId, token);
    if (grant.status === "ended") return grant.answer;
    if (grant.status === "waiting") return { state: "running" };
    const { plan, params, nowMs, maxMemoryBytes } = decodeQuerySpec(grant.spec);
    const source = new ExchangeSource(this.services, scansOf(plan), grant.inputs, maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES);
    const rows = await collectPlanRows(plan, {
      // 計画には Coprocessor の走査しか残っていないので、演算子が取引に求めるのは ExchangeSource の 2 つだけ。
      txn: source as unknown as TxnHandle,
      params,
      nowMs,
      maxMemoryBytes,
      uncorrelatedCache: new Map(),
      // 走査の葉は Exchange の段。副問い合わせを計画し直すと、段にない走査が現れる。
      fixedPlans: true,
      // 分散実行は 1 つの SELECT だけの接続なので、changes() などは 0 になる。
      optOptions: { connection: new ConnectionState(runtime) },
    });
    const inputs = [...source.used.values()];
    const from = { queryId, stageId: 0, taskId: 0, attemptId: token };
    const batches: Batch[] = [];
    for (let i = 0; i < rows.length; i += DEFAULT_BATCH_SIZE) batches.push(fromRows(rows.slice(i, i + DEFAULT_BATCH_SIZE)));
    return query.publishResult(queryId, token, encodeExchange({ from, batches }), inputs);
  }
}
