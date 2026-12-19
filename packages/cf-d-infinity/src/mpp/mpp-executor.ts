// 分散問い合わせの 1 タスクを実行する MppExecutor (I7、Q8)。状態を持たず、いつ消えても、別の実行がやり直せばよい。
//
// - Map は 1 つの区間を R2 のスナップショットから読み、Region の中と同じ Coprocessor を通して Exchange に書く。
// - Reduce は、Region が答える場合と同じ物理計画を同じ演算子で実行する。違うのは、走査の葉が Region ではなく Exchange から
//   読むことだけなので、集約・結合・窓関数・並べ替えの意味が Tier 1 と分かれることがない (規則 4)。

import { DEFAULT_BATCH_SIZE, estimateBytes, fromRows, type Batch } from "../batch";
import { encodeOverflowSlotSpan, isMidSlotBoundary } from "../codec/key";
import type { CoprocessorPlanBase, KeySpan, RegionDescriptor, SyncMvccReadable, TxnHandle } from "../contracts/phase1";
import { ConflictError, ResourceLimitError, SqlError } from "../errors";
import { DEFAULT_MAX_OPERATOR_BYTES, matchesDataHeader, runV2Coprocessor, SyncHashAggState, SyncTopNState } from "../exec/coprocessor";
import { collectPlanRows } from "../exec/operators";
import type { HlcBytes } from "../hlc";
import { MissingR2ObjectError } from "../r2/wal-sst";
import { sleep } from "../runtime";
import type { V2CoprocessorPlan } from "../sql/plan";
import { clip } from "../txn/fan-out";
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
  readR2OverflowMap,
  readR2Snapshot,
  SnapshotOverlayError,
  visitRegions,
  type SnapshotAt,
  type SnapshotOptions,
  type SnapshotServices,
} from "./r2-snapshot";

export interface MppExecutorServices extends SnapshotServices {
  readonly query: QueryRpc;
  readonly faults?: MppFaults;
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

export class MppExecutor implements ExecutorRpc {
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
    // 敵対的 mid-slot16 分割で本体行とオーバーフローが別 Region に分かれた場合、右隣のオーバーフロー区間を同一 pinTs で補完する。
    let extraOverflow: Map<string, Uint8Array> | undefined;
    if (isTable) {
      const mid = isMidSlotBoundary(region.span.endKey, plan.table.tableId);
      if (mid !== null) {
        const ovSpan = encodeOverflowSlotSpan(plan.table.tableId, mid.slot16);
        const neighborParts = await visitRegions(this.services, [ovSpan], 1, async (nbRegion, nbSpans) => {
          const nbSnap = await captureSnapshot(this.services, nbRegion, at, nbSpans, this.options, false);
          return readR2OverflowMap(r2, nbSnap, nbSpans, maxOverlayBytes, faults);
        });
        extraOverflow = new Map();
        for (const part of neighborParts) {
          for (const [k, v] of part.value) extraOverflow.set(k, v);
        }
      }
    }
    let repin = false;
    for (let attempt = 1; ; attempt++) {
      const snapshot = await captureSnapshot(this.services, region, at, spans, this.options, repin);
      const output = new PartitionOutput(plan);
      try {
        let chunks: AsyncIterable<SyncMvccReadable> | SyncMvccReadable[] = readR2Snapshot(r2, snapshot, {
          spans,
          accepts,
          includeOverflow: isTable,
          extraOverflow,
          maxOverlayBytes,
          faults,
        });
        if (plan.reverse) {
          const all: SyncMvccReadable[] = [];
          for await (const chunk of chunks) all.unshift(chunk);
          chunks = all;
        }
        for await (const chunk of chunks) if (!output.feed(chunk, spans, at.pinTs)) break;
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
    });
    const inputs = [...source.used.values()];
    const from = { queryId, stageId: 0, taskId: 0, attemptId: token };
    const batches: Batch[] = [];
    for (let i = 0; i < rows.length; i += DEFAULT_BATCH_SIZE) batches.push(fromRows(rows.slice(i, i + DEFAULT_BATCH_SIZE)));
    return query.publishResult(queryId, token, encodeExchange({ from, batches }), inputs);
  }
}
