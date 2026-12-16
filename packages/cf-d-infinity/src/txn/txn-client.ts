import { DEFAULT_BATCH_SIZE, type Batch } from "../batch";
import { compareBytes, decodeDataKeyHeader, decodeKeyValue, encodeDataRowKey, nextKeyAfter, slot16Of } from "../codec/key";
import type {
  CatalogDdlMutation,
  CatalogSnapshot,
  CoprocessorExecResult,
  CoprocessorPlanBase,
  KeySpan,
  KvEntry,
  RegionDescriptor,
  TxnBehavior,
  TxnClient,
  TxnHandle,
  WriteOp,
} from "../contracts/phase1";
import { ConflictError, NotOwnerError, RetryableSplitError, SqlError, StaleSchemaError } from "../errors";
import {
  compareHlc,
  decodeHlc,
  DEFAULT_MAX_CLOCK_OFFSET_MS,
  encodeHlc,
  hlcZero,
  nextHlcAfter,
  uncertaintyLimit,
  type HlcBytes,
} from "../hlc";
import { ddlWrites, wholeSpace } from "../meta/ddl-kv";
import type { MetaRpc } from "../meta/meta-kernel";
import {
  COMMIT_RETRY_BUDGET_MS,
  point,
  type CommitRequest,
  type ReadResult,
  type RegionRpc,
  type Snapshot,
} from "../region/region-kernel";
import { sleep, type Runtime } from "../runtime";
import { inSpan as contains, lastWrites } from "../storage/mvcc-store";
import { sqlInt } from "../value";
import type { TxRpc } from "./txdo";
import { WorkerCache } from "./worker-cache";

export interface TxnFaults {
  /** Q2: 不確実性窓を調べず、最初の readTs のまま読む。 */
  skipUncertaintyRefresh?: boolean;
  /** Q2: 窓の上端に readTs の論理部をそのまま残す。 */
  windowIgnoresLogical?: boolean;
}

export interface TxnServices {
  readonly runtime: Runtime;
  readonly rpc: RegionRpc;
  readonly meta: MetaRpc;
  readonly tx: TxRpc;
  readonly maxBatchRows?: number;
  readonly intentTtlMs?: number;
  /** batchGet が 1 回の RPC で 1 つの Region に送るキーの上限 (DO の SQLite と応答の大きさを抑える)。既定 256。 */
  readonly batchGetChunkSize?: number;
  /**
   * 1 つの文が同時に待つ Region RPC の上限 (batchGet と Coprocessor)。既定 4、最大 4。
   * Worker の同時外向き接続は 6 本までなので、MetaDO・TxDO への問い合わせの分を残す。
   */
  readonly coprocessorConcurrency?: number;
  /** MetaDO の写し。同じ Worker のクライアントどうしで共有する。省けばこのクライアントだけの写しを持つ。 */
  readonly cache?: WorkerCache;
  /** 不確実性窓の幅 (ms)。Region 間の物理時計のずれに、HLC が物理時計より先に進む幅を足したもの以上にする。 */
  readonly maxClockOffsetMs?: number;
  /** 読取が、未決定の書込の決着を待つ時間の上限 (ms)。intent の期限の半分を超えない。 */
  readonly readWaitBudgetMs?: number;
  readonly faults?: TxnFaults;
}

export const DEFAULT_BATCH_GET_CHUNK_SIZE = 256;
export const MAX_REGION_CONCURRENCY = 4;
const DEFAULT_INTENT_TTL_MS = 30_000;
const DEFAULT_READ_WAIT_BUDGET_MS = 5_000;
const MAX_READ_WAIT_STEP_MS = 32;

/** 経路の取り直しの上限。待ちは倍々に伸びて頭打ちになり、合計でおよそ 15 秒まで切替を待つ。 */
const MAX_REROUTES = 64;
const MAX_REROUTE_DELAY_MS = 250;

function normalize(spans: readonly KeySpan[]) {
  const result: KeySpan[] = [];
  for (const s of [...spans].sort((a, b) => compareBytes(a.startKey, b.startKey))) {
    if (compareBytes(s.startKey, s.endKey) >= 0) continue;
    if (compareBytes(s.startKey, wholeSpace.startKey) < 0 || compareBytes(s.endKey, wholeSpace.endKey) > 0)
      throw RangeError("outside keyspace");
    const prev = result.at(-1);
    if (prev && compareBytes(prev.endKey, s.startKey) >= 0) {
      if (compareBytes(prev.endKey, s.endKey) < 0)
        result[result.length - 1] = { startKey: prev.startKey, endKey: s.endKey.slice() };
    } else result.push({ startKey: s.startKey.slice(), endKey: s.endKey.slice() });
  }
  return result;
}
function clip(spans: readonly KeySpan[], region: KeySpan) {
  const result: KeySpan[] = [];
  for (const s of spans) {
    const startKey = compareBytes(region.startKey, s.startKey) > 0 ? region.startKey : s.startKey;
    const endKey = compareBytes(region.endKey, s.endKey) < 0 ? region.endKey : s.endKey;
    if (compareBytes(startKey, endKey) < 0) result.push({ startKey, endKey });
  }
  return result;
}
function maxTs(times: HlcBytes[]) {
  return times.reduce((a, b) => (compareHlc(a, b) > 0 ? a : b));
}
function covers(outer: KeySpan, inner: KeySpan) {
  return compareBytes(outer.startKey, inner.startKey) <= 0 && compareBytes(inner.endKey, outer.endKey) <= 0;
}
const keyId = (key: Uint8Array) => {
  let s = "";
  for (const b of key) s += b.toString(16).padStart(2, "0");
  return s;
};

/**
 * 仕事の列を最大 limit 本の作業者で先頭から片付ける。仕事は処理の途中で列へ仕事を足せる (経路の取り直し)。
 * 1 つが失敗したら新しい仕事は取らず、走っている仕事が全て終わってから最初の誤りを投げる (RPC を置き去りにしない)。
 */
async function drainPool<J>(jobs: J[], limit: number, work: (job: J) => Promise<void>): Promise<void> {
  let failure: { error: unknown } | undefined;
  const worker = async () => {
    while (!failure && jobs.length) {
      try {
        await work(jobs.shift()!);
      } catch (error) {
        failure ??= { error };
      }
    }
  };
  // 足された仕事を拾う作業者が先に抜けていれば、残りの仕事のために作業者を立て直す。
  while (!failure && jobs.length) await Promise.all(Array.from({ length: Math.min(limit, jobs.length) }, worker));
  if (failure) throw failure.error;
}

export class DistributedTxnClient implements TxnClient {
  private readonly cache: WorkerCache;

  constructor(private readonly services: TxnServices) {
    const size = services.maxBatchRows ?? DEFAULT_BATCH_SIZE;
    if (!Number.isSafeInteger(size) || size < 1) throw RangeError("maxBatchRows");
    const chunk = services.batchGetChunkSize ?? DEFAULT_BATCH_GET_CHUNK_SIZE;
    if (!Number.isSafeInteger(chunk) || chunk < 1) throw RangeError("batchGetChunkSize");
    const concurrency = services.coprocessorConcurrency ?? MAX_REGION_CONCURRENCY;
    if (!Number.isSafeInteger(concurrency) || concurrency < 1 || concurrency > MAX_REGION_CONCURRENCY)
      throw RangeError("coprocessorConcurrency");
    const offset = services.maxClockOffsetMs ?? DEFAULT_MAX_CLOCK_OFFSET_MS;
    if (!Number.isSafeInteger(offset) || offset < 0) throw RangeError("maxClockOffsetMs");
    this.cache = services.cache ?? new WorkerCache(services.meta, services.runtime);
  }
  /** Worker の写しを返す。古ければ Region が断るので、正しさは損なわない。 */
  async getCatalog(opts: { fresh?: boolean } = {}) {
    return opts.fresh ? this.cache.catalog.reload() : this.cache.catalog.get();
  }

  // 写しが温まっていれば RPC を 1 つも送らない。読取時刻は、最初に触れた Region がその RPC の中で決める。
  async begin(
    opts: { readOnly?: boolean; minReadTs?: HlcBytes; behavior?: TxnBehavior } = {},
  ): Promise<TxnHandle> {
    return this.open(opts.readOnly ?? false, opts.minReadTs);
  }
  private async open(readOnly: boolean, minReadTs?: HlcBytes) {
    const { cache } = this;
    const [catalog, routes] = await Promise.all([cache.catalog.get(), cache.routes.get()]);
    const known = [minReadTs, cache.observedTs].filter((ts) => ts !== undefined);
    const floor = known.length ? maxTs(known) : undefined;
    return new DistributedTxnHandle(this.services, cache, catalog, routes, floor, readOnly);
  }

  async executeDdl(op: CatalogDdlMutation): Promise<CatalogSnapshot> {
    // カタログの変更は最新の版に対して計画する。古い写しから始めても断られるだけなので、先に取り直す。
    await this.cache.catalog.reload();
    const handle = await this.open(false);
    try {
      const plan = await this.services.meta.planDdl(op, handle.catalog.schemaEpoch);
      if (!plan) return handle.catalog;
      if (op.kind === "drop_table" || op.kind === "drop_index" || op.kind === "create_index") {
        handle.stageWrites(await ddlWrites(handle, plan.catalog));
      }
      await handle.commitDdl(plan.candidate);
      return this.cache.catalog.set(plan.catalog);
    } finally {
      await handle.rollback();
    }
  }
}

type Blocked =
  | Extract<ReadResult<never>, { status: "blocked_by_intent" }>
  | Extract<Awaited<ReturnType<MetaRpc["reserveDdl"]>>, { ok: false }>;
type Reply = { ok: true } | { status: "ok" } | Blocked;
type ReadOptions = { recordReadSpan?: boolean };
type Participant = { regionId: string; req: Omit<CommitRequest, "txId"> };
type Wanted = { key: Uint8Array; at: number[] };
/** 読取 1 件の宛先。met は、この区間の不確実性窓を調べ終えたこと。 */
interface Target {
  r: RegionDescriptor;
  met: boolean;
}
/** 同じ Region に送る点読取の束。at は values を読んだ readTs。 */
interface Bundle extends Target {
  items: Wanted[];
  attempt: number;
  values?: (Uint8Array | null)[];
  at?: HlcBytes;
}
/** 走査のうち 1 つの Region が受け持つ残り。got は手元にあってまだ渡していない 1 ページで、at に読んだもの。 */
interface Part<T> extends Target {
  spans: KeySpan[];
  resumeKey: Uint8Array | null;
  attempt: number;
  /** この区間の行を呼出元に渡し始めた。 */
  given: boolean;
  got?: { page: T } | { rerouted: true } | { error: unknown };
  at?: HlcBytes;
  next?: Promise<void>;
}

/**
 * 1 取引のハンドル (Q2)。
 *
 * - readTs は最初に触れた Region が決め、同時に不確実性窓の上端を固定する。他の Region に初めて触れる読取は窓を調べ、
 *   窓の中に版があれば、開始前に OK を返した確定かもしれないので、readTs をその版まで引き上げてから読み直す。
 * - 引き上げる前に、呼出元に渡した全ての区間がその時刻でも同じ値になることを確かめる (Read-Refresh)。まだ渡して
 *   いない値は検証せずに読み直す。変わっていた値を既に渡していれば、取引を競合で終える。
 * - 窓を調べるのは、区間ごとに初めて触れた 1 回だけでよい。その後に現れる版は、開始前に OK を返した確定ではない。
 */
class DistributedTxnHandle implements TxnHandle {
  private readonly writes: WriteOp[] = [];
  /** 呼出元に値を渡した区間。確定時に検証する。 */
  private reads: KeySpan[] = [];
  /** 同じく値を渡したが、確定時の検証を求められていない区間。 */
  private unrecorded: KeySpan[] = [];
  private readonly maxWrittenRowid = new Map<number, bigint>();
  private closed = false;

  private routes: RegionDescriptor[];
  /** 現在の readTs と、最初の readTs で決めた不確実性窓の上端。どの Region にも触れていなければ undefined。 */
  private ts?: HlcBytes;
  private limit?: HlcBytes;
  /** 初めて触れた時点の Region の時計。それより後の確定は取引の開始より後なので、以後の窓をここで打ち切る。 */
  private readonly clocks = new Map<string, HlcBytes>();
  /** readTs を決めるか引き上げる間だけ閉じる。その間は、新しい読取も値の受け渡しも始めない。 */
  private gate?: Promise<void>;
  /** allocateRowid が最後に空きを確かめたキー。直後の主キーの検査に同じ RPC を送らないために覚える。 */
  private vacant?: string;

  constructor(
    private readonly services: TxnServices,
    private readonly cache: WorkerCache,
    readonly catalog: CatalogSnapshot,
    private routeCopy: RegionDescriptor[],
    private readonly floor: HlcBytes | undefined,
    readonly readOnly: boolean,
  ) {
    this.routes = routeCopy;
  }

  /** どの Region にも触れていない間は、これから決まる readTs の下限を返す。 */
  get readTs(): HlcBytes {
    return this.ts ?? this.floor ?? hlcZero;
  }

  private checkOpen() {
    if (this.closed) throw new SqlError("transaction is closed");
  }
  private epochs(r: RegionDescriptor) {
    return { routeEpoch: r.routeEpoch, schemaEpoch: this.catalog.schemaEpoch };
  }
  private handOver(spans: readonly KeySpan[], opts: ReadOptions) {
    (opts.recordReadSpan === false ? this.unrecorded : this.reads).push(...spans);
  }

  // ---- 阻まれた要求の解決 ----

  // 確定と予約は Q2 の no-wait のまま、生きた取引に当たれば即座に中止する。待つのは読取だけで、読取は予約を持たずに
  // 待つので、互いに待ち合う輪はできない。決定済みなら、全参加者とカタログまで確定を進める。
  private async resolveBlockers(ids: readonly string[], regionId?: string, wait = false) {
    const { tx, rpc, runtime, intentTtlMs = DEFAULT_INTENT_TTL_MS } = this.services;
    const budget = Math.min(this.services.readWaitBudgetMs ?? DEFAULT_READ_WAIT_BUDGET_MS, intentTtlMs / 2);
    const giveUpAt = runtime.now() + (wait ? budget : 0);
    for (const txId of ids) {
      let out = await tx.inquireOrAbortExpired(txId, runtime.now());
      for (let step = 1; out.state === "open"; step = Math.min(step * 2, MAX_READ_WAIT_STEP_MS)) {
        if (runtime.now() >= giveUpAt) throw new ConflictError("live intent");
        await sleep(runtime, Math.ceil(step * (0.5 + runtime.random() / 2)));
        out = await tx.inquireOrAbortExpired(txId, runtime.now());
      }
      if (out.participants.length) await tx.driveFinalize(txId);
      else if (regionId) await rpc(regionId, "finalize2pc", { txId, decision: "abort" });
      else await this.services.meta.finishDdl(txId, false);
    }
  }

  private async current<T>(run: () => Promise<T>): Promise<T> {
    try {
      return await run();
    } catch (e) {
      if (e instanceof StaleSchemaError && e.actualEpoch > this.catalog.schemaEpoch) {
        // Q7 の一部適用中は公開を完了してから、古いハンドルを破棄し SQL 層に再束縛させる。
        // 既に公開済みで後続の別 DDL が open のときは ConflictError を飲み込んで StaleSchemaError を保つ。
        const id = await this.services.meta.pendingDdlTxId();
        if (id !== null) {
          try {
            await this.resolveBlockers([id]);
          } catch (resolveErr) {
            if (!(resolveErr instanceof ConflictError)) throw resolveErr;
          }
        }
        this.cache.catalog.drop((copy) => copy.schemaEpoch < e.actualEpoch);
      }
      throw e;
    }
  }
  private async resolving<T extends Reply>(run: () => Promise<T>, wait?: boolean): Promise<Exclude<T, Blocked>>;
  private async resolving(run: () => Promise<Reply>, wait = false): Promise<Exclude<Reply, Blocked>> {
    for (let attempt = 0; attempt < 32; attempt++) {
      const result = await this.current(run);
      if ("blockingTxIds" in result) await this.resolveBlockers(result.blockingTxIds, result.blockingRegionId, wait);
      else if ("blockingTxId" in result) await this.resolveBlockers([result.blockingTxId]);
      else return result;
    }
    throw new ConflictError("repeatedly blocked by intents");
  }

  // ---- 経路 ----

  // Split による拒否だけを、経路の取り直しで吸収する。それ以外の誤りはそのまま投げる。
  // 読んだ区間と未確定の書込は経路を知らないキー範囲で持つので、取り直した経路へ切り直すだけで検証対象は減らない。
  private async reroute(e: unknown, attempt: number) {
    if (!(e instanceof RetryableSplitError || e instanceof NotOwnerError)) throw e;
    if (attempt >= MAX_REROUTES) throw new ConflictError("region split in progress");
    const { runtime } = this.services;
    const before = this.routes;
    this.adopt(await this.cache.routes.renew(this.routeCopy));
    if (e instanceof NotOwnerError && this.routes.some((r) => !before.includes(r))) return;
    const base = e instanceof RetryableSplitError ? e.retryAfterMs : 1;
    const delay = Math.min(MAX_REROUTE_DELAY_MS, base * 2 ** Math.min(attempt, 8));
    await sleep(runtime, Math.ceil(delay * (0.5 + runtime.random() / 2)));
  }
  // 変わっていない Region は同じ記述子のまま残し、飛行中の仕事が自分の宛先の有無を参照で確かめられるようにする。
  private adopt(copy: RegionDescriptor[]) {
    this.routeCopy = copy;
    const known = new Map(this.routes.map((r) => [r.regionId, r]));
    const next = copy.map((r) => (known.get(r.regionId)?.routeEpoch === r.routeEpoch ? known.get(r.regionId)! : r));
    for (const r of next) {
      if (known.has(r.regionId)) continue;
      // 子の版は、親から運ばれたものか、親の時計より後のもの。親に触れた時点の時計をそのまま使える。
      const parent = this.routes.find((p) => covers(p.span, r.span));
      const clock = parent && this.clocks.get(parent.regionId);
      if (clock) this.clocks.set(r.regionId, clock);
    }
    this.routes = next;
  }
  private ownerOf(key: Uint8Array) {
    return this.routes.find((r) => contains(r.span, key))!;
  }
  private concurrency() {
    return this.services.coprocessorConcurrency ?? MAX_REGION_CONCURRENCY;
  }

  // ---- 読取時刻 ----

  // 呼ぶ側は、gate が開いていることを確かめた直後に、間に await を挟まずに呼ぶ。
  private async exclusively<T>(run: () => Promise<T>): Promise<T> {
    let open!: () => void;
    this.gate = new Promise((done) => (open = done));
    try {
      return await run();
    } finally {
      this.gate = undefined;
      open();
    }
  }
  private start({ regionId }: RegionDescriptor, ts: HlcBytes) {
    const offset = this.services.maxClockOffsetMs ?? DEFAULT_MAX_CLOCK_OFFSET_MS;
    this.ts = ts;
    this.limit = uncertaintyLimit(ts, offset);
    if (this.services.faults?.windowIgnoresLogical) {
      const { physicalMs, logical } = decodeHlc(ts);
      this.limit = encodeHlc(physicalMs + offset, logical);
    }
    this.clocks.set(regionId, ts);
  }
  /** target に初めて触れる読取が調べる窓の上端。窓が空なら undefined。 */
  private window({ r, met }: Target, at: HlcBytes): HlcBytes | undefined {
    if (met || this.services.faults?.skipUncertaintyRefresh) return undefined;
    const clock = this.clocks.get(r.regionId);
    const limit = clock && compareHlc(clock, this.limit!) < 0 ? clock : this.limit!;
    return compareHlc(limit, at) > 0 ? limit : undefined;
  }

  /**
   * 1 つの Region への読取。予約と窓の版を片付け、応答の時点でもまだ現在の readTs で読んだ値だけを返す。
   * 返した後に readTs が動くことはあるので、呼出元は値を使う直前に at を this.ts と比べる。accept は、その比較と
   * 値の受け渡しの間に何も挟まない場合に使う。
   */
  private async visit<T>(
    target: Target,
    send: (snapshot: Snapshot) => Promise<ReadResult<T>>,
    accept?: () => void,
  ): Promise<{ value: T; at: HlcBytes }> {
    for (let blocked = 0; ; ) {
      while (this.gate) await this.gate;
      this.checkOpen();
      const { r } = target;
      const at = this.ts;
      const res = at
        ? await this.current(() => send({ readTs: at, maxReadTs: this.window(target, at) }))
        : await this.exclusively(async () => {
            const first = await this.current(() => send({ minReadTs: this.floor }));
            // 予約に阻まれた場合も、この時刻で送り直す。待つのは最初に見た予約だけになる。
            this.start(r, first.readTs!);
            return first;
          });
      target.met = true;
      if (res.clockTs && !this.clocks.has(r.regionId)) this.clocks.set(r.regionId, res.clockTs);
      if (res.status === "uncertainty_bump") await this.raise(res.bumpTs);
      else if (res.status === "blocked_by_intent") {
        if (++blocked > 32) throw new ConflictError("repeatedly blocked by intents");
        await this.resolveBlockers(res.blockingTxIds, res.blockingRegionId, true);
      } else {
        while (this.gate) await this.gate;
        const readAt = at ?? res.readTs!;
        if (readAt !== this.ts) continue;
        this.checkOpen();
        accept?.();
        return { value: res.value, at: readAt };
      }
    }
  }

  private async raise(to: HlcBytes) {
    while (this.gate) await this.gate;
    const from = this.ts!;
    if (compareHlc(from, to) >= 0) return;
    await this.exclusively(async () => {
      if (!(await this.refresh(from, to))) throw new ConflictError("uncertainty refresh failed");
      this.ts = to;
    });
  }
  // 呼出元に渡した区間を、読んだ全ての Region で検証する。
  private async refresh(from: HlcBytes, to: HlcBytes): Promise<boolean> {
    this.reads = normalize(this.reads);
    this.unrecorded = normalize(this.unrecorded);
    const split = (within: readonly KeySpan[], attempt: number) =>
      this.routes.flatMap((r) => {
        const spans = clip(within, r.span);
        return spans.length ? [{ r, spans, attempt }] : [];
      });
    const jobs = split(normalize([...this.reads, ...this.unrecorded]), 0);
    let clean = true;
    await drainPool(jobs, this.concurrency(), async ({ r, spans, attempt }) => {
      if (!clean) return;
      const req = { ...this.epochs(r), readTs: from, bumpTs: to, spans };
      try {
        const { value } = await this.resolving(() => this.services.rpc(r.regionId, "refresh", req), true);
        clean &&= value;
      } catch (e) {
        await this.reroute(e, attempt);
        jobs.push(...split(spans, attempt + 1));
      }
    });
    return clean;
  }

  // ---- 書込バッファ ----

  hasStagedWrites() {
    return this.writes.length > 0;
  }
  hasStagedWritesIn(spans: readonly KeySpan[]) {
    return this.writes.some((op) => spans.some((s) => contains(s, op.key)));
  }
  stageWrites(ops: readonly WriteOp[]) {
    this.checkOpen();
    if (this.readOnly) throw new SqlError("read-only transaction");
    for (const op of ops) if (!contains(wholeSpace, op.key)) throw RangeError("outside keyspace");
    for (const op of ops) {
      this.trackRowid(op);
      this.writes.push(
        op.kind === "put"
          ? { kind: "put", key: op.key.slice(), value: op.value.slice() }
          : { kind: "delete", key: op.key.slice() },
      );
    }
  }
  createSavepoint() {
    this.checkOpen();
    return this.writes.length;
  }
  rollbackToSavepoint(marker: number) {
    this.checkOpen();
    if (!Number.isInteger(marker) || marker < 0 || marker > this.writes.length)
      throw RangeError("invalid savepoint");
    // 読んだ値による分岐は巻き戻せないので検証対象は減らさない。
    this.writes.length = marker;
    this.maxWrittenRowid.clear();
    for (const op of this.writes) this.trackRowid(op);
  }

  async allocateRowid(tableId: number) {
    this.checkOpen();
    const { rowids } = this.cache;
    const pk = this.catalog.tablesById.get(tableId)?.pkColumns[0];
    for (;;) {
      const id = await rowids.take(tableId, this.maxWrittenRowid.get(tableId));
      if (!pk) return id;
      // 他の Worker が、この範囲の値を明示して挿入していることがある。
      const value = sqlInt(id);
      const key = encodeDataRowKey(tableId, slot16Of(value, pk.collation), [value], [pk.dir], [pk.collation]);
      if ((await this.getPoint(key)) === null) {
        this.vacant = keyId(key);
        return id;
      }
      rowids.discard(tableId, id);
    }
  }

  // ---- 読取 ----

  async getPoint(key: Uint8Array, opts: ReadOptions = {}) {
    this.checkOpen();
    const spans = normalize([point(key)]);
    const op = this.writes.findLast((w) => compareBytes(w.key, key) === 0);
    if (op) return op.kind === "put" ? op.value.slice() : null;
    if (this.vacant !== undefined && this.vacant === keyId(key)) return null;
    for (let attempt = 0; ; attempt++) {
      const r = this.ownerOf(key);
      try {
        const { value } = await this.visit(
          { r, met: false },
          (snapshot) => this.services.rpc(r.regionId, "get", { ...this.epochs(r), ...snapshot, key }),
          () => this.handOver(spans, opts),
        );
        return value;
      } catch (e) {
        await this.reroute(e, attempt);
      }
    }
  }

  async batchGet(keys: readonly Uint8Array[], opts: ReadOptions = {}) {
    this.checkOpen();
    const out: (Uint8Array | null)[] = new Array<Uint8Array | null>(keys.length).fill(null);
    // 未確定書込は最後の書込が勝つ。削除は null として RPC を送らずに答える。
    const staged = new Map<string, WriteOp>();
    for (const w of this.writes) staged.set(keyId(w.key), w);
    // 同じキーは 1 度だけ尋ね、答えを全ての位置へ配る。
    const wanted = new Map<string, Wanted>();
    keys.forEach((key, i) => {
      const id = keyId(key);
      const op = staged.get(id);
      if (op) out[i] = op.kind === "put" ? op.value.slice() : null;
      else if (wanted.has(id)) wanted.get(id)!.at.push(i);
      else wanted.set(id, { key, at: [i] });
    });
    const items = [...wanted.values()];
    const spans = normalize(items.map(({ key }) => point(key)));
    const { rpc } = this.services;
    const chunkSize = this.services.batchGetChunkSize ?? DEFAULT_BATCH_GET_CHUNK_SIZE;
    // 現在の経路で Region ごとに束ね、束を chunkSize 件ずつに切る。Region の順は経路の順 (決定的)。
    const group = (items: readonly Wanted[], attempt: number, met = false) => {
      const byRegion = new Map<RegionDescriptor, Wanted[]>();
      for (const item of items) {
        const r = this.ownerOf(item.key);
        if (byRegion.has(r)) byRegion.get(r)!.push(item);
        else byRegion.set(r, [item]);
      }
      return this.routes.flatMap((r) => {
        const all = byRegion.get(r) ?? [];
        const chunks: Bundle[] = [];
        for (let i = 0; i < all.length; i += chunkSize) chunks.push({ r, items: all.slice(i, i + chunkSize), attempt, met });
        return chunks;
      });
    };
    const bundles = group(items, 0);
    // 全ての束が同じ readTs で揃うまで読み直す。揃うまで 1 件も返さないので、読み直しは呼出元から見えない。
    for (;;) {
      while (this.gate) await this.gate;
      const stale = bundles.filter((b) => !b.at || b.at !== this.ts);
      if (!stale.length) break;
      const regroup = (b: Bundle, attempt: number) => {
        const next = group(b.items, attempt, b.met);
        bundles.splice(bundles.indexOf(b), 1, ...next);
        stale.push(...next);
      };
      await drainPool(stale, this.concurrency(), async (b) => {
        // 別の束が経路を取り直していれば、送る前にこの束だけを新しい経路で束ね直す。
        if (!this.routes.includes(b.r)) return regroup(b, b.attempt);
        const req = { ...this.epochs(b.r), keys: b.items.map((w) => w.key) };
        try {
          const { value, at } = await this.visit(b, (snapshot) => rpc(b.r.regionId, "batchGet", { ...req, ...snapshot }));
          Object.assign(b, { values: value, at });
        } catch (e) {
          // Split で断られた束だけを、取り直した経路で束ね直す。他の束は元の宛先のまま進む。
          await this.reroute(e, b.attempt);
          regroup(b, b.attempt + 1);
        }
      });
    }
    this.handOver(spans, opts);
    for (const { items, values } of bundles)
      items.forEach(({ at }, i) => {
        const value = values![i] ?? null;
        at.forEach((pos, k) => (out[pos] = value && k ? value.slice() : value));
      });
    return out;
  }

  /**
   * ranges を Region の順 (reverse なら逆順) に 1 ページずつ読む。send が 1 ページを読み、advance が part を続きの位置へ
   * 進めて、続きの有無を返す。spans は、そのページを読んだときの part の区間。
   *
   * 呼出元に 1 ページでも渡すと、後から触れた Region の窓に版が見つかったときに、読み直しでは済まなくなる。
   * そこで最初のページを渡す前に全ての Region に触れ、窓の検査を終えておく。先頭から window 個までは最初のページの
   * 読取を兼ね、残りは行を運ばない probe で済ませる。手元に溜まるページは window 個を超えない。
   */
  private async *pages<T>(
    ranges: readonly KeySpan[],
    opts: ReadOptions,
    { reverse, eager }: { reverse: boolean; eager: boolean },
    send: (part: Part<T>, snapshot: Snapshot) => Promise<ReadResult<T>>,
    advance: (part: Part<T>, page: T) => boolean,
  ): AsyncGenerator<{ spans: KeySpan[]; page: T }> {
    const split = (within: readonly KeySpan[], from?: Part<T>): Part<T>[] => {
      const parts = this.routes.flatMap((r) => {
        const spans = clip(within, r.span);
        const { resumeKey = null, met = false, given = false, attempt = -1 } = from ?? {};
        return spans.length ? [{ r, spans, resumeKey, met, given, attempt: attempt + 1 }] : [];
      });
      return reverse ? parts.reverse() : parts;
    };
    // 失敗は投げずに結果として持ち、その Region の番が来たときに直列と同じ位置で扱う。
    const load = async <R>(part: Part<T>, read: (snapshot: Snapshot) => Promise<ReadResult<R>>, keep: (value: R) => void) => {
      part.got = undefined;
      try {
        const { value, at } = await this.visit(part, read);
        part.at = at;
        keep(value);
      } catch (e) {
        try {
          await this.reroute(e, part.attempt);
          part.got = { rerouted: true };
        } catch (error) {
          part.got = { error };
        }
        part.at = this.ts;
      }
    };
    const read = (part: Part<T>) => load(part, (s) => send(part, s), (page) => (part.got = { page }));
    const touch = (part: Part<T>) => {
      const req = { ...this.epochs(part.r), spans: part.spans };
      return load(part, (s) => this.services.rpc(part.r.regionId, "probe", { ...req, ...s }), () => {});
    };
    // readTs が動けば、まだ渡していないページは読み直す。経路の取り直しは part を切り直すまで残す。
    const ready = (part: Part<T>) => part.got !== undefined && ("rerouted" in part.got || part.at === this.ts);

    const window = this.concurrency();
    const queue = split(ranges);
    for (;;) {
      while (this.gate) await this.gate;
      for (let i = queue.length; i-- > 0; ) {
        const part = queue[i]!;
        if (part.got && "rerouted" in part.got) queue.splice(i, 1, ...split(part.spans, part));
      }
      const todo = [
        ...queue.slice(0, window).filter((p) => !ready(p)).map((p) => () => read(p)),
        ...queue.slice(window).filter((p) => !p.met && !ready(p)).map((p) => () => touch(p)),
      ];
      if (!todo.length) break;
      await drainPool(todo, window, (run) => run());
    }

    const prefetch = (count: number) => {
      for (const p of queue.slice(0, count))
        if (!p.next && !ready(p)) p.next = read(p).finally(() => (p.next = undefined));
    };
    try {
      while (queue.length) {
        prefetch(eager ? window : 1);
        const head = queue[0]!;
        await head.next;
        while (this.gate) await this.gate;
        if (!ready(head)) continue;
        const got = head.got!;
        if ("error" in got) throw got.error;
        if ("rerouted" in got) {
          // resumeKey は走査順の位置なので、分割後のどちらの子にも渡せる。済んだ側の子は空のページを返して終わる。
          queue.splice(0, 1, ...split(head.spans, head));
          continue;
        }
        const { spans } = head;
        if (!head.given) this.handOver(spans, opts);
        Object.assign(head, { given: true, got: undefined, attempt: 0 });
        if (!advance(head, got.page)) queue.shift();
        if (eager) prefetch(window);
        yield { spans, page: got.page };
      }
    } finally {
      // LIMIT などで途中で閉じられても、先読み中の RPC が終わるまで待ってから返す (取引の後に RPC を残さない)。
      await Promise.all(queue.map((p) => p.next));
    }
  }

  async *scanKv(
    span: KeySpan,
    opts: ReadOptions & { reverse?: boolean; limit?: number } = {},
  ): AsyncIterable<KvEntry> {
    this.checkOpen();
    const { reverse = false } = opts;
    const limit = this.services.maxBatchRows ?? DEFAULT_BATCH_SIZE;
    const order = (a: Uint8Array, b: Uint8Array) => reverse ? compareBytes(b, a) : compareBytes(a, b);
    const ops = lastWrites(this.writes)
      .filter((w) => contains(span, w.key))
      .sort((a, b) => order(a.key, b.key));
    let j = 0, remaining = opts.limit ?? Infinity;
    if (remaining <= 0) return;
    const pages = this.pages<KvEntry[]>(
      normalize([span]),
      opts,
      { reverse, eager: false },
      ({ r, spans }, snapshot) =>
        this.services.rpc(r.regionId, "scan", { ...this.epochs(r), ...snapshot, span: spans[0]!, reverse, limit }),
      (part, rows) => {
        if (rows.length < limit) return false;
        const { startKey, endKey } = part.spans[0]!;
        const last = rows.at(-1)!.key;
        const rest = reverse ? { startKey, endKey: last.slice() } : { startKey: nextKeyAfter(last), endKey };
        part.spans = [rest];
        return compareBytes(rest.startKey, rest.endKey) < 0;
      },
    );
    for await (const { spans, page: rows } of pages) {
      const done = rows.length < limit;
      // ページ末尾より先の未確定書込は次のページと比較する。同じキーでは未確定側を優先する。
      let i = 0;
      for (;;) {
        const row = rows[i];
        const op = ops[j] && (row || (done && contains(spans[0]!, ops[j]!.key))) ? ops[j] : undefined;
        if (!row && !op) break;
        const cmp = !row ? -1 : !op ? 1 : order(op.key, row.key);
        if (cmp >= 0) i++;
        if (cmp <= 0 && op) {
          j++;
          if (op.kind === "delete") continue;
          yield { key: op.key.slice(), value: op.value.slice() };
        } else yield row!;
        if (--remaining <= 0) return;
      }
    }
  }

  async *execCoprocessor<T extends CoprocessorPlanBase>(
    spans: readonly KeySpan[],
    buildPlanForRegion: (span: KeySpan) => T,
    opts: ReadOptions = {},
  ): AsyncIterable<Batch> {
    this.checkOpen();
    const ranges = normalize(spans);
    if (!ranges[0]) return;
    const { rpc, maxBatchRows } = this.services;
    const plans = new Map<RegionDescriptor, T>();
    const planFor = (r: RegionDescriptor) => {
      if (!plans.has(r)) plans.set(r, buildPlanForRegion(r.span));
      return plans.get(r)!;
    };
    const pages = this.pages<CoprocessorExecResult>(
      ranges,
      opts,
      { reverse: planFor(this.ownerOf(ranges[0].startKey)).reverse ?? false, eager: true },
      ({ r, spans: readSpans, resumeKey }, snapshot) =>
        rpc(r.regionId, "execCoprocessor", {
          ...this.epochs(r), ...snapshot, readSpans, plan: planFor(r), resumeKey, maxBatchRows,
        }),
      (part, { nextResumeKey }) => {
        part.resumeKey = nextResumeKey;
        return nextResumeKey !== null;
      },
    );
    for await (const { page } of pages) if (page.batch.rowCount) yield page.batch;
  }

  private trackRowid(op: WriteOp) {
    if (op.kind !== "put") return;
    const h = decodeDataKeyHeader(op.key);
    if (!h || h.kind !== 0) return;
    const t = this.catalog.tablesById.get(h.tableId);
    if (!t || t.rowidMode === "without_rowid") return;
    const { value } = decodeKeyValue(op.key, h.tupleOffset, t.pkColumns[0]!.dir);
    if (value?.tag === "int" && value.value > (this.maxWrittenRowid.get(t.tableId) ?? 0n))
      this.maxWrittenRowid.set(t.tableId, value.value);
  }

  // ---- 確定 ----

  async commit() {
    return this.finish();
  }
  async commitDdl(candidate: string) {
    return this.finish(candidate);
  }
  private async finish(candidate?: string) {
    this.checkOpen();
    this.closed = true;
    const writes = lastWrites(this.writes);
    this.writes.length = 0;
    if (!candidate && !writes.length) {
      if (this.ts) this.cache.observe(this.ts);
      return { commitTs: this.readTs };
    }
    // DDL も検証するのは実際に読んだ区間 (対象の表の区間) だけ。全 Region を参加者にするのは epoch の柵のためで、
    // 柵は prepare 側で全予約と排他になるので、無関係な表の更新とは競合させない (軸 B)。
    const reads = normalize(this.reads);
    const { runtime } = this.services;
    // 明示値で採番を追い越した分は不可逆な決定より前に予約する。
    if (!candidate) {
      for (const [tableId, last] of this.maxWrittenRowid) await this.cache.rowids.cover(tableId, last);
    }
    // 1PC の ID は切替を跨いで変えない。応答だけを失った適用を、同じ ID の照会で見つけるため。
    const txId = runtime.uuid();
    const giveUpAt = runtime.now() + COMMIT_RETRY_BUDGET_MS;
    let commitTs: HlcBytes | undefined;
    let unknown = false;
    for (let attempt = 0; !commitTs; attempt++) {
      const parts = this.partition(reads, writes, candidate !== undefined);
      const single = parts.length === 1 && !candidate;
      try {
        if (unknown) {
          commitTs = await this.priorCommit(txId, writes[0]!.key);
          unknown = false;
          if (commitTs) break;
        }
        commitTs = single
          ? await this.commitOne(txId, parts[0]!)
          : await this.commitMany(runtime.uuid(), parts, candidate);
      } catch (e) {
        // 退役した親は結果も消している。適用後に応答を失ったのか、届く前に退役したのかは子だけが知っている。
        if (single && e instanceof NotOwnerError && e.retiredOrUninitialized) unknown = true;
        await this.reroute(e, attempt);
        // Region が結果を残している間に限って送り直す。それを過ぎた再送は、新しい取引として 2 回目を適用し得る (Q1)。
        if (runtime.now() >= giveUpAt)
          throw unknown ? new SqlError("commit outcome is unknown", "SQLITE_IOERR") : new ConflictError("commit timed out");
      }
    }
    // 他の Region や Worker には時刻を配らない。この確定より後に始まる取引は、書込先の Region に最初に触れればその
    // 時計で、後から触れれば不確実性窓で、必ずこの確定を見る。
    this.cache.observe(commitTs);
    return { commitTs };
  }
  private partition(reads: readonly KeySpan[], writes: readonly WriteOp[], everyRegion = false) {
    return this.routes
      .map((r) => ({
        regionId: r.regionId,
        req: {
          ...this.epochs(r),
          readTs: this.ts,
          minReadTs: this.floor,
          readSpans: clip(reads, r.span),
          writeOps: writes.filter((w) => contains(r.span, w.key)),
        },
      }))
      .filter((p) => everyRegion || p.req.writeOps.length || p.req.readSpans.length);
  }
  // 確定結果は F までの WAL と共に全ての子へ渡るので、どちらの子に尋ねても同じ答えになる。
  private async priorCommit(txId: string, key: Uint8Array): Promise<HlcBytes | undefined> {
    const outcome = await this.services.rpc(this.ownerOf(key).regionId, "outcome", txId);
    return outcome?.decision === "commit" ? outcome.commitTs : undefined;
  }
  private async commitOne(txId: string, { regionId, req }: Participant): Promise<HlcBytes> {
    const { commitTs } = await this.resolving(() => this.services.rpc(regionId, "commit1pc", { ...req, txId }));
    return commitTs;
  }
  private async commitMany(txId: string, parts: Participant[], candidate?: string): Promise<HlcBytes> {
    const s = this.services;
    const expiresAtMs = s.runtime.now() + (s.intentTtlMs ?? DEFAULT_INTENT_TTL_MS);
    const epoch = this.catalog.schemaEpoch;
    await s.tx.register(
      txId,
      this.readTs,
      parts.map((p) => p.regionId),
      expiresAtMs,
      candidate !== undefined,
    );
    let commitTs: HlcBytes;
    try {
      if (candidate) await this.resolving(() => s.meta.reserveDdl(txId, epoch, candidate));
      const prepared = await Promise.all(
        parts.map((p) =>
          this.resolving(() =>
            s.rpc(p.regionId, "prepare2pc", {
              ...p.req,
              txId,
              expiresAtMs,
              newSchemaEpoch: candidate ? epoch + 1 : undefined,
            }),
          ),
        ),
      );
      commitTs = nextHlcAfter(maxTs([this.readTs, ...prepared.map((p) => p.prepTs)]));
      await s.tx.decideCommit(txId, commitTs);
    } catch (e) {
      const outcome = await s.tx.decideAbort(txId);
      await s.tx.driveFinalize(txId);
      await s.tx.forget(txId);
      if (outcome.state === "committed") return outcome.commitTs;
      throw e;
    }
    // ここからは不可逆。応答喪失時も abort に戻さず、同じ決定を再送する。
    await s.tx.driveFinalize(txId, true);
    await s.tx.forget(txId);
    return commitTs;
  }
  async rollback() {
    this.closed = true;
    this.writes.length = 0;
  }
}
