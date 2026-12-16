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
import { compareHlc, nextHlcAfter, type HlcBytes } from "../hlc";
import { ddlWrites, wholeSpace } from "../meta/ddl-kv";
import type { MetaRpc } from "../meta/meta-kernel";
import { point, type CommitRequest, type ReadResult, type RegionRpc } from "../region/region-kernel";
import { sleep, type Runtime } from "../runtime";
import { inSpan as contains, lastWrites } from "../storage/mvcc-store";
import { sqlInt } from "../value";
import type { TxRpc } from "./txdo";

export interface TxnServices {
  readonly runtime: Runtime;
  readonly rpc: RegionRpc;
  readonly meta: MetaRpc;
  readonly tx: TxRpc;
  readonly maxBatchRows?: number;
  readonly intentTtlMs?: number;
}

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

export class DistributedTxnClient implements TxnClient {
  constructor(private readonly services: TxnServices) {
    const size = services.maxBatchRows ?? DEFAULT_BATCH_SIZE;
    if (!Number.isSafeInteger(size) || size < 1) throw RangeError("maxBatchRows");
  }
  async getCatalog() {
    return this.services.meta.getCatalog();
  }

  async begin(
    opts: { readOnly?: boolean; minReadTs?: HlcBytes; behavior?: TxnBehavior } = {},
  ): Promise<TxnHandle> {
    return this.open(opts.readOnly ?? false, opts.minReadTs);
  }
  // Region には 1 度も触れない。別セッションの確定が必ず見えることは、確定を応答する前に MetaDO へ
  // 伝えた時刻の下限が保証し、直列化可能性は、読んだ Region が読取のたびに readTs を吸収して保証する。
  private async open(readOnly: boolean, minReadTs?: HlcBytes) {
    const { readTs, catalog, routes } = await this.services.meta.begin(minReadTs);
    return new DistributedTxnHandle(this.services, catalog, routes, readTs, readOnly);
  }

  async executeDdl(op: CatalogDdlMutation): Promise<CatalogSnapshot> {
    const handle = await this.open(false);
    try {
      const plan = await this.services.meta.planDdl(op, handle.catalog.schemaEpoch);
      if (!plan) return handle.catalog;
      if (op.kind === "drop_table" || op.kind === "drop_index" || op.kind === "create_index") {
        handle.stageWrites(await ddlWrites(handle, plan.catalog));
      }
      await handle.commitDdl(plan.candidate);
      return plan.catalog;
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
class DistributedTxnHandle implements TxnHandle {
  private readonly writes: WriteOp[] = [];
  private readonly reads: KeySpan[] = [];
  private readonly maxWrittenRowid = new Map<number, bigint>();
  private closed = false;

  constructor(
    private readonly services: TxnServices,
    readonly catalog: CatalogSnapshot,
    private routes: RegionDescriptor[],
    readonly readTs: HlcBytes,
    readonly readOnly: boolean,
  ) {}

  private checkOpen() {
    if (this.closed) throw new SqlError("transaction is closed");
  }
  private record(spans: readonly KeySpan[], opts: ReadOptions) {
    this.checkOpen();
    const normalized = normalize(spans);
    if (opts.recordReadSpan !== false) this.reads.push(...normalized);
    return normalized;
  }
  private request(r: RegionDescriptor) {
    return { readTs: this.readTs, routeEpoch: r.routeEpoch, schemaEpoch: this.catalog.schemaEpoch };
  }

  // Q2 の no-wait。生きた取引を待たず、決定済みなら全参加者とカタログまで確定を進める。
  private async resolveBlockers(ids: readonly string[], regionId?: string) {
    const { tx, rpc, runtime } = this.services;
    for (const txId of ids) {
      const out = await tx.inquireOrAbortExpired(txId, runtime.now());
      if (out.state === "open") throw new ConflictError("live intent");
      if (out.participants.length) await tx.driveFinalize(txId);
      else if (regionId) await rpc(regionId, "finalize2pc", { txId, decision: "abort" });
      else await this.services.meta.finishDdl(txId, false);
    }
  }

  private async resolving<T extends Reply>(run: () => Promise<T>): Promise<Exclude<T, Blocked>>;
  private async resolving(run: () => Promise<Reply>): Promise<Exclude<Reply, Blocked>> {
    for (let attempt = 0; attempt < 32; attempt++) {
      let result;
      try {
        result = await run();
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
        }
        throw e;
      }
      if ("blockingTxIds" in result) await this.resolveBlockers(result.blockingTxIds, result.blockingRegionId);
      else if ("blockingTxId" in result) await this.resolveBlockers([result.blockingTxId]);
      else return result;
    }
    throw new ConflictError("repeatedly blocked by intents");
  }

  private async read<T>(run: () => Promise<ReadResult<T>>): Promise<T> {
    const result = await this.resolving(() => {
      this.checkOpen();
      return run();
    });
    return result.value;
  }

  // Split による拒否だけを、経路の取り直しで吸収する。それ以外の誤りはそのまま投げる。
  // 読んだ区間と未確定の書込は経路を知らないキー範囲で持つので、取り直した経路へ切り直すだけで検証対象は減らない。
  private async reroute(e: unknown, attempt: number) {
    if (!(e instanceof RetryableSplitError || e instanceof NotOwnerError)) throw e;
    if (attempt >= MAX_REROUTES) throw new ConflictError("region split in progress");
    const { meta, runtime } = this.services;
    const before = this.routes.map((r) => r.regionId).join();
    this.routes = await meta.routes();
    if (e instanceof NotOwnerError && before !== this.routes.map((r) => r.regionId).join()) return;
    const base = e instanceof RetryableSplitError ? e.retryAfterMs : 1;
    const delay = Math.min(MAX_REROUTE_DELAY_MS, base * 2 ** Math.min(attempt, 8));
    await sleep(runtime, Math.ceil(delay * (0.5 + runtime.random() / 2)));
  }
  // 1 回の RPC を、その時点の経路で宛先と区間を選び直しながら送る。locate は再送のたびに呼ばれる。
  private async routed<L extends { r: RegionDescriptor }, T>(
    locate: () => L,
    send: (target: L) => Promise<ReadResult<T>>,
  ): Promise<L & { value: T }> {
    for (let attempt = 0; ; attempt++) {
      const target = locate();
      try {
        return { ...target, value: await this.read(() => send(target)) };
      } catch (e) {
        await this.reroute(e, attempt);
      }
    }
  }
  private ownerOf(key: Uint8Array) {
    return this.routes.find((r) => contains(r.span, key))!;
  }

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
    const pk = this.catalog.tablesById.get(tableId)?.pkColumns[0];
    for (;;) {
      const id = await this.services.meta.allocateRowidBlock(
        tableId, 1, this.maxWrittenRowid.get(tableId), this.services.runtime.uuid(),
      );
      if (!pk) return id;
      const value = sqlInt(id);
      const key = encodeDataRowKey(tableId, slot16Of(value, pk.collation), [value], [pk.dir], [pk.collation]);
      if ((await this.getPoint(key)) === null) return id;
    }
  }

  async getPoint(key: Uint8Array, opts: ReadOptions = {}) {
    this.record([point(key)], opts);
    const op = this.writes.findLast((w) => compareBytes(w.key, key) === 0);
    if (op) return op.kind === "put" ? op.value.slice() : null;
    const { value } = await this.routed(
      () => ({ r: this.ownerOf(key) }),
      ({ r }) => this.services.rpc(r.regionId, "get", { ...this.request(r), key }),
    );
    return value;
  }

  async *scanKv(
    span: KeySpan,
    opts: ReadOptions & { reverse?: boolean; limit?: number } = {},
  ): AsyncIterable<KvEntry> {
    const ranges = this.record([span], opts);
    const { reverse } = opts;
    const limit = this.services.maxBatchRows ?? DEFAULT_BATCH_SIZE;
    const order = (a: Uint8Array, b: Uint8Array) => reverse ? compareBytes(b, a) : compareBytes(a, b);
    if (!ranges[0]) return;
    let { startKey, endKey } = ranges[0];
    const ops = lastWrites(this.writes)
      .filter((w) => contains(span, w.key))
      .sort((a, b) => order(a.key, b.key));
    let j = 0, remaining = opts.limit ?? Infinity;
    // 残りの区間の先頭を持つ Region へ 1 ページずつ尋ねる。ページの間に分割されても、続きの位置から切り直すだけでよい。
    while (remaining > 0 && compareBytes(startKey, endKey) < 0) {
      const rest: KeySpan = { startKey, endKey };
      const { part, value: rows } = await this.routed(
        () => {
          const r = reverse
            ? this.routes.find(
                ({ span }) => compareBytes(span.startKey, rest.endKey) < 0 && compareBytes(rest.endKey, span.endKey) <= 0,
              )!
            : this.ownerOf(rest.startKey);
          return { r, part: clip([rest], r.span)[0]! };
        },
        ({ r, part }) => this.services.rpc(r.regionId, "scan", { ...this.request(r), span: part, reverse, limit }),
      );
      const done = rows.length < limit;
      const last = rows.at(-1)?.key;
      if (reverse) endKey = done ? part.startKey : last!.slice();
      else startKey = done ? part.endKey : nextKeyAfter(last!);
      // ページ末尾より先の未確定書込は次のページと比較する。同じキーでは未確定側を優先する。
      let i = 0;
      for (;;) {
        const row = rows[i];
        const op = ops[j] && (row || (done && contains(part, ops[j]!.key))) ? ops[j] : undefined;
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
    const ranges = this.record(spans, opts);
    const { rpc, maxBatchRows } = this.services;
    type Part = { r: RegionDescriptor; readSpans: KeySpan[]; plan: T; resumeKey: Uint8Array | null };
    const partition = (within: readonly KeySpan[], resumeKey: Uint8Array | null): Part[] => {
      const parts = this.routes.flatMap((r) => {
        const readSpans = clip(within, r.span);
        return readSpans.length ? [{ r, readSpans, plan: buildPlanForRegion(r.span), resumeKey }] : [];
      });
      return parts[0]?.plan.reverse ? parts.reverse() : parts;
    };
    const queue = partition(ranges, null);
    for (let attempt = 0; queue.length; ) {
      const { r, readSpans, plan, resumeKey } = queue[0]!;
      let page: CoprocessorExecResult;
      try {
        const req = { ...this.request(r), readSpans, plan, resumeKey, maxBatchRows };
        page = await this.read(() => rpc(r.regionId, "execCoprocessor", req));
      } catch (e) {
        await this.reroute(e, attempt++);
        // resumeKey は走査順の位置なので、分割後のどちらの子にも渡せる。済んだ側の子は空のページを返して終わる。
        // まだ始めていない Region の分割は、順番が来て断られたときに切り直す。
        queue.splice(0, 1, ...partition(readSpans, resumeKey));
        continue;
      }
      attempt = 0;
      if (page.nextResumeKey) queue[0] = { r, readSpans, plan, resumeKey: page.nextResumeKey };
      else queue.shift();
      if (page.batch.rowCount) yield page.batch;
    }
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
    if (!candidate && !writes.length) return { commitTs: this.readTs };
    // DDL も検証するのは実際に読んだ区間 (対象の表の区間) だけ。全 Region を参加者にするのは epoch の柵のためで、
    // 柵は prepare 側で全予約と排他になるので、無関係な表の更新とは競合させない (軸 B)。
    const reads = normalize(this.reads);
    const { meta, runtime } = this.services;
    // 明示値で採番を追い越した分は不可逆な決定より前に予約する。
    if (!candidate) {
      for (const [tableId, last] of this.maxWrittenRowid) await meta.bumpRowidCounter(tableId, last);
    }
    // 1PC の ID は切替を跨いで変えない。応答だけを失った適用を、同じ ID の照会で見つけるため。
    const txId = runtime.uuid();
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
      }
    }
    // この後に始まる全ての取引が commitTs 以上の時刻で読めるようにしてから、初めて応答する。
    await meta.witnessCommit(commitTs);
    return { commitTs };
  }
  private partition(reads: readonly KeySpan[], writes: readonly WriteOp[], everyRegion = false) {
    return this.routes
      .map((r) => ({
        regionId: r.regionId,
        req: {
          ...this.request(r),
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
    const expiresAtMs = s.runtime.now() + (s.intentTtlMs ?? 30_000);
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
