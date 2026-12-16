import { DEFAULT_BATCH_SIZE, type Batch } from "../batch";
import { compareBytes, decodeKeyValue, encodeDataRowKey, KEY_PREFIX_DATA, nextKeyAfter, slot16Of } from "../codec/key";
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
import { ConflictError, SqlError, StaleSchemaError } from "../errors";
import { compareHlc, nextHlcAfter, type HlcBytes } from "../hlc";
import { ddlWrites, header, wholeSpace } from "../meta/ddl-kv";
import type { MetaRpc } from "../meta/meta-kernel";
import { point, type ReadResult, type RegionRpc } from "../region/region-kernel";
import type { Runtime } from "../runtime";
import { lastWrites } from "../storage/mvcc-store";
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

function contains(span: KeySpan, key: Uint8Array) {
  return compareBytes(key, span.startKey) >= 0 && compareBytes(key, span.endKey) < 0;
}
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
  private async open(readOnly: boolean, minReadTs?: HlcBytes) {
    const { meta, rpc } = this.services;
    const [catalog, routes] = await Promise.all([meta.getCatalog(), meta.routes()]);
    // Q2 の共通 T を全所有者に伝える。中央 TSO を置かず、直前の別セッションの確定も含める。
    const times = await Promise.all(routes.map((r) => rpc(r.regionId, "issue")));
    if (minReadTs) times.push(nextHlcAfter(minReadTs));
    const readTs = maxTs(times);
    await Promise.all(routes.map((r) => rpc(r.regionId, "issue", readTs)));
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
class DistributedTxnHandle implements TxnHandle {
  private readonly writes: WriteOp[] = [];
  private readonly reads: KeySpan[] = [];
  private readonly maxWrittenRowid = new Map<number, bigint>();
  private closed = false;

  constructor(
    private readonly services: TxnServices,
    readonly catalog: CatalogSnapshot,
    private readonly routes: RegionDescriptor[],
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
      const key = encodeDataRowKey(slot16Of(value, pk.collation), tableId, [value], [pk.dir], [pk.collation]);
      if ((await this.getPoint(key)) === null) return id;
    }
  }

  async getPoint(key: Uint8Array, opts: ReadOptions = {}) {
    this.record([point(key)], opts);
    const op = this.writes.findLast((w) => compareBytes(w.key, key) === 0);
    if (op) return op.kind === "put" ? op.value.slice() : null;
    const r = this.routes.find((r) => contains(r.span, key))!;
    return this.read(() => this.services.rpc(r.regionId, "get", { ...this.request(r), key }));
  }

  async *scanKv(
    span: KeySpan,
    opts: ReadOptions & { reverse?: boolean; limit?: number } = {},
  ): AsyncIterable<KvEntry> {
    const ranges = this.record([span], opts);
    const { reverse } = opts;
    const limit = this.services.maxBatchRows ?? DEFAULT_BATCH_SIZE;
    const order = (a: Uint8Array, b: Uint8Array) => reverse ? compareBytes(b, a) : compareBytes(a, b);
    const overlay = lastWrites(this.writes).sort((a, b) => order(a.key, b.key));
    let remaining = opts.limit ?? Infinity;
    for (const r of reverse ? [...this.routes].reverse() : this.routes) {
      if (remaining <= 0) return;
      const [part] = clip(ranges, r.span);
      if (!part) continue;
      const ops = overlay.filter((w) => contains(part, w.key));
      let j = 0, { startKey, endKey } = part;
      for (;;) {
        const req = { ...this.request(r), span: { startKey, endKey }, reverse, limit };
        const rows = await this.read(() => this.services.rpc(r.regionId, "scan", req));
        if (rows.length) {
          const last = rows.at(-1)!.key;
          if (reverse) endKey = last.slice();
          else startKey = nextKeyAfter(last);
        }
        const done = rows.length < limit || compareBytes(startKey, endKey) >= 0;
        // ページ末尾より先の未確定書込は次のページと比較する。同じキーでは未確定側を優先する。
        let i = 0;
        while (i < rows.length || (done && j < ops.length)) {
          const row = rows[i], op = ops[j];
          const cmp = !row ? -1 : !op ? 1 : order(op.key, row.key);
          if (cmp >= 0) i++;
          if (cmp <= 0 && op) {
            j++;
            if (op.kind === "delete") continue;
            yield { key: op.key.slice(), value: op.value.slice() };
          } else yield row!;
          if (--remaining <= 0) return;
        }
        if (done) break;
      }
    }
  }

  async *execCoprocessor<T extends CoprocessorPlanBase>(
    spans: readonly KeySpan[],
    buildPlanForRegion: (span: KeySpan) => T,
    opts: ReadOptions = {},
  ): AsyncIterable<Batch> {
    const ranges = this.record(spans, opts);
    const parts = this.routes.flatMap((r) => {
      const readSpans = clip(ranges, r.span);
      return readSpans.length ? [{ r, readSpans, plan: buildPlanForRegion(r.span) }] : [];
    });
    if (parts[0]?.plan.reverse) parts.reverse();
    for (const { r, readSpans, plan } of parts) {
      let resumeKey: Uint8Array | null = null;
      do {
        const req = { ...this.request(r), readSpans, plan, resumeKey, maxBatchRows: this.services.maxBatchRows };
        const page: CoprocessorExecResult = await this.read(() =>
          this.services.rpc(r.regionId, "execCoprocessor", req),
        );
        if (page.batch.rowCount) yield page.batch;
        resumeKey = page.nextResumeKey;
      } while (resumeKey);
    }
  }

  private trackRowid(op: WriteOp) {
    if (op.kind !== "put" || op.key[0] !== KEY_PREFIX_DATA) return;
    const h = header(op.key);
    if (!h || h.indexId !== 0) return;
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
    const reads = normalize(candidate ? [wholeSpace] : this.reads);
    const s = this.services,
      txId = s.runtime.uuid();
    const parts = this.routes
      .map((r) => ({
        regionId: r.regionId,
        req: {
          ...this.request(r),
          txId,
          readSpans: clip(reads, r.span),
          writeOps: writes.filter((w) => contains(r.span, w.key)),
        },
      }))
      .filter((p) => p.req.writeOps.length || p.req.readSpans.length);
    // 明示値で採番を追い越した分は不可逆な決定より前に予約する。
    if (!candidate) {
      for (const [tableId, last] of this.maxWrittenRowid) await s.meta.bumpRowidCounter(tableId, last);
    }
    if (parts.length === 1 && !candidate) {
      const p = parts[0]!;
      const { commitTs } = await this.resolving(() => s.rpc(p.regionId, "commit1pc", p.req));
      return { commitTs };
    }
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
      if (outcome.state === "committed") return { commitTs: outcome.commitTs };
      throw e;
    }
    // ここからは不可逆。応答喪失時も abort に戻さず、同じ決定を再送する。
    await s.tx.driveFinalize(txId, true);
    await s.tx.forget(txId);
    return { commitTs };
  }
  async rollback() {
    this.closed = true;
    this.writes.length = 0;
  }
}
