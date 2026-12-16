import type { Batch } from "../batch";
import { compareBytes, encodeDataRowKey, slot16Of } from "../codec/key";
import { decodeRow } from "../codec/row";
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
import { ConflictError, SqlError } from "../errors";
import { compareHlc, nextHlcAfter, type HlcBytes } from "../hlc";
import { ddlWrites, header, wholeSpace } from "../meta/ddl-kv";
import type { MetaKernel } from "../meta/meta-kernel";
import { point, type ReadResult, type RegionRpc } from "../region/region-kernel";
import type { Runtime } from "../runtime";
import { lastWrites } from "../storage/mvcc-store";
import { sqlInt } from "../value";
import { deliver, type TxDO } from "./txdo";

export interface TxnServices {
  readonly runtime: Runtime;
  readonly rpc: RegionRpc;
  readonly meta: MetaKernel;
  readonly tx: TxDO;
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
  constructor(private readonly services: TxnServices) {}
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
    const catalog = meta.getCatalog(),
      routes = meta.routes();
    // Q2 の共通 T を全所有者に伝える。中央 TSO を置かず、直前の別セッションの確定も含める。
    const times = await Promise.all(routes.map((r) => deliver(() => rpc(r.regionId, "issue"))));
    if (minReadTs) times.push(nextHlcAfter(minReadTs));
    const readTs = maxTs(times);
    await Promise.all(routes.map((r) => deliver(() => rpc(r.regionId, "issue", readTs))));
    return new DistributedTxnHandle(this.services, catalog, routes, readTs, readOnly);
  }

  async executeDdl(op: CatalogDdlMutation): Promise<CatalogSnapshot> {
    const handle = await this.open(false);
    try {
      const plan = this.services.meta.planDdl(op, handle.catalog.schemaEpoch);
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

type ReadOptions = { recordReadSpan?: boolean };
class DistributedTxnHandle implements TxnHandle {
  private readonly writes: WriteOp[] = [];
  private readonly reads: KeySpan[] = [];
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

  private async read<T>(run: () => Promise<ReadResult<T>>): Promise<T> {
    const s = this.services;
    for (let retry = 0; retry < 4; retry++) {
      this.checkOpen();
      const result = await deliver(run);
      if (result.status === "ok") return result.value;
      for (const txId of result.blockingTxIds) {
        const out = s.tx.inquireOrAbortExpired(txId, s.runtime.now());
        if (out.state === "open") throw new ConflictError("live write intent");
        if (out.participants.length) await s.tx.driveFinalize(txId, s.rpc, s.meta);
        else await deliver(() => s.rpc(result.blockingRegionId, "finalize2pc", { txId, decision: "abort" }));
      }
    }
    throw new ConflictError("read repeatedly blocked");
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
    for (const op of ops)
      this.writes.push(
        op.kind === "put"
          ? { kind: "put", key: op.key.slice(), value: op.value.slice() }
          : { kind: "delete", key: op.key.slice() },
      );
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
  }

  async allocateRowid(tableId: number) {
    this.checkOpen();
    const pk = this.catalog.tablesById.get(tableId)?.pkColumns[0];
    for (;;) {
      const id = this.services.meta.allocateRowidBlock(tableId, 1);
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
    const overlay = lastWrites(this.writes);
    let remaining = opts.limit ?? Infinity;
    const routes = opts.reverse ? [...this.routes].reverse() : this.routes;
    for (const r of routes) {
      if (remaining <= 0) return;
      const [part] = clip(ranges, r.span);
      if (!part) continue;
      const ops = overlay.filter((w) => contains(part, w.key));
      // 削除で穴が開く分を余計に読む。上限を適用するのは重ね合わせた後。
      const limit = opts.limit === undefined ? undefined : remaining + ops.length;
      const rows = await this.read(() =>
        this.services.rpc(r.regionId, "scan", { ...this.request(r), span: part, reverse: opts.reverse, limit }),
      );
      const merged = new Map(rows.map((row) => [row.key.join(","), row]));
      for (const op of ops) {
        const k = op.key.join(",");
        if (op.kind === "delete") merged.delete(k);
        else merged.set(k, { key: op.key.slice(), value: op.value.slice() });
      }
      const sorted = [...merged.values()].sort((a, b) => compareBytes(a.key, b.key));
      for (const row of opts.reverse ? sorted.reverse() : sorted) {
        if (remaining-- <= 0) return;
        yield row;
      }
    }
  }

  async *execCoprocessor<T extends CoprocessorPlanBase>(
    spans: readonly KeySpan[],
    buildPlanForRegion: (span: KeySpan) => T,
    opts: ReadOptions = {},
  ): AsyncIterable<Batch> {
    const ranges = this.record(spans, opts);
    for (const r of this.routes) {
      const readSpans = clip(ranges, r.span);
      if (!readSpans.length) continue;
      const plan = buildPlanForRegion(r.span);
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

  // 明示 IPK で採番を追い越すときも、決定後の例外で確定結果を曖昧にしないよう先に予約する。
  private reserveRowids(ops: readonly WriteOp[]) {
    const max = new Map<number, bigint>();
    for (const op of ops) {
      if (op.kind !== "put") continue;
      const h = header(op.key);
      if (!h || h.indexId !== 0) continue;
      const t = this.catalog.tablesById.get(h.tableId);
      if (!t || t.rowidMode === "without_rowid") continue;
      const v = decodeRow(op.value)[t.pkColumns[0]!.slotIndex];
      if (v?.tag === "int" && v.value > (max.get(t.tableId) ?? 0n)) max.set(t.tableId, v.value);
    }
    for (const [tableId, last] of max) this.services.meta.bumpRowidCounter(tableId, last);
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
    if (!candidate) this.reserveRowids(writes);
    if (parts.length === 1 && !candidate) {
      const p = parts[0]!;
      return deliver(() => s.rpc(p.regionId, "commit1pc", p.req));
    }
    const expiresAtMs = s.runtime.now() + (s.intentTtlMs ?? 30_000);
    const epoch = this.catalog.schemaEpoch;
    s.tx.register(
      txId,
      this.readTs,
      parts.map((p) => p.regionId),
      expiresAtMs,
      candidate !== undefined,
    );
    let commitTs: HlcBytes;
    try {
      if (candidate) s.meta.reserveDdl(txId, epoch, candidate);
      const prepared = await Promise.all(
        parts.map((p) =>
          deliver(() =>
            s.rpc(p.regionId, "prepare2pc", {
              ...p.req,
              expiresAtMs,
              newSchemaEpoch: candidate ? epoch + 1 : undefined,
            }),
          ),
        ),
      );
      commitTs = nextHlcAfter(maxTs([this.readTs, ...prepared.map((p) => p.prepTs)]));
      s.tx.decideCommit(txId, commitTs);
    } catch (e) {
      const outcome = s.tx.decideAbort(txId);
      await s.tx.driveFinalize(txId, s.rpc, s.meta);
      s.tx.forget(txId);
      if (outcome.state === "committed") return { commitTs: outcome.commitTs };
      throw e;
    }
    // ここからは不可逆。応答喪失時も abort に戻さず、同じ決定を再送する。
    await s.tx.driveFinalize(txId, s.rpc, s.meta, true);
    s.tx.forget(txId);
    return { commitTs };
  }
  async rollback() {
    this.closed = true;
    this.writes.length = 0;
  }
}
