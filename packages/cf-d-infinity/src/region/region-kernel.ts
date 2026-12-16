import { compareBytes, nextKeyAfter } from "../codec/key";
import type {
  CoprocessorExecResult,
  CoprocessorReq,
  CoprocessorRunner,
  KeySpan,
  KvEntry,
  KvScanReq,
  RegionDescriptor,
  WriteOp,
} from "../contracts/phase1";
import { ConflictError, NotOwnerError, StaleSchemaError } from "../errors";
import { compareHlc, HlcClock, type Clock, type HlcBytes } from "../hlc";
import type { SqliteKvBackend } from "../storage/backend";
import { decodeBatch, encodeBatch, lastWrites, MvccStore, type StorageFaults } from "../storage/mvcc-store";

export interface RegionFaults extends StorageFaults {
  noReadIntent?: boolean;
  noHlcCeiling?: boolean;
  noEmptyCheck?: boolean;
  readThroughIntent?: boolean;
}
export interface RegionOptions {
  faults?: RegionFaults;
  genMaxBatches?: number;
  coprocessorRunner?: CoprocessorRunner;
}
interface Epoch {
  routeEpoch: number;
  schemaEpoch: number;
}
export interface CommitRequest extends Epoch {
  txId: string;
  readTs: HlcBytes;
  readSpans: readonly KeySpan[];
  writeOps: readonly WriteOp[];
}
export interface PrepareRequest extends CommitRequest {
  expiresAtMs: number;
  newSchemaEpoch?: number;
}
export type Decision = { decision: "commit"; commitTs: HlcBytes } | { decision: "abort" };
interface IntentBlockers {
  status: "blocked_by_intent";
  blockingTxIds: string[];
  blockingRegionId: string;
}
export type ReadResult<T> = { status: "ok"; value: T } | IntentBlockers;
type WriteResult<T> = ({ ok: true } & T) | ({ ok: false } & IntentBlockers);

export const point = (key: Uint8Array): KeySpan => ({ startKey: key, endKey: nextKeyAfter(key) });

// 入口から永続化まで同期実行する。別 DO の決定照会は必ず呼出元に戻して行う。
export class RegionKernel {
  readonly store: MvccStore;
  private hlc: HlcClock;
  private readonly faults: RegionFaults;
  private readonly owner: RegionDescriptor;

  constructor(
    private readonly db: SqliteKvBackend,
    descriptor: RegionDescriptor,
    private readonly clock: Clock,
    private readonly options: RegionOptions = {},
  ) {
    this.store = new MvccStore(db, options);
    this.faults = options.faults ?? {};
    db.transactionSync(() => {
      if (this.store.meta("retired")) return;
      if (this.store.meta("region_span") === undefined) {
        const { startKey, endKey } = descriptor.span;
        this.store.setMeta("region_span", JSON.stringify([Array.from(startKey), Array.from(endKey)]));
        this.store.setMeta("region_id", descriptor.regionId);
        this.store.setMeta("route_epoch", descriptor.routeEpoch);
        this.store.setMeta("schema_epoch", 1);
      }
      db.exec(
        "CREATE TABLE IF NOT EXISTS prepared(tx_id TEXT PRIMARY KEY, prep_ts BLOB NOT NULL, next_epoch INTEGER)",
      );
      db.exec(`CREATE TABLE IF NOT EXISTS intents(tx_id TEXT, kind TEXT, start_key BLOB, end_key BLOB,
        prep_ts BLOB, mutations_blob BLOB, expires_at_ms INTEGER, PRIMARY KEY(tx_id,kind,start_key,end_key))`);
      db.exec("CREATE INDEX IF NOT EXISTS by_span ON intents(start_key,end_key)");
      db.exec("CREATE TABLE IF NOT EXISTS ended_txns(tx_id TEXT PRIMARY KEY, outcome TEXT, commit_ts BLOB)");
    });
    const span = this.store.meta("region_span");
    if (span) {
      const [start, end] = JSON.parse(span as string);
      this.owner = {
        regionId: this.store.meta("region_id") as string,
        routeEpoch: this.store.meta("route_epoch") as number,
        span: { startKey: new Uint8Array(start), endKey: new Uint8Array(end) },
      };
      if (descriptor.regionId !== this.owner.regionId)
        throw new NotOwnerError(descriptor.regionId, descriptor.routeEpoch);
    } else this.owner = descriptor;
    this.hlc = this.loadClock();
  }

  private loadClock() {
    return new HlcClock(
      this.clock,
      this.faults.noHlcCeiling
        ? {}
        : {
            initialCeilingMs: this.store.meta("hlc_ceiling_ms") as number,
            persistCeiling: (ms) => this.store.setMeta("hlc_ceiling_ms", ms),
          },
    );
  }
  private atomic<T>(fn: () => T): T {
    const ceiling = this.hlc.ceiling();
    try {
      return this.db.transactionSync(fn);
    } catch (e) {
      // 上限更新も撤回された場合、メモリだけで未永続の上限を再利用しない。
      if (ceiling !== this.hlc.ceiling()) this.hlc = this.loadClock();
      throw e;
    }
  }

  private active() {
    if (this.store.meta("retired") !== 0)
      throw new NotOwnerError(this.owner.regionId, this.owner.routeEpoch, "region retired", true);
  }
  issue(at?: HlcBytes) {
    this.active();
    return at ? this.hlc.observe(at) : this.hlc.issue();
  }
  current() {
    this.active();
    return this.hlc.current();
  }
  get schemaEpoch() {
    return this.store.meta("schema_epoch") as number;
  }

  private check(req: Epoch, spans: readonly KeySpan[]) {
    this.active();
    const { span, regionId, routeEpoch } = this.owner;
    if (
      req.routeEpoch !== routeEpoch ||
      spans.some(
        (s) =>
          compareBytes(s.startKey, s.endKey) >= 0 ||
          compareBytes(s.startKey, span.startKey) < 0 ||
          compareBytes(s.endKey, span.endKey) > 0,
      )
    ) {
      throw new NotOwnerError(regionId, routeEpoch);
    }
    if (req.schemaEpoch !== this.schemaEpoch) throw new StaleSchemaError(req.schemaEpoch, this.schemaEpoch);
  }

  private blockers(spans: readonly KeySpan[], exclusive: boolean): string[] {
    const ids = new Set<string>();
    for (const s of spans) {
      const rows = this.db.exec(
        `SELECT tx_id FROM intents WHERE start_key<? AND end_key>? ${exclusive ? "" : "AND kind='write'"}`,
        s.endKey,
        s.startKey,
      );
      for (const row of rows) ids.add(row.tx_id as string);
    }
    return [...ids];
  }

  private read<T>(req: Epoch & { readTs: HlcBytes }, spans: readonly KeySpan[], fn: () => T): ReadResult<T> {
    this.check(req, spans);
    this.store.assertReadable(req.readTs);
    const blockingTxIds = this.faults.readThroughIntent ? [] : this.blockers(spans, false);
    if (blockingTxIds.length)
      return { status: "blocked_by_intent", blockingRegionId: this.owner.regionId, blockingTxIds };
    this.hlc.observe(req.readTs);
    return { status: "ok", value: fn() };
  }
  get(req: Epoch & { readTs: HlcBytes; key: Uint8Array }) {
    return this.read(req, [point(req.key)], () => this.store.get(req.key, req.readTs));
  }
  scan(req: KvScanReq & Epoch) {
    return this.read(req, [req.span], () => {
      const entries: KvEntry[] = [];
      const cur = this.store.openCursor(req.span, req.readTs, req.reverse);
      try {
        while (entries.length < (req.limit ?? Infinity)) {
          const row = cur.next();
          if (!row) break;
          entries.push(row);
        }
      } finally {
        cur.close();
      }
      return entries;
    });
  }
  execCoprocessor(req: CoprocessorReq & Epoch): ReadResult<CoprocessorExecResult> {
    return this.read(req, req.readSpans, () => {
      const runner = this.options.coprocessorRunner;
      if (!runner) throw Error("missing coprocessor runner");
      const res = runner(this.store, req.readSpans, req.readTs, req.plan, req.resumeKey ?? null, req.maxBatchRows);
      if (res.batch.selection !== undefined) throw Error("coprocessor batch is not compacted");
      return res;
    });
  }

  private validate(req: CommitRequest, writes: KeySpan[], ddl = false): WriteResult<{ ts: HlcBytes }> {
    // DDL は全予約と排他。空の DDL も next_epoch だけで後続の書込を止める。
    const fences = this.db.exec("SELECT tx_id FROM prepared" + (ddl ? "" : " WHERE next_epoch IS NOT NULL"));
    const ids = new Set(fences.map((r) => r.tx_id as string));
    if (!ddl) {
      for (const id of this.blockers(writes, true)) ids.add(id);
      for (const id of this.blockers(req.readSpans, false)) ids.add(id);
    }
    if (ids.size)
      return { ok: false, status: "blocked_by_intent", blockingTxIds: [...ids], blockingRegionId: this.owner.regionId };
    const ts = this.hlc.observe(req.readTs);
    for (const span of req.readSpans) {
      if (this.faults.noEmptyCheck) {
        const cur = this.store.openCursor(span, req.readTs);
        try {
          if (!cur.next()) continue;
        } finally {
          cur.close();
        }
      }
      if (this.store.changedSince(span, req.readTs)) throw new ConflictError("read span changed");
    }
    for (const span of writes) {
      if (this.store.changedSince(span, req.readTs)) throw new ConflictError("write key changed");
    }
    return { ok: true, ts };
  }

  private ended(txId: string): Decision | undefined {
    const row = this.db.exec("SELECT * FROM ended_txns WHERE tx_id=?", txId)[0];
    if (!row) return;
    if (row.outcome === "abort") return { decision: "abort" };
    const commitTs = row.commit_ts as HlcBytes;
    this.hlc.witnessCommitted(commitTs);
    return { decision: "commit", commitTs };
  }

  private finish(txId: string, result: Decision) {
    this.db.exec(
      "INSERT INTO ended_txns VALUES(?,?,?)",
      txId,
      result.decision,
      result.decision === "commit" ? result.commitTs : null,
    );
    return result;
  }

  commit1pc(req: CommitRequest): WriteResult<{ commitTs: HlcBytes }> {
    return this.atomic(() => {
      this.active();
      const prior = this.ended(req.txId);
      if (prior?.decision === "commit") return { ok: true, commitTs: prior.commitTs };
      if (prior || this.prepared(req.txId)) throw new ConflictError("transaction already registered");
      const writes = req.writeOps.map((op) => point(op.key));
      this.check(req, [...req.readSpans, ...writes]);
      const check = this.validate(req, writes);
      if (!check.ok) return check;
      const commitTs = check.ts;
      this.store.installInTransaction(commitTs, req.writeOps);
      this.finish(req.txId, { decision: "commit", commitTs });
      return { ok: true, commitTs };
    });
  }

  private prepared(txId: string) {
    return this.db.exec("SELECT * FROM prepared WHERE tx_id=?", txId)[0];
  }

  prepare2pc(req: PrepareRequest): WriteResult<{ prepTs: HlcBytes }> {
    return this.atomic(() => {
      const { txId, readSpans, newSchemaEpoch } = req;
      const ops = lastWrites(req.writeOps);
      const writes = ops.map((op) => point(op.key));
      this.check(req, [...readSpans, ...writes]);
      if (this.ended(txId)) throw new ConflictError("transaction ended");
      const prev = this.prepared(txId);
      if (prev) return { ok: true, prepTs: prev.prep_ts as HlcBytes };
      // Q7 の DDL は全参加者で排他的に予約する。旧 epoch の予約は運ばない。
      if (newSchemaEpoch !== undefined && newSchemaEpoch !== this.schemaEpoch + 1) {
        throw new ConflictError("schema fence");
      }
      const check = this.validate(req, writes, newSchemaEpoch !== undefined);
      if (!check.ok) return check;
      const prepTs = check.ts;
      // intent 単体が収まっても、確定時の WAL 全体が上限を超えれば決定を配り切れない。
      encodeBatch(ops);
      this.db.exec("INSERT INTO prepared VALUES(?,?,?)", txId, prepTs, newSchemaEpoch ?? null);
      const reserve = (s: KeySpan, op?: WriteOp) => {
        this.db.exec(
          "INSERT OR IGNORE INTO intents VALUES(?,?,?,?,?,?,?)",
          txId,
          op ? "write" : "read",
          s.startKey,
          s.endKey,
          prepTs,
          op ? encodeBatch([op]) : null,
          req.expiresAtMs,
        );
      };
      if (!this.faults.noReadIntent) for (const s of readSpans) reserve(s);
      ops.forEach((op, i) => reserve(writes[i]!, op));
      return { ok: true, prepTs };
    });
  }

  finalize2pc(req: Decision & { txId: string }): Decision {
    return this.atomic(() => {
      this.active();
      const { txId } = req;
      const prior = this.ended(txId);
      if (prior) return prior;
      const prep = this.prepared(txId);
      if (req.decision === "commit") {
        if (!prep || compareHlc(req.commitTs, prep.prep_ts as HlcBytes) <= 0)
          throw Error("invalid commit decision");
        this.hlc.witnessCommitted(req.commitTs);
        const ops = this.db
          .exec("SELECT mutations_blob FROM intents WHERE tx_id=? AND kind='write' ORDER BY start_key", txId)
          .flatMap((r) => decodeBatch(r.mutations_blob as Uint8Array));
        if (ops.length) this.store.installInTransaction(req.commitTs, ops);
        if (prep.next_epoch !== null) this.store.setMeta("schema_epoch", prep.next_epoch!);
      }
      // abort が遅延した prepare に先着しても終了印を残す。
      this.db.exec("DELETE FROM intents WHERE tx_id=?", txId);
      this.db.exec("DELETE FROM prepared WHERE tx_id=?", txId);
      return this.finish(
        txId,
        req.decision === "commit" ? { decision: "commit", commitTs: req.commitTs } : { decision: "abort" },
      );
    });
  }

  hasIntents() {
    this.active();
    return !!this.db.exec("SELECT 1 FROM prepared LIMIT 1").length;
  }
  bumpSchemaEpoch(newEpoch: number) {
    this.db.transactionSync(() => {
      if (this.hasIntents()) throw new ConflictError("active intents");
      if (!Number.isSafeInteger(newEpoch) || newEpoch < this.schemaEpoch)
        throw new StaleSchemaError(newEpoch, this.schemaEpoch);
      this.store.setMeta("schema_epoch", newEpoch);
    });
  }
  retireDeleteAll() {
    this.db.transactionSync(() => {
      if (this.hasIntents()) throw new ConflictError("active intents");
      this.db.exec("DROP TABLE intents");
      this.db.exec("DROP TABLE prepared");
      this.db.exec("DROP TABLE ended_txns");
      this.store.retireInTransaction();
    });
  }
}

export type RegionMethod =
  "issue" | "get" | "scan" | "execCoprocessor" | "commit1pc" | "prepare2pc" | "finalize2pc";
export type RegionRpc = <K extends RegionMethod>(
  regionId: string,
  method: K,
  ...args: Parameters<RegionKernel[K]>
) => Promise<ReturnType<RegionKernel[K]>>;
