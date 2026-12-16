import { compareBytes } from "../codec/key";
import {
  KEYSPACE_END,
  KEYSPACE_START,
  type CatalogDdlMutation,
  type CatalogSnapshot,
  type ColumnSchema,
  type IndexColumnSpec,
  type IndexSchema,
  type NewColumnSpec,
  type NewIndexColumnRef,
  type PhysicalSlotSchema,
  type RegionDescriptor,
  type SchemaState,
  type TableSchema,
} from "../contracts/phase1";
import { ConflictError, NotOwnerError, RetryableSplitError, SqlError, StaleSchemaError } from "../errors";
import type { Clock, HlcBytes } from "../hlc";
import type { SqliteKvBackend } from "../storage/backend";
import { applyAffinity, asciiFold, INT64_MAX } from "../value";

interface CatalogState {
  schemaEpoch: number;
  /** 全 Region がこれより前の版を締め切った epoch。オンライン DDL の間だけ schemaEpoch より 1 小さい (Q4)。 */
  minSchemaEpoch: number;
  nextTableId: number;
  nextIndexId: number;
  tables: TableSchema[];
}

// カタログ既定値の int64、BLOB、非有限実数、負のゼロを JSON で失わない。
function serialize(data: unknown) {
  return JSON.stringify(data, (_, v) => {
    if (typeof v === "bigint") return { $int: String(v) };
    if (v instanceof Uint8Array) return { $bytes: [...v] };
    if (typeof v === "number" && (!Number.isFinite(v) || Object.is(v, -0)))
      return { $real: Object.is(v, -0) ? "-0" : String(v) };
    return v;
  });
}
function deserialize<T>(text: string): T {
  return JSON.parse(text, (_, v) => {
    if (v && typeof v === "object") {
      if ("$int" in v) return BigInt(v.$int);
      if ("$bytes" in v) return new Uint8Array(v.$bytes);
      if ("$real" in v) return Number(v.$real);
    }
    return v;
  });
}

function snapshot(state: CatalogState): CatalogSnapshot {
  return {
    schemaEpoch: state.schemaEpoch,
    tablesById: new Map(state.tables.map((t) => [t.tableId, t])),
    tablesByFoldedName: new Map(state.tables.map((t) => [asciiFold(t.name), t])),
  };
}
function resolve(columns: readonly ColumnSchema[], refs: readonly NewIndexColumnRef[]): IndexColumnSpec[] {
  return refs.map(({ columnName, dir, collation }) => {
    const col = columns.find((c) => asciiFold(c.name) === asciiFold(columnName));
    if (!col) throw new SqlError("no such column: " + columnName);
    return { slotIndex: col.slotIndex, columnId: col.columnId, dir, collation };
  });
}

function column(spec: NewColumnSpec, columnId: number, slotIndex: number) {
  if (columnId > 0xffff_ffff) throw new SqlError("catalog ID exhausted");
  const defaultValue = applyAffinity(spec.defaultValue, spec.affinity);
  return {
    logical: { ...spec, columnId, slotIndex, defaultValue },
    physical: { columnId, slotIndex, dropped: false, defaultValue },
  };
}

function mutate(state: CatalogState, op: CatalogDdlMutation, faults: MetaFaults): boolean {
  const tables = state.tables;
  const same = (a: string, b: string) => asciiFold(a) === asciiFold(b);
  const find = (name: string) => tables.find((t) => same(t.name, name));
  // 制約索引は不変 ID で識別する。改名前の表名を含む内部名は利用者の名前を占有しない。
  const userIndex = (i: IndexSchema) => (i.origin ?? "user") === "user";
  const owner = (name: string) => tables.find((t) => t.indexes.some((i) => userIndex(i) && same(i.name, name)));
  const occupied = (name: string) => find(name) || owner(name);
  const table = (name: string) => {
    const match = find(name);
    if (!match) throw new SqlError("no such table: " + name);
    return match;
  };
  const replace = (t: TableSchema, patch: Partial<TableSchema>) => {
    tables[tables.indexOf(t)] = { ...t, ...patch };
  };
  switch (op.kind) {
    case "create_table": {
      if (occupied(op.name)) {
        if (op.ifNotExists && find(op.name)) return false;
        throw new SqlError("table already exists: " + op.name);
      }
      const dropped = faults.reuseTableId
        ? Array.from({ length: state.nextTableId - 1 }, (_, i) => i + 1).find((id) => !tables.some((t) => t.tableId === id))
        : undefined;
      const tableId = dropped ?? state.nextTableId++;
      const physicalSlots: PhysicalSlotSchema[] = [];
      if (op.rowidMode === "hidden_rowid")
        physicalSlots.push({ slotIndex: 0, columnId: 0, dropped: false, defaultValue: null });
      const columns = op.columns.map((col, i) => {
        const { logical, physical } = column(col, i + 1, physicalSlots.length);
        physicalSlots.push(physical);
        return logical;
      });
      if (new Set(columns.map((c) => asciiFold(c.name))).size !== columns.length)
        throw new SqlError("duplicate column name");
      const pkColumns: IndexColumnSpec[] =
        op.rowidMode === "hidden_rowid"
          ? [{ columnId: 0, slotIndex: 0, dir: "ASC", collation: "BINARY" }]
          : resolve(columns, op.pkColumns);
      const indexes: IndexSchema[] = [];
      for (const index of op.uniqueIndexes) {
        const origin = index.origin ?? "user";
        if (origin === "user" && (occupied(index.name) || same(index.name, op.name) ||
            indexes.some((i) => userIndex(i) && same(i.name, index.name))))
          throw new SqlError("duplicate index name");
        indexes.push({
          indexId: state.nextIndexId++,
          tableId,
          name: index.name,
          kind: index.kind,
          origin,
          state: "public",
          keyColumns: resolve(columns, index.columns),
        });
      }
      tables.push({ tableId, name: op.name, rowidMode: op.rowidMode, pkColumns, columns, physicalSlots, indexes, ...(op.pkConstraintOrder !== undefined ? { pkConstraintOrder: op.pkConstraintOrder } : {}) });
      break;
    }
    case "drop_table": {
      if (op.ifExists && !find(op.name)) return false;
      tables.splice(tables.indexOf(table(op.name)), 1);
      break;
    }
    case "rename_table": {
      const t = table(op.oldName);
      if (!same(t.name, op.newName) && occupied(op.newName))
        throw new SqlError("table or index already exists: " + op.newName);
      const oldPrefix = `sqlite_autoindex_${t.name}_`;
      const indexes = t.indexes.map((idx) =>
        !userIndex(idx) && idx.name.startsWith(oldPrefix)
          ? { ...idx, name: `sqlite_autoindex_${op.newName}_${idx.name.slice(oldPrefix.length)}` }
          : idx,
      );
      replace(t, { name: op.newName, indexes });
      break;
    }
    case "add_column": {
      const t = table(op.tableName);
      if (t.columns.some((c) => same(c.name, op.column.name)))
        throw new SqlError("duplicate column name: " + op.column.name);
      const columnId = t.physicalSlots.reduce((max, slot) => Math.max(max, slot.columnId), 0) + 1;
      const { logical, physical } = column(op.column, columnId, t.physicalSlots.length);
      replace(t, {
        columns: [...t.columns, logical],
        physicalSlots: [...t.physicalSlots, physical],
      });
      break;
    }
    case "create_index": {
      if (occupied(op.name)) {
        if (op.ifNotExists && owner(op.name)) return false;
        throw new SqlError("index already exists: " + op.name);
      }
      const t = table(op.tableName);
      replace(t, {
        indexes: [
          ...t.indexes,
          {
            indexId: state.nextIndexId++,
            tableId: t.tableId,
            name: op.name,
            kind: op.kind_,
            origin: "user",
            state: "public",
            keyColumns: resolve(t.columns, op.columns),
          },
        ],
      });
      break;
    }
    case "drop_index": {
      const t = owner(op.name);
      if (!t) {
        if (tables.some((t) => t.indexes.some((i) => !userIndex(i) && same(i.name, op.name))))
          throw new SqlError("index associated with UNIQUE or PRIMARY KEY constraint cannot be dropped");
        if (op.ifExists) return false;
        throw new SqlError("no such index: " + op.name);
      }
      replace(t, { indexes: t.indexes.filter((i) => !userIndex(i) || !same(i.name, op.name)) });
      break;
    }
  }
  if (state.nextTableId > 0x1_0000_0000 || state.nextIndexId > 0x1_0000_0000)
    throw new SqlError("catalog ID exhausted");
  state.minSchemaEpoch = ++state.schemaEpoch;
  return true;
}

/**
 * 進行中か、終わったオンライン DDL (Q4)。対象の索引 1 本の状態を 1 epoch ずつ進める。
 * 協調側は何も覚えない。この記録と各 Region の状態だけから、どの協調側がどこからでも続けられる。
 */
export interface OnlineDdlJob {
  readonly jobId: string;
  /** 依頼された変更。途中で諦めた文が送り直されたことを見分ける。 */
  readonly request: string;
  readonly direction: "build" | "remove";
  readonly index: IndexSchema;
  /** 公開済みの索引の状態と、それを公開した epoch。 */
  readonly state: SchemaState;
  readonly epoch: number;
  /** 走査が索引のキーへ書く時刻。backfill では読む表の時刻 S、掃除ではエントリを消す時刻。 */
  readonly snapshotTs?: HlcBytes;
  /** 走査の続きの位置。これより前のキーは処理を終えている。 */
  readonly cursor?: Uint8Array;
  /** この状態で行う走査 (reorg の backfill、absent の掃除) を終えた。 */
  readonly scanned: boolean;
  readonly done: boolean;
  /** 索引を作れないと分かって取りやめた理由。 */
  readonly failure?: string;
}
const NEXT_STATE: Record<OnlineDdlJob["direction"], Partial<Record<SchemaState, SchemaState>>> = {
  build: { absent: "delete_only", delete_only: "write_only", write_only: "reorg", reorg: "public" },
  remove: { public: "write_only", reorg: "write_only", write_only: "delete_only", delete_only: "absent" },
};
/** 表を走査し終えるまで次へ進めない状態か。 */
export function needsScan({ direction, state, scanned, snapshotTs }: OnlineDdlJob): boolean {
  return !scanned && (direction === "build" ? state === "reorg" : state === "absent" || snapshotTs !== undefined);
}
export const ddlRequest = (op: CatalogDdlMutation) => serialize(op);

/** カタログの借用の申請。期限は、申請を受けた MetaDO の時計で測る。 */
export interface CatalogLeaseRequest {
  readonly workerId: string;
  readonly ttlMs: number;
}

/**
 * DROP TABLE の確定後に残った、表 tableId の全キーの掃除。tableId は使い回さないので、どの DDL とも並行してよい。
 * sweepTs は DROP の確定時刻で、表の全ての版より後。cursor より前のキーは消し終えている。
 */
export interface TableSweep {
  readonly tableId: number;
  readonly sweepTs: HlcBytes;
  readonly cursor: Uint8Array | null;
}

export interface MetaFaults {
  /** Q3: 同じ親・epoch への二重予約を拒まない。 */
  duplicateSplit?: boolean;
  /** Q7: 予約中の Split と DDL を排他しない。 */
  ddlIgnoresSplit?: boolean;
  /** Q4: 索引を作るとき、absent から write_only へ直接進む。 */
  skipDeleteOnly?: boolean;
  /** Q4: 直前の epoch の保持者を待たずに次の版を公開する。 */
  twoStepEpochDrift?: boolean;
  /** Q4: DROP した表の tableId を、次に作る表に使う。 */
  reuseTableId?: boolean;
  /** Q4: 索引を外すとき、absent を待たず delete_only (write_only 保持者が残る間) に掃除する。 */
  sweepBeforeAbsent?: boolean;
}
export interface MetaOptions {
  /** カタログの借用の期限を測る時計。取引の時刻には使わない。 */
  clock: Clock;
  faults?: MetaFaults;
}
/** Split の予約。子の経路は SPLIT_COMMIT まで公開しない。 */
export interface SplitPlan {
  readonly splitId: string;
  readonly parent: RegionDescriptor;
  readonly left: RegionDescriptor;
  readonly right: RegionDescriptor;
  readonly schemaEpoch: number;
}
export interface UnfinishedSplit {
  readonly plan: SplitPlan;
  readonly state: "pending" | "committed" | "aborted";
}

// 経路・カタログ・Split の決定と rowid の採番の唯一の権威。取引の時刻は触れた Region だけが決める (Q2) ので、取引の
// 開始と確定はここを通らない。Worker は写しを使い続け、Region に古いと断られたときと、カタログの借用が切れたときだけ
// 取り直す。時計は借用の期限にだけ使う。
export class MetaKernel {
  private readonly faults: MetaFaults;

  constructor(
    private readonly db: SqliteKvBackend,
    initialRoutes: readonly RegionDescriptor[] | undefined,
    private readonly options: MetaOptions,
  ) {
    this.faults = options.faults ?? {};
    db.transactionSync(() => {
      db.exec(
        "CREATE TABLE IF NOT EXISTS catalog(id INTEGER PRIMARY KEY, state TEXT NOT NULL, routes TEXT NOT NULL)",
      );
      db.exec("CREATE TABLE IF NOT EXISTS pending_ddl(tx_id TEXT PRIMARY KEY, candidate TEXT NOT NULL)");
      // 終わったジョブも消さない。応答を失った開始の再送に、新しいジョブを作らずに答える。
      db.exec("CREATE TABLE IF NOT EXISTS online_ddl(job_id TEXT PRIMARY KEY, done INTEGER NOT NULL, job TEXT NOT NULL)");
      db.exec("CREATE TABLE IF NOT EXISTS table_sweeps(table_id INTEGER PRIMARY KEY, sweep_ts BLOB NOT NULL, cursor BLOB)");
      db.exec(`CREATE TABLE IF NOT EXISTS catalog_leases(worker_id TEXT PRIMARY KEY, epoch INTEGER NOT NULL,
        expires_at_ms INTEGER NOT NULL)`);
      db.exec("CREATE TABLE IF NOT EXISTS retired_regions(id TEXT PRIMARY KEY)");
      db.exec("CREATE TABLE IF NOT EXISTS pending_split(split_id TEXT PRIMARY KEY, plan TEXT NOT NULL)");
      // 決定は消さない。遅着した予約・確定・中止の再送にも、最初と同じ決定で答える。
      db.exec(`CREATE TABLE IF NOT EXISTS split_decisions(split_id TEXT PRIMARY KEY, state TEXT NOT NULL,
        plan TEXT, delivered INTEGER NOT NULL)`);
      db.exec(`CREATE TABLE IF NOT EXISTS rowids(table_id INTEGER PRIMARY KEY, last_id TEXT NOT NULL,
        last_request TEXT, first_id TEXT)`);
      if (!db.exec("SELECT 1 FROM catalog").length) {
        const routes = initialRoutes ?? [
          { regionId: "r0", routeEpoch: 1, span: { startKey: KEYSPACE_START, endKey: KEYSPACE_END } },
        ];
        let start: Uint8Array = KEYSPACE_START;
        const seen = new Set<string>();
        for (const { span, regionId, routeEpoch } of routes) {
          if (
            compareBytes(start, span.startKey) !== 0 ||
            compareBytes(start, span.endKey) >= 0 ||
            seen.has(regionId) ||
            !Number.isSafeInteger(routeEpoch) ||
            routeEpoch < 1
          )
            throw Error("invalid routes");
          seen.add(regionId);
          start = span.endKey;
        }
        if (compareBytes(start, KEYSPACE_END) !== 0) throw Error("incomplete routes");
        db.exec(
          "INSERT INTO catalog VALUES(1,?,?)",
          serialize({ schemaEpoch: 1, minSchemaEpoch: 1, nextTableId: 1, nextIndexId: 1, tables: [] }),
          serialize(routes),
        );
      }
    });
  }

  private state(): CatalogState {
    return deserialize(this.db.exec("SELECT state FROM catalog")[0]!.state as string);
  }
  /** lease を渡した Worker には、期限までこの版を使わせる。期限は永続化し、再起動しても忘れない。 */
  getCatalog(lease?: CatalogLeaseRequest) {
    return this.db.transactionSync(() => {
      const state = this.state();
      if (lease) {
        const now = this.options.clock.now();
        this.db.exec("DELETE FROM catalog_leases WHERE expires_at_ms<=?", now);
        this.db.exec(
          "INSERT OR REPLACE INTO catalog_leases VALUES(?,?,?)",
          lease.workerId, state.schemaEpoch, now + lease.ttlMs,
        );
      }
      return snapshot(state);
    });
  }
  /** 借用を期限前に返す。 */
  expireCatalogLease(workerId: string) {
    this.db.exec("DELETE FROM catalog_leases WHERE worker_id=?", workerId);
  }
  /**
   * epoch より前の版の借用が全て切れるまでの時間 (ms)。なければ 0。minSchemaEpoch より前の版は、どの Region も既に
   * 断るので待たない。新しい借用は常に最新の版になるので、epoch が最新なら 1 度 0 になった後に増えることはない。
   */
  catalogLeaseWaitMs(epoch: number): number {
    const now = this.options.clock.now();
    const row = this.db.exec(
      "SELECT max(expires_at_ms) AS t FROM catalog_leases WHERE epoch<? AND epoch>=? AND expires_at_ms>?",
      epoch, this.epochWindow().minSchemaEpoch, now,
    )[0];
    return row?.t ? (row.t as number) - now : 0;
  }
  /** 公開中の epoch と、まだ締め切られていない最も古い epoch。DDL の待ちが何度も尋ねるので、表の定義は復元しない。 */
  epochWindow() {
    return this.db.exec(
      `SELECT json_extract(state,'$.schemaEpoch') AS schemaEpoch, json_extract(state,'$.minSchemaEpoch') AS minSchemaEpoch
       FROM catalog`,
    )[0] as { schemaEpoch: number; minSchemaEpoch: number };
  }
  routes(): RegionDescriptor[] {
    return deserialize(this.db.exec("SELECT routes FROM catalog")[0]!.routes as string);
  }
  markRegionRetired(id: string) {
    this.db.exec("INSERT OR IGNORE INTO retired_regions VALUES(?)", id);
  }
  isRegionRetired(id: string) {
    return !!this.db.exec("SELECT 1 FROM retired_regions WHERE id=?", id).length;
  }

  // 候補はまだ公開しない。全 Region の epoch と KV が確定してから復旧経路でも同じ公開を行う。
  planDdl(op: CatalogDdlMutation, epoch: number) {
    const state = this.state();
    if (state.schemaEpoch !== epoch) throw new StaleSchemaError(epoch, state.schemaEpoch);
    return mutate(state, op, this.faults) ? { candidate: serialize(state), catalog: snapshot(state) } : null;
  }
  pendingDdlTxId(): string | null {
    return (this.db.exec("SELECT tx_id FROM pending_ddl")[0]?.tx_id as string | undefined) ?? null;
  }
  // 予約が成功した後は Split を始められない。登録から予約までに経路が替わっていた場合、古い参加者には
  // 凍結か退役した親が必ず含まれ、prepare が断られて新しい経路でやり直しになる。
  reserveDdl(txId: string, epoch: number, candidate: string) {
    return this.db.transactionSync(() => {
      const current = this.state().schemaEpoch;
      if (epoch !== current) throw new StaleSchemaError(epoch, current);
      if (!this.faults.ddlIgnoresSplit) {
        const split = this.pendingSplits()[0];
        if (split) throw new RetryableSplitError(split.parent.regionId);
      }
      if (this.activeOnlineDdl()) throw new ConflictError("online schema change in progress");
      const blockingTxId = this.pendingDdlTxId();
      if (blockingTxId !== null && blockingTxId !== txId)
        return { ok: false, status: "blocked_by_ddl", blockingTxId } as const;
      if (blockingTxId === null) this.db.exec("INSERT INTO pending_ddl VALUES(?,?)", txId, candidate);
      return { ok: true } as const;
    });
  }
  /**
   * 予約した DDL を、確定なら commitTs とともに公開し、中止 (null) なら捨てる。公開した候補から表が消えていれば、同じ
   * トランザクションで掃除を記録する。確定の時点で KV を消さないので、DROP TABLE の費用は表の大きさに依らない。
   */
  finishDdl(txId: string, commitTs: HlcBytes | null) {
    this.db.transactionSync(() => {
      const row = this.db.exec("SELECT candidate FROM pending_ddl WHERE tx_id=?", txId)[0];
      if (!row) return;
      if (commitTs) {
        const before = this.state().tables;
        this.db.exec("UPDATE catalog SET state=?", row.candidate!);
        const kept = new Set(this.state().tables.map((t) => t.tableId));
        for (const { tableId } of before)
          if (!kept.has(tableId)) this.db.exec("INSERT OR REPLACE INTO table_sweeps VALUES(?,?,NULL)", tableId, commitTs);
      }
      this.db.exec("DELETE FROM pending_ddl WHERE tx_id=?", txId);
    });
  }
  nextTableSweep(): TableSweep | null {
    const row = this.db.exec("SELECT * FROM table_sweeps ORDER BY table_id LIMIT 1")[0];
    return row
      ? { tableId: row.table_id as number, sweepTs: row.sweep_ts as HlcBytes, cursor: row.cursor as Uint8Array | null }
      : null;
  }
  /** 掃除の進みを記録する。位置は戻さない。cursor が null なら、消し終えたので忘れる。 */
  recordTableSweep(tableId: number, cursor: Uint8Array | null) {
    if (cursor)
      this.db.exec(
        "UPDATE table_sweeps SET cursor=? WHERE table_id=? AND (cursor IS NULL OR cursor<?)",
        cursor, tableId, cursor,
      );
    else this.db.exec("DELETE FROM table_sweeps WHERE table_id=?", tableId);
  }

  // ---- オンライン DDL (Q4) ----

  private setCatalog(state: CatalogState) {
    this.db.exec("UPDATE catalog SET state=?", serialize(state));
  }
  onlineDdl(jobId: string): OnlineDdlJob | null {
    const row = this.db.exec("SELECT job FROM online_ddl WHERE job_id=?", jobId)[0];
    return row ? deserialize(row.job as string) : null;
  }
  activeOnlineDdl(): OnlineDdlJob | null {
    const row = this.db.exec("SELECT job FROM online_ddl WHERE done=0")[0];
    return row ? deserialize(row.job as string) : null;
  }
  private putJob(job: OnlineDdlJob) {
    this.db.exec("INSERT OR REPLACE INTO online_ddl VALUES(?,?,?)", job.jobId, job.done ? 1 : 0, serialize(job));
    return job;
  }
  /** 進行中で、まだ epoch の段階にあるジョブ。別の協調側が先に進めていれば null。 */
  private jobAt(jobId: string, epoch: number): OnlineDdlJob | null {
    const job = this.onlineDdl(jobId);
    return job && !job.done && job.epoch === epoch ? job : null;
  }

  /**
   * 索引 1 本のオンライン DDL を始める。名前の検査と indexId の採番だけを行い、カタログはまだ変えない。
   * DDL は 1 度に 1 つ。予約中の非オンライン DDL か、進行中のオンライン DDL があれば、その相手を返す。
   */
  startOnlineDdl(jobId: string, op: Extract<CatalogDdlMutation, { kind: "create_index" | "drop_index" }>) {
    return this.db.transactionSync(() => {
      const job = this.onlineDdl(jobId) ?? this.activeOnlineDdl();
      if (job) return { status: "active", job } as const;
      const blockingTxId = this.pendingDdlTxId();
      if (blockingTxId !== null) return { status: "blocked_by_ddl", blockingTxId } as const;
      const before = this.state();
      const after = this.state();
      if (!mutate(after, op, this.faults)) return { status: "unchanged" } as const;
      const build = op.kind === "create_index";
      const indexesOf = (s: CatalogState) => s.tables.flatMap((t) => t.indexes);
      const without = new Set(indexesOf(build ? before : after).map((i) => i.indexId));
      const index = indexesOf(build ? after : before).find((i) => !without.has(i.indexId))!;
      this.setCatalog({ ...before, nextIndexId: after.nextIndexId });
      const started = this.putJob({
        jobId,
        request: ddlRequest(op),
        direction: build ? "build" : "remove",
        index,
        state: build ? "absent" : "public",
        epoch: before.schemaEpoch,
        scanned: false,
        done: false,
      });
      return { status: "active", job: started } as const;
    });
  }
  /**
   * 索引の次の状態を epoch + 1 として公開する。epoch が既に進んでいれば何もしない。
   * drainedTs は、epoch より前の版の DML が確定した全ての時刻より後の時刻。
   */
  advanceOnlineDdl(jobId: string, epoch: number, drainedTs: HlcBytes) {
    this.db.transactionSync(() => {
      const job = this.jobAt(jobId, epoch);
      if (!job) return;
      if (needsScan(job)) throw new ConflictError("the index scan is not finished");
      if (this.catalogLeaseWaitMs(epoch) > 0 && !this.faults.twoStepEpochDrift)
        throw new ConflictError("older catalog leases are still live");
      const skip = this.faults.skipDeleteOnly && job.direction === "build" && job.state === "absent";
      const next = skip ? "write_only" : NEXT_STATE[job.direction][job.state]!;
      const state = this.state();
      const tables = state.tables.map((t) => {
        if (t.tableId !== job.index.tableId) return t;
        const index = { ...job.index, state: next };
        const known = t.indexes.some((i) => i.indexId === index.indexId);
        const indexes = known ? t.indexes.map((i) => (i.indexId === index.indexId ? index : i)) : [...t.indexes, index];
        return { ...t, indexes: indexes.filter((i) => i.state !== "absent") };
      });
      this.setCatalog({ ...state, tables, schemaEpoch: epoch + 1, minSchemaEpoch: epoch });
      // 外した索引は、残ったエントリを消し終えるまで (needsScan) ジョブを閉じない。
      const { snapshotTs: _, cursor: __, ...rest } = job;
      const sweepAt = this.faults.sweepBeforeAbsent && job.direction === "remove" ? "delete_only" : "absent";
      const sweep = next === sweepAt ? { snapshotTs: drainedTs } : {};
      this.putJob({
        ...rest,
        ...sweep,
        state: next,
        epoch: epoch + 1,
        scanned: false,
        done: next === "public" || (next === "absent" && sweepAt !== "absent"),
      });
    });
  }
  /** 走査の進みを記録する。S は最初の値で固定し、位置は戻さない。epoch が既に進んでいれば null。 */
  recordOnlineDdl(jobId: string, epoch: number, progress: Partial<Pick<OnlineDdlJob, "snapshotTs" | "cursor" | "scanned">>) {
    return this.db.transactionSync(() => {
      const job = this.jobAt(jobId, epoch);
      if (!job) return null;
      const { cursor } = progress;
      const ahead = cursor && (!job.cursor || compareBytes(cursor, job.cursor) > 0);
      const scanned = job.scanned || !!progress.scanned;
      const snapshotTs = job.snapshotTs ?? progress.snapshotTs;
      return this.putJob({
        ...job,
        ...(ahead ? { cursor } : {}),
        ...(snapshotTs ? { snapshotTs } : {}),
        scanned,
        done: scanned && job.state === "absent",
      });
    });
  }
  /**
   * 何度やり直しても索引を作れないと分かったとき (大きすぎるエントリなど)、ジョブを外す向きに変える。
   * reorg と write_only は DML にとって同じ状態なので、以後は公開済みの索引を外す場合と同じ道を通る。
   */
  cancelOnlineDdl(jobId: string, epoch: number, failure: string) {
    this.db.transactionSync(() => {
      const job = this.jobAt(jobId, epoch);
      if (job && job.direction === "build" && needsScan(job)) this.putJob({ ...job, direction: "remove", failure });
    });
  }

  // ---- Split (Q3 の meta.pending / committed / aborted) ----

  private pendingSplits(): SplitPlan[] {
    return this.db.exec("SELECT plan FROM pending_split ORDER BY split_id").map((r) => deserialize(r.plan as string));
  }
  private splitDecision(splitId: string) {
    return this.db.exec("SELECT state,plan FROM split_decisions WHERE split_id=?", splitId)[0] as
      { state: "committed" | "aborted"; plan: string | null } | undefined;
  }
  private decideSplit(splitId: string, state: "committed" | "aborted", plan: SplitPlan | undefined) {
    this.db.exec("DELETE FROM pending_split WHERE split_id=?", splitId);
    this.db.exec(
      "INSERT INTO split_decisions VALUES(?,?,?,?)",
      splitId,
      state,
      plan ? serialize(plan) : null,
      plan ? 0 : 1,
    );
  }

  reserveSplit(
    splitId: string,
    parentRegionId: string,
    expectedRouteEpoch: number,
    splitKey: Uint8Array,
    leftId: string,
    rightId: string,
  ): SplitPlan {
    return this.db.transactionSync(() => {
      const decided = this.splitDecision(splitId);
      if (decided) throw new ConflictError("split already " + decided.state);
      const pending = this.pendingSplits();
      const same = pending.find((p) => p.splitId === splitId);
      if (same) return same;
      if (this.pendingDdlTxId() !== null && !this.faults.ddlIgnoresSplit)
        throw new ConflictError("schema change in progress");
      const parent = this.routes().find((r) => r.regionId === parentRegionId);
      if (!parent || parent.routeEpoch !== expectedRouteEpoch)
        throw new NotOwnerError(parentRegionId, expectedRouteEpoch);
      if (pending.some((p) => p.parent.regionId === parentRegionId) && !this.faults.duplicateSplit)
        throw new ConflictError("another split is in progress");
      const { startKey, endKey } = parent.span;
      if (compareBytes(startKey, splitKey) >= 0 || compareBytes(splitKey, endKey) >= 0)
        throw new RangeError("split key outside the region");
      const ids = [...this.routes(), ...pending.flatMap((p) => [p.left, p.right])].map((r) => r.regionId);
      if (leftId === rightId || [leftId, rightId].some((id) => ids.includes(id) || this.isRegionRetired(id)))
        throw new ConflictError("region id already in use");
      const routeEpoch = parent.routeEpoch + 1;
      const plan: SplitPlan = {
        splitId,
        parent,
        left: { regionId: leftId, routeEpoch, span: { startKey, endKey: splitKey } },
        right: { regionId: rightId, routeEpoch, span: { startKey: splitKey, endKey } },
        schemaEpoch: this.state().schemaEpoch,
      };
      this.db.exec("INSERT INTO pending_split VALUES(?,?)", splitId, serialize(plan));
      return plan;
    });
  }

  // 唯一の切替点。経路の置換と親の退役証明を同じトランザクションで公開する。
  // 以後は親への通知が届かなくても凍結したままで、二重所有にならない。
  commitSplit(splitId: string, frozenSeq: number) {
    this.db.transactionSync(() => {
      const decided = this.splitDecision(splitId);
      if (decided?.state === "committed") return;
      if (decided) throw new ConflictError("split aborted");
      const plan = this.pendingSplits().find((p) => p.splitId === splitId);
      if (!plan) throw new ConflictError("split is not reserved");
      if (!Number.isSafeInteger(frozenSeq) || frozenSeq < 0) throw RangeError("invalid frozen seq");
      // epoch は見ない。非オンライン DDL は予約の時点で排他になっている。オンライン DDL の段階は予約中にも進むが、
      // 子は凍結した親の版の窓を継ぎ、次の段階は現在の経路の全 Region に届いてから公開する (Q4)。
      const { parent, left, right } = plan;
      const routes = this.routes();
      if (
        !routes.some((r) => r.regionId === parent.regionId && r.routeEpoch === parent.routeEpoch) &&
        !this.faults.duplicateSplit
      )
        throw new NotOwnerError(parent.regionId, parent.routeEpoch);
      const inParent = (r: RegionDescriptor) =>
        compareBytes(r.span.startKey, parent.span.startKey) >= 0 && compareBytes(r.span.endKey, parent.span.endKey) <= 0;
      const at = routes.findIndex(inParent);
      const next = [...routes.slice(0, at), left, right, ...routes.slice(at).filter((r) => !inParent(r))];
      this.db.exec("UPDATE catalog SET routes=?", serialize(next));
      this.markRegionRetired(parent.regionId);
      this.decideSplit(splitId, "committed", plan);
    });
  }

  abortSplit(splitId: string) {
    this.db.transactionSync(() => {
      const decided = this.splitDecision(splitId);
      if (decided?.state === "committed") throw new ConflictError("split already committed");
      if (decided) return;
      // 予約の応答を待たずに諦めた場合も記録し、後から届いた予約を拒む。
      this.decideSplit(splitId, "aborted", this.pendingSplits().find((p) => p.splitId === splitId));
    });
  }

  /** 親と子への通知が終わっていない Split。協調側が消えても、ここから決定を配り直せる。 */
  unfinishedSplits(): UnfinishedSplit[] {
    return [
      ...this.pendingSplits().map((plan) => ({ plan, state: "pending" as const })),
      ...this.db
        .exec("SELECT state,plan FROM split_decisions WHERE delivered=0 ORDER BY split_id")
        .map((r) => ({ plan: deserialize<SplitPlan>(r.plan as string), state: r.state as "committed" | "aborted" })),
    ];
  }
  markSplitDelivered(splitId: string) {
    this.db.exec("UPDATE split_decisions SET delivered=1 WHERE split_id=?", splitId);
  }

  private rowid(tableId: number) {
    const row = this.db.exec("SELECT * FROM rowids WHERE table_id=?", tableId)[0];
    return { last: BigInt((row?.last_id as string) ?? "0"), request: row?.last_request, first: row?.first_id };
  }
  private setRowid(tableId: number, last: bigint, request?: string, first?: bigint) {
    this.db.exec(
      "INSERT OR REPLACE INTO rowids VALUES(?,?,?,?)",
      tableId, String(last), request ?? null, first === undefined ? null : String(first),
    );
  }
  /** floor より大きい連続した範囲を最大 count 個確保する。int64 の上限に達すれば短くなる。 */
  allocateRowidBlock(tableId: number, count: number, floor = 0n, request?: string): { first: bigint; last: bigint } {
    if (!Number.isSafeInteger(count) || count <= 0) throw RangeError("invalid rowid count");
    return this.db.transactionSync(() => {
      const current = this.rowid(tableId);
      // 直前の採番の応答喪失では同じ範囲を返す。他の採番が進んでいれば欠番を許して新たに確保する。
      if (request !== undefined && current.request === request)
        return { first: BigInt(current.first as string), last: current.last };
      const first = (current.last > floor ? current.last : floor) + 1n;
      if (first > INT64_MAX) throw new SqlError("rowid overflow", "SQLITE_FULL");
      const end = first + BigInt(count) - 1n;
      const last = end < INT64_MAX ? end : INT64_MAX;
      this.setRowid(tableId, last, request, first);
      return { first, last };
    });
  }
  bumpRowidCounter(tableId: number, rowid: bigint) {
    this.db.transactionSync(() => {
      if (rowid > this.rowid(tableId).last) this.setRowid(tableId, rowid);
    });
  }
}

export type MetaRpc = {
  [K in keyof MetaKernel]: (...args: Parameters<MetaKernel[K]>) => Promise<ReturnType<MetaKernel[K]>>;
};
