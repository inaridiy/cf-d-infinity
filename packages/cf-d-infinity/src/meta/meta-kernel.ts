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
  type TableSchema,
} from "../contracts/phase1";
import { ConflictError, NotOwnerError, RetryableSplitError, SqlError, StaleSchemaError } from "../errors";
import { HlcClock, type Clock, type HlcBytes } from "../hlc";
import { systemRuntime } from "../runtime";
import type { SqliteKvBackend } from "../storage/backend";
import { applyAffinity, asciiFold, INT64_MAX } from "../value";

interface CatalogState {
  schemaEpoch: number;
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

function mutate(state: CatalogState, op: CatalogDdlMutation): boolean {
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
      const tableId = state.nextTableId++;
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
      tables.push({ tableId, name: op.name, rowidMode: op.rowidMode, pkColumns, columns, physicalSlots, indexes });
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
  state.schemaEpoch++;
  return true;
}

export interface MetaFaults {
  /** Q3: 同じ親・epoch への二重予約を拒まない。 */
  duplicateSplit?: boolean;
  /** Q7: 予約中の Split と DDL を排他しない。 */
  ddlIgnoresSplit?: boolean;
}
export interface MetaOptions {
  clock?: Clock;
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

// 経路・カタログ・Split の決定の唯一の権威。開始時刻の下限も持つが、確定時刻は各 Region と TxDO が決める。
export class MetaKernel {
  private readonly hlc: HlcClock;
  private readonly faults: MetaFaults;

  constructor(
    private readonly db: SqliteKvBackend,
    initialRoutes?: readonly RegionDescriptor[],
    options: MetaOptions = {},
  ) {
    this.faults = options.faults ?? {};
    db.transactionSync(() => {
      db.exec(
        "CREATE TABLE IF NOT EXISTS catalog(id INTEGER PRIMARY KEY, state TEXT NOT NULL, routes TEXT NOT NULL)",
      );
      db.exec("CREATE TABLE IF NOT EXISTS pending_ddl(tx_id TEXT PRIMARY KEY, candidate TEXT NOT NULL)");
      db.exec("CREATE TABLE IF NOT EXISTS retired_regions(id TEXT PRIMARY KEY)");
      db.exec("CREATE TABLE IF NOT EXISTS pending_split(split_id TEXT PRIMARY KEY, plan TEXT NOT NULL)");
      // 決定は消さない。遅着した予約・確定・中止の再送にも、最初と同じ決定で答える。
      db.exec(`CREATE TABLE IF NOT EXISTS split_decisions(split_id TEXT PRIMARY KEY, state TEXT NOT NULL,
        plan TEXT, delivered INTEGER NOT NULL)`);
      db.exec("CREATE TABLE IF NOT EXISTS hlc_ceiling(id INTEGER PRIMARY KEY, ms INTEGER NOT NULL)");
      db.exec("CREATE TABLE IF NOT EXISTS rowids(table_id INTEGER PRIMARY KEY,last_id TEXT NOT NULL,last_request TEXT)");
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
          serialize({ schemaEpoch: 1, nextTableId: 1, nextIndexId: 1, tables: [] }),
          serialize(routes),
        );
      }
    });
    this.hlc = new HlcClock(options.clock ?? systemRuntime, {
      initialCeilingMs: (db.exec("SELECT ms FROM hlc_ceiling")[0]?.ms as number | undefined) ?? 0,
      persistCeiling: (ms) => db.exec("INSERT OR REPLACE INTO hlc_ceiling VALUES(1,?)", ms),
    });
  }

  // 取引の開始に必要なものを 1 往復で返す。readTs は、応答済みの全ての確定時刻 (witnessCommit) と
  // それまでに発行した全ての readTs より後になる。全 Region へ尋ねずに別セッションの確定が必ず見える。
  // Q2 の共通 T は、読んだ Region だけが読取時に吸収すれば足りる。触れていない Region は T 以前の読取を持たない。
  begin(minReadTs?: HlcBytes) {
    const readTs = minReadTs ? this.hlc.witnessCommitted(minReadTs) : this.hlc.issue();
    return { readTs, catalog: this.getCatalog(), routes: this.routes() };
  }
  // 確定を利用者へ応答する前に必ず呼ぶ。書込は上限を進めるときだけなので、多くは DO のメモリだけで終わる。
  witnessCommit(commitTs: HlcBytes) {
    this.hlc.witnessCommitted(commitTs);
  }

  private state(): CatalogState {
    return deserialize(this.db.exec("SELECT state FROM catalog")[0]!.state as string);
  }
  getCatalog() {
    return snapshot(this.state());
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
    return mutate(state, op) ? { candidate: serialize(state), catalog: snapshot(state) } : null;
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
      const blockingTxId = this.pendingDdlTxId();
      if (blockingTxId !== null && blockingTxId !== txId)
        return { ok: false, status: "blocked_by_ddl", blockingTxId } as const;
      if (blockingTxId === null) this.db.exec("INSERT INTO pending_ddl VALUES(?,?)", txId, candidate);
      return { ok: true } as const;
    });
  }
  finishDdl(txId: string, commit: boolean) {
    this.db.transactionSync(() => {
      const row = this.db.exec("SELECT candidate FROM pending_ddl WHERE tx_id=?", txId)[0];
      if (!row) return;
      if (commit) this.db.exec("UPDATE catalog SET state=?", row.candidate!);
      this.db.exec("DELETE FROM pending_ddl WHERE tx_id=?", txId);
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
  commitSplit(splitId: string, frozenSeq: number, leftClockFloor: HlcBytes, rightClockFloor: HlcBytes) {
    this.db.transactionSync(() => {
      const decided = this.splitDecision(splitId);
      if (decided?.state === "committed") return;
      if (decided) throw new ConflictError("split aborted");
      const plan = this.pendingSplits().find((p) => p.splitId === splitId);
      if (!plan) throw new ConflictError("split is not reserved");
      if (!Number.isSafeInteger(frozenSeq) || frozenSeq < 0) throw RangeError("invalid frozen seq");
      const { schemaEpoch } = this.state();
      if (schemaEpoch !== plan.schemaEpoch && !this.faults.ddlIgnoresSplit)
        throw new StaleSchemaError(plan.schemaEpoch, schemaEpoch);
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
    for (const floor of [leftClockFloor, rightClockFloor]) this.witnessCommit(floor);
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
    return { last: BigInt((row?.last_id as string) ?? "0"), request: row?.last_request };
  }
  private setRowid(tableId: number, last: bigint, request?: string) {
    if (last > INT64_MAX) throw new SqlError("rowid overflow", "SQLITE_FULL");
    this.db.exec("INSERT OR REPLACE INTO rowids VALUES(?,?,?)", tableId, String(last), request ?? null);
  }
  allocateRowidBlock(tableId: number, count: number, floor = 0n, request?: string): bigint {
    if (!Number.isSafeInteger(count) || count <= 0) throw RangeError("invalid rowid count");
    return this.db.transactionSync(() => {
      const current = this.rowid(tableId);
      // 直前の採番の応答喪失では同じ範囲を返す。他の採番が進んでいれば欠番を許して新たに確保する。
      if (request !== undefined && current.request === request) return current.last - BigInt(count) + 1n;
      const last = current.last > floor ? current.last : floor;
      this.setRowid(tableId, last + BigInt(count), request);
      return last + 1n;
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
