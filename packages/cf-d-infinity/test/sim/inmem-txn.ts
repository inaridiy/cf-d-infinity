// Lane 1-B 単体・統合・SLT 検証用のインメモリ `TxnClient` / `TxnHandle` 実装。
//
// 特徴:
// - `src/contracts/phase1.ts` の契約をそのまま実装する。
// - キー空間 `[0x00, 0xff)` を 4 つの仮想 Region に分割し、`execCoprocessor` で各 Region ごとに
//   `runV2Coprocessor` を `resumeKey` ページング込みで呼び出すことで、複数リージョン間マージ・
//   `slot16` 分散・2 段階 Partial/Final 集約・局所 TopN を Lane 1-B 内で実戦検証できる。
// - Read-Your-Own-Writes (`stageWrites` 重ね合わせ)、Savepoint (`createSavepoint` / `rollbackToSavepoint`)、
//   HLC MVCC スナップショット、DDL (`CREATE/DROP/ALTER TABLE`, `CREATE/DROP INDEX` バックフィル含む) を完全実装。

import type { Batch } from "../../src/batch";
import {
  KEY_PREFIX_DATA,
  KEY_PREFIX_GLOBAL_INDEX,
  KEY_PREFIX_UNIQUE_INDEX,
  bytesEqual,
  compareBytes,
  encodeDataRowKey,
  encodeGlobalIndexKey,
  encodeGlobalIndexPrefix,
  encodeLocalIndexKey,
  encodeUniqueIndexKey,
  encodeUniqueIndexPrefix,
  prefixEnd,
  slot16Of,
} from "../../src/codec/key";
import { encodeRow } from "../../src/codec/row";
import {
  KEYSPACE_END,
  KEYSPACE_START,
  type CatalogDdlMutation,
  type CatalogSnapshot,
  type ColumnSchema,
  type CoprocessorPlanBase,
  type CoprocessorRunner,
  type IndexColumnSpec,
  type IndexSchema,
  type KeySpan,
  type KvEntry,
  type PhysicalSlotSchema,
  type SyncKvCursor,
  type SyncMvccReadable,
  type TableSchema,
  type TxnClient,
  type TxnHandle,
  type WriteOp,
} from "../../src/contracts/phase1";
import { ConstraintError, SqlError } from "../../src/errors";
import { HlcClock, compareHlc, type HlcBytes } from "../../src/hlc";
import { asciiFold, type SqlValue } from "../../src/value";
import { decodeFullTableRow, matchesDataHeader, runV2Coprocessor } from "../../src/exec/coprocessor";
import type { V2CoprocessorPlan } from "../../src/sql/plan";

/** 4 分割仮想 Region 境界 (`d/` の slot16 を 4 等分し、Region 3 が d/上位 + g/ + u/ を担当)。 */
export const VIRTUAL_REGION_SPANS: readonly KeySpan[] = [
  { startKey: KEYSPACE_START, endKey: new Uint8Array([KEY_PREFIX_DATA, 0x40]) },
  { startKey: new Uint8Array([KEY_PREFIX_DATA, 0x40]), endKey: new Uint8Array([KEY_PREFIX_DATA, 0x80]) },
  { startKey: new Uint8Array([KEY_PREFIX_DATA, 0x80]), endKey: new Uint8Array([KEY_PREFIX_DATA, 0xc0]) },
  { startKey: new Uint8Array([KEY_PREFIX_DATA, 0xc0]), endKey: KEYSPACE_END },
];

interface MvccVersion {
  readonly ts: HlcBytes;
  readonly value: Uint8Array | null; // null は tombstone (削除)
}

function keyToHex(key: Uint8Array): string {
  let out = "";
  for (let i = 0; i < key.length; i++) {
    out += key[i]!.toString(16).padStart(2, "0");
  }
  return out;
}

function intersectSpans(a: KeySpan, b: KeySpan): KeySpan | null {
  const startKey = compareBytes(a.startKey, b.startKey) >= 0 ? a.startKey : b.startKey;
  const endKey = compareBytes(a.endKey, b.endKey) <= 0 ? a.endKey : b.endKey;
  return compareBytes(startKey, endKey) < 0 ? { startKey, endKey } : null;
}

/** MVCC バージョン配列から `<= readTs` の最新値を読み出す。 */
function readMvccAt(versions: readonly MvccVersion[] | undefined, readTs: HlcBytes): Uint8Array | null {
  if (!versions) return null;
  for (let i = versions.length - 1; i >= 0; i--) {
    const v = versions[i]!;
    if (compareHlc(v.ts, readTs) <= 0) {
      return v.value;
    }
  }
  return null;
}

class InMemMvccStore implements SyncMvccReadable {
  /** hex(key) -> { key, versions[] (ts 昇順) } */
  private readonly map = new Map<string, { readonly key: Uint8Array; readonly versions: MvccVersion[] }>();

  putCommitted(key: Uint8Array, value: Uint8Array | null, commitTs: HlcBytes): void {
    const hex = keyToHex(key);
    let rec = this.map.get(hex);
    if (!rec) {
      rec = { key: new Uint8Array(key), versions: [] };
      this.map.set(hex, rec);
    }
    rec.versions.push({ ts: commitTs, value: value ? new Uint8Array(value) : null });
  }

  get(key: Uint8Array, readTs: HlcBytes): Uint8Array | null {
    const rec = this.map.get(keyToHex(key));
    const val = readMvccAt(rec?.versions, readTs);
    return val ? new Uint8Array(val) : null;
  }

  openCursor(span: KeySpan, readTs: HlcBytes, reverse = false): SyncKvCursor {
    const entries: KvEntry[] = [];
    for (const rec of this.map.values()) {
      if (compareBytes(rec.key, span.startKey) < 0 || compareBytes(rec.key, span.endKey) >= 0) {
        continue;
      }
      const val = readMvccAt(rec.versions, readTs);
      if (val !== null) {
        entries.push({ key: rec.key, value: val });
      }
    }
    entries.sort((a, b) =>
      reverse ? compareBytes(b.key, a.key) : compareBytes(a.key, b.key),
    );
    let pos = 0;
    return {
      next(): KvEntry | null {
        if (pos >= entries.length) return null;
        return entries[pos++]!;
      },
      close(): void {
        pos = entries.length;
      },
    };
  }
}

export interface InMemMetrics {
  coprocessorCalls: number;
  coprocessorRegionsTouched: number;
  kvScans: number;
  pointGets: number;
}

export class InMemTxnClient implements TxnClient {
  private readonly store = new InMemMvccStore();
  private logicalTime = 1_000_000;
  private readonly hlc = new HlcClock({ now: () => this.logicalTime });
  private schemaEpoch = 1;
  private nextTableId = 1;
  private nextIndexId = 1;
  private readonly tablesById = new Map<number, TableSchema>();
  private readonly tablesByFoldedName = new Map<string, TableSchema>();
  private readonly indexOwners = new Map<string, { tableId: number; indexId: number }>();
  private readonly rowidCounters = new Map<number, bigint>();

  readonly metrics: InMemMetrics = {
    coprocessorCalls: 0,
    coprocessorRegionsTouched: 0,
    kvScans: 0,
    pointGets: 0,
  };

  constructor(
    private readonly coprocessorRunner: CoprocessorRunner<V2CoprocessorPlan> = runV2Coprocessor,
  ) {}

  resetMetrics(): void {
    this.metrics.coprocessorCalls = 0;
    this.metrics.coprocessorRegionsTouched = 0;
    this.metrics.kvScans = 0;
    this.metrics.pointGets = 0;
  }

  private snapshotCatalog(): CatalogSnapshot {
    return {
      schemaEpoch: this.schemaEpoch,
      tablesById: new Map(this.tablesById),
      tablesByFoldedName: new Map(this.tablesByFoldedName),
    };
  }

  async getCatalog(): Promise<CatalogSnapshot> {
    return this.snapshotCatalog();
  }

  async executeDdl(ddlOp: CatalogDdlMutation): Promise<CatalogSnapshot> {
    switch (ddlOp.kind) {
      case "create_table": {
        const folded = asciiFold(ddlOp.name);
        if (this.tablesByFoldedName.has(folded)) {
          if (ddlOp.ifNotExists) return this.snapshotCatalog();
          throw new SqlError(`table ${ddlOp.name} already exists`);
        }

        const tableId = this.nextTableId++;
        const physicalSlots: PhysicalSlotSchema[] = [];
        const columns: ColumnSchema[] = [];

        if (ddlOp.rowidMode === "hidden_rowid") {
          physicalSlots.push({ slotIndex: 0, columnId: 0, dropped: false, defaultValue: null });
        }

        for (let i = 0; i < ddlOp.columns.length; i++) {
          const spec = ddlOp.columns[i]!;
          const columnId = i + 1;
          const slotIndex = physicalSlots.length;
          physicalSlots.push({
            slotIndex,
            columnId,
            dropped: false,
            defaultValue: spec.defaultValue,
          });
          columns.push({
            columnId,
            name: spec.name,
            slotIndex,
            declaredType: spec.declaredType,
            affinity: spec.affinity,
            collation: spec.collation,
            notNull: spec.notNull,
            defaultValue: spec.defaultValue,
          });
        }

        const colByFolded = new Map(columns.map((c) => [asciiFold(c.name), c]));
        let pkColumns: IndexColumnSpec[];
        if (ddlOp.rowidMode === "hidden_rowid") {
          pkColumns = [{ columnId: 0, slotIndex: 0, dir: "ASC", collation: "BINARY" }];
        } else {
          pkColumns = ddlOp.pkColumns.map((ref) => {
            const c = colByFolded.get(asciiFold(ref.columnName));
            if (!c) throw new SqlError(`no such column: ${ref.columnName}`);
            return {
              columnId: c.columnId,
              slotIndex: c.slotIndex,
              dir: ref.dir,
              collation: ref.collation,
            };
          });
        }

        const indexes: IndexSchema[] = [];
        for (const u of ddlOp.uniqueIndexes) {
          const indexId = this.nextIndexId++;
          const keyColumns: IndexColumnSpec[] = u.columns.map((ref) => {
            const c = colByFolded.get(asciiFold(ref.columnName));
            if (!c) throw new SqlError(`no such column: ${ref.columnName}`);
            return {
              columnId: c.columnId,
              slotIndex: c.slotIndex,
              dir: ref.dir,
              collation: ref.collation,
            };
          });
          const idxSchema: IndexSchema = {
            indexId,
            name: u.name,
            tableId,
            kind: u.kind,
            state: "public",
            keyColumns,
          };
          indexes.push(idxSchema);
          this.indexOwners.set(asciiFold(u.name), { tableId, indexId });
        }

        const tableSchema: TableSchema = {
          tableId,
          name: ddlOp.name,
          rowidMode: ddlOp.rowidMode,
          pkColumns,
          columns,
          physicalSlots,
          indexes,
        };
        this.tablesById.set(tableId, tableSchema);
        this.tablesByFoldedName.set(folded, tableSchema);
        this.schemaEpoch++;
        return this.snapshotCatalog();
      }

      case "drop_table": {
        const folded = asciiFold(ddlOp.name);
        const table = this.tablesByFoldedName.get(folded);
        if (!table) {
          if (ddlOp.ifExists) return this.snapshotCatalog();
          throw new SqlError(`no such table: ${ddlOp.name}`);
        }
        const ts = this.hlc.issue();
        // テーブル行とローカル索引を掃除
        const cur = this.store.openCursor(
          { startKey: new Uint8Array([KEY_PREFIX_DATA]), endKey: new Uint8Array([KEY_PREFIX_DATA + 1]) },
          ts,
        );
        const toDelete: Uint8Array[] = [];
        for (;;) {
          const ent = cur.next();
          if (!ent) break;
          if (ent.key.length >= 11) {
            const dv = new DataView(ent.key.buffer, ent.key.byteOffset, 11);
            if (dv.getUint32(3, false) === table.tableId) {
              toDelete.push(ent.key);
            }
          }
        }
        cur.close();
        for (const idx of table.indexes) {
          this.indexOwners.delete(asciiFold(idx.name));
          if (idx.kind === "global" || idx.kind === "unique") {
            const pref =
              idx.kind === "unique"
                ? encodeUniqueIndexPrefix(table.tableId, idx.indexId)
                : encodeGlobalIndexPrefix(table.tableId, idx.indexId);
            const end = prefixEnd(pref)!;
            const ic = this.store.openCursor({ startKey: pref, endKey: end }, ts);
            for (;;) {
              const ent = ic.next();
              if (!ent) break;
              toDelete.push(ent.key);
            }
            ic.close();
          }
        }
        for (const k of toDelete) this.store.putCommitted(k, null, ts);

        this.tablesById.delete(table.tableId);
        this.tablesByFoldedName.delete(folded);
        this.rowidCounters.delete(table.tableId);
        this.schemaEpoch++;
        return this.snapshotCatalog();
      }

      case "rename_table": {
        const oldFolded = asciiFold(ddlOp.oldName);
        const newFolded = asciiFold(ddlOp.newName);
        const table = this.tablesByFoldedName.get(oldFolded);
        if (!table) throw new SqlError(`no such table: ${ddlOp.oldName}`);
        if (oldFolded !== newFolded && this.tablesByFoldedName.has(newFolded)) {
          throw new SqlError(`there is already another table or index with this name: ${ddlOp.newName}`);
        }
        const renamed: TableSchema = { ...table, name: ddlOp.newName };
        this.tablesByFoldedName.delete(oldFolded);
        this.tablesById.set(table.tableId, renamed);
        this.tablesByFoldedName.set(newFolded, renamed);
        this.schemaEpoch++;
        return this.snapshotCatalog();
      }

      case "add_column": {
        const folded = asciiFold(ddlOp.tableName);
        const table = this.tablesByFoldedName.get(folded);
        if (!table) throw new SqlError(`no such table: ${ddlOp.tableName}`);
        if (table.columns.some((c) => asciiFold(c.name) === asciiFold(ddlOp.column.name))) {
          throw new SqlError(`duplicate column name: ${ddlOp.column.name}`);
        }
        const maxColId = table.columns.reduce((m, c) => Math.max(m, c.columnId), 0);
        const slotIndex = table.physicalSlots.length;
        const newCol: ColumnSchema = {
          columnId: maxColId + 1,
          name: ddlOp.column.name,
          slotIndex,
          declaredType: ddlOp.column.declaredType,
          affinity: ddlOp.column.affinity,
          collation: ddlOp.column.collation,
          notNull: ddlOp.column.notNull,
          defaultValue: ddlOp.column.defaultValue,
        };
        const newSlot: PhysicalSlotSchema = {
          slotIndex,
          columnId: newCol.columnId,
          dropped: false,
          defaultValue: ddlOp.column.defaultValue,
        };
        const updated: TableSchema = {
          ...table,
          columns: [...table.columns, newCol],
          physicalSlots: [...table.physicalSlots, newSlot],
        };
        this.tablesById.set(table.tableId, updated);
        this.tablesByFoldedName.set(folded, updated);
        this.schemaEpoch++;
        return this.snapshotCatalog();
      }

      case "create_index": {
        const foldedIdx = asciiFold(ddlOp.name);
        if (this.indexOwners.has(foldedIdx) || this.tablesByFoldedName.has(foldedIdx)) {
          if (ddlOp.ifNotExists) return this.snapshotCatalog();
          throw new SqlError(`index ${ddlOp.name} already exists`);
        }
        const table = this.tablesByFoldedName.get(asciiFold(ddlOp.tableName));
        if (!table) throw new SqlError(`no such table: ${ddlOp.tableName}`);
        const colByFolded = new Map(table.columns.map((c) => [asciiFold(c.name), c]));
        const keyColumns: IndexColumnSpec[] = ddlOp.columns.map((ref) => {
          const c = colByFolded.get(asciiFold(ref.columnName));
          if (!c) throw new SqlError(`no such column: ${ref.columnName}`);
          return {
            columnId: c.columnId,
            slotIndex: c.slotIndex,
            dir: ref.dir,
            collation: ref.collation,
          };
        });
        const indexId = this.nextIndexId++;
        const newIndex: IndexSchema = {
          indexId,
          name: ddlOp.name,
          tableId: table.tableId,
          kind: ddlOp.kind_,
          state: "public",
          keyColumns,
        };

        // 既存行をバックフィル (UNIQUE 索引なら一意性違反も同時に検証)
        const readTs = this.hlc.issue();
        const cur = this.store.openCursor(
          { startKey: new Uint8Array([KEY_PREFIX_DATA]), endKey: new Uint8Array([KEY_PREFIX_DATA + 1]) },
          readTs,
        );
        const backfillWrites: { key: Uint8Array; value: Uint8Array }[] = [];
        const uniqueSeen = new Set<string>();
        try {
          for (;;) {
            const ent = cur.next();
            if (!ent) break;
            if (!matchesDataHeader(ent.key, table.tableId, 0)) continue;
            const slots = decodeFullTableRow(ent.value, table);
            const idxVals = keyColumns.map((kc) => slots[kc.slotIndex] ?? null);
            const idxDirs = keyColumns.map((kc) => kc.dir);
            const idxColls = keyColumns.map((kc) => kc.collation);
            const pkVals = table.pkColumns.map((pk) => slots[pk.slotIndex] ?? null);
            const pkDirs = table.pkColumns.map((pk) => pk.dir);
            const pkColls = table.pkColumns.map((pk) => pk.collation);

            if (newIndex.kind === "local") {
              const slot = slot16Of(pkVals[0] ?? null, pkColls[0] ?? "BINARY");
              backfillWrites.push({
                key: encodeLocalIndexKey(
                  slot,
                  table.tableId,
                  indexId,
                  idxVals,
                  pkVals,
                  idxDirs,
                  pkDirs,
                  idxColls,
                  pkColls,
                ),
                value: encodeRow(idxVals),
              });
            } else if (newIndex.kind === "global") {
              backfillWrites.push({
                key: encodeGlobalIndexKey(
                  table.tableId,
                  indexId,
                  idxVals,
                  pkVals,
                  idxDirs,
                  pkDirs,
                  idxColls,
                  pkColls,
                ),
                value: encodeRow(idxVals),
              });
            } else {
              const hasNull = idxVals.some(
                (v) => v === null || (v.tag === "real" && Number.isNaN(v.value)),
              );
              const uKey = encodeUniqueIndexKey(
                table.tableId,
                indexId,
                idxVals,
                pkVals,
                idxDirs,
                pkDirs,
                idxColls,
                pkColls,
              );
              if (!hasNull) {
                const hex = keyToHex(uKey);
                if (uniqueSeen.has(hex)) {
                  throw new ConstraintError(`UNIQUE constraint failed: ${table.name}`);
                }
                uniqueSeen.add(hex);
              }
              backfillWrites.push({ key: uKey, value: encodeRow([...idxVals, ...pkVals]) });
            }
          }
        } finally {
          cur.close();
        }

        const commitTs = this.hlc.issue();
        for (const w of backfillWrites) {
          this.store.putCommitted(w.key, w.value, commitTs);
        }

        const updated: TableSchema = { ...table, indexes: [...table.indexes, newIndex] };
        this.tablesById.set(table.tableId, updated);
        this.tablesByFoldedName.set(asciiFold(table.name), updated);
        this.indexOwners.set(foldedIdx, { tableId: table.tableId, indexId });
        this.schemaEpoch++;
        return this.snapshotCatalog();
      }

      case "drop_index": {
        const foldedIdx = asciiFold(ddlOp.name);
        const owner = this.indexOwners.get(foldedIdx);
        if (!owner) {
          if (ddlOp.ifExists) return this.snapshotCatalog();
          throw new SqlError(`no such index: ${ddlOp.name}`);
        }
        const table = this.tablesById.get(owner.tableId);
        if (table) {
          const idx = table.indexes.find((i) => i.indexId === owner.indexId);
          if (idx) {
            const ts = this.hlc.issue();
            const toDelete: Uint8Array[] = [];
            if (idx.kind === "local") {
              const cur = this.store.openCursor(
                { startKey: new Uint8Array([KEY_PREFIX_DATA]), endKey: new Uint8Array([KEY_PREFIX_DATA + 1]) },
                ts,
              );
              for (;;) {
                const ent = cur.next();
                if (!ent) break;
                if (matchesDataHeader(ent.key, table.tableId, idx.indexId)) toDelete.push(ent.key);
              }
              cur.close();
            } else {
              const pref =
                idx.kind === "unique"
                  ? encodeUniqueIndexPrefix(table.tableId, idx.indexId)
                  : encodeGlobalIndexPrefix(table.tableId, idx.indexId);
              const cur = this.store.openCursor({ startKey: pref, endKey: prefixEnd(pref)! }, ts);
              for (;;) {
                const ent = cur.next();
                if (!ent) break;
                toDelete.push(ent.key);
              }
              cur.close();
            }
            for (const k of toDelete) this.store.putCommitted(k, null, ts);

            const updated: TableSchema = {
              ...table,
              indexes: table.indexes.filter((i) => i.indexId !== idx.indexId),
            };
            this.tablesById.set(table.tableId, updated);
            this.tablesByFoldedName.set(asciiFold(table.name), updated);
          }
        }
        this.indexOwners.delete(foldedIdx);
        this.schemaEpoch++;
        return this.snapshotCatalog();
      }
    }
  }

  async begin(opts?: { readOnly?: boolean; minReadTs?: HlcBytes }): Promise<TxnHandle> {
    this.logicalTime++;
    const readTs = opts?.minReadTs ? this.hlc.observe(opts.minReadTs) : this.hlc.issue();
    return new InMemTxnHandle(
      this,
      this.store,
      readTs,
      this.snapshotCatalog(),
      Boolean(opts?.readOnly),
      this.coprocessorRunner,
    );
  }

  allocateNextRowid(tableId: number): bigint {
    const next = (this.rowidCounters.get(tableId) ?? 0n) + 1n;
    this.rowidCounters.set(tableId, next);
    return next;
  }

  bumpRowidCounterIfNeeded(tableId: number, rowid: bigint): void {
    const cur = this.rowidCounters.get(tableId) ?? 0n;
    if (rowid > cur) this.rowidCounters.set(tableId, rowid);
  }

  commitStagedWrites(ops: readonly WriteOp[]): HlcBytes {
    this.logicalTime++;
    const commitTs = this.hlc.issue();
    for (const op of ops) {
      if (op.kind === "put") {
        this.store.putCommitted(op.key, op.value, commitTs);
        // IPK / hidden_rowid への明示挿入があったらカウンタを追い越させる
        if (op.key.length >= 11 && op.key[0] === KEY_PREFIX_DATA) {
          const dv = new DataView(op.key.buffer, op.key.byteOffset, 11);
          const tableId = dv.getUint32(3, false);
          const kind = dv.getUint32(7, false);
          if (kind === 0) {
            const table = this.tablesById.get(tableId);
            if (table && (table.rowidMode === "ipk" || table.rowidMode === "hidden_rowid")) {
              const slots = decodeFullTableRow(op.value, table);
              const pkSlot = table.pkColumns[0]!.slotIndex;
              const v = slots[pkSlot];
              if (v !== null && v !== undefined && v.tag === "int") {
                this.bumpRowidCounterIfNeeded(tableId, v.value);
              }
            }
          }
        }
      } else {
        this.store.putCommitted(op.key, null, commitTs);
      }
    }
    return commitTs;
  }
}

class InMemTxnHandle implements TxnHandle {
  private readonly writeLog: WriteOp[] = [];
  private closed = false;

  constructor(
    private readonly client: InMemTxnClient,
    private readonly store: InMemMvccStore,
    readonly readTs: HlcBytes,
    readonly catalog: CatalogSnapshot,
    readonly readOnly: boolean,
    private readonly coprocessorRunner: CoprocessorRunner<V2CoprocessorPlan>,
  ) {}

  private buildOverlayMap(): Map<string, { key: Uint8Array; value: Uint8Array | null }> {
    const m = new Map<string, { key: Uint8Array; value: Uint8Array | null }>();
    for (const op of this.writeLog) {
      const hex = keyToHex(op.key);
      m.set(hex, { key: op.key, value: op.kind === "put" ? op.value : null });
    }
    return m;
  }

  hasStagedWrites(): boolean {
    return this.writeLog.length > 0;
  }

  stageWrites(ops: readonly WriteOp[]): void {
    if (this.closed) throw new SqlError("transaction is closed");
    if (this.readOnly) throw new SqlError("attempt to write in a read-only transaction");
    for (const op of ops) this.writeLog.push(op);
  }

  createSavepoint(): number {
    return this.writeLog.length;
  }

  rollbackToSavepoint(marker: number): void {
    if (marker < 0 || marker > this.writeLog.length) {
      throw new RangeError(`invalid savepoint marker: ${marker}`);
    }
    this.writeLog.length = marker;
  }

  async allocateRowid(tableId: number): Promise<bigint> {
    const table = this.catalog.tablesById.get(tableId);
    for (;;) {
      const candidate = this.client.allocateNextRowid(tableId);
      if (!table) return candidate;
      // 既に取引内で明示挿入された rowid と衝突しないか確認
      const slot = slot16Of({ tag: "int", value: candidate }, "BINARY");
      const dataKey = encodeDataRowKey(slot, tableId, [{ tag: "int", value: candidate }]);
      const existing = await this.getPoint(dataKey);
      if (existing === null) return candidate;
    }
  }

  async getPoint(key: Uint8Array): Promise<Uint8Array | null> {
    this.client.metrics.pointGets++;
    // 自身の未確定書込を後ろから探索 (RYOW)
    for (let i = this.writeLog.length - 1; i >= 0; i--) {
      const op = this.writeLog[i]!;
      if (bytesEqual(op.key, key)) {
        return op.kind === "put" ? new Uint8Array(op.value) : null;
      }
    }
    return this.store.get(key, this.readTs);
  }

  async *scanKv(
    span: KeySpan,
    opts?: { reverse?: boolean; limit?: number; recordReadSpan?: boolean },
  ): AsyncIterable<KvEntry> {
    this.client.metrics.kvScans++;
    const reverse = Boolean(opts?.reverse);
    const limit = opts?.limit;

    const merged = new Map<string, KvEntry>();
    const cur = this.store.openCursor(span, this.readTs, false);
    try {
      for (;;) {
        const ent = cur.next();
        if (!ent) break;
        merged.set(keyToHex(ent.key), ent);
      }
    } finally {
      cur.close();
    }

    // 未確定書込を重ねる (RYOW)
    if (this.writeLog.length > 0) {
      const overlay = this.buildOverlayMap();
      for (const [hex, rec] of overlay) {
        if (compareBytes(rec.key, span.startKey) < 0 || compareBytes(rec.key, span.endKey) >= 0) {
          continue;
        }
        if (rec.value === null) {
          merged.delete(hex);
        } else {
          merged.set(hex, { key: rec.key, value: rec.value });
        }
      }
    }

    const entries = [...merged.values()].sort((a, b) =>
      reverse ? compareBytes(b.key, a.key) : compareBytes(a.key, b.key),
    );
    let emitted = 0;
    for (const ent of entries) {
      if (limit !== undefined && emitted >= limit) break;
      yield ent;
      emitted++;
    }
  }

  async *execCoprocessor<TPlan extends CoprocessorPlanBase>(
    spans: readonly KeySpan[],
    buildPlanForRegion: (regionSpan: KeySpan) => TPlan,
  ): AsyncIterable<Batch> {
    this.client.metrics.coprocessorCalls++;
    const runner = this.coprocessorRunner as unknown as CoprocessorRunner<TPlan>;

    // 4 つの仮想 Region を巡回し、要求 spans と交差する領域ごとに Coprocessor を実行する。
    for (const regionSpan of VIRTUAL_REGION_SPANS) {
      const clipped: KeySpan[] = [];
      for (const sp of spans) {
        const inter = intersectSpans(sp, regionSpan);
        if (inter) clipped.push(inter);
      }
      if (clipped.length === 0) continue;

      this.client.metrics.coprocessorRegionsTouched++;
      const plan = buildPlanForRegion(regionSpan);

      for (const subSpan of clipped) {
        let resumeKey: Uint8Array | null = null;
        for (;;) {
          const res = runner(this.store, subSpan, this.readTs, plan, resumeKey);
          // 契約検証: Coprocessor が返す Batch は必ず compact() 済み (selection なし) であること。
          if (res.batch.selection !== undefined) {
            throw new Error("CoprocessorExecResult contract violated: batch is not compacted");
          }
          if (res.batch.rowCount > 0) {
            yield res.batch;
          }
          if (!res.nextResumeKey) break;
          resumeKey = res.nextResumeKey;
        }
      }
    }
  }

  async commit(): Promise<{ commitTs: HlcBytes }> {
    if (this.closed) throw new SqlError("transaction already closed");
    this.closed = true;
    if (this.writeLog.length === 0) {
      return { commitTs: this.readTs };
    }
    const commitTs = this.client.commitStagedWrites(this.writeLog);
    this.writeLog.length = 0;
    return { commitTs };
  }

  async rollback(): Promise<void> {
    this.closed = true;
    this.writeLog.length = 0;
  }
}

export { KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX };
