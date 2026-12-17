// Lane 1-B 単体・統合・SLT 検証用のインメモリ `TxnClient` / `TxnHandle` 実装。
//
// 特徴:
// - `src/contracts/phase1.ts` の契約をそのまま実装する。
// - キー空間 `[0x00, 0xff)` を仮想 Region に分割し (既定では表 1..8 をそれぞれ 4 分割)、`execCoprocessor` で各 Region ごとに
//   `runV2Coprocessor` を `resumeKey` ページング込みで呼び出すことで、複数リージョン間マージ・
//   `slot16` 分散・2 段階 Partial/Final 集約・局所 TopN を Lane 1-B 内で実戦検証できる。
// - Read-Your-Own-Writes (`stageWrites` 重ね合わせ)、Savepoint (`createSavepoint` / `rollbackToSavepoint`)、
//   HLC MVCC スナップショット、DDL (`CREATE/DROP/ALTER TABLE`, `CREATE/DROP INDEX` バックフィル含む) を完全実装。
// - 取引の中の DDL (`stageDdl`、Q9) はカタログの変更規則を MetaDO と共有し、commit で書込と一緒に公開する。

import type { Batch } from "../../src/batch";
import {
  KEY_PREFIX_GLOBAL_INDEX,
  KEY_PREFIX_UNIQUE_INDEX,
  bytesEqual,
  compareBytes,
  decodeDataKeyHeader,
  encodeDataRowKey,
  encodeDataSlotPrefix,
  encodeDataTableSpan,
  encodeFtsTableSpan,
  encodeGlobalIndexKey,
  encodeGlobalIndexPrefix,
  encodeLocalIndexKey,
  encodeUniqueIndexKey,
  encodeUniqueIndexPrefix,
  nextKeyAfter,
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
  type SchemaState,
  type SyncKvCursor,
  type SyncMvccReadable,
  type TableSchema,
  type TxnBehavior,
  type TxnClient,
  type TxnHandle,
  type WriteOp,
} from "../../src/contracts/phase1";
import { ConflictError, ConstraintError, SqlError, StaleSchemaError } from "../../src/errors";
import { header, stagedIndexWrites, wholeSpace } from "../../src/meta/ddl-kv";
import { mutate, snapshot, type CatalogState } from "../../src/meta/meta-kernel";
import { HlcClock, compareHlc, type HlcBytes } from "../../src/hlc";
import { applyAffinity, asciiFold, type SqlValue } from "../../src/value";
import { decodeFullTableRow, indexMatchesRow } from "../../src/codec/index-entry";
import { matchesDataHeader, runV2Coprocessor } from "../../src/exec/coprocessor";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import { SeededRng } from "./virtual-runtime";
import { spansFromCuts, tableSlotCuts } from "./region-cuts";

/** 単一 Region 境界 (全キー空間 [0x00, 0xff) を 1 リージョンで保持)。 */
export const SINGLE_REGION_SPANS: readonly KeySpan[] = [
  { startKey: KEYSPACE_START, endKey: KEYSPACE_END },
];

/**
 * 既定の仮想 Region 境界。表ごとの全キーは連続区間に収まる (軸 B) ので、試験が作る表 1..8 をそれぞれ slot16 で 4 分割し
 * (どの表も 4 つの Region にまたがる)、g/ と u/ も別の Region に置く。Region 数は 1 + 8 × 3 + 2 = 27。
 */
export const VIRTUAL_REGION_SPANS: readonly KeySpan[] = spansFromCuts([
  ...tableSlotCuts([1, 2, 3, 4, 5, 6, 7, 8], 4),
  new Uint8Array([KEY_PREFIX_GLOBAL_INDEX]),
  new Uint8Array([KEY_PREFIX_UNIQUE_INDEX]),
]);

/** 決定的な乱数シードから N 個 (1..64) の連続・互いに素な仮想 Region 境界列を生成する。 */
export function buildRandomRegionSpans(seed: number, regionCount: number): KeySpan[] {
  if (regionCount <= 1) return [...SINGLE_REGION_SPANS];
  const rng = new SeededRng(seed);
  const splitKeys: Uint8Array[] = [];
  const seen = new Set<string>();
  const needed = regionCount - 1;

  // d/ 空間 (slot16 境界) と g/, u/ 空間にランダム分割点を散らす
  const pushSplit = (k: Uint8Array) => {
    const hex = keyToHex(k);
    if (seen.has(hex)) return;
    if (compareBytes(k, KEYSPACE_START) <= 0 || compareBytes(k, KEYSPACE_END) >= 0) return;
    seen.add(hex);
    splitKeys.push(k);
  };

  // d/ は表ごとの区間 (軸 B) なので、d/ の先頭で切っても表は分かれない。少ない Region 数でも試験の主な表が
  // 複数 Region にまたがるよう、最初の切れ目は表 1・表 2 の slot16 空間の中、g/ の先頭、表 3、u/ の先頭、表 4 の順に置く
  // (slot16 の位置は中央付近の乱数。十数行の小さな表でも行が両側に分かれる)。残りは表 1..6 の slot16 空間・表の境目・
  // g/・u/ の索引の境目へ乱数で散らす。
  const middle = () => rng.int(0x6000, 0xa000);
  const priority = [
    () => encodeDataSlotPrefix(1, middle()),
    () => encodeDataSlotPrefix(2, middle()),
    () => new Uint8Array([KEY_PREFIX_GLOBAL_INDEX]),
    () => encodeDataSlotPrefix(3, middle()),
    () => new Uint8Array([KEY_PREFIX_UNIQUE_INDEX]),
    () => encodeDataSlotPrefix(4, middle()),
  ];
  for (const cut of priority.slice(0, needed)) pushSplit(cut());
  while (splitKeys.length < needed) {
    const pick = rng.int(0, 10);
    const tableId = rng.int(1, 7);
    if (pick < 7) {
      pushSplit(encodeDataSlotPrefix(tableId, rng.int(1, 0xffff)));
    } else if (pick === 7) {
      pushSplit(encodeDataTableSpan(tableId).startKey);
    } else {
      const prefix = pick === 8 ? encodeGlobalIndexPrefix : encodeUniqueIndexPrefix;
      pushSplit(prefix(tableId, rng.int(1, 8)));
    }
  }

  splitKeys.sort(compareBytes);
  const spans: KeySpan[] = [];
  let prev: Uint8Array = KEYSPACE_START;
  for (const cut of splitKeys) {
    spans.push({ startKey: prev, endKey: cut });
    prev = cut;
  }
  spans.push({ startKey: prev, endKey: KEYSPACE_END });
  return spans;
}

/** 2 つの半開区間 [a.startKey, a.endKey) と [b.startKey, b.endKey) が交差するか判定する。 */
export function spansOverlap(a: KeySpan, b: KeySpan): boolean {
  const start = compareBytes(a.startKey, b.startKey) >= 0 ? a.startKey : b.startKey;
  const end = compareBytes(a.endKey, b.endKey) <= 0 ? a.endKey : b.endKey;
  return compareBytes(start, end) < 0;
}

/** 2 つの区間集合が 1 か所でも交差するか判定する。 */
export function spanSetsOverlap(a: readonly KeySpan[], b: readonly KeySpan[]): boolean {
  for (const sa of a) {
    for (const sb of b) {
      if (spansOverlap(sa, sb)) return true;
    }
  }
  return false;
}

/** 区間列を startKey 順に整列し、重なり・隣接区間を正規統合する。 */
export function normalizeKeySpans(spans: readonly KeySpan[]): KeySpan[] {
  const valid = spans.filter((s) => compareBytes(s.startKey, s.endKey) < 0);
  if (valid.length <= 1) return valid.map((s) => ({ startKey: new Uint8Array(s.startKey), endKey: new Uint8Array(s.endKey) }));
  const sorted = [...valid].sort((a, b) => compareBytes(a.startKey, b.startKey));
  const merged: KeySpan[] = [
    { startKey: new Uint8Array(sorted[0]!.startKey), endKey: new Uint8Array(sorted[0]!.endKey) },
  ];
  for (let i = 1; i < sorted.length; i++) {
    const cur = sorted[i]!;
    const prev = merged[merged.length - 1]!;
    if (compareBytes(cur.startKey, prev.endKey) <= 0) {
      if (compareBytes(cur.endKey, prev.endKey) > 0) {
        merged[merged.length - 1] = { startKey: prev.startKey, endKey: new Uint8Array(cur.endKey) };
      }
    } else {
      merged.push({ startKey: new Uint8Array(cur.startKey), endKey: new Uint8Array(cur.endKey) });
    }
  }
  return merged;
}

/** キー k が区間集合 spans のいずれかに含まれるか判定する。 */
export function keyInSpans(key: Uint8Array, spans: readonly KeySpan[]): boolean {
  for (const sp of spans) {
    if (compareBytes(key, sp.startKey) >= 0 && compareBytes(key, sp.endKey) < 0) {
      return true;
    }
  }
  return false;
}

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

/** 行 `slots` に対する索引エントリ (キーと値) を DML (`src/exec/dml.ts`) と同じ規約で組み立てる。 */
export function indexEntryForRow(
  table: TableSchema,
  index: IndexSchema,
  slots: readonly SqlValue[],
): { readonly key: Uint8Array; readonly value: Uint8Array } | null {
  if (!indexMatchesRow(table, index, slots)) return null;
  const idxVals = index.keyColumns.map((kc) => slots[kc.slotIndex] ?? null);
  const idxDirs = index.keyColumns.map((kc) => kc.dir);
  const idxColls = index.keyColumns.map((kc) => kc.collation);
  const pkVals = table.pkColumns.map((pk) => slots[pk.slotIndex] ?? null);
  const pkDirs = table.pkColumns.map((pk) => pk.dir);
  const pkColls = table.pkColumns.map((pk) => pk.collation);
  if (index.kind === "local") {
    const slot = slot16Of(pkVals[0] ?? null, pkColls[0] ?? "BINARY");
    return {
      key: encodeLocalIndexKey(table.tableId, slot, index.indexId, idxVals, pkVals, idxDirs, pkDirs, idxColls, pkColls),
      value: encodeRow(idxVals),
    };
  }
  if (index.kind === "global") {
    return {
      key: encodeGlobalIndexKey(table.tableId, index.indexId, idxVals, pkVals, idxDirs, pkDirs, idxColls, pkColls),
      value: encodeRow(idxVals),
    };
  }
  return {
    key: encodeUniqueIndexKey(table.tableId, index.indexId, idxVals, pkVals, idxDirs, pkDirs, idxColls, pkColls),
    value: encodeRow([...idxVals, ...pkVals]),
  };
}

/** キーが表 `table` の索引 `index` のエントリか。 */
export function isIndexEntryKey(key: Uint8Array, table: TableSchema, index: IndexSchema): boolean {
  if (index.kind === "local") return matchesDataHeader(key, table.tableId, index.indexId);
  const pref =
    index.kind === "unique"
      ? encodeUniqueIndexPrefix(table.tableId, index.indexId)
      : encodeGlobalIndexPrefix(table.tableId, index.indexId);
  return key.length >= pref.length && bytesEqual(key.subarray(0, pref.length), pref);
}

/** F1 (Q4) の索引構築順と撤去順。隣り合う状態の間だけを 1 epoch で進める。 */
const F1_BUILD_ORDER: readonly SchemaState[] = ["absent", "delete_only", "write_only", "reorg", "public"];
const F1_REMOVE_ORDER: readonly SchemaState[] = ["public", "write_only", "delete_only", "absent"];

function isF1Step(from: SchemaState, to: SchemaState): boolean {
  const b = F1_BUILD_ORDER.indexOf(from);
  if (b >= 0 && F1_BUILD_ORDER[b + 1] === to) return true;
  const r = F1_REMOVE_ORDER.indexOf(from);
  return r >= 0 && F1_REMOVE_ORDER[r + 1] === to;
}

/** F1 の epoch を保持する者 (Worker の借用、または未終了の取引)。 */
interface EpochHolder {
  readonly heldEpoch: number;
}

/** 索引 backfill の時刻 S (Q4 `fill`)。 */
interface BackfillState {
  readonly snapshotTs: HlcBytes;
  done: boolean;
}

/** 索引と全表走査の照合結果 (Q4 `publicIndexExact`)。キーは 16 進。 */
export interface IndexConsistency {
  readonly expected: number;
  readonly actual: number;
  readonly missing: readonly string[];
  readonly orphan: readonly string[];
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

  clone(): InMemMvccStore {
    const copy = new InMemMvccStore();
    for (const [hex, rec] of this.map) {
      copy.map.set(hex, {
        key: new Uint8Array(rec.key),
        versions: rec.versions.map((v) => ({
          ts: new Uint8Array(v.ts),
          value: v.value ? new Uint8Array(v.value) : null,
        })),
      });
    }
    return copy;
  }

  mutateOutsideSpans(spans: readonly KeySpan[], mode: "delete" | "corrupt"): number {
    let mutated = 0;
    const toDelete: string[] = [];
    for (const [hex, rec] of this.map) {
      if (keyInSpans(rec.key, spans)) continue;
      mutated++;
      if (mode === "delete") {
        toDelete.push(hex);
      } else {
        for (let i = 0; i < rec.versions.length; i++) {
          const v = rec.versions[i]!;
          if (v.value !== null) {
            rec.versions[i] = { ts: v.ts, value: new Uint8Array([0xde, 0xad, 0xbe, 0xef]) };
          }
        }
      }
    }
    for (const hex of toDelete) this.map.delete(hex);
    return mutated;
  }

  countLiveEntries(readTs: HlcBytes): number {
    let n = 0;
    for (const rec of this.map.values()) {
      if (readMvccAt(rec.versions, readTs) !== null) n++;
    }
    return n;
  }

  putCommitted(key: Uint8Array, value: Uint8Array | null, commitTs: HlcBytes): void {
    const hex = keyToHex(key);
    let rec = this.map.get(hex);
    if (!rec) {
      rec = { key: new Uint8Array(key), versions: [] };
      this.map.set(hex, rec);
    }
    rec.versions.push({ ts: commitTs, value: value ? new Uint8Array(value) : null });
  }

  /**
   * 時刻 `ts` の版を履歴の時刻順の位置へ差し込む (F1 backfill 用)。`ts` より新しい版 (墓標を含む) が
   * あればそれが勝つ (Q4: S の版として書くので、S より新しい墓標には負ける)。
   */
  putAtTs(key: Uint8Array, value: Uint8Array | null, ts: HlcBytes): void {
    const hex = keyToHex(key);
    let rec = this.map.get(hex);
    if (!rec) {
      rec = { key: new Uint8Array(key), versions: [] };
      this.map.set(hex, rec);
    }
    let pos = rec.versions.length;
    while (pos > 0 && compareHlc(rec.versions[pos - 1]!.ts, ts) > 0) pos--;
    rec.versions.splice(pos, 0, { ts, value: value ? new Uint8Array(value) : null });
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
  coprocessorPages: number;
  coprocessorRegionsTouched: number;
  kvScans: number;
  pointGets: number;
  /** batchGet の呼出回数 (束ごとに 1)。 */
  batchGets: number;
  /** batchGet で尋ねたキーの延べ数。 */
  batchGetKeys: number;
}

export interface InMemTxnClientOptions {
  readonly coprocessorRunner?: CoprocessorRunner<V2CoprocessorPlan>;
  /** 仮想 Region 分割境界 (昇順・連続・[KEYSPACE_START, KEYSPACE_END) を被覆)。既定は 4 仮想 Region。 */
  readonly regionSpans?: readonly KeySpan[];
  /** Coprocessor 1 ページあたりの最大返却行数 (テスト用に小さくして多段 resumeKey を強制できる)。 */
  readonly maxBatchRows?: number;
  /** true のとき commit() で並行取引書込との ReadSpan / Write 衝突を検査して ConflictError を投げる。 */
  readonly enforceSerializable?: boolean;
  /** true のとき確定した書込 (`WriteOp` の種類を含む) を `committedOps` に記録する (F1 墓標の観測用)。 */
  readonly recordWriteOps?: boolean;
}

interface CommittedWriteRecord {
  readonly commitTs: HlcBytes;
  readonly writtenKeys: readonly Uint8Array[];
}

export class InMemTxnClient implements TxnClient {
  private store = new InMemMvccStore();
  private logicalTime = 1_000_000;
  private hlc = new HlcClock({ now: () => this.logicalTime });
  private schemaEpoch = 1;
  private nextTableId = 1;
  private nextIndexId = 1;
  private readonly tablesById = new Map<number, TableSchema>();
  private readonly tablesByFoldedName = new Map<string, TableSchema>();
  /** ユーザ索引 (CREATE INDEX) の名前空間。制約索引 (origin "pk" / "unique_constraint") はここに入れず表に従属させる。 */
  private readonly indexOwners = new Map<string, { tableId: number; indexId: number }>();
  private readonly rowidCounters = new Map<number, bigint>();
  private readonly commitHistory: CommittedWriteRecord[] = [];
  private lastReadSpans: KeySpan[] = [];
  private readonly coprocessorRunner: CoprocessorRunner<V2CoprocessorPlan>;
  readonly regionSpans: readonly KeySpan[];
  readonly maxBatchRows?: number;
  readonly enforceSerializable: boolean;
  /** テスト検証用: 直近の begin() 呼び出し引数履歴。 */
  readonly beginCalls: {
    readonly readOnly: boolean;
    readonly minReadTs?: HlcBytes;
    readonly behavior?: TxnBehavior;
  }[] = [];
  /** テスト検証用: 残り指定回数の scan/get/coprocessor 呼出で StaleSchemaError を注入する。 */
  private staleSchemaInjectRemaining = 0;
  /** F1: epoch の保持者 (Worker の借用と未終了の取引)。 */
  private readonly epochHolders = new Set<EpochHolder>();
  /** F1: 索引 ID ごとの backfill 状態。 */
  private readonly backfills = new Map<number, BackfillState>();
  readonly recordWriteOps: boolean;
  /** `recordWriteOps` のとき、確定した取引ごとの書込 (確定順)。 */
  readonly committedOps: { readonly commitTs: HlcBytes; readonly ops: readonly WriteOp[] }[] = [];

  readonly metrics: InMemMetrics = {
    coprocessorCalls: 0,
    coprocessorPages: 0,
    coprocessorRegionsTouched: 0,
    kvScans: 0,
    pointGets: 0,
    batchGets: 0,
    batchGetKeys: 0,
  };

  constructor(
    optsOrRunner: InMemTxnClientOptions | CoprocessorRunner<V2CoprocessorPlan> = {},
  ) {
    if (typeof optsOrRunner === "function") {
      this.coprocessorRunner = optsOrRunner;
      this.regionSpans = VIRTUAL_REGION_SPANS;
      this.maxBatchRows = undefined;
      this.enforceSerializable = false;
      this.recordWriteOps = false;
    } else {
      this.coprocessorRunner = optsOrRunner.coprocessorRunner ?? runV2Coprocessor;
      this.regionSpans = optsOrRunner.regionSpans ?? VIRTUAL_REGION_SPANS;
      this.maxBatchRows = optsOrRunner.maxBatchRows;
      this.enforceSerializable = Boolean(optsOrRunner.enforceSerializable);
      this.recordWriteOps = Boolean(optsOrRunner.recordWriteOps);
    }
  }

  resetMetrics(): void {
    this.metrics.coprocessorCalls = 0;
    this.metrics.coprocessorPages = 0;
    this.metrics.coprocessorRegionsTouched = 0;
    this.metrics.kvScans = 0;
    this.metrics.pointGets = 0;
    this.metrics.batchGets = 0;
    this.metrics.batchGetKeys = 0;
  }

  getLastReadSpans(): KeySpan[] {
    return normalizeKeySpans(this.lastReadSpans);
  }

  setLastReadSpans(spans: readonly KeySpan[]): void {
    this.lastReadSpans = spans.map((s) => ({
      startKey: new Uint8Array(s.startKey),
      endKey: new Uint8Array(s.endKey),
    }));
  }

  getStore(): SyncMvccReadable {
    return this.store;
  }

  currentReadTs(): HlcBytes {
    return this.hlc.issue();
  }

  /** 現在の状態 (MVCC ストア・カタログ・カウンタ) を複製し、指定 ReadSpan 外の KV を削除または破壊した別クライアントを返す。 */
  cloneWithMutatedOutsideSpans(
    keepSpans: readonly KeySpan[],
    mode: "delete" | "corrupt",
  ): { client: InMemTxnClient; mutatedCount: number } {
    const copy = new InMemTxnClient({
      coprocessorRunner: this.coprocessorRunner,
      regionSpans: this.regionSpans,
      maxBatchRows: this.maxBatchRows,
      enforceSerializable: this.enforceSerializable,
    });
    copy.store = this.store.clone();
    copy.logicalTime = this.logicalTime;
    copy.hlc = new HlcClock({ now: () => copy.logicalTime });
    copy.hlc.observe(this.hlc.issue());
    copy.schemaEpoch = this.schemaEpoch;
    copy.nextTableId = this.nextTableId;
    copy.nextIndexId = this.nextIndexId;
    for (const [k, v] of this.tablesById) copy.tablesById.set(k, v);
    for (const [k, v] of this.tablesByFoldedName) copy.tablesByFoldedName.set(k, v);
    for (const [k, v] of this.indexOwners) copy.indexOwners.set(k, { ...v });
    for (const [k, v] of this.rowidCounters) copy.rowidCounters.set(k, v);
    const mutatedCount = copy.store.mutateOutsideSpans(keepSpans, mode);
    return { client: copy, mutatedCount };
  }

  /** 現在の状態 (MVCC ストア・カタログ・カウンタ) を無変更で丸ごと複製する。 */
  cloneState(): InMemTxnClient {
    return this.cloneWithMutatedOutsideSpans(SINGLE_REGION_SPANS, "delete").client;
  }

  snapshotCatalog(): CatalogSnapshot {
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
        if (this.indexOwners.has(folded)) {
          throw new SqlError(`there is already an index named ${ddlOp.name}`);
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
          // カタログの既定値は常に列の親和性を適用した正規化値 (契約 `ColumnSchema.defaultValue`)。
          const defaultValue = applyAffinity(spec.defaultValue, spec.affinity);
          physicalSlots.push({ slotIndex, columnId, dropped: false, defaultValue });
          columns.push({
            columnId,
            name: spec.name,
            slotIndex,
            declaredType: spec.declaredType,
            affinity: spec.affinity,
            collation: spec.collation,
            notNull: spec.notNull,
            defaultValue,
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
            origin: u.origin ?? "unique_constraint",
            state: "public",
            keyColumns,
          };
          indexes.push(idxSchema);
        }

        const tableSchema: TableSchema = {
          tableId,
          name: ddlOp.name,
          rowidMode: ddlOp.rowidMode,
          pkColumns,
          columns,
          physicalSlots,
          indexes,
          ...(ddlOp.pkConstraintOrder !== undefined ? { pkConstraintOrder: ddlOp.pkConstraintOrder } : {}),
          ...(ddlOp.fts !== undefined ? { fts: ddlOp.fts } : {}),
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
        // テーブル行とローカル索引を掃除 (表の区間だけを読む)
        const cur = this.store.openCursor(encodeDataTableSpan(table.tableId), ts);
        const toDelete: Uint8Array[] = [];
        for (;;) {
          const ent = cur.next();
          if (!ent) break;
          if (decodeDataKeyHeader(ent.key)?.tableId === table.tableId) toDelete.push(ent.key);
        }
        cur.close();
        if (table.fts) {
          const fc = this.store.openCursor(encodeFtsTableSpan(table.tableId), ts);
          for (;;) {
            const ent = fc.next();
            if (!ent) break;
            toDelete.push(ent.key);
          }
          fc.close();
        }
        for (const idx of table.indexes) {
          if ((idx.origin ?? "user") === "user") this.indexOwners.delete(asciiFold(idx.name));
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
        if (table.fts && table.columns.some((c) => asciiFold(c.name) === newFolded)) {
          throw new SqlError(`vtable constructor failed: ${ddlOp.newName}`);
        }
        if (oldFolded !== newFolded && (this.tablesByFoldedName.has(newFolded) || this.indexOwners.has(newFolded))) {
          throw new SqlError(`there is already another table or index with this name: ${ddlOp.newName}`);
        }
        // SQLite と同じく制約索引 `sqlite_autoindex_<表>_<n>` も新しい表名へ付け替える。制約索引は表に従属し
        // ユーザ索引の名前空間に入らないため、旧名で表を作り直しても衝突しない (I4: RENAME 非衝突)。
        const oldPrefix = `sqlite_autoindex_${table.name}_`;
        const renamed: TableSchema = {
          ...table,
          name: ddlOp.newName,
          indexes: table.indexes.map((idx) =>
            (idx.origin ?? "user") !== "user" && idx.name.startsWith(oldPrefix)
              ? { ...idx, name: `sqlite_autoindex_${ddlOp.newName}_${idx.name.slice(oldPrefix.length)}` }
              : idx,
          ),
        };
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
        if (table.fts) throw new SqlError("virtual tables may not be altered");
        if (table.columns.some((c) => asciiFold(c.name) === asciiFold(ddlOp.column.name))) {
          throw new SqlError(`duplicate column name: ${ddlOp.column.name}`);
        }
        const maxColId = table.columns.reduce((m, c) => Math.max(m, c.columnId), 0);
        const slotIndex = table.physicalSlots.length;
        const defaultValue = applyAffinity(ddlOp.column.defaultValue, ddlOp.column.affinity);
        const newCol: ColumnSchema = {
          columnId: maxColId + 1,
          name: ddlOp.column.name,
          slotIndex,
          declaredType: ddlOp.column.declaredType,
          affinity: ddlOp.column.affinity,
          collation: ddlOp.column.collation,
          notNull: ddlOp.column.notNull,
          defaultValue,
        };
        const newSlot: PhysicalSlotSchema = {
          slotIndex,
          columnId: newCol.columnId,
          dropped: false,
          defaultValue,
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
        // SQLite は同名の表があれば IF NOT EXISTS でも失敗する (索引が既にあるときだけ黙って成功する)。
        if (this.tablesByFoldedName.has(foldedIdx)) {
          throw new SqlError(`there is already a table named ${ddlOp.name}`);
        }
        if (this.indexOwners.has(foldedIdx)) {
          if (ddlOp.ifNotExists) return this.snapshotCatalog();
          throw new SqlError(`index ${ddlOp.name} already exists`);
        }
        const table = this.tablesByFoldedName.get(asciiFold(ddlOp.tableName));
        if (!table) throw new SqlError(`no such table: ${ddlOp.tableName}`);
        if (table.fts) throw new SqlError("virtual tables may not be indexed");
        if ((ddlOp.tableId !== undefined || ddlOp.whereExpr !== undefined) && table.tableId !== ddlOp.tableId) {
          throw new StaleSchemaError(Math.max(0, this.schemaEpoch - 1), this.schemaEpoch);
        }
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
          origin: "user",
          state: "public",
          keyColumns,
          ...(ddlOp.whereExpr !== undefined ? { whereExpr: ddlOp.whereExpr } : {}),
        };

        // 既存行をバックフィル (UNIQUE 索引なら一意性違反も同時に検証)
        const readTs = this.hlc.issue();
        const cur = this.store.openCursor(encodeDataTableSpan(table.tableId), readTs);
        const backfillWrites: { key: Uint8Array; value: Uint8Array }[] = [];
        const uniqueSeen = new Set<string>();
        try {
          for (;;) {
            const ent = cur.next();
            if (!ent) break;
            if (!matchesDataHeader(ent.key, table.tableId, 0)) continue;
            const slots = decodeFullTableRow(table, ent.value);
            if (!indexMatchesRow(table, newIndex, slots)) continue;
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
                  table.tableId,
                  slot,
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
          for (const t of this.tablesById.values()) {
            if (t.indexes.some((i) => (i.origin ?? "user") !== "user" && asciiFold(i.name) === foldedIdx)) {
              throw new SqlError("index associated with UNIQUE or PRIMARY KEY constraint cannot be dropped");
            }
          }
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
              const cur = this.store.openCursor(encodeDataTableSpan(table.tableId), ts);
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

  /** テスト用: 次回以降の読取/実行で指定回数だけ StaleSchemaError を発生させる。 */
  injectStaleSchemaErrors(count: number): void {
    this.staleSchemaInjectRemaining = count;
  }

  /** 内部用: StaleSchemaError 注入カウンタを消費する。 */
  maybeThrowStaleSchema(expectedEpoch: number): void {
    if (this.staleSchemaInjectRemaining > 0) {
      this.staleSchemaInjectRemaining--;
      this.schemaEpoch++;
      throw new StaleSchemaError(expectedEpoch, this.schemaEpoch);
    }
  }

  async begin(opts?: {
    readOnly?: boolean;
    minReadTs?: HlcBytes;
    behavior?: TxnBehavior;
  }): Promise<TxnHandle> {
    return this.beginWithCatalog(this.snapshotCatalog(), opts);
  }

  /** 指定のカタログ版 (Worker が借りている epoch) で取引を始める。取引は終了まで epoch の保持者になる。 */
  beginWithCatalog(
    catalog: CatalogSnapshot,
    opts?: { readOnly?: boolean; minReadTs?: HlcBytes; behavior?: TxnBehavior },
  ): InMemTxnHandle {
    this.logicalTime++;
    const readTs = opts?.minReadTs ? this.hlc.observe(opts.minReadTs) : this.hlc.issue();
    this.beginCalls.push({
      readOnly: Boolean(opts?.readOnly),
      minReadTs: opts?.minReadTs ? new Uint8Array(opts.minReadTs) : undefined,
      behavior: opts?.behavior,
    });
    const handle = new InMemTxnHandle(
      this,
      this.store,
      readTs,
      catalog,
      Boolean(opts?.readOnly),
      this.coprocessorRunner,
    );
    this.epochHolders.add(handle);
    return handle;
  }

  /** 内部用: 取引の終了で epoch の保持をやめる。 */
  releaseEpochHolder(holder: EpochHolder): void {
    this.epochHolders.delete(holder);
  }

  // ---- F1 式オンライン索引構築 (Q4 `specs/q4_f1_online_ddl.qnt`) のテスト用ハーネス ----

  /** F1 の Worker を作る。作成時点の最新 epoch を借り、`renew()` まで同じカタログ版で文を実行する。 */
  f1Worker(): InMemF1Worker {
    const w = new InMemF1Worker(this);
    this.epochHolders.add(w);
    return w;
  }

  /** 内部用: Worker の借用を登録・解除する。 */
  registerLease(w: InMemF1Worker, active: boolean): void {
    if (active) this.epochHolders.add(w);
    else this.epochHolders.delete(w);
  }

  /** 現在の epoch より古い版を保持する者がいなければ true (Q4 `publish`: held ⊆ {epoch})。 */
  canPublishEpoch(): boolean {
    for (const h of this.epochHolders) {
      if (h.heldEpoch < this.schemaEpoch) return false;
    }
    return true;
  }

  private assertF1Window(): void {
    if (!this.canPublishEpoch()) {
      const held = [...this.epochHolders].map((h) => h.heldEpoch);
      throw new Error(`F1 window violated: holders at epochs [${held.join(",")}] while publishing past ${this.schemaEpoch}`);
    }
  }

  private findUserIndex(name: string): { table: TableSchema; index: IndexSchema } {
    const owner = this.indexOwners.get(asciiFold(name));
    if (!owner) throw new SqlError(`no such index: ${name}`);
    const table = this.tablesById.get(owner.tableId)!;
    const index = table.indexes.find((i) => i.indexId === owner.indexId)!;
    return { table, index };
  }

  /** `CREATE INDEX` を backfill なしの `absent` 状態で公開する (1 epoch)。 */
  createIndexOnline(op: Extract<CatalogDdlMutation, { kind: "create_index" }>): CatalogSnapshot {
    this.assertF1Window();
    const foldedIdx = asciiFold(op.name);
    if (this.tablesByFoldedName.has(foldedIdx) || this.indexOwners.has(foldedIdx)) {
      throw new SqlError(`index ${op.name} already exists`);
    }
    const table = this.tablesByFoldedName.get(asciiFold(op.tableName));
    if (!table) throw new SqlError(`no such table: ${op.tableName}`);
    if ((op.tableId !== undefined || op.whereExpr !== undefined) && table.tableId !== op.tableId) {
      throw new StaleSchemaError(Math.max(0, this.schemaEpoch - 1), this.schemaEpoch);
    }
    if (op.kind_ === "unique") {
      // このハーネスの backfill は S の版を書くだけで、行どうしの重複を見分けない (Q4 の一意索引)。一意索引のオンライン作成は、
      // 分散実装の試験 (test/q4-unique-online-replays.test.ts) が扱う。
      throw new Error("this harness does not build UNIQUE indexes online");
    }
    const colByFolded = new Map(table.columns.map((c) => [asciiFold(c.name), c]));
    const keyColumns: IndexColumnSpec[] = op.columns.map((ref) => {
      const c = colByFolded.get(asciiFold(ref.columnName));
      if (!c) throw new SqlError(`no such column: ${ref.columnName}`);
      return { columnId: c.columnId, slotIndex: c.slotIndex, dir: ref.dir, collation: ref.collation };
    });
    const indexId = this.nextIndexId++;
    const newIndex: IndexSchema = {
      indexId,
      name: op.name,
      tableId: table.tableId,
      kind: op.kind_,
      origin: "user",
      state: "absent",
      keyColumns,
      ...(op.whereExpr !== undefined ? { whereExpr: op.whereExpr } : {}),
    };
    const updated: TableSchema = { ...table, indexes: [...table.indexes, newIndex] };
    this.tablesById.set(table.tableId, updated);
    this.tablesByFoldedName.set(asciiFold(table.name), updated);
    this.indexOwners.set(foldedIdx, { tableId: table.tableId, indexId });
    this.schemaEpoch++;
    return this.snapshotCatalog();
  }

  /**
   * 索引を隣の状態へ 1 段進めて新しい epoch を公開する。
   * - 古い epoch の保持者 (借用・未終了の取引) が残っていれば拒否する (F1 窓、Q4 `f1WindowSafe`)。
   * - `public` の公開は backfill の完了後だけ (Q4 `publish`: epoch 4 は fill.todo が空)。
   * `allowSkip` は陰性対照用で、`delete_only` を飛ばすなど隣接しない遷移を許す (Q4 `q4_red_skip_delete_only`)。
   */
  publishIndexState(name: string, next: SchemaState, opts?: { allowSkip?: boolean }): CatalogSnapshot {
    this.assertF1Window();
    const { table, index } = this.findUserIndex(name);
    if (!opts?.allowSkip && !isF1Step(index.state, next)) {
      throw new Error(`illegal F1 transition ${index.state} -> ${next}`);
    }
    if (next === "public" && index.state === "reorg" && !this.backfills.get(index.indexId)?.done) {
      throw new Error(`index ${name}: backfill must finish before public`);
    }
    const updatedIndex: IndexSchema = { ...index, state: next };
    const updated: TableSchema = {
      ...table,
      indexes: table.indexes.map((i) => (i.indexId === index.indexId ? updatedIndex : i)),
    };
    this.tablesById.set(table.tableId, updated);
    this.tablesByFoldedName.set(asciiFold(table.name), updated);
    this.schemaEpoch++;
    return this.snapshotCatalog();
  }

  /**
   * backfill の時刻 S を取る。`reorg` の公開後だけ取れる: その時点で `delete_only` の保持者はいない
   * (F1 窓により保持者は write_only 以降) ので、S の後の変更はすべて索引にも届く (Q4 `snapshot`)。
   */
  takeIndexBackfillSnapshot(name: string): HlcBytes {
    const { index } = this.findUserIndex(name);
    if (index.state !== "reorg") throw new Error(`index ${name}: backfill snapshot requires reorg (is ${index.state})`);
    if (this.backfills.has(index.indexId)) throw new Error(`index ${name}: backfill snapshot already taken`);
    this.logicalTime++;
    const snapshotTs = this.hlc.issue();
    this.backfills.set(index.indexId, { snapshotTs, done: false });
    return snapshotTs;
  }

  /**
   * 時刻 S の行から索引エントリを作り、S の版として書く (Q4 `backfill`)。S より新しい版 (墓標を含む) のある
   * キーではその版が勝つ。`clobber` は陰性対照用で、最新の版として上書きする (Q4 `q4_red_backfill_clobbers_delete`)。
   * 書いたエントリ数を返す。
   */
  runIndexBackfill(name: string, opts?: { clobber?: boolean }): number {
    const { table, index } = this.findUserIndex(name);
    const fill = this.backfills.get(index.indexId);
    if (!fill) throw new Error(`index ${name}: take the backfill snapshot first`);
    const rows = this.scanTableRowsAt(table, fill.snapshotTs);
    let clobberTs: HlcBytes | undefined;
    if (opts?.clobber) {
      this.logicalTime++;
      clobberTs = this.hlc.issue();
    }
    let written = 0;
    for (const slots of rows) {
      const ent = indexEntryForRow(table, index, slots);
      if (!ent) continue;
      if (clobberTs) this.store.putCommitted(ent.key, ent.value, clobberTs);
      else this.store.putAtTs(ent.key, ent.value, fill.snapshotTs);
      written++;
    }
    fill.done = true;
    return written;
  }

  /** 表の全行を時刻 `ts` で読む (全表走査)。 */
  private scanTableRowsAt(table: TableSchema, ts: HlcBytes): SqlValue[][] {
    const out: SqlValue[][] = [];
    const cur = this.store.openCursor(encodeDataTableSpan(table.tableId), ts);
    try {
      for (;;) {
        const ent = cur.next();
        if (!ent) break;
        if (matchesDataHeader(ent.key, table.tableId, 0)) out.push(decodeFullTableRow(table, ent.value));
      }
    } finally {
      cur.close();
    }
    return out;
  }

  /** 最新の確定状態で、索引のエントリ集合を全表走査から求めた集合と照合する (Q4 `publicIndexExact`)。 */
  checkIndexConsistency(name: string): IndexConsistency {
    const { table, index } = this.findUserIndex(name);
    this.logicalTime++;
    const ts = this.hlc.issue();
    const expected = new Map<string, string>();
    for (const slots of this.scanTableRowsAt(table, ts)) {
      const ent = indexEntryForRow(table, index, slots);
      if (ent) expected.set(keyToHex(ent.key), keyToHex(ent.value));
    }
    const span: KeySpan =
      index.kind === "local"
        ? encodeDataTableSpan(table.tableId)
        : (() => {
            const pref =
              index.kind === "unique"
                ? encodeUniqueIndexPrefix(table.tableId, index.indexId)
                : encodeGlobalIndexPrefix(table.tableId, index.indexId);
            return { startKey: pref, endKey: prefixEnd(pref)! };
          })();
    const actual = new Map<string, string>();
    const cur = this.store.openCursor(span, ts);
    try {
      for (;;) {
        const ent = cur.next();
        if (!ent) break;
        if (isIndexEntryKey(ent.key, table, index)) actual.set(keyToHex(ent.key), keyToHex(ent.value));
      }
    } finally {
      cur.close();
    }
    const missing = [...expected.keys()].filter((k) => actual.get(k) !== expected.get(k));
    const orphan = [...actual.keys()].filter((k) => !expected.has(k));
    return { expected: expected.size, actual: actual.size, missing, orphan };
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

  /** 取引の手元の版 prev (なければ公開中の版) に op を重ねる。何も変わらなければ null。採番は中止しても戻さない (Q9)。 */
  stageCatalog(prev: CatalogState | undefined, op: CatalogDdlMutation): CatalogState | null {
    const { schemaEpoch, nextTableId, nextIndexId } = this;
    const tables = prev?.tables ?? [...this.tablesById.values()];
    const state: CatalogState = { schemaEpoch, minSchemaEpoch: schemaEpoch, nextTableId, nextIndexId, tables: [...tables] };
    if (!mutate(state, op)) return null;
    state.schemaEpoch = state.minSchemaEpoch = schemaEpoch + 1;
    this.nextTableId = state.nextTableId;
    this.nextIndexId = state.nextIndexId;
    return state;
  }

  /** 取引の中の DDL を公開する。落とした表と外した索引のキーはその場で消す。 */
  private publishStaged(state: CatalogState): void {
    this.schemaEpoch = state.schemaEpoch;
    for (const map of [this.tablesById, this.tablesByFoldedName, this.indexOwners]) map.clear();
    for (const t of state.tables) {
      this.tablesById.set(t.tableId, t);
      this.tablesByFoldedName.set(asciiFold(t.name), t);
      for (const idx of t.indexes)
        if ((idx.origin ?? "user") === "user") this.indexOwners.set(asciiFold(idx.name), { tableId: t.tableId, indexId: idx.indexId });
    }
    const ts = this.hlc.issue();
    const cur = this.store.openCursor(wholeSpace, ts);
    for (let ent; (ent = cur.next()); ) if (!this.isLive(ent.key)) this.store.putCommitted(ent.key, null, ts);
  }
  /** 公開中の表か索引のキーか。 */
  private isLive(key: Uint8Array): boolean {
    const h = header(key);
    const table = h && this.tablesById.get(h.tableId);
    return !h || (!!table && (h.space === "f" || h.indexId === 0 || table.indexes.some((i) => i.indexId === h.indexId)));
  }

  commitStagedWrites(
    ops: readonly WriteOp[],
    readTs: HlcBytes,
    readSpans: readonly KeySpan[],
    staged?: CatalogState,
  ): HlcBytes {
    if (staged && staged.schemaEpoch !== this.schemaEpoch + 1) throw new StaleSchemaError(staged.schemaEpoch - 1, this.schemaEpoch);
    if (this.enforceSerializable) {
      // Serializable 検証: readTs より後にコミットされた他取引の書込キーが
      // 自身の readSpans または writeSet と交差すれば ConflictError で拒否する。
      for (const rec of this.commitHistory) {
        if (compareHlc(rec.commitTs, readTs) <= 0) continue;
        for (const wk of rec.writtenKeys) {
          if (keyInSpans(wk, readSpans)) {
            throw new ConflictError("serializable read-write conflict detected");
          }
          for (const op of ops) {
            if (bytesEqual(op.key, wk)) {
              throw new ConflictError("serializable write-write conflict detected");
            }
          }
        }
      }
    }
    if (staged) {
      this.publishStaged(staged);
      ops = ops.filter((op) => this.isLive(op.key));
    }
    this.logicalTime++;
    const commitTs = this.hlc.issue();
    const writtenKeys: Uint8Array[] = [];
    for (const op of ops) {
      writtenKeys.push(new Uint8Array(op.key));
      if (op.kind === "put") {
        this.store.putCommitted(op.key, op.value, commitTs);
        // IPK / hidden_rowid への明示挿入があったらカウンタを追い越させる
        const h = decodeDataKeyHeader(op.key);
        if (h) {
          const { tableId, kind } = h;
          if (kind === 0) {
            const table = this.tablesById.get(tableId);
            if (table && (table.rowidMode === "ipk" || table.rowidMode === "hidden_rowid")) {
              const slots = decodeFullTableRow(table, op.value);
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
    if (writtenKeys.length > 0) {
      this.commitHistory.push({ commitTs, writtenKeys });
    }
    if (this.recordWriteOps && ops.length > 0) {
      this.committedOps.push({ commitTs, ops: ops.map((op) => ({ ...op })) });
    }
    return commitTs;
  }
}

export class InMemTxnHandle implements TxnHandle, EpochHolder {
  private readonly writeLog: WriteOp[] = [];
  private readonly readSpans: KeySpan[] = [];
  private closed = false;
  /**
   * この取引で書いた rowid (IPK・hidden rowid) の表ごとの最大値。SQLite は同じ取引の中でも明示 rowid の直後の
   * 自動採番を max(rowid)+1 にするため、`allocateRowid` はこれを超える値を返す。null は再計算待ち
   * (`rollbackToSavepoint` で書込ログを切り詰めた後)。
   */
  private stagedRowidMax: Map<number, bigint> | null = new Map();
  /** 取引の中の DDL を反映した手元の版 (Q9)。 */
  private staged?: CatalogState;
  private readonly ddlLog: { readonly at: number; readonly before: CatalogState | undefined }[] = [];

  constructor(
    private readonly client: InMemTxnClient,
    private readonly store: InMemMvccStore,
    readonly readTs: HlcBytes,
    private readonly published: CatalogSnapshot,
    readonly readOnly: boolean,
    private readonly coprocessorRunner: CoprocessorRunner<V2CoprocessorPlan>,
  ) {}

  /** F1: 未終了の取引は、自分のカタログ版の epoch を保持する (Q4: 未決定の intent も保持者に数える)。 */
  get heldEpoch(): number {
    return this.published.schemaEpoch;
  }
  get catalog(): CatalogSnapshot {
    return this.staged ? snapshot(this.staged) : this.published;
  }

  async stageDdl(op: CatalogDdlMutation): Promise<CatalogSnapshot> {
    if (this.closed) throw new SqlError("transaction is closed");
    if (this.readOnly) throw new SqlError("attempt to write in a read-only transaction");
    const next = this.client.stageCatalog(this.staged, op);
    if (!next) return this.catalog;
    const entries = op.kind === "create_index" ? await stagedIndexWrites(this, snapshot(next)) : [];
    this.ddlLog.push({ at: this.createSavepoint(), before: this.staged });
    this.staged = next;
    this.stageWrites(entries);
    return this.catalog;
  }

  getReadSpans(): KeySpan[] {
    return normalizeKeySpans(this.readSpans);
  }

  private recordSpan(span: KeySpan): void {
    this.readSpans.push({
      startKey: new Uint8Array(span.startKey),
      endKey: new Uint8Array(span.endKey),
    });
    this.client.setLastReadSpans(this.readSpans);
  }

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

  hasStagedWritesIn(spans: readonly KeySpan[]): boolean {
    if (this.writeLog.length === 0 || spans.length === 0) return false;
    for (const op of this.writeLog) {
      if (keyInSpans(op.key, spans)) return true;
    }
    return false;
  }

  stageWrites(ops: readonly WriteOp[]): void {
    if (this.closed) throw new SqlError("transaction is closed");
    if (this.readOnly) throw new SqlError("attempt to write in a read-only transaction");
    for (const op of ops) this.writeLog.push(op);
    if (this.stagedRowidMax) {
      for (const op of ops) this.noteStagedRowid(this.stagedRowidMax, op);
    }
  }

  private noteStagedRowid(max: Map<number, bigint>, op: WriteOp): void {
    if (op.kind !== "put") return;
    const h = decodeDataKeyHeader(op.key);
    if (!h || h.kind !== 0) return;
    const tableId = h.tableId;
    const table = this.catalog.tablesById.get(tableId);
    if (!table || table.rowidMode === "without_rowid") return;
    const v = decodeFullTableRow(table, op.value)[table.pkColumns[0]!.slotIndex];
    if (v?.tag === "int" && v.value > (max.get(tableId) ?? INT64_MIN_BIG)) max.set(tableId, v.value);
  }

  private stagedRowidMaxFor(tableId: number): bigint | undefined {
    if (!this.stagedRowidMax) {
      const max = new Map<number, bigint>();
      for (const op of this.writeLog) this.noteStagedRowid(max, op);
      this.stagedRowidMax = max;
    }
    return this.stagedRowidMax.get(tableId);
  }

  createSavepoint(): number {
    return this.writeLog.length + this.ddlLog.length;
  }

  rollbackToSavepoint(marker: number): void {
    if (marker < 0 || marker > this.writeLog.length + this.ddlLog.length) {
      throw new RangeError(`invalid savepoint marker: ${marker}`);
    }
    for (let last; (last = this.ddlLog.at(-1)) && last.at >= marker; this.ddlLog.pop()) this.staged = last.before;
    // WriteOp と DDL だけを巻き戻す。ReadSpan は Serializable 保証のため決して切り詰めない。
    this.writeLog.length = marker - this.ddlLog.length;
    this.stagedRowidMax = null;
  }

  async allocateRowid(tableId: number): Promise<bigint> {
    const table = this.catalog.tablesById.get(tableId);
    const staged = this.stagedRowidMaxFor(tableId);
    if (staged !== undefined) this.client.bumpRowidCounterIfNeeded(tableId, staged);
    for (;;) {
      const candidate = this.client.allocateNextRowid(tableId);
      if (!table) return candidate;
      // 既に取引内で明示挿入された rowid と衝突しないか確認
      const slot = slot16Of({ tag: "int", value: candidate }, "BINARY");
      const dataKey = encodeDataRowKey(tableId, slot, [{ tag: "int", value: candidate }]);
      const existing = await this.getPoint(dataKey);
      if (existing === null) return candidate;
    }
  }

  async getPoint(key: Uint8Array, opts?: { recordReadSpan?: boolean }): Promise<Uint8Array | null> {
    this.client.maybeThrowStaleSchema(this.catalog.schemaEpoch);
    this.client.metrics.pointGets++;
    if (opts?.recordReadSpan !== false) {
      this.recordSpan({ startKey: key, endKey: nextKeyAfter(key) });
    }
    // 自身の未確定書込を後ろから探索 (RYOW)
    for (let i = this.writeLog.length - 1; i >= 0; i--) {
      const op = this.writeLog[i]!;
      if (bytesEqual(op.key, key)) {
        return op.kind === "put" ? new Uint8Array(op.value) : null;
      }
    }
    return this.store.get(key, this.readTs);
  }

  async batchGet(
    keys: readonly Uint8Array[],
    opts?: { recordReadSpan?: boolean },
  ): Promise<(Uint8Array | null)[]> {
    this.client.maybeThrowStaleSchema(this.catalog.schemaEpoch);
    this.client.metrics.batchGets++;
    this.client.metrics.batchGetKeys += keys.length;
    if (opts?.recordReadSpan !== false) {
      for (const key of keys) this.recordSpan({ startKey: key, endKey: nextKeyAfter(key) });
    }
    // 自身の未確定書込 (最後の書込が勝つ) を重ね、残りは同じ readTs のストアから読む (RYOW)。
    const overlay = this.writeLog.length ? this.buildOverlayMap() : undefined;
    return keys.map((key) => {
      const staged = overlay?.get(keyToHex(key));
      if (staged) return staged.value === null ? null : new Uint8Array(staged.value);
      return this.store.get(key, this.readTs);
    });
  }

  async *scanKv(
    span: KeySpan,
    opts?: { reverse?: boolean; limit?: number; recordReadSpan?: boolean },
  ): AsyncIterable<KvEntry> {
    this.client.maybeThrowStaleSchema(this.catalog.schemaEpoch);
    this.client.metrics.kvScans++;
    if (opts?.recordReadSpan !== false) {
      this.recordSpan(span);
    }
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
    opts?: { recordReadSpan?: boolean },
  ): AsyncIterable<Batch> {
    this.client.maybeThrowStaleSchema(this.catalog.schemaEpoch);
    this.client.metrics.coprocessorCalls++;
    if (opts?.recordReadSpan !== false) {
      for (const sp of spans) this.recordSpan(sp);
    }
    const runner = this.coprocessorRunner as unknown as CoprocessorRunner<TPlan>;
    const normalizedSpans = normalizeKeySpans(spans);

    // 仮想 Region を巡回し、要求 spans と交差する領域ごとに
    // クリップ済み・昇順・互いに素な `readSpans` 配列を 1 本にまとめて Coprocessor を実行する。
    // 契約 (`CoprocessorPlanBase.reverse`): reverse の計画は Region を endKey 降順に巡回する (Region 内の降順は runner が担う)。
    const targets: { readonly clipped: KeySpan[]; readonly plan: TPlan }[] = [];
    for (const regionSpan of this.client.regionSpans) {
      const clipped: KeySpan[] = [];
      for (const sp of normalizedSpans) {
        const inter = intersectSpans(sp, regionSpan);
        if (inter) clipped.push(inter);
      }
      if (clipped.length === 0) continue;
      targets.push({ clipped, plan: buildPlanForRegion(regionSpan) });
    }
    if (targets.some((t) => Boolean(t.plan.reverse) !== Boolean(targets[0]!.plan.reverse))) {
      throw new Error("execCoprocessor contract violated: plans disagree on reverse");
    }
    if (targets[0]?.plan.reverse) targets.reverse();

    for (const { clipped, plan } of targets) {
      this.client.metrics.coprocessorRegionsTouched++;

      let resumeKey: Uint8Array | null = null;
      for (;;) {
        this.client.metrics.coprocessorPages++;
        const res = runner(
          this.store,
          clipped,
          this.readTs,
          plan,
          resumeKey,
          this.client.maxBatchRows,
        );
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

  async commit(): Promise<{ commitTs: HlcBytes }> {
    if (this.closed) throw new SqlError("transaction already closed");
    this.closed = true;
    this.client.releaseEpochHolder(this);
    this.client.setLastReadSpans(this.readSpans);
    if (this.writeLog.length === 0 && !this.staged) {
      return { commitTs: this.readTs };
    }
    try {
      const commitTs = this.client.commitStagedWrites(this.writeLog, this.readTs, this.readSpans, this.staged);
      this.writeLog.length = 0;
      return { commitTs };
    } catch (err) {
      this.writeLog.length = 0;
      throw err;
    }
  }

  async rollback(): Promise<void> {
    this.closed = true;
    this.client.releaseEpochHolder(this);
    this.client.setLastReadSpans(this.readSpans);
    this.writeLog.length = 0;
  }
}

/**
 * F1 の Worker (Q4 の `born=0` スロット)。借りた epoch のカタログ版で文をバインド・実行し、
 * `renew()` で最新版を借り直すまで古い版のまま DML を確定できる (隣接 2 epoch の並行)。
 */
export class InMemF1Worker implements TxnClient, EpochHolder {
  private lease: CatalogSnapshot;
  private active = true;

  constructor(private readonly base: InMemTxnClient) {
    this.lease = base.snapshotCatalog();
  }

  get heldEpoch(): number {
    return this.lease.schemaEpoch;
  }

  /** 最新の epoch を借り直す (Q4 `renew`)。 */
  renew(): void {
    this.lease = this.base.snapshotCatalog();
    if (!this.active) {
      this.active = true;
      this.base.registerLease(this, true);
    }
  }

  /** 借用を手放す (Q4 `expire`)。未終了の取引は引き続き epoch を保持する。 */
  expire(): void {
    this.active = false;
    this.base.registerLease(this, false);
  }

  async getCatalog(): Promise<CatalogSnapshot> {
    return this.lease;
  }

  async executeDdl(): Promise<CatalogSnapshot> {
    throw new Error("F1 worker does not run DDL");
  }

  async begin(opts?: {
    readOnly?: boolean;
    minReadTs?: HlcBytes;
    behavior?: TxnBehavior;
  }): Promise<TxnHandle> {
    if (!this.active) throw new Error("F1 worker lease expired");
    return this.base.beginWithCatalog(this.lease, opts);
  }
}

const INT64_MIN_BIG = -9223372036854775808n;

export { KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX };
