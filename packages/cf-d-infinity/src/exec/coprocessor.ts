// RegionDO 同期 Coprocessor と Worker Batch Executor が共有する単一同期カラムナカーネル。
//
// 設計原則:
// - Filter / Project / PartialHashAgg / TopN の実体をここに 1 か所だけ実装する。
// - `runV2Coprocessor` は `contracts/phase1.ts` の `CoprocessorRunner<V2CoprocessorPlan>` を満たし、
//   `SyncMvccReadable` の同期カーソル上を走査して必ず `compact()` 済み `Batch` を返す。
// - ネットワーク境界越え転送を最小化するため、非対象 tableId/indexId のスキップ・Filter 絞込・
//   Project・PartialAgg・局所 TopN を RegionDO 内で完了させる。

import {
  DEFAULT_BATCH_SIZE,
  compact,
  emptyBatch,
  fromRows,
  getColumnValue,
  withSelection,
  type Batch,
  type ColumnVector,
} from "../batch";
import {
  KEY_PREFIX_DATA,
  compareBytes,
  concatBytes,
  decodeKeyTuple,
  encodeDataTablePrefix,
  encodeKeyValue,
  nextKeyAfter,
  slot16Of,
} from "../codec/key";
import { decodeRow } from "../codec/row";
import type {
  CoprocessorExecResult,
  CoprocessorRunner,
  IndexSchema,
  KeySpan,
  KvEntry,
  SyncMvccReadable,
  TableSchema,
} from "../contracts/phase1";
import type { HlcBytes } from "../hlc";
import {
  compareValues,
  type Collation,
  type SqlValue,
} from "../value";
import {
  createAggAccumulator,
  evalExprSync,
  toSqliteBool,
  tupleHashKey,
  type AggAccumulator,
  type BoundAggCall,
  type BoundExpr,
  type EvalContext,
} from "../sql/expr";
import type {
  IndexOutputSource,
  OrderByItem,
  V2CoprocessorPlan,
} from "../sql/plan";

// ---- 1. KV キーヘッダ検査・行復号ユーティリティ (Coprocessor / Operators 共有) ----

/** `d | slot16(2B) | tableId(4B) | kindOrIndexId(4B)` の 11 バイトヘッダが一致するか検査する。 */
export function matchesDataHeader(
  key: Uint8Array,
  tableId: number,
  kindOrIndexId: number,
): boolean {
  if (key.length < 11 || key[0] !== KEY_PREFIX_DATA) return false;
  const dv = new DataView(key.buffer, key.byteOffset, 11);
  return dv.getUint32(3, false) === tableId && dv.getUint32(7, false) === kindOrIndexId;
}

/** データ行バイナリから指定物理スロット列を復号する (`ADD COLUMN` 旧行は defaultValue で補完)。 */
export function decodeTableRowSlots(
  entryValue: Uint8Array,
  table: TableSchema,
  outputSlots: readonly number[],
): SqlValue[] {
  if (outputSlots.length === 0) return [];
  const full = decodeRow(entryValue);
  const out: SqlValue[] = new Array(outputSlots.length);
  for (let i = 0; i < outputSlots.length; i++) {
    const slot = outputSlots[i]!;
    out[i] =
      slot < full.length
        ? full[slot]!
        : (table.physicalSlots[slot]?.defaultValue ?? null);
  }
  return out;
}

/** テーブル行の物理全スロットを復号する (DML の読取・更新用)。 */
export function decodeFullTableRow(entryValue: Uint8Array, table: TableSchema): SqlValue[] {
  const decoded = decodeRow(entryValue);
  const slotCount = table.physicalSlots.length;
  if (decoded.length === slotCount) return decoded;
  const out: SqlValue[] = new Array(slotCount);
  for (let i = 0; i < slotCount; i++) {
    out[i] =
      i < decoded.length
        ? decoded[i]!
        : (table.physicalSlots[i]?.defaultValue ?? null);
  }
  return out;
}

/** カバーリング索引エントリの value から要求出力列を無損失復号する。 */
export function decodeIndexCoveringRow(
  entryValue: Uint8Array,
  index: IndexSchema,
  outputMap: readonly IndexOutputSource[],
): SqlValue[] {
  if (outputMap.length === 0) return [];
  const decoded = decodeRow(entryValue);
  const idxColCount = index.keyColumns.length;
  const out: SqlValue[] = new Array(outputMap.length);
  for (let i = 0; i < outputMap.length; i++) {
    const src = outputMap[i]!;
    out[i] =
      src.source === "index_value"
        ? (decoded[src.index] ?? null)
        : (decoded[idxColCount + src.index] ?? null);
  }
  return out;
}

/** 二次索引 KV エントリから対応する本体データ行キー (`d/...`) を復元する (IndexLookup 用)。 */
export function buildDataRowKeyFromIndexEntry(
  entry: KvEntry,
  table: TableSchema,
  index: IndexSchema,
): Uint8Array {
  const pkDirs = table.pkColumns.map((c) => c.dir);
  const pkColls = table.pkColumns.map((c) => c.collation);

  if (index.kind === "unique") {
    // u/ の value は encodeRow([...uniqueValues, ...pkValues])
    const decoded = decodeRow(entry.value);
    const pkVals = decoded.slice(index.keyColumns.length, index.keyColumns.length + table.pkColumns.length);
    const slot = slot16Of(pkVals[0] ?? null, pkColls[0] ?? "BINARY");
    const hdr = encodeDataTablePrefix(slot, table.tableId);
    // キー側ではなく value 側の厳密 PK 値からデータ行キーを組み立てる
    const pkParts: Uint8Array[] = [];
    for (let i = 0; i < pkVals.length; i++) {
      // encodeKeyTuple は key.ts で定義済みだが、ここでは key 側バイト列も同様に使える。
      // u/ の場合 NULL 非含有時はキーに PK が乗らないため value から符号化する。
      pkParts.push(encodeKeyValue(pkVals[i]!, pkDirs[i] ?? "ASC", pkColls[i] ?? "BINARY"));
    }
    return concatBytes([hdr, ...pkParts]);
  }

  const idxDirs = index.keyColumns.map((c) => c.dir);
  if (index.kind === "local") {
    // d(1B) | slot16(2B) | tableId(4B) | indexId(4B) | enc(idxValues) | enc(pkValues)
    const dv = new DataView(entry.key.buffer, entry.key.byteOffset, 11);
    const slot = dv.getUint16(1, false);
    const afterIdx = decodeKeyTuple(entry.key, index.keyColumns.length, 11, idxDirs);
    const pkBytes = entry.key.subarray(afterIdx.nextOffset);
    return concatBytes([encodeDataTablePrefix(slot, table.tableId), pkBytes]);
  }

  // global: g(1B) | tableId(4B) | indexId(4B) | enc(idxValues) | enc(pkValues)
  const afterIdx = decodeKeyTuple(entry.key, index.keyColumns.length, 9, idxDirs);
  const pkStart = afterIdx.nextOffset;
  const pkBytes = entry.key.subarray(pkStart);
  const pk0Res = decodeKeyTuple(entry.key, 1, pkStart, [pkDirs[0] ?? "ASC"]);
  const slot = slot16Of(pk0Res.values[0] ?? null, pkColls[0] ?? "BINARY");
  return concatBytes([encodeDataTablePrefix(slot, table.tableId), pkBytes]);
}

// ---- 2. 共有同期 Batch カーネル (Filter / Project / HashAgg / TopN) ----

/** バッチから論理行 1 行を取り出す作業バッファ充填ヘルパ。 */
function readRowInto(batch: Batch, logicalRow: number, scratch: SqlValue[]): void {
  const phys = batch.selection ? batch.selection[logicalRow]! : logicalRow;
  const cols = batch.columns;
  for (let c = 0; c < cols.length; c++) {
    scratch[c] = getColumnValue(cols[c]!, phys);
  }
}

/** 同期 Filter カーネル: selection ベクタのみでゼロコピー絞込を行う。 */
export function filterBatchSync(
  batch: Batch,
  predicate: BoundExpr,
  ctx: EvalContext,
): Batch {
  if (batch.rowCount === 0) return batch;
  const passed: number[] = [];
  const scratch: SqlValue[] = new Array(batch.columns.length);
  for (let r = 0; r < batch.rowCount; r++) {
    readRowInto(batch, r, scratch);
    if (toSqliteBool(evalExprSync(predicate, scratch, ctx)) === true) {
      passed.push(r);
    }
  }
  if (passed.length === batch.rowCount) return batch;
  return withSelection(batch, new Uint32Array(passed));
}

/** 同期 Project カーネル: 単純列並び替えならゼロコピー、計算式があれば新 Batch を構築する。 */
export function projectBatchSync(
  batch: Batch,
  exprs: readonly BoundExpr[],
  ctx: EvalContext,
): Batch {
  if (exprs.length === 0) {
    return { rowCount: batch.rowCount, columns: [], selection: batch.selection };
  }
  // 全式がローカル単純列参照なら列ベクタ配列の組み替えだけでゼロコピー完了する。
  let allPassThrough = true;
  for (let i = 0; i < exprs.length; i++) {
    const e = exprs[i]!;
    if (e.kind !== "col" || (e.outerDepth ?? 0) !== 0 || e.index >= batch.columns.length) {
      allPassThrough = false;
      break;
    }
  }
  if (allPassThrough) {
    const cols: ColumnVector[] = exprs.map(
      (e) => batch.columns[(e as Extract<BoundExpr, { kind: "col" }>).index]!,
    );
    return { rowCount: batch.rowCount, columns: cols, selection: batch.selection };
  }

  if (batch.rowCount === 0) {
    return emptyBatch(exprs.map(() => "mixed"));
  }
  const rows: SqlValue[][] = new Array(batch.rowCount);
  const scratch: SqlValue[] = new Array(batch.columns.length);
  for (let r = 0; r < batch.rowCount; r++) {
    readRowInto(batch, r, scratch);
    const outRow: SqlValue[] = new Array(exprs.length);
    for (let c = 0; c < exprs.length; c++) {
      outRow[c] = evalExprSync(exprs[c]!, scratch, ctx);
    }
    rows[r] = outRow;
  }
  return fromRows(rows);
}

/** 同期ソート比較: ORDER BY 指定 (ASC/DESC, collation, NULLS FIRST/LAST) で 2 キー配列を比較する。 */
export function compareOrderByKeys(
  a: readonly SqlValue[],
  b: readonly SqlValue[],
  orderBy: readonly OrderByItem[],
): number {
  for (let i = 0; i < orderBy.length; i++) {
    const item = orderBy[i]!;
    const va = a[i] ?? null;
    const vb = b[i] ?? null;
    if (va === null && vb === null) continue;
    if (va === null || vb === null) {
      if (item.nulls === "FIRST") return va === null ? -1 : 1;
      if (item.nulls === "LAST") return va === null ? 1 : -1;
      // SQLite 既定: ASC では NULL 先頭、DESC では NULL 末尾
      const cmpNull = va === null ? -1 : 1;
      return item.dir === "DESC" ? -cmpNull : cmpNull;
    }
    const cmp = compareValues(va, vb, item.collation);
    if (cmp !== 0) return item.dir === "DESC" ? -cmp : cmp;
  }
  return 0;
}

/** 同期ハッシュ集約ステート (Coprocessor PartialAgg と Worker Full/Final HashAgg の単一実装)。 */
export class SyncHashAggState {
  private readonly groups = new Map<
    string,
    {
      readonly groupKeys: SqlValue[];
      readonly accs: AggAccumulator[];
      readonly bareValues: SqlValue[];
    }
  >();

  constructor(
    private readonly groupBy: readonly BoundExpr[],
    private readonly groupCollations: readonly Collation[],
    private readonly aggregates: readonly BoundAggCall[],
    private readonly bareExprs: readonly BoundExpr[],
    private readonly hasGroupBy: boolean,
  ) {}

  private getOrCreateGroup(
    key: string,
    groupKeys: SqlValue[],
    bareValues: SqlValue[],
  ): { groupKeys: SqlValue[]; accs: AggAccumulator[]; bareValues: SqlValue[] } {
    let entry = this.groups.get(key);
    if (!entry) {
      entry = {
        groupKeys,
        accs: this.aggregates.map((call) => createAggAccumulator(call)),
        bareValues,
      };
      this.groups.set(key, entry);
    }
    return entry;
  }

  /** 生入力バッチの 1 行を直接アキュムレートする (full / partial モード用)。 */
  feedRow(row: readonly SqlValue[], ctx: EvalContext): void {
    const gVals: SqlValue[] = new Array(this.groupBy.length);
    for (let i = 0; i < this.groupBy.length; i++) {
      gVals[i] = evalExprSync(this.groupBy[i]!, row, ctx);
    }
    const key =
      this.groupBy.length === 0 ? "" : tupleHashKey(gVals, this.groupCollations);

    let entry = this.groups.get(key);
    if (!entry) {
      const bareVals: SqlValue[] = new Array(this.bareExprs.length);
      for (let i = 0; i < this.bareExprs.length; i++) {
        bareVals[i] = evalExprSync(this.bareExprs[i]!, row, ctx);
      }
      entry = this.getOrCreateGroup(key, gVals, bareVals);
    }

    for (let i = 0; i < this.aggregates.length; i++) {
      const call = this.aggregates[i]!;
      if (call.filter) {
        if (toSqliteBool(evalExprSync(call.filter, row, ctx)) !== true) continue;
      }
      if (call.isStar) {
        entry.accs[i]!.step([]);
      } else {
        const argVals: SqlValue[] = new Array(call.args.length);
        for (let a = 0; a < call.args.length; a++) {
          argVals[a] = evalExprSync(call.args[a]!, row, ctx);
        }
        entry.accs[i]!.step(argVals);
      }
    }
  }

  /** 非同期評価済みの値 (サブクエリ含有集約用) を直接アキュムレートする。 */
  feedResolvedRow(
    groupKeys: SqlValue[],
    bareValues: SqlValue[],
    aggArgVals: readonly (readonly SqlValue[])[],
    filterPassed: readonly boolean[],
  ): void {
    const key =
      this.groupBy.length === 0 ? "" : tupleHashKey(groupKeys, this.groupCollations);
    const entry = this.getOrCreateGroup(key, groupKeys, bareValues);
    for (let i = 0; i < this.aggregates.length; i++) {
      if (!filterPassed[i]) continue;
      entry.accs[i]!.step(aggArgVals[i]!);
    }
  }

  /** 生入力バッチをまとめてアキュムレートする。 */
  feedBatch(batch: Batch, ctx: EvalContext): void {
    if (batch.rowCount === 0) return;
    const scratch: SqlValue[] = new Array(batch.columns.length);
    for (let r = 0; r < batch.rowCount; r++) {
      readRowInto(batch, r, scratch);
      this.feedRow(scratch, ctx);
    }
  }

  /** RegionDO Coprocessor が出力した部分集約バッチを最終状態へマージする (final モード用)。 */
  mergePartialBatch(batch: Batch): void {
    if (batch.rowCount === 0) return;
    const gLen = this.groupBy.length;
    const aLen = this.aggregates.length;
    const scratch: SqlValue[] = new Array(batch.columns.length);
    for (let r = 0; r < batch.rowCount; r++) {
      readRowInto(batch, r, scratch);
      const gVals = scratch.slice(0, gLen);
      const key = gLen === 0 ? "" : tupleHashKey(gVals, this.groupCollations);
      const entry = this.getOrCreateGroup(key, gVals, []);
      for (let i = 0; i < aLen; i++) {
        entry.accs[i]!.mergePartial(scratch[gLen + i] ?? null);
      }
    }
  }

  /** Coprocessor 出口向けの部分状態バッチ `[...groupKeys, ...encodePartial()]` を出力する。 */
  emitPartialBatch(): Batch {
    const width = this.groupBy.length + this.aggregates.length;
    if (this.groups.size === 0) {
      return emptyBatch(Array.from({ length: width }, () => "mixed"));
    }
    const rows: SqlValue[][] = [];
    for (const entry of this.groups.values()) {
      const out: SqlValue[] = [...entry.groupKeys];
      for (const acc of entry.accs) out.push(acc.encodePartial());
      rows.push(out);
    }
    return fromRows(rows);
  }

  /** 最終集約結果バッチ `[...groupKeys, ...finalize(), ...bareValues]` を出力する。 */
  emitFinalBatch(): Batch {
    const width = this.groupBy.length + this.aggregates.length + this.bareExprs.length;
    if (this.groups.size === 0) {
      if (this.hasGroupBy) {
        return emptyBatch(Array.from({ length: width }, () => "mixed"));
      }
      // GROUP BY なしの空入力 (例: SELECT COUNT(*), SUM(x), TOTAL(x) FROM empty_t) は 1 行返す。
      const single: SqlValue[] = [];
      for (const call of this.aggregates) {
        single.push(createAggAccumulator(call).finalize());
      }
      for (let i = 0; i < this.bareExprs.length; i++) {
        single.push(null);
      }
      return fromRows([single]);
    }

    const rows: SqlValue[][] = [];
    for (const entry of this.groups.values()) {
      const out: SqlValue[] = [...entry.groupKeys];
      for (const acc of entry.accs) out.push(acc.finalize());
      for (const bv of entry.bareValues) out.push(bv);
      rows.push(out);
    }
    return fromRows(rows);
  }
}

interface TopNEntry {
  readonly row: SqlValue[];
  readonly keys: SqlValue[];
  readonly seq: number;
}

/**
 * 最大ヒープによる有界 Top-N ステート (Coprocessor 局所 TopN と Worker 最終 TopN の単一実装)。
 * メモリ使用量を O(capacity) に抑え、タイブレークに投入順 seq を使うことで安定性を保つ。
 */
export class SyncTopNState {
  private readonly heap: TopNEntry[] = [];
  private seq = 0;

  constructor(
    private readonly orderBy: readonly OrderByItem[],
    private readonly capacity: number,
  ) {}

  private isWorse(a: TopNEntry, b: TopNEntry): boolean {
    const cmp = compareOrderByKeys(a.keys, b.keys, this.orderBy);
    if (cmp !== 0) return cmp > 0;
    return a.seq > b.seq;
  }

  private siftUp(idx: number): void {
    let i = idx;
    while (i > 0) {
      const parent = (i - 1) >>> 1;
      if (this.isWorse(this.heap[i]!, this.heap[parent]!)) {
        const tmp = this.heap[i]!;
        this.heap[i] = this.heap[parent]!;
        this.heap[parent] = tmp;
        i = parent;
      } else {
        break;
      }
    }
  }

  private siftDown(idx: number): void {
    let i = idx;
    const n = this.heap.length;
    for (;;) {
      const left = (i << 1) + 1;
      const right = left + 1;
      let worst = i;
      if (left < n && this.isWorse(this.heap[left]!, this.heap[worst]!)) worst = left;
      if (right < n && this.isWorse(this.heap[right]!, this.heap[worst]!)) worst = right;
      if (worst === i) break;
      const tmp = this.heap[i]!;
      this.heap[i] = this.heap[worst]!;
      this.heap[worst] = tmp;
      i = worst;
    }
  }

  feedRow(row: SqlValue[], keys: SqlValue[]): void {
    if (this.capacity <= 0) return;
    const entry: TopNEntry = { row, keys, seq: this.seq++ };
    if (this.heap.length < this.capacity) {
      this.heap.push(entry);
      this.siftUp(this.heap.length - 1);
      return;
    }
    if (this.isWorse(this.heap[0]!, entry)) {
      this.heap[0] = entry;
      this.siftDown(0);
    }
  }

  feedBatch(batch: Batch, ctx: EvalContext): void {
    if (this.capacity <= 0 || batch.rowCount === 0) return;
    const cols = batch.columns.length;
    for (let r = 0; r < batch.rowCount; r++) {
      const row: SqlValue[] = new Array(cols);
      readRowInto(batch, r, row);
      const keys: SqlValue[] = new Array(this.orderBy.length);
      for (let k = 0; k < this.orderBy.length; k++) {
        keys[k] = evalExprSync(this.orderBy[k]!.expr, row, ctx);
      }
      this.feedRow(row, keys);
    }
  }

  emitBatch(offset: number, colCount: number): Batch {
    if (this.heap.length <= offset) {
      return emptyBatch(Array.from({ length: colCount }, () => "mixed"));
    }
    const sorted = [...this.heap].sort((a, b) => {
      const cmp = compareOrderByKeys(a.keys, b.keys, this.orderBy);
      return cmp !== 0 ? cmp : a.seq - b.seq;
    });
    const sliced = sorted.slice(offset).map((e) => e.row);
    return fromRows(sliced);
  }
}

// ---- 3. RegionDO 同期 CoprocessorRunner 実装 ----

function intersectResumeSpan(
  ownedSpan: KeySpan,
  resumeKey: Uint8Array | null,
  reverse: boolean,
): KeySpan | null {
  if (!resumeKey) return ownedSpan;
  if (!reverse) {
    const startKey = compareBytes(resumeKey, ownedSpan.startKey) > 0 ? resumeKey : ownedSpan.startKey;
    return compareBytes(startKey, ownedSpan.endKey) < 0 ? { startKey, endKey: ownedSpan.endKey } : null;
  }
  const endKey = compareBytes(resumeKey, ownedSpan.endKey) < 0 ? resumeKey : ownedSpan.endKey;
  return compareBytes(ownedSpan.startKey, endKey) < 0 ? { startKey: ownedSpan.startKey, endKey } : null;
}

/**
 * D∞ v2 RegionDO 同期 Coprocessor 実行器 (`CoprocessorRunner<V2CoprocessorPlan>`)。
 * - `SyncMvccReadable` の同期カーソルを走査し、共有同期カーネル (Filter / Project / PartialAgg / TopN) を適用する。
 * - 返却する `Batch` は必ず `compact()` 済み (selection なし) を保証する。
 */
export const runV2Coprocessor: CoprocessorRunner<V2CoprocessorPlan> = (
  store: SyncMvccReadable,
  ownedSpan: KeySpan,
  readTs: HlcBytes,
  plan: V2CoprocessorPlan,
  resumeKey: Uint8Array | null,
): CoprocessorExecResult => {
  const reverse = Boolean(plan.reverse);
  const effectiveSpan = intersectResumeSpan(ownedSpan, resumeKey, reverse);
  if (!effectiveSpan) {
    return { batch: emptyBatch(plan.outputTypes), nextResumeKey: null };
  }

  const evalCtx: EvalContext = { params: plan.params, nowMs: plan.nowMs };
  const isBlocking = plan.partialAgg !== undefined || plan.topN !== undefined;

  const partialAggState = plan.partialAgg
    ? new SyncHashAggState(
        plan.partialAgg.groupBy,
        plan.partialAgg.groupCollations,
        plan.partialAgg.aggregates,
        [],
        plan.partialAgg.hasGroupBy,
      )
    : undefined;
  const topNState = plan.topN
    ? new SyncTopNState(plan.topN.orderBy, plan.topN.limit)
    : undefined;

  const scanWidth =
    plan.scanKind === "table" ? plan.outputSlots.length : (plan.indexOutputMap?.length ?? 0);

  const transformScanBatch = (rawRows: SqlValue[][]): Batch => {
    let batch =
      rawRows.length === 0
        ? emptyBatch(Array.from({ length: scanWidth }, () => "mixed"))
        : fromRows(rawRows);
    if (plan.filter) {
      batch = filterBatchSync(batch, plan.filter, evalCtx);
    }
    if (plan.project) {
      batch = projectBatchSync(batch, plan.project, evalCtx);
    }
    return batch;
  };

  const cursor = store.openCursor(effectiveSpan, readTs, reverse);
  const outRows: SqlValue[][] = [];
  let rawBuf: SqlValue[][] = [];
  let lastKey: Uint8Array | null = null;
  let exhausted = false;
  const maxStreamRows =
    !isBlocking && plan.limit !== undefined
      ? Math.min(DEFAULT_BATCH_SIZE, Math.max(0, plan.limit))
      : DEFAULT_BATCH_SIZE;

  const flushRawBuf = (): void => {
    if (rawBuf.length === 0) return;
    const processed = transformScanBatch(rawBuf);
    rawBuf = [];
    if (processed.rowCount === 0) return;

    if (partialAggState) {
      partialAggState.feedBatch(processed, evalCtx);
    } else if (topNState) {
      topNState.feedBatch(processed, evalCtx);
    } else {
      const cols = processed.columns.length;
      for (let r = 0; r < processed.rowCount; r++) {
        const row: SqlValue[] = new Array(cols);
        readRowInto(processed, r, row);
        outRows.push(row);
      }
    }
  };

  try {
    for (;;) {
      if (!isBlocking && outRows.length >= maxStreamRows) break;
      const entry = cursor.next();
      if (!entry) {
        exhausted = true;
        break;
      }
      lastKey = entry.key;

      // 広域 d/ 走査時はテーブル ID および kind (=0 データ行 / indexId ローカル索引) を先に弾く
      if (!plan.exactHeaderMatched) {
        if (plan.scanKind === "table") {
          if (!matchesDataHeader(entry.key, plan.table.tableId, 0)) continue;
        } else if (plan.index && plan.index.kind === "local") {
          if (!matchesDataHeader(entry.key, plan.table.tableId, plan.index.indexId)) continue;
        }
      }

      const decoded =
        plan.scanKind === "table"
          ? decodeTableRowSlots(entry.value, plan.table, plan.outputSlots)
          : decodeIndexCoveringRow(entry.value, plan.index!, plan.indexOutputMap ?? []);

      rawBuf.push(decoded);

      // 非ブロッキング走査では残り枠 (maxStreamRows - outRows.length) 以内でフラッシュするため、
      // lastKey より前の行を取りこぼすことなく正確に resumeKey で再開できる。
      const chunkCap = isBlocking
        ? DEFAULT_BATCH_SIZE
        : Math.max(1, maxStreamRows - outRows.length);
      if (rawBuf.length >= chunkCap) {
        flushRawBuf();
      }
    }
    flushRawBuf();
  } finally {
    cursor.close();
  }

  if (partialAggState) {
    return { batch: compact(partialAggState.emitPartialBatch()), nextResumeKey: null };
  }
  if (topNState) {
    return {
      batch: compact(topNState.emitBatch(0, plan.outputTypes.length)),
      nextResumeKey: null,
    };
  }

  const batch =
    outRows.length === 0 ? emptyBatch(plan.outputTypes) : compact(fromRows(outRows));
  const nextResumeKey =
    exhausted || lastKey === null || (plan.limit !== undefined && outRows.length >= plan.limit)
      ? null
      : reverse
        ? lastKey
        : nextKeyAfter(lastKey);
  return { batch, nextResumeKey };
};
