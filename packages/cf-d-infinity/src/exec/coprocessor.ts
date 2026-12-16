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
  estimateBytes,
  fromRows,
  getColumnValue,
  withSelection,
  type Batch,
  type ColumnVector,
} from "../batch";
import {
  compareBytes,
  concatBytes,
  decodeDataKeyHeader,
  decodeIndexKeyHeader,
  decodeKeyTuple,
  encodeDataSlotPrefix,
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
import { ResourceLimitError } from "../errors";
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

/** `d/` キーの固定ヘッダが表 tableId の kind (0 = 行データ、それ以外はローカル索引 ID) か検査する。 */
export function matchesDataHeader(
  key: Uint8Array,
  tableId: number,
  kindOrIndexId: number,
): boolean {
  const h = decodeDataKeyHeader(key);
  return h !== undefined && h.tableId === tableId && h.kind === kindOrIndexId;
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
    const hdr = encodeDataSlotPrefix(table.tableId, slot);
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
    // ローカル索引: 11 バイトヘッダ (kind = indexId) | enc(idxValues) | enc(pkValues)。同じ slot16 の行キーへ移す。
    const h = decodeDataKeyHeader(entry.key);
    if (!h) throw new Error("corrupted key: local index entry without d/ header");
    const afterIdx = decodeKeyTuple(entry.key, index.keyColumns.length, h.tupleOffset, idxDirs);
    const pkBytes = entry.key.subarray(afterIdx.nextOffset);
    return concatBytes([encodeDataSlotPrefix(table.tableId, h.slot16), pkBytes]);
  }

  // global: g(1B) | tableId(4B) | indexId(4B) | enc(idxValues) | enc(pkValues)
  const gh = decodeIndexKeyHeader(entry.key);
  if (!gh) throw new Error("corrupted key: global index entry without g/ header");
  const afterIdx = decodeKeyTuple(entry.key, index.keyColumns.length, gh.tupleOffset, idxDirs);
  const pkStart = afterIdx.nextOffset;
  const pkBytes = entry.key.subarray(pkStart);
  const pk0Res = decodeKeyTuple(entry.key, 1, pkStart, [pkDirs[0] ?? "ASC"]);
  const slot = slot16Of(pk0Res.values[0] ?? null, pkColls[0] ?? "BINARY");
  return concatBytes([encodeDataSlotPrefix(table.tableId, slot), pkBytes]);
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

/** ブロッキング演算子・Coprocessor・DML バッファの既定メモリ上限 (32 MiB)。 */
export const DEFAULT_MAX_OPERATOR_BYTES = 32 * 1024 * 1024;

/** 単一 SqlValue のおおよそのヒープ使用量 (バイト) を返す (`batch.ts` の `estimateBytes` と整合)。 */
export function estimateValueBytes(v: SqlValue): number {
  if (v === null) return 8;
  switch (v.tag) {
    case "int":
    case "real":
      return 24;
    case "text":
      return 32 + v.value.length * 2;
    case "blob":
      return 40 + v.value.byteLength;
  }
}

/** 1 行 (`SqlValue[]`) のおおよそのヒープ使用量 (バイト) を返す。 */
export function estimateRowBytes(row: readonly SqlValue[]): number {
  let bytes = 48 + row.length * 8;
  for (let i = 0; i < row.length; i++) {
    bytes += estimateValueBytes(row[i]!);
  }
  return bytes;
}

/** 同期ハッシュ集約ステート (Coprocessor PartialAgg と Worker Full/Final HashAgg の単一実装)。 */
export class SyncHashAggState {
  private readonly groups = new Map<
    string,
    {
      readonly groupKeys: SqlValue[];
      readonly accs: AggAccumulator[];
      bareValues: SqlValue[];
    }
  >();
  /** 単一 MIN / MAX 集約のインデックス (ちょうど 1 つある場合のみ >= 0、なければ -1)。 */
  private readonly minMaxDriverIdx: number;
  private approxBytes = 0;

  constructor(
    private readonly groupBy: readonly BoundExpr[],
    private readonly groupCollations: readonly Collation[],
    private readonly aggregates: readonly BoundAggCall[],
    private readonly bareExprs: readonly BoundExpr[],
    private readonly hasGroupBy: boolean,
    private readonly maxMemoryBytes: number = DEFAULT_MAX_OPERATOR_BYTES,
  ) {
    let found = -1;
    let count = 0;
    for (let i = 0; i < aggregates.length; i++) {
      const fn = aggregates[i]!.func;
      if (fn === "min" || fn === "max") {
        found = i;
        count++;
      }
    }
    this.minMaxDriverIdx = count === 1 ? found : -1;
  }

  private checkMemoryBudget(): void {
    if (this.approxBytes > this.maxMemoryBytes) {
      throw new ResourceLimitError(
        `hash aggregate memory limit exceeded (${this.approxBytes} > ${this.maxMemoryBytes} bytes)`,
      );
    }
  }

  private getOrCreateGroup(
    key: string,
    groupKeys: SqlValue[],
    bareValues: SqlValue[],
  ): { groupKeys: SqlValue[]; accs: AggAccumulator[]; bareValues: SqlValue[] } {
    let entry = this.groups.get(key);
    if (!entry) {
      const accs = this.aggregates.map((call) => createAggAccumulator(call));
      entry = {
        groupKeys,
        accs,
        bareValues,
      };
      this.groups.set(key, entry);
      this.approxBytes +=
        96 +
        key.length * 2 +
        estimateRowBytes(groupKeys) +
        estimateRowBytes(bareValues) +
        accs.reduce((s, a) => s + a.estimateBytes(), 0);
      this.checkMemoryBudget();
    }
    return entry;
  }

  private evalBareExprs(row: readonly SqlValue[], ctx: EvalContext): SqlValue[] {
    const bareVals: SqlValue[] = new Array(this.bareExprs.length);
    for (let i = 0; i < this.bareExprs.length; i++) {
      bareVals[i] = evalExprSync(this.bareExprs[i]!, row, ctx);
    }
    return bareVals;
  }

  /** 生入力バッチの 1 行を直接アキュムレートする (full / partial モード用)。 */
  feedRow(row: readonly SqlValue[], ctx: EvalContext): void {
    const gVals: SqlValue[] = new Array(this.groupBy.length);
    for (let i = 0; i < this.groupBy.length; i++) {
      gVals[i] = evalExprSync(this.groupBy[i]!, row, ctx);
    }
    const key = this.groupBy.length === 0 ? "" : tupleHashKey(gVals, this.groupCollations);

    let entry = this.groups.get(key);
    if (!entry) {
      const bareVals = this.bareExprs.length > 0 ? this.evalBareExprs(row, ctx) : [];
      entry = this.getOrCreateGroup(key, gVals, bareVals);
    }

    for (let i = 0; i < this.aggregates.length; i++) {
      const call = this.aggregates[i]!;
      if (call.filter) {
        if (toSqliteBool(evalExprSync(call.filter, row, ctx)) !== true) continue;
      }
      const acc = entry.accs[i]!;
      const beforeBytes = acc.estimateBytes();
      let won = false;
      if (call.isStar) {
        won = acc.step([]);
      } else {
        const argVals: SqlValue[] = new Array(call.args.length);
        for (let a = 0; a < call.args.length; a++) {
          argVals[a] = evalExprSync(call.args[a]!, row, ctx);
        }
        won = acc.step(argVals);
      }
      const afterBytes = acc.estimateBytes();
      if (afterBytes !== beforeBytes) {
        this.approxBytes += afterBytes - beforeBytes;
      }
      // SQLite 単一 MIN/MAX 裸列規則: 勝者行が更新されたら裸列をその行の値で上書きする。
      if (won && i === this.minMaxDriverIdx && this.bareExprs.length > 0) {
        const prevBareBytes = estimateRowBytes(entry.bareValues);
        entry.bareValues = this.evalBareExprs(row, ctx);
        this.approxBytes += estimateRowBytes(entry.bareValues) - prevBareBytes;
      }
    }
    this.checkMemoryBudget();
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
      const acc = entry.accs[i]!;
      const beforeBytes = acc.estimateBytes();
      const won = acc.step(aggArgVals[i]!);
      const afterBytes = acc.estimateBytes();
      if (afterBytes !== beforeBytes) {
        this.approxBytes += afterBytes - beforeBytes;
      }
      if (won && i === this.minMaxDriverIdx && this.bareExprs.length > 0) {
        const prevBareBytes = estimateRowBytes(entry.bareValues);
        entry.bareValues = bareValues;
        this.approxBytes += estimateRowBytes(bareValues) - prevBareBytes;
      }
    }
    this.checkMemoryBudget();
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
    const bLen = this.bareExprs.length;
    const scratch: SqlValue[] = new Array(batch.columns.length);
    for (let r = 0; r < batch.rowCount; r++) {
      readRowInto(batch, r, scratch);
      const gVals = scratch.slice(0, gLen);
      const bVals = bLen > 0 ? scratch.slice(gLen + aLen, gLen + aLen + bLen) : [];
      const key = gLen === 0 ? "" : tupleHashKey(gVals, this.groupCollations);
      const entry = this.getOrCreateGroup(key, gVals, bVals);
      for (let i = 0; i < aLen; i++) {
        const acc = entry.accs[i]!;
        const beforeBytes = acc.estimateBytes();
        const won = acc.mergePartial(scratch[gLen + i] ?? null);
        const afterBytes = acc.estimateBytes();
        if (afterBytes !== beforeBytes) {
          this.approxBytes += afterBytes - beforeBytes;
        }
        if (won && i === this.minMaxDriverIdx && bLen > 0) {
          const prevBareBytes = estimateRowBytes(entry.bareValues);
          entry.bareValues = bVals;
          this.approxBytes += estimateRowBytes(bVals) - prevBareBytes;
        }
      }
      this.checkMemoryBudget();
    }
  }

  /** Coprocessor 出口向けの部分状態バッチ `[...groupKeys, ...encodePartial(), ...bareValues]` を出力する。 */
  emitPartialBatch(): Batch {
    const width = this.groupBy.length + this.aggregates.length + this.bareExprs.length;
    if (this.groups.size === 0) {
      return emptyBatch(Array.from({ length: width }, () => "mixed"));
    }
    const rows: SqlValue[][] = [];
    for (const entry of this.groups.values()) {
      const out: SqlValue[] = [...entry.groupKeys];
      for (const acc of entry.accs) out.push(acc.encodePartial());
      for (const bv of entry.bareValues) out.push(bv);
      rows.push(out);
    }
    const batch = fromRows(rows);
    if (estimateBytes(batch) > this.maxMemoryBytes) {
      throw new ResourceLimitError(
        `partial aggregate output exceeds memory limit (${estimateBytes(batch)} > ${this.maxMemoryBytes} bytes)`,
      );
    }
    return batch;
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
  readonly bytes: number;
}

/**
 * 最大ヒープによる有界 Top-N ステート (Coprocessor 局所 TopN と Worker 最終 TopN の単一実装)。
 * メモリ使用量を O(capacity) かつ `maxMemoryBytes` 以内に抑え、タイブレークに投入順 seq を使うことで安定性を保つ。
 */
export class SyncTopNState {
  private readonly heap: TopNEntry[] = [];
  private seq = 0;
  private approxBytes = 0;

  constructor(
    private readonly orderBy: readonly OrderByItem[],
    private readonly capacity: number,
    private readonly maxMemoryBytes: number = DEFAULT_MAX_OPERATOR_BYTES,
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
    const bytes = 48 + estimateRowBytes(row) + estimateRowBytes(keys);
    const entry: TopNEntry = { row, keys, seq: this.seq++, bytes };
    if (this.heap.length < this.capacity) {
      this.heap.push(entry);
      this.approxBytes += bytes;
      if (this.approxBytes > this.maxMemoryBytes) {
        throw new ResourceLimitError(
          `top-N memory limit exceeded (${this.approxBytes} > ${this.maxMemoryBytes} bytes)`,
        );
      }
      this.siftUp(this.heap.length - 1);
      return;
    }
    if (this.isWorse(this.heap[0]!, entry)) {
      this.approxBytes += bytes - this.heap[0]!.bytes;
      this.heap[0] = entry;
      if (this.approxBytes > this.maxMemoryBytes) {
        throw new ResourceLimitError(
          `top-N memory limit exceeded (${this.approxBytes} > ${this.maxMemoryBytes} bytes)`,
        );
      }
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

/** `plan.limit` 付きの複数ページ再開時に残り上限を `resumeKey` 末尾へ付加するマジックトレイラ。 */
const LIMIT_RESUME_MAGIC = new Uint8Array([0x44, 0x49, 0x4e, 0x46, 0x4c, 0x49, 0x4d, 0x01]);
const LIMIT_RESUME_TRAILER_LEN = 4 + LIMIT_RESUME_MAGIC.length;

function encodeLimitResumeKey(rawKey: Uint8Array, remainingLimit: number): Uint8Array {
  const out = new Uint8Array(rawKey.length + LIMIT_RESUME_TRAILER_LEN);
  out.set(rawKey, 0);
  const dv = new DataView(out.buffer);
  dv.setUint32(rawKey.length, remainingLimit >>> 0, false);
  out.set(LIMIT_RESUME_MAGIC, rawKey.length + 4);
  return out;
}

function decodeLimitResumeKey(
  resumeKey: Uint8Array | null,
  planLimit: number | undefined,
): { rawKey: Uint8Array | null; remainingLimit: number | undefined } {
  if (planLimit === undefined) {
    return { rawKey: resumeKey, remainingLimit: undefined };
  }
  const baseLimit = Math.max(0, Math.trunc(planLimit));
  if (!resumeKey || resumeKey.length <= LIMIT_RESUME_TRAILER_LEN) {
    return { rawKey: resumeKey, remainingLimit: baseLimit };
  }
  const magicOffset = resumeKey.length - LIMIT_RESUME_MAGIC.length;
  for (let i = 0; i < LIMIT_RESUME_MAGIC.length; i++) {
    if (resumeKey[magicOffset + i] !== LIMIT_RESUME_MAGIC[i]) {
      return { rawKey: resumeKey, remainingLimit: baseLimit };
    }
  }
  const countOffset = resumeKey.length - LIMIT_RESUME_TRAILER_LEN;
  const dv = new DataView(resumeKey.buffer, resumeKey.byteOffset + countOffset, 4);
  const storedRemaining = dv.getUint32(0, false);
  return {
    rawKey: resumeKey.subarray(0, countOffset),
    remainingLimit: Math.min(baseLimit, storedRemaining),
  };
}

function intersectResumeSpan(
  span: KeySpan,
  resumeKey: Uint8Array | null,
  reverse: boolean,
): KeySpan | null {
  if (!resumeKey) return span;
  if (!reverse) {
    const startKey = compareBytes(resumeKey, span.startKey) > 0 ? resumeKey : span.startKey;
    return compareBytes(startKey, span.endKey) < 0 ? { startKey, endKey: span.endKey } : null;
  }
  const endKey = compareBytes(resumeKey, span.endKey) < 0 ? resumeKey : span.endKey;
  return compareBytes(span.startKey, endKey) < 0 ? { startKey: span.startKey, endKey } : null;
}

/**
 * D∞ v2 RegionDO 同期 Coprocessor 実行器 (`CoprocessorRunner<V2CoprocessorPlan>`)。
 * - 呼び出し側でクリップ済み・昇順・互いに素な `readSpans` 配列を単一のステートと単一の `resumeKey` で走査する。
 * - `exactHeaderMatched` 時も `readSpans` の外を一切読まない。
 * - `plan.limit > batchLimit` の多段ページングでも残り件数を正確に追跡し、上限到達時に即停止する。
 * - 返却する `Batch` は必ず `compact()` 済み (selection なし) を保証する。
 */
export const runV2Coprocessor: CoprocessorRunner<V2CoprocessorPlan> = (
  store: SyncMvccReadable,
  readSpans: readonly KeySpan[],
  readTs: HlcBytes,
  plan: V2CoprocessorPlan,
  resumeKey: Uint8Array | null,
  maxBatchRows?: number,
): CoprocessorExecResult => {
  if (readSpans.length === 0) {
    return { batch: emptyBatch(plan.outputTypes), nextResumeKey: null };
  }

  const reverse = Boolean(plan.reverse);
  const isBlocking = plan.partialAgg !== undefined || plan.topN !== undefined;
  const batchLimit =
    maxBatchRows !== undefined && maxBatchRows > 0 ? Math.trunc(maxBatchRows) : DEFAULT_BATCH_SIZE;
  const maxMemBytes = plan.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;

  const { rawKey: rawResumeKey, remainingLimit } = decodeLimitResumeKey(
    resumeKey,
    isBlocking ? undefined : plan.limit,
  );
  if (!isBlocking && remainingLimit !== undefined && remainingLimit <= 0) {
    return { batch: emptyBatch(plan.outputTypes), nextResumeKey: null };
  }

  const evalCtx: EvalContext = { params: plan.params, nowMs: plan.nowMs };

  const partialAggState = plan.partialAgg
    ? new SyncHashAggState(
        plan.partialAgg.groupBy,
        plan.partialAgg.groupCollations,
        plan.partialAgg.aggregates,
        plan.partialAgg.bareExprs ?? [],
        plan.partialAgg.hasGroupBy,
        maxMemBytes,
      )
    : undefined;
  const topNState = plan.topN
    ? new SyncTopNState(plan.topN.orderBy, plan.topN.limit, maxMemBytes)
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

  const outRows: SqlValue[][] = [];
  let rawBuf: SqlValue[][] = [];
  let lastKey: Uint8Array | null = null;
  let stoppedEarly = false;
  const maxStreamRows =
    !isBlocking && remainingLimit !== undefined
      ? Math.min(batchLimit, remainingLimit)
      : batchLimit;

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

  const spanCount = readSpans.length;
  for (let idx = 0; idx < spanCount && !stoppedEarly; idx++) {
    const sp = reverse ? readSpans[spanCount - 1 - idx]! : readSpans[idx]!;
    const effectiveSpan = intersectResumeSpan(sp, rawResumeKey, reverse);
    if (!effectiveSpan) continue;

    const cursor = store.openCursor(effectiveSpan, readTs, reverse);
    try {
      for (;;) {
        if (!isBlocking && outRows.length >= maxStreamRows) {
          stoppedEarly = true;
          break;
        }
        const entry = cursor.next();
        if (!entry) break;
        lastKey = entry.key;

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

        const chunkCap = isBlocking
          ? batchLimit
          : Math.max(1, maxStreamRows - outRows.length);
        if (rawBuf.length >= chunkCap) {
          flushRawBuf();
        }
      }
      flushRawBuf();
    } finally {
      cursor.close();
    }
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

  const nextRemaining =
    remainingLimit !== undefined ? remainingLimit - outRows.length : undefined;

  if (
    !stoppedEarly ||
    lastKey === null ||
    (nextRemaining !== undefined && nextRemaining <= 0)
  ) {
    return { batch, nextResumeKey: null };
  }

  const rawNextKey = reverse ? lastKey : nextKeyAfter(lastKey);
  const nextResumeKey =
    nextRemaining !== undefined ? encodeLimitResumeKey(rawNextKey, nextRemaining) : rawNextKey;
  return { batch, nextResumeKey };
};
