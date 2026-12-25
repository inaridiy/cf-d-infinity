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
  toRows,
  withSelection,
  type Batch,
  type ColumnVector,
} from "../batch";
import {
  compareBytes,
  concatBytes,
  DATA_KEY_HEADER_LEN,
  decodeDataKeyHeader,
  decodeIndexKeyHeader,
  decodeKeyTuple,
  encodeDataSlotPrefix,
  nextKeyAfter,
  slotOf,
} from "../codec/key";
import { encodeDataKeyForUniquePayload } from "../codec/index-entry";
import { decodeRow } from "../codec/row";
import { decodeTableRowSlotsFilteredSync, decodeTableRowSlotsSync } from "../codec/toast";
import type {
  CoprocessorExecResult,
  CoprocessorRunner,
  IndexSchema,
  KeySpan,
  KvEntry,
  SyncKvCursor,
  SyncMvccReadable,
  TableSchema,
} from "../contracts/phase1";
import { ConflictError, ResourceLimitError } from "../errors";
import type { HlcBytes } from "../hlc";
import {
  compareOrderByKeys,
  compareValues,
  type Collation,
  type SqlValue,
} from "../value";
import {
  aggInputExprs,
  collectColRefs,
  createAggAccumulator,
  evalExprSync,
  passesSync,
  tupleHashKey,
  type AggAccumulator,
  type BoundAggCall,
  type BoundExpr,
  type EvalContext,
} from "../sql/expr";
import { isEvalError } from "../sql/fallible";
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

/** カバーリング索引エントリの value から要求出力列を無損失復号する。 */
export function decodeIndexCoveringRow(
  entryValue: Uint8Array,
  index: IndexSchema,
  outputMap: readonly IndexOutputSource[],
  /** 項目の鍵と表。出力に `pk_key` (鍵から読む主キーの列) があるときに要る。 */
  keyed?: { readonly key: Uint8Array; readonly table: TableSchema },
): SqlValue[] {
  if (outputMap.length === 0) return [];
  const decoded = decodeRow(entryValue);
  const idxColCount = index.keyColumns.length;
  let pkFromKey: SqlValue[] | undefined;
  const out: SqlValue[] = new Array(outputMap.length);
  for (let i = 0; i < outputMap.length; i++) {
    const src = outputMap[i]!;
    if (src.source === "pk_key") {
      if (!keyed) throw new Error("index covering row: pk_key output without the entry key");
      pkFromKey ??= decodePkFromIndexKey(keyed.key, keyed.table, index);
      out[i] = pkFromKey[src.index] ?? null;
    } else {
      out[i] = src.source === "index_value" ? (decoded[src.index] ?? null) : (decoded[idxColCount + src.index] ?? null);
    }
  }
  return out;
}

/**
 * 一意でない索引の項目の鍵 (ヘッダ | 索引の列 | 主キーの列) から、主キーの値を読む。鍵は比較の結果だけを保つ符号化なので、
 * 元の行と表現が違うことがある (1.0 は 1、NOCASE の 'A' は 'a')。主キーの照合で比べる限り、元の値と同じ順になる。
 */
function decodePkFromIndexKey(key: Uint8Array, table: TableSchema, index: IndexSchema): SqlValue[] {
  const header = index.kind === "local" ? decodeDataKeyHeader(key) : decodeIndexKeyHeader(key);
  if (!header) throw new Error("corrupted key: index entry without a header");
  const afterIdx = decodeKeyTuple(key, index.keyColumns.length, header.tupleOffset, index.keyColumns.map((c) => c.dir));
  return decodeKeyTuple(key, table.pkColumns.length, afterIdx.nextOffset, table.pkColumns.map((c) => c.dir)).values;
}

/** 二次索引 KV エントリから対応する本体データ行キー (`d/...`) を復元する (IndexLookup 用)。 */
export function buildDataRowKeyFromIndexEntry(
  entry: KvEntry,
  table: TableSchema,
  index: IndexSchema,
): Uint8Array {
  // u/ はキーに主キーが乗らない (NULL を含むときだけ乗る) ので、値側の厳密な主キーから行キーを組み立てる。
  if (index.kind === "unique") return encodeDataKeyForUniquePayload(table, index, entry.value);

  const pkDirs = table.pkColumns.map((c) => c.dir);
  const pkColls = table.pkColumns.map((c) => c.collation);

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
  const slot = slotOf(table, pk0Res.values[0] ?? null, pkColls[0] ?? "BINARY");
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

/** 1 行が絞込を通るか。 */
function passesFilter(predicate: BoundExpr, row: readonly SqlValue[], ctx: EvalContext): boolean {
  return passesSync(predicate, row, ctx);
}

/** 1 行を射影した新しい行。 */
function projectRow(exprs: readonly BoundExpr[], row: readonly SqlValue[], ctx: EvalContext): SqlValue[] {
  const out: SqlValue[] = new Array(exprs.length);
  for (let c = 0; c < exprs.length; c++) out[c] = evalExprSync(exprs[c]!, row, ctx);
  return out;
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
    if (passesFilter(predicate, scratch, ctx)) passed.push(r);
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
    rows[r] = projectRow(exprs, scratch, ctx);
  }
  return fromRows(rows);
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

/**
 * 1 つの値が RPC の応答 (構造化複製) に占める大きさの目安。ヒープの見積もり (`estimateValueBytes`) で数えると、小さな行を
 * 何倍にも見積もって、1 回で済む応答を分けてしまう。文字列は、1 バイトに収まらない文字が 1 つでもあれば UTF-16 で運ばれる。
 */
function transferValueBytes(v: SqlValue): number {
  if (v === null) return 1;
  switch (v.tag) {
    case "int":
    case "real":
      return 8;
    case "text":
      return 8 + v.value.length * (/[^\x00-\xff]/.test(v.value) ? 2 : 1);
    case "blob":
      return 8 + v.value.byteLength;
  }
}
function transferRowBytes(row: readonly SqlValue[]): number {
  let bytes = 0;
  for (let i = 0; i < row.length; i++) bytes += transferValueBytes(row[i]!);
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
  /** 集約ごとの、1 行分の値を出す式 (引数と、集約の中の ORDER BY)。 */
  private readonly aggInputs: readonly (readonly BoundExpr[])[];
  private approxBytes = 0;

  constructor(
    private readonly groupBy: readonly BoundExpr[],
    private readonly groupCollations: readonly Collation[],
    private readonly aggregates: readonly BoundAggCall[],
    private readonly bareExprs: readonly BoundExpr[],
    private readonly hasGroupBy: boolean,
    private readonly maxMemoryBytes: number = DEFAULT_MAX_OPERATOR_BYTES,
  ) {
    this.aggInputs = aggregates.map(aggInputExprs);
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
        if (!passesSync(call.filter, row, ctx)) continue;
      }
      const acc = entry.accs[i]!;
      const beforeBytes = acc.estimateBytes();
      let won = false;
      if (call.isStar) {
        won = acc.step([]);
      } else {
        const inputs = this.aggInputs[i]!;
        const argVals: SqlValue[] = new Array(inputs.length);
        for (let a = 0; a < inputs.length; a++) {
          argVals[a] = evalExprSync(inputs[a]!, row, ctx);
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

  /** ヒープが上限 (limit + offset) に達しているか。 */
  isFull(): boolean {
    return this.capacity > 0 && this.heap.length >= this.capacity;
  }

  /** 上限まで埋まっていれば、残した行のうち並びの最後の行の鍵。埋まっていなければ null。 */
  lastKeys(): readonly SqlValue[] | null {
    return this.isFull() ? this.heap[0]!.keys : null;
  }

  /**
   * 入力が ORDER BY の先頭の `presortedKeys` 項の順に並んでいるとき、鍵 `keys` の行から後ろがもう答えに入らないか。
   * 全ての項の順に並んでいれば、同じ鍵の行も (先に来た行を残すので) 入らない。
   */
  isExhaustedAt(keys: readonly SqlValue[], presortedKeys: number): boolean {
    if (!this.isFull()) return false;
    const prefix = this.orderBy.slice(0, presortedKeys);
    const cmp = compareOrderByKeys(keys, this.heap[0]!.keys, prefix);
    return cmp > 0 || (cmp === 0 && prefix.length === this.orderBy.length);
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

  /** 並べ替えのキーを求めて 1 行を入れる。row は以後も持ち続けるので、使い回さない配列を渡す。 */
  feedUnsorted(row: SqlValue[], ctx: EvalContext): void {
    if (this.capacity <= 0) return;
    const keys: SqlValue[] = new Array(this.orderBy.length);
    for (let k = 0; k < this.orderBy.length; k++) {
      keys[k] = evalExprSync(this.orderBy[k]!.expr, row, ctx);
    }
    this.feedRow(row, keys);
  }

  feedBatch(batch: Batch, ctx: EvalContext): void {
    if (this.capacity <= 0 || batch.rowCount === 0) return;
    const cols = batch.columns.length;
    for (let r = 0; r < batch.rowCount; r++) {
      const row: SqlValue[] = new Array(cols);
      readRowInto(batch, r, row);
      this.feedUnsorted(row, ctx);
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

/** 区間がこの数より多い表の走査は、まず全体が小さいかを確かめる (readFewInHull)。 */
const HULL_MIN_SPANS = 16;
/** 全体を 1 度に読むのは、鍵がこの数までで、値の合計がこの大きさまでのとき。超えたら、区間ごとの頭出しに戻る。 */
const HULL_MAX_ENTRIES = 256;
const HULL_MAX_BYTES = 256 << 10;
/** 全体が上限を超えた表では、この回数だけ、確かめるのを省く。 */
const HULL_SKIP_AFTER_OVERFLOW = 63;
const hullSkips = new WeakMap<object, Map<number, number>>();

/**
 * 区間 (slot ごとに 1 つずつ、256 個ほど) の全体を覆う範囲に鍵が少なければ、それを 1 度に読んで、区間の中の項目を返す。
 *
 * slot ごとの頭出しは、行がなくても 1 回ずつ SQLite に文を投げる。256 回の頭出しは数千行を続けて読むのと同じ時間が掛かる
 * ので、数十行しかない表では、表を読み切るより 10 倍遅い。Region は表の大きさを知らないが、鍵を数えれば分かる
 * (値は読まず、HULL_MAX_ENTRIES + 1 個で止める)。少なければ全体を読み、多ければ区間ごとの頭出しに戻る。
 * 多かった表は、しばらく数えない。読む時刻も見える版も区間ごとの読取と同じなので、答えは変わらない。返すのは鍵の昇順。
 */
function readFewInHull(store: SyncMvccReadable, spans: readonly KeySpan[], readTs: HlcBytes, tableId: number): KvEntry[] | null {
  if (spans.length < HULL_MIN_SPANS || !store.countUpTo) return null;
  let skips = hullSkips.get(store);
  if (!skips) hullSkips.set(store, (skips = new Map()));
  const left = skips.get(tableId) ?? 0;
  if (left > 0) {
    skips.set(tableId, left - 1);
    return null;
  }
  const hull = { startKey: spans[0]!.startKey, endKey: spans[spans.length - 1]!.endKey };
  if (store.countUpTo(hull, HULL_MAX_ENTRIES + 1) > HULL_MAX_ENTRIES) {
    skips.set(tableId, HULL_SKIP_AFTER_OVERFLOW);
    return null;
  }
  const cursor = store.openCursor(hull, readTs, false, { firstRows: 128 });
  const inside: KvEntry[] = [];
  let bytes = 0;
  let at = 0;
  try {
    for (let entry = cursor.next(); entry; entry = cursor.next()) {
      // 行は少ないが大きい。区間の外の行まで読むのをやめる。
      if ((bytes += entry.value.length) > HULL_MAX_BYTES) return null;
      // 区間も項目も鍵の昇順。
      while (at < spans.length && compareBytes(spans[at]!.endKey, entry.key) <= 0) at++;
      if (at < spans.length && compareBytes(spans[at]!.startKey, entry.key) <= 0) inside.push(entry);
    }
  } finally {
    cursor.close();
  }
  return inside;
}

/**
 * 併合の読取が、全部の区間のページを合わせて手元に持つ値の大きさの上限。区間ごとには、これを区間の数で割った分
 * (256 区間なら 32 KiB)。小さいほど 1 ページの行が減って頭出しが増え、大きいほど Region の記憶 (128 MiB) を使う。
 */
export const MERGE_PAGE_BYTES = 8 << 20;

/**
 * slot ごとの区間を、主キーの順に併合して読むカーソル。
 *
 * 区間はどれも 1 つの slot の行 (`d | 表 | slot | 0 | 主キー`) の中にあるので、ヘッダの後ろのバイト列を比べれば主キーの
 * 順になる。区間ごとに 1 行だけ頭出しし、いちばん小さい (reverse なら大きい) 行を返すたびに、その区間だけを 1 つ進める。
 * 同じ主キーの行は同じ slot にしかないので、区間の間で等しい行は出ない。
 */
function mergeSlotRuns(store: SyncMvccReadable, spans: readonly KeySpan[], readTs: HlcBytes, reverse: boolean): SyncKvCursor {
  interface Run {
    entry: KvEntry;
    readonly cursor: SyncKvCursor;
  }
  const before = (a: Run, b: Run): boolean => {
    const cmp = compareBytes(a.entry.key.subarray(DATA_KEY_HEADER_LEN), b.entry.key.subarray(DATA_KEY_HEADER_LEN));
    return reverse ? cmp > 0 : cmp < 0;
  };
  // 先頭がいちばん先に返す行になる 2 分ヒープ。
  const heap: Run[] = [];
  const sink = (from: number) => {
    for (let i = from; ; ) {
      const left = 2 * i + 1;
      const right = left + 1;
      let first = i;
      if (left < heap.length && before(heap[left]!, heap[first]!)) first = left;
      if (right < heap.length && before(heap[right]!, heap[first]!)) first = right;
      if (first === i) return;
      [heap[i], heap[first]] = [heap[first]!, heap[i]!];
      i = first;
    }
  };
  // 区間の数だけページを同時に持つ。全部を合わせた予算を、区間の数で割って渡す (Region の記憶は 128 MiB)。
  const runs = spans;
  const pageBytes = Math.floor(MERGE_PAGE_BYTES / Math.max(1, runs.length));
  for (const span of runs) {
    const cursor = store.openCursor(span, readTs, reverse, { firstRows: 1, pageBytes });
    const entry = cursor.next();
    if (entry) heap.push({ entry, cursor });
    else cursor.close();
  }
  for (let i = (heap.length >> 1) - 1; i >= 0; i--) sink(i);
  return {
    next: () => {
      const top = heap[0];
      if (!top) return null;
      const { entry } = top;
      const following = top.cursor.next();
      if (following) {
        top.entry = following;
      } else {
        top.cursor.close();
        const last = heap.pop()!;
        if (heap.length > 0) heap[0] = last;
      }
      sink(0);
      return entry;
    },
    close: () => {
      for (const run of heap) run.cursor.close();
      heap.length = 0;
    },
  };
}

/**
 * D∞ v2 RegionDO 同期 Coprocessor 実行器 (`CoprocessorRunner<V2CoprocessorPlan>`)。
 * - 呼び出し側でクリップ済み・昇順・互いに素な `readSpans` 配列を単一のステートと単一の `resumeKey` で走査する。
 * - `exactHeaderMatched` 時も `readSpans` の外を一切読まない。
 * - `plan.limit > batchLimit` の多段ページングでも残り件数を正確に追跡し、上限到達時に即停止する。
 * - 1 行ずつ復号・絞込・射影して、そのまま出力か集約に渡す。大きな行を溜めず、ページを任意の行の手前で閉じられる。
 * - ページは行数 (`maxBatchRows`) か大きさ (`maxBatchBytes`) の上限で閉じる。続きは、返したか読み飛ばした最後のキーの次から読む。
 *   分けて返せない partialAgg と topN の出力は、`maxBlockingBytes` を超えたら断る。
 * - 返却する `Batch` は必ず `compact()` 済み (selection なし) を保証する。
 */
export const runV2Coprocessor: CoprocessorRunner<V2CoprocessorPlan> = (
  store: SyncMvccReadable,
  readSpans: readonly KeySpan[],
  readTs: HlcBytes,
  plan: V2CoprocessorPlan,
  resumeKey: Uint8Array | null,
  maxBatchRows?: number,
  maxBatchBytes: number = Infinity,
  maxBlockingBytes: number = Infinity,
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
  if (plan.topN && plan.topN.limit <= 0) {
    return { batch: emptyBatch(plan.outputTypes), nextResumeKey: null };
  }

  const topNState = plan.topN
    ? new SyncTopNState(plan.topN.orderBy, plan.topN.limit, maxMemBytes)
    : undefined;
  const presortedKeys = plan.topN?.primaryKeyPresorted ? (plan.topN.presortedKeys ?? 1) : 0;
  let topNExhausted = false;

  const outRows: SqlValue[][] = [];
  let outBytes = 0;
  // 返したか読み飛ばした最後のキー。次のページはこの次から始まるので、読んだだけでまだ返していない行のキーは入れない。
  let lastKey: Uint8Array | null = null;
  let stoppedEarly = false;
  let maxStreamRows = batchLimit;
  if (!isBlocking && remainingLimit !== undefined) maxStreamRows = Math.min(maxStreamRows, remainingLimit);

  // WHERE フィルタが参照する出力スロットだけを先に水和し、落ちた行の非参照 TOAST 列は一切読まない (P1-2(c))。
  let filterOutIndices: number[] | null = null;
  if (plan.scanKind === "table" && plan.filter && plan.outputSlots.length > 0) {
    const refs = new Set<number>();
    collectColRefs(plan.filter, refs);
    if (refs.size < plan.outputSlots.length) {
      filterOutIndices = [...refs];
    }
  }

  // 上位 n 件のための併合は、全部の区間を 1 つの並んだ流れとして読む (答えは 1 回で返すので、続きの位置は要らない)。
  const merged = plan.slotMerge === true && plan.scanKind === "table" && topNState !== undefined;
  // 区間の多い表の走査 (slot ごとの区間) は、表が小さければ、全体を 1 度に読んで区間の中の行だけを使う。
  const few =
    plan.scanKind === "table" && plan.exactHeaderMatched && rawResumeKey === null ? readFewInHull(store, readSpans, readTs, plan.table.tableId) : null;
  if (few && (merged || reverse)) {
    const order = merged ? (a: KvEntry, b: KvEntry) => compareBytes(a.key.subarray(DATA_KEY_HEADER_LEN), b.key.subarray(DATA_KEY_HEADER_LEN)) : (a: KvEntry, b: KvEntry) => compareBytes(a.key, b.key);
    few.sort(reverse ? (a, b) => order(b, a) : order);
  }
  const spanCount = merged || few ? 1 : readSpans.length;
  for (let idx = 0; idx < spanCount && !stoppedEarly && !topNExhausted; idx++) {
    let cursor: SyncKvCursor;
    if (few) {
      let at = 0;
      cursor = { next: () => few[at++] ?? null, close: () => {} };
    } else if (merged) {
      cursor = mergeSlotRuns(store, readSpans, readTs, reverse);
    } else {
      const sp = reverse ? readSpans[spanCount - 1 - idx]! : readSpans[idx]!;
      const effectiveSpan = intersectResumeSpan(sp, rawResumeKey, reverse);
      if (!effectiveSpan) continue;
      cursor = store.openCursor(effectiveSpan, readTs, reverse);
    }
    try {
      for (;;) {
        if (!isBlocking && outRows.length >= maxStreamRows) {
          stoppedEarly = true;
          break;
        }
        const entry = cursor.next();
        if (!entry) break;

        if (!plan.exactHeaderMatched) {
          const kind =
            plan.scanKind === "table" ? 0 : plan.index?.kind === "local" ? plan.index.indexId : undefined;
          if (kind !== undefined && !matchesDataHeader(entry.key, plan.table.tableId, kind)) {
            lastKey = entry.key;
            continue;
          }
        }

        let scanned: SqlValue[] | null = null;
        if (plan.scanKind === "table") {
          if (filterOutIndices !== null) {
            const res = decodeTableRowSlotsFilteredSync(
              store,
              readTs,
              entry.key,
              entry.value,
              plan.table,
              plan.outputSlots,
              filterOutIndices,
              (partial) => passesFilter(plan.filter!, partial, evalCtx),
            );
            // 行を持つ Region は、そのチャンクも持つ (境目は行とチャンクの間に置かれない)。無いのは壊れているとき。
            if (res === null) {
              throw new ConflictError("TOAST overflow chunk missing on the region that holds its row");
            }
            if (!res.matched) {
              lastKey = entry.key;
              continue;
            }
            scanned = res.row;
          } else {
            const decoded = decodeTableRowSlotsSync(store, readTs, entry.key, entry.value, plan.table, plan.outputSlots);
            if (decoded === null) {
              throw new ConflictError("TOAST overflow chunk missing on the region that holds its row");
            }
            if (!plan.filter || passesFilter(plan.filter, decoded, evalCtx)) {
              scanned = decoded;
            }
          }
        } else if (plan.scanKind === "index_keys") {
          const decoded: SqlValue[] = [{ tag: "blob", value: buildDataRowKeyFromIndexEntry(entry, plan.table, plan.index!) }];
          if (!plan.filter || passesFilter(plan.filter, decoded, evalCtx)) scanned = decoded;
        } else {
          const decoded = decodeIndexCoveringRow(entry.value, plan.index!, plan.indexOutputMap ?? [], { key: entry.key, table: plan.table });
          if (!plan.filter || passesFilter(plan.filter, decoded, evalCtx)) scanned = decoded;
        }
        if (scanned !== null) {
          const row = plan.project ? projectRow(plan.project, scanned, evalCtx) : scanned;
          if (partialAggState) {
            partialAggState.feedRow(row, evalCtx);
          } else if (topNState) {
            if (presortedKeys > 0) {
              const orderBy = plan.topN!.orderBy;
              const keys: SqlValue[] = new Array(orderBy.length);
              for (let k = 0; k < orderBy.length; k++) {
                keys[k] = evalExprSync(orderBy[k]!.expr, row, evalCtx);
              }
              if (topNState.isExhaustedAt(keys, presortedKeys)) {
                topNExhausted = true;
                break;
              }
              topNState.feedRow(row, keys);
            } else {
              topNState.feedUnsorted(row, evalCtx);
            }
          } else {
            const bytes = transferRowBytes(row);
            if (outRows.length > 0 && outBytes + bytes > maxBatchBytes) {
              stoppedEarly = true;
              break;
            }
            outRows.push(row);
            outBytes += bytes;
          }
        }
        lastKey = entry.key;
      }
    } catch (e) {
      // 式の誤りは、その行を求められてから投げる。手前の行だけを返してページを閉じる (RowwiseOperator と同じ)。
      if (outRows.length === 0 || !isEvalError(e)) throw e;
      stoppedEarly = true;
    } finally {
      cursor.close();
    }
  }

  if (partialAggState || topNState) {
    const batch = compact(
      partialAggState ? partialAggState.emitPartialBatch() : topNState!.emitBatch(0, plan.outputTypes.length),
    );
    const bytes = toRows(batch).reduce((n, row) => n + transferRowBytes(row), 0);
    if (bytes > maxBlockingBytes) {
      throw new ResourceLimitError(
        `the ${partialAggState ? "partial aggregate" : "top-N"} output of one region exceeds ${maxBlockingBytes} bytes`,
      );
    }
    return { batch, nextResumeKey: null };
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
