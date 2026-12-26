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
import { encodeDataKeyForUniquePayload, sharesRowSpace } from "../codec/index-entry";
import { decodeRow, type ToastPointer } from "../codec/row";
import {
  ROW_DOES_NOT_FIT,
  decodeTableRowSlotsFilteredSync,
  decodeTableRowSlotsSync,
  hydrateToastPointerSync,
  transferLowerBound,
  type DeferredValues,
  type PageAdmission,
} from "../codec/toast";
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
  exprContainsSubquery,
  forEachChildExpr,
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
  const header = sharesRowSpace(index) ? decodeDataKeyHeader(key) : decodeIndexKeyHeader(key);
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
    // ローカル索引: ヘッダ (kind = indexId) | enc(idxValues) | enc(pkValues)。同じ slot の行キーへ移す。
    const h = decodeDataKeyHeader(entry.key);
    if (!h) throw new Error("corrupted key: local index entry without d/ header");
    const afterIdx = decodeKeyTuple(entry.key, index.keyColumns.length, h.tupleOffset, idxDirs);
    const pkBytes = entry.key.subarray(afterIdx.nextOffset);
    return concatBytes([encodeDataSlotPrefix(table.tableId, h.slot), pkBytes]);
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

  /** 1 行を入れる。上位に入ったら true (後から来る行に押し出されることはある)。同じ鍵の行は、先に来た行が残る。 */
  feedRow(row: SqlValue[], keys: SqlValue[]): boolean {
    if (this.capacity <= 0) return false;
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
      return true;
    }
    if (!this.isWorse(this.heap[0]!, entry)) return false;
    this.approxBytes += bytes - this.heap[0]!.bytes;
    this.heap[0] = entry;
    if (this.approxBytes > this.maxMemoryBytes) {
      throw new ResourceLimitError(
        `top-N memory limit exceeded (${this.approxBytes} > ${this.maxMemoryBytes} bytes)`,
      );
    }
    this.siftDown(0);
    return true;
  }

  /** 今、上位に残っている行の、見積もりの大きさの合計。 */
  heldBytes(): number {
    return this.approxBytes;
  }

  /** 今、上位に残っている行 (順は決まっていない)。 */
  heldRows(): SqlValue[][] {
    return this.heap.map((e) => e.row);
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

/**
 * 併合の読取が、全部の区間のページを合わせて手元に持つ値の大きさの上限。区間ごとには、これを区間の数で割った分
 * (64 区間なら 128 KiB)。小さいほど 1 ページの行が減って頭出しが増え、大きいほど Region の記憶 (128 MiB) を使う。
 */
export const MERGE_PAGE_BYTES = 8 << 20;

/**
 * slot ごとの区間を、鍵の順に併合して読むカーソル。
 *
 * 区間はどれも 1 つの slot の行 (`d | 表 | slot | 0 | 主キー`) か、宣言した主キーの索引の項目 (`d | 表 | slot | indexId | 鍵 | …`) の
 * 中にあるので、ヘッダの後ろのバイト列を比べれば鍵の順になる。区間ごとに 1 行だけ頭出しし、いちばん小さい (reverse なら大きい)
 * ものを返すたびに、その区間だけを 1 つ進める。同じ鍵の行 (項目) は同じ slot にしかないので、区間の間で等しいものは出ない。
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
/** 昇順の keys に key があるか (V2CoprocessorPlan.excludeKeys)。 */
function isExcluded(keys: readonly Uint8Array[], key: Uint8Array): boolean {
  let lo = 0;
  let hi = keys.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >> 1;
    const c = compareBytes(keys[mid]!, key);
    if (c === 0) return true;
    if (c < 0) lo = mid + 1;
    else hi = mid - 1;
  }
  return false;
}

/**
 * 式 exprs が見る列 (今の行の列) のうち、`IS NULL` / `IS NOT NULL` の中にしか現れないもの。なければ undefined。
 * 行の外に置いた値は必ず NULL でないので、そういう列の大きい値は読まなくてよい (呼ぶ側は、exprs がその行の列を見る式の全部で
 * あることを確かめる)。副問い合わせを持つ式があれば、中から行のどの列を読むかが分からないので、何も返さない。
 */
export function nullnessOnly(exprs: readonly BoundExpr[]): ReadonlySet<number> | undefined {
  if (exprs.some(exprContainsSubquery)) return undefined;
  const byValue = new Set<number>();
  const byNull = new Set<number>();
  const visit = (e: BoundExpr): void => {
    if (e.kind === "is_null" && e.expr.kind === "col" && (e.expr.outerDepth ?? 0) === 0) byNull.add(e.expr.index);
    else if (e.kind === "col" && (e.outerDepth ?? 0) === 0) byValue.add(e.index);
    else forEachChildExpr(e, visit);
  };
  exprs.forEach(visit);
  const only = new Set([...byNull].filter((i) => !byValue.has(i)));
  return only.size ? only : undefined;
}

/**
 * 上位 n 件の走査 plan が取り出す列のうち、上位 n 件が決まるまで値の要らないもの: 条件も並びも見ず、そのまま答えに載るだけの列。
 * 取り出す位置 → 答えの行の中の、その値が載る位置。なければ undefined。
 *
 * Region は、候補の行を 1 つも落とさない (射影は、今までどおり全部の行で評価する)。値を読むのを後に回すだけなので、式が誤りに
 * なりうるかは関わらない: 後に回せるのは、式に入らない値だけである。
 */
function straightThrough(plan: V2CoprocessorPlan, faults: CoprocessorFaults): ReadonlyMap<number, readonly number[]> | undefined {
  const used = new Set<number>();
  if (plan.filter) collectColRefs(plan.filter, used);
  const at = new Map<number, number[]>();
  const ordered = new Set<number>();
  if (!faults.topNDefersOrderedValues) for (const o of plan.topN?.orderBy ?? []) collectColRefs(o.expr, ordered);
  if (plan.project) {
    plan.project.forEach((e, j) => {
      if (e.kind !== "col" || (e.outerDepth ?? 0) !== 0) collectColRefs(e, used);
      // 並びが見る位置にそのまま出している列は、並びが値を使う。
      else if (ordered.has(j)) used.add(e.index);
      else at.set(e.index, [...(at.get(e.index) ?? []), j]);
    });
  } else {
    for (const i of ordered) used.add(i);
    plan.outputSlots.forEach((_, i) => at.set(i, [i]));
  }
  for (const i of used) at.delete(i);
  return at.size ? at : undefined;
}

export const runV2Coprocessor: CoprocessorRunner<V2CoprocessorPlan> = (...args) => runCoprocessor({}, ...args);

/** 試験が、検査の効き目を確かめるのに使う故障スイッチ。 */
export interface CoprocessorFaults {
  /** 上位 n 件の走査が、並びの読む列の大きい値も後に回す (並びが、値の代わりの仮の値を比べる)。 */
  topNDefersOrderedValues?: boolean;
  /** 上位 n 件の走査が、値を読むのを後に回さない (候補の全部の行の大きい値を読む)。 */
  topNReadsCandidates?: boolean;
}
/** 故障スイッチを入れた実行関数 (試験用)。 */
export const v2CoprocessorWithFaults =
  (faults: CoprocessorFaults): CoprocessorRunner<V2CoprocessorPlan> =>
  (...args) =>
    runCoprocessor(faults, ...args);

function runCoprocessor(
  faults: CoprocessorFaults,
  store: SyncMvccReadable,
  readSpans: readonly KeySpan[],
  readTs: HlcBytes,
  plan: V2CoprocessorPlan,
  resumeKey: Uint8Array | null,
  maxBatchRows?: number,
  maxBatchBytes: number = Infinity,
  maxBlockingBytes: number = Infinity,
): CoprocessorExecResult {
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
  const excluded = plan.excludeKeys !== undefined && plan.excludeKeys.length > 0 ? plan.excludeKeys : null;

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

  // 集約も上位 n 件もない走査は、行の大きい値を読む前に、応答のページに収まるかを決める。行の中の印に値の大きさがあるので、
  // 収まらない行は、読まずに次のページへ回す (読んでから捨てると、次のページでもう 1 度読む)。数えるのは、そのまま応答に載る値
  // だけ (射影がなければ全部、あれば、列をそのまま出している位置)。値を読んだ後の判定 (下の transferRowBytes) より甘いので、
  // ページの切れ目は今までと変わらない。
  const admit: PageAdmission | undefined = isBlocking
    ? undefined
    : {
        straight: plan.project ? new Set(plan.project.flatMap((e) => (e.kind === "col" && (e.outerDepth ?? 0) === 0 ? [e.index] : []))) : null,
        fits: (largeBytes) => outRows.length === 0 || outBytes + largeBytes <= maxBatchBytes,
      };
  // 射影のある走査では、取り出した列を見る式は条件と射影だけ。その中で「NULL かどうか」しか見られない列は、大きい値を読まない。
  const nullOnly = plan.scanKind === "table" && plan.project ? nullnessOnly([...(plan.filter ? [plan.filter] : []), ...plan.project]) : undefined;
  // 上位 n 件の走査は、そのまま答えに載るだけの大きい値を、上位 n 件が決まってから、残った行の分だけ読む (straightThrough)。
  const straight = topNState && plan.scanKind === "table" && !faults.topNReadsCandidates ? straightThrough(plan, faults) : undefined;
  const defer: DeferredValues | undefined = straight && { positions: new Set(straight.keys()), taken: [] };
  /** 上位 n 件に入れた行の、まだ読んでいない値。押し出された行のものは、行と一緒に消える。 */
  const unread = new WeakMap<SqlValue[], { readonly key: Uint8Array; readonly values: { readonly ptr: ToastPointer; readonly at: readonly number[] }[] }>();
  // WHERE フィルタが参照する出力スロットだけを先に水和し、落ちた行の非参照 TOAST 列は一切読まない (P1-2(c))。
  let filterOutIndices: number[] | null = null;
  if (plan.scanKind === "table" && plan.filter && plan.outputSlots.length > 0) {
    const refs = new Set<number>();
    collectColRefs(plan.filter, refs);
    if (refs.size < plan.outputSlots.length) {
      filterOutIndices = [...refs];
    }
  }

  /** 区間がヘッダまで決まっていない走査 (表の区間の全部を読む) の、読みたい kind。行なら 0、行と同じ `d/` にある索引なら indexId。 */
  const scanKind = plan.exactHeaderMatched ? undefined : plan.scanKind === "table" ? 0 : plan.index && sharesRowSpace(plan.index) ? plan.index.indexId : undefined;
  // 上位 n 件のための併合は、全部の区間を 1 つの並んだ流れとして読む (答えは 1 回で返すので、続きの位置は要らない)。
  const merged = plan.slotMerge === true && topNState !== undefined;
  const spanCount = merged ? 1 : readSpans.length;
  for (let idx = 0; idx < spanCount && !stoppedEarly && !topNExhausted; idx++) {
    let cursor: SyncKvCursor;
    if (merged) {
      cursor = mergeSlotRuns(store, readSpans, readTs, reverse);
    } else {
      const sp = reverse ? readSpans[spanCount - 1 - idx]! : readSpans[idx]!;
      const effectiveSpan = intersectResumeSpan(sp, rawResumeKey, reverse);
      if (!effectiveSpan) continue;
      // 表の区間の全部を読む走査には、同じ slot に置く索引の項目 (行を読むなら) や行 (項目を読むなら) も並ぶ。読みたい kind を
      // カーソルに伝えて、読み飛ばさせる (下のヘッダの検査は残す: 伝えても、カーソルが全部を返すことはある)。
      cursor = store.openCursor(effectiveSpan, readTs, reverse, scanKind === undefined ? undefined : { only: { tableId: plan.table.tableId, kind: scanKind, bounded: rawResumeKey !== null } });
    }
    try {
      for (;;) {
        if (!isBlocking && outRows.length >= maxStreamRows) {
          stoppedEarly = true;
          break;
        }
        const entry = cursor.next();
        if (!entry) break;

        // 取引が書いた鍵は、無いものとして読み飛ばす。その鍵の今の値は Worker が足す。
        if (excluded !== null && isExcluded(excluded, entry.key)) {
          lastKey = entry.key;
          continue;
        }

        if (scanKind !== undefined) {
          if (!matchesDataHeader(entry.key, plan.table.tableId, scanKind)) {
            lastKey = entry.key;
            continue;
          }
        }

        let scanned: SqlValue[] | null = null;
        if (defer) defer.taken.length = 0;
        if (plan.scanKind === "table") {
          try {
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
                nullOnly,
                admit,
                defer,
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
              const decoded = decodeTableRowSlotsSync(store, readTs, entry.key, entry.value, plan.table, plan.outputSlots, nullOnly, plan.filter ? undefined : admit, defer);
              if (decoded === null) {
                throw new ConflictError("TOAST overflow chunk missing on the region that holds its row");
              }
              if (!plan.filter || passesFilter(plan.filter, decoded, evalCtx)) {
                scanned = decoded;
              }
            }
          } catch (e) {
            if (e !== ROW_DOES_NOT_FIT) throw e;
            // この行はページに収まらない。大きい値を読まずに、ここでページを閉じる (次のページは、この行から始まる)。
            stoppedEarly = true;
            break;
          }
        } else if (plan.scanKind === "index_keys") {
          const decoded: SqlValue[] = [{ tag: "blob", value: buildDataRowKeyFromIndexEntry(entry, plan.table, plan.index!) }];
          if (plan.withEntryKey) decoded.push({ tag: "blob", value: entry.key });
          if (!plan.filter || passesFilter(plan.filter, decoded, evalCtx)) scanned = decoded;
        } else {
          const decoded = decodeIndexCoveringRow(entry.value, plan.index!, plan.indexOutputMap ?? [], { key: entry.key, table: plan.table });
          if (!plan.filter || passesFilter(plan.filter, decoded, evalCtx)) scanned = decoded;
        }
        if (scanned !== null) {
          const row = plan.project ? projectRow(plan.project, scanned, evalCtx) : scanned;
          if (defer?.taken.length) unread.set(row, { key: entry.key, values: defer.taken.map(({ outIdx, ptr }) => ({ ptr, at: straight!.get(outIdx)! })) });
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

  if (topNState && straight) {
    // 上位 n 件に残った行の、読んでいなかった値を読む。読む前に、印にある大きさで、応答と記憶の上限に収まるかを確かめる
    // (収まらなければ、今までと同じ誤りにする: Worker は、上位 n 件を外した走査に切り替える)。
    const rows = topNState.heldRows().flatMap((row) => (unread.has(row) ? [{ row, ...unread.get(row)! }] : []));
    let transfer = 0;
    let heap = topNState.heldBytes();
    for (const { values } of rows) {
      for (const { ptr, at } of values) {
        transfer += transferLowerBound(ptr) * at.length;
        // 記憶の見積もりは、読んだ値を持ったときと同じ数え方 (estimateValueBytes) にする。
        heap += (ptr.tag === "toast_blob" ? 40 + ptr.byteLen : 32 + (ptr.charLen ?? 0) * 2) * at.length;
      }
    }
    if (heap > maxMemBytes) throw new ResourceLimitError(`top-N memory limit exceeded (${heap} > ${maxMemBytes} bytes)`);
    if (transfer > maxBlockingBytes) throw new ResourceLimitError(`the top-N output of one region exceeds ${maxBlockingBytes} bytes`);
    for (const { row, key, values } of rows) {
      for (const { ptr, at } of values) {
        const value = hydrateToastPointerSync(store, readTs, key, ptr);
        if (value === null) throw new ConflictError("TOAST overflow chunk missing on the region that holds its row");
        for (const j of at) row[j] = value;
      }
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
}
