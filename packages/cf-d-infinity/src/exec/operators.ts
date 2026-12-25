// SQL Worker 非同期 BatchOperator 実行層。
//
// 設計:
// - `coprocessor.ts` の共有同期カーネル (`filterBatchSync`, `projectBatchSync`, `SyncHashAggState`,
//   `SyncTopNState`) をそのまま再利用し、非同期サブクエリを含む場合のみ
//   `evalExprAsync` へフォールバックする。
// - `PhysicalCoprocessorScan` は `txn.hasStagedWritesIn(spans)` が false のとき `txn.execCoprocessor` で
//   RegionDO へ押し下げ実行し、対象区間内に未確定書込があるとき (RYOW) のみ `fallbackPlan` へ切替える。
// - 非相関サブクエリは 1 クエリ実行内でメモ化し、相関サブクエリは `outerRows` を渡して行ごとに評価する。

import { canEvalOnRegion } from "../sql/connection-funcs";
import {
  DEFAULT_BATCH_SIZE,
  emptyBatch,
  estimateBytes,
  fromRows,
  getColumnValue,
  slice,
  toRows,
  withSelection,
  type Batch,
  type BatchOperator,
} from "../batch";
import {
  collectQueryScanSpecs,
  computeBm25Score,
  decodeFtsDoclenValue,
  decodeFtsPostingKeyRowid,
  decodeFtsPostingValue,
  decodeFtsStatsValue,
  encodeFtsDoclenKey,
  encodeFtsPostingScanSpan,
  encodeFtsStatsSpan,
  evaluateFtsQueries,
  parseFtsQuery,
  sqlValueToFtsText,
  type FtsPostingCache,
} from "../codec/fts";
import { encodeDataKeyForUniquePayload } from "../codec/index-entry";
import { decodeRawRow } from "../codec/row";
import { decodeTableRowsBatchAsync, estimateHydratedRowBytes, toastHydrationBudget } from "../codec/toast";
import {
  concatBytes,
  encodeDataRowKey,
  encodeDataSlotPrefix,
  encodeDataTableSpan,
  encodeGlobalIndexPrefix,
  encodeKeyTuple,
  encodeLocalIndexPrefix,
  encodeUniqueIndexKey,
  encodeUniqueIndexPrefix,
  prefixEnd,
  slot16Of,
} from "../codec/key";
import type { IndexSchema, KeySpan, KvEntry, TableSchema, TxnHandle } from "../contracts/phase1";
import { ResourceLimitError, SqlError } from "../errors";
import {
  compareOrderByKeys,
  compareValues,
  sqlInt,
  sqlNull,
  sqlReal,
  type Affinity,
  type Collation,
  type SqlValue,
} from "../value";
import {
  aggCallExprs,
  aggInputExprs,
  applyComparisonAffinity,
  castToInt64,
  comparisonAffinity,
  compareWithAffinity,
  evalExprAsync,
  evalExprSync,
  exprContainsSubquery,
  exprHasOuterRef,
  toSqliteBool,
  tupleHashKey,
  type BoundExpr,
  type EvalContext,
  type SubqueryRunner,
} from "../sql/expr";
import { castToRealValue } from "../sql/functions";
import { jsonTableRows } from "../sql/json";
import { optimizeAndPlan, type OptimizeOptions } from "../sql/optimizer";
import { dedupeSortedKeys, normalizeSpans } from "../sql/optimizer-spans";
import type { JoinLookupTarget, LogicalPlan, OrderByItem, PhysicalPlan, V2CoprocessorPlan } from "../sql/plan";
import { drainPool, MAX_REGION_CONCURRENCY } from "../txn/fan-out";
import {
  DEFAULT_MAX_OPERATOR_BYTES,
  SyncHashAggState,
  SyncTopNState,
  buildDataRowKeyFromIndexEntry,
  decodeIndexCoveringRow,
  estimateRowBytes,
  filterBatchSync,
  matchesDataHeader,
  projectBatchSync,
} from "./coprocessor";
import { RecursiveOperator, WorkingScanOperator } from "./recursive";
import { WindowOperator } from "./window";

export interface UncorrelatedCacheEntry {
  readonly rows: SqlValue[][];
  readonly complete: boolean;
}

export interface ExecRuntime {
  readonly txn: TxnHandle;
  readonly params: readonly SqlValue[];
  readonly nowMs?: number;
  readonly outerRows?: readonly (readonly SqlValue[])[];
  readonly optOptions?: OptimizeOptions;
  readonly maxMemoryBytes?: number;
  /** 文の中で 1 度だけ実行するものの結果。相関のない副問い合わせは計画で、乱数を含む CTE は番号 (`Shared.key`) で引く。 */
  readonly uncorrelatedCache?: Map<LogicalPlan | number, UncorrelatedCacheEntry>;
  /** 再帰 CTE の腕が読む作業表の行 (`workId` ごと)。 */
  readonly workTables?: ReadonlyMap<number, readonly SqlValue[][]>;
  /** 再帰 CTE の腕の中で、展開をまたいで使い回すもの (計画の節ごとのハッシュ表や行)。 */
  readonly stepCache?: Map<PhysicalPlan, unknown>;
}

/** `ExecRuntime` から `EvalContext` (非相関サブクエリキャッシュ統合済み) を構築する。 */
export function buildEvalContext(rt: ExecRuntime): EvalContext {
  const cache = rt.uncorrelatedCache ?? new Map<LogicalPlan | number, UncorrelatedCacheEntry>();
  const subqueryRunner: SubqueryRunner = {
    async runSubquery(
      query: LogicalPlan,
      physical: PhysicalPlan | undefined,
      outerRows: readonly (readonly SqlValue[])[],
      maxRows?: number,
      correlated = false,
    ): Promise<SqlValue[][]> {
      if (!correlated) {
        const hit = cache.get(query);
        if (hit) {
          if (maxRows === undefined && hit.complete) return hit.rows;
          if (maxRows !== undefined && (hit.complete || hit.rows.length >= maxRows)) {
            return hit.rows.slice(0, maxRows);
          }
        }
      }
      const plan =
        physical ??
        optimizeAndPlan(query, {
          ...rt.optOptions,
          params: rt.params,
          nowMs: rt.nowMs,
          maxMemoryBytes: rt.maxMemoryBytes,
        });
      const subRt: ExecRuntime = {
        ...rt,
        outerRows,
        uncorrelatedCache: cache,
        // 相関副問い合わせは外側の行ごとに答えが変わる。
        stepCache: undefined,
      };
      const rows = await collectPlanRows(plan, subRt, maxRows);
      if (!correlated) {
        const complete = maxRows === undefined || rows.length < maxRows;
        const prev = cache.get(query);
        if (!prev || (!prev.complete && (complete || rows.length > prev.rows.length))) {
          cache.set(query, { rows, complete });
        }
      }
      return rows;
    },
  };
  return {
    params: rt.params,
    outerRows: rt.outerRows,
    nowMs: rt.nowMs,
    connection: rt.optOptions?.connection,
    subqueryRunner,
  };
}

/** 物理計画から全行を収集する (クエリ最終結果・サブクエリ評価・DML 対象実体化用)。 */
export async function collectPlanRows(
  plan: PhysicalPlan,
  rt: ExecRuntime,
  maxRows?: number,
): Promise<SqlValue[][]> {
  const op = buildOperator(plan, rt);
  await op.open();
  const out: SqlValue[][] = [];
  const maxBytes = rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
  let approxBytes = 0;
  try {
    for (;;) {
      const batch = await op.next();
      if (!batch) break;
      if (batch.rowCount === 0) continue;
      const rows = toRows(batch);
      if (maxRows !== undefined && out.length + rows.length >= maxRows) {
        const need = maxRows - out.length;
        for (let i = 0; i < need; i++) {
          const r = rows[i]!;
          approxBytes += estimateRowBytes(r);
          if (approxBytes > maxBytes) {
            throw new ResourceLimitError(
              `materialized result memory limit exceeded (${approxBytes} > ${maxBytes} bytes)`,
            );
          }
          out.push(r);
        }
        break;
      }
      approxBytes += estimateBytes(batch);
      if (approxBytes > maxBytes) {
        throw new ResourceLimitError(
          `materialized result memory limit exceeded (${approxBytes} > ${maxBytes} bytes)`,
        );
      }
      for (const r of rows) out.push(r);
    }
  } finally {
    await op.close();
  }
  return out;
}

function readRowInto(batch: Batch, logicalRow: number, out: SqlValue[]): void {
  const phys = batch.selection ? batch.selection[logicalRow]! : logicalRow;
  for (let c = 0; c < batch.columns.length; c++) {
    out[c] = getColumnValue(batch.columns[c]!, phys);
  }
}

// ---- 個別 BatchOperator 実装 ----

class EmptyOperator implements BatchOperator {
  open(): void {}
  async next(): Promise<Batch | null> {
    return null;
  }
  close(): void {}
}

class ValuesOperator implements BatchOperator {
  private emitted = false;
  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "values" }>,
    private readonly rt: ExecRuntime,
  ) {}
  open(): void {
    this.emitted = false;
  }
  async next(): Promise<Batch | null> {
    if (this.emitted) return null;
    this.emitted = true;
    if (this.plan.rows.length === 0) return null;
    const ctx = buildEvalContext(this.rt);
    const outRows: SqlValue[][] = [];
    for (const exprRow of this.plan.rows) {
      const vals: SqlValue[] = new Array(exprRow.length);
      for (let c = 0; c < exprRow.length; c++) {
        vals[c] = await evalExprAsync(exprRow[c]!, [], ctx);
      }
      outRows.push(vals);
    }
    return fromRows(outRows);
  }
  close(): void {}
}

interface OrderedFtsDoc {
  readonly rowid: bigint;
  readonly dl: number;
  readonly scoreVal: SqlValue;
}

class FtsScanOperator implements BatchOperator {
  private readonly ctx: EvalContext;
  private initialized = false;
  private iter: AsyncIterator<import("../contracts/phase1").KvEntry> | null = null;
  private matchedDocs: readonly bigint[] = [];
  private orderedDocs: readonly OrderedFtsDoc[] = [];
  private matchedPhrases: ReadonlyMap<bigint, readonly Parameters<typeof computeBm25Score>[4][number][]> = new Map();
  private totalDocs = 0;
  private avgdl = 0;
  private scoreWeights: readonly (readonly number[] | null)[] = [];
  private cursor = 0;
  private nextChunkSize = 16;
  private readonly hasScore: boolean;
  private readonly needDataRow: boolean;
  private readonly physicalSlotIndices: number[] = [];
  private readonly physicalOutputPos: number[] = [];

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "fts_scan" }>,
    private readonly rt: ExecRuntime,
  ) {
    this.ctx = buildEvalContext(rt);
    let hasScore = false;
    let needData = false;
    for (let i = 0; i < plan.columns.length; i++) {
      const c = plan.columns[i]!;
      if (c.ftsScore) {
        hasScore = true;
      } else {
        this.physicalSlotIndices.push(c.slotIndex);
        this.physicalOutputPos.push(i);
        if (c.slotIndex > 0) needData = true;
      }
    }
    this.hasScore = hasScore;
    this.needDataRow = needData;
  }

  open(): void {
    this.initialized = false;
    this.iter = null;
    this.matchedDocs = [];
    this.orderedDocs = [];
    this.matchedPhrases = new Map();
    this.totalDocs = 0;
    this.avgdl = 0;
    this.scoreWeights = [];
    this.cursor = 0;
    this.nextChunkSize = 16;
  }

  private async evalResidual(row: SqlValue[]): Promise<boolean> {
    if (!this.plan.residualFilter) return true;
    const v = exprContainsSubquery(this.plan.residualFilter)
      ? await evalExprAsync(this.plan.residualFilter, row, this.ctx)
      : evalExprSync(this.plan.residualFilter, row, this.ctx);
    return toSqliteBool(v) === true;
  }

  private async initMatches(): Promise<void> {
    const { table, matches, columns, scoreOrder } = this.plan;
    const roots = matches.map((m) => {
      const qv = evalExprSync(m.query, [], this.ctx);
      if (qv === null) throw new SqlError('fts5: syntax error near ""');
      const text = sqlValueToFtsText(qv) ?? "";
      return parseFtsQuery(text, table, m.columnIndex);
    });
    const scanSpecs = collectQueryScanSpecs(roots);
    const maxBytes = this.rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
    const cache: FtsPostingCache = new Map();
    let approxBytes = 0;

    // 複数語の posting 走査を MAX_REGION_CONCURRENCY 並列で進める (Q10-OPT)。
    await drainPool([...scanSpecs], MAX_REGION_CONCURRENCY, async (spec) => {
      const byDoc = new Map<bigint, Map<number, number[]>>();
      const span = encodeFtsPostingScanSpan(table.tableId, spec.termUtf8, spec.prefix);
      for await (const entry of this.rt.txn.scanKv(span)) {
        approxBytes += entry.key.length + entry.value.length + 64;
        if (approxBytes > maxBytes) {
          throw new ResourceLimitError(
            `FTS5 posting scan exceeded memory limit (${approxBytes} > ${maxBytes} bytes)`,
          );
        }
        const rowid = decodeFtsPostingKeyRowid(entry.key);
        const colEntries = decodeFtsPostingValue(entry.value);
        let docMap = byDoc.get(rowid);
        if (!docMap) {
          docMap = new Map();
          byDoc.set(rowid, docMap);
        }
        for (const ce of colEntries) {
          const existing = docMap.get(ce.colIdx);
          if (!existing) {
            docMap.set(ce.colIdx, [...ce.positions]);
          } else {
            for (const p of ce.positions) existing.push(p);
          }
        }
      }
      if (spec.prefix) {
        // 接頭辞走査は複数語の posting を合流するため、同一 (rowid, colIdx) の位置を昇順に整列する。
        for (const docMap of byDoc.values()) {
          for (const positions of docMap.values()) {
            positions.sort((a, b) => a - b);
          }
        }
      }
      cache.set(spec.scanKey, byDoc);
    });

    const evaluated = evaluateFtsQueries(roots, cache, this.hasScore);
    this.matchedDocs = evaluated.matchedDocs;
    this.matchedPhrases = evaluated.matchedPhrasesByDoc;

    if (this.hasScore && this.matchedDocs.length > 0) {
      this.scoreWeights = columns.map((c) => {
        if (!c.ftsScore || c.ftsScore.isRank || c.ftsScore.weights.length === 0) return null;
        return c.ftsScore.weights.map((we) => {
          const wv = evalExprSync(we, [], this.ctx);
          return wv === null ? 0.0 : castToRealValue(wv);
        });
      });

      const loadStats = async (): Promise<void> => {
        let docs = 0n;
        let toks = 0n;
        for await (const entry of this.rt.txn.scanKv(encodeFtsStatsSpan(table.tableId))) {
          const st = decodeFtsStatsValue(entry.value);
          docs += st.docCount;
          toks += st.totalTokens;
        }
        this.totalDocs = Number(docs);
        this.avgdl = this.totalDocs > 0 ? Number(toks) / this.totalDocs : 0;
      };

      if (scoreOrder) {
        approxBytes += this.matchedDocs.length * 48;
        if (approxBytes > maxBytes) {
          throw new ResourceLimitError(
            `FTS5 score sort exceeded memory limit (${approxBytes} > ${maxBytes} bytes)`,
          );
        }
        // 軽量な stats と doclen だけを並列一括取得し、重い d/ を読む前にスコア順へ整列する。
        const loadAllDoclens = async (): Promise<number[]> => {
          const DOCLEN_CHUNK = 4096;
          const all = new Array<number>(this.matchedDocs.length);
          for (let offset = 0; offset < this.matchedDocs.length; offset += DOCLEN_CHUNK) {
            const slice = this.matchedDocs.slice(offset, offset + DOCLEN_CHUNK);
            const raws = await this.rt.txn.batchGet(slice.map((id) => encodeFtsDoclenKey(table.tableId, id)));
            for (let i = 0; i < slice.length; i++) {
              const raw = raws[i];
              all[offset + i] = raw ? decodeFtsDoclenValue(raw) : 0;
            }
          }
          return all;
        };
        const [, allDoclens] = await Promise.all([loadStats(), loadAllDoclens()]);
        const sortWeights = this.scoreWeights[scoreOrder.scoreColIdx] ?? [];
        const ordered: OrderedFtsDoc[] = new Array(this.matchedDocs.length);
        for (let i = 0; i < this.matchedDocs.length; i++) {
          const rowid = this.matchedDocs[i]!;
          const dl = allDoclens[i]!;
          const phrases = this.matchedPhrases.get(rowid) ?? [];
          const score = computeBm25Score(rowid, dl, this.totalDocs, this.avgdl, phrases, sortWeights);
          ordered[i] = { rowid, dl, scoreVal: sqlReal(score) };
        }
        const orderItem: OrderByItem = {
          expr: { kind: "literal", value: null },
          dir: scoreOrder.dir,
          collation: scoreOrder.collation,
          ...(scoreOrder.nulls !== undefined ? { nulls: scoreOrder.nulls } : {}),
        };
        ordered.sort((a, b) => {
          const cmp = compareOrderByKeys([a.scoreVal], [b.scoreVal], [orderItem]);
          if (cmp !== 0) return cmp;
          return a.rowid < b.rowid ? -1 : a.rowid > b.rowid ? 1 : 0;
        });
        this.orderedDocs = ordered;
        this.nextChunkSize = Math.max(8, Math.min(32, Math.max(1, scoreOrder.topKHint) * 3));
      } else {
        await loadStats();
      }
    }
  }

  async next(): Promise<Batch | null> {
    const { table, columns, matches, scoreOrder } = this.plan;
    if (matches.length === 0) {
      // MATCH なし走査: bm25() は -0.0、rank は NULL (SQLite 3.51.3 実測準拠)。
      if (!this.initialized) {
        this.initialized = true;
        this.iter = this.rt.txn.scanKv(encodeDataTableSpan(table.tableId))[Symbol.asyncIterator]();
      }
      const rawEntries: KvEntry[] = [];
      const rows: SqlValue[][] = [];
      while (rows.length < DEFAULT_BATCH_SIZE && this.iter) {
        rawEntries.length = 0;
        while (rawEntries.length < DEFAULT_BATCH_SIZE - rows.length && this.iter) {
          const step = await this.iter.next();
          if (step.done) {
            this.iter = null;
            break;
          }
          if (!matchesDataHeader(step.value.key, table.tableId, 0)) continue;
          rawEntries.push(step.value);
        }
        if (rawEntries.length === 0) break;
        const decodedBatch =
          this.physicalSlotIndices.length > 0
            ? await decodeTableRowsBatchAsync(this.rt.txn, table, rawEntries, this.physicalSlotIndices, {
                maxBatchBytes: toastHydrationBudget(this.rt.maxMemoryBytes),
              })
            : rawEntries.map(() => []);
        for (let idx = 0; idx < rawEntries.length; idx++) {
          const decoded = decodedBatch[idx]!;
          const outRow: SqlValue[] = new Array(columns.length);
          for (let i = 0; i < this.physicalOutputPos.length; i++) {
            outRow[this.physicalOutputPos[i]!] = decoded[i]!;
          }
          for (let i = 0; i < columns.length; i++) {
            const sc = columns[i]!.ftsScore;
            if (sc) outRow[i] = sc.isRank ? sqlNull() : sqlReal(-0.0);
          }
          if (await this.evalResidual(outRow)) rows.push(outRow);
        }
      }
      if (rows.length === 0) return null;
      return columns.length === 0 ? { rowCount: rows.length, columns: [] } : fromRows(rows);
    }

    if (!this.initialized) {
      this.initialized = true;
      await this.initMatches();
    }

    // 列 0 本かつ残差条件なし (`SELECT count(*) ... WHERE docs MATCH ?`)。
    if (columns.length === 0 && !this.plan.residualFilter) {
      if (this.cursor >= this.matchedDocs.length) return null;
      const count = Math.min(DEFAULT_BATCH_SIZE, this.matchedDocs.length - this.cursor);
      this.cursor += count;
      return { rowCount: count, columns: [] };
    }

    // スコア順押し下げ時: 上位小チャンクごとに d/ を遅延取得し、1 チャンク通過したら即 yield して TopN 早期打切りを効かせる。
    if (scoreOrder) {
      const rows: SqlValue[][] = [];
      while (rows.length === 0 && this.cursor < this.orderedDocs.length) {
        const chunkLen = this.nextChunkSize;
        const slice = this.orderedDocs.slice(this.cursor, this.cursor + chunkLen);
        this.cursor += slice.length;
        this.nextChunkSize = Math.min(256, chunkLen * 2);

        const dataKeys = this.needDataRow
          ? slice.map((d) => encodeDataRowKey(table.tableId, slot16Of(sqlInt(d.rowid), "BINARY"), [sqlInt(d.rowid)]))
          : null;
        const dataRaws = dataKeys ? await this.rt.txn.batchGet(dataKeys) : null;
        let decodedBatch: SqlValue[][] | null = null;
        if (this.needDataRow) {
          const pairs: { readonly key: Uint8Array; readonly value: Uint8Array }[] = [];
          for (let k = 0; k < slice.length; k++) {
            const raw = dataRaws![k];
            if (raw === null || raw === undefined) {
              throw new Error(`FTS5 index/data mismatch: missing rowid ${slice[k]!.rowid} on table ${table.name}`);
            }
            pairs.push({ key: dataKeys![k]!, value: raw });
          }
          decodedBatch = await decodeTableRowsBatchAsync(this.rt.txn, table, pairs, this.physicalSlotIndices, {
            maxBatchBytes: toastHydrationBudget(this.rt.maxMemoryBytes),
          });
        }

        for (let k = 0; k < slice.length; k++) {
          const item = slice[k]!;
          const decoded = decodedBatch ? decodedBatch[k]! : null;
          const outRow: SqlValue[] = new Array(columns.length);
          for (let i = 0; i < this.physicalOutputPos.length; i++) {
            const outIdx = this.physicalOutputPos[i]!;
            const slot = this.physicalSlotIndices[i]!;
            outRow[outIdx] = decoded ? decoded[i]! : slot === 0 ? sqlInt(item.rowid) : sqlNull();
          }
          const phrases = this.matchedPhrases.get(item.rowid) ?? [];
          for (let i = 0; i < columns.length; i++) {
            if (!columns[i]!.ftsScore) continue;
            if (i === scoreOrder.scoreColIdx) {
              outRow[i] = item.scoreVal;
            } else {
              const weights = this.scoreWeights[i] ?? [];
              outRow[i] = sqlReal(
                computeBm25Score(item.rowid, item.dl, this.totalDocs, this.avgdl, phrases, weights),
              );
            }
          }
          if (await this.evalResidual(outRow)) rows.push(outRow);
        }
      }
      if (rows.length === 0) return null;
      return fromRows(rows);
    }

    const CHUNK = 256;
    const rows: SqlValue[][] = [];
    while (rows.length < DEFAULT_BATCH_SIZE && this.cursor < this.matchedDocs.length) {
      const sliceIds = this.matchedDocs.slice(this.cursor, this.cursor + CHUNK);
      this.cursor += sliceIds.length;

      const doclens = this.hasScore
        ? await this.rt.txn.batchGet(sliceIds.map((id) => encodeFtsDoclenKey(table.tableId, id)))
        : null;
      const dataKeys = this.needDataRow
        ? sliceIds.map((id) => encodeDataRowKey(table.tableId, slot16Of(sqlInt(id), "BINARY"), [sqlInt(id)]))
        : null;
      const dataRaws = dataKeys ? await this.rt.txn.batchGet(dataKeys) : null;
      let decodedBatch: SqlValue[][] | null = null;
      if (this.needDataRow) {
        const pairs: { readonly key: Uint8Array; readonly value: Uint8Array }[] = [];
        for (let k = 0; k < sliceIds.length; k++) {
          const raw = dataRaws![k];
          if (raw === null || raw === undefined) {
            throw new Error(`FTS5 index/data mismatch: missing rowid ${sliceIds[k]!} on table ${table.name}`);
          }
          pairs.push({ key: dataKeys![k]!, value: raw });
        }
        decodedBatch = await decodeTableRowsBatchAsync(this.rt.txn, table, pairs, this.physicalSlotIndices, {
          maxBatchBytes: toastHydrationBudget(this.rt.maxMemoryBytes),
        });
      }

      for (let k = 0; k < sliceIds.length; k++) {
        const rowid = sliceIds[k]!;
        const decoded = decodedBatch ? decodedBatch[k]! : null;
        const outRow: SqlValue[] = new Array(columns.length);
        for (let i = 0; i < this.physicalOutputPos.length; i++) {
          const outIdx = this.physicalOutputPos[i]!;
          const slot = this.physicalSlotIndices[i]!;
          outRow[outIdx] = decoded ? decoded[i]! : slot === 0 ? sqlInt(rowid) : sqlNull();
        }
        if (this.hasScore) {
          const rawDl = doclens![k];
          const dl = rawDl ? decodeFtsDoclenValue(rawDl) : 0;
          const phrases = this.matchedPhrases.get(rowid) ?? [];
          for (let i = 0; i < columns.length; i++) {
            if (!columns[i]!.ftsScore) continue;
            const weights = this.scoreWeights[i] ?? [];
            outRow[i] = sqlReal(
              computeBm25Score(rowid, dl, this.totalDocs, this.avgdl, phrases, weights),
            );
          }
        }
        if (await this.evalResidual(outRow)) rows.push(outRow);
      }
    }
    if (rows.length === 0) return null;
    return columns.length === 0 ? { rowCount: rows.length, columns: [] } : fromRows(rows);
  }

  async close(): Promise<void> {
    if (this.iter?.return) await this.iter.return();
    this.iter = null;
    this.matchedDocs = [];
    this.orderedDocs = [];
    this.matchedPhrases = new Map();
  }
}

class TableScanOperator implements BatchOperator {
  private spanIdx = 0;
  private iter: AsyncIterator<import("../contracts/phase1").KvEntry> | null = null;
  private readonly ctx: EvalContext;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "table_scan" }>,
    private readonly rt: ExecRuntime,
  ) {
    this.ctx = buildEvalContext(rt);
  }

  open(): void {
    this.spanIdx = 0;
    this.iter = null;
  }

  async next(): Promise<Batch | null> {
    const budget = toastHydrationBudget(this.rt.maxMemoryBytes);
    const rows: SqlValue[][] = [];
    let batchBytes = 0;
    while (rows.length < DEFAULT_BATCH_SIZE && (rows.length === 0 || batchBytes < budget)) {
      const rawEntries: KvEntry[] = [];
      let estBytes = 0;
      while (rawEntries.length < DEFAULT_BATCH_SIZE - rows.length) {
        if (rawEntries.length > 0 && estBytes >= budget) break;
        if (!this.iter) {
          if (this.spanIdx >= this.plan.spans.length) break;
          const sp = this.plan.spans[this.spanIdx++]!;
          this.iter = this.rt.txn.scanKv(sp)[Symbol.asyncIterator]();
        }
        const step = await this.iter.next();
        if (step.done) {
          this.iter = null;
          continue;
        }
        const entry = step.value;
        if (!this.plan.exactHeaderMatched) {
          if (!matchesDataHeader(entry.key, this.plan.table.tableId, 0)) continue;
        }
        estBytes += estimateHydratedRowBytes(this.plan.table, decodeRawRow(entry.value), entry.value.byteLength, this.plan.outputSlots);
        rawEntries.push(entry);
      }
      if (rawEntries.length === 0) break;
      const decodedBatch = await decodeTableRowsBatchAsync(
        this.rt.txn,
        this.plan.table,
        rawEntries,
        this.plan.outputSlots,
        { maxBatchBytes: budget },
      );
      batchBytes += estBytes;
      for (const decoded of decodedBatch) {
        if (this.plan.residualFilter) {
          const keep = toSqliteBool(await evalExprAsync(this.plan.residualFilter, decoded, this.ctx));
          if (keep !== true) continue;
        }
        rows.push(decoded);
      }
    }
    if (rows.length === 0) return null;
    return fromRows(rows);
  }

  async close(): Promise<void> {
    if (this.iter?.return) await this.iter.return();
    this.iter = null;
  }
}

class IndexScanOperator implements BatchOperator {
  private spanIdx = 0;
  private iter: AsyncIterator<import("../contracts/phase1").KvEntry> | null = null;
  private readonly ctx: EvalContext;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "index_scan" }>,
    private readonly rt: ExecRuntime,
  ) {
    this.ctx = buildEvalContext(rt);
  }

  open(): void {
    this.spanIdx = 0;
    this.iter = null;
  }

  async next(): Promise<Batch | null> {
    const rows: SqlValue[][] = [];
    while (rows.length < DEFAULT_BATCH_SIZE) {
      if (!this.iter) {
        if (this.spanIdx >= this.plan.spans.length) break;
        const { spans, reverse } = this.plan;
        const at = this.spanIdx++;
        const sp = spans[reverse ? spans.length - 1 - at : at]!;
        this.iter = this.rt.txn
          .scanKv(sp, { reverse })
          [Symbol.asyncIterator]();
      }
      const step = await this.iter.next();
      if (step.done) {
        this.iter = null;
        continue;
      }
      const entry = step.value;
      if (!this.plan.exactHeaderMatched && this.plan.index.kind === "local") {
        if (!matchesDataHeader(entry.key, this.plan.table.tableId, this.plan.index.indexId)) {
          continue;
        }
      }
      const decoded = decodeIndexCoveringRow(entry.value, this.plan.index, this.plan.outputMap);
      if (this.plan.residualFilter) {
        const keep = toSqliteBool(await evalExprAsync(this.plan.residualFilter, decoded, this.ctx));
        if (keep !== true) continue;
      }
      rows.push(decoded);
    }
    if (rows.length === 0) return null;
    return fromRows(rows);
  }

  async close(): Promise<void> {
    if (this.iter?.return) await this.iter.return();
    this.iter = null;
  }
}

/**
 * 索引引き 1 回の束で batchGet に渡す行キーの上限。当たり 1 件ごとに点読取の RPC を直列に送らず、
 * 束ねて Region ごとに 1 RPC で読む (DistributedTxnHandle の 1 RPC あたりの上限と揃える)。
 */
export const INDEX_LOOKUP_BATCH_SIZE = 256;
/** 上位 K 件で止まる索引引きが、索引の項目を K より余分に読む行数の下限。 */
const INDEX_LOOKUP_SPARE_ROWS = 4;

/**
 * 索引区間群または unique 厳密点キー列から、対応する本体データ行キー (`d/...`) を走査順に返す共有ストリーム。
 * - unique 点キーが揃っていれば `batchGet` で束ねて読む (取引内点読取キャッシュも効く)。
 * - 未確定書込と交差しない複数/単一区間は `execCoprocessor` (`scanKind: "index_keys"`) で Region ごとに 1 RPC へ束ねる。
 * - 未確定書込と交差する場合 (RYOW) または最適化無効時は `scanKv` へフォールバックする。
 */
async function* streamIndexDataKeys(
  table: TableSchema,
  index: IndexSchema,
  spans: readonly KeySpan[],
  pointKeys: readonly Uint8Array[] | undefined,
  exactHeaderMatched: boolean,
  reverse: boolean,
  rt: ExecRuntime,
  exactLimit?: number,
  pointWindow = INDEX_LOOKUP_BATCH_SIZE,
  /** 途中で止まることの多い走査の、最初のページの行数 (CoprocessorPlanBase.pageRows)。 */
  pageRows?: number,
): AsyncGenerator<Uint8Array> {
  if (exactLimit !== undefined && exactLimit <= 0) return;
  let remaining = exactLimit;

  if (pointKeys && pointKeys.length > 0 && index.kind === "unique") {
    const ordered = reverse ? [...pointKeys].reverse() : pointKeys;
    for (let i = 0; i < ordered.length; i += pointWindow) {
      const entries = await rt.txn.batchGet(ordered.slice(i, i + pointWindow));
      for (const entry of entries) {
        if (entry !== null) {
          yield encodeDataKeyForUniquePayload(table, index, entry);
          if (remaining !== undefined && --remaining <= 0) return;
        }
      }
    }
    return;
  }
  if (spans.length === 0) return;

  if (!rt.optOptions?.disableOptimizations && !rt.txn.hasStagedWritesIn(spans)) {
    const coproPlan: V2CoprocessorPlan = {
      kind: "v2_scan",
      outputTypes: ["blob"],
      scanKind: "index_keys",
      table,
      index,
      exactHeaderMatched,
      outputSlots: [],
      reverse,
      ...(exactLimit !== undefined ? { limit: exactLimit } : pageRows !== undefined ? { pageRows } : {}),
      maxMemoryBytes: rt.maxMemoryBytes,
      params: rt.params,
      nowMs: rt.nowMs,
    };
    for await (const batch of rt.txn.execCoprocessor(spans, () => coproPlan)) {
      const col = batch.columns[0];
      if (!col) continue;
      const sel = batch.selection;
      for (let r = 0; r < batch.rowCount; r++) {
        const v = getColumnValue(col, sel ? sel[r]! : r);
        if (v && v.tag === "blob") {
          yield v.value;
          if (remaining !== undefined && --remaining <= 0) return;
        }
      }
    }
    return;
  }

  for (let i = 0; i < spans.length; i++) {
    const sp = reverse ? spans[spans.length - 1 - i]! : spans[i]!;
    const scanOpts =
      remaining !== undefined && exactHeaderMatched ? { reverse, limit: remaining } : { reverse, ...(pageRows !== undefined ? { pageRows } : {}) };
    for await (const entry of rt.txn.scanKv(sp, scanOpts)) {
      if (!exactHeaderMatched && index.kind === "local") {
        if (!matchesDataHeader(entry.key, table.tableId, index.indexId)) continue;
      }
      yield buildDataRowKeyFromIndexEntry(entry, table, index);
      if (remaining !== undefined && --remaining <= 0) return;
    }
  }
}

class IndexLookupOperator implements BatchOperator {
  private keyIter: AsyncGenerator<Uint8Array> | null = null;
  private pendingPairs: { readonly key: Uint8Array; readonly value: Uint8Array; readonly estBytes: number }[] = [];
  private readonly ctx: EvalContext;
  /** これまでに本体を読んだ回数。上位 K 件のヒントで束を小さく始めたとき、束を広げるのに使う。 */
  private pulls = 0;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "index_lookup" }>,
    private readonly rt: ExecRuntime,
  ) {
    this.ctx = buildEvalContext(rt);
  }

  async open(): Promise<void> {
    if (this.keyIter) await this.keyIter.return(undefined);
    this.keyIter = null;
    this.pendingPairs = [];
    this.pulls = 0;
  }

  /** 索引を走査順に進め、当たった行キーを最大 max 件集める。空なら索引の終わり。 */
  private async pullDataKeys(max: number): Promise<Uint8Array[]> {
    if (!this.keyIter) {
      this.keyIter = streamIndexDataKeys(
        this.plan.table,
        this.plan.index,
        this.plan.spans,
        this.plan.pointKeys,
        this.plan.exactHeaderMatched,
        this.plan.reverse,
        this.rt,
        this.plan.exactLimit,
        INDEX_LOOKUP_BATCH_SIZE,
        // 上位 K 件で止まる走査は、索引の項目を先読みしない。残余の条件で数行落ちても 1 ページで済むように少し多く取り、
        // 足りなければ続きのページを 4 倍ずつ大きくするので、読む行は K に比例する。
        this.plan.topKHint !== undefined ? this.plan.topKHint + (this.plan.topKHint >> 2) + INDEX_LOOKUP_SPARE_ROWS : undefined,
      );
    }
    const keys: Uint8Array[] = [];
    while (keys.length < max) {
      const step = await this.keyIter.next();
      if (step.done) break;
      keys.push(step.value);
    }
    return keys;
  }

  async next(): Promise<Batch | null> {
    const budget = toastHydrationBudget(this.rt.maxMemoryBytes);
    const rows: SqlValue[][] = [];
    let emittedBytes = 0;
    const hintBatchCap =
      this.plan.exactLimit ??
      (this.plan.topKHint !== undefined
        ? Math.max(1, this.plan.topKHint + 1)
        : INDEX_LOOKUP_BATCH_SIZE);
    // 上位 K 件のヒントがあれば、K 行そろったところで一度返す (上の TopN が、足りるかどうかを決める)。
    const batchTarget = Math.min(DEFAULT_BATCH_SIZE, this.plan.exactLimit ?? Math.max(1, this.plan.topKHint ?? INDEX_LOOKUP_BATCH_SIZE));
    while (rows.length < batchTarget && (rows.length === 0 || emittedBytes < budget)) {
      if (this.pendingPairs.length === 0) {
        // 本体行の batchGet 自体は Region 側 1 MiB 応答上限と TOAST ポインタ (29B) で小さく収まるため、
        // 小行 256 件 (または上位 TopN の有界ヒント幅) を 1 RPC でまとめ読みしつつ、水和束 (sub) だけを budget 以下に切る。
        // 残余の条件が行を落とすと、ヒントの件数ちょうどでは足りず、足りない分を 1 件ずつ読み足す往復が続く。
        // 読むたびに束を倍にして、往復の数を、読む行の数の対数に抑える (読み過ぎは高々 2 倍)。
        const pullLimit =
          this.plan.exactLimit !== undefined || this.plan.topKHint === undefined
            ? Math.min(INDEX_LOOKUP_BATCH_SIZE, hintBatchCap, batchTarget - rows.length)
            : Math.min(INDEX_LOOKUP_BATCH_SIZE, hintBatchCap * 2 ** Math.min(this.pulls, 8));
        this.pulls++;
        const dataKeys = await this.pullDataKeys(pullLimit);
        if (dataKeys.length === 0) break;
        const rawRows = await this.rt.txn.batchGet(dataKeys);
        for (let i = 0; i < rawRows.length; i++) {
          const rawRow = rawRows[i];
          if (!rawRow) continue;
          const estBytes = estimateHydratedRowBytes(this.plan.table, decodeRawRow(rawRow), rawRow.byteLength, this.plan.outputSlots);
          this.pendingPairs.push({ key: dataKeys[i]!, value: rawRow, estBytes });
        }
        if (this.pendingPairs.length === 0) continue;
      }
      // 1 回の水和束が budget を超えない範囲だけ切り出し、LIMIT 早期打切り時の過剰水和を防ぐ。
      let take = 0;
      let chunkBytes = 0;
      while (take < this.pendingPairs.length) {
        const b = this.pendingPairs[take]!.estBytes;
        if (take > 0 && chunkBytes + b > budget) break;
        chunkBytes += b;
        take++;
      }
      const sub = this.pendingPairs.splice(0, take);
      const decodedBatch = await decodeTableRowsBatchAsync(
        this.rt.txn,
        this.plan.table,
        sub,
        this.plan.outputSlots,
        { maxBatchBytes: budget },
      );
      emittedBytes += chunkBytes;
      for (const decoded of decodedBatch) {
        if (this.plan.residualFilter) {
          const keep = toSqliteBool(await evalExprAsync(this.plan.residualFilter, decoded, this.ctx));
          if (keep !== true) continue;
        }
        rows.push(decoded);
      }
    }
    if (rows.length === 0) return null;
    return fromRows(rows);
  }

  async close(): Promise<void> {
    if (this.keyIter) await this.keyIter.return(undefined);
    this.keyIter = null;
    this.pendingPairs = [];
  }
}

/** Coprocessor 押し下げをバイパスして Worker 側 `fallbackPlan` へ切替えるべきか (RYOW / mid-slot16 分割)。 */
function shouldBypassCoprocessor(
  plan: Extract<PhysicalPlan, { kind: "coprocessor_scan" }>,
  txn: TxnHandle,
): boolean {
  const midSlotSplit =
    plan.coprocessorPlan.scanKind === "table" &&
    txn.hasMidSlotBoundary?.(plan.coprocessorPlan.table.tableId) === true;
  return midSlotSplit || txn.hasStagedWritesIn(plan.spans);
}

class CoprocessorScanOperator implements BatchOperator {
  private iter: AsyncIterator<Batch> | null = null;
  private fallbackOp: BatchOperator | null = null;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "coprocessor_scan" }>,
    private readonly rt: ExecRuntime,
  ) {}

  async open(): Promise<void> {
    if (shouldBypassCoprocessor(this.plan, this.rt.txn)) {
      this.fallbackOp = buildOperator(this.plan.fallbackPlan, this.rt);
      await this.fallbackOp.open();
      return;
    }
    const coproPlan = {
      ...this.plan.coprocessorPlan,
      params: this.rt.params,
      nowMs: this.rt.nowMs,
      maxMemoryBytes: this.rt.maxMemoryBytes ?? this.plan.coprocessorPlan.maxMemoryBytes,
    };
    this.iter = this.rt.txn
      .execCoprocessor(this.plan.spans, () => coproPlan)
      [Symbol.asyncIterator]();
  }

  async next(): Promise<Batch | null> {
    if (this.fallbackOp) {
      return this.fallbackOp.next();
    }
    if (!this.iter) return null;
    for (;;) {
      const step = await this.iter.next();
      if (step.done) return null;
      if (step.value.rowCount > 0) return step.value;
    }
  }

  async close(): Promise<void> {
    if (this.fallbackOp) {
      await this.fallbackOp.close();
      this.fallbackOp = null;
    }
    if (this.iter?.return) await this.iter.return();
    this.iter = null;
  }
}

class FilterOperator implements BatchOperator {
  private readonly ctx: EvalContext;
  private readonly hasSub: boolean;

  constructor(
    private readonly child: BatchOperator,
    private readonly predicate: BoundExpr,
    rt: ExecRuntime,
  ) {
    this.ctx = buildEvalContext(rt);
    this.hasSub = exprContainsSubquery(predicate);
  }

  async open(): Promise<void> {
    await this.child.open();
  }

  async next(): Promise<Batch | null> {
    for (;;) {
      const batch = await this.child.next();
      if (!batch) return null;
      if (batch.rowCount === 0) continue;
      if (!this.hasSub) {
        const filtered = filterBatchSync(batch, this.predicate, this.ctx);
        if (filtered.rowCount > 0) return filtered;
        continue;
      }
      const passed: number[] = [];
      const scratch: SqlValue[] = new Array(batch.columns.length);
      for (let r = 0; r < batch.rowCount; r++) {
        readRowInto(batch, r, scratch);
        const v = await evalExprAsync(this.predicate, scratch, this.ctx);
        if (toSqliteBool(v) === true) passed.push(r);
      }
      if (passed.length > 0) {
        return withSelection(batch, new Uint32Array(passed));
      }
    }
  }

  async close(): Promise<void> {
    await this.child.close();
  }
}

class ProjectOperator implements BatchOperator {
  private readonly ctx: EvalContext;
  private readonly hasSub: boolean;

  constructor(
    private readonly child: BatchOperator,
    private readonly exprs: readonly BoundExpr[],
    rt: ExecRuntime,
  ) {
    this.ctx = buildEvalContext(rt);
    this.hasSub = exprs.some(exprContainsSubquery);
  }

  async open(): Promise<void> {
    await this.child.open();
  }

  async next(): Promise<Batch | null> {
    const batch = await this.child.next();
    if (!batch) return null;
    if (!this.hasSub) {
      return projectBatchSync(batch, this.exprs, this.ctx);
    }
    const rows: SqlValue[][] = new Array(batch.rowCount);
    const scratch: SqlValue[] = new Array(batch.columns.length);
    for (let r = 0; r < batch.rowCount; r++) {
      readRowInto(batch, r, scratch);
      const outRow: SqlValue[] = new Array(this.exprs.length);
      for (let c = 0; c < this.exprs.length; c++) {
        outRow[c] = await evalExprAsync(this.exprs[c]!, scratch, this.ctx);
      }
      rows[r] = outRow;
    }
    return fromRows(rows);
  }

  async close(): Promise<void> {
    await this.child.close();
  }
}

/** HashJoin キーの SQLite 親和性正規化 (左右両側に同じ比較親和性 `comparisonAffinity` を適用)。 */
function coerceHashJoinSide(
  val: SqlValue,
  myAff: Affinity | null,
  otherAff: Affinity | null,
): SqlValue {
  return applyComparisonAffinity(val, comparisonAffinity(myAff, otherAff));
}

/** 左右の結合鍵 (先頭 n 個) が SQLite の `=` と親和性・照合規則で一致するか判定する (HashJoin / IndexLookupJoin 共有)。 */
function joinKeysEqual(
  lKeys: readonly SqlValue[],
  rKeys: readonly SqlValue[],
  affinities: readonly { readonly left: Affinity | null; readonly right: Affinity | null }[],
  collations: readonly Collation[],
  n: number,
): boolean {
  for (let i = 0; i < n; i++) {
    const lv = lKeys[i] ?? null;
    const rv = rKeys[i] ?? null;
    if (lv === null || rv === null) return false;
    const aff = affinities[i]!;
    if (compareWithAffinity(lv, rv, aff.left, aff.right, collations[i]!) !== 0) return false;
  }
  return true;
}

/**
 * IndexLookupJoin の読取窓。1 往復で読む行数を 16 から 8 倍ずつ 1,024 まで広げる。
 * 往復の数は、読む行数に比例させず、はじめは対数で、その後も 1,024 行に 1 回に抑える (batchGet は窓の中を Region ごとに
 * 256 件ずつ、最大 MAX_REGION_CONCURRENCY 本で並べて送る)。小さく始めるのは、LIMIT で早く止まる文に読み過ぎをさせず、
 * 行の大きさを知らないまま大きな行を束ねないためである。
 */
const ILJ_WINDOW_START = 16;
const ILJ_WINDOW_GROWTH = 8;
const ILJ_WINDOW_MAX = MAX_REGION_CONCURRENCY * INDEX_LOOKUP_BATCH_SIZE;

/**
 * IndexLookupJoin が内側をこの回数だけ往復しても入力が続くとき、`plan.rightFallback` を有界メモリ内で
 * ハッシュ表化するプローブを試み、収まれば残余の外側行をメモリ内 HashJoin へ切り替えて内側の反復 RPC を止める。
 * 外側の行数ではなく往復で決めるのは、1 対多の結合では外側が小さくても内側の読取が続くためである。
 * 右表が予算を超える場合はプローブを即座に破棄し、そのままストリーミング ILJ を継続する (Audit 1 P2-2)。
 */
const ILJ_HASH_FALLBACK_INNER_TRIPS = 8;
const ILJ_HASH_FALLBACK_MAX_BUILD_BYTES = 8 * 1024 * 1024;

/** IndexLookupJoin: 外側 (左) を小バッチで読み、右側 PK/索引へ束ねて引き当て、右表全件をメモリに載せない。 */
class IndexLookupJoinOperator implements BatchOperator {
  private readonly leftOp: BatchOperator;
  private readonly ctx: EvalContext;
  private readonly maxBytes: number;
  private readonly rightFilterHasSub: boolean;
  private stream: AsyncGenerator<Batch> | null = null;
  /** 次の 1 往復で読む本体行の上限 (ILJ_WINDOW_*)。観測した行の大きさでさらに絞る。 */
  private window: number;
  /** 上の演算子が出力を必ず最後まで読むか (buildOperator の drained)。 */
  private readonly drained: boolean;
  /** これまでに読んだ本体行の、水和込みの平均の大きさ。 */
  private avgRowBytes = 0;
  private rowsSeen = 0;
  private innerTrips = 0;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "index_lookup_join" }>,
    private readonly rt: ExecRuntime,
    drained: boolean,
  ) {
    // 外側順を保つ結合の上には、早く止まる TopN がいる。
    this.drained = drained && plan.preserveOuterOrder !== true;
    this.window = this.initialWindow();
    this.leftOp = buildOperator(plan.left, rt, this.drained);
    this.ctx = buildEvalContext(rt);
    this.maxBytes = rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
    this.rightFilterHasSub =
      plan.rightResidualFilter !== undefined && exprContainsSubquery(plan.rightResidualFilter);
  }

  async open(): Promise<void> {
    if (this.stream) await this.stream.return(undefined);
    this.stream = null;
    this.window = this.initialWindow();
    this.avgRowBytes = this.rowsSeen = this.innerTrips = 0;
    await this.leftOp.open();
  }

  /** 最後まで読むと決まっている結合は、小さく始めても往復が増えるだけなので、はじめから最大の窓で読む。 */
  private initialWindow(): number {
    return this.drained ? ILJ_WINDOW_MAX : ILJ_WINDOW_START;
  }

  /**
   * 上へ渡す行の束の大きさ。早く止まりうる文では、直前に読んだ窓 (読むたびに広がるので、今の窓の 1 段前) の大きさで渡す。
   * 1,024 行たまるまで待つと、1 行で足りる EXISTS や LIMIT のために、当たった行を 1,024 行まで読み進めてしまう。
   */
  private flushRows(): number {
    return this.window >= ILJ_WINDOW_MAX ? DEFAULT_BATCH_SIZE : Math.max(1, Math.floor(this.window / ILJ_WINDOW_GROWTH));
  }

  /** 次に束ねる本体行の数。大きさを知る前は窓の初期値、知った後は 1 往復分が水和の予算に収まる数を超えない。 */
  private dataWindow(budget: number): number {
    if (this.rowsSeen === 0) return ILJ_WINDOW_START;
    return Math.max(1, Math.min(this.window, Math.floor(budget / this.avgRowBytes)));
  }

  private async passesRightFilter(row: SqlValue[]): Promise<boolean> {
    const f = this.plan.rightResidualFilter;
    if (!f) return true;
    const v = this.rightFilterHasSub ? await evalExprAsync(f, row, this.ctx) : evalExprSync(f, row, this.ctx);
    return toSqliteBool(v) === true;
  }

  private async *fetchDataRowsInChunks(keys: AsyncIterable<Uint8Array> | readonly Uint8Array[]): AsyncGenerator<SqlValue[]> {
    const { table, outputSlots } = this.plan.target;
    const budget = toastHydrationBudget(this.maxBytes);
    const pending: Uint8Array[] = [];
    const flush = async function* (self: IndexLookupJoinOperator): AsyncGenerator<SqlValue[]> {
      if (pending.length === 0) return;
      const batchKeys = pending.splice(0, pending.length);
      const rawRows = await self.rt.txn.batchGet(batchKeys);
      self.innerTrips++;
      self.window = Math.min(ILJ_WINDOW_MAX, self.window * ILJ_WINDOW_GROWTH);
      const pairs: { readonly key: Uint8Array; readonly value: Uint8Array; readonly estBytes: number }[] = [];
      for (let i = 0; i < rawRows.length; i++) {
        const raw = rawRows[i];
        if (!raw) continue;
        const estBytes = estimateHydratedRowBytes(table, decodeRawRow(raw), raw.byteLength, outputSlots);
        self.avgRowBytes += (estBytes - self.avgRowBytes) / ++self.rowsSeen;
        pairs.push({ key: batchKeys[i]!, value: raw, estBytes });
      }
      // TOAST ポインタを持つ初回チャンクでも 1 回の水和束が budget 以下になるよう小分けに yield し、LIMIT 打切りを効かせる。
      let at = 0;
      while (at < pairs.length) {
        let end = at;
        let sum = 0;
        while (end < pairs.length) {
          const b = pairs[end]!.estBytes;
          if (end > at && sum + b > budget) break;
          sum += b;
          end++;
        }
        const decodedBatch = await decodeTableRowsBatchAsync(self.rt.txn, table, pairs.slice(at, end), outputSlots, {
          maxBatchBytes: budget,
        });
        for (const decoded of decodedBatch) {
          if (await self.passesRightFilter(decoded)) yield decoded;
        }
        at = end;
      }
    };
    const isSync = Array.isArray(keys);
    if (isSync) {
      let i = 0;
      while (i < keys.length) {
        const size = this.dataWindow(budget);
        for (let k = 0; k < size && i < keys.length; k++) pending.push(keys[i++]!);
        yield* flush(this);
      }
      return;
    }
    for await (const key of keys as AsyncIterable<Uint8Array>) {
      pending.push(key);
      if (pending.length >= this.dataWindow(budget)) {
        yield* flush(this);
      }
    }
    yield* flush(this);
  }

  private async *streamRightRows(
    pointKeys: readonly Uint8Array[],
    spans: readonly KeySpan[],
  ): AsyncGenerator<SqlValue[]> {
    const target: JoinLookupTarget = this.plan.target;
    const { table, index, isExactPoint, coveringMap, outputSlots, schema } = target;
    if (isExactPoint) {
      const deduped = dedupeSortedKeys(pointKeys);
      if (deduped.length === 0) return;
      if (!index) {
        yield* this.fetchDataRowsInChunks(deduped);
        return;
      }
      if (coveringMap) {
        for (let i = 0; i < deduped.length; i += ILJ_WINDOW_MAX) {
          const raw = await this.rt.txn.batchGet(deduped.slice(i, i + ILJ_WINDOW_MAX));
          this.innerTrips++;
          for (const entry of raw) {
            if (!entry) continue;
            const decoded = decodeIndexCoveringRow(entry, index, coveringMap);
            if (await this.passesRightFilter(decoded)) yield decoded;
          }
        }
        return;
      }
      yield* this.fetchDataRowsInChunks(streamIndexDataKeys(table, index, [], deduped, true, false, this.rt, undefined, ILJ_WINDOW_MAX));
      return;
    }

    const norm = normalizeSpans(spans);
    if (norm.length === 0) return;
    this.innerTrips++;

    if (!index || coveringMap) {
      const midSlotSplit = !index && this.rt.txn.hasMidSlotBoundary?.(table.tableId) === true;
      if (!midSlotSplit && !this.rt.optOptions?.disableOptimizations && !this.rt.txn.hasStagedWritesIn(norm)) {
        const rf = this.plan.rightResidualFilter;
        const pushFilter = rf !== undefined && canEvalOnRegion(rf);
        const coproPlan: V2CoprocessorPlan = index
          ? {
              kind: "v2_scan",
              outputTypes: schema.map(() => "mixed"),
              scanKind: "index_covering",
              table,
              index,
              exactHeaderMatched: true,
              outputSlots: [],
              indexOutputMap: coveringMap,
              ...(pushFilter ? { filter: rf } : {}),
              maxMemoryBytes: this.maxBytes,
              params: this.rt.params,
              nowMs: this.rt.nowMs,
            }
          : {
              kind: "v2_scan",
              outputTypes: schema.map(() => "mixed"),
              scanKind: "table",
              table,
              exactHeaderMatched: true,
              outputSlots,
              ...(pushFilter ? { filter: rf } : {}),
              maxMemoryBytes: this.maxBytes,
              params: this.rt.params,
              nowMs: this.rt.nowMs,
            };
        for await (const batch of this.rt.txn.execCoprocessor(norm, () => coproPlan)) {
          for (const row of toRows(batch)) {
            if (pushFilter || (await this.passesRightFilter(row))) yield row;
          }
        }
        return;
      }
      const scanBudget = toastHydrationBudget(this.maxBytes);
      for (const sp of norm) {
        const pendingEntries: KvEntry[] = [];
        let pendingBytes = 0;
        for await (const entry of this.rt.txn.scanKv(sp)) {
          if (index) {
            const decoded = decodeIndexCoveringRow(entry.value, index, coveringMap!);
            if (await this.passesRightFilter(decoded)) yield decoded;
          } else {
            pendingBytes += estimateHydratedRowBytes(table, decodeRawRow(entry.value), entry.value.byteLength, outputSlots);
            pendingEntries.push(entry);
            if (pendingEntries.length >= DEFAULT_BATCH_SIZE || pendingBytes >= scanBudget) {
              const batch = await decodeTableRowsBatchAsync(this.rt.txn, table, pendingEntries.splice(0), outputSlots, {
                maxBatchBytes: scanBudget,
              });
              pendingBytes = 0;
              for (const decoded of batch) if (await this.passesRightFilter(decoded)) yield decoded;
            }
          }
        }
        if (pendingEntries.length > 0) {
          const batch = await decodeTableRowsBatchAsync(this.rt.txn, table, pendingEntries, outputSlots, {
            maxBatchBytes: scanBudget,
          });
          for (const decoded of batch) if (await this.passesRightFilter(decoded)) yield decoded;
        }
      }
      return;
    }

    yield* this.fetchDataRowsInChunks(streamIndexDataKeys(table, index, norm, undefined, true, false, this.rt));
  }

  private async *run(): AsyncGenerator<Batch> {
    const { leftKeys, rightKeys, keyCollations, keyAffinities, joinType, target, residualCondition } = this.plan;
    const preserveOuterOrder = this.plan.preserveOuterOrder === true;
    // 準結合は、一致した左の行 (SEMI) か、一致しなかった左の行 (ANTI) だけを 1 回ずつ出す。
    const semi = joinType === "SEMI" || joinType === "ANTI";
    const kLen = leftKeys.length;
    const rightWidth = target.schema.length;
    const nullRight: SqlValue[] = Array.from({ length: rightWidth }, () => null);
    const keySpecs = target.index ? target.index.keyColumns : target.table.pkColumns;
    const dirs = target.keySources.map((_, i) => keySpecs[i]!.dir);
    const colls = target.keySources.map((_, i) => keySpecs[i]!.collation);
    const flushBytes = Math.max(64 * 1024, Math.floor(toastHydrationBudget(this.maxBytes) / 2));
    const outerByteBudget = Math.max(64 * 1024, Math.floor(this.maxBytes / 4));

    let leftBuf: SqlValue[][] = [];
    let leftPos = 0;
    let leftDone = false;
    let targetOuterRows = this.initialWindow();
    let fallbackHash: Map<string, { readonly row: SqlValue[]; readonly rawKeys: SqlValue[] }[]> | null = null;
    let fallbackAborted = false;

    const tryBuildRightFallback = async (): Promise<
      Map<string, { readonly row: SqlValue[]; readonly rawKeys: SqlValue[] }[]> | null
    > => {
      const buildBudget = Math.max(
        64 * 1024,
        Math.min(Math.floor(this.maxBytes / 2), ILJ_HASH_FALLBACK_MAX_BUILD_BYTES),
      );
      const rightOp = buildOperator(this.plan.rightFallback, this.rt, true);
      const table = new Map<string, { readonly row: SqlValue[]; readonly rawKeys: SqlValue[] }[]>();
      let buildBytes = 0;
      await rightOp.open();
      try {
        for (;;) {
          const batch = await rightOp.next();
          if (!batch) break;
          for (const rRow of toRows(batch)) {
            const rawRKeys: SqlValue[] = new Array(kLen);
            const normRKeys: SqlValue[] = new Array(kLen);
            let hasNull = false;
            for (let k = 0; k < kLen; k++) {
              const v = evalExprSync(rightKeys[k]!, rRow, this.ctx);
              rawRKeys[k] = v;
              if (v === null || (v.tag === "real" && Number.isNaN(v.value))) {
                hasNull = true;
                break;
              }
              const aff = keyAffinities[k]!;
              const norm = coerceHashJoinSide(v, aff.right, aff.left);
              if (norm === null || (norm.tag === "real" && Number.isNaN(norm.value))) {
                hasNull = true;
                break;
              }
              normRKeys[k] = norm;
            }
            if (hasNull) continue;
            buildBytes += estimateRowBytes(rRow) + 64;
            if (buildBytes > buildBudget) return null;
            const hKey = tupleHashKey(normRKeys, keyCollations);
            let bucket = table.get(hKey);
            if (!bucket) {
              bucket = [];
              table.set(hKey, bucket);
            }
            bucket.push({ row: rRow, rawKeys: rawRKeys });
          }
        }
        return table;
      } catch (e) {
        if (e instanceof ResourceLimitError) return null;
        throw e;
      } finally {
        await rightOp.close();
      }
    };

    const pullOuterBatch = async (): Promise<SqlValue[][]> => {
      const batch: SqlValue[][] = [];
      let bytes = 0;
      while (batch.length < targetOuterRows) {
        while (leftPos >= leftBuf.length) {
          // 外側順保持モード (presorted TopN 配下) では下流の小チャンク以上を先読みしない。
          if (leftDone || (preserveOuterOrder && batch.length > 0)) return batch;
          const next = await this.leftOp.next();
          if (!next) {
            leftDone = true;
            return batch;
          }
          if (next.rowCount === 0) continue;
          leftBuf = toRows(next);
          leftPos = 0;
        }
        const row = leftBuf[leftPos]!;
        const rb = estimateRowBytes(row);
        if (batch.length > 0 && bytes + rb > outerByteBudget) break;
        leftPos++;
        batch.push(row);
        bytes += rb;
      }
      targetOuterRows = Math.min(ILJ_WINDOW_MAX, targetOuterRows * ILJ_WINDOW_GROWTH);
      return batch;
    };

    const outBuf: SqlValue[][] = [];
    let outBytes = 0;
    const emit = (row: SqlValue[]) => {
      outBuf.push(row);
      outBytes += estimateRowBytes(row);
    };

    for (;;) {
      const outerRows = await pullOuterBatch();
      if (outerRows.length === 0) break;

      if (!fallbackHash && !fallbackAborted && this.innerTrips >= ILJ_HASH_FALLBACK_INNER_TRIPS) {
        const built = await tryBuildRightFallback();
        if (built) fallbackHash = built;
        else fallbackAborted = true;
      }

      if (fallbackHash) {
        for (let i = 0; i < outerRows.length; i++) {
          const lRow = outerRows[i]!;
          const rawLKeys: SqlValue[] = new Array(kLen);
          const normLKeys: SqlValue[] = new Array(kLen);
          let hasNull = false;
          for (let k = 0; k < kLen; k++) {
            const v = evalExprSync(leftKeys[k]!, lRow, this.ctx);
            rawLKeys[k] = v;
            if (v === null || (v.tag === "real" && Number.isNaN(v.value))) {
              hasNull = true;
              break;
            }
            const aff = keyAffinities[k]!;
            const norm = coerceHashJoinSide(v, aff.left, aff.right);
            if (norm === null || (norm.tag === "real" && Number.isNaN(norm.value))) {
              hasNull = true;
              break;
            }
            normLKeys[k] = norm;
          }
          let rowMatched = false;
          if (!hasNull) {
            const rBucket = fallbackHash.get(tupleHashKey(normLKeys, keyCollations));
            if (rBucket) {
              for (const rEntry of rBucket) {
                if (!joinKeysEqual(rawLKeys, rEntry.rawKeys, keyAffinities, keyCollations, kLen)) continue;
                const combined = [...lRow, ...rEntry.row];
                if (residualCondition) {
                  const ok = toSqliteBool(await evalExprAsync(residualCondition, combined, this.ctx));
                  if (ok !== true) continue;
                }
                rowMatched = true;
                if (semi) break;
                emit(combined);
                if (!preserveOuterOrder && (outBuf.length >= this.flushRows() || outBytes >= flushBytes)) {
                  yield fromRows(outBuf.splice(0, outBuf.length));
                  outBytes = 0;
                }
              }
            }
          }
          if (semi ? rowMatched === (joinType === "SEMI") : !rowMatched && joinType === "LEFT") {
            emit(semi ? lRow : [...lRow, ...nullRight]);
            if (!preserveOuterOrder && (outBuf.length >= this.flushRows() || outBytes >= flushBytes)) {
              yield fromRows(outBuf.splice(0, outBuf.length));
              outBytes = 0;
            }
          }
        }
        if (preserveOuterOrder && outBuf.length > 0) {
          yield fromRows(outBuf.splice(0, outBuf.length));
          outBytes = 0;
        }
        continue;
      }

      // 現在の外側小バッチだけをハッシュ表化し、重複する探索キーをまとめて 1 回だけ引く。
      const outerBuckets = new Map<string, { idx: number; row: SqlValue[]; rawKeys: SqlValue[] }[]>();
      const matched = joinType === "LEFT" || semi ? new Uint8Array(outerRows.length) : null;
      /** 準結合で、まだ一致を見つけていない左の行の数。0 になれば右の残りは読まない。 */
      let undecided = 0;
      const pointKeys: Uint8Array[] = [];
      const spans: KeySpan[] = [];

      for (let i = 0; i < outerRows.length; i++) {
        const lRow = outerRows[i]!;
        const rawLKeys: SqlValue[] = new Array(kLen);
        const normLKeys: SqlValue[] = new Array(kLen);
        let hasNull = false;
        for (let k = 0; k < kLen; k++) {
          const v = evalExprSync(leftKeys[k]!, lRow, this.ctx);
          rawLKeys[k] = v;
          if (v === null || (v.tag === "real" && Number.isNaN(v.value))) {
            hasNull = true;
            break;
          }
          const aff = keyAffinities[k]!;
          const norm = coerceHashJoinSide(v, aff.left, aff.right);
          if (norm === null || (norm.tag === "real" && Number.isNaN(norm.value))) {
            hasNull = true;
            break;
          }
          normLKeys[k] = norm;
        }
        if (hasNull) continue;

        const hKey = tupleHashKey(normLKeys, keyCollations);
        let bucket = outerBuckets.get(hKey);
        if (!bucket) {
          bucket = [];
          outerBuckets.set(hKey, bucket);
        }
        bucket.push({ idx: i, row: lRow, rawKeys: rawLKeys });
        undecided++;

        const probeVals: SqlValue[] = target.keySources.map((src) =>
          src.kind === "const" ? src.value : normLKeys[src.joinKeyIdx]!,
        );
        if (target.isExactPoint) {
          if (!target.index) {
            pointKeys.push(
              encodeDataRowKey(target.table.tableId, slot16Of(probeVals[0]!, colls[0]!), probeVals, dirs, colls),
            );
          } else {
            pointKeys.push(
              encodeUniqueIndexKey(target.table.tableId, target.index.indexId, probeVals, [], dirs, [], colls),
            );
          }
        } else {
          const hdr = !target.index
            ? encodeDataSlotPrefix(target.table.tableId, slot16Of(probeVals[0]!, colls[0]!), 0)
            : target.index.kind === "local"
              ? encodeLocalIndexPrefix(
                  target.table.tableId,
                  slot16Of(probeVals[0]!, colls[0]!),
                  target.index.indexId,
                )
              : target.index.kind === "unique"
                ? encodeUniqueIndexPrefix(target.table.tableId, target.index.indexId)
                : encodeGlobalIndexPrefix(target.table.tableId, target.index.indexId);
          const prefix = concatBytes([hdr, encodeKeyTuple(probeVals, dirs, colls)]);
          const endKey = prefixEnd(prefix);
          if (endKey) spans.push({ startKey: prefix, endKey });
        }
      }

      const orderedOut: (SqlValue[][] | null)[] | null = preserveOuterOrder && !semi
        ? new Array<SqlValue[][] | null>(outerRows.length).fill(null)
        : null;

      if (outerBuckets.size > 0) {
        for await (const rRow of this.streamRightRows(pointKeys, spans)) {
          const rawRKeys: SqlValue[] = new Array(kLen);
          const normRKeys: SqlValue[] = new Array(kLen);
          let hasNull = false;
          for (let k = 0; k < kLen; k++) {
            const v = evalExprSync(rightKeys[k]!, rRow, this.ctx);
            rawRKeys[k] = v;
            if (v === null || (v.tag === "real" && Number.isNaN(v.value))) {
              hasNull = true;
              break;
            }
            const aff = keyAffinities[k]!;
            normRKeys[k] = coerceHashJoinSide(v, aff.right, aff.left);
          }
          if (hasNull) continue;
          const bucket = outerBuckets.get(tupleHashKey(normRKeys, keyCollations));
          if (!bucket) continue;
          for (const outer of bucket) {
            if (semi && matched![outer.idx] === 1) continue;
            if (!joinKeysEqual(outer.rawKeys, rawRKeys, keyAffinities, keyCollations, kLen)) continue;
            const combined = [...outer.row, ...rRow];
            if (residualCondition) {
              const ok = toSqliteBool(await evalExprAsync(residualCondition, combined, this.ctx));
              if (ok !== true) continue;
            }
            if (matched) matched[outer.idx] = 1;
            if (semi) {
              undecided--;
              continue;
            }
            if (orderedOut) {
              let slot = orderedOut[outer.idx];
              if (!slot) {
                slot = [];
                orderedOut[outer.idx] = slot;
              }
              slot.push(combined);
            } else {
              emit(combined);
              if (outBuf.length >= this.flushRows() || outBytes >= flushBytes) {
                yield fromRows(outBuf.splice(0, outBuf.length));
                outBytes = 0;
              }
            }
          }
          if (semi && undecided === 0) break;
        }
      }

      if (orderedOut) {
        for (let i = 0; i < outerRows.length; i++) {
          const hits = orderedOut[i];
          if (hits && hits.length > 0) {
            for (const row of hits) emit(row);
          } else if (joinType === "LEFT") {
            emit([...outerRows[i]!, ...nullRight]);
          }
        }
        // 外側順保持時は小バッチ単位で即 yield し、上位 TopN が次チャンクを引く前に打ち切れるようにする。
        if (outBuf.length > 0) {
          yield fromRows(outBuf.splice(0, outBuf.length));
          outBytes = 0;
        }
      } else if (matched) {
        const wanted = joinType === "SEMI" ? 1 : 0;
        for (let i = 0; i < outerRows.length; i++) {
          if (matched[i] === wanted) {
            emit(semi ? outerRows[i]! : [...outerRows[i]!, ...nullRight]);
            if (outBuf.length >= this.flushRows() || outBytes >= flushBytes) {
              yield fromRows(outBuf.splice(0, outBuf.length));
              outBytes = 0;
            }
          }
        }
        if (preserveOuterOrder && outBuf.length > 0) {
          yield fromRows(outBuf.splice(0, outBuf.length));
          outBytes = 0;
        }
      }
    }

    if (outBuf.length > 0) {
      yield fromRows(outBuf.splice(0, outBuf.length));
    }
  }

  async next(): Promise<Batch | null> {
    if (!this.stream) this.stream = this.run();
    const step = await this.stream.next();
    return step.done ? null : step.value;
  }

  async close(): Promise<void> {
    if (this.stream) await this.stream.return(undefined);
    this.stream = null;
    await this.leftOp.close();
  }
}

/** 右 (build) 側の 1 行。`inNull` は ANTI_NULL_AWARE で IN 値が NULL の行。 */
interface HashBuildEntry {
  readonly row: SqlValue[] | null;
  readonly keys: SqlValue[];
  readonly inNull: boolean;
}

/** 右の行から作ったハッシュ表。 */
class HashBuild {
  readonly hashTable = new Map<string, HashBuildEntry[]>();
  /** ANTI_NULL_AWARE: 相関の鍵だけで引く表 (IN 値が NULL の行も含む)。 */
  readonly corrTable = new Map<string, HashBuildEntry[]>();
  /** FULL: 鍵が NULL で表に入らない行も含む、右の全部の行。 */
  readonly all: HashBuildEntry[] = [];
}

class HashJoinOperator implements BatchOperator {
  private build = new HashBuild();
  private built = false;
  /** 再帰の腕の中で使い回す表の置き場所 (`buildOnce`)。 */
  private readonly shared: Map<PhysicalPlan, unknown> | undefined;
  private outBuf: SqlValue[][] = [];
  private outCursor = 0;
  private leftOp: BatchOperator;
  private rightOp: BatchOperator;
  private readonly ctx: EvalContext;
  private readonly maxBytes: number;
  private readonly semi: boolean;
  /** FULL: 左のどれかの行と一致した右の行。左を読み切ったら、残りを左を NULL にして出す。 */
  private readonly matchedRight = new Set<HashBuildEntry>();
  private rightEmitted = false;
  /** lazyBuild で先に読んだ左の 1 バッチ。 */
  private pendingLeft: Batch | null = null;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "hash_join" }>,
    rt: ExecRuntime,
    drained: boolean,
  ) {
    this.shared = plan.buildOnce ? rt.stepCache : undefined;
    this.leftOp = buildOperator(plan.left, rt, drained);
    this.rightOp = this.shared?.has(plan) ? new EmptyOperator() : buildOperator(plan.right, rt, true);
    this.ctx = buildEvalContext(rt);
    this.maxBytes = rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
    this.semi = plan.joinType === "SEMI" || plan.joinType === "ANTI" || plan.joinType === "ANTI_NULL_AWARE";
  }

  async open(): Promise<void> {
    const kept = this.shared?.get(this.plan) as HashBuild | undefined;
    this.build = kept ?? new HashBuild();
    this.built = kept !== undefined;
    this.outBuf = [];
    this.outCursor = 0;
    this.matchedRight.clear();
    this.rightEmitted = false;
    this.pendingLeft = null;
    await this.leftOp.open();
    await this.rightOp.open();
  }

  private async buildRight(): Promise<void> {
    if (this.built) return;
    this.built = true;
    const kLen = this.plan.rightKeys.length;
    const nullAware = this.plan.joinType === "ANTI_NULL_AWARE";
    const corrLen = nullAware ? kLen - 1 : kLen;
    // 準結合で残差条件が無ければ右の行そのものは要らない (鍵だけ持つ)。
    const keepRows = !this.semi || this.plan.residualCondition !== undefined;
    let approxBytes = 0;
    const charge = (n: number) => {
      approxBytes += n;
      if (approxBytes > this.maxBytes) {
        throw new ResourceLimitError(
          `hash join build memory limit exceeded (${approxBytes} > ${this.maxBytes} bytes)`,
        );
      }
    };
    for (;;) {
      const batch = await this.rightOp.next();
      if (!batch) break;
      if (keepRows) charge(estimateBytes(batch));
      const rows = toRows(batch);
      for (const rRow of rows) {
        const rawKeys: SqlValue[] = new Array(kLen);
        const normKeys: SqlValue[] = new Array(kLen);
        let corrNull = false;
        let inNull = false;
        for (let i = 0; i < kLen; i++) {
          const v = evalExprSync(this.plan.rightKeys[i]!, rRow, this.ctx);
          if (v === null) {
            if (nullAware && i === kLen - 1) {
              inNull = true;
              rawKeys[i] = null;
              normKeys[i] = null;
              continue;
            }
            corrNull = true;
            break;
          }
          rawKeys[i] = v;
          const aff = this.plan.keyAffinities[i]!;
          normKeys[i] = coerceHashJoinSide(v, aff.right, aff.left);
        }
        // 鍵が NULL の行はどの左の行とも一致しない (`=` が NULL)。
        if (corrNull) {
          if (this.plan.joinType === "FULL") this.build.all.push({ row: rRow, keys: [], inNull: false });
          continue;
        }
        const entry: HashBuildEntry = { row: keepRows ? rRow : null, keys: rawKeys, inNull };
        if (this.plan.joinType === "FULL") this.build.all.push(entry);
        if (!keepRows) charge(estimateRowBytes(rawKeys));
        if (nullAware) {
          const cKey = tupleHashKey(normKeys.slice(0, corrLen), this.plan.keyCollations.slice(0, corrLen));
          let cb = this.build.corrTable.get(cKey);
          if (!cb) {
            cb = [];
            this.build.corrTable.set(cKey, cb);
            charge(64 + cKey.length * 2);
          }
          cb.push(entry);
          if (inNull) continue;
        }
        const hKey = tupleHashKey(normKeys, this.plan.keyCollations);
        let bucket = this.build.hashTable.get(hKey);
        if (!bucket) {
          bucket = [];
          this.build.hashTable.set(hKey, bucket);
          charge(64 + hKey.length * 2);
        }
        bucket.push(entry);
      }
    }
    this.shared?.set(this.plan, this.build);
  }

  /** 右の候補が左の鍵 (先頭 n 個) と SQLite の `=` で一致するか。 */
  private keysEqual(lKeys: readonly SqlValue[], cand: HashBuildEntry, n: number): boolean {
    return joinKeysEqual(lKeys, cand.keys, this.plan.keyAffinities, this.plan.keyCollations, n);
  }

  private async nextLeftBatch(): Promise<Batch | null> {
    if (this.pendingLeft) {
      const b = this.pendingLeft;
      this.pendingLeft = null;
      return b;
    }
    return this.leftOp.next();
  }

  async next(): Promise<Batch | null> {
    if (!this.built && this.plan.lazyBuild) {
      // 左が空なら右を評価しない (入れ子の相関評価と同じく、内側の走査・誤り・資源上限を起こさない)。
      let first: Batch | null;
      do {
        first = await this.leftOp.next();
      } while (first && first.rowCount === 0);
      if (!first) return null;
      this.pendingLeft = first;
    }
    await this.buildRight();
    const kLen = this.plan.leftKeys.length;
    const rightWidth = this.plan.right.schema.length;
    const nullRight: SqlValue[] = Array.from({ length: rightWidth }, () => null);
    const joinType = this.plan.joinType;
    const nullAware = joinType === "ANTI_NULL_AWARE";

    while (this.outBuf.length - this.outCursor < DEFAULT_BATCH_SIZE) {
      const batch = await this.nextLeftBatch();
      if (!batch) break;
      const leftRows = toRows(batch);
      for (const lRow of leftRows) {
        const rawLKeys: SqlValue[] = new Array(kLen);
        const normLKeys: SqlValue[] = new Array(kLen);
        let hasNull = false;
        for (let i = 0; i < kLen; i++) {
          const v = evalExprSync(this.plan.leftKeys[i]!, lRow, this.ctx);
          rawLKeys[i] = v;
          if (v === null) {
            hasNull = true;
            normLKeys[i] = null;
            continue;
          }
          const aff = this.plan.keyAffinities[i]!;
          normLKeys[i] = coerceHashJoinSide(v, aff.left, aff.right);
        }

        if (nullAware) {
          if (this.passesNotIn(rawLKeys, normLKeys, kLen)) this.outBuf.push(lRow);
          continue;
        }

        let matchedAny = false;
        if (!hasNull) {
          const hKey = tupleHashKey(normLKeys, this.plan.keyCollations);
          const bucket = this.build.hashTable.get(hKey);
          if (bucket) {
            for (const cand of bucket) {
              if (!this.keysEqual(rawLKeys, cand, kLen)) continue;
              const combined = cand.row ? [...lRow, ...cand.row] : lRow;
              if (this.plan.residualCondition) {
                const ok = toSqliteBool(
                  await evalExprAsync(this.plan.residualCondition, combined, this.ctx),
                );
                if (ok !== true) continue;
              }
              matchedAny = true;
              if (joinType === "FULL") this.matchedRight.add(cand);
              if (this.semi) break;
              this.outBuf.push(combined);
            }
          }
        }
        if (joinType === "SEMI") {
          if (matchedAny) this.outBuf.push(lRow);
        } else if (joinType === "ANTI") {
          if (!matchedAny) this.outBuf.push(lRow);
        } else if (!matchedAny && (joinType === "LEFT" || joinType === "FULL")) {
          this.outBuf.push([...lRow, ...nullRight]);
        }
      }
    }
    if (joinType === "FULL" && !this.rightEmitted && this.outBuf.length - this.outCursor < DEFAULT_BATCH_SIZE) {
      this.rightEmitted = true;
      const nullLeft: SqlValue[] = Array.from({ length: this.plan.left.schema.length }, () => null);
      for (const e of this.build.all) if (!this.matchedRight.has(e)) this.outBuf.push([...nullLeft, ...e.row!]);
    }

    const avail = this.outBuf.length - this.outCursor;
    if (avail <= 0) return null;
    const take = Math.min(avail, DEFAULT_BATCH_SIZE);
    const chunk = this.outBuf.slice(this.outCursor, this.outCursor + take);
    this.outCursor += take;
    if (this.outCursor >= this.outBuf.length) {
      this.outBuf = [];
      this.outCursor = 0;
    }
    return fromRows(chunk);
  }

  /**
   * `lhs NOT IN (SELECT v ... WHERE corr)` が真か (WHERE で行を残すか)。最後の鍵が IN の値。
   * S = 相関の鍵で一致する右の行。S が空なら真。lhs が NULL・S に一致する値がある・S に NULL がある、なら偽か NULL。
   */
  private passesNotIn(rawLKeys: readonly SqlValue[], normLKeys: readonly SqlValue[], kLen: number): boolean {
    const corrLen = kLen - 1;
    for (let i = 0; i < corrLen; i++) if (rawLKeys[i] === null) return true;
    const cKey = tupleHashKey(normLKeys.slice(0, corrLen), this.plan.keyCollations.slice(0, corrLen));
    const group = (this.build.corrTable.get(cKey) ?? []).filter((c) => this.keysEqual(rawLKeys, c, corrLen));
    if (group.length === 0) return true;
    if (rawLKeys[kLen - 1] === null) return false;
    const bucket = this.build.hashTable.get(tupleHashKey(normLKeys, this.plan.keyCollations)) ?? [];
    if (bucket.some((c) => this.keysEqual(rawLKeys, c, kLen))) return false;
    return !group.some((c) => c.inNull);
  }

  async close(): Promise<void> {
    await this.leftOp.close();
    await this.rightOp.close();
    this.build = new HashBuild();
  }
}

class NestedLoopJoinOperator implements BatchOperator {
  private rightRows: SqlValue[][] = [];
  private rightLoaded = false;
  /** FULL: 左のどれかの行と一致した右の行。左を読み切ったら、残りを左を NULL にして出す。 */
  private readonly matchedRight = new Set<SqlValue[]>();
  private rightEmitted = false;
  private leftOp: BatchOperator;
  private rightOp: BatchOperator;
  private outBuf: SqlValue[][] = [];
  private outCursor = 0;
  private readonly ctx: EvalContext;
  private readonly maxBytes: number;
  /** 再帰の腕の中で使い回す右の行の置き場所 (`buildOnce`)。 */
  private readonly shared: Map<PhysicalPlan, unknown> | undefined;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "nested_loop_join" }>,
    rt: ExecRuntime,
    drained: boolean,
  ) {
    this.shared = plan.buildOnce ? rt.stepCache : undefined;
    this.leftOp = buildOperator(plan.left, rt, drained);
    this.rightOp = this.shared?.has(plan) ? new EmptyOperator() : buildOperator(plan.right, rt, true);
    this.ctx = buildEvalContext(rt);
    this.maxBytes = rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
  }

  async open(): Promise<void> {
    const kept = this.shared?.get(this.plan) as SqlValue[][] | undefined;
    this.rightRows = kept ?? [];
    this.rightLoaded = kept !== undefined;
    this.matchedRight.clear();
    this.rightEmitted = false;
    this.outBuf = [];
    this.outCursor = 0;
    await this.leftOp.open();
    await this.rightOp.open();
  }

  private async loadRight(): Promise<void> {
    if (this.rightLoaded) return;
    this.rightLoaded = true;
    let approxBytes = 0;
    for (;;) {
      const rb = await this.rightOp.next();
      if (!rb) break;
      approxBytes += estimateBytes(rb);
      if (approxBytes > this.maxBytes) {
        throw new ResourceLimitError(
          `nested loop join memory limit exceeded (${approxBytes} > ${this.maxBytes} bytes)`,
        );
      }
      for (const r of toRows(rb)) this.rightRows.push(r);
    }
    this.shared?.set(this.plan, this.rightRows);
  }

  async next(): Promise<Batch | null> {
    const rightWidth = this.plan.right.schema.length;
    const nullRight: SqlValue[] = Array.from({ length: rightWidth }, () => null);

    while (this.outBuf.length - this.outCursor < DEFAULT_BATCH_SIZE) {
      const lb = await this.leftOp.next();
      if (!lb) break;
      if (lb.rowCount === 0) continue;
      // 左に行がなければ右は読まない。右の式の誤りも、SQLite と同じく出ない (HashJoin の lazyBuild と同じ)。
      await this.loadRight();
      const leftRows = toRows(lb);
      for (const lRow of leftRows) {
        let matchedAny = false;
        for (const rRow of this.rightRows) {
          const combined = [...lRow, ...rRow];
          if (this.plan.condition) {
            const ok = toSqliteBool(await evalExprAsync(this.plan.condition, combined, this.ctx));
            if (ok !== true) continue;
          }
          matchedAny = true;
          if (this.plan.joinType === "FULL") this.matchedRight.add(rRow);
          this.outBuf.push(combined);
        }
        if (!matchedAny && (this.plan.joinType === "LEFT" || this.plan.joinType === "FULL")) {
          this.outBuf.push([...lRow, ...nullRight]);
        }
      }
    }
    if (this.plan.joinType === "FULL" && !this.rightEmitted && this.outBuf.length - this.outCursor < DEFAULT_BATCH_SIZE) {
      this.rightEmitted = true;
      await this.loadRight(); // 左に行がなくても、右の行は全て出る。
      const nullLeft: SqlValue[] = Array.from({ length: this.plan.left.schema.length }, () => null);
      for (const r of this.rightRows) if (!this.matchedRight.has(r)) this.outBuf.push([...nullLeft, ...r]);
    }

    const avail = this.outBuf.length - this.outCursor;
    if (avail <= 0) return null;
    const take = Math.min(avail, DEFAULT_BATCH_SIZE);
    const chunk = this.outBuf.slice(this.outCursor, this.outCursor + take);
    this.outCursor += take;
    if (this.outCursor >= this.outBuf.length) {
      this.outBuf = [];
      this.outCursor = 0;
    }
    return fromRows(chunk);
  }

  async close(): Promise<void> {
    await this.leftOp.close();
    await this.rightOp.close();
    this.rightRows = [];
  }
}

/**
 * 表値関数 (json_each / json_tree)。入力の 1 行ごとに引数を評価し、関数の行をつなぐ。関数の行は 1 つずつ作るので、
 * 上の LIMIT が満ちれば残りは作らない。
 */
class TableFuncOperator implements BatchOperator {
  private readonly ctx: EvalContext;
  private readonly needed: ReadonlySet<number>;
  private input: SqlValue[][] = [];
  private cursor = 0;
  private current: { readonly left: SqlValue[]; readonly rows: Iterator<SqlValue[]>; matched: boolean } | null = null;

  constructor(
    private readonly child: BatchOperator,
    private readonly plan: Extract<PhysicalPlan, { kind: "table_func" }>,
    rt: ExecRuntime,
  ) {
    this.ctx = buildEvalContext(rt);
    this.needed = new Set(plan.columns);
  }

  async open(): Promise<void> {
    this.input = [];
    this.cursor = 0;
    this.current = null;
    await this.child.open();
  }

  /** 次の入力の行へ進む。入力が尽きたら false。 */
  private async advance(): Promise<boolean> {
    while (this.cursor >= this.input.length) {
      const batch = await this.child.next();
      if (!batch) return false;
      this.input = toRows(batch);
      this.cursor = 0;
    }
    const left = this.input[this.cursor++]!;
    const args: SqlValue[] = [];
    for (const a of this.plan.args) args.push(await evalExprAsync(a, left, this.ctx));
    this.current = { left, rows: jsonTableRows(this.plan.func, args[0] ?? null, args[1], this.needed), matched: false };
    return true;
  }

  async next(): Promise<Batch | null> {
    const out: SqlValue[][] = [];
    while (out.length < DEFAULT_BATCH_SIZE) {
      if (!this.current && !(await this.advance())) break;
      const cur = this.current!;
      const r = cur.rows.next();
      if (r.done) {
        if (!cur.matched && this.plan.joinType === "LEFT") out.push([...cur.left, ...this.plan.columns.map(() => null)]);
        this.current = null;
        continue;
      }
      const row = [...cur.left, ...this.plan.columns.map((c) => r.value[c]!)];
      if (this.plan.condition && toSqliteBool(await evalExprAsync(this.plan.condition, row, this.ctx)) !== true) continue;
      cur.matched = true;
      out.push(row);
    }
    return out.length === 0 ? null : fromRows(out);
  }

  async close(): Promise<void> {
    this.input = [];
    this.current = null;
    await this.child.close();
  }
}

class HashAggOperator implements BatchOperator {
  private childOp: BatchOperator | null = null;
  private effectiveMode: "full" | "final" = "full";
  private emitted = false;
  private readonly ctx: EvalContext;
  private readonly maxBytes: number;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "hash_agg" }>,
    private readonly rt: ExecRuntime,
  ) {
    this.ctx = buildEvalContext(rt);
    this.maxBytes = rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
  }

  async open(): Promise<void> {
    this.emitted = false;
    // 2 段階集約 (mode === "final") でも、Coprocessor をバイパスする場合 (RYOW / mid-slot16 分割) は
    // fallbackPlan から生行を受け取って full 集約へ切替える (Q11)。
    if (
      this.plan.mode === "final" &&
      this.plan.input.kind === "coprocessor_scan" &&
      shouldBypassCoprocessor(this.plan.input, this.rt.txn)
    ) {
      this.effectiveMode = "full";
      this.childOp = buildOperator(this.plan.input.fallbackPlan, this.rt, true);
    } else {
      this.effectiveMode = this.plan.mode;
      this.childOp = buildOperator(this.plan.input, this.rt, true);
    }
    await this.childOp.open();
  }

  async next(): Promise<Batch | null> {
    if (this.emitted || !this.childOp) return null;
    this.emitted = true;

    const makeState = () =>
      new SyncHashAggState(
        this.plan.groupBy,
        this.plan.groupCollations,
        this.plan.aggregates,
        this.plan.bareExprs,
        this.plan.hasGroupBy,
        this.maxBytes,
      );

    let state = makeState();
    const canFallback =
      this.effectiveMode === "final" &&
      this.plan.input.kind === "coprocessor_scan" &&
      this.plan.input.coprocessorPlan.partialAgg !== undefined &&
      this.plan.input.fallbackPlan.kind !== "empty";

    const ok = await this.drainInto(state, canFallback);
    if (!ok) {
      // Region 単体の部分集約出力が 1 RPC 上限 (16 MiB) を超えた。
      // 規則 4 (配置非依存) のため、1 MiB ページ分割走査 (fallbackPlan) へ切り替えて
      // Worker 側の配置非依存メモリ上限 (32 MiB) で全集約を行う。
      await this.childOp.close();
      this.effectiveMode = "full";
      this.childOp = buildOperator(
        (this.plan.input as Extract<PhysicalPlan, { kind: "coprocessor_scan" }>).fallbackPlan,
        this.rt,
        true,
      );
      await this.childOp.open();
      state = makeState();
      await this.drainInto(state, false);
    }

    const finalBatch = state.emitFinalBatch();
    return finalBatch.rowCount === 0 ? null : finalBatch;
  }

  /** childOp を最後まで読み state へ流し込む。押し下げ超過で切替可能なら false を返す。 */
  private async drainInto(state: SyncHashAggState, allowFallback: boolean): Promise<boolean> {
    const hasSub =
      this.effectiveMode === "full" &&
      (this.plan.groupBy.some(exprContainsSubquery) ||
        this.plan.bareExprs.some(exprContainsSubquery) ||
        this.plan.aggregates.some((a) => aggCallExprs(a).some(exprContainsSubquery)));

    for (;;) {
      let batch: Batch | null;
      try {
        batch = await this.childOp!.next();
      } catch (e) {
        if (allowFallback && e instanceof ResourceLimitError) return false;
        throw e;
      }
      if (!batch) return true;
      if (batch.rowCount === 0) continue;
      if (this.effectiveMode === "final") {
        state.mergePartialBatch(batch);
      } else if (!hasSub) {
        state.feedBatch(batch, this.ctx);
      } else {
        const rows = toRows(batch);
        for (const row of rows) {
          await this.feedRowAsync(state, row);
        }
      }
    }
  }

  private async feedRowAsync(state: SyncHashAggState, row: SqlValue[]): Promise<void> {
    const gVals: SqlValue[] = new Array(this.plan.groupBy.length);
    for (let i = 0; i < this.plan.groupBy.length; i++) {
      gVals[i] = await evalExprAsync(this.plan.groupBy[i]!, row, this.ctx);
    }
    const bareVals: SqlValue[] = new Array(this.plan.bareExprs.length);
    for (let i = 0; i < this.plan.bareExprs.length; i++) {
      bareVals[i] = await evalExprAsync(this.plan.bareExprs[i]!, row, this.ctx);
    }
    const evaledArgs: SqlValue[][] = [];
    const filterPassed: boolean[] = [];
    for (const agg of this.plan.aggregates) {
      if (agg.filter) {
        const ok = toSqliteBool(await evalExprAsync(agg.filter, row, this.ctx));
        filterPassed.push(ok === true);
      } else {
        filterPassed.push(true);
      }
      if (agg.isStar) {
        evaledArgs.push([]);
      } else {
        const vals: SqlValue[] = [];
        if (filterPassed[filterPassed.length - 1]) {
          for (const e of aggInputExprs(agg)) vals.push(await evalExprAsync(e, row, this.ctx));
        }
        evaledArgs.push(vals);
      }
    }
    state.feedResolvedRow(gVals, bareVals, evaledArgs, filterPassed);
  }

  async close(): Promise<void> {
    if (this.childOp) await this.childOp.close();
    this.childOp = null;
  }
}

class SortOperator implements BatchOperator {
  private sortedRows: SqlValue[][] = [];
  private cursor = 0;
  private loaded = false;
  private readonly ctx: EvalContext;
  private readonly hasSub: boolean;
  private readonly maxBytes: number;

  constructor(
    private readonly child: BatchOperator,
    private readonly orderBy: readonly OrderByItem[],
    rt: ExecRuntime,
  ) {
    this.ctx = buildEvalContext(rt);
    this.hasSub = orderBy.some((o) => exprContainsSubquery(o.expr));
    this.maxBytes = rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
  }

  async open(): Promise<void> {
    this.sortedRows = [];
    this.cursor = 0;
    this.loaded = false;
    await this.child.open();
  }

  async next(): Promise<Batch | null> {
    if (!this.loaded) {
      this.loaded = true;
      const entries: { row: SqlValue[]; keys: SqlValue[]; seq: number }[] = [];
      let seq = 0;
      let approxBytes = 0;
      for (;;) {
        const batch = await this.child.next();
        if (!batch) break;
        approxBytes += estimateBytes(batch);
        if (approxBytes > this.maxBytes) {
          throw new ResourceLimitError(
            `sort memory limit exceeded (${approxBytes} > ${this.maxBytes} bytes)`,
          );
        }
        const rows = toRows(batch);
        for (const row of rows) {
          const keys: SqlValue[] = new Array(this.orderBy.length);
          for (let k = 0; k < this.orderBy.length; k++) {
            keys[k] = this.hasSub
              ? await evalExprAsync(this.orderBy[k]!.expr, row, this.ctx)
              : evalExprSync(this.orderBy[k]!.expr, row, this.ctx);
          }
          approxBytes += estimateRowBytes(keys);
          entries.push({ row, keys, seq: seq++ });
        }
        if (approxBytes > this.maxBytes) {
          throw new ResourceLimitError(
            `sort memory limit exceeded (${approxBytes} > ${this.maxBytes} bytes)`,
          );
        }
      }
      entries.sort((a, b) => {
        const cmp = compareOrderByKeys(a.keys, b.keys, this.orderBy);
        return cmp !== 0 ? cmp : a.seq - b.seq;
      });
      this.sortedRows = entries.map((e) => e.row);
    }

    if (this.cursor >= this.sortedRows.length) return null;
    const chunk = this.sortedRows.slice(this.cursor, this.cursor + DEFAULT_BATCH_SIZE);
    this.cursor += chunk.length;
    return fromRows(chunk);
  }

  async close(): Promise<void> {
    await this.child.close();
    this.sortedRows = [];
  }
}

class TopNOperator implements BatchOperator {
  private emitted = false;
  private childOp: BatchOperator;
  private readonly ctx: EvalContext;
  private readonly hasSub: boolean;
  private readonly maxBytes: number;

  constructor(
    private readonly initialChild: BatchOperator,
    private readonly plan: Extract<PhysicalPlan, { kind: "top_n" }>,
    private readonly rt: ExecRuntime,
  ) {
    this.childOp = initialChild;
    this.ctx = buildEvalContext(rt);
    this.hasSub = plan.orderBy.some((o) => exprContainsSubquery(o.expr));
    this.maxBytes = rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
  }

  async open(): Promise<void> {
    this.emitted = false;
    this.childOp = this.initialChild;
    await this.childOp.open();
  }

  async next(): Promise<Batch | null> {
    if (this.emitted) return null;
    this.emitted = true;
    const cap = this.plan.limit + this.plan.offset;
    if (this.plan.limit <= 0) return null;
    let state = new SyncTopNState(this.plan.orderBy, cap, this.maxBytes);
    const canFallback =
      this.plan.input.kind === "coprocessor_scan" &&
      this.plan.input.coprocessorPlan.topN !== undefined &&
      this.plan.input.fallbackPlan.kind !== "empty";

    const ok = await this.drainInto(state, canFallback);
    if (!ok) {
      // Region 単体の上位 N 件押し下げ出力が 1 RPC 上限 (16 MiB) を超えた。
      // 規則 4 (配置非依存) のため、topN を外した 1 MiB ページ分割 Coprocessor 走査へ切り替え、
      // Worker 側の配置非依存メモリ上限 (32 MiB) で上位 N 件を確定する。
      await this.childOp.close();
      const input = this.plan.input as Extract<PhysicalPlan, { kind: "coprocessor_scan" }>;
      const { topN: _drop, ...streamingCopro } = input.coprocessorPlan;
      this.childOp = buildOperator({ ...input, coprocessorPlan: streamingCopro }, this.rt);
      await this.childOp.open();
      state = new SyncTopNState(this.plan.orderBy, cap, this.maxBytes);
      await this.drainInto(state, false);
    }

    const out = state.emitBatch(this.plan.offset, this.plan.schema.length);
    return out.rowCount === 0 ? null : out;
  }

  private async drainInto(state: SyncTopNState, allowFallback: boolean): Promise<boolean> {
    const presortedKeys = this.plan.primaryKeyPresorted ? (this.plan.presortedKeys ?? 1) : 0;
    for (;;) {
      let batch: Batch | null;
      try {
        batch = await this.childOp.next();
      } catch (e) {
        if (allowFallback && e instanceof ResourceLimitError) return false;
        throw e;
      }
      if (!batch) return true;
      if (batch.rowCount === 0) continue;
      if (!this.hasSub && presortedKeys === 0) {
        state.feedBatch(batch, this.ctx);
      } else {
        const cols = batch.columns.length;
        for (let r = 0; r < batch.rowCount; r++) {
          const row: SqlValue[] = new Array(cols);
          readRowInto(batch, r, row);
          const keys: SqlValue[] = new Array(this.plan.orderBy.length);
          for (let k = 0; k < this.plan.orderBy.length; k++) {
            keys[k] = this.hasSub
              ? await evalExprAsync(this.plan.orderBy[k]!.expr, row, this.ctx)
              : evalExprSync(this.plan.orderBy[k]!.expr, row, this.ctx);
          }
          if (presortedKeys > 0 && state.isExhaustedAt(keys, presortedKeys)) {
            // 入力は先頭の presortedKeys 項の順に並んでいるので、以後の行は答えに入らない。
            await this.childOp.close();
            return true;
          }
          state.feedRow(row, keys);
          if (presortedKeys === this.plan.orderBy.length && state.isFull()) {
            // 全ての項の順に並んだ入力では、上位が埋まった時点で答えが決まる。次の行を見るために読み足さない。
            await this.childOp.close();
            return true;
          }
        }
      }
    }
  }

  async close(): Promise<void> {
    await this.childOp.close();
  }
}

class LimitOperator implements BatchOperator {
  private limitNum = -1;
  private offsetNum = 0;
  private skipped = 0;
  private emitted = 0;
  private initialized = false;
  private readonly ctx: EvalContext;

  constructor(
    private readonly child: BatchOperator,
    private readonly limitExpr: BoundExpr,
    private readonly offsetExpr: BoundExpr | undefined,
    rt: ExecRuntime,
  ) {
    this.ctx = buildEvalContext(rt);
  }

  async open(): Promise<void> {
    this.skipped = 0;
    this.emitted = 0;
    this.initialized = false;
    await this.child.open();
  }

  private async initBounds(): Promise<void> {
    if (this.initialized) return;
    this.initialized = true;
    const lv = await evalExprAsync(this.limitExpr, [], this.ctx);
    if (lv === null) {
      this.limitNum = -1;
    } else {
      const n = Number(castToInt64(lv));
      this.limitNum = n < 0 ? -1 : n;
    }
    if (this.offsetExpr) {
      const ov = await evalExprAsync(this.offsetExpr, [], this.ctx);
      if (ov === null) {
        this.offsetNum = 0;
      } else {
        const n = Number(castToInt64(ov));
        this.offsetNum = n < 0 ? 0 : n;
      }
    } else {
      this.offsetNum = 0;
    }
  }

  async next(): Promise<Batch | null> {
    await this.initBounds();
    if (this.limitNum === 0) return null;
    if (this.limitNum > 0 && this.emitted >= this.limitNum) return null;

    for (;;) {
      const batch = await this.child.next();
      if (!batch) return null;
      if (batch.rowCount === 0) continue;

      let start = 0;
      if (this.skipped < this.offsetNum) {
        const needSkip = this.offsetNum - this.skipped;
        if (batch.rowCount <= needSkip) {
          this.skipped += batch.rowCount;
          continue;
        }
        start = needSkip;
        this.skipped = this.offsetNum;
      }

      const avail = batch.rowCount - start;
      const take =
        this.limitNum < 0 ? avail : Math.min(avail, this.limitNum - this.emitted);
      if (take <= 0) return null;
      this.emitted += take;
      return slice(batch, start, take);
    }
  }

  async close(): Promise<void> {
    await this.child.close();
  }
}

class DistinctOperator implements BatchOperator {
  private readonly seen = new Set<string>();
  private readonly collations: readonly Collation[];
  private readonly keyCount: number;
  private readonly maxBytes: number;
  private approxBytes = 0;

  constructor(
    private readonly child: BatchOperator,
    plan: Extract<PhysicalPlan, { kind: "distinct" }>,
    rt: ExecRuntime,
  ) {
    this.keyCount = plan.keyCount ?? plan.schema.length;
    this.collations = plan.schema.slice(0, this.keyCount).map((c) => c.collation);
    this.maxBytes = rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
  }

  async open(): Promise<void> {
    this.seen.clear();
    this.approxBytes = 0;
    await this.child.open();
  }

  async next(): Promise<Batch | null> {
    for (;;) {
      const batch = await this.child.next();
      if (!batch) return null;
      if (batch.rowCount === 0) continue;
      const keep: number[] = [];
      const scratch: SqlValue[] = new Array(batch.columns.length);
      const keyWidth = Math.min(this.keyCount, batch.columns.length);
      for (let r = 0; r < batch.rowCount; r++) {
        readRowInto(batch, r, scratch);
        const keyVals = keyWidth === scratch.length ? scratch : scratch.slice(0, keyWidth);
        const key = tupleHashKey(keyVals, this.collations);
        if (!this.seen.has(key)) {
          this.seen.add(key);
          this.approxBytes += 48 + key.length * 2;
          if (this.approxBytes > this.maxBytes) {
            throw new ResourceLimitError(
              `distinct memory limit exceeded (${this.approxBytes} > ${this.maxBytes} bytes)`,
            );
          }
          keep.push(r);
        }
      }
      if (keep.length > 0) return withSelection(batch, new Uint32Array(keep));
    }
  }

  async close(): Promise<void> {
    await this.child.close();
    this.seen.clear();
  }
}

class CompoundOperator implements BatchOperator {
  private leftOp: BatchOperator;
  private rightOp: BatchOperator;
  private rows: SqlValue[][] | null = null;
  private cursor = 0;
  private readonly collations: readonly Collation[];
  private readonly maxBytes: number;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "compound" }>,
    rt: ExecRuntime,
  ) {
    this.leftOp = buildOperator(plan.left, rt, true);
    this.rightOp = buildOperator(plan.right, rt, true);
    this.collations = plan.schema.map((c) => c.collation);
    this.maxBytes = rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
  }

  async open(): Promise<void> {
    this.rows = null;
    this.cursor = 0;
    await this.leftOp.open();
    await this.rightOp.open();
  }

  /** 照合で等しい行を 1 つにまとめ、後から来た行を残す (位置は最初に現れたところ)。 */
  private lastByKey(rows: readonly SqlValue[][]): Map<string, SqlValue[]> {
    const kept = new Map<string, SqlValue[]>();
    for (const r of rows) kept.set(tupleHashKey(r, this.collations), r);
    return kept;
  }

  private async drain(op: BatchOperator, budget: { bytes: number }): Promise<SqlValue[][]> {
    const out: SqlValue[][] = [];
    for (;;) {
      const b = await op.next();
      if (!b) break;
      budget.bytes += estimateBytes(b);
      if (budget.bytes > this.maxBytes) {
        throw new ResourceLimitError(
          `compound memory limit exceeded (${budget.bytes} > ${this.maxBytes} bytes)`,
        );
      }
      for (const r of toRows(b)) out.push(r);
    }
    return out;
  }

  async next(): Promise<Batch | null> {
    if (this.rows === null) {
      const budget = { bytes: 0 };
      const leftRows = await this.drain(this.leftOp, budget);
      const rightRows = await this.drain(this.rightOp, budget);

      switch (this.plan.op) {
        case "UNION ALL":
          this.rows = [...leftRows, ...rightRows];
          break;
        // UNION / INTERSECT / EXCEPT の重複排除は SQLite と同じく、照合で等しい行のうち後から来た行を残す
        // (SQLite は一時索引へ上書き挿入する)。順序は最初に現れた位置のまま (ORDER BY が無ければ順序は任意)。
        case "UNION": {
          const kept = this.lastByKey(leftRows);
          for (const r of rightRows) kept.set(tupleHashKey(r, this.collations), r);
          this.rows = [...kept.values()];
          break;
        }
        case "INTERSECT":
        case "EXCEPT": {
          const rightKeys = new Set<string>(rightRows.map((r) => tupleHashKey(r, this.collations)));
          const wantInRight = this.plan.op === "INTERSECT";
          const out: SqlValue[][] = [];
          for (const [k, r] of this.lastByKey(leftRows)) {
            if (rightKeys.has(k) === wantInRight) out.push(r);
          }
          this.rows = out;
          break;
        }
      }
    }

    if (this.cursor >= this.rows.length) return null;
    const chunk = this.rows.slice(this.cursor, this.cursor + DEFAULT_BATCH_SIZE);
    this.cursor += chunk.length;
    return fromRows(chunk);
  }

  async close(): Promise<void> {
    await this.leftOp.close();
    await this.rightOp.close();
    this.rows = null;
  }
}

/** 再帰の腕の中で作業表に依らない入力。最初の展開で全部読み、以後は覚えた行を返す。 */
class StepCacheOperator implements BatchOperator {
  private rows: SqlValue[][] | null = null;
  private cursor = 0;

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "step_cache" }>,
    private readonly rt: ExecRuntime,
  ) {}
  open(): void {
    this.cursor = 0;
  }
  async next(): Promise<Batch | null> {
    this.rows ??= (this.rt.stepCache?.get(this.plan) as SqlValue[][] | undefined) ?? null;
    if (!this.rows) {
      this.rows = await collectPlanRows(this.plan.input, this.rt);
      this.rt.stepCache?.set(this.plan, this.rows);
    }
    const chunk = this.rows.slice(this.cursor, this.cursor + DEFAULT_BATCH_SIZE);
    this.cursor += chunk.length;
    return chunk.length > 0 ? fromRows(chunk) : null;
  }
  close(): void {}
}

/** 乱数を含む CTE の中身。最初に読まれたときに全部の行を作り、文の終わりまで覚える。 */
class SharedOperator implements BatchOperator {
  private cursor = 0;
  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "shared" }>,
    private readonly rt: ExecRuntime,
  ) {}
  open(): void {
    this.cursor = 0;
  }
  async next(): Promise<Batch | null> {
    const cache = this.rt.uncorrelatedCache!;
    let entry = cache.get(this.plan.key);
    if (!entry) {
      entry = { rows: await collectPlanRows(this.plan.input, this.rt), complete: true };
      cache.set(this.plan.key, entry);
    }
    const chunk = entry.rows.slice(this.cursor, this.cursor + DEFAULT_BATCH_SIZE);
    this.cursor += chunk.length;
    return chunk.length > 0 ? fromRows(chunk) : null;
  }
  close(): void {}
}

// ---- 演算子ツリービルダー ----

/**
 * `drained` は「呼び手がこの演算子の出力を必ず最後まで読む」ことを表す。集約・整列・ハッシュ表の構築のように
 * 入力を読み切る演算子が子へ真を渡し、行を通すだけの演算子は受け取った値をそのまま渡す。LIMIT と、途中で
 * 打ち切れる TopN は偽を渡す。真なら IndexLookupJoin は読み過ぎを心配せず、はじめから広い窓で読む。
 */
export function buildOperator(plan: PhysicalPlan, rt: ExecRuntime, drained = false): BatchOperator {
  switch (plan.kind) {
    case "empty":
      return new EmptyOperator();
    case "values":
      return new ValuesOperator(plan, rt);
    case "fts_scan":
      return new FtsScanOperator(plan, rt);
    case "table_scan":
      return new TableScanOperator(plan, rt);
    case "index_scan":
      return new IndexScanOperator(plan, rt);
    case "index_lookup":
      return new IndexLookupOperator(plan, rt);
    case "coprocessor_scan":
      return new CoprocessorScanOperator(plan, rt);
    case "filter":
      return new FilterOperator(buildOperator(plan.input, rt, drained), plan.predicate, rt);
    case "project":
      return new ProjectOperator(buildOperator(plan.input, rt, drained), plan.exprs, rt);
    case "hash_join":
      return new HashJoinOperator(plan, rt, drained);
    case "index_lookup_join":
      return new IndexLookupJoinOperator(plan, rt, drained);
    case "nested_loop_join":
      return new NestedLoopJoinOperator(plan, rt, drained);
    case "table_func":
      return new TableFuncOperator(buildOperator(plan.input, rt, drained), plan, rt);
    case "hash_agg":
      return new HashAggOperator(plan, rt);
    case "sort":
      return new SortOperator(buildOperator(plan.input, rt, true), plan.orderBy, rt);
    case "top_n":
      return new TopNOperator(buildOperator(plan.input, rt, plan.primaryKeyPresorted !== true), plan, rt);
    case "limit":
      return new LimitOperator(buildOperator(plan.input, rt), plan.limit, plan.offset, rt);
    case "distinct":
      return new DistinctOperator(buildOperator(plan.input, rt, drained), plan, rt);
    case "compound":
      return new CompoundOperator(plan, rt);
    case "window":
      return new WindowOperator(
        buildOperator(plan.input, rt, true),
        plan,
        buildEvalContext(rt),
        rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES,
      );
    case "recursive":
      return new RecursiveOperator(
        plan,
        rt,
        buildEvalContext(rt),
        rt.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES,
        (p, armRt) => buildOperator(p, armRt, true),
      );
    case "working_scan":
      return new WorkingScanOperator(rt.workTables?.get(plan.workId) ?? []);
    case "step_cache":
      return new StepCacheOperator(plan, rt);
    case "shared":
      return new SharedOperator(plan, rt);
  }
}

export { compareValues, emptyBatch };
