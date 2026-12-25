// FTS5 表を `f/` の索引から読む演算子。
//
// 出すべき行 (rowid とスコア) を索引だけで決めてから、列の値を小さな束ごとに引く。値の引き方は表の種類で変わる:
// - 普通の表: `d/` の行を主キーで引く。
// - 外部コンテンツ表 (`content='t'`): 元の表への問い合わせ (sql/fts-content.ts) を `rowid IN (...)` 付きで実行する。
// - contentless (`content=''`): 値は無い。列は NULL になる。
// MATCH の無い走査は、普通の表なら `d/` の行を、contentless なら doclen のキー (索引にある行の一覧) をたどる。外部コンテンツ表の
// MATCH の無い走査は、束縛のときに元の表の走査へ置き換わっているので、ここには来ない。

import { DEFAULT_BATCH_SIZE, fromRows, type Batch, type BatchOperator } from "../batch";
import {
  collectQueryScanSpecs,
  computeBm25Score,
  decodeFtsDoclenKeyRowid,
  decodeFtsDoclenValue,
  decodeFtsPostingKeyRowid,
  decodeFtsPostingValue,
  decodeFtsStatsValue,
  encodeFtsDoclenKey,
  encodeFtsDoclenSpan,
  encodeFtsPostingScanSpan,
  encodeFtsStatsSpan,
  evaluateFtsQueries,
  ftsQueryTextOf,
  parseFtsQuery,
  type FtsPostingCache,
} from "../codec/fts";
import { encodeDataRowKey, encodeDataTableSpan, nextKeyAfter, slot16Of } from "../codec/key";
import { decodeTableRowsBatchAsync, toastHydrationBudget } from "../codec/toast";
import type { KeySpan, KvEntry, TableSchema } from "../contracts/phase1";
import { ResourceLimitError, SqlError } from "../errors";
import {
  collectColRefs,
  evalExprAsync,
  evalExprSync,
  exprContainsSubquery,
  exprHasOuterRef,
  toSqliteBool,
  type BoundExpr,
  type EvalContext,
} from "../sql/expr";
import { castToInt64, castToRealValue } from "../sql/functions";
import { ftsContentRowsPlan } from "../sql/fts-content";
import { optimizeAndPlan } from "../sql/optimizer";
import { splitConjuncts } from "../sql/optimizer-logical";
import { colRefOfOutput, type OrderByItem, type PhysicalPlan } from "../sql/plan";
import { drainPool, MAX_REGION_CONCURRENCY } from "../txn/fan-out";
import { compareOrderByKeys, INT64_MAX, INT64_MIN, sqlInt, sqlNull, sqlReal, type SqlValue } from "../value";
import { DEFAULT_MAX_OPERATOR_BYTES, matchesDataHeader } from "./coprocessor";
import { buildEvalContext, collectPlanRows, type ExecRuntime } from "./operators";

/** 索引にある行が元の表に無いときの SQLite の誤り。 */
export function missingContentRow(table: TableSchema, rowid: bigint): SqlError {
  return new SqlError(`fts5: missing row ${rowid} from content table 'main'.'${table.fts!.content!.table}'`);
}

/** 索引で決まった 1 行。スコアを使わない走査では dl は 0 のまま。 */
interface MatchedDoc {
  readonly rowid: bigint;
  readonly dl: number;
  readonly scoreVal?: SqlValue;
}

export class FtsScanOperator implements BatchOperator {
  private readonly ctx: EvalContext;
  private initialized = false;
  private iter: AsyncIterator<KvEntry> | null = null;
  private docs: readonly MatchedDoc[] = [];
  private matchedPhrases: ReadonlyMap<bigint, readonly Parameters<typeof computeBm25Score>[4][number][]> = new Map();
  private totalDocs = 0;
  private avgdl = 0;
  private scoreWeights: readonly (readonly number[] | null)[] = [];
  private cursor = 0;
  private nextChunkSize = 16;
  /** 束の途中で見つけた誤り。手前の行を渡した後に投げる (LIMIT で止まれば、SQLite と同じく誤りにならない)。 */
  private pending: Error | undefined;
  private readonly hasScore: boolean;
  private readonly needValues: boolean;
  private readonly contentless: boolean;
  /** 表の列 (スコア以外) のスロットと、出力の中の位置。 */
  private readonly slots: number[] = [];
  private readonly outputPos: number[] = [];

  constructor(
    private readonly plan: Extract<PhysicalPlan, { kind: "fts_scan" }>,
    private readonly rt: ExecRuntime,
  ) {
    this.ctx = buildEvalContext(rt);
    plan.columns.forEach((c, i) => {
      if (c.ftsScore) return;
      this.slots.push(c.slotIndex);
      this.outputPos.push(i);
    });
    this.hasScore = plan.columns.some((c) => c.ftsScore);
    this.contentless = plan.table.fts!.content?.table === "";
    const { content, table } = plan;
    this.needValues = content
      ? [...content.read].some((i) => this.slots.includes(table.columns[i]!.slotIndex))
      : !this.contentless && this.slots.some((s) => s > 0);
  }

  open(): void {
    this.initialized = false;
    this.iter = null;
    this.docs = [];
    this.matchedPhrases = new Map();
    this.totalDocs = 0;
    this.avgdl = 0;
    this.scoreWeights = [];
    this.cursor = 0;
    this.nextChunkSize = 16;
    this.pending = undefined;
  }

  private async evalResidual(row: SqlValue[]): Promise<boolean> {
    if (!this.plan.residualFilter) return true;
    const v = exprContainsSubquery(this.plan.residualFilter)
      ? await evalExprAsync(this.plan.residualFilter, row, this.ctx)
      : evalExprSync(this.plan.residualFilter, row, this.ctx);
    return toSqliteBool(v) === true;
  }

  // ---- MATCH で行を決める ----

  private async initMatches(): Promise<void> {
    const { table, matches, columns, scoreOrder } = this.plan;
    const roots = matches.map((m) => {
      const qv = evalExprSync(m.query, [], this.ctx);
      if (qv === null) throw new SqlError('fts5: syntax error near ""');
      return parseFtsQuery(ftsQueryTextOf(qv), table, m.columnIndex);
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
          for (const positions of docMap.values()) positions.sort((a, b) => a - b);
        }
      }
      cache.set(spec.scanKey, byDoc);
    });

    const { matchedDocs, matchedPhrasesByDoc } = evaluateFtsQueries(roots, cache, this.hasScore);
    this.matchedPhrases = matchedPhrasesByDoc;
    if (!this.hasScore || matchedDocs.length === 0) {
      this.docs = matchedDocs.map((rowid) => ({ rowid, dl: 0 }));
      return;
    }

    this.scoreWeights = columns.map((c) => {
      if (!c.ftsScore || c.ftsScore.isRank || c.ftsScore.weights.length === 0) return null;
      return c.ftsScore.weights.map((we) => {
        const wv = evalExprSync(we, [], this.ctx);
        return wv === null ? 0.0 : castToRealValue(wv);
      });
    });
    if (!scoreOrder) {
      await this.loadStats();
      this.docs = matchedDocs.map((rowid) => ({ rowid, dl: 0 }));
      return;
    }

    approxBytes += matchedDocs.length * 48;
    if (approxBytes > maxBytes) {
      throw new ResourceLimitError(
        `FTS5 score sort exceeded memory limit (${approxBytes} > ${maxBytes} bytes)`,
      );
    }
    // 軽量な stats と doclen だけを並列一括取得し、重い列の値を読む前にスコア順へ整列する。
    const loadAllDoclens = async (): Promise<number[]> => {
      const DOCLEN_CHUNK = 4096;
      const all: number[] = [];
      for (let offset = 0; offset < matchedDocs.length; offset += DOCLEN_CHUNK) {
        for (const dl of await this.loadDoclens(matchedDocs.slice(offset, offset + DOCLEN_CHUNK))) all.push(dl);
      }
      return all;
    };
    const [, doclens] = await Promise.all([this.loadStats(), loadAllDoclens()]);
    const ordered = matchedDocs.map((rowid, i): MatchedDoc => ({
      rowid,
      dl: doclens[i]!,
      scoreVal: this.score(rowid, doclens[i]!, scoreOrder.scoreColIdx),
    }));
    const orderItem: OrderByItem = {
      expr: { kind: "literal", value: null },
      dir: scoreOrder.dir,
      collation: scoreOrder.collation,
      ...(scoreOrder.nulls !== undefined ? { nulls: scoreOrder.nulls } : {}),
    };
    ordered.sort((a, b) => {
      const cmp = compareOrderByKeys([a.scoreVal!], [b.scoreVal!], [orderItem]);
      if (cmp !== 0) return cmp;
      return a.rowid < b.rowid ? -1 : a.rowid > b.rowid ? 1 : 0;
    });
    this.docs = ordered;
    this.nextChunkSize = Math.max(8, Math.min(32, Math.max(1, scoreOrder.topKHint) * 3));
  }

  private async loadStats(): Promise<void> {
    let docs = 0n;
    let toks = 0n;
    for await (const entry of this.rt.txn.scanKv(encodeFtsStatsSpan(this.plan.table.tableId))) {
      const st = decodeFtsStatsValue(entry.value);
      docs += st.docCount;
      toks += st.totalTokens;
    }
    this.totalDocs = Number(docs);
    this.avgdl = this.totalDocs > 0 ? Number(toks) / this.totalDocs : 0;
  }

  private async loadDoclens(rowids: readonly bigint[]): Promise<number[]> {
    const raws = await this.rt.txn.batchGet(rowids.map((id) => encodeFtsDoclenKey(this.plan.table.tableId, id)));
    return raws.map((raw) => (raw ? decodeFtsDoclenValue(raw) : 0));
  }

  private score(rowid: bigint, dl: number, column: number): SqlValue {
    const phrases = this.matchedPhrases.get(rowid) ?? [];
    return sqlReal(computeBm25Score(rowid, dl, this.totalDocs, this.avgdl, phrases, this.scoreWeights[column] ?? []));
  }

  // ---- 列の値を引く ----

  /** 各行の `slots` の値。元の表に行が無ければ undefined。 */
  private async readValues(rowids: readonly bigint[]): Promise<(readonly SqlValue[] | undefined)[]> {
    if (!this.needValues) return rowids.map((id) => this.slots.map((s) => (s === 0 ? sqlInt(id) : sqlNull())));
    const { table, content } = this.plan;
    if (!content) {
      const keys = rowids.map((id) => encodeDataRowKey(table.tableId, slot16Of(sqlInt(id), "BINARY"), [sqlInt(id)]));
      const raws = await this.rt.txn.batchGet(keys);
      const pairs = keys.map((key, k) => {
        const value = raws[k];
        if (!value) throw new Error(`FTS5 index/data mismatch: missing rowid ${rowids[k]!} on table ${table.name}`);
        return { key, value };
      });
      return decodeTableRowsBatchAsync(this.rt.txn, table, pairs, this.slots, {
        maxBatchBytes: toastHydrationBudget(this.rt.maxMemoryBytes),
      });
    }
    // rowid と要る列だけに絞り、元の表の余計な列 (大きな本文など) を読まない。
    const rows = ftsContentRowsPlan(content.source, rowids);
    const at = [0, ...this.slots.map((s) => (s === 0 ? 0 : table.columns.findIndex((c) => c.slotIndex === s) + 1))];
    const schema = at.map((i) => rows.schema[i]!);
    const physical = optimizeAndPlan(
      { kind: "project", input: rows, exprs: at.map((i) => colRefOfOutput(i, rows.schema[i]!)), schema },
      { ...this.rt.optOptions, params: this.rt.params, nowMs: this.rt.nowMs, maxMemoryBytes: this.rt.maxMemoryBytes },
    );
    const byRowid = new Map<bigint, SqlValue[]>();
    for (const [id, ...values] of await collectPlanRows(physical, { ...this.rt, outerRows: undefined })) {
      const key = id ? castToInt64(id) : 0n;
      if (!byRowid.has(key)) byRowid.set(key, values);
    }
    return rowids.map((id) => byRowid.get(id)?.map((v, i) => (this.slots[i] === 0 ? sqlInt(id) : v)));
  }

  // ---- 行を出す ----

  async next(): Promise<Batch | null> {
    if (this.pending) throw this.pending;
    if (this.plan.matches.length === 0) {
      return this.toBatch(await (this.contentless ? this.nextListedRows() : this.nextStoredRows()));
    }
    const { columns, scoreOrder } = this.plan;
    if (!this.initialized) {
      this.initialized = true;
      await this.initMatches();
    }

    // 列 0 本かつ残差条件なし (`SELECT count(*) ... WHERE docs MATCH ?`)。
    if (columns.length === 0 && !this.plan.residualFilter) {
      const count = Math.min(DEFAULT_BATCH_SIZE, this.docs.length - this.cursor);
      this.cursor += count;
      return count > 0 ? { rowCount: count, columns: [] } : null;
    }

    // スコア順のときは、上位の小さな束を 1 つ通すたびに渡し、上の TopN が早く打ち切れるようにする。
    const enough = scoreOrder ? 1 : DEFAULT_BATCH_SIZE;
    const rows: SqlValue[][] = [];
    while (rows.length < enough && this.cursor < this.docs.length && !this.pending) {
      const size = scoreOrder ? this.nextChunkSize : 256;
      const chunk = this.docs.slice(this.cursor, this.cursor + size);
      this.cursor += chunk.length;
      this.nextChunkSize = Math.min(256, size * 2);
      const rowids = chunk.map((d) => d.rowid);
      const doclens = this.hasScore && !scoreOrder ? await this.loadDoclens(rowids) : chunk.map((d) => d.dl);
      const values = await this.readValues(rowids);
      for (const [k, doc] of chunk.entries()) {
        const row: SqlValue[] = new Array(columns.length).fill(null);
        const got = values[k];
        for (let i = 0; i < this.outputPos.length; i++) {
          row[this.outputPos[i]!] = got ? got[i]! : this.slots[i] === 0 ? sqlInt(doc.rowid) : null;
        }
        for (let i = 0; i < columns.length; i++) {
          if (!columns[i]!.ftsScore) continue;
          row[i] = i === scoreOrder?.scoreColIdx ? doc.scoreVal! : this.score(doc.rowid, doclens[k]!, i);
        }
        if (!got) {
          if (await this.excludedWithoutValues(row)) continue;
          this.pending = missingContentRow(this.plan.table, doc.rowid);
          break;
        }
        if (await this.evalResidual(row)) rows.push(row);
      }
    }
    if (rows.length === 0 && this.pending) throw this.pending;
    return this.toBatch(rows);
  }

  private toBatch(rows: SqlValue[][]): Batch | null {
    if (rows.length === 0) return null;
    return this.plan.columns.length === 0 ? { rowCount: rows.length, columns: [] } : fromRows(rows);
  }

  /** 元の表に無い行が、列の値を読まない条件だけで落ちるか。落ちる行は、SQLite でも誤りにならない。 */
  private async excludedWithoutValues(row: SqlValue[]): Promise<boolean> {
    for (const c of this.plan.residualFilter ? splitConjuncts(this.plan.residualFilter) : []) {
      const refs = new Set<number>();
      collectColRefs(c, refs);
      if (exprContainsSubquery(c) || [...refs].some((i) => !this.plan.columns[i]!.isRowid && !this.plan.columns[i]!.ftsScore)) continue;
      if (toSqliteBool(evalExprSync(c, row, this.ctx)) !== true) return true;
    }
    return false;
  }

  /** MATCH の無い走査の、スコア列の値 (SQLite 3.51.3 実測: bm25() は -0.0、rank は NULL)。 */
  private fillUnmatchedScores(row: SqlValue[]): void {
    this.plan.columns.forEach((c, i) => {
      if (c.ftsScore) row[i] = c.ftsScore.isRank ? sqlNull() : sqlReal(-0.0);
    });
  }

  /** `d/` の行の走査。 */
  private async nextStoredRows(): Promise<SqlValue[][]> {
    const { table, columns } = this.plan;
    if (!this.initialized) {
      this.initialized = true;
      this.iter = this.rt.txn.scanKv(encodeDataTableSpan(table.tableId))[Symbol.asyncIterator]();
    }
    const rows: SqlValue[][] = [];
    while (rows.length < DEFAULT_BATCH_SIZE && this.iter) {
      const entries: KvEntry[] = [];
      while (entries.length < DEFAULT_BATCH_SIZE - rows.length && this.iter) {
        const step = await this.iter.next();
        if (step.done) this.iter = null;
        else if (matchesDataHeader(step.value.key, table.tableId, 0)) entries.push(step.value);
      }
      if (entries.length === 0) break;
      const decoded =
        this.slots.length > 0
          ? await decodeTableRowsBatchAsync(this.rt.txn, table, entries, this.slots, {
              maxBatchBytes: toastHydrationBudget(this.rt.maxMemoryBytes),
            })
          : entries.map(() => []);
      for (const values of decoded) {
        const row: SqlValue[] = new Array(columns.length);
        this.outputPos.forEach((pos, i) => (row[pos] = values[i]!));
        this.fillUnmatchedScores(row);
        if (await this.evalResidual(row)) rows.push(row);
      }
    }
    return rows;
  }

  /** contentless 表の、索引にある行の走査。rowid の条件があれば、その範囲だけを読む。 */
  private async nextListedRows(): Promise<SqlValue[][]> {
    if (!this.initialized) {
      this.initialized = true;
      this.iter = this.listedRowids()[Symbol.asyncIterator]();
    }
    const rows: SqlValue[][] = [];
    while (rows.length < DEFAULT_BATCH_SIZE && this.iter) {
      const step = await this.iter.next();
      if (step.done) {
        this.iter = null;
        break;
      }
      const row: SqlValue[] = new Array(this.plan.columns.length).fill(null);
      this.slots.forEach((s, i) => {
        if (s === 0) row[this.outputPos[i]!] = sqlInt(decodeFtsDoclenKeyRowid(step.value.key));
      });
      this.fillUnmatchedScores(row);
      if (await this.evalResidual(row)) rows.push(row);
    }
    return rows;
  }

  private async *listedRowids(): AsyncIterable<KvEntry> {
    const { tableId } = this.plan.table;
    const wanted = this.rowidBounds();
    if (wanted.points) {
      const keys = wanted.points.map((id) => encodeFtsDoclenKey(tableId, id));
      const values = await this.rt.txn.batchGet(keys);
      for (const [i, value] of values.entries()) if (value) yield { key: keys[i]!, value };
      return;
    }
    if (wanted.min > wanted.max) return;
    const all = encodeFtsDoclenSpan(tableId);
    const span: KeySpan = {
      startKey: wanted.min > INT64_MIN ? encodeFtsDoclenKey(tableId, wanted.min) : all.startKey,
      endKey: wanted.max < INT64_MAX ? nextKeyAfter(encodeFtsDoclenKey(tableId, wanted.max)) : all.endKey,
    };
    yield* this.rt.txn.scanKv(span);
  }

  /** 残差条件のうち、`rowid` と整数の定数の比較から分かる範囲。条件そのものは、読んだ行ごとにもう一度確かめる。 */
  private rowidBounds(): { min: bigint; max: bigint; points?: bigint[] } {
    let min = INT64_MIN;
    let max = INT64_MAX;
    let points: bigint[] | undefined;
    const isRowid = (e: BoundExpr) => e.kind === "col" && !e.outerDepth && this.plan.columns[e.index]?.isRowid === true;
    const intOf = (e: BoundExpr): bigint | undefined => {
      const refs = new Set<number>();
      collectColRefs(e, refs);
      if (refs.size > 0 || exprContainsSubquery(e) || (exprHasOuterRef(e) && !this.rt.outerRows)) return undefined;
      const v = evalExprSync(e, [], this.ctx);
      return v?.tag === "int" ? v.value : undefined;
    };
    const FLIP: Record<string, string> = { "<": ">", "<=": ">=", ">": "<", ">=": "<=", "=": "=", IS: "IS" };
    for (const c of this.plan.residualFilter ? splitConjuncts(this.plan.residualFilter) : []) {
      if (c.kind === "in_list" && !c.negated && isRowid(c.expr)) {
        const ids = c.list.map(intOf);
        if (ids.every((id) => id !== undefined)) points ??= [...new Set(ids as bigint[])];
      } else if (c.kind === "between" && !c.negated && isRowid(c.expr)) {
        const [lo, hi] = [intOf(c.low), intOf(c.high)];
        if (lo !== undefined && lo > min) min = lo;
        if (hi !== undefined && hi < max) max = hi;
      } else if (c.kind === "binary" && FLIP[c.op]) {
        const flipped = !isRowid(c.left);
        if (flipped && !isRowid(c.right)) continue;
        const v = intOf(flipped ? c.left : c.right);
        if (v === undefined) continue;
        const op = flipped ? FLIP[c.op]! : c.op;
        if (op === "=" || op === "IS") points ??= [v];
        else if (op[0] === ">" && v >= min) min = v;
        else if (op[0] === "<" && v <= max) max = v;
      }
    }
    return { min, max, ...(points ? { points } : {}) };
  }

  async close(): Promise<void> {
    if (this.iter?.return) await this.iter.return();
    this.iter = null;
    this.docs = [];
    this.matchedPhrases = new Map();
  }
}
