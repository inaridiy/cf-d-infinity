// 最適化器の Pass 5: 物理計画の生成。Coprocessor 押し下げ・2 段階 Partial/Final 集約分割・HashJoin 選択・
// TopN 融合を行い、走査は `optimizer-spans.ts` の索引選択に任せる。論理パスを掛けてから物理化する入口
// `optimizeAndPlan` もここに置く (式内のサブクエリを物理化するときに再帰で呼ぶため)。
//
// `disableOptimizations: true` を渡すと全パスを無効化し、全表走査 + NestedLoopJoin の素朴な物理計画を
// 出力する (最適化等価性テストでオラクル突合に使う)。

import { canEvalOnRegion } from "./connection-funcs";
import { canFail } from "./fallible";
import type { ColumnType } from "../batch";
import { isKeyIndex } from "../codec/index-entry";
import { encodeDataSlotPrefix, encodeDataTableSpan, encodeLocalIndexPrefix, prefixSpan, SLOT_NUMBERS } from "../codec/key";
import type { IndexSchema, KeySpan, TableSchema } from "../contracts/phase1";
import type { Affinity, Collation } from "../value";
import {
  aggCallExprs,
  collectColRefs,
  exprAffinity,
  exprContainsSubquery,
  exprHasOuterRef,
  isDecomposableAgg,
  mapAggCallExprs,
  mapExpr,
  remapExprCols,
  resolveComparisonCollation,
  type BoundExpr,
} from "./expr";
import {
  colRefOfOutput,
  mapWindowCallExprs,
  readsFtsIndex,
  type KeyOrderReadBound,
  type LogicalPlan,
  type OrderByItem,
  type OutputColumn,
  type PhysicalPlan,
  type V2CoprocessorPlan,
} from "./plan";
import {
  combineConjuncts,
  isPushableSimplePred,
  optimizeLogicalPlan,
  splitConjuncts,
  type OptimizeOptions,
} from "./optimizer-logical";
import { hasBindableOuterRange } from "./outer-binding";
import { indexVisibleToQueries } from "./index-states";
import { indexKeySpecs, indexUnionOf, selectAccessPathForScan, selectLookupAccessForJoin, type OrderHint } from "./optimizer-spans";

// ---- Pass 5: 物理プラン生成 + HashJoin + TopN 融合 + Coprocessor 押し下げ ----

function columnTypesForSchema(schema: readonly OutputColumn[]): ColumnType[] {
  return schema.map(() => "mixed");
}

/**
 * `TopN` の第 1 ORDER BY キーが FTS5 の `bm25()` / `rank` 列を指すとき、`fts_scan` まで押し下げて
 * スコア順ストリーム化 (`scoreOrder`) と `exact-point IndexLookupJoin` の外側順保持を有効にする。
 */
function tryPushFtsScoreOrder(
  plan: PhysicalPlan,
  colIdx: number,
  order: {
    readonly dir: OrderByItem["dir"];
    readonly collation: Collation;
    readonly nulls?: OrderByItem["nulls"];
    readonly topKHint: number;
  },
): PhysicalPlan | null {
  switch (plan.kind) {
    case "fts_scan": {
      if (plan.matches.length === 0) return null;
      const spec = plan.columns[colIdx];
      if (!spec?.ftsScore) return null;
      return {
        ...plan,
        scoreOrder: {
          scoreColIdx: colIdx,
          dir: order.dir,
          collation: order.collation,
          ...(order.nulls !== undefined ? { nulls: order.nulls } : {}),
          topKHint: order.topKHint,
        },
      };
    }
    case "filter": {
      const inner = tryPushFtsScoreOrder(plan.input, colIdx, order);
      return inner ? { ...plan, input: inner } : null;
    }
    case "project": {
      const expr = plan.exprs[colIdx];
      if (!expr || expr.kind !== "col" || (expr.outerDepth ?? 0) !== 0) return null;
      const inner = tryPushFtsScoreOrder(plan.input, expr.index, order);
      return inner ? { ...plan, input: inner } : null;
    }
    case "index_lookup_join": {
      if (!plan.target.isExactPoint || colIdx >= plan.left.schema.length) return null;
      const inner = tryPushFtsScoreOrder(plan.left, colIdx, order);
      return inner ? { ...plan, left: inner, preserveOuterOrder: true } : null;
    }
    default:
      return null;
  }
}

/** 入力の列そのものを並べ替えの鍵にする ORDER BY の項。 */
interface ColumnOrder {
  readonly colIdx: number;
  readonly dir: OrderByItem["dir"];
  readonly collation: Collation;
}

/** ORDER BY の先頭から続く、索引の順で表せる項 (列の参照で、NULL の位置が既定のもの)。 */
function columnOrderPrefix(orderBy: readonly OrderByItem[]): ColumnOrder[] {
  const out: ColumnOrder[] = [];
  for (const { expr, dir, collation, nulls } of orderBy) {
    if (expr.kind !== "col" || (expr.outerDepth ?? 0) !== 0) break;
    // Memcomparable キー符号化は ASC で NULL 先頭 (`0x00`)、DESC (または reverse) で NULL 末尾になる (SQLite 既定と同一)。
    if ((dir === "ASC" && nulls === "LAST") || (dir === "DESC" && nulls === "FIRST")) break;
    out.push({ colIdx: expr.index, dir, collation });
  }
  return out;
}

/** 索引を読む順 (逆順かどうか) と、その順がそのまま満たす ORDER BY の先頭からの項の数。 */
interface IndexOrder {
  readonly reverse: boolean;
  readonly presortedKeys: number;
  /**
   * 表の走査を主キーの順に併合して読むときの、読取集合の決め方。このとき並んでいるのは Region ごとの答えだけで、
   * Region をまたぐ分は Worker の上位 n 件が併合する (入力は並んでいない)。
   */
  readonly readBound?: KeyOrderReadBound;
}

const SLOT_ROW_SPANS = new WeakMap<TableSchema, readonly KeySpan[]>();
/** 表の全部の行を、slot ごとの区間に分けたもの。 */
function slotRowSpans(table: TableSchema): readonly KeySpan[] {
  let spans = SLOT_ROW_SPANS.get(table);
  if (!spans) SLOT_ROW_SPANS.set(table, (spans = SLOT_NUMBERS.map((slot) => prefixSpan(encodeDataSlotPrefix(table.tableId, slot)))));
  return spans;
}

/**
 * 表の走査 (その上の射影と条件を通して) が、主キーの順に併合して読めば ORDER BY の先頭からの項を満たすか。
 *
 * 行は `d | 表 | slot | 主キー` に並ぶ。区間がどれも 1 つの slot の行の中にあれば、区間ごとに頭出しして併合すると主キーの
 * 順になる: 主キーの先頭の列が決まった走査 (`owner = ?`)、範囲を slot ごとに並べた走査 (`id > ?`)、全表走査を slot ごとの
 * 区間に分けたもの。1 つの値で固定された先頭の列 (`owner = ?`) は並びに関わらないので、並びのどこに書かれていてもよい。
 */
function matchKeyOrder(plan: PhysicalPlan, order: readonly ColumnOrder[], totalKeys: number): IndexOrder | null {
  switch (plan.kind) {
    case "filter":
      return matchKeyOrder(plan.input, order, totalKeys);
    case "project": {
      const below: ColumnOrder[] = [];
      for (const o of order) {
        const expr = plan.exprs[o.colIdx];
        if (!expr || expr.kind !== "col" || (expr.outerDepth ?? 0) !== 0) break;
        below.push({ ...o, colIdx: expr.index });
      }
      return matchKeyOrder(plan.input, below, totalKeys);
    }
    case "table_scan": {
      const { table } = plan;
      if (table.fts !== undefined) return null;
      const spans =
        plan.slotSpans ??
        (plan.exactHeaderMatched ? plan.spans : slotRowSpans(table));
      const pk = table.pkColumns;
      const fixedCols = plan.singleValuePrefixCols ?? 0;
      const pkTerms = pk.map(() => -1);
      let next = fixedCols;
      let reverse: boolean | undefined;
      let matched = 0;
      for (; matched < order.length; matched++) {
        const term = order[matched]!;
        const slot = plan.outputSlots[term.colIdx];
        const fixed = pk.findIndex((c, i) => i < fixedCols && c.slotIndex === slot && c.collation === term.collation);
        if (fixed >= 0) {
          if (pkTerms[fixed] === -1) pkTerms[fixed] = matched;
          continue;
        }
        const spec = pk[next];
        if (!spec || spec.slotIndex !== slot || spec.collation !== term.collation) break;
        const against = term.dir !== spec.dir;
        if (reverse !== undefined && against !== reverse) break;
        reverse = against;
        pkTerms[next++] = matched;
      }
      if (reverse === undefined) return null;
      return {
        reverse,
        // 主キーの全列まで一致すれば、行は 1 つに決まる。その後ろの項は順を変えない。
        presortedKeys: next === pk.length ? totalKeys : matched,
        readBound: { table, spans, fixedCols, pkTerms, reverse },
      };
    }
    default:
      return null;
  }
}

type IndexRead = Extract<PhysicalPlan, { kind: "index_scan" | "index_lookup" }>;

/**
 * 宣言した主キーの索引の項目を、slot をまたいで読む走査か。項目は鍵の先頭の列のハッシュの slot に分かれているので、その列が
 * 1 つの値に決まっていなければ、区間をつなげて読んでも鍵の順にならない。鍵の順は、slot を併合して読んで作る。
 */
function readsKeySlots(plan: IndexRead): boolean {
  return isKeyIndex(plan.index) && (plan.singleValuePrefixCols ?? 0) === 0;
}

/**
 * 宣言した主キーの索引の項目を slot ごとに併合して読むと、ORDER BY の先頭からの項を満たすか。
 *
 * 項目は 1 つの slot の中で「鍵の列、(NULL を含む鍵なら) rowid」の順に並び、同じ鍵の値は同じ slot にしかない。併合すると
 * 表の全体でその順になる。鍵の全部の列の次の項が rowid なら、行は 1 つに決まる。slotOfTerm は、項の列の表での slot。
 */
function matchEntryOrder(
  table: TableSchema,
  index: IndexSchema,
  spans: readonly KeySpan[],
  slotOfTerm: (colIdx: number) => number | undefined,
  order: readonly ColumnOrder[],
  totalKeys: number,
): IndexOrder | null {
  const keys = index.keyColumns;
  const pkTerms = keys.map(() => -1);
  let reverse: boolean | undefined;
  let matched = 0;
  for (; matched < order.length && matched < keys.length; matched++) {
    const term = order[matched]!;
    const spec = keys[matched]!;
    if (spec.expr || spec.slotIndex !== slotOfTerm(term.colIdx) || spec.collation !== term.collation) break;
    const against = term.dir !== spec.dir;
    if (reverse !== undefined && against !== reverse) break;
    reverse = against;
    pkTerms[matched] = matched;
  }
  if (reverse === undefined) return null;
  const rowid = table.pkColumns[0]!;
  const next = matched === keys.length ? order[matched] : undefined;
  const rowidTerm = next && slotOfTerm(next.colIdx) === rowid.slotIndex && (next.dir !== rowid.dir) === reverse ? matched : -1;
  return {
    reverse,
    presortedKeys: rowidTerm >= 0 ? totalKeys : matched,
    readBound: { table, index, spans, fixedCols: 0, pkTerms, rowidTerm, reverse },
  };
}

/** Coprocessor が読む索引の走査 (その上の射影と条件を通して) が、項目を slot ごとに併合して読む走査なら、その並び。違えば undefined。 */
function matchCoveredEntryOrder(plan: PhysicalPlan, order: readonly ColumnOrder[], totalKeys: number): IndexOrder | null | undefined {
  switch (plan.kind) {
    case "filter":
      return matchCoveredEntryOrder(plan.input, order, totalKeys);
    case "project": {
      const below: ColumnOrder[] = [];
      for (const o of order) {
        const expr = plan.exprs[o.colIdx];
        if (!expr || expr.kind !== "col" || (expr.outerDepth ?? 0) !== 0) break;
        below.push({ ...o, colIdx: expr.index });
      }
      return matchCoveredEntryOrder(plan.input, below, totalKeys);
    }
    case "index_scan": {
      if (!readsKeySlots(plan)) return undefined;
      const slotOfTerm = (colIdx: number) => {
        const src = plan.outputMap[colIdx];
        if (src?.source === "index_value") return plan.index.keyColumns[src.index]?.slotIndex;
        return src?.source === "pk_value" ? plan.table.pkColumns[src.index]?.slotIndex : undefined;
      };
      return matchEntryOrder(plan.table, plan.index, plan.spans, slotOfTerm, order, totalKeys);
    }
    default:
      return undefined;
  }
}

/**
 * 宣言した主キーの順の上位 n 件を、行を引く前に索引の項目だけで決める計画 (late row fetch)。
 *
 * 項目は slot に分かれているので、索引を順に読んで行を引く計画 (index_lookup) は、鍵の順にならない。そこで
 *   1. 項目だけを読む走査で、上位 n 件の (鍵の値, rowid) を決める。Region が slot を併合して自分の上位 n 件を返し、Worker の
 *      上位 n 件が Region をまたいで併合して、答えを決めた範囲だけを読取集合に載せる (表の主キーの順の読取と同じ仕組み)。
 *   2. その n 件の rowid で、行を引く (IndexLookupJoin)。行は外側の順のまま出る。
 * 往復は 2 段で、読む行は n に比例する。並びが鍵の列と rowid だけで書けるときに限る。
 *
 * ほかの列を見る条件 (`WHERE removed_at IS NULL AND id > ? ORDER BY id LIMIT 20`) は、行を読むまで分からないので、上位 n 件を
 * 項目だけでは決められない。そのときは、項目を並びの順に束で読み、行を引いて条件に当て、n 件当たれば止まる計画
 * (ordered_filter) にする。項目だけで決まる条件は項目の走査が持ち、残りを行に当てる。当たりが薄ければ、表を 1 度読む計画で
 * やり直す。条件が誤りになりうる (どの行まで評価するかで結果が変わる) か、Region で評価できない (副問い合わせ、乱数、接続の
 * 状態) ときは null を返し、呼出側は行を読んでから並べ替える。
 *
 * original は、束で読む前の読み方 (同じ出力の計画)。取引が読む区間に書いているときに使う。省けば plan。
 */
function lateRowFetch(
  plan: Extract<PhysicalPlan, { kind: "index_lookup" }>,
  order: readonly ColumnOrder[],
  top: TopHint,
  hasFilterAbove: boolean,
  original: PhysicalPlan = plan,
): ({ readonly plan: PhysicalPlan } & IndexOrder) | null {
  const { table, index } = plan;
  if (hasFilterAbove || top.opts.disableOptimizations || order.length !== top.totalKeys) return null;
  if (index.keyColumns.some((k) => k.expr)) return null;
  const rowid = table.pkColumns[0]!;
  const rowidColumn: OutputColumn = { name: "rowid", tableName: table.name, affinity: "INTEGER", collation: "BINARY" };
  const columnOf = (slot: number): OutputColumn => {
    const at = plan.outputSlots.indexOf(slot);
    if (at >= 0) return plan.schema[at]!;
    const col = table.columns.find((c) => c.slotIndex === slot)!;
    return { name: col.name, tableName: table.name, affinity: col.affinity, collation: col.collation };
  };
  // 項目の走査の出力: 鍵の列、rowid。
  const entrySlots = [...index.keyColumns.map((k) => k.slotIndex), rowid.slotIndex];
  const entrySchema = [...index.keyColumns.map((k) => columnOf(k.slotIndex)), rowidColumn];
  const entryColOf = (colIdx: number) => entrySlots.indexOf(plan.outputSlots[colIdx] ?? -1);
  if (order.some((o) => entryColOf(o.colIdx) < 0)) return null;
  const m = matchEntryOrder(table, index, plan.spans, (colIdx) => plan.outputSlots[colIdx], order, top.totalKeys);
  if (!m) return null;

  // 条件を、項目の列だけで決まるもの (項目の走査が Region で確かめる) と、行を読んで確かめるものに分ける。
  const onEntries: BoundExpr[] = [];
  const onRows: BoundExpr[] = [];
  if (plan.residualFilter) {
    if (!canEvalOnRegion(plan.residualFilter) || canFail(plan.residualFilter)) return null;
    for (const c of splitConjuncts(plan.residualFilter)) {
      const refs = new Set<number>();
      collectColRefs(c, refs);
      ([...refs].every((i) => entryColOf(i) >= 0) ? onEntries : onRows).push(c);
    }
  }
  // 束で読むには、並びが項目を 1 つに決めていなければならない (続きの位置を、最後の項目の鍵から決める)。並びが鍵の全部の列を
  // 持ち、鍵が NULL にならないなら、鍵の列だけで 1 つに決まる: その後ろの項 (向きの違う rowid) は順を変えないので、束の並びから外す。
  const uniqueByKey =
    m.readBound!.pkTerms.every((term) => term >= 0) &&
    index.keyColumns.every((k) => table.columns.find((c) => c.slotIndex === k.slotIndex)?.notNull === true);
  if (onRows.length > 0 && m.presortedKeys !== top.totalKeys && !uniqueByKey) return null;
  const entryFilter = combineConjuncts(onEntries);
  const filter = entryFilter && remapExprCols(entryFilter, entryColOf);
  const entries = wrapInCoprocessorIfEligible(
    {
      kind: "index_scan",
      table,
      index,
      spans: plan.spans,
      reverse: m.reverse,
      exactHeaderMatched: true,
      singleValuePrefixCols: 0,
      narrowed: plan.keyConstrained === true,
      keyConstrained: plan.keyConstrained,
      eqCols: plan.eqCols,
      outputMap: [...index.keyColumns.map((_, i) => ({ source: "index_value" as const, index: i })), { source: "pk_value" as const, index: 0 }],
      residualFilter: filter,
      schema: entrySchema,
    },
    top.opts,
  );
  if (entries.kind !== "coprocessor_scan") return null;
  const entryOrder: OrderByItem[] = order.map((o) => {
    const col = entryColOf(o.colIdx);
    return { expr: colRefOfOutput(col, entrySchema[col]!), dir: o.dir, collation: o.collation };
  });
  const topN = { orderBy: entryOrder, limit: top.topKHint, primaryKeyPresorted: true, presortedKeys: m.presortedKeys };
  // Region は slot を併合して、自分の上位を返す。読んだ区間は、上の上位 n 件が「答えを決めた範囲」に縮めて載せる。
  const merged: CoprocessorScan = {
    ...entries,
    coprocessorPlan: { ...entries.coprocessorPlan, slotMerge: true, reverse: m.reverse, topN },
    unrecordedReads: true,
  };
  const picked: PhysicalPlan = {
    kind: "top_n",
    input: merged,
    orderBy: entryOrder,
    limit: top.topKHint,
    offset: 0,
    readBound: m.readBound,
    schema: entrySchema,
  };

  // 行は rowid で引く。走査の出力に rowid がなければ、結合の鍵のために足して、上の射影で落とす。
  const hasRowid = plan.outputSlots.includes(rowid.slotIndex);
  const rowSlots = hasRowid ? plan.outputSlots : [...plan.outputSlots, rowid.slotIndex];
  const rowSchema = hasRowid ? plan.schema : [...plan.schema, rowidColumn];
  const rowidAt = rowSlots.indexOf(rowid.slotIndex);
  const join: PhysicalPlan = {
    kind: "index_lookup_join",
    joinType: "INNER",
    left: picked,
    target: { table, keySources: [{ kind: "join_key", joinKeyIdx: 0 }], isExactPoint: true, outputSlots: rowSlots, schema: rowSchema },
    rightFallback: wrapInCoprocessorIfEligible(
      { kind: "table_scan", table, spans: [encodeDataTableSpan(table.tableId)], exactHeaderMatched: false, outputSlots: rowSlots, schema: rowSchema },
      top.opts,
    ),
    leftKeys: [colRefOfOutput(entrySlots.length - 1, rowidColumn)],
    rightKeys: [colRefOfOutput(rowidAt, rowidColumn)],
    keyCollations: ["BINARY"],
    keyAffinities: [{ left: "INTEGER", right: "INTEGER" }],
    preserveOuterOrder: true,
    schema: [...entrySchema, ...rowSchema],
  };
  if (onRows.length === 0) {
    return {
      reverse: m.reverse,
      // 行は、上位 n 件の順のまま出る。
      presortedKeys: top.totalKeys,
      plan: { kind: "project", input: join, exprs: plan.schema.map((c, i) => colRefOfOutput(entrySchema.length + i, c)), schema: plan.schema },
    };
  }

  // 行を読んで確かめる条件がある。項目を束で読み、行を引いて条件に当て、need 件で止まる。
  const need = top.topKHint;
  // 予算は、LIMIT が大きい文でも最初の束の何倍かは読めるようにする。最初の束は、条件に当たる行が 4 つに 1 つあれば足りる数。
  const budget = top.opts.orderedFilter?.budget ?? Math.max(ORDERED_FILTER_BUDGET, 8 * need);
  const first = top.opts.orderedFilter?.first ?? Math.min(Math.max(ORDERED_FILTER_FIRST, 4 * need), budget >> 1);
  const scanOrder: OrderByItem[] = order.map((o) => ({ expr: colRefOfOutput(o.colIdx, plan.schema[o.colIdx]!), dir: o.dir, collation: o.collation }));
  const topOf = (input: PhysicalPlan): PhysicalPlan => ({ kind: "top_n", input, orderBy: scanOrder, limit: need, offset: 0, schema: plan.schema });
  // 表を 1 度読む計画。条件は Region が行に当て、Region ごとの上位 need 件だけが返る。
  const once = wrapInCoprocessorIfEligible(
    { kind: "table_scan", table, spans: [encodeDataTableSpan(table.tableId)], exactHeaderMatched: false, outputSlots: plan.outputSlots, residualFilter: plan.residualFilter, schema: plan.schema },
    top.opts,
  );
  const fallback = topOf(once.kind === "coprocessor_scan" ? { ...once, coprocessorPlan: { ...once.coprocessorPlan, topN: { orderBy: scanOrder, limit: need } } } : once);
  return {
    reverse: m.reverse,
    presortedKeys: top.totalKeys,
    plan: {
      kind: "ordered_filter",
      source: {
        kind: "key_entries",
        entries: merged,
        orderBy: m.presortedKeys === top.totalKeys ? entryOrder : entryOrder.slice(0, index.keyColumns.length),
        readBound: m.readBound!,
      },
      // 束の行を読む走査。区間 (行のキーの点) は、束ごとに演算子が入れる。条件は、行を読んで確かめるものだけを持つ。
      rows: wrapInCoprocessorIfEligible(
        { kind: "table_scan", table, spans: [], exactHeaderMatched: true, outputSlots: rowSlots, residualFilter: combineConjuncts(onRows), schema: rowSchema },
        top.opts,
      ),
      entryRowidAt: entrySlots.length - 1,
      rowidAt,
      output: plan.schema.map((_, i) => i),
      need,
      first: Math.max(1, first),
      budget,
      fallback,
      written: topOf(original),
      schema: plan.schema,
    },
  };
}

/** 束で読む項目の総数の上限 (ordered_filter)。超える見込みになったら、表を 1 度読む計画でやり直す。 */
const ORDERED_FILTER_BUDGET = 4_096;
/** 最初の束の項目の数の下限。LIMIT + OFFSET が 16 までなら、条件に当たる行が 4 つに 1 つあれば 1 束で終わる。 */
const ORDERED_FILTER_FIRST = 64;

/**
 * 表の全体を読む走査 (Coprocessor) の上の「宣言した主キーの順の上位 n 件」を、主キーの項目を束で読む計画にする。
 * `WHERE removed_at IS NULL ORDER BY id LIMIT 20` のように、鍵の範囲がなく、条件がほかの列を見る文。鍵の範囲があれば、走査は
 * はじめから主キーの索引を読む (tryPushIndexOrderToScan の index_lookup)。order は plan の出力の列で書いた並び。
 */
function keyEntriesOverTableScan(plan: PhysicalPlan, order: readonly ColumnOrder[], top: TopHint): PhysicalPlan | null {
  if (plan.kind !== "coprocessor_scan" || plan.coprocessorPlan.scanKind !== "table") return null;
  if (plan.coprocessorPlan.partialAgg || plan.coprocessorPlan.topN || plan.coprocessorPlan.limit !== undefined) return null;
  const project = plan.fallbackPlan.kind === "project" ? plan.fallbackPlan : null;
  const scan = project ? project.input : plan.fallbackPlan;
  if (scan.kind !== "table_scan" || scan.slotSpans || scan.exactHeaderMatched || scan.table.fts !== undefined) return null;
  const index = scan.table.indexes.find(isKeyIndex);
  if (!index || !indexVisibleToQueries(index) || !scan.residualFilter) return null;
  // 並びの項を、走査の出力の列に直す。
  const below: ColumnOrder[] = [];
  for (const o of order) {
    const expr = project ? project.exprs[o.colIdx] : colRefOfOutput(o.colIdx, scan.schema[o.colIdx]!);
    if (!expr || expr.kind !== "col" || (expr.outerDepth ?? 0) !== 0) return null;
    below.push({ ...o, colIdx: expr.index });
  }
  const { table } = scan;
  const entries: Extract<PhysicalPlan, { kind: "index_lookup" }> = {
    kind: "index_lookup",
    table,
    index,
    spans: SLOT_NUMBERS.map((slot) => prefixSpan(encodeLocalIndexPrefix(table.tableId, slot, index.indexId))),
    singleValuePrefixCols: 0,
    keyConstrained: false,
    reverse: false,
    exactHeaderMatched: true,
    outputSlots: scan.outputSlots,
    residualFilter: scan.residualFilter,
    schema: scan.schema,
  };
  // 取引が項目の区間に書いているときは、今までどおり表を読む。
  const found = lateRowFetch(entries, below, top, false, wrapInCoprocessorIfEligible(scan, top.opts));
  if (found?.plan.kind !== "ordered_filter") return null;
  return project ? { kind: "project", input: found.plan, exprs: project.exprs, schema: project.schema } : found.plan;
}

/** 上位 n 件が走査に伝えること。topKHint: limit + offset。totalKeys: ORDER BY の項の総数。 */
interface TopHint {
  readonly topKHint: number;
  readonly totalKeys: number;
  readonly opts: OptimizeOptions;
}

/** 等値で固定された接頭辞の次から、索引のキーの列が ORDER BY の項とどこまで一致するか。1 項も一致しなければ null。 */
function matchIndexOrder(
  plan: Extract<PhysicalPlan, { kind: "index_scan" | "index_lookup" }>,
  slotOf: (colIdx: number) => number | undefined,
  order: readonly ColumnOrder[],
): IndexOrder | null {
  const specs = indexKeySpecs(plan.table, plan.index);
  const matches = (k: number, i: number) =>
    specs[k]!.slotIndex === slotOf(order[i]!.colIdx) && specs[k]!.collation === order[i]!.collation;
  const maxK = Math.min(plan.singleValuePrefixCols ?? 0, specs.length - 1);
  // slot に置く索引 (ローカル索引、宣言した主キーの索引) は、先頭の列が 1 つの値に決まっているときだけ、区間の順が鍵の順になる。
  for (let k = plan.index.kind === "local" || isKeyIndex(plan.index) ? 1 : 0; k <= maxK; k++) {
    if (!matches(k, 0)) continue;
    const reverse = order[0]!.dir !== specs[k]!.dir;
    let n = 1;
    while (n < order.length && k + n < specs.length && matches(k + n, n) && (order[n]!.dir !== specs[k + n]!.dir) === reverse) n++;
    return { reverse, presortedKeys: n };
  }
  return null;
}

/**
 * `TopN` の ORDER BY の先頭の項が索引走査 (`index_lookup` / `index_scan` / `coprocessor_scan(index_covering)`)
 * の単調キー順と一致するとき、走査方向 (`reverse`) と読取上限ヒントを押し下げて `O(limit + offset)` 早期打切りを有効化する。
 * 一致する項が多いほど早く止まる (同じ `created_at` の行が何千あっても、`created_at, id` の順なら n 行で済む)。
 * 区間は昇順で互いに素 (`normalizeSpans`) なので、`IN` で複数に分かれていても、つなげて読めば索引順のままである。
 */
function tryPushIndexOrderToScan(
  plan: PhysicalPlan,
  order: readonly ColumnOrder[],
  top: TopHint,
  hasFilterAbove = false,
): ({ readonly plan: PhysicalPlan } & IndexOrder) | null {
  if (order.length === 0) return null;
  switch (plan.kind) {
    case "filter": {
      const inner = tryPushIndexOrderToScan(plan.input, order, top, true);
      return inner && { ...inner, plan: { ...plan, input: inner.plan } };
    }
    case "project": {
      const below: ColumnOrder[] = [];
      for (const o of order) {
        const expr = plan.exprs[o.colIdx];
        if (!expr || expr.kind !== "col" || (expr.outerDepth ?? 0) !== 0) break;
        below.push({ ...o, colIdx: expr.index });
      }
      const inner = tryPushIndexOrderToScan(plan.input, below, top, hasFilterAbove);
      return inner && { ...inner, plan: { ...plan, input: inner.plan } };
    }
    case "index_scan": {
      const slotOf = (colIdx: number) => {
        const src = plan.outputMap[colIdx];
        if (src?.source === "index_value") return plan.index.keyColumns[src.index]?.slotIndex;
        // 項目は「索引の列 ++ 主キーの列」の順に並ぶので、主キーの列も索引の順の一部である。
        return src ? plan.table.pkColumns[src.index]?.slotIndex : undefined;
      };
      const m = matchIndexOrder(plan, slotOf, order);
      return m && { ...m, plan: { ...plan, reverse: m.reverse, topKHint: top.topKHint } };
    }
    case "index_lookup": {
      if (plan.pointKeys && plan.pointKeys.length > 0) return null;
      if (readsKeySlots(plan)) return lateRowFetch(plan, order, top, hasFilterAbove);
      const m = matchIndexOrder(plan, (colIdx) => plan.outputSlots[colIdx], order);
      if (!m) return null;
      const canExactLimit = m.presortedKeys === top.totalKeys && !hasFilterAbove && plan.residualFilter === undefined;
      return {
        ...m,
        plan: {
          ...plan,
          reverse: m.reverse,
          topKHint: top.topKHint,
          ...(canExactLimit ? { exactLimit: top.topKHint } : {}),
        },
      };
    }
    case "coprocessor_scan": {
      if (
        plan.coprocessorPlan.partialAgg !== undefined ||
        plan.coprocessorPlan.topN !== undefined ||
        plan.coprocessorPlan.limit !== undefined
      ) {
        return null;
      }
      if (plan.coprocessorPlan.scanKind === "table") {
        // Region の中で slot を併合して読む。Worker が自分で読む計画 (fallbackPlan) は、今までどおり並びを持たない。
        const m = matchKeyOrder(plan.fallbackPlan, order, top.totalKeys);
        return (
          m && {
            ...m,
            plan: {
              ...plan,
              spans: m.readBound!.spans,
              coprocessorPlan: { ...plan.coprocessorPlan, exactHeaderMatched: true, slotMerge: true, reverse: m.reverse },
            },
          }
        );
      }
      if (plan.coprocessorPlan.scanKind !== "index_covering") return null;
      // 宣言した主キーの索引の項目は、表の行と同じく、Region の中で slot を併合して読む。
      const entries = matchCoveredEntryOrder(plan.fallbackPlan, order, top.totalKeys);
      if (entries !== undefined) {
        return (
          entries && {
            ...entries,
            plan: { ...plan, coprocessorPlan: { ...plan.coprocessorPlan, slotMerge: true, reverse: entries.reverse } },
          }
        );
      }
      const fb = tryPushIndexOrderToScan(
        plan.fallbackPlan,
        order,
        top,
        hasFilterAbove || plan.coprocessorPlan.filter !== undefined,
      );
      return (
        fb && {
          ...fb,
          plan: {
            ...plan,
            coprocessorPlan: { ...plan.coprocessorPlan, reverse: fb.reverse },
            fallbackPlan: fb.plan,
          },
        }
      );
    }
    default:
      return null;
  }
}

/**
 * IndexLookupJoin の外側として選択的・有界とみなせる物理計画か判定する。
 * 非選択的な残余フィルタだけの全表走査 (例: `WHERE deleted_at IS NULL` で索引なし・上位 LIMIT なし) では
 * 過剰発火させず、PK/索引スパン絞り込み済み・FTS・定数有界入力・LIMIT/TopN 付きに限定する。
 */
function isSelectiveOuter(physical: PhysicalPlan): boolean {
  switch (physical.kind) {
    case "empty":
    case "values":
    case "fts_scan":
    case "index_lookup":
    case "index_lookup_join":
    case "limit":
    case "top_n":
      return true;
    case "table_scan":
    case "index_scan":
      return physical.narrowed === true;
    case "coprocessor_scan": {
      const cp = physical.coprocessorPlan;
      if (cp.limit !== undefined || cp.topN !== undefined) return true;
      return isSelectiveOuter(physical.fallbackPlan);
    }
    case "project":
    case "filter":
    case "sort":
    case "distinct":
    // 1 つの文書の行は、表の大きさに依らない。
    case "table_func":
      return isSelectiveOuter(physical.input);
    case "hash_join":
      if (physical.joinType === "FULL") return isSelectiveOuter(physical.left) && isSelectiveOuter(physical.right);
      return (
        isSelectiveOuter(physical.left) ||
        (physical.joinType === "INNER" && isSelectiveOuter(physical.right))
      );
    // 集約と窓は、入力より多くの行を出さない。GROUP BY のない集約は、いつも 1 行。
    case "hash_agg":
      return !physical.hasGroupBy || isSelectiveOuter(physical.input);
    case "window":
      return isSelectiveOuter(physical.input);
    case "compound":
      return isSelectiveOuter(physical.left) && (physical.op === "INTERSECT" || physical.op === "EXCEPT" || isSelectiveOuter(physical.right));
    case "nested_loop_join":
      return false;
    // 展開する行は少しずつ来る。再帰の全体は、始まりが絞れていれば木の一部だけを辿る。
    case "working_scan":
      return true;
    case "recursive":
    case "step_cache":
    case "shared":
      return isSelectiveOuter(physical.input);
    // LIMIT + OFFSET の行までしか返さない。
    case "ordered_filter":
      return true;
  }
}

/** 計画の種類を問わず下まで見る。見落とすと、作業表に依る部分を使い回して、答えが黙って変わる。 */
function readsWorkingTable(plan: PhysicalPlan): boolean {
  if (plan.kind === "working_scan") return true;
  if ("input" in plan && readsWorkingTable(plan.input)) return true;
  if ("left" in plan && readsWorkingTable(plan.left)) return true;
  return "right" in plan && readsWorkingTable(plan.right);
}

/** 再帰の腕のうち、作業表に依らない部分を、展開のたびに読み直さない形にする。 */
function reuseAcrossSteps(plan: PhysicalPlan): PhysicalPlan {
  if (!readsWorkingTable(plan)) return { kind: "step_cache", input: plan, schema: plan.schema };
  switch (plan.kind) {
    case "filter":
    case "project":
    case "distinct":
    case "table_func":
      return { ...plan, input: reuseAcrossSteps(plan.input) };
    case "hash_join":
    case "nested_loop_join":
      return {
        ...plan,
        left: reuseAcrossSteps(plan.left),
        ...(readsWorkingTable(plan.right) ? { right: reuseAcrossSteps(plan.right) } : { buildOnce: true }),
      };
    case "index_lookup_join":
      return { ...plan, left: reuseAcrossSteps(plan.left), buildOnce: true };
    default:
      return plan;
  }
}

/** 右がベース表の走査で、結合の鍵から主キーか索引を引けるなら、その行だけを読む IndexLookupJoin にする。 */
function lookupRightScan(
  scan: LogicalPlan,
  right: PhysicalPlan,
  physExpr: (e: BoundExpr) => BoundExpr,
  join: Omit<Extract<PhysicalPlan, { kind: "index_lookup_join" }>, "kind" | "target" | "rightResidualFilter" | "rightFallback">,
): PhysicalPlan | null {
  if (scan.kind !== "scan" || readsFtsIndex(scan) || right.kind === "empty") return null;
  const target = selectLookupAccessForJoin(scan, join.rightKeys, join.keyCollations, join.keyAffinities);
  if (!target) return null;
  const rightRes = combineConjuncts(scan.predicates);
  return {
    kind: "index_lookup_join",
    target,
    rightResidualFilter: rightRes ? physExpr(rightRes) : undefined,
    rightFallback: right,
    ...join,
  };
}

function wrapInCoprocessorIfEligible(
  scan: Extract<PhysicalPlan, { kind: "table_scan" | "index_scan" }>,
  opts: OptimizeOptions,
): PhysicalPlan {
  if (opts.disableOptimizations) return scan;
  if (scan.residualFilter && !canEvalOnRegion(scan.residualFilter)) {
    return scan;
  }

  const coproPlan: V2CoprocessorPlan =
    scan.kind === "table_scan"
      ? {
          kind: "v2_scan",
          outputTypes: columnTypesForSchema(scan.schema),
          scanKind: "table",
          table: scan.table,
          exactHeaderMatched: scan.exactHeaderMatched,
          outputSlots: scan.outputSlots,
          filter: scan.residualFilter,
          maxMemoryBytes: opts.maxMemoryBytes,
          params: opts.params ?? [],
          nowMs: opts.nowMs,
        }
      : {
          kind: "v2_scan",
          outputTypes: columnTypesForSchema(scan.schema),
          scanKind: "index_covering",
          table: scan.table,
          index: scan.index,
          exactHeaderMatched: scan.exactHeaderMatched,
          outputSlots: [],
          indexOutputMap: scan.outputMap,
          reverse: scan.reverse,
          filter: scan.residualFilter,
          maxMemoryBytes: opts.maxMemoryBytes,
          params: opts.params ?? [],
          nowMs: opts.nowMs,
        };

  // 主キーの範囲は、Coprocessor には slot ごとの区間を渡す (ヘッダまで決まっているので、行の種類の検査は要らない)。
  const slotSpans = scan.kind === "table_scan" ? scan.slotSpans : undefined;
  return {
    kind: "coprocessor_scan",
    spans: slotSpans ?? scan.spans,
    coprocessorPlan: slotSpans ? { ...coproPlan, exactHeaderMatched: true } : coproPlan,
    fallbackPlan: scan,
    schema: scan.schema,
  };
}

type CoprocessorScan = Extract<PhysicalPlan, { kind: "coprocessor_scan" }>;

/**
 * slot を併合して読む上位 n 件を、そのまま使えるか。
 *
 * 併合では、Region がそれぞれ自分の上位 n 件を選ぶ。どの行まで読むかが Region の分かれ方で変わるので、行の値によって
 * 誤りになりうる式 (`abs(n)`、`json_extract(…)`) を Region で評価すると、同じ文が分かれ方によって誤りになったりならなかったり
 * する (表を読み切る計画は、どの分かれ方でも全部の行を評価する)。
 * - 条件か並びの項が誤りになりうるなら、併合を使わない (undefined)。
 * - 出力の式だけが誤りになりうるなら、射影を Region から外す (unprojected): Region は表の列のまま上位を返し、Worker が
 *   上位 n 件を決めた後で式を評価する。並びが主キーの全列まで決まっているときに限る (その先の項は順を変えない)。
 */
function keyOrderedTopN(
  scan: CoprocessorScan,
  found: { readonly plan: PhysicalPlan } & IndexOrder,
  orderBy: readonly OrderByItem[],
): { readonly unprojected?: { readonly scan: CoprocessorScan; readonly orderBy: OrderByItem[]; readonly project: readonly BoundExpr[] } } | undefined {
  const { filter, project } = scan.coprocessorPlan;
  if (filter && canFail(filter)) return undefined;
  const failing = orderBy.some((o) => canFail(o.expr)) || (project?.some((e) => canFail(e)) ?? false);
  if (!failing) return {};
  const fallback = scan.fallbackPlan;
  const lastKeyTerm = Math.max(...found.readBound!.pkTerms, found.readBound!.rowidTerm ?? -1);
  if (!project || fallback.kind !== "project" || found.presortedKeys !== orderBy.length || lastKeyTerm < 0) return undefined;
  // 主キーまでの項は、射影をそのまま通った表の列である (matchKeyOrder)。その先の項は、行が 1 つに決まった後なので要らない。
  const scanOrder = orderBy.slice(0, lastKeyTerm + 1).map((o) => ({ ...o, expr: project[(o.expr as Extract<BoundExpr, { kind: "col" }>).index]! }));
  const { project: _project, ...unprojected } = (found.plan as CoprocessorScan).coprocessorPlan;
  return {
    unprojected: {
      scan: {
        ...(found.plan as CoprocessorScan),
        coprocessorPlan: { ...unprojected, outputTypes: columnTypesForSchema(fallback.input.schema) },
        fallbackPlan: fallback.input,
        schema: fallback.input.schema,
      },
      orderBy: scanOrder,
      project,
    },
  };
}

type ScanPlan = Extract<LogicalPlan, { kind: "scan" }>;

/** TopN が、下の走査に伝える欲しい並び。走査の論理計画を鍵にして、物理化の間だけ持つ。 */
const ORDER_HINTS = new WeakMap<ScanPlan, OrderHint>();

/** ORDER BY の列が、1 つの表の主キーか、NULL を持てない一意索引の全列を含むか (並びが行を 1 つに決める)。 */
function orderIsTotal(input: LogicalPlan, orderBy: readonly OrderByItem[]): boolean {
  let scan: ScanPlan | null = null;
  const slots = new Set<number>();
  for (const o of orderBy) {
    if (o.expr.kind !== "col" || (o.expr.outerDepth ?? 0) !== 0) continue;
    const at = orderedScanOf(input, o.expr.index);
    if (!at || (scan && at.scan !== scan)) continue;
    scan = at.scan;
    slots.add(at.slotIndex);
  }
  if (!scan) return false;
  const table = scan.table;
  const notNull = (slot: number) => table.columns.find((c) => c.slotIndex === slot)?.notNull === true;
  if (table.pkColumns.length > 0 && table.pkColumns.every((k) => slots.has(k.slotIndex))) return true;
  return table.indexes.some(
    (ix) =>
      ix.kind === "unique" &&
      ix.whereExpr === undefined &&
      indexVisibleToQueries(ix) &&
      ix.keyColumns.every((k) => slots.has(k.slotIndex) && notNull(k.slotIndex)),
  );
}

/** 出力の列 colIdx が、射影をそのまま通って走査の列に行き着くなら、その走査と列。 */
function orderedScanOf(plan: LogicalPlan, colIdx: number): { scan: ScanPlan; slotIndex: number } | null {
  if (plan.kind === "project") {
    const e = plan.exprs[colIdx];
    return e?.kind === "col" && (e.outerDepth ?? 0) === 0 ? orderedScanOf(plan.input, e.index) : null;
  }
  if (plan.kind === "subquery_scan") return orderedScanOf(plan.input, colIdx);
  if (plan.kind !== "scan" || readsFtsIndex(plan)) return null;
  const col = plan.columns[colIdx];
  return col && col.slotIndex >= 0 && col.ftsScore === undefined ? { scan: plan, slotIndex: col.slotIndex } : null;
}

/** 式内のサブクエリに対しても物理計画を添付する (単一汎用ビジタ `mapExpr` 経由)。 */
function attachPhysicalSubqueries(expr: BoundExpr, opts: OptimizeOptions): BoundExpr {
  return mapExpr(expr, (e) => {
    if (e.kind === "scalar_subquery" || e.kind === "exists_subquery" || e.kind === "in_subquery") {
      const physical = optimizeAndPlan(e.query, opts);
      // 内側の列と外側の値の範囲の比較は、外側の値が分かる評価のときに計画し直せば、索引の区間になる。
      const rebind = !opts.disableOptimizations && e.correlated && hasBindableOuterRange(e.query);
      return rebind ? { ...e, physical, rebind } : { ...e, physical };
    }
    return e;
  });
}

function lowerToPhysical(plan: LogicalPlan, opts: OptimizeOptions, underLimit = false): PhysicalPlan {
  const disable = Boolean(opts.disableOptimizations);
  const physExpr = (e: BoundExpr) => attachPhysicalSubqueries(e, opts);

  switch (plan.kind) {
    case "empty":
      return { kind: "empty", schema: plan.schema };

    case "values":
      return {
        kind: "values",
        rows: plan.rows.map((r) => r.map(physExpr)),
        schema: plan.schema,
      };

    case "scan": {
      if (readsFtsIndex(plan)) {
        const residual = combineConjuncts(plan.predicates);
        return {
          kind: "fts_scan",
          table: plan.table,
          columns: plan.columns,
          matches: plan.ftsMatches ?? [],
          ...(plan.ftsContent ? { content: { source: plan.ftsContent, read: plan.ftsReadColumns ?? new Set() } } : {}),
          residualFilter: residual ? physExpr(residual) : undefined,
          schema: plan.schema,
        };
      }
      const access = selectAccessPathForScan(plan, disable, ORDER_HINTS.get(plan));
      const union = disable ? null : indexUnionOf(plan, access);
      if (union) return lowerToPhysical(union, opts, underLimit);
      if (access.kind === "table_scan" || access.kind === "index_scan") {
        const withSub: typeof access = {
          ...access,
          residualFilter: access.residualFilter ? physExpr(access.residualFilter) : undefined,
        };
        return wrapInCoprocessorIfEligible(withSub, opts);
      }
      if (access.kind === "index_lookup") {
        return {
          ...access,
          residualFilter: access.residualFilter ? physExpr(access.residualFilter) : undefined,
        };
      }
      return access;
    }

    case "filter": {
      const input = lowerToPhysical(plan.input, opts, underLimit);
      const pred = physExpr(plan.predicate);
      if (
        !disable &&
        input.kind === "coprocessor_scan" &&
        !input.coprocessorPlan.project &&
        !input.coprocessorPlan.partialAgg &&
        !input.coprocessorPlan.topN &&
        input.coprocessorPlan.limit === undefined &&
        canEvalOnRegion(pred)
      ) {
        const mergedFilter = combineConjuncts(
          input.coprocessorPlan.filter ? [input.coprocessorPlan.filter, pred] : [pred],
        )!;
        return {
          ...input,
          coprocessorPlan: { ...input.coprocessorPlan, filter: mergedFilter },
          fallbackPlan: { kind: "filter", input: input.fallbackPlan, predicate: pred, schema: plan.schema },
        };
      }
      return { kind: "filter", input, predicate: pred, schema: plan.schema };
    }

    case "project": {
      const input = lowerToPhysical(plan.input, opts, underLimit);
      const exprs = plan.exprs.map(physExpr);
      if (
        !disable &&
        input.kind === "coprocessor_scan" &&
        !input.coprocessorPlan.project &&
        !input.coprocessorPlan.partialAgg &&
        !input.coprocessorPlan.topN &&
        input.coprocessorPlan.limit === undefined &&
        exprs.every(canEvalOnRegion)
      ) {
        return {
          ...input,
          coprocessorPlan: {
            ...input.coprocessorPlan,
            project: exprs,
            outputTypes: columnTypesForSchema(plan.schema),
          },
          fallbackPlan: { kind: "project", input: input.fallbackPlan, exprs, schema: plan.schema },
          schema: plan.schema,
        };
      }
      return { kind: "project", input, exprs, schema: plan.schema };
    }

    case "join": {
      const left = lowerToPhysical(plan.left, opts, false);
      const right = lowerToPhysical(plan.right, opts, false);
      const cond = plan.condition ? physExpr(plan.condition) : undefined;

      if (!disable && cond && plan.joinType !== "CROSS") {
        const leftWidth = left.schema.length;
        const leftKeys: BoundExpr[] = [];
        const rightKeys: BoundExpr[] = [];
        const keyCollations: Collation[] = [];
        const keyAffinities: { left: Affinity | null; right: Affinity | null }[] = [];
        const residuals: BoundExpr[] = [];

        for (const c of splitConjuncts(cond)) {
          if (c.kind === "binary" && c.op === "=" && isPushableSimplePred(c)) {
            const lRefs = new Set<number>();
            const rRefs = new Set<number>();
            collectColRefs(c.left, lRefs);
            collectColRefs(c.right, rRefs);
            const lInLeft = lRefs.size > 0 && [...lRefs].every((i) => i < leftWidth);
            const lInRight = lRefs.size > 0 && [...lRefs].every((i) => i >= leftWidth);
            const rInLeft = rRefs.size > 0 && [...rRefs].every((i) => i < leftWidth);
            const rInRight = rRefs.size > 0 && [...rRefs].every((i) => i >= leftWidth);

            if (lInLeft && rInRight) {
              leftKeys.push(c.left);
              rightKeys.push(remapExprCols(c.right, (i) => i - leftWidth));
              keyCollations.push(resolveComparisonCollation(c.left, c.right));
              keyAffinities.push({ left: exprAffinity(c.left), right: exprAffinity(c.right) });
              continue;
            }
            if (lInRight && rInLeft) {
              leftKeys.push(c.right);
              rightKeys.push(remapExprCols(c.left, (i) => i - leftWidth));
              // 照合は書かれた向きのまま決める (左の列が優先、SQLite 7.2)。鍵の左右を入れ替えても変えない。
              keyCollations.push(resolveComparisonCollation(c.left, c.right));
              keyAffinities.push({ left: exprAffinity(c.right), right: exprAffinity(c.left) });
              continue;
            }
          }
          residuals.push(c);
        }

        if (leftKeys.length > 0) {
          const tryLookupRight = (): PhysicalPlan | null =>
            plan.joinType === "FULL" ? null : lookupRightScan(plan.right, right, physExpr, {
              joinType: plan.joinType as "INNER" | "LEFT",
              left,
              leftKeys,
              rightKeys,
              keyCollations,
              keyAffinities,
              residualCondition: combineConjuncts(residuals),
              schema: plan.schema,
            });
          const tryLookupLeftSwapped = (): PhysicalPlan | null => {
            if (
              plan.joinType !== "INNER" ||
              plan.left.kind !== "scan" ||
              readsFtsIndex(plan.left) ||
              left.kind === "empty"
            ) {
              return null;
            }
            const swappedAffinities = keyAffinities.map((a) => ({ left: a.right, right: a.left }));
            const target = selectLookupAccessForJoin(plan.left, leftKeys, keyCollations, swappedAffinities);
            if (!target) return null;
            const rightWidth = right.schema.length;
            const leftRes = combineConjuncts(plan.left.predicates);
            const swappedResiduals = residuals.map((r) =>
              remapExprCols(r, (i) => (i < leftWidth ? i + rightWidth : i - leftWidth)),
            );
            const lookupJoin: PhysicalPlan = {
              kind: "index_lookup_join",
              joinType: "INNER",
              left: right,
              target,
              rightResidualFilter: leftRes ? physExpr(leftRes) : undefined,
              rightFallback: left,
              leftKeys: rightKeys,
              rightKeys: leftKeys,
              keyCollations,
              keyAffinities: swappedAffinities,
              residualCondition: combineConjuncts(swappedResiduals),
              schema: [...right.schema, ...left.schema],
            };
            // 元の列順 `[leftCols, rightCols]` を射影で復元する。
            const restoreExprs: BoundExpr[] = [
              ...left.schema.map(
                (col, i): BoundExpr => ({
                  kind: "col",
                  index: rightWidth + i,
                  affinity: col.affinity,
                  collation: col.collation,
                  name: col.name,
                }),
              ),
              ...right.schema.map(
                (col, i): BoundExpr => ({
                  kind: "col",
                  index: i,
                  affinity: col.affinity,
                  collation: col.collation,
                  name: col.name,
                }),
              ),
            ];
            return { kind: "project", input: lookupJoin, exprs: restoreExprs, schema: plan.schema };
          };

          const leftSelective = isSelectiveOuter(left);
          const rightSelective = isSelectiveOuter(right);
          // 1) 真に選択的な側を優先して外側にする (上位 LIMIT がある場合も非選択左より選択右を優先)。
          if (leftSelective) {
            const p = tryLookupRight();
            if (p) return p;
          }
          if (rightSelective) {
            const p = tryLookupLeftSwapped();
            if (p) return p;
          }
          // 2) どちらも非選択でも上位に有界 LIMIT があれば早期終了のため IndexLookupJoin を試す。
          if (underLimit) {
            const p = tryLookupRight() ?? tryLookupLeftSwapped();
            if (p) return p;
          }
          return {
            kind: "hash_join",
            joinType: plan.joinType,
            // INNER / LEFT でも左が空なら右を一切構築・走査しない (DINF-R1)。FULL は左が空でも右の行を出す。
            lazyBuild: plan.joinType !== "FULL",
            left,
            right,
            leftKeys,
            rightKeys,
            keyCollations,
            keyAffinities,
            residualCondition: combineConjuncts(residuals),
            schema: plan.schema,
          };
        }
      }

      return {
        kind: "nested_loop_join",
        joinType: plan.joinType,
        left,
        right,
        condition: cond,
        schema: plan.schema,
      };
    }

    case "aggregate": {
      const input = lowerToPhysical(plan.input, opts);
      const groupBy = plan.groupBy.map(physExpr);
      const aggregates = plan.aggregates.map((a) => mapAggCallExprs(a, physExpr));
      const bareExprs = plan.bareExprs.map(physExpr);

      // 2 段階 Partial/Final 集約の Coprocessor 押し下げ判定
      // 裸列 (単一 MIN/MAX の勝者行など) も Partial->Final 間で伝播できるため押し下げ可能。
      const canPushPartialAgg =
        !disable &&
        input.kind === "coprocessor_scan" &&
        !input.coprocessorPlan.partialAgg &&
        !input.coprocessorPlan.topN &&
        input.coprocessorPlan.limit === undefined &&
        bareExprs.every(canEvalOnRegion) &&
        groupBy.every(canEvalOnRegion) &&
        aggregates.every((a) => isDecomposableAgg(a) && aggCallExprs(a).every(canEvalOnRegion));

      if (canPushPartialAgg) {
        const partialSchema: readonly OutputColumn[] = plan.schema;
        const partialCopro: PhysicalPlan = {
          kind: "coprocessor_scan",
          spans: input.spans,
          coprocessorPlan: {
            ...input.coprocessorPlan,
            partialAgg: {
              groupBy,
              groupCollations: plan.groupCollations,
              aggregates,
              bareExprs,
              hasGroupBy: plan.hasGroupBy,
            },
            outputTypes: columnTypesForSchema(partialSchema),
          },
          fallbackPlan: input.fallbackPlan,
          schema: partialSchema,
        };
        return {
          kind: "hash_agg",
          input: partialCopro,
          groupBy,
          groupCollations: plan.groupCollations,
          aggregates,
          bareExprs,
          hasGroupBy: plan.hasGroupBy,
          mode: "final",
          schema: plan.schema,
        };
      }

      return {
        kind: "hash_agg",
        input,
        groupBy,
        groupCollations: plan.groupCollations,
        aggregates,
        bareExprs,
        hasGroupBy: plan.hasGroupBy,
        mode: "full",
        schema: plan.schema,
      };
    }

    case "sort": {
      const input = lowerToPhysical(plan.input, opts);
      const orderBy: OrderByItem[] = plan.orderBy.map((o) => ({ ...o, expr: physExpr(o.expr) }));
      return { kind: "sort", input, orderBy, schema: plan.schema };
    }

    case "limit": {
      const limitExpr = physExpr(plan.limit);
      const offsetExpr = plan.offset ? physExpr(plan.offset) : undefined;

      // Sort + 定数非負 Limit/Offset -> TopN 融合 (+ 可能なら Coprocessor へ局所 TopN 押し下げ)
      if (
        !disable &&
        plan.input.kind === "sort" &&
        limitExpr.kind === "literal" &&
        limitExpr.value !== null &&
        limitExpr.value.tag === "int" &&
        limitExpr.value.value >= 0n &&
        limitExpr.value.value <= 1_000_000n &&
        (offsetExpr === undefined ||
          (offsetExpr.kind === "literal" &&
            offsetExpr.value !== null &&
            offsetExpr.value.tag === "int" &&
            offsetExpr.value.value >= 0n &&
            offsetExpr.value.value <= 1_000_000n))
      ) {
        const limitNum = Number(limitExpr.value.value);
        const offsetNum =
          offsetExpr && offsetExpr.kind === "literal" && offsetExpr.value?.tag === "int"
            ? Number(offsetExpr.value.value)
            : 0;
        const orderBy: OrderByItem[] = plan.input.orderBy.map((o) => ({
          ...o,
          expr: physExpr(o.expr),
        }));

        const primary = orderBy[0];
        // 最初の ORDER BY の列を持つ走査に、欲しい並びを伝える。その並びで読める索引があれば、LIMIT の行数で止まれる
        // (`ORDER BY created_at DESC LIMIT 20` が、表を読み切って上位を選ぶのをやめる)。
        // 索引の順に読むと、並びの等しい行は索引の順 (その後ろの列と主キーの順) で出てくる。表を読んで並べ替える計画
        // (分散問い合わせを含む) と違う行を取らないのは、並びが行を 1 つに決めるときだけなので、そのときだけ伝える。
        // 1 つの表を読む並べ替えは、主キーの項が足されている (tie-order.ts) ので、いつも 1 つに決まる。
        const orderedScan =
          primary?.expr.kind === "col" &&
          (primary.expr.outerDepth ?? 0) === 0 &&
          !(primary.dir === "ASC" && primary.nulls === "LAST") &&
          !(primary.dir === "DESC" && primary.nulls === "FIRST") &&
          (plan.input.anyOrderAmongTies || orderIsTotal(plan.input.input, orderBy))
            ? orderedScanOf(plan.input.input, primary.expr.index)
            : null;
        if (orderedScan) ORDER_HINTS.set(orderedScan.scan, { slotIndex: orderedScan.slotIndex, collation: primary!.collation });
        const sortChild = lowerToPhysical(plan.input.input, opts);
        if (orderedScan) ORDER_HINTS.delete(orderedScan.scan);

        const primaryColOrder =
          primary && primary.expr.kind === "col" && (primary.expr.outerDepth ?? 0) === 0
            ? {
                colIdx: primary.expr.index,
                dir: primary.dir,
                collation: primary.collation,
                nulls: primary.nulls,
                topKHint: limitNum + offsetNum,
              }
            : null;
        const columnOrder = columnOrderPrefix(orderBy);
        const top: TopHint = { topKHint: limitNum + offsetNum, totalKeys: orderBy.length, opts };

        // 宣言した主キーの順の上位 n 件で、条件がほかの列を見る: 主キーの項目を束で読み、行を引いて条件に当てる。
        const viaEntries = keyEntriesOverTableScan(sortChild, columnOrder, top);
        if (viaEntries) {
          return { kind: "top_n", input: viaEntries, orderBy, limit: limitNum, offset: offsetNum, primaryKeyPresorted: true, presortedKeys: orderBy.length, schema: plan.schema };
        }

        if (
          sortChild.kind === "coprocessor_scan" &&
          !sortChild.coprocessorPlan.partialAgg &&
          !sortChild.coprocessorPlan.topN &&
          sortChild.coprocessorPlan.limit === undefined &&
          orderBy.every((o) => canEvalOnRegion(o.expr))
        ) {
          const regionCap = limitNum + offsetNum;
          const found = tryPushIndexOrderToScan(sortChild, columnOrder, top);
          const merged = found?.readBound ? keyOrderedTopN(sortChild, found, orderBy) : undefined;
          if (merged?.unprojected) {
            // 誤りになりうる出力の式は、Worker が上位 n 件を決めてから、返す行についてだけ評価する。
            const { scan, orderBy: scanOrder, project } = merged.unprojected;
            const topN = { orderBy: scanOrder, limit: regionCap, primaryKeyPresorted: true, presortedKeys: scanOrder.length };
            return {
              kind: "project",
              input: {
                kind: "top_n",
                input: { ...scan, coprocessorPlan: { ...scan.coprocessorPlan, topN }, unrecordedReads: true },
                orderBy: scanOrder,
                limit: limitNum,
                offset: offsetNum,
                readBound: found!.readBound,
                schema: scan.schema,
              },
              exprs: project,
              schema: plan.schema,
            };
          }
          // 併合を使えない (誤りになりうる式を、Region ごとに違う行で評価することになる) なら、表を読んで上位を選ぶ。
          const idxOriented = found?.readBound && !merged ? null : found;
          const baseCopro = (idxOriented?.plan ?? sortChild) as Extract<
            PhysicalPlan,
            { kind: "coprocessor_scan" }
          >;
          const presorted = idxOriented
            ? { primaryKeyPresorted: true, presortedKeys: idxOriented.presortedKeys }
            : {};
          // slot を併合する走査は、Region ごとの答えだけが並んでいる。Worker の上位 n 件は、全部の Region の答えから選び、
          // 答えを決めた範囲だけを読取集合に載せる (走査は自分では載せない)。
          const readBound = idxOriented?.readBound;
          const pushed: PhysicalPlan = {
            ...baseCopro,
            coprocessorPlan: {
              ...baseCopro.coprocessorPlan,
              topN: {
                orderBy,
                limit: regionCap,
                ...presorted,
              },
            },
            fallbackPlan: baseCopro.fallbackPlan,
            ...(readBound ? { unrecordedReads: true } : {}),
          };
          return {
            kind: "top_n",
            input: pushed,
            orderBy,
            limit: limitNum,
            offset: offsetNum,
            ...(readBound ? { readBound } : presorted),
            schema: plan.schema,
          };
        }

        if (primaryColOrder) {
          const ftsPushed = tryPushFtsScoreOrder(sortChild, primaryColOrder.colIdx, {
            dir: primaryColOrder.dir,
            collation: primaryColOrder.collation,
            nulls: primaryColOrder.nulls,
            topKHint: primaryColOrder.topKHint,
          });
          if (ftsPushed) {
            return {
              kind: "top_n",
              input: ftsPushed,
              orderBy,
              limit: limitNum,
              offset: offsetNum,
              primaryKeyPresorted: true,
              schema: plan.schema,
            };
          }
          const idxPushed = tryPushIndexOrderToScan(sortChild, columnOrder, top);
          if (idxPushed && !idxPushed.readBound) {
            return {
              kind: "top_n",
              input: idxPushed.plan,
              orderBy,
              limit: limitNum,
              offset: offsetNum,
              primaryKeyPresorted: true,
              presortedKeys: idxPushed.presortedKeys,
              schema: plan.schema,
            };
          }
        }

        return {
          kind: "top_n",
          input: sortChild,
          orderBy,
          limit: limitNum,
          offset: offsetNum,
          schema: plan.schema,
        };
      }

      const hasBoundedLimit =
        limitExpr.kind === "literal" &&
        limitExpr.value !== null &&
        limitExpr.value.tag === "int" &&
        limitExpr.value.value >= 0n &&
        limitExpr.value.value <= 1_000_000n;
      const input = lowerToPhysical(plan.input, opts, hasBoundedLimit);
      // 単純定数 LIMIT (+ OFFSET) は各 Region Coprocessor にも上限を押し下げ、余分な走査を省く。
      if (
        !disable &&
        input.kind === "coprocessor_scan" &&
        !input.coprocessorPlan.partialAgg &&
        !input.coprocessorPlan.topN &&
        input.coprocessorPlan.limit === undefined &&
        limitExpr.kind === "literal" &&
        limitExpr.value !== null &&
        limitExpr.value.tag === "int" &&
        limitExpr.value.value >= 0n &&
        limitExpr.value.value <= 1_000_000n &&
        (offsetExpr === undefined ||
          (offsetExpr.kind === "literal" &&
            offsetExpr.value !== null &&
            offsetExpr.value.tag === "int" &&
            offsetExpr.value.value >= 0n &&
            offsetExpr.value.value <= 1_000_000n))
      ) {
        const limitNum = Number(limitExpr.value.value);
        const offsetNum =
          offsetExpr && offsetExpr.kind === "literal" && offsetExpr.value?.tag === "int"
            ? Number(offsetExpr.value.value)
            : 0;
        const pushed: PhysicalPlan = {
          ...input,
          coprocessorPlan: {
            ...input.coprocessorPlan,
            limit: limitNum + offsetNum,
          },
        };
        return {
          kind: "limit",
          input: pushed,
          limit: limitExpr,
          offset: offsetExpr,
          schema: plan.schema,
        };
      }
      return {
        kind: "limit",
        input,
        limit: limitExpr,
        offset: offsetExpr,
        schema: plan.schema,
      };
    }

    case "distinct":
      return {
        kind: "distinct",
        input: lowerToPhysical(plan.input, opts),
        ...(plan.keyCount !== undefined ? { keyCount: plan.keyCount } : {}),
        schema: plan.schema,
      };

    case "compound":
      return {
        kind: "compound",
        op: plan.op,
        left: lowerToPhysical(plan.left, opts),
        right: lowerToPhysical(plan.right, opts),
        schema: plan.schema,
      };

    case "subquery_scan":
      return lowerToPhysical(plan.input, opts, underLimit);

    case "shared": {
      const { uses: _uses, ref: _ref, always: _always, ...shared } = plan;
      return { ...shared, input: lowerToPhysical(plan.input, opts) };
    }

    case "semi_join": {
      const { joinType, leftKeys, rightKeys, keyCollations, keyAffinities, schema } = plan;
      const left = lowerToPhysical(plan.left, opts);
      const right = lowerToPhysical(plan.right, opts);
      const residualCondition = plan.residual ? physExpr(plan.residual) : undefined;
      const keys = { left, leftKeys, rightKeys, keyCollations, keyAffinities, residualCondition, schema };
      // 外側が絞れているか、上位の LIMIT で早く止まるなら、内側は要る行だけを索引で引く (INNER / LEFT と同じ判断)。
      if (!disable && joinType !== "ANTI_NULL_AWARE" && (underLimit || isSelectiveOuter(left))) {
        const lookup = lookupRightScan(plan.right, right, physExpr, { ...keys, joinType });
        if (lookup) return lookup;
      }
      return { kind: "hash_join", joinType, lazyBuild: true, right, ...keys };
    }

    case "table_func":
      return {
        ...plan,
        input: lowerToPhysical(plan.input, opts, underLimit),
        args: plan.args.map(physExpr),
        ...(plan.condition ? { condition: physExpr(plan.condition) } : {}),
      };

    case "window":
      return {
        kind: "window",
        input: lowerToPhysical(plan.input, opts),
        calls: plan.calls.map((c) => mapWindowCallExprs(c, physExpr)),
        schema: plan.schema,
      };

    case "working_scan":
      return plan;

    case "recursive": {
      const { input, arms, orderBy, limit, offset, ...rest } = plan;
      return {
        ...rest,
        input: lowerToPhysical(input, opts),
        arms: arms.map((a) => reuseAcrossSteps(lowerToPhysical(a, opts))),
        ...(orderBy ? { orderBy: orderBy.map((o) => ({ ...o, expr: physExpr(o.expr) })) } : {}),
        ...(limit ? { limit: physExpr(limit) } : {}),
        ...(offset ? { offset: physExpr(offset) } : {}),
      };
    }
  }
}

/** 論理計画を最適化し、実行可能な PhysicalPlan を生成する。 */
export function optimizeAndPlan(
  plan: LogicalPlan,
  opts: OptimizeOptions = {},
): PhysicalPlan {
  const optimized = optimizeLogicalPlan(plan, opts);
  return lowerToPhysical(optimized, opts);
}
