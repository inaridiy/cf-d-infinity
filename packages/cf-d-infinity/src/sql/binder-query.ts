// SELECT / FROM / JOIN / CTE / Compound / 集約リライト / 統一 ORDER BY バインダ。
//
// 設計原則 (規則 1):
// - 集約クエリも非集約クエリも単一の `bindExpr` で式をバインドし、集約クエリのみ後段パス
//   `rewriteForAggregateOutput` (`mapExprTopDown`) で `LogicalAggregate` 出力スロットへ写像する。
// - `SELECT DISTINCT` と通常 `SELECT` (および集約/非集約) で `ORDER BY` 解決を単一関数
//   `applyProjectionDistinctOrderLimit` に統一し、`SELECT DISTINCT a AS col1 FROM t ORDER BY a` や
//   `ORDER BY t.a`・非選択列 ORDER BY を SQLite 互換で一貫処理する。

import { SqlError, UnsupportedError } from "../errors";
import { asciiFold, sqlInt, type Collation } from "../value";
import {
  BindState,
  FtsCollector,
  astContainsAggregate,
  bindExpr,
  ordinal,
  defaultColumnNameForAst,
  extractKeywords,
  ftsRefOrdinal,
  isFtsRefIndex,
  isPureFtsConstExpr,
  parseCollationName,
  parseDirection,
  parseSortSpec,
  noteName,
  resolveScopeColumnInScope,
  resultColumnName,
  unwrapSchemaObject,
  type AggCollector,
  type BindScope,
  type NameSource,
  type QueryBinderHooks,
  type RowidSource,
  type ScopeColumn,
  type SelectAlias,
} from "./binder-scope";
import {
  colRefPreserving,
  exprCollation,
  exprEquals,
  mapAggCallExprs,
  mapExpr,
  mapExprTopDown,
  someExpr,
  type BoundExpr,
} from "./expr-ir";
import { bindFtsContent, isExternalContent, scanFtsContent } from "./fts-content";
import { bindWithClause } from "./binder-cte";
import { JSON_EACH_COLUMNS, JSON_EACH_ROWID, JSON_EACH_VISIBLE_COLUMNS, JSON_TABLE_FUNCS } from "./json";
import { bindJoin, hasRightJoin, pragmaArgEquals, starColumnExpr, type BoundFromResult, type FromContext } from "./binder-join";
import type { Node } from "./parser";
import {
  colRefOfOutput,
  derivedTableColumns,
  mapPlanExprsAtDepth,
  mapWindowCallExprs,
  outputColumnOf,
  type CompoundOp,
  type JoinType,
  type LogicalPlan,
  type OrderByItem,
  type OutputColumn,
  type ScanColumnSpec,
  type WindowCall,
} from "./plan";
import { dropJsonSubtype } from "./json-subtype";
import { isSchemaTable } from "./pragma";
import { catalogRelation, type CatalogRelation } from "./schema-relations";
import { bindView } from "./views";
import {
  astContainsWindow,
  collectNamedWindows,
  isWindowRefIndex,
  windowRefOrdinal,
  type WindowCollector,
} from "./binder-window";

// ---- 1. FROM / JOIN バインディング ----

/** 表か CTE を読む計画。`ref` は名前の節で、スキーマ名が付けば (`main.t`) 同じ名前の CTE は見えない。 */
export function bindTableRefToScan(
  ref: Node,
  alias: string,
  state: BindState,
  outerScopes: readonly BindScope[],
): LogicalPlan {
  const { schema: schemaName, name: tableName } = unwrapSchemaObject(ref);
  const folded = asciiFold(tableName);
  const cte = schemaName === undefined ? state.ctes.get(folded) : undefined;
  if (cte) return cte.bindReference(ref, alias, outerScopes);
  const table = state.catalog.tablesByFoldedName.get(folded);
  const view = table ? undefined : state.catalog.viewsByFoldedName?.get(folded);
  if (view) {
    const input = bindView(view, state);
    return { kind: "subquery_scan", input, alias, schema: derivedTableColumns(input, alias) };
  }
  if (!table) {
    // 引数のない表値関数は、SQLite では WHERE の `json = ...` から引数を取る。
    if (JSON_TABLE_FUNCS.has(folded)) throw new UnsupportedError(`table-valued function ${tableName} without arguments`);
    // `x IN 表名` は列の数だけを見る。どのカタログの表も 1 列ではないか、引数を取るので、見える列だけを渡せば足りる。
    const relation = catalogRelation(tableName, alias, state.catalog);
    if (relation) return visibleRelationPlan(relation);
    // SQLite は、VIEW の中の名前を定義のあるスキーマで引くので、ないときの文言にスキーマの名前が付く。
    const prefix = schemaName !== undefined ? `${schemaName}.` : state.views.length > 0 ? "main." : "";
    throw new SqlError(`no such table: ${prefix}${tableName}`);
  }
  const columns: ScanColumnSpec[] = table.columns.map((c) => ({
    slotIndex: c.slotIndex,
    columnId: c.columnId,
    name: c.name,
    affinity: c.affinity,
    collation: c.collation,
    isRowid: table.rowidMode === "ipk" && table.pkColumns[0]?.columnId === c.columnId,
  }));
  // hidden_rowid 表はスロット 0 を末尾に不変確保しておき、JOIN 後の列オフセットずれを防ぐ。
  if (table.rowidMode === "hidden_rowid") {
    columns.push({
      slotIndex: 0,
      columnId: 0,
      name: "__hidden_rowid",
      affinity: "INTEGER",
      collation: "BINARY",
      isRowid: true,
    });
  }
  const schema: OutputColumn[] = columns.map((c) => ({
    name: c.name,
    tableName: alias,
    affinity: c.affinity,
    collation: c.collation,
    hasCollation: true,
  }));
  return {
    kind: "scan",
    tableId: table.tableId,
    tableName: table.name,
    alias,
    table,
    columns,
    predicates: [],
    schema,
  };
}

/** カタログの表の、利用者に見える列だけの計画。 */
function visibleRelationPlan({ plan, width }: CatalogRelation): LogicalPlan {
  const schema = plan.schema.slice(0, width);
  return { kind: "project", input: plan, exprs: schema.map((c, i) => colRefOfOutput(i, c)), schema };
}

/** カタログの表 (`sqlite_master`・`pragma_table_info('t')`) を FROM の項目として束縛する。 */
function bindCatalogRelation(relation: CatalogRelation, alias: string, outerScopes: readonly BindScope[]): BoundFromResult {
  const tableAlias = asciiFold(alias);
  const columns = relation.plan.schema.slice(0, relation.width).map(
    (c, index): ScopeColumn => ({
      tableAlias,
      origTableName: alias,
      colName: asciiFold(c.name),
      origColName: c.name,
      index,
      affinity: c.affinity,
      collation: c.collation,
    }),
  );
  return {
    plan: relation.plan,
    scope: { columns, rowidSources: [{ tableAlias, materialize: () => relation.width }], outerScopes },
  };
}

/** FROM の項 (表・CTE・副問い合わせ・結合) を束縛する。`context` は FROM の全体に関わる事柄。 */
export function bindFromItem(
  node: Node,
  state: BindState,
  outerScopes: readonly BindScope[],
  context: FromContext = { rightJoins: hasRightJoin(node) },
): BoundFromResult {
  if (node.type === "indexed_table" || node.type === "not_indexed_table") {
    return bindFromItem(node.table, state, outerScopes, context);
  }

  if (node.type === "join_expr") {
    const left = bindFromItem(node.left, state, outerScopes, context);
    const tableFunc = tableFuncCallOf(node.right);
    const right = tableFunc
      ? bindTableFunc(tableFunc.call, tableFunc.alias, state, { ...left.scope, outerScopes })
      : bindFromItem(node.right, state, outerScopes, context);
    return bindJoin(node, left, right, state, outerScopes, context);
  }

  let aliasName: string | undefined;
  let source = node;
  if (source.type === "alias") {
    aliasName = source.alias.name as string;
    source = source.expr;
  }

  if (source.type === "paren_expr") {
    const inner = source.expr;
    if (inner.type === "select_stmt" || inner.type === "compound_select_stmt") {
      const subPlan = bindQueryNode(inner, state, outerScopes);
      const effectiveAlias = aliasName ?? "";
      const wrapped: LogicalPlan = {
        kind: "subquery_scan",
        input: dropJsonSubtype(subPlan),
        alias: effectiveAlias,
        schema: derivedTableColumns(subPlan, effectiveAlias || undefined),
      };
      const cols: ScopeColumn[] = wrapped.schema.map((c, idx) => ({
        tableAlias: asciiFold(effectiveAlias),
        origTableName: effectiveAlias || undefined,
        colName: asciiFold(c.name),
        origColName: c.name,
        index: idx,
        affinity: c.affinity,
        collation: c.collation,
      }));
      return {
        plan: wrapped,
        scope: { columns: cols, rowidSources: [], outerScopes },
      };
    }
    return bindFromItem(inner, state, outerScopes, context);
  }

  const tableFunc = tableFuncCallOf(node);
  if (tableFunc) {
    return bindTableFunc(tableFunc.call, tableFunc.alias, state, { columns: [], rowidSources: [], outerScopes });
  }

  const { name } = unwrapSchemaObject(source);
  const effectiveAlias = aliasName ?? name;
  const folded = asciiFold(name);
  if (!state.ctes.has(folded) && !state.catalog.tablesByFoldedName.has(folded)) {
    const relation = catalogRelation(name, effectiveAlias, state.catalog);
    if (relation) return bindCatalogRelation(relation, effectiveAlias, outerScopes);
  }
  let plan = bindTableRefToScan(source, effectiveAlias, state, outerScopes);
  const foldedAlias = asciiFold(effectiveAlias);
  const cols: ScopeColumn[] = [];
  const rowidSources: RowidSource[] = [];

  if (plan.kind === "scan") {
    const { tableId } = plan;
    const nameSource = (columnId: number): NameSource => ({ tableId, columnId, named: aliasName === undefined });
    state.names?.table(source.type === "member_expr" ? source.property : source, tableId);
    const ftsSourceId = plan.table.fts ? state.allocFtsSourceId() : undefined;
    if (ftsSourceId !== undefined) {
      plan = { ...plan, ftsSourceId, ...(isExternalContent(plan.table) ? { ftsReadColumns: new Set<number>() } : {}) };
    }
    let ftsColCursor = 0;
    for (let idx = 0; idx < plan.columns.length; idx++) {
      const sc = plan.columns[idx]!;
      if (sc.isRowid && plan.table.rowidMode === "hidden_rowid") {
        const rowidIdx = idx;
        rowidSources.push({
          source: nameSource(0),
          tableAlias: foldedAlias,
          materialize: () => rowidIdx,
        });
        continue;
      }
      const ftsColumnIndex = ftsSourceId !== undefined ? ftsColCursor++ : undefined;
      cols.push({
        source: nameSource(sc.columnId),
        tableAlias: foldedAlias,
        origTableName: effectiveAlias,
        colName: asciiFold(sc.name),
        origColName: sc.name,
        index: idx,
        affinity: sc.affinity,
        collation: sc.collation,
        ...(ftsSourceId !== undefined ? { ftsSourceId, ftsColumnIndex } : {}),
        ...(plan.ftsReadColumns ? { ftsReadColumns: plan.ftsReadColumns } : {}),
      });
    }
    if (ftsSourceId !== undefined) {
      // 隠し列は宣言した列ではないので、名前を控えるときは修飾の表の名前だけが効くように、列の番号を -1 にする。
      // エイリアス d が付いても隠し表名列は宣言表名のまま (`docs MATCH ?` / `d.docs MATCH ?` / `bm25(d.docs)`)。
      cols.push({
        source: nameSource(-1),
        tableAlias: foldedAlias,
        origTableName: effectiveAlias,
        colName: asciiFold(plan.table.name),
        origColName: plan.table.name,
        index: -101,
        affinity: null,
        collation: "BINARY",
        hiddenFromStar: true,
        ftsHidden: "table",
        ftsSourceId,
      });
      cols.push({
        source: nameSource(-1),
        tableAlias: foldedAlias,
        origTableName: effectiveAlias,
        colName: "rank",
        origColName: "rank",
        index: -102,
        affinity: null,
        collation: "BINARY",
        hiddenFromStar: true,
        ftsHidden: "rank",
        ftsSourceId,
      });
    }
    if (plan.table.rowidMode === "ipk") {
      const pkColId = plan.table.pkColumns[0]!.columnId;
      const pkIdx = plan.columns.findIndex((c) => c.columnId === pkColId);
      rowidSources.push({
        source: nameSource(pkColId),
        tableAlias: foldedAlias,
        materialize: () => pkIdx,
      });
    }
  } else {
    // 作業表の最後の列は、行の出どころを運ぶ内部の列で、名前では見えない。
    const visible = plan.kind === "working_scan" ? plan.schema.length - 1 : plan.schema.length;
    for (let idx = 0; idx < visible; idx++) {
      const c = plan.schema[idx]!;
      cols.push({
        tableAlias: foldedAlias,
        origTableName: effectiveAlias,
        colName: asciiFold(c.name),
        origColName: c.name,
        index: idx,
        affinity: c.affinity,
        collation: c.collation,
      });
    }
  }

  return {
    plan,
    scope: { columns: cols, rowidSources, outerScopes },
  };
}

/** FROM の項が表値関数の呼び出しなら、その呼び出しと別名。 */
function tableFuncCallOf(node: Node): { call: Node; alias?: string } | null {
  if (node.type === "func_call") return { call: node };
  if (node.type === "alias" && node.expr.type === "func_call") return { call: node.expr, alias: node.alias.name as string };
  return null;
}

/**
 * 表の形の PRAGMA (`pragma_table_info(m.name)`) を束縛する。全ての表についての答えを並べた計画に、`arg の列 = 引数 COLLATE NOCASE`
 * を掛ける。引数が左の表の列を指すなら、掛けるのは結合の条件になる。
 */
function bindPragmaFunc(name: string, args: readonly Node[], alias: string, state: BindState, scope: BindScope): BoundFromResult {
  if (state.ctes.has(asciiFold(name)) || state.catalog.tablesByFoldedName.has(asciiFold(name))) throw new SqlError(`'${name}' is not a function`);
  const known = catalogRelation(name, alias, state.catalog, args.length > 0);
  if (!known) throw new SqlError(isSchemaTable(name) ? `'${name}' is not a function` : `no such table: ${name}`);
  if (args.length > 2) throw new SqlError(`too many arguments on ${name}() - max 2`);
  const [arg, schemaArg] = args;
  let relation = known;
  if (schemaArg) {
    // 2 番目の引数はスキーマの名前。main のほかは、何も持たない temp だけがある。
    if (schemaArg.type !== "string_literal") throw new UnsupportedError(`a schema argument of ${name}() that is not a string literal`);
    const folded = asciiFold(schemaArg.value as string);
    if (folded !== "main" && folded !== "temp") throw new SqlError(`unknown database '${schemaArg.value}'`);
    if (folded === "temp") relation = { ...known, plan: { kind: "empty", schema: known.plan.schema } };
  }
  const bound = bindCatalogRelation(relation, alias, scope.outerScopes);
  if (!arg || relation.argIndex === undefined) return bound;
  const value = bindExpr(arg, scope, state, { allowAgg: false });
  if (refersToLeft(value)) return { ...bound, lateral: { kind: "on", argColumn: relation.argIndex, value } };
  const { plan } = bound;
  return { ...bound, plan: { kind: "filter", input: plan, predicate: pragmaArgEquals(relation.argIndex, value), schema: plan.schema } };
}

/** 表値関数の引数が、FROM の中でこれより左の表の列を指し得るか。副問い合わせの中が指すかは調べない。 */
const refersToLeft = (arg: BoundExpr): boolean => someExpr(arg, (e) => (e.kind === "col" && (e.outerDepth ?? 0) === 0) || "query" in e);

/**
 * 表値関数をバインドする。引数は scope (FROM の中でこれより左の表) の列を指せる。
 */
function bindTableFunc(call: Node, alias: string | undefined, state: BindState, scope: BindScope): BoundFromResult {
  const rawName = unwrapSchemaObject(call.name).name;
  const func = asciiFold(rawName);
  const items = (call.args?.expr.args.items ?? []) as Node[];
  if (!JSON_TABLE_FUNCS.has(func)) return bindPragmaFunc(rawName, items, alias ?? rawName, state, scope);
  if (items.length > 2) throw new SqlError(`too many arguments on ${func}() - max 2`);
  if (items.length === 0) throw new UnsupportedError(`table-valued function ${rawName} without arguments`);
  const args = items.map((it) => bindExpr(it, scope, state, { allowAgg: false }));
  // 左の列を指し得るなら、左の行ごとに評価する (指さない副問い合わせの結果は使い回される)。
  const lateral = args.some(refersToLeft);

  const effectiveAlias = alias ?? rawName;
  const names = [...JSON_EACH_COLUMNS, "rowid"];
  // SQLite の宣言には型がないので、列の親和性は BLOB である。
  const schema: OutputColumn[] = names.map((name) => ({ name, tableName: effectiveAlias, affinity: "BLOB", collation: "BINARY", hasCollation: true }));
  const cols = schema.slice(0, JSON_EACH_ROWID).map(
    (c, index): ScopeColumn => ({
      tableAlias: asciiFold(effectiveAlias),
      origTableName: effectiveAlias,
      colName: c.name,
      origColName: c.name,
      index,
      affinity: c.affinity,
      collation: c.collation,
      ...(index >= JSON_EACH_VISIBLE_COLUMNS ? { hiddenFromStar: true, declaredHidden: true } : {}),
    }),
  );
  return {
    plan: {
      kind: "table_func",
      input: { kind: "values", rows: [[]], schema: [] },
      func,
      args,
      joinType: "INNER",
      columns: names.map((_, i) => i),
      schema,
    },
    scope: {
      columns: cols,
      rowidSources: [{ tableAlias: asciiFold(effectiveAlias), materialize: () => JSON_EACH_ROWID }],
      outerScopes: scope.outerScopes,
    },
    ...(lateral ? { lateral: { kind: "input" } } : {}),
  };
}

// ---- 2. ORDER BY / LIMIT 共通ヘルパ ----

/** 複合問い合わせの腕 1 つの、ORDER BY の項と突き合わせる出力の式。 */
export interface CompoundArm {
  readonly exprs: readonly BoundExpr[];
  /** AS で付けた名前 → 位置。 */
  readonly aliases: ReadonlyMap<string, number>;
  /** 項をこの腕の FROM のスコープで束縛する。 */
  readonly bindTerm: (node: Node) => BoundExpr;
}

/**
 * 複合問い合わせの ORDER BY (SQLite の resolveCompoundOrderBy)。項は結果の列のどれかでなければならない: 番号、または左の
 * 腕から順に見て、AS の名前か出力の式と同じもの。照合は項の COLLATE、無ければ結果の列のもの。
 */
export function bindCompoundOrderBy(
  orderByNode: Node,
  arms: readonly CompoundArm[],
  schema: readonly OutputColumn[],
): OrderByItem[] {
  return (orderByNode.specifications.items as Node[]).map((spec, i) => {
    const { rawExpr, dir, nulls } = parseSortSpec(spec);
    let term = rawExpr;
    let collation: Collation | undefined;
    for (;;) {
      if (term.type === "paren_expr" && term.expr.type !== "select_stmt" && term.expr.type !== "compound_select_stmt") {
        term = term.expr;
      } else if (term.type === "binary_expr" && extractKeywords(term.operator)[0] === "COLLATE") {
        collation ??= parseCollationName(term.right.name);
        term = term.left;
      } else break;
    }
    const at = compoundOrderTerm(term, i, arms, schema.length);
    const col = schema[at]!;
    return { expr: colRefOfOutput(at, col), dir, collation: collation ?? col.collation, ...(nulls ? { nulls } : {}) };
  });
}

function compoundOrderTerm(term: Node, i: number, arms: readonly CompoundArm[], width: number): number {
  // 符号の付いた整数も番号として読む (範囲外の誤りになる)。
  let digits = term;
  let sign = 1;
  while (digits.type === "prefix_op_expr" && (digits.operator === "-" || digits.operator === "+")) {
    if (digits.operator === "-") sign = -sign;
    digits = digits.expr;
  }
  if (digits.type === "number_literal" && /^[\d_]+$/.test(digits.text)) {
    const pos = sign * Number.parseInt(String(digits.text).replaceAll("_", ""), 10);
    if (pos >= 1 && pos <= width) return pos - 1;
    throw new SqlError(`${ordinal(i + 1)} ORDER BY term out of range - should be between 1 and ${width}`);
  }
  for (const arm of arms) {
    const named = term.type === "identifier" ? arm.aliases.get(asciiFold(term.name)) : undefined;
    if (named !== undefined) return named;
    let bound: BoundExpr;
    try {
      bound = arm.bindTerm(term);
    } catch (e) {
      // この腕からは見えない名前。別の腕の出力かもしれない。
      if (e instanceof SqlError) continue;
      throw e;
    }
    const at = arm.exprs.findIndex((e) => exprEquals(e, bound));
    if (at >= 0) return at;
  }
  throw new SqlError(`${ordinal(i + 1)} ORDER BY term does not match any column in the result set`);
}

/** DML の ORDER BY 解決 (番号指定 + 任意式)。 */
export function bindSimpleOrderByClause(
  orderByNode: Node,
  bindTermExpr: (exprNode: Node) => BoundExpr,
  outputSchema: readonly OutputColumn[],
): OrderByItem[] {
  const items = orderByNode.specifications.items as Node[];
  return items.map((spec) => {
    const { rawExpr, dir, nulls } = parseSortSpec(spec);
    let bound: BoundExpr;
    if (rawExpr.type === "number_literal") {
      const cleaned = String(rawExpr.text).replaceAll("_", "");
      if (!/^\d+$/.test(cleaned)) {
        throw new SqlError(`ORDER BY term out of range: ${rawExpr.text}`);
      }
      const pos = Number.parseInt(cleaned, 10);
      if (pos < 1 || pos > outputSchema.length) {
        throw new SqlError(
          `1st ORDER BY term out of range - should be between 1 and ${outputSchema.length}`,
        );
      }
      bound = colRefOfOutput(pos - 1, outputSchema[pos - 1]!);
    } else {
      bound = bindTermExpr(rawExpr);
    }
    return {
      expr: bound,
      dir,
      collation: exprCollation(bound),
      ...(nulls ? { nulls } : {}),
    };
  });
}

export function bindLimitClause(
  limitNode: Node,
  scope: BindScope,
  state: BindState,
): { limit: BoundExpr; offset?: BoundExpr } {
  const limit = bindExpr(limitNode.count, scope, state, { allowAgg: false });
  const offset = limitNode.offset
    ? bindExpr(limitNode.offset, scope, state, { allowAgg: false })
    : undefined;
  return { limit, offset };
}

// ---- 3. 集約後段リライトパス (`BoundExpr` 汎用ビジタによる単一パス) ----

/**
 * 単一 `bindExpr` が生成した集約クエリ内の `BoundExpr` を、
 * `LogicalAggregate` の出力スロット (`[...groupBy, ...aggregates, ...bareExprs]`) 参照へ書き換える。
 * - 負インデックス `-(aggIdx + 1)` → `groupBy.length + aggIdx`
 * - `groupByExprs[g]` と構造一致する部分式 → `g` (親和性・照合はその式のものを引き継ぐ)
 * - 残る現在スコープの裸列参照 → `bareExprs` に登録し `groupBy.length + aggCount + bareIdx`
 * - 相関副問い合わせの中の、集約の段の列への外側参照 (副問い合わせの深さ k で `outerDepth === k`) も同じ規則で
 *   書き換える。副問い合わせは集約の後の行を外側の行として評価されるので、外側参照は集約の出力を指さねばならない
 *   (SQLite では TK_AGG_COLUMN になる)。
 */
function rewriteForAggregateOutput(
  expr: BoundExpr,
  groupByExprs: readonly BoundExpr[],
  aggCount: number,
  bareExprs: BoundExpr[],
): BoundExpr {
  const gLen = groupByExprs.length;
  const atDepth = (e: BoundExpr, depth: number): BoundExpr =>
    depth > 0 ? ({ ...e, outerDepth: depth } as BoundExpr) : e;

  const rewriteCol = (node: Extract<BoundExpr, { kind: "col" }>, depth: number): BoundExpr => {
    const { outerDepth: _d, ...local } = node;
    // 窓関数の結果は集約の後に計算されるので、集約出力へは写さない (窓ノードの出力列へ後で確定する)。
    if (depth === 0 && isWindowRefIndex(node.index)) return node;
    if (node.index < 0) {
      const aggIdx = -node.index - 1;
      return atDepth({ ...local, index: gLen + aggIdx }, depth);
    }
    const gIdx = groupByExprs.findIndex((g) => exprEquals(g, local));
    if (gIdx >= 0) return atDepth(colRefPreserving(gIdx, groupByExprs[gIdx]!), depth);
    let bareIdx = bareExprs.findIndex((b) => exprEquals(b, local));
    if (bareIdx < 0) {
      bareIdx = bareExprs.length;
      bareExprs.push(local);
    }
    return atDepth({ ...local, index: gLen + aggCount + bareIdx }, depth);
  };

  const rewritePlan = (plan: LogicalPlan, depth: number): LogicalPlan =>
    mapPlanExprsAtDepth(plan, depth, (e, d) => rewriteExpr(e, d));

  const rewriteExpr = (e: BoundExpr, depth: number): BoundExpr =>
    mapExprTopDown(e, (node) => {
      if (node.kind === "col") {
        return (node.outerDepth ?? 0) === depth ? rewriteCol(node, depth) : node;
      }
      if (depth === 0) {
        const gIdx = groupByExprs.findIndex((g) => exprEquals(g, node));
        if (gIdx >= 0) return colRefPreserving(gIdx, groupByExprs[gIdx]!);
      }
      if (node.kind === "scalar_subquery" || node.kind === "exists_subquery") {
        return node.correlated ? { ...node, query: rewritePlan(node.query, depth + 1) } : node;
      }
      if (node.kind === "in_subquery") {
        return {
          ...node,
          expr: rewriteExpr(node.expr, depth),
          ...(node.rest ? { rest: node.rest.map((c) => ({ ...c, expr: rewriteExpr(c.expr, depth) })) } : {}),
          ...(node.correlated ? { query: rewritePlan(node.query, depth + 1) } : {}),
        };
      }
      return null;
    });

  return rewriteExpr(expr, 0);
}

// ---- 4. 統一 Project + Distinct + OrderBy + Limit 構築 (集約/非集約・DISTINCT/非DISTINCT 共通) ----

type PreboundOrderSpec =
  | {
      readonly kind: "output_col";
      readonly index: number;
      readonly dir: "ASC" | "DESC";
      readonly collation: Collation;
      readonly nulls?: "FIRST" | "LAST";
    }
  | {
      readonly kind: "expr";
      readonly expr: BoundExpr;
      readonly dir: "ASC" | "DESC";
      readonly nulls?: "FIRST" | "LAST";
    };

/** ORDER BY の項が名前で指す SELECT の列。 */
interface AliasTarget {
  readonly index: number;
  readonly col: OutputColumn;
}

/** `rawExpr` がトップレベル `identifier` または `identifier COLLATE C` の場合に別名解決を試みる。 */
function matchOrderByAlias(
  rawExpr: Node,
  aliasMap: ReadonlyMap<string, AliasTarget>,
): { index: number; col: OutputColumn; collation: Collation } | null {
  if (rawExpr.type === "identifier") {
    const hit = aliasMap.get(asciiFold(rawExpr.name));
    if (hit) return { index: hit.index, col: hit.col, collation: hit.col.collation };
    return null;
  }
  if (
    rawExpr.type === "binary_expr" &&
    extractKeywords(rawExpr.operator)[0] === "COLLATE" &&
    rawExpr.left.type === "identifier"
  ) {
    const hit = aliasMap.get(asciiFold(rawExpr.left.name));
    if (hit) {
      return {
        index: hit.index,
        col: hit.col,
        collation: parseCollationName(rawExpr.right.name),
      };
    }
  }
  return null;
}

function prebindOrderBySpecs(
  orderByClause: Node,
  projSchema: readonly OutputColumn[],
  aliasMap: ReadonlyMap<string, AliasTarget>,
  bindTermExpr: (rawExpr: Node) => BoundExpr,
): PreboundOrderSpec[] {
  const specs = orderByClause.specifications.items as Node[];
  const out: PreboundOrderSpec[] = [];

  for (const spec of specs) {
    const { rawExpr, dir, nulls } = parseSortSpec(spec);

    if (rawExpr.type === "number_literal") {
      const cleaned = String(rawExpr.text).replaceAll("_", "");
      const pos = /^\d+$/.test(cleaned) ? Number.parseInt(cleaned, 10) : -1;
      if (pos < 1 || pos > projSchema.length) {
        throw new SqlError(`ORDER BY term out of range: ${rawExpr.text}`);
      }
      const col = projSchema[pos - 1]!;
      out.push({ kind: "output_col", index: pos - 1, dir, collation: col.collation, nulls });
      continue;
    }

    const aliasHit = matchOrderByAlias(rawExpr, aliasMap);
    if (aliasHit) {
      out.push({
        kind: "output_col",
        index: aliasHit.index,
        dir,
        collation: aliasHit.collation,
        nulls,
      });
      continue;
    }

    out.push({ kind: "expr", expr: bindTermExpr(rawExpr), dir, nulls });
  }
  return out;
}

function applyProjectionDistinctOrderLimit(
  inputPlan: LogicalPlan,
  projExprs: readonly BoundExpr[],
  projSchema: readonly OutputColumn[],
  isDistinct: boolean,
  orderSpecs: readonly PreboundOrderSpec[] | undefined,
  limitClause: Node | undefined,
  limitScope: BindScope,
  state: BindState,
): LogicalPlan {
  if (!orderSpecs || orderSpecs.length === 0) {
    let plan: LogicalPlan = { kind: "project", input: inputPlan, exprs: projExprs, schema: projSchema };
    if (isDistinct) {
      plan = { kind: "distinct", input: plan, schema: projSchema };
    }
    if (limitClause) {
      const lim = bindLimitClause(limitClause, limitScope, state);
      plan = { kind: "limit", input: plan, limit: lim.limit, offset: lim.offset, schema: projSchema };
    }
    return plan;
  }

  const extraOrderExprs: BoundExpr[] = [];
  const orderItems: OrderByItem[] = [];

  for (const item of orderSpecs) {
    if (item.kind === "output_col") {
      orderItems.push({
        expr: colRefOfOutput(item.index, projSchema[item.index]!),
        dir: item.dir,
        collation: item.collation,
        ...(item.nulls ? { nulls: item.nulls } : {}),
      });
      continue;
    }

    const expr = item.expr;
    // 既存の SELECT 出力式 (またはその外側に COLLATE を付けた形) と一致すれば追加列不要!
    const exactIdx = projExprs.findIndex((pe) => exprEquals(pe, expr));
    if (exactIdx >= 0) {
      orderItems.push({
        expr: colRefOfOutput(exactIdx, projSchema[exactIdx]!),
        dir: item.dir,
        collation: exprCollation(expr),
        ...(item.nulls ? { nulls: item.nulls } : {}),
      });
      continue;
    }
    if (expr.kind === "collate") {
      const innerIdx = projExprs.findIndex((pe) => exprEquals(pe, expr.expr));
      if (innerIdx >= 0) {
        orderItems.push({
          expr: colRefOfOutput(innerIdx, projSchema[innerIdx]!),
          dir: item.dir,
          collation: expr.collation,
          ...(item.nulls ? { nulls: item.nulls } : {}),
        });
        continue;
      }
    }

    const extraIdx = projSchema.length + extraOrderExprs.length;
    extraOrderExprs.push(expr);
    orderItems.push({
      expr: colRefPreserving(extraIdx, expr),
      dir: item.dir,
      collation: exprCollation(expr),
      ...(item.nulls ? { nulls: item.nulls } : {}),
    });
  }

  if (extraOrderExprs.length === 0) {
    let plan: LogicalPlan = { kind: "project", input: inputPlan, exprs: projExprs, schema: projSchema };
    if (isDistinct) {
      plan = { kind: "distinct", input: plan, schema: projSchema };
    }
    plan = { kind: "sort", input: plan, orderBy: orderItems, schema: projSchema };
    if (limitClause) {
      const lim = bindLimitClause(limitClause, limitScope, state);
      plan = { kind: "limit", input: plan, limit: lim.limit, offset: lim.offset, schema: projSchema };
    }
    return plan;
  }

  const wideSchema: OutputColumn[] = [
    ...projSchema,
    ...extraOrderExprs.map((e, i) => outputColumnOf(`__ord_${i}`, e)),
  ];
  let plan: LogicalPlan = {
    kind: "project",
    input: inputPlan,
    exprs: [...projExprs, ...extraOrderExprs],
    schema: wideSchema,
  };
  if (isDistinct) {
    // 非選択 ORDER BY 列を保持しつつ SELECT 出力列 (先頭 projSchema.length 列) のみで重複排除する。
    plan = { kind: "distinct", input: plan, keyCount: projSchema.length, schema: wideSchema };
  }
  plan = { kind: "sort", input: plan, orderBy: orderItems, schema: wideSchema };
  if (limitClause) {
    const lim = bindLimitClause(limitClause, limitScope, state);
    plan = { kind: "limit", input: plan, limit: lim.limit, offset: lim.offset, schema: wideSchema };
  }
  return {
    kind: "project",
    input: plan,
    exprs: projSchema.map((c, idx) => colRefOfOutput(idx, c)),
    schema: projSchema,
  };
}

// ---- 5. SELECT / VALUES / COMPOUND バインディング ----

export function extractCompoundTailClauses(node: Node): {
  orderBy?: Node;
  limit?: Node;
  stripped: Node;
} {
  if (node.type === "compound_select_stmt") {
    const rightRes = extractCompoundTailClauses(node.right);
    return {
      orderBy: rightRes.orderBy,
      limit: rightRes.limit,
      stripped: { ...node, right: rightRes.stripped },
    };
  }
  const clauses = node.clauses as Node[];
  let orderBy: Node | undefined;
  let limit: Node | undefined;
  const kept: Node[] = [];
  for (const cl of clauses) {
    if (cl.type === "order_by_clause") orderBy = cl;
    else if (cl.type === "limit_clause") limit = cl;
    else kept.push(cl);
  }
  return { orderBy, limit, stripped: { ...node, clauses: kept } };
}

export function extractLeadingWith(node: Node): { withClause?: Node; stripped: Node } {
  if (node.type === "compound_select_stmt") {
    const leftRes = extractLeadingWith(node.left);
    return {
      withClause: leftRes.withClause,
      stripped: { ...node, left: leftRes.stripped },
    };
  }
  const clauses = node.clauses as Node[];
  if (clauses.length > 0 && clauses[0]!.type === "with_clause") {
    return {
      withClause: clauses[0],
      stripped: { ...node, clauses: clauses.slice(1) },
    };
  }
  return { stripped: node };
}

export function bindCompoundTree(
  node: Node,
  state: BindState,
  outerScopes: readonly BindScope[],
  arms: CompoundArm[],
): LogicalPlan {
  if (node.type !== "compound_select_stmt") {
    return bindSingleSelect(node, state, outerScopes, arms);
  }
  const left = bindCompoundTree(node.left, state, outerScopes, arms);
  const right = bindCompoundTree(node.right, state, outerScopes, arms);
  const op = extractKeywords(node.operator).join(" ");
  if (op !== "UNION" && op !== "UNION ALL" && op !== "INTERSECT" && op !== "EXCEPT") {
    throw new SqlError(`unknown compound operator: ${op}`);
  }
  return compoundOf(left, right, op);
}

export function compoundOf(left: LogicalPlan, right: LogicalPlan, op: CompoundOp): LogicalPlan {
  if (left.schema.length !== right.schema.length) {
    throw new SqlError(`SELECTs to the left and right of ${op} do not have the same number of result columns`);
  }
  // SQLite 互換: 左辺列に照合順序 (列または明示 COLLATE) があれば左辺、なければ右辺を採用。
  const mergedSchema: OutputColumn[] = left.schema.map((lc, i) => {
    const rc = right.schema[i]!;
    if (lc.hasCollation) return lc;
    if (rc.hasCollation) return { ...lc, collation: rc.collation, hasCollation: true };
    return lc;
  });
  return { kind: "compound", op, left, right, schema: mergedSchema };
}

/** 複合問い合わせの ORDER BY / LIMIT から見える、出力列だけのスコープ。 */
export function outputScope(schema: readonly OutputColumn[], outerScopes: readonly BindScope[]): BindScope {
  return {
    columns: schema.map((c, idx) => ({
      tableAlias: "",
      colName: asciiFold(c.name),
      origColName: c.name,
      index: idx,
      affinity: c.affinity,
      collation: c.collation,
    })),
    rowidSources: [],
    outerScopes,
  };
}

/** 複合 SELECT の最初の腕の結果の列。`*` があれば、位置が木から分からないので undefined (SQLite もこの場合は書き換えない)。 */
function firstArmColumns(node: Node): Node[] | undefined {
  if (node.type === "compound_select_stmt") return firstArmColumns(node.left);
  const items = (node.clauses as Node[]).find((c) => c.type === "select_clause")?.columns.items as Node[] | undefined;
  return items?.some((i) => i.type === "all_columns" || i.property?.type === "all_columns") ? undefined : items;
}

export function bindQueryNode(
  node: Node,
  state: BindState,
  outerScopes: readonly BindScope[],
): LogicalPlan {
  if (node.type === "compound_select_stmt") {
    const { withClause, stripped: withoutWith } = extractLeadingWith(node);
    const activeState = withClause ? bindWithClause(withClause, state) : state;
    const { orderBy, limit, stripped } = extractCompoundTailClauses(withoutWith);
    const arms: CompoundArm[] = [];
    let plan = bindCompoundTree(stripped, activeState, outerScopes, arms);

    const outScope = outputScope(plan.schema, outerScopes);
    if (orderBy) {
      const orderItems = bindCompoundOrderBy(orderBy, arms, plan.schema);
      plan = { kind: "sort", input: plan, orderBy: orderItems, schema: plan.schema };
    }
    if (limit) {
      const lim = bindLimitClause(limit, outScope, activeState);
      plan = {
        kind: "limit",
        input: plan,
        limit: lim.limit,
        offset: lim.offset,
        schema: plan.schema,
      };
    }
    return plan;
  }

  return bindSingleSelect(node, state, outerScopes);
}

export function bindSingleSelect(
  stmt: Node,
  state: BindState,
  outerScopes: readonly BindScope[],
  /** 複合問い合わせの腕なら、ORDER BY の項と突き合わせる出力を最後に加える。 */
  arms?: CompoundArm[],
): LogicalPlan {
  const clauses = stmt.clauses as Node[];
  let activeState = state;
  let selectClause: Node | undefined;
  let valuesClause: Node | undefined;
  let fromClause: Node | undefined;
  let whereClause: Node | undefined;
  let groupByClause: Node | undefined;
  let havingClause: Node | undefined;
  let orderByClause: Node | undefined;
  let limitClause: Node | undefined;
  let windowClause: Node | undefined;

  for (const cl of clauses) {
    switch (cl.type) {
      case "with_clause":
        activeState = bindWithClause(cl, state);
        break;
      case "values_clause":
        valuesClause = cl;
        break;
      case "select_clause":
        selectClause = cl;
        break;
      case "from_clause":
        fromClause = cl;
        break;
      case "where_clause":
        whereClause = cl;
        break;
      case "group_by_clause":
        groupByClause = cl;
        break;
      case "having_clause":
        havingClause = cl;
        break;
      case "window_clause":
        windowClause = cl;
        break;
      case "order_by_clause":
        orderByClause = cl;
        break;
      case "limit_clause":
        limitClause = cl;
        break;
      default:
        throw new UnsupportedError(`SELECT clause "${cl.type}"`);
    }
  }

  // VALUES (...), (...)
  if (valuesClause) {
    const emptyScope: BindScope = { columns: [], rowidSources: [], outerScopes };
    const tupleNodes = valuesClause.values.items as Node[];
    if (tupleNodes.length === 0) throw new SqlError("VALUES requires at least one row");
    const rows: BoundExpr[][] = [];
    let colCount = -1;
    for (const tup of tupleNodes) {
      const exprs = (tup.expr.items as Node[]).map((e) =>
        bindExpr(e, emptyScope, activeState, { allowAgg: false }),
      );
      if (colCount < 0) colCount = exprs.length;
      else if (exprs.length !== colCount) {
        throw new SqlError("all VALUES must have the same number of terms");
      }
      rows.push(exprs);
    }
    arms?.push({
      exprs: rows[0]!,
      // 2 行以上の VALUES は、SQLite では column1, column2, … という名前の列を持つ副問い合わせになる。
      aliases: new Map(rows.length > 1 ? rows[0]!.map((_, i) => [`column${i + 1}`, i]) : []),
      bindTerm: (e) => bindExpr(e, emptyScope, activeState, { allowAgg: false }),
    });
    // 列の性質は 1 行目の式から取る (導出表として見たときは `derivedTableColumns` が全行を腕として扱う)。
    const schema: OutputColumn[] = Array.from({ length: colCount }, (_, idx) =>
      outputColumnOf(`column${idx + 1}`, rows[0]![idx]!),
    );
    return { kind: "values", rows, schema };
  }

  if (!selectClause) {
    throw new SqlError("missing SELECT clause");
  }

  // `AS` の別名。同じ名前は先のものが当たる。SELECT の列より前に評価する句から見える (BindScope.aliases)。
  const aliases = new Map<string, SelectAlias>();
  for (const rc of selectClause.columns.items as Node[]) {
    if (rc.type !== "alias") continue;
    const name = asciiFold(rc.alias.name);
    if (!aliases.has(name)) aliases.set(name, { node: rc.expr });
  }

  // 1. FROM
  let plan: LogicalPlan;
  let fromScope: BindScope;
  if (fromClause) {
    const fromRes = bindFromItem(fromClause.expr, activeState, outerScopes, { rightJoins: hasRightJoin(fromClause.expr), aliases });
    plan = fromRes.plan;
    fromScope = fromRes.scope;
  } else {
    plan = { kind: "values", rows: [[]], schema: [] };
    fromScope = { columns: [], rowidSources: [], outerScopes };
  }

  const clauseScope: BindScope = aliases.size > 0 ? { ...fromScope, aliases } : fromScope;

  // 2. WHERE (集約禁止・トップレベル AND の FTS5 MATCH を抽出)
  const ftsCollector = new FtsCollector();
  if (whereClause) {
    if (astContainsAggregate(whereClause.expr)) {
      // 外側の列だけを引数に持つ集約 (外側の問い合わせの集約) なら bindExpr が UnsupportedError を投げる。
      try {
        bindExpr(whereClause.expr, clauseScope, activeState, { allowAgg: false, ftsCollector });
      } catch (e) {
        if (e instanceof UnsupportedError) throw e;
      }
      throw new SqlError("misuse of aggregate in WHERE clause");
    }
    const splitTopAnd = (n: Node, out: Node[]): void => {
      let cur = n;
      while (cur.type === "paren_expr" && cur.expr.type !== "select_stmt" && cur.expr.type !== "compound_select_stmt" && cur.expr.type !== "list_expr") {
        cur = cur.expr;
      }
      if (cur.type === "binary_expr" && typeof cur.operator !== "string") {
        const joined = extractKeywords(cur.operator).join(" ");
        if (joined === "AND") {
          splitTopAnd(cur.left, out);
          splitTopAnd(cur.right, out);
          return;
        }
      }
      out.push(cur);
    };
    const conjunctNodes: Node[] = [];
    splitTopAnd(whereClause.expr, conjunctNodes);
    const residualPreds: BoundExpr[] = [];
    for (const cNode of conjunctNodes) {
      if (cNode.type === "binary_expr" && typeof cNode.operator !== "string") {
        const joined = extractKeywords(cNode.operator).join(" ");
        if (joined === "MATCH" || joined === "NOT MATCH") {
          if (joined === "NOT MATCH") {
            throw new SqlError("unable to use function MATCH in the requested context");
          }
          let lhs = cNode.left as Node;
          while (lhs.type === "paren_expr" && lhs.expr.type !== "select_stmt" && lhs.expr.type !== "compound_select_stmt" && lhs.expr.type !== "list_expr") {
            lhs = lhs.expr;
          }
          let qual: string | undefined;
          let colName: string | undefined;
          if (lhs.type === "identifier") {
            colName = lhs.name as string;
          } else if (lhs.type === "member_expr" && lhs.property?.type === "identifier") {
            if (lhs.object.type === "member_expr") {
              if (asciiFold(lhs.object.object.name) !== "main") {
                throw new UnsupportedError(`schema qualifier "${lhs.object.object.name}"`);
              }
              qual = lhs.object.property.name as string;
            } else {
              qual = lhs.object.name as string;
            }
            colName = lhs.property.name as string;
          }
          if (colName !== undefined) {
            const hit = resolveScopeColumnInScope(qual, colName, clauseScope);
            if (!hit) {
              throw new SqlError(`no such column: ${qual ? `${qual}.${colName}` : colName}`);
            }
            if (hit.col.ftsSourceId === undefined || hit.col.ftsHidden === "rank") {
              throw new SqlError("unable to use function MATCH in the requested context");
            }
            if (hit.depth > 0) {
              throw new UnsupportedError("correlated FTS5 MATCH predicate");
            }
            if (hit.col.nullableFromOuterJoin) {
              throw new SqlError("unable to use function MATCH in the requested context");
            }
            if (astContainsWindow(cNode.right)) {
              throw new UnsupportedError("window function in FTS5 MATCH query");
            }
            noteName(lhs, hit.col.source, activeState);
            const boundQuery = bindExpr(cNode.right, clauseScope, activeState, { allowAgg: false });
            if (!isPureFtsConstExpr(boundQuery)) {
              throw new UnsupportedError("non-constant FTS5 MATCH query");
            }
            ftsCollector.addMatch(
              hit.col.ftsSourceId,
              hit.col.ftsHidden === "table" ? null : hit.col.ftsColumnIndex!,
              boundQuery,
            );
            continue;
          }
        }
      }
      residualPreds.push(bindExpr(cNode, clauseScope, activeState, { allowAgg: false, ftsCollector }));
    }
    if (residualPreds.length > 0) {
      const pred = residualPreds.reduce((acc, cur) => ({ kind: "binary", op: "AND", left: acc, right: cur }));
      plan = { kind: "filter", input: plan, predicate: pred, schema: plan.schema };
    }
  }

  // 3. SELECT 項目展開 (* / table.*) と集約クエリ判定
  const isDistinct = (selectClause.modifiers as Node[]).some((m) => m.type === "select_distinct");
  const rawResultCols = selectClause.columns.items as Node[];
  const expandedItems: {
    readonly exprNode?: Node;
    /** `*` か `表.*` が開いた列。 */
    readonly star?: { readonly expr: BoundExpr; readonly table: string | undefined };
    readonly outputName: string;
    readonly explicitAlias?: string;
  }[] = [];

  for (const rc of rawResultCols) {
    if (rc.type === "all_columns") {
      if (!fromClause) throw new SqlError("no tables specified");
      for (const c of fromScope.columns) {
        if (c.hiddenFromStar) continue;
        expandedItems.push({ star: { expr: starColumnExpr(c, fromScope), table: c.origTableName }, outputName: c.origColName });
      }
    } else if (rc.type === "member_expr" && rc.property.type === "all_columns") {
      const targetTable = asciiFold(rc.object.name);
      const matched = fromScope.columns.filter((c) => c.tableAlias === targetTable && c.ftsHidden === undefined && !c.declaredHidden);
      if (matched.length === 0) {
        throw new SqlError(`no such table: ${rc.object.name}`);
      }
      const source = matched[0]!.source;
      if (source?.named) activeState.names?.table(rc.object, source.tableId);
      for (const c of matched) {
        expandedItems.push({ star: { expr: starColumnExpr(c, fromScope), table: c.origTableName }, outputName: c.origColName });
      }
    } else if (rc.type === "alias") {
      expandedItems.push({
        exprNode: rc.expr,
        outputName: rc.alias.name as string,
        explicitAlias: rc.alias.name as string,
      });
    } else {
      expandedItems.push({
        exprNode: rc,
        outputName: defaultColumnNameForAst(rc),
      });
    }
  }

  const isAggQuery =
    Boolean(groupByClause) ||
    Boolean(havingClause) ||
    expandedItems.some((it) => it.exprNode !== undefined && astContainsAggregate(it.exprNode)) ||
    (orderByClause !== undefined && astContainsAggregate(orderByClause));

  // 窓関数は SELECT の出力式と ORDER BY だけに書ける。名前付き窓は使われなくても検査する。
  const namedWindows = collectNamedWindows(windowClause);
  const hasWindowCall =
    expandedItems.some((it) => it.exprNode !== undefined && astContainsWindow(it.exprNode)) ||
    (orderByClause !== undefined && astContainsWindow(orderByClause));
  const windowCollector: WindowCollector | undefined = hasWindowCall
    ? { calls: [], named: namedWindows }
    : undefined;

  // 4. GROUP BY バインド (集約クエリのみ)
  const groupByExprs: BoundExpr[] = [];
  const groupCollations: Collation[] = [];
  if (isAggQuery && groupByClause) {
    for (const gNode of groupByClause.columns.items as Node[]) {
      if (astContainsAggregate(gNode)) {
        throw new SqlError("aggregate functions are not allowed in GROUP BY");
      }
      let gExpr: BoundExpr;
      if (gNode.type === "number_literal") {
        const cleaned = String(gNode.text).replaceAll("_", "");
        const pos = /^\d+$/.test(cleaned) ? Number.parseInt(cleaned, 10) : -1;
        if (pos >= 1 && pos <= expandedItems.length) {
          const target = expandedItems[pos - 1]!;
          if (target.star) {
            gExpr = target.star.expr;
          } else {
            if (astContainsAggregate(target.exprNode!)) {
              throw new SqlError("aggregate functions are not allowed in GROUP BY");
            }
            gExpr = bindExpr(target.exprNode!, fromScope, activeState, { allowAgg: false, ftsCollector, isAggQuery: true });
          }
        } else {
          throw new SqlError(`GROUP BY term out of range: ${gNode.text}`);
        }
      } else {
        gExpr = bindExpr(gNode, clauseScope, activeState, {
          allowAgg: false,
          ftsCollector,
          isAggQuery: true,
        });
      }
      groupByExprs.push(gExpr);
      groupCollations.push(exprCollation(gExpr));
    }
  }

  // 5. SELECT / HAVING / ORDER BY 式を単一 `bindExpr` でバインド
  const aggCollector: AggCollector | undefined = isAggQuery ? { aggregates: [] } : undefined;
  const rawProjExprs: BoundExpr[] = [];
  const projSchema: OutputColumn[] = [];
  const aliasMap = new Map<string, AliasTarget>();

  for (let idx = 0; idx < expandedItems.length; idx++) {
    const it = expandedItems[idx]!;
    let bound: BoundExpr;
    if (it.star) {
      bound = it.star.expr;
    } else {
      bound = bindExpr(it.exprNode!, fromScope, activeState, {
        allowAgg: isAggQuery,
        aggCollector,
        windowCollector,
        ftsCollector,
        isAggQuery,
      });
    }
    rawProjExprs.push(bound);
    // 別名のない式の名前は、束縛した結果で決まる (列の参照なら宣言の名前、それ以外は文面。resultColumnName)。
    const outputName =
      it.star || it.explicitAlias !== undefined ? it.outputName : resultColumnName(it.exprNode!, bound, fromScope);
    const col: OutputColumn = outputColumnOf(
      outputName,
      bound,
      it.star?.table ??
        (it.exprNode?.type === "member_expr" && it.exprNode.object.type === "identifier"
          ? (it.exprNode.object.name as string)
          : undefined),
    );
    projSchema.push(col);
    if (it.explicitAlias === undefined) continue;
    const foldedOut = asciiFold(it.explicitAlias);
    if (aliasMap.has(foldedOut)) continue;
    aliasMap.set(foldedOut, { index: idx, col });
    aliases.get(foldedOut)!.bound = bound;
  }

  if (arms) {
    const aggregates = aggCollector ? [...aggCollector.aggregates] : [];
    arms.push({
      exprs: [...rawProjExprs],
      aliases: new Map(
        expandedItems.flatMap((it, i) => (it.explicitAlias ? [[asciiFold(it.explicitAlias), i] as const] : [])).reverse(),
      ),
      bindTerm: (e) => bindExpr(e, fromScope, activeState, { allowAgg: isAggQuery, aggCollector: { aggregates }, isAggQuery }),
    });
  }

  const rawHaving =
    isAggQuery && havingClause
      ? bindExpr(havingClause.expr, clauseScope, activeState, {
          allowAgg: true,
          aggCollector,
          ftsCollector,
          isAggQuery: true,
        })
      : undefined;

  const rawOrderSpecs = orderByClause
    ? prebindOrderBySpecs(orderByClause, projSchema, aliasMap, (rawExpr) =>
        bindExpr(rawExpr, clauseScope, activeState, {
          allowAgg: isAggQuery,
          aggCollector,
          windowCollector,
          ftsCollector,
          isAggQuery,
        }),
      )
    : undefined;

  // 5b. FTS5 MATCH / スコア列 (`bm25()` / `rank`) を各 scan に差し込み、JOIN 各段と全式をリマップ
  let resolvedHaving = rawHaving;
  let resolvedOrderSpecs = rawOrderSpecs;
  if (ftsCollector.hasAny() || scansExternalContent(plan)) {
    if (isAggQuery && ftsCollector.usedBm25) {
      throw new SqlError("unable to use function bm25 in the requested context");
    }
    const remapExprWith = (
      expr: BoundExpr,
      depth: number,
      colMap: readonly number[],
      scoreToCol: ReadonlyMap<number, number>,
    ): BoundExpr =>
      mapExprTopDown(expr, (node) => {
        if (node.kind === "col" && (node.outerDepth ?? 0) === depth) {
          if (depth === 0 && isFtsRefIndex(node.index)) {
            const mapped = scoreToCol.get(ftsRefOrdinal(node.index));
            if (mapped !== undefined) return { ...node, index: mapped };
          } else if (node.index >= 0) {
            return { ...node, index: colMap[node.index] ?? node.index };
          }
          return node;
        }
        if (node.kind === "scalar_subquery" || node.kind === "exists_subquery") {
          return node.correlated
            ? { ...node, query: mapPlanExprsAtDepth(node.query, depth + 1, (e, d) => remapExprWith(e, d, colMap, scoreToCol)) }
            : node;
        }
        if (node.kind === "in_subquery") {
          return {
            ...node,
            expr: remapExprWith(node.expr, depth, colMap, scoreToCol),
            ...(node.rest
              ? { rest: node.rest.map((c) => ({ ...c, expr: remapExprWith(c.expr, depth, colMap, scoreToCol) })) }
              : {}),
            ...(node.correlated
              ? { query: mapPlanExprsAtDepth(node.query, depth + 1, (e, d) => remapExprWith(e, d, colMap, scoreToCol)) }
              : {}),
          };
        }
        return null;
      });

    const walkFts = (
      p: LogicalPlan,
    ): { plan: LogicalPlan; colMap: number[]; scoreToCol: Map<number, number> } => {
      if (p.kind === "scan") {
        const matches = ftsCollector.matchesFor(p.ftsSourceId);
        const scores = ftsCollector.scoresFor(p.ftsSourceId);
        const colMap = Array.from({ length: p.columns.length }, (_, i) => i);
        const scoreToCol = new Map<number, number>();
        const content = isExternalContent(p.table) ? bindFtsContent(p.table, activeState) : undefined;
        if (matches.length === 0 && scores.length === 0) {
          return { plan: content ? scanFtsContent(p, content) : p, colMap, scoreToCol };
        }
        const extraCols: ScanColumnSpec[] = [];
        const extraSchema: OutputColumn[] = [];
        const base = p.columns.length;
        for (let k = 0; k < scores.length; k++) {
          const { scoreIdx, spec } = scores[k]!;
          const colName = spec.isRank ? "rank" : `__fts_score_${k}`;
          extraCols.push({
            slotIndex: -1,
            columnId: -1 - k,
            name: colName,
            affinity: "REAL",
            collation: "BINARY",
            isRowid: false,
            ftsScore: spec,
          });
          extraSchema.push({
            name: colName,
            tableName: p.alias,
            affinity: null,
            collation: "BINARY",
            hasCollation: false,
          });
          scoreToCol.set(scoreIdx, base + k);
        }
        const scan: Extract<LogicalPlan, { kind: "scan" }> = {
          ...p,
          columns: [...p.columns, ...extraCols],
          schema: [...p.schema, ...extraSchema],
          ...(matches.length > 0 ? { ftsMatches: matches } : {}),
        };
        return {
          plan: !content ? scan : matches.length > 0 ? { ...scan, ftsContent: content } : scanFtsContent(scan, content),
          colMap,
          scoreToCol,
        };
      }
      if (p.kind === "join") {
        const L = walkFts(p.left);
        const R = walkFts(p.right);
        const newLeftW = L.plan.schema.length;
        const colMap = [...L.colMap, ...R.colMap.map((i) => i + newLeftW)];
        const scoreToCol = new Map<number, number>(L.scoreToCol);
        for (const [k, v] of R.scoreToCol) scoreToCol.set(k, v + newLeftW);
        return {
          plan: {
            ...p,
            left: L.plan,
            right: R.plan,
            schema: [...L.plan.schema, ...R.plan.schema],
            ...(p.condition ? { condition: remapExprWith(p.condition, 0, colMap, scoreToCol) } : {}),
          },
          colMap,
          scoreToCol,
        };
      }
      if (p.kind === "filter") {
        const C = walkFts(p.input);
        return {
          plan: {
            ...p,
            input: C.plan,
            schema: C.plan.schema,
            predicate: remapExprWith(p.predicate, 0, C.colMap, C.scoreToCol),
          },
          colMap: C.colMap,
          scoreToCol: C.scoreToCol,
        };
      }
      if (p.kind === "project") {
        // RIGHT JOIN の列の並びを戻す射影。スコア列は射影の列の後ろに通す。
        const C = walkFts(p.input);
        const scores = [...C.scoreToCol];
        const extra = scores.map(([, at]) => C.plan.schema[at]!);
        return {
          plan: {
            ...p,
            input: C.plan,
            exprs: [
              ...p.exprs.map((e) => remapExprWith(e, 0, C.colMap, C.scoreToCol)),
              ...scores.map(([, at], i) => colRefOfOutput(at, extra[i]!)),
            ],
            schema: [...p.schema, ...extra],
          },
          colMap: p.schema.map((_, i) => i),
          scoreToCol: new Map(scores.map(([k], i) => [k, p.schema.length + i])),
        };
      }
      return {
        plan: p,
        colMap: Array.from({ length: p.schema.length }, (_, i) => i),
        scoreToCol: new Map(),
      };
    };

    const root = walkFts(plan);
    plan = root.plan;
    const remapRoot = (e: BoundExpr) => remapExprWith(e, 0, root.colMap, root.scoreToCol);
    for (let i = 0; i < groupByExprs.length; i++) groupByExprs[i] = remapRoot(groupByExprs[i]!);
    if (aggCollector) {
      for (let i = 0; i < aggCollector.aggregates.length; i++) {
        aggCollector.aggregates[i] = mapAggCallExprs(aggCollector.aggregates[i]!, remapRoot);
      }
    }
    for (let i = 0; i < rawProjExprs.length; i++) rawProjExprs[i] = remapRoot(rawProjExprs[i]!);
    if (resolvedHaving) resolvedHaving = remapRoot(resolvedHaving);
    if (resolvedOrderSpecs) {
      resolvedOrderSpecs = resolvedOrderSpecs.map((s) =>
        s.kind === "output_col" ? s : { ...s, expr: remapRoot(s.expr) },
      );
    }
    if (windowCollector) {
      for (let i = 0; i < windowCollector.calls.length; i++) {
        windowCollector.calls[i] = mapWindowCallExprs(windowCollector.calls[i]!, remapRoot);
      }
    }
  }

  // 6. 集約クエリなら後段リライトパスで `LogicalAggregate` ノードを構築
  if (isAggQuery && aggCollector) {
    const aggCount = aggCollector.aggregates.length;
    const bareExprs: BoundExpr[] = [];
    const rewrite = (e: BoundExpr) =>
      rewriteForAggregateOutput(e, groupByExprs, aggCount, bareExprs);

    const finalProjExprs = rawProjExprs.map(rewrite);
    const finalHaving = resolvedHaving ? rewrite(resolvedHaving) : undefined;
    const finalOrderSpecs: PreboundOrderSpec[] | undefined = resolvedOrderSpecs?.map((s) =>
      s.kind === "output_col" ? s : { ...s, expr: rewrite(s.expr) },
    );
    // 窓の引数・区分・順序も集約出力を指すよう書き換える (bareExprs が増えうるので aggSchema より前)。
    const finalWindowCalls = (windowCollector?.calls ?? []).map((c) => mapWindowCallExprs(c, rewrite));

    // 集約の結果は親和性も照合も持たない (引数の明示 COLLATE だけが伝わる)。関数呼出しとして式の性質を取る。
    const aggSchema: OutputColumn[] = [
      ...groupByExprs.map((g, i) => outputColumnOf(`__grp_${i}`, g)),
      ...aggCollector.aggregates.map((a, i) =>
        outputColumnOf(`__agg_${i}`, { kind: "func", name: a.func, args: a.args }),
      ),
      ...bareExprs.map((b, i) => outputColumnOf(`__bare_${i}`, b)),
    ];

    plan = {
      kind: "aggregate",
      input: plan,
      groupBy: groupByExprs,
      groupCollations,
      aggregates: aggCollector.aggregates,
      bareExprs,
      hasGroupBy: Boolean(groupByClause),
      schema: aggSchema,
    };
    if (finalHaving) {
      plan = { kind: "filter", input: plan, predicate: finalHaving, schema: aggSchema };
    }

    const win = attachWindowNode(plan, finalWindowCalls, finalProjExprs, finalOrderSpecs);
    return applyProjectionDistinctOrderLimit(
      win.plan,
      win.projExprs,
      projSchema,
      isDistinct,
      win.orderSpecs,
      limitClause,
      fromScope,
      activeState,
    );
  }

  const win = attachWindowNode(plan, windowCollector?.calls ?? [], rawProjExprs, resolvedOrderSpecs);
  return applyProjectionDistinctOrderLimit(
    win.plan,
    win.projExprs,
    projSchema,
    isDistinct,
    win.orderSpecs,
    limitClause,
    fromScope,
    activeState,
  );
}

/** FROM に外部コンテンツ表の走査があるか。副問い合わせの中は、その問い合わせの束縛が受け持つ。 */
function scansExternalContent(p: LogicalPlan): boolean {
  if (p.kind === "scan") return isExternalContent(p.table);
  if (p.kind === "join") return scansExternalContent(p.left) || scansExternalContent(p.right);
  return p.kind === "filter" && scansExternalContent(p.input);
}

function isWindowPlaceholder(e: BoundExpr): boolean {
  return e.kind === "col" && (e.outerDepth ?? 0) === 0 && isWindowRefIndex(e.index);
}

/**
 * 窓関数があれば `plan` の上に窓ノードを置き、出力式と ORDER BY のプレースホルダを窓ノードの出力列
 * (入力列の後ろ、呼出し順) へ確定させる。窓は WHERE・GROUP BY・HAVING の後、射影・DISTINCT・ORDER BY の前に走る。
 */
function attachWindowNode(
  plan: LogicalPlan,
  calls: readonly WindowCall[],
  projExprs: readonly BoundExpr[],
  orderSpecs: readonly PreboundOrderSpec[] | undefined,
): { plan: LogicalPlan; projExprs: readonly BoundExpr[]; orderSpecs: readonly PreboundOrderSpec[] | undefined } {
  if (calls.length === 0) return { plan, projExprs, orderSpecs };
  const width = plan.schema.length;
  const remap = (e: BoundExpr): BoundExpr =>
    mapExpr(e, (n) =>
      isWindowPlaceholder(n) && n.kind === "col" ? { ...n, index: width + windowRefOrdinal(n.index) } : n,
    );
  const windowPlan: LogicalPlan = {
    kind: "window",
    input: plan,
    calls,
    schema: [
      ...plan.schema,
      // 窓関数の結果は親和性も照合も持たない。
      ...calls.map((_c, k) => ({
        name: `__win_${k}`,
        affinity: null,
        collation: "BINARY" as Collation,
        hasCollation: false,
        typeMask: 0x07,
      })),
    ],
  };
  return {
    plan: windowPlan,
    projExprs: projExprs.map(remap),
    orderSpecs: orderSpecs?.map((s) => (s.kind === "output_col" ? s : { ...s, expr: remap(s.expr) })),
  };
}

/** `BindState` に渡すクエリバインドフック。 */
export const QUERY_BINDER_HOOKS: QueryBinderHooks = {
  bindQueryNode,
  bindInTable(ref, alias, state, outerScopes) {
    const plan = bindTableRefToScan(ref, alias, state, outerScopes);
    if (plan.kind !== "scan" || plan.table.rowidMode !== "hidden_rowid") return plan;
    const columns = plan.columns.filter((c) => !c.isRowid);
    const scan = { ...plan, columns, schema: plan.schema.filter((_, i) => !plan.columns[i]!.isRowid) };
    return isExternalContent(plan.table) ? scanFtsContent(scan, bindFtsContent(plan.table, state)) : scan;
  },
};
