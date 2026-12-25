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
  defaultColumnNameForAst,
  extractKeywords,
  ftsRefOrdinal,
  isFtsRefIndex,
  isPureFtsConstExpr,
  parseCollationName,
  parseDirection,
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
  type SelectAliasEntry,
} from "./binder-scope";
import {
  colRefPreserving,
  exprCollation,
  exprEquals,
  exprHasOuterRef,
  mapExpr,
  mapExprTopDown,
  someExpr,
  type BoundExpr,
} from "./expr-ir";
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

export function bindTableRefToScan(tableName: string, alias: string, state: BindState): LogicalPlan {
  const folded = asciiFold(tableName);
  const ctePlan = state.ctes.get(folded);
  if (ctePlan) {
    return {
      kind: "subquery_scan",
      input: ctePlan,
      alias,
      schema: derivedTableColumns(ctePlan, alias),
    };
  }
  const table = state.catalog.tablesByFoldedName.get(folded);
  const view = table ? undefined : state.catalog.viewsByFoldedName?.get(folded);
  if (view) {
    const input = bindView(view, state);
    return { kind: "subquery_scan", input, alias, schema: derivedTableColumns(input, alias) };
  }
  if (!table) {
    // `x IN 表名` は列の数だけを見る。どのカタログの表も 1 列ではないか、引数を取るので、見える列だけを渡せば足りる。
    const relation = catalogRelation(tableName, alias, state.catalog);
    if (relation) return visibleRelationPlan(relation);
    // SQLite は、VIEW の中の名前を定義のあるスキーマで引くので、ないときの文言にスキーマの名前が付く。
    throw new SqlError(`no such table: ${state.views.length > 0 ? "main." : ""}${tableName}`);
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

/**
 * 表の形の PRAGMA の、まだ束縛していない引数 (`FROM sqlite_master m, pragma_table_info(m.name)` の `m.name`)。
 * `arg の列 = 引数 COLLATE NOCASE` という条件にして、引数の列が見える最も内側の結合か、FROM 全体の外側に置く。
 */
interface PendingArg {
  readonly node: Node;
  readonly column: number;
}

interface BoundFromResult {
  plan: LogicalPlan;
  scope: BindScope;
  pendingArgs?: readonly PendingArg[];
}

function bindPendingArg(arg: PendingArg, scope: BindScope, state: BindState): BoundExpr {
  return {
    kind: "binary",
    op: "=",
    left: { kind: "col", index: arg.column, affinity: "TEXT", collation: "NOCASE", name: "arg" },
    right: bindExpr(arg.node, scope, state, { allowAgg: false }),
  };
}

const andAll = (exprs: readonly BoundExpr[]): BoundExpr => exprs.reduce((left, right) => ({ kind: "binary", op: "AND", left, right }));

/** FROM 全体を束縛する。結合の中で決まらなかった PRAGMA の引数は、全ての表が見えるここで条件にする。 */
function bindFromClause(node: Node, state: BindState, outerScopes: readonly BindScope[]): BoundFromResult {
  const { plan, scope, pendingArgs } = bindFromItem(node, state, outerScopes);
  if (!pendingArgs?.length) return { plan, scope };
  const predicate = andAll(pendingArgs.map((a) => bindPendingArg(a, scope, state)));
  return { plan: { kind: "filter", input: plan, predicate, schema: plan.schema }, scope };
}

/** カタログの表 (`sqlite_master`・`pragma_table_info('t')`) を FROM の項目として束縛する。 */
function bindCatalogRelation(relation: CatalogRelation, alias: string, outerScopes: readonly BindScope[], arg?: Node): BoundFromResult {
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
    scope: { columns, rowidSources: [{ tableAlias, hasCollision: false, materialize: () => relation.width }], outerScopes },
    ...(arg && relation.argIndex !== undefined ? { pendingArgs: [{ node: arg, column: relation.argIndex }] } : {}),
  };
}

/** `FROM 関数(引数)`。D∞ が持つ表の関数は PRAGMA だけである。 */
function bindTableFunction(source: Node, aliasName: string | undefined, state: BindState, outerScopes: readonly BindScope[]): BoundFromResult {
  const { name } = unwrapSchemaObject(source.name);
  const args = source.args.expr.args.items as Node[];
  const alias = aliasName ?? name;
  if (state.catalog.tablesByFoldedName.has(asciiFold(name))) throw new SqlError(`'${name}' is not a function`);
  const known = catalogRelation(name, alias, state.catalog, args.length > 0);
  if (!known) {
    if (asciiFold(name).startsWith("pragma_")) throw new SqlError(`no such table: ${name}`);
    if (isSchemaTable(name)) throw new SqlError(`'${name}' is not a function`);
    throw new UnsupportedError(`table-valued function ${name}()`);
  }
  if (args.length > 2) throw new SqlError(`too many arguments on ${name}() - max 2`);
  const [arg, schema] = args;
  if (schema) {
    // 2 番目の引数はスキーマの名前。main のほかは、何も持たない temp だけがある。
    if (schema.type !== "string_literal") throw new UnsupportedError(`a schema argument of ${name}() that is not a string literal`);
    const folded = asciiFold(schema.value as string);
    if (folded !== "main" && folded !== "temp") throw new SqlError(`unknown database '${schema.value}'`);
    if (folded === "temp") return bindCatalogRelation({ ...known, plan: { kind: "empty", schema: known.plan.schema } }, alias, outerScopes, arg);
  }
  return bindCatalogRelation(known, alias, outerScopes, arg);
}

/**
 * 結合の左右で決まっていない PRAGMA の引数を、この結合の条件にできるものと、外側に送るものに分ける。
 * LEFT JOIN の右側の引数は、ON に入れなければ意味が変わるので必ずここで束縛する。ほかは、この結合の表の列だけで束縛できたときに
 * ここに置く (外側の問い合わせの列に当たったものは、まだ見えていない表の列かもしれないので送る)。
 */
function placePendingArgs(
  left: BoundFromResult,
  right: BoundFromResult,
  leftWidth: number,
  joinType: JoinType,
  scope: BindScope,
  state: BindState,
): { here: BoundExpr[]; pending: PendingArg[] } {
  const here: BoundExpr[] = [];
  const pending: PendingArg[] = joinType === "LEFT" ? [...(left.pendingArgs ?? [])] : [];
  const shifted = (right.pendingArgs ?? []).map((a) => ({ ...a, column: a.column + leftWidth }));
  if (joinType === "LEFT") return { here: shifted.map((a) => bindPendingArg(a, scope, state)), pending };
  for (const a of [...(left.pendingArgs ?? []), ...shifted]) {
    let bound: BoundExpr | undefined;
    try {
      bound = bindPendingArg(a, scope, state);
    } catch (e) {
      if (!(e instanceof SqlError)) throw e;
    }
    if (bound && !exprHasOuterRef(bound)) here.push(bound);
    else pending.push(a);
  }
  return { here, pending };
}

function bindFromItem(
  node: Node,
  state: BindState,
  outerScopes: readonly BindScope[],
): BoundFromResult {
  if (node.type === "indexed_table" || node.type === "not_indexed_table") {
    return bindFromItem(node.table, state, outerScopes);
  }

  if (node.type === "join_expr") {
    const leftRes = bindFromItem(node.left, state, outerScopes);
    const rightRes = bindFromItem(node.right, state, outerScopes);

    let joinType: JoinType = "INNER";
    let isNatural = false;
    if (node.operator === ",") {
      joinType = "CROSS";
    } else {
      const kws = extractKeywords(node.operator);
      if (kws.includes("RIGHT") || kws.includes("FULL")) {
        throw new UnsupportedError(`${kws.join(" ")} is not supported`);
      }
      if (kws.includes("NATURAL")) isNatural = true;
      if (kws.includes("LEFT")) joinType = "LEFT";
      else if (kws.includes("CROSS")) joinType = "CROSS";
      else joinType = "INNER";
    }

    const leftWidth = leftRes.plan.schema.length;
    const rightShiftedCols: ScopeColumn[] = rightRes.scope.columns.map((c) => ({
      ...c,
      ...(c.ftsHidden === undefined ? { index: c.index + leftWidth } : {}),
      ...(joinType === "LEFT" ? { nullableFromLeftJoin: true } : {}),
    }));
    const rightShiftedRowids: RowidSource[] = rightRes.scope.rowidSources.map((rs) => ({
      ...rs,
      materialize: () => rs.materialize() + leftWidth,
    }));

    const combinedScope: BindScope = {
      columns: [...leftRes.scope.columns, ...rightShiftedCols],
      rowidSources: [...leftRes.scope.rowidSources, ...rightShiftedRowids],
      outerScopes,
    };

    let condition: BoundExpr | undefined;
    const hiddenRightIndexes = new Set<number>();

    if (isNatural) {
      if (node.specification) {
        throw new SqlError("a NATURAL join may not have an ON or USING clause");
      }
      const leftByCol = new Map<string, ScopeColumn>();
      for (const c of leftRes.scope.columns) {
        if (c.ftsHidden !== undefined) continue;
        if (!leftByCol.has(c.colName)) leftByCol.set(c.colName, c);
      }
      const eqs: BoundExpr[] = [];
      for (const rc of rightShiftedCols) {
        if (rc.ftsHidden !== undefined) continue;
        const lc = leftByCol.get(rc.colName);
        if (lc) {
          hiddenRightIndexes.add(rc.index);
          eqs.push({
            kind: "binary",
            op: "=",
            left: {
              kind: "col",
              index: lc.index,
              affinity: lc.affinity,
              collation: lc.collation,
              name: lc.origColName,
            },
            right: {
              kind: "col",
              index: rc.index,
              affinity: rc.affinity,
              collation: rc.collation,
              name: rc.origColName,
            },
          });
        }
      }
      if (eqs.length > 0) {
        condition = eqs.reduce((acc, cur) => ({ kind: "binary", op: "AND", left: acc, right: cur }));
      }
    } else if (node.specification) {
      if (node.specification.type === "join_on_specification") {
        condition = bindExpr(node.specification.expr, combinedScope, state, { allowAgg: false });
      } else if (node.specification.type === "join_using_specification") {
        const usingNames = (node.specification.expr.expr.items as Node[]).map(
          (id) => id.name as string,
        );
        const eqs: BoundExpr[] = [];
        for (const uName of usingNames) {
          const folded = asciiFold(uName);
          const lc = leftRes.scope.columns.find((c) => c.ftsHidden === undefined && c.colName === folded);
          const rc = rightShiftedCols.find((c) => c.ftsHidden === undefined && c.colName === folded);
          if (!lc || !rc) {
            throw new SqlError(
              `cannot join using column ${uName} - column not present in both tables`,
            );
          }
          hiddenRightIndexes.add(rc.index);
          eqs.push({
            kind: "binary",
            op: "=",
            left: {
              kind: "col",
              index: lc.index,
              affinity: lc.affinity,
              collation: lc.collation,
              name: lc.origColName,
            },
            right: {
              kind: "col",
              index: rc.index,
              affinity: rc.affinity,
              collation: rc.collation,
              name: rc.origColName,
            },
          });
        }
        if (eqs.length > 0) {
          condition = eqs.reduce((acc, cur) => ({ kind: "binary", op: "AND", left: acc, right: cur }));
        }
      }
    }

    const args = placePendingArgs(leftRes, rightRes, leftWidth, joinType, combinedScope, state);
    if (args.here.length > 0) condition = andAll(condition ? [condition, ...args.here] : args.here);

    if (joinType === "CROSS" && condition !== undefined) {
      joinType = "INNER";
    }
    if (joinType === "LEFT" && condition === undefined) {
      condition = { kind: "literal", value: sqlInt(1n) };
    }

    const finalCols = combinedScope.columns.map((c) =>
      c.ftsHidden === undefined && hiddenRightIndexes.has(c.index) ? { ...c, hiddenFromStar: true } : c,
    );

    const joinPlan: LogicalPlan = {
      kind: "join",
      joinType,
      left: leftRes.plan,
      right: rightRes.plan,
      condition,
      schema: [...leftRes.plan.schema, ...rightRes.plan.schema],
    };

    return {
      plan: joinPlan,
      scope: {
        columns: finalCols,
        rowidSources: combinedScope.rowidSources,
        outerScopes,
      },
      ...(args.pending.length > 0 ? { pendingArgs: args.pending } : {}),
    };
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
        input: subPlan,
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
    return bindFromItem(inner, state, outerScopes);
  }

  if (source.type === "func_call") return bindTableFunction(source, aliasName, state, outerScopes);

  const { name } = unwrapSchemaObject(source);
  const effectiveAlias = aliasName ?? name;
  if (!state.ctes.has(asciiFold(name)) && !state.catalog.tablesByFoldedName.has(asciiFold(name))) {
    const relation = catalogRelation(name, effectiveAlias, state.catalog);
    if (relation) return bindCatalogRelation(relation, effectiveAlias, outerScopes);
  }
  let plan = bindTableRefToScan(name, effectiveAlias, state);
  const foldedAlias = asciiFold(effectiveAlias);
  const cols: ScopeColumn[] = [];
  const rowidSources: RowidSource[] = [];

  if (plan.kind === "scan") {
    const { tableId } = plan;
    const nameSource = (columnId: number): NameSource => ({ tableId, columnId, named: aliasName === undefined });
    state.names?.table(source.type === "member_expr" ? source.property : source, tableId);
    const ftsSourceId = plan.table.fts ? state.allocFtsSourceId() : undefined;
    if (ftsSourceId !== undefined) {
      plan = { ...plan, ftsSourceId };
    }
    const userColSet = new Set(plan.table.columns.map((c) => asciiFold(c.name)));
    const hasCollision =
      userColSet.has("rowid") || userColSet.has("_rowid_") || userColSet.has("oid");
    let ftsColCursor = 0;
    for (let idx = 0; idx < plan.columns.length; idx++) {
      const sc = plan.columns[idx]!;
      if (sc.isRowid && plan.table.rowidMode === "hidden_rowid") {
        const rowidIdx = idx;
        rowidSources.push({
          source: nameSource(0),
          tableAlias: foldedAlias,
          hasCollision,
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
        hasCollision,
        materialize: () => pkIdx,
      });
    }
  } else {
    for (let idx = 0; idx < plan.schema.length; idx++) {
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

// ---- 2. CTE / ORDER BY / LIMIT 共通ヘルパ ----

export function bindWithClause(
  withNode: Node,
  state: BindState,
  outerScopes: readonly BindScope[],
): BindState {
  if (withNode.recursiveKw) {
    throw new UnsupportedError("WITH RECURSIVE CTEs");
  }
  const childCtes = new Map(state.ctes);
  const childState = state.withCtes(childCtes);

  for (const cte of withNode.tables.items as Node[]) {
    const cteName = cte.table.name as string;
    const folded = asciiFold(cteName);
    let ctePlan = bindQueryNode(cte.expr.expr, childState, outerScopes);
    if (cte.columns) {
      const colNames = (cte.columns.expr.items as Node[]).map((id) => id.name as string);
      if (colNames.length !== ctePlan.schema.length) {
        throw new SqlError(
          `table ${cteName} has ${ctePlan.schema.length} values for ${colNames.length} columns`,
        );
      }
      ctePlan = {
        ...ctePlan,
        schema: ctePlan.schema.map((c, idx) => ({ ...c, name: colNames[idx]! })),
      };
    }
    childCtes.set(folded, ctePlan);
  }
  return childState;
}

export function parseSortSpec(spec: Node): {
  rawExpr: Node;
  dir: "ASC" | "DESC";
  nulls?: "FIRST" | "LAST";
} {
  const isSortSpec = spec.type === "sort_specification";
  const rawExpr = isSortSpec ? spec.expr : spec;
  const dir = isSortSpec ? parseDirection(spec.direction) : "ASC";
  let nulls: "FIRST" | "LAST" | undefined;
  if (isSortSpec && spec.nullHandlingKw) {
    const nkws = extractKeywords(spec.nullHandlingKw);
    if (nkws[1] === "FIRST") nulls = "FIRST";
    else if (nkws[1] === "LAST") nulls = "LAST";
  }
  return { rawExpr, dir, nulls };
}

/** 複合クエリ / DML 向けの ORDER BY 解決 (番号指定 + 任意式)。 */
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

/** `rawExpr` がトップレベル `identifier` または `identifier COLLATE C` の場合に別名解決を試みる。 */
function matchOrderByAlias(
  rawExpr: Node,
  aliasMap: ReadonlyMap<string, SelectAliasEntry>,
  state: BindState,
): { index: number; col: OutputColumn; collation: Collation } | null {
  if (rawExpr.type === "identifier") {
    const hit = aliasMap.get(asciiFold(rawExpr.name));
    if (hit) noteName(rawExpr, hit.source, state);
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
      noteName(rawExpr.left, hit.source, state);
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
  aliasMap: ReadonlyMap<string, SelectAliasEntry>,
  state: BindState,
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

    const aliasHit = matchOrderByAlias(rawExpr, aliasMap, state);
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

function extractCompoundTailClauses(node: Node): {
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

function extractLeadingWith(node: Node): { withClause?: Node; stripped: Node } {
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

function bindCompoundTree(
  node: Node,
  state: BindState,
  outerScopes: readonly BindScope[],
): LogicalPlan {
  if (node.type !== "compound_select_stmt") {
    return bindSingleSelect(node, state, outerScopes);
  }
  const left = bindCompoundTree(node.left, state, outerScopes);
  const right = bindCompoundTree(node.right, state, outerScopes);
  if (left.schema.length !== right.schema.length) {
    const opStr = extractKeywords(node.operator).join(" ");
    throw new SqlError(
      `SELECTs to the left and right of ${opStr} do not have the same number of result columns`,
    );
  }
  const kws = extractKeywords(node.operator);
  let op: CompoundOp;
  if (kws[0] === "UNION" && kws[1] === "ALL") op = "UNION ALL";
  else if (kws[0] === "UNION") op = "UNION";
  else if (kws[0] === "INTERSECT") op = "INTERSECT";
  else if (kws[0] === "EXCEPT") op = "EXCEPT";
  else throw new SqlError(`unknown compound operator: ${kws.join(" ")}`);

  // SQLite 互換: 左辺列に照合順序 (列または明示 COLLATE) があれば左辺、なければ右辺を採用。
  const mergedSchema: OutputColumn[] = left.schema.map((lc, i) => {
    const rc = right.schema[i]!;
    if (lc.hasCollation) return lc;
    if (rc.hasCollation) return { ...lc, collation: rc.collation, hasCollation: true };
    return lc;
  });

  return {
    kind: "compound",
    op,
    left,
    right,
    schema: mergedSchema,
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
    const activeState = withClause ? bindWithClause(withClause, state, outerScopes) : state;
    const { orderBy, limit, stripped } = extractCompoundTailClauses(withoutWith);
    let plan = bindCompoundTree(stripped, activeState, outerScopes);

    // ORDER BY の `a` は最初の腕の結果の列 `a` を指す。それが別名のない列の参照なら、名前は表の列から来ている。
    const direct = activeState.names ? firstArmColumns(stripped) : undefined;
    const outScope: BindScope = {
      columns: plan.schema.map((c, idx) => ({
        ...(direct?.[idx] ? { source: activeState.names!.sourceOf(direct[idx]) } : {}),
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
    if (orderBy) {
      const orderItems = bindSimpleOrderByClause(
        orderBy,
        (exprNode) => bindExpr(exprNode, outScope, activeState, { allowAgg: false }),
        plan.schema,
      );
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
        activeState = bindWithClause(cl, state, outerScopes);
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
    // 列の性質は 1 行目の式から取る (導出表として見たときは `derivedTableColumns` が全行を腕として扱う)。
    const schema: OutputColumn[] = Array.from({ length: colCount }, (_, idx) =>
      outputColumnOf(`column${idx + 1}`, rows[0]![idx]!),
    );
    return { kind: "values", rows, schema };
  }

  if (!selectClause) {
    throw new SqlError("missing SELECT clause");
  }

  // 1. FROM
  let plan: LogicalPlan;
  let fromScope: BindScope;
  if (fromClause) {
    const fromRes = bindFromClause(fromClause.expr, activeState, outerScopes);
    plan = fromRes.plan;
    fromScope = fromRes.scope;
  } else {
    plan = { kind: "values", rows: [[]], schema: [] };
    fromScope = { columns: [], rowidSources: [], outerScopes };
  }

  // 2. WHERE (集約禁止・トップレベル AND の FTS5 MATCH を抽出)
  const ftsCollector = new FtsCollector();
  if (whereClause) {
    if (astContainsAggregate(whereClause.expr)) {
      // 外側の列だけを引数に持つ集約 (外側の問い合わせの集約) なら bindExpr が UnsupportedError を投げる。
      try {
        bindExpr(whereClause.expr, fromScope, activeState, { allowAgg: false, ftsCollector });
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
            const hit = resolveScopeColumnInScope(qual, colName, fromScope);
            if (!hit) {
              throw new SqlError(`no such column: ${qual ? `${qual}.${colName}` : colName}`);
            }
            if (hit.col.ftsSourceId === undefined || hit.col.ftsHidden === "rank") {
              throw new SqlError("unable to use function MATCH in the requested context");
            }
            if (hit.depth > 0) {
              throw new UnsupportedError("correlated FTS5 MATCH predicate");
            }
            if (hit.col.nullableFromLeftJoin) {
              throw new SqlError("unable to use function MATCH in the requested context");
            }
            if (astContainsWindow(cNode.right)) {
              throw new UnsupportedError("window function in FTS5 MATCH query");
            }
            noteName(lhs, hit.col.source, activeState);
            const boundQuery = bindExpr(cNode.right, fromScope, activeState, { allowAgg: false });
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
      residualPreds.push(bindExpr(cNode, fromScope, activeState, { allowAgg: false, ftsCollector }));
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
    readonly directCol?: ScopeColumn;
    readonly outputName: string;
    readonly explicitAlias?: string;
  }[] = [];

  for (const rc of rawResultCols) {
    if (rc.type === "all_columns") {
      if (!fromClause) throw new SqlError("no tables specified");
      for (const c of fromScope.columns) {
        if (c.hiddenFromStar) continue;
        expandedItems.push({ directCol: c, outputName: c.origColName });
      }
    } else if (rc.type === "member_expr" && rc.property.type === "all_columns") {
      const targetTable = asciiFold(rc.object.name);
      const matched = fromScope.columns.filter((c) => c.tableAlias === targetTable && c.ftsHidden === undefined);
      if (matched.length === 0) {
        throw new SqlError(`no such table: ${rc.object.name}`);
      }
      const source = matched[0]!.source;
      if (source?.named) activeState.names?.table(rc.object, source.tableId);
      for (const c of matched) {
        expandedItems.push({ directCol: c, outputName: c.origColName });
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
    const aliasFallback = new Map<string, SelectAliasEntry>();
    for (let idx = 0; idx < expandedItems.length; idx++) {
      const it = expandedItems[idx]!;
      if (it.explicitAlias && it.exprNode && !astContainsAggregate(it.exprNode)) {
        try {
          const e = bindExpr(it.exprNode, fromScope, activeState, { allowAgg: false, ftsCollector, isAggQuery: true });
          aliasFallback.set(asciiFold(it.explicitAlias), {
            index: idx,
            expr: e,
            col: outputColumnOf(it.outputName, e),
          });
        } catch {
          // 別名フォールバック候補の作成失敗は無視 (参照された場合に本解決側でエラー化する)
        }
      }
    }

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
          if (target.directCol) {
            gExpr = {
              kind: "col",
              index: target.directCol.index,
              affinity: target.directCol.affinity,
              collation: target.directCol.collation,
              name: target.directCol.origColName,
            };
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
        gExpr = bindExpr(gNode, fromScope, activeState, {
          allowAgg: false,
          selectAliases: aliasFallback,
          preferAliasOverFrom: false,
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
  const aliasMap = new Map<string, SelectAliasEntry>();

  for (let idx = 0; idx < expandedItems.length; idx++) {
    const it = expandedItems[idx]!;
    let bound: BoundExpr;
    if (it.directCol) {
      bound = {
        kind: "col",
        index: it.directCol.index,
        affinity: it.directCol.affinity,
        collation: it.directCol.collation,
        name: it.directCol.origColName,
      };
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
      it.directCol || it.explicitAlias !== undefined ? it.outputName : resultColumnName(it.exprNode!, bound, fromScope);
    const col: OutputColumn = outputColumnOf(
      outputName,
      bound,
      it.directCol?.origTableName ??
        (it.exprNode?.type === "member_expr" && it.exprNode.object.type === "identifier"
          ? (it.exprNode.object.name as string)
          : undefined),
    );
    projSchema.push(col);
    const foldedOut = asciiFold(outputName);
    if (it.explicitAlias || !aliasMap.has(foldedOut)) {
      const source =
        !activeState.names || it.explicitAlias !== undefined ? undefined : it.directCol ? it.directCol.source : activeState.names.sourceOf(it.exprNode!);
      aliasMap.set(foldedOut, { index: idx, expr: bound, col, ...(source ? { source } : {}) });
    }
  }

  const rawHaving =
    isAggQuery && havingClause
      ? bindExpr(havingClause.expr, fromScope, activeState, {
          allowAgg: true,
          aggCollector,
          selectAliases: aliasMap,
          preferAliasOverFrom: false,
          ftsCollector,
          isAggQuery: true,
        })
      : undefined;
  if (rawHaving && someExpr(rawHaving, isWindowPlaceholder)) {
    // HAVING は窓関数より先に評価されるので、窓関数を指す出力別名は使えない (SQLite と同じく誤用)。
    throw new SqlError("misuse of aliased window function");
  }

  const rawOrderSpecs = orderByClause
    ? prebindOrderBySpecs(orderByClause, projSchema, aliasMap, activeState, (rawExpr) =>
        bindExpr(rawExpr, fromScope, activeState, {
          allowAgg: isAggQuery,
          aggCollector,
          selectAliases: aliasMap,
          preferAliasOverFrom: false,
          windowCollector,
          ftsCollector,
          isAggQuery,
        }),
      )
    : undefined;

  // 5b. FTS5 MATCH / スコア列 (`bm25()` / `rank`) を各 scan に差し込み、JOIN 各段と全式をリマップ
  let resolvedHaving = rawHaving;
  let resolvedOrderSpecs = rawOrderSpecs;
  if (ftsCollector.hasAny()) {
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
        if (matches.length === 0 && scores.length === 0) {
          return { plan: p, colMap, scoreToCol };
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
        return {
          plan: {
            ...p,
            columns: [...p.columns, ...extraCols],
            schema: [...p.schema, ...extraSchema],
            ...(matches.length > 0 ? { ftsMatches: matches } : {}),
          },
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
        const a = aggCollector.aggregates[i]!;
        aggCollector.aggregates[i] = {
          ...a,
          args: a.args.map(remapRoot),
          ...(a.filter ? { filter: remapRoot(a.filter) } : {}),
        };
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
  bindTableRefToScan,
};
