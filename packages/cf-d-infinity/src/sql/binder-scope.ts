// バインダ共通のスコープ管理・パラメータ割当・単一 `bindExpr` 式バインダ。
//
// 設計原則 (規則 1):
// - 式バインダはこのファイルの `bindExpr` 1 本のみ。`bindExprInUpsertScope` や `bindAggQueryExpr` のような
//   重複 AST スイッチは持たない。
// - `ScopeColumn.qualifiedOnly` により `excluded.*` を単一スコープ内で表現する。
// - 集約呼び出しは `opts.aggCollector` へ登録し負インデックスプレースホルダを返すことで、
//   後段の `BoundExpr` 変換パスに集約出力リライトを委譲する。
// - パラメータ番号は構文解析が文面の順に振ったもの (parameter 節の slot) をそのまま使う。上限 `MAX_PARAM_INDEX`
//   (10,000) の検査も構文解析が行う (`?1000000000` を即座に拒否する)。

import type { SortDirection } from "../codec/key";
import type { CatalogSnapshot, TableSchema } from "../contracts/phase1";
import { SqlError, UnsupportedError } from "../errors";
import {
  INT64_MAX,
  INT64_MIN,
  asciiFold,
  columnAffinity,
  sqlBlob,
  sqlInt,
  sqlNull,
  sqlReal,
  sqlText,
  type Affinity,
  type Collation,
  type SqlValue,
} from "../value";
import {
  exprCollation,
  exprCollationInfo,
  exprEquals,
  exprHasOuterRef,
  aggAcceptsArgCount,
  aggCallExprs,
  mapAggCallExprs,
  mapExpr,
  aggFuncOf,
  isAggregateFuncName,
  someExpr,
  type BoundAggCall,
  type BoundCaseWhen,
  type BoundExpr,
  type BinaryOp,
} from "./expr-ir";
import { isLateFunc } from "./connection-funcs";
import { KNOWN_SCALAR_FUNCS, acceptsArgCount } from "./functions";
import { JSON_EACH_VISIBLE_COLUMNS, JSON_TABLE_FUNCS } from "./json";
import { dropSortedSubtype } from "./json-subtype";
import type { CteDef } from "./binder-cte";
import { MAX_PARAM_INDEX, type Node } from "./parser";
import {
  mapPlanExprsAtDepth,
  subqueryResultColumn,
  windowCallExprs,
  type BoundFtsMatch,
  type BoundFtsScore,
  type ConflictAction,
  type LogicalPlan,
  type OrderByItem,
  type OutputColumn,
} from "./plan";
import {
  bindInRowList,
  bindRowOperand,
  compareRows,
  inRowSubquery,
  rowValueItems,
  rowValueMisused,
  scalarSubquery,
} from "./binder-row-values";
import { WINDOW_REF_BASE, astContainsWindow, bindWindowCall, isWindowOnlyFunc, isWindowRefIndex, type WindowCollector } from "./binder-window";

/** FTS5 スコア疑似列プレースホルダの基準 index。集約 (-(i+1)) と窓 (<= -1e9) の両方と非重複。 */
export const FTS_REF_BASE = -500_000_000;

export function isFtsRefIndex(index: number): boolean {
  return index <= FTS_REF_BASE && index > WINDOW_REF_BASE;
}

export function ftsRefOrdinal(index: number): number {
  return FTS_REF_BASE - index;
}

/** FTS5 の MATCH 右辺や `bm25()` 重みに許される純定数・パラメータ式か判定する。 */
export function isPureFtsConstExpr(expr: BoundExpr): boolean {
  return !someExpr(expr, (e) => {
    if (
      e.kind === "col" ||
      e.kind === "scalar_subquery" ||
      e.kind === "exists_subquery" ||
      e.kind === "in_subquery"
    ) {
      return true;
    }
    if (e.kind === "func") return isLateFunc(e.name);
    return false;
  });
}

export interface FtsScoreEntry {
  readonly sourceId: number;
  readonly spec: BoundFtsScore;
}

export class FtsCollector {
  private readonly matchesBySource = new Map<number, BoundFtsMatch[]>();
  readonly scores: FtsScoreEntry[] = [];
  usedBm25 = false;

  addMatch(sourceId: number, columnIndex: number | null, query: BoundExpr): void {
    let list = this.matchesBySource.get(sourceId);
    if (!list) {
      list = [];
      this.matchesBySource.set(sourceId, list);
    }
    list.push({ columnIndex, query });
  }

  addScore(sourceId: number, weights: readonly BoundExpr[], isRank: boolean): BoundExpr {
    if (!isRank) this.usedBm25 = true;
    let idx = this.scores.findIndex(
      (s) =>
        s.sourceId === sourceId &&
        s.spec.isRank === isRank &&
        s.spec.weights.length === weights.length &&
        s.spec.weights.every((w, i) => exprEquals(w, weights[i]!)),
    );
    if (idx < 0) {
      idx = this.scores.length;
      this.scores.push({ sourceId, spec: { isRank, weights } });
    }
    return {
      kind: "col",
      index: FTS_REF_BASE - idx,
      affinity: null,
      collation: "BINARY",
      noCollation: true,
      ...(isRank ? { name: "rank" } : {}),
    };
  }

  hasAny(): boolean {
    return this.matchesBySource.size > 0 || this.scores.length > 0;
  }

  matchesFor(sourceId: number | undefined): readonly BoundFtsMatch[] {
    return sourceId === undefined ? [] : (this.matchesBySource.get(sourceId) ?? []);
  }

  scoresFor(sourceId: number | undefined): { readonly scoreIdx: number; readonly spec: BoundFtsScore }[] {
    if (sourceId === undefined) return [];
    const out: { scoreIdx: number; spec: BoundFtsScore }[] = [];
    for (let i = 0; i < this.scores.length; i++) {
      const s = this.scores[i]!;
      if (s.sourceId === sourceId) out.push({ scoreIdx: i, spec: s.spec });
    }
    return out;
  }
}

/** SQL パラメータ番号 (`?N` / `?` / `:name`) の安全上限 (配列巨大確保 DoS 防止)。定義は構文解析 (parser.ts) にある。 */
export { MAX_PARAM_INDEX };

export const ROWID_ALIASES = new Set(["rowid", "_rowid_", "oid"]);

// ---- 1. AST ユーティリティ ----

export function extractKeywords(node: Node): string[] {
  if (!node) return [];
  if (Array.isArray(node)) return node.flatMap(extractKeywords);
  if (typeof node === "string") return [node.toUpperCase()];
  if (node.type === "keyword" && typeof node.name === "string") return [node.name.toUpperCase()];
  return [];
}

export function unwrapSchemaObject(node: Node): { schema?: string; name: string } {
  if (node.type === "identifier") return { name: node.name };
  if (node.type === "member_expr") {
    const schema = node.object.name as string;
    const foldedSchema = asciiFold(schema);
    if (foldedSchema === "temp" || foldedSchema === "temporary") {
      throw new UnsupportedError(`TEMP schema "${schema}"`);
    }
    if (foldedSchema !== "main") {
      throw new UnsupportedError(`attached database schema "${schema}"`);
    }
    return { schema, name: node.property.name as string };
  }
  throw new SqlError(`invalid object name node: ${node.type}`);
}

/** 外側の括弧と COLLATE を剥がした式と、その照合順序。COLLATE が重なれば、外側 (後に書いた方) が勝つ。 */
export function stripCollate(node: Node): { readonly expr: Node; readonly collation?: Collation } {
  let expr = unwrapParens(node);
  let collation: Collation | undefined;
  while (expr.type === "binary_expr" && extractKeywords(expr.operator)[0] === "COLLATE") {
    collation ??= parseCollationName(expr.right.name);
    expr = unwrapParens(expr.left);
  }
  return collation === undefined ? { expr } : { expr, collation };
}

/** 1st, 2nd, 3rd, 4th … (SQLite の %r)。 */
export function ordinal(n: number): string {
  const teen = n % 100 >= 11 && n % 100 <= 13;
  return `${n}${teen ? "th" : (["th", "st", "nd", "rd"][n % 10] ?? "th")}`;
}

export function parseCollationName(raw: string): Collation {
  const folded = asciiFold(raw);
  if (folded === "binary") return "BINARY";
  if (folded === "nocase") return "NOCASE";
  if (folded === "rtrim") return "RTRIM";
  throw new SqlError(`no such collation sequence: ${raw}`);
}

export function parseDirection(dirNode: Node | undefined): SortDirection {
  if (!dirNode) return "ASC";
  if (dirNode.type === "sort_direction_desc") return "DESC";
  return "ASC";
}

export function extractDeclaredType(dataTypeNode: Node | undefined): {
  declaredType: string;
  hasParams: boolean;
} {
  if (!dataTypeNode) return { declaredType: "", hasParams: false };
  const hasParams = dataTypeNode.params !== undefined;
  // 構文解析が付けた文面 (SQLite と同じく書いたまま。`decimal(10,2)`) を使う。
  if (typeof dataTypeNode.span === "string") return { declaredType: dataTypeNode.span, hasParams };
  const namePart = dataTypeNode.name;
  const words = Array.isArray(namePart)
    ? namePart.map((w: Node) => String(w.text ?? w.name))
    : [String(namePart.text ?? namePart.name)];
  const base = words.join(" ");
  if (!hasParams) return { declaredType: base, hasParams: false };
  const paramItems = dataTypeNode.params.expr.items as Node[];
  const paramsStr = paramItems
    .map((p) => (p.type === "prefix_op_expr" ? `${p.operator}${p.expr.text}` : String(p.text)))
    .join(", ");
  return { declaredType: `${base}(${paramsStr})`, hasParams: true };
}

/** 数値リテラルの生テキストから SQLite 厳密精度 (int64 / float64) の SqlValue を作る。 */
export function parseNumberLiteralText(rawText: string, negated = false): SqlValue {
  const cleaned = rawText.replaceAll("_", "");
  if (cleaned.startsWith("0x") || cleaned.startsWith("0X")) {
    const hex = cleaned.slice(2).replace(/^0+(?=.)/, "");
    if (hex.length > 16) {
      throw new SqlError(`hex literal too big: ${rawText}`);
    }
    const u = BigInt("0x" + hex);
    const signed = BigInt.asIntN(64, u);
    if (!negated) return sqlInt(signed);
    // 10 進と違い、SQLite は符号を反転できない 16 進を REAL にせず拒む。
    if (signed === INT64_MIN) throw new SqlError(`hex literal too big: -${rawText}`);
    return sqlInt(-signed);
  }
  const hasFloatMarker =
    cleaned.includes(".") || cleaned.includes("e") || cleaned.includes("E");
  if (!hasFloatMarker) {
    let p = 0;
    while (p < cleaned.length && cleaned.charCodeAt(p) === 48) p++;
    if (p === cleaned.length) return sqlInt(0n);
    if (cleaned.length - p <= 19) {
      const mag = BigInt(cleaned.slice(p));
      if (negated) {
        const v = -mag;
        if (v >= INT64_MIN && v <= INT64_MAX) return sqlInt(v);
      } else if (mag <= INT64_MAX) {
        return sqlInt(mag);
      }
    }
    const f = Number(cleaned);
    return sqlReal(negated ? -f : f);
  }
  const f = Number(cleaned);
  return sqlReal(negated ? -f : f);
}

export function parseConflictAction(
  orActionNode: Node | undefined,
  isReplaceStmt = false,
): ConflictAction | undefined {
  if (isReplaceStmt) return "REPLACE";
  if (!orActionNode) return undefined;
  const kw = String(orActionNode.actionKw?.name ?? "").toUpperCase();
  switch (kw) {
    case "ABORT":
      return "ABORT";
    case "IGNORE":
      return "IGNORE";
    case "REPLACE":
      return "REPLACE";
    case "FAIL":
    case "ROLLBACK":
      throw new UnsupportedError(`ON CONFLICT ${kw}`);
    default:
      throw new SqlError(`unknown conflict action: ${kw}`);
  }
}

/**
 * 制約の ON CONFLICT 句。書いていなければ undefined。FAIL は失敗した文の途中までを残し、ROLLBACK は利用者の取引ごと終わらせるので、
 * 文の OR 句と同じく形で断る。
 */
export function parseConstraintConflict(clauses: readonly Node[] | undefined): ConflictAction | undefined {
  const clause = clauses?.find((cl) => cl.type === "on_conflict_clause");
  if (!clause) return undefined;
  const action = String(clause.resolutionKw?.name ?? "").toUpperCase();
  if (action === "ABORT" || action === "IGNORE" || action === "REPLACE") return action;
  throw new UnsupportedError(`column/table constraint ON CONFLICT ${action}`);
}

export function defaultColumnNameForAst(node: Node): string {
  if (node.type === "alias") return node.alias.name as string;
  // 構文解析が付けた結果の列の文面 (resultColumnName が列の参照でない式に使う名前)。
  if (typeof node.span === "string") return node.span;
  if (node.type === "identifier") return node.name as string;
  if (node.type === "member_expr") return node.property.name as string;
  if (node.type === "number_literal") return node.text as string;
  if (node.type === "string_literal") return `'${node.value}'`;
  if (node.type === "null_literal") return "NULL";
  if (node.type === "func_call") return `${node.name.name}(...)`;
  return "col";
}

/** 括弧を外した中身。副問い合わせと行の値の括弧は外さない (それ自体が式である)。 */
export function unwrapParens(node: Node): Node {
  let n = node;
  while (n?.type === "paren_expr" && n.expr.type !== "select_stmt" && n.expr.type !== "compound_select_stmt" && n.expr.type !== "list_expr") {
    n = n.expr;
  }
  return n;
}

/** ORDER BY と GROUP BY の項から、外側の括弧と COLLATE を外す。照合は一番外のもの (sqlite3ExprSkipCollate)。 */
export function bareTerm(node: Node): { readonly term: Node; readonly collation?: Collation } {
  let term = unwrapParens(node);
  let collation: Collation | undefined;
  while (term.type === "binary_expr" && extractKeywords(term.operator)[0] === "COLLATE") {
    collation ??= parseCollationName(term.right.name);
    term = unwrapParens(term.left);
  }
  return { term, ...(collation ? { collation } : {}) };
}

/**
 * 項 (`bareTerm` の後) が結果の列の番号なら、その位置 (0 から)。符号の付いた 32 bit の整数だけが番号で、範囲の外は誤り。
 * 小数や大きい整数は、ただの定数である (sqlite3ExprIsInteger)。`i` は項の位置。
 */
export function termPosition(term: Node, width: number, i: number, clause: "ORDER" | "GROUP"): number | undefined {
  let digits = term;
  let sign = 1n;
  while (digits.type === "prefix_op_expr" && (digits.operator === "-" || digits.operator === "+")) {
    if (digits.operator === "-") sign = -sign;
    digits = unwrapParens(digits.expr);
  }
  if (digits.type !== "number_literal") return undefined;
  const value = parseNumberLiteralText(digits.text, false);
  if (value?.tag !== "int" || value.value > 0x7fffffffn || value.value < 0n) return undefined;
  const pos = Number(sign * value.value);
  if (pos >= 1 && pos <= width) return pos - 1;
  throw new SqlError(`${ordinal(i + 1)} ${clause} BY term out of range - should be between 1 and ${width}`);
}

/**
 * 別名のない結果列 (SELECT の列と RETURNING) の名前。SQLite の generateColumnNames (short_column_names) と同じ規則:
 * - 列の参照 (`a`、`t.a`、`"a"`、括弧の中の `(a)`) は、参照先の列の宣言の名前 (導出表なら内側の列の名前)。
 *   rowid の別名は INTEGER PRIMARY KEY の列の名前、それがなければ "rowid"。
 * - それ以外の式は、構文解析が付けた文面 (前後の空白を除き、中の空白と注釈は残す)。
 * 列の参照かどうかは木の形で決め (集約の書き換えの後の形ではない)、名前は束縛した結果の列の位置で引く。
 */
export function resultColumnName(node: Node, bound: BoundExpr, scope: BindScope): string {
  const ref = unwrapParens(node);
  const colName: string | undefined =
    ref?.type === "identifier" ? ref.name : ref?.type === "member_expr" && ref.property?.type === "identifier" ? ref.property.name : undefined;
  if (colName !== undefined && bound.kind === "col") {
    if (isFtsRefIndex(bound.index) && bound.name !== undefined) {
      return bound.name;
    }
    const depth = bound.outerDepth ?? 0;
    const sc = depth === 0 ? scope : scope.outerScopes[depth - 1];
    const folded = asciiFold(colName);
    const columns = sc?.columns ?? [];
    const hit =
      columns.find((c) => c.index === bound.index && c.colName === folded) ??
      (ROWID_ALIASES.has(folded) ? columns.find((c) => c.index === bound.index) : undefined);
    if (hit) return hit.origColName;
    if (ROWID_ALIASES.has(folded)) return "rowid";
  }
  // FULL JOIN の USING で 1 つになった列は coalesce() なので、SQLite でも書いたままの文面が名前になる。
  return defaultColumnNameForAst(node);
}

/** AST に副問い合わせ (`SELECT` / 複合 `SELECT`) が含まれるか。 */
export function astContainsSubquery(node: Node): boolean {
  if (!node || typeof node !== "object") return false;
  if (node.type === "select_stmt" || node.type === "compound_select_stmt") return true;
  for (const key of Object.keys(node)) {
    if (key === "range" || key === "leading" || key === "trailing") continue;
    const val = node[key];
    if (Array.isArray(val)) {
      if (val.some(astContainsSubquery)) return true;
    } else if (val && typeof val === "object") {
      if (astContainsSubquery(val)) return true;
    }
  }
  return false;
}

export function astContainsAggregate(root: Node): boolean {
  // 長い AND / OR の連なりで呼び出しのスタックを使わないよう、残りを配列に積んで回る。
  const rest: unknown[] = [root];
  while (rest.length > 0) {
    const node = rest.pop() as Node;
    if (!node || typeof node !== "object") continue;
    if (Array.isArray(node)) {
      for (const item of node) rest.push(item);
      continue;
    }
    if (node.type === "select_stmt" || node.type === "compound_select_stmt") continue;
    if (node.type === "func_call") {
      const rawItems: Node[] = node.args?.expr?.args?.items ?? [];
      if (node.over) {
        // 窓関数そのものは集約ではない。引数・FILTER・窓定義の中の集約だけを数える。
        rest.push(node.filter, node.over);
      } else {
        const fnName = asciiFold(node.name.name);
        const isStar = rawItems.length === 1 && rawItems[0]!.type === "all_columns";
        if (isAggregateFuncName(fnName, isStar ? 1 : rawItems.length)) return true;
        if (node.filter) throw new SqlError("FILTER clause may only be used with aggregate functions");
      }
      for (const item of rawItems) rest.push(item);
      continue;
    }
    for (const key of Object.keys(node)) if (key !== "range" && key !== "leading" && key !== "trailing") rest.push(node[key]);
  }
  return false;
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

/**
 * 窓の ORDER BY と、集約の中の ORDER BY の項をバインドする。
 * どちらでも、項に書いた整数は列の番号ではなく定数である (SQLite と同じ)。
 */
export function bindSortTerms(orderByNode: Node | undefined, bindTerm: (n: Node) => BoundExpr): OrderByItem[] {
  if (!orderByNode) return [];
  return (orderByNode.specifications.items as Node[]).map((spec) => {
    const { rawExpr, dir, nulls } = parseSortSpec(spec);
    const expr = bindTerm(rawExpr);
    return { expr, dir, collation: exprCollation(expr), ...(nulls ? { nulls } : {}) };
  });
}

export function aggCallEquals(a: BoundAggCall, b: BoundAggCall): boolean {
  if (
    a.func !== b.func ||
    a.isStar !== b.isStar ||
    a.distinct !== b.distinct ||
    a.collation !== b.collation ||
    a.args.length !== b.args.length
  ) {
    return false;
  }
  if ((a.filter === undefined) !== (b.filter === undefined)) return false;
  if (a.filter && b.filter && !exprEquals(a.filter, b.filter)) return false;
  const ao = a.orderBy ?? [];
  const bo = b.orderBy ?? [];
  if (ao.length !== bo.length) return false;
  if (!ao.every((o, i) => o.dir === bo[i]!.dir && o.nulls === bo[i]!.nulls && o.collation === bo[i]!.collation && exprEquals(o.expr, bo[i]!.expr))) return false;
  return a.args.every((arg, i) => exprEquals(arg, b.args[i]!));
}

/**
 * 計画が、その計画の外の行を参照するか。副問い合わせの `correlated` は、これで決める (定義はここだけ)。
 * 計画の中の副問い合わせが、計画の中の行を参照するだけ (相関が中で終わる) なら偽。「組ごとの最新の行」を選ぶ副問い合わせは、
 * 中に自分の行への相関副問い合わせを持つが、外側の行には依らないので、1 度だけ評価すればよい。
 * 式の中の副問い合わせを 1 段入るごとに、外側への深さは 1 つ深くなる。導出表は深さを変えない。
 */
export function planReachesOutside(plan: LogicalPlan, depth = 0): boolean {
  let found = false;
  mapPlanExprsAtDepth(plan, depth, (e) => {
    found ||= someExpr(e, (n) => (n.kind === "col" ? (n.outerDepth ?? 0) > depth : "query" in n && planReachesOutside(n.query, depth + 1)));
    return e;
  });
  return found;
}

/**
 * 計画の式のどれかが、その式の置かれた行の外を見るか (exprHasOuterRef): 計画の外の行を参照する列か、相関副問い合わせを持つ。
 * 計画の中の行だけを参照する相関副問い合わせ (行ごとに評価するもの) があっても真になるので、planReachesOutside より広い。
 * 「計画が外の行に依るか」だけを知りたいなら planReachesOutside を使う。
 */
export function planHasOuterRef(plan: LogicalPlan): boolean {
  switch (plan.kind) {
    case "scan":
      return plan.predicates.some(exprHasOuterRef);
    case "values":
      return plan.rows.some((r) => r.some(exprHasOuterRef));
    case "empty":
    case "working_scan":
      return false;
    case "recursive":
      return (
        planHasOuterRef(plan.input) ||
        plan.arms.some(planHasOuterRef) ||
        (plan.orderBy ?? []).some((o) => exprHasOuterRef(o.expr)) ||
        [plan.limit, plan.offset].some((e) => e !== undefined && exprHasOuterRef(e))
      );
    case "filter":
      return exprHasOuterRef(plan.predicate) || planHasOuterRef(plan.input);
    case "project":
      return plan.exprs.some(exprHasOuterRef) || planHasOuterRef(plan.input);
    case "join":
      return (
        (plan.condition !== undefined && exprHasOuterRef(plan.condition)) ||
        planHasOuterRef(plan.left) ||
        planHasOuterRef(plan.right)
      );
    case "aggregate":
      return (
        plan.groupBy.some(exprHasOuterRef) ||
        plan.aggregates.some(
          (a) =>
            aggCallExprs(a).some(exprHasOuterRef),
        ) ||
        plan.bareExprs.some(exprHasOuterRef) ||
        planHasOuterRef(plan.input)
      );
    case "sort":
      return plan.orderBy.some((o) => exprHasOuterRef(o.expr)) || planHasOuterRef(plan.input);
    case "limit":
      return (
        exprHasOuterRef(plan.limit) ||
        (plan.offset !== undefined && exprHasOuterRef(plan.offset)) ||
        planHasOuterRef(plan.input)
      );
    case "distinct":
    case "subquery_scan":
    case "shared":
      return planHasOuterRef(plan.input);
    case "compound":
      return planHasOuterRef(plan.left) || planHasOuterRef(plan.right);
    case "table_func":
      return (
        plan.args.some(exprHasOuterRef) ||
        (plan.condition !== undefined && exprHasOuterRef(plan.condition)) ||
        planHasOuterRef(plan.input)
      );
    case "window":
      return (
        plan.calls.some((c) => windowCallExprs(c).some(exprHasOuterRef)) || planHasOuterRef(plan.input)
      );
    case "semi_join":
      return (
        plan.leftKeys.some(exprHasOuterRef) ||
        plan.rightKeys.some(exprHasOuterRef) ||
        (plan.residual !== undefined && exprHasOuterRef(plan.residual)) ||
        planHasOuterRef(plan.left) ||
        planHasOuterRef(plan.right)
      );
  }
}

// ---- 2. スコープ・バインダ状態 ----

/** 見える名前が、表の列そのものを指すときの、その列。導出表・CTE・VIEW の列にはない。 */
export interface NameSource {
  readonly tableId: number;
  /** 隠れた rowid は 0。INTEGER PRIMARY KEY の表の rowid は、その列。 */
  readonly columnId: number;
  /** 表に別名がなく、修飾 (`t.a` の `t`) が表の名前そのものであるか。 */
  readonly named: boolean;
}

/**
 * 束縛が解いた名前の字句の控え。ALTER TABLE が、VIEW と索引の文面のどの字句を書き換えるかを知るために使う (alter-schema.ts)。
 * 名前の解決の規則を 2 つ持たないように、普段の束縛そのものに控えさせる。
 */
export interface NameRecorder {
  column(id: Node, source: NameSource): void;
  table(id: Node, tableId: number): void;
}

export interface ScopeColumn {
  readonly source?: NameSource;
  readonly tableAlias: string; // folded (空文字は所属表なし)
  readonly origTableName?: string;
  readonly colName: string; // folded
  readonly origColName: string;
  readonly index: number;
  /** null は親和性なし (導出表の列の元が式・集約の結果)。 */
  readonly affinity: Affinity | null;
  readonly collation: Collation;
  readonly hiddenFromStar?: boolean;
  /** 宣言が HIDDEN の列 (json_each の json と root)。`*` のほか、`t.*` と NATURAL JOIN からも除く。 */
  readonly declaredHidden?: boolean;
  /** true のとき修飾付き (`table.col`) でのみ解決可能 (`ON CONFLICT DO UPDATE` の `excluded.*` 用)。 */
  readonly qualifiedOnly?: boolean;
  /** FTS5 の隠し列種別 (表名列または `rank`)。`*` / `t.*` / `NATURAL JOIN` / `USING` / `IN` から除外。 */
  readonly ftsHidden?: "table" | "rank";
  /** FTS5 スキャンの識別 ID (同じ表の自己結合を区別)。 */
  readonly ftsSourceId?: number;
  /** FTS5 表のユーザ列の 0 始まり列位置。 */
  readonly ftsColumnIndex?: number;
  /** 外部コンテンツ表の列: 文が値を読む列の記録先 (scan の `ftsReadColumns` と同じもの)。 */
  readonly ftsReadColumns?: Set<number>;
  /** `LEFT JOIN` 右側の NULL 補完対象なら true (`WHERE ... MATCH` を拒否)。 */
  readonly nullableFromOuterJoin?: boolean;
}

/** 名前に当たる列の、`BindScope.columns` での位置。2 つ以上なら coalesce になる。 */
export interface NameMatch {
  readonly at: readonly number[];
  readonly ambiguous: boolean;
}

/**
 * 結合の項 1 つ (SQLite の SrcItem)。左の括弧は開いて同じ並びに入れ、右の括弧の結合は 1 つの項にする。中の USING は、
 * 外の結合の規則には見えない。
 */
export interface JoinItem {
  /** `BindScope.columns` での範囲。 */
  readonly start: number;
  readonly end: number;
  /** USING / NATURAL で左の項と 1 つになった列。修飾のない名前は、left なら左、right なら右、full なら両方の列になる。 */
  readonly using?: { readonly kind: "left" | "right" | "full"; readonly names: ReadonlySet<string> };
  /** この項の右に RIGHT か FULL の結合がある (`*` を開くときに使う)。 */
  readonly leftOfRightJoin?: boolean;
  /** 右の括弧の結合。中で解いた、修飾のない名前と、`*` が開く列。 */
  readonly nested?: { readonly names: ReadonlyMap<string, NameMatch>; readonly star: readonly StarColumn[] };
}

/** `*` が開いた列。名前は `at` の列のもの、値は `value` の列 (2 つ以上なら coalesce)。 */
export interface StarColumn {
  readonly at: number;
  readonly value: readonly number[];
}

export interface RowidSource {
  readonly source?: NameSource;
  readonly tableAlias: string; // folded
  readonly qualifiedOnly?: boolean;
  /** 該当 Scan ノードの rowid 列位置を返す。 */
  readonly materialize: () => number;
}

export interface BindScope {
  readonly columns: ScopeColumn[];
  readonly rowidSources: RowidSource[];
  readonly outerScopes: readonly BindScope[];
  /** FROM が結合のときの項の並び。 */
  readonly items?: readonly JoinItem[];
  /**
   * SELECT の列に `AS` で付けた別名 (同じ名前なら先のもの)。ON・WHERE・GROUP BY・HAVING・ORDER BY と、その中の副問い合わせから
   * 見え、同じ段の列と rowid の次、外の段の列より先に当たる (SQLite の lookupName)。SELECT の列どうしからは見えない。
   */
  readonly aliases?: ReadonlyMap<string, SelectAlias>;
  /**
   * 副問い合わせから見た外側の段だけが持つ。その段の集約の登録先。副問い合わせの中の集約が、この段の列だけを引数に持つとき、
   * ここへ入る。集約を書けない場所 (WHERE など) に書いた副問い合わせからは見えない (`subqueryScopes`)。
   */
  readonly aggregates?: AggCollector;
}

/** `scope` の式の中に書いた副問い合わせの、外側の段 (内から順)。 */
export function subqueryScopes(scope: BindScope, opts: BindExprOptions): BindScope[] {
  const { aggregates: _, ...own } = scope;
  return [{ ...own, ...(opts.allowAgg && opts.aggCollector ? { aggregates: opts.aggCollector } : {}) }, ...scope.outerScopes];
}

export interface SelectAlias {
  /** 別名の指す式。使われた場所で束縛する。 */
  readonly node: Node;
  /** SELECT の列として束縛した式。集約と窓関数の仮の番号を、使える場所で共有する。 */
  bound?: BoundExpr;
}

export interface QueryBinderHooks {
  readonly bindQueryNode: (
    node: Node,
    state: BindState,
    outerScopes: readonly BindScope[],
  ) => LogicalPlan;
  /** `x IN 表名` の右辺。出力は宣言した列だけ。 */
  readonly bindInTable: (ref: Node, alias: string, state: BindState, outerScopes: readonly BindScope[]) => LogicalPlan;
}

/** フックのない束縛は DEFAULT の式だけ。SQLite も、副問い合わせのある DEFAULT を定数でないとして断る。 */
const notConstant = (): never => {
  throw new SqlError("default value of column is not constant");
};
const DEFAULT_NO_QUERY_HOOKS: QueryBinderHooks = { bindQueryNode: notConstant, bindInTable: notConstant };

export interface ParamCounter {
  /** 束縛した引数の最大の番号 (1 から)。文の引数の数は構文解析の paramCount と合わせて決める (binder.ts)。 */
  nextParamIdx: number;
  /** FTS5 FROM スキャンの一意 ID 採番。 */
  nextFtsSourceId?: number;
  /** 再帰 CTE の作業表の一意 ID 採番。 */
  nextWorkId?: number;
  /** 元の表を束縛している途中の外部コンテンツ表 (自分を元にした表を見分ける)。 */
  openFtsContents?: Set<number>;
  /** RETURNING を束縛している。RETURNING は、文の中で最後に束縛する。 */
  inReturning?: true;
}

/** TRIGGER の本体の中で、`OLD.x` と `NEW.x` を引く所。 */
export interface TriggerScope {
  resolve(qualifier: string, name: string): { readonly expr: BoundExpr; readonly source: NameSource } | undefined;
}

/** パラメータ割当・CTE・クエリフックを共有するバインダ状態。 */
export class BindState {
  readonly paramCounter: ParamCounter;

  constructor(
    readonly catalog: CatalogSnapshot,
    readonly hooks: QueryBinderHooks = DEFAULT_NO_QUERY_HOOKS,
    readonly ctes: Map<string, CteDef> = new Map(),
    paramCounter?: ParamCounter,
    /** 今束縛している VIEW の名前 (外から順)。空でなければ VIEW の中身を束縛している。 */
    readonly views: readonly string[] = [],
    /** 解いた名前を控える先。入れ子の VIEW の中身は別の文面なので、引き継がない。 */
    readonly names?: NameRecorder,
    /** TRIGGER の本体を束縛しているときだけ持つ。 */
    readonly trigger?: TriggerScope,
  ) {
    this.paramCounter = paramCounter ?? { nextParamIdx: 0 };
  }

  get nextParamIdx(): number {
    return this.paramCounter.nextParamIdx;
  }

  allocFtsSourceId(): number {
    const next = (this.paramCounter.nextFtsSourceId ?? 0) + 1;
    this.paramCounter.nextFtsSourceId = next;
    return next;
  }

  allocWorkId(): number {
    const next = (this.paramCounter.nextWorkId ?? 0) + 1;
    this.paramCounter.nextWorkId = next;
    return next;
  }

  /** パラメータ割当カウンタを共有しつつ CTE スコープだけを派生させる。 */
  withCtes(ctes: Map<string, CteDef>): BindState {
    return new BindState(this.catalog, this.hooks, ctes, this.paramCounter, this.views, this.names, this.trigger);
  }

  /**
   * parameter 節の番号 (0 から) を返す。番号は構文解析が文面の順に振った slot で、束縛の順や同じ節を 2 回束縛するかに
   * 依らない (束縛は FROM・WHERE を SELECT の列より先にたどるので、ここで数えると `?` が文面とずれる)。
   */
  allocParam(node: Node): { index: number; name?: string } {
    const slot = node.slot as number | undefined;
    if (slot === undefined) throw new SqlError(`unnumbered parameter: ${node.text}`);
    if (slot > this.paramCounter.nextParamIdx) this.paramCounter.nextParamIdx = slot;
    const text = node.text as string;
    return text.startsWith("?") ? { index: slot - 1 } : { index: slot - 1, name: text };
  }
}

export interface AggCollector {
  readonly aggregates: BoundAggCall[];
}

export interface ClauseAggregate {
  readonly name: string;
  /** この段の集約か。 */
  readonly own: boolean;
}

/** WHERE と ON に書いた集約の誤りを、SQLite と同じ文言で投げる。 */
export function checkClauseAggregates(found: readonly ClauseAggregate[], isAggQuery: boolean): void {
  if (!isAggQuery && found[0]) throw new SqlError(`misuse of aggregate function ${found[0].name}()`);
  const own = found.find((a) => a.own);
  if (own) throw new SqlError(`misuse of aggregate: ${own.name}()`);
}

export interface BindExprOptions {
  readonly allowAgg: boolean;
  readonly aggCollector?: AggCollector;
  /**
   * WHERE と ON に書いた集約の控え。SQLite は、この段が集約の問い合わせなら、外側の問い合わせの集約をここに書くことを許す。
   * それは SELECT の列を束縛するまで決まらないので、控えておいて後で確かめる (`checkClauseAggregates`)。
   */
  readonly clauseAggregates?: ClauseAggregate[];
  /** 窓関数の登録先。SELECT の出力式と ORDER BY だけが持つ (他の場所の窓関数は誤用)。 */
  readonly windowCollector?: WindowCollector;
  /** FTS5 `rank` / `bm25()` の登録先。 */
  readonly ftsCollector?: FtsCollector;
  /** 集約関数の引数 / FILTER 内なら true (`bm25()` を拒否、P2-4)。 */
  readonly inAggregate?: boolean;
  /** 集約クエリ (`GROUP BY` / `HAVING` / 集約関数あり) なら true (`bm25()` を拒否、P2-4)。 */
  readonly isAggQuery?: boolean;
}

/** テーブルの物理スロット (0..physicalSlots.length-1) をそのまま指すスコープを作る。 */
export function makePhysicalTableScope(
  table: TableSchema,
  alias: string,
  slotOffset = 0,
  qualifiedOnly = false,
): { columns: ScopeColumn[]; rowidSources: RowidSource[] } {
  const foldedAlias = asciiFold(alias);
  const source = (columnId: number): NameSource => ({ tableId: table.tableId, columnId, named: foldedAlias === asciiFold(table.name) });
  const columns: ScopeColumn[] = table.columns.map((c) => ({
    source: source(c.columnId),
    tableAlias: foldedAlias,
    origTableName: alias,
    colName: asciiFold(c.name),
    origColName: c.name,
    index: slotOffset + c.slotIndex,
    affinity: c.affinity,
    collation: c.collation,
    ...(qualifiedOnly ? { qualifiedOnly: true, hiddenFromStar: true } : {}),
  }));

  const rowidSources: RowidSource[] = [];
  if (table.rowidMode === "ipk") {
    const pkSlot = table.pkColumns[0]!.slotIndex;
    rowidSources.push({
      source: source(table.pkColumns[0]!.columnId),
      tableAlias: foldedAlias,
      ...(qualifiedOnly ? { qualifiedOnly: true } : {}),
      materialize: () => slotOffset + pkSlot,
    });
  } else if (table.rowidMode === "hidden_rowid") {
    rowidSources.push({
      source: source(0),
      tableAlias: foldedAlias,
      ...(qualifiedOnly ? { qualifiedOnly: true } : {}),
      materialize: () => slotOffset + 0,
    });
  }
  return { columns, rowidSources };
}

export interface ResolvedScopeColumn {
  readonly col: ScopeColumn;
  readonly depth: number;
}

/**
 * スコープ 1 つの中で名前に当たる列 (SQLite の lookupName)。USING / NATURAL で 1 つになった列は、INNER / LEFT なら左、
 * RIGHT なら右、FULL なら両方 (値は coalesce) になる。それ以外で 2 つ以上に当たれば曖昧。同じ名前の表が 2 つあるときの
 * `表.列` も同じ規則で決まる。
 */
export function matchName(sc: BindScope, foldedCol: string, foldedTable: string | undefined): NameMatch {
  let at: number[] = [];
  let ambiguous = false;
  for (const item of sc.items ?? [{ start: 0, end: sc.columns.length } satisfies JoinItem]) {
    const own = matchInItem(sc, item, foldedCol, foldedTable);
    if (own.at.length === 0) continue;
    if (at.length > 0) {
      const using = item.using?.names.has(foldedCol) ? item.using.kind : undefined;
      if (using === undefined) ambiguous = true;
      else if (using === "left") continue;
      else if (using === "right") {
        at = [];
        ambiguous = false;
      }
    }
    at.push(...own.at);
    ambiguous ||= own.ambiguous;
  }
  return { at, ambiguous };
}

/** 結合の項 1 つの中で名前に当たる列。 */
function matchInItem(sc: BindScope, item: JoinItem, foldedCol: string, foldedTable: string | undefined): NameMatch {
  if (item.nested && foldedTable === undefined) return item.nested.names.get(foldedCol) ?? { at: [], ambiguous: false };
  const at: number[] = [];
  for (let i = item.start; i < item.end; i++) {
    const c = sc.columns[i]!;
    if (c.colName === foldedCol && (foldedTable === undefined ? !c.qualifiedOnly : c.tableAlias === foldedTable)) at.push(i);
  }
  return { at, ambiguous: at.length > 1 };
}

/** `matchName` の列そのもの。 */
export function mergedColumns(
  sc: BindScope,
  foldedCol: string,
  foldedTable: string | undefined,
): { readonly columns: ScopeColumn[]; readonly ambiguous: boolean } {
  const { at, ambiguous } = matchName(sc, foldedCol, foldedTable);
  return { columns: at.map((i) => sc.columns[i]!), ambiguous };
}

/** 外部コンテンツ表の列を、文が値を読む列として記録する。 */
function markColumnRead(c: ScopeColumn): void {
  if (c.ftsColumnIndex !== undefined) c.ftsReadColumns?.add(c.ftsColumnIndex);
}

/** `mergedColumns` の列を読む式。2 つ以上なら coalesce になる。 */
export function mergedExpr(columns: readonly ScopeColumn[], depth: number): BoundExpr {
  columns.forEach(markColumnRead);
  const refs = columns.map(
    (m): BoundExpr => ({
      kind: "col",
      index: m.index,
      affinity: m.affinity,
      collation: m.collation,
      name: m.origColName,
      ...(depth > 0 ? { outerDepth: depth } : {}),
    }),
  );
  return refs.length === 1 ? refs[0]! : { kind: "func", name: "coalesce", args: refs };
}

export function resolveScopeColumnInScope(
  tableQual: string | undefined,
  colName: string,
  scope: BindScope,
): ResolvedScopeColumn | null {
  const foldedCol = asciiFold(colName);
  const foldedTable = tableQual !== undefined ? asciiFold(tableQual) : undefined;
  for (const [depth, sc] of [scope, ...scope.outerScopes].entries()) {
    const { columns, ambiguous } = mergedColumns(sc, foldedCol, foldedTable);
    if (ambiguous) throw new SqlError(`ambiguous column name: ${tableQual ? `${tableQual}.${colName}` : colName}`);
    if (columns.length > 0) return { col: columns[0]!, depth };
    // この段の別名に当たるので、外の段の列ではない。
    if (foldedTable === undefined && sc.aliases?.has(foldedCol)) return null;
  }
  return null;
}

/** 列の参照 (`a`・`t.a`・`main.t.a`) が指す列を控える。 */
export function noteName(node: Node, source: NameSource | undefined, state: BindState): void {
  if (!state.names || !source) return;
  const qualified = node.type === "member_expr";
  state.names.column(qualified ? node.property : node, source);
  if (qualified && source.named) state.names.table(node.object.type === "member_expr" ? node.object.property : node.object, source.tableId);
}

function bindFtsHiddenOrCol(
  node: Node,
  tableQual: string | undefined,
  colName: string,
  scope: BindScope,
  state: BindState,
  opts: BindExprOptions,
): BoundExpr | null {
  const hit = resolveScopeColumnInScope(tableQual, colName, scope);
  if (hit?.col.ftsHidden === "rank") {
    if (hit.depth > 0 || !opts.ftsCollector || hit.col.ftsSourceId === undefined) {
      throw new UnsupportedError("FTS5 rank outside direct SELECT scope");
    }
    noteName(node, hit.col.source, state);
    return opts.ftsCollector.addScore(hit.col.ftsSourceId, [], true);
  }
  if (hit?.col.ftsHidden === "table") {
    throw new UnsupportedError("direct reference to FTS5 hidden table column");
  }
  return resolveIdentifierInScope(
    tableQual,
    colName,
    scope,
    (alias, depth) => bindSelectAlias(alias, colName, depth, scope, state, opts),
    (source) => noteName(node, source, state),
  );
}

/** `scope` から `depth` 段外の SELECT の別名を、その段の列で束縛する。別名の式からは、同じ SELECT の別名は見えない。 */
function bindSelectAlias(
  alias: SelectAlias,
  name: string,
  depth: number,
  scope: BindScope,
  state: BindState,
  opts: BindExprOptions,
): BoundExpr {
  const level = depth === 0 ? scope : scope.outerScopes[depth - 1]!;
  const { aliases: _, ...own } = level;
  if (depth === 0) {
    const { bound } = alias;
    if (bound) {
      const holds = (test: (index: number) => boolean) =>
        someExpr(bound, (e) => e.kind === "col" && !e.outerDepth && test(e.index));
      const aggregates = holds((i) => i < 0 && !isWindowRefIndex(i) && !isFtsRefIndex(i));
      const windows = holds(isWindowRefIndex);
      if (aggregates && !(opts.allowAgg && opts.aggCollector)) throw new SqlError(`misuse of aliased aggregate ${name}`);
      if (windows && !opts.windowCollector) throw new SqlError(`misuse of aliased window function ${name}`);
      return bound;
    }
    return bindExpr(alias.node, own, state, opts);
  }
  // 集約と窓の仮の番号は、その段の登録先のもの。もう一度束縛せずに、同じものを外側の列として指す。
  if (astContainsAggregate(alias.node) || astContainsWindow(alias.node)) {
    if (astContainsWindow(alias.node)) throw new SqlError(`misuse of aliased window function ${name}`);
    if (!alias.bound || !level.aggregates) throw new SqlError(`misuse of aliased aggregate ${name}`);
    return shiftDepth(alias.bound, depth);
  }
  // 間の段の名前に当たらないように、空の段を挟んで束縛する。列の outerDepth は、置く場所から数えた段になる。
  const empty: BindScope = { columns: [], rowidSources: [], outerScopes: [] };
  const from: BindScope = {
    ...empty,
    outerScopes: [...Array.from({ length: depth - 1 }, () => empty), own, ...level.outerScopes],
  };
  return bindExpr(alias.node, from, state, { allowAgg: false });
}

function resolveIdentifierInScope(
  tableQual: string | undefined,
  colName: string,
  scope: BindScope,
  bindAlias: (alias: SelectAlias, depth: number) => BoundExpr,
  found: (source: NameSource | undefined) => void,
): BoundExpr | null {
  const foldedCol = asciiFold(colName);
  const foldedTable = tableQual !== undefined ? asciiFold(tableQual) : undefined;

  const searchOneScope = (sc: BindScope, depth: number): BoundExpr | null => {
    const { columns, ambiguous } = mergedColumns(sc, foldedCol, foldedTable);
    if (ambiguous) {
      throw new SqlError(
        `ambiguous column name: ${tableQual ? `${tableQual}.${colName}` : colName}`,
      );
    }
    if (columns.length > 0) {
      found(columns[0]!.source);
      return mergedExpr(columns, depth);
    }

    if (ROWID_ALIASES.has(foldedCol)) {
      const rowidMatches = sc.rowidSources.filter((rs) => {
        if (foldedTable === undefined) return !rs.qualifiedOnly;
        return rs.tableAlias === foldedTable;
      });
      if (rowidMatches.length === 1) {
        const idx = rowidMatches[0]!.materialize();
        found(rowidMatches[0]!.source);
        return {
          kind: "col",
          index: idx,
          affinity: "INTEGER",
          collation: "BINARY",
          name: colName,
          ...(depth > 0 ? { outerDepth: depth } : {}),
        };
      }
      if (rowidMatches.length > 1) {
        throw new SqlError(
          `ambiguous column name: ${tableQual ? `${tableQual}.${colName}` : colName}`,
        );
      }
    }
    const alias = foldedTable === undefined ? sc.aliases?.get(foldedCol) : undefined;
    return alias ? bindAlias(alias, depth) : null;
  };

  const localHit = searchOneScope(scope, 0);
  if (localHit) return localHit;

  for (let d = 0; d < scope.outerScopes.length; d++) {
    const outerHit = searchOneScope(scope.outerScopes[d]!, d + 1);
    if (outerHit) return outerHit;
  }
  return null;
}

// ---- 3. 単一式バインダ (`bindExpr`) ----

/** 行値どうしを比べられる記号の演算子。 */
const ROW_COMPARISON_OPS: ReadonlySet<string> = new Set(["=", "!=", "<", "<=", ">", ">="]);

/** 両辺をそのまま式としてバインドするだけの 2 項演算子なら、その名前。比較と IN などは、行値も受けるので含めない。 */
function plainBinaryOp(node: Node): BinaryOp | undefined {
  if (node.type !== "binary_expr") return undefined;
  if (typeof node.operator === "string") {
    return ROW_COMPARISON_OPS.has(node.operator) || node.operator === "==" || node.operator === "<>" ? undefined : (node.operator as BinaryOp);
  }
  const word = Array.isArray(node.operator) ? undefined : extractKeywords(node.operator)[0];
  return word === "AND" || word === "OR" ? word : undefined;
}

/** AND / OR の項がこれより多ければ、左に深い木でなく、釣り合った木にする。 */
const BALANCE_TERMS = 32;

/** 同じ AND か OR でつながる項を、並び順のまま 2 分木にする。評価の順も短絡も、左に深い木と変わらない。 */
function balanced(op: BinaryOp, terms: readonly BoundExpr[], from: number, to: number): BoundExpr {
  if (to - from === 1) return terms[from]!;
  const mid = (from + to + 1) >> 1;
  return { kind: "binary", op, left: balanced(op, terms, from, mid), right: balanced(op, terms, mid, to) };
}

/**
 * 式をバインドする。`a OR b OR c ...` のような連なりは、文面のとおりなら左に深い木になる。長さは SQLite と同じ 1,000 まであるので、
 * 再帰せずに左の端まで降りてから組み上げる。ORM がよく作る長い AND / OR は釣り合った木にし、後の段の再帰も浅くする。
 */
export function bindExpr(node: Node, scope: BindScope, state: BindState, opts: BindExprOptions): BoundExpr {
  if (node.type !== "binary_expr") return bindExprNode(node, scope, state, opts);
  const chain: { op: BinaryOp; right: Node }[] = [];
  let first = node;
  for (let op = plainBinaryOp(first); op !== undefined; op = plainBinaryOp(first)) {
    chain.push({ op, right: first.right });
    first = first.left;
  }
  let bound = bindExprNode(first, scope, state, opts);
  while (chain.length > 0) {
    const op = chain[chain.length - 1]!.op;
    const terms = [bound];
    while (chain[chain.length - 1]?.op === op) terms.push(bindExpr(chain.pop()!.right, scope, state, opts));
    bound =
      (op === "AND" || op === "OR") && terms.length > BALANCE_TERMS
        ? balanced(op, terms, 0, terms.length)
        : terms.reduce((left, right) => ({ kind: "binary", op, left, right }));
  }
  return bound;
}

function bindExprNode(
  node: Node,
  scope: BindScope,
  state: BindState,
  opts: BindExprOptions,
): BoundExpr {
  switch (node.type) {
    case "paren_expr":
      if (node.expr.type === "select_stmt" || node.expr.type === "compound_select_stmt") {
        const query = state.hooks.bindQueryNode(node.expr, state, subqueryScopes(scope, opts));
        if (query.schema.length !== 1) {
          throw new SqlError(`sub-select returns ${query.schema.length} columns - expected 1`);
        }
        return scalarSubquery(query);
      }
      if (node.expr.type === "list_expr") {
        throw rowValueMisused();
      }
      return bindExpr(node.expr, scope, state, opts);

    case "null_literal":
      return { kind: "literal", value: sqlNull() };

    case "boolean_literal":
      return { kind: "literal", value: sqlInt(node.value ? 1n : 0n) };

    case "number_literal":
      return { kind: "literal", value: parseNumberLiteralText(node.text, false) };

    case "string_literal":
      return { kind: "literal", value: sqlText(node.value) };

    case "blob_literal":
      return { kind: "literal", value: sqlBlob(new Uint8Array(node.value)) };

    case "parameter": {
      const p = state.allocParam(node);
      return { kind: "param", index: p.index, ...(p.name ? { name: p.name } : {}) };
    }

    case "identifier": {
      const resolved = bindFtsHiddenOrCol(node, undefined, node.name, scope, state, opts);
      if (resolved) return resolved;
      // 二重引用符の名前は、列にも別名にも当たらなければ文字列になる (SQLITE_DBCONFIG_DQS_DML。D1 も同じ)。
      if ((node.text as string).startsWith('"')) return { kind: "literal", value: sqlText(node.name) };
      throw new SqlError(`no such column: ${node.name}`);
    }

    case "member_expr": {
      let tableName: string;
      let colName: string;
      if (node.object.type === "member_expr") {
        const schema = asciiFold(node.object.object.name);
        if (schema !== "main") {
          throw new UnsupportedError(`schema qualifier "${node.object.object.name}"`);
        }
        tableName = node.object.property.name;
        colName = node.property.name;
      } else {
        tableName = node.object.name;
        colName = node.property.name;
      }
      const resolved = bindFtsHiddenOrCol(node, tableName, colName, scope, state, opts);
      if (resolved) return resolved;
      const ofRow = node.object.type === "member_expr" ? undefined : state.trigger?.resolve(tableName, colName);
      if (ofRow) {
        noteName(node, ofRow.source, state);
        return ofRow.expr;
      }
      throw new SqlError(`no such column: ${tableName}.${colName}`);
    }

    case "prefix_op_expr": {
      const kws = extractKeywords(node.operator);
      if (kws[0] === "EXISTS") {
        const subPlan = state.hooks.bindQueryNode(node.expr.expr, state, subqueryScopes(scope, opts));
        return {
          kind: "exists_subquery",
          query: subPlan,
          negated: false,
          correlated: planReachesOutside(subPlan),
        };
      }
      if (kws[0] === "NOT") {
        const inner = bindExpr(node.expr, scope, state, opts);
        if (inner.kind === "exists_subquery") {
          return { ...inner, negated: !inner.negated };
        }
        return { kind: "unary", op: "NOT", expr: inner };
      }
      const op = node.operator as "-" | "+" | "~";
      if (op === "-" && node.expr.type === "number_literal") {
        return { kind: "literal", value: parseNumberLiteralText(node.expr.text, true) };
      }
      return { kind: "unary", op, expr: bindExpr(node.expr, scope, state, opts) };
    }

    case "postfix_op_expr": {
      const kws = extractKeywords(node.operator);
      const inner = bindExpr(node.expr, scope, state, opts);
      if (kws[0] === "ISNULL") return { kind: "is_null", expr: inner, negated: false };
      if (kws[0] === "NOTNULL" || (kws[0] === "NOT" && kws[1] === "NULL")) {
        return { kind: "is_null", expr: inner, negated: true };
      }
      throw new SqlError(`unknown postfix operator: ${kws.join(" ")}`);
    }

    case "binary_expr": {
      if (typeof node.operator === "string") {
        const op = node.operator === "==" ? "=" : node.operator === "<>" ? "!=" : node.operator;
        const left = bindRowOperand(node.left, scope, state, opts);
        return compareRows(op as BinaryOp, left, bindRowOperand(node.right, scope, state, opts));
      }
      const kws = extractKeywords(node.operator);
      const joined = kws.join(" ");

      if (joined === "COLLATE") {
        const inner = bindExpr(node.left, scope, state, opts);
        const coll = parseCollationName(node.right.name);
        return { kind: "collate", expr: inner, collation: coll };
      }
      if (
        joined === "IS" || joined === "IS NOT DISTINCT FROM" ||
        joined === "IS NOT" || joined === "IS DISTINCT FROM"
      ) {
        const negated = joined === "IS NOT" || joined === "IS DISTINCT FROM";
        const op = negated ? "IS NOT" : "IS";
        if (node.right.type === "null_literal") {
          return { kind: "is_null", expr: bindExpr(node.left, scope, state, opts), negated };
        }
        let bare = node.right;
        // SQLite は右辺の COLLATE を読み飛ばして TRUE / FALSE を探す。
        for (;;) {
          if (bare.type === "paren_expr") bare = bare.expr;
          else if (bare.type === "binary_expr" && extractKeywords(bare.operator)[0] === "COLLATE") bare = bare.left;
          else break;
        }
        if (bare.type === "boolean_literal") {
          // `x IS TRUE` は 1 との比較ではなく真偽の検査。x を真偽 (1 / 0 / NULL) にしてから比べる。
          const not: BoundExpr = { kind: "unary", op: "NOT", expr: bindExpr(node.left, scope, state, opts) };
          const truth: BoundExpr = bare.value ? { kind: "unary", op: "NOT", expr: not } : not;
          return { kind: "binary", op, left: truth, right: { kind: "literal", value: sqlInt(1n) } };
        }
        return compareRows(op, bindRowOperand(node.left, scope, state, opts), bindRowOperand(node.right, scope, state, opts));
      }
      if (joined === "IN" || joined === "NOT IN") {
        const negated = joined === "NOT IN";
        const left = rowValueItems(node.left)
          ? bindRowOperand(node.left, scope, state, opts)
          : [bindExpr(node.left, scope, state, opts)];
        return bindInRhs(left, node.right, negated, scope, state, opts);
      }
      if (
        joined === "LIKE" ||
        joined === "NOT LIKE" ||
        joined === "GLOB" ||
        joined === "NOT GLOB"
      ) {
        const negated = joined.startsWith("NOT ");
        const op = joined.endsWith("GLOB") ? "GLOB" : "LIKE";
        const left = bindExpr(node.left, scope, state, opts);
        let patternNode = node.right;
        let escapeExpr: BoundExpr | undefined;
        if (
          patternNode.type === "binary_expr" &&
          extractKeywords(patternNode.operator)[0] === "ESCAPE"
        ) {
          escapeExpr = bindExpr(patternNode.right, scope, state, opts);
          patternNode = patternNode.left;
        }
        const pattern = bindExpr(patternNode, scope, state, opts);
        return { kind: "like", op, negated, expr: left, pattern, escape: escapeExpr };
      }
      if (
        joined === "REGEXP" ||
        joined === "NOT REGEXP" ||
        joined === "MATCH" ||
        joined === "NOT MATCH"
      ) {
        throw new UnsupportedError(`${joined} operator`);
      }
      throw new SqlError(`unknown binary operator: ${joined}`);
    }

    case "between_expr": {
      const kws = extractKeywords(node.betweenKw);
      const negated = kws[0] === "NOT";
      const [target, low, high] = [node.left, node.begin, node.end].map((n) => bindRowOperand(n, scope, state, opts));
      if (target!.length > 1 || low!.length > 1 || high!.length > 1) {
        const inside: BoundExpr = {
          kind: "binary",
          op: "AND",
          left: compareRows(">=", target!, low!),
          right: compareRows("<=", target!, high!),
        };
        return negated ? { kind: "unary", op: "NOT", expr: inside } : inside;
      }
      return { kind: "between", expr: target![0]!, low: low![0]!, high: high![0]!, negated };
    }

    case "case_expr": {
      // 基の式が行値なら、WHEN ごとの `=` に直す。
      const baseRow = node.expr ? bindRowOperand(node.expr, scope, state, opts) : undefined;
      const base = baseRow?.length === 1 ? baseRow[0] : undefined;
      const whens: BoundCaseWhen[] = [];
      let elseExpr: BoundExpr | undefined;
      for (const cl of node.clauses as Node[]) {
        if (cl.type === "case_when") {
          whens.push({
            cond:
              baseRow && !base
                ? compareRows("=", baseRow, bindRowOperand(cl.condition, scope, state, opts))
                : bindExpr(cl.condition, scope, state, opts),
            result: bindExpr(cl.result, scope, state, opts),
          });
        } else if (cl.type === "case_else") {
          elseExpr = bindExpr(cl.result, scope, state, opts);
        }
      }
      return { kind: "case", base, whens, elseExpr };
    }

    case "cast_expr": {
      const arg = node.args.expr;
      const { declaredType } = extractDeclaredType(arg.dataType);
      return {
        kind: "cast",
        expr: bindExpr(arg.expr, scope, state, opts),
        targetType: declaredType,
        targetAffinity: columnAffinity(declaredType),
      };
    }

    case "func_call": {
      if (node.over) {
        return bindWindowCall(node, scope, state, opts);
      }
      const fnName = asciiFold(node.name.name);
      const funcArgs = node.args?.expr;
      const rawItems: Node[] = funcArgs ? funcArgs.args.items : [];
      const isStar = rawItems.length === 1 && rawItems[0]!.type === "all_columns";
      const distinct = Boolean(funcArgs?.distinctKw);
      if (isAggregateFuncName(fnName, isStar ? 1 : rawItems.length)) {
        if (!aggAcceptsArgCount(fnName, rawItems.length, isStar)) {
          throw new SqlError(`wrong number of arguments to function ${node.name.name}()`);
        }
        if (distinct && (isStar || rawItems.length !== 1)) {
          throw new SqlError("DISTINCT aggregates must have exactly one argument");
        }
        const func = aggFuncOf(fnName);
        const aggInnerOpts: BindExprOptions = {
          allowAgg: false,
          ...(opts.ftsCollector ? { ftsCollector: opts.ftsCollector } : {}),
          inAggregate: true,
          isAggQuery: true,
        };
        const boundArgs = isStar
          ? []
          : rawItems.map((it) => bindExpr(it, scope, state, aggInnerOpts));

        let filterExpr: BoundExpr | undefined;
        if (node.filter) {
          const whereClauseNode =
            node.filter.where.type === "paren_expr" ? node.filter.where.expr : node.filter.where;
          filterExpr = bindExpr(whereClauseNode.expr, scope, state, aggInnerOpts);
        }
        // 引数のない集約 (`count(ORDER BY x)`) の ORDER BY を、SQLite は読み飛ばす。
        const orderBy = rawItems.length > 0 && !isStar ? bindSortTerms(funcArgs?.orderBy, (n) => bindExpr(n, scope, state, aggInnerOpts)) : [];
        // 引数が外側の段の列だけなら、集約はその段のもの。
        const owner = aggregateOwner([...boundArgs, ...(filterExpr ? [filterExpr] : []), ...orderBy.map((o) => o.expr)]);
        const name = node.name.name as string;
        if (opts.clauseAggregates) {
          opts.clauseAggregates.push({ name, own: owner === 0 });
          // 後で必ず誤りになる。
          if (owner === 0) return { kind: "literal", value: null };
        } else if (!opts.allowAgg) {
          // 登録先があるのに書けないのは、集約でない問い合わせの ORDER BY。SQLite は別の段階で断り、文言が違う。
          throw new SqlError(opts.aggCollector ? `misuse of aggregate: ${name}()` : `misuse of aggregate function ${name}()`);
        }
        const collector = owner === 0 ? opts.aggCollector : scope.outerScopes[owner - 1]!.aggregates;
        if (!collector) throw new SqlError(`misuse of aggregate: ${name}()`);
        const collation = boundArgs.length > 0 ? exprCollation(boundArgs[0]!) : "BINARY";
        const written: BoundAggCall = {
          func,
          isStar: isStar || rawItems.length === 0,
          distinct,
          args: boundArgs,
          filter: filterExpr,
          // min / max の ORDER BY は名前だけ調べ、評価しない (SQLite は NEEDCOLL の集約で読み飛ばす)。
          ...(orderBy.length > 0 && func !== "min" && func !== "max" ? { orderBy } : {}),
          collation,
        };
        const call = owner === 0 ? written : mapAggCallExprs(written, (e) => shiftDepth(e, -owner));
        let aggIdx = collector.aggregates.findIndex((existing) => aggCallEquals(existing, call));
        if (aggIdx < 0) {
          aggIdx = collector.aggregates.length;
          collector.aggregates.push(call);
        }
        // 集約の結果は親和性を持たず、照合も持たない (SQLite の TK_AGG_FUNCTION)。ただし引数に明示 COLLATE が
        // あればそれが上へ伝わる (EP_Collate)。min / max の勝者を決める照合 (`call.collation`) とは別。
        // 負のインデックス -(aggIdx + 1) を仮プレースホルダとして返し、
        // バインド完了後の `rewriteForAggregateOutput` で `groupBy.length + aggIdx` へ確定解決する。
        const explicitArgColl = exprCollationInfo({ kind: "func", name: func, args: boundArgs });
        return {
          kind: "col",
          index: -(aggIdx + 1),
          ...(owner > 0 ? { outerDepth: owner } : {}),
          affinity: null,
          collation: explicitArgColl?.collation ?? "BINARY",
          ...(explicitArgColl ? { collationExplicit: true } : { noCollation: true }),
        };
      }

      if (isWindowOnlyFunc(fnName)) {
        throw new SqlError(`misuse of window function ${fnName}()`);
      }
      if (node.filter) {
        throw new SqlError("FILTER clause may only be used with aggregate functions");
      }
      if (fnName === "bm25") {
        if (isStar || rawItems.length === 0 || !opts.ftsCollector || opts.inAggregate || opts.isAggQuery) {
          throw new SqlError("unable to use function bm25 in the requested context");
        }
        const arg0 = unwrapParens(rawItems[0]!);
        let qual: string | undefined;
        let targetName: string;
        if (arg0?.type === "identifier") {
          targetName = arg0.name as string;
        } else if (arg0?.type === "member_expr" && arg0.property?.type === "identifier") {
          if (arg0.object.type === "member_expr") {
            if (asciiFold(arg0.object.object.name) !== "main") {
              throw new UnsupportedError(`schema qualifier "${arg0.object.object.name}"`);
            }
            qual = arg0.object.property.name as string;
          } else {
            qual = arg0.object.name as string;
          }
          targetName = arg0.property.name as string;
        } else {
          throw new SqlError("unable to use function bm25 in the requested context");
        }
        const hit = resolveScopeColumnInScope(qual, targetName, scope);
        if (!hit) {
          throw new SqlError(`no such column: ${qual ? `${qual}.${targetName}` : targetName}`);
        }
        if (hit.depth > 0 || hit.col.ftsHidden !== "table" || hit.col.ftsSourceId === undefined) {
          throw new SqlError("unable to use function bm25 in the requested context");
        }
        noteName(arg0, hit.col.source, state);
        const weights = rawItems.slice(1).map((wNode) => {
          const boundW = bindExpr(wNode, scope, state, { allowAgg: false });
          if (!isPureFtsConstExpr(boundW)) {
            throw new UnsupportedError("non-constant weight in bm25()");
          }
          return boundW;
        });
        return opts.ftsCollector.addScore(hit.col.ftsSourceId, weights, false);
      }
      if (!KNOWN_SCALAR_FUNCS.has(fnName)) {
        // FTS5 の補助関数。「関数がない」では書き間違いに見えるので、対応していないと言う。
        if (fnName === "snippet" || fnName === "highlight") throw new UnsupportedError(`the FTS5 function ${fnName}()`);
        throw new SqlError(`no such function: ${node.name.name}`);
      }
      if (isStar || !acceptsArgCount(fnName, rawItems.length)) {
        throw new SqlError(`wrong number of arguments to function ${node.name.name}()`);
      }
      if (funcArgs?.orderBy) {
        throw new SqlError(`ORDER BY may not be used with non-aggregate ${node.name.name}()`);
      }
      const boundArgs = rawItems.map((a) => bindExpr(a, scope, state, opts));
      if (fnName === "likelihood" && boundArgs.length === 2) {
        const p = boundArgs[1]!;
        const v = p.kind === "literal" && p.value?.tag === "real" ? p.value.value : -1;
        if (v < 0 || v > 1) throw new SqlError("second argument to likelihood() must be a constant between 0.0 and 1.0");
      }
      return { kind: "func", name: fnName, args: boundArgs };
    }

    case "raise_expr":
      return bindRaise(node, scope, state, opts);

    default:
      throw new UnsupportedError(`expression node "${node.type}"`);
  }
}

/** RAISE(IGNORE) と RAISE(ABORT, 文言)。文の途中までの書込を残して誤りになる FAIL と、取引ごと戻す ROLLBACK は断る。 */
function bindRaise(node: Node, scope: BindScope, state: BindState, opts: BindExprOptions): BoundExpr {
  if (!state.trigger) throw new SqlError("RAISE() may only be used within a trigger-program");
  const [type, message] = node.args.expr.items as Node[];
  const action = String(type!.typeKw.name).toUpperCase();
  if (action === "FAIL" || action === "ROLLBACK") throw new UnsupportedError(`RAISE(${action})`);
  return { kind: "func", name: "raise", args: message ? [bindExpr(message, scope, state, opts)] : [] };
}

/**
 * 引数・FILTER・ORDER BY が `exprs` の集約が、何段外の問い合わせのものか (SQLite の sqlite3ReferencesSrcList)。式が指す列の
 * うち、いちばん内側の段になる。列を指さない集約 (count(*)・sum(1)) は、書かれた段のもの。
 */
function aggregateOwner(exprs: readonly BoundExpr[]): number {
  let owner = Infinity;
  for (const e of exprs) {
    eachOuterCol(e, (n, inside) => {
      owner = Math.min(owner, (n.outerDepth ?? 0) - inside);
      return n;
    });
  }
  return owner === Infinity ? 0 : owner;
}

/** 式を、段が `delta` だけ内側 (負なら外側) の場所へ移す。式の置かれた段か、その外の列だけが動く。 */
function shiftDepth(expr: BoundExpr, delta: number): BoundExpr {
  return eachOuterCol(expr, (n) => {
    const { outerDepth = 0, ...rest } = n;
    return outerDepth + delta === 0 ? rest : { ...rest, outerDepth: outerDepth + delta };
  });
}

/** 式の置かれた段か、その外の列に `fn` を当てる。`inside` は、列が式の中の副問い合わせの何段目にあるか。 */
function eachOuterCol(
  expr: BoundExpr,
  fn: (col: Extract<BoundExpr, { kind: "col" }>, inside: number) => BoundExpr,
): BoundExpr {
  const visit = (e: BoundExpr, inside: number): BoundExpr =>
    mapExpr(e, (n) => {
      if (n.kind === "col") return (n.outerDepth ?? 0) >= inside ? fn(n, inside) : n;
      if (n.kind !== "scalar_subquery" && n.kind !== "exists_subquery" && n.kind !== "in_subquery") return n;
      return n.correlated ? { ...n, query: mapPlanExprsAtDepth(n.query, inside + 1, visit) } : n;
    });
  return visit(expr, 0);
}

/** `left [NOT] IN 右辺`。左辺が行値なら 2 列以上。 */
function bindInRhs(
  row: readonly BoundExpr[],
  rhsNode: Node,
  negated: boolean,
  scope: BindScope,
  state: BindState,
  opts: BindExprOptions,
): BoundExpr {
  const left = row[0]!;
  if (rhsNode.type === "paren_expr") {
    let inner = rhsNode.expr;
    if (inner.type === "list_expr" && inner.items.length === 1) {
      // 副問い合わせだけが並んだ `IN ((SELECT …))` は、`IN (SELECT …)` と同じ。
      const only = unwrapParens(inner.items[0]);
      if (only.type === "paren_expr" && only.expr.type !== "list_expr") inner = only.expr;
    }
    if (inner.type === "select_stmt" || inner.type === "compound_select_stmt") {
      const subPlan = state.hooks.bindQueryNode(inner, state, subqueryScopes(scope, opts));
      if (row.length > 1) return inRowSubquery(row, subPlan, negated);
      if (subPlan.schema.length !== 1) {
        throw new SqlError(`sub-select returns ${subPlan.schema.length} columns - expected 1`);
      }
      const rhs = subqueryResultColumn(subPlan);
      return {
        kind: "in_subquery",
        expr: left,
        query: subPlan,
        negated,
        correlated: planReachesOutside(subPlan),
        rhsAffinity: rhs.affinity,
        rhsCollation: rhs.collation,
      };
    }
    if (row.length > 1) {
      return bindInRowList(row, inner.type === "list_expr" ? inner.items : [inner], negated, scope, state, opts);
    }
    if (inner.type === "list_expr") {
      const list = (inner.items as Node[]).map((it) => bindExpr(it, scope, state, opts));
      return { kind: "in_list", expr: left, list, negated };
    }
    return { kind: "in_list", expr: left, list: [bindExpr(inner, scope, state, opts)], negated };
  }
  if (rhsNode.type === "identifier" || rhsNode.type === "member_expr") {
    const { name } = unwrapSchemaObject(rhsNode);
    const subPlan = state.hooks.bindInTable(rhsNode, name, state, subqueryScopes(scope, opts));
    if (row.length > 1) return inRowSubquery(row, subPlan, negated);
    if (subPlan.schema.length !== 1) {
      throw new SqlError(`sub-select returns ${subPlan.schema.length} columns - expected 1`);
    }
    const col = subPlan.schema[0]!;
    return {
      kind: "in_subquery",
      expr: left,
      query: subPlan,
      negated,
      correlated: planReachesOutside(subPlan),
      rhsAffinity: col.affinity,
      rhsCollation: { collation: col.collation, explicit: false },
    };
  }
  // 表値関数を括弧なしで書く形。json_each は 8 列なので、SQLite でもどの引数でも誤りになる。
  const func = rhsNode.type === "func_call" ? (rhsNode.name.name as string) : undefined;
  if (func !== undefined && JSON_TABLE_FUNCS.has(asciiFold(func))) {
    throw new SqlError(`sub-select returns ${JSON_EACH_VISIBLE_COLUMNS} columns - expected 1`);
  }
  if (func !== undefined) throw new SqlError(`no such table: ${func}`);
  throw new UnsupportedError(`IN with a ${rhsNode.type} on the right`);
}
