// 窓関数 (`f(...) OVER (...)`) と `WINDOW` 句のバインド。
//
// 設計:
// - 窓関数の呼出しは `WindowCollector` に登録し、`col` のプレースホルダ (index = WINDOW_REF_BASE - k) を返す。
//   SELECT のバインド後に `binder-query.ts` が窓ノードを差し込み、プレースホルダを窓ノードの出力列へ確定させる。
//   集約クエリでは窓の引数・区分・順序も集約出力へ書き換えてから窓ノードに渡す (窓は集約と HAVING の後に走る)。
// - 窓関数の結果は SQLite と同じく親和性も照合も持たない (`noCollation`)。
// - 拒否は文の形だけで決まる (規則 4): GROUPS 枠、EXCLUDE (NO OTHERS 以外)、窓集約の DISTINCT は UnsupportedError。
//   SQLite 自身が拒否する形 (不正な枠、名前付き窓の上書き、引数の誤り) は SQLite と同じ文言の SqlError。
// - 枠の offset はバインド時に定数へ評価して検査する (SQLite も列参照やパラメータを受け付けない)。

import { SqlError, UnsupportedError } from "../errors";
import { applyAffinity, asciiFold, sqlInt, type Collation, type SqlValue } from "../value";
import { evalExprSync, exprCollation, isAggregateFuncName, someExpr, type BoundExpr } from "./expr";
import { KNOWN_SCALAR_FUNCS } from "./functions";
import type { Node } from "./parser";
import type {
  OrderByItem,
  WindowCall,
  WindowFrame,
  WindowFrameBound,
  WindowFuncName,
  WindowSpec,
} from "./plan";
import {
  bindExpr,
  extractKeywords,
  parseDirection,
  type BindExprOptions,
  type BindScope,
  type BindState,
} from "./binder-scope";

/** 窓関数プレースホルダの基準 index。集約プレースホルダ (-(aggIdx+1)) と重ならない。 */
export const WINDOW_REF_BASE = -1_000_000_000;

export function isWindowRefIndex(index: number): boolean {
  return index <= WINDOW_REF_BASE;
}

/** プレースホルダ index から呼出し番号 k を得る。 */
export function windowRefOrdinal(index: number): number {
  return WINDOW_REF_BASE - index;
}

/** 名前付き窓の解決済み定義 (AST のまま持ち、使う場所のスコープでバインドする)。 */
export interface ResolvedWindowAst {
  readonly partitionBy?: Node;
  readonly orderBy?: Node;
  readonly frame?: Node;
}

export interface WindowCollector {
  readonly calls: WindowCall[];
  readonly named: ReadonlyMap<string, ResolvedWindowAst>;
}

/** 窓専用関数と引数個数の範囲。 */
const WINDOW_ONLY_FUNCS = new Map<string, { readonly min: number; readonly max: number }>([
  ["row_number", { min: 0, max: 0 }],
  ["rank", { min: 0, max: 0 }],
  ["dense_rank", { min: 0, max: 0 }],
  ["percent_rank", { min: 0, max: 0 }],
  ["cume_dist", { min: 0, max: 0 }],
  ["ntile", { min: 1, max: 1 }],
  ["lag", { min: 1, max: 3 }],
  ["lead", { min: 1, max: 3 }],
  ["first_value", { min: 1, max: 1 }],
  ["last_value", { min: 1, max: 1 }],
  ["nth_value", { min: 2, max: 2 }],
]);

export function isWindowOnlyFunc(foldedName: string): boolean {
  return WINDOW_ONLY_FUNCS.has(foldedName);
}

/** AST に (サブクエリの外で) 窓関数呼出しがあるか。 */
export function astContainsWindow(node: Node): boolean {
  if (!node || typeof node !== "object") return false;
  if (node.type === "select_stmt" || node.type === "compound_select_stmt") return false;
  if (node.type === "func_call" && node.over) return true;
  for (const key of Object.keys(node)) {
    if (key === "range" || key === "leading" || key === "trailing") continue;
    const val = node[key];
    if (Array.isArray(val)) {
      if (val.some(astContainsWindow)) return true;
    } else if (val && typeof val === "object") {
      if (astContainsWindow(val)) return true;
    }
  }
  return false;
}

/** `window_definition` を、元にする名前付き窓と合成する (SQLite `sqlite3WindowChain` と同じ規則)。 */
function resolveWindowDefinition(
  def: Node,
  named: ReadonlyMap<string, ResolvedWindowAst>,
): ResolvedWindowAst {
  if (!def.baseWindowName) {
    return { partitionBy: def.partitionBy, orderBy: def.orderBy, frame: def.frame };
  }
  const baseName = def.baseWindowName.name as string;
  const base = named.get(asciiFold(baseName));
  if (!base) throw new SqlError(`no such window: ${baseName}`);
  if (def.partitionBy) throw new SqlError(`cannot override PARTITION clause of window: ${baseName}`);
  if (def.orderBy && base.orderBy) throw new SqlError(`cannot override ORDER BY clause of window: ${baseName}`);
  if (base.frame) throw new SqlError(`cannot override frame specification of window: ${baseName}`);
  return { partitionBy: base.partitionBy, orderBy: def.orderBy ?? base.orderBy, frame: def.frame };
}

/** `WINDOW w AS (...), ...` を名前から定義への表にする。後の定義は前の定義を元にできる。 */
export function collectNamedWindows(windowClause: Node | undefined): Map<string, ResolvedWindowAst> {
  const named = new Map<string, ResolvedWindowAst>();
  if (!windowClause) return named;
  for (const nw of windowClause.namedWindows.items as Node[]) {
    const def = nw.window.type === "paren_expr" ? nw.window.expr : nw.window;
    named.set(asciiFold(nw.name.name as string), resolveWindowDefinition(def, named));
  }
  return named;
}

const DEFAULT_FRAME: WindowFrame = {
  units: "RANGE",
  start: { kind: "unbounded_preceding" },
  end: { kind: "current_row" },
};

/**
 * 値を損失なく int64 にする (SQLite `OP_MustBeInt`)。TEXT は NUMERIC 親和性を当ててから判定する。
 * 整数にならなければ null。
 */
export function toLosslessInt(v: SqlValue): bigint | null {
  if (v === null) return null;
  let x: SqlValue = v;
  if (x.tag === "text") x = applyAffinity(x, "NUMERIC");
  if (x === null) return null;
  if (x.tag === "int") return x.value;
  if (x.tag === "real") {
    const r = x.value;
    if (Number.isInteger(r) && r >= -9223372036854775808 && r < 9223372036854775808) return BigInt(r);
  }
  return null;
}

/** 枠 offset を定数へ評価して検査する。ROWS は非負整数、RANGE は非負の数値。 */
function bindFrameOffset(
  exprNode: Node,
  units: "ROWS" | "RANGE",
  which: "starting" | "ending",
  state: BindState,
): SqlValue {
  const errMsg =
    units === "ROWS"
      ? `frame ${which} offset must be a non-negative integer`
      : `frame ${which} offset must be a non-negative number`;
  let bound: BoundExpr;
  try {
    bound = bindExpr(exprNode, { columns: [], rowidSources: [], outerScopes: [] }, state, { allowAgg: false });
  } catch {
    throw new SqlError(errMsg);
  }
  const notConstant = someExpr(
    bound,
    (e) =>
      e.kind === "param" ||
      e.kind === "col" ||
      e.kind === "scalar_subquery" ||
      e.kind === "exists_subquery" ||
      e.kind === "in_subquery",
  );
  if (notConstant) throw new SqlError(errMsg);
  const v = evalExprSync(bound, []);
  if (units === "ROWS") {
    const n = toLosslessInt(v);
    if (n === null || n < 0n) throw new SqlError(errMsg);
    return sqlInt(n);
  }
  if (v === null) throw new SqlError(errMsg);
  const num = v.tag === "text" ? applyAffinity(v, "NUMERIC") : v;
  if (num === null || (num.tag !== "int" && num.tag !== "real")) throw new SqlError(errMsg);
  if (num.tag === "int" ? num.value < 0n : !(num.value >= 0)) throw new SqlError(errMsg);
  return num;
}

function bindFrameBound(
  node: Node,
  units: "ROWS" | "RANGE",
  which: "starting" | "ending",
  state: BindState,
): WindowFrameBound {
  if (node.type === "frame_bound_current_row") return { kind: "current_row" };
  const preceding = node.type === "frame_bound_preceding";
  if (node.expr.type === "frame_unbounded") {
    return { kind: preceding ? "unbounded_preceding" : "unbounded_following" };
  }
  const offset = bindFrameOffset(node.expr, units, which, state);
  return preceding ? { kind: "preceding", offset } : { kind: "following", offset };
}

function bindFrame(frameNode: Node | undefined, orderByCount: number, state: BindState): WindowFrame {
  if (!frameNode) return DEFAULT_FRAME;
  const unit = String(frameNode.unitKw.name).toUpperCase();
  if (unit === "GROUPS") throw new UnsupportedError("GROUPS window frames");
  if (frameNode.exclusion) {
    const kws = extractKeywords(frameNode.exclusion.kindKw);
    if (kws[0] !== "NO") throw new UnsupportedError(`window frame EXCLUDE ${kws.join(" ")}`);
  }
  const units = unit as "ROWS" | "RANGE";
  const ext = frameNode.extent as Node;
  const beginNode = ext.type === "frame_between" ? ext.begin : ext;
  const start = bindFrameBound(beginNode, units, "starting", state);
  const end: WindowFrameBound =
    ext.type === "frame_between" ? bindFrameBound(ext.end, units, "ending", state) : { kind: "current_row" };

  const invalid =
    start.kind === "unbounded_following" ||
    end.kind === "unbounded_preceding" ||
    (start.kind === "following" && (end.kind === "preceding" || end.kind === "current_row")) ||
    (start.kind === "current_row" && end.kind === "preceding");
  if (invalid) throw new SqlError("unsupported frame specification");
  const hasOffset = (b: WindowFrameBound) => b.kind === "preceding" || b.kind === "following";
  if (units === "RANGE" && (hasOffset(start) || hasOffset(end)) && orderByCount !== 1) {
    throw new SqlError("RANGE with offset PRECEDING/FOLLOWING requires one ORDER BY expression");
  }
  return { units, start, end };
}

/** 窓の ORDER BY 項。窓の中の整数は列番号ではなく定数として扱う (SQLite と同じ)。 */
function bindWindowOrderBy(
  orderByNode: Node | undefined,
  bindTerm: (n: Node) => BoundExpr,
): OrderByItem[] {
  if (!orderByNode) return [];
  return (orderByNode.specifications.items as Node[]).map((spec) => {
    const isSort = spec.type === "sort_specification";
    const expr = bindTerm(isSort ? spec.expr : spec);
    let nulls: "FIRST" | "LAST" | undefined;
    if (isSort && spec.nullHandlingKw) {
      const kws = extractKeywords(spec.nullHandlingKw);
      if (kws[1] === "FIRST") nulls = "FIRST";
      else if (kws[1] === "LAST") nulls = "LAST";
    }
    return {
      expr,
      dir: isSort ? parseDirection(spec.direction) : "ASC",
      collation: exprCollation(expr),
      ...(nulls ? { nulls } : {}),
    };
  });
}

/**
 * `f(...) OVER ...` をバインドして `opts.windowCollector` に登録し、結果列のプレースホルダを返す。
 * 引数・FILTER・区分・順序は呼出し元と同じスコープでバインドする (集約クエリでは集約も書ける)。
 */
export function bindWindowCall(
  node: Node,
  scope: BindScope,
  state: BindState,
  opts: BindExprOptions,
): BoundExpr {
  const rawName = node.name.name as string;
  const fnName = asciiFold(rawName);
  const collector = opts.windowCollector;
  if (!collector) throw new SqlError(`misuse of window function ${fnName}()`);
  const funcArgs = node.args?.expr;
  const rawItems: Node[] = funcArgs ? funcArgs.args.items : [];
  const isStar = rawItems.length === 1 && rawItems[0]!.type === "all_columns";
  if (funcArgs?.orderBy) throw new UnsupportedError("aggregate ORDER BY clause");

  const winOnly = WINDOW_ONLY_FUNCS.get(fnName);
  const isAgg = !winOnly && isAggregateFuncName(fnName, isStar ? 1 : rawItems.length);
  if (!winOnly && !isAgg) {
    if (KNOWN_SCALAR_FUNCS.has(fnName)) throw new SqlError(`${fnName}() may not be used as a window function`);
    throw new SqlError(`no such function: ${rawName}`);
  }
  if (funcArgs?.distinctKw) throw new UnsupportedError("DISTINCT is not supported for window functions");
  if (winOnly) {
    if (isStar || rawItems.length < winOnly.min || rawItems.length > winOnly.max) {
      throw new SqlError(`wrong number of arguments to function ${fnName}()`);
    }
    if (node.filter) throw new SqlError("FILTER clause may only be used with aggregate window functions");
  } else {
    if (isStar && fnName !== "count") throw new SqlError(`wrong number of arguments to function ${fnName}()`);
    if (!isStar) {
      const okCount = fnName === "group_concat" ? rawItems.length === 1 || rawItems.length === 2 : rawItems.length === 1;
      if (!okCount) throw new SqlError(`wrong number of arguments to function ${fnName}()`);
    }
  }

  // 引数等の中の窓関数は入れ子として拒否する (collector を渡さない)。
  const innerOpts: BindExprOptions = {
    allowAgg: opts.allowAgg,
    ...(opts.aggCollector ? { aggCollector: opts.aggCollector } : {}),
    ...(opts.ftsCollector ? { ftsCollector: opts.ftsCollector } : {}),
    ...(opts.inAggregate ? { inAggregate: true } : {}),
    ...(opts.isAggQuery ? { isAggQuery: true } : {}),
  };
  const bindInner = (n: Node) => bindExpr(n, scope, state, innerOpts);
  const args = isStar ? [] : rawItems.map(bindInner);
  let filter: BoundExpr | undefined;
  if (node.filter) {
    const whereNode = node.filter.where.type === "paren_expr" ? node.filter.where.expr : node.filter.where;
    filter = bindInner(whereNode.expr);
  }

  const windowNode = node.over.window as Node;
  let resolved: ResolvedWindowAst;
  if (windowNode.type === "paren_expr") {
    resolved = resolveWindowDefinition(windowNode.expr, collector.named);
  } else {
    const nm = windowNode.name as string;
    const hit = collector.named.get(asciiFold(nm));
    if (!hit) throw new SqlError(`no such window: ${nm}`);
    resolved = hit;
  }
  const partitionBy = resolved.partitionBy
    ? (resolved.partitionBy.specifications.items as Node[]).map(bindInner)
    : [];
  const partitionCollations: Collation[] = partitionBy.map(exprCollation);
  const orderBy = bindWindowOrderBy(resolved.orderBy, bindInner);
  const frame = bindFrame(resolved.frame, orderBy.length, state);
  const spec: WindowSpec = { partitionBy, partitionCollations, orderBy, frame };

  const call: WindowCall = {
    func: fnName as WindowFuncName,
    isStar,
    args,
    ...(filter ? { filter } : {}),
    collation: args.length > 0 ? exprCollation(args[0]!) : "BINARY",
    spec,
  };
  const k = collector.calls.length;
  collector.calls.push(call);
  return { kind: "col", index: WINDOW_REF_BASE - k, affinity: null, collation: "BINARY", noCollation: true };
}
