// BoundExpr IR 型定義・静的解析ヘルパ・単一汎用ビジタ (`forEachExpr` / `mapExpr` / `foldExpr` / `someExpr` / `mapExprTopDown`)。
//
// 設計原則:
// - `BoundExpr` の全バリアントに対する `switch` 走査をこのファイルの `forEachChildExpr` / `mapChildExprs` に集約し、
//   `optimizer.ts`・`binder*.ts`・`operators.ts` に散在していた手動スイッチ走査を排除する (規則 1)。
// - 親和性・照合順序 (`exprAffinity`, `exprCollationInfo`, `resolveComparisonCollation`, `resolveFuncCollation`) の
//   単一正規実装をここに置く。

import type { LogicalPlan, PhysicalPlan } from "./plan";
import type { Affinity, Collation, SqlValue } from "../value";

// ---- 1. BoundExpr IR 型定義 ----

export type UnaryOp = "-" | "+" | "~" | "NOT";

export type BinaryOp =
  | "+"
  | "-"
  | "*"
  | "/"
  | "%"
  | "||"
  | "&"
  | "|"
  | "<<"
  | ">>"
  | "="
  | "!="
  | "<"
  | "<="
  | ">"
  | ">="
  | "IS"
  | "IS NOT"
  | "AND"
  | "OR"
  | "->"
  | "->>";

export type AggFuncName =
  | "count"
  | "sum"
  | "total"
  | "avg"
  | "min"
  | "max"
  | "group_concat";

export interface BoundAggCall {
  readonly func: AggFuncName;
  readonly isStar: boolean;
  readonly distinct: boolean;
  readonly args: readonly BoundExpr[];
  readonly filter?: BoundExpr;
  readonly collation: Collation;
}

export interface BoundCaseWhen {
  readonly cond: BoundExpr;
  readonly result: BoundExpr;
}

export type BoundExpr =
  | { readonly kind: "literal"; readonly value: SqlValue }
  | { readonly kind: "param"; readonly index: number; readonly name?: string }
  | {
      readonly kind: "col";
      readonly index: number;
      readonly affinity: Affinity;
      readonly collation: Collation;
      readonly name?: string;
      /** 0 または未指定は現在行。>= 1 は相関サブクエリで外側スコープを参照する深さ。 */
      readonly outerDepth?: number;
      /**
       * true なら比較の照合を決めない値 (窓関数の結果)。SQLite では関数の結果は照合を持たず、
       * 相手側の列の照合が使われる。
       */
      readonly noCollation?: boolean;
    }
  | { readonly kind: "unary"; readonly op: UnaryOp; readonly expr: BoundExpr }
  | {
      readonly kind: "binary";
      readonly op: BinaryOp;
      readonly left: BoundExpr;
      readonly right: BoundExpr;
    }
  | {
      readonly kind: "like";
      readonly op: "LIKE" | "GLOB";
      readonly negated: boolean;
      readonly expr: BoundExpr;
      readonly pattern: BoundExpr;
      readonly escape?: BoundExpr;
    }
  | { readonly kind: "collate"; readonly expr: BoundExpr; readonly collation: Collation }
  | { readonly kind: "is_null"; readonly expr: BoundExpr; readonly negated: boolean }
  | {
      readonly kind: "between";
      readonly expr: BoundExpr;
      readonly low: BoundExpr;
      readonly high: BoundExpr;
      readonly negated: boolean;
    }
  | {
      readonly kind: "in_list";
      readonly expr: BoundExpr;
      readonly list: readonly BoundExpr[];
      readonly negated: boolean;
    }
  | {
      readonly kind: "case";
      readonly base?: BoundExpr;
      readonly whens: readonly BoundCaseWhen[];
      readonly elseExpr?: BoundExpr;
    }
  | {
      readonly kind: "cast";
      readonly expr: BoundExpr;
      readonly targetType: string;
      readonly targetAffinity: Affinity;
    }
  | { readonly kind: "func"; readonly name: string; readonly args: readonly BoundExpr[] }
  | {
      readonly kind: "scalar_subquery";
      readonly query: LogicalPlan;
      readonly physical?: PhysicalPlan;
      readonly correlated: boolean;
      readonly outputAffinity: Affinity | null;
      readonly outputCollation: Collation;
    }
  | {
      readonly kind: "exists_subquery";
      readonly query: LogicalPlan;
      readonly physical?: PhysicalPlan;
      readonly negated: boolean;
      readonly correlated: boolean;
    }
  | {
      readonly kind: "in_subquery";
      readonly expr: BoundExpr;
      readonly query: LogicalPlan;
      readonly physical?: PhysicalPlan;
      readonly negated: boolean;
      readonly correlated: boolean;
      readonly rhsAffinity: Affinity | null;
      readonly rhsCollation: Collation;
    };

/** サブクエリ実行コールバック (非同期 Worker 側のみ提供。同期 Coprocessor では未指定)。 */
export interface SubqueryRunner {
  runSubquery(
    query: LogicalPlan,
    physical: PhysicalPlan | undefined,
    outerRows: readonly (readonly SqlValue[])[],
    maxRows?: number,
    correlated?: boolean,
  ): Promise<SqlValue[][]>;
}

/** 式評価の実行文脈。 */
export interface EvalContext {
  /** バインド引数 (0 始まり)。 */
  readonly params: readonly SqlValue[];
  /** 相関サブクエリ用の外側行スタック (インデックス 0 が直近の外側)。 */
  readonly outerRows?: readonly (readonly SqlValue[])[];
  /** サブクエリ評価器 (非同期パスでのみ設定)。 */
  readonly subqueryRunner?: SubqueryRunner;
  /** 決定的な基準時刻 (UTC エポック ms)。CURRENT_DATE/TIME/TIMESTAMP 用。 */
  readonly nowMs?: number;
}

export const EMPTY_EVAL_CTX: EvalContext = { params: [] };

// ---- 2. 単一汎用 BoundExpr ビジタ (全バリアント網羅の唯一の場所) ----

/** 直接の子式 (`BoundExpr`) をすべて順に訪問する (サブクエリ内部の LogicalPlan には降りない)。 */
export function forEachChildExpr(expr: BoundExpr, fn: (child: BoundExpr) => void): void {
  switch (expr.kind) {
    case "literal":
    case "param":
    case "col":
    case "scalar_subquery":
    case "exists_subquery":
      return;
    case "unary":
    case "collate":
    case "is_null":
    case "cast":
    case "in_subquery":
      fn(expr.expr);
      return;
    case "binary":
      fn(expr.left);
      fn(expr.right);
      return;
    case "like":
      fn(expr.expr);
      fn(expr.pattern);
      if (expr.escape) fn(expr.escape);
      return;
    case "between":
      fn(expr.expr);
      fn(expr.low);
      fn(expr.high);
      return;
    case "in_list":
      fn(expr.expr);
      for (const item of expr.list) fn(item);
      return;
    case "case":
      if (expr.base) fn(expr.base);
      for (const w of expr.whens) {
        fn(w.cond);
        fn(w.result);
      }
      if (expr.elseExpr) fn(expr.elseExpr);
      return;
    case "func":
      for (const arg of expr.args) fn(arg);
      return;
  }
}

/** 直接の子式すべてに `fn` を適用し、変化があった場合のみ新ノードを返す (不変・構造共有)。 */
export function mapChildExprs(expr: BoundExpr, fn: (child: BoundExpr) => BoundExpr): BoundExpr {
  switch (expr.kind) {
    case "literal":
    case "param":
    case "col":
    case "scalar_subquery":
    case "exists_subquery":
      return expr;
    case "unary":
    case "collate":
    case "is_null":
    case "cast":
    case "in_subquery": {
      const next = fn(expr.expr);
      return next === expr.expr ? expr : { ...expr, expr: next };
    }
    case "binary": {
      const left = fn(expr.left);
      const right = fn(expr.right);
      return left === expr.left && right === expr.right ? expr : { ...expr, left, right };
    }
    case "like": {
      const target = fn(expr.expr);
      const pattern = fn(expr.pattern);
      const escape = expr.escape ? fn(expr.escape) : undefined;
      return target === expr.expr && pattern === expr.pattern && escape === expr.escape
        ? expr
        : { ...expr, expr: target, pattern, escape };
    }
    case "between": {
      const target = fn(expr.expr);
      const low = fn(expr.low);
      const high = fn(expr.high);
      return target === expr.expr && low === expr.low && high === expr.high
        ? expr
        : { ...expr, expr: target, low, high };
    }
    case "in_list": {
      const target = fn(expr.expr);
      let changed = target !== expr.expr;
      const list = expr.list.map((it) => {
        const n = fn(it);
        if (n !== it) changed = true;
        return n;
      });
      return changed ? { ...expr, expr: target, list } : expr;
    }
    case "case": {
      const base = expr.base ? fn(expr.base) : undefined;
      const elseExpr = expr.elseExpr ? fn(expr.elseExpr) : undefined;
      let changed = base !== expr.base || elseExpr !== expr.elseExpr;
      const whens = expr.whens.map((w) => {
        const cond = fn(w.cond);
        const result = fn(w.result);
        if (cond !== w.cond || result !== w.result) {
          changed = true;
          return { cond, result };
        }
        return w;
      });
      return changed ? { ...expr, base, whens, elseExpr } : expr;
    }
    case "func": {
      let changed = false;
      const args = expr.args.map((a) => {
        const n = fn(a);
        if (n !== a) changed = true;
        return n;
      });
      return changed ? { ...expr, args } : expr;
    }
  }
}

/** 式ツリー全体を前置順 (pre-order) で走査し `visitor` を呼ぶ。 */
export function forEachExpr(expr: BoundExpr, visitor: (e: BoundExpr) => void): void {
  visitor(expr);
  forEachChildExpr(expr, (child) => forEachExpr(child, visitor));
}

/** 式ツリー全体に対してボトムアップ変換 `transform` を適用する。 */
export function mapExpr(expr: BoundExpr, transform: (e: BoundExpr) => BoundExpr): BoundExpr {
  const mappedChildren = mapChildExprs(expr, (child) => mapExpr(child, transform));
  return transform(mappedChildren);
}

/**
 * 式ツリーに対してトップダウン変換を適用する。
 * `transform(e)` が非 null を返せばそこで打ち切って置換し、null なら子式へ再帰する。
 */
export function mapExprTopDown(
  expr: BoundExpr,
  transform: (e: BoundExpr) => BoundExpr | null,
): BoundExpr {
  const replaced = transform(expr);
  if (replaced !== null) return replaced;
  return mapChildExprs(expr, (child) => mapExprTopDown(child, transform));
}

/** 式ツリー全体を前置順で畳み込む。 */
export function foldExpr<T>(
  expr: BoundExpr,
  init: T,
  combine: (acc: T, e: BoundExpr) => T,
): T {
  let acc = combine(init, expr);
  forEachChildExpr(expr, (child) => {
    acc = foldExpr(child, acc, combine);
  });
  return acc;
}

/** 式ツリー内に条件 `pred` を満たすノードが存在するか判定する (短絡評価)。 */
export function someExpr(expr: BoundExpr, pred: (e: BoundExpr) => boolean): boolean {
  if (pred(expr)) return true;
  let found = false;
  forEachChildExpr(expr, (child) => {
    if (!found && someExpr(child, pred)) found = true;
  });
  return found;
}

// ---- 3. 式の静的性質・構造比較 ----

/** SQLite Section 4.2 に基づく式の親和性。単項 `+x` は親和性を剥がす (null を返す)。 */
export function exprAffinity(expr: BoundExpr): Affinity | null {
  switch (expr.kind) {
    case "col":
      return expr.affinity;
    case "cast":
      return expr.targetAffinity;
    case "collate":
      return exprAffinity(expr.expr);
    case "unary":
      // 単項 `+` は意図的に列親和性を剥ぐ (SQLite の `+col = '5'` イディオム)。
      return null;
    case "scalar_subquery":
      return expr.outputAffinity;
    default:
      return null;
  }
}

/** 式の照合順序と明示 COLLATE かどうかを返す。 */
export function exprCollationInfo(
  expr: BoundExpr,
): { collation: Collation; explicit: boolean } | null {
  switch (expr.kind) {
    case "collate":
      return { collation: expr.collation, explicit: true };
    case "col":
      return expr.noCollation ? null : { collation: expr.collation, explicit: false };
    case "unary":
      if (expr.op === "+") return exprCollationInfo(expr.expr);
      return null;
    case "scalar_subquery":
      return { collation: expr.outputCollation, explicit: false };
    default:
      return null;
  }
}

/** 式が持つ照合順序 (未指定なら BINARY)。 */
export function exprCollation(expr: BoundExpr): Collation {
  return exprCollationInfo(expr)?.collation ?? "BINARY";
}

/** 2 項比較 `left op right` で使われる照合順序 (SQLite Section 7.2)。 */
export function resolveComparisonCollation(left: BoundExpr, right: BoundExpr): Collation {
  const l = exprCollationInfo(left);
  const r = exprCollationInfo(right);
  if (l?.explicit) return l.collation;
  if (r?.explicit) return r.collation;
  if (l) return l.collation;
  if (r) return r.collation;
  return "BINARY";
}

/**
 * 照合順序を必要とするスカラー関数 (`nullif`, スカラー `min`/`max`) の照合順序解決 (SQLite `SQLITE_FUNC_NEEDCOLL`)。
 * 左から順に最初に見つかった照合順序情報 (明示 COLLATE または列照合) を採用し、無ければ BINARY。
 */
export function resolveFuncCollation(args: readonly BoundExpr[]): Collation {
  for (const arg of args) {
    const info = exprCollationInfo(arg);
    if (info !== null) return info.collation;
  }
  return "BINARY";
}

/** 式にサブクエリが含まれるか (Coprocessor 押し下げ可否・同期評価可否の判定用)。 */
export function exprContainsSubquery(expr: BoundExpr): boolean {
  return someExpr(
    expr,
    (e) =>
      e.kind === "scalar_subquery" ||
      e.kind === "exists_subquery" ||
      e.kind === "in_subquery",
  );
}

/** 式が外部スコープ参照 (outerDepth >= 1) または相関サブクエリを含むか判定する。 */
export function exprHasOuterRef(expr: BoundExpr): boolean {
  return someExpr(expr, (e) => {
    if (e.kind === "col") return (e.outerDepth ?? 0) > 0;
    if (e.kind === "scalar_subquery" || e.kind === "exists_subquery" || e.kind === "in_subquery") {
      return e.correlated;
    }
    return false;
  });
}

/** 式が現在スコープ (outerDepth === 0) で参照する列インデックスを収集する。 */
export function collectColRefs(expr: BoundExpr, out: Set<number>): void {
  forEachExpr(expr, (e) => {
    if (e.kind === "col" && (e.outerDepth ?? 0) === 0) {
      out.add(e.index);
    }
  });
}

/** 現在スコープの列参照を写像関数で書き換える (列プルーニング・射影下押し用)。 */
export function remapExprCols(expr: BoundExpr, remap: (colIndex: number) => number): BoundExpr {
  return mapExpr(expr, (e) => {
    if (e.kind === "col" && (e.outerDepth ?? 0) === 0) {
      const nextIdx = remap(e.index);
      return nextIdx === e.index ? e : { ...e, index: nextIdx };
    }
    return e;
  });
}

/** 式の構造的等価性判定 (GROUP BY / DISTINCT ORDER BY の式一致検出用)。 */
export function exprEquals(a: BoundExpr, b: BoundExpr): boolean {
  if (a === b) return true;
  if (a.kind !== b.kind) return false;
  switch (a.kind) {
    case "literal": {
      const bv = (b as typeof a).value;
      if (a.value === null || bv === null) return a.value === bv;
      if (a.value.tag !== bv.tag) return false;
      if (a.value.tag === "blob" && bv.tag === "blob") {
        if (a.value.value.length !== bv.value.length) return false;
        for (let i = 0; i < a.value.value.length; i++) {
          if (a.value.value[i] !== bv.value[i]) return false;
        }
        return true;
      }
      return a.value.value === bv.value;
    }
    case "param":
      return a.index === (b as typeof a).index;
    case "col": {
      const bc = b as typeof a;
      return a.index === bc.index && (a.outerDepth ?? 0) === (bc.outerDepth ?? 0);
    }
    case "unary": {
      const bu = b as typeof a;
      return a.op === bu.op && exprEquals(a.expr, bu.expr);
    }
    case "binary": {
      const bb = b as typeof a;
      return a.op === bb.op && exprEquals(a.left, bb.left) && exprEquals(a.right, bb.right);
    }
    case "like": {
      const bl = b as typeof a;
      return (
        a.op === bl.op &&
        a.negated === bl.negated &&
        exprEquals(a.expr, bl.expr) &&
        exprEquals(a.pattern, bl.pattern) &&
        ((a.escape === undefined && bl.escape === undefined) ||
          (a.escape !== undefined && bl.escape !== undefined && exprEquals(a.escape, bl.escape)))
      );
    }
    case "collate": {
      const bc = b as typeof a;
      return a.collation === bc.collation && exprEquals(a.expr, bc.expr);
    }
    case "is_null": {
      const bi = b as typeof a;
      return a.negated === bi.negated && exprEquals(a.expr, bi.expr);
    }
    case "between": {
      const bt = b as typeof a;
      return (
        a.negated === bt.negated &&
        exprEquals(a.expr, bt.expr) &&
        exprEquals(a.low, bt.low) &&
        exprEquals(a.high, bt.high)
      );
    }
    case "in_list": {
      const bl = b as typeof a;
      return (
        a.negated === bl.negated &&
        exprEquals(a.expr, bl.expr) &&
        a.list.length === bl.list.length &&
        a.list.every((item, i) => exprEquals(item, bl.list[i]!))
      );
    }
    case "case": {
      const bc = b as typeof a;
      if ((a.base === undefined) !== (bc.base === undefined)) return false;
      if (a.base && bc.base && !exprEquals(a.base, bc.base)) return false;
      if ((a.elseExpr === undefined) !== (bc.elseExpr === undefined)) return false;
      if (a.elseExpr && bc.elseExpr && !exprEquals(a.elseExpr, bc.elseExpr)) return false;
      if (a.whens.length !== bc.whens.length) return false;
      return a.whens.every(
        (w, i) => exprEquals(w.cond, bc.whens[i]!.cond) && exprEquals(w.result, bc.whens[i]!.result),
      );
    }
    case "cast": {
      const bc = b as typeof a;
      return a.targetAffinity === bc.targetAffinity && exprEquals(a.expr, bc.expr);
    }
    case "func": {
      const bf = b as typeof a;
      return (
        a.name === bf.name &&
        a.args.length === bf.args.length &&
        a.args.every((arg, i) => exprEquals(arg, bf.args[i]!))
      );
    }
    default:
      return false;
  }
}

/** 組み込み集約関数名か判定する (引数が 1 つなら min/max は集約、2 つ以上ならスカラー)。 */
export function isAggregateFuncName(foldedName: string, argCount: number): foldedName is AggFuncName {
  switch (foldedName) {
    case "count":
    case "sum":
    case "total":
    case "avg":
    case "group_concat":
      return true;
    case "min":
    case "max":
      return argCount === 1;
    default:
      return false;
  }
}
