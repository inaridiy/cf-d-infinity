// BoundExpr IR 型定義・静的解析ヘルパ・単一汎用ビジタ (`forEachExpr` / `mapExpr` / `foldExpr` / `someExpr` / `mapExprTopDown`)。
//
// 設計原則:
// - `BoundExpr` の全バリアントに対する `switch` 走査をこのファイルの `forEachChildExpr` / `mapChildExprs` に集約し、
//   `optimizer.ts`・`binder*.ts`・`operators.ts` に散在していた手動スイッチ走査を排除する (規則 1)。
// - 親和性・照合順序 (`exprAffinity`, `exprCollationInfo`, `resolveComparisonCollation`, `resolveFuncCollation`) の
//   単一正規実装をここに置く。

import { isLateFunc } from "./connection-funcs";
import type { LogicalPlan, OrderByItem, PhysicalPlan } from "./plan";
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
  | "group_concat"
  | "json_group_array"
  | "json_group_object"
  | "jsonb_group_array"
  | "jsonb_group_object";

export interface BoundAggCall {
  readonly func: AggFuncName;
  readonly isStar: boolean;
  readonly distinct: boolean;
  readonly args: readonly BoundExpr[];
  readonly filter?: BoundExpr;
  /** 集約の中の ORDER BY。count や sum のように結果が並びに依らない集約でも、式の誤りは出すので残す。 */
  readonly orderBy?: readonly OrderByItem[];
  readonly collation: Collation;
}

/** 集約に入る 1 行分の値を出す式。引数、ORDER BY の項の順。アキュムレータの step はこの並びの値を受け取る。 */
export function aggInputExprs(call: BoundAggCall): readonly BoundExpr[] {
  return call.orderBy ? [...call.args, ...call.orderBy.map((o) => o.expr)] : call.args;
}

/** 集約の呼び出しが持つ式のすべて。 */
export function aggCallExprs(call: BoundAggCall): readonly BoundExpr[] {
  return call.filter ? [...aggInputExprs(call), call.filter] : aggInputExprs(call);
}

/** 集約の呼び出しが持つ式を書き換える。 */
export function mapAggCallExprs(call: BoundAggCall, fn: (e: BoundExpr) => BoundExpr): BoundAggCall {
  return {
    ...call,
    args: call.args.map(fn),
    ...(call.filter ? { filter: fn(call.filter) } : {}),
    ...(call.orderBy ? { orderBy: call.orderBy.map((o) => ({ ...o, expr: fn(o.expr) })) } : {}),
  };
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
      /** null は「親和性なし」(導出表の列の元が式・集約の結果など)。BLOB 親和性 (型なしの表の列) とは別物。 */
      readonly affinity: Affinity | null;
      readonly collation: Collation;
      readonly name?: string;
      /** 0 または未指定は現在行。>= 1 は相関サブクエリで外側スコープを参照する深さ。 */
      readonly outerDepth?: number;
      /**
       * true なら比較の照合を決めない値 (窓関数の結果)。SQLite では関数の結果は照合を持たず、
       * 相手側の列の照合が使われる。
       */
      readonly noCollation?: boolean;
      /**
       * true なら照合は明示 COLLATE に由来する (SQLite の EP_Collate)。集約の引数や GROUP BY の式に書かれた
       * COLLATE を、集約の出力スロットを指す列参照に置き換えた後も比較で優先させるために持つ。
       */
      readonly collationExplicit?: boolean;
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
  | {
      /**
       * 導出表 (FROM の副問い合わせ・CTE・VIEW) の列を、その元の式で置き換えたもの (flatten.ts)。値は expr の値で、比較で使う
       * 親和性と照合だけを、置き換える前の列のまま残す (式そのものは、列と違って照合を持たない)。
       */
      readonly kind: "derived_col";
      readonly expr: BoundExpr;
      readonly affinity: Affinity | null;
      readonly collation: Collation;
    }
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
  | {
      readonly kind: "func";
      readonly name: string;
      readonly args: readonly BoundExpr[];
      /** USING の比較の中の、前の USING で 1 つになった列 (coalesce)。親和性と照合は最初の引数のもの (SQLITE_AFF_DEFER)。 */
      readonly usingColumn?: boolean;
    }
  | {
      readonly kind: "scalar_subquery";
      readonly query: LogicalPlan;
      readonly physical?: PhysicalPlan;
      /**
       * 副問い合わせの計画が、自分の外の行を参照する (binder-scope.ts の planReachesOutside)。偽なら、答えは外側の行に
       * 依らないので、文の中で 1 度だけ評価する。中に「自分の行への相関副問い合わせ」を持つだけでは、真にならない。
       * exists_subquery と in_subquery の `correlated` も同じ。
       */
      readonly correlated: boolean;
      /** 外側の行ごとに、外側の値を束縛して計画し直す (`outer-binding.ts`)。物理化のときに決める。 */
      readonly rebind?: boolean;
      /** 最右の腕の結果式の親和性 (SQLite の TK_SELECT)。照合は持たない (sqlite3ExprCollSeq は TK_SELECT に入らない)。 */
      readonly outputAffinity: Affinity | null;
      /** 行値の副問い合わせ `(a, b) = (SELECT x, y …)` の何列目か。省けば 1 列だけの副問い合わせ。同じ行値の各列は同じ `query` を持つ。 */
      readonly column?: number;
    }
  | {
      readonly kind: "exists_subquery";
      readonly query: LogicalPlan;
      readonly physical?: PhysicalPlan;
      readonly negated: boolean;
      readonly correlated: boolean;
      readonly rebind?: boolean;
    }
  | {
      readonly kind: "in_subquery";
      readonly expr: BoundExpr;
      readonly query: LogicalPlan;
      readonly physical?: PhysicalPlan;
      readonly negated: boolean;
      readonly correlated: boolean;
      readonly rebind?: boolean;
      /** 最右の腕の結果式の親和性と照合 (sqlite3BinaryCompareCollSeq(左辺, 右辺の式) の右辺)。 */
      readonly rhsAffinity: Affinity | null;
      readonly rhsCollation: CollationInfo | null;
      /** 行値 `(a, b, …) IN (SELECT x, y, …)` の 2 列目以降 (右辺の列は副問い合わせの出力の 1 列目以降)。 */
      readonly rest?: readonly InSubqueryColumn[];
    };

/** `IN (副問い合わせ)` の 1 列ぶんの突き合わせ。 */
export interface InSubqueryColumn {
  readonly expr: BoundExpr;
  readonly rhsAffinity: Affinity | null;
  readonly rhsCollation: CollationInfo | null;
}

/** 式の照合。explicit は明示 COLLATE に由来すること (SQLite の EP_Collate)。 */
export interface CollationInfo {
  readonly collation: Collation;
  readonly explicit: boolean;
}

/** サブクエリ実行コールバック (非同期 Worker 側のみ提供。同期 Coprocessor では未指定)。 */
export interface SubqueryRunner {
  runSubquery(
    query: LogicalPlan,
    physical: PhysicalPlan | undefined,
    outerRows: readonly (readonly SqlValue[])[],
    maxRows?: number,
    correlated?: boolean,
    /** 外側の値を束縛して計画し直す (`physical` は使わない)。 */
    rebind?: boolean,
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
  /**
   * 行に束縛した式の中で評価しているなら、その場所 ("a CHECK constraint" など)。日時関数が今の時刻や現地時刻を読むと誤りになる
   * (SQLite の sqlite3NotPureFunc)。
   */
  readonly pureIn?: string;
  /** 接続の状態と乱数。Worker の評価だけが持つ (`connection-funcs.ts`)。 */
  readonly connection?: ConnectionView;
}

/** 式の評価から見える、接続の状態と乱数の出どころ。 */
export interface ConnectionView {
  readonly changes: bigint;
  readonly totalChanges: bigint;
  readonly lastInsertRowid: bigint | null;
  randomBytes(n: number): Uint8Array;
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
    case "derived_col":
    case "is_null":
    case "cast":
      fn(expr.expr);
      return;
    case "in_subquery":
      fn(expr.expr);
      for (const c of expr.rest ?? []) fn(c.expr);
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
    case "derived_col":
    case "is_null":
    case "cast": {
      const next = fn(expr.expr);
      return next === expr.expr ? expr : { ...expr, expr: next };
    }
    case "in_subquery": {
      const next = fn(expr.expr);
      let changed = next !== expr.expr;
      const rest = expr.rest?.map((c) => {
        const e = fn(c.expr);
        if (e === c.expr) return c;
        changed = true;
        return { ...c, expr: e };
      });
      return changed ? { ...expr, expr: next, ...(rest ? { rest } : {}) } : expr;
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

/**
 * SQLite の sqlite3ExprAffinity に基づく式の親和性。null は「親和性なし」。
 * 列は宣言型の親和性 (型なしの列は BLOB)、CAST は変換先、COLLATE は内側、スカラー副問い合わせは結果式の親和性。
 * 単項 `+` (`+col = '5'` イディオム)・演算・関数・集約・リテラルは親和性を持たない。
 */
export function exprAffinity(expr: BoundExpr): Affinity | null {
  switch (expr.kind) {
    case "col":
    case "derived_col":
      return expr.affinity;
    case "cast":
      return expr.targetAffinity;
    case "collate":
      return exprAffinity(expr.expr);
    case "scalar_subquery":
      return expr.outputAffinity;
    case "func":
      return expr.usingColumn ? exprAffinity(expr.args[0]!) : null;
    default:
      return null;
  }
}

export const isNumericAffinity = (a: Affinity | null): boolean => a === "INTEGER" || a === "REAL" || a === "NUMERIC";

/**
 * 比較 `l op r` の両辺に掛ける親和性 (SQLite datatype3 §4.2・sqlite3CompareAffinity)。
 * - 両辺が親和性を持つ (BLOB を含む): どちらかが数値なら NUMERIC、そうでなければ変換しない (TEXT と BLOB も変換しない)。
 * - 片方だけが持つ: その親和性 (数値なら NUMERIC、TEXT なら TEXT、BLOB なら変換しない)。
 * - どちらも持たない: 変換しない。
 * 返り値は "NUMERIC" | "TEXT" | null (変換しない)。比較・結合の鍵・IN・非相関化はすべてこの 1 つを使う。
 */
export function comparisonAffinity(l: Affinity | null, r: Affinity | null): "NUMERIC" | "TEXT" | null {
  if (l !== null && r !== null) {
    return isNumericAffinity(l) || isNumericAffinity(r) ? "NUMERIC" : null;
  }
  const one = l ?? r;
  if (one === null) return null;
  if (isNumericAffinity(one)) return "NUMERIC";
  return one === "TEXT" ? "TEXT" : null;
}

/**
 * 式が返しうる値の型のビット集合 (SQLite の sqlite3ExprDataType)。0x01 数値・0x02 TEXT・0x04 BLOB、NULL だけなら 0。
 * 複合問い合わせの列の親和性 (`compoundColumnAffinity`) を決めるのに使う。
 */
export function exprTypeMask(expr: BoundExpr): number {
  switch (expr.kind) {
    case "collate":
      return exprTypeMask(expr.expr);
    case "unary":
      return expr.op === "+" ? exprTypeMask(expr.expr) : 0x01;
    case "literal":
      if (expr.value === null) return 0x00;
      if (expr.value.tag === "text") return 0x02;
      if (expr.value.tag === "blob") return 0x04;
      return 0x01;
    case "binary":
      return expr.op === "||" ? 0x06 : 0x01;
    case "param":
    case "func":
      return 0x07;
    case "col":
    case "derived_col":
    case "cast":
    case "scalar_subquery":
      return typeMaskOfAffinity(exprAffinity(expr));
    case "case": {
      let m = 0;
      for (const w of expr.whens) m |= exprTypeMask(w.result);
      if (expr.elseExpr) m |= exprTypeMask(expr.elseExpr);
      return m;
    }
    default:
      return 0x01;
  }
}

/** 列・CAST・副問い合わせの型ビット集合 (sqlite3ExprDataType の TK_COLUMN 等の枝)。 */
export function typeMaskOfAffinity(aff: Affinity | null): number {
  if (isNumericAffinity(aff)) return 0x05;
  if (aff === "TEXT") return 0x06;
  return 0x07;
}

/** 複合問い合わせの 1 つの腕の、ある列の性質 (腕の結果式から作る)。 */
export interface CompoundArmColumn {
  readonly affinity: Affinity | null;
  readonly typeMask: number;
  /** 結果式そのものが CAST か。 */
  readonly isCast?: boolean;
}

/**
 * 導出表 (FROM の副問い合わせ・CTE) の列の親和性 (SQLite の sqlite3SubqueryColumnTypes、既定は親和性なし)。
 * 最左の腕から親和性を持つ最初の腕を探し、その親和性が TEXT なのに他の腕が数値を返しうる、または数値なのに他の腕が
 * TEXT を返しうるなら BLOB (変換しない) にする。最左の腕が CAST なら、数値の親和性は NUMERIC になる (SQLITE_AFF_FLEXNUM)。
 * 腕が 1 つならその式の親和性そのもの。
 */
export function compoundColumnAffinity(arms: readonly CompoundArmColumn[]): Affinity | null {
  let i = 0;
  let m = 0;
  let aff = arms[0]!.affinity;
  while (aff === null && i + 1 < arms.length) {
    m |= arms[i]!.typeMask;
    i++;
    aff = arms[i]!.affinity;
  }
  if (aff === null) return null;
  if (aff === "BLOB" || arms.length === 1) return aff;
  for (let j = i + 1; j < arms.length; j++) m |= arms[j]!.typeMask;
  if (aff === "TEXT" && (m & 0x01) !== 0) return "BLOB";
  if (isNumericAffinity(aff)) return (m & 0x02) !== 0 ? "BLOB" : arms[0]!.isCast ? "NUMERIC" : aff;
  return aff;
}

/**
 * 式の照合 (SQLite の sqlite3ExprCollSeq)。null は照合を持たない (比較では相手の照合か BINARY が使われる)。
 * - 列は宣言の照合 (明示なし)。集約・窓関数・スカラー副問い合わせの結果は照合を持たない。
 * - CAST と単項 `+` は内側の照合を通す。
 * - それ以外の式は、子 (副問い合わせの中には入らない) に明示 COLLATE があれば左から最初のもの (EP_Collate の伝播)、
 *   無ければ照合を持たない (`name || ''` は列の照合を失う)。
 */
export function exprCollationInfo(expr: BoundExpr): CollationInfo | null {
  switch (expr.kind) {
    case "collate":
      return { collation: expr.collation, explicit: true };
    case "col":
      return expr.noCollation ? null : { collation: expr.collation, explicit: expr.collationExplicit === true };
    case "derived_col":
      return { collation: expr.collation, explicit: false };
    case "cast":
      return exprCollationInfo(expr.expr);
    case "unary":
      if (expr.op === "+") return exprCollationInfo(expr.expr);
      return findExplicitCollation(expr);
    case "scalar_subquery":
    case "exists_subquery":
      return null;
    case "func":
      return expr.usingColumn ? exprCollationInfo(expr.args[0]!) : findExplicitCollation(expr);
    default:
      return findExplicitCollation(expr);
  }
}

/** 子の部分木に明示 COLLATE があれば左から最初のものを返す (SQLite の EP_Collate を辿る枝)。 */
function findExplicitCollation(expr: BoundExpr): CollationInfo | null {
  // LIKE / GLOB は SQLite では関数 like(パターン, 値, ESCAPE) なので、パターンを先に見る。
  const children: BoundExpr[] = [];
  if (expr.kind === "like") {
    children.push(expr.pattern, expr.expr);
    if (expr.escape) children.push(expr.escape);
  } else {
    forEachChildExpr(expr, (c) => children.push(c));
  }
  for (const child of children) {
    const found = explicitCollationIn(child);
    if (found) return found;
  }
  return null;
}

function explicitCollationIn(expr: BoundExpr): CollationInfo | null {
  if (expr.kind === "collate") return { collation: expr.collation, explicit: true };
  if (expr.kind === "col") {
    return expr.collationExplicit && !expr.noCollation ? { collation: expr.collation, explicit: true } : null;
  }
  if (expr.kind === "derived_col") return null;
  if (expr.kind === "cast" || (expr.kind === "unary" && expr.op === "+")) return explicitCollationIn(expr.expr);
  if (expr.kind === "scalar_subquery" || expr.kind === "exists_subquery") return null;
  return findExplicitCollation(expr);
}

/** 式の照合順序 (照合を持たなければ BINARY)。 */
export function exprCollation(expr: BoundExpr): Collation {
  return exprCollationInfo(expr)?.collation ?? "BINARY";
}

/** 2 つの照合情報から比較の照合を決める (SQLite の sqlite3BinaryCompareCollSeq、Section 7.1)。 */
export function resolveCollationPair(l: CollationInfo | null, r: CollationInfo | null): Collation {
  if (l?.explicit) return l.collation;
  if (r?.explicit) return r.collation;
  if (l) return l.collation;
  if (r) return r.collation;
  return "BINARY";
}

/** 2 項比較 `left op right` で使われる照合順序。 */
export function resolveComparisonCollation(left: BoundExpr, right: BoundExpr): Collation {
  return resolveCollationPair(exprCollationInfo(left), exprCollationInfo(right));
}

/**
 * 式 `expr` の値を出力スロット `index` から読む列参照を作る。親和性と照合 (明示かどうか・持たないこと) を引き継ぐので、
 * 集約の出力や GROUP BY の式を列参照に置き換えても比較の結果が変わらない。
 */
export function colRefPreserving(index: number, expr: BoundExpr, name?: string): BoundExpr {
  const info = exprCollationInfo(expr);
  return {
    kind: "col",
    index,
    affinity: exprAffinity(expr),
    collation: info?.collation ?? "BINARY",
    ...(info === null ? { noCollation: true } : info.explicit ? { collationExplicit: true } : {}),
    ...(name !== undefined ? { name } : {}),
  };
}

/**
 * 照合を必要とするスカラー関数 (`nullif`, スカラー `min`/`max`) の照合順序解決 (SQLite `SQLITE_FUNC_NEEDCOLL`)。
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

/**
 * 式が、その式の置かれた行だけでは決まらないか: 外側の行を参照する列 (outerDepth >= 1) か、相関副問い合わせを含む。
 * 相関副問い合わせは、式の置かれた行を参照するだけでも数える (行ごとに評価するので、定数にも Region の式にもならない)。
 */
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
      return Object.is(a.value.value, bv.value);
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
    case "derived_col": {
      const bd = b as typeof a;
      return a.affinity === bd.affinity && a.collation === bd.collation && exprEquals(a.expr, bd.expr);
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

/** 束縛の時に値が決まる式か。引数・列・副問い合わせと、文の時刻・接続の状態・乱数を読む関数は、束縛の時には決まらない。 */
export function isBindTimeConstant(expr: BoundExpr): boolean {
  return !someExpr(
    expr,
    (e) =>
      e.kind === "param" ||
      e.kind === "col" ||
      e.kind === "scalar_subquery" ||
      e.kind === "exists_subquery" ||
      e.kind === "in_subquery" ||
      (e.kind === "func" && isLateFunc(e.name)),
  );
}

/**
 * 組み込みの集約と、受け取る引数の数。string_agg は、区切りを省けない group_concat。
 * min / max は引数が 1 つのときだけ集約で、2 つ以上ならスカラー関数。count は引数がなければ行を数える。
 */
const AGG_FUNCS: ReadonlyMap<string, { readonly func: AggFuncName; readonly min: number; readonly max: number }> = new Map([
  ["count", { func: "count", min: 0, max: 1 }],
  ["sum", { func: "sum", min: 1, max: 1 }],
  ["total", { func: "total", min: 1, max: 1 }],
  ["avg", { func: "avg", min: 1, max: 1 }],
  ["min", { func: "min", min: 1, max: 1 }],
  ["max", { func: "max", min: 1, max: 1 }],
  ["group_concat", { func: "group_concat", min: 1, max: 2 }],
  ["string_agg", { func: "group_concat", min: 2, max: 2 }],
  ["json_group_array", { func: "json_group_array", min: 1, max: 1 }],
  ["json_group_object", { func: "json_group_object", min: 2, max: 2 }],
  ["jsonb_group_array", { func: "jsonb_group_array", min: 1, max: 1 }],
  ["jsonb_group_object", { func: "jsonb_group_object", min: 2, max: 2 }],
]);

/** 組み込みの集約の名前か。引数の数が合わない呼び出しも、集約の誤りとして扱うために true を返す。 */
export function isAggregateFuncName(foldedName: string, argCount: number): boolean {
  if (foldedName === "min" || foldedName === "max") return argCount === 1;
  return AGG_FUNCS.has(foldedName);
}

export function aggAcceptsArgCount(foldedName: string, argCount: number, isStar: boolean): boolean {
  if (isStar) return foldedName === "count";
  const def = AGG_FUNCS.get(foldedName);
  return def !== undefined && argCount >= def.min && argCount <= def.max;
}

/** 集約の名前を、実行する集約に直す。 */
export function aggFuncOf(foldedName: string): AggFuncName {
  return AGG_FUNCS.get(foldedName)!.func;
}
