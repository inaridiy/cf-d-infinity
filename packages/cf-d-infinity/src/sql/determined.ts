// 計画の出す行の集まりが、読む時刻のデータだけで決まるか。
//
// 計画を 2 度評価する書換え (相関スカラー集約の、外側の鍵を取り出す側と値を結び付ける側) は、2 度が同じ行を出すことに
// 頼っている。「同じ時刻の同じ読取」では足りない: 片方は鍵の列だけに刈られて別の索引を読むので、どの行を返すかが
// SQL で決まっていない計画 (順のない LIMIT など) は、2 度で違う行を選ぶ。
//
// そこで、決まると言える節だけを数え上げる (ここに無い節は、決まらないものとして扱う):
// - 走査・条件・射影・結合・準結合: 行の集まりは、読む行と式で決まる
// - 並べ替え: 行の集まりを変えない
// - LIMIT: すぐ下の並べ替えが行を 1 つの順に決めているときだけ (tie-order.ts の orderDecidesRows)
// - DISTINCT と、重複を除く複合 (UNION・INTERSECT・EXCEPT): 等しい行のどれを残しても同じ値のときだけ。照合が BINARY で
//   なければ 'a' と 'A' のどちらが残るかが、型のない列なら 1 と 1.0 のどちらが残るかが、読む順で変わる
// - shared: 文の中で 1 度だけ評価する
// - 集約: 群の列が上と同じ意味で決まり、集約の外の列がなく、集約が読む順に依らないときだけ。count と、値の決まる列の
//   min / max。和は足す順で変わり (INTEGER の列にも実数は入る)、group_concat は並べる順で変わり、型のない列の max は 1 と 1.0 の
//   どちらを返すかが変わる
// 決まらないもの: 順のない (か同じ順位の行のある) LIMIT、窓関数 (同じ順位の行への番号)、上のほかの集約、再帰、表関数。
// 式は、乱数を含まず、スカラー副問い合わせ (最初の 1 行を取る) を含まないこと。EXISTS と IN の中は、同じ規則で見る。

import { isVolatile } from "./connection-funcs";
import { someExpr, type BoundExpr } from "./expr";
import type { LogicalPlan, OutputColumn } from "./plan";
import { orderDecidesRows } from "./tie-order";

/** 等しい値が、同じ値でしかありえない列か (重複を除くとき、どれを残しても同じ)。 */
const exactColumn = (c: OutputColumn): boolean => c.collation === "BINARY" && c.affinity !== null && c.affinity !== "BLOB";

/** 等しい値が同じ値でしかありえない、表の列の参照か。 */
const exactRef = (e: BoundExpr | undefined, collation: string): boolean =>
  e !== undefined && e.kind === "col" && !e.outerDepth && collation === "BINARY" && e.affinity !== null && e.affinity !== "BLOB";

/** 集約の結果が、入力の行を読む順に依らないか。 */
function aggregateDetermined(plan: Extract<LogicalPlan, { kind: "aggregate" }>): boolean {
  if (plan.bareExprs.length > 0) return false;
  if (!plan.groupBy.every((e, i) => exactRef(e, plan.groupCollations[i] ?? "BINARY"))) return false;
  return plan.aggregates.every((call) => {
    if (call.orderBy || ![...call.args, call.filter].every((e) => e === undefined || exprDetermined(e))) return false;
    if (call.func === "count") return true;
    const arg = call.args[0];
    // sum は数えない: INTEGER の親和性の列にも実数は入るので、足す順で結果が変わりうる。
    return (call.func === "min" || call.func === "max") && !call.distinct && exactRef(arg, call.collation);
  });
}

function exprDetermined(e: BoundExpr): boolean {
  if (isVolatile(e)) return false;
  return !someExpr(e, (n) => {
    if (n.kind === "scalar_subquery") return true;
    return (n.kind === "exists_subquery" || n.kind === "in_subquery") && !rowsDetermined(n.query);
  });
}

/** 計画の出す行の集まり (順は問わない) が、読む時刻のデータだけで決まるか。 */
export function rowsDetermined(plan: LogicalPlan): boolean {
  const all = (...exprs: (BoundExpr | undefined)[]) => exprs.every((e) => e === undefined || exprDetermined(e));
  switch (plan.kind) {
    case "empty":
      return true;
    case "values":
      return plan.rows.every((row) => all(...row));
    case "scan":
      return all(...plan.predicates);
    case "filter":
      return all(plan.predicate) && rowsDetermined(plan.input);
    case "project":
      return all(...plan.exprs) && rowsDetermined(plan.input);
    case "join":
      return all(plan.condition) && rowsDetermined(plan.left) && rowsDetermined(plan.right);
    case "semi_join":
      return all(...plan.leftKeys, ...plan.rightKeys, plan.residual) && rowsDetermined(plan.left) && rowsDetermined(plan.right);
    case "sort":
    case "subquery_scan":
    case "shared":
      return rowsDetermined(plan.input);
    case "limit":
      return plan.input.kind === "sort" && all(plan.limit, plan.offset, ...plan.input.orderBy.map((o) => o.expr)) && orderDecidesRows(plan.input) && rowsDetermined(plan.input.input);
    case "distinct":
      return plan.schema.slice(0, plan.keyCount ?? plan.schema.length).every(exactColumn) && plan.keyCount === undefined && rowsDetermined(plan.input);
    case "compound":
      return (plan.op === "UNION ALL" || plan.schema.every(exactColumn)) && rowsDetermined(plan.left) && rowsDetermined(plan.right);
    case "aggregate":
      return aggregateDetermined(plan) && rowsDetermined(plan.input);
    case "window":
    case "table_func":
    case "recursive":
    case "working_scan":
      return false;
  }
}
