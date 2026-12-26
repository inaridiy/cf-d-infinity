// 内部結合を読み始める表。
//
// 表の統計はないので、結合は書かれた順の左深い木になる。先頭の表に主キーや索引で使える条件がなく、後ろの表にだけ絞れる
// 条件があると (`FROM member m JOIN tenant t ON … JOIN user u ON … WHERE t.slug = ?`)、先頭の表を読み切ってから絞ることになる。
// このパスは、内部結合だけが 3 表以上つながる塊で、その形のときだけ、絞れる表から読み始める順に並べ直す。2 表の結合は、
// 物理計画がどちらの表からも始められる (optimizer-physical.ts の join)。
//
// 規則 (統計を使わず、条件の形だけで決める):
// - 先頭の表が「読み切る」形で、後ろの表に、主キーか索引の列への等値か IN で絞れる表があるときだけ変える。範囲だけでは
//   変えない (当たる行が多いかもしれない)。等値は当たる行が少ないと見なす。1 つの表の索引を選ぶときと同じ仮定である。
// - 読み始めるのは、いちばん良い形の表。続きは、置いた表と等値で結ばれている表を、形の良い順に足す。同じ形なら書いた順。
//   結ばれていない表が残るなら (直積になる)、何も変えない。
//
// 変えるのは読む順だけである。列の並びと名前、USING / NATURAL の列の重ね方、裸の列の解決は束縛で決まっていて、並べ直した
// 結合の上の射影が元の列の並びに戻す。ORDER BY のない文の行の順は変わりうる (順は決めていない)。
//
// 変えない場合:
// - 塊に `CROSS JOIN` と書かれた結合がある (SQLite では、書いた人が順を決める手段)。非相関化が作った結合 (lazyBuild) がある
// - 葉が表の走査でない (外部結合、導出表、CTE、表関数、FTS、再帰の作業表)。塊が表関数の入力である (引数が左の表の列を見る)
// - 文が、束縛の外側の行を見る (相関副問い合わせの中身。外側の値で引く形は correlated-lookup.ts が決める)
// - 結合か表の条件に、誤りになりうる式・乱数・副問い合わせがある。並べ直すと、今まで評価しなかった行で評価する
//   (docs/overview.md の「条件の評価の順」の約束)。すぐ上の WHERE に乱数があるときも変えない
// - 塊のすぐ上に並べ替えのない LIMIT がある。書いた順のまま、行が足りたところで止まれる

import { isVolatile } from "./connection-funcs";
import { mapExpr, someExpr, type BoundExpr } from "./expr-ir";
import { NARROW_FUNC, canFail } from "./fallible";
import { isPushableSimplePred } from "./optimizer-logical";
import { accessLevel, indexUnionOf, selectAccessPathForScan } from "./optimizer-spans";
import { mapPlanExprsAtDepth, mapRecursive, readsFtsIndex, type LogicalPlan } from "./plan";
import { flattenInnerJoins, joinInOrder, linkedTo, touchesOf, type Leaf } from "./recursive-join-order";

type Scan = Extract<LogicalPlan, { kind: "scan" }>;
type Join = Extract<LogicalPlan, { kind: "join" }>;

/** 表の読み方の良さ。0: 当たる行数の上限が分かる。1: 主キーか索引の列への等値か IN で絞れる (OR の和を含む)。2: 範囲だけ。3: 読み切る。 */
function shapeOf(scan: Scan): number {
  const access = selectAccessPathForScan(scan, false);
  const level = accessLevel(scan, access);
  if (level === 3) return 0;
  if (level > 2 || indexUnionOf(scan, access)) return 1;
  return level === 2 ? 2 : 3;
}

/** どの行で評価しても、同じ値になり、誤りにならない条件か。 */
const movable = (e: BoundExpr): boolean =>
  isPushableSimplePred(e) && !canFail(e) && !isVolatile(e) && !someExpr(e, (n) => n.kind === "func" && n.name === NARROW_FUNC);

/** 規則に当たれば、並べ直した計画。当たらなければ null。unmapped は障害スイッチ (列を元の並びに戻さない)。 */
function startFromNarrowTable(plan: Join, unmapped: boolean): LogicalPlan | null {
  const block = flattenInnerJoins(plan);
  const { leaves, conjuncts } = block;
  if (block.pinned || leaves.length < 3) return null;
  const scans: Scan[] = [];
  for (const l of leaves) {
    if (l.plan.kind !== "scan" || readsFtsIndex(l.plan)) return null;
    scans.push(l.plan);
  }
  if (![...conjuncts, ...scans.flatMap((s) => s.predicates)].every(movable)) return null;

  const shape = new Map<Leaf, number>(leaves.map((l, i) => [l, shapeOf(scans[i]!)]));
  const best = Math.min(...shape.values());
  if (shape.get(leaves[0]!) !== 3 || best > 1) return null;
  // Array.prototype.sort は安定なので、同じ形の表は書いた順のまま。
  const byShape = [...leaves].sort((a, b) => shape.get(a)! - shape.get(b)!);
  const touches = touchesOf(block);
  const order = [byShape[0]!];
  const placed = new Set(order);
  while (order.length < leaves.length) {
    const next = byShape.find((l) => !placed.has(l) && linkedTo(l, placed, touches));
    if (!next) return null;
    order.push(next);
    placed.add(next);
  }
  const joined = joinInOrder(plan, block, touches, order);
  return unmapped && joined.kind === "project" ? { ...joined.input, schema: plan.schema } : joined;
}

/** 計画が、自分の外側の行の列を見るか (depth は、ここまでにくぐった副問い合わせの数)。 */
function refersOutside(plan: LogicalPlan, depth = 0): boolean {
  let found = false;
  mapPlanExprsAtDepth(plan, depth, (e) => {
    found ||= someExpr(e, (n) => (n.kind === "col" ? (n.outerDepth ?? 0) > depth : "query" in n && refersOutside(n.query, depth + 1)));
    return e;
  });
  return found;
}

/** free: すぐ下の内部結合の塊を並べ直してよいか。 */
function walkPlan(plan: LogicalPlan, free: boolean, unmapped: boolean): LogicalPlan {
  const walk = (p: LogicalPlan, f: boolean) => walkPlan(p, f, unmapped);
  switch (plan.kind) {
    case "scan":
    case "values":
    case "empty":
    case "working_scan":
      return plan;
    case "join": {
      // 並べ直さない塊は、中の結合を別の塊として見直さない。葉の下だけを見る。
      const below = (p: LogicalPlan): LogicalPlan => (p.kind === "join" ? { ...p, left: below(p.left), right: below(p.right) } : walk(p, true));
      return (free ? startFromNarrowTable(plan, unmapped) : null) ?? below(plan);
    }
    case "compound":
    case "semi_join":
      return { ...plan, left: walk(plan.left, true), right: walk(plan.right, true) };
    case "recursive":
      return mapRecursive<LogicalPlan>(plan, (p) => walk(p, true), (e) => e);
    case "project":
    case "subquery_scan":
      return { ...plan, input: walk(plan.input, free) };
    case "filter":
      return { ...plan, input: walk(plan.input, free && !isVolatile(plan.predicate)) };
    case "limit":
      return { ...plan, input: walk(plan.input, plan.input.kind === "sort") };
    case "table_func":
      return { ...plan, input: walk(plan.input, false) };
    default:
      return { ...plan, input: walk(plan.input, true) };
  }
}

/** 内部結合の塊を、絞れる表から読み始める順に並べ直す。条件を押し下げた後 (表の条件が走査に、等値が結合にある形) で呼ぶ。 */
export function passJoinStart(plan: LogicalPlan, unmapped = false): LogicalPlan {
  if (refersOutside(plan)) return plan;
  // 外側の行を見ない副問い合わせ (`IN (SELECT … JOIN …)`) の中身は、1 つの文として同じ規則で見る。非相関化で外側の計画に
  // 溶ける前に見ておく。外側の行を見る副問い合わせは、入れ子のまま自分の最適化を通り、上の検査で変わらない。
  const inner = mapPlanExprsAtDepth(plan, 0, (e) =>
    mapExpr(e, (n) => ("query" in n && !n.correlated ? { ...n, query: passJoinStart(n.query, unmapped) } : n)),
  );
  return walkPlan(inner, true, unmapped);
}
