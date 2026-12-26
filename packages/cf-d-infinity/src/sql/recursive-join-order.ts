// 再帰 CTE の腕の結合順。
//
// 腕は展開のたびに走るので、作業表の行から始めて、等値で結ばれた表を索引で引いていくのがよい。結合は書かれた順の左深い木に
// なるため、`FROM edges JOIN nodes ON … JOIN tree ON …` のように作業表が後ろに書かれると、先に表どうしを全部結合して
// しまう。このパスは、作業表を含む内部結合の塊だけを、作業表を先頭に、結ばれている順へ並べ直す。列の並びは射影で戻す。

import { collectColRefs, remapExprCols, type BoundExpr } from "./expr-ir";
import { combineConjuncts, isPushableSimplePred, splitConjuncts } from "./optimizer-logical";
import { colRefOfOutput, mapRecursive, type LogicalPlan } from "./plan";

function hasWorkingScan(plan: LogicalPlan, workId: number): boolean {
  switch (plan.kind) {
    case "working_scan":
      return plan.workId === workId;
    case "filter":
    case "project":
    case "distinct":
    case "table_func":
      return hasWorkingScan(plan.input, workId);
    case "join":
      return hasWorkingScan(plan.left, workId) || hasWorkingScan(plan.right, workId);
    default:
      return false;
  }
}

export interface Leaf {
  readonly plan: LogicalPlan;
  /** 元の塊の出力での、最初の列の位置。 */
  readonly offset: number;
}

/** 内部結合の塊を開いたもの。条件の列は、塊の出力での位置。 */
export interface JoinBlock {
  readonly leaves: Leaf[];
  readonly conjuncts: BoundExpr[];
  /** 塊のどこかに、順を変えてはいけない結合がある: `CROSS JOIN` と書かれた結合か、左に行が無ければ右を作らない結合 (lazyBuild)。 */
  pinned: boolean;
}

/** 内部結合 (条件のない結合を含む) がつながる塊を、葉と条件に開く。ほかの結合は 1 つの葉になる。 */
export function flattenInnerJoins(plan: LogicalPlan, offset = 0, block: JoinBlock = { leaves: [], conjuncts: [], pinned: false }): JoinBlock {
  if (plan.kind !== "join" || (plan.joinType !== "INNER" && plan.joinType !== "CROSS")) {
    block.leaves.push({ plan, offset });
    return block;
  }
  block.pinned ||= plan.orderPinned === true || plan.lazyBuild === true;
  flattenInnerJoins(plan.left, offset, block);
  flattenInnerJoins(plan.right, offset + plan.left.schema.length, block);
  for (const c of plan.condition ? splitConjuncts(plan.condition) : []) {
    block.conjuncts.push(remapExprCols(c, (i) => i + offset));
  }
  return block;
}

/** 条件と、それが見る葉。 */
export interface Touch {
  readonly c: BoundExpr;
  readonly leaves: ReadonlySet<Leaf>;
  readonly equality: boolean;
}

export function touchesOf({ leaves, conjuncts }: JoinBlock): Touch[] {
  const leafOf = (col: number) => leaves.findLast((l) => l.offset <= col)!;
  return conjuncts.map((c) => {
    const refs = new Set<number>();
    collectColRefs(c, refs);
    return { c, leaves: new Set([...refs].map(leafOf)), equality: c.kind === "binary" && c.op === "=" };
  });
}

/** 置いた葉と等値で結ばれている葉か。 */
export const linkedTo = (l: Leaf, placed: ReadonlySet<Leaf>, touches: readonly Touch[]): boolean =>
  touches.some((t) => t.equality && t.leaves.has(l) && t.leaves.size > 1 && [...t.leaves].every((x) => x === l || placed.has(x)));

/**
 * 塊を order の順の左深い木に組み直す。条件は、見る葉が全部そろった最初の結合に置く。列の並びは射影で元に戻すので、
 * 上の計画から見える列は変わらない。first は、先頭の葉の計画を差し替えるとき。
 */
export function joinInOrder(plan: LogicalPlan, block: JoinBlock, touches: readonly Touch[], order: readonly Leaf[], first = order[0]!.plan): LogicalPlan {
  const at = new Map<number, number>();
  let width = 0;
  for (const l of order) for (let i = 0; i < l.plan.schema.length; i++) at.set(l.offset + i, width++);
  const pending = new Set(touches);
  const done = new Set<Leaf>([order[0]!]);
  let joined = first;
  for (const l of order.slice(1)) {
    done.add(l);
    const ready = [...pending].filter((t) => [...t.leaves].every((x) => done.has(x)));
    for (const t of ready) pending.delete(t);
    const condition = combineConjuncts(ready.map((t) => remapExprCols(t.c, (i) => at.get(i)!)));
    joined = {
      kind: "join",
      joinType: condition ? "INNER" : "CROSS",
      left: joined,
      right: l.plan,
      condition,
      ...(block.pinned ? { orderPinned: true } : {}),
      schema: [...joined.schema, ...l.plan.schema],
    };
  }
  return {
    kind: "project",
    input: joined,
    exprs: plan.schema.map((c, i) => colRefOfOutput(at.get(i)!, c)),
    schema: plan.schema,
  };
}

function reorder(plan: LogicalPlan, workId: number): LogicalPlan {
  switch (plan.kind) {
    case "filter":
    case "project":
    case "distinct":
    case "table_func":
      return { ...plan, input: reorder(plan.input, workId) };
    case "join": {
      if (plan.joinType === "LEFT") {
        return hasWorkingScan(plan.left, workId) ? { ...plan, left: reorder(plan.left, workId) } : plan;
      }
      return plan.joinType === "FULL" ? plan : reorderInner(plan, workId);
    }
    default:
      return plan;
  }
}

function reorderInner(plan: Extract<LogicalPlan, { kind: "join" }>, workId: number): LogicalPlan {
  const block = flattenInnerJoins(plan);
  const { leaves, conjuncts } = block;
  // 副問い合わせを含む条件は、参照する列を式の外から数えきれない。
  if (!conjuncts.every(isPushableSimplePred)) return plan;
  const touches = touchesOf(block);

  const first = leaves.find((l) => hasWorkingScan(l.plan, workId));
  if (!first) return plan;
  const order = [first];
  const placed = new Set(order);
  while (order.length < leaves.length) {
    const rest = leaves.filter((l) => !placed.has(l));
    const next = rest.find((l) => linkedTo(l, placed, touches)) ?? rest[0]!;
    order.push(next);
    placed.add(next);
  }
  if (order.every((l, i) => l === leaves[i])) return plan;
  return joinInOrder(plan, block, touches, order, reorder(first.plan, workId));
}

/** 計画の中の再帰 CTE の腕を並べ直す。述語を押し下げた後 (等値が結合の条件にある形) で呼ぶ。 */
export function passRecursiveJoinOrder(plan: LogicalPlan): LogicalPlan {
  switch (plan.kind) {
    case "scan":
    case "values":
    case "empty":
    case "working_scan":
      return plan;
    case "join":
    case "compound":
    case "semi_join":
      return { ...plan, left: passRecursiveJoinOrder(plan.left), right: passRecursiveJoinOrder(plan.right) };
    case "recursive": {
      const inner = mapRecursive<LogicalPlan>(plan, passRecursiveJoinOrder, (e) => e);
      return { ...inner, arms: inner.arms.map((a) => reorder(a, plan.workId)) };
    }
    default:
      return { ...plan, input: passRecursiveJoinOrder(plan.input) };
  }
}
