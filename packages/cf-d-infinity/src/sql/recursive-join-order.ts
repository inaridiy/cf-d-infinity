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

interface Leaf {
  readonly plan: LogicalPlan;
  /** 元の塊の出力での、最初の列の位置。 */
  readonly offset: number;
}

function flatten(plan: LogicalPlan, offset: number, leaves: Leaf[], conjuncts: BoundExpr[]): void {
  if (plan.kind !== "join" || (plan.joinType !== "INNER" && plan.joinType !== "CROSS")) {
    leaves.push({ plan, offset });
    return;
  }
  flatten(plan.left, offset, leaves, conjuncts);
  flatten(plan.right, offset + plan.left.schema.length, leaves, conjuncts);
  for (const c of plan.condition ? splitConjuncts(plan.condition) : []) {
    conjuncts.push(remapExprCols(c, (i) => i + offset));
  }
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
  const leaves: Leaf[] = [];
  const conjuncts: BoundExpr[] = [];
  flatten(plan, 0, leaves, conjuncts);
  // 副問い合わせを含む条件は、参照する列を式の外から数えきれない。
  if (!conjuncts.every(isPushableSimplePred)) return plan;
  const leafOf = (col: number) => leaves.findLast((l) => l.offset <= col)!;
  const touches = conjuncts.map((c) => {
    const refs = new Set<number>();
    collectColRefs(c, refs);
    return { c, leaves: new Set([...refs].map(leafOf)), equality: c.kind === "binary" && c.op === "=" };
  });

  const first = leaves.find((l) => hasWorkingScan(l.plan, workId));
  if (!first) return plan;
  const order = [first];
  const placed = new Set(order);
  while (order.length < leaves.length) {
    const rest = leaves.filter((l) => !placed.has(l));
    const joined = rest.find((l) =>
      touches.some((t) => t.equality && t.leaves.has(l) && t.leaves.size > 1 && [...t.leaves].every((x) => x === l || placed.has(x))),
    );
    const next = joined ?? rest[0]!;
    order.push(next);
    placed.add(next);
  }
  if (order.every((l, i) => l === leaves[i])) return plan;

  const at = new Map<number, number>();
  let width = 0;
  for (const l of order) for (let i = 0; i < l.plan.schema.length; i++) at.set(l.offset + i, width++);
  const pending = new Set(touches);
  const done = new Set<Leaf>([first]);
  let joined = reorder(first.plan, workId);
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
