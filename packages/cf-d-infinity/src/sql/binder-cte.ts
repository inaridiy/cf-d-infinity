// 共通表式 (WITH) の束縛。
//
// CTE は使われた場所で束縛する。書かれた順には依らず、使われない CTE の中身は調べない (どちらも SQLite と同じ)。
// 参照のたびに、参照した側の外側のスコープで束縛し直すので、相関する CTE を深い副問い合わせから読んでも、外側への
// 深さは参照した場所から数えたものになる。
//
// 再帰は RECURSIVE の語ではなく形で決まる (SQLite の resolveFromTermToCte)。本体が UNION [ALL] の並びで、右端から続く腕の
// FROM の直下に自分の名前が 1 度ずつ現れるとき、その腕が再帰の腕、残りが初期の問い合わせになる。再帰の腕は 1 度に作業表の
// 数行を読む普通の計画で、結合や索引引きは普通の最適化が受け持つ。作業表の行には、どの行から生まれたかを表す番号の列が
// 1 つ付き、腕の出力まで運ばれる。これで何行かをまとめて展開しても、1 行ずつ展開する SQLite と同じ答えになる。

import { SqlError } from "../errors";
import { asciiFold } from "../value";
import {
  astContainsAggregate,
  extractKeywords,
  planReachesOutside,
  unwrapSchemaObject,
  type BindScope,
  type BindState,
} from "./binder-scope";
import {
  bindCompoundTree,
  bindCompoundOrderBy,
  bindLimitClause,
  bindQueryNode,
  bindSingleSelect,
  compoundOf,
  extractCompoundTailClauses,
  extractLeadingWith,
  type CompoundArm,
} from "./binder-query";
import { astContainsWindow } from "./binder-window";
import { planIsVolatile } from "./connection-funcs";
import { rowsVaryByReference } from "./cte-rows";
import { dropJsonSubtype } from "./json-subtype";
import type { Node } from "./parser";
import { colRefOfOutput, derivedTableColumns, type CteUse, type LogicalPlan, type OutputColumn } from "./plan";

/** 作業表の行が、展開する行のどれから来たかを運ぶ列。 */
const ORIGIN_COLUMN: OutputColumn = {
  name: "__origin",
  affinity: null,
  collation: "BINARY",
  hasCollation: false,
};

/** 1 つの CTE。束縛の途中かどうかと、作業表として読める場所を持つ。 */
export class CteDef {
  /** CTE が見える範囲 (同じ WITH の全ての CTE と、外側の CTE)。 */
  state!: BindState;
  /** 束縛の途中なら、自分への参照がなる誤り。 */
  private busy: string | null = null;
  private sharedKey: number | undefined;
  /** この CTE を読む場所の数 (Shared.uses)。 */
  private readonly uses = { count: 0 };
  private readonly use: CteUse;
  /** 再帰の腕を束縛している間、作業表として読む FROM の項。 */
  private working: { readonly at: ReadonlySet<Node>; readonly workId: number; readonly columns: readonly OutputColumn[] } | null =
    null;

  constructor(
    readonly name: string,
    private readonly node: Node,
  ) {
    const hint = extractKeywords(node.materializedKw).join(" ") as CteUse["hint"] | "";
    this.use = { ...(hint ? { hint } : {}), refs: 0, returningRefs: 0 };
  }

  /** FROM の項 `at` (か `IN 表名`) としてこの CTE を読む計画。 */
  bindReference(at: Node, alias: string, outerScopes: readonly BindScope[]): LogicalPlan {
    if (this.working?.at.has(at)) {
      const { workId, columns } = this.working;
      return {
        kind: "working_scan",
        workId,
        schema: [...columns.map((c) => ({ ...c, tableName: alias })), ORIGIN_COLUMN],
      };
    }
    if (this.busy) throw new SqlError(`${this.busy}: ${this.name}`);
    this.busy = "circular reference";
    try {
      const plan = this.bindBody(outerScopes);
      const { inReturning } = this.state.paramCounter;
      this.use.refs++;
      if (inReturning) this.use.returningRefs++;
      return {
        kind: "subquery_scan",
        input: this.shareAcrossReferences(dropJsonSubtype(plan)),
        alias,
        cte: this.use,
        ...(inReturning ? { inReturning } : {}),
        schema: derivedTableColumns(plan, alias),
      };
    } finally {
      this.busy = null;
    }
  }

  /**
   * 不変条件: 1 つの文の中で、この CTE のどの参照も同じ行を見る。参照ごとに実行すると違う行になりうる中身は、文の中で
   * 1 度だけ実行する (plan.ts の Shared)。
   * - 乱数を含む中身: いつも。
   * - 読む順で行が変わりうる中身 (残す行の決まらない LIMIT、同じ順位の行の順で値が変わる窓関数。cte-rows.ts): 2 か所以上で
   *   読まれるときだけ。1 か所なら食い違いは起きないので、束縛が終わった後に flatten が節を外す。
   * CTE の外の行を参照する中身は、その行ごとに変わるので、覚えない。相関が中身の中で終わる副問い合わせ (行ごとの件数など) は、
   * 外の行に依らないので、ここには当たらない。
   */
  private shareAcrossReferences(input: LogicalPlan): LogicalPlan {
    if (planReachesOutside(input)) return input;
    const volatile = planIsVolatile(input);
    if (!volatile && !rowsVaryByReference(input)) return input;
    this.sharedKey ??= this.state.allocWorkId();
    const ref = ++this.uses.count;
    return { kind: "shared", key: this.sharedKey, input, uses: this.uses, ref, ...(volatile ? { always: true as const } : {}), schema: input.schema };
  }

  private bindBody(outerScopes: readonly BindScope[]): LogicalPlan {
    const body = this.node.expr.expr as Node;
    const plan = this.bindRecursive(body, outerScopes) ?? bindQueryNode(body, this.state, outerScopes);
    return this.rename(plan);
  }

  private rename<P extends LogicalPlan>(plan: P): P {
    if (!this.node.columns) return plan;
    const names = (this.node.columns.expr.items as Node[]).map((id) => id.name as string);
    if (names.length !== plan.schema.length) {
      throw new SqlError(`table ${this.name} has ${plan.schema.length} values for ${names.length} columns`);
    }
    return { ...plan, schema: plan.schema.map((c, i) => ({ ...c, name: names[i]! })) };
  }

  /** 再帰する本体なら、その計画。再帰しないなら null。 */
  private bindRecursive(body: Node, outerScopes: readonly BindScope[]): LogicalPlan | null {
    if (body.type !== "compound_select_stmt") return null;
    const { withClause, stripped: withoutWith } = extractLeadingWith(body);
    const state = withClause ? bindWithClause(withClause, this.state) : this.state;
    // 本体の中の WITH が同じ名前を隠しているなら、自分への参照ではない。
    if (state.ctes.get(asciiFold(this.name)) !== this) return null;
    const { orderBy, limit, stripped: core } = extractCompoundTailClauses(withoutWith);
    const op = extractKeywords(core.operator).join(" ");
    if (op !== "UNION" && op !== "UNION ALL") return null;

    const arms: { readonly node: Node; readonly at: Node }[] = [];
    let initialNode = core;
    while (initialNode.type === "compound_select_stmt" && extractKeywords(initialNode.operator).join(" ") === op) {
      const refs = directReferences(initialNode.right, asciiFold(this.name));
      if (refs.length === 0) break;
      if (refs.length > 1) throw new SqlError(`multiple references to recursive table: ${this.name}`);
      arms.unshift({ node: initialNode.right, at: refs[0]! });
      initialNode = initialNode.left;
    }
    if (arms.length === 0) return null;
    for (const { node } of arms) refuseUnsupportedArm(node);

    const orderArms: CompoundArm[] = [];
    const initial = this.rename(bindCompoundTree(initialNode, state, outerScopes, orderArms));
    const initialArms = orderArms.length;
    const workId = state.allocWorkId();
    const at = new Set(arms.map((a) => a.at));

    // 作業表の列の親和性は腕も見て決まり (`derivedTableColumns`)、腕の式の親和性は作業表の列から決まる。
    // 初期の問い合わせだけで決めた型から始めて、変わらなくなるまで束縛し直す (親和性は強くなる向きにしか動かない)。
    let columns = derivedTableColumns(initial, this.name);
    let armPlans: LogicalPlan[] = [];
    let whole: LogicalPlan = initial;
    for (let round = 0; round < 3; round++) {
      this.busy = "multiple recursive references";
      this.working = { at, workId, columns };
      try {
        orderArms.length = initialArms;
        armPlans = arms.map((a) => bindSingleSelect(a.node, state, outerScopes, orderArms));
      } finally {
        this.working = null;
        this.busy = "circular reference";
      }
      whole = armPlans.reduce((left, right) => compoundOf(left, right, op), initial);
      const next = derivedTableColumns(whole, this.name);
      const settled = next.every((c, i) => c.affinity === columns[i]!.affinity && c.collation === columns[i]!.collation);
      columns = next;
      if (settled) break;
    }

    return {
      kind: "recursive",
      workId,
      op,
      input: initial,
      arms: armPlans.map((p) => carryOrigin(p, workId)),
      linear: armPlans.every((p) => originColumn(fromOf(p), workId)!.linear),
      ...(orderBy ? { orderBy: bindCompoundOrderBy(orderBy, orderArms, whole.schema) } : {}),
      ...(limit ? bindLimitClause(limit, state) : {}),
      schema: whole.schema,
    };
  }
}

/** WITH の CTE を、`state` から派生したバインダ状態に加える。中身は使われるまで束縛しない。 */
export function bindWithClause(withNode: Node, state: BindState): BindState {
  const ctes = new Map(state.ctes);
  const child = state.withCtes(ctes);
  const own = new Set<string>();
  for (const node of withNode.tables.items as Node[]) {
    const name = node.table.name as string;
    const folded = asciiFold(name);
    if (own.has(folded)) throw new SqlError(`duplicate WITH table name: ${name}`);
    own.add(folded);
    const def = new CteDef(name, node);
    def.state = child;
    ctes.set(folded, def);
  }
  return child;
}

/** 腕の FROM の直下 (結合と、結合を囲む括弧の中) にある、CTE の名前への参照。副問い合わせの中は数えない。 */
function directReferences(arm: Node, folded: string): Node[] {
  const from = (arm.clauses as Node[]).find((c) => c.type === "from_clause");
  const out: Node[] = [];
  const visit = (n: Node): void => {
    switch (n.type) {
      case "join_expr":
        visit(n.left);
        visit(n.right);
        return;
      case "alias":
      case "paren_expr":
        visit(n.expr);
        return;
      case "identifier": {
        if (asciiFold(unwrapSchemaObject(n).name) === folded) out.push(n);
        return;
      }
    }
  };
  if (from) visit(from.expr);
  return out;
}

/** SQLite が再帰の腕に許さないもの。 */
function refuseUnsupportedArm(arm: Node): void {
  const clauses = arm.clauses as Node[];
  if (clauses.some((c) => c.type !== "from_clause" && astContainsWindow(c))) {
    throw new SqlError("cannot use window functions in recursive queries");
  }
  if (clauses.some((c) => c.type === "group_by_clause" || (c.type !== "from_clause" && astContainsAggregate(c)))) {
    throw new SqlError("recursive aggregate queries not supported");
  }
}

/** 腕の射影の下 (FROM と WHERE)。 */
function fromOf(arm: LogicalPlan): LogicalPlan {
  return arm.kind === "distinct" || arm.kind === "project" ? fromOf(arm.input) : arm;
}

/**
 * 計画の出力のうち、作業表の番号の列の位置。`linear` は、作業表の行の集まりへの答えが 1 行ずつの答えを合わせたものに
 * なるか。作業表が外部結合で NULL になりうる側か FULL JOIN にあると、一致する行が無いことを全体で決めるので、ならない。
 */
export function originColumn(plan: LogicalPlan, workId: number): { index: number; linear: boolean } | null {
  switch (plan.kind) {
    case "working_scan":
      return plan.workId === workId ? { index: plan.schema.length - 1, linear: true } : null;
    case "filter":
    // 表値関数は、入力の行ごとに自分の列を後ろへ足す。
    case "table_func":
      return originColumn(plan.input, workId);
    case "join": {
      const left = originColumn(plan.left, workId);
      if (left) return { ...left, linear: left.linear && plan.joinType !== "FULL" };
      const right = originColumn(plan.right, workId);
      return right && { index: plan.left.schema.length + right.index, linear: right.linear && plan.joinType !== "LEFT" && plan.joinType !== "FULL" };
    }
    case "project": {
      // RIGHT JOIN の列の並びを戻す射影
      const inner = originColumn(plan.input, workId);
      if (!inner) return null;
      return { ...inner, index: plan.exprs.findIndex((e) => e.kind === "col" && !e.outerDepth && e.index === inner.index) };
    }
    default:
      return null;
  }
}

/** 腕の出力の最後に、番号の列を加える。DISTINCT は番号も鍵に入るので、SQLite と同じく 1 行の展開の中だけで働く。 */
function carryOrigin(arm: LogicalPlan, workId: number): LogicalPlan {
  if (arm.kind === "distinct") {
    const input = carryOrigin(arm.input, workId);
    return { ...arm, input, schema: input.schema };
  }
  if (arm.kind !== "project") throw new Error(`unexpected recursive arm: ${arm.kind}`);
  const { index } = originColumn(arm.input, workId)!;
  return {
    ...arm,
    exprs: [...arm.exprs, colRefOfOutput(index, ORIGIN_COLUMN)],
    schema: [...arm.schema, ORIGIN_COLUMN],
  };
}
