// 行を書きながら評価する式 (UPDATE と DO UPDATE の SET・WHERE、RETURNING) の副問い合わせが、どの時点の行を見るかを決める。
//
// SQLite は行を 1 つずつ書きながら、次の行の式を評価する。だから、副問い合わせがこの文の書く表を読むと、先に書かれた行が見える。例外は、
// 文の中で 1 度しか作られず、作られた時の中身のまま変わらないものである。
// - 相関のない副問い合わせ。初めて要る時に走る (CASE の後の枝にあれば、何行か書いた後になる)。
// - FROM の導出表・CTE・VIEW のうち、外の問い合わせへ開かれず (`merged`)、行ごとに作り直されないもの (`builtOnce`)。たとえば番号の
//   振り直し `WITH n AS (SELECT id, row_number() OVER (…) AS r FROM t) UPDATE t SET pos = (SELECT r FROM n WHERE n.id = t.id)`。
//
// SQLite が 1 度だけ作るかどうかの一部は、費用の見積もりで決まる (自動索引を作るか。同じ文でも、TRIGGER があると作らない)。D∞ は、そこを
// 文の形だけで決める: 自動索引を作れる形なら、`AS MATERIALIZED` と書かれたものとして扱い、それを読む副問い合わせを初めて評価する時に
// 1 度だけ作る。見積もりに依らない所は、SQLite と同じになる。
//
// 決める所はここだけで、使い方は 2 つある。
// - RowwiseExprs: 1 度だけ作るものを、覚える節 (plan.ts の Shared) に挟む。行ごとに計画し直しても、作り直さない。
// - valuesFixedBeforeWrites: どの副問い合わせも書く前の中身を見るなら、UPDATE の値は先に全部決めてよい。行ごとに走らせずに、対象の行を選ぶ
//   計画の中で (非相関化した結合で) まとめて求められる。

import { comparisonAffinity, exprAffinity, exprContainsSubquery, exprHasOuterRef, isNumericAffinity, mapChildExprs, mapExpr, someExpr, type BoundExpr } from "./expr-ir";
import { evaluationOrder, LAZY_FUNCS, nullDecides } from "./expr";
import { planReachesOutside } from "./binder-scope";
import { splitConjuncts } from "./optimizer-logical";
import {
  mapPlanExprsAtDepth,
  type BoundAssignment,
  type BoundDeleteStmt,
  type BoundInsertStmt,
  type BoundReturningSpec,
  type BoundTrigger,
  type BoundUpdateStmt,
  type BoundUpsertClause,
  type CteUse,
  type LogicalPlan,
  type RowTriggers,
} from "./plan";

type SubqueryScan = Extract<LogicalPlan, { kind: "subquery_scan" }>;
type Shared = Extract<LogicalPlan, { kind: "shared" }>;
type Tables = ReadonlySet<number>;
type BoundDml = BoundInsertStmt | BoundUpdateStmt | BoundDeleteStmt;

interface Assignment {
  readonly column: { readonly slotIndex: number };
  readonly expr: BoundExpr;
}

// ---- FROM の導出表のうち、1 度だけ作るもの ----

/** FROM の 1 項。`scan` は、外へ開かれない導出表のときだけ持つ。 */
interface FromItem {
  readonly scan?: SubqueryScan;
  /** LEFT JOIN の右か、`CROSS JOIN` と書かれた項。 */
  readonly pinned: boolean;
}

/** 1 つの SELECT の FROM。開かれる導出表の項は、その場に並べる。 */
interface From {
  readonly items: FromItem[];
  /** WHERE と ON の条件。`origin` は、式の列が指す項 (計算した列なら undefined)。 */
  readonly terms: { readonly expr: BoundExpr; readonly origin: Origin }[];
  /** RIGHT JOIN か FULL JOIN がある。 */
  mirrored: boolean;
}
type Origin = readonly (number | undefined)[];

/** SELECT の、FROM より上にあるもの。 */
interface Above {
  readonly aggregate: boolean;
  readonly distinct: boolean;
  readonly window: boolean;
}

/** 計画の最上位の SELECT を、FROM (と WHERE) の計画と、その上に分ける。複合問い合わせなら腕の計画を返す。 */
function selectOf(plan: LogicalPlan): { readonly from: LogicalPlan; readonly above: Above } | { readonly arms: readonly LogicalPlan[] } {
  let aggregate = false;
  let distinct = false;
  let window = false;
  let projected = false;
  let p = plan;
  for (;;) {
    if (p.kind === "compound" && !projected) return { arms: [p.left, p.right] };
    if (p.kind === "aggregate") aggregate = true;
    else if (p.kind === "distinct") distinct = true;
    else if (p.kind === "window") window = true;
    else if (p.kind === "project") {
      // 2 つ目の射影は、RIGHT JOIN の列の並びを戻すもので、FROM に入る。
      if (projected) break;
      projected = true;
    } else if (p.kind === "filter") {
      // 集約か窓関数の上の絞り込みは HAVING で、WHERE は FROM のすぐ上にある。
      if (p.input.kind !== "aggregate" && p.input.kind !== "window") break;
    } else if (p.kind !== "sort" && p.kind !== "limit") break;
    p = p.input;
  }
  return { from: p, above: { aggregate, distinct, window } };
}

function fromOf(plan: LogicalPlan, above: Above): From {
  const from: From = { items: [], terms: [], mirrored: false };
  /** 項を足し、`p` の出力の各列がどの項のものかを返す。 */
  const visit = (p: LogicalPlan, pinned: boolean, outerJoined: boolean): Origin => {
    const item = (scan?: SubqueryScan): Origin => {
      const at = from.items.push({ pinned, ...(scan ? { scan } : {}) }) - 1;
      return p.schema.map(() => at);
    };
    const terms = (e: BoundExpr | undefined, origin: Origin) => {
      if (e) for (const expr of splitConjuncts(e)) from.terms.push({ expr, origin });
    };
    switch (p.kind) {
      case "filter": {
        const origin = visit(p.input, pinned, outerJoined);
        terms(p.predicate, origin);
        return origin;
      }
      case "join": {
        const left = visit(p.left, pinned, outerJoined);
        if (p.joinType === "FULL") from.mirrored = true;
        const origin = [...left, ...visit(p.right, p.joinType === "LEFT" || p.orderPinned === true, p.joinType !== "INNER" && p.joinType !== "CROSS")];
        terms(p.condition, origin);
        return origin;
      }
      case "table_func":
        return [...visit(p.input, pinned, outerJoined), ...Array<undefined>(p.schema.length - p.input.schema.length).fill(undefined)];
      case "project": {
        // ここに来る射影は、RIGHT JOIN の列の並びを戻すものか、開かれた導出表のもの。
        const origin = visit(p.input, pinned, outerJoined);
        return p.exprs.map((e) => (e.kind === "col" && !e.outerDepth ? origin[e.index] : undefined));
      }
      case "sort":
        return visit(p.input, pinned, outerJoined);
      case "subquery_scan":
        if (!merged(p, above, outerJoined)) return item(p);
        return armsOf(p.input).length === 1 ? visit(p.input, pinned, outerJoined) : item();
      default:
        return item();
    }
  };
  const right = (p: LogicalPlan): boolean => (p.kind === "filter" ? right(p.input) : p.kind === "project");
  from.mirrored = right(plan);
  visit(plan, false, false);
  return from;
}

/** `UNION ALL` で並ぶ腕。並んでいなければ、計画そのもの。 */
const armsOf = (plan: LogicalPlan): LogicalPlan[] => (plan.kind === "compound" && plan.op === "UNION ALL" ? [...armsOf(plan.left), ...armsOf(plan.right)] : [plan]);

/** SQLite が外の問い合わせへ開く (flattenSubquery) 導出表か。開かれれば、中の表を行ごとに直に読む。 */
function merged(derived: SubqueryScan, above: Above, outerJoined: boolean): boolean {
  if (derived.cte?.hint === "MATERIALIZED" || above.window) return false;
  const arms = armsOf(derived.input);
  if (arms.length > 1) {
    if (above.aggregate || above.distinct || outerJoined) return false;
    // どの腕でも、列の親和性が揃っていなければ開かない。
    if (arms.some((a) => a.schema.some((c, i) => c.affinity !== arms[0]!.schema[i]!.affinity))) return false;
  }
  return arms.every((arm) => {
    let p = arm;
    while (p.kind === "sort" && arms.length === 1) p = p.input;
    if (p.kind !== "project") return false;
    p = p.input;
    while (p.kind === "filter") p = p.input;
    if (p.kind === "join") return !outerJoined;
    return p.kind === "scan" || p.kind === "subquery_scan" || p.kind === "table_func" || p.kind === "project";
  });
}

/** 計画の FROM にある導出表のうち、1 度だけ作るもの (式の中の副問い合わせは見ない)。 */
function builtOnce(plan: LogicalPlan, out = new Set<SubqueryScan>()): ReadonlySet<SubqueryScan> {
  const select = selectOf(plan);
  if ("arms" in select) {
    for (const arm of select.arms) builtOnce(arm, out);
    return out;
  }
  const from = fromOf(select.from, select.above);
  from.items.forEach(({ scan }, at) => {
    if (!scan) return;
    if (!planReachesOutside(scan.input) && !rebuiltPerRow(from, at)) out.add(scan);
    else builtOnce(scan.input, out);
  });
  return out;
}

/**
 * SQLite が、副問い合わせを評価するたびに作り直す導出表か。コルーチンにできて (fromClauseTermCanBeCoroutine)、自動索引を作れない
 * (termCanDriveIndex) もの。自動索引を作る形でも、SQLite は見積もりで作らないことがある。D∞ は、いつも作るものとする。
 */
function rebuiltPerRow(from: From, at: number): boolean {
  const { items, terms, mirrored } = from;
  const scan = items[at]!.scan!;
  const { cte, input } = scan;
  if (materialized(scan)) return false;
  if (mirrored || (cte && items.some((other, i) => i !== at && other.scan?.cte === cte))) return false;
  if (at > 0 && (items.slice(0, at + 1).some((i) => i.pinned) || items.slice(0, at).some((i) => i.scan))) return false;
  return hasFewRows(input) || !terms.some(({ expr, origin }) => drivesIndex(expr, origin, at));
}

/** SQLite が、RETURNING より前に一時表に書いて、文の中の読む場所の全てで分け合う CTE か。 */
const sharedByStatement = (cte: CteUse) => cte.hint === "MATERIALIZED" || (cte.refs - cte.returningRefs > 1 && cte.hint === undefined);
/** CTE を一時表に書いて読む項か。SQLite は RETURNING を 2 度束縛するので、そこでは 1 か所で読むだけの CTE も、何か所かで読むものになる。 */
const materialized = ({ cte, inReturning }: SubqueryScan) => cte !== undefined && (sharedByStatement(cte) || (inReturning === true && cte.hint === undefined));

/** `項の列 = 項の外の値` で、比べるときに列の側の値を変えない条件か。 */
function drivesIndex(e: BoundExpr, origin: Origin, at: number): boolean {
  if (e.kind !== "binary" || (e.op !== "=" && e.op !== "IS")) return false;
  const side = (column: BoundExpr, value: BoundExpr) => {
    if (column.kind !== "col" || column.outerDepth || origin[column.index] !== at) return false;
    if (someExpr(value, (n) => "query" in n || (n.kind === "col" && !n.outerDepth && (origin[n.index] ?? at) === at))) return false;
    if (!exprHasOuterRef(value) && !someExpr(value, (n) => n.kind === "col")) return false;
    const compared = comparisonAffinity(exprAffinity(column), exprAffinity(value));
    return compared === null || (compared === "TEXT" ? column.affinity === "TEXT" : isNumericAffinity(column.affinity));
  };
  return side(e.left, e.right) || side(e.right, e.left);
}

/** SQLite が索引を作らないほど行が少ないと、計画だけから分かるか。1 行の集約と、小さい LIMIT。 */
function hasFewRows(plan: LogicalPlan): boolean {
  switch (plan.kind) {
    case "aggregate":
      return !plan.hasGroupBy;
    case "limit":
      return (plan.limit.kind === "literal" && plan.limit.value?.tag === "int" && plan.limit.value.value >= 0n && plan.limit.value.value < 8n) || hasFewRows(plan.input);
    case "project":
    case "filter":
    case "sort":
    case "distinct":
    case "window":
    case "subquery_scan":
      return hasFewRows(plan.input);
    default:
      return false;
  }
}

// ---- 値を先に全部決めてよいか ----

/** SET の値を、`tableId` の行を書き換える前にまとめて評価してよいか。 */
export function valuesFixedBeforeWrites(assignments: readonly Assignment[], tableId: number): boolean {
  const tables = new Set([tableId]);
  if (!assignments.some((a) => exprSeesWrites(a.expr, tables, true))) return true;
  return assignments.length === 1 && unchangedUntilRead(assignments[0]!.expr, assignments[0]!.column.slotIndex, tables);
}

/**
 * 更新する表を読む部分を評価しない行では、列 `slot` に元の値をそのまま入れるか。それなら、その部分を初めて評価するまで表は変わらず、
 * 先にまとめて評価しても同じ中身を見る。`pos = CASE WHEN g = 1 THEN (番号) ELSE pos END` と `pos = coalesce(pos, (最大) + 1)` が当たる。
 */
function unchangedUntilRead(e: BoundExpr, slot: number, tables: Tables): boolean {
  const same = (x: BoundExpr) => x.kind === "col" && !x.outerDepth && x.index === slot;
  const reads = (x: BoundExpr) => someExpr(x, (n) => "query" in n && planReads(n.query, tables));
  const fixedOnceRun = (x: BoundExpr) => !exprSeesWrites(x, tables, true);
  /** どれか 1 つだけを評価する枝。 */
  const branches = (conds: readonly BoundExpr[], results: readonly BoundExpr[]) => {
    const reading = results.filter(reads);
    return !conds.some(reads) && reading.length === 1 && fixedOnceRun(reading[0]!) && results.every((r) => r === reading[0] || same(r));
  };
  if (e.kind === "case" && e.elseExpr)
    return branches([...(e.base ? [e.base] : []), ...e.whens.map((w) => w.cond)], [...e.whens.map((w) => w.result), e.elseExpr]);
  if (e.kind !== "func") return false;
  if (e.name === "iif" && e.args.length === 3) return branches(e.args.slice(0, 1), e.args.slice(1));
  if (e.name !== "coalesce" && e.name !== "ifnull") return false;
  // 左から順に、NULL でない値に当たるまで評価する。
  const at = e.args.findIndex(reads);
  return at >= 0 && e.args.slice(0, at).every(same) && fixedOnceRun(e.args[at]!) && !e.args.slice(at + 1).some(reads);
}

/** `first`: この式は、最初の行で必ず評価される。 */
function exprSeesWrites(e: BoundExpr, tables: Tables, first: boolean): boolean {
  if ("query" in e) {
    if (e.correlated ? planSeesWrites(e.query, tables, first) : !first && planReads(e.query, tables)) return true;
  }
  const always = first ? evaluatedAlways(e) : [];
  let sees = false;
  mapChildExprs(e, (child) => {
    sees ||= exprSeesWrites(child, tables, always.includes(child));
    return child;
  });
  return sees;
}

/** 式が評価されるときに、必ず評価される子。残りは、ほかの子の値によって飛ばされうる。 */
function evaluatedAlways(e: BoundExpr): readonly BoundExpr[] {
  switch (e.kind) {
    case "case":
      return [...(e.base ? [e.base] : []), e.whens[0]!.cond];
    case "between":
      return [e.expr, e.low];
    case "in_list":
      return [e.expr, ...e.list.slice(0, 1)];
    case "binary": {
      const [head, last] = evaluationOrder(e);
      const runsBoth = e.op !== "AND" && e.op !== "OR" && (!nullDecides(e.op) || (head.kind === "literal" && head.value !== null));
      return runsBoth ? [head, last] : [head];
    }
    case "func":
      return LAZY_FUNCS.has(e.name) ? e.args.slice(0, 1) : e.args;
    default: {
      const all: BoundExpr[] = [];
      mapChildExprs(e, (child) => (all.push(child), child));
      return all;
    }
  }
}

/** 計画のどこか (副問い合わせの中も含む) で、表を読むか。 */
const planReads = (plan: LogicalPlan, tables: Tables): boolean => somePlan(plan, (p) => p.kind === "scan" && tables.has(p.tableId));

/** 計画のどこか (副問い合わせの中も含む) に、当てはまる節があるか。 */
const somePlan = (plan: LogicalPlan, test: (p: LogicalPlan) => boolean): boolean =>
  test(plan) || children(plan).some((p) => somePlan(p, test)) || ownExprs(plan).some((e) => someQuery(e, test));
const someQuery = (e: BoundExpr, test: (p: LogicalPlan) => boolean): boolean => someExpr(e, (n) => "query" in n && somePlan(n.query, test));

/** 相関のある副問い合わせの計画。中の式は、行がなければ評価されないので、最初の行で必ず評価されるとは言えない。 */
function planSeesWrites(plan: LogicalPlan, tables: Tables, first: boolean): boolean {
  const once = builtOnce(plan);
  const visit = (p: LogicalPlan): boolean => {
    if (p.kind === "scan" && tables.has(p.tableId)) return true;
    if (p.kind === "subquery_scan" && once.has(p)) return !first && planReads(p, tables);
    return children(p).some(visit) || ownExprs(p).some((e) => exprSeesWrites(e, tables, false));
  };
  return visit(plan);
}

// ---- 1 度だけ作るものを、覚える節に挟む ----

/** 文が書く表。TRIGGER が書く表も含む。 */
function writtenTables(stmt: BoundDml): Tables {
  const tables = new Set<number>();
  const seen = new Set<BoundTrigger>();
  const fired = (triggers: RowTriggers | undefined) => {
    for (const t of triggers ? [...triggers.before, ...triggers.after] : []) {
      if (seen.has(t)) continue;
      seen.add(t);
      for (const { stmt: step } of t.steps) if (step.kind !== "query") visit(step);
    }
  };
  const visit = (s: BoundDml) => {
    tables.add(s.table.tableId);
    fired(s.triggers);
    if (s.kind === "insert") for (const u of s.upserts) fired(u.triggers);
  };
  visit(stmt);
  return tables;
}

/**
 * 1 つの文の、行を書きながら評価する式。1 度だけ作るものがこの文の書く表を読むなら、覚える節に挟む。相関のある副問い合わせは外側の行
 * ごとに計画し直すので、挟まないと、そのたびに作り直して、途中まで書かれた行を見る。
 */
export class RowwiseExprs {
  /** 最初の行を書く前に作っておく節。書く前に評価する部分も読む CTE は、そこで作られた時の中身のまま、行を書く間も読まれる。 */
  readonly prepared: Shared[] = [];
  private tables: Tables | undefined;
  // 束縛器が CTE に付ける番号は 1 から増えるので、負の数はぶつからない。
  private key = 0;
  /** 一時表に書いて読む CTE は、1 度作ったものを分け合う。 */
  private readonly keys = new Map<CteUse, number>();
  /** 文が一時表に書かない CTE は、RETURNING の中だけで分け合う。 */
  private readonly returningKeys = new Map<CteUse, number>();
  /** `SET (a, b) = (SELECT …)` の各列は同じ計画を持つ。1 度だけ直して、同じままにする。 */
  private readonly kept = new Map<LogicalPlan, LogicalPlan>();

  /** `planValues`: UPDATE の値を、最初の行を書く前に全部決めるか。 */
  constructor(
    private readonly stmt: BoundDml,
    private readonly planValues = false,
  ) {}

  set(assignments: readonly BoundAssignment[]): BoundAssignment[] {
    return assignments.map((a) => ({ ...a, expr: this.expr(a.expr, false) }));
  }

  upserts(upserts: readonly BoundUpsertClause[]): BoundUpsertClause[] {
    return upserts.map((u) => ({
      ...u,
      ...(u.assignments ? { assignments: this.set(u.assignments) } : {}),
      ...(u.where ? { where: this.expr(u.where, false) } : {}),
    }));
  }

  returning(): { readonly returning?: BoundReturningSpec } {
    const { returning } = this.stmt;
    return returning ? { returning: { ...returning, exprs: returning.exprs.map((e) => this.expr(e, true)) } } : {};
  }

  /** `nested`: 相関のある副問い合わせの中にある式。 */
  private expr(expr: BoundExpr, returning: boolean, nested = false): BoundExpr {
    if (!exprContainsSubquery(expr)) return expr;
    return mapExpr(expr, (e) => {
      if (!("query" in e)) return e;
      // SQLite は、RETURNING の副問い合わせが FROM で文の表を直に読むなら、相関がなくても行ごとに走らせる。
      const correlated = e.correlated || (returning && readsDirectly(e.query, this.stmt.table.tableId));
      const query = this.plan(e.query, returning, correlated);
      // 相関のある副問い合わせの外にあるものは、式の評価が覚える。
      return { ...e, correlated, query: nested && !correlated ? this.once(query) : query };
    });
  }

  /** `perRow`: 行ごとに走る副問い合わせか。1 度しか走らないなら、ほかの場所と分け合うものだけを挟めばよい。 */
  private plan(plan: LogicalPlan, returning: boolean, perRow: boolean): LogicalPlan {
    let out = this.kept.get(plan);
    if (!out) {
      const once = new Set([...builtOnce(plan)].filter((p) => perRow || (p.cte && p.cte.refs > 1 && materialized(p))));
      const keep = (p: LogicalPlan): LogicalPlan => {
        if (p.kind === "subquery_scan" && once.has(p)) return { ...p, input: this.once(p.input, p) };
        if ("left" in p) return { ...p, left: keep(p.left), right: keep(p.right) };
        return "input" in p ? { ...p, input: keep(p.input) } : p;
      };
      out = mapPlanExprsAtDepth(keep(plan), 0, (e) => this.expr(e, returning, true));
      this.kept.set(plan, out);
    }
    return out;
  }

  /** `from`: FROM の項の中身なら、その項。 */
  private once(input: LogicalPlan, from?: SubqueryScan): LogicalPlan {
    if (!planReads(input, (this.tables ??= writtenTables(this.stmt)))) return input;
    const cte = from && materialized(from) ? from.cte : undefined;
    const shared = cte !== undefined && sharedByStatement(cte);
    const keys = shared ? this.keys : this.returningKeys;
    const known = cte && keys.get(cte);
    const key = known ?? --this.key;
    const node: Shared = { kind: "shared", key, input, always: true, ...(from ? { eager: true as const } : {}), schema: input.schema };
    if (cte && known === undefined) {
      keys.set(cte, key);
      if (shared && this.readsBeforeWrites(cte)) this.prepared.push(node);
    }
    return node;
  }

  /** 文のうち、最初の行を書く前に評価する部分が、CTE を読むか。 */
  private readsBeforeWrites(cte: CteUse): boolean {
    const { stmt } = this;
    const reads = (p: LogicalPlan) => p.kind === "subquery_scan" && p.cte === cte;
    if (stmt.kind === "insert") return stmt.source !== undefined && somePlan(stmt.source, reads);
    const plans = [stmt.targetPlan, ...(stmt.kind === "update" ? [stmt.from] : [])];
    const exprs = [stmt.where, stmt.limit, stmt.offset, ...(stmt.orderBy ?? []).map((o) => o.expr)];
    if (stmt.kind === "update" && this.planValues) exprs.push(...stmt.assignments.map((a) => a.expr));
    return plans.some((p) => p && somePlan(p, reads)) || exprs.some((e) => e && someQuery(e, reads));
  }
}

/** 副問い合わせの (複合なら最後の腕の) FROM に、表がそのまま並んでいるか。 */
function readsDirectly(plan: LogicalPlan, tableId: number): boolean {
  const select = selectOf(plan);
  if ("arms" in select) return readsDirectly(select.arms.at(-1)!, tableId);
  const visit = (p: LogicalPlan): boolean => (p.kind === "scan" ? p.tableId === tableId : p.kind !== "subquery_scan" && children(p).some(visit));
  return visit(select.from);
}

/** 計画の中 (式の中の副問い合わせは除く) の、読まれる前に作っておく節。 */
export function eagerNodes(plan: LogicalPlan): Shared[] {
  if (plan.kind === "shared") return plan.eager ? [plan] : [];
  return children(plan).flatMap(eagerNodes);
}

function children(plan: LogicalPlan): LogicalPlan[] {
  return [
    ...("input" in plan ? [plan.input] : []),
    ...("left" in plan ? [plan.left, plan.right] : []),
    ...("arms" in plan ? plan.arms : []),
  ];
}

/** その節だけが持つ式 (入力の計画の式は含まない)。 */
function ownExprs(plan: LogicalPlan): BoundExpr[] {
  const none: LogicalPlan = { kind: "empty", schema: [] };
  const alone = {
    ...plan,
    ...("input" in plan ? { input: none } : {}),
    ...("left" in plan ? { left: none, right: none } : {}),
    ...("arms" in plan ? { arms: [] } : {}),
  } as LogicalPlan;
  const out: BoundExpr[] = [];
  mapPlanExprsAtDepth(alone, 0, (e) => {
    out.push(e);
    return e;
  });
  return out;
}
