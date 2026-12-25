// JSON の印 (SqlText.json) を、導出表・CTE の境で消す計画の書き換え。
//
// SQLite の印は値に付いて式の中を流れるが、副問い合わせの列を越えない。`SELECT json_array(x) FROM (SELECT json(a) x FROM t)` の
// x はただの文字列として引用される。実行時に境を知る手段はない (導出表は計画の書き換えで消える) ので、束縛のときに、
// 印を持ち得る列だけを、印を外す関数で包む。持ち得ない列は包まないので、索引や押し下げの判断は変わらない。
//
// スカラー副問い合わせ (`json_array((SELECT json(a) FROM t))`) の印は残る。ただし値を一時表に書いて並べ替えると消える。SQLite が
// 並べ替えるかは索引に依るので、文とスキーマから同じ判断をする (dropSortedSubtype)。
//
// 導出表には例外が 1 つある。json_each の value をそのまま出す導出表は、SQLite が外側に溶かし込むので印が残る。並べ替え・重複の除去・
// グループ化があると、値を一時表に書くので消える。

import { someExpr, type BoundExpr } from "./expr-ir";
import { JSON_EACH_VALUE, JSON_SUBTYPE_FUNCS, PLAIN_TEXT_FUNC } from "./json";
import type { LogicalPlan } from "./plan";

const none = (): boolean => false;

/** 式の結果に印が付き得るか。input は入力の列に付き得るか。 */
export function exprMayCarryJson(e: BoundExpr, input: (index: number) => boolean): boolean {
  const go = (x: BoundExpr): boolean => exprMayCarryJson(x, input);
  switch (e.kind) {
    case "literal":
      return e.value !== null && e.value.tag === "text" && e.value.json === true;
    case "col":
      return (e.outerDepth ?? 0) === 0 && input(e.index);
    case "collate":
    case "cast":
      return go(e.expr);
    case "unary":
      return e.op === "+" && go(e.expr);
    case "binary":
      return e.op === "->";
    case "case":
      return e.whens.some((w) => go(w.result)) || (e.elseExpr !== undefined && go(e.elseExpr));
    case "func":
      if (e.name === PLAIN_TEXT_FUNC) return false;
      return JSON_SUBTYPE_FUNCS.has(e.name) || e.args.some(go);
    case "scalar_subquery":
      return columnsMayCarryJson(e.query)(0);
    default:
      return false;
  }
}

/** 計画の出力の列に、印が付き得るか。 */
function columnsMayCarryJson(plan: LogicalPlan): (index: number) => boolean {
  switch (plan.kind) {
    case "scan":
    case "empty":
    // 再帰する CTE の行は待ち行列 (SQLite では一時表) を通るので、印は残らない (dropJsonSubtype が入れる前に消す)。
    case "recursive":
    case "working_scan":
      return none;
    case "values":
      return (i) => plan.rows.some((r) => r[i] !== undefined && exprMayCarryJson(r[i]!, none));
    case "filter":
    case "sort":
    case "limit":
    case "distinct":
    case "subquery_scan":
    case "shared":
      return columnsMayCarryJson(plan.input);
    case "project": {
      const input = columnsMayCarryJson(plan.input);
      return (i) => plan.exprs[i] !== undefined && exprMayCarryJson(plan.exprs[i]!, input);
    }
    case "join": {
      const left = columnsMayCarryJson(plan.left);
      const right = columnsMayCarryJson(plan.right);
      const width = plan.left.schema.length;
      return (i) => (i < width ? left(i) : right(i - width));
    }
    case "semi_join":
      return columnsMayCarryJson(plan.left);
    case "aggregate": {
      const input = columnsMayCarryJson(plan.input);
      const aggAt = plan.groupBy.length;
      const bareAt = aggAt + plan.aggregates.length;
      return (i) => {
        if (i < aggAt) return exprMayCarryJson(plan.groupBy[i]!, input);
        if (i >= bareAt) return plan.bareExprs[i - bareAt] !== undefined && exprMayCarryJson(plan.bareExprs[i - bareAt]!, input);
        const call = plan.aggregates[i - aggAt]!;
        if (JSON_SUBTYPE_FUNCS.has(call.func)) return true;
        return (call.func === "min" || call.func === "max") && call.args.some((a) => exprMayCarryJson(a, input));
      };
    }
    case "compound": {
      const left = columnsMayCarryJson(plan.left);
      const right = columnsMayCarryJson(plan.right);
      return (i) => left(i) || right(i);
    }
    case "table_func": {
      const input = columnsMayCarryJson(plan.input);
      const width = plan.input.schema.length;
      return (i) => (i < width ? input(i) : plan.columns[i - width] === JSON_EACH_VALUE);
    }
    case "window": {
      const input = columnsMayCarryJson(plan.input);
      const width = plan.input.schema.length;
      return (i) => (i < width ? input(i) : JSON_SUBTYPE_FUNCS.has(plan.calls[i - width]!.func));
    }
  }
}

const plain = (e: BoundExpr): BoundExpr => ({ kind: "func", name: PLAIN_TEXT_FUNC, args: [e] });

/**
 * 計画の出力の印を消す。stored は、値が一時表に書かれる形 (並べ替えなど) の下にいるか。
 * そうでなければ、列をそのまま出すだけの式の印は残す。
 */
export function dropJsonSubtype(plan: LogicalPlan, stored = false): LogicalPlan {
  switch (plan.kind) {
    case "values":
      return { ...plan, rows: plan.rows.map((r) => r.map((e) => (exprMayCarryJson(e, none) ? plain(e) : e))) };
    case "limit":
    case "filter":
      return withInput(plan, dropJsonSubtype(plan.input, stored));
    case "sort":
    case "distinct":
      return withInput(plan, dropJsonSubtype(plan.input, true));
    case "compound": {
      const inTable = stored || plan.op !== "UNION ALL";
      const left = dropJsonSubtype(plan.left, inTable);
      const right = dropJsonSubtype(plan.right, inTable);
      return left === plan.left && right === plan.right ? plan : { ...plan, left, right };
    }
    case "recursive":
      return { ...plan, input: dropJsonSubtype(plan.input, true), arms: plan.arms.map((a) => dropJsonSubtype(a, true)) };
    case "project": {
      // 並べ替えに使っただけの列を落とす射影は、下の並べ替えの出力をそのまま出す。
      const below = plan.input.kind === "limit" ? plan.input.input.kind : plan.input.kind;
      if (below === "sort" || below === "distinct") return withInput(plan, dropJsonSubtype(plan.input, true));
      const input = columnsMayCarryJson(plan.input);
      const grouped = below === "aggregate" || below === "window" || (plan.input.kind === "filter" && plan.input.input.kind === "aggregate");
      let changed = false;
      const exprs = plan.exprs.map((e) => {
        if (!exprMayCarryJson(e, input)) return e;
        if (e.kind === "col" && !stored && !grouped) return e;
        changed = true;
        return plain(e);
      });
      return changed ? { ...plan, exprs } : plan;
    }
    default:
      return plan;
  }
}

/**
 * スカラー副問い合わせの出力の印を、値が並べ替えの一時表を通るときだけ消す。
 * 並びが主キーか索引から出るなら、SQLite は並べ替えず、印は残る。SQLite がどの索引を選ぶかは費用の見積もりにも依るので、
 * 絞り込みと並びが別々の索引を求める文では、判断が食い違うことがある (json(...) で包めば、どちらでも同じになる)。
 */
export function dropSortedSubtype(plan: LogicalPlan): LogicalPlan {
  switch (plan.kind) {
    case "limit":
      return withInput(plan, dropSortedSubtype(plan.input));
    case "project":
      return plan.input.kind === "limit" || plan.input.kind === "sort" ? withInput(plan, dropSortedSubtype(plan.input)) : plan;
    case "sort":
      return orderComesFromKey(plan) ? plan : dropJsonSubtype(plan);
    case "compound":
      return plan.op === "UNION ALL" ? plan : dropJsonSubtype(plan);
    default:
      return plan;
  }
}

/** 1 つの表の行を、主キーか索引の順に読めば、この並びになるか。等値で決まる列は、並びの中のどこにあってもよい。 */
function orderComesFromKey(sort: Extract<LogicalPlan, { kind: "sort" }>): boolean {
  const project = sort.input;
  if (project.kind !== "project") return false;
  const fixed = new Set<number>();
  let source = project.input;
  while (source.kind === "filter") {
    collectFixedColumns(source.predicate, fixed);
    source = source.input;
  }
  if (source.kind !== "scan") return false;
  const scan = source;
  const columnIdOf = (e: BoundExpr | undefined): number | undefined =>
    e?.kind === "col" && (e.outerDepth ?? 0) === 0 ? scan.columns[e.index]?.columnId : undefined;
  const fixedIds = new Set([...fixed].map((i) => scan.columns[i]?.columnId));
  const pk = scan.table.pkColumns;
  const isFixed = (key: typeof pk): boolean => key.every((c) => fixedIds.has(c.columnId));
  // 高々 1 行なら、並べ替えそのものがない。
  if (isFixed(pk) || scan.table.indexes.some((x) => x.kind === "unique" && x.whereExpr === undefined && isFixed(x.keyColumns))) return true;
  const terms = sort.orderBy.map((o) => ({
    columnId: columnIdOf(o.expr.kind === "col" ? project.exprs[o.expr.index] : undefined),
    desc: o.dir === "DESC",
    collation: o.collation,
    nulls: o.nulls,
  }));
  if (terms.some((t) => t.columnId === undefined || t.nulls !== undefined)) return false;
  const keys = [pk, ...scan.table.indexes.filter((x) => x.whereExpr === undefined).map((x) => [...x.keyColumns, ...pk])];
  return keys.some((key) => {
    let at = 0;
    let reversed: boolean | undefined;
    for (const t of terms) {
      if (fixedIds.has(t.columnId)) continue;
      while (at < key.length && key[at]!.columnId !== t.columnId && fixedIds.has(key[at]!.columnId)) at++;
      const k = key[at];
      // 主キーまで読み終えたら、残りの項は並びを変えない。
      if (!k) return true;
      if (k.columnId !== t.columnId || k.collation !== t.collation) return false;
      const flip = t.desc !== (k.dir === "DESC");
      if (reversed !== undefined && reversed !== flip) return false;
      reversed = flip;
      at++;
    }
    return true;
  });
}

/** 条件が等値で決める入力の列。 */
function collectFixedColumns(e: BoundExpr, out: Set<number>): void {
  if (e.kind !== "binary") return;
  if (e.op === "AND") {
    collectFixedColumns(e.left, out);
    collectFixedColumns(e.right, out);
  } else if (e.op === "=") {
    for (const [a, b] of [[e.left, e.right], [e.right, e.left]] as const) {
      const isColumn = (x: BoundExpr): boolean => x.kind === "col" && (x.outerDepth ?? 0) === 0;
      if (a.kind === "col" && isColumn(a) && !someExpr(b, isColumn)) out.add(a.index);
    }
  }
}

function withInput<P extends Extract<LogicalPlan, { readonly input: LogicalPlan }>>(plan: P, input: LogicalPlan): P {
  return input === plan.input ? plan : { ...plan, input };
}

