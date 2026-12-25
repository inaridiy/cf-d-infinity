// INSERT … SELECT の元の行を、SQLite が表を読む順に並べる。
//
// 表の本体は主キーのハッシュ (slot16) の順に並ぶので、表を全部読んだ行の順は意味を持たない。SELECT の答えなら順は決まって
// いなくてよいが、INSERT は読んだ順に rowid を振って保存する。`INSERT INTO u (v) SELECT v FROM t` の番号がハッシュの順になると、
// 後から直せない。そこで、ORDER BY のない元の問い合わせに、SQLite で普通に出る順を並べ替えとして書き足す:
// - 表は主キーの順。結合は左の行の順、その中で右の行の順
// - GROUP BY は組の値の順。UNION・INTERSECT・EXCEPT は全部の列の順。UNION ALL は左の腕、右の腕の順
// - 窓関数は、区分と並び順の順。DISTINCT は、最初に出た順
// - ORDER BY の同じ順位の行も、上の順
//
// LIMIT の下には並べ替えを足さない (LIMIT 5 のために表を全部読むことになる)。選ばれた行の間の順だけを決める。

import type { BoundExpr } from "./expr";
import { mapInputCols } from "./flatten";
import { colRefOfOutput, type LogicalPlan, type OrderByItem, type OutputColumn, type PhysicalPlan, type ScanColumnSpec } from "./plan";

interface Exposed {
  /** 元の列の後ろに、並べ替えに使う列を足した計画。 */
  readonly plan: LogicalPlan;
  /** この項で並べれば、SQLite の順になる。undefined なら、出てきた順がすでにその順である (または決められない)。 */
  readonly keys?: readonly OrderByItem[];
}

/** 行の順を決める並べ替えを足した計画。足すものがなければ、元の計画。 */
export function inKeyOrder(plan: LogicalPlan): LogicalPlan {
  return ordered(plan, false);
}

/** 条件で絞った索引の順に行が出る計画か。SQLite もその索引を選べば同じ順になるので、並べ替えない。 */
export function followsNarrowedIndex(plan: PhysicalPlan): boolean {
  switch (plan.kind) {
    case "index_scan":
      return plan.narrowed === true;
    case "index_lookup":
      return true;
    case "coprocessor_scan":
      return followsNarrowedIndex(plan.fallbackPlan);
    case "filter":
    case "project":
    case "limit":
    case "distinct":
    case "table_func":
      return followsNarrowedIndex(plan.input);
    case "hash_join":
    case "index_lookup_join":
    case "nested_loop_join":
      return followsNarrowedIndex(plan.left);
    default:
      return false;
  }
}

function ordered(plan: LogicalPlan, limited: boolean): LogicalPlan {
  const { plan: wide, keys } = expose(plan, limited);
  if (!keys || keys.length === 0) return trimTo(wide, plan.schema);
  return trimTo({ kind: "sort", input: wide, orderBy: keys, schema: wide.schema }, plan.schema);
}


const asc = (index: number, c: OutputColumn, collation = c.collation): OrderByItem => ({ expr: colRefOfOutput(index, c), dir: "ASC", collation });
const isColumn = (e: BoundExpr): e is Extract<BoundExpr, { kind: "col" }> => e.kind === "col" && !e.outerDepth;
/** 項が指す列を、`at` の位置に移す。 */
const moved = (key: OrderByItem, at: (index: number) => number): OrderByItem => ({
  ...key,
  expr: mapInputCols(key.expr, (c) => ({ ...c, index: at(c.index) })),
});

/** 入力の並べ替えの項を、射影の出力の列にする。出力にない項は、後ろに列を足して通す。 */
export function keysThroughProject(
  plan: Extract<LogicalPlan, { kind: "project" }>,
  input: LogicalPlan,
  keys: readonly OrderByItem[],
): { plan: LogicalPlan; keys: OrderByItem[] } {
  const exprs = [...plan.exprs];
  const schema = [...plan.schema];
  const outKeys = keys.map((key): OrderByItem => {
    const { expr } = key;
    const same = isColumn(expr) ? exprs.findIndex((e) => isColumn(e) && e.index === expr.index) : -1;
    const at = same >= 0 ? same : exprs.push(expr) - 1;
    if (same < 0) schema.push(isColumn(expr) ? input.schema[expr.index]! : { name: "", affinity: null, collation: key.collation });
    return { ...key, expr: colRefOfOutput(at, schema[at]!) };
  });
  return { plan: { ...plan, input, exprs, schema }, keys: outKeys };
}

/** 走査の主キーの列を、その表の鍵の順 (向きと照合) の並べ替えの項にする。走査が主キーの列を持たなければ undefined。 */
export function scanKeyOrder(plan: Extract<LogicalPlan, { kind: "scan" }>): OrderByItem[] | undefined {
  const keys: OrderByItem[] = [];
  for (const pk of plan.table.pkColumns) {
    const at = plan.columns.findIndex((c: ScanColumnSpec) => c.slotIndex === pk.slotIndex && c.ftsScore === undefined);
    if (at < 0) return undefined;
    keys.push({ expr: colRefOfOutput(at, plan.schema[at]!), dir: pk.dir, collation: pk.collation });
  }
  return keys;
}

/** 列の足された計画を、元の列だけに戻す。 */
export function trimTo(plan: LogicalPlan, schema: readonly OutputColumn[]): LogicalPlan {
  if (plan.schema.length === schema.length) return plan;
  return { kind: "project", input: plan, exprs: schema.map((c, i) => colRefOfOutput(i, c)), schema };
}

/**
 * 入力に `added` 列が増えた節の、後ろに続く列の位置を直す。節の出力は「入力の列 ++ 節の列」なので、増えた列は間に入る。
 * 射影で「元の列 ++ 増えた列」の並びに戻す。
 */
function restore(plan: LogicalPlan, width: number, added: number, tail: number): { plan: LogicalPlan; at: (index: number) => number } {
  if (added === 0) return { plan, at: (i) => i };
  const from = [
    ...Array.from({ length: width }, (_, i) => i),
    ...Array.from({ length: tail }, (_, i) => width + added + i),
    ...Array.from({ length: added }, (_, i) => width + i),
    ...Array.from({ length: plan.schema.length - width - added - tail }, (_, i) => width + added + tail + i),
  ];
  const schema = from.map((i) => plan.schema[i]!);
  const at = (i: number) => from.indexOf(i);
  return { plan: { kind: "project", input: plan, exprs: from.map((i, k) => colRefOfOutput(i, schema[k]!)), schema }, at };
}

/** 結合の入力の導出表から、ORDER BY を除いた計画。SQLite も、LIMIT のない ORDER BY をここでは捨てる。 */
function unsorted(plan: LogicalPlan): LogicalPlan {
  if (plan.kind === "sort") return plan.input;
  return plan.kind === "subquery_scan" || plan.kind === "project" ? { ...plan, input: unsorted(plan.input) } : plan;
}

function expose(plan: LogicalPlan, limited: boolean): Exposed {
  switch (plan.kind) {
    case "scan":
      return { plan, keys: scanKeyOrder(plan) };
    case "filter": {
      const { plan: input, keys } = expose(plan.input, limited);
      return { plan: { ...plan, input, schema: input.schema }, keys };
    }
    case "limit": {
      const { plan: input, keys } = expose(plan.input, true);
      return { plan: { ...plan, input, schema: input.schema }, keys };
    }
    case "subquery_scan": {
      const { plan: input, keys } = expose(plan.input, limited);
      return { plan: { ...plan, input, schema: [...plan.schema, ...input.schema.slice(plan.schema.length)] }, keys };
    }
    case "project": {
      const { plan: input, keys } = expose(plan.input, limited);
      return keys ? keysThroughProject(plan, input, keys) : { plan: { ...plan, input } };
    }
    case "join": {
      // FULL は、相手のない右の行を最後に出す。鍵の並べ替えでは表せない。
      if (plan.joinType === "FULL") return { plan };
      const left = expose(unsorted(plan.left), limited);
      const right = expose(unsorted(plan.right), limited);
      if (!left.keys) return { plan };
      const width = plan.left.schema.length;
      const added = left.plan.schema.length - width;
      const shift = (i: number) => (i < width ? i : i + added);
      const condition = plan.condition && mapInputCols(plan.condition, (c) => ({ ...c, index: shift(c.index) }));
      const wide: LogicalPlan = {
        ...plan,
        left: left.plan,
        right: right.plan,
        ...(condition ? { condition } : {}),
        // 結合の列の性質 (外部結合で NULL になり得るなど) は、元の schema のものを残す。
        schema: [
          ...plan.schema.slice(0, width),
          ...left.plan.schema.slice(width),
          ...plan.schema.slice(width),
          ...right.plan.schema.slice(plan.right.schema.length),
        ],
      };
      const out = restore(wide, width, added, plan.right.schema.length);
      const start = left.plan.schema.length;
      return { plan: out.plan, keys: [...left.keys.map((k) => moved(k, out.at)), ...(right.keys ?? []).map((k) => moved(k, (i) => out.at(start + i)))] };
    }
    case "table_func": {
      const { plan: input, keys } = expose(plan.input, limited);
      if (!keys) return { plan };
      const width = plan.input.schema.length;
      const added = input.schema.length - width;
      const condition = plan.condition && mapInputCols(plan.condition, (c) => ({ ...c, index: c.index < width ? c.index : c.index + added }));
      const schema = [...plan.schema.slice(0, width), ...input.schema.slice(width), ...plan.schema.slice(width)];
      const out = restore({ ...plan, input, ...(condition ? { condition } : {}), schema }, width, added, plan.schema.length - width);
      // 同じ入力の行から出た行は、関数が出した順のまま残る (並べ替えは安定)。
      return { plan: out.plan, keys: keys.map((k) => moved(k, out.at)) };
    }
    case "window": {
      // 同じ順位の行の番号も入力の順で決まるので、入力を先に並べる。窓が 2 つ以上なら、先に書いた窓の順が外側になる。
      const input = ordered(plan.input, false);
      const byWindow = plan.calls.flatMap(({ spec }) => [
        ...spec.partitionBy.map((expr, i): OrderByItem => ({ expr, dir: "ASC", collation: spec.partitionCollations[i]! })),
        ...spec.orderBy,
      ]);
      return { plan: { ...plan, input }, keys: byWindow };
    }
    case "aggregate":
      return { plan, keys: plan.groupBy.map((_, i) => asc(i, plan.schema[i]!, plan.groupCollations[i]!)) };
    case "sort": {
      if (limited) return { plan };
      const { plan: input, keys } = expose(plan.input, limited);
      if (!keys) return { plan };
      return { plan: trimTo({ ...plan, input, orderBy: [...plan.orderBy, ...keys], schema: input.schema }, plan.schema) };
    }
    case "distinct": {
      if (limited) return { plan };
      const { plan: input, keys } = expose(plan.input, false);
      if (!keys) return { plan: { ...plan, input: trimTo(input, plan.input.schema) } };
      // 残る行が組の先頭になるように、先に並べる。並べた列は、数えずに持ち上げる。
      const sorted: LogicalPlan = { kind: "sort", input, orderBy: keys, schema: input.schema };
      return { plan: { ...plan, input: sorted, keyCount: plan.keyCount ?? plan.schema.length, schema: input.schema }, keys };
    }
    case "compound":
      if (plan.op !== "UNION ALL") return { plan, keys: plan.schema.map((c, i) => asc(i, c)) };
      return limited ? { plan } : { plan: { ...plan, left: ordered(plan.left, false), right: ordered(plan.right, false) } };
    default:
      return { plan };
  }
}
