// ORDER BY の同じ順位の行の順を、表の主キーで 1 つに決める。
//
// `ORDER BY created_at DESC LIMIT 20` は、created_at の等しい行のどれを先に返すかを決めていない。決めないままにすると、
// 同じ文が読み方で違う行を返す: 索引を前から読む、後ろから読む、Region で上位を選ぶ、Worker で並べ替える、分散問い合わせ。
// そこで、1 つの表を読む ORDER BY の最後に、その表の主キーを暗黙の項として足す。向きは、書かれた最後の項の向きに合わせる
// (最後の項が DESC なら、主キーも鍵の順の逆)。昇順の索引 `(created_at)` の項目は (created_at, 主キー) の順に並ぶので、
// 前から読んでも後ろから読んでも、この順になる。SQLite がその索引を同じ向きに読むときの順でもある。
// SQLite 自身は順を 1 つに決めていない (索引なしで並べ替えるときは、DESC でも主キーの昇順になる)。違いは docs/overview.md に書く。
//
// 足すのは、並べ替えの入力が 1 つの表の行そのものであるとき (射影・条件・導出表・LIMIT・内側の並べ替えを通して、1 つの走査に
// 行き着く)。結合・集約・DISTINCT・UNION・窓関数の出力は 1 つの表の行と 1 対 1 でないので、足さない。FTS5 の表も触らない。
//
// 主キーの列は、文が選んだ列とは別に「比較にだけ使う列」(ScanColumnSpec.orderOnly) として走査に足す。比較にだけ使う列は
// 索引の項目の鍵から読めるので、索引だけで答えていた走査 (`SELECT a FROM t WHERE a > ? ORDER BY a`) は、行を取りに行かない。
//
// 最適化を止めた計画も同じ順になるように、どの書換えよりも前に、束縛したままの計画に掛ける。
// 何度掛けても同じ (主キーがすでに項にあれば、何もしない)。

import { mapExpr, type BoundExpr } from "./expr";
import type { IndexColumnSpec } from "../contracts/phase1";
import { keysThroughProject, trimTo } from "./key-order";
import { colRefOfOutput, mapPlanExprsAtDepth, mapRecursive, readsFtsIndex, type LogicalPlan, type OrderByItem } from "./plan";

type Sort = Extract<LogicalPlan, { kind: "sort" }>;
type Scan = Extract<LogicalPlan, { kind: "scan" }>;

export function passTieOrder(plan: LogicalPlan): LogicalPlan {
  // 式の中の副問い合わせも、非相関化で形が変わる前に決めておく。
  const inSubqueries = (e: BoundExpr): BoundExpr =>
    mapExpr(e, (x) =>
      x.kind === "scalar_subquery" || x.kind === "exists_subquery" || x.kind === "in_subquery" ? { ...x, query: passTieOrder(x.query) } : x,
    );
  return walk(mapPlanExprsAtDepth(plan, 0, inSubqueries));
}

function walk(plan: LogicalPlan): LogicalPlan {
  switch (plan.kind) {
    case "scan":
    case "values":
    case "empty":
    case "working_scan":
      return plan;
    case "recursive":
      return mapRecursive<LogicalPlan>(plan, walk, (e) => e);
    case "join":
    case "compound":
    case "semi_join":
      return { ...plan, left: walk(plan.left), right: walk(plan.right) };
    case "sort":
      return trimTo(tieBroken({ ...plan, input: walk(plan.input) }), plan.schema);
    case "limit": {
      if (plan.input.kind !== "sort") return { ...plan, input: walk(plan.input) };
      // 足した列は LIMIT の上で落とす。LIMIT と並べ替えの間に射影が入ると、上位 n 件の計画 (TopN) にならない。
      const sorted = tieBroken({ ...plan.input, input: walk(plan.input.input) });
      return trimTo({ ...plan, input: sorted, schema: sorted.schema }, plan.schema);
    }
    case "filter":
    case "project":
    case "aggregate":
    case "distinct":
    case "subquery_scan":
    case "shared":
    case "table_func":
    case "window":
      return { ...plan, input: walk(plan.input) };
  }
}

/** 主キーの項を足した並べ替え。足した項の列は、入力の後ろに増える。 */
function tieBroken(sort: Sort): Sort {
  const scan = scanOfRows(sort.input);
  if (!scan) return sort;
  // 書かれた項が主キーの列をその照合で含んでいれば、その列は足さない。全部あれば、順はもう 1 つに決まっている。
  const written = sort.orderBy.map((o) => (o.expr.kind === "col" && !o.expr.outerDepth ? slotOfOutput(sort.input, o.expr.index) : undefined));
  const missing = scan.table.pkColumns.filter((pk) => !sort.orderBy.some((o, i) => written[i] === pk.slotIndex && o.collation === pk.collation));
  if (missing.length === 0) return sort;
  const rows = withKeyColumns(sort.input, missing);
  if (!rows) return sort;
  const reversed = sort.orderBy[sort.orderBy.length - 1]?.dir === "DESC";
  const flip = (key: OrderByItem): OrderByItem => (reversed ? { ...key, dir: key.dir === "ASC" ? "DESC" : "ASC" } : key);
  return { ...sort, input: rows.plan, orderBy: [...sort.orderBy, ...rows.keys.map(flip)], schema: rows.plan.schema };
}

/**
 * 並びの項が、入力の行を 1 つの順に決めているか: 入力が 1 つの表の行そのもので、項がその表の主キーの全列を (主キーの照合で)
 * 含む。項は、入力の列を指す式。
 */
export function keyOrdered(input: LogicalPlan, orderBy: readonly OrderByItem[]): boolean {
  const scan = scanOfRows(input);
  if (!scan) return false;
  const written = orderBy.map((o) => (o.expr.kind === "col" && !o.expr.outerDepth ? slotOfOutput(input, o.expr.index) : undefined));
  return scan.table.pkColumns.every((pk) => orderBy.some((o, i) => written[i] === pk.slotIndex && o.collation === pk.collation));
}

/**
 * 並べ替えが行を 1 つの順に決めているか。このパスを通った並べ替えは、1 つの表を読むものなら必ずそうなっている。
 * そのとき、上の LIMIT が残す行は、どの読み方で評価しても同じである。
 */
export function orderDecidesRows(sort: Sort): boolean {
  return keyOrdered(sort.input, sort.orderBy);
}

/** 計画の出力が 1 つの表の行そのもの (射影・条件・導出表・LIMIT・並べ替えだけを通した走査) なら、その走査。 */
function scanOfRows(plan: LogicalPlan): Scan | null {
  switch (plan.kind) {
    case "scan":
      return plan.table.fts !== undefined || readsFtsIndex(plan) || plan.table.pkColumns.length === 0 ? null : plan;
    case "filter":
    case "limit":
    case "sort":
    case "subquery_scan":
    case "project":
      return scanOfRows(plan.input);
    default:
      return null;
  }
}

/** 出力の列 index が、表の列をそのまま通したものなら、その slot。 */
function slotOfOutput(plan: LogicalPlan, index: number): number | undefined {
  switch (plan.kind) {
    case "scan": {
      const column = plan.columns[index];
      return column && column.ftsScore === undefined ? column.slotIndex : undefined;
    }
    case "filter":
    case "limit":
    case "sort":
    case "subquery_scan":
      return slotOfOutput(plan.input, index);
    case "project": {
      const e = plan.exprs[index];
      return e?.kind === "col" && !e.outerDepth ? slotOfOutput(plan.input, e.index) : undefined;
    }
    default:
      return undefined;
  }
}

/**
 * 走査に主キーの列 `pk` を「比較にだけ使う列」として足し、それを出力まで通した計画と、鍵の順の項。
 * 文が同じ列を選んでいても、別の列として足す: 比較にだけ使う列は索引の項目の鍵から読めるので、索引だけで答える走査のままでいられる。
 * 足した列は元の列の後ろに付くので、途中の節の式が指す位置は変わらない。
 */
function withKeyColumns(plan: LogicalPlan, pk: readonly IndexColumnSpec[]): { plan: LogicalPlan; keys: readonly OrderByItem[] } | null {
  switch (plan.kind) {
    case "scan": {
      const columns = [...plan.columns];
      const schema = [...plan.schema];
      const keys: OrderByItem[] = [];
      for (const key of pk) {
        let at = columns.findIndex((c) => c.slotIndex === key.slotIndex && c.orderOnly);
        if (at < 0) {
          const from = columns.findIndex((c) => c.slotIndex === key.slotIndex && c.ftsScore === undefined);
          if (from < 0) return null;
          at = columns.push({ ...columns[from]!, orderOnly: true }) - 1;
          schema.push(schema[from]!);
        }
        keys.push({ expr: colRefOfOutput(at, schema[at]!), dir: key.dir, collation: key.collation });
      }
      return { plan: { ...plan, columns, schema }, keys };
    }
    case "filter":
    case "limit":
    case "sort": {
      const input = withKeyColumns(plan.input, pk);
      return input && { plan: { ...plan, input: input.plan, schema: input.plan.schema }, keys: input.keys };
    }
    case "subquery_scan": {
      const input = withKeyColumns(plan.input, pk);
      return input && { plan: { ...plan, input: input.plan, schema: [...plan.schema, ...input.plan.schema.slice(plan.schema.length)] }, keys: input.keys };
    }
    case "project": {
      const input = withKeyColumns(plan.input, pk);
      return input && keysThroughProject(plan, input.plan, input.keys);
    }
    default:
      return null;
  }
}
