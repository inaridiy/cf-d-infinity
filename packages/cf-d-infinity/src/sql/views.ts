// VIEW の束縛。カタログが持つのは `CREATE VIEW` の文面だけで、読む文を束縛するたびに、その時点のカタログで中身を束縛し直す。
// 元の表に列が増えたり、表が作り直されたりしても、VIEW の定義を直す必要はない (SQLite と同じ)。
//
// 展開した計画は導出表と同じ subquery_scan になり、最適化の flatten.ts が外側の問い合わせに溶かす。
// 中身は、外側の CTE・外側の問い合わせの列を見ない。文の引数も使えない (CREATE VIEW が断る)。

import type { CatalogSnapshot, ViewSchema } from "../contracts/phase1";
import { SqlError, UnsupportedError } from "../errors";
import { asciiFold, columnAffinity, type Affinity } from "../value";
import { QUERY_BINDER_HOOKS } from "./binder-query";
import { BindState, type NameRecorder } from "./binder-scope";
import type { BoundExpr } from "./expr-ir";
import type { Node } from "./parser";
import { parseSchemaText } from "./schema-text";
import { derivedTableColumns, type LogicalPlan, type OutputColumn } from "./plan";

/** 解いた文面。版をまたいで同じ文面が何度も束縛されるので、文面ごとに 1 度だけ解く。 */
const parsed = new WeakMap<ViewSchema, Node>();
function definition(view: ViewSchema): Node {
  let ast = parsed.get(view);
  if (!ast) parsed.set(view, (ast = parseSchemaText(view.sql)));
  return ast;
}

const viewQuery = (create: Node): Node => create.clauses[0].expr;

/** 名前の重なる列に `:1`・`:2` を付ける (SQLite の sqlite3ColumnsFromExprList)。 */
function uniqueNames(names: readonly string[]): string[] {
  const used = new Set<string>();
  return names.map((name) => {
    let next = name;
    for (let n = 1; used.has(asciiFold(next)); n++) next = `${name.replace(/:\d+$/, "")}:${n}`;
    used.add(asciiFold(next));
    return next;
  });
}

/**
 * VIEW の中身の計画。出力の列の名前は、列の名前の並びがあればそれ、なければ中身の列の名前になる。
 * recorder を渡せば、文面の中の名前が指す表と列を控える (ALTER TABLE の改名が使う)。
 */
export function bindView(view: ViewSchema, state: BindState, recorder?: NameRecorder): LogicalPlan {
  const folded = asciiFold(view.name);
  if (state.views.includes(folded)) throw new SqlError(`view ${view.name} is circularly defined`);
  const create = definition(view);
  const inner = new BindState(state.catalog, state.hooks, new Map(), state.paramCounter, [...state.views, folded], recorder);
  const plan = state.hooks.bindQueryNode(viewQuery(create), inner, []);
  const names = (create.columns?.expr.items as Node[] | undefined)?.map((c) => c.name.name as string);
  if (names && names.length !== plan.schema.length)
    throw new SqlError(`expected ${names.length} columns for '${view.name}' but got ${plan.schema.length}`);
  const unique = uniqueNames(names ?? plan.schema.map((c) => c.name));
  return { ...plan, schema: plan.schema.map((c, i): OutputColumn => ({ ...c, name: unique[i]! })) };
}

/**
 * `CREATE VIEW` を調べる。SQLite は中身の名前を調べず、表がまだなくても作れるので、束縛の誤りは捨てる。D∞ が断る形だけは、
 * 読む文ではなく、作る文で断る (規則 4: 断るのは文の形で決まり、開発のときに分かる)。
 */
export function checkNewView(create: Node, name: string, catalog: CatalogSnapshot): void {
  if ((create.kinds as Node[]).length > 0) throw new UnsupportedError("CREATE TEMP VIEW");
  if (create.paramCount > 0) throw new SqlError("parameters are not allowed in views");
  try {
    bindView({ name, sql: create.schemaSql, schemaRowid: 0 }, new BindState(catalog, QUERY_BINDER_HOOKS));
  } catch (e) {
    if (!(e instanceof SqlError) || e instanceof UnsupportedError) throw e;
  }
}

/** VIEW の列の名前と、`PRAGMA table_info` に出る型の名前。 */
export function viewColumns(view: ViewSchema, catalog: CatalogSnapshot): { name: string; type: string }[] {
  const plan = bindView(view, new BindState(catalog, QUERY_BINDER_HOOKS));
  const columns = derivedTableColumns(plan, undefined);
  return columns.map((c, i) => {
    const declared = declaredType(plan, i);
    // 元の列の宣言が見える親和性と合わなければ、親和性の名前を出す (SQLite の sqlite3SubqueryColumnTypes)。
    const numeric = c.affinity !== null && c.affinity !== "TEXT" && c.affinity !== "BLOB";
    const type = declared && (declared === "NUM" ? numeric : columnAffinity(declared) === c.affinity) ? declared : c.affinity === null ? "" : AFFINITY_NAMES[c.affinity];
    return { name: c.name, type };
  });
}

const AFFINITY_NAMES: Readonly<Record<Affinity, string>> = { INTEGER: "INT", REAL: "REAL", NUMERIC: "NUM", TEXT: "TEXT", BLOB: "BLOB" };

/** 計画の出力の列が表の列そのものなら、その宣言した型。式なら undefined。 */
function declaredType(plan: LogicalPlan, index: number): string | undefined {
  const ofExpr = (input: LogicalPlan, e: BoundExpr | undefined): string | undefined => {
    if (e?.kind === "col") return (e.outerDepth ?? 0) === 0 ? declaredType(input, e.index) : undefined;
    return e?.kind === "scalar_subquery" ? declaredType(e.query, 0) : undefined;
  };
  switch (plan.kind) {
    case "scan": {
      const c = plan.columns[index];
      return c?.columnId === 0 ? "INTEGER" : plan.table.columns.find((t) => t.columnId === c?.columnId)?.declaredType;
    }
    case "values":
      return plan.rows.length > 1 && isCast(plan, index) ? "NUM" : undefined;
    case "empty":
      return undefined;
    case "project":
      return ofExpr(plan.input, plan.exprs[index]);
    case "aggregate": {
      const bare = index - plan.groupBy.length - plan.aggregates.length;
      return ofExpr(plan.input, plan.groupBy[index] ?? plan.bareExprs[bare]);
    }
    case "join": {
      const width = plan.left.schema.length;
      return index < width ? declaredType(plan.left, index) : declaredType(plan.right, index - width);
    }
    case "compound":
      // 最初の項が数への CAST なら、他の項の値は変換されないので、SQLite は NUM と出す。
      return isCast(plan.left, index) ? "NUM" : declaredType(plan.left, index);
    case "semi_join":
      return declaredType(plan.left, index);
    case "window":
      return index < plan.input.schema.length ? declaredType(plan.input, index) : undefined;
    case "filter":
    case "sort":
    case "limit":
    case "distinct":
    case "subquery_scan":
      return declaredType(plan.input, index);
  }
}

/** SELECT か VALUES の、index 番目に書いた式が CAST か。複合 SELECT なら、最初の項について答える。 */
function isCast(plan: LogicalPlan, index: number): boolean {
  switch (plan.kind) {
    case "project":
      return plan.exprs[index]?.kind === "cast";
    case "values":
      return plan.rows[0]?.[index]?.kind === "cast";
    case "compound":
      return isCast(plan.left, index);
    case "sort":
    case "limit":
    case "distinct":
      return isCast(plan.input, index);
    default:
      return false;
  }
}
