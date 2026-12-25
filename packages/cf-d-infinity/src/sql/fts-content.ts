// 外部コンテンツ表 (`fts5(..., content='t', content_rowid='id')`) の列を、元の表から読む計画。
//
// SQLite は `SELECT T."id", T."a", ... FROM main."t" AS T` を用意し、FTS5 表の列を読むたびに元の表を rowid で引く。
// ここでも同じ文を束縛し、普通の問い合わせと同じ最適化と実行に任せる。元の表は、ビューでも FTS5 表でもよい。
// - MATCH の無い走査は、この計画の射影に置き換える (`scanFtsContent`)。rowid の条件は元の表の主キーまで下りる。
// - MATCH のある走査は、索引で決まった rowid だけを、この計画に `rowid IN (...)` を付けて引く (`ftsContentRowsPlan`)。

import type { TableSchema } from "../contracts/phase1";
import { SqlError, UnsupportedError } from "../errors";
import { ftsQueryTextOf } from "../codec/fts";
import { INT64_MAX, INT64_MIN, asciiFold, sqlInt, sqlNull, sqlReal, type SqlValue } from "../value";
import type { BindState } from "./binder-scope";
import type { BoundExpr } from "./expr-ir";
import { parseSql, type Node } from "./parser";
import { colRefOfOutput, readsFtsIndex, type FtsContentSource, type LogicalPlan, type ScanColumnSpec } from "./plan";

type ScanPlan = Extract<LogicalPlan, { kind: "scan" }>;

/** 列の値を元の表から読む FTS5 表か (contentless は含まない)。 */
export const isExternalContent = (table: TableSchema): boolean => Boolean(table.fts?.content?.table);

/**
 * 表を新しい tableId に替える命令 (`rebuild` と `delete-all`) なら、その名前。それ以外と、この表では誤りになる命令は undefined。
 */
export function ftsRenewalOf(table: TableSchema, command: SqlValue): string | undefined {
  const name = asciiFold(ftsQueryTextOf(command));
  return (name === "delete-all" && table.fts?.content) || (name === "rebuild" && isExternalContent(table)) ? name : undefined;
}

/**
 * TRIGGER の中の作り直しは断る。動いている文と TRIGGER の残りの文は、束縛したときの tableId に書き続けるので、替えた後の索引の
 * 書込が消える。命令が定数なら文を束縛するとき (`CREATE TRIGGER` を含む)、そうでなければ実行するときに、同じ誤りにする。
 */
export const ftsRenewalInTrigger = (command: string): UnsupportedError => new UnsupportedError(`FTS5 '${command}' inside a trigger`);

/** 計画の列 i に出る値のうち、文面で決まるもの。 */
export function constantsAt(plan: LogicalPlan, i: number): SqlValue[] {
  const literals = (exprs: readonly (BoundExpr | undefined)[]) => exprs.flatMap((e) => (e?.kind === "literal" ? [e.value] : []));
  switch (plan.kind) {
    case "values":
      return literals(plan.rows.map((r) => r[i]));
    case "project":
      return literals([plan.exprs[i]]);
    case "compound":
      return [...constantsAt(plan.left, i), ...constantsAt(plan.right, i)];
    default:
      return [];
  }
}

const quoted = (name: string) => `"${name.replaceAll('"', '""')}"`;

const contentSelects = new WeakMap<TableSchema, Node>();
function contentSelect(table: TableSchema): Node {
  let ast = contentSelects.get(table);
  if (!ast) {
    const { table: source, rowid } = table.fts!.content!;
    const columns = [rowid, ...table.columns.map((c) => c.name)].map((c) => `T.${quoted(c)}`);
    ast = parseSql(`SELECT ${columns.join(", ")} FROM ${quoted(source)} AS T`)[0]!;
    contentSelects.set(table, ast);
  }
  return ast;
}

/** 表 `table` の元の表を束縛する。文の CTE は見えない (元の表はスキーマの名前)。 */
export function bindFtsContent(table: TableSchema, state: BindState): FtsContentSource {
  const open = (state.paramCounter.openFtsContents ??= new Set());
  if (open.has(table.tableId)) return { kind: "unreadable", error: new SqlError("recursively defined fts5 content table") };
  open.add(table.tableId);
  try {
    const plan = state.hooks.bindQueryNode(contentSelect(table), state.withCtes(new Map()), []);
    return { kind: "rows", plan, rowid: rowidKind(plan) };
  } catch (error) {
    const source = table.fts!.content!.table;
    // SQLite は元の表を `main` で修飾して引くので、文面にもそれが出る。
    if (error instanceof SqlError && error.message === `no such table: ${source}`) {
      return { kind: "unreadable", error: new SqlError(`no such table: main.${source}`) };
    }
    if (error instanceof SqlError || error instanceof UnsupportedError) return { kind: "unreadable", error };
    throw error;
  } finally {
    open.delete(table.tableId);
  }
}

function rowidKind(plan: LogicalPlan): Extract<FtsContentSource, { kind: "rows" }>["rowid"] {
  if (plan.kind === "project" && plan.input.kind === "scan") {
    const e = plan.exprs[0];
    if (e?.kind === "col" && plan.input.columns[e.index]?.isRowid) return "key";
  }
  return plan.schema[0]!.affinity === "INTEGER" ? "integer" : "other";
}

const literal = (value: Extract<BoundExpr, { kind: "literal" }>["value"]): BoundExpr => ({ kind: "literal", value });

/** 元の表の行を rowid と列の順に返す計画。rowid は、整数の列でなければ SQLite と同じく整数に変換する。 */
export function ftsContentRows(source: FtsContentSource): LogicalPlan {
  if (source.kind === "unreadable") throw source.error;
  if (source.rowid !== "other") return source.plan;
  const { schema } = source.plan;
  const exprs = schema.map((c, i) => colRefOfOutput(i, c));
  exprs[0] = { kind: "cast", expr: exprs[0]!, targetType: "INTEGER", targetAffinity: "INTEGER" };
  return { kind: "project", input: source.plan, exprs, schema: [{ ...schema[0]!, affinity: "INTEGER" }, ...schema.slice(1)] };
}

/** `rowids` の行だけを返す計画。照らし合わせは、元の表の rowid 列の親和性で行う (`T."id" = ?` と同じ)。 */
export function ftsContentRowsPlan(source: FtsContentSource, rowids: readonly bigint[]): LogicalPlan {
  if (source.kind === "unreadable") throw source.error;
  const { plan } = source;
  const predicate: BoundExpr = {
    kind: "in_list",
    expr: colRefOfOutput(0, plan.schema[0]!),
    list: rowids.map((id) => literal(sqlInt(id))),
    negated: false,
  };
  return ftsContentRows({ ...source, plan: { kind: "filter", input: plan, predicate, schema: plan.schema } });
}

/**
 * MATCH の無い走査 `scan` を、元の表の走査に置き換える。出力の列と並びは `scan` と同じ。
 * FTS5 の列は親和性も照合も持たないので、元の表の列の性質は落とす。
 */
export function scanFtsContent(scan: ScanPlan, source: FtsContentSource): LogicalPlan {
  if (source.kind === "unreadable") throw source.error;
  const direct = source.rowid === "other" ? undefined : baseTableScan(scan, source.plan, source.rowid);
  if (direct) return direct;
  let input = source.plan;
  if (source.rowid !== "key") {
    const predicate = isStoredRowid(colRefOfOutput(0, input.schema[0]!));
    input = { kind: "filter", input, predicate, schema: input.schema };
  }
  input = ftsContentRows({ ...source, plan: input });
  const exprs = scan.columns.map((c): BoundExpr => {
    if (c.ftsScore) return unmatchedScore(c);
    if (c.isRowid) return colRefOfOutput(0, input.schema[0]!);
    return { kind: "unary", op: "+", expr: { kind: "col", index: contentPosition(scan, c), affinity: null, collation: "BINARY", name: c.name } };
  });
  return { kind: "project", input, exprs, schema: scan.schema };
}

/** SQLite の走査は `T."id" >= 最小 AND T."id" <= 最大` で、整数でない rowid の行を見せない。 */
function isStoredRowid(id: BoundExpr): BoundExpr {
  const bound = (op: ">=" | "<=", v: bigint): BoundExpr => ({ kind: "binary", op, left: id, right: literal(sqlInt(v)) });
  return { kind: "binary", op: "AND", left: bound(">=", INT64_MIN), right: bound("<=", INT64_MAX) };
}

const unmatchedScore = (c: ScanColumnSpec) => literal(c.ftsScore!.isRank ? sqlNull() : sqlReal(-0.0));
/** 列 `c` の、元の表を読む文の出力での位置 (0 は rowid)。 */
const contentPosition = (scan: ScanPlan, c: ScanColumnSpec) => scan.table.columns.findIndex((t) => t.slotIndex === c.slotIndex) + 1;

/**
 * 元の表が普通の表なら、その表の走査そのものにする。結合と相関の索引引きが、普通の表と同じに効く。
 * 列には FTS5 の列の性質 (BLOB・BINARY) を付けるので、比べ方が変わる索引は選ばれない。部分索引の条件は元の表の親和性で
 * 判定されるので、候補から外す。
 */
function baseTableScan(scan: ScanPlan, content: LogicalPlan, rowid: "key" | "integer"): LogicalPlan | undefined {
  if (content.kind !== "project" || content.input.kind !== "scan" || readsFtsIndex(content.input)) return undefined;
  const base = content.input;
  const columns: ScanColumnSpec[] = [];
  for (const c of scan.columns) {
    if (c.ftsScore) continue;
    const e = content.exprs[c.isRowid ? 0 : contentPosition(scan, c)]!;
    if (e.kind !== "col" || e.outerDepth) return undefined;
    const from = base.columns[e.index]!;
    columns.push(c.isRowid ? { ...from, isRowid: rowid === "key" } : { ...from, name: c.name, affinity: "BLOB", collation: "BINARY", isRowid: false });
  }
  const schema = scan.schema.filter((_, i) => !scan.columns[i]!.ftsScore);
  const at = scan.columns.findIndex((c) => c.isRowid);
  const { ftsMatches: _m, ftsSourceId: _s, ftsContent: _c, ftsReadColumns: _r, ...rest } = scan;
  const plan: LogicalPlan = {
    ...rest,
    tableId: base.tableId,
    tableName: base.tableName,
    table: { ...base.table, indexes: base.table.indexes.filter((i) => i.whereExpr === undefined) },
    columns,
    schema,
    predicates: rowid === "key" || at < 0 ? [] : [isStoredRowid(colRefOfOutput(at, schema[at]!))],
  };
  if (columns.length === scan.columns.length) return plan;
  let next = 0;
  const exprs = scan.columns.map((c) => (c.ftsScore ? unmatchedScore(c) : colRefOfOutput(next, schema[next++]!)));
  return { kind: "project", input: plan, exprs, schema: scan.schema };
}
