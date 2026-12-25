// TRIGGER の束縛。カタログが持つのは `CREATE TRIGGER` の文面だけで、書く文を束縛するたびに、その時点のカタログで引く (VIEW と同じ)。
//
// 本体の文は、ふつうの INSERT・UPDATE・DELETE・SELECT として束縛する。OLD.x と NEW.x は文の引数になる: 本体の文ごとに、名指した値だけを
// 並びにし (`refs`)、行ごとに値を入れて実行する。計画の時には値が決まっているので、`WHERE id = NEW.x` は、手で書いた
// `WHERE id = ?` と同じ道で主キーや索引を引く。比較で使う照合だけは、元の列のものを残す (`derived_col`)。
//
// 名前は、本体が初めて使われるときに引く。表のない本体も作れて、書く文のほうが誤りになる (SQLite と同じ)。

import type { CatalogSnapshot, TableSchema, TriggerSchema } from "../contracts/phase1";
import { SqlError, UnsupportedError } from "../errors";
import { asciiFold } from "../value";
import { bindDeleteStmt, bindInsertStmt, bindUpdateStmt } from "./binder-dml";
import { QUERY_BINDER_HOOKS, bindQueryNode } from "./binder-query";
import { BindState, bindExpr, unwrapSchemaObject, type NameRecorder, type TriggerScope } from "./binder-scope";
import type { BoundExpr } from "./expr-ir";
import type { Node } from "./parser";
import type { BoundTrigger, BoundTriggerStep, ConflictAction, RowTriggers, TriggerValueRef } from "./plan";
import { nameNode, parseSchemaText } from "./schema-text";

export type TriggerEvent = "INSERT" | "UPDATE" | "DELETE";
export type TriggerTime = "BEFORE" | "AFTER" | "INSTEAD OF";

/** 文面から読んだ TRIGGER の形。 */
interface TriggerDefinition {
  readonly time: TriggerTime;
  readonly event: TriggerEvent;
  /** `UPDATE OF` の列。なければ undefined。 */
  readonly columns?: readonly Node[];
  /** `ON` の表か VIEW の名前。 */
  readonly target: Node;
  readonly when?: Node;
  readonly steps: readonly Node[];
}

function definitionOf(create: Node): TriggerDefinition {
  const time = create.timeKw === undefined ? "BEFORE" : Array.isArray(create.timeKw) ? "INSTEAD OF" : (String(create.timeKw.name).toUpperCase() as TriggerTime);
  return {
    time,
    event: String(create.event.eventKw.name).toUpperCase() as TriggerEvent,
    ...(create.event.columns ? { columns: create.event.columns.items as Node[] } : {}),
    target: create.target.table,
    when: (create.clauses as Node[]).find((c) => c.type === "when_clause")?.expr,
    steps: (create.body.program.statements as Node[]).filter((s) => s.type !== "empty"),
  };
}

/** 解いた文面。版をまたいで同じ文面が何度も束縛されるので、文面ごとに 1 度だけ解く。 */
const parsed = new WeakMap<TriggerSchema, TriggerDefinition>();
function definition(trigger: TriggerSchema): TriggerDefinition {
  let def = parsed.get(trigger);
  if (!def) parsed.set(trigger, (def = definitionOf(parseSchemaText(trigger.sql))));
  return def;
}

const syntaxError = (at: string): SqlError => new SqlError(`near "${at}": syntax error`);

/** 本体の文に書けないものを、SQLite と同じ文言で断る。SQLite では構文で決まるので、作る文が誤りになる。 */
function checkStep(step: Node): void {
  if (step.type === "select_stmt" || step.type === "compound_select_stmt") return;
  const clauses = step.clauses as Node[];
  const clause = (type: string) => clauses.find((c) => c.type === type);
  const verb = step.type === "insert_stmt" ? String(clause("insert_clause")!.insertKw.name) : step.type === "update_stmt" ? "UPDATE" : "DELETE";
  if (clause("with_clause")) throw syntaxError(verb.toUpperCase());
  let target: Node = clause("insert_clause")?.table ?? (clause("update_clause") ?? clause("delete_clause"))!.tables.items[0];
  const indexed = target.type === "indexed_table" ? "INDEXED BY" : target.type === "not_indexed_table" ? "NOT INDEXED" : undefined;
  if (indexed) target = target.table;
  if (target.type === "alias") throw syntaxError("AS");
  if (target.type === "member_expr")
    throw new SqlError("qualified table names are not allowed on INSERT, UPDATE, and DELETE statements within triggers");
  if (indexed) throw new SqlError(`the ${indexed} clause is not allowed on UPDATE or DELETE statements within triggers`);
  if (clause("default_values")) throw syntaxError("DEFAULT");
  if (clause("order_by_clause")) throw syntaxError("ORDER");
  if (clause("limit_clause")) throw syntaxError("LIMIT");
  if (clause("returning_clause")) throw new SqlError("cannot use RETURNING in a trigger");
}

/** `OLD.x` と `NEW.x` の値の並び。引数の番号は、初めて名指した順に付ける。 */
class RowValues implements TriggerScope {
  readonly refs: TriggerValueRef[] = [];
  constructor(
    private readonly event: TriggerEvent,
    private readonly table: TableSchema,
  ) {}

  resolve(qualifier: string, name: string): ReturnType<TriggerScope["resolve"]> {
    const row = asciiFold(qualifier);
    if ((row !== "old" || this.event === "INSERT") && (row !== "new" || this.event === "DELETE")) return undefined;
    const { table } = this;
    const folded = asciiFold(name);
    const column = table.columns.find((c) => asciiFold(c.name) === folded);
    const isRowid = !column && table.rowidMode !== "without_rowid" && ["rowid", "_rowid_", "oid"].includes(folded);
    if (!column && !isRowid) return undefined;
    const slot = column?.slotIndex ?? table.pkColumns[0]!.slotIndex;
    const isIntegerKey = table.rowidMode !== "without_rowid" && slot === table.pkColumns[0]!.slotIndex;
    let index = this.refs.findIndex((r) => r.row === row && r.slot === slot);
    if (index < 0) index = this.refs.push({ row: row as "old" | "new", slot }) - 1;
    // SQLite では、OLD と NEW の列は照合だけを持ち、親和性を持たない (rowid を除く)。
    const expr: BoundExpr = {
      kind: "derived_col",
      expr: { kind: "param", index },
      affinity: isIntegerKey ? "INTEGER" : null,
      collation: column?.collation ?? "BINARY",
    };
    return { expr, source: { tableId: table.tableId, columnId: column?.columnId ?? table.pkColumns[0]!.columnId, named: false } };
  }
}

/** 本体の文 1 つを束縛する。override は、TRIGGER を動かした文の OR 句で、本体の文の OR 句に勝つ。 */
function bindStep(step: Node, state: BindState, override: ConflictAction | undefined): BoundTriggerStep["stmt"] {
  switch (step.type) {
    case "insert_stmt":
      return bindInsertStmt(step, state, override);
    case "update_stmt":
      return bindUpdateStmt(step, state, override);
    case "delete_stmt":
      return bindDeleteStmt(step, state);
    default:
      return { kind: "query", plan: bindQueryNode(step, state, []) };
  }
}

function bindBody(
  def: TriggerDefinition,
  table: TableSchema,
  catalog: CatalogSnapshot,
  override: ConflictAction | undefined,
  names?: NameRecorder,
): Pick<BoundTrigger, "when" | "steps"> {
  const bound = <T>(bind: (state: BindState) => T): { value: T; refs: readonly TriggerValueRef[] } => {
    const values = new RowValues(def.event, table);
    return { value: bind(new BindState(catalog, QUERY_BINDER_HOOKS, new Map(), undefined, [], names, values)), refs: values.refs };
  };
  const when = def.when && bound((state) => bindExpr(def.when!, { columns: [], rowidSources: [], outerScopes: [] }, state, { allowAgg: false }));
  const steps = def.steps.map((step) => {
    const { value, refs } = bound((state) => bindStep(step, state, override));
    return { stmt: value, refs };
  });
  return { ...(when ? { when: { expr: when.value, refs: when.refs } } : {}), steps };
}

/** 版ごとの、束縛の済んだ TRIGGER。鍵は名前と、動かした文の OR 句。互いに動かし合う TRIGGER は、輪になって互いを指す。 */
const programs = new WeakMap<CatalogSnapshot, Map<string, BoundTrigger>>();

function program(trigger: TriggerSchema, table: TableSchema, catalog: CatalogSnapshot, override: ConflictAction | undefined): BoundTrigger {
  let known = programs.get(catalog);
  if (!known) programs.set(catalog, (known = new Map()));
  const key = `${override ?? ""}:${trigger.name}`;
  const found = known.get(key);
  if (found) return found;
  const bound: { -readonly [K in keyof BoundTrigger]: BoundTrigger[K] } = { name: trigger.name, steps: [] };
  known.set(key, bound);
  try {
    Object.assign(bound, bindBody(definition(trigger), table, catalog, override));
  } catch (e) {
    // 束縛の途中のものを指す TRIGGER が残り得るので、この版の分は全て作り直させる。
    programs.delete(catalog);
    throw e;
  }
  return bound;
}

/**
 * 表 table への event で動く TRIGGER。1 つもなければ undefined。assigned は UPDATE の SET の列の名前。
 * 同じ出来事の TRIGGER は新しいものから動かす。SQLite は順を決めていないが、実際にはこの順で動く。
 */
export function rowTriggers(
  table: TableSchema,
  event: TriggerEvent,
  state: BindState,
  override: ConflictAction | undefined,
  assigned?: readonly string[],
): RowTriggers | undefined {
  // 名前を控えるだけの束縛 (ALTER TABLE と CREATE TRIGGER の検査) では、書き先の表の TRIGGER までは辿らない。
  if (state.names) return undefined;
  const { catalog } = state;
  const fired = (catalog.triggers ?? []).filter((t) => {
    if (t.tableId !== table.tableId) return false;
    const def = definition(t);
    if (def.event !== event) return false;
    return !assigned || !def.columns || def.columns.some((c) => assigned.some((a) => asciiFold(a) === asciiFold(c.name as string)));
  });
  if (fired.length === 0) return undefined;
  const ordered = fired.sort((a, b) => b.schemaRowid - a.schemaRowid);
  const at = (time: TriggerTime) => ordered.filter((t) => definition(t).time === time).map((t) => program(t, table, catalog, override));
  return { before: at("BEFORE"), after: at("AFTER") };
}

const NO_NAMES: NameRecorder = { column: () => {}, table: () => {}, sourceOf: () => undefined };

/** `CREATE TRIGGER` を調べ、カタログに加える定義にする。表の有無と種類は、版の決まる `mutate` が見る。 */
export function bindCreateTrigger(create: Node, catalog: CatalogSnapshot): { name: string; tableName: string; time: TriggerTime; sql: string } {
  if (create.kind) throw new UnsupportedError("CREATE TEMP TRIGGER");
  const { name } = unwrapSchemaObject(create.name);
  const def = definitionOf(create);
  for (const step of def.steps) checkStep(step);
  if (create.paramCount > 0) throw new SqlError("trigger cannot use variables");
  const { name: tableName } = unwrapSchemaObject(def.target);
  const table = catalog.tablesByFoldedName.get(asciiFold(tableName));
  if (table && !table.fts) {
    try {
      bindBody(def, table, catalog, undefined, NO_NAMES);
    } catch (e) {
      // SQLite は本体の名前を調べない。D∞ が断る形だけは、書く文ではなく、作る文で断る (規則 4)。
      if (!(e instanceof SqlError) || e instanceof UnsupportedError) throw e;
    }
  }
  return { name, tableName, time: def.time, sql: create.schemaSql as string };
}

/** TRIGGER の文面の中の名前が指す表と列を控える (ALTER TABLE が使う)。読めない本体なら SqlError を投げる。 */
export function bindTriggerNames(trigger: TriggerSchema, catalog: CatalogSnapshot, names: NameRecorder): void {
  const def = definition(trigger);
  const table = catalog.tablesById.get(trigger.tableId!)!;
  names.table(nameNode(def.target), table.tableId);
  // UPDATE OF の列は、なくても誤りにならない。
  for (const id of def.columns ?? []) {
    const column = table.columns.find((c) => asciiFold(c.name) === asciiFold(id.name as string));
    if (column) names.column(id, { tableId: table.tableId, columnId: column.columnId, named: false });
  }
  bindBody(def, table, catalog, undefined, names);
}
