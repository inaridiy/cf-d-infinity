// SQL AST → 不変整数 ID ベースの BoundStatement / LogicalPlan バインダ + 規則 4 静的ゲート。
//
// 設計原則:
// - `src/sql/parser.ts` の AST を受け取り、`CatalogSnapshot` に対してすべての表・列・索引を
//   ASCII 限定フォールディング (`asciiFold`) で解決する。
// - `rowidMode` 3 形態 (`ipk` / `hidden_rowid` / `without_rowid`) と暗黙 `rowid`/`_rowid_`/`oid` に対応。
// - 規則 4: 非対応の DDL・構文 (TEMP/VIRTUAL TABLE, TRIGGER, VIEW, ATTACH, GENERATED ALWAYS,
//   CHECK, FOREIGN KEY, OR FAIL/ROLLBACK, Window 関数, 再帰 CTE, RIGHT/FULL JOIN, 部分/式索引等) は
//   行データに一切依存せず AST とスキーマだけで決定的に `UnsupportedError` を返す。
// - 数値リテラルは `node.value` (float64 丸め済み) ではなく `node.text` から直接 BigInt/float64 解析し、
//   64-bit 整数 (`-9223372036854775808` 等) の精度を完全に保つ。

import type { SortDirection } from "../codec/key";
import type {
  CatalogDdlMutation,
  CatalogSnapshot,
  ColumnSchema,
  IndexKind,
  NewColumnSpec,
  NewIndexColumnRef,
  NewInlineIndexSpec,
  RowidMode,
  TableSchema,
} from "../contracts/phase1";
import { SqlError, UnsupportedError } from "../errors";
import {
  INT64_MAX,
  INT64_MIN,
  asciiFold,
  columnAffinity,
  sqlBlob,
  sqlInt,
  sqlNull,
  sqlReal,
  sqlText,
  type Affinity,
  type Collation,
  type SqlValue,
} from "../value";
import {
  KNOWN_SCALAR_FUNCS,
  evalExprSync,
  exprAffinity,
  exprCollation,
  exprHasOuterRef,
  isAggregateFuncName,
  type BoundAggCall,
  type BoundCaseWhen,
  type BoundExpr,
} from "./expr";
import { parseSql, type Node } from "./parser";
import type {
  BoundAssignment,
  BoundDeleteStmt,
  BoundInsertStmt,
  BoundReturningSpec,
  BoundStatement,
  BoundUpdateStmt,
  BoundUpsertClause,
  CompoundOp,
  ConflictAction,
  JoinType,
  LogicalPlan,
  OrderByItem,
  OutputColumn,
  ScanColumnSpec,
} from "./plan";

// ---- 補助ユーティリティ ----

const ROWID_ALIASES = new Set(["rowid", "_rowid_", "oid"]);

function extractKeywords(node: Node): string[] {
  if (!node) return [];
  if (Array.isArray(node)) return node.flatMap(extractKeywords);
  if (typeof node === "string") return [node.toUpperCase()];
  if (node.type === "keyword" && typeof node.name === "string") return [node.name.toUpperCase()];
  return [];
}

function unwrapSchemaObject(node: Node): { schema?: string; name: string } {
  if (node.type === "identifier") return { name: node.name };
  if (node.type === "member_expr") {
    const schema = node.object.name as string;
    const foldedSchema = asciiFold(schema);
    if (foldedSchema === "temp" || foldedSchema === "temporary") {
      throw new UnsupportedError(`TEMP schema "${schema}"`);
    }
    if (foldedSchema !== "main") {
      throw new UnsupportedError(`attached database schema "${schema}"`);
    }
    return { schema, name: node.property.name as string };
  }
  throw new SqlError(`invalid object name node: ${node.type}`);
}

function parseCollationName(raw: string): Collation {
  const folded = asciiFold(raw);
  if (folded === "binary") return "BINARY";
  if (folded === "nocase") return "NOCASE";
  if (folded === "rtrim") return "RTRIM";
  throw new SqlError(`no such collation sequence: ${raw}`);
}

function parseDirection(dirNode: Node | undefined): SortDirection {
  if (!dirNode) return "ASC";
  if (dirNode.type === "sort_direction_desc") return "DESC";
  return "ASC";
}

function extractDeclaredType(dataTypeNode: Node | undefined): {
  declaredType: string;
  hasParams: boolean;
} {
  if (!dataTypeNode) return { declaredType: "", hasParams: false };
  const namePart = dataTypeNode.name;
  const words = Array.isArray(namePart)
    ? namePart.map((w: Node) => String(w.text ?? w.name))
    : [String(namePart.text ?? namePart.name)];
  const base = words.join(" ");
  const hasParams = dataTypeNode.params !== undefined;
  if (!hasParams) return { declaredType: base, hasParams: false };
  const paramItems = dataTypeNode.params.expr.items as Node[];
  const paramsStr = paramItems
    .map((p) => (p.type === "prefix_op_expr" ? `${p.operator}${p.expr.text}` : String(p.text)))
    .join(", ");
  return { declaredType: `${base}(${paramsStr})`, hasParams: true };
}

/** 数値リテラルの生テキストから SQLite 厳密精度 (int64 / float64) の SqlValue を作る。 */
function parseNumberLiteralText(rawText: string, negated = false): SqlValue {
  const cleaned = rawText.replaceAll("_", "");
  if (cleaned.startsWith("0x") || cleaned.startsWith("0X")) {
    const hex = cleaned.slice(2);
    if (hex.length > 16) {
      throw new SqlError(`hex literal too big: ${rawText}`);
    }
    const u = BigInt("0x" + hex);
    const signed = BigInt.asIntN(64, u);
    if (!negated) return sqlInt(signed);
    if (signed === INT64_MIN) return sqlReal(9223372036854775808.0);
    return sqlInt(-signed);
  }
  const hasFloatMarker =
    cleaned.includes(".") || cleaned.includes("e") || cleaned.includes("E");
  if (!hasFloatMarker) {
    // 先頭ゼロを省いて桁数検査
    let p = 0;
    while (p < cleaned.length && cleaned.charCodeAt(p) === 48) p++;
    if (p === cleaned.length) return sqlInt(0n);
    if (cleaned.length - p <= 19) {
      const mag = BigInt(cleaned.slice(p));
      if (negated) {
        const v = -mag;
        if (v >= INT64_MIN && v <= INT64_MAX) return sqlInt(v);
      } else if (mag <= INT64_MAX) {
        return sqlInt(mag);
      }
    }
    const f = Number(cleaned);
    return sqlReal(negated ? -f : f);
  }
  const f = Number(cleaned);
  return sqlReal(negated ? -f : f);
}

function parseConflictAction(
  orActionNode: Node | undefined,
  isReplaceStmt = false,
): ConflictAction {
  if (isReplaceStmt) return "REPLACE";
  if (!orActionNode) return "ABORT";
  const kw = String(orActionNode.actionKw?.name ?? "").toUpperCase();
  switch (kw) {
    case "ABORT":
      return "ABORT";
    case "IGNORE":
      return "IGNORE";
    case "REPLACE":
      return "REPLACE";
    case "FAIL":
    case "ROLLBACK":
      throw new UnsupportedError(`ON CONFLICT ${kw}`);
    default:
      throw new SqlError(`unknown conflict action: ${kw}`);
  }
}

function rejectUnsupportedConstraintOnConflict(clauses: readonly Node[] | undefined): void {
  if (!clauses || clauses.length === 0) return;
  for (const cl of clauses) {
    if (cl.type === "on_conflict_clause") {
      const res = String(cl.resolutionKw?.name ?? "").toUpperCase();
      if (res !== "ABORT") {
        throw new UnsupportedError(`column/table constraint ON CONFLICT ${res}`);
      }
    }
  }
}

// ---- スコープ管理 ----

interface ScopeColumn {
  readonly tableAlias: string; // folded (空文字は所属表なし)
  readonly origTableName?: string;
  readonly colName: string; // folded
  readonly origColName: string;
  readonly index: number;
  readonly affinity: Affinity;
  readonly collation: Collation;
  readonly hiddenFromStar?: boolean;
}

interface RowidSource {
  readonly tableAlias: string; // folded
  readonly hasCollision: boolean;
  /** 呼び出すと該当 Scan ノードの hidden rowid 列を実体化し、現在の FROM 行内のインデックスを返す。 */
  readonly materialize: () => number;
}

interface BindScope {
  readonly columns: ScopeColumn[];
  readonly rowidSources: RowidSource[];
  readonly outerScopes: readonly BindScope[];
}

/** パラメータ割当・CTE・相関フラグを共有するバインダ状態。 */
class BindState {
  nextParamIdx = 0;
  readonly namedParams = new Map<string, number>();

  constructor(
    readonly catalog: CatalogSnapshot,
    readonly ctes: Map<string, LogicalPlan> = new Map(),
  ) {}

  allocParam(text: string): { index: number; name?: string } {
    if (text === "?") {
      return { index: this.nextParamIdx++ };
    }
    if (text.startsWith("?")) {
      const num = Number.parseInt(text.slice(1), 10);
      if (!Number.isInteger(num) || num < 1) {
        throw new SqlError(`invalid parameter index: ${text}`);
      }
      const idx = num - 1;
      if (idx + 1 > this.nextParamIdx) this.nextParamIdx = idx + 1;
      return { index: idx };
    }
    const existing = this.namedParams.get(text);
    if (existing !== undefined) return { index: existing, name: text };
    const idx = this.nextParamIdx++;
    this.namedParams.set(text, idx);
    return { index: idx, name: text };
  }
}

/** 式の構造的等価性判定 (GROUP BY の式一致検出用)。 */
function exprEquals(a: BoundExpr, b: BoundExpr): boolean {
  if (a.kind !== b.kind) return false;
  switch (a.kind) {
    case "literal": {
      const bv = (b as typeof a).value;
      if (a.value === null || bv === null) return a.value === bv;
      if (a.value.tag !== bv.tag) return false;
      if (a.value.tag === "blob" && bv.tag === "blob") {
        if (a.value.value.length !== bv.value.length) return false;
        for (let i = 0; i < a.value.value.length; i++) {
          if (a.value.value[i] !== bv.value[i]) return false;
        }
        return true;
      }
      return a.value.value === bv.value;
    }
    case "param":
      return a.index === (b as typeof a).index;
    case "col": {
      const bc = b as typeof a;
      return a.index === bc.index && (a.outerDepth ?? 0) === (bc.outerDepth ?? 0);
    }
    case "unary": {
      const bu = b as typeof a;
      return a.op === bu.op && exprEquals(a.expr, bu.expr);
    }
    case "binary": {
      const bb = b as typeof a;
      return a.op === bb.op && exprEquals(a.left, bb.left) && exprEquals(a.right, bb.right);
    }
    case "like": {
      const bl = b as typeof a;
      return (
        a.op === bl.op &&
        a.negated === bl.negated &&
        exprEquals(a.expr, bl.expr) &&
        exprEquals(a.pattern, bl.pattern) &&
        ((a.escape === undefined && bl.escape === undefined) ||
          (a.escape !== undefined && bl.escape !== undefined && exprEquals(a.escape, bl.escape)))
      );
    }
    case "collate": {
      const bc = b as typeof a;
      return a.collation === bc.collation && exprEquals(a.expr, bc.expr);
    }
    case "is_null": {
      const bi = b as typeof a;
      return a.negated === bi.negated && exprEquals(a.expr, bi.expr);
    }
    case "between": {
      const bt = b as typeof a;
      return (
        a.negated === bt.negated &&
        exprEquals(a.expr, bt.expr) &&
        exprEquals(a.low, bt.low) &&
        exprEquals(a.high, bt.high)
      );
    }
    case "in_list": {
      const bl = b as typeof a;
      return (
        a.negated === bl.negated &&
        exprEquals(a.expr, bl.expr) &&
        a.list.length === bl.list.length &&
        a.list.every((item, i) => exprEquals(item, bl.list[i]!))
      );
    }
    case "case": {
      const bc = b as typeof a;
      if ((a.base === undefined) !== (bc.base === undefined)) return false;
      if (a.base && bc.base && !exprEquals(a.base, bc.base)) return false;
      if ((a.elseExpr === undefined) !== (bc.elseExpr === undefined)) return false;
      if (a.elseExpr && bc.elseExpr && !exprEquals(a.elseExpr, bc.elseExpr)) return false;
      if (a.whens.length !== bc.whens.length) return false;
      return a.whens.every(
        (w, i) => exprEquals(w.cond, bc.whens[i]!.cond) && exprEquals(w.result, bc.whens[i]!.result),
      );
    }
    case "cast": {
      const bc = b as typeof a;
      return a.targetAffinity === bc.targetAffinity && exprEquals(a.expr, bc.expr);
    }
    case "func": {
      const bf = b as typeof a;
      return (
        a.name === bf.name &&
        a.args.length === bf.args.length &&
        a.args.every((arg, i) => exprEquals(arg, bf.args[i]!))
      );
    }
    default:
      return false;
  }
}

// ---- DDL バインディング ----

function bindColumnDefinition(colNode: Node): {
  spec: NewColumnSpec;
  isPrimaryKey: boolean;
  pkDir: SortDirection;
  isAutoIncrement: boolean;
  isUnique: boolean;
  isExactIntegerType: boolean;
} {
  const name = colNode.name.name as string;
  const { declaredType, hasParams } = extractDeclaredType(colNode.dataType);
  const affinity = columnAffinity(declaredType);
  const isExactIntegerType = !hasParams && asciiFold(declaredType) === "integer";

  let collation: Collation = "BINARY";
  let notNull = false;
  let defaultValue: SqlValue = null;
  let isPrimaryKey = false;
  let pkDir: SortDirection = "ASC";
  let isAutoIncrement = false;
  let isUnique = false;

  for (const rawC of colNode.constraints as Node[]) {
    const c = rawC.type === "constraint" ? rawC.constraint : rawC;
    switch (c.type) {
      case "constraint_not_null":
        rejectUnsupportedConstraintOnConflict(c.clauses);
        notNull = true;
        break;
      case "constraint_null":
        break;
      case "constraint_collate":
        collation = parseCollationName(c.collation.name);
        break;
      case "constraint_primary_key":
        rejectUnsupportedConstraintOnConflict(c.clauses);
        isPrimaryKey = true;
        pkDir = parseDirection(c.direction);
        break;
      case "constraint_auto_increment":
        isAutoIncrement = true;
        break;
      case "constraint_unique":
        rejectUnsupportedConstraintOnConflict(c.clauses);
        isUnique = true;
        break;
      case "constraint_default": {
        const exprNode = c.expr.type === "paren_expr" ? c.expr.expr : c.expr;
        defaultValue = evalConstantDefault(exprNode, affinity);
        break;
      }
      case "constraint_generated":
        throw new UnsupportedError("GENERATED ALWAYS columns");
      case "constraint_check":
        throw new UnsupportedError("CHECK constraints");
      case "references_specification":
        throw new UnsupportedError("FOREIGN KEY / REFERENCES constraints");
      default:
        throw new UnsupportedError(`column constraint "${c.type}"`);
    }
  }

  return {
    spec: { name, declaredType, affinity, collation, notNull, defaultValue },
    isPrimaryKey,
    pkDir,
    isAutoIncrement,
    isUnique,
    isExactIntegerType,
  };
}

function evalConstantDefault(exprNode: Node, _affinity: Affinity): SqlValue {
  if (exprNode.type === "null_literal") return sqlNull();
  if (exprNode.type === "boolean_literal") return sqlInt(exprNode.value ? 1n : 0n);
  if (exprNode.type === "string_literal") return sqlText(exprNode.value);
  if (exprNode.type === "blob_literal") return sqlBlob(new Uint8Array(exprNode.value));
  if (exprNode.type === "number_literal") return parseNumberLiteralText(exprNode.text, false);
  if (
    exprNode.type === "prefix_op_expr" &&
    (exprNode.operator === "-" || exprNode.operator === "+") &&
    exprNode.expr.type === "number_literal"
  ) {
    return parseNumberLiteralText(exprNode.expr.text, exprNode.operator === "-");
  }
  if (exprNode.type === "identifier") {
    // SQLite は `DEFAULT foo` のような非予約識別子を文字列リテラルとして扱う。
    return sqlText(exprNode.name);
  }
  if (exprNode.type === "func_call" && !exprNode.args) {
    const fn = asciiFold(exprNode.name.name);
    if (fn === "current_date" || fn === "current_time" || fn === "current_timestamp") {
      throw new UnsupportedError(`non-constant DEFAULT ${exprNode.name.name}`);
    }
  }
  // 定数式 (例: DEFAULT (1 + 2)) を純粋評価する。
  const emptyScope: BindScope = { columns: [], rowidSources: [], outerScopes: [] };
  const emptyCatalog: CatalogSnapshot = {
    schemaEpoch: 0,
    tablesById: new Map(),
    tablesByFoldedName: new Map(),
  };
  const bound = bindExpr(exprNode, emptyScope, new BindState(emptyCatalog), { allowAgg: false });
  return evalExprSync(bound, []);
}

function parseIndexedColumnSpec(
  idxSpec: Node,
  colMap: ReadonlyMap<string, NewColumnSpec>,
): NewIndexColumnRef {
  const dir = parseDirection(idxSpec.direction);
  let expr = idxSpec.expr;
  let explicitCollation: Collation | undefined;
  while (expr.type === "paren_expr") expr = expr.expr;
  if (expr.type === "binary_expr" && extractKeywords(expr.operator)[0] === "COLLATE") {
    explicitCollation = parseCollationName(expr.right.name);
    expr = expr.left;
    while (expr.type === "paren_expr") expr = expr.expr;
  }
  if (expr.type !== "identifier") {
    throw new UnsupportedError("expression indexes");
  }
  const col = colMap.get(asciiFold(expr.name));
  if (!col) {
    throw new SqlError(`no such column: ${expr.name}`);
  }
  return {
    columnName: col.name,
    dir,
    collation: explicitCollation ?? col.collation,
  };
}

function bindCreateTable(stmt: Node): CatalogDdlMutation {
  if (stmt.kind) {
    const kw = String(stmt.kind.kindKw?.name ?? "").toUpperCase();
    throw new UnsupportedError(`CREATE ${kw} TABLE`);
  }
  if (stmt.clauses && stmt.clauses.length > 0) {
    throw new UnsupportedError("CREATE TABLE AS SELECT / USING");
  }
  const { name } = unwrapSchemaObject(stmt.name);
  const ifNotExists = Boolean(stmt.ifNotExistsKw);

  let withoutRowid = false;
  if (stmt.options) {
    for (const opt of stmt.options.items as Node[]) {
      const kws = extractKeywords(opt.name);
      if (kws[0] === "WITHOUT" && kws[1] === "ROWID") {
        withoutRowid = true;
      } else if (kws[0] === "STRICT") {
        throw new UnsupportedError("STRICT tables");
      } else {
        throw new UnsupportedError(`table option ${kws.join(" ")}`);
      }
    }
  }

  const elements = stmt.columns.expr.items as Node[];
  const parsedCols: ReturnType<typeof bindColumnDefinition>[] = [];
  const colMap = new Map<string, NewColumnSpec>();
  const colMetaMap = new Map<string, ReturnType<typeof bindColumnDefinition>>();
  const tableConstraints: Node[] = [];

  for (const el of elements) {
    if (el.type === "column_definition") {
      const parsed = bindColumnDefinition(el);
      const folded = asciiFold(parsed.spec.name);
      if (colMap.has(folded)) {
        throw new SqlError(`duplicate column name: ${parsed.spec.name}`);
      }
      parsedCols.push(parsed);
      colMap.set(folded, parsed.spec);
      colMetaMap.set(folded, parsed);
    } else {
      tableConstraints.push(el);
    }
  }

  if (parsedCols.length === 0) {
    throw new SqlError(`table "${name}" must have at least one column`);
  }

  let declaredPk: NewIndexColumnRef[] | null = null;
  let pkAutoIncrement = false;
  const uniqueIndexSpecs: NewInlineIndexSpec[] = [];
  let uniqCounter = 0;

  for (const pc of parsedCols) {
    if (pc.isPrimaryKey) {
      if (declaredPk !== null) {
        throw new SqlError(`table "${name}" has more than one primary key`);
      }
      declaredPk = [
        {
          columnName: pc.spec.name,
          dir: pc.pkDir,
          collation: pc.spec.collation,
        },
      ];
      pkAutoIncrement = pc.isAutoIncrement;
    } else if (pc.isAutoIncrement) {
      throw new SqlError("AUTOINCREMENT is only allowed on an INTEGER PRIMARY KEY");
    }
    if (pc.isUnique) {
      uniqueIndexSpecs.push({
        name: `sqlite_autoindex_${name}_${++uniqCounter}`,
        kind: "unique",
        columns: [
          {
            columnName: pc.spec.name,
            dir: "ASC",
            collation: pc.spec.collation,
          },
        ],
      });
    }
  }

  for (const rawC of tableConstraints) {
    const c = rawC.type === "constraint" ? rawC.constraint : rawC;
    switch (c.type) {
      case "constraint_primary_key": {
        rejectUnsupportedConstraintOnConflict(c.clauses);
        if (declaredPk !== null) {
          throw new SqlError(`table "${name}" has more than one primary key`);
        }
        const items = c.columns.expr.items as Node[];
        declaredPk = items.map((it) => parseIndexedColumnSpec(it, colMap));
        break;
      }
      case "constraint_unique": {
        rejectUnsupportedConstraintOnConflict(c.clauses);
        const items = c.columns.expr.items as Node[];
        const cols = items.map((it) => parseIndexedColumnSpec(it, colMap));
        uniqueIndexSpecs.push({
          name: `sqlite_autoindex_${name}_${++uniqCounter}`,
          kind: "unique",
          columns: cols,
        });
        break;
      }
      case "constraint_check":
        throw new UnsupportedError("CHECK constraints");
      case "constraint_foreign_key":
        throw new UnsupportedError("FOREIGN KEY constraints");
      default:
        throw new UnsupportedError(`table constraint "${c.type}"`);
    }
  }

  // rowidMode 決定 (SQLite 厳密規則)
  let rowidMode: RowidMode;
  let pkColumns: NewIndexColumnRef[] = [];
  const finalUniqueIndexes: NewInlineIndexSpec[] = [...uniqueIndexSpecs];

  if (withoutRowid) {
    if (!declaredPk || declaredPk.length === 0) {
      throw new SqlError(`PRIMARY KEY missing on table ${name}`);
    }
    if (pkAutoIncrement) {
      throw new SqlError("AUTOINCREMENT not allowed on WITHOUT ROWID tables");
    }
    rowidMode = "without_rowid";
    pkColumns = declaredPk;
  } else if (declaredPk && declaredPk.length === 1) {
    const pkCol = declaredPk[0]!;
    const meta = colMetaMap.get(asciiFold(pkCol.columnName))!;
    if (meta.isExactIntegerType && pkCol.dir === "ASC") {
      rowidMode = "ipk";
      pkColumns = [{ columnName: pkCol.columnName, dir: "ASC", collation: "BINARY" }];
    } else {
      if (pkAutoIncrement) {
        throw new SqlError("AUTOINCREMENT is only allowed on an INTEGER PRIMARY KEY");
      }
      rowidMode = "hidden_rowid";
      pkColumns = [];
      // 非 IPK 主キーは hidden_rowid 表上の一意索引として一意性を強制する。
      finalUniqueIndexes.unshift({
        name: `sqlite_autoindex_${name}_pk`,
        kind: "unique",
        columns: declaredPk,
      });
    }
  } else if (declaredPk && declaredPk.length > 1) {
    rowidMode = "hidden_rowid";
    pkColumns = [];
    finalUniqueIndexes.unshift({
      name: `sqlite_autoindex_${name}_pk`,
      kind: "unique",
      columns: declaredPk,
    });
  } else {
    rowidMode = "hidden_rowid";
    pkColumns = [];
  }

  // WITHOUT ROWID 表の PK 列は暗黙に NOT NULL
  const pkFoldedSet =
    rowidMode === "without_rowid"
      ? new Set(pkColumns.map((c) => asciiFold(c.columnName)))
      : new Set<string>();
  const finalColumns: NewColumnSpec[] = parsedCols.map((pc) => {
    if (pkFoldedSet.has(asciiFold(pc.spec.name)) && !pc.spec.notNull) {
      return { ...pc.spec, notNull: true };
    }
    return pc.spec;
  });

  // IPK と完全一致する重複 inline UNIQUE 索引は省く
  const dedupedUniques = finalUniqueIndexes.filter((u) => {
    if (
      rowidMode === "ipk" &&
      u.columns.length === 1 &&
      asciiFold(u.columns[0]!.columnName) === asciiFold(pkColumns[0]!.columnName)
    ) {
      return false;
    }
    return true;
  });

  return {
    kind: "create_table",
    name,
    ifNotExists,
    rowidMode,
    columns: finalColumns,
    pkColumns,
    uniqueIndexes: dedupedUniques,
  };
}

function bindCreateIndex(stmt: Node, catalog: CatalogSnapshot): CatalogDdlMutation {
  if (stmt.clauses && stmt.clauses.length > 0) {
    throw new UnsupportedError("partial indexes (CREATE INDEX ... WHERE)");
  }
  const { name } = unwrapSchemaObject(stmt.name);
  const tableName = stmt.table.name as string;
  const ifNotExists = Boolean(stmt.ifNotExistsKw);
  const isUnique = Boolean(stmt.indexTypeKw);

  const table = catalog.tablesByFoldedName.get(asciiFold(tableName));
  if (!table) {
    throw new SqlError(`no such table: main.${tableName}`);
  }

  const colMap = new Map<string, NewColumnSpec>();
  for (const col of table.columns) {
    colMap.set(asciiFold(col.name), {
      name: col.name,
      declaredType: col.declaredType,
      affinity: col.affinity,
      collation: col.collation,
      notNull: col.notNull,
      defaultValue: col.defaultValue,
    });
  }

  const items = stmt.columns.expr.items as Node[];
  const cols = items.map((it) => parseIndexedColumnSpec(it, colMap));
  if (cols.length === 0) {
    throw new SqlError("index must specify at least one column");
  }

  // 索引種別の自動分類:
  // - UNIQUE は常に "unique" (`u/` 空間でグローバル一意性強制)
  // - 非一意索引は、先頭列がテーブル主キー先頭列 (columnId かつ collation) と一致すれば
  //   同一 slot16 に共置可能な "local" (`d/` 空間)、それ以外は "global" (`g/` 空間)。
  let kind_: IndexKind;
  if (isUnique) {
    kind_ = "unique";
  } else {
    const firstIdxCol = cols[0]!;
    const tableCol = table.columns.find((c) => asciiFold(c.name) === asciiFold(firstIdxCol.columnName))!;
    const pk0 = table.pkColumns[0];
    if (
      table.rowidMode !== "hidden_rowid" &&
      pk0 !== undefined &&
      pk0.columnId === tableCol.columnId &&
      pk0.collation === firstIdxCol.collation
    ) {
      kind_ = "local";
    } else {
      kind_ = "global";
    }
  }

  return {
    kind: "create_index",
    name,
    tableName: table.name,
    ifNotExists,
    kind_,
    columns: cols,
  };
}

function bindAlterTable(stmt: Node): CatalogDdlMutation {
  const { name: tableName } = unwrapSchemaObject(stmt.table);
  const action = stmt.actions.items[0] as Node;
  switch (action.type) {
    case "alter_action_rename":
      return {
        kind: "rename_table",
        oldName: tableName,
        newName: action.newName.name as string,
      };
    case "alter_action_add_column": {
      const parsed = bindColumnDefinition(action.column);
      if (parsed.isPrimaryKey) {
        throw new SqlError("Cannot add a PRIMARY KEY column");
      }
      if (parsed.isUnique) {
        throw new SqlError("Cannot add a UNIQUE column");
      }
      if (parsed.spec.notNull && parsed.spec.defaultValue === null) {
        throw new SqlError("Cannot add a NOT NULL column with default value NULL");
      }
      return {
        kind: "add_column",
        tableName,
        column: parsed.spec,
      };
    }
    case "alter_action_drop_column":
      throw new UnsupportedError("ALTER TABLE DROP COLUMN");
    case "alter_action_rename_column":
      throw new UnsupportedError("ALTER TABLE RENAME COLUMN");
    default:
      throw new UnsupportedError(`ALTER TABLE action "${action.type}"`);
  }
}

// ---- 式バインディング ----

interface BindExprOptions {
  readonly allowAgg: boolean;
  readonly aggCollector?: {
    readonly groupBy: readonly BoundExpr[];
    readonly aggregates: BoundAggCall[];
    readonly bareExprs: BoundExpr[];
    readonly hasAggOrGroup: boolean;
  };
  /** SELECT 出力別名参照 (ORDER BY / GROUP BY 用)。 */
  readonly selectAliases?: ReadonlyMap<
    string,
    { readonly index: number; readonly expr: BoundExpr; readonly col: OutputColumn }
  >;
  readonly preferAliasOverFrom?: boolean;
}

function resolveIdentifierInScope(
  tableQual: string | undefined,
  colName: string,
  scope: BindScope,
): BoundExpr | null {
  const foldedCol = asciiFold(colName);
  const foldedTable = tableQual !== undefined ? asciiFold(tableQual) : undefined;

  const searchOneScope = (sc: BindScope, depth: number): BoundExpr | null => {
    const matches: ScopeColumn[] = [];
    for (const c of sc.columns) {
      if (c.colName !== foldedCol) continue;
      if (foldedTable !== undefined && c.tableAlias !== foldedTable) continue;
      matches.push(c);
    }
    if (matches.length === 1) {
      const m = matches[0]!;
      return {
        kind: "col",
        index: m.index,
        affinity: m.affinity,
        collation: m.collation,
        name: m.origColName,
        ...(depth > 0 ? { outerDepth: depth } : {}),
      };
    }
    if (matches.length > 1) {
      throw new SqlError(
        `ambiguous column name: ${tableQual ? `${tableQual}.${colName}` : colName}`,
      );
    }

    // 暗黙 rowid / _rowid_ / oid の解決 (ユーザー列と衝突していない場合のみ)
    if (ROWID_ALIASES.has(foldedCol)) {
      const rowidMatches = sc.rowidSources.filter(
        (rs) => !rs.hasCollision && (foldedTable === undefined || rs.tableAlias === foldedTable),
      );
      if (rowidMatches.length === 1) {
        const idx = rowidMatches[0]!.materialize();
        return {
          kind: "col",
          index: idx,
          affinity: "INTEGER",
          collation: "BINARY",
          name: colName,
          ...(depth > 0 ? { outerDepth: depth } : {}),
        };
      }
      if (rowidMatches.length > 1) {
        throw new SqlError(
          `ambiguous column name: ${tableQual ? `${tableQual}.${colName}` : colName}`,
        );
      }
    }
    return null;
  };

  const localHit = searchOneScope(scope, 0);
  if (localHit) return localHit;

  for (let d = 0; d < scope.outerScopes.length; d++) {
    const outerHit = searchOneScope(scope.outerScopes[d]!, d + 1);
    if (outerHit) return outerHit;
  }
  return null;
}

function bindExpr(
  node: Node,
  scope: BindScope,
  state: BindState,
  opts: BindExprOptions,
): BoundExpr {
  switch (node.type) {
    case "paren_expr":
      if (node.expr.type === "select_stmt" || node.expr.type === "compound_select_stmt") {
        return bindScalarSubquery(node.expr, scope, state);
      }
      if (node.expr.type === "list_expr") {
        throw new UnsupportedError("row value expressions");
      }
      return bindExpr(node.expr, scope, state, opts);

    case "null_literal":
      return { kind: "literal", value: sqlNull() };

    case "boolean_literal":
      return { kind: "literal", value: sqlInt(node.value ? 1n : 0n) };

    case "number_literal":
      return { kind: "literal", value: parseNumberLiteralText(node.text, false) };

    case "string_literal":
      return { kind: "literal", value: sqlText(node.value) };

    case "blob_literal":
      return { kind: "literal", value: sqlBlob(new Uint8Array(node.value)) };

    case "parameter": {
      const p = state.allocParam(node.text);
      return { kind: "param", index: p.index, ...(p.name ? { name: p.name } : {}) };
    }

    case "identifier": {
      const folded = asciiFold(node.name);
      if (opts.preferAliasOverFrom && opts.selectAliases?.has(folded)) {
        const hit = opts.selectAliases.get(folded)!;
        return {
          kind: "col",
          index: hit.index,
          affinity: hit.col.affinity,
          collation: hit.col.collation,
          name: hit.col.name,
        };
      }
      const resolved = resolveIdentifierInScope(undefined, node.name, scope);
      if (resolved) return resolved;
      if (opts.selectAliases?.has(folded)) {
        const hit = opts.selectAliases.get(folded)!;
        return hit.expr;
      }
      throw new SqlError(`no such column: ${node.name}`);
    }

    case "member_expr": {
      let tableName: string;
      let colName: string;
      if (node.object.type === "member_expr") {
        // s.t.c 形式
        const schema = asciiFold(node.object.object.name);
        if (schema !== "main") {
          throw new UnsupportedError(`schema qualifier "${node.object.object.name}"`);
        }
        tableName = node.object.property.name;
        colName = node.property.name;
      } else {
        tableName = node.object.name;
        colName = node.property.name;
      }
      const resolved = resolveIdentifierInScope(tableName, colName, scope);
      if (resolved) return resolved;
      throw new SqlError(`no such column: ${tableName}.${colName}`);
    }

    case "prefix_op_expr": {
      // EXISTS (SELECT ...)
      const kws = extractKeywords(node.operator);
      if (kws[0] === "EXISTS") {
        const subPlan = bindQueryNode(node.expr.expr, state, [scope, ...scope.outerScopes]);
        return {
          kind: "exists_subquery",
          query: subPlan,
          negated: false,
          correlated: planHasOuterRef(subPlan),
        };
      }
      if (kws[0] === "NOT") {
        const inner = bindExpr(node.expr, scope, state, opts);
        if (inner.kind === "exists_subquery") {
          return { ...inner, negated: !inner.negated };
        }
        return { kind: "unary", op: "NOT", expr: inner };
      }
      const op = node.operator as "-" | "+" | "~";
      // `-9223372036854775808` を正確に INT64_MIN として読む
      if (op === "-" && node.expr.type === "number_literal") {
        return { kind: "literal", value: parseNumberLiteralText(node.expr.text, true) };
      }
      return { kind: "unary", op, expr: bindExpr(node.expr, scope, state, opts) };
    }

    case "postfix_op_expr": {
      const kws = extractKeywords(node.operator);
      const inner = bindExpr(node.expr, scope, state, opts);
      if (kws[0] === "ISNULL") return { kind: "is_null", expr: inner, negated: false };
      if (kws[0] === "NOTNULL" || (kws[0] === "NOT" && kws[1] === "NULL")) {
        return { kind: "is_null", expr: inner, negated: true };
      }
      throw new SqlError(`unknown postfix operator: ${kws.join(" ")}`);
    }

    case "binary_expr": {
      if (typeof node.operator === "string") {
        const op = node.operator === "==" ? "=" : node.operator === "<>" ? "!=" : node.operator;
        const left = bindExpr(node.left, scope, state, opts);
        const right = bindExpr(node.right, scope, state, opts);
        return { kind: "binary", op: op as Extract<BoundExpr, { kind: "binary" }>["op"], left, right };
      }
      const kws = extractKeywords(node.operator);
      const joined = kws.join(" ");

      if (joined === "COLLATE") {
        const inner = bindExpr(node.left, scope, state, opts);
        const coll = parseCollationName(node.right.name);
        return { kind: "collate", expr: inner, collation: coll };
      }
      if (joined === "AND" || joined === "OR") {
        return {
          kind: "binary",
          op: joined,
          left: bindExpr(node.left, scope, state, opts),
          right: bindExpr(node.right, scope, state, opts),
        };
      }
      if (joined === "IS" || joined === "IS NOT DISTINCT FROM") {
        const left = bindExpr(node.left, scope, state, opts);
        if (node.right.type === "null_literal") {
          return { kind: "is_null", expr: left, negated: false };
        }
        return { kind: "binary", op: "IS", left, right: bindExpr(node.right, scope, state, opts) };
      }
      if (joined === "IS NOT" || joined === "IS DISTINCT FROM") {
        const left = bindExpr(node.left, scope, state, opts);
        if (node.right.type === "null_literal") {
          return { kind: "is_null", expr: left, negated: true };
        }
        return {
          kind: "binary",
          op: "IS NOT",
          left,
          right: bindExpr(node.right, scope, state, opts),
        };
      }
      if (joined === "IN" || joined === "NOT IN") {
        const negated = joined === "NOT IN";
        const left = bindExpr(node.left, scope, state, opts);
        return bindInRhs(left, node.right, negated, scope, state, opts);
      }
      if (
        joined === "LIKE" ||
        joined === "NOT LIKE" ||
        joined === "GLOB" ||
        joined === "NOT GLOB"
      ) {
        const negated = joined.startsWith("NOT ");
        const op = joined.endsWith("GLOB") ? "GLOB" : "LIKE";
        const left = bindExpr(node.left, scope, state, opts);
        let patternNode = node.right;
        let escapeExpr: BoundExpr | undefined;
        if (
          patternNode.type === "binary_expr" &&
          extractKeywords(patternNode.operator)[0] === "ESCAPE"
        ) {
          escapeExpr = bindExpr(patternNode.right, scope, state, opts);
          patternNode = patternNode.left;
        }
        const pattern = bindExpr(patternNode, scope, state, opts);
        return { kind: "like", op, negated, expr: left, pattern, escape: escapeExpr };
      }
      if (joined === "REGEXP" || joined === "NOT REGEXP" || joined === "MATCH" || joined === "NOT MATCH") {
        throw new UnsupportedError(`${joined} operator`);
      }
      throw new SqlError(`unknown binary operator: ${joined}`);
    }

    case "between_expr": {
      const kws = extractKeywords(node.betweenKw);
      const negated = kws[0] === "NOT";
      return {
        kind: "between",
        expr: bindExpr(node.left, scope, state, opts),
        low: bindExpr(node.begin, scope, state, opts),
        high: bindExpr(node.end, scope, state, opts),
        negated,
      };
    }

    case "case_expr": {
      const base = node.expr ? bindExpr(node.expr, scope, state, opts) : undefined;
      const whens: BoundCaseWhen[] = [];
      let elseExpr: BoundExpr | undefined;
      for (const cl of node.clauses as Node[]) {
        if (cl.type === "case_when") {
          whens.push({
            cond: bindExpr(cl.condition, scope, state, opts),
            result: bindExpr(cl.result, scope, state, opts),
          });
        } else if (cl.type === "case_else") {
          elseExpr = bindExpr(cl.result, scope, state, opts);
        }
      }
      return { kind: "case", base, whens, elseExpr };
    }

    case "cast_expr": {
      const arg = node.args.expr;
      const { declaredType } = extractDeclaredType(arg.dataType);
      return {
        kind: "cast",
        expr: bindExpr(arg.expr, scope, state, opts),
        targetType: declaredType,
        targetAffinity: columnAffinity(declaredType),
      };
    }

    case "func_call": {
      if (node.over) {
        throw new UnsupportedError("window functions (OVER)");
      }
      const fnName = asciiFold(node.name.name);
      const funcArgs = node.args?.expr;
      const rawItems: Node[] = funcArgs ? funcArgs.args.items : [];
      const isStar = rawItems.length === 1 && rawItems[0]!.type === "all_columns";
      const distinct = Boolean(funcArgs?.distinctKw);
      if (funcArgs?.orderBy) {
        throw new UnsupportedError("aggregate ORDER BY clause");
      }

      const isAgg = isStar || distinct || Boolean(node.filter) || isAggregateFuncName(fnName, rawItems.length);
      if (isAgg && isAggregateFuncName(fnName, isStar ? 1 : rawItems.length)) {
        if (!opts.allowAgg) {
          throw new SqlError(`misuse of aggregate function ${fnName}()`);
        }
        // 集約関数はトップレベル SELECT/HAVING/ORDER BY 解決時に rewriteAggExpr が捕捉する。
        // ここでは専用マーカーとして `func` ではなく内部表現を避け、bindSelectCore 側で直接 AST 走査して集約抽出する。
        throw new SqlError(`internal: aggregate ${fnName}() reached scalar bindExpr`);
      }

      if (node.filter) {
        throw new SqlError(`FILTER clause may only be used with aggregate functions`);
      }
      if (!KNOWN_SCALAR_FUNCS.has(fnName)) {
        throw new SqlError(`no such function: ${node.name.name}`);
      }
      if (isStar) {
        throw new SqlError(`wrong number of arguments to function ${fnName}()`);
      }
      const boundArgs = rawItems.map((a) => bindExpr(a, scope, state, opts));
      return { kind: "func", name: fnName, args: boundArgs };
    }

    case "raise_expr":
      throw new UnsupportedError("RAISE() expression");

    default:
      throw new UnsupportedError(`expression node "${node.type}"`);
  }
}

function bindScalarSubquery(selectNode: Node, scope: BindScope, state: BindState): BoundExpr {
  const subPlan = bindQueryNode(selectNode, state, [scope, ...scope.outerScopes]);
  if (subPlan.schema.length !== 1) {
    throw new SqlError(`sub-select returns ${subPlan.schema.length} columns - expected 1`);
  }
  const col = subPlan.schema[0]!;
  return {
    kind: "scalar_subquery",
    query: subPlan,
    correlated: planHasOuterRef(subPlan),
    outputAffinity: col.affinity,
    outputCollation: col.collation,
  };
}

function bindInRhs(
  left: BoundExpr,
  rhsNode: Node,
  negated: boolean,
  scope: BindScope,
  state: BindState,
  opts: BindExprOptions,
): BoundExpr {
  if (rhsNode.type === "paren_expr") {
    const inner = rhsNode.expr;
    if (inner.type === "select_stmt" || inner.type === "compound_select_stmt") {
      const subPlan = bindQueryNode(inner, state, [scope, ...scope.outerScopes]);
      if (subPlan.schema.length !== 1) {
        throw new SqlError(`sub-select returns ${subPlan.schema.length} columns - expected 1`);
      }
      const col = subPlan.schema[0]!;
      return {
        kind: "in_subquery",
        expr: left,
        query: subPlan,
        negated,
        correlated: planHasOuterRef(subPlan),
        rhsAffinity: col.affinity,
        rhsCollation: col.collation,
      };
    }
    if (inner.type === "list_expr") {
      const list = (inner.items as Node[]).map((it) => bindExpr(it, scope, state, opts));
      return { kind: "in_list", expr: left, list, negated };
    }
    // 単一式 `(x)`
    return { kind: "in_list", expr: left, list: [bindExpr(inner, scope, state, opts)], negated };
  }
  // SQLite 拡張: `x IN table_name` (SELECT * FROM table_name と等価)
  if (rhsNode.type === "identifier" || rhsNode.type === "member_expr") {
    const { name } = unwrapSchemaObject(rhsNode);
    let subPlan = bindTableRefToScan(name, name, state);
    if (subPlan.kind === "scan" && subPlan.table.rowidMode === "hidden_rowid") {
      // 隠し rowid 列を除外してユーザー列のみに射影する (`SELECT * FROM t` と同一)
      const userCols = subPlan.columns.filter((c) => !c.isRowid);
      const userSchema = userCols.map((c) => ({
        name: c.name,
        tableName: name,
        affinity: c.affinity,
        collation: c.collation,
      }));
      subPlan = {
        ...subPlan,
        columns: userCols,
        schema: userSchema,
      };
    }
    if (subPlan.schema.length !== 1) {
      throw new SqlError(`sub-select returns ${subPlan.schema.length} columns - expected 1`);
    }
    const col = subPlan.schema[0]!;
    return {
      kind: "in_subquery",
      expr: left,
      query: subPlan,
      negated,
      correlated: false,
      rhsAffinity: col.affinity,
      rhsCollation: col.collation,
    };
  }
  throw new UnsupportedError("table-valued function in IN clause");
}

// ---- AST 内の集約検出・書き換え ----

function astContainsAggregate(node: Node): boolean {
  if (!node || typeof node !== "object") return false;
  if (node.type === "select_stmt" || node.type === "compound_select_stmt") {
    // 内側サブクエリの集約は外側クエリを集約化しない
    return false;
  }
  if (node.type === "func_call") {
    if (node.over) throw new UnsupportedError("window functions (OVER)");
    const fnName = asciiFold(node.name.name);
    const rawItems: Node[] = node.args?.expr?.args?.items ?? [];
    const isStar = rawItems.length === 1 && rawItems[0]!.type === "all_columns";
    if (isAggregateFuncName(fnName, isStar ? 1 : rawItems.length)) {
      return true;
    }
    if (node.filter) {
      throw new SqlError("FILTER clause may only be used with aggregate functions");
    }
    return rawItems.some(astContainsAggregate);
  }
  for (const key of Object.keys(node)) {
    if (key === "range" || key === "leading" || key === "trailing") continue;
    const val = node[key];
    if (Array.isArray(val)) {
      if (val.some(astContainsAggregate)) return true;
    } else if (val && typeof val === "object") {
      if (astContainsAggregate(val)) return true;
    }
  }
  return false;
}

interface AggExtractionContext {
  readonly fromScope: BindScope;
  readonly state: BindState;
  readonly groupByExprs: readonly BoundExpr[];
  readonly aggregates: BoundAggCall[];
  readonly bareExprs: BoundExpr[];
}

function aggCallEquals(a: BoundAggCall, b: BoundAggCall): boolean {
  if (
    a.func !== b.func ||
    a.isStar !== b.isStar ||
    a.distinct !== b.distinct ||
    a.collation !== b.collation ||
    a.args.length !== b.args.length
  ) {
    return false;
  }
  if ((a.filter === undefined) !== (b.filter === undefined)) return false;
  if (a.filter && b.filter && !exprEquals(a.filter, b.filter)) return false;
  return a.args.every((arg, i) => exprEquals(arg, b.args[i]!));
}

/**
 * 集約クエリの SELECT / HAVING / ORDER BY 式をバインドし、
 * `LogicalAggregate` の出力列 (`[...groupBy, ...aggregates, ...bareExprs]`) を指す BoundExpr に書き換える。
 */
function astHasSelectAlias(
  node: Node,
  aliases: BindExprOptions["selectAliases"] | undefined,
  fromScope: BindScope,
  preferAliasOverFrom: boolean,
): boolean {
  if (!aliases || aliases.size === 0 || !node || typeof node !== "object") return false;
  if (
    node.type === "select_stmt" ||
    node.type === "compound_select_stmt" ||
    node.type === "member_expr"
  ) {
    // 修飾付き列 `t.col` や内側サブクエリは SELECT 別名にはならない
    return false;
  }
  if (node.type === "func_call") {
    const rawItems: Node[] = node.args?.expr?.args?.items ?? [];
    return rawItems.some((v) => astHasSelectAlias(v, aliases, fromScope, preferAliasOverFrom));
  }
  if (node.type === "identifier") {
    if (!aliases.has(asciiFold(node.name))) return false;
    if (preferAliasOverFrom) return true;
    try {
      return resolveIdentifierInScope(undefined, node.name, fromScope) === null;
    } catch {
      return false;
    }
  }
  for (const key of Object.keys(node)) {
    if (key === "range" || key === "leading" || key === "trailing") continue;
    const val = node[key];
    if (Array.isArray(val)) {
      if (val.some((v) => astHasSelectAlias(v, aliases, fromScope, preferAliasOverFrom))) return true;
    } else if (val && typeof val === "object") {
      if (astHasSelectAlias(val, aliases, fromScope, preferAliasOverFrom)) return true;
    }
  }
  return false;
}

function bindAggQueryExpr(
  node: Node,
  aggCtx: AggExtractionContext,
  opts?: {
    readonly selectAliases?: BindExprOptions["selectAliases"];
    readonly preferAliasOverFrom?: boolean;
  },
): BoundExpr {
  // 0. 識別子の解決 (FROM 列 / SELECT 別名 / GROUP BY / bareExprs)
  if (node.type === "identifier") {
    const folded = asciiFold(node.name);
    const aliasHit = opts?.selectAliases?.get(folded);
    if (opts?.preferAliasOverFrom && aliasHit) {
      return aliasHit.expr;
    }
    const inFrom = resolveIdentifierInScope(undefined, node.name, aggCtx.fromScope);
    if (inFrom) {
      const gIdx = aggCtx.groupByExprs.findIndex((g) => exprEquals(g, inFrom));
      if (gIdx >= 0) {
        return {
          kind: "col",
          index: gIdx,
          affinity: exprAffinity(aggCtx.groupByExprs[gIdx]!) ?? "BLOB",
          collation: exprCollation(aggCtx.groupByExprs[gIdx]!),
        };
      }
      return rewriteNonAggRefsForAggOutput(inFrom, aggCtx);
    }
    if (aliasHit) return aliasHit.expr;
    throw new SqlError(`no such column: ${node.name}`);
  }

  // 1. 集約関数呼び出しを直接捕捉
  if (node.type === "func_call") {
    if (node.over) throw new UnsupportedError("window functions (OVER)");
    const fnName = asciiFold(node.name.name);
    const funcArgs = node.args?.expr;
    const rawItems: Node[] = funcArgs ? funcArgs.args.items : [];
    const isStar = rawItems.length === 1 && rawItems[0]!.type === "all_columns";
    const distinct = Boolean(funcArgs?.distinctKw);
    if (funcArgs?.orderBy) {
      throw new UnsupportedError("aggregate ORDER BY clause");
    }

    if (isAggregateFuncName(fnName, isStar ? 1 : rawItems.length)) {
      if (isStar && fnName !== "count") {
        throw new SqlError(`wrong number of arguments to function ${fnName}()`);
      }
      if (!isStar) {
        if (fnName === "group_concat") {
          if (rawItems.length < 1 || rawItems.length > 2) {
            throw new SqlError("wrong number of arguments to function group_concat()");
          }
          if (distinct && rawItems.length !== 1) {
            throw new SqlError("DISTINCT aggregates must have exactly one argument");
          }
        } else if (rawItems.length !== 1) {
          throw new SqlError(`wrong number of arguments to function ${fnName}()`);
        }
      }
      const boundArgs = isStar
        ? []
        : rawItems.map((it) => {
            if (astContainsAggregate(it)) {
              throw new SqlError(`misuse of aggregate function ${fnName}()`);
            }
            return bindExpr(it, aggCtx.fromScope, aggCtx.state, { allowAgg: false });
          });
      let filterExpr: BoundExpr | undefined;
      if (node.filter) {
        // parser.ts では filter.where が paren_expr(where_clause) になっている
        const whereClauseNode =
          node.filter.where.type === "paren_expr" ? node.filter.where.expr : node.filter.where;
        const filterPredNode = whereClauseNode.expr;
        if (astContainsAggregate(filterPredNode)) {
          throw new SqlError("misuse of aggregate in FILTER clause");
        }
        filterExpr = bindExpr(filterPredNode, aggCtx.fromScope, aggCtx.state, {
          allowAgg: false,
        });
      }
      const collation = boundArgs.length > 0 ? exprCollation(boundArgs[0]!) : "BINARY";
      const call: BoundAggCall = {
        func: fnName,
        isStar,
        distinct,
        args: boundArgs,
        filter: filterExpr,
        collation,
      };
      let aggIdx = aggCtx.aggregates.findIndex((existing) => aggCallEquals(existing, call));
      if (aggIdx < 0) {
        aggIdx = aggCtx.aggregates.length;
        aggCtx.aggregates.push(call);
      }
      const outAff: Affinity =
        fnName === "count"
          ? "INTEGER"
          : fnName === "avg" || fnName === "total"
            ? "REAL"
            : fnName === "group_concat"
              ? "TEXT"
              : fnName === "min" || fnName === "max"
                ? (boundArgs[0] ? (exprAffinity(boundArgs[0]) ?? "BLOB") : "BLOB")
                : "NUMERIC";
      return {
        kind: "col",
        index: aggCtx.groupByExprs.length + aggIdx,
        affinity: outAff,
        collation,
      };
    }
  }

  // 2. 集約も別名参照も含まない部分式が GROUP BY 式と一致すれば直接グループ列参照へ置換
  if (
    !astContainsAggregate(node) &&
    !astHasSelectAlias(node, opts?.selectAliases, aggCtx.fromScope, Boolean(opts?.preferAliasOverFrom))
  ) {
    const scalarBound = bindExpr(node, aggCtx.fromScope, aggCtx.state, {
      allowAgg: false,
    });
    const gIdx = aggCtx.groupByExprs.findIndex((g) => exprEquals(g, scalarBound));
    if (gIdx >= 0) {
      return {
        kind: "col",
        index: gIdx,
        affinity: exprAffinity(aggCtx.groupByExprs[gIdx]!) ?? "BLOB",
        collation: exprCollation(aggCtx.groupByExprs[gIdx]!),
      };
    }
    // 式の内部に FROM 列参照があれば、グループキーと一致しない裸列を bareExprs に登録する
    return rewriteNonAggRefsForAggOutput(scalarBound, aggCtx);
  }

  // 3. 集約を子孫に含む複合式を再帰的にバインドする
  switch (node.type) {
    case "paren_expr":
      return bindAggQueryExpr(node.expr, aggCtx, opts);
    case "prefix_op_expr": {
      const kws = extractKeywords(node.operator);
      if (kws[0] === "NOT") {
        return { kind: "unary", op: "NOT", expr: bindAggQueryExpr(node.expr, aggCtx, opts) };
      }
      return { kind: "unary", op: node.operator, expr: bindAggQueryExpr(node.expr, aggCtx, opts) };
    }
    case "postfix_op_expr": {
      const kws = extractKeywords(node.operator);
      const inner = bindAggQueryExpr(node.expr, aggCtx, opts);
      return { kind: "is_null", expr: inner, negated: kws[0] !== "ISNULL" };
    }
    case "binary_expr": {
      if (typeof node.operator === "string") {
        const op = node.operator === "==" ? "=" : node.operator === "<>" ? "!=" : node.operator;
        return {
          kind: "binary",
          op: op as Extract<BoundExpr, { kind: "binary" }>["op"],
          left: bindAggQueryExpr(node.left, aggCtx, opts),
          right: bindAggQueryExpr(node.right, aggCtx, opts),
        };
      }
      const joined = extractKeywords(node.operator).join(" ");
      if (joined === "COLLATE") {
        return {
          kind: "collate",
          expr: bindAggQueryExpr(node.left, aggCtx, opts),
          collation: parseCollationName(node.right.name),
        };
      }
      if (joined === "AND" || joined === "OR") {
        return {
          kind: "binary",
          op: joined,
          left: bindAggQueryExpr(node.left, aggCtx, opts),
          right: bindAggQueryExpr(node.right, aggCtx, opts),
        };
      }
      if (joined === "IS" || joined === "IS NOT DISTINCT FROM") {
        const left = bindAggQueryExpr(node.left, aggCtx, opts);
        if (node.right.type === "null_literal") return { kind: "is_null", expr: left, negated: false };
        return { kind: "binary", op: "IS", left, right: bindAggQueryExpr(node.right, aggCtx, opts) };
      }
      if (joined === "IS NOT" || joined === "IS DISTINCT FROM") {
        const left = bindAggQueryExpr(node.left, aggCtx, opts);
        if (node.right.type === "null_literal") return { kind: "is_null", expr: left, negated: true };
        return { kind: "binary", op: "IS NOT", left, right: bindAggQueryExpr(node.right, aggCtx, opts) };
      }
      if (joined === "IN" || joined === "NOT IN") {
        const negated = joined === "NOT IN";
        const left = bindAggQueryExpr(node.left, aggCtx, opts);
        if (node.right.type === "paren_expr" && node.right.expr.type === "list_expr") {
          return {
            kind: "in_list",
            expr: left,
            list: (node.right.expr.items as Node[]).map((it) => bindAggQueryExpr(it, aggCtx, opts)),
            negated,
          };
        }
        return bindInRhs(left, node.right, negated, aggCtx.fromScope, aggCtx.state, { allowAgg: false });
      }
      if (joined === "LIKE" || joined === "NOT LIKE" || joined === "GLOB" || joined === "NOT GLOB") {
        const negated = joined.startsWith("NOT ");
        const op = joined.endsWith("GLOB") ? "GLOB" : "LIKE";
        let patNode = node.right;
        let escExpr: BoundExpr | undefined;
        if (patNode.type === "binary_expr" && extractKeywords(patNode.operator)[0] === "ESCAPE") {
          escExpr = bindAggQueryExpr(patNode.right, aggCtx, opts);
          patNode = patNode.left;
        }
        return {
          kind: "like",
          op,
          negated,
          expr: bindAggQueryExpr(node.left, aggCtx, opts),
          pattern: bindAggQueryExpr(patNode, aggCtx, opts),
          escape: escExpr,
        };
      }
      throw new SqlError(`unsupported binary operator in aggregate expression: ${joined}`);
    }
    case "between_expr":
      return {
        kind: "between",
        expr: bindAggQueryExpr(node.left, aggCtx, opts),
        low: bindAggQueryExpr(node.begin, aggCtx, opts),
        high: bindAggQueryExpr(node.end, aggCtx, opts),
        negated: extractKeywords(node.betweenKw)[0] === "NOT",
      };
    case "case_expr": {
      const base = node.expr ? bindAggQueryExpr(node.expr, aggCtx, opts) : undefined;
      const whens: BoundCaseWhen[] = [];
      let elseExpr: BoundExpr | undefined;
      for (const cl of node.clauses as Node[]) {
        if (cl.type === "case_when") {
          whens.push({
            cond: bindAggQueryExpr(cl.condition, aggCtx, opts),
            result: bindAggQueryExpr(cl.result, aggCtx, opts),
          });
        } else if (cl.type === "case_else") {
          elseExpr = bindAggQueryExpr(cl.result, aggCtx, opts);
        }
      }
      return { kind: "case", base, whens, elseExpr };
    }
    case "cast_expr": {
      const arg = node.args.expr;
      const { declaredType } = extractDeclaredType(arg.dataType);
      return {
        kind: "cast",
        expr: bindAggQueryExpr(arg.expr, aggCtx, opts),
        targetType: declaredType,
        targetAffinity: columnAffinity(declaredType),
      };
    }
    case "func_call": {
      const fnName = asciiFold(node.name.name);
      if (!KNOWN_SCALAR_FUNCS.has(fnName)) throw new SqlError(`no such function: ${node.name.name}`);
      const rawItems: Node[] = node.args?.expr?.args?.items ?? [];
      return {
        kind: "func",
        name: fnName,
        args: rawItems.map((it) => bindAggQueryExpr(it, aggCtx, opts)),
      };
    }
    default:
      throw new UnsupportedError(`aggregate expression "${node.type}"`);
  }
}

/** 集約クエリ内の非集約部分式に含まれる FROM 列参照を GROUP BY または bareExprs のスロットへ書き換える。 */
function rewriteNonAggRefsForAggOutput(
  expr: BoundExpr,
  aggCtx: AggExtractionContext,
): BoundExpr {
  const gIdx = aggCtx.groupByExprs.findIndex((g) => exprEquals(g, expr));
  if (gIdx >= 0) {
    return {
      kind: "col",
      index: gIdx,
      affinity: exprAffinity(aggCtx.groupByExprs[gIdx]!) ?? "BLOB",
      collation: exprCollation(aggCtx.groupByExprs[gIdx]!),
    };
  }
  switch (expr.kind) {
    case "col": {
      if ((expr.outerDepth ?? 0) > 0) return expr;
      let bareIdx = aggCtx.bareExprs.findIndex((b) => exprEquals(b, expr));
      if (bareIdx < 0) {
        bareIdx = aggCtx.bareExprs.length;
        aggCtx.bareExprs.push(expr);
      }
      // プレースホルダ: aggCount 確定後に最終オフセット (groupBy.length + aggCount + bareIdx) へ調整する。
      // ここでは負のインデックス -(bareIdx + 1) で仮表現し、最後に finalizeBareOffsets で解決する。
      return {
        ...expr,
        index: -(bareIdx + 1),
      };
    }
    case "literal":
    case "param":
      return expr;
    case "unary":
      return { ...expr, expr: rewriteNonAggRefsForAggOutput(expr.expr, aggCtx) };
    case "binary":
      return {
        ...expr,
        left: rewriteNonAggRefsForAggOutput(expr.left, aggCtx),
        right: rewriteNonAggRefsForAggOutput(expr.right, aggCtx),
      };
    case "like":
      return {
        ...expr,
        expr: rewriteNonAggRefsForAggOutput(expr.expr, aggCtx),
        pattern: rewriteNonAggRefsForAggOutput(expr.pattern, aggCtx),
        escape: expr.escape ? rewriteNonAggRefsForAggOutput(expr.escape, aggCtx) : undefined,
      };
    case "collate":
      return { ...expr, expr: rewriteNonAggRefsForAggOutput(expr.expr, aggCtx) };
    case "is_null":
      return { ...expr, expr: rewriteNonAggRefsForAggOutput(expr.expr, aggCtx) };
    case "between":
      return {
        ...expr,
        expr: rewriteNonAggRefsForAggOutput(expr.expr, aggCtx),
        low: rewriteNonAggRefsForAggOutput(expr.low, aggCtx),
        high: rewriteNonAggRefsForAggOutput(expr.high, aggCtx),
      };
    case "in_list":
      return {
        ...expr,
        expr: rewriteNonAggRefsForAggOutput(expr.expr, aggCtx),
        list: expr.list.map((e) => rewriteNonAggRefsForAggOutput(e, aggCtx)),
      };
    case "case":
      return {
        ...expr,
        base: expr.base ? rewriteNonAggRefsForAggOutput(expr.base, aggCtx) : undefined,
        whens: expr.whens.map((w) => ({
          cond: rewriteNonAggRefsForAggOutput(w.cond, aggCtx),
          result: rewriteNonAggRefsForAggOutput(w.result, aggCtx),
        })),
        elseExpr: expr.elseExpr ? rewriteNonAggRefsForAggOutput(expr.elseExpr, aggCtx) : undefined,
      };
    case "cast":
      return { ...expr, expr: rewriteNonAggRefsForAggOutput(expr.expr, aggCtx) };
    case "func":
      return { ...expr, args: expr.args.map((a) => rewriteNonAggRefsForAggOutput(a, aggCtx)) };
    case "in_subquery":
      return { ...expr, expr: rewriteNonAggRefsForAggOutput(expr.expr, aggCtx) };
    case "scalar_subquery":
    case "exists_subquery":
      return expr;
  }
}

function finalizeBareOffsets(expr: BoundExpr, bareBaseOffset: number): BoundExpr {
  switch (expr.kind) {
    case "col":
      if ((expr.outerDepth ?? 0) === 0 && expr.index < 0) {
        return { ...expr, index: bareBaseOffset + (-expr.index - 1) };
      }
      return expr;
    case "literal":
    case "param":
      return expr;
    case "unary":
      return { ...expr, expr: finalizeBareOffsets(expr.expr, bareBaseOffset) };
    case "binary":
      return {
        ...expr,
        left: finalizeBareOffsets(expr.left, bareBaseOffset),
        right: finalizeBareOffsets(expr.right, bareBaseOffset),
      };
    case "like":
      return {
        ...expr,
        expr: finalizeBareOffsets(expr.expr, bareBaseOffset),
        pattern: finalizeBareOffsets(expr.pattern, bareBaseOffset),
        escape: expr.escape ? finalizeBareOffsets(expr.escape, bareBaseOffset) : undefined,
      };
    case "collate":
      return { ...expr, expr: finalizeBareOffsets(expr.expr, bareBaseOffset) };
    case "is_null":
      return { ...expr, expr: finalizeBareOffsets(expr.expr, bareBaseOffset) };
    case "between":
      return {
        ...expr,
        expr: finalizeBareOffsets(expr.expr, bareBaseOffset),
        low: finalizeBareOffsets(expr.low, bareBaseOffset),
        high: finalizeBareOffsets(expr.high, bareBaseOffset),
      };
    case "in_list":
      return {
        ...expr,
        expr: finalizeBareOffsets(expr.expr, bareBaseOffset),
        list: expr.list.map((e) => finalizeBareOffsets(e, bareBaseOffset)),
      };
    case "case":
      return {
        ...expr,
        base: expr.base ? finalizeBareOffsets(expr.base, bareBaseOffset) : undefined,
        whens: expr.whens.map((w) => ({
          cond: finalizeBareOffsets(w.cond, bareBaseOffset),
          result: finalizeBareOffsets(w.result, bareBaseOffset),
        })),
        elseExpr: expr.elseExpr ? finalizeBareOffsets(expr.elseExpr, bareBaseOffset) : undefined,
      };
    case "cast":
      return { ...expr, expr: finalizeBareOffsets(expr.expr, bareBaseOffset) };
    case "func":
      return { ...expr, args: expr.args.map((a) => finalizeBareOffsets(a, bareBaseOffset)) };
    case "in_subquery":
      return { ...expr, expr: finalizeBareOffsets(expr.expr, bareBaseOffset) };
    case "scalar_subquery":
    case "exists_subquery":
      return expr;
  }
}

// ---- Plan が外側参照を持つか判定 (相関サブクエリ検出) ----

function planHasOuterRef(plan: LogicalPlan): boolean {
  switch (plan.kind) {
    case "scan":
      return plan.predicates.some(exprHasOuterRef);
    case "values":
      return plan.rows.some((r) => r.some(exprHasOuterRef));
    case "empty":
      return false;
    case "filter":
      return exprHasOuterRef(plan.predicate) || planHasOuterRef(plan.input);
    case "project":
      return plan.exprs.some(exprHasOuterRef) || planHasOuterRef(plan.input);
    case "join":
      return (
        (plan.condition !== undefined && exprHasOuterRef(plan.condition)) ||
        planHasOuterRef(plan.left) ||
        planHasOuterRef(plan.right)
      );
    case "aggregate":
      return (
        plan.groupBy.some(exprHasOuterRef) ||
        plan.aggregates.some(
          (a) =>
            a.args.some(exprHasOuterRef) || (a.filter !== undefined && exprHasOuterRef(a.filter)),
        ) ||
        plan.bareExprs.some(exprHasOuterRef) ||
        planHasOuterRef(plan.input)
      );
    case "sort":
      return plan.orderBy.some((o) => exprHasOuterRef(o.expr)) || planHasOuterRef(plan.input);
    case "limit":
      return (
        exprHasOuterRef(plan.limit) ||
        (plan.offset !== undefined && exprHasOuterRef(plan.offset)) ||
        planHasOuterRef(plan.input)
      );
    case "distinct":
    case "subquery_scan":
      return planHasOuterRef(plan.input);
    case "compound":
      return planHasOuterRef(plan.left) || planHasOuterRef(plan.right);
  }
}

// ---- FROM / JOIN バインディング ----

function bindTableRefToScan(tableName: string, alias: string, state: BindState): LogicalPlan {
  const folded = asciiFold(tableName);
  const ctePlan = state.ctes.get(folded);
  if (ctePlan) {
    return {
      kind: "subquery_scan",
      input: ctePlan,
      alias,
      schema: ctePlan.schema.map((c) => ({ ...c, tableName: alias })),
    };
  }
  const table = state.catalog.tablesByFoldedName.get(folded);
  if (!table) {
    throw new SqlError(`no such table: ${tableName}`);
  }
  const columns: ScanColumnSpec[] = table.columns.map((c) => ({
    slotIndex: c.slotIndex,
    columnId: c.columnId,
    name: c.name,
    affinity: c.affinity,
    collation: c.collation,
    isRowid: table.rowidMode === "ipk" && table.pkColumns[0]?.columnId === c.columnId,
  }));
  // hidden_rowid 表はスロット 0 を末尾に不変確保しておき、JOIN 後の列オフセットずれを防ぐ。
  // SELECT * には露出させず、参照されなければ列プルーニングパスが除去する。
  if (table.rowidMode === "hidden_rowid") {
    columns.push({
      slotIndex: 0,
      columnId: 0,
      name: "__hidden_rowid",
      affinity: "INTEGER",
      collation: "BINARY",
      isRowid: true,
    });
  }
  const schema: OutputColumn[] = columns.map((c) => ({
    name: c.name,
    tableName: alias,
    affinity: c.affinity,
    collation: c.collation,
  }));
  return {
    kind: "scan",
    tableId: table.tableId,
    tableName: table.name,
    alias,
    table,
    columns,
    predicates: [],
    schema,
  };
}

interface BoundFromResult {
  plan: LogicalPlan;
  scope: BindScope;
}

function bindFromItem(
  node: Node,
  state: BindState,
  outerScopes: readonly BindScope[],
): BoundFromResult {
  // INDEXED BY / NOT INDEXED
  if (node.type === "indexed_table" || node.type === "not_indexed_table") {
    return bindFromItem(node.table, state, outerScopes);
  }

  // join_expr
  if (node.type === "join_expr") {
    const leftRes = bindFromItem(node.left, state, outerScopes);
    const rightRes = bindFromItem(node.right, state, outerScopes);

    let joinType: JoinType = "INNER";
    let isNatural = false;
    if (node.operator === ",") {
      joinType = "CROSS";
    } else {
      const kws = extractKeywords(node.operator);
      if (kws.includes("RIGHT") || kws.includes("FULL")) {
        throw new UnsupportedError(`${kws.join(" ")} is not supported`);
      }
      if (kws.includes("NATURAL")) isNatural = true;
      if (kws.includes("LEFT")) joinType = "LEFT";
      else if (kws.includes("CROSS")) joinType = "CROSS";
      else joinType = "INNER";
    }

    const leftWidth = leftRes.plan.schema.length;
    const rightShiftedCols: ScopeColumn[] = rightRes.scope.columns.map((c) => ({
      ...c,
      index: c.index + leftWidth,
    }));
    const rightShiftedRowids: RowidSource[] = rightRes.scope.rowidSources.map((rs) => ({
      ...rs,
      materialize: () => rs.materialize() + leftWidth,
    }));

    const combinedScope: BindScope = {
      columns: [...leftRes.scope.columns, ...rightShiftedCols],
      rowidSources: [...leftRes.scope.rowidSources, ...rightShiftedRowids],
      outerScopes,
    };

    let condition: BoundExpr | undefined;
    const hiddenRightIndexes = new Set<number>();

    if (isNatural) {
      if (node.specification) {
        throw new SqlError("a NATURAL join may not have an ON or USING clause");
      }
      const leftByCol = new Map<string, ScopeColumn>();
      for (const c of leftRes.scope.columns) {
        if (!leftByCol.has(c.colName)) leftByCol.set(c.colName, c);
      }
      const eqs: BoundExpr[] = [];
      for (const rc of rightShiftedCols) {
        const lc = leftByCol.get(rc.colName);
        if (lc) {
          hiddenRightIndexes.add(rc.index);
          eqs.push({
            kind: "binary",
            op: "=",
            left: {
              kind: "col",
              index: lc.index,
              affinity: lc.affinity,
              collation: lc.collation,
              name: lc.origColName,
            },
            right: {
              kind: "col",
              index: rc.index,
              affinity: rc.affinity,
              collation: rc.collation,
              name: rc.origColName,
            },
          });
        }
      }
      if (eqs.length > 0) {
        condition = eqs.reduce((acc, cur) => ({ kind: "binary", op: "AND", left: acc, right: cur }));
      }
    } else if (node.specification) {
      if (node.specification.type === "join_on_specification") {
        condition = bindExpr(node.specification.expr, combinedScope, state, { allowAgg: false });
      } else if (node.specification.type === "join_using_specification") {
        const usingNames = (node.specification.expr.expr.items as Node[]).map((id) => id.name as string);
        const eqs: BoundExpr[] = [];
        for (const uName of usingNames) {
          const folded = asciiFold(uName);
          const lc = leftRes.scope.columns.find((c) => c.colName === folded);
          const rc = rightShiftedCols.find((c) => c.colName === folded);
          if (!lc || !rc) {
            throw new SqlError(`cannot join using column ${uName} - column not present in both tables`);
          }
          hiddenRightIndexes.add(rc.index);
          eqs.push({
            kind: "binary",
            op: "=",
            left: {
              kind: "col",
              index: lc.index,
              affinity: lc.affinity,
              collation: lc.collation,
              name: lc.origColName,
            },
            right: {
              kind: "col",
              index: rc.index,
              affinity: rc.affinity,
              collation: rc.collation,
              name: rc.origColName,
            },
          });
        }
        if (eqs.length > 0) {
          condition = eqs.reduce((acc, cur) => ({ kind: "binary", op: "AND", left: acc, right: cur }));
        }
      }
    }

    if (joinType === "CROSS" && condition !== undefined) {
      joinType = "INNER";
    }
    if (joinType === "LEFT" && condition === undefined) {
      // NATURAL LEFT JOIN with no common columns
      condition = { kind: "literal", value: sqlInt(1n) };
    }

    const finalCols = combinedScope.columns.map((c) =>
      hiddenRightIndexes.has(c.index) ? { ...c, hiddenFromStar: true } : c,
    );

    const joinPlan: LogicalPlan = {
      kind: "join",
      joinType,
      left: leftRes.plan,
      right: rightRes.plan,
      condition,
      schema: [...leftRes.plan.schema, ...rightRes.plan.schema],
    };

    return {
      plan: joinPlan,
      scope: {
        columns: finalCols,
        rowidSources: combinedScope.rowidSources,
        outerScopes,
      },
    };
  }

  // エイリアス分離
  let aliasName: string | undefined;
  let source = node;
  if (source.type === "alias") {
    aliasName = source.alias.name as string;
    source = source.expr;
  }

  // 括弧で囲まれたサブクエリまたは入れ子 JOIN
  if (source.type === "paren_expr") {
    const inner = source.expr;
    if (inner.type === "select_stmt" || inner.type === "compound_select_stmt") {
      const subPlan = bindQueryNode(inner, state, outerScopes);
      const effectiveAlias = aliasName ?? "";
      const wrapped: LogicalPlan = {
        kind: "subquery_scan",
        input: subPlan,
        alias: effectiveAlias,
        schema: subPlan.schema.map((c) => ({ ...c, tableName: effectiveAlias || c.tableName })),
      };
      const cols: ScopeColumn[] = wrapped.schema.map((c, idx) => ({
        tableAlias: asciiFold(effectiveAlias),
        origTableName: effectiveAlias || undefined,
        colName: asciiFold(c.name),
        origColName: c.name,
        index: idx,
        affinity: c.affinity,
        collation: c.collation,
      }));
      return {
        plan: wrapped,
        scope: { columns: cols, rowidSources: [], outerScopes },
      };
    }
    // 括弧付き JOIN ツリー: FROM (a JOIN b ON ...)
    return bindFromItem(inner, state, outerScopes);
  }

  if (source.type === "func_call") {
    throw new UnsupportedError(`table-valued function ${source.name.name}()`);
  }

  // 通常テーブルまたは CTE
  const { name } = unwrapSchemaObject(source);
  const effectiveAlias = aliasName ?? name;
  const plan = bindTableRefToScan(name, effectiveAlias, state);
  const foldedAlias = asciiFold(effectiveAlias);
  const cols: ScopeColumn[] = [];
  const rowidSources: RowidSource[] = [];

  if (plan.kind === "scan") {
    const userColSet = new Set(plan.table.columns.map((c) => asciiFold(c.name)));
    const hasCollision =
      userColSet.has("rowid") || userColSet.has("_rowid_") || userColSet.has("oid");
    for (let idx = 0; idx < plan.columns.length; idx++) {
      const sc = plan.columns[idx]!;
      if (sc.isRowid && plan.table.rowidMode === "hidden_rowid") {
        // 隠し rowid 列は SELECT * には出さず、rowid/_rowid_/oid 参照のみから解決する。
        const rowidIdx = idx;
        rowidSources.push({
          tableAlias: foldedAlias,
          hasCollision,
          materialize: () => rowidIdx,
        });
        continue;
      }
      cols.push({
        tableAlias: foldedAlias,
        origTableName: effectiveAlias,
        colName: asciiFold(sc.name),
        origColName: sc.name,
        index: idx,
        affinity: sc.affinity,
        collation: sc.collation,
      });
    }
    if (plan.table.rowidMode === "ipk") {
      const pkColId = plan.table.pkColumns[0]!.columnId;
      const pkIdx = plan.columns.findIndex((c) => c.columnId === pkColId);
      rowidSources.push({
        tableAlias: foldedAlias,
        hasCollision,
        materialize: () => pkIdx,
      });
    }
  } else {
    for (let idx = 0; idx < plan.schema.length; idx++) {
      const c = plan.schema[idx]!;
      cols.push({
        tableAlias: foldedAlias,
        origTableName: effectiveAlias,
        colName: asciiFold(c.name),
        origColName: c.name,
        index: idx,
        affinity: c.affinity,
        collation: c.collation,
      });
    }
  }

  return {
    plan,
    scope: { columns: cols, rowidSources, outerScopes },
  };
}

// ---- SELECT / VALUES / COMPOUND バインディング ----

function bindWithClause(
  withNode: Node,
  state: BindState,
  outerScopes: readonly BindScope[],
): BindState {
  if (withNode.recursiveKw) {
    throw new UnsupportedError("WITH RECURSIVE CTEs");
  }
  const childCtes = new Map(state.ctes);
  const childState = new BindState(state.catalog, childCtes);
  childState.nextParamIdx = state.nextParamIdx;
  for (const [k, v] of state.namedParams) childState.namedParams.set(k, v);

  for (const cte of withNode.tables.items as Node[]) {
    const cteName = cte.table.name as string;
    const folded = asciiFold(cteName);
    let ctePlan = bindQueryNode(cte.expr.expr, childState, outerScopes);
    if (cte.columns) {
      const colNames = (cte.columns.expr.items as Node[]).map((id) => id.name as string);
      if (colNames.length !== ctePlan.schema.length) {
        throw new SqlError(
          `table ${cteName} has ${ctePlan.schema.length} values for ${colNames.length} columns`,
        );
      }
      ctePlan = {
        ...ctePlan,
        schema: ctePlan.schema.map((c, idx) => ({ ...c, name: colNames[idx]! })),
      };
    }
    childCtes.set(folded, ctePlan);
  }
  // パラメータ番号の進行を親へ書き戻す
  state.nextParamIdx = childState.nextParamIdx;
  for (const [k, v] of childState.namedParams) state.namedParams.set(k, v);
  return childState;
}

function defaultColumnNameForAst(node: Node): string {
  if (node.type === "alias") return node.alias.name as string;
  if (node.type === "identifier") return node.name as string;
  if (node.type === "member_expr") return node.property.name as string;
  if (node.type === "number_literal") return node.text as string;
  if (node.type === "string_literal") return `'${node.value}'`;
  if (node.type === "null_literal") return "NULL";
  if (node.type === "func_call") return `${node.name.name}(...)`;
  return `col`;
}

function bindOrderByClause(
  orderByNode: Node,
  bindTermExpr: (exprNode: Node) => BoundExpr,
  outputSchema: readonly OutputColumn[],
): OrderByItem[] {
  const items = orderByNode.specifications.items as Node[];
  return items.map((spec) => {
    const isSortSpec = spec.type === "sort_specification";
    const rawExpr = isSortSpec ? spec.expr : spec;
    const dir = isSortSpec ? parseDirection(spec.direction) : "ASC";
    let nulls: "FIRST" | "LAST" | undefined;
    if (isSortSpec && spec.nullHandlingKw) {
      const nkws = extractKeywords(spec.nullHandlingKw);
      if (nkws[1] === "FIRST") nulls = "FIRST";
      else if (nkws[1] === "LAST") nulls = "LAST";
    }

    let bound: BoundExpr;
    if (rawExpr.type === "number_literal") {
      // ORDER BY 1, 2 (1 始まり出力列番号)
      const cleaned = String(rawExpr.text).replaceAll("_", "");
      if (!/^\d+$/.test(cleaned)) {
        throw new SqlError(`ORDER BY term out of range: ${rawExpr.text}`);
      }
      const pos = Number.parseInt(cleaned, 10);
      if (pos < 1 || pos > outputSchema.length) {
        throw new SqlError(
          `1st ORDER BY term out of range - should be between 1 and ${outputSchema.length}`,
        );
      }
      const outCol = outputSchema[pos - 1]!;
      bound = {
        kind: "col",
        index: pos - 1,
        affinity: outCol.affinity,
        collation: outCol.collation,
        name: outCol.name,
      };
    } else {
      bound = bindTermExpr(rawExpr);
    }

    return {
      expr: bound,
      dir,
      collation: exprCollation(bound),
      ...(nulls ? { nulls } : {}),
    };
  });
}

function bindLimitClause(
  limitNode: Node,
  scope: BindScope,
  state: BindState,
): { limit: BoundExpr; offset?: BoundExpr } {
  const limit = bindExpr(limitNode.count, scope, state, { allowAgg: false });
  const offset = limitNode.offset
    ? bindExpr(limitNode.offset, scope, state, { allowAgg: false })
    : undefined;
  return { limit, offset };
}

/** 複合クエリの最右 SELECT から全体 ORDER BY / LIMIT、最左 SELECT から WITH を抜き出す。 */
function extractCompoundTailClauses(node: Node): {
  orderBy?: Node;
  limit?: Node;
  stripped: Node;
} {
  if (node.type === "compound_select_stmt") {
    const rightRes = extractCompoundTailClauses(node.right);
    return {
      orderBy: rightRes.orderBy,
      limit: rightRes.limit,
      stripped: { ...node, right: rightRes.stripped },
    };
  }
  const clauses = node.clauses as Node[];
  let orderBy: Node | undefined;
  let limit: Node | undefined;
  const kept: Node[] = [];
  for (const cl of clauses) {
    if (cl.type === "order_by_clause") orderBy = cl;
    else if (cl.type === "limit_clause") limit = cl;
    else kept.push(cl);
  }
  return { orderBy, limit, stripped: { ...node, clauses: kept } };
}

function extractLeadingWith(node: Node): { withClause?: Node; stripped: Node } {
  if (node.type === "compound_select_stmt") {
    const leftRes = extractLeadingWith(node.left);
    return {
      withClause: leftRes.withClause,
      stripped: { ...node, left: leftRes.stripped },
    };
  }
  const clauses = node.clauses as Node[];
  if (clauses.length > 0 && clauses[0]!.type === "with_clause") {
    return {
      withClause: clauses[0],
      stripped: { ...node, clauses: clauses.slice(1) },
    };
  }
  return { stripped: node };
}

function bindCompoundTree(
  node: Node,
  state: BindState,
  outerScopes: readonly BindScope[],
): LogicalPlan {
  if (node.type !== "compound_select_stmt") {
    return bindSingleSelect(node, state, outerScopes);
  }
  const left = bindCompoundTree(node.left, state, outerScopes);
  const right = bindCompoundTree(node.right, state, outerScopes);
  if (left.schema.length !== right.schema.length) {
    const opStr = extractKeywords(node.operator).join(" ");
    throw new SqlError(
      `SELECTs to the left and right of ${opStr} do not have the same number of result columns`,
    );
  }
  const kws = extractKeywords(node.operator);
  let op: CompoundOp;
  if (kws[0] === "UNION" && kws[1] === "ALL") op = "UNION ALL";
  else if (kws[0] === "UNION") op = "UNION";
  else if (kws[0] === "INTERSECT") op = "INTERSECT";
  else if (kws[0] === "EXCEPT") op = "EXCEPT";
  else throw new SqlError(`unknown compound operator: ${kws.join(" ")}`);

  return {
    kind: "compound",
    op,
    left,
    right,
    schema: left.schema,
  };
}

function bindQueryNode(
  node: Node,
  state: BindState,
  outerScopes: readonly BindScope[],
): LogicalPlan {
  if (node.type === "compound_select_stmt") {
    const { withClause, stripped: withoutWith } = extractLeadingWith(node);
    const activeState = withClause ? bindWithClause(withClause, state, outerScopes) : state;
    const { orderBy, limit, stripped } = extractCompoundTailClauses(withoutWith);
    let plan = bindCompoundTree(stripped, activeState, outerScopes);

    // 複合クエリの ORDER BY は結果列 (番号または列名) に対して評価する
    const outScope: BindScope = {
      columns: plan.schema.map((c, idx) => ({
        tableAlias: "",
        colName: asciiFold(c.name),
        origColName: c.name,
        index: idx,
        affinity: c.affinity,
        collation: c.collation,
      })),
      rowidSources: [],
      outerScopes,
    };
    if (orderBy) {
      const orderItems = bindOrderByClause(
        orderBy,
        (exprNode) => bindExpr(exprNode, outScope, activeState, { allowAgg: false }),
        plan.schema,
      );
      plan = { kind: "sort", input: plan, orderBy: orderItems, schema: plan.schema };
    }
    if (limit) {
      const lim = bindLimitClause(limit, outScope, activeState);
      plan = {
        kind: "limit",
        input: plan,
        limit: lim.limit,
        offset: lim.offset,
        schema: plan.schema,
      };
    }
    return plan;
  }

  return bindSingleSelect(node, state, outerScopes);
}

function bindSingleSelect(
  stmt: Node,
  state: BindState,
  outerScopes: readonly BindScope[],
): LogicalPlan {
  const clauses = stmt.clauses as Node[];
  let activeState = state;
  let selectClause: Node | undefined;
  let valuesClause: Node | undefined;
  let fromClause: Node | undefined;
  let whereClause: Node | undefined;
  let groupByClause: Node | undefined;
  let havingClause: Node | undefined;
  let orderByClause: Node | undefined;
  let limitClause: Node | undefined;

  for (const cl of clauses) {
    switch (cl.type) {
      case "with_clause":
        activeState = bindWithClause(cl, state, outerScopes);
        break;
      case "values_clause":
        valuesClause = cl;
        break;
      case "select_clause":
        selectClause = cl;
        break;
      case "from_clause":
        fromClause = cl;
        break;
      case "where_clause":
        whereClause = cl;
        break;
      case "group_by_clause":
        groupByClause = cl;
        break;
      case "having_clause":
        havingClause = cl;
        break;
      case "window_clause":
        throw new UnsupportedError("WINDOW clause");
      case "order_by_clause":
        orderByClause = cl;
        break;
      case "limit_clause":
        limitClause = cl;
        break;
      default:
        throw new UnsupportedError(`SELECT clause "${cl.type}"`);
    }
  }

  // VALUES (...), (...)
  if (valuesClause) {
    const emptyScope: BindScope = { columns: [], rowidSources: [], outerScopes };
    const tupleNodes = valuesClause.values.items as Node[];
    if (tupleNodes.length === 0) throw new SqlError("VALUES requires at least one row");
    const rows: BoundExpr[][] = [];
    let colCount = -1;
    for (const tup of tupleNodes) {
      const exprs = (tup.expr.items as Node[]).map((e) =>
        bindExpr(e, emptyScope, activeState, { allowAgg: false }),
      );
      if (colCount < 0) colCount = exprs.length;
      else if (exprs.length !== colCount) {
        throw new SqlError("all VALUES must have the same number of terms");
      }
      rows.push(exprs);
    }
    const schema: OutputColumn[] = Array.from({ length: colCount }, (_, idx) => ({
      name: `column${idx + 1}`,
      affinity: "BLOB",
      collation: "BINARY",
    }));
    return { kind: "values", rows, schema };
  }

  if (!selectClause) {
    throw new SqlError("missing SELECT clause");
  }

  // 1. FROM
  let plan: LogicalPlan;
  let fromScope: BindScope;
  if (fromClause) {
    const fromRes = bindFromItem(fromClause.expr, activeState, outerScopes);
    plan = fromRes.plan;
    fromScope = fromRes.scope;
  } else {
    plan = { kind: "values", rows: [[]], schema: [] };
    fromScope = { columns: [], rowidSources: [], outerScopes };
  }

  // 2. WHERE (集約禁止)
  if (whereClause) {
    if (astContainsAggregate(whereClause.expr)) {
      throw new SqlError("misuse of aggregate in WHERE clause");
    }
    const pred = bindExpr(whereClause.expr, fromScope, activeState, { allowAgg: false });
    plan = { kind: "filter", input: plan, predicate: pred, schema: plan.schema };
  }

  // 3. SELECT 項目展開 (* / table.*) と集約クエリ判定
  const isDistinct = (selectClause.modifiers as Node[]).some((m) => m.type === "select_distinct");
  const rawResultCols = selectClause.columns.items as Node[];
  const expandedItems: {
    readonly exprNode?: Node;
    readonly directCol?: ScopeColumn;
    readonly outputName: string;
    readonly explicitAlias?: string;
  }[] = [];

  for (const rc of rawResultCols) {
    if (rc.type === "all_columns") {
      if (!fromClause) throw new SqlError("no tables specified");
      for (const c of fromScope.columns) {
        if (c.hiddenFromStar) continue;
        expandedItems.push({ directCol: c, outputName: c.origColName });
      }
    } else if (rc.type === "member_expr" && rc.property.type === "all_columns") {
      const targetTable = asciiFold(rc.object.name);
      const matched = fromScope.columns.filter((c) => c.tableAlias === targetTable);
      if (matched.length === 0) {
        throw new SqlError(`no such table: ${rc.object.name}`);
      }
      for (const c of matched) {
        expandedItems.push({ directCol: c, outputName: c.origColName });
      }
    } else if (rc.type === "alias") {
      expandedItems.push({
        exprNode: rc.expr,
        outputName: rc.alias.name as string,
        explicitAlias: rc.alias.name as string,
      });
    } else {
      expandedItems.push({
        exprNode: rc,
        outputName: defaultColumnNameForAst(rc),
      });
    }
  }

  const isAggQuery =
    Boolean(groupByClause) ||
    Boolean(havingClause) ||
    expandedItems.some((it) => it.exprNode !== undefined && astContainsAggregate(it.exprNode)) ||
    (orderByClause !== undefined && astContainsAggregate(orderByClause));

  // 4A. 集約クエリパス
  if (isAggQuery) {
    const groupByExprs: BoundExpr[] = [];
    const groupCollations: Collation[] = [];
    if (groupByClause) {
      for (const gNode of groupByClause.columns.items as Node[]) {
        if (astContainsAggregate(gNode)) {
          throw new SqlError("aggregate functions are not allowed in GROUP BY");
        }
        let gExpr: BoundExpr;
        if (gNode.type === "number_literal") {
          const cleaned = String(gNode.text).replaceAll("_", "");
          const pos = /^\d+$/.test(cleaned) ? Number.parseInt(cleaned, 10) : -1;
          if (pos >= 1 && pos <= expandedItems.length) {
            const target = expandedItems[pos - 1]!;
            if (target.directCol) {
              gExpr = {
                kind: "col",
                index: target.directCol.index,
                affinity: target.directCol.affinity,
                collation: target.directCol.collation,
                name: target.directCol.origColName,
              };
            } else {
              if (astContainsAggregate(target.exprNode!)) {
                throw new SqlError("aggregate functions are not allowed in GROUP BY");
              }
              gExpr = bindExpr(target.exprNode!, fromScope, activeState, { allowAgg: false });
            }
          } else {
            throw new SqlError(`GROUP BY term out of range: ${gNode.text}`);
          }
        } else {
          // 別名フォールバック対応
          const aliasFallback = new Map<
            string,
            { index: number; expr: BoundExpr; col: OutputColumn }
          >();
          for (let idx = 0; idx < expandedItems.length; idx++) {
            const it = expandedItems[idx]!;
            if (it.explicitAlias && it.exprNode && !astContainsAggregate(it.exprNode)) {
              try {
                const e = bindExpr(it.exprNode, fromScope, activeState, { allowAgg: false });
                aliasFallback.set(asciiFold(it.explicitAlias), {
                  index: idx,
                  expr: e,
                  col: {
                    name: it.outputName,
                    affinity: exprAffinity(e) ?? "BLOB",
                    collation: exprCollation(e),
                  },
                });
              } catch {
                // 無視
              }
            }
          }
          gExpr = bindExpr(gNode, fromScope, activeState, {
            allowAgg: false,
            selectAliases: aliasFallback,
            preferAliasOverFrom: false,
          });
        }
        groupByExprs.push(gExpr);
        groupCollations.push(exprCollation(gExpr));
      }
    }

    const aggCtx: AggExtractionContext = {
      fromScope,
      state: activeState,
      groupByExprs,
      aggregates: [],
      bareExprs: [],
    };

    const rawProjExprs: BoundExpr[] = [];
    const projSchema: OutputColumn[] = [];
    const aliasMap = new Map<string, { index: number; expr: BoundExpr; col: OutputColumn }>();

    for (let idx = 0; idx < expandedItems.length; idx++) {
      const it = expandedItems[idx]!;
      let bound: BoundExpr;
      if (it.directCol) {
        const colRef: BoundExpr = {
          kind: "col",
          index: it.directCol.index,
          affinity: it.directCol.affinity,
          collation: it.directCol.collation,
          name: it.directCol.origColName,
        };
        bound = rewriteNonAggRefsForAggOutput(colRef, aggCtx);
      } else {
        bound = bindAggQueryExpr(it.exprNode!, aggCtx);
      }
      rawProjExprs.push(bound);
      const col: OutputColumn = {
        name: it.outputName,
        tableName:
          it.directCol?.origTableName ??
          (it.exprNode?.type === "member_expr" && it.exprNode.object.type === "identifier"
            ? (it.exprNode.object.name as string)
            : undefined),
        affinity: exprAffinity(bound) ?? "BLOB",
        collation: exprCollation(bound),
      };
      projSchema.push(col);
      const foldedOut = asciiFold(it.outputName);
      if (it.explicitAlias || !aliasMap.has(foldedOut)) {
        aliasMap.set(foldedOut, { index: idx, expr: bound, col });
      }
    }

    let rawHaving: BoundExpr | undefined;
    if (havingClause) {
      rawHaving = bindAggQueryExpr(havingClause.expr, aggCtx, {
        selectAliases: aliasMap,
        preferAliasOverFrom: false,
      });
    }

    // ORDER BY の式を集約出力に対してバインド
    let orderOnPostDistinct: OrderByItem[] | undefined;
    let extraOrderExprs: BoundExpr[] = [];
    let orderItemsPreTrim: OrderByItem[] | undefined;

    if (orderByClause) {
      if (isDistinct) {
        // DISTINCT 後の出力列のみ参照
        const postScope: BindScope = {
          columns: projSchema.map((c, idx) => ({
            tableAlias: c.tableName ? asciiFold(c.tableName) : "",
            origTableName: c.tableName,
            colName: asciiFold(c.name),
            origColName: c.name,
            index: idx,
            affinity: c.affinity,
            collation: c.collation,
          })),
          rowidSources: [],
          outerScopes,
        };
        orderOnPostDistinct = bindOrderByClause(
          orderByClause,
          (exprNode) => bindExpr(exprNode, postScope, activeState, { allowAgg: false }),
          projSchema,
        );
      } else {
        const items = orderByClause.specifications.items as Node[];
        const built: OrderByItem[] = [];
        for (const spec of items) {
          const isSortSpec = spec.type === "sort_specification";
          const rawExpr = isSortSpec ? spec.expr : spec;
          const dir = isSortSpec ? parseDirection(spec.direction) : "ASC";
          let nulls: "FIRST" | "LAST" | undefined;
          if (isSortSpec && spec.nullHandlingKw) {
            const nkws = extractKeywords(spec.nullHandlingKw);
            if (nkws[1] === "FIRST") nulls = "FIRST";
            else if (nkws[1] === "LAST") nulls = "LAST";
          }

          if (rawExpr.type === "number_literal") {
            const cleaned = String(rawExpr.text).replaceAll("_", "");
            const pos = /^\d+$/.test(cleaned) ? Number.parseInt(cleaned, 10) : -1;
            if (pos < 1 || pos > projSchema.length) {
              throw new SqlError(`ORDER BY term out of range: ${rawExpr.text}`);
            }
            const col = projSchema[pos - 1]!;
            built.push({
              expr: {
                kind: "col",
                index: pos - 1,
                affinity: col.affinity,
                collation: col.collation,
                name: col.name,
              },
              dir,
              collation: col.collation,
              ...(nulls ? { nulls } : {}),
            });
          } else if (rawExpr.type === "identifier" && aliasMap.has(asciiFold(rawExpr.name))) {
            const hit = aliasMap.get(asciiFold(rawExpr.name))!;
            built.push({
              expr: {
                kind: "col",
                index: hit.index,
                affinity: hit.col.affinity,
                collation: hit.col.collation,
                name: hit.col.name,
              },
              dir,
              collation: hit.col.collation,
              ...(nulls ? { nulls } : {}),
            });
          } else {
            const aggBound = bindAggQueryExpr(rawExpr, aggCtx, {
              selectAliases: aliasMap,
              preferAliasOverFrom: false,
            });
            const extraIdx = projSchema.length + extraOrderExprs.length;
            extraOrderExprs.push(aggBound);
            built.push({
              expr: {
                kind: "col",
                index: extraIdx,
                affinity: exprAffinity(aggBound) ?? "BLOB",
                collation: exprCollation(aggBound),
              },
              dir,
              collation: exprCollation(aggBound),
              ...(nulls ? { nulls } : {}),
            });
          }
        }
        orderItemsPreTrim = built;
      }
    }

    // bareExprs の仮オフセット (負インデックス) を確定位置へ解決
    const bareBaseOffset = groupByExprs.length + aggCtx.aggregates.length;
    const finalProjExprs = rawProjExprs.map((e) => finalizeBareOffsets(e, bareBaseOffset));
    const finalExtraOrderExprs = extraOrderExprs.map((e) => finalizeBareOffsets(e, bareBaseOffset));
    const finalHaving = rawHaving ? finalizeBareOffsets(rawHaving, bareBaseOffset) : undefined;

    const aggSchema: OutputColumn[] = [
      ...groupByExprs.map((g, i) => ({
        name: `__grp_${i}`,
        affinity: exprAffinity(g) ?? "BLOB",
        collation: groupCollations[i]!,
      })),
      ...aggCtx.aggregates.map((a, i) => ({
        name: `__agg_${i}`,
        affinity: (a.func === "count" ? "INTEGER" : "NUMERIC") as Affinity,
        collation: a.collation,
      })),
      ...aggCtx.bareExprs.map((b, i) => ({
        name: `__bare_${i}`,
        affinity: exprAffinity(b) ?? "BLOB",
        collation: exprCollation(b),
      })),
    ];

    plan = {
      kind: "aggregate",
      input: plan,
      groupBy: groupByExprs,
      groupCollations,
      aggregates: aggCtx.aggregates,
      bareExprs: aggCtx.bareExprs,
      hasGroupBy: Boolean(groupByClause),
      schema: aggSchema,
    };

    if (finalHaving) {
      plan = { kind: "filter", input: plan, predicate: finalHaving, schema: aggSchema };
    }

    if (finalExtraOrderExprs.length > 0) {
      const wideSchema: OutputColumn[] = [
        ...projSchema,
        ...finalExtraOrderExprs.map((e, i) => ({
          name: `__ord_${i}`,
          affinity: exprAffinity(e) ?? "BLOB",
          collation: exprCollation(e),
        })),
      ];
      plan = {
        kind: "project",
        input: plan,
        exprs: [...finalProjExprs, ...finalExtraOrderExprs],
        schema: wideSchema,
      };
      if (orderItemsPreTrim) {
        plan = { kind: "sort", input: plan, orderBy: orderItemsPreTrim, schema: wideSchema };
      }
      if (limitClause) {
        const lim = bindLimitClause(limitClause, fromScope, activeState);
        plan = {
          kind: "limit",
          input: plan,
          limit: lim.limit,
          offset: lim.offset,
          schema: wideSchema,
        };
      }
      plan = {
        kind: "project",
        input: plan,
        exprs: projSchema.map((c, idx) => ({
          kind: "col",
          index: idx,
          affinity: c.affinity,
          collation: c.collation,
          name: c.name,
        })),
        schema: projSchema,
      };
    } else {
      plan = { kind: "project", input: plan, exprs: finalProjExprs, schema: projSchema };
      if (isDistinct) {
        plan = { kind: "distinct", input: plan, schema: projSchema };
        if (orderOnPostDistinct) {
          plan = { kind: "sort", input: plan, orderBy: orderOnPostDistinct, schema: projSchema };
        }
      } else if (orderItemsPreTrim) {
        plan = { kind: "sort", input: plan, orderBy: orderItemsPreTrim, schema: projSchema };
      }
      if (limitClause) {
        const lim = bindLimitClause(limitClause, fromScope, activeState);
        plan = {
          kind: "limit",
          input: plan,
          limit: lim.limit,
          offset: lim.offset,
          schema: projSchema,
        };
      }
    }
    return plan;
  }

  // 4B. 非集約クエリパス
  const projExprs: BoundExpr[] = [];
  const projSchema: OutputColumn[] = [];
  const aliasMap = new Map<string, { index: number; expr: BoundExpr; col: OutputColumn }>();

  for (let idx = 0; idx < expandedItems.length; idx++) {
    const it = expandedItems[idx]!;
    let bound: BoundExpr;
    if (it.directCol) {
      bound = {
        kind: "col",
        index: it.directCol.index,
        affinity: it.directCol.affinity,
        collation: it.directCol.collation,
        name: it.directCol.origColName,
      };
    } else {
      bound = bindExpr(it.exprNode!, fromScope, activeState, { allowAgg: false });
    }
    projExprs.push(bound);
    const col: OutputColumn = {
      name: it.outputName,
      tableName:
        it.directCol?.origTableName ??
        (it.exprNode?.type === "member_expr" && it.exprNode.object.type === "identifier"
          ? (it.exprNode.object.name as string)
          : undefined),
      affinity: exprAffinity(bound) ?? "BLOB",
      collation: exprCollation(bound),
    };
    projSchema.push(col);
    const foldedOut = asciiFold(it.outputName);
    if (it.explicitAlias || !aliasMap.has(foldedOut)) {
      aliasMap.set(foldedOut, { index: idx, expr: bound, col });
    }
  }

  if (isDistinct) {
    plan = { kind: "project", input: plan, exprs: projExprs, schema: projSchema };
    plan = { kind: "distinct", input: plan, schema: projSchema };
    if (orderByClause) {
      const postScope: BindScope = {
        columns: projSchema.map((c, idx) => ({
          tableAlias: c.tableName ? asciiFold(c.tableName) : "",
          origTableName: c.tableName,
          colName: asciiFold(c.name),
          origColName: c.name,
          index: idx,
          affinity: c.affinity,
          collation: c.collation,
        })),
        rowidSources: [],
        outerScopes,
      };
      const orderItems = bindOrderByClause(
        orderByClause,
        (exprNode) => bindExpr(exprNode, postScope, activeState, { allowAgg: false }),
        projSchema,
      );
      plan = { kind: "sort", input: plan, orderBy: orderItems, schema: projSchema };
    }
    if (limitClause) {
      const lim = bindLimitClause(limitClause, fromScope, activeState);
      plan = {
        kind: "limit",
        input: plan,
        limit: lim.limit,
        offset: lim.offset,
        schema: projSchema,
      };
    }
    return plan;
  }

  if (!orderByClause) {
    plan = { kind: "project", input: plan, exprs: projExprs, schema: projSchema };
    if (limitClause) {
      const lim = bindLimitClause(limitClause, fromScope, activeState);
      plan = {
        kind: "limit",
        input: plan,
        limit: lim.limit,
        offset: lim.offset,
        schema: projSchema,
      };
    }
    return plan;
  }

  // 非 DISTINCT + ORDER BY:
  // すべての ORDER BY 項が SELECT 出力列 (番号 / 別名 / 同一式) のみで完結するなら
  // Project の直後に Sort を置き、FROM 列を参照する追加式がある場合だけ拡張射影 -> Sort -> Limit -> トリム射影にする。
  const specs = orderByClause.specifications.items as Node[];
  const extraOrderExprs: BoundExpr[] = [];
  const orderItems: OrderByItem[] = [];

  for (const spec of specs) {
    const isSortSpec = spec.type === "sort_specification";
    const rawExpr = isSortSpec ? spec.expr : spec;
    const dir = isSortSpec ? parseDirection(spec.direction) : "ASC";
    let nulls: "FIRST" | "LAST" | undefined;
    if (isSortSpec && spec.nullHandlingKw) {
      const nkws = extractKeywords(spec.nullHandlingKw);
      if (nkws[1] === "FIRST") nulls = "FIRST";
      else if (nkws[1] === "LAST") nulls = "LAST";
    }

    if (rawExpr.type === "number_literal") {
      const cleaned = String(rawExpr.text).replaceAll("_", "");
      const pos = /^\d+$/.test(cleaned) ? Number.parseInt(cleaned, 10) : -1;
      if (pos < 1 || pos > projSchema.length) {
        throw new SqlError(`ORDER BY term out of range: ${rawExpr.text}`);
      }
      const col = projSchema[pos - 1]!;
      orderItems.push({
        expr: {
          kind: "col",
          index: pos - 1,
          affinity: col.affinity,
          collation: col.collation,
          name: col.name,
        },
        dir,
        collation: col.collation,
        ...(nulls ? { nulls } : {}),
      });
    } else if (rawExpr.type === "identifier" && aliasMap.has(asciiFold(rawExpr.name))) {
      const hit = aliasMap.get(asciiFold(rawExpr.name))!;
      orderItems.push({
        expr: {
          kind: "col",
          index: hit.index,
          affinity: hit.col.affinity,
          collation: hit.col.collation,
          name: hit.col.name,
        },
        dir,
        collation: hit.col.collation,
        ...(nulls ? { nulls } : {}),
      });
    } else {
      const boundFrom = bindExpr(rawExpr, fromScope, activeState, {
        allowAgg: false,
        selectAliases: aliasMap,
        preferAliasOverFrom: false,
      });
      const existingIdx = projExprs.findIndex((pe) => exprEquals(pe, boundFrom));
      if (existingIdx >= 0) {
        const col = projSchema[existingIdx]!;
        orderItems.push({
          expr: {
            kind: "col",
            index: existingIdx,
            affinity: col.affinity,
            collation: col.collation,
            name: col.name,
          },
          dir,
          collation: exprCollation(boundFrom),
          ...(nulls ? { nulls } : {}),
        });
      } else {
        const extraIdx = projSchema.length + extraOrderExprs.length;
        extraOrderExprs.push(boundFrom);
        orderItems.push({
          expr: {
            kind: "col",
            index: extraIdx,
            affinity: exprAffinity(boundFrom) ?? "BLOB",
            collation: exprCollation(boundFrom),
          },
          dir,
          collation: exprCollation(boundFrom),
          ...(nulls ? { nulls } : {}),
        });
      }
    }
  }

  if (extraOrderExprs.length === 0) {
    plan = { kind: "project", input: plan, exprs: projExprs, schema: projSchema };
    plan = { kind: "sort", input: plan, orderBy: orderItems, schema: projSchema };
    if (limitClause) {
      const lim = bindLimitClause(limitClause, fromScope, activeState);
      plan = {
        kind: "limit",
        input: plan,
        limit: lim.limit,
        offset: lim.offset,
        schema: projSchema,
      };
    }
    return plan;
  }

  const wideSchema: OutputColumn[] = [
    ...projSchema,
    ...extraOrderExprs.map((e, i) => ({
      name: `__ord_${i}`,
      affinity: exprAffinity(e) ?? "BLOB",
      collation: exprCollation(e),
    })),
  ];
  plan = {
    kind: "project",
    input: plan,
    exprs: [...projExprs, ...extraOrderExprs],
    schema: wideSchema,
  };
  plan = { kind: "sort", input: plan, orderBy: orderItems, schema: wideSchema };
  if (limitClause) {
    const lim = bindLimitClause(limitClause, fromScope, activeState);
    plan = {
      kind: "limit",
      input: plan,
      limit: lim.limit,
      offset: lim.offset,
      schema: wideSchema,
    };
  }
  plan = {
    kind: "project",
    input: plan,
    exprs: projSchema.map((c, idx) => ({
      kind: "col",
      index: idx,
      affinity: c.affinity,
      collation: c.collation,
      name: c.name,
    })),
    schema: projSchema,
  };
  return plan;
}

// ---- DML バインディング (INSERT / UPDATE / DELETE) ----

/** テーブルの物理スロット (0..physicalSlots.length-1) をそのまま指すスコープを作る。 */
function makePhysicalTableScope(
  table: TableSchema,
  alias: string,
  slotOffset = 0,
): { columns: ScopeColumn[]; rowidSources: RowidSource[] } {
  const foldedAlias = asciiFold(alias);
  const columns: ScopeColumn[] = table.columns.map((c) => ({
    tableAlias: foldedAlias,
    origTableName: alias,
    colName: asciiFold(c.name),
    origColName: c.name,
    index: slotOffset + c.slotIndex,
    affinity: c.affinity,
    collation: c.collation,
  }));

  const rowidSources: RowidSource[] = [];
  const userColSet = new Set(table.columns.map((c) => asciiFold(c.name)));
  const hasCollision =
    userColSet.has("rowid") || userColSet.has("_rowid_") || userColSet.has("oid");
  if (table.rowidMode === "ipk") {
    const pkSlot = table.pkColumns[0]!.slotIndex;
    rowidSources.push({
      tableAlias: foldedAlias,
      hasCollision,
      materialize: () => slotOffset + pkSlot,
    });
  } else if (table.rowidMode === "hidden_rowid") {
    rowidSources.push({
      tableAlias: foldedAlias,
      hasCollision,
      materialize: () => slotOffset + 0,
    });
  }
  return { columns, rowidSources };
}

function bindReturningClause(
  returningNode: Node,
  table: TableSchema,
  alias: string,
  state: BindState,
): BoundReturningSpec {
  const { columns, rowidSources } = makePhysicalTableScope(table, alias);
  const scope: BindScope = { columns, rowidSources, outerScopes: [] };
  const exprs: BoundExpr[] = [];
  const schema: OutputColumn[] = [];

  for (const rc of returningNode.columns.items as Node[]) {
    if (rc.type === "all_columns") {
      for (const c of columns) {
        exprs.push({
          kind: "col",
          index: c.index,
          affinity: c.affinity,
          collation: c.collation,
          name: c.origColName,
        });
        schema.push({
          name: c.origColName,
          tableName: alias,
          affinity: c.affinity,
          collation: c.collation,
        });
      }
    } else if (rc.type === "member_expr" && rc.property.type === "all_columns") {
      if (asciiFold(rc.object.name) !== asciiFold(alias)) {
        throw new SqlError(`no such table: ${rc.object.name}`);
      }
      for (const c of columns) {
        exprs.push({
          kind: "col",
          index: c.index,
          affinity: c.affinity,
          collation: c.collation,
          name: c.origColName,
        });
        schema.push({
          name: c.origColName,
          tableName: alias,
          affinity: c.affinity,
          collation: c.collation,
        });
      }
    } else {
      const exprNode = rc.type === "alias" ? rc.expr : rc;
      const outName = rc.type === "alias" ? (rc.alias.name as string) : defaultColumnNameForAst(rc);
      if (astContainsAggregate(exprNode)) {
        throw new SqlError("misuse of aggregate in RETURNING clause");
      }
      const bound = bindExpr(exprNode, scope, state, { allowAgg: false });
      exprs.push(bound);
      schema.push({
        name: outName,
        affinity: exprAffinity(bound) ?? "BLOB",
        collation: exprCollation(bound),
      });
    }
  }
  return { exprs, schema };
}

function bindInsertStmt(stmt: Node, state: BindState): BoundInsertStmt {
  const clauses = stmt.clauses as Node[];
  let activeState = state;
  let insertClause: Node | undefined;
  let defaultValues = false;
  let sourceNode: Node | undefined;
  const upsertNodes: Node[] = [];
  let returningNode: Node | undefined;

  for (const cl of clauses) {
    switch (cl.type) {
      case "with_clause":
        activeState = bindWithClause(cl, state, []);
        break;
      case "insert_clause":
        insertClause = cl;
        break;
      case "default_values":
        defaultValues = true;
        break;
      case "values_clause":
      case "select_stmt":
      case "compound_select_stmt":
        sourceNode = cl;
        break;
      case "upsert_clause":
        upsertNodes.push(cl);
        break;
      case "returning_clause":
        returningNode = cl;
        break;
      default:
        throw new UnsupportedError(`INSERT clause "${cl.type}"`);
    }
  }

  if (!insertClause) throw new SqlError("missing INSERT clause");
  const isReplace = String(insertClause.insertKw?.name ?? "").toUpperCase() === "REPLACE";
  const conflictAction = parseConflictAction(insertClause.orAction, isReplace);

  let targetTableNode = insertClause.table;
  let aliasName: string | undefined;
  if (targetTableNode.type === "alias") {
    aliasName = targetTableNode.alias.name as string;
    targetTableNode = targetTableNode.expr;
  }
  const { name: tableName } = unwrapSchemaObject(targetTableNode);
  const table = activeState.catalog.tablesByFoldedName.get(asciiFold(tableName));
  if (!table) throw new SqlError(`no such table: ${tableName}`);
  const effectiveAlias = aliasName ?? table.name;

  // 対象列リスト
  let targetColumns: ColumnSchema[];
  if (insertClause.columns) {
    const colIds = insertClause.columns.expr.items as Node[];
    targetColumns = colIds.map((id) => {
      const col = table.columns.find((c) => asciiFold(c.name) === asciiFold(id.name));
      if (!col) throw new SqlError(`table ${table.name} has no column named ${id.name}`);
      return col;
    });
  } else {
    targetColumns = [...table.columns];
  }

  // 供給元 (VALUES / SELECT)
  let sourcePlan: LogicalPlan | undefined;
  if (!defaultValues) {
    if (!sourceNode) throw new SqlError("INSERT requires VALUES or SELECT");
    if (sourceNode.type === "values_clause") {
      sourcePlan = bindSingleSelect({ type: "select_stmt", clauses: [sourceNode] }, activeState, []);
    } else {
      sourcePlan = bindQueryNode(sourceNode, activeState, []);
    }
    if (sourcePlan.schema.length !== targetColumns.length) {
      throw new SqlError(
        `${sourcePlan.schema.length} values for ${targetColumns.length} columns`,
      );
    }
  }

  // ON CONFLICT (UPSERT)
  const upserts: BoundUpsertClause[] = upsertNodes.map((u) => {
    if (u.where) {
      throw new UnsupportedError("partial index ON CONFLICT target WHERE");
    }
    let targetSlotIndexes: number[] | undefined;
    if (u.conflictTarget) {
      targetSlotIndexes = (u.conflictTarget.expr.items as Node[]).map((it) => {
        let e = it.expr;
        while (e.type === "paren_expr") e = e.expr;
        if (e.type === "binary_expr" && extractKeywords(e.operator)[0] === "COLLATE") {
          e = e.left;
        }
        if (e.type !== "identifier") {
          throw new UnsupportedError("expression conflict target in ON CONFLICT");
        }
        const col = table.columns.find((c) => asciiFold(c.name) === asciiFold(e.name));
        if (!col) throw new SqlError(`no such column: ${e.name}`);
        return col.slotIndex;
      });
    }
    if (u.action.type === "upsert_action_nothing") {
      return { targetSlotIndexes, action: "NOTHING" };
    }
    // DO UPDATE SET ... [WHERE ...]
    const slotCount = table.physicalSlots.length;
    const targetScope = makePhysicalTableScope(table, effectiveAlias, 0);
    const excludedScope = makePhysicalTableScope(table, "excluded", slotCount);
    // 非修飾列名は既存テーブル側を優先参照し、excluded.col は excludedScope を参照する。
    const upsertScope: BindScope = {
      columns: [
        ...targetScope.columns,
        ...excludedScope.columns.map((c) => ({ ...c, tableAlias: "excluded" })),
      ],
      rowidSources: targetScope.rowidSources,
      outerScopes: [],
    };
    // 非修飾名が既存テーブルと excluded の両方に衝突しないよう、非修飾時は targetScope のみ見せる。
    const bindUpsertExpr = (exprNode: Node): BoundExpr => {
      return bindExprInUpsertScope(exprNode, targetScope, excludedScope, activeState);
    };
    const assignments = bindSetAssignments(u.action.set, table, bindUpsertExpr);
    const where = u.action.where ? bindUpsertExpr(u.action.where.expr) : undefined;
    void upsertScope;
    return { targetSlotIndexes, action: "UPDATE", assignments, where };
  });

  const returning = returningNode
    ? bindReturningClause(returningNode, table, effectiveAlias, activeState)
    : undefined;

  return {
    kind: "insert",
    table,
    targetColumns,
    defaultValues,
    source: sourcePlan,
    conflictAction,
    upserts,
    returning,
  };
}

/** ON CONFLICT DO UPDATE の式評価用: 非修飾は対象表、excluded.x は excluded 側を参照する。 */
function bindExprInUpsertScope(
  exprNode: Node,
  targetScope: { columns: ScopeColumn[]; rowidSources: RowidSource[] },
  excludedScope: { columns: ScopeColumn[]; rowidSources: RowidSource[] },
  state: BindState,
): BoundExpr {
  // excluded は修飾付き (excluded.col) でのみ解決されるように、outerScopes[0] ではなく
  // 対象表スコープ + excluded 修飾専用エントリを直接渡す。
  // ただし非修飾列解決時に excluded と曖昧にならないよう、target の列だけ colName を持たせ、
  // member_expr (excluded.col) のときだけ excludedScope から解決する。
  const scope: BindScope = {
    columns: [
      ...targetScope.columns,
      ...excludedScope.columns.map((c) => ({
        ...c,
        // 非修飾探索と衝突しない専用別名でなく、resolveIdentifierInScope が
        // foldedTable === "excluded" のときに一致するよう特殊処理するよりも、
        // 先に AST を走査して `excluded.x` だけ別扱いすれば完全に明快。
        tableAlias: "__excluded_only__",
      })),
    ],
    rowidSources: targetScope.rowidSources,
    outerScopes: [],
  };
  void scope;
  const targetOnlyScope: BindScope = {
    columns: targetScope.columns,
    rowidSources: targetScope.rowidSources,
    outerScopes: [],
  };
  const combinedWithExcluded: BindScope = {
    columns: [...targetScope.columns, ...excludedScope.columns],
    rowidSources: targetScope.rowidSources,
    outerScopes: [],
  };

  // AST 上で `excluded.x` と非修飾列を明確に分離してバインドする
  const walk = (n: Node): BoundExpr => {
    if (
      n.type === "member_expr" &&
      n.object.type === "identifier" &&
      asciiFold(n.object.name) === "excluded"
    ) {
      const hit = resolveIdentifierInScope("excluded", n.property.name, combinedWithExcluded);
      if (!hit) throw new SqlError(`no such column: excluded.${n.property.name}`);
      return hit;
    }
    if (n.type === "identifier") {
      return bindExpr(n, targetOnlyScope, state, { allowAgg: false });
    }
    if (n.type === "member_expr") {
      return bindExpr(n, combinedWithExcluded, state, { allowAgg: false });
    }
    if (n.type === "paren_expr" && n.expr.type !== "select_stmt" && n.expr.type !== "compound_select_stmt") {
      return walk(n.expr);
    }
    if (n.type === "binary_expr" && typeof n.operator === "string") {
      const op = n.operator === "==" ? "=" : n.operator === "<>" ? "!=" : n.operator;
      return {
        kind: "binary",
        op: op as Extract<BoundExpr, { kind: "binary" }>["op"],
        left: walk(n.left),
        right: walk(n.right),
      };
    }
    if (n.type === "binary_expr") {
      const joined = extractKeywords(n.operator).join(" ");
      if (joined === "AND" || joined === "OR") {
        return { kind: "binary", op: joined, left: walk(n.left), right: walk(n.right) };
      }
      if (joined === "COLLATE") {
        return { kind: "collate", expr: walk(n.left), collation: parseCollationName(n.right.name) };
      }
      if (joined === "IS" || joined === "IS NOT") {
        if (n.right.type === "null_literal") {
          return { kind: "is_null", expr: walk(n.left), negated: joined === "IS NOT" };
        }
        return { kind: "binary", op: joined, left: walk(n.left), right: walk(n.right) };
      }
    }
    if (n.type === "prefix_op_expr") {
      const kws = extractKeywords(n.operator);
      if (kws[0] === "NOT") return { kind: "unary", op: "NOT", expr: walk(n.expr) };
      if (n.operator === "-" && n.expr.type === "number_literal") {
        return { kind: "literal", value: parseNumberLiteralText(n.expr.text, true) };
      }
      if (n.operator === "-" || n.operator === "+" || n.operator === "~") {
        return { kind: "unary", op: n.operator, expr: walk(n.expr) };
      }
    }
    if (n.type === "postfix_op_expr") {
      const kws = extractKeywords(n.operator);
      return { kind: "is_null", expr: walk(n.expr), negated: kws[0] !== "ISNULL" };
    }
    if (n.type === "func_call" && !n.over && !n.filter) {
      const fnName = asciiFold(n.name.name);
      if (!KNOWN_SCALAR_FUNCS.has(fnName)) throw new SqlError(`no such function: ${n.name.name}`);
      const rawItems: Node[] = n.args?.expr?.args?.items ?? [];
      return { kind: "func", name: fnName, args: rawItems.map(walk) };
    }
    if (n.type === "case_expr") {
      const base = n.expr ? walk(n.expr) : undefined;
      const whens: BoundCaseWhen[] = [];
      let elseExpr: BoundExpr | undefined;
      for (const cl of n.clauses as Node[]) {
        if (cl.type === "case_when") whens.push({ cond: walk(cl.condition), result: walk(cl.result) });
        else if (cl.type === "case_else") elseExpr = walk(cl.result);
      }
      return { kind: "case", base, whens, elseExpr };
    }
    if (n.type === "cast_expr") {
      const arg = n.args.expr;
      const { declaredType } = extractDeclaredType(arg.dataType);
      return {
        kind: "cast",
        expr: walk(arg.expr),
        targetType: declaredType,
        targetAffinity: columnAffinity(declaredType),
      };
    }
    return bindExpr(n, targetOnlyScope, state, { allowAgg: false });
  };
  return walk(exprNode);
}

function bindSetAssignments(
  setClause: Node,
  table: TableSchema,
  bindValue: (exprNode: Node) => BoundExpr,
): BoundAssignment[] {
  const assignments: BoundAssignment[] = [];
  for (const item of setClause.assignments.items as Node[]) {
    if (item.column.type !== "identifier") {
      throw new UnsupportedError("multi-column SET (a, b) = (...)");
    }
    const colName = item.column.name as string;
    const col = table.columns.find((c) => asciiFold(c.name) === asciiFold(colName));
    if (!col) throw new SqlError(`no such column: ${colName}`);
    if (astContainsAggregate(item.expr)) {
      throw new SqlError("misuse of aggregate in SET clause");
    }
    assignments.push({ column: col, expr: bindValue(item.expr) });
  }
  return assignments;
}

function bindUpdateStmt(stmt: Node, state: BindState): BoundUpdateStmt {
  const clauses = stmt.clauses as Node[];
  let activeState = state;
  let updateClause: Node | undefined;
  let setClause: Node | undefined;
  let whereClause: Node | undefined;
  let orderByClause: Node | undefined;
  let limitClause: Node | undefined;
  let returningClause: Node | undefined;

  for (const cl of clauses) {
    switch (cl.type) {
      case "with_clause":
        activeState = bindWithClause(cl, state, []);
        break;
      case "update_clause":
        updateClause = cl;
        break;
      case "set_clause":
        setClause = cl;
        break;
      case "from_clause":
        throw new UnsupportedError("UPDATE ... FROM");
      case "where_clause":
        whereClause = cl;
        break;
      case "order_by_clause":
        orderByClause = cl;
        break;
      case "limit_clause":
        limitClause = cl;
        break;
      case "returning_clause":
        returningClause = cl;
        break;
      default:
        throw new UnsupportedError(`UPDATE clause "${cl.type}"`);
    }
  }

  if (!updateClause || !setClause) throw new SqlError("incomplete UPDATE statement");
  const conflictAction = parseConflictAction(updateClause.orAction, false);
  let targetNode = updateClause.tables.items[0] as Node;
  if (targetNode.type === "indexed_table" || targetNode.type === "not_indexed_table") {
    targetNode = targetNode.table;
  }
  let aliasName: string | undefined;
  if (targetNode.type === "alias") {
    aliasName = targetNode.alias.name as string;
    targetNode = targetNode.expr;
  }
  const { name: tableName } = unwrapSchemaObject(targetNode);
  const table = activeState.catalog.tablesByFoldedName.get(asciiFold(tableName));
  if (!table) throw new SqlError(`no such table: ${tableName}`);
  const effectiveAlias = aliasName ?? table.name;

  const { columns, rowidSources } = makePhysicalTableScope(table, effectiveAlias);
  const scope: BindScope = { columns, rowidSources, outerScopes: [] };

  const assignments = bindSetAssignments(setClause, table, (e) =>
    bindExpr(e, scope, activeState, { allowAgg: false }),
  );
  let where: BoundExpr | undefined;
  if (whereClause) {
    if (astContainsAggregate(whereClause.expr)) {
      throw new SqlError("misuse of aggregate in WHERE clause");
    }
    where = bindExpr(whereClause.expr, scope, activeState, { allowAgg: false });
  }
  const outSchema: OutputColumn[] = table.physicalSlots.map((ps) => {
    const c = table.columns.find((col) => col.slotIndex === ps.slotIndex);
    return {
      name: c?.name ?? "rowid",
      affinity: c?.affinity ?? "INTEGER",
      collation: c?.collation ?? "BINARY",
    };
  });
  const orderBy = orderByClause
    ? bindOrderByClause(
        orderByClause,
        (e) => bindExpr(e, scope, activeState, { allowAgg: false }),
        outSchema,
      )
    : undefined;
  const lim = limitClause ? bindLimitClause(limitClause, scope, activeState) : undefined;
  const returning = returningClause
    ? bindReturningClause(returningClause, table, effectiveAlias, activeState)
    : undefined;

  return {
    kind: "update",
    table,
    alias: effectiveAlias,
    conflictAction,
    assignments,
    where,
    orderBy,
    limit: lim?.limit,
    offset: lim?.offset,
    returning,
  };
}

function bindDeleteStmt(stmt: Node, state: BindState): BoundDeleteStmt {
  const clauses = stmt.clauses as Node[];
  let activeState = state;
  let deleteClause: Node | undefined;
  let whereClause: Node | undefined;
  let orderByClause: Node | undefined;
  let limitClause: Node | undefined;
  let returningClause: Node | undefined;

  for (const cl of clauses) {
    switch (cl.type) {
      case "with_clause":
        activeState = bindWithClause(cl, state, []);
        break;
      case "delete_clause":
        deleteClause = cl;
        break;
      case "where_clause":
        whereClause = cl;
        break;
      case "order_by_clause":
        orderByClause = cl;
        break;
      case "limit_clause":
        limitClause = cl;
        break;
      case "returning_clause":
        returningClause = cl;
        break;
      default:
        throw new UnsupportedError(`DELETE clause "${cl.type}"`);
    }
  }

  if (!deleteClause) throw new SqlError("incomplete DELETE statement");
  let targetNode = deleteClause.tables.items[0] as Node;
  if (targetNode.type === "indexed_table" || targetNode.type === "not_indexed_table") {
    targetNode = targetNode.table;
  }
  let aliasName: string | undefined;
  if (targetNode.type === "alias") {
    aliasName = targetNode.alias.name as string;
    targetNode = targetNode.expr;
  }
  const { name: tableName } = unwrapSchemaObject(targetNode);
  const table = activeState.catalog.tablesByFoldedName.get(asciiFold(tableName));
  if (!table) throw new SqlError(`no such table: ${tableName}`);
  const effectiveAlias = aliasName ?? table.name;

  const { columns, rowidSources } = makePhysicalTableScope(table, effectiveAlias);
  const scope: BindScope = { columns, rowidSources, outerScopes: [] };

  let where: BoundExpr | undefined;
  if (whereClause) {
    if (astContainsAggregate(whereClause.expr)) {
      throw new SqlError("misuse of aggregate in WHERE clause");
    }
    where = bindExpr(whereClause.expr, scope, activeState, { allowAgg: false });
  }
  const outSchema: OutputColumn[] = table.physicalSlots.map((ps) => {
    const c = table.columns.find((col) => col.slotIndex === ps.slotIndex);
    return {
      name: c?.name ?? "rowid",
      affinity: c?.affinity ?? "INTEGER",
      collation: c?.collation ?? "BINARY",
    };
  });
  const orderBy = orderByClause
    ? bindOrderByClause(
        orderByClause,
        (e) => bindExpr(e, scope, activeState, { allowAgg: false }),
        outSchema,
      )
    : undefined;
  const lim = limitClause ? bindLimitClause(limitClause, scope, activeState) : undefined;
  const returning = returningClause
    ? bindReturningClause(returningClause, table, effectiveAlias, activeState)
    : undefined;

  return {
    kind: "delete",
    table,
    alias: effectiveAlias,
    where,
    orderBy,
    limit: lim?.limit,
    offset: lim?.offset,
    returning,
  };
}

// ---- トップレベル公開 API ----

/** 単一 AST 節を現在のカタログスナップショットに対してバインドする。 */
export function bindAstStatement(ast: Node, catalog: CatalogSnapshot): BoundStatement {
  const state = new BindState(catalog);

  switch (ast.type) {
    case "select_stmt":
    case "compound_select_stmt":
      return { kind: "query", plan: bindQueryNode(ast, state, []) };

    case "create_table_stmt":
      return { kind: "ddl", mutation: bindCreateTable(ast) };

    case "drop_table_stmt": {
      const { name } = unwrapSchemaObject(ast.tables.items[0]);
      return {
        kind: "ddl",
        mutation: { kind: "drop_table", name, ifExists: Boolean(ast.ifExistsKw) },
      };
    }

    case "alter_table_stmt":
      return { kind: "ddl", mutation: bindAlterTable(ast) };

    case "create_index_stmt":
      return { kind: "ddl", mutation: bindCreateIndex(ast, catalog) };

    case "drop_index_stmt": {
      const { name } = unwrapSchemaObject(ast.indexes.items[0]);
      return {
        kind: "ddl",
        mutation: { kind: "drop_index", name, ifExists: Boolean(ast.ifExistsKw) },
      };
    }

    case "insert_stmt":
      return bindInsertStmt(ast, state);

    case "update_stmt":
      return bindUpdateStmt(ast, state);

    case "delete_stmt":
      return bindDeleteStmt(ast, state);

    case "start_transaction_stmt": {
      const bh = String(ast.behaviorKw?.name ?? "DEFERRED").toUpperCase();
      return {
        kind: "begin",
        behavior: bh === "IMMEDIATE" ? "IMMEDIATE" : bh === "EXCLUSIVE" ? "EXCLUSIVE" : "DEFERRED",
      };
    }

    case "commit_transaction_stmt":
      return { kind: "commit" };

    case "rollback_transaction_stmt":
      return {
        kind: "rollback",
        savepoint: ast.savepoint ? (ast.savepoint.savepoint.name as string) : undefined,
      };

    case "savepoint_stmt":
      return { kind: "savepoint", name: ast.savepoint.name as string };

    case "release_savepoint_stmt":
      return { kind: "release", name: ast.savepoint.name as string };

    case "explain_stmt":
      return {
        kind: "explain",
        queryPlan: Boolean(ast.queryPlanKw),
        inner: bindAstStatement(ast.statement, catalog),
      };

    // 規則 4: 非対応の SQL 文を構文だけで静的に拒否する
    case "create_trigger_stmt":
    case "drop_trigger_stmt":
      throw new UnsupportedError("TRIGGER statements");
    case "create_view_stmt":
    case "drop_view_stmt":
      throw new UnsupportedError("VIEW statements");
    case "attach_database_stmt":
    case "detach_database_stmt":
      throw new UnsupportedError("ATTACH / DETACH DATABASE");
    case "pragma_stmt":
      throw new UnsupportedError("PRAGMA statements");
    case "vacuum_stmt":
      throw new UnsupportedError("VACUUM");
    case "analyze_stmt":
      throw new UnsupportedError("ANALYZE");
    case "reindex_stmt":
      throw new UnsupportedError("REINDEX");

    default:
      throw new UnsupportedError(`statement "${ast.type}"`);
  }
}

/** 1 本以上の SQL 文を構文解析し、カタログに対してバインド済み IR 列を返す。 */
export function bindSql(sql: string, catalog: CatalogSnapshot): BoundStatement[] {
  const asts = parseSql(sql);
  return asts.map((ast) => bindAstStatement(ast, catalog));
}

/** 単一 SQL 文をバインドする。複数文や空入力は SqlError を投げる。 */
export function bindSingleStatement(sql: string, catalog: CatalogSnapshot): BoundStatement {
  const stmts = bindSql(sql, catalog);
  if (stmts.length === 0) throw new SqlError("empty SQL statement");
  if (stmts.length > 1) throw new SqlError("expected a single SQL statement");
  return stmts[0]!;
}
