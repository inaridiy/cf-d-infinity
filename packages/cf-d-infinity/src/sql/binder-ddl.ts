// DDL AST → `CatalogDdlMutation` バインダ (`CREATE/DROP/ALTER TABLE`, `CREATE/DROP INDEX`)。
//
// 規則 4 静的ゲート: TEMP/VIRTUAL TABLE, STRICT, GENERATED ALWAYS, CHECK, FOREIGN KEY,
// ON CONFLICT FAIL/ROLLBACK, ALTER DROP/RENAME COLUMN, 部分索引・式索引を構文のみで決定的に拒否する。

import type { SortDirection } from "../codec/key";
import type {
  CatalogDdlMutation,
  CatalogSnapshot,
  IndexKind,
  NewColumnSpec,
  NewIndexColumnRef,
  NewInlineIndexSpec,
  RowidMode,
} from "../contracts/phase1";
import { SqlError, UnsupportedError } from "../errors";
import {
  asciiFold,
  columnAffinity,
  sqlBlob,
  sqlInt,
  sqlNull,
  sqlText,
  type Affinity,
  type Collation,
  type SqlValue,
} from "../value";
import {
  BindState,
  bindExpr,
  extractDeclaredType,
  extractKeywords,
  parseCollationName,
  parseDirection,
  parseNumberLiteralText,
  rejectUnsupportedConstraintOnConflict,
  unwrapSchemaObject,
  type BindScope,
} from "./binder-scope";
import { evalExprSync } from "./expr";
import type { Node } from "./parser";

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
    return sqlText(exprNode.name);
  }
  if (exprNode.type === "func_call" && !exprNode.args) {
    const fn = asciiFold(exprNode.name.name);
    if (fn === "current_date" || fn === "current_time" || fn === "current_timestamp") {
      throw new UnsupportedError(`non-constant DEFAULT ${exprNode.name.name}`);
    }
  }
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

export function bindCreateTable(stmt: Node): CatalogDdlMutation {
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

export function bindCreateIndex(stmt: Node, catalog: CatalogSnapshot): CatalogDdlMutation {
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

  let kind_: IndexKind;
  if (isUnique) {
    kind_ = "unique";
  } else {
    const firstIdxCol = cols[0]!;
    const tableCol = table.columns.find(
      (c) => asciiFold(c.name) === asciiFold(firstIdxCol.columnName),
    )!;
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

export function bindAlterTable(stmt: Node): CatalogDdlMutation {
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
