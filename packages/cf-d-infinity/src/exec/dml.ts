// DML 実行器 (`INSERT` / `UPDATE` / `DELETE`)。
//
// 設計:
// - すべての列に `applyAffinity`、IPK 型整合チェック、`NOT NULL` 検証、`d/` 主キーおよび `u/` 一意索引の
//   衝突検査を厳密に実行する。
// - インデックス KV ペイロード規約:
//     * データ行 (`d/.../0`): `value = encodeRow(physicalSlots)`
//     * ローカル/グローバル二次索引 (`d/.../idxId`, `g/`): `value = encodeRow(idxValues)`
//     * 一意索引 (`u/`): `value = encodeRow([...uniqueValues, ...pkValues])`
// - 文単位の原子性 (`ON CONFLICT ABORT`): 文の開始時に `txn.createSavepoint()` を取り、
//   途中で `ConstraintError` やエラーが発生した場合は `txn.rollbackToSavepoint(sp)` で
//   その文の未確定書込だけを巻き戻す (明示 BEGIN 取引は開いたまま保たれる)。
// - `OR IGNORE`, `OR REPLACE`, `ON CONFLICT (...) DO NOTHING / DO UPDATE (excluded.*)`, `RETURNING` に対応。

import {
  bytesEqual,
  encodeDataRowKey,
  encodeGlobalIndexKey,
  encodeLocalIndexKey,
  encodeUniqueIndexKey,
  slot16Of,
} from "../codec/key";
import { decodeRow, encodeRow } from "../codec/row";
import type {
  IndexSchema,
  TableSchema,
  TxnHandle,
  WriteOp,
} from "../contracts/phase1";
import { ConstraintError, ResourceLimitError, SqlError } from "../errors";
import {
  INT64_MAX,
  INT64_MIN,
  applyAffinity,
  sqlInt,
  type SqlValue,
} from "../value";
import {
  evalExprAsync,
  evalExprSync,
  exprContainsSubquery,
  toSqliteBool,
  type BoundExpr,
  type EvalContext,
} from "../sql/expr";
import { optimizeAndPlan, type OptimizeOptions } from "../sql/optimizer";
import type {
  BoundAssignment,
  BoundDeleteStmt,
  BoundInsertStmt,
  BoundReturningSpec,
  BoundUpdateStmt,
  BoundUpsertClause,
  ConflictAction,
  LogicalPlan,
  OrderByItem,
  OutputColumn,
  ScanColumnSpec,
} from "../sql/plan";
import {
  DEFAULT_MAX_OPERATOR_BYTES,
  decodeFullTableRow,
  estimateRowBytes,
} from "./coprocessor";
import { buildEvalContext, collectPlanRows, type ExecRuntime } from "./operators";

export interface DmlResult {
  readonly changes: number;
  readonly columns: string[];
  readonly rows: SqlValue[][];
}

// ---- キー・インデックス管理ヘルパ ----

function extractPkValues(table: TableSchema, slots: readonly SqlValue[]): SqlValue[] {
  return table.pkColumns.map((pk) => slots[pk.slotIndex] ?? null);
}

function encodeRowDataKey(table: TableSchema, slots: readonly SqlValue[]): Uint8Array {
  const pkVals = extractPkValues(table, slots);
  const pkDirs = table.pkColumns.map((c) => c.dir);
  const pkColls = table.pkColumns.map((c) => c.collation);
  const slot = slot16Of(pkVals[0] ?? null, pkColls[0] ?? "BINARY");
  return encodeDataRowKey(slot, table.tableId, pkVals, pkDirs, pkColls);
}

function encodeIndexEntryForRow(
  table: TableSchema,
  index: IndexSchema,
  slots: readonly SqlValue[],
): { key: Uint8Array; value: Uint8Array; hasNull: boolean } {
  const idxVals = index.keyColumns.map((ic) => slots[ic.slotIndex] ?? null);
  const idxDirs = index.keyColumns.map((ic) => ic.dir);
  const idxColls = index.keyColumns.map((ic) => ic.collation);
  const pkVals = extractPkValues(table, slots);
  const pkDirs = table.pkColumns.map((pk) => pk.dir);
  const pkColls = table.pkColumns.map((pk) => pk.collation);

  if (index.kind === "local") {
    const slot = slot16Of(pkVals[0] ?? null, pkColls[0] ?? "BINARY");
    return {
      key: encodeLocalIndexKey(
        slot,
        table.tableId,
        index.indexId,
        idxVals,
        pkVals,
        idxDirs,
        pkDirs,
        idxColls,
        pkColls,
      ),
      value: encodeRow(idxVals),
      hasNull: idxVals.some((v) => v === null),
    };
  }
  if (index.kind === "global") {
    return {
      key: encodeGlobalIndexKey(
        table.tableId,
        index.indexId,
        idxVals,
        pkVals,
        idxDirs,
        pkDirs,
        idxColls,
        pkColls,
      ),
      value: encodeRow(idxVals),
      hasNull: idxVals.some((v) => v === null),
    };
  }
  // unique (`u/`): value = encodeRow([...uniqueValues, ...pkValues])
  const hasNull = idxVals.some((v) => v === null || (v.tag === "real" && Number.isNaN(v.value)));
  return {
    key: encodeUniqueIndexKey(
      table.tableId,
      index.indexId,
      idxVals,
      pkVals,
      idxDirs,
      pkDirs,
      idxColls,
      pkColls,
    ),
    value: encodeRow([...idxVals, ...pkVals]),
    hasNull,
  };
}

function buildDeleteOpsForRow(table: TableSchema, oldSlots: readonly SqlValue[]): WriteOp[] {
  const ops: WriteOp[] = [{ kind: "delete", key: encodeRowDataKey(table, oldSlots) }];
  for (const idx of table.indexes) {
    if (idx.state === "absent") continue;
    const ent = encodeIndexEntryForRow(table, idx, oldSlots);
    ops.push({ kind: "delete", key: ent.key });
  }
  return ops;
}

function buildInsertOpsForRow(table: TableSchema, newSlots: readonly SqlValue[]): WriteOp[] {
  const ops: WriteOp[] = [
    { kind: "put", key: encodeRowDataKey(table, newSlots), value: encodeRow(newSlots) },
  ];
  for (const idx of table.indexes) {
    if (idx.state === "absent" || idx.state === "delete_only") continue;
    const ent = encodeIndexEntryForRow(table, idx, newSlots);
    ops.push({ kind: "put", key: ent.key, value: ent.value });
  }
  return ops;
}

/** INTEGER PRIMARY KEY 列への厳密整数変換 (SQLite は非整数文字列・小数を datatype mismatch で拒否)。 */
function coerceIpkValue(v: SqlValue): SqlValue {
  if (v === null) return null;
  const aff = applyAffinity(v, "INTEGER");
  if (aff === null) return null;
  if (aff.tag === "int") return aff;
  if (aff.tag === "real" && Number.isFinite(aff.value) && Math.trunc(aff.value) === aff.value) {
    if (aff.value >= Number(INT64_MIN) && aff.value < 9223372036854775808.0) {
      return sqlInt(BigInt(aff.value));
    }
  }
  throw new SqlError("datatype mismatch");
}

/** 列の親和性適用 + IPK 非 NULL 検証 + NOT NULL 検証 (INSERT / UPSERT / UPDATE 共通)。 */
function validateAndCoerceRow(
  table: TableSchema,
  slots: SqlValue[],
  conflictAction: ConflictAction,
): boolean {
  for (const col of table.columns) {
    let val = slots[col.slotIndex] ?? null;
    const isIpk = table.rowidMode === "ipk" && table.pkColumns[0]?.columnId === col.columnId;
    if (isIpk) {
      val = coerceIpkValue(val);
      // SQLite: INTEGER PRIMARY KEY は INSERT 自動採番後に NULL を許さず、
      // UPDATE / ON CONFLICT DO UPDATE で NULL へ書き換えることも禁止。
      if (val === null) {
        if (conflictAction === "IGNORE") return false;
        throw new ConstraintError(`NOT NULL constraint failed: ${table.name}.${col.name}`);
      }
    } else {
      val = applyAffinity(val, col.affinity);
    }
    if (val === null && col.notNull) {
      if (conflictAction === "IGNORE") return false;
      throw new ConstraintError(`NOT NULL constraint failed: ${table.name}.${col.name}`);
    }
    slots[col.slotIndex] = val;
  }
  return true;
}

interface ConflictHit {
  readonly kind: "pk" | "unique";
  readonly constraintSlots: readonly number[];
  readonly existingDataKey: Uint8Array;
  readonly existingSlots: SqlValue[];
  readonly label: string;
}

/** 新規行 `newSlots` が既存行 (`selfDataKey` を除く) と PK / UNIQUE 衝突するすべての行を検出する。 */
async function detectConflicts(
  txn: TxnHandle,
  table: TableSchema,
  newSlots: readonly SqlValue[],
  selfDataKey?: Uint8Array,
): Promise<ConflictHit[]> {
  const hits: ConflictHit[] = [];
  const seenKeys: Uint8Array[] = [];

  const alreadySeen = (k: Uint8Array): boolean => seenKeys.some((s) => bytesEqual(s, k));

  // 1. 主キー (`d/`) 衝突検査
  const newDataKey = encodeRowDataKey(table, newSlots);
  if (!selfDataKey || !bytesEqual(newDataKey, selfDataKey)) {
    const existingRaw = await txn.getPoint(newDataKey);
    if (existingRaw !== null) {
      seenKeys.push(newDataKey);
      hits.push({
        kind: "pk",
        constraintSlots: table.pkColumns.map((c) => c.slotIndex),
        existingDataKey: newDataKey,
        existingSlots: decodeFullTableRow(existingRaw, table),
        label: `UNIQUE constraint failed: ${table.name}.${table.pkColumns.map((c) => table.columns.find((col) => col.slotIndex === c.slotIndex)?.name ?? "rowid").join(", ")}`,
      });
    }
  }

  // 2. 一意索引 (`u/`) 衝突検査 (NULL を含む場合は SQLite 仕様上衝突しない)
  for (const idx of table.indexes) {
    if (idx.kind !== "unique" || idx.state === "absent") continue;
    const ent = encodeIndexEntryForRow(table, idx, newSlots);
    if (ent.hasNull) continue;
    const existingIdxRaw = await txn.getPoint(ent.key);
    if (existingIdxRaw === null) continue;

    // 既存の一意エントリから対象データ行の PK を取得し本体行を読む
    const decoded = decodeRow(existingIdxRaw);
    const pkVals = decoded.slice(idx.keyColumns.length, idx.keyColumns.length + table.pkColumns.length);
    const pkDirs = table.pkColumns.map((c) => c.dir);
    const pkColls = table.pkColumns.map((c) => c.collation);
    const slot = slot16Of(pkVals[0] ?? null, pkColls[0] ?? "BINARY");
    const targetDataKey = encodeDataRowKey(slot, table.tableId, pkVals, pkDirs, pkColls);

    if (selfDataKey && bytesEqual(targetDataKey, selfDataKey)) continue;
    if (alreadySeen(targetDataKey)) continue;

    const existingRowRaw = await txn.getPoint(targetDataKey);
    if (existingRowRaw === null) continue;
    seenKeys.push(targetDataKey);
    hits.push({
      kind: "unique",
      constraintSlots: idx.keyColumns.map((c) => c.slotIndex),
      existingDataKey: targetDataKey,
      existingSlots: decodeFullTableRow(existingRowRaw, table),
      label: `UNIQUE constraint failed: ${table.name}.${idx.keyColumns.map((c) => table.columns.find((col) => col.slotIndex === c.slotIndex)?.name ?? "").join(", ")}`,
    });
  }

  return hits;
}

function upsertMatchesConflict(upsert: BoundUpsertClause, hit: ConflictHit): boolean {
  if (!upsert.targetSlotIndexes) return true;
  if (upsert.targetSlotIndexes.length !== hit.constraintSlots.length) return false;
  const targetSet = new Set(upsert.targetSlotIndexes);
  return hit.constraintSlots.every((s) => targetSet.has(s));
}

async function evalReturningRow(
  returning: BoundReturningSpec,
  slots: readonly SqlValue[],
  ctx: EvalContext,
): Promise<SqlValue[]> {
  const out: SqlValue[] = new Array(returning.exprs.length);
  for (let i = 0; i < returning.exprs.length; i++) {
    const e = returning.exprs[i]!;
    out[i] = exprContainsSubquery(e)
      ? await evalExprAsync(e, slots, ctx)
      : evalExprSync(e, slots, ctx);
  }
  return out;
}

/**
 * UPDATE / DELETE の対象行を `LogicalScan -> Filter -> Sort -> Limit` として構築する。
 * オプティマイザ経由で実行することで、PK/索引点引の最小 ReadSpan だけを記録し、
 * `collectPlanRows` で全対象行を先に実体化するため Halloween 問題とメモリ上限も同時に担保する。
 */
function buildDmlTargetPlan(
  table: TableSchema,
  alias: string,
  where?: BoundExpr,
  orderBy?: readonly OrderByItem[],
  limit?: BoundExpr,
  offset?: BoundExpr,
): LogicalPlan {
  const columns: ScanColumnSpec[] = [];
  const schema: OutputColumn[] = [];
  for (const ps of table.physicalSlots) {
    const col = table.columns.find((c) => c.slotIndex === ps.slotIndex);
    const isHiddenRowid = table.rowidMode === "hidden_rowid" && ps.slotIndex === 0;
    const isIpk =
      table.rowidMode === "ipk" && table.pkColumns[0]?.slotIndex === ps.slotIndex;
    const name = col?.name ?? (isHiddenRowid ? "rowid" : `__dropped_${ps.slotIndex}`);
    const affinity = col?.affinity ?? (isHiddenRowid ? "INTEGER" : "BLOB");
    const collation = col?.collation ?? "BINARY";
    columns.push({
      slotIndex: ps.slotIndex,
      columnId: ps.columnId,
      name,
      affinity,
      collation,
      isRowid: isHiddenRowid || isIpk,
    });
    schema.push({
      name,
      tableName: alias,
      affinity,
      collation,
      hasCollation: true,
    });
  }

  let plan: LogicalPlan = {
    kind: "scan",
    tableId: table.tableId,
    tableName: table.name,
    alias,
    table,
    columns,
    predicates: [],
    schema,
  };
  if (where) {
    plan = { kind: "filter", input: plan, predicate: where, schema };
  }
  if (orderBy && orderBy.length > 0) {
    plan = { kind: "sort", input: plan, orderBy, schema };
  }
  if (limit) {
    plan = { kind: "limit", input: plan, limit, offset, schema };
  }
  return plan;
}

function makeReturnedCollector(maxBytes: number): {
  rows: SqlValue[][];
  push: (row: SqlValue[]) => void;
} {
  const rows: SqlValue[][] = [];
  let bytes = 0;
  return {
    rows,
    push(row: SqlValue[]): void {
      bytes += estimateRowBytes(row);
      if (bytes > maxBytes) {
        throw new ResourceLimitError(
          `DML RETURNING buffer exceeded memory limit (${bytes} > ${maxBytes} bytes)`,
        );
      }
      rows.push(row);
    },
  };
}

// ---- INSERT 実行 ----

export async function executeInsert(
  stmt: BoundInsertStmt,
  txn: TxnHandle,
  params: readonly SqlValue[],
  optOptions?: OptimizeOptions,
  nowMs?: number,
): Promise<DmlResult> {
  const maxBytes = optOptions?.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
  const rt: ExecRuntime = {
    txn,
    params,
    nowMs,
    optOptions,
    maxMemoryBytes: maxBytes,
    uncorrelatedCache: new Map(),
  };
  const ctx = buildEvalContext(rt);
  const table = stmt.table;

  // 1. 供給元行を先に実体化 (INSERT INTO t SELECT ... FROM t の Halloween 問題を防ぐ)
  let sourceRows: SqlValue[][];
  if (stmt.defaultValues) {
    sourceRows = [[]];
  } else {
    const phys = optimizeAndPlan(stmt.source!, {
      ...optOptions,
      params,
      nowMs,
      maxMemoryBytes: maxBytes,
    });
    sourceRows = await collectPlanRows(phys, rt);
  }

  const sp = txn.createSavepoint();
  const returned = makeReturnedCollector(maxBytes);
  let changes = 0;

  try {
    for (const srcRow of sourceRows) {
      // デフォルト値で全物理スロットを初期化
      const slots: SqlValue[] = table.physicalSlots.map((ps) => ps.defaultValue);

      // ターゲット列を埋める
      if (!stmt.defaultValues) {
        for (let i = 0; i < stmt.targetColumns.length; i++) {
          const col = stmt.targetColumns[i]!;
          slots[col.slotIndex] = srcRow[i] ?? null;
        }
      }

      // rowid / IPK 自動採番
      if (table.rowidMode === "hidden_rowid") {
        const rid = await txn.allocateRowid(table.tableId);
        slots[0] = sqlInt(rid);
      } else if (table.rowidMode === "ipk") {
        const pkSlot = table.pkColumns[0]!.slotIndex;
        if (slots[pkSlot] === null) {
          const rid = await txn.allocateRowid(table.tableId);
          slots[pkSlot] = sqlInt(rid);
        }
      }

      // 型親和性 + IPK 非 NULL + NOT NULL 検証
      if (!validateAndCoerceRow(table, slots, stmt.conflictAction)) {
        continue; // OR IGNORE
      }

      // PK / UNIQUE 衝突検査
      const hits = await detectConflicts(txn, table, slots);
      if (hits.length > 0) {
        // ON CONFLICT (UPSERT) があれば先に適用
        let handledByUpsert = false;
        if (stmt.upserts.length > 0) {
          const primaryHit = hits[0]!;
          const matchingUpsert = stmt.upserts.find((u) => upsertMatchesConflict(u, primaryHit));
          if (matchingUpsert) {
            handledByUpsert = true;
            if (matchingUpsert.action === "NOTHING") {
              continue;
            }
            // DO UPDATE SET ... [WHERE ...]
            const evalRow = [...primaryHit.existingSlots, ...slots];
            if (matchingUpsert.where) {
              const condVal = exprContainsSubquery(matchingUpsert.where)
                ? await evalExprAsync(matchingUpsert.where, evalRow, ctx)
                : evalExprSync(matchingUpsert.where, evalRow, ctx);
              if (toSqliteBool(condVal) !== true) {
                continue;
              }
            }
            const updatedSlots = [...primaryHit.existingSlots];
            await applyAssignmentsInPlace(matchingUpsert.assignments ?? [], evalRow, updatedSlots, ctx);
            if (!validateAndCoerceRow(table, updatedSlots, stmt.conflictAction)) {
              continue;
            }
            const updateHits = await detectConflicts(txn, table, updatedSlots, primaryHit.existingDataKey);
            if (updateHits.length > 0) {
              if (stmt.conflictAction === "IGNORE") continue;
              if (stmt.conflictAction === "REPLACE") {
                for (const uh of updateHits) {
                  txn.stageWrites(buildDeleteOpsForRow(table, uh.existingSlots));
                }
              } else {
                throw new ConstraintError(updateHits[0]!.label);
              }
            }
            txn.stageWrites([
              ...buildDeleteOpsForRow(table, primaryHit.existingSlots),
              ...buildInsertOpsForRow(table, updatedSlots),
            ]);
            changes++;
            if (stmt.returning) {
              returned.push(await evalReturningRow(stmt.returning, updatedSlots, ctx));
            }
          }
        }

        if (handledByUpsert) continue;

        if (stmt.conflictAction === "IGNORE") {
          continue;
        }
        if (stmt.conflictAction === "REPLACE") {
          for (const h of hits) {
            txn.stageWrites(buildDeleteOpsForRow(table, h.existingSlots));
          }
        } else {
          throw new ConstraintError(hits[0]!.label);
        }
      }

      txn.stageWrites(buildInsertOpsForRow(table, slots));
      changes++;
      if (stmt.returning) {
        returned.push(await evalReturningRow(stmt.returning, slots, ctx));
      }
    }
  } catch (err) {
    txn.rollbackToSavepoint(sp);
    throw err;
  }

  return {
    changes,
    columns: stmt.returning ? stmt.returning.schema.map((c) => c.name) : [],
    rows: returned.rows,
  };
}

async function applyAssignmentsInPlace(
  assignments: readonly BoundAssignment[],
  evalRow: readonly SqlValue[],
  targetSlots: SqlValue[],
  ctx: EvalContext,
): Promise<void> {
  // SQLite 仕様: 全右辺式は更新前の行 (evalRow) で評価し、同一列への重複代入は最右が勝つ。
  const evaluated: SqlValue[] = new Array(assignments.length);
  for (let i = 0; i < assignments.length; i++) {
    const expr = assignments[i]!.expr;
    evaluated[i] = exprContainsSubquery(expr)
      ? await evalExprAsync(expr, evalRow, ctx)
      : evalExprSync(expr, evalRow, ctx);
  }
  for (let i = 0; i < assignments.length; i++) {
    targetSlots[assignments[i]!.column.slotIndex] = evaluated[i]!;
  }
}

// ---- UPDATE 実行 ----

export async function executeUpdate(
  stmt: BoundUpdateStmt,
  txn: TxnHandle,
  params: readonly SqlValue[],
  optOptions?: OptimizeOptions,
  nowMs?: number,
): Promise<DmlResult> {
  const maxBytes = optOptions?.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
  const rt: ExecRuntime = {
    txn,
    params,
    nowMs,
    optOptions,
    maxMemoryBytes: maxBytes,
    uncorrelatedCache: new Map(),
  };
  const ctx = buildEvalContext(rt);
  const table = stmt.table;

  // 1. オプティマイザ経由で対象行を実体化 (最小 ReadSpan + Halloween 問題防止 + メモリ上限)
  const targetLogical = buildDmlTargetPlan(
    table,
    stmt.alias,
    stmt.where,
    stmt.orderBy,
    stmt.limit,
    stmt.offset,
  );
  const targetPhys = optimizeAndPlan(targetLogical, {
    ...optOptions,
    params,
    nowMs,
    maxMemoryBytes: maxBytes,
  });
  const matchedRows = await collectPlanRows(targetPhys, rt);

  // 2. 文単位 Savepoint の下で更新を適用
  const sp = txn.createSavepoint();
  const returned = makeReturnedCollector(maxBytes);
  let changes = 0;

  try {
    for (const targetSlots of matchedRows) {
      const dataKey = encodeRowDataKey(table, targetSlots);
      // OR REPLACE 等で既に削除済みになっていないか確認し、最新の物理スロットを取得
      const stillThere = await txn.getPoint(dataKey);
      if (stillThere === null) continue;
      const oldSlots = decodeFullTableRow(stillThere, table);
      const newSlots = [...oldSlots];

      await applyAssignmentsInPlace(stmt.assignments, oldSlots, newSlots, ctx);

      if (!validateAndCoerceRow(table, newSlots, stmt.conflictAction)) {
        continue;
      }

      const hits = await detectConflicts(txn, table, newSlots, dataKey);
      if (hits.length > 0) {
        if (stmt.conflictAction === "IGNORE") continue;
        if (stmt.conflictAction === "REPLACE") {
          for (const h of hits) {
            txn.stageWrites(buildDeleteOpsForRow(table, h.existingSlots));
          }
        } else {
          throw new ConstraintError(hits[0]!.label);
        }
      }

      txn.stageWrites([
        ...buildDeleteOpsForRow(table, oldSlots),
        ...buildInsertOpsForRow(table, newSlots),
      ]);
      changes++;
      if (stmt.returning) {
        returned.push(await evalReturningRow(stmt.returning, newSlots, ctx));
      }
    }
  } catch (err) {
    txn.rollbackToSavepoint(sp);
    throw err;
  }

  return {
    changes,
    columns: stmt.returning ? stmt.returning.schema.map((c) => c.name) : [],
    rows: returned.rows,
  };
}

// ---- DELETE 実行 ----

export async function executeDelete(
  stmt: BoundDeleteStmt,
  txn: TxnHandle,
  params: readonly SqlValue[],
  optOptions?: OptimizeOptions,
  nowMs?: number,
): Promise<DmlResult> {
  const maxBytes = optOptions?.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
  const rt: ExecRuntime = {
    txn,
    params,
    nowMs,
    optOptions,
    maxMemoryBytes: maxBytes,
    uncorrelatedCache: new Map(),
  };
  const ctx = buildEvalContext(rt);
  const table = stmt.table;

  // 1. オプティマイザ経由で対象行を実体化 (最小 ReadSpan + Halloween 問題防止 + メモリ上限)
  const targetLogical = buildDmlTargetPlan(
    table,
    stmt.alias,
    stmt.where,
    stmt.orderBy,
    stmt.limit,
    stmt.offset,
  );
  const targetPhys = optimizeAndPlan(targetLogical, {
    ...optOptions,
    params,
    nowMs,
    maxMemoryBytes: maxBytes,
  });
  const matchedRows = await collectPlanRows(targetPhys, rt);

  const sp = txn.createSavepoint();
  const returned = makeReturnedCollector(maxBytes);
  let changes = 0;

  try {
    for (const targetSlots of matchedRows) {
      txn.stageWrites(buildDeleteOpsForRow(table, targetSlots));
      changes++;
      if (stmt.returning) {
        returned.push(await evalReturningRow(stmt.returning, targetSlots, ctx));
      }
    }
  } catch (err) {
    txn.rollbackToSavepoint(sp);
    throw err;
  }

  return {
    changes,
    columns: stmt.returning ? stmt.returning.schema.map((c) => c.name) : [],
    rows: returned.rows,
  };
}
