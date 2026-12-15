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
  KEY_PREFIX_DATA,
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
  KeySpan,
  TableSchema,
  TxnHandle,
  WriteOp,
} from "../contracts/phase1";
import { ConstraintError, SqlError } from "../errors";
import {
  INT64_MAX,
  INT64_MIN,
  applyAffinity,
  sqlInt,
  type SqlValue,
} from "../value";
import {
  castToInt64,
  evalExprAsync,
  evalExprSync,
  exprContainsSubquery,
  toSqliteBool,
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
} from "../sql/plan";
import {
  compareOrderByKeys,
  decodeFullTableRow,
  matchesDataHeader,
} from "./coprocessor";
import { buildEvalContext, collectPlanRows, type ExecRuntime } from "./operators";

export interface DmlResult {
  readonly changes: number;
  readonly columns: string[];
  readonly rows: SqlValue[][];
}

const DATA_KEYSPACE_SPAN: KeySpan = {
  startKey: new Uint8Array([KEY_PREFIX_DATA]),
  endKey: new Uint8Array([KEY_PREFIX_DATA + 1]),
};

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

/** 列の親和性適用 + NOT NULL 検証。 */
function validateAndCoerceRow(
  table: TableSchema,
  slots: SqlValue[],
  conflictAction: ConflictAction,
): boolean {
  for (const col of table.columns) {
    let val = slots[col.slotIndex] ?? null;
    if (table.rowidMode === "ipk" && table.pkColumns[0]?.columnId === col.columnId) {
      val = coerceIpkValue(val);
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

/** テーブル全行を物理スロットごと実体化する (UPDATE / DELETE 用・Halloween 問題防止)。 */
async function scanAllTableRows(
  txn: TxnHandle,
  table: TableSchema,
): Promise<{ dataKey: Uint8Array; slots: SqlValue[] }[]> {
  const rows: { dataKey: Uint8Array; slots: SqlValue[] }[] = [];
  for await (const entry of txn.scanKv(DATA_KEYSPACE_SPAN)) {
    if (!matchesDataHeader(entry.key, table.tableId, 0)) continue;
    rows.push({
      dataKey: entry.key,
      slots: decodeFullTableRow(entry.value, table),
    });
  }
  return rows;
}

// ---- INSERT 実行 ----

export async function executeInsert(
  stmt: BoundInsertStmt,
  txn: TxnHandle,
  params: readonly SqlValue[],
  optOptions?: OptimizeOptions,
  nowMs?: number,
): Promise<DmlResult> {
  const rt: ExecRuntime = { txn, params, nowMs, optOptions };
  const ctx = buildEvalContext(rt);
  const table = stmt.table;

  // 1. 供給元行を先に実体化 (INSERT INTO t SELECT ... FROM t の Halloween 問題を防ぐ)
  let sourceRows: SqlValue[][];
  if (stmt.defaultValues) {
    sourceRows = [[]];
  } else {
    const phys = optimizeAndPlan(stmt.source!, { ...optOptions, params, nowMs });
    sourceRows = await collectPlanRows(phys, rt);
  }

  const sp = txn.createSavepoint();
  const returnedRows: SqlValue[][] = [];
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

      // 型親和性 + NOT NULL 検証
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
              returnedRows.push(await evalReturningRow(stmt.returning, updatedSlots, ctx));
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
        returnedRows.push(await evalReturningRow(stmt.returning, slots, ctx));
      }
    }
  } catch (err) {
    txn.rollbackToSavepoint(sp);
    throw err;
  }

  return {
    changes,
    columns: stmt.returning ? stmt.returning.schema.map((c) => c.name) : [],
    rows: returnedRows,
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
  const rt: ExecRuntime = { txn, params, nowMs, optOptions };
  const ctx = buildEvalContext(rt);
  const table = stmt.table;

  // 1. 対象行をスナップショット読取・フィルタ・ソート・LIMIT
  const allRows = await scanAllTableRows(txn, table);
  let matched: { dataKey: Uint8Array; slots: SqlValue[] }[] = [];
  for (const r of allRows) {
    if (stmt.where) {
      const ok = exprContainsSubquery(stmt.where)
        ? await evalExprAsync(stmt.where, r.slots, ctx)
        : evalExprSync(stmt.where, r.slots, ctx);
      if (toSqliteBool(ok) !== true) continue;
    }
    matched.push(r);
  }

  if (stmt.orderBy && stmt.orderBy.length > 0) {
    const keyed = await Promise.all(
      matched.map(async (r, seq) => {
        const keys: SqlValue[] = new Array(stmt.orderBy!.length);
        for (let k = 0; k < stmt.orderBy!.length; k++) {
          const e = stmt.orderBy![k]!.expr;
          keys[k] = exprContainsSubquery(e)
            ? await evalExprAsync(e, r.slots, ctx)
            : evalExprSync(e, r.slots, ctx);
        }
        return { r, keys, seq };
      }),
    );
    keyed.sort((a, b) => {
      const cmp = compareOrderByKeys(a.keys, b.keys, stmt.orderBy!);
      return cmp !== 0 ? cmp : a.seq - b.seq;
    });
    matched = keyed.map((k) => k.r);
  }

  if (stmt.limit) {
    const lv = exprContainsSubquery(stmt.limit)
      ? await evalExprAsync(stmt.limit, [], ctx)
      : evalExprSync(stmt.limit, [], ctx);
    const limNum = lv === null ? -1 : Number(castToInt64(lv));
    let offNum = 0;
    if (stmt.offset) {
      const ov = exprContainsSubquery(stmt.offset)
        ? await evalExprAsync(stmt.offset, [], ctx)
        : evalExprSync(stmt.offset, [], ctx);
      offNum = ov === null ? 0 : Math.max(0, Number(castToInt64(ov)));
    }
    if (limNum === 0) matched = [];
    else if (limNum > 0) matched = matched.slice(offNum, offNum + limNum);
    else if (offNum > 0) matched = matched.slice(offNum);
  }

  // 2. 文単位 Savepoint の下で更新を適用
  const sp = txn.createSavepoint();
  const returnedRows: SqlValue[][] = [];
  let changes = 0;

  try {
    for (const target of matched) {
      // OR REPLACE 等で既に削除済みになっていないか確認
      const stillThere = await txn.getPoint(target.dataKey);
      if (stillThere === null) continue;
      const oldSlots = decodeFullTableRow(stillThere, table);
      const newSlots = [...oldSlots];

      await applyAssignmentsInPlace(stmt.assignments, oldSlots, newSlots, ctx);

      // IPK を NULL に更新しようとした場合、SQLite は NOT NULL 扱い (datatype mismatch / constraint)
      if (table.rowidMode === "ipk") {
        const pkSlot = table.pkColumns[0]!.slotIndex;
        if (newSlots[pkSlot] === null) {
          if (stmt.conflictAction === "IGNORE") continue;
          throw new ConstraintError(
            `NOT NULL constraint failed: ${table.name}.${table.columns.find((c) => c.slotIndex === pkSlot)?.name ?? "rowid"}`,
          );
        }
      }

      if (!validateAndCoerceRow(table, newSlots, stmt.conflictAction)) {
        continue;
      }

      const hits = await detectConflicts(txn, table, newSlots, target.dataKey);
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
        returnedRows.push(await evalReturningRow(stmt.returning, newSlots, ctx));
      }
    }
  } catch (err) {
    txn.rollbackToSavepoint(sp);
    throw err;
  }

  return {
    changes,
    columns: stmt.returning ? stmt.returning.schema.map((c) => c.name) : [],
    rows: returnedRows,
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
  const rt: ExecRuntime = { txn, params, nowMs, optOptions };
  const ctx = buildEvalContext(rt);
  const table = stmt.table;

  const allRows = await scanAllTableRows(txn, table);
  let matched: { dataKey: Uint8Array; slots: SqlValue[] }[] = [];
  for (const r of allRows) {
    if (stmt.where) {
      const ok = exprContainsSubquery(stmt.where)
        ? await evalExprAsync(stmt.where, r.slots, ctx)
        : evalExprSync(stmt.where, r.slots, ctx);
      if (toSqliteBool(ok) !== true) continue;
    }
    matched.push(r);
  }

  if (stmt.orderBy && stmt.orderBy.length > 0) {
    const keyed = await Promise.all(
      matched.map(async (r, seq) => {
        const keys: SqlValue[] = new Array(stmt.orderBy!.length);
        for (let k = 0; k < stmt.orderBy!.length; k++) {
          const e = stmt.orderBy![k]!.expr;
          keys[k] = exprContainsSubquery(e)
            ? await evalExprAsync(e, r.slots, ctx)
            : evalExprSync(e, r.slots, ctx);
        }
        return { r, keys, seq };
      }),
    );
    keyed.sort((a, b) => {
      const cmp = compareOrderByKeys(a.keys, b.keys, stmt.orderBy!);
      return cmp !== 0 ? cmp : a.seq - b.seq;
    });
    matched = keyed.map((k) => k.r);
  }

  if (stmt.limit) {
    const lv = exprContainsSubquery(stmt.limit)
      ? await evalExprAsync(stmt.limit, [], ctx)
      : evalExprSync(stmt.limit, [], ctx);
    const limNum = lv === null ? -1 : Number(castToInt64(lv));
    let offNum = 0;
    if (stmt.offset) {
      const ov = exprContainsSubquery(stmt.offset)
        ? await evalExprAsync(stmt.offset, [], ctx)
        : evalExprSync(stmt.offset, [], ctx);
      offNum = ov === null ? 0 : Math.max(0, Number(castToInt64(ov)));
    }
    if (limNum === 0) matched = [];
    else if (limNum > 0) matched = matched.slice(offNum, offNum + limNum);
    else if (offNum > 0) matched = matched.slice(offNum);
  }

  const sp = txn.createSavepoint();
  const returnedRows: SqlValue[][] = [];
  let changes = 0;

  try {
    for (const target of matched) {
      txn.stageWrites(buildDeleteOpsForRow(table, target.slots));
      changes++;
      if (stmt.returning) {
        returnedRows.push(await evalReturningRow(stmt.returning, target.slots, ctx));
      }
    }
  } catch (err) {
    txn.rollbackToSavepoint(sp);
    throw err;
  }

  return {
    changes,
    columns: stmt.returning ? stmt.returning.schema.map((c) => c.name) : [],
    rows: returnedRows,
  };
}
