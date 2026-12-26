// DML 実行器 (`INSERT` / `UPDATE` / `DELETE`)。
//
// 設計:
// - すべての列に `applyAffinity`、IPK 型整合チェック、`NOT NULL` 検証、`d/` 主キーおよび `u/` 一意索引の
//   衝突検査を厳密に実行する。
// - 行と索引エントリのキー・値の規約は `codec/index-entry.ts` に 1 か所だけ置き、ここはそれを呼ぶ。
// - 文単位の原子性 (`ON CONFLICT ABORT`): 文の開始時に `txn.createSavepoint()` を取り、
//   途中で `ConstraintError` やエラーが発生した場合は `txn.rollbackToSavepoint(sp)` で
//   その文の未確定書込だけを巻き戻す (明示 BEGIN 取引は開いたまま保たれる)。
// - `OR IGNORE`, `OR REPLACE`, `ON CONFLICT (...) DO NOTHING / DO UPDATE (excluded.*)`, `RETURNING` に対応。

import {
  affectedSlots,
  computeGenerated,
  fillVirtualColumns,
  generatedColumns,
  storedSlotsFor,
  withoutVirtualValues,
  type GeneratedColumn,
} from "../codec/generated";
import {
  decodeFullRawTableRow,
  encodeDataKeyForPk,
  encodeDataKeyForRow,
  encodeDataKeyForUniquePayload,
  encodeIndexKeyAndPayload,
  indexSourceSlots,
  isKeyIndex,
  keyEntrySlot,
  keyFollowOf,
  uniqueErrorMessage,
  type IndexEntryEncoding,
} from "../codec/index-entry";
import {
  FTS_STATS_STRIPES,
  buildFtsDeleteOps,
  buildFtsInsertOps,
  buildFtsUpdateOps,
  encodeFtsStatsKey,
} from "../codec/fts";
import { bytesEqual, placesRowsByRowid } from "../codec/key";
import { isToastPointer, type RawRowValue, type ToastPointer } from "../codec/row";
import {
  buildToastDeleteOps,
  collectToastPointers,
  encodeRowWithToast,
  hydrateRawRowAsync,
  mintFallbackBlobId,
} from "../codec/toast";
import type {
  CatalogSnapshot,
  CheckConstraintSpec,
  ColumnSchema,
  IndexColumnSpec,
  IndexSchema,
  RowidStep,
  TableSchema,
  TxnHandle,
  WriteOp,
} from "../contracts/phase1";
import { ConstraintError, PredicateEvalError, ResourceLimitError, SqlError } from "../errors";
import {
  asciiFold,
  INT64_MAX,
  INT64_MIN,
  applyAffinity,
  compareValues,
  sqlInt,
  type SqlValue,
} from "../value";
import {
  collectColRefs,
  evalExprAsync,
  evalExprSync,
  exprContainsSubquery,
  requireInt64,
  someExpr,
  passes,
  type BoundExpr,
  type EvalContext,
} from "../sql/expr";
import {
  constraintListOrder,
  indexEnforcesUnique,
  indexMaintainsDeletes,
  indexMaintainsPuts,
} from "../sql/index-states";
import { optimizeAndPlan, type OptimizeOptions } from "../sql/optimizer";
import { RaiseIgnore, RowDraws, isVolatile, planSomeExpr } from "../sql/connection-funcs";
import { checkLabel, checkPasses, rowExprContext } from "../sql/row-expr";
import { mapPlanExprsAtDepth, outputColumnOf } from "../sql/plan";
import { fitsStrictType, strictValueError } from "../sql/strict";
import { followsNarrowedIndex, inKeyOrder } from "../sql/key-order";
import { RowwiseExprs, valuesFixedBeforeWrites } from "../sql/dml-subqueries";
import type {
  BoundAssignment,
  BoundCreateTableAsStmt,
  BoundDeleteStmt,
  BoundInsertStmt,
  BoundReturningSpec,
  BoundTrigger,
  BoundUpdateStmt,
  BoundUpsertClause,
  BoundUpsertTarget,
  ConflictAction,
  LogicalPlan,
  OrderByItem,
  OutputColumn,
  PhysicalPlan,
  RowTriggers,
  ScanColumnSpec,
  TriggerValueRef,
} from "../sql/plan";
import { DEFAULT_MAX_OPERATOR_BYTES, estimateRowBytes } from "./coprocessor";
import { executeFtsDelete, executeFtsInsert, executeFtsUpdate, ftsUpdatedRowid } from "./fts-dml";
import { buildEager, buildEvalContext, collectPlanRows, type ExecRuntime } from "./operators";

export interface DmlResult {
  readonly changes: number;
  readonly columns: string[];
  readonly rows: SqlValue[][];
  /**
   * INSERT が最後に入れた行の rowid (INTEGER PRIMARY KEY か隠れた rowid)。1 行も入れなかった場合 (OR IGNORE、DO NOTHING、
   * DO UPDATE だけで終わった場合を含む) と、WITHOUT ROWID の表では null。INSERT 以外の文では未指定。
   */
  readonly lastInsertRowid?: bigint | null;
}

// ---- キー・インデックス管理ヘルパ (符号化規約は `codec/index-entry.ts`) ----

/**
 * 公開前の一意索引か。作成の途中では、まだ索引に入っていない行どうしの重複が残っていて、行の一意キーのエントリが別の行の
 * ものであり得る。公開中なら、行のエントリは必ずその行自身のもの (Q4 の一意索引の条件 4)。
 */
function mayHoldForeignEntry(idx: IndexSchema): boolean {
  return indexEnforcesUnique(idx) && idx.state !== "public";
}

/** 行の一意キーのうち、別の行のエントリが占めているもの (16 進)。 */
type ForeignKeys = ReadonlySet<string>;
const NO_FOREIGN_KEYS: ForeignKeys = new Set();
const isForeign = (foreign: ForeignKeys, key: Uint8Array) => foreign.size > 0 && foreign.has(bytesToHex(key));

/** 旧行の索引エントリを計算する。公開前の部分索引で述語評価に失敗する行は一度も書かれ得ないため非該当扱いにする。 */
function encodeOldIndexEntry(
  table: TableSchema,
  index: IndexSchema,
  oldSlots: readonly SqlValue[],
): IndexEntryEncoding | null {
  try {
    return encodeIndexKeyAndPayload(table, index, oldSlots);
  } catch (e) {
    if (e instanceof PredicateEvalError && index.state !== "public") return null;
    throw e;
  }
}

/**
 * 更新後の行の索引エントリ。公開前の索引で、更新の前から式を評価できなかった行は、直っていなくても断らずに非該当扱いにする。
 * その行がある限り backfill が必ず失敗し、索引は公開されない。公開前の索引のせいで、関係のない列の更新まで断らないため。
 * 主キーが変わる更新は断る。一意索引の backfill はページごとに今の行を読むので、読み終えた側へ移った行を見落とす。
 */
function encodeUpdatedIndexEntry(
  table: TableSchema,
  index: IndexSchema,
  oldSlots: readonly SqlValue[],
  newSlots: readonly SqlValue[],
): IndexEntryEncoding | null {
  try {
    return encodeIndexKeyAndPayload(table, index, newSlots);
  } catch (e) {
    if (!(e instanceof PredicateEvalError) || index.state === "public") throw e;
    if (!bytesEqual(encodeDataKeyForRow(table, oldSlots), encodeDataKeyForRow(table, newSlots))) throw e;
    try {
      encodeIndexKeyAndPayload(table, index, oldSlots);
    } catch (old) {
      if (old instanceof PredicateEvalError) return null;
    }
    throw e;
  }
}

/**
 * これから消すか書き換える各行 `rows` について、公開前の一意索引の旧キーの持ち主を読み、別の行のエントリが占めているキーを
 * 行ごとに返す。そのキーは消しても上書きしてもならない。消すと、残った行のエントリまで失われ、索引の公開後に重複を断れない。
 * 読取は他の読取と同じく確定時に検証される。エントリが無ければ自分のものと同じに扱い、墓標を残す (条件 5)。
 */
async function foreignEntryKeys(
  txn: TxnHandle,
  table: TableSchema,
  rows: readonly (readonly SqlValue[])[],
): Promise<readonly ForeignKeys[]> {
  const building = table.indexes.filter(mayHoldForeignEntry);
  if (building.length === 0) return rows.map(() => NO_FOREIGN_KEYS);
  const wanted: { row: number; index: IndexSchema; key: Uint8Array }[] = [];
  rows.forEach((slots, row) => {
    for (const index of building) {
      const ent = encodeOldIndexEntry(table, index, slots);
      // NULL を含むキーには主キーが付いているので、必ず自分のもの。
      if (ent && !ent.hasNull) wanted.push({ row, index, key: ent.key });
    }
  });
  const foreign = rows.map(() => new Set<string>());
  const entries = wanted.length ? await txn.batchGet(wanted.map((w) => w.key)) : [];
  wanted.forEach(({ row, index, key }, i) => {
    const entry = entries[i];
    if (!entry) return;
    const owner = encodeDataKeyForUniquePayload(table, index, entry);
    if (!bytesEqual(owner, encodeDataKeyForRow(table, rows[row]!))) foreign[row]!.add(bytesToHex(key));
  });
  return foreign;
}
async function foreignKeysOf(txn: TxnHandle, table: TableSchema, slots: readonly SqlValue[]): Promise<ForeignKeys> {
  return (await foreignEntryKeys(txn, table, [slots]))[0]!;
}

function blobIdGenerator(txn: TxnHandle): () => Uint8Array {
  return txn.newBlobId ? () => txn.newBlobId!() : mintFallbackBlobId;
}

/** 水和していない列を NULL と見た行に、`needed` の VIRTUAL 列の値を埋めたもの。 */
function readableRow(table: TableSchema, raw: readonly RawRowValue[], needed: NeededSlots): SqlValue[] {
  const row = raw.map((v) => (isToastPointer(v) ? null : v));
  return fillVirtualColumns(table, row, needed.virtual) as SqlValue[];
}

function overlayHydrated(raw: readonly RawRowValue[], fallback: readonly SqlValue[]): SqlValue[] {
  return raw.map((v, i) => (isToastPointer(v) ? (fallback[i] ?? null) : v));
}

/** 既存行のどこを使うか。 */
interface NeededSlots {
  /** 水和する物理スロット (`undefined` は全スロット)。 */
  readonly stored: readonly number[] | undefined;
  /** 式が名指す VIRTUAL 列。索引だけが使うものは、索引のエントリを作る所が計算するので入れない。 */
  readonly virtual: readonly number[];
}
const NOTHING_NEEDED: NeededSlots = { stored: [], virtual: [] };

/** 索引・PK・FTS・追加式が参照する物理スロット集合を集める。 */
function collectNeededSlots(
  table: TableSchema,
  opts?: {
    readonly includeIndexes?: boolean;
    readonly exprs?: readonly (BoundExpr | undefined)[];
    readonly maxSlotIndex?: number;
  },
): NeededSlots {
  if (table.fts || opts?.exprs?.some((e) => e !== undefined && exprContainsSubquery(e)))
    return { stored: undefined, virtual: table.columns.map((c) => c.slotIndex) };
  const slots = new Set<number>();
  for (const pk of table.pkColumns) slots.add(pk.slotIndex);
  if (opts?.includeIndexes !== false) {
    for (const idx of table.indexes) {
      for (const slot of indexSourceSlots(table, idx)) slots.add(slot);
    }
  }
  const refs = new Set<number>();
  if (opts?.exprs) {
    for (const e of opts.exprs) {
      if (e) collectColRefs(e, refs);
    }
    const limit = opts.maxSlotIndex ?? table.physicalSlots.length;
    for (const r of refs) {
      if (r >= 0 && r < limit) slots.add(r);
    }
  }
  return { stored: storedSlotsFor(table, [...slots]), virtual: [...refs] };
}

/**
 * 行の削除で積む書込。索引は `delete_only` 以降なら、エントリがまだ無くても墓標 (delete) を積む
 * (Q4: 時刻 S の backfill がこの墓標に負け、消えた行のエントリを書き戻さない)。別の行のエントリ `foreign` には触れない。
 * TOAST オーバーフローチャンクは本体行の `ToastPointer` から無水和で全チャンク削除を積む (Q11)。
 */
function buildDeleteOpsForRow(
  table: TableSchema,
  oldDataKey: Uint8Array,
  oldRaw: readonly RawRowValue[],
  oldSlots: readonly SqlValue[],
  foreign: ForeignKeys,
): WriteOp[] {
  const ops: WriteOp[] = [
    { kind: "delete", key: oldDataKey },
    ...buildToastDeleteOps(oldDataKey, collectToastPointers(oldRaw)),
  ];
  for (const idx of table.indexes) {
    if (!indexMaintainsDeletes(idx)) continue;
    const ent = encodeOldIndexEntry(table, idx, oldSlots);
    if (ent && !isForeign(foreign, ent.key)) ops.push({ kind: "delete", key: ent.key });
  }
  return ops;
}

function pkSlotSet(table: TableSchema): ReadonlySet<number> {
  return new Set(table.pkColumns.map((c) => c.slotIndex));
}

/** 行の挿入で積む書込。索引エントリは `write_only` 以降だけ書く。TOAST 列には常に新規 blobId を発番する。 */
function buildInsertOpsForRow(
  txn: TxnHandle,
  table: TableSchema,
  newSlots: readonly SqlValue[],
  foreign: ForeignKeys = NO_FOREIGN_KEYS,
): WriteOp[] {
  const dataKey = encodeDataKeyForRow(table, newSlots);
  const { mainValue, overflowOps } = encodeRowWithToast({
    rowKey: dataKey,
    values: withoutVirtualValues(table, newSlots),
    mintBlobId: blobIdGenerator(txn),
    inlineOnlySlots: pkSlotSet(table),
  });
  const ops: WriteOp[] = [{ kind: "put", key: dataKey, value: mainValue }, ...overflowOps];
  for (const idx of table.indexes) {
    if (!indexMaintainsPuts(idx)) continue;
    const ent = encodeIndexKeyAndPayload(table, idx, newSlots);
    if (ent && !isForeign(foreign, ent.key)) ops.push({ kind: "put", key: ent.key, value: ent.value });
  }
  return ops;
}

/**
 * 行の更新で積む書込 (Q4 `commit`: dels = old.exclude(puts))。
 * - 行のキーが変わらなければ、未変更の TOAST 列は既存ポインタを無水和のまま引き継ぎ、オーバーフローの読取・書換を行わない。
 * - 行のキーが変わる PK 更新では、チャンクは古い行のキーの下にある。ポインタを水和して新しい行のキーの下へ新規 `blobId` で
 *   書き直し、旧チャンクを削除する。
 * - `public` 索引は backfill 完了済みで他行エントリを持たないため、キー・値ともバイト一致で不変なら
 *   冗長な `delete`/`put` を省略し、無関係な索引 Region を 2PC に巻き込まない (DINF-R2A)。
 * - `write_only` / `reorg` / `delete_only` は Q4 backfill との整合のため従来どおり書込を積む。
 * - 旧キーを別の行のエントリが占めていれば、消しも書き直しもしない。
 */
async function buildUpdateOpsForRow(
  txn: TxnHandle,
  table: TableSchema,
  oldDataKey: Uint8Array,
  oldRaw: readonly RawRowValue[],
  oldSlots: readonly SqlValue[],
  newRaw: readonly RawRowValue[],
  newSlots: readonly SqlValue[],
): Promise<WriteOp[]> {
  const foreign = await foreignKeysOf(txn, table, oldSlots);
  const ops: WriteOp[] = [];
  const newDataKey = encodeDataKeyForRow(table, newSlots);
  const moved = !bytesEqual(oldDataKey, newDataKey);
  if (moved) {
    ops.push({ kind: "delete", key: oldDataKey });
  }

  let rowToEncode: readonly RawRowValue[];
  if (moved) {
    // 行のキーが変わった: 未水和の残存ポインタだけ古い行のキーの下から水和し、旧全チャンクを削除して新しい行の下へ新規発番する。
    const preHydrated: RawRowValue[] = newRaw.map((v, i) =>
      isToastPointer(v) && oldSlots[i] !== null ? oldSlots[i]! : v,
    );
    rowToEncode = await hydrateRawRowAsync(txn, oldDataKey, preHydrated);
    ops.push(...buildToastDeleteOps(oldDataKey, collectToastPointers(oldRaw)));
  } else {
    // 行のキーは同じ: 書き換わった列の旧 ToastPointer のみ削除し、未変更列のポインタはそのまま残す。
    const deletedPtrs: ToastPointer[] = [];
    for (let i = 0; i < oldRaw.length; i++) {
      const prev = oldRaw[i]!;
      if (isToastPointer(prev) && newRaw[i] !== prev) {
        deletedPtrs.push(prev);
      }
    }
    if (deletedPtrs.length > 0) {
      ops.push(...buildToastDeleteOps(oldDataKey, deletedPtrs));
    }
    rowToEncode = newRaw;
  }

  const { mainValue, overflowOps } = encodeRowWithToast({
    rowKey: newDataKey,
    values: withoutVirtualValues(table, rowToEncode),
    mintBlobId: blobIdGenerator(txn),
    inlineOnlySlots: pkSlotSet(table),
  });
  ops.push({ kind: "put", key: newDataKey, value: mainValue }, ...overflowOps);

  for (const idx of table.indexes) {
    const del = indexMaintainsDeletes(idx);
    const put = indexMaintainsPuts(idx);
    if (!del && !put) continue;
    const oldEnt = del ? encodeOldIndexEntry(table, idx, oldSlots) : null;
    const newEnt = put ? encodeUpdatedIndexEntry(table, idx, oldSlots, newSlots) : null;
    if (
      idx.state === "public" &&
      oldEnt !== null &&
      newEnt !== null &&
      bytesEqual(oldEnt.key, newEnt.key) &&
      bytesEqual(oldEnt.value, newEnt.value)
    ) {
      continue;
    }
    const emitPut = newEnt !== null && !isForeign(foreign, newEnt.key);
    if (
      oldEnt !== null &&
      !isForeign(foreign, oldEnt.key) &&
      (!emitPut || !bytesEqual(oldEnt.key, newEnt.key))
    ) {
      ops.push({ kind: "delete", key: oldEnt.key });
    }
    if (emitPut) {
      ops.push({ kind: "put", key: newEnt.key, value: newEnt.value });
    }
  }
  const ftsOps = table.fts ? await buildFtsUpdateOps(txn, table, oldSlots, newSlots) : [];
  return [...ops, ...ftsOps];
}

async function stageRowDelete(txn: TxnHandle, table: TableSchema, row: StoredRow, foreign: ForeignKeys): Promise<void> {
  txn.stageWrites(buildDeleteOpsForRow(table, row.dataKey, row.raw, row.slots, foreign));
  if (table.fts) txn.stageWrites(await buildFtsDeleteOps(txn, table, row.slots));
}

/** REPLACE で衝突した既存行を消す。 */
async function stageRowDeletes(txn: TxnHandle, table: TableSchema, hits: readonly ConflictHit[]): Promise<void> {
  const foreign = await foreignEntryKeys(
    txn,
    table,
    hits.map((h) => h.row.slots),
  );
  for (let i = 0; i < hits.length; i++) await stageRowDelete(txn, table, hits[i]!.row, foreign[i]!);
}

/** INTEGER PRIMARY KEY 列への厳密整数変換。NULL は「振ってもらう」なのでそのまま返す。 */
export const coerceIpkValue = (v: SqlValue): SqlValue => (v === null ? null : sqlInt(requireInt64(v)));

/**
 * 1 つの文が書く行の仕上げと検査。SQLite と同じ順に、親和性・生成列の計算・NOT NULL・CHECK を掛ける (一意性はこの後)。
 * STRICT 表の型を見る所は、SQLite が親和性を当てる所 (OP_TypeCheck) に合わせる。生成列のある表では、他の列を計算の前に、
 * VIRTUAL 列を計算した時に見る。全ての列を見るのは、CHECK のある表ではその直前、ない表では rowid の一意性の後
 * (`checkTypesAfterRowid`)。
 * 更新では、代入する列 (`assigned`) に依らない STORED 列は計算し直さず、CHECK も評価しない。VIRTUAL 列は値がどこにもないので、
 * いつも計算する。
 */
class RowRules {
  private readonly checks: readonly CheckConstraintSpec[];
  private readonly generated: readonly GeneratedColumn[];
  private readonly ctx: EvalContext;
  /** `override` は、制約の ON CONFLICT 句に勝つ動作 (文の OR 句。DO UPDATE では ABORT)。 */
  constructor(
    private readonly table: TableSchema,
    ctx: EvalContext,
    private readonly override: ConflictAction | undefined,
    assigned?: ReadonlySet<number>,
  ) {
    const changed = assigned && affectedSlots(table, assigned);
    this.checks = (table.checks ?? []).filter((c) => !changed || refsAnySlot(c.expr, changed));
    this.generated = generatedColumns(table).filter((c) => !changed || !c.generated.stored || changed.has(c.slotIndex));
    this.ctx = rowExprContext("check", ctx.nowMs, ctx.connection);
  }
  /** 制約を満たさない行を、誤りにせずに飛ばすことがあるか。 */
  get maySkip(): boolean {
    return this.override === "IGNORE" || (!this.override && this.table.columns.some((c) => c.notNullConflict === "IGNORE"));
  }
  /** 評価に値が要る式 (TOAST の水和のため)。 */
  get exprs(): readonly BoundExpr[] {
    return [...this.generated.map((c) => c.generated.expr), ...this.checks.map((c) => c.expr)];
  }
  refsSlot(slot: number): boolean {
    return this.exprs.some((e) => exprRefsColIndex(e, slot));
  }
  private checkTypes(row: readonly RawRowValue[], columns: readonly ColumnSchema[]): void {
    for (const col of columns) {
      const val = row[col.slotIndex] ?? null;
      // 型の誤りは、OR IGNORE の文でも誤りになる。
      if (!isToastPointer(val) && !fitsStrictType(col.declaredType, val)) throw new ConstraintError(strictValueError(this.table.name, col, val!));
    }
  }
  /** `finish` が型を見なかった行を、一意性を調べた後で見る。rowid の衝突 `stop` で決まった行は、SQLite と同じく見ない。 */
  checkTypesAfterRowid(row: readonly SqlValue[], order: readonly UniqueConstraint[], stop: UniqueConstraint | undefined): void {
    const { table } = this;
    if (!table.strict || table.checks?.length) return;
    if (stop && !stop.index && table.rowidMode !== "without_rowid" && order[0] === stop) return;
    this.checkTypes(row, table.columns);
  }
  /**
   * BEFORE の TRIGGER が見る NEW。値は書くときと同じだが、制約はまだ調べない。`raw` には `finish` と同じ値を書き戻す。
   * STRICT の型だけは、SQLite が親和性と一緒に見るので、TRIGGER より先に誤りになる。
   */
  draft(raw: RawRowValue[], oldSlots?: readonly SqlValue[]): SqlValue[] {
    const { table } = this;
    const base = table.columns.filter((c) => !c.generated);
    const ipk = table.rowidMode === "ipk" ? table.pkColumns[0]!.columnId : undefined;
    if (oldSlots && table.rowidMode === "hidden_rowid" && !isToastPointer(raw[0] ?? null)) raw[0] = sqlInt(requireInt64(raw[0] as SqlValue));
    for (const col of base) {
      const val = raw[col.slotIndex] ?? null;
      if (!isToastPointer(val)) raw[col.slotIndex] = col.columnId === ipk ? sqlInt(requireInt64(val)) : applyAffinity(val, col.affinity);
    }
    const row = this.withGenerated(raw, base, oldSlots);
    if (table.strict) this.checkTypes(row, table.columns);
    return row;
  }
  /**
   * 書く行 `raw` を仕上げ、全ての列の値を返す。`raw` には親和性を適用した値と STORED 列の値を書き戻す。未変更の ToastPointer は
   * そのまま通し、値は `oldSlots` から取る。制約を満たさなければ、動作が IGNORE なら undefined (この行を飛ばす)、他は誤り。
   * `skipSlot` は、まだ採番していない rowid。
   */
  finish(
    raw: RawRowValue[],
    opts: { readonly oldSlots?: readonly SqlValue[]; readonly skipSlot?: number } = {},
  ): SqlValue[] | undefined {
    const { table, override } = this;
    const failed = (message: string, action = override): undefined => {
      if (action !== "IGNORE") throw new ConstraintError(message);
    };
    const notNull = (col: ColumnSchema) => failed(`NOT NULL constraint failed: ${table.name}.${col.name}`, override ?? col.notNullConflict);
    if (table.rowidMode === "hidden_rowid" && opts.skipSlot !== 0) {
      // 隠れた rowid への代入 (`SET rowid = …`)。
      const rowid = raw[0] ?? null;
      if (!isToastPointer(rowid)) raw[0] = sqlInt(requireInt64(rowid));
    }
    const base = table.columns.filter((c) => !c.generated && c.slotIndex !== opts.skipSlot);
    for (const col of base) {
      const val = raw[col.slotIndex] ?? null;
      if (isToastPointer(val)) continue;
      if (table.rowidMode !== "ipk" || table.pkColumns[0]?.columnId !== col.columnId) {
        raw[col.slotIndex] = applyAffinity(val, col.affinity);
        continue;
      }
      raw[col.slotIndex] = sqlInt(requireInt64(val));
    }
    let row = this.withGenerated(raw, base, opts.oldSlots);
    // NOT NULL の REPLACE は、NULL の代わりに DEFAULT を入れて、生成列を計算し直す。DEFAULT のない列では ABORT と同じになる。
    const isNull = (col: ColumnSchema) => col.notNull && row[col.slotIndex] === null && !isToastPointer(raw[col.slotIndex] ?? null);
    const replaced: ColumnSchema[] = [];
    for (const col of base.filter(isNull)) {
      if ((override ?? col.notNullConflict) !== "REPLACE" || (col.defaultValue === null && !col.defaultExpr)) return notNull(col);
      raw[col.slotIndex] = applyAffinity(this.defaultOf(col), col.affinity);
      replaced.push(col);
    }
    if (replaced.length > 0) row = this.withGenerated(raw, base, opts.oldSlots);
    // 生成列と、DEFAULT を入れた列の NOT NULL は、他の列の後に見る (sqlite3GenerateConstraintChecks の 2 周目)。
    for (const col of table.columns) if ((col.generated || replaced.includes(col)) && isNull(col)) return notNull(col);
    if (table.strict && table.checks?.length) this.checkTypes(row, table.columns);
    for (const check of this.checks) {
      if (!checkPasses(check, row, this.ctx)) return failed(`CHECK constraint failed: ${checkLabel(check)}`);
    }
    return row;
  }
  /** `raw` に生成列を計算して足し、全ての列の値を返す。 */
  private withGenerated(raw: RawRowValue[], base: readonly ColumnSchema[], oldSlots: readonly SqlValue[] = []): SqlValue[] {
    const { strict, columns } = this.table;
    if (strict && columns.some((c) => c.generated)) this.checkTypes(raw, base);
    const row = overlayHydrated(raw, oldSlots);
    for (const col of this.generated) {
      row[col.slotIndex] = computeGenerated(col, row);
      if (strict && !col.generated.stored) this.checkTypes(row, [col]);
      raw[col.slotIndex] = col.generated.stored ? row[col.slotIndex]! : null;
    }
    return row;
  }
  private defaultOf(col: ColumnSchema): SqlValue {
    return col.defaultExpr ? evalExprSync(col.defaultExpr.expr, [], { params: [], nowMs: this.ctx.nowMs }) : col.defaultValue;
  }
}

function refsAnySlot(expr: BoundExpr, slots: ReadonlySet<number>): boolean {
  const refs = new Set<number>();
  collectColRefs(expr, refs);
  return [...refs].some((r) => slots.has(r));
}

const assignedSlots = (assignments: readonly BoundAssignment[]): ReadonlySet<number> =>
  new Set(assignments.map((a) => a.column.slotIndex));

/** 一意性を課す制約 1 つ (d/ キーの主キーか、一意索引)。 */
interface UniqueConstraint {
  /** 一意索引。未指定なら d/ キーの主キー (IPK・hidden rowid・WITHOUT ROWID の主キー)。 */
  readonly index?: IndexSchema;
  readonly label: string;
  /** 衝突したときの動作 (文の OR 句、制約の ON CONFLICT 句、ABORT の順に決まる)。`upsert` があればそちらが勝つ。 */
  readonly action: ConflictAction;
  readonly upsert?: BoundUpsertClause;
  /** 制約に書いた ON CONFLICT 句。検査の順を決める。 */
  readonly onConflict?: ConflictAction;
}

/** 衝突を見つけても、その行を消して検査を続けるか。他の動作は、最初の衝突で決まる。 */
const replaces = (c: UniqueConstraint) => !c.upsert && c.action === "REPLACE";
/** 衝突したら、挿入や更新をせずに次の行へ進むか。 */
const skips = (c: UniqueConstraint) => (c.upsert ? c.upsert.action === "NOTHING" : c.action === "IGNORE");

/** 表に今ある行。slots は、読むと決めた列だけ値が揃っている (NeededSlots)。 */
interface StoredRow {
  readonly dataKey: Uint8Array;
  readonly raw: RawRowValue[];
  readonly slots: SqlValue[];
}

interface ConflictHit {
  readonly constraint: UniqueConstraint;
  readonly row: StoredRow;
}

/** 本体のキーの指す行を読む。なければ null。 */
async function loadRow(txn: TxnHandle, table: TableSchema, dataKey: Uint8Array, needed: NeededSlots): Promise<StoredRow | null> {
  const bytes = await txn.getPoint(dataKey);
  return bytes === null ? null : decodeRow(txn, table, dataKey, bytes, needed);
}

async function decodeRow(txn: TxnHandle, table: TableSchema, dataKey: Uint8Array, bytes: Uint8Array, needed: NeededSlots): Promise<StoredRow> {
  const raw = decodeFullRawTableRow(table, bytes);
  const hydrated = await hydrateRawRowAsync(txn, dataKey, raw, needed.stored);
  return { dataKey, raw, slots: readableRow(table, hydrated, needed) };
}

function constraintLabel(table: TableSchema, columns: readonly IndexColumnSpec[], indexName?: string): string {
  return table.fts ? "constraint failed" : uniqueErrorMessage(table, columns, indexName);
}

function matchesConflictTarget(c: Pick<UniqueConstraint, "index">, target: BoundUpsertTarget): boolean {
  return target.kind === "pk" ? !c.index : c.index?.indexId === target.indexId;
}

/**
 * SQLite と同じ順で一意性の制約を並べる (`sqlite3GenerateConstraintChecks`)。最初に衝突した制約が
 * UPSERT の対象選択・ABORT のエラー表示を決めるため、この順は結果の一部である。
 * - 一意索引は `constraintListOrder` の順。
 * - UPSERT の対象になった制約は、ON CONFLICT 句の順に先頭へ出す。
 * - rowid 表の rowid (IPK・hidden rowid) は最初に検査する。ただし最初の ON CONFLICT 句の対象が rowid 以外なら、
 *   rowid を対象にする句の順番で、そういう句がなければ対象になった一意索引をすべて検査した後に検査する。残りの索引はその後。
 * - SQLite は、自分の句が REPLACE の rowid を全ての索引の後に検査するが、ここでは分けない。`detectConflicts` は REPLACE の衝突を
 *   集めるだけで、消すのは他の制約を全て調べた後なので、結果は同じになる。
 * - WITHOUT ROWID の主キーは SQLite では索引の 1 つなので、カタログの作成順の位置 (`pkConstraintOrder`) に置き、
 *   一意索引と一緒に作成の逆順で検査する。
 */
function constraintCheckOrder(
  table: TableSchema,
  upserts: readonly BoundUpsertClause[],
  override: ConflictAction | undefined,
): UniqueConstraint[] {
  const constraint = (label: string, onConflict: ConflictAction | undefined, index?: IndexSchema): UniqueConstraint => ({
    index,
    label,
    onConflict,
    action: override ?? onConflict ?? "ABORT",
    upsert: upsertForConstraint(upserts, { index }),
  });
  const pk = constraint(constraintLabel(table, table.pkColumns), table.pkOnConflict);
  const toConstraint = (idx: IndexSchema) => constraint(constraintLabel(table, idx.keyColumns, idx.name), idx.onConflict, idx);
  // 作成順 (WITHOUT ROWID なら主キーを作成位置に挟む) に並べてから、検査の順にする。検査しない索引は位置を数えた後で除く。
  const created: (UniqueConstraint | undefined)[] = table.indexes.map((idx) =>
    indexEnforcesUnique(idx) ? toConstraint(idx) : undefined,
  );
  if (table.rowidMode === "without_rowid") created.splice(table.pkConstraintOrder ?? 0, 0, pk);
  const all = constraintListOrder(created.filter((c): c is UniqueConstraint => c !== undefined));
  const indexes = all.filter((c) => c !== pk);

  const targeted: UniqueConstraint[] = [];
  for (const u of upserts) {
    if (!u.targetConstraint) continue;
    const c = [pk, ...indexes].find((x) => matchesConflictTarget(x, u.targetConstraint!));
    if (c && !targeted.includes(c)) targeted.push(c);
  }
  if (table.rowidMode === "without_rowid") {
    return [...targeted, ...all.filter((c) => !targeted.includes(c))];
  }
  const rest = indexes.filter((c) => !targeted.includes(c));
  if (!targeted.includes(pk)) {
    if (upserts[0]?.targetConstraint) targeted.push(pk);
    else targeted.unshift(pk);
  }
  return [...targeted, ...rest];
}

/**
 * 新しい行 `newSlots` が既存行 (更新なら、更新前の `oldSlots` の行を除く) と衝突するかを、`order` の順に調べる。
 * 動作が REPLACE の衝突は `replaced` に集めて続け、他の動作の衝突は、見つけた所で `stop` に返して終わる。
 * NULL (と NaN) を含む一意索引の値は SQLite と同じく衝突しない。
 * 公開前の一意索引では、値の変わらない更新を断らない。作成を始める前から重複していた行の他の列は、作成の間も更新できる。
 */
async function detectConflicts(
  txn: TxnHandle,
  table: TableSchema,
  newSlots: readonly SqlValue[],
  order: readonly UniqueConstraint[],
  oldSlots: readonly SqlValue[] | undefined,
  /** 既存行のうち使う所。 */
  needed: NeededSlots,
): Promise<{ readonly replaced: readonly ConflictHit[]; readonly stop?: ConflictHit }> {
  const replaced: ConflictHit[] = [];
  const selfDataKey = oldSlots && encodeDataKeyForRow(table, oldSlots);
  const rowCache = new Map<string, StoredRow | null>();
  const readRow = async (dataKey: Uint8Array): Promise<StoredRow | null> => {
    const hex = bytesToHex(dataKey);
    let row = rowCache.get(hex);
    if (row === undefined) rowCache.set(hex, (row = await loadRow(txn, table, dataKey, needed)));
    return row;
  };

  for (const c of order) {
    let targetDataKey: Uint8Array;
    if (!c.index) {
      targetDataKey = encodeDataKeyForRow(table, newSlots);
    } else {
      const ent = oldSlots
        ? encodeUpdatedIndexEntry(table, c.index, oldSlots, newSlots)
        : encodeIndexKeyAndPayload(table, c.index, newSlots);
      if (!ent || ent.hasNull) continue;
      // 公開済み一意索引は Q4 条件 4 により必ず自前行 (selfDataKey) のため、キー不変なら再 get 不要。
      // 公開前の一意索引も、作成前から重複していた行の不変キー更新を断らない。
      if (oldSlots) {
        const oldEnt = encodeOldIndexEntry(table, c.index, oldSlots);
        if (oldEnt && bytesEqual(ent.key, oldEnt.key)) continue;
      }
      // 宣言した主キーの項目が当たって、その行を使うなら、行も同じ往復で読む (行は、すぐ下の readRow が RPC を送らずに受け取る)。
      const follow = c.index.state === "public" && skips(c) ? undefined : keyFollowOf(table, c.index);
      const existingIdxRaw = follow ? ((await txn.batchGet([ent.key], { follow }))[0] ?? null) : await txn.getPoint(ent.key);
      if (existingIdxRaw === null) continue;
      // 一意エントリの値 `[...uniqueValues, ...pkValues]` から対象データ行のキーを得る。
      targetDataKey = encodeDataKeyForUniquePayload(table, c.index, existingIdxRaw);
    }
    if (selfDataKey && bytesEqual(targetDataKey, selfDataKey)) continue;
    // Q4/Q5: public 一意索引のエントリが存在すれば対応する本体行も必ず存在するので、行を使わない動作なら読まない。
    if (c.index?.state === "public" && skips(c))
      return { replaced, stop: { constraint: c, row: { dataKey: targetDataKey, raw: [], slots: [] } } };
    const row = await readRow(targetDataKey);
    if (row === null) continue;
    const hit = { constraint: c, row };
    if (!replaces(c)) return { replaced, stop: hit };
    replaced.push(hit);
  }
  return { replaced };
}

/** 衝突した既存行を重複なく返す (REPLACE の削除用)。 */
function distinctHits(hits: readonly ConflictHit[]): ConflictHit[] {
  const seen = new Set<string>();
  const out: ConflictHit[] = [];
  for (const h of hits) {
    const hex = bytesToHex(h.row.dataKey);
    if (seen.has(hex)) continue;
    seen.add(hex);
    out.push(h);
  }
  return out;
}

function bytesToHex(b: Uint8Array): string {
  let out = "";
  for (let i = 0; i < b.length; i++) out += b[i]!.toString(16).padStart(2, "0");
  return out;
}

/** 制約に効く UPSERT の句 (対象が一致する最初の句、なければ対象なしの句)。 */
function upsertForConstraint(
  upserts: readonly BoundUpsertClause[],
  c: Pick<UniqueConstraint, "index">,
): BoundUpsertClause | undefined {
  return upserts.find((u) => !u.targetConstraint || matchesConflictTarget(c, u.targetConstraint));
}

/**
 * INSERT の 1 行の初期値 (全物理スロットの DEFAULT) を作る関数を返す。
 * 時刻に依る DEFAULT は、文の時刻で 1 度だけ評価する (SQLite でも 'now' は文の中で変わらない)。値を書いた列の式は
 * 評価しない。
 */
function makeInitialSlots(
  table: TableSchema,
  stmt: BoundInsertStmt,
  ctx: EvalContext,
): { readonly slotsFor: (rowCtx: EvalContext) => SqlValue[]; readonly moving: readonly BoundExpr[] } {
  let initial: SqlValue[] | undefined;
  // 行ごとに変わる DEFAULT (乱数と、入れるたびに進む last_insert_rowid) は、行ごとに評価する。
  const moving = table.columns.filter(
    (c) =>
      c.defaultExpr &&
      (isVolatile(c.defaultExpr.expr) || readsLastRowid(c.defaultExpr.expr)) &&
      !(table.rowidMode === "ipk" && c.slotIndex === table.pkColumns[0]!.slotIndex) &&
      (stmt.defaultValues || !stmt.targetColumns.some((t) => t.slotIndex === c.slotIndex)),
  );
  const slotsFor = (rowCtx: EvalContext) => {
    if (!initial) {
      // 評価が途中で失敗したとき、作りかけの値を次の行に使わないように、揃ってから覚える。
      const slots = table.physicalSlots.map((ps) => ps.defaultValue);
      // INTEGER PRIMARY KEY の DEFAULT は使わない。書かなければ必ず自動採番になる (SQLite と同じ)。
      const ipkSlot = table.rowidMode === "ipk" ? table.pkColumns[0]!.slotIndex : -1;
      if (ipkSlot >= 0) slots[ipkSlot] = null;
      for (const col of table.columns) {
        if (!col.defaultExpr || col.slotIndex === ipkSlot || moving.includes(col)) continue;
        if (!stmt.defaultValues && stmt.targetColumns.some((t) => t.slotIndex === col.slotIndex)) continue;
        slots[col.slotIndex] = applyAffinity(evalExprSync(col.defaultExpr.expr, [], ctx), col.affinity);
      }
      initial = slots;
    }
    const out = initial.slice();
    for (const col of moving) out[col.slotIndex] = applyAffinity(evalExprSync(col.defaultExpr!.expr, [], rowCtx), col.affinity);
    return out;
  };
  return { slotsFor, moving: moving.map((c) => c.defaultExpr!.expr) };
}

const isLastRowid = (n: BoundExpr): boolean => n.kind === "func" && n.name === "last_insert_rowid";
/** last_insert_rowid() を読む式か。副問い合わせは、初めて評価した行のときの値を見る。 */
const readsLastRowid = (e: BoundExpr): boolean => someExpr(e, (n) => isLastRowid(n) || ("query" in n && planSomeExpr(n.query, isLastRowid)));

/**
 * INSERT の値の式が last_insert_rowid() を読むとき、入力の行と、行ごとに評価する式に分ける。SQLite は 1 行の値を作っては入れる
 * ので、`VALUES (last_insert_rowid(), 'a'), (last_insert_rowid(), 'b')` の 2 行目は 1 行目の rowid を見る。ただし入れる先の表を
 * 読む文と、RETURNING か TRIGGER のある文は、値を一時表に作り終えてから入れるので、どの行も文の前の値を見る。
 */
function rowByRowSource(stmt: BoundInsertStmt): { input: LogicalPlan | null; exprsAt: (row: number) => readonly BoundExpr[] } | null {
  const { source } = stmt;
  if (!source || stmt.returning || stmt.triggers) return null;
  if (source.kind === "values") {
    if (!source.rows.some((r) => r.some(readsLastRowid)) || planReadsTable(source, stmt.table.tableId)) return null;
    return { input: null, exprsAt: (row) => source.rows[row]! };
  }
  // ORDER BY があれば、SQLite も並べ替えの前に値を作り終える (索引の順に読めるときを除く)。
  const project = source.kind === "limit" ? source.input : source;
  if (project.kind !== "project" || !project.exprs.some(readsLastRowid) || planReadsTable(source, stmt.table.tableId)) return null;
  const input = source.kind === "limit" ? { ...source, input: project.input, schema: project.input.schema } : project.input;
  return { input, exprsAt: () => project.exprs };
}

/** 計画 (副問い合わせの中も含む) が表を読むか。 */
function planReadsTable(plan: LogicalPlan, tableId: number): boolean {
  if (plan.kind === "scan" && plan.tableId === tableId) return true;
  if ("input" in plan && planReadsTable(plan.input, tableId)) return true;
  if ("left" in plan && (planReadsTable(plan.left, tableId) || planReadsTable(plan.right, tableId))) return true;
  if (plan.kind === "recursive" && plan.arms.some((a) => planReadsTable(a, tableId))) return true;
  let found = false;
  mapPlanExprsAtDepth(plan, 0, (e) => {
    found ||= someExpr(e, (n) => "query" in n && planReadsTable(n.query, tableId));
    return e;
  });
  return found;
}

/**
 * CREATE TABLE … AS SELECT。取引の手元の版に表を作り、SELECT の行を入れる (Q9 の CREATE → INSERT SELECT と同じ)。表も行も、取引の
 * 確定で一度に見える。途中で失敗すれば、どちらもなかったことにする。
 */
export async function executeCreateTableAs(
  stmt: BoundCreateTableAsStmt,
  txn: TxnHandle,
  bound: CatalogSnapshot,
  params: readonly SqlValue[],
  optOptions: OptimizeOptions,
): Promise<void> {
  const { mutation, source } = stmt;
  const { nowMs, maxMemoryBytes = DEFAULT_MAX_OPERATOR_BYTES } = optOptions;
  const sp = txn.createSavepoint();
  try {
    const { tablesByFoldedName } = await txn.stageDdl(mutation, bound.schemaEpoch);
    if (!source) return;
    const made = tablesByFoldedName.get(asciiFold(mutation.name))!;
    const table: TableSchema = { ...made, columns: made.columns.map((c, i) => (stmt.verbatim?.[i] ? { ...c, affinity: "BLOB" } : c)) };
    const rt: ExecRuntime = { txn, params, nowMs, optOptions, maxMemoryBytes, uncorrelatedCache: new Map() };
    const rows = await collectPlanRows(optimizeAndPlan(source, { ...optOptions, params, maxMemoryBytes }), rt, undefined, "the result of CREATE TABLE … AS SELECT");
    // 入れた行は changes() にも last_insert_rowid() にも出ないので、接続の状態は渡さない。
    const { connection: _, ...quiet } = optOptions;
    await executeInsert({ kind: "insert", table, targetColumns: table.columns, defaultValues: false, upserts: [] }, txn, params, quiet, nowMs, [], rows);
  } catch (e) {
    txn.rollbackToSavepoint(sp);
    throw e;
  }
}

export async function evalReturningRow(
  returning: BoundReturningSpec,
  slots: readonly SqlValue[],
  rt: ExecRuntime,
): Promise<SqlValue[]> {
  const ctx = buildEvalContext(rt);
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
 * `UPDATE … FROM` では相手の計画と結合する。`update` があれば、主キーの後ろに代入する値を射影する。値は、どの行も
 * 書き換えないうちに全部決まる。
 */
function buildDmlTargetPlan(
  table: TableSchema,
  alias: string,
  where?: BoundExpr,
  orderBy?: readonly OrderByItem[],
  limit?: BoundExpr,
  offset?: BoundExpr,
  update?: { readonly from?: LogicalPlan; readonly values: readonly BoundExpr[] },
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
  if (update?.from) {
    // WHERE の結合条件は最適化器が結合へ押し下げるので、相手が数行なら対象の表を索引で引く。
    const { from } = update;
    plan = { kind: "join", joinType: "CROSS", left: plan, right: from, schema: [...schema, ...from.schema] };
  }
  if (where) {
    plan = { kind: "filter", input: plan, predicate: where, schema: plan.schema };
  }
  if (orderBy && orderBy.length > 0) {
    plan = { kind: "sort", input: plan, orderBy, schema };
  }
  if (limit) {
    plan = { kind: "limit", input: plan, limit, offset, schema };
  }
  // 主キー列だけを射影し、オプティマイザの列刈込 (prunePlan) で WHERE/ORDER BY に無関係な TOAST 列の走査・水和を避ける。
  const pkExprs: BoundExpr[] = [];
  const pkSchema: OutputColumn[] = [];
  for (const pk of table.pkColumns) {
    const pos = columns.findIndex((c) => c.slotIndex === pk.slotIndex);
    if (pos < 0) throw new Error(`PK slot ${pk.slotIndex} missing from table ${table.name}`);
    const s = schema[pos]!;
    pkExprs.push({
      kind: "col",
      index: pos,
      name: s.name,
      affinity: s.affinity,
      collation: pk.collation,
    });
    pkSchema.push(s);
  }
  if (update) {
    update.values.forEach((expr, i) => {
      pkExprs.push(expr);
      pkSchema.push(outputColumnOf(`__set_${i}`, expr));
    });
  }
  return { kind: "project", input: plan, exprs: pkExprs, schema: pkSchema };
}

export function makeReturnedCollector(maxBytes: number): {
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

function exprRefsColIndex(expr: BoundExpr, colIdx: number): boolean {
  const refs = new Set<number>();
  collectColRefs(expr, refs);
  return refs.has(colIdx);
}

/**
 * 1 つの文が書く行を、1 行ずつ積む。INSERT・UPDATE・DELETE・DO UPDATE の「行を 1 つ書く」所は全てここを通り、書いた行の数と
 * RETURNING の行もここで数え、行ごとの TRIGGER もここだけで動かす。どの行をどんな値で書くか (対象の走査、先読み、DEFAULT、衝突したときの分かれ道) は、文の側が決める。
 */
class RowWriter {
  private changes = 0;
  private readonly returned: ReturnType<typeof makeReturnedCollector>;

  constructor(
    private readonly txn: TxnHandle,
    private readonly table: TableSchema,
    private readonly rt: ExecRuntime,
    private readonly returning: BoundReturningSpec | undefined,
    maxBytes: number,
    private readonly fire: TriggerRunner,
  ) {
    this.returned = makeReturnedCollector(maxBytes);
  }

  /** 文 1 つ分の書込を行う。誤りになれば、この文の書込だけを戻す。 */
  async statement(write: () => Promise<void>): Promise<DmlResult> {
    const sp = this.txn.createSavepoint();
    try {
      await write();
    } catch (err) {
      this.txn.rollbackToSavepoint(sp);
      throw err;
    } finally {
      this.txn.releaseSavepoint(sp);
    }
    return { changes: this.changes, columns: this.returning?.schema.map((c) => c.name) ?? [], rows: this.returned.rows };
  }

  /** 行を書いた後の始末。RETURNING は、AFTER の TRIGGER が行を書き換える前の値を返す。 */
  private async wrote(slots: readonly SqlValue[], triggers: RowTriggers | undefined, rows: TriggerRows): Promise<void> {
    this.changes++;
    if (this.returning) this.returned.push(await evalReturningRow(this.returning, slots, this.rt));
    if (triggers) await this.fire.run(triggers.after, rows);
  }

  /** 入れる行 `raw` の BEFORE の TRIGGER を動かす。行を飛ばすなら false。まだ決まっていない rowid は、SQLite と同じく -1 に見える。 */
  async beforeInsert(raw: readonly RawRowValue[], rules: RowRules, autoRowidSlot: number | undefined, triggers: RowTriggers): Promise<boolean> {
    const shown = [...raw];
    if (autoRowidSlot !== undefined) shown[autoRowidSlot] = sqlInt(-1n);
    return this.fire.run(triggers.before, { new: rules.draft(shown) });
  }

  /** 検査の済んだ行を入れる。`inserted` は、RETURNING を評価する前に呼ぶ。 */
  async insert(slots: readonly SqlValue[], inserted: () => void, triggers: RowTriggers | undefined): Promise<void> {
    const { txn, table } = this;
    txn.stageWrites(buildInsertOpsForRow(txn, table, slots));
    if (table.fts) txn.stageWrites(await buildFtsInsertOps(txn, table, slots));
    inserted();
    await this.wrote(slots, triggers, { new: slots });
  }

  /** 行 `old` に `assign` の代入を施し、制約を調べて書く。 */
  async update(old: StoredRow, assign: (target: RawRowValue[]) => Promise<void>, how: UpdateRules): Promise<void> {
    const { txn, table } = this;
    const { rules, order, triggers } = how;
    const raw: RawRowValue[] = [...old.raw];
    await assign(raw);
    const before = old.slots;
    if (triggers && triggers.before.length > 0) {
      if (!(await this.fire.run(triggers.before, { old: before, new: rules.draft(raw, before) }))) return;
      if (triggers.before.some(writesRows)) {
        // TRIGGER が行を書き換えていれば、代入しない列は今の値に従う。消していれば、書く行がない。
        const now = await loadRow(txn, table, old.dataKey, how.reads);
        if (!now) return;
        now.raw.forEach((v, slot) => !how.assigned.has(slot) && (raw[slot] = v));
        old = now;
      }
    }
    const slots = rules.finish(raw, { oldSlots: old.slots });
    if (!slots) return; // 動作が IGNORE の制約を破った
    const { replaced, stop } = await detectConflicts(txn, table, slots, order, old.slots, how.replaceReads);
    rules.checkTypesAfterRowid(slots, order, stop?.constraint);
    if (stop) {
      if (skips(stop.constraint)) return;
      throw new ConstraintError(stop.constraint.label);
    }
    if (replaced.length > 0) await stageRowDeletes(txn, table, distinctHits(replaced));
    txn.stageWrites(await buildUpdateOpsForRow(txn, table, old.dataKey, old.raw, old.slots, raw, slots));
    await this.wrote(slots, triggers, { old: before, new: slots });
  }

  async delete(old: StoredRow, foreign: ForeignKeys): Promise<void> {
    await stageRowDelete(this.txn, this.table, old, foreign);
    await this.wrote(old.slots, undefined, {});
  }

  /** TRIGGER のある表の行を消す。前の行の TRIGGER が消していれば何もしない。`reads` は、行のうち使う所。 */
  async deleteWithTriggers(dataKey: Uint8Array, reads: NeededSlots, triggers: RowTriggers): Promise<void> {
    const { txn, table } = this;
    let row = await loadRow(txn, table, dataKey, reads);
    if (!row) return;
    const old = row.slots;
    if (!(await this.fire.run(triggers.before, { old }))) return;
    if (triggers.before.some(writesRows)) row = await loadRow(txn, table, dataKey, reads);
    if (!row) return;
    await stageRowDelete(txn, table, row, await foreignKeysOf(txn, table, row.slots));
    await this.wrote(old, triggers, { old });
  }
}

/** `RowWriter.update` が 1 つの文の間使い回すもの。 */
interface UpdateRules {
  readonly rules: RowRules;
  readonly order: readonly UniqueConstraint[];
  /** 代入する列のスロット。 */
  readonly assigned: ReadonlySet<number>;
  /** 書き換える行のうち使う所。 */
  readonly reads: NeededSlots;
  /** REPLACE で消す行のうち使う所。 */
  readonly replaceReads: NeededSlots;
  readonly triggers?: RowTriggers;
}

// ---- 行ごとの TRIGGER ----

/** TRIGGER の本体から見える行。値は物理スロットの順に並ぶ。 */
type TriggerRows = { readonly [K in TriggerValueRef["row"]]?: readonly SqlValue[] };

const writesRows = (t: BoundTrigger): boolean => t.steps.some((s) => s.stmt.kind !== "query");

/** TRIGGER が名指す行の列。読む列の集合 (NeededSlots) に加えるために、列の式の形にする。 */
function triggerReads(triggers: RowTriggers | undefined): BoundExpr[] {
  if (!triggers) return [];
  const refs = [...triggers.before, ...triggers.after].flatMap((t) => [...(t.when?.refs ?? []), ...t.steps.flatMap((s) => s.refs)]);
  return refs.map((r) => ({ kind: "col", index: r.slot, affinity: null, collation: "BINARY" }));
}

/**
 * TRIGGER の本体を動かす。本体の文は、動かした文と同じ取引・同じ時刻で、ふつうの文として実行する。読んだ範囲は取引の読取集合に、
 * 書いた行は書込集合に入るので、直列化可能性のための仕組みは要らない。
 */
class TriggerRunner {
  constructor(
    private readonly txn: TxnHandle,
    private readonly optOptions: OptimizeOptions | undefined,
    private readonly nowMs: number | undefined,
    /** 今動いている TRIGGER の名前 (外から順)。動いている間は、同じものを動かさない (recursive_triggers = OFF)。 */
    private readonly active: readonly string[],
  ) {}

  /** 行 1 つの TRIGGER を順に動かす。RAISE(IGNORE) でこの行をやめたら false。それまでに書いたものは残る。 */
  async run(triggers: readonly BoundTrigger[], rows: TriggerRows): Promise<boolean> {
    try {
      for (const t of triggers) if (!this.active.includes(t.name)) await this.program(t, rows);
      return true;
    } catch (e) {
      if (e instanceof RaiseIgnore) return false;
      throw e;
    }
  }

  private async program(trigger: BoundTrigger, rows: TriggerRows): Promise<void> {
    const { txn, optOptions, nowMs } = this;
    const valuesOf = (refs: readonly TriggerValueRef[]) => refs.map((r) => rows[r.row]![r.slot] ?? null);
    const runtime = (params: readonly SqlValue[]): ExecRuntime => ({
      txn,
      params,
      nowMs,
      optOptions,
      maxMemoryBytes: optOptions?.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES,
      uncorrelatedCache: new Map(),
    });
    if (trigger.when && !(await passes(trigger.when.expr, [], buildEvalContext(runtime(valuesOf(trigger.when.refs)))))) return;
    const connection = optOptions?.connection;
    const outer = connection && { changes: connection.changes, lastInsertRowid: connection.lastInsertRowid };
    const active = [...this.active, trigger.name];
    try {
      for (const { stmt, refs } of trigger.steps) {
        const params = valuesOf(refs);
        const options = { ...optOptions, params };
        if (stmt.kind === "query") {
          await collectPlanRows(optimizeAndPlan(stmt.plan, { ...options, nowMs }), runtime(params));
          continue;
        }
        const { changes } =
          stmt.kind === "insert"
            ? await executeInsert(stmt, txn, params, options, nowMs, active)
            : stmt.kind === "update"
              ? await executeUpdate(stmt, txn, params, options, nowMs, active)
              : await executeDelete(stmt, txn, params, options, nowMs, active);
        if (connection) {
          connection.changes = BigInt(changes);
          connection.totalChanges += connection.changes;
        }
      }
    } finally {
      // 本体の中の件数と rowid は、外の文からは見えない。total_changes() だけが残る。
      if (connection) Object.assign(connection, outer);
    }
  }
}

const DML_PREFETCH_ROW_WINDOW = 64;
const DML_PREFETCH_MAX_KEYS = 256;

export function ftsStatsKeysOf(tableId: number): Uint8Array[] {
  const out: Uint8Array[] = new Array(FTS_STATS_STRIPES);
  for (let s = 0; s < FTS_STATS_STRIPES; s++) out[s] = encodeFtsStatsKey(tableId, s);
  return out;
}

function indexUsesSlot(table: TableSchema, idx: IndexSchema, slot: number): boolean {
  return indexSourceSlots(table, idx).has(slot);
}

// ---- INSERT 実行 ----

export async function executeInsert(
  stmt: BoundInsertStmt,
  txn: TxnHandle,
  params: readonly SqlValue[],
  optOptions?: OptimizeOptions,
  nowMs?: number,
  /** この文を本体に持つ、動いている TRIGGER の名前。 */
  active: readonly string[] = [],
  /** 既に作ってある供給元の行。`stmt.source` の代わりに使う。 */
  rows?: SqlValue[][],
): Promise<DmlResult> {
  const rowwise = new RowwiseExprs(stmt);
  stmt = { ...stmt, upserts: rowwise.upserts(stmt.upserts), ...rowwise.returning() };
  if (stmt.source) stmt = { ...stmt, source: rowwise.beforeWrites(stmt.source) };
  if (stmt.table.fts?.content || stmt.ftsHidden) return executeFtsInsert(stmt, txn, params, optOptions, nowMs, active.length > 0);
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
  const rowByRow = rowByRowSource(stmt);
  if (rows) {
    sourceRows = rows;
  } else if (stmt.defaultValues) {
    sourceRows = [[]];
  } else if (rowByRow && !rowByRow.input) {
    sourceRows = (stmt.source as Extract<LogicalPlan, { kind: "values" }>).rows.map(() => []);
  } else {
    const source = rowByRow?.input ?? stmt.source!;
    const plan = (logical: LogicalPlan) => optimizeAndPlan(logical, { ...optOptions, params, nowMs, maxMemoryBytes: maxBytes });
    // 読んだ順に rowid を振って保存するので、ハッシュの順のままにしない。
    const inOrder = inKeyOrder(source);
    // 並べ替えを足さずに済むのは、結合を書いた順に組んだ計画が、絞った索引の順に行を出すときである。読み始める表を選び直した
    // 計画 (join-start.ts) は別の表の索引の順に行を出すので、番号を振る順には使わない。並べ替えの下では、選び直してよい。
    const written = inOrder === source ? undefined : optimizeAndPlan(source, { ...optOptions, params, nowMs, maxMemoryBytes: maxBytes, joinStart: "written" });
    const phys = !written ? plan(source) : followsNarrowedIndex(written) ? written : plan(inOrder);
    await buildEager(phys, rt);
    sourceRows = await collectPlanRows(phys, rt);
  }

  const { slotsFor, moving } = makeInitialSlots(table, stmt, ctx);
  const movesWithRowid = moving.some(readsLastRowid);
  const draws = new RowDraws(ctx, moving);
  const checkOrder = constraintCheckOrder(table, stmt.upserts, stmt.conflictAction);
  // DO UPDATE の中では、文の OR 句も制約の ON CONFLICT 句も効かず、制約を破れば誤りになる (SQLite は OE_Abort で更新する)。
  const updateCheckOrder = constraintCheckOrder(table, [], "ABORT");
  const hasAutoRowid = table.rowidMode === "hidden_rowid" || table.rowidMode === "ipk";
  const rowidSlot = hasAutoRowid ? table.pkColumns[0]!.slotIndex : -1;
  const placedByKey = placesRowsByRowid(table);
  const keyFollow = placedByKey ? keyFollowOf(table, table.indexes.find(isKeyIndex)) : undefined;
  const indexUsesRowid =
    hasAutoRowid &&
    table.indexes.some((idx) => indexUsesSlot(table, idx, rowidSlot));
  // ON CONFLICT / OR IGNORE では衝突時に挿入しない行が多いため、allocateRowid の空き確認 RPC を
  // 衝突検査後 (または excluded.rowid 参照時) まで遅延する。allocateRowid は空きを保証するので PK 衝突しない。
  const insertRules = new RowRules(table, ctx, stmt.conflictAction);
  const upsertRules = new Map(
    stmt.upserts.map((u) => {
      const assigned = assignedSlots(u.assignments ?? []);
      return [u, { rules: new RowRules(table, ctx, "ABORT", assigned), assigned, order: updateCheckOrder, triggers: u.triggers }];
    }),
  );
  const canDeferAutoRowid =
    hasAutoRowid && !indexUsesRowid && !insertRules.refsSlot(rowidSlot) && (insertRules.maySkip || checkOrder.some((c) => c.upsert || c.action === "IGNORE"));
  const checkOrderWithoutPk = canDeferAutoRowid
    ? checkOrder.filter((c) => c.index !== undefined)
    : checkOrder;
  const excludedRowidIdx = table.physicalSlots.length + rowidSlot;
  const upsertUsesExcludedRowid = (u: BoundUpsertClause): boolean =>
    (u.where !== undefined &&
      (exprContainsSubquery(u.where) || exprRefsColIndex(u.where, excludedRowidIdx))) ||
    (u.assignments?.some(
      (a) => exprContainsSubquery(a.expr) || exprRefsColIndex(a.expr, excludedRowidIdx),
    ) ??
      false);
  const deleteNeededSlots = collectNeededSlots(table);
  const upsertExprs: (BoundExpr | undefined)[] = [];
  for (const u of stmt.upserts) {
    if (u.where) upsertExprs.push(u.where);
    if (u.assignments) {
      for (const a of u.assignments) upsertExprs.push(a.expr);
      upsertExprs.push(...upsertRules.get(u)!.rules.exprs, ...triggerReads(u.triggers));
    }
  }
  if (stmt.upserts.length > 0 && stmt.returning) {
    for (const e of stmt.returning.exprs) upsertExprs.push(e);
  }
  const conflictNeeded =
    stmt.upserts.length > 0
      ? collectNeededSlots(table, { exprs: upsertExprs, maxSlotIndex: table.physicalSlots.length })
      : checkOrder.some(replaces)
        ? deleteNeededSlots
        : NOTHING_NEEDED;
  // 衝突した行を読む文 (置き換える、DO UPDATE) だけが、宣言した主キーの項目と一緒にその行も読む。
  const followOnConflict = conflictNeeded !== NOTHING_NEEDED ? keyFollow : undefined;
  const writer = new RowWriter(txn, table, rt, stmt.returning, maxBytes, new TriggerRunner(txn, optOptions, nowMs, active));
  let lastInsertRowid: bigint | null = null;
  // 衝突が誤りになるか、行を置き換える INSERT は、成功するなら全ての制約を確かめる。先に全部を並べて読んでも読み過ぎにならないので、
  // 1 行でも先読みする (制約の数だけ直列に並んでいた往復が 1 つになる)。最初の衝突で止まる文 (DO UPDATE・DO NOTHING・OR IGNORE) の
  // 1 行は、最初に確かめる制約の答えが手元にあれば、今までどおり順に確かめる: 先に読んだ行に当たれば、往復なしで終わる。
  // 手元になければ、最初の制約の答えを持つ Region にだけ尋ね、残りの制約の項目と、採番する rowid の空きのうち、同じ Region にある
  // ものを相乗りさせる。衝突していれば 1 往復で終わり (衝突した行を使う DO UPDATE は、その行も同じ往復で読む)、していなければ、
  // 相乗りできなかった残りを次の 1 往復で全部読む。衝突で止まるときに読み過ぎるのは、相乗りした鍵だけ (制約の数まで)。
  const checksEveryConstraint = !checkOrder.some((c) => c.upsert || c.action === "IGNORE");
  const primesFirstConflict = !checksEveryConstraint && txn.hasLocal !== undefined;

  /**
   * INSERT の 1 窓分 (最大 64 行・256 キー) の衝突検査キーと自動採番 rowid キーを
   * `recordReadSpan: false` で `pointCache` に先読みし、直列 `get` RPC を `O(Regions)` の並列 `batchGet` に束ねる。
   * - 先読みの試算中に型エラー・制約エラーが出た行の手前で窓を切り、例外順序と SAVEPOINT 意味論を 100% 保つ。
   * - `ReadSpan` は本ループの `detectConflicts` / `allocateRowid` が実際に `getPoint` したキーだけが昇格記録される。
   * - rowid の空きは、どの行も衝突しないものとして 1 回目に並べて読む。衝突で採番が変わった分だけを 2 回目に読み足す。
   *
   * stopsAtConflict は、最初の衝突で止まる文の 1 行 (上の primesFirstConflict)。
   */
  const prefetchInsertWindow = async (startRow: number, stopsAtConflict = false): Promise<number> => {
    const maxEnd = Math.min(sourceRows.length, startRow + DML_PREFETCH_ROW_WINDOW);
    interface PreviewCheck {
      readonly constraint: UniqueConstraint;
      readonly keyIdx: number;
    }
    interface PreviewRow {
      readonly ignoredBeforeCheck: boolean;
      readonly autoRowid: boolean;
      readonly explicitIpk: bigint | null;
      /** 自動採番の rowid に入れる slot (鍵の項目と同じ slot に行を置く表)。 */
      readonly slot?: number;
      readonly checks: readonly PreviewCheck[];
    }
    const wave1Keys: Uint8Array[] = [];
    const wave1IndexByHex = new Map<string, number>();
    const addWave1Key = (key: Uint8Array): number => {
      const hex = bytesToHex(key);
      const existing = wave1IndexByHex.get(hex);
      if (existing !== undefined) return existing;
      const idx = wave1Keys.length;
      wave1Keys.push(key);
      wave1IndexByHex.set(hex, idx);
      return idx;
    };

    const previews: PreviewRow[] = [];
    let endRow = startRow;
    for (let r = startRow; r < maxEnd; r++) {
      const srcRow = sourceRows[r]!;
      try {
        const previewRaw: SqlValue[] = slotsFor(draws.ahead(r));
        if (!stmt.defaultValues) {
          for (let i = 0; i < stmt.targetColumns.length; i++) {
            const col = stmt.targetColumns[i]!;
            previewRaw[col.slotIndex] = srcRow[i] ?? null;
          }
        }
        let autoRowid = false;
        let explicitIpk: bigint | null = null;
        if (hasAutoRowid) {
          const explicit = coerceIpkValue(previewRaw[rowidSlot] ?? null);
          if (explicit !== null) {
            previewRaw[rowidSlot] = explicit;
            if (explicit.tag === "int") explicitIpk = explicit.value;
          } else {
            autoRowid = true;
          }
        }
        // rowid をまだ採番していない行で rowid に依る生成列や CHECK を評価すると、本ループと違う答えになり得る。その行の手前で窓を切る。
        if (autoRowid && insertRules.refsSlot(rowidSlot)) {
          if (r === startRow) endRow = r + 1;
          break;
        }
        const previewSlots = insertRules.finish(previewRaw, autoRowid ? { skipSlot: rowidSlot } : {});
        if (!previewSlots) {
          previews.push({ ignoredBeforeCheck: true, autoRowid: false, explicitIpk: null, checks: [] });
          endRow = r + 1;
          continue;
        }
        const candidateKeys: { readonly constraint: UniqueConstraint; readonly key: Uint8Array }[] = [];
        const activeOrder = autoRowid && canDeferAutoRowid ? checkOrderWithoutPk : checkOrder;
        for (const c of activeOrder) {
          if (!c.index) {
            if (autoRowid) continue;
            candidateKeys.push({ constraint: c, key: encodeDataKeyForRow(table, previewSlots) });
          } else {
            if (autoRowid && indexUsesSlot(table, c.index, rowidSlot)) continue;
            const ent = encodeIndexKeyAndPayload(table, c.index, previewSlots);
            if (!ent || ent.hasNull) continue;
            candidateKeys.push({ constraint: c, key: ent.key });
          }
        }
        if (r > startRow && wave1Keys.length + candidateKeys.length > DML_PREFETCH_MAX_KEYS) {
          break;
        }
        // 最初に確かめる制約の答えが手元にあるなら、先読みしない (衝突していれば、往復なしで終わる)。
        if (stopsAtConflict && candidateKeys[0] && txn.hasLocal!(candidateKeys[0].key)) return startRow + 1;
        const checks: PreviewCheck[] = candidateKeys.map(({ constraint, key }) => ({
          constraint,
          keyIdx: addWave1Key(key),
        }));
        previews.push({ ignoredBeforeCheck: false, autoRowid, explicitIpk, slot: autoRowid ? keyEntrySlot(table, previewSlots) : undefined, checks });
        endRow = r + 1;
      } catch {
        break;
      }
    }

    if (previews.length > 0) {
      const hopedSteps = previews.flatMap((p): RowidStep[] => (p.ignoredBeforeCheck ? [] : p.explicitIpk !== null ? [p.explicitIpk] : p.autoRowid ? [p.slot ?? null] : []));
      if (hopedSteps.some((s) => typeof s !== "bigint") && txn.peekRowidKeys) {
        for (const k of await txn.peekRowidKeys(table.tableId, hopedSteps)) addWave1Key(k);
      }
      // 宣言した主キーの項目が当たれば (衝突)、その行も同じ往復で読む。置き換える行や DO UPDATE の行を、次の波で読みに行かない。
      const ahead = { recordReadSpan: false, ...(followOnConflict ? { follow: followOnConflict } : {}) };
      if (stopsAtConflict) {
        const [first, ...rest] = wave1Keys;
        if (first && (await txn.batchGet([first], { ...ahead, ride: rest }))[0] === null) {
          const left = rest.filter((key) => !txn.hasLocal!(key));
          if (left.length > 0) await txn.batchGet(left, ahead);
        }
        return startRow + 1;
      }
      const wave1Vals = wave1Keys.length > 0 ? await txn.batchGet(wave1Keys, ahead) : [];
      const wave2Keys: Uint8Array[] = [];
      const wave2Seen = new Set<string>(wave1IndexByHex.keys());
      const pushWave2 = (key: Uint8Array) => {
        const hex = bytesToHex(key);
        if (wave2Seen.has(hex)) return;
        wave2Seen.add(hex);
        wave2Keys.push(key);
      };

      const rowidSteps: RowidStep[] = [];
      for (const p of previews) {
        if (p.ignoredBeforeCheck) continue;
        let stop: UniqueConstraint | undefined;
        for (const chk of p.checks) {
          const val = wave1Vals[chk.keyIdx] ?? null;
          if (val === null) continue;
          const { index } = chk.constraint;
          if (index && !(index.state === "public" && skips(chk.constraint))) {
            try {
              pushWave2(encodeDataKeyForUniquePayload(table, index, val));
            } catch {
              // 壊れたペイロードは本ループ側の復号に委ねる
            }
          }
          if (!replaces(chk.constraint)) {
            stop = chk.constraint;
            break;
          }
        }

        if (p.explicitIpk !== null) {
          rowidSteps.push(p.explicitIpk);
        } else if (p.autoRowid) {
          const u = stop?.upsert;
          if (!canDeferAutoRowid || !stop || (u && u.action !== "NOTHING" && upsertUsesExcludedRowid(u))) rowidSteps.push(p.slot ?? null);
        }
      }

      if (rowidSteps.some((s) => typeof s !== "bigint") && txn.peekRowidKeys) {
        const rowidKeys = await txn.peekRowidKeys(table.tableId, rowidSteps);
        for (const k of rowidKeys) pushWave2(k);
      }
      if (table.fts) {
        for (const k of ftsStatsKeysOf(table.tableId)) pushWave2(k);
      }
      if (wave2Keys.length > 0) {
        await txn.batchGet(wave2Keys, { recordReadSpan: false });
      }
    }

    return Math.max(startRow + 1, endRow);
  };

  const result = await writer.statement(async () => {
    let prefetchedUntil = 0;
    for (let rowIdx = 0; rowIdx < sourceRows.length; rowIdx++) {
      // 前の行の rowid に依る値は、先に作れない。
      if ((sourceRows.length > 1 || checksEveryConstraint) && rowIdx >= prefetchedUntil && !rowByRow && !movesWithRowid) {
        prefetchedUntil = await prefetchInsertWindow(rowIdx);
      } else if (sourceRows.length === 1 && primesFirstConflict && !rowByRow && !movesWithRowid) {
        await prefetchInsertWindow(rowIdx, true);
      }
      let srcRow = sourceRows[rowIdx]!;
      if (rowByRow) {
        const input = srcRow;
        srcRow = [];
        for (const e of rowByRow.exprsAt(rowIdx)) srcRow.push(await evalExprAsync(e, input, ctx));
      }
      // デフォルト値で全物理スロットを初期化
      let slots: SqlValue[] = slotsFor(draws.final(rowIdx));

      // ターゲット列を埋める
      if (!stmt.defaultValues) {
        for (let i = 0; i < stmt.targetColumns.length; i++) {
          const col = stmt.targetColumns[i]!;
          slots[col.slotIndex] = srcRow[i] ?? null;
        }
      }

      // rowid / IPK: 明示値は整数へ厳密変換し (非整数は datatype mismatch)、NULL なら自動採番 (条件を満たせば遅延) する。
      if (hasAutoRowid) slots[rowidSlot] = coerceIpkValue(slots[rowidSlot] ?? null);
      const autoRowid = hasAutoRowid && slots[rowidSlot] === null;
      // 採番は BEFORE の TRIGGER の後。本体が同じ表に行を入れれば、その後の番号になる。
      if (stmt.triggers && stmt.triggers.before.length > 0) {
        if (!(await writer.beforeInsert(slots, insertRules, autoRowid ? rowidSlot : undefined, stmt.triggers))) continue;
      }
      // 鍵の項目と同じ slot に行を置く表は、鍵の先頭の列の値が決まってから (finish の後で) 採番する。行の規則が rowid を読む表だけは
      // 先に採番する: slot は親和性を掛ける前の値から決まるので、鍵の項目と別の slot になることがある (答えは変わらない)。
      const lateRowid = autoRowid && placedByKey && !insertRules.refsSlot(rowidSlot);
      let deferredRowid = autoRowid && (canDeferAutoRowid || lateRowid);
      if (autoRowid && !deferredRowid) slots[rowidSlot] = sqlInt(await txn.allocateRowid(table.tableId, keyEntrySlot(table, slots)));
      const ensureRowid = async () => {
        if (!deferredRowid) return;
        slots[rowidSlot] = sqlInt(await txn.allocateRowid(table.tableId, keyEntrySlot(table, slots)));
        deferredRowid = false;
      };

      const finished = insertRules.finish(slots, deferredRowid ? { skipSlot: rowidSlot } : {});
      if (!finished) continue; // 動作が IGNORE の制約を破った
      slots = finished;
      if (!canDeferAutoRowid) await ensureRowid();

      // PK / UNIQUE 衝突検査 (SQLite と同じ制約順。最初の衝突が UPSERT 句の選択とエラー表示を決める)
      const { replaced, stop } = await detectConflicts(
        txn,
        table,
        slots,
        deferredRowid ? checkOrderWithoutPk : checkOrder,
        undefined,
        conflictNeeded,
      );
      insertRules.checkTypesAfterRowid(slots, checkOrder, stop?.constraint);
      if (stop) {
        const { upsert } = stop.constraint;
        if (skips(stop.constraint)) continue;
        if (!upsert) throw new ConstraintError(stop.constraint.label);
        if (deferredRowid && upsertUsesExcludedRowid(upsert)) await ensureRowid();
        // DO UPDATE SET ... [WHERE ...]: 衝突した行を UPDATE する (挿入しようとした行は捨てる)。
        const evalRow = [...stop.row.slots, ...slots];
        if (upsert.where && !(await passes(upsert.where, evalRow, ctx))) continue;
        const assign = (target: RawRowValue[]) => applyAssignmentsInPlace(table, upsert.assignments ?? [], evalRow, target, ctx);
        await writer.update(stop.row, assign, { ...upsertRules.get(upsert)!, reads: conflictNeeded, replaceReads: NOTHING_NEEDED });
        continue;
      }
      if (replaced.length > 0) await stageRowDeletes(txn, table, distinctHits(replaced));

      await ensureRowid();
      await writer.insert(slots, () => {
        const rowid = table.rowidMode === "without_rowid" ? null : slots[table.pkColumns[0]!.slotIndex]!;
        if (rowid?.tag !== "int") return;
        lastInsertRowid = rowid.value;
        // 後の行と RETURNING の last_insert_rowid() が見る。文が失敗しても戻らない (SQLite と同じ)。
        if (optOptions?.connection) optOptions.connection.lastInsertRowid = rowid.value;
      }, stmt.triggers);
    }
  });
  return { ...result, lastInsertRowid };
}

/**
 * 代入を施した行を targetSlots に作る。DROP COLUMN で欠番になったスロットには NULL を書く。消した列の値はここで行から
 * 落ち、TOAST に置いた値のチャンクも、値の替わった列と同じ道で消える。
 */
export async function applyAssignmentsInPlace(
  table: TableSchema,
  assignments: readonly BoundAssignment[],
  evalRow: readonly SqlValue[],
  targetSlots: RawRowValue[],
  ctx: EvalContext,
): Promise<void> {
  // SQLite 仕様: 全右辺式は更新前の行 (evalRow) で評価し、同一列への重複代入は最右が勝つ。
  const evaluated: SqlValue[] = new Array(assignments.length);
  // SET (a, b) = (SELECT x, y …) の各列は同じ `query` を持つ。行ごとに 1 度だけ評価する。
  let row: { readonly query: LogicalPlan; readonly values: readonly SqlValue[] | undefined } | undefined;
  for (let i = 0; i < assignments.length; i++) {
    const expr = assignments[i]!.expr;
    if (expr.kind === "scalar_subquery" && expr.column !== undefined) {
      if (row?.query !== expr.query) {
        const outer = [evalRow, ...(ctx.outerRows ?? [])];
        const rows = await ctx.subqueryRunner!.runSubquery(expr.query, expr.physical, outer, 1, expr.correlated);
        row = { query: expr.query, values: rows[0] };
      }
      evaluated[i] = row.values?.[expr.column] ?? null;
      continue;
    }
    evaluated[i] = exprContainsSubquery(expr)
      ? await evalExprAsync(expr, evalRow, ctx)
      : evalExprSync(expr, evalRow, ctx);
  }
  for (let i = 0; i < assignments.length; i++) {
    targetSlots[assignments[i]!.column.slotIndex] = evaluated[i]!;
  }
  for (const s of table.physicalSlots) if (s.dropped) targetSlots[s.slotIndex] = null;
}

// ---- UPDATE 実行 ----

/**
 * 書き換える行 [主キー, …] を、対象の 1 行につき 1 つに減らし、主キーの順に並べる。
 * - SQLite は、索引で選んだ行も主キーの順に書き換える (対象の行を先に全部集めるとき。RETURNING があれば必ずそうなる)。
 * - 書き換える順は結果に現れる。`SET pos = pos - 1` が途中で一意制約に当たるか、SET の副問い合わせが先に書き換わった行を
 *   見るかが変わる。表の本体を読んだ順はハッシュの順なので、そのまま使うと SQLite で通る文が落ちる。
 * - `UPDATE … FROM` で 1 行に複数の相手が当たるときは、最後の相手を使う (SQLite もどれか 1 つを使い、どれかは決めていない)。
 */
function distinctTargetsInKeyOrder(table: TableSchema, rows: readonly SqlValue[][]): SqlValue[][] {
  const pk = table.pkColumns;
  const byKey = new Map(rows.map((r) => [bytesToHex(encodeDataKeyForPk(table, r.slice(0, pk.length))), r]));
  return [...byKey.values()].sort((a, b) => {
    for (let i = 0; i < pk.length; i++) {
      const c = compareValues(a[i]!, b[i]!, pk[i]!.collation);
      if (c !== 0) return pk[i]!.dir === "DESC" ? -c : c;
    }
    return 0;
  });
}

export async function executeUpdate(
  stmt: BoundUpdateStmt,
  txn: TxnHandle,
  params: readonly SqlValue[],
  optOptions?: OptimizeOptions,
  nowMs?: number,
  /** この文を本体に持つ、動いている TRIGGER の名前。 */
  active: readonly string[] = [],
): Promise<DmlResult> {
  if (stmt.table.fts?.content) return executeFtsUpdate(stmt, txn, params, optOptions, nowMs);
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
  const written = stmt.assignments.map((a) => a.expr);
  // 代入する値を、対象の行を選ぶ計画の中で決めるか。副問い合わせが先に書き換わった行を見ないなら、行ごとに走らせるより、
  // 計画の中でまとめて求めるほうが速く、答えは同じになる (dml-subqueries.ts)。TRIGGER は他の表も書くので、行ごとに走らせる。
  const planValues =
    stmt.from !== undefined ||
    (!stmt.triggers && !stmt.targetPlan && !stmt.orderBy && !stmt.limit && written.some(exprContainsSubquery) && valuesFixedBeforeWrites(stmt.assignments, table.tableId));

  const rowwise = new RowwiseExprs(stmt);
  const assignments = planValues ? stmt.assignments : rowwise.set(stmt.assignments);
  stmt = { ...stmt, ...rowwise.returning() };
  const values = assignments.map((a) => a.expr);

  // 1. オプティマイザ経由で対象行の主キーだけを実体化 (最小 ReadSpan + Halloween 問題防止 + 非参照 TOAST 列の無水和)
  const targetLogical =
    stmt.targetPlan ??
    buildDmlTargetPlan(
      table,
      stmt.alias,
      stmt.where,
      stmt.orderBy,
      stmt.limit,
      stmt.offset,
      planValues ? { from: stmt.from, values } : undefined,
    );
  const targetPhys = optimizeAndPlan(rowwise.beforeWrites(targetLogical), {
    ...optOptions,
    params,
    nowMs,
    maxMemoryBytes: maxBytes,
  });
  await buildEager(targetPhys, rt);
  const matched = await collectPlanRows(targetPhys, { ...rt, rowsFollow: true });
  const pkWidth = table.pkColumns.length;
  const matchedPks = stmt.orderBy && !stmt.from ? matched : distinctTargetsInKeyOrder(table, matched);
  /** 代入する値が計画の側で決まっているなら、その行の値。 */
  const plannedValues = (rowIdx: number) => (planValues ? matchedPks[rowIdx]!.slice(pkWidth) : undefined);

  // 2. 文単位 Savepoint の下で更新を適用
  const checkOrder = constraintCheckOrder(table, [], stmt.conflictAction);
  const assigned = assignedSlots(assignments);
  const rules = new RowRules(table, ctx, stmt.conflictAction, assigned);
  const needed = collectNeededSlots(table, {
    exprs: [...(planValues ? [] : values), ...rules.exprs, ...(stmt.returning?.exprs ?? []), ...triggerReads(stmt.triggers)],
  });
  const replaceNeeded = checkOrder.some(replaces) ? collectNeededSlots(table) : NOTHING_NEEDED;
  const writer = new RowWriter(txn, table, rt, stmt.returning, maxBytes, new TriggerRunner(txn, optOptions, nowMs, active));
  const assignmentsHaveSubquery = !planValues && values.some(exprContainsSubquery);
  const how: UpdateRules = { rules, order: checkOrder, assigned, reads: needed, replaceReads: replaceNeeded, triggers: stmt.triggers };
  const buildingUniqueIndexes = table.indexes.filter(mayHoldForeignEntry);
  const draws = new RowDraws(ctx, values);

  const prefetchUpdateWindow = async (startIdx: number): Promise<number> => {
    const endIdx = Math.min(matchedPks.length, startIdx + DML_PREFETCH_ROW_WINDOW);
    const winDataKeys = matchedPks
      .slice(startIdx, endIdx)
      .map((r) => encodeDataKeyForPk(table, r.slice(0, pkWidth)));
    const rawValues = winDataKeys.length > 0 ? await txn.batchGet(winDataKeys, { recordReadSpan: false }) : [];

    const wave2Keys: Uint8Array[] = [];
    const wave2Seen = new Set<string>(winDataKeys.map(bytesToHex));
    const pushWave2 = (key: Uint8Array) => {
      const hex = bytesToHex(key);
      if (wave2Seen.has(hex)) return;
      wave2Seen.add(hex);
      wave2Keys.push(key);
    };

    if (!assignmentsHaveSubquery) {
      for (let i = 0; i < winDataKeys.length; i++) {
        const rawBytes = rawValues[i];
        if (!rawBytes) continue;
        try {
          const oldDataKey = winDataKeys[i]!;
          const oldRaw = decodeFullRawTableRow(table, rawBytes);
          const hasUnhydratedNeededToast =
            needed.stored === undefined
              ? oldRaw.some(isToastPointer)
              : needed.stored.some((slot) => isToastPointer(oldRaw[slot] ?? null));
          if (hasUnhydratedNeededToast) continue;
          const oldSlots = readableRow(table, oldRaw, needed);
          for (const idx of buildingUniqueIndexes) {
            const ent = encodeOldIndexEntry(table, idx, oldSlots);
            if (ent && !ent.hasNull) pushWave2(ent.key);
          }
          const previewRaw: RawRowValue[] = [...oldRaw];
          const planned = plannedValues(startIdx + i);
          const rowCtx = draws.ahead(startIdx + i);
          for (let a = 0; a < assignments.length; a++) {
            previewRaw[assignments[a]!.column.slotIndex] = planned
              ? planned[a]!
              : evalExprSync(assignments[a]!.expr, oldSlots, rowCtx);
          }
          const previewSlots = rules.finish(previewRaw, { oldSlots });
          if (!previewSlots) continue;
          for (const c of checkOrder) {
            if (!c.index) {
              const targetKey = encodeDataKeyForRow(table, previewSlots);
              if (!bytesEqual(targetKey, oldDataKey)) pushWave2(targetKey);
            } else {
              const ent = encodeIndexKeyAndPayload(table, c.index, previewSlots);
              if (!ent || ent.hasNull) continue;
              const oldEnt = encodeOldIndexEntry(table, c.index, oldSlots);
              if (oldEnt && bytesEqual(ent.key, oldEnt.key)) continue;
              pushWave2(ent.key);
            }
          }
        } catch {
          // 評価失敗は本ループ側の実行順序に委ねる
        }
      }
    }
    if (table.fts) {
      for (const k of ftsStatsKeysOf(table.tableId)) pushWave2(k);
    }
    if (wave2Keys.length > 0) {
      await txn.batchGet(wave2Keys, { recordReadSpan: false });
    }
    return Math.max(startIdx + 1, endIdx);
  };

  return writer.statement(async () => {
    let prefetchedUntil = 0;
    for (let rowIdx = 0; rowIdx < matchedPks.length; rowIdx++) {
      if (matchedPks.length > 1 && rowIdx >= prefetchedUntil) {
        prefetchedUntil = await prefetchUpdateWindow(rowIdx);
      }
      const pkVals = matchedPks[rowIdx]!.slice(0, pkWidth);
      const dataKey = encodeDataKeyForPk(table, pkVals);
      // OR REPLACE 等で既に削除済みになっていないか確認し、最新の本体行を取得
      const old = await loadRow(txn, table, dataKey, needed);
      if (!old) continue;
      const planned = plannedValues(rowIdx);
      const assign = async (target: RawRowValue[]) => {
        if (planned) assignments.forEach((a, i) => (target[a.column.slotIndex] = planned[i]!));
        else await applyAssignmentsInPlace(table, assignments, old.slots, target, draws.final(rowIdx));
        if (table.fts) target[0] = sqlInt(ftsUpdatedRowid(target[0] as SqlValue));
      };
      await writer.update(old, assign, how);
    }
  });
}

// ---- DELETE 実行 ----

export async function executeDelete(
  stmt: BoundDeleteStmt,
  txn: TxnHandle,
  params: readonly SqlValue[],
  optOptions?: OptimizeOptions,
  nowMs?: number,
  /** この文を本体に持つ、動いている TRIGGER の名前。 */
  active: readonly string[] = [],
): Promise<DmlResult> {
  if (stmt.table.fts?.content) return executeFtsDelete(stmt, txn, params, optOptions, nowMs);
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
  const rowwise = new RowwiseExprs(stmt);
  stmt = { ...stmt, ...rowwise.returning() };

  // 1. オプティマイザ経由で対象行の主キーだけを実体化 (最小 ReadSpan + Halloween 問題防止 + 非参照 TOAST 列の無水和)
  const targetLogical =
    stmt.targetPlan ?? buildDmlTargetPlan(table, stmt.alias, stmt.where, stmt.orderBy, stmt.limit, stmt.offset);
  const targetPhys = optimizeAndPlan(rowwise.beforeWrites(targetLogical), {
    ...optOptions,
    params,
    nowMs,
    maxMemoryBytes: maxBytes,
  });
  await buildEager(targetPhys, rt);
  const matched = await collectPlanRows(targetPhys, { ...rt, rowsFollow: true });
  const matchedPks = stmt.orderBy ? matched : distinctTargetsInKeyOrder(table, matched);

  // 2. 本体行だけを 1 回の batchGet で取得し、索引・FTS・RETURNING に必要な列だけを水和する (非参照 TOAST 列は 0 読取)
  const dataKeys = matchedPks.map((pkVals) => encodeDataKeyForPk(table, pkVals));
  const rawValues = dataKeys.length > 0 ? await txn.batchGet(dataKeys) : [];
  const needed = collectNeededSlots(table, { exprs: [...(stmt.returning?.exprs ?? []), ...triggerReads(stmt.triggers)] });
  const writer = new RowWriter(txn, table, rt, stmt.returning, maxBytes, new TriggerRunner(txn, optOptions, nowMs, active));
  const { triggers } = stmt;
  if (triggers) {
    // 前の行の TRIGGER が後の行を変え得るので、1 行ずつ読み直す。上の batchGet で読んであるので、往復は増えない。
    return writer.statement(async () => {
      for (const dataKey of dataKeys) await writer.deleteWithTriggers(dataKey, needed, triggers);
    });
  }
  const targets: StoredRow[] = [];
  for (let i = 0; i < dataKeys.length; i++) {
    const bytes = rawValues[i];
    if (bytes) targets.push(await decodeRow(txn, table, dataKeys[i]!, bytes, needed));
  }

  // 消す行が多くても、持ち主の読取は束ねて 1 回で済ませる。この文が途中で消す行のエントリは、どの行から見ても消える側なので、
  // 先に読んでおいても答えは変わらない。
  const foreign = await foreignEntryKeys(
    txn,
    table,
    targets.map((t) => t.slots),
  );
  if (table.fts && targets.length > 1) {
    await txn.batchGet(ftsStatsKeysOf(table.tableId), { recordReadSpan: false });
  }

  return writer.statement(async () => {
    for (const [i, row] of targets.entries()) await writer.delete(row, foreign[i]!);
  });
}
