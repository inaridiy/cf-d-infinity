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
  decodeFullTableRow,
  encodeDataKeyForRow,
  encodeDataKeyForUniquePayload,
  encodeIndexKeyAndPayload,
  type IndexEntryEncoding,
} from "../codec/index-entry";
import { buildFtsDeleteOps, buildFtsInsertOps, buildFtsUpdateOps } from "../codec/fts";
import { bytesEqual } from "../codec/key";
import { encodeRow } from "../codec/row";
import type {
  IndexSchema,
  TableSchema,
  TxnHandle,
  WriteOp,
} from "../contracts/phase1";
import { ConstraintError, PredicateEvalError, ResourceLimitError, SqlError } from "../errors";
import {
  INT64_MAX,
  INT64_MIN,
  applyAffinity,
  sqlInt,
  type SqlValue,
} from "../value";
import {
  collectColRefs,
  evalExprAsync,
  evalExprSync,
  exprContainsSubquery,
  toSqliteBool,
  type BoundExpr,
  type EvalContext,
} from "../sql/expr";
import {
  indexEnforcesUnique,
  indexMaintainsDeletes,
  indexMaintainsPuts,
} from "../sql/index-states";
import { optimizeAndPlan, type OptimizeOptions } from "../sql/optimizer";
import type {
  BoundAssignment,
  BoundDeleteStmt,
  BoundInsertStmt,
  BoundReturningSpec,
  BoundUpdateStmt,
  BoundUpsertClause,
  BoundUpsertTarget,
  ConflictAction,
  LogicalPlan,
  OrderByItem,
  OutputColumn,
  ScanColumnSpec,
} from "../sql/plan";
import { DEFAULT_MAX_OPERATOR_BYTES, estimateRowBytes } from "./coprocessor";
import { buildEvalContext, collectPlanRows, type ExecRuntime } from "./operators";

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

/**
 * これから消すか書き換える各行 `rows` について、公開前の一意索引の旧キーの持ち主を読み、別の行のエントリが占めているキーを
 * 行ごとに返す。そのキーは消しても上書きしてもならない。消すと、残った行のエントリまで失われ、索引の公開後に重複を断れない。
 * 読取は他の読取と同じく確定時に検証される。エントリが無ければ自分のものと同じに扱い、墓標を残す (条件 5)。
 */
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

/**
 * 行の削除で積む書込。索引は `delete_only` 以降なら、エントリがまだ無くても墓標 (delete) を積む
 * (Q4: 時刻 S の backfill がこの墓標に負け、消えた行のエントリを書き戻さない)。別の行のエントリ `foreign` には触れない。
 */
function buildDeleteOpsForRow(table: TableSchema, oldSlots: readonly SqlValue[], foreign: ForeignKeys): WriteOp[] {
  const ops: WriteOp[] = [{ kind: "delete", key: encodeDataKeyForRow(table, oldSlots) }];
  for (const idx of table.indexes) {
    if (!indexMaintainsDeletes(idx)) continue;
    const ent = encodeOldIndexEntry(table, idx, oldSlots);
    if (ent && !isForeign(foreign, ent.key)) ops.push({ kind: "delete", key: ent.key });
  }
  return ops;
}

/** 行の挿入で積む書込。索引エントリは `write_only` 以降だけ書く。 */
function buildInsertOpsForRow(
  table: TableSchema,
  newSlots: readonly SqlValue[],
  foreign: ForeignKeys = NO_FOREIGN_KEYS,
): WriteOp[] {
  const ops: WriteOp[] = [
    { kind: "put", key: encodeDataKeyForRow(table, newSlots), value: encodeRow(newSlots) },
  ];
  for (const idx of table.indexes) {
    if (!indexMaintainsPuts(idx)) continue;
    const ent = encodeIndexKeyAndPayload(table, idx, newSlots);
    if (ent && !isForeign(foreign, ent.key)) ops.push({ kind: "put", key: ent.key, value: ent.value });
  }
  return ops;
}

/**
 * 行の更新で積む書込 (Q4 `commit`: dels = old.exclude(puts))。
 * - `public` 索引は backfill 完了済みで他行エントリを持たないため、キー・値ともバイト一致で不変なら
 *   冗長な `delete`/`put` を省略し、無関係な索引 Region を 2PC に巻き込まない (DINF-R2A)。
 * - `write_only` / `reorg` / `delete_only` は Q4 backfill との整合のため従来どおり書込を積む。
 * - 旧キーを別の行のエントリが占めていれば、消しも書き直しもしない。
 */
async function buildUpdateOpsForRow(
  txn: TxnHandle,
  table: TableSchema,
  oldSlots: readonly SqlValue[],
  newSlots: readonly SqlValue[],
): Promise<WriteOp[]> {
  const foreign = await foreignKeysOf(txn, table, oldSlots);
  const ops: WriteOp[] = [];
  const oldDataKey = encodeDataKeyForRow(table, oldSlots);
  const newDataKey = encodeDataKeyForRow(table, newSlots);
  if (!bytesEqual(oldDataKey, newDataKey)) {
    ops.push({ kind: "delete", key: oldDataKey });
  }
  ops.push({ kind: "put", key: newDataKey, value: encodeRow(newSlots) });

  for (const idx of table.indexes) {
    const del = indexMaintainsDeletes(idx);
    const put = indexMaintainsPuts(idx);
    if (!del && !put) continue;
    const oldEnt = del ? encodeOldIndexEntry(table, idx, oldSlots) : null;
    const newEnt = put ? encodeIndexKeyAndPayload(table, idx, newSlots) : null;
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

/** `OR REPLACE` で衝突した既存行を消す。 */
async function stageRowDeletes(txn: TxnHandle, table: TableSchema, rows: readonly SqlValue[][]): Promise<void> {
  const foreign = await foreignEntryKeys(txn, table, rows);
  for (let i = 0; i < rows.length; i++) {
    const row = rows[i]!;
    txn.stageWrites(buildDeleteOpsForRow(table, row, foreign[i]!));
    if (table.fts) {
      txn.stageWrites(await buildFtsDeleteOps(txn, table, row));
    }
  }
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
  skipSlot = -1,
): boolean {
  for (const col of table.columns) {
    if (col.slotIndex === skipSlot) continue;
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

/** 一意性を課す制約 1 つ (d/ キーの主キーか、一意索引)。 */
interface UniqueConstraint {
  /** 一意索引。未指定なら d/ キーの主キー (IPK・hidden rowid・WITHOUT ROWID の主キー)。 */
  readonly index?: IndexSchema;
  readonly slots: readonly number[];
  readonly label: string;
}

interface ConflictHit {
  readonly constraint: UniqueConstraint;
  readonly existingDataKey: Uint8Array;
  readonly existingSlots: SqlValue[];
}

function constraintLabel(table: TableSchema, slots: readonly number[]): string {
  if (table.fts) return "constraint failed";
  const names = slots.map(
    (slot) => `${table.name}.${table.columns.find((c) => c.slotIndex === slot)?.name ?? "rowid"}`,
  );
  return `UNIQUE constraint failed: ${names.join(", ")}`;
}

function matchesConflictTarget(c: UniqueConstraint, target: BoundUpsertTarget): boolean {
  return target.kind === "pk" ? !c.index : c.index?.indexId === target.indexId;
}

/**
 * SQLite と同じ順で一意性の制約を並べる (`sqlite3GenerateConstraintChecks`)。最初に衝突した制約が
 * UPSERT の対象選択・ABORT のエラー表示を決めるため、この順は結果の一部である。
 * - 一意索引は作成の逆順 (SQLite は新しい索引を表の索引リストの先頭へ繋ぐ)。
 * - UPSERT の対象になった制約は、ON CONFLICT 句の順に先頭へ出す。
 * - rowid 表の rowid (IPK・hidden rowid) は最初に検査する。ただし最初の ON CONFLICT 句の対象が rowid 以外なら、
 *   対象になった一意索引をすべて検査した後、残りの索引の前に検査する (後の句が rowid を対象にしても同じ位置)。
 * - WITHOUT ROWID の主キーは SQLite では索引の 1 つなので、カタログの作成順の位置 (`pkConstraintOrder`) に置き、
 *   一意索引と一緒に作成の逆順で検査する。
 */
function constraintCheckOrder(
  table: TableSchema,
  upserts: readonly BoundUpsertClause[],
): UniqueConstraint[] {
  const pkSlots = table.pkColumns.map((c) => c.slotIndex);
  const pk: UniqueConstraint = { slots: pkSlots, label: constraintLabel(table, pkSlots) };
  const toConstraint = (idx: IndexSchema): UniqueConstraint => {
    const slots = idx.keyColumns.map((c) => c.slotIndex);
    return { index: idx, slots, label: constraintLabel(table, slots) };
  };
  // 作成順 (WITHOUT ROWID なら主キーを作成位置に挟む) に並べてから逆にする。検査しない索引は位置を数えた後で除く。
  const created: (UniqueConstraint | undefined)[] = table.indexes.map((idx) =>
    indexEnforcesUnique(idx) ? toConstraint(idx) : undefined,
  );
  if (table.rowidMode === "without_rowid") created.splice(table.pkConstraintOrder ?? 0, 0, pk);
  const all = created.filter((c): c is UniqueConstraint => c !== undefined).reverse();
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
  const targetedIndexes = targeted.filter((c) => c !== pk);
  const first = upserts[0];
  const rowidDeferred = first?.targetConstraint !== undefined && first.targetConstraint.kind !== "pk";
  return rowidDeferred ? [...targetedIndexes, pk, ...rest] : [pk, ...targetedIndexes, ...rest];
}

/**
 * 新しい行 `newSlots` が既存行 (更新なら、更新前の `oldSlots` の行を除く) と衝突する制約を、`order` の順にすべて返す。
 * 同じ既存行と複数の制約で衝突する場合も制約ごとに 1 件ずつ返す (UPSERT の対象制約を見落とさないため)。
 * NULL (と NaN) を含む一意索引の値は SQLite と同じく衝突しない。
 * 公開前の一意索引では、値の変わらない更新を断らない。作成を始める前から重複していた行の他の列は、作成の間も更新できる。
 */
async function detectConflicts(
  txn: TxnHandle,
  table: TableSchema,
  newSlots: readonly SqlValue[],
  order: readonly UniqueConstraint[],
  oldSlots?: readonly SqlValue[],
  opts?: {
    /** true なら最初の衝突だけで打ち切る (`OR REPLACE` 以外は `hits[0]` のみ参照)。 */
    readonly stopAfterFirst?: boolean;
    /** 最初の衝突が `public` 一意索引かつ true のとき、本体 `d/` 行の読取を省く (`DO NOTHING` 用)。 */
    readonly skipRowLoadIf?: (c: UniqueConstraint) => boolean;
  },
): Promise<ConflictHit[]> {
  const hits: ConflictHit[] = [];
  const selfDataKey = oldSlots && encodeDataKeyForRow(table, oldSlots);
  const rowCache = new Map<string, SqlValue[] | null>();
  const readRow = async (dataKey: Uint8Array): Promise<SqlValue[] | null> => {
    const hex = bytesToHex(dataKey);
    if (rowCache.has(hex)) return rowCache.get(hex)!;
    const raw = await txn.getPoint(dataKey);
    const row = raw === null ? null : decodeFullTableRow(table, raw);
    rowCache.set(hex, row);
    return row;
  };

  for (const c of order) {
    let targetDataKey: Uint8Array;
    if (!c.index) {
      targetDataKey = encodeDataKeyForRow(table, newSlots);
    } else {
      const ent = encodeIndexKeyAndPayload(table, c.index, newSlots);
      if (!ent || ent.hasNull) continue;
      // 公開済み一意索引は Q4 条件 4 により必ず自前行 (selfDataKey) のため、キー不変なら再 get 不要。
      // 公開前の一意索引も、作成前から重複していた行の不変キー更新を断らない。
      if (oldSlots) {
        const oldEnt = encodeOldIndexEntry(table, c.index, oldSlots);
        if (oldEnt && bytesEqual(ent.key, oldEnt.key)) continue;
      }
      const existingIdxRaw = await txn.getPoint(ent.key);
      if (existingIdxRaw === null) continue;
      // 一意エントリの値 `[...uniqueValues, ...pkValues]` から対象データ行のキーを得る。
      targetDataKey = encodeDataKeyForUniquePayload(table, c.index, existingIdxRaw);
    }
    if (selfDataKey && bytesEqual(targetDataKey, selfDataKey)) continue;
    // Q4/Q5: public 一意索引のエントリが存在すれば対応する本体行も必ず存在する。
    if (hits.length === 0 && c.index?.state === "public" && opts?.skipRowLoadIf?.(c)) {
      hits.push({ constraint: c, existingDataKey: targetDataKey, existingSlots: [] });
      return hits;
    }
    const existingSlots = await readRow(targetDataKey);
    if (existingSlots === null) continue;
    hits.push({ constraint: c, existingDataKey: targetDataKey, existingSlots });
    if (opts?.stopAfterFirst) return hits;
  }
  return hits;
}

/** 衝突した既存行を重複なく返す (OR REPLACE の削除用)。 */
function distinctHitRows(hits: readonly ConflictHit[]): SqlValue[][] {
  const seen = new Set<string>();
  const rows: SqlValue[][] = [];
  for (const h of hits) {
    const hex = bytesToHex(h.existingDataKey);
    if (seen.has(hex)) continue;
    seen.add(hex);
    rows.push(h.existingSlots);
  }
  return rows;
}

function bytesToHex(b: Uint8Array): string {
  let out = "";
  for (let i = 0; i < b.length; i++) out += b[i]!.toString(16).padStart(2, "0");
  return out;
}

/** 衝突した制約に効く ON CONFLICT 句 (対象が一致する最初の句、なければ対象なしの句)。 */
function upsertForConstraint(
  upserts: readonly BoundUpsertClause[],
  c: UniqueConstraint,
): BoundUpsertClause | undefined {
  return upserts.find((u) => !u.targetConstraint || matchesConflictTarget(c, u.targetConstraint));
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

function exprRefsColIndex(expr: BoundExpr, colIdx: number): boolean {
  const refs = new Set<number>();
  collectColRefs(expr, refs);
  return refs.has(colIdx);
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

  const checkOrder = constraintCheckOrder(table, stmt.upserts);
  const updateCheckOrder = constraintCheckOrder(table, []);
  const hasAutoRowid = table.rowidMode === "hidden_rowid" || table.rowidMode === "ipk";
  const rowidSlot = hasAutoRowid ? table.pkColumns[0]!.slotIndex : -1;
  const indexUsesRowid =
    hasAutoRowid &&
    table.indexes.some(
      (idx) =>
        idx.keyColumns.some((k) => k.slotIndex === rowidSlot) ||
        (idx.whereExpr !== undefined && exprRefsColIndex(idx.whereExpr, rowidSlot)),
    );
  // ON CONFLICT / OR IGNORE では衝突時に挿入しない行が多いため、allocateRowid の空き確認 RPC を
  // 衝突検査後 (または excluded.rowid 参照時) まで遅延する。allocateRowid は空きを保証するので PK 衝突しない。
  const canDeferAutoRowid =
    hasAutoRowid && !indexUsesRowid && (stmt.upserts.length > 0 || stmt.conflictAction === "IGNORE");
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
  const stopAfterFirst = stmt.conflictAction !== "REPLACE";
  const skipRowLoadIf =
    stmt.upserts.length > 0
      ? (c: UniqueConstraint) => upsertForConstraint(stmt.upserts, c)?.action === "NOTHING"
      : undefined;
  const sp = txn.createSavepoint();
  const returned = makeReturnedCollector(maxBytes);
  let changes = 0;
  let lastInsertRowid: bigint | null = null;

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

      // rowid / IPK: 明示値は整数へ厳密変換し (非整数は datatype mismatch)、NULL なら自動採番 (条件を満たせば遅延) する。
      let deferredRowid = false;
      if (hasAutoRowid) {
        const explicit = coerceIpkValue(slots[rowidSlot] ?? null);
        if (explicit !== null) {
          slots[rowidSlot] = explicit;
        } else if (canDeferAutoRowid) {
          deferredRowid = true;
        } else {
          slots[rowidSlot] = sqlInt(await txn.allocateRowid(table.tableId));
        }
      }
      const ensureRowid = async () => {
        if (!deferredRowid) return;
        slots[rowidSlot] = sqlInt(await txn.allocateRowid(table.tableId));
        deferredRowid = false;
      };

      // 型親和性 + IPK 非 NULL + NOT NULL 検証
      if (!validateAndCoerceRow(table, slots, stmt.conflictAction, deferredRowid ? rowidSlot : -1)) {
        continue; // OR IGNORE
      }

      // PK / UNIQUE 衝突検査 (SQLite と同じ制約順。最初の衝突が UPSERT 句の選択とエラー表示を決める)
      const hits = await detectConflicts(
        txn,
        table,
        slots,
        deferredRowid ? checkOrderWithoutPk : checkOrder,
        undefined,
        { stopAfterFirst, skipRowLoadIf },
      );
      if (hits.length > 0) {
        const firstHit = hits[0]!;
        const upsert = upsertForConstraint(stmt.upserts, firstHit.constraint);
        if (upsert) {
          if (upsert.action === "NOTHING") continue;
          if (deferredRowid && upsertUsesExcludedRowid(upsert)) await ensureRowid();
          // DO UPDATE SET ... [WHERE ...]: 衝突した行を UPDATE する (挿入しようとした行は捨てる)。
          const evalRow = [...firstHit.existingSlots, ...slots];
          if (upsert.where) {
            const condVal = exprContainsSubquery(upsert.where)
              ? await evalExprAsync(upsert.where, evalRow, ctx)
              : evalExprSync(upsert.where, evalRow, ctx);
            if (toSqliteBool(condVal) !== true) continue;
          }
          const updatedSlots = [...firstHit.existingSlots];
          await applyAssignmentsInPlace(upsert.assignments ?? [], evalRow, updatedSlots, ctx);
          if (!validateAndCoerceRow(table, updatedSlots, stmt.conflictAction)) continue;
          const updateHits = await detectConflicts(
            txn,
            table,
            updatedSlots,
            updateCheckOrder,
            firstHit.existingSlots,
            { stopAfterFirst },
          );
          if (updateHits.length > 0) {
            if (stmt.conflictAction === "IGNORE") continue;
            if (stmt.conflictAction === "REPLACE") {
              await stageRowDeletes(txn, table, distinctHitRows(updateHits));
            } else {
              throw new ConstraintError(updateHits[0]!.constraint.label);
            }
          }
          txn.stageWrites(await buildUpdateOpsForRow(txn, table, firstHit.existingSlots, updatedSlots));
          changes++;
          if (stmt.returning) {
            returned.push(await evalReturningRow(stmt.returning, updatedSlots, ctx));
          }
          continue;
        }

        if (stmt.conflictAction === "IGNORE") continue;
        if (stmt.conflictAction === "REPLACE") {
          await stageRowDeletes(txn, table, distinctHitRows(hits));
        } else {
          throw new ConstraintError(firstHit.constraint.label);
        }
      }

      await ensureRowid();
      txn.stageWrites(buildInsertOpsForRow(table, slots));
      if (table.fts) {
        txn.stageWrites(await buildFtsInsertOps(txn, table, slots));
      }
      changes++;
      if (table.rowidMode !== "without_rowid") {
        const rowid = slots[table.pkColumns[0]!.slotIndex];
        if (rowid?.tag === "int") lastInsertRowid = rowid.value;
      }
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
    lastInsertRowid,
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
  const checkOrder = constraintCheckOrder(table, []);
  const sp = txn.createSavepoint();
  const returned = makeReturnedCollector(maxBytes);
  let changes = 0;

  try {
    for (const targetSlots of matchedRows) {
      const dataKey = encodeDataKeyForRow(table, targetSlots);
      // OR REPLACE 等で既に削除済みになっていないか確認し、最新の物理スロットを取得
      const stillThere = await txn.getPoint(dataKey);
      if (stillThere === null) continue;
      const oldSlots = decodeFullTableRow(table, stillThere);
      const newSlots = [...oldSlots];

      await applyAssignmentsInPlace(stmt.assignments, oldSlots, newSlots, ctx);

      if (!validateAndCoerceRow(table, newSlots, stmt.conflictAction)) {
        continue;
      }

      const hits = await detectConflicts(txn, table, newSlots, checkOrder, oldSlots, {
        stopAfterFirst: stmt.conflictAction !== "REPLACE",
      });
      if (hits.length > 0) {
        if (stmt.conflictAction === "IGNORE") continue;
        if (stmt.conflictAction === "REPLACE") {
          await stageRowDeletes(txn, table, distinctHitRows(hits));
        } else {
          throw new ConstraintError(hits[0]!.constraint.label);
        }
      }

      txn.stageWrites(await buildUpdateOpsForRow(txn, table, oldSlots, newSlots));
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
  // 消す行が多くても、持ち主の読取は束ねて 1 回で済ませる。この文が途中で消す行のエントリは、どの行から見ても消える側なので、
  // 先に読んでおいても答えは変わらない。
  const foreign = await foreignEntryKeys(txn, table, matchedRows);

  const sp = txn.createSavepoint();
  const returned = makeReturnedCollector(maxBytes);
  let changes = 0;

  try {
    for (const [i, targetSlots] of matchedRows.entries()) {
      txn.stageWrites(buildDeleteOpsForRow(table, targetSlots, foreign[i]!));
      if (table.fts) {
        txn.stageWrites(await buildFtsDeleteOps(txn, table, targetSlots));
      }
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
