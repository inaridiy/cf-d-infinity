// FTS5 表の特別な書込: 命令の INSERT (`INSERT INTO f(f, ...) VALUES('rebuild')`) と、列の値を持たない表
// (`content='t'` と `content=''`) の INSERT / UPDATE / DELETE。
//
// 列の値を持たない表への書込は索引だけを変える。索引から消すには元の値が要るので、
// - `'delete'` 命令は、文に書かれた値を使う (元の表のトリガは、これで 1 行分の語だけを書き換える)。
// - 外部コンテンツ表の DELETE / UPDATE は、元の表の今の値を使う。食い違っていれば索引が壊れるのは SQLite と同じ。
// - contentless_delete=1 の表は、行ごとに覚えた語の一覧を使う。
// rowid の衝突は検査しない (SQLite も、これらの表では検査しない)。
//
// 索引を丸ごと捨てる `rebuild` と `delete-all` は、表を新しい tableId に替える DDL (`renew_table`) と書込を 1 つの取引に
// 入れる。古い索引の掃除は DROP TABLE と同じ仕組みに任せるので、1 件ずつの削除を取引に載せずに済む。

import {
  buildFtsContentlessDeleteOps,
  buildFtsDeleteOps,
  buildFtsInsertOps,
  decodeFtsDoclenKeyRowid,
  encodeFtsDoclenKey,
  encodeFtsDoclenSpan,
  encodeFtsRebuildRow,
  encodeFtsStatsKey,
  encodeFtsStatsValue,
  encodeFtsTermsKey,
  ftsCorrupt,
  ftsQueryTextOf,
} from "../codec/fts";
import { encodeFtsTableSpan } from "../codec/key";
import type { TableSchema, TxnHandle, WriteOp } from "../contracts/phase1";
import { ResourceLimitError, SqlError, UnsupportedError } from "../errors";
import { toRows } from "../batch";
import { collectColRefs } from "../sql/expr";
import { castToInt64 } from "../sql/functions";
import { ftsContentRows, ftsContentRowsPlan, ftsRenewalInTrigger, ftsRenewalOf } from "../sql/fts-content";
import { optimizeAndPlan, type OptimizeOptions } from "../sql/optimizer";
import type { BoundDeleteStmt, BoundInsertStmt, BoundUpdateStmt, FtsContentSource, LogicalPlan } from "../sql/plan";
import { INT64_MAX, applyAffinity, asciiFold, sqlInt, type SqlValue } from "../value";
import { DEFAULT_MAX_OPERATOR_BYTES } from "./coprocessor";
import {
  applyAssignmentsInPlace,
  coerceIpkValue,
  evalReturningRow,
  executeInsert,
  ftsStatsKeysOf,
  makeReturnedCollector,
  type DmlResult,
} from "./dml";
import { missingContentRow } from "./fts-scan";
import { buildEvalContext, buildOperator, collectPlanRows, type ExecRuntime } from "./operators";

function runtimeOf(
  txn: TxnHandle,
  params: readonly SqlValue[],
  optOptions: OptimizeOptions | undefined,
  nowMs: number | undefined,
): ExecRuntime {
  const maxMemoryBytes = optOptions?.maxMemoryBytes ?? DEFAULT_MAX_OPERATOR_BYTES;
  return { txn, params, nowMs, optOptions, maxMemoryBytes, uncorrelatedCache: new Map() };
}
const planOf = (plan: LogicalPlan, rt: ExecRuntime) =>
  optimizeAndPlan(plan, { ...rt.optOptions, params: rt.params, nowMs: rt.nowMs, maxMemoryBytes: rt.maxMemoryBytes });

/** `sqlite3_value_numeric_type` が INTEGER になる値。整数の形の文字列は整数として扱い、"8.0" や 8.0 は含めない。 */
function numericInt(v: SqlValue): bigint | null {
  if (v?.tag === "int") return v.value;
  if (v?.tag !== "text" || !/^[ \t-\r]*[+-]?[0-9]+[ \t-\r]*$/.test(v.value)) return null;
  const n = applyAffinity(v, "NUMERIC");
  return n?.tag === "int" ? n.value : null;
}

/** UPDATE が rowid に入れる値。整数でなければ、SQLite の FTS5 と同じく型の誤りになる。 */
export function ftsUpdatedRowid(v: SqlValue): bigint {
  const id = numericInt(v);
  if (id === null) throw new SqlError("datatype mismatch");
  return id;
}

/** `sqlite3_column_int64` と同じ、rowid 列の値の読み方。 */
const rowidOf = (v: SqlValue) => (v === null ? 0n : castToInt64(v));

const isContentless = (table: TableSchema) => table.fts!.content?.table === "";

/** 一度に、元の表から引く行と、語の一覧を先に読む行の数。 */
const CONTENT_CHUNK = 256;

/** 元の表の行を、物理スロットの並び (rowid、宣言順の列) で返す。無い行は含まない。 */
async function readContentRows(source: FtsContentSource, rowids: readonly bigint[], rt: ExecRuntime): Promise<Map<bigint, SqlValue[]>> {
  const out = new Map<bigint, SqlValue[]>();
  for (let i = 0; i < rowids.length; i += CONTENT_CHUNK) {
    const plan = ftsContentRowsPlan(source, rowids.slice(i, i + CONTENT_CHUNK));
    for (const row of await collectPlanRows(planOf(plan, rt), rt)) {
      const id = rowidOf(row[0]!);
      if (!out.has(id)) out.set(id, [sqlInt(id), ...row.slice(1)]);
    }
  }
  return out;
}

/** 1 行を索引から消す。`old` は元の表の今の行で、無ければ行の一覧からだけ外す。 */
async function deleteContentRow(txn: TxnHandle, table: TableSchema, rowid: bigint, old: readonly SqlValue[] | undefined): Promise<void> {
  if (table.fts!.contentlessDelete) txn.stageWrites(await buildFtsContentlessDeleteOps(txn, table, rowid));
  else if (old) txn.stageWrites(await buildFtsDeleteOps(txn, table, old));
  else txn.stageWrites([{ kind: "delete", key: encodeFtsDoclenKey(table.tableId, rowid) }]);
}

/** 索引にある最大の rowid。 */
async function lastContentRowid(txn: TxnHandle, tableId: number): Promise<bigint> {
  for await (const { key } of txn.scanKv(encodeFtsDoclenSpan(tableId), { reverse: true, limit: 1, pageRows: 1 })) return decodeFtsDoclenKeyRowid(key);
  return 0n;
}

/** rowid を省いた行の番号。SQLite と同じく、索引にある最大の rowid の次。 */
async function nextContentRowid(txn: TxnHandle, tableId: number): Promise<bigint> {
  const last = await lastContentRowid(txn, tableId);
  // SQLite はここで空いている番号を乱数で探す。
  if (last === INT64_MAX) throw new SqlError("database or disk is full");
  return last + 1n;
}

/**
 * 複数の行を書く文が 1 行ずつ読む統計と語の一覧を、CONTENT_CHUNK 行ごとにまとめて先に読む。返す関数を、行を書く前に呼ぶ。
 * 先に読むだけなので、`rowidsFrom` の見込みは外れてよい。読んだものの記録は、行を書くときの読取が行う。
 */
function indexPrefetch(
  txn: TxnHandle,
  table: TableSchema,
  rows: number,
  rowidsFrom: (from: number, to: number) => readonly bigint[] | Promise<readonly bigint[]>,
): (at: number) => Promise<void> {
  let done = 0;
  return async (at) => {
    if (rows < 2 || at < done) return;
    const keys = at === 0 ? ftsStatsKeysOf(table.tableId) : [];
    done = Math.min(rows, at + CONTENT_CHUNK);
    if (table.fts!.contentlessDelete) for (const id of await rowidsFrom(at, done)) keys.push(encodeFtsTermsKey(table.tableId, id));
    if (keys.length > 0) await txn.batchGet(keys, { recordReadSpan: false });
  };
}

// ---- 命令 ----

/** SQLite の索引の構造を調整する設定。D∞ の索引には対応するものが無いので、値だけ確かめて捨てる。 */
const TUNING: Readonly<Record<string, (v: number) => boolean>> = {
  pgsz: (v) => v >= 32 && v <= 65536,
  hashsize: (v) => v > 0,
  automerge: (v) => v >= 0 && v <= 64,
  usermerge: (v) => v >= 2 && v <= 16,
  crisismerge: (v) => v >= 0,
  deletemerge: () => true,
  "secure-delete": (v) => v >= 0,
  insttoken: (v) => v >= 0,
};

/** 命令を実行し、以後の行を書く表を返す (`rebuild` と `delete-all` は表を替える)。 */
async function runCommand(
  table: TableSchema,
  command: string,
  rank: SqlValue,
  slots: readonly SqlValue[],
  content: FtsContentSource | undefined,
  rt: ExecRuntime,
): Promise<TableSchema> {
  const name = asciiFold(command);
  const fts = table.fts!;
  switch (name) {
    case "delete":
      if (!fts.content) break;
      if (fts.contentlessDelete) throw new SqlError("'delete' may not be used with a contentless_delete=1 table");
      if (slots[0] !== null) rt.txn.stageWrites(await buildFtsDeleteOps(rt.txn, table, slots));
      return table;
    case "delete-all":
      if (!fts.content) throw new SqlError("'delete-all' may only be used with a contentless or external content fts5 table");
      return renewTable(table, rt.txn);
    case "rebuild":
      if (isContentless(table)) throw new SqlError("'rebuild' may not be used with a contentless fts5 table");
      // 列の値を持つ表の索引は、行と同じ取引でしか変わらないので、作り直しても同じものになる。
      return content ? rebuild(table, content, rt) : table;
    case "integrity-check":
      if (isContentless(table)) return table;
      // 元の表との照合は、SQLite と同じく引数が 0 でないときだけ行う。
      if (!content || rowidOf(rank) !== 0n) await checkIndex(table, content, rt);
      return table;
    case "optimize":
    case "merge":
    case "flush":
      return table;
    case "rank":
      throw new UnsupportedError('FTS5 "rank" configuration');
  }
  const value = numericInt(rank);
  if (value === null || !Object.hasOwn(TUNING, name) || !TUNING[name]!(Number(BigInt.asIntN(32, value)))) {
    throw new SqlError("SQL logic error");
  }
  return table;
}

async function renewTable(table: TableSchema, txn: TxnHandle): Promise<TableSchema> {
  const catalog = await txn.stageDdl({ kind: "renew_table", name: table.name, tableId: table.tableId });
  return catalog.tablesByFoldedName.get(asciiFold(table.name))!;
}

/** 書込 1 件が、キーと値の中身の他に、確定まで取引の中で占める大きさ (V8 で実測。大半は Uint8Array 2 つ分)。 */
const OP_OVERHEAD_BYTES = 600;

async function rebuild(old: TableSchema, content: FtsContentSource, rt: ExecRuntime): Promise<TableSchema> {
  const plan = planOf(ftsContentRows(content), rt);
  const table = await renewTable(old, rt.txn);
  const stats = new Map<number, { docs: bigint; tokens: bigint }>();
  const maxBytes = rt.maxMemoryBytes!;
  let bytes = 0;
  const op = buildOperator(plan, rt);
  await op.open();
  try {
    for (let batch = await op.next(); batch; batch = await op.next()) {
      for (const row of toRows(batch)) {
        const enc = encodeFtsRebuildRow(table, [sqlInt(rowidOf(row[0]!)), ...row.slice(1)]);
        for (const w of enc.ops) bytes += OP_OVERHEAD_BYTES + w.key.length + (w.kind === "put" ? w.value.length : 0);
        if (bytes > maxBytes) {
          throw new ResourceLimitError(
            `FTS5 'rebuild' of "${table.name}" exceeded memory limit (${bytes} > ${maxBytes} bytes); ` +
              `run 'delete-all' and insert the rows in several transactions instead`,
          );
        }
        rt.txn.stageWrites(enc.ops);
        const s = stats.get(enc.stripe) ?? { docs: 0n, tokens: 0n };
        stats.set(enc.stripe, { docs: s.docs + 1n, tokens: s.tokens + BigInt(enc.totalTokens) });
      }
    }
  } finally {
    await op.close();
  }
  rt.txn.stageWrites(
    [...stats].map(([stripe, s]): WriteOp => ({
      kind: "put",
      key: encodeFtsStatsKey(table.tableId, stripe),
      value: encodeFtsStatsValue(s.docs, s.tokens),
    })),
  );
  return table;
}

/** 順序に依らない 64 bit の照合値。各エントリのハッシュの和を取る。 */
class EntrySum {
  private a = 0;
  private b = 0;
  add(key: Uint8Array, value: Uint8Array): void {
    let h = 0x811c9dc5;
    let g = 0x9747b28c ^ key.length;
    for (const part of [key, value]) {
      for (let i = 0; i < part.length; i++) {
        h = Math.imul(h ^ part[i]!, 0x01000193);
        g = Math.imul(g ^ part[i]!, 0x5bd1e995);
        g ^= g >>> 15;
      }
    }
    this.a = (this.a + h) | 0;
    this.b = (this.b + g) | 0;
  }
  equals(o: EntrySum): boolean {
    return this.a === o.a && this.b === o.b;
  }
}

/** 行から作り直した索引と、`f/` にある索引を比べる。どちらも流して読むので、大きさに依らず動く。 */
async function checkIndex(table: TableSchema, content: FtsContentSource | undefined, rt: ExecRuntime): Promise<void> {
  const expected = new EntrySum();
  const stats = new Map<number, { docs: bigint; tokens: bigint }>();
  const plan = planOf(content ? ftsContentRows(content) : scanOfRows(table), rt);
  const op = buildOperator(plan, rt);
  await op.open();
  try {
    for (let batch = await op.next(); batch; batch = await op.next()) {
      for (const row of toRows(batch)) {
        const enc = encodeFtsRebuildRow(table, [sqlInt(rowidOf(row[0]!)), ...row.slice(1)]);
        for (const w of enc.ops) if (w.kind === "put") expected.add(w.key, w.value);
        const s = stats.get(enc.stripe) ?? { docs: 0n, tokens: 0n };
        stats.set(enc.stripe, { docs: s.docs + 1n, tokens: s.tokens + BigInt(enc.totalTokens) });
      }
    }
  } finally {
    await op.close();
  }
  for (const [stripe, s] of stats) expected.add(encodeFtsStatsKey(table.tableId, stripe), encodeFtsStatsValue(s.docs, s.tokens));
  const actual = new EntrySum();
  for await (const { key, value } of rt.txn.scanKv(encodeFtsTableSpan(table.tableId))) actual.add(key, value);
  if (!expected.equals(actual)) throw ftsCorrupt();
}

/** 列の値を持つ FTS5 表の全行。出力は物理スロットの並び。 */
function scanOfRows(table: TableSchema): LogicalPlan {
  const columns = [
    { slotIndex: 0, columnId: 0, name: "rowid", affinity: "INTEGER" as const, collation: "BINARY" as const, isRowid: true },
    ...table.columns.map((c) => ({ ...c, isRowid: false })),
  ];
  const schema = columns.map((c) => ({ name: c.name, affinity: c.affinity, collation: c.collation, hasCollation: true }));
  return { kind: "scan", tableId: table.tableId, tableName: table.name, alias: table.name, table, columns, predicates: [], schema };
}

// ---- INSERT / UPDATE / DELETE ----

export async function executeFtsInsert(
  stmt: BoundInsertStmt,
  txn: TxnHandle,
  params: readonly SqlValue[],
  optOptions?: OptimizeOptions,
  nowMs?: number,
  /** この文が TRIGGER の本体にあるか。 */
  inTrigger = false,
): Promise<DmlResult> {
  const rt = runtimeOf(txn, params, optOptions, nowMs);
  const ctx = buildEvalContext(rt);
  const { command, rank } = stmt.ftsHidden ?? {};
  let table = stmt.table;
  const sources = stmt.defaultValues ? [[]] : await collectPlanRows(planOf(stmt.source!, rt), rt);
  const returned = makeReturnedCollector(rt.maxMemoryBytes!);
  let changes = 0;
  let lastInsertRowid: bigint | null = null;

  /** 列の値を持つ表の、続いた普通の行。通常の INSERT にまとめて任せる。 */
  let plain: SqlValue[][] = [];
  const kept = stmt.targetColumns.map((c, i) => [c, i] as const).filter(([c]) => c.slotIndex >= 0);
  const flushPlain = async () => {
    if (plain.length === 0) return;
    const rows = plain.map((r) => kept.map(([, i]) => ({ kind: "literal" as const, value: r[i] ?? null })));
    plain = [];
    const schema = kept.map(([c]) => ({ name: c.name, affinity: null, collation: "BINARY" as const, hasCollation: false }));
    const { ftsHidden: _, ...rest } = stmt;
    const res = await executeInsert(
      { ...rest, table, targetColumns: kept.map(([c]) => c), defaultValues: kept.length === 0, source: { kind: "values", rows, schema } },
      txn,
      params,
      optOptions,
      nowMs,
    );
    changes += res.changes;
    lastInsertRowid = res.lastInsertRowid ?? lastInsertRowid;
    for (const r of res.rows) returned.push(r);
  };

  const sp = txn.createSavepoint();
  try {
    let nextRowid: bigint | undefined;
    const rowidAt = kept.find(([c]) => c.slotIndex === 0)?.[1] ?? -1;
    const prefetch = indexPrefetch(txn, table, table.fts!.content ? sources.length : 0, async (from, to) => {
      const given = sources.slice(from, to).map((r) => r[rowidAt] ?? null);
      let last = given.includes(null) ? (nextRowid === undefined ? await lastContentRowid(txn, table.tableId) : nextRowid - 1n) : 0n;
      return given.map((v) => {
        const id = v === null ? BigInt.asIntN(64, last + 1n) : rowidOf(v);
        if (id > last) last = id;
        return id;
      });
    });
    for (const [at, source] of sources.entries()) {
      await prefetch(at);
      const verb = command === undefined ? null : (source[command] ?? null);
      if (verb === null && !table.fts!.content) {
        plain.push(source);
        if (kept.length === 0) await flushPlain();
        continue;
      }
      await flushPlain();
      const slots: SqlValue[] = new Array(table.physicalSlots.length).fill(null);
      for (const [c, i] of kept) slots[c.slotIndex] = source[i] ?? null;
      // 仮想表への INSERT は、命令の行でも rowid の型を先に確かめる。
      slots[0] = coerceIpkValue(slots[0]!);
      changes++;
      if (verb !== null) {
        const renewal = inTrigger && ftsRenewalOf(table, verb);
        if (renewal) throw ftsRenewalInTrigger(renewal);
        table = await runCommand(table, ftsQueryTextOf(verb), rank === undefined ? null : (source[rank] ?? null), slots, stmt.ftsContent, rt);
        nextRowid = undefined;
        lastInsertRowid = 0n;
        continue;
      }
      if (slots[0] === null) slots[0] = sqlInt(nextRowid ?? (await nextContentRowid(txn, table.tableId)));
      const { value: rowid } = slots[0] as { value: bigint };
      if (table.fts!.contentlessDelete && stmt.conflictAction === "REPLACE") await deleteContentRow(txn, table, rowid, undefined);
      txn.stageWrites(await buildFtsInsertOps(txn, table, slots));
      // 続く行の番号は、読み直さずに数える (この文が入れた行と、読んだ最大の番号の後ろだから空いている)。
      if (source[rowidAt] == null) nextRowid = rowid === INT64_MAX ? undefined : rowid + 1n;
      else if (nextRowid !== undefined && rowid >= nextRowid) nextRowid = rowid === INT64_MAX ? undefined : rowid + 1n;
      lastInsertRowid = rowid;
      if (stmt.returning) returned.push(await evalReturningRow(stmt.returning, slots, rt));
    }
    await flushPlain();
  } catch (err) {
    txn.rollbackToSavepoint(sp);
    throw err;
  }
  return { changes, columns: stmt.returning ? stmt.returning.schema.map((c) => c.name) : [], rows: returned.rows, lastInsertRowid };
}

const rowidsOf = (rows: readonly (readonly SqlValue[])[]) => rows.map((r) => (r[0] as { value: bigint }).value);

export async function executeFtsDelete(
  stmt: BoundDeleteStmt,
  txn: TxnHandle,
  params: readonly SqlValue[],
  optOptions?: OptimizeOptions,
  nowMs?: number,
): Promise<DmlResult> {
  const rt = runtimeOf(txn, params, optOptions, nowMs);
  const { table } = stmt;
  const rowids = rowidsOf(await collectPlanRows(planOf(stmt.targetPlan!, rt), rt));
  if (rowids.length === 0) return { changes: 0, columns: [], rows: [] };
  if (isContentless(table) && !table.fts!.contentlessDelete) {
    throw new SqlError(`cannot DELETE from contentless fts5 table: ${table.name}`);
  }
  const rows = stmt.ftsContent ? await readContentRows(stmt.ftsContent, rowids, rt) : undefined;
  const prefetch = indexPrefetch(txn, table, rowids.length, (from, to) => rowids.slice(from, to));
  const sp = txn.createSavepoint();
  try {
    for (const [i, id] of rowids.entries()) {
      await prefetch(i);
      await deleteContentRow(txn, table, id, rows?.get(id));
    }
  } catch (err) {
    txn.rollbackToSavepoint(sp);
    throw err;
  }
  return { changes: rowids.length, columns: [], rows: [] };
}

export async function executeFtsUpdate(
  stmt: BoundUpdateStmt,
  txn: TxnHandle,
  params: readonly SqlValue[],
  optOptions?: OptimizeOptions,
  nowMs?: number,
): Promise<DmlResult> {
  const rt = runtimeOf(txn, params, optOptions, nowMs);
  const ctx = buildEvalContext(rt);
  const { table } = stmt;
  const fts = table.fts!;
  const rowids = rowidsOf(await collectPlanRows(planOf(stmt.targetPlan!, rt), rt));
  const rows = stmt.ftsContent && rowids.length > 0 ? await readContentRows(stmt.ftsContent, rowids, rt) : undefined;
  const prefetch = indexPrefetch(txn, table, rowids.length, (from, to) => rowids.slice(from, to));
  const assigned = new Set(stmt.assignments.map((a) => a.column.slotIndex));
  const indexed = table.columns.filter((_, i) => fts.indexedColumns[i]);
  const refs = new Set<number>();
  for (const a of stmt.assignments) collectColRefs(a.expr, refs);
  const readsColumns = [...refs].some((slot) => slot > 0);

  const sp = txn.createSavepoint();
  try {
    for (const [i, id] of rowids.entries()) {
      await prefetch(i);
      const old = rows?.get(id);
      if (rows && !old && readsColumns) throw missingContentRow(table, id);
      const before = old ?? table.physicalSlots.map((_, i) => (i === 0 ? sqlInt(id) : null));
      const after = [...before];
      await applyAssignmentsInPlace(table, stmt.assignments, before, after, ctx);
      const target = numericInt(after[0] as SqlValue);
      if (isContentless(table)) {
        const touched = indexed.some((c) => assigned.has(c.slotIndex));
        // 索引しない列だけの UPDATE は、書く先が無いので何も変えない。
        if (!touched && target === id) continue;
        if (!fts.contentlessDelete) throw new SqlError(`cannot UPDATE contentless fts5 table: ${table.name}`);
        if (indexed.some((c) => !assigned.has(c.slotIndex))) {
          throw new SqlError(`cannot UPDATE a subset of columns on fts5 contentless-delete table: ${table.name}`);
        }
      }
      const rowid = ftsUpdatedRowid(after[0] as SqlValue);
      after[0] = sqlInt(rowid);
      await deleteContentRow(txn, table, id, old);
      if (fts.contentlessDelete && stmt.conflictAction === "REPLACE" && rowid !== id) await deleteContentRow(txn, table, rowid, undefined);
      txn.stageWrites(await buildFtsInsertOps(txn, table, after as SqlValue[]));
    }
  } catch (err) {
    txn.rollbackToSavepoint(sp);
    throw err;
  }
  return { changes: rowids.length, columns: [], rows: [] };
}
