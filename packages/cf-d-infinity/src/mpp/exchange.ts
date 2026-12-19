// MPP の段の間で Batch を渡す R2 Exchange (I7、Q8)。
//
// - 1 つの試行 (attempt) は、自分だけのキーに 1 つのオブジェクトを書く。同じタスクの別の試行が遅れて届いても、他の試行の
//   出力には触れない。どの試行を使うかは QueryDO だけが決める。
// - オブジェクトは、どの問い合わせのどの試行が書いたかを自分でも名乗る。読む側は名前と中身の食い違いを見逃さない。
// - Batch は JSON を通さずに符号化する。int64、-0.0 と ±Inf、埋め込み NUL、空の BLOB と NULL の区別を失わない。

import { compact, nullBitmapByteLength, type Batch, type ColumnVector } from "../batch";
import { SqlError } from "../errors";
import { BinaryReader, BinaryWriter, readR2Object } from "../r2/wal-sst";
import type { R2BucketBackend } from "../r2/r2-backend";
import { deliver } from "../txn/txdo";
import type { SqlValue } from "../value";

export interface MppFaults {
  /** Q6: T で見える版を選ぶ前に墓標を捨てる。 */
  tombstoneIgnoredInMerge?: boolean;
  /** Q6: 走査中に経路が替わると、退役した親の結果を残したまま子の結果も足す。 */
  splitDoubleOrMiss?: boolean;
  /** Q8: Exchange のキーに attemptId を入れない。 */
  unscopedExchangePath?: boolean;
  /** Q8: 勝者だけでなく、タスクの全ての試行の出力を Reduce に渡す。 */
  doubleCountRetry?: boolean;
  /** Q8: 全タスクの勝者が揃う前に Reduce を始める。 */
  publishBeforeAllTasks?: boolean;
  /** Q8: Reduce がまだ読んでいない勝者の出力も回収する。 */
  gcActiveAttempt?: boolean;
}

export interface TaskId {
  readonly queryId: string;
  readonly stageId: number;
  readonly taskId: number;
}
export interface AttemptId extends TaskId {
  /** 実行のたびに新しく作る。同じ要求が 2 回届いても、2 つの実行は別の試行になる。 */
  readonly attemptId: string;
}

export function exchangeKey({ queryId, stageId, taskId, attemptId }: AttemptId, faults: MppFaults = {}): string {
  const task = `mpp/${queryId}/s${stageId}/t${taskId}`;
  return faults.unscopedExchangePath ? `${task}.batch` : `${task}/a${attemptId}.batch`;
}

// ---- Batch の符号化 ----
//
// 列ごとに [種類 | 中身]。数値の列は TypedArray の中身をそのまま写す (Cloudflare も Node もリトルエンディアン)。
// 可変長の値は wal-sst.ts と同じく、u32 の長さ (NULL は 0xffffffff) を前置する。

const BATCH_MAGIC = 0x4458_4231; // "DXB1"
const OBJECT_MAGIC = 0x4458_4f31; // "DXO1"
const COLUMN_KINDS = ["mixed", "int", "real", "text", "blob"] as const;
/** 対にならないサロゲートを含む TEXT。UTF-8 では別の文字に化けるので、UTF-16 のまま写す。 */
const TEXT16 = 5;
const NULL_CELL = 0;

const utf8 = new TextEncoder();
const fromUtf8 = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
const illFormed = (s: string) => /\p{Surrogate}/u.test(s);

const view = (a: ArrayBufferView) => new Uint8Array(a.buffer, a.byteOffset, a.byteLength);
const toUtf16 = (s: string) => view(Uint16Array.from({ length: s.length }, (_, i) => s.charCodeAt(i)));
function fromUtf16(b: Uint8Array): string {
  let s = "";
  for (let i = 0; i < b.length; i += 2) s += String.fromCharCode(b[i]! | (b[i + 1]! << 8));
  return s;
}

function writeCell(w: BinaryWriter, v: SqlValue) {
  if (v === null) return w.u8(NULL_CELL);
  if (v.tag === "text" && illFormed(v.value)) {
    w.u8(TEXT16);
    return w.bytes(toUtf16(v.value));
  }
  w.u8(COLUMN_KINDS.indexOf(v.tag));
  switch (v.tag) {
    case "int":
      return w.raw(view(BigInt64Array.of(v.value)));
    case "real":
      return w.raw(view(Float64Array.of(v.value)));
    case "text":
      return w.bytes(utf8.encode(v.value));
    case "blob":
      return w.bytes(v.value);
  }
}
function readCell(r: BinaryReader): SqlValue {
  const kind = r.u8();
  if (kind === NULL_CELL) return null;
  if (kind === TEXT16) return { tag: "text", value: fromUtf16(r.bytes()) };
  switch (COLUMN_KINDS[kind]) {
    case "int":
      return { tag: "int", value: new BigInt64Array(r.raw(8).buffer)[0]! };
    case "real":
      return { tag: "real", value: new Float64Array(r.raw(8).buffer)[0]! };
    case "text":
      return { tag: "text", value: fromUtf8.decode(r.bytes()) };
    case "blob":
      return { tag: "blob", value: r.bytes() };
    default:
      throw Error("unknown cell kind in exchange batch");
  }
}

function writeColumn(w: BinaryWriter, col: ColumnVector) {
  const wide = col.type === "text" && col.values.some((s) => s !== null && illFormed(s));
  w.u8(wide ? TEXT16 : COLUMN_KINDS.indexOf(col.type));
  switch (col.type) {
    case "int":
    case "real":
      w.raw(col.nulls);
      w.raw(view(col.values));
      return;
    case "text":
      for (const s of col.values) w.bytes(s === null ? null : wide ? toUtf16(s) : utf8.encode(s));
      return;
    case "blob":
      for (const b of col.values) w.bytes(b);
      return;
    case "mixed":
      for (const v of col.values) writeCell(w, v);
  }
}
function readColumn(r: BinaryReader, length: number): ColumnVector {
  const list = <T>(item: () => T) => Array.from({ length }, item);
  const kind = r.u8();
  if (kind === TEXT16) {
    const values = list(() => r.nullable());
    return { type: "text", length, values: values.map((b) => b && fromUtf16(b)) };
  }
  const type = COLUMN_KINDS[kind];
  switch (type) {
    case "int": {
      const nulls = r.raw(nullBitmapByteLength(length));
      return { type, length, nulls, values: new BigInt64Array(r.raw(length * 8).buffer as ArrayBuffer) };
    }
    case "real": {
      const nulls = r.raw(nullBitmapByteLength(length));
      return { type, length, nulls, values: new Float64Array(r.raw(length * 8).buffer as ArrayBuffer) };
    }
    case "text": {
      const values = list(() => r.nullable());
      return { type, length, values: values.map((b) => b && fromUtf8.decode(b)) };
    }
    case "blob":
      return { type, length, values: list(() => r.nullable()) };
    case "mixed":
      return { type, length, values: list(() => readCell(r)) };
    default:
      throw Error("unknown column kind in exchange batch");
  }
}

/** Batch を無損失に符号化する。selection で間引かれた行は詰めてから書く。 */
export function encodeColumnarBatch(batch: Batch): Uint8Array {
  const { rowCount, columns } = compact(batch);
  const w = new BinaryWriter();
  w.u32(BATCH_MAGIC);
  w.u32(rowCount);
  w.u32(columns.length);
  for (const col of columns) {
    if (col.length !== rowCount) throw Error("batch column length does not match its row count");
    writeColumn(w, col);
  }
  return w.finish();
}
export function decodeColumnarBatch(bytes: Uint8Array): Batch {
  const r = new BinaryReader(bytes, BATCH_MAGIC);
  const rowCount = r.u32();
  const columns = r.list(() => readColumn(r, rowCount));
  r.end();
  return { rowCount, columns };
}

// ---- Exchange のオブジェクト ----

/** SQL の評価の誤り。何度やり直しても同じになる。 */
export interface EvalFailure {
  readonly message: string;
  readonly code: string;
}
/** e が評価の誤りならその中身。競合や「古すぎる」は、やり直せば変わるので含めない。 */
export function evalFailureOf(e: unknown): EvalFailure | null {
  return e instanceof SqlError && e.code !== "SQLITE_BUSY" ? { message: e.message, code: e.code } : null;
}
export interface ExchangeObject {
  /** このオブジェクトを書いた試行。 */
  readonly from: AttemptId;
  readonly batches: readonly Batch[];
  /**
   * batches の次の行で起きた評価の誤り。Map では投げずに運び、Reduce がそこまで読んだときに初めて誤りにする。
   * 評価されない副問い合わせや LIMIT の先の行の誤りは、1 つずつ読む場合と同じく、利用者に見えない。
   */
  readonly failure?: EvalFailure;
}
export function encodeExchange({ from, batches, failure }: ExchangeObject): Uint8Array {
  const qidBytes = utf8.encode(from.queryId);
  const aidBytes = utf8.encode(from.attemptId);
  const encodedBatches = batches.map((b) => encodeColumnarBatch(b));
  const failCodeBytes = failure ? utf8.encode(failure.code) : null;
  const failMsgBytes = failure ? utf8.encode(failure.message) : null;
  // 構造化複製 RPC は基底 ArrayBuffer 全体を転送するため、実寸を事前計算して余剰容量ゼロで確保する (P2-2)。
  let total =
    4 + // magic
    4 + qidBytes.byteLength +
    4 + // stageId
    4 + // taskId
    4 + aidBytes.byteLength +
    4; // batches.length
  for (const b of encodedBatches) total += 4 + b.byteLength;
  total += 4 + (failCodeBytes ? failCodeBytes.byteLength : 0);
  if (failMsgBytes) total += 4 + failMsgBytes.byteLength;

  const w = new BinaryWriter(total);
  w.u32(OBJECT_MAGIC);
  w.bytes(qidBytes);
  w.u32(from.stageId);
  w.u32(from.taskId);
  w.bytes(aidBytes);
  w.u32(encodedBatches.length);
  for (const b of encodedBatches) w.bytes(b);
  w.bytes(failCodeBytes);
  if (failMsgBytes) w.bytes(failMsgBytes);
  return w.finish();
}
export function decodeExchange(bytes: Uint8Array): ExchangeObject {
  const r = new BinaryReader(bytes, OBJECT_MAGIC);
  const from = { queryId: r.text(), stageId: r.u32(), taskId: r.u32(), attemptId: r.text() };
  const batches = r.list(() => decodeColumnarBatch(r.bytes()));
  const code = r.nullable();
  const failure = code && { code: fromUtf8.decode(code), message: r.text() };
  r.end();
  return { from, batches, ...(failure ? { failure } : {}) };
}

export async function putExchange(r2: R2BucketBackend, key: string, object: ExchangeObject) {
  const bytes = encodeExchange(object);
  await deliver(() => r2.put(key, bytes));
}
/** 勝者の出力を読む。名乗りが勝者と違えば、値が合っていても使わない。 */
export async function readExchange(
  r2: R2BucketBackend,
  { key, ...winner }: AttemptId & { key: string },
  faults: MppFaults = {},
): Promise<ExchangeObject> {
  const object = decodeExchange(await readR2Object(r2, key));
  const same = (["queryId", "stageId", "taskId", "attemptId"] as const).every((k) => object.from[k] === winner[k]);
  if (!same && !faults.unscopedExchangePath) throw Error("exchange object was written by another attempt: " + key);
  return object;
}
