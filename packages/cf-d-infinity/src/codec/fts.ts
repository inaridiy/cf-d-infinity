// SQLite 3.51.3 互換 FTS5 トークナイザ・`f/` 転置索引符号化・クエリ構文解析・BM25 スコアラ (Q10)。
//
// 設計原則 (規則 1):
// - 語はトークナイザ (fts-tokenizer.ts) の返すバイト列のまま扱う。
// - `f/` キー空間は `[KEYSPACE_START, KEYSPACE_END)` に収まり Region Split に完全透過。
//   - `0x01` (posting): `f | tableId(4B) | 0x01 | encText(term) | encInt(rowid)` -> LEB128 位置配列
//   - `0x02` (doclen):  `f | tableId(4B) | 0x02 | encInt(rowid)` -> LEB128 総トークン数 (0 長は欠損)
//   - `0x03` (stats):   `f | tableId(4B) | 0x03 | stripe(1B)` -> BigInt64 BE (docCount, totalTokens)
//   - `0x04` (terms):   `f | tableId(4B) | 0x04 | encInt(rowid)` -> 行の語の一覧 (contentless_delete=1 の表だけ)
// - 列の値を持たない表 (`content=`) では、doclen が索引にある行の一覧を兼ねるので、0 長でも書く。
// - ストライプは `slot16Of(sqlInt(rowid), "BINARY") & 15` を使い、Worker 間の連番 rowid 衝突を避ける。

import type { FtsTableSpec, KeySpan, TableSchema, TxnHandle, WriteOp } from "../contracts/phase1";
import { ResourceLimitError, SqlError } from "../errors";
import { asciiFold, formatSqliteReal, sqlInt, type SqlValue } from "../value";
import { ftsTokenizerOf } from "./fts-tokenizer";
import {
  FTS_KEY_HEADER_LEN,
  bytesEqual,
  bytesToHex,
  concatBytes,
  decodeKeyValue,
  encodeFtsHeader,
  encodeFtsTermBytes,
  encodeKeyValue,
  prefixSpan,
  slot16Of,
} from "./key";

export const FTS_SUBKIND_POSTING = 0x01;
export const FTS_SUBKIND_DOCLEN = 0x02;
export const FTS_SUBKIND_STATS = 0x03;
export const FTS_SUBKIND_TERMS = 0x04;
export const FTS_STATS_STRIPES = 16;

// 資源上限 (規則 4 例外、`docs/overview.md` に明記)。
// 最悪の全面置換 UPDATE でも旧 dels + 新 puts が ~1 MiB となり MAX_SQLITE_VALUE_BYTES (2.2 MB) に収まる。
export const MAX_FTS_DISTINCT_TERMS_PER_ROW = 8_192;
export const MAX_FTS_TOTAL_TOKENS_PER_ROW = 65_536;
export const MAX_FTS_TERM_BYTES = 1_024;
export const MAX_FTS_OPS_BYTES_PER_ROW = 524_288;
export const MAX_FTS_QUERY_TERMS = 64;

const BM25_K1 = 1.2;
const BM25_B = 0.75;
const BM25_IDF_FLOOR = 1e-6;

const utf8Encoder = new TextEncoder();
const utf8Decoder = new TextDecoder("utf-8", { fatal: false, ignoreBOM: true });

// ---- 1. LEB128 符号化 & キー/値コーデック ----

function pushVaruint(out: number[], n: number): void {
  let v = n >>> 0;
  while (v >= 0x80) {
    out.push((v & 0x7f) | 0x80);
    v >>>= 7;
  }
  out.push(v);
}

function readVaruint(bytes: Uint8Array, offset: number): { value: number; nextOffset: number } {
  let result = 0;
  let shift = 0;
  let pos = offset;
  while (pos < bytes.length) {
    const b = bytes[pos++]!;
    result |= (b & 0x7f) << shift;
    if ((b & 0x80) === 0) return { value: result >>> 0, nextOffset: pos };
    shift += 7;
    if (shift > 35) break;
  }
  throw new Error("corrupted FTS5 varint");
}

export interface FtsColumnPositions {
  readonly colIdx: number;
  readonly positions: readonly number[];
}

export function encodeFtsPostingValue(cols: readonly FtsColumnPositions[]): Uint8Array {
  const out: number[] = [];
  pushVaruint(out, cols.length);
  for (const col of cols) {
    pushVaruint(out, col.colIdx);
    pushVaruint(out, col.positions.length);
    let prev = 0;
    for (const pos of col.positions) {
      pushVaruint(out, pos - prev);
      prev = pos;
    }
  }
  return Uint8Array.from(out);
}

export function decodeFtsPostingValue(bytes: Uint8Array): FtsColumnPositions[] {
  let pos = 0;
  const header = readVaruint(bytes, pos);
  pos = header.nextOffset;
  const cols: FtsColumnPositions[] = new Array(header.value);
  for (let i = 0; i < header.value; i++) {
    const c = readVaruint(bytes, pos);
    pos = c.nextOffset;
    const cnt = readVaruint(bytes, pos);
    pos = cnt.nextOffset;
    const positions: number[] = new Array(cnt.value);
    let cur = 0;
    for (let j = 0; j < cnt.value; j++) {
      const d = readVaruint(bytes, pos);
      pos = d.nextOffset;
      cur += d.value;
      positions[j] = cur;
    }
    cols[i] = { colIdx: c.value, positions };
  }
  return cols;
}

export function encodeFtsDoclenValue(totalTokens: number): Uint8Array {
  const out: number[] = [];
  pushVaruint(out, totalTokens);
  return Uint8Array.from(out);
}

export function decodeFtsDoclenValue(bytes: Uint8Array): number {
  return readVaruint(bytes, 0).value;
}

export function encodeFtsStatsValue(docCount: bigint, totalTokens: bigint): Uint8Array {
  const out = new Uint8Array(16);
  const dv = new DataView(out.buffer);
  dv.setBigInt64(0, docCount, false);
  dv.setBigInt64(8, totalTokens, false);
  return out;
}

export function decodeFtsStatsValue(bytes: Uint8Array): { docCount: bigint; totalTokens: bigint } {
  if (bytes.length !== 16) throw new Error(`corrupted FTS5 stats value length: ${bytes.length}`);
  const dv = new DataView(bytes.buffer, bytes.byteOffset, 16);
  return { docCount: dv.getBigInt64(0, false), totalTokens: dv.getBigInt64(8, false) };
}

export function ftsStripeOf(rowid: bigint): number {
  return slot16Of(sqlInt(rowid), "BINARY") & (FTS_STATS_STRIPES - 1);
}

export function encodeFtsPostingKey(tableId: number, termUtf8: Uint8Array, rowid: bigint): Uint8Array {
  return concatBytes([
    encodeFtsHeader(tableId, FTS_SUBKIND_POSTING),
    encodeFtsTermBytes(termUtf8, true),
    encodeKeyValue(sqlInt(rowid)),
  ]);
}

export function encodeFtsPostingScanSpan(
  tableId: number,
  termUtf8: Uint8Array,
  isPrefix: boolean,
): KeySpan {
  const prefix = concatBytes([
    encodeFtsHeader(tableId, FTS_SUBKIND_POSTING),
    encodeFtsTermBytes(termUtf8, !isPrefix),
  ]);
  return prefixSpan(prefix);
}

export function decodeFtsPostingKeyRowid(key: Uint8Array): bigint {
  const termRes = decodeKeyValue(key, FTS_KEY_HEADER_LEN);
  const rowidRes = decodeKeyValue(key, termRes.nextOffset);
  if (rowidRes.value === null || rowidRes.value.tag !== "int") {
    throw new Error("corrupted FTS5 posting key rowid");
  }
  return rowidRes.value.value;
}

export function encodeFtsDoclenKey(tableId: number, rowid: bigint): Uint8Array {
  return concatBytes([encodeFtsHeader(tableId, FTS_SUBKIND_DOCLEN), encodeKeyValue(sqlInt(rowid))]);
}

/** 索引にある行の一覧として走査する、doclen の全区間。キーは rowid の昇順。 */
export function encodeFtsDoclenSpan(tableId: number): KeySpan {
  return prefixSpan(encodeFtsHeader(tableId, FTS_SUBKIND_DOCLEN));
}

export function decodeFtsDoclenKeyRowid(key: Uint8Array): bigint {
  const { value } = decodeKeyValue(key, FTS_KEY_HEADER_LEN);
  if (value === null || value.tag !== "int") throw new Error("corrupted FTS5 doclen key rowid");
  return value.value;
}

/** contentless_delete=1 の表が、1 行の語の一覧を置くキー。 */
export function encodeFtsTermsKey(tableId: number, rowid: bigint): Uint8Array {
  return concatBytes([encodeFtsHeader(tableId, FTS_SUBKIND_TERMS), encodeKeyValue(sqlInt(rowid))]);
}

function encodeFtsTermsValue(terms: readonly Uint8Array[]): Uint8Array {
  return concatBytes(
    terms.flatMap((term) => {
      const len: number[] = [];
      pushVaruint(len, term.length);
      return [Uint8Array.from(len), term];
    }),
  );
}

function decodeFtsTermsValue(bytes: Uint8Array): Uint8Array[] {
  const out: Uint8Array[] = [];
  for (let pos = 0; pos < bytes.length; ) {
    const { value, nextOffset } = readVaruint(bytes, pos);
    out.push(bytes.subarray(nextOffset, nextOffset + value));
    pos = nextOffset + value;
  }
  return out;
}

export function encodeFtsStatsKey(tableId: number, stripe: number): Uint8Array {
  const out = new Uint8Array(FTS_KEY_HEADER_LEN + 1);
  out.set(encodeFtsHeader(tableId, FTS_SUBKIND_STATS), 0);
  out[FTS_KEY_HEADER_LEN] = stripe & 0xff;
  return out;
}

export function encodeFtsStatsSpan(tableId: number): KeySpan {
  return prefixSpan(encodeFtsHeader(tableId, FTS_SUBKIND_STATS));
}

// ---- 2. 行の符号化 ----

/** FTS5 が語に分ける文面 (UTF-8)。BLOB はバイト列をそのまま文面とみなす。 */
export function ftsTextOf(v: SqlValue): Uint8Array | null {
  if (v === null) return null;
  switch (v.tag) {
    case "text":
      return utf8Encoder.encode(v.value);
    case "int":
      return utf8Encoder.encode(v.value.toString());
    case "real":
      return utf8Encoder.encode(formatSqliteReal(v.value));
    case "blob":
      return v.value;
  }
}

/** MATCH の右辺の値を、問い合わせの文面にする。NULL は空の問い合わせと同じ誤りになる。 */
export function ftsQueryTextOf(v: SqlValue): string {
  const bytes = ftsTextOf(v);
  return bytes ? utf8Decoder.decode(bytes) : "";
}

interface EncodedRowFts {
  readonly rowid: bigint;
  readonly totalTokens: number;
  /** key = hex(termUtf8) */
  readonly postings: Map<string, { readonly termUtf8: Uint8Array; readonly key: Uint8Array; readonly value: Uint8Array }>;
  readonly doclenKey: Uint8Array;
  readonly doclenValue: Uint8Array | null;
}

function rowidOfFtsSlots(slots: readonly SqlValue[]): bigint {
  const v = slots[0];
  if (v === null || v === undefined || v.tag !== "int") {
    throw new Error("FTS5 row missing integer rowid at slot 0");
  }
  return v.value;
}

function encodeFtsRow(table: TableSchema, slots: readonly SqlValue[], enforceLimits: boolean): EncodedRowFts {
  const fts = table.fts!;
  const tokenizer = ftsTokenizerOf(fts);
  const rowid = rowidOfFtsSlots(slots);
  const byTerm = new Map<string, { termUtf8: Uint8Array; cols: Map<number, number[]> }>();
  let totalTokens = 0;

  for (let colIdx = 0; colIdx < table.columns.length; colIdx++) {
    if (!fts.indexedColumns[colIdx]) continue;
    const col = table.columns[colIdx]!;
    const text = ftsTextOf(slots[col.slotIndex] ?? null);
    if (text === null) continue;
    let pos = 0;
    tokenizer.tokenize(text, (utf8) => {
      totalTokens++;
      if (enforceLimits && totalTokens > MAX_FTS_TOTAL_TOKENS_PER_ROW) {
        throw new ResourceLimitError(
          `FTS5 row token count exceeded limit (${MAX_FTS_TOTAL_TOKENS_PER_ROW})`,
        );
      }
      if (enforceLimits && utf8.length > MAX_FTS_TERM_BYTES) {
        throw new ResourceLimitError(`FTS5 term byte length exceeded limit (${MAX_FTS_TERM_BYTES})`);
      }
      const hex = bytesToHex(utf8);
      let entry = byTerm.get(hex);
      if (!entry) {
        if (enforceLimits && byTerm.size >= MAX_FTS_DISTINCT_TERMS_PER_ROW) {
          throw new ResourceLimitError(
            `FTS5 row distinct term count exceeded limit (${MAX_FTS_DISTINCT_TERMS_PER_ROW})`,
          );
        }
        entry = { termUtf8: utf8, cols: new Map() };
        byTerm.set(hex, entry);
      }
      let positions = entry.cols.get(colIdx);
      if (!positions) {
        positions = [];
        entry.cols.set(colIdx, positions);
      }
      positions.push(pos++);
    });
  }

  const postings = new Map<string, { termUtf8: Uint8Array; key: Uint8Array; value: Uint8Array }>();
  let opsBytes = 0;
  for (const [hex, entry] of byTerm) {
    const colList: FtsColumnPositions[] = [];
    for (const [colIdx, positions] of entry.cols) {
      colList.push({ colIdx, positions });
    }
    colList.sort((a, b) => a.colIdx - b.colIdx);
    const key = encodeFtsPostingKey(table.tableId, entry.termUtf8, rowid);
    const value = encodeFtsPostingValue(colList);
    opsBytes += key.length + value.length;
    postings.set(hex, { termUtf8: entry.termUtf8, key, value });
  }

  const doclenKey = encodeFtsDoclenKey(table.tableId, rowid);
  const doclenValue = totalTokens > 0 || fts.content ? encodeFtsDoclenValue(totalTokens) : null;
  if (doclenValue) opsBytes += doclenKey.length + doclenValue.length;
  // contentless_delete の表は、語の一覧も書く。
  if (fts.contentlessDelete) for (const { termUtf8 } of byTerm.values()) opsBytes += termUtf8.length + 2;
  // 統計ストライプ 1 本分 (キー 7B + 値 16B) も見込む。
  opsBytes += FTS_KEY_HEADER_LEN + 1 + 16;
  if (enforceLimits && opsBytes > MAX_FTS_OPS_BYTES_PER_ROW) {
    throw new ResourceLimitError(
      `FTS5 row index write size exceeded limit (${opsBytes} > ${MAX_FTS_OPS_BYTES_PER_ROW} bytes)`,
    );
  }

  return { rowid, totalTokens, postings, doclenKey, doclenValue };
}

async function applyStripeDelta(
  txn: TxnHandle,
  table: TableSchema,
  stripe: number,
  deltaDocs: bigint,
  deltaTokens: bigint,
  ops: WriteOp[],
): Promise<void> {
  if (deltaDocs === 0n && deltaTokens === 0n) return;
  const { tableId } = table;
  const key = encodeFtsStatsKey(tableId, stripe);
  // ReadSpan 登録 + RYOW のため必ず getPoint を通して更新する (Q10)。
  const raw = await txn.getPoint(key);
  const cur = raw ? decodeFtsStatsValue(raw) : { docCount: 0n, totalTokens: 0n };
  const nextDocs = cur.docCount + deltaDocs;
  const nextTokens = cur.totalTokens + deltaTokens;
  if (nextDocs < 0n || nextTokens < 0n) {
    if (!table.fts!.content) throw new Error(`FTS5 stats underflow on table ${tableId} stripe ${stripe}`);
    // 元の値は書く側が渡すので、索引に無い文書を消す文が書ける。SQLite は表全体の合計が負になるときだけ断る。
    let docs = deltaDocs;
    let tokens = deltaTokens;
    for await (const entry of txn.scanKv(encodeFtsStatsSpan(tableId))) {
      const st = decodeFtsStatsValue(entry.value);
      docs += st.docCount;
      tokens += st.totalTokens;
    }
    if (docs < 0n || tokens < 0n) throw ftsCorrupt();
  }
  if (nextDocs === 0n && nextTokens === 0n) {
    ops.push({ kind: "delete", key });
  } else {
    ops.push({ kind: "put", key, value: encodeFtsStatsValue(nextDocs, nextTokens) });
  }
}

export async function buildFtsInsertOps(
  txn: TxnHandle,
  table: TableSchema,
  newSlots: readonly SqlValue[],
): Promise<WriteOp[]> {
  const enc = encodeFtsRow(table, newSlots, true);
  const ops: WriteOp[] = [];
  for (const p of enc.postings.values()) {
    ops.push({ kind: "put", key: p.key, value: p.value });
  }
  if (enc.doclenValue) {
    ops.push({ kind: "put", key: enc.doclenKey, value: enc.doclenValue });
  }
  if (table.fts!.contentlessDelete) {
    // 同じ rowid をもう一度入れる文も SQLite は受け取り、両方の語で引けるようになる。後で全部消せるように合わせて覚える。
    const key = encodeFtsTermsKey(table.tableId, enc.rowid);
    const before = await txn.getPoint(key);
    const kept = before ? decodeFtsTermsValue(before).filter((t) => !enc.postings.has(bytesToHex(t))) : [];
    ops.push({ kind: "put", key, value: encodeFtsTermsValue([...kept, ...[...enc.postings.values()].map((p) => p.termUtf8)]) });
  }
  await applyStripeDelta(txn, table, ftsStripeOf(enc.rowid), 1n, BigInt(enc.totalTokens), ops);
  return ops;
}

/** 壊れた索引を見つけたときの SQLite の誤り (SQLITE_CORRUPT)。 */
export function ftsCorrupt(): SqlError {
  return new SqlError("database disk image is malformed");
}

/** 新しい空の表に入れる 1 行の索引。統計は呼び出し側がまとめて書く。 */
export function encodeFtsRebuildRow(
  table: TableSchema,
  slots: readonly SqlValue[],
): { readonly ops: WriteOp[]; readonly totalTokens: number; readonly stripe: number } {
  const enc = encodeFtsRow(table, slots, true);
  const ops: WriteOp[] = [...enc.postings.values()].map((p) => ({ kind: "put", key: p.key, value: p.value }));
  // 列の値を持つ表は、語の無い行の長さを書かない。
  if (enc.doclenValue) ops.push({ kind: "put", key: enc.doclenKey, value: enc.doclenValue });
  return { ops, totalTokens: enc.totalTokens, stripe: ftsStripeOf(enc.rowid) };
}

/**
 * contentless_delete=1 の表の 1 行を、覚えておいた語の一覧で索引から消す。行が無ければ何もしない。
 * 統計は減らさない (SQLite も、この消し方では文書数と語数の合計を減らさない)。
 */
export async function buildFtsContentlessDeleteOps(txn: TxnHandle, table: TableSchema, rowid: bigint): Promise<WriteOp[]> {
  const key = encodeFtsTermsKey(table.tableId, rowid);
  const terms = await txn.getPoint(key);
  if (terms === null) return [];
  return [
    ...decodeFtsTermsValue(terms).map((t): WriteOp => ({ kind: "delete", key: encodeFtsPostingKey(table.tableId, t, rowid) })),
    { kind: "delete", key },
    { kind: "delete", key: encodeFtsDoclenKey(table.tableId, rowid) },
  ];
}

export async function buildFtsDeleteOps(
  txn: TxnHandle,
  table: TableSchema,
  oldSlots: readonly SqlValue[],
): Promise<WriteOp[]> {
  const enc = encodeFtsRow(table, oldSlots, false);
  const ops: WriteOp[] = [];
  for (const p of enc.postings.values()) {
    ops.push({ kind: "delete", key: p.key });
  }
  if (enc.doclenValue) {
    ops.push({ kind: "delete", key: enc.doclenKey });
  }
  await applyStripeDelta(txn, table, ftsStripeOf(enc.rowid), -1n, -BigInt(enc.totalTokens), ops);
  return ops;
}

export async function buildFtsUpdateOps(
  txn: TxnHandle,
  table: TableSchema,
  oldSlots: readonly SqlValue[],
  newSlots: readonly SqlValue[],
): Promise<WriteOp[]> {
  const oldEnc = encodeFtsRow(table, oldSlots, false);
  const newEnc = encodeFtsRow(table, newSlots, true);
  const ops: WriteOp[] = [];
  const sameRowid = oldEnc.rowid === newEnc.rowid;

  for (const [hex, oldP] of oldEnc.postings) {
    if (!sameRowid) {
      ops.push({ kind: "delete", key: oldP.key });
      continue;
    }
    const newP = newEnc.postings.get(hex);
    if (!newP) {
      ops.push({ kind: "delete", key: oldP.key });
    }
  }
  for (const [hex, newP] of newEnc.postings) {
    if (sameRowid) {
      const oldP = oldEnc.postings.get(hex);
      // バイト列が不変なら書き直さない (UNINDEXED 列のみの UPDATE で無用な競合を避ける)。
      if (oldP && bytesEqual(oldP.value, newP.value)) continue;
    }
    ops.push({ kind: "put", key: newP.key, value: newP.value });
  }

  if (sameRowid) {
    if (oldEnc.totalTokens !== newEnc.totalTokens) {
      if (newEnc.doclenValue) {
        ops.push({ kind: "put", key: newEnc.doclenKey, value: newEnc.doclenValue });
      } else {
        ops.push({ kind: "delete", key: oldEnc.doclenKey });
      }
    }
  } else {
    if (oldEnc.doclenValue) ops.push({ kind: "delete", key: oldEnc.doclenKey });
    if (newEnc.doclenValue) ops.push({ kind: "put", key: newEnc.doclenKey, value: newEnc.doclenValue });
  }

  const oldStripe = ftsStripeOf(oldEnc.rowid);
  const newStripe = ftsStripeOf(newEnc.rowid);
  if (oldStripe === newStripe) {
    // rowid が変わっても同一ストライプなら 1 回の正味差分に統合する。
    await applyStripeDelta(
      txn,
      table,
      oldStripe,
      0n,
      BigInt(newEnc.totalTokens - oldEnc.totalTokens),
      ops,
    );
  } else {
    const deltas: [number, bigint, bigint][] = [
      [oldStripe, -1n, -BigInt(oldEnc.totalTokens)],
      [newStripe, 1n, BigInt(newEnc.totalTokens)],
    ];
    deltas.sort((a, b) => a[0] - b[0]);
    for (const [stripe, dd, dt] of deltas) {
      await applyStripeDelta(txn, table, stripe, dd, dt, ops);
    }
  }
  return ops;
}

// ---- 3. FTS5 MATCH クエリ字句解析 & 構文解析 ----

export interface FtsQueryTokenSpec {
  readonly termUtf8: Uint8Array;
  readonly scanKey: string;
  readonly prefix: boolean;
}

export interface FtsPhraseNode {
  readonly kind: "phrase";
  readonly tokens: readonly FtsQueryTokenSpec[];
  readonly initial: boolean;
  readonly colMask: readonly boolean[];
}

export type FtsQueryNode =
  | { readonly kind: "empty" }
  | FtsPhraseNode
  | { readonly kind: "near"; readonly phrases: readonly FtsPhraseNode[]; readonly maxDist: number; readonly colMask: readonly boolean[] }
  | { readonly kind: "and"; readonly left: FtsQueryNode; readonly right: FtsQueryNode }
  | { readonly kind: "or"; readonly left: FtsQueryNode; readonly right: FtsQueryNode }
  | { readonly kind: "not"; readonly left: FtsQueryNode; readonly right: FtsQueryNode };

type FtsLexKind =
  | "str"
  | "quoted"
  | "AND"
  | "OR"
  | "NOT"
  | "NEAR"
  | "("
  | ")"
  | ":"
  | "{"
  | "}"
  | ","
  | "+"
  | "^"
  | "*"
  | "-"
  | "eof";

interface FtsLexToken {
  readonly kind: FtsLexKind;
  readonly text: string;
}

function syntaxErr(near: string): SqlError {
  return new SqlError(`fts5: syntax error near "${near}"`);
}

function isFtsBareChar(cp: number): boolean {
  return (
    (cp >= 0x30 && cp <= 0x39) ||
    (cp >= 0x41 && cp <= 0x5a) ||
    (cp >= 0x61 && cp <= 0x7a) ||
    cp === 0x5f ||
    cp === 0x1a ||
    cp >= 0x80
  );
}

function isFtsSpace(cp: number): boolean {
  return cp === 0x20 || cp === 0x09 || cp === 0x0a || cp === 0x0d;
}

function lexFtsQuery(query: string): FtsLexToken[] {
  // SQLite は問い合わせを C の文字列として読むので、NUL から後ろは無い。
  const src = query.split("\0")[0]!;
  const out: FtsLexToken[] = [];
  let i = 0;
  while (i < src.length) {
    const cp = src.codePointAt(i)!;
    if (isFtsSpace(cp)) {
      i++;
      continue;
    }
    const ch = String.fromCodePoint(cp);
    if (
      ch === "(" ||
      ch === ")" ||
      ch === ":" ||
      ch === "{" ||
      ch === "}" ||
      ch === "," ||
      ch === "+" ||
      ch === "^" ||
      ch === "*" ||
      ch === "-"
    ) {
      out.push({ kind: ch, text: ch });
      i++;
      continue;
    }
    if (ch === '"') {
      i++;
      let val = "";
      let closed = false;
      while (i < src.length) {
        const c = src[i++]!;
        if (c === '"') {
          if (src[i] === '"') {
            val += '"';
            i++;
          } else {
            closed = true;
            break;
          }
        } else {
          val += c;
        }
      }
      if (!closed) throw syntaxErr("");
      out.push({ kind: "quoted", text: val });
      continue;
    }
    if (isFtsBareChar(cp)) {
      const start = i;
      while (i < src.length) {
        const c = src.codePointAt(i)!;
        if (!isFtsBareChar(c)) break;
        i += c > 0xffff ? 2 : 1;
      }
      const text = src.slice(start, i);
      // NEAR は、括弧が続くときだけ演算子になる。
      if (text === "AND" || text === "OR" || text === "NOT" || (text === "NEAR" && /^[ \t\n\r]*\(/.test(src.slice(i)))) {
        out.push({ kind: text, text });
      } else {
        out.push({ kind: "str", text });
      }
      continue;
    }
    throw syntaxErr(ch);
  }
  out.push({ kind: "eof", text: "" });
  return out;
}

function isStringish(t: FtsLexToken): boolean {
  return t.kind === "str" || t.kind === "quoted";
}

function canStartCnearset(t: FtsLexToken): boolean {
  return isStringish(t) || t.kind === "-" || t.kind === "{" || t.kind === "NEAR" || t.kind === "^";
}

function makeTokenSpec(termUtf8: Uint8Array, prefix: boolean): FtsQueryTokenSpec {
  return { termUtf8, scanKey: `${prefix ? "p" : "e"}:${bytesToHex(termUtf8)}`, prefix };
}

/**
 * SQLite 3.51.3 `fts5parse.y` 準拠の優先順位 (`col_filter > 暗黙隣接 > NOT > AND > OR`) で
 * FTS5 クエリを解析する。
 */
export function parseFtsQuery(
  queryText: string,
  table: TableSchema,
  columnIndex: number | null,
): FtsQueryNode {
  const fts = table.fts!;
  const colCount = table.columns.length;
  const colByFolded = new Map<string, number>();
  for (let i = 0; i < colCount; i++) {
    colByFolded.set(asciiFold(table.columns[i]!.name), i);
  }
  const rootMask = new Array<boolean>(colCount).fill(columnIndex === null);
  if (columnIndex !== null) rootMask[columnIndex] = true;

  const tokens = lexFtsQuery(queryText);
  if (tokens.length === 1) throw syntaxErr("");
  let pos = 0;
  const peek = (offset = 0): FtsLexToken => tokens[Math.min(pos + offset, tokens.length - 1)]!;
  const next = (): FtsLexToken => {
    const t = peek();
    if (pos < tokens.length - 1) pos++;
    return t;
  };
  const expect = (kind: FtsLexKind): FtsLexToken => {
    const t = peek();
    if (t.kind !== kind) throw syntaxErr(t.kind === "eof" ? "" : t.text);
    return next();
  };

  function parseOr(mask: readonly boolean[]): FtsQueryNode {
    let left = parseAnd(mask);
    while (peek().kind === "OR") {
      next();
      const right = parseAnd(mask);
      left = { kind: "or", left, right };
    }
    return left;
  }

  function parseAnd(mask: readonly boolean[]): FtsQueryNode {
    let left = parseNot(mask);
    while (peek().kind === "AND") {
      next();
      const right = parseNot(mask);
      left = { kind: "and", left, right };
    }
    return left;
  }

  function parseNot(mask: readonly boolean[]): FtsQueryNode {
    let left = parseImplicitOrGroup(mask);
    while (peek().kind === "NOT") {
      next();
      const right = parseImplicitOrGroup(mask);
      left = { kind: "not", left, right };
    }
    return left;
  }

  function parseImplicitOrGroup(mask: readonly boolean[]): FtsQueryNode {
    if (peek().kind === "(") {
      next();
      const inner = parseOr(mask);
      expect(")");
      return inner;
    }
    const items: FtsQueryNode[] = [];
    const first = parseCnearset(mask);
    if (first.isParenGroup) return first.node;
    items.push(first.node);
    // 括弧で囲んだ式は暗黙隣接の要素になれない (`(a OR b) c`・`a (b OR c)` は構文エラー)。
    while (canStartCnearset(peek())) {
      const item = parseCnearset(mask);
      if (item.isParenGroup) throw syntaxErr("(");
      items.push(item.node);
    }
    const nonEmpty = items.filter((n) => n.kind !== "empty");
    if (nonEmpty.length === 0) return { kind: "empty" };
    let acc = nonEmpty[0]!;
    for (let i = 1; i < nonEmpty.length; i++) {
      acc = { kind: "and", left: acc, right: nonEmpty[i]! };
    }
    return acc;
  }

  function resolveColIndex(name: string): number {
    const idx = colByFolded.get(asciiFold(name));
    if (idx === undefined) throw new SqlError(`no such column: ${name}`);
    return idx;
  }

  function parseCnearset(mask: readonly boolean[]): { node: FtsQueryNode; isParenGroup: boolean } {
    const t0 = peek();
    const t1 = peek(1);
    const hasColFilter =
      t0.kind === "-" || t0.kind === "{" || (isStringish(t0) && t1.kind === ":");
    if (hasColFilter) {
      let negated = false;
      if (peek().kind === "-") {
        next();
        negated = true;
      }
      const listed = new Set<number>();
      if (peek().kind === "{") {
        next();
        if (peek().kind === "}") throw syntaxErr("}");
        while (isStringish(peek())) {
          listed.add(resolveColIndex(next().text));
        }
        expect("}");
      } else if (isStringish(peek())) {
        listed.add(resolveColIndex(next().text));
      } else {
        const bad = peek();
        throw syntaxErr(bad.kind === "eof" ? "" : bad.text);
      }
      expect(":");
      const subMask = mask.map((allowed, i) => allowed && (negated ? !listed.has(i) : listed.has(i)));
      if (peek().kind === "(") {
        next();
        const inner = parseOr(subMask);
        expect(")");
        return { node: inner, isParenGroup: true };
      }
      return { node: parseNearset(subMask), isParenGroup: false };
    }
    return { node: parseNearset(mask), isParenGroup: false };
  }

  function parseNearset(mask: readonly boolean[]): FtsQueryNode {
    if (peek().kind === "NEAR" && peek(1).kind === "(") {
      next();
      next();
      const phrases: FtsPhraseNode[] = [];
      if (!isStringish(peek())) throw syntaxErr(peek().text);
      while (peek().kind !== "," && peek().kind !== ")" && peek().kind !== "eof") {
        const p = parsePhrase(mask, false);
        if (p.kind === "phrase") phrases.push(p);
      }
      let maxDist = 10;
      if (peek().kind === ",") {
        next();
        const numTok = peek();
        if (numTok.kind !== "str") {
          throw syntaxErr(numTok.kind === "eof" ? "" : numTok.text);
        }
        next();
        if (!/^\d+$/.test(numTok.text)) {
          throw new SqlError(`expected integer, got "${numTok.text}"`);
        }
        maxDist = Number.parseInt(numTok.text, 10);
      }
      expect(")");
      if (phrases.length === 0) return { kind: "empty" };
      if (phrases.length === 1) return phrases[0]!;
      return { kind: "near", phrases, maxDist, colMask: mask };
    }
    let initial = false;
    if (peek().kind === "^") {
      next();
      initial = true;
    }
    return parsePhrase(mask, initial);
  }

  function parsePhrase(mask: readonly boolean[], initial: boolean): FtsPhraseNode | { kind: "empty" } {
    const specs: FtsQueryTokenSpec[] = [];
    const appendAtom = (): void => {
      const t = peek();
      if (!isStringish(t)) throw syntaxErr(t.kind === "eof" ? "" : t.text);
      next();
      let hasStar = false;
      if (peek().kind === "*") {
        next();
        hasStar = true;
      }
      ftsTokenizerOf(fts).tokenize(utf8Encoder.encode(t.text), (term) => specs.push(makeTokenSpec(term, false)));
      // 足した文字列に語が無くても、`*` の有無は句の最後の語に付く (`one* + ""` は前方一致ではない)。
      const last = specs.pop();
      if (last) specs.push(makeTokenSpec(last.termUtf8, hasStar));
    };
    appendAtom();
    while (peek().kind === "+") {
      next();
      appendAtom();
    }
    if (specs.length === 0) return { kind: "empty" };
    return { kind: "phrase", tokens: specs, initial, colMask: mask };
  }

  const root = parseOr(rootMask);
  if (peek().kind !== "eof") {
    throw syntaxErr(peek().text);
  }
  return root;
}

// ---- 4. 評価 & BM25 スコアラ ----

/** scanKey -> (rowid -> (colIdx -> sorted positions[])) */
export type FtsPostingCache = Map<string, Map<bigint, Map<number, number[]>>>;

interface PhraseOccurrences {
  readonly df: number;
  readonly len: number;
  /** rowid -> (colIdx -> sorted start positions[]) */
  readonly byDoc: Map<bigint, Map<number, number[]>>;
}

export function collectQueryScanSpecs(nodes: readonly FtsQueryNode[]): FtsQueryTokenSpec[] {
  const byKey = new Map<string, FtsQueryTokenSpec>();
  const visit = (n: FtsQueryNode): void => {
    switch (n.kind) {
      case "empty":
        return;
      case "phrase":
        for (const t of n.tokens) {
          if (!byKey.has(t.scanKey)) {
            if (byKey.size >= MAX_FTS_QUERY_TERMS) {
              throw new ResourceLimitError(
                `FTS5 query term count exceeded limit (${MAX_FTS_QUERY_TERMS})`,
              );
            }
            byKey.set(t.scanKey, t);
          }
        }
        return;
      case "near":
        for (const p of n.phrases) visit(p);
        return;
      case "and":
      case "or":
      case "not":
        visit(n.left);
        visit(n.right);
        return;
    }
  };
  for (const n of nodes) visit(n);
  return [...byKey.values()];
}

function hasNumberSorted(arr: readonly number[], target: number): boolean {
  let lo = 0;
  let hi = arr.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    const v = arr[mid]!;
    if (v === target) return true;
    if (v < target) lo = mid + 1;
    else hi = mid - 1;
  }
  return false;
}

function evalPhrase(phrase: FtsPhraseNode, cache: FtsPostingCache): PhraseOccurrences {
  const byDoc = new Map<bigint, Map<number, number[]>>();
  const len = phrase.tokens.length;
  if (len === 0 || !phrase.colMask.some(Boolean)) {
    return { df: 0, len, byDoc };
  }
  const maps = phrase.tokens.map((t) => cache.get(t.scanKey));
  if (maps.some((m) => !m || m.size === 0)) {
    return { df: 0, len, byDoc };
  }
  const firstMap = maps[0]!;
  for (const [rowid, firstCols] of firstMap) {
    let docHits: Map<number, number[]> | null = null;
    for (const [colIdx, p0s] of firstCols) {
      if (!phrase.colMask[colIdx]) continue;
      let restCols: readonly (readonly number[])[] | null = null;
      if (len > 1) {
        const arr: (readonly number[])[] = [];
        let ok = true;
        for (let k = 1; k < len; k++) {
          const pk = maps[k]!.get(rowid)?.get(colIdx);
          if (!pk || pk.length === 0) {
            ok = false;
            break;
          }
          arr.push(pk);
        }
        if (!ok) continue;
        restCols = arr;
      }
      const starts: number[] = [];
      for (const p0 of p0s) {
        if (phrase.initial && p0 !== 0) break;
        let ok = true;
        if (restCols) {
          for (let k = 0; k < restCols.length; k++) {
            if (!hasNumberSorted(restCols[k]!, p0 + k + 1)) {
              ok = false;
              break;
            }
          }
        }
        if (ok) starts.push(p0);
      }
      if (starts.length > 0) {
        if (!docHits) docHits = new Map();
        docHits.set(colIdx, starts);
      }
    }
    if (docHits) byDoc.set(rowid, docHits);
  }
  return { df: byDoc.size, len, byDoc };
}

/**
 * 同一列内で `max(start_i) - min(end_excl_i) <= maxDist` を満たす組が存在するか判定する。
 * `countOnly = false` のときは各フレーズごとに少なくとも 1 つの有効な組に参加する出現位置集合を返す
 * (SQLite `fts5NearTrimmer` と同じく、NEAR に参加した出現だけを `bm25()` の `tf` に数える)。
 */
function evalNearInColumn(
  lists: readonly { readonly starts: readonly number[]; readonly len: number }[],
  maxDist: number,
  collectCounts: boolean,
): number[] | boolean {
  const k = lists.length;
  const ptr = new Array<number>(k).fill(0);
  const marks = collectCounts ? lists.map((l) => new Uint8Array(l.starts.length)) : null;
  let anyMatch = false;
  for (;;) {
    let maxStart = -Infinity;
    let minEnd = Infinity;
    let minIdx = 0;
    for (let i = 0; i < k; i++) {
      const item = lists[i]!;
      const p = ptr[i]!;
      if (p >= item.starts.length) {
        if (!collectCounts) return anyMatch;
        if (!anyMatch) return false;
        return marks!.map((m) => {
          let cnt = 0;
          for (let q = 0; q < m.length; q++) cnt += m[q]!;
          return cnt;
        });
      }
      const s = item.starts[p]!;
      const e = s + item.len;
      if (s > maxStart) maxStart = s;
      if (e < minEnd || (e === minEnd && s < lists[minIdx]!.starts[ptr[minIdx]!]!)) {
        minEnd = e;
        minIdx = i;
      }
    }
    if (maxStart - minEnd <= maxDist) {
      if (!collectCounts) return true;
      anyMatch = true;
      // minEnd を最小の end_excl とする組では、各フレーズの `s_j <= minEnd + maxDist` かつ `e_j >= minEnd`
      // の全出現が有効な組に参加できる。
      for (let i = 0; i < k; i++) {
        const starts = lists[i]!.starts;
        const m = marks![i]!;
        for (let q = ptr[i]!; q < starts.length && starts[q]! <= minEnd + maxDist; q++) {
          m[q] = 1;
        }
      }
    }
    ptr[minIdx] = ptr[minIdx]! + 1;
  }
}

export interface EvaluatedFtsQuery {
  /** 一致した rowid (昇順) ごとの、一致部分木に含まれるフレーズ出現一覧 (BM25 計算用)。 */
  readonly matchedDocs: readonly bigint[];
  readonly matchedPhrasesByDoc: ReadonlyMap<bigint, readonly PhraseOccurrences[]>;
}

/**
 * 複数のトップレベル `MATCH` AST (AND 結合) を評価し、一致文書集合と
 * 各文書で実際に一致した部分木のフレーズ出現一覧 (P1-2) を返す。
 */
export function evaluateFtsQueries(
  roots: readonly FtsQueryNode[],
  cache: FtsPostingCache,
  collectScores: boolean,
): EvaluatedFtsQuery {
  const phraseOccs = new Map<FtsPhraseNode, PhraseOccurrences>();
  const candidates = new Set<bigint>();

  const prepare = (n: FtsQueryNode): void => {
    switch (n.kind) {
      case "empty":
        return;
      case "phrase": {
        const occ = evalPhrase(n, cache);
        phraseOccs.set(n, occ);
        return;
      }
      case "near":
        for (const p of n.phrases) prepare(p);
        return;
      case "and":
      case "or":
      case "not":
        prepare(n.left);
        prepare(n.right);
        return;
    }
  };
  for (const r of roots) prepare(r);

  // 候補文書は最初の root の陽性フレーズ集合から集める。
  const collectCandidates = (n: FtsQueryNode, out: Set<bigint>): void => {
    switch (n.kind) {
      case "empty":
        return;
      case "phrase":
        for (const id of phraseOccs.get(n)!.byDoc.keys()) out.add(id);
        return;
      case "near": {
        // 最少 df のフレーズを候補にする。
        let smallest: PhraseOccurrences | undefined;
        for (const p of n.phrases) {
          const occ = phraseOccs.get(p)!;
          if (!smallest || occ.byDoc.size < smallest.byDoc.size) smallest = occ;
        }
        if (smallest) for (const id of smallest.byDoc.keys()) out.add(id);
        return;
      }
      case "and": {
        const ls = new Set<bigint>();
        const rs = new Set<bigint>();
        collectCandidates(n.left, ls);
        collectCandidates(n.right, rs);
        const [small, big] = ls.size <= rs.size ? [ls, rs] : [rs, ls];
        for (const id of small) if (big.has(id)) out.add(id);
        return;
      }
      case "or":
        collectCandidates(n.left, out);
        collectCandidates(n.right, out);
        return;
      case "not":
        collectCandidates(n.left, out);
        return;
    }
  };

  if (roots.length > 0) {
    collectCandidates(roots[0]!, candidates);
    for (let i = 1; i < roots.length && candidates.size > 0; i++) {
      const nextSet = new Set<bigint>();
      collectCandidates(roots[i]!, nextSet);
      for (const id of candidates) if (!nextSet.has(id)) candidates.delete(id);
    }
  }

  const evalDoc = (
    n: FtsQueryNode,
    rowid: bigint,
    out: PhraseOccurrences[] | null,
  ): boolean => {
    switch (n.kind) {
      case "empty":
        return false;
      case "phrase": {
        const occ = phraseOccs.get(n)!;
        if (!occ.byDoc.has(rowid)) return false;
        if (out) out.push(occ);
        return true;
      }
      case "near": {
        const occs = n.phrases.map((p) => phraseOccs.get(p)!);
        if (occs.some((o) => !o.byDoc.has(rowid))) return false;
        let matched = false;
        const perPhraseCounts = out ? occs.map(() => new Map<number, number[]>()) : null;
        for (let colIdx = 0; colIdx < n.colMask.length; colIdx++) {
          if (!n.colMask[colIdx]) continue;
          const lists: { starts: readonly number[]; len: number }[] = [];
          let allInCol = true;
          for (const o of occs) {
            const starts = o.byDoc.get(rowid)?.get(colIdx);
            if (!starts || starts.length === 0) {
              allInCol = false;
              break;
            }
            lists.push({ starts, len: o.len });
          }
          if (!allInCol) continue;
          const res = evalNearInColumn(lists, n.maxDist, out !== null);
          if (res !== false) {
            matched = true;
            if (!out) break;
            const counts = res as number[];
            for (let i = 0; i < counts.length; i++) {
              const cnt = counts[i]!;
              if (cnt > 0) perPhraseCounts![i]!.set(colIdx, new Array<number>(cnt).fill(0));
            }
          }
        }
        if (matched && out) {
          for (let i = 0; i < occs.length; i++) {
            const byDoc = new Map<bigint, Map<number, number[]>>();
            byDoc.set(rowid, perPhraseCounts![i]!);
            out.push({ df: occs[i]!.df, len: occs[i]!.len, byDoc });
          }
        }
        return matched;
      }
      case "and": {
        const lBuf = out ? [] : null;
        if (!evalDoc(n.left, rowid, lBuf)) return false;
        const rBuf = out ? [] : null;
        if (!evalDoc(n.right, rowid, rBuf)) return false;
        if (out) {
          for (const p of lBuf!) out.push(p);
          for (const p of rBuf!) out.push(p);
        }
        return true;
      }
      case "or": {
        const lBuf = out ? [] : null;
        const lOk = evalDoc(n.left, rowid, lBuf);
        const rBuf = out ? [] : null;
        const rOk = evalDoc(n.right, rowid, rBuf);
        if (!lOk && !rOk) return false;
        if (out) {
          if (lOk) for (const p of lBuf!) out.push(p);
          if (rOk) for (const p of rBuf!) out.push(p);
        }
        return true;
      }
      case "not": {
        const lBuf = out ? [] : null;
        if (!evalDoc(n.left, rowid, lBuf)) return false;
        if (evalDoc(n.right, rowid, null)) return false;
        if (out) for (const p of lBuf!) out.push(p);
        return true;
      }
    }
  };

  const matchedDocs: bigint[] = [];
  const matchedPhrasesByDoc = new Map<bigint, PhraseOccurrences[]>();
  for (const rowid of candidates) {
    const scored = collectScores ? [] : null;
    let ok = true;
    for (const r of roots) {
      if (!evalDoc(r, rowid, scored)) {
        ok = false;
        break;
      }
    }
    if (ok) {
      matchedDocs.push(rowid);
      if (scored) matchedPhrasesByDoc.set(rowid, scored);
    }
  }
  matchedDocs.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  return { matchedDocs, matchedPhrasesByDoc };
}

/** SQLite 3.51.3 `fts5Bm25Function` 互換の BM25 スコア (負値、小さいほど高関連度)。 */
export function computeBm25Score(
  rowid: bigint,
  docLen: number,
  totalDocs: number,
  avgdl: number,
  phrases: readonly PhraseOccurrences[],
  weights: readonly number[],
): number {
  const denomBase = BM25_K1 * (1 - BM25_B + BM25_B * (avgdl > 0 ? docLen / avgdl : 0));
  let score = 0;
  for (const p of phrases) {
    const colMap = p.byDoc.get(rowid);
    if (!colMap) continue;
    // 重みは `w * tf` ではなく出現ごとに加算して SQLite の浮動小数丸めに寄せる (P2-3)。
    let f = 0;
    for (const [colIdx, starts] of colMap) {
      const w = colIdx < weights.length ? weights[colIdx]! : 1.0;
      for (let k = 0; k < starts.length; k++) f += w;
    }
    if (f === 0) continue;
    const idf = Math.max(BM25_IDF_FLOOR, Math.log((totalDocs - p.df + 0.5) / (p.df + 0.5)));
    score += (idf * (f * (BM25_K1 + 1))) / (f + denomBase);
  }
  return -score;
}
