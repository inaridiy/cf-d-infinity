// Region の WAL と単層 .sst の R2 形式、および seq 順フラッシュと水和 (I7、Q1 の walComplete、Q3 の hydrate/catchUp)。
//
// - wal/<regionId>/<first>-<last>.wal は、連続した seq のバッチをまとめたもの。1 つの seq の中身は Region と seq だけで決まる。
//   PUT の後、位置を記録する前に落ちると、次の書き手は同じ seq から始めて、もっと先まで載せることがある。だからオブジェクト
//   どうしの範囲は重なり得るが、重なった seq の中身は必ず同じで、欠けることはない。読む側は LIST から覆うものを選ぶ。
// - sst/<regionId>/<seq>.sst は seq までの全状態の目録。行は、目録が指すページ (sst-pages/) に分けて置く。多段 LSM は
//   持たず、常に 1 つの目録で完結する。ページを全て置いた後に目録を置くので、目録があれば全ページが揃っている。
// - 1 つのページには最新版・旧版・確定結果のどれか 1 種類だけを載せ、その種類とキーの範囲を目録に書く。読む側は、要らない
//   ページを開かずに飛ばせる。
// - ページは書き出し 1 回ごとに別の場所に置く。同じ seq の書き出しが重なっても、別の書き出しのページは混ざらず、どちらの
//   目録が残っても完結している。
// - どれも同じ内容の再 PUT が無害なので、応答喪失・協調側の再起動・並行したフラッシュを区別しなくてよい。
//
// どの .sst と WAL を残すかは Region が決める (RegionKernel.r2Retention)。書き出しは最初のページの前に Region へ名乗り、
// 目録を置いた後に登録する。名乗っていないか、猶予が切れた書き出しのページは、いつ消してもよい (gcRegionR2Objects)。
//
// 書き出しの間も Region は確定を続ける。.sst には seq より後 (through まで) の版も写っていることがあるので、読む側は
// seq の次から WAL を重ね、同じキーと時刻の版を 1 つとみなす (MvccStore.exportPage)。

import { compareBytes, prefixEnd } from "../codec/key";
import type { KeySpan } from "../contracts/phase1";
import type { HlcBytes } from "../hlc";
import type { MetaRpc } from "../meta/meta-kernel";
import type { R2Retention, RegionRpc, SnapshotCursor, SnapshotPage, SnapshotRows } from "../region/region-kernel";
import type { LatestRow, RowVersion, UndoRow, WalEntry } from "../storage/mvcc-store";
import { deliver } from "../txn/txdo";
import type { R2BucketBackend } from "./r2-backend";

/**
 * WAL のオブジェクト 1 つに載せるバッチの大きさと件数の上限。1 件だけで超えるバッチ (最大 2.2 MB) はその 1 件だけになる。
 * Region から読む RPC も、子へ再生する RPC も、オブジェクト 1 つにつき 1 回。件数は、子が 1 回の同期実行で適用する量も抑える。
 */
const WAL_SEGMENT_BYTES = 4 << 20;
const WAL_SEGMENT_ENTRIES = 4096;
const R2_PARALLELISM = 4;
/** R2 の回収 1 回 (アラーム 1 回) で消すオブジェクトの上限。1 回の実行が出せる外向き要求 (1,000) の内側に、LIST などの分を残す。 */
export const MAX_R2_DELETES_PER_TICK = 500;
/**
 * .sst の 1 ページに載せる行の大きさの上限。書き出しと水和は 1 ページずつ 1 回の RPC で運び、協調側も 1 ページしか
 * 持たない。1 行だけで超える行はその行だけのページになる (最大でもキーと値の上限 2.2 MB の 2 倍)。
 */
export const DEFAULT_SST_PAGE_BYTES = 1 << 20;

// 辞書順の LIST がそのまま seq 順になる桁数 (2^53 は 16 桁)。
const seqName = (seq: number) => String(seq).padStart(16, "0");
export const walKey = (regionId: string, first: number, last: number) =>
  `wal/${regionId}/${seqName(first)}-${seqName(last)}.wal`;
export const sstKey = (regionId: string, seq: number) => `sst/${regionId}/${seqName(seq)}.sst`;
const sstPageKey = (regionId: string, seq: number, snapshotId: string, index: number) =>
  `sst-pages/${regionId}/${seqName(seq)}/${snapshotId}/${seqName(index)}`;

// ---- バイナリ形式 ----
// 固定長は Big-Endian、可変長は u32 の長さを前置する。値の null (墓標) は長さ 0xffffffff。

const NULL_LENGTH = 0xffff_ffff;
const WAL_MAGIC = 0x4457_4c32; // "DWL2"
const SST_MAGIC = 0x4453_5433; // "DST3"
const SST_PAGE_MAGIC = 0x4453_5031; // "DSP1" (旧形式、読取互換用)
const SST_PAGE_MAGIC_V2 = 0x4453_5032; // "DSP2" (overflow_latest / overflow_undo 対応)
const SST_INDEX_MAGIC = 0x4453_4932; // "DSI2"
const utf8 = new TextEncoder();
const fromUtf8 = new TextDecoder("utf-8", { fatal: true });

/** R2 に置く形式の書き手。MPP の Exchange (src/mpp/exchange.ts) も同じ部品を使う。 */
export class BinaryWriter {
  private buf: Uint8Array;
  private view: DataView;
  private pos = 0;
  constructor(initialCapacity = 256) {
    this.buf = new Uint8Array(Math.max(16, initialCapacity));
    this.view = new DataView(this.buf.buffer);
  }
  private reserve(n: number) {
    if (this.pos + n > this.buf.length) {
      const next = new Uint8Array(Math.max(this.buf.length * 2, this.pos + n));
      next.set(this.buf.subarray(0, this.pos));
      this.buf = next;
      this.view = new DataView(this.buf.buffer);
    }
    this.pos += n;
    return this.pos - n;
  }
  u8(n: number) {
    const at = this.reserve(1);
    this.buf[at] = n;
  }
  u32(n: number) {
    const at = this.reserve(4);
    this.view.setUint32(at, n);
  }
  seq(n: number) {
    const at = this.reserve(8);
    this.view.setFloat64(at, n);
  }
  hlc(ts: HlcBytes) {
    this.raw(ts);
  }
  /** 長さを前置しない。読む側が長さを知っているときに使う。 */
  raw(b: Uint8Array) {
    const at = this.reserve(b.length);
    this.buf.set(b, at);
  }
  bytes(b: Uint8Array | null) {
    this.u32(b === null ? NULL_LENGTH : b.length);
    if (b !== null) this.raw(b);
  }
  text(s: string) {
    this.bytes(utf8.encode(s));
  }
  finish() {
    // 大容量 WAL/SST 書き出し時に倍増コピー＋最終 slice コピーでピークメモリが膨らむのを防ぐ。
    return this.pos === this.buf.length ? this.buf : this.buf.subarray(0, this.pos);
  }
}

export class BinaryReader {
  private pos = 0;
  private readonly view: DataView;
  constructor(
    private readonly buf: Uint8Array,
    magic: number,
  ) {
    this.view = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
    if (buf.length < 4 || this.u32() !== magic) throw Error("not a D∞ R2 object");
  }
  private take(n: number) {
    if (this.pos + n > this.buf.length) throw Error("truncated R2 object");
    this.pos += n;
    return this.pos - n;
  }
  u8() {
    return this.buf[this.take(1)]!;
  }
  u32() {
    return this.view.getUint32(this.take(4));
  }
  seq() {
    const n = this.view.getFloat64(this.take(8));
    if (!Number.isSafeInteger(n) || n < 0) throw Error("invalid seq in R2 object");
    return n;
  }
  hlc(): HlcBytes {
    return this.raw(8);
  }
  raw(n: number): Uint8Array {
    const at = this.take(n);
    return this.buf.slice(at, at + n);
  }
  nullable(): Uint8Array | null {
    const n = this.u32();
    return n === NULL_LENGTH ? null : this.raw(n);
  }
  bytes(): Uint8Array {
    const b = this.nullable();
    if (b === null) throw Error("unexpected null in R2 object");
    return b;
  }
  text() {
    return fromUtf8.decode(this.bytes());
  }
  list<T>(item: () => T): T[] {
    return Array.from({ length: this.u32() }, item);
  }
  end() {
    if (this.pos !== this.buf.length) throw Error("trailing bytes in R2 object");
  }
}

export function encodeWalObject(entries: readonly WalEntry[]): Uint8Array {
  const txIds = entries.map((e) => (e.txId === undefined ? null : utf8.encode(e.txId)));
  let exactSize = 8; // magic(4) + count(4)
  for (let i = 0; i < entries.length; i++) {
    const e = entries[i]!;
    const tx = txIds[i]!;
    // seq(8) + hlc(8) + txId(4 + len) + batch(4 + len)
    exactSize += 24 + (tx ? tx.byteLength : 0) + e.batch.byteLength;
  }
  const w = new BinaryWriter(exactSize);
  w.u32(WAL_MAGIC);
  w.u32(entries.length);
  for (let i = 0; i < entries.length; i++) {
    const e = entries[i]!;
    w.seq(e.seq);
    w.hlc(e.commitTs);
    w.bytes(txIds[i]!);
    w.bytes(e.batch);
  }
  return w.finish();
}
export function decodeWalObject(bytes: Uint8Array): WalEntry[] {
  const r = new BinaryReader(bytes, WAL_MAGIC);
  const entries = r.list((): WalEntry => {
    const seq = r.seq(),
      commitTs = r.hlc(),
      txId = r.nullable(),
      batch = r.bytes();
    return { seq, commitTs, batch, ...(txId ? { txId: fromUtf8.decode(txId) } : {}) };
  });
  r.end();
  return entries;
}

/** .sst の目録。lowWater・clockFloor・schemaEpoch は、最後のページを写した時点の値。 */
export interface SstManifest extends Pick<SnapshotPage, "regionId" | "span" | "seq" | "lowWater" | "clockFloor" | "schemaEpoch"> {
  readonly snapshotId: string;
  /** 最後のページを写した時点の seq。 */
  readonly through: number;
  /** ページの番号順。 */
  readonly pages: readonly SstPageInfo[];
}
export function encodeSstManifest(m: SstManifest): Uint8Array {
  const w = new BinaryWriter();
  w.u32(SST_MAGIC);
  w.text(m.regionId);
  w.bytes(m.span.startKey);
  w.bytes(m.span.endKey);
  w.seq(m.seq);
  w.seq(m.through);
  w.hlc(m.lowWater);
  w.hlc(m.clockFloor);
  w.seq(m.schemaEpoch);
  w.text(m.snapshotId);
  w.bytes(encodeSstIndex(m.pages));
  return w.finish();
}
export function decodeSstManifest(bytes: Uint8Array): SstManifest {
  const r = new BinaryReader(bytes, SST_MAGIC);
  const manifest: SstManifest = {
    regionId: r.text(),
    span: { startKey: r.bytes(), endKey: r.bytes() } satisfies KeySpan,
    seq: r.seq(),
    through: r.seq(),
    lowWater: r.hlc(),
    clockFloor: r.hlc(),
    schemaEpoch: r.seq(),
    snapshotId: r.text(),
    pages: decodeSstIndex(r.bytes()),
  };
  r.end();
  return manifest;
}

/** ページに載る行の種類。末尾に overflow_latest / overflow_undo を追加し旧 DSI2 番号 (0..2) と互換を保つ。 */
export type SstSection = "latest" | "undo" | "outcomes" | "overflow_latest" | "overflow_undo";
const SST_SECTIONS: readonly SstSection[] = ["latest", "undo", "outcomes", "overflow_latest", "overflow_undo"];
/** 書き出し順: Q3 不変条件のため全最新版 (latest → overflow_latest) を全旧版 (undo → overflow_undo) より先に出す。 */
const SST_EXPORT_ORDER: readonly SstSection[] = ["latest", "overflow_latest", "undo", "overflow_undo", "outcomes"];
/** 目録に書くキーの長さの上限。長いキーの多い Region でも、目録が DO の SQLite の 1 つの値 (2.2 MB) に収まる。 */
const PAGE_BOUND_BYTES = 64;

/**
 * .sst の 1 ページの種類と、載っている行のキーの範囲 (両端を含む)。読まなくてよいページを、開かずに決めるためにある。
 * 長いキーは外側に丸めるので、範囲は実際の行より広いことはあっても、狭いことはない。確定結果のページにキーはない。
 */
export type SstPageInfo =
  | { readonly section: "latest" | "undo" | "overflow_latest" | "overflow_undo"; readonly minKey: Uint8Array; readonly maxKey: Uint8Array }
  | { readonly section: "outcomes"; readonly minKey: null; readonly maxKey: null };

function rowsOfSection(section: SstSection, rows: SnapshotRows): readonly RowVersion[] {
  switch (section) {
    case "latest":
      return rows.latest;
    case "overflow_latest":
      return rows.overflowLatest ?? [];
    case "undo":
      return rows.undo;
    case "overflow_undo":
      return rows.overflowUndo ?? [];
    case "outcomes":
      return [];
  }
}

function describePage(section: SstSection, rows: SnapshotRows): SstPageInfo {
  if (section === "outcomes") return { section, minKey: null, maxKey: null };
  let min: Uint8Array | undefined;
  let max: Uint8Array | undefined;
  for (const { key } of rowsOfSection(section, rows)) {
    if (!min || compareBytes(key, min) < 0) min = key;
    if (!max || compareBytes(key, max) > 0) max = key;
  }
  const head = max!.slice(0, PAGE_BOUND_BYTES);
  return {
    section,
    minKey: min!.slice(0, PAGE_BOUND_BYTES),
    maxKey: max!.length > PAGE_BOUND_BYTES ? (prefixEnd(head) ?? max!) : head,
  };
}
/** spans のどれかに掛かる行が、ページに載っているかもしれないか。確定結果のページはどの区間にも掛からない。 */
export function pageOverlaps({ minKey, maxKey }: SstPageInfo, spans: readonly KeySpan[]): boolean {
  return !!minKey && spans.some((s) => compareBytes(maxKey, s.startKey) >= 0 && compareBytes(minKey, s.endKey) < 0);
}
export function encodeSstIndex(pages: readonly SstPageInfo[]): Uint8Array {
  const w = new BinaryWriter();
  w.u32(SST_INDEX_MAGIC);
  w.u32(pages.length);
  for (const { section, minKey, maxKey } of pages) {
    w.u8(SST_SECTIONS.indexOf(section));
    if (!minKey) continue;
    w.bytes(minKey);
    w.bytes(maxKey);
  }
  return w.finish();
}
export function decodeSstIndex(bytes: Uint8Array): SstPageInfo[] {
  const r = new BinaryReader(bytes, SST_INDEX_MAGIC);
  const pages = r.list((): SstPageInfo => {
    const section = SST_SECTIONS[r.u8()];
    if (!section) throw Error("unknown section in R2 object");
    return section === "outcomes" ? { section, minKey: null, maxKey: null } : { section, minKey: r.bytes(), maxKey: r.bytes() };
  });
  r.end();
  return pages;
}

export function encodeSstPage(rows: SnapshotRows): Uint8Array {
  const ovLatest = rows.overflowLatest ?? [];
  const ovUndo = rows.overflowUndo ?? [];
  const hasOverflow = ovLatest.length > 0 || ovUndo.length > 0;
  const encodedOutcomeIds = rows.outcomes.map((o) => utf8.encode(o.txId));
  const rowSize = (r: RowVersion) => 24 + r.key.byteLength + (r.value ? r.value.byteLength : 0); // key(4+k)+hlc(8)+val(4+v)+born/until(8)
  let exactSize = 16 + (hasOverflow ? 8 : 0); // magic(4) + 3(or 5) counts(4)
  for (const r of rows.latest) exactSize += rowSize(r);
  for (const r of rows.undo) exactSize += rowSize(r);
  for (const id of encodedOutcomeIds) exactSize += 20 + id.byteLength; // txId(4+len)+hlc(8)+seq(8)
  if (hasOverflow) {
    for (const r of ovLatest) exactSize += rowSize(r);
    for (const r of ovUndo) exactSize += rowSize(r);
  }
  const w = new BinaryWriter(exactSize);
  w.u32(hasOverflow ? SST_PAGE_MAGIC_V2 : SST_PAGE_MAGIC);
  const version = (r: RowVersion) => {
    w.bytes(r.key);
    w.hlc(r.commitTs);
    w.bytes(r.value);
  };
  w.u32(rows.latest.length);
  for (const r of rows.latest) {
    version(r);
    w.hlc(r.bornTs);
  }
  w.u32(rows.undo.length);
  for (const r of rows.undo) {
    version(r);
    w.hlc(r.untilTs);
  }
  w.u32(rows.outcomes.length);
  for (let i = 0; i < rows.outcomes.length; i++) {
    const { commitTs, endedAtMs } = rows.outcomes[i]!;
    w.bytes(encodedOutcomeIds[i]!);
    w.hlc(commitTs);
    w.seq(endedAtMs);
  }
  if (hasOverflow) {
    w.u32(ovLatest.length);
    for (const r of ovLatest) {
      version(r);
      w.hlc(r.bornTs);
    }
    w.u32(ovUndo.length);
    for (const r of ovUndo) {
      version(r);
      w.hlc(r.untilTs);
    }
  }
  return w.finish();
}
export function decodeSstPage(bytes: Uint8Array): SnapshotRows {
  const magic = bytes.length >= 4 ? new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint32(0) : 0;
  const isV2 = magic === SST_PAGE_MAGIC_V2;
  const r = new BinaryReader(bytes, isV2 ? SST_PAGE_MAGIC_V2 : SST_PAGE_MAGIC);
  const version = (): RowVersion => ({ key: r.bytes(), commitTs: r.hlc(), value: r.nullable() });
  const latest = r.list((): LatestRow => ({ ...version(), bornTs: r.hlc() }));
  const undo = r.list((): UndoRow => ({ ...version(), untilTs: r.hlc() }));
  const outcomes = r.list(() => ({ txId: r.text(), commitTs: r.hlc(), endedAtMs: r.seq() }));
  const overflowLatest = isV2 ? r.list((): LatestRow => ({ ...version(), bornTs: r.hlc() })) : [];
  const overflowUndo = isV2 ? r.list((): UndoRow => ({ ...version(), untilTs: r.hlc() })) : [];
  r.end();
  return {
    latest,
    ...(overflowLatest.length ? { overflowLatest } : {}),
    undo,
    ...(overflowUndo.length ? { overflowUndo } : {}),
    outcomes,
  };
}

// ---- R2 との入出力 ----

/** 参照されているはずのオブジェクトが R2 に無い。固定か猶予の期限が切れて、途中で回収された。 */
export class MissingR2ObjectError extends Error {
  constructor(readonly key: string) {
    super("missing R2 object: " + key);
    this.name = "MissingR2ObjectError";
  }
}
export async function inChunks<T, R>(items: readonly T[], run: (item: T) => Promise<R>): Promise<R[]> {
  const out: R[] = [];
  for (let i = 0; i < items.length; i += R2_PARALLELISM)
    out.push(...(await Promise.all(items.slice(i, i + R2_PARALLELISM).map(run))));
  return out;
}
export async function readR2Object(r2: R2BucketBackend, key: string): Promise<Uint8Array> {
  const object = await deliver(() => r2.get(key));
  if (!object) throw new MissingR2ObjectError(key);
  return new Uint8Array(await object.arrayBuffer());
}
/** .sst の目録を読む。目録があれば、猶予か固定が続く間は全ページが揃っている。 */
export async function readSstManifest(r2: R2BucketBackend, key: string): Promise<SstManifest> {
  return decodeSstManifest(await readR2Object(r2, key));
}
export async function readSstPage(
  r2: R2BucketBackend,
  regionId: string,
  { seq, snapshotId }: { seq: number; snapshotId: string },
  index: number,
): Promise<SnapshotRows> {
  return decodeSstPage(await readR2Object(r2, sstPageKey(regionId, seq, snapshotId, index)));
}

/**
 * 未フラッシュの WAL を seq 順に R2 へ流し、永続化済みの位置を返す。
 * 位置を進めるのは、そこまでの PUT が OK を返した後だけ。PUT とその記録の間で落ちたら、同じ seq から書き直す。
 * until を渡すと、呼び出し時より後の確定を追い続けずにその seq で止まる。
 */
export async function flushRegionWalToR2(
  rpc: RegionRpc,
  r2: R2BucketBackend,
  regionId: string,
  until?: number,
): Promise<number> {
  const { seq, flushedSeq } = await rpc(regionId, "status");
  const target = until ?? seq;
  let flushed = flushedSeq;
  while (flushed < target) {
    const limit = Math.min(WAL_SEGMENT_ENTRIES, target - flushed);
    const entries = await rpc(regionId, "readUnflushedWal", flushed, limit, WAL_SEGMENT_BYTES);
    if (!entries.length) break;
    const last = entries.at(-1)!.seq;
    const key = walKey(regionId, entries[0]!.seq, last);
    const object = encodeWalObject(entries);
    await deliver(() => r2.put(key, object));
    flushed = last;
    await rpc(regionId, "markWalFlushed", flushed);
  }
  return flushed;
}

/**
 * Region の全状態を .sst として R2 に置き、目録のキーと、WAL の再生を始める seq を返す。snapshotId は呼び出しごとに変える。
 * 途中で失敗すれば目録は置かれず、どこからも参照されないページだけが残る。それは猶予が切れた後に GC が消す。
 */
export async function buildRegionSst(
  rpc: RegionRpc,
  r2: R2BucketBackend,
  regionId: string,
  snapshotId: string,
  pageBytes = DEFAULT_SST_PAGE_BYTES,
): Promise<{ key: string; seq: number }> {
  let manifest: SstManifest | undefined;
  const pages: SstPageInfo[] = [];
  for (let at: SnapshotCursor | null = null; ; ) {
    const { latest, overflowLatest = [], undo, overflowUndo = [], outcomes, next, seq, ...state }: SnapshotPage = await rpc(
      regionId,
      "exportSnapshotPage",
      at,
      pageBytes,
      snapshotId,
    );
    manifest = { ...state, snapshotId, seq: manifest?.seq ?? seq, through: seq, pages };
    const bySection: Record<SstSection, SnapshotRows> = {
      latest: { latest, undo: [], outcomes: [] },
      overflow_latest: { latest: [], overflowLatest, undo: [], outcomes: [] },
      undo: { latest: [], undo, outcomes: [] },
      overflow_undo: { latest: [], undo: [], overflowUndo, outcomes: [] },
      outcomes: { latest: [], undo: [], outcomes },
    };
    // 種類の変わり目の 1 回だけは、Region の応答に 2 種類以上の行が載っている。ここで別々のページに分ける。
    for (const section of SST_EXPORT_ORDER) {
      const rows = bySection[section];
      const count = section === "outcomes" ? rows.outcomes.length : rowsOfSection(section, rows).length;
      if (!count) continue;
      const pageKey = sstPageKey(regionId, manifest.seq, snapshotId, pages.length);
      const page = encodeSstPage(rows);
      await deliver(() => r2.put(pageKey, page));
      pages.push(describePage(section, rows));
    }
    if (!next) break;
    at = next;
  }
  const key = sstKey(regionId, manifest.seq);
  const object = encodeSstManifest(manifest);
  await deliver(() => r2.put(key, object));
  await rpc(regionId, "registerSst", { snapshotId, seq: manifest.seq, index: encodeSstIndex(pages) });
  return { key, seq: manifest.seq };
}

/** R2 にある WAL のオブジェクト 1 つ。first から last までの全ての seq が載っている。 */
export interface WalSegment {
  readonly key: string;
  readonly first: number;
  readonly last: number;
}
function walSegmentOf(key: string): WalSegment {
  const [first, last] = key.slice(key.lastIndexOf("/") + 1, -".wal".length).split("-").map(Number);
  if (!Number.isSafeInteger(first) || !Number.isSafeInteger(last) || first! > last!) throw Error("not a WAL key: " + key);
  return { key, first: first!, last: last! };
}
/**
 * 永続化済みの WAL (after, until] を覆うオブジェクトを、seq 順に、なるべく少なく選ぶ。範囲が重なるものは、中身が同じなので
 * 先まで届く方だけを使う。覆えない seq があれば、行を落とさずに失敗する。
 */
export async function walSegments(
  r2: R2BucketBackend,
  regionId: string,
  after: number,
  until: number,
): Promise<WalSegment[]> {
  if (after >= until) return [];
  const listed = (await listKeys(r2, `wal/${regionId}/`)).keys.map(walSegmentOf).sort((a, b) => a.first - b.first);
  const chosen: WalSegment[] = [];
  let i = 0;
  let best: WalSegment | undefined;
  for (let seq = after; seq < until; seq = best.last) {
    for (; i < listed.length && listed[i]!.first <= seq + 1; i++) if (!best || listed[i]!.last > best.last) best = listed[i];
    if (!best || best.last <= seq) throw new MissingR2ObjectError(`wal/${regionId}/${seqName(seq + 1)}`);
    chosen.push(best);
  }
  return chosen;
}
export async function readWalSegment(r2: R2BucketBackend, { key, first, last }: WalSegment): Promise<WalEntry[]> {
  const entries = decodeWalObject(await readR2Object(r2, key));
  if (entries.length !== last - first + 1 || entries.some((e, i) => e.seq !== first + i))
    throw Error("WAL object does not match its key: " + key);
  return entries;
}
/** 永続化済みの WAL (after, until] を seq 順に 1 件ずつ、重なりを除いて返す。 */
export async function readRegionWal(
  r2: R2BucketBackend,
  regionId: string,
  after: number,
  until: number,
): Promise<WalEntry[]> {
  const out: WalEntry[] = [];
  let seq = after;
  for (const entries of await inChunks(await walSegments(r2, regionId, after, until), (s) => readWalSegment(r2, s)))
    for (const e of entries)
      if (e.seq > seq && e.seq <= until) {
        out.push(e);
        seq = e.seq;
      }
  return out;
}

/**
 * 子の初期状態を親の .sst だけから 1 ページずつ作り、子の seq を返す。親には 1 度も問い合わせない。
 * 子の区間に掛からないページは GET もせず、残りに番号を振り直して送る。目録も子の区間も変わらないので、やり直しても同じ番号になる。
 * 確定結果は、応答を失った確定の再送がどちらの子に届くか分からないので、どちらの子にも全て渡す。
 */
export async function hydrateFromSst(
  rpc: RegionRpc,
  r2: R2BucketBackend,
  childId: string,
  key: string,
): Promise<number> {
  const manifest = await readSstManifest(r2, key);
  const { regionId, snapshotId, seq, through, lowWater } = manifest;
  const { span } = await rpc(childId, "status");
  const needed = manifest.pages.flatMap((page, at) => (page.section === "outcomes" || pageOverlaps(page, [span]) ? [at] : []));
  const step = { snapshotId, seq, through, lowWater };
  const nothing: SnapshotRows = { latest: [], undo: [], outcomes: [] };
  if (!needed.length) return rpc(childId, "installSnapshotPage", { ...step, index: 0, last: true, ...nothing });
  let reached = 0;
  for (const [index, at] of needed.entries()) {
    const rows = await readSstPage(r2, regionId, manifest, at);
    reached = await rpc(childId, "installSnapshotPage", { ...step, index, last: index === needed.length - 1, ...rows });
  }
  return reached;
}

/** R2 上の親の WAL を until まで子に再生し、子の seq を返す。再送と再起動の後は、子自身の seq から続ける。 */
export async function replayFromR2(
  rpc: RegionRpc,
  r2: R2BucketBackend,
  childId: string,
  parentId: string,
  after: number,
  until: number,
): Promise<number> {
  let seq = after;
  for (const segment of await walSegments(r2, parentId, after, until)) {
    if (segment.last <= seq) continue;
    const entries = (await readWalSegment(r2, segment)).filter((e) => e.seq > seq && e.seq <= until);
    seq = await rpc(childId, "applyReplay", entries);
  }
  return seq;
}

// ---- R2 の回収 (Q6 の gcNonInterference) ----

/** prefix で始まるキーを、LIST で maxPages ページ分だけ、辞書順の先頭から集める。truncated なら、その先がまだある。 */
async function listKeys(r2: R2BucketBackend, prefix: string, maxPages = Infinity) {
  const keys: string[] = [];
  let cursor: string | undefined;
  for (let page = 0; page < maxPages; page++) {
    const at = cursor;
    const res = await deliver(() => r2.list({ prefix, ...(at === undefined ? {} : { cursor: at }) }));
    for (const { key } of res.objects) keys.push(key);
    if (!res.truncated) return { keys, truncated: false };
    cursor = res.cursor;
  }
  return { keys, truncated: true };
}

export interface R2GcResult {
  deleted: number;
  /** この列に何も残っていなかった。消す前の LIST で決まるので、消すものがあった回は必ず false になる。 */
  empty: boolean;
  /** 消してよいものが、上限のためにまだ残っている。 */
  hasMore: boolean;
}
/**
 * Region の R2 の列から、もう使われない .sst の目録とページ (組み立ての途中で捨てられたものも含む) と WAL を消す。
 *
 * 必ず LIST の後に retention を尋ねる。LIST に載ったページの書き出しは、それを置く前に Region へ名乗っているので、答えに
 * なければ二度と使われない。順を逆にすると、尋ねた後に始まった書き出しのページを消し、欠けた .sst が登録される。
 * WAL は先頭から溜まるので、1 回に LIST 1 ページ分だけを見れば追いつく。
 * 1 回に消すのは maxDeletes 個まで。目録を先に消すので、途中で止まっても、欠けたページを指す目録は残らない。
 *
 * inUse は、固定を取らずに .sst と WAL を読んでいる者がいるか。消すものがあるときだけ、最後に尋ねる。
 */
export async function gcRegionR2Objects(
  r2: R2BucketBackend,
  regionId: string,
  retention: () => Promise<R2Retention>,
  inUse: () => Promise<boolean> = async () => false,
  maxDeletes = MAX_R2_DELETES_PER_TICK,
): Promise<R2GcResult> {
  const pagePrefix = `sst-pages/${regionId}/`;
  const manifestPrefix = `sst/${regionId}/`;
  const walPrefix = `wal/${regionId}/`;
  const { keys: pages } = await listKeys(r2, pagePrefix);
  const { keys: manifests } = await listKeys(r2, manifestPrefix);
  const walPage = await listKeys(r2, walPrefix, 1);
  // regionId に `/` が混入したり、親接頭辞に別 Region がぶら下がったりしても誤削除しないよう接頭辞長で切る。
  const wal = walPage.keys.filter((key) => !key.slice(walPrefix.length).includes("/")).map(walSegmentOf);
  const { ssts, minKeepWalSeq, seq } = await retention();
  const kept = new Set(ssts.map((s) => s.snapshotId));
  // 目録は同じ seq の書き出しどうしで 1 つのキーを使う。今の seq の分は、これから始まる書き出しの目録かもしれない。
  const keptSeqs = new Set(ssts.map((s) => s.seq));
  // 残す seq が 1 つでも載っていれば、丸ごと残す。
  const deadWal = wal.filter((s) => s.last < minKeepWalSeq);
  const deadManifest = (key: string) => {
    const rel = key.slice(manifestPrefix.length);
    if (!rel.endsWith(".sst") || rel.includes("/")) return false;
    const n = Number(rel.slice(0, -".sst".length));
    return Number.isSafeInteger(n) && n < seq && !keptSeqs.has(n);
  };
  const deadPage = (key: string) => {
    const segs = key.slice(pagePrefix.length).split("/");
    return segs.length === 3 && !kept.has(segs[1]!);
  };
  const dead = [...manifests.filter(deadManifest), ...pages.filter(deadPage), ...deadWal.map((s) => s.key)];
  const empty = !pages.length && !manifests.length && !wal.length;
  if (dead.length && (await inUse())) return { deleted: 0, empty, hasMore: false };
  const doomed = dead.slice(0, maxDeletes);
  await inChunks(doomed, (key) => deliver(() => r2.delete(key)));
  // WAL の LIST が途中で切れ、見えた分が全て要らなければ、その先にも要らないものがあるかもしれない。
  const unseen = walPage.truncated && deadWal.length === wal.length;
  return { deleted: doomed.length, empty, hasMore: doomed.length < dead.length || unseen };
}
/**
 * Region のアラームが行う R2 の回収の 1 回分。自分の列と、退役した祖先の列を片付ける。
 * 分割中の Region の列は消さない。子が水和と追従に使う .sst と WAL は、親の .sst が新しくなっても要る。予約を確かめた後に
 * 始まった分割は、その後に書いた .sst から始めるので、LIST に載っていたものは使わない。
 * 祖先の固定は子が継いでいる。子が動き始めても切替が中止されることはあるので、MetaDO が退役を認めるまで祖先には触れない。
 * 消す数の上限は、自分と全ての祖先の合計に掛かる。使い切れば残りの祖先には触れず、hasMore で続きがあることを知らせる。
 */
export async function collectRegionGarbage(
  { rpc, meta, r2 }: { rpc: RegionRpc; meta: MetaRpc; r2: R2BucketBackend },
  regionId: string,
  maxDeletes = MAX_R2_DELETES_PER_TICK,
): Promise<{ deleted: number; hasMore: boolean }> {
  const splitting = async () => (await meta.unfinishedSplits()).some((s) => s.plan.parent.regionId === regionId);
  let { deleted, hasMore } = await gcRegionR2Objects(r2, regionId, () => rpc(regionId, "r2Retention"), splitting, maxDeletes);
  for (const ancestor of await rpc(regionId, "r2Ancestors")) {
    if (deleted >= maxDeletes) return { deleted, hasMore: true };
    if (!(await meta.isRegionRetired(ancestor))) continue;
    const retention = () => rpc(regionId, "r2Retention", ancestor);
    const res = await gcRegionR2Objects(r2, ancestor, retention, undefined, maxDeletes - deleted);
    deleted += res.deleted;
    hasMore ||= res.hasMore;
    if (res.empty) await rpc(regionId, "forgetR2Ancestor", ancestor);
  }
  return { deleted, hasMore };
}
