// Region の WAL と単層 .sst の R2 形式、および seq 順フラッシュと水和 (I7、Q1 の walComplete、Q3 の hydrate/catchUp)。
//
// - wal/<regionId>/<seq>.wal は 1 バッチ 1 オブジェクト。番号に穴がなく、キーは Region と seq だけで決まる。
// - sst/<regionId>/<seq>.sst は seq までの全状態の目録。行は、目録が指すページ (sst-pages/) に分けて置く。多段 LSM は
//   持たず、常に 1 つの目録で完結する。ページを全て置いた後に目録を置くので、目録があれば全ページが揃っている。
// - ページは書き出し 1 回ごとに別の場所に置く。同じ seq の書き出しが重なっても、別の書き出しのページは混ざらず、どちらの
//   目録が残っても完結している。
// - どれも同じ内容の再 PUT が無害なので、応答喪失・協調側の再起動・並行したフラッシュを区別しなくてよい。
//
// どの .sst と WAL を残すかは Region が決める (RegionKernel.r2Retention)。書き出しは最初のページの前に Region へ名乗り、
// 目録を置いた後に登録する。名乗っていないか、猶予が切れた書き出しのページは、いつ消してもよい (gcRegionR2Objects)。
//
// 書き出しの間も Region は確定を続ける。.sst には seq より後 (through まで) の版も写っていることがあるので、読む側は
// seq の次から WAL を重ね、同じキーと時刻の版を 1 つとみなす (MvccStore.exportPage)。

import { compareBytes } from "../codec/key";
import type { KeySpan } from "../contracts/phase1";
import type { HlcBytes } from "../hlc";
import type { MetaRpc } from "../meta/meta-kernel";
import type { R2Retention, RegionRpc, SnapshotCursor, SnapshotPage, SnapshotRows } from "../region/region-kernel";
import type { LatestRow, RowVersion, UndoRow, WalEntry } from "../storage/mvcc-store";
import { deliver } from "../txn/txdo";
import type { R2BucketBackend } from "./r2-backend";

/** 1 回の RPC で運ぶ WAL の件数。1 件は最大 2.2 MB なので、DO RPC の上限 32 MiB に必ず収まる。 */
const WAL_PAGE = 8;
const R2_PARALLELISM = 4;
/**
 * .sst の 1 ページに載せる行の大きさの上限。書き出しと水和は 1 ページずつ 1 回の RPC で運び、協調側も 1 ページしか
 * 持たない。1 行だけで超える行はその行だけのページになる (最大でもキーと値の上限 2.2 MB の 2 倍)。
 */
export const DEFAULT_SST_PAGE_BYTES = 1 << 20;

// 辞書順の LIST がそのまま seq 順になる桁数 (2^53 は 16 桁)。
const seqName = (seq: number) => String(seq).padStart(16, "0");
export const walKey = (regionId: string, seq: number) => `wal/${regionId}/${seqName(seq)}.wal`;
export const sstKey = (regionId: string, seq: number) => `sst/${regionId}/${seqName(seq)}.sst`;
const sstPageKey = (regionId: string, seq: number, snapshotId: string, index: number) =>
  `sst-pages/${regionId}/${seqName(seq)}/${snapshotId}/${seqName(index)}`;

// ---- バイナリ形式 ----
// 固定長は Big-Endian、可変長は u32 の長さを前置する。値の null (墓標) は長さ 0xffffffff。

const NULL_LENGTH = 0xffff_ffff;
const WAL_MAGIC = 0x4457_4c31; // "DWL1"
const SST_MAGIC = 0x4453_5432; // "DST2"
const SST_PAGE_MAGIC = 0x4453_5031; // "DSP1"
const SST_INDEX_MAGIC = 0x4453_4931; // "DSI1"
const utf8 = new TextEncoder();
const fromUtf8 = new TextDecoder("utf-8", { fatal: true });

/** R2 に置く形式の書き手。MPP の Exchange (src/mpp/exchange.ts) も同じ部品を使う。 */
export class BinaryWriter {
  private buf = new Uint8Array(256);
  private pos = 0;
  private reserve(n: number) {
    if (this.pos + n > this.buf.length) {
      const next = new Uint8Array(Math.max(this.buf.length * 2, this.pos + n));
      next.set(this.buf.subarray(0, this.pos));
      this.buf = next;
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
    new DataView(this.buf.buffer).setUint32(at, n);
  }
  seq(n: number) {
    const at = this.reserve(8);
    new DataView(this.buf.buffer).setFloat64(at, n);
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
    return this.buf.slice(0, this.pos);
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

export function encodeWalObject(e: WalEntry): Uint8Array {
  const w = new BinaryWriter();
  w.u32(WAL_MAGIC);
  w.seq(e.seq);
  w.hlc(e.commitTs);
  w.bytes(e.txId === undefined ? null : utf8.encode(e.txId));
  w.bytes(e.batch);
  return w.finish();
}
export function decodeWalObject(bytes: Uint8Array): WalEntry {
  const r = new BinaryReader(bytes, WAL_MAGIC);
  const seq = r.seq(),
    commitTs = r.hlc(),
    txId = r.nullable(),
    batch = r.bytes();
  r.end();
  return { seq, commitTs, batch, ...(txId ? { txId: fromUtf8.decode(txId) } : {}) };
}

/** .sst の目録。lowWater・clockFloor・schemaEpoch は、最後のページを写した時点の値。 */
export interface SstManifest extends Pick<SnapshotPage, "regionId" | "span" | "seq" | "lowWater" | "clockFloor" | "schemaEpoch"> {
  readonly snapshotId: string;
  /** 最後のページを写した時点の seq。 */
  readonly through: number;
  readonly pages: number;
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
  w.u32(m.pages);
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
    pages: r.u32(),
  };
  r.end();
  return manifest;
}

/** .sst の 1 ページに載る行数と、その行のキーの範囲 (両端を含む)。読まなくてよいページを、開かずに決めるためにある。 */
export interface SstPageInfo {
  readonly latest: number;
  readonly undo: number;
  /** 版が 1 つも載っていない (確定結果だけの) ページでは null。 */
  readonly keys: { readonly first: Uint8Array; readonly last: Uint8Array } | null;
}
function describePage({ latest, undo }: SnapshotRows): SstPageInfo {
  let keys: SstPageInfo["keys"] = null;
  for (const rows of [latest, undo])
    for (const { key } of rows)
      keys = {
        first: keys && compareBytes(keys.first, key) <= 0 ? keys.first : key,
        last: keys && compareBytes(keys.last, key) >= 0 ? keys.last : key,
      };
  return { latest: latest.length, undo: undo.length, keys };
}
export function encodeSstIndex(pages: readonly SstPageInfo[]): Uint8Array {
  const w = new BinaryWriter();
  w.u32(SST_INDEX_MAGIC);
  w.u32(pages.length);
  for (const { latest, undo, keys } of pages) {
    w.u32(latest);
    w.u32(undo);
    w.bytes(keys && keys.first);
    if (keys) w.bytes(keys.last);
  }
  return w.finish();
}
export function decodeSstIndex(bytes: Uint8Array): SstPageInfo[] {
  const r = new BinaryReader(bytes, SST_INDEX_MAGIC);
  const pages = r.list((): SstPageInfo => {
    const latest = r.u32(),
      undo = r.u32(),
      first = r.nullable();
    return { latest, undo, keys: first && { first, last: r.bytes() } };
  });
  r.end();
  return pages;
}

export function encodeSstPage(rows: SnapshotRows): Uint8Array {
  const w = new BinaryWriter();
  w.u32(SST_PAGE_MAGIC);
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
  for (const { txId, commitTs, endedAtMs } of rows.outcomes) {
    w.text(txId);
    w.hlc(commitTs);
    w.seq(endedAtMs);
  }
  return w.finish();
}
export function decodeSstPage(bytes: Uint8Array): SnapshotRows {
  const r = new BinaryReader(bytes, SST_PAGE_MAGIC);
  const version = (): RowVersion => ({ key: r.bytes(), commitTs: r.hlc(), value: r.nullable() });
  const rows: SnapshotRows = {
    latest: r.list((): LatestRow => ({ ...version(), bornTs: r.hlc() })),
    undo: r.list((): UndoRow => ({ ...version(), untilTs: r.hlc() })),
    outcomes: r.list(() => ({ txId: r.text(), commitTs: r.hlc(), endedAtMs: r.seq() })),
  };
  r.end();
  return rows;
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
 * 位置を進めるのは、そこまでの全 PUT が OK を返した後だけ。PUT とその記録の間で落ちたら、同じ seq を再 PUT する。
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
    const page = await rpc(regionId, "readUnflushedWal", flushed, Math.min(WAL_PAGE, target - flushed));
    if (!page.length) break;
    await inChunks(page, (e) => deliver(() => r2.put(walKey(regionId, e.seq), encodeWalObject(e))));
    flushed = page.at(-1)!.seq;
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
  const index: SstPageInfo[] = [];
  for (let at: SnapshotCursor | null = null, pages = 1; ; pages++) {
    const { latest, undo, outcomes, next, seq, ...state }: SnapshotPage = await rpc(regionId, "exportSnapshotPage", at, pageBytes, snapshotId);
    manifest = { ...state, snapshotId, seq: manifest?.seq ?? seq, through: seq, pages };
    const rows = { latest, undo, outcomes };
    index.push(describePage(rows));
    const pageKey = sstPageKey(regionId, manifest.seq, snapshotId, pages - 1);
    const page = encodeSstPage(rows);
    await deliver(() => r2.put(pageKey, page));
    if (!next) break;
    at = next;
  }
  const key = sstKey(regionId, manifest.seq);
  const object = encodeSstManifest(manifest);
  await deliver(() => r2.put(key, object));
  await rpc(regionId, "registerSst", { snapshotId, seq: manifest.seq, index: encodeSstIndex(index) });
  return { key, seq: manifest.seq };
}

/** 永続化済みの WAL (after, until] を seq 順に読む。番号に穴がないので LIST は要らない。 */
export async function readRegionWal(
  r2: R2BucketBackend,
  regionId: string,
  after: number,
  until: number,
): Promise<WalEntry[]> {
  const seqs = Array.from({ length: Math.max(0, until - after) }, (_, i) => after + i + 1);
  return inChunks(seqs, async (seq) => {
    const entry = decodeWalObject(await readR2Object(r2, walKey(regionId, seq)));
    if (entry.seq !== seq) throw Error("WAL object does not match its key");
    return entry;
  });
}

/** 子の初期状態を親の .sst だけから 1 ページずつ作り、子の seq を返す。親には 1 度も問い合わせない。 */
export async function hydrateFromSst(
  rpc: RegionRpc,
  r2: R2BucketBackend,
  childId: string,
  key: string,
): Promise<number> {
  const manifest = await readSstManifest(r2, key);
  const { regionId, snapshotId, seq, through, lowWater, pages } = manifest;
  let reached = 0;
  for (let index = 0; index < pages; index++) {
    const rows = await readSstPage(r2, regionId, manifest, index);
    const step = { snapshotId, index, last: index === pages - 1, seq, through, lowWater };
    reached = await rpc(childId, "installSnapshotPage", { ...step, ...rows });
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
  while (seq < until) {
    const entries = await readRegionWal(r2, parentId, seq, Math.min(until, seq + WAL_PAGE));
    seq = await rpc(childId, "applyReplay", entries);
  }
  return seq;
}

// ---- R2 の回収 (Q6 の gcNonInterference) ----

/** prefix で始まるキーを、LIST で maxPages ページ分だけ、辞書順の先頭から集める。 */
async function listKeys(r2: R2BucketBackend, prefix: string, maxPages = Infinity): Promise<string[]> {
  const keys: string[] = [];
  let cursor: string | undefined;
  for (let page = 0; page < maxPages; page++) {
    const at = cursor;
    const res = await deliver(() => r2.list({ prefix, ...(at === undefined ? {} : { cursor: at }) }));
    for (const { key } of res.objects) keys.push(key);
    if (!res.truncated) break;
    cursor = res.cursor;
  }
  return keys;
}

export interface R2GcResult {
  deleted: number;
  /** この列に何も残っていなかった。 */
  empty: boolean;
}
/**
 * Region の R2 の列から、もう使われない .sst の目録とページ (組み立ての途中で捨てられたものも含む) と WAL を消す。
 *
 * 必ず LIST の後に retention を尋ねる。LIST に載ったページの書き出しは、それを置く前に Region へ名乗っているので、答えに
 * なければ二度と使われない。順を逆にすると、尋ねた後に始まった書き出しのページを消し、欠けた .sst が登録される。
 * WAL は先頭から溜まるので、1 回に LIST 1 ページ分だけを見れば追いつく。
 *
 * inUse は、固定を取らずに .sst と WAL を読んでいる者がいるか。消すものがあるときだけ、最後に尋ねる。
 */
export async function gcRegionR2Objects(
  r2: R2BucketBackend,
  regionId: string,
  retention: () => Promise<R2Retention>,
  inUse: () => Promise<boolean> = async () => false,
): Promise<R2GcResult> {
  const pages = await listKeys(r2, `sst-pages/${regionId}/`);
  const manifests = await listKeys(r2, `sst/${regionId}/`);
  const wal = await listKeys(r2, `wal/${regionId}/`, 1);
  const { ssts, minKeepWalSeq, seq } = await retention();
  const kept = new Set(ssts.map((s) => s.snapshotId));
  // 目録は同じ seq の書き出しどうしで 1 つのキーを使う。今の seq の分は、これから始まる書き出しの目録かもしれない。
  const keptSeqs = new Set(ssts.map((s) => s.seq));
  const part = (key: string, i: number) => key.slice(0, /\.\w+$/.exec(key)?.index).split("/")[i]!;
  const dead = [
    ...manifests.filter((key) => Number(part(key, 2)) < seq && !keptSeqs.has(Number(part(key, 2)))),
    ...pages.filter((key) => !kept.has(part(key, 3))),
    ...wal.filter((key) => Number(part(key, 2)) < minKeepWalSeq),
  ];
  if (dead.length && (await inUse())) dead.length = 0;
  await inChunks(dead, (key) => deliver(() => r2.delete(key)));
  return { deleted: dead.length, empty: !pages.length && !manifests.length && !wal.length };
}
/**
 * Region のアラームが行う R2 の回収の 1 回分。自分の列と、退役した祖先の列を片付ける。
 * 分割中の Region の列は消さない。子が水和と追従に使う .sst と WAL は、親の .sst が新しくなっても要る。予約を確かめた後に
 * 始まった分割は、その後に書いた .sst から始めるので、LIST に載っていたものは使わない。
 * 祖先の固定は子が継いでいる。子が動き始めても切替が中止されることはあるので、MetaDO が退役を認めるまで祖先には触れない。
 */
export async function collectRegionGarbage(
  { rpc, meta, r2 }: { rpc: RegionRpc; meta: MetaRpc; r2: R2BucketBackend },
  regionId: string,
): Promise<{ deleted: number }> {
  const splitting = async () => (await meta.unfinishedSplits()).some((s) => s.plan.parent.regionId === regionId);
  let { deleted } = await gcRegionR2Objects(r2, regionId, () => rpc(regionId, "r2Retention"), splitting);
  for (const ancestor of await rpc(regionId, "r2Ancestors")) {
    if (!(await meta.isRegionRetired(ancestor))) continue;
    const res = await gcRegionR2Objects(r2, ancestor, () => rpc(regionId, "r2Retention", ancestor));
    deleted += res.deleted;
    if (res.empty) await rpc(regionId, "forgetR2Ancestor", ancestor);
  }
  return { deleted };
}
