// Region の WAL と単層 .sst の R2 形式、および seq 順フラッシュと水和 (I7、Q1 の walComplete、Q3 の hydrate/catchUp)。
//
// - wal/<regionId>/<seq>.wal は 1 バッチ 1 オブジェクト。番号に穴がなく、キーは Region と seq だけで決まる。
// - sst/<regionId>/<seq>.sst は seq までを適用し終えた一時点の全状態。多段 LSM は持たず、常にこの 1 ファイルで完結する。
// - どちらも同じ seq への再 PUT が無害なので、応答喪失・協調側の再起動・並行したフラッシュを区別しなくてよい。

import type { KeySpan } from "../contracts/phase1";
import type { HlcBytes } from "../hlc";
import type { RegionRpc, RegionSnapshot } from "../region/region-kernel";
import type { LatestRow, RowVersion, UndoRow, WalEntry } from "../storage/mvcc-store";
import { deliver } from "../txn/txdo";
import type { R2BucketBackend } from "./r2-backend";

/** 1 回の RPC で運ぶ WAL の件数。1 件は最大 2.2 MB なので、DO RPC の上限 32 MiB に必ず収まる。 */
const WAL_PAGE = 8;
const R2_PARALLELISM = 4;

// 辞書順の LIST がそのまま seq 順になる桁数 (2^53 は 16 桁)。
const seqName = (seq: number) => String(seq).padStart(16, "0");
export const walKey = (regionId: string, seq: number) => `wal/${regionId}/${seqName(seq)}.wal`;
export const sstKey = (regionId: string, seq: number) => `sst/${regionId}/${seqName(seq)}.sst`;

// ---- バイナリ形式 ----
// 固定長は Big-Endian、可変長は u32 の長さを前置する。値の null (墓標) は長さ 0xffffffff。

const NULL_LENGTH = 0xffff_ffff;
const WAL_MAGIC = 0x4457_4c31; // "DWL1"
const SST_MAGIC = 0x4453_5431; // "DST1"
const utf8 = new TextEncoder();
const fromUtf8 = new TextDecoder("utf-8", { fatal: true });

class Writer {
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
  u32(n: number) {
    const at = this.reserve(4);
    new DataView(this.buf.buffer).setUint32(at, n);
  }
  seq(n: number) {
    const at = this.reserve(8);
    new DataView(this.buf.buffer).setFloat64(at, n);
  }
  hlc(ts: HlcBytes) {
    const at = this.reserve(8);
    this.buf.set(ts, at);
  }
  bytes(b: Uint8Array | null) {
    this.u32(b === null ? NULL_LENGTH : b.length);
    if (b === null) return;
    const at = this.reserve(b.length);
    this.buf.set(b, at);
  }
  text(s: string) {
    this.bytes(utf8.encode(s));
  }
  finish() {
    return this.buf.slice(0, this.pos);
  }
}

class Reader {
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
  u32() {
    return this.view.getUint32(this.take(4));
  }
  seq() {
    const n = this.view.getFloat64(this.take(8));
    if (!Number.isSafeInteger(n) || n < 0) throw Error("invalid seq in R2 object");
    return n;
  }
  hlc(): HlcBytes {
    const at = this.take(8);
    return this.buf.slice(at, at + 8);
  }
  nullable(): Uint8Array | null {
    const n = this.u32();
    if (n === NULL_LENGTH) return null;
    const at = this.take(n);
    return this.buf.slice(at, at + n);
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
  const w = new Writer();
  w.u32(WAL_MAGIC);
  w.seq(e.seq);
  w.hlc(e.commitTs);
  w.bytes(e.txId === undefined ? null : utf8.encode(e.txId));
  w.bytes(e.batch);
  return w.finish();
}
export function decodeWalObject(bytes: Uint8Array): WalEntry {
  const r = new Reader(bytes, WAL_MAGIC);
  const seq = r.seq(),
    commitTs = r.hlc(),
    txId = r.nullable(),
    batch = r.bytes();
  r.end();
  return { seq, commitTs, batch, ...(txId ? { txId: fromUtf8.decode(txId) } : {}) };
}

export function encodeSstSnapshot(s: RegionSnapshot): Uint8Array {
  const w = new Writer();
  w.u32(SST_MAGIC);
  w.text(s.regionId);
  w.bytes(s.span.startKey);
  w.bytes(s.span.endKey);
  w.seq(s.seq);
  w.hlc(s.lowWater);
  w.hlc(s.clockFloor);
  w.seq(s.schemaEpoch);
  w.u32(s.latest.length);
  const row = (r: RowVersion) => {
    w.bytes(r.key);
    w.hlc(r.commitTs);
    w.bytes(r.value);
  };
  for (const r of s.latest) {
    row(r);
    w.hlc(r.bornTs);
  }
  w.u32(s.undo.length);
  for (const r of s.undo) {
    row(r);
    w.hlc(r.untilTs);
  }
  w.u32(s.outcomes.length);
  for (const { txId, commitTs, endedAtMs } of s.outcomes) {
    w.text(txId);
    w.hlc(commitTs);
    w.seq(endedAtMs);
  }
  return w.finish();
}
export function decodeSstSnapshot(bytes: Uint8Array): RegionSnapshot {
  const r = new Reader(bytes, SST_MAGIC);
  const row = (): RowVersion => ({ key: r.bytes(), commitTs: r.hlc(), value: r.nullable() });
  const snapshot: RegionSnapshot = {
    regionId: r.text(),
    span: { startKey: r.bytes(), endKey: r.bytes() } satisfies KeySpan,
    seq: r.seq(),
    lowWater: r.hlc(),
    clockFloor: r.hlc(),
    schemaEpoch: r.seq(),
    latest: r.list((): LatestRow => ({ ...row(), bornTs: r.hlc() })),
    undo: r.list((): UndoRow => ({ ...row(), untilTs: r.hlc() })),
    outcomes: r.list(() => ({ txId: r.text(), commitTs: r.hlc(), endedAtMs: r.seq() })),
  };
  r.end();
  return snapshot;
}

// ---- R2 との入出力 ----

async function inChunks<T, R>(items: readonly T[], run: (item: T) => Promise<R>): Promise<R[]> {
  const out: R[] = [];
  for (let i = 0; i < items.length; i += R2_PARALLELISM)
    out.push(...(await Promise.all(items.slice(i, i + R2_PARALLELISM).map(run))));
  return out;
}
async function read(r2: R2BucketBackend, key: string): Promise<Uint8Array> {
  const object = await deliver(() => r2.get(key));
  if (!object) throw Error("missing R2 object: " + key);
  return new Uint8Array(await object.arrayBuffer());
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
 * Region の一時点を単一の .sst として R2 に置く。
 * 資源の上限: 全状態を 1 回で書き出すので、1 Region の .sst は DO RPC の 32 MiB と DO のメモリに収まる必要がある。
 * 超えれば Split は親を止める前に失敗し、親はそのまま動き続ける。
 */
export async function buildRegionSst(
  rpc: RegionRpc,
  r2: R2BucketBackend,
  regionId: string,
): Promise<{ key: string; seq: number }> {
  const snapshot = await rpc(regionId, "exportSnapshot");
  const key = sstKey(regionId, snapshot.seq);
  await deliver(() => r2.put(key, encodeSstSnapshot(snapshot)));
  return { key, seq: snapshot.seq };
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
    const entry = decodeWalObject(await read(r2, walKey(regionId, seq)));
    if (entry.seq !== seq) throw Error("WAL object does not match its key");
    return entry;
  });
}

/** 子の初期状態を親の .sst だけから作る。親には 1 度も問い合わせない。 */
export async function hydrateFromSst(
  rpc: RegionRpc,
  r2: R2BucketBackend,
  childId: string,
  key: string,
): Promise<number> {
  return rpc(childId, "installSnapshot", decodeSstSnapshot(await read(r2, key)));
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
