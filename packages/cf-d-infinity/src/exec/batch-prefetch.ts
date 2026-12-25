// 束の先読み: 1 つの要求で届いた文の束が読む鍵を、束を流す前にまとめて読む。
//
// 束 (D1 の batch、Hrana の batch、1 つの要求に書いた取引) の文は、最初から全部が Worker の手元にある。それでも文を順に流すと、
// 前の文の答えを待ってから次の文の RPC を送るので、往復は文の数に比例する。鍵が文と引数だけで決まる文 (主キーか一意索引の全列を
// 等値で決めた SELECT / UPDATE / DELETE、INSERT … VALUES) なら、読む鍵は流す前に分かる。それを 1 回の batchGet で読んで、取引に
// 覚えさせておく (`recordReadSpan: false`)。文はその後で今までどおりに動き、覚えた値で答えるので RPC を送らない。
//
// 鍵の集め方: 文を、何も読まず何も書かない取引のハンドル (Probe) の上で、実行と同じコードで空実行する。Probe は、点読取に
// 「無い」と答えて尋ねられた鍵を控え、書込は自分の中だけに重ね、走査と Coprocessor は断る (その文は先読みしない)。鍵の作り方を
// ここに写して 2 つ持たないので、実行する側が変わっても、集める鍵がずれない。1 回目に読めた値を渡してもう 1 度空実行すると、
// その値から決まる鍵 (一意索引の項目の指す行、衝突した行、書き換えた一意の値の空き) が分かる。読むのは 2 回まで。
//
// 守ること:
// - 答えを変えない。先読みは取引に値を覚えさせるだけで、文は今までどおりに実行する。取引は、自分の書込を、覚えた値より先に見る
//   (同じ束の前の文が書いた鍵は、書いた値で答える)。覚えた値で答えた読取は、そのときに読取集合に載る (txn-client.ts の
//   readCachedPoint)。使われなかった値は、読取集合に載らない。
// - 誤りを変えない。空実行の誤りも、先読みの RPC の失敗も、ここで捨てる。文は自分で読み、自分の誤りを自分の番で出す。
// - 読み過ぎない。読むのは、文が自分で読むはずの鍵だけ (1 回目は、束の前の文が何も変えないとしたときの鍵)。前の文が失敗して
//   止まった束、前の文の書込で読む鍵が変わった文では、読んだ値が使われずに終わる。上限は 1 回に 256 文、512 鍵、値の合計
//   512 KiB (取引が覚えられる分)。超える束は、続きの文から次の窓を始める。行の外に置いた大きい値 (TOAST) は読まない。
// - 先読みしない文は、文の形で決まる: 走査や集約になる文、INSERT … SELECT、TRIGGER のある表、接続の状態や乱数を読む文
//   (changes()、last_insert_rowid()、random())。DDL と取引の制御 (COMMIT、SAVEPOINT) は、窓の終わりになる。

import { rowKeyOfKeyEntry } from "../codec/index-entry";
import { bytesToHex, compareBytes, decodeDataKeyHeader, decodeKeyValue, isOverflowKey } from "../codec/key";
import type {
  CatalogSnapshot,
  CoprocessorPlanBase,
  KeyFollow,
  KeySpan,
  KvEntry,
  RowidStep,
  TxnHandle,
  WriteOp,
} from "../contracts/phase1";
import type { Batch } from "../batch";
import type { HlcBytes } from "../hlc";
import type { ConnectionState } from "../sql/connection-funcs";

/** 1 つの窓で空実行する文の数の上限。 */
export const BATCH_PREFETCH_MAX_STATEMENTS = 256;
/** 1 回の先読みで読む鍵の数の上限 (取引が覚えられる数 1,024 の半分。2 回読んでも収まる)。 */
export const BATCH_PREFETCH_MAX_KEYS = 512;
/**
 * 1 回の先読みで読む値の大きさの上限 (取引が覚えられる大きさ 1 MiB の半分。2 回読んでも収まる)。覚えられない分を読むと、
 * 文がもう 1 度読むことになり、読んだ分が無駄になる。行の大きい表では、ここで窓が切れて、続きは次の窓が読む。
 */
export const BATCH_PREFETCH_MAX_BYTES = 512 * 1024;

/** 空実行の途中で、この文は先読みに向かないと分かった。 */
export class Unprobeable extends Error {
  constructor() {
    super("statement is not a point shape");
    this.name = "Unprobeable";
  }
}

/**
 * 空実行の文が読む、接続の状態。読めば、その文は先読みしない (changes() と last_insert_rowid() の値は前の文の結果で決まり、乱数は
 * 引くたびに変わる)。書込は捨てる: 本物の接続の状態は、文を実行したときにだけ変わる。
 */
export const PROBE_CONNECTION = {
  get changes(): bigint {
    throw new Unprobeable();
  },
  set changes(_: bigint) {},
  get totalChanges(): bigint {
    throw new Unprobeable();
  },
  set totalChanges(_: bigint) {},
  get lastInsertRowid(): bigint | null {
    throw new Unprobeable();
  },
  set lastInsertRowid(_: bigint | null) {},
  randomBytes(): Uint8Array {
    throw new Unprobeable();
  },
  save(): { restore(): void } {
    throw new Unprobeable();
  },
} as unknown as ConnectionState;

interface Wanted {
  readonly key: Uint8Array;
  follow?: KeyFollow;
}
/** 1 つの文の空実行が残したもの。 */
interface Trace {
  /** 手元になくて尋ねた鍵。 */
  readonly wanted: Map<string, Wanted>;
  /** 相乗りで読む鍵 (batchGet の ride)。 */
  readonly ride: Map<string, Uint8Array>;
  /** 文が書いたもの (失敗した文と、先読みに向かない文は空)。 */
  readonly ops: readonly WriteOp[];
  /** 文が使った rowid の歩み (表ごと)。 */
  readonly steps: readonly { readonly tableId: number; readonly step: RowidStep }[];
}

/**
 * 空実行のための取引のハンドル。本物の取引には何も読ませず、何も書かない。
 * - 点読取: 空実行の文が書いた値、先読みで読めた値 (known) の順に答える。どちらにもなければ「無い」と答えて、鍵を控える。
 *   本物の取引が手元に持つ鍵 (自分の書込、覚えた値) は、読みに行かないので控えない。
 * - 書込: 自分の中に重ねる。後ろの文の空実行が、前の文の書いた値を見る。
 * - 採番: 本物の取引の見積り (peekRowidKeys) から、これまでの空実行が使った分の次を返す。本物の採番は進めない。
 * - 走査、Coprocessor、DDL: 断る (Unprobeable)。
 */
class Probe implements TxnHandle {
  readonly known = new Map<string, Uint8Array | null>();
  private readonly overlay = new Map<string, WriteOp>();
  private readonly log: { readonly id: string; readonly prev: WriteOp | undefined; readonly op: WriteOp }[] = [];
  private readonly steps: { readonly tableId: number; readonly step: RowidStep }[] = [];
  /** 空実行が採番した rowid と、書いた rowid の最大 (表ごと)。 */
  private readonly allocated = new Set<string>();
  private readonly maxPut = new Map<number, bigint>();
  private blobs = 0;
  private wanted = new Map<string, Wanted>();
  private ride = new Map<string, Uint8Array>();
  private refused = false;

  constructor(private readonly real: TxnHandle) {}

  get readTs(): HlcBytes {
    return this.real.readTs;
  }
  get catalog(): CatalogSnapshot {
    return this.real.catalog;
  }
  get readOnly(): boolean {
    return this.real.readOnly;
  }

  /** 1 つの文を空実行する。向かない文なら null。 */
  async trace(run: (txn: TxnHandle) => Promise<unknown>): Promise<Trace | null> {
    const [logAt, stepsAt] = [this.log.length, this.steps.length];
    this.wanted = new Map();
    this.ride = new Map();
    this.refused = false;
    let failed = false;
    try {
      await run(this);
    } catch (e) {
      // 文の誤り (制約、型) は、その文が自分の番で出す。ここまでに尋ねた鍵は、その文が誤りの前に読む鍵である。
      failed = true;
      if (e instanceof Unprobeable) this.refused = true;
    }
    if (failed || this.refused) {
      this.rollbackToSavepoint(logAt);
      this.steps.length = stepsAt;
    }
    if (this.refused) return null;
    return { wanted: this.wanted, ride: this.ride, ops: this.log.slice(logAt).map((e) => e.op), steps: this.steps.slice(stepsAt) };
  }

  /**
   * 空実行し直さない文の、前の回の書込と採番を重ねる。採番は、前の文の採番が変わっていれば別の rowid になるので、やり直して、
   * その空きを読む鍵を尋ね直す (書込の中の行のキーは前の回のままだが、後ろの文が読む鍵には関わらない)。
   */
  async replay(old: Trace): Promise<Trace> {
    this.wanted = new Map();
    this.ride = new Map();
    for (const op of old.ops) {
      const id = bytesToHex(op.key);
      this.log.push({ id, prev: this.overlay.get(id), op });
      this.overlay.set(id, op);
    }
    for (const { tableId, step } of old.steps) {
      if (typeof step === "bigint") this.steps.push({ tableId, step });
      else await this.allocateRowid(tableId, step ?? undefined).catch(() => {});
    }
    return { wanted: this.wanted, ride: this.ride, ops: old.ops, steps: old.steps };
  }

  /** 書込と採番を消して、始めからやり直す (known は残す)。 */
  reset() {
    this.overlay.clear();
    this.log.length = 0;
    this.steps.length = 0;
    this.allocated.clear();
    this.maxPut.clear();
  }

  private refuse(): Unprobeable {
    this.refused = true;
    return new Unprobeable();
  }

  async batchGet(
    keys: readonly Uint8Array[],
    opts: { follow?: KeyFollow | readonly KeyFollow[]; ride?: readonly Uint8Array[] } = {},
  ): Promise<(Uint8Array | null)[]> {
    const follows = opts.follow === undefined ? [] : "tableId" in opts.follow ? [opts.follow] : opts.follow;
    for (const key of opts.ride ?? []) {
      const id = bytesToHex(key);
      if (!this.overlay.has(id) && !this.known.has(id) && !this.real.hasLocal?.(key)) this.ride.set(id, key);
    }
    return keys.map((key) => {
      const id = bytesToHex(key);
      const op = this.overlay.get(id);
      if (op) return op.kind === "put" ? op.value.slice() : null;
      const value = this.known.get(id);
      if (value !== undefined) return value ? value.slice() : null;
      // 行の外に置いた大きい値 (TOAST のチャンク) は、取引が覚えない大きさなので、先に読んでも使えない。文が自分で読む。
      if (this.real.hasLocal?.(key) || isOverflowKey(key)) return null;
      const h = follows.length ? decodeDataKeyHeader(key) : undefined;
      const follow = h ? follows.find((f) => f.tableId === h.tableId && f.indexId === h.kind) : undefined;
      const asked = this.wanted.get(id);
      if (!asked) this.wanted.set(id, { key, ...(follow ? { follow } : {}) });
      else if (follow) asked.follow = follow;
      return null;
    });
  }
  async getPoint(key: Uint8Array): Promise<Uint8Array | null> {
    return (await this.batchGet([key]))[0]!;
  }
  hasLocal(key: Uint8Array): boolean {
    const id = bytesToHex(key);
    return this.overlay.has(id) || this.known.has(id) || this.real.hasLocal?.(key) === true;
  }

  scanKv(): AsyncIterable<KvEntry> {
    throw this.refuse();
  }
  scanKvSpans(): AsyncIterable<KvEntry> {
    throw this.refuse();
  }
  execCoprocessor<TPlan extends CoprocessorPlanBase>(_spans: readonly KeySpan[], _plan: (regionSpan: KeySpan) => TPlan): AsyncIterable<Batch> {
    throw this.refuse();
  }
  async stageDdl(): Promise<CatalogSnapshot> {
    throw this.refuse();
  }
  async commit(): Promise<{ commitTs: HlcBytes }> {
    throw this.refuse();
  }
  async rollback(): Promise<void> {
    throw this.refuse();
  }

  hasStagedWrites(): boolean {
    return this.overlay.size > 0 || this.real.hasStagedWrites();
  }
  hasStagedWritesIn(spans: readonly KeySpan[]): boolean {
    if (this.real.hasStagedWritesIn(spans)) return true;
    for (const { key } of this.overlay.values())
      if (spans.some((s) => compareBytes(key, s.startKey) >= 0 && compareBytes(key, s.endKey) < 0)) return true;
    return false;
  }
  recordReads() {}
  newBlobId(): Uint8Array {
    const id = new Uint8Array(16);
    new DataView(id.buffer).setUint32(12, ++this.blobs);
    return id;
  }

  stageWrites(ops: readonly WriteOp[]) {
    for (const op of ops) {
      const id = bytesToHex(op.key);
      this.log.push({ id, prev: this.overlay.get(id), op });
      this.overlay.set(id, op);
      this.raiseRowid(op);
    }
  }
  /** rowid を明示して書いた行は、以後の採番の下限を上げる (取引のクライアントの trackRowid と同じ)。 */
  private raiseRowid(op: WriteOp) {
    if (op.kind !== "put") return;
    const h = decodeDataKeyHeader(op.key);
    if (!h || h.kind !== 0) return;
    const t = this.catalog.tablesById.get(h.tableId);
    if (!t || t.rowidMode === "without_rowid") return;
    const { value } = decodeKeyValue(op.key, h.tupleOffset, t.pkColumns[0]!.dir);
    if (value?.tag !== "int" || value.value <= (this.maxPut.get(t.tableId) ?? 0n)) return;
    this.maxPut.set(t.tableId, value.value);
    if (!this.allocated.has(`${t.tableId}:${value.value}`)) this.steps.push({ tableId: t.tableId, step: value.value });
  }
  createSavepoint(): number {
    return this.log.length;
  }
  rollbackToSavepoint(marker: number) {
    while (this.log.length > marker) {
      const { id, prev } = this.log.pop()!;
      if (prev) this.overlay.set(id, prev);
      else this.overlay.delete(id);
    }
  }
  releaseSavepoint() {}

  private stepsOf(tableId: number): RowidStep[] {
    return this.steps.filter((s) => s.tableId === tableId).map((s) => s.step);
  }
  async peekRowidKeys(tableId: number, steps: readonly RowidStep[]): Promise<Uint8Array[]> {
    if (!this.real.peekRowidKeys) return [];
    const before = this.stepsOf(tableId);
    const keys = await this.real.peekRowidKeys(tableId, [...before, ...steps]);
    return keys.slice(before.filter((s) => typeof s !== "bigint").length);
  }
  async allocateRowid(tableId: number, slot?: number): Promise<bigint> {
    const table = this.catalog.tablesById.get(tableId);
    const [key] = await this.peekRowidKeys(tableId, [slot ?? null]);
    const h = key && decodeDataKeyHeader(key);
    if (!table || !key || !h) throw this.refuse();
    const { value } = decodeKeyValue(key, h.tupleOffset, table.pkColumns[0]!.dir);
    if (value?.tag !== "int") throw this.refuse();
    this.steps.push({ tableId, step: slot ?? null });
    this.allocated.add(`${tableId}:${value.value}`);
    // 本物の採番は、この rowid の空きを読んで確かめる。
    await this.batchGet([key]);
    return value.value;
  }
}

/** 先読みする文の 1 つ。run は、渡された取引のハンドルの上で、その文を実行する。 */
export type ProbeRun = (txn: TxnHandle) => Promise<unknown>;

/**
 * 尋ねられた鍵を、上限まで 1 回の batchGet で読み、読めた値を known に入れる。取引が覚えられなかった鍵 (大きさの上限で読まなかった、
 * 値が大き過ぎた) を返す: その鍵を読む文は、自分で読むことになる。
 */
async function fetch(txn: TxnHandle, probe: Probe, traces: readonly (Trace | null)[], fails: boolean): Promise<Set<string>> {
  const keys: Uint8Array[] = [];
  const follows = new Map<string, KeyFollow>();
  const ride: Uint8Array[] = [];
  const seen = new Set<string>();
  const missed = new Set<string>();
  for (const trace of traces) {
    if (!trace) continue;
    for (const [id, { key, follow }] of trace.wanted) {
      if (seen.has(id) || probe.known.has(id)) continue;
      if (keys.length >= BATCH_PREFETCH_MAX_KEYS) {
        missed.add(id);
        continue;
      }
      seen.add(id);
      keys.push(key);
      if (follow) follows.set(`${follow.tableId}:${follow.indexId}`, follow);
    }
    for (const [id, key] of trace.ride) if (!seen.has(id) && ride.length < BATCH_PREFETCH_MAX_KEYS) ride.push(key);
  }
  if (keys.length === 0) return missed;
  if (fails) throw new Error("batch prefetch failed (fault switch)");
  const values = await txn.batchGet(keys, {
    recordReadSpan: false,
    atMostBytes: BATCH_PREFETCH_MAX_BYTES,
    ...(follows.size ? { follow: [...follows.values()] } : {}),
    ...(ride.length ? { ride } : {}),
  });
  keys.forEach((key, i) => {
    const id = bytesToHex(key);
    // 取引が覚えた鍵だけを、読めたものとして扱う (hasLocal のない実装は、全部を読んで返している)。
    if (!txn.hasLocal || txn.hasLocal(key)) probe.known.set(id, values[i] ?? null);
    else missed.add(id);
  });
  // 項目と一緒に読めた行 (follow) は、取引が持っている。次の空実行が行の値を使えるように、手元にある分だけを受け取る (RPC は送らない)。
  if (follows.size === 0 || !txn.hasLocal) return missed;
  const rows = keys.flatMap((key, i) => {
    const row = values[i] ? rowKeyOfKeyEntry([...follows.values()], key, values[i]!) : null;
    return row && !probe.known.has(bytesToHex(row)) && txn.hasLocal!(row) ? [row] : [];
  });
  if (rows.length === 0) return missed;
  const held = await txn.batchGet(rows, { recordReadSpan: false });
  rows.forEach((key, i) => probe.known.set(bytesToHex(key), held[i] ?? null));
  return missed;
}

/**
 * 束の文 runs (流す順) が読む鍵を、取引 txn に先に読ませる。先読みが済んだ文の数 (runs の先頭から) を返す: 鍵の数か値の大きさが
 * 上限に届けば、そこで止まる (呼ぶ側は、続きの文から次の窓を始める)。失敗は投げる (呼ぶ側が捨てる)。
 *
 * 1 回目: 文を順に空実行し、尋ねられた鍵を読む。2 回目: 1 回目に読んだ鍵に値のあった文だけを、その値を渡して空実行し直し、
 * 新しく尋ねられた鍵を読む (値のなかった文は、同じ道を通るだけなので、前の回の書込と採番を重ねて済ませる)。
 */
export async function prefetchBatch(txn: TxnHandle, runs: readonly ProbeRun[], faults: { batchPrefetchFails?: boolean } = {}): Promise<number> {
  const probe = new Probe(txn);
  const first: (Trace | null)[] = [];
  for (let asked = 0; first.length < runs.length && asked < BATCH_PREFETCH_MAX_KEYS; ) {
    const trace = await probe.trace(runs[first.length]!);
    asked += trace?.wanted.size ?? 0;
    // 上限を超える文は、次の窓に回す (1 つの文だけで上限を超えるなら、上限までを読む)。
    if (asked > BATCH_PREFETCH_MAX_KEYS && first.length > 0) break;
    first.push(trace);
  }
  // 鍵を尋ねた文が 1 つなら、その文が自分で読むのと同じ往復になる。先に読んでも減らない。
  if (first.filter((t) => t && t.wanted.size > 0).length < 2) return first.length;
  const missed = await fetch(txn, probe, first, faults.batchPrefetchFails === true);
  // 読めなかった鍵のある最初の文から後ろは、次の窓に回す。
  const short = first.findIndex((t) => t && [...t.wanted.keys()].some((id) => missed.has(id)));
  const done = short < 0 ? first.length : short;

  const found = (trace: Trace) => [...trace.wanted.keys()].some((id) => probe.known.get(id) != null);
  const served = first.slice(0, done);
  if (!served.some((t) => t && found(t))) return done;
  probe.reset();
  const second: (Trace | null)[] = [];
  for (const [i, trace] of served.entries()) {
    if (trace) second.push(found(trace) ? await probe.trace(runs[i]!) : await probe.replay(trace));
  }
  await fetch(txn, probe, second, false);
  return done;
}
