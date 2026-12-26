// Worker が手元に持つ MetaDO の写し (カタログ・経路・rowid の範囲) と、この Worker が見た最も新しい時刻。
//
// 同じ Worker の全セッションで 1 つを使い回す。写しは古くてよい。経路と epoch は Region が要求ごとに確かめ、
// 合わなければ NotOwnerError か StaleSchemaError で断るので、断られたときに取り直す。
// カタログだけは MetaDO から期限付きで借り、期限が過ぎても取り直す。オンライン DDL の協調側が、どの版を使う Worker が
// まだいるかを知るため (Q4)。
//
// 不変条件: 要求間で飛行中の Promise を決して共有しない (完了した値だけを共有する)。
// Cloudflare Workers では、発行元の要求がクライアント切断などで取り消されると、その I/O コンテキストの Promise が
// 永久に決着しない。別の要求がそれを待つと isolate 全体の DB アクセスが止まる。各要求は自分の I/O コンテキストで
// 問い合わせ、世代番号 (seq) と単調増加する版・範囲の比較で追い越しによる巻き戻りを防ぐ。

import { bytesToHex } from "../codec/key";
import type { CatalogSnapshot, RegionDescriptor } from "../contracts/phase1";
import { SqlError } from "../errors";
import { compareHlc, type HlcBytes } from "../hlc";
import type { MetaRpc } from "../meta/meta-kernel";
import type { Runtime } from "../runtime";
import { INT64_MAX } from "../value";
import { DEFAULT_TX_STRIPES, txStripeIndex } from "./txdo";

/** ストライプあたりピギーバック forget 待ちリングバッファ上限。溢れた端数は TxDO アラームの gcDecidedTxns が回収する。 */
const MAX_PENDING_FORGETS_PER_STRIPE = 64;
/** Worker ローカルで記憶するホットキーの上限件数 (Q2d)。 */
export const MAX_HOT_KEYS = 64;
/** 学習済みホットキーの有効期限 (ms, Q2d)。高競合バーストを跨いで維持しつつ沈静化後は自動失効する。 */
export const HOT_KEY_TTL_MS = 5_000;

/** 自動採番のために 1 回で予約する rowid の数。 */
export const ROWID_BLOCK_SIZE = 1024;
/**
 * カタログを借りる期間の既定値 (ms)。長いほど MetaDO への問い合わせが減り、短いほどオンライン DDL が早く進む。
 * DDL の 1 段は、他の Worker が持つ 1 つ前の版の借用が切れるまで、最長でこの時間を待つ。
 */
export const DEFAULT_CATALOG_LEASE_MS = 2_000;

/** MetaDO の値 1 つの写し。飛行中の Promise は共有せず、完了した値だけを単調に保つ。 */
class Copy<T> {
  private value?: T;
  private seq = 0;
  constructor(
    private readonly fetch: () => Promise<T>,
    private readonly compare: (a: T, b: T) => number = () => 0,
  ) {}

  async get(): Promise<T> {
    return this.value !== undefined ? this.value : this.reload();
  }
  /** stale が断られた。他の取引が先に取り直した値があればそれを使い、なければ自分の要求内で取り直す。 */
  async renew(stale: T): Promise<T> {
    return this.value !== undefined && this.value !== stale ? this.value : this.reload();
  }
  private async reload(): Promise<T> {
    const seq = ++this.seq;
    const next = await this.fetch();
    const cur = this.value;
    // 厳密に新しい値は追い越し順に関わらず採用し、同順位の値は最新世代の応答だけを採用する。
    if (cur === undefined || this.compare(next, cur) > 0 || (this.seq === seq && this.compare(next, cur) >= 0)) {
      this.value = next;
    }
    return this.value !== undefined && this.compare(this.value, next) > 0 ? this.value : next;
  }
}

/** 期限付きで借りたカタログ。新しい取引には、期限の内側にある版だけを渡す。 */
class CatalogLease {
  private held?: { readonly catalog: CatalogSnapshot; readonly until: number };
  /** これまで観測した、または drop で下限とされた最大の schemaEpoch。 */
  private minEpoch = 0;
  /** reload / expire / drop のたびに進める世代番号。追い越しや expire 後に決着した古い応答を弾く。 */
  private seq = 0;
  constructor(
    private readonly meta: MetaRpc,
    private readonly runtime: Runtime,
    private readonly workerId: string,
    private readonly ttlMs: number,
  ) {}

  /** 期限の内側で持っている版の epoch。 */
  heldEpoch(): number | undefined {
    return this.held && this.runtime.now() < this.held.until ? this.held.catalog.schemaEpoch : undefined;
  }
  async get(): Promise<CatalogSnapshot> {
    return this.heldEpoch() !== undefined ? this.held!.catalog : this.reload();
  }
  /**
   * 必ず新しく尋ねる。MetaDO は返事が届く前にこの Worker の借用を新しい版へ書き換えるので、尋ねる前に手元の版を手放す。
   * 期限は尋ねる前の時刻から測る。MetaDO が受けてから測る期限より必ず先に切れ、時計が合っている必要はない。
   * 並行する要求は Promise を連鎖せず、seq と minEpoch で追い越しによる古い版の格納を防ぐ。
   */
  async reload(): Promise<CatalogSnapshot> {
    this.held = undefined;
    const seq = ++this.seq;
    const { workerId, ttlMs } = this;
    const until = this.runtime.now() + ttlMs;
    const catalog = await this.meta.getCatalog({ workerId, ttlMs });
    if (catalog.schemaEpoch > this.minEpoch) this.minEpoch = catalog.schemaEpoch;
    if (this.seq === seq && catalog.schemaEpoch === this.minEpoch && this.runtime.now() < until) {
      this.held = { catalog, until };
    }
    if (this.held && this.runtime.now() < this.held.until && this.held.catalog.schemaEpoch > catalog.schemaEpoch) {
      return this.held.catalog;
    }
    return catalog;
  }
  /** 借用を期限前に返す。しばらく使わない Worker が、オンライン DDL を期限まで待たせずに済む。次の get は借り直す。 */
  async expire(): Promise<void> {
    this.seq++;
    this.held = undefined;
    await this.meta.expireCatalogLease(this.workerId);
  }
  /** minEpoch より前の版を捨てる。飛んでいる問い合わせも古い版を運んでいることがあるので、世代を進めて無視する。 */
  drop(minEpoch: number) {
    if (minEpoch > this.minEpoch) this.minEpoch = minEpoch;
    if (this.held && this.held.catalog.schemaEpoch >= this.minEpoch) return;
    this.seq++;
    this.held = undefined;
  }
}

/** 表ごとに予約した rowid の範囲 [next, end]。他の Worker には渡らないので、採番のたびに MetaDO へ尋ねずに済む。 */
class RowidBlocks {
  private readonly blocks = new Map<number, { next: bigint; end: bigint }>();
  constructor(
    private readonly meta: MetaRpc,
    private readonly runtime: Runtime,
  ) {}

  /**
   * floor より大きい未使用の値を 1 つ取る。値は、表の rowid そのものか、rowid を `seq * slot の数 + slot` と作る表の seq
   * (key.ts の rowidOf)。後者は上限 limit が int64 より小さい。
   */
  async take(tableId: number, floor = 0n, limit = INT64_MAX): Promise<bigint> {
    for (;;) {
      const block = this.blocks.get(tableId);
      const id = block && (block.next > floor ? block.next : floor + 1n);
      if (id !== undefined && id <= block!.end) {
        if (id > limit) throw new SqlError("rowid overflow", "SQLITE_FULL");
        block!.next = id + 1n;
        return id;
      }
      await this.reserve(tableId, floor);
    }
  }
  /**
   * 予約位置 (`next`) を進めずに、これからの複数行 INSERT が順に `take` する自動採番候補 ID 列を見積もる。
   * `steps` の `null` は自動採番 1 件、`bigint` はその行の明示 IPK による `floor` 引き上げを表す。
   * 途中で `INT64_MAX` 到達や現ブロック超過が起きた場合は、現ブロックで賄える先頭分だけを安全に返す (例外は投げない)。
   * `after` は、まだ取っていないが使うと見込んだ値の最大。見積りをその次から始めるだけで、それが現ブロックを超えても、新しい
   * ブロックは予約しない (残りの値を捨てることになり、見込んだ値もずれる)。
   */
  async peekSequence(tableId: number, steps: readonly (bigint | null)[], initialFloor = 0n, limit = INT64_MAX, after = 0n): Promise<bigint[]> {
    if (!steps.some((s) => s === null)) return [];
    let block = this.blocks.get(tableId);
    const firstFloor = steps[0] !== null && steps[0]! > initialFloor ? steps[0]! : initialFloor;
    const initialCandidate = block && (block.next > firstFloor ? block.next : firstFloor + 1n);
    if (initialCandidate === undefined || initialCandidate > block!.end) {
      try {
        await this.reserve(tableId, firstFloor);
      } catch {
        return [];
      }
      block = this.blocks.get(tableId);
    }
    if (!block) return [];
    const out: bigint[] = [];
    let simNext = block.next;
    const simEnd = block.end;
    let simFloor = initialFloor > after ? initialFloor : after;
    for (const step of steps) {
      if (step !== null) {
        if (step > simFloor) simFloor = step;
        continue;
      }
      if (simFloor >= limit) break;
      const id = simNext > simFloor ? simNext : simFloor + 1n;
      if (id > simEnd || id > limit) break;
      out.push(id);
      simNext = id + 1n;
    }
    return out;
  }
  /** 明示された rowid を確定する前に呼ぶ。以後の採番は、どの Worker が新しく予約する範囲も含めて id より後になる。 */
  async cover(tableId: number, id: bigint) {
    for (;;) {
      const block = this.blocks.get(tableId);
      if (block && id <= block.end) {
        if (id >= block.next) block.next = id + 1n;
        return;
      }
      if (id === INT64_MAX) await this.meta.bumpRowidCounter(tableId, id);
      await this.reserve(tableId, id).catch((e) => {
        // 採番の位置が int64 の上限に達した。自動採番はもうできないが、明示値の挿入は妨げない。
        if (!(e instanceof SqlError && e.code === "SQLITE_FULL")) throw e;
        this.blocks.set(tableId, { next: INT64_MAX + 1n, end: INT64_MAX });
      });
    }
  }
  /** id は、他の Worker が明示値で使っていた。新しい範囲は確定済みの全ての明示値より後から始まるので、取り直す。 */
  discard(tableId: number, id: bigint) {
    if (id <= (this.blocks.get(tableId)?.end ?? -1n)) this.blocks.delete(tableId);
  }
  private async reserve(tableId: number, floor: bigint): Promise<void> {
    const { first, last } = await this.meta.allocateRowidBlock(tableId, ROWID_BLOCK_SIZE, floor, this.runtime.uuid());
    const cur = this.blocks.get(tableId);
    // 並行して先着した新しい範囲 (または上限到達の印) を古い範囲で巻き戻さない。
    if (!cur || last > cur.end) this.blocks.set(tableId, { next: first, end: last });
  }
}

export interface WorkerCacheOptions {
  /** 借用の持ち主の名前。Worker ごとに違うこと。 */
  readonly workerId?: string;
  readonly catalogLeaseMs?: number;
  /** TxDO ストライプ数 (既定 DEFAULT_TX_STRIPES = 64)。ピギーバック forget のバケット分割に使う。 */
  readonly txStripes?: number;
}

function routeOrder(rs: readonly RegionDescriptor[]): number {
  let sum = 0;
  for (const r of rs) sum += r.routeEpoch;
  return sum;
}

export class WorkerCache {
  readonly catalog: CatalogLease;
  readonly routes: Copy<RegionDescriptor[]>;
  readonly rowids: RowidBlocks;
  private seen?: HlcBytes;
  private readonly runtime: Runtime;
  private readonly txStripes: number;
  private readonly pendingForgets = new Map<number, string[]>();
  /** 競合を起こしたホットキーの有界 LRU/TTL マップ (Q2d: 最大 64 件・TTL 5 秒)。 */
  private readonly hotKeys = new Map<string, number>();

  constructor(meta: MetaRpc, runtime: Runtime, options: WorkerCacheOptions = {}) {
    const ttlMs = options.catalogLeaseMs ?? DEFAULT_CATALOG_LEASE_MS;
    if (!Number.isSafeInteger(ttlMs) || ttlMs < 1) throw RangeError("catalogLeaseMs");
    this.runtime = runtime;
    this.txStripes = options.txStripes ?? DEFAULT_TX_STRIPES;
    if (!Number.isSafeInteger(this.txStripes) || this.txStripes < 1) throw RangeError("txStripes");
    this.catalog = new CatalogLease(meta, runtime, options.workerId ?? runtime.uuid(), ttlMs);
    this.routes = new Copy(
      () => meta.routes(),
      (a, b) => routeOrder(a) - routeOrder(b) || a.length - b.length,
    );
    this.rowids = new RowidBlocks(meta, runtime);
  }

  /**
   * この Worker が見た最も新しい時刻。次の取引の readTs の下限に使う。
   * 下限がないと、別々の Region に閉じた取引を順に確定しても、後の取引の方が小さい時刻を持つことがある。
   * Region が発行した時刻だけを入れる。呼出元から渡された値を混ぜると、誤った 1 つの値が Worker 全体の取引を止める。
   */
  get observedTs(): HlcBytes | undefined {
    return this.seen;
  }
  observe(ts: HlcBytes) {
    if (!this.seen || compareHlc(ts, this.seen) > 0) this.seen = ts;
  }
  /** commitAndFinalize の応答を受領した txId を同一ストライプの次回呼出に相乗り回収させるため控える (Q2c)。 */
  queueForget(txId: string) {
    const stripe = txStripeIndex(txId, this.txStripes);
    let q = this.pendingForgets.get(stripe);
    if (!q) {
      q = [];
      this.pendingForgets.set(stripe, q);
    }
    if (q.length >= MAX_PENDING_FORGETS_PER_STRIPE) q.shift();
    q.push(txId);
  }
  /** txId と同一ストライプに溜まった回収待ち txId を最大 max 件取り出す。 */
  takeForgets(txId: string, max = 32): string[] {
    const stripe = txStripeIndex(txId, this.txStripes);
    const q = this.pendingForgets.get(stripe);
    if (!q || !q.length) return [];
    return q.splice(0, max);
  }
  /** 競合したキーをホットキーとして TTL 付きで学習する (上限超過時は最古エントリを破棄)。 */
  markHotKeys(keys: readonly Uint8Array[] | undefined): void {
    if (!keys || keys.length === 0) return;
    const expiresAtMs = this.runtime.now() + HOT_KEY_TTL_MS;
    for (const key of keys) {
      const hex = bytesToHex(key);
      if (this.hotKeys.has(hex)) this.hotKeys.delete(hex);
      else if (this.hotKeys.size >= MAX_HOT_KEYS) {
        const oldest = this.hotKeys.keys().next().value;
        if (oldest !== undefined) this.hotKeys.delete(oldest);
      }
      this.hotKeys.set(hex, expiresAtMs);
    }
  }
  /** 指定キーが有効期限内のホットキーとして学習済みか。 */
  isHotKey(key: Uint8Array): boolean {
    const hex = bytesToHex(key);
    const exp = this.hotKeys.get(hex);
    if (exp === undefined) return false;
    if (this.runtime.now() >= exp) {
      this.hotKeys.delete(hex);
      return false;
    }
    return true;
  }
  /** 観測用: 現在有効な学習済みホットキー件数。 */
  hotKeyCount(): number {
    const now = this.runtime.now();
    for (const [k, exp] of this.hotKeys) {
      if (now >= exp) this.hotKeys.delete(k);
    }
    return this.hotKeys.size;
  }
}
