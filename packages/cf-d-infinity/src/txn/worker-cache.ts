// Worker が手元に持つ MetaDO の写し (カタログ・経路・rowid の範囲) と、この Worker が見た最も新しい時刻。
//
// 同じ Worker の全セッションで 1 つを使い回す。写しは古くてよい。経路と epoch は Region が要求ごとに確かめ、
// 合わなければ NotOwnerError か StaleSchemaError で断るので、断られたときに取り直す。
// カタログだけは MetaDO から期限付きで借り、期限が過ぎても取り直す。オンライン DDL の協調側が、どの版を使う Worker が
// まだいるかを知るため (Q4)。取り直しは Worker ごとに期限 1 回につき 1 回で、取引や文の数には依らない。

import type { CatalogSnapshot, RegionDescriptor } from "../contracts/phase1";
import { compareHlc, type HlcBytes } from "../hlc";
import { SqlError } from "../errors";
import type { MetaRpc } from "../meta/meta-kernel";
import type { Runtime } from "../runtime";
import { INT64_MAX } from "../value";

/** 自動採番のために 1 回で予約する rowid の数。 */
export const ROWID_BLOCK_SIZE = 1024;
/**
 * カタログを借りる期間の既定値 (ms)。長いほど MetaDO への問い合わせが減り、短いほどオンライン DDL が早く進む。
 * DDL の 1 段は、他の Worker が持つ 1 つ前の版の借用が切れるまで、最長でこの時間を待つ。
 */
export const DEFAULT_CATALOG_LEASE_MS = 10_000;

/** MetaDO の値 1 つの写し。 */
class Copy<T> {
  private value?: T;
  private loading?: Promise<T>;
  constructor(private readonly fetch: () => Promise<T>) {}

  async get(): Promise<T> {
    return this.value ?? this.loading ?? this.reload();
  }
  /** stale が断られた。他の取引が先に取り直した値か、取り直している途中の問い合わせがあれば、それを使う。 */
  async renew(stale: T): Promise<T> {
    return this.value && this.value !== stale ? this.value : (this.loading ?? this.reload());
  }
  private reload(): Promise<T> {
    const request = this.fetch().then((value) => (this.value = value));
    this.loading = request;
    const done = () => {
      if (this.loading === request) this.loading = undefined;
    };
    request.then(done, done);
    return request;
  }
}

/** 期限付きで借りたカタログ。新しい取引には、期限の内側にある版だけを渡す。 */
class CatalogLease {
  private held?: { readonly catalog: CatalogSnapshot; readonly until: number };
  private loading?: Promise<CatalogSnapshot>;
  /** MetaDO へ最後に送った要求。答えを使わないことにしたものも含む。 */
  private last?: Promise<unknown>;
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
    return this.heldEpoch() !== undefined ? this.held!.catalog : (this.loading ?? this.reload());
  }
  /**
   * 必ず新しく尋ねる。MetaDO は返事が届く前にこの Worker の借用を新しい版へ書き換えるので、尋ねる前に手元の版を手放す。
   * 期限は尋ねる前の時刻から測る。MetaDO が受けてから測る期限より必ず先に切れ、時計が合っている必要はない。
   * 借用の要求は 1 つずつ送る。並べて送って追い越されると、MetaDO が覚える版より古い版が手元に残り得る。
   */
  reload(): Promise<CatalogSnapshot> {
    this.held = undefined;
    const { workerId, ttlMs } = this;
    const request: Promise<CatalogSnapshot> = this.inOrder(async () => {
      const until = this.runtime.now() + ttlMs;
      const catalog = await this.meta.getCatalog({ workerId, ttlMs });
      // 後から出した問い合わせがあれば、そちらの答えだけを手元に置く。
      if (this.loading === request) this.held = { catalog, until };
      return catalog;
    });
    this.loading = request;
    const done = () => {
      if (this.loading === request) this.loading = undefined;
    };
    request.then(done, done);
    return request;
  }
  /** 借用を期限前に返す。しばらく使わない Worker が、オンライン DDL を期限まで待たせずに済む。次の get は借り直す。 */
  expire(): Promise<void> {
    this.held = this.loading = undefined;
    return this.inOrder(() => this.meta.expireCatalogLease(this.workerId));
  }
  private inOrder<T>(send: () => Promise<T>): Promise<T> {
    const before = this.last;
    const request = (async () => {
      await before?.catch(() => {});
      return send();
    })();
    this.last = request;
    return request;
  }
  /** minEpoch より前の版を捨てる。飛んでいる問い合わせも古い版を運んでいることがあるので、次の get は尋ね直す。 */
  drop(minEpoch: number) {
    if (this.held && this.held.catalog.schemaEpoch >= minEpoch) return;
    this.held = this.loading = undefined;
  }
}

/** 表ごとに予約した rowid の範囲 [next, end]。他の Worker には渡らないので、採番のたびに MetaDO へ尋ねずに済む。 */
class RowidBlocks {
  private readonly blocks = new Map<number, { next: bigint; end: bigint }>();
  private readonly pending = new Map<number, Promise<void>>();
  constructor(
    private readonly meta: MetaRpc,
    private readonly runtime: Runtime,
  ) {}

  /** floor より大きい未使用の値を 1 つ取る。 */
  async take(tableId: number, floor = 0n): Promise<bigint> {
    for (;;) {
      const block = this.blocks.get(tableId);
      const id = block && (block.next > floor ? block.next : floor + 1n);
      if (id !== undefined && id <= block!.end) {
        block!.next = id + 1n;
        return id;
      }
      await this.reserve(tableId, floor);
    }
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
  private reserve(tableId: number, floor: bigint): Promise<void> {
    let request = this.pending.get(tableId);
    if (!request) {
      request = this.meta
        .allocateRowidBlock(tableId, ROWID_BLOCK_SIZE, floor, this.runtime.uuid())
        .then(({ first, last }) => void this.blocks.set(tableId, { next: first, end: last }))
        .finally(() => this.pending.delete(tableId));
      this.pending.set(tableId, request);
    }
    return request;
  }
}

export interface WorkerCacheOptions {
  /** 借用の持ち主の名前。Worker ごとに違うこと。 */
  readonly workerId?: string;
  readonly catalogLeaseMs?: number;
}

export class WorkerCache {
  readonly catalog: CatalogLease;
  readonly routes: Copy<RegionDescriptor[]>;
  readonly rowids: RowidBlocks;
  private seen?: HlcBytes;

  constructor(meta: MetaRpc, runtime: Runtime, options: WorkerCacheOptions = {}) {
    const ttlMs = options.catalogLeaseMs ?? DEFAULT_CATALOG_LEASE_MS;
    if (!Number.isSafeInteger(ttlMs) || ttlMs < 1) throw RangeError("catalogLeaseMs");
    this.catalog = new CatalogLease(meta, runtime, options.workerId ?? runtime.uuid(), ttlMs);
    this.routes = new Copy(() => meta.routes());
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
}
