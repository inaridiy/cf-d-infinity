// Worker が手元に持つ MetaDO の写し (カタログ・経路・rowid の範囲) と、この Worker が見た最も新しい時刻。
//
// 同じ Worker の全セッションで 1 つを使い回す。写しは古くてよい。経路と epoch は Region が要求ごとに確かめ、
// 合わなければ NotOwnerError か StaleSchemaError で断るので、断られたときだけ取り直す。

import type { CatalogSnapshot, RegionDescriptor } from "../contracts/phase1";
import { compareHlc, type HlcBytes } from "../hlc";
import { SqlError } from "../errors";
import type { MetaRpc } from "../meta/meta-kernel";
import type { Runtime } from "../runtime";
import { INT64_MAX } from "../value";

/** 自動採番のために 1 回で予約する rowid の数。 */
export const ROWID_BLOCK_SIZE = 1024;

/** MetaDO の値 1 つの写し。 */
class Copy<T> {
  private value?: T;
  private loading?: Promise<T>;
  constructor(
    private readonly fetch: () => Promise<T>,
    private readonly newer: (next: T, current: T) => boolean = () => true,
  ) {}

  async get(): Promise<T> {
    return this.value ?? this.loading ?? this.reload();
  }
  /** stale が断られた。他の取引が先に取り直した値か、取り直している途中の問い合わせがあれば、それを使う。 */
  async renew(stale: T): Promise<T> {
    return this.value && this.value !== stale ? this.value : (this.loading ?? this.reload());
  }
  /** 必ず新しく尋ねる。 */
  reload(): Promise<T> {
    const request = this.fetch().then((value) => this.set(value));
    this.loading = request;
    const done = () => {
      if (this.loading === request) this.loading = undefined;
    };
    request.then(done, done);
    return request;
  }
  set(value: T): T {
    if (!this.value || this.newer(value, this.value)) this.value = value;
    return value;
  }
  /** 古い値を捨てる。飛んでいる問い合わせも、古くなる前の値を運んでいることがあるので、次の get は待たずに尋ね直す。 */
  drop(isStale: (value: T) => boolean) {
    if (this.value && !isStale(this.value)) return;
    this.value = this.loading = undefined;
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

export class WorkerCache {
  readonly catalog: Copy<CatalogSnapshot>;
  readonly routes: Copy<RegionDescriptor[]>;
  readonly rowids: RowidBlocks;
  private seen?: HlcBytes;

  constructor(meta: MetaRpc, runtime: Runtime) {
    this.catalog = new Copy(
      () => meta.getCatalog(),
      (next, current) => next.schemaEpoch >= current.schemaEpoch,
    );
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
