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
import { sleep, type Runtime } from "../runtime";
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

/** 尋ねた要求が取り消されたとみなして、待っていた文が代わりに尋ねるまでの時間 (ms)。返事が来るまで、続けて待つたびに倍にする。 */
export const CATALOG_ASK_PATIENCE_MS = 250;
/** 返事を待つ文が、手元の値を見直す間隔の上限 (ms)。1 ms から倍にしていく。 */
const MAX_CATALOG_WAIT_STEP_MS = 16;

/** 故障注入 (specs/q4b_catalog_lease.qnt の red の変種)。 */
export interface CatalogLeaseFaults {
  /** q4b_red_every_statement_asks: 借用が切れている間、全ての文が自分で尋ねる。 */
  readonly everyStatementAsks?: boolean;
  /** q4b_red_takeover_keeps_name: 返事の届いていない名義のまま尋ね直す。 */
  readonly takeoverKeepsName?: boolean;
  /** q4b_red_join_earlier_ask: 自分より先に出ていた問い合わせの返事も、新しいものとして受け取る。 */
  readonly joinEarlierAsk?: boolean;
  /** q4b_red_wait_forever: 尋ねた要求が取り消されても、代わりに尋ねない。 */
  readonly waitForever?: boolean;
  /** q4b_red_ask_after_failures: 失敗しか見ていない文が、諦める代わりに、順番を待たずに自分で尋ねる。 */
  readonly askAfterFailures?: boolean;
  /** q4b_red_keep_dropped_answer: drop が、借用だけを捨てて、共有する返事を残す。 */
  readonly keepDroppedAnswer?: boolean;
  /** q4b_red_expire_keeps_ask: 借用を返しても、飛んでいる問い合わせの返事を借用にする。 */
  readonly expireKeepsAsk?: boolean;
}

/**
 * 期限付きで借りたカタログ。新しい取引には、期限の内側にある版だけを渡す (specs/q4b_catalog_lease.qnt)。
 *
 * - 借用は MetaDO の行に覆われる: 手元の版 (held) は、同じ名義の行が期限まで守る。1 つの名義で返事を待つ問い合わせは
 *   1 つだけにし、返事の届いていない名義は二度と使わない。後から処理された問い合わせが、使っている版の行を書き換えないため。
 * - 尋ねる回数は、並行する文の数に比例しない: 尋ねるのは、返事を待つ相手がいないときだけ (obtain の 1 か所)。返事を待つ間、
 *   他の文は自分のタイマーで手元の値を見直す。Promise は共有しない (冒頭の不変条件)。自分より後に出た問い合わせの返事は、
 *   自分で尋ねたのと同じ新しさなので、借用にならなくても使える。これがないと、返事の届く前に次の文が尋ねて前の返事を
 *   無効にし、全ての文が MetaDO へ尋ね続けて止まる。
 * - 文に渡す版は、自分で尋ねた文にも、待っていた文にも、同じ条件で選ぶ (usable の 1 か所)。捨てた版は、誰にも渡さない。
 * - 誰も待ち続けない: 返事が遅ければ、待っていた文の 1 つが名義を替えて尋ね直す。尋ねた文が失敗すれば、待っていた文の 1 つが
 *   次に尋ねる。失敗しか見ないまま借用の期間が過ぎた文は、尋ねずに SQLITE_BUSY で終わる。MetaDO が断り続けている時に、
 *   待っていた全員が尋ねると、過負荷を長引かせる。
 */
class CatalogLease {
  private held?: { readonly catalog: CatalogSnapshot; readonly until: number };
  /** これまで観測した、または drop で下限とされた最大の schemaEpoch。 */
  private minEpoch = 0;
  /** drop で捨てた版の境と、それを上げた時までに出していた問い合わせの数。後から尋ねた答えは、境より古くても MetaDO の今の答え。 */
  private dropped = { below: 0, asked: 0 };
  /** 出した問い合わせの数。問い合わせの番号でもある。 */
  private asked = 0;
  /** 結末の分かった (返事か失敗が届いた、または返した名義で出した) 最も新しい問い合わせの番号。 */
  private settled = 0;
  /** 返事の届いた最も新しい問い合わせの番号と、その版。 */
  private answer?: { readonly seq: number; readonly catalog: CatalogSnapshot };
  /** 失敗した最も新しい問い合わせの番号。失敗の理由は尋ねた要求に固有のことがある (要求ごとの上限など) ので、分け合わない。 */
  private failed = 0;
  /** 最後の問い合わせの返事を待つのをやめる時刻と、次に待つ長さ。 */
  private overdueAt = 0;
  private patience = CATALOG_ASK_PATIENCE_MS;
  /** MetaDO に名乗る名義と、その名義で出した問い合わせの返事がまだ届いていない (この後に処理され得る) 印。 */
  private name: string;
  private open = false;
  constructor(
    private readonly meta: MetaRpc,
    private readonly runtime: Runtime,
    private readonly workerId: string,
    private readonly ttlMs: number,
    private readonly faults: CatalogLeaseFaults = {},
  ) {
    this.name = workerId;
  }

  /** 期限の内側で持っている版の epoch。 */
  heldEpoch(): number | undefined {
    return this.held && this.runtime.now() < this.held.until ? this.held.catalog.schemaEpoch : undefined;
  }
  /** 借りている版。なければ借り直す。 */
  async get(): Promise<CatalogSnapshot> {
    return this.obtain(true);
  }
  /** 呼んだ時より後に MetaDO が答えた版。DDL と、断られた後の束縛のやり直しが使う。 */
  async reload(): Promise<CatalogSnapshot> {
    return this.obtain(false);
  }
  /**
   * 手元の版を新しくするだけで、答えは使わない。DDL が確定した、または断られた後に呼ぶ。文の成否はもう決まっているので、取り直せ
   * なくても失敗にしない: reload は失敗しても古い借用を手放しており、次の文が借り直す。
   */
  async catchUp(): Promise<void> {
    await this.reload().catch(() => undefined);
  }

  private async obtain(leased: boolean): Promise<CatalogSnapshot> {
    const { runtime, faults } = this;
    const from = this.asked;
    const giveUpAt = runtime.now() + this.ttlMs;
    if (faults.everyStatementAsks && !(leased && this.heldEpoch() !== undefined)) await this.ask();
    for (let step = 1; ; step = Math.min(step * 2, MAX_CATALOG_WAIT_STEP_MS)) {
      if (leased && this.heldEpoch() !== undefined) return this.held!.catalog;
      const got = this.usable(from);
      if (got) return got;
      const hopeless = this.failed > from && runtime.now() >= giveUpAt;
      if (hopeless && !faults.askAfterFailures)
        throw new SqlError("schema unavailable: DinfMeta keeps failing; retry", "SQLITE_BUSY");
      const wait = hopeless ? 0 : this.awaitMs();
      if (wait <= 0) await this.ask();
      else await sleep(runtime, Math.min(step, wait));
    }
  }
  /**
   * from より後に尋ねた答え。drop より前に尋ねた、捨てた版は渡さない。drop の後に尋ねてもその版が返るのは、Region への適用が
   * 公開より先に進んでいる間だけで、それは渡す (尋ね直しても変わらない。使えば Region が断り、呼んだ側が公開を進める)。
   */
  private usable(from: number): CatalogSnapshot | undefined {
    const { answer, dropped, faults } = this;
    if (!answer || answer.seq < from || (answer.seq === from && !faults.joinEarlierAsk)) return undefined;
    if (answer.seq <= dropped.asked && answer.catalog.schemaEpoch < dropped.below && !faults.keepDroppedAnswer) return undefined;
    return answer.catalog;
  }
  /** まだ誰も使っていない名義。 */
  private freshName(): string {
    return `${this.workerId}/${this.runtime.uuid()}`;
  }
  /** 出ている問い合わせの返事を、あとどれだけ待ってよいか。待つ相手がなければ 0。 */
  private awaitMs(): number {
    if (this.asked <= this.settled) return 0;
    return this.faults.waitForever ? Infinity : this.overdueAt - this.runtime.now();
  }

  /**
   * 自分の要求の中で尋ね、答えを answer と held に置く。失敗は、尋ねた文にそのまま返す。
   * MetaDO は返事が届く前にこの名義の行を新しい版へ書き換えるので、尋ねる前に手元の版を手放す。
   * 期限は尋ねる前の時刻から測る。MetaDO が受けてから測る期限より必ず先に切れ、時計が合っている必要はない。
   */
  private async ask(): Promise<void> {
    const { runtime, ttlMs, faults } = this;
    const now = runtime.now();
    const seq = ++this.asked;
    this.held = undefined;
    if (this.open && !faults.everyStatementAsks && !faults.takeoverKeepsName) this.name = this.freshName();
    this.open = true;
    this.overdueAt = now + this.patience;
    this.patience = Math.min(this.patience * 2, Math.max(ttlMs, CATALOG_ASK_PATIENCE_MS));
    let catalog: CatalogSnapshot;
    try {
      catalog = await this.meta.getCatalog({ workerId: this.name, ttlMs });
    } catch (e) {
      this.settled = Math.max(this.settled, seq);
      this.failed = Math.max(this.failed, seq);
      throw e;
    }
    this.settled = Math.max(this.settled, seq);
    this.patience = CATALOG_ASK_PATIENCE_MS;
    if (seq > (this.answer?.seq ?? 0)) this.answer = { seq, catalog };
    // 後から別の問い合わせを出したか、借用を返していれば、この返事は借用にしない。
    if (seq === this.asked && this.open) {
      this.open = false;
      if (catalog.schemaEpoch >= this.minEpoch && runtime.now() < now + ttlMs) this.held = { catalog, until: now + ttlMs };
    }
    if (catalog.schemaEpoch > this.minEpoch) this.minEpoch = catalog.schemaEpoch;
  }

  /** 借用を期限前に返す。しばらく使わない Worker が、オンライン DDL を期限まで待たせずに済む。次の get は借り直す。 */
  async expire(): Promise<void> {
    const { name } = this;
    this.held = undefined;
    if (!this.faults.expireKeepsAsk) {
      // 返した名義は二度と使わない。飛んでいる問い合わせの返事は、行が消えた後に届くかもしれないので、借用にしない。
      this.name = this.freshName();
      this.settled = ++this.asked;
      this.open = false;
    }
    await this.meta.expireCatalogLease(name);
  }
  /** minEpoch より前の版を、借用からも、待っている文に渡す答えからも捨てる。飛んでいる問い合わせが運んできても同じ。 */
  drop(minEpoch: number) {
    if (minEpoch > this.minEpoch) this.minEpoch = minEpoch;
    if (minEpoch > this.dropped.below) this.dropped = { below: minEpoch, asked: this.asked };
    if (this.held && this.held.catalog.schemaEpoch < minEpoch) this.held = undefined;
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
   * `after` は、まだ取っていないが使うと見込んだ値の最大。見積りをその次から始める。
   *
   * 見積る文は、実行されるとは限らない (前の文が失敗する、条件で飛ばされる)。だから、文の書いた値で MetaDO の位置を進めては
   * ならない: `INT64_MAX` に近い明示値の先を予約すると、その文が走らなくても、以後の自動採番が全部失敗する。明示値が範囲の先に
   * あれば、予約せずに、その次から始まる範囲を見込む (`take` が予約すれば、そうなる)。予約するのは、範囲を 1 つも持たないときの、
   * 次の範囲だけである (値の飛びは、どの Worker の予約でも起きる)。
   */
  async peekSequence(tableId: number, steps: readonly (bigint | null)[], initialFloor = 0n, limit = INT64_MAX, after = 0n): Promise<bigint[]> {
    if (!steps.some((s) => s === null)) return [];
    if (!this.blocks.has(tableId)) await this.reserve(tableId, 0n).catch(() => {});
    const block = this.blocks.get(tableId);
    if (!block) return [];
    const out: bigint[] = [];
    let simNext = block.next;
    let simEnd = block.end;
    let simFloor = initialFloor > after ? initialFloor : after;
    for (const step of steps) {
      if (step !== null) {
        if (step > simFloor) simFloor = step;
        continue;
      }
      if (simFloor >= limit) break;
      if (simFloor > simEnd) [simNext, simEnd] = [simFloor + 1n, simFloor + BigInt(ROWID_BLOCK_SIZE)];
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
  readonly faults?: CatalogLeaseFaults;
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
    this.catalog = new CatalogLease(meta, runtime, options.workerId ?? runtime.uuid(), ttlMs, options.faults);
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
