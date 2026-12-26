import { DEFAULT_BATCH_SIZE, type Batch } from "../batch";
import {
  bytesToHex,
  compareBytes,
  decodeDataKeyHeader,
  decodeKeyValue,
  encodeDataRowKey,
  isOverflowKey,
  isPureOverflowSpan,
  MAX_ROWID_SEQ,
  nextKeyAfter,
  placesRowsByRowid,
  rowidOf,
  rowidSeq,
  slotOf,
} from "../codec/key";
import { rowKeyOfKeyEntry } from "../codec/index-entry";
import { uuidToBytes16 } from "../codec/toast";
import type {
  CatalogDdlMutation,
  CatalogSnapshot,
  CoprocessorExecResult,
  CoprocessorPlanBase,
  KeySpan,
  KeyFollow,
  KindFilter,
  KvEntry,
  RegionDescriptor,
  RowidStep,
  TxnBehavior,
  TxnClient,
  TxnHandle,
  WriteOp,
} from "../contracts/phase1";
import { FOLLOW_BATCH_KEYS } from "../contracts/phase1";
import { CommitOutcomeUnknownError, ConflictError, NotOwnerError, ResourceLimitError, RetryableSplitError, SqlError, StaleSchemaError } from "../errors";
import { uvarintSize } from "../codec/row";
import {
  compareHlc,
  decodeHlc,
  DEFAULT_MAX_CLOCK_OFFSET_MS,
  encodeHlc,
  hlcZero,
  nextHlcAfter,
  uncertaintyLimit,
  type HlcBytes,
} from "../hlc";
import { header, verifyAddedColumn, stagedIndexWrites, tableSpans, wholeSpace } from "../meta/ddl-kv";
import { ReadSet, normalize as normalizeSpans } from "./read-set";
import type { MetaRpc, StagedCatalog } from "../meta/meta-kernel";
import { isOnlineDdl, OnlineDdlCoordinator, type DdlFaults } from "../meta/online-ddl";
import {
  COMMIT_RETRY_BUDGET_MS,
  DEFAULT_SCAN_BYTES,
  point,
  type CommitRequest,
  type ReadResult,
  type RegionRpc,
  type Snapshot,
} from "../region/region-kernel";
import type { AdvisoryLockHint } from "../region/volatile-lock";
import { sleep, type Runtime } from "../runtime";
import { MAX_REGION_COMMIT_BYTES, MAX_SINGLE_KV_OP_BYTES } from "../storage/backend";
import { encodedWriteOpBytes, inSpan as contains } from "../storage/mvcc-store";
import { StagedWrites } from "./staged-writes";
import { sqlInt } from "../value";
import {
  assertReroutable,
  clip,
  drainPool,
  isSingleWriterTxId,
  maxTs,
  MAX_REGION_CONCURRENCY,
  pushToResolve,
  rerouteDelayMs,
  SW_TX_PREFIX,
} from "./fan-out";
import type { TxRpc } from "./txdo";
import { WorkerCache } from "./worker-cache";

export interface TxnFaults {
  /** Q2: 不確実性窓を調べず、最初の readTs のまま読む。 */
  skipUncertaintyRefresh?: boolean;
  /** Q2: 窓の上端に readTs の論理部をそのまま残す。 */
  windowIgnoresLogical?: boolean;
  /** Q9: 取引の中の DDL の確定で、読んだ区間を検証しない。 */
  lostConcurrentWrite?: boolean;
  /** Q2b: Single-Writer の prepareSingleWriter に、読取先で観測した最大時計を渡さない。 */
  swIgnoresObservedClock?: boolean;
  /** Q2d: 複数キーの揮発ロックを正規キー昇順に並べず要求順のまま取得する (デッドロック反例用)。 */
  lockUnorderedAcquire?: boolean;
  /** 規則 5: 主キーの順に読んで上位 n 件で止まった読取 (KeyOrderReadBound) の範囲を、読取集合に載せない。 */
  keyOrderReadsUnrecorded?: boolean;
  /** 規則 5: 同じ読取の範囲を、答えを決めた最後の行の手前までしか載せない (1 行足りない)。 */
  keyOrderReadsShort?: boolean;
  /** 規則 5: 点読取 (getPoint / batchGet) で渡した値のキーを、読取集合に載せない。 */
  pointReadsUnrecorded?: boolean;
  /** 規則 5: 項目と一緒に読んだ行 (batchGet の follow) のキーを、読取集合に載せない (その値で答えた読取も載せない)。 */
  followedRowsUnrecorded?: boolean;
  /**
   * I5: 宣言した主キーの索引の項目の削除を書かない (行を消しても、鍵の列を書き換えても、古い項目が残る)。消した行の項目は
   * 指す行がないので答えには現れず、鍵の空間を直接読む照合 (test/sim/ddl-oracles.ts の indexDiff) だけが見つける。
   */
  keyEntryDeleteLost?: boolean;
  /** 規則 5: 取引が覚えていた値で答えた点読取を、読取集合に載せない (先読みした値は、最初に読んだときには載せていない)。 */
  cachedPointReadsUnrecorded?: boolean;
  /**
   * 不変条件 (自分の書込を読む): 点読取が、自分の未確定の書込より先に、覚えていた値を見る。読んでから書いた鍵や、先読みした鍵を
   * 書いた後で読むと、書く前の値で答える。
   */
  cacheBeforeOwnWrites?: boolean;
  /**
   * 規則 5: 読んだ区間を広げるときに、端を落とす (広げた区間が、並びの最後の区間を覆わない)。その区間への書込を、確定の検証が
   * 見落とす。
   */
  widenedReadsShort?: boolean;
}

export interface TxnServices {
  readonly runtime: Runtime;
  readonly rpc: RegionRpc;
  readonly meta: MetaRpc;
  readonly tx: TxRpc;
  readonly maxBatchRows?: number;
  readonly intentTtlMs?: number;
  /** batchGet が 1 回の RPC で 1 つの Region に送るキーの上限 (DO の SQLite の仕事を抑える)。既定 256。応答の大きさは Region が抑える。 */
  readonly batchGetChunkSize?: number;
  /**
   * 1 つの文が同時に待つ Region RPC の上限 (batchGet と Coprocessor)。既定 4、最大 4。
   * Worker の同時外向き接続は 6 本までなので、MetaDO・TxDO への問い合わせの分を残す。
   */
  readonly coprocessorConcurrency?: number;
  /** MetaDO の写し。同じ Worker のクライアントどうしで共有する。省けばこのクライアントだけの写しを持つ。 */
  readonly cache?: WorkerCache;
  /** 不確実性窓の幅 (ms)。Region 間の物理時計のずれに、HLC が物理時計より先に進む幅を足したもの以上にする。 */
  readonly maxClockOffsetMs?: number;
  /** 読取が、未決定の書込の決着を待つ時間の上限 (ms)。intent の期限の半分を超えない。 */
  readonly readWaitBudgetMs?: number;
  /** true のとき取引内点読取キャッシュ (pointCache) を無効化する (再読取検証・テスト用)。 */
  readonly disablePointCache?: boolean;
  /** 取引が持つ、読んだ区間の上限 (read-set.ts の MAX_READ_SPANS)。超えたら区間を広げる。試験が小さくして、広げる道を通す。 */
  readonly maxReadSpans?: number;
  readonly faults?: TxnFaults & DdlFaults;
}

export const DEFAULT_BATCH_GET_CHUNK_SIZE = 256;
const DEFAULT_INTENT_TTL_MS = 30_000;
const DEFAULT_READ_WAIT_BUDGET_MS = 5_000;
const MAX_READ_WAIT_STEP_MS = 32;
/** 1 つの Region の書込がこれを超えたら、取引が作った表の行を、この大きさの束に分けて確定の前に書く。WAL の上限より十分小さい。 */
const STAGE_BATCH_BYTES = 1 << 20;
/** 取引内点読取キャッシュの上限 (合計 1 MiB・1,024 件・単一値 64 KiB 超は対象外)。 */
const MAX_POINT_CACHE_BYTES = 1 << 20;
const MAX_POINT_CACHE_ENTRIES = 1_024;
/** follow で読んだ行の置き場の上限。行を引く 1 回の束 (1,024 行まで) と、先に読んだ follow の 1 回分 (FOLLOW_BATCH_KEYS) が収まる数。 */
const MAX_FOLLOWED_ROWS = 2_048;
const MAX_FOLLOWED_BYTES = 4 << 20;
const MAX_POINT_CACHE_VALUE_BYTES = 64 * 1024;

const normalize = (spans: readonly KeySpan[]) => normalizeSpans(spans, wholeSpace);
function isDefinitelyNotCommitted(e: unknown): boolean {
  return (
    (e instanceof SqlError && !(e instanceof CommitOutcomeUnknownError)) ||
    e instanceof StaleSchemaError ||
    e instanceof RangeError ||
    e instanceof TypeError
  );
}

function covers(outer: KeySpan, inner: KeySpan) {
  return compareBytes(outer.startKey, inner.startKey) <= 0 && compareBytes(inner.endKey, outer.endKey) <= 0;
}

export class DistributedTxnClient implements TxnClient {
  private readonly cache: WorkerCache;
  private readonly onlineDdl: OnlineDdlCoordinator;

  constructor(private readonly services: TxnServices) {
    const size = services.maxBatchRows ?? DEFAULT_BATCH_SIZE;
    if (!Number.isSafeInteger(size) || size < 1) throw RangeError("maxBatchRows");
    const chunk = services.batchGetChunkSize ?? DEFAULT_BATCH_GET_CHUNK_SIZE;
    if (!Number.isSafeInteger(chunk) || chunk < 1) throw RangeError("batchGetChunkSize");
    const concurrency = services.coprocessorConcurrency ?? MAX_REGION_CONCURRENCY;
    if (!Number.isSafeInteger(concurrency) || concurrency < 1 || concurrency > MAX_REGION_CONCURRENCY)
      throw RangeError("coprocessorConcurrency");
    const offset = services.maxClockOffsetMs ?? DEFAULT_MAX_CLOCK_OFFSET_MS;
    if (!Number.isSafeInteger(offset) || offset < 0) throw RangeError("maxClockOffsetMs");
    this.cache = services.cache ?? new WorkerCache(services.meta, services.runtime);
    this.onlineDdl = new OnlineDdlCoordinator(services, this.cache);
  }
  get runtime(): Runtime {
    return this.services.runtime;
  }
  /** Worker の写しを返す。古ければ Region が断るので、正しさは損なわない。 */
  async getCatalog(opts: { fresh?: boolean } = {}) {
    return opts.fresh ? this.cache.catalog.reload() : this.cache.catalog.get();
  }

  // 写しが温まっていれば RPC を 1 つも送らない。読取時刻は、最初に触れた Region がその RPC の中で決める。
  async begin(
    opts: { readOnly?: boolean; minReadTs?: HlcBytes; behavior?: TxnBehavior; lockKeys?: readonly Uint8Array[] } = {},
  ): Promise<TxnHandle> {
    return this.open(opts.readOnly ?? false, opts.minReadTs, opts.lockKeys);
  }
  private async open(readOnly: boolean, minReadTs?: HlcBytes, lockKeys?: readonly Uint8Array[]) {
    const { cache } = this;
    const [catalog, initialRoutes] = await Promise.all([cache.catalog.get(), cache.routes.get()]);
    let routes = initialRoutes;
    let lockFloor: HlcBytes | undefined;
    let preLocks: PreAcquiredLocks | undefined;
    if (!readOnly && lockKeys && lockKeys.length > 0) {
      // 重複キーを除き、正常系は正規バイト昇順 (K1 < K2) で取得してデッドロックを構造的に防ぐ (Q2d)。
      const seen = new Set<string>();
      const uniqueKeys: Uint8Array[] = [];
      for (const k of lockKeys) {
        if (!contains(wholeSpace, k)) continue;
        const hex = bytesToHex(k);
        if (seen.has(hex)) continue;
        seen.add(hex);
        uniqueKeys.push(k.slice());
      }
      if (!this.services.faults?.lockUnorderedAcquire) {
        uniqueKeys.sort(compareBytes);
      }
      if (uniqueKeys.length > 0) {
        const ownerId = this.services.runtime.uuid();
        const lockedRegions = new Set<string>();
        const lockedKeys = new Set<string>();
        let maxLockedKey: Uint8Array | undefined;
        try {
          for (const key of uniqueKeys) {
            for (let attempt = 0; ; attempt++) {
              const r = routes.find((rt) => contains(rt.span, key));
              if (!r) break;
              try {
                const res = await this.services.rpc(r.regionId, "acquireVolatileLock", {
                  routeEpoch: r.routeEpoch,
                  schemaEpoch: catalog.schemaEpoch,
                  key,
                  ownerId,
                });
                if (res.granted) {
                  lockedRegions.add(r.regionId);
                  lockedKeys.add(bytesToHex(key));
                  if (!maxLockedKey || compareBytes(key, maxLockedKey) > 0) maxLockedKey = key.slice();
                  if (res.lockFloorTs && (!lockFloor || compareHlc(res.lockFloorTs, lockFloor) > 0)) {
                    lockFloor = res.lockFloorTs;
                  }
                }
                break;
              } catch (e) {
                if (e instanceof NotOwnerError || e instanceof RetryableSplitError) {
                  assertReroutable(e, attempt);
                  routes = await cache.routes.renew(routes);
                  await sleep(this.services.runtime, rerouteDelayMs(e, attempt, this.services.runtime));
                  continue;
                }
                // StaleSchemaError 等は助言ロック取得を諦め、後続の通常読取・再束縛へ委ねる。
                break;
              }
            }
          }
        } catch (e) {
          await Promise.all(
            [...lockedRegions].map((rid) =>
              this.services.rpc(rid, "releaseVolatileLocks", { ownerId }).catch(() => {}),
            ),
          );
          throw e;
        }
        preLocks = { ownerId, lockedRegions, lockedKeys, maxLockedKey };
      }
    }
    const known = [minReadTs, cache.observedTs, lockFloor].filter((ts) => ts !== undefined);
    const floor = known.length ? maxTs(known) : undefined;
    return new DistributedTxnHandle(this.services, cache, this.onlineDdl, catalog, routes, floor, readOnly, preLocks);
  }

  /**
   * 索引の作成と削除は、書込を止めずに F1 の段階で進める。それ以外は全 Region の予約と排他にし、1 つの epoch で切り替える
   * (Q7)。取引の中の DDL は TxnHandle.stageDdl が受ける。
   */
  async executeDdl(op: CatalogDdlMutation, opts: { readonly requestId?: string } = {}): Promise<CatalogSnapshot> {
    if (isOnlineDdl(op)) return this.onlineDdl.execute(op, opts.requestId);
    // 既にある行を確かめる変更は、行を読む取引の中の DDL として行い、読んだ行と一緒に確定時に検証する (Q9)。
    if (op.kind === "add_column" && op.verifyRows) {
      const tx = await this.begin();
      try {
        await tx.stageDdl(op);
        await tx.commit();
      } finally {
        await tx.rollback();
      }
      return this.cache.catalog.reload();
    }
    // DDL は 1 度に 1 つ。進行中のオンライン DDL は、その協調側が生きているかに依らず、終わらせてから始める。
    await this.onlineDdl.finishJobs();
    // カタログの変更は最新の版に対して計画する。古い写しから始めても断られるだけなので、先に取り直す。
    await this.cache.catalog.reload();
    const handle = await this.open(false);
    try {
      const plan = await this.services.meta.planDdl(op, handle.catalog.schemaEpoch);
      if (!plan) return handle.catalog;
      await handle.commitDdl(plan.candidate);
      // 手元で作った版は借用にならないので、公開された版を借り直す。
      const catalog = await this.cache.catalog.reload();
      // 落とした表はもう誰にも見えず、DROP は確定している。掃除が途中で失敗しても文は成功で、残りは MetaDO の記録から続ける。
      if (op.kind === "drop_table") await this.onlineDdl.sweepDroppedTables().catch(() => {});
      return catalog;
    } finally {
      await handle.rollback();
    }
  }
  /** 協調側が途中で消えたオンライン DDL か、落とした表の掃除があれば、続きを終わらせる。 */
  recoverOnlineDdl() {
    return this.onlineDdl.recover();
  }
  /** recoverOnlineDdl の仕事を 1 回分だけ進める。アラームから done になるまで呼べば、1 回の実行の RPC 数を抑えられる。 */
  stepOnlineDdl(maxPages: number) {
    return this.onlineDdl.step(maxPages);
  }
}

type Blocked =
  | Extract<ReadResult<never>, { status: "blocked_by_intent" }>
  | Extract<Awaited<ReturnType<MetaRpc["reserveDdl"]>>, { ok: false }>;
type Reply = { ok: true } | { status: "ok" } | Blocked;
type ReadOptions = { recordReadSpan?: boolean; follow?: KeyFollow; only?: KindFilter };
/** batchGet の指定 (contracts/phase1.ts の TxnHandle.batchGet)。 */
type PointReadOptions = NonNullable<Parameters<TxnHandle["batchGet"]>[1]>;
type Participant = { regionId: string; req: Omit<CommitRequest, "txId"> };
/** bytes は、読む前に分かっている値の大きさ (batchGet の sizes)。 */
type Wanted = { key: Uint8Array; at: number[]; bytes: number; ride?: boolean };
/** 取引の中の DDL のために TxDO と MetaDO に持つ予約 (Q9)。期限の他は、延長のたびに同じ登録を送り直すために覚える。 */
interface SchemaHold {
  readonly txId: string;
  readonly readTs: HlcBytes;
  readonly regionIds: readonly string[];
  expiresAtMs: number;
  renewing?: Promise<void>;
}
interface PreAcquiredLocks {
  readonly ownerId: string;
  readonly lockedRegions: Set<string>;
  readonly lockedKeys: Set<string>;
  readonly maxLockedKey?: Uint8Array;
}
/** 読取・refresh の複数回 blocked_by_intent 再試行をまたいで待機予算と unknown 再試行回数を共有する状態 (Q2c)。 */
interface ResolveWaitState {
  giveUpAt?: number;
  readonly unknownSeen: Map<string, number>;
  unknownStep: number;
}
/** 読取 1 件の宛先。met は、この区間の不確実性窓を調べ終えたこと。 */
interface Target {
  r: RegionDescriptor;
  met: boolean;
  /**
   * 読む値から、さらに読むキーが決まる読取 (batchGet の follow)。そのキーの窓は、送るたびに Region が調べ直す: 予約に阻まれて
   * 送り直した読取は、前の応答で調べた窓が、今度引くキーの窓とは限らない。
   */
  follows?: boolean;
}
/** 同じ Region に送る点読取の束。at は values を読んだ readTs。 */
interface Bundle extends Target {
  items: Wanted[];
  attempt: number;
  values?: (Uint8Array | null)[];
  /** follow で一緒に読んだ行 (values と同じ並び。行がその Region になければ null)。 */
  rows?: (KvEntry | null)[];
  at?: HlcBytes;
}
/** 走査のうち 1 つの Region が受け持つ残り。got は手元にあってまだ渡していない 1 ページで、at に読んだもの。 */
interface Part<T> extends Target {
  spans: KeySpan[];
  resumeKey: Uint8Array | null;
  attempt: number;
  /** この区間の行を呼出元に渡し始めた。 */
  given: boolean;
  got?: { page: T } | { rerouted: true } | { error: unknown };
  at?: HlcBytes;
  next?: Promise<void>;
  /** これまでに呼出元へ渡したページの数 (ページを段々大きくする走査が使う)。 */
  pagesRead?: number;
}

/**
 * 1 取引のハンドル (Q2)。
 *
 * - readTs は最初に触れた Region が決め、同時に不確実性窓の上端を固定する。他の Region に初めて触れる読取は窓を調べ、
 *   窓の中に版があれば、開始前に OK を返した確定かもしれないので、readTs をその版まで引き上げてから読み直す。
 * - 引き上げる前に、呼出元に渡した全ての区間がその時刻でも同じ値になることを確かめる (Read-Refresh)。まだ渡して
 *   いない値は検証せずに読み直す。変わっていた値を既に渡していれば、取引を競合で終える。
 * - 窓を調べるのは、区間ごとに初めて触れた 1 回だけでよい。その後に現れる版は、開始前に OK を返した確定ではない。
 *
 * 取引の中の DDL (Q9)。
 *
 * - 最初の DDL で TxDO に全 Region を参加者として登録し、それから MetaDO の pending_ddl を取る。どちらも確定か中止が全 Region に
 *   行き渡るまで放さない。動いている間は期限を延ばし、持ち主が消えれば TxDO が中止を配って放す。
 * - DDL は手元の版 (staged) だけを変える。以後の文はそれで名前を引き、他の取引は公開中の版を使い続ける。Region には、
 *   確定するまで、公開中の版の epoch を名乗る。
 * - この取引が作った表の中身は、確定を始めるまで手元の書込バッファにしかない。読取は RPC を送らずに答え、検証もしない。
 * - 確定は Q7 の非オンライン DDL と同じ 2PC で、読んだ区間を全て検証し、行の書込とカタログの公開を 1 つの決定で行う。1 つの
 *   Region に書く量が WAL の 1 バッチを超える分は、作った表の行に限り、決定の前に分けて書く。まだ誰も tableId を知らない。
 */
class DistributedTxnHandle implements TxnHandle {
  private readonly writes: WriteOp[] = [];
  /** writes のうち、キーごとに最後のもの。 */
  private lastWrite = new StagedWrites();
  /** 呼出元に値を渡した区間。確定時に検証する。増えたらまとめ、上限を超えたら広げる (read-set.ts)。 */
  private readonly reads: ReadSet;
  /** 同じく値を渡したが、確定時の検証を求められていない区間。不確実性窓の読み直しが検証する。 */
  private readonly unrecorded: ReadSet;
  private readonly maxWrittenRowid = new Map<number, bigint>();
  private closed = false;

  private routes: RegionDescriptor[];
  /** 現在の readTs と、最初の readTs で決めた不確実性窓の上端。どの Region にも触れていなければ undefined。 */
  private ts?: HlcBytes;
  private limit?: HlcBytes;
  /** 初めて触れた時点の Region の時計。それより後の確定は取引の開始より後なので、以後の窓をここで打ち切る。 */
  private readonly clocks = new Map<string, HlcBytes>();
  /** この取引が読取先で観測した HLC の最大値。Single-Writer の commitTs が先行確定を下回らないよう下限に渡す (Q2b)。 */
  private maxSeenClock?: HlcBytes;
  /** readTs を決めるか引き上げる間だけ閉じる。その間は、新しい読取も値の受け渡しも始めない。 */
  private gate?: Promise<void>;
  /** allocateRowid が最後に空きを確かめたキー。直後の主キーの検査に同じ RPC を送らないために覚える。 */
  private vacant?: string;
  /**
   * この取引が点読取 (getPoint / batchGet) で読んだキーと値。同じキーの 2 回目からは RPC を送らずに答える。持つのはここだけ。
   *
   * - 取引は 1 つの readTs で読むので、読んだキーの値は取引が終わるまで変わらない。自分の書込は `lastWrite` が先に答える。
   * - 載っているキーは、必ず読取集合 (`reads`) か、検証を求められていない読取 (`unrecorded`) に入っている。覚えた値で答える
   *   ときも読取集合に載せる (readCachedPoint) ので、覚えることで読取集合が減ることはない。
   * - readTs が動くのは不確実性窓の読み直し (raise) だけ。渡した全ての区間が新しい時刻でも同じ値だと確かめてから動かし、
   *   そのとき全部捨てる。確かめられなければ取引は ConflictError で終わる。やり直し (単位の再実行) は新しいハンドルで始まる。
   * - 大きさに上限がある (MAX_POINT_CACHE_*)。捨てたキーは、次に読むときに RPC を送るだけで、読取集合には残っている。
   */
  private readonly pointCache = new Map<string, { readonly value: Uint8Array | null; recorded: boolean }>();
  private pointCacheBytes = 0;
  /**
   * batchGet の follow が、項目と一緒に読んだ行。行のキーを読む次の読取が、ここから取って pointCache に移す。
   *
   * pointCache とは別に持つ: 行は項目より後に読まれるので、同じ置き場に入れると、数百行を一度に引く読取では、行が読まれる前に
   * 後の束の項目に追い出される。ここは読まれるまで持ち、上限 (MAX_FOLLOWED_*) を超えたら古い順に捨てる。捨てた行は、次に読む
   * ときに RPC を送るだけである。規則は pointCache と同じ: 載っているキーは読取集合か `unrecorded` に入っていて、readTs が
   * 動けば全部捨てる。
   */
  private readonly followedRows = new Map<string, { readonly value: Uint8Array; readonly recorded: boolean }>();
  private followedBytes = 0;

  private hold?: SchemaHold;
  private staged?: StagedCatalog;
  /**
   * 実行した DDL の位置と、その前の手元の版。版はカタログの全体なので、戻れる SAVEPOINT が直前の DDL との間にあるときだけ持つ
   * (`merged` は持たないもの)。全ての DDL で持つと、多くの表を 1 つの取引で作るときに、表の数の 2 乗でメモリを使う。
   */
  private readonly ddlLog: { readonly at: number; before: StagedCatalog | undefined; merged: boolean }[] = [];
  /** 戻ることのある SAVEPOINT の位置。小さい順に並ぶ。 */
  private readonly marks: number[] = [];
  /** この取引が作った表の全区間。確定まで、この取引の他には誰も読み書きしない。 */
  private readonly created: KeySpan[] = [];
  /** この取引が Region DO 上に保持する揮発ロックの所有者 ID・保持 Region・保持キー・最大キー (Q2d)。 */
  private readonly lockOwnerId: string;
  private readonly lockedRegions: Set<string>;
  private readonly lockedKeys: Set<string>;
  private maxLockedKey?: Uint8Array;
  /** 1 取引内の並行 getPoint / batchGet による相乗りロック取得を直列化するゲート (Q2d)。 */
  private lockGate?: Promise<void>;

  constructor(
    private readonly services: TxnServices,
    private readonly cache: WorkerCache,
    private readonly onlineDdl: OnlineDdlCoordinator,
    private published: CatalogSnapshot,
    private routeCopy: RegionDescriptor[],
    private readonly floor: HlcBytes | undefined,
    readonly readOnly: boolean,
    preLocks?: PreAcquiredLocks,
  ) {
    this.routes = routeCopy;
    const readSet = () =>
      new ReadSet({
        max: services.maxReadSpans,
        whole: wholeSpace,
        borders: () => this.routes.map((r) => r.span.startKey).sort(compareBytes),
        widenShort: services.faults?.widenedReadsShort,
      });
    this.reads = readSet();
    this.unrecorded = readSet();
    this.lockOwnerId = preLocks?.ownerId ?? services.runtime.uuid();
    this.lockedRegions = preLocks?.lockedRegions ?? new Set();
    this.lockedKeys = preLocks?.lockedKeys ?? new Set();
    this.maxLockedKey = preLocks?.maxLockedKey;
  }

  /** どの Region にも触れていない間は、これから決まる readTs の下限を返す。 */
  get readTs(): HlcBytes {
    return this.ts ?? this.floor ?? hlcZero;
  }
  get catalog(): CatalogSnapshot {
    return this.staged?.catalog ?? this.published;
  }

  private checkOpen() {
    if (this.closed) throw new SqlError("transaction is closed");
  }
  private epochs(r: RegionDescriptor) {
    return { routeEpoch: r.routeEpoch, schemaEpoch: this.published.schemaEpoch };
  }
  recordReads(spans: readonly KeySpan[], lastRowAt?: "start" | "end") {
    this.checkOpen();
    const { faults } = this.services;
    if (faults?.keyOrderReadsUnrecorded) return;
    const short = (s: KeySpan): KeySpan =>
      lastRowAt === "end" ? { startKey: s.startKey, endKey: s.endKey.subarray(0, -1) } : { startKey: nextKeyAfter(s.startKey), endKey: s.endKey };
    const kept = faults?.keyOrderReadsShort && lastRowAt ? spans.map(short).filter((s) => compareBytes(s.startKey, s.endKey) < 0) : spans;
    this.handOver(kept, {});
  }
  private handOver(spans: readonly KeySpan[], opts: ReadOptions) {
    const seen = opts.recordReadSpan === false ? this.unrecorded : this.reads;
    for (const s of spans) if (!this.created.length || !this.isOwn(s)) seen.add(s);
  }
  private clearPointCache() {
    this.pointCache.clear();
    this.pointCacheBytes = 0;
    this.followedRows.clear();
    this.followedBytes = 0;
  }
  /**
   * 項目と一緒に読んだ行 (batchGet と scanKv の follow) を受け取る。同じ時刻のもう 1 つの点読取なので、行のキーも読取集合に載せ、
   * 値を持っておく。次に行のキーを読む呼出は、その値で答える。自分が書いた行と、ホットキーの行は持たない: ホットキーの読取は、
   * 相乗りのロックを取りに Region へ行く (Q2d)。
   */
  private takeFollowed(row: KvEntry | null | undefined, opts: ReadOptions) {
    if (!row) return;
    const id = bytesToHex(row.key);
    if (this.lastWrite.has(id) || (!this.readOnly && this.cache.isHotKey(row.key))) return;
    if (!this.services.faults?.followedRowsUnrecorded) this.handOver([point(row.key)], opts);
    this.keepFollowed(id, row.value, opts.recordReadSpan !== false);
  }
  /**
   * 続く読取が使うと分かっている行 (follow で読んだ行と、項目が手元にある鍵の行) を、読まれるまで置く。前に読んだ同じ行が pointCache
   * に残っていれば、そこから移す: 残したままにすると、続けて覚える同じ束の項目が、読まれる前にその行を押し出す。
   */
  private keepFollowed(id: string, value: Uint8Array, recorded: boolean) {
    if (value.byteLength > MAX_FOLLOWED_BYTES) return;
    const old = this.followedRows.get(id) ?? this.pointCache.get(id);
    if (this.followedRows.delete(id)) this.followedBytes -= old!.value!.byteLength;
    else if (this.pointCache.delete(id)) this.pointCacheBytes -= old!.value?.byteLength ?? 0;
    while (this.followedRows.size >= MAX_FOLLOWED_ROWS || this.followedBytes + value.byteLength > MAX_FOLLOWED_BYTES) {
      const [oldest, row] = this.followedRows.entries().next().value!;
      this.followedRows.delete(oldest);
      this.followedBytes -= row.value.byteLength;
    }
    this.followedRows.set(id, { value, recorded: recorded || old?.recorded === true });
    this.followedBytes += value.byteLength;
  }
  private cachePoint(id: string, value: Uint8Array | null, recorded: boolean) {
    if (this.services.disablePointCache) return;
    const existing = this.pointCache.get(id);
    if (existing) {
      if (recorded) existing.recorded = true;
      // LRU: 参照済みエントリを末尾へ昇格する。
      this.pointCache.delete(id);
      this.pointCache.set(id, existing);
      return;
    }
    const sz = value?.byteLength ?? 0;
    if (sz > MAX_POINT_CACHE_VALUE_BYTES) return;
    // LRU 退去: 古い外側走査行を追い出して直近のホットキーを保持する (Audit 1 P3-1)。
    while (
      this.pointCache.size > 0 &&
      (this.pointCache.size >= MAX_POINT_CACHE_ENTRIES || this.pointCacheBytes + sz > MAX_POINT_CACHE_BYTES)
    ) {
      const oldest = this.pointCache.entries().next().value;
      if (!oldest) break;
      this.pointCache.delete(oldest[0]);
      this.pointCacheBytes -= oldest[1].value?.byteLength ?? 0;
    }
    if (this.pointCache.size >= MAX_POINT_CACHE_ENTRIES || this.pointCacheBytes + sz > MAX_POINT_CACHE_BYTES) return;
    this.pointCache.set(id, { value: value ? value.slice() : null, recorded });
    this.pointCacheBytes += sz;
  }
  private readCachedPoint(
    id: string,
    key: Uint8Array,
    opts: ReadOptions,
  ): { readonly hit: true; readonly value: Uint8Array | null } | undefined {
    if (this.services.disablePointCache) return undefined;
    let entry = this.pointCache.get(id);
    if (entry) {
      this.pointCache.delete(id);
      this.pointCache.set(id, entry);
    } else {
      // follow で読んであった行。ここからは、点読取で読んだ値と同じに扱う (大き過ぎて覚えられなくても、この読取には答える)。
      const row = this.followedRows.get(id);
      if (!row) return undefined;
      // 先読み (recordReadSpan: false) が値を覗くだけなら、行は置いたままにする。pointCache へ移すと、そこの上限 (1 MiB) で、まだ
      // 使っていない行を追い出すことがある。
      if (opts.recordReadSpan === false) return { hit: true, value: row.value.slice() };
      this.followedRows.delete(id);
      this.followedBytes -= row.value.byteLength;
      this.cachePoint(id, row.value, row.recorded);
      entry = this.pointCache.get(id) ?? { value: row.value, recorded: row.recorded };
    }
    // 覚えた値で答えても、読んだことは読取集合に残す。先読み (recordReadSpan: false) で覚えた値は、ここで初めて載る。
    if (!entry.recorded && opts.recordReadSpan !== false && !this.services.faults?.cachedPointReadsUnrecorded) {
      this.handOver([point(key)], opts);
      entry.recorded = true;
    }
    return { hit: true, value: entry.value ? entry.value.slice() : null };
  }
  /** この取引が作った表の区間か。 */
  private isOwn(span: KeySpan) {
    return this.created.some((own) => covers(own, span));
  }

  private async withLockOrder<T>(run: () => Promise<T>): Promise<T> {
    while (this.lockGate) await this.lockGate;
    let open!: () => void;
    this.lockGate = new Promise((done) => (open = done));
    try {
      return await run();
    } finally {
      this.lockGate = undefined;
      open();
    }
  }
  private advisoryLockFor(key: Uint8Array): AdvisoryLockHint | undefined {
    if (this.readOnly || !this.cache.isHotKey(key)) return undefined;
    const hex = bytesToHex(key);
    if (this.lockedKeys.has(hex)) return undefined;
    // すでに取得済みの最大キーより厳密に大きいキーだけを相乗り取得し、待機循環を構造的に防ぐ (Q2d)。
    if (!this.services.faults?.lockUnorderedAcquire && this.maxLockedKey && compareBytes(this.maxLockedKey, key) >= 0) {
      return undefined;
    }
    return { ownerId: this.lockOwnerId, key };
  }
  private recordGrantedLock(regionId: string, key: Uint8Array) {
    this.lockedRegions.add(regionId);
    this.lockedKeys.add(bytesToHex(key));
    if (!this.maxLockedKey || compareBytes(key, this.maxLockedKey) > 0) this.maxLockedKey = key.slice();
    // ホットキーを実使用したら TTL を延長し、連続バースト中に学習が切れないようにする。
    if (this.cache.isHotKey(key)) this.cache.markHotKeys([key]);
  }
  private learnConflict(e: unknown) {
    if (e instanceof ConflictError && e.conflictKeys?.length) this.cache.markHotKeys(e.conflictKeys);
  }
  private async releaseHeldLocks() {
    if (this.lockedRegions.size === 0) return;
    const regions = [...this.lockedRegions];
    this.lockedRegions.clear();
    this.lockedKeys.clear();
    this.maxLockedKey = undefined;
    await Promise.all(
      regions.map((regionId) =>
        this.services.rpc(regionId, "releaseVolatileLocks", { ownerId: this.lockOwnerId }).catch(() => {}),
      ),
    );
  }

  // ---- 阻まれた要求の解決 ----

  // 確定と予約は Q2 の no-wait のまま、生きた取引に当たれば即座に中止する。待つのは読取と Single-Writer の上位 ID だけで、
  // 読取は予約を持たず、Single-Writer どうしは swTxId < blocker の一方向のみ待つため待機循環は起きない (Q2b)。
  // 暗黙登録 2PC で TxDO に記録がない期限内応答 (unknown) は即座に Region を再確認させ、forget 済みの 5 秒停滞を防ぐ (Q2c)。
  private async resolveBlockers(
    ids: readonly string[],
    regionId?: string,
    wait = false,
    expiresAtByTx?: Readonly<Record<string, number>>,
    conflictKeys?: readonly Uint8Array[],
    opts: { swTxId?: string; waitState?: ResolveWaitState } = {},
  ): Promise<"resolved" | "recheck"> {
    const { runtime, intentTtlMs = DEFAULT_INTENT_TTL_MS } = this.services;
    const budget = Math.min(this.services.readWaitBudgetMs ?? DEFAULT_READ_WAIT_BUDGET_MS, intentTtlMs / 2);
    const state = opts.waitState;
    const giveUpAt =
      state !== undefined
        ? (state.giveUpAt ??= runtime.now() + (wait ? budget : 0))
        : runtime.now() + (wait ? budget : 0);
    let needRecheck = false;
    let shouldSleepUnknown = false;
    for (const txId of ids) {
      const expiresAtMs = expiresAtByTx?.[txId];
      const mustDieOnOpen =
        opts.swTxId !== undefined && isSingleWriterTxId(txId) && opts.swTxId >= txId;
      for (let step = 1; ; step = Math.min(step * 2, MAX_READ_WAIT_STEP_MS)) {
        const status = await pushToResolve(this.services, txId, {
          regionId,
          ...(expiresAtMs !== undefined ? { expiresAtMs } : {}),
        });
        if (status === "resolved") break;
        if (status === "unknown") {
          const seen = (state?.unknownSeen.get(txId) ?? 0) + 1;
          state?.unknownSeen.set(txId, seen);
          if (!wait && seen > 1) throw new ConflictError("live intent", conflictKeys);
          needRecheck = true;
          if (wait && seen > 1) shouldSleepUnknown = true;
          break;
        }
        if (!wait || mustDieOnOpen || runtime.now() >= giveUpAt) {
          throw new ConflictError("live intent", conflictKeys);
        }
        await sleep(runtime, Math.ceil(step * (0.5 + runtime.random() / 2)));
      }
    }
    if (shouldSleepUnknown && state) {
      if (runtime.now() >= giveUpAt) throw new ConflictError("live intent", conflictKeys);
      await sleep(runtime, Math.ceil(state.unknownStep * (0.5 + runtime.random() / 2)));
      state.unknownStep = Math.min(state.unknownStep * 2, MAX_READ_WAIT_STEP_MS);
    }
    return needRecheck ? "recheck" : "resolved";
  }

  private async current<T>(run: () => Promise<T>): Promise<T> {
    try {
      return await run();
    } catch (e) {
      if (e instanceof StaleSchemaError && e.actualEpoch > this.published.schemaEpoch) {
        // Q7 の一部適用中は公開を完了してから、古いハンドルを破棄し SQL 層に再束縛させる。
        // 既に公開済みで後続の別 DDL が open のときは ConflictError を飲み込んで StaleSchemaError を保つ。
        const id = await this.services.meta.pendingDdlTxId();
        if (id !== null) {
          try {
            await this.resolveBlockers([id]);
          } catch (resolveErr) {
            if (!(resolveErr instanceof ConflictError)) throw resolveErr;
          }
        }
        this.cache.catalog.drop(e.actualEpoch);
      }
      throw e;
    }
  }
  private async resolving<T extends Reply>(
    run: () => Promise<T>,
    wait?: boolean,
    conflictKeys?: readonly Uint8Array[],
    swTxId?: string,
  ): Promise<Exclude<T, Blocked>>;
  private async resolving(
    run: () => Promise<Reply>,
    wait = false,
    conflictKeys?: readonly Uint8Array[],
    swTxId?: string,
  ): Promise<Exclude<Reply, Blocked>> {
    const waitState: ResolveWaitState = { unknownSeen: new Map(), unknownStep: 1 };
    for (let resolved = 0; resolved < 32; ) {
      const result = await this.current(run);
      if ("blockingTxIds" in result) {
        const outcome = await this.resolveBlockers(
          result.blockingTxIds,
          result.blockingRegionId,
          wait,
          result.blockingExpiresAtMs,
          conflictKeys,
          { ...(swTxId !== undefined ? { swTxId } : {}), waitState },
        );
        if (outcome === "resolved") resolved++;
      } else if ("blockingTxId" in result) {
        await this.resolveBlockers([result.blockingTxId], undefined, false, undefined, conflictKeys, { waitState });
        resolved++;
      } else return result;
    }
    throw new ConflictError("repeatedly blocked by intents", conflictKeys);
  }

  // ---- 経路 ----

  // 読んだ区間と未確定の書込は経路を知らないキー範囲で持つので、取り直した経路へ切り直すだけで検証対象は減らない。
  private async reroute(e: unknown, attempt: number) {
    assertReroutable(e, attempt);
    const { runtime } = this.services;
    const before = this.routes;
    this.adopt(await this.cache.routes.renew(this.routeCopy));
    if (e instanceof NotOwnerError && this.routes.some((r) => !before.includes(r))) return;
    await sleep(runtime, rerouteDelayMs(e, attempt, runtime));
  }
  // 変わっていない Region は同じ記述子のまま残し、飛行中の仕事が自分の宛先の有無を参照で確かめられるようにする。
  private adopt(copy: RegionDescriptor[]) {
    this.routeCopy = copy;
    const known = new Map(this.routes.map((r) => [r.regionId, r]));
    const next = copy.map((r) => (known.get(r.regionId)?.routeEpoch === r.routeEpoch ? known.get(r.regionId)! : r));
    for (const r of next) {
      if (known.has(r.regionId)) continue;
      // 子の版は、親から運ばれたものか、親の時計より後のもの。親に触れた時点の時計をそのまま使える。
      const parent = this.routes.find((p) => covers(p.span, r.span));
      const clock = parent && this.clocks.get(parent.regionId);
      if (clock) this.clocks.set(r.regionId, clock);
    }
    this.routes = next;
  }
  private ownerOf(key: Uint8Array) {
    return this.routes.find((r) => contains(r.span, key))!;
  }
  private concurrency() {
    return this.services.coprocessorConcurrency ?? MAX_REGION_CONCURRENCY;
  }

  // ---- 読取時刻 ----

  // 呼ぶ側は、gate が開いていることを確かめた直後に、間に await を挟まずに呼ぶ。
  private async exclusively<T>(run: () => Promise<T>): Promise<T> {
    let open!: () => void;
    this.gate = new Promise((done) => (open = done));
    try {
      return await run();
    } finally {
      this.gate = undefined;
      open();
    }
  }
  private observeClock(ts?: HlcBytes) {
    if (!ts) return;
    if (!this.maxSeenClock || compareHlc(ts, this.maxSeenClock) > 0) this.maxSeenClock = ts;
  }
  private start({ regionId }: RegionDescriptor, ts: HlcBytes) {
    const offset = this.services.maxClockOffsetMs ?? DEFAULT_MAX_CLOCK_OFFSET_MS;
    this.ts = ts;
    this.limit = uncertaintyLimit(ts, offset);
    if (this.services.faults?.windowIgnoresLogical) {
      const { physicalMs, logical } = decodeHlc(ts);
      this.limit = encodeHlc(physicalMs + offset, logical);
    }
    this.clocks.set(regionId, ts);
    this.observeClock(ts);
  }
  /** target に初めて触れる読取が調べる窓の上端。窓が空なら undefined。 */
  private window({ r, met, follows }: Target, at: HlcBytes): HlcBytes | undefined {
    if ((met && !follows) || this.services.faults?.skipUncertaintyRefresh) return undefined;
    const clock = this.clocks.get(r.regionId);
    const limit = clock && compareHlc(clock, this.limit!) < 0 ? clock : this.limit!;
    return compareHlc(limit, at) > 0 ? limit : undefined;
  }

  /**
   * 1 つの Region への読取。予約と窓の版を片付け、応答の時点でもまだ現在の readTs で読んだ値だけを返す。
   * 返した後に readTs が動くことはあるので、呼出元は値を使う直前に at を this.ts と比べる。accept は、その比較と
   * 値の受け渡しの間に何も挟まない場合に使う。
   */
  private async visit<T>(
    target: Target,
    send: (snapshot: Snapshot) => Promise<ReadResult<T>>,
    accept?: () => void,
  ): Promise<{ value: T; at: HlcBytes }> {
    const waitState: ResolveWaitState = { unknownSeen: new Map(), unknownStep: 1 };
    for (let blocked = 0; ; ) {
      if (this.hold) await this.keepAlive(this.hold);
      while (this.gate) await this.gate;
      this.checkOpen();
      const { r } = target;
      const at = this.ts;
      const res = at
        ? await this.current(() => send({ readTs: at, maxReadTs: this.window(target, at), wantClock: true }))
        : await this.exclusively(async () => {
            const first = await this.current(() => send({ minReadTs: this.floor, wantClock: true }));
            // 予約に阻まれた場合も、この時刻で送り直す。待つのは最初に見た予約だけになる。
            this.start(r, first.readTs!);
            return first;
          });
      target.met = true;
      if (res.clockTs) {
        if (!this.clocks.has(r.regionId)) this.clocks.set(r.regionId, res.clockTs);
        this.observeClock(res.clockTs);
      }
      if (res.status === "uncertainty_bump") {
        await this.raise(res.bumpTs);
        if ("bumpedValue" in res && res.bumpedValue !== undefined) {
          while (this.gate) await this.gate;
          if (this.ts && compareHlc(this.ts, res.bumpTs) === 0) {
            this.checkOpen();
            accept?.();
            return { value: res.bumpedValue, at: this.ts };
          }
        }
      } else if (res.status === "blocked_by_intent") {
        const outcome = await this.resolveBlockers(
          res.blockingTxIds,
          res.blockingRegionId,
          true,
          res.blockingExpiresAtMs,
          undefined,
          { waitState },
        );
        if (outcome === "resolved" && ++blocked > 32) throw new ConflictError("repeatedly blocked by intents");
      } else {
        while (this.gate) await this.gate;
        const readAt = at ?? res.readTs!;
        if (readAt !== this.ts) continue;
        this.checkOpen();
        accept?.();
        return { value: res.value, at: readAt };
      }
    }
  }

  private async raise(to: HlcBytes) {
    while (this.gate) await this.gate;
    const from = this.ts!;
    if (compareHlc(from, to) >= 0) return;
    await this.exclusively(async () => {
      const { clean, conflictKeys } = await this.refresh(from, to);
      if (!clean) {
        const err = new ConflictError("uncertainty refresh failed", conflictKeys);
        this.learnConflict(err);
        throw err;
      }
      this.ts = to;
      this.clearPointCache();
    });
  }
  // 指定された区間を、所有する全 Region で [from, to] の不変性と時計の進行を検証する。
  private async refreshSpans(
    from: HlcBytes,
    to: HlcBytes,
    spans: readonly KeySpan[],
    swTxId?: string,
  ): Promise<{ readonly clean: boolean; readonly conflictKeys?: readonly Uint8Array[] }> {
    const split = (within: readonly KeySpan[], attempt: number) =>
      this.routes.flatMap((r) => {
        const clipped = clip(within, r.span);
        return clipped.length ? [{ r, spans: clipped, attempt }] : [];
      });
    const jobs = split(spans, 0);
    let clean = true;
    let conflictKeys: readonly Uint8Array[] | undefined;
    await drainPool(jobs, this.concurrency(), async ({ r, spans: partSpans, attempt }) => {
      if (!clean) return;
      const req = { ...this.epochs(r), readTs: from, bumpTs: to, spans: partSpans };
      try {
        const res = await this.resolving(() => this.services.rpc(r.regionId, "refresh", req), true, undefined, swTxId);
        if (!res.value) {
          clean = false;
          if (!conflictKeys && res.conflictKeys?.length) conflictKeys = res.conflictKeys;
        }
      } catch (e) {
        await this.reroute(e, attempt);
        jobs.push(...split(partSpans, attempt + 1));
      }
    });
    return conflictKeys ? { clean, conflictKeys } : { clean };
  }
  // 呼出元に渡した区間を、読んだ全ての Region で検証する。
  private async refresh(from: HlcBytes, to: HlcBytes) {
    return this.refreshSpans(from, to, normalize([...this.reads.spans(), ...this.unrecorded.spans()]));
  }

  // ---- 書込バッファ ----

  hasStagedWrites() {
    return this.writes.length > 0;
  }
  hasStagedWritesIn(spans: readonly KeySpan[]) {
    return this.lastWrite.touches(spans);
  }
  stagedWritesIn(spans: readonly KeySpan[], max = Infinity): readonly WriteOp[] | null {
    return this.lastWrite.within(spans, max);
  }
  newBlobId(): Uint8Array {
    return uuidToBytes16(this.services.runtime.uuid());
  }
  stageWrites(ops: readonly WriteOp[]) {
    this.checkOpen();
    if (this.readOnly) throw new SqlError("read-only transaction");
    for (const op of ops) if (!contains(wholeSpace, op.key)) throw RangeError("outside keyspace");
    for (const op of ops) {
      if (this.services.faults?.keyEntryDeleteLost && op.kind === "delete" && this.isKeyEntry(op.key)) continue;
      this.trackRowid(op);
      const copy: WriteOp =
        op.kind === "put"
          ? { kind: "put", key: op.key.slice(), value: op.value.slice() }
          : { kind: "delete", key: op.key.slice() };
      this.writes.push(copy);
      this.lastWrite.set(copy);
    }
  }
  /** 宣言した主キーの索引の項目のキーか (故障スイッチ keyEntryDeleteLost が使う)。 */
  private isKeyEntry(key: Uint8Array): boolean {
    const h = decodeDataKeyHeader(key);
    const table = h && h.kind !== 0 ? this.catalog.tablesById.get(h.tableId) : undefined;
    return table?.indexes.some((i) => i.indexId === h!.kind && i.origin === "pk") ?? false;
  }
  /** 書込と DDL を通した位置。 */
  createSavepoint() {
    this.checkOpen();
    const at = this.writes.length + this.ddlLog.length;
    this.marks.push(at);
    return at;
  }
  releaseSavepoint(marker: number) {
    const i = this.marks.lastIndexOf(marker);
    if (i < 0) return;
    this.marks.length = i;
    for (let k = this.ddlLog.length - 1; k >= 0 && this.ddlLog[k]!.at >= marker; k--) this.dropUnreachable(k);
  }
  /** k 番目の DDL の直前に戻ることがもうないなら、その版を捨てる。直前の DDL より後ろに SAVEPOINT が残っていれば捨てない。 */
  private dropUnreachable(k: number) {
    const entry = this.ddlLog[k]!;
    const previous = this.ddlLog[k - 1];
    if (!previous || this.marks.some((m) => m > previous.at && m <= entry.at)) return;
    entry.before = undefined;
    entry.merged = true;
  }
  rollbackToSavepoint(marker: number) {
    this.checkOpen();
    const mark = this.marks.lastIndexOf(marker);
    if (mark < 0) throw RangeError("invalid savepoint");
    this.marks.length = mark + 1;
    for (let last; (last = this.ddlLog.at(-1)) && last.at >= marker; this.ddlLog.pop()) if (!last.merged) this.staged = last.before;
    // 読んだ値による分岐は巻き戻せないので検証対象は減らさない。
    this.writes.length = marker - this.ddlLog.length;
    this.maxWrittenRowid.clear();
    this.lastWrite.clear();
    for (const op of this.writes) {
      this.trackRowid(op);
      this.lastWrite.set(op);
    }
  }

  // ---- 取引の中の DDL (Q9) ----

  async stageDdl(op: CatalogDdlMutation, boundEpoch?: number): Promise<CatalogSnapshot> {
    this.checkOpen();
    if (this.readOnly) throw new SqlError("read-only transaction");
    const hold = this.hold ?? (await this.acquireSchema());
    if (boundEpoch !== undefined && this.catalog.schemaEpoch !== boundEpoch) throw new StaleSchemaError(boundEpoch, this.catalog.schemaEpoch);
    await this.keepAlive(hold);
    let next: Awaited<ReturnType<MetaRpc["stageDdl"]>>;
    try {
      next = await this.services.meta.stageDdl(hold.txId, op, this.staged?.candidate ?? null);
    } catch (e) {
      if (e instanceof StaleSchemaError) await this.cache.catalog.reload();
      throw e;
    }
    if (!next) return this.catalog;
    // 既存の行から索引を作れなければ (一意索引の重複など)、手元の版を変えずに投げる。
    const entries = op.kind === "create_index" ? await stagedIndexWrites(this, next.catalog) : [];
    await verifyAddedColumn(this, next.catalog, op, this.services.runtime);
    this.ddlLog.push({ at: this.writes.length + this.ddlLog.length, before: this.staged, merged: false });
    this.dropUnreachable(this.ddlLog.length - 1);
    for (const { tableId } of next.catalog.tablesById.values())
      if (!this.catalog.tablesById.has(tableId)) this.created.push(...tableSpans(tableId));
    this.staged = next;
    this.stageWrites(entries);
    return next.catalog;
  }
  private get intentTtlMs() {
    return this.services.intentTtlMs ?? DEFAULT_INTENT_TTL_MS;
  }
  /** 最初の DDL。TxDO への登録を先に済ませてから、MetaDO の予約を取る (条件 4)。 */
  private async acquireSchema(): Promise<SchemaHold> {
    const { meta, tx, runtime } = this.services;
    // 取引の外の DDL と同じく、残っているオンライン DDL は終わらせてから始める。
    await this.onlineDdl.finishJobs();
    // まだ何も読み書きしていない取引は、最新の版から始めてよい。古い写しのせいで移行が断られずに済む。
    if (!this.ts && !this.writes.length) this.published = await this.cache.catalog.reload();
    for (let attempt = 0; ; attempt++) {
      const hold: SchemaHold = {
        txId: runtime.uuid(),
        readTs: this.readTs,
        regionIds: this.routes.map((r) => r.regionId),
        expiresAtMs: runtime.now() + this.intentTtlMs,
      };
      await tx.register(hold.txId, hold.readTs, hold.regionIds, hold.expiresAtMs, true);
      try {
        await this.resolving(() => meta.holdDdl(hold.txId, this.published.schemaEpoch, hold.regionIds));
        return (this.hold = hold);
      } catch (e) {
        await this.abandon(hold.txId);
        await this.reroute(e, attempt);
      }
    }
  }
  /** 期限の半分を過ぎていれば延ばす。期限が切れて中止されていれば、ここで ConflictError になる。 */
  private async keepAlive(hold: SchemaHold) {
    const { tx, runtime } = this.services;
    if (runtime.now() < hold.expiresAtMs - this.intentTtlMs / 2) return;
    hold.renewing ??= (async () => {
      const expiresAtMs = runtime.now() + this.intentTtlMs;
      await tx.register(hold.txId, hold.readTs, hold.regionIds, expiresAtMs, true).catch((e: unknown) => {
        throw e instanceof ConflictError ? new ConflictError("the schema transaction expired") : e;
      });
      hold.expiresAtMs = expiresAtMs;
    })().finally(() => (hold.renewing = undefined));
    await hold.renewing;
  }
  /**
   * 中止を決め、全参加者に配る。MetaDO の予約と先に書いた行の掃除は、全員が中止を記録した後に TxDO が始める (条件 6)。
   * 決定の応答だけを失っていて、既に確定していれば、その時刻を返す。
   */
  private async abandon(txId: string): Promise<HlcBytes | undefined> {
    const { tx } = this.services;
    const outcome = await tx.decideAbort(txId);
    await tx.driveFinalize(txId);
    await tx.forget(txId);
    return outcome.state === "committed" ? outcome.commitTs : undefined;
  }

  /** 採番の位置を数える単位での rowid: rowid を `seq * slot の数 + slot` と作る表は seq、ほかは rowid そのもの。 */
  private rowidCount(tableId: number, rowid: bigint): bigint {
    const table = this.catalog.tablesById.get(tableId);
    return table && placesRowsByRowid(table) ? rowidSeq(rowid) : rowid;
  }

  async allocateRowid(tableId: number, slot = 0) {
    this.checkOpen();
    const { rowids } = this.cache;
    const table = this.catalog.tablesById.get(tableId);
    const pk = table?.pkColumns[0];
    const keyed = table !== undefined && placesRowsByRowid(table);
    for (;;) {
      const written = this.maxWrittenRowid.get(tableId);
      // 鍵の項目と同じ slot に行を置く表は、通し番号を取って、下位の桁に slot を入れる。
      const id = keyed
        ? rowidOf(await rowids.take(tableId, written === undefined ? undefined : rowidSeq(written), MAX_ROWID_SEQ), slot)
        : await rowids.take(tableId, written);
      if (!table || !pk) return id;
      // 他の Worker が、この範囲の値を明示して挿入していることがある。
      const value = sqlInt(id);
      const key = encodeDataRowKey(tableId, slotOf(table, value, pk.collation), [value], [pk.dir], [pk.collation]);
      if ((await this.getPoint(key)) === null) {
        this.vacant = bytesToHex(key);
        return id;
      }
      rowids.discard(tableId, keyed ? rowidSeq(id) : id);
    }
  }

  hasLocal(key: Uint8Array): boolean {
    const id = bytesToHex(key);
    if (this.lastWrite.has(id) || this.vacant === id || (this.created.length > 0 && this.isOwn(point(key)))) return true;
    return !this.services.disablePointCache && (this.pointCache.has(id) || this.followedRows.has(id));
  }

  async peekRowidKeys(tableId: number, steps: readonly RowidStep[], after = 0n): Promise<Uint8Array[]> {
    this.checkOpen();
    const table = this.catalog.tablesById.get(tableId);
    const pk = table?.pkColumns[0];
    if (!table || !pk) return [];
    const written = this.maxWrittenRowid.get(tableId) ?? 0n;
    let ids: bigint[];
    if (placesRowsByRowid(table)) {
      const slots = steps.filter((s) => typeof s !== "bigint");
      const counted = steps.map((s) => (typeof s === "bigint" ? rowidSeq(s) : null));
      const seqs = await this.cache.rowids.peekSequence(tableId, counted, rowidSeq(written), MAX_ROWID_SEQ, rowidSeq(after));
      ids = seqs.map((seq, i) => rowidOf(seq, slots[i] ?? 0));
    } else {
      ids = await this.cache.rowids.peekSequence(tableId, steps.map((s) => (typeof s === "bigint" ? s : null)), written, undefined, after);
    }
    return ids.map((id) => {
      const value = sqlInt(id);
      return encodeDataRowKey(tableId, slotOf(table, value, pk.collation), [value], [pk.dir], [pk.collation]);
    });
  }

  // ---- 読取 ----

  async getPoint(key: Uint8Array, opts: ReadOptions = {}) {
    this.checkOpen();
    if (this.services.faults?.pointReadsUnrecorded) opts = { ...opts, recordReadSpan: false };
    const spans = normalize([point(key)]);
    const id = bytesToHex(key);
    const stale = this.services.faults?.cacheBeforeOwnWrites ? this.readCachedPoint(id, key, opts) : undefined;
    if (stale) return stale.value;
    const op = this.lastWrite.get(id);
    if (op) return op.kind === "put" ? op.value.slice() : null;
    if (this.vacant === id || this.isOwn(spans[0]!)) return null;
    const cached = this.readCachedPoint(id, key, opts);
    if (cached) return cached.value;
    for (let attempt = 0; ; attempt++) {
      const r = this.ownerOf(key);
      try {
        const { value, at } = await this.visit(
          { r, met: false },
          async (snapshot) => {
            const sendGet = async () => {
              const advisoryLock = this.advisoryLockFor(key);
              const res = await this.services.rpc(r.regionId, "get", {
                ...this.epochs(r),
                ...snapshot,
                key,
                ...(advisoryLock ? { advisoryLock } : {}),
              });
              if (advisoryLock && res.lockGranted) this.recordGrantedLock(r.regionId, key);
              return res;
            };
            return !this.readOnly && this.cache.isHotKey(key) ? this.withLockOrder(sendGet) : sendGet();
          },
          () => this.handOver(spans, opts),
        );
        if (at === this.ts) this.cachePoint(id, value, opts.recordReadSpan !== false);
        return value;
      } catch (e) {
        this.learnConflict(e);
        await this.reroute(e, attempt);
      }
    }
  }

  batchGet(keys: readonly Uint8Array[], opts: PointReadOptions = {}) {
    return this.readPoints(keys, opts);
  }
  async prefetch(keys: readonly Uint8Array[], opts: { follow?: readonly KeyFollow[]; ride?: readonly Uint8Array[]; atMostBytes: number }) {
    // 覚えない設定で読んでも、誰も使えない。
    if (!this.services.disablePointCache) await this.readPoints(keys, { ...opts, recordReadSpan: false }, opts.atMostBytes);
  }
  /** atMostBytes を渡すと (prefetch)、応答が大きさの上限で切れた続きを読まない。読まなかったキーの位置も null なので、値を呼出元へ渡さない。 */
  private async readPoints(keys: readonly Uint8Array[], given: PointReadOptions, atMostBytes?: number) {
    this.checkOpen();
    const opts = { ...given, follow: undefined, ...(this.services.faults?.pointReadsUnrecorded ? { recordReadSpan: false } : {}) };
    const out: (Uint8Array | null)[] = new Array<Uint8Array | null>(keys.length).fill(null);
    // 同じキーは 1 度だけ尋ね、答えを全ての位置へ配る。
    const wanted = new Map<string, Wanted>();
    const rides = [...(opts.ride ?? [])];
    keys.forEach((key, i) => {
      const id = bytesToHex(key);
      // 未確定書込は最後の書込が勝つ。削除は null として RPC を送らずに答える。この取引が作った表には他に何もない。
      const stale = this.services.faults?.cacheBeforeOwnWrites ? this.readCachedPoint(id, key, opts) : undefined;
      const op = this.lastWrite.get(id);
      if (stale) out[i] = stale.value;
      else if (op) out[i] = op.kind === "put" ? op.value.slice() : null;
      else if (this.created.length && this.isOwn(point(key))) out[i] = null;
      else {
        const cached = this.readCachedPoint(id, key, opts);
        if (cached) out[i] = cached.value;
        else if (wanted.has(id)) wanted.get(id)!.at.push(i);
        else wanted.set(id, { key, at: [i], bytes: opts.sizes?.[i] ?? 0 });
      }
      // 項目が手元にあれば、Region には尋ねない。その項目の指す行は、ほかのキーのために送る束に相乗りさせる: 行だけを次の往復で
      // 読むことにならない (INSERT OR IGNORE が項目だけを読んだ鍵を、続く文が IN の 1 つに挙げる形)。
      const held = given.follow && out[i];
      const row = held ? rowKeyOfKeyEntry(given.follow!, key, held) : null;
      if (row) rides.push(row);
    });
    if (wanted.size === 0) return out;
    const items = [...wanted.values()];
    const spans = normalize(items.map(({ key }) => point(key)));
    // 相乗りのキー: keys のために RPC を送る Region が持つものだけを、同じ束に足す。値は返さず、検証を求めない読取として覚える。
    const riding: Wanted[] = [];
    if (rides.length && !this.services.disablePointCache) {
      const contacted = new Set(items.map(({ key }) => this.ownerOf(key)));
      for (const key of rides) {
        const id = bytesToHex(key);
        // 前に読んだ行が手元にあれば、尋ねずに、読まれるまで持つ (この束の項目に押し出されないように)。
        const known = this.pointCache.get(id);
        if (known?.value) this.keepFollowed(id, known.value, known.recorded);
        if (wanted.has(id) || this.hasLocal(key) || !contacted.has(this.ownerOf(key))) continue;
        const item: Wanted = { key, at: [], bytes: 0, ride: true };
        wanted.set(id, item);
        riding.push(item);
      }
      items.push(...riding);
    }
    const { rpc } = this.services;
    // 項目の指す行も一緒に読む。行は覚えておいて後の読取に答えるので、覚えない設定では頼まない。
    const follow = this.services.disablePointCache || (Array.isArray(given.follow) && given.follow.length === 0) ? undefined : given.follow;
    const follows = follow !== undefined;
    const chunkSize = this.services.batchGetChunkSize ?? DEFAULT_BATCH_GET_CHUNK_SIZE;
    // 現在の経路で Region ごとに束ね、束を chunkSize 件ずつに切る。Region の順は経路の順 (決定的)。大きさが分かっている値は、
    // 1 回の応答に載る分ずつに切って並べて送る。切らなければ、応答は同じところで切れて、続きを直列に待つことになる。
    const group = (items: readonly Wanted[], attempt: number, met = false) => {
      const byRegion = new Map<RegionDescriptor, Wanted[]>();
      for (const item of items) {
        const r = this.ownerOf(item.key);
        if (byRegion.has(r)) byRegion.get(r)!.push(item);
        else byRegion.set(r, [item]);
      }
      return this.routes.flatMap((r) => {
        const all = byRegion.get(r) ?? [];
        const chunks: Bundle[] = [];
        for (let i = 0, end = 0; i < all.length; i = end) {
          for (let bytes = 0; end < all.length && end - i < chunkSize; end++) {
            bytes += all[end]!.bytes;
            if (end > i && bytes > DEFAULT_SCAN_BYTES) break;
          }
          chunks.push({ r, items: all.slice(i, end), attempt, met, follows });
        }
        return chunks;
      });
    };
    const bundles = group(items, 0);
    // 大きさの上限のある読取 (先読み) は、上限を束に分けて Region に渡し、応答が切れても続きを読まない。
    const share = atMostBytes === undefined ? undefined : Math.max(1, Math.floor(atMostBytes / bundles.length));
    const hasHotBundleKey = (b: Bundle) =>
      !this.readOnly && b.items.some((w) => this.advisoryLockFor(w.key) !== undefined);
    // 全ての束が同じ readTs で揃うまで読み直す。揃うまで 1 件も返さないので、読み直しは呼出元から見えない。
    for (;;) {
      while (this.gate) await this.gate;
      const stale = bundles.filter((b) => !b.at || b.at !== this.ts);
      if (!stale.length) break;
      const regroup = (b: Bundle, attempt: number, queue: Bundle[], ordered: boolean) => {
        const next = group(b.items, attempt, b.met);
        bundles.splice(bundles.indexOf(b), 1, ...next);
        if (ordered) queue.unshift(...next);
        else queue.push(...next);
      };
      const runBundle = async (b: Bundle, queue: Bundle[], ordered: boolean) => {
        // 別の束が経路を取り直していれば、送る前にこの束だけを新しい経路で束ね直す。
        if (!this.routes.includes(b.r)) return regroup(b, b.attempt, queue, ordered);
        const req = { ...this.epochs(b.r), keys: b.items.map((w) => w.key), ...(follow ? { follow } : {}), ...(share !== undefined ? { maxBytes: share } : {}) };
        let rows: (KvEntry | null)[] | undefined;
        try {
          const { value, at } = await this.visit(b, async (snapshot) => {
            const sendBatch = async () => {
              let advisoryLock: AdvisoryLockHint | undefined;
              for (const w of b.items) {
                const cand = this.advisoryLockFor(w.key);
                if (cand && (!advisoryLock || compareBytes(cand.key, advisoryLock.key) < 0)) advisoryLock = cand;
              }
              const res = await rpc(b.r.regionId, "batchGet", {
                ...req,
                ...snapshot,
                ...(advisoryLock ? { advisoryLock } : {}),
              });
              if (advisoryLock && res.lockGranted) this.recordGrantedLock(b.r.regionId, advisoryLock.key);
              rows = res.status === "ok" ? res.rows : undefined;
              return res;
            };
            return !this.readOnly && b.items.some((w) => this.cache.isHotKey(w.key))
              ? this.withLockOrder(sendBatch)
              : sendBatch();
          });
          // 応答は大きさの上限で切れる。読めた分だけをこの束に残し、続きは同じ宛先の新しい束にして同じ時刻で読む。
          // 窓は、応答に載らなかったキーも含めて Region が調べ終えている (met)。
          if (value.length < b.items.length && share === undefined) {
            const rest: Bundle = { r: b.r, items: b.items.slice(value.length), attempt: 0, met: b.met, follows };
            bundles.push(rest);
            if (ordered) queue.unshift(rest);
            else queue.push(rest);
          }
          Object.assign(b, { items: b.items.slice(0, value.length), values: value, rows, at });
        } catch (e) {
          // Split で断られた束だけを、取り直した経路で束ね直す。他の束は元の宛先のまま進む。
          await this.reroute(e, b.attempt);
          regroup(b, b.attempt + 1, queue, ordered);
        }
      };
      const hotStale = this.services.faults?.lockUnorderedAcquire ? [] : stale.filter(hasHotBundleKey);
      if (hotStale.length > 1) {
        const hotSet = new Set(hotStale);
        const coldStale = stale.filter((b) => !hotSet.has(b));
        // ホットキーを含む束は正規 Region 昇順 (startKey 昇順) に直列取得し、並行 batchGet での AB-BA デッドロックを防ぐ (Q2d)。
        hotStale.sort((a, b) => compareBytes(a.r.span.startKey, b.r.span.startKey));
        await Promise.all([
          coldStale.length
            ? drainPool(coldStale, this.concurrency(), (b) => runBundle(b, coldStale, false))
            : Promise.resolve(),
          drainPool(hotStale, 1, (b) => runBundle(b, hotStale, true)),
        ]);
      } else {
        await drainPool(stale, this.concurrency(), (b) => runBundle(b, stale, false));
      }
    }
    if (share === undefined) {
      this.handOver(spans, opts);
      this.handOver(riding.map(({ key }) => point(key)), { recordReadSpan: false });
    } else {
      // 読めたキーだけを控える (応答に載らなかったキーは、読んでいない)。
      this.handOver(normalize(bundles.flatMap((b) => b.items.map(({ key }) => point(key)))), opts);
    }
    const recorded = opts.recordReadSpan !== false;
    for (const { items, values, rows } of bundles)
      items.forEach(({ key, at, ride }, i) => {
        const value = values![i] ?? null;
        this.cachePoint(bytesToHex(key), value, recorded && !ride);
        at.forEach((pos, k) => (out[pos] = value && k ? value.slice() : value));
        this.takeFollowed(rows?.[i], opts);
      });
    return out;
  }

  /**
   * ranges を Region の順 (reverse なら逆順) に 1 ページずつ読む。send が 1 ページを読み、advance が part を続きの位置へ
   * 進めて、続きの有無を返す。spans は、そのページを読んだときの part の区間。
   *
   * 呼出元に 1 ページでも渡すと、後から触れた Region の窓に版が見つかったときに、読み直しでは済まなくなる。
   * そこで最初のページを渡す前に全ての Region に触れ、窓の検査を終えておく。先頭から window 個までは最初のページの
   * 読取を兼ね、残りは行を運ばない probe で済ませる。手元に溜まるページは window 個を超えない。
   */
  private async *pages<T>(
    ranges: readonly KeySpan[],
    opts: ReadOptions,
    { reverse, eager }: { reverse: boolean; eager: boolean },
    send: (part: Part<T>, snapshot: Snapshot) => Promise<ReadResult<T>>,
    advance: (part: Part<T>, page: T) => boolean,
  ): AsyncGenerator<{ spans: KeySpan[]; page: T }> {
    const split = (within: readonly KeySpan[], from?: Part<T>): Part<T>[] => {
      const parts = this.routes.flatMap((r) => {
        const spans = clip(within, r.span);
        const { resumeKey = null, met = false, given = false, attempt = -1 } = from ?? {};
        return spans.length ? [{ r, spans, resumeKey, met, given, attempt: attempt + 1, ...(opts.follow ? { follows: true } : {}) }] : [];
      });
      return reverse ? parts.reverse() : parts;
    };
    // 失敗は投げずに結果として持ち、その Region の番が来たときに直列と同じ位置で扱う。
    const load = async <R>(part: Part<T>, read: (snapshot: Snapshot) => Promise<ReadResult<R>>, keep: (value: R) => void) => {
      part.got = undefined;
      try {
        const { value, at } = await this.visit(part, read);
        part.at = at;
        keep(value);
      } catch (e) {
        try {
          await this.reroute(e, part.attempt);
          part.got = { rerouted: true };
        } catch (error) {
          part.got = { error };
        }
        part.at = this.ts;
      }
    };
    const read = (part: Part<T>) => load(part, (s) => send(part, s), (page) => (part.got = { page }));
    const touch = (part: Part<T>) => {
      const req = { ...this.epochs(part.r), spans: part.spans };
      return load(part, (s) => this.services.rpc(part.r.regionId, "probe", { ...req, ...s }), () => {});
    };
    // readTs が動けば、まだ渡していないページは読み直す。経路の取り直しは part を切り直すまで残す。
    const ready = (part: Part<T>) => part.got !== undefined && ("rerouted" in part.got || part.at === this.ts);

    const window = this.concurrency();
    const queue = split(ranges);
    for (;;) {
      while (this.gate) await this.gate;
      for (let i = queue.length; i-- > 0; ) {
        const part = queue[i]!;
        if (part.got && "rerouted" in part.got) queue.splice(i, 1, ...split(part.spans, part));
      }
      const todo = [
        ...queue.slice(0, window).filter((p) => !ready(p)).map((p) => () => read(p)),
        ...queue.slice(window).filter((p) => !p.met && !ready(p)).map((p) => () => touch(p)),
      ];
      if (!todo.length) break;
      await drainPool(todo, window, (run) => run());
    }

    const prefetch = (count: number) => {
      for (const p of queue.slice(0, count))
        if (!p.next && !ready(p)) p.next = read(p).finally(() => (p.next = undefined));
    };
    try {
      while (queue.length) {
        prefetch(eager ? window : 1);
        const head = queue[0]!;
        await head.next;
        while (this.gate) await this.gate;
        if (!ready(head)) continue;
        const got = head.got!;
        if ("error" in got) throw got.error;
        if ("rerouted" in got) {
          // resumeKey は走査順の位置なので、分割後のどちらの子にも渡せる。済んだ側の子は空のページを返して終わる。
          queue.splice(0, 1, ...split(head.spans, head));
          continue;
        }
        const { spans } = head;
        if (!head.given) this.handOver(spans, opts);
        Object.assign(head, { given: true, got: undefined, attempt: 0 });
        if (!advance(head, got.page)) queue.shift();
        if (eager) prefetch(window);
        yield { spans, page: got.page };
      }
    } finally {
      // LIMIT などで途中で閉じられても、先読み中の RPC が終わるまで待ってから返す (取引の後に RPC を残さない)。
      await Promise.all(queue.map((p) => p.next));
    }
  }

  scanKv(span: KeySpan, opts: ReadOptions & { reverse?: boolean; limit?: number; pageRows?: number } = {}): AsyncIterable<KvEntry> {
    return this.scanSpans([span], opts);
  }
  scanKvSpans(spans: readonly KeySpan[], opts: ReadOptions & { reverse?: boolean; limit?: number; pageRows?: number } = {}): AsyncIterable<KvEntry> {
    return this.scanSpans(normalize(spans), opts);
  }

  /** ranges (昇順で互いに素) を、順に (reverse なら後ろから) 続けて走査する。1 つの Region へは、その Region の持つ区間をまとめて送る。 */
  private async *scanSpans(
    ranges: readonly KeySpan[],
    given: ReadOptions & { reverse?: boolean; limit?: number; pageRows?: number },
  ): AsyncIterable<KvEntry> {
    this.checkOpen();
    // 項目の指す行も一緒に読む (batchGet の follow と同じ)。行は持っておいて後の読取に答えるので、覚えない設定では頼まない。
    const { follow: asked, ...plain } = given;
    const follow = this.services.disablePointCache ? undefined : asked;
    const opts = follow ? given : plain;
    const { reverse = false, pageRows } = opts;
    // follow の 1 ページは、持てる行の数に収まるように小さくする (FOLLOW_BATCH_KEYS)。
    const maxRows = Math.min(this.services.maxBatchRows ?? DEFAULT_BATCH_SIZE, follow ? FOLLOW_BATCH_KEYS : Infinity);
    // 途中で止まることの多い走査は、小さいページから始めて 4 倍ずつ大きくする。
    const pageSize = (read: number) => (pageRows === undefined ? maxRows : Math.min(maxRows, pageRows * 4 ** Math.min(read, 8)));
    const order = (a: Uint8Array, b: Uint8Array) => reverse ? compareBytes(b, a) : compareBytes(a, b);
    const within = (spans: readonly KeySpan[], key: Uint8Array) => spans.some((s) => contains(s, key));
    // Region は行と TOAST のチャンクを別の表に持ち、行の区間の走査はチャンクを返さない。自分の書込も同じに見せる
    // (チャンクのキーは行のキーの下にあるので、行の区間の中に並んでいる)。
    const overflow = ranges.length === 1 && isPureOverflowSpan(ranges[0]!);
    const ops = this.lastWrite.within(ranges)!.filter((w) => isOverflowKey(w.key) === overflow);
    if (reverse) ops.reverse();
    let j = 0, remaining = opts.limit ?? Infinity;
    if (remaining <= 0 || ranges.length === 0) return;
    if (ranges.every((span) => this.isOwn(span))) {
      for (const op of ops) {
        if (op.kind === "put") yield { key: op.key.slice(), value: op.value.slice() };
        if (op.kind === "put" && --remaining <= 0) return;
      }
      return;
    }
    const pages = this.pages<{ rows: KvEntry[]; more: boolean; followed?: (KvEntry | null)[] }>(
      ranges,
      opts,
      { reverse, eager: false },
      async ({ r, spans, pagesRead = 0 }, snapshot) => {
        const where = spans.length === 1 ? { span: spans[0]! } : { spans };
        const res = await this.services.rpc(r.regionId, "scan", {
          ...this.epochs(r),
          ...snapshot,
          ...where,
          reverse,
          limit: pageSize(pagesRead),
          ...(follow ? { follow } : {}),
          // 続きのページは、長い走査だと分かっているので、最初から kind の範囲に区切って読ませる。
          ...(opts.only ? { only: pagesRead > 0 ? { ...opts.only, bounded: true } : opts.only } : {}),
        });
        if (res.status === "ok") return { ...res, value: { rows: res.value, more: !!res.more, followed: res.rows } };
        if (res.status === "uncertainty_bump") return { ...res, bumpedValue: undefined };
        return res;
      },
      (part, { rows, more }) => {
        part.pagesRead = (part.pagesRead ?? 0) + 1;
        if (!more) return false;
        // 続きは、最後に読んだキーより先。読み終えた区間を落とし、途中の区間を切り詰める。
        const last = rows.at(-1)!.key;
        const rest: KeySpan[] = [];
        for (const { startKey, endKey } of part.spans) {
          const cut = reverse
            ? { startKey, endKey: compareBytes(last, endKey) < 0 ? last.slice() : endKey }
            : { startKey: compareBytes(last, startKey) >= 0 ? nextKeyAfter(last) : startKey, endKey };
          if (compareBytes(cut.startKey, cut.endKey) < 0) rest.push(cut);
        }
        part.spans = rest;
        return rest.length > 0;
      },
    );
    for await (const { spans, page: { rows, more, followed } } of pages) {
      const done = !more;
      for (const row of followed ?? []) this.takeFollowed(row, opts);
      // ページ末尾より先の未確定書込は次のページと比較する。同じキーでは未確定側を優先する。
      let i = 0;
      for (;;) {
        const row = rows[i];
        const op = ops[j] && (row || (done && within(spans, ops[j]!.key))) ? ops[j] : undefined;
        if (!row && !op) break;
        const cmp = !row ? -1 : !op ? 1 : order(op.key, row.key);
        if (cmp >= 0) i++;
        if (cmp <= 0 && op) {
          j++;
          if (op.kind === "delete") continue;
          yield { key: op.key.slice(), value: op.value.slice() };
        } else yield row!;
        if (--remaining <= 0) return;
      }
    }
  }

  async *execCoprocessor<T extends CoprocessorPlanBase>(
    spans: readonly KeySpan[],
    buildPlanForRegion: (span: KeySpan) => T,
    opts: ReadOptions = {},
  ): AsyncIterable<Batch> {
    this.checkOpen();
    const ranges = normalize(spans);
    if (!ranges[0]) return;
    const { rpc, maxBatchRows } = this.services;
    const plans = new Map<RegionDescriptor, T>();
    const planFor = (r: RegionDescriptor) => {
      if (!plans.has(r)) plans.set(r, buildPlanForRegion(r.span));
      return plans.get(r)!;
    };
    const firstPlan = planFor(this.ownerOf(ranges[0].startKey)) as CoprocessorPlanBase & {
      readonly limit?: number;
      readonly topN?: { readonly primaryKeyPresorted?: boolean };
      readonly slotMerge?: boolean;
    };
    // 途中で止まることの多い走査は、小さいページから始めて 4 倍ずつ大きくする (CoprocessorPlanBase.pageRows)。
    const { pageRows } = firstPlan;
    const pageSize = (read: number) =>
      pageRows === undefined ? maxBatchRows : Math.min(maxBatchRows ?? DEFAULT_BATCH_SIZE, pageRows * 4 ** Math.min(read, 8));
    const pages = this.pages<CoprocessorExecResult>(
      ranges,
      opts,
      {
        reverse: firstPlan.reverse ?? false,
        // 索引の順に読む上位 n 件は、先頭の Region で足りれば次を読まない。slot を併合する上位 n 件は、どの Region にも
        // 答えの行がありうるので、全部に同時に送る。
        eager: firstPlan.limit === undefined && (!firstPlan.topN?.primaryKeyPresorted || firstPlan.slotMerge === true) && pageRows === undefined,
      },
      ({ r, spans: readSpans, resumeKey, pagesRead = 0 }, snapshot) =>
        rpc(r.regionId, "execCoprocessor", {
          ...this.epochs(r), ...snapshot, readSpans, plan: planFor(r), resumeKey, maxBatchRows: pageSize(pagesRead),
        }),
      (part, { nextResumeKey }) => {
        part.resumeKey = nextResumeKey;
        part.pagesRead = (part.pagesRead ?? 0) + 1;
        return nextResumeKey !== null;
      },
    );
    for await (const { page } of pages) if (page.batch.rowCount) yield page.batch;
  }

  private trackRowid(op: WriteOp) {
    if (op.kind !== "put") return;
    const h = decodeDataKeyHeader(op.key);
    if (!h || h.kind !== 0) return;
    const t = this.catalog.tablesById.get(h.tableId);
    if (!t || t.rowidMode === "without_rowid") return;
    const { value } = decodeKeyValue(op.key, h.tupleOffset, t.pkColumns[0]!.dir);
    if (value?.tag === "int" && value.value > (this.maxWrittenRowid.get(t.tableId) ?? 0n))
      this.maxWrittenRowid.set(t.tableId, value.value);
  }

  // ---- 確定 ----

  async commit() {
    const { hold, staged } = this;
    if (hold && staged) return this.commitStaged(hold, staged);
    if (hold) {
      // IF NOT EXISTS などで、どの DDL も何も変えなかった。予約を放し、普通の取引として確定する。放せなくても期限で外れる。
      this.hold = undefined;
      await this.abandon(hold.txId).catch(() => {});
    }
    return this.finish();
  }
  async commitDdl(candidate: string) {
    return this.finish(candidate);
  }
  /** 取引を閉じ、キーごとに最後の書込を返す。 */
  private close(): WriteOp[] {
    const writes = [...this.lastWrite.values()];
    this.closed = true;
    this.writes.length = 0;
    this.lastWrite = new StagedWrites();
    this.clearPointCache();
    return writes;
  }
  private async finish(candidate?: string) {
    this.checkOpen();
    const writes = this.close();
    if (!candidate && !writes.length) {
      if (this.ts) this.cache.observe(this.ts);
      await this.releaseHeldLocks();
      return { commitTs: this.readTs };
    }
    // DDL も検証するのは実際に読んだ区間 (対象の表の区間) だけ。全 Region を参加者にするのは epoch の柵のためで、
    // 柵は prepare 側で全予約と排他になるので、無関係な表の更新とは競合させない (軸 B)。
    const reads = this.reads.spans();
    const { runtime } = this.services;
    // 明示値で採番を追い越した分は不可逆な決定より前に予約する。
    if (!candidate) {
      for (const [tableId, last] of this.maxWrittenRowid) await this.cache.rowids.cover(tableId, this.rowidCount(tableId, last));
    }
    // 1PC の ID は切替を跨いで変えない。応答だけを失った適用を、同じ ID の照会で見つけるため。
    const txId = runtime.uuid();
    const giveUpAt = runtime.now() + COMMIT_RETRY_BUDGET_MS;
    let commitTs: HlcBytes | undefined;
    let unknown = false;
    let pendingOutcomeTxId = txId;
    for (let attempt = 0; !commitTs; attempt++) {
      const parts = this.partition(reads, writes, candidate !== undefined);
      const single = parts.length === 1 && !candidate;
      const writeParts = parts.filter((p) => p.req.writeOps.length > 0);
      const readOnlyParts = parts.filter((p) => p.req.writeOps.length === 0);
      const singleWriter = !candidate && !single && writeParts.length === 1 && readOnlyParts.length > 0 && this.ts !== undefined;
      let commitSent = single;
      let attemptTxId = single ? txId : "";
      try {
        if (unknown) {
          commitTs = await this.priorCommit(pendingOutcomeTxId, writes[0]!.key);
          unknown = false;
          if (commitTs) break;
        }
        if (single) {
          commitTs = await this.commitOne(txId, parts[0]!);
        } else if (singleWriter) {
          attemptTxId = SW_TX_PREFIX + runtime.uuid();
          commitTs = await this.commitSingleWriterPath(attemptTxId, writeParts[0]!, readOnlyParts, () => {
            commitSent = true;
          });
        } else if (candidate !== undefined) {
          commitTs = await this.commitMany(runtime.uuid(), parts, candidate);
        } else {
          commitTs = await this.commitManyFast(runtime.uuid(), parts);
        }
      } catch (e) {
        this.learnConflict(e);
        if (e instanceof CommitOutcomeUnknownError) {
          await this.releaseHeldLocks();
          throw e;
        }
        // 退役した親は結果も消している。適用後に応答を失ったのか、届く前に退役したのかは子だけが知っている。
        const singlePath = single || (singleWriter && commitSent);
        if (singlePath && e instanceof NotOwnerError && e.retiredOrUninitialized) {
          unknown = true;
          pendingOutcomeTxId = attemptTxId;
        } else if (singleWriter && commitSent && e instanceof RetryableSplitError) {
          unknown = true;
          pendingOutcomeTxId = attemptTxId;
        }
        // 1PC / Single-Writer 確定点送出後に確定的な拒否以外の障害が起きたら結果不明として返す (二重適用の再試行を防ぐ)。
        const reroutable = e instanceof NotOwnerError || e instanceof RetryableSplitError;
        if (singlePath && !reroutable && !isDefinitelyNotCommitted(e)) {
          await this.releaseHeldLocks();
          throw new CommitOutcomeUnknownError("commit outcome is unknown", { cause: e });
        }
        try {
          await this.reroute(e, attempt);
        } catch (re) {
          await this.releaseHeldLocks();
          if (unknown) throw new CommitOutcomeUnknownError("commit outcome is unknown", { cause: re });
          throw re;
        }
        // Region が結果を残している間に限って送り直す。それを過ぎた再送は、新しい取引として 2 回目を適用し得る (Q1)。
        if (runtime.now() >= giveUpAt) {
          await this.releaseHeldLocks();
          throw unknown ? new CommitOutcomeUnknownError("commit outcome is unknown") : new ConflictError("commit timed out");
        }
      }
    }
    // 他の Region や Worker には時刻を配らない。この確定より後に始まる取引は、書込先の Region に最初に触れればその
    // 時計で、後から触れれば不確実性窓で、必ずこの確定を見る。
    await this.releaseHeldLocks();
    this.cache.observe(commitTs);
    return { commitTs };
  }
  private partition(reads: readonly KeySpan[], writes: readonly WriteOp[], everyRegion = false) {
    return this.routes
      .map((r) => ({
        regionId: r.regionId,
        req: {
          ...this.epochs(r),
          readTs: this.ts,
          minReadTs: this.floor,
          readSpans: clip(reads, r.span),
          writeOps: writes.filter((w) => contains(r.span, w.key)),
        },
      }))
      .filter((p) => everyRegion || p.req.writeOps.length || p.req.readSpans.length);
  }
  // 確定結果は F までの WAL と共に全ての子へ渡るので、どちらの子に尋ねても同じ答えになる。
  private async priorCommit(txId: string, key: Uint8Array): Promise<HlcBytes | undefined> {
    const outcome = await this.services.rpc(this.ownerOf(key).regionId, "outcome", txId);
    return outcome?.decision === "commit" ? outcome.commitTs : undefined;
  }
  /**
   * 1 Region への書込合計が `STAGE_BATCH_BYTES` (1 MiB) を超え複数チャンクになる参加者だけ、`commit()` 内で事前に
   * `stageWriteChunk` へ分割送出し、`commit1pc` / `prepare2pc` のペイロードを抑える (Q11)。
   * `SAVEPOINT` や DML 実行中には呼ばず、16 MiB コミット上限や 2 MB 単一 Op 上限は送出前に決定的に拒否する。
   */
  private async stageLargeParticipants(
    txId: string,
    parts: readonly Participant[],
    expiresAtMs: number,
  ): Promise<Participant[]> {
    const out: Participant[] = [];
    const jobs: { regionId: string; routeEpoch: number; schemaEpoch: number; chunkIdx: number; writeOps: WriteOp[] }[] = [];
    for (const part of parts) {
      const { writeOps } = part.req;
      if (!writeOps.length) {
        out.push(part);
        continue;
      }
      let totalPayload = 0;
      for (const op of writeOps) {
        const opBytes = encodedWriteOpBytes(op);
        if (1 + opBytes > MAX_SINGLE_KV_OP_BYTES)
          throw new ResourceLimitError("Region KV write exceeds single-value SQLite BLOB limit");
        totalPayload += opBytes;
        if (totalPayload > MAX_REGION_COMMIT_BYTES)
          throw new ResourceLimitError("Region commit batch exceeds 16 MiB limit");
      }
      if (uvarintSize(writeOps.length * 2) + totalPayload <= STAGE_BATCH_BYTES) {
        out.push(part);
        continue;
      }
      const chunks: WriteOp[][] = [];
      let cur: WriteOp[] = [];
      let curPayload = 0;
      for (const op of writeOps) {
        const opBytes = encodedWriteOpBytes(op);
        const nextHeader = uvarintSize((cur.length + 1) * 2);
        if (cur.length > 0 && nextHeader + curPayload + opBytes > STAGE_BATCH_BYTES) {
          chunks.push(cur);
          cur = [];
          curPayload = 0;
        }
        cur.push(op);
        curPayload += opBytes;
      }
      if (cur.length > 0) chunks.push(cur);
      if (chunks.length <= 1) {
        // 単一 Op が 1 MiB 超〜2 MB 以下の場合は 1 チャンクのままインライン送信する。
        out.push(part);
        continue;
      }
      chunks.forEach((chunkOps, chunkIdx) => {
        jobs.push({
          regionId: part.regionId,
          routeEpoch: part.req.routeEpoch,
          schemaEpoch: part.req.schemaEpoch,
          chunkIdx,
          writeOps: chunkOps,
        });
      });
      out.push({
        regionId: part.regionId,
        req: { ...part.req, writeOps: [], stagedChunkCount: chunks.length },
      });
    }
    if (jobs.length) {
      await drainPool(jobs, MAX_REGION_CONCURRENCY, async ({ regionId, routeEpoch, schemaEpoch, chunkIdx, writeOps }) => {
        await this.current(() =>
          this.services.rpc(regionId, "stageWriteChunk", { routeEpoch, schemaEpoch, txId, chunkIdx, writeOps, expiresAtMs }),
        );
      });
    }
    return out;
  }
  private async commitOne(txId: string, part: Participant): Promise<HlcBytes> {
    const expiresAtMs = this.services.runtime.now() + this.intentTtlMs;
    const [staged] = await this.stageLargeParticipants(txId, [part], expiresAtMs);
    const lockOwnerId = this.lockedRegions.has(staged!.regionId) ? this.lockOwnerId : undefined;
    const conflictKeys = part.req.writeOps.slice(0, 4).map((o) => o.key);
    const { commitTs } = await this.resolving(
      () =>
        this.services.rpc(staged!.regionId, "commit1pc", {
          ...staged!.req,
          txId,
          ...(lockOwnerId ? { lockOwnerId } : {}),
        }),
      false,
      conflictKeys,
    );
    if (lockOwnerId) this.lockedRegions.delete(staged!.regionId);
    return commitTs;
  }
  /**
   * Single-Writer HLC Read-Fence (Q2b): 書込先が単一 Region W に閉じ、他は読取専用 R_i だけの分散取引。
   * 1. W.prepareSingleWriter (W 自身の readSpans 検証 + commitTs = nextHlcAfter(prepTs) 固定 + W.HLC >= commitTs)
   * 2. R_i.refresh(readTs, commitTs) を並列実行 (R_i 読取区間検証 + R_i.HLC >= commitTs + 非オンライン DDL 柵検査)
   * 3. W.commitSingleWriter(commitTs) で単一合意点確定 (TxDO RPC 0 回・R_i 書込 0 回・3 RTT)
   */
  private async commitSingleWriterPath(
    txId: string,
    writePart: Participant,
    readOnlyParts: readonly Participant[],
    onCommitSent: () => void,
  ): Promise<HlcBytes> {
    const { rpc, runtime, faults } = this.services;
    const expiresAtMs = runtime.now() + this.intentTtlMs;
    const [stagedW] = await this.stageLargeParticipants(txId, [writePart], expiresAtMs);
    const lockOwnerId = this.lockedRegions.has(stagedW!.regionId) ? this.lockOwnerId : undefined;
    const writeConflictKeys = writePart.req.writeOps.slice(0, 4).map((o) => o.key);
    const observedFloor =
      faults?.swIgnoresObservedClock || !this.maxSeenClock
        ? this.readTs
        : maxTs([this.readTs, this.maxSeenClock]);
    const minReadTs = stagedW!.req.minReadTs ? maxTs([stagedW!.req.minReadTs, observedFloor]) : observedFloor;
    let commitTs: HlcBytes;
    try {
      commitTs = (
        await this.resolving(
          () =>
            rpc(stagedW!.regionId, "prepareSingleWriter", {
              ...stagedW!.req,
              minReadTs,
              txId,
              expiresAtMs,
              ...(lockOwnerId ? { lockOwnerId } : {}),
            }),
          false,
          writeConflictKeys,
        )
      ).commitTs;
    } catch (e) {
      // prepareSingleWriter 適用後の応答喪失・事前ステージ済みチャンク残置時は即座に abort して孤立 intent とロックを回収する (Q2b)。
      if (!isDefinitelyNotCommitted(e) || stagedW!.req.stagedChunkCount) {
        await rpc(stagedW!.regionId, "resolveSingleWriter", {
          txId,
          abort: true,
          ...(lockOwnerId ? { lockOwnerId } : {}),
        }).catch(() => {});
        if (lockOwnerId) this.lockedRegions.delete(stagedW!.regionId);
      }
      throw e;
    }
    const readOnlySpans = normalize(readOnlyParts.flatMap((p) => p.req.readSpans));
    let refreshed: { readonly clean: boolean; readonly conflictKeys?: readonly Uint8Array[] };
    try {
      refreshed = await this.refreshSpans(this.ts!, commitTs, readOnlySpans, txId);
    } catch (e) {
      await rpc(stagedW!.regionId, "resolveSingleWriter", {
        txId,
        abort: true,
        ...(lockOwnerId ? { lockOwnerId } : {}),
      }).catch(() => {});
      if (lockOwnerId) this.lockedRegions.delete(stagedW!.regionId);
      throw e;
    }
    if (!refreshed.clean) {
      await rpc(stagedW!.regionId, "resolveSingleWriter", {
        txId,
        abort: true,
        ...(lockOwnerId ? { lockOwnerId } : {}),
      }).catch(() => {});
      if (lockOwnerId) this.lockedRegions.delete(stagedW!.regionId);
      throw new ConflictError("read span changed", refreshed.conflictKeys ?? writeConflictKeys);
    }
    onCommitSent();
    const res = await rpc(stagedW!.regionId, "commitSingleWriter", {
      txId,
      commitTs,
      ...(lockOwnerId ? { lockOwnerId } : {}),
    });
    if (lockOwnerId) this.lockedRegions.delete(stagedW!.regionId);
    if (res.decision !== "commit") throw new ConflictError("single-writer transaction aborted", writeConflictKeys);
    return res.commitTs;
  }
  /**
   * 通常 Multi-Writer 2PC (Q2c): 事前の tx.register を省き、全参加者 prepare2pc のあと
   * 1 回の tx.commitAndFinalize で登録・確定・全参加者 finalize2pc 配達・前回分のピギーバック forget を行う (3 RTT)。
   */
  private async commitManyFast(txId: string, parts: Participant[]): Promise<HlcBytes> {
    const { tx, runtime } = this.services;
    const expiresAtMs = runtime.now() + this.intentTtlMs;
    const stagedParts = await this.stageLargeParticipants(txId, parts, expiresAtMs);
    let proposed: HlcBytes;
    try {
      proposed = await this.prepareAll(txId, stagedParts, { ddl: false, expiresAt: async () => expiresAtMs });
    } catch (e) {
      await this.abandonFast(txId, expiresAtMs, stagedParts).catch(() => {});
      throw e;
    }
    const forgetTxIds = this.cache.takeForgets(txId);
    try {
      const commitTs = await tx.commitAndFinalize({
        txId,
        readTs: this.readTs,
        commitTs: proposed,
        participants: stagedParts.map((p) => p.regionId),
        expiresAtMs,
        ...(forgetTxIds.length ? { forgetTxIds } : {}),
      });
      for (const p of stagedParts) this.lockedRegions.delete(p.regionId);
      this.cache.queueForget(txId);
      return commitTs;
    } catch (e) {
      // 確定的な拒否 (ConflictError 等) なら未確定が保証されるので参加者の予約を掃除してから元エラーを返す。
      if (isDefinitelyNotCommitted(e)) {
        await this.abandonFast(txId, expiresAtMs, stagedParts).catch(() => {});
        throw e;
      }
      // 確定点 (commitAndFinalize) 送出後の不明障害: 既に確定済みの可能性があるため結果不明とする。
      throw new CommitOutcomeUnknownError("commit outcome is unknown", { cause: e });
    }
  }
  /** 暗黙登録 2PC が未確定のまま中止された際、aborted 墓標を TxDO に立てて全参加者の予約を即時解放する。 */
  private async abandonFast(txId: string, expiresAtMs: number, parts: readonly Participant[]): Promise<HlcBytes | undefined> {
    const { tx, rpc } = this.services;
    const outcome = await tx.decideAbort(txId, expiresAtMs);
    const decision =
      outcome.state === "committed"
        ? ({ decision: "commit", commitTs: outcome.commitTs } as const)
        : ({ decision: "abort" } as const);
    await drainPool([...parts], MAX_REGION_CONCURRENCY, async ({ regionId }) => {
      const lockOwnerId = this.lockedRegions.has(regionId) ? this.lockOwnerId : undefined;
      await rpc(regionId, "finalize2pc", {
        txId,
        ...decision,
        ...(lockOwnerId ? { lockOwnerId } : {}),
      }).catch(() => {});
      if (lockOwnerId) this.lockedRegions.delete(regionId);
    });
    return outcome.state === "committed" ? outcome.commitTs : undefined;
  }
  private async commitMany(txId: string, parts: Participant[], candidate?: string): Promise<HlcBytes> {
    const { tx, meta, runtime } = this.services;
    const expiresAtMs = runtime.now() + this.intentTtlMs;
    const epoch = this.published.schemaEpoch;
    const ddl = candidate !== undefined;
    const stagedParts = await this.stageLargeParticipants(txId, parts, expiresAtMs);
    await tx.register(txId, this.readTs, stagedParts.map((p) => p.regionId), expiresAtMs, ddl);
    return this.settle(txId, async () => {
      if (ddl) await this.resolving(() => meta.reserveDdl(txId, epoch, candidate));
      return this.prepareAll(txId, stagedParts, { ddl, expiresAt: async () => expiresAtMs });
    });
  }
  /** 全参加者を予約し、どの予約の時刻よりも後の時刻を返す。 */
  private async prepareAll(
    txId: string,
    parts: readonly Participant[],
    { ddl, expiresAt, wait = false }: { ddl: boolean; expiresAt: () => Promise<number>; wait?: boolean },
  ): Promise<HlcBytes> {
    const newSchemaEpoch = ddl ? this.published.schemaEpoch + 1 : undefined;
    const prepTimes = [this.readTs];
    await drainPool([...parts], MAX_REGION_CONCURRENCY, async ({ regionId, req }) => {
      const expiresAtMs = await expiresAt();
      const lockOwnerId = this.lockedRegions.has(regionId) ? this.lockOwnerId : undefined;
      const conflictKeys = req.writeOps.slice(0, 4).map((o) => o.key);
      const send = () =>
        this.services.rpc(regionId, "prepare2pc", {
          ...req,
          txId,
          expiresAtMs,
          newSchemaEpoch,
          ...(lockOwnerId ? { lockOwnerId } : {}),
        });
      prepTimes.push((await this.resolving(send, wait, conflictKeys)).prepTs);
    });
    return nextHlcAfter(maxTs(prepTimes));
  }
  /** 登録済みの取引を、予約から全参加者への適用まで進める。決定の前に失敗すれば、中止を全参加者に配ってから投げる。 */
  private async settle(txId: string, prepare: () => Promise<HlcBytes>): Promise<HlcBytes> {
    const { tx } = this.services;
    let commitTs: HlcBytes;
    let decisionSent = false;
    try {
      const proposed = await prepare();
      decisionSent = true;
      commitTs = await tx.decideCommit(txId, proposed);
    } catch (e) {
      let committed: HlcBytes | undefined;
      try {
        committed = await this.abandon(txId);
      } catch (abandonErr) {
        if (decisionSent && !isDefinitelyNotCommitted(e)) {
          throw new CommitOutcomeUnknownError("commit outcome is unknown", { cause: e });
        }
        throw isDefinitelyNotCommitted(e) ? e : abandonErr;
      }
      if (committed) return committed;
      throw e;
    }
    // ここからは不可逆。応答喪失時も abort に戻さず、同じ決定を再送する。
    // finalize の完了を確認できなかった場合は結果不明として返し、残りの配達は TxDO のアラームに委ねる。
    try {
      await tx.driveFinalize(txId, true);
    } catch (e) {
      throw new CommitOutcomeUnknownError("commit outcome is unknown", { cause: e });
    }
    // forget は決定記録の早期回収に過ぎない (失敗しても TxDO のアラームが COMMIT_RETRY_BUDGET_MS 後に回収する)。
    try {
      await tx.forget(txId);
    } catch {
      // ignore
    }
    return commitTs;
  }

  /**
   * 取引の中の DDL を、全ての書込と一緒に 1 つの epoch で公開する (Q9)。1 つ前の版はどの Region も残さないので、確定した後の書込が
   * 旧表に入ることはない (条件 2)。掃除は、全 Region の適用後に MetaDO が公開と同時に記録したものから始める (条件 3)。
   */
  private async commitStaged(hold: SchemaHold, { candidate, catalog }: StagedCatalog) {
    this.checkOpen();
    const { meta, rpc, faults } = this.services;
    const { txId } = hold;
    this.hold = undefined;
    // 落とした表・外した索引・SAVEPOINT で消えた表への書込は、もう誰にも読まれない。作った表に墓標は要らない。
    const writes = this.close().filter((op) => {
      const h = header(op.key);
      if (!h) return true;
      const table = catalog.tablesById.get(h.tableId);
      const live =
        table &&
        (h.space === "f" ||
          h.indexId === 0 ||
          table.indexes.some((i) => i.indexId === h.indexId));
      return live && !(op.kind === "delete" && this.isOwn(point(op.key)));
    });
    // 読んだ区間は、空の範囲も含めて全て検証する (条件 1)。作った表の区間は handOver が除いている。
    const reads = faults?.lostConcurrentWrite ? [] : this.reads.spans();
    const expiresAt = async () => (await this.keepAlive(hold), hold.expiresAtMs);
    const { parts, early } = this.splitOversized(this.partition(reads, writes, true));
    const commitTs = await this.settle(txId, async () => {
      for (const [tableId, last] of this.maxWrittenRowid)
        if (catalog.tablesById.has(tableId)) await this.cache.rowids.cover(tableId, this.rowidCount(tableId, last));
      await expiresAt();
      await meta.sealDdl(txId, candidate, early.length > 0);
      await drainPool([...early], MAX_REGION_CONCURRENCY, async ({ regionId, ...req }) => {
        await expiresAt();
        await this.current(() => rpc(regionId, "stageUnpublishedBatch", { ...req, txId }));
      });
      // 公開済みの既存表に対する書込が 1 MiB を超える場合も、commit 内の事前ステージングで 16 MiB まで扱う。
      const stagedParts = await this.stageLargeParticipants(txId, parts, await expiresAt());
      // 予約は全 Region で排他なので、他の取引の短い 2PC に当たりやすい。長い移行を無駄にしないよう、決着を少し待つ。
      // 相手は待たずに諦めるので、待ち合う輪はできない。
      return this.prepareAll(txId, stagedParts, { ddl: true, expiresAt, wait: true });
    }).catch(async (e: unknown) => {
      // 掃除の記録は、全 Region が中止を記録した後にだけできる。ここで消し切れなくても、MetaDO のアラームが続ける。
      if (early.length) await this.onlineDdl.sweepDroppedTables().catch(() => {});
      throw e;
    });
    this.cache.observe(commitTs);
    await this.cache.catalog.reload().catch(() => this.cache.catalog.drop(this.published.schemaEpoch + 1));
    // 確定は済んでいる。掃除が途中で失敗しても取引は成功で、残りは MetaDO の記録から続ける。
    await this.onlineDdl.recover().catch(() => {});
    return { commitTs };
  }
  /** 予約に載せ切れない Region から、この取引が作った表の行を、先に書く束に分ける。他の表の行は分けられない。 */
  private splitOversized(parts: readonly Participant[]) {
    const size = (op: WriteOp) => op.key.length + (op.kind === "put" ? op.value.length : 0);
    const early: ({ regionId: string; batch: number; writeOps: WriteOp[] } & ReturnType<DistributedTxnHandle["epochs"]>)[] = [];
    const rest = parts.map(({ regionId, req }) => {
      const { routeEpoch, schemaEpoch, writeOps } = req;
      if (writeOps.reduce((n, op) => n + size(op), 0) <= STAGE_BATCH_BYTES) return { regionId, req };
      const kept: WriteOp[] = [];
      let bytes = Infinity;
      let batch = 0;
      for (const op of writeOps) {
        if (!this.isOwn(point(op.key))) {
          kept.push(op);
          continue;
        }
        if ((bytes += size(op)) > STAGE_BATCH_BYTES) {
          early.push({ regionId, routeEpoch, schemaEpoch, batch: batch++, writeOps: [] });
          bytes = size(op);
        }
        early.at(-1)!.writeOps.push(op);
      }
      return { regionId, req: { ...req, writeOps: kept } };
    });
    return { parts: rest, early };
  }
  async rollback() {
    this.close();
    const { hold } = this;
    this.hold = undefined;
    await this.releaseHeldLocks();
    // 届かなければ、期限が来たときに TxDO が中止を配り直す。
    if (hold) await this.abandon(hold.txId).catch(() => {});
  }
}
