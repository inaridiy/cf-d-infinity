// 索引 1 本のオンライン DDL (F1 式 4 段階、Q4)。書込を 1 度も止めずに索引を作り、外す。
//
//   作成: absent → delete_only → write_only → reorg (backfill) → public
//   削除: public → write_only → delete_only → absent (残ったエントリの掃除)
//
// 1 段ごとに epoch を 1 つ進める。安全性は「有効な版は常に隣り合う 2 つだけ」(f1WindowSafe) に尽きるので、E から E+1 へは
// 必ず次の順で進む。
//
//   1. E より前の版の借用が切れるのを待ち、全 Region に E より前の版を締め切らせる。締め切る前に受け付けた予約は、
//      書き手の Worker が消えた後でも確定し得るので、残らず決着させる。
//   2. 全 Region に E+1 を開かせる。E の書込はその間も受け付ける。
//   3. MetaDO が E+1 を公開する。
//
// 1 と 2 は「Region が 1 度満たせば以後ずっと成り立つ」条件で、Split の子も凍結した親から継ぐ。そのため、現在の経路の
// Region に 1 つずつ届ければよく、途中で分割されても、届いていない区間だけを送り直せば足りる。
//
// 借用の待ちは作法であって、安全性の根拠ではない。正しさは、Region が締め切った版を断ることだけで決まる。借用を待つのは、
// 普通の長さの取引が StaleSchemaError を受け取らずに済むようにするため。
//
// 進みは MetaDO のジョブと各 Region だけが持つ。どの手順も二重に実行して構わないので、協調側はいつ消えてもよく、
// 複数が同時に進めてもよい。消えた場合は recover() か step() か、次に DDL を実行した誰かが続きを終える。走査の位置は
// 何ページかごとにしか記録しないので、続きを終える者は、済んだページを少しだけやり直す。
//
// DROP TABLE の後始末 (落とした表の全キーの掃除) もここで行う。DROP 自体は Q7 の非オンライン DDL で、全 Region が表を
// 知る版を締め切ってから確定する。tableId は使い回さないので、掃除は F1 の段階に数えず、後の DDL も待たせない。掃除の
// 途中で協調側が消えた分は、recover() か step() か、次の DROP TABLE が消す。

import {
  MAX_INDEX_KEY_BYTES,
  decodeFullRawTableRow,
  encodeIndexKeyAndPayload,
  indexMatchesRow,
  sharesRowSpace,
} from "../codec/index-entry";
import {
  compareBytes,
  encodeDataTableSpan,
  encodeOverflowChunkKey,
  nextKeyAfter,
} from "../codec/key";
import { isToastPointer, type RawRowValue } from "../codec/row";
import { assembleToastValue } from "../codec/toast";
import {
  KEYSPACE_END,
  type CatalogDdlMutation,
  type CatalogSnapshot,
  type IndexSchema,
  type KeySpan,
  type KvEntry,
  type RegionDescriptor,
  type TableSchema,
} from "../contracts/phase1";
import { ConflictError, ConstraintError, PredicateEvalError, ResourceLimitError, SqlError, StaleSchemaError } from "../errors";
import { hlcZero, nextHlcAfter, type HlcBytes } from "../hlc";
import { DEFAULT_SCAN_BYTES, type RegionRpc } from "../region/region-kernel";
import { sleep, type Runtime } from "../runtime";
import { encodeBatch } from "../storage/mvcc-store";
import { assertReroutable, clip, drainPool, maxTs, MAX_REGION_CONCURRENCY, pushToResolve, rerouteDelayMs } from "../txn/fan-out";
import type { TxRpc } from "../txn/txdo";
import type { WorkerCache } from "../txn/worker-cache";
import { header, indexSpan, precheckToastIndexSlots, tableSpans, uniqueViolation, wholeSpace } from "./ddl-kv";
import { ddlRequest, needsScan, type DdlFailure, type MetaRpc, type OnlineDdlJob, type TableSweep } from "./meta-kernel";

export interface DdlFaults {
  /** Q4: 直前の epoch の保持者を締め切らずに、次の版を開いて公開する。 */
  twoStepEpochDrift?: boolean;
}
export interface OnlineDdlServices {
  readonly runtime: Runtime;
  readonly rpc: RegionRpc;
  readonly meta: MetaRpc;
  readonly tx: TxRpc;
  readonly faults?: DdlFaults;
}
export type OnlineDdlMutation = Extract<CatalogDdlMutation, { kind: "create_index" | "drop_index" }>;

/** F1 の段階で進めてよい変更か。名前を変える DDL は、旧版の書込を新しい版から見えなくするので対象にしない。 */
export function isOnlineDdl(op: CatalogDdlMutation): op is OnlineDdlMutation {
  return op.kind === "drop_index" || op.kind === "create_index";
}

/** backfill と表の掃除の 1 ページの行数。書込の 1 トランザクションの長さもこれで抑える。 */
const SCAN_ROWS = 256;
/** 索引の掃除が 1 回に見る行数。ほとんどは消さずに通り過ぎる表の行で、値も読まないので、多めに見てよい。 */
const INDEX_SWEEP_ROWS = 1024;
/** 走査の位置を MetaDO に記録する間隔 (ページ数)。協調側が消えると、最後の記録の後のページをやり直す。 */
const CHECKPOINT_PAGES = 16;
/** 他の者が先へ進めた版を読み直して続ける回数の上限。 */
const MAX_STALE = 64;
/** 1 回の RPC と WAL の 1 バッチに載せるバイト数の目安。 */
const BATCH_BYTES = DEFAULT_SCAN_BYTES;
/** 借用が切れるのを待つ間に、早く返されていないかを確かめる間隔。 */
const LEASE_POLL_MS = 100;
const MAX_WAIT_STEP_MS = 32;

type Blocked = {
  blockingTxIds: string[];
  blockingRegionId: string;
  blockingExpiresAtMs?: Readonly<Record<string, number>>;
};

export class OnlineDdlCoordinator {
  constructor(
    private readonly services: OnlineDdlServices,
    private readonly cache: WorkerCache,
  ) {}

  /** op を最後まで進め、終わった後のカタログを返す。jobId が同じなら、前に始めた (誰かが終えたかもしれない) ジョブの続きをする。 */
  async execute(op: OnlineDdlMutation, jobId = this.services.runtime.uuid()): Promise<CatalogSnapshot> {
    const { meta } = this.services;
    for (;;) {
      let started: Awaited<ReturnType<MetaRpc["startOnlineDdl"]>>;
      try {
        started = await meta.startOnlineDdl(jobId, op);
      } catch (e) {
        // `create_index` の `tableId` 不一致など: 自動確定の再試行 (engine.ts) が新しい写しで再束縛できるよう先に取り直す。
        if (e instanceof StaleSchemaError) await this.cache.catalog.reload();
        throw e;
      }
      if (started.status === "unchanged") break;
      if (started.status === "blocked_by_ddl") {
        await this.finishOffline(started.blockingTxId);
        continue;
      }
      const job = await this.drive(started.job.jobId);
      // 途中で諦めた文の送り直しは、残っていたジョブの結果を自分の結果とする。他の DDL なら、終わったので始め直す。
      if (job.jobId !== jobId && job.request !== ddlRequest(op)) continue;
      const { failure } = job;
      if (failure) {
        // この Worker の次の文が、外し終えた索引の途中の版を使い続けないよう、先に取り直す。
        await this.cache.catalog.reload();
        throw failure.code === "constraint"
          ? new ConstraintError(failure.message)
          : failure.code === "eval"
            ? new SqlError(failure.message)
            : new ResourceLimitError(failure.message);
      }
      break;
    }
    return this.cache.catalog.reload();
  }

  /** 協調側が途中で消えたジョブと掃除があれば、最後まで進める。 */
  async recover(): Promise<void> {
    await this.finishJobs();
    await this.sweepDroppedTables();
  }
  /** 次の DDL を妨げるジョブだけを最後まで進める。 */
  async finishJobs(): Promise<void> {
    for (let job; (job = await this.services.meta.activeOnlineDdl()); ) await this.drive(job.jobId);
  }
  async sweepDroppedTables(): Promise<void> {
    for (let sweep; (sweep = await this.services.meta.nextTableSweep()); ) await this.sweepTable(sweep, Infinity);
  }

  /**
   * 残った仕事を 1 回分だけ進める。段階の公開なら 1 段、走査なら最大 maxPages ページ。1 回の実行で送れる RPC の数に
   * 限りがあるので、DO のアラームは done になるまでこれを繰り返す。何も覚えていない別の協調側が続けてよい。
   */
  async step(maxPages: number): Promise<{ done: boolean; pagesProcessed: number }> {
    if (!Number.isSafeInteger(maxPages) || maxPages < 1) throw new RangeError("maxPages");
    const { meta } = this.services;
    const job = await meta.activeOnlineDdl();
    const sweep = job ? null : await meta.nextTableSweep();
    if (!job && !sweep) return { done: true, pagesProcessed: 0 };
    let pagesProcessed = 0;
    try {
      pagesProcessed = job ? await this.advanceJob(job, maxPages) : await this.sweepTable(sweep!, maxPages);
    } catch (e) {
      // 他の協調側が同じジョブを先へ進めた。次の回が、進んだ記録から続ける。
      if (!(e instanceof StaleSchemaError)) throw e;
    }
    const left = (await meta.activeOnlineDdl()) ?? (await meta.nextTableSweep());
    return { done: !left, pagesProcessed };
  }

  private async drive(jobId: string): Promise<OnlineDdlJob> {
    const { meta, runtime } = this.services;
    for (let stale = 0; ; ) {
      const job = await meta.onlineDdl(jobId);
      if (!job) throw Error("unknown online DDL job");
      if (job.done) return job;
      try {
        await this.advanceJob(job, Infinity);
        stale = 0;
      } catch (e) {
        // 他の協調側が同じジョブを先へ進め、Region がこの版の要求を断った。進んだ記録を読み直して続ける。
        if (!(e instanceof StaleSchemaError) || ++stale > MAX_STALE) throw e;
        await sleep(runtime, Math.min(stale, MAX_WAIT_STEP_MS));
      }
    }
  }
  /** ジョブを 1 段進めるか、走査を最大 maxPages ページ進め、進めたページ数を返す。 */
  private async advanceJob(job: OnlineDdlJob, maxPages: number): Promise<number> {
    if (!needsScan(job)) {
      await this.advance(job);
      return 0;
    }
    if (job.direction === "remove") return this.sweep(job, maxPages);
    try {
      return await (job.index.kind === "unique" ? this.backfillUnique(job, maxPages) : this.backfill(job, maxPages));
    } catch (e) {
      // 大きすぎるエントリ・値の重複・部分索引述語の評価誤りは何度やり直しても書けない。索引作成をやめ、途中まで書いたエントリを消す。
      // ConflictError / SnapshotTooOldError を巻き込まないよう、評価誤りは専用の PredicateEvalError だけを捕捉する。
      const failure: DdlFailure | undefined =
        e instanceof ConstraintError ? { code: "constraint", message: e.message }
        : e instanceof PredicateEvalError ? { code: "eval", message: e.message }
        : e instanceof ResourceLimitError ? { code: "resource", message: e.message.replace(/^resource limit exceeded: /, "") }
        : undefined;
      if (!failure) throw e;
      await this.services.meta.cancelOnlineDdl(job.jobId, job.epoch, failure);
      return 0;
    }
  }

  // ---- 1 段の公開 ----

  private async advance(job: OnlineDdlJob) {
    const { rpc, meta, faults } = this.services;
    const { epoch } = job;
    const clocks: HlcBytes[] = [job.snapshotTs ?? hlcZero];
    if (!faults?.twoStepEpochDrift) {
      await this.awaitLeases(epoch);
      await this.broadcast([wholeSpace], async (r) => void clocks.push(await this.fence(r, epoch)));
    }
    // epoch より前の版の DML はもう増えない。どの Region の時計も、適用した全ての確定時刻以上を指している。
    const drainedTs = nextHlcAfter(maxTs(clocks));
    // 次の版を開く Region は、先に時計をそこまで進める。次の版で始まる取引は、どの Region から読み始めても readTs が
    // backfill の S と掃除の時刻より後になるので、public の索引のエントリが全て見え、掃除とも競合しない。
    await this.broadcast([wholeSpace], (r) => rpc(r.regionId, "openSchemaEpoch", epoch + 1, drainedTs));
    await meta.advanceOnlineDdl(job.jobId, epoch, drainedTs);
  }
  private async awaitLeases(epoch: number) {
    const { meta, runtime } = this.services;
    // この Worker の借用は、待たずに新しい版へ移す。
    await this.cache.catalog.reload();
    for (let ms; (ms = await meta.catalogLeaseWaitMs(epoch)) > 0; ) await sleep(runtime, Math.min(ms, LEASE_POLL_MS));
  }
  private async fence({ regionId }: RegionDescriptor, epoch: number): Promise<HlcBytes> {
    for (let wait = 0; ; wait++) {
      const { blockingTxIds, blockingExpiresAtMs, clock } = await this.services.rpc(regionId, "fenceSchemaEpoch", epoch);
      if (!blockingTxIds.length) return clock;
      await this.settle(blockingTxIds, regionId, wait, blockingExpiresAtMs);
    }
  }

  // ---- 表と索引の走査 ----

  // S は、reorg の公開後に各 Region が発行した時刻の最大値。それより前の版で書いた DML は、公開の前に全て決着している
  // ので必ず S 以前の行として読め、S より後の変更は全て DML 自身が索引にも書く。
  private async backfill(job: OnlineDdlJob, maxPages: number): Promise<number> {
    const { rpc, meta } = this.services;
    const { jobId: backfillId, index, epoch } = job;
    const rows = encodeDataTableSpan(index.tableId);
    const table = await this.tableOf(job);
    let { snapshotTs } = job;
    if (!snapshotTs) {
      const clocks: HlcBytes[] = [];
      await this.broadcast(sharesRowSpace(index) ? [rows] : [rows, indexSpan(index)], async (r) =>
        void clocks.push(await rpc(r.regionId, "pinBackfill", { ...epochs(r, epoch), backfillId })),
      );
      snapshotTs = (await meta.recordOnlineDdl(backfillId, epoch, { snapshotTs: maxTs(clocks) }))?.snapshotTs;
      if (!snapshotTs) return 0;
    }
    const ts = snapshotTs;
    return this.scanRows(job, ts, maxPages, async (routes, page) => {
      const entries: KvEntry[] = [];
      for (const row of page) {
        const ent = await this.indexEntryWithToast(routes, epoch, ts, table, index, row);
        if (ent) entries.push(ent);
      }
      if (entries.length === 0) return;
      await this.toOwners(routes, entries, (r, entries) =>
        this.unblocked(() => rpc(r.regionId, "applyBackfillBatch", { ...epochs(r, epoch), backfillId, snapshotTs: ts, entries })),
      );
    });
  }

  /** オンライン backfill 用: 索引列または部分索引 WHERE 列が TOAST 外部化されている場合のみ該当チャンクを水和する。 */
  private async indexEntryWithToast(
    routes: readonly RegionDescriptor[],
    epoch: number,
    readTs: HlcBytes,
    table: TableSchema,
    index: IndexSchema,
    row: KvEntry,
  ): Promise<KvEntry | null> {
    const raw: RawRowValue[] = decodeFullRawTableRow(table, row.value);
    const { whereToastSlots, keyToastSlots, oversizedKey } = precheckToastIndexSlots(table, raw, index);
    const hydrateSlots = async (slots: readonly number[]) => {
      if (slots.length === 0) return;
      for (const colIdx of slots) {
        const ptr = raw[colIdx];
        if (!ptr || !isToastPointer(ptr)) continue;
        const keys = Array.from({ length: ptr.chunkCount }, (_, c) =>
          encodeOverflowChunkKey(row.key, ptr.blobId, c),
        );
        const chunks: Uint8Array[] = new Array(ptr.chunkCount);
        const byRegion = new Map<RegionDescriptor, { idx: number; key: Uint8Array }[]>();
        keys.forEach((k, idx) => {
          const owner = ownerOf(routes, k);
          const list = byRegion.get(owner);
          if (list) list.push({ idx, key: k });
          else byRegion.set(owner, [{ idx, key: k }]);
        });
        for (const [r, items] of byRegion) {
          let done = 0;
          while (done < items.length) {
            const slice = items.slice(done);
            const res = await this.unblocked(() =>
              this.services.rpc(r.regionId, "batchGet", {
                ...epochs(r, epoch),
                readTs,
                keys: slice.map((x) => x.key),
              }),
            );
            if (res.status !== "ok") throw Error("a backfill toast read without an uncertainty window cannot be bumped");
            for (let i = 0; i < res.value.length; i++) {
              const ch = res.value[i];
              if (!ch) throw new ConflictError("missing TOAST overflow chunk during backfill");
              chunks[slice[i]!.idx] = ch;
            }
            done += res.value.length;
          }
        }
        raw[colIdx] = assembleToastValue(ptr, chunks);
      }
    };
    if (whereToastSlots.length > 0) await hydrateSlots(whereToastSlots);
    if (!indexMatchesRow(table, index, raw as import("../value").SqlValue[])) return null;
    if (oversizedKey) throw new ResourceLimitError(`index key exceeds ${MAX_INDEX_KEY_BYTES} bytes`);
    if (keyToastSlots.length > 0) await hydrateSlots(keyToastSlots);
    const ent = encodeIndexKeyAndPayload(table, index, raw as import("../value").SqlValue[]);
    return ent ? { key: ent.key, value: ent.value } : null;
  }

  /**
   * 一意索引の backfill。u/ のキーは列の値だけなので、複数の行が 1 つのキーを取り合う。時刻 S の版として書いて新しい版に
   * 負ける backfill では、負けた相手が別の行のエントリや、別の行が残した墓標でも気付けない (Q4 の一意索引)。
   *
   * そこで S を固定せず、ページごとに今の行を読み、u/ の Region に「読んだ後にキーが変わっていなければ、今の時刻で書く」と
   * 頼む。変わっていた行は新しい時刻で読み直す。読み直しは、その行の DML が確定した分だけ起きる。行が消えていれば済んだことに
   * してよい。以後の INSERT は全て自分でエントリを書く。
   */
  private async backfillUnique(job: OnlineDdlJob, maxPages: number): Promise<number> {
    const { rpc, runtime } = this.services;
    const { index, epoch } = job;
    const table = await this.tableOf(job);
    const keyColumns = index.keyColumns.length;
    return this.scanRows(job, undefined, maxPages, async (routes, page, pageTs) => {
      let groups = [{ rows: page, readTs: pageTs }];
      for (let wait = 0; groups.length; wait++) {
        const stale: KvEntry[] = [];
        // 行の Region の時計が遅れていても、読み直す時刻が、変わったキーの版より後になるようにする。
        const clocks: HlcBytes[] = [pageTs];
        for (const { rows, readTs } of groups) {
          const entries: (KvEntry & { readonly row: KvEntry })[] = [];
          for (const row of rows) {
            const ent = await this.indexEntryWithToast(routes, epoch, readTs, table, index, row);
            if (ent) entries.push({ ...ent, row });
          }
          if (entries.length === 0) continue;
          await this.toOwners(routes, entries, async (r, batch) => {
            const req = { ...epochs(r, epoch), readTs, keyColumns, entries: batch.map(({ key, value }) => ({ key, value })) };
            const { value } = await this.unblocked(() => rpc(r.regionId, "applyUniqueBackfillBatch", req));
            if (value.duplicate !== null) throw uniqueViolation(table, index);
            for (const i of value.stale) stale.push(batch[i]!.row);
            clocks.push(value.clock);
          });
        }
        if (stale.length && wait) await sleep(runtime, Math.min(2 ** Math.min(wait, 5), MAX_WAIT_STEP_MS));
        groups = [];
        await this.toOwners(routes, stale, async (r, rows) => {
          const left: KvEntry[] = [];
          let readTs: HlcBytes | undefined;
          // 行は大きくなっていることがあり、応答は大きさの上限で切れる。続きは、最初の応答で決まった時刻で読む。
          for (let done = 0; done < rows.length; ) {
            const keys = rows.slice(done).map((row) => row.key);
            const at = readTs ? { readTs } : { minReadTs: maxTs(clocks) };
            const res = await this.unblocked(() => rpc(r.regionId, "batchGet", { ...epochs(r, epoch), keys, ...at }));
            if (res.status !== "ok") throw Error("a read without an uncertainty window cannot be bumped");
            readTs ??= res.readTs!;
            res.value.forEach((value, i) => value && left.push({ key: keys[i]!, value }));
            done += res.value.length;
          }
          if (left.length) groups.push({ rows: left, readTs: readTs! });
        });
      }
    });
  }
  private async tableOf({ index, epoch }: OnlineDdlJob) {
    const table = (await this.services.meta.getCatalog()).tablesById.get(index.tableId);
    if (!table) throw new StaleSchemaError(epoch, epoch + 1);
    return table;
  }

  // absent の公開時点で、エントリを書く版 (write_only) の保持者はいない。増えることはないので 1 回の走査で消し切れる。
  // 1 つ前の delete_only が後から残す墓標は、通常の GC が回収する。走査も選別も Region の中で行い、同じ区間に並ぶ表の行は
  // 値もキーも運ばない。
  private async sweep(job: OnlineDdlJob, maxPages: number): Promise<number> {
    const { index, epoch } = job;
    const sweepTs = job.snapshotTs!;
    return this.walk(job, indexSpan(index), maxPages, async (r, span) => {
      const req = { ...epochs(r, epoch), indexId: index.indexId, sweepTs, span, maxRows: INDEX_SWEEP_ROWS, maxBytes: BATCH_BYTES };
      return (await this.unblocked(() => this.services.rpc(r.regionId, "sweepIndexBatch", req))).value;
    });
  }

  /**
   * 索引の表を記録済みの位置から 1 ページずつ読み、表の行だけを work に渡す。readTs を省けば、ページごとに Region が時刻を決め、
   * その時刻を渡す。どちらの場合も、読む時刻より前の未決定の書込は決着させてから読む。
   */
  private scanRows(
    job: OnlineDdlJob,
    readTs: HlcBytes | undefined,
    maxPages: number,
    work: (routes: RegionDescriptor[], rows: KvEntry[], readTs: HlcBytes) => Promise<void>,
  ): Promise<number> {
    return this.walk(job, encodeDataTableSpan(job.index.tableId), maxPages, async (r, span, routes) => {
      // 同じ区間には、行と同じ slot に置く索引の項目 (ローカル索引、宣言した主キーの索引) も並んでいる。Region に、行だけを
      // 読ませる (項目を読んで捨てると、主キーを宣言した表の backfill は、読む行が 2 倍になる)。
      const req = { ...epochs(r, job.epoch), span, limit: SCAN_ROWS, only: { tableId: job.index.tableId, kind: 0, bounded: true }, ...(readTs ? { readTs } : {}) };
      const res = await this.unblocked(() => this.services.rpc(r.regionId, "scan", req));
      if (res.status !== "ok") throw Error("a scan without an uncertainty window cannot be bumped");
      await work(routes, res.value.filter(({ key }) => header(key)?.indexId === 0), readTs ?? res.readTs!);
      return res.more ? nextKeyAfter(res.value.at(-1)!.key) : null;
    });
  }
  /** span を記録済みの位置から 1 束ずつ進める。step は続きの位置を返し、渡された区間を終えたら null を返す。 */
  private async walk(
    { jobId, epoch, cursor }: OnlineDdlJob,
    { startKey, endKey }: KeySpan,
    maxPages: number,
    step: (r: RegionDescriptor, span: KeySpan, routes: RegionDescriptor[]) => Promise<Uint8Array | null>,
  ): Promise<number> {
    let at = cursor ?? startKey;
    const nextPage = async () => {
      at = await this.routed(async (routes) => {
        const r = ownerOf(routes, at);
        const [span] = clip([{ startKey: at, endKey }], r.span);
        return span ? ((await step(r, span, routes)) ?? span.endKey) : endKey;
      });
      return compareBytes(at, endKey) >= 0;
    };
    const record = (scanned: boolean) => this.services.meta.recordOnlineDdl(jobId, epoch, { cursor: at, scanned });
    return inPages(maxPages, nextPage, async (scanned) => !!(await record(scanned)));
  }

  /**
   * 落とした表の全キーを、DROP の確定時刻の墓標で消す。キーを手元へ運ばず、Region が自分の区間を 1 束ずつ消す。
   * ジョブの版は持たない。後の DDL に追い越されて断られたら、公開中の版で送り直す。
   */
  private async sweepTable({ tableId, sweepTs, cursor }: TableSweep, maxPages: number): Promise<number> {
    const { rpc, meta, runtime } = this.services;
    const from = (key: Uint8Array | null) =>
      key ? clip(tableSpans(tableId), { startKey: key, endKey: KEYSPACE_END }) : tableSpans(tableId);
    let todo = from(cursor);
    let { schemaEpoch } = await meta.epochWindow();
    let stale = 0;
    const sweepNext = () =>
      this.routed(async (routes) => {
        const r = ownerOf(routes, todo[0]!.startKey);
        const span = clip([todo[0]!], r.span)[0]!;
        const req = { ...epochs(r, schemaEpoch), sweepTs, span, maxRows: SCAN_ROWS, maxBytes: BATCH_BYTES };
        return (await this.unblocked(() => rpc(r.regionId, "sweepTableBatch", req))).value ?? span.endKey;
      });
    const nextPage = async () => {
      for (;;) {
        try {
          todo = from(await sweepNext());
          stale = 0;
          return !todo.length;
        } catch (e) {
          if (!(e instanceof StaleSchemaError) || ++stale > MAX_STALE) throw e;
          // 確定した非オンライン DDL の公開だけが残っていることがある。協調側が消えていれば、ここで公開する。
          const pending = await meta.pendingDdlTxId();
          if (pending !== null) await pushToResolve(this.services, pending);
          await sleep(runtime, Math.min(stale, MAX_WAIT_STEP_MS));
          ({ schemaEpoch } = await meta.epochWindow());
        }
      }
    };
    return inPages(maxPages, nextPage, async () => {
      await meta.recordTableSweep(tableId, todo[0]?.startKey ?? null);
      return true;
    });
  }
  private async toOwners<E extends KvEntry>(
    routes: RegionDescriptor[],
    entries: readonly E[],
    send: (r: RegionDescriptor, entries: E[]) => Promise<unknown>,
  ) {
    const jobs: { r: RegionDescriptor; entries: E[]; bytes: number }[] = [];
    for (const entry of entries) {
      const r = ownerOf(routes, entry.key);
      const bytes = entry.key.length + entry.value.length;
      // 1 件だけで上限を超えるエントリは、何度送っても書けない。
      if (bytes > BATCH_BYTES) encodeBatch([{ kind: "put", key: entry.key, value: entry.value }]);
      const open = jobs.findLast((j) => j.r === r);
      if (open && open.bytes + bytes <= BATCH_BYTES) {
        open.entries.push(entry);
        open.bytes += bytes;
      } else jobs.push({ r, entries: [entry], bytes });
    }
    await drainPool(jobs, MAX_REGION_CONCURRENCY, async ({ r, entries }) => void (await send(r, entries)));
  }

  // ---- 経路と予約 ----

  /** spans に掛かる全ての Region に send を届ける。届いた Region の子は親の状態を継ぐので、断られた区間だけを送り直す。 */
  private async broadcast(spans: readonly KeySpan[], send: (r: RegionDescriptor) => Promise<unknown>) {
    let todo = spans;
    for (let attempt = 0; todo.length; attempt++) {
      const routes = await this.cache.routes.get();
      const jobs = routes.map((r) => ({ r, spans: clip(todo, r.span) })).filter((job) => job.spans.length);
      const refused: { e: unknown; spans: KeySpan[] }[] = [];
      await drainPool(jobs, MAX_REGION_CONCURRENCY, async ({ r, spans }) => {
        try {
          await send(r);
        } catch (e) {
          assertReroutable(e, attempt);
          refused.push({ e, spans });
        }
      });
      if (refused.length) await this.reroute(refused[0]!.e, routes, attempt);
      todo = refused.flatMap((x) => x.spans);
    }
  }
  /** 経路が変わって断られたら、run を最初からやり直す。 */
  private async routed<T>(run: (routes: RegionDescriptor[]) => Promise<T>): Promise<T> {
    for (let attempt = 0; ; attempt++) {
      const routes = await this.cache.routes.get();
      try {
        return await run(routes);
      } catch (e) {
        await this.reroute(e, routes, attempt);
      }
    }
  }
  private async reroute(e: unknown, stale: RegionDescriptor[], attempt: number) {
    assertReroutable(e, attempt);
    await this.cache.routes.renew(stale);
    await sleep(this.services.runtime, rerouteDelayMs(e, attempt, this.services.runtime));
  }

  private async unblocked<T extends object>(send: () => Promise<T>): Promise<Exclude<T, Blocked>> {
    for (let wait = 0; ; wait++) {
      const res = await send();
      if (!("blockingTxIds" in res)) return res as Exclude<T, Blocked>;
      const { blockingTxIds, blockingRegionId, blockingExpiresAtMs } = res as unknown as Blocked;
      await this.settle(blockingTxIds, blockingRegionId, wait, blockingExpiresAtMs);
    }
  }
  /** 生きている取引は中止させずに少し待つ。期限が過ぎれば TxDO が中止する。 */
  private async settle(
    txIds: readonly string[],
    regionId: string,
    wait: number,
    expiresAtByTx?: Readonly<Record<string, number>>,
  ) {
    let unresolved = false;
    let onlyUnknown = true;
    for (const txId of txIds) {
      const expiresAtMs = expiresAtByTx?.[txId];
      const state = await pushToResolve(this.services, txId, {
        regionId,
        ...(expiresAtMs !== undefined ? { expiresAtMs } : {}),
      });
      if (state !== "resolved") {
        unresolved = true;
        if (state !== "unknown") onlyUnknown = false;
      }
    }
    // 暗黙登録 2PC の forget 済み記録 (unknown) はまず 0ms で Region を再確認する (Q2c)。
    if (unresolved && !(onlyUnknown && wait === 0)) {
      await sleep(this.services.runtime, Math.min(2 ** Math.min(wait, 5), MAX_WAIT_STEP_MS));
    }
  }
  /** 協調側の消えた非オンライン DDL を片付ける。生きていれば、DDL どうしの競合として断る。 */
  private async finishOffline(txId: string) {
    if ((await pushToResolve(this.services, txId)) !== "resolved") throw new ConflictError("schema change in progress");
  }
}

/**
 * next が true (最後まで済んだ) を返すか maxPages に達するまで繰り返し、進めたページ数を返す。位置の記録は、止まるときと
 * CHECKPOINT_PAGES ごとだけ。どのページもやり直してよいので、毎回は記録しない。record が false なら他の者に追い越されている。
 */
async function inPages(
  maxPages: number,
  next: () => Promise<boolean>,
  record: (finished: boolean) => Promise<boolean>,
): Promise<number> {
  for (let pages = 1; ; pages++) {
    const finished = await next();
    const stop = finished || pages >= maxPages;
    if ((stop || pages % CHECKPOINT_PAGES === 0) && (!(await record(finished)) || stop)) return pages;
  }
}
const epochs = ({ routeEpoch }: RegionDescriptor, schemaEpoch: number) => ({ routeEpoch, schemaEpoch });
const ownerOf = (routes: readonly RegionDescriptor[], key: Uint8Array) =>
  routes.find((r) => compareBytes(r.span.startKey, key) <= 0 && compareBytes(key, r.span.endKey) < 0)!;
