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

import { compareBytes, encodeDataTableSpan, nextKeyAfter } from "../codec/key";
import {
  KEYSPACE_END,
  type CatalogDdlMutation,
  type CatalogSnapshot,
  type KeySpan,
  type KvEntry,
  type RegionDescriptor,
} from "../contracts/phase1";
import { ConflictError, NotOwnerError, ResourceLimitError, RetryableSplitError, StaleSchemaError } from "../errors";
import { hlcZero, nextHlcAfter, type HlcBytes } from "../hlc";
import type { RegionRpc } from "../region/region-kernel";
import { sleep, type Runtime } from "../runtime";
import { encodeBatch } from "../storage/mvcc-store";
import { assertReroutable, clip, drainPool, maxTs, MAX_REGION_CONCURRENCY, pushToResolve, rerouteDelayMs } from "../txn/fan-out";
import type { TxRpc } from "../txn/txdo";
import type { WorkerCache } from "../txn/worker-cache";
import { header, indexEntry, indexSpan, tableSpans, wholeSpace } from "./ddl-kv";
import { ddlRequest, needsScan, type MetaRpc, type OnlineDdlJob, type TableSweep } from "./meta-kernel";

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
export type OnlineDdlMutation =
  | (Extract<CatalogDdlMutation, { kind: "create_index" }> & { readonly kind_: "local" | "global" })
  | Extract<CatalogDdlMutation, { kind: "drop_index" }>;

/**
 * F1 の段階で進めてよい変更か。名前を変える DDL は、旧版の書込を新しい版から見えなくするので対象にしない。
 * 一意索引の作成は、既存の行どうしの重複を backfill が見つける手順のモデルがまだないので対象にしない (Q4)。
 */
export function isOnlineDdl(op: CatalogDdlMutation): op is OnlineDdlMutation {
  return op.kind === "drop_index" || (op.kind === "create_index" && op.kind_ !== "unique");
}

/** backfill と掃除の 1 ページの行数。書込の 1 トランザクションの長さもこれで抑える。 */
const SCAN_ROWS = 256;
/** 走査の位置を MetaDO に記録する間隔 (ページ数)。協調側が消えると、最後の記録の後のページをやり直す。 */
const CHECKPOINT_PAGES = 16;
/** 他の者が先へ進めた版を読み直して続ける回数の上限。 */
const MAX_STALE = 64;
/** 1 回の RPC と WAL の 1 バッチに載せるバイト数の目安。 */
const BATCH_BYTES = 1 << 20;
/** 借用が切れるのを待つ間に、早く返されていないかを確かめる間隔。 */
const LEASE_POLL_MS = 100;
const MAX_WAIT_STEP_MS = 32;

type Blocked = { blockingTxIds: string[]; blockingRegionId: string };

export class OnlineDdlCoordinator {
  constructor(
    private readonly services: OnlineDdlServices,
    private readonly cache: WorkerCache,
  ) {}

  /** op を最後まで進め、終わった後のカタログを返す。 */
  async execute(op: OnlineDdlMutation): Promise<CatalogSnapshot> {
    const { meta, runtime } = this.services;
    const jobId = runtime.uuid();
    for (;;) {
      const started = await meta.startOnlineDdl(jobId, op);
      if (started.status === "unchanged") break;
      if (started.status === "blocked_by_ddl") {
        await this.finishOffline(started.blockingTxId);
        continue;
      }
      const job = await this.drive(started.job.jobId);
      // 途中で諦めた文の送り直しは、残っていたジョブの結果を自分の結果とする。他の DDL なら、終わったので始め直す。
      if (job.jobId !== jobId && job.request !== ddlRequest(op)) continue;
      if (job.failure !== undefined) throw new ResourceLimitError(job.failure);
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
      return await this.backfill(job, maxPages);
    } catch (e) {
      if (!(e instanceof ResourceLimitError)) throw e;
      await this.services.meta.cancelOnlineDdl(job.jobId, job.epoch, e.message.replace(/^resource limit exceeded: /, ""));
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
      const { blockingTxIds, clock } = await this.services.rpc(regionId, "fenceSchemaEpoch", epoch);
      if (!blockingTxIds.length) return clock;
      await this.settle(blockingTxIds, regionId, wait);
    }
  }

  // ---- 表と索引の走査 ----

  // S は、reorg の公開後に各 Region が発行した時刻の最大値。それより前の版で書いた DML は、公開の前に全て決着している
  // ので必ず S 以前の行として読め、S より後の変更は全て DML 自身が索引にも書く。
  private async backfill(job: OnlineDdlJob, maxPages: number): Promise<number> {
    const { rpc, meta } = this.services;
    const { jobId: backfillId, index, epoch } = job;
    const rows = encodeDataTableSpan(index.tableId);
    const table = (await meta.getCatalog()).tablesById.get(index.tableId);
    if (!table) throw new StaleSchemaError(epoch, epoch + 1);
    let { snapshotTs } = job;
    if (!snapshotTs) {
      const clocks: HlcBytes[] = [];
      await this.broadcast(index.kind === "local" ? [rows] : [rows, indexSpan(index)], async (r) =>
        void clocks.push(await rpc(r.regionId, "pinBackfill", { ...epochs(r, epoch), backfillId })),
      );
      snapshotTs = (await meta.recordOnlineDdl(backfillId, epoch, { snapshotTs: maxTs(clocks) }))?.snapshotTs;
      if (!snapshotTs) return 0;
    }
    const ts = snapshotTs;
    return this.scan(job, rows, ts, maxPages, async (routes, page) => {
      // 表の行だけを読む。同じ区間には、その表の他のローカル索引のエントリも並んでいる。
      const entries = page.filter(({ key }) => header(key)?.indexId === 0).map(({ value }) => indexEntry(table, index, value));
      await this.toOwners(routes, entries, (r, entries) =>
        this.unblocked(() => rpc(r.regionId, "applyBackfillBatch", { ...epochs(r, epoch), backfillId, snapshotTs: ts, entries })),
      );
    });
  }

  // absent の公開時点で、エントリを書く版 (write_only) の保持者はいない。増えることはないので 1 回の走査で消し切れる。
  // 1 つ前の delete_only が後から残す墓標は、通常の GC が回収する。
  private async sweep(job: OnlineDdlJob, maxPages: number): Promise<number> {
    const { rpc } = this.services;
    const { index, epoch } = job;
    const sweepTs = job.snapshotTs!;
    return this.scan(job, indexSpan(index), undefined, maxPages, async (routes, page) => {
      const dead = page.filter(({ key }) => header(key)?.indexId === index.indexId);
      await this.toOwners(routes, dead, (r, entries) => {
        const req = { ...epochs(r, epoch), sweepTs, keys: entries.map((e) => e.key) };
        return this.unblocked(() => rpc(r.regionId, "sweepIndexBatch", req));
      });
    });
  }

  /** span を記録済みの位置から 1 ページずつ読み、work に渡す。 */
  private async scan(
    { jobId, epoch, cursor }: OnlineDdlJob,
    { startKey, endKey }: KeySpan,
    readTs: HlcBytes | undefined,
    maxPages: number,
    work: (routes: RegionDescriptor[], page: KvEntry[]) => Promise<void>,
  ): Promise<number> {
    const { rpc, meta } = this.services;
    let at = cursor ?? startKey;
    const nextPage = async () => {
      at = await this.routed(async (routes) => {
        const r = ownerOf(routes, at);
        const [span] = clip([{ startKey: at, endKey }], r.span);
        if (!span) return endKey;
        const req = { ...epochs(r, epoch), span, limit: SCAN_ROWS, ...(readTs ? { readTs } : {}) };
        const res = await this.unblocked(() => rpc(r.regionId, "scan", req));
        if (res.status !== "ok") throw Error("a scan without an uncertainty window cannot be bumped");
        await work(routes, res.value);
        return res.value.length < SCAN_ROWS ? span.endKey : nextKeyAfter(res.value.at(-1)!.key);
      });
      return compareBytes(at, endKey) >= 0;
    };
    return inPages(maxPages, nextPage, async (scanned) => !!(await meta.recordOnlineDdl(jobId, epoch, { cursor: at, scanned })));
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
  private async toOwners(
    routes: RegionDescriptor[],
    entries: readonly KvEntry[],
    send: (r: RegionDescriptor, entries: KvEntry[]) => Promise<unknown>,
  ) {
    const jobs: { r: RegionDescriptor; entries: KvEntry[]; bytes: number }[] = [];
    for (const entry of entries) {
      const r = ownerOf(routes, entry.key);
      const bytes = entry.key.length + entry.value.length;
      // 1 件だけで上限を超えるエントリは、何度送っても書けない。
      if (bytes > BATCH_BYTES) encodeBatch([{ kind: "put", ...entry }]);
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
      const { blockingTxIds, blockingRegionId } = res as unknown as Blocked;
      await this.settle(blockingTxIds, blockingRegionId, wait);
    }
  }
  /** 生きている取引は中止させずに少し待つ。期限が過ぎれば TxDO が中止する。 */
  private async settle(txIds: readonly string[], regionId: string, wait: number) {
    let open = false;
    for (const txId of txIds) if (!(await pushToResolve(this.services, txId, { regionId }))) open = true;
    if (open) await sleep(this.services.runtime, Math.min(2 ** Math.min(wait, 5), MAX_WAIT_STEP_MS));
  }
  /** 協調側の消えた非オンライン DDL を片付ける。生きていれば、DDL どうしの競合として断る。 */
  private async finishOffline(txId: string) {
    if (!(await pushToResolve(this.services, txId))) throw new ConflictError("schema change in progress");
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
const ownerOf = (routes: RegionDescriptor[], key: Uint8Array) =>
  routes.find((r) => compareBytes(r.span.startKey, key) <= 0 && compareBytes(key, r.span.endKey) < 0)!;
