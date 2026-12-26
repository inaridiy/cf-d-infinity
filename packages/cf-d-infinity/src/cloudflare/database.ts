// Worker の入口: Service Binding の RPC (DinfDatabase) と Hrana over HTTP (handleDinfRequest)。
//
// 取引の入口 (DistributedTxnClient) と MetaDO の写し (WorkerCache) は isolate に 1 つで、要求をまたいで使い回す
// (カタログの借用と rowid の予約を要求ごとにやり直さないため)。作るのは最初の要求の中で、モジュールの評価時ではない
// (Workers は大域の評価中に乱数や I/O を許さない)。DO の stub は送るたびに namespace から作るので、要求をまたがない。

import { RpcTarget, WorkerEntrypoint } from "cloudflare:workers";
import { EngineExecutor, type EngineSession } from "../api/executor";
import { handleHrana, LocalHranaHost } from "../api/hrana";
import {
  enveloped,
  type Envelope,
  type ExecOptions,
  type WireBackupInfo,
  type WireRegionRoute,
  type WireRegionStats,
  type WireRestoreResult,
  type WireResult,
  type WireStatement,
} from "../api/wire";
import { BackupDriver, type BackupOptions } from "../backup/backup";
import { RestoreDriver, type RestoreOptions, type RestoreServices } from "../backup/restore";
import { bytesToHex } from "../codec/key";
import { readBackupSlice, type BackupSlice } from "../dump/read";
import { raiseRowid } from "../dump/rowid";
import type { RegionDescriptor } from "../contracts/phase1";
import { ConflictError, NotOwnerError, UnsupportedError } from "../errors";
import type { SplitRequest } from "../meta/meta-kernel";
import { sleep, systemRuntime, type Runtime } from "../runtime";
import { scanRegionStats } from "../split/region-probe";
import { SplitYieldError } from "../split/split-policy";
import { drainPool } from "../txn/fan-out";
import { DistributedTxnClient } from "../txn/txn-client";
import { WorkerCache } from "../txn/worker-cache";
import { executorRpcOverStubs } from "./mpp-executor-do";
import type { DinfMppEnv } from "./query-do";
import { cloudflareR2 } from "./r2-bucket-adapter";
import { sessionRoute, type SessionStubLike } from "./session-do";
import {
  catalogLeaseMsOf,
  doNamePrefixOf,
  locationHintOf,
  provisionOverStubs,
  servicesFromEnv,
  splitThresholdBytesOf,
  transportOptionsFromEnv,
  type DinfEnv,
  type DinfServices,
  type KernelStubLike,
  type NamespaceLike,
  type RegionStubLike,
} from "./worker-rpc";

/** isolate に 1 つの実行の一式。 */
export interface DinfIsolate {
  readonly runtime: Runtime;
  /** DO への RPC の一式 (Region・TxDO・MetaDO)。Tier 1 の取引と Tier 2 の問い合わせが同じものを使う。 */
  readonly services: DinfServices;
  /**
   * MetaDO の写しと、この isolate が見た最も新しい時刻 (observedTs)。Tier 1 (connectLocal・DinfDatabase・Hrana) と
   * Tier 2 (connectMpp) が共有するので、確定した書込は同じ isolate の後の分散問い合わせからすぐ見える。
   */
  readonly cache: WorkerCache;
  readonly client: DistributedTxnClient;
  readonly executor: EngineExecutor;
  /** baton なしで来てその場で閉じる Hrana の stream を処理する場所。 */
  readonly local: LocalHranaHost;
}

const isolates = new WeakMap<object, DinfIsolate>();

/** env (isolate ごとに同じ物) に結び付けた実行の一式。runtime は試験だけが差し替える。 */
export function isolateFor(env: DinfEnv, runtime: Runtime = systemRuntime): DinfIsolate {
  let iso = isolates.get(env);
  if (!iso) {
    const services = servicesFromEnv(env, runtime);
    const cache = new WorkerCache(services.meta, runtime, {
      workerId: `worker-${runtime.uuid()}`,
      catalogLeaseMs: catalogLeaseMsOf(env),
    });
    const client = new DistributedTxnClient({ ...services, cache });
    const executor = new EngineExecutor(client, { runtime });
    const local = new LocalHranaHost({ runtime, openSession: () => executor.openSession() });
    iso = { runtime, services, cache, client, executor, local };
    isolates.set(env, iso);
  }
  return iso;
}

/**
 * 環境の束縛から、バックアップと復元の進行役が使う一式を作る。部品を写す実行と入れる実行は DinfMppExecutor に頼むので、
 * その束縛 (DINF_MPP_EXECUTOR) が要る。置き場は DINF_R2 の、DINF_DO_NAME_PREFIX を付けない場所である。
 */
export function backupServicesFromEnv(env: DinfEnv, iso: DinfIsolate): RestoreServices {
  const ns = (env as Partial<DinfMppEnv>).DINF_MPP_EXECUTOR;
  if (!ns) throw new UnsupportedError("backup and restore need the DINF_MPP_EXECUTOR binding (DinfMppExecutor)");
  const opts = transportOptionsFromEnv(env, iso.runtime);
  return {
    ...iso.services,
    cache: iso.cache,
    backups: cloudflareR2(env.DINF_R2, { runtime: iso.runtime }),
    executor: executorRpcOverStubs(ns as unknown as NamespaceLike<KernelStubLike>, opts),
    sourcePrefix: doNamePrefixOf(env) ?? "",
    provision: provisionOverStubs(env.DINF_REGION as unknown as NamespaceLike<RegionStubLike>, opts),
  };
}

/** handleDinfRequest の設定。既定は Fail-Closed (空でない DINF_AUTH_TOKEN が必須)。 */
export interface DinfHttpOptions {
  /**
   * DINF_AUTH_TOKEN が未設定 (undefined) のときだけ無認証の HTTP Hrana 要求を許す。
   * 誤設定を防ぐため、空文字 ("") や空白のみの DINF_AUTH_TOKEN が与えられた場合は true でも拒否する。
   */
  readonly allowUnauthenticated?: boolean;
}

/**
 * Hrana over HTTP (`/v2`, `/v3`, `/v2/pipeline`, `/v3/pipeline`)。それ以外の道は 404。
 * 既定で Fail-Closed とし、空でない `DINF_AUTH_TOKEN` がない場合は Hrana 経路を 401 で拒否する。
 */
export async function handleDinfRequest(request: Request, env: DinfEnv, opts: DinfHttpOptions = {}): Promise<Response> {
  const iso = isolateFor(env);
  const rawToken = env.DINF_AUTH_TOKEN;
  const openAllowed = opts.allowUnauthenticated === true && rawToken === undefined;
  const res = await handleHrana(request, {
    local: iso.local,
    route: sessionRoute(env.DINF_SESSION as unknown as NamespaceLike<SessionStubLike> | undefined, iso.runtime, {
      locationHint: locationHintOf(env),
    }),
    ...(openAllowed ? {} : { authToken: typeof rawToken === "string" ? rawToken : "" }),
  });
  return res ?? new Response("not found", { status: 404 });
}

/** Service Binding の向こうの接続 1 本。呼び出し側の stub が捨てられたら、開いた取引を巻き戻す。 */
export class DinfSqlSession extends RpcTarget {
  constructor(private readonly session: EngineSession) {
    super();
  }
  execute(stmt: WireStatement): Promise<Envelope<WireResult & { readonly inTransaction: boolean }>> {
    return enveloped(() => this.session.execute(stmt));
  }
  batch(stmts: WireStatement[]): Promise<Envelope<WireResult[]>> {
    return enveloped(() => this.session.batch(stmts));
  }
  inTransaction(): boolean {
    return this.session.inTransaction();
  }
  close(): Promise<void> {
    return this.session.close();
  }
  [Symbol.dispose](): void {
    void this.session.close();
  }
}

/**
 * Service Binding の入口 (wrangler.jsonc の services[].entrypoint = "DinfDatabase")。アプリ側は
 * `cf-d-infinity/client` の connect(env.DB) で D1 互換の D1Database を得る。誤りは封筒に包んで返す
 * (RPC は誤りの code を運ばない)。
 */
export class DinfDatabase extends WorkerEntrypoint<DinfEnv> {
  execute(stmt: WireStatement, opts?: ExecOptions): Promise<Envelope<WireResult>> {
    return enveloped(() => isolateFor(this.env).executor.execute(stmt, opts));
  }
  batch(stmts: WireStatement[], opts?: ExecOptions): Promise<Envelope<WireResult[]>> {
    return enveloped(() => isolateFor(this.env).executor.batch(stmts, opts));
  }
  async openSession(opts?: ExecOptions): Promise<DinfSqlSession> {
    return new DinfSqlSession(await isolateFor(this.env).executor.openSession(opts));
  }
  /**
   * 表の名前 (名前の順)。MetaDO から読み直したカタログを使うので、他の Worker の DDL も借用の期限を待たずに見える。
   * `SELECT name FROM sqlite_master` は借用中の写しを読むので、他の Worker の直前の DDL を見落とすことがある。
   */
  tables(): Promise<Envelope<string[]>> {
    return enveloped(async () => {
      const catalog = await isolateFor(this.env).cache.catalog.reload();
      return [...catalog.tablesById.values()].map((t) => t.name).sort();
    });
  }
  /**
   * 現在の全 Region の行数・容量・推奨分割キーの統計と、分割の希望の状態を返す (Service Binding 運用観測 API)。
   * fast=true のときは DO SQLite の行走査を行わず databaseBytes のみを O(1) で取得する。そうでなければ、行数とバイト数を
   * ページに分けて数える (1 回の呼び出しで Region を長く止めない。数は一時点のものではない)。
   * 同時に数える Region は最大 4 つ。
   */
  regions(opts?: { readonly fast?: boolean }): Promise<Envelope<WireRegionStats[]>> {
    return enveloped(async () => {
      const iso = isolateFor(this.env);
      const routes = await iso.services.meta.routes();
      const wishes = new Map((await iso.services.meta.splitWishes()).map((w) => [w.regionId, w]));
      const out: WireRegionStats[] = new Array(routes.length);
      await drainPool(
        routes.map((route, idx) => ({ route, idx })),
        4,
        async ({ route, idx }) => {
          const s = opts?.fast
            ? {
                ...(await iso.services.rpc(route.regionId, "storageStats")),
                liveRows: 0, liveBytes: 0, overflowChunks: 0, overflowBytes: 0, tombstones: 0, suggestedSplitKey: null,
              }
            : await scanRegionStats(iso.services.rpc, route.regionId);
          const wish = wishes.get(route.regionId);
          out[idx] = {
            ...wireRouteOf(route),
            lifecycle: s.lifecycle,
            seq: s.seq,
            flushedSeq: s.flushedSeq,
            liveRows: s.liveRows,
            liveBytes: s.liveBytes,
            overflowChunks: s.overflowChunks,
            overflowBytes: s.overflowBytes,
            tombstones: s.tombstones,
            activeGenerations: s.activeGenerations,
            databaseBytes: s.databaseBytes,
            suggestedSplitKeyHex: s.suggestedSplitKey ? bytesToHex(s.suggestedSplitKey) : null,
            ...(wish ? { split: { state: wish.state, tries: wish.tries, reason: wish.reason, nextAtMs: wish.notBeforeMs } } : {}),
          };
        },
      );
      return out;
    });
  }
  /**
   * 指定 Region を無停止 Split (P -> L, R) する (Service Binding 運用 Split API)。
   * splitKeyHex を省略した場合は Region のバイト重み中央値キーを自動採用する。
   *
   * Split を始めるのは MetaDO のアラームだけ (Q3b)。ここでは希望を記録し、決着するまで待つ。閾値・下限・冷却は通らず、1 度だけ
   * 試す。同じ splitId で呼び直せば同じ結果が返り、呼んだ側が途中で消えても分割は最後まで進む。待っている DDL に譲って中止
   * した場合は、取り直せる誤り (SQLITE_BUSY) を返す。新しい splitId で呼び直すこと。
   */
  splitRegion(
    regionId: string,
    splitKeyHex?: string,
    splitId?: string,
  ): Promise<Envelope<{ readonly left: WireRegionRoute; readonly right: WireRegionRoute }>> {
    return enveloped(async () => {
      const iso = isolateFor(this.env);
      const { meta } = iso.services;
      const id = splitId ?? iso.runtime.uuid();
      const splitKey = splitKeyHex !== undefined ? parseStrictHexKey(splitKeyHex) : null;
      let request = await meta.requestSplit(id, regionId, splitKey);
      for (let attempt = 0; request.state === "open"; attempt++) {
        await sleep(iso.runtime, Math.min(250, 25 * 2 ** Math.min(attempt, 4)));
        request = (await meta.splitRequest(id)) ?? request;
      }
      if (request.state !== "committed" || !request.left || !request.right) throw splitRequestError(request);
      const stale = await iso.cache.routes.get().catch(() => undefined);
      if (stale) await iso.cache.routes.renew(stale).catch(() => undefined);
      return { left: wireRouteOf(request.left), right: wireRouteOf(request.right) };
    });
  }
  /**
   * ある 1 つの時刻のデータベース全体を R2 (backups/<id>/) に置く (Service Binding 運用 API)。HTTP の入口からは呼べない。
   * id を省けば時刻から名前を作る。同じ id で呼び直すと、終わっていれば同じ答えを返し、途中で止まっていれば最初から取り直す。
   */
  backup(id?: string, opts?: BackupOptions): Promise<Envelope<WireBackupInfo>> {
    return enveloped(() => new BackupDriver(backupServicesFromEnv(this.env, isolateFor(this.env)), opts).backup(id));
  }
  /** 終わったバックアップと、目録の無いもの (進行中か、途中で止まった)。 */
  backups(): Promise<Envelope<WireBackupInfo[]>> {
    return enveloped(() => new BackupDriver(backupServicesFromEnv(this.env, isolateFor(this.env))).list());
  }
  /** バックアップを消す。消した id は二度と使えない。more が true なら、残りを消すためにもう一度呼ぶ。 */
  deleteBackup(id: string): Promise<Envelope<{ readonly deleted: number; readonly more: boolean }>> {
    return enveloped(() => new BackupDriver(backupServicesFromEnv(this.env, isolateFor(this.env))).delete(id));
  }
  /**
   * 1 度も使われていないデータベース (新しい DINF_DO_NAME_PREFIX で配置したもの) に、バックアップを戻す。終わるまで、
   * このデータベースへの他の要求は DINF_RESTORING の誤りになる。途中で止まったら、同じ id で呼び直せば続きを進める。
   */
  restore(id: string, opts?: RestoreOptions): Promise<Envelope<WireRestoreResult>> {
    return enveloped(() =>
      new RestoreDriver(backupServicesFromEnv(this.env, isolateFor(this.env)), { splitThresholdBytes: splitThresholdBytesOf(this.env), ...opts }).restore(id),
    );
  }
  /**
   * バックアップ id の目録 (key が null) か部品 key の、offset から length バイト (1 回に 8 MiB まで) を返す。論理ダンプ
   * (`cf-d-infinity dump`) が読む。SQL の文面への変換は呼ぶ側で行うので、Worker は R2 のオブジェクトを 1 つ読むだけである。
   */
  readBackup(id: string, key: string | null, offset: number, length: number): Promise<Envelope<BackupSlice>> {
    return enveloped(() => readBackupSlice(cloudflareR2(this.env.DINF_R2, { runtime: isolateFor(this.env).runtime }), id, key, offset, length));
  }
  /**
   * 表 table が自動で採番する rowid を、after より後にする。論理ダンプの読み込み (`cf-d-infinity load`) が、
   * `sqlite_sequence` の行 (AUTOINCREMENT の番号) を移すのに使う。行は書かない。
   */
  raiseRowid(table: string, after: bigint): Promise<Envelope<null>> {
    return enveloped(async () => {
      await raiseRowid(isolateFor(this.env).cache, table, BigInt(after));
      return null;
    });
  }
  override fetch(request: Request): Promise<Response> {
    return handleDinfRequest(request, this.env);
  }
}

/** 中止で決着した希望の理由を、調整役が投げた誤りと同じ型と文面に戻す。 */
function splitRequestError(request: SplitRequest): Error {
  const { name, message } = request.error ?? { name: "ConflictError", message: "conflict: split aborted" };
  if (name === "ConflictError") return new ConflictError(message.replace(/^conflict: /, ""));
  if (name === "NotOwnerError") return new NotOwnerError(request.regionId, 0, message);
  if (name === "RangeError") return new RangeError(message);
  if (name === "SplitYieldError") return new SplitYieldError(request.regionId);
  const e = new Error(message);
  e.name = name;
  return e;
}

function wireRouteOf(r: RegionDescriptor): WireRegionRoute {
  return {
    regionId: r.regionId,
    routeEpoch: r.routeEpoch,
    startKeyHex: bytesToHex(r.span.startKey),
    endKeyHex: bytesToHex(r.span.endKey),
  };
}

function parseStrictHexKey(hex: string): Uint8Array {
  if (hex.length === 0 || hex.length % 2 !== 0 || !/^[0-9a-fA-F]+$/.test(hex)) {
    throw new RangeError(`splitKeyHex must be a non-empty even-length hex string: ${hex}`);
  }
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++) {
    out[i] = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return out;
}
