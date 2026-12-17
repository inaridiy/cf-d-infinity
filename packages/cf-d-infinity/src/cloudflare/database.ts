// Worker の入口: Service Binding の RPC (DinfDatabase) と Hrana over HTTP (handleDinfRequest)。
//
// 取引の入口 (DistributedTxnClient) と MetaDO の写し (WorkerCache) は isolate に 1 つで、要求をまたいで使い回す
// (カタログの借用と rowid の予約を要求ごとにやり直さないため)。作るのは最初の要求の中で、モジュールの評価時ではない
// (Workers は大域の評価中に乱数や I/O を許さない)。DO の stub は送るたびに namespace から作るので、要求をまたがない。

import { RpcTarget, WorkerEntrypoint } from "cloudflare:workers";
import { EngineExecutor, type EngineSession } from "../api/executor";
import { handleHrana, LocalHranaHost } from "../api/hrana";
import { enveloped, type Envelope, type ExecOptions, type WireResult, type WireStatement } from "../api/wire";
import { systemRuntime, type Runtime } from "../runtime";
import { DistributedTxnClient } from "../txn/txn-client";
import { WorkerCache } from "../txn/worker-cache";
import { sessionRoute, type SessionStubLike } from "./session-do";
import { catalogLeaseMsOf, servicesFromEnv, type DinfEnv, type DinfServices, type NamespaceLike } from "./worker-rpc";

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
    route: sessionRoute(env.DINF_SESSION as unknown as NamespaceLike<SessionStubLike> | undefined, iso.runtime),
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
   * D∞ は sqlite_master を持たないので、表の一覧はここで返す (`cf-d-infinity tables`。列と索引は PRAGMA で読める)。
   */
  tables(): Promise<Envelope<string[]>> {
    return enveloped(async () => {
      const catalog = await isolateFor(this.env).cache.catalog.reload();
      return [...catalog.tablesById.values()].map((t) => t.name).sort();
    });
  }
  override fetch(request: Request): Promise<Response> {
    return handleDinfRequest(request, this.env);
  }
}
