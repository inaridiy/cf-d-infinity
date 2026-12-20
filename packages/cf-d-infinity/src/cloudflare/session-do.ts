// Hrana の stream を置く DO (DINF_SESSION)。
//
// 取引を開いたまま返す stream は、後続の要求が同じ接続 (SqlEngine) に届かなければならない。Worker の isolate は要求ごとに
// 変わり得るので、stream ごとに名前の決まった DO に置き、baton にその名前を埋める (`<名前>.<stream>.<番号>`)。名前は
// stream を開く Worker が乱数で決める (呼び出し元に近い場所に作られ、stream どうしは互いの CPU と記憶を奪わない)。
//
// DO が消えれば (退去・再起動) stream も消え、後続の要求は STREAM_EXPIRED を受け取る。開いていた取引の intent は
// 期限で TxDO が中止する。stream の状態は耐久にしない: 接続は SQLite の接続と同じく、切れたら巻き戻る。

import { DurableObject } from "cloudflare:workers";
import { LocalHranaHost, HranaHttpError, httpStatusOf } from "../api/hrana";
import type { HranaStreamHost, HranaVersion, PipelineRequestBody, PipelineResponseBody } from "../api/hrana";
import { EngineSession } from "../api/executor";
import { toWireError, type WireError } from "../api/wire";
import type { TxnClient } from "../contracts/phase1";
import { systemRuntime, type Runtime } from "../runtime";
import { DistributedTxnClient } from "../txn/txn-client";
import { WorkerCache } from "../txn/worker-cache";
import { catalogLeaseMsOf, servicesFromEnv, type DinfEnv, type NamespaceLike } from "./worker-rpc";

/** pipeline の答えの封筒。本文の全体を断る誤りは、HTTP の状態と一緒に運ぶ。 */
export type SessionEnvelope =
  | { readonly ok: true; readonly value: PipelineResponseBody }
  | { readonly ok: false; readonly status: number; readonly error: WireError };

export interface SessionHostDeps {
  readonly runtime: Runtime;
  readonly client: () => TxnClient;
  readonly idleTtlMs?: number;
  readonly maxStreams?: number;
}

/** DINF_SESSION の DO の中身 (Cloudflare の型に依らない)。 */
export class SessionHost {
  private host?: LocalHranaHost;
  private hostKey?: string;

  constructor(private readonly deps: SessionHostDeps) {}

  get openStreams(): number {
    return this.host?.openStreams ?? 0;
  }

  async pipeline(hostKey: string, body: PipelineRequestBody, version: HranaVersion): Promise<SessionEnvelope> {
    try {
      if (this.hostKey !== undefined && this.hostKey !== hostKey)
        throw new HranaHttpError(400, "the baton is not valid here", "BATON_INVALID");
      if (!this.host) {
        const { runtime } = this.deps;
        this.host = new LocalHranaHost({
          runtime,
          hostKey,
          openSession: () => new EngineSession(this.deps.client(), { runtime }),
          ...(this.deps.idleTtlMs !== undefined ? { idleTtlMs: this.deps.idleTtlMs } : {}),
          ...(this.deps.maxStreams !== undefined ? { maxStreams: this.deps.maxStreams } : {}),
        });
        this.hostKey = hostKey;
      }
      return { ok: true, value: await this.host.pipeline(body, version) };
    } catch (e) {
      const error = toWireError(e);
      return { ok: false, status: e instanceof HranaHttpError ? e.status : httpStatusOf(error.code), error };
    }
  }
}

/** Hrana の stream の DO (wrangler.jsonc の class_name)。 */
export class DinfSession extends DurableObject<DinfEnv> {
  private readonly host: SessionHost;

  constructor(ctx: DurableObjectState, env: DinfEnv) {
    super(ctx, env);
    const runtime = systemRuntime;
    let client: TxnClient | undefined;
    this.host = new SessionHost({
      runtime,
      client: () => {
        if (!client) {
          const services = servicesFromEnv(env, runtime);
          const cache = new WorkerCache(services.meta, runtime, {
            workerId: `session-${runtime.uuid()}`,
            catalogLeaseMs: catalogLeaseMsOf(env),
          });
          client = new DistributedTxnClient({ ...services, cache });
        }
        return client;
      },
    });
  }

  pipeline(hostKey: string, body: PipelineRequestBody, version: HranaVersion) {
    return this.host.pipeline(hostKey, body, version);
  }
}

export interface SessionStubLike {
  pipeline(hostKey: string, body: PipelineRequestBody, version: HranaVersion): Promise<SessionEnvelope>;
}

/** 名前の決まった DINF_SESSION の DO に pipeline を送る置き場所。pipeline は冪等でないので送り直さない。 */
export class RemoteHranaHost implements HranaStreamHost {
  constructor(
    private readonly ns: NamespaceLike<SessionStubLike>,
    private readonly hostKey: string,
    private readonly locationHint?: DurableObjectLocationHint,
  ) {}

  async pipeline(body: PipelineRequestBody, version: HranaVersion): Promise<PipelineResponseBody> {
    const id = this.ns.idFromName(this.hostKey) as never;
    const stub = this.locationHint ? this.ns.get(id, { locationHint: this.locationHint }) : this.ns.get(id);
    const res = await stub.pipeline(this.hostKey, body, version);
    if (res.ok) return res.value;
    throw new HranaHttpError(res.status, res.error.message, res.error.code);
  }
}

/** stream を開いたまま返す pipeline の置き場所を baton から決める。 */
export function sessionRoute(
  ns: NamespaceLike<SessionStubLike> | undefined,
  runtime: Runtime,
  opts?: { readonly locationHint?: DurableObjectLocationHint },
) {
  return (baton: string | null): HranaStreamHost => {
    if (!ns)
      throw new HranaHttpError(
        400,
        "unsupported: streams that stay open across requests need the DINF_SESSION Durable Object binding",
        "UNSUPPORTED",
      );
    if (baton === null) return new RemoteHranaHost(ns, `s${runtime.uuid().replaceAll("-", "")}`, opts?.locationHint);
    const name = baton.split(".")[0];
    if (!name || !/^s[0-9a-f]{32}$/.test(name)) throw new HranaHttpError(400, "the baton is not valid here", "BATON_INVALID");
    return new RemoteHranaHost(ns, name, opts?.locationHint);
  };
}
