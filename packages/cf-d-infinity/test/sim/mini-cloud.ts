// ミニ Cloudflare: 本番の DO の中身を、名前ごとに作って、本番と同じ配線でつなぐ。
//
// RegionHost・TxHost・MetaHost・QueryHost・MppExecutorHost を DO の名前ごとに作り、本番と同じ worker-rpc の stub の上で SQL を流す。stub は
// 引数と結果を structuredClone で運び (Workers の RPC と同じく、クラスと独自の欄は届かない)、アラームは DO と同じく 1 つの予約を仮想時計で
// 鳴らす。再起動は DO の SQLite だけを残してメモリを捨てる。使う試験は、先に `cloudflare:workers` を差し替えること。

import { D1Database } from "../../src/api/d1-api";
import { EngineExecutor } from "../../src/api/executor";
import { MetaHost } from "../../src/cloudflare/meta-do";
import { executorRpcOverStubs, MppExecutorHost } from "../../src/cloudflare/mpp-executor-do";
import { QueryHost, queryRpcOverStubs } from "../../src/cloudflare/query-do";
import { RegionHost } from "../../src/cloudflare/region-do";
import { TxHost } from "../../src/cloudflare/tx-do";
import {
  metaRpcOverStub,
  PRODUCTION_CATALOG_LEASE_MS,
  provisionOverStubs,
  regionRpcOverStubs,
  txRouterOverStubs,
  type KernelStubLike,
  type NamespaceLike,
  type RegionStubLike,
} from "../../src/cloudflare/worker-rpc";
import type { KeySpan, RegionDescriptor } from "../../src/contracts/phase1";
import { runV2Coprocessor } from "../../src/exec/coprocessor";
import type { MetaAlarmOptions } from "../../src/meta/meta-alarm";
import type { MetaRpc } from "../../src/meta/meta-kernel";
import type { ExecutorRpc } from "../../src/mpp/mpp-executor";
import { MppEngine, type MppOptions } from "../../src/mpp/mpp-planner";
import type { QueryRpc } from "../../src/mpp/query-do";
import type { RegionMaintenanceOptions } from "../../src/region/maintenance";
import type { RegionRpc } from "../../src/region/region-kernel";
import { sleep } from "../../src/runtime";
import type { TxAlarmOptions } from "../../src/txn/tx-alarm";
import { TxRouter } from "../../src/txn/tx-router";
import { DistributedTxnClient } from "../../src/txn/txn-client";
import { WorkerCache } from "../../src/txn/worker-cache";
import { R2Memory } from "./r2-memory";
import { tableSlotSpans } from "./region-cuts";
import { SqliteBackend } from "./sqlite-backend";
import { SeededRng, VirtualRuntime } from "./virtual-runtime";

export type Kind = "region" | "tx" | "meta" | "query" | "mpp";
type Host = RegionHost | TxHost | MetaHost | QueryHost | MppExecutorHost;
export interface Obj {
  readonly kind: Kind;
  readonly name: string;
  db: SqliteBackend;
  host: Host;
  ready: Promise<unknown>;
  recovery: Promise<unknown>;
  alarmAt: number | null;
  timer: unknown;
  running: boolean;
  readonly reports: unknown[];
  readonly errors: unknown[];
}

export interface CloudOptions {
  readonly seed?: number;
  readonly spans?: readonly KeySpan[];
  readonly maintenance?: RegionMaintenanceOptions;
  readonly genMaxBatches?: number;
  readonly txAlarm?: TxAlarmOptions;
  readonly metaAlarm?: MetaAlarmOptions;
  /** QueryDO の保守のアラームの間隔。 */
  readonly queryMaintainIntervalMs?: number;
  /** 終わった問い合わせの答えを QueryDO が覚えておく期間。 */
  readonly queryRetentionMs?: number;
  /** Region への RPC の差し替え (協調側の死を作る)。 */
  readonly wrapRpc?: (rpc: RegionRpc) => RegionRpc;
  /** R2 の操作と DO への RPC が届くまでの間。省けば待たない。 */
  readonly delay?: () => Promise<void>;
}

export class MiniCloud {
  readonly rt: VirtualRuntime;
  readonly r2: R2Memory;
  readonly objects = new Map<string, Obj>();
  readonly routes: RegionDescriptor[];
  readonly regionNs: NamespaceLike<RegionStubLike>;
  readonly txNs: NamespaceLike<KernelStubLike>;
  readonly metaNs: NamespaceLike<KernelStubLike>;
  readonly queryNs: NamespaceLike<KernelStubLike>;
  readonly mppNs: NamespaceLike<KernelStubLike>;
  readonly rpc: RegionRpc;
  readonly meta: MetaRpc;
  readonly tx: TxRouter;
  readonly query: QueryRpc;
  readonly executor: ExecutorRpc;
  /** stub を通った呼び出しの数 (DO の名前ごと)。 */
  readonly calls = new Map<string, number>();
  private workers = 0;

  constructor(private readonly opts: CloudOptions = {}) {
    this.rt = new VirtualRuntime(opts.seed ?? 1);
    this.r2 = new R2Memory({ rng: new SeededRng((opts.seed ?? 1) ^ 0x5232), ...(opts.delay ? { delay: opts.delay } : {}) });
    this.routes = (opts.spans ?? tableSlotSpans(4)).map((span, i) => ({ regionId: "r" + i, routeEpoch: 1, span }));
    this.regionNs = this.namespace("region") as NamespaceLike<RegionStubLike>;
    this.txNs = this.namespace("tx") as NamespaceLike<KernelStubLike>;
    this.metaNs = this.namespace("meta") as NamespaceLike<KernelStubLike>;
    this.queryNs = this.namespace("query") as NamespaceLike<KernelStubLike>;
    this.mppNs = this.namespace("mpp") as NamespaceLike<KernelStubLike>;
    const t = { runtime: this.rt };
    this.rpc = regionRpcOverStubs(this.regionNs, t);
    this.meta = metaRpcOverStub(this.metaNs, t);
    this.tx = txRouterOverStubs(this.txNs, t);
    this.query = queryRpcOverStubs(this.queryNs, t);
    this.executor = executorRpcOverStubs(this.mppNs, t);
  }

  private namespace(kind: Kind) {
    return {
      idFromName: (name: string) => name,
      get: (id: never) => this.stub(kind, id as unknown as string),
    };
  }

  /** Workers の RPC と同じく、引数と結果を構造化複製で運ぶ stub。 */
  private stub(kind: Kind, name: string) {
    return new Proxy(
      {},
      {
        get: (_t, method) => {
          if (typeof method !== "string" || method === "then") return undefined;
          return async (...args: unknown[]) => {
            const key = `${kind}:${name}`;
            this.calls.set(key, (this.calls.get(key) ?? 0) + 1);
            await this.opts.delay?.();
            const o = this.obj(kind, name);
            await o.ready;
            const fn = (o.host as unknown as Record<string, (...a: unknown[]) => Promise<unknown>>)[method];
            if (!fn) throw new Error(`no RPC method ${method}`);
            try {
              return structuredClone(await fn.apply(o.host, structuredClone(args)));
            } catch (e) {
              // RPC は誤りのクラスと独自の欄を運ばない。
              throw new Error((e as Error).message);
            }
          };
        },
      },
    );
  }

  obj(kind: Kind, name: string): Obj {
    const key = `${kind}:${name}`;
    let o = this.objects.get(key);
    if (!o) {
      o = {
        kind,
        name,
        db: new SqliteBackend(),
        host: undefined as unknown as Host,
        ready: Promise.resolve(),
        recovery: Promise.resolve(),
        alarmAt: null,
        timer: undefined,
        running: false,
        reports: [],
        errors: [],
      };
      this.objects.set(key, o);
      this.boot(o);
    }
    return o;
  }

  /** DO のコンストラクタ (blockConcurrencyWhile の中の冷えた起動を含む)。 */
  private boot(o: Obj) {
    const scheduler = {
      get: async () => o.alarmAt,
      set: async (at: number) => this.setAlarm(o, at),
      clear: async () => this.setAlarm(o, null),
    };
    const runtime = this.rt;
    if (o.kind === "region") {
      const host = new RegionHost({
        db: o.db,
        scheduler,
        runtime,
        r2: this.r2,
        meta: () => this.meta,
        tx: () => this.tx,
        coprocessorRunner: runV2Coprocessor as never,
        ...(this.opts.genMaxBatches !== undefined ? { genMaxBatches: this.opts.genMaxBatches } : {}),
        ...(this.opts.maintenance ? { maintenance: this.opts.maintenance } : {}),
      });
      o.host = host;
      o.ready = host.start();
    } else if (o.kind === "tx") {
      const host = new TxHost({ db: o.db, scheduler, runtime, rpc: this.rpc, meta: this.meta, ...(this.opts.txAlarm ? { alarm: this.opts.txAlarm } : {}) });
      o.host = host;
      o.ready = Promise.resolve();
      o.recovery = host.recover();
    } else if (o.kind === "query") {
      const host = new QueryHost({
        db: o.db,
        scheduler,
        runtime,
        r2: this.r2,
        // ctx.storage.deleteAll() の模型。表を全て消す。アラームには触れない (消えるかどうかに頼らせない)。
        wipe: async () => {
          for (const { name } of o.db.exec("SELECT name FROM sqlite_master WHERE type='table'")) o.db.exec(`DROP TABLE "${name as string}"`);
        },
        ...(this.opts.queryMaintainIntervalMs !== undefined ? { maintainIntervalMs: this.opts.queryMaintainIntervalMs } : {}),
        ...(this.opts.queryRetentionMs !== undefined ? { retentionMs: this.opts.queryRetentionMs } : {}),
      });
      o.host = host;
      o.ready = host.start();
    } else if (o.kind === "mpp") {
      // タスクごとに新しい DO。経路とカタログの写しは DO ごとに持つ (本番の mppExecutorServicesFromEnv と同じ)。
      o.host = new MppExecutorHost({
        services: () => ({
          runtime,
          rpc: this.rpc,
          meta: this.meta,
          tx: this.tx,
          r2: this.r2,
          cache: new WorkerCache(this.meta, runtime, { workerId: `mpp-${o.name}`, catalogLeaseMs: PRODUCTION_CATALOG_LEASE_MS }),
          query: this.query,
        }),
      });
      o.ready = Promise.resolve();
    } else {
      const host = new MetaHost({
        db: o.db,
        scheduler,
        runtime,
        rpc: this.rpc,
        tx: this.tx,
        r2: this.r2,
        provision: provisionOverStubs(this.regionNs, { runtime }),
        initialRoutes: this.routes,
        catalogLeaseMs: PRODUCTION_CATALOG_LEASE_MS,
        ...(this.opts.metaAlarm ? { alarm: this.opts.metaAlarm } : {}),
      });
      o.host = host;
      o.ready = host.mux.ensureArmed();
    }
  }

  private setAlarm(o: Obj, at: number | null) {
    o.alarmAt = at;
    this.rt.cancel(o.timer);
    o.timer = at === null ? undefined : this.rt.after(Math.max(0, at - this.rt.now()), () => this.fire(o));
  }

  /** DO の alarm()。同じ DO の alarm() は重ならない。失敗すれば間をあけて鳴らし直す (Cloudflare と同じ)。 */
  private fire(o: Obj) {
    if (o.running) return this.setAlarm(o, this.rt.now() + 100);
    o.alarmAt = null;
    o.timer = undefined;
    o.running = true;
    void (async () => {
      try {
        await o.ready;
        await o.recovery.catch(() => {});
        o.reports.push(await (o.host as { alarm(): Promise<unknown> }).alarm());
      } catch (e) {
        o.errors.push(e);
        if (o.alarmAt === null) this.setAlarm(o, this.rt.now() + 1_000);
      } finally {
        o.running = false;
      }
    })();
  }

  /** DO を再起動する: SQLite (と予約済みのアラーム) だけが残る。 */
  restart(kind: Kind, name: string) {
    const o = this.objects.get(`${kind}:${name}`)!;
    if (o.host instanceof TxHost) o.host.tx.close();
    o.db = o.db.crashRestart();
    this.boot(o);
  }

  client(wrap = this.opts.wrapRpc) {
    const cache = new WorkerCache(this.meta, this.rt, { workerId: "w" + this.workers++, catalogLeaseMs: PRODUCTION_CATALOG_LEASE_MS });
    return new DistributedTxnClient({ runtime: this.rt, rpc: wrap ? wrap(this.rpc) : this.rpc, meta: this.meta, tx: this.tx, cache });
  }

  d1(client = this.client()) {
    return new D1Database(new EngineExecutor(client, { runtime: this.rt }));
  }

  /** Tier 2 の問い合わせを進める Worker の側 (本番の mppServicesFromEnv と同じ一式を stub の上に作る)。 */
  mpp(options: MppOptions = {}) {
    const cache = new WorkerCache(this.meta, this.rt, { workerId: "w" + this.workers++, catalogLeaseMs: PRODUCTION_CATALOG_LEASE_MS });
    return new MppEngine({ runtime: this.rt, rpc: this.rpc, meta: this.meta, tx: this.tx, query: this.query, executor: this.executor, cache }, options);
  }

  /** SimCluster.run と同じく、仮想時計を回しながら task の終わりを待つ。 */
  async run<T>(task: Promise<T>): Promise<T> {
    let done = false;
    const mark = () => {
      done = true;
    };
    task.then(mark, mark);
    for (let i = 0; !done; i++) {
      if (i >= 1_000_000) throw Error("simulation stalled");
      await new Promise<void>((resolve) => process.nextTick(resolve));
      if (!done && !(await this.rt.step())) await new Promise<void>((resolve) => setImmediate(resolve));
    }
    return task;
  }
  go<T>(fn: () => Promise<T> | PromiseLike<T>): Promise<T> {
    return this.run((async () => fn())());
  }
  /** ms だけ仮想時計を進める (その間のアラームは全て鳴る)。 */
  wait(ms: number) {
    return this.run(sleep(this.rt, ms));
  }
  reportsOf<T>(kind: Kind, name: string): T[] {
    return (this.objects.get(`${kind}:${name}`)?.reports ?? []) as T[];
  }
  alarmOf(kind: Kind, name: string) {
    return this.objects.get(`${kind}:${name}`)?.alarmAt ?? null;
  }
  regionHost(name: string) {
    return this.obj("region", name).host as RegionHost;
  }
  close() {
    for (const o of this.objects.values()) {
      this.rt.cancel(o.timer);
      if (o.host instanceof TxHost) o.host.tx.close();
    }
  }
}
