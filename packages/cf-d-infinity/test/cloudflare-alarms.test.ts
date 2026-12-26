// 本番の Cloudflare の部品 (DO の中身・アラームの多重化・輸送・R2 と DO SQLite の差し替え口・TxRouter) の試験。
//
// 「ミニ Cloudflare」(MiniCloud) は、RegionHost・TxHost・MetaHost・QueryHost・MppExecutorHost を DO の名前ごとに作り、本番と同じ worker-rpc の
// stub の上で SQL を流す。stub は引数と結果を structuredClone で運び (Workers の RPC と同じく、クラスと独自の欄は届かない)、
// アラームは DO と同じく 1 つの予約を仮想時計で鳴らす。再起動は DO の SQLite だけを残してメモリを捨てる。
// 最後に、束ねた src/worker.ts を手元の workerd (Miniflare) で動かし、本物の DO・RPC・R2 の上で同じ経路を確かめる
// (分散問い合わせの DinfQuery・DinfMppExecutor を含む。Cloudflare へは配備しない)。

import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import net from "node:net";
import { DatabaseSync } from "node:sqlite";
import { build } from "esbuild";
import { Miniflare } from "miniflare";
import { afterEach, describe, expect, it, vi } from "vitest";

vi.mock("cloudflare:workers", () => ({
  DurableObject: class {
    constructor(
      readonly ctx: unknown,
      readonly env: unknown,
    ) {}
  },
  WorkerEntrypoint: class {
    constructor(
      readonly ctx: unknown,
      readonly env: unknown,
    ) {}
  },
  RpcTarget: class {},
}));

import { D1Database } from "../src/api/d1-api";
import { EngineExecutor } from "../src/api/executor";
import { connectLocal, connectMpp, handleDinfRequest } from "../src/cloudflare";
import { isolateFor } from "../src/cloudflare/database";
import { MetaHost, parseInitialRoutes } from "../src/cloudflare/meta-do";
import { DEFAULT_MPP_EXECUTOR_STRIPES, executorRpcOverStubs, MppExecutorHost } from "../src/cloudflare/mpp-executor-do";
import { QueryHost, queryRpcOverStubs, type DinfMppEnv } from "../src/cloudflare/query-do";
import { cloudflareR2, isTransientR2Error } from "../src/cloudflare/r2-bucket-adapter";
import { RegionHost } from "../src/cloudflare/region-do";
import { cloudflareSqlite } from "../src/cloudflare/sqlite-storage-adapter";
import { TxHost } from "../src/cloudflare/tx-do";
import {
  decodeKernelError,
  doNamePrefixOf,
  encodeKernelError,
  eraseRetentionMsOf,
  locationHintOf,
  metaRpcOverStub,
  prefixedDoName,
  PRODUCTION_CATALOG_LEASE_MS,
  provisionOverStubs,
  r2KeyPrefixOf,
  regionRpcOverStubs,
  txRouterOverStubs,
  withRetry,
  type KernelStubLike,
  type NamespaceLike,
  type RegionStubLike,
} from "../src/cloudflare/worker-rpc";
import type { KeySpan, RegionDescriptor } from "../src/contracts/phase1";
import {
  ConflictError,
  ConstraintError,
  NotOwnerError,
  ResourceLimitError,
  RetryableSplitError,
  SnapshotTooOldError,
  SqlError,
  StaleSchemaError,
  UnsupportedError,
} from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { ClockSkewError, compareHlc, encodeHlc, formatHlc, type HlcBytes } from "../src/hlc";
import type { MetaAlarmOptions, MetaAlarmReport } from "../src/meta/meta-alarm";
import type { MetaRpc } from "../src/meta/meta-kernel";
import type { ExecutorRpc } from "../src/mpp/mpp-executor";
import { MppEngine, type MppOptions } from "../src/mpp/mpp-planner";
import { QUERY_RETENTION_MS, type QueryRpc } from "../src/mpp/query-do";
import { OLTP_RETENTION_MS, RegionMaintenance, type MaintenanceReport, type RegionMaintenanceOptions } from "../src/region/maintenance";
import { COMMIT_RETRY_BUDGET_MS, OUTCOME_RETENTION_MS, type RegionRpc } from "../src/region/region-kernel";
import { sleep } from "../src/runtime";
import { SplitCoordinator } from "../src/split/split-coordinator";
import type { TxAlarmOptions, TxAlarmReport } from "../src/txn/tx-alarm";
import { TxRouter, txStripeName } from "../src/txn/tx-router";
import { DistributedTxnClient } from "../src/txn/txn-client";
import { DEFAULT_TX_STRIPES, txStripeIndex } from "../src/txn/txdo";
import { WorkerCache } from "../src/txn/worker-cache";
import { R2Memory } from "./sim/r2-memory";
import { simDataKey, tableSlotSpans } from "./sim/region-cuts";
import { SqliteBackend } from "./sim/sqlite-backend";
import { SeededRng, VirtualRuntime } from "./sim/virtual-runtime";
import { sqlInt } from "../src/value";

// ---- ミニ Cloudflare ----

type Kind = "region" | "tx" | "meta" | "query" | "mpp";
type Host = RegionHost | TxHost | MetaHost | QueryHost | MppExecutorHost;
interface Obj {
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

interface CloudOptions {
  readonly seed?: number;
  readonly spans?: readonly KeySpan[];
  readonly maintenance?: RegionMaintenanceOptions;
  readonly genMaxBatches?: number;
  readonly txAlarm?: TxAlarmOptions;
  readonly metaAlarm?: MetaAlarmOptions;
  /** QueryDO の保守のアラームの間隔。 */
  readonly queryMaintainIntervalMs?: number;
  /** Region への RPC の差し替え (協調側の死を作る)。 */
  readonly wrapRpc?: (rpc: RegionRpc) => RegionRpc;
}

class MiniCloud {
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
    this.r2 = new R2Memory({ rng: new SeededRng((opts.seed ?? 1) ^ 0x5232) });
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

const clouds: MiniCloud[] = [];
function cloud(opts: CloudOptions = {}) {
  const c = new MiniCloud(opts);
  clouds.push(c);
  return c;
}
afterEach(() => {
  while (clouds.length) clouds.pop()!.close();
});

async function seedRows(c: MiniCloud, db: D1Database, n: number) {
  await c.go(() => db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, k BLOB NOT NULL, v INTEGER NOT NULL)"));
  const ins = db.prepare("INSERT INTO t (id, k, v) VALUES (?, ?, ?)");
  // 行キーは rowid から決まるので、表のキー空間の全体 (4 つの Region) に散る。
  await c.go(() => db.batch(Array.from({ length: n }, (_, i) => ins.bind(i + 1, new Uint8Array([i & 255]), i))));
}

// ---- TxRouter ----

describe("TxRouter", () => {
  it("取引の置き場所は 64 本に固定で、変えられない", () => {
    expect(TxRouter.stripes).toBe(64);
    expect(DEFAULT_TX_STRIPES).toBe(64);
    const router = new TxRouter(() => ({}) as never);
    expect(Object.isFrozen(router)).toBe(true);
    expect(Object.isFrozen(TxRouter)).toBe(true);
    expect(() => {
      (TxRouter as unknown as { stripes: number }).stripes = 8;
    }).toThrow(TypeError);
    expect(() => {
      (router as unknown as { stripeOf: unknown }).stripeOf = () => "x";
    }).toThrow(TypeError);
    expect(TxRouter.stripes).toBe(64);
  });

  it("取引 ID を FNV-1a で 64 本に偏りなく割り振り、同じ ID はいつも同じ本へ行く", () => {
    const rt = new VirtualRuntime(5);
    const counts = new Map<string, number>();
    const router = new TxRouter(() => ({}) as never);
    for (let i = 0; i < 64_000; i++) {
      const id = rt.uuid();
      const name = router.stripeOf(id);
      expect(name).toBe(txStripeName(id));
      expect(name).toBe(`tx-stripe-${txStripeIndex(id, 64)}`);
      counts.set(name, (counts.get(name) ?? 0) + 1);
    }
    expect(counts.size).toBe(64);
    const values = [...counts.values()];
    // 期待値 1000。二項分布の ±5σ (約 ±160) に収まる。
    expect(Math.min(...values)).toBeGreaterThan(840);
    expect(Math.max(...values)).toBeLessThan(1160);
  });

  it("各メソッドを取引 ID の本へ送る", async () => {
    const seen: string[] = [];
    const router = new TxRouter((name) => {
      const target = Object.fromEntries(
        ["register", "decideCommit", "decideAbort", "inquireOrAbortExpired", "forget", "driveFinalize", "commitAndFinalize"].map((m) => [
          m,
          (...args: unknown[]) => {
            seen.push(`${name} ${m} ${String(args[0])}`);
            return Promise.resolve(undefined);
          },
        ]),
      );
      return target as never;
    });
    await router.decideAbort("abc");
    await router.driveFinalize("abc", true);
    expect(seen).toEqual([`${txStripeName("abc")} decideAbort abc`, `${txStripeName("abc")} driveFinalize abc`]);
  });
});

// ---- 輸送 ----

describe("worker-rpc の誤りの封筒と送り直し", () => {
  it("取引の層が分岐する誤りのクラスと欄を、構造化複製を越えて戻す", () => {
    const errors: Error[] = [
      new NotOwnerError("r3", 7, "moved", true),
      new StaleSchemaError(4, 5),
      new RetryableSplitError("r1", 40),
      new ConflictError("write conflict"),
      new ConstraintError("UNIQUE constraint failed: t.u"),
      new SnapshotTooOldError("too old"),
      new UnsupportedError("unsupported: x"),
      new ResourceLimitError("rows"),
      new SqlError("no such table: x", "SQLITE_ERROR"),
      new RangeError("bad range"),
      new TypeError("bad type"),
    ];
    for (const e of errors) {
      const back = decodeKernelError(structuredClone(encodeKernelError(e)));
      expect(back.constructor).toBe(e.constructor);
      expect(back.message).toBe(e.message);
      for (const [k, v] of Object.entries(e)) if (typeof v !== "function") expect((back as unknown as Record<string, unknown>)[k]).toEqual(v);
    }
    const skew = new ClockSkewError(10_000, 1_000, 2_000);
    expect(decodeKernelError(structuredClone(encodeKernelError(skew)))).toBeInstanceOf(ClockSkewError);
  });

  it("retryable な輸送の失敗だけを、期限の内側で送り直す", async () => {
    const rt = new VirtualRuntime(1);
    const run = async <T>(p: Promise<T>) => {
      let done = false;
      p.then(
        () => (done = true),
        () => (done = true),
      );
      while (!done) if (!(await rt.step())) await new Promise((r) => setImmediate(r));
      return p;
    };
    let n = 0;
    const flaky = () => {
      n++;
      return n < 4 ? Promise.reject(Object.assign(new Error("reset"), { retryable: true })) : Promise.resolve("ok");
    };
    expect(await run(withRetry({ runtime: rt }, flaky))).toBe("ok");
    expect(n).toBe(4);

    n = 0;
    const overloaded = () => {
      n++;
      return Promise.reject(Object.assign(new Error("overloaded"), { retryable: true, overloaded: true }));
    };
    await expect(run(withRetry({ runtime: rt }, overloaded))).rejects.toThrow("overloaded");
    expect(n).toBe(1);

    n = 0;
    const start = rt.now();
    const forever = () => {
      n++;
      return Promise.reject(Object.assign(new Error("gone"), { retryable: true }));
    };
    await expect(run(withRetry({ runtime: rt, budgetMs: 5_000 }, forever))).rejects.toThrow("gone");
    expect(rt.now() - start).toBeLessThanOrEqual(5_000);
    expect(n).toBeGreaterThan(5);
    expect(COMMIT_RETRY_BUDGET_MS).toBe(60_000);
  });
});

// ---- DO SQLite と R2 の差し替え口 ----

/** DO の ctx.storage (SQL と transactionSync) を node:sqlite で真似る。値は DO と同じく number・string・ArrayBuffer・null。 */
function mockDoStorage() {
  const db = new DatabaseSync(":memory:");
  let depth = 0;
  const storage = {
    sql: {
      exec(query: string, ...bindings: unknown[]) {
        const args = bindings.map((b) => (b instanceof ArrayBuffer ? new Uint8Array(b) : b));
        const stmt = db.prepare(query);
        const rows = stmt.columns().length ? (stmt.all(...(args as never[])) as Record<string, unknown>[]) : (stmt.run(...(args as never[])), []);
        const out = rows.map((r) =>
          Object.fromEntries(Object.entries(r).map(([k, v]) => [k, v instanceof Uint8Array ? v.slice().buffer : v])),
        );
        return { toArray: () => out };
      },
    },
    transactionSync<T>(fn: () => T): T {
      const name = `sp${depth++}`;
      db.exec(`SAVEPOINT ${name}`);
      try {
        const r = fn();
        db.exec(`RELEASE ${name}`);
        return r;
      } catch (e) {
        db.exec(`ROLLBACK TO ${name}`);
        db.exec(`RELEASE ${name}`);
        throw e;
      } finally {
        depth--;
      }
    },
  };
  return storage as unknown as Pick<DurableObjectStorage, "sql" | "transactionSync">;
}

describe("DO SQLite と R2 の差し替え口", () => {
  it("cloudflareSqlite: BLOB はビューの範囲だけを運び、取引は transactionSync だけ", () => {
    const db = cloudflareSqlite(mockDoStorage());
    db.exec("CREATE TABLE kv (k BLOB PRIMARY KEY, v INTEGER)");
    const big = new Uint8Array([9, 1, 2, 3, 9]);
    db.exec("INSERT INTO kv VALUES (?, ?)", big.subarray(1, 4), 42);
    expect(db.exec("SELECT k, v FROM kv")).toEqual([{ k: new Uint8Array([1, 2, 3]), v: 42 }]);
    expect(() => db.exec("BEGIN")).toThrow(/transactionSync/);
    expect(() => db.exec("  savepoint x")).toThrow(/transactionSync/);
    expect(() =>
      db.transactionSync(() => {
        db.exec("INSERT INTO kv VALUES (?, 1)", new Uint8Array([7]));
        throw new Error("abort");
      }),
    ).toThrow("abort");
    expect(db.exec("SELECT count(*) AS n FROM kv")[0]!.n).toBe(1);
    expect(() => db.transactionSync((() => Promise.resolve(1)) as never)).toThrow(/synchronous/);
  });

  it("cloudflareSqlite の上で RegionKernel と MvccStore が動く (DO の SQLite の値の形)", async () => {
    const c = cloudSqliteCluster();
    const db = c.d1();
    await seedRows(c, db, 40);
    expect(await c.go(() => db.prepare("SELECT count(*) AS n, sum(v) AS s FROM t").first())).toEqual({ n: 40, s: 780 });
    // D1 と同じ形の入口なので、BLOB は数の配列で返る。
    expect(await c.go(() => db.prepare("SELECT k FROM t WHERE id = 3").first("k"))).toEqual([2]);
  });

  it("cloudflareR2: 一時的な失敗だけを送り直し、尽きたら retryable を付けて投げる", async () => {
    const rt = new VirtualRuntime(2);
    const store = new Map<string, Uint8Array>();
    let failures = 0;
    const bucket = {
      put: async (key: string, data: Uint8Array) => {
        if (failures > 0) {
          failures--;
          throw new Error("put: We encountered an internal error. Please try again. (10001)");
        }
        store.set(key, data.slice());
        return {};
      },
      get: async (key: string) => {
        const v = store.get(key);
        return v ? { arrayBuffer: async () => v.slice().buffer } : null;
      },
      head: async (key: string) => (store.has(key) ? { key, size: store.get(key)!.length, etag: "x" } : null),
      list: async ({ prefix }: { prefix: string }) => ({
        objects: [...store.keys()].filter((k) => k.startsWith(prefix)).sort().map((key) => ({ key, size: store.get(key)!.length, etag: "x" })),
        truncated: false,
      }),
      delete: async (key: string) => {
        if (key === "forbidden") throw new Error("Unauthorized (10002)");
        store.delete(key);
      },
    };
    const r2 = cloudflareR2(bucket as unknown as R2Bucket, { runtime: rt, attempts: 3 });
    const run = async <T>(p: Promise<T>) => {
      let done = false;
      p.then(
        () => (done = true),
        () => (done = true),
      );
      while (!done) if (!(await rt.step())) await new Promise((r) => setImmediate(r));
      return p;
    };
    failures = 2;
    await run(r2.put("a/1", new Uint8Array([1, 2])));
    expect(store.get("a/1")).toEqual(new Uint8Array([1, 2]));
    expect(await r2.head("a/1")).toEqual({ key: "a/1", size: 2 });
    expect(await r2.list({ prefix: "a/" })).toEqual({ objects: [{ key: "a/1", size: 2 }], truncated: false });
    failures = 5;
    const e = await run(r2.put("a/2", new Uint8Array([3]))).catch((x: unknown) => x);
    expect(e).toMatchObject({ retryable: true });
    expect(isTransientR2Error(e)).toBe(true);
    failures = 0;
    await expect(run(r2.delete("forbidden"))).rejects.toThrow("Unauthorized");
    expect(isTransientR2Error(new Error("Unauthorized (10002)"))).toBe(false);
  });
});

/** 全ての DO の SQLite を、DO の値の形を真似た cloudflareSqlite で包んだミニ Cloudflare。 */
function cloudSqliteCluster() {
  const c = cloud({ seed: 11 });
  const orig = c.obj.bind(c);
  (c as unknown as { obj: typeof orig }).obj = (kind, name) => {
    const key = `${kind}:${name}`;
    if (!c.objects.has(key)) {
      // 最初に作るときだけ、DO の SQLite を差し替えてから起こす。
      const o = orig(kind, name);
      o.db = cloudflareSqlite(mockDoStorage()) as unknown as SqliteBackend;
      (c as unknown as { boot(o: Obj): void }).boot(o);
      return o;
    }
    return orig(kind, name);
  };
  return c;
}

// ---- RegionDO の保守 ----

describe("RegionDO の保守アラーム", () => {
  it("書込でアラームを起こし、WAL を R2 へ流し、閾値で .sst を作り直し、静まれば止まる", async () => {
    const c = cloud({ maintenance: { sstRebuildWalEntries: 4 } });
    const db = c.d1();
    await seedRows(c, db, 64);
    // 確定 1 つが、触れた Region ごとに WAL の 1 件になる。
    for (let round = 0; round < 5; round++) await c.go(() => db.prepare("UPDATE t SET v = v + 1").run());
    // 書込から DEFAULT_FLUSH_DELAY_MS (2 秒) 以内にアラームが予約されている。
    const armed = c.routes.map((r) => c.alarmOf("region", r.regionId));
    expect(armed.every((at) => at !== null && at <= c.rt.now() + 2_000)).toBe(true);
    await c.wait(3_000);
    for (const r of c.routes) {
      const { seq, flushedSeq } = await c.go(() => c.rpc(r.regionId, "status"));
      expect(flushedSeq).toBe(seq);
      expect(seq).toBeGreaterThan(0);
    }
    const reports = c.routes.flatMap((r) => c.reportsOf<MaintenanceReport>("region", r.regionId));
    expect(reports.some((r) => r.sst !== null)).toBe(true);
    const listed = await c.r2.list({ prefix: "" });
    expect(listed.objects.length).toBeGreaterThan(0);
    // 保持期間と確定結果の保持期間が過ぎれば、次の書込までアラームを止める。
    await c.wait(Math.max(OLTP_RETENTION_MS, OUTCOME_RETENTION_MS) + 120_000);
    expect(c.routes.map((r) => c.alarmOf("region", r.regionId))).toEqual(c.routes.map(() => null));
    // 次の書込が改めて起こす。
    await c.go(() => db.prepare("UPDATE t SET v = v + 1 WHERE id = 1").run());
    expect(await c.go(() => db.prepare("SELECT sum(v) AS s FROM t").first("s"))).toBe(2016 + 64 * 5 + 1);
    expect(c.routes.some((r) => c.alarmOf("region", r.regionId) !== null)).toBe(true);
  });

  it("保持期間 (OLTP_RETENTION_MS) の後に旧版・墓標・確定結果を回収し、最新の値は残す", async () => {
    // 世代は WAL 2 件ごとに閉じる (旧版は閉じた世代ごとに回収する)。
    const c = cloud({ genMaxBatches: 2, maintenance: { gcLimit: 4 } });
    const db = c.d1();
    await seedRows(c, db, 32);
    for (let round = 0; round < 6; round++) await c.go(() => db.prepare("UPDATE t SET v = v + 100").run());
    await c.go(() => db.prepare("DELETE FROM t WHERE id > 24").run());
    await c.wait(10_000);
    const early = c.routes.flatMap((r) => c.reportsOf<MaintenanceReport>("region", r.regionId));
    expect(early.reduce((n, r) => n + r.dropped + r.tombstones, 0)).toBe(0);
    await c.wait(OUTCOME_RETENTION_MS + 60_000);
    const all = c.routes.flatMap((r) => c.reportsOf<MaintenanceReport>("region", r.regionId));
    expect(all.reduce((n, r) => n + r.dropped, 0)).toBeGreaterThan(0);
    expect(all.reduce((n, r) => n + r.tombstones, 0)).toBeGreaterThan(0);
    expect(all.reduce((n, r) => n + r.ended, 0)).toBeGreaterThan(0);
    // 上限 (gcLimit) まで回収した回の後は、すぐにもう一度鳴る。
    expect(all.some((r) => r.dropped >= 4 || r.tombstones >= 4 || r.ended >= 4)).toBe(true);
    expect(await c.go(() => db.prepare("SELECT count(*) AS n, sum(v) AS s FROM t").first())).toEqual({ n: 24, s: 276 + 24 * 600 });
  });

  it("backfillPin と extraPinTs は保持期間を過ぎても旧版を守る", async () => {
    let pin: HlcBytes | null = encodeHlc(0, 0);
    const c = cloud({ genMaxBatches: 2, maintenance: { extraPinTs: () => pin } });
    const db = c.d1();
    await seedRows(c, db, 16);
    for (let round = 0; round < 3; round++) await c.go(() => db.prepare("UPDATE t SET v = v + 1").run());
    await c.wait(OUTCOME_RETENTION_MS + 60_000);
    const pinned = c.routes.flatMap((r) => c.reportsOf<MaintenanceReport>("region", r.regionId));
    expect(pinned.reduce((n, r) => n + r.dropped, 0)).toBe(0);
    pin = null;
    // 固定を外した後の書込が保守を起こし、保持期間の後に回収する。
    await c.go(() => db.prepare("UPDATE t SET v = v + 1 WHERE id = 1").run());
    await c.wait(OLTP_RETENTION_MS + 60_000);
    const freed = c.routes.flatMap((r) => c.reportsOf<MaintenanceReport>("region", r.regionId));
    expect(freed.reduce((n, r) => n + r.dropped, 0)).toBeGreaterThan(0);

    // backfillPin がある間はアラームを止めない (idle tick で回し続ける)。
    const region = c.regionHost("r0") as unknown as { kernel?: { store: { backfillPin: unknown } } };
    const store = region.kernel!.store;
    const maintenance = new RegionMaintenance("r0", () => region.kernel as never, c.r2, new SqliteBackend(), c.rt);
    // 初めて見た seq は書込とみなす。そこから保持期間を過ぎれば止まる。
    expect(maintenance.nextAt()).not.toBeNull();
    await c.wait(OUTCOME_RETENTION_MS + 120_000);
    expect(maintenance.nextAt()).toBeNull();
    const desc = Object.getOwnPropertyDescriptor(Object.getPrototypeOf(store), "backfillPin");
    Object.defineProperty(store, "backfillPin", { configurable: true, get: () => encodeHlc(1, 0) });
    try {
      expect(maintenance.nextAt()).not.toBeNull();
    } finally {
      if (desc) delete (store as { backfillPin?: unknown }).backfillPin;
    }
  });

  it("保持期間は OLTP 取引の寿命と時計のずれより長くなければならない", () => {
    const c = cloud();
    const kernel = () => (c.regionHost("r0") as unknown as { kernel: never }).kernel;
    expect(() => new RegionMaintenance("r0", kernel, c.r2, new SqliteBackend(), c.rt, { retentionMs: 30_000 })).toThrow(RangeError);
  });

  it("経路表にない名前の DO は起きず、Split の子は provision でだけ作られる。再起動で同じ Region に戻る", async () => {
    const c = cloud();
    const env = await c.go(() => c.regionHost("nobody").call("nobody", "status", []));
    expect(env.ok).toBe(false);
    const err = decodeKernelError((env as unknown as { error: never }).error);
    expect(err).toBeInstanceOf(NotOwnerError);
    expect((err as NotOwnerError).retiredOrUninitialized).toBe(true);
    // 別の Region の名前で引いた DO にも答えない。
    await c.go(() => c.rpc("r1", "status"));
    const wrong = await c.go(() => c.regionHost("r1").call("r2", "status", []));
    expect(decodeKernelError((wrong as unknown as { error: never }).error)).toBeInstanceOf(NotOwnerError);

    const db = c.d1();
    await seedRows(c, db, 64);
    c.restart("region", "r1");
    expect(await c.go(() => db.prepare("SELECT count(*) AS n FROM t").first("n"))).toBe(64);
  });

  it("本番の配線の上で Split が子を provision し、SQL はそのまま続く", async () => {
    const c = cloud();
    const db = c.d1();
    await seedRows(c, db, 64);
    const services = { runtime: c.rt, rpc: c.rpc, meta: c.meta, tx: c.tx, r2: c.r2, provision: provisionOverStubs(c.regionNs, { runtime: c.rt }) };
    const { left, right } = await c.go(() => new SplitCoordinator(services).splitRegion("r1", simDataKey(96)));
    const routes = await c.go(() => c.meta.routes());
    expect(routes.map((r) => r.regionId)).toEqual(expect.arrayContaining([left.regionId, right.regionId]));
    expect(routes.some((r) => r.regionId === "r1")).toBe(false);
    expect(await c.go(() => db.prepare("SELECT count(*) AS n, sum(v) AS s FROM t").first())).toEqual({ n: 64, s: 2016 });
    await c.go(() => db.prepare("UPDATE t SET v = v + 1").run());
    expect(await c.go(() => db.prepare("SELECT sum(v) AS s FROM t").first("s"))).toBe(2080);
    // 退役した親の保守は止まる。
    await c.wait(5_000);
    expect(c.alarmOf("region", "r1")).toBeNull();
  });
});

// ---- TxDO のアラーム ----

describe("TxDO のアラーム", () => {
  const ts = (ms: number) => encodeHlc(ms, 0);

  it("本人が forget しなかった決定を配り、再送の窓の間は decideCommit に同じ答えを返し、その後に回収する", async () => {
    const c = cloud();
    const db = c.d1();
    await seedRows(c, db, 8);
    const txId = "orphan-commit";
    const stripe = c.tx.stripeOf(txId);
    const now = c.rt.now();
    await c.go(() => c.tx.register(txId, ts(now - 10), ["r0", "r2"], now + 30_000));
    const commitTs = ts(now + 5);
    expect(await c.go(() => c.tx.decideCommit(txId, commitTs))).toEqual(commitTs);
    // 確定の応答を失った再送 (同じ時刻) には同じ答え。違う時刻は断る。
    await c.wait(40_000);
    expect(await c.go(() => c.tx.decideCommit(txId, commitTs))).toEqual(commitTs);
    await expect(c.go(() => c.tx.decideCommit(txId, ts(now + 6)))).rejects.toBeInstanceOf(ConflictError);
    const host = c.obj("tx", stripe).host as TxHost;
    expect(host.tx.inquireOrAbortExpired(txId, c.rt.now())).toMatchObject({ state: "committed" });
    // 期限 + COMMIT_RETRY_BUDGET_MS を過ぎ、全ての参加者が ACK した記録はアラームが消す。forget は呼ばない。
    await c.wait(COMMIT_RETRY_BUDGET_MS + 40_000);
    const reports = c.reportsOf<TxAlarmReport>("tx", stripe);
    expect(reports.reduce((n, r) => n + r.collected, 0)).toBeGreaterThan(0);
    expect(c.obj("tx", stripe).db.exec("SELECT count(*) AS n FROM tx_records WHERE tx_id=?", txId)[0]!.n).toBe(0);
    // 記録がなければ中止と答える (再送の窓は過ぎている)。
    expect(host.tx.inquireOrAbortExpired(txId, c.rt.now())).toMatchObject({ state: "aborted" });
    // 記録がなくなればアラームは止まる。
    await c.wait(60_000);
    expect(c.alarmOf("tx", stripe)).toBeNull();
  });

  it("期限の来た開いた取引をアラームが中止し、冷えた起動は未期限の取引を保って期限切れだけを中止する", async () => {
    const c = cloud();
    const db = c.d1();
    await seedRows(c, db, 8);
    const now = c.rt.now();
    const expiring = "expiring-tx";
    await c.go(() => c.tx.register(expiring, ts(now), ["r1"], now + 1_000));
    const stripe = c.tx.stripeOf(expiring);
    expect(c.alarmOf("tx", stripe)).not.toBeNull();
    await c.wait(2_000);
    const host = c.obj("tx", stripe).host as TxHost;
    expect(host.tx.inquireOrAbortExpired(expiring, -Infinity)).toMatchObject({ state: "aborted" });

    const open = "open-at-eviction";
    const expiry = c.rt.now() + 30_000;
    await c.go(() => c.tx.register(open, ts(c.rt.now()), ["r3"], expiry));
    const s2 = c.tx.stripeOf(open);
    await c.wait(10_000);
    c.restart("tx", s2);
    await c.wait(10);
    const after = c.obj("tx", s2).host as TxHost;
    // 未期限なので冷起動直後も open のまま残り、アラームは期限時刻に張り直される。
    expect(after.tx.inquireOrAbortExpired(open, -Infinity)).toMatchObject({ state: "open" });
    expect(c.alarmOf("tx", s2)).toBe(expiry);
    // 延長されずに期限を過ぎればアラームが中止する。
    await c.wait(25_000);
    expect(after.tx.inquireOrAbortExpired(open, -Infinity)).toMatchObject({ state: "aborted" });
    await expect(c.go(() => c.tx.decideCommit(open, ts(c.rt.now())))).rejects.toBeInstanceOf(ConflictError);
  });

  it("TxHost は空の冷起動で不要な deleteAlarm を出さず、register の setAlarm を応答前に待ち終える", async () => {
    const rt = new VirtualRuntime(1, { startMs: 1000 });
    const db = new SqliteBackend();
    let cleared = 0;
    let setInflight = 0;
    let setFinished = 0;
    let armed: number | null = null;
    const scheduler = {
      get: async () => armed,
      set: async (at: number) => {
        setInflight++;
        await Promise.resolve();
        await Promise.resolve();
        armed = at;
        setInflight--;
        setFinished++;
      },
      clear: async () => {
        cleared++;
        armed = null;
      },
    };
    const host = new TxHost({
      db,
      scheduler,
      runtime: rt,
      rpc: (async () => {
        throw new Error("unused");
      }) as never,
      meta: {} as never,
    });
    const { ready, delivery } = host.startOnColdBoot();
    await ready;
    await delivery;
    expect(cleared).toBe(0);
    const env = await host.call("register", ["tx-1", ts(1000), ["r0", "r1"], 31_000, false]);
    expect(env.ok).toBe(true);
    // call() が返った時点で setAlarm の非同期記憶操作は完了済みであり、後追い I/O が残らない。
    expect(setInflight).toBe(0);
    expect(setFinished).toBe(1);
    expect(armed).toBe(31_000);
    host.tx.close();
  });

  it("withRetry は本番 Cloudflare の一時的な internal error; reference = を最大 4 回まで送り直し、overloaded は送り直さない", async () => {
    const rt = new VirtualRuntime(1, { startMs: 1000 });
    const run = async <T>(p: Promise<T>) => {
      let done = false;
      p.then(
        () => (done = true),
        () => (done = true),
      );
      while (!done) if (!(await rt.step())) await new Promise((r) => setImmediate(r));
      return p;
    };
    let calls = 0;
    const okP = withRetry({ runtime: rt }, async () => {
      calls++;
      if (calls <= 2) throw new Error("internal error; reference = t88pgd7ea72i8ee8nj2ndgbt");
      return "ok";
    });
    const ok = await run(okP);
    expect(ok).toBe("ok");
    expect(calls).toBe(3);

    // 永続する internal error は 4 回再送 (計 5 回) で打ち切る。
    let persistentCalls = 0;
    const failP = withRetry({ runtime: rt }, async () => {
      persistentCalls++;
      throw new Error("internal error; reference = persistent000000000000");
    }).catch((e: unknown) => e);
    const err = await run(failP);
    expect(err).toBeInstanceOf(Error);
    expect(persistentCalls).toBe(5);

    // overloaded 付きは 1 度も送り直さない。
    let overloadedCalls = 0;
    const ovP = withRetry({ runtime: rt }, async () => {
      overloadedCalls++;
      throw Object.assign(new Error("internal error; reference = overloaded000000000000"), { overloaded: true });
    }).catch((e: unknown) => e);
    expect(await run(ovP)).toBeInstanceOf(Error);
    expect(overloadedCalls).toBe(1);
  });

  it("SQL の取引は本人が記録を消し、アラームの GC と重ならない", async () => {
    const c = cloud();
    const db = c.d1();
    await seedRows(c, db, 16);
    await c.go(() => db.transaction(async (tx) => {
      await tx.prepare("UPDATE t SET v = v * 2 WHERE id <= 8").run();
      await tx.prepare("INSERT INTO t (id, k, v) VALUES (100, x'01', 1)").run();
    }));
    await c.wait(COMMIT_RETRY_BUDGET_MS + 120_000);
    const leftovers = [...c.objects.values()]
      .filter((o) => o.kind === "tx")
      .reduce((n, o) => n + (o.db.exec("SELECT count(*) AS n FROM tx_records")[0]!.n as number), 0);
    expect(leftovers).toBe(0);
    expect(await c.go(() => db.prepare("SELECT sum(v) AS s FROM t").first("s"))).toBe(28 * 2 + 92 + 1);
  });
});

// ---- MetaDO のアラーム ----

describe("MetaDO のアラーム", () => {
  it("協調側が消えたオンライン DDL を、maxPages ずつ進めて最後まで終わらせる", async () => {
    let dead = true;
    const c = cloud({
      metaAlarm: { maxPages: 2 },
      wrapRpc: (rpc) =>
        ((id: string, method: string, ...args: unknown[]) =>
          dead && method === "scan" ? Promise.reject(new Error("coordinator died")) : (rpc as unknown as (...a: unknown[]) => unknown)(id, method, ...args)) as unknown as RegionRpc,
    });
    const healthy = c.d1(c.client(undefined));
    await seedRows(c, healthy, 200);
    const dying = c.d1();
    await expect(c.go(() => dying.exec("CREATE INDEX t_v ON t (v)"))).rejects.toThrow("coordinator died");
    dead = false;
    expect(await c.go(() => c.meta.activeOnlineDdl())).not.toBeNull();
    expect(c.alarmOf("meta", "meta")).not.toBeNull();
    await c.wait(120_000);
    expect(await c.go(() => c.meta.activeOnlineDdl())).toBeNull();
    const reports = c.reportsOf<MetaAlarmReport>("meta", "meta");
    expect(reports.some((r) => r.ddl.stepped && r.ddl.pagesProcessed > 0)).toBe(true);
    expect(reports.every((r) => r.ddl.pagesProcessed <= 2)).toBe(true);
    expect(c.alarmOf("meta", "meta")).toBeNull();
    // 索引は使える。
    expect(await c.go(() => healthy.prepare("SELECT id FROM t WHERE v = ?").bind(150).first("id"))).toBe(151);
    const plan = await c.go(() => healthy.prepare("EXPLAIN SELECT id FROM t WHERE v = 150").raw());
    expect(JSON.stringify(plan)).toMatch(/t_v/);
  });

  it("未決定の Split は次のアラームが猶予なしに中止し、MetaDO の再起動の後も片付ける", async () => {
    // Split を始めるのは MetaDO のアラームだけなので、アラームが始まったときに決着していない Split は、消えた調整役のもの (Q3b)。
    const c = cloud();
    const db = c.d1();
    await seedRows(c, db, 32);
    const r0 = c.routes[0]!;
    await c.go(() => c.meta.reserveSplit("orphan-split", "r0", r0.routeEpoch, simDataKey(32), "orphan-L", "orphan-R"));
    expect(c.alarmOf("meta", "meta")).not.toBeNull();
    await c.wait(5_000);
    expect(await c.go(() => c.meta.unfinishedSplits())).toHaveLength(1);
    c.restart("meta", "meta");
    await c.wait(30_000);
    expect(c.reportsOf<MetaAlarmReport>("meta", "meta").some((r) => r.splits.settled === 1)).toBe(true);
    expect(await c.go(() => c.meta.unfinishedSplits())).toEqual([]);
    expect((await c.go(() => c.meta.routes())).map((r) => r.regionId)).toEqual(["r0", "r1", "r2", "r3"]);
    expect(await c.go(() => db.prepare("SELECT count(*) AS n FROM t").first("n"))).toBe(32);
    expect(c.alarmOf("meta", "meta")).toBeNull();
  });
});

// ---- 手元の workerd (Miniflare) ----

/** workerd の警告 (要求をまたいだ約束の解決など) を集める。 */
describe("QueryDO と MppExecutorDO (分散問い合わせの DO)", () => {
  const TOTALS = "SELECT count(*), sum(v), min(v), max(v) FROM t";
  const totalsOf = (n: number) => [[sqlInt(BigInt(n)), sqlInt(BigInt((n * (n - 1)) / 2)), sqlInt(0n), sqlInt(BigInt(n - 1))]];
  const exchangeKeys = (c: MiniCloud, queryId: string) => [...c.r2.objects.keys()].filter((k) => k.startsWith(`mpp/${queryId}/`));
  /** QueryDO の SQLite にある表の名前 (RPC を通さずに DO の記憶を覗く)。 */
  const tablesOf = (c: MiniCloud, queryId: string) =>
    c.obj("query", queryId).db.exec("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name").map((r) => r.name);
  const QUERY_TABLES = ["attempt_objects", "queries", "query_results", "task_winners"];

  it("Tier 2 の問い合わせを stub (構造化複製) 越しに実行し、答えは Tier 1 と同じ。QueryDO のアラームが出力を回収し、保持期間の後に忘れて止まる", async () => {
    const c = cloud({ seed: 7 });
    const db = c.d1();
    await seedRows(c, db, 40);
    await c.wait(3_000);
    expect(await c.go(() => db.prepare(TOTALS).raw())).toEqual([[40, 780, 0, 39]]);
    const res = await c.go(() => c.mpp().run(TOTALS, [], { queryId: "q1" }));
    expect(res.rows).toEqual(totalsOf(40));
    // Map のタスクごとに別の名前の MppExecutorDO (4 つの Region に 1 つずつと Reduce)。
    expect([...c.objects.keys()].filter((k) => k.startsWith("mpp:")).length).toBeGreaterThanOrEqual(2);
    // 問い合わせを始めた QueryDO は保守のアラームを予約する。
    expect(c.alarmOf("query", "q1")).not.toBeNull();
    // 同じ queryId で尋ね直すと、最初の答えを返す (行を足しても変わらない)。
    await c.go(() => db.prepare("INSERT INTO t (id, k, v) VALUES (1000, x'00', 1000)").run());
    expect((await c.go(() => c.mpp().run(TOTALS, [], { queryId: "q1" }))).rows).toEqual(totalsOf(40));
    // 保持期間を過ぎると、アラームが Exchange の出力を全て消し、答えを忘れ、何も残らなければ止まる。
    await c.wait(QUERY_RETENTION_MS + 3 * 60_000);
    expect(exchangeKeys(c, "q1")).toEqual([]);
    expect(c.reportsOf<number | null>("query", "q1").at(-1)).toBe(0);
    expect(c.alarmOf("query", "q1")).toBeNull();
    // 何も残らない DO は記憶を全て消す (空の表も課金される)。
    expect(tablesOf(c, "q1")).toEqual([]);
  });

  it("QueryDO は再起動しても同じ答えを返し、予約したアラームを読み直す。期限を過ぎた問い合わせはアラームが失敗にする", async () => {
    const c = cloud({ seed: 8, queryMaintainIntervalMs: 10_000 });
    const db = c.d1();
    await seedRows(c, db, 12);
    const res = await c.go(() => c.mpp().run(TOTALS, [], { queryId: "q2" }));
    expect(res.rows).toEqual(totalsOf(12));
    const at = c.alarmOf("query", "q2");
    c.restart("query", "q2");
    await c.go(async () => {});
    expect(c.alarmOf("query", "q2")).toBe(at);
    expect((await c.go(() => c.query.progress("q2")))?.answer.state).toBe("completed");
    // 進行役が消えた問い合わせ (始めただけ) は、期限を過ぎるとアラームが失敗にする。
    await c.go(() => c.query.beginQuery("q3", new Uint8Array([1]), [1], c.rt.now() + 5_000));
    await c.wait(30_000);
    const p = await c.go(() => c.query.progress("q3"));
    expect(p?.answer).toMatchObject({ state: "failed", error: { code: "SQLITE_INTERRUPT" } });
  });

  it("保持期間の後に何も残らなければ、アラームは記憶を全て消す (wipe)。重ねて届いたアラームは表を作り直さず、後の beginQuery は表を作り直して通る", async () => {
    const c = cloud({ seed: 10 });
    const db = c.d1();
    await seedRows(c, db, 12);
    const res = await c.go(() => c.mpp().run(TOTALS, [], { queryId: "qw" }));
    expect(res.rows).toEqual(totalsOf(12));
    expect(tablesOf(c, "qw")).toEqual(QUERY_TABLES);
    await c.wait(QUERY_RETENTION_MS + 3 * 60_000);
    expect(c.reportsOf<number | null>("query", "qw").at(-1)).toBe(0);
    expect(c.alarmOf("query", "qw")).toBeNull();
    expect(tablesOf(c, "qw")).toEqual([]);
    // アラームは少なくとも 1 回届く (2 回届くこともある)。消した後のアラームは何も作らずに止まる。
    const host = c.obj("query", "qw").host as QueryHost;
    expect(await c.go(() => host.alarm())).toBe(0);
    expect(tablesOf(c, "qw")).toEqual([]);
    expect(c.alarmOf("query", "qw")).toBeNull();
    // 退去する前に同じ名前で始め直せば、表を作り直して答える。保守のアラームも予約し直し、また消して止まる。
    await c.go(() => c.query.beginQuery("qw", new Uint8Array([1]), [1], c.rt.now() + 5_000));
    expect(tablesOf(c, "qw")).toEqual(QUERY_TABLES);
    expect(c.alarmOf("query", "qw")).not.toBeNull();
    expect((await c.go(() => c.query.progress("qw")))?.answer.state).toBe("running");
    await c.wait(QUERY_RETENTION_MS + 3 * 60_000);
    expect(tablesOf(c, "qw")).toEqual([]);
    expect(c.alarmOf("query", "qw")).toBeNull();
  });

  it("表を作った呼び出しは、成否や問い合わせの有無に関わらず保守のアラームを予約する (表を残したまま止まらない)", async () => {
    const c = cloud({ seed: 11, queryMaintainIntervalMs: 10_000 });
    // 始めていない queryId を尋ねる (名前を指定した MppEngine.run の最初の一手)。
    expect(await c.go(() => c.query.progress("never"))).toBeNull();
    expect(tablesOf(c, "never")).toEqual(QUERY_TABLES);
    expect(c.alarmOf("query", "never")).not.toBeNull();
    // 失敗した呼び出しも表を作る (結果が大きすぎる)。
    await expect(c.go(() => c.query.publishResult("ghost", "t", new Uint8Array(25 * 1024 * 1024), []))).rejects.toBeInstanceOf(ResourceLimitError);
    expect(tablesOf(c, "ghost")).toEqual(QUERY_TABLES);
    expect(c.alarmOf("query", "ghost")).not.toBeNull();
    // 知らないメソッドは表を作らず、アラームも予約しない。
    const stub = (c.queryNs.get("stray" as never) as unknown as { call(m: string, a: unknown[]): Promise<{ ok: boolean }> });
    expect(await c.go(() => stub.call("nope", ["stray"]))).toMatchObject({ ok: false });
    expect(tablesOf(c, "stray")).toEqual([]);
    expect(c.alarmOf("query", "stray")).toBeNull();
    await c.wait(30_000);
    for (const id of ["never", "ghost"]) {
      expect(tablesOf(c, id)).toEqual([]);
      expect(c.alarmOf("query", id)).toBeNull();
    }
  });

  it("冷えた起動の DO に届いた保守のアラームは、呼び出しを待たずに記録を開いて保守する (消した印と取り違えない)", async () => {
    const c = cloud({ seed: 12, queryMaintainIntervalMs: 10_000 });
    await c.go(() => c.query.beginQuery("qc", new Uint8Array([1]), [1], c.rt.now() + 5_000));
    // 退去: SQLite と予約済みのアラームだけが残り、その後は呼び出しが来ない。
    c.restart("query", "qc");
    await c.wait(30_000);
    const db = c.obj("query", "qc").db;
    expect(db.exec("SELECT state FROM queries WHERE query_id='qc'")).toEqual([{ state: "failed" }]);
    expect(c.alarmOf("query", "qc")).not.toBeNull();
    c.restart("query", "qc");
    await c.wait(QUERY_RETENTION_MS + 60_000);
    expect(tablesOf(c, "qc")).toEqual([]);
    expect(c.alarmOf("query", "qc")).toBeNull();
  });

  it("connectLocal と connectMpp は isolate の写し (WorkerCache) を共有する: Tier 1 で確定した行を Tier 2 がすぐ読み、その時刻が isolate の因果の下限になる", async () => {
    const c = cloud({ seed: 13 });
    // 本番の env と同じ名前の束縛 (stub は構造化複製で運ぶ)。isolate は仮想時計で作っておく。
    const env = {
      DINF_REGION: c.regionNs,
      DINF_TX: c.txNs,
      DINF_META: c.metaNs,
      DINF_QUERY: c.queryNs,
      DINF_MPP_EXECUTOR: c.mppNs,
    } as unknown as DinfMppEnv;
    const iso = isolateFor(env, c.rt);
    const db = connectLocal(env);
    await seedRows(c, db, 20);
    await c.wait(3_000);
    await c.go(() => db.prepare("INSERT INTO t (id, k, v) VALUES (100, x'00', 20)").run());
    const afterWrite = iso.cache.observedTs!;
    expect(afterWrite).toBeDefined();
    const res = await c.go(() => connectMpp(env).run(TOTALS));
    // 確定したばかりの行が見える。
    expect(res.rows).toEqual([[sqlInt(21n), sqlInt(210n), sqlInt(0n), sqlInt(20n)]]);
    // Tier 2 の答えの時刻は Tier 1 の書込の後で、同じ写しに残る (次の取引の readTs の下限になる)。
    expect(compareHlc(res.snapshotTs, afterWrite)).toBeGreaterThanOrEqual(0);
    expect(formatHlc(isolateFor(env).cache.observedTs!)).toBe(formatHlc(res.snapshotTs));
    expect(compareHlc(res.snapshotTs, afterWrite)).toBe(1);
    // 同じ isolate の 2 度目の connectMpp も同じ写しを使う。
    expect(isolateFor(env)).toBe(iso);
  });

  it("封筒: 知らないメソッドは断り、実行の誤りはクラスを保ったまま RPC を越えて戻る", async () => {
    const c = cloud({ seed: 9 });
    const host = new MppExecutorHost({ services: () => { throw new ResourceLimitError("no services"); } });
    expect(await host.call("nope", [])).toMatchObject({ ok: false });
    const env = await host.call("runReduce", ["q"]);
    expect(env.ok).toBe(false);
    expect(decodeKernelError((env as { error: Parameters<typeof decodeKernelError>[0] }).error)).toBeInstanceOf(ResourceLimitError);
    const big = new Uint8Array(25 * 1024 * 1024);
    await c.go(() => c.query.beginQuery("q4", new Uint8Array([1]), [1], c.rt.now() + 60_000));
    // QueryDO の誤り (結果が大きすぎる) も ResourceLimitError のまま届く。
    await expect(c.go(() => c.query.publishResult("q4", "t", big, []))).rejects.toBeInstanceOf(ResourceLimitError);
    expect(await new QueryHost({ db: new SqliteBackend(), scheduler: { get: async () => null, set: async () => {}, clear: async () => {} }, runtime: c.rt, r2: c.r2 }).call("nope", [])).toMatchObject({ ok: false });
  });

  it("Finding 1: wrangler.jsonc は workers_dev=false で、handleDinfRequest は既定で Fail-Closed (未設定・空文字を 401 で拒否)", async () => {
    const raw = readFileSync(new URL("../wrangler.jsonc", import.meta.url), "utf8");
    const cfg = JSON.parse(raw.split("\n").filter((l) => !/^\s*\/\//.test(l)).join("\n")) as { workers_dev?: unknown };
    expect(cfg.workers_dev).toBe(false);

    const c = cloud({ seed: 11 });
    const baseEnv = {
      DINF_REGION: c.regionNs,
      DINF_TX: c.txNs,
      DINF_META: c.metaNs,
      DINF_R2: c.r2,
    } as unknown as DinfMppEnv;
    isolateFor(baseEnv, c.rt);

    // 未設定・空文字・空白のみの DINF_AUTH_TOKEN は Hrana 経路を 401 で拒否し、非 Hrana 経路は 404 のままにする。
    for (const token of [undefined, "", "   "] as const) {
      const env = token === undefined ? { ...baseEnv } : { ...baseEnv, DINF_AUTH_TOKEN: token };
      isolateFor(env, c.rt);
      expect((await handleDinfRequest(new Request("https://dinf.test/v3"), env)).status).toBe(401);
      expect((await handleDinfRequest(new Request("https://dinf.test/v3", { headers: { authorization: "Bearer " } }), env)).status).toBe(401);
      expect(
        (
          await handleDinfRequest(
            new Request("https://dinf.test/v2/pipeline", { method: "POST", body: JSON.stringify({ baton: null, requests: [] }) }),
            env,
          )
        ).status,
      ).toBe(401);
      expect((await handleDinfRequest(new Request("https://dinf.test/nope"), env)).status).toBe(404);
    }

    // 有効なトークンがあれば一致する Bearer のみ通す。
    const authed = { ...baseEnv, DINF_AUTH_TOKEN: "s3cr3t" };
    isolateFor(authed, c.rt);
    expect((await handleDinfRequest(new Request("https://dinf.test/v3"), authed)).status).toBe(401);
    expect((await handleDinfRequest(new Request("https://dinf.test/v3", { headers: { authorization: "Bearer wrong" } }), authed)).status).toBe(401);
    expect((await handleDinfRequest(new Request("https://dinf.test/v3", { headers: { authorization: "Bearer s3cr3t" } }), authed)).status).toBe(200);

    // 明示的な allowUnauthenticated: true は未設定時だけ無認証を許可し、空文字の誤設定は引き続き 401 で拒否する。
    const unauthed = { ...baseEnv };
    isolateFor(unauthed, c.rt);
    expect((await (handleDinfRequest as (r: Request, e: DinfMppEnv, o?: { allowUnauthenticated?: boolean }) => Promise<Response>)(
      new Request("https://dinf.test/v3"),
      unauthed,
      { allowUnauthenticated: true },
    )).status).toBe(200);
    const emptyTok = { ...baseEnv, DINF_AUTH_TOKEN: "" };
    isolateFor(emptyTok, c.rt);
    expect((await (handleDinfRequest as (r: Request, e: DinfMppEnv, o?: { allowUnauthenticated?: boolean }) => Promise<Response>)(
      new Request("https://dinf.test/v3"),
      emptyTok,
      { allowUnauthenticated: true },
    )).status).toBe(401);
  });

  it("Finding 3: executorRpcOverStubs は有界の固定ストライププールを使い、並列呼び出しと再送で別のストライプを選ぶ", async () => {
    expect(DEFAULT_MPP_EXECUTOR_STRIPES).toBe(64);
    const rt = new VirtualRuntime(7);
    const seen: string[] = [];
    const ns: NamespaceLike<KernelStubLike> = {
      idFromName: (name) => name,
      get: (id) => ({
        call: async () => {
          seen.push(String(id));
          return { ok: true, value: true };
        },
      }),
    };
    const rpc = executorRpcOverStubs(ns, { runtime: rt });
    for (let i = 0; i < 200; i++) await rpc.runMap({} as never);
    expect(seen).toHaveLength(200);
    for (const name of seen) expect(name).toMatch(/^mpp-stripe-\d+$/);
    expect(new Set(seen).size).toBeLessThanOrEqual(DEFAULT_MPP_EXECUTOR_STRIPES);
    expect(new Set(seen).size).toBe(DEFAULT_MPP_EXECUTOR_STRIPES);

    // 再送時は直前の失敗と同じストライプへ並べず、別のストライプへ送る。
    const attempts: string[] = [];
    const retryNs: NamespaceLike<KernelStubLike> = {
      idFromName: (name) => name,
      get: (id) => ({
        call: async () => {
          attempts.push(String(id));
          if (attempts.length === 1) throw Object.assign(new Error("reset"), { retryable: true });
          return { ok: true, value: true };
        },
      }),
    };
    const retryRpc = executorRpcOverStubs(retryNs, { runtime: rt });
    const run = async <T>(p: Promise<T>) => {
      let done = false;
      p.then(() => (done = true), () => (done = true));
      while (!done) if (!(await rt.step())) await new Promise((r) => setImmediate(r));
      return p;
    };
    await run(retryRpc.runMap({} as never));
    expect(attempts).toHaveLength(2);
    expect(attempts[1]).not.toBe(attempts[0]);
    expect(() => (executorRpcOverStubs as (n: NamespaceLike<KernelStubLike>, o: { runtime: VirtualRuntime }, s?: number) => unknown)(ns, { runtime: rt }, 0)).toThrow(RangeError);
  });

  it("Finding 4: parseInitialRoutes は 0x 接頭辞・奇数桁・非 16 進・不正構造を RangeError で即座に拒否する", () => {
    expect(parseInitialRoutes(undefined)).toBeUndefined();
    expect(parseInitialRoutes("")).toBeUndefined();
    const ok = parseInitialRoutes('[{"regionId":"r0","start":"00","end":"6400aF"},{"regionId":"r1","start":"6400aF","end":"ff"}]');
    expect(ok?.map((r) => [r.regionId, Array.from(r.span.startKey), Array.from(r.span.endKey)])).toEqual([
      ["r0", [0x00], [0x64, 0x00, 0xaf]],
      ["r1", [0x64, 0x00, 0xaf], [0xff]],
    ]);
    for (const bad of [
      "{",
      "{}",
      "[]",
      "[null]",
      '[{"regionId":"","start":"00","end":"ff"}]',
      '[{"regionId":"eu/1","start":"00","end":"ff"}]',
      '[{"regionId":"..","start":"00","end":"ff"}]',
      '[{"regionId":"r0","start":"0x00","end":"0xff"}]',
      '[{"regionId":"r0","start":"00","end":"0x80"}]',
      '[{"regionId":"r0","start":"0","end":"ff"}]',
      '[{"regionId":"r0","start":"00","end":"fff"}]',
      '[{"regionId":"r0","start":"zz","end":"ff"}]',
      '[{"regionId":"r0","start":" 00 ","end":"ff"}]',
      '[{"regionId":"r0","start":"","end":"ff"}]',
      '[{"regionId":"r0","start":0,"end":"ff"}]',
    ]) {
      expect(() => parseInitialRoutes(bad), bad).toThrow(RangeError);
    }
  });
});

describe("workerd の上の src/worker.ts (Miniflare、配備しない)", () => {
  const root = new URL("..", import.meta.url).pathname;
  const bundle = async (opts: Parameters<typeof build>[0]) =>
    (
      await build({
        bundle: true,
        format: "esm",
        platform: "browser",
        target: "es2023",
        external: ["cloudflare:workers"],
        write: false,
        logLevel: "silent",
        ...opts,
      })
    ).outputFiles![0]!.text;

  it("Hrana (baton の stream は DINF_SESSION)、Service Binding の D1 互換 API、保守アラームの WAL の R2", { timeout: 120_000 }, async () => {
    const server = await bundle({ entryPoints: [`${root}src/worker.ts`] });
    // アプリ側の Worker は cf-d-infinity/client (src/binding.ts) だけで D∞ を使う。
    const app = await bundle({
      stdin: {
        resolveDir: root,
        loader: "ts",
        contents: `
          import { connect } from "./src/binding";
          export default {
            async fetch(request, env) {
              const db = connect(env.DB, { intMode: "bigint" });
              const out = {};
              await db.exec("CREATE TABLE a (id INTEGER PRIMARY KEY, n INTEGER, b BLOB, t TEXT)");
              await db.batch([
                db.prepare("INSERT INTO a VALUES (?, ?, ?, ?)").bind(1, 9223372036854775807n, new Uint8Array([0, 255]), "x\u0000y"),
                db.prepare("INSERT INTO a VALUES (?, ?, ?, ?)").bind(2, -5, null, null),
              ]);
              const rows = (await db.prepare("SELECT id, n, b, t FROM a ORDER BY id").all()).results;
              out.rows = rows.map((r) => ({ id: String(r.id), n: r.n === null ? null : String(r.n), b: r.b ? Array.from(r.b) : null, t: r.t }));
              await db.prepare("BEGIN").run();
              await db.prepare("INSERT INTO a (id, n) VALUES (3, 3)").run();
              const other = connect(env.DB);
              out.hidden = await other.prepare("SELECT count(*) AS c FROM a").first("c");
              await db.prepare("ROLLBACK").run();
              out.afterRollback = Number(await db.prepare("SELECT count(*) AS c FROM a").first("c"));
              try {
                await db.prepare("INSERT INTO a (id) VALUES (1)").run();
              } catch (e) {
                out.code = e.code;
              }
              return Response.json(out);
            },
          };`,
      },
    });
    const mf = new Miniflare({
      workers: [
        {
          name: "dinf",
          modules: true,
          script: server,
          compatibilityDate: "2026-07-01",
          bindings: { DINF_AUTH_TOKEN: "workerd-test-token" },
          durableObjects: {
            DINF_REGION: { className: "DinfRegion", useSQLite: true },
            DINF_TX: { className: "DinfTx", useSQLite: true },
            DINF_META: { className: "DinfMeta", useSQLite: true },
            DINF_SESSION: { className: "DinfSession", useSQLite: true },
          },
          r2Buckets: ["DINF_R2"],
        },
        {
          name: "app",
          modules: true,
          script: app,
          compatibilityDate: "2026-07-01",
          serviceBindings: { DB: { name: "dinf", entrypoint: "DinfDatabase" } },
        },
      ],
    });
    try {
      const dinf = await mf.getWorker("dinf");
      const auth = { authorization: "Bearer workerd-test-token" };
      const post = async (body: unknown) => {
        const r = await dinf.fetch("http://dinf/v2/pipeline", {
          method: "POST",
          headers: { "content-type": "application/json", ...auth },
          body: JSON.stringify(body),
        });
        return { status: r.status, body: (await r.json()) as { baton: string | null; results: { response: { result: { rows: unknown[] } } }[] } };
      };
      const ex = (sql: string) => ({ type: "execute", stmt: { sql, want_rows: true } });
      expect((await dinf.fetch("http://dinf/v3")).status).toBe(401);
      expect((await dinf.fetch("http://dinf/v3", { headers: auth })).status).toBe(200);
      expect((await post({ baton: null, requests: [ex("CREATE TABLE h (id INTEGER PRIMARY KEY, v TEXT)"), ex("INSERT INTO h VALUES (1, 'a')"), { type: "close" }] })).status).toBe(200);
      const open = await post({ baton: null, requests: [ex("BEGIN"), ex("INSERT INTO h VALUES (2, 'b')")] });
      expect(open.body.baton).toMatch(/^s[0-9a-f]{32}\./);
      const mid = await post({ baton: open.body.baton, requests: [ex("SELECT count(*) AS n FROM h")] });
      expect(mid.body.results[0]!.response.result.rows).toEqual([[{ type: "integer", value: "2" }]]);
      await post({ baton: mid.body.baton, requests: [ex("COMMIT"), { type: "close" }] });
      const seen = await post({ baton: null, requests: [ex("SELECT v FROM h ORDER BY id"), { type: "close" }] });
      expect(seen.body.results[0]!.response.result.rows).toEqual([[{ type: "text", value: "a" }], [{ type: "text", value: "b" }]]);
      const reused = await post({ baton: open.body.baton, requests: [ex("SELECT 1")] });
      expect(reused.status).toBe(400);

      const res = await (await mf.getWorker("app")).fetch("http://app/");
      expect(await res.json()).toEqual({
        rows: [
          { id: "1", n: "9223372036854775807", b: [0, 255], t: "x\u0000y" },
          { id: "2", n: "-5", b: null, t: null },
        ],
        hidden: 2,
        afterRollback: 2,
        code: "SQLITE_CONSTRAINT",
      });

      // 書込から DEFAULT_FLUSH_DELAY_MS (2 秒) の後に、Region の保守アラームが WAL を R2 へ流す。
      const bucket = await mf.getR2Bucket("DINF_R2");
      let objects = 0;
      for (let i = 0; i < 40 && objects === 0; i++) {
        await new Promise((r) => setTimeout(r, 250));
        objects = (await bucket.list()).objects.length;
      }
      expect(objects).toBeGreaterThan(0);
    } finally {
      await mf.dispose();
    }
  });

  it("分散問い合わせ (Tier 2): 公開の connectLocal と connectMpp が本物の DinfQuery・DinfMppExecutor の上で同じ isolate の写しを共有し、答えが Tier 1 と同じになる。QueryHost の wipe は本物の deleteAll() で表を消す", { timeout: 120_000 }, async () => {
    // src/worker.ts の DO をそのまま書き出し、fetch では Tier 1 (connectLocal) で行を入れて、同じ表を connectMpp で集計する。
    // 利用者が使うのと同じ cf-d-infinity/cloudflare の入口 (src/cloudflare.ts) だけを使う。
    // WipeProbe は DinfQuery と同じ部品の QueryHost を、保持期間 0 と本物の ctx.storage.deleteAll() で組んだ試験用の DO。
    const server = await bundle({
      stdin: {
        resolveDir: root,
        loader: "ts",
        contents: `
          export { DinfRegion, DinfTx, DinfMeta, DinfSession, DinfQuery, DinfMppExecutor, DinfDatabase } from "./src/cloudflare";
          import { DurableObject } from "cloudflare:workers";
          import { cloudflareR2, cloudflareSqlite, connectLocal, connectMpp, doAlarmScheduler, isolateFor, QueryHost } from "./src/cloudflare";
          import { compareHlc, formatHlc } from "./src/hlc";
          import { systemRuntime } from "./src/runtime";
          export class WipeProbe extends DurableObject {
            constructor(ctx, env) {
              super(ctx, env);
              this.host = new QueryHost({
                db: cloudflareSqlite(ctx.storage),
                scheduler: doAlarmScheduler(ctx.storage),
                runtime: systemRuntime,
                r2: cloudflareR2(env.DINF_R2, { runtime: systemRuntime }),
                retentionMs: 0,
                wipe: () => ctx.storage.deleteAll(),
              });
              ctx.blockConcurrencyWhile(() => this.host.start());
            }
            tables() {
              return this.ctx.storage.sql
                .exec("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE '_cf_%' AND name NOT LIKE 'sqlite_%' ORDER BY name")
                .toArray()
                .map((r) => r.name);
            }
            async alarm() {
              await this.host.alarm();
            }
            async call(method, args) {
              const env = await this.host.call(method, args);
              if (!env.ok) throw new Error(method + ": " + JSON.stringify(env.error));
              return env.value;
            }
            async run() {
              const out = {};
              await this.call("beginQuery", ["p", new Uint8Array([1]), [1], Date.now() + 60_000]);
              await this.call("cancelQuery", ["p"]);
              out.before = this.tables();
              out.armed = (await this.ctx.storage.getAlarm()) !== null;
              out.left = await this.host.alarm();
              out.after = this.tables();
              out.alarmAfter = await this.ctx.storage.getAlarm();
              out.again = await this.host.alarm();
              out.afterAgain = this.tables();
              await this.call("beginQuery", ["p2", new Uint8Array([1]), [1], Date.now() + 60_000]);
              out.reborn = this.tables();
              out.state = (await this.call("progress", ["p2"])).answer.state;
              out.rearmed = (await this.ctx.storage.getAlarm()) !== null;
              return out;
            }
          }
          export default {
            async fetch(request, env) {
              if (new URL(request.url).pathname === "/wipe") return Response.json(await env.WIPE_PROBE.get(env.WIPE_PROBE.idFromName("probe")).run());
              const db = connectLocal(env);
              await db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
              await db.batch(Array.from({ length: 30 }, (_, i) => db.prepare("INSERT INTO t VALUES (?, ?)").bind(i + 1, i)));
              const tier1 = await db.prepare("SELECT count(*), sum(v), max(v) FROM t").raw();
              // 書込の直後に、同じ isolate の connectMpp で読む。
              await db.prepare("INSERT INTO t VALUES (31, 100)").run();
              const written = isolateFor(env).cache.observedTs;
              const res = await connectMpp(env).run("SELECT count(*), sum(v), max(v) FROM t", [], { queryId: "wq" });
              const tier2 = res.rows.map((r) => r.map((v) => (v === null ? null : Number(v.value))));
              const progress = await env.DINF_QUERY.get(env.DINF_QUERY.idFromName("wq")).call("progress", ["wq"]);
              return Response.json({
                tier1,
                tier2,
                state: progress.ok && progress.value ? progress.value.answer.state : progress,
                afterWrite: compareHlc(res.snapshotTs, written) >= 0,
                shared: formatHlc(isolateFor(env).cache.observedTs) === formatHlc(res.snapshotTs),
              });
            },
          };`,
      },
    });
    const mf = new Miniflare({
      modules: true,
      script: server,
      compatibilityDate: "2026-07-01",
      durableObjects: {
        DINF_REGION: { className: "DinfRegion", useSQLite: true },
        DINF_TX: { className: "DinfTx", useSQLite: true },
        DINF_META: { className: "DinfMeta", useSQLite: true },
        DINF_SESSION: { className: "DinfSession", useSQLite: true },
        DINF_QUERY: { className: "DinfQuery", useSQLite: true },
        DINF_MPP_EXECUTOR: { className: "DinfMppExecutor", useSQLite: true },
        WIPE_PROBE: { className: "WipeProbe", useSQLite: true },
      },
      r2Buckets: ["DINF_R2"],
    });
    try {
      const res = await mf.dispatchFetch("http://dinf/");
      expect(res.status).toBe(200);
      expect(await res.json()).toEqual({ tier1: [[30, 435, 29]], tier2: [[31, 535, 100]], state: "completed", afterWrite: true, shared: true });
      // Map の出力は R2 Exchange (mpp/<queryId>/...) を通り、Reduce はそこからしか読めない。答えが決まった後は、進行役が
      // DinfQuery の gcQueryExchange で全ての出力を R2 から消す。
      const bucket = await mf.getR2Bucket("DINF_R2");
      expect((await bucket.list({ prefix: "mpp/wq/" })).objects).toEqual([]);

      const tables = ["attempt_objects", "queries", "query_results", "task_winners"];
      const wiped = await mf.dispatchFetch("http://dinf/wipe");
      expect(await wiped.json()).toEqual({
        before: tables,
        armed: true,
        left: 0,
        after: [],
        alarmAfter: null,
        again: 0,
        afterAgain: [],
        reborn: tables,
        state: "running",
        rearmed: true,
      });
    } finally {
      await mf.dispose();
    }
  });

  it("P1-1: isolate で共有する写し (WorkerCache) は、実 TCP RST による要求取消があっても後の要求を止めない", { timeout: 120_000 }, async () => {
    // Fable 5.2 指摘: 通常の Miniflare 入口への fetch abort では Worker 要求が取り消されず偽の緑になる。
    // unsafeDirectSockets + net.connect + resetAndDestroy() で workerd の要求取消を実際に起こし、
    // getCatalog / allocateRowidBlock の遅延中に切断しても後続要求が止まらないことを確かめる。
    const server = await bundle({
      stdin: {
        resolveDir: root,
        loader: "ts",
        contents: `
          import { DinfMeta as BaseMeta, handleDinfRequest } from "./src/cloudflare";
          export { DinfDatabase, DinfMppExecutor, DinfQuery, DinfRegion, DinfSession, DinfTx } from "./src/cloudflare";
          let delayMethod = "";
          let delayMs = 0;
          export class DinfMeta extends BaseMeta {
            override async call(method: string, args: unknown[]) {
              if (method === delayMethod && delayMs > 0) await scheduler.wait(delayMs);
              return super.call(method, args);
            }
          }
          export default {
            async fetch(request: Request, env: Parameters<typeof handleDinfRequest>[1]) {
              const url = new URL(request.url);
              if (url.pathname === "/__delay") {
                delayMethod = url.searchParams.get("method") ?? "";
                delayMs = Number(url.searchParams.get("ms") ?? "0");
                return new Response("ok");
              }
              return handleDinfRequest(request, env);
            },
          };
        `,
      },
    });
    const mf = new Miniflare({
      modules: true,
      script: server,
      compatibilityDate: "2026-07-01",
      bindings: { DINF_AUTH_TOKEN: "workerd-cancel-token" },
      durableObjects: {
        DINF_REGION: { className: "DinfRegion", useSQLite: true },
        DINF_TX: { className: "DinfTx", useSQLite: true },
        DINF_META: { className: "DinfMeta", useSQLite: true },
        DINF_SESSION: { className: "DinfSession", useSQLite: true },
      },
      r2Buckets: ["DINF_R2"],
      unsafeDirectSockets: [{ host: "127.0.0.1", port: 0 }],
    });
    try {
      await mf.ready;
      const base = new URL(String(await mf.unsafeGetDirectURL()));
      const bodyOf = (sql: string) =>
        JSON.stringify({ baton: null, requests: [{ type: "execute", stmt: { sql, want_rows: true } }, { type: "close" }] });
      const post = async (sql: string, timeoutMs = 6_000) => {
        const res = await fetch(new URL("/v3/pipeline", base), {
          method: "POST",
          headers: { "content-type": "application/json", authorization: "Bearer workerd-cancel-token" },
          body: bodyOf(sql),
          signal: AbortSignal.timeout(timeoutMs),
        });
        expect(res.status).toBe(200);
        return (await res.json()) as { results: { type: string }[] };
      };
      const sendAndRst = async (sql: string, afterMs = 150) => {
        const body = bodyOf(sql);
        const sock = net.connect(Number(base.port), base.hostname);
        await new Promise<void>((r) => sock.once("connect", r));
        sock.write(
          `POST /v3/pipeline HTTP/1.1\r\nhost: x\r\nauthorization: Bearer workerd-cancel-token\r\ncontent-type: application/json\r\ncontent-length: ${Buffer.byteLength(body)}\r\n\r\n${body}`,
        );
        await new Promise((r) => setTimeout(r, afterMs));
        sock.resetAndDestroy();
      };
      const setDelay = (method: string, ms: number) =>
        fetch(new URL(`/__delay?method=${method}&ms=${ms}`, base)).then((r) => expect(r.status).toBe(200));

      expect((await post("CREATE TABLE r (id INTEGER PRIMARY KEY, v INTEGER)")).results[0]!.type).toBe("ok");
      expect((await post("INSERT INTO r(v) VALUES (1)")).results[0]!.type).toBe("ok");

      // 1. getCatalog 遅延中に借用切れ (2 秒) からの最初の要求を TCP RST で切る。
      await new Promise((r) => setTimeout(r, 2_200));
      await setDelay("getCatalog", 600);
      await sendAndRst("INSERT INTO r(v) VALUES (2)", 150);
      expect((await post("INSERT INTO r(v) VALUES (3)")).results[0]!.type).toBe("ok");
      expect((await post("SELECT count(*) FROM r")).results[0]!.type).toBe("ok");

      // 2. allocateRowidBlock 遅延中に新しい表の自動採番要求を TCP RST で切る。
      await setDelay("", 0);
      expect((await post("CREATE TABLE r2 (id INTEGER PRIMARY KEY, v INTEGER)")).results[0]!.type).toBe("ok");
      await setDelay("allocateRowidBlock", 600);
      await sendAndRst("INSERT INTO r2(v) VALUES (1)", 150);
      expect((await post("INSERT INTO r2(v) VALUES (2)")).results[0]!.type).toBe("ok");
    } finally {
      await mf.dispose();
    }
  });

  it("P1-2: 取引内 DDL は約 10 秒の無通信退避を跨いだ 16 秒待機後も keepAlive で確定できる", { timeout: 60_000 }, async () => {
    const server = await bundle({
      stdin: {
        resolveDir: root,
        loader: "ts",
        contents: `
          import { connectLocal } from "./src/cloudflare";
          export { DinfDatabase, DinfMeta, DinfMppExecutor, DinfQuery, DinfRegion, DinfSession, DinfTx } from "./src/cloudflare";
          export default {
            async fetch(_req: Request, env: Parameters<typeof connectLocal>[0]) {
              const db = connectLocal(env);
              await db.transaction(async (tx) => {
                await tx.prepare("CREATE TABLE m_evict (id INTEGER PRIMARY KEY, v TEXT)").run();
                await scheduler.wait(16_000);
                await tx.prepare("INSERT INTO m_evict VALUES (1, 'survived')").run();
              });
              const row = await db.prepare("SELECT v FROM m_evict WHERE id = 1").first("v");
              return Response.json({ row });
            },
          };
        `,
      },
    });
    const mf = new Miniflare({
      modules: true,
      script: server,
      compatibilityDate: "2026-07-01",
      durableObjects: {
        DINF_REGION: { className: "DinfRegion", useSQLite: true },
        DINF_TX: { className: "DinfTx", useSQLite: true },
        DINF_META: { className: "DinfMeta", useSQLite: true },
        DINF_SESSION: { className: "DinfSession", useSQLite: true },
      },
      r2Buckets: ["DINF_R2"],
    });
    try {
      const res = await mf.dispatchFetch("http://dinf.test/");
      expect(res.status).toBe(200);
      expect(await res.json()).toEqual({ row: "survived" });
    } finally {
      await mf.dispose();
    }
  });

  it("bindingExecutor は close 成功時・失敗時のどちらでも session stub の Symbol.dispose を呼ぶ", async () => {
    const { bindingExecutor } = await import("../src/binding");
    let disposedOk = 0;
    let disposedErr = 0;
    let shouldFail = false;
    const emptyResult = {
      columns: [],
      rows: [],
      changes: 0,
      lastInsertRowid: null,
      durationMs: 0,
      bookmark: null,
    };
    const exec = bindingExecutor({
      execute: async () => ({ ok: true, value: emptyResult }),
      batch: async () => ({ ok: true, value: [] }),
      openSession: async () => ({
        execute: async () => ({ ok: true, value: { ...emptyResult, inTransaction: false } }),
        inTransaction: async () => false,
        close: async () => {
          if (shouldFail) throw new Error("remote close failed");
        },
        [Symbol.dispose]() {
          if (shouldFail) disposedErr += 1;
          else disposedOk += 1;
        },
      }),
    });
    const s1 = await exec.openSession();
    await s1.close();
    expect(disposedOk).toBe(1);

    shouldFail = true;
    const s2 = await exec.openSession();
    await expect(s2.close()).rejects.toThrow("remote close failed");
    expect(disposedErr).toBe(1);
  });

  it("DINF-R3a/R3b (workerd): > 4 MiB 取引と 3.89 MB UTF-8 TOAST 行が成功し、12 MiB 超と 64 KiB 超索引は生 SQLITE_TOOBIG でなく ResourceLimitError になる", { timeout: 60_000 }, async () => {
    const server = await bundle({
      stdin: {
        resolveDir: root,
        loader: "ts",
        contents: `
          import { connectLocal } from "./src/cloudflare";
          import { ResourceLimitError } from "./src/errors";
          export { DinfDatabase, DinfMeta, DinfMppExecutor, DinfQuery, DinfRegion, DinfSession, DinfTx } from "./src/cloudflare";
          export default {
            async fetch(_req: Request, env: Parameters<typeof connectLocal>[0]) {
              const db = connectLocal(env);
              await db.prepare("CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT NOT NULL DEFAULT '', body TEXT NOT NULL)").run();
              const body500k = "a".repeat(500_000);
              await db.transaction(async (tx) => {
                for (let i = 1; i <= 10; i++) {
                  await tx.prepare("INSERT INTO docs (id, title, body) VALUES (?, ?, ?)").bind(i, "t" + i, body500k).run();
                }
              });
              const agg = await db.prepare("SELECT count(*) AS cnt, sum(length(body)) AS total FROM docs").first();

              // 3.89 MB UTF-8 Markdown 単一列 (実 Rebabel 欠落行サイズ) の INSERT -> メタ UPDATE -> SELECT -> DELETE
              const unit = "翻訳本文 # Workerd TOAST\\n" + "w".repeat(240) + "\\n";
              const body389 = unit.repeat(Math.ceil(3_890_000 / new TextEncoder().encode(unit).byteLength)) + "WORKERD_OK";
              await db.prepare("INSERT INTO docs (id, title, body) VALUES (?, ?, ?)").bind(99, "v1", body389).run();
              await db.prepare("UPDATE docs SET title = 'v2' WHERE id = 99").run();
              const fetched = await db.prepare("SELECT title, length(body) AS len, body FROM docs WHERE id = 99").first<{ title: string; len: number; body: string }>();
              const toastOk = fetched !== null && fetched.title === "v2" && fetched.body === body389 && fetched.len === [...body389].length;
              await db.prepare("DELETE FROM docs WHERE id = 99").run();
              const afterDelete = await db.prepare("SELECT count(*) AS cnt FROM docs WHERE id = 99").first<{ cnt: number }>();

              // 12 MiB 超単一列 -> ResourceLimitError
              let tooBigColErr = "none";
              try {
                await db.prepare("INSERT INTO docs (id, title, body) VALUES (?, ?, ?)").bind(100, "huge", "b".repeat(12 * 1024 * 1024 + 64)).run();
              } catch (e: unknown) {
                tooBigColErr = e instanceof ResourceLimitError ? "ResourceLimitError" : String(e);
              }

              // 64 KiB 超索引列 -> ResourceLimitError
              await db.prepare("CREATE TABLE idx_t (id INTEGER PRIMARY KEY, k TEXT)").run();
              await db.prepare("CREATE INDEX idx_k ON idx_t(k)").run();
              let tooBigIdxErr = "none";
              try {
                await db.prepare("INSERT INTO idx_t VALUES (1, ?)").bind("k".repeat(70_000)).run();
              } catch (e: unknown) {
                tooBigIdxErr = e instanceof ResourceLimitError ? "ResourceLimitError" : String(e);
              }

              return Response.json({ agg, toastOk, afterDeleteCnt: afterDelete?.cnt ?? -1, tooBigColErr, tooBigIdxErr });
            },
          };
        `,
      },
    });
    const mf = new Miniflare({
      modules: true,
      script: server,
      compatibilityDate: "2026-07-01",
      durableObjects: {
        DINF_REGION: { className: "DinfRegion", useSQLite: true },
        DINF_TX: { className: "DinfTx", useSQLite: true },
        DINF_META: { className: "DinfMeta", useSQLite: true },
        DINF_SESSION: { className: "DinfSession", useSQLite: true },
      },
      r2Buckets: ["DINF_R2"],
    });
    try {
      const res = await mf.dispatchFetch("http://dinf.test/");
      expect(res.status).toBe(200);
      expect(await res.json()).toEqual({
        agg: { cnt: 10, total: 5_000_000 },
        toastOk: true,
        afterDeleteCnt: 0,
        tooBigColErr: "ResourceLimitError",
        tooBigIdxErr: "ResourceLimitError",
      });
    } finally {
      await mf.dispose();
    }
  });

  it("DINF-R2B-1/R2B-2 (workerd): 実 DinfRegion 上の 16 並行 autocommit UPDATE が FIFO 揮発ロック＋有界再試行で 16/16 正確に完了する", async () => {
    const server = await bundle({
      stdin: {
        resolveDir: process.cwd(),
        loader: "ts",
        contents: `
          import { connectLocal } from "./src/cloudflare";
          export { DinfDatabase, DinfMeta, DinfMppExecutor, DinfQuery, DinfRegion, DinfSession, DinfTx } from "./src/cloudflare";
          export default {
            async fetch(req: Request, env: Parameters<typeof connectLocal>[0]) {
              const url = new URL(req.url);
              const db = connectLocal(env);
              if (url.pathname === "/setup") {
                await db.prepare("CREATE TABLE counters (id INTEGER PRIMARY KEY, u TEXT UNIQUE, c INTEGER NOT NULL)").run();
                await db.prepare("INSERT INTO counters VALUES (1, 'hot', 0)").run();
                return Response.json({ ok: true });
              }
              if (url.pathname === "/inc") {
                await db.prepare("UPDATE counters SET c = c + 1 WHERE u = 'hot'").run();
                return Response.json({ ok: true });
              }
              const row = await db.prepare("SELECT c FROM counters WHERE id = 1").first<{ c: number }>();
              return Response.json({ c: row?.c ?? -1 });
            },
          };
        `,
      },
    });
    // d/・g/・u/ 分離経路で Single-Writer Read-Fence + FIFO 揮発ロックを実 workerd で検証する。
    const initialRoutes = JSON.stringify([
      { regionId: "r0", start: "00", end: "67" },
      { regionId: "r1", start: "67", end: "75" },
      { regionId: "r2", start: "75", end: "ff" },
    ]);
    const mf = new Miniflare({
      modules: true,
      script: server,
      compatibilityDate: "2026-07-01",
      bindings: { DINF_INITIAL_ROUTES: initialRoutes },
      durableObjects: {
        DINF_REGION: { className: "DinfRegion", useSQLite: true },
        DINF_TX: { className: "DinfTx", useSQLite: true },
        DINF_META: { className: "DinfMeta", useSQLite: true },
        DINF_SESSION: { className: "DinfSession", useSQLite: true },
      },
      r2Buckets: ["DINF_R2"],
    });
    try {
      expect((await mf.dispatchFetch("http://dinf.test/setup")).status).toBe(200);
      const responses = await Promise.all(Array.from({ length: 16 }, () => mf.dispatchFetch("http://dinf.test/inc")));
      for (const r of responses) expect(r.status).toBe(200);
      const check = await mf.dispatchFetch("http://dinf.test/check");
      expect(check.status).toBe(200);
      expect(await check.json()).toEqual({ c: 16 });
    } finally {
      await mf.dispose();
    }
  });

  it("Service Binding 専用構成 (workerd): DinfDatabase.regions() の容量観測と splitRegion() の自動中央値分割が TOAST 行ごと無停止で完了する", { timeout: 60_000 }, async () => {
    // 公開 HTTP 入口を持たない D∞ Worker (fetch は常に 404) と、Service Binding のみで接続する運用・アプリ Worker。
    const server = await bundle({
      stdin: {
        resolveDir: root,
        loader: "ts",
        contents: `
          export { DinfDatabase, DinfMeta, DinfMppExecutor, DinfQuery, DinfRegion, DinfSession, DinfTx } from "./src/cloudflare";
          export default {
            async fetch() {
              return new Response("not found", { status: 404 });
            },
          };
        `,
      },
    });
    const app = await bundle({
      stdin: {
        resolveDir: root,
        loader: "ts",
        contents: `
          import { connect, type DinfBinding } from "./src/binding";
          export default {
            async fetch(_req: Request, env: { DB: DinfBinding }) {
              const db = connect(env.DB);
              await db.prepare("CREATE TABLE articles (id TEXT NOT NULL PRIMARY KEY, body TEXT NOT NULL)").run();
              const bigToast = "T".repeat(120_000);
              for (const [id, body] of [
                ["a-01", "alpha".repeat(400)],
                ["b-02", "bravo".repeat(400)],
                ["c-03", bigToast],
                ["m-04", "mike".repeat(400)],
                ["t-05", "tango".repeat(400)],
                ["z-06", "zulu".repeat(400)],
              ] as const) {
                await db.prepare("INSERT INTO articles VALUES (?, ?)").bind(id, body).run();
              }

              const fastEnv = await env.DB.regions!({ fast: true });
              if (!fastEnv.ok) throw new Error(fastEnv.error.message);
              const beforeEnv = await env.DB.regions!();
              if (!beforeEnv.ok) throw new Error(beforeEnv.error.message);
              const splitEnv = await env.DB.splitRegion!("r0", undefined, "ops-split");
              if (!splitEnv.ok) throw new Error(splitEnv.error.message);
              const afterEnv = await env.DB.regions!();
              if (!afterEnv.ok) throw new Error(afterEnv.error.message);

              // 分割後の両子 Region を跨ぐ書込と TOAST 読取がそのまま通ること。
              await db.prepare("INSERT INTO articles VALUES ('a-00', 'left-child'), ('zz-99', 'right-child')").run();
              const rows = (await db.prepare("SELECT id, length(body) AS len FROM articles ORDER BY id").all<{ id: string; len: number }>()).results;
              const toastRow = await db.prepare("SELECT body FROM articles WHERE id = 'c-03'").first<{ body: string }>();

              return Response.json({
                fast: fastEnv.value,
                before: beforeEnv.value,
                split: splitEnv.value,
                after: afterEnv.value,
                rows,
                toastExact: toastRow?.body === bigToast,
              });
            },
          };
        `,
      },
    });
    const mf = new Miniflare({
      workers: [
        {
          name: "dinf",
          modules: true,
          script: server,
          compatibilityDate: "2026-07-01",
          durableObjects: {
            DINF_REGION: { className: "DinfRegion", useSQLite: true },
            DINF_TX: { className: "DinfTx", useSQLite: true },
            DINF_META: { className: "DinfMeta", useSQLite: true },
            DINF_SESSION: { className: "DinfSession", useSQLite: true },
          },
          r2Buckets: ["DINF_R2"],
        },
        {
          name: "app",
          modules: true,
          script: app,
          compatibilityDate: "2026-07-01",
          serviceBindings: { DB: { name: "dinf", entrypoint: "DinfDatabase" } },
        },
      ],
    });
    try {
      const dinf = await mf.getWorker("dinf");
      expect((await dinf.fetch("http://dinf/v3/pipeline", { method: "POST" })).status).toBe(404);

      const res = await (await mf.getWorker("app")).fetch("http://app/");
      expect(res.status).toBe(200);
      const body = (await res.json()) as {
        fast: {
          regionId: string;
          liveRows: number;
          databaseBytes: number | null;
          suggestedSplitKeyHex: string | null;
        }[];
        before: {
          regionId: string;
          liveRows: number;
          overflowChunks: number;
          databaseBytes: number | null;
          suggestedSplitKeyHex: string | null;
        }[];
        split: { left: { regionId: string }; right: { regionId: string } };
        after: { regionId: string; liveRows: number; databaseBytes: number | null }[];
        rows: { id: string; len: number }[];
        toastExact: boolean;
      };
      expect(body.fast).toHaveLength(1);
      expect(body.fast[0]!.databaseBytes).toBeGreaterThan(0);
      expect(body.fast[0]!.liveRows).toBe(0);
      expect(body.fast[0]!.suggestedSplitKeyHex).toBeNull();
      expect(body.before).toHaveLength(1);
      expect(body.before[0]!.regionId).toBe("r0");
      // rowid 表 + TEXT PRIMARY KEY の u/ 一意索引で 6 行 × 2 KV = 12 エントリ。
      expect(body.before[0]!.liveRows).toBe(12);
      expect(body.before[0]!.overflowChunks).toBeGreaterThan(0);
      expect(body.before[0]!.databaseBytes).toBeGreaterThan(0);
      expect(body.before[0]!.suggestedSplitKeyHex).toMatch(/^[0-9a-f]+$/);

      expect(body.split.left.regionId).toBe("ops-split-L");
      expect(body.split.right.regionId).toBe("ops-split-R");
      expect(body.after.map((r) => r.regionId)).toEqual(["ops-split-L", "ops-split-R"]);
      expect(body.after[0]!.liveRows + body.after[1]!.liveRows).toBe(12);
      expect(body.after[0]!.databaseBytes).toBeGreaterThan(0);
      expect(body.after[1]!.databaseBytes).toBeGreaterThan(0);

      expect(body.toastExact).toBe(true);
      expect(body.rows).toEqual([
        { id: "a-00", len: 10 },
        { id: "a-01", len: 2000 },
        { id: "b-02", len: 2000 },
        { id: "c-03", len: 120_000 },
        { id: "m-04", len: 1600 },
        { id: "t-05", len: 2000 },
        { id: "z-06", len: 1600 },
        { id: "zz-99", len: 11 },
      ]);
    } finally {
      await mf.dispose();
    }
  });

  it("eraseRetentionMsOf の検証と、RegionHost.armAfterWrite による遠未来アラームの前倒し", async () => {
    expect(eraseRetentionMsOf({})).toBeUndefined();
    expect(eraseRetentionMsOf({ DINF_ERASE_RETENTION_MS: "" })).toBeUndefined();
    expect(eraseRetentionMsOf({ DINF_ERASE_RETENTION_MS: "3600000" })).toBe(3_600_000);
    expect(eraseRetentionMsOf({ DINF_ERASE_RETENTION_MS: "120000" })).toBe(120_000);
    expect(() => eraseRetentionMsOf({ DINF_ERASE_RETENTION_MS: "119999" })).toThrow(RangeError);
    expect(() => eraseRetentionMsOf({ DINF_ERASE_RETENTION_MS: "0" })).toThrow(RangeError);
    expect(() => eraseRetentionMsOf({ DINF_ERASE_RETENTION_MS: "-5" })).toThrow(RangeError);
    expect(() => eraseRetentionMsOf({ DINF_ERASE_RETENTION_MS: "abc" })).toThrow(RangeError);

    // 60 分の物理消去保持期間を設定し、遠未来のアラームが残っている状態で新規書込が入ると
    // WAL_FLUSH_DELAY_MS (2_000 ms) へ即座に前倒しされることを検証する。
    const c = new MiniCloud({
      spans: tableSlotSpans(1),
      maintenance: { eraseRetentionMs: 3_600_000 },
    });
    const db = c.d1();
    await c.run(db.prepare("CREATE TABLE secrets (id INTEGER PRIMARY KEY, val TEXT NOT NULL)").run());
    await c.run(db.prepare("INSERT INTO secrets VALUES (1, 'v1')").run());
    const r0 = c.obj("region", "r0");

    // 最初の WAL フラッシュ (2s) を走らせ、上書きで 60 分先の消去アラームを予約させる。
    await c.run(sleep(c.rt, 2_500));
    await c.run(db.prepare("UPDATE secrets SET val = 'v2' WHERE id = 1").run());
    expect(r0.alarmAt).not.toBeNull();
    expect(r0.alarmAt! - c.rt.now()).toBeLessThanOrEqual(2_000);

    // WAL フラッシュと outcome 回収 (10 分) を終えた 15 分時点では、残るアラームは 60 分先の物理消去 (~45 分後) を指す。
    await c.run(sleep(c.rt, 15 * 60_000));
    const farFutureAlarm = r0.alarmAt;
    expect(farFutureAlarm).not.toBeNull();
    expect(farFutureAlarm! - c.rt.now()).toBeGreaterThan(40 * 60_000);

    // ここで新たな削除が入ると、RegionHost.armAfterWrite が ~45 分先のアラームを 2 秒後へ前倒しすること。
    await c.run(db.prepare("DELETE FROM secrets WHERE id = 1").run());
    expect(r0.alarmAt).not.toBeNull();
    expect(r0.alarmAt!).toBeLessThan(farFutureAlarm!);
    expect(r0.alarmAt! - c.rt.now()).toBeLessThanOrEqual(2_000);
  });

  it("DINF_LOCATION_HINT・DINF_DO_NAME_PREFIX・cloudflareR2 keyPrefix の検証と stub / R2 名前空間分離", async () => {
    expect(locationHintOf({})).toBeUndefined();
    expect(locationHintOf({ DINF_LOCATION_HINT: "" })).toBeUndefined();
    expect(locationHintOf({ DINF_LOCATION_HINT: "apac" })).toBe("apac");
    expect(locationHintOf({ DINF_LOCATION_HINT: "apac-ne" })).toBe("apac-ne");
    expect(() => locationHintOf({ DINF_LOCATION_HINT: "tokyo" })).toThrow(RangeError);

    expect(doNamePrefixOf({})).toBeUndefined();
    expect(doNamePrefixOf({ DINF_DO_NAME_PREFIX: "" })).toBeUndefined();
    expect(doNamePrefixOf({ DINF_DO_NAME_PREFIX: "apac1:" })).toBe("apac1:");
    expect(doNamePrefixOf({ DINF_DO_NAME_PREFIX: "apac_2:" })).toBe("apac_2:");
    expect(() => doNamePrefixOf({ DINF_DO_NAME_PREFIX: "apac_2" })).toThrow(RangeError);
    expect(() => doNamePrefixOf({ DINF_DO_NAME_PREFIX: "bad/prefix" })).toThrow(RangeError);
    expect(() => doNamePrefixOf({ DINF_DO_NAME_PREFIX: "a:b:" })).toThrow(RangeError);

    expect(prefixedDoName({ DINF_DO_NAME_PREFIX: "apac1:" }, "r0")).toBe("apac1:r0");
    expect(prefixedDoName({}, "r0")).toBe("r0");
    expect(r2KeyPrefixOf({ DINF_DO_NAME_PREFIX: "apac1:" })).toBe("ns/apac1/");
    expect(r2KeyPrefixOf({})).toBe("");

    // stub 層が idFromName に接頭辞を付け、ns.get に { locationHint } を渡すこと (未指定時は 1 引数)。
    const seenCalls: { readonly name: string; readonly getArgs: unknown[] }[] = [];
    const makeSpyNs = <T>(target: T) => ({
      idFromName: (name: string) => ({ __id: name }),
      get: (...args: unknown[]) => {
        const idObj = args[0] as { __id: string };
        seenCalls.push({ name: idObj.__id, getArgs: args });
        return target;
      },
    });
    const rt = new VirtualRuntime(1);
    const regionNs = makeSpyNs({
      call: async () => ({ ok: true as const, value: "ok" }),
      provision: async () => ({ ok: true as const, value: undefined }),
    });
    const metaNs = makeSpyNs({
      call: async () => ({ ok: true as const, value: [] }),
    });
    const txNs = makeSpyNs({
      call: async () => ({ ok: true as const, value: undefined }),
    });
    const queryNs = makeSpyNs({
      call: async () => ({ ok: true as const, value: undefined }),
    });
    const execNs = makeSpyNs({
      call: async () => ({ ok: true as const, value: true }),
    });

    const opts = { runtime: rt, locationHint: "apac" as const, doNamePrefix: "apac1:" };
    await regionRpcOverStubs(regionNs as never, opts)("r7", "status");
    await provisionOverStubs(regionNs as never, opts)(
      { regionId: "r7-L", routeEpoch: 2, span: { startKey: new Uint8Array([0]), endKey: new Uint8Array([255]) } },
      { parentRegionId: "r7", splitId: "sp1", schemaEpoch: 1 },
    );
    await metaRpcOverStub(metaNs as never, opts).routes();
    await txRouterOverStubs(txNs as never, opts).forget("tx-123");
    await queryRpcOverStubs(queryNs as never, opts).cancelQuery("q-99");
    await executorRpcOverStubs(execNs as never, opts, 4).runMap({} as never);

    expect(seenCalls.map((c) => c.name)).toEqual([
      "apac1:r7",
      "apac1:r7-L",
      "apac1:meta",
      expect.stringMatching(/^apac1:tx-stripe-\d+$/),
      "apac1:q-99",
      expect.stringMatching(/^apac1:mpp-stripe-\d+$/),
    ]);
    for (const call of seenCalls) {
      expect(call.getArgs).toHaveLength(2);
      expect(call.getArgs[1]).toEqual({ locationHint: "apac" });
    }

    // 未指定時は ns.get(id) の 1 引数呼出を維持する。
    seenCalls.length = 0;
    await metaRpcOverStub(metaNs as never, { runtime: rt }).routes();
    expect(seenCalls).toHaveLength(1);
    expect(seenCalls[0]!.name).toBe("meta");
    expect(seenCalls[0]!.getArgs).toHaveLength(1);

    // cloudflareR2 の keyPrefix が物理キーに接頭辞を付け、論理キーを剥がして返すこと。
    const rawStore = new Map<string, Uint8Array>();
    const fakeBucket = {
      put: async (k: string, v: Uint8Array) => {
        rawStore.set(k, new Uint8Array(v));
      },
      get: async (k: string) => {
        const v = rawStore.get(k);
        return v ? { arrayBuffer: async () => v.buffer.slice(v.byteOffset, v.byteOffset + v.byteLength) } : null;
      },
      head: async (k: string) => {
        const v = rawStore.get(k);
        return v ? { key: k, size: v.byteLength } : null;
      },
      list: async ({ prefix }: { prefix?: string }) => {
        const p = prefix ?? "";
        const objects = [...rawStore.entries()]
          .filter(([k]) => k.startsWith(p))
          .map(([k, v]) => ({ key: k, size: v.byteLength }));
        return { objects, truncated: false };
      },
      delete: async (k: string) => {
        rawStore.delete(k);
      },
    } as unknown as R2Bucket;

    rawStore.set("regions/r0/legacy.sst", new Uint8Array([9, 9]));
    const prefixedR2 = cloudflareR2(fakeBucket, { runtime: rt, keyPrefix: "ns/apac1/" });
    await prefixedR2.put("regions/r0/001.wal", new Uint8Array([1, 2, 3]));
    expect(rawStore.has("ns/apac1/regions/r0/001.wal")).toBe(true);
    expect(await prefixedR2.head("regions/r0/001.wal")).toEqual({ key: "regions/r0/001.wal", size: 3 });
    const listed = await prefixedR2.list({ prefix: "regions/r0/" });
    expect(listed.objects).toEqual([{ key: "regions/r0/001.wal", size: 3 }]);
    await prefixedR2.delete("regions/r0/001.wal");
    expect(rawStore.has("ns/apac1/regions/r0/001.wal")).toBe(false);
    expect(rawStore.has("regions/r0/legacy.sst")).toBe(true);
  });

  it("workerd 実機検証: DINF_LOCATION_HINT=apac と DINF_DO_NAME_PREFIX=apac1: への切替で同一 DO/R2 永続領域上に独立クラスタと R2 名前空間が立ち、旧世代 DO は退役保護される", { timeout: 60_000 }, async () => {
    const server = await bundle({
      stdin: {
        resolveDir: root,
        loader: "ts",
        contents: `
          export { DinfDatabase, DinfMeta, DinfMppExecutor, DinfQuery, DinfRegion, DinfSession, DinfTx } from "./src/cloudflare";
          export default {
            async fetch(req: Request, env: { DINF_R2: R2Bucket; DINF_REGION: DurableObjectNamespace }) {
              const url = new URL(req.url);
              if (url.pathname === "/probe-legacy-r0") {
                const stub = env.DINF_REGION.get(env.DINF_REGION.idFromName("r0")) as unknown as {
                  call(regionId: string, method: string, args: unknown[]): Promise<unknown>;
                };
                return Response.json(await stub.call("r0", "status", []));
              }
              const listed = await env.DINF_R2.list();
              return Response.json({ keys: listed.objects.map((o) => o.key).sort() });
            },
          };
        `,
      },
    });
    const app = await bundle({
      stdin: {
        resolveDir: root,
        loader: "ts",
        contents: `
          import { connect, type DinfBinding } from "./src/binding";
          export default {
            async fetch(req: Request, env: { DB: DinfBinding }) {
              const url = new URL(req.url);
              const label = url.searchParams.get("cluster") ?? "apac";
              const db = connect(env.DB);
              await db.prepare("CREATE TABLE items (id TEXT NOT NULL PRIMARY KEY, val TEXT NOT NULL)").run();
              const tuples = Array.from({ length: 16 }, (_, i) => \`('\${label}-\${String(i).padStart(2, "0")}', 'v-\${label}-\${i}')\`).join(", ");
              await db.prepare(\`INSERT INTO items VALUES \${tuples}\`).run();
              const splitRes = await env.DB.splitRegion!("r0", undefined, \`split-\${label}\`);
              if (!splitRes.ok) throw new Error(splitRes.error.message);
              const rows = (await db.prepare("SELECT id, val FROM items ORDER BY id").all<{ id: string; val: string }>()).results;
              return Response.json({ count: rows.length, first: rows[0]?.id, split: splitRes.value });
            },
          };
        `,
      },
    });

    const persistDir = mkdtempSync(join(tmpdir(), "dinf-prefix-mf-"));
    const doPersist = join(persistDir, "do");
    const r2Persist = join(persistDir, "r2");
    const makeMf = (bindings: Record<string, string>) =>
      new Miniflare({
        durableObjectsPersist: doPersist,
        r2Persist,
        workers: [
          {
            name: "dinf",
            modules: true,
            script: server,
            compatibilityDate: "2026-07-01",
            bindings,
            durableObjects: {
              DINF_REGION: { className: "DinfRegion", useSQLite: true },
              DINF_TX: { className: "DinfTx", useSQLite: true },
              DINF_META: { className: "DinfMeta", useSQLite: true },
              DINF_SESSION: { className: "DinfSession", useSQLite: true },
            },
            r2Buckets: { DINF_R2: "shared-r2" },
          },
          {
            name: "app",
            modules: true,
            script: app,
            compatibilityDate: "2026-07-01",
            serviceBindings: { DB: { name: "dinf", entrypoint: "DinfDatabase" } },
          },
        ],
      });

    try {
      // 第 1 配備 (接頭辞なし): 表作成・一括 INSERT・Split で DO SQLite と R2 `regions/...` に永続状態を作る。
      const mf1 = makeMf({});
      try {
        const rLegacy = await (await mf1.getWorker("app")).fetch("http://app/?cluster=legacy");
        expect(rLegacy.status).toBe(200);
        expect(await rLegacy.json()).toMatchObject({ count: 16, first: "legacy-00" });
      } finally {
        await mf1.dispose();
      }

      // 第 2 配備 (`DINF_LOCATION_HINT=apac`, `DINF_DO_NAME_PREFIX=apac1:`):
      // 同一永続ディレクトリ上で新しい `apac1:*` クラスタが空から起動し、R2 も `ns/apac1/regions/...` に分離される。
      const mf2 = makeMf({ DINF_LOCATION_HINT: "apac", DINF_DO_NAME_PREFIX: "apac1:" });
      try {
        const rApac = await (await mf2.getWorker("app")).fetch("http://app/?cluster=apac");
        expect(rApac.status).toBe(200);
        expect(await rApac.json()).toMatchObject({ count: 16, first: "apac-00" });

        const dinfWorker = await mf2.getWorker("dinf");
        const r2KeysRes = await dinfWorker.fetch("http://dinf/");
        const { keys } = (await r2KeysRes.json()) as { keys: string[] };
        expect(keys.some((k) => k.startsWith("wal/r0/"))).toBe(true);
        expect(keys.some((k) => k.startsWith("ns/apac1/wal/r0/"))).toBe(true);

        // 旧世代の無接頭辞 DO ("r0") が呼ばれても退役保護で NotOwnerError を返し新世代を汚染しない。
        const legacyProbe = (await (await dinfWorker.fetch("http://dinf/probe-legacy-r0")).json()) as {
          ok: boolean;
          error?: { name: string; fields?: { retiredOrUninitialized?: boolean } };
        };
        expect(legacyProbe.ok).toBe(false);
        expect(legacyProbe.error?.name).toBe("NotOwnerError");
        expect(legacyProbe.error?.fields?.retiredOrUninitialized).toBe(true);
      } finally {
        await mf2.dispose();
      }
    } finally {
      rmSync(persistDir, { recursive: true, force: true });
    }
  });
});
