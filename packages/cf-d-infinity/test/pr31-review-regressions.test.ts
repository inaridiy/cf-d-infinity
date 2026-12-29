// PR #31 最終レビュー (Claude Fable 5.2, 306fac2) 指摘の規則 2 回帰テスト。
//
// - P1-1: WorkerCache は要求間で飛行中の Promise を共有せず、発行元要求の取消で isolate が止まらない。
// - P1-2: TxDO の冷起動・無通信退避は未期限の open 取引を中止せず、期限切れ時だけ中止する (Q9)。
// - P2-1: 確定点以降の輸送障害は CommitOutcomeUnknownError (COMMIT_OUTCOME_UNKNOWN) で返す。
// - P2-3: regionId は [A-Za-z0-9_-]+ に制限し、R2 GC も接頭辞長でキーを切る (Q6 gcNonInterference)。
// - P3-3: MetaHost / MetaKernel は既存 DB の再起動時に初期経路を解析し直さない。

import { describe, expect, it, vi } from "vitest";

vi.mock("cloudflare:workers", () => ({
  DurableObject: class {},
  WorkerEntrypoint: class {},
  RpcTarget: class {},
}));

import { errorCode, fromWireError, toWireError } from "../src/api/wire";
import { MetaHost, parseInitialRoutes } from "../src/cloudflare/meta-do";
import { KEYSPACE_END, KEYSPACE_START, type CatalogSnapshot, type RegionDescriptor } from "../src/contracts/phase1";
import { CommitOutcomeUnknownError, ConflictError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { MetaKernel, type MetaRpc } from "../src/meta/meta-kernel";
import { gcRegionR2Objects, sstKey, walKey } from "../src/r2/wal-sst";
import type { RegionMethod, RegionRpc } from "../src/region/region-kernel";
import { sleep } from "../src/runtime";
import { DistributedTxnClient } from "../src/txn/txn-client";
import type { TxRpc } from "../src/txn/txdo";
import { CATALOG_ASK_PATIENCE_MS, WorkerCache } from "../src/txn/worker-cache";
import { R2Memory } from "./sim/r2-memory";
import { SimCluster } from "./sim/sim-cluster";
import { SqliteBackend } from "./sim/sqlite-backend";
import { SeededRng, VirtualRuntime } from "./sim/virtual-runtime";

function catalog(schemaEpoch: number): CatalogSnapshot {
  return {
    schemaEpoch,
    tablesById: new Map(),
    tablesByFoldedName: new Map(),
  };
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function flush<T>(p: Promise<T>): Promise<"pending" | { ok: true; value: T } | { ok: false; error: unknown }> {
  return Promise.race([
    p.then(
      (value) => ({ ok: true as const, value }),
      (error) => ({ ok: false as const, error }),
    ),
    new Promise<"pending">((r) => setTimeout(() => r("pending"), 25)),
  ]);
}

describe("PR #31 Fable 5.2 指摘の回帰テスト", () => {
  it("P1-1: WorkerCache は決着しない飛行中 Promise (要求取消) に後続要求が巻き込まれず、追い越しで巻き戻らない", async () => {
    const rt = new VirtualRuntime(1, { startMs: 1_000 });
    let catCalls = 0;
    let routeCalls = 0;
    let rowidCalls = 0;
    const never = new Promise<never>(() => {});
    const delayedCat = deferred<CatalogSnapshot>();
    const delayedRowid = deferred<{ first: bigint; last: bigint }>();

    const r1: RegionDescriptor[] = [{ regionId: "r0", routeEpoch: 1, span: { startKey: KEYSPACE_START, endKey: KEYSPACE_END } }];
    const r2: RegionDescriptor[] = [
      { regionId: "r1", routeEpoch: 2, span: { startKey: KEYSPACE_START, endKey: new Uint8Array([0x80]) } },
      { regionId: "r2", routeEpoch: 2, span: { startKey: new Uint8Array([0x80]), endKey: KEYSPACE_END } },
    ];
    const delayedRoute = deferred<RegionDescriptor[]>();

    const meta = {
      getCatalog: () => {
        catCalls++;
        if (catCalls === 1) return never; // 取り消された要求 A
        if (catCalls === 2) return Promise.resolve(catalog(2));
        if (catCalls === 3) return delayedCat.promise; // 追い越される古い応答 (epoch 3)
        if (catCalls === 4) return Promise.resolve(catalog(4)); // 先に着く新しい応答 (epoch 4)
        return Promise.resolve(catalog(5));
      },
      expireCatalogLease: () => Promise.resolve(),
      routes: () => {
        routeCalls++;
        if (routeCalls === 1) return never; // 取り消された要求 A
        if (routeCalls === 2) return delayedRoute.promise; // 追い越される古い経路 (epoch 1)
        return Promise.resolve(r2); // 先に着く新しい経路 (epoch 2)
      },
      allocateRowidBlock: () => {
        rowidCalls++;
        if (rowidCalls === 1) return never; // 取り消された要求 A
        if (rowidCalls === 2) return delayedRowid.promise; // 追い越される古いブロック [1, 1024]
        return Promise.resolve({ first: 1025n, last: 2048n });
      },
      bumpRowidCounter: () => Promise.resolve(),
    } as unknown as MetaRpc;

    const cache = new WorkerCache(meta, rt, { workerId: "w1", catalogLeaseMs: 2_000 });

    // 1. 要求 A が永久に決着しなくても、要求 B は catalog / routes / rowid すべて成功する。カタログは、A の返事を待つのを
    //    やめるまでの短い時間の後に、B が自分で尋ねる (Q4b)。経路と rowid はすぐに自分で尋ねる。
    void cache.catalog.get();
    const afterCancel = cache.catalog.get();
    await rt.advanceBy(CATALOG_ASK_PATIENCE_MS);
    expect(await flush(afterCancel)).toMatchObject({ ok: true, value: { schemaEpoch: 2 } });

    void cache.routes.get();
    const routePending = cache.routes.get();
    expect(await flush(cache.routes.get())).toMatchObject({ ok: true, value: r2 });
    // 遅れて届いた古い経路 (r1) は新しい経路 (r2) を上書きしない。
    delayedRoute.resolve(r1);
    expect(await routePending).toEqual(r2);
    expect(await cache.routes.get()).toEqual(r2);

    void cache.rowids.take(1);
    const rowidPending = cache.rowids.take(1);
    expect(await flush(cache.rowids.take(1))).toEqual({ ok: true, value: 1025n });
    // 遅れて届いた古いブロック [1, 1024] で新しいブロック [1026, 2048] を巻き戻さない。
    delayedRowid.resolve({ first: 1n, last: 1024n });
    await rowidPending;
    expect(await cache.rowids.take(1)).toBeGreaterThanOrEqual(1026n);

    // 2. 追い越し: epoch 3 の応答が epoch 4 の後に届いても cache は epoch 4 のまま維持される。
    const pOld = cache.catalog.reload(); // call 3 (delayed)
    const pNew = cache.catalog.reload(); // call 4 (epoch 4)。call 3 の返事を待つのをやめてから尋ねる
    await rt.advanceBy(CATALOG_ASK_PATIENCE_MS);
    expect((await pNew).schemaEpoch).toBe(4);
    delayedCat.resolve(catalog(3));
    expect((await pOld).schemaEpoch).toBe(4);
    expect(cache.catalog.heldEpoch()).toBe(4);

    // 3. expire() 後に決着した古い reload() はキャッシュを再汚染しない。
    const preExpire = deferred<CatalogSnapshot>();
    let afterExpireCalls = 0;
    const meta2 = {
      ...meta,
      getCatalog: () => {
        afterExpireCalls++;
        return afterExpireCalls === 1 ? preExpire.promise : Promise.resolve(catalog(6));
      },
    } as unknown as MetaRpc;
    const cache2 = new WorkerCache(meta2, rt, { workerId: "w2", catalogLeaseMs: 2_000 });
    const inflight = cache2.catalog.reload();
    await cache2.catalog.expire();
    preExpire.resolve(catalog(5));
    await inflight;
    expect(cache2.catalog.heldEpoch()).toBeUndefined();
  });

  it("P1-2: 取引内 DDL は無通信での TxDO 退避 (再起動) を跨いでも期限延長・確定でき、期限切れ時だけ中止される", async () => {
    const c = new SimCluster({ regions: 2, coprocessorRunner: runV2Coprocessor });
    try {
      const engine = new SqlEngine(c.client);
      await c.run(engine.run("BEGIN"));
      await c.run(engine.run("CREATE TABLE m (id INTEGER PRIMARY KEY, v TEXT)"));
      const txId = c.meta.pendingDdlTxId();
      expect(txId).not.toBeNull();

      // 10 秒無通信で TxDO が退避 (冷起動) しても、未期限 (TTL 30 秒) の取引は生き残る。
      await c.rt.advanceBy(10_000);
      await c.run(c.evictTx(c.txStripeOf(txId!)));
      expect(c.tx.inquireOrAbortExpired(txId!, c.rt.now())).toEqual({ state: "open" });

      // 合計 16 秒経過後に文を送ると keepAlive で期限延長され、そのまま COMMIT できる。
      await c.rt.advanceBy(6_000);
      await c.run(engine.run("INSERT INTO m VALUES (1, 'ok')"));
      await c.rt.advanceBy(10_000);
      await c.run(c.evictTx(c.txStripeOf(txId!)));
      await c.run(engine.run("COMMIT"));
      expect(c.meta.pendingDdlTxId()).toBeNull();
      const res = await c.run(engine.run("SELECT v FROM m WHERE id = 1"));
      expect(res.rows).toEqual([[{ tag: "text", value: "ok" }]]);

      // 持ち主が延長せずに消えた場合は、退避後であっても期限到来で中止・解放される。
      const dead = new SqlEngine(c.newWorker());
      await c.run(dead.run("BEGIN"));
      await c.run(dead.run("CREATE TABLE abandoned (id INTEGER PRIMARY KEY)"));
      const deadId = c.meta.pendingDdlTxId()!;
      await c.rt.advanceBy(10_000);
      await c.run(c.evictTx(c.txStripeOf(deadId)));
      expect(c.tx.inquireOrAbortExpired(deadId, c.rt.now())).toEqual({ state: "open" });
      await c.run(sleep(c.rt, 25_000));
      await c.rt.drain();
      expect(c.meta.pendingDdlTxId()).toBeNull();
      expect(c.tx.inquireOrAbortExpired(deadId, c.rt.now()).state).toBe("aborted");
    } finally {
      c.close();
    }
  });

  it("P2-1: 確定点以降の輸送障害は CommitOutcomeUnknownError (COMMIT_OUTCOME_UNKNOWN) になり、確定前障害は区別される", async () => {
    const c = new SimCluster({ regions: 4, coprocessorRunner: runV2Coprocessor });
    try {
      const setup = new SqlEngine(c.client);
      await c.run(setup.run("CREATE TABLE a (id INTEGER PRIMARY KEY, n INTEGER)"));
      await c.run(setup.run("INSERT INTO a VALUES " + Array.from({ length: 16 }, (_, i) => `(${i + 1}, 0)`).join(", ")));

      const makeClient = (hooks: { tx?: Partial<Record<keyof TxRpc, () => void>>; rpc?: (m: RegionMethod) => void }) => {
        const tx = {
          register: async (...a: Parameters<TxRpc["register"]>) => (hooks.tx?.register?.(), c.txRpc.register(...a)),
          decideCommit: async (...a: Parameters<TxRpc["decideCommit"]>) => (hooks.tx?.decideCommit?.(), c.txRpc.decideCommit(...a)),
          decideAbort: async (...a: Parameters<TxRpc["decideAbort"]>) => (hooks.tx?.decideAbort?.(), c.txRpc.decideAbort(...a)),
          inquireOrAbortExpired: async (...a: Parameters<TxRpc["inquireOrAbortExpired"]>) =>
            (hooks.tx?.inquireOrAbortExpired?.(), c.txRpc.inquireOrAbortExpired(...a)),
          forget: async (...a: Parameters<TxRpc["forget"]>) => (hooks.tx?.forget?.(), c.txRpc.forget(...a)),
          driveFinalize: async (...a: Parameters<TxRpc["driveFinalize"]>) =>
            (hooks.tx?.driveFinalize?.(), c.txRpc.driveFinalize(...a)),
          commitAndFinalize: async (...a: Parameters<TxRpc["commitAndFinalize"]>) => {
            const out = await c.txRpc.commitAndFinalize(...a);
            hooks.tx?.commitAndFinalize?.();
            return out;
          },
        };
        const rpc = (async (id: string, m: RegionMethod, ...a: unknown[]) => {
          hooks.rpc?.(m);
          return (c.rpc as (id: string, m: RegionMethod, ...a: unknown[]) => Promise<unknown>)(id, m, ...a);
        }) as RegionRpc;
        return new SqlEngine(new DistributedTxnClient({ runtime: c.rt, rpc, meta: c.metaRpc, tx }));
      };

      // 1. 3-RTT 2PC: commitAndFinalize 輸送障害 -> COMMIT_OUTCOME_UNKNOWN
      let failFastCommit = true;
      const e1 = makeClient({
        tx: {
          commitAndFinalize: () => {
            if (failFastCommit) {
              failFastCommit = false;
              throw new Error("internal error; reference = commit-and-finalize-lost");
            }
          },
        },
      });
      const err1 = await c.run(e1.run("UPDATE a SET n = n + 1")).then(() => null, (e: unknown) => e);
      expect(err1).toBeInstanceOf(CommitOutcomeUnknownError);
      expect(err1).toMatchObject({ name: "CommitOutcomeUnknownError", code: "COMMIT_OUTCOME_UNKNOWN" });
      expect(errorCode(err1)).toBe("COMMIT_OUTCOME_UNKNOWN");
      expect(fromWireError(toWireError(err1))).toMatchObject({ name: "CommitOutcomeUnknownError", code: "COMMIT_OUTCOME_UNKNOWN" });
      await c.run(c.restartTx());

      // 2. DDL 2PC (明示 settle): decideCommit + driveFinalize 後の forget 輸送障害 -> 既に確定・適用済みなので成功を返す
      let failForget = true;
      const e2 = makeClient({
        tx: {
          forget: () => {
            if (failForget) {
              failForget = false;
              throw new Error("internal error; reference = forget-lost");
            }
          },
        },
      });
      await expect(c.run(e2.run("CREATE TABLE b_forget (id INTEGER PRIMARY KEY)"))).resolves.toBeDefined();

      // 3. DDL 2PC (明示 settle): decideCommit 輸送障害 + abandon も失敗 -> COMMIT_OUTCOME_UNKNOWN
      const e3 = makeClient({
        tx: {
          decideCommit: () => {
            throw new Error("internal error; reference = decide-lost");
          },
          decideAbort: () => {
            throw new Error("internal error; reference = abort-lost");
          },
        },
      });
      const err3 = await c.run(e3.run("CREATE TABLE b_decide (id INTEGER PRIMARY KEY)")).then(() => null, (e: unknown) => e);
      expect(err3).toMatchObject({ name: "CommitOutcomeUnknownError", code: "COMMIT_OUTCOME_UNKNOWN" });
      await c.rt.drain();

      // 4. 1PC: commit1pc 輸送障害 -> COMMIT_OUTCOME_UNKNOWN
      const e4 = makeClient({
        rpc: (m) => {
          if (m === "commit1pc") throw new Error("internal error; reference = 1pc-lost");
        },
      });
      const err4 = await c.run(e4.run("UPDATE a SET n = n + 1 WHERE id = 1")).then(() => null, (e: unknown) => e);
      expect(err4).toMatchObject({ name: "CommitOutcomeUnknownError", code: "COMMIT_OUTCOME_UNKNOWN" });

      // 5. 確定前 (prepare2pc 失敗) は COMMIT_OUTCOME_UNKNOWN にしない
      const e5 = makeClient({
        rpc: (m) => {
          if (m === "prepare2pc") throw new Error("prepare transport failed");
        },
      });
      const err5 = await c.run(e5.run("UPDATE a SET n = n + 1")).then(() => null, (e: unknown) => e);
      expect(errorCode(err5)).toBe("SQLITE_ERROR");

      // 6. 1PC の確定的な ConflictError は ConflictError (SQLITE_BUSY) のまま
      const e6 = makeClient({
        rpc: (m) => {
          if (m === "commit1pc") throw new ConflictError("write conflict");
        },
      });
      const err6 = await c.run(e6.run("UPDATE a SET n = n + 1 WHERE id = 1")).then(() => null, (e: unknown) => e);
      expect(err6).toBeInstanceOf(ConflictError);
    } finally {
      c.close();
    }
  });

  it("P2-3: regionId は [A-Za-z0-9_-]+ に限り、R2 GC は '/' を含むキーでも使用中 .sst を消さない", async () => {
    for (const bad of ["eu/1", "r 0", "..", "r0.1", "r0:a", "r0\\1"]) {
      expect(() => parseInitialRoutes(JSON.stringify([{ regionId: bad, start: "00", end: "ff" }])), bad).toThrow(RangeError);
      expect(
        () =>
          new MetaKernel(
            new SqliteBackend(),
            [{ regionId: bad, routeEpoch: 1, span: { startKey: KEYSPACE_START, endKey: KEYSPACE_END } }],
            { clock: new VirtualRuntime(1) },
          ),
        bad,
      ).toThrow(/regionId|invalid routes/i);
    }
    expect(parseInitialRoutes('[{"regionId":"eu-west_1","start":"00","end":"ff"}]')?.[0]?.regionId).toBe("eu-west_1");

    // 防御の二重化: gcRegionR2Objects 自体も接頭辞長で切るため、'/' を含む regionId でも使用中 .sst とページを守る。
    const r2 = new R2Memory({ rng: new SeededRng(1) });
    const liveManifest = sstKey("eu/1", 5);
    const deadManifest = sstKey("eu/1", 2);
    const livePage = "sst-pages/eu/1/00000000000000000005/snap-live/00000000000000000000";
    const deadPage = "sst-pages/eu/1/00000000000000000002/snap-dead/00000000000000000000";
    const liveWal = walKey("eu/1", 6, 7);
    const deadWal = walKey("eu/1", 1, 2);
    for (const k of [liveManifest, deadManifest, livePage, deadPage, liveWal, deadWal]) {
      await r2.put(k, new Uint8Array([1]));
    }
    const res = await gcRegionR2Objects(r2, "eu/1", async () => ({
      ssts: [{ snapshotId: "snap-live", seq: 5 }],
      minKeepWalSeq: 5,
      seq: 7,
    }));
    expect(res.deleted).toBe(3);
    expect([...r2.objects.keys()].sort()).toEqual([liveManifest, livePage, liveWal].sort());

    // 親接頭辞 "eu" の GC が "eu/1" のオブジェクトを消さないこと。
    const parentRes = await gcRegionR2Objects(r2, "eu", async () => ({ ssts: [], minKeepWalSeq: 99, seq: 99 }));
    expect(parentRes.deleted).toBe(0);
    expect([...r2.objects.keys()].sort()).toEqual([liveManifest, livePage, liveWal].sort());
  });

  it("P3-3: 初期化済みの MetaHost / MetaKernel は再起動時に initialRoutes 供給関数を呼ばない", () => {
    const db = new SqliteBackend();
    const rt = new VirtualRuntime(1);
    const scheduler = { get: async () => null, set: async () => {}, clear: async () => {} };
    const first = new MetaHost({
      db,
      scheduler,
      runtime: rt,
      rpc: {} as never,
      tx: {} as never,
      r2: {} as never,
      provision: async () => {},
      initialRoutes: () => parseInitialRoutes('[{"regionId":"r0","start":"00","end":"ff"}]'),
    });
    expect(first.kernel.routes().map((r) => r.regionId)).toEqual(["r0"]);

    let called = 0;
    const second = new MetaHost({
      db,
      scheduler,
      runtime: rt,
      rpc: {} as never,
      tx: {} as never,
      r2: {} as never,
      provision: async () => {},
      initialRoutes: () => {
        called++;
        return parseInitialRoutes("{broken-json");
      },
    });
    expect(called).toBe(0);
    expect(second.kernel.routes().map((r) => r.regionId)).toEqual(["r0"]);
  });
});
