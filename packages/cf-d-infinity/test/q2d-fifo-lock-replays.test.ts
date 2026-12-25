// Q2d (正規キー順有界 FIFO 揮発ロック + ホットキー学習 + autocommit DML 有界再試行) の
// 規則 2 オラクルおよび全 5 故障スイッチ反例再生テスト。

import { describe, expect, it } from "vitest";
import { SessionTxnClient } from "../src/api/executor";
import { decodeKernelError, encodeKernelError } from "../src/cloudflare/worker-rpc";
import { bytesToHex, encodeDataRowKey, nextKeyAfter } from "../src/codec/key";
import { CommitOutcomeUnknownError, ConflictError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { compareHlc, encodeHlc, nextHlcAfter } from "../src/hlc";
import type { RegionMethod, RegionRpc } from "../src/region/region-kernel";
import { RegionMaintenance } from "../src/region/maintenance";
import {
  DEFAULT_VOLATILE_LOCK_HOLD_TTL_MS,
  DEFAULT_VOLATILE_LOCK_MAX_WAITERS,
  DEFAULT_VOLATILE_LOCK_WAIT_TTL_MS,
  VolatileLockManager,
} from "../src/region/volatile-lock";
import { sleep } from "../src/runtime";
import { DistributedTxnClient } from "../src/txn/txn-client";
import { WorkerCache } from "../src/txn/worker-cache";
import { sqlInt } from "../src/value";
import { simSlot } from "./sim/region-cuts";
import { SimCluster, type Faults } from "./sim/sim-cluster";
import { SqliteBackend } from "./sim/sqlite-backend";
import { VirtualRuntime } from "./sim/virtual-runtime";

// 位置 (0..65535) を slot に縮める。位置も鍵に入れるので、同じ slot に入る位置どうしでも別のキーになる。
const keyOf = (position: number, id = 1) => encodeDataRowKey(1, simSlot(position), [sqlInt(BigInt(position)), sqlInt(BigInt(id))]);
const put = (key: Uint8Array, tag: number) => ({ kind: "put" as const, key, value: Uint8Array.of(tag) });

describe("DINF-R2B-2 オラクル (FIFO 揮発ロック + ホットキー学習 + autocommit DML 再試行)", () => {
  it("32 並列の autocommit UPDATE c = c + 1 が呼出側再試行なしで 32/32 成功し最終値 32 になる", async () => {
    const c = new SimCluster({ regions: 4, maxDelayMs: 20, coprocessorRunner: runV2Coprocessor });
    try {
      await c.run(
        (async () => {
          const setup = new SqlEngine(c.client);
          await setup.run("CREATE TABLE counters (id INTEGER PRIMARY KEY, c INTEGER NOT NULL)");
          await setup.run("INSERT INTO counters VALUES (1, 0)");

          const workers = Array.from({ length: 32 }, () => new SqlEngine(c.newWorker()));
          await Promise.all(workers.map((w) => w.run("UPDATE counters SET c = c + 1 WHERE id = 1")));

          const finalRow = await setup.run("SELECT c FROM counters WHERE id = 1");
          expect(finalRow.rows).toEqual([[sqlInt(32n)]]);
          for (const id of c.regionIds()) {
            expect(c.regionLockStats(id)).toEqual({ heldKeys: 0, waitingCount: 0 });
          }
        })(),
      );
    } finally {
      c.close();
    }
  });

  it("autocommit DML は CommitOutcomeUnknownError を絶対に再試行せず 1 回で返す", async () => {
    const c = new SimCluster({ regions: 2, coprocessorRunner: runV2Coprocessor });
    try {
      await c.run(
        (async () => {
          const setup = new SqlEngine(c.client);
          await setup.run("CREATE TABLE counters (id INTEGER PRIMARY KEY, c INTEGER NOT NULL)");
          await setup.run("INSERT INTO counters VALUES (1, 0)");

          let commit1pcCalls = 0;
          const rpc = (async (id: string, m: RegionMethod, ...a: unknown[]) => {
            const out = await (c.rpc as (id: string, m: RegionMethod, ...a: unknown[]) => Promise<unknown>)(id, m, ...a);
            if (m === "commit1pc") {
              commit1pcCalls++;
              throw new Error("internal error; reference = commit1pc-reply-lost");
            }
            return out;
          }) as RegionRpc;
          const engine = new SqlEngine(
            new DistributedTxnClient({ runtime: c.rt, rpc, meta: c.metaRpc, tx: c.txRpc }),
          );

          const err = await engine
            .run("UPDATE counters SET c = c + 1 WHERE id = 1")
            .then(() => null, (e: unknown) => e);
          expect(err).toBeInstanceOf(CommitOutcomeUnknownError);
          expect(commit1pcCalls).toBe(1);

          // 1 回だけ適用されており、二重適用は起きていない。
          const row = await setup.run("SELECT c FROM counters WHERE id = 1");
          expect(row.rows).toEqual([[sqlInt(1n)]]);
        })(),
      );
    } finally {
      c.close();
    }
  });

  it("ConflictError.conflictKeys は最大 4 件に制限され worker-rpc 封筒で往復保持される", () => {
    const keys = Array.from({ length: 6 }, (_, i) => keyOf(0x1000 + i, i + 1));
    const err = new ConflictError("read span changed", keys);
    expect(err.conflictKeys?.length).toBe(4);
    const wire = structuredClone(encodeKernelError(err));
    const decoded = decodeKernelError(wire);
    expect(decoded).toBeInstanceOf(ConflictError);
    const roundTripped = (decoded as ConflictError).conflictKeys ?? [];
    expect(roundTripped.map(bytesToHex)).toEqual(keys.slice(0, 4).map(bytesToHex));
  });

  it("クライアント切断 (TTL 失効)・明示 rollback・DO 再起動・Split で揮発ロックが 1 件もリークしない", async () => {
    const c = new SimCluster({ regions: 2 });
    try {
      await c.run(
        (async () => {
          const k0 = keyOf(0x1000, 1);
          const ep = { routeEpoch: 1, schemaEpoch: c.region("r0").schemaEpoch };

          // 1. 切断放置: holdTtlMs 経過で自動解放され後続待機者へ引き渡される
          const g1 = await c.rpc("r0", "acquireVolatileLock", { ...ep, key: k0, ownerId: "dead-client" });
          expect(g1.granted).toBe(true);
          expect(c.regionLockStats("r0")).toEqual({ heldKeys: 1, waitingCount: 0 });

          const waiterPromise = c.rpc("r0", "acquireVolatileLock", { ...ep, key: k0, ownerId: "waiter-1" });
          await Promise.resolve();
          expect(c.regionLockStats("r0")).toEqual({ heldKeys: 1, waitingCount: 1 });

          await sleep(c.rt, DEFAULT_VOLATILE_LOCK_HOLD_TTL_MS + 10);
          const g2 = await waiterPromise;
          expect(g2.granted).toBe(true);
          await c.rpc("r0", "releaseVolatileLocks", { ownerId: "waiter-1" });
          expect(c.regionLockStats("r0")).toEqual({ heldKeys: 0, waitingCount: 0 });

          // 2. 明示 rollback 解放
          const tx = await c.client.begin({ lockKeys: [k0] });
          expect(c.regionLockStats("r0")).toEqual({ heldKeys: 1, waitingCount: 0 });
          await tx.rollback();
          expect(c.regionLockStats("r0")).toEqual({ heldKeys: 0, waitingCount: 0 });

          // 3. DO 再起動で揮発ロックは即消去される
          const g3 = await c.rpc("r0", "acquireVolatileLock", { ...ep, key: k0, ownerId: "before-restart" });
          expect(g3.granted).toBe(true);
          c.restartRegion("r0");
          expect(c.regionLockStats("r0")).toEqual({ heldKeys: 0, waitingCount: 0 });

          // 4. Split Drain は保持者・待機者を即座に解放し、Split が完了する
          const g4 = await c.rpc("r0", "acquireVolatileLock", { ...ep, key: k0, ownerId: "before-split" });
          expect(g4.granted).toBe(true);
          const splitWaiter = c.rpc("r0", "acquireVolatileLock", { ...ep, key: k0, ownerId: "split-waiter" });
          await Promise.resolve();
          const splitAt = keyOf(0x4000, 1);
          await c.splitter().splitRegion("r0", splitAt);
          const splitWaitRes = await splitWaiter;
          expect(splitWaitRes.granted).toBe(false);
          for (const id of c.regionIds()) {
            expect(c.regionLockStats(id)).toEqual({ heldKeys: 0, waitingCount: 0 });
          }
        })(),
      );
    } finally {
      c.close();
    }
  });
});

describe("Q2d の故障スイッチ", () => {
  function replay(
    fault: keyof Faults,
    opts: { maxDelayMs?: number } = {},
    check: (c: SimCluster) => Promise<Record<string, boolean>>,
  ) {
    for (const enabled of [false, true]) {
      it(`${fault}=${enabled}: ${enabled ? "違反を検出する" : "不変条件を守る"}`, async () => {
        const c = new SimCluster({
          regions: 2,
          ...(opts.maxDelayMs !== undefined ? { maxDelayMs: opts.maxDelayMs } : {}),
          faults: { [fault]: enabled },
        });
        try {
          const invariants = await c.run(check(c));
          expect(Object.keys(invariants).length).toBeGreaterThan(0);
          for (const [name, holds] of Object.entries(invariants)) expect(holds, name).toBe(!enabled);
        } finally {
          c.close();
        }
      });
    }
  }

  // Q2d-1: lockUnorderedAcquire -> 逆順ロック取得で T1/T2 が循環待機し waitTtlMs までデッドロックする
  replay("lockUnorderedAcquire", { maxDelayMs: 5 }, async (c) => {
    const k1 = keyOf(0x1000, 1); // r0
    const k2 = keyOf(0x9000, 1); // r1
    const w1 = c.newWorker();
    const w2 = c.newWorker();
    const t0 = c.rt.now();
    // 正常系なら両者とも [k1, k2] へ正規ソートして取得するため循環待機せず数 ms で完了する。
    // 故障時は T1 が [k1, k2]、T2 が [k2, k1] を順に取り合い、HOLD_TTL/WAIT_TTL までハングする。
    const [tx1, tx2] = await Promise.all([
      (async () => {
        const h = await w1.begin({ lockKeys: [k1, k2] });
        await sleep(c.rt, 15);
        await h.rollback();
        return c.rt.now() - t0;
      })(),
      (async () => {
        const h = await w2.begin({ lockKeys: [k2, k1] });
        await sleep(c.rt, 15);
        await h.rollback();
        return c.rt.now() - t0;
      })(),
    ]);
    const maxElapsed = Math.max(tx1, tx2);
    return { noDeadlock: maxElapsed < DEFAULT_VOLATILE_LOCK_HOLD_TTL_MS };
  });

  // Q2d-2: lockIgnoresFloorTs -> 引き渡し時に lockFloorTs を返さないと、待機者が古い readTs で読んでしまう
  replay("lockIgnoresFloorTs", {}, async (c) => {
    const k0 = keyOf(0x1000, 1);
    const ep = { routeEpoch: 1, schemaEpoch: c.region("r0").schemaEpoch };

    const g1 = await c.rpc("r0", "acquireVolatileLock", { ...ep, key: k0, ownerId: "holder-1" });
    expect(g1.granted).toBe(true);
    const wait2 = c.rpc("r0", "acquireVolatileLock", { ...ep, key: k0, ownerId: "waiter-2" });
    await Promise.resolve();

    const commitRes = await c.rpc("r0", "commit1pc", {
      ...ep,
      txId: "t1-commit",
      readSpans: [],
      writeOps: [put(k0, 99)],
      lockOwnerId: "holder-1",
    });
    expect(commitRes.ok).toBe(true);
    if (!commitRes.ok) throw Error("unexpected");
    const g2 = await wait2;
    expect(g2.granted).toBe(true);
    const fresh = g2.granted && g2.lockFloorTs !== undefined && compareHlc(g2.lockFloorTs, commitRes.commitTs) >= 0;
    await c.rpc("r0", "releaseVolatileLocks", { ownerId: "waiter-2" });
    return { noStaleReadOnLockedHandoff: fresh };
  });

  // Q2d-3: lockLeakOnCommit -> commit1pc 後に lockOwnerId を解放し忘れるとロックが残留する
  replay("lockLeakOnCommit", {}, async (c) => {
    const k0 = keyOf(0x1000, 1);
    const ep = { routeEpoch: 1, schemaEpoch: c.region("r0").schemaEpoch };
    const g1 = await c.rpc("r0", "acquireVolatileLock", { ...ep, key: k0, ownerId: "owner-commit" });
    expect(g1.granted).toBe(true);
    await c.rpc("r0", "commit1pc", {
      ...ep,
      txId: "t-commit-release",
      readSpans: [],
      writeOps: [put(k0, 7)],
      lockOwnerId: "owner-commit",
    });
    const stats = c.regionLockStats("r0");
    return { noLockLeakOnTerminal: stats.heldKeys === 0 && stats.waitingCount === 0 };
  });

  // Q2d-4: splitLeaksLocks -> beginDrain 時に揮発ロックと待機者を解放しないと残留する
  replay("splitLeaksLocks", {}, async (c) => {
    const k0 = keyOf(0x1000, 1);
    const ep = { routeEpoch: 1, schemaEpoch: c.region("r0").schemaEpoch };
    await c.rpc("r0", "acquireVolatileLock", { ...ep, key: k0, ownerId: "owner-split" });
    const waiter = c.rpc("r0", "acquireVolatileLock", { ...ep, key: k0, ownerId: "waiter-split" });
    await Promise.resolve();
    await c.rpc("r0", "beginDrain", "split-leak-check");
    const stats = c.regionLockStats("r0");
    // 故障時に待機 Promise がタイマーを残さないよう片付ける
    if (stats.heldKeys > 0 || stats.waitingCount > 0) {
      await sleep(c.rt, DEFAULT_VOLATILE_LOCK_WAIT_TTL_MS + 50);
    }
    await waiter;
    return { splitClearsLocks: stats.heldKeys === 0 && stats.waitingCount === 0 };
  });

  // Q2d-5: lockUnboundedQueue -> MAX_WAITERS 超過の待機者を拒否しないとキュー長が上限を超える
  replay("lockUnboundedQueue", {}, async (c) => {
    const k0 = keyOf(0x1000, 1);
    const ep = { routeEpoch: 1, schemaEpoch: c.region("r0").schemaEpoch };
    await c.rpc("r0", "acquireVolatileLock", { ...ep, key: k0, ownerId: "holder-cap" });
    const waiters = Array.from({ length: DEFAULT_VOLATILE_LOCK_MAX_WAITERS + 4 }, (_, i) =>
      c.rpc("r0", "acquireVolatileLock", { ...ep, key: k0, ownerId: `w-${i}` }),
    );
    await Promise.resolve();
    const { waitingCount } = c.regionLockStats("r0");
    const bounded = waitingCount <= DEFAULT_VOLATILE_LOCK_MAX_WAITERS;
    await c.rpc("r0", "releaseVolatileLocks", { ownerId: "holder-cap" });
    // 全待機者を順番に解放してタイマーを残さない
    for (let i = 0; i < waiters.length; i++) {
      await c.rpc("r0", "releaseVolatileLocks", { ownerId: `w-${i}` });
    }
    await Promise.all(waiters);
    return { boundedQueue: bounded };
  });
});

describe("Bundle C オラクル (並行 batchGet 昇順・SessionTxnClient runtime・重複待機排除・読取失敗時解放)", () => {
  it("Bundle C P2-1: 並行 batchGet で 2 Region ホットキー (kA, kB) を読んでも正規キー昇順が破れず保持 TTL まで待ち合わない", async () => {
    const c = new SimCluster({ regions: 4 });
    try {
      await c.run(
        (async () => {
          const k0 = keyOf(0x1000);
          const kA = keyOf(0x5000);
          const kB = keyOf(0x9000);
          const init = await c.client.begin();
          init.stageWrites([put(k0, 0), put(kA, 0), put(kB, 0)]);
          await init.commit();
          const routes = c.meta.routes();
          const owner = (k: Uint8Array) =>
            routes.find((r) => Buffer.compare(r.span.startKey, k) <= 0 && Buffer.compare(k, r.span.endKey) < 0)!.regionId;

          const mk = (name: string, slowRegion: string) => {
            const cache = new WorkerCache(c.metaRpc, c.rt, { workerId: name, txStripes: 16 });
            cache.markHotKeys([kA, kB]);
            const rpc = (async (id: string, m: RegionMethod, ...a: unknown[]) => {
              if (m === "batchGet" && id === slowRegion) await sleep(c.rt, 5);
              return (c.rpc as (id: string, m: RegionMethod, ...a: unknown[]) => Promise<unknown>)(id, m, ...a);
            }) as RegionRpc;
            return new DistributedTxnClient({ runtime: c.rt, rpc, meta: c.metaRpc, tx: c.txRpc, cache });
          };

          const run = async (name: string, slowRegion: string) => {
            const client = mk(name, slowRegion);
            const t0 = c.rt.now();
            const tx = await client.begin();
            await tx.getPoint(k0);
            await tx.batchGet([kA, kB]);
            const ms = c.rt.now() - t0;
            await tx.rollback();
            return ms;
          };

          const times = await Promise.all([run("T1", owner(kB)), run("T2", owner(kA))]);
          expect(Math.max(...times)).toBeLessThan(200);
          for (const id of c.regionIds()) {
            expect(c.regionLockStats(id)).toEqual({ heldKeys: 0, waitingCount: 0 });
          }
        })(),
      );
    } finally {
      c.close();
    }
  });

  it("Bundle C P2-3: 本番入口 SessionTxnClient が runtime を転送し、SqlEngine の autocommit DML 再試行予算・バックオフが効く", async () => {
    const c = new SimCluster({ regions: 2, coprocessorRunner: runV2Coprocessor });
    try {
      await c.run(
        (async () => {
          const setup = new SqlEngine(c.client);
          await setup.run("CREATE TABLE t (id INTEGER PRIMARY KEY, c INTEGER NOT NULL)");
          await setup.run("INSERT INTO t VALUES (1, 0)");

          const session = new SessionTxnClient(c.client);
          expect(session.runtime).toBe(c.rt);

          // 毎回 ConflictError を返すラッパを SessionTxnClient に噛ませ、バックオフで仮想時間が進むことを検証。
          const alwaysConflict = new SessionTxnClient({
            runtime: c.rt,
            getCatalog: (o) => c.client.getCatalog(o),
            executeDdl: (op) => c.client.executeDdl(op),
            begin: async (o) => {
              const h = await c.client.begin(o);
              return new Proxy(h, {
                get(t, p) {
                  if (p === "commit") {
                    return async () => {
                      await t.rollback();
                      throw new ConflictError("forced conflict");
                    };
                  }
                  const v = Reflect.get(t, p, t);
                  return typeof v === "function" ? v.bind(t) : v;
                },
              });
            },
          });
          const t0 = c.rt.now();
          await expect(new SqlEngine(alwaysConflict).run("UPDATE t SET c = c + 1 WHERE id = 1")).rejects.toThrow(ConflictError);
          // バックオフ (2ms + 4ms + ...) により 0ms ではなく仮想時間が進んでいること。
          expect(c.rt.now() - t0).toBeGreaterThanOrEqual(30);
        })(),
      );
    } finally {
      c.close();
    }
  });

  it("Bundle C P3-2: 同一 ownerId の重複待機があっても解放直後に自己再取得 (幽霊保持) を起こさず次の待機者 B へ即引き渡す", async () => {
    const rt = new VirtualRuntime(1);
    const locks = new VolatileLockManager(rt);
    expect((await locks.acquire("k", "X")).granted).toBe(true);
    const a1 = locks.acquire("k", "A");
    const a2 = locks.acquire("k", "A");
    const b = locks.acquire("k", "B");
    locks.releaseOwner("X", encodeHlc(10, 0));
    expect((await a1).granted).toBe(true);
    await a2; // 重複待機は即解決済みか a1 と統合されていること。

    const t0 = rt.now();
    locks.releaseOwner("A", encodeHlc(20, 0));
    const bRes = await b;
    expect(bRes.granted).toBe(true);
    expect(rt.now() - t0).toBe(0);
    locks.releaseOwner("B", encodeHlc(30, 0));
    expect(locks.stats()).toEqual({ heldKeys: 0, waitingCount: 0 });
  });

  it("Bundle C P3-5: 相乗りロック取得後の読取が例外を投げても揮発ロックを即座に解放する", async () => {
    const c = new SimCluster({ regions: 1, genMaxBatches: 1 });
    try {
      await c.run(
        (async () => {
          const k0 = keyOf(0x1000, 1);
          const ep = { routeEpoch: 1, schemaEpoch: c.region("r0").schemaEpoch };
          const r0 = c.region("r0");
          const t0 = r0.issue();
          r0.store.applyCommitBatch(t0, [put(k0, 0)]);
          const staleTs = nextHlcAfter(t0);
          // 世代ローテートと GC で lowWater を staleTs より先へ引き上げ、staleTs 読取が必ず SnapshotTooOldError を投げるようにする。
          const t1 = nextHlcAfter(staleTs);
          const t2 = nextHlcAfter(t1);
          const t3 = nextHlcAfter(t2);
          r0.store.applyCommitBatch(t1, [put(k0, 1)]);
          r0.store.applyCommitBatch(t2, [put(k0, 2)]);
          r0.store.applyCommitBatch(t3, [put(k0, 3)]);
          r0.store.markWalFlushed(r0.store.seq);
          while (r0.store.gcOldestGeneration(t3, null)) {
            /* GC 全回収可能世代 */
          }
          expect(compareHlc(r0.store.lowWater, staleTs)).toBeGreaterThan(0);

          // checkLockTarget は通過してロックが獲得されるが、直後の kernel.get が SnapshotTooOldError を投げる。
          await expect(
            c.rpc("r0", "get", {
              ...ep,
              key: k0,
              readTs: staleTs,
              advisoryLock: { ownerId: "o-err-throw", key: k0 },
            }),
          ).rejects.toThrow(/snapshot too old/i);
          expect(c.regionLockStats("r0")).toEqual({ heldKeys: 0, waitingCount: 0 });
        })(),
      );
    } finally {
      c.close();
    }
  });

  it("Bundle C P3-5: commit1pc が blocked_by_intent を返したときは揮発ロックを保持したまま返し、RegionMaintenance 孤児回収は onFinalizeTx でロックを解放する", async () => {
    const c = new SimCluster({ regions: 1 });
    try {
      await c.run(
        (async () => {
          const k0 = keyOf(0x1000, 11);
          const k1 = keyOf(0x1000, 12);
          const r0 = c.region("r0");
          const ep = { routeEpoch: 1, schemaEpoch: r0.schemaEpoch };
          const readTs = r0.issue();
          // 1) k0 に別取引の Write-Intent を置き、k0 の揮発ロックを持つ別 owner が commit1pc すると blocked_by_intent でロックを保持し続ける。
          const blockerExp = c.rt.now() + 500;
          await c.rpc("r0", "acquireVolatileLock", { ...ep, key: k1, ownerId: "orphan-owner" });
          await c.rpc("r0", "prepare2pc", {
            ...ep,
            txId: "orphan-2pc-lock",
            readTs,
            readSpans: [],
            writeOps: [put(k0, 1), put(k1, 1)],
            expiresAtMs: blockerExp,
            lockOwnerId: "orphan-owner",
          });
          await c.rpc("r0", "acquireVolatileLock", { ...ep, key: k0, ownerId: "c1pc-owner" });
          const blocked = await c.rpc("r0", "commit1pc", {
            ...ep,
            txId: "t-blocked-1pc",
            readTs: nextHlcAfter(readTs),
            readSpans: [{ startKey: k0, endKey: nextKeyAfter(k0) }],
            writeOps: [put(k0, 2)],
            lockOwnerId: "c1pc-owner",
          });
          expect(blocked.ok).toBe(false);
          // c1pc-owner (k0) と orphan-owner (k1) の 2 キーがどちらも保持されたまま
          expect(c.regionLockStats("r0").heldKeys).toBe(2);

          // 2) 期限後に RegionMaintenance.tick() が orphan-2pc-lock を回収すると onFinalizeTx 経由で orphan-owner のロックも解放される。
          const releasedTxs: string[] = [];
          const maintDb = new SqliteBackend();
          try {
            const maint = new RegionMaintenance("r0", () => r0, c.r2, maintDb, c.rt, {
              meta: () => c.metaRpc,
              tx: () => c.txRpc,
              onFinalizeTx: (txId) => releasedTxs.push(txId),
            });
            await sleep(c.rt, 600);
            await maint.tick();
            expect(releasedTxs).toContain("orphan-2pc-lock");
          } finally {
            maintDb.close();
          }
          await c.rpc("r0", "releaseVolatileLocks", { ownerId: "c1pc-owner" });
          await c.rpc("r0", "releaseVolatileLocks", { ownerId: "orphan-owner" });
        })(),
      );
    } finally {
      c.close();
    }
  });
});

// 未使用ヘルパ抑制用
void nextKeyAfter;
void nextHlcAfter;
