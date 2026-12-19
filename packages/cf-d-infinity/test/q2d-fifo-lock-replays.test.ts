// Q2d (正規キー順有界 FIFO 揮発ロック + ホットキー学習 + autocommit DML 有界再試行) の
// 規則 2 オラクルおよび全 5 故障スイッチ反例再生テスト。

import { describe, expect, it } from "vitest";
import { decodeKernelError, encodeKernelError } from "../src/cloudflare/worker-rpc";
import { bytesToHex, encodeDataRowKey, nextKeyAfter } from "../src/codec/key";
import { CommitOutcomeUnknownError, ConflictError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { compareHlc, nextHlcAfter } from "../src/hlc";
import type { RegionMethod, RegionRpc } from "../src/region/region-kernel";
import {
  DEFAULT_VOLATILE_LOCK_HOLD_TTL_MS,
  DEFAULT_VOLATILE_LOCK_MAX_WAITERS,
  DEFAULT_VOLATILE_LOCK_WAIT_TTL_MS,
} from "../src/region/volatile-lock";
import { sleep } from "../src/runtime";
import { DistributedTxnClient } from "../src/txn/txn-client";
import { sqlInt } from "../src/value";
import { SimCluster, type Faults } from "./sim/sim-cluster";

const keyOf = (slot16: number, id = 1) => encodeDataRowKey(1, slot16, [sqlInt(BigInt(id))]);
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

// 未使用ヘルパ抑制用
void nextKeyAfter;
void nextHlcAfter;
