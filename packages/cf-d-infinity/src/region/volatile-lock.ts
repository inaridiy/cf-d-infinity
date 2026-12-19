// Region DO メモリ内の有界 FIFO 揮発ロックマネージャと統一 Region RPC ディスパッチャ (Q2d, DINF-R2B-2)。
//
// 設計:
// - 揮発ロックは SQLite に書かず DO メモリ内だけで管理する (性能・活性のための助言機構)。
//   DO 再起動・無通信退避・TTL 失効・キュー溢れ・Split 解放がいつ起きても、MVCC + HLC + OCC 検証が I2 直列化を守る。
// - 全てのタイマーと現在時刻は注入された Runtime (runtime.now / after / cancel) だけを使い、決定性を保つ。
// - RegionHost (本番 DO) と SimCluster (シミュレータ) の双方が単一の executeRegionRpc を呼ぶことで、
//   ロック取得・ピギーバック読取・確定時解放・Split Drain 解放の挙動を 1 層で完結させる (規則 1)。

import { bytesToHex } from "../codec/key";
import { compareHlc, type HlcBytes } from "../hlc";
import type { Runtime } from "../runtime";
import { point, type RegionKernel, type RegionMethod } from "./region-kernel";

/** 揮発ロック保持 TTL の既定値 (ms)。クライアント切断でもこの時間で必ず自動解放される。 */
export const DEFAULT_VOLATILE_LOCK_HOLD_TTL_MS = 1_500;
/** 待機キューでの最大待ち時間 (ms)。HOLD_TTL より厳密に大きくし、切断保持者の失効直後に引き継ぎを受けられるようにする。 */
export const DEFAULT_VOLATILE_LOCK_WAIT_TTL_MS = 2_000;
/** 単一キーあたりの最大待機者数。超過分は即 queue_full を返し楽観経路へ逃がす。 */
export const DEFAULT_VOLATILE_LOCK_MAX_WAITERS = 32;
/** 1 Region あたりの揮発ロック追跡キー数上限。 */
export const DEFAULT_VOLATILE_LOCK_MAX_KEYS = 1_024;

export interface VolatileLockFaults {
  /** Q2d: ロック引き渡し時に lockFloorTs を返さない。 */
  lockIgnoresFloorTs?: boolean;
  /** Q2d: commit1pc / commitSingleWriter / finalize2pc 後に揮発ロックを解放しない。 */
  lockLeakOnCommit?: boolean;
  /** Q2d: beginDrain / freeze / retireDeleteAll 時に揮発ロックを解放しない。 */
  splitLeaksLocks?: boolean;
  /** Q2d: 待機列長の上限 MAX_WAITERS を無視する。 */
  lockUnboundedQueue?: boolean;
}

export interface AcquireVolatileLockRequest {
  readonly routeEpoch: number;
  readonly schemaEpoch: number;
  readonly key: Uint8Array;
  readonly ownerId: string;
  readonly holdTtlMs?: number;
  readonly waitTtlMs?: number;
}

export type LockAcquireResult =
  | { readonly granted: true; readonly lockFloorTs?: HlcBytes }
  | { readonly granted: false; readonly reason: "timeout" | "queue_full" | "split" | "closed" };

export interface ReleaseVolatileLocksRequest {
  readonly ownerId: string;
}

/** get / batchGet に相乗りさせるホットキー揮発ロック要求 (追加 RPC 0 回)。 */
export interface AdvisoryLockHint {
  readonly ownerId: string;
  readonly key: Uint8Array;
  readonly holdTtlMs?: number;
  readonly waitTtlMs?: number;
}

interface Holder {
  readonly ownerId: string;
  expiresAtMs: number;
  timer: unknown;
}

interface Waiter {
  readonly ownerId: string;
  holdTtlMs: number;
  timer: unknown;
  readonly resolvers: ((res: LockAcquireResult) => void)[];
}

function resolveWaiter(w: Waiter, res: LockAcquireResult) {
  for (const resolve of w.resolvers) resolve(res);
}

interface KeyEntry {
  holder: Holder | null;
  waiters: Waiter[];
  lastReleaseTs?: HlcBytes;
}

function laterHlc(a: HlcBytes | undefined, b: HlcBytes | undefined): HlcBytes | undefined {
  if (!a) return b;
  if (!b) return a;
  return compareHlc(a, b) >= 0 ? a : b;
}

export class VolatileLockManager {
  private readonly entries = new Map<string, KeyEntry>();
  private readonly ownerKeys = new Map<string, Set<string>>();
  private readonly txToOwner = new Map<string, string>();
  private readonly maxWaiters: number;
  private readonly maxKeys: number;

  constructor(
    private readonly runtime: Runtime,
    readonly faults: VolatileLockFaults = {},
    opts: { maxWaiters?: number; maxKeys?: number } = {},
  ) {
    this.maxWaiters = opts.maxWaiters ?? DEFAULT_VOLATILE_LOCK_MAX_WAITERS;
    this.maxKeys = opts.maxKeys ?? DEFAULT_VOLATILE_LOCK_MAX_KEYS;
  }

  private addOwnerKey(ownerId: string, keyHex: string) {
    let set = this.ownerKeys.get(ownerId);
    if (!set) {
      set = new Set();
      this.ownerKeys.set(ownerId, set);
    }
    set.add(keyHex);
  }

  private removeOwnerKey(ownerId: string, keyHex: string) {
    const set = this.ownerKeys.get(ownerId);
    if (!set) return;
    set.delete(keyHex);
    if (set.size === 0) this.ownerKeys.delete(ownerId);
  }

  private armHoldTimer(keyHex: string, ownerId: string, holdTtlMs: number): unknown {
    return this.runtime.after(holdTtlMs, () => {
      this.expireHolder(keyHex, ownerId);
    });
  }

  private grantTo(keyHex: string, entry: KeyEntry, ownerId: string, holdTtlMs: number): LockAcquireResult {
    const expiresAtMs = this.runtime.now() + holdTtlMs;
    const timer = this.armHoldTimer(keyHex, ownerId, holdTtlMs);
    entry.holder = { ownerId, expiresAtMs, timer };
    this.addOwnerKey(ownerId, keyHex);
    const floor = this.faults.lockIgnoresFloorTs ? undefined : entry.lastReleaseTs;
    return floor ? { granted: true, lockFloorTs: floor } : { granted: true };
  }

  private handoffOrDelete(keyHex: string, entry: KeyEntry) {
    while (entry.waiters.length > 0) {
      const next = entry.waiters.shift()!;
      this.runtime.cancel(next.timer);
      const res = this.grantTo(keyHex, entry, next.ownerId, next.holdTtlMs);
      resolveWaiter(next, res);
      return;
    }
    entry.holder = null;
    this.entries.delete(keyHex);
  }

  private unbindOwnerTx(ownerId: string) {
    if (this.txToOwner.size === 0) return;
    for (const [txId, owner] of this.txToOwner) {
      if (owner === ownerId) this.txToOwner.delete(txId);
    }
  }

  private expireHolder(keyHex: string, expectedOwner: string) {
    const entry = this.entries.get(keyHex);
    if (!entry || entry.holder?.ownerId !== expectedOwner) return;
    this.runtime.cancel(entry.holder.timer);
    this.removeOwnerKey(expectedOwner, keyHex);
    if (!this.ownerKeys.has(expectedOwner)) this.unbindOwnerTx(expectedOwner);
    entry.holder = null;
    this.handoffOrDelete(keyHex, entry);
  }

  private expireIfNeeded(keyHex: string, entry: KeyEntry) {
    if (entry.holder && this.runtime.now() >= entry.holder.expiresAtMs) {
      this.expireHolder(keyHex, entry.holder.ownerId);
    }
  }

  /** キーの揮発ロックを FIFO 順で取得する。同一 ownerId の再取得は冪等に TTL を延長する。 */
  acquire(
    keyHex: string,
    ownerId: string,
    opts: { holdTtlMs?: number; waitTtlMs?: number } = {},
  ): Promise<LockAcquireResult> {
    const holdTtlMs = Math.max(1, opts.holdTtlMs ?? DEFAULT_VOLATILE_LOCK_HOLD_TTL_MS);
    const waitTtlMs = Math.max(1, opts.waitTtlMs ?? DEFAULT_VOLATILE_LOCK_WAIT_TTL_MS);
    let entry = this.entries.get(keyHex);
    if (entry) this.expireIfNeeded(keyHex, entry);
    entry = this.entries.get(keyHex);
    if (!entry) {
      if (this.entries.size >= this.maxKeys) {
        return Promise.resolve({ granted: false, reason: "queue_full" });
      }
      entry = { holder: null, waiters: [] };
      this.entries.set(keyHex, entry);
    }
    if (!entry.holder) {
      return Promise.resolve(this.grantTo(keyHex, entry, ownerId, holdTtlMs));
    }
    if (entry.holder.ownerId === ownerId) {
      this.runtime.cancel(entry.holder.timer);
      entry.holder.expiresAtMs = this.runtime.now() + holdTtlMs;
      entry.holder.timer = this.armHoldTimer(keyHex, ownerId, holdTtlMs);
      const floor = this.faults.lockIgnoresFloorTs ? undefined : entry.lastReleaseTs;
      return Promise.resolve(floor ? { granted: true, lockFloorTs: floor } : { granted: true });
    }
    // 同一 ownerId の重複待機は既存エントリへ統合し、解放後の自己再取得 (幽霊保持) を防ぐ (Q2d)。
    const existingWaiter = entry.waiters.find((w) => w.ownerId === ownerId);
    if (existingWaiter) {
      existingWaiter.holdTtlMs = Math.max(existingWaiter.holdTtlMs, holdTtlMs);
      return new Promise<LockAcquireResult>((resolve) => {
        existingWaiter.resolvers.push(resolve);
      });
    }
    if (!this.faults.lockUnboundedQueue && entry.waiters.length >= this.maxWaiters) {
      return Promise.resolve({ granted: false, reason: "queue_full" });
    }
    const targetEntry = entry;
    return new Promise<LockAcquireResult>((resolve) => {
      const waiter: Waiter = {
        ownerId,
        holdTtlMs,
        timer: undefined,
        resolvers: [resolve],
      };
      waiter.timer = this.runtime.after(waitTtlMs, () => {
        const idx = targetEntry.waiters.indexOf(waiter);
        if (idx >= 0) targetEntry.waiters.splice(idx, 1);
        if (!targetEntry.holder && targetEntry.waiters.length === 0) {
          this.entries.delete(keyHex);
        }
        resolveWaiter(waiter, { granted: false, reason: "timeout" });
      });
      targetEntry.waiters.push(waiter);
    });
  }

  /** Multi-Writer 2PC の prepare2pc 時に lockOwnerId と txId を紐づけ、finalize2pc 時に自動解放する。 */
  bindTx(ownerId: string, txId: string) {
    if (this.ownerKeys.has(ownerId)) {
      this.txToOwner.set(txId, ownerId);
    }
  }

  /** finalize2pc 時に紐づく lockOwnerId の全ロックを解放する。 */
  releaseByTx(txId: string, commitTs?: HlcBytes): number {
    const ownerId = this.txToOwner.get(txId);
    if (!ownerId) return 0;
    this.txToOwner.delete(txId);
    return this.releaseOwner(ownerId, commitTs);
  }

  /** ownerId が保持している全ロックと待機エントリを即座に解放し、次の FIFO 待機者へ commitTs を引き渡す。 */
  releaseOwner(ownerId: string, commitTs?: HlcBytes): number {
    // 先に ownerId 自身の待機エントリを掃除し、直後の handoffOrDelete で自己再取得される余地を断つ (Q2d)。
    for (const [keyHex, entry] of [...this.entries.entries()]) {
      for (let i = entry.waiters.length - 1; i >= 0; i--) {
        const w = entry.waiters[i]!;
        if (w.ownerId !== ownerId) continue;
        entry.waiters.splice(i, 1);
        this.runtime.cancel(w.timer);
        resolveWaiter(w, { granted: false, reason: "closed" });
      }
      if (!entry.holder && entry.waiters.length === 0) {
        this.entries.delete(keyHex);
      }
    }
    let released = 0;
    const held = this.ownerKeys.get(ownerId);
    if (held) {
      const keys = [...held];
      this.ownerKeys.delete(ownerId);
      for (const keyHex of keys) {
        const entry = this.entries.get(keyHex);
        if (!entry || entry.holder?.ownerId !== ownerId) continue;
        this.runtime.cancel(entry.holder.timer);
        entry.holder = null;
        if (commitTs) entry.lastReleaseTs = laterHlc(entry.lastReleaseTs, commitTs);
        this.handoffOrDelete(keyHex, entry);
        released++;
      }
    }
    this.unbindOwnerTx(ownerId);
    return released;
  }

  /** Split Drain・Freeze・退役・終了時に全ロックと全待機者を即座に解放する。 */
  clearAll(reason: "split" | "closed"): void {
    for (const entry of this.entries.values()) {
      if (entry.holder) this.runtime.cancel(entry.holder.timer);
      for (const w of entry.waiters) {
        this.runtime.cancel(w.timer);
        resolveWaiter(w, { granted: false, reason });
      }
    }
    this.entries.clear();
    this.ownerKeys.clear();
    this.txToOwner.clear();
  }

  /** 観測用: 現在保持中のキー数と待機者総数。 */
  stats(): { readonly heldKeys: number; readonly waitingCount: number } {
    for (const [keyHex, entry] of [...this.entries.entries()]) {
      this.expireIfNeeded(keyHex, entry);
    }
    let heldKeys = 0;
    let waitingCount = 0;
    for (const entry of this.entries.values()) {
      if (entry.holder) heldKeys++;
      waitingCount += entry.waiters.length;
    }
    return { heldKeys, waitingCount };
  }
}

/**
 * RegionHost (本番 DO) と SimCluster (シミュレータ) 共通の Region RPC 実行入口。
 * 同期の RegionKernel を包んで、揮発ロックの非同期 FIFO 待機・引き渡し・確定/Split 時解放を一元化する。
 */
export async function executeRegionRpc(
  getKernel: () => RegionKernel,
  locks: VolatileLockManager,
  method: RegionMethod,
  args: unknown[],
): Promise<unknown> {
  if (method === "acquireVolatileLock") {
    const req = args[0] as AcquireVolatileLockRequest;
    getKernel().checkLockTarget(req);
    const res = await locks.acquire(bytesToHex(req.key), req.ownerId, req);
    if (!res.granted) return res;
    const kernel = getKernel();
    if (kernel.lifecycle !== "active") {
      locks.releaseOwner(req.ownerId);
      return { granted: false, reason: "split" } satisfies LockAcquireResult;
    }
    if (locks.faults.lockIgnoresFloorTs) return { granted: true } satisfies LockAcquireResult;
    return {
      granted: true,
      lockFloorTs: res.lockFloorTs ?? kernel.current(),
    } satisfies LockAcquireResult;
  }

  if (method === "releaseVolatileLocks") {
    const req = args[0] as ReleaseVolatileLocksRequest;
    const kernel = getKernel();
    const ts = kernel.lifecycle === "retired" ? undefined : kernel.current();
    locks.releaseOwner(req.ownerId, ts);
    return undefined;
  }

  if (method === "get" || method === "batchGet") {
    const req = args[0] as {
      routeEpoch: number;
      schemaEpoch: number;
      readTs?: HlcBytes;
      minReadTs?: HlcBytes;
      key?: Uint8Array;
      keys?: readonly Uint8Array[];
      advisoryLock?: AdvisoryLockHint;
    };
    const hint = req.advisoryLock;
    if (hint) {
      let lockRes: LockAcquireResult = { granted: false, reason: "split" };
      const preKernel = getKernel();
      if (preKernel.lifecycle === "active") {
        // 経路/世代が誤っていれば待機せず通常の RegionKernel.get/batchGet にエラーを投げさせる。
        let targetOk = false;
        try {
          preKernel.checkLockTarget({
            routeEpoch: req.routeEpoch,
            schemaEpoch: req.schemaEpoch,
            key: hint.key,
          });
          targetOk = true;
        } catch {
          targetOk = false;
        }
        if (targetOk) {
          lockRes = await locks.acquire(bytesToHex(hint.key), hint.ownerId, hint);
        }
      }
      const kernel = getKernel();
      let granted = lockRes.granted;
      if (granted && kernel.lifecycle !== "active") {
        locks.releaseOwner(hint.ownerId);
        granted = false;
      }
      let patchedReq = req;
      try {
        if (granted && !locks.faults.lockIgnoresFloorTs && lockRes.granted && lockRes.lockFloorTs) {
          if (!req.readTs) {
            const minReadTs =
              req.minReadTs && compareHlc(req.minReadTs, lockRes.lockFloorTs) >= 0
                ? req.minReadTs
                : lockRes.lockFloorTs;
            patchedReq = { ...req, minReadTs };
          } else if (compareHlc(lockRes.lockFloorTs, req.readTs) > 0) {
            const spans = method === "get" ? [point(req.key!)] : req.keys!.map(point);
            kernel.checkReadEpoch(req, spans);
            // 既にロックを保持しており lockFloorTs 時点の最新値も手元にあるため、残余窓を検査して問題なければ同梱する。
            const reqMax = (req as { maxReadTs?: HlcBytes }).maxReadTs;
            const remMax = reqMax && compareHlc(reqMax, lockRes.lockFloorTs) > 0 ? reqMax : undefined;
            const atFloorReq = { ...req, readTs: lockRes.lockFloorTs, maxReadTs: remMax };
            const atFloor = Reflect.apply(
              (kernel as unknown as Record<string, (...a: unknown[]) => unknown>)[method]!,
              kernel,
              [atFloorReq],
            ) as { status?: string; value?: unknown; bumpTs?: HlcBytes };
            const bumpTs = atFloor.status === "uncertainty_bump" && atFloor.bumpTs ? atFloor.bumpTs : lockRes.lockFloorTs;
            return {
              status: "uncertainty_bump",
              bumpTs,
              clockTs: kernel.current(),
              lockGranted: true,
              ...(atFloor.status === "ok" ? { bumpedValue: atFloor.value } : {}),
            };
          }
        }
        const out = Reflect.apply(
          (kernel as unknown as Record<string, (...a: unknown[]) => unknown>)[method]!,
          kernel,
          [patchedReq],
        ) as Record<string, unknown>;
        return granted ? { ...out, lockGranted: true } : out;
      } catch (e) {
        // 相乗りロック獲得後の読取が例外を投げた場合、クライアントは lockGranted を受け取れないため即解放する (Q2d)。
        if (granted) locks.releaseOwner(hint.ownerId);
        throw e;
      }
    }
  }

  const kernel = getKernel();
  if (method === "commit1pc") {
    const req = args[0] as { lockOwnerId?: string };
    try {
      const res = kernel.commit1pc(args[0] as Parameters<RegionKernel["commit1pc"]>[0]);
      // blocked_by_intent の場合は呼出側が解決して再試行するためロックを保持したまま返す。
      if (req.lockOwnerId && !locks.faults.lockLeakOnCommit && res.ok) {
        locks.releaseOwner(req.lockOwnerId, res.commitTs);
      }
      return res;
    } catch (e) {
      if (req.lockOwnerId && !locks.faults.lockLeakOnCommit) {
        locks.releaseOwner(req.lockOwnerId, kernel.lifecycle === "retired" ? undefined : kernel.current());
      }
      throw e;
    }
  }

  if (method === "prepare2pc") {
    const req = args[0] as Parameters<RegionKernel["prepare2pc"]>[0];
    const res = kernel.prepare2pc(req);
    if (res.ok && req.lockOwnerId) locks.bindTx(req.lockOwnerId, req.txId);
    return res;
  }

  if (method === "prepareSingleWriter") {
    const req = args[0] as Parameters<RegionKernel["prepareSingleWriter"]>[0];
    const res = kernel.prepareSingleWriter(req);
    if (res.ok && req.lockOwnerId) locks.bindTx(req.lockOwnerId, req.txId);
    return res;
  }

  if (method === "commitSingleWriter") {
    const req = args[0] as Parameters<RegionKernel["commitSingleWriter"]>[0];
    try {
      const res = kernel.commitSingleWriter(req);
      if (!locks.faults.lockLeakOnCommit) {
        const ts = res.decision === "commit" ? res.commitTs : kernel.current();
        locks.releaseByTx(req.txId, ts);
        if (req.lockOwnerId) locks.releaseOwner(req.lockOwnerId, ts);
      }
      return res;
    } catch (e) {
      if (!locks.faults.lockLeakOnCommit) {
        const ts = kernel.lifecycle === "retired" ? undefined : kernel.current();
        locks.releaseByTx(req.txId, ts);
        if (req.lockOwnerId) locks.releaseOwner(req.lockOwnerId, ts);
      }
      throw e;
    }
  }

  if (method === "resolveSingleWriter") {
    const req = args[0] as Parameters<RegionKernel["resolveSingleWriter"]>[0];
    const res = kernel.resolveSingleWriter(req);
    if ("decision" in res && !locks.faults.lockLeakOnCommit) {
      const ts = res.decision === "commit" ? res.commitTs : kernel.current();
      locks.releaseByTx(req.txId, ts);
      if (req.lockOwnerId) locks.releaseOwner(req.lockOwnerId, ts);
    }
    return res;
  }

  if (method === "finalize2pc") {
    const req = args[0] as Parameters<RegionKernel["finalize2pc"]>[0];
    const res = kernel.finalize2pc(req);
    if (!locks.faults.lockLeakOnCommit) {
      const ts = res.decision === "commit" ? res.commitTs : kernel.current();
      locks.releaseByTx(req.txId, ts);
      if (req.lockOwnerId) locks.releaseOwner(req.lockOwnerId, ts);
    }
    return res;
  }

  if (method === "beginDrain" || method === "freeze" || method === "retireDeleteAll") {
    const res = Reflect.apply(
      (kernel as unknown as Record<string, (...a: unknown[]) => unknown>)[method]!,
      kernel,
      args,
    );
    if (!locks.faults.splitLeaksLocks) locks.clearAll("split");
    return res;
  }

  return Reflect.apply(
    (kernel as unknown as Record<string, (...a: unknown[]) => unknown>)[method]!,
    kernel,
    args,
  );
}
