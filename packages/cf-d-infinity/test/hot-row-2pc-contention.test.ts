// 回帰オラクル (`test/open/` から昇格)。
//
// [DINF-R2A] 不変条件 I2 (ホット行 2PC + OCC リトライ雪崩と不要な索引書込・RPC 往復数)。
// 持ち主: `Executor` DML (`src/exec/dml.ts`) + `DistributedTxnClient` (`src/txn/txn-client.ts`) +
// `Operators` (`src/exec/operators.ts`)。
//
// 1. 索引列が不変な `ON CONFLICT (provider, provider_subject) DO UPDATE` (`last_login_at` のみ更新) で、
//    未変更の `public` な `g/`・`u/` へ `writeOp` を積まず、`g/` Region を 2PC に巻き込まないこと、
//    および読取が最小 3 DO RPC (計 11 DO RPC) に収まることを検証する。
// 2. 9 並列の `syncUserAndBillingAccount` 相当取引 (`dinf-sql.ts` 準拠 `maxRetries = 4`) が
//    `maxDelayMs = 20` の `d/`・`g/`・`u/` 分離構成で全件成功することを検証する。
// `STATS=1 npx vitest run test/hot-row-2pc-contention.test.ts` で詳細数値を出力する。

import { describe, expect, it } from "vitest";
import { KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX } from "../src/codec/key";
import { ConflictError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { MetaRpc } from "../src/meta/meta-kernel";
import type { RegionMethod, RegionRpc } from "../src/region/region-kernel";
import { sleep } from "../src/runtime";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { DistributedTxnClient } from "../src/txn/txn-client";
import type { TxRpc } from "../src/txn/txdo";
import { sqlText } from "../src/value";
import { spansFromCuts } from "./sim/region-cuts";
import { SimCluster } from "./sim/sim-cluster";

const stats = process.env.STATS === "1";

const SCHEMA = [
  `CREATE TABLE rebabel_user_accounts (
    id TEXT NOT NULL,
    email TEXT NOT NULL,
    name TEXT,
    provider TEXT NOT NULL,
    provider_subject TEXT NOT NULL,
    created_at TEXT NOT NULL,
    last_login_at TEXT NOT NULL,
    UNIQUE (provider, provider_subject)
  )`,
  `CREATE INDEX rebabel_user_accounts_id_idx ON rebabel_user_accounts (id)`,
  `CREATE TABLE rebabel_billing_accounts (
    owner_id TEXT NOT NULL PRIMARY KEY,
    plan_id TEXT NOT NULL,
    payment_status TEXT NOT NULL DEFAULT 'active',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
  )`,
] as const;

interface Counters {
  regionByMethod: Record<string, number>;
  regionByTarget: Record<string, number>;
  writeOpsByTarget: Record<string, number>;
  readSpansByTarget: Record<string, number>;
  txByMethod: Record<string, number>;
  metaByMethod: Record<string, number>;
  delivered: Record<string, number>;
  blockedByIntent: number;
  uncertaintyBump: number;
  conflicts: number;
}

function emptyCounters(): Counters {
  return {
    regionByMethod: {},
    regionByTarget: {},
    writeOpsByTarget: {},
    readSpansByTarget: {},
    txByMethod: {},
    metaByMethod: {},
    delivered: {},
    blockedByIntent: 0,
    uncertaintyBump: 0,
    conflicts: 0,
  };
}

function inc(map: Record<string, number>, key: string, delta = 1) {
  map[key] = (map[key] ?? 0) + delta;
}

function makeInstrumentedCluster(maxDelayMs: number, counters: Counters) {
  // r0 = d/ (tableId 1, 2 同居。本番 r0 と同じ)、r1 = g/ (本番 r7)、r2 = u/ (本番 r8)。
  const regionSpans = spansFromCuts([
    Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX),
    Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX),
  ]);
  const c = new SimCluster<V2CoprocessorPlan>({
    seed: 7,
    regions: 1,
    regionSpans,
    maxDelayMs,
    coprocessorRunner: runV2Coprocessor,
    onDelivered: (id, method) => {
      inc(counters.delivered, `${id}:${method}`);
    },
  });
  const labelOf = (regionId: string) =>
    regionId === "r0" ? "d/" : regionId === "r1" ? "g/" : regionId === "r2" ? "u/" : regionId;

  const wrapClient = (baseCache = c.workers[0]!) => {
    const rpc = (async (regionId: string, method: RegionMethod, ...args: unknown[]) => {
      const lbl = labelOf(regionId);
      inc(counters.regionByMethod, method);
      inc(counters.regionByTarget, `${lbl}:${method}`);
      if (method === "prepare2pc" || method === "commit1pc") {
        const req = args[0] as { writeOps?: unknown[]; readSpans?: unknown[] };
        inc(counters.writeOpsByTarget, lbl, req.writeOps?.length ?? 0);
        inc(counters.readSpansByTarget, lbl, req.readSpans?.length ?? 0);
      }
      const res = await (c.rpc as (...a: unknown[]) => Promise<unknown>)(regionId, method, ...args);
      if (res && typeof res === "object") {
        const st = (res as { status?: unknown; ok?: unknown }).status;
        const ok = (res as { ok?: unknown }).ok;
        if (st === "blocked_by_intent" || ok === false) counters.blockedByIntent++;
        if (st === "uncertainty_bump") counters.uncertaintyBump++;
      }
      return res;
    }) as RegionRpc;

    const tx = new Proxy(c.txRpc, {
      get(target, prop, receiver) {
        const fn = Reflect.get(target, prop, receiver);
        if (typeof fn !== "function") return fn;
        return (...args: unknown[]) => {
          inc(counters.txByMethod, String(prop));
          return (fn as (...a: unknown[]) => unknown).apply(target, args);
        };
      },
    }) as TxRpc;

    const meta = new Proxy(c.metaRpc, {
      get(target, prop, receiver) {
        const fn = Reflect.get(target, prop, receiver);
        if (typeof fn !== "function") return fn;
        return (...args: unknown[]) => {
          inc(counters.metaByMethod, String(prop));
          return (fn as (...a: unknown[]) => unknown).apply(target, args);
        };
      },
    }) as MetaRpc;

    return new DistributedTxnClient({ runtime: c.rt, rpc, meta, tx, cache: baseCache });
  };

  return { c, wrapClient };
}

async function seedOwner(engine: SqlEngine) {
  for (const ddl of SCHEMA) await engine.run(ddl);
  await engine.run(
    `INSERT INTO rebabel_user_accounts VALUES ('u1', 'owner@example.com', 'Owner', 'better-auth', 'sub-1', '2026-10-01T00:00:00.000Z', '2026-10-01T00:00:00.000Z')`,
  );
  await engine.run(
    `INSERT INTO rebabel_billing_accounts VALUES ('u1', 'pro', 'active', '2026-10-01T00:00:00.000Z', '2026-10-01T00:00:00.000Z')`,
  );
}

async function runSyncOnce(engine: SqlEngine, loginAt: string) {
  await engine.begin();
  try {
    await engine.run(
      `SELECT id, email, name, provider, provider_subject, created_at, last_login_at
       FROM rebabel_user_accounts
       WHERE provider = ? AND provider_subject = ?`,
      [sqlText("better-auth"), sqlText("sub-1")],
    );
    await engine.run(
      `INSERT INTO rebabel_user_accounts (id, email, name, provider, provider_subject, created_at, last_login_at)
       VALUES (?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT (provider, provider_subject) DO UPDATE SET
         email = excluded.email,
         name = coalesce(excluded.name, rebabel_user_accounts.name),
         last_login_at = excluded.last_login_at`,
      [
        sqlText("u1"),
        sqlText("owner@example.com"),
        sqlText("Owner"),
        sqlText("better-auth"),
        sqlText("sub-1"),
        sqlText("2026-10-01T00:00:00.000Z"),
        sqlText(loginAt),
      ],
    );
    await engine.run(
      `INSERT INTO rebabel_billing_accounts (owner_id, plan_id, payment_status, created_at, updated_at)
       VALUES (?, 'free', 'active', ?, ?)
       ON CONFLICT (owner_id) DO NOTHING`,
      [sqlText("u1"), sqlText(loginAt), sqlText(loginAt)],
    );
    await engine.commit();
  } catch (e) {
    await engine.rollback().catch(() => {});
    throw e;
  }
}

describe("[DINF-R2] d/・g/・u/ 分離構成の syncUserAndBillingAccount 競合と冗長索引書込", () => {
  it("単発実行で未変更の public な g/・u/ 索引へ冗長な writeOp を積まない", async () => {
    const counters = emptyCounters();
    const { c, wrapClient } = makeInstrumentedCluster(0, counters);
    try {
      await seedOwner(new SqlEngine(c.client));
      // ウォームキャッシュ済みセッションで 1 回だけ計測する。
      Object.assign(counters, emptyCounters());
      const engine = new SqlEngine(wrapClient());
      await runSyncOnce(engine, "2026-12-18T06:41:12.000Z");
      if (stats) {
        console.log(`[DINF-R2 single warm] ${JSON.stringify(counters)}`);
      }
      // `last_login_at` のみ変更: `g/` (id 索引) も `u/` (provider, provider_subject 索引) もキー・値とも不変。
      expect(counters.writeOpsByTarget["g/"] ?? 0).toBe(0);
      expect(counters.writeOpsByTarget["u/"] ?? 0).toBe(0);
      expect(counters.regionByTarget["g/:prepare2pc"] ?? 0).toBe(0);
      // 読取 RPC は最小 3 回 (SELECT user の u/+d/ と billing DO NOTHING の u/)。
      // DINF-R2B-1 (Single-Writer HLC Read-Fence) により、TxDO RPC 0 回・u/ 書込 0 回、
      // 合計 DO RPC は 6 回 (読取 3 + d/:prepareSingleWriter + u/:refresh + d/:commitSingleWriter) となる。
      const readRpcs =
        (counters.regionByMethod.get ?? 0) +
        (counters.regionByMethod.batchGet ?? 0) +
        (counters.regionByMethod.scan ?? 0) +
        (counters.regionByMethod.execCoprocessor ?? 0);
      expect(readRpcs).toBe(3);
      expect(counters.delivered.tx ?? 0).toBe(0);
      expect(counters.regionByMethod.prepareSingleWriter).toBe(1);
      expect(counters.regionByMethod.refresh).toBe(1);
      expect(counters.regionByMethod.commitSingleWriter).toBe(1);
      expect(Object.values(counters.delivered).reduce((a, b) => a + b, 0)).toBe(6);
    } finally {
      c.close();
    }
  });

  it("9 並列の syncUserAndBillingAccount が maxRetries=4 (dinf-sql 準拠) で全件成功し、競合増幅が抑えられる", async () => {
    const counters = emptyCounters();
    // 片道 0..20 ms の一様遅延 (平均 10 ms) でクロス DO RPC を模擬。
    const { c, wrapClient } = makeInstrumentedCluster(20, counters);
    try {
      await seedOwner(new SqlEngine(c.client));
      // 9 Worker 相当のキャッシュを事前に温める。
      const clients = Array.from({ length: 9 }, () => {
        c.newWorker();
        return wrapClient(c.workers[c.workers.length - 1]!);
      });
      await Promise.all(clients.map((cl) => cl.getCatalog()));
      await Promise.all(
        clients.map((cl) => new SqlEngine(cl).run("SELECT owner_id FROM rebabel_billing_accounts WHERE owner_id = 'u1'")),
      );
      Object.assign(counters, emptyCounters());

      const baseDelayMs = 15;
      const maxDelayBackoffMs = 200;
      const maxRetries = 4;
      const results = await c.run(
        Promise.all(
          clients.map(async (cl, idx) => {
            const started = c.rt.now();
            const engine = new SqlEngine(cl);
            let attempts = 0;
            for (let attempt = 0; ; attempt++) {
              attempts++;
              try {
                await runSyncOnce(engine, `2026-12-18T06:41:12.${String(idx).padStart(3, "0")}Z`);
                return { idx, ok: true, attempts, elapsedMs: c.rt.now() - started };
              } catch (e) {
                if (e instanceof ConflictError) {
                  counters.conflicts++;
                  if (attempt < maxRetries) {
                    const exp = Math.min(maxDelayBackoffMs, baseDelayMs * 2 ** attempt);
                    const ms = Math.max(0, Math.round(exp * (0.5 + 0.5 * c.rt.random())));
                    await sleep(c.rt, ms);
                    continue;
                  }
                }
                return { idx, ok: false, attempts, elapsedMs: c.rt.now() - started, err: (e as Error).message };
              }
            }
          }),
        ),
      );
      const succeeded = results.filter((r) => r.ok).length;
      const sortedMs = results.map((r) => r.elapsedMs).sort((a, b) => a - b);
      if (stats) {
        console.log(
          `[DINF-R2 9-parallel maxDelay=20ms] ok=${succeeded}/9 elapsedMs=${JSON.stringify(sortedMs)} attempts=${JSON.stringify(results.map((r) => r.attempts))} conflicts=${counters.conflicts} blocked=${counters.blockedByIntent} bump=${counters.uncertaintyBump} delivered=${JSON.stringify(counters.delivered)}`,
        );
      }
      expect(succeeded).toBe(9);
    } finally {
      c.close();
    }
  });

  it("16 並列の syncUserAndBillingAccount (独立 Worker・片道 maxDelay=40ms) が FIFO ロック + ホットキー学習で 16/16 完走し RPC 増幅 < 1.5x (ウォーム)", async () => {
    const counters = emptyCounters();
    const { c, wrapClient } = makeInstrumentedCluster(40, counters);
    try {
      await seedOwner(new SqlEngine(c.client));
      const clients = Array.from({ length: 16 }, () => {
        c.newWorker();
        return wrapClient(c.workers[c.workers.length - 1]!);
      });
      await Promise.all(clients.map((cl) => cl.getCatalog()));
      await Promise.all(
        clients.map((cl) => new SqlEngine(cl).run("SELECT owner_id FROM rebabel_billing_accounts WHERE owner_id = 'u1'")),
      );

      const runWave = async (wave: string) => {
        Object.assign(counters, emptyCounters());
        const baseDelayMs = 15;
        const maxDelayBackoffMs = 200;
        const maxRetries = 4;
        const results = await c.run(
          Promise.all(
            clients.map(async (cl, idx) => {
              const started = c.rt.now();
              const engine = new SqlEngine(cl);
              let attempts = 0;
              for (let attempt = 0; ; attempt++) {
                attempts++;
                try {
                  await runSyncOnce(engine, `2026-12-19T06:41:${wave}.${String(idx).padStart(3, "0")}Z`);
                  return { idx, ok: true, attempts, elapsedMs: c.rt.now() - started };
                } catch (e) {
                  if (e instanceof ConflictError) {
                    counters.conflicts++;
                    if (attempt < maxRetries) {
                      const exp = Math.min(maxDelayBackoffMs, baseDelayMs * 2 ** attempt);
                      const ms = Math.max(0, Math.round(exp * (0.5 + 0.5 * c.rt.random())));
                      await sleep(c.rt, ms);
                      continue;
                    }
                  }
                  return { idx, ok: false, attempts, elapsedMs: c.rt.now() - started, err: (e as Error).message };
                }
              }
            }),
          ),
        );
        const totalDelivered = Object.values(counters.delivered).reduce((a, b) => a + b, 0);
        if (stats) {
          console.log(
            `[DINF-R2B-2 16-parallel wave=${wave} maxDelay=40ms] ok=${results.filter((r) => r.ok).length}/16 conflicts=${counters.conflicts} totalDelivered=${totalDelivered} perTxn=${(totalDelivered / 16).toFixed(2)}`,
          );
        }
        return { results, totalDelivered, conflicts: counters.conflicts };
      };

      // Wave 1 (コールド 16 独立 Worker): 初回競合からホットキーを学習し全 16 件完走する
      const w1 = await runWave("01");
      expect(w1.results.filter((r) => r.ok).length).toBe(16);

      // Wave 2 (ホットキー学習済み 16 並列): FIFO 揮発ロック引き渡しで RPC 増幅が単発基準 (6 RPC) の 1.5x (<= 9 RPC/txn) 未満
      const w2 = await runWave("02");
      expect(w2.results.filter((r) => r.ok).length).toBe(16);
      expect(w2.conflicts).toBeLessThanOrEqual(2);
      expect(w2.totalDelivered).toBeLessThanOrEqual(16 * 9);
      for (const id of c.regionIds()) {
        expect(c.regionLockStats(id)).toEqual({ heldKeys: 0, waitingCount: 0 });
      }
    } finally {
      c.close();
    }
  });
});
