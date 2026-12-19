// Phase 2 の出口で見つかった「大きさに比例して壊れる」欠陥の規則 2 オラクル (I1・I2・I3・I4・I7)。
//
// 小さな表と少ない Region では全て通るので、どれも資源の量を観測値で数え、上限を超えたら失敗する。
// - DROP TABLE の確定は KV を 1 件も書かず、残ったキーは束ごとに掃除する。協調側の消失・Split・後続の DDL を跨いでも残さない
// - Region への RPC は、2PC・非オンライン DDL・TxDO の復旧のどれでも同時に 4 本まで
// - Split の .sst は、書き出しも水和も 1 回の RPC がページの上限に収まる。書込が続いても版・墓標・確定結果が一致する
// - オンライン DDL は、数ページずつ別々の実行に分けても終わり、進みの記録はページ数よりずっと少ない
// - 決定済みの取引の記録は、確定の再送が届き得る間は残り、過ぎれば消える
//
// Split の負荷の seed は HARDENING_SEEDS=1,2,... で差し替えられる。

import { describe, expect, it } from "vitest";
import { compareBytes, encodeDataTableSpan } from "../src/codec/key";
import type { CatalogDdlMutation } from "../src/contracts/phase1";
import { ConflictError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { compareHlc, DEFAULT_MAX_CLOCK_OFFSET_MS, encodeHlc, nextHlcAfter, type HlcBytes } from "../src/hlc";
import type { MetaRpc } from "../src/meta/meta-kernel";
import { buildRegionSst, hydrateFromSst } from "../src/r2/wal-sst";
import { COMMIT_RETRY_BUDGET_MS, point, type PrepareRequest, type RegionKernel, type RegionRpc } from "../src/region/region-kernel";
import { sleep } from "../src/runtime";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { MvccStore } from "../src/storage/mvcc-store";
import { DistributedTxnClient } from "../src/txn/txn-client";
import { MAX_REGION_CONCURRENCY } from "../src/txn/fan-out";
import { sqlInt, sqlText } from "../src/value";
import { indexDiff, strayEntries } from "./sim/ddl-oracles";
import { cluster, CREATE, retry, seedRows, worker, wrapped, type Cluster } from "./sim/ddl-workload";
import { tableSlotSpans } from "./sim/region-cuts";
import { SimCluster, success } from "./sim/sim-cluster";
import { SqliteBackend } from "./sim/sqlite-backend";
import { SeededRng } from "./sim/virtual-runtime";

type Send = (...args: unknown[]) => Promise<unknown>;

/** RPC の引数か応答に載るデータの大きさ。構造化複製の枠は数えない。 */
function payloadBytes(v: unknown): number {
  if (v instanceof Uint8Array || typeof v === "string") return v.length;
  if (typeof v === "number") return 8;
  if (v && typeof v === "object") return Object.values(v).reduce((n: number, x) => n + payloadBytes(x), 0);
  return 0;
}

// ---------------------------------------------------------------------------
// DROP TABLE
// ---------------------------------------------------------------------------

describe("DROP TABLE は表の大きさに依らず確定し、残ったキーを束ごとに掃除する", () => {
  const ROWS = 3_000;
  /** 1 KB の主キーを持つ表 big と、無関係な小さな表 cfg。big のキーだけで WAL の 1 バッチの上限 2.2 MB を超える。 */
  async function seedBig(c: Cluster, rows = ROWS) {
    const e = worker(c);
    await e.run("CREATE TABLE big (k TEXT PRIMARY KEY, v INTEGER)");
    await e.run("CREATE INDEX big_v ON big (v)");
    await e.run("CREATE TABLE cfg (id INTEGER PRIMARY KEY, val TEXT)");
    await e.run("INSERT INTO cfg VALUES (1, 'a'), (2, 'b')");
    const key = (i: number) => String(i).padStart(1_000, "k");
    for (let at = 0; at < rows; at += 300) {
      const ids = Array.from({ length: Math.min(300, rows - at) }, (_, i) => at + i);
      await e.run(`INSERT INTO big VALUES ${ids.map(() => "(?, ?)").join(", ")}`, ids.flatMap((i) => [sqlText(key(i)), sqlInt(BigInt(i))]));
    }
  }

  it("1 つの Region のキーが WAL の 1 バッチに載らない表も消せ、確定は KV を書かず、掃除は 256 行・1 MiB ずつ進む", async () => {
    const { c, watch } = cluster({ regions: 1 });
    try {
      await c.run(seedBig(c));
      const prepared: number[] = [];
      let sweeps = 0;
      const walBytes: number[] = [];
      const ddl = new SqlEngine(wrapped(c, async (method, args, send) => {
        if (method === "prepare2pc") prepared.push((args[1] as PrepareRequest).writeOps.length);
        const before = c.region("r0").store.seq;
        const result = await send();
        if (method === "sweepTableBatch") {
          sweeps++;
          walBytes.push(...c.region("r0").store.readUnflushedWal(before, 10).map((e) => e.batch.length));
        }
        return result;
      }));
      await c.run(ddl.run("DROP TABLE big"));
      expect(prepared).toEqual([0]);
      // 行・g/・u/ の 3 区間。どの束も 256 行以下なので、束の数は行数 × 3 / 256 を下回らない。
      expect(sweeps).toBeGreaterThanOrEqual(Math.ceil((ROWS * 3) / 256));
      expect(Math.max(...walBytes)).toBeLessThanOrEqual(1.1 * 2 ** 20);
      expect(strayEntries(c)).toBe(0);
      expect((await c.run(worker(c).run("SELECT count(*) FROM cfg"))).rows).toEqual([[sqlInt(2n)]]);
      expect(watch.violations).toEqual([]);
    } finally {
      c.close();
    }
  }, 60_000);

  // 協調側の n 回目の要求で消え (crash / reply)、あるいは復旧の後で続きを送る (zombie)。消えた後に表の Region を割る。
  it.each(["crash", "reply", "zombie"] as const)("協調側が全ての手順の境目で %s し、その後に分割されても、残りを別の Worker が消し切る", async (mode) => {
    let steps = 0;
    const left = new Set<boolean>();
    for (let n = 1; ; n++) {
      const { c, watch } = cluster({ regions: 1, seed: n });
      let calls = 0;
      let reached = false;
      let vanish!: () => void;
      const vanished = new Promise<void>((done) => (vanish = done));
      try {
        await c.run((async () => {
          await seedBig(c, 300);
          const ddl = new SqlEngine(wrapped(c, async (_method, _args, send) => {
            if (++calls !== n) return send();
            reached = true;
            if (mode === "zombie") await c.newWorker().recoverOnlineDdl();
            if (mode === "reply") await send().catch(() => {});
            if (mode === "zombie") return send();
            vanish();
            return new Promise(() => {});
          }));
          const running = ddl.run("DROP TABLE big").then(() => "done");
          await Promise.race([running, vanished.then(() => sleep(c.rt, 10))]);
          // 予約の途中で消えた取引は、期限が来れば TxDO が中止する。
          await sleep(c.rt, 31_000);
          const dropped = !c.meta.getCatalog().tablesByFoldedName.has("big");
          left.add(dropped && strayEntries(c) > 0);
          const mid = c.region("r0").lifecycle === "active" ? c.storedKeys("r0") : [];
          await c.splitter().splitRegion("r0", mid[mid.length >> 1]!);
          const other = worker(c);
          await c.newWorker().recoverOnlineDdl();
          await other.run("DROP TABLE IF EXISTS big");
          expect(strayEntries(c)).toBe(0);
          // 同じ名前で作り直した表には、新しい行だけが入る。
          await other.run("CREATE TABLE big (k TEXT PRIMARY KEY, v INTEGER)");
          await other.run("INSERT INTO big VALUES ('new', 1)");
          await c.newWorker().recoverOnlineDdl();
          expect((await other.run("SELECT k FROM big")).rows).toEqual([[sqlText("new")]]);
          expect((await other.run("SELECT count(*) FROM cfg")).rows).toEqual([[sqlInt(2n)]]);
        })());
        expect(watch.violations).toEqual([]);
      } catch (e) {
        throw new Error(`${mode} at step ${n}: ${(e as Error).message}`, { cause: e });
      } finally {
        c.close();
      }
      if (!reached) break;
      steps = n;
    }
    expect(steps).toBeGreaterThan(10);
    // 掃除の途中で消えた場合が実際に含まれている。
    if (mode !== "zombie") expect(left).toContain(true);
  }, 120_000);

  it("掃除の途中で後の DDL が何度版を進めても、同じ協調側が公開中の版で送り直して消し切る", async () => {
    const { c, watch } = cluster({ regions: 2 });
    try {
      await c.run((async () => {
        await seedBig(c, 900);
        const other = worker(c);
        let sweeps = 0;
        const ddl = new SqlEngine(wrapped(c, async (method, _args, send) => {
          if (method === "sweepTableBatch" && sweeps++ < 4) await other.run(`ALTER TABLE cfg ADD COLUMN c${sweeps} INTEGER`);
          return send();
        }));
        await ddl.run("DROP TABLE big");
        expect(sweeps).toBeGreaterThan(8);
        expect(c.meta.nextTableSweep()).toBeNull();
        expect(strayEntries(c)).toBe(0);
      })());
      expect(watch.violations).toEqual([]);
    } finally {
      c.close();
    }
  });

  it("掃除が残っていても後続の DDL と DML は待たされず、同じ名前の新しい表に古い行が混ざらない", async () => {
    const { c, watch } = cluster({ regions: 2 });
    try {
      await c.run((async () => {
        await seedBig(c, 600);
        // 1 束だけ消したところで協調側が消える。
        let sweeps = 0;
        const gone = new Promise<void>((done) => {
          const ddl = new SqlEngine(wrapped(c, (method, _args, send) => {
            if (method !== "sweepTableBatch" || ++sweeps < 2) return send();
            done();
            return new Promise(() => {});
          }));
          void ddl.run("DROP TABLE big");
        });
        await gone;
        const before = strayEntries(c);
        expect(before).toBeGreaterThan(0);
        const e = worker(c);
        await e.run("CREATE TABLE big (k TEXT PRIMARY KEY, v INTEGER)");
        await e.run("INSERT INTO big VALUES ('new', 7)");
        await e.run("CREATE INDEX big_v ON big (v)");
        await e.run("ALTER TABLE cfg ADD COLUMN n INTEGER DEFAULT 5");
        expect((await e.run("SELECT k, v FROM big WHERE v = 7")).rows).toEqual([[sqlText("new"), sqlInt(7n)]]);
        // 誰も急がない。残りは、次に掃除を進めた者が消す。
        expect(strayEntries(c)).toBe(before);
        await c.newWorker().recoverOnlineDdl();
        expect(strayEntries(c)).toBe(0);
        expect((await e.run("SELECT k, v FROM big WHERE v = 7")).rows).toEqual([[sqlText("new"), sqlInt(7n)]]);
        expect(indexDiff(c, "big", "big_v")).toEqual({ entries: 1, missing: 0, orphans: 0 });
      })());
      expect(watch.violations).toEqual([]);
    } finally {
      c.close();
    }
  });
});

// ---------------------------------------------------------------------------
// Region への RPC の同時数
// ---------------------------------------------------------------------------

describe("Region への RPC は、Region の数に依らず同時に 4 本まで", () => {
  const N = 32;
  const wide = () => {
    const c: Cluster = new SimCluster<V2CoprocessorPlan>({ regionSpans: tableSlotSpans(N), coprocessorRunner: runV2Coprocessor, maxDelayMs: 2 });
    expect(c.meta.routes()).toHaveLength(N);
    return c;
  };
  /** run の間に同時に飛んだ Region RPC の最大数と、method が届いた回数。 */
  async function peak(c: Cluster, method: string, run: () => Promise<unknown>) {
    c.resetRpcStats();
    await c.run(run());
    return { calls: c.regionRpcCounts.get(method) ?? 0, max: c.maxInFlightRegionRpcs };
  }

  it("全 Region を参加者にする DDL と 2PC", async () => {
    const c = wide();
    try {
      const e = new SqlEngine(c.client);
      const report = {
        create: await peak(c, "prepare2pc", () => e.run("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")),
        alter: await peak(c, "finalize2pc", () => e.run("ALTER TABLE t ADD COLUMN w INTEGER DEFAULT 1")),
        insert: await peak(c, "prepare2pc", () =>
          e.run(`INSERT INTO t (id, v) VALUES ${Array.from({ length: 400 }, (_, i) => `(${i + 1}, 'v')`).join(", ")}`)),
        drop: await peak(c, "prepare2pc", () => e.run("DROP TABLE t")),
      };
      for (const [name, { calls, max }] of Object.entries(report)) {
        expect(calls, name).toBe(N);
        expect(max, name).toBeLessThanOrEqual(MAX_REGION_CONCURRENCY);
        expect(max, name).toBeGreaterThan(1);
      }
    } finally {
      c.close();
    }
  });

  /** 全 Region に予約を置いた取引を count 個作る。偶数番は確定済み、奇数番は未決定。 */
  async function strand(c: Cluster, count: number) {
    const regions = c.meta.routes();
    const expiresAtMs = c.rt.now() + 60_000;
    const readTs = c.region("r0").issue();
    const ids: string[] = [];
    for (let i = 0; i < count; i++) {
      // 1 つの TxDO に集めて、1 回の復旧で全てを扱わせる。
      let txId = c.rt.uuid();
      while (c.txStripeOf(txId) !== 0) txId = c.rt.uuid();
      ids.push(txId);
      c.tx.register(txId, readTs, regions.map((r) => r.regionId), expiresAtMs);
      const preps = regions.map((r) => {
        const key = new Uint8Array([...r.span.startKey, 1, i]);
        return success(c.region(r.regionId).prepare2pc({
          routeEpoch: r.routeEpoch, schemaEpoch: 1, txId, readTs, expiresAtMs, readSpans: [], writeOps: [{ kind: "put", key, value: key }],
        })).prepTs;
      });
      if (i % 2 === 0) c.tx.decideCommit(txId, nextHlcAfter(preps.sort(compareHlc).at(-1)!));
    }
    return ids;
  }

  it("多くの取引を抱えた TxDO の復旧", async () => {
    const c = wide();
    try {
      await strand(c, 6);
      // 奇数番の未決定取引の期限切れ後に再起動して、確定済み 3 件 + 期限切れ 3 件を 1 回で復旧させる。
      c.txStripe(0).close();
      await c.rt.advanceBy(60_000);
      const { calls, max } = await peak(c, "finalize2pc", () => c.restartTx(0));
      expect(calls).toBe(N * 6);
      expect(max).toBeLessThanOrEqual(MAX_REGION_CONCURRENCY);
      expect(max).toBeGreaterThan(1);
      for (const r of c.meta.routes()) {
        expect(c.region(r.regionId).hasIntents()).toBe(false);
        expect(c.region(r.regionId).store.seq).toBe(3);
      }
    } finally {
      c.close();
    }
  });

  it("順番を待つ間に他の者が配り終えて記録を消しても、遅い方は中止と取り違えずに終わる", async () => {
    const c = wide();
    try {
      const [committed] = await strand(c, 1);
      const slow = (async (id: string, method: string, ...args: unknown[]) => {
        await sleep(c.rt, 20);
        return (c.rpc as Send)(id, method, ...args);
      }) as RegionRpc;
      await c.run((async () => {
        const late = c.tx.driveFinalize(committed!, slow, c.metaRpc);
        await c.txRpc.driveFinalize(committed!);
        expect(await c.txRpc.forget(committed!)).toBe(true);
        await late;
      })());
      for (const r of c.meta.routes()) expect(c.region(r.regionId).outcome(committed!)).toMatchObject({ decision: "commit" });
    } finally {
      c.close();
    }
  });

  it("1 つの参加者に届かなくても、残りの全参加者と他の取引には配り終えてから失敗を返す", async () => {
    const c = wide();
    try {
      const [committed] = await strand(c, 2);
      const broken = ((id: string, method: string, ...args: unknown[]) =>
        id === "r0" ? Promise.reject(new Error("unreachable")) : (c.rpc as Send)(id, method, ...args)) as RegionRpc;
      await expect(c.run(c.tx.driveFinalize(committed!, broken, c.metaRpc))).rejects.toThrow("unreachable");
      const pending = () => c.meta.routes().filter((r) => c.region(r.regionId).drainBlockers().includes(committed!)).map((r) => r.regionId);
      expect(pending()).toEqual(["r0"]);
      // 復旧でも、片付かない取引が他の取引を巻き込まない (奇数番の未決定取引は期限切れ後に復旧対象になる)。
      c.txStripe(0).close();
      await c.rt.advanceBy(60_000);
      await expect(c.run(c.txStripe(0).recoverOnRestart(broken, c.metaRpc))).rejects.toThrow("unreachable");
      for (const r of c.meta.routes().slice(1)) expect(c.region(r.regionId).hasIntents()).toBe(false);
      await c.run(c.txStripe(0).recoverOnRestart(c.rpc, c.metaRpc));
      expect(c.region("r0").hasIntents()).toBe(false);
    } finally {
      c.close();
    }
  });
});

// ---------------------------------------------------------------------------
// .sst のページ
// ---------------------------------------------------------------------------

const SEEDS = process.env.HARDENING_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4, 5, 6, 7, 8];

describe("Split の .sst は、1 回の RPC に載る量を親の大きさから切り離す", () => {
  const KEYS = 480;
  const keyOf = (n: number) => Uint8Array.of(1 + (n >> 4), (n & 15) * 16, 7);

  it.each(SEEDS)("seed %i: 書込・再起動・GC の中で 10 ページ以上に分けて割っても、全時刻の版・墓標・1PC の結果が親の履歴と一致する", async (seed) => {
    const PAGE = seed % 2 ? 2_048 : 4_096;
    const c = new SimCluster({
      seed, regions: 1, skewMs: [40], childSkewMs: [-80, 120], maxDelayMs: 3, duplicateRate: 0.1, dropRate: 0.1, restartRate: 0.03,
      genMaxBatches: 5, split: { catchUpLag: 2, snapshotPageBytes: PAGE },
    });
    const rng = new SeededRng(seed * 31 + 7);
    // キーごとの全ての確定。応答を見た確定だけで、実際に適用された全ての確定になる (不明な結果は起きない負荷)。
    const history = new Map<number, { ts: HlcBytes; value: number | null }[]>(Array.from({ length: KEYS }, (_, n) => [n, []]));
    const outcomes = new Map<string, HlcBytes>();
    const rpc = (async (id: string, method: string, ...args: unknown[]) => {
      const res = await (c.rpc as Send)(id, method, ...args);
      // 親が退役した後の確定は、片方の子だけが持つ。
      if (method === "commit1pc" && id === "r0") {
        const r = res as ReturnType<RegionKernel["commit1pc"]>;
        if (r.ok) outcomes.set((args[0] as { txId: string }).txId, r.commitTs);
      }
      return res;
    }) as RegionRpc;
    let value = 0;
    const commit = async (keys: number[], deleteRate: number) => {
      const ops = [...new Set(keys)].map((n) => ({ n, value: rng.bool(deleteRate) ? null : ++value }));
      const tx = await new DistributedTxnClient({ runtime: c.rt, rpc, meta: c.metaRpc, tx: c.txRpc }).begin();
      tx.stageWrites(ops.map(({ n, value }) =>
        value === null
          ? { kind: "delete", key: keyOf(n) }
          : { kind: "put", key: keyOf(n), value: new Uint8Array(60).fill(value & 255).fill(value >> 8, 0, 1) }));
      // 切替の後は 2 つの子に跨がる 2PC になり、生きた予約に当たれば何も書かずに断られる。
      const commitTs = await tx.commit().then((r) => r.commitTs, (e: unknown) => {
        if (!(e instanceof ConflictError) || c.meta.routes().length === 1) throw e;
      });
      if (commitTs) for (const { n, value } of ops) history.get(n)!.push({ ts: commitTs, value });
    };
    const pages: { bytes: number; seq: number }[] = [];
    const oversized: string[] = [];
    const base = c.splitServices();
    const measured = {
      ...base,
      rpc: (async (id: string, method: string, ...args: unknown[]) => {
        const res = await (base.rpc as Send)(id, method, ...args);
        const bytes = Math.max(payloadBytes(args), payloadBytes(res));
        if (/^exportSnapshot/.test(method)) pages.push({ bytes, seq: c.region("r0").store.seq });
        // 行の他に、区間・時刻・続きの位置などの見出しが載る。WAL は件数 (8) と 1 バッチの大きさ (2.2 MB) で既に抑えてある。
        if (/Snapshot/.test(method) && bytes > PAGE + 256) oversized.push(`${method} ${bytes}`);
        return res;
      }) as RegionRpc,
    };
    try {
      await c.run((async () => {
        for (let n = 0; n < KEYS; n += 8) await commit(Array.from({ length: 8 }, (_, i) => n + i), 0);
        for (let i = 0; i < 40; i++) await commit([rng.int(0, KEYS), rng.int(0, KEYS)], 0.25);
        await sleep(c.rt, 50);
        let done = false;
        const writer = async () => {
          while (!done) {
            await commit(Array.from({ length: rng.int(1, 4) }, () => (rng.bool(0.3) ? rng.int(0, 6) : rng.int(0, KEYS))), 0.3);
            await sleep(c.rt, rng.int(0, 6));
          }
        };
        // 書き出しの途中で世代と墓標を落とし、.sst も重ねて作る。
        const gc = async () => {
          while (!done) {
            await c.maintain("r0", { sst: rng.bool(0.3), retentionMs: 60, pins: [] });
            await sleep(c.rt, rng.int(1, 12));
          }
        };
        await Promise.all([
          writer(), writer(), gc(),
          c.splitter(measured).splitRegion("r0", keyOf(KEYS / 2), "s").finally(() => (done = true)),
        ]);
      })());
      expect(oversized).toEqual([]);
      expect(pages.length).toBeGreaterThanOrEqual(10);
      // 書き出しの間にも親は確定を続けていた。
      expect(pages.at(-1)!.seq).toBeGreaterThan(pages[0]!.seq);

      const children = c.meta.routes();
      expect(children.map((r) => r.regionId)).toEqual(["s-L", "s-R"]);
      for (const [txId, commitTs] of outcomes)
        for (const r of children) expect(c.region(r.regionId).outcome(txId)).toEqual({ decision: "commit", commitTs });
      // 見える値が変わるのは版の境目だけなので、各版の時刻・その直前の確定の時刻・下限・最後の時刻で比べれば足りる。
      const times = [...history.values()].flat().map((v) => v.ts).sort(compareHlc);
      const before = (ts: HlcBytes) => times.findLast((x) => compareHlc(x, ts) < 0);
      const wrong: string[] = [];
      let compared = 0;
      let tombstones = 0;
      for (const [n, versions] of history) {
        // 応答の順は確定の順と限らない。
        versions.sort((a, b) => compareHlc(a.ts, b.ts));
        const key = keyOf(n);
        const { store } = c.region(children.find((r) => compareBytes(key, r.span.endKey) < 0)!.regionId);
        for (const ts of [store.lowWater, times.at(-1)!, ...versions.flatMap((v) => [v.ts, before(v.ts)])]) {
          if (!ts || compareHlc(ts, store.lowWater) < 0) continue;
          const expected = versions.findLast((v) => compareHlc(v.ts, ts) <= 0)?.value ?? null;
          const got = store.get(key, ts);
          const changed = versions.some((v) => compareHlc(v.ts, ts) > 0);
          if ((got && got[1]! + got[0]! * 256) !== expected) wrong.push(`key ${n}: ${got} instead of ${expected}`);
          if (store.changedSince(point(key), ts) !== changed) wrong.push(`key ${n}: changedSince is not ${changed}`);
          compared++;
        }
        if (versions.at(-1)?.value === null) tombstones++;
      }
      expect(wrong).toEqual([]);
      expect(tombstones).toBeGreaterThan(5);
      expect(compared).toBeGreaterThan(KEYS * 2);
    } finally {
      c.close();
    }
  }, 60_000);
});

describe(".sst の書き出しが重なっても、目録は自分のページだけを指す", () => {
  it("同じ seq から別々の大きさで切った 2 つの書き出しが互いを追い越しても、子に行の欠けも重なりもない", async () => {
    const c = new SimCluster({ regions: 1 });
    try {
      const keys = Array.from({ length: 60 }, (_, i) => Uint8Array.of(i + 1));
      await c.run((async () => {
        const tx = await c.client.begin();
        tx.stageWrites(keys.map((key) => ({ kind: "put", key, value: key })));
        await tx.commit();
        // a が 2 ページ目を読む直前に、b が最初から最後まで書き出す。最後に目録を置くのは a。
        let pages = 0;
        const rpc = (async (id: string, method: string, ...args: unknown[]) => {
          if (method === "exportSnapshotPage" && ++pages === 2) await buildRegionSst(c.rpc, c.r2, "r0", "b", 300);
          return (c.rpc as Send)(id, method, ...args);
        }) as RegionRpc;
        const sst = await buildRegionSst(rpc, c.r2, "r0", "a", 500);
        expect(pages).toBeGreaterThan(2);
        const child = { regionId: "L", routeEpoch: 2, span: c.meta.routes()[0]!.span };
        c.provision(child, { splitId: "s", parentRegionId: "r0", schemaEpoch: 1 });
        expect(await hydrateFromSst(c.rpc, c.r2, "L", sst.key)).toBe(sst.seq);
      })());
      expect(c.storedKeys("L")).toEqual(keys);
    } finally {
      c.close();
    }
  });
});

// ---------------------------------------------------------------------------
// オンライン DDL の進みの記録と分割実行
// ---------------------------------------------------------------------------

describe("オンライン DDL は、大きな表でも MetaDO への記録を抑え、数ページずつ分けて実行できる", () => {
  const ROWS = 6_000;
  async function seedLarge(c: Cluster) {
    const e = worker(c);
    await seedRows(e, 500);
    for (let at = 500; at < ROWS; at += 500)
      await e.run(`INSERT INTO t VALUES ${Array.from({ length: 500 }, (_, i) => `(${(at + i + 1) % 8}, ${at + i + 1}, ${i}, 'r')`).join(", ")}`);
  }

  it("進みの記録は走査のページ数よりずっと少ない", async () => {
    const { c } = cluster({ regions: 1 });
    try {
      await c.run((async () => {
        await seedLarge(c);
        for (const sql of [CREATE.global, "DROP INDEX ia", CREATE.local, "DROP INDEX ia"]) {
          const count = { scan: 0, sweepIndexBatch: 0, recordOnlineDdl: 0 } as Record<string, number>;
          await new SqlEngine(wrapped(c, (method, _args, send) => {
            count[method] = (count[method] ?? 0) + 1;
            return send();
          })).run(sql);
          // 作成は表を 256 行ずつ読む。削除は Region の中で 1,024 キーずつ見て、キーも値も運ばない。
          const pages = sql.startsWith("DROP") ? count.sweepIndexBatch! : count.scan!;
          expect(pages, sql).toBeGreaterThanOrEqual(ROWS / (sql.startsWith("DROP") ? 1024 : 256));
          expect(count.scan! + count.sweepIndexBatch!, sql).toBe(pages);
          expect(count.recordOnlineDdl! * 6, sql).toBeLessThanOrEqual(pages);
          expect(strayEntries(c), sql).toBe(0);
        }
      })());
    } finally {
      c.close();
    }
  }, 60_000);

  const ops: [string, CatalogDdlMutation][] = [
    ["CREATE INDEX", { kind: "create_index", name: "ia", tableName: "t", ifNotExists: false, kind_: "global", columns: [{ columnName: "a", dir: "ASC", collation: "BINARY" }] }],
    ["DROP INDEX", { kind: "drop_index", name: "ia", ifExists: false }],
    ["DROP TABLE", { kind: "drop_table", name: "t", ifExists: false }],
  ];
  it("2 ページずつの stepOnlineDdl を別々の Worker から繰り返せば、再起動を挟んでも CREATE INDEX・DROP INDEX・DROP TABLE が終わる", async () => {
    const { c, watch } = cluster({ regions: 4 });
    try {
      await c.run((async () => {
        await seedLarge(c);
        const rng = new SeededRng(5);
        for (const [name, op] of ops) {
          if (op.kind === "drop_table") {
            // 確定の直後に協調側が消え、掃除だけが残る。
            await new Promise<void>((done) => {
              void new SqlEngine(wrapped(c, (method, _args, send) => {
                if (method !== "sweepTableBatch") return send();
                done();
                return new Promise(() => {});
              })).run("DROP TABLE t");
            });
          } else if (op.kind === "create_index" || op.kind === "drop_index")
            expect(c.meta.startOnlineDdl(name, op).status).toBe("active");
          let pages = 0;
          let ticks = 0;
          let pinned = false;
          for (let done = false; !done; ticks++) {
            // アラーム 1 回分。写しの空の Worker が、ジョブの記録だけから続きを進める。
            const step = await c.newWorker().stepOnlineDdl(2);
            expect(step.pagesProcessed).toBeLessThanOrEqual(2);
            pages += step.pagesProcessed;
            done = step.done;
            pinned ||= c.meta.routes().some((r) => c.region(r.regionId).store.backfillPin !== null);
            if (rng.bool(0.3)) c.restartRegion(rng.pick(c.meta.routes()).regionId);
            if (rng.bool(0.3)) c.restartMeta();
            expect(ticks).toBeLessThan(500);
          }
          expect(pages, name).toBeGreaterThanOrEqual(ROWS / (op.kind === "drop_index" ? 1024 : 256));
          expect(ticks, name).toBeGreaterThanOrEqual(pages / 2);
          expect(pinned, name).toBe(op.kind === "create_index");
          expect(c.meta.activeOnlineDdl(), name).toBeNull();
          for (const r of c.meta.routes()) expect(c.region(r.regionId).store.backfillPin, name).toBeNull();
          expect(strayEntries(c), name).toBe(0);
          if (op.kind === "create_index") expect(indexDiff(c, "t", "ia")).toEqual({ entries: ROWS, missing: 0, orphans: 0 });
          // 終わった後の空振りは何もしない。
          expect(await c.newWorker().stepOnlineDdl(2)).toEqual({ done: true, pagesProcessed: 0 });
        }
        await expect(c.client.stepOnlineDdl(0)).rejects.toThrow(RangeError);
      })());
      expect(watch.violations).toEqual([]);
    } finally {
      c.close();
    }
  }, 60_000);

  it("表にある索引エントリと同じ内容の backfill は、WAL にも latest にも書かない", () => {
    const t = (n: number) => encodeHlc(n, 0);
    const [same, changed, dead, fresh] = [1, 2, 3, 4].map((n) => Uint8Array.of(n));
    const db = new SqliteBackend();
    const s = new MvccStore(db);
    try {
      s.applyCommitBatch(t(1), [same!, changed!, dead!].map((key) => ({ kind: "put", key, value: Uint8Array.of(9) })));
      s.applyCommitBatch(t(2), [{ kind: "delete", key: dead! }]);
      s.setBackfillPin({ id: "job", ts: t(5) });
      const fill = (...keys: Uint8Array[]) =>
        s.transact(() => s.installBackfillInTransaction(t(5), keys.map((key) => ({ key, value: Uint8Array.of(key === same ? 9 : 8) })), "job"));
      fill(same!);
      expect(s.seq).toBe(2);
      expect(s.get(same!, t(5))).toEqual(Uint8Array.of(9));
      // 値が違うか、消えているか、まだないエントリは S の版として書く。
      fill(same!, changed!, dead!, fresh!);
      expect(s.seq).toBe(3);
      for (const key of [changed!, dead!, fresh!]) expect(s.get(key, t(5))).toEqual(Uint8Array.of(8));
      expect(s.changedSince(point(same!), t(1))).toBe(false);
    } finally {
      db.close();
    }
  });
});

// ---------------------------------------------------------------------------
// 決定済みの取引の記録
// ---------------------------------------------------------------------------

describe("TxDO は、確定の再送が届き得る間だけ決定を残す", () => {
  const TTL = 1_000;
  function prepareOn(c: SimCluster, txId: string, regionIds: readonly string[], ddl = false) {
    const readTs = c.region("r0").issue();
    const expiresAtMs = c.rt.now() + TTL;
    c.tx.register(txId, readTs, regionIds, expiresAtMs, ddl);
    const preps = regionIds.map((id, i) => success(c.region(id).prepare2pc({
      routeEpoch: 1, schemaEpoch: 1, txId, readTs, expiresAtMs, readSpans: [],
      writeOps: [{ kind: "put", key: Uint8Array.of(i ? 200 : 1, txId.length), value: Uint8Array.of(1) }],
    })).prepTs);
    return nextHlcAfter(preps.sort(compareHlc).at(-1)!);
  }

  it("応答を失った decideCommit の再送は、第三者が適用し終えて期限が過ぎた後でも、最初の確定時刻を返す", async () => {
    const c = new SimCluster({ regions: 2 });
    try {
      const commitTs = prepareOn(c, "a", ["r0", "r1"]);
      c.tx.decideCommit("a", commitTs);
      // 読取に阻まれた別の Worker が、決定を全参加者まで届ける。
      await c.run(c.txRpc.driveFinalize("a"));
      for (const wait of [TTL + 1, COMMIT_RETRY_BUDGET_MS - 10]) {
        await c.rt.advanceBy(wait);
        c.tx.gcDecidedTxns(c.rt.now());
        expect(await c.run(c.txRpc.decideCommit("a", commitTs))).toEqual(commitTs);
        await expect(c.run(c.txRpc.decideCommit("a", nextHlcAfter(commitTs)))).rejects.toThrow(ConflictError);
      }
      await c.rt.advanceBy(TTL + DEFAULT_MAX_CLOCK_OFFSET_MS);
      expect(c.tx.gcDecidedTxns(c.rt.now())).toBe(1);
      expect(c.storedTxRows()).toEqual({ records: 0, participants: 0 });
    } finally {
      c.close();
    }
  });

  it("未決定・未適用・カタログ未公開の取引は、どれだけ経っても回収しない", async () => {
    const c = new SimCluster({ regions: 2 });
    try {
      const at = { half: prepareOn(c, "half", ["r0", "r1"]), done: prepareOn(c, "done!", ["r0", "r1"]), aborted: prepareOn(c, "aborted", ["r0"]) };
      // 期限の通知を全て失わせ、記録だけが残った状態にする。
      c.tx.close();
      c.tx.decideCommit("half", at.half);
      c.region("r0").finalize2pc({ txId: "half", decision: "commit", commitTs: at.half });
      c.tx.recordParticipantAck("half", "r0");
      c.tx.decideCommit("done!", at.done);
      await c.run(c.txRpc.driveFinalize("done!"));
      c.tx.decideAbort("aborted");
      await c.run(c.txRpc.driveFinalize("aborted"));
      c.tx.register("open", c.region("r0").issue(), ["r0"], c.rt.now() + TTL);
      c.tx.close();
      c.tx.register("ddl", c.region("r0").issue(), ["r0"], c.rt.now() + TTL, true);
      c.tx.decideCommit("ddl", c.region("r0").issue());
      c.tx.recordParticipantAck("ddl", "r0");
      c.tx.close();
      expect(c.storedTxRows()).toEqual({ records: 5, participants: 7 });
      await c.rt.advanceBy(TTL + COMMIT_RETRY_BUDGET_MS);
      expect(c.tx.gcDecidedTxns(c.rt.now())).toBe(0);
      await c.rt.advanceBy(1_000_000);
      expect(c.tx.gcDecidedTxns(c.rt.now())).toBe(2);
      expect(c.storedTxRows()).toEqual({ records: 3, participants: 4 });
      // 片方にしか届いていない確定は、その後も中止と答えられることなく適用される。
      await c.run(c.txRpc.driveFinalize("half"));
      expect(c.region("r1").outcome("half")).toEqual({ decision: "commit", commitTs: at.half });
    } finally {
      c.close();
    }
  });

  it("SQL の負荷の後に残る記録は、再送の猶予が過ぎれば全て消える", async () => {
    const { c } = cluster({ seed: 4, maxDelayMs: 3, duplicateRate: 0.1, dropRate: 0.1, txRestartRate: 0.01, intentTtlMs: 200 });
    try {
      const rng = new SeededRng(4);
      await c.run((async () => {
        await seedRows(worker(c), 40);
        await Promise.all(Array.from({ length: 5 }, async () => {
          const e = worker(c);
          for (let i = 0; i < 12; i++) await retry(c, rng, () => e.run(`UPDATE t SET a = a + 1 WHERE id % 5 = ${rng.int(0, 5)}`));
        }));
      })());
      await c.rt.drain();
      await c.run(c.restartTx());
      await c.rt.advanceBy(COMMIT_RETRY_BUDGET_MS + DEFAULT_MAX_CLOCK_OFFSET_MS + 1_000);
      c.tx.gcDecidedTxns(c.rt.now());
      expect(c.storedTxRows()).toEqual({ records: 0, participants: 0 });
    } finally {
      c.close();
    }
  });
});
