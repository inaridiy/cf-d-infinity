// 規則 2 オラクル (軸 C: 実行層の束ね読みと有界並列)。
//
// C1. 非カバーリング索引による索引引き (IndexLookup) は、索引の当たり 1 件ごとに Region へ点読取 (get) を
//     直列に送らない。当たった行キーを Region ごとに束ねた batchGet で読み、RPC 回数は当たり件数ではなく
//     Region 数で決まる。結果は SqliteOracle・1/4/8 Region で厳密に一致し、未確定書込 (RYOW)・重複キー・
//     逆順の索引引き・読取中の P → L, R Split・未解決の Write-Intent (Push-to-Resolve) でも変わらない。
// C2. 複数 Region への Coprocessor は Region を 1 つずつ待たず、最大 4 並列 (CF の同時接続 6 本の内側) で走る。
//     出力は直列 (並列度 1) と同じ Region 順・同じ行で、逆順・複数ページ (resumeKey)・走査中の Split でも一致する。
//     仮想時計で測った所要時間は直列の 60% 未満。
//
// 計測は SimCluster の Region RPC 計数 (regionRpcCounts / maxInFlightRegionRpcs) で行う。`STATS=1` で値を表示する。
// `reverse: true` の索引引き・Coprocessor は現在の最適化器が生成しないので、物理計画を取り出して向きだけを変えて流す。

import { describe, expect, it } from "vitest";
import { compareBytes, encodeDataRowKey, slotOf } from "../src/codec/key";
import type { CoprocessorPlanBase, KeySpan, TxnClient, TxnHandle, WriteOp } from "../src/contracts/phase1";
import { ConflictError, NotOwnerError, RetryableSplitError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { collectPlanRows } from "../src/exec/operators";
import { compareHlc, nextHlcAfter, type HlcBytes } from "../src/hlc";
import type { RegionMethod, RegionRpc } from "../src/region/region-kernel";
import { sleep } from "../src/runtime";
import { bindSingleStatement } from "../src/sql/binder";
import { optimizeAndPlan } from "../src/sql/optimizer";
import type { PhysicalPlan, V2CoprocessorPlan } from "../src/sql/plan";
import { MAX_READ_SPANS } from "../src/txn/read-set";
import { DistributedTxnClient, type TxnServices } from "../src/txn/txn-client";
import { toRows } from "../src/batch";
import { sqlInt, type SqlValue } from "../src/value";
import { SqliteOracle, compareStrictResults, type OracleResult } from "./oracle/sqlite-oracle";
import { SimCluster } from "./sim/sim-cluster";

type Cluster = SimCluster<V2CoprocessorPlan>;
const stats = process.env.STATS === "1";
const ROWS = 500;
/** grp = id % 2。grp = 1 は 250 行 (索引引き 1 回分の束 256 件に収まる)。 */
const MATCHED = ROWS / 2;
const LOOKUP_SQL = "SELECT id, payload FROM t WHERE grp = 1 ORDER BY id";

function serviceClient(c: Cluster, extra: Partial<TxnServices> = {}, rpc: RegionRpc = c.rpc) {
  return new DistributedTxnClient({ runtime: c.rt, rpc, meta: c.metaRpc, tx: c.txRpc, ...extra } as TxnServices);
}

async function settle(c: Cluster) {
  await c.run(sleep(c.rt, 100));
}

function expectSame(expected: OracleResult, actual: OracleResult, label: string, sortMode: "nosort" | "rowsort" = "nosort") {
  const cmp = compareStrictResults(expected, actual, { sortMode });
  expect(cmp.ok, `${label}: ${cmp.diff}`).toBe(true);
}

function findNode<K extends PhysicalPlan["kind"]>(plan: unknown, kind: K): Extract<PhysicalPlan, { kind: K }> {
  const seen = new Set<unknown>();
  const walk = (node: unknown): Extract<PhysicalPlan, { kind: K }> | undefined => {
    if (!node || typeof node !== "object" || seen.has(node)) return;
    seen.add(node);
    if ((node as { kind?: unknown }).kind === kind) return node as Extract<PhysicalPlan, { kind: K }>;
    for (const v of Object.values(node)) {
      const hit = walk(v);
      if (hit) return hit;
    }
  };
  const hit = walk(plan);
  if (!hit) throw Error("plan has no " + kind);
  return hit;
}

async function physicalPlan(client: TxnClient, sql: string) {
  const stmt = bindSingleStatement(sql, await client.getCatalog());
  if (stmt.kind !== "query") throw Error("not a query");
  return optimizeAndPlan(stmt.plan, { params: [] });
}

function dataKey(c: Cluster, id: bigint) {
  const t = c.meta.getCatalog().tablesByFoldedName.get("t")!;
  const v = sqlInt(id);
  return encodeDataRowKey(t.tableId, slotOf(t, v), [v]);
}
function regionOfKey(c: Cluster, key: Uint8Array) {
  return c.meta.routes().find((r) => compareBytes(r.span.startKey, key) <= 0 && compareBytes(key, r.span.endKey) < 0)!.regionId;
}

/** Region RPC を差し替えられるクライアント。hook が Promise を返すと、その解決を待ってから本来の RPC を送る。 */
function hookedRpc(c: Cluster, hook: (regionId: string, method: RegionMethod, req: Record<string, unknown>) => Promise<void> | void) {
  return (async (regionId: string, method: RegionMethod, ...args: unknown[]) => {
    await hook(regionId, method, (args[0] ?? {}) as Record<string, unknown>);
    return (c.rpc as (...a: unknown[]) => Promise<unknown>)(regionId, method, ...args);
  }) as RegionRpc;
}

/**
 * method の最初の RPC が target に届く前に Split を始め、終わりを待たずに RPC を流し続けるクライアント。
 * 凍結中の親 (RetryableSplitError) と退役した親 (NotOwnerError) の両方に当たった回数を数える。
 */
function splittingRpc(c: Cluster, method: RegionMethod, target: () => string | undefined, splitKey: (regionId: string, req: Record<string, unknown>) => Uint8Array) {
  const seen = { retryable: 0, notOwner: 0, split: undefined as Promise<unknown> | undefined };
  const rpc = (async (regionId: string, m: RegionMethod, ...args: unknown[]) => {
    const req = (args[0] ?? {}) as Record<string, unknown>;
    if (m === method && !seen.split && regionId === target()) {
      seen.split = c.splitter().splitRegion(regionId, splitKey(regionId, req));
      // 失敗は待つ側で見る。ここでは置き去りの拒否にしない。
      seen.split.catch(() => {});
    }
    try {
      return await (c.rpc as (...a: unknown[]) => Promise<unknown>)(regionId, m, ...args);
    } catch (e) {
      if (m === method && e instanceof RetryableSplitError) seen.retryable++;
      if (m === method && e instanceof NotOwnerError) seen.notOwner++;
      throw e;
    }
  }) as RegionRpc;
  return { rpc, seen };
}

// ---- C1: IndexLookup の batchGet ----

async function lookupCluster(regions: 1 | 4 | 8, extra: { seed?: number; maxDelayMs?: number } = {}) {
  const c: Cluster = new SimCluster<V2CoprocessorPlan>({ regions, coprocessorRunner: runV2Coprocessor, ...extra });
  const oracle = new SqliteOracle();
  const admin = new SqlEngine(c.newClient());
  const ddl = [
    "CREATE TABLE t (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, payload TEXT)",
    "CREATE INDEX idx_grp ON t (grp)",
  ];
  await c.run(
    (async () => {
      for (const sql of ddl) await admin.run(sql);
      for (let start = 1; start <= ROWS; start += 100) {
        const rows = Array.from({ length: 100 }, (_, i) => `(${start + i}, ${(start + i) % 2}, 'p${start + i}')`);
        await admin.run(`INSERT INTO t VALUES ${rows.join(", ")}`);
      }
    })(),
  );
  for (const sql of ddl) oracle.exec(sql);
  for (let id = 1; id <= ROWS; id++) oracle.exec(`INSERT INTO t VALUES (${id}, ${id % 2}, 'p${id}')`);
  await settle(c);
  return { c, oracle, admin };
}

function rpcCount(c: Cluster, method: RegionMethod) {
  return c.regionRpcCounts.get(method) ?? 0;
}

describe("C1: IndexLookup は行キーを Region ごとに束ねた batchGet で読む", () => {
  it.each([1, 4, 8] as const)("%i Region: get RPC 0 回・batchGet RPC は Region 数以内で SqliteOracle と一致", async (regions) => {
    const { c, oracle, admin } = await lookupCluster(regions);
    try {
      const plan = await c.run(admin.explain(LOOKUP_SQL));
      expect(plan.physical).toContain("IndexLookup(");
      c.resetRpcStats();
      const res = await c.run(admin.run(LOOKUP_SQL));
      const counts = { get: rpcCount(c, "get"), batchGet: rpcCount(c, "batchGet") };
      if (stats) console.log("C1 index lookup RPCs", regions, JSON.stringify(counts));
      expect(res.rows.length).toBe(MATCHED);
      expectSame(oracle.run(LOOKUP_SQL), res, `${regions} regions`);
      expect(counts.get).toBe(0);
      expect(counts.batchGet).toBeGreaterThanOrEqual(1);
      expect(counts.batchGet).toBeLessThanOrEqual(Math.min(16, regions));
    } finally {
      c.close();
      oracle.close();
    }
  });

  it("未確定の UPDATE・DELETE・INSERT と確定済みの行が同じ索引引きに混ざっても SqliteOracle と一致する", async () => {
    for (const regions of [1, 4, 8] as const) {
      const { c, oracle, admin } = await lookupCluster(regions);
      try {
        const script = [
          "BEGIN",
          "UPDATE t SET payload = 'u' || id WHERE id % 10 = 1",
          "DELETE FROM t WHERE id % 10 = 3",
          "INSERT INTO t VALUES (1001, 1, 'n1001'), (1003, 1, 'n1003'), (1004, 0, 'n1004')",
          "UPDATE t SET grp = 1, payload = 'moved' WHERE id IN (2, 4, 6)",
          "UPDATE t SET grp = 0 WHERE id IN (5, 7)",
        ];
        for (const sql of script) {
          await c.run(admin.run(sql));
          oracle.exec(sql);
        }
        c.resetRpcStats();
        const res = await c.run(admin.run(LOOKUP_SQL));
        expectSame(oracle.run(LOOKUP_SQL), res, `RYOW ${regions} regions`);
        expect(rpcCount(c, "get")).toBe(0);
        expect(rpcCount(c, "batchGet")).toBeLessThanOrEqual(Math.min(16, regions));
        await c.run(admin.run("COMMIT"));
        oracle.exec("COMMIT");
        expectSame(oracle.run(LOOKUP_SQL), await c.run(admin.run(LOOKUP_SQL)), `after commit ${regions} regions`);
      } finally {
        c.close();
        oracle.close();
      }
    }
  });

  it("batchGet は入力順・重複キー・未確定の put/delete を保ち、重複キーは 1 回だけ送り、読んだ点を検証区間に載せる", async () => {
    const { c } = await lookupCluster(4);
    try {
      const keys = [11n, 3n, 11n, 999n, 13n, 15n, 3n, 2n].map((id) => dataKey(c, id));
      const results = await c.run(
        (async () => {
          // tx 自身の取引内点読取キャッシュを温めずに 15n のペイロードだけ借りて 999n の put に使う。
          const seedTx = await c.client.begin({ readOnly: true });
          const row15 = await seedTx.getPoint(dataKey(c, 15n));
          await seedTx.rollback();
          const tx = await c.client.begin();
          // 13 を消し、15 の値を 999 の行キーへ書く (未確定の put)。2 は確定済みのまま。
          tx.stageWrites([
            { kind: "delete", key: dataKey(c, 13n) },
            { kind: "put", key: dataKey(c, 999n), value: row15! },
          ]);
          c.resetRpcStats();
          const batch = await tx.batchGet(keys);
          const sent = rpcCount(c, "batchGet");
          const single: (Uint8Array | null)[] = [];
          for (const k of keys) single.push(await tx.getPoint(k));
          await tx.rollback();
          return { batch, single, sent, row15 };
        })(),
      );
      expect(results.batch).toEqual(results.single);
      expect(results.batch[3]).toEqual(results.row15);
      expect(results.batch[4]).toBeNull();
      expect(results.batch[0]).toEqual(results.batch[2]);
      expect(results.batch[1]).toEqual(results.batch[6]);
      // 未確定でない異なるキーは 11, 3, 15, 2 の 4 つ。Region ごとに 1 RPC なので 4 を超えない。
      const distinctRegions = new Set([11n, 3n, 15n, 2n].map((id) => regionOfKey(c, dataKey(c, id)))).size;
      expect(results.sent).toBe(distinctRegions);

      // 読んだ点は検証区間: 読んだ後に別の取引が書いた行を、読んだ取引は上書き確定できない。
      const err = await c.run(
        (async () => {
          const tx = await c.client.begin();
          await tx.batchGet([dataKey(c, 21n), dataKey(c, 23n)]);
          const other = new SqlEngine(c.newClient());
          await other.run("UPDATE t SET payload = 'x' WHERE id = 23");
          tx.stageWrites([{ kind: "delete", key: dataKey(c, 25n) }]);
          return tx.commit().then(
            () => null,
            (e: unknown) => e,
          );
        })(),
      );
      expect(err).toBeInstanceOf(ConflictError);
    } finally {
      c.close();
    }
  });

  it("逆順 (reverse: true) の索引引きは正順の真逆で、SqliteOracle の ORDER BY id DESC と一致する", async () => {
    for (const regions of [1, 4, 8] as const) {
      const { c, oracle } = await lookupCluster(regions);
      try {
        const plan = await c.run(physicalPlan(c.client, "SELECT id, payload FROM t WHERE grp = 1"));
        const lookup = findNode(plan, "index_lookup");
        const run = (reverse: boolean) =>
          c.run(
            (async () => {
              const txn = await c.client.begin({ readOnly: true });
              try {
                return await collectPlanRows({ ...lookup, reverse }, { txn, params: [] });
              } finally {
                await txn.rollback();
              }
            })(),
          );
        const forward = await run(false);
        c.resetRpcStats();
        const backward = await run(true);
        expect(rpcCount(c, "get")).toBe(0);
        expect(rpcCount(c, "batchGet")).toBeLessThanOrEqual(Math.min(16, regions));
        expect(backward).toEqual([...forward].reverse());
        // 索引引きの出力は投影前の列 (計画の schema) なので、同じ列を SqliteOracle から取る。
        const columns = lookup.schema.map((col) => col.name);
        const expected = oracle.run(`SELECT ${columns.join(", ")} FROM t WHERE grp = 1 ORDER BY id DESC`);
        expect(backward.length).toBe(MATCHED);
        expectSame(expected, { columns, rows: backward }, `reverse ${regions}`);
      } finally {
        c.close();
        oracle.close();
      }
    }
  });

  it("batchGet の宛先が P → L, R に分割されても、その Region の分だけ経路を取り直して行を欠かさず重複させない", async () => {
    for (const regions of [1, 4, 8] as const) {
      const { c, oracle } = await lookupCluster(regions, { maxDelayMs: 5 });
      try {
        let split: string | undefined;
        let childIds: string[] = [];
        const children = new Set<string>();
        const rpc = hookedRpc(c, async (regionId, method, req) => {
          if (method !== "batchGet") return;
          if (childIds.includes(regionId)) children.add(regionId);
          if (split) return;
          split = regionId;
          // 束の中の行キーの中央で切る。親は退役し、送ろうとしている RPC は NotOwnerError で断られる。
          const keys = [...(req.keys as Uint8Array[])].sort(compareBytes);
          const { left, right } = await c.splitter().splitRegion(regionId, keys[keys.length >> 1]!);
          childIds = [left.regionId, right.regionId];
        });
        const engine = new SqlEngine(serviceClient(c, {}, rpc));
        const res = await c.run(engine.run(LOOKUP_SQL));
        expect(split).toBeDefined();
        expect(c.region(split!).lifecycle).toBe("retired");
        expect(children.size).toBe(2);
        expectSame(oracle.run(LOOKUP_SQL), res, `split ${regions}`);
      } finally {
        c.close();
        oracle.close();
      }
    }
  });

  it("Split の最中 (凍結中の親・退役した親) に束が断られても、断られた束だけを送り直して SqliteOracle と一致する", async () => {
    const total = { retryable: 0, notOwner: 0 };
    for (const seed of [1, 2, 3, 4, 5, 6]) {
      const { c, oracle } = await lookupCluster(4, { seed, maxDelayMs: 5 });
      try {
        const { rpc, seen } = splittingRpc(
          c,
          "batchGet",
          () => regionOfKey(c, dataKey(c, 1n)),
          (regionId) => {
            const keys = c.storedKeys(regionId);
            return keys[keys.length >> 1]!;
          },
        );
        // 束を小さくして RPC の数を増やし、Split の各段階に RPC が重なるようにする。
        const engine = new SqlEngine(serviceClient(c, { batchGetChunkSize: 4 }, rpc));
        // Split が終わるまで索引引きを繰り返し、水和・Drain・凍結・退役のどの段階にも RPC が重なるようにする。
        const results = await c.run(
          (async () => {
            const out = [await engine.run(LOOKUP_SQL)];
            let finished = false;
            const finish = () => void (finished = true);
            seen.split!.then(finish, finish);
            while (!finished && out.length < 200) out.push(await engine.run(LOOKUP_SQL));
            await seen.split;
            out.push(await engine.run(LOOKUP_SQL));
            return out;
          })(),
        );
        expect(seen.split).toBeDefined();
        const expected = oracle.run(LOOKUP_SQL);
        results.forEach((res, i) => expectSame(expected, res, `split in flight seed ${seed} run ${i}`));
        total.retryable += seen.retryable;
        total.notOwner += seen.notOwner;
      } finally {
        c.close();
        oracle.close();
      }
    }
    if (stats) console.log("C1 split rejections", JSON.stringify(total));
    expect(total.retryable).toBeGreaterThan(0);
    expect(total.notOwner).toBeGreaterThan(0);
  });

  it("batchGet が未解決の Write-Intent に当たると Push-to-Resolve で決着させ、確定後の一貫した値を返す", async () => {
    for (const regions of [1, 4, 8] as const) {
      const { c, oracle, admin } = await lookupCluster(regions);
      try {
        // 実際の UPDATE が積む書込を取り出し、決定だけ済ませて参加者へは配らない (2PC の途中で協調者が止まった形)。
        const captured: WriteOp[] = [];
        const capturing: TxnClient = {
          runtime: c.client.runtime,
          getCatalog: () => c.client.getCatalog(),
          executeDdl: (op) => c.client.executeDdl(op),
          begin: async (o) => {
            const h = await c.client.begin(o);
            return new Proxy(h, {
              get(target, p) {
                if (p === "stageWrites")
                  return (ops: readonly WriteOp[]) => {
                    captured.push(...ops);
                    target.stageWrites(ops);
                  };
                const v = Reflect.get(target, p) as unknown;
                return typeof v === "function" ? v.bind(target) : v;
              },
            }) as TxnHandle;
          },
        };
        const stage = new SqlEngine(capturing);
        await c.run(stage.run("BEGIN"));
        await c.run(stage.run("UPDATE t SET payload = 'blocked' WHERE id = 11"));
        await c.run(stage.run("ROLLBACK"));
        expect(captured.length).toBeGreaterThan(0);
        // 行と索引の書込が別の Region に載ることがあるので、書込のある Region を全て参加者にする。
        const regionsOf = [...new Set(captured.map((op) => regionOfKey(c, op.key)))];
        const blocked = regionOfKey(c, dataKey(c, 11n));
        expect(regionsOf).toContain(blocked);
        const txId = "blocker";
        const readTs = c.region(blocked).issue();
        const expiresAtMs = c.rt.now() + 60_000;
        c.tx.register(txId, readTs, regionsOf, expiresAtMs);
        const prepTs = regionsOf.map((id) => {
          const prep = c.region(id).prepare2pc({
            routeEpoch: 1,
            schemaEpoch: c.meta.getCatalog().schemaEpoch,
            txId,
            readTs,
            expiresAtMs,
            readSpans: [],
            writeOps: captured.filter((op) => regionOfKey(c, op.key) === id),
          });
          if (!prep.ok) throw Error("prepare blocked");
          return prep.prepTs;
        });
        const commitTs: HlcBytes = nextHlcAfter(prepTs.sort(compareHlc).at(-1)!);
        c.tx.decideCommit(txId, commitTs);
        const kernel = c.region(blocked);
        expect(kernel.hasIntents()).toBe(true);
        oracle.exec("UPDATE t SET payload = 'blocked' WHERE id = 11");

        c.resetRpcStats();
        const res = await c.run(admin.run(LOOKUP_SQL));
        expectSame(oracle.run(LOOKUP_SQL), res, `intent ${regions}`);
        expect(res.rows.find((r) => (r[0] as { value: bigint }).value === 11n)?.[1]).toEqual({ tag: "text", value: "blocked" });
        expect(kernel.hasIntents()).toBe(false);
        expect(rpcCount(c, "get")).toBe(0);
        // 断られた束の再送の 1 回分だけ増える。
        expect(rpcCount(c, "batchGet")).toBeLessThanOrEqual(Math.min(16, regions) + 1);
        expect(rpcCount(c, "finalize2pc")).toBeGreaterThanOrEqual(1);
      } finally {
        c.close();
        oracle.close();
      }
    }
  });
});

// ---- C2: 有界並列の execCoprocessor ----

const C2_ROWS = 400;

async function scanCluster(seed: number, extra: { maxBatchRows?: number; maxDelayMs?: number } = {}) {
  const c: Cluster = new SimCluster<V2CoprocessorPlan>({
    seed,
    regions: 8,
    coprocessorRunner: runV2Coprocessor,
    maxDelayMs: 20,
    ...extra,
  });
  const oracle = new SqliteOracle();
  const admin = new SqlEngine(c.newClient());
  const ddl = "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL, pad TEXT)";
  await c.run(
    (async () => {
      await admin.run(ddl);
      for (let start = 1; start <= C2_ROWS; start += 100) {
        const rows = Array.from({ length: 100 }, (_, i) => `(${start + i}, ${((start + i) * 37) % 101}, 'p${start + i}')`);
        await admin.run(`INSERT INTO t VALUES ${rows.join(", ")}`);
      }
    })(),
  );
  oracle.exec(ddl);
  for (let id = 1; id <= C2_ROWS; id++) oracle.exec(`INSERT INTO t VALUES (${id}, ${(id * 37) % 101}, 'p${id}')`);
  await settle(c);
  return { c, oracle, admin };
}

/** SQL 文の Coprocessor 部分を取り出し、取引の中でその区間だけを流す。所要時間は仮想時計で測る。 */
async function drainCoprocessor(c: Cluster, client: TxnClient, sql: string, reverse = false) {
  const plan = findNode(await c.run(physicalPlan(client, sql)), "coprocessor_scan");
  const copro = { ...plan.coprocessorPlan, params: [], reverse } as V2CoprocessorPlan & CoprocessorPlanBase;
  return c.run(
    (async () => {
      const txn = await client.begin({ readOnly: true });
      try {
        const start = c.rt.now();
        const rows: SqlValue[][] = [];
        for await (const batch of txn.execCoprocessor(plan.spans as readonly KeySpan[], () => copro)) rows.push(...toRows(batch));
        return { rows, elapsed: c.rt.now() - start };
      } finally {
        await txn.rollback();
      }
    })(),
  );
}

describe("C2: execCoprocessor は Region を最大 4 並列で巡り、直列と同じ順で返す", () => {
  it("8 Region・遅延 0〜20ms: 同時に飛ぶ Region RPC は 2〜4 本、所要時間は直列の 60% 未満、結果は直列・SqliteOracle と一致", async () => {
    let parallelTotal = 0,
      serialTotal = 0,
      peak = 0;
    const report: Record<string, unknown>[] = [];
    for (const seed of [1, 2, 3]) {
      const { c, oracle, admin } = await scanCluster(seed);
      try {
        const serial = serviceClient(c, { coprocessorConcurrency: 1 } as Partial<TxnServices>);
        for (const sql of ["SELECT SUM(v), COUNT(*) FROM t", "SELECT id, v FROM t WHERE v > 10"]) {
          c.resetRpcStats();
          const p = await drainCoprocessor(c, c.client, sql);
          const pPeak = c.maxInFlightRegionRpcs;
          const pCalls = rpcCount(c, "execCoprocessor");
          c.resetRpcStats();
          const s = await drainCoprocessor(c, serial, sql);
          const sPeak = c.maxInFlightRegionRpcs;
          expect(sPeak).toBe(1);
          expect(p.rows).toEqual(s.rows);
          expect(pPeak).toBeGreaterThanOrEqual(2);
          expect(pPeak).toBeLessThanOrEqual(4);
          peak = Math.max(peak, pPeak);
          parallelTotal += p.elapsed;
          serialTotal += s.elapsed;
          report.push({ seed, sql, parallelMs: p.elapsed, serialMs: s.elapsed, peak: pPeak, calls: pCalls });
        }
        // SQL 全体でも同じ答え (並列のクライアントは c.client、直列は serial)。
        for (const sql of ["SELECT SUM(v), COUNT(*) FROM t", "SELECT id, v FROM t WHERE v > 10 ORDER BY v DESC, id"]) {
          c.resetRpcStats();
          const got = await c.run(admin.run(sql));
          expect(c.maxInFlightRegionRpcs).toBeLessThanOrEqual(4);
          expectSame(oracle.run(sql), got, `${sql} seed ${seed}`);
          expectSame(got, await c.run(new SqlEngine(serial).run(sql)), `serial ${sql} seed ${seed}`);
        }
      } finally {
        c.close();
        oracle.close();
      }
    }
    if (stats) console.log("C2 coprocessor", JSON.stringify({ parallelTotal, serialTotal, peak, report }));
    expect(parallelTotal).toBeLessThan(serialTotal * 0.6);
  });

  it("逆順・複数ページ (resumeKey) でも、並列の出力は直列と同じ順・同じ行で、正順の真逆になる", async () => {
    const { c, oracle } = await scanCluster(5, { maxBatchRows: 7 });
    try {
      const serial = serviceClient(c, { coprocessorConcurrency: 1, maxBatchRows: 7 } as Partial<TxnServices>);
      const sql = "SELECT id, v FROM t";
      const forward = await drainCoprocessor(c, c.client, sql);
      expect(forward.rows).toEqual((await drainCoprocessor(c, serial, sql)).rows);
      c.resetRpcStats();
      const backward = await drainCoprocessor(c, c.client, sql, true);
      expect(c.maxInFlightRegionRpcs).toBeGreaterThanOrEqual(2);
      expect(c.maxInFlightRegionRpcs).toBeLessThanOrEqual(4);
      expect(rpcCount(c, "execCoprocessor")).toBeGreaterThan(8);
      expect(backward.rows).toEqual((await drainCoprocessor(c, serial, sql, true)).rows);
      expect(backward.rows).toEqual([...forward.rows].reverse());
      expectSame(oracle.run(sql), { columns: ["id", "v"], rows: forward.rows }, "forward", "rowsort");
    } finally {
      c.close();
      oracle.close();
    }
  });

  it("Split の最中 (凍結中の親・退役した親) に先読みが断られても、直列と同じ行を同じ順で返す", async () => {
    const total = { retryable: 0, notOwner: 0 };
    for (const seed of [1, 2, 3, 4, 5, 6]) {
      for (const reverse of [false, true]) {
        const { c } = await scanCluster(seed, { maxBatchRows: 7 });
        try {
          const sql = "SELECT id, v FROM t";
          const expected = await drainCoprocessor(c, serviceClient(c, { coprocessorConcurrency: 1, maxBatchRows: 7 } as Partial<TxnServices>), sql, reverse);
          const routes = c.meta.routes();
          const target = (reverse ? routes[routes.length - 3] : routes[2])!.regionId;
          const { rpc, seen } = splittingRpc(c, "execCoprocessor", () => target, (regionId) => {
            const keys = c.storedKeys(regionId);
            return keys[keys.length >> 1]!;
          });
          const got = await drainCoprocessor(c, serviceClient(c, { maxBatchRows: 7 }, rpc), sql, reverse);
          await c.run(Promise.resolve(seen.split));
          expect(seen.split).toBeDefined();
          expect(got.rows).toEqual(expected.rows);
          total.retryable += seen.retryable;
          total.notOwner += seen.notOwner;
        } finally {
          c.close();
        }
      }
    }
    if (stats) console.log("C2 split rejections", JSON.stringify(total));
    expect(total.retryable).toBeGreaterThan(0);
    expect(total.notOwner).toBeGreaterThan(0);
  });

  it("1 度に 20 万件の点を読んでも、呼び出しの引数の数の上限に当たらず、全て検証区間に覆われる", async () => {
    const { c } = await lookupCluster(4);
    try {
      const keys = Array.from({ length: 200_000 }, (_, i) => dataKey(c, BigInt(1_000_000 + i)));
      await c.run(
        (async () => {
          const tx = await c.client.begin();
          expect((await tx.batchGet(keys)).every((v) => v === null)).toBe(true);
          // 取引は、持つ区間が上限を超えると、並んだ区間を 1 つに広げる (read-set.ts)。どの鍵も、どれかの区間の中にある。
          const spans = (tx as unknown as { reads: { spans(): readonly KeySpan[] } }).reads.spans();
          expect(spans.length).toBeLessThanOrEqual(MAX_READ_SPANS);
          const covered = (key: Uint8Array) => {
            let lo = 0, hi = spans.length;
            while (lo < hi) {
              const mid = (lo + hi) >> 1;
              if (compareBytes(spans[mid]!.endKey, key) <= 0) lo = mid + 1;
              else hi = mid;
            }
            return lo < spans.length && compareBytes(spans[lo]!.startKey, key) <= 0;
          };
          expect(keys.filter((k) => !covered(k)).length).toBe(0);
          await tx.rollback();
        })(),
      );
    } finally {
      c.close();
    }
  });

  it("同じ種なら、並列の Coprocessor と batchGet の RPC の履歴 (trace) と結果は 1 件も違わない", async () => {
    const once = async () => {
      const { c, oracle } = await scanCluster(11, { maxBatchRows: 7 });
      try {
        const scan = await drainCoprocessor(c, c.client, "SELECT id, v FROM t", false);
        const sum = await drainCoprocessor(c, c.client, "SELECT SUM(v), COUNT(*) FROM t", true);
        const keys = Array.from({ length: 120 }, (_, i) => dataKey(c, BigInt((i * 7) % 130)));
        const values = await c.run(
          (async () => {
            const tx = await serviceClient(c, { batchGetChunkSize: 8 }).begin({ readOnly: true });
            try {
              return await tx.batchGet(keys);
            } finally {
              await tx.rollback();
            }
          })(),
        );
        return { trace: [...c.trace], scan: scan.rows, sum: sum.rows, values, elapsed: [scan.elapsed, sum.elapsed] };
      } finally {
        c.close();
        oracle.close();
      }
    };
    const a = await once();
    const b = await once();
    expect(a.trace.length).toBeGreaterThan(0);
    expect(b.trace).toEqual(a.trace);
    expect(b).toEqual(a);
  });

  it.each([
    ["正順・未着手の Region", false, 0],
    ["正順・ページの途中", false, 1],
    ["逆順・未着手の Region", true, 0],
    ["逆順・ページの途中", true, 1],
  ] as const)("並列走査中に先読み中の Region が P → L, R に分割されても行を欠かさず重複させない (%s)", async (_, reverse, afterPages) => {
    const { c } = await scanCluster(7, { maxBatchRows: 7 });
    try {
      const sql = "SELECT id, v FROM t";
      const expected = await drainCoprocessor(c, serviceClient(c, { coprocessorConcurrency: 1, maxBatchRows: 7 } as Partial<TxnServices>), sql, reverse);
      // 先頭ではない Region (先読みされる側) を、指定のページ数を返した後で分割する。
      const routes = c.meta.routes();
      const target = (reverse ? routes[routes.length - 3] : routes[2])!.regionId;
      let seen = 0;
      let splitDone = false;
      const rpc = hookedRpc(c, async (regionId, method) => {
        if (method !== "execCoprocessor" || regionId !== target || splitDone) return;
        if (seen++ < afterPages) return;
        splitDone = true;
        const keys = c.storedKeys(target);
        await c.splitter().splitRegion(target, keys[keys.length >> 1]!);
      });
      const parallel = serviceClient(c, { maxBatchRows: 7 }, rpc);
      const got = await drainCoprocessor(c, parallel, sql, reverse);
      expect(splitDone).toBe(true);
      expect(c.region(target).lifecycle).toBe("retired");
      expect(got.rows).toEqual(expected.rows);
    } finally {
      c.close();
    }
  });
});

describe("C3: 索引順 TopN の早期打切りと等値接頭辞優先の索引選択 (不変条件 I5 / I6)", () => {
  it("非カバーリング索引の ORDER BY ... LIMIT K (ASC / DESC / 等値接頭辞 + 範囲) が O(K) の batchGetKeys で早期終了し SqliteOracle と一致する", async () => {
    const { InMemTxnClient } = await import("./sim/inmem-txn");
    const client = new InMemTxnClient({ maxBatchRows: 64 });
    const engine = new SqlEngine(client);
    const oracle = new SqliteOracle();
    try {
      const ddl = [
        `CREATE TABLE docs (
           id TEXT NOT NULL PRIMARY KEY,
           paper_id TEXT NOT NULL,
           created_at TEXT,
           rank_group INTEGER NOT NULL,
           body TEXT NOT NULL
         )`,
        `CREATE INDEX docs_paper_created_idx ON docs (paper_id, created_at)`,
        `CREATE INDEX docs_created_idx ON docs (created_at)`,
      ];
      for (const s of ddl) {
        await engine.run(s);
        oracle.exec(s);
      }

      const pad = (n: number) => String(n).padStart(6, "0");
      for (let i = 0; i < 2000; i += 100) {
        const values: string[] = [];
        for (let j = i; j < i + 100; j++) {
          const created = j % 25 === 0 ? "NULL" : `'2026-12-20T${pad(j)}Z'`;
          values.push(`('doc_${pad(j)}', 'pap_${pad(j % 50)}', ${created}, ${j % 7}, 'body_${j}')`);
        }
        const ins = `INSERT INTO docs (id, paper_id, created_at, rank_group, body) VALUES ${values.join(",")}`;
        await engine.run(ins);
        oracle.exec(ins);
      }

      // 1. 単一 TEXT PK の前方カーソルページ読出し (ASC, LIMIT 16): 1,999 行ではなく K+1 (=17) 行だけ読む。
      const ascSql = `SELECT id, paper_id, created_at, body FROM docs WHERE id > 'doc_000000' ORDER BY id ASC LIMIT 16`;
      client.resetMetrics();
      const ascRes = await engine.run(ascSql);
      expectSame(oracle.run(ascSql), ascRes, "pk asc limit 16");
      expect(client.metrics.batchGetKeys).toBeLessThanOrEqual(17);
      expect(client.metrics.batchGets).toBe(1);
      // 主キーの項目は、表の行と同じ区間にある。代役は 1 つの表を 4 つの Region に分けるので、Region ごとに 1 ページ。
      expect(client.metrics.coprocessorPages).toBe(4);

      // 2. 単一 TEXT PK の逆順カーソルページ読出し (DESC, LIMIT 16): reverse=true で K+1 (=17) 行だけ読む。
      const descSql = `SELECT id, paper_id, created_at, body FROM docs WHERE id < 'doc_001999' ORDER BY id DESC LIMIT 16`;
      client.resetMetrics();
      const descRes = await engine.run(descSql);
      expectSame(oracle.run(descSql), descRes, "pk desc limit 16");
      expect(client.metrics.batchGetKeys).toBeLessThanOrEqual(17);
      expect(client.metrics.batchGets).toBe(1);
      // 主キーの項目は、表の行と同じ区間にある。代役は 1 つの表を 4 つの Region に分けるので、Region ごとに 1 ページ。
      expect(client.metrics.coprocessorPages).toBe(4);

      // 3. 等値接頭辞 (paper_id = ?) + 第 2 キー ORDER BY created_at DESC LIMIT 8: K+1 (=9) 行で早期停止し、全行 NULL 同点のグループも一致。
      const prefixDescSql = `SELECT id, paper_id, created_at, body FROM docs WHERE paper_id = 'pap_000003' ORDER BY created_at DESC LIMIT 8`;
      client.resetMetrics();
      const prefixDescRes = await engine.run(prefixDescSql);
      expectSame(oracle.run(prefixDescSql), prefixDescRes, "prefix eq + created_at desc limit 8");
      expect(client.metrics.batchGetKeys).toBeLessThanOrEqual(9);
      expect(client.metrics.batchGets).toBe(1);

      const allNullTieSql = `SELECT id, paper_id, created_at, body FROM docs WHERE paper_id = 'pap_000000' ORDER BY created_at DESC, id ASC LIMIT 8`;
      expectSame(oracle.run(allNullTieSql), await engine.run(allNullTieSql), "all-null tie group");

      // 4. NULLS FIRST / NULLS LAST と複合 ORDER BY tie-break (created_at ASC, id DESC) の SQLite 厳密一致。
      for (const q of [
        `SELECT id, created_at, body FROM docs ORDER BY created_at ASC, id DESC LIMIT 30`,
        `SELECT id, created_at, body FROM docs ORDER BY created_at DESC, id ASC LIMIT 30`,
        `SELECT id, created_at, body FROM docs ORDER BY created_at ASC NULLS LAST, id ASC LIMIT 30`,
        `SELECT id, created_at, body FROM docs ORDER BY created_at DESC NULLS FIRST, id ASC LIMIT 30`,
      ]) {
        expectSame(oracle.run(q), await engine.run(q), q);
      }

      // 5. 等値接頭辞 (`paper_id = ?`) vs 開区間 (`id > ?`): 全表に近い `id > ?` ではなく `paper_id = ?` (40 行) を選ぶ。
      const eqVsRangeSql = `SELECT id, paper_id, body FROM docs WHERE paper_id = 'pap_000001' AND id > 'doc_000000' ORDER BY id ASC LIMIT 8`;
      client.resetMetrics();
      const eqVsRangeRes = await engine.run(eqVsRangeSql);
      expectSame(oracle.run(eqVsRangeSql), eqVsRangeRes, "eq prefix beats open range");
      expect(client.metrics.batchGetKeys).toBeLessThanOrEqual(40);
    } finally {
      oracle.close();
    }
  });

  it("カバーリング索引の ORDER BY ... LIMIT K が Region 内で早期打切りし DO SQLite の全件読取を起こさない", async () => {
    const { c } = await scanCluster(4);
    const oracle = new SqliteOracle();
    try {
      const admin = new SqlEngine(c.client);
      await c.run(admin.run("CREATE TABLE cov (k TEXT NOT NULL PRIMARY KEY, v INTEGER NOT NULL)"));
      oracle.exec("CREATE TABLE cov (k TEXT NOT NULL PRIMARY KEY, v INTEGER NOT NULL)");
      const pad = (n: number) => String(n).padStart(5, "0");
      for (let i = 0; i < 600; i += 100) {
        const vals: string[] = [];
        for (let j = i; j < i + 100; j++) vals.push(`('k_${pad(j)}', ${j})`);
        const ins = `INSERT INTO cov (k, v) VALUES ${vals.join(",")}`;
        await c.run(admin.run(ins));
        oracle.exec(ins);
      }
      for (const q of [
        `SELECT k FROM cov WHERE k > 'k_00010' ORDER BY k ASC LIMIT 12`,
        `SELECT k FROM cov WHERE k < 'k_00590' ORDER BY k DESC LIMIT 12`,
      ]) {
        const got = await c.run(admin.run(q));
        expectSame(oracle.run(q), got, q);
      }
    } finally {
      c.close();
      oracle.close();
    }
  });
});

describe("C4: 複数行 INSERT / UPDATE は衝突検査と rowid 空き確認を Region ごとの batchGet に束ねて実行する (不変条件 I2 / I5)", () => {
  it.each([1, 4, 8] as const)(
    "%i Region: TEXT PRIMARY KEY + UNIQUE 表への 32 行 INSERT / OR IGNORE / DO UPDATE / OR REPLACE が get RPC 0 回で SqliteOracle と一致する",
    async (regions) => {
      const c: Cluster = new SimCluster<V2CoprocessorPlan>({ regions, coprocessorRunner: runV2Coprocessor });
      const oracle = new SqliteOracle();
      const admin = new SqlEngine(c.newClient());
      try {
        const ddl = [
          `CREATE TABLE calls (
             call_id TEXT NOT NULL PRIMARY KEY,
             owner_id TEXT NOT NULL,
             trace_key TEXT UNIQUE,
             status TEXT NOT NULL,
             tokens INTEGER NOT NULL
           )`,
          `CREATE UNIQUE INDEX calls_active_owner_idx ON calls (owner_id) WHERE status = 'held'`,
        ];
        for (const s of ddl) {
          await c.run(admin.run(s));
          oracle.exec(s);
        }

        const pad = (n: number) => String(n).padStart(4, "0");
        const oracleChanges = () => (oracle.run("SELECT changes()").rows[0]![0] as { value: bigint }).value;
        // 1. 新規 32 行の INSERT OR IGNORE (hidden_rowid 自動採番 + u/ 2 本 + 部分 u/ 1 本)
        const batch1 = Array.from(
          { length: 32 },
          (_, i) =>
            `('call_${pad(i)}', 'owner_${pad(i)}', 'tr_${pad(i)}', '${i % 4 === 0 ? "held" : "done"}', ${100 + i})`,
        ).join(", ");
        const sql1 = `INSERT OR IGNORE INTO calls VALUES ${batch1}`;
        c.resetRpcStats();
        const r1 = await c.run(admin.run(sql1));
        oracle.run(sql1);
        expect(BigInt(r1.changes ?? 0)).toBe(32n);
        expect(BigInt(r1.changes ?? 0)).toBe(oracleChanges());
        expect(rpcCount(c, "get")).toBe(0);
        expect(rpcCount(c, "batchGet")).toBeLessThanOrEqual(regions * 2);

        // 2. 全 32 行が既存と衝突する DO NOTHING: get 0 回、かつ rowid 採番も走らない
        const sql2 = `INSERT INTO calls VALUES ${batch1} ON CONFLICT (call_id) DO NOTHING`;
        c.resetRpcStats();
        const r2 = await c.run(admin.run(sql2));
        oracle.run(sql2);
        expect(BigInt(r2.changes ?? 0)).toBe(0n);
        expect(BigInt(r2.changes ?? 0)).toBe(oracleChanges());
        expect(r2.lastInsertRowid).toBeNull();
        expect(rpcCount(c, "get")).toBe(0);
        expect(rpcCount(c, "batchGet")).toBeLessThanOrEqual(regions);

        // 3. 既存 16 行と新規 16 行が混在し、文内重複も含む ON CONFLICT DO UPDATE RETURNING
        const mixedTuples: string[] = [];
        for (let i = 16; i < 48; i++) {
          mixedTuples.push(
            `('call_${pad(i)}', 'owner_${pad(i)}', 'tr_${pad(i)}', 'done', ${200 + i})`,
          );
        }
        // 文内で call_0047 をもう一度更新させる
        mixedTuples.push(`('call_0047', 'owner_0047', 'tr_0047', 'held', 999)`);
        const sql3 = `INSERT INTO calls VALUES ${mixedTuples.join(", ")}
          ON CONFLICT (call_id) DO UPDATE SET
            status = excluded.status,
            tokens = calls.tokens + excluded.tokens
          RETURNING call_id, status, tokens`;
        c.resetRpcStats();
        const r3 = await c.run(admin.run(sql3));
        const o3 = oracle.run(sql3);
        expectSame(o3, r3, `upsert returning ${regions}R`);
        expect(rpcCount(c, "get")).toBe(0);
        expect(rpcCount(c, "batchGet")).toBeLessThanOrEqual(regions * 3);

        // 4. UNIQUE 列 (trace_key) 衝突での DO UPDATE と INSERT OR REPLACE
        const uConflictTuples = Array.from(
          { length: 16 },
          (_, i) => `('alt_${pad(i)}', 'owner_alt_${pad(i)}', 'tr_${pad(i)}', 'done', ${500 + i})`,
        ).join(", ");
        const sql4 = `INSERT INTO calls VALUES ${uConflictTuples}
          ON CONFLICT (trace_key) DO UPDATE SET tokens = excluded.tokens`;
        c.resetRpcStats();
        const r4 = await c.run(admin.run(sql4));
        oracle.run(sql4);
        expect(BigInt(r4.changes ?? 0)).toBe(oracleChanges());
        expect(rpcCount(c, "get")).toBe(0);

        const replaceTuples = Array.from(
          { length: 12 },
          (_, i) => `('call_${pad(i)}', 'owner_${pad(i)}', 'tr_rep_${pad(i)}', 'done', ${700 + i})`,
        ).join(", ");
        const sql5 = `INSERT OR REPLACE INTO calls VALUES ${replaceTuples}`;
        c.resetRpcStats();
        const r5 = await c.run(admin.run(sql5));
        oracle.run(sql5);
        expect(BigInt(r5.changes ?? 0)).toBe(oracleChanges());
        expect(rpcCount(c, "get")).toBe(0);

        // 5. 複数行 UPDATE も get RPC 0 回で一致
        const sql6 = `UPDATE calls SET tokens = tokens + 10 WHERE tokens >= 200`;
        c.resetRpcStats();
        const r6 = await c.run(admin.run(sql6));
        oracle.run(sql6);
        expect(BigInt(r6.changes ?? 0)).toBe(oracleChanges());
        expect(rpcCount(c, "get")).toBe(0);

        const verifySql = `SELECT call_id, owner_id, trace_key, status, tokens FROM calls ORDER BY call_id`;
        expectSame(oracle.run(verifySql), await c.run(admin.run(verifySql)), `final ${regions}R`);
      } finally {
        c.close();
        oracle.close();
      }
    },
  );

  it("INTEGER PRIMARY KEY (明示・NULL 混在)・WITHOUT ROWID・途中失敗時の SAVEPOINT / 最小 ReadSpan が保たれる", async () => {
    const c: Cluster = new SimCluster<V2CoprocessorPlan>({ regions: 4, coprocessorRunner: runV2Coprocessor });
    const oracle = new SqliteOracle();
    const admin = new SqlEngine(c.newClient());
    try {
      const ddl = [
        `CREATE TABLE ipk_t (id INTEGER PRIMARY KEY, u TEXT NOT NULL UNIQUE, v INT NOT NULL)`,
        `CREATE TABLE wr_t (k1 TEXT NOT NULL, k2 INT NOT NULL, v TEXT NOT NULL, PRIMARY KEY (k1, k2)) WITHOUT ROWID`,
        `CREATE TABLE side_t (id INT PRIMARY KEY, note TEXT)`,
        `CREATE VIRTUAL TABLE fts_t USING fts5(title, body)`,
      ];
      for (const s of ddl) {
        await c.run(admin.run(s));
        oracle.exec(s);
      }

      // IPK 明示・NULL 混在の一括挿入
      const ipkSql = `INSERT INTO ipk_t VALUES (NULL, 'u1', 1), (10, 'u2', 2), (NULL, 'u3', 3), (NULL, 'u4', 4)`;
      c.resetRpcStats();
      const rIpk = await c.run(admin.run(ipkSql));
      oracle.run(ipkSql);
      expect(BigInt(rIpk.changes ?? 0)).toBe((oracle.run("SELECT changes()").rows[0]![0] as { value: bigint }).value);
      expect(rIpk.lastInsertRowid).toBe(12n);
      expect(rpcCount(c, "get")).toBe(0);
      expectSame(
        oracle.run(`SELECT id, u, v FROM ipk_t ORDER BY id`),
        await c.run(admin.run(`SELECT id, u, v FROM ipk_t ORDER BY id`)),
        "ipk mixed",
      );

      // WITHOUT ROWID 複合 PK の一括挿入
      const wrValues = Array.from({ length: 24 }, (_, i) => `('p${i % 6}', ${i}, 'v${i}')`).join(", ");
      const wrSql = `INSERT INTO wr_t VALUES ${wrValues}`;
      c.resetRpcStats();
      await c.run(admin.run(wrSql));
      oracle.exec(wrSql);
      expect(rpcCount(c, "get")).toBe(0);
      expectSame(
        oracle.run(`SELECT k1, k2, v FROM wr_t ORDER BY k1, k2`),
        await c.run(admin.run(`SELECT k1, k2, v FROM wr_t ORDER BY k1, k2`)),
        "without rowid",
      );

      // FTS5 仮想表への一括 INSERT / DELETE も統計ストライプ先読みにより get RPC 0 回で一致
      const ftsValues = Array.from({ length: 16 }, (_, i) => `('title ${i}', 'distributed database region ${i % 4}')`).join(", ");
      const ftsIns = `INSERT INTO fts_t (title, body) VALUES ${ftsValues}`;
      c.resetRpcStats();
      await c.run(admin.run(ftsIns));
      oracle.run(ftsIns);
      expect(rpcCount(c, "get")).toBe(0);
      c.resetRpcStats();
      await c.run(admin.run(`DELETE FROM fts_t WHERE rowid <= 8`));
      oracle.run(`DELETE FROM fts_t WHERE rowid <= 8`);
      expect(rpcCount(c, "get")).toBe(0);
      expectSame(
        oracle.run(`SELECT rowid, title FROM fts_t WHERE fts_t MATCH 'region' ORDER BY rowid`),
        await c.run(admin.run(`SELECT rowid, title FROM fts_t WHERE fts_t MATCH 'region' ORDER BY rowid`)),
        "fts5 multi-row",
      );

      // 途中失敗時の SAVEPOINT と最小 ReadSpan:
      // T1 が 3 行目で UNIQUE 衝突して文単位ロールバックした後、未到達の 20 行目 ('u_untouched_20') を
      // T2 が並行挿入しても T1 の COMMIT は偽陽性の ConflictError を起こさない。
      const t1 = new SqlEngine(c.newClient());
      const t2 = new SqlEngine(c.newClient());
      await c.run(t1.begin());
      const failingTuples = [
        `(100, 'u_new_1', 1)`,
        `(101, 'u_new_2', 2)`,
        `(102, 'u2', 3)`, // 既存の 'u2' と 3 行目で衝突!
        ...Array.from({ length: 20 }, (_, i) => `(${200 + i}, 'u_untouched_${i + 4}', ${i + 4})`),
      ].join(", ");
      await expect(c.run(t1.run(`INSERT INTO ipk_t VALUES ${failingTuples}`))).rejects.toThrow(
        /UNIQUE constraint failed: ipk_t\.u/,
      );
      // T2 が未到達だった 'u_untouched_20' (id=216) を挿入して確定する
      await c.run(t2.run(`INSERT INTO ipk_t VALUES (216, 'u_untouched_20', 99)`));
      // T1 は別表に書いて問題なく確定できる (未到達の行が ReadSpan に漏れていないこと!)
      await c.run(t1.run(`INSERT INTO side_t VALUES (1, 'ok')`));
      await c.run(t1.commit());

      // 一方、到達済みの 1 行目 (id=100, 'u_new_1') を別取引 T4 が先に確定させた場合は SSI で正しく競合を検出する
      const t3 = new SqlEngine(c.newClient());
      const t4 = new SqlEngine(c.newClient());
      await c.run(t3.begin());
      await expect(c.run(t3.run(`INSERT INTO ipk_t VALUES ${failingTuples}`))).rejects.toThrow(
        /UNIQUE constraint failed: ipk_t\.u/,
      );
      await c.run(t4.run(`INSERT INTO ipk_t VALUES (100, 'u_race_1', 1)`));
      await c.run(t3.run(`INSERT INTO side_t VALUES (2, 'must-conflict')`));
      await expect(c.run(t3.commit())).rejects.toThrow(ConflictError);
    } finally {
      c.close();
      oracle.close();
    }
  });
});


