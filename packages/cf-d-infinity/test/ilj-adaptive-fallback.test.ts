// Bundle D (Audit 1/3) 規則 2 オラクル:
// - P2-2: 外側が大きい IndexLookupJoin で RPC 数が HashJoin と同程度に抑えられ (適応的 Hash-Build 切替)、
//         右表がメモリ予算を超える場合は安全に ILJ ストリーミングへ継続して ResourceLimitError を起こさない。
// - P3-1: pointCache が LRU 退去し、外側 1,024 行超の読取で内側ホットキーが締め出されない (＋ disablePointCache)。
// - P3-5: IN (...) のバイト総量上限を超えたときはスパン展開を抑えて走査にフォールバックし、SQLite と一致する。

import { describe, expect, it } from "vitest";
import { encodeDataRowKey, hashSlotOf } from "../src/codec/key";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { DistributedTxnClient } from "../src/txn/txn-client";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlInt } from "../src/value";
import { SqliteOracle, compareStrictResults } from "./oracle/sqlite-oracle";
import { simSlot } from "./sim/region-cuts";
import { SimCluster } from "./sim/sim-cluster";

const keyOf = (position: number, id: number) => encodeDataRowKey(1, simSlot(position), [sqlInt(BigInt(position)), sqlInt(BigInt(id))]);
const put = (key: Uint8Array, tag: number) => ({ kind: "put" as const, key, value: Uint8Array.of(tag & 0xff) });

describe("Bundle D オラクル (IndexLookupJoin 適応フォールバック・LRU pointCache・IN バイト上限)", () => {
  for (const layout of ["1R", "M1"] as const) {
    it(`P2-2 (${layout}): 外側 6,400 行 × 内側 200 行の IndexLookupJoin が適応的 Hash-Build 切替で RPC 数を抑え SQLite と一致する`, async () => {
      const c = new SimCluster<V2CoprocessorPlan>({
        regions: layout === "1R" ? 1 : 4,
        ...(layout === "M1" ? { splitTables: [1, 2] } : {}),
        coprocessorRunner: runV2Coprocessor,
      });
      const oracle = new SqliteOracle();
      try {
        const ddl = [
          "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, thresh INTEGER)",
          "CREATE TABLE orders (id INTEGER PRIMARY KEY, user_id INTEGER, status TEXT, amt INTEGER)",
          "CREATE INDEX orders_status ON orders (status)",
        ];
        const urows = Array.from({ length: 200 }, (_, i) => `(${i + 1}, 'u${i + 1}', ${(i * 7) % 50})`);
        const N = 8_000;
        const orderBatches: string[] = [];
        for (let i = 0; i < N; i += 500) {
          const rows = Array.from({ length: 500 }, (_, j) => {
            const id = i + j + 1;
            // 一部の行は users に存在しない user_id=999 を持ち、LEFT JOIN の未一致行が切替前後どちらにも出るようにする。
            const uid = id % 41 === 0 ? 999 : 1 + ((id - 1) % 200);
            return `(${id}, ${uid}, '${(id - 1) % 5 === 0 ? "open" : "paid"}', ${(id - 1) % 97})`;
          });
          orderBatches.push(`INSERT INTO orders VALUES ${rows.join(",")}`);
        }
        for (const sql of [...ddl, `INSERT INTO users VALUES ${urows.join(",")}`, ...orderBatches]) {
          oracle.run(sql);
        }

        await c.run(
          (async () => {
            const writer = new SqlEngine(c.client);
            for (const sql of [...ddl, `INSERT INTO users VALUES ${urows.join(",")}`, ...orderBatches]) {
              await writer.run(sql);
            }
            const reader = new SqlEngine(c.newClient());
            const measure = async (sql: string) => {
              const plan = (await reader.explain(sql)).physical;
              c.resetRpcStats();
              const res = await reader.run(sql);
              const total = [...c.regionRpcCounts.values()].reduce((a, b) => a + b, 0);
              return { res, total, plan };
            };

            const sqlIlj =
              "SELECT count(*), sum(o.amt), count(u.name) FROM orders o JOIN users u ON u.id = o.user_id WHERE o.status = 'paid'";
            const sqlHash =
              "SELECT count(*), sum(o.amt), count(u.name) FROM orders o JOIN users u ON u.id + 0 = o.user_id WHERE o.status = 'paid'";
            const sqlLeft =
              "SELECT count(*), sum(o.amt), count(u.name) FROM orders o LEFT JOIN users u ON u.id = o.user_id AND o.amt > u.thresh WHERE o.status = 'paid'";

            const ilj = await measure(sqlIlj);
            const hash = await measure(sqlHash);
            const left = await measure(sqlLeft);

            expect(ilj.plan).toContain("IndexLookupJoin");
            expect(hash.plan).toContain("HashJoin");
            expect(left.plan).toContain("IndexLookupJoin");

            expect(compareStrictResults(oracle.run(sqlIlj), ilj.res).ok).toBe(true);
            expect(compareStrictResults(oracle.run(sqlHash), hash.res).ok).toBe(true);
            expect(compareStrictResults(oracle.run(sqlLeft), left.res).ok).toBe(true);

            // 適応的 Hash-Build 切替後は ILJ の Region RPC 数が HashJoin の 1.5 倍 + 32 以内に収まること。
            // (未修正時は 100 バッチ × 4 Region = 400+ 余剰 batchGet RPC で 3 倍以上に膨らむ。)
            expect(ilj.total, `${layout} ILJ=${ilj.total} Hash=${hash.total}`).toBeLessThanOrEqual(
              Math.ceil(hash.total * 1.5) + 32,
            );
            expect(left.total, `${layout} LEFT=${left.total} Hash=${hash.total}`).toBeLessThanOrEqual(
              Math.ceil(hash.total * 1.5) + 32,
            );
          })(),
        );
      } finally {
        oracle.close();
        c.close();
      }
    });
  }

  it("P2-2 境界: 外側順保持 (preserveOuterOrder) および巨大右表でのプローブ中断フォールバックが SQLite と一致する", async () => {
    const c = new SimCluster<V2CoprocessorPlan>({
      regions: 4,
      splitTables: [1, 2],
      coprocessorRunner: runV2Coprocessor,
    });
    const oracle = new SqliteOracle();
    try {
      const ddl = [
        "CREATE TABLE big_users (id INTEGER PRIMARY KEY, name TEXT, pad TEXT)",
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, user_id INTEGER, status TEXT, amt INTEGER)",
        "CREATE INDEX orders_status ON orders (status)",
      ];
      const pad = "x".repeat(20_000);
      const uRows = Array.from({ length: 40 }, (_, i) => `(${i + 1}, 'u${i + 1}', '${pad}')`);
      // 450 行 (> 256 切替閾値): big_users は 40 × 20 KB ≈ 800 KB なので maxMemoryBytes = 512 KiB では
      // buildBudget (256 KiB) を超え、プローブを中断してストリーミング ILJ を完走しなければならない。
      const oRows = Array.from(
        { length: 450 },
        (_, i) => `(${i + 1}, ${i % 19 === 0 ? 999 : 1 + (i % 40)}, 'paid', ${i % 30})`,
      );
      for (const sql of [...ddl, `INSERT INTO big_users VALUES ${uRows.join(",")}`, `INSERT INTO orders VALUES ${oRows.join(",")}`]) {
        oracle.run(sql);
      }

      await c.run(
        (async () => {
          const writer = new SqlEngine(c.client);
          for (const sql of [...ddl, `INSERT INTO big_users VALUES ${uRows.join(",")}`, `INSERT INTO orders VALUES ${oRows.join(",")}`]) {
            await writer.run(sql);
          }

          // 1) 右表が buildBudget を超えるとき ResourceLimitError にならず ILJ 継続で SQLite と一致する。
          const tightEngine = new SqlEngine(c.newClient(), { maxMemoryBytes: 512 * 1024 });
          const sqlBig =
            "SELECT o.id, u.name, length(u.pad) FROM orders o LEFT JOIN big_users u ON u.id = o.user_id WHERE o.status = 'paid' ORDER BY o.id";
          const resBig = await tightEngine.run(sqlBig);
          expect(compareStrictResults(oracle.run(sqlBig), resBig, { sortMode: "nosort" }).ok).toBe(true);

          // 2) 通常のメモリ予算 (Hash-Build 切替あり) でも preserveOuterOrder / ORDER BY 結果が完全一致する。
          const wideEngine = new SqlEngine(c.newClient());
          const sqlOrdered =
            "SELECT o.id, u.name FROM orders o LEFT JOIN big_users u ON u.id = o.user_id WHERE o.status = 'paid' ORDER BY o.id LIMIT 320";
          const resOrd = await wideEngine.run(sqlOrdered);
          expect(compareStrictResults(oracle.run(sqlOrdered), resOrd, { sortMode: "nosort" }).ok).toBe(true);
        })(),
      );
    } finally {
      oracle.close();
      c.close();
    }
  });

  it("P3-1: pointCache が LRU で外側 1,024 件超の走査後もホットキーを保持し、disablePointCache で無効化できる", async () => {
    const c = new SimCluster({ regions: 2 });
    try {
      await c.run(
        (async () => {
          const hot = Array.from({ length: 20 }, (_, i) => keyOf(hashSlotOf(sqlInt(BigInt(i + 1))), i + 1));
          const cold = Array.from({ length: 1_100 }, (_, i) =>
            keyOf(hashSlotOf(sqlInt(BigInt(10_000 + i))), 10_000 + i),
          );
          const init = await c.client.begin();
          init.stageWrites([
            ...hot.map((k, i) => put(k, i + 1)),
            ...cold.map((k, i) => put(k, (i % 200) + 1)),
          ]);
          await init.commit();

          // 1) 冷たい 1,100 キーを先に読んでキャッシュ上限 1,024 を埋めた後でも、ホット 20 キーが LRU で入り再読取は 0 RPC。
          const tx = await c.newWorker().begin({ readOnly: true });
          await tx.batchGet(cold);
          const firstHot = await tx.batchGet(hot);
          expect(firstHot.every((v) => v !== null)).toBe(true);
          c.resetRpcStats();
          const secondHot = await tx.batchGet(hot);
          expect(secondHot.map((v) => v?.[0])).toEqual(firstHot.map((v) => v?.[0]));
          expect(c.regionRpcCounts.get("batchGet") ?? 0).toBe(0);
          await tx.rollback();

          // 2) disablePointCache=true なら同一キーの再読取も毎回 Region へ届く。
          const noCacheClient = new DistributedTxnClient({
            runtime: c.rt,
            rpc: c.rpc,
            meta: c.metaRpc,
            tx: c.txRpc,
            disablePointCache: true,
          });
          const tx2 = await noCacheClient.begin({ readOnly: true });
          await tx2.getPoint(hot[0]!);
          c.resetRpcStats();
          await tx2.getPoint(hot[0]!);
          expect(c.regionRpcCounts.get("get") ?? 0).toBe(1);
          await tx2.rollback();
        })(),
      );
    } finally {
      c.close();
    }
  });

  it("P3-5: IN (...) のバイト総量が上限を超えるとスパン展開を打ち切り全走査へフォールバックして SQLite と一致する", async () => {
    const c = new SimCluster<V2CoprocessorPlan>({ regions: 2, coprocessorRunner: runV2Coprocessor });
    const oracle = new SqliteOracle();
    try {
      const ddl = "CREATE TABLE docs (k TEXT PRIMARY KEY, v INTEGER)";
      const bigVals = Array.from({ length: 300 }, (_, i) => `p${String(i).padStart(4, "0")}_${"a".repeat(1_500)}`);
      const ins = `INSERT INTO docs VALUES ('${bigVals[0]}', 10), ('${bigVals[150]}', 20), ('other', 30)`;
      oracle.run(ddl);
      oracle.run(ins);

      const sql = `SELECT v FROM docs WHERE k IN (${bigVals.map((s) => `'${s}'`).join(",")}) ORDER BY v`;
      await c.run(
        (async () => {
          const eng = new SqlEngine(c.client);
          await eng.run(ddl);
          await eng.run(ins);
          const plan = (await eng.explain(sql)).physical;
          // 300 件 (< 2,048) でも総量 450 KiB (> 256 KiB) なので全走査へフォールバックし巨大スパン列を作らないこと。
          expect(plan).not.toMatch(/spans=300|pointKeys=300/);
          const res = await eng.run(sql);
          expect(compareStrictResults(oracle.run(sql), res, { sortMode: "nosort" }).ok).toBe(true);
        })(),
      );
    } finally {
      oracle.close();
      c.close();
    }
  });
});
