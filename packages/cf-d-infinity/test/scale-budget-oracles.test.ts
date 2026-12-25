// 規則 2 スケール予算オラクル (軸 B: テーブル隔離キー空間 `d | tableId | slot16 | kind | enc(pk)`)。
//
// 小さな表への操作の費用は、同じクラスタにある無関係な大きな表の大きさに比例してはならない。
// SimCluster の各 Region の SQLite 境界 (StorageProbe) と Region への RPC の両方で、次を機械的に確かめる。
// 1. 索引のない列での全表走査 (Coprocessor 押し下げ・disableOptimizations の両方) と全表 DML は、
//    大きな表 big の行・索引・旧版 (undo_<gen>) を 1 つも読まず、big の区間に掛かる区間条件を SQLite に渡さない。
// 2. 取引が記録・検証する ReadSpan は big の区間と交わらない。
// 3. cfg を全部読んで更新する取引は、同じ Region・別の Region での big への並行書込と ConflictError にならない。
// 4. cfg への CREATE INDEX (バックフィル) と DROP TABLE は big のキーを 1 つも読まない。
// 5. 連番の INTEGER PRIMARY KEY は表の区間の中で slot16 により全 Region へ均等に散る (右端ホットスポットなし)。
//
// 判定は配置に依らない: big のキーかどうかはキーのヘッダ (decodeDataKeyHeader / decodeIndexKeyHeader) で決め、
// 区間条件の露出は、その区間に実在する big のキーの数で数える。`STATS=1` で計測値を表示する。

import { describe, expect, it } from "vitest";
import {
  compareBytes,
  decodeDataKeyHeader,
  decodeIndexKeyHeader,
  encodeDataRowKey,
  encodeDataTableSpan,
  encodeIndexTableSpan,
  hashSlotOf,
} from "../src/codec/key";
import type { KeySpan } from "../src/contracts/phase1";
import { ConflictError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { point, type RegionMethod, type RegionRpc } from "../src/region/region-kernel";
import { sleep } from "../src/runtime";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { DistributedTxnClient } from "../src/txn/txn-client";
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe, keyIn, spanOverlaps, type StorageAccess } from "./sim/storage-probe";
import { SeededRng } from "./sim/virtual-runtime";

type Cluster = SimCluster<V2CoprocessorPlan>;
const BIG_ROWS = 400;
const stats = process.env.STATS === "1";

interface RpcRead {
  readonly regionId: string;
  readonly method: RegionMethod;
  readonly reads: readonly KeySpan[];
}

/** Region への RPC に載った読取区間 (読取 RPC の区間と、確定・prepare で検証させる ReadSpan) を記録するクライアント。 */
function recordingClient(c: Cluster, log: RpcRead[]) {
  const rpc = ((regionId: string, method: RegionMethod, ...args: unknown[]) => {
    const req = args[0] as Record<string, unknown> | undefined;
    const reads =
      method === "get"
        ? [point(req!.key as Uint8Array)]
        : method === "batchGet"
          ? (req!.keys as Uint8Array[]).map(point)
          : method === "scan"
            ? [req!.span as KeySpan]
            : method === "execCoprocessor" || method === "commit1pc" || method === "prepare2pc"
              ? (req!.readSpans as KeySpan[])
              : [];
    if (reads.length) log.push({ regionId, method, reads });
    return (c.rpc as (...a: unknown[]) => Promise<unknown>)(regionId, method, ...args);
  }) as RegionRpc;
  return new DistributedTxnClient({ runtime: c.rt, rpc, meta: c.metaRpc, tx: c.txRpc, maxBatchRows: 16 });
}

function tableIdOf(c: Cluster, name: string) {
  return c.meta.getCatalog().tablesByFoldedName.get(name)!.tableId;
}

/** 表の全キー区間 (`d/` の行とローカル索引、`g/`・`u/` の索引)。 */
function tableSpans(tableId: number): KeySpan[] {
  return [encodeDataTableSpan(tableId), encodeIndexTableSpan("global", tableId), encodeIndexTableSpan("unique", tableId)];
}

function ofTable(key: Uint8Array, tableId: number) {
  return (decodeDataKeyHeader(key) ?? decodeIndexKeyHeader(key))?.tableId === tableId;
}

const hex = (k: Uint8Array) => Buffer.from(k).toString("hex");

/** 観測した読取が表 tableId に及んだ量。0 でない値はすべて予算違反。 */
function exposure(c: Cluster, accesses: readonly StorageAccess[], tableId: number) {
  let rows = 0,
    wholeTableReads = 0;
  const exposed = new Set<string>();
  for (const a of accesses) {
    rows += a.rows.filter((k) => ofTable(k, tableId)).length;
    if (a.range === null) wholeTableReads++;
    for (const k of c.storedKeys(a.regionId, a.range ?? undefined)) if (ofTable(k, tableId)) exposed.add(hex(k));
  }
  return { rows, exposedKeys: exposed.size, wholeTableReads };
}

function regionOf(c: Cluster, key: Uint8Array) {
  return c.meta.routes().find((r) => keyIn(r.span, key))!.regionId;
}
function regionOfId(c: Cluster, table: string, id: bigint) {
  const v = sqlInt(id);
  return regionOf(c, encodeDataRowKey(tableIdOf(c, table), hashSlotOf(v), [v]));
}

/** big (表 A: 400 行・索引・複数世代の旧版) と cfg (表 B: 5 行) を 4 Region に作る。big を先に作る。 */
async function setup(seed = 1) {
  const probe = new StorageProbe();
  const c: Cluster = new SimCluster<V2CoprocessorPlan>({
    seed,
    regions: 4,
    coprocessorRunner: runV2Coprocessor,
    maxBatchRows: 16,
    genMaxBatches: 4,
    storageProbe: probe,
  });
  const admin = new SqlEngine(c.newClient());
  await c.run(
    (async () => {
      await admin.run("CREATE TABLE big (id INTEGER PRIMARY KEY, v INTEGER NOT NULL, pad TEXT)");
      await admin.run("CREATE TABLE cfg (id INTEGER PRIMARY KEY, val TEXT, n INTEGER NOT NULL DEFAULT 0)");
      await admin.run("CREATE INDEX big_v ON big (v)");
      for (let start = 1; start <= BIG_ROWS; start += 100) {
        const rows = Array.from({ length: 100 }, (_, i) => `(${start + i}, ${start + i}, 'p${start + i}')`);
        await admin.run(`INSERT INTO big VALUES ${rows.join(", ")}`);
      }
      // 旧版を複数の undo 世代に積む。
      for (let k = 0; k < 3; k++) await admin.run("UPDATE big SET v = v + 1");
      await admin.run("INSERT INTO cfg (id, val) VALUES (1, 'a'), (2, 'b'), (3, 'target'), (4, 'c'), (5, 'd')");
    })(),
  );
  const big = tableIdOf(c, "big"),
    cfg = tableIdOf(c, "cfg");
  return { c, probe, admin, big, cfg };
}

async function settle(c: Cluster) {
  await c.run(sleep(c.rt, 50));
}

/** 1 回の操作の SQLite 境界での読取と RPC の読取区間を集める。失敗した操作も、そこまでの読取を数える。 */
async function measure<T>(c: Cluster, probe: StorageProbe, log: RpcRead[], run: () => Promise<T>) {
  await settle(c);
  probe.reset();
  log.length = 0;
  let result: T | undefined, error: string | undefined;
  try {
    result = await c.run(run());
  } catch (e) {
    error = (e as Error).message;
  }
  return { result, error, accesses: [...probe.accesses], rpcReads: [...log] };
}

const ZERO = { rows: 0, exposedKeys: 0, wholeTableReads: 0, rpcCrossing: 0, error: undefined };

function crossing(reads: readonly RpcRead[], spans: readonly KeySpan[]) {
  return reads.filter((r) => r.reads.some((s) => spans.some((t) => spanOverlaps(s, t))));
}

describe("規則 2 スケール予算: テーブル隔離 (軸 B)", () => {
  it.each([
    ["Coprocessor 押し下げ", false],
    ["disableOptimizations", true],
  ] as const)("%s: 索引のない cfg の全表走査・全表 DML は big の行・索引・旧版を 1 つも読まない", async (_, disable) => {
    const { c, probe, admin, big } = await setup();
    try {
      const log: RpcRead[] = [];
      const engine = new SqlEngine(recordingClient(c, log), { disableOptimizations: disable });
      const report: Record<string, object> = {};
      const check = async (label: string, run: () => Promise<unknown>) => {
        const m = await measure(c, probe, log, run);
        const e = exposure(c, m.accesses, big);
        report[label] = { ...e, rpcCrossing: crossing(m.rpcReads, tableSpans(big)).length, error: m.error };
        return m.result;
      };

      const sel = (await check("select", () => engine.run("SELECT * FROM cfg WHERE val = 'target'"))) as {
        rows: SqlValue[][];
      };
      const cnt = (await check("count", () => engine.run("SELECT count(*), sum(n) FROM cfg"))) as { rows: SqlValue[][] };
      await check("update", () => engine.run("UPDATE cfg SET n = n + 1 WHERE val = 'target'"));
      await check("delete", () => engine.run("DELETE FROM cfg WHERE val = 'nothing'"));

      // 古い readTs の取引: 読んだ後に big が丸ごと更新されても、cfg の走査が big の旧版を引きに行かない。
      await c.run(engine.run("BEGIN"));
      await c.run(engine.run("SELECT n FROM cfg WHERE id = 3"));
      await c.run(admin.run("UPDATE big SET v = v + 1"));
      const old = (await check("old-snapshot select", () => engine.run("SELECT id, n FROM cfg WHERE val = 'target'"))) as {
        rows: SqlValue[][];
      };
      await check("old-snapshot commit", () => engine.run("UPDATE cfg SET n = n + 1 WHERE val = 'target'").then(() => engine.run("COMMIT")));
      if (engine.inTransaction()) await c.run(engine.run("ROLLBACK"));
      if (stats) console.log("table isolation I/O", disable ? "disabled" : "optimized", JSON.stringify(report));
      expect(report).toEqual(Object.fromEntries(Object.keys(report).map((k) => [k, ZERO])));
      expect(sel.rows).toEqual([[sqlInt(3n), sqlText("target"), sqlInt(0n)]]);
      expect(cnt.rows).toEqual([[sqlInt(5n), sqlInt(0n)]]);
      expect(old.rows).toEqual([[sqlInt(3n), sqlInt(1n)]]);
      expect((await c.run(admin.run("SELECT n FROM cfg WHERE id = 3"))).rows).toEqual([[sqlInt(2n)]]);
    } finally {
      c.close();
    }
  });

  it("cfg を全部読んで更新する取引と、同じ Region・別の Region での big の INSERT/UPDATE/DELETE は競合しない", async () => {
    const { c, admin, big, cfg } = await setup(2);
    try {
      const cfgRegion = regionOf(c, encodeDataTableSpan(cfg).startKey);
      // big の主キーのうち、cfg と同じ Region に置かれるものと、別の Region に置かれるもの。
      const ids = (same: boolean) =>
        Array.from({ length: BIG_ROWS }, (_, i) => BigInt(i + 1)).filter((id) => (regionOfId(c, "big", id) === cfgRegion) === same);
      const same = ids(true),
        other = ids(false);
      expect(same.length).toBeGreaterThan(10);
      expect(new Set(other.map((id) => regionOfId(c, "big", id))).size).toBeGreaterThanOrEqual(2);
      const disjoint = !tableSpans(big).some((s) => spanOverlaps(s, encodeDataTableSpan(cfg)));

      // 1. 決定的な割込み: cfg の読取と確定の間に big への書込を確定させる。
      const writer = new SqlEngine(c.newClient());
      let conflicts = 0,
        next = BigInt(BIG_ROWS) + 1n;
      for (const [label, pool] of [["same", same], ["other", other]] as const) {
        for (const op of ["insert", "update", "delete"] as const) {
          const tx = new SqlEngine(c.newClient());
          await c.run(tx.run("BEGIN"));
          await c.run(tx.run("SELECT * FROM cfg"));
          const id = pool.shift()!;
          if (op === "insert") {
            let fresh = next++;
            while ((regionOfId(c, "big", fresh) === cfgRegion) !== (label === "same")) fresh = next++;
            await c.run(writer.run("INSERT INTO big VALUES (?, 0, 'new')", [sqlInt(fresh)]));
          } else if (op === "update") await c.run(writer.run("UPDATE big SET v = v + 1 WHERE id = ?", [sqlInt(id)]));
          else await c.run(writer.run("DELETE FROM big WHERE id = ?", [sqlInt(id)]));
          try {
            await c.run(tx.run("UPDATE cfg SET n = n + 1 WHERE id = 1"));
            await c.run(tx.run("COMMIT"));
          } catch (e) {
            if (!(e instanceof ConflictError)) throw e;
            conflicts++;
            await c.run(tx.run("ROLLBACK"));
          }
        }
      }

      // 2. 遅延付きの並行実行: cfg の読取・更新取引 1 本と、互いに素な big の行を書く 4 本 (利用者側の再試行なし)。
      const rng = new SeededRng(7);
      const errors: string[] = [];
      let cfgCommits = 0,
        bigCommits = 0;
      const guard = async (fn: () => Promise<void>) => {
        try {
          await fn();
        } catch (e) {
          if (e instanceof ConflictError) conflicts++;
          errors.push((e as Error).message);
        }
      };
      const cfgSession = async () => {
        const s = new SqlEngine(c.newClient());
        for (let k = 0; k < 12; k++) {
          await sleep(c.rt, rng.int(0, 6));
          await guard(async () => {
            await s.run("BEGIN");
            try {
              await s.run("SELECT * FROM cfg");
              await sleep(c.rt, rng.int(0, 8));
              await s.run("UPDATE cfg SET n = n + 1 WHERE val = 'a'");
              await s.run("COMMIT");
              cfgCommits++;
            } catch (e) {
              if (s.inTransaction()) await s.run("ROLLBACK");
              throw e;
            }
          });
        }
      };
      const bigSession = async (w: number, mine: bigint[]) => {
        const s = new SqlEngine(c.newClient());
        for (let k = 0; k < 9; k++) {
          await sleep(c.rt, rng.int(0, 6));
          // 行ごとに UPDATE → DELETE → 同じ主キーで再 INSERT。
          const id = mine[Math.floor(k / 3)]!;
          await guard(async () => {
            if (k % 3 === 0) await s.run("UPDATE big SET v = v + 1 WHERE id = ?", [sqlInt(id)]);
            else if (k % 3 === 1) await s.run("DELETE FROM big WHERE id = ?", [sqlInt(id)]);
            else await s.run("INSERT INTO big VALUES (?, ?, 'w')", [sqlInt(id), sqlInt(BigInt(w))]);
            bigCommits++;
          });
        }
      };
      const pick = (pool: bigint[], n: number) => pool.splice(0, n);
      await c.run(
        Promise.all([
          cfgSession(),
          bigSession(0, pick(same, 3)),
          bigSession(1, pick(same, 3)),
          bigSession(2, pick(other, 3)),
          bigSession(3, pick(other, 3)),
        ]),
      );
      if (stats) console.log("cross-table conflicts", JSON.stringify({ conflicts, cfgCommits, bigCommits, errors }));
      expect({ conflicts, errors, disjoint }).toEqual({ conflicts: 0, errors: [], disjoint: true });
      expect(cfgCommits).toBe(12);
      expect(bigCommits).toBe(36);
      expect((await c.run(admin.run("SELECT n FROM cfg WHERE id = 1"))).rows).toEqual([[sqlInt(18n)]]);
      expect((await c.run(admin.run("SELECT sum(n) FROM cfg"))).rows).toEqual([[sqlInt(18n)]]);
    } finally {
      c.close();
    }
  });

  it("cfg への CREATE INDEX (バックフィル)・DROP INDEX・DROP TABLE は big のキーを 1 つも読まない", async () => {
    const { c, probe, admin, big } = await setup(3);
    try {
      const log: RpcRead[] = [];
      const engine = new SqlEngine(recordingClient(c, log));
      const report: Record<string, object> = {};
      for (const ddl of [
        "CREATE INDEX cfg_val ON cfg (val)",
        "CREATE UNIQUE INDEX cfg_val_u ON cfg (val)",
        "DROP INDEX cfg_val",
        "DROP TABLE cfg",
      ]) {
        const m = await measure(c, probe, log, () => engine.run(ddl));
        const e = exposure(c, m.accesses, big);
        report[ddl] = { ...e, rpcCrossing: crossing(m.rpcReads, tableSpans(big)).length, error: m.error };
      }
      if (stats) console.log("table isolation DDL", JSON.stringify(report));
      expect(report).toEqual(Object.fromEntries(Object.keys(report).map((k) => [k, ZERO])));
      expect((await c.run(admin.run("SELECT count(*), sum(v) FROM big"))).rows).toEqual([
        [sqlInt(BigInt(BIG_ROWS)), sqlInt(BigInt((BIG_ROWS * (BIG_ROWS + 1)) / 2 + 3 * BIG_ROWS))],
      ]);
      await expect(c.run(admin.run("SELECT * FROM cfg"))).rejects.toThrow(/no such table/);
    } finally {
      c.close();
    }
  });

  it("連番の INTEGER PRIMARY KEY 200 行は表の区間の中で全 Region に均等に散り、右端に偏らない", async () => {
    const c: Cluster = new SimCluster<V2CoprocessorPlan>({ regions: 4, coprocessorRunner: runV2Coprocessor });
    try {
      const engine = new SqlEngine(c.client);
      await c.run(engine.run("CREATE TABLE seq (id INTEGER PRIMARY KEY, v TEXT)"));
      await c.run(engine.run(`INSERT INTO seq (v) VALUES ${Array.from({ length: 200 }, (_, i) => `('v${i}')`).join(", ")}`));
      const t = tableIdOf(c, "seq");
      const perRegion = c.meta.routes().map((r) => c.storedKeys(r.regionId, encodeDataTableSpan(t)).length);
      if (stats) console.log("horizontal spread", JSON.stringify(perRegion));
      expect(perRegion).toHaveLength(4);
      expect(perRegion.reduce((a, b) => a + b, 0)).toBe(200);
      for (const n of perRegion) expect(n).toBeGreaterThanOrEqual(35);
      // 直近の 50 行 (右端) も 3 つ以上の Region に散る。
      const tail = new Set(Array.from({ length: 50 }, (_, i) => regionOfId(c, "seq", BigInt(151 + i))));
      expect(tail.size).toBeGreaterThanOrEqual(3);
      // 表の区間は Region の境界を跨ぐ (表 1 つが全 Region に分かれる)。
      const span = encodeDataTableSpan(t);
      const owners = c.meta.routes().filter((r) => spanOverlaps(r.span, span));
      expect(owners.length).toBe(4);
      expect(compareBytes(owners[0]!.span.endKey, span.endKey)).toBeLessThan(0);
    } finally {
      c.close();
    }
  });
});
