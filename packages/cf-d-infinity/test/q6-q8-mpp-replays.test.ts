// Tier 2 の分散問い合わせ (I7) の検査。
//
// 1. Q6 (R2 のスナップショットと GC) と Q8 (Exchange と結果の公開) の故障スイッチの再生。同じ手順を 2 回流し、切れば全ての
//    不変条件が成り立ち、入れれば全て破れることを観測値で確かめる。例外だけで赤を通さない。
// 2. 固定・R2 の回収・QueryDO の契約。
// 3. 規則 4: 同じ SQL を SQLite・Tier 1 (Region の Coprocessor)・Tier 2 (R2) で流し、全セルの型と値が一致すること。
// 4. 書込・WAL の流し込み・.sst の作り直し・GC・Split・DDL・再起動・実行器の停止と遅れて届く PUT を重ねた混沌試験。
//
// 乱択の種は MPP_SEEDS=1,2,... で差し替えられる。

import { describe, expect, it } from "vitest";
import { fromRows, toRows, withSelection, type Batch } from "../src/batch";
import { compareBytes, decodeDataKeyHeader, encodeDataSlotPrefix, encodeDataTableSpan } from "../src/codec/key";
import { decodeRawRow } from "../src/codec/row";
import type { KeySpan } from "../src/contracts/phase1";
import { ConflictError, NotOwnerError, SnapshotTooOldError, SqlError, StaleSchemaError, UnsupportedError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { compareHlc, decodeHlc, encodeHlc, nextHlcAfter, type HlcBytes } from "../src/hlc";
import { decodeColumnarBatch, decodeExchange, encodeColumnarBatch, putExchange, readExchange, type MppFaults } from "../src/mpp/exchange";
import { MppExecutor, type ExecutorRpc, type MapTask, type MppExecutorServices } from "../src/mpp/mpp-executor";
import type { MppEngine, MppResult } from "../src/mpp/mpp-planner";
import { QueryDO, QUERY_RETENTION_MS, type QueryAnswer, type QueryRpc } from "../src/mpp/query-do";
import { captureSnapshot, readR2Snapshot, type SnapshotServices } from "../src/mpp/r2-snapshot";
import type { R2BucketBackend } from "../src/r2/r2-backend";
import {
  buildRegionSst,
  collectRegionGarbage,
  encodeSstIndex,
  encodeSstPage,
  flushRegionWalToR2,
  MissingR2ObjectError,
  readSstManifest,
  sstKey,
} from "../src/r2/wal-sst";
import { SST_LEASE_MS, type CapturedSnapshot, type RegionRpc } from "../src/region/region-kernel";
import { sleep } from "../src/runtime";
import type { SplitServices } from "../src/split/split-coordinator";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { encodeBatch } from "../src/storage/mvcc-store";
import { clip } from "../src/txn/fan-out";
import { DistributedTxnClient } from "../src/txn/txn-client";
import { sqlBlob, sqlInt, sqlReal, sqlText, type SqlValue } from "../src/value";
import { randomWrite, rowExprGen, seedRange } from "./oracle/random-row-exprs";
import { compareStrictResults, SqliteOracle, type OracleResult } from "./oracle/sqlite-oracle";
import { SimCluster, type Faults } from "./sim/sim-cluster";
import { SqliteBackend } from "./sim/sqlite-backend";
import { SeededRng } from "./sim/virtual-runtime";
import { resolveSltPath, runSlt } from "./slt/runner";

const SEEDS = process.env.MPP_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4, 5, 6];
type Cluster = SimCluster<V2CoprocessorPlan>;
type Options = ConstructorParameters<typeof SimCluster<V2CoprocessorPlan>>[0];
type Send = (id: string, method: string, ...args: unknown[]) => Promise<unknown>;
const cluster = (opts: Options = {}): Cluster => new SimCluster<V2CoprocessorPlan>({ coprocessorRunner: runV2Coprocessor, ...opts });

const TABLE: KeySpan = encodeDataTableSpan(1);
const MIDDLE = encodeDataSlotPrefix(1, 0x8000);
const show = (rows: readonly (readonly SqlValue[])[]) =>
  rows.map((r) => r.map((v) => (v === null ? "NULL" : v.tag === "blob" ? "x" + Buffer.from(v.value).toString("hex") : String(v.value))).join("|"));
const objects = (c: Cluster, prefix: string) => [...c.r2.objects.keys()].filter((k) => k.startsWith(prefix)).sort();

/** t(id, v) に行を入れ、WAL と .sst を R2 に置いた Region r0.. を作る。 */
async function seeded(c: Cluster, ids = 24) {
  const sql = new SqlEngine(c.client);
  await sql.run("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)");
  await sql.run(`INSERT INTO t VALUES ${Array.from({ length: ids }, (_, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
  for (const { regionId } of c.meta.routes()) {
    await flushRegionWalToR2(c.rpc, c.r2, regionId);
    await buildRegionSst(c.rpc, c.r2, regionId, c.rt.uuid(), 200);
  }
  return sql;
}
const services = (c: Cluster): SnapshotServices => ({ runtime: c.rt, rpc: c.rpc, meta: c.metaRpc, tx: c.txRpc, r2: c.r2, cache: c.workers[0]! });
const epochs = (c: Cluster, regionId: string) => ({
  routeEpoch: c.meta.routes().find((r) => r.regionId === regionId)!.routeEpoch,
  schemaEpoch: c.meta.getCatalog().schemaEpoch,
});
/** Region の今の時刻で、表 t のうちその Region が持つ分を固定する。 */
async function capture(c: Cluster, regionId = "r0", pinId = "pin", pinTs?: HlcBytes, span = TABLE) {
  const region = c.meta.routes().find((r) => r.regionId === regionId)!;
  const at = { pinId, pinTs: pinTs ?? c.region(regionId).issue(), schemaEpoch: c.meta.getCatalog().schemaEpoch };
  return captureSnapshot(services(c), region, at, clip([span], region.span));
}
async function keysOf(c: Cluster, snapshot: CapturedSnapshot, faults: MppFaults = {}, span = TABLE): Promise<string[]> {
  const keys: string[] = [];
  for await (const chunk of readR2Snapshot(c.r2, snapshot, { spans: [span], faults })) {
    const cursor = chunk.openCursor(span, snapshot.pinTs);
    for (let row = cursor.next(); row; row = cursor.next()) keys.push(Buffer.from(row.key).toString("hex") + "=" + Buffer.from(row.value).toString("hex"));
  }
  return keys;
}
/** 同じ時刻を、Region の中の版から直接読んだもの。 */
function keysInRegion(c: Cluster, regionId: string, ts: HlcBytes, span = TABLE): string[] {
  const keys: string[] = [];
  const cursor = c.region(regionId).store.openCursor(span, ts);
  for (let row = cursor.next(); row; row = cursor.next()) keys.push(Buffer.from(row.key).toString("hex") + "=" + Buffer.from(row.value).toString("hex"));
  return keys;
}

// ---------------------------------------------------------------------------
// 1. 故障スイッチの再生
// ---------------------------------------------------------------------------

function replay(fault: keyof Faults, check: (c: Cluster) => Promise<Record<string, boolean>>, opts: Options = {}) {
  for (const enabled of [false, true]) {
    it(`${fault}=${enabled}: ${enabled ? "違反を検出する" : "不変条件を守る"}`, async () => {
      const c = cluster({ regions: 1, ...opts, faults: { [fault]: enabled } });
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
const ALL = "SELECT id, v FROM t ORDER BY id";

describe("Q6 の故障スイッチ", () => {
  replay("skipUnflushedTail", async (c) => {
    const sql = await seeded(c);
    // .sst の後、一部だけが R2 に届き、残りは DO の中にしかない。
    await sql.run("UPDATE t SET v = v + 1 WHERE id <= 6");
    await flushRegionWalToR2(c.rpc, c.r2, "r0");
    await sql.run("DELETE FROM t WHERE id = 1");
    await sql.run("INSERT INTO t VALUES (100, 100)");
    const snapshot = await capture(c);
    return {
      snapshotEquivalence: show((await c.mpp().run(ALL)).rows).join() === show((await sql.run(ALL)).rows).join(),
      noSeqGap: snapshot.tailSeq === c.region("r0").store.seq,
    };
  });

  replay("gcDropsPinnedSst", async (c) => {
    const sql = await seeded(c);
    const before = new Set(objects(c, "wal/r0/"));
    await sql.run("UPDATE t SET v = 0 WHERE id <= 3");
    await flushRegionWalToR2(c.rpc, c.r2, "r0");
    const snapshot = await capture(c);
    const expected = keysInRegion(c, "r0", snapshot.pinTs);
    const pinned = [...objects(c, `sst-pages/r0/`), ...objects(c, "wal/r0/").filter((k) => !before.has(k))];
    expect(pinned.length).toBeGreaterThan(2);
    // 固定したまま .sst が新しくなり、組み立ての猶予も切れてから GC が走る。
    await sql.run("DELETE FROM t WHERE id > 10");
    await flushRegionWalToR2(c.rpc, c.r2, "r0");
    await sleep(c.rt, SST_LEASE_MS / 2);
    await buildRegionSst(c.rpc, c.r2, "r0", "new", 200);
    const again = await capture(c, "r0", "pin", snapshot.pinTs);
    expect(again.sst).toEqual(snapshot.sst);
    await sleep(c.rt, SST_LEASE_MS / 2 + 1);
    await c.collectR2Garbage("r0");
    return {
      gcNonInterference: pinned.every((key) => c.r2.objects.has(key)),
      snapshotEquivalence: await keysOf(c, snapshot).then(
        (keys) => keys.join() === expected.join(),
        (e: unknown) => {
          if (!(e instanceof MissingR2ObjectError)) throw e;
          return false;
        },
      ),
    };
  });

  replay("tombstoneIgnoredInMerge", async (c) => {
    const sql = await seeded(c);
    // 墓標を、R2 の WAL・DO の末尾・作り直した .sst の 3 か所から読む。
    const results: boolean[] = [];
    for (const step of [
      "DELETE FROM t WHERE id <= 4",
      "DELETE FROM t WHERE id BETWEEN 5 AND 8",
      "INSERT INTO t VALUES (5, 55)",
    ]) {
      await sql.run(step);
      results.push(show((await c.mpp().run(ALL)).rows).join() === show((await sql.run(ALL)).rows).join());
      await flushRegionWalToR2(c.rpc, c.r2, "r0");
    }
    expect(new Set(results).size).toBe(1);
    return { snapshotEquivalence: results[0]! };
  });

  replay("splitDoubleOrMiss", async (c) => {
    const sql = await seeded(c);
    await sql.run("UPDATE t SET v = v + 1 WHERE id % 2 = 0");
    const expected = show((await sql.run(ALL)).rows);
    // 固定を取った直後に親が分割され、子が公開され、親の行は消える。
    let splits = 0;
    const rpc = (async (id: string, method: string, ...args: unknown[]) => {
      const res = await (c.rpc as Send)(id, method, ...args);
      if (method === "acquireSnapshotPin" && id === "r0" && (res as { status: string }).status === "ok" && !splits++) {
        await c.splitter().splitRegion("r0", MIDDLE, "s");
        expect(c.storedTables("r0")).toEqual(["meta_state"]);
      }
      return res;
    }) as RegionRpc;
    const executor = c.executor({ rpc });
    const { rows } = await c.mpp(executor).run(ALL);
    expect(splits).toBe(1);
    return { snapshotEquivalence: show(rows).join() === expected.join(), noDuplicateRows: new Set(show(rows)).size === rows.length };
  });
});

/** 各要求の前後に割り込める QueryDO への経路。 */
function hookedQuery(c: Cluster, around: (method: string, args: unknown[], send: () => Promise<unknown>) => Promise<unknown>): QueryRpc {
  return Object.fromEntries(
    Object.entries(c.queryRpc).map(([method, call]) => [
      method,
      (...args: unknown[]) => around(method, args, () => (call as (...a: unknown[]) => Promise<unknown>)(...args)),
    ]),
  ) as unknown as QueryRpc;
}
const never = new Promise<never>(() => {});
/** Q8 の exactlyOnceContribution。結果に使った出力が、全タスクの勝者とちょうど一致する。 */
function exactlyOnce(c: Cluster, queryId: string): boolean {
  const answer = c.queryDo.progress(queryId)!.answer;
  const winners = c.storedWinners(queryId).map((w) => `${w.stageId}/${w.taskId}/${w.attemptId}`);
  return answer.state === "completed" && answer.inputs.map((i) => `${i.stageId}/${i.taskId}/${i.attemptId}`).sort().join() === winners.sort().join();
}
const TOTALS = "SELECT COUNT(*), SUM(v) FROM t";

describe("Q8 の故障スイッチ", () => {
  const opts: Options = { regions: 2, mpp: { attemptTimeoutMs: 50 } };

  replay("unscopedExchangePath", async (c) => {
    await seeded(c);
    // タスク 0 の最初の試行は、PUT を送った直後に止まる。再試行が勝った後で、その PUT が届く。
    const late: (() => Promise<unknown>)[] = [];
    const r2: R2BucketBackend = Object.assign(Object.create(c.r2) as typeof c.r2, {
      put: (key: string, data: Uint8Array) => {
        late.push(() => c.r2.put(key, data));
        return never;
      },
    });
    const executor: ExecutorRpc = {
      runMap: (task) => (task.taskId === 0 && !late.length ? c.executor({ r2 }) : c.executor()).runMap(task),
      runReduce: async (queryId) => {
        for (const put of late) await put();
        return c.executor().runReduce(queryId);
      },
    };
    const { rows } = await c.mpp(executor).run(TOTALS, [], { queryId: "q" });
    expect(late).toHaveLength(1);
    // 同じ入力を読んだ試行どうしなので、値だけでは取り違えに気づけない。
    expect(show(rows)).toEqual(["24|3000"]);
    return { exactlyOnceContribution: exactlyOnce(c, "q") };
  }, opts);

  replay("doubleCountRetry", async (c) => {
    await seeded(c);
    // 最初の試行は書き終えたが、完了の知らせだけが遅れ、再試行が勝った後で届く。
    const late: (() => Promise<unknown>)[] = [];
    const query = hookedQuery(c, (method, _, send) => {
      if (method !== "registerAttemptCommit") return send();
      late.push(send);
      return never;
    });
    const executor: ExecutorRpc = {
      runMap: (task) => (task.taskId === 0 && !late.length ? c.executor({ query }) : c.executor()).runMap(task),
      runReduce: async (queryId) => {
        for (const commit of late) await commit();
        return c.executor().runReduce(queryId);
      },
    };
    const { rows } = await c.mpp(executor).run(TOTALS, [], { queryId: "q" });
    return { exactlyOnceContribution: exactlyOnce(c, "q"), snapshotEquivalence: show(rows).join() === "24|3000" };
  }, opts);

  replay("publishBeforeAllTasks", async (c) => {
    await seeded(c);
    // タスク 1 が始まる前に、タスク 0 だけの勝者で Reduce を促す。
    const executor: ExecutorRpc = {
      runMap: async (task) => {
        if (task.taskId === 1) {
          while (!c.storedWinners(task.queryId).length) await sleep(c.rt, 1);
          await c.executor().runReduce(task.queryId);
        }
        return c.executor().runMap(task);
      },
      runReduce: (queryId) => c.executor().runReduce(queryId),
    };
    const { rows } = await c.mpp(executor, undefined, { attemptTimeoutMs: 1_000 }).run(TOTALS, [], { queryId: "q" });
    return { atomicResultPublish: c.storedWinners("q").length === 2, snapshotEquivalence: show(rows).join() === "24|3000" };
  }, opts);

  replay("gcActiveAttempt", async (c) => {
    await seeded(c);
    let safe = true;
    // Reduce が入力の一覧を受け取ってから読み始めるまでの間に、GC が走る。
    const query = hookedQuery(c, async (method, args, send) => {
      const res = await send();
      if (method === "startReduce") {
        await c.queryRpc.gcQueryExchange(args[0] as string);
        safe &&= c.storedWinners(args[0] as string).every((w) => c.r2.objects.has(w.key));
      }
      return res;
    });
    const executor: ExecutorRpc = { runMap: (t) => c.executor().runMap(t), runReduce: (q) => c.executor({ query }).runReduce(q) };
    const answered = await c.mpp(executor).run(TOTALS, [], { queryId: "q" }).then(
      ({ rows }) => show(rows).join() === "24|3000",
      (e: unknown) => {
        expect((e as Error).message).toMatch(/missing R2 object/);
        return false;
      },
    );
    return { exchangeSafeGc: safe, answered };
  }, opts);
});

// ---------------------------------------------------------------------------
// 2. 部品の契約
// ---------------------------------------------------------------------------

describe("Exchange の Batch 符号化", () => {
  const bits = (b: Batch) => toRows(b).map((r) => r.map((v) => (v?.tag === "real" ? ["real", Object.is(v.value, -0) ? "-0" : v.value] : v)));
  const edge: SqlValue[] = [
    null, sqlInt(0n), sqlInt(-(2n ** 63n)), sqlInt(2n ** 63n - 1n), sqlReal(-0), sqlReal(0), sqlReal(Infinity), sqlReal(-Infinity),
    sqlReal(5e-324), sqlReal(0.1), sqlText(""), sqlText("a\0b\0"), sqlText("﻿BOM"), sqlText("日本語😀"), sqlText("\ud800x"),
    sqlBlob(new Uint8Array(0)), sqlBlob(Uint8Array.of(0, 255, 0)),
  ];

  it("5 種の記憶クラスの端の値を、型付き・混在・selection 付き・0 列・0 行の Batch で失わない", () => {
    const classes = ["int", "real", "text", "blob"] as const;
    const batches: Batch[] = [
      fromRows(edge.map((v) => [v, v])),
      ...classes.map((tag) => fromRows([...edge.filter((v) => v === null || v.tag === tag).map((v) => [v]), [null]])),
      fromRows([], ["int", "mixed", "text"]),
      { rowCount: 7, columns: [] },
    ];
    batches.push(withSelection(batches[0]!, Uint32Array.of(15, 3, 3, 0)), withSelection(batches[1]!, Uint32Array.of(1)));
    for (const b of batches) {
      const back = decodeColumnarBatch(encodeColumnarBatch(b));
      expect(back.selection).toBeUndefined();
      expect(back.rowCount).toBe(b.rowCount);
      expect(back.columns.map((c) => c.type)).toEqual(b.columns.map((c) => c.type));
      expect(bits(back)).toEqual(bits(b));
    }
  });

  it("乱択した Batch を往復しても変わらず、途中で切れたものは読まない", () => {
    const rng = new SeededRng(7);
    for (let n = 0; n < 200; n++) {
      const width = rng.int(1, 5);
      // 列ごとに型を絞ると TypedArray の列に、絞らなければ混在の列になる。
      const pools = Array.from({ length: width }, () => (rng.bool(0.5) ? edge : edge.filter((v) => v === null || v.tag === rng.pick(["int", "real", "text", "blob"]))));
      const rows = Array.from({ length: rng.int(1, 40) }, () => pools.map((p) => (p.length ? rng.pick(p) : null)));
      const bytes = encodeColumnarBatch(fromRows(rows));
      expect(bits(decodeColumnarBatch(bytes))).toEqual(bits(fromRows(rows)));
      expect(() => decodeColumnarBatch(bytes.slice(0, rng.int(0, bytes.length)))).toThrow();
    }
  });
});

describe("Exchange のオブジェクト", () => {
  it("キーと中身の名乗りが食い違えば、値が読めても使わない", async () => {
    const c = cluster({ regions: 1 });
    try {
      const mine = { queryId: "q", stageId: 1, taskId: 2, attemptId: "a" };
      const batches = [fromRows([[sqlInt(1n)]])];
      const failure = { message: "整数の桁あふれ", code: "SQLITE_ERROR" };
      await putExchange(c.r2, "k", { from: mine, batches, failure });
      expect(await readExchange(c.r2, { ...mine, key: "k" })).toEqual({ from: mine, batches, failure });
      for (const other of [{ queryId: "p" }, { stageId: 0 }, { taskId: 0 }, { attemptId: "b" }])
        await expect(readExchange(c.r2, { ...mine, ...other, key: "k" })).rejects.toThrow(/another attempt/);
    } finally {
      c.close();
    }
  });
});

describe("スナップショットの固定 (Q6)", () => {
  it("上書きした墓標が回収されて旧版だけが残っていても、上書きされた後の時刻には現れない", async () => {
    const c = cluster({ regions: 1 });
    try {
      const at = (ms: number) => encodeHlc(ms, 0);
      const key = (n: number) => Uint8Array.of(...MIDDLE, n);
      const value = Uint8Array.of(7);
      // 1 は消えたまま、2 は消えた後で再挿入された。3 はまだ読める旧版、4 は .sst の後の WAL だけにある。
      const rows = {
        latest: [{ key: key(2), commitTs: at(10), bornTs: at(10), value }, { key: key(3), commitTs: at(9), bornTs: at(3), value: null }],
        undo: [1, 2].map((n) => ({ key: key(n), commitTs: at(3), untilTs: at(5), value })).concat([{ key: key(3), commitTs: at(3), untilTs: at(9), value }]),
        outcomes: [],
      };
      await c.r2.put("sst-pages/r/0000000000000004/s/0000000000000000", encodeSstPage({ ...rows, undo: [] }));
      await c.r2.put("sst-pages/r/0000000000000004/s/0000000000000001", encodeSstPage({ ...rows, latest: [] }));
      const bounds = { minKey: key(1), maxKey: key(3) };
      const index = encodeSstIndex([{ section: "latest", ...bounds }, { section: "undo", ...bounds }]);
      const tailEntries = [{ seq: 5, commitTs: at(6), batch: encodeBatch([{ kind: "put", key: key(4), value }]) }];
      const read = (pinTs: HlcBytes) =>
        keysOf(c, { regionId: "r", routeEpoch: 1, schemaEpoch: 1, pinTs, sst: { snapshotId: "s", seq: 4, index }, r2FlushedSeq: 4, tailSeq: 5, tailEntries, lowWater: at(5) });
      const shown = (...ns: number[]) => ns.map((n) => Buffer.from(key(n)).toString("hex") + "=07");
      expect(await read(at(7))).toEqual(shown(3, 4));
      expect(await read(at(11))).toEqual(shown(2, 4));
    } finally {
      c.close();
    }
  });

  it("締め切った版・古い経路・lowWater より前の時刻を断り、固定した後は DDL が進んでも同じ時刻で取り直せる", async () => {
    const c = cluster({ regions: 1, catalogLeaseMs: 1, genMaxBatches: 1 });
    try {
      const sql = await seeded(c);
      const r = c.region("r0");
      const old = r.issue();
      for (let i = 0; i < 3; i++) await sql.run("UPDATE t SET v = v + 1");
      await flushRegionWalToR2(c.rpc, c.r2, "r0");
      const request = { pinId: "a", pinTs: r.issue(), expiresAtMs: c.rt.now() + 1_000, spans: [TABLE] };
      const now = epochs(c, "r0");
      expect(() => r.holdSnapshot({ ...request, ...now, schemaEpoch: now.schemaEpoch - 1 })).toThrow(StaleSchemaError);
      expect(() => r.holdSnapshot({ ...request, ...now, routeEpoch: 9 })).toThrow(NotOwnerError);
      expect(r.store.snapshotPins()).toEqual([]);
      expect(r.holdSnapshot({ ...request, ...now })).toEqual({ status: "ok" });
      expect(() => r.holdSnapshot({ ...request, ...now, pinTs: r.issue() })).toThrow(RangeError);
      await c.run(sql.run("ALTER TABLE t ADD COLUMN w INTEGER DEFAULT 1"));
      expect(() => r.holdSnapshot({ ...request, ...now, pinId: "b" })).toThrow(StaleSchemaError);
      expect(r.holdSnapshot({ ...request, ...now })).toEqual({ status: "ok" });
      r.releaseSnapshotPin("a");
      expect(() => r.holdSnapshot({ ...request, ...now })).toThrow(StaleSchemaError);

      while (r.store.gcOldestGeneration(r.issue(), null));
      expect(() => r.holdSnapshot({ ...request, ...epochs(c, "r0"), pinId: "c", pinTs: old })).toThrow(SnapshotTooOldError);
    } finally {
      c.close();
    }
  });

  it("pinTs より前に予約された書込は決着まで待ち、固定した後の確定は、時計の遅れた Region でも必ず pinTs より後になる", async () => {
    const c = cluster({ regions: 1, skewMs: [-500] });
    try {
      const sql = await seeded(c);
      const r = c.region("r0");
      const at = { ...epochs(c, "r0") };
      const row = (await keysOf(c, await capture(c, "r0", "before")))[0]!;
      const key = Buffer.from(row.split("=")[0]!, "hex");
      const t1ExpiresAtMs = c.rt.now() + 60_000;
      const prep = r.prepare2pc({ ...at, txId: "t1", readSpans: [], writeOps: [{ kind: "delete", key }], expiresAtMs: t1ExpiresAtMs });
      if (!prep.ok) throw Error("prepare");
      // 時計の進んだ別の Region が決めた時刻。
      const pinTs = encodeHlc(decodeHlc(r.current()).physicalMs + 400, 0);
      const req = { ...at, pinId: "p", pinTs, expiresAtMs: c.rt.now() + 60_000, spans: [TABLE], maxTailBytes: 1e6, maxWalEntries: 100, buildId: "b" };
      expect(r.acquireSnapshotPin(req)).toEqual({
        status: "blocked_by_intent",
        blockingTxIds: ["t1"],
        blockingRegionId: "r0",
        blockingExpiresAtMs: { t1: t1ExpiresAtMs },
      });
      // 待つ間に増える予約は pinTs より後になるので、待つ相手は増えない。
      const later = r.prepare2pc({ ...at, txId: "t2", readSpans: [], writeOps: [{ kind: "put", key: MIDDLE, value: key }], expiresAtMs: c.rt.now() + 60_000 });
      if (!later.ok) throw Error("prepare");
      expect(compareHlc(later.prepTs, pinTs)).toBe(1);
      const commitTs = nextHlcAfter(prep.prepTs);
      r.finalize2pc({ txId: "t1", decision: "commit", commitTs });
      const res = r.acquireSnapshotPin(req);
      if (res.status !== "ok") throw Error(res.status);
      r.finalize2pc({ txId: "t2", decision: "commit", commitTs: nextHlcAfter(later.prepTs) });
      await sql.run("INSERT INTO t VALUES (500, 1)");
      const keys = await keysOf(c, res.snapshot);
      expect(keys).not.toContain(row);
      expect(keys).toHaveLength(23);
      expect(keys).toEqual(keysInRegion(c, "r0", pinTs));
    } finally {
      c.close();
    }
  });

  it("期限内の固定は再起動しても lowWater と墓標を止め、外すか期限が切れれば回収が進む", async () => {
    for (const end of ["release", "expire"]) {
      const c = cluster({ regions: 1, genMaxBatches: 1 });
      try {
        const sql = await seeded(c);
        const snapshot = await capture(c);
        const before = keysInRegion(c, "r0", snapshot.pinTs);
        await sql.run("DELETE FROM t WHERE id <= 5");
        await sql.run("UPDATE t SET v = 1 WHERE id = 6");
        await flushRegionWalToR2(c.rpc, c.r2, "r0");
        c.restartRegion("r0");
        const gc = () => {
          const { store } = c.region("r0");
          while (store.gcOldestGeneration(c.region("r0").issue(), null));
          return store.gcTombstones();
        };
        expect(gc()).toBe(0);
        expect(compareHlc(c.region("r0").store.lowWater, snapshot.pinTs)).toBe(-1);
        expect(keysInRegion(c, "r0", snapshot.pinTs)).toEqual(before);
        if (end === "release") c.region("r0").releaseSnapshotPin("pin");
        else await c.rt.advanceBy(10 * 60_000);
        expect(gc()).toBe(5);
        expect(compareHlc(c.region("r0").store.lowWater, snapshot.pinTs)).toBe(1);
      } finally {
        c.close();
      }
    }
  });

  it("写しを取った直後に親が分割・退役しても読み切れ、子は固定を継ぎ、外れるまで親の R2 の列を守ってから消す", async () => {
    const c = cluster({ regions: 1, genMaxBatches: 2 });
    try {
      const sql = await seeded(c);
      await sql.run("UPDATE t SET v = v + 1 WHERE id < 9");
      const snapshot = await capture(c);
      expect(snapshot.tailEntries.length).toBeGreaterThan(0);
      const expected = keysInRegion(c, "r0", snapshot.pinTs);
      await c.run(c.splitter().splitRegion("r0", MIDDLE, "s"));
      await c.run(c.splitter().splitRegion("s-L", encodeDataSlotPrefix(1, 0x4000), "s2"));
      const children = c.meta.routes().map((r) => r.regionId);
      expect(children).toEqual(["s2-L", "s2-R", "s-R"]);
      const sweep = async () => {
        for (const id of children) await c.run(c.collectR2Garbage(id));
      };
      await sql.run("DELETE FROM t WHERE id % 2 = 1");
      for (const id of children) {
        const pins = c.region(id).store.snapshotPins();
        expect(pins.map((p) => [p.pinId, p.regionId, p.sst?.snapshotId])).toEqual([["pin", "r0", snapshot.sst.snapshotId]]);
        await c.run(c.maintain(id, { sst: true, retentionMs: 0, pins: [] }));
        expect(compareHlc(c.region(id).store.lowWater, snapshot.pinTs)).toBeLessThanOrEqual(0);
      }
      await sweep();
      expect(await keysOf(c, snapshot)).toEqual(expected);
      // 同じ時刻を、今の所有者から取り直しても同じ行になる。
      const again: string[] = [];
      for (const id of children) again.push(...(await keysOf(c, await c.run(capture(c, id, "pin", snapshot.pinTs)))));
      expect(again).toEqual(expected);

      // 親から継いだ固定を持つ子のどれか 1 つで外れていれば、その問い合わせは終わっている。
      for (const id of children) c.region(id).releaseSnapshotPin("pin");
      await sweep();
      for (const retired of ["r0", "s-L"]) for (const kind of ["sst", "sst-pages", "wal"]) expect(objects(c, `${kind}/${retired}/`)).toEqual([]);
      expect(c.region("s2-L").r2Ancestors()).toEqual(["r0", "s-L"]);
      await c.rt.advanceBy(SST_LEASE_MS + 1);
      await sweep();
      for (const id of children) expect(c.region(id).r2Ancestors()).toEqual([]);
    } finally {
      c.close();
    }
  });

  it("子が動き始めた後に切替が中止されても、生きている親の R2 の列には触れない", async () => {
    const c = cluster({ regions: 1 });
    try {
      await seeded(c);
      const base = c.splitServices();
      let swept = 0;
      const meta = {
        ...base.meta,
        commitSplit: async () => {
          swept = await c.collectR2Garbage("s-L");
          throw new ConflictError("crash before the decision");
        },
      };
      const before = objects(c, "sst-pages/r0/").length;
      await expect(c.run(c.splitter({ ...base, meta }).splitRegion("r0", MIDDLE, "s"))).rejects.toThrow(ConflictError);
      expect(swept).toBe(0);
      expect(objects(c, "sst-pages/r0/").length).toBeGreaterThan(before);
      expect(await keysOf(c, await capture(c))).toHaveLength(24);
    } finally {
      c.close();
    }
  });

  it("末尾が大きすぎれば R2 へ流し、WAL が長すぎれば .sst を作り直してから読む", async () => {
    const c = cluster({ regions: 1, mpp: { maxTailBytes: 200, maxWalEntries: 10, sstPageBytes: 200 } });
    try {
      const sql = await seeded(c);
      const seq = () => c.region("r0").store.currentSst()!.seq;
      const first = seq();
      const total = async () => show((await c.mpp().run(TOTALS)).rows);
      for (let i = 0; i < 8; i++) await sql.run(`INSERT INTO t VALUES (${200 + i}, 1)`);
      expect(await total()).toEqual(["32|3008"]);
      expect([seq(), c.region("r0").store.flushedSeq]).toEqual([first, first + 8]);
      for (let i = 0; i < 8; i++) await sql.run(`INSERT INTO t VALUES (${300 + i}, 1)`);
      await flushRegionWalToR2(c.rpc, c.r2, "r0");
      expect(await total()).toEqual(["40|3016"]);
      expect(seq()).toBe(first + 16);
    } finally {
      c.close();
    }
  });

  it("少ない件数で大量に書かれた Region も、重ねる版がメモリの上限を超えれば .sst を作り直して読む", async () => {
    const c = cluster({ regions: 1, mpp: { maxOverlayBytes: 6_000, sstPageBytes: 2_000 } });
    try {
      const sql = await seeded(c);
      await sql.run("CREATE TABLE big (id INTEGER PRIMARY KEY, v TEXT)");
      for (let i = 0; i < 4; i++)
        await sql.run(`INSERT INTO big VALUES ${Array.from({ length: 40 }, (_, k) => `(${i * 40 + k}, '${"x".repeat(50)}')`).join(", ")}`);
      const before = c.region("r0").store.currentSst()!;
      // 末尾が DO にしかなくても、R2 に届いていても同じ。
      const read = async () => show((await c.mpp().run("SELECT COUNT(*), SUM(length(v)) FROM big")).rows);
      expect(await read()).toEqual(["160|8000"]);
      expect(c.region("r0").store.currentSst()!.seq).toBeGreaterThan(before.seq);
      // 作り直しても減らない、固定した時刻の旧版そのものが上限を超える場合だけ、資源の上限として失敗する。
      const tiny = { maxOverlayBytes: 100 };
      const executor = new MppExecutor((c.executor() as unknown as { services: MppExecutorServices }).services, tiny);
      await sql.run("UPDATE big SET v = v || 'y'");
      const hold = await capture(c, "r0", "old");
      await sql.run("UPDATE big SET v = v || 'z'");
      const region = c.meta.routes()[0]!;
      const at = { pinId: "old", pinTs: hold.pinTs, schemaEpoch: c.meta.getCatalog().schemaEpoch };
      const plan = { kind: "v2_scan", outputTypes: ["mixed"], scanKind: "table", table: c.meta.getCatalog().tablesByFoldedName.get("big")!, exactHeaderMatched: false, outputSlots: [1], params: [] } as const;
      const spans = clip([encodeDataTableSpan(plan.table.tableId)], region.span);
      c.queryDo.beginQuery("q", Uint8Array.of(0), [1], Infinity);
      expect(await executor.runMap({ queryId: "q", stageId: 0, taskId: 0, at, spans, plan })).toBe(true);
      const [winner] = c.storedWinners("q");
      expect(decodeExchange(c.r2.objects.get(winner!.key)!)).toMatchObject({ batches: [], failure: { code: "RESOURCE_LIMIT" } });
    } finally {
      c.close();
    }
  });

  it(".sst を作る間に WAL が上限を超えて伸び続けても 1 回の書き出しで読み始め、同時に来た実行器は書き出しを重ねない", async () => {
    const c = cluster({ regions: 1, maxDelayMs: 2, mpp: { maxWalEntries: 2, sstPageBytes: 200 } });
    try {
      const sql = await c.run((async () => {
        const sql = new SqlEngine(c.client);
        await sql.run("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)");
        await sql.run(`INSERT INTO t VALUES ${Array.from({ length: 24 }, (_, i) => `(${i}, 0)`).join(", ")}`);
        return sql;
      })());
      const builds = new Set<unknown>();
      let next = 1_000;
      const rpc = (async (id: string, method: string, ...args: unknown[]) => {
        const res = await (c.rpc as Send)(id, method, ...args);
        if (method === "exportSnapshotPage") {
          builds.add(args[2]);
          await sql.run(`INSERT INTO t VALUES (${next++}, 1)`);
          await flushRegionWalToR2(c.rpc, c.r2, id);
        }
        return res;
      }) as RegionRpc;
      const executor: ExecutorRpc = { runMap: (t) => c.executor({ rpc }).runMap(t), runReduce: (q) => c.executor().runReduce(q) };
      // .sst がまだ 1 つもない Region を、3 つの問い合わせが同時に読む。
      const answers = await c.run(Promise.all([1, 2, 3].map(() => c.mpp(executor).run("SELECT COUNT(*) FROM t WHERE v = 0"))));
      expect(answers.map((a) => show(a.rows))).toEqual([["24"], ["24"], ["24"]]);
      expect(builds.size).toBe(1);
      expect(c.region("r0").store.flushedSeq - c.region("r0").store.currentSst()!.seq).toBeGreaterThan(2);
    } finally {
      c.close();
    }
  });

  it("WAL の番号に穴があれば、行を落とさずに失敗する", async () => {
    const c = cluster({ regions: 1 });
    try {
      const sql = await seeded(c);
      for (let i = 0; i < 4; i++) await sql.run(`INSERT INTO t VALUES (${200 + i}, 1)`);
      await flushRegionWalToR2(c.rpc, c.r2, "r0", c.region("r0").store.seq - 2);
      const snapshot = await capture(c);
      const { tailEntries: tail } = snapshot;
      expect(tail).toHaveLength(2);
      expect(await keysOf(c, snapshot)).toHaveLength(28);
      for (const tailEntries of [tail.slice(1), tail.slice(0, 1), [tail[0]!, tail[0]!, tail[1]!]])
        await expect(keysOf(c, { ...snapshot, tailEntries })).rejects.toThrow(/WAL gap/);
      await expect(keysOf(c, { ...snapshot, r2FlushedSeq: snapshot.r2FlushedSeq - 1 })).rejects.toThrow(/WAL gap/);
      for (const key of objects(c, "wal/r0/")) c.r2.objects.delete(key);
      await expect(keysOf(c, snapshot)).rejects.toThrow(MissingR2ObjectError);
    } finally {
      c.close();
    }
  });

  // .sst は書込を止めずにページごとに書くので、1 つの時点の写しではない。旧版の GC と墓標の回収も途中に挟む。
  it.each(SEEDS)("seed %i: 書込・GC・索引と列の変更の中で作った .sst からも、固定した全ての時刻が、索引を含めて Region の版と一致する", async (seed) => {
    const c = cluster({ seed, regions: 1, genMaxBatches: 2, maxDelayMs: 2, duplicateRate: 0.1, dropRate: 0.1, restartRate: 0.02, sstLeaseMs: 80, catalogLeaseMs: 10 });
    const rng = new SeededRng(seed * 101);
    try {
      const sql = await c.run(seeded(c, 60));
      let compared = 0;
      let changed = 0;
      // 表の行だけでなく、式索引・部分索引・生成列の索引のエントリも比べる。
      const all: KeySpan = { startKey: Uint8Array.of(0), endKey: Uint8Array.of(0xff) };
      const again = async <T,>(run: () => Promise<T>): Promise<T> => {
        for (;;)
          try {
            return await run();
          } catch (e) {
            if (!retryable(e)) throw e;
            await sleep(c.rt, rng.int(1, 10));
          }
      };
      await c.run((async () => {
        let done = false;
        const held: { pinId: string; snapshot: CapturedSnapshot; expected: string[] }[] = [];
        const writer = async () => {
          while (!done) {
            const id = rng.int(1, 80);
            const statement = rng.bool(0.35) ? `DELETE FROM t WHERE id BETWEEN ${id} AND ${id + rng.int(0, 4)}` : `INSERT OR REPLACE INTO t (id, v) VALUES (${id}, ${rng.int(0, 1000)})`;
            await again(() => sql.run(statement));
            await sleep(c.rt, rng.int(0, 4));
          }
        };
        const keeper = async () => {
          while (!done) {
            await c.maintain("r0", { sst: rng.bool(0.5), retentionMs: 0, pins: [] });
            await c.collectR2Garbage("r0");
            await sleep(c.rt, rng.int(0, 10));
          }
        };
        const ddl = async () => {
          const e = new SqlEngine(c.newWorker());
          const cycle = [
            "CREATE INDEX x ON t (v % 7, v)", "ALTER TABLE t ADD COLUMN w TEXT DEFAULT 'w'", "CREATE INDEX p ON t (v) WHERE v % 2 = 0",
            "ALTER TABLE t ADD COLUMN g AS (v || w)", "CREATE INDEX y ON t (g)", "DROP INDEX x", "DROP INDEX y", "ALTER TABLE t DROP COLUMN g", "ALTER TABLE t DROP COLUMN w", "DROP INDEX p",
          ];
          for (let i = 0; !done; i++) {
            await again(() => e.run(cycle[i % cycle.length]!));
            changed++;
            await sleep(c.rt, rng.int(0, 10));
          }
        };
        const reader = async () => {
          // 索引と列の変更が一巡するまで比べ続ける。
          for (let i = 0; i < 25 || (changed < 10 && i < 400); i++) {
            const pinId = "p" + i;
            const snapshot = await again(() => capture(c, "r0", pinId, undefined, all));
            held.push({ pinId, snapshot, expected: keysInRegion(c, "r0", snapshot.pinTs, all) });
            await sleep(c.rt, rng.int(0, 12));
            const pick = rng.int(0, held.length);
            const { pinId: chosen, snapshot: s, expected } = held[pick]!;
            expect(await keysOf(c, s, {}, all), chosen).toEqual(expected);
            compared++;
            if (rng.bool(0.6)) {
              c.region("r0").releaseSnapshotPin(chosen);
              held.splice(pick, 1);
            }
          }
          done = true;
        };
        await Promise.all([writer(), keeper(), ddl(), reader()]);
      })());
      expect(compared).toBeGreaterThanOrEqual(25);
      expect(changed).toBeGreaterThanOrEqual(10);
      if (process.env.STATS) console.log(seed, { compared, changed });
    } finally {
      c.close();
    }
  });
});

describe("R2 の回収", () => {
  it("途中で捨てられた .sst のページは、猶予が切れた後に消え、生き返った書き出しは登録を断られる", async () => {
    const c = cluster({ regions: 1 });
    try {
      const sql = await seeded(c);
      let pages = 0;
      let resume!: () => void;
      const stopped = new Promise<void>((done) => (resume = done));
      const rpc = (async (id: string, method: string, ...args: unknown[]) => {
        if (method === "exportSnapshotPage" && ++pages === 3) await stopped;
        return (c.rpc as Send)(id, method, ...args);
      }) as RegionRpc;
      const zombie = buildRegionSst(rpc, c.r2, "r0", "zombie", 200);
      await expect.poll(() => pages).toBe(3);
      const mine = () => objects(c, "sst-pages/r0/").filter((k) => k.includes("/zombie/")).length;
      expect(mine()).toBe(2);
      await sql.run("DELETE FROM t WHERE id = 1");
      await flushRegionWalToR2(c.rpc, c.r2, "r0");
      await buildRegionSst(c.rpc, c.r2, "r0", "good", 200);
      await c.collectR2Garbage("r0");
      expect(mine()).toBe(2);
      await c.rt.advanceBy(SST_LEASE_MS + 1);
      await c.collectR2Garbage("r0");
      expect(mine()).toBe(0);
      resume();
      await expect(zombie).rejects.toThrow(ConflictError);
      await c.collectR2Garbage("r0");
      const { seq } = c.region("r0").store;
      expect(new Set(objects(c, "sst-pages/r0/").map((k) => k.split("/")[3]))).toEqual(new Set(["good"]));
      expect(objects(c, "sst/r0/")).toEqual([sstKey("r0", seq)]);
      expect(objects(c, "wal/r0/")).toEqual([]);
      expect(await keysOf(c, await capture(c))).toHaveLength(23);
    } finally {
      c.close();
    }
  });

  it("分割の水和が猶予より長くかかっても、子が読んでいる .sst と WAL を消さない", async () => {
    const c = cluster({ regions: 1, split: { snapshotPageBytes: 200, catchUpLag: 0 } });
    try {
      const sql = await seeded(c);
      const base = c.splitServices();
      let deleted = -1;
      const rpc = (async (id: string, method: string, ...args: unknown[]) => {
        if (method === "installSnapshotPage" && deleted < 0) {
          deleted = 0;
          // 水和の最初のページの前に、書込が続き、親の .sst が新しくなり、猶予も切れる。
          await sql.run("UPDATE t SET v = v + 1 WHERE id <= 12");
          await flushRegionWalToR2(c.rpc, c.r2, "r0");
          await buildRegionSst(c.rpc, c.r2, "r0", "newer", 200);
          await c.rt.advanceBy(SST_LEASE_MS + 1);
          deleted = await c.collectR2Garbage("r0");
        }
        return (base.rpc as Send)(id, method, ...args);
      }) as RegionRpc;
      await c.run(c.splitter({ ...base, rpc }).splitRegion("r0", MIDDLE, "s"));
      expect(deleted).toBe(0);
      expect(c.meta.routes().map((r) => r.regionId)).toEqual(["s-L", "s-R"]);
      expect(show((await sql.run(TOTALS)).rows)).toEqual(["24|3012"]);
    } finally {
      c.close();
    }
  });

  it("目録まで置いてから止まった書き出しは、猶予が切れれば登録できず、同じ seq の新しい書き出しの目録は残る", async () => {
    const c = cluster({ regions: 1 });
    try {
      const sql = await seeded(c);
      await sql.run("DELETE FROM t WHERE id = 1");
      let resume!: () => void;
      const stopped = new Promise<void>((done) => (resume = done));
      const rpc = (async (id: string, method: string, ...args: unknown[]) => {
        if (method === "registerSst") await stopped;
        return (c.rpc as Send)(id, method, ...args);
      }) as RegionRpc;
      const { seq } = c.region("r0").store;
      const zombie = buildRegionSst(rpc, c.r2, "r0", "zombie", 200);
      await expect.poll(() => c.r2.objects.has(sstKey("r0", seq))).toBe(true);
      await c.rt.advanceBy(SST_LEASE_MS + 1);
      // 残すものを尋ねた後で、同じ seq の書き出しが目録を上書きする。
      const meddled = (async (id: string, method: string, ...args: unknown[]) => {
        const res = await (c.rpc as Send)(id, method, ...args);
        if (method === "r2Retention") await buildRegionSst(c.rpc, c.r2, "r0", "good", 200);
        return res;
      }) as RegionRpc;
      await collectRegionGarbage({ rpc: meddled, meta: c.metaRpc, r2: c.r2 }, "r0");
      resume();
      await expect(zombie).rejects.toThrow(ConflictError);
      expect(c.region("r0").store.currentSst()!.snapshotId).toBe("good");
      expect((await readSstManifest(c.r2, sstKey("r0", seq))).snapshotId).toBe("good");
      expect(objects(c, "sst-pages/r0/").some((k) => k.includes("/zombie/"))).toBe(false);
      expect(await keysOf(c, await capture(c))).toHaveLength(23);
    } finally {
      c.close();
    }
  });

  it("LIST が何ページにも分かれても .sst は 1 回で、WAL は 1 回に 1 ページ分ずつ片付く", async () => {
    const c = cluster({ regions: 1 });
    try {
      const sql = await seeded(c);
      // 1 回のフラッシュごとにオブジェクトが 1 つできる。
      for (let i = 0; i < 12; i++) {
        await sql.run("UPDATE t SET v = v + 1 WHERE id = 1");
        await flushRegionWalToR2(c.rpc, c.r2, "r0");
      }
      await c.rt.advanceBy(SST_LEASE_MS + 1);
      await buildRegionSst(c.rpc, c.r2, "r0", "good", 200);
      const r2: R2BucketBackend = Object.assign(Object.create(c.r2) as typeof c.r2, {
        list: async ({ prefix, cursor = "" }: { prefix: string; cursor?: string }) => {
          const rest = objects(c, prefix).filter((key) => key > cursor);
          const page = rest.slice(0, 5);
          return { objects: page.map((key) => ({ key, size: 0 })), truncated: rest.length > 5, cursor: page.at(-1) };
        },
      });
      const wal = () => objects(c, "wal/r0/").length;
      const before = wal();
      expect(before).toBeGreaterThan(10);
      expect(objects(c, "sst-pages/r0/").length).toBeGreaterThan(10);
      await collectRegionGarbage({ rpc: c.rpc, meta: c.metaRpc, r2 }, "r0");
      expect(objects(c, "sst-pages/r0/").every((k) => k.includes("/good/"))).toBe(true);
      expect(wal()).toBe(before - 5);
      while (wal()) await collectRegionGarbage({ rpc: c.rpc, meta: c.metaRpc, r2 }, "r0");
      expect(await keysOf(c, await capture(c))).toHaveLength(24);
    } finally {
      c.close();
    }
  });

  it("回収の途中で始まった書き出しのページを消さない", async () => {
    for (const when of ["list", "retention"]) {
      const c = cluster({ regions: 1 });
      try {
        await seeded(c);
        await c.rt.advanceBy(SST_LEASE_MS + 1);
        let built = false;
        const build = async (id: string) => {
          if (built) return;
          built = true;
          await buildRegionSst(c.rpc, c.r2, "r0", id, 200);
        };
        // 1 つ目は候補を数えている間に、2 つ目は残すものを尋ねた直後に、書き出しが丸ごと終わる。
        const r2: R2BucketBackend = Object.assign(Object.create(c.r2) as typeof c.r2, {
          list: async (o: { prefix: string }) => {
            if (when === "list") await build("during");
            return c.r2.list(o);
          },
        });
        const rpc = (async (id: string, method: string, ...args: unknown[]) => {
          const res = await (c.rpc as Send)(id, method, ...args);
          if (when === "retention" && method === "r2Retention") await build("during");
          return res;
        }) as RegionRpc;
        await collectRegionGarbage({ rpc, meta: c.metaRpc, r2 }, "r0");
        expect(c.region("r0").store.currentSst()!.snapshotId).toBe("during");
        expect(await keysOf(c, await capture(c))).toHaveLength(24);
        expect(c.r2.objects.has(sstKey("r0", c.region("r0").store.seq))).toBe(true);
      } finally {
        c.close();
      }
    }
  });
});

describe("QueryDO (Q8)", () => {
  const id = (taskId: number, attemptId: string) => ["q", 0, taskId, attemptId, `k/${taskId}/${attemptId}`] as const;
  const spec = Uint8Array.of(1, 2, 3);
  function node() {
    let now = 1_000;
    let db = new SqliteBackend();
    let query = new QueryDO(db, { now: () => now });
    return {
      get q() {
        return query;
      },
      restart: () => (query = new QueryDO((db = db.crashRestart()), { now: () => now })),
      pass: (ms: number) => (now += ms),
    };
  }
  /** 全タスクに勝者がいて、Reduce の権利が token にある。 */
  function reducing(token = "r1") {
    const n = node();
    n.q.beginQuery("q", spec, [2], 9_999);
    for (const t of [0, 1]) {
      n.q.registerAttempt(...id(t, "a"));
      n.q.registerAttemptCommit(...id(t, "a"));
    }
    expect(n.q.startReduce("q", token)).toMatchObject({ status: "granted", inputs: [{ taskId: 0, key: "k/0/a" }, { taskId: 1, key: "k/1/a" }] });
    return n;
  }

  it("勝者は最初に書き終えた試行 1 つに決まり、再送・別の試行・再起動では変わらない", () => {
    const n = node();
    expect(n.q.progress("q")).toBeNull();
    expect(n.q.beginQuery("q", spec, [2, 1], 9_999).missing).toHaveLength(3);
    // 同じ名前でもう一度始めても、最初の中身のまま進みだけを返す。
    expect(n.q.beginQuery("q", Uint8Array.of(9), [7], 1)).toEqual(n.q.progress("q"));
    for (const a of ["a", "b"]) expect(n.q.registerAttempt(...id(0, a))).toBe(true);
    expect(n.q.registerAttempt(...id(5, "x"))).toBe(false);
    expect(n.q.registerAttemptCommit(...id(0, "unknown"))).toBeNull();
    expect(n.q.registerAttemptCommit(...id(0, "b"))).toBe("b");
    expect(n.q.startReduce("q", "r")).toMatchObject({ status: "waiting", missing: [{ taskId: 1 }, { stageId: 1, taskId: 0 }] });
    n.restart();
    for (const a of ["a", "b", "b"]) expect(n.q.registerAttemptCommit(...id(0, a))).toBe("b");
    expect(n.q.registerAttempt(...id(0, "c"))).toBe(false);
    expect(n.q.progress("q")!.missing).toHaveLength(2);
  });

  it("答えは 1 度だけ決まり、権利を失った Reduce と後からの取消・失敗では変わらず、再起動しても同じ", () => {
    // 1 行の BLOB に収まらない大きさの結果も、終端の状態と同じトランザクションで残る。
    const result = new Uint8Array(3_500_000).map((_, i) => i * 7);
    const n = reducing();
    const inputs = [{ queryId: "q", stageId: 0, taskId: 0, attemptId: "a" }];
    n.restart();
    n.q.startReduce("q", "r2");
    expect(n.q.publishResult("q", "r1", Uint8Array.of(9), inputs)).toEqual({ state: "running" });
    // 大きな配列を 1 要素ずつ比べると遅いので、中身の一致だけを先に 1 つの真偽値にする。
    const brief = (a: QueryAnswer) => (a.state === "completed" ? { ...a, result: Buffer.compare(a.result, result) === 0 } : a);
    const done = { state: "completed", result: true, inputs };
    expect(brief(n.q.publishResult("q", "r2", result, inputs))).toEqual(done);
    for (const later of [
      () => n.q.publishResult("q", "r2", Uint8Array.of(9), []),
      () => n.q.cancelQuery("q"),
      () => n.q.failQuery("q", { message: "x", code: "y" }),
      () => n.restart().progress("q")!.answer,
    ]) expect(brief(later())).toEqual(done);
    const late = n.q.startReduce("q", "r3");
    expect(late.status === "ended" && brief(late.answer)).toEqual(done);

    for (const close of ["cancel", "fail"] as const) {
      const m = reducing();
      const answer = close === "cancel" ? m.q.cancelQuery("q") : m.q.failQuery("q", { message: "m", code: "c" });
      expect(m.q.publishResult("q", "r1", result, inputs)).toEqual(answer);
      expect(m.restart().progress("q")!.answer).toEqual(answer);
      expect(answer).not.toHaveProperty("result");
    }
  });

  it("続いている間は勝者の決まったタスクの敗者だけを、終わった後は遅れて届いた分まで消す", async () => {
    const c = cluster({ regions: 1 });
    try {
      const { r2 } = c;
      const n = node();
      const put = (t: number, a: string) => r2.put(`k/${t}/${a}`, spec);
      n.q.beginQuery("q", spec, [2], 9_999);
      for (const [t, a] of [[0, "a"], [0, "b"], [0, "late"], [1, "a"]] as const) n.q.registerAttempt(...id(t, a));
      for (const [t, a] of [[0, "a"], [0, "b"], [1, "a"]] as const) await put(t, a);
      n.q.registerAttemptCommit(...id(0, "a"));
      n.q.registerAttemptCommit(...id(0, "b"));
      // タスク 1 は書き終えているが、知らせがまだ届いていない。消せば勝者の出力を失う。
      expect(await n.q.gcQueryExchange("q", r2)).toEqual({ deleted: 2, pending: 3 });
      expect([...r2.objects.keys()]).toEqual(["k/0/a", "k/1/a"]);
      n.q.cancelQuery("q");
      n.restart();
      expect(n.q.registerAttempt(...id(1, "new"))).toBe(false);
      expect(await n.q.gcQueryExchange("q", r2)).toEqual({ deleted: 3, pending: 2 });
      expect(r2.objects.size).toBe(0);
      await put(0, "late");
      expect(n.q.registerAttemptCommit(...id(1, "a"))).toBeNull();
      expect(await n.q.gcQueryExchange("q", r2)).toEqual({ deleted: 2, pending: 1 });
      expect(r2.objects.size).toBe(0);
    } finally {
      c.close();
    }
  });

  it("進行役の消えた問い合わせは期限で失敗し、答えは保持期間の後に忘れる", async () => {
    const c = cluster({ regions: 1 });
    try {
      const n = node();
      n.q.beginQuery("q", spec, [1], 5_000);
      expect(await n.q.maintain(c.r2)).toBe(1);
      expect(n.q.progress("q")!.answer.state).toBe("running");
      n.pass(5_000);
      expect(await n.q.maintain(c.r2)).toBe(1);
      expect(n.q.progress("q")!.answer).toMatchObject({ state: "failed", error: { code: "SQLITE_INTERRUPT" } });
      n.pass(QUERY_RETENTION_MS);
      expect(await n.q.maintain(c.r2)).toBe(0);
      expect(n.q.progress("q")).toBeNull();
    } finally {
      c.close();
    }
  });
});

describe("進行役 MppEngine", () => {
  it("同じ queryId には、行が変わった後でも、別の Worker からでも、最初の答えを返す", async () => {
    const c = cluster({ regions: 4, mpp: { attemptTimeoutMs: 50 } });
    try {
      const sql = await seeded(c);
      const first = await c.run(c.mpp().run(TOTALS, [], { queryId: "q" }));
      await sql.run("DELETE FROM t");
      c.restartQuery();
      c.newWorker();
      expect(await c.run(c.mpp(undefined, c.workers.at(-1)).run(TOTALS, [], { queryId: "q" }))).toEqual(first);
      expect(show((await c.run(c.mpp().run(TOTALS))).rows)).toEqual(["0|NULL"]);
      for (const { regionId } of c.meta.routes()) expect(c.region(regionId).store.snapshotPins()).toEqual([]);
      expect(objects(c, "mpp/")).toEqual([]);
    } finally {
      c.close();
    }
  });

  it("進行役がどの要求の手前で消えても、次の進行役が勝者を引き継いで同じ時刻の答えを 1 つだけ出す", async () => {
    let boundaries = 0;
    for (let crashAt = 1; ; crashAt++) {
      const c = cluster({ regions: 2, mpp: { attemptTimeoutMs: 50 } });
      try {
        const sql = await seeded(c);
        let left = crashAt;
        const dying = <T extends object>(target: T): T =>
          new Proxy(target, {
            get: (t, k) => {
              const call = Reflect.get(t, k) as unknown;
              return typeof call === "function" ? (...a: unknown[]) => (--left > 0 ? (call as (...x: unknown[]) => unknown)(...a) : never) : call;
            },
          });
        const engine = c.mpp(dying(c.executorRpc));
        Object.assign(engine as unknown as { services: object }, {
          services: { ...(engine as unknown as { services: object }).services, rpc: new Proxy(c.rpc, { apply: (f, _, a) => (--left > 0 ? Reflect.apply(f, undefined, a) : never) }), query: dying(c.queryRpc) },
        });
        const first = engine.run(TOTALS, [], { queryId: "q" }).then(() => "done");
        const result = await c.run((async () => {
          const ended = await Promise.race([first, sleep(c.rt, 5_000).then(() => "crashed")]);
          const before = c.queryDo.progress("q");
          const winners = c.storedWinners("q");
          await sql.run("UPDATE t SET v = v + 1 WHERE id = 1");
          const res = await c.mpp().run(TOTALS, [], { queryId: "q" });
          // 計画を預けた後なら、その時刻の答え。預ける前なら、まだ何も始まっていない。
          expect(show(res.rows)).toEqual([before ? "24|3000" : "24|3001"]);
          expect(c.storedWinners("q")).toEqual(expect.arrayContaining(winners));
          expect(exactlyOnce(c, "q")).toBe(true);
          return ended;
        })());
        boundaries++;
        if (result === "done") break;
      } finally {
        c.close();
      }
    }
    expect(boundaries).toBeGreaterThan(8);
  });

  it("評価の誤りは Tier 1 と同じ誤りで返り、評価されない行や副問い合わせの誤りは見えない", async () => {
    const c = cluster({ regions: 4 });
    try {
      const sql = await seeded(c);
      const max = (2n ** 63n - 1n).toString();
      await sql.run(`INSERT INTO t VALUES (1000, ${max}), (1001, -9223372036854775808)`);
      const tiers = async (q: string) => {
        const runs = [() => sql.run(q), () => c.run(c.mpp().run(q))] as (() => Promise<OracleResult>)[];
        return Promise.all(runs.map((run) => run().then((r) => show(r.rows).join(), (e: Error) => e.message)));
      };
      const [a, b] = await tiers("SELECT SUM(v) FROM t WHERE id <> 1001");
      expect(b).toBe(a);
      expect(a).toMatch(/integer overflow/);
      expect(await tiers("SELECT MAX(abs(v)) FROM t")).toEqual(["integer overflow", "integer overflow"]);
      expect(await tiers("SELECT CASE WHEN COUNT(*) > 0 THEN 'ok' ELSE (SELECT MAX(abs(v)) FROM t) END FROM t")).toEqual(["ok", "ok"]);
      // 失敗も答えなので、やり直さずに残る。
      await expect(c.run(c.mpp().run("SELECT MAX(abs(v)) FROM t", [], { queryId: "bad" }))).rejects.toThrow(SqlError);
      expect(c.queryDo.progress("bad")!.answer).toEqual({ state: "failed", error: { message: "integer overflow", code: "SQLITE_ERROR" } });
      expect(objects(c, "mpp/")).toEqual([]);
    } finally {
      c.close();
    }
  });

  it("SELECT 1 つ以外は文の形だけで断り、取り消した問い合わせは後から答えを出さない", async () => {
    const c = cluster({ regions: 2, mpp: { attemptTimeoutMs: 50 } });
    try {
      await seeded(c);
      for (const q of ["DELETE FROM t", "SELECT 1; SELECT 2", "CREATE TABLE u (a)", "BEGIN"])
        await expect(c.mpp().run(q), q).rejects.toThrow(UnsupportedError);
      expect(c.storedQueryRows().queries).toBe(0);
      const engine = c.mpp();
      let cancelled = "";
      const executor: ExecutorRpc = {
        runMap: (t) => c.executor().runMap(t),
        runReduce: async (q) => {
          cancelled = await engine.cancel(q);
          return c.executor().runReduce(q);
        },
      };
      await expect(c.run(c.mpp(executor).run(TOTALS, [], { queryId: "q" }))).rejects.toThrow(/cancelled/);
      expect(cancelled).toBe("cancelled");
      await expect(c.run(c.mpp().run(TOTALS, [], { queryId: "q" }))).rejects.toThrow(/cancelled/);
      expect(objects(c, "mpp/")).toEqual([]);
    } finally {
      c.close();
    }
  });

  it("全 Region に適用した後、公開の前に止まった DDL は、分散問い合わせが公開まで進めて新しい版で読む", async () => {
    const c = cluster({ regions: 4, catalogLeaseMs: 1 });
    try {
      const sql = await seeded(c);
      const { finishDdl } = c.meta;
      c.meta.finishDdl = () => {
        throw Error("crash before publishing");
      };
      await expect(c.run(sql.run("ALTER TABLE t ADD COLUMN w INTEGER DEFAULT 3"))).rejects.toMatchObject({
        name: "CommitOutcomeUnknownError",
        code: "COMMIT_OUTCOME_UNKNOWN",
        cause: expect.objectContaining({ message: expect.stringMatching(/crash/) }),
      });
      c.meta.finishDdl = finishDdl;
      expect(c.region("r0").schemaEpoch).toBe(c.meta.getCatalog().schemaEpoch + 1);
      c.newWorker();
      const { rows } = await c.run(c.mpp(undefined, c.workers.at(-1)).run("SELECT COUNT(*), SUM(v) FROM t"));
      expect(show(rows)).toEqual(["24|3000"]);
      expect(show((await c.run(c.mpp(undefined, c.workers.at(-1)).run("SELECT SUM(w) FROM t"))).rows)).toEqual(["72"]);
    } finally {
      c.close();
    }
  });

  it("LIMIT に届いたら、残りのページを読まずに終わる", async () => {
    const c = cluster({ regions: 1 });
    try {
      await seeded(c, 300);
      const pages = objects(c, "sst-pages/r0/").length;
      expect(pages).toBeGreaterThan(30);
      const gets = c.r2.counts.get;
      expect((await c.mpp().run("SELECT id FROM t LIMIT 3")).rows).toHaveLength(3);
      expect(c.r2.counts.get - gets).toBeLessThan(10);
    } finally {
      c.close();
    }
  });

  it("8 Region を読んでも、同時に待つ Region の RPC と R2 の要求は 4 本まで", async () => {
    const c = cluster({ regions: 8, maxDelayMs: 5, mpp: { sstPageBytes: 200 } });
    try {
      const sql = await c.run(seeded(c, 200));
      await c.run(sql.run("UPDATE t SET v = v + 1"));
      for (const { regionId } of c.meta.routes()) await c.run(flushRegionWalToR2(c.rpc, c.r2, regionId));
      c.resetRpcStats();
      let now = 0;
      let peak = 0;
      const r2: R2BucketBackend = new Proxy(c.r2, {
        get: (t, k) => {
          const call = Reflect.get(t, k) as unknown;
          if (typeof call !== "function") return call;
          return async (...a: unknown[]) => {
            peak = Math.max(peak, ++now);
            return (call as (...x: unknown[]) => Promise<unknown>).apply(t, a).finally(() => now--);
          };
        },
      });
      // 1 つの実行器の中の並行度を見るため、タスクは 1 つずつ走らせる。
      let turn = Promise.resolve<unknown>(undefined);
      const executor: ExecutorRpc = {
        runMap: (t) => (turn = turn.then(() => c.executor({ r2 }).runMap(t))) as Promise<boolean>,
        runReduce: (q) => c.executor({ r2 }).runReduce(q),
      };
      const { rows } = await c.run(c.mpp(executor).run(TOTALS));
      expect(show(rows)).toEqual([`200|${(200 * 201) / 2 * 10 + 200}`]);
      expect(peak).toBe(4);
      expect(c.maxInFlightRegionRpcs).toBe(4);
    } finally {
      c.close();
    }
  });
});

// ---------------------------------------------------------------------------
// 3. 規則 4: SQLite = Tier 1 = Tier 2
// ---------------------------------------------------------------------------

/** Region ごとに、R2 に届いた位置・.sst の新しさ・ページの切れ目をばらばらに進める。 */
async function scatter(c: Cluster, rng: SeededRng) {
  for (const { regionId } of c.meta.routes()) {
    const { seq, flushedSeq } = c.region(regionId).store;
    if (rng.bool(0.5)) await flushRegionWalToR2(c.rpc, c.r2, regionId, rng.int(flushedSeq, seq + 1));
    if (rng.bool(0.3)) await buildRegionSst(c.rpc, c.r2, regionId, c.rt.uuid(), rng.pick([300, 2_000, 1 << 20]));
    if (rng.bool(0.2)) c.restartRegion(regionId);
    if (rng.bool(0.3)) await c.collectR2Garbage(regionId);
  }
}

interface ThreeWayOptions {
  readonly regions?: readonly (1 | 2 | 4 | 8)[];
  readonly seed?: number;
  readonly faults?: Faults;
  readonly sstLeaseMs?: number;
  /** 陰性対照: Tier 2 の Map に渡す仕事を書き換える。 */
  readonly corrupt?: (task: MapTask) => MapTask;
}

class ThreeWay {
  readonly oracle = new SqliteOracle();
  readonly regions: readonly (1 | 2 | 4 | 8)[];
  readonly clusters: readonly Cluster[];
  readonly engines: readonly SqlEngine[];
  readonly rng: SeededRng;
  queries = 0;
  /** 流した文。乱択の試験が失敗したときに、再現を書くために出す。 */
  readonly log: string[] = [];
  /** SQLite でも失敗した問い合わせの数。 */
  failed = 0;
  /** 使われた Coprocessor の形。押し下げた経路を実際に通ったことを確かめる。 */
  readonly shapes = new Set<string>();

  constructor(private readonly opts: ThreeWayOptions = {}) {
    this.regions = opts.regions ?? [1, 4, 8];
    this.clusters = this.regions.map((regions) =>
      cluster({ seed: opts.seed, regions, splitTables: [1, 2, 3], skewMs: [160, -80, 40, -120, 95, -35, 15, -150], maxBatchRows: 3, genMaxBatches: 5, faults: opts.faults, sstLeaseMs: opts.sstLeaseMs }),
    );
    this.engines = this.clusters.map((c) => new SqlEngine(c.client));
    this.rng = new SeededRng(opts.seed ?? 42);
  }

  async exec(sql: string, params: SqlValue[] = []) {
    this.log.push(sql);
    this.oracle.run(sql, params);
    for (const e of this.engines) await e.run(sql, params);
  }
  /** 失敗してもよい文。どの配置でも SQLite と同じ文言で失敗するか、同じように通る。通れば true。 */
  async attempt(sql: string): Promise<boolean> {
    this.log.push(sql);
    const outcome = async (run: () => Promise<unknown> | unknown) => {
      try {
        await run();
        return "ok";
      } catch (e) {
        if (!(e instanceof SqlError) && !(e as { code?: string }).code) throw e;
        return (e as Error).message;
      }
    };
    const expected = await outcome(() => this.oracle.run(sql));
    for (const [i, e] of this.engines.entries()) expect(await outcome(() => this.clusters[i]!.run(e.run(sql))), `${this.regions[i]} Region: ${sql}`).toBe(expected);
    return expected === "ok";
  }
  /**
   * sorted でない問い合わせは行の順を問わない。free は、SQLite がグループの中のどの行の値を返してもよい問い合わせで、
   * Tier 1 と Tier 2 が同じ行を選ぶことだけを確かめる。
   * during は、Tier 2 が時刻を固定してから最初のタスクが読み始めるまでの間に流す文。答えには現れない。
   */
  async query(sql: string, { sorted = /ORDER BY[^()]*$/i.test(sql), params = [], free = false, during }: { sorted?: boolean; params?: SqlValue[]; free?: boolean; during?: (i: number) => Promise<void> } = {}) {
    this.queries++;
    this.log.push(sql);
    const attempt = async (run: () => Promise<OracleResult> | OracleResult) => {
      try {
        return { result: await run() };
      } catch (e) {
        return { error: (e as Error).message };
      }
    };
    let expected = await attempt(() => this.oracle.run(sql, params));
    if (!expected.result) this.failed++;
    for (const [i, c] of this.clusters.entries()) {
      await scatter(c, this.rng);
      const executor = c.executorRpc;
      let started = false;
      const tiers = {
        "Tier 1": await attempt(() => c.run(this.engines[i]!.run(sql, params))),
        "Tier 2": await attempt(() =>
          c.run(c.mpp({
            runMap: async (t) => {
              const { partialAgg, topN, limit, filter, scanKind, index } = t.plan;
              const used = { partialAgg, topN, limit, filter, [scanKind]: true, index_expr: index?.keyColumns.find((k) => k.expr), index_partial: index?.whereExpr };
              for (const [name, on] of Object.entries(used)) if (on !== undefined) this.shapes.add(name);
              if (during && !started) {
                started = true;
                await during(i);
              }
              return executor.runMap(this.opts.corrupt?.(t) ?? t);
            },
            runReduce: (q) => executor.runReduce(q),
          }).run(sql, params)),
        ),
      };
      if (during && !started) await c.run(during(i));
      if (free) expected = tiers["Tier 1"];
      for (const [tier, actual] of Object.entries(tiers)) {
        const at = `${tier}, ${this.regions[i]} Region: ${sql}`;
        if (!expected.result) {
          expect(actual.error, at).toBe(expected.error);
          continue;
        }
        if (!actual.result) throw Error(`${at}\n${actual.error}`);
        const cmp = compareStrictResults(expected.result, actual.result, { sortMode: sorted ? "nosort" : "rowsort", distinguishNegZero: true });
        if (!cmp.ok) throw Error(`${at}\n${cmp.diff}`);
      }
    }
  }
  close() {
    this.oracle.close();
    for (const c of this.clusters) c.close();
  }
}

/**
 * 表の定義の機能 (VIRTUAL・STORED の生成列、CHECK、STRICT、式索引、部分索引) を乱択で組み合わせた表 t に、書込・ALTER TABLE・索引の
 * 作り直し・Split を挟みながら、問い合わせを 3 者で突き合わせる。R2 の状態は query が毎回ばらすので、.sst と WAL には、
 * 版の違う行 (後から足した列のスロットがない行、消した列の値が残る行) が混ざる。
 * 4 回に 1 回は、定義の変更と書込を、Tier 2 が時刻を固定した後、最初のタスクが読む前に流す。
 */
async function tableFeatures(seed: number, opts: Pick<ThreeWayOptions, "faults" | "corrupt"> = {}) {
  const env = new ThreeWay({ regions: [1, 4], seed, ...opts });
  const stats = { ddl: 0, writes: 0, splits: 0, during: 0, shortRows: 0, droppedValues: 0 };
  const rng = new SeededRng(seed * 6151 + 11);
  const strict = rng.int(0, 3) === 0;
  const MAX_ID = 30;
  /** 書ける列。 */
  let cols = ["a", "b", "c"];
  let g = rowExprGen(rng, cols);
  const pick = <T,>(xs: readonly T[]): T => xs[rng.int(0, xs.length)]!;
  const type = () => (strict ? pick(["ANY", "ANY", "ANY", "TEXT", "INT"]) : g.type());
  /** 生成列の型。REAL の生成列の整数値を式が写すと、SQLite は型を失う (docs/overview.md) ので作らない。 */
  const generatedType = () => type().replace("REAL", "NUMERIC");
  /** 索引や生成列に使った式と、部分索引の述語。問い合わせも同じものを使い、索引で引かせる。 */
  let keys: string[] = [];
  let preds: string[] = [];
  /** 索引の先頭の列と、その列だけの述語。索引だけを読んで答えられる。 */
  let covered: { readonly column: string; readonly pred: string }[] = [];
  let names = 0;
  const valid = (expr: string) => {
    try {
      env.oracle.run(`SELECT ${expr} FROM t LIMIT 0`);
      return true;
    } catch {
      return false;
    }
  };
  /** 列の並びを SQLite に聞き直す。使えなくなった式は捨てる。 */
  const refresh = () => {
    const info = env.oracle.run("SELECT name, hidden FROM pragma_table_xinfo('t') WHERE name NOT IN ('id', 'big')").rows.map((r) => r.map((v) => String((v as { value: unknown }).value)));
    cols = info.filter(([, hidden]) => hidden === "0").map(([name]) => name!);
    g = rowExprGen(rng, info.map(([name]) => name!));
    [keys, preds] = [keys.filter(valid), preds.filter(valid)];
    covered = covered.filter((x) => valid(x.column) && valid(x.pred));
  };
  const key = () => (keys.length && rng.int(0, 4) ? pick(keys) : g.term());
  const pred = () => (preds.length && rng.int(0, 3) ? pick(preds) : g.cond());
  const fresh = (prefix: string) => prefix + ++names;
  const createIndex = () => {
    if (rng.int(0, 3) === 0) {
      const column = g.col();
      const p = rowExprGen(rng, [column]).cond();
      preds.push(p);
      covered.push({ column, pred: p });
      return `CREATE INDEX ${fresh("i")} ON t (${column}${pick(["", " DESC", `, ${g.computed()}`])}) WHERE ${p}`;
    }
    const [k, p] = [g.computed(), g.cond()];
    const list = pick([k, k, `${k}, ${g.col()} DESC`, g.col(), `${g.col()}, ${k}`, `${g.col()}, ${k}`]);
    const partial = rng.int(0, 2) === 0;
    keys.push(...(list.includes(k) ? [k] : [list]));
    if (partial) preds.push(p);
    return `CREATE ${rng.int(0, 5) ? "" : "UNIQUE "}INDEX ${fresh("i")} ON t (${list})${partial ? ` WHERE ${p}` : ""}`;
  };
  const alter = (): string =>
    pick([
      () => `ALTER TABLE t ADD COLUMN ${fresh("d")} ${type()} DEFAULT ${g.value()}`,
      () => `ALTER TABLE t ADD COLUMN ${fresh("d")} ${type()} DEFAULT ${g.value()}`,
      () => `ALTER TABLE t ADD COLUMN ${fresh("v")} ${generatedType()} AS (${g.computed()})`,
      () => `ALTER TABLE t ADD COLUMN ${fresh("d")} ${type()} NOT NULL DEFAULT ${pick(["1", "'b'"])} CHECK (${g.cond()} OR id > 0)`,
      // 式や索引の使う列は消せないので、使われていない列を多めに選ぶ。
      () => `ALTER TABLE t DROP COLUMN ${pick(["junk", ...cols.filter((c) => /^(junk|d\d+)$/.test(c)), g.col()])}`,
      () => (cols.includes("junk") ? "ALTER TABLE t DROP COLUMN junk" : `ALTER TABLE t ADD COLUMN junk ${type()} DEFAULT ${g.value()}`),
      // 消した列と同じ名前の列。消した値が戻ってはならない。
      () => `ALTER TABLE t ADD COLUMN junk ${type()} DEFAULT ${g.value()}`,
      () => `ALTER TABLE t RENAME COLUMN ${g.col()} TO ${fresh("r")}`,
      () => `DROP INDEX i${rng.int(1, names + 2)}`,
      createIndex,
      createIndex,
    ])();
  const write = () => randomWrite(rng, g, cols, { excluded: false, named: true, maxId: MAX_ID });
  const query = () => {
    if (covered.length && rng.int(0, 4) === 0) {
      const { column, pred: p } = pick(covered);
      return pick([`SELECT ${column} FROM t WHERE ${p}`, `SELECT count(*), sum(length(${column})) FROM t WHERE ${p}`, `SELECT id, ${column} FROM t WHERE (${p}) AND ${column} >= ${g.value()}`]);
    }
    const [x, y] = [g.col(), g.col()];
    const k = key();
    return pick([
      () => "SELECT * FROM t",
      () => `SELECT * FROM t WHERE ${g.cond()}`,
      () => `SELECT * FROM t WHERE (${pred()}) AND ${g.cond()}`,
      () => `SELECT id, ${g.term()} FROM t WHERE ${k} ${pick(["=", "<", ">=", "IS"])} ${g.value()}`,
      () => `SELECT ${k} FROM t WHERE ${k} IS NOT NULL`,
      () => `SELECT ${k} FROM t WHERE ${pred()}`,
      () => `SELECT ${x} FROM t WHERE ${x} ${pick(["=", "<", ">="])} ${g.value()}`,
      () => `SELECT count(*), count(${k}), sum(length(${k})) FROM t WHERE ${pred()}`,
      () => `SELECT count(*), count(${x}), min(id), max(id), sum(length(${x})), count(DISTINCT ${y}) FROM t WHERE ${g.cond()}`,
      () => `SELECT count(*), min(id), sum(length(${g.term()})) FROM t GROUP BY ${/[a-z]/i.test(k) ? k : g.col()}`,
      () => `SELECT id, ${k} FROM t ORDER BY ${k}${pick(["", " DESC"])}, id LIMIT ${rng.int(1, 12)}`,
      () => `SELECT x.id, y.id FROM t x JOIN t y ON x.${x} = y.${y} WHERE x.id < 10`,
      () => `SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t y WHERE y.${x} = t.${y} AND y.id <> t.id)`,
      () => `SELECT id, row_number() OVER (PARTITION BY ${k} ORDER BY id) FROM t`,
    ])();
  };
  /** 定義を変える文を 1 つ流し、列の並びを聞き直す。 */
  const change = async () => {
    if (await env.attempt(alter())) stats.ddl++;
    refresh();
  };
  const split = async () => {
    for (const c of env.clusters) {
      const { tableId } = c.meta.getCatalog().tablesByFoldedName.get("t")!;
      const at = encodeDataSlotPrefix(tableId, rng.int(1, 0xffff));
      const owner = c.meta.routes().find((r) => compareBytes(r.span.startKey, at) < 0 && compareBytes(at, r.span.endKey) < 0);
      if (!owner) continue;
      await c.run(c.splitter().splitRegion(owner.regionId, at, c.rt.uuid()));
      stats.splits++;
    }
  };
  /** 今の版より短い行と、消した列の値が残る行を数える。混ざっていなければ、この試験は何も確かめていない。 */
  const census = () => {
    for (const c of env.clusters) {
      const table = c.meta.getCatalog().tablesByFoldedName.get("t")!;
      for (const { regionId } of c.meta.routes())
        for (const { key: k, value } of c.region(regionId).store.exportPage(null, Infinity).latest) {
          const header = decodeDataKeyHeader(k);
          if (!value || header?.tableId !== table.tableId || header.kind !== 0) continue;
          const row = decodeRawRow(value);
          if (row.length < table.physicalSlots.length) stats.shortRows++;
          if (table.physicalSlots.some((s) => s.dropped && row[s.slotIndex])) stats.droppedValues++;
        }
    }
  };
  try {
    const id = pick(["INTEGER PRIMARY KEY", "INT PRIMARY KEY"]);
    const options = [...(strict ? ["STRICT"] : []), ...(rng.int(0, 4) === 0 ? ["WITHOUT ROWID"] : [])];
    const generated = [g.computed(), g.computed()];
    keys.push("v", "s");
    await env.exec(
      `CREATE TABLE t (id ${id}, junk ${type()}, ${cols.map((c) => `${c} ${type()}`).join(", ")}, v ${generatedType()} AS (${generated[0]}), s ${generatedType()} AS (${generated[1]}) STORED, w ${strict ? "ANY" : ""} AS (v || 'x'), ` +
        // 行の外に置かれる大きな値。索引のキーには 64 KiB の上限があるので、そのままでは使わず、計算した短い値だけを使わせる。
        `big TEXT, bl INT AS (length(big)), bs TEXT AS (substr(big, 1, 2) || c)` +
        `${rng.int(0, 3) ? "" : `, CHECK (${g.cond()} OR id % 3 > 0)`}) ${options.join(", ")}`,
    );
    refresh();
    for (let i = 1; i <= MAX_ID; i++) await env.attempt(`INSERT INTO t (id, ${cols.join(", ")}) VALUES (${i}, ${cols.map(() => g.value()).join(", ")})`);
    if (rng.int(0, 2)) await env.exec(`UPDATE t SET big = 'q' || replace(hex(zeroblob(35000)), '0', 'z') WHERE id % 9 = ${rng.int(0, 9)}`);
    await env.attempt(createIndex());
    for (let round = 0; round < 6; round++) {
      for (let i = 0; i < 3; i++) if (await env.attempt(write())) stats.writes++;
      if (round % 3 === 1) await split();
      if (rng.int(0, 3)) await change();
      census();
      for (let i = 0; i < 4; i++) await env.query(query());
      if (rng.int(0, 3)) continue;
      // 固定した後に流す文は、Region ごとに流してから、SQLite に流して答えを合わせる。
      const statements = [write(), alter(), "INSERT OR REPLACE INTO t (id) VALUES (1), (2), (3)", "DELETE FROM t WHERE id % 4 = 0"];
      const outcomes: boolean[][] = env.clusters.map(() => []);
      await env.query(query(), {
        during: async (i) => {
          for (const sql of statements)
            outcomes[i]!.push(await env.engines[i]!.run(sql).then(() => true, (e: unknown) => {
              if (!(e instanceof SqlError)) throw e;
              return false;
            }));
          await scatter(env.clusters[i]!, rng);
        },
      });
      const expected = statements.map((sql) => {
        try {
          env.oracle.run(sql);
          return true;
        } catch {
          return false;
        }
      });
      for (const o of outcomes) expect(o, statements.join("; ")).toEqual(expected);
      stats.during++;
      refresh();
      await env.query("SELECT * FROM t");
    }
    return { stats, shapes: env.shapes, queries: env.queries, failed: env.failed };
  } catch (e) {
    if (process.env.STATS) console.log(env.log.filter((x) => !/^(SELECT|INSERT INTO t \(id, .*\) VALUES \([^()]*\)$)/.test(x)).join(";\n"));
    throw e;
  } finally {
    env.close();
  }
}

describe("規則 4: SQLite = Tier 1 (Coprocessor) = Tier 2 (R2 + Exchange)", () => {
  it("生成列・CHECK・STRICT・式索引・部分索引・列の追加と削除が、.sst と Split を挟んでも全セル一致する", async () => {
    const total = { ddl: 0, writes: 0, splits: 0, during: 0, shortRows: 0, droppedValues: 0, queries: 0, failed: 0 };
    const shapes = new Set<string>();
    for (const seed of seedRange(process.env.FEATURE_SEEDS, 12)) {
      const r = await tableFeatures(seed).catch((e: Error) => {
        e.message = `seed ${seed}: ${e.message}`;
        throw e;
      });
      for (const [k, v] of Object.entries({ ...r.stats, queries: r.queries, failed: r.failed })) total[k as keyof typeof total] += v;
      r.shapes.forEach((x) => shapes.add(x));
    }
    if (process.env.STATS) console.log(JSON.stringify(total), [...shapes].sort().join());
    expect(total.failed / total.queries).toBeLessThan(0.1);
    // 種を絞って流すときは、通る経路が揃わない。
    if (process.env.FEATURE_SEEDS) return;
    for (const k of ["ddl", "writes", "splits", "during", "shortRows", "droppedValues"] as const) expect(total[k], k).toBeGreaterThan(0);
    for (const shape of ["index_expr", "index_partial", "index_covering", "partialAgg", "topN"]) expect(shapes, shape).toContain(shape);
  }, 120_000);

  it("前からある行で計算できない VIRTUAL 列は、その列を読む問い合わせだけが、どの経路でも同じ誤りになる", async () => {
    const env = new ThreeWay({ regions: [1, 4] });
    try {
      await env.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, n INT)");
      await env.exec(`INSERT INTO t VALUES ${Array.from({ length: 24 }, (_, i) => `(${i + 1}, '${i === 7 ? "{" : `{"x":${i % 5},"pad":"${"p".repeat(i % 6 ? 3 : 70_000)}"}`}', ${i})`).join(", ")}`);
      await env.exec("ALTER TABLE t ADD COLUMN x AS (json_extract(a, '$.x'))");
      // 誤りの行を、同じ WHERE の別の条件が短絡で除く形は、SQLite と違う (test/open/virtual-column-evaluated-eagerly)。
      const queries = [
        "SELECT id, n FROM t ORDER BY id", "SELECT count(*) FROM t", "SELECT x FROM t", "SELECT * FROM t", "SELECT sum(x) FROM t", "SELECT id FROM t WHERE x = 3",
        "SELECT id, x FROM t WHERE id <> 8 ORDER BY id", "SELECT x, count(*) FROM t WHERE n <> 7 GROUP BY x", "SELECT id FROM t WHERE id IN (9, 14, 20) AND x = 3 ORDER BY id",
        "SELECT id, x FROM t WHERE id > 8 ORDER BY x, id LIMIT 4", "SELECT s.id FROM t s JOIN t u ON s.x = u.n WHERE s.id > 8 AND u.id < 8",
      ];
      for (const q of queries) await env.query(q);
      expect(env.failed).toBe(4);
      await env.exec("DELETE FROM t WHERE id = 8");
      await env.exec("CREATE INDEX tx ON t (x) WHERE x > 1");
      for (const q of [...queries, "SELECT x FROM t WHERE x > 1 ORDER BY x"]) await env.query(q);
      expect(env.failed).toBe(4);
    } finally {
      env.close();
    }
  });

  // 陰性対照: 掃除の前に固定を外す。答えを守っているのが固定であることを、消した後の答えか誤りになることで確かめる。
  it.each([false, true])("時刻を固定した後に、読んでいる索引・列・表が消えても、固定した時刻の答えになる (固定を外す=%s)", async (unpinned) => {
    let lost = 0;
    const compact = async (c: Cluster) => {
      for (const { regionId } of c.meta.routes()) await c.maintain(regionId, { sst: true, retentionMs: 0, pins: [] });
      // 組み立ての猶予が切れてから片付ける。
      await sleep(c.rt, 100);
      for (const { regionId } of c.meta.routes()) await c.collectR2Garbage(regionId);
    };
    const drops = [
      ["DROP INDEX p"], ["DROP INDEX x", "DROP INDEX p", "ALTER TABLE t DROP COLUMN g", "ALTER TABLE t DROP COLUMN w"],
      ["ALTER TABLE t RENAME TO old", "CREATE TABLE t (id INTEGER PRIMARY KEY, a INT)", "INSERT INTO t VALUES (1, 1)"],
      ["DROP TABLE t", "CREATE TABLE t (id INTEGER PRIMARY KEY, a INT, n INT, w TEXT, g TEXT)", "INSERT INTO t VALUES (1, 1, 1, 'new', 'new')"],
    ];
    const queries = [
      ["SELECT a FROM t WHERE a > 3", "index_partial"], ["SELECT g, count(*) FROM t GROUP BY g", "index_covering"],
      ["SELECT id, w, g FROM t ORDER BY w DESC, id LIMIT 5", "table"], ["SELECT count(*), sum(n) FROM t WHERE g LIKE '%1%'", "table"],
    ] as const;
    for (const drop of drops)
      for (const [sql, path] of queries) {
        const env = new ThreeWay({ regions: [1, 4], seed: drops.indexOf(drop) + 1, sstLeaseMs: 50 });
        try {
          await env.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, a INT, n INT)");
          await env.exec(`INSERT INTO t VALUES ${Array.from({ length: 20 }, (_, i) => `(${i + 1}, ${i % 7}, ${i})`).join(", ")}`);
          await env.exec("ALTER TABLE t ADD COLUMN w TEXT DEFAULT 'w'");
          await env.exec("ALTER TABLE t ADD COLUMN g TEXT AS (w || a)");
          await env.exec("CREATE INDEX p ON t (a) WHERE a > 3");
          await env.exec("CREATE INDEX x ON t (g, a + n)");
          await env.exec("UPDATE t SET w = 'v' WHERE id % 5 = 0");
          for (const c of env.clusters) await c.run(compact(c));
          const asked = env.query(sql, {
            during: async (i) => {
              const c = env.clusters[i]!;
              for (const s of drop) await env.engines[i]!.run(s);
              if (unpinned) for (const { regionId } of c.meta.routes()) for (const { pinId } of c.region(regionId).store.snapshotPins()) c.region(regionId).releaseSnapshotPin(pinId);
              await compact(c);
            },
          });
          if (unpinned) {
            await asked.catch((e: Error) => {
              if (!/^Tier 2, /.test(e.message)) throw e;
              lost++;
            });
            continue;
          }
          await asked;
          expect(env.shapes, sql).toContain(path);
          for (const s of drop) env.oracle.run(s);
          await env.query("SELECT * FROM t");
        } finally {
          env.close();
        }
      }
    if (process.env.STATS) console.log({ unpinned, lost });
    expect(lost > 0).toBe(unpinned);
  });

  // 同じ検査器が、R2 の読取と、版の違う行の読み方の欠陥を捕まえること。故障は Tier 2 の答えだけを変える。
  const withoutDefaults = (t: MapTask): MapTask => ({ ...t, plan: { ...t.plan, table: { ...t.plan.table, physicalSlots: t.plan.table.physicalSlots.map((s) => ({ ...s, defaultValue: null })) } } });
  const storedOnly = (t: MapTask): MapTask => ({ ...t, plan: { ...t.plan, table: { ...t.plan.table, columns: t.plan.table.columns.map(({ generated: _, ...c }) => c) } } });
  const oneSlotOff = (t: MapTask): MapTask => {
    // 消した列のスロットを詰めた版で読む。
    const { physicalSlots } = t.plan.table;
    const shift = (slot: number) => slot - physicalSlots.filter((s) => s.dropped && s.slotIndex < slot).length;
    return { ...t, plan: { ...t.plan, outputSlots: t.plan.outputSlots.map(shift) } };
  };
  it.each([
    ["skipUnflushedTail", { faults: { skipUnflushedTail: true } }],
    ["tombstoneIgnoredInMerge", { faults: { tombstoneIgnoredInMerge: true } }],
    ["足した列の既定値を補わない", { corrupt: withoutDefaults }],
    ["VIRTUAL 列を計算しない", { corrupt: storedOnly }],
    ["消した列のスロットを詰めて読む", { corrupt: oneSlotOff }],
  ] as const)("陰性対照: %s と、答えが食い違う", async (_, broken) => {
    let caught = "";
    for (let seed = 1; seed <= 6 && !caught; seed++)
      await tableFeatures(seed, broken).catch((e: Error) => {
        if (!/^Tier 2, .*\n.*(mismatch|count)/s.test(e.message)) throw e;
        caught = `seed ${seed}: ${e.message}`;
      });
    if (process.env.STATS) console.log(caught.slice(0, 300));
    expect(caught).not.toBe("");
  }, 120_000);

  it("集約・TopN・結合・窓関数・副問い合わせが、削除と再挿入・ADD COLUMN・索引・Split を挟んでも全セル一致する", async () => {
    const env = new ThreeWay();
    try {
      await env.exec("CREATE TABLE m (id INTEGER PRIMARY KEY, grp TEXT COLLATE NOCASE, n INTEGER, r REAL, b BLOB)");
      await env.exec("CREATE TABLE d (grp TEXT, label TEXT, PRIMARY KEY (grp)) WITHOUT ROWID");
      await env.exec("CREATE TABLE e (k TEXT UNIQUE, v)");
      const groups = ["red", "RED", "Green", "green", "blue", null];
      // どれも 2 進で割り切れない。桁落ちする和は、SQLite の補償和が行の順に依る (src/sql/exact-sum.ts) ので下の HARD で調べる。
      const reals = [0.1, 0.2, 0.3, 7.7, -1.9, 1 / 3, 12.34, -0.1, 1e-3, 2.6];
      for (let i = 1; i <= 72; i++)
        await env.exec("INSERT INTO m VALUES (?, ?, ?, ?, ?)", [
          sqlInt(BigInt(i * 3)),
          groups[i % 6] === null ? null : sqlText(groups[i % 6]!),
          i % 11 === 0 ? null : sqlInt(BigInt((i * 37) % 101)),
          i % 7 === 0 ? null : sqlReal(reals[i % 10]!),
          i % 5 === 0 ? sqlBlob(Uint8Array.of(i, 0, 255)) : i % 5 === 1 ? sqlText("a\0" + i) : null,
        ]);
      for (const g of ["red", "green", "blue", "none"]) await env.exec("INSERT INTO d VALUES (?, ?)", [sqlText(g), sqlText(g + "!")]);
      for (const [k, v] of [["i", sqlInt(1n)], ["r", sqlReal(1)], ["t", sqlText("1")], ["b", sqlBlob(Uint8Array.of(49))], ["n", null], ["max", sqlInt(2n ** 63n - 1n)], ["min", sqlInt(-(2n ** 63n))], ["inf", sqlReal(Infinity)]] as const)
        await env.exec("INSERT INTO e VALUES (?, ?)", [sqlText(k), v]);

      const queries = [
        "SELECT COUNT(*), COUNT(n), COUNT(r), SUM(n), SUM(r), AVG(r), AVG(n), TOTAL(n) FROM m",
        "SELECT MIN(r), MAX(r), MIN(b), MAX(b), MIN(grp) FROM m",
        "SELECT lower(grp), COUNT(*), SUM(r), AVG(n), MIN(n), MAX(r) FROM m GROUP BY grp",
        "SELECT lower(grp), SUM(n) AS s FROM m WHERE n > 10 GROUP BY grp HAVING COUNT(*) > 5 ORDER BY s DESC, 1",
        "SELECT n % 7, SUM(r) FROM m GROUP BY n % 7 ORDER BY 1",
        "SELECT id, MAX(n) FROM m WHERE n IS NOT NULL",
        "SELECT id, r, b FROM m ORDER BY r DESC, id LIMIT 9",
        "SELECT id, n FROM m WHERE n BETWEEN 20 AND 60 ORDER BY n, id LIMIT 5 OFFSET 4",
        "SELECT * FROM m WHERE id IN (3, 9, 60, 1000) ORDER BY id",
        "SELECT * FROM m WHERE b IS NOT NULL",
        "SELECT COUNT(DISTINCT grp), COUNT(DISTINCT n), SUM(DISTINCT n) FROM m",
        "SELECT COUNT(*) FROM (SELECT DISTINCT grp FROM m WHERE n < 50)",
        "SELECT d.label, COUNT(*), SUM(m.r) FROM m JOIN d ON m.grp = d.grp GROUP BY d.label ORDER BY 1",
        "SELECT d.grp, m.id FROM d LEFT JOIN m ON m.grp = d.grp AND m.n > 90 ORDER BY 1, 2",
        "SELECT id, SUM(n) OVER (PARTITION BY grp ORDER BY id), RANK() OVER (ORDER BY n, id) FROM m ORDER BY id",
        "SELECT x.id, (SELECT COUNT(*) FROM m y WHERE y.n > x.n AND y.grp = x.grp) FROM m x WHERE x.id < 60 ORDER BY 1",
        "SELECT id FROM m WHERE grp IN (SELECT grp FROM d) AND NOT EXISTS (SELECT 1 FROM e WHERE e.v = m.n) ORDER BY id",
        "SELECT lower(grp) FROM m UNION SELECT grp FROM d ORDER BY 1",
        "SELECT n FROM m WHERE n < 20 EXCEPT SELECT n FROM m WHERE n < 9 ORDER BY 1",
        "SELECT typeof(v), v FROM e",
        "SELECT SUM(v) FROM e WHERE k IN ('max', 'min')",
        "SELECT SUM(v) FROM e WHERE k IN ('max', 'i')",
        "SELECT SUM(v), AVG(v), TOTAL(v) FROM e WHERE k IN ('max', 'r')",
        "SELECT MAX(v) FROM e WHERE k = 'inf'",
        "SELECT COUNT(*), SUM(n), MAX(n) FROM m WHERE id < 0",
        "SELECT grp, COUNT(*) FROM m WHERE id < 0 GROUP BY grp",
        "SELECT 1 + 1, 'x'",
      ];
      const round = async () => {
        for (const q of queries) await env.query(q);
        await env.query("SELECT id, n FROM m WHERE n > ? AND grp = ? ORDER BY id", { params: [sqlInt(30n), sqlText("RED")] });
        const HARD = "r * CASE n % 4 WHEN 0 THEN 1e16 WHEN 1 THEN -1e16 WHEN 2 THEN 1e-300 ELSE 1 END";
        for (const q of [`SELECT SUM(${HARD}), AVG(${HARD}) FROM m`, `SELECT n % 5, SUM(${HARD}) FROM m GROUP BY n % 5`, "SELECT grp, id, COUNT(*) FROM m GROUP BY grp", "SELECT DISTINCT grp FROM m", "SELECT id FROM m ORDER BY grp LIMIT 7", "SELECT id, b FROM m WHERE n > 5 LIMIT 6"])
          await env.query(q, { free: true });
      };
      await round();

      await env.exec("DELETE FROM m WHERE id % 4 = 0");
      await env.exec("UPDATE m SET r = r * 3, n = n - 50 WHERE id % 5 = 0");
      await env.exec("INSERT INTO m VALUES (12, 'blue', 7, 0.7, NULL), (24, NULL, NULL, 1e300, x'00')");
      await env.exec("ALTER TABLE m ADD COLUMN extra REAL DEFAULT 0.1");
      await env.exec("INSERT INTO m VALUES (1, 'new', 1, 1.5, NULL, 9.75)");
      queries.push(
        "SELECT SUM(extra), MIN(extra), MAX(extra), typeof(extra) FROM m",
        "SELECT extra, COUNT(*) FROM m GROUP BY extra ORDER BY 1",
      );
      await round();

      await env.exec("CREATE INDEX m_grp ON m (grp, n)");
      for (const [i, c] of env.clusters.entries()) {
        // 1 Region の配置も、R2 から水和した子に分ける。
        const owner = c.meta.routes().find((r) => compareBytes(encodeDataSlotPrefix(1, 0x1111), r.span.endKey) < 0)!;
        await c.run(c.splitter().splitRegion(owner.regionId, encodeDataSlotPrefix(1, 0x1111), "s" + i));
      }
      await env.exec("DELETE FROM m WHERE grp = 'green' AND n > 20");
      queries.push("SELECT grp, n FROM m WHERE grp = 'red' ORDER BY n", "SELECT lower(grp), COUNT(n), SUM(n) FROM m GROUP BY grp");
      await round();

      expect(env.queries).toBeGreaterThan(80);
      expect([...env.shapes].sort()).toEqual(["filter", "index_covering", "limit", "partialAgg", "table", "topN"]);
      for (const c of env.clusters) expect(objects(c, "mpp/")).toEqual([]);
    } finally {
      env.close();
    }
  }, 120_000);

  // 教材の SELECT を全て Tier 2 で、他の文を Tier 1 で流し、R2 の状態を途中で何度もばらす。
  const FULL = process.env.SLT_FULL === "1";
  it.each([
    ["select1.test", FULL ? 1_000 : 300, 1],
    ["random/aggregates_slt_good_0.test", FULL ? 10_000 : 150, 4],
    ["random/groupby_slt_good_0.test", FULL ? 10_000 : 150, 4],
    ["random/select_slt_good_0.test", FULL ? 10_000 : 150, 4],
  ])("sqllogictest %s の先頭 %i 問を失敗 0・厳密不一致 0 で通す", async (fixture, limit, tables) => {
    const c = cluster({ regions: 4, splitTables: Array.from({ length: tables }, (_, i) => i + 1), genMaxBatches: 3 });
    try {
      const sql = new SqlEngine(c.client);
      const rng = new SeededRng(9);
      const report = await runSlt(resolveSltPath(fixture), {
        run: async (q) => {
          if (!/^\s*(SELECT|VALUES|WITH)\b/i.test(q)) return sql.run(q);
          if (rng.bool(0.1)) await scatter(c, rng);
          return c.mpp().run(q);
        },
      }, { strict: true, limit });
      expect(report.samples).toEqual([]);
      expect(report.queries).toBe(limit);
      expect(report.passed).toBe(limit);
      expect(report.strictMismatches).toBe(0);
    } finally {
      c.close();
    }
  }, FULL ? 1_200_000 : 60_000);
});

// ---------------------------------------------------------------------------
// 4. 混沌試験
// ---------------------------------------------------------------------------

const ROWS = 60;
/** 利用者が文ごとやり直してよい誤り。 */
const retryable = (e: unknown) =>
  e instanceof ConflictError || e instanceof StaleSchemaError || e instanceof SnapshotTooOldError || (e instanceof SqlError && e.code === "SQLITE_BUSY");

/** 混沌試験の表 m の行。junk は後で消す列、z と again は後から足す列 (again は、消した junk と同じ名前になる) で、書かなければ undefined。 */
interface ChaosRow {
  readonly id: number;
  readonly grp: number;
  readonly n: bigint;
  readonly r: number;
  readonly s: string;
  readonly junk?: string;
  readonly z?: string;
  readonly again?: string;
}
const ORDINARY = "n INTEGER CHECK (n BETWEEN -500 AND 499), r REAL, s TEXT, v INTEGER AS (n * 2 + grp), st TEXT AS (s || ':' || grp) STORED";
const text = (x: string | undefined) => (x === undefined ? "NULL" : `'${x}'`);
/** 表 m の定義の版。ALTER TABLE を 1 つ終えるごとに進む。columns は `SELECT *` の列で、答えがどの版のものかを表す。 */
const VERSIONS: readonly { readonly alter?: string; readonly columns: string; readonly create: string; readonly later: (row: ChaosRow) => string }[] = [
  { columns: "id,grp,junk,n,r,s,v,st", create: `id INTEGER PRIMARY KEY, grp INTEGER, junk TEXT, ${ORDINARY}`, later: () => "" },
  { alter: "ALTER TABLE m DROP COLUMN junk", columns: "id,grp,n,r,s,v,st", create: `id INTEGER PRIMARY KEY, grp INTEGER, ${ORDINARY}`, later: () => "" },
  { alter: "ALTER TABLE m ADD COLUMN z TEXT DEFAULT 'dz'", columns: "id,grp,n,r,s,v,st,z", create: `id INTEGER PRIMARY KEY, grp INTEGER, ${ORDINARY}, z TEXT`, later: (row) => `, ${text(row.z ?? "dz")}` },
  { alter: "ALTER TABLE m ADD COLUMN junk TEXT DEFAULT 'again'", columns: "id,grp,n,r,s,v,st,z,junk", create: `id INTEGER PRIMARY KEY, grp INTEGER, ${ORDINARY}, z TEXT, junk TEXT`, later: (row) => `, ${text(row.z ?? "dz")}, ${text(row.again ?? "again")}` },
];
const LAST = VERSIONS.length - 1;

/**
 * 書き手は、行の今の値に依らない文だけを送り、確定時刻と共に記録する。だから、どの時刻の表も記録だけから作り直せる。
 * 分散問い合わせの答えは全て、その答えが名乗る時刻の表を本物の SQLite に作り、同じ SQL を流した結果と突き合わせる。
 */
async function chaos(seed: number, faults?: Faults) {
  const c = cluster({
    seed,
    regions: 1,
    skewMs: [120],
    childSkewMs: [-80, 40, -120, 95, 160, -35, 15, -150],
    maxDelayMs: 4,
    duplicateRate: 0.05,
    dropRate: 0.08,
    resendDelayMs: 40,
    restartRate: 0.01,
    queryRestartRate: 0.06,
    genMaxBatches: 4,
    maxBatchRows: 7,
    intentTtlMs: 400,
    catalogLeaseMs: 60,
    sstLeaseMs: 500,
    split: { catchUpLag: 2, drainGraceMs: 30, snapshotPageBytes: 2_000 },
    mpp: { pinTtlMs: 900, attemptTimeoutMs: 250, maxAttempts: 12, maxTailBytes: 1_500, maxWalEntries: 10, sstPageBytes: seed % 2 ? 1_000 : 5_000 },
    faults,
  });
  const rng = new SeededRng(seed * 6151 + 3);
  const violations: string[] = [];
  const stats = {
    commits: 0, queries: 0, resumed: 0, crashedMaps: 0, latePuts: 0, crashedReduces: 0, abandonedSsts: 0, splits: 0, aborted: 0,
    ddl: 0, dropped: 0, collected: 0, busy: 0, regions: 1, retiredWhileReading: 0, expiredWhileReading: 0,
  };
  const history: { ts: HlcBytes; puts: ChaosRow[]; deletes: number[] }[] = [];
  const answers: { sql: string; result: MppResult; acked: ReadonlySet<unknown>; ackedVersion: number }[] = [];
  /** OK を返した ALTER TABLE の数。 */
  let version = 0;
  const open = new Set<{ readonly readTs: HlcBytes }>();
  const pins = () => [...open].map((tx) => tx.readTs).filter((ts) => decodeHlc(ts).physicalMs > 0);
  const guard = async (name: string, run: () => Promise<void>) => {
    try {
      await run();
    } catch (e) {
      violations.push(`${name}: unexpected ${(e as Error).name}: ${(e as Error).message}`);
    }
  };
  const retry = async <T>(run: () => Promise<T>): Promise<T> => {
    for (let attempt = 0; ; attempt++)
      try {
        return await run();
      } catch (e) {
        if (!retryable(e) || attempt > 200) throw e;
        stats.busy++;
        await sleep(c.rt, rng.int(1, 10 + Math.min(attempt, 10) * 4));
      }
  };
  /** 最後に確定した時刻の分かるセッション。それぞれが別の Worker で、互いの時刻を知らない。 */
  const session = () => {
    const inner = c.newWorker();
    const client = Object.create(inner) as DistributedTxnClient;
    const last: { ts?: HlcBytes } = {};
    client.begin = async (...args) => {
      const tx = await inner.begin(...args);
      open.add(tx);
      const { commit, rollback } = tx;
      tx.commit = async () => {
        const res = await commit.call(tx).finally(() => open.delete(tx));
        last.ts = res.commitTs;
        return res;
      };
      tx.rollback = () => rollback.call(tx).finally(() => open.delete(tx));
      return tx;
    };
    client.executeDdl = async (op) => {
      const pin = { readTs: c.region(c.meta.routes()[0]!.regionId).current() };
      open.add(pin);
      return inner.executeDdl(op).finally(() => open.delete(pin));
    };
    return { sql: new SqlEngine(client), last };
  };
  let working = 3;
  let quiet = false;
  let indexed = false;
  const busy = () => working > 0;
  const randomRow = (id: number): ChaosRow => ({
    id, grp: rng.int(0, 7), n: BigInt(rng.int(-500, 500)), r: rng.int(1, 300) / 7, s: "s" + rng.int(0, 30),
    ...(version === 0 ? { junk: "j" + rng.int(0, 9) } : {}),
    ...(version >= 2 && rng.bool(0.5) ? { z: "z" + rng.int(0, 4) } : {}),
    ...(version === LAST && rng.bool(0.5) ? { again: "a" + rng.int(0, 4) } : {}),
  });
  /** 省いた列には既定値が入るので、列の揃った行ごとに文を分ける。 */
  const insert = (row: ChaosRow) => {
    const extra = Object.entries({ junk: row.junk ?? row.again, z: row.z }).filter(([, v]) => v !== undefined);
    return `INSERT OR REPLACE INTO m (${["id", "grp", "n", "r", "s", ...extra.map(([k]) => k)]}) VALUES (${row.id}, ${row.grp}, ${row.n}, ${row.r}, ${text(row.s)}${extra.map(([, v]) => ", " + text(v)).join("")})`;
  };

  const writer = (name: string) =>
    guard(name, async () => {
      const { sql, last } = session();
      while (busy()) {
        while (quiet) await sleep(c.rt, 5);
        const ids = [...new Set(Array.from({ length: rng.int(1, 5) }, () => rng.int(1, ROWS + 20)))];
        const deletes = ids.filter(() => rng.bool(0.3));
        let puts: ChaosRow[] = [];
        await retry(async () => {
          puts = ids.filter((id) => !deletes.includes(id)).map(randomRow);
          const statements = [...puts.map(insert), ...(deletes.length ? [`DELETE FROM m WHERE id IN (${deletes.join(", ")})`] : [])];
          try {
            await sql.run("BEGIN");
            for (const s of statements) await sql.run(s);
            await sql.run("COMMIT");
          } catch (e) {
            if (sql.inTransaction()) await sql.run("ROLLBACK");
            // 列を消す ALTER TABLE が、知らせより先に効いた。
            if (/no column named junk/.test((e as Error).message)) throw new ConflictError("the column is gone");
            throw e;
          }
        });
        history.push({ ts: last.ts!, puts, deletes });
        stats.commits++;
        await sleep(c.rt, rng.int(0, 10));
      }
    });

  /** 途中で止まる実行器。止まった試行の PUT は、問い合わせが終わって回収された後に届くこともある。 */
  const flaky: ExecutorRpc = {
    runMap: async (task) => {
      const luck = rng.nextFloat();
      if (luck < 0.06) {
        stats.crashedMaps++;
        return never;
      }
      if (luck < 0.2) {
        const r2: R2BucketBackend = Object.assign(Object.create(c.r2) as typeof c.r2, {
          put: (key: string, data: Uint8Array) => {
            if (!key.startsWith("mpp/")) return c.r2.put(key, data);
            stats.crashedMaps++;
            c.rt.after(rng.int(20, 1_200), () => {
              stats.latePuts++;
              void c.r2.put(key, data).catch(() => {});
            });
            return never;
          },
        });
        return c.executor({ r2 }).runMap(task);
      }
      if (luck < 0.4) {
        // 固定を取った後で遅れる。その間に親が分割されて消えたり、.sst が替わって GC が走ったり、固定の期限が切れたりする。
        const rpc = (async (id: string, method: string, ...args: unknown[]) => {
          const res = await (c.rpc as Send)(id, method, ...args);
          if (method === "acquireSnapshotPin" && (res as { status: string }).status === "ok") {
            await sleep(c.rt, rng.int(20, rng.bool(0.2) ? 1_500 : 200));
            const region = c.region(id);
            if (region.lifecycle === "retired") stats.retiredWhileReading++;
            else if (!region.store.snapshotPins().some((p) => p.pinId === task.at.pinId)) stats.expiredWhileReading++;
          }
          return res;
        }) as RegionRpc;
        return c.executor({ rpc }).runMap(task);
      }
      return c.executorRpc.runMap(task);
    },
    runReduce: async (queryId) => {
      if (!rng.bool(0.15)) return c.executorRpc.runReduce(queryId);
      stats.crashedReduces++;
      const query = hookedQuery(c, (method, _, send) => (method === "publishResult" && rng.bool(0.5) ? never : send().then((r) => (method === "startReduce" ? never : r))));
      return c.executor({ query }).runReduce(queryId);
    },
  };
  const QUERIES = [
    "SELECT COUNT(*), SUM(n), SUM(r), AVG(r), MIN(s), MAX(n) FROM m",
    "SELECT grp, COUNT(*), SUM(r), AVG(n), MIN(r), MAX(s) FROM m GROUP BY grp",
    "SELECT grp, COUNT(*) FROM m GROUP BY grp HAVING COUNT(*) > 4 ORDER BY 1",
    "SELECT id, grp, n, r, s FROM m ORDER BY r DESC, id LIMIT 12",
    "SELECT id, s FROM m WHERE n BETWEEN -200 AND 200 ORDER BY id",
    "SELECT * FROM m ORDER BY id",
    "SELECT COUNT(DISTINCT s), COUNT(DISTINCT grp) FROM m WHERE n > 0",
    "SELECT a.grp, COUNT(*), SUM(a.n - b.n) FROM m a JOIN m b ON a.grp = b.grp AND a.id < b.id GROUP BY a.grp ORDER BY 1",
    "SELECT grp, n FROM m WHERE grp = 3 ORDER BY n, id",
    "SELECT id, v, st FROM m WHERE v > 100 ORDER BY v, id",
    "SELECT v, st FROM m WHERE v < 0",
    "SELECT v % 5, COUNT(*), MIN(st), MAX(st) FROM m GROUP BY v % 5",
    "SELECT COUNT(*), SUM(n + grp) FROM m WHERE n + grp > 0",
    "SELECT s, n FROM m WHERE s > 's2' ORDER BY s, n",
  ];
  /** 最後の版でだけ流せる問い合わせ。 */
  const LATE_QUERIES = [
    "SELECT * FROM m ORDER BY id",
    "SELECT z, COUNT(*), COUNT(junk), MIN(junk), MAX(junk) FROM m GROUP BY z ORDER BY 1",
    "SELECT id, z, junk FROM m WHERE z = 'dz' OR junk <> 'again' ORDER BY id",
    "SELECT junk, st FROM m WHERE junk = 'again' AND v > 0",
  ];
  const analyst = (name: string) =>
    guard(name, async () => {
      c.newWorker();
      const cache = c.workers.at(-1)!;
      let queue = [...QUERIES].sort(() => rng.nextFloat() - 0.5);
      for (let i = 0; i < 14; i++) {
        while (i >= 10 && version < LAST) await sleep(c.rt, 5);
        const sql = i >= 10 ? LATE_QUERIES[i - 10]! : queue.pop()!;
        const ackedVersion = version;
        // 時刻ではなく集合で持つ。何も書かない確定の時刻までには、まだ OK を返していない並行中の確定も並び得る。
        const acked = new Set(history);
        const result = await retry(async () => {
          const queryId = c.rt.uuid();
          const engine = c.mpp(flaky, cache);
          if (!rng.bool(0.2)) return engine.run(sql, [], rng.bool(0.5) ? { queryId } : {});
          // 進行役が途中で消え、別の Worker が同じ名前で引き継ぐ。
          let left = rng.int(3, 25);
          const executor: ExecutorRpc = {
            runMap: (t) => (--left > 0 ? flaky.runMap(t) : never),
            runReduce: (q) => (--left > 0 ? flaky.runReduce(q) : never),
          };
          // 試行の時間切れは固定の期限を超えられない。倍々に伸びる待ちを 30 回重ねると、諦めるのは約 2^30 ms 後になる。
          const first = c.mpp(executor, cache, { attemptTimeoutMs: 900, maxAttempts: 30 }).run(sql, [], { queryId }).catch((e: unknown) => {
            if (!retryable(e)) throw e;
          });
          await Promise.race([first, sleep(c.rt, 700)]);
          stats.resumed++;
          const done = await engine.run(sql, [], { queryId });
          const again = await c.mpp(flaky).run(sql, [], { queryId });
          if (show(again.rows).join() !== show(done.rows).join()) violations.push(`${name}: ${queryId} changed its answer`);
          return done;
        });
        answers.push({ sql, result, acked, ackedVersion });
        stats.queries++;
        if (!queue.length) queue = [...QUERIES];
        await sleep(c.rt, rng.int(0, 15));
      }
    }).finally(() => working--);

  const keeper = () =>
    guard("keeper", async () => {
      while (busy()) {
        for (const { regionId } of c.meta.routes()) {
          const done = await c.maintain(regionId, { sst: rng.bool(0.25), retentionMs: 400, pins: pins() });
          stats.dropped += done.dropped;
          if (rng.bool(0.1)) {
            // 書き出しが途中で消え、誰にも使われないページが残る。
            let left = rng.int(2, 4);
            const rpc = ((...a: Parameters<Send>) => (a[1] === "exportSnapshotPage" && --left <= 0 ? never : (c.rpc as Send)(...a))) as RegionRpc;
            void buildRegionSst(rpc, c.r2, regionId, "abandoned-" + c.rt.uuid(), 400).catch(() => {});
            stats.abandonedSsts++;
          }
          stats.collected += await c.collectR2Garbage(regionId);
        }
        await c.queryDo.maintain(c.r2);
        await sleep(c.rt, rng.int(5, 25));
      }
    });

  const splitter = () =>
    guard("splitter", async () => {
      for (let i = 0; i < 40 && c.meta.routes().length < 7; i++) {
        await sleep(c.rt, rng.int(20, 90));
        const sized = c.meta.routes().map(({ regionId }) => ({ regionId, rows: c.region(regionId).store.exportPage(null, Infinity).latest }));
        sized.sort((a, b) => b.rows.length - a.rows.length);
        const { regionId, rows } = sized[rng.int(0, Math.min(2, sized.length))]!;
        if (rows.length < 6) continue;
        const base = c.splitServices();
        const crash = rng.bool(0.25);
        let left = crash ? rng.int(3, 25) : Infinity;
        const vanishing: SplitServices = { ...base, rpc: ((...a: Parameters<Send>) => (--left > 0 ? (base.rpc as Send)(...a) : never)) as RegionRpc };
        const run = c.splitter(vanishing).splitRegion(regionId, rows[rows.length >> 1]!.key).then(
          () => "split",
          (e: unknown) => {
            if (retryable(e) || e instanceof MissingR2ObjectError) return "aborted";
            throw e;
          },
        );
        // 生きている協調側は、どれだけかかっても待つ。途中で後始末を始めると、動いている Split を中止してしまう。
        const ended = await Promise.race([run, ...(crash ? [sleep(c.rt, 1_500).then(() => "vanished")] : [])]);
        if (ended === "split") stats.splits++;
        else {
          stats.aborted++;
          await c.splitter().recover();
        }
        stats.regions = Math.max(stats.regions, c.meta.routes().length);
      }
    }).finally(() => working--);

  const ddl = () =>
    guard("ddl", async () => {
      const { sql } = session();
      for (const op of [
        "CREATE INDEX m_grp ON m (grp, n)", VERSIONS[1]!.alter!, "CREATE INDEX m_v ON m (v, st)", "DROP INDEX m_grp", VERSIONS[2]!.alter!,
        "CREATE INDEX m_p ON m (s, n) WHERE s > 's2'", VERSIONS[3]!.alter!, "CREATE INDEX m_grp ON m (grp, n, (n + grp))", "ALTER TABLE other ADD COLUMN w INTEGER DEFAULT 5",
      ]) {
        await sleep(c.rt, rng.int(10, 60));
        let attempts = 0;
        await retry(() => {
          quiet = ++attempts > 5;
          return sql.run(op);
        });
        quiet = false;
        if (op === VERSIONS[version + 1]?.alter) version++;
        indexed = true;
        stats.ddl++;
      }
    }).finally(() => (quiet = false));

  try {
    await c.run((async () => {
      const { sql, last } = session();
      await sql.run(`CREATE TABLE m (${VERSIONS[0]!.create}) STRICT`);
      await sql.run("CREATE TABLE other (id INTEGER PRIMARY KEY, v TEXT)");
      const rows = Array.from({ length: ROWS }, (_, i) => randomRow(i + 1));
      await sql.run("BEGIN");
      for (const row of rows) await sql.run(insert(row));
      await sql.run("COMMIT");
      history.push({ ts: last.ts!, puts: rows, deletes: [] });
      await Promise.all([writer("writer0"), writer("writer1"), writer("writer2"), analyst("analyst0"), analyst("analyst1"), keeper(), splitter(), ddl()]);
    })());

    // ---- 全ての答えを、記録から作り直した表と突き合わせる ----
    history.sort((a, b) => compareHlc(a.ts, b.ts));
    const answerAt = (sql: string, at: HlcBytes, { create, later }: (typeof VERSIONS)[number], acked?: ReadonlySet<unknown>): OracleResult => {
      const rows = new Map<number, ChaosRow>();
      for (const h of history) {
        if (compareHlc(h.ts, at) > 0 && !acked?.has(h)) continue;
        for (const id of h.deletes) rows.delete(id);
        for (const row of h.puts) rows.set(row.id, row);
      }
      const oracle = new SqliteOracle();
      try {
        oracle.exec(`CREATE TABLE m (${create}) STRICT`);
        const first = (row: ChaosRow) => `(${row.id}, ${row.grp}, ${create.includes("grp INTEGER, junk") ? text(row.junk) + ", " : ""}${row.n}, ${row.r}, ${text(row.s)}${later(row)})`;
        if (rows.size) oracle.exec(`INSERT INTO m VALUES ${[...rows.values()].map(first).join(", ")}`);
        return oracle.run(sql);
      } finally {
        oracle.close();
      }
    };
    for (const { sql, result, acked, ackedVersion } of answers) {
      // 版に依る答えは `SELECT *` と最後の版の問い合わせだけ。他はどの版でも同じになる。
      const seen = /^SELECT \*/.test(sql) ? VERSIONS.findIndex((v) => v.columns === result.columns.join()) : LAST;
      if (seen < ackedVersion) violations.push(`${sql}: started after version ${ackedVersion}, answered in ${seen} (${result.columns})`);
      if (seen < 0) continue;
      const compare = (acked?: ReadonlySet<unknown>) => compareStrictResults(answerAt(sql, result.snapshotTs, VERSIONS[seen]!, acked), result, { sortMode: /ORDER BY/.test(sql) ? "nosort" : "rowsort" });
      const { ok, diff } = compare();
      if (!ok) violations.push(`${sql}: ${diff}`);
      // 始まる前に OK を返した確定は全て見える。索引だけを読む問い合わせの時刻は、索引を変えない確定より前になり得るが、
      // そのときも答えは変わらない。
      const late = compare(acked);
      if (!late.ok) violations.push(`${sql}: started after a commit it does not include: ${late.diff}`);
    }

    // ---- 静止させてから、固定・.sst・WAL・Exchange に余りがないことを調べる ----
    await c.run(c.splitter().recover());
    // 見捨てられた実行器も、自分の書き出しと PUT が終わるまでは動いている。
    await c.run(sleep(c.rt, 10_000));
    await c.rt.drain();
    for (let i = 0; i < 4; i++) {
      await c.rt.advanceBy(QUERY_RETENTION_MS);
      for (const { regionId } of c.meta.routes()) await c.run(c.collectR2Garbage(regionId));
      await c.run(c.queryDo.maintain(c.r2));
    }
    const live = new Map(c.meta.routes().map((r) => [r.regionId, c.region(r.regionId)]));
    for (const key of c.r2.objects.keys()) {
      const [kind, regionId, seq, snapshotId] = key.replace(/\.\w+$/, "").split("/");
      const region = live.get(regionId!);
      const current = region?.store.currentSst();
      const kept =
        kind !== "mpp" && !!region &&
        (kind === "wal" ? !current || Number(seq!.split("-")[1]) > current.seq
          : kind === "sst-pages" ? snapshotId === current?.snapshotId
          : Number(seq) === current?.seq || Number(seq) === region.store.seq);
      if (!kept) violations.push("left in R2: " + key);
    }
    for (const [id, region] of live) {
      if (region.store.snapshotPins().length) violations.push(id + " kept a pin");
      if (region.r2Ancestors().length) violations.push(id + " remembers " + region.r2Ancestors());
    }
    const left = c.storedQueryRows();
    if (left.queries || left.attempts || left.winners) violations.push("QueryDO kept " + JSON.stringify(left));
    if (!indexed) violations.push("no index was built");
    return { violations, stats, answers: answers.map((a) => a.sql + show(a.result.rows).join()), trace: c.trace };
  } finally {
    c.close();
  }
}

describe("書込・GC・Split・DDL・再起動・実行器の停止の中の分散問い合わせ", () => {
  it.each(SEEDS)("seed %i: 全ての答えがその時刻の表と一致し、R2 にも QueryDO にも余りが残らない", async (seed) => {
    const { violations, stats } = await chaos(seed);
    if (process.env.STATS) console.log(seed, JSON.stringify(stats));
    expect(violations.slice(0, 8)).toEqual([]);
    expect(stats.queries).toBe(28);
    expect(stats.commits).toBeGreaterThan(30);
    expect(stats.splits).toBeGreaterThan(2);
    expect(stats.crashedMaps + stats.crashedReduces).toBeGreaterThan(0);
    expect(stats.collected).toBeGreaterThan(20);
  }, 120_000);

  it("同じ seed は RPC の順序と全ての答えまで同じになる", async () => {
    const [a, b] = [await chaos(11), await chaos(11)];
    expect(a.trace.length).toBeGreaterThan(1_000);
    expect(b).toEqual(a);
  }, 120_000);

  // 検査器が欠陥を実際に捕まえること。例外による停止ではなく、誤った答えだけを数える。
  // 残りの故障は起きる窓が狭く、乱択では安定して現れないので、上の再生だけで確かめる。
  it.each(["skipUnflushedTail", "tombstoneIgnoredInMerge", "doubleCountRetry"] as const)(
    "陰性対照: %s では答えが食い違う",
    async (fault) => {
      let caught = 0;
      for (const seed of [1, 2, 3, 4, 5, 6, 7, 8]) {
        if (caught) break;
        caught = (await chaos(seed, { [fault]: true })).violations.filter((v) => /^SELECT .*(mismatch|not include)/.test(v)).length;
      }
      expect(caught).toBeGreaterThan(0);
    },
    120_000,
  );
});
