// Phase 3 最終ゲートレビュー (MF-3-1・MF-3-2・SF-3-1) の規則 2 オラクル (I1・I2・I3・I6・I7)。
//
// どれも小さな表や静かな Region では通る欠陥なので、1 回の RPC に載る大きさ、R2 の LIST と DELETE の回数、祖先を片付ける Region の
// 数、アラームが発行する問い合わせの計画を観測値で数える。
// - [MF-3-1] execCoprocessor と batchGet の応答は、行が 1 つの Region に集まっていても約 1 MiB に収まり、結果は配置に依らない。
//   1 回で返すしかない部分集約と上位 N 件は、16 MiB を超えたら ResourceLimitError で断る
// - [MF-3-2] R2 の回収は WAL を流すたびには走らず、1 回に消す数に上限があり、退役した祖先は 1 つの子だけが片付ける
// - [SF-3-1] TxDO のアラームは TxDO の表を直接読まず、開いた取引は部分索引だけで探す
//
// `STATS=1` で計測値を表示する。

import { serialize } from "node:v8";
import { describe, expect, it } from "vitest";
import { toRows } from "../src/batch";
import { compareBytes, encodeDataRowKey, encodeDataSlotPrefix, encodeDataTableSpan, hashSlotOf } from "../src/codec/key";
import type { CoprocessorExecResult, KeySpan } from "../src/contracts/phase1";
import { ResourceLimitError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { encodeHlc } from "../src/hlc";
import { MppEngine, type MppOptions, type MppServices } from "../src/mpp/mpp-planner";
import { captureSnapshot, readR2Snapshot } from "../src/mpp/r2-snapshot";
import { collectRegionGarbage, gcRegionR2Objects } from "../src/r2/wal-sst";
import { RegionMaintenance, type RegionMaintenanceOptions } from "../src/region/maintenance";
import { COMMIT_RETRY_BUDGET_MS, OUTCOME_RETENTION_MS, SST_LEASE_MS, type RegionRpc } from "../src/region/region-kernel";
import { bindSingleStatement } from "../src/sql/binder";
import { optimizeAndPlan } from "../src/sql/optimizer";
import type { PhysicalPlan, V2CoprocessorPlan } from "../src/sql/plan";
import type { SqliteKvBackend } from "../src/storage/backend";
import { clip } from "../src/txn/fan-out";
import { TxAlarmMultiplexer } from "../src/txn/tx-alarm";
import { TxDO } from "../src/txn/txdo";
import { DistributedTxnClient, type TxnServices } from "../src/txn/txn-client";
import { sqlBlob, sqlInt, sqlText, type SqlValue } from "../src/value";
import { SqliteOracle } from "./oracle/sqlite-oracle";
import { indexDiff } from "./sim/ddl-oracles";
import { SimCluster } from "./sim/sim-cluster";
import { SqliteBackend } from "./sim/sqlite-backend";
import { SeededRng } from "./sim/virtual-runtime";

type Cluster = SimCluster<V2CoprocessorPlan>;
type Options = NonNullable<ConstructorParameters<typeof SimCluster<V2CoprocessorPlan>>[0]>;
type Send = (...args: unknown[]) => Promise<unknown>;
type Around = (regionId: string, method: string, req: Record<string, unknown>, send: (req?: unknown) => Promise<unknown>) => Promise<unknown>;
const stats = (label: string, value: unknown) => {
  if (process.env.STATS === "1") console.log(label, JSON.stringify(value));
};
const cluster = (opts: Options = {}): Cluster => new SimCluster<V2CoprocessorPlan>({ regions: 1, coprocessorRunner: runV2Coprocessor, ...opts });
/** 別の Worker の client。Region への全ての要求の境目に around を挟む。 */
function client(c: Cluster, around: Around, extra: Partial<TxnServices> = {}) {
  const rpc = ((id: string, method: string, ...args: unknown[]) =>
    around(id, method, (args[0] ?? {}) as Record<string, unknown>, (req = args[0]) =>
      (c.rpc as unknown as Send)(id, method, req, ...args.slice(1)))) as unknown as RegionRpc;
  return new DistributedTxnClient({ runtime: c.rt, rpc, meta: c.metaRpc, tx: c.txRpc, ...extra } as TxnServices);
}
const json = (rows: readonly (readonly SqlValue[])[]) =>
  rows.map((r) => JSON.stringify(r, (_, v) => (typeof v === "bigint" ? String(v) : v instanceof Uint8Array ? Buffer.from(v).toString("base64") : v)));
const sorted = (rows: readonly (readonly SqlValue[])[]) => json(rows).sort();

// ---------------------------------------------------------------------------
// [MF-3-1] 1 回の RPC の応答に載る大きさ
// ---------------------------------------------------------------------------

const MIB = 1 << 20;
/** 既定の上限 1 MiB に、上限をまたいだ 1 行と枠の分を足したもの。 */
const RPC_BUDGET = 1.6 * MIB;

interface Traffic {
  largest: number;
  rpcs: number;
}
/** method ごとの RPC の数と、最も大きい要求か応答の、構造化複製での実際の大きさ。 */
function metered(c: Cluster, extra: Partial<TxnServices> = {}) {
  const seen: Record<string, Traffic> = {};
  const engine = new SqlEngine(client(c, async (_id, method, req, send) => {
    const result = await send();
    const t = (seen[method] ??= { largest: 0, rpcs: 0 });
    t.rpcs++;
    t.largest = Math.max(t.largest, serialize(req).length, serialize(result).length);
    return result;
  }, extra));
  return { engine, seen };
}
/** t(id, idx, payload) に、覆わない二次索引 ia(idx) を付けて rows 行入れる。同じ行を SQLite にも入れる。 */
async function payloads(c: Cluster, rows: number, payload: (id: number) => SqlValue) {
  const oracle = new SqliteOracle();
  const e = new SqlEngine(c.client);
  for (const ddl of ["CREATE TABLE t (id INTEGER PRIMARY KEY, idx INTEGER, payload BLOB)", "CREATE INDEX ia ON t (idx)"]) {
    await e.run(ddl);
    oracle.exec(ddl);
  }
  for (let id = 1; id <= rows; id++) {
    const row = [sqlInt(BigInt(id)), sqlInt(BigInt((id * 7) % 40)), payload(id)];
    await e.run("INSERT INTO t VALUES (?, ?, ?)", row);
    oracle.run("INSERT INTO t VALUES (?, ?, ?)", row);
  }
  return { e, oracle };
}
function findNode<K extends PhysicalPlan["kind"]>(plan: unknown, kind: K): Extract<PhysicalPlan, { kind: K }> {
  const seen = new Set<unknown>();
  const queue = [plan];
  for (let node; (node = queue.shift()); ) {
    if (typeof node !== "object" || seen.has(node)) continue;
    seen.add(node);
    if ((node as { kind?: unknown }).kind === kind) return node as Extract<PhysicalPlan, { kind: K }>;
    queue.push(...Object.values(node));
  }
  throw Error("plan has no " + kind);
}
async function planOf(c: Cluster, sql: string) {
  const stmt = bindSingleStatement(sql, await c.client.getCatalog());
  if (stmt.kind !== "query") throw Error("not a query");
  return optimizeAndPlan(stmt.plan, { params: [] });
}
const rowKey = (c: Cluster, id: number) => {
  const v = sqlInt(BigInt(id));
  return encodeDataRowKey(c.meta.getCatalog().tablesByFoldedName.get("t")!.tableId, hashSlotOf(v), [v]);
};

const SCAN = "SELECT * FROM t";
const LOOKUP = "SELECT id, payload FROM t WHERE idx >= 0";
const text = (bytes: number) => (id: number) => sqlText(String.fromCharCode(97 + (id % 26)).repeat(bytes));
const blob = (bytes: number) => (id: number) => sqlBlob(new Uint8Array(bytes).fill(id));

describe("[MF-3-1] 行が大きくても、1 つの Region に集まっていても、1 回の RPC は約 1 MiB に収まる", () => {
  for (const [label, rows, payload] of [
    ["200 KB × 40 行", 40, text(200_000)],
    ["1.5 MB × 4 行", 4, blob(1_500_000)],
    // UTF-16 で運ばれる文字列は、文字数の 2 倍の大きさになる。
    ["20 万字の日本語 × 12 行", 12, (id: number) => sqlText("行の値".repeat(66_666) + id)],
  ] as const)
    for (const [kind, sql, method] of [["走査", SCAN, "execCoprocessor"], ["索引引き", LOOKUP, "batchGet"]] as const)
      it(`${label}の${kind}は、1 Region でも 4 Region でも、応答を分けて SQLite と同じ行を 1 度ずつ返す`, async () => {
        for (const regions of [1, 4] as const) {
          const c = cluster({ regions });
          try {
            const { oracle } = await payloads(c, rows, payload);
            const { engine, seen } = metered(c);
            const { rows: got } = await engine.run(sql);
            stats("[MF-3-1]", { label, kind, regions, seen });
            expect(seen[method]?.rpcs, `${sql} は ${method} を使う`).toBeGreaterThan(0);
            for (const [name, { largest }] of Object.entries(seen)) expect(largest, `${regions} Region ${name}`).toBeLessThanOrEqual(RPC_BUDGET);
            expect(got).toHaveLength(rows);
            expect(sorted(got)).toEqual(sorted(oracle.run(sql).rows));
            oracle.close();
          } finally {
            c.close();
          }
        }
      }, 60_000);

  it("小さな行 256 件の索引引きは、これまでどおり Region ごとに 1 回の batchGet で済む", async () => {
    for (const regions of [1, 4] as const) {
      const c = cluster({ regions });
      try {
        const { oracle } = await payloads(c, 256, (id) => sqlText(`payload-${id}`.padEnd(20, ".")));
        const { engine, seen } = metered(c);
        expect(sorted((await engine.run(LOOKUP)).rows)).toEqual(sorted(oracle.run(LOOKUP).rows));
        expect(seen.batchGet!.rpcs).toBeLessThanOrEqual(regions);
        oracle.close();
      } finally {
        c.close();
      }
    }
  });

  it("ページの切れ目をどこに置いても、向き・絞込・式・LIMIT に依らず、続きをつなげば 1 ページの結果と同じになる", async () => {
    const c = cluster();
    try {
      const rng = new SeededRng(20_261_216);
      const { oracle } = await payloads(c, 60, () => sqlText("x".repeat(rng.int(0, 900))));
      const region = c.region("r0");
      for (const sql of [
        SCAN,
        "SELECT id FROM t WHERE idx % 3 = 0",
        "SELECT payload || payload || idx, id * 2 FROM t WHERE length(payload) > 100",
        "SELECT id, payload FROM t LIMIT 17",
      ]) {
        const node = findNode(await planOf(c, sql), "coprocessor_scan");
        const spans = clip(node.spans as readonly KeySpan[], c.meta.routes()[0]!.span);
        for (const reverse of [false, true]) {
          const plan: V2CoprocessorPlan = { ...node.coprocessorPlan, params: [], reverse };
          const req = { routeEpoch: 1, schemaEpoch: region.schemaEpoch, readTs: region.issue(), readSpans: spans, plan };
          const page = (resumeKey: Uint8Array | null, maxBatchBytes: number, maxBatchRows?: number) => {
            const res = region.execCoprocessor({ ...req, resumeKey, maxBatchBytes, maxBatchRows });
            if (res.status !== "ok") throw Error(res.status);
            return res.value as CoprocessorExecResult;
          };
          const whole = page(null, Infinity);
          expect(whole.nextResumeKey).toBeNull();
          const expected = json(toRows(whole.batch));
          expect(expected.length, sql).toBeGreaterThan(10);
          for (const budget of [1, 700, 2_500, 20_000]) {
            const rows: string[] = [];
            let pages = 0;
            for (let at: Uint8Array | null = null; ; pages++) {
              const { batch, nextResumeKey } = page(at, budget, rng.bool(0.3) ? rng.int(1, 5) : undefined);
              const got = toRows(batch);
              // 1 行だけで超える行も必ず進む。2 行目からは上限の内側に収める。
              if (nextResumeKey) expect(got.length).toBeGreaterThan(0);
              if (got.length > 1) expect(serialize(batch).length).toBeLessThanOrEqual(budget + 1_000);
              rows.push(...json(got));
              if (!nextResumeKey) break;
              at = nextResumeKey;
            }
            expect(rows, `${sql} reverse=${reverse} ${budget}`).toEqual(expected);
            if (budget === 1) expect(pages).toBeGreaterThanOrEqual(expected.length - 1);
          }
        }
      }
      oracle.close();
    } finally {
      c.close();
    }
  });

  it("ページの続きを読む前に Region が分割されても、走査も索引引きも、行を欠かさず重ねない", async () => {
    // 点読取は、値の大きさを読む前に知らないとき (本体に収まる行) に、応答が途中で切れる。知っているとき (TOAST のチャンク) は、
    // 切れない大きさの束に分けて並べて送るので、束の 1 つが答えた後、残りの束が答える前に分ける。
    for (const [sql, method, rows, bytes] of [[SCAN, "execCoprocessor", 40, 200_000], [LOOKUP, "batchGet", 100, 60_000], [LOOKUP, "batchGet", 40, 200_000]] as const)
      for (const regions of [1, 4] as const) {
        const sized = method === "batchGet" && bytes > 64 * 1024;
        const c = cluster({ regions, maxDelayMs: 5 });
        try {
          const { oracle } = await c.run(payloads(c, rows, text(bytes)));
          let split: string | undefined;
          const served = new Set<string>();
          const engine = new SqlEngine(client(c, async (id, m, req, send) => {
            if (m !== method) return send();
            if (split && id.startsWith("mid-")) served.add(id);
            const result = (await send()) as { status: string; value: unknown };
            if (split || result.status !== "ok") return result;
            const asked = (req.keys as Uint8Array[] | undefined)?.length;
            const resume = (result.value as CoprocessorExecResult).nextResumeKey;
            const got = result.value as (Uint8Array | null)[];
            if (sized) {
              expect(got, "大きさの分かっている束は、切れずに全部返る").toHaveLength(asked!);
              if (!((got[0]?.length ?? 0) >= bytes)) return result;
            } else if (!(asked === undefined ? resume : got.length < asked)) return result;
            split = id;
            // まだ返していない分の中ほどで切り、続きが両方の子に分かれるようにする。
            const keys = sized ? c.storedKeys(id, encodeDataTableSpan(1)) : asked === undefined ? c.storedKeys(id, encodeDataTableSpan(1)).filter((k) => compareBytes(k, resume!) >= 0)
              : (req.keys as Uint8Array[]).slice((result.value as unknown[]).length).sort(compareBytes);
            await c.splitter().splitRegion(id, keys[keys.length >> 1]!, "mid");
            return result;
          }));
          const { rows: answer } = await c.run(engine.run(sql));
          expect(split, `${method} の応答が途中で切れている`).toBeDefined();
          expect(c.region(split!).lifecycle).toBe("retired");
          expect([...served].sort(), `${method} ${regions} Region`).toEqual(["mid-L", "mid-R"]);
          expect(sorted(answer)).toEqual(sorted(oracle.run(sql).rows));
          oracle.close();
        } finally {
          c.close();
        }
      }
  }, 60_000);

  // 返したキーだけで窓を調べたことにすると、続きのキーの窓は誰も調べない。取引の開始前に OK を返した確定を見落とす。
  it("応答が途中で切れても、続きのキーの不確実性窓を調べ残さず、開始前に終わった確定を必ず読む", async () => {
    const at = (slot: number) => encodeDataSlotPrefix(1, slot);
    const keys = Array.from({ length: 6 }, (_, i) => at(36 + i));
    // 最後のキーだけ、最初と最後、全部を、1 つずつ別の取引で書き換える。small なら値が縮むので、読み直した応答は、窓を調べた
    // ときの応答より先のキーまで届く。
    for (const [changed, small] of [[[5], false], [[0, 5], true], [[0, 1, 2, 3, 4, 5], true], [[0, 1, 2, 3, 4, 5], false]] as const) {
      // r1 の時計は r0 より進んでいる。r0 から始めた取引の readTs は、r1 で終わった確定より前になる。
      const c = cluster({ regions: 2, skewMs: [0, 200] });
      try {
        const write = async (indexes: readonly number[], value: Uint8Array) => {
          const tx = await c.newWorker().begin();
          tx.stageWrites(indexes.map((i) => ({ kind: "put", key: keys[i]!, value })));
          await tx.commit();
        };
        await c.run(write([0, 1, 2, 3, 4], new Uint8Array(300_000).fill(1)));
        await c.run(write([5], new Uint8Array(300_000).fill(1)));
        await c.rt.advanceBy(1_000);
        for (const i of changed) await c.run(write([i], new Uint8Array(small ? 10 : 300_000).fill(2)));
        const tx = await c.newWorker().begin({ readOnly: true });
        await c.run(tx.getPoint(at(0)));
        const before = tx.readTs;
        const values = await c.run(tx.batchGet(keys));
        expect(values.map((v) => v?.[0]), `${changed} small=${small}`).toEqual(keys.map((_, i) => ((changed as readonly number[]).includes(i) ? 2 : 1)));
        expect(compareBytes(tx.readTs, before)).toBe(1);
        await tx.rollback();
      } finally {
        c.close();
      }
    }
  });

  it("応答の途中で切れた先のキーにある予約には待たず、続きを読むときに決着させる", async () => {
    const c = cluster();
    try {
      const { e } = await payloads(c, 8, text(300_000));
      // TOAST 化で SQL 本体行が小さくなった後も、300 KB 生 KV 値に対する batchGet の 1 MiB 分割と予約遮断を直接検証する。
      const keys = Array.from({ length: 8 }, (_, i) => encodeDataSlotPrefix(99, 36 + i));
      const bigVal = new Uint8Array(300_005).fill(7);
      await c.run((async () => {
        for (const k of keys) {
          const tx = await c.newWorker().begin();
          tx.stageWrites([{ kind: "put", key: k, value: bigVal }]);
          await tx.commit();
        }
      })());
      const region = c.region("r0");
      const req = { routeEpoch: 1, schemaEpoch: region.schemaEpoch };
      const prepared = region.prepare2pc({
        ...req, txId: "blocker", readSpans: [], expiresAtMs: c.rt.now() + 1e6, writeOps: [{ kind: "delete", key: keys[7]! }, { kind: "put", key: keys[1]!, value: Uint8Array.of(0) }],
      });
      expect(prepared.ok).toBe(true);
      const readTs = region.issue();
      const read = (from: readonly Uint8Array[], maxBytes?: number) => region.batchGet({ ...req, readTs, keys: from, maxBytes });
      // 先頭の 1 件だけの応答は、2 件目と 8 件目の予約に阻まれない。2 件目を含む応答は阻まれる。
      const first = read(keys, 1);
      expect(first.status === "ok" && first.value.length).toBe(1);
      expect(read(keys)).toMatchObject({ status: "blocked_by_intent", blockingTxIds: ["blocker"] });
      const rest = read(keys.slice(2));
      expect(rest.status === "ok" && rest.value.length).toBe(3);
      expect(read(keys.slice(5))).toMatchObject({ status: "blocked_by_intent" });
      region.finalize2pc({ txId: "blocker", decision: "abort" });
      // 行のないキーも 1 件として数え、値の位置は尋ねたキーの位置とずれない。
      const missing = encodeDataSlotPrefix(99, 60);
      const mixed = read([missing, keys[0]!, missing, keys[1]!]);
      expect(mixed.status === "ok" && mixed.value.map((v) => v && v.length > 300_000)).toEqual([null, true, null, true]);
      expect(read([])).toMatchObject({ status: "ok", value: [] });
      const all = read(keys, Infinity);
      expect(all.status === "ok" && all.value.length).toBe(8);
      expect((await e.run("SELECT count(*) FROM t")).rows).toEqual([[sqlInt(8n)]]);
    } finally {
      c.close();
    }
  });

  // 故障を入れた試験でも、空の応答を受け取った呼ぶ側が、同じキーを永久に送り直すことがあってはならない。
  it("予約を見ない故障 (readThroughIntent) の下でも、batchGet は少なくとも 1 件を返して必ず先へ進む", async () => {
    const c = cluster({ faults: { readThroughIntent: true } });
    try {
      const keys = Array.from({ length: 8 }, (_, i) => encodeDataSlotPrefix(99, 36 + i));
      const bigVal = new Uint8Array(300_005).fill(7);
      await c.run((async () => {
        for (const k of keys) {
          const tx = await c.newWorker().begin();
          tx.stageWrites([{ kind: "put", key: k, value: bigVal }]);
          await tx.commit();
        }
      })());
      const region = c.region("r0");
      const res = region.batchGet({ routeEpoch: 1, schemaEpoch: region.schemaEpoch, readTs: region.issue(), keys });
      expect(res.status === "ok" && res.value.length).toBe(3);
    } finally {
      c.close();
    }
  });

  it("一意索引の backfill が大きな行を読み直しても、応答を分け、どの行のエントリも欠かさない", async () => {
    const c = cluster({ regions: 2 });
    try {
      const e = new SqlEngine(c.client);
      await e.run("CREATE TABLE t (id INTEGER PRIMARY KEY, u INTEGER, payload TEXT)");
      for (let id = 1; id <= 12; id++) await e.run("INSERT INTO t VALUES (?, ?, 'small')", [sqlInt(BigInt(id)), sqlInt(BigInt(id))]);
      let grown = false;
      let largest = 0;
      let reads = 0;
      const ddl = new SqlEngine(client(c, async (_id, method, _req, send) => {
        if (method === "applyUniqueBackfillBatch" && !grown) {
          grown = true;
          // 走査が読んだ後に、全ての行の索引の値と大きさが変わる。backfill は全行を読み直す。
          const other = new SqlEngine(c.newWorker());
          for (let id = 1; id <= 12; id++)
            await other.run("UPDATE t SET u = u + 100, payload = ? WHERE id = ?", [text(400_000)(id), sqlInt(BigInt(id))]);
        }
        const result = await send();
        if (method === "batchGet") {
          reads++;
          largest = Math.max(largest, serialize(result).length);
        }
        return result;
      }));
      await c.run(ddl.run("CREATE UNIQUE INDEX tu ON t (u)"));
      stats("[MF-3-1] unique backfill", { reads, largest });
      expect(reads).toBeGreaterThan(0);
      expect(largest).toBeLessThanOrEqual(RPC_BUDGET);
      expect(indexDiff(c, "t", "tu")).toEqual({ entries: 12, missing: 0, orphans: 0 });
    } finally {
      c.close();
    }
  });

  // 行は変わらず、u/ のキーにだけ別の行が残した墓標がある。エントリを書くのは backfill だけなので、読み残した行は欠けたままになる。
  it("一意索引の backfill は、読み直しの応答が 1 行ずつに切れても、変わっていない行を 1 つも読み残さない", async () => {
    const c = cluster({ regions: 2 });
    try {
      const e = new SqlEngine(c.client);
      await e.run("CREATE TABLE t (id INTEGER PRIMARY KEY, u INTEGER)");
      const values = Array.from({ length: 12 }, (_, i) => i + 1);
      await e.run(`INSERT INTO t VALUES ${values.map((i) => `(${i}, ${i})`).join(", ")}`);
      let crossed = false;
      const short: number[] = [];
      const ddl = new SqlEngine(client(c, async (_id, method, req, send) => {
        if (method === "applyUniqueBackfillBatch" && !crossed) {
          crossed = true;
          const other = new SqlEngine(c.newWorker());
          await other.run(`INSERT INTO t VALUES ${values.map((i) => `(${100 + i}, ${i})`).join(", ")}`);
          await other.run("DELETE FROM t WHERE id > 100");
        }
        if (method !== "batchGet") return send();
        const result = (await send({ ...req, maxBytes: 1 })) as { value: unknown[] };
        short.push(result.value.length);
        return result;
      }));
      await c.run(ddl.run("CREATE UNIQUE INDEX tu ON t (u)"));
      expect(short.length).toBeGreaterThan(3);
      expect(new Set(short)).toEqual(new Set([1]));
      expect(indexDiff(c, "t", "tu")).toEqual({ entries: 12, missing: 0, orphans: 0 });
    } finally {
      c.close();
    }
  });

  it("1 Region の上位 N 件押し下げが 16 MiB を超えても、走査へ切り替えて 1/4 Region とも SQLite と同じ答えを返す (規則 4)", async () => {
    for (const regions of [1, 4] as const) {
      const c = cluster({ regions });
      try {
        const { oracle } = await payloads(c, 12, blob(1_500_000));
        const big = metered(c);
        // 1 Region では 12 行 = 18 MB でブロッキング押し下げ上限 (16 MiB) を超えるが、1 MiB ページ走査へ自動切替する。
        // `+idx` は索引 ia の順を使わせない。`ORDER BY idx, id` は索引の順に 12 行だけ読むので、Region の上位 N 件を通らない。
        const sql = "SELECT id, payload FROM t ORDER BY +idx, id LIMIT 12";
        const res = await big.engine.run(sql);
        stats(`[MF-3-1] blocking fallback topN r=${regions}`, big.seen);
        expect(json(res.rows)).toEqual(json(oracle.run(sql).rows));
        expect(big.seen.execCoprocessor?.largest ?? 0).toBeLessThanOrEqual(16 * MIB);
        // 収まる分はそのまま押し下げで返る。
        const small = "SELECT id, payload FROM t ORDER BY +idx, id LIMIT 8";
        expect(json((await big.engine.run(small)).rows)).toEqual(json(oracle.run(small).rows));
        // Worker 側の配置非依存メモリ上限 (10 MiB) を超えれば、1 Region でも 4 Region でも同じ ResourceLimitError で断る。
        const capped = new SqlEngine(c.client, { maxMemoryBytes: 10 * MIB });
        const refused = await capped.run(sql).then((r) => `${r.rows.length} rows`, (x: unknown) => x);
        expect(refused).toBeInstanceOf(ResourceLimitError);
        oracle.close();
      } finally {
        c.close();
      }
    }
  }, 60_000);

  it("小さなブロッキング上限でも、上位 N 件と部分集約は 1/4 Region ともページ走査へ切り替えて SQLite と一致し、Region 単体の超過は断る", async () => {
    for (const regions of [1, 4] as const) {
      const c = cluster({ regions });
      try {
        const { oracle } = await payloads(c, 40, text(1_000));
        for (const [sql, maxBlockingBytes] of [
          ["SELECT id, payload FROM t ORDER BY +idx, id LIMIT 10", 5_000],
          ["SELECT payload, count(*), max(id) FROM t GROUP BY payload ORDER BY payload", 2_000],
        ] as const) {
          let blockingRefused = 0;
          let largest = 0;
          const limited = new SqlEngine(
            client(c, async (_id, method, req, send) => {
              const forwarded = method === "execCoprocessor" ? { ...req, maxBlockingBytes } : req;
              try {
                const res = await send(forwarded);
                if (method === "execCoprocessor" || method === "scan") {
                  largest = Math.max(largest, serialize(res).length);
                }
                return res;
              } catch (e) {
                if (method === "execCoprocessor" && e instanceof ResourceLimitError) blockingRefused++;
                throw e;
              }
            }),
          );
          const got = await limited.run(sql);
          expect(blockingRefused, `${regions} ${sql}`).toBeGreaterThan(0);
          expect(largest, `${regions} ${sql}`).toBeLessThanOrEqual(RPC_BUDGET);
          expect(json(got.rows), `${regions} ${sql}`).toEqual(json(oracle.run(sql).rows));
          // 通常の走査にはブロッキング上限は掛からず、そのまま通る。
          expect((await limited.run(SCAN)).rows).toHaveLength(40);
        }
        // Worker 側のメモリ上限が足りなければ、どちらの配置でも決定的に ResourceLimitError になる。
        const tight = new SqlEngine(c.client, { maxMemoryBytes: 8_000 });
        for (const sql of [
          "SELECT id, payload FROM t ORDER BY +idx, id LIMIT 10",
          "SELECT payload, count(*), max(id) FROM t GROUP BY payload",
        ]) {
          const e = await tight.run(sql).catch((x: unknown) => x);
          expect(e, `${regions} tight ${sql}`).toBeInstanceOf(ResourceLimitError);
        }
        oracle.close();
      } finally {
        c.close();
      }
    }
  });
});

// ---------------------------------------------------------------------------
// [MF-3-2] R2 の回収
// ---------------------------------------------------------------------------

const prefixes = (id: string) => [`sst/${id}/`, `sst-pages/${id}/`, `wal/${id}/`];
const objectsOf = (c: Cluster, id: string) => [...c.r2.objects.keys()].filter((k) => prefixes(id).some((p) => k.startsWith(p)));
/** どの書き出しも名乗っていない .sst のページ。いつ消してもよい。 */
async function seedGhosts(c: Cluster, regionId: string, n: number) {
  for (let i = 0; i < n; i++)
    await c.r2.put(`sst-pages/${regionId}/${"0".repeat(16)}/ghost/${String(i).padStart(16, "0")}`, Uint8Array.of(0));
}
const maintenance = (c: Cluster, id: string, opts: RegionMaintenanceOptions = {}, db: SqliteKvBackend = new SqliteBackend()) =>
  new RegionMaintenance(id, () => c.region(id), c.r2, db, c.rt, { meta: () => c.metaRpc, ...opts });
const gc = (c: Cluster, id: string, rpc: RegionRpc = c.rpc) => collectRegionGarbage({ rpc, meta: c.metaRpc, r2: c.r2 }, id);
/** 期限の切れた固定・予約のない状態で、残っている全ての Region の回収を、誰も続きを持たなくなるまで回す。 */
async function drain(c: Cluster) {
  for (const { regionId } of c.meta.routes()) while ((await gc(c, regionId)).hasMore);
}

describe("[MF-3-2] R2 の回収は、消すものがないのに LIST を繰り返さず、1 回の量に上限がある", () => {
  async function table(c: Cluster) {
    const e = new SqlEngine(c.client);
    await e.run("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)");
    await e.run("INSERT INTO t VALUES (0, 0)");
    return e;
  }

  it("2 秒ごとのフラッシュが 20 回続いても、.sst を作り直さない限り、回収の LIST は 1 周期分しか出ない", async () => {
    const c = cluster();
    try {
      const e = await table(c);
      const m = maintenance(c, "r0");
      for (let i = 1; i <= 20; i++) {
        await e.run(`INSERT INTO t VALUES (${i}, ${i})`);
        await c.rt.advanceBy(2_000);
        const report = await m.tick();
        expect(report).toMatchObject({ sst: null, flushedSeq: c.region("r0").store.seq });
      }
      stats("[MF-3-2] list", c.r2.counts);
      expect(c.r2.counts.put).toBe(20);
      expect(c.r2.counts.list).toBeLessThanOrEqual(3);
      // 周期が来れば、書込が続いていても回る。再起動しても、起きるたびには回らない。
      await c.rt.advanceBy(30_000);
      const db = new SqliteBackend();
      const list = async (run: () => Promise<unknown>) => {
        const before = c.r2.counts.list;
        await run();
        return c.r2.counts.list - before;
      };
      expect(await list(() => m.tick())).toBe(3);
      expect(await list(() => maintenance(c, "r0", {}, db).tick())).toBe(3);
      expect(await list(() => maintenance(c, "r0", {}, db).tick())).toBe(0);
      await c.rt.advanceBy(60_000);
      expect(await list(() => maintenance(c, "r0", {}, db).tick())).toBe(3);
      db.close();
    } finally {
      c.close();
    }
  });

  it(".sst を作り直した回は、周期を待たずに古い .sst と WAL を片付ける", async () => {
    const c = cluster({ sstLeaseMs: 1 });
    try {
      const e = await table(c);
      const m = maintenance(c, "r0", { sstRebuildWalEntries: 5 });
      let built = 0;
      for (let i = 1; i <= 20; i++) {
        await e.run(`INSERT INTO t VALUES (${i}, ${i})`);
        await c.rt.advanceBy(2_000);
        if ((await m.tick()).sst) built++;
      }
      expect(built).toBeGreaterThanOrEqual(3);
      expect(c.r2.counts.list).toBeLessThanOrEqual(3 * (built + 1));
      expect(objectsOf(c, "r0").filter((k) => k.startsWith("sst/"))).toHaveLength(1);
      expect(objectsOf(c, "r0").filter((k) => k.startsWith("wal/")).length).toBeLessThanOrEqual(5);
    } finally {
      c.close();
    }
  });

  /** アラームの予約どおりに tick を回し、止まるまでの回数を返す。 */
  async function settle(c: Cluster, m: RegionMaintenance, from: number, max = 200) {
    for (let ticks = 0, at: number | null = from; ; ticks++) {
      if (at === null) return ticks;
      if (ticks >= max) throw Error("the alarm never stops");
      await c.rt.advanceBy(Math.max(0, at - c.rt.now()));
      at = (await m.tick()).nextAtMs;
    }
  }

  it("書込が止まればアラームも止まる。その前に、猶予が最後に切れた書き出しのページまで片付ける", async () => {
    // 周期を長くすると、最初の回の後に要らなくなったものを拾えるのは、止まる前の最後の回だけになる。
    for (const r2GcIntervalMs of [undefined, 24 * 60 * 60_000]) {
      const c = cluster();
      try {
        const e = await table(c);
        const m = maintenance(c, "r0", { r2GcIntervalMs });
        // 書き出しの途中で消えた協調側。ページは 1 枚だけ R2 に届いていて、猶予の間は消せない。
        c.region("r0").exportSnapshotPage(null, 1, "abandoned");
        await c.r2.put(`sst-pages/r0/${"0".repeat(16)}/abandoned/${"0".repeat(16)}`, Uint8Array.of(0));
        await e.run("INSERT INTO t VALUES (1, 1)");
        const ticks = await settle(c, m, m.afterWriteAt());
        stats("[MF-3-2] idle", { r2GcIntervalMs, ticks, lists: c.r2.counts.list });
        expect(c.rt.now()).toBeGreaterThan(OUTCOME_RETENTION_MS);
        expect(objectsOf(c, "r0").filter((k) => k.startsWith("sst-pages/"))).toEqual([]);
        expect(c.r2.counts.list).toBeLessThanOrEqual(r2GcIntervalMs ? 6 : 3 * (OUTCOME_RETENTION_MS / 60_000 + 3));
      } finally {
        c.close();
      }
    }
  });

  it("1,200 個を 1 回では消さずに 500 個で切り上げ、3 回の tick で残さず消す", async () => {
    const c = cluster();
    try {
      await table(c);
      await seedGhosts(c, "r0", 1_200);
      const before = c.r2.counts.delete;
      const first = await gc(c, "r0");
      expect(c.r2.counts.delete - before).toBeLessThanOrEqual(500);
      expect(first).toEqual({ deleted: 500, hasMore: true });
      await seedGhosts(c, "r0", 1_200);
      // 周期は 1 分でも、残りがある間は次のフラッシュと同じ間隔で続ける。
      const m = maintenance(c, "r0");
      const deleted: number[] = [];
      for (let i = 0; i < 3; i++) {
        const report = await m.tick();
        deleted.push(report.r2Deleted);
        expect(report.nextAtMs! - c.rt.now()).toBe(i < 2 ? 2_000 : 30_000);
        await c.rt.advanceBy(2_000);
      }
      expect(deleted).toEqual([500, 500, 200]);
      expect(objectsOf(c, "r0").filter((k) => k.includes("ghost"))).toEqual([]);
      for (const r2GcIntervalMs of [0, -1, 1.5, NaN]) expect(() => maintenance(c, "r0", { r2GcIntervalMs })).toThrow(RangeError);
    } finally {
      c.close();
    }
  });

  it("上限は自分と退役した祖先の合計に掛かり、消し切るまで祖先を忘れない", async () => {
    const c = cluster({ sstLeaseMs: 10 });
    try {
      await table(c);
      await c.run(c.splitter().splitRegion("r0", encodeDataSlotPrefix(1, 32), "s"));
      await c.rt.advanceBy(1_000);
      await drain(c);
      await seedGhosts(c, "s-L", 300);
      await seedGhosts(c, "r0", 900);
      const region = c.region("s-L");
      // 祖先の記録は、猶予が切れていても、列が空だと確かめるまで残る。
      region.inheritClockFloor(region.current(), 0);
      (region as unknown as { db: SqliteKvBackend }).db.exec("INSERT OR REPLACE INTO retired_ancestors VALUES('r0',0)");
      const rounds: unknown[] = [];
      for (let i = 0; i < 3; i++) {
        const before = c.r2.counts.delete;
        const { hasMore } = await gc(c, "s-L");
        rounds.push([c.r2.counts.delete - before, hasMore, region.r2Ancestors()]);
      }
      expect(rounds).toEqual([[500, true, ["r0"]], [500, true, ["r0"]], [200, false, ["r0"]]]);
      expect(objectsOf(c, "r0")).toEqual([]);
      expect(await gc(c, "s-L")).toEqual({ deleted: 0, hasMore: false });
      expect(region.r2Ancestors()).toEqual([]);
    } finally {
      c.close();
    }
  });

  it("自分の分で上限を使い切った回は、祖先に触れずに続きがあると答える。消せない間は、続きがあるとは答えない", async () => {
    const c = cluster({ sstLeaseMs: 10 });
    try {
      await table(c);
      await seedGhosts(c, "r0", 7);
      // 進行中の分割がある間は何も消さない。続きがあると答えると、アラームが 2 秒ごとに空回りする。
      const busy = await gcRegionR2Objects(c.r2, "r0", async () => c.region("r0").r2Retention(), async () => true, 3);
      expect(busy).toEqual({ deleted: 0, empty: false, hasMore: false });
      const exact = await gcRegionR2Objects(c.r2, "r0", async () => c.region("r0").r2Retention(), undefined, 7);
      expect(exact).toEqual({ deleted: 7, empty: false, hasMore: false });
      await c.run(c.splitter().splitRegion("r0", encodeDataSlotPrefix(1, 32), "s"));
      await c.rt.advanceBy(1_000);
      await seedGhosts(c, "s-L", 500);
      const before = c.r2.counts.list;
      expect(await gc(c, "s-L")).toEqual({ deleted: 500, hasMore: true });
      expect(c.r2.counts.list - before).toBe(3);
      expect(c.region("s-L").r2Ancestors()).toEqual(["r0"]);
    } finally {
      c.close();
    }
  });

  it("1 → 2 → 4 → 8 と分割しても、退役した 7 つの祖先は 1 つずつの葉だけが片付け、固定が切れれば R2 に何も残らない", async () => {
    const c = cluster({ genMaxBatches: 2 });
    try {
      const e = new SqlEngine(c.client);
      await e.run("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)");
      await e.run(`INSERT INTO t VALUES ${Array.from({ length: 64 }, (_, i) => `(${i + 1}, ${i})`).join(", ")}`);
      // 最初の親を固定した走査。どの葉も、固定した時刻の版を自分の中に残さなければならない。
      const services = { runtime: c.rt, rpc: c.rpc, meta: c.metaRpc, tx: c.txRpc, r2: c.r2, cache: c.workers[0]! };
      const span = encodeDataTableSpan(1);
      const at = { pinId: "pin", pinTs: c.region("r0").issue(), schemaEpoch: c.meta.getCatalog().schemaEpoch };
      const snapshot = await c.run(captureSnapshot(services, c.meta.routes()[0]!, at, [span]));
      const read = async () => {
        const keys: string[] = [];
        for await (const chunk of readR2Snapshot(c.r2, snapshot, { spans: [span] })) {
          const cursor = chunk.openCursor(span, snapshot.pinTs);
          for (let row = cursor.next(); row; row = cursor.next()) keys.push(Buffer.from(row.key).toString("hex"));
        }
        return keys;
      };
      const expected = await read();
      expect(expected).toHaveLength(64);

      const retired: string[] = [];
      for (const [parts, slot] of [[2, 32], [4, 16], [8, 8]] as const)
        for (let i = 1; i < parts; i += 2) {
          const cut = encodeDataSlotPrefix(1, i * slot);
          const owner = c.meta.routes().find((r) => clip([{ startKey: cut, endKey: span.endKey }], r.span)[0]?.startKey === cut)!.regionId;
          await c.run(c.splitter().splitRegion(owner, cut, `s${parts}-${i}`));
          retired.push(owner);
          await e.run(`UPDATE t SET v = v + 1 WHERE id % 8 = ${i % 8}`);
        }
      const leaves = c.meta.routes().map((r) => r.regionId);
      expect([leaves.length, retired.length]).toEqual([8, 7]);
      const owned = leaves.map((id) => c.region(id).r2Ancestors());
      stats("[MF-3-2] ancestors", owned);
      expect(owned.flat().sort()).toEqual([...retired].sort());
      for (const id of leaves) expect(c.region(id).store.snapshotPins().map((p) => [p.pinId, p.regionId])).toEqual([["pin", "r0"]]);

      // 固定がある間は、どの葉が何度回収しても、最初の親の列と固定した時刻の版は読める。
      for (const id of leaves) await c.run(c.maintain(id, { sst: true, retentionMs: 0, pins: [] }));
      await drain(c);
      expect(await read()).toEqual(expected);
      for (const id of leaves) expect(compareBytes(c.region(id).store.lowWater, snapshot.pinTs)).toBeLessThanOrEqual(0);

      await c.rt.advanceBy(SST_LEASE_MS + 1);
      await drain(c);
      for (const id of retired) expect(objectsOf(c, id), id).toEqual([]);
      // 空だと確かめた次の回からは、どの葉も自分の列しか調べない。
      await drain(c);
      const lists = c.r2.counts.list;
      await drain(c);
      expect(c.r2.counts.list - lists).toBeLessThanOrEqual(3 * leaves.length);
      expect(leaves.flatMap((id) => c.region(id).r2Ancestors())).toEqual([]);
      expect((await e.run("SELECT count(*) FROM t")).rows).toEqual([[sqlInt(64n)]]);
    } finally {
      c.close();
    }
  }, 60_000);

  it("試行が終わる前に固定が切れる設定の MppEngine は作れない", () => {
    const make = (options?: MppOptions) => () => new MppEngine({} as MppServices, options);
    expect(make({ pinTtlMs: 1_000, attemptTimeoutMs: 5_000 })).toThrow(RangeError);
    expect(make({ pinTtlMs: 1_000, attemptTimeoutMs: 5_000 })).toThrow(/pinTtlMs/);
    // 片方だけを変えて、もう片方の既定と食い違う場合も同じ。
    expect(make({ pinTtlMs: 1_000 })).toThrow(RangeError);
    expect(make({ attemptTimeoutMs: 60 * 60_000 })).toThrow(RangeError);
    expect(make({ pinTtlMs: NaN })).toThrow(RangeError);
    for (const ok of [undefined, {}, { attemptTimeoutMs: 50 }, { pinTtlMs: 900, attemptTimeoutMs: 900, maxAttempts: Infinity }]) expect(make(ok)).not.toThrow();
  });
});

// ---------------------------------------------------------------------------
// [SF-3-1] TxDO のアラーム
// ---------------------------------------------------------------------------

describe("[SF-3-1] TxDO のアラームは、決定済みの記録がいくつ残っていても、開いた取引だけを部分索引で探す", () => {
  /** 発行した SELECT を記録する DB。 */
  function recording(db: SqliteKvBackend, log: string[]): SqliteKvBackend {
    return {
      exec: (sql, ...bindings) => {
        if (/^\s*SELECT/i.test(sql)) log.push(sql);
        return db.exec(sql, ...bindings);
      },
      transactionSync: (fn) => db.transactionSync(fn),
    };
  }
  const explain = (db: SqliteKvBackend, sql: string) =>
    db.exec("EXPLAIN QUERY PLAN " + sql, ...Array.from({ length: sql.split("?").length - 1 }, () => 1)).map((r) => r.detail).join("; ");

  function setup() {
    const c = cluster();
    const db = new SqliteBackend();
    const log: string[] = [];
    const alarms: (number | null)[] = [];
    const scheduler = {
      get: async () => alarms.at(-1) ?? null,
      set: async (at: number) => void alarms.push(at),
      clear: async () => void alarms.push(null),
    };
    const mux = new TxAlarmMultiplexer(c.rt, scheduler, { sweepLimit: 600 });
    const tx = new TxDO(recording(db, log), {}, { runtime: mux.runtime, finalize: (id) => mux.finalize(id) });
    const delivered: string[] = [];
    const down = new Set<string>();
    const rpc = (async (_region: string, _method: string, req: { txId: string; decision: string; commitTs?: Uint8Array }) => {
      if (down.has(req.txId)) throw Error("unreachable");
      delivered.push(`${req.txId} ${req.decision}`);
      return { decision: req.decision, commitTs: req.commitTs };
    }) as unknown as RegionRpc;
    mux.attach(tx, rpc, c.metaRpc);
    return { c, db, log, alarms, mux, tx, delivered, down, close: () => (tx.close(), db.close(), c.close()) };
  }

  it("開いた取引の一覧と最も早い期限は tx_records_open だけを読み、表を走査しない", () => {
    const { c, db, log, tx, close } = setup();
    try {
      const now = c.rt.now();
      for (let i = 0; i < 500; i++) {
        tx.register(`done${i}`, encodeHlc(1, 0), ["r0"], now + i);
        tx.decideCommit(`done${i}`, encodeHlc(2, 0));
      }
      expect(tx.earliestOpenExpiryMs()).toBeNull();
      tx.register("open", encodeHlc(1, 0), ["r0"], now + 50);
      tx.register("later", encodeHlc(1, 0), ["r0"], now + 90);
      log.length = 0;
      expect(tx.listExpiredOpenTxIds(now + 49, 10)).toEqual([]);
      expect(tx.listExpiredOpenTxIds(now + 100, 10)).toEqual(["open", "later"]);
      expect(tx.listExpiredOpenTxIds(now + 100, 1)).toEqual(["open"]);
      expect(tx.earliestOpenExpiryMs()).toBe(now + 50);
      expect(new Set(log).size).toBe(2);
      for (const sql of new Set(log)) {
        const plan = explain(db, sql);
        stats("[SF-3-1]", { sql, plan });
        expect(plan).toMatch(/USING (COVERING )?INDEX tx_records_open/);
        expect(plan).not.toMatch(/SCAN tx_records(?! USING (COVERING )?INDEX tx_records_open)|TEMP B-TREE/);
      }
      expect(tx.listUndeliveredExpiredTxIds(now + 9, 100)).toEqual(Array.from({ length: 10 }, (_, i) => `done${i}`));
      expect(tx.listUndeliveredExpiredTxIds(now + 999, 3)).toEqual(["done0", "done1", "done2"]);
      tx.recordParticipantAck("done0", "r0");
      expect(tx.listUndeliveredExpiredTxIds(now + 999, 1)).toEqual(["done1"]);
      expect(tx.hasAnyTxRecords()).toBe(true);
    } finally {
      close();
    }
  });

  it("DB を渡さなくても、期限の中止・配り直し・回収・次の予約はこれまでと同じに動く", async () => {
    const { c, alarms, mux, tx, delivered, down, close } = setup();
    // 鳴った予約は、alarm() が始まる時にはもう DO にない。
    const ring = () => (alarms.push(null), mux.alarm());
    try {
      const now = c.rt.now();
      expect(tx.hasAnyTxRecords()).toBe(false);
      expect(await mux.rearm()).toBeNull();
      tx.register("expires", encodeHlc(1, 0), ["r0", "r1"], now + 1_000);
      tx.register("stuck", encodeHlc(1, 0), ["r0"], now + 2_000);
      tx.decideCommit("stuck", encodeHlc(5, 0));
      down.add("stuck");
      expect(alarms.at(-1)).toBe(now + 1_000);
      expect(await mux.rearm()).toBe(now + 1_000);

      await c.rt.advanceBy(1_000);
      expect(await ring()).toMatchObject({ expired: 1, finalized: 1, failed: 0 });
      expect(delivered).toEqual(["expires abort", "expires abort"]);
      await c.rt.advanceBy(1_500);
      expect(await ring()).toMatchObject({ finalized: 0, failed: 1, nextAtMs: now + 7_500 });
      down.clear();
      await c.rt.advanceBy(5_000);
      expect(await ring()).toMatchObject({ finalized: 1, failed: 0, collected: 0 });
      expect(delivered.at(-1)).toBe("stuck commit");
      // 再送が届き得る間は記録を残し、過ぎれば消してアラームを止める。
      expect(tx.decideCommit("stuck", encodeHlc(5, 0))).toEqual(encodeHlc(5, 0));
      await c.rt.advanceBy(COMMIT_RETRY_BUDGET_MS);
      expect(await ring()).toMatchObject({ collected: 2, nextAtMs: null });
      expect(alarms.at(-1)).toBeNull();
      expect(tx.hasAnyTxRecords()).toBe(false);
    } finally {
      close();
    }
  });
});
