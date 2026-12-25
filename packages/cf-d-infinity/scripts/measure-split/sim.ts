// 自動 Split の設計のための測定 (シミュレータの側)。scripts/measure-split.mjs が束ねて呼ぶ。
//
// シミュレータは本物の SQLite (node:sqlite、メモリ上) と、遅れのない RPC・R2 を使う。ここで信用できるのは、数えられるもの:
// RPC と R2 の要求の数、運んだバイト数、1 回の要求の大きさ、調整役が同時に抱えるバイト数、SQLite のページ数。
// 時間は Node の CPU の時間で、網の往復を含まない。Cloudflare では、要求の数に往復の時間を掛けた分が上に乗る。

import { runV2Coprocessor } from "../../src/exec/coprocessor";
import { SqlEngine } from "../../src/exec/engine";
import type { MetaRpc } from "../../src/meta/meta-kernel";
import type { R2BucketBackend } from "../../src/r2/r2-backend";
import { RegionMaintenance } from "../../src/region/maintenance";
import type { RegionRpc } from "../../src/region/region-kernel";
import { scanRegionStats } from "../../src/split/region-probe";
import { SplitCoordinator, type SplitServices } from "../../src/split/split-coordinator";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import { sqlBlob, sqlInt, type SqlValue } from "../../src/value";
import { SimCluster } from "../../test/sim/sim-cluster";
import { SqliteBackend } from "../../test/sim/sqlite-backend";

const MIB = 1 << 20;

/** RPC の引数か応答に載るデータの大きさ。構造化複製の枠は数えない。 */
function payloadBytes(v: unknown): number {
  if (v instanceof Uint8Array) return v.length;
  if (typeof v === "string") return v.length;
  if (typeof v === "number") return 8;
  if (Array.isArray(v)) return v.reduce((n: number, x) => n + payloadBytes(x), 0);
  if (v && typeof v === "object") return Object.values(v).reduce((n: number, x) => n + payloadBytes(x), 0);
  return 0;
}

/** 決定的な中身の行 (圧縮は無いので、中身は大きさにだけ効く)。 */
function blob(bytes: number, seed: number): Uint8Array {
  const out = new Uint8Array(bytes);
  let x = (seed * 2654435761) >>> 0 || 1;
  for (let i = 0; i < bytes; i++) {
    x ^= x << 13;
    x >>>= 0;
    x ^= x >>> 17;
    x ^= x << 5;
    x >>>= 0;
    out[i] = x & 0xff;
  }
  return out;
}

type RawDb = { prepare(sql: string): { get(...args: unknown[]): Record<string, unknown> | undefined } };
/** Region の SQLite そのもの (観測器もカーネルも通さない)。 */
function rawDb(c: SimCluster<V2CoprocessorPlan>, id: string): RawDb {
  return (c as unknown as { nodes: Map<string, { db: { db: RawDb } }> }).nodes.get(id)!.db.db;
}

interface Pages {
  readonly pageCount: number;
  readonly freePages: number;
  readonly pageSize: number;
}
/** Region の SQLite のページ数を、観測器を通さずに読む。 */
function pagesOf(c: SimCluster<V2CoprocessorPlan>, id: string): Pages {
  const db = rawDb(c, id);
  const one = (pragma: string) => Object.values(db.prepare(`PRAGMA ${pragma}`).get()!)[0] as number;
  return { pageCount: one("page_count"), freePages: one("freelist_count"), pageSize: one("page_size") };
}

async function load(c: SimCluster<V2CoprocessorPlan>, engine: SqlEngine, rows: number, rowBytes: number) {
  await c.run(engine.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB)"));
  // 1 つの確定を 2 MiB ほどに抑える (1 Region への 1 確定の上限は 16 MiB)。
  const perStatement = Math.max(1, Math.min(40, Math.floor((2 * MIB) / rowBytes)));
  for (let at = 0; at < rows; at += perStatement) {
    const n = Math.min(perStatement, rows - at);
    const params: SqlValue[] = [];
    for (let i = 0; i < n; i++) params.push(sqlInt(at + i + 1), sqlBlob(blob(rowBytes, at + i + 1)));
    await c.run(engine.execute(`INSERT INTO t (id, v) VALUES ${Array.from({ length: n }, () => "(?, ?)").join(", ")}`, params));
  }
}

const maintenanceDbs = new WeakMap<object, Map<string, SqliteBackend>>();
/**
 * 本番と同じ保守 (RegionMaintenance) を、仮想の時間で minutes 分だけ回す。WAL を R2 へ流し、保持期間 (2 分) を過ぎた世代・墓標・
 * 確定結果を回収し、消去の期限が来た世代を閉じる。
 */
async function maintain(c: SimCluster<V2CoprocessorPlan>, minutes = 10) {
  let dbs = maintenanceDbs.get(c);
  if (!dbs) maintenanceDbs.set(c, (dbs = new Map()));
  const deadline = c.rt.now() + minutes * 60_000;
  while (c.rt.now() <= deadline) {
    let next: number | null = null;
    for (const { regionId } of c.meta.routes()) {
      let db = dbs.get(regionId);
      if (!db) dbs.set(regionId, (db = new SqliteBackend()));
      const m = new RegionMaintenance(regionId, () => c.region(regionId), c.r2, db, c.rt, { meta: () => c.metaRpc, tx: () => c.txRpc });
      const report = await m.tick();
      if (report.nextAtMs !== null) next = next === null ? report.nextAtMs : Math.min(next, report.nextAtMs);
    }
    if (next === null) break;
    await c.rt.advanceBy(Math.max(1_000, next - c.rt.now()));
  }
}

export interface SplitMeasurement {
  readonly liveMiB: number;
  readonly rowBytes: number;
  readonly rows: number;
  readonly concurrentWrites: boolean;
  /** 親の統計。物理の大きさは、積んだ直後と、保守で WAL の世代を回収した後。 */
  readonly parent: { liveBytes: number; databaseBytesLoaded: number; databaseBytesMaintained: number };
  /**
   * ページに分けて数える統計 (分割キーを決める) の全体の時間、ページの数、最も長い 1 ページの時間 (ms)。Region は 1 スレッド
   * なので、1 ページの間は他の要求を処理しない。fast は行を読まない統計。rowMidpoint は、比べるための 1 回の同期の走査:
   * 行数を数え、その半分の位置のキーを OFFSET で引く。
   */
  readonly statsMs: { full: number; pages: number; maxPage: number; fast: number; rowMidpoint: number };
  readonly ms: { whole: number; drainToPublic: number; freezeToPublic: number };
  readonly rpc: Record<string, number>;
  readonly rpcTotal: number;
  readonly r2: { put: number; get: number; list: number; head: number; delete: number; putBytes: number; getBytes: number };
  /** 調整役のメモリの目安: 1 回の要求の最大と、同時に抱えた要求の合計の最大。 */
  readonly coordinator: { maxRpcBytes: number; maxR2ObjectBytes: number; peakInFlightBytes: number };
  /** 親が読み書きを断っていた間に子へ再生した WAL の件数と、分割の間に確定した書込の数。 */
  readonly cutover: { replayedEntries: number; commitsDuringSplit: number; writeErrors: string[] };
  readonly children: { regionId: string; liveBytes: number; databaseBytes: number }[];
  readonly parentAfter: Pages;
}

export async function measureSplit(liveMiB: number, rowBytes: number, concurrentWrites: boolean): Promise<SplitMeasurement> {
  const c = new SimCluster<V2CoprocessorPlan>({ regions: 1, coprocessorRunner: runV2Coprocessor, seed: 1 });
  try {
    const engine = new SqlEngine(c.client);
    const rows = Math.round((liveMiB * MIB) / rowBytes);
    await load(c, engine, rows, rowBytes);
    const databaseBytesLoaded = c.region("r0").storageStats().databaseBytes!;
    await maintain(c);

    let t = performance.now();
    let pages = 0;
    let maxPage = 0;
    const timed = ((id: string, method: string, ...args: unknown[]) => {
      const at = performance.now();
      const result = (c.region(id) as unknown as Record<string, (...a: unknown[]) => unknown>)[method]!(...args);
      if (method === "storageStatsPage") {
        pages++;
        maxPage = Math.max(maxPage, performance.now() - at);
      }
      return Promise.resolve(result);
    }) as unknown as RegionRpc;
    const stats = await scanRegionStats(timed, "r0");
    const full = performance.now() - t;
    t = performance.now();
    c.region("r0").storageStats();
    const fast = performance.now() - t;
    t = performance.now();
    const raw = rawDb(c, "r0");
    const n = raw.prepare("SELECT count(*) AS n FROM latest WHERE deleted=0").get()!.n as number;
    raw.prepare("SELECT key FROM latest WHERE deleted=0 ORDER BY key LIMIT 1 OFFSET ?").get(Math.floor(n / 2));
    const rowMidpoint = performance.now() - t;

    const base = c.splitServices();
    const rpcCounts: Record<string, number> = {};
    const r2 = { put: 0, get: 0, list: 0, head: 0, delete: 0, putBytes: 0, getBytes: 0 };
    const coordinator = { maxRpcBytes: 0, maxR2ObjectBytes: 0, peakInFlightBytes: 0 };
    let inFlight = 0;
    const hold = async <T>(bytesIn: number, run: () => Promise<T>, bytesOut: (r: T) => number): Promise<T> => {
      inFlight += bytesIn;
      coordinator.peakInFlightBytes = Math.max(coordinator.peakInFlightBytes, inFlight);
      try {
        const result = await run();
        const out = bytesOut(result);
        // 応答を受け取った時点では、要求と応答の両方が調整役の手元にある。
        coordinator.peakInFlightBytes = Math.max(coordinator.peakInFlightBytes, inFlight + out);
        return result;
      } finally {
        inFlight -= bytesIn;
      }
    };
    const at = { start: 0, drain: 0, frozen: 0, public: 0, end: 0 };
    let frozenSeq = 0;
    let seqAtDrain = 0;
    const rpc = ((id: string, method: string, ...args: unknown[]) => {
      rpcCounts[method] = (rpcCounts[method] ?? 0) + 1;
      if (method === "beginDrain") at.drain = performance.now();
      const bytesIn = payloadBytes(args);
      return hold(
        bytesIn,
        () => (base.rpc as unknown as (...a: unknown[]) => Promise<unknown>)(id, method, ...args),
        (result) => {
          const bytesOut = payloadBytes(result);
          coordinator.maxRpcBytes = Math.max(coordinator.maxRpcBytes, bytesIn, bytesOut);
          if (method === "freeze") {
            at.frozen = performance.now();
            frozenSeq = (result as { frozenSeq: number }).frozenSeq;
          }
          if (method === "beginDrain") seqAtDrain = c.region(id).status().seq;
          return bytesOut;
        },
      );
    }) as unknown as RegionRpc;
    const meta = new Proxy(base.meta, {
      get: (target, prop, receiver) =>
        prop === "commitSplit"
          ? async (...args: Parameters<MetaRpc["commitSplit"]>) => {
              const result = await target.commitSplit(...args);
              at.public = performance.now();
              return result;
            }
          : Reflect.get(target, prop, receiver),
    });
    const measuredR2: R2BucketBackend = {
      put: (key, data) => {
        r2.put++;
        r2.putBytes += data.length;
        coordinator.maxR2ObjectBytes = Math.max(coordinator.maxR2ObjectBytes, data.length);
        return hold(data.length, () => base.r2.put(key, data), () => 0);
      },
      get: async (key) => {
        r2.get++;
        const object = await base.r2.get(key);
        if (!object) return null;
        const buffer = await object.arrayBuffer();
        r2.getBytes += buffer.byteLength;
        coordinator.maxR2ObjectBytes = Math.max(coordinator.maxR2ObjectBytes, buffer.byteLength);
        coordinator.peakInFlightBytes = Math.max(coordinator.peakInFlightBytes, inFlight + buffer.byteLength);
        return { arrayBuffer: async () => buffer };
      },
      head: (key) => (r2.head++, base.r2.head(key)),
      list: (opts) => (r2.list++, base.r2.list(opts)),
      delete: (key) => (r2.delete++, base.r2.delete(key)),
    };
    const services: SplitServices = { ...base, rpc, meta, r2: measuredR2 };

    // 分割の間ずっと、1 行ずつ書き換える (自動確定)。親が断った分は、取引の入口が経路を取り直して届け直す。
    let splitting = true;
    let commitsDuringSplit = 0;
    const writeErrors: string[] = [];
    const writer = async () => {
      const worker = new SqlEngine(c.newWorker());
      for (let i = 0; splitting; i++) {
        try {
          await worker.execute("UPDATE t SET v = ? WHERE id = ?", [sqlBlob(blob(rowBytes, i + 7)), sqlInt((i * 7919) % rows + 1)]);
          commitsDuringSplit++;
        } catch (e) {
          writeErrors.push((e as Error).name + ": " + (e as Error).message);
        }
      }
    };

    at.start = performance.now();
    const split = new SplitCoordinator(services)
      .splitRegion("r0", stats.suggestedSplitKey!, "m")
      .finally(() => {
        at.end = performance.now();
        splitting = false;
      });
    const [{ left, right }] = await c.run(Promise.all([split, concurrentWrites ? writer() : Promise.resolve()]));

    const children = [];
    for (const child of [left, right]) {
      const s = await scanRegionStats(c.rpc, child.regionId);
      children.push({ regionId: child.regionId, liveBytes: s.liveBytes, databaseBytes: s.databaseBytes! });
    }
    return {
      liveMiB,
      rowBytes,
      rows,
      concurrentWrites,
      parent: { liveBytes: stats.liveBytes, databaseBytesLoaded, databaseBytesMaintained: stats.databaseBytes! },
      statsMs: { full, pages, maxPage, fast, rowMidpoint },
      ms: { whole: at.end - at.start, drainToPublic: at.public - at.drain, freezeToPublic: at.public - at.frozen },
      rpc: rpcCounts,
      rpcTotal: Object.values(rpcCounts).reduce((n, x) => n + x, 0),
      r2,
      coordinator,
      cutover: { replayedEntries: frozenSeq - seqAtDrain, commitsDuringSplit, writeErrors: [...new Set(writeErrors)] },
      children,
      parentAfter: pagesOf(c, "r0"),
    };
  } finally {
    c.close();
  }
}

export interface DeleteMeasurement {
  readonly liveMiB: number;
  /** 各時点の、Region が報告する物理の大きさ (空きページを除く) と、ファイルの大きさ (空きページを含む)。 */
  readonly steps: { step: string; liveBytes: number; databaseBytes: number; fileBytes: number; freePages: number }[];
}

/** 大きい DELETE の後と、保守 (世代・墓標の回収) の後に、物理の大きさがどう動くか。 */
export async function measureDelete(liveMiB: number, rowBytes: number): Promise<DeleteMeasurement> {
  const c = new SimCluster<V2CoprocessorPlan>({ regions: 1, coprocessorRunner: runV2Coprocessor, seed: 2 });
  try {
    const engine = new SqlEngine(c.client);
    const rows = Math.round((liveMiB * MIB) / rowBytes);
    const steps: DeleteMeasurement["steps"] = [];
    const record = async (step: string) => {
      const s = await scanRegionStats(c.rpc, "r0");
      const p = pagesOf(c, "r0");
      steps.push({ step, liveBytes: s.liveBytes, databaseBytes: s.databaseBytes!, fileBytes: p.pageCount * p.pageSize, freePages: p.freePages });
    };
    await load(c, engine, rows, rowBytes);
    await record("loaded");
    await maintain(c);
    await record("loaded, after maintenance");
    // 9 割を消す。1 文が 1 つの確定になるので、小分けにする。
    const doomed = Math.floor(rows * 0.9);
    for (let from = 1; from <= doomed; from += 2000)
      await c.run(engine.execute("DELETE FROM t WHERE id >= ? AND id < ?", [sqlInt(from), sqlInt(Math.min(doomed + 1, from + 2000))]));
    await record("90% deleted");
    await maintain(c);
    await record("90% deleted, after maintenance");
    // 空いたページは、次の書込が使う。
    for (let at = rows; at < rows + Math.floor(rows / 2); at += 20) {
      const params: SqlValue[] = [];
      for (let i = 0; i < 20; i++) params.push(sqlInt(at + i + 1), sqlBlob(blob(rowBytes, at + i + 1)));
      await c.run(engine.execute(`INSERT INTO t (id, v) VALUES ${Array.from({ length: 20 }, () => "(?, ?)").join(", ")}`, params));
    }
    await maintain(c);
    await record("50% loaded again, after maintenance");
    return { liveMiB, steps };
  } finally {
    c.close();
  }
}
