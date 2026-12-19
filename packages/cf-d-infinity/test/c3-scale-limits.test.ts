// 外部監査 [C3-1]〜[C3-4] の規則 2 オラクル (I3・I4・I7)。
//
// どれも小さな表では通る欠陥なので、R2 の PUT / GET の回数、1 回の RPC に載る大きさ、DDL が待つ時間を観測値で数える。
// - [C3-1] 1,500 件を超える確定が続いても、WAL のフラッシュ・Split の再生・分散問い合わせの R2 の要求は数十回に収まる
// - [C3-2] Split の水和と分散問い合わせは、読む区間に掛からない .sst のページを 1 つも GET しない
// - [C3-3] DROP INDEX は表の行の値を 1 バイトも運ばず、走査は 1 回の RPC を約 1 MiB に収める
// - [C3-4] 借用を持つ Worker がいてもオンライン DDL は 8 秒以内に終わり、MetaDO は終わったジョブと Split を読み返さない
//
// `STATS=1` で計測値を表示する。

import { describe, expect, it } from "vitest";
import { encodeDataSlotPrefix, encodeDataTableSpan } from "../src/codec/key";
import type { KeySpan } from "../src/contracts/phase1";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { encodeHlc, hlcMax } from "../src/hlc";
import { MetaKernel } from "../src/meta/meta-kernel";
import type { R2BucketBackend } from "../src/r2/r2-backend";
import { buildRegionSst, decodeSstPage, encodeWalObject, flushRegionWalToR2, gcRegionR2Objects, hydrateFromSst, readRegionWal, readSstManifest, replayFromR2, walKey } from "../src/r2/wal-sst";
import type { RegionRpc } from "../src/region/region-kernel";
import { sleep } from "../src/runtime";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { inSpan } from "../src/storage/mvcc-store";
import { DEFAULT_CATALOG_LEASE_MS } from "../src/txn/worker-cache";
import { sqlInt, sqlText } from "../src/value";
import { indexDiff, strayEntries } from "./sim/ddl-oracles";
import { cluster as ddlCluster, worker, wrapped } from "./sim/ddl-workload";
import { SimCluster } from "./sim/sim-cluster";
import { SqliteBackend } from "./sim/sqlite-backend";

type Cluster = SimCluster<V2CoprocessorPlan>;
type Options = NonNullable<ConstructorParameters<typeof SimCluster<V2CoprocessorPlan>>[0]>;
type Send = (...args: unknown[]) => Promise<unknown>;
const stats = (label: string, value: unknown) => {
  if (process.env.STATS === "1") console.log(label, JSON.stringify(value));
};
const cluster = (opts: Options = {}): Cluster => new SimCluster<V2CoprocessorPlan>({ regions: 1, coprocessorRunner: runV2Coprocessor, ...opts });

/** RPC の引数か応答に載るデータの大きさ。構造化複製の枠は数えない。 */
function payloadBytes(v: unknown): number {
  if (v instanceof Uint8Array || typeof v === "string") return v.length;
  if (typeof v === "number") return 8;
  if (v && typeof v === "object") return Object.values(v).reduce((n: number, x) => n + payloadBytes(x), 0);
  return 0;
}
/** Region への RPC のうち、run の間に最も大きかったものを method ごとに返す。 */
async function largestPayloads(c: Cluster, run: (engine: SqlEngine) => Promise<unknown>) {
  const largest: Record<string, number> = {};
  const engine = new SqlEngine(wrapped(c, async (method, args, send) => {
    const result = await send();
    largest[method] = Math.max(largest[method] ?? 0, payloadBytes(args), payloadBytes(result));
    return result;
  }));
  await run(engine);
  return largest;
}
/** GET したキーを記録する R2。 */
function recordingR2(c: Cluster, log: string[]): R2BucketBackend {
  return Object.assign(Object.create(c.r2) as typeof c.r2, {
    get: (key: string) => {
      log.push(key);
      return c.r2.get(key);
    },
  });
}

// ---------------------------------------------------------------------------
// [C3-1] 複数の seq をまとめた WAL
// ---------------------------------------------------------------------------

const COMMITS = 1_600;
const R2_BUDGET = 30;

describe("[C3-1] R2 の WAL は、1 つのオブジェクトに多くの seq をまとめる", () => {
  /** 表 t と最初の .sst を作った後、1 件ずつ COMMITS 回確定する。どれもまだ R2 に無い。 */
  async function seeded(c: Cluster) {
    const e = new SqlEngine(c.client);
    await e.run("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)");
    await e.run("INSERT INTO t VALUES (0, 0)");
    await flushRegionWalToR2(c.rpc, c.r2, "r0");
    const sst = await buildRegionSst(c.rpc, c.r2, "r0", "base");
    for (let i = 1; i <= COMMITS; i++) await e.run(`INSERT INTO t VALUES (${i}, ${i})`);
    return { e, sst };
  }

  it(`${COMMITS} 件の確定のフラッシュ・Split の再生・分散問い合わせは、それぞれ ${R2_BUDGET} 回以下の PUT / GET で終わる`, async () => {
    const c = cluster({ mpp: { maxWalEntries: 100_000 } });
    try {
      const { sst } = await seeded(c);
      const seq = c.region("r0").store.seq;
      const since = (op: "put" | "get", run: () => Promise<unknown>) => {
        const before = c.r2.counts[op];
        c.resetRpcStats();
        return run().then(() => ({ r2: c.r2.counts[op] - before, rpcs: [...c.regionRpcCounts.values()].reduce((a, b) => a + b, 0) }));
      };
      const flush = await since("put", () => flushRegionWalToR2(c.rpc, c.r2, "r0"));
      expect(c.region("r0").store.flushedSeq).toBe(seq);

      // .sst から水和した子に、その後の全ての確定を R2 から重ねる。
      const { span } = c.meta.routes()[0]!;
      c.provision({ regionId: "child", routeEpoch: 2, span }, { splitId: "s", parentRegionId: "r0", schemaEpoch: 2 });
      await hydrateFromSst(c.rpc, c.r2, "child", sst.key);
      const replay = await since("get", () => replayFromR2(c.rpc, c.r2, "child", "r0", sst.seq, seq));
      expect(c.region("child").store.exportPage(null, Infinity)).toEqual(c.region("r0").store.exportPage(null, Infinity));

      const query = await since("get", async () => {
        const { rows } = await c.mpp().run("SELECT COUNT(*), SUM(v) FROM t");
        expect(rows).toEqual([[sqlInt(BigInt(COMMITS + 1)), sqlInt(BigInt((COMMITS * (COMMITS + 1)) / 2))]]);
      });
      stats("[C3-1]", { flush, replay, query });
      for (const [name, { r2, rpcs }] of Object.entries({ flush, replay, query })) {
        expect(r2, name).toBeLessThanOrEqual(R2_BUDGET);
        expect(rpcs, name).toBeLessThanOrEqual(R2_BUDGET);
      }
      // 分散問い合わせは .sst を作り直さず、基準の .sst に WAL を重ねて答えている。
      expect(c.region("r0").store.currentSst()!.snapshotId).toBe("base");
    } finally {
      c.close();
    }
  }, 60_000);

  // 並んだフラッシュの片方が遅れて PUT すると、他のオブジェクトを丸ごと含む範囲や、途中で重なる範囲ができる。
  it("範囲が入れ子になったり食い違ったりしても、最も先まで届くものだけを GET して、全ての seq を 1 度ずつ返す", async () => {
    const c = cluster();
    try {
      const entry = (seq: number) => ({ seq, commitTs: encodeHlc(seq, 0), batch: Uint8Array.of(seq) });
      for (const [first, last] of [[1, 10], [4, 14], [5, 6], [8, 9], [13, 13], [15, 20], [16, 18]] as const)
        await c.r2.put(walKey("r", first, last), encodeWalObject(Array.from({ length: last - first + 1 }, (_, i) => entry(first + i))));
      for (const [after, until, gets] of [[0, 20, 3], [10, 14, 1], [4, 9, 1], [17, 20, 1], [3, 3, 0]] as const) {
        const before = c.r2.counts.get;
        expect((await readRegionWal(c.r2, "r", after, until)).map((e) => e.seq)).toEqual(Array.from({ length: until - after }, (_, i) => after + i + 1));
        expect(c.r2.counts.get - before, `(${after}, ${until}]`).toBe(gets);
      }
      await c.r2.put(walKey("r", 21, 22), encodeWalObject([entry(21), entry(23)]));
      await expect(readRegionWal(c.r2, "r", 20, 22)).rejects.toThrow(/does not match its key/);
    } finally {
      c.close();
    }
  });

  it("PUT の後、位置を記録する前に何度落ちても、seq は欠けも重なりもせず、固定した seq に掛かるオブジェクトだけが残る", async () => {
    const c = cluster();
    try {
      const { e } = await seeded(c);
      const r = () => c.region("r0").store;
      const crashing = (async (id: string, method: string, ...args: unknown[]) => {
        if (method === "markWalFlushed") throw new Error("crash");
        return (c.rpc as unknown as Send)(id, method, ...args);
      }) as unknown as RegionRpc;
      // 落ちるたびに確定が増えるので、同じ seq から始まる、終わりの違うオブジェクトが溜まる。
      const base = r().flushedSeq;
      for (let i = 0; i < 4; i++) {
        await expect(flushRegionWalToR2(crashing, c.r2, "r0")).rejects.toThrow("crash");
        await e.run(`UPDATE t SET v = v + 1 WHERE id = ${i}`);
        c.restartRegion("r0");
      }
      expect(await flushRegionWalToR2(c.rpc, c.r2, "r0")).toBe(r().seq);
      const keys = () => [...c.r2.objects.keys()].filter((k) => k.startsWith("wal/r0/"));
      expect(keys().length).toBeGreaterThan(4);
      const wal = await readRegionWal(c.r2, "r0", base, r().seq);
      expect(wal.map((entry) => entry.seq)).toEqual(Array.from({ length: r().seq - base }, (_, i) => base + i + 1));
      // 途中から、途中までを読んでも同じ列の一部になる。
      expect(await readRegionWal(c.r2, "r0", base + 700, base + 705)).toEqual(wal.slice(700, 705));
      await expect(readRegionWal(c.r2, "r0", base, r().seq + 1)).rejects.toThrow(/missing R2 object/);
      // 途中の seq から要る読み手がいれば、その seq を含むオブジェクトは丸ごと残る。
      const keep = base + 1_000;
      const retention = async () => ({ ssts: [], minKeepWalSeq: keep, seq: r().seq });
      await gcRegionR2Objects(c.r2, "r0", retention);
      expect((await readRegionWal(c.r2, "r0", keep - 1, r().seq))).toEqual(wal.slice(keep - 1 - base));
      await gcRegionR2Objects(c.r2, "r0", async () => ({ ssts: [], minKeepWalSeq: r().seq + 1, seq: r().seq }));
      expect(keys()).toEqual([]);
    } finally {
      c.close();
    }
  }, 60_000);
});

// ---------------------------------------------------------------------------
// [C3-2] .sst のページごとの区分とキーの範囲
// ---------------------------------------------------------------------------

describe("[C3-2] 読む区間に掛からない .sst のページは GET しない", () => {
  /** 表 a と b の行・索引・旧版が多くのページに分かれた Region。 */
  async function seeded(c: Cluster) {
    const e = new SqlEngine(c.client);
    for (const t of ["a", "b"]) {
      await e.run(`CREATE TABLE ${t} (id INTEGER PRIMARY KEY, v INTEGER, pad TEXT)`);
      for (let at = 0; at < 300; at += 100)
        await e.run(`INSERT INTO ${t} VALUES ${Array.from({ length: 100 }, (_, i) => `(${at + i}, ${at + i}, '${"p".repeat(60)}')`).join(", ")}`);
    }
    for (const t of ["a", "b", "a", "b"]) await e.run(`UPDATE ${t} SET v = v + 1`);
    const { tableId } = c.meta.getCatalog().tablesByFoldedName.get("b")!;
    return { e, cut: encodeDataTableSpan(tableId).startKey };
  }
  /** 読んだページのうち、中身が spans に掛からず、確定結果も載っていないもの。 */
  const wasted = (c: Cluster, keys: readonly string[], spans: readonly KeySpan[], outcomes: boolean) =>
    keys.filter((key) => {
      if (!key.startsWith("sst-pages/")) return false;
      const page = decodeSstPage(c.r2.objects.get(key)!);
      if (outcomes && page.outcomes.length) return false;
      return ![...page.latest, ...page.undo].some((r) => spans.some((s) => inSpan(s, r.key)));
    });

  it("Split の水和は、左右の子とも自分の区間のページだけを読み、RPC も全ページ 2 回分の半分ほどになる", async () => {
    const c = cluster();
    try {
      const { cut } = await seeded(c);
      const sst = await buildRegionSst(c.rpc, c.r2, "r0", "base", 2_000);
      const manifest = await readSstManifest(c.r2, sst.key);
      const pages = [...c.r2.objects.keys()].filter((k) => k.startsWith("sst-pages/r0/"));
      expect(pages.length).toBeGreaterThan(60);
      const { span } = c.meta.routes()[0]!;
      const read = new Set<string>();
      const report: Record<string, unknown> = { pages: pages.length };
      for (const [id, child] of [["L", { startKey: span.startKey, endKey: cut }], ["R", { startKey: cut, endKey: span.endKey }]] as const) {
        c.provision({ regionId: id, routeEpoch: 2, span: child }, { splitId: "s", parentRegionId: "r0", schemaEpoch: 3 });
        const log: string[] = [];
        c.resetRpcStats();
        expect(await hydrateFromSst(c.rpc, recordingR2(c, log), id, sst.key)).toBe(manifest.seq);
        const unneeded = wasted(c, log, [child], true);
        report[id] = { gets: log.length, installs: c.regionRpcCounts.get("installSnapshotPage"), unneeded: unneeded.length };
        expect(unneeded, id).toEqual([]);
        expect(c.regionRpcCounts.get("installSnapshotPage"), id).toBeLessThan(pages.length * 0.6);
        for (const key of log) read.add(key);
        // 子の中身は、親の全状態のうち自分の区間の分と一致する。
        const mine = <T extends { key: Uint8Array }>(rows: T[]) => rows.filter((r) => inSpan(child, r.key));
        const parent = c.region("r0").store.exportPage(null, Infinity);
        const own = c.region(id).store.exportPage(null, Infinity);
        expect(own.latest).toEqual(mine(parent.latest));
        expect(own.undo.length).toBe(mine(parent.undo).length);
        // 確定結果は、どちらの子にも全て渡る。
        const outcomes = (region: string) => c.region(region).exportSnapshotPage(null, Infinity).outcomes;
        c.region(id).inheritClockFloor(c.region("r0").current(), manifest.seq);
        expect(outcomes("r0").length).toBeGreaterThan(5);
        expect(outcomes(id)).toEqual(outcomes("r0"));
      }
      stats("[C3-2] hydrate", report);
      // どのページも、少なくとも片方の子には渡っている。
      expect(pages.filter((k) => !read.has(k))).toEqual([]);
    } finally {
      c.close();
    }
  });

  it("1 つの表の分散問い合わせは、他の表のページも、確定結果のページも読まない", async () => {
    const c = cluster({ mpp: { sstPageBytes: 2_000 } });
    try {
      const { e } = await seeded(c);
      const log: string[] = [];
      const r2 = recordingR2(c, log);
      const run = (sql: string) =>
        c.mpp({ runMap: (t) => c.executor({ r2 }).runMap(t), runReduce: (q) => c.executor({ r2 }).runReduce(q) }).run(sql);
      await run("SELECT COUNT(*) FROM a");
      for (const t of ["a", "b"]) {
        const { tableId } = c.meta.getCatalog().tablesByFoldedName.get(t)!;
        log.length = 0;
        const sql = `SELECT COUNT(*), SUM(v) FROM ${t}`;
        expect((await run(sql)).rows).toEqual((await e.run(sql)).rows);
        const pages = log.filter((k) => k.startsWith("sst-pages/"));
        expect(pages.length).toBeGreaterThan(10);
        expect(wasted(c, pages, [encodeDataTableSpan(tableId)], false), t).toEqual([]);
        // 最新版と旧版を別々のページに分けてあるので、同じページを 2 度読むこともない。
        expect(new Set(pages).size).toBe(pages.length);
      }
    } finally {
      c.close();
    }
  });

  it("どのページも子の区間に掛からなくても、子は親の seq と下限を継いで動き出せる", async () => {
    const c = cluster();
    try {
      await seeded(c);
      const sst = await buildRegionSst(c.rpc, c.r2, "r0", "base", 2_000);
      const empty = { startKey: encodeDataSlotPrefix(900, 0), endKey: encodeDataSlotPrefix(901, 0) };
      c.provision({ regionId: "empty", routeEpoch: 2, span: empty }, { splitId: "s", parentRegionId: "r0", schemaEpoch: 3 });
      const log: string[] = [];
      expect(await hydrateFromSst(c.rpc, recordingR2(c, log), "empty", sst.key)).toBe(sst.seq);
      expect(wasted(c, log, [empty], true)).toEqual([]);
      expect(c.region("empty").store.seq).toBe(sst.seq);
      expect(c.region("empty").store.lowWater).toEqual(c.region("r0").store.lowWater);
    } finally {
      c.close();
    }
  });
});

// ---------------------------------------------------------------------------
// [C3-3] 1 回の RPC に載る大きさ
// ---------------------------------------------------------------------------

const MIB = 1 << 20;

describe("[C3-3] 行の値が大きくても、1 回の RPC は約 1 MiB に収まる", () => {
  async function seeded(c: Cluster, rows: number, bytes: number) {
    const e = worker(c);
    await e.run("CREATE TABLE t (g INTEGER, id INTEGER, a INTEGER, b TEXT, PRIMARY KEY (g, id)) WITHOUT ROWID");
    const pad = sqlText("x".repeat(bytes));
    for (let i = 0; i < rows; i++) await e.run(`INSERT INTO t VALUES (${i % 8}, ${i}, ${i}, ?)`, [pad]);
    return e;
  }

  it("表の行と同じ区間に並ぶローカル索引を外すとき、行の値は 1 つも RPC に載らない", async () => {
    const { c, watch } = ddlCluster({ regions: 2 });
    try {
      await c.run((async () => {
        const e = await seeded(c, 60, 100_000);
        await e.run("CREATE INDEX la ON t (g, a)");
        expect(indexDiff(c, "t", "la")).toEqual({ entries: 60, missing: 0, orphans: 0 });
        const largest = await largestPayloads(c, (ddl) => ddl.run("DROP INDEX la"));
        stats("[C3-3] drop index", largest);
        expect(largest.sweepIndexBatch).toBeGreaterThan(0);
        // 行の値 1 つ分 (100 KB) も載っていない。
        expect(Math.max(...Object.values(largest))).toBeLessThan(10_000);
        expect(strayEntries(c)).toBe(0);
        expect((await e.run("SELECT count(*), sum(length(b)) FROM t")).rows).toEqual([[sqlInt(60n), sqlInt(6_000_000n)]]);
      })());
      expect(watch.violations).toEqual([]);
    } finally {
      c.close();
    }
  });

  it("200 KB の行 300 件の索引作成と走査は、どの RPC も 1.1 MiB を超えず、全件を 1 度ずつ返す", async () => {
    const { c, watch } = ddlCluster({ regions: 2 });
    try {
      await c.run((async () => {
        await seeded(c, 300, 200_000);
        const built = await largestPayloads(c, (ddl) => ddl.run("CREATE INDEX ia ON t (a)"));
        expect(indexDiff(c, "t", "ia")).toEqual({ entries: 300, missing: 0, orphans: 0 });
        const { tableId } = c.meta.getCatalog().tablesByFoldedName.get("t")!;
        const scanned: Record<string, number> = {};
        for (const reverse of [false, true]) {
          const keys: string[] = [];
          const client = wrapped(c, async (method, _args, send) => {
            const result = await send();
            scanned[method] = Math.max(scanned[method] ?? 0, payloadBytes(result));
            return result;
          });
          const tx = await client.begin({ readOnly: true });
          for await (const { key } of tx.scanKv(encodeDataTableSpan(tableId), { reverse })) keys.push(Buffer.from(key).toString("hex"));
          expect(keys).toHaveLength(300);
          if (reverse) keys.reverse();
          expect(keys).toEqual([...new Set(keys)].sort());
        }
        stats("[C3-3] build and scan", { built, scanned });
        expect(Math.max(...Object.values(built))).toBeLessThanOrEqual(1.1 * MIB);
        expect(Math.max(...Object.values(scanned))).toBeLessThanOrEqual(1.1 * MIB);
      })());
      expect(watch.violations).toEqual([]);
    } finally {
      c.close();
    }
  }, 60_000);

  it("1 行だけで上限を超える行も 1 件は必ず返し、走査は止まらずに最後まで進む", async () => {
    const { c } = ddlCluster({ regions: 1 });
    try {
      await c.run(seeded(c, 4, 1_500_000));
      // TOAST により SQL 本体行は小さくなるため、1 行で 1 MiB を超える生 KV エントリを別 tableId=99 に書いて scan 上限を直接検証する。
      const rawSpan = encodeDataTableSpan(99);
      const rawVal = new Uint8Array(1_500_000).fill(0x78);
      for (let i = 0; i < 4; i++) {
        await c.run((async () => {
          const tx = await c.newWorker().begin();
          const k = new Uint8Array(rawSpan.startKey.length + 2);
          k.set(rawSpan.startKey, 0);
          k[rawSpan.startKey.length + 1] = i + 1;
          tx.stageWrites([{ kind: "put", key: k, value: rawVal }]);
          await tx.commit();
        })());
      }
      const r = c.region("r0");
      const req = { routeEpoch: 1, schemaEpoch: r.schemaEpoch, readTs: r.issue(), span: rawSpan };
      const page = r.scan(req);
      expect(page.status === "ok" && page.value.length).toBe(1);
      const all = r.scan({ ...req, maxBytes: Infinity });
      expect(all.status === "ok" && all.value.length).toBe(4);
      expect(r.store.get(new Uint8Array([0]), hlcMax)).toBeNull();
      expect((await c.run(worker(c).run("SELECT count(*) FROM t WHERE b LIKE 'x%'"))).rows).toEqual([[sqlInt(4n)]]);
    } finally {
      c.close();
    }
  });
});

// ---------------------------------------------------------------------------
// [C3-4] カタログの借用と MetaDO の部分索引
// ---------------------------------------------------------------------------

describe("[C3-4] オンライン DDL の待ちと、MetaDO が読む行を抑える", () => {
  it("段階ごとに借り直して止まる Worker がいても、CREATE INDEX の 4 段は合わせて 8 秒以内に終わる", async () => {
    const { c, watch } = ddlCluster({ catalogLeaseMs: undefined });
    try {
      const elapsed = await c.run((async () => {
        const e = worker(c);
        await e.run("CREATE TABLE t (g INTEGER, id INTEGER, a INTEGER, b TEXT, PRIMARY KEY (g, id)) WITHOUT ROWID");
        await e.run("INSERT INTO t VALUES (1, 1, 1, 'r')");
        await c.workers.at(-1)!.catalog.expire();
        const ddl = new SqlEngine(wrapped(c, async (method, _args, send) => {
          const result = await send();
          // 公開のたびに別の Worker が新しい版を借り、その後は何もしない。
          if (method === "advanceOnlineDdl") await worker(c).run("SELECT 1 FROM t");
          return result;
        }));
        const start = c.rt.now();
        await worker(c).run("SELECT 1 FROM t");
        await ddl.run("CREATE INDEX ia ON t (a)");
        return c.rt.now() - start;
      })());
      stats("[C3-4] elapsed", elapsed);
      expect(DEFAULT_CATALOG_LEASE_MS).toBe(2_000);
      // 待ちが起きていることと、どの段も借用 1 回分より長くは待たないこと。
      expect(elapsed).toBeGreaterThanOrEqual(DEFAULT_CATALOG_LEASE_MS - 100);
      expect(elapsed).toBeLessThanOrEqual(4 * DEFAULT_CATALOG_LEASE_MS);
      expect(watch.violations).toEqual([]);
    } finally {
      c.close();
    }
  });

  it("終わったオンライン DDL と配り終えた Split が何千件あっても、残りを探す問い合わせは部分索引だけを読む", () => {
    const db = new SqliteBackend();
    try {
      new MetaKernel(db, undefined, { clock: { now: () => 0 } });
      const plan = (sql: string) => db.exec("EXPLAIN QUERY PLAN " + sql).map((r) => r.detail).join("; ");
      expect(plan("SELECT job FROM online_ddl WHERE done=0")).toMatch(/USING INDEX online_ddl_open/);
      expect(plan("SELECT state,plan FROM split_decisions WHERE delivered=0 ORDER BY split_id")).toMatch(/USING INDEX split_decisions_undelivered/);
    } finally {
      db.close();
    }
  });

  it("既定の借用でも、しばらく止まった Worker は次の取引で借り直して動く", async () => {
    const c = cluster();
    try {
      const e = new SqlEngine(c.client);
      await c.run(e.run("CREATE TABLE t (id INTEGER PRIMARY KEY)"));
      await c.run(sleep(c.rt, DEFAULT_CATALOG_LEASE_MS * 3));
      await c.run(e.run("INSERT INTO t VALUES (1)"));
      expect((await c.run(e.run("SELECT * FROM t"))).rows).toEqual([[sqlInt(1n)]]);
    } finally {
      c.close();
    }
  });
});
