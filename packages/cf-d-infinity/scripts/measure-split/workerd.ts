// 自動 Split の設計のための測定 (手元の workerd の側)。scripts/measure-split.mjs が束ねて呼ぶ。Cloudflare には触れない。
//
// 本物の DO・DO の SQLite・RPC の構造化複製・R2 (Miniflare の手元の実装) の上で、SplitCoordinator を Worker の中で動かす。
// ここで信用できるのは、1 台の計算機の中での時間の割合 (全体のうち、親が読み書きを断る時間がどれだけか) と、利用者の文が
// 切替の間にどう見えるか。往復の時間は Cloudflare とは違う (DO も R2 も同じ計算機の中にある)。

import { build } from "esbuild";
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { Miniflare } from "miniflare";

const MIB = 1 << 20;
const COMPAT = "2026-07-01";

async function bundle(root: string, contents: string): Promise<string> {
  const res = await build({
    bundle: true,
    format: "esm",
    platform: "browser",
    target: "es2023",
    external: ["cloudflare:workers"],
    write: false,
    logLevel: "silent",
    stdin: { resolveDir: root, loader: "ts", contents },
  });
  return res.outputFiles![0]!.text;
}

// D∞ の Worker。Measure は DinfDatabase.splitRegion と同じ調整役を、RPC・R2・MetaDO の呼び出しを数えながら動かす。
const SERVER = `
  import { WorkerEntrypoint } from "cloudflare:workers";
  import { isolateFor } from "./src/cloudflare/database";
  import { cloudflareR2 } from "./src/cloudflare/r2-bucket-adapter";
  import { r2KeyPrefixOf, splitServicesFromEnv } from "./src/cloudflare/worker-rpc";
  import { SplitCoordinator } from "./src/split/split-coordinator";
  import { scanRegionStats } from "./src/split/region-probe";
  export { DinfDatabase, DinfMeta, DinfMppExecutor, DinfQuery, DinfRegion, DinfSession, DinfTx } from "./src/cloudflare";

  const sizeOf = (v) => {
    if (v instanceof Uint8Array) return v.length;
    if (v instanceof ArrayBuffer) return v.byteLength;
    if (typeof v === "string") return v.length;
    if (typeof v === "number") return 8;
    if (Array.isArray(v)) return v.reduce((n, x) => n + sizeOf(x), 0);
    if (v && typeof v === "object") return Object.values(v).reduce((n, x) => n + sizeOf(x), 0);
    return 0;
  };

  export class Measure extends WorkerEntrypoint {
    async stats(regionId, fast) {
      const iso = isolateFor(this.env);
      const t = Date.now();
      const s = fast ? await iso.services.rpc(regionId, "storageStats") : await scanRegionStats(iso.services.rpc, regionId);
      return { ms: Date.now() - t, liveRows: s.liveRows ?? 0, liveBytes: s.liveBytes ?? 0, databaseBytes: s.databaseBytes, seq: s.seq, flushedSeq: s.flushedSeq };
    }
    // 統計の 1 ページごとの往復の時間。Region が 1 回の呼び出しで止まる長さの目安 (往復の分だけ長く出る)。
    async statsPages(regionId) {
      const iso = isolateFor(this.env);
      let pages = 0, maxMs = 0, totalMs = 0, rows = 0, limit = 256;
      for (let from = null; ; ) {
        const t = Date.now();
        const page = await iso.services.rpc(regionId, "storageStatsPage", "latest", from, limit);
        const ms = Date.now() - t;
        pages++; totalMs += ms; maxMs = Math.max(maxMs, ms); rows += page.rows;
        if (!page.next) break;
        from = page.next;
        limit = 8192;
      }
      return { pages, maxMs, totalMs, rows };
    }
    // MetaDO への読みの往復の時間。busy は、その時に MetaDO が分割を進めていたか。
    async metaProbe() {
      const { meta } = isolateFor(this.env).services;
      const t0 = Date.now();
      const routes = await meta.routes();
      const t1 = Date.now();
      await meta.getCatalog();
      const t2 = Date.now();
      const unfinished = await meta.unfinishedSplits();
      return { routesMs: t1 - t0, catalogMs: t2 - t1, busy: unfinished.length > 0, regions: routes.length, epoch: Math.max(...routes.map((r) => r.routeEpoch)) };
    }
    async wishes() {
      return isolateFor(this.env).services.meta.splitWishes();
    }
    // hopMs: 調整役の RPC と R2 の要求の前に入れる待ち (ms)。負なら入れない。手元の workerd では、DO も R2 も Worker も 1 つの
    // スレッドの上にあり、調整役の要求が途切れずに続く間は、他の要求が 1 つも進まない (D∞ に触れない要求も止まる)。
    // Cloudflare では要求のたびに網を往復するので、その間に他の要求が進む。待ちを入れて、それに近づける。
    async split(regionId, splitId, hopMs) {
      const hop = () => (hopMs >= 0 ? scheduler.wait(hopMs) : undefined);
      const iso = isolateFor(this.env);
      const stats = await scanRegionStats(iso.services.rpc, regionId);
      const base = splitServicesFromEnv(this.env, iso.services, cloudflareR2(this.env.DINF_R2, { runtime: iso.runtime, keyPrefix: r2KeyPrefixOf(this.env) }));
      const rpcCounts = {};
      const rpcMs = {};
      const r2 = { put: 0, get: 0, list: 0, head: 0, delete: 0, putBytes: 0, getBytes: 0 };
      const held = { maxRpcBytes: 0, maxR2ObjectBytes: 0, peakInFlightBytes: 0 };
      const at = { start: 0, reserved: 0, drain: 0, frozen: 0, public: 0, end: 0 };
      let inFlight = 0;
      let frozenSeq = 0;
      let seqAtDrain = 0;
      const rpc = async (id, method, ...args) => {
        rpcCounts[method] = (rpcCounts[method] ?? 0) + 1;
        if (method === "beginDrain") {
          at.drain = Date.now();
          seqAtDrain = (await base.rpc(id, "status")).seq;
        }
        const bytesIn = sizeOf(args);
        inFlight += bytesIn;
        held.peakInFlightBytes = Math.max(held.peakInFlightBytes, inFlight);
        await hop();
        const t = Date.now();
        try {
          const result = await base.rpc(id, method, ...args);
          const bytesOut = sizeOf(result);
          held.maxRpcBytes = Math.max(held.maxRpcBytes, bytesIn, bytesOut);
          held.peakInFlightBytes = Math.max(held.peakInFlightBytes, inFlight + bytesOut);
          if (method === "freeze") {
            at.frozen = Date.now();
            frozenSeq = result.frozenSeq;
          }
          return result;
        } finally {
          inFlight -= bytesIn;
          rpcMs[method] = (rpcMs[method] ?? 0) + (Date.now() - t);
        }
      };
      const meta = new Proxy(base.meta, {
        get: (target, prop, receiver) => {
          if (prop === "reserveSplit") return async (...a) => { const r = await target.reserveSplit(...a); at.reserved = Date.now(); return r; };
          if (prop === "commitSplit") return async (...a) => { const r = await target.commitSplit(...a); at.public = Date.now(); return r; };
          return Reflect.get(target, prop, receiver);
        },
      });
      const measuredR2 = {
        put: async (key, data) => {
          r2.put++; r2.putBytes += data.length;
          held.maxR2ObjectBytes = Math.max(held.maxR2ObjectBytes, data.length);
          inFlight += data.length;
          held.peakInFlightBytes = Math.max(held.peakInFlightBytes, inFlight);
          await hop();
          try { return await base.r2.put(key, data); } finally { inFlight -= data.length; }
        },
        get: async (key) => {
          r2.get++;
          await hop();
          const object = await base.r2.get(key);
          if (!object) return null;
          const buffer = await object.arrayBuffer();
          r2.getBytes += buffer.byteLength;
          held.maxR2ObjectBytes = Math.max(held.maxR2ObjectBytes, buffer.byteLength);
          held.peakInFlightBytes = Math.max(held.peakInFlightBytes, inFlight + buffer.byteLength);
          return { arrayBuffer: async () => buffer };
        },
        head: (key) => (r2.head++, base.r2.head(key)),
        list: (opts) => (r2.list++, base.r2.list(opts)),
        delete: (key) => (r2.delete++, base.r2.delete(key)),
      };
      at.start = Date.now();
      const { left, right } = await new SplitCoordinator({ ...base, rpc, meta, r2: measuredR2 }).splitRegion(regionId, stats.suggestedSplitKey, splitId);
      at.end = Date.now();
      const stale = await iso.cache.routes.get().catch(() => undefined);
      if (stale) await iso.cache.routes.renew(stale).catch(() => undefined);
      const child = async (c) => {
        const s = await scanRegionStats(base.rpc, c.regionId);
        return { regionId: c.regionId, liveBytes: s.liveBytes, databaseBytes: s.databaseBytes };
      };
      return {
        parent: { liveRows: stats.liveRows, liveBytes: stats.liveBytes, databaseBytes: stats.databaseBytes },
        ms: {
          whole: at.end - at.start,
          reserveToPublic: at.public - at.reserved,
          drainToPublic: at.public - at.drain,
          freezeToPublic: at.public - at.frozen,
        },
        at,
        rpc: rpcCounts,
        rpcMs,
        rpcTotal: Object.values(rpcCounts).reduce((n, x) => n + x, 0),
        r2,
        coordinator: held,
        cutover: { replayedEntries: frozenSeq - seqAtDrain },
        children: [await child(left), await child(right)],
      };
    }
  }
  export default { fetch: () => new Response("not found", { status: 404 }) };
`;

// アプリの Worker。cf-d-infinity/client (src/binding.ts) だけで D∞ を使う。1 つの要求が 1 つの自動確定の文。
const APP = `
  import { connect } from "./src/binding";
  const json = (v) => Response.json(v);
  export default {
    async fetch(request, env) {
      const url = new URL(request.url);
      const q = (k) => Number(url.searchParams.get(k));
      const db = connect(env.DB);
      try {
        switch (url.pathname) {
          case "/create":
            await db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB)");
            return json({ ok: true });
          case "/load": {
            // from から n 行。1 文が 1 つの確定になる (1 Region への 1 確定の上限は 16 MiB)。
            await db
              .prepare("INSERT INTO t (id, v) WITH RECURSIVE s(i) AS (SELECT ? UNION ALL SELECT i + 1 FROM s WHERE i < ?) SELECT i, randomblob(?) FROM s")
              .bind(q("from"), q("from") + q("n") - 1, q("bytes"))
              .run();
            return json({ ok: true });
          }
          case "/write": {
            const t = Date.now();
            await db.prepare("UPDATE t SET v = randomblob(?) WHERE id = ?").bind(q("bytes"), q("id")).run();
            return json({ ok: true, ms: Date.now() - t });
          }
          case "/read": {
            const t = Date.now();
            const row = await db.prepare("SELECT length(v) AS n FROM t WHERE id = ?").bind(q("id")).first();
            return json({ ok: row !== null, ms: Date.now() - t });
          }
          case "/delete": {
            await db.prepare("DELETE FROM t WHERE id >= ? AND id < ?").bind(q("from"), q("to")).run();
            return json({ ok: true });
          }
          case "/ddl": {
            // 分割の間に届く非オンライン DDL。予約中の Split があると MetaDO が断り、取引の入口が取り直す。
            const t = Date.now();
            await db.exec("CREATE TABLE during_split (id INTEGER PRIMARY KEY, v TEXT)");
            return json({ ok: true, ms: Date.now() - t });
          }
          case "/sleep":
            // 対照: D∞ に触れずに待つだけの要求。この間も他の要求が進むかで、測定の道具が要求を並行に流せているかを確かめる。
            await scheduler.wait(q("ms"));
            return json({ ok: true });
          case "/count":
            return json({ ok: true, n: await db.prepare("SELECT count(*) AS n FROM t").first("n") });
          case "/regions": {
            const r = await env.DB.regions({ fast: url.searchParams.has("fast") });
            return json(r.ok ? { ok: true, regions: r.value } : { ok: false, error: r.error });
          }
          case "/meta":
            return json({ ok: true, ...(await env.MEASURE.metaProbe()) });
          case "/wishes":
            return json({ ok: true, wishes: await env.MEASURE.wishes() });
          case "/statsPages":
            return json({ ok: true, ...(await env.MEASURE.statsPages(url.searchParams.get("region"))) });
          case "/stats":
            return json({ ok: true, ...(await env.MEASURE.stats(url.searchParams.get("region"), url.searchParams.has("fast"))) });
          case "/split":
            return json({ ok: true, ...(await env.MEASURE.split(url.searchParams.get("region"), url.searchParams.get("id"), q("hop"))) });
        }
        return new Response("not found", { status: 404 });
      } catch (e) {
        return json({ ok: false, name: e?.name, code: e?.code, message: String(e?.message ?? e) });
      }
    },
  };
`;

function miniflare(server: string, app: string, bindings: Record<string, string> = {}) {
  return new Miniflare({
    workers: [
      {
        name: "dinf",
        modules: true,
        script: server,
        compatibilityDate: COMPAT,
        bindings,
        durableObjects: {
          DINF_REGION: { className: "DinfRegion", useSQLite: true },
          DINF_TX: { className: "DinfTx", useSQLite: true },
          DINF_META: { className: "DinfMeta", useSQLite: true },
          DINF_SESSION: { className: "DinfSession", useSQLite: true },
        },
        r2Buckets: ["DINF_R2"],
      },
      {
        name: "app",
        modules: true,
        script: app,
        compatibilityDate: COMPAT,
        serviceBindings: { DB: { name: "dinf", entrypoint: "DinfDatabase" }, MEASURE: { name: "dinf", entrypoint: "Measure" } },
      },
    ],
  });
}

/** workerd の子プロセスの常駐メモリ (KiB)。全ての DO と Worker が 1 つのプロセスにいる。 */
function workerdRssKiB(): number {
  let total = 0;
  try {
    for (const pid of execFileSync("pgrep", ["-P", String(process.pid)], { encoding: "utf8" }).split("\n").filter(Boolean)) {
      const status = readFileSync(`/proc/${pid}/status`, "utf8");
      if (!/^Name:\s+workerd/m.test(status)) continue;
      total += Number(/^VmRSS:\s+(\d+)/m.exec(status)?.[1] ?? 0);
    }
  } catch {
    // pgrep が無い環境では測らない。
  }
  return total;
}

const percentile = (xs: number[], p: number) => {
  if (!xs.length) return 0;
  const sorted = [...xs].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * p))]!;
};
const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));

interface Op {
  /** noop は D∞ に触れない対照の要求。 */
  readonly kind: "write" | "read" | "noop";
  readonly startedAt: number;
  /** 利用者から見た 1 文の時間 (アプリの Worker への HTTP の往復を含む)。 */
  readonly ms: number;
  readonly ok: boolean;
  readonly error?: string;
}

export async function measureWorkerd(
  root: string,
  liveMiB: number,
  rowBytes: number,
  concurrentWrites: boolean,
  hopMs = 0,
  /** 分割を始めてからこの時間 (ms) の後に CREATE TABLE を 1 つ送る。負なら送らない。 */
  ddlAfterMs = -1,
) {
  const mf = miniflare(await bundle(root, SERVER), await bundle(root, APP));
  try {
    const app = await mf.getWorker("app");
    const call = async (path: string) => (await (await app.fetch("http://app" + path)).json()) as Record<string, unknown> & { ok: boolean };
    const must = async (path: string) => {
      const r = await call(path);
      if (!r.ok) throw new Error(`${path}: ${JSON.stringify(r)}`);
      return r;
    };
    await must("/create");
    const rows = Math.round((liveMiB * MIB) / rowBytes);
    const perStatement = Math.max(1, Math.floor((2 * MIB) / rowBytes));
    const loadStarted = Date.now();
    for (let from = 1; from <= rows; from += perStatement)
      await must(`/load?from=${from}&n=${Math.min(perStatement, rows - from + 1)}&bytes=${rowBytes}`);
    const loadMs = Date.now() - loadStarted;
    // Region の保守のアラームが WAL を R2 へ流し終えるのを待つ (書込から 2 秒後に鳴る)。
    for (let i = 0; i < 300; i++) {
      const s = await must("/stats?region=r0&fast");
      if (s.seq === s.flushedSeq) break;
      await wait(200);
    }
    const fastStats = await must("/stats?region=r0&fast");
    const fullStats = await must("/stats?region=r0");

    const op = async (kind: Op["kind"], id: number): Promise<Op> => {
      const startedAt = Date.now();
      const r = await call(kind === "write" ? `/write?id=${id}&bytes=${rowBytes}` : kind === "read" ? `/read?id=${id}` : "/sleep?ms=0");
      return { kind, startedAt, ms: Date.now() - startedAt, ok: r.ok, ...(r.ok ? {} : { error: `${String(r.name)}/${String(r.code)}: ${String(r.message)}` }) };
    };
    // 分割の前の、同じ文の時間。
    const baseline: Op[] = [];
    for (let i = 0; i < 40; i++) baseline.push(await op(i % 2 ? "write" : "read", ((i * 7919) % rows) + 1));

    // 対照: 待つだけの要求の間に、読みが何回終わるか。
    let sleeping = true;
    let readsDuringSleep = 0;
    const sleeper = must("/sleep?ms=400").finally(() => (sleeping = false));
    while (sleeping) {
      await op("read", 1);
      if (sleeping) readsDuringSleep++;
    }
    await sleeper;

    let splitting = true;
    const ops: Op[] = [];
    const loop = async (kind: Op["kind"], salt: number) => {
      for (let i = 0; splitting; i++) ops.push(await op(kind, ((i * 7919 + salt * 104729) % rows) + 1));
    };
    const rssBefore = workerdRssKiB();
    let rssPeak = rssBefore;
    const sampler = (async () => {
      while (splitting) {
        rssPeak = Math.max(rssPeak, workerdRssKiB());
        await wait(50);
      }
    })();
    // 読みは常に流す。書込は、並行の書込ありの回だけ (2 本)。
    const loops = [loop("read", 1), loop("noop", 4), ...(concurrentWrites ? [loop("write", 2), loop("write", 3)] : [])];
    const splitStarted = Date.now();
    const ddl =
      ddlAfterMs < 0
        ? undefined
        : wait(ddlAfterMs).then(async () => {
            const startedAt = Date.now();
            const r = await call("/ddl");
            return {
              sentAtMs: startedAt - splitStarted,
              ms: Date.now() - startedAt,
              ok: r.ok,
              ...(r.ok ? {} : { error: `${String(r.name)}/${String(r.code)}: ${String(r.message)}` }),
            };
          });
    const split = (await must(`/split?region=r0&id=m&hop=${hopMs}`).finally(() => (splitting = false))) as unknown as {
      ms: { whole: number; reserveToPublic: number; drainToPublic: number; freezeToPublic: number };
      at: { drain: number; public: number };
    } & Record<string, unknown>;
    const splitEnded = Date.now();
    await Promise.all([...loops, sampler]);
    const ddlDuringSplit = await ddl;

    const during = ops.filter((o) => o.startedAt >= splitStarted && o.startedAt <= splitEnded);
    // 利用者の文の時間の並び: 分割の開始からの時刻 (ms) と、その文に掛かった時間。
    const timeline = during.filter((o) => o.ms >= 20).map((o) => `${o.kind}@${o.startedAt - splitStarted}+${o.ms}`);
    const summary = (kind: Op["kind"], from: Op[]) => {
      const xs = from.filter((o) => o.kind === kind);
      const ms = xs.map((o) => o.ms);
      return {
        count: xs.length,
        p50: percentile(ms, 0.5),
        p99: percentile(ms, 0.99),
        max: Math.max(0, ...ms),
        errors: [...new Set(xs.filter((o) => !o.ok).map((o) => o.error!))],
        failed: xs.filter((o) => !o.ok).length,
      };
    };
    // 分割の後も全ての行が読める。
    const count = await must("/count");
    return {
      liveMiB,
      rowBytes,
      rows,
      concurrentWrites,
      hopMs,
      loadMs,
      statsMs: { full: fullStats.ms as number, fast: fastStats.ms as number },
      ...split,
      user: {
        baseline: { write: summary("write", baseline), read: summary("read", baseline) },
        duringSplit: { write: summary("write", during), read: summary("read", during), noop: summary("noop", during) },
      },
      ...(ddlDuringSplit ? { ddlDuringSplit } : {}),
      slowStatements: timeline.slice(0, 40),
      harness: { readsDuringA400msSleep: readsDuringSleep },
      workerdRssMiB: { before: Math.round(rssBefore / 1024), peak: Math.round(rssPeak / 1024) },
      rowsAfter: count.n,
    };
  } finally {
    await mf.dispose();
  }
}

// databaseSize とアラームの性質を調べる小さな DO (D∞ を通さない)。
const PROBE = `
  import { DurableObject } from "cloudflare:workers";
  export class Probe extends DurableObject {
    runs = [];
    size() { return this.ctx.storage.sql.databaseSize; }
    pragma(name) {
      try { return Object.values(this.ctx.storage.sql.exec("PRAGMA " + name).one())[0]; } catch (e) { return "refused: " + e.message; }
    }
    snapshot(step) {
      return { step, databaseSize: this.size(), pageCount: this.pragma("page_count"), freelistCount: this.pragma("freelist_count") };
    }
    async sizes() {
      const sql = this.ctx.storage.sql;
      const out = [this.snapshot("empty")];
      sql.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB)");
      const mib = new Uint8Array(1 << 20);
      for (let i = 0; i < 32; i++) sql.exec("INSERT INTO t VALUES (?, ?)", i, mib);
      out.push(this.snapshot("32 MiB inserted"));
      sql.exec("DELETE FROM t WHERE id < 28");
      out.push(this.snapshot("28 MiB deleted"));
      for (let i = 100; i < 110; i++) sql.exec("INSERT INTO t VALUES (?, ?)", i, mib);
      out.push(this.snapshot("10 MiB inserted again"));
      sql.exec("DROP TABLE t");
      out.push(this.snapshot("table dropped"));
      await this.ctx.storage.deleteAll();
      out.push(this.snapshot("deleteAll"));
      return out;
    }
    // アラームの実行の中で次のアラームを予約し、その時刻を過ぎても実行を続ける。2 つ目が重なって始まるかを見る。
    async startAlarms() {
      this.runs = [];
      await this.ctx.storage.setAlarm(Date.now() + 50);
    }
    async alarm() {
      const run = { started: Date.now(), ended: 0 };
      this.runs.push(run);
      if (this.runs.length < 3) await this.ctx.storage.setAlarm(Date.now() + 200);
      await scheduler.wait(1500);
      run.ended = Date.now();
    }
    alarmRuns() { return this.runs; }
  }
  export default {
    async fetch(request, env) {
      const stub = env.PROBE.get(env.PROBE.idFromName(new URL(request.url).searchParams.get("name") ?? "p"));
      const path = new URL(request.url).pathname;
      if (path === "/sizes") return Response.json(await stub.sizes());
      if (path === "/alarms/start") return Response.json((await stub.startAlarms()) ?? null);
      if (path === "/alarms") return Response.json(await stub.alarmRuns());
      return new Response("not found", { status: 404 });
    },
  };
`;

export async function probeWorkerd(root: string) {
  const mf = new Miniflare({
    modules: true,
    script: await bundle(root, PROBE),
    compatibilityDate: COMPAT,
    durableObjects: { PROBE: { className: "Probe", useSQLite: true } },
  });
  try {
    const get = async (path: string) => (await mf.dispatchFetch("http://probe" + path)).json();
    const sizes = await get("/sizes?name=sizes");
    await get("/alarms/start?name=alarms");
    await wait(6000);
    const runs = (await get("/alarms?name=alarms")) as { started: number; ended: number }[];
    const t0 = runs[0]?.started ?? 0;
    return {
      sizes,
      alarmRuns: runs.map((r) => ({ startedAtMs: r.started - t0, endedAtMs: r.ended - t0 })),
      alarmsOverlap: runs.some((r, i) => i > 0 && r.started < runs[i - 1]!.ended),
    };
  } finally {
    await mf.dispose();
  }
}

type Json = Record<string, unknown> & { ok: boolean };
const summarize = (xs: number[]) => ({ count: xs.length, p50: percentile(xs, 0.5), p99: percentile(xs, 0.99), max: Math.max(0, ...xs) });

/**
 * 自動 Split (Q3b) を、運用者が 1 度も呼ばずに何世代か起こす。totalMiB を積む間と、その後 Region の数が落ち着くまで、
 * 利用者の文 (自動確定の読みと書き) と MetaDO への読みを流し続ける。thresholdBytes は DINF_SPLIT_THRESHOLD_BYTES。
 */
export async function measureAuto(root: string, totalMiB: number, thresholdBytes: number, rowBytes = 1024) {
  const mf = miniflare(await bundle(root, SERVER), await bundle(root, APP), { DINF_SPLIT_THRESHOLD_BYTES: String(thresholdBytes) });
  try {
    const app = await mf.getWorker("app");
    const call = async (path: string) => (await (await app.fetch("http://app" + path)).json()) as Json;
    const must = async (path: string) => {
      const r = await call(path);
      if (!r.ok) throw new Error(`${path}: ${JSON.stringify(r)}`);
      return r;
    };
    await must("/create");
    // 何も起きていない間の、MetaDO への読みの時間。
    const idle = { routes: [] as number[], catalog: [] as number[] };
    for (let i = 0; i < 200; i++) {
      const m = await must("/meta");
      idle.routes.push(m.routesMs as number);
      idle.catalog.push(m.catalogMs as number);
    }

    let running = true;
    let loaded = 0;
    const ops: Op[] = [];
    const busy = { routes: [] as number[], catalog: [] as number[] };
    const quiet = { routes: [] as number[], catalog: [] as number[] };
    /** MetaDO に決着していない Split が初めて見えた時刻 (最初の分割が始まった時刻の目安)。 */
    let firstBusyAt = 0;
    const op = async (kind: Op["kind"], id: number): Promise<Op> => {
      const startedAt = Date.now();
      const r = await call(kind === "write" ? `/write?id=${id}&bytes=${rowBytes}` : kind === "read" ? `/read?id=${id}` : "/sleep?ms=0");
      return { kind, startedAt, ms: Date.now() - startedAt, ok: r.ok, ...(r.ok ? {} : { error: `${String(r.name)}/${String(r.code)}: ${String(r.message)}` }) };
    };
    const loop = async (kind: Op["kind"], salt: number) => {
      for (let i = 0; running; i++) {
        if (kind !== "noop" && loaded === 0) await wait(20);
        else ops.push(await op(kind, ((i * 7919 + salt * 104729) % Math.max(1, loaded)) + 1));
      }
    };
    const metaLoop = async () => {
      while (running) {
        const m = await must("/meta");
        if (m.busy && firstBusyAt === 0) firstBusyAt = Date.now();
        const into = m.busy ? busy : quiet;
        into.routes.push(m.routesMs as number);
        into.catalog.push(m.catalogMs as number);
        await wait(10);
      }
    };
    const loops = [loop("read", 1), loop("write", 2), loop("write", 3), loop("noop", 4), metaLoop()];

    const rows = Math.round((totalMiB * MIB) / rowBytes);
    const perStatement = Math.max(1, Math.floor((2 * MIB) / rowBytes));
    const started = Date.now();
    let loadFailed = 0;
    const loadMs: number[] = [];
    for (let from = 1; from <= rows; from += perStatement) {
      const n = Math.min(perStatement, rows - from + 1);
      const t = Date.now();
      const r = await call(`/load?from=${from}&n=${n}&bytes=${rowBytes}`);
      loadMs.push(Date.now() - t);
      if (!r.ok) loadFailed++;
      else loaded = from + n - 1;
    }
    const loadedAt = Date.now();
    // 積み終えた後。Region の数が 45 秒変わらず、開いた希望も無くなるまで待つ (止まった Region の保守は 30 秒おき)。
    let regions = 0;
    let stableSince = Date.now();
    const timeline: { atMs: number; regions: number }[] = [];
    for (;;) {
      const m = await must("/meta");
      if (m.regions !== regions) {
        regions = m.regions as number;
        stableSince = Date.now();
        timeline.push({ atMs: Date.now() - started, regions });
      }
      const wishes = ((await must("/wishes")).wishes as { state: string }[]).filter((w) => w.state !== "dropped");
      if ((Date.now() - stableSince > 45_000 && !wishes.length && !m.busy) || Date.now() - loadedAt > 420_000) break;
      await wait(1_000);
    }
    running = false;
    await Promise.all(loops);

    const final = await must("/regions");
    const list = final.regions as { regionId: string; routeEpoch: number; liveBytes: number; databaseBytes: number; startKeyHex: string; split?: unknown }[];
    const largest = [...list].sort((a, b) => b.liveBytes - a.liveBytes)[0]!;
    const statsPages = await must(`/statsPages?region=${largest.regionId}`);
    const count = await must("/count");
    const of = (kind: Op["kind"], from = ops) => {
      const xs = from.filter((o) => o.kind === kind);
      return { ...summarize(xs.map((o) => o.ms)), failed: xs.filter((o) => !o.ok).length, errors: [...new Set(xs.filter((o) => !o.ok).map((o) => o.error!))].slice(0, 5) };
    };
    // 積み終えた後の文。大きい INSERT が同じスレッドを使わなくなるので、残りの分割の影響だけが見える。
    const settled = ops.filter((o) => o.startedAt > loadedAt);
    const lastSplitAt = (timeline.at(-1)?.atMs ?? 0) + started;
    const whileSplitting = settled.filter((o) => o.startedAt <= lastSplitAt);
    const slow = ops.filter((o) => o.kind !== "noop").sort((a, b) => b.ms - a.ms)[0];
    return {
      totalMiB,
      thresholdBytes,
      rowBytes,
      rows,
      rowsAfter: count.n,
      seconds: { load: Math.round((loadedAt - started) / 1000), settle: Math.round((Date.now() - loadedAt) / 1000) },
      regions: list.length,
      generations: Math.max(...list.map((r) => r.routeEpoch)) - 1,
      regionLiveMiB: list.map((r) => Math.round(r.liveBytes / MIB)),
      regionDatabaseMiB: list.map((r) => Math.round(r.databaseBytes / MIB)),
      openWishes: list.filter((r) => r.split).map((r) => r.split),
      timeline,
      firstSplitStartedAtMs: firstBusyAt ? firstBusyAt - started : null,
      statements: {
        load: { ...summarize(loadMs), failed: loadFailed },
        write: of("write"),
        read: of("read"),
        noop: of("noop"),
        slowest: slow ? { kind: slow.kind, ms: slow.ms, atMs: slow.startedAt - started } : null,
        afterLoad: {
          splitsAfterLoad: timeline.filter((t) => t.atMs + started > loadedAt).length,
          untilLastSplit: { write: of("write", whileSplitting), read: of("read", whileSplitting), noop: of("noop", whileSplitting) },
          afterLastSplit: {
            write: of("write", settled.filter((o) => o.startedAt > lastSplitAt)),
            read: of("read", settled.filter((o) => o.startedAt > lastSplitAt)),
            noop: of("noop", settled.filter((o) => o.startedAt > lastSplitAt)),
          },
        },
      },
      // MetaDO への読みの往復。idle は何も積む前、quiet は積んでいる間で分割が進んでいないとき、busy は分割を進めているとき。
      metaMs: {
        routes: { idle: summarize(idle.routes), quiet: summarize(quiet.routes), busy: summarize(busy.routes) },
        catalog: { idle: summarize(idle.catalog), quiet: summarize(quiet.catalog), busy: summarize(busy.catalog) },
      },
      // 最も大きい Region の統計を数え直したときの、1 ページの往復の時間。
      statsPages: { regionId: largest.regionId, liveMiB: Math.round(largest.liveBytes / MIB), ...statsPages, ok: undefined },
    };
  } finally {
    await mf.dispose();
  }
}

/**
 * 既定の閾値で自動 Split が始まった後、afterMs だけ待って CREATE TABLE を 1 つ送る。DDL に掛かった時間と、Split の結末を返す。
 * liveMiB は、分割を望むまで積む量の上限。
 */
export async function measureAutoDdl(root: string, afterMs: number, liveMiB = 200, rowBytes = 1024) {
  const mf = miniflare(await bundle(root, SERVER), await bundle(root, APP));
  try {
    const app = await mf.getWorker("app");
    const call = async (path: string) => (await (await app.fetch("http://app" + path)).json()) as Json;
    const must = async (path: string) => {
      const r = await call(path);
      if (!r.ok) throw new Error(`${path}: ${JSON.stringify(r)}`);
      return r;
    };
    await must("/create");
    const rows = Math.round((liveMiB * MIB) / rowBytes);
    const perStatement = Math.max(1, Math.floor((2 * MIB) / rowBytes));
    let loaded = 0;
    let splitStartedAt = 0;
    // 分割が始まる (MetaDO に決着していない Split が現れる) まで積む。
    const watcher = (async () => {
      while (!splitStartedAt) {
        if ((await must("/meta")).busy) splitStartedAt = Date.now();
        else await wait(25);
      }
    })();
    for (let from = 1; from <= rows && !splitStartedAt; from += perStatement) {
      await must(`/load?from=${from}&n=${Math.min(perStatement, rows - from + 1)}&bytes=${rowBytes}`);
      loaded = from + perStatement - 1;
    }
    // 積み終えても始まっていなければ、保守の次の回を待つ。
    for (let i = 0; i < 240 && !splitStartedAt; i++) await wait(500);
    await watcher;
    await wait(Math.max(0, afterMs - (Date.now() - splitStartedAt)));
    const sentAt = Date.now();
    const ddl = await call("/ddl");
    const ddlMs = Date.now() - sentAt;
    // その分割 (か、譲った後のやり直し) が終わるまで待つ。
    let regions = 1;
    const waitFrom = Date.now();
    while (regions < 2 && Date.now() - waitFrom < 150_000) {
      regions = (await must("/meta")).regions as number;
      if (regions < 2) await wait(1_000);
    }
    const wishes = (await must("/wishes")).wishes;
    return {
      afterMs,
      loadedMiB: Math.round((loaded * rowBytes) / MIB),
      sentAtMs: sentAt - splitStartedAt,
      ddl: { ok: ddl.ok, ms: ddlMs, ...(ddl.ok ? {} : { error: `${String(ddl.name)}/${String(ddl.code)}: ${String(ddl.message)}` }) },
      regionsAfter: regions,
      secondsUntilSplit: Math.round((Date.now() - splitStartedAt) / 1000),
      wishes,
      rowsAfter: (await must("/count")).n,
    };
  } finally {
    await mf.dispose();
  }
}
