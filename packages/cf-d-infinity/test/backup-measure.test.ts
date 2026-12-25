// バックアップと復元の量の測定 (I8)。既定では走らない。`BACKUP_MEASURE=10,100 npx vitest run test/backup-measure.test.ts`。
//
// シミュレータの上で、本物の SQLite を持つ Region・本番と同じ進行役と実行を使う。数えるのは、R2 への要求と量、Region への
// RPC、実行の回数、JS のメモリの山である。時間は、この機械の CPU で、遅延の無いインメモリの R2 と RPC を相手にした値なので、
// 本番の所要時間ではなく、処理そのものの速さの目安になる。
import { describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { sleep } from "../src/runtime";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { scanRegionStats } from "../src/split/region-probe";
import { SimCluster } from "./sim/sim-cluster";

const SIZES = (process.env.BACKUP_MEASURE ?? "").split(",").filter(Boolean).map(Number);
const MB = 1 << 20;

/** 1 回の実行ごとに、R2 への要求の数とメモリを取る。 */
function meter(c: SimCluster<V2CoprocessorPlan>) {
  const r2 = () => Object.values(c.r2.counts).reduce((a, b) => a + b, 0) + Object.values(c.backups.counts).reduce((a, b) => a + b, 0);
  const stored = () => {
    let n = 0;
    for (const o of c.r2.objects.values()) n += o.length;
    for (const o of c.backups.objects.values()) n += o.length;
    return n;
  };
  const m = { tasks: 0, maxTaskR2: 0, heapPeak: 0, buffersPeak: 0 };
  const base = { heap: process.memoryUsage().heapUsed, buffers: process.memoryUsage().arrayBuffers - stored() };
  const sample = () => {
    // `NODE_OPTIONS=--expose-gc` で走らせると、回収できるごみを除いた値になる。
    (globalThis as { gc?: () => void }).gc?.();
    const u = process.memoryUsage();
    m.heapPeak = Math.max(m.heapPeak, u.heapUsed - base.heap);
    // R2 に置いた中身は、インメモリの R2 が持っている。実行の作業用の分だけを見る。
    m.buffersPeak = Math.max(m.buffersPeak, u.arrayBuffers - stored() - base.buffers);
  };
  const wrap = <A, R>(run: (task: A) => Promise<R>) => async (task: A) => {
    const before = r2();
    m.tasks++;
    sample();
    try {
      return await run(task);
    } finally {
      m.maxTaskR2 = Math.max(m.maxTaskR2, r2() - before);
      sample();
    }
  };
  const executor = { runBackup: wrap(c.backupExecutorRpc.runBackup), runRestore: wrap(c.backupExecutorRpc.runRestore) };
  // 部品を 1 つ置くか読むたびにも取る。実行の途中の山を逃さない。
  let ops = 0;
  for (const method of ["put", "get"] as const) {
    const original = c.backups[method].bind(c.backups) as (...args: unknown[]) => Promise<unknown>;
    (c.backups as unknown as Record<string, unknown>)[method] = (...args: unknown[]) => {
      if (++ops % 8 === 0) sample();
      return original(...args);
    };
  }
  return { m, executor };
}
const counts = (c: SimCluster<V2CoprocessorPlan>) => ({
  region: { ...c.r2.counts },
  backups: { ...c.backups.counts },
  rpc: new Map(c.regionRpcCounts),
  bytes: [...c.backups.objects.values()].reduce((n, o) => n + o.length, 0) + [...c.r2.objects.values()].reduce((n, o) => n + o.length, 0),
});
function delta(c: SimCluster<V2CoprocessorPlan>, before: ReturnType<typeof counts>) {
  const after = counts(c);
  const sub = (a: Record<string, number>, b: Record<string, number>) => Object.fromEntries(Object.keys(a).map((k) => [k, a[k]! - b[k]!]).filter(([, v]) => v));
  const rpc = Object.fromEntries([...after.rpc].map(([k, v]) => [k, v - (before.rpc.get(k) ?? 0)]).filter(([, v]) => v));
  return { regionR2: sub(after.region, before.region), backupR2: sub(after.backups, before.backups), rpc, r2Bytes: after.bytes - before.bytes };
}

describe.skipIf(!SIZES.length)("バックアップと復元の量", () => {
  it.each(SIZES)("%i MB", async (size) => {
    const c = new SimCluster<V2CoprocessorPlan>({ regions: 4, coprocessorRunner: runV2Coprocessor });
    const sql = new SqlEngine(c.client);
    await sql.run("CREATE TABLE big (id INTEGER PRIMARY KEY, a INTEGER, pad TEXT)");
    await sql.run("CREATE INDEX big_a ON big (a)");
    const rows = Math.ceil((size * MB) / 1000);
    const t0 = performance.now();
    for (let at = 0; at < rows; at += 200) {
      const values = Array.from({ length: Math.min(200, rows - at) }, (_, i) => `(${at + i + 1}, ${(at + i) % 97}, '${String.fromCharCode(97 + ((at + i) % 26)).repeat(940)}')`);
      await sql.run(`INSERT INTO big VALUES ${values.join(", ")}`);
      // 保守のアラームの代わり。WAL を R2 へ流し続ける。
      if (at % 20_000 === 0) for (const { regionId } of c.meta.routes()) await c.maintain(regionId, { sst: false, retentionMs: 0, pins: [] });
    }
    const seedMs = performance.now() - t0;
    const live: number[] = [];
    for (const { regionId } of c.meta.routes()) live.push((await scanRegionStats(c.rpc, regionId)).liveBytes);
    const out: Record<string, unknown> = { size, rows, seedMs: Math.round(seedMs), regions: live.length, liveMB: live.map((b) => +(b / MB).toFixed(1)) };

    // .sst の無い Region から取る (最初のバックアップ)。写す実行が .sst を作る。
    for (const [label, warm] of [["cold", false], ["warm", true]] as const) {
      if (warm) for (const { regionId } of c.meta.routes()) await c.maintain(regionId, { sst: true, retentionMs: 0, pins: [] });
      const { m, executor } = meter(c);
      c.resetRpcStats();
      const before = counts(c);
      const start = performance.now();
      const info = await c.run(c.backup({ concurrency: 1 }, { executor }).backup(label));
      out[label] = { ms: Math.round(performance.now() - start), parts: info.parts, backupMB: +(info.bytes! / MB).toFixed(1), ...m, heapPeakMB: +(m.heapPeak / MB).toFixed(1), buffersPeakMB: +(m.buffersPeak / MB).toFixed(1), ...delta(c, before) };
    }

    const target = new SimCluster<V2CoprocessorPlan>({ regions: 1, backups: c.backups, coprocessorRunner: runV2Coprocessor });
    await target.run(sleep(target.rt, c.rt.now() + 1_000));
    const { m, executor } = meter(target);
    target.resetRpcStats();
    const before = counts(target);
    const start = performance.now();
    const restored = await target.run(target.restorer({}, { executor }).restore("warm"));
    const ms = Math.round(performance.now() - start);
    const databaseMB = target.meta.routes().map((r) => +((target.region(r.regionId).storageStats().databaseBytes ?? 0) / MB).toFixed(1));
    out.restore = { ms, regions: restored.regions, databaseMB, ...m, heapPeakMB: +(m.heapPeak / MB).toFixed(1), buffersPeakMB: +(m.buffersPeak / MB).toFixed(1), ...delta(target, before) };
    const check = await new SqlEngine(target.newWorker()).run("SELECT count(*), count(DISTINCT a) FROM big");
    expect(check.rows[0]![0]).toEqual({ tag: "int", value: BigInt(rows) });
    console.log("MEASURE " + JSON.stringify(out));
    target.close();
    c.close();
  }, 3_600_000);
});
