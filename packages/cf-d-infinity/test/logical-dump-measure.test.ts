// 論理ダンプと読み込みの量の測定。既定では走らない。
//   NODE_OPTIONS=--expose-gc DUMP_MEASURE=10,100 npx vitest run test/logical-dump-measure.test.ts
//
// シミュレータの上で、本物の SQLite を持つ Region と、インメモリの R2 と RPC を使う (test/backup-measure.test.ts と同じ土台)。時間は
// この機械の CPU で測った処理そのものの速さで、網の時間を含まない。メモリは、強制的に回収した後の JS のヒープと ArrayBuffer の、
// 始める前からの増え方の山 (置き場が持つ部品そのものは除く)。行は 1 kB ほど。
import { closeSync, mkdtempSync, openSync, readSync, rmSync, writeSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { writeDump } from "../src/dump/dump";
import { Loader } from "../src/dump/load";
import { SqlEngine } from "../src/exec/engine";
import { sleep } from "../src/runtime";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { SqliteOracle } from "./oracle/sqlite-oracle";
import { loadTarget, manifestOf } from "./sim/dump-fixtures";
import { SimCluster } from "./sim/sim-cluster";

const SIZES = (process.env.DUMP_MEASURE ?? "").split(",").filter(Boolean).map(Number);
const MB = 1 << 20;

/** 始めた時からの、ヒープと ArrayBuffer の増え方の山を取る。held は、測る対象の外で持っている量 (インメモリの R2 など)。 */
function meter(held: () => number = () => 0) {
  const gc = (globalThis as { gc?: () => void }).gc;
  gc?.();
  const base = { heap: process.memoryUsage().heapUsed, buffers: process.memoryUsage().arrayBuffers - held() };
  const m = { heapPeakMB: 0, buffersPeakMB: 0, samples: 0 };
  return {
    m,
    sample() {
      gc?.();
      const u = process.memoryUsage();
      m.samples++;
      m.heapPeakMB = Math.max(m.heapPeakMB, +((u.heapUsed - base.heap) / MB).toFixed(1));
      m.buffersPeakMB = Math.max(m.buffersPeakMB, +((u.arrayBuffers - held() - base.buffers) / MB).toFixed(1));
    },
  };
}

describe.skipIf(!SIZES.length)("論理ダンプと読み込みの量", () => {
  it.each(SIZES)("%i MB", async (size) => {
    const c = new SimCluster<V2CoprocessorPlan>({ regions: 4, coprocessorRunner: runV2Coprocessor });
    const sql = new SqlEngine(c.client);
    await sql.run("CREATE TABLE big (id INTEGER PRIMARY KEY, a INTEGER, r REAL, pad TEXT)");
    await sql.run("CREATE INDEX big_a ON big (a)");
    const rows = Math.ceil((size * MB) / 1000);
    for (let at = 0; at < rows; at += 200) {
      const values = Array.from({ length: Math.min(200, rows - at) }, (_, i) => `(${at + i + 1}, ${(at + i) % 97}, ${(at + i) / 7}, '${String.fromCharCode(97 + ((at + i) % 26)).repeat(930)}')`);
      await sql.run(`INSERT INTO big VALUES ${values.join(", ")}`);
      if (at % 20_000 === 0) for (const { regionId } of c.meta.routes()) await c.maintain(regionId, { sst: false, retentionMs: 0, pins: [] });
    }
    for (const { regionId } of c.meta.routes()) await c.maintain(regionId, { sst: true, retentionMs: 0, pins: [] });
    const info = await c.run(c.backup({ concurrency: 1 }).backup("m"));

    // 書き出す。文面はファイルへ書き、同じ塊を SQLite にも流して確かめる (塊は文の境目で切れている)。
    const stored = () => [...c.backups.objects.values()].reduce((n, o) => n + o.length, 0) + [...c.r2.objects.values()].reduce((n, o) => n + o.length, 0);
    const dir = mkdtempSync(join(tmpdir(), "dinf-dump-measure-"));
    const file = join(dir, "dump.sql");
    const fd = openSync(file, "w");
    const lite = new SqliteOracle();
    const dumpMeter = meter(stored);
    let chars = 0;
    let parts = 0;
    let sqliteMs = 0;
    const start = performance.now();
    const summary = await writeDump(
      manifestOf(c, "m"),
      {
        readPart: async (key) => {
          if (++parts % 4 === 0) dumpMeter.sample();
          return c.backups.objects.get(key) ?? null;
        },
      },
      (text) => {
        chars += text.length;
        writeSync(fd, text);
        const at = performance.now();
        lite.exec(text);
        sqliteMs += performance.now() - at;
      },
    );
    const dumpMs = Math.round(performance.now() - start - sqliteMs);
    dumpMeter.sample();
    closeSync(fd);
    expect(summary.rows).toBe(rows);
    expect(lite.run("SELECT count(*) FROM big").rows[0]![0]).toEqual({ tag: "int", value: BigInt(rows) });
    lite.close();
    const out: Record<string, unknown> = { size, rows, parts: info.parts, backupMB: +(info.bytes! / MB).toFixed(1), dump: { ms: dumpMs, textMB: +(chars / MB).toFixed(1), ...dumpMeter.m }, sqliteMs: Math.round(sqliteMs) };

    // 読み込む。別のクラスタ (4 Region) へ、ファイルを 1 MiB ずつ渡す。
    const target = new SimCluster<V2CoprocessorPlan>({ regions: 4, coprocessorRunner: runV2Coprocessor });
    await target.run(sleep(target.rt, c.rt.now() + 1_000));
    const loader = new Loader(loadTarget(target, 1));
    const targetStored = () => [...target.r2.objects.values()].reduce((n, o) => n + o.length, 0);
    const loadMeter = meter(targetStored);
    const decoder = new TextDecoder();
    const buffer = new Uint8Array(MB);
    const input = openSync(file, "r");
    const loadStart = performance.now();
    const loaded = await target.run(
      (async () => {
        for (let n = 0, i = 0; (n = readSync(input, buffer, 0, buffer.length, null)) > 0; i++) {
          await loader.push(decoder.decode(buffer.subarray(0, n), { stream: true }));
          if (i % 8 === 0) loadMeter.sample();
        }
        return loader.finish();
      })(),
    );
    out.load = { ms: Math.round(performance.now() - loadStart), ...loaded, ...loadMeter.m };
    closeSync(input);
    rmSync(dir, { recursive: true, force: true });
    const check = await new SqlEngine(target.newWorker()).run("SELECT count(*), count(DISTINCT a) FROM big");
    expect(check.rows[0]![0]).toEqual({ tag: "int", value: BigInt(rows) });
    target.close();
    console.log("MEASURE-DUMP " + JSON.stringify(out));
    c.close();
  }, 3_600_000);
});
