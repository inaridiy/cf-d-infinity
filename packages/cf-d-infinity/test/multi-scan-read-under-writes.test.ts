// 規則 2 オラクル: 複数の走査に分かれる autocommit の SELECT (索引引き・JOIN・副問合せ) も、
// 並行する書込に負けて失敗しないことを検証する (`SqlEngine` での読取専用 ConflictError 有界再試行)。

import { expect, it } from "vitest";
import { encodeGlobalIndexKey } from "../src/codec/key";
import { ConflictError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { sleep } from "../src/runtime";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlInt } from "../src/value";
import { SimCluster } from "./sim/sim-cluster";
import { SeededRng } from "./sim/virtual-runtime";

async function scenario(seed: number, query: string) {
  const c = new SimCluster<V2CoprocessorPlan>({
    seed,
    regions: 4,
    splitTables: [1, 2],
    skewMs: [160, -80, 40, -120, 95, -35, 15, -100],
    maxDelayMs: 8,
    coprocessorRunner: runV2Coprocessor,
    maxBatchRows: 8,
    indexCuts: [encodeGlobalIndexKey(1, 1, [sqlInt(1n)], [sqlInt(20n)])],
  });
  const rng = new SeededRng(seed * 31 + 7);
  const result = { reads: 0, conflicts: 0 };
  let running = 4;
  const writer = async () => {
    const engine = new SqlEngine(c.newWorker());
    for (let k = 0; k < 12; ) {
      try {
        await engine.run("BEGIN");
        await engine.run("UPDATE t SET g = (g + 1) % 4, v = v + 1 WHERE id = ?", [sqlInt(BigInt(rng.int(1, 41)))]);
        await engine.run("UPDATE s SET n = n + 1 WHERE id = ?", [sqlInt(BigInt(rng.int(0, 4)))]);
        await engine.run("COMMIT");
        k++;
      } catch (e) {
        if (engine.inTransaction()) await engine.run("ROLLBACK");
        if (!(e instanceof ConflictError)) throw e;
        await sleep(c.rt, rng.int(1, 10));
      }
    }
    running--;
  };
  const reader = async () => {
    const engine = new SqlEngine(c.newWorker());
    while (running > 0) {
      try {
        await engine.run(query);
        result.reads++;
      } catch (e) {
        if (!(e instanceof ConflictError)) throw e;
        result.conflicts++;
      }
      await sleep(c.rt, rng.int(0, 4));
    }
  };
  try {
    const admin = new SqlEngine(c.newWorker());
    await c.run(
      (async () => {
        await admin.run("CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, v INTEGER)");
        await admin.run("CREATE TABLE s (id INTEGER PRIMARY KEY, n INTEGER)");
        await admin.run("CREATE INDEX t_g ON t (g)");
        await admin.run(`INSERT INTO t VALUES ${Array.from({ length: 40 }, (_, i) => `(${i + 1}, ${i % 4}, 10)`).join()}`);
        await admin.run("INSERT INTO s VALUES (0, 1), (1, 1), (2, 1), (3, 1)");
      })(),
    );
    await c.run(Promise.all([...Array.from({ length: 4 }, writer), reader()]));
    return result;
  } finally {
    c.close();
  }
}

it.each([
  ["索引引き", "SELECT id, v FROM t WHERE g = 1 ORDER BY id"],
  ["JOIN", "SELECT COUNT(*), SUM(t.v) FROM t JOIN s ON t.g = s.id"],
  ["副問合せ", "SELECT (SELECT SUM(v) FROM t), (SELECT SUM(n) FROM s)"],
])("複数の走査に分かれる autocommit の SELECT も、並行する書込に負けて失敗しない (%s)", async (_, query) => {
  const total = { reads: 0, conflicts: 0 };
  for (let seed = 1; seed <= 5; seed++) {
    const r = await scenario(seed, query);
    total.reads += r.reads;
    total.conflicts += r.conflicts;
  }
  if (process.env.STATS === "1") console.log(query, JSON.stringify(total));
  expect(total.reads).toBeGreaterThan(20);
  expect(total.conflicts).toBe(0);
}, 60_000);
