// 未修正の欠陥の再現 (正しい振る舞いを表明する)。test/read-non-failure-under-writes.test.ts の範囲の外。
//
// 規則 2 (読取は並行する書込に負けて失敗しない)。持ち主: 文をやり直せる `SqlEngine` (`src/exec/engine.ts`)。
// 1 回の走査は、最初の行を渡す前に全ての Region の窓を調べ終えるので失敗しない。1 文が複数の走査に分かれると
// (索引引き・JOIN・副問合せ)、先の走査の行を実行器に渡した後で、次の走査が別の Region に初めて触れる。そこで窓の版を
// 見つけ、先に読んだ区間も変わっていると、"uncertainty refresh failed" になる。実行器に渡した行は取り戻せない。
// 利用者にはまだ 1 行も返していないので、autocommit の SELECT は文ごとやり直せる。
// 直し方: autocommit の SELECT が ConflictError を受けたら、新しい取引で有界回数やり直す。
//
// 激しい競合 (40 行へ 4 本の書き手) では、索引引きの約 1 割、JOIN の約 4 割が失敗する。MetaDO が時刻を配っていた
// 変更前 (8482c95) は、どの形でも "live intent" で 3〜5% だった。

import { expect, it } from "vitest";
import { encodeGlobalIndexKey } from "../../src/codec/key";
import { ConflictError } from "../../src/errors";
import { runV2Coprocessor } from "../../src/exec/coprocessor";
import { SqlEngine } from "../../src/exec/engine";
import { sleep } from "../../src/runtime";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import { sqlInt } from "../../src/value";
import { SimCluster } from "../sim/sim-cluster";
import { SeededRng } from "../sim/virtual-runtime";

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
