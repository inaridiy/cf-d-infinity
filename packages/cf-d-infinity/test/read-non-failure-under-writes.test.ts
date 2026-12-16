// 規則 2 オラクル: 読取は並行する書込に負けて失敗しない (軸 A。持ち主は RegionKernel の読取と DistributedTxnClient)。
//
// 4 Region と 8 Region に分かれた口座表で、6 本の送金 (Region を跨ぐ 2PC、利用者側で ConflictError を再試行) が走る間、
// 利用者側の再試行なしの autocommit `SELECT SUM(balance), COUNT(*)` を繰り返す。RPC には最大 8 ms の遅延を入れる。
// 読取の呼出元へ ConflictError が 1 度も届かず、全ての読取が 32,000 / 32 を返さなければならない。
//
// 読取が失敗し得た経路は 2 つある。
// - 未決定の Write-Intent に当たる。読取だけが決定を有界に待つ (確定と予約は Q2 の no-wait のまま)。
// - 不確実性窓に版を見つけて readTs を引き上げるとき、先に渡した行が変わっている。行を 1 つも渡さないうちに全 Region
//   の窓を調べ終えるので、読み直しで済む。8 Region は、同時に読む 4 つに収まらない場合も同じであることを確かめる。
// セッションはそれぞれ別の Worker に置き、時計は Region ごとに最大 280 ms ずらす。
//
// 保証するのは、1 回の走査で済む文だけ。複数の走査に分かれる文 (索引引き・JOIN・副問合せ) は、先の走査の行を実行器に
// 渡した後で次の走査が窓に当たると、まだ失敗する。test/open/multi-scan-read-under-writes.test.ts を参照。

import { expect, it } from "vitest";
import { ConflictError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { sleep } from "../src/runtime";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlInt, type SqlValue } from "../src/value";
import { SimCluster } from "./sim/sim-cluster";
import { SeededRng } from "./sim/virtual-runtime";

const ACCOUNTS = 32;
const INITIAL = 1000n;
const TOTAL = BigInt(ACCOUNTS) * INITIAL;

const int = (v: SqlValue | undefined): bigint => {
  if (!v || v.tag !== "int") throw new Error("expected integer, got " + String(v));
  return v.value;
};

async function scenario(seed: number, regions: 4 | 8) {
  const c = new SimCluster<V2CoprocessorPlan>({
    seed,
    regions,
    skewMs: [160, -80, 40, -120, 95, -35, 15, -100],
    maxDelayMs: 8,
    coprocessorRunner: runV2Coprocessor,
    maxBatchRows: 8,
  });
  const rng = new SeededRng(seed * 31 + 7);
  const violations: string[] = [];
  const errors: string[] = [];
  const conflictMessages = new Set<string>();
  let readerConflicts = 0,
    reads = 0,
    transfers = 0,
    running = 0;
  try {
    const admin = new SqlEngine(c.newClient());
    await c.run(admin.run("CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)"));
    await c.run(
      admin.run(`INSERT INTO accounts VALUES ${Array.from({ length: ACCOUNTS }, (_, i) => `(${i + 1}, ${INITIAL})`).join(", ")}`),
    );

    const transfer = async (session: number) => {
      const engine = new SqlEngine(c.newWorker());
      for (let k = 0; k < 8; k++) {
        const from = BigInt(rng.int(1, ACCOUNTS + 1));
        let to = BigInt(rng.int(1, ACCOUNTS + 1));
        if (to === from) to = (from % BigInt(ACCOUNTS)) + 1n;
        const amount = BigInt(rng.int(1, 50));
        for (let attempt = 0; ; attempt++) {
          if (attempt > 200) throw new Error(`session ${session} starved`);
          try {
            await engine.run("BEGIN");
            const a = int((await engine.run("SELECT balance FROM accounts WHERE id = ?", [sqlInt(from)])).rows[0]?.[0]);
            const b = int((await engine.run("SELECT balance FROM accounts WHERE id = ?", [sqlInt(to)])).rows[0]?.[0]);
            await sleep(c.rt, rng.int(0, 6));
            await engine.run("UPDATE accounts SET balance = ? WHERE id = ?", [sqlInt(a - amount), sqlInt(from)]);
            await engine.run("UPDATE accounts SET balance = ? WHERE id = ?", [sqlInt(b + amount), sqlInt(to)]);
            await engine.run("COMMIT");
            transfers++;
            break;
          } catch (e) {
            if (engine.inTransaction()) await engine.run("ROLLBACK");
            if (!(e instanceof ConflictError)) throw e;
            await sleep(c.rt, rng.int(1, 10));
          }
        }
      }
    };
    const reader = async () => {
      const engine = new SqlEngine(c.newWorker());
      while (running > 0) {
        try {
          const row = (await engine.run("SELECT SUM(balance), COUNT(*) FROM accounts")).rows[0]!;
          reads++;
          if (int(row[0]) !== TOTAL || int(row[1]) !== BigInt(ACCOUNTS))
            violations.push(`read ${int(row[0])} / ${int(row[1])}`);
        } catch (e) {
          if (e instanceof ConflictError) {
            readerConflicts++;
            conflictMessages.add(e.message);
          } else errors.push((e as Error).message);
        }
        await sleep(c.rt, rng.int(0, 4));
      }
    };
    const writers = Array.from({ length: 6 }, (_, s) => {
      running++;
      return transfer(s).finally(() => running--);
    });
    await c.run(Promise.all([...writers, reader()]));
    const final = (await c.run(admin.run("SELECT SUM(balance), COUNT(*) FROM accounts"))).rows[0]!;
    if (int(final[0]) !== TOTAL || int(final[1]) !== BigInt(ACCOUNTS)) violations.push(`final ${int(final[0])}`);
    return { readerConflicts, conflictMessages: [...conflictMessages], violations, errors, reads, transfers };
  } finally {
    c.close();
  }
}

const seeds = process.env.READ_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4, 5];
it.each(
  ([4, 8] as const).flatMap((regions) => seeds.map((seed) => ({ regions, seed }))),
)("$regions Region・seed $seed: 再試行なしの autocommit 読取は 2PC 送金と並行しても ConflictError にならず、常に 32,000 / 32", async ({ regions, seed }) => {
  const r = await scenario(seed, regions);
  if (process.env.STATS === "1") console.log(seed, JSON.stringify(r));
  expect(r.transfers).toBe(48);
  expect(r.reads).toBeGreaterThan(5);
  expect({ readerConflicts: r.readerConflicts, violations: r.violations, errors: r.errors }).toEqual({
    readerConflicts: 0,
    violations: [],
    errors: [],
  });
}, 60_000);
