// TRIGGER を、複数の Region・通信の障害・版の古い Worker の中で確かめる。
//
// 行の数と値の合計を別の表 cnt に保つ TRIGGER を、書き手を止めずに作っては落とす。TRIGGER を作る取引は、同じ取引で cnt を数え直す。
// TRIGGER を知らない Worker の書込が 1 つでも後から確定すれば (Q9 の triggerComplete)、cnt は u と合わなくなる。
//
// 費用は、本体の文を手で書いた取引と比べる。本体が OLD / NEW で引く行は索引で読み、表の大きさに依らない。
//
// seed は TRIGGER_SEEDS=1,2,... で差し替えられる。`STATS=1` で計測値を表示する。

import { describe, expect, it } from "vitest";
import { ConstraintError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { sleep } from "../src/runtime";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { cluster, int, json, retry, worker } from "./sim/ddl-workload";
import { spansFromCuts } from "./sim/region-cuts";
import { SimCluster, type Faults } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.TRIGGER_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4, 5, 6];
const BUCKETS = 4;
const BUMP = (row: "new" | "old", sign: "+" | "-") => `UPDATE cnt SET n = n ${sign} 1, total = total ${sign} ${row}.v WHERE k = ${row}.id % ${BUCKETS};`;
const TRIGGERS = [
  `CREATE TRIGGER ti AFTER INSERT ON u BEGIN ${BUMP("new", "+")} END`,
  `CREATE TRIGGER td AFTER DELETE ON u BEGIN ${BUMP("old", "-")} END`,
  `CREATE TRIGGER tu AFTER UPDATE OF id, v ON u WHEN old.id <> new.id OR old.v <> new.v BEGIN ${BUMP("old", "-")} ${BUMP("new", "+")} END`,
];
/** 表 u を数え直す文。行のない区分も 0 で作る。 */
const RECOUNT = `INSERT INTO cnt SELECT b.k, count(u.id), coalesce(sum(u.v), 0) FROM (SELECT 0 AS k UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3) AS b LEFT JOIN u ON u.id % ${BUCKETS} = b.k GROUP BY b.k`;

/** 書き手 3 つと読み手 2 つが動く間に、TRIGGER を作り、落とす。 */
async function chaos(seed: number, faults?: Faults) {
  const { c } = cluster({
    seed, regions: 4, splitTables: [1, 2], skewMs: [0, 60, -45, 110], maxDelayMs: 3, duplicateRate: 0.05, dropRate: 0.05,
    restartRate: 0.003, metaRestartRate: 0.01, txRestartRate: 0.002, intentTtlMs: 400, faults,
  });
  const rng = new SeededRng(seed * 733 + 5);
  const violations: string[] = [];
  const stats = { writes: 0, retries: 0, failed: 0, reads: 0, checked: 0, created: 0 };
  let [stop, quiet, nextId] = [false, false, 1_000];
  const guard = async (name: string, run: () => Promise<void>) => {
    try {
      await run();
    } catch (e) {
      violations.push(`${name}: unexpected ${(e as Error).name}: ${(e as Error).message}`);
    }
  };
  const check = async (e: SqlEngine, who: string) => {
    const sql = "SELECT (SELECT count(*) FROM cnt), (SELECT sum(n) FROM cnt), (SELECT sum(total) FROM cnt), (SELECT count(*) FROM u), (SELECT coalesce(sum(v), 0) FROM u)";
    const [kept, n, total, count, sum] = (await retry(c, rng, () => e.run(sql))).rows[0]!;
    stats.reads++;
    if (int(kept) === 0n) return;
    stats.checked++;
    if (int(n) !== int(count) || int(total) !== int(sum)) violations.push(`triggerComplete: ${who} read ${json([n, total])} for ${json([count, sum])}`);
  };
  const inTx = async (e: SqlEngine, statements: readonly string[]) => {
    try {
      await e.run("BEGIN");
      for (const sql of statements) await e.run(sql);
      await e.run("COMMIT");
    } catch (err) {
      if (e.inTransaction()) await e.run("ROLLBACK");
      throw err;
    }
  };
  try {
    await c.run((async () => {
      const admin = worker(c);
      await retry(c, rng, () => admin.run("CREATE TABLE IF NOT EXISTS u (id INTEGER PRIMARY KEY, v INTEGER NOT NULL, tag TEXT UNIQUE)"));
      await retry(c, rng, () => admin.run("CREATE TABLE IF NOT EXISTS cnt (k INTEGER PRIMARY KEY, n INTEGER, total INTEGER)"));
      await retry(c, rng, () => admin.run(`INSERT INTO u VALUES ${Array.from({ length: 12 }, (_, i) => `(${i + 1}, ${i}, 't${i + 1}')`).join(", ")}`));
      const writer = (n: number) => guard("writer" + n, async () => {
        const e = worker(c);
        while (!stop) {
          const [id, other, v] = [rng.int(1, 30), rng.int(1, 30), rng.int(0, 100)];
          const fresh = nextId++;
          const statements = rng.pick([
            [`INSERT INTO u VALUES (${fresh}, ${v}, 't${fresh}')`],
            [`INSERT OR IGNORE INTO u VALUES (${id}, ${v}, 't${id}'), (${other}, ${v}, 't${other}')`],
            [`INSERT INTO u VALUES (${id}, ${v}, 'x${id}') ON CONFLICT (id) DO UPDATE SET v = u.v + excluded.v`],
            [`UPDATE u SET v = v + ${v} WHERE id IN (${id}, ${other})`],
            [`UPDATE u SET id = ${fresh} WHERE id = ${id}`],
            [`DELETE FROM u WHERE id = ${id}`],
            [`DELETE FROM u WHERE id = ${id}`, `INSERT INTO u VALUES (${fresh}, ${v}, NULL)`],
          ]);
          await retry(c, rng, () => (statements.length > 1 ? inTx(e, statements) : e.run(statements[0]!).then(() => {})), () => stats.retries++).catch((err: unknown) => {
            // 行を動かした後の tag の重複は、正しい失敗。TRIGGER の書いたものも、文と一緒に消える。
            if (!(err instanceof ConstraintError)) throw err;
            stats.failed++;
          });
          stats.writes++;
          await sleep(c.rt, rng.int(0, 10));
          while (quiet && !stop) await sleep(c.rt, 5);
        }
      });
      const reader = (n: number) => guard("reader" + n, async () => {
        const e = worker(c);
        while (!stop) {
          await check(e, "reader" + n);
          await sleep(c.rt, rng.int(0, 15));
        }
      });
      const designer = () => guard("designer", async () => {
        for (let round = 0; round < 3; round++) {
          await sleep(c.rt, rng.int(20, 60));
          for (const statements of [
            [...(rng.bool(0.5) ? TRIGGERS : [...TRIGGERS].reverse()), RECOUNT],
            ["DROP TRIGGER ti", "DROP TRIGGER td", "DROP TRIGGER tu", "DELETE FROM cnt"],
          ]) {
            let failures = 0;
            // 書込の途切れない表では、読んだ区間が必ず変わる。何度か負けたら、書き手に次の書込だけを控えさせる。
            await retry(c, rng, () => ((quiet = failures++ > 2), inTx(worker(c), statements))).finally(() => (quiet = false));
            stats.created++;
            await sleep(c.rt, rng.int(60, 160));
          }
        }
        await retry(c, rng, () => ((quiet = true), inTx(worker(c), [...TRIGGERS, RECOUNT])));
      }).finally(() => (stop = true));
      await Promise.all([writer(0), writer(1), writer(2), reader(0), reader(1), designer()]);
      await guard("final", () => check(worker(c), "final"));
    })());
    await c.rt.drain();
    return { violations, stats, trace: [...c.trace] };
  } finally {
    c.close();
  }
}

describe("書込を止めずに TRIGGER を作り、落とす", () => {
  it.each(SEEDS)("seed %i: TRIGGER の後に確定した書込は、必ず TRIGGER の行を伴う", async (seed) => {
    const { violations, stats } = await chaos(seed);
    if (process.env.STATS === "1") console.log(seed, JSON.stringify(stats));
    expect(violations.slice(0, 5)).toEqual([]);
    expect(stats.writes).toBeGreaterThan(30);
    expect(stats.checked).toBeGreaterThan(5);
  }, 60_000);

  it("陰性対照: 1 つ前の版の書込を受け付ければ、同じ検査器が違反を出す", async () => {
    let caught = 0;
    for (let seed = 7; seed <= 18 && !caught; seed++) if ((await chaos(seed, { ddlKeepsOldVersion: true })).violations.some((v) => v.startsWith("triggerComplete"))) caught++;
    expect(caught).toBeGreaterThan(0);
  }, 120_000);

  it("同じ seed は RPC の順序まで同じになる", async () => {
    expect((await chaos(3)).trace).toEqual((await chaos(3)).trace);
  }, 60_000);
});

describe("TRIGGER の費用は、本体の文を手で書いた取引と同じ", () => {
  const list = (n: number, f: (i: number) => string) => Array.from({ length: n }, (_, i) => f(i)).join(", ");
  const COUNT = "UPDATE o SET n = (SELECT count(*) FROM i WHERE i.o = o.id)";
  /** 3 つの文を順に動かし、読んだ行と RPC の数を返す。`n` は 1 文の行数。 */
  async function measure(triggers: boolean, n: number) {
    const probe = new StorageProbe();
    const c = new SimCluster<V2CoprocessorPlan>({ seed: 5, regionSpans: spansFromCuts(["d", "g", "u"].map((p) => Uint8Array.of(p.charCodeAt(0)))), coprocessorRunner: runV2Coprocessor, storageProbe: probe });
    const e = new SqlEngine(c.client);
    const out: { rows: number; rpcs: number }[] = [];
    try {
      await c.run((async () => {
        for (const sql of [
          "CREATE TABLE o (id INTEGER PRIMARY KEY, n INTEGER DEFAULT 0)", "CREATE TABLE i (id INTEGER PRIMARY KEY, o INTEGER, v INTEGER)", "CREATE INDEX io ON i (o)", "CREATE TABLE log (id INTEGER PRIMARY KEY, what TEXT)",
          `INSERT INTO o (id) VALUES ${list(300, (k) => `(${k})`)}`, `INSERT INTO i VALUES ${list(900, (k) => `(${k}, ${k % 300}, ${k})`)}`,
        ]) await e.run(sql);
        if (triggers)
          for (const sql of [
            "CREATE TRIGGER a AFTER INSERT ON i BEGIN UPDATE o SET n = (SELECT count(*) FROM i WHERE i.o = new.o) WHERE id = new.o; END",
            "CREATE TRIGGER b AFTER DELETE ON i BEGIN UPDATE o SET n = n - 1 WHERE id = old.o; END",
            "CREATE TRIGGER c AFTER UPDATE OF v ON i BEGIN INSERT INTO log (what) VALUES ('upd ' || new.id); END",
          ]) await e.run(sql);
        await e.run("SELECT 1 FROM i LIMIT 1");
        const [ids, os] = [list(n, (k) => String(10_000 + k)), list(n, String)];
        const steps = [
          [`INSERT INTO i VALUES ${list(n, (k) => `(${10_000 + k}, ${k}, 1)`)}`, `${COUNT} WHERE id IN (${os})`],
          [`UPDATE i SET v = 2 WHERE id IN (${ids})`, `INSERT INTO log (what) VALUES ${list(n, (k) => `('upd ${10_000 + k}')`)}`],
          [`DELETE FROM i WHERE id IN (${ids})`, `UPDATE o SET n = n - 1 WHERE id IN (${os})`],
        ];
        for (const [write, byHand] of steps) {
          probe.reset();
          c.resetRpcStats();
          for (const sql of triggers ? [write!] : ["BEGIN", write!, byHand!, "COMMIT"]) await e.run(sql);
          out.push({ rows: probe.accesses.reduce((m, a) => m + a.rows.length, 0), rpcs: [...c.regionRpcCounts.values()].reduce((a, b) => a + b, 0) });
        }
        const [[sum]] = (await e.run("SELECT sum(n) FROM o WHERE id < 5")).rows as [[never]];
        expect(int(sum)).toBe(BigInt(3 * Math.min(n, 5)));
        expect(int((await e.run("SELECT count(*) FROM log")).rows[0]![0]!)).toBe(BigInt(n));
      })());
    } finally {
      c.close();
    }
    if (process.env.STATS === "1") console.log(triggers ? "trigger" : "by hand", n, JSON.stringify(out));
    return out;
  }

  it("1 行の文: 読む行も RPC も同じ", async () => {
    const [fired, byHand] = [await measure(true, 1), await measure(false, 1)];
    for (const [i, m] of fired.entries()) {
      expect(m.rows, `文 ${i}`).toBeLessThanOrEqual(byHand[i]!.rows);
      expect(m.rpcs, `文 ${i}`).toBeLessThanOrEqual(byHand[i]!.rpcs);
    }
  });

  it("100 行の文: 読む行は同じ。往復は行の数に比例する", async () => {
    const [fired, byHand] = [await measure(true, 100), await measure(false, 100)];
    for (const [i, m] of fired.entries()) {
      expect(m.rows, `文 ${i}`).toBeLessThanOrEqual(byHand[i]!.rows);
      expect(m.rpcs, `文 ${i}`).toBeLessThanOrEqual(byHand[i]!.rpcs + 3 * 100);
    }
  });
});
