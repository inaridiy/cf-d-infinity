// Q4 の一意索引のオンライン作成 (specs/q4_f1_online_ddl.qnt の q4_unique_index) の再生。
//
// 一意でない索引と違い、1 つの u/ キーを複数の行が取り合う。モデルが確かめた 5 つの条件を 1 つずつ、破れる順序を作って調べる。
//   1. backfill は、行を読んだ後に u/ のキーが変わっていないことを検証し、変わっていれば読み直し、変わらず別の行のものなら取り消す
//   2. backfill は、u/ のキーの予約を全て待ち、新しい確定時刻で書く
//   3. エントリを書く版の DML は、新しいキーに別の行のエントリがあれば制約違反で断る
//   4. 公開前の DML は、旧キーのエントリが別の行のものなら消さない
//   5. 旧キーにエントリがなければ、墓標を残す
// 続いて、途切れない DML・Split・再起動・通信の障害の中で作り、重複がなければ公開、あれば制約違反で跡を残さず取り消す。
//
// seed は UNIQUE_SEEDS=1,2,... で差し替えられる。`STATS=1` で計測値を表示する。

import { describe, expect, it } from "vitest";
import { encodeDataSlotPrefix } from "../src/codec/key";
import type { SchemaState } from "../src/contracts/phase1";
import { ConflictError, ConstraintError } from "../src/errors";
import { SqlEngine } from "../src/exec/engine";
import { encodeHlc } from "../src/hlc";
import { encodeRow } from "../src/codec/row";
import type { UniqueBackfillBatch } from "../src/region/region-kernel";
import { sleep } from "../src/runtime";
import { MvccStore } from "../src/storage/mvcc-store";
import { sqlInt, sqlText } from "../src/value";
import { indexDiff, strayEntries } from "./sim/ddl-oracles";
import { cluster, inTxn, int, retry, retryable, worker, wrapped, type Cluster } from "./sim/ddl-workload";
import type { Faults } from "./sim/sim-cluster";
import { SqliteBackend } from "./sim/sqlite-backend";
import { SeededRng } from "./sim/virtual-runtime";

const CREATE = "CREATE UNIQUE INDEX tu ON t (u)";
const SEEDS = process.env.UNIQUE_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4, 5, 6, 7, 8];

async function seed(c: Cluster, values: readonly (number | null)[]) {
  const e = worker(c);
  await e.run("CREATE TABLE t (id INTEGER PRIMARY KEY, u INTEGER, b TEXT)");
  await e.run(`INSERT INTO t VALUES ${values.map((u, i) => `(${i + 1}, ${u ?? "NULL"}, 'r')`).join(", ")}`);
  return e;
}
/**
 * 作成を進める実行者。hooks の公開後の段の名前のものは、その段が公開された直後に、install は、行を読んだ後の最初の書込が
 * u/ の Region に届く直前に、1 度だけ走る。
 */
function builder(c: Cluster, hooks: Partial<Record<SchemaState | "install", (batch?: UniqueBackfillBatch) => Promise<unknown>>>) {
  const fired = new Set<string>();
  const fire = async (at: SchemaState | "install", batch?: UniqueBackfillBatch) => {
    if (fired.has(at)) return;
    fired.add(at);
    await hooks[at]?.(batch);
  };
  return new SqlEngine(wrapped(c, async (method, args, send) => {
    if (method === "applyUniqueBackfillBatch") await fire("install", args[1] as UniqueBackfillBatch);
    const result = await send();
    if (method === "advanceOnlineDdl") await fire(c.meta.onlineDdl(args[0] as string)!.state);
    return result;
  }));
}
const outcome = (run: Promise<unknown>) => run.then(() => "ok", (e: Error) => e.name);
const indexNames = (c: Cluster) => c.meta.getCatalog().tablesByFoldedName.get("t")!.indexes.map((i) => [i.name, i.state]);
/** 公開中の索引が行と 1 対 1 に対応すること。 */
function assertBuilt(c: Cluster) {
  expect(indexNames(c)).toEqual([["tu", "public"]]);
  expect(indexDiff(c, "t", "tu")).toMatchObject({ missing: 0, orphans: 0 });
  expect(strayEntries(c)).toBe(0);
  expect(c.meta.activeOnlineDdl()).toBeNull();
}
/** 取り消した索引が、カタログにもキーにも跡を残さないこと。 */
function assertGone(c: Cluster) {
  expect(indexNames(c)).toEqual([]);
  expect(strayEntries(c)).toBe(0);
  expect(c.meta.activeOnlineDdl()).toBeNull();
}
async function duplicates(c: Cluster) {
  const { rows } = await new SqlEngine(c.newWorker(), { disableOptimizations: true }).run("SELECT u, count(*) FROM t WHERE u IS NOT NULL GROUP BY u HAVING count(*) > 1 ORDER BY u");
  return rows.map((r) => Number(int(r[0])));
}

// ---------------------------------------------------------------------------
// 条件 1〜5
// ---------------------------------------------------------------------------

describe("Q4 一意索引の故障スイッチ", () => {
  // 1 行目: 作り始める前からの重複。2 行目: 読んだ後に別の行が同じ値で加わる。3 行目: 加わってから消え、もう 1 度加わる。
  for (const [name, start, between] of [
    ["作り始める前から 2 行が重なっている", [10, 10, 30], []],
    ["読んだ後に別の行が同じ値で加わる", [10, 20, 30], ["INSERT INTO t VALUES (9, 10, 'late')"]],
    ["読んだ後に別の行が加わり、消えて、もう 1 度加わる", [10, 20, 30], ["INSERT INTO t VALUES (9, 10, 'x')", "DELETE FROM t WHERE id = 9", "INSERT INTO t VALUES (8, 10, 'y')"]],
  ] as const)
    for (const enabled of [false, true])
      it(`uniqueBackfillMissesDup=${enabled}: ${name}`, async () => {
        const { c, watch } = cluster({ regions: 2, faults: { uniqueBackfillMissesDup: enabled } });
        try {
          const result = await c.run((async () => {
            const e = await seed(c, start);
            const ddl = builder(c, { install: async () => { for (const sql of between) await e.run(sql); } });
            const result = await outcome(ddl.run(CREATE));
            const exists = indexNames(c).length > 0;
            return { result, uniqueEnforced: !(exists && (await duplicates(c)).length > 0) };
          })());
          expect(watch.violations).toEqual([]);
          if (enabled) return expect(result).toEqual({ result: "ok", uniqueEnforced: false });
          expect(result).toEqual({ result: "ConstraintError", uniqueEnforced: true });
          assertGone(c);
          expect(await c.run(duplicates(c))).toEqual([10]);
        } finally {
          c.close();
        }
      });
});

describe("一意索引の作成と DML の交差", () => {
  it("制約違反の文面は SQLite と同じで、行は 1 つも失われず、値を直せば作り直せる", async () => {
    const { c, watch } = cluster({ regions: 2 });
    try {
      await c.run((async () => {
        const e = await seed(c, [1, 2, 2, null, null]);
        await expect(e.run(CREATE)).rejects.toThrow(new ConstraintError("UNIQUE constraint failed: t.u"));
        await expect(e.run("CREATE UNIQUE INDEX two ON t (u, b)")).rejects.toThrow("UNIQUE constraint failed: t.u, t.b");
        assertGone(c);
        expect((await e.run("SELECT count(*) FROM t")).rows).toEqual([[sqlInt(5n)]]);
        await e.run("UPDATE t SET u = 3 WHERE id = 3");
        await e.run(CREATE);
        assertBuilt(c);
        // NULL は何行あっても重ならない。
        await e.run("INSERT INTO t VALUES (6, NULL, 'n')");
        await expect(e.run("INSERT INTO t VALUES (7, 2, 'dup')")).rejects.toThrow("UNIQUE constraint failed: t.u");
        expect((await e.run("SELECT id FROM t WHERE u = 3")).rows).toEqual([[sqlInt(3n)]]);
        assertBuilt(c);
      })());
      expect(watch.violations).toEqual([]);
    } finally {
      c.close();
    }
  });

  it("条件 1: 読んだ後に値の持ち主が別の行へ移っても、重複と取り違えず、読み直して公開する", async () => {
    const { c, watch } = cluster({ regions: 2 });
    try {
      await c.run((async () => {
        const e = await seed(c, [10, 20, 30]);
        await builder(c, {
          install: async () => {
            // 行 1 と 2 の値を入れ替える。どの時点の表にも重複はない。
            await e.run("UPDATE t SET u = 11 WHERE id = 1");
            await e.run("UPDATE t SET u = 10 WHERE id = 2");
            await e.run("UPDATE t SET u = 20 WHERE id = 1");
            await e.run("DELETE FROM t WHERE id = 3");
          },
        }).run(CREATE);
        assertBuilt(c);
        expect((await e.run("SELECT id FROM t WHERE u = 10")).rows).toEqual([[sqlInt(2n)]]);
        for (const u of [10, 20]) await expect(e.run(`INSERT INTO t VALUES (9, ${u}, 'dup')`)).rejects.toThrow(ConstraintError);
        await e.run("INSERT INTO t VALUES (9, 30, 'free')");
      })());
      expect(watch.violations).toEqual([]);
    } finally {
      c.close();
    }
  });

  it("条件 2: 「キーが空いている」と読んだ DML は、その後に backfill が書いたキーへ確定できない", async () => {
    const { c } = cluster({ regions: 2 });
    try {
      await c.run((async () => {
        const e = await seed(c, [10, 20, 30]);
        const late = worker(c);
        const results: string[] = [];
        await builder(c, {
          // 行 1 のエントリはまだない。この INSERT は重複に気付けない。
          install: async () => {
            await late.run("BEGIN");
            await late.run("INSERT INTO t VALUES (9, 10, 'late')");
          },
          public: async () => void results.push(await outcome(late.run("COMMIT"))),
        }).run(CREATE);
        expect(results).toEqual(["ConflictError"]);
        await expect(late.run("INSERT INTO t VALUES (9, 10, 'late')")).rejects.toThrow(ConstraintError);
        assertBuilt(c);
        expect(await duplicates(c)).toEqual([]);
        await e.run("DELETE FROM t WHERE id = 1");
      })());
    } finally {
      c.close();
    }
  });

  it("条件 2: backfill は、u/ のキーを読んだだけの未決定の予約も待つ", () => {
    const c = cluster({ regions: 1 }).c;
    try {
      const r = c.region("r0");
      const at = { routeEpoch: 1, schemaEpoch: 1 };
      const key = Uint8Array.of(0x75, 1);
      const value = encodeRow([sqlInt(10n), sqlInt(1n)]);
      const readTs = r.issue();
      const expiresAtMs = c.rt.now() + 1_000;
      const prep = r.prepare2pc({ ...at, txId: "w", readTs, expiresAtMs, readSpans: [{ startKey: key, endKey: Uint8Array.of(0x75, 2) }], writeOps: [] });
      expect(prep.ok).toBe(true);
      const batch = { ...at, readTs, entries: [{ key, value }], keyColumns: 1 };
      expect(r.applyUniqueBackfillBatch(batch)).toEqual({
        ok: false,
        status: "blocked_by_intent",
        blockingTxIds: ["w"],
        blockingRegionId: "r0",
        blockingExpiresAtMs: { w: expiresAtMs },
      });
      r.finalize2pc({ txId: "w", decision: "abort" });
      expect(r.applyUniqueBackfillBatch(batch)).toMatchObject({ ok: true, value: { stale: [], duplicate: null } });
      const { seq } = r.store;
      // 再送は何も書かない。同じキーの別の行は、読んだ時刻より後に書かれたエントリなので読み直しになり、新しい時刻では重複になる。
      expect(r.applyUniqueBackfillBatch(batch)).toMatchObject({ ok: true, value: { stale: [], duplicate: null } });
      const other = { ...batch, entries: [{ key, value: encodeRow([sqlInt(10n), sqlInt(2n)]) }] };
      expect(r.applyUniqueBackfillBatch(other)).toMatchObject({ ok: true, value: { stale: [0], duplicate: null } });
      expect(r.applyUniqueBackfillBatch({ ...other, readTs: r.issue() })).toMatchObject({ ok: true, value: { stale: [], duplicate: 0 } });
      expect(r.store.seq).toBe(seq);
    } finally {
      c.close();
    }
  });

  it("条件 4: まだ索引に入っていない重複行を消しても、同じ値の別の行のエントリは残る", async () => {
    for (const remove of ["DELETE FROM t WHERE id = 1", "UPDATE t SET u = 99 WHERE id = 1", "UPDATE t SET id = 50, u = 99 WHERE id = 1", "INSERT OR REPLACE INTO t VALUES (1, 99, 'r')"]) {
      const { c, watch } = cluster({ regions: 2 });
      try {
        await c.run((async () => {
          const e = await seed(c, [10, 20, 30]);
          await builder(c, {
            install: async () => {
              // 行 9 は重複に気付かずに入り、値 10 のエントリを持つ。行 1 にはエントリがない。
              await e.run("INSERT INTO t VALUES (9, 10, 'late')");
              // 値の変わらない更新は、作成の間も断られず、行 9 のエントリを奪わない。
              await e.run("UPDATE t SET b = 'touched' WHERE id = 1");
              await e.run(remove);
            },
          }).run(CREATE);
          assertBuilt(c);
          expect((await e.run("SELECT id FROM t WHERE u = 10")).rows).toEqual([[sqlInt(9n)]]);
          await expect(e.run("INSERT INTO t VALUES (70, 10, 'dup')")).rejects.toThrow(ConstraintError);
        })());
        expect(watch.violations).toEqual([]);
      } finally {
        c.close();
      }
    }
  });

  it("条件 3: 索引に入った値は、公開前でも、取り消した後の write_only でも、別の行から取れない", async () => {
    const { c } = cluster({ regions: 2 });
    try {
      await c.run((async () => {
        const e = await seed(c, [10, 10, 30]);
        const seen: Partial<Record<SchemaState, string>> = {};
        const insertTwice = (state: SchemaState, at: number) => async () => {
          await e.run(`INSERT INTO t VALUES (${at}, ${at}, 'a')`);
          seen[state] = await outcome(e.run(`INSERT INTO t VALUES (${at + 1}, ${at}, 'b')`));
          await e.run(`DELETE FROM t WHERE id IN (${at}, ${at + 1})`);
        };
        await expect(builder(c, {
          delete_only: insertTwice("delete_only", 100),
          write_only: insertTwice("write_only", 200),
          reorg: insertTwice("reorg", 300),
        }).run(CREATE)).rejects.toThrow(ConstraintError);
        expect(seen).toEqual({ delete_only: "ok", write_only: "ConstraintError", reorg: "ConstraintError" });
        assertGone(c);
      })());
    } finally {
      c.close();
    }
  });

  it("墓標が回収されて、読んだ後に変わったかどうか分からなければ、読み直させる", () => {
    const t = (n: number) => encodeHlc(n, 0);
    const key = Uint8Array.of(0x75, 1);
    const value = encodeRow([sqlInt(10n), sqlInt(1n)]);
    const db = new SqliteBackend();
    const s = new MvccStore(db, { genMaxBatches: 1 });
    try {
      s.applyCommitBatch(t(1), [{ kind: "put", key: Uint8Array.of(2), value }]);
      // 行 1 を読んだ (t = 5) 後に、行 1 が消えて墓標だけが残り、それも回収される。
      s.applyCommitBatch(t(7), [{ kind: "delete", key }]);
      expect(s.planUniqueBackfill(t(5), [{ key, value }], 1)).toMatchObject({ puts: [], stale: [0], duplicate: null });
      s.applyCommitBatch(t(8), [{ kind: "put", key: Uint8Array.of(2), value }]);
      s.markWalFlushed(s.seq);
      while (s.gcOldestGeneration(t(50), null));
      expect(s.gcTombstones()).toBe(1);
      expect(s.planUniqueBackfill(t(5), [{ key, value }], 1)).toMatchObject({ puts: [], stale: [0], duplicate: null });
      expect(s.planUniqueBackfill(t(9), [{ key, value }], 1).puts).toHaveLength(1);
    } finally {
      db.close();
    }
  });

  it("表の Region の時計が u/ の Region より大きく遅れていても、読み直しは 1 回で済む", async () => {
    // r0 と r1 が表 t の行、最後の Region が g/ と u/ を持つ。u/ の時計だけが 20 秒進んでいる。
    const { c } = cluster({ regions: 2, indexCuts: [], skewMs: [0, 0, 20_000, 20_000] });
    try {
      await c.run((async () => {
        const e = await seed(c, [10, 20, 30]);
        // 表を作る DDL が揃えた時計を、u/ の Region だけが追い越すまで待つ。
        await sleep(c.rt, 25_000);
        let batches = 0;
        const start = c.rt.now();
        await new SqlEngine(wrapped(c, async (method, _args, send) => {
          if (method === "applyUniqueBackfillBatch" && ++batches === 1) {
            await e.run("INSERT INTO t VALUES (9, 10, 'x')");
            await e.run("DELETE FROM t WHERE id = 9");
          }
          return send();
        })).run(CREATE);
        expect(batches).toBeLessThanOrEqual(4);
        expect(c.rt.now() - start).toBeLessThan(1_000);
        assertBuilt(c);
      })());
    } finally {
      c.close();
    }
  });

  it("エントリが WAL の 1 バッチを超える量でも、数ページずつ書いて公開する (非オンラインの 2.2 MB の崖がない)", async () => {
    const { c, watch } = cluster({ regions: 1 });
    try {
      await c.run((async () => {
        const e = worker(c);
        await e.run("CREATE TABLE t (id INTEGER PRIMARY KEY, u TEXT)");
        const value = (i: number) => sqlText(String(i).padStart(1_000, "u"));
        for (let at = 0; at < 3_000; at += 300) {
          const ids = Array.from({ length: 300 }, (_, i) => at + i);
          await e.run(`INSERT INTO t VALUES ${ids.map(() => "(?, ?)").join(", ")}`, ids.flatMap((i) => [sqlInt(BigInt(i)), value(i)]));
        }
        const before = c.region("r0").store.seq;
        await e.run(CREATE);
        const batches = c.region("r0").store.readUnflushedWal(before, 10_000).map((w) => w.batch.length);
        expect(batches.reduce((a, b) => a + b, 0)).toBeGreaterThan(2.2e6);
        expect(Math.max(...batches)).toBeLessThanOrEqual(1.1 * 2 ** 20);
        assertBuilt(c);
        expect((await e.run("SELECT id FROM t WHERE u = ?", [value(1_234)])).rows).toEqual([[sqlInt(1_234n)]]);
        // 最後のページに 1 組だけ重複があっても見つける。
        await e.run("DROP INDEX tu");
        await e.run("INSERT INTO t VALUES (9999, ?)", [value(7)]);
        await expect(e.run(CREATE)).rejects.toThrow(ConstraintError);
        assertGone(c);
      })());
      expect(watch.violations).toEqual([]);
    } finally {
      c.close();
    }
  }, 60_000);
});

// ---------------------------------------------------------------------------
// 協調側の消失
// ---------------------------------------------------------------------------

describe("協調側の消失", () => {
  it.each([["crash", false], ["reply", false], ["zombie", false], ["crash", true], ["zombie", true]] as const)(
    "全ての手順の境目で %s しても、別の Worker が終わらせる (重複あり=%s)",
    async (mode, duplicated) => {
      let steps = 0;
      for (let n = 1; ; n++) {
        const { c, watch } = cluster({ regions: 2, seed: n });
        let calls = 0;
        let reached = false;
        let vanish!: () => void;
        const vanished = new Promise<void>((done) => (vanish = done));
        try {
          await c.run((async () => {
            const e = await seed(c, duplicated ? [1, 2, 3, 2, 5] : [1, 2, 3, 4, 5]);
            calls = 0;
            const ddl = new SqlEngine(wrapped(c, async (_method, _args, send) => {
              if (++calls !== n) return send();
              reached = true;
              if (mode === "zombie") await c.newWorker().recoverOnlineDdl();
              if (mode === "reply") await send().catch(() => {});
              if (mode === "zombie") return send();
              vanish();
              return new Promise(() => {});
            }));
            const running = outcome(ddl.run(CREATE));
            const result = await Promise.race([running, vanished.then(() => sleep(c.rt, 10)).then(() => "gone")]);
            const expected = duplicated ? "ConstraintError" : "ok";
            expect(["gone", expected]).toContain(result);
            await e.run("UPDATE t SET b = 'w' WHERE id = 2");
            await c.newWorker().recoverOnlineDdl();
            // 始まる前に消えていれば、やり直せば同じ結果になる。
            if (!indexNames(c).length) expect(await outcome(worker(c).run(CREATE))).toBe(expected);
          })());
          expect(watch.violations).toEqual([]);
          if (duplicated) assertGone(c);
          else assertBuilt(c);
        } catch (e) {
          throw new Error(`${mode} at step ${n}: ${(e as Error).message}`, { cause: e });
        } finally {
          c.close();
        }
        if (!reached) break;
        steps = n;
      }
      expect(steps).toBeGreaterThan(20);
    },
    120_000,
  );
});

// ---------------------------------------------------------------------------
// 途切れない DML・Split・再起動の中の作成
// ---------------------------------------------------------------------------

const ROWS = 400;
/** 書き手が触る行の数。少ない行に集めると、backfill が読んでから書くまでの間に、同じ値が何度も持ち主を変える。 */
const HOT = 40;
/**
 * - clean: 書き手は、どの時点の表にも重複を作らない。値は行の間で入れ替わり続ける。作成は必ず公開まで進む。
 * - present: 同じ負荷に、書き手の触らない重複した 2 行が最初からある。作成は必ず制約違反で取り消される。
 * - racing: 書き手は狭い範囲の値を勝手に選ぶ。どちらに終わってもよいが、公開されたなら重複はない。
 */
type Mode = "clean" | "present" | "racing";
async function chaos(seedNo: number, mode: Mode, faults?: Faults) {
  const { c, watch } = cluster({
    seed: seedNo, regions: 1, skewMs: [120], childSkewMs: [-80, 40, -120, 95], maxDelayMs: 4, duplicateRate: 0.08, dropRate: 0.08,
    resendDelayMs: 30, restartRate: 0.01, metaRestartRate: 0.02, genMaxBatches: 4, maxBatchRows: 16, intentTtlMs: 300,
    split: { catchUpLag: 2, drainGraceMs: 30 }, faults,
  });
  const rng = new SeededRng(seedNo * 7717 + 11);
  const violations: string[] = [];
  const stats = { commits: 0, refused: 0, retries: 0, commitsIn: {} as Partial<Record<SchemaState, number>>, batches: 0, stale: 0, splits: 0, result: "" };
  try {
    await c.run((async () => {
      const base = mode === "racing" ? Array.from({ length: ROWS }, (_, i) => 1_000 + i) : Array.from({ length: ROWS }, (_, i) => i + 1);
      const admin = await seed(c, base);
      if (mode === "present") await admin.run("INSERT INTO t VALUES (9001, 777777, 'p'), (9002, 777777, 'p')");
      let stop = false;
      let next = 10_000;
      // 行 p と q の値を入れ替える。どの時点でも 1 つの値は 1 行だけが持つ。
      const swap = (p: number, q: number) => async (e: SqlEngine) => {
        const read = async (id: number) => (await e.run(`SELECT u FROM t WHERE id = ${id}`)).rows[0]?.[0];
        const [pu, qu] = [await read(p), await read(q)];
        if (!pu || !qu || p === q) return;
        await e.run(`UPDATE t SET u = NULL WHERE id = ${p}`);
        await e.run(`UPDATE t SET u = ? WHERE id = ${q}`, [pu]);
        await e.run(`UPDATE t SET u = ? WHERE id = ${p}`, [qu]);
      };
      const one = (sql: string) => async (e: SqlEngine) => void (await e.run(sql));
      const statement = (): { label: string; run: (e: SqlEngine) => Promise<void>; txn?: boolean } => {
        const [label, run] = pick();
        return { label, run, txn: label === "swap" };
      };
      const pick = (): [string, (e: SqlEngine) => Promise<void>] => {
        const [p, q] = [rng.int(1, HOT + 1), rng.int(1, HOT + 1)];
        if (mode === "racing") {
          const u = rng.bool(0.9) ? rng.int(1, 400) : 1_000 + rng.int(0, ROWS);
          const sql = rng.pick([
            `UPDATE t SET u = ${u} WHERE id = ${p}`, `DELETE FROM t WHERE id = ${p}`, `INSERT OR IGNORE INTO t VALUES (${p}, ${u}, 'n')`,
            `UPDATE t SET b = 'b${u}' WHERE id = ${p}`, `INSERT INTO t VALUES (${p}, ${u}, 'u') ON CONFLICT (id) DO UPDATE SET u = excluded.u`,
          ]);
          return [sql, one(sql)];
        }
        const fresh = next++;
        switch (rng.int(0, 6)) {
          case 0: case 1: return ["swap", swap(p, q)];
          case 2: return ["delete", one(`DELETE FROM t WHERE id = ${p}`)];
          case 3: return ["upsert", one(`INSERT INTO t VALUES (${p}, ${fresh}, 'u') ON CONFLICT (id) DO UPDATE SET u = excluded.u`)];
          case 4: return ["touch", one(`UPDATE t SET b = 'b${fresh}' WHERE id = ${p}`)];
          default: return ["insert", one(`INSERT INTO t VALUES (${fresh}, ${fresh}, 'n')`)];
        }
      };
      const writer = async () => {
        const e = worker(c);
        while (!stop) {
          const { label, run, txn } = statement();
          try {
            await retry(c, rng, () => (txn ? inTxn(e, () => run(e)) : run(e)), () => stats.retries++);
            stats.commits++;
            const state = c.meta.activeOnlineDdl()?.state ?? "public";
            stats.commitsIn[state] = (stats.commitsIn[state] ?? 0) + 1;
          } catch (err) {
            if (!(err instanceof ConstraintError)) violations.push(`writer: ${(err as Error).name}: ${(err as Error).message}`);
            else if (mode !== "racing") violations.push(`writer refused without a duplicate: ${label}`);
            else stats.refused++;
          }
          await sleep(c.rt, rng.int(0, 5));
        }
      };
      const splitter = async () => {
        for (const at of [0x8000, 0x4000, 0xc000]) {
          await sleep(c.rt, rng.int(10, 80));
          const key = encodeDataSlotPrefix(1, at);
          const parent = c.meta.routes().findLast((r) => Buffer.compare(r.span.startKey, key) < 0)!;
          await c.splitter().splitRegion(parent.regionId, key).then(() => stats.splits++, async (e: unknown) => {
            if (!retryable(e)) throw e;
            await c.splitter().recover();
          });
        }
      };
      await Promise.all([
        writer(), writer(), writer(), splitter(),
        (async () => {
          await sleep(c.rt, 20);
          // 行を読んでから書くまでの間を延ばす。
          const ddl = new SqlEngine(wrapped(c, async (method, args, send) => {
            if (method !== "applyUniqueBackfillBatch") return send();
            await sleep(c.rt, rng.int(0, 40));
            stats.batches++;
            const res = (await send()) as { ok: boolean; value?: { stale: number[] } };
            stats.stale += res.value?.stale.length ?? 0;
            return res;
          }));
          stats.result = await retry(c, rng, async () => {
            try {
              await ddl.run("CREATE UNIQUE INDEX IF NOT EXISTS tu ON t (u)");
              return "public";
            } catch (e) {
              if (e instanceof ConstraintError) return "duplicate";
              throw e;
            }
          });
          // 公開した後の DML も、一意性を守り続ける。
          await sleep(c.rt, 60);
        })().finally(() => (stop = true)),
      ]);
      await c.splitter().recover();
      const dup = await duplicates(c);
      if (stats.result === "public") {
        if (dup.length) violations.push(`uniqueEnforced: duplicated values ${dup}`);
        const { missing, orphans } = indexDiff(c, "t", "tu");
        if (missing || orphans) violations.push(`publicIndexExact: missing=${missing} orphans=${orphans}`);
      } else if (indexNames(c).length) violations.push(`cancelled index is still in the catalog: ${JSON.stringify(indexNames(c))}`);
      if (mode === "clean" && stats.result !== "public") violations.push("cancelled without a duplicate");
      if (mode === "present" && (stats.result !== "duplicate" || dup.join() !== "777777")) violations.push(`missed the duplicate: ${stats.result} ${dup}`);
      if (strayEntries(c)) violations.push(`stray entries: ${strayEntries(c)}`);
    })());
    violations.push(...watch.violations.map((v) => "f1 window: " + v));
    return { violations, stats, trace: c.trace };
  } finally {
    c.close();
  }
}

describe("DML・Split・再起動・通信の障害の中の CREATE UNIQUE INDEX", () => {
  it.each(SEEDS.flatMap((s) => (["clean", "present", "racing"] as const).map((m) => [s, m] as const)))("seed %i (%s)", async (n, mode) => {
    const { violations, stats } = await chaos(n, mode);
    if (process.env.STATS === "1") console.log(n, mode, JSON.stringify(stats));
    expect(violations).toEqual([]);
    expect(stats.commits).toBeGreaterThan(0);
    expect(stats.splits).toBeGreaterThan(0);
  }, 60_000);

  it("陰性対照: uniqueBackfillMissesDup を入れると、同じ検査器が見落とした重複を捕まえる", async () => {
    for (const mode of ["present", "racing"] as const) {
      let caught = 0;
      for (let n = 1; n <= 8 && !caught; n++)
        if ((await chaos(n, mode, { uniqueBackfillMissesDup: true })).violations.some((v) => /^uniqueEnforced|^missed the duplicate|^publicIndexExact/.test(v))) caught++;
      expect(caught, mode).toBeGreaterThan(0);
    }
  }, 60_000);

  it("同じ seed は RPC の順序まで同じになる", async () => {
    expect((await chaos(3, "racing")).trace).toEqual((await chaos(3, "racing")).trace);
  }, 60_000);
});

it("作成中に競合した文は、利用者のやり直しで必ず通る (ConflictError は制約違反と区別される)", async () => {
  const { c } = cluster({ regions: 2 });
  try {
    await c.run((async () => {
      const e = await seed(c, [10, 20, 30]);
      const errors: unknown[] = [];
      await builder(c, {
        install: async () => {
          const w = worker(c);
          await w.run("BEGIN");
          await w.run("UPDATE t SET u = 40 WHERE id = 1");
          await e.run("UPDATE t SET u = 50 WHERE id = 1");
          await w.run("COMMIT").catch((err: unknown) => errors.push(err));
        },
      }).run(CREATE);
      expect(errors).toHaveLength(1);
      expect(errors[0]).toBeInstanceOf(ConflictError);
      assertBuilt(c);
      expect((await e.run("SELECT u FROM t WHERE id = 1")).rows).toEqual([[sqlInt(50n)]]);
    })());
  } finally {
    c.close();
  }
});
