// Q4 (F1 式 4 段階のオンライン索引 DDL) の再生。
//
// - 故障スイッチごとに同じ手順を 2 回流し、切れば全不変条件が成り立ち、入れれば破れることを観測値で確かめる。
// - 書込を 1 度も止めずに索引を作り、外す。F1 の窓は RPC が 1 つ処理されるたびに調べる (F1Watch)。
// - 協調側が手順のどの境目で消えても、二重に動いても、別の Worker が最後まで終わらせる。
//
// 2PC × 連続 Split × GC × 再起動と重ねる混沌試験は online-ddl-chaos.test.ts にある。

import { describe, expect, it } from "vitest";
import { compareBytes, encodeDataRowKey, encodeDataSlotPrefix, hashSlotOf } from "../src/codec/key";
import type { SchemaState } from "../src/contracts/phase1";
import { ConflictError, ConstraintError, ResourceLimitError, StaleSchemaError } from "../src/errors";
import { SqlEngine } from "../src/exec/engine";
import { compareHlc, encodeHlc, hlcMax, type HlcBytes } from "../src/hlc";
import { header } from "../src/meta/ddl-kv";
import type { MetaRpc } from "../src/meta/meta-kernel";
import type { BackfillBatch, RegionRpc } from "../src/region/region-kernel";
import { sleep } from "../src/runtime";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { MvccStore } from "../src/storage/mvcc-store";
import { DistributedTxnClient } from "../src/txn/txn-client";
import { sqlInt, sqlText } from "../src/value";
import { indexDiff, publicIndexExact, snapshotIndexDiffs, strayEntries, type F1Watch } from "./sim/ddl-oracles";
import {
  cluster, CREATE, INDEX_PLAN, int, json, KINDS, LEASE_MS, pk, retry, seedRows, worker, Workload, wrapped,
  type Cluster, type Kind,
} from "./sim/ddl-workload";
import { SimCluster, type Faults } from "./sim/sim-cluster";
import { SqliteBackend } from "./sim/sqlite-backend";
import { SeededRng } from "./sim/virtual-runtime";

/** 索引の状態 state が公開された直後に hooks[state] を、時刻 S が決まった直後に hooks.snapshot を走らせる DDL の実行者。 */
function staged(c: Cluster, hooks: Partial<Record<SchemaState | "snapshot", () => Promise<unknown>>>) {
  const fired = new Set<string>();
  const fire = async (at: SchemaState | "snapshot") => {
    if (fired.has(at)) return;
    fired.add(at);
    await hooks[at]?.();
  };
  return new SqlEngine(
    wrapped(c, async (method, args, send) => {
      const result = await send();
      if (method === "advanceOnlineDdl") await fire(c.meta.onlineDdl(args[0] as string)!.state);
      if (method === "recordOnlineDdl" && (args[2] as { snapshotTs?: HlcBytes }).snapshotTs) await fire("snapshot");
      return result;
    }),
  );
}
/** 最も遅れた Region の時計が、今の最も進んだ Region の時計を追い越すまで待つ。S の直後の確定は S 以前の時刻にもなり得る。 */
const passClocks = (c: Cluster) => sleep(c.rt, 100);

// ---------------------------------------------------------------------------
// 故障スイッチ
// ---------------------------------------------------------------------------

describe("Q4 の故障スイッチ", () => {
  function replay(fault: keyof Faults, check: (c: Cluster, watch: F1Watch, kind: Kind) => Promise<Record<string, boolean>>, kinds: readonly Kind[] = KINDS) {
    for (const kind of kinds)
      for (const enabled of [false, true])
        it(`${fault}=${enabled} (${kind}): ${enabled ? "違反を検出する" : "不変条件を守る"}`, async () => {
          const { c, watch } = cluster({ faults: { [fault]: enabled } });
          try {
            const invariants = await c.run(check(c, watch, kind));
            expect(Object.keys(invariants).length).toBeGreaterThan(0);
            for (const [name, holds] of Object.entries(invariants)) expect(holds, name).toBe(!enabled);
            expect(watch.checks).toBeGreaterThan(50);
          } finally {
            c.close();
          }
        });
  }

  // write_only の Worker が入れた行を、1 つ前の版の Worker が消す。1 つ前が absent なら、索引に墓標が残らない。
  replay("skipDeleteOnly", async (c, _, kind) => {
    await seedRows(worker(c), 8);
    const fresh = worker(c);
    const ddl = staged(c, {
      write_only: async () => {
        const before = c.meta.epochWindow().minSchemaEpoch;
        await fresh.run(`INSERT INTO t VALUES (${101 % 8}, 101, 1010, 'x')`);
        // 1 つ前の版で開いた取引。借用が切れていても、開いた取引の版は変わらない。
        await deleteAt(c, before, 101);
      },
    });
    await ddl.run(CREATE[kind]);
    return { publicIndexExact: publicIndexExact(c, "t", "ia") };
  });

  // 索引がまだない版で書いた 2PC が、片方の Region に予約を置いたまま止まる。もう片方の予約が S より後になれば、
  // 確定は S より後になり、backfill にも索引にも現れない。
  replay("twoStepEpochDrift", async (c, watch, kind) => {
    await seedRows(worker(c), 8);
    const base = c.meta.epochWindow().schemaEpoch;
    const [near, far] = [101, 102, 103, 104, 105, 106, 107, 108].reduce<number[]>(
      (ids, id) => (ids.some((x) => regionOf(c, x) === regionOf(c, id)) || ids.length === 2 ? ids : [...ids, id]),
      [],
    );
    let prepares = 0;
    let first!: () => void;
    const placed = new Promise<void>((done) => (first = done));
    const writer = new SqlEngine(
      wrapped(c, async (method, _args, send) => {
        if (method !== "prepare2pc") return send();
        if (++prepares === 1) return send().finally(first);
        // 締め切りが働けば、この予約が決着するまで次の版は公開されず、S も決まらない。
        for (let i = 0; i < 50 && !c.meta.activeOnlineDdl()?.snapshotTs; i++) await sleep(c.rt, 5);
        await passClocks(c);
        return send();
      }),
    );
    await writer.run("SELECT 1 FROM t");
    const write = (async () => {
      await writer.run("BEGIN");
      await writer.run(`INSERT INTO t VALUES (${near! % 8}, ${near}, 1, 'w'), (${far! % 8}, ${far}, 2, 'w')`);
      await writer.run("COMMIT");
    })().catch((e: unknown) => {
      if (!(e instanceof StaleSchemaError || e instanceof ConflictError)) throw e;
    });
    await placed;
    expect(c.meta.epochWindow().schemaEpoch).toBe(base);
    await worker(c).run(CREATE[kind]);
    await write;
    return { publicIndexExact: publicIndexExact(c, "t", "ia"), f1WindowSafe: watch.safe };
  });

  // S で読んだ行が、適用の前に消え、あるいは索引列を変える。どちらも S より後の墓標だけが記録になる。
  replay("backfillClobbersDelete", async (c, _, kind) => {
    const w = worker(c);
    await seedRows(w, 8);
    const ddl = staged(c, {
      snapshot: async () => {
        await passClocks(c);
        await w.run(`DELETE FROM t WHERE ${pk(7)}`);
        await w.run(`UPDATE t SET a = 61 WHERE ${pk(6)}`);
      },
    });
    await ddl.run(CREATE[kind]);
    return { publicIndexExact: publicIndexExact(c, "t", "ia"), noOrphans: indexDiff(c, "t", "ia").orphans === 0 };
  });

  // 非オンラインの DROP と CREATE は旧版の書込を全て締め切るので、tableId を使い回しても新しい行は混ざらない。
  // それでも、表の ID で引く状態 (版の履歴と採番) は前の表から新しい表へ漏れる。
  replay("reuseTableId", async (c) => {
    const [a, b] = [worker(c), worker(c)];
    await a.run("CREATE TABLE u (id INTEGER PRIMARY KEY, v TEXT)");
    await a.run("INSERT INTO u (v) VALUES ('old1'), ('old2'), ('old3')");
    await b.run("BEGIN");
    await b.run("INSERT INTO u (v) VALUES ('late')");
    await a.run("DROP TABLE u");
    const dropped = c.meta.routes().map((r) => c.region(r.regionId).current()).sort(compareHlc).at(-1)!;
    await a.run("CREATE TABLE u (id INTEGER PRIMARY KEY, v TEXT)");
    await expect(b.run("COMMIT")).rejects.toThrow(StaleSchemaError);
    const { tableId } = c.meta.getCatalog().tablesByFoldedName.get("u")!;
    const inherited = c.meta.routes().flatMap((r) => {
      const { latest, undo } = c.region(r.regionId).store.exportPage(null, Infinity);
      return [...latest, ...undo].filter((v) => header(v.key)?.tableId === tableId && compareHlc(v.commitTs, dropped) <= 0);
    });
    await a.run("INSERT INTO u (v) VALUES ('new')");
    const rows = (await b.run("SELECT v FROM u")).rows;
    expect(rows).toEqual([[sqlText("new")]]);
    return {
      noCrossTableCorruption: inherited.length === 0,
      freshRowids: int((await b.run("SELECT id FROM u")).rows[0]![0]) === 1n,
    };
  }, ["global"]);

  // 子が水和した時点の版の窓で動き出すと、親が締め切ったはずの版を受け付け直す (Q7: q7_red_split_loses_f1_window)。
  replay("splitLosesF1Window", async (c, watch, kind) => {
    await seedRows(worker(c), 8);
    let split: Promise<unknown> | undefined;
    let resume!: () => void;
    const hydrated = new Promise<void>((done) => (resume = done));
    const services = c.splitServices();
    const call = services.rpc as (...a: unknown[]) => Promise<unknown>;
    // 水和を終え、Drain に入る直前で待つ。
    const held = {
      ...services,
      rpc: (async (...args: unknown[]) => {
        if (args[1] === "beginDrain") await hydrated;
        return call(...args);
      }) as unknown as RegionRpc,
    };
    const ddl = staged(c, {
      delete_only: async () => {
        const { regionId } = c.meta.routes().find((r) => r.regionId === "r1")!;
        split = c.splitter(held).splitRegion(regionId, encodeDataSlotPrefix(1, 24));
        await sleep(c.rt, 5);
      },
      reorg: async () => {
        resume();
        await split;
      },
    });
    await ddl.run(CREATE[kind]).catch((e: unknown) => {
      if (!(e instanceof StaleSchemaError)) throw e;
    });
    expect(c.meta.routes().length).toBe(5);
    return { f1WindowSafe: watch.safe };
  });

  // absent を待たず delete_only で掃除すると、まだ残っている write_only の書込が掃除の後に索引エントリを書き足す (Q4: q4_red_sweep_before_absent)。
  replay("sweepBeforeAbsent", async (c, _, kind) => {
    await seedRows(worker(c), 8);
    await worker(c).run(CREATE[kind]);
    let writeOnlyCatalog: ReturnType<typeof c.meta.getCatalog> | undefined;
    let inserted = false;
    const ddl = new SqlEngine(
      wrapped(c, async (method, args, send) => {
        // delete_only から absent へ進むため借用待ちに入る直前 (= 故障時は delete_only の掃除が終わった直後、
        // 正常時は absent の掃除前、かつ Region の fence 前で write_only の版がまだ通る時点) に INSERT を確定させる。
        if (!inserted && method === "catalogLeaseWaitMs") {
          const job = c.meta.activeOnlineDdl();
          if (job?.direction === "remove" && job.state === "delete_only" && writeOnlyCatalog) {
            inserted = true;
            const snap = writeOnlyCatalog;
            const meta = { ...c.metaRpc, getCatalog: async () => snap } as MetaRpc;
            const staleWriter = new DistributedTxnClient({ runtime: c.rt, rpc: c.rpc, meta, tx: c.txRpc });
            await new SqlEngine(staleWriter).run(`INSERT INTO t VALUES (${101 % 8}, 101, 1010, 'late')`);
          }
        }
        const result = await send();
        if (method === "advanceOnlineDdl") {
          const job = c.meta.onlineDdl(args[0] as string);
          if (job?.direction === "remove" && job.state === "write_only") writeOnlyCatalog = c.meta.getCatalog();
        }
        return result;
      }),
    );
    await ddl.run("DROP INDEX ia");
    expect(inserted).toBe(true);
    return { absentIndexEmpty: strayEntries(c) === 0 };
  });
});

/** epoch の版のカタログで作った DELETE を、その版を名乗って確定する。 */
async function deleteAt(c: Cluster, epoch: number, id: number) {
  const rt = c.rt;
  const meta = { ...c.metaRpc, getCatalog: async () => catalogAt(c, epoch) } as MetaRpc;
  const client = new DistributedTxnClient({ runtime: rt, rpc: c.rpc, meta, tx: c.txRpc });
  await new SqlEngine(client).run(`DELETE FROM t WHERE ${pk(id)}`);
}
/** 1 つ前の段のカタログ。索引 ia の状態だけが違う。 */
function catalogAt(c: Cluster, epoch: number) {
  const now = c.meta.getCatalog();
  expect(now.schemaEpoch).toBe(epoch + 1);
  const previous: SchemaState = c.faults?.skipDeleteOnly ? "absent" : "delete_only";
  const tables = [...now.tablesById.values()].map((t) => ({
    ...t,
    indexes: t.indexes.map((i) => (i.name === "ia" ? { ...i, state: previous } : i)).filter((i) => i.state !== "absent"),
  }));
  return {
    schemaEpoch: epoch,
    tablesById: new Map(tables.map((t) => [t.tableId, t])),
    tablesByFoldedName: new Map(tables.map((t) => [t.name, t])),
  };
}
function regionOf(c: Cluster, id: number) {
  const g = sqlInt(BigInt(id % 8));
  const { tableId } = c.meta.getCatalog().tablesByFoldedName.get("t")!;
  const key = encodeDataRowKey(tableId, hashSlotOf(g), [g, sqlInt(BigInt(id))]);
  return c.meta.routes().find((r) => compareBytes(r.span.startKey, key) <= 0 && compareBytes(key, r.span.endKey) < 0)!.regionId;
}

// ---------------------------------------------------------------------------
// 書込を止めない索引の作成と削除
// ---------------------------------------------------------------------------

/** 静止した全体について、公開中の索引が行と 1 対 1 に対応し、外した索引のエントリが 1 件も残らないこと。 */
function assertExact(c: Cluster, indexes: readonly string[]) {
  for (const name of indexes) expect({ name, ...indexDiff(c, "t", name) }).toMatchObject({ name, missing: 0, orphans: 0 });
  expect(strayEntries(c)).toBe(0);
  expect(c.meta.activeOnlineDdl()).toBeNull();
  for (const r of c.meta.routes()) {
    expect(c.region(r.regionId).hasIntents()).toBe(false);
    expect(c.region(r.regionId).store.backfillPin).toBeNull();
  }
}

/** 4 書き手の DML が続く間に、索引を作り、読み、外し、もう 1 度作る。 */
async function online(kind: Kind, seed: number, faults?: Faults, catalogLeaseMs = LEASE_MS) {
  const { c, watch } = cluster({
    seed,
    skewMs: [0, 60, -45, 110],
    maxDelayMs: 4,
    duplicateRate: 0.1,
    dropRate: 0.1,
    restartRate: 0.01,
    metaRestartRate: 0.02,
    maxBatchRows: 16,
    catalogLeaseMs,
    faults,
  });
  try {
    const rng = new SeededRng(seed);
    const admin = worker(c);
    await c.run(seedRows(admin, 60));
    const w = new Workload(c, rng);
    const violations: string[] = [];
    let stop = false;
    let indexed = 0;
    const checkSnapshot = async () => {
      const diffs = await retry(c, rng, async () => snapshotIndexDiffs(await c.newWorker().begin({ readOnly: true }), "t"));
      for (const d of diffs) if (d.missing || d.orphans) violations.push("index snapshot: " + json(d));
    };
    await c.run(Promise.all([
      ...Array.from({ length: 4 }, () => w.writer(() => stop)),
      (async () => {
        const ddl = worker(c);
        await sleep(c.rt, 30);
        await ddl.run(CREATE[kind]);
        await checkSnapshot();
        const auditor = worker(c);
        for (let i = 0; i < 6; i++) indexed += await w.audit(auditor);
        await ddl.run("DROP INDEX ia");
        if (strayEntries(c)) violations.push("index entries remain after DROP INDEX");
        await ddl.run(CREATE[kind]);
        await checkSnapshot();
      })().finally(() => (stop = true)),
    ]));
    const final = indexDiff(c, "t", "ia");
    if (final.missing || final.orphans) violations.push("index: " + json(final));
    violations.push(...w.violations, ...watch.violations.map((v) => "f1 window: " + v));
    if (!faults) assertExact(c, ["ia"]);
    const probe = kind === "global" ? "SELECT g, id FROM t WHERE a = 30" : "SELECT g, a FROM t WHERE g = 1 ORDER BY a";
    const plan = json((await c.run(admin.run(`EXPLAIN QUERY PLAN ${probe}`))).rows);
    const { commits, commitsIn, retries, maxGapMs } = w;
    return { violations, commits, commitsIn, retries, maxGapMs, indexed, entries: final.entries, plan, checks: watch.checks };
  } finally {
    c.close();
  }
}

describe("書込を止めない CREATE INDEX と DROP INDEX", () => {
  for (const kind of KINDS)
    it(`${kind}: 4 書き手の DML が続く間に作って外し、全段階で書込が確定し、索引が行と 1 対 1 に揃う`, async () => {
      const r = await online(kind, kind === "global" ? 21 : 22);
      expect(r.violations).toEqual([]);
      expect(r.checks).toBeGreaterThan(1_000);
      // どの段階でも書込が確定し続けている。最長の間隔も、RPC の往復数回分に収まる。
      for (const state of ["absent", "delete_only", "write_only", "reorg", "public"] as const)
        expect(r.commitsIn[state] ?? 0, state).toBeGreaterThan(0);
      expect(r.maxGapMs).toBeLessThan(100);
      expect(r.indexed).toBeGreaterThan(0);
      expect(r.entries).toBeGreaterThan(20);
      expect(r.plan).toMatch(INDEX_PLAN);
      if (process.env.STATS) console.log(kind, JSON.stringify({ ...r, plan: undefined, violations: undefined }));
    });

  // 同じ検査器が、書込を止めない負荷の中で欠陥を実際に捕まえること。段階を飛ばす欠陥は、新しい版の Worker が書いた行を
  // 1 つ前の版の Worker が続けて消したときにだけ現れるので、版の重なる時間 (借用の期限) を延ばす。
  it.each(["skipDeleteOnly", "twoStepEpochDrift", "backfillClobbersDelete"] as const)("陰性対照: %s では索引か窓の検査が失敗する", async (fault) => {
    let caught = 0;
    for (let seed = 1; seed <= 12 && !caught; seed++)
      for (const kind of KINDS) if ((await online(kind, seed, { [fault]: true }, 150)).violations.some((v) => /^index|^f1 window/.test(v))) caught++;
    expect(caught).toBeGreaterThan(0);
  }, 60_000);

  it.each([false, true])("公開の待ちは、1 つ前の版を借りた Worker の期限までで終わり、MetaDO の再起動でも忘れない (期限前の返却=%s)", async (expire) => {
    const { c, watch } = cluster({ catalogLeaseMs: 1_000 });
    try {
      await c.run(seedRows(worker(c), 8));
      // 表を作った Worker の借用は返し、待つ相手を idle だけにする。
      await c.run(c.workers.at(-1)!.catalog.expire());
      const idle = worker(c);
      const lease = c.workers.at(-1)!.catalog;
      const elapsed = await c.run((async () => {
        const start = c.rt.now();
        const ddl = staged(c, {
          delete_only: async () => void (await idle.run("SELECT 1 FROM t")),
          write_only: async () => {
            c.restartMeta();
            if (expire) await lease.expire();
          },
        });
        await ddl.run(CREATE.global);
        return c.rt.now() - start;
      })());
      // idle は delete_only の版を 1 秒借りている。write_only の次 (reorg) の公開は、その期限か返却を待つ。
      if (expire) expect(elapsed).toBeLessThan(100);
      else expect(elapsed).toBeGreaterThanOrEqual(990);
      expect(elapsed).toBeLessThan(2_500);
      // 返した後も、次の文は借り直して動く。
      expect((await c.run(idle.run("SELECT count(*) FROM t"))).rows).toEqual([[sqlInt(8n)]]);
      expect(watch.violations).toEqual([]);
      assertExact(c, ["ia"]);
    } finally {
      c.close();
    }
  });

  it("MetaDO は、協調側が待たずに公開を求めても、2 つ前の版の借用か未完了の走査があれば断る", async () => {
    const { c } = cluster({ catalogLeaseMs: 1_000 });
    try {
      await c.run((async () => {
        await seedRows(worker(c), 8);
        const idle = worker(c);
        await idle.run("SELECT 1 FROM t");
        const op = { kind: "create_index", name: "ia", tableName: "t", ifNotExists: false, kind_: "global", columns: [{ columnName: "a", dir: "ASC", collation: "BINARY" }] } as const;
        const started = c.meta.startOnlineDdl("job", op);
        expect(started.status).toBe("active");
        const advance = () => {
          const { epoch } = c.meta.onlineDdl("job")!;
          c.meta.advanceOnlineDdl("job", epoch, hlcMax);
          return c.meta.onlineDdl("job")!.state;
        };
        expect(advance()).toBe("delete_only");
        // idle は開始時の版 (absent) を借りたまま。次の公開は、その 2 つ後の版になる。
        expect(advance).toThrow(/older catalog leases/);
        await sleep(c.rt, 1_001);
        expect(advance()).toBe("write_only");
        // 古い epoch からの公開の再送は、何も変えない。
        c.meta.advanceOnlineDdl("job", c.meta.onlineDdl("job")!.epoch - 1, hlcMax);
        expect(advance()).toBe("reorg");
        expect(advance).toThrow(/scan is not finished/);
      })());
    } finally {
      c.close();
    }
  });

  it("CREATE INDEX と DROP INDEX は、どの種類の索引でもオンラインで進み、他の DDL は残った窓を閉じる", async () => {
    const { c, watch } = cluster();
    try {
      await c.run((async () => {
        const e = worker(c);
        await seedRows(e, 8);
        const base = c.meta.epochWindow().schemaEpoch;
        await e.run("CREATE UNIQUE INDEX ua ON t (a)");
        expect(c.meta.epochWindow()).toEqual({ schemaEpoch: base + 4, minSchemaEpoch: base + 3 });
        await e.run("DROP INDEX ua");
        expect(c.meta.epochWindow()).toEqual({ schemaEpoch: base + 7, minSchemaEpoch: base + 6 });
        await e.run(CREATE.global);
        expect(c.meta.epochWindow()).toEqual({ schemaEpoch: base + 11, minSchemaEpoch: base + 10 });
        // 非オンライン DDL は残った窓を閉じる。
        await e.run("ALTER TABLE t ADD COLUMN c INTEGER DEFAULT 7");
        expect(c.meta.epochWindow()).toEqual({ schemaEpoch: base + 12, minSchemaEpoch: base + 12 });
        for (const r of c.meta.routes())
          expect(c.region(r.regionId).schemaWindow()).toEqual({ schemaEpoch: base + 12, minSchemaEpoch: base + 12, backfill: null });
      })());
      expect(watch.violations).toEqual([]);
      assertExact(c, ["ia"]);
    } finally {
      c.close();
    }
  });

  it("一意索引を外す間も書込は続き、外し終わるまで公開中の版では重複を許さず、エントリを残さない", async () => {
    const { c, watch } = cluster({ seed: 8, maxDelayMs: 3, duplicateRate: 0.1, dropRate: 0.1 });
    const rng = new SeededRng(8);
    try {
      await c.run((async () => {
        const e = worker(c);
        await e.run("CREATE TABLE t (id INTEGER PRIMARY KEY, u INTEGER)");
        await e.run(`INSERT INTO t VALUES ${Array.from({ length: 20 }, (_, i) => `(${i + 1}, ${i + 1})`).join(", ")}`);
        await e.run("CREATE UNIQUE INDEX tu ON t (u)");
        let dropping = false, stop = false, commits = 0, duplicates = 0;
        const write = async () => {
          const w = worker(c);
          while (!stop) {
            const [id, u] = [rng.int(1, 30), rng.int(1, 30)];
            const sql = rng.pick([`INSERT OR REPLACE INTO t VALUES (${id}, ${u})`, `UPDATE t SET u = ${u} WHERE id = ${id}`, `DELETE FROM t WHERE id = ${id}`]);
            await retry(c, rng, () => w.run(sql)).then(() => commits++, (err: unknown) => {
              if (!(err instanceof ConstraintError)) throw err;
              duplicates++;
            });
            if (!dropping) {
              const rows = (await retry(c, rng, () => w.run("SELECT count(*) FROM t WHERE u > 0 GROUP BY u HAVING count(*) > 1"))).rows;
              if (!dropping) expect(rows).toEqual([]);
            }
            await sleep(c.rt, rng.int(0, 3));
          }
        };
        await Promise.all([write(), write(), write(), (async () => {
          await sleep(c.rt, 150);
          dropping = true;
          const before = commits;
          await worker(c).run("DROP INDEX tu");
          expect(commits).toBeGreaterThan(before);
          stop = true;
        })()]);
        expect(duplicates).toBeGreaterThan(0);
      })());
      expect(watch.violations).toEqual([]);
      assertExact(c, []);
    } finally {
      c.close();
    }
  });

  it("backfill の固定がある間は、S より新しい墓標も S で読む旧版も回収しない", () => {
    const t = (n: number) => encodeHlc(n, 0);
    const key = Uint8Array.of(1);
    const value = Uint8Array.of(9);
    const run = (pinned: boolean) => {
      const db = new SqliteBackend();
      const s = new MvccStore(db, { genMaxBatches: 1 });
      try {
        s.setBackfillPin({ id: "job", ts: t(pinned ? 5 : 100) });
        // S = 5 の行のエントリを、S の後の DML が backfill より先に消す。
        s.applyCommitBatch(t(7), [{ kind: "delete", key }]);
        s.applyCommitBatch(t(8), [{ kind: "put", key: Uint8Array.of(2), value }]);
        s.applyCommitBatch(t(9), [{ kind: "put", key: Uint8Array.of(2), value }]);
        s.markWalFlushed(s.seq);
        while (s.gcOldestGeneration(t(50), null));
        s.gcTombstones();
        s.setBackfillPin({ id: "job", ts: t(5) });
        const readable = compareHlc(s.lowWater, t(5)) <= 0;
        s.transact(() => s.installBackfillInTransaction(t(5), [{ key, value }], "job"));
        return { readable, resurrected: s.get(key, hlcMax) !== null };
      } finally {
        db.close();
      }
    };
    expect(run(true)).toEqual({ readable: true, resurrected: false });
    // 固定がなければ墓標は消え、消えた行のエントリが書き戻される。
    expect(run(false)).toEqual({ readable: false, resurrected: true });
  });

  // ローカル索引のエントリは表の行と同じ区間に並ぶ。索引の保守が新しい時刻で書けば、表を全て読んで書く取引は、
  // 大きな表の backfill や掃除が続く間ずっと競合で負け続ける。
  it.each(KINDS)("backfill と掃除は、S より後に始まって同じ表を全て読んだ取引を競合させない (%s)", async (kind) => {
    const { c } = cluster({ regions: 2 });
    try {
      await c.run((async () => {
        await seedRows(worker(c), 40);
        const commits: string[] = [];
        const writer = worker(c);
        // 索引の書込が届く直前に全表を読み、届いた直後に確定する。
        const around = (method: string) => wrapped(c, async (m, _args, send) => {
          if (m !== method) return send();
          await writer.run("BEGIN");
          await writer.run("SELECT count(*) FROM t WHERE b = 'none'");
          const result = await send();
          await writer.run("UPDATE t SET b = 'w' WHERE g = 1 AND id = 1");
          commits.push(await writer.run("COMMIT").then(() => "ok", (e: Error) => e.name));
          return result;
        });
        await new SqlEngine(around("applyBackfillBatch")).run(CREATE[kind]);
        const built = commits.length;
        expect(built).toBeGreaterThan(0);
        await new SqlEngine(around("sweepIndexBatch")).run("DROP INDEX ia");
        expect(commits.length).toBeGreaterThan(built);
        expect(commits).toEqual(commits.map(() => "ok"));
      })());
      assertExact(c, []);
    } finally {
      c.close();
    }
  });

  // S は最も進んだ Region の時計で決まる。表 t に触れたことのない遅れた Region から始めた取引の readTs が S より前に
  // なれば、行は見えるのに索引のエントリは見えない。ずれが不確実性窓を超えると、読み直しにも救われない。
  it.each(KINDS)("索引の公開後は、時計の大きく遅れた Region から始めた取引でも索引と行が一致する (%s)", async (kind) => {
    const { c } = cluster({ regions: 2, splitTables: [1, 2], skewMs: [0, 0, 30_000] });
    try {
      await c.run((async () => {
        const e = worker(c);
        await e.run("CREATE TABLE first (id INTEGER PRIMARY KEY)");
        await seedRows(e, 24);
        // CREATE TABLE は全 Region の時計を揃える。その後に、進んだ Region の時計だけが先へ行く。
        await sleep(c.rt, 10_000);
        await e.run(CREATE[kind]);
        const tx = await c.newWorker().begin({ readOnly: true });
        // 表 first の先頭の Region r0 が readTs を決める。r0 は表 t のキーを 1 つも持たない。
        await tx.getPoint(encodeDataSlotPrefix(1, 0));
        expect(await snapshotIndexDiffs(tx, "t")).toEqual([{ name: "ia", entries: 24, missing: 0, orphans: 0 }]);
      })());
    } finally {
      c.close();
    }
  });

  it("確定が行の Region にだけ届いた取引があっても、backfill は索引の Region に残る予約を決着させてから書く", async () => {
    const { c } = cluster({ intentTtlMs: 60_000 });
    try {
      await c.run((async () => {
        await seedRows(worker(c), 8);
        let txId = "";
        // 決定を記録した直後に消える書き手。行の Region にだけ確定が届いている。
        const tx: typeof c.txRpc = {
          ...c.txRpc,
          commitAndFinalize: async (req) => {
            txId = req.txId;
            c.tx.register(req.txId, req.readTs, req.participants, req.expiresAtMs);
            c.tx.decideCommit(req.txId, req.commitTs);
            const index = c.meta.routes().at(-1)!.regionId;
            for (const r of req.participants)
              if (r !== index) c.region(r).finalize2pc({ txId: req.txId, decision: "commit", commitTs: req.commitTs });
            return new Promise(() => {});
          },
        };
        const ddl = staged(c, {
          reorg: async () => {
            const vanishing = new SqlEngine(new DistributedTxnClient({ runtime: c.rt, rpc: c.rpc, meta: c.metaRpc, tx }));
            void vanishing.run(`UPDATE t SET a = 777 WHERE ${pk(2)}`);
            for (let i = 0; i < 50 && !txId; i++) await sleep(c.rt, 1);
            expect(c.region(c.meta.routes().at(-1)!.regionId).hasIntents()).toBe(true);
          },
        });
        await ddl.run(CREATE.global);
        expect(txId).not.toBe("");
        await c.txRpc.driveFinalize(txId);
      })());
      assertExact(c, ["ia"]);
    } finally {
      c.close();
    }
  });

  it("backfill を受けた Region は、以後の確定を必ず S より後にする", () => {
    const c: Cluster = new SimCluster<V2CoprocessorPlan>({ regions: 1 });
    try {
      const r = c.region("r0");
      const epochs = { routeEpoch: 1, schemaEpoch: 1 };
      const key = Uint8Array.of(1);
      r.pinBackfill({ ...epochs, backfillId: "job" });
      const snapshotTs = encodeHlc(c.rt.now() + 5_000, 0);
      r.applyBackfillBatch({ ...epochs, backfillId: "job", snapshotTs, entries: [{ key, value: key }] });
      const res = r.commit1pc({ ...epochs, txId: "w", readSpans: [], writeOps: [{ kind: "delete", key }] });
      expect(res.ok && compareHlc(res.commitTs, snapshotTs)).toBe(1);
      expect(r.store.get(key, hlcMax)).toBeNull();
    } finally {
      c.close();
    }
  });

  it("1 度適用した backfill の再送は何も変えず、public を開いた後に届いた再送は断られる", async () => {
    const { c } = cluster();
    try {
      await c.run((async () => {
        const w = worker(c);
        await seedRows(w, 16);
        const batches: [string, BackfillBatch][] = [];
        const ddl = new SqlEngine(wrapped(c, async (method, args, send) => {
          if (method !== "applyBackfillBatch") return send();
          const [id, batch] = args as [string, BackfillBatch];
          batches.push([id, batch]);
          await send();
          const seq = c.region(id).store.seq;
          const again = await send();
          expect(c.region(id).store.seq).toBe(seq);
          return again;
        }));
        await ddl.run(CREATE.global);
        expect(batches.length).toBeGreaterThan(1);
        await w.run("DELETE FROM t");
        for (const [id, batch] of batches) expect(() => c.region(id).applyBackfillBatch(batch)).toThrow(StaleSchemaError);
        expect(indexDiff(c, "t", "ia")).toEqual({ entries: 0, missing: 0, orphans: 0 });
      })());
    } finally {
      c.close();
    }
  });

  it("書けない大きさのエントリがあれば取りやめ、途中まで書いたエントリを消して元の状態に戻し、次の DDL を妨げない", async () => {
    const { c, watch } = cluster();
    try {
      await c.run((async () => {
        const e = worker(c);
        await seedRows(e, 8);
        await e.run("INSERT INTO t VALUES (7, 900, 1, ?)", [sqlText("x".repeat(1_200_000))]);
        await expect(e.run("CREATE INDEX ib ON t (b)")).rejects.toThrow(ResourceLimitError);
        expect(c.meta.getCatalog().tablesByFoldedName.get("t")!.indexes).toEqual([]);
        assertExact(c, []);
        await e.run("UPDATE t SET a = 2 WHERE id = 900");
        await e.run("DELETE FROM t WHERE id = 900");
        await e.run("CREATE INDEX ib ON t (b)");
        assertExact(c, ["ib"]);
      })());
      expect(watch.violations).toEqual([]);
    } finally {
      c.close();
    }
  });
});

// ---------------------------------------------------------------------------
// 協調側の消失と競争
// ---------------------------------------------------------------------------

describe("協調側の消失と二重実行", () => {
  // 協調側の n 回目の要求で、crash: 届く前に消える / reply: 届いたが応答を見る前に消える /
  // zombie: 別の Worker が最後まで終わらせた後で、何も知らずに続きを送る。
  for (const [name, kind] of [["CREATE INDEX (global)", "global"], ["CREATE INDEX (local)", "local"], ["DROP INDEX", null]] as const)
    it.each(["crash", "reply", "zombie"] as const)(`${name} の協調側が全ての手順の境目で %s しても、別の Worker が終わらせる`, async (mode) => {
      let steps = 0;
      for (let n = 1; ; n++) {
        const { c, watch } = cluster({ regions: 2, seed: n, maxBatchRows: 4 });
        const rng = new SeededRng(n);
        let calls = 0;
        let reached = false;
        let vanish!: () => void;
        const vanished = new Promise<void>((done) => (vanish = done));
        try {
          await c.run((async () => {
            await seedRows(worker(c), 12);
            if (!kind) await worker(c).run(CREATE.global);
            calls = 0;
            const w = new Workload(c, rng);
            let stop = false;
            const writers = [w.writer(() => stop), w.writer(() => stop)];
            const ddl = new SqlEngine(wrapped(c, async (_method, _args, send) => {
              if (++calls !== n) return send();
              reached = true;
              if (mode === "zombie") await c.newWorker().recoverOnlineDdl();
              if (mode === "reply") await send().catch(() => {});
              if (mode === "zombie") return send();
              vanish();
              return new Promise(() => {});
            }));
            const sql = kind ? CREATE[kind] : "DROP INDEX ia";
            const running = ddl.run(sql).then(() => "done");
            // 消えた時点で飛んでいた他の要求が届き終わるまで少し待つ。
            const result = await Promise.race([running, vanished.then(() => sleep(c.rt, 10)).then(() => "gone")]);
            expect(result).toBe(mode === "zombie" || !reached ? "done" : "gone");
            await c.newWorker().recoverOnlineDdl();
            // 始まる前に消えていれば、やり直せば終わる。
            await worker(c).run(kind ? sql.replace("INDEX", "INDEX IF NOT EXISTS") : "DROP INDEX IF EXISTS ia");
            stop = true;
            await Promise.all(writers);
            expect(w.violations).toEqual([]);
          })());
          expect(watch.violations).toEqual([]);
          assertExact(c, kind ? ["ia"] : []);
        } catch (e) {
          throw new Error(`${mode} at step ${n}: ${(e as Error).message}`, { cause: e });
        } finally {
          c.close();
        }
        if (!reached) break;
        steps = n;
      }
      expect(steps).toBeGreaterThan(20);
    }, 120_000);

  it("同時に始まった DDL は 1 つずつ終わり、途中で諦めた文の送り直しは残りを引き継いで成功する", async () => {
    const { c, watch } = cluster({ maxDelayMs: 3, seed: 9 });
    try {
      await c.run((async () => {
        await seedRows(worker(c), 20);
        const rng = new SeededRng(3);
        const statements = [CREATE.global, "CREATE INDEX ib ON t (b)", "ALTER TABLE t ADD COLUMN c INTEGER DEFAULT 7", "CREATE INDEX ga ON t (g, a, b)"];
        await Promise.all(statements.map((sql) => { const e = worker(c); return retry(c, rng, () => e.run(sql)); }));
        // 始めた直後に経路の都合で諦めた文。同じ文をもう 1 度送れば、残ったジョブを終わらせて成功する。
        const broken = new SqlEngine(wrapped(c, async (method, _args, send) => {
          if (method === "openSchemaEpoch") throw new ConflictError("region split in progress");
          return send();
        }));
        await expect(broken.run("DROP INDEX ib")).rejects.toThrow(ConflictError);
        expect(c.meta.activeOnlineDdl()).not.toBeNull();
        await worker(c).run("DROP INDEX ib");
      })());
      expect(watch.violations).toEqual([]);
      expect(c.meta.getCatalog().tablesByFoldedName.get("t")!.indexes.map((i) => [i.name, i.state]).sort()).toEqual([["ga", "public"], ["ia", "public"]]);
      assertExact(c, ["ia", "ga"]);
    } finally {
      c.close();
    }
  });
});
