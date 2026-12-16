// 稼働中のオンライン索引 DDL の混沌試験 (I2・I3・I4・I5 の組合せ)。書込は 1 度も止めない。
//
// 1 Region から始め、次を全て並行させる。
// - 3 セッションの DML (INSERT・UPDATE・DELETE・UPSERT・主キーの移動・2PC) を索引付きの表へ流し続ける
// - 2 セッションの 2PC 送金と、総額の監視
// - CREATE INDEX (global・local) と DROP INDEX。4 回に 1 回は協調側が途中で消え、別の Worker が続きを終える
// - 同じ名前の表の CREATE TABLE と DROP TABLE の繰り返し。3 回に 1 回は掃除の途中で協調側が消える
// - 14 Region までの連続 Split、WAL の R2 フラッシュ・.sst・世代と墓標の GC
// - RPC の遅延・重複・応答喪失、RegionDO・TxDO・MetaDO の再起動
//
// 検査は、RPC 1 つごとの F1 の窓、1 つのスナップショットでの索引と行の 1 対 1 の照合、索引引きと全表走査の一致、
// 静止後の物理キーの照合。違反は例外ではなく violations に集め、故障を入れると同じ検査器が違反を出すことも確かめる。
// seed は DDL_SEEDS=1,2,... で差し替えられる。奇数の seed では .sst を SST_PAGE_BYTES (既定 4,000) の小さなページに分ける。

import { describe, expect, it } from "vitest";
import { compareBytes, encodeDataSlotPrefix, encodeDataTableSpan, KEY_PREFIX_GLOBAL_INDEX } from "../src/codec/key";
import { SqlEngine } from "../src/exec/engine";
import { compareHlc, hlcZero, type HlcBytes } from "../src/hlc";
import { COMMIT_RETRY_BUDGET_MS } from "../src/region/region-kernel";
import { sleep } from "../src/runtime";
import type { DistributedTxnClient } from "../src/txn/txn-client";
import { indexDiff, snapshotIndexDiffs, strayEntries } from "./sim/ddl-oracles";
import { cluster, int, inTxn, json, retry, retryable, seedRows, Workload, wrapped } from "./sim/ddl-workload";
import type { Faults } from "./sim/sim-cluster";
import { SeededRng } from "./sim/virtual-runtime";

const PAGE_BYTES = Number(process.env.SST_PAGE_BYTES ?? 4_000);
const SEEDS = process.env.DDL_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4, 5, 6];
const ACCOUNTS = 24;
const TOTAL = BigInt(ACCOUNTS) * 1000n;
const RETENTION_MS = 400;

async function chaos(seed: number, opts: { faults?: Faults; cycles?: number } = {}) {
  const { c, watch } = cluster({
    seed,
    regions: 1,
    skewMs: [160],
    childSkewMs: [-80, 40, -120, 95, 200, -35, 15, -150],
    maxDelayMs: 4,
    duplicateRate: 0.08,
    dropRate: 0.1,
    resendDelayMs: 40,
    restartRate: 0.01,
    metaRestartRate: 0.01,
    genMaxBatches: 4,
    maxBatchRows: 16,
    intentTtlMs: 300,
    split: { catchUpLag: 2, drainGraceMs: 30, snapshotPageBytes: seed % 2 ? PAGE_BYTES : undefined },
    faults: opts.faults,
  });
  const rng = new SeededRng(seed * 7919 + 5);
  const violations: string[] = [];
  const stats = { transfers: 0, splits: 0, aborted: 0, ddl: 0, ddlCrashed: 0, splitsDuringDdl: 0, audits: 0, rawAudits: 0, indexed: 0, tables: 0, sweepsLeft: 0, dropped: 0, tombstones: 0 };
  const guard = async (name: string, run: () => Promise<void>) => {
    try {
      await run();
    } catch (e) {
      violations.push(`${name}: unexpected ${(e as Error).name}: ${(e as Error).message}`);
    }
  };
  // 開いている取引の時刻を GC から守る。backfill の時刻は Region 自身が守る。
  const open = new Set<{ readonly readTs: HlcBytes }>();
  const session = () => {
    const inner = c.newWorker();
    const client = Object.create(inner) as DistributedTxnClient;
    client.begin = async (...args) => {
      const tx = await inner.begin(...args);
      open.add(tx);
      for (const end of ["commit", "rollback"] as const) {
        const original = tx[end].bind(tx) as () => Promise<never>;
        tx[end] = () => original().finally(() => open.delete(tx));
      }
      return tx;
    };
    return client;
  };
  const engine = () => new SqlEngine(session());
  // 書込の途中の 1 つの時刻で、公開中の索引の全エントリを行と照合する。
  const checkIndexes = async (client: DistributedTxnClient) => {
    const diffs = await retry(c, rng, async () => {
      const tx = await client.begin({ readOnly: true });
      try {
        return await snapshotIndexDiffs(tx, "t");
      } finally {
        await tx.rollback();
      }
    });
    for (const { name, missing, orphans } of diffs)
      if (missing || orphans) violations.push(`index ${name}: snapshot missing=${missing} orphans=${orphans}`);
    return diffs.length;
  };
  let ddlDone = false;
  const w = new Workload(c, rng, ["ia", "la"], engine);

  const transfer = (s: number) =>
    guard("transfer" + s, async () => {
      const e = engine();
      while (!ddlDone) {
        const from = rng.int(1, ACCOUNTS + 1);
        const to = (from % ACCOUNTS) + 1;
        await retry(c, rng, () => inTxn(e, async () => {
          const balance = async (id: number) => int((await e.run(`SELECT balance FROM accounts WHERE id = ${id}`)).rows[0]![0]);
          const [a, b] = [await balance(from), await balance(to)];
          await e.run(`UPDATE accounts SET balance = ${a - 5n} WHERE id = ${from}`);
          await e.run(`UPDATE accounts SET balance = ${b + 5n} WHERE id = ${to}`);
        }));
        stats.transfers++;
        await sleep(c.rt, rng.int(0, 5));
      }
    });
  const auditor = () =>
    guard("auditor", async () => {
      const e = engine();
      const raw = session();
      while (!ddlDone) {
        stats.rawAudits += await checkIndexes(raw);
        const [sum, count] = (await retry(c, rng, () => e.run("SELECT SUM(balance), COUNT(*) FROM accounts"))).rows[0]!.map(int);
        if (sum !== TOTAL || count !== BigInt(ACCOUNTS)) violations.push(`accounts: sum=${sum} count=${count}`);
        stats.indexed += await w.audit(e);
        stats.audits++;
        await sleep(c.rt, rng.int(2, 15));
      }
    });
  const maintenance = () =>
    guard("maintenance", async () => {
      while (!ddlDone) {
        for (const { regionId } of c.meta.routes()) {
          const pins = [...open].map((tx) => tx.readTs).filter((ts) => compareHlc(ts, hlcZero) > 0);
          const done = await c.maintain(regionId, { sst: rng.bool(0.3), retentionMs: RETENTION_MS, pins });
          stats.dropped += done.dropped;
          stats.tombstones += done.tombstones;
        }
        await sleep(c.rt, rng.int(5, 20));
      }
    });
  const splitter = () =>
    guard("splitter", async () => {
      // 最初に表 t と g/ の中を切り、その後は最も行の多い Region を中央のキーで割る。DDL が終わるまで割り続ける。
      const forced = [encodeDataSlotPrefix(2, 0x8000), Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX), encodeDataTableSpan(2).startKey];
      while (!ddlDone && c.meta.routes().length < 14) {
        await sleep(c.rt, rng.int(20, 90));
        const key = forced.shift();
        let cut = key && { parent: c.meta.routes().find((r) => compareBytes(r.span.startKey, key) < 0 && compareBytes(key, r.span.endKey) < 0)?.regionId, key };
        if (!cut?.parent) {
          const sized = c.meta.routes().map(({ regionId }) => ({ regionId, rows: c.region(regionId).store.exportPage(null, Infinity).latest }));
          sized.sort((a, b) => b.rows.length - a.rows.length);
          const pick = sized[rng.int(0, Math.min(2, sized.length))]!;
          if (pick.rows.length < 4) continue;
          cut = { parent: pick.regionId, key: pick.rows[pick.rows.length >> 1]!.key };
        }
        const during = c.meta.activeOnlineDdl() !== null;
        try {
          await c.splitter().splitRegion(cut.parent!, cut.key);
          stats.splits++;
          if (during || c.meta.activeOnlineDdl()) stats.splitsDuringDdl++;
        } catch (e) {
          if (!retryable(e)) throw e;
          stats.aborted++;
          await c.splitter().recover();
        }
      }
    });
  // 4 回に 1 回は協調側が途中の要求で消え、別の Worker が続きを終わらせる。
  const ddl = () =>
    guard("ddl", async () => {
      const cycle = ["CREATE INDEX ia ON t (a)", "CREATE INDEX la ON t (g, a)", "DROP INDEX ia", "DROP INDEX la"];
      for (const sql of [...Array.from({ length: opts.cycles ?? 1 }, () => cycle).flat(), cycle[0]!, cycle[1]!]) {
        await sleep(c.rt, rng.int(5, 40));
        let left = rng.bool(0.25) ? rng.int(2, 60) : Infinity;
        const e = new SqlEngine(wrapped(c, (_m, _a, send) => (--left > 0 ? send() : new Promise(() => {}))));
        const result = await Promise.race([
          retry(c, rng, () => e.run(sql)).then(() => "done"),
          ...(left === Infinity ? [] : [sleep(c.rt, 1_500).then(() => "gone")]),
        ]);
        if (result === "gone") {
          stats.ddlCrashed++;
          await retry(c, rng, () => c.newWorker().recoverOnlineDdl());
          await retry(c, rng, () => engine().run(sql.replace("CREATE INDEX", "CREATE INDEX IF NOT EXISTS").replace("DROP INDEX", "DROP INDEX IF EXISTS")));
        }
        stats.ddl++;
        stats.rawAudits += await checkIndexes(session());
      }
    }).finally(() => (ddlDone = true));
  // 同じ名前の表を作っては落とす。掃除が残ったまま次の表を作っても、古い行が新しい表に現れてはならない。
  const tables = () =>
    guard("tables", async () => {
      for (let n = 1; !ddlDone; n++) {
        const e = engine();
        await retry(c, rng, () => e.run("CREATE TABLE IF NOT EXISTS scratch (k TEXT PRIMARY KEY, n INTEGER)"));
        const keys = Array.from({ length: rng.int(5, 40) }, (_, i) => `('${n}-${i}', ${n})`);
        await retry(c, rng, () => e.run(`INSERT INTO scratch VALUES ${keys.join(", ")}`));
        const rows = (await retry(c, rng, () => e.run("SELECT count(*), min(n), max(n) FROM scratch"))).rows[0]!.map(int);
        if (rows.join() !== [keys.length, n, n].join()) violations.push(`scratch #${n}: ${rows} instead of ${keys.length}`);
        let left = rng.bool(0.33) ? rng.int(1, 4) : Infinity;
        let vanish!: () => void;
        const vanished = new Promise<void>((done) => (vanish = done));
        const dropper = new SqlEngine(wrapped(c, (method, _args, send) => {
          if (method !== "sweepTableBatch" || --left > 0) return send();
          vanish();
          return new Promise(() => {});
        }));
        await Promise.race([retry(c, rng, () => dropper.run("DROP TABLE IF EXISTS scratch")), vanished]);
        if (c.meta.nextTableSweep()) stats.sweepsLeft++;
        stats.tables++;
        await sleep(c.rt, rng.int(5, 40));
      }
    });
  const restarter = () =>
    guard("restarter", async () => {
      while (!ddlDone) {
        await sleep(c.rt, rng.int(150, 400));
        if (!ddlDone) await c.restartTx();
      }
    });

  try {
    const admin = engine();
    await c.run((async () => {
      await admin.run("CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)");
      await admin.run(`INSERT INTO accounts VALUES ${Array.from({ length: ACCOUNTS }, (_, i) => `(${i + 1}, 1000)`).join(", ")}`);
      await seedRows(admin, 60);
    })());
    await c.run(Promise.all([
      w.writer(() => ddlDone), w.writer(() => ddlDone), w.writer(() => ddlDone),
      transfer(0), transfer(1), auditor(), maintenance(), splitter(), ddl(), tables(), restarter(),
    ]));
    await c.run(c.splitter().recover());
    await c.run(c.newWorker().recoverOnlineDdl());
    await c.rt.drain();
    await c.run(c.restartTx());
    if (c.meta.unfinishedSplits().length) violations.push("unfinished splits remain");
    if (c.meta.activeOnlineDdl()) violations.push("an online DDL is still active");
    const published = c.meta.getCatalog().tablesByFoldedName.get("t")!.indexes.filter((i) => i.state === "public").map((i) => i.name);
    if (published.sort().join() !== "ia,la") violations.push(`public indexes: ${published}`);
    for (const name of published) {
      const { missing, orphans } = indexDiff(c, "t", name);
      if (missing || orphans) violations.push(`index ${name}: missing=${missing} orphans=${orphans}`);
    }
    const stray = strayEntries(c);
    if (stray) violations.push(`stray index entries: ${stray}`);
    const final = (await c.run(retry(c, rng, () => admin.run("SELECT SUM(balance), COUNT(*) FROM accounts")))).rows[0]!.map(int);
    if (final[0] !== TOTAL || final[1] !== BigInt(ACCOUNTS)) violations.push(`final accounts: ${final}`);
    const rows = (await c.run(retry(c, rng, () => admin.run("SELECT * FROM t ORDER BY g, id")))).rows;
    // 途中で消える協調側の予約は、既定の期限 30 秒を持つ。
    await c.rt.advanceBy(30_000 + COMMIT_RETRY_BUDGET_MS + 1_000);
    c.tx.gcDecidedTxns(c.rt.now());
    if (c.storedTxRows().records) violations.push("transaction records leaked: " + c.storedTxRows().records);
    violations.push(...w.violations, ...watch.violations.map((v) => "f1 window: " + v));
    return {
      violations, stats: { ...stats, commits: w.commits, retries: w.retries, maxGapMs: w.maxGapMs, regions: c.meta.routes().length },
      commitsIn: w.commitsIn, log: w.log, trace: c.trace, rows: json(rows), checks: watch.checks,
    };
  } finally {
    c.close();
  }
}

describe("2PC × 連続 Split × オンライン CREATE / DROP INDEX × GC × 障害注入", () => {
  it.each(SEEDS)("seed %i: 書込を止めずに、残高・索引・F1 の窓が全て保たれる", async (seed) => {
    const r = await chaos(seed);
    if (process.env.STATS) console.log(seed, JSON.stringify({ ...r.stats, ...r.commitsIn, checks: r.checks }));
    expect(r.violations).toEqual([]);
    expect(r.stats.ddl).toBe(6);
    expect(r.stats.tables).toBeGreaterThan(0);
    expect(r.stats.splits).toBeGreaterThan(0);
    expect(r.stats.transfers).toBeGreaterThan(10);
    expect(r.stats.indexed).toBeGreaterThan(0);
    expect(r.stats.rawAudits).toBeGreaterThan(0);
    for (const state of ["delete_only", "write_only", "reorg", "public"] as const) expect(r.commitsIn[state] ?? 0, state).toBeGreaterThan(0);
  }, 60_000);

  it("同じ seed は RPC の順序・確定の順序・最終状態まで同じになる", async () => {
    const [a, b] = [await chaos(31), await chaos(31)];
    expect(a.trace.length).toBeGreaterThan(1_000);
    expect(a.violations).toEqual([]);
    expect(a.stats.splitsDuringDdl).toBeGreaterThan(0);
    expect(b).toEqual(a);
    expect((await chaos(32)).trace).not.toEqual(a.trace);
  }, 60_000);

  // 検査器が実際に欠陥を捕まえること。例外による停止ではなく、索引の食い違いと窓の違反だけを数える。
  // 段階を飛ばす欠陥は起きる窓が狭いので、上の「書込を止めない」試験の陰性対照で確かめる。
  it.each([
    ["twoStepEpochDrift", /^f1 window/],
    ["backfillClobbersDelete", /^index |^audit/],
  ] as const)("陰性対照: %s では索引か窓の検査が失敗する", async (fault, expected) => {
    let caught = 0;
    for (let seed = 1; seed <= 6 && !caught; seed++) {
      const { violations } = await chaos(seed, { faults: { [fault]: true } });
      if (violations.some((v) => expected.test(v))) caught++;
    }
    expect(caught).toBeGreaterThan(0);
  }, 120_000);
});
