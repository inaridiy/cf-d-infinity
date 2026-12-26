// 自動 Split (Q3b) の混沌試験。小さい閾値で、保守が望み、MetaDO のアラームが分割し続ける。運用者は 1 度も splitRegion を呼ばない。
//
// 1 Region から始め、次を全て並行させる。
// - 4 セッションの DML (INSERT・UPDATE・DELETE・索引を使う範囲の UPDATE・2 つの表にまたがる取引)。行はセッションごとに分かれる
// - 主キーを宣言した rowid の表 h (PRIMARY KEY (grp, k))。主キーの項目は行と同じ slot に置かれる (src/codec/key.ts の
//   placesRowsByRowid)。セッションごとに grp が 1 つなので、項目も行も 1 つの slot に集まり、その slot の途中で割れる。rowid を
//   明示した行と、grp を書き換えた行は、項目と行が別の slot になる。64 KiB を超える値 (TOAST) の行も混ぜる
// - 取引の中の DDL (表の作り直し: CREATE → INSERT SELECT → DROP → RENAME)、CREATE TABLE … AS SELECT、ALTER TABLE
// - 書込の続く表へのオンラインの CREATE INDEX と DROP INDEX
// - WAL の R2 フラッシュ・.sst・世代と墓標の GC (保守。ここで Region が分割を望む)
// - RPC の遅延・重複・応答喪失、RegionDO・TxDO・MetaDO の再起動
// - MetaDO のアラームの実行が、その中の乱数で選んだ呼び出しで消える
//
// 検査 (規則 2): 同じ文を、成功した順に本物の SQLite にも流す。終わった後に、全ての表の全ての行と、索引の一覧が SQLite と一致し、
// 索引のエントリが行と 1 対 1 で (宣言した主キーの項目も。鍵の空間を直接読む)、読み書きを断ったままの Region が無く、どの Region も
// 試行の上限を超えず、分割の境目が slot の途中に無く (1 つの slot に集まる h を除く)、表の走査が Coprocessor に渡ること。
// 行はセッションごとに分かれているので、セッションをまたぐ順序は結果に効かない。
//
// seed は AUTO_SPLIT_SEEDS=1,2,... で差し替えられる。`STATS=1` で、種ごとの分割・譲り・消失・冷却の数を表示する。
// `AUTO_SPLIT_OFF=1` は、同じ負荷を自動 Split なしで流す対照 (利用者に見えたやり直しの数を比べる)。

import { describe, expect, it } from "vitest";
import { SqlEngine } from "../src/exec/engine";
import { sleep } from "../src/runtime";
import { scanRegionStats } from "../src/split/region-probe";
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import { SqliteOracle } from "./oracle/sqlite-oracle";
import { indexDiff, keyPlacement, strayEntries } from "./sim/ddl-oracles";
import { cluster, inTxn, json, retry, worker } from "./sim/ddl-workload";
import { insideSlot } from "./sim/region-cuts";
import { expectRareScenes } from "./sim/rare-scenes";
import type { Faults } from "./sim/sim-cluster";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.AUTO_SPLIT_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4, 5, 6];
/** 閾値 24 KiB。生きた行の下限は 15 KiB で、数十行の Region が割れる。 */
const THRESHOLD = 24 * 1024;
const DELAYS_MS = [40, 150];
const WRITERS = 4;
const OPS = 100;
/** TOAST になる大きさ (列のしきい値 64 KiB を超える)。 */
const BIG = 66_000;
const OFF = !!process.env.AUTO_SPLIT_OFF;

async function chaos(seed: number, faults?: Faults) {
  const { c } = cluster({
    seed,
    regions: 1,
    skewMs: [120],
    childSkewMs: [-80, 40, -120, 95, 200, -35, 15, -150],
    maxDelayMs: 3,
    duplicateRate: 0.05,
    dropRate: 0.06,
    resendDelayMs: 40,
    restartRate: 0.006,
    metaRestartRate: 0.006,
    txRestartRate: 0.003,
    genMaxBatches: 4,
    maxBatchRows: 16,
    intentTtlMs: 400,
    split: { catchUpLag: 2, drainGraceMs: 30, snapshotPageBytes: seed % 2 ? 4_000 : undefined },
    autoSplit: {
      // 対照の回は、閾値 0 (望まない)。アラームと保守は同じように回る。
      thresholdBytes: OFF ? 0 : THRESHOLD,
      alarm: { recoveryDelayMs: 40, intervalMs: 10 },
      timing: { retryDelaysMs: DELAYS_MS, cooldownMs: 1_500, blockedRecheckMs: 25, ddlWaitingTtlMs: 300 },
    },
    faults,
  });
  const rng = new SeededRng(seed * 6007 + 11);
  const oracle = new SqliteOracle();
  const violations: string[] = [];
  const stats = {
    commits: 0, ddl: 0, ctas: 0, rebuilds: 0, indexBuilds: 0,
    // 利用者 (試験の書き手) に見えた、やり直せる誤りの数。自動確定の文はエンジンが自分でやり直すので、ここに出るのは、その予算を
    // 超えたものだけ。要求をまたぐ取引は、利用者がやり直す。
    statementRetries: 0, txnRetries: 0,
    committed: 0, aborted: 0, yielded: 0, lost: 0, blocked: 0, dropped: 0, cooled: 0, maxTries: 0, regions: 1,
    // 表 h: slot の途中の境目の数 (うち、項目の並びの途中)、項目と行が別の Region にある行の数、TOAST の行、rowid を明示した行、
    // grp を書き換えた行。
    hMidSlot: 0, hMidEntries: 0, hApart: 0, hBig: 0, hExplicit: 0, hMoved: 0,
  };
  let stop = false;
  const guard = async (name: string, run: () => Promise<void>) => {
    try {
      await run();
    } catch (e) {
      violations.push(`${name}: unexpected ${(e as Error).name}: ${(e as Error).message}`);
    }
  };
  /** D∞ で成功した文を、同じ順に SQLite にも流す。 */
  const both = async (e: SqlEngine, sql: string, params: readonly SqlValue[] = []) => {
    await retry(c, rng, () => e.run(sql, params), () => stats.statementRetries++);
    oracle.run(sql, params);
  };
  const text = (n: number, bytes: number) => `row ${n} `.padEnd(bytes, String.fromCharCode(97 + (n % 26)));

  try {
    await c.run((async () => {
      const admin = worker(c);
      for (const sql of [
        "CREATE TABLE a (id INTEGER PRIMARY KEY, s INTEGER NOT NULL, n INTEGER NOT NULL, tag TEXT NOT NULL, body TEXT NOT NULL)",
        "CREATE UNIQUE INDEX a_tag ON a (tag)",
        "CREATE INDEX a_sn ON a (s, n)",
        "CREATE TABLE b (s INTEGER, k INTEGER, v INTEGER NOT NULL, note TEXT, PRIMARY KEY (s, k)) WITHOUT ROWID",
        "CREATE INDEX b_v ON b (v)",
        "CREATE TABLE m (id INTEGER PRIMARY KEY, v INTEGER NOT NULL, label TEXT NOT NULL DEFAULT 'old')",
        "CREATE TABLE h (grp TEXT NOT NULL, k INTEGER NOT NULL, n INTEGER NOT NULL, body TEXT, PRIMARY KEY (grp, k))",
      ])
        await both(admin, sql);

      // セッション w は、id が w * 1,000,000 から始まる行だけを書く。
      const writer = (w: number) => guard("writer" + w, async () => {
        const e = worker(c);
        const mine: number[] = [];
        let next = w * 1_000_000;
        // 表 h の自分の行 (k → 今の grp)。grp は g<w> か x<w> で、どちらも自分だけが書く。
        const held = new Map<number, string>();
        let hNext = 0;
        const body = (n: number) => {
          const big = rng.int(0, 12) === 0;
          if (big) stats.hBig++;
          return sqlText(text(n, big ? BIG + rng.int(0, 400) : rng.int(100, 500)));
        };
        const hOne = () => [...held.keys()][rng.int(0, held.size)]!;
        for (let op = 0; op < OPS && !stop; op++) {
          const kind = mine.length < 6 ? 0 : held.size < 4 ? 7 : rng.int(0, 13);
          const one = () => mine[rng.int(0, mine.length)]!;
          if (kind === 7 || kind === 8) {
            const k = ++hNext;
            const grp = `${rng.int(0, 4) === 0 ? "x" : "g"}${w}`;
            if (kind === 8) {
              // rowid を明示する。行の slot は rowid の下位の桁で決まるので、項目とは別の slot になる。値は大きい方から下げていく:
              // 自動採番は明示した最大の値の次から続くので、増やしていくと、後の明示値が自動で付いた値と重なる (SQLite でも同じ)。
              await both(e, "INSERT INTO h (rowid, grp, k, n, body) VALUES (?, ?, ?, ?, ?)", [sqlInt(9_000_000_000_000_000 - (w * 1_000_000 + k) * 1_000), sqlText(grp), sqlInt(k), sqlInt(op), body(k)]);
              stats.hExplicit++;
            } else await both(e, "INSERT INTO h (grp, k, n, body) VALUES (?, ?, ?, ?)", [sqlText(grp), sqlInt(k), sqlInt(op), body(k)]);
            held.set(k, grp);
          } else if (kind === 9) {
            // 鍵の先頭の列を書き換える。項目は新しい slot へ移り、行は元の slot に残る。
            const k = hOne();
            const to = `${held.get(k)![0] === "g" ? "x" : "g"}${w}`;
            await both(e, "UPDATE h SET grp = ? WHERE grp = ? AND k = ?", [sqlText(to), sqlText(held.get(k)!), sqlInt(k)]);
            held.set(k, to);
            stats.hMoved++;
          } else if (kind === 10) {
            const k = hOne();
            await both(e, "UPDATE h SET n = n + 1, body = ? WHERE grp = ? AND k = ?", [body(op), sqlText(held.get(k)!), sqlInt(k)]);
          } else if (kind === 11) {
            // 鍵の先頭の列の接頭辞で読む範囲の更新。自分の行だけに当たる。
            await both(e, "UPDATE h SET n = n + 100 WHERE grp = ? AND n < ?", [sqlText(`g${w}`), sqlInt(rng.int(0, OPS))]);
          } else if (kind === 12) {
            const k = hOne();
            await both(e, "DELETE FROM h WHERE grp = ? AND k = ?", [sqlText(held.get(k)!), sqlInt(k)]);
            held.delete(k);
          } else if (kind <= 1) {
            const id = ++next;
            await both(e, "INSERT INTO a (id, s, n, tag, body) VALUES (?, ?, ?, ?, ?)", [sqlInt(id), sqlInt(w), sqlInt(op), sqlText(`${w}-${id}`), sqlText(text(id, rng.int(200, 700)))]);
            mine.push(id);
          } else if (kind === 2) {
            await both(e, "UPDATE a SET n = n + 1, body = ? WHERE id = ?", [sqlText(text(op, rng.int(200, 700))), sqlInt(one())]);
          } else if (kind === 3) {
            const at = rng.int(0, mine.length);
            await both(e, "DELETE FROM a WHERE id = ?", [sqlInt(mine[at]!)]);
            mine.splice(at, 1);
          } else if (kind === 4) {
            // 索引 a_sn を使う範囲の更新。自分の行だけに当たる。
            await both(e, "UPDATE a SET n = n + 100 WHERE s = ? AND n < ?", [sqlInt(w), sqlInt(rng.int(0, OPS))]);
          } else if (kind === 5) {
            await both(e, "INSERT INTO b (s, k, v, note) VALUES (?, ?, 1, ?) ON CONFLICT (s, k) DO UPDATE SET v = v + 1", [sqlInt(w), sqlInt(rng.int(0, 12)), sqlText(text(op, 60))]);
          } else {
            // 2 つの表にまたがる取引 (複数の Region の 2PC)。
            const id = ++next;
            const params = [sqlInt(id), sqlInt(w), sqlInt(op), sqlText(`${w}-${id}`), sqlText(text(id, 300))];
            const k = sqlInt(rng.int(0, 12));
            await retry(c, rng, () => inTxn(e, async () => {
              await e.run("INSERT INTO a (id, s, n, tag, body) VALUES (?, ?, ?, ?, ?)", params);
              await e.run("INSERT INTO b (s, k, v, note) VALUES (?, ?, 1, 'txn') ON CONFLICT (s, k) DO UPDATE SET v = v + 10", [sqlInt(w), k]);
            }), () => stats.txnRetries++);
            oracle.run("INSERT INTO a (id, s, n, tag, body) VALUES (?, ?, ?, ?, ?)", params);
            oracle.run("INSERT INTO b (s, k, v, note) VALUES (?, ?, 1, 'txn') ON CONFLICT (s, k) DO UPDATE SET v = v + 10", [sqlInt(w), k]);
            mine.push(id);
          }
          stats.commits++;
          await sleep(c.rt, rng.int(4, 22));
        }
      });

      // 表 m は、このセッションだけが書く。取引の中の DDL・CREATE TABLE … AS SELECT・ALTER TABLE を続ける。
      const migrator = () => guard("migrator", async () => {
        const e = worker(c);
        for (let n = 0; !stop; n++) {
          await sleep(c.rt, rng.int(20, 70));
          if (stop) return;
          await both(e, "INSERT INTO m (id, v) VALUES (?, ?)", [sqlInt(n + 1), sqlInt(n * 3)]);
          const kind = n % 4;
          if (kind === 0) {
            await both(e, `CREATE TABLE snap_${n} AS SELECT id, v * 2 AS w, label FROM m WHERE v >= ${n}`);
            stats.ctas++;
          } else if (kind === 1) {
            // Drizzle の表の作り直し。
            const steps = [
              "CREATE TABLE __new_m (id INTEGER PRIMARY KEY, v INTEGER NOT NULL, label TEXT NOT NULL DEFAULT 'new')",
              "INSERT INTO __new_m (id, v, label) SELECT id, v, label FROM m",
              "DROP TABLE m",
              "ALTER TABLE __new_m RENAME TO m",
            ];
            await retry(c, rng, () => inTxn(e, async () => { for (const sql of steps) await e.run(sql); }), () => stats.txnRetries++);
            for (const sql of steps) oracle.run(sql);
            stats.rebuilds++;
          } else if (kind === 2 && n > 2) {
            await both(e, `DROP TABLE snap_${n - 2}`);
          } else {
            await both(e, `UPDATE m SET label = 'seen ${n}' WHERE id % 3 = ${n % 3}`);
          }
          stats.ddl++;
        }
      });

      // 書込の続く表 a・b に、オンラインで索引を作っては外す。
      const designer = () => guard("designer", async () => {
        const e = worker(c);
        // h_n は、TOAST の行を持つ表 h への索引の作成 (backfill)。書込と分割が続く中で走る。
        const cycle = ["CREATE INDEX a_n ON a (n)", "CREATE INDEX h_n ON h (n)", "CREATE INDEX b_note ON b (note)", "DROP INDEX a_n", "DROP INDEX h_n", "DROP INDEX b_note"];
        for (let n = 0; !stop; n++) {
          // 索引の作成が途切れないと、取引の中の DDL が入れない (DDL は 1 度に 1 つ)。間をあける。
          await sleep(c.rt, rng.int(80, 220));
          if (stop) return;
          await both(e, cycle[n % cycle.length]!);
          stats.indexBuilds++;
        }
      });

      // 保守。ここで Region が大きさを調べ、分割を望む。
      const gcRng = new SeededRng(seed + 2000);
      const collector = async () => {
        while (!stop) {
          await sleep(c.rt, gcRng.int(4, 14));
          for (const { regionId } of c.meta.routes())
            await c.maintain(regionId, { sst: gcRng.bool(0.3), retentionMs: 60_000, pins: [] });
        }
      };

      const alarmRng = new SeededRng(seed + 5000);
      const cooled = new Set<string>();
      const fire = async (lossy: boolean) => {
        const at = alarmRng.int(0, 80);
        const fired = await c.fireMetaAlarm(lossy && alarmRng.bool(0.3) ? (_point, n) => n === at : undefined);
        if (fired === "lost") stats.lost++;
        else if (fired?.splits.job) {
          const { outcome, yielded } = fired.splits.job;
          stats[outcome]++;
          if (yielded) stats.yielded++;
        }
        for (const w of c.meta.splitWishes()) {
          stats.maxTries = Math.max(stats.maxTries, w.tries);
          if (w.state === "cool") cooled.add(w.regionId);
        }
        stats.cooled = cooled.size;
      };
      const alarms = async () => {
        // 負荷が終わった後も、決着していない Split が残る間は鳴らし続ける (本番のアラームは止まらない)。途中の DDL がそれを待っている。
        while (!stop || c.meta.unfinishedSplits().length) {
          await sleep(c.rt, alarmRng.int(3, 12));
          await fire(!stop);
        }
      };

      const writers = Promise.all(Array.from({ length: WRITERS }, (_, i) => writer(i + 1))).finally(() => (stop = true));
      await Promise.all([writers, migrator(), designer(), collector(), alarms()]);

      // 静まった後。アラームを消さずに鳴らし、保守も回して、残った希望と片付けを終わらせる。
      const refusing = () => c.meta.routes().filter((r) => c.region(r.regionId).lifecycle !== "active").map((r) => r.regionId);
      // 「何も残っていない」が続けて 5 回になるまで回す。分割が終わった直後の子は、次の保守で初めて大きさを調べる。
      for (let i = 0, quiet = 0; i < 800 && quiet < 5; i++) {
        await sleep(c.rt, 25);
        for (const { regionId } of c.meta.routes()) await c.maintain(regionId, { sst: false, retentionMs: 60_000, pins: [] });
        await fire(false);
        const open = c.meta.splitWishes().filter((w) => w.state !== "dropped");
        const idle = !c.meta.unfinishedSplits().length && !refusing().length && !open.length && !c.meta.activeOnlineDdl() && c.metaAlarmAt === null;
        quiet = idle ? quiet + 1 : 0;
      }
      stats.regions = c.meta.routes().length;
      if (process.env.STATS === "2")
        for (const { regionId } of c.meta.routes()) {
          const st = await scanRegionStats(c.rpc, regionId);
          console.log(regionId, st.lifecycle, st.databaseBytes, st.liveBytes, st.liveRows, st.suggestedSplitKey?.length, json(c.meta.splitWishes()), await c.wishSplit(regionId));
        }
      if (c.meta.unfinishedSplits().length) violations.push("unfinished splits: " + json(c.meta.unfinishedSplits().map((s) => s.plan.splitId)));
      if (refusing().length) violations.push("regions left refusing: " + refusing());
      if (stats.maxTries > DELAYS_MS.length + 1) violations.push("a region spent " + stats.maxTries + " attempts");

      // 全ての表の全ての行が SQLite と一致する。
      const reader = worker(c);
      const names = (rows: readonly (readonly SqlValue[])[]) => rows.map((r) => (r[0] as { value: string }).value).sort();
      const tables = names(oracle.run("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'").rows);
      const catalog = c.meta.getCatalog();
      const ours = [...catalog.tablesById.values()].map((t) => t.name).sort();
      if (json(ours) !== json(tables)) violations.push(`tables: ${json(ours)} vs SQLite ${json(tables)}`);
      for (const t of tables) {
        const sql = `SELECT * FROM ${t} ORDER BY 1, 2, 3`;
        const got = json((await retry(c, rng, () => reader.run(sql))).rows);
        const want = json(oracle.run(sql).rows);
        if (got !== want) violations.push(`table ${t} differs from SQLite: ${got.length} vs ${want.length} characters`);
      }
      // 索引の一覧が SQLite と一致し、エントリが行と 1 対 1 で、索引を使う問い合わせの答えも一致する。
      const indexes = names(oracle.run("SELECT name FROM sqlite_master WHERE type = 'index' AND name NOT LIKE 'sqlite_%'").rows);
      const oursIndexes = [...catalog.tablesById.values()].flatMap((t) => t.indexes.filter((i) => (i.origin ?? "user") === "user").map((i) => i.name)).sort();
      if (json(oursIndexes) !== json(indexes)) violations.push(`indexes: ${json(oursIndexes)} vs SQLite ${json(indexes)}`);
      for (const t of catalog.tablesById.values())
        for (const i of t.indexes) {
          const d = indexDiff(c, t.name, i.name);
          if (d.missing || d.orphans) violations.push(`index ${t.name}.${i.name}: ${json(d)}`);
        }
      const stray = Number(strayEntries(c));
      if (stray) violations.push("stray entries: " + stray);
      for (const sql of [
        "SELECT s, count(*), sum(n) FROM a GROUP BY s ORDER BY s",
        "SELECT id FROM a WHERE s = 2 AND n > 20 ORDER BY id",
        "SELECT id, n FROM a WHERE tag = '3-3000004'",
        "SELECT s, k, v FROM b WHERE v > 2 ORDER BY s, k",
        // 宣言した主キーで引く: 接頭辞、点、鍵の順の上位、範囲。
        "SELECT k, n, length(body) FROM h WHERE grp = 'g2' ORDER BY k",
        "SELECT grp, k, n FROM h WHERE grp = 'x3' AND k BETWEEN 2 AND 20 ORDER BY k",
        "SELECT grp, k FROM h ORDER BY grp DESC, k DESC LIMIT 9",
        "SELECT grp, count(*), sum(n), sum(length(body)) FROM h WHERE grp >= 'g' GROUP BY grp ORDER BY grp",
      ]) {
        const got = json((await retry(c, rng, () => reader.run(sql))).rows);
        if (got !== json(oracle.run(sql).rows)) violations.push(`query differs from SQLite: ${sql}`);
      }
      // 分割の境目は slot の途中に無く、表 a の走査は Coprocessor に渡る。
      for (const t of catalog.tablesById.values()) {
        const mid = c.meta.routes().slice(1).filter((r) => insideSlot(r.span.startKey, t.tableId));
        if (t.name !== "h") {
          if (mid.length) violations.push(`mid-slot boundaries in ${t.name}: ${mid.map((r) => r.regionId)}`);
          continue;
        }
        // h は、1 つの slot が Region のほとんどを占めるので、slot の途中 (行の頭か、項目の並びの途中) で割れる。
        const placed = keyPlacement(c, "h");
        Object.assign(stats, { hMidSlot: placed.midSlot, hMidEntries: placed.midEntries, hApart: placed.apart });
      }
      c.resetRpcStats();
      await retry(c, rng, () => worker(c).run("SELECT count(*) FROM a WHERE length(body) > 10"));
      if (!(c.regionRpcCounts.get("execCoprocessor") ?? 0)) violations.push("the table scan was not pushed down");
    })());
    return { violations, stats };
  } finally {
    oracle.close();
    c.close();
  }
}

describe("自動 Split の混沌試験", () => {
  it.each(SEEDS)("seed %i: 書込・DDL・索引の作成・再起動・アラームの消失の中で自動で割れ続けても、全ての表と索引が SQLite と一致する", async (seed) => {
    const { violations, stats } = await chaos(seed);
    if (process.env.STATS) console.log("auto-split-chaos", seed, JSON.stringify(stats));
    expect(violations).toEqual([]);
    // 空の検査でないこと: 何度も割れ、DDL も索引の作成も進んでいる。
    if (!OFF) expect(stats.regions).toBeGreaterThanOrEqual(3);
    if (!OFF) expect(stats.committed).toBeGreaterThanOrEqual(2);
    expect(stats.commits).toBe(WRITERS * OPS);
    expect(stats.ddl + stats.indexBuilds).toBeGreaterThan(5);
    expect(stats.indexBuilds).toBeGreaterThan(1);
    // 宣言した主キーの表: rowid を明示した行、鍵の先頭の列を書き換えた行、TOAST の行が混ざり、項目と行が別の Region に離れている。
    expectRareScenes("AUTO_SPLIT_SEEDS", () => {
      expect(stats.hExplicit).toBeGreaterThan(5);
      expect(stats.hMoved).toBeGreaterThan(5);
      expect(stats.hBig).toBeGreaterThan(0);
      if (!OFF) expect(stats.hApart).toBeGreaterThan(0);
    });
  }, 120_000);

  it("陰性対照: 同じ検査器が、切替で確定を失う故障 (cutoverWithIntent) を見つける", async () => {
    let caught = 0;
    for (let seed = 1; seed <= 12 && !caught; seed++) {
      const outcome = await chaos(seed, { cutoverWithIntent: true }).then((r) => r.violations.length, () => 1);
      if (outcome) caught++;
    }
    expect(caught).toBeGreaterThan(0);
  }, 240_000);

  it("陰性対照: 宣言した主キーの項目の削除を落とす故障 (keyEntryDeleteLost) を、鍵の空間を直接読む照合が見つける", async () => {
    const { violations } = await chaos(1, { keyEntryDeleteLost: true });
    // 消した行の項目は指す行がないので、SQL の答えには現れない。項目と行の照合が、余った項目として数える。
    expect(violations.filter((v) => /^index h\.sqlite_autoindex_h_1: .*"orphans":[1-9]/.test(v))).toHaveLength(1);
  }, 120_000);
});
