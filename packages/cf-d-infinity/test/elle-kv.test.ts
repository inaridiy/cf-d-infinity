import { expect, it } from "vitest";
import { compareBytes, encodeGlobalIndexKey, encodeUniqueIndexKey, isMidSlotBoundary, nextKeyAfter } from "../src/codec/key";
import type { TxnHandle, WriteOp } from "../src/contracts/phase1";
import { ConflictError, SnapshotTooOldError, StaleSchemaError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { compareHlc, hlcToBigInt, hlcZero } from "../src/hlc";
import { decodeWalObject } from "../src/r2/wal-sst";
import { sleep } from "../src/runtime";
import { decodeBatch, type WalEntry } from "../src/storage/mvcc-store";
import { sqlInt } from "../src/value";
import { simDataKey } from "./sim/region-cuts";
import { SimCluster, type Faults } from "./sim/sim-cluster";
import { SeededRng } from "./sim/virtual-runtime";

// 値の上位バイトに一意な書き手番号を埋める。下位は送金後の残高。
type Cell = number | null;
type Version = { writer: number; ts: bigint; value: Cell };
interface History {
  id: number;
  start: number;
  finish: number;
  readTs: bigint;
  commitTs: bigint;
  reads: Map<number, Cell>;
  writes: Map<number, Cell>;
}
type Dependency = "ww" | "wr" | "rw";
type Graph = Map<number, Map<number, Dependency>>;

function assertAcyclic(graph: Graph) {
  const visiting = new Set<number>(),
    visited = new Set<number>();
  const visit = (id: number, path: string) => {
    if (visiting.has(id)) throw Error("dependency cycle: " + path + id);
    if (visited.has(id)) return;
    visiting.add(id);
    for (const [next, type] of graph.get(id)!) visit(next, path + id + "-" + type + "->");
    visiting.delete(id);
    visited.add(id);
  };
  for (const id of graph.keys()) visit(id, "");
}

function checkHistory(history: History[], wal: Map<number, Version[]>) {
  const graph: Graph = new Map(history.map((h) => [h.id, new Map()]));
  const edge = (from: number, to: number, type: Dependency) => {
    if (from !== to) graph.get(from)!.set(to, type);
  };
  // WAL から得たキー別の適用順を、成功応答と入力から再構成した全バッチと双方向に照合。
  const expected = new Map<number, Version[]>();
  for (const h of history) {
    if (h.writes.size && h.commitTs <= h.readTs) throw Error("invalid commit timestamp");
    for (const [key, value] of h.writes) {
      if (!expected.has(key)) expected.set(key, []);
      expected.get(key)!.push({ writer: h.id, ts: h.commitTs, value });
    }
  }
  for (const list of expected.values()) list.sort((a, b) => (a.ts < b.ts ? -1 : a.ts > b.ts ? 1 : 0));
  expect(wal, "atomicOutcome").toEqual(expected);
  for (const versions of wal.values()) {
    for (let i = 1; i < versions.length; i++) {
      const a = versions[i - 1]!,
        b = versions[i]!;
      if (a.ts >= b.ts) throw Error("non-monotone key history");
      edge(a.writer, b.writer, "ww");
    }
  }
  const mismatches: string[] = [];
  /** 取引ごとに、読んだ各キーの版の番号 (版がなければ -1)。 */
  const seen = new Map<number, Map<number, number>>();
  for (const h of history) {
    seen.set(h.id, new Map());
    for (const [key, value] of h.reads) {
      const versions = wal.get(key) ?? [];
      // 普通の値なら読んだ版を値から一意に特定可能。空読みにも墓標と次の挿入への辺を張る。
      const expectedIndex = versions.findLastIndex((v) => v.ts <= h.readTs);
      const observedIndex =
        value === null
          ? versions.findLastIndex((v) => v.ts <= h.readTs && v.value === null)
          : versions.findIndex((v) => v.value === value);
      if (value !== null && observedIndex < 0) throw Error("unknown writer");
      seen.get(h.id)!.set(key, observedIndex);
      const prev = versions[observedIndex],
        next = versions[observedIndex + 1];
      if (prev) edge(prev.writer, h.id, "wr");
      if (next) edge(h.id, next.writer, "rw");
      if (expectedIndex !== observedIndex) mismatches.push("txn " + h.id + " key " + key);
    }
  }
  assertAcyclic(graph);
  expect(mismatches, "snapshot replay").toEqual([]);
  // Q2 の strictExternalOrder。どこにも時刻を配らないので readTs どうしは実時間の順に並ばないが、開始前に終わった
  // 取引の書込と、開始前に読まれた版は、どの Region から読み始めても必ず見える。同じキーに触れた取引の確定は実時間の順になる。
  for (const h of history)
    for (const prior of history) {
      if (prior.finish >= h.start) continue;
      const before = (key: number) => {
        const written = wal.get(key)?.findIndex((v) => v.writer === prior.id) ?? -1;
        return Math.max(written, seen.get(prior.id)!.get(key) ?? -1);
      };
      for (const [key, index] of seen.get(h.id)!)
        if (index < before(key)) throw Error(`strictExternalOrder: txn ${h.id} missed txn ${prior.id} on key ${key}`);
      const touched = [...prior.reads.keys(), ...prior.writes.keys()];
      if (h.writes.size && touched.some((k) => h.reads.has(k) || h.writes.has(k)) && h.commitTs <= prior.commitTs)
        throw Error(`strictExternalOrder: txn ${h.id} committed before txn ${prior.id}`);
    }
  return graph;
}

it("オラクルは実際に write skew の循環と片側だけの適用を区別する", () => {
  const pair = [1, 2].map((id) => ({
    id,
    start: 0,
    finish: id,
    readTs: 1n,
    commitTs: BigInt(id + 1),
    reads: new Map([[3 - id, null]]),
    writes: new Map([[id, id]]),
  }));
  const wal = new Map(pair.map((h) => [h.id, [{ writer: h.id, ts: h.commitTs, value: h.id }]]));
  expect(() => checkHistory(pair, wal)).toThrow(/dependency cycle/);
  wal.delete(1);
  expect(() => checkHistory(pair, wal)).toThrow(/atomicOutcome/);
});

it("オラクルは OK 済みの書込を読み落とした取引を、直列化可能でも見分ける", () => {
  const writer = { id: 1, start: 1, finish: 2, readTs: 0n, commitTs: 9n, reads: new Map(), writes: new Map([[0, 1]]) };
  const wal = new Map([[0, [{ writer: 1, ts: 9n, value: 1 }]]]);
  const reader = (start: number) => ({
    id: 2, start, finish: 9, readTs: 5n, commitTs: 5n, reads: new Map([[0, null]]), writes: new Map(),
  });
  checkHistory([writer, reader(1)], wal);
  expect(() => checkHistory([writer, reader(3)], wal)).toThrow(/strictExternalOrder/);
});

// d/ (表 1 の slot16 空間) を 2 分割し、同じ索引の途中でも g/ と u/ をそれぞれ 2 分割する。
const keys = Array.from({ length: 16 }, (_, i) => {
  if (i < 8) return simDataKey(8 + 32 * i);
  const tuple = [sqlInt(BigInt(i))];
  return i < 12 ? encodeGlobalIndexKey(1, 1, tuple, tuple) : encodeUniqueIndexKey(1, 2, tuple, []);
});
const key = (i: number) => keys[i]!;
const indexOf = (k: Uint8Array) => keys.findIndex((b) => compareBytes(b, k) === 0);
const cell = (v: Uint8Array | null) => (v === null ? null : v[0]! * 256 + v[1]!);
const encode = (i: number, v: Cell): WriteOp =>
  v === null
    ? { kind: "delete", key: key(i) }
    : { kind: "put", key: key(i), value: Uint8Array.of(v >> 8, v & 255) };

interface Mode {
  /** 全 Region で WAL の R2 フラッシュ・.sst・世代と墓標の GC を並行させる。 */
  gc?: boolean;
  /** d/・g/・u/ のどこでも切る Split を並行させる。 */
  split?: boolean;
  /**
   * 別の表で、オンラインの索引作成・列の追加と削除・TRIGGER の作成と、TRIGGER を動かす書込を並行させる。どの段も全 Region の版を
   * 進めるので、履歴の取引は隣り合う 2 つの版の境目を跨ぐ。
   */
  ddl?: boolean;
  /**
   * 自動 Split (Q3b)。1 つの Region から始め、とても小さい閾値で、保守が望み MetaDO のアラームが分割する。アラームの実行は
   * 4 回に 1 回、途中の乱数で選んだ呼び出しで消える。やり直しと冷却の間隔は、短い実行の中で起きるように縮める。
   */
  auto?: boolean;
  faults?: Faults;
}

/** 自動 Split の閾値 (バイト)。生きた行の下限は 40 バイトで、3 行ほどの Region が割れ、1〜2 行の Region は割れない。 */
const AUTO_THRESHOLD = 64;
const AUTO_DELAYS_MS = [30, 120];

/** 保守の保持期間 (ms)。最も遅れた Region が発行した readTs を、最も進んだ Region の GC が追い越さない長さにする。 */
const RETENTION_MS = 320;

async function scenario(seed: number, mode: Mode = {}) {
  const c = new SimCluster({
    faults: mode.faults,
    seed,
    ...(mode.auto
      ? {
          regions: 1 as const,
          autoSplit: {
            thresholdBytes: AUTO_THRESHOLD,
            alarm: { recoveryDelayMs: 40, intervalMs: 10 },
            timing: { retryDelaysMs: AUTO_DELAYS_MS, cooldownMs: 1_500, blockedRecheckMs: 20, ddlWaitingTtlMs: 300 },
          },
        }
      : { regions: 2 as const, indexCuts: [key(10), key(14)] }),
    maxBatchRows: 2,
    skewMs: [160, -80, 40, -120],
    maxDelayMs: 5,
    duplicateRate: 0.15,
    dropRate: 0.25,
    restartRate: 0.04,
    txRestartRate: 0.04,
    genMaxBatches: mode.gc ? 2 : 4,
    resendDelayMs: mode.split ? 60 : 0,
    split: { catchUpLag: 1, drainGraceMs: 20 },
    ...(mode.ddl ? { coprocessorRunner: runV2Coprocessor, catalogLeaseMs: 30 } : {}),
  });
  const rng = new SeededRng(seed + 1000);
  const history: History[] = [];
  const stats = {
    dropped: 0, tombstones: 0, tooOld: 0, splits: 0, stale: 0, ddl: 0,
    // 自動 Split: 分割した数、始めた後に捨てた数、そのうち DDL に譲った数、消えたアラーム、DDL に阻まれて始めなかった回、
    // 条件を満たさず捨てた希望、冷却に入った Region、1 つの Region が使った試行の最大。
    auto: { committed: 0, aborted: 0, yielded: 0, lost: 0, blocked: 0, dropped: 0, cooled: 0, maxTries: 0 },
  };
  // 開いている取引の時刻。GC はこれと保持期間の両方を守る。まだどの Region にも触れていない取引は保持期間だけが守る。
  const open = new Map<number, TxnHandle>();
  const pins = () => [...open.values()].map((tx) => tx.readTs).filter((ts) => ts !== hlcZero);
  // セッションごとに別の Worker から送る。時刻も経路の写しも互いに知らされない。時々は写しの空の Worker から始める。
  const workers = Array.from({ length: 4 }, () => c.newWorker());
  let order = 0,
    done = false;
  const owner = (i: number) =>
    c.region(c.meta.routes().find((r) => compareBytes(r.span.startKey, key(i)) <= 0 && compareBytes(key(i), r.span.endKey) < 0)!.regionId);
  async function run(id: number, kind: number) {
    const start = ++order;
    const client = rng.bool(0.3) ? c.newWorker() : workers[id % workers.length]!;
    const tx = await client.begin({ readOnly: kind === 3 });
    open.set(id, tx);
    const reads = new Map<number, Cell>(),
      writes = new Map<number, Cell>();
    const read = async (i: number) => {
      const v = cell(await tx.getPoint(key(i)));
      reads.set(i, v);
      return (v ?? 32) & 255;
    };
    const put = (i: number, n: number) => writes.set(i, (id << 8) + (n & 255));
    try {
      const i = rng.int(0, 16),
        j = (i + rng.int(1, 16)) % 16;
      switch (kind) {
        case 0: {
          const a = await read(i),
            b = await read(j);
          put(i, a - 1);
          put(j, b + 1);
          break;
        }
        case 1:
          put(i, 32);
          break;
        case 2:
          await read(i);
          writes.set(i, null);
          break;
        case 3:
        case 4: {
          const lo = Math.min(i, j),
            hi = Math.max(i, j);
          for (let n = lo; n <= hi; n++) reads.set(n, null);
          for await (const row of tx.scanKv(
            { startKey: key(lo), endKey: nextKeyAfter(key(hi)) },
            { reverse: rng.bool() },
          )) {
            const n = indexOf(row.key);
            if (mode.ddl && n < 0) continue;
            if (!reads.has(n) || reads.get(n) !== null) throw Error("invalid scan");
            reads.set(n, cell(row.value));
          }
          if (kind === 4) {
            const count = [...reads.values()].filter((v) => v !== null).length;
            const k1 = (hi + 1) % 16;
            put(k1, count);
            // 半数は別 Region へ 2 キー目を書いて 3-RTT Multi-Writer 2PC (TxDO) を踏み、残り半数は Single-Writer を踏む。
            if (rng.bool(0.5)) put((k1 + 8) % 16, count + 1);
          }
          break;
        }
        // 点を 1 つずつ、並行に、または束ねて読み進める取引。途中で readTs を引き上げても、既に返した値は変わらず、
        // 並行して読んだ値は全て同じ時刻のものでなければならない。
        case 5: {
          const order = Array.from({ length: 5 }, (_, n) => (i + n * (1 + (j % 5))) % 16);
          const how = rng.int(0, 3);
          if (how === 0)
            for (const n of order) {
              await read(n);
              await sleep(c.rt, rng.int(0, 4));
            }
          else if (how === 1) await Promise.all(order.map(read));
          else (await tx.batchGet(order.map(key))).forEach((v, n) => reads.set(order[n]!, cell(v)));
          const first = [...reads];
          for (const n of order) await read(n);
          if ([...reads].some(([n, v]) => first.find(([m]) => m === n)![1] !== v)) throw Error("unrepeatable read " + id);
          if (rng.bool(0.5)) {
            const k1 = (i + 1) % 16;
            put(k1, 7);
            if (rng.bool(0.5)) put((k1 + 8) % 16, 9);
          }
          break;
        }
      }
      if (writes.size) tx.stageWrites([...writes].map(([k, v]) => encode(k, v)));
      const { commitTs } = await tx.commit();
      const finish = ++order;
      history.push({
        id,
        start,
        finish,
        readTs: hlcToBigInt(tx.readTs),
        commitTs: hlcToBigInt(commitTs),
        reads,
        writes,
      });
      // 応答直後に解決 RPC を経ず参加者を直接調べる。後続上書きがあっても確定時点は読める。
      for (const [i, value] of writes) {
        const r = owner(i);
        if (compareHlc(commitTs, r.store.lowWater) < 0) continue;
        if (hlcToBigInt(r.current()) < hlcToBigInt(commitTs) || cell(r.store.get(key(i), commitTs)) !== value) {
          throw Error("postCommitVisible " + id);
        }
      }
    } catch (e) {
      await tx.rollback();
      if (e instanceof SnapshotTooOldError) stats.tooOld++;
      else if (mode.ddl && e instanceof StaleSchemaError) stats.stale++;
      else if (!(e instanceof ConflictError)) throw e;
    } finally {
      open.delete(id);
    }
  }

  const gcRng = new SeededRng(seed + 2000);
  async function collector() {
    while (!done) {
      await sleep(c.rt, gcRng.int(2, 9));
      for (const { regionId } of c.meta.routes()) {
        const done = await c.maintain(regionId, { sst: gcRng.bool(0.3), retentionMs: RETENTION_MS, pins: pins() });
        stats.dropped += done.dropped;
        stats.tombstones += done.tombstones;
      }
    }
  }
  const splitRng = new SeededRng(seed + 3000);
  async function splitter() {
    while (!done && stats.splits < 6) {
      await sleep(c.rt, splitRng.int(10, 40));
      const at = key(splitRng.int(1, 16));
      const parent = c.meta.routes().find((r) => compareBytes(r.span.startKey, at) < 0 && compareBytes(at, r.span.endKey) < 0);
      if (!parent) continue;
      try {
        await c.splitter().splitRegion(parent.regionId, at);
        stats.splits++;
      } catch (e) {
        // 定義の変更と Split は、互いに断り合う。
        if (!mode.ddl || !(e instanceof ConflictError)) throw e;
        await c.splitter().recover();
      }
    }
  }

  // MetaDO のアラーム。期限が来ていれば鳴らす。
  const alarmRng = new SeededRng(seed + 5000);
  const cooled = new Set<string>();
  async function fireAlarm(lossy: boolean) {
    const at = alarmRng.int(0, 40);
    const fired = await c.fireMetaAlarm(lossy && alarmRng.bool(0.4) ? (_point, n) => n === at : undefined);
    if (fired === "lost") stats.auto.lost++;
    else if (fired?.splits.job) {
      const { outcome, yielded } = fired.splits.job;
      stats.auto[outcome]++;
      if (yielded) stats.auto.yielded++;
    }
    for (const w of c.meta.splitWishes()) {
      stats.auto.maxTries = Math.max(stats.auto.maxTries, w.tries);
      if (w.state === "cool") cooled.add(w.regionId);
    }
    stats.auto.cooled = cooled.size;
  }
  async function alarms() {
    // 負荷が終わった後も、決着していない Split が残る間は鳴らし続ける (本番のアラームは止まらない)。途中の DDL がそれを待っている。
    while (!done || c.meta.unfinishedSplits().length) {
      await sleep(c.rt, alarmRng.int(3, 12));
      await fireAlarm(!done);
    }
  }
  /** 負荷が終わった後、アラームを消さずに鳴らし、決着していない Split と、断ったままの Region が残らないことを確かめる。 */
  async function settleAuto() {
    const refusing = () => c.meta.routes().filter((r) => c.region(r.regionId).lifecycle !== "active").map((r) => r.regionId);
    for (let i = 0; i < 400 && (c.meta.unfinishedSplits().length || refusing().length); i++) {
      await sleep(c.rt, 20);
      await fireAlarm(false);
    }
    expect(c.meta.unfinishedSplits(), "unfinished splits").toEqual([]);
    // 自動 Split の境目は slot の境にある。履歴のキーは 1 つずつ別の slot にあるので、slot の途中で分ける理由が無い。
    expect(c.meta.routes().slice(1).filter((r) => isMidSlotBoundary(r.span.startKey, 1) !== null).map((r) => r.regionId), "mid-slot boundaries").toEqual([]);
    expect(refusing(), "regions left refusing").toEqual([]);
    // 1 つの Region が、冷却が明けるまでに捨てる書き出しは、待ちの数 + 1 回まで。
    expect(stats.auto.maxTries).toBeLessThanOrEqual(AUTO_DELAYS_MS.length + 1);
  }

  const ddlRng = new SeededRng(seed + 4000);
  const statement = async (e: SqlEngine, sql: string) => {
    while (true) {
      try {
        return void (await e.run(sql));
      } catch (err) {
        if (!(err instanceof ConflictError || err instanceof StaleSchemaError || err instanceof SnapshotTooOldError)) throw err;
        await sleep(c.rt, ddlRng.int(1, 12));
      }
    }
  };
  async function designer() {
    while (!done)
      for (const sql of [
        "CREATE INDEX xg ON x (g, a) WHERE a > 1", "CREATE TRIGGER xt AFTER UPDATE ON x BEGIN INSERT INTO y VALUES (NULL, new.id, new.g); END", "UPDATE x SET a = a + 1",
        "ALTER TABLE x ADD COLUMN c INTEGER DEFAULT 1 CHECK (c < 5)", "UPDATE x SET c = 2 WHERE id < 4", "DROP TRIGGER xt", "DROP INDEX xg", "ALTER TABLE x DROP COLUMN c",
      ]) {
        if (done) return;
        await statement(new SqlEngine(c.newWorker()), sql);
        stats.ddl++;
        await sleep(c.rt, ddlRng.int(0, 20));
      }
  }

  async function workload() {
    for (let round = 0; round < (mode.gc ? 24 : 12); round++) {
      const tasks = Array.from({ length: 4 }, (_, i) => run(4 * round + i + 1, (i + round) % 6));
      if (round % 3 === 0)
        tasks.push(
          (async () => {
            await new Promise<void>((done) => c.rt.after(11 + (round % 5), done));
            await c.restartTx();
          })(),
        );
      await Promise.all(tasks);
    }
    done = true;
    await c.restartTx();
  }
  try {
    // 履歴のキーは表 1 のもの。定義を変える表は別に作る。
    if (mode.ddl)
      await c.run((async () => {
        const e = new SqlEngine(c.newWorker());
        for (const sql of ["CREATE TABLE history (id INTEGER PRIMARY KEY)", "CREATE TABLE x (id INTEGER PRIMARY KEY, a INTEGER, g INTEGER AS (a % 3))", "CREATE TABLE y (id INTEGER PRIMARY KEY, x INTEGER, g INTEGER)", "INSERT INTO x VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6)"]) await statement(e, sql);
      })());
    const background = () => [mode.gc ? collector() : undefined, mode.split ? splitter() : undefined, mode.ddl ? designer() : undefined, mode.auto ? alarms() : undefined];
    await c.run(Promise.all([workload().finally(() => (done = true)), ...background()]));
    if (mode.auto) await c.run(settleAuto());
    await c.run(c.splitter().recover());
    await c.rt.drain();
    for (const { regionId } of c.meta.routes()) expect(c.region(regionId).hasIntents()).toBe(false);
    // R2 と手元の未フラッシュ分を合わせた WAL に、seq の穴も食い違いもないこと (Q1 の walComplete)。
    // 子は親の seq 列を継ぐ。あるキーの所有者は常に一列なので、seq 順がそのまま適用順になる。
    const bySeq = new Map<number, Map<number, { ts: bigint; value: Cell }>>();
    for (const id of c.regionIds()) {
      const region = c.region(id);
      const prefix = `wal/${id}/`;
      const flushed = [...c.r2.objects].filter(([name]) => name.startsWith(prefix)).sort(([a], [b]) => (a < b ? -1 : 1));
      // 記録の前に落ちた後の書き直しで、オブジェクトどうしの範囲は重なり得る。重なった seq の中身は同じ。
      const stored = new Map<number, WalEntry>();
      for (const entry of flushed.flatMap(([, bytes]) => decodeWalObject(bytes))) {
        const same = stored.get(entry.seq);
        if (same) expect(entry).toEqual(same);
        stored.set(entry.seq, entry);
      }
      const entries = [...stored.values()].sort((a, b) => a.seq - b.seq);
      if (region.lifecycle !== "retired") {
        const local = region.store.readUnflushedWal(0, 1000);
        entries.push(...local.filter((e) => e.seq > (entries.at(-1)?.seq ?? 0)));
        expect(entries.at(-1)?.seq ?? region.store.seq).toBe(region.store.seq);
      }
      for (const [pos, entry] of entries.entries()) {
        expect(entry.seq).toBe((id.startsWith("r") ? 1 : entries[0]!.seq) + pos);
        for (const op of decodeBatch(entry.batch)) {
          const k = indexOf(op.key);
          if (mode.ddl && k < 0) continue;
          const version = { ts: hlcToBigInt(entry.commitTs), value: op.kind === "delete" ? null : cell(op.value) };
          if (!bySeq.has(k)) bySeq.set(k, new Map());
          const prior = bySeq.get(k)!.get(entry.seq);
          if (prior) expect(version).toEqual(prior);
          bySeq.get(k)!.set(entry.seq, version);
        }
      }
    }
    const wal = new Map<number, Version[]>();
    for (const [k, versions] of bySeq) {
      const ordered = [...versions].sort(([a], [b]) => a - b).map(([, { ts, value }]) => {
        const writer = history.find((h) => h.commitTs === ts && h.writes.has(k))?.id;
        if (writer === undefined) throw Error("unacknowledged write");
        return { ts, writer, value };
      });
      wal.set(k, ordered);
    }
    expect(history.length).toBeGreaterThan(12);
    const graph = checkHistory(history, wal);
    const edges = new Set([...graph.values()].flatMap((g) => [...g.values()]));
    expect(edges).toEqual(new Set(["ww", "wr", "rw"]));
    // 自動 Split の回は 1 つの Region から始めるので、TxDO を通る取引が少ない。この確かめは、決まった配置の回だけに掛ける。
    if (!mode.faults && !mode.auto && seed <= 8) {
      for (const label of ["duplicate", "lost r", "lost tx", "lost meta", "restart r", "restart tx"])
        expect(c.trace.some((t) => t.startsWith(label)), label).toBe(true);
    }
    return { history, trace: c.trace, stats };
  } finally {
    c.close();
  }
}

const seeds = process.env.ELLE_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4, 5, 6, 7, 8];
it.each(seeds)("d/g/u にまたがる 6 Region の決定的並行履歴 seed %i", async (seed) => {
  const result = await scenario(seed);
  if (seed === 1) expect(await scenario(seed)).toEqual(result);
});

it.each(seeds)("R2 への WAL フラッシュ・.sst・undo 世代と墓標の GC を並行させても履歴は直列化可能 seed %i", async (seed) => {
  const result = await scenario(seed, { gc: true });
  expect(result.stats.dropped).toBeGreaterThan(3);
  if (seed === 1) expect(await scenario(seed, { gc: true })).toEqual(result);
});

it.each(seeds)("さらに d/・g/・u/ を切る連続 Split を並行させても履歴は直列化可能 seed %i", async (seed) => {
  const mode = { gc: true, split: true };
  const result = await scenario(seed, mode);
  expect(result.stats.splits).toBeGreaterThanOrEqual(2);
  if (seed === 1) expect(await scenario(seed, mode)).toEqual(result);
});

it.each(seeds)("別の表の索引・列・TRIGGER の定義を変え続けても履歴は直列化可能 seed %i", async (seed) => {
  const mode = { gc: true, split: true, ddl: true };
  const result = await scenario(seed, mode);
  if (process.env.STATS) console.log(seed, result.history.length, JSON.stringify(result.stats));
  expect(result.stats.ddl).toBeGreaterThanOrEqual(3);
  if (seed === 1) expect(await scenario(seed, mode)).toEqual(result);
});

it.each(seeds)("自動 Split: 小さい閾値で保守が望み、アラームが分割し続け、アラームが途中で消えても履歴は直列化可能 seed %i", async (seed) => {
  const mode = { gc: true, auto: true };
  const result = await scenario(seed, mode);
  if (process.env.STATS) console.log("auto", seed, result.history.length, JSON.stringify(result.stats.auto));
  if (seed === 1) expect(await scenario(seed, mode)).toEqual(result);
});

it.each(seeds)("自動 Split: 別の表の定義を変え続ける DDL と譲り合っても履歴は直列化可能 seed %i", async (seed) => {
  const mode = { gc: true, auto: true, ddl: true };
  const result = await scenario(seed, mode);
  if (process.env.STATS) console.log("auto+ddl", seed, result.history.length, JSON.stringify(result.stats.auto));
  expect(result.stats.ddl).toBeGreaterThanOrEqual(3);
});

// 軸 A の手順を 1 つずつ外すと、同じ検査器が違反を出すこと。窓の上端の論理部と最新版だけの判定 (windowIgnoresLogical、
// windowLatestOnly) は、ずれが窓の幅に近い時にしか現れないので、q1-q2-replays.test.ts の再生だけで確かめる。
it.each([
  ["skipUncertaintyRefresh", /strictExternalOrder/],
  ["hlcAheadOfWall", /strictExternalOrder/],
  ["refreshIgnoresIntent", /dependency cycle|snapshot replay|unrepeatable read|strictExternalOrder/],
  ["refreshNoClock", /dependency cycle|snapshot replay|unrepeatable read|strictExternalOrder/],
  ["refreshNoClock", /dependency cycle|snapshot replay|unrepeatable read|strictExternalOrder/, { gc: true, split: true, ddl: true }],
] as [keyof Faults, RegExp, Mode?][])("陰性対照: %s では履歴の検査が失敗する", async (fault, expected, only) => {
  for (let seed = 1; seed <= 60; seed++)
    for (const mode of only ? [only] : [{}, { gc: true }, { gc: true, split: true }]) {
      const error = await scenario(seed, { ...mode, faults: { [fault]: true } }).then(
        () => undefined,
        (e: Error) => e,
      );
      if (!error) continue;
      expect(error.message).toMatch(expected);
      return;
    }
  throw Error("not caught");
}, 60_000);
