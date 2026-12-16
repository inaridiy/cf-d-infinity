import { expect, it } from "vitest";
import { compareBytes, encodeGlobalIndexKey, encodeUniqueIndexKey, nextKeyAfter } from "../src/codec/key";
import type { WriteOp } from "../src/contracts/phase1";
import { ConflictError, SnapshotTooOldError } from "../src/errors";
import { compareHlc, hlcToBigInt, type HlcBytes } from "../src/hlc";
import { decodeWalObject } from "../src/r2/wal-sst";
import { sleep } from "../src/runtime";
import { decodeBatch } from "../src/storage/mvcc-store";
import { sqlInt } from "../src/value";
import { simDataKey } from "./sim/region-cuts";
import { SimCluster } from "./sim/sim-cluster";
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
  for (const h of history) {
    for (const prior of history) {
      if (prior.finish < h.start && prior.commitTs > h.readTs) throw Error("postCommitVisible");
    }
    for (const [key, value] of h.reads) {
      const versions = wal.get(key) ?? [];
      // 普通の値なら読んだ版を値から一意に特定可能。空読みにも墓標と次の挿入への辺を張る。
      const expectedIndex = versions.findLastIndex((v) => v.ts <= h.readTs);
      const observedIndex =
        value === null
          ? versions.findLastIndex((v) => v.ts <= h.readTs && v.value === null)
          : versions.findIndex((v) => v.value === value);
      if (value !== null && observedIndex < 0) throw Error("unknown writer");
      const prev = versions[observedIndex],
        next = versions[observedIndex + 1];
      if (prev) edge(prev.writer, h.id, "wr");
      if (next) edge(h.id, next.writer, "rw");
      if (expectedIndex !== observedIndex) mismatches.push("txn " + h.id + " key " + key);
    }
  }
  assertAcyclic(graph);
  expect(mismatches, "snapshot replay").toEqual([]);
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
}

async function scenario(seed: number, mode: Mode = {}) {
  const c = new SimCluster({
    seed,
    regions: 2,
    indexCuts: [key(10), key(14)],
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
  });
  const rng = new SeededRng(seed + 1000);
  const history: History[] = [];
  const stats = { dropped: 0, tombstones: 0, tooOld: 0, splits: 0 };
  // 開いている取引の時刻。GC はこれと保持期間の両方を守る。begin の応答待ちの取引は保持期間だけが守る。
  const pins = new Map<number, HlcBytes>();
  let order = 0,
    done = false;
  const owner = (i: number) =>
    c.region(c.meta.routes().find((r) => compareBytes(r.span.startKey, key(i)) <= 0 && compareBytes(key(i), r.span.endKey) < 0)!.regionId);
  async function run(id: number, kind: number) {
    const start = ++order;
    const tx = await c.newClient().begin({ readOnly: kind === 3 });
    pins.set(id, tx.readTs);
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
            if (!reads.has(n) || reads.get(n) !== null) throw Error("invalid scan");
            reads.set(n, cell(row.value));
          }
          if (kind === 4) put((hi + 1) % 16, [...reads.values()].filter((v) => v !== null).length);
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
      else if (!(e instanceof ConflictError)) throw e;
    } finally {
      pins.delete(id);
    }
  }

  const gcRng = new SeededRng(seed + 2000);
  async function collector() {
    while (!done) {
      await sleep(c.rt, gcRng.int(2, 9));
      for (const { regionId } of c.meta.routes()) {
        const done = await c.maintain(regionId, { sst: gcRng.bool(0.3), retentionMs: 25, pins: pins.values() });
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
      await c.splitter().splitRegion(parent.regionId, at);
      stats.splits++;
    }
  }

  async function workload() {
    for (let round = 0; round < 12; round++) {
      const tasks = Array.from({ length: 4 }, (_, i) => run(4 * round + i + 1, (i + round) % 5));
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
    const background = [mode.gc ? collector() : undefined, mode.split ? splitter() : undefined];
    await c.run(Promise.all([workload().finally(() => (done = true)), ...background]));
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
      const entries = flushed.map(([, bytes]) => decodeWalObject(bytes));
      if (region.lifecycle !== "retired") {
        const local = region.store.readUnflushedWal(0, 1000);
        entries.push(...local.filter((e) => e.seq > (entries.at(-1)?.seq ?? 0)));
        expect(entries.at(-1)?.seq ?? region.store.seq).toBe(region.store.seq);
      }
      for (const [pos, entry] of entries.entries()) {
        expect(entry.seq).toBe((id.startsWith("r") ? 1 : entries[0]!.seq) + pos);
        for (const op of decodeBatch(entry.batch)) {
          const k = indexOf(op.key);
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
    for (const label of ["duplicate", "lost r", "lost tx", "lost meta", "restart r", "restart tx"])
      expect(c.trace.some((t) => t.startsWith(label))).toBe(true);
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
