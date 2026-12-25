// 分割の境目の性質 (規則 2 の検査器)。乱数で作った Region を、勧められたキーで割り続ける。
//
// Region の形: 小さい行が多数と大きい TOAST の行が少数、1 つの slot に偏った表 (複合主キーは先頭の列だけで slot が決まる)、
// 多数の表と索引、1 つの slot だけ、1 行だけ。行は KV として直に書く (slot を自由に決めるため)。
//
// 確かめること (どれも、行と TOAST を合わせた生きた大きさで測る):
//   1. どちらの子も 10% 以上を持つ。そうなるキーが 1 つでもある限り。
//   2. 境目は slot の頭 (か `d/` の外のキー) にある。それで 1 が満たせる限り。
//   3. 左右どちらの子も空にならない。
//   4. 割り続けると、どの Region も下限 F を下回るか、内側のキーが無くなって終わる。世代は log(全体 / F) / log(1 / 0.9) ほどまで。
//
// 目印は行の一部なので、境目の位置は目印の間隔だけずれる。検査には TOLERANCE の余裕を置く。

import { describe, expect, it } from "vitest";
import {
  compareBytes,
  decodeDataKeyHeader,
  encodeDataRowKey,
  encodeDataSlotPrefix,
  encodeGlobalIndexKey,
  encodeOverflowChunkKey,
  isOverflowKey,
} from "../src/codec/key";
import type { WriteOp } from "../src/contracts/phase1";
import { isSlotStart as slotStart, nearestBoundary, type BoundaryMark } from "../src/split/boundary";
import { scanRegionStats } from "../src/split/region-probe";
import { sqlInt } from "../src/value";
import { SimCluster } from "./sim/sim-cluster";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.BOUNDARY_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4, 5, 6];
const KIB = 1024;
/** 生きた大きさの下限。これを下回った Region は割らない。 */
const FLOOR = 24 * KIB;
const MIN_SHARE = 0.1;
const TOLERANCE = 0.03;

interface Entry {
  readonly key: Uint8Array;
  readonly size: number;
}
type Shape = (rng: SeededRng) => WriteOp[];

const put = (key: Uint8Array, bytes: number): WriteOp => ({ kind: "put", key, value: new Uint8Array(Math.max(1, bytes)).fill(7) });
const row = (table: number, slot: number, pk: number, bytes: number) => put(encodeDataRowKey(table, slot, [sqlInt(pk)]), bytes);
/** 1 行の TOAST のチャンク。行と同じ slot に置かれる。 */
function toast(table: number, slot: number, blob: number, chunks: number, chunkBytes: number): WriteOp[] {
  const blobId = new Uint8Array(16);
  new DataView(blobId.buffer).setUint32(12, blob);
  return Array.from({ length: chunks }, (_, i) => put(encodeOverflowChunkKey(table, slot, blobId, i), chunkBytes));
}

const SHAPES: Record<string, Shape> = {
  // 行の本体は合わせて 20 KiB ほど。大きさのほとんどは、3 行の TOAST にある。
  "小さい行が多数と、大きい TOAST の行が少数": (rng) => [
    ...Array.from({ length: 200 }, (_, i) => row(1, i * 300 + rng.int(0, 200), i, rng.int(60, 140))),
    ...[20, 90, 160].flatMap((i, n) => toast(1, i * 300, n + 1, rng.int(18, 30), 4 * KIB)),
  ],
  // 複合主キーの先頭の列が同じ行は、同じ slot に入る。その slot が Region のほとんどを占める。
  "1 つの slot に偏った表": (rng) => [
    ...Array.from({ length: 160 }, (_, i) => row(1, 4242, i, rng.int(1_200, 2_400))),
    ...Array.from({ length: 20 }, (_, i) => row(1, i < 10 ? 100 + i : 60_000 + i, 1_000 + i, 50)),
  ],
  "多数の表と索引": (rng) => [
    ...Array.from({ length: 6 }, (_, t) => t + 1).flatMap((table) => [
      ...Array.from({ length: 50 }, (_, i) => row(table, rng.int(0, 65_536), i, rng.int(200, 900))),
      ...Array.from({ length: 30 }, (_, i) => put(encodeGlobalIndexKey(table, 1, [sqlInt(i)], [sqlInt(i)]), rng.int(4, 40))),
    ]),
  ],
  "1 つの slot だけ": (rng) => Array.from({ length: 150 }, (_, i) => row(1, 777, i, rng.int(600, 1_800))),
  // 1 行とその TOAST。境目は、チャンクの間にしか置けない。
  "TOAST を持つ 1 行だけ": (rng) => [row(1, 9, 1, 300), ...toast(1, 9, 1, rng.int(40, 60), 3 * KIB)],
  "1 行だけ": () => [row(1, 9, 1, 60 * KIB)],
};

/** 境目にしてよい「slot の頭」か。`d/` の外のキーは、どこでも同じ扱い。 */
function isSlotStart(key: Uint8Array): boolean {
  const h = decodeDataKeyHeader(key);
  return !h || (key.length === 11 && h.kind === 0);
}

async function splitAll(seed: number, shape: Shape) {
  const c = new SimCluster({ seed, regions: 1 });
  const stats = { splits: 0, slotStarts: 0, midSlot: 0, generations: 0, leaves: 0, minShare: 1 };
  try {
    const rng = new SeededRng(seed * 31 + 7);
    const ops = shape(rng);
    const all: Entry[] = ops
      .map((op) => ({ key: op.key, size: op.key.length + (op.kind === "put" ? op.value.length : 0) }))
      .sort((a, b) => compareBytes(a.key, b.key));
    for (let at = 0; at < ops.length; at += 40) {
      const tx = await c.client.begin();
      tx.stageWrites(ops.slice(at, at + 40));
      await c.run(tx.commit());
    }
    const total = all.reduce((n, e) => n + e.size, 0);
    const queue: { id: string; depth: number }[] = [{ id: "r0", depth: 0 }];
    while (queue.length) {
      const { id, depth } = queue.shift()!;
      stats.generations = Math.max(stats.generations, depth);
      const { span } = c.meta.routes().find((r) => r.regionId === id)!;
      const mine = all.filter((e) => compareBytes(e.key, span.startKey) >= 0 && compareBytes(e.key, span.endKey) < 0);
      const size = mine.reduce((n, e) => n + e.size, 0);
      const scanned = await scanRegionStats(c.rpc, id);
      expect(scanned.liveBytes + scanned.overflowBytes, "counted bytes").toBe(size);
      const key = scanned.suggestedSplitKey;
      if (size < FLOOR || !key) {
        // 内側のキーが無いと言うのは、行が 1 つ以下のときだけ。
        if (!key) expect(mine.length, "no interior key").toBeLessThanOrEqual(1);
        stats.leaves++;
        continue;
      }
      // 勧められたキーで分けたときの、左の子の大きさ。
      const before = (k: Uint8Array) => mine.filter((e) => compareBytes(e.key, k) < 0).reduce((n, e) => n + e.size, 0);
      const left = before(key);
      const share = Math.min(left, size - left) / size;
      const balanced = (k: Uint8Array, slack: number) => {
        const b = before(k);
        return b > 0 && b / size >= MIN_SHARE + slack && b / size <= 1 - MIN_SHARE - slack;
      };
      // どのキーでも 10% を満たせるか (行のキーそのもの)。slot の頭 (か d/ の外のキー) で満たせるか。
      const anyKey = mine.some((e) => balanced(e.key, TOLERANCE));
      const starts = mine.map((e) => {
        const h = decodeDataKeyHeader(e.key);
        return h ? encodeDataSlotPrefix(h.tableId, h.slot16) : e.key;
      });
      const slotStart = starts.some((k) => compareBytes(k, span.startKey) > 0 && balanced(k, TOLERANCE));
      const label = `seed ${seed} region ${id} depth ${depth} size ${size} left ${left}`;
      expect(left, label + ": left child is empty").toBeGreaterThan(0);
      expect(size - left, label + ": right child is empty").toBeGreaterThan(0);
      if (anyKey) expect(share, label + ": a child holds less than 10%").toBeGreaterThanOrEqual(MIN_SHARE - TOLERANCE);
      if (slotStart) expect(isSlotStart(key), label + ": the border is inside a slot").toBe(true);
      stats.minShare = Math.min(stats.minShare, share);
      if (isSlotStart(key)) stats.slotStarts++;
      else stats.midSlot++;
      const { left: l, right: r } = await c.run(c.splitter().splitRegion(id, key));
      stats.splits++;
      queue.push({ id: l.regionId, depth: depth + 1 }, { id: r.regionId, depth: depth + 1 });
    }
    // 割り続けても、世代は限られる。1 つの行が Region のほとんどを占めるときの分 (その行の前後を 1 度ずつ切り離す) を足す。
    const bound = Math.ceil(Math.log(Math.max(total / FLOOR, 1)) / Math.log(1 / (1 - MIN_SHARE))) + 2;
    expect(stats.generations, `seed ${seed}: generations`).toBeLessThanOrEqual(bound);
    // 何も失っていない。
    const kept = c.meta.routes().flatMap((r) => c.storedKeys(r.regionId, r.span)).length;
    expect(kept).toBe(all.filter((e) => !isOverflowKey(e.key)).length);
    return { ...stats, total };
  } finally {
    c.close();
  }
}

describe("分割の境目: どちらの子も 10% 以上を持ち、slot の頭を選び、割り続けても終わる", () => {
  for (const [name, shape] of Object.entries(SHAPES))
    it.each(SEEDS)(`${name} seed %i`, async (seed) => {
      const stats = await splitAll(seed, shape);
      if (process.env.STATS) console.log("split-boundary", name, seed, JSON.stringify(stats));
      if (name === "1 行だけ") expect(stats.splits).toBe(0);
      else expect(stats.splits).toBeGreaterThan(0);
    });
});

describe("nearestBoundary: 境目をどこに置いてよいか (分割に固有の型を持たない)", () => {
  // 表 1 の slot 10・20・30 に 4 行ずつ (1 行 100 バイト) と、その後ろに索引のエントリ 2 つ。
  const marks: BoundaryMark[] = [];
  let before = 0;
  for (const slot of [10, 20, 30])
    for (let pk = 0; pk < 4; pk++) {
      marks.push({ key: encodeDataRowKey(1, slot, [sqlInt(pk)]), before });
      before += 100;
    }
  for (let i = 0; i < 2; i++) {
    marks.push({ key: encodeGlobalIndexKey(1, 1, [sqlInt(i)], [sqlInt(i)]), before });
    before += 100;
  }
  const total = before;

  it("範囲の中の slot の頭のうち、at に最も近いものを選ぶ。位置は、その slot の最初の目印の位置", () => {
    const b = nearestBoundary(marks, { at: total / 2, min: total * 0.1, max: total * 0.9 })!;
    expect(b).toEqual({ key: encodeDataSlotPrefix(1, 30), before: 800, slotStart: true });
    expect(slotStart(b.key)).toBe(true);
  });
  it("範囲の中に slot の頭が無ければ、slot の途中のキーを選ぶ。範囲の中に何も無ければ、最も近いキー", () => {
    // 範囲 210〜390 にあるのは、slot 10 の途中の 300 だけ (slot 20 の頭は 400)。
    expect(nearestBoundary(marks, { at: 250, min: 210, max: 390 })).toMatchObject({ before: 300, slotStart: false });
    // 範囲 201〜299 には候補が無い。最も近いのは 200 と 300 で、先に現れる方。
    expect(nearestBoundary(marks, { at: 250, min: 201, max: 299 })).toMatchObject({ before: 200, slotStart: false });
    expect(nearestBoundary(marks, { at: 390, min: 380, max: 395 })).toMatchObject({ before: 400, slotStart: true });
  });
  it("最初のキー以下の境目 (左が空になる) と、after 以下の境目は選ばない", () => {
    expect(nearestBoundary(marks, { at: 0, min: 0, max: 0 })).toMatchObject({ before: 100, slotStart: false });
    expect(nearestBoundary(marks.slice(0, 1), { at: 0, min: 0, max: total })).toBeNull();
    expect(nearestBoundary([], { at: 0, min: 0, max: 1 })).toBeNull();
    const after = encodeDataSlotPrefix(1, 30);
    // after より後で範囲の中にある slot の頭 (か d/ の外のキー) は、索引のエントリだけ。slot 30 の途中のキーより優先する。
    expect(nearestBoundary(marks, { at: 0, min: 0, max: total, after })).toMatchObject({ before: 1200, slotStart: true });
    expect(nearestBoundary(marks, { at: 0, min: 0, max: 1100, after })).toMatchObject({ before: 800, slotStart: false });
  });
  it("いくつもの境目を順に置ける (前の境目を after に渡す)。d/ の外のキーは、どこでも slot の頭と同じ扱い", () => {
    const borders: Uint8Array[] = [];
    for (const share of [0.25, 0.5, 0.75, 0.95]) {
      const b = nearestBoundary(marks, { at: total * share, min: 0, max: total, after: borders.at(-1) })!;
      expect(b.slotStart).toBe(true);
      borders.push(b.key);
    }
    expect(borders.map((k) => marks.find((m) => compareBytes(m.key, k) >= 0)!.before)).toEqual([400, 800, 1200, 1300]);
  });
});
