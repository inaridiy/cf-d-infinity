// 8-byte Big-Endian BLOB HLC の単体・境界・再起動復元・SQLite BLOB 比較検証。

import { describe, expect, it } from "vitest";
import {
  ClockSkewError,
  HLC_BYTE_LENGTH,
  HLC_CEILING_STEP_MS,
  HlcClock,
  MAX_CLOCK_AHEAD_MS,
  MAX_LOGICAL,
  MAX_PHYSICAL_MS,
  compareHlc,
  decodeHlc,
  encodeHlc,
  formatHlc,
  hlcMax,
  hlcToBigInt,
  hlcZero,
  nextHlcAfter,
  uncertaintyLimit,
} from "../src/hlc";
import { sqlBlob, sqlInt } from "../src/value";
import { SqliteOracle } from "./oracle/sqlite-oracle";
import { SeededRng, VirtualRuntime } from "./sim/virtual-runtime";

describe("HLC 8B BE BLOB codec", () => {
  it("roundtrips boundary values and rejects invalid ranges", () => {
    const cases: [number, number][] = [
      [0, 0],
      [0, 1],
      [0, MAX_LOGICAL],
      [1, 0],
      [0xffff_ffff, 0],
      [0x1_0000_0000, 12345],
      [1_700_000_000_000, 42],
      [MAX_PHYSICAL_MS, 0],
      [MAX_PHYSICAL_MS, MAX_LOGICAL],
    ];
    for (const [ms, log] of cases) {
      const encoded = encodeHlc(ms, log);
      expect(encoded.length).toBe(HLC_BYTE_LENGTH);
      expect(decodeHlc(encoded)).toEqual({ physicalMs: ms, logical: log });
      expect(hlcToBigInt(encoded)).toBe((BigInt(ms) << 16n) | BigInt(log));
      expect(formatHlc(encoded)).toBe(`${ms}:${log}`);
    }

    expect(compareHlc(hlcZero, encodeHlc(0, 0))).toBe(0);
    expect(compareHlc(hlcMax, encodeHlc(MAX_PHYSICAL_MS, MAX_LOGICAL))).toBe(0);

    expect(() => encodeHlc(-1, 0)).toThrow(RangeError);
    expect(() => encodeHlc(MAX_PHYSICAL_MS + 1, 0)).toThrow(RangeError);
    expect(() => encodeHlc(1.5, 0)).toThrow(RangeError);
    expect(() => encodeHlc(0, -1)).toThrow(RangeError);
    expect(() => encodeHlc(0, MAX_LOGICAL + 1)).toThrow(RangeError);
    expect(() => decodeHlc(new Uint8Array(7))).toThrow(RangeError);
    expect(() => compareHlc(new Uint8Array(8), new Uint8Array(9))).toThrow(RangeError);
  });

  it("advances cleanly with nextHlcAfter including 16-bit logical rollover", () => {
    expect(decodeHlc(nextHlcAfter(hlcZero))).toEqual({ physicalMs: 0, logical: 1 });
    expect(decodeHlc(nextHlcAfter(encodeHlc(100, 65534)))).toEqual({ physicalMs: 100, logical: 65535 });
    expect(decodeHlc(nextHlcAfter(encodeHlc(100, 65535)))).toEqual({ physicalMs: 101, logical: 0 });
    expect(decodeHlc(nextHlcAfter(encodeHlc(0xffff_ffff, 65535)))).toEqual({
      physicalMs: 0x1_0000_0000,
      logical: 0,
    });
    expect(() => nextHlcAfter(hlcMax)).toThrow(RangeError);
  });

  it("matches SQLite BLOB ORDER BY lexicographic order across 500 random HLCs", () => {
    const rng = new SeededRng(20261215);
    const oracle = new SqliteOracle();
    try {
      oracle.exec("CREATE TABLE hlc_order (id INTEGER PRIMARY KEY, ts BLOB NOT NULL)");
      const items: { id: bigint; physicalMs: number; logical: number; bytes: Uint8Array }[] = [
        { id: 0n, physicalMs: 0, logical: 0, bytes: hlcZero },
        { id: 1n, physicalMs: 0, logical: 1, bytes: encodeHlc(0, 1) },
        { id: 2n, physicalMs: 0xffff_ffff, logical: 65535, bytes: encodeHlc(0xffff_ffff, 65535) },
        { id: 3n, physicalMs: 0x1_0000_0000, logical: 0, bytes: encodeHlc(0x1_0000_0000, 0) },
        { id: 4n, physicalMs: MAX_PHYSICAL_MS, logical: MAX_LOGICAL, bytes: hlcMax },
      ];
      for (let i = 5; i < 500; i++) {
        // 48-bit physicalMs と 16-bit logical を広範囲から生成する
        const hi16 = rng.int(0, 0x10000);
        const lo32 = rng.nextUint32();
        const physicalMs = hi16 * 0x1_0000_0000 + lo32;
        const logical = rng.int(0, 0x10000);
        items.push({ id: BigInt(i), physicalMs, logical, bytes: encodeHlc(physicalMs, logical) });
      }

      for (const it of items) {
        oracle.run("INSERT INTO hlc_order VALUES (?, ?)", [sqlInt(it.id), sqlBlob(it.bytes)]);
      }

      const sortedBySqlite = oracle.query("SELECT id, ts FROM hlc_order ORDER BY ts ASC, id ASC").rows;
      const expectedSorted = [...items].sort((a, b) => {
        if (a.physicalMs !== b.physicalMs) return a.physicalMs < b.physicalMs ? -1 : 1;
        if (a.logical !== b.logical) return a.logical < b.logical ? -1 : 1;
        return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
      });

      expect(sortedBySqlite.length).toBe(expectedSorted.length);
      for (let i = 0; i < expectedSorted.length; i++) {
        const row = sortedBySqlite[i]!;
        expect(row[0]).toEqual(sqlInt(expectedSorted[i]!.id));
        if (i > 0) {
          const prev = expectedSorted[i - 1]!.bytes;
          const cur = expectedSorted[i]!.bytes;
          expect(compareHlc(prev, cur)).toBeLessThanOrEqual(0);
        }
      }
    } finally {
      oracle.close();
    }
  });
});

describe("HlcClock", () => {
  it("stays strictly monotonic under advancing, frozen, and backward wall clocks", async () => {
    const rt = new VirtualRuntime(101, { startMs: 100_000 });
    const clock = rt.makeClock(0);
    const hlc = new HlcClock(clock);

    const t1 = hlc.issue();
    expect(decodeHlc(t1)).toEqual({ physicalMs: 100_000, logical: 0 });

    // 同一 ms での連続発行は論理カウンタを増やす
    const t2 = hlc.issue();
    expect(decodeHlc(t2)).toEqual({ physicalMs: 100_000, logical: 1 });
    expect(compareHlc(t1, t2)).toBe(-1);

    // ホスト時計が逆行しても単調増加を保つ
    clock.setOffset(-50_000);
    const t3 = hlc.issue();
    expect(decodeHlc(t3)).toEqual({ physicalMs: 100_000, logical: 2 });
    expect(compareHlc(t2, t3)).toBe(-1);

    // 物理時計が追いついて追い越すと論理カウンタが 0 に戻る
    clock.setOffset(0);
    await rt.advanceBy(5);
    const t4 = hlc.issue();
    expect(decodeHlc(t4)).toEqual({ physicalMs: 100_005, logical: 0 });
    expect(compareHlc(t3, t4)).toBe(-1);
  });

  it("handles 16-bit logical counter rollover on a frozen clock", () => {
    let now = 50_000;
    const hlc = new HlcClock({ now: () => now });
    let prev = hlc.issue();
    expect(decodeHlc(prev)).toEqual({ physicalMs: 50_000, logical: 0 });

    // 65536 回連続発行すると physicalMs が 50_001, logical が 0 へ繰り上がる
    for (let i = 0; i < MAX_LOGICAL + 1; i++) {
      const next = hlc.issue();
      expect(compareHlc(prev, next)).toBe(-1);
      prev = next;
    }
    expect(decodeHlc(prev)).toEqual({ physicalMs: 50_001, logical: 0 });
  });

  it("preserves causality on observe() and rejects excessive remote clock skew without mutating state", () => {
    const rt = new VirtualRuntime(202, { startMs: 200_000 });
    const hlc = new HlcClock(rt.makeClock(0));

    const t1 = hlc.issue();
    expect(decodeHlc(t1)).toEqual({ physicalMs: 200_000, logical: 0 });

    // 許容範囲内 (5 分先行) のリモート時刻を観測する
    const remoteAhead = encodeHlc(200_000 + 5 * 60_000, 17);
    const t2 = hlc.observe(remoteAhead);
    expect(compareHlc(t1, t2)).toBe(-1);
    expect(compareHlc(remoteAhead, t2)).toBe(-1);
    expect(decodeHlc(t2)).toEqual({ physicalMs: 500_000, logical: 18 });

    // 同じリモート時刻を再観測しても厳密単調
    const t3 = hlc.observe(remoteAhead);
    expect(compareHlc(t2, t3)).toBe(-1);
    expect(decodeHlc(t3)).toEqual({ physicalMs: 500_000, logical: 19 });

    // 過去の時刻を観測しても厳密単調
    const remotePast = encodeHlc(100_000, 999);
    const t4 = hlc.observe(remotePast);
    expect(compareHlc(t3, t4)).toBe(-1);
    expect(decodeHlc(t4)).toEqual({ physicalMs: 500_000, logical: 20 });

    // MAX_CLOCK_AHEAD_MS を 1ms 超えるリモート時刻は拒否され、内部状態は変わらない
    const ceilingBefore = hlc.ceiling();
    const currentBefore = hlc.current();
    const tooFar = encodeHlc(200_000 + MAX_CLOCK_AHEAD_MS + 1, 0);
    expect(() => hlc.observe(tooFar)).toThrow(ClockSkewError);
    expect(hlc.ceiling()).toBe(ceilingBefore);
    expect(compareHlc(hlc.current(), currentBefore)).toBe(0);

    // ちょうど境界 (MAX_CLOCK_AHEAD_MS) だが logical=65535 で繰り上がると超える場合も拒否
    const rolloverTooFar = encodeHlc(200_000 + MAX_CLOCK_AHEAD_MS, MAX_LOGICAL);
    expect(() => hlc.observe(rolloverTooFar)).toThrow(ClockSkewError);
    expect(compareHlc(hlc.current(), currentBefore)).toBe(0);
  });

  it("persists ceiling before issuing and recovers monotonically across crash + backward clock jump", async () => {
    const rt = new VirtualRuntime(303, { startMs: 1_000_000 });
    const clock = rt.makeClock(0);
    const persisted: number[] = [];

    const hlc1 = new HlcClock(clock, {
      persistCeiling: (c) => persisted.push(c),
    });

    const a1 = hlc1.issue();
    expect(decodeHlc(a1)).toEqual({ physicalMs: 1_000_000, logical: 0 });
    expect(persisted).toEqual([1_000_000 + HLC_CEILING_STEP_MS]);

    // 上限内 (999ms 経過) では永続化を追加実行しない
    await rt.advanceBy(HLC_CEILING_STEP_MS - 1);
    const a2 = hlc1.issue();
    expect(decodeHlc(a2)).toEqual({ physicalMs: 1_000_999, logical: 0 });
    expect(persisted.length).toBe(1);

    // 上限に到達した瞬間 (+1ms) に新しい上限を永続化する
    await rt.advanceBy(1);
    const a3 = hlc1.issue();
    expect(decodeHlc(a3)).toEqual({ physicalMs: 1_001_000, logical: 0 });
    expect(persisted).toEqual([1_001_000, 1_002_000]);

    // 再起動を模擬: ホスト時計が大きく逆行 (-30 秒) していても、保存済み ceiling から再開すれば単調性を保つ
    const savedCeiling = persisted[persisted.length - 1]!;
    clock.setOffset(-30_000);
    const hlc2 = new HlcClock(clock, {
      initialCeilingMs: savedCeiling,
      persistCeiling: (c) => persisted.push(c),
    });

    const b1 = hlc2.issue();
    expect(compareHlc(a3, b1)).toBe(-1);
    expect(decodeHlc(b1)).toEqual({ physicalMs: savedCeiling, logical: 1 });
    // 物理時計より先を進む間は、上限を発行した時刻の直後までしか進めない。
    expect(persisted[persisted.length - 1]).toBe(savedCeiling + 1);

    // 永続化コールバックが失敗した場合、HLC の内部状態は進まない
    const failingHlc = new HlcClock(clock, {
      initialCeilingMs: 2_000_000,
      persistCeiling: () => {
        throw new Error("disk full");
      },
    });
    expect(() => failingHlc.issue()).toThrow("disk full");
    expect(decodeHlc(failingHlc.current())).toEqual({ physicalMs: 2_000_000, logical: 0 });
    expect(failingHlc.ceiling()).toBe(2_000_000);
  });

  it("再起動と他の Region の時刻に押されても、先行する幅は積み重ならず、単調性と 1 秒に 1 回の永続化を保つ", async () => {
    for (const hlcAheadOfWall of [false, true]) {
      const rt = new VirtualRuntime(505, { startMs: 1_000_000 });
      const clock = rt.makeClock(0);
      let ceiling = 0,
        writes = 0;
      const boot = () =>
        new HlcClock(clock, {
          hlcAheadOfWall,
          initialCeilingMs: ceiling,
          persistCeiling: (c) => {
            expect(c).toBeGreaterThan(ceiling);
            ceiling = c;
            writes++;
          },
        });
      // 2 つの時計が交互に再起動し、互いの時刻を受け取る。
      let last = boot().issue();
      for (let i = 0; i < 100; i++) {
        const next = boot().observe(last);
        expect(compareHlc(last, next)).toBe(-1);
        expect(decodeHlc(next).physicalMs).toBeLessThan(ceiling);
        last = next;
      }
      const ahead = decodeHlc(last).physicalMs - clock.now();
      if (hlcAheadOfWall) expect(ahead).toBeGreaterThan(50 * HLC_CEILING_STEP_MS);
      else expect(ahead).toBeLessThanOrEqual(HLC_CEILING_STEP_MS + 100);

      // 物理時計が追いつけば、10 秒間に何回発行しても永続化は 1 秒に 1 回で済む。
      await rt.advanceBy(ahead + HLC_CEILING_STEP_MS);
      const steady = boot();
      writes = 0;
      for (let i = 0; i < 1000; i++) {
        steady.issue();
        await rt.advanceBy(10);
      }
      expect(writes).toBeLessThanOrEqual(11);
    }
  });

  it("不確実性窓の上端は、物理部に幅を足し、論理部を最大にする", () => {
    expect(decodeHlc(uncertaintyLimit(encodeHlc(5_000, 7), 250))).toEqual({ physicalMs: 5_250, logical: MAX_LOGICAL });
    expect(uncertaintyLimit(encodeHlc(MAX_PHYSICAL_MS - 1, 0), 250)).toEqual(hlcMax);
  });

  it("allows irreversible committed timestamps via witnessCommitted even past maxClockAheadMs, and uses max(pt, lastPhysical) as skew baseline", () => {
    const rt = new VirtualRuntime(404, { startMs: 1_000_000 });
    const clock = rt.makeClock(0);
    const hlc = new HlcClock(clock, { maxClockAheadMs: 10_000 });

    // 未決定要求 (observe) は +11s の先行時計を拒否する
    const farAhead = encodeHlc(1_011_000, 3);
    expect(() => hlc.observe(farAhead)).toThrow(ClockSkewError);

    // 不可逆決定済み時刻 (2PC finalize / Split clockFloor) は witnessCommitted で必ず吸収する
    const witnessed = hlc.witnessCommitted(farAhead);
    expect(compareHlc(farAhead, witnessed)).toBe(-1);
    expect(decodeHlc(witnessed)).toEqual({ physicalMs: 1_011_000, logical: 4 });

    // 物理時計が後ろに残っていても、既に到達済みの lastPhysical (1_011_000) を基準とするため
    // lastPhysical 以下の未決定 observe で誤爆しない
    const belowLast = encodeHlc(1_010_500, 0);
    const next = hlc.observe(belowLast);
    expect(compareHlc(witnessed, next)).toBe(-1);
  });
});
