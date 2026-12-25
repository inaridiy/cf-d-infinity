// 決定論的シミュレータ用の仮想 Runtime とシード付き PRNG。
//
// 同じ seed を渡せば、乱数列・UUID・仮想時刻・タイマー発火順序まで完全に再現される。

import type { Clock } from "../../src/hlc";
import type { Runtime } from "../../src/runtime";

/** 32-bit SplitMix で 1 つの seed から独立した初期状態語を作る。 */
function splitmix32(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x9e3779b9) >>> 0;
    let z = state;
    z = Math.imul(z ^ (z >>> 16), 0x85ebca6b) >>> 0;
    z = Math.imul(z ^ (z >>> 13), 0xc2b2ae35) >>> 0;
    return (z ^ (z >>> 16)) >>> 0;
  };
}

function rotl32(x: number, k: number): number {
  return ((x << k) | (x >>> (32 - k))) >>> 0;
}

/** xoshiro128** ベースの決定論的 PRNG。 */
export class SeededRng {
  private s0: number;
  private s1: number;
  private s2: number;
  private s3: number;

  constructor(readonly seed: number) {
    const sm = splitmix32(seed);
    this.s0 = sm();
    this.s1 = sm();
    this.s2 = sm();
    this.s3 = sm();
    if ((this.s0 | this.s1 | this.s2 | this.s3) === 0) {
      this.s0 = 1;
    }
  }

  /** 符号なし 32-bit 整数 [0, 2^32 - 1] を返す。 */
  nextUint32(): number {
    const result = Math.imul(rotl32(Math.imul(this.s1, 5) >>> 0, 7), 9) >>> 0;
    const t = (this.s1 << 9) >>> 0;

    this.s2 ^= this.s0;
    this.s3 ^= this.s1;
    this.s1 ^= this.s2;
    this.s0 ^= this.s3;
    this.s2 ^= t;
    this.s3 = rotl32(this.s3, 11);

    return result >>> 0;
  }

  /** [0, 1) の一様乱数を返す (53-bit 精度)。 */
  nextFloat(): number {
    const hi = this.nextUint32() >>> 5; // 27 bit
    const lo = this.nextUint32() >>> 6; // 26 bit
    return (hi * 67108864 + lo) / 9007199254740992;
  }

  bytes(n: number): Uint8Array {
    const out = new Uint8Array(n);
    for (let i = 0; i < n; i++) out[i] = this.nextUint32() >>> 24;
    return out;
  }

  /** [min, maxExclusive) の整数を返す。 */
  int(min: number, maxExclusive: number): number {
    if (maxExclusive <= min) {
      throw new RangeError(`invalid int range: [${min}, ${maxExclusive})`);
    }
    return min + Math.floor(this.nextFloat() * (maxExclusive - min));
  }

  /** 符号付き 64-bit 整数 [-2^63, 2^63 - 1] を返す。 */
  bigint64(): bigint {
    const hi = BigInt(this.nextUint32());
    const lo = BigInt(this.nextUint32());
    const u = (hi << 32n) | lo;
    return BigInt.asIntN(64, u);
  }

  /** 配列から一様に 1 要素を選ぶ。 */
  pick<T>(items: readonly T[]): T {
    if (items.length === 0) throw new RangeError("cannot pick from empty array");
    return items[this.int(0, items.length)]!;
  }

  /** 確率 p で true を返す。 */
  bool(p = 0.5): boolean {
    return this.nextFloat() < p;
  }

  /** 決定論的な UUID v4 形式の文字列を生成する。 */
  uuid(): string {
    const a = this.nextUint32();
    const b = this.nextUint32();
    const c = this.nextUint32();
    const d = this.nextUint32();
    const hex = (n: number, len: number) => n.toString(16).padStart(len, "0");
    const bHi = (b >>> 16) & 0xffff;
    const bLo = (b & 0x0fff) | 0x4000; // version 4
    const cHi = ((c >>> 16) & 0x3fff) | 0x8000; // variant 10xx
    const cLo = c & 0xffff;
    return `${hex(a, 8)}-${hex(bHi, 4)}-${hex(bLo, 4)}-${hex(cHi, 4)}-${hex(cLo, 4)}${hex(d, 8)}`;
  }
}

interface TimerEntry {
  readonly id: number;
  readonly fireAtMs: number;
  readonly seq: number;
  readonly fn: () => void;
  cancelled: boolean;
}

/** (fireAtMs, seq) 昇順の最小二分ヒープ。同時刻タイマーは登録順 (FIFO) に発火する。 */
class TimerHeap {
  private readonly items: TimerEntry[] = [];

  get size(): number {
    return this.items.length;
  }

  peek(): TimerEntry | undefined {
    return this.items[0];
  }

  push(entry: TimerEntry): void {
    this.items.push(entry);
    this.siftUp(this.items.length - 1);
  }

  pop(): TimerEntry | undefined {
    if (this.items.length === 0) return undefined;
    const top = this.items[0]!;
    const last = this.items.pop()!;
    if (this.items.length > 0) {
      this.items[0] = last;
      this.siftDown(0);
    }
    return top;
  }

  private less(a: TimerEntry, b: TimerEntry): boolean {
    return a.fireAtMs !== b.fireAtMs ? a.fireAtMs < b.fireAtMs : a.seq < b.seq;
  }

  private siftUp(idx: number): void {
    let i = idx;
    while (i > 0) {
      const parent = (i - 1) >>> 1;
      if (!this.less(this.items[i]!, this.items[parent]!)) break;
      const tmp = this.items[i]!;
      this.items[i] = this.items[parent]!;
      this.items[parent] = tmp;
      i = parent;
    }
  }

  private siftDown(idx: number): void {
    let i = idx;
    const n = this.items.length;
    for (;;) {
      const left = i * 2 + 1;
      const right = left + 1;
      let smallest = i;
      if (left < n && this.less(this.items[left]!, this.items[smallest]!)) smallest = left;
      if (right < n && this.less(this.items[right]!, this.items[smallest]!)) smallest = right;
      if (smallest === i) break;
      const tmp = this.items[i]!;
      this.items[i] = this.items[smallest]!;
      this.items[smallest] = tmp;
      i = smallest;
    }
  }
}

/** 仮想 Runtime に連動しつつシャード固有のずれ (clock skew) や逆行を模擬できる時計。 */
export class VirtualClock implements Clock {
  constructor(
    private readonly runtime: VirtualRuntime,
    private offsetMs = 0,
  ) {}

  now(): number {
    return this.runtime.now() + this.offsetMs;
  }

  setOffset(offsetMs: number): void {
    this.offsetMs = offsetMs;
  }

  adjustOffset(deltaMs: number): void {
    this.offsetMs += deltaMs;
  }

  offset(): number {
    return this.offsetMs;
  }
}

export interface VirtualRuntimeOptions {
  /** 仮想時計の初期時刻 (ms)。既定は 1_700_000_000_000。 */
  readonly startMs?: number;
}

async function flushMicrotasks(): Promise<void> {
  // 連鎖した async/await 継続が次の仮想タイマーより先に完了するよう複数ターン流す。
  for (let i = 0; i < 8; i++) {
    await Promise.resolve();
  }
}

/**
 * 決定論的シミュレータ向け Runtime 実装。
 * 実時間・実タイマー・Math.random・crypto.randomUUID を一切使わない。
 */
export class VirtualRuntime implements Runtime {
  readonly rng: SeededRng;
  private currentMs: number;
  private nextTimerId = 1;
  private nextSeq = 0;
  private readonly heap = new TimerHeap();
  private readonly active = new Map<number, TimerEntry>();

  constructor(
    readonly seed: number,
    options: VirtualRuntimeOptions = {},
  ) {
    this.rng = new SeededRng(seed);
    this.currentMs = options.startMs ?? 1_700_000_000_000;
  }

  now(): number {
    return this.currentMs;
  }

  after(ms: number, fn: () => void): number {
    const delay = Number.isFinite(ms) ? Math.max(0, ms) : 0;
    const id = this.nextTimerId++;
    const entry: TimerEntry = {
      id,
      fireAtMs: this.currentMs + delay,
      seq: this.nextSeq++,
      fn,
      cancelled: false,
    };
    this.active.set(id, entry);
    this.heap.push(entry);
    return id;
  }

  cancel(handle: unknown): void {
    if (typeof handle !== "number") return;
    const entry = this.active.get(handle);
    if (entry) {
      entry.cancelled = true;
      this.active.delete(handle);
    }
  }

  random(): number {
    return this.rng.nextFloat();
  }

  randomBytes(n: number): Uint8Array {
    return this.rng.bytes(n);
  }

  uuid(): string {
    return this.rng.uuid();
  }

  /** シャードごとに独立したずれを与えられる仮想 Clock を作る。 */
  makeClock(offsetMs = 0): VirtualClock {
    return new VirtualClock(this, offsetMs);
  }

  /** 取り消されず待機中のタイマー件数を返す。 */
  pendingCount(): number {
    return this.active.size;
  }

  /** 次に発火予定のタイマー時刻 (ms) を返す。待機中がなければ null。 */
  nextFireAt(): number | null {
    this.discardCancelledTop();
    const top = this.heap.peek();
    return top ? top.fireAtMs : null;
  }

  /** 最も早い未発火タイマーを 1 件進めて実行する。キューが空なら false。 */
  async step(): Promise<boolean> {
    this.discardCancelledTop();
    const entry = this.heap.pop();
    if (!entry) return false;
    this.active.delete(entry.id);
    if (entry.fireAtMs > this.currentMs) {
      this.currentMs = entry.fireAtMs;
    }
    entry.fn();
    await flushMicrotasks();
    return true;
  }

  /** targetMs まで仮想時刻を進め、それ以前のタイマーをすべて順序通り発火させる。 */
  async advanceTo(targetMs: number): Promise<number> {
    if (targetMs < this.currentMs) {
      throw new RangeError(
        `VirtualRuntime cannot move backward: target ${targetMs} < current ${this.currentMs}`,
      );
    }
    let fired = 0;
    for (;;) {
      this.discardCancelledTop();
      const top = this.heap.peek();
      if (!top || top.fireAtMs > targetMs) break;
      this.heap.pop();
      this.active.delete(top.id);
      if (top.fireAtMs > this.currentMs) {
        this.currentMs = top.fireAtMs;
      }
      top.fn();
      fired++;
      await flushMicrotasks();
    }
    this.currentMs = targetMs;
    await flushMicrotasks();
    return fired;
  }

  /** deltaMs だけ仮想時刻を進める。 */
  async advanceBy(deltaMs: number): Promise<number> {
    if (deltaMs < 0) {
      throw new RangeError(`VirtualRuntime.advanceBy requires non-negative delta, got ${deltaMs}`);
    }
    return this.advanceTo(this.currentMs + deltaMs);
  }

  /** すべての待機中タイマーを空になるまで実行する (無限ループ防止の上限あり)。 */
  async drain(maxSteps = 100_000): Promise<number> {
    let steps = 0;
    while (await this.step()) {
      steps++;
      if (steps >= maxSteps) {
        throw new Error(`VirtualRuntime.drain exceeded maxSteps (${maxSteps})`);
      }
    }
    return steps;
  }

  private discardCancelledTop(): void {
    while (this.heap.peek()?.cancelled) {
      this.heap.pop();
    }
  }
}
