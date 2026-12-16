// 64-bit Hybrid Logical Clock (HLC) の 8-byte Big-Endian BLOB 表現とクロック実装。
//
// 8-byte Big-Endian BLOB を採用する理由:
// - Cloudflare Durable Objects SQLite は BigInt バインドに対応せず、2^53 を超える
//   INTEGER が JS number 経由で丸められる危険がある。
// - 8 バイト Big-Endian BLOB なら 64 ビット精度を完全に保ちつつ、SQLite の BLOB 比較
//   (memcmp) がそのまま時系列の全順序と一致する。
//
// ビット配置:
//   [上位 48 bit: 物理時刻 (ms, 符号なし, 西暦 10889 年まで)]
//   [下位 16 bit: 論理カウンタ (0..65535)]

import { SqlError } from "./errors";

/** HLC バイト列の固定長 (64 bit = 8 byte)。 */
export const HLC_BYTE_LENGTH = 8;

/** 物理時刻 (ms) の最大値 (2^48 - 1 = 281,474,976,710,655 ms)。 */
export const MAX_PHYSICAL_MS = 0xffff_ffff_ffff;

/** 論理カウンタの最大値 (2^16 - 1 = 65,535)。 */
export const MAX_LOGICAL = 0xffff;

/** 上限時刻 (ceiling) を永続化する際の標準刻み幅 (ms)。 */
export const HLC_CEILING_STEP_MS = 1000;

/**
 * 不確実性窓の標準の幅 (ms)。取引の開始前に OK を返した確定が、開始時刻よりどれだけ先の時刻を持ち得るかの上限。
 *
 * Q2 の条件 5 により、Region 間の物理時計のずれに加えて、HLC が自分の物理時計より先に進む幅も含める。後者は
 * 再起動後に永続化済みの上限から再開する分で、HLC_CEILING_STEP_MS を超えて積み重ならない (HlcClock.commit)。
 * 残りの 1 秒が、Region 間の物理時計のずれとして許す幅になる。
 */
export const DEFAULT_MAX_CLOCK_OFFSET_MS = 2 * HLC_CEILING_STEP_MS;

/** 相手の HLC がローカル物理時刻よりどれだけ先行するのを許すかの標準上限 (10 分)。 */
export const MAX_CLOCK_AHEAD_MS = 10 * 60_000;

const TWO_POW_32 = 0x1_0000_0000;

/** 8 バイト Big-Endian で符号化された HLC。 */
export type HlcBytes = Uint8Array;

/** HLC の構成要素。 */
export interface HlcParts {
  readonly physicalMs: number;
  readonly logical: number;
}

/** 物理時刻の供給源。テストではシャードごとにずれを持つ仮想時計を注入する。 */
export interface Clock {
  now(): number;
}

/** 受信した HLC が許容スキューを超えて先行していたときの誤り。 */
export class ClockSkewError extends SqlError {
  constructor(
    readonly remotePhysicalMs: number,
    readonly localPhysicalMs: number,
    readonly maxAheadMs: number,
  ) {
    super(
      `clock skew exceeded: remote ${remotePhysicalMs}ms is ${remotePhysicalMs - localPhysicalMs}ms ahead of local ${localPhysicalMs}ms (limit ${maxAheadMs}ms)`,
      "CLOCK_SKEW",
    );
    this.name = "ClockSkewError";
  }
}

/** (physicalMs, logical) を 8-byte Big-Endian BLOB に符号化する。 */
export function encodeHlc(physicalMs: number, logical: number): HlcBytes {
  if (!Number.isInteger(physicalMs) || physicalMs < 0 || physicalMs > MAX_PHYSICAL_MS) {
    throw new RangeError(`HLC physicalMs out of 48-bit unsigned range: ${physicalMs}`);
  }
  if (!Number.isInteger(logical) || logical < 0 || logical > MAX_LOGICAL) {
    throw new RangeError(`HLC logical counter out of 16-bit unsigned range: ${logical}`);
  }
  const out = new Uint8Array(HLC_BYTE_LENGTH);
  const hi16 = Math.floor(physicalMs / TWO_POW_32);
  const lo32 = physicalMs >>> 0;
  out[0] = (hi16 >>> 8) & 0xff;
  out[1] = hi16 & 0xff;
  out[2] = (lo32 >>> 24) & 0xff;
  out[3] = (lo32 >>> 16) & 0xff;
  out[4] = (lo32 >>> 8) & 0xff;
  out[5] = lo32 & 0xff;
  out[6] = (logical >>> 8) & 0xff;
  out[7] = logical & 0xff;
  return out;
}

function assertHlcBytes(bytes: Uint8Array, label: string): void {
  if (bytes.length !== HLC_BYTE_LENGTH) {
    throw new RangeError(`${label} must be exactly ${HLC_BYTE_LENGTH} bytes, got ${bytes.length}`);
  }
}

/** 8-byte Big-Endian BLOB の HLC を (physicalMs, logical) に復号する。 */
export function decodeHlc(bytes: HlcBytes): HlcParts {
  assertHlcBytes(bytes, "HLC");
  const hi16 = (bytes[0]! << 8) | bytes[1]!;
  const lo32 = ((bytes[2]! << 24) | (bytes[3]! << 16) | (bytes[4]! << 8) | bytes[5]!) >>> 0;
  const physicalMs = hi16 * TWO_POW_32 + lo32;
  const logical = (bytes[6]! << 8) | bytes[7]!;
  return { physicalMs, logical };
}

/** 2 つの HLC をバイト辞書順 (= 時系列の全順序) で比較する。 */
export function compareHlc(a: HlcBytes, b: HlcBytes): -1 | 0 | 1 {
  assertHlcBytes(a, "HLC a");
  assertHlcBytes(b, "HLC b");
  for (let i = 0; i < HLC_BYTE_LENGTH; i++) {
    const ba = a[i]!;
    const bb = b[i]!;
    if (ba !== bb) return ba < bb ? -1 : 1;
  }
  return 0;
}

/** 最小の HLC (0, 0)。 */
export const hlcZero: HlcBytes = encodeHlc(0, 0);

/** 最大の HLC (2^48 - 1, 65535)。 */
export const hlcMax: HlcBytes = encodeHlc(MAX_PHYSICAL_MS, MAX_LOGICAL);

/** ts より厳密に大きい最小の HLC を返す (排他下限や minCommitTs の計算に使う)。 */
export function nextHlcAfter(ts: HlcBytes): HlcBytes {
  const { physicalMs, logical } = decodeHlc(ts);
  if (logical < MAX_LOGICAL) {
    return encodeHlc(physicalMs, logical + 1);
  }
  if (physicalMs < MAX_PHYSICAL_MS) {
    return encodeHlc(physicalMs + 1, 0);
  }
  throw new RangeError("HLC overflow: cannot advance past hlcMax");
}

/**
 * 時刻 readTs で始めた取引の不確実性窓の上端。論理部の大小は Region 間で比べられないので、物理部にだけ幅を足し、
 * その物理時刻の全ての論理部を含める (Q2 の条件 1)。
 */
export function uncertaintyLimit(readTs: HlcBytes, maxOffsetMs: number): HlcBytes {
  return encodeHlc(Math.min(MAX_PHYSICAL_MS, decodeHlc(readTs).physicalMs + maxOffsetMs), MAX_LOGICAL);
}

/** 8-byte HLC を符号なし 64-bit BigInt に変換する (デバッグ・ログ用)。 */
export function hlcToBigInt(bytes: HlcBytes): bigint {
  const { physicalMs, logical } = decodeHlc(bytes);
  return (BigInt(physicalMs) << 16n) | BigInt(logical);
}

/** 人間が読みやすい形式 ("physicalMs:logical") に整形する。 */
export function formatHlc(bytes: HlcBytes): string {
  const { physicalMs, logical } = decodeHlc(bytes);
  return `${physicalMs}:${logical}`;
}

export interface HlcClockOptions {
  /** 永続ストレージから復元した前回起動時の上限時刻 (ms)。再起動後の逆行を防ぐ。 */
  readonly initialCeilingMs?: number;
  /** 発行時刻が上限に達したとき、新しい上限時刻 (ms) を同期的に永続化するコールバック。 */
  readonly persistCeiling?: (ceilingMs: number) => void;
  /** 上限を進める刻み幅 (ms)。既定は HLC_CEILING_STEP_MS (1000)。 */
  readonly ceilingStepMs?: number;
  /** リモート時刻がローカル物理時刻より先行してよい最大幅 (ms)。既定は MAX_CLOCK_AHEAD_MS (10 分)。 */
  readonly maxClockAheadMs?: number;
  /**
   * 故障スイッチ (Q2 の aheadClock): 上限を、物理時計ではなく最後に発行した時刻から刻み幅だけ先に置く。
   * 上限から再開した時計がさらに先の上限を残すので、再起動のたびに刻み幅ずつ物理時計から離れていく。
   */
  readonly hlcAheadOfWall?: boolean;
}

/**
 * 厳密単調な Hybrid Logical Clock。
 *
 * 上限時刻 (ceiling) の不変条件:
 * - 発行・観測したすべての HLC の physicalMs は永続化済み ceilingMs より厳密に小さい
 *   (上限付近で MAX_PHYSICAL_MS に達した場合を除く)。
 * - 再起動時に保存済み ceilingMs を initialCeilingMs として渡すと、ホスト時計が逆行していても
 *   再起動前に発行されたあらゆる HLC より厳密に大きい値から再開する。
 * - 上限は物理時計 + ceilingStepMs か、発行した時刻の直後の 1 ms のどちらか大きい方に置く。再起動や他の Region の時刻に
 *   押されて物理時計より先を進む間は、余裕を上乗せしない。したがって先行する幅は再起動の回数に依らず、
 *   クラスタで最も進んだ物理時計 + ceilingStepMs 程度に収まる。不確実性窓はこの幅を前提にしている (Q2 の条件 5)。
 */
export class HlcClock {
  private lastPhysical: number;
  private lastLogical: number;
  private ceilingMs: number;
  private readonly persistCeiling?: (ceilingMs: number) => void;
  private readonly ceilingStepMs: number;
  private readonly maxClockAheadMs: number;
  private readonly aheadOfWall: boolean;

  constructor(
    private readonly clock: Clock,
    options: HlcClockOptions = {},
  ) {
    const initialCeiling = options.initialCeilingMs ?? 0;
    if (!Number.isInteger(initialCeiling) || initialCeiling < 0 || initialCeiling > MAX_PHYSICAL_MS) {
      throw new RangeError(`invalid initialCeilingMs: ${initialCeiling}`);
    }
    const step = options.ceilingStepMs ?? HLC_CEILING_STEP_MS;
    if (!Number.isInteger(step) || step <= 0) {
      throw new RangeError(`invalid ceilingStepMs: ${step}`);
    }
    const maxAhead = options.maxClockAheadMs ?? MAX_CLOCK_AHEAD_MS;
    if (!Number.isFinite(maxAhead) || maxAhead < 0) {
      throw new RangeError(`invalid maxClockAheadMs: ${maxAhead}`);
    }

    this.lastPhysical = initialCeiling;
    this.lastLogical = 0;
    this.ceilingMs = initialCeiling;
    this.persistCeiling = options.persistCeiling;
    this.ceilingStepMs = step;
    this.maxClockAheadMs = maxAhead;
    this.aheadOfWall = options.hlcAheadOfWall ?? false;
  }

  /** 最後に発行または観測した HLC の写しを返す (時計は進めない)。 */
  current(): HlcBytes {
    return encodeHlc(this.lastPhysical, this.lastLogical);
  }

  /** 現在永続化されている上限時刻 (ms) を返す。 */
  ceiling(): number {
    return this.ceilingMs;
  }

  /**
   * 厳密に単調増加する新しい HLC を発行する。
   * 発行後の physicalMs が現在の上限以上になる場合、返す前に新しい上限を永続化する。
   */
  issue(): HlcBytes {
    const pt = this.readPhysicalMs();
    let nextPhysical: number;
    let nextLogical: number;

    if (pt > this.lastPhysical) {
      nextPhysical = pt;
      nextLogical = 0;
    } else {
      nextPhysical = this.lastPhysical;
      nextLogical = this.lastLogical + 1;
      if (nextLogical > MAX_LOGICAL) {
        nextPhysical += 1;
        nextLogical = 0;
      }
    }

    return this.commit(nextPhysical, nextLogical, pt);
  }

  /**
   * 他のノード・取引から受け取った HLC を観測し、
   * 前回のローカル HLC と相手 HLC の両方より厳密に大きい HLC を返す。
   * 未決定の要求では相手の物理時刻が基準 (max(pt, lastPhysical)) より maxClockAheadMs を超えて先行している場合に拒否する。
   * 不可逆決定後の因果伝播 (2PC finalize / Split の clockFloor 継承) では `allowSkew: true` または `witnessCommitted` を使う。
   */
  observe(remote: HlcBytes, opts?: { allowSkew?: boolean }): HlcBytes {
    const r = decodeHlc(remote);
    const pt = this.readPhysicalMs();

    // ローカルが既に到達済みの lastPhysical 以下なら誤爆させず、
    // 物理時計 pt から maxClockAheadMs を超えて前方へ押し上げる未決定要求のみ拒否する。
    if (!opts?.allowSkew && r.physicalMs > this.lastPhysical && r.physicalMs - pt > this.maxClockAheadMs) {
      throw new ClockSkewError(r.physicalMs, pt, this.maxClockAheadMs);
    }

    let nextPhysical = Math.max(this.lastPhysical, r.physicalMs, pt);
    let nextLogical: number;

    if (nextPhysical === this.lastPhysical && nextPhysical === r.physicalMs) {
      nextLogical = Math.max(this.lastLogical, r.logical) + 1;
    } else if (nextPhysical === this.lastPhysical) {
      nextLogical = this.lastLogical + 1;
    } else if (nextPhysical === r.physicalMs) {
      nextLogical = r.logical + 1;
    } else {
      nextLogical = 0;
    }

    if (nextLogical > MAX_LOGICAL) {
      nextPhysical += 1;
      nextLogical = 0;
    }

    // 論理カウンタ繰り上がりで許容スキューを超えた場合も、未決定要求では拒否する。
    if (!opts?.allowSkew && nextPhysical > this.lastPhysical && nextPhysical - pt > this.maxClockAheadMs) {
      throw new ClockSkewError(nextPhysical, pt, this.maxClockAheadMs);
    }

    return this.commit(nextPhysical, nextLogical, pt);
  }

  /**
   * 不可逆決定済みの時刻 (2PC finalize の commitTs や Split 切替時の親 clockFloor) を無条件に吸収する。
   * 三角不等式によるスキュー拒否で確定済み書込の適用を妨げないための専用入口。
   */
  witnessCommitted(remote: HlcBytes): HlcBytes {
    return this.observe(remote, { allowSkew: true });
  }

  private readPhysicalMs(): number {
    const raw = this.clock.now();
    if (!Number.isFinite(raw)) {
      throw new RangeError(`clock returned non-finite time: ${raw}`);
    }
    const ms = Math.floor(raw);
    if (ms < 0) return 0;
    if (ms > MAX_PHYSICAL_MS) {
      throw new RangeError(`clock physical time exceeds 48-bit limit: ${ms}`);
    }
    return ms;
  }

  private commit(nextPhysical: number, nextLogical: number, pt: number): HlcBytes {
    if (nextPhysical > MAX_PHYSICAL_MS) {
      throw new RangeError(`HLC physical time overflow: ${nextPhysical}`);
    }
    // 永続化コールバックが失敗しても内部状態が先行しないよう、先に上限を進める。
    if (nextPhysical >= this.ceilingMs) {
      // 物理時計どおりに進む間は、刻み幅ごとに 1 回の永続化で済む。
      const ahead = this.aheadOfWall ? nextPhysical + this.ceilingStepMs : pt + this.ceilingStepMs;
      const nextCeiling = Math.min(MAX_PHYSICAL_MS, Math.max(nextPhysical + 1, ahead));
      if (nextCeiling > this.ceilingMs) {
        this.persistCeiling?.(nextCeiling);
        this.ceilingMs = nextCeiling;
      }
    }
    this.lastPhysical = nextPhysical;
    this.lastLogical = nextLogical;
    return encodeHlc(nextPhysical, nextLogical);
  }
}
