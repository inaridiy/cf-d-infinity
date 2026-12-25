// 自動 Split の「いつ」を決める値と条件 (Q3b)。Region の保守と MetaDO のアラームが、同じ条件を同じ関数で確かめる。
//
// Region が分割を望むのは、3 つとも満たすときだけ:
//   1. 物理の大きさ (databaseBytes) が閾値 T 以上。行を読まずに分かるので、これを入口にする。
//   2. 生きた行 (liveBytes + overflowBytes) が下限 F 以上。databaseBytes は、流し終えた WAL・旧版・墓標で、生きた行の 2 倍を
//      超えることがある (実測 1.3〜2.8 倍)。大きさだけで決めると、履歴で大きく見える Region が 1 行ずつになるまで割れる
//      (q3b_red_trigger_on_total_only)。
//   3. 内側に分割キーがある。
// 子の生きた行は親の半分 + 1 行以下なので、F > T / 2 + 1 行なら、親の生きた行が T 未満だった子は、育つまで F に届かない。

import { MAX_REGION_COMMIT_BYTES } from "../storage/backend";

/** 既定の閾値 (256 MiB)。1 回の分割が運ぶ生きた行は 190 MiB ほどまでで、要求の数は 800 ほどに収まる。 */
export const DEFAULT_SPLIT_THRESHOLD_BYTES = 256 << 20;
/** 設定できる最小の閾値。これより小さいと、1 つの確定で子がすぐ閾値を超える。 */
export const MIN_SPLIT_THRESHOLD_BYTES = 1 << 20;
/**
 * 設定できる最大の閾値 (2 GiB)。分割は 1 回のアラームの実行の中で終える。生きた行 1 MiB につき、RPC と R2 の要求が合わせて
 * 4.2 回ほど要る (実測)。1 回の実行の要求の上限 (既定 10,000) に収まるのは、生きた行 2 GiB ほどまで (文書化した資源上限)。
 */
export const MAX_SPLIT_THRESHOLD_BYTES = 2 * 1024 * 1024 * 1024;

/** 失敗した試行の後の待ち。3 回目の失敗で冷却に入る。 */
export const SPLIT_RETRY_DELAYS_MS: readonly number[] = [30_000, 120_000];
/** 冷却が明けるまでに、1 つの Region で書き出しを捨ててよい回数。失敗・調整役の消失・DDL への譲りを区別せずに数える。 */
export const SPLIT_MAX_TRIES = SPLIT_RETRY_DELAYS_MS.length + 1;
/** 冷却の長さ。明ければ MetaDO が自分で数え直してやり直す。 */
export const SPLIT_COOLDOWN_MS = 3_600_000;
/** DDL の予約中・DDL が待っている間は始めない。その間の見直しの間隔 (費用が無いので、試行には数えない)。 */
export const SPLIT_BLOCKED_RECHECK_MS = 10_000;
/** 「DDL が待っている」という印の寿命。DDL は長くても 250 ms おきに取り直すので、取り直しが止まれば印は消える。 */
export const DDL_WAITING_TTL_MS = 2_000;

/** やり直しの間隔。本番は既定のまま使う。試験は、短い仮想の時間の中でやり直しと冷却を見るために縮める。 */
export interface SplitTiming {
  readonly retryDelaysMs?: readonly number[];
  readonly cooldownMs?: number;
  readonly blockedRecheckMs?: number;
  readonly ddlWaitingTtlMs?: number;
}

/** Region が大きさを調べ直すのは、前に調べたときから T / 4 育ったときか、この時間が過ぎたとき。 */
export const SPLIT_PROBE_INTERVAL_MS = 3_600_000;

/** 生きた行の下限。T / 2 に、1 つの確定の上限 (16 MiB) を足す。小さい閾値 (試験) では T / 8 まで。 */
export function splitLiveFloor(thresholdBytes: number): number {
  return Math.floor(thresholdBytes / 2) + Math.min(MAX_REGION_COMMIT_BYTES, Math.floor(thresholdBytes / 8));
}

/** 設定の値を確かめる。0 は自動 Split を止める。壊れた値は黙って既定に戻さずに断る。 */
export function checkSplitThreshold(bytes: number, name = "split threshold"): number {
  if (bytes === 0) return 0;
  if (!Number.isSafeInteger(bytes) || bytes < MIN_SPLIT_THRESHOLD_BYTES || bytes > MAX_SPLIT_THRESHOLD_BYTES)
    throw new RangeError(
      `${name} must be 0 (off) or an integer from ${MIN_SPLIT_THRESHOLD_BYTES} to ${MAX_SPLIT_THRESHOLD_BYTES} ` +
        `(one alarm run can split about 2 GiB of live rows): ${bytes}`,
    );
  return bytes;
}

export interface SplitPolicyFaults {
  /** Q3b: 生きた行の下限を見ず、物理の大きさだけで望み、始める。 */
  wishOnTotalOnly?: boolean;
}

/** 条件に使う大きさ。 */
export interface SplitSize {
  readonly databaseBytes: number | null;
  readonly liveBytes: number;
  readonly overflowBytes: number;
  readonly suggestedSplitKey: Uint8Array | null;
}

/** 分割しない理由。分割してよければ null。 */
export function splitRefusal(size: SplitSize, thresholdBytes: number, faults: SplitPolicyFaults = {}): string | null {
  if (thresholdBytes <= 0) return "automatic split is off";
  if (size.databaseBytes === null || size.databaseBytes < thresholdBytes) return "below the threshold";
  if (!size.suggestedSplitKey) return "no interior split key";
  if (!faults.wishOnTotalOnly && size.liveBytes + size.overflowBytes < splitLiveFloor(thresholdBytes))
    return "mostly history: live rows are below the floor";
  return null;
}

/** 待っている DDL に譲って中止した Split。呼んだ側は取り直せる。 */
export class SplitYieldError extends Error {
  constructor(readonly regionId: string) {
    super(`split of region ${regionId} yielded to a waiting schema change; retry`);
    this.name = "SplitYieldError";
  }
}
