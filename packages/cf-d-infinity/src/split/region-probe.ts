// Region の行数・バイト数・分割キーの候補を、ページに分けて数える。
//
// Region は 1 スレッドなので、全ての行を 1 回の同期の走査で読むと、その間は利用者の文が 1 つも進まない (527 MiB で 2 秒、実測)。
// ここでは storageStatsPage を 1 ページずつ呼び、間に他の要求が入れるようにする。状態は呼ぶ側だけが持つ。ページの間も書込は続く
// ので、数は一時点のものではない。使い道は、分割を望むかどうかの判断と分割キーの目安で、数 MiB のずれは構わない。
//
// 使うのは、Region の保守 (望むかどうか)、MetaDO のアラーム (始める直前の確かめ直し)、運用者の splitRegion の既定のキー、regions()。

import type { RegionRpc, RegionSizeSummary } from "../region/region-kernel";
import { MAX_STATS_PAGE_ROWS, type StatsPage, type StatsTable, type StorageStatsSummary } from "../storage/mvcc-store";
import { compareBytes } from "../value";

/** 最初のページの行数。行の大きさが分かるまでは小さく読む。 */
const FIRST_PAGE_ROWS = 256;
/** 1 ページが数える生きた行の大きさの目安。行数の上限 (MAX_STATS_PAGE_ROWS) と合わせて、1 回の呼び出しの時間を抑える。 */
export const STATS_PAGE_BYTES = 4 << 20;

export type RegionStats = RegionSizeSummary & StorageStatsSummary;

export interface ScanOptions {
  /** ページの間に呼ぶ。同じ DO の中から数えるときは、ここで実行を手放して他の要求を通す。 */
  readonly pause?: () => Promise<void>;
}

interface Mark {
  readonly key: Uint8Array;
  /** 区間の始めからこのキーまで (このキーを含む) の生きた行の数とバイト数。 */
  readonly rows: number;
  readonly bytes: number;
}

async function scanTable(rpc: RegionRpc, regionId: string, table: StatsTable, opts: ScanOptions) {
  let rows = 0;
  let bytes = 0;
  let tombstones = 0;
  let limit = FIRST_PAGE_ROWS;
  const marks: Mark[] = [];
  for (let from: Uint8Array | null = null; ; ) {
    const page: StatsPage = await rpc(regionId, "storageStatsPage", table, from, limit);
    for (const c of page.checkpoints) marks.push({ key: c.key, rows: rows + c.rows, bytes: bytes + c.bytes });
    rows += page.rows;
    bytes += page.bytes;
    tombstones += page.tombstones;
    if (!page.next) break;
    from = page.next;
    // 次のページは、これまでの行の平均の大きさから、目安のバイト数に収まる行数にする。
    const average = rows > 0 ? bytes / rows : 0;
    limit = average > 0 ? Math.max(16, Math.min(MAX_STATS_PAGE_ROWS, Math.floor(STATS_PAGE_BYTES / average))) : MAX_STATS_PAGE_ROWS;
    await opts.pause?.();
  }
  return { rows, bytes, tombstones, marks };
}

/**
 * 生きた行の大きさを半分に分けるキーに最も近い目印。分割キー K は右の子に入るので、左の子が空にならないよう、最初の行は選ばない。
 * 行が 1 つ以下なら null (内側のキーがない)。
 */
function middleKey(marks: readonly Mark[], totalBytes: number, startKey: Uint8Array): Uint8Array | null {
  let best: Mark | null = null;
  for (const m of marks) {
    if (m.rows < 2 || compareBytes(m.key, startKey) <= 0) continue;
    if (!best || Math.abs(m.bytes - totalBytes / 2) < Math.abs(best.bytes - totalBytes / 2)) best = m;
  }
  return best ? best.key : null;
}

/** Region の大きさを数える。行の本体が 2 行に満たなければ、TOAST のチャンクの間で分ける。 */
export async function scanRegionStats(rpc: RegionRpc, regionId: string, opts: ScanOptions = {}): Promise<RegionStats> {
  const size = await rpc(regionId, "storageStats");
  const main = await scanTable(rpc, regionId, "latest", opts);
  const overflow = await scanTable(rpc, regionId, "overflow_latest", opts);
  const suggestedSplitKey =
    main.rows >= 2
      ? middleKey(main.marks, main.bytes, size.span.startKey)
      : overflow.rows >= 2
        ? middleKey(overflow.marks, overflow.bytes, size.span.startKey)
        : null;
  return {
    ...size,
    liveRows: main.rows,
    liveBytes: main.bytes,
    overflowChunks: overflow.rows,
    overflowBytes: overflow.bytes,
    tombstones: main.tombstones + overflow.tombstones,
    suggestedSplitKey,
  };
}
