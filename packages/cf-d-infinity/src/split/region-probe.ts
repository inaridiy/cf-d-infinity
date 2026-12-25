// Region の行数・バイト数・分割キーの候補を、ページに分けて数える。
//
// Region は 1 スレッドなので、全ての行を 1 回の同期の走査で読むと、その間は利用者の文が 1 つも進まない (527 MiB で 2 秒、実測)。
// ここでは storageStatsPage を 1 ページずつ呼び、間に他の要求が入れるようにする。状態は呼ぶ側だけが持つ。ページの間も書込は続く
// ので、数は一時点のものではない。使い道は、分割を望むかどうかの判断と分割キーの目安で、数 MiB のずれは構わない。
//
// 使うのは、Region の保守 (望むかどうか)、MetaDO のアラーム (始める直前の確かめ直し)、運用者の splitRegion の既定のキー、regions()。

import { decodeDataKeyHeader, encodeDataSlotPrefix } from "../codec/key";
import type { RegionRpc, RegionSizeSummary } from "../region/region-kernel";
import { nearestBoundary, type BoundaryMark } from "./boundary";
import { SPLIT_MIN_CHILD_SHARE, type SplitPolicyFaults } from "./split-policy";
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
  readonly faults?: SplitPolicyFaults;
}

async function scanTable(rpc: RegionRpc, regionId: string, table: StatsTable, opts: ScanOptions) {
  let rows = 0;
  let bytes = 0;
  let tombstones = 0;
  let limit = FIRST_PAGE_ROWS;
  const marks: BoundaryMark[] = [];
  for (let from: Uint8Array | null = null; ; ) {
    const page: StatsPage = await rpc(regionId, "storageStatsPage", table, from, limit);
    for (const c of page.checkpoints) marks.push({ key: c.key, before: bytes + c.before });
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

/** 目印の列の中で、key より前にある大きさの見積もり: key 以上の最初の目印の位置 (無ければ全体)。 */
function sizeBefore(marks: readonly BoundaryMark[], total: number, key: Uint8Array): number {
  let lo = 0;
  let hi = marks.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (compareBytes(marks[mid]!.key, key) < 0) lo = mid + 1;
    else hi = mid;
  }
  return lo < marks.length ? marks[lo]!.before : total;
}

type Scan = Awaited<ReturnType<typeof scanTable>>;
/**
 * 行の本体 (latest) と TOAST のチャンク (overflow_latest) の目印を、キーの順に 1 本にまとめる。どちらも `d | 表 | slot` の下に
 * あるので、1 つの slot の行とチャンクは隣り合う。位置は、行とチャンクを合わせた大きさで測る。行の本体だけで測ると、大きさの
 * ほとんどが TOAST にある Region を、小さい行の真ん中で割り続ける (片方の子に TOAST が全て残る)。
 */
function mergedMarks(main: Scan, overflow: Scan): BoundaryMark[] {
  return [
    ...main.marks.map((m) => ({ key: m.key, before: m.before + sizeBefore(overflow.marks, overflow.bytes, m.key) })),
    ...overflow.marks.map((m) => ({ key: m.key, before: m.before + sizeBefore(main.marks, main.bytes, m.key) })),
  ].sort((a, b) => compareBytes(a.key, b.key));
}

/** Region の大きさを数え、分割キーを勧める。生きたエントリ (行と TOAST のチャンク) が 1 つ以下なら、内側のキーは無い。 */
export async function scanRegionStats(rpc: RegionRpc, regionId: string, opts: ScanOptions = {}): Promise<RegionStats> {
  const size = await rpc(regionId, "storageStats");
  const main = await scanTable(rpc, regionId, "latest", opts);
  const overflow = await scanTable(rpc, regionId, "overflow_latest", opts);
  // 分割キー。どちらの子も生きた大きさの SPLIT_MIN_CHILD_SHARE 以上を持つ範囲で、半分に最も近い slot の頭を選ぶ。
  const total = main.bytes + overflow.bytes;
  const marks = mergedMarks(main, overflow);
  const first = marks[0];
  let suggestedSplitKey: Uint8Array | null;
  if (opts.faults?.splitAtFirstKey && first) {
    // 故障スイッチ: 最初のキーのある slot の頭で分ける。左の子が空になり、右の子が親の全てを持つ。
    const h = decodeDataKeyHeader(first.key);
    const edge = h ? encodeDataSlotPrefix(h.tableId, h.slot16) : first.key;
    suggestedSplitKey = compareBytes(edge, size.span.startKey) > 0 ? edge : compareBytes(first.key, size.span.startKey) > 0 ? first.key : null;
  } else
    suggestedSplitKey =
      nearestBoundary(marks, {
        at: total / 2,
        min: total * SPLIT_MIN_CHILD_SHARE,
        max: total * (1 - SPLIT_MIN_CHILD_SHARE),
        after: size.span.startKey,
      })?.key ?? null;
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
