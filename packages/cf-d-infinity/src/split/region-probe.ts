// Region の行数・バイト数・分割キーの候補を、ページに分けて数える。
//
// Region は 1 スレッドなので、全ての行を 1 回の同期の走査で読むと、その間は利用者の文が 1 つも進まない (527 MiB で 2 秒、実測)。
// ここでは storageStatsPage を 1 ページずつ呼び、間に他の要求が入れるようにする。状態は呼ぶ側だけが持つ。ページの間も書込は続く
// ので、数は一時点のものではない。使い道は、分割を望むかどうかの判断と分割キーの目安で、数 MiB のずれは構わない。
//
// 使うのは、Region の保守 (望むかどうか)、MetaDO のアラーム (始める直前の確かめ直し)、運用者の splitRegion の既定のキー、regions()。

import { decodeDataKeyHeader, encodeDataSlotPrefix } from "../codec/key";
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
 * 目印 m の手前に置ける分割キー。分割キー K は右の子に入る (左は K より小さいキー)。
 *
 * `d/` (行・ローカル索引・TOAST) では、m のある slot の頭 (`d | 表 | slot | 0`) を選ぶ。slot の途中で分けると、その表の走査を
 * Coprocessor に渡せなくなる (行と TOAST のチャンクが別の Region に分かれ得るため。shouldBypassCoprocessor)。slot の頭なら、
 * 行・ローカル索引・TOAST が同じ Region に残る。前の目印が同じ slot にあれば、その頭は前の目印より手前なので、候補にしない。
 * `g/`・`u/`・`f/` のエントリは 1 つずつ独立していて、同じ Region に揃える必要がないので、目印のキーそのものを使う。
 */
function boundaryBefore(prev: Mark, m: Mark): { key: Uint8Array; bytes: number; aligned: boolean } {
  const h = decodeDataKeyHeader(m.key);
  if (!h) return { key: m.key, bytes: prev.bytes, aligned: true };
  const p = decodeDataKeyHeader(prev.key);
  if (p && p.tableId === h.tableId && p.slot16 === h.slot16) return { key: m.key, bytes: prev.bytes, aligned: false };
  return { key: encodeDataSlotPrefix(h.tableId, h.slot16), bytes: prev.bytes, aligned: true };
}

/**
 * 生きた行の大きさを半分に分ける位置に最も近い境目。slot の境 (と `d/` の外のキー) の中から選ぶ。区間の中にそういう境目が
 * 1 つも無いとき (生きた行が全て 1 つの slot にある) だけ、slot の途中の行のキーで分ける。行が 1 つ以下なら null。
 *
 * 目印は 1 ページに 17 個ほどなので、境目までの大きさは、手前の目印までの大きさで見積もる (ずれは目印の間隔まで)。slot の境に
 * 合わせた分だけ、子の大きさは半分から最大で 1 slot 分ずれる。
 */
function middleKey(marks: readonly Mark[], totalBytes: number, startKey: Uint8Array): Uint8Array | null {
  let best: { key: Uint8Array; bytes: number; aligned: boolean } | null = null;
  const half = totalBytes / 2;
  for (let i = 1; i < marks.length; i++) {
    const candidate = boundaryBefore(marks[i - 1]!, marks[i]!);
    if (compareBytes(candidate.key, startKey) <= 0) continue;
    if (
      !best ||
      (candidate.aligned && !best.aligned) ||
      (candidate.aligned === best.aligned && Math.abs(candidate.bytes - half) < Math.abs(best.bytes - half))
    )
      best = candidate;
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
