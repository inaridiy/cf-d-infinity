// 試験用の Region 境界 (軸 B のテーブル隔離キー空間 `d | tableId | slot16 | kind | ...` 向け)。
//
// 表ごとの全キーが連続区間に収まるので、`d/` の先頭バイトで切っても表は分かれない。
// 複数 Region にまたがらせたい表は、その表の区間の中を slot16 で切る。

import {
  compareBytes,
  concatBytes,
  encodeDataSlotPrefix,
  encodeDataTableSpan,
  encodeOverflowChunkKey,
  encodeOverflowSlotSpan,
} from "../../src/codec/key";
import { KEYSPACE_END, KEYSPACE_START, type KeySpan } from "../../src/contracts/phase1";

/** 試験で最初に作る表の tableId。生のキーを使う KV 試験もこの表の slot16 空間に置く。 */
export const SIM_TABLE_ID = 1;

/** 各表の slot16 空間をそれぞれ parts 等分する切れ目。 */
export function tableSlotCuts(tableIds: readonly number[], parts: number): Uint8Array[] {
  const cuts: Uint8Array[] = [];
  for (const t of tableIds) for (let i = 1; i < parts; i++) cuts.push(encodeDataSlotPrefix(t, Math.floor((i * 0x10000) / parts)));
  return cuts;
}

/** 敵対的 mid-slot16 分割境界 3 種 (kind=1 / overflow 先頭 / overflow チャンク途中) を生成する (Q11)。 */
export function adversarialOverflowCuts(tableId: number, slot16: number, blobId?: Uint8Array): Uint8Array[] {
  const bid = blobId ?? new Uint8Array(16);
  return [
    encodeDataSlotPrefix(tableId, slot16, 1),
    encodeOverflowSlotSpan(tableId, slot16).startKey,
    encodeOverflowChunkKey(tableId, slot16, bid, 1),
  ];
}

/** 切れ目で区切った、キー空間全体を覆う連続・互いに素な Region 区間。 */
export function spansFromCuts(cuts: readonly Uint8Array[]): KeySpan[] {
  const sorted = [...cuts].sort(compareBytes);
  const bounds = [KEYSPACE_START, ...sorted, KEYSPACE_END];
  for (let i = 1; i < bounds.length; i++)
    if (compareBytes(bounds[i - 1]!, bounds[i]!) >= 0) throw RangeError("region cuts must be distinct and inside the keyspace");
  return bounds.slice(1).map((endKey, i) => ({ startKey: bounds[i]!, endKey }));
}

/** 表 tableIds をそれぞれ parts 個の Region に分ける区間 (Region 数は 1 + tableIds.length × (parts - 1))。 */
export function tableSlotSpans(parts: number, tableIds: readonly number[] = [SIM_TABLE_ID]): KeySpan[] {
  return spansFromCuts(tableSlotCuts(tableIds, parts));
}

/**
 * 表 SIM_TABLE_ID の区間の中の生のキー (`d | tableId | bytes...`)。先頭のバイトが slot16 の上位バイトに当たるので、
 * tableSlotSpans(n) の下で `simDataKey(b)` は Region `floor(b * n / 256)` に置かれる。
 */
export function simDataKey(...bytes: number[]): Uint8Array {
  return concatBytes([encodeDataTableSpan(SIM_TABLE_ID).startKey, Uint8Array.from(bytes)]);
}
