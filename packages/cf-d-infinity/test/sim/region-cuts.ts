// 試験用の Region 境界 (軸 B のテーブル隔離キー空間 `d | tableId | slot16 | kind | ...` 向け)。
//
// 表ごとの全キーが連続区間に収まるので、`d/` の先頭バイトで切っても表は分かれない。
// 複数 Region にまたがらせたい表は、その表の区間の中を slot16 で切る。

import {
  HASH_SLOTS,
  KEY_PREFIX_DATA,
  compareBytes,
  concatBytes,
  encodeDataSlotPrefix,
  encodeDataTableSpan,
  encodeOverflowChunkKey,
  nextKeyAfter,
} from "../../src/codec/key";
import { isSlotStart } from "../../src/split/boundary";
import { KEYSPACE_END, KEYSPACE_START, type KeySpan } from "../../src/contracts/phase1";

/** 試験で最初に作る表の tableId。生のキーを使う KV 試験もこの表の slot16 空間に置く。 */
export const SIM_TABLE_ID = 1;

/** 各表の slot16 空間をそれぞれ parts 等分する切れ目。 */
export function tableSlotCuts(tableIds: readonly number[], parts: number): Uint8Array[] {
  const cuts: Uint8Array[] = [];
  for (const t of tableIds) for (let i = 1; i < parts; i++) cuts.push(encodeDataSlotPrefix(t, Math.floor((i * HASH_SLOTS) / parts)));
  return cuts;
}

/**
 * 行の中を指すキー 3 種: 行とそのチャンクの間、最初のチャンク、チャンクとチャンクの間 (Q11 の splitInsideRow)。
 * 境目に指しても、分割は行の頭へ切り下げる。最初の経路 (`regionSpans`) には使えない。
 */
export function insideRowKeys(rowKey: Uint8Array, blobId: Uint8Array): Uint8Array[] {
  return [nextKeyAfter(rowKey), encodeOverflowChunkKey(rowKey, blobId, 0), encodeOverflowChunkKey(rowKey, blobId, 1)];
}

/** key が表 tableId の 1 つの slot の途中にあるか (slot の頭でも、表の外でもない)。 */
export function insideSlot(key: Uint8Array, tableId: number): boolean {
  if (key.length <= 6 || key[0] !== KEY_PREFIX_DATA) return false;
  return new DataView(key.buffer, key.byteOffset, key.byteLength).getUint32(1, false) === tableId && !isSlotStart(key);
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
 * 表 SIM_TABLE_ID の区間の中の生のキー (`d | tableId | slot | bytes...`)。slot は先頭のバイトを slot の数に縮めたもので、
 * tableSlotSpans(n) の下で `simDataKey(b)` は Region `floor(b * n / 256)` に置かれる。先頭のバイトも後ろに残すので、キーは重ならない。
 */
export function simDataKey(...bytes: number[]): Uint8Array {
  return concatBytes([encodeDataTableSpan(SIM_TABLE_ID).startKey, Uint8Array.of(simSlot((bytes[0] ?? 0) << 8)), Uint8Array.from(bytes)]);
}

/** 16 ビットの位置 (0..65535) を、同じ割合の slot の番号にする。生のキーを置く試験が、Region の分かれ方を位置で書くのに使う。 */
export function simSlot(position: number): number {
  return Math.floor((position * HASH_SLOTS) / 0x10000);
}
