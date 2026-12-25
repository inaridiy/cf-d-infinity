// TOAST のチャンクのキー (`行のキー | 0x80 | blobId | chunk`) の性質 (不変条件 I5 / Q11 の rowAndChunksTogether)。
//
// - チャンクのキーは、バイト列だけで行のキーと見分けられる (MvccStore は表の定義を知らずに、別の B-tree へ振り分ける)。
// - キーの順で、行のすぐ後ろ、次の行の手前に並ぶ。主キーの値に 0x80 を含む行、降順の列、複合キーでも同じ。
// - 行の中 (行とチャンクの間、チャンクの間、行のキーの後ろに余分なバイト) を指すキーは、行の頭へ切り下がる。

import { describe, expect, it } from "vitest";
import {
  DATA_KEY_HEADER_LEN,
  compareBytes,
  concatBytes,
  encodeDataRowKey,
  encodeDataSlotPrefix,
  encodeGlobalIndexKey,
  encodeLocalIndexKey,
  encodeOverflowChunkKey,
  encodeOverflowRowSpan,
  isOverflowKey,
  isPureOverflowSpan,
  nextKeyAfter,
  prefixSpan,
  rowKeyOfOverflowKey,
  rowStartOf,
  skipKeyValue,
  encodeKeyTuple,
  type SortDirection,
} from "../src/codec/key";
import { point } from "../src/region/region-kernel";
import { sqlBlob, sqlInt, sqlReal, sqlText, type SqlValue } from "../src/value";
import { SeededRng } from "./sim/virtual-runtime";

const hex = (b: Uint8Array) => Buffer.from(b).toString("hex");

function randomValue(rng: SeededRng): SqlValue {
  switch (rng.int(0, 8)) {
    case 0:
      return null;
    case 1:
      return sqlInt(0);
    case 2:
      return sqlInt(BigInt(rng.int(-1_000_000, 1_000_000)) * BigInt(rng.int(1, 1 << 30)));
    case 3:
      return sqlReal(rng.pick([Infinity, -Infinity, 0.5, -1e300, 128.25]));
    case 4:
      return sqlText(rng.pick(["", "a", "€uro", "x\u0000y", "\u0080\u0080"]) + rng.int(0, 99));
    case 5:
      // 印と同じ 0x80 や、終端・エスケープに使う 0x00・0xff を含むバイト列。
      return sqlBlob(Uint8Array.from({ length: rng.int(0, 40) }, () => rng.pick([0x80, 0x00, 0xff, 0x7f, rng.int(0, 256)])));
    case 6:
      return sqlBlob(new Uint8Array(rng.int(18, 26)).fill(0x80));
    default:
      return sqlText("k".repeat(rng.int(1, 30)));
  }
}

describe("TOAST のチャンクのキー", () => {
  it("行のキー・ローカル索引・g/ のキーとバイト列だけで見分けられ、行のすぐ後ろに並び、行の頭へ切り下がる", () => {
    const rng = new SeededRng(20261225);
    const blobId = (n: number) => Uint8Array.from({ length: 16 }, (_, i) => (i === 15 ? n : rng.pick([0x00, 0x80, 0xff, rng.int(0, 256)])));
    for (let round = 0; round < 3_000; round++) {
      const columns = rng.int(1, 4);
      const dirs: SortDirection[] = Array.from({ length: columns }, () => (rng.bool(0.3) ? "DESC" : "ASC"));
      const slot = rng.int(0, 64);
      const key = (values: SqlValue[]) => encodeDataRowKey(1, slot, values, dirs);
      const rows = Array.from({ length: 4 }, () => key(Array.from({ length: columns }, () => randomValue(rng)))).sort(compareBytes);
      for (const [i, rowKey] of rows.entries()) {
        expect(isOverflowKey(rowKey), hex(rowKey)).toBe(false);
        expect(rowKeyOfOverflowKey(rowKey)).toBeNull();
        expect(rowStartOf(rowKey, columns)).toBe(rowKey);
        expect(isPureOverflowSpan(point(rowKey))).toBe(false);
        expect(isPureOverflowSpan(prefixSpan(rowKey))).toBe(false);
        const chunks = [0, 1, rng.int(2, 1 << 20)].map((c) => encodeOverflowChunkKey(rowKey, blobId(i), c));
        for (const chunk of chunks) {
          expect(isOverflowKey(chunk), hex(chunk)).toBe(true);
          expect(hex(rowKeyOfOverflowKey(chunk)!)).toBe(hex(rowKey));
          // 行より後ろ、行の区間の中、次の行より前。
          expect(compareBytes(rowKey, chunk)).toBeLessThan(0);
          expect(compareBytes(chunk, prefixSpan(rowKey).endKey)).toBeLessThan(0);
          const next = rows[i + 1];
          if (next && compareBytes(next, rowKey) !== 0) expect(compareBytes(chunk, next)).toBeLessThan(0);
          // チャンク 1 つの点区間と、行のチャンクの区間は、チャンクの表だけを読む。次の行に届く区間は、行の表を読む。
          expect(isPureOverflowSpan(point(chunk))).toBe(true);
          expect(isPureOverflowSpan({ startKey: chunk, endKey: encodeOverflowRowSpan(rowKey).endKey })).toBe(true);
          expect(isPureOverflowSpan({ startKey: chunk, endKey: prefixSpan(rowKey).endKey })).toBe(false);
          // 行の中を指すキーは、行の頭へ。主キーの列の数が分からなければ、値 1 つの後ろへ (行の頭か、それより手前)。
          expect(hex(rowStartOf(chunk, columns))).toBe(hex(rowKey));
          const loose = rowStartOf(chunk);
          expect(compareBytes(loose, rowKey)).toBeLessThanOrEqual(0);
          expect(hex(rowKey).startsWith(hex(loose))).toBe(true);
        }
        expect(isPureOverflowSpan(encodeOverflowRowSpan(rowKey))).toBe(true);
        expect(hex(rowStartOf(nextKeyAfter(rowKey), columns))).toBe(hex(rowKey));
        expect(hex(rowStartOf(concatBytes([rowKey, encodeKeyTuple([randomValue(rng)])]), columns))).toBe(hex(rowKey));
        // 値が揃う前で終わるキーは、行の途中ではない。
        const partial = rowKey.subarray(0, DATA_KEY_HEADER_LEN + rng.int(0, rowKey.length - DATA_KEY_HEADER_LEN));
        if (skipAll(partial) < columns) expect(rowStartOf(partial, columns)).toBe(partial);
      }
    }
  });

  it("印の位置がたまたま 0x80 の行のキーは、チャンクのキーではない", () => {
    // 主キーの BLOB の、キーの末尾から 21 バイト手前が 0x80。
    for (const body of [new Uint8Array(40).fill(0x80), Uint8Array.from({ length: 40 }, (_, i) => (i === 21 ? 0x80 : 0x41))]) {
      const rowKey = encodeDataRowKey(1, 0, [sqlBlob(body)]);
      expect(rowKey[rowKey.length - 21]).toBe(0x80);
      expect(isOverflowKey(rowKey)).toBe(false);
      expect(isOverflowKey(encodeOverflowChunkKey(rowKey, new Uint8Array(16).fill(0x80), 0x80808080))).toBe(true);
    }
    // 数値の符号の中の 0x80。
    const numeric = encodeDataRowKey(1, 0, [sqlInt(1), sqlInt(0x80_8080_8080_8080n), sqlText("x")]);
    expect(isOverflowKey(numeric)).toBe(false);
  });

  it("行データでないキーは、チャンクのキーではなく、切り下げもしない", () => {
    const blob = new Uint8Array(16).fill(0x80);
    const others = [
      encodeDataSlotPrefix(1, 25),
      encodeLocalIndexKey(1, 25, 7, [sqlText("a")], [sqlInt(1)]),
      // ローカル索引の項目の後ろに、チャンクと同じ形のバイトが続いても、行データではない。
      concatBytes([encodeLocalIndexKey(1, 25, 7, [sqlText("a")], [sqlInt(1)]), Uint8Array.of(0x80), blob, new Uint8Array(4)]),
      encodeGlobalIndexKey(1, 7, [sqlText("a")], [sqlInt(1)]),
      Uint8Array.of(0x67),
      new Uint8Array(0),
    ];
    for (const key of others) {
      expect(isOverflowKey(key), hex(key)).toBe(false);
      expect(rowStartOf(key, 1)).toBe(key);
      expect(isPureOverflowSpan(prefixSpan(key.length ? key : Uint8Array.of(1)))).toBe(false);
    }
  });

  it("値の符号を、向きを知らずに読み飛ばす", () => {
    const rng = new SeededRng(7);
    for (let i = 0; i < 2_000; i++) {
      const v = randomValue(rng);
      const dir: SortDirection = rng.bool(0.5) ? "DESC" : "ASC";
      const enc = encodeKeyTuple([v], [dir]);
      expect(skipKeyValue(enc, 0)).toBe(enc.length);
      // 途中で切れた符号と、印は、値として読めない。
      if (enc.length > 1) expect(skipKeyValue(enc.subarray(0, enc.length - 1), 0)).toBe(-1);
    }
    expect(skipKeyValue(Uint8Array.of(0x80), 0)).toBe(-1);
    expect(skipKeyValue(new Uint8Array(0), 0)).toBe(-1);
  });
});

/** 行データのキーの、読める値の数。 */
function skipAll(key: Uint8Array): number {
  let n = 0;
  for (let at: number = DATA_KEY_HEADER_LEN; at < key.length; n++) {
    at = skipKeyValue(key, at);
    if (at < 0) break;
  }
  return n;
}
