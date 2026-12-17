// Pure TypeScript カラムナ Batch・null ビットマップ・選択ベクタ・演算子インタフェースの検証。

import { describe, expect, it } from "vitest";
import {
  clearNullBit,
  compact,
  createNullBitmap,
  emptyBatch,
  estimateBytes,
  fromRows,
  getValue,
  isNullAt,
  isNullBit,
  nullBitmapByteLength,
  setNullBit,
  slice,
  toRows,
  withSelection,
  type Batch,
  type BatchOperator,
  type SyncBatchOperator,
} from "../src/batch";
import { INT64_MAX, INT64_MIN, sqlBlob, sqlInt, sqlNull, sqlReal, sqlText, type SqlValue } from "../src/value";
import { strictValueEqual } from "./oracle/sqlite-oracle";

describe("Columnar Batch", () => {
  it("handles null bitmaps accurately across byte boundaries", () => {
    expect(nullBitmapByteLength(0)).toBe(0);
    expect(nullBitmapByteLength(1)).toBe(1);
    expect(nullBitmapByteLength(8)).toBe(1);
    expect(nullBitmapByteLength(9)).toBe(2);
    expect(nullBitmapByteLength(130)).toBe(17);

    const bm = createNullBitmap(130);
    const nullRows = new Set([0, 1, 7, 8, 9, 15, 16, 63, 64, 127, 129]);
    for (const r of nullRows) setNullBit(bm, r);
    for (let r = 0; r < 130; r++) {
      expect(isNullBit(bm, r)).toBe(nullRows.has(r));
    }
    clearNullBit(bm, 8);
    expect(isNullBit(bm, 8)).toBe(false);
    expect(isNullBit(bm, 7)).toBe(true);
    expect(isNullBit(bm, 9)).toBe(true);
  });

  it("infers typed vectors, preserves all 5 storage classes, and falls back to mixed on dynamic types", () => {
    const rows: SqlValue[][] = [
      [sqlInt(INT64_MIN), sqlReal(-0.0), sqlText("a\0b"), sqlBlob(new Uint8Array([0, 255])), sqlInt(1n)],
      [sqlNull(), sqlNull(), sqlNull(), sqlNull(), sqlText("dynamic")],
      [sqlInt(INT64_MAX), sqlReal(Infinity), sqlText("🚀"), sqlBlob(new Uint8Array([])), sqlReal(3.5)],
      [sqlInt(0n), { tag: "real", value: Number.NaN }, sqlText(""), sqlBlob(new Uint8Array([42])), sqlNull()],
    ];

    const batch = fromRows(rows);
    expect(batch.rowCount).toBe(4);
    expect(batch.columns.map((c) => c.type)).toEqual(["int", "real", "text", "blob", "mixed"]);
    expect(isNullAt(batch.columns[0]!, 1)).toBe(true);
    expect(isNullAt(batch.columns[1]!, 3)).toBe(true); // NaN は NULL へ正規化

    const out = toRows(batch);
    expect(out.length).toBe(4);
    expect(strictValueEqual(out[0]![0]!, sqlInt(INT64_MIN))).toBe(true);
    expect(strictValueEqual(out[0]![1]!, sqlReal(-0.0), { distinguishNegZero: true })).toBe(true);
    expect(strictValueEqual(out[0]![2]!, sqlText("a\0b"))).toBe(true);
    expect(strictValueEqual(out[0]![3]!, sqlBlob(new Uint8Array([0, 255])))).toBe(true);
    expect(out[1]![0]).toBeNull();
    expect(out[3]![1]).toBeNull();
    expect(strictValueEqual(getValue(batch, 4, 1), sqlText("dynamic"))).toBe(true);

    // 明示ヒント "int" に文字列が混ざった場合も SQLite 動的型付けとして mixed へ安全に退避する
    const dynamicFallback = fromRows([[sqlInt(1n)], [sqlText("oops")]], ["int"]);
    expect(dynamicFallback.columns[0]!.type).toBe("mixed");
    expect(toRows(dynamicFallback)).toEqual([[sqlInt(1n)], [sqlText("oops")]]);

    // 空バッチ生成
    const empty = emptyBatch(["int", "real", "text", "blob", "mixed"]);
    expect(empty.rowCount).toBe(0);
    expect(toRows(empty)).toEqual([]);
  });

  it("supports selection vectors, chained slice/withSelection, compact(), and estimateBytes()", () => {
    // 25 行 (> 3 バイト分の null ビットマップ) でビット再パックを徹底検証する
    const rows: SqlValue[][] = Array.from({ length: 25 }, (_, i) => [
      i % 3 === 0 ? sqlNull() : sqlInt(BigInt(i * 10)),
      i % 4 === 0 ? sqlNull() : sqlReal(i === 1 ? -0.0 : i + 0.25),
      i % 5 === 0 ? sqlNull() : sqlText(`row-${i}`),
      i % 6 === 0 ? sqlNull() : sqlBlob(new Uint8Array([i, i ^ 0xff])),
    ]);
    const full = fromRows(rows);
    expect(estimateBytes(full)).toBeGreaterThan(25 * (8 + 8));

    // 1 段目選択: 奇数行のみ (12 行)
    const oddIndices = new Uint32Array([1, 3, 5, 7, 9, 11, 13, 15, 17, 19, 21, 23]);
    const filtered = withSelection(full, oddIndices);
    expect(filtered.rowCount).toBe(12);
    expect(toRows(filtered)).toEqual(Array.from(oddIndices, (idx) => rows[idx]!));

    // 2 段目選択: さらに slice(2, 5) -> 物理行 [5, 7, 9, 11, 13]
    const sliced = slice(filtered, 2, 5);
    expect(sliced.rowCount).toBe(5);
    expect(toRows(sliced)).toEqual([5, 7, 9, 11, 13].map((idx) => rows[idx]!));

    // 3 段目選択: 合成 selection [4, 0, 2] -> 物理行 [13, 5, 9]
    const reordered = withSelection(sliced, new Uint32Array([4, 0, 2]));
    expect(reordered.rowCount).toBe(3);
    expect(toRows(reordered)).toEqual([13, 5, 9].map((idx) => rows[idx]!));
    expect(getValue(reordered, 0, 2)).toBeNull(); // row 9 は 3 の倍数なので NULL
    expect(getValue(reordered, 0, 0)).toEqual(sqlInt(130n));

    // compact() 後は selection が消えて密な列ベクタになり、メモリ見積もりも縮む
    const compacted = compact(reordered);
    expect(compacted.selection).toBeUndefined();
    expect(compacted.rowCount).toBe(3);
    expect(compacted.columns[0]!.length).toBe(3);
    expect(toRows(compacted)).toEqual([13, 5, 9].map((idx) => rows[idx]!));
    expect(estimateBytes(compacted)).toBeLessThan(estimateBytes(full));
  });

  it("supports SyncBatchOperator and async BatchOperator pipelines", async () => {
    const chunks: Batch[] = [
      fromRows([[sqlInt(1n)], [sqlInt(2n)]]),
      fromRows([[sqlInt(3n)], [sqlInt(4n)]]),
    ];

    class ArraySyncScan implements SyncBatchOperator {
      private idx = 0;
      open(): void {
        this.idx = 0;
      }
      nextSync(): Batch | null {
        return this.idx < chunks.length ? chunks[this.idx++]! : null;
      }
      close(): void {
        this.idx = chunks.length;
      }
    }

    class AsyncEvenFilter implements BatchOperator {
      constructor(private readonly child: SyncBatchOperator) {}
      open(): void {
        this.child.open();
      }
      async next(): Promise<Batch | null> {
        for (;;) {
          const b = this.child.nextSync();
          if (!b) return null;
          const keep: number[] = [];
          for (let r = 0; r < b.rowCount; r++) {
            const v = getValue(b, 0, r);
            if (v !== null && v.tag === "int" && v.value % 2n === 0n) keep.push(r);
          }
          if (keep.length > 0) return withSelection(b, new Uint32Array(keep));
        }
      }
      close(): void {
        this.child.close();
      }
    }

    const op = new AsyncEvenFilter(new ArraySyncScan());
    op.open();
    const collected: SqlValue[][] = [];
    for (let b = await op.next(); b !== null; b = await op.next()) {
      collected.push(...toRows(b));
    }
    op.close();
    expect(collected).toEqual([[sqlInt(2n)], [sqlInt(4n)]]);
  });
});
