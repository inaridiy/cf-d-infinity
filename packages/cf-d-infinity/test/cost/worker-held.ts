// Worker が 1 度に持つ値の大きさを測る (費用オラクルの、大きい値の部が使う)。
//
// 行を取り出す演算子は、生の行を束にして `decodeMatchingTableRowsAsync` に渡し、行の外に置いた値を読ませる。束は水和の予算
// (4 MiB) で切る。切らなければ、値の大きい表で、Worker のメモリ (128 MB) に届く: 誤りにはならず、Worker ごと止まる。
// ここでは、その関数の 1 回の入力 (生の行) と出力 (水和した行) のバイトを測る。どちらも「予算と 1 行分まで」なので、
// いちばん大きい 1 行を引いた残りの、呼び出しごとの最大を持つ。
//
// 測るには、試験のファイルが `vi.mock` で src/codec/toast を包む (包まなければ、いつも 0)。

import type { SqlValue } from "../../src/value";

export const workerHeld = { input: 0, output: 0, calls: 0 };

export function resetWorkerHeld() {
  workerHeld.input = workerHeld.output = workerHeld.calls = 0;
}

const valueBytes = (v: SqlValue): number => (v === null ? 1 : v.tag === "text" ? v.value.length : v.tag === "blob" ? v.value.byteLength : 8);
/** 合計から、いちばん大きい 1 つを引いたもの。 */
const beyondOne = (sizes: readonly number[]) => sizes.reduce((n, b) => n + b, 0) - Math.max(0, ...sizes);

type Decode = (txn: unknown, table: unknown, rows: readonly { readonly key: Uint8Array; readonly value: Uint8Array }[], ...rest: unknown[]) => Promise<SqlValue[][]>;

/** `decodeMatchingTableRowsAsync` を包む。 */
export function measuring<F>(real: F): F {
  const decode = real as unknown as Decode;
  return (async (txn: unknown, table: unknown, rows: readonly { readonly key: Uint8Array; readonly value: Uint8Array }[], ...rest: unknown[]) => {
    workerHeld.calls++;
    workerHeld.input = Math.max(workerHeld.input, beyondOne(rows.map((r) => r.value.byteLength)));
    const out = await decode(txn, table, rows, ...rest);
    workerHeld.output = Math.max(workerHeld.output, beyondOne(out.map((row) => row.reduce((n, v) => n + valueBytes(v), 0))));
    return out;
  }) as unknown as F;
}
