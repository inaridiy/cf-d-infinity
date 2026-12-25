// 取引の確定していない書込のうち、読む区間に入るもの (TxnHandle.stagedWritesIn)。

import { compareBytes } from "../codec/key";
import type { KeySpan, WriteOp } from "../contracts/phase1";

/**
 * latest (キーごとの最後の変更) のうち、spans (昇順で互いに素) のどれかに入るものを、キーの昇順で返す。
 * max を超える数があれば null。
 */
export function stagedOpsIn(latest: Iterable<WriteOp>, spans: readonly KeySpan[], max: number): WriteOp[] | null {
  if (spans.length === 0) return [];
  const out: WriteOp[] = [];
  for (const op of latest) {
    // 区間は昇順なので、キー以下の始まりを持つ最後の区間だけを見ればよい。
    let lo = 0;
    let hi = spans.length;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (compareBytes(spans[mid]!.startKey, op.key) <= 0) lo = mid + 1;
      else hi = mid;
    }
    if (lo === 0 || compareBytes(op.key, spans[lo - 1]!.endKey) >= 0) continue;
    if (out.length >= max) return null;
    out.push(op);
  }
  return out.sort((a, b) => compareBytes(a.key, b.key));
}
