// 取引の確定していない書込。キーごとに最後の変更だけを持ち、キーの順にも引ける。
//
// 走査は、開くたびに「この区間に自分の書込があるか、あるならどれか」を尋ねる。書込を 1 件ずつ区間と比べると、何万行も書いた取引
// では、関係のない表を読む文にも、書込の数 × 区間の数 (slot ごとに分けた走査なら 64) の計算が掛かる。キーの順に持てば、区間ごとの
// 二分探索で済む。

import { bytesToHex, compareBytes } from "../codec/key";
import type { KeySpan, WriteOp } from "../contracts/phase1";

/** 同じキーに書き直したら op だけを差し替えるので、並びの中の位置は変わらない。 */
interface Entry {
  op: WriteOp;
}
const byKey = (a: Entry, b: Entry) => compareBytes(a.op.key, b.op.key);

export class StagedWrites {
  private readonly byId = new Map<string, Entry>();
  /** キーの昇順。fresh は、まだここに入れていない新しいキー (次に区間で尋ねられたときに混ぜる)。 */
  private sorted: Entry[] = [];
  private fresh: Entry[] = [];

  /** id は bytesToHex(キー)。 */
  has(id: string): boolean {
    return this.byId.has(id);
  }
  get(id: string): WriteOp | undefined {
    return this.byId.get(id)?.op;
  }
  set(op: WriteOp): void {
    const id = bytesToHex(op.key);
    const entry = this.byId.get(id);
    if (entry) {
      entry.op = op;
      return;
    }
    const added = { op };
    this.byId.set(id, added);
    this.fresh.push(added);
  }
  clear(): void {
    this.byId.clear();
    this.sorted = [];
    this.fresh = [];
  }
  /** 全部の書込を、そのキーに初めて書いた順に返す。 */
  *values(): IterableIterator<WriteOp> {
    for (const { op } of this.byId.values()) yield op;
  }

  /** spans のどれかに入る書込があるか。 */
  touches(spans: readonly KeySpan[]): boolean {
    const all = this.inOrder();
    return all.length > 0 && spans.some((s) => {
      const first = all[lowerBound(all, s.startKey)];
      return first !== undefined && compareBytes(first.op.key, s.endKey) < 0;
    });
  }
  /** spans のどれかに入る書込を、キーの昇順で 1 度ずつ返す (spans は並んでいなくても、重なっていてもよい)。max を超えれば null。 */
  within(spans: readonly KeySpan[], max = Infinity): WriteOp[] | null {
    const all = this.inOrder();
    const picked: Entry[] = [];
    if (all.length === 0) return [];
    const ascending = spans.length < 2 ? spans : [...spans].sort((a, b) => compareBytes(a.startKey, b.startKey));
    let next = 0;
    for (const { startKey, endKey } of ascending) {
      for (next = Math.max(next, lowerBound(all, startKey)); next < all.length && compareBytes(all[next]!.op.key, endKey) < 0; next++) {
        if (picked.length >= max) return null;
        picked.push(all[next]!);
      }
    }
    return picked.map((e) => e.op);
  }

  private inOrder(): readonly Entry[] {
    if (this.fresh.length === 0) return this.sorted;
    const added = this.fresh.sort(byKey);
    const old = this.sorted;
    this.fresh = [];
    const out: Entry[] = [];
    let i = 0;
    for (const entry of added) {
      while (i < old.length && byKey(old[i]!, entry) < 0) out.push(old[i++]!);
      out.push(entry);
    }
    while (i < old.length) out.push(old[i++]!);
    return (this.sorted = out);
  }
}

/** キーが key 以上の、最初の位置。 */
function lowerBound(all: readonly Entry[], key: Uint8Array): number {
  let lo = 0;
  let hi = all.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (compareBytes(all[mid]!.op.key, key) < 0) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}
