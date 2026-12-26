// 取引が読んだ区間の置き場。
//
// 取引は、値を渡した区間を確定まで持ち、確定 (と、不確実性窓の読み直し) のときに Region に検証させる。主キーの範囲や順で読む文は
// slot ごとに区間を 1 つ持つので、1 文で 64 区間になり、索引で引いた行は 1 行ごとに区間を持つ。まとめずに持つと、同じ文を
// 繰り返すだけで Worker のメモリが文の数に比例して増える (区間 1 つが約 0.55 KiB)。
//
// - まとめる: 区間が、前にまとめた後の数の 2 倍 (下限 1,024) を超えたら、重なる区間と隣り合う区間を 1 つにする (normalize)。
//   検証する鍵の集合は変わらない。まとめるたびに次の閾値が倍になるので、手間は区間の数に比例する (並べ替えの対数は掛かる)。
// - 広げる: まとめても上限 (MAX_READ_SPANS) を超えるときは、並んだ区間を、間の鍵も含む 1 つの区間にする。数の多い並びから順に、
//   上限の半分に収まるまで広げる。
//
// 広げるときに守ること (不変条件: 広げた後の区間は、広げる前の区間を全部覆う。検証する範囲は、同じか広い):
// - 同じ (表, 索引, slot) の中の区間だけを 1 つにする (`d/` は先頭 10 バイト、`g/` と `u/` は先頭 9 バイト、`f/` は先頭 6 バイト
//   (表と項目の種類) が同じ区間)。
//   その境を越えると、ほかの表や、この取引が作った表の区間を巻き込む。境をまたぐ区間 (表の全部を読んだ走査) は、そのまま残す。
// - 間に Region の境目がある 2 つの区間は、1 つにしない。間の鍵を持つ Region を、この取引は読んでいないことがある: 広げると、
//   読んでいない Region が確定の参加者に増える。境目の両側は別々に広げる。広げた後で Region が分割されても、子はどちらも、読んだ
//   Region の子である。
// - 行の外に置いた値 (TOAST) のチャンクだけの区間は、広げない。Region は、区間がチャンクだけなら overflow_latest で、それ以外なら
//   行の表 (latest) で検証する。走査した区間や先に広げた区間が覆ったチャンクは、だから検証されない。それでよい: チャンクは、行が持つ
//   番号でしか引けず、行を書かずに変わることもない。その番号を渡した行の区間が必ずここにあり、行の表で検証される。
//
// 代償は、本当は読んでいない鍵への書込との競合が増えること (CockroachDB が refresh span を condense するのと同じ)。

import { DATA_KEY_HEADER_LEN, FTS_KEY_HEADER_LEN, INDEX_KEY_HEADER_LEN, KEY_PREFIX_DATA, KEY_PREFIX_FTS, KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX, compareBytes, isPureOverflowSpan } from "../codec/key";
import type { KeySpan } from "../contracts/phase1";

/**
 * 1 つの置き場 (検証する区間、検証を求めない区間のそれぞれ) が持つ区間の上限。超えたら広げる。
 * 30 文の取引 (主キーの範囲を 30 回で 1,920 区間) の 8 倍で、索引で 1 万行を引いても届かない。届いたときの費用は、Worker の
 * メモリ約 9 MiB、確定の要求 0.64 MB、Region の検証の CPU が 1PC で約 26 ms、2PC で約 0.2 秒 (予約の行を区間の数だけ書く)。
 */
export const MAX_READ_SPANS = 16_384;
/** まとめる閾値の下限。 */
const COMPACT_FLOOR = 1_024;

/** 重なる区間と隣り合う区間を 1 つにして、始まりの順に並べる。空の区間は落とす。鍵は写す。 */
export function normalize(spans: readonly KeySpan[], whole?: KeySpan): KeySpan[] {
  const result: KeySpan[] = [];
  for (const s of [...spans].sort((a, b) => compareBytes(a.startKey, b.startKey))) {
    if (compareBytes(s.startKey, s.endKey) >= 0) continue;
    if (whole && (compareBytes(s.startKey, whole.startKey) < 0 || compareBytes(s.endKey, whole.endKey) > 0)) throw RangeError("outside keyspace");
    const prev = result.at(-1);
    if (prev && compareBytes(prev.endKey, s.startKey) >= 0) {
      if (compareBytes(prev.endKey, s.endKey) < 0) result[result.length - 1] = { startKey: prev.startKey, endKey: s.endKey.slice() };
    } else result.push({ startKey: s.startKey.slice(), endKey: s.endKey.slice() });
  }
  return result;
}

/** 鍵の種類 (先頭の 1 バイト) ごとの、頭の長さ。全文検索の鍵の頭は (表, 項目の種類) を表す。 */
const HEADER_LEN: Readonly<Record<number, number>> = {
  [KEY_PREFIX_DATA]: DATA_KEY_HEADER_LEN,
  [KEY_PREFIX_GLOBAL_INDEX]: INDEX_KEY_HEADER_LEN,
  [KEY_PREFIX_UNIQUE_INDEX]: INDEX_KEY_HEADER_LEN,
  [KEY_PREFIX_FTS]: FTS_KEY_HEADER_LEN,
};
/** 区間が 1 つの (表, 索引, slot) の中に収まっていれば、その頭の長さ。収まらない区間と、チャンクだけの区間は 0 (広げない)。 */
function headerLength(span: KeySpan): number {
  const { startKey, endKey } = span;
  const length = HEADER_LEN[startKey[0]!] ?? 0;
  if (length === 0 || startKey.length < length || endKey.length < length) return 0;
  // 終わりは含まない。頭が同じで、後ろに何かが続いていれば、区間の鍵は全部その頭を持つ。
  for (let i = 0; i < length; i++) if (startKey[i] !== endKey[i]) return 0;
  if (endKey.length === length || isPureOverflowSpan(span)) return 0;
  return length;
}

const sameHeader = (a: Uint8Array, b: Uint8Array, length: number) => {
  for (let i = 0; i < length; i++) if (a[i] !== b[i]) return false;
  return true;
};

export interface ReadSetOptions {
  /** 区間の上限 (試験が小さくする)。 */
  readonly max?: number;
  /** 鍵の空間の全体。外の区間は断る。 */
  readonly whole?: KeySpan;
  /** 今の Region の境目 (昇順)。間に境目のある区間は、1 つにしない。 */
  readonly borders: () => readonly Uint8Array[];
  /** 故障スイッチ: 広げた区間の端を落とす (最後の区間を覆わない)。 */
  readonly widenShort?: boolean;
}

export class ReadSet {
  private list: KeySpan[] = [];
  /** これを超えたらまとめる。 */
  private compactAt = COMPACT_FLOOR;
  /** まとめた後で、何も足していない。 */
  private clean = true;
  /** 区間を広げた回数。 */
  widened = 0;

  constructor(private readonly opts: ReadSetOptions) {}

  /** 持っている区間の数 (まとめる前のものも数える)。 */
  get size(): number {
    return this.list.length;
  }

  add(span: KeySpan) {
    this.list.push(span);
    this.clean = false;
    if (this.list.length > this.compactAt) this.compact();
  }

  /** まとめた区間 (始まりの順、重ならない)。上限を超えていれば、広げた後のもの。 */
  spans(): readonly KeySpan[] {
    if (!this.clean) this.compact();
    return this.list;
  }

  private compact() {
    this.list = normalize(this.list, this.opts.whole);
    const max = this.opts.max ?? MAX_READ_SPANS;
    if (this.list.length > max) this.widen(max >> 1);
    this.compactAt = Math.max(COMPACT_FLOOR, this.list.length * 2);
    this.clean = true;
  }

  /** 並んだ区間を 1 つに広げて、target 以下にする。数の多い並びから広げる。広げられる並びがなくなれば、そこで止まる。 */
  private widen(target: number) {
    const { list } = this;
    const borders = this.opts.borders();
    /** from と to (含む) の間に、Region の境目があるか。 */
    const borderBetween = (from: Uint8Array, to: Uint8Array) => {
      let lo = 0, hi = borders.length;
      while (lo < hi) {
        const mid = (lo + hi) >> 1;
        if (compareBytes(borders[mid]!, from) < 0) lo = mid + 1;
        else hi = mid;
      }
      return lo < borders.length && compareBytes(borders[lo]!, to) <= 0;
    };
    // 1 つにできる区間の並び (list の添字の範囲。両端を含む)。
    const runs: { from: number; to: number }[] = [];
    for (let i = 0; i < list.length; ) {
      const length = headerLength(list[i]!);
      let j = i;
      if (length > 0)
        while (
          j + 1 < list.length &&
          headerLength(list[j + 1]!) === length &&
          sameHeader(list[i]!.startKey, list[j + 1]!.startKey, length) &&
          !borderBetween(list[j]!.endKey, list[j + 1]!.startKey)
        )
          j++;
      if (j > i) runs.push({ from: i, to: j });
      i = j + 1;
    }
    runs.sort((a, b) => b.to - b.from - (a.to - a.from) || a.from - b.from);
    let count = list.length;
    const merged = new Map<number, number>();
    for (const run of runs) {
      if (count <= target) break;
      merged.set(run.from, run.to);
      count -= run.to - run.from;
    }
    if (merged.size === 0) return;
    const out: KeySpan[] = [];
    for (let i = 0; i < list.length; i++) {
      const to = merged.get(i);
      if (to === undefined) out.push(list[i]!);
      else {
        out.push({ startKey: list[i]!.startKey, endKey: this.opts.widenShort ? list[to]!.startKey : list[to]!.endKey });
        i = to;
      }
    }
    this.list = out;
    this.widened++;
  }
}
