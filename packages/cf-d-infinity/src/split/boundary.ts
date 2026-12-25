// Region の境目をどこに置いてよいか。分割キーも、復元で Region を並べ直すときの境目も、ここで選ぶ。
//
// 入力は、キーの順に並んだ目印と、それぞれの「そのキーより前にある大きさ」。目印は全てのキーである必要はない (行の一部でよい)。
// 境目 K の左には K より小さいキーが、右には K 以上のキーが入る。
//
// 選び方:
//   1. slot の頭 (`d | 表 | slot | 0`) か、`d/` の外のキーのうち、位置が [min, max] に入り、at に最も近いもの。
//      slot の頭で分ければ、行・ローカル索引・TOAST のチャンクが同じ側に残り、表の走査を Coprocessor に渡せる。`g/`・`u/`・`f/` の
//      エントリは 1 つずつ独立していて、同じ側に揃える必要が無い。
//   2. それが無ければ、どんなキーでも、位置が [min, max] に入り、at に最も近いもの。slot の途中になる。行と TOAST のチャンクが
//      別の側に分かれても読めるが (Q11)、その表の走査は Worker が行を読んで評価する (shouldBypassCoprocessor)。
//   3. それも無ければ、at に最も近いキー (1 つのエントリが大きさのほとんどを占めるとき)。
// どの場合も、左の側が空になる境目 (最初のキー以下) は選ばない。

import { decodeDataKeyHeader, encodeDataSlotPrefix, DATA_KEY_HEADER_LEN } from "../codec/key";
import { compareBytes } from "../value";

export interface BoundaryMark {
  readonly key: Uint8Array;
  /** このキーより前にあるものの大きさ (境目をここに置いたときの、左の側の大きさ)。 */
  readonly before: number;
}

export interface BoundaryTarget {
  /** 置きたい位置 (左の側の大きさ)。 */
  readonly at: number;
  /** 許す位置の範囲。この中に候補が無ければ、範囲の外から最も近いものを選ぶ。 */
  readonly min: number;
  readonly max: number;
  /** 境目は、このキーより後に置く (区間の始めや、前の境目)。 */
  readonly after?: Uint8Array;
}

export interface Boundary {
  readonly key: Uint8Array;
  /** 見積もった位置。slot の頭の位置は、その slot の最初の目印の位置で見積もる (ずれは目印の間隔まで)。 */
  readonly before: number;
  /** slot の頭か、`d/` の外のキー。false なら slot の途中。 */
  readonly slotStart: boolean;
}

/** 境目にしても、1 つの slot を割らないキーか。 */
export function isSlotStart(key: Uint8Array): boolean {
  const h = decodeDataKeyHeader(key);
  return !h || (key.length === DATA_KEY_HEADER_LEN && h.kind === 0);
}

export function nearestBoundary(marks: readonly BoundaryMark[], target: BoundaryTarget): Boundary | null {
  const first = marks[0];
  if (!first) return null;
  const { at, min, max, after } = target;
  let best: Boundary | null = null;
  let bestTier = 0;
  const offer = (c: Boundary) => {
    // 左の側が空にならないこと。最初の目印は、最も小さいキーであること (呼ぶ側が保証する)。
    if (compareBytes(c.key, first.key) <= 0 || (after && compareBytes(c.key, after) <= 0)) return;
    const inRange = c.before >= min && c.before <= max;
    const tier = inRange ? (c.slotStart ? 3 : 2) : 1;
    if (tier > bestTier || (tier === bestTier && Math.abs(c.before - at) < Math.abs(best!.before - at))) {
      best = c;
      bestTier = tier;
    }
  };
  let table = -1;
  let slot = -1;
  for (const m of marks) {
    const h = decodeDataKeyHeader(m.key);
    if (!h) {
      table = slot = -1;
      offer({ key: m.key, before: m.before, slotStart: true });
      continue;
    }
    if (h.tableId !== table || h.slot16 !== slot) {
      table = h.tableId;
      slot = h.slot16;
      offer({ key: encodeDataSlotPrefix(table, slot), before: m.before, slotStart: true });
    }
    if (!isSlotStart(m.key)) offer({ key: m.key, before: m.before, slotStart: false });
  }
  return best;
}
