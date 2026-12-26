// 確定した取引を、直列に流し直す順に並べる。

import { compareHlc, type HlcBytes } from "../../src/hlc";

export interface CommittedTxn {
  readonly commitTs?: HlcBytes;
  /** 1 行でも書いたか。文が 1 行にも当たらなければ、UPDATE や DELETE を流していても false。 */
  readonly wrote: boolean;
}

/**
 * 確定の時刻の順。同じ時刻なら、書いた取引が先、読むだけの取引が後。
 *
 * 読むだけの取引の確定の時刻は、読取時刻そのもの (DistributedTxnHandle.finish)。その時刻までの版を全部見るので、同じ時刻に確定した
 * 書込も見ている。書いた取引どうしは、一方が他方を読んだか上書きしたなら、後の方の時刻が必ず大きい (確定の時刻は、全ての参加者の
 * 準備の時刻より後)。だから書いた取引どうしの同じ時刻には、順を決める理由がない: 流し直して食い違えば、それは直列性の違反。
 */
export const inCommitOrder = <T extends CommittedTxn>(txns: readonly T[]): T[] =>
  [...txns].sort((a, b) => compareHlc(a.commitTs!, b.commitTs!) || Number(b.wrote) - Number(a.wrote));
