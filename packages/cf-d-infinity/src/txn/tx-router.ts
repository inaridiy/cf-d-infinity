// 取引の決定を持つ TxDO への振り分け (本番の TxRpc)。
//
// TxDO の数は DEFAULT_TX_STRIPES (64) に固定し、呼び出し側から変えられないようにする。参加者・Worker・協調側の誰もが
// txId だけから同じ宛先 (`tx-stripe-<n>`) を計算できることが、予約に宛先を書き残さない前提である。呼び出し側ごとに数が
// 食い違うと、決定済みの取引を尋ねられた別の TxDO が「記録なし = 中止」と答え、確定した取引が中止に見える (推定中止)。

import { DEFAULT_TX_STRIPES, txStripeIndex, type CommitAndFinalizeRequest, type InquireOptions, type TxDO, type TxRpc } from "./txdo";

/** TxDO の名前の接頭辞。DO の名前 (idFromName) にそのまま使う。 */
export const TX_STRIPE_PREFIX = "tx-stripe-";

/** txId の決定を持つ TxDO の名前。 */
export function txStripeName(txId: string): string {
  return TX_STRIPE_PREFIX + txStripeIndex(txId, DEFAULT_TX_STRIPES);
}

/** TxDO 1 つへの呼び出し口 (DO の stub か、試験のカーネル)。driveFinalize の Region と MetaDO への RPC は TxDO の側が持つ。 */
export type TxStripeTarget = {
  [K in "register" | "decideCommit" | "decideAbort" | "inquireOrAbortExpired" | "forget"]: (
    ...args: Parameters<TxDO[K]>
  ) => Promise<ReturnType<TxDO[K]>>;
} & {
  driveFinalize(txId: string, replyToClient?: boolean): Promise<void>;
  commitAndFinalize(req: CommitAndFinalizeRequest): Promise<ReturnType<TxDO["decideCommit"]>>;
};

/** txId を固定数の TxDO へ振り分ける TxRpc。作った後は何も変えられない。 */
export class TxRouter implements TxRpc {
  /** 振り分け先の数。本番のクラスタでは変えない。 */
  static readonly stripes: number = DEFAULT_TX_STRIPES;

  constructor(private readonly target: (stripeName: string) => TxStripeTarget) {
    Object.freeze(this);
  }

  /** txId の宛先の名前。 */
  stripeOf(txId: string): string {
    return txStripeName(txId);
  }

  private to(txId: string) {
    return this.target(txStripeName(txId));
  }

  register(...args: Parameters<TxDO["register"]>) {
    return this.to(args[0]).register(...args);
  }
  decideCommit(txId: string, commitTs: Parameters<TxDO["decideCommit"]>[1]) {
    return this.to(txId).decideCommit(txId, commitTs);
  }
  decideAbort(txId: string, expiresAtMs?: number) {
    return this.to(txId).decideAbort(txId, expiresAtMs);
  }
  inquireOrAbortExpired(txId: string, nowMs: number, opts?: InquireOptions) {
    return this.to(txId).inquireOrAbortExpired(txId, nowMs, opts);
  }
  forget(txId: string) {
    return this.to(txId).forget(txId);
  }
  driveFinalize(txId: string, replyToClient?: boolean) {
    return this.to(txId).driveFinalize(txId, replyToClient);
  }
  commitAndFinalize(req: CommitAndFinalizeRequest) {
    return this.to(req.txId).commitAndFinalize(req);
  }
}
Object.freeze(TxRouter);
Object.freeze(TxRouter.prototype);
