// 複数の Region へ要求を配り、阻まれた取引を決着させる共通部品。取引のクライアント・TxDO・オンライン DDL と Split の
// 協調側が使う。

import { compareBytes } from "../codec/key";
import type { KeySpan } from "../contracts/phase1";
import { ConflictError, NotOwnerError, RetryableSplitError } from "../errors";
import { compareHlc, type HlcBytes } from "../hlc";
import type { MetaRpc } from "../meta/meta-kernel";
import type { RegionRpc } from "../region/region-kernel";
import type { Runtime } from "../runtime";
import type { TxRpc } from "./txdo";

/** Worker 1 つが同時に待つ Region RPC の上限。 */
export const MAX_REGION_CONCURRENCY = 4;

/** spans のうち region に入る部分。 */
export function clip(spans: readonly KeySpan[], region: KeySpan) {
  const result: KeySpan[] = [];
  for (const s of spans) {
    const startKey = compareBytes(region.startKey, s.startKey) > 0 ? region.startKey : s.startKey;
    const endKey = compareBytes(region.endKey, s.endKey) < 0 ? region.endKey : s.endKey;
    if (compareBytes(startKey, endKey) < 0) result.push({ startKey, endKey });
  }
  return result;
}
export function maxTs(times: HlcBytes[]) {
  return times.reduce((a, b) => (compareHlc(a, b) > 0 ? a : b));
}

/**
 * 仕事の列を最大 limit 本の作業者で先頭から片付ける。仕事は処理の途中で列へ仕事を足せる (経路の取り直し)。
 * 1 つが失敗したら新しい仕事は取らず、走っている仕事が全て終わってから最初の誤りを投げる (RPC を置き去りにしない)。
 */
export async function drainPool<J>(jobs: J[], limit: number, work: (job: J) => Promise<void>): Promise<void> {
  let failure: { error: unknown } | undefined;
  const worker = async () => {
    while (!failure && jobs.length) {
      try {
        await work(jobs.shift()!);
      } catch (error) {
        failure ??= { error };
      }
    }
  };
  // 足された仕事を拾う作業者が先に抜けていれば、残りの仕事のために作業者を立て直す。
  while (!failure && jobs.length) await Promise.all(Array.from({ length: Math.min(limit, jobs.length) }, worker));
  if (failure) throw failure.error;
}

// ---- 阻まれた取引の解決 ----

/** Single-Writer HLC Read-Fence 取引 (Q2b) の ID 接頭辞。合意点は TxDO でなく書込先 Region 自身。 */
export const SW_TX_PREFIX = "sw:";
export function isSingleWriterTxId(txId: string): boolean {
  return txId.startsWith(SW_TX_PREFIX);
}

export type PushResolveResult = "resolved" | "open" | "unknown";

/**
 * Push-to-Resolve。
 * - `sw:` (Single-Writer Read-Fence, Q2b) は書込先 Region の `resolveSingleWriter` で直接決着させる (TxDO RPC 0 回)。
 * - 通常 2PC は TxDO に決定を尋ね (暗黙登録 2PC では `expiresAtMs` を渡して期限合意・aborted 墓標永続化を行う)、
 *   決定済みなら全参加者とカタログまで適用を進めて `"resolved"` を返す。
 * - 明示登録済みの生存取引は `"open"`、暗黙登録 2PC で TxDO に記録がない期限内応答 (準備中またはピギーバック forget 済み) は
 *   `"unknown"` を返し、呼出側が Region を再確認できるようにする (Q2c)。
 */
export async function pushToResolve(
  { tx, rpc, meta, runtime }: { tx: TxRpc; rpc: RegionRpc; meta: MetaRpc; runtime: Runtime },
  txId: string,
  { regionId, expiresAtMs, abort = false }: { regionId?: string; expiresAtMs?: number; abort?: boolean } = {},
): Promise<PushResolveResult> {
  if (isSingleWriterTxId(txId)) {
    if (regionId === undefined) return "resolved";
    const res = await rpc(regionId, "resolveSingleWriter", { txId, abort });
    return "state" in res && res.state === "open" ? "open" : "resolved";
  }
  const out = abort
    ? await tx.decideAbort(txId, expiresAtMs)
    : await tx.inquireOrAbortExpired(
        txId,
        runtime.now(),
        expiresAtMs !== undefined ? { expiresAtMs } : undefined,
      );
  if (out.state === "open" || out.state === "unknown") return out.state;
  if (out.participants.length) await tx.driveFinalize(txId);
  else if (regionId !== undefined) await rpc(regionId, "finalize2pc", { txId, decision: "abort" });
  else await meta.finishDdl(txId, null);
  return "resolved";
}

// ---- Split による拒否 ----

/** 経路の取り直しの上限。待ちは倍々に伸びて頭打ちになり、合計でおよそ 15 秒まで切替を待つ。 */
const MAX_REROUTES = 64;
const MAX_REROUTE_DELAY_MS = 250;

/** Split による拒否だけを、経路の取り直しで吸収する。それ以外の誤りはそのまま投げる。 */
export function assertReroutable(e: unknown, attempt: number): asserts e is RetryableSplitError | NotOwnerError {
  if (!(e instanceof RetryableSplitError || e instanceof NotOwnerError)) throw e;
  if (attempt >= MAX_REROUTES) throw new ConflictError("region split in progress");
}
export function rerouteDelayMs(e: RetryableSplitError | NotOwnerError, attempt: number, runtime: Runtime): number {
  const base = e instanceof RetryableSplitError ? e.retryAfterMs : 1;
  const delay = Math.min(MAX_REROUTE_DELAY_MS, base * 2 ** Math.min(attempt, 8));
  return Math.ceil(delay * (0.5 + runtime.random() / 2));
}
