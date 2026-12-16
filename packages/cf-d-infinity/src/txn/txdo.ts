import { ConflictError, NotOwnerError } from "../errors";
import { compareHlc, type HlcBytes } from "../hlc";
import type { MetaRpc } from "../meta/meta-kernel";
import type { Runtime } from "../runtime";
import type { Decision, RegionRpc } from "../region/region-kernel";
import type { SqliteKvBackend } from "../storage/backend";

export interface TxFaults {
  asyncFinalize?: boolean;
  gcBeforeAck?: boolean;
}
type Outcome =
  | { state: "committed"; commitTs: HlcBytes; participants: string[] }
  | { state: "aborted"; participants: string[] };
type Inquiry = Outcome | { state: "open" };
interface TxAlarm {
  runtime: Runtime;
  finalize(txId: string): void;
}

type TxMethod = "register" | "decideCommit" | "decideAbort" | "inquireOrAbortExpired" | "forget";
export type TxRpc = {
  [K in TxMethod]: (...args: Parameters<TxDO[K]>) => Promise<ReturnType<TxDO[K]>>;
} & {
  driveFinalize(txId: string, replyToClient?: boolean): Promise<void>;
};

// 適用後に応答だけを失った RPC は同じ ID のまま再送する。
export class ResponseLost extends Error {}
export async function deliver<T>(send: () => Promise<T>): Promise<T> {
  for (;;) {
    try {
      return await send();
    } catch (e) {
      if (!(e instanceof ResponseLost)) throw e;
    }
  }
}

/** 決定を分けて持つ TxDO の数。稼働中のクラスタでは変えない。 */
export const DEFAULT_TX_STRIPES = 64;
/**
 * txId の決定を持つ TxDO の番号。どの参加者も txId だけから同じ宛先を計算できるので、予約に宛先を書き残さなくてよい。
 * 数を変えると、決定済みの取引を尋ねられた別の TxDO が記録なし (= 中止) と答えてしまう。
 */
export function txStripeIndex(txId: string, stripes = DEFAULT_TX_STRIPES): number {
  if (!Number.isSafeInteger(stripes) || stripes < 1) throw RangeError("txStripes");
  // FNV-1a
  let h = 0x811c9dc5;
  for (let i = 0; i < txId.length; i++) h = Math.imul(h ^ txId.charCodeAt(i), 0x01000193);
  return (h >>> 0) % stripes;
}

// tx_id ごとに移動しない決定を一つだけ持つ。ACK は決定と同じ SQLite に記録する。
// 取引は txStripeIndex で固定数の TxDO に分かれる。TxDO どうしは何も共有せず、再起動と復旧も互いに独立している。
export class TxDO {
  private readonly timers = new Map<string, unknown>();

  constructor(
    private readonly db: SqliteKvBackend,
    readonly faults: TxFaults = {},
    private readonly alarm: TxAlarm,
  ) {
    db.transactionSync(() => {
      db.exec(`CREATE TABLE IF NOT EXISTS tx_records(tx_id TEXT PRIMARY KEY,read_ts BLOB NOT NULL,
        expires_at_ms INTEGER NOT NULL,state TEXT NOT NULL,commit_ts BLOB,ddl_pending INTEGER)`);
      db.exec(`CREATE TABLE IF NOT EXISTS participants(tx_id TEXT,region_id TEXT,acked INTEGER DEFAULT 0,
        PRIMARY KEY(tx_id,region_id))`);
    });
  }

  private record(txId: string) {
    return this.db.exec("SELECT * FROM tx_records WHERE tx_id=?", txId)[0];
  }
  private participants(txId: string, unacked = false) {
    return this.db
      .exec(
        `SELECT region_id FROM participants WHERE tx_id=? ${unacked ? "AND acked=0" : ""} ORDER BY region_id`,
        txId,
      )
      .map((row) => row.region_id as string);
  }

  register(txId: string, readTs: HlcBytes, participants: readonly string[], expiresAtMs: number, ddl = false) {
    this.db.transactionSync(() => {
      if (!participants.length) throw Error("missing participants");
      const old = this.record(txId);
      if (old) {
        if (
          old.state !== "open" ||
          compareHlc(readTs, old.read_ts as HlcBytes) !== 0 ||
          old.expires_at_ms !== expiresAtMs ||
          old.ddl_pending !== (ddl ? 1 : null) ||
          JSON.stringify(this.participants(txId)) !== JSON.stringify([...participants].sort())
        ) {
          throw new ConflictError("different registration");
        }
        return;
      }
      this.db.exec("INSERT INTO tx_records VALUES(?,?,?,'open',NULL,?)", txId, readTs, expiresAtMs, ddl ? 1 : null);
      for (const id of participants)
        this.db.exec("INSERT INTO participants(tx_id,region_id) VALUES(?,?)", txId, id);
    });
    // 登録と参加者の永続化が成功してから一度だけ予約する。失われても照会と再起動で同じ決定に至る。
    if (this.timers.has(txId)) return;
    const { runtime } = this.alarm;
    const timer = runtime.after(Math.max(0, expiresAtMs - runtime.now()), () => {
      this.timers.delete(txId);
      const decision = this.inquireOrAbortExpired(txId, runtime.now());
      if (decision.state !== "open") this.alarm.finalize(txId);
    });
    this.timers.set(txId, timer);
  }

  close() {
    for (const timer of this.timers.values()) this.alarm.runtime.cancel(timer);
    this.timers.clear();
  }

  decideCommit(txId: string, commitTs: HlcBytes) {
    this.db.transactionSync(() => {
      const row = this.record(txId);
      if (!row || row.state === "aborted") throw new ConflictError("transaction aborted");
      if (row.state === "committed") {
        if (compareHlc(row.commit_ts as HlcBytes, commitTs) !== 0)
          throw new ConflictError("different commit timestamp");
        return;
      }
      if (compareHlc(commitTs, row.read_ts as HlcBytes) <= 0) throw RangeError("invalid commit timestamp");
      this.db.exec("UPDATE tx_records SET state='committed',commit_ts=? WHERE tx_id=?", commitTs, txId);
    });
  }

  private inquire(txId: string, nowMs: number): Inquiry {
    const row = this.record(txId);
    if (!row) return { state: "aborted", participants: [] };
    if (row.state === "open") {
      if (nowMs < (row.expires_at_ms as number)) return { state: "open" };
      this.db.exec("UPDATE tx_records SET state='aborted' WHERE tx_id=?", txId);
    }
    const participants = this.participants(txId);
    return row.state === "committed"
      ? { state: "committed", commitTs: row.commit_ts as HlcBytes, participants }
      : { state: "aborted", participants };
  }
  decideAbort(txId: string): Outcome {
    return this.inquireOrAbortExpired(txId, Infinity) as Outcome;
  }
  inquireOrAbortExpired(txId: string, nowMs: number): Inquiry {
    return this.db.transactionSync(() => this.inquire(txId, nowMs));
  }

  recordParticipantAck(txId: string, regionId: string) {
    this.db.transactionSync(() => {
      if (this.record(txId)?.state === "open") throw new ConflictError("undecided");
      this.db.exec("UPDATE participants SET acked=1 WHERE tx_id=? AND region_id=?", txId, regionId);
    });
  }

  forget(txId: string): boolean {
    const forgotten = this.db.transactionSync(() => {
      const row = this.record(txId);
      if (!row) return true;
      const pending = this.participants(txId, true);
      if (
        row.state === "open" ||
        row.ddl_pending ||
        (pending.length && !(this.faults.gcBeforeAck && this.participants(txId).length > pending.length))
      )
        return false;
      this.db.exec("DELETE FROM participants WHERE tx_id=?", txId);
      this.db.exec("DELETE FROM tx_records WHERE tx_id=?", txId);
      return true;
    });
    if (forgotten && this.timers.has(txId)) {
      this.alarm.runtime.cancel(this.timers.get(txId));
      this.timers.delete(txId);
    }
    return forgotten;
  }

  async driveFinalize(txId: string, rpc: RegionRpc, meta: MetaRpc, replyToClient = false) {
    const outcome = this.inquireOrAbortExpired(txId, -Infinity);
    if (outcome.state === "open") throw new ConflictError("undecided");
    if (replyToClient && this.faults.asyncFinalize && outcome.state === "committed") return;
    const decision: Decision =
      outcome.state === "committed" ? { decision: "commit", commitTs: outcome.commitTs } : { decision: "abort" };
    const pending = this.participants(txId, true);
    await Promise.all(
      pending.map(async (id) => {
        try {
          const result = await deliver(() => rpc(id, "finalize2pc", { txId, ...decision }));
          if (
            result.decision !== decision.decision ||
            (result.decision === "commit" &&
              decision.decision === "commit" &&
              compareHlc(result.commitTs, decision.commitTs) !== 0)
          )
            throw Error("inconsistent participant decision");
        } catch (e) {
          // Drain 後に親が削除されたときだけ、失われた適用応答を退役証明で置き換える。
          if (!(
            e instanceof NotOwnerError &&
            e.retiredOrUninitialized &&
            e.regionId === id &&
            await meta.isRegionRetired(id)
          ))
            throw e;
        }
        this.recordParticipantAck(txId, id);
      }),
    );
    // Q7 の公開までが DDL の確定。全 Region の ACK 後に再起動しても公開を再送する。
    // NULL は通常取引。中止の通知が予約に先着した場合も DDL なら再送して遅着した予約を解く。
    if (this.record(txId)?.ddl_pending != null) {
      await meta.finishDdl(txId, outcome.state === "committed");
      this.db.exec("UPDATE tx_records SET ddl_pending=0 WHERE tx_id=?", txId);
    }
  }

  async recoverOnRestart(rpc: RegionRpc, meta: MetaRpc) {
    const ids = this.db.transactionSync(() => {
      this.db.exec("UPDATE tx_records SET state='aborted' WHERE state='open'");
      return this.db.exec("SELECT tx_id FROM tx_records ORDER BY tx_id").map((r) => r.tx_id as string);
    });
    await Promise.all(ids.map((id) => this.driveFinalize(id, rpc, meta)));
  }
}
