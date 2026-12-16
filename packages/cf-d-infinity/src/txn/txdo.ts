import { ConflictError, NotOwnerError } from "../errors";
import { compareHlc, type HlcBytes } from "../hlc";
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
interface RecoveryMeta {
  isRegionRetired(regionId: string): boolean;
  finishDdl(txId: string, commit: boolean): void;
}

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

// tx_id ごとに移動しない決定を一つだけ持つ。ACK は決定と同じ SQLite に記録する。
export class TxDO {
  constructor(
    private readonly db: SqliteKvBackend,
    readonly faults: TxFaults = {},
  ) {
    db.transactionSync(() => {
      db.exec(`CREATE TABLE IF NOT EXISTS tx_records(tx_id TEXT PRIMARY KEY,read_ts BLOB NOT NULL,
        expires_at_ms INTEGER NOT NULL,state TEXT NOT NULL,commit_ts BLOB,ddl_pending INTEGER NOT NULL)`);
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
          old.ddl_pending !== Number(ddl) ||
          JSON.stringify(this.participants(txId)) !== JSON.stringify([...participants].sort())
        ) {
          throw new ConflictError("different registration");
        }
        return;
      }
      this.db.exec("INSERT INTO tx_records VALUES(?,?,?,'open',NULL,?)", txId, readTs, expiresAtMs, Number(ddl));
      for (const id of participants)
        this.db.exec("INSERT INTO participants(tx_id,region_id) VALUES(?,?)", txId, id);
    });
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
    return this.db.transactionSync(() => {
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
  }

  async driveFinalize(txId: string, rpc: RegionRpc, meta: RecoveryMeta, replyToClient = false) {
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
            meta.isRegionRetired(id)
          ))
            throw e;
        }
        this.recordParticipantAck(txId, id);
      }),
    );
    // Q7 の公開までが DDL の確定。全 Region の ACK 後に再起動しても公開を再送する。
    if (this.record(txId)?.ddl_pending) {
      meta.finishDdl(txId, outcome.state === "committed");
      this.db.exec("UPDATE tx_records SET ddl_pending=0 WHERE tx_id=?", txId);
    }
  }

  async recoverOnRestart(rpc: RegionRpc, meta: RecoveryMeta) {
    const ids = this.db.transactionSync(() => {
      this.db.exec("UPDATE tx_records SET state='aborted' WHERE state='open'");
      return this.db.exec("SELECT tx_id FROM tx_records ORDER BY tx_id").map((r) => r.tx_id as string);
    });
    await Promise.all(ids.map((id) => this.driveFinalize(id, rpc, meta)));
  }
}
