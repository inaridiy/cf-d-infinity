// TxDO: 取引の決定を持つ DO。名前は tx-stripe-<n> (src/txn/tx-router.ts) で、数は 64 に固定。
//
// - 冷えた起動では、既に期限を過ぎた未決定の取引だけを中止し、未配達の決定を配る (TxDO.prepareRecoveryOnRestart)。
//   未期限の open 取引は残し、アラームで期限を監視する (Cloudflare DO の無通信退避で生存中の取引内 DDL を殺さない)。
//   blockConcurrencyWhile の中で最初の要求より前に同期部分とアラーム予約を終え、残件の配達は waitUntil へ回す。
// - 取引の期限・配り直し・記録の回収は 1 つのアラームに多重化する (src/txn/tx-alarm.ts)。アラームは forget を呼ばない。

import { DurableObject } from "cloudflare:workers";
import type { AlarmScheduler } from "../do-alarm";
import type { MetaRpc } from "../meta/meta-kernel";
import type { RegionRpc } from "../region/region-kernel";
import { systemRuntime, type Runtime } from "../runtime";
import type { SqliteKvBackend } from "../storage/backend";
import { TxAlarmMultiplexer, type TxAlarmOptions, type TxAlarmReport } from "../txn/tx-alarm";
import { TxDO, type CommitAndFinalizeRequest } from "../txn/txdo";
import { doAlarmScheduler } from "./region-do";
import { cloudflareSqlite } from "./sqlite-storage-adapter";
import {
  isActiveTxDoId,
  kernelEnvelope,
  servicesFromEnv,
  TX_METHODS,
  type DinfEnv,
  type KernelEnvelope,
} from "./worker-rpc";

const TX_METHOD_SET: ReadonlySet<string> = new Set(TX_METHODS);

export interface TxHostDeps {
  readonly db: SqliteKvBackend;
  readonly scheduler: AlarmScheduler;
  readonly runtime: Runtime;
  readonly rpc: RegionRpc;
  readonly meta: MetaRpc;
  readonly alarm?: TxAlarmOptions;
}

/** TxDO の DO の中身 (Cloudflare の型に依らない。試験は直接これを使う)。 */
export class TxHost {
  readonly tx: TxDO;
  readonly mux: TxAlarmMultiplexer;

  constructor(private readonly deps: TxHostDeps) {
    this.mux = new TxAlarmMultiplexer(deps.runtime, deps.scheduler, deps.alarm);
    this.tx = new TxDO(deps.db, {}, { runtime: this.mux.runtime, finalize: (txId) => this.mux.finalize(txId) });
    this.mux.attach(this.tx, deps.rpc, deps.meta);
  }

  /**
   * 冷えた起動の回復を始める。期限切れ取引の中止は同期に終わり、未期限の取引はアラームで保持する。
   * 残件がないときは ready でアラーム整頓まで終え、残件の配達 (delivery) だけ DinfTx が ctx.waitUntil で後ろへ回す。
   */
  startOnColdBoot(): { readonly ready: Promise<void>; readonly delivery: Promise<void> } {
    return this.mux.startOnColdBoot();
  }

  /** 冷えた起動の回復を始め、配達とアラーム整頓の終わりまで待つ約束を返す。 */
  recover(): Promise<void> {
    return this.mux.recoverOnRestart();
  }

  call(method: string, args: unknown[]): Promise<KernelEnvelope<unknown>> {
    return kernelEnvelope(async () => {
      if (!TX_METHOD_SET.has(method)) throw new TypeError(`unknown tx method: ${method}`);
      const { tx } = this;
      try {
        switch (method) {
          case "register":
            return tx.register(...(args as Parameters<TxDO["register"]>));
          case "decideCommit":
            return tx.decideCommit(...(args as Parameters<TxDO["decideCommit"]>));
          case "decideAbort": {
            const out = tx.decideAbort(...(args as Parameters<TxDO["decideAbort"]>));
            if (tx.hasAnyTxRecords()) this.mux.noteDecidedRecord();
            return out;
          }
          case "inquireOrAbortExpired": {
            const out = tx.inquireOrAbortExpired(...(args as Parameters<TxDO["inquireOrAbortExpired"]>));
            if (out.state === "aborted" && tx.hasAnyTxRecords()) this.mux.noteDecidedRecord();
            return out;
          }
          case "forget":
            return tx.forget(...(args as Parameters<TxDO["forget"]>));
          case "commitAndFinalize": {
            const [req] = args as [CommitAndFinalizeRequest];
            try {
              const commitTs = await tx.commitAndFinalize(req, this.deps.rpc, this.deps.meta);
              if (tx.hasAnyTxRecords()) this.mux.noteDecidedRecord();
              return commitTs;
            } catch (e) {
              // 確定永続化後に配達失敗した場合もアラームで配り直し、さらに gcDecidedTxns を確実に起動する。
              if (tx.inquireOrAbortExpired(req.txId, -Infinity).state !== "open") {
                this.mux.noteUndelivered(req.txId);
              }
              throw e;
            }
          }
          default: {
            const [txId, replyToClient] = args as [string, boolean | undefined];
            try {
              await tx.driveFinalize(txId, this.deps.rpc, this.deps.meta, replyToClient);
            } catch (e) {
              // 呼び出し側には失敗を返し、配り直しはアラームが引き受ける。
              this.mux.noteUndelivered(txId);
              throw e;
            }
            return undefined;
          }
        }
      } finally {
        // register や noteUndelivered が積んだ setAlarm を RPC 応答前に待ち終える。
        await this.mux.flushAlarm();
      }
    });
  }

  alarm(): Promise<TxAlarmReport> {
    return this.mux.alarm();
  }
}

/** TxDO の DO (wrangler.jsonc の class_name)。 */
export class DinfTx extends DurableObject<DinfEnv> {
  private readonly host?: TxHost;
  private readonly activeInPrefix: boolean;
  private recovery: Promise<void> = Promise.resolve();

  constructor(ctx: DurableObjectState, env: DinfEnv) {
    super(ctx, env);
    this.activeInPrefix = isActiveTxDoId(ctx.id, env);
    if (!this.activeInPrefix) {
      void ctx.blockConcurrencyWhile(() => ctx.storage.deleteAlarm());
      return;
    }
    const runtime = systemRuntime;
    const { rpc, meta } = servicesFromEnv(env, runtime);
    const host = new TxHost({
      db: cloudflareSqlite(ctx.storage),
      scheduler: doAlarmScheduler(ctx.storage),
      runtime,
      rpc,
      meta,
    });
    this.host = host;
    void ctx.blockConcurrencyWhile(async () => {
      // 開いていた取引の中止と空起動時のアラーム整頓はここで終える。残件の配達だけは 30 秒上限を避けて waitUntil で後ろへ回す。
      const { ready, delivery } = host.startOnColdBoot();
      await ready;
      this.recovery = delivery;
      ctx.waitUntil(delivery);
    });
  }

  call(method: string, args: unknown[]) {
    if (!this.host) {
      return kernelEnvelope(() => {
        throw new Error("TxDO belongs to a retired DINF_DO_NAME_PREFIX");
      });
    }
    return this.host.call(method, args);
  }
  async alarm() {
    if (!this.activeInPrefix || !this.host) {
      await this.ctx.storage.deleteAlarm();
      return;
    }
    await this.recovery.catch(() => {});
    await this.host.alarm();
  }
}
