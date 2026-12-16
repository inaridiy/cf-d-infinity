// TxDO: 取引の決定を持つ DO。名前は tx-stripe-<n> (src/txn/tx-router.ts) で、数は 64 に固定。
//
// - 冷えた起動では、前の実行で開いていた取引を全て中止して決定を配る (TxDO.recoverOnRestart)。中止の印付けは同期で、
//   blockConcurrencyWhile の中で最初の要求より前に終わる。決定の配達は後ろで続け、失敗はアラームが配り直す。
// - 取引の期限・配り直し・記録の回収は 1 つのアラームに多重化する (src/txn/tx-alarm.ts)。アラームは forget を呼ばない。

import { DurableObject } from "cloudflare:workers";
import type { MetaRpc } from "../meta/meta-kernel";
import type { RegionRpc } from "../region/region-kernel";
import { systemRuntime, type Runtime } from "../runtime";
import type { SqliteKvBackend } from "../storage/backend";
import { TxAlarmMultiplexer, type AlarmScheduler, type TxAlarmOptions, type TxAlarmReport } from "../txn/tx-alarm";
import { TxDO } from "../txn/txdo";
import { doAlarmScheduler } from "./region-do";
import { cloudflareSqlite } from "./sqlite-storage-adapter";
import { kernelEnvelope, servicesFromEnv, TX_METHODS, type DinfEnv, type KernelEnvelope } from "./worker-rpc";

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
    this.mux = new TxAlarmMultiplexer(deps.runtime, deps.db, deps.scheduler, deps.alarm);
    this.tx = new TxDO(deps.db, {}, { runtime: this.mux.runtime, finalize: (txId) => this.mux.finalize(txId) });
    this.mux.attach(this.tx, deps.rpc, deps.meta);
  }

  /**
   * 冷えた起動の回復を始める。開いていた取引の中止は、この呼び出しの中で同期に終わる (TxDO.recoverOnRestart の最初の
   * 同期の区間)。返す約束は配達の終わり。
   */
  recover(): Promise<void> {
    return this.mux.recoverOnRestart();
  }

  call(method: string, args: unknown[]): Promise<KernelEnvelope<unknown>> {
    return kernelEnvelope(async () => {
      if (!TX_METHOD_SET.has(method)) throw new TypeError(`unknown tx method: ${method}`);
      const { tx } = this;
      switch (method) {
        case "register":
          return tx.register(...(args as Parameters<TxDO["register"]>));
        case "decideCommit":
          return tx.decideCommit(...(args as Parameters<TxDO["decideCommit"]>));
        case "decideAbort":
          return tx.decideAbort(...(args as Parameters<TxDO["decideAbort"]>));
        case "inquireOrAbortExpired":
          return tx.inquireOrAbortExpired(...(args as Parameters<TxDO["inquireOrAbortExpired"]>));
        case "forget":
          return tx.forget(...(args as Parameters<TxDO["forget"]>));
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
    });
  }

  alarm(): Promise<TxAlarmReport> {
    return this.mux.alarm();
  }
}

/** TxDO の DO (wrangler.jsonc の class_name)。 */
export class DinfTx extends DurableObject<DinfEnv> {
  private readonly host: TxHost;
  private recovery: Promise<void> = Promise.resolve();

  constructor(ctx: DurableObjectState, env: DinfEnv) {
    super(ctx, env);
    const runtime = systemRuntime;
    const { rpc, meta } = servicesFromEnv(env, runtime);
    this.host = new TxHost({ db: cloudflareSqlite(ctx.storage), scheduler: doAlarmScheduler(ctx.storage), runtime, rpc, meta });
    void ctx.blockConcurrencyWhile(async () => {
      // 中止の印付けはここで同期に終わる。配達は後ろで続ける (待つと 30 秒の上限で DO が作り直され得る)。
      this.recovery = this.host.recover();
    });
  }

  call(method: string, args: unknown[]) {
    return this.host.call(method, args);
  }
  async alarm() {
    await this.recovery.catch(() => {});
    await this.host.alarm();
  }
}
