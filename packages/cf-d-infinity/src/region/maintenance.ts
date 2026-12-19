// RegionDO のアラームが行う保守 (本番)。SimCluster.maintain の 1 回分を、DO の中で時刻から回せる形にしたもの。
//
// 1 回の実行で行うこと:
//   (a) 未フラッシュの WAL を seq 順に R2 へ流す (flushRegionWalToR2)。GC は R2 に届いた WAL の分だけ進められる。
//   (b) 前回の .sst から WAL が閾値を超えて伸びていれば .sst を作り直す (buildRegionSst)。Split の水和が親を読まずに済む。
//   (c) 読まれなくなった世代・墓標・確定結果を回収する (gcOldestGeneration・gcTombstones・gcEndedTxns)。
//   (d) R2 の古い .sst・WAL と、退役した祖先の列を片付ける (collectRegionGarbage)。1 回につき LIST を 3 つ以上出すので、フラッシュの
//       たびには行わない。新しく要らなくなるものが出るのは .sst を作り直したときなので、その回と、猶予や固定の期限が切れたものを
//       拾うための一定の周期 (r2GcIntervalMs)、消し残しがあるとき、アラームを止める前の最後の回にだけ行う。
//   (e) 次のアラームの時刻を決める。仕事が残っていればすぐ、書込から保持期間が過ぎるまでは間をあけて、その後は止める
//       (次の書込が改めて起こす)。
//
// 本番には Worker をまたいだ「開いている取引の一覧」がない。読取時刻の下限 (lowWater) は時刻だけで決める:
// 保持期間 OLTP_RETENTION_MS は、OLTP 取引の最長の寿命と Region 間の時計のずれ (DEFAULT_MAX_CLOCK_OFFSET_MS) の和より長い。
// これより古い readTs の読取は SnapshotTooOldError になる (文書化した資源上限)。進行中の backfill の固定
// (store.backfillPin) は MvccStore が自分で守り、ほかの固定 (Q6 の snapshotPin など) は extraPinTs で足せる。

import { NotOwnerError } from "../errors";
import { decodeHlc, DEFAULT_MAX_CLOCK_OFFSET_MS, encodeHlc, type HlcBytes } from "../hlc";
import type { MetaRpc } from "../meta/meta-kernel";
import type { R2BucketBackend } from "../r2/r2-backend";
import { buildRegionSst, collectRegionGarbage, flushRegionWalToR2 } from "../r2/wal-sst";
import type { Runtime } from "../runtime";
import type { SqliteKvBackend } from "../storage/backend";
import { isSingleWriterTxId, pushToResolve } from "../txn/fan-out";
import type { TxRpc } from "../txn/txdo";
import { OUTCOME_RETENTION_MS, type Lifecycle, type RegionKernel, type RegionRpc } from "./region-kernel";

/** OLTP の読取を守る保持期間の既定値 (ms)。 */
export const OLTP_RETENTION_MS = 120_000;
/** OLTP 取引の寿命の上限 (Write-Intent の既定の期限と同じ。src/txn/txn-client.ts)。保持期間はこれとずれの和より長くする。 */
export const MAX_OLTP_TXN_MS = 30_000;
/** 前回の .sst からこの件数を超えて WAL が伸びたら .sst を作り直す。 */
export const DEFAULT_SST_REBUILD_WAL_ENTRIES = 4096;
/** 書込の後、WAL を R2 へ流すまでの待ち。 */
export const DEFAULT_FLUSH_DELAY_MS = 2_000;
/** 仕事がないときに、保持期間の満了を待って回す間隔。 */
export const DEFAULT_IDLE_TICK_MS = 30_000;
/** .sst を作り直していなくても R2 の回収を行う間隔。 */
export const DEFAULT_R2_GC_INTERVAL_MS = 60_000;
/** 1 回の実行で回収する件数の上限 (DO の 1 回の実行を短く保つ)。 */
export const DEFAULT_GC_LIMIT = 1024;

export interface RegionMaintenanceOptions {
  readonly retentionMs?: number;
  /** 追加の読取の固定 (Q6 の snapshotPin など)。null なら固定なし。 */
  readonly extraPinTs?: () => HlcBytes | null;
  readonly sstRebuildWalEntries?: number;
  readonly snapshotPageBytes?: number;
  readonly flushDelayMs?: number;
  readonly idleTickMs?: number;
  readonly gcLimit?: number;
  readonly r2GcIntervalMs?: number;
  /** R2 の古い .sst・WAL・退役済み祖先の回収に使う MetaDO (省略時は DO 内 GC のみ)。 */
  readonly meta?: () => MetaRpc;
  /** 暗黙登録 2PC (Q2c) の期限切れ孤児予約を TxDO へ照会・決着させるための TxRpc (省略時は Single-Writer のみ回収)。 */
  readonly tx?: () => TxRpc;
  /** 保守による孤児 intent 解決 (finalize2pc / resolveSingleWriter) 後に揮発ロックを解放するフック (Q2d)。 */
  readonly onFinalizeTx?: (txId: string, ts?: HlcBytes) => void;
}

export interface MaintenanceReport {
  readonly lifecycle: Lifecycle;
  readonly flushedSeq: number;
  /** 作り直した .sst の目録のキー。 */
  readonly sst: string | null;
  readonly dropped: number;
  readonly tombstones: number;
  readonly ended: number;
  /** R2 から回収したオブジェクト数。 */
  readonly r2Deleted: number;
  /** 次のアラームの時刻 (DO の時計)。null なら止める。 */
  readonly nextAtMs: number | null;
}

/** 同じ DO の RegionKernel を RegionRpc として呼ぶ (自分自身への RPC を送らない)。 */
export function localRegionRpc(
  regionId: string,
  kernel: () => RegionKernel,
  onFinalizeTx?: (txId: string, ts?: HlcBytes) => void,
): RegionRpc {
  const rpc = async (id: string, method: string, ...args: unknown[]) => {
    if (id !== regionId) throw new NotOwnerError(id, 0, `region ${regionId} cannot serve ${id} locally`);
    const k = kernel();
    const out = Reflect.apply((k as unknown as Record<string, (...a: unknown[]) => unknown>)[method]!, k, args);
    if (onFinalizeTx && method === "finalize2pc") {
      const req = args[0] as { txId: string };
      const res = out as { decision: "commit"; commitTs: HlcBytes } | { decision: "abort" };
      onFinalizeTx(req.txId, res.decision === "commit" ? res.commitTs : k.current());
    }
    return out;
  };
  return rpc as unknown as RegionRpc;
}

const STATE_TABLE = "dinf_region_maintenance";

/**
 * RegionDO の保守。状態 (最後の .sst の seq、最後に書込を見た時刻、次に R2 の回収を行う時刻) は同じ DO の SQLite に持つ。DO は
 * アラームの合間に何度でも退避されるので、メモリに持つと、起きるたびに R2 の回収をやり直してしまう。
 */
export class RegionMaintenance {
  private readonly retentionMs: number;
  private readonly sstEvery: number;
  private readonly flushDelayMs: number;
  private readonly idleTickMs: number;
  private readonly gcLimit: number;
  private readonly r2GcIntervalMs: number;

  constructor(
    private readonly regionId: string,
    private readonly kernel: () => RegionKernel,
    private readonly r2: R2BucketBackend,
    private readonly db: SqliteKvBackend,
    private readonly runtime: Runtime,
    private readonly opts: RegionMaintenanceOptions = {},
  ) {
    this.retentionMs = opts.retentionMs ?? OLTP_RETENTION_MS;
    if (!(this.retentionMs > MAX_OLTP_TXN_MS + DEFAULT_MAX_CLOCK_OFFSET_MS))
      throw new RangeError("retentionMs must outlast OLTP transactions and clock skew");
    this.sstEvery = opts.sstRebuildWalEntries ?? DEFAULT_SST_REBUILD_WAL_ENTRIES;
    this.flushDelayMs = opts.flushDelayMs ?? DEFAULT_FLUSH_DELAY_MS;
    this.idleTickMs = opts.idleTickMs ?? DEFAULT_IDLE_TICK_MS;
    this.gcLimit = opts.gcLimit ?? DEFAULT_GC_LIMIT;
    this.r2GcIntervalMs = opts.r2GcIntervalMs ?? DEFAULT_R2_GC_INTERVAL_MS;
    for (const n of [this.sstEvery, this.flushDelayMs, this.idleTickMs, this.gcLimit, this.r2GcIntervalMs])
      if (!Number.isSafeInteger(n) || n < 1) throw new RangeError("maintenance option");
    db.exec(`CREATE TABLE IF NOT EXISTS ${STATE_TABLE}(k TEXT PRIMARY KEY, v INTEGER NOT NULL)`);
  }

  private get(k: string): number | undefined {
    return this.db.exec(`SELECT v FROM ${STATE_TABLE} WHERE k=?`, k)[0]?.v as number | undefined;
  }
  private set(k: string, v: number) {
    this.db.exec(`INSERT INTO ${STATE_TABLE}(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v`, k, v);
  }

  /** 書込を受けた後のアラームの時刻 (まだ予約がなければこれで予約する)。 */
  afterWriteAt(): number {
    return this.runtime.now() + this.flushDelayMs;
  }

  /** 保守の 1 回分。退役した Region では何もせず止める。水和中の子は公開まで待つ。 */
  async tick(): Promise<MaintenanceReport> {
    const { regionId, r2, runtime } = this;
    const wall = runtime.now();
    const lifecycle = this.kernel().lifecycle;
    const idle = { flushedSeq: 0, sst: null, dropped: 0, tombstones: 0, ended: 0, r2Deleted: 0 };
    if (lifecycle === "retired") return { lifecycle, ...idle, nextAtMs: null };
    if (lifecycle === "hydrating") return { lifecycle, ...idle, nextAtMs: wall + this.idleTickMs };

    const rpc = localRegionRpc(regionId, this.kernel, this.opts.onFinalizeTx);
    let flushedSeq = 0;
    let sst: string | null = null;
    let dropped = 0;
    let tombstones = 0;
    let ended = 0;
    let r2Deleted = 0;
    let r2HasMore = false;
    let expiredHasMore = false;
    try {
      flushedSeq = await flushRegionWalToR2(rpc, r2, regionId);
      if (flushedSeq - (this.get("last_sst_seq") ?? 0) >= this.sstEvery) {
        const built = await buildRegionSst(rpc, r2, regionId, runtime.uuid(), this.opts.snapshotPageBytes);
        this.set("last_sst_seq", built.seq);
        sst = built.key;
      }
      // 期限を過ぎた孤立予約 (Single-Writer と暗黙登録 2PC) を解放する (Q2b/Q2c)。
      const preRegion = this.kernel();
      if (preRegion.lifecycle !== "retired") {
        const expiredNowMs = decodeHlc(preRegion.issue()).physicalMs;
        const expired = preRegion.listExpiredPrepared(expiredNowMs, 64);
        expiredHasMore = expired.length >= 64;
        for (const { txId, expiresAtMs } of expired) {
          if (isSingleWriterTxId(txId)) {
            const k = this.kernel();
            const res = k.resolveSingleWriter({ txId, abort: false });
            if ("decision" in res) {
              this.opts.onFinalizeTx?.(txId, res.decision === "commit" ? res.commitTs : k.current());
            }
          } else if (this.opts.tx && this.opts.meta) {
            await pushToResolve(
              { tx: this.opts.tx(), rpc, meta: this.opts.meta(), runtime },
              txId,
              { regionId, expiresAtMs },
            );
          }
        }
      }
      // GC は DO の中の同期実行なので、間に他の要求は入らない。
      const region = this.kernel();
      if (region.lifecycle !== "retired") {
        const nowMs = decodeHlc(region.issue()).physicalMs;
        const retention = encodeHlc(Math.max(0, nowMs - this.retentionMs), 0);
        const pin = this.opts.extraPinTs?.() ?? null;
        while (dropped < this.gcLimit && region.store.gcOldestGeneration(retention, pin)) dropped++;
        tombstones = region.store.gcTombstones(this.gcLimit);
        ended = region.gcEndedTxns(undefined, this.gcLimit);
        region.gcStagedWrites();
        if (this.opts.meta && (sst !== null || wall >= (this.get("r2_gc_due_ms") ?? wall) || this.settled(wall))) {
          const collected = await collectRegionGarbage({ rpc, meta: this.opts.meta(), r2 }, regionId);
          r2Deleted = collected.deleted;
          r2HasMore = collected.hasMore;
          // 消し残しがあれば、周期を待たずに次の回で続ける。
          this.set("r2_gc_due_ms", r2HasMore ? wall : wall + this.r2GcIntervalMs);
        }
      }
    } catch (e) {
      // 途中で退役したか、まだ公開されていない。次の実行が状態を見直す。
      if (!(e instanceof NotOwnerError)) throw e;
    }
    const nextAtMs = this.nextAt(wall, dropped, tombstones, ended, r2HasMore || expiredHasMore);
    return { lifecycle: this.kernel().lifecycle, flushedSeq, sst, dropped, tombstones, ended, r2Deleted, nextAtMs };
  }

  /**
   * 最後の書込から、旧版 (保持期間) と確定結果 (OUTCOME_RETENTION_MS) を回収できるだけの時間が過ぎ、進行中の backfill も、片付ける
   * 祖先もない。これが真になった回を最後に、次の書込までアラームを止める。
   */
  private settled(wall: number): boolean {
    const region = this.kernel();
    const { seq } = region.status();
    if (seq !== this.get("last_seq")) {
      this.set("last_seq", seq);
      this.set("last_active_ms", wall);
    }
    const lastActive = this.get("last_active_ms") ?? wall;
    const horizon = Math.max(this.retentionMs, OUTCOME_RETENTION_MS) + this.idleTickMs;
    return (
      wall - lastActive >= horizon &&
      !region.store.backfillPin &&
      !region.r2Ancestors().length &&
      !region.hasStagedWrites() &&
      !region.hasIntents()
    );
  }

  /** 次のアラームの時刻。tick の後と、tick が失敗したとき (再試行) に使う。 */
  nextAt(wall = this.runtime.now(), dropped = 0, tombstones = 0, ended = 0, r2HasMore = false): number | null {
    const region = this.kernel();
    if (region.lifecycle === "retired") return null;
    if (region.lifecycle === "hydrating") return wall + this.idleTickMs;
    const { seq, flushedSeq } = region.status();
    // 流し切れなかった WAL か、上限まで回収した (まだ残っている) なら、すぐにもう一度。
    if (seq > flushedSeq || dropped >= this.gcLimit || tombstones >= this.gcLimit || ended >= this.gcLimit || r2HasMore)
      return wall + this.flushDelayMs;
    return this.settled(wall) ? null : wall + this.idleTickMs;
  }
}
