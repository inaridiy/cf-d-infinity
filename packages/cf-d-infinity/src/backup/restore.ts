// 復元の進行役 (I8、Q12)。バックアップを、1 度も使われていないデータベースに入れる。元のデータベースは読みも書きもしない。
//
// 1. 目録を読む。形式の版を知らなければ断る。部品の大きさから、Region の数と境界を決める。
// 2. MetaDO が、使われたことがないことの検査と「復元中」の記録を 1 つのトランザクションで行う。以後は公開まで、カタログも
//    経路も貸さない。利用者は、途中の表を決して見ない (restoreAtomic)。別のバックアップの復元は断る。
// 3. Region を Split の子と同じ道で作る: 水和待ちで作り、部品を自分の区間で切って入れ、時計の下限 T を継いで受け付け始める。
//    戻した Region の確定は必ず T より後になり、戻した行を正しく上書きする (afterRestore)。
// 4. 全 Region が受け付け始めたことを確かめてから、MetaDO がカタログ・採番・経路を 1 つのトランザクションで公開する。
// 5. 復元の前からあった Region を退役させる。古い経路を持つ Worker は、そこで経路を取り直す。
//
// 進行役は何も持たない。消えれば、同じ id で呼び直した者が、MetaDO の記録と Region の状態から続きを進める。途中で
// バックアップが消されると、復元は公開できないまま残る。そのデータベースは使えないので、別の接頭辞でやり直す。

import { compareBytes } from "../codec/key";
import { KEYSPACE_END, KEYSPACE_START, type KeySpan, type RegionDescriptor } from "../contracts/phase1";
import { ConflictError, NotOwnerError, SqlError } from "../errors";
import type { RestoreRecord } from "../meta/meta-kernel";
import type { ChildOrigin } from "../region/region-kernel";
import { sleep } from "../runtime";
import { drainPool, MAX_REGION_CONCURRENCY } from "../txn/fan-out";
import { deliver } from "../txn/txdo";
import type { BackupServices } from "./backup";
import { assertBackupId, decodeManifest, hexToBytes, manifestKey, partSpan, sha256Hex, type BackupManifest, type BackupPart } from "./format";

export interface RestoreServices extends BackupServices {
  /** Region を水和待ちの状態で作る (Split の子と同じ)。同じ Region への再送は無害であること。 */
  provision(child: RegionDescriptor, origin: ChildOrigin): Promise<void>;
}
export interface RestoreOptions {
  /** 復元先の Region の数。省けば、部品の大きさの合計を regionBytes で割って決める。 */
  readonly regions?: number;
  readonly regionBytes?: number;
  /** 1 回の実行に渡す部品の数。 */
  readonly taskParts?: number;
  readonly maxTaskAttempts?: number;
}
export interface RestoreResult {
  readonly backupId: string;
  readonly pinTs: string;
  readonly regions: number;
  readonly rows: number;
  readonly bytes: number;
}
/** Region 1 つに入れる部品の大きさの目安。 */
export const DEFAULT_RESTORE_REGION_BYTES = 1 << 30;
const DEFAULT_TASK_PARTS = 64;
const MAX_RESTORE_REGIONS = 4096;

/**
 * 復元先の Region の区間を、部品の大きさが均等になるように決める。境界は部品の境目に置く。境目が足りなければ、
 * Region の数は頼まれた数より少なくなる。
 */
export function planRestoreLayout(parts: readonly BackupPart[], regions?: number, regionBytes = DEFAULT_RESTORE_REGION_BYTES): KeySpan[] {
  const total = parts.reduce((n, p) => n + p.bytes, 0);
  const wanted = regions ?? Math.max(1, Math.ceil(total / regionBytes));
  if (!Number.isSafeInteger(wanted) || wanted < 1 || wanted > MAX_RESTORE_REGIONS)
    throw new RangeError(`regions must be an integer from 1 to ${MAX_RESTORE_REGIONS}`);
  const borders: Uint8Array[] = [];
  let before = 0;
  for (const p of parts) {
    // この部品の手前で切ると、手前の量が次の目標に届くか。
    if (before > 0 && borders.length < wanted - 1 && before >= ((borders.length + 1) * total) / wanted) borders.push(hexToBytes(p.start));
    before += p.bytes;
  }
  const cuts = [KEYSPACE_START, ...borders.filter((b) => compareBytes(b, KEYSPACE_START) > 0), KEYSPACE_END];
  return cuts.slice(0, -1).map((startKey, i) => ({ startKey, endKey: cuts[i + 1]! }));
}

export class RestoreDriver {
  constructor(
    private readonly services: RestoreServices,
    private readonly options: RestoreOptions = {},
  ) {}

  async restore(backupId: string, opts: { regions?: number } = {}): Promise<RestoreResult> {
    assertBackupId(backupId);
    const { backups, meta, cache, faults = {}, digest = sha256Hex } = this.services;
    const object = await deliver(() => backups.get(manifestKey(backupId)));
    if (!object) throw new SqlError(`no such backup: ${backupId}`, "SQLITE_ERROR");
    const bytes = new Uint8Array(await object.arrayBuffer());
    const manifest = decodeManifest(bytes);
    if (manifest === "deleted") throw new SqlError(`backup "${backupId}" was deleted`, "SQLITE_ERROR");
    const pinTs = hexToBytes(manifest.pinTs);
    let record = await meta.beginRestore({
      backupId,
      manifestSha256: await digest(bytes),
      pinTs,
      catalog: manifest.catalog,
      rowids: manifest.rowids,
      spans: planRestoreLayout(manifest.parts, opts.regions ?? this.options.regions, this.options.regionBytes),
    });
    if (record.state === "restoring") {
      if (faults.routesBeforeHydration) {
        await this.eachRegion(record, (region) => this.activate(record, region));
        await meta.publishRestore(backupId);
        await this.eachRegion(record, (region) => this.hydrate(manifest, region));
      } else
        await this.eachRegion(record, async (region) => {
          await this.hydrate(manifest, region);
          await this.activate(record, region);
        });
      record = await meta.publishRestore(backupId);
    }
    if (record.state === "published") {
      await this.retireInitial(record);
      await meta.finishRestore(backupId);
    }
    // 復元を進めた Worker の写しは、空だった頃のカタログと経路を持っている。
    const stale = await cache.routes.get().catch(() => undefined);
    if (stale) await cache.routes.renew(stale).catch(() => undefined);
    await cache.catalog.reload().catch(() => undefined);
    return { backupId, pinTs: manifest.pinTs, regions: record.regions.length, rows: manifest.rows, bytes: manifest.bytes };
  }

  private async eachRegion(record: RestoreRecord, work: (region: RegionDescriptor) => Promise<void>) {
    const origin = this.origin(record);
    await drainPool([...record.regions], MAX_REGION_CONCURRENCY, async (region) => {
      await this.services.provision(region, origin);
      await work(region);
    });
  }
  private origin(record: RestoreRecord): ChildOrigin {
    return { splitId: `restore-${record.backupId}`, parentRegionId: `backup-${record.backupId}`, schemaEpoch: record.schemaEpoch };
  }

  /** Region の区間に掛かる部品を、まだ入れていないページから順に入れる。 */
  private async hydrate(manifest: BackupManifest, region: RegionDescriptor) {
    const { rpc, executor } = this.services;
    const { taskParts = DEFAULT_TASK_PARTS } = this.options;
    const status = await rpc(region.regionId, "status");
    if (status.hydrated) return;
    const { startKey, endKey } = region.span;
    const needed = manifest.parts.filter((p) => {
      const span = partSpan(p);
      return p.key !== null && compareBytes(span.endKey, startKey) > 0 && compareBytes(span.startKey, endKey) < 0;
    });
    const task = { backupId: manifest.backupId, pinTs: hexToBytes(manifest.pinTs), region, total: needed.length };
    if (!needed.length) {
      await this.retrying(() => executor.runRestore({ ...task, parts: [], first: 0 }));
      return;
    }
    for (let from = status.hydratedPages; from < needed.length; ) {
      const first = from;
      from = await this.retrying(() => executor.runRestore({ ...task, parts: needed.slice(first, first + taskParts), first }));
      if (from <= first) throw new ConflictError("the restore makes no progress");
    }
  }
  /** 時計の下限 T を継がせ、要求を受け付けさせる。済んでいれば何も変わらない。 */
  private async activate(record: RestoreRecord, region: RegionDescriptor) {
    const { schemaEpoch } = record;
    await this.services.rpc(region.regionId, "inheritClockFloor", record.pinTs, 0, { schemaEpoch, minSchemaEpoch: schemaEpoch, backfill: null });
  }

  /**
   * 復元の前からあった Region を、Split の親と同じ手順 (Drain・凍結・退役) で退役させる。1 度も起きていない Region は、
   * 経路に無いので以後も起きない。表が 1 つも無かったので、予約も行も持っていない。
   */
  private async retireInitial(record: RestoreRecord) {
    const { rpc } = this.services;
    const splitId = this.origin(record).splitId;
    for (const { regionId } of record.initial) {
      try {
        await rpc(regionId, "beginDrain", splitId);
        await rpc(regionId, "freeze", splitId);
        await rpc(regionId, "retireDeleteAll");
      } catch (e) {
        if (!(e instanceof NotOwnerError)) throw e;
      }
    }
  }

  private async retrying<T>(run: () => Promise<T>): Promise<T> {
    const { runtime } = this.services;
    const { maxTaskAttempts = 5 } = this.options;
    let last: unknown;
    for (let attempt = 0; attempt < maxTaskAttempts; attempt++) {
      if (attempt) await sleep(runtime, Math.ceil(2 ** attempt * (0.5 + runtime.random() / 2)));
      try {
        return await run();
      } catch (e) {
        // 無い部品・合わない部品・Region の状態の食い違いは、やり直しても変わらない。
        if (e instanceof SqlError || e instanceof NotOwnerError) throw e;
        last = e;
      }
    }
    throw last;
  }
}
