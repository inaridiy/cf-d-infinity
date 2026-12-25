// バックアップの進行役 (I8、Q12)。クラスタ全体の、ある 1 つの時刻 T の表を R2 に置く。
//
// 手順の順番は Q12 の backupCut が決める。どれも入れ替えられない。
// 1. カタログの版 E を最初に読む。目録に載せるカタログは、このときの写しである。固定の後に読み直すと、T より後に backfill
//    された索引を public とみなす。
// 2. 全 Region に E を確かめさせながら時刻を発行させ、最大値を T にする。始まる前に成功を返した確定は、どの Region のものも
//    T 以前になる。
// 3. 全 Region で、E を確かめて T を固定する。固定は、T より前の未決定の予約を決着させる。E を締め切った Region が 1 つでも
//    あれば、全て捨てて 1 からやり直す。確かめないと、外して掃除まで済んだ索引を public として写す。
// 4. rowid の採番は、全 Region を固定した後に読む。
// 5. 区間ごとに、部品を写す実行を MppExecutor に頼む (parts.ts)。固定は、終わるまで延ばし続ける。
// 6. 受け取った部品が全キー空間を隙間も重なりもなく覆うことを確かめてから、目録を「無ければ書く」で置く。
//
// 進行役は何も持たない。消えれば、部品は目録に指されないまま残り、同じ id で呼び直すと、新しい試行が新しい T で最初から
// 取り直す。目録が既にあれば、それを答えにする。バックアップが終わっても何も消さない。消すのは deleteBackup だけである。

import { compareBytes } from "../codec/key";
import { KEYSPACE_END, KEYSPACE_START, type KeySpan } from "../contracts/phase1";
import { ConflictError, SqlError, StaleSchemaError } from "../errors";
import { hlcZero, type HlcBytes } from "../hlc";
import type { BackupExecutorRpc } from "../mpp/mpp-executor";
import { DEFAULT_PIN_TTL_MS, holdSnapshot, visitRegions, type PinServices, type SnapshotAt, type SnapshotOptions } from "../mpp/r2-snapshot";
import type { BackupBucket } from "../r2/r2-backend";
import { sleep } from "../runtime";
import { drainPool, MAX_REGION_CONCURRENCY, maxTs, pushToResolve } from "../txn/fan-out";
import { deliver } from "../txn/txdo";
import {
  assertBackupId,
  BACKUP_FORMAT,
  BACKUP_ROOT,
  backupCatalog,
  compactUtc,
  decodeManifest,
  encodeManifest,
  hexToBytes,
  hlcHex,
  infoOf,
  manifestKey,
  partsPrefix,
  type BackupFaults,
  type BackupInfo,
  type BackupManifest,
  type BackupPart,
  type Digest,
} from "./format";
import type { BackupExportResult, BackupExportTask } from "./parts";

export interface BackupServices extends PinServices {
  /** バックアップの置き場。DINF_DO_NAME_PREFIX を付けない R2。 */
  readonly backups: BackupBucket;
  readonly executor: BackupExecutorRpc;
  /** このデータベースの DINF_DO_NAME_PREFIX (無ければ空)。目録に残す。 */
  readonly sourcePrefix: string;
  readonly faults?: BackupFaults;
  /** 省けば Web Crypto の SHA-256。 */
  readonly digest?: Digest;
}
export interface BackupOptions extends SnapshotOptions {
  readonly partBytes?: number;
  /** 部品を写す 1 回の実行が R2 に出す要求の数と、書く量の目安。 */
  readonly maxTaskR2Ops?: number;
  readonly maxTaskBytes?: number;
  /** 1 回の実行を待つ時間。過ぎたら、別の実行を並べて頼む。固定の期限 (pinTtlMs) を超えられない。 */
  readonly taskTimeoutMs?: number;
  readonly maxTaskAttempts?: number;
  /** 同時に頼む実行の数。 */
  readonly concurrency?: number;
  /** deleteBackup が 1 回の呼び出しで消すオブジェクトの上限。 */
  readonly maxDeletes?: number;
}
const DEFAULT_TASK_TIMEOUT_MS = 5 * 60_000;
const DEFAULT_TASK_ATTEMPTS = 5;
const DEFAULT_MAX_DELETES = 20_000;
/** 版が締め切られたなど、最初からやり直せば済む失敗をやり直す回数。 */
const MAX_RESTARTS = 8;
const FULL: KeySpan = { startKey: KEYSPACE_START, endKey: KEYSPACE_END };

/** 部品が、キー順に、全キー空間を隙間も重なりもなく覆うか (completeOnly)。 */
export function tilesKeySpace(parts: readonly BackupPart[]): boolean {
  let at: Uint8Array = KEYSPACE_START;
  for (const p of parts) {
    const start = hexToBytes(p.start);
    const end = hexToBytes(p.end);
    if (compareBytes(start, at) !== 0 || compareBytes(start, end) >= 0) return false;
    at = end;
  }
  return compareBytes(at, KEYSPACE_END) === 0;
}

export class BackupDriver {
  constructor(
    private readonly services: BackupServices,
    private readonly options: BackupOptions = {},
  ) {
    const { pinTtlMs = DEFAULT_PIN_TTL_MS, taskTimeoutMs = DEFAULT_TASK_TIMEOUT_MS } = options;
    if (!(pinTtlMs >= taskTimeoutMs)) throw new RangeError("pinTtlMs must be >= taskTimeoutMs");
  }

  /** id を省けば、時刻から名前を作る。同じ id で呼び直すと、目録があれば同じ答えを返し、無ければ最初から取り直す。 */
  async backup(id?: string): Promise<BackupInfo> {
    const { runtime } = this.services;
    const backupId = id ?? `${compactUtc(runtime.now())}-${runtime.uuid().slice(0, 8)}`;
    assertBackupId(backupId);
    for (let restart = 0; ; restart++) {
      const existing = await this.placedManifest(backupId);
      if (existing) return infoOf(existing);
      try {
        return infoOf(await this.attempt(backupId));
      } catch (e) {
        if (!(e instanceof StaleSchemaError) || restart >= MAX_RESTARTS) throw e;
        // 全 Region に適用した後、公開の前に止まった DDL があれば、代わりに公開まで進める (MppEngine.renewCatalog と同じ)。
        const pending = await this.services.meta.pendingDdlTxId();
        if (pending !== null) await pushToResolve(this.services, pending).catch(() => {});
        await sleep(runtime, Math.ceil(2 ** restart * (0.5 + runtime.random() / 2)));
      }
    }
  }

  private async readManifest(id: string): Promise<BackupManifest | "deleted" | null> {
    const object = await deliver(() => this.services.backups.get(manifestKey(id)));
    return object ? decodeManifest(new Uint8Array(await object.arrayBuffer())) : null;
  }

  /**
   * 既に置かれた目録を、この呼び出しの答えにする唯一の場所。置き場は接頭辞の外で、同じ R2 を使う全てのデータベースが
   * 共有する。別のデータベースの目録を答えにすると、取っていないバックアップを取れたと報告する。
   */
  private async placedManifest(id: string): Promise<BackupManifest | null> {
    const placed = await this.readManifest(id);
    if (placed === "deleted") throw new ConflictError(`backup "${id}" was deleted; its id cannot be used again`);
    if (placed && placed.sourcePrefix !== this.services.sourcePrefix)
      throw new ConflictError(`backup "${id}" belongs to another database (DINF_DO_NAME_PREFIX "${placed.sourcePrefix}"); use another id`);
    return placed;
  }

  private async attempt(backupId: string): Promise<BackupManifest> {
    const { services, options } = this;
    const { meta, rpc, cache, runtime, backups, faults = {} } = services;
    const attempt = runtime.uuid();
    let source = await meta.exportCatalog();
    let rowids = faults.counterBeforePin ? await meta.exportRowids() : undefined;

    const pinEpoch = async () => (faults.pinSkipsEpochCheck ? (await meta.exportCatalog()).schemaEpoch : source.schemaEpoch);
    let schemaEpoch = await pinEpoch();
    const clocks = await visitRegions(services, [FULL], MAX_REGION_CONCURRENCY, async ({ regionId, routeEpoch }, part) => {
      const res = await rpc(regionId, "probe", { routeEpoch, schemaEpoch, minReadTs: cache.observedTs, spans: part });
      return res.readTs!;
    });
    const seen = clocks.map((c) => c.value);
    const pinTs: HlcBytes = !seen.length ? (cache.observedTs ?? hlcZero) : faults.ownClockOnly ? seen[0]! : maxTs(seen);
    schemaEpoch = await pinEpoch();
    const at: SnapshotAt = { pinId: `backup-${backupId}@${attempt}`, pinTs, schemaEpoch };
    const hold = (concurrency: number) =>
      visitRegions(services, [FULL], concurrency, (region, part) => holdSnapshot(services, region, at, part, options));
    try {
      const held = await hold(MAX_REGION_CONCURRENCY);
      let heldAt = runtime.now();
      rowids ??= await meta.exportRowids();
      if (faults.catalogAfterPin) source = await meta.exportCatalog();
      const { catalog, filter, tableIds } = backupCatalog(source.catalog, faults);

      const { pinTtlMs = DEFAULT_PIN_TTL_MS, concurrency = MAX_REGION_CONCURRENCY } = options;
      const keepPins = async () => {
        if (runtime.now() - heldAt < pinTtlMs / 2) return;
        heldAt = runtime.now();
        await hold(1);
      };
      const collected: BackupPart[] = [];
      await drainPool(
        held.flatMap((h) => h.spans),
        concurrency,
        async (span) => {
          for (let from: Uint8Array | null = span.startKey; from; ) {
            await keepPins();
            const task: BackupExportTask = {
              backupId,
              attempt,
              at,
              span: { startKey: from, endKey: span.endKey },
              filter,
              ...(options.partBytes !== undefined ? { partBytes: options.partBytes } : {}),
              ...(options.maxTaskR2Ops !== undefined ? { maxR2Ops: options.maxTaskR2Ops } : {}),
              ...(options.maxTaskBytes !== undefined ? { maxBytes: options.maxTaskBytes } : {}),
            };
            const result: BackupExportResult = await this.retrying(() => services.executor.runBackup(task), (late) => {
              // 諦めた実行の結果は使わない。その部品は、目録に指されないまま R2 に残る。
              if (faults.manifestListsAllParts) collected.push(...late.parts);
            });
            collected.push(...result.parts);
            if (result.next && compareBytes(result.next, from) <= 0 && !result.parts.length)
              throw new ConflictError("the backup makes no progress; raise the R2 request budget of one task");
            from = result.next;
          }
        },
      );
      const parts = collected.sort((a, b) => compareBytes(hexToBytes(a.start), hexToBytes(b.start)));
      if (!faults.manifestListsAllParts && !tilesKeySpace(parts)) throw new ConflictError("the backup parts do not cover the key space exactly once");

      const manifest: BackupManifest = {
        format: BACKUP_FORMAT,
        backupId,
        attempt,
        sourcePrefix: services.sourcePrefix,
        pinTs: hlcHex(pinTs),
        schemaEpoch: source.schemaEpoch,
        createdAtMs: runtime.now(),
        catalog,
        rowids: rowids.filter(([tableId]) => tableIds.has(tableId)),
        parts,
        rows: parts.reduce((n, p) => n + p.rows, 0),
        bytes: parts.reduce((n, p) => n + p.bytes, 0),
      };
      const object = encodeManifest(manifest);
      const key = manifestKey(backupId);
      if (faults.unconditionalManifest) {
        await deliver(() => backups.put(key, object));
        return manifest;
      }
      if (await deliver(() => backups.putIfAbsent(key, object))) return manifest;
      // 先に置かれた目録が答えになる。応答を失った自分の PUT のこともある。
      const placed = await this.placedManifest(backupId);
      if (!placed) throw new ConflictError(`the manifest of backup "${backupId}" disappeared`);
      return placed;
    } finally {
      // 届かなければ期限で外れるので、失敗しても待たない。
      await visitRegions(services, [FULL], MAX_REGION_CONCURRENCY, ({ regionId }) => rpc(regionId, "releaseSnapshotPin", at.pinId)).catch(() => {});
    }
  }

  /** run を、答えが出るまで繰り返す。応答がないだけの実行は、止まったとも続いているとも決めつけない。 */
  private async retrying<T>(run: () => Promise<T>, onLate: (result: T) => void): Promise<T> {
    const { runtime } = this.services;
    const { maxTaskAttempts = DEFAULT_TASK_ATTEMPTS, taskTimeoutMs = DEFAULT_TASK_TIMEOUT_MS } = this.options;
    let last: unknown = new ConflictError("the executor does not answer");
    for (let attempt = 0; attempt < maxTaskAttempts; attempt++) {
      if (attempt) await sleep(runtime, Math.ceil(2 ** attempt * (0.5 + runtime.random() / 2)));
      const work = run();
      let waiting = true;
      try {
        const result = await new Promise<{ value: T } | undefined>((resolve, reject) => {
          const timer = runtime.after(taskTimeoutMs, () => resolve(undefined));
          work
            .then(
              (value) => (waiting ? resolve({ value }) : onLate(value)),
              (e) => (waiting ? reject(e) : undefined),
            )
            .finally(() => runtime.cancel(timer));
        });
        if (result) return result.value;
      } catch (e) {
        if (e instanceof StaleSchemaError || (e instanceof SqlError && !(e instanceof ConflictError))) throw e;
        last = e;
      } finally {
        waiting = false;
      }
    }
    throw last;
  }

  /** 終わったバックアップと、目録の無いもの (進行中か、途中で止まった)。消した後に部品が残っているものも、消せるように出す。 */
  async list(): Promise<BackupInfo[]> {
    const { backups } = this.services;
    const manifests = new Map<string, number>();
    const withParts = new Set<string>();
    for (let cursor: string | undefined; ; ) {
      const at: string | undefined = cursor;
      const page = await deliver(() => backups.listDir({ prefix: BACKUP_ROOT, ...(at === undefined ? {} : { cursor: at }) }));
      for (const { key, size } of page.objects)
        if (key.endsWith(".manifest")) manifests.set(key.slice(BACKUP_ROOT.length, -".manifest".length), size);
      for (const prefix of page.prefixes) withParts.add(prefix.slice(BACKUP_ROOT.length, -1));
      if (!page.truncated) break;
      cursor = page.cursor;
    }
    const out: BackupInfo[] = [];
    for (const id of [...new Set([...manifests.keys(), ...withParts])].sort()) {
      const size = manifests.get(id);
      if (size === undefined) out.push({ id, state: "incomplete" });
      else if (size === 0) {
        if (withParts.has(id)) out.push({ id, state: "deleted" });
      } else {
        const manifest = await this.readManifest(id).catch(() => null);
        out.push(manifest && manifest !== "deleted" ? infoOf(manifest) : { id, state: manifest === "deleted" ? "deleted" : "complete" });
      }
    }
    return out;
  }

  /**
   * 消した印を目録の場所に置いてから、id の部品を全て消す。印は残すので、進行中の試行も、後から届く目録の PUT も、この id の
   * バックアップを作れない。何度呼んでもよく、印の後に届いた部品は次の呼び出しが消す。more は、上限のために残りがあること。
   */
  async delete(id: string): Promise<{ deleted: number; more: boolean }> {
    assertBackupId(id);
    const { backups, faults = {} } = this.services;
    const { maxDeletes = DEFAULT_MAX_DELETES } = this.options;
    const key = manifestKey(id);
    const prefix = partsPrefix(id);
    if (!(await deliver(() => backups.head(key))) && !(await deliver(() => backups.list({ prefix }))).objects.length)
      throw new SqlError(`no such backup: ${id}`, "SQLITE_ERROR");
    if (faults.deleteWithoutTombstone) await deliver(() => backups.delete(key));
    else await deliver(() => backups.put(key, new Uint8Array(0)));
    let deleted = 0;
    for (;;) {
      const page = await deliver(() => backups.list({ prefix }));
      const keys = page.objects.map((o) => o.key).slice(0, maxDeletes - deleted);
      if (!keys.length) return { deleted, more: false };
      await deliver(() => backups.deleteMany(keys));
      deleted += keys.length;
      if (deleted >= maxDeletes) return { deleted, more: true };
    }
  }
}
