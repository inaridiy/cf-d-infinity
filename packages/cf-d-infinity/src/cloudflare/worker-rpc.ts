// Cloudflare の DO の stub の上の RegionRpc・MetaRpc・TxRpc・SplitServices。
//
// DO の RPC はクラスを運ばない (投げた誤りは Error に、独自の欄は失われる)。ところが取引の層は、誤りのクラス
// (NotOwnerError・StaleSchemaError・RetryableSplitError・ConflictError など) とその欄 (regionId・retiredOrUninitialized・code)
// で分岐する。そこで DO の側は誤りを投げずに封筒 (KernelEnvelope) に包んで返し、こちらで同じクラスに戻す。
//
// 輸送の失敗のうち Cloudflare が retryable と印を付けたもの (DO の再起動・切断。overloaded は除く) は、同じ要求を
// COMMIT_RETRY_BUDGET_MS の内側で送り直す。カーネルはどの要求も「適用後に応答だけを失った再送」に同じ答えを返す作りなので
// (シミュレータの ResponseLost と同じ前提)、送り直してよい。待ちは Runtime で測る。stub は送るたびに namespace から作り直す
// (誤りを返した stub は使い続けない)。

import { bytesToHex } from "../codec/key";
import type { RegionDescriptor } from "../contracts/phase1";
import {
  ConflictError,
  ConstraintError,
  DatabaseRestoringError,
  NotOwnerError,
  ResourceLimitError,
  RetryableSplitError,
  SnapshotTooOldError,
  SqlError,
  StaleSchemaError,
  StorageLayoutError,
  UnsupportedError,
} from "../errors";
import { ClockSkewError } from "../hlc";
import type { MetaKernel, MetaRpc } from "../meta/meta-kernel";
import type { R2BucketBackend } from "../r2/r2-backend";
import { OLTP_RETENTION_MS } from "../region/maintenance";
import { COMMIT_RETRY_BUDGET_MS, type ChildOrigin, type RegionMethod, type RegionRpc } from "../region/region-kernel";
import { sleep, type Runtime } from "../runtime";
import type { SplitServices } from "../split/split-coordinator";
import { checkSplitThreshold, DEFAULT_SPLIT_THRESHOLD_BYTES } from "../split/split-policy";
import { TX_STRIPE_PREFIX, TxRouter, type TxStripeTarget } from "../txn/tx-router";
import { DEFAULT_TX_STRIPES, type TxRpc } from "../txn/txdo";

// ---- 誤りの封筒 ----

/** 運ぶ誤り。クラスの名前、文面、それに誤りの独自の欄のうち値が素朴なもの。 */
export interface KernelWireError {
  readonly name: string;
  readonly message: string;
  readonly fields: Readonly<Record<string, string | number | boolean | null>>;
}
export type KernelEnvelope<T> = { readonly ok: true; readonly value: T } | { readonly ok: false; readonly error: KernelWireError };

function hexToBytes(hex: string): Uint8Array {
  if (hex.length % 2 !== 0) return new Uint8Array(0);
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++) {
    const byte = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
    if (!Number.isFinite(byte)) return new Uint8Array(0);
    out[i] = byte;
  }
  return out;
}

export function encodeKernelError(e: unknown): KernelWireError {
  if (!(e instanceof Error)) return { name: "Error", message: String(e), fields: {} };
  const fields: Record<string, string | number | boolean | null> = {};
  for (const [k, v] of Object.entries(e))
    if (v === null || typeof v === "string" || typeof v === "number" || typeof v === "boolean") fields[k] = v;
  if (e instanceof ConflictError && e.conflictKeys?.length) {
    fields.conflictKeysHex = e.conflictKeys.map(bytesToHex).join(",");
  }
  return { name: e.name, message: e.message, fields };
}

/** 運んだ誤りを、元と同じクラスと欄の誤りに戻す。知らない名前は Error のまま名前だけ写す。 */
export function decodeKernelError(w: KernelWireError): Error {
  const f = w.fields;
  const str = (k: string) => (typeof f[k] === "string" ? (f[k] as string) : "");
  const num = (k: string) => (typeof f[k] === "number" ? (f[k] as number) : 0);
  let e: Error;
  switch (w.name) {
    case "NotOwnerError":
      e = new NotOwnerError(str("regionId"), num("epoch"), w.message, f.retiredOrUninitialized === true);
      break;
    case "StaleSchemaError":
      e = new StaleSchemaError(num("expectedEpoch"), num("actualEpoch"));
      break;
    case "RetryableSplitError":
      e = new RetryableSplitError(str("regionId"), num("retryAfterMs"));
      break;
    case "ConflictError": {
      const raw = typeof f.conflictKeysHex === "string" && f.conflictKeysHex.length > 0 ? f.conflictKeysHex : "";
      const keys = raw ? raw.split(",").map(hexToBytes).filter((k) => k.byteLength > 0) : undefined;
      e = new ConflictError("", keys);
      break;
    }
    case "ConstraintError":
      e = new ConstraintError("");
      break;
    case "SnapshotTooOldError":
      e = new SnapshotTooOldError("");
      break;
    case "UnsupportedError":
      e = new UnsupportedError("");
      break;
    case "ResourceLimitError":
      e = new ResourceLimitError("");
      break;
    case "ClockSkewError":
      e = new ClockSkewError(num("remotePhysicalMs"), num("localPhysicalMs"), num("maxAheadMs"));
      break;
    case "DatabaseRestoringError":
      e = new DatabaseRestoringError(str("backupId"));
      break;
    case "StorageLayoutError":
      e = new StorageLayoutError(num("written"), num("supported"));
      break;
    case "SqlError":
      e = new SqlError("", str("code") || "SQLITE_ERROR");
      break;
    case "RangeError":
      e = new RangeError("");
      break;
    case "TypeError":
      e = new TypeError("");
      break;
    default:
      e = new Error("");
      e.name = w.name;
  }
  e.message = w.message;
  // 文面から作り直した欄 (code を含む) を、送った値に揃える。
  for (const [k, v] of Object.entries(f)) {
    if (k === "conflictKeysHex") continue;
    if (!(k in e) || (e as unknown as Record<string, unknown>)[k] !== v) Object.assign(e, { [k]: v });
  }
  return e;
}

/** DO の側で、カーネルの呼び出しを封筒に包む。 */
export async function kernelEnvelope<T>(run: () => T | Promise<T>): Promise<KernelEnvelope<T>> {
  try {
    return { ok: true, value: await run() };
  } catch (e) {
    return { ok: false, error: encodeKernelError(e) };
  }
}

export function unwrapKernel<T>(env: KernelEnvelope<T>): T {
  if (env.ok) return env.value;
  throw decodeKernelError(env.error);
}

// ---- 呼んでよいメソッド ----
// TS の private は実行時には呼べてしまうので、DO が受け付けるメソッドを名前で限る。

export const REGION_METHODS = [
  "issue",
  "get",
  "batchGet",
  "scan",
  "execCoprocessor",
  "probe",
  "refresh",
  "commit1pc",
  "prepare2pc",
  "finalize2pc",
  "prepareSingleWriter",
  "commitSingleWriter",
  "resolveSingleWriter",
  "acquireVolatileLock",
  "releaseVolatileLocks",
  "stageWriteChunk",
  "outcome",
  "fenceSchemaEpoch",
  "openSchemaEpoch",
  "pinBackfill",
  "applyBackfillBatch",
  "applyUniqueBackfillBatch",
  "sweepIndexBatch",
  "sweepTableBatch",
  "stageUnpublishedBatch",
  "readUnflushedWal",
  "markWalFlushed",
  "status",
  "storageStats",
  "storageStatsPage",
  "exportSnapshotPage",
  "registerSst",
  "holdSnapshot",
  "acquireSnapshotPin",
  "releaseSnapshotPin",
  "r2Retention",
  "r2Ancestors",
  "forgetR2Ancestor",
  "installSnapshotPage",
  "applyReplay",
  "inheritClockFloor",
  "discardChild",
  "beginDrain",
  "drainBlockers",
  "drainBlockerExpiries",
  "listExpiredPrepared",
  "freeze",
  "unfreeze",
  "retireDeleteAll",
] as const satisfies readonly RegionMethod[];
// RegionMethod に足したメソッドをここに書き忘れたら型の検査で落とす。
type MissingRegionMethod = Exclude<RegionMethod, (typeof REGION_METHODS)[number]>;
const regionMethodsComplete: [MissingRegionMethod] extends [never] ? true : MissingRegionMethod = true;
void regionMethodsComplete;

/** WAL を伸ばし得る (保守のアラームを起こす) Region のメソッド。 */
export const REGION_WRITE_METHODS: ReadonlySet<string> = new Set<RegionMethod>([
  "commit1pc",
  "prepare2pc",
  "finalize2pc",
  "prepareSingleWriter",
  "commitSingleWriter",
  "resolveSingleWriter",
  "acquireVolatileLock",
  "releaseVolatileLocks",
  "stageWriteChunk",
  "applyBackfillBatch",
  "applyUniqueBackfillBatch",
  "sweepIndexBatch",
  "sweepTableBatch",
  "stageUnpublishedBatch",
  "installSnapshotPage",
  "applyReplay",
  "inheritClockFloor",
  "registerSst",
  "holdSnapshot",
  "acquireSnapshotPin",
]);

export const META_METHODS = [
  "routes",
  "getCatalog",
  "catalogLeaseWaitMs",
  "expireCatalogLease",
  "startOnlineDdl",
  "onlineDdl",
  "activeOnlineDdl",
  "advanceOnlineDdl",
  "recordOnlineDdl",
  "cancelOnlineDdl",
  "planDdl",
  "reserveDdl",
  "holdDdl",
  "stageDdl",
  "sealDdl",
  "finishDdl",
  "nextTableSweep",
  "recordTableSweep",
  "epochWindow",
  "pendingDdlTxId",
  "allocateRowidBlock",
  "bumpRowidCounter",
  "isRegionRetired",
  "markRegionRetired",
  "reserveSplit",
  "commitSplit",
  "abortSplit",
  "unfinishedSplits",
  "markSplitDelivered",
  "exportCatalog",
  "exportRowids",
  "beginRestore",
  "restoreStatus",
  "publishRestore",
  "finishRestore",
  "ddlWaiting",
  "recordSplitWish",
  "splitWishes",
  "failSplitWish",
  "dropSplitWish",
  "requestSplit",
  "splitRequest",
  "startSplitRequest",
  "abortSplitRequest",
  "nextSplitJob",
  "splitDueMs",
] as const satisfies readonly (keyof MetaKernel)[];
type MissingMetaMethod = Exclude<keyof MetaKernel, (typeof META_METHODS)[number]>;
const metaMethodsComplete: [MissingMetaMethod] extends [never] ? true : MissingMetaMethod = true;
void metaMethodsComplete;

/** オンライン DDL と Split の状態を変える (MetaDO のアラームを起こす) メソッド。 */
export const META_WORK_METHODS: ReadonlySet<string> = new Set<string>([
  "startOnlineDdl",
  "advanceOnlineDdl",
  "recordOnlineDdl",
  "cancelOnlineDdl",
  "reserveDdl",
  "finishDdl",
  "recordTableSweep",
  "reserveSplit",
  "commitSplit",
  "abortSplit",
  "markSplitDelivered",
  "recordSplitWish",
  "requestSplit",
]);

export const TX_METHODS = [
  "register",
  "decideCommit",
  "decideAbort",
  "inquireOrAbortExpired",
  "forget",
  "driveFinalize",
  "commitAndFinalize",
] as const;

/** 同じ DO の MetaKernel を MetaRpc として呼ぶ (自分自身への RPC を送らない)。 */
export function localMetaRpc(kernel: () => MetaKernel): MetaRpc {
  return Object.fromEntries(
    META_METHODS.map((m) => [
      m,
      async (...args: unknown[]) => {
        const k = kernel();
        return Reflect.apply((k as unknown as Record<string, (...a: unknown[]) => unknown>)[m]!, k, args);
      },
    ]),
  ) as unknown as MetaRpc;
}

// ---- stub の形 ----

/** Cloudflare Durable Objects が受け付ける地理配置ヒント。 */
export const DINF_LOCATION_HINTS = [
  "wnam",
  "enam",
  "sam",
  "weur",
  "eeur",
  "apac",
  "apac-ne",
  "apac-se",
  "oc",
  "afr",
  "me",
] as const satisfies readonly DurableObjectLocationHint[];

const LOCATION_HINT_SET: ReadonlySet<string> = new Set(DINF_LOCATION_HINTS);
/**
 * 接頭辞は必ず ":" で終わる。Region などの論理名は ":" を含まないので、DO の名前を最初の ":" で切れば、接頭辞と論理名に
 * 1 通りに戻る。":" が無いと、接頭辞 "x" の "yr0" と接頭辞 "xy" の "r0" が同じ DO になり、"db" と "db:" が同じ R2 の置き場になる。
 */
const DO_NAME_PREFIX_RE = /^[A-Za-z0-9_-]+:$/;

/** DurableObjectNamespace の、ここで使う部分。 */
export interface NamespaceLike<S> {
  idFromName(name: string): unknown;
  get(id: never, options?: { readonly locationHint?: DurableObjectLocationHint }): S;
}
export interface RegionStubLike {
  call(regionId: string, method: string, args: unknown[]): Promise<KernelEnvelope<unknown>>;
  provision(child: RegionDescriptor, origin: ChildOrigin): Promise<KernelEnvelope<void>>;
}
export interface KernelStubLike {
  call(method: string, args: unknown[]): Promise<KernelEnvelope<unknown>>;
}

export interface StubPlacementOptions {
  readonly locationHint?: DurableObjectLocationHint;
  readonly doNamePrefix?: string;
}

export function stubOf<S>(ns: NamespaceLike<S>, name: string, opts?: StubPlacementOptions): S {
  const fullName = opts?.doNamePrefix ? `${opts.doNamePrefix}${name}` : name;
  const id = ns.idFromName(fullName) as never;
  return opts?.locationHint ? ns.get(id, { locationHint: opts.locationHint }) : ns.get(id);
}

/** MetaDO の名前 (クラスタに 1 つ)。 */
export const META_OBJECT_NAME = "meta";

// ---- 再送 ----

/** Cloudflare が付ける印: 送り直してよい輸送の失敗か。overloaded は送り直すと悪化するので除く。 */
export function isRetryableTransport(e: unknown): boolean {
  if (!e || typeof e !== "object") return false;
  const x = e as { retryable?: unknown; overloaded?: unknown };
  return x.retryable === true && x.overloaded !== true;
}

/**
 * 本番 Cloudflare の DO 初回起動直後などに `retryable: true` を付けずに返ることがある一時的な基盤誤り。
 * DO の中身は `kernelEnvelope` で全ての業務・例外を包んで返すため、この形の素の例外は基盤側の一時障害に限られる。
 */
const INTERNAL_ERROR_REF_RE = /^internal error;\s*reference\s*=/i;
const MAX_INTERNAL_ERROR_RETRIES = 4;

export function isTransientInternalError(e: unknown): boolean {
  if (!(e instanceof Error)) return false;
  const x = e as { overloaded?: unknown };
  return x.overloaded !== true && INTERNAL_ERROR_REF_RE.test(e.message);
}

export interface TransportOptions extends StubPlacementOptions {
  readonly runtime: Runtime;
  /** 送り直しを続ける時間の上限。既定 COMMIT_RETRY_BUDGET_MS (確定の再送が届き得る期間)。 */
  readonly budgetMs?: number;
}

/** retryable な輸送の失敗を、期限の内側で間をあけて送り直す。期限を過ぎたら最後の誤りを投げる。 */
export async function withRetry<T>(opts: TransportOptions, send: () => Promise<T>): Promise<T> {
  const { runtime } = opts;
  const budget = opts.budgetMs ?? COMMIT_RETRY_BUDGET_MS;
  const start = runtime.now();
  let delay = 10;
  let internalRetries = 0;
  for (;;) {
    try {
      return await send();
    } catch (e) {
      const retryable = isRetryableTransport(e);
      const transientInternal = !retryable && isTransientInternalError(e) && internalRetries < MAX_INTERNAL_ERROR_RETRIES;
      if (!retryable && !transientInternal) throw e;
      const wait = transientInternal ? Math.max(delay, 50) : delay;
      if (runtime.now() - start + wait > budget) throw e;
      if (transientInternal) internalRetries++;
      await sleep(runtime, wait);
      delay = Math.min(wait * 2, 1_000);
    }
  }
}

// ---- 各 RPC ----

export function regionRpcOverStubs(ns: NamespaceLike<RegionStubLike>, opts: TransportOptions): RegionRpc {
  const rpc = async (regionId: string, method: string, ...args: unknown[]) =>
    unwrapKernel(await withRetry(opts, () => stubOf(ns, regionId, opts).call(regionId, method, args)));
  return rpc as unknown as RegionRpc;
}

export function metaRpcOverStub(ns: NamespaceLike<KernelStubLike>, opts: TransportOptions): MetaRpc {
  return Object.fromEntries(
    META_METHODS.map((m) => [
      m,
      async (...args: unknown[]) => unwrapKernel(await withRetry(opts, () => stubOf(ns, META_OBJECT_NAME, opts).call(m, args))),
    ]),
  ) as unknown as MetaRpc;
}

export function txRouterOverStubs(ns: NamespaceLike<KernelStubLike>, opts: TransportOptions): TxRouter {
  return new TxRouter((name) => {
    const call = async (method: string, args: unknown[]) =>
      unwrapKernel(await withRetry(opts, () => stubOf(ns, name, opts).call(method, args)));
    return Object.fromEntries(TX_METHODS.map((m) => [m, (...args: unknown[]) => call(m, args)])) as unknown as TxStripeTarget;
  });
}

export function provisionOverStubs(ns: NamespaceLike<RegionStubLike>, opts: TransportOptions): SplitServices["provision"] {
  return async (child, origin) => unwrapKernel(await withRetry(opts, () => stubOf(ns, child.regionId, opts).provision(child, origin)));
}

/** Worker と各 DO の環境 (wrangler.jsonc の束縛)。名前は DINF_ で始める。 */
export interface DinfEnv {
  readonly DINF_REGION: DurableObjectNamespace;
  readonly DINF_TX: DurableObjectNamespace;
  readonly DINF_META: DurableObjectNamespace;
  /** Hrana の stream を置く DO。なければ取引を開いたまま返す stream を断る。 */
  readonly DINF_SESSION?: DurableObjectNamespace;
  readonly DINF_R2: R2Bucket;
  /** Hrana の HTTP の入口で求める Bearer トークン。未設定や空文字のときは既定で 401 を返す (Fail-Closed)。 */
  readonly DINF_AUTH_TOKEN?: string;
  /** 最初の Region の経路 (JSON。省けば全キー空間を 1 つの Region "r0" が持つ)。MetaDO の初回の構築でだけ読む。 */
  readonly DINF_INITIAL_ROUTES?: string;
  /** Worker がカタログを借りる期間 (ms、10 進の文字列)。省けば PRODUCTION_CATALOG_LEASE_MS。 */
  readonly DINF_CATALOG_LEASE_MS?: string;
  /** 上書き・削除された旧版と墓標を物理消去するまでの保持期間 (ms、10 進の文字列)。省けば DEFAULT_ERASE_RETENTION_MS。 */
  readonly DINF_ERASE_RETENTION_MS?: string;
  /**
   * Region を自動で分割する閾値 (バイト、10 進の文字列)。Region の物理の大きさがこれ以上で、生きた行がその半分強あれば分割する。
   * 省けば DEFAULT_SPLIT_THRESHOLD_BYTES (256 MiB)。"0" で自動の分割を止める (運用者の splitRegion は使える)。
   */
  readonly DINF_SPLIT_THRESHOLD_BYTES?: string;
  /** DO 新規生成時に渡す地理配置ヒント ("apac" など)。省けば Cloudflare の既定配置に委ねる。 */
  readonly DINF_LOCATION_HINT?: string;
  /**
   * DO 名と R2 オブジェクトキーの名前空間を分離する接頭辞 (`[A-Za-z0-9_-]+:`、例: `"apac1:"`)。
   * 既存の DO 群と R2 データを壊さずに別リージョンへ新しいクラスタ世代を立ち上げるときに設定する。
   */
  readonly DINF_DO_NAME_PREFIX?: string;
}

/**
 * 本番の Worker がカタログを借りる期間 (ms)。WorkerCache の既定 (DEFAULT_CATALOG_LEASE_MS = 2_000) に揃える。短いほど
 * オンライン DDL の 1 段が古い版の借用の切れを待つ時間が縮み、長いほど MetaDO への問い合わせが減る。
 */
export const PRODUCTION_CATALOG_LEASE_MS = 2_000;

/** 環境から借用の期間を読む。壊れた値は黙って既定に戻さずに断る (設定の誤りを早く見せる)。 */
export function catalogLeaseMsOf(env: Pick<DinfEnv, "DINF_CATALOG_LEASE_MS">): number {
  const raw = env.DINF_CATALOG_LEASE_MS;
  if (raw === undefined || raw === "") return PRODUCTION_CATALOG_LEASE_MS;
  const ms = Number(raw);
  if (!Number.isSafeInteger(ms) || ms <= 0) throw new RangeError(`DINF_CATALOG_LEASE_MS must be a positive integer: ${raw}`);
  return ms;
}

/** 環境から物理消去の保持期間を読む (>= OLTP_RETENTION_MS)。未設定なら RegionMaintenance の既定に委ねる。 */
export function eraseRetentionMsOf(env: Pick<DinfEnv, "DINF_ERASE_RETENTION_MS">): number | undefined {
  const raw = env.DINF_ERASE_RETENTION_MS;
  if (raw === undefined || raw === "") return undefined;
  const ms = Number(raw);
  if (!Number.isSafeInteger(ms) || ms < OLTP_RETENTION_MS) {
    throw new RangeError(
      `DINF_ERASE_RETENTION_MS must be an integer >= ${OLTP_RETENTION_MS}: ${raw}`,
    );
  }
  return ms;
}

/** 環境から自動 Split の閾値を読む。0 は止める。壊れた値と、1 回のアラームで分割できる大きさを超える値は断る。 */
export function splitThresholdBytesOf(env: Pick<DinfEnv, "DINF_SPLIT_THRESHOLD_BYTES">): number {
  const raw = env.DINF_SPLIT_THRESHOLD_BYTES;
  if (raw === undefined || raw === "") return DEFAULT_SPLIT_THRESHOLD_BYTES;
  if (!/^[0-9]+$/.test(raw)) throw new RangeError(`DINF_SPLIT_THRESHOLD_BYTES must be a non-negative integer: ${raw}`);
  return checkSplitThreshold(Number(raw), "DINF_SPLIT_THRESHOLD_BYTES");
}

/** 環境から DO の地理配置ヒントを読む。壊れた値は RangeError で断る。 */
export function locationHintOf(env: Pick<DinfEnv, "DINF_LOCATION_HINT">): DurableObjectLocationHint | undefined {
  const raw = env.DINF_LOCATION_HINT;
  if (raw === undefined || raw === "") return undefined;
  if (!LOCATION_HINT_SET.has(raw)) {
    throw new RangeError(`DINF_LOCATION_HINT must be one of ${DINF_LOCATION_HINTS.join(", ")}: ${raw}`);
  }
  return raw as DurableObjectLocationHint;
}

/** 環境から DO 名の接頭辞を読む。壊れた値は RangeError で断る。 */
export function doNamePrefixOf(env: Pick<DinfEnv, "DINF_DO_NAME_PREFIX">): string | undefined {
  const raw = env.DINF_DO_NAME_PREFIX;
  if (raw === undefined || raw === "") return undefined;
  if (!DO_NAME_PREFIX_RE.test(raw)) {
    throw new RangeError(`DINF_DO_NAME_PREFIX must be letters, digits, "_" or "-" followed by one ":" (for example "apac1:"): ${raw}`);
  }
  return raw;
}

/** 論理 DO 名に `DINF_DO_NAME_PREFIX` を付けた実 DO 名を返す。 */
export function prefixedDoName(env: Pick<DinfEnv, "DINF_DO_NAME_PREFIX">, logicalName: string): string {
  const prefix = doNamePrefixOf(env);
  return prefix ? `${prefix}${logicalName}` : logicalName;
}

/** `DINF_DO_NAME_PREFIX` に対応する R2 キー接頭辞を返す (未設定時は空文字 `""` で後方互換)。 */
export function r2KeyPrefixOf(env: Pick<DinfEnv, "DINF_DO_NAME_PREFIX">): string {
  const prefix = doNamePrefixOf(env);
  if (!prefix) return "";
  return `ns/${prefix.slice(0, -1)}/`;
}

/** `DinfTx` の `DurableObjectId` が現在の `DINF_DO_NAME_PREFIX` 世代の 64 ストライプのいずれかに属するか検査する。 */
export function isActiveTxDoId(
  id: DurableObjectId,
  env: Pick<DinfEnv, "DINF_TX" | "DINF_DO_NAME_PREFIX">,
): boolean {
  for (let i = 0; i < DEFAULT_TX_STRIPES; i++) {
    if (id.equals(env.DINF_TX.idFromName(prefixedDoName(env, `${TX_STRIPE_PREFIX}${i}`)))) return true;
  }
  return false;
}

export function transportOptionsFromEnv(
  env: Pick<DinfEnv, "DINF_LOCATION_HINT" | "DINF_DO_NAME_PREFIX">,
  runtime: Runtime,
  budgetMs?: number,
): TransportOptions {
  const locationHint = locationHintOf(env);
  const doNamePrefix = doNamePrefixOf(env);
  return {
    runtime,
    ...(budgetMs !== undefined ? { budgetMs } : {}),
    ...(locationHint !== undefined ? { locationHint } : {}),
    ...(doNamePrefix !== undefined ? { doNamePrefix } : {}),
  };
}

export interface DinfServices {
  readonly runtime: Runtime;
  readonly rpc: RegionRpc;
  readonly meta: MetaRpc;
  readonly tx: TxRpc;
}

/** 環境の束縛から RPC の一式を作る。stub は呼ぶたびに作るので、要求をまたいで持ってよい。 */
export function servicesFromEnv(env: DinfEnv, runtime: Runtime, budgetMs?: number): DinfServices {
  const opts = transportOptionsFromEnv(env, runtime, budgetMs);
  return {
    runtime,
    rpc: regionRpcOverStubs(env.DINF_REGION as unknown as NamespaceLike<RegionStubLike>, opts),
    meta: metaRpcOverStub(env.DINF_META as unknown as NamespaceLike<KernelStubLike>, opts),
    tx: txRouterOverStubs(env.DINF_TX as unknown as NamespaceLike<KernelStubLike>, opts),
  };
}

export function splitServicesFromEnv(env: DinfEnv, base: DinfServices, r2: R2BucketBackend): SplitServices {
  return {
    ...base,
    r2,
    provision: provisionOverStubs(
      env.DINF_REGION as unknown as NamespaceLike<RegionStubLike>,
      transportOptionsFromEnv(env, base.runtime),
    ),
  };
}
