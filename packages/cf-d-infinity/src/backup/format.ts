// バックアップの R2 上の形 (I8、Q12)。
//
//   backups/<id>.manifest               目録。あることが完了の唯一の定義。長さ 0 は「消した印」で、以後この id は使えない。
//   backups/<id>/<試行>/<実行>/<番号>   部品。.sst のページと同じ形で、時刻 T に見える行だけを、版の時刻を T にして持つ。
//
// 置き場は DINF_DO_NAME_PREFIX の外にある。別の接頭辞で配置した Worker が読め、Region ごとの R2 の回収にも掛からない。
// 部品のキーは試行と実行ごとの名前を含むので、別の試行の PUT も、同じ試行のやり直しの PUT も、目録が指す部品を
// 置き換えない (completeOnly)。目録は「無ければ書く」で置き、置かれた後は消した印にしか変わらない (oneManifest)。

import { bytesToHex, compareBytes, decodeDataKeyHeader, decodeFtsKeyHeader, decodeIndexKeyHeader, isOverflowKey } from "../codec/key";
import { KEYSPACE_END, KEYSPACE_START, type KeySpan } from "../contracts/phase1";
import { SqlError } from "../errors";
import type { HlcBytes } from "../hlc";
import { deserialize, serialize, type CatalogState } from "../meta/meta-kernel";

/** 目録の形式の版。知らない版の目録からは復元しない。 */
export const BACKUP_FORMAT = 2;
/** バックアップの名前。R2 のキーと Region の名前の一部になる。 */
export const BACKUP_ID_RE = /^[A-Za-z0-9_-]{1,64}$/;

/** Q12 の陰性の変種を実装に入れるスイッチ。Region と MetaDO のものは RegionFaults・MetaFaults にある。 */
export interface BackupFaults {
  /** T を、最初に尋ねた Region の時計だけで決める。 */
  ownClockOnly?: boolean;
  /** rowid の採番を、時刻を固定する前に写す。 */
  counterBeforePin?: boolean;
  /** まだ public でない索引 (write_only・reorg) を、public としてカタログと部品に入れる。 */
  writeOnlyIndexAsPublic?: boolean;
  /** カタログを、時刻を固定した後に読み直して使う。 */
  catalogAfterPin?: boolean;
  /** 時刻を固定する Region に、最初に読んだ版ではなく、そのとき公開中の版を確かめさせる。 */
  pinSkipsEpochCheck?: boolean;
  /** 部品の PUT の応答を待たずに、実行を終える。 */
  manifestBeforeParts?: boolean;
  /** 部品のキーに、試行と実行の名前を入れない。 */
  unscopedPartPath?: boolean;
  /** 部品のキーを、試行と区間の先頭だけで決める。 */
  partPathByStartKey?: boolean;
  /** 諦めた実行の結果も含めて、届いた結果を全て目録に載せ、区間の重なりを確かめない。 */
  manifestListsAllParts?: boolean;
  /** 目録を無条件の PUT で置く。 */
  unconditionalManifest?: boolean;
  /** 消すときに、消した印を残さずに目録を消す。 */
  deleteWithoutTombstone?: boolean;
  /** 復元で、経路を水和の前に公開する。 */
  routesBeforeHydration?: boolean;
  /** 復元で、R2 に無い部品を空として扱う。 */
  restoreSkipsMissingPart?: boolean;
}

/** 目録が指す部品 1 つ。[start, end) の行を全て持つ。行が 1 つも無い区間は、オブジェクトを置かずに key を null にする。 */
export interface BackupPart {
  /** 区間の両端 (16 進)。 */
  readonly start: string;
  readonly end: string;
  readonly key: string | null;
  readonly rows: number;
  readonly bytes: number;
  readonly sha256: string | null;
}
export interface BackupManifest {
  readonly format: typeof BACKUP_FORMAT;
  readonly backupId: string;
  /** 目録を置いた試行。部品は全てこの試行のもの。 */
  readonly attempt: string;
  /** 取った側の DINF_DO_NAME_PREFIX (無ければ空)。 */
  readonly sourcePrefix: string;
  /** 時刻 T (16 進)。 */
  readonly pinTs: string;
  readonly schemaEpoch: number;
  readonly createdAtMs: number;
  /** CatalogState (meta-kernel.ts の serialize の形)。public でない索引を除いてある。 */
  readonly catalog: string;
  /** 表ごとの rowid の採番の位置。 */
  readonly rowids: readonly (readonly [tableId: number, last: string])[];
  /** キー順。全キー空間を隙間も重なりもなく覆う。 */
  readonly parts: readonly BackupPart[];
  readonly rows: number;
  readonly bytes: number;
}
/** backups() が返す 1 件。 */
export interface BackupInfo {
  readonly id: string;
  /** incomplete は目録が無い (進行中か、途中で止まった)。deleted は消した後に部品が残っている。 */
  readonly state: "complete" | "incomplete" | "deleted";
  readonly pinTs?: string;
  readonly createdAtMs?: number;
  readonly rows?: number;
  readonly bytes?: number;
  readonly parts?: number;
  readonly sourcePrefix?: string;
}

export const BACKUP_ROOT = "backups/";
export const manifestKey = (id: string) => `${BACKUP_ROOT}${id}.manifest`;
/** id の部品が全て入る場所。 */
export const partsPrefix = (id: string) => `${BACKUP_ROOT}${id}/`;
export function partKey(
  id: string,
  attempt: string,
  run: string,
  index: number,
  start: Uint8Array,
  faults: BackupFaults = {},
): string {
  if (faults.unscopedPartPath) return `${partsPrefix(id)}parts/${bytesToHex(start)}-${index}`;
  if (faults.partPathByStartKey) return `${partsPrefix(id)}${attempt}/${bytesToHex(start)}`;
  return `${partsPrefix(id)}${attempt}/${run}/${String(index).padStart(8, "0")}`;
}
/** ms (UNIX 時刻) を `YYYYMMDDTHHMMSSmmmZ` にする。id を省いたバックアップの名前に使う。Date を使わない (試験の決定性)。 */
export function compactUtc(ms: number): string {
  const days = Math.floor(ms / 86_400_000);
  const rest = ms - days * 86_400_000;
  // 日数から年月日へ (グレゴリオ暦。400 年を 1 周期とする)。
  const z = days + 719_468;
  const era = Math.floor(z / 146_097);
  const doe = z - era * 146_097;
  const yoe = Math.floor((doe - Math.floor(doe / 1_460) + Math.floor(doe / 36_524) - Math.floor(doe / 146_096)) / 365);
  const doy = doe - (365 * yoe + Math.floor(yoe / 4) - Math.floor(yoe / 100));
  const mp = Math.floor((5 * doy + 2) / 153);
  const day = doy - Math.floor((153 * mp + 2) / 5) + 1;
  const month = mp < 10 ? mp + 3 : mp - 9;
  const year = yoe + era * 400 + (month <= 2 ? 1 : 0);
  const pad = (n: number, width = 2) => String(n).padStart(width, "0");
  const hours = Math.floor(rest / 3_600_000);
  const minutes = Math.floor(rest / 60_000) % 60;
  const seconds = Math.floor(rest / 1_000) % 60;
  return `${pad(year, 4)}${pad(month)}${pad(day)}T${pad(hours)}${pad(minutes)}${pad(seconds)}${pad(rest % 1_000, 3)}Z`;
}
export function assertBackupId(id: string) {
  if (!BACKUP_ID_RE.test(id)) throw new RangeError(`a backup id must match ${BACKUP_ID_RE.source}: ${id}`);
}

export function hexToBytes(hex: string): Uint8Array {
  if (hex.length % 2 || !/^[0-9a-f]*$/i.test(hex)) throw Error("invalid hex in a backup manifest");
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++) out[i] = Number.parseInt(hex.slice(2 * i, 2 * i + 2), 16);
  return out;
}
export const partSpan = (p: BackupPart): KeySpan => ({ startKey: hexToBytes(p.start), endKey: hexToBytes(p.end) });
/** 部品と目録の SHA-256 (16 進)。シミュレータは、仮想の時計を止めずに済む同期の実装に差し替える。 */
export type Digest = (bytes: Uint8Array) => Promise<string> | string;
export async function sha256Hex(bytes: Uint8Array): Promise<string> {
  return bytesToHex(new Uint8Array(await crypto.subtle.digest("SHA-256", bytes as BufferSource)));
}

const utf8 = new TextEncoder();
export function encodeManifest(m: BackupManifest): Uint8Array {
  return utf8.encode(JSON.stringify(m));
}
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

/** 目録の部品が、取った時のまま全部そろっているか: 全キー空間を覆い、行とバイトの合計が、目録に書いた合計と合う。 */
function listsEveryPart(m: BackupManifest): boolean {
  const total = (of: (p: BackupPart) => number) => m.parts.reduce((n, p) => n + of(p), 0);
  try {
    return tilesKeySpace(m.parts) && total((p) => p.rows) === m.rows && total((p) => p.bytes) === m.bytes;
  } catch {
    // 部品の並びか、区間の 16 進が読めない。
    return false;
  }
}
/** 目録を読む。消した印なら "deleted"。知らない形式と、部品の欠けた目録は断る (欠けたまま戻すと、行の足りない DB ができる)。 */
export function decodeManifest(bytes: Uint8Array): BackupManifest | "deleted" {
  if (!bytes.length) return "deleted";
  let m: BackupManifest;
  try {
    m = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes)) as BackupManifest;
  } catch {
    throw new SqlError("the backup manifest is not readable", "SQLITE_CORRUPT");
  }
  if (m.format !== BACKUP_FORMAT)
    throw new SqlError(`the backup has format ${String(m.format)}; this version reads format ${BACKUP_FORMAT}`, "SQLITE_CORRUPT");
  if (!listsEveryPart(m)) throw new SqlError("the backup manifest does not list every part of the backup", "SQLITE_CORRUPT");
  return m;
}
export const infoOf = (m: BackupManifest): BackupInfo => ({
  id: m.backupId,
  state: "complete",
  pinTs: m.pinTs,
  createdAtMs: m.createdAtMs,
  rows: m.rows,
  bytes: m.bytes,
  parts: m.parts.length,
  sourcePrefix: m.sourcePrefix,
});

/** 写す表と、その public の索引。実行に渡すので、番号だけにする。要素は [tableId, ...indexId]。 */
export type BackupFilter = readonly (readonly number[])[];

const isPublic = (state: string, faults: BackupFaults) =>
  state === "public" || (!!faults.writeOnlyIndexAsPublic && (state === "write_only" || state === "reorg"));
/**
 * バックアップに入れるカタログと、写すキーの選び方を、最初に読んだ版 E のカタログから作る。public でない索引は、カタログ
 * からも部品からも除く (indexExact)。表はそのまま写し、ここで知らない欄にも触れない。
 */
export function backupCatalog(catalogText: string, faults: BackupFaults = {}): { catalog: string; filter: BackupFilter; tableIds: Set<number> } {
  const state = deserialize<CatalogState>(catalogText);
  const tables = state.tables.map((t) => ({
    ...t,
    indexes: t.indexes.filter((x) => isPublic(x.state, faults)).map((x) => (x.state === "public" ? x : { ...x, state: "public" as const })),
  }));
  return {
    catalog: serialize({ ...state, tables }),
    filter: tables.map((t) => [t.tableId, ...t.indexes.map((x) => x.indexId)]),
    tableIds: new Set(tables.map((t) => t.tableId)),
  };
}
/**
 * キーが、写す表の行・TOAST のチャンク・FTS5 のエントリか、public の索引のエントリか。落とした表の掃き残しと、
 * 取引の中の DDL が先に書いた行は、表が E に無いので写らない。
 */
export function keyAccepts(filter: BackupFilter): (key: Uint8Array) => boolean {
  const tables = new Map(filter.map(([tableId, ...indexes]) => [tableId!, new Set(indexes)]));
  return (key) => {
    const data = decodeDataKeyHeader(key);
    if (data) {
      const indexes = tables.get(data.tableId);
      return !!indexes && (data.kind === 0 || isOverflowKey(key) || indexes.has(data.kind));
    }
    const index = decodeIndexKeyHeader(key);
    if (index) return !!tables.get(index.tableId)?.has(index.indexId);
    const fts = decodeFtsKeyHeader(key);
    return !!fts && tables.has(fts.tableId);
  };
}
export const hlcHex = (ts: HlcBytes) => bytesToHex(ts);
