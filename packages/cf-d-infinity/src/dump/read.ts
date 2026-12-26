// 論理ダンプが、Worker の向こうのバックアップを読む口 (DinfDatabase.readBackup)。
//
// 変換は CLI の側で行うので、配備する Worker に足すのはこれだけである: 目録か部品 1 つの、決めた範囲のバイト列を返す。
// 1 回の答えは 8 MiB までで、Durable Object と Service Binding の RPC の上限 (32 MiB) に届かない。

import { assertBackupId, manifestKey, partsPrefix } from "../backup/format";
import { SqlError } from "../errors";
import type { R2BucketBackend } from "../r2/r2-backend";
import { deliver } from "../txn/txdo";

/** 1 回の答えに載せるバイト数の上限。 */
export const MAX_BACKUP_READ_BYTES = 8 << 20;

export interface BackupSlice {
  /** オブジェクトの全体の大きさ。 */
  readonly size: number;
  /** offset から、頼まれた長さか上限までのバイト列。 */
  readonly bytes: Uint8Array;
}

/**
 * バックアップ id の目録 (key が null) か、その部品 key の、offset から length バイトを返す。key は、その id の部品の置き場の
 * 中のものだけを受ける (ほかのデータベースの R2 のオブジェクトを読む口にしない)。
 */
export async function readBackupSlice(backups: R2BucketBackend, id: string, key: string | null, offset: number, length: number): Promise<BackupSlice> {
  assertBackupId(id);
  if (key !== null && !key.startsWith(partsPrefix(id))) throw new RangeError(`${key} is not a part of backup ${id}`);
  if (!Number.isSafeInteger(offset) || offset < 0 || !Number.isSafeInteger(length) || length < 0) throw new RangeError("offset and length must be non-negative integers");
  const object = await deliver(() => backups.get(key ?? manifestKey(id)));
  if (!object) {
    if (key === null) throw new SqlError(`no such backup: ${id}`, "SQLITE_ERROR");
    throw new SqlError(`backup part ${key} is missing; the backup was deleted or is damaged`, "SQLITE_CORRUPT");
  }
  const all = new Uint8Array(await object.arrayBuffer());
  if (key === null && !all.length) throw new SqlError(`backup "${id}" was deleted`, "SQLITE_ERROR");
  return { size: all.length, bytes: all.subarray(offset, offset + Math.min(length, MAX_BACKUP_READ_BYTES)) };
}

/** 口 read を使って、オブジェクトの全体を読む (CLI と試験が使う)。 */
export async function readWholeBackupObject(read: (offset: number, length: number) => Promise<BackupSlice>): Promise<Uint8Array> {
  const first = await read(0, MAX_BACKUP_READ_BYTES);
  if (first.bytes.length >= first.size) return first.bytes;
  const out = new Uint8Array(first.size);
  out.set(first.bytes);
  for (let at = first.bytes.length; at < out.length; ) {
    const next = await read(at, MAX_BACKUP_READ_BYTES);
    if (next.size !== out.length || !next.bytes.length) throw new SqlError("the backup changed while it was read", "SQLITE_CORRUPT");
    out.set(next.bytes, at);
    at += next.bytes.length;
  }
  return out;
}
