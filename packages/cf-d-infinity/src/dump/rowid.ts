// 読み込みが `sqlite_sequence` の行を移すときの、採番の位置の進め方。Worker の中 (DinfDatabase.raiseRowid) で動く。

import { placesRowsByRowid, rowidSeq } from "../codec/key";
import type { WorkerCache } from "../txn/worker-cache";
import { asciiFold } from "../value";

/**
 * 表 table が自動で採番する rowid を、after より後にする。行は書かない。
 *
 * 明示した rowid を確定する前に呼ぶもの (RowidBlocks.cover) と同じ操作である: この isolate の予約済みの範囲を進め、足りなければ
 * MetaDO から after より後の範囲を取る。以後、どの Worker が新しく予約する範囲も after より後になる。
 *
 * 他の isolate が、この表の after 以下の範囲を既に予約していると、その isolate は、空いている番号を after 以下からも配る
 * (行のない番号は、空きの検査を通る)。ダンプが番号を行より先に書くのは、そのためである: 表を作った直後なら、誰もまだ予約して
 * いない。`sqlite3 .dump` は番号を最後に書くので、複数の isolate が行を入れた後では、この保証が弱くなる。
 */
export async function raiseRowid(cache: WorkerCache, table: string, after: bigint): Promise<void> {
  const catalog = await cache.catalog.reload();
  const schema = catalog.tablesByFoldedName.get(asciiFold(table));
  // SQLite は、sqlite_sequence に、表のない名前の行も置ける。害がないので、D∞ では何もしない。
  if (!schema || schema.rowidMode === "without_rowid" || schema.fts) return;
  if (after < 1n) return;
  await cache.rowids.cover(schema.tableId, placesRowsByRowid(schema) ? rowidSeq(after) : after);
}
