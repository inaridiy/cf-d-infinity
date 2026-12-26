// 論理ダンプ: 終わったバックアップ (目録と部品) を、`sqlite3` がそのまま実行できる SQL の文面にする。
//
// 生きているデータベースは読まない。バックアップは 1 つの時刻の表で、変わらず、部品は互いに独立しているので、Region に負荷を
// 掛けず、時間の上限もなく、部品を 1 つずつ読んで進められる。ここは (目録, 部品のバイト列) → 文面 の純粋な変換で、R2 も RPC も
// 知らない。持つのは、今の部品 1 つと、部品をまたいで続く 1 行 (行とその TOAST のチャンク) だけである。
//
// 文面の並び。
//   PRAGMA foreign_keys=OFF; BEGIN TRANSACTION;
//   1. 表と VIEW の定義 (sqlite_master の順)。先に全部を作るので、行の順は定義の順に縛られない。
//   2. AUTOINCREMENT の表の番号 (sqlite_sequence)。行より先に置く: 読み込む側が D∞ なら、行を入れ始める前に採番の位置を
//      進められる (行の後では、行を入れた isolate が、先に予約した古い範囲を持っていることがある)。
//   3. 行。部品のキーの順 (表の番号、slot、主キー) に 1 行 1 文。
//   4. 外部コンテンツの FTS5 表の索引。元の表の今の行から、索引にあった rowid の分だけ作り直す。
//   5. 索引とトリガ (sqlite_master の順)。行の後に作るので、読み込みの間は索引を書かず、トリガも動かない。
//   6. PRAGMA user_version・application_id。COMMIT;
//
// rowid を残す理由。`INTEGER PRIMARY KEY` のない表 (隠し rowid の表) の rowid も、文面に書く (`INSERT INTO t(rowid, …)`)。
// D∞ では rowid が行のキーで、利用者に見える: `ORDER BY rowid` は挿入の順、同じ並び替えのキーを持つ行の順も rowid の順、
// `content_rowid` を省いた外部コンテンツの FTS5 表は rowid で元の行を指す。部品の中の行は slot の順に並んでいて挿入の順では
// ないので、rowid を落とすと、読み込んだ先で挿入の順が変わる。挿入の順に並べ直すには、表ごとに 64 個の slot を併合する
// (部品 64 個分の記憶) ことになる。残せば、文の順は何でもよく、SQLite でも D∞ でも同じ行が同じ rowid を持つ。

import { sha256Hex, type BackupManifest, type BackupPart, type Digest, compactUtc } from "../backup/format";
import { decodeFtsDoclenKeyRowid, FTS_SUBKIND_DOCLEN } from "../codec/fts";
import { decodeFullRawTableRow } from "../codec/index-entry";
import { compareBytes, decodeDataKeyHeader, decodeFtsKeyHeader, encodeOverflowChunkKey, isOverflowKey } from "../codec/key";
import { isToastPointer, type RawRowValue, type ToastPointer } from "../codec/row";
import { assembleToastValue } from "../codec/toast";
import type { CatalogSnapshot, TableSchema } from "../contracts/phase1";
import { SqlError } from "../errors";
import { deserialize, snapshot, type CatalogState } from "../meta/meta-kernel";
import { decodeSstPage } from "../r2/wal-sst";
import { Scanner } from "../sql/lexer";
import { schemaObjects } from "../sql/schema-text";
import type { LatestRow } from "../storage/mvcc-store";
import { asciiFold } from "../value";
import { quoteName, textLiteral, valueLiteral, type LiteralOptions } from "./sql-text";

/** 部品の読み手。CLI は Service Binding 越しに、試験は置き場から直接読む。 */
export interface DumpSource {
  /** 目録が指す部品 1 つのバイト列。無ければ null。 */
  readPart(key: string): Promise<Uint8Array | null>;
}

export interface DumpOptions extends LiteralOptions {
  /** 省けば Web Crypto の SHA-256。 */
  readonly digest?: Digest;
  /** write に渡す文面 1 つの大きさの目安 (文字数)。1 行がこれより大きければ、その行だけを渡す。 */
  readonly chunkChars?: number;
}

/** ダンプに入らなかったもの。文面にも注釈として書く。 */
export interface DumpNote {
  readonly table: string;
  readonly message: string;
}
export interface DumpSummary {
  readonly backupId: string;
  readonly tables: number;
  readonly rows: number;
  /** 書いた文面の文字数。 */
  readonly chars: number;
  readonly notes: readonly DumpNote[];
}

const corrupt = (message: string) => new SqlError(message, "SQLITE_CORRUPT");

/** 文面の中に、引用の外の語 word があるか (大文字と小文字を区別しない)。 */
function hasKeyword(sql: string, word: string): boolean {
  const s = new Scanner(sql);
  while (s.next()) if (s.kind === "word" && s.end - s.start === word.length && sql.slice(s.start, s.end).toUpperCase() === word) return true;
  return false;
}

/** 定義の文面に `;` を付ける。行の注釈で終わる文面では、`;` が注釈に入らないように行を改める。 */
function terminated(sql: string): string {
  const s = new Scanner(sql);
  while (s.next());
  return /--[^\n]*$/.test(sql.slice(s.wsStart)) ? `${sql}\n;\n` : `${sql};\n`;
}

/** 表の行 1 つを INSERT にする形。 */
interface RowShape {
  /** `INSERT INTO "t"(…) VALUES(`。 */
  readonly prefix: string;
  /** 値を取り出す物理の位置。文面の値の順。 */
  readonly slots: readonly number[];
}

/** 隠し rowid を指せる名前。列の名前と重なるものは使えない。 */
function rowidName(table: TableSchema): string | null {
  const taken = new Set(table.columns.map((c) => asciiFold(c.name)));
  return ["rowid", "_rowid_", "oid"].find((n) => !taken.has(n)) ?? null;
}

function shapeOf(table: TableSchema): RowShape {
  // 生成列は入れない。読み込む側が、定義から計算し直す。
  const columns = table.columns.filter((c) => !c.generated);
  const rowid = table.rowidMode === "hidden_rowid" ? rowidName(table) : null;
  const listed = rowid !== null || columns.length !== table.columns.length;
  const names = [...(rowid !== null ? [rowid] : []), ...columns.map((c) => quoteName(c.name))];
  return {
    prefix: `INSERT INTO ${quoteName(table.name)}${listed ? `(${names.join(",")})` : ""} VALUES(`,
    slots: [...(rowid !== null ? [0] : []), ...columns.map((c) => c.slotIndex)],
  };
}

/** 外部コンテンツの FTS5 表の索引を、元の表から作り直す文の頭。作り直せなければ、その理由。 */
function externalContent(table: TableSchema, catalog: CatalogSnapshot): { readonly head: string; readonly rowid: string } | { readonly reason: string } {
  const { table: source, rowid } = table.fts!.content!;
  const base = catalog.tablesByFoldedName.get(asciiFold(source));
  if (!base && !catalog.viewsByFoldedName?.has(asciiFold(source))) return { reason: `its content table ${quoteName(source)} does not exist` };
  if (base) {
    const has = (name: string) =>
      base.columns.some((c) => asciiFold(c.name) === asciiFold(name)) ||
      (base.rowidMode !== "without_rowid" && ["rowid", "_rowid_", "oid"].includes(asciiFold(name)));
    const missing = [rowid, ...table.columns.map((c) => c.name)].find((name) => !has(name));
    if (missing !== undefined) return { reason: `its content table ${quoteName(source)} has no column ${quoteName(missing)}` };
  }
  const own = rowidName(table);
  if (own === null) return { reason: "it has columns named rowid, _rowid_ and oid" };
  const columns = table.columns.map((c) => quoteName(c.name)).join(",");
  return {
    head: `INSERT INTO ${quoteName(table.name)}(${own},${columns}) SELECT ${quoteName(rowid)},${columns} FROM ${quoteName(source)} WHERE ${quoteName(rowid)} IN (`,
    rowid,
  };
}

/** 1 つの文で作り直す、外部コンテンツの索引の行の数。読み込む側の 1 回の確定が、この分の索引の書込を持つ。 */
const EXTERNAL_CONTENT_ROWS = 100;
const DEFAULT_CHUNK_CHARS = 64 * 1024;

/**
 * 目録 manifest のバックアップを SQL の文面にして、順に write へ渡す。write が返す Promise を待つので、書き出し先が遅ければ
 * 読む側も止まる。部品は目録の SHA-256 と行数で確かめ、無い部品と合わない部品では、何も足さずに投げる。
 */
export async function writeDump(
  manifest: BackupManifest,
  source: DumpSource,
  write: (text: string) => Promise<void> | void,
  options: DumpOptions = {},
): Promise<DumpSummary> {
  const { digest = sha256Hex, chunkChars = DEFAULT_CHUNK_CHARS } = options;
  const state = deserialize<CatalogState>(manifest.catalog);
  const catalog = snapshot(state);
  const objects = schemaObjects(catalog);
  const notes: DumpNote[] = [];
  let chars = 0;
  let rows = 0;
  let out = "";
  const flush = async () => {
    if (!out) return;
    const text = out;
    out = "";
    chars += text.length;
    await write(text);
  };
  const emit = async (text: string) => {
    out += text;
    if (out.length >= chunkChars) await flush();
  };

  await emit(
    `-- cf-d-infinity logical dump of backup ${manifest.backupId}\n` +
      `-- taken ${compactUtc(manifest.createdAtMs)}; the rows are those of one point in time (${manifest.pinTs})\n` +
      "PRAGMA foreign_keys=OFF;\nBEGIN TRANSACTION;\n",
  );

  // 1. 表と VIEW。
  const external = new Map<number, { readonly head: string; ids: string[] }>();
  for (const o of objects) {
    if (o.type !== "table" && o.type !== "view") continue;
    await emit(terminated(o.sql!));
    if (o.type !== "table") continue;
    const table = catalog.tablesByFoldedName.get(asciiFold(o.name))!;
    if (table.rowidMode === "hidden_rowid" && rowidName(table) === null) {
      const message = "its rowids are not in this dump, because the table has columns named rowid, _rowid_ and oid. The loading database numbers the rows again";
      notes.push({ table: table.name, message });
      await emit(`-- ${quoteName(table.name)}: ${message}\n`);
    }
    const content = table.fts?.content;
    if (!content) continue;
    if (content.table === "") {
      const message = "contentless fts5 table: it holds only an index, which is not in this dump. The table is created empty";
      notes.push({ table: table.name, message });
      await emit(`-- ${quoteName(table.name)}: ${message}\n`);
      continue;
    }
    const plan = externalContent(table, catalog);
    if ("reason" in plan) {
      const message = `external-content fts5 table: its index is not in this dump, because ${plan.reason}. The table is created empty`;
      notes.push({ table: table.name, message });
      await emit(`-- ${quoteName(table.name)}: ${message}\n`);
    } else external.set(table.tableId, { head: plan.head, ids: [] });
  }

  // 2. AUTOINCREMENT の番号。採番の位置は、配った番号の上限 (Worker が予約した範囲の終わり) である。
  const counters = new Map(manifest.rowids.map(([tableId, last]) => [tableId, last]));
  for (const table of catalog.tablesById.values()) {
    const last = counters.get(table.tableId);
    if (last === undefined || table.rowidMode !== "ipk" || BigInt(last) <= 0n) continue;
    const sql = objects.find((o) => o.type === "table" && o.name === table.name)!.sql!;
    if (hasKeyword(sql, "AUTOINCREMENT")) await emit(`INSERT INTO sqlite_sequence(name,seq) VALUES(${textLiteral(table.name)},${BigInt(last)});\n`);
  }

  // 3. 行。
  const shapes = new Map<number, RowShape>();
  /** 部品をまたいで続いている行。チャンクが揃うまで持つ。 */
  let pending: { readonly table: TableSchema; readonly key: Uint8Array; readonly raw: RawRowValue[]; readonly chunks: Map<ToastPointer, (Uint8Array | undefined)[]> } | null = null;
  const lookup = (chunks: readonly LatestRow[], key: Uint8Array): Uint8Array | undefined => {
    let lo = 0;
    let hi = chunks.length - 1;
    while (lo <= hi) {
      const mid = (lo + hi) >> 1;
      const cmp = compareBytes(chunks[mid]!.key, key);
      if (cmp === 0) return chunks[mid]!.value ?? undefined;
      if (cmp < 0) lo = mid + 1;
      else hi = mid - 1;
    }
    return undefined;
  };
  /** pending のチャンクを chunks から埋める。全部揃えば true。 */
  const fill = (chunks: readonly LatestRow[]): boolean => {
    let complete = true;
    for (const [ptr, got] of pending!.chunks)
      for (let i = 0; i < ptr.chunkCount; i++) {
        got[i] ??= lookup(chunks, encodeOverflowChunkKey(pending!.key, ptr.blobId, i));
        if (!got[i]) complete = false;
      }
    return complete;
  };
  const emitRow = async () => {
    const { table, raw, chunks } = pending!;
    pending = null;
    let shape = shapes.get(table.tableId);
    if (!shape) shapes.set(table.tableId, (shape = shapeOf(table)));
    let text = shape.prefix;
    for (let i = 0; i < shape.slots.length; i++) {
      const v = raw[shape.slots[i]!] ?? null;
      const value = isToastPointer(v) ? assembleToastValue(v, chunks.get(v) as Uint8Array[]) : v;
      text += (i ? "," : "") + valueLiteral(value, options);
    }
    rows++;
    await emit(`${text});\n`);
  };
  const flushExternal = async (tableId: number) => {
    const e = external.get(tableId);
    if (!e?.ids.length) return;
    await emit(`${e.head}${e.ids.join(",")});\n`);
    e.ids = [];
  };

  let ftsTable = -1;
  for (const part of manifest.parts) {
    if (part.key === null) continue;
    const page = await readVerified(source, part, digest);
    const chunks = page.overflowLatest ?? [];
    if (pending) {
      const complete = fill(chunks);
      if (complete) await emitRow();
      else if (page.latest.length) throw corrupt(`backup part ${part.key} lacks a TOAST chunk of the row before it`);
    }
    for (const entry of page.latest) {
      // チャンクの揃わない行の後ろに、同じ部品の中で別のキーが続くことはない (チャンクは行のすぐ後ろに並ぶ)。
      if (pending) throw corrupt(`backup part ${part.key} lacks a TOAST chunk of one of its rows`);
      const data = decodeDataKeyHeader(entry.key);
      if (data) {
        // 行と同じ場所にある索引の項目 (宣言した主キー、ローカル索引) は、定義から作り直せる。
        if (data.kind !== 0 || isOverflowKey(entry.key)) continue;
        const table = catalog.tablesById.get(data.tableId);
        if (!table) throw corrupt(`backup part ${part.key} holds a row of table ${data.tableId}, which the catalog of the backup does not list`);
        if (!entry.value) throw corrupt(`backup part ${part.key} holds a deleted row`);
        const raw = decodeFullRawTableRow(table, entry.value);
        const pointers = raw.filter(isToastPointer);
        pending = { table, key: entry.key, raw, chunks: new Map(pointers.map((p) => [p, new Array<Uint8Array | undefined>(p.chunkCount)])) };
        // チャンクは行のすぐ後ろに並ぶ。この部品で揃わなければ、行はこの部品の最後の行で、続きは次の部品の頭にある。
        if (!pointers.length || fill(chunks)) await emitRow();
        continue;
      }
      const fts = decodeFtsKeyHeader(entry.key);
      if (!fts || fts.subkind !== FTS_SUBKIND_DOCLEN) continue;
      const e = external.get(fts.tableId);
      if (!e) continue;
      if (fts.tableId !== ftsTable) {
        await flushExternal(ftsTable);
        ftsTable = fts.tableId;
      }
      e.ids.push(String(decodeFtsDoclenKeyRowid(entry.key)));
      if (e.ids.length >= EXTERNAL_CONTENT_ROWS) await flushExternal(fts.tableId);
    }
  }
  if (pending) throw corrupt("the backup ends inside a row: its last TOAST chunks are missing");
  // 4. 外部コンテンツの索引の残り。
  await flushExternal(ftsTable);

  // 5. 索引とトリガ。自動で作られる索引 (sql が NULL) は、表の定義が作る。
  for (const o of objects) if ((o.type === "index" || o.type === "trigger") && o.sql !== null) await emit(terminated(o.sql));
  // 6. 版の番号。
  if (state.userVersion) await emit(`PRAGMA user_version=${state.userVersion};\n`);
  if (state.applicationId) await emit(`PRAGMA application_id=${state.applicationId};\n`);
  await emit("COMMIT;\n");
  await flush();
  return { backupId: manifest.backupId, tables: catalog.tablesById.size, rows, chars, notes };
}

/** 部品を読み、目録の SHA-256 と行数に合うことを確かめて、行に分ける。 */
async function readVerified(source: DumpSource, part: BackupPart, digest: Digest) {
  const bytes = await source.readPart(part.key!);
  if (!bytes) throw corrupt(`backup part ${part.key} is missing; the backup was deleted or is damaged`);
  if (bytes.length !== part.bytes || (await digest(bytes)) !== part.sha256) throw corrupt(`backup part ${part.key} does not match its manifest`);
  const page = decodeSstPage(bytes);
  if (page.latest.length + (page.overflowLatest?.length ?? 0) !== part.rows) throw corrupt(`backup part ${part.key} does not hold the rows its manifest names`);
  return page;
}
