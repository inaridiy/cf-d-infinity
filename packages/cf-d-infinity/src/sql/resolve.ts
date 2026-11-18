// 表と index の制約の名前と照合順序を、SQLite に解かせる (docs/design-unique-keys.md の「未解決の問題 31: 列の名前の解決」。
// UNIQUE の段 1)。
//
// DDL の解釈 (src/sql/ddl.ts の parseDdl) は、利用者の CREATE TABLE と CREATE INDEX を、表定義を再生した SQLite で実行し、ここで
// PRAGMA (table_list、table_xinfo、index_list、index_xinfo) を読み、全部を巻き戻す。主キーの列、rowid の別名、UNIQUE の列と
// 照合順序、index の表の名前は、構文木からではなく、ここで読んだ答えから決める。SQLite は名前の大文字と小文字を ASCII だけ畳んで
// 比べ、PRAGMA は列と表の定義の綴りを返すので、制約に定義と違う綴りで書いた名前 (`UNIQUE (EMAIL)`、`ON T`) も、定義の名前になる。
// 前は、制約に書いてある文面をそのまま名前として記録していた (未解決の問題 31)。
//
// 実行する SQLite は、呼ぶ側が渡す。表定義を記録する Meta (src/meta.ts の prepare) は、自分の SQLite (DO の SQLite) を渡す。そこには、
// 確定した DDL をシャードの形で再生した表がある (Meta の replayShadow)。CREATE INDEX の名前の解決に要るのは、表の列の定義 (名前と
// 照合順序) と、rowid の表かどうかだけで、シャードの形はそれを変えない (外すのは外部キーとシャードをまたぐ UNIQUE だけである)。
import { SqlError, type Plain, type PlainRow } from "../types";
import { collationOf, type Collation } from "../unique-keys";

/** 文を実行して PRAGMA を読める、同期の SQLite。Backend (Meta の SQLite、シャードの SQLite、試験の node:sqlite) と ScratchDb が満たす。 */
export interface DdlScratch {
  exec(sql: string, ...params: Plain[]): PlainRow[];
  /** fn が throw したら巻き戻し、その値を投げ直す。 */
  tx<T>(fn: () => T): T;
}

/** index の 1 列 (PRAGMA index_xinfo の key = 1 の行)。cid は列の位置で、rowid は -1、式は -2 (name は null)。 */
export interface ResolvedPart {
  cid: number;
  name: string | null;
  coll: Collation;
  desc: boolean;
}

/** 表の index の 1 つ (PRAGMA index_list)。origin は、pk が主キー、u が表の UNIQUE、c が CREATE INDEX である。 */
export interface ResolvedKey {
  name: string;
  unique: boolean;
  origin: "pk" | "u" | "c";
  partial: boolean;
  parts: ResolvedPart[];
}

export interface ResolvedTable {
  /** 表の定義の綴り。 */
  name: string;
  withoutRowid: boolean;
  /** 列 (PRAGMA table_xinfo)。定義の順で、名前は定義の綴りである。pk は主キーの中の位置 (1 から。主キーでなければ 0)。 */
  columns: { name: string; type: string; pk: number; hidden: number }[];
  /** 主キーの列 (主キーの中の順)。主キーのない表は空。 */
  pk: string[];
  /**
   * rowid の別名 (INTEGER PRIMARY KEY)。rowid の表で、主キーが 1 列で、主キーの index がない (index_list に origin = 'pk' の行がない)
   * ときの、その列である。SQLite は、別名の主キーには index を作らない。型の名前と方向 (列の定義の `INTEGER PRIMARY KEY DESC` は
   * 別名にならない) の規則は、SQLite が決める。
   */
  rowidAlias: string | null;
  /** 表の index の全部。 */
  keys: ResolvedKey[];
}

const ROLLBACK = Symbol("rollback");

/**
 * 文 sql を実行し、read で読み、全部を巻き戻す。scratch の中身は変わらない。sql の SQLite の誤りは、文言のまま SqlError にする
 * (Worker の確かめ (Db.assertReplays) と Meta の試し (tryShadow) が返すのと同じ誤りである)。read の中の誤りは、そのまま投げる。
 */
export function trialRead<T>(scratch: DdlScratch, sql: string, read: () => T): T {
  let out: { value: T } | null = null;
  try {
    scratch.tx(() => {
      try {
        scratch.exec(sql);
      } catch (e) {
        throw new SqlError(e instanceof Error ? e.message : String(e));
      }
      out = { value: read() };
      throw ROLLBACK;
    });
  } catch (e) {
    if (e !== ROLLBACK) throw e;
  }
  if (!out) throw new Error("trialRead: the read did not run");
  return (out as { value: T }).value;
}

const num = (v: Plain | undefined): number => Number(v);

/** index の列 (key = 1 の行。後ろに付く主キーか rowid の列は含めない)。 */
export function indexParts(scratch: DdlScratch, index: string): ResolvedPart[] {
  return scratch.exec(`SELECT cid, name, coll, "desc", key FROM pragma_index_xinfo(?) ORDER BY seqno`, index)
    .filter((r) => num(r.key) === 1)
    .map((r) => ({ cid: num(r.cid), name: r.name === null ? null : String(r.name), coll: collationOf(String(r.coll)), desc: num(r.desc) === 1 }));
}

/** 表の制約を PRAGMA から読む。表は scratch にあること。名前は、SQLite が解く (大文字と小文字は ASCII だけ畳む)。 */
export function resolveConstraints(scratch: DdlScratch, table: string): ResolvedTable {
  const t = scratch.exec(`SELECT name, wr FROM pragma_table_list(?) WHERE schema = 'main' AND type = 'table'`, table)[0];
  if (!t) throw new Error(`resolveConstraints: there is no table ${table}`);
  const name = String(t.name);
  const columns = scratch.exec(`SELECT cid, name, type, pk, hidden FROM pragma_table_xinfo(?) ORDER BY cid`, name)
    .map((r) => ({ name: String(r.name), type: String(r.type ?? ""), pk: num(r.pk), hidden: num(r.hidden) }));
  const pk = columns.filter((c) => c.pk > 0).sort((a, b) => a.pk - b.pk).map((c) => c.name);
  const keys = scratch.exec(`SELECT name, "unique", origin, partial FROM pragma_index_list(?) ORDER BY seq`, name).map((r): ResolvedKey => ({
    name: String(r.name), unique: num(r.unique) === 1, origin: String(r.origin) as ResolvedKey["origin"], partial: num(r.partial) === 1, parts: indexParts(scratch, String(r.name)),
  }));
  const withoutRowid = num(t.wr) === 1;
  const rowidAlias = !withoutRowid && pk.length === 1 && !keys.some((k) => k.origin === "pk") ? pk[0]! : null;
  return { name, withoutRowid, columns, pk, rowidAlias, keys };
}

/** CREATE INDEX が作った index の、表 (定義の綴り) と、列と、UNIQUE か、部分 index か。index は scratch にあること。 */
export function resolveIndex(scratch: DdlScratch, index: string): { table: string; key: ResolvedKey } {
  // index の名前も、SQLite は大文字と小文字を ASCII だけ畳んで比べる (NOCASE と同じ畳み方)。同じ名前の index は 2 つできない。
  const row = scratch.exec(`SELECT name, tbl_name FROM sqlite_master WHERE type = 'index' AND name = ? COLLATE NOCASE`, index)[0];
  if (!row) throw new Error(`resolveIndex: there is no index ${index}`);
  const name = String(row.name);
  const table = String(row.tbl_name);
  const l = scratch.exec(`SELECT "unique", origin, partial FROM pragma_index_list(?) WHERE name = ?`, table, name)[0];
  if (!l) throw new Error(`resolveIndex: the index ${name} is not in the index list of ${table}`);
  return {
    table,
    key: { name, unique: num(l.unique) === 1, origin: String(l.origin) as ResolvedKey["origin"], partial: num(l.partial) === 1, parts: indexParts(scratch, name) },
  };
}

/** index の列の並びと照合順序の印。SQLite は、表の制約の index のうち、列 (位置) と照合順序の並びが同じものを 1 つにまとめる。 */
export const keySignature = (parts: readonly ResolvedPart[]): string => parts.map((p) => `${p.cid}:${p.coll}`).join(",");

// ---- 表、view、index の名前 (段 1 の続き。未解決の問題 44 と 68) ----
//
// DDL が名指すもの (DROP TABLE、DROP INDEX、DROP VIEW、ALTER TABLE、CREATE INDEX の ON、IF NOT EXISTS と名前の衝突) を、SQLite の名前の
// 比べ方で引く。SQLite は、表、view、index の名前を 1 つの名前空間に置き、ASCII の大文字と小文字だけを畳んで比べる (`té` と `Té` は
// 同じ名前で、`té` と `tÉ` は別の名前である)。比べるのは SQLite で、`COLLATE NOCASE` の比べ方が名前の比べ方と同じ畳み方である。
// 前は、表定義を書いてある綴りのまま引き、名前の衝突だけを JS の toLowerCase (Unicode の大文字と小文字も畳む) で比べていた。
//
// 候補は、呼ぶ側が渡す表定義の名前である。scratch の sqlite_master は引かない。parseDdl に渡る scratch は 2 つあり、Meta の SQLite
// (シャードの形の写し) には view と、シャードをまたぐ UNIQUE index の利用者の名前がない (`__gidx_<名前>` の表と index だけがある)。
// 表定義の名前なら、Worker でも Meta でも同じ答えになる。表定義の名前が SQLite の名前と同じであることは、Worker が、履歴を再生した
// 自分の SQLite の sqlite_master と比べて確かめる (userObjects。src/client/db.ts の Db.assertReplays)。

/** 利用者から見えるもの。 */
export type ObjectKind = "table" | "view" | "index";

export interface SchemaObject {
  kind: ObjectKind;
  /** 定義の綴り。 */
  name: string;
}

/**
 * name が名指すものを、candidates から引く。比べるのは scratch の SQLite である。名前空間の中に、畳んで同じになる名前は 2 つない
 * (SQLite が作らせない) ので、当たるのは高々 1 つである。2 つ当たれば、表定義が壊れている。
 */
export function findObject(scratch: DdlScratch, candidates: readonly SchemaObject[], name: string): SchemaObject | null {
  if (candidates.length === 0) return null;
  const hits = scratch.exec(`SELECT key FROM json_each(?) WHERE value = ? COLLATE NOCASE`, JSON.stringify(candidates.map((c) => c.name)), name);
  if (hits.length > 1) throw new Error(`the names ${hits.map((h) => candidates[num(h.key)]!.name).join(", ")} are one name in SQLite; please report this`);
  return hits.length === 1 ? candidates[num(hits[0]!.key)]! : null;
}

/** 2 つの名前 (schema の名前も) が、SQLite で同じ名前か。 */
export const sameName = (scratch: DdlScratch, a: string, b: string): boolean =>
  num(scratch.exec(`SELECT ? = ? COLLATE NOCASE AS same`, a, b)[0]?.same) === 1;

/**
 * 利用者の DDL の履歴を再生した SQLite (Worker の SQLite) の、利用者から見えるもの。`sqlite_` で始まる名前 (表の制約の index、
 * sqlite_sequence など) は除く。table は、index なら、その表である。
 */
export function userObjects(scratch: DdlScratch): (SchemaObject & { table: string })[] {
  return scratch.exec(`SELECT type, name, tbl_name FROM sqlite_master WHERE type IN ('table', 'view', 'index') AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\'`)
    .map((r) => ({ kind: String(r.type) as ObjectKind, name: String(r.name), table: String(r.tbl_name) }));
}
