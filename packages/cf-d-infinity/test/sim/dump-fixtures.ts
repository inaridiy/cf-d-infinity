// 論理ダンプの試験 (logical-dump*) が共有する道具: バックアップを文面にする、文面をシミュレータの D∞ へ読み込む、
// `sqlite3 .dump` と同じ形の文面を node:sqlite から作る。
import type { DatabaseSync } from "node:sqlite";
import { EngineExecutor } from "../../src/api/executor";
import { decodeManifest, manifestKey, type BackupManifest } from "../../src/backup/format";
import { writeDump, type DumpOptions, type DumpSummary } from "../../src/dump/dump";
import { Loader, type LoadOptions, type LoadSummary, type LoadTarget } from "../../src/dump/load";
import { raiseRowid } from "../../src/dump/rowid";
import { KEYWORDS } from "../../src/sql/schema-text";
import type { SqlValue } from "../../src/value";
import type { Cluster } from "./backup-fixtures";

/** バックアップ id の目録。 */
export function manifestOf(c: Cluster, id: string): BackupManifest {
  const bytes = c.backups.objects.get(manifestKey(id));
  if (!bytes) throw new Error(`no manifest for backup ${id}`);
  const manifest = decodeManifest(bytes);
  if (manifest === "deleted") throw new Error(`backup ${id} was deleted`);
  return manifest;
}

/** バックアップ id を文面にする。chunkChars を小さくすると、文面が細かく切れて渡る。 */
export async function dumpOf(c: Cluster, id: string, options: DumpOptions = {}): Promise<{ sql: string; summary: DumpSummary; pieces: number }> {
  const parts: string[] = [];
  const summary = await writeDump(
    manifestOf(c, id),
    { readPart: async (key) => c.backups.objects.get(key) ?? null },
    (text) => void parts.push(text),
    options,
  );
  return { sql: parts.join(""), summary, pieces: parts.length };
}

/**
 * シミュレータのクラスタへの読み込み口。束ごとに別の Worker (カタログと rowid の写しが別) を順に使うので、読み込みが 1 つの isolate の
 * 記憶に頼っていれば、ここで分かる。
 */
export function loadTarget(c: Cluster, workers = 2): LoadTarget {
  const seats = Array.from({ length: workers }, () => {
    const client = c.newWorker();
    return { cache: c.workers.at(-1)!, executor: new EngineExecutor(client, { runtime: c.rt }) };
  });
  let turn = 0;
  const next = () => seats[turn++ % seats.length]!;
  return {
    objects: async () => Number(((await next().executor.execute({ sql: "SELECT count(*) FROM sqlite_master" })).rows[0]![0] as { value: bigint }).value),
    execute: async (stmt) => void (await next().executor.execute(stmt)),
    batch: async (stmts) => void (await next().executor.batch(stmts)),
    raiseRowid: (table, after) => raiseRowid(next().cache, table, after),
  };
}

/** 文面 sql を、chunk 文字ずつに切って読み込む (切れ目は、文字列や注釈の途中にも来る)。 */
export async function loadInto(c: Cluster, sql: string, options: LoadOptions & { chunk?: number; workers?: number; target?: LoadTarget } = {}): Promise<LoadSummary> {
  const { chunk = 4096, workers, target = loadTarget(c, workers), ...rest } = options;
  const loader = new Loader(target, rest);
  return c.run(
    (async () => {
      for (let at = 0; at < sql.length; at += chunk) await loader.push(sql.slice(at, at + chunk));
      return loader.finish();
    })(),
  );
}

// ---- `sqlite3 .dump` と同じ形 ----

/** シェルの quoteChar: 英数字だけで予約語でもない名前は、引用しない。 */
const quoted = (name: string) => (/^[A-Za-z_][A-Za-z0-9_]*$/.test(name) && !KEYWORDS.has(name.toUpperCase()) ? name : `"${name.replaceAll('"', '""')}"`);

/** シェルの output_quoted_escaped_string: 改行と復帰は、文面に現れない目印に置き換えて、replace() で戻す。 */
function shellText(text: string): string {
  const q = (s: string) => `'${s.replaceAll("'", "''")}'`;
  const mark = (...candidates: string[]) => candidates.find((m) => !text.includes(m))!;
  const nl = text.includes("\n") ? mark("\\n", "\\012", "(nl-9z)") : null;
  const cr = text.includes("\r") ? mark("\\r", "\\015", "(cr-9z)") : null;
  let out = q(text.replaceAll("\n", nl ?? "\n").replaceAll("\r", cr ?? "\r"));
  if (nl !== null) out = `replace(${out},${q(nl)},char(10))`;
  if (cr !== null) out = `replace(${out},${q(cr)},char(13))`;
  return out;
}

/**
 * `sqlite3 .dump` (シェルの dump_callback) と同じ形の文面を作る。値は、シェルの MODE_Insert と同じに書く: REAL は `%!.20g`、
 * 無限大は `1e999`、改行のある文字列は replace()。仮想表は、シェルと同じく writable_schema で sqlite_schema に直接入れる。
 */
export function sqliteDump(db: DatabaseSync): string {
  const out: string[] = ["PRAGMA foreign_keys=OFF;", "BEGIN TRANSACTION;"];
  const all = (sql: string, ...params: (string | number)[]) => {
    const stmt = db.prepare(sql);
    stmt.setReadBigInts(true);
    return stmt.all(...params) as Record<string, unknown>[];
  };
  const tables = all("SELECT name, sql FROM sqlite_schema WHERE type='table' AND sql NOT NULL ORDER BY tbl_name='sqlite_sequence', rowid");
  let writable = false;
  for (const { name, sql } of tables as { name: string; sql: string }[]) {
    if (name === "sqlite_sequence") out.push("DELETE FROM sqlite_sequence;");
    else if (/^sqlite_stat/.test(name)) out.push("ANALYZE sqlite_schema;");
    else if (name.startsWith("sqlite_")) continue;
    else if (/^CREATE VIRTUAL TABLE/i.test(sql)) {
      if (!writable) out.push("PRAGMA writable_schema=ON;");
      writable = true;
      out.push(`INSERT INTO sqlite_schema(type,name,tbl_name,rootpage,sql)VALUES('table','${name.replaceAll("'", "''")}','${name.replaceAll("'", "''")}',0,'${sql.replaceAll("'", "''")}');`);
      continue;
    } else out.push(/^CREATE TABLE ['"]/.test(sql) ? `CREATE TABLE IF NOT EXISTS ${sql.slice(13)};` : `${sql};`);
    // 生成列は書かない (シェルは table_xinfo の hidden を見て除く)。
    const columns = (all(`PRAGMA table_xinfo(${quoted(name)})`) as { name: string; hidden: bigint }[]).filter((c) => c.hidden === 0n);
    const listed = columns.length !== all(`PRAGMA table_xinfo(${quoted(name)})`).length;
    const select = db.prepare(`SELECT ${columns.map((c) => `typeof(${quoted(c.name)}), CASE typeof(${quoted(c.name)}) WHEN 'real' THEN printf('%!.20g', ${quoted(c.name)}) WHEN 'text' THEN ${quoted(c.name)} WHEN 'blob' THEN hex(${quoted(c.name)}) ELSE ${quoted(c.name)} END`).join(", ")} FROM ${quoted(name)}`);
    select.setReadBigInts(true);
    select.setReturnArrays(true);
    for (const row of select.all() as unknown as unknown[][]) {
      const values = columns.map((_, i) => {
        const type = row[2 * i];
        const v = row[2 * i + 1];
        if (type === "null") return "NULL";
        if (type === "integer") return String(v);
        if (type === "real") return v === "Inf" ? "1e999" : v === "-Inf" ? "-1e999" : String(v);
        if (type === "text") return shellText(v as string);
        return `X'${String(v).toLowerCase()}'`;
      });
      out.push(`INSERT INTO ${quoted(name)}${listed ? `(${columns.map((c) => quoted(c.name)).join(",")})` : ""} VALUES(${values.join(",")});`);
    }
  }
  if (writable) out.push("PRAGMA writable_schema=OFF;");
  for (const { sql } of all("SELECT sql FROM sqlite_schema WHERE sql NOT NULL AND type IN ('index','trigger','view') ORDER BY rowid") as { sql: string }[]) out.push(`${sql};`);
  out.push("COMMIT;");
  return out.join("\n") + "\n";
}

export const int = (v: SqlValue | undefined): bigint => (v as { value: bigint }).value;
