// 取り出した SQL を、先頭から順に D∞ (複数 Region のシミュレータ) と SQLite の両方へ流し、1 文ずつ比べる。
//
// 片方だけが失敗した文は、書込なら SQLite の表の中身を D∞ へ写して揃え、そうできなければ両方から取り除く (SQLite は SAVEPOINT で
// 戻す。D∞ の文は失敗すれば何も残さない)。取り除いた文が
// 作るはずだった名前を覚えておき、その先で「取り出したときは通ったのに、今は SQLite でも通らない」文に当たったら、原因の文の
// 続き (blocked) として数える。原因は 1 回だけ数える。
import { closeSync, openSync, readFileSync, writeSync } from "node:fs";
import { runV2Coprocessor } from "../../src/exec/coprocessor";
import { SqlEngine, type SqlQueryResult } from "../../src/exec/engine";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import type { SqlValue } from "../../src/value";
import { compareStrictResults, formatStrictValue, type OracleResult, type SqliteOracle } from "../oracle/sqlite-oracle";
import { SimCluster } from "../sim/sim-cluster";
import { openOracle, unwire, type ScriptItem } from "./extract";
import { ddlTarget, dmlTarget, foldName, orderKeyColumns, scan, selectTail, type TextToken } from "./sql-text";

export type Verdict =
  | "match" // 答えが同じ、または両方が誤りにした
  | "refused" // D∞ が `unsupported:` で断った
  | "wrong-answer"
  | "wrong-error" // 片方だけが誤りにした
  | "crash" // SQL の誤りではない例外 (TypeError など)
  | "resource-limit"
  | "timeout" // 親 (run.mjs) が付ける
  | "blocked" // 前の文を取り除いた影響で、比べられない
  | "unspecified" // SQLite 自身の答えが、行の読み順で変わる
  | "skipped"; // 比べない文 (EXPLAIN、時刻に依る文)

export interface Outcome {
  n: number;
  v: Verdict;
  /** 同じ原因をまとめる見出し。 */
  key?: string;
  test?: string;
  sql?: string;
  detail?: string;
  /** 答えは合っているが、誤りの文面か列名が違う。 */
  note?: "error-text" | "column-name";
}

const REGION_TABLES = [1, 2, 3, 4, 5, 6, 7, 8];
const SQL_ERRORS = new Set(["SqlError", "UnsupportedError", "ConstraintError", "PredicateEvalError", "ResourceLimitError"]);
/** 書いた直後に中身を比べる表の行数の上限。これより大きい表は、区切り (reset かファイルの終わり) で比べる。 */
const STATE_CHECK_ROWS = 60;
const STATE_CHECK_ROWS_AT_END = 5000;

/**
 * 答えを比べない PRAGMA。1 つのファイルとしての置き方、メモリの使い方、接続の設定で、D∞ には対応するものがない。
 * 外部キーは D∞ が効かせないと決めてあるので、SQLite の側でも効かせない (foreign_keys を流さない)。
 */
const FILE_PRAGMAS =
  /^(foreign_keys|defer_foreign_keys|journal_mode|journal_size_limit|temp_store|temp_store_directory|page_size|max_page_count|page_count|freelist_count|auto_vacuum|incremental_vacuum|mmap_size|cache_size|cache_spill|default_cache_size|synchronous|locking_mode|secure_delete|wal_checkpoint|wal_autocheckpoint|database_list|recursive_triggers|busy_timeout|threads|encoding|data_version|schema_version|compile_options|module_list|function_list|pragma_list|soft_heap_limit|hard_heap_limit|analysis_limit|optimize|shrink_memory|fullfsync|checkpoint_fullfsync|cell_size_check|reverse_unordered_selects|automatic_index|stats)$/;

const ROWID_KEY = "automatic rowid differs";

const ident = (n: string) => `"${n.replaceAll('"', '""')}"`;
const message = (e: unknown) => (e instanceof Error ? e.message : String(e));
/** 誤りの文面から、名前と数を落として見出しにする。関数の名前は残す。 */
export const errorKey = (m: string): string =>
  /^(no such function|wrong number of arguments|unsupported|no such table: sqlite_)/.test(m)
    ? m.replace(/\s+/g, " ").slice(0, 160)
    : m.replace(/\s+/g, " ").replace(/"[^"]*"/g, '"…"').replace(/(: |table |column )[\w.$]+/g, "$1…").replace(/\b\d+\b/g, "N").slice(0, 120);

type Run = { ok: true; res: OracleResult; changes?: number; rowid?: bigint | null } | { ok: false; err: unknown };

function runOracle(o: SqliteOracle, sql: string, params: SqlValue[]): Run {
  try {
    const stmt = o.db.prepare(sql);
    if (stmt.columns().length > 0) return { ok: true, res: o.run(sql, params) };
    const r = stmt.run(...params.map((p) => (p === null ? null : p.value)));
    return { ok: true, res: { columns: [], rows: [] }, changes: Number(r.changes), rowid: BigInt(r.lastInsertRowid) };
  } catch (err) {
    return { ok: false, err };
  }
}

class Pair {
  readonly oracle = openOracle();
  readonly cluster: SimCluster<V2CoprocessorPlan>;
  readonly engine: SqlEngine;
  /** 取り除いた文が作るはずだった名前 → 原因の見出し。 */
  readonly missing = new Map<string, string>();
  /** 中身が食い違った表 → 原因の見出し。 */
  readonly poisoned = new Map<string, string>();
  /** 自動で付いた rowid が SQLite と違う表。rowid を読む文だけが影響を受ける。 */
  readonly rowidDrift = new Set<string>();
  constructor(regions: 1 | 4) {
    this.cluster = new SimCluster<V2CoprocessorPlan>({
      seed: 1,
      regions,
      splitTables: REGION_TABLES,
      ...(regions > 1 ? { indexCuts: [] } : {}),
      coprocessorRunner: runV2Coprocessor,
    });
    this.engine = new SqlEngine(this.cluster.client);
  }
  async dinf(sql: string, params: SqlValue[] = []): Promise<Run> {
    try {
      const res: SqlQueryResult = await this.cluster.run(this.engine.run(sql, params));
      return { ok: true, res, ...(res.changes !== undefined ? { changes: res.changes, rowid: res.lastInsertRowid } : {}) };
    } catch (err) {
      return { ok: false, err };
    }
  }
  close() {
    this.oracle.close();
    this.cluster.close();
  }
}

export interface CompareOptions {
  readonly regions?: 1 | 4;
  /** この番号の文は流さない (前の実行で返ってこなかった文)。 */
  readonly skip?: ReadonlySet<number>;
  readonly onStart?: (n: number, sql: string) => void;
  /** 1 ファイルに使う時間の上限。超えたら、残りを流さずに終わる。 */
  readonly budgetMs?: number;
}

/** 最後まで流したら true、時間の上限で打ち切ったら false。 */
export async function compareScript(items: readonly ScriptItem[], report: (o: Outcome) => void, opts: CompareOptions = {}): Promise<boolean> {
  const deadline = opts.budgetMs === undefined ? Infinity : performance.now() + opts.budgetMs;
  let pair = new Pair(opts.regions ?? 4);
  let n = 0;
  let lost = false;
  /** 区切りで、残った表を全部比べる。 */
  const finish = async () => {
    if (pair.oracle.db.isTransaction) pair.oracle.exec("ROLLBACK");
    if (pair.engine.inTransaction()) await pair.dinf("ROLLBACK");
    const tables = pair.oracle.run("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'").rows;
    for (const [t] of tables) {
      const name = (t as { value: string }).value;
      if (pair.poisoned.has(name.toLowerCase()) || /_(data|idx|content|docsize|config)$/.test(name)) continue;
      const bad = await stateDiff(pair, name, STATE_CHECK_ROWS_AT_END);
      if (bad) report({ n, v: "wrong-answer", key: "table contents differ at the end", sql: `SELECT * FROM ${ident(name)}`, detail: bad });
    }
  };
  for (const item of items) {
    if (item.k === "reset" || item.k === "end") {
      if (!lost) await finish();
      lost = false;
      pair.close();
      pair = new Pair(opts.regions ?? 4);
      continue;
    }
    if (item.k !== "sql") continue;
    n++;
    if (lost) continue;
    if (opts.skip?.has(n)) continue;
    if (performance.now() > deadline) {
      pair.close();
      return false;
    }
    opts.onStart?.(n, item.sql);
    let o: Omit<Outcome, "n">;
    try {
      o = await compareOne(pair, item);
    } catch (e) {
      // SQLite の側が、文を戻すこともできなくなった場合 (壊れたスキーマなど)。次の reset まで比べられない。
      report({ n, v: "skipped", key: `the harness lost the SQLite side: ${message(e).slice(0, 80)}`, sql: item.sql.slice(0, 4000) });
      lost = true;
      continue;
    }
    report({ n, ...o, ...(o.v === "match" && !o.note ? {} : { test: item.test, sql: item.sql.slice(0, 4000) }) });
    if (n % 50 === 0) await new Promise<void>((r) => setImmediate(r));
  }
  pair.close();
  return true;
}

/** 自動で付いた INTEGER PRIMARY KEY だけが違うか。INSERT … SELECT で、読む行の順が SQLite と違うときに起きる。 */
async function onlyRowNumbersDiffer(pair: Pair, table: string): Promise<boolean> {
  const cols = pair.oracle.run(`PRAGMA table_info(${ident(table)})`).rows;
  const rest = cols.filter((r) => !((r[5] as { value: bigint }).value > 0n && /^integer$/i.test((r[2] as { value: string }).value)));
  if (rest.length === 0 || rest.length === cols.length) return false;
  const sql = `SELECT ${rest.map((r) => ident((r[1] as { value: string }).value)).join(",")} FROM ${ident(table)}`;
  const a = runOracle(pair.oracle, sql, []);
  const b = await pair.dinf(sql);
  return a.ok && b.ok && compareStrictResults(a.res, b.res, { sortMode: "rowsort" }).ok;
}

async function stateDiff(pair: Pair, table: string, limit: number): Promise<string | undefined> {
  const count = runOracle(pair.oracle, `SELECT count(*) FROM ${ident(table)}`, []);
  if (!count.ok) return undefined;
  if (Number((count.res.rows[0]![0] as { value: bigint }).value) > limit) return undefined;
  const sql = `SELECT * FROM ${ident(table)}`;
  const a = runOracle(pair.oracle, sql, []);
  const b = await pair.dinf(sql);
  if (!a.ok) return undefined;
  if (!b.ok) return `SELECT * fails: ${message(b.err)}`;
  const cmp = compareStrictResults(a.res, b.res, { sortMode: "rowsort" });
  return cmp.ok ? undefined : cmp.diff;
}

/** 写し取って揃える表の行数の上限。 */
const SYNC_ROWS = 3000;

/**
 * SQLite の表の中身を D∞ へ写して、2 つを揃える。D∞ が断った書込 (WITH RECURSIVE の INSERT など) や、違う答えになった書込の後でも、
 * その先の文を同じ中身で比べられるようにする。揃えられなければ false。
 */
async function syncTable(pair: Pair, table: string): Promise<boolean> {
  const t = ident(table);
  const info = runOracle(pair.oracle, `SELECT count(*) FROM ${t}`, []);
  if (!info.ok || Number((info.res.rows[0]![0] as { value: bigint }).value) > SYNC_ROWS) return false;
  const cols = pair.oracle.run(`PRAGMA table_info(${t})`).rows.map((r) => ({
    name: (r[1] as { value: string }).value,
    ipk: (r[2] as { value: string }).value.toUpperCase() === "INTEGER" && (r[5] as { value: bigint }).value > 0n,
  }));
  const withRowid = cols.some((c) => c.ipk) ? undefined : runOracle(pair.oracle, `SELECT rowid, * FROM ${t}`, []);
  const rows = withRowid?.ok ? withRowid : runOracle(pair.oracle, `SELECT * FROM ${t}`, []);
  if (!rows.ok) return false;
  const names = [...(withRowid?.ok ? ["rowid"] : []), ...cols.map((c) => ident(c.name))];
  if (!(await pair.dinf(`DELETE FROM ${t}`)).ok) return false;
  for (let i = 0; i < rows.res.rows.length; i += 50) {
    const part = rows.res.rows.slice(i, i + 50);
    let p = 0;
    const values = part.map((r) => `(${r.map(() => `?${++p}`).join(",")})`).join(",");
    if (!(await pair.dinf(`INSERT INTO ${t}(${names.join(",")}) VALUES ${values}`, part.flat())).ok) return false;
  }
  return (await stateDiff(pair, table, SYNC_ROWS)) === undefined;
}

/**
 * D∞ が断った CREATE を、意味の近い、受け付ける形に書き換える。断られたことは数えたうえで、その表を使う先の文を比べ続けるために使う。
 */
function fallbackCreate(pair: Pair, sql: string, toks: readonly TextToken[], name: string): string | undefined {
  const cut = (a: number, b: number) => sql.slice(0, a) + " " + sql.slice(b);
  if (toks[1] && /^(TEMP|TEMPORARY)$/.test(toks[1].upper) && toks[2]?.upper === "TABLE") {
    const rest = cut(toks[1].start, toks[1].end);
    return toks.some((t) => t.upper === "SELECT") ? undefined : rest;
  }
  if (toks[1]?.upper === "TABLE" && /^(temp|temporary)$/i.test(toks[2]?.text ?? "") && toks[3]?.text === ".") return cut(toks[2]!.start, toks[3].end);
  if (toks[1]?.upper === "VIRTUAL" && toks.some((t) => /^fts5$/i.test(t.text))) {
    // 索引の持ち方だけの設定。答えには関わらない。
    const plain = sql.replace(/,\s*(detail|prefix|columnsize)\s*=\s*('[^']*'|"[^"]*"|\w+)/gi, "");
    return plain === sql ? undefined : plain;
  }
  if (toks[1]?.upper === "TABLE" && toks.some((t) => t.upper === "AS") && !toks.slice(0, 7).some((t) => t.text === "(")) {
    // CREATE TABLE … AS SELECT。SQLite が決めた列の定義をそのまま使う (中身は syncTable が写す)。
    const row = pair.oracle.run("SELECT sql FROM sqlite_schema WHERE type='table' AND lower(name)=?1", [{ tag: "text", value: name }]).rows[0];
    return row?.[0] ? (row[0] as { value: string }).value : undefined;
  }
  return undefined;
}

async function compareOne(pair: Pair, item: Extract<ScriptItem, { k: "sql" }>): Promise<Omit<Outcome, "n">> {
  const { oracle, engine } = pair;
  const sql = item.sql;
  const params = (item.params ?? []).map(unwire);
  const toks = scan(sql);
  const head = toks[0]?.upper ?? "";
  const names = new Set(toks.filter((t) => t.kind === "word" || t.kind === "quoted").map(foldName));
  if (head === "EXPLAIN") return { v: "skipped", key: "EXPLAIN" };
  if (isTimeDependent(toks)) return { v: "skipped", key: "depends on the clock, the library version or random()" };
  for (const [name, cause] of pair.poisoned) if (names.has(name)) {
    if (head === "DROP") {
      runOracle(oracle, sql, []);
      await pair.dinf(sql);
      pair.poisoned.delete(name);
    }
    return { v: "blocked", key: cause };
  }

  for (const t of pair.rowidDrift) {
    if (names.has(t) && [...names].some((n) => /^(rowid|_rowid_|oid)$/.test(n))) return { v: "blocked", key: `wrong-answer: ${ROWID_KEY}` };
  }
  const ddl = ddlTarget(toks);
  const failure = (err: unknown): Omit<Outcome, "n"> => {
    const m = message(err);
    const name = err instanceof Error ? err.name : "";
    if (name === "UnsupportedError") return { v: "refused", key: errorKey(m), detail: m };
    if (name === "ResourceLimitError") return { v: "resource-limit", key: errorKey(m), detail: m };
    if (!SQL_ERRORS.has(name)) return { v: "crash", key: `${name}: ${errorKey(m)}`, detail: (err as Error).stack?.split("\n").slice(0, 4).join(" | ") ?? m };
    return { v: "wrong-error", key: `D∞ fails: ${errorKey(m)}`, detail: `D∞: ${m}; SQLite: ok` };
  };
  const drop = (o: Omit<Outcome, "n">) => {
    const cause = `${o.v}: ${o.key}`;
    if (ddl) {
      if (ddl.verb !== "DROP") pair.missing.set(ddl.name, cause);
      if (ddl.verb === "ALTER") for (const t of toks) if (t.kind === "word" || t.kind === "quoted") pair.missing.set(foldName(t), cause);
    }
    return o;
  };
  const causeOf = () => {
    for (const nm of names) if (pair.missing.has(nm)) return pair.missing.get(nm)!;
    return undefined;
  };

  // 接続か保存先の設定と、取引の制御。SQLite の SAVEPOINT の中では流せない。
  if (/^(PRAGMA|ATTACH|DETACH|VACUUM|REINDEX|ANALYZE)$/.test(head)) {
    if (head === "PRAGMA" && FILE_PRAGMAS.test(pragmaName(toks))) return { v: "skipped", key: "PRAGMA about the database file, memory or foreign key enforcement" };
    const d = await pair.dinf(sql, params);
    if (!d.ok) {
      const o = failure(d.err);
      if (item.err !== undefined) return { v: "match" };
      return head === "PRAGMA" && o.v === "refused" ? { ...o, key: `unsupported: PRAGMA ${pragmaName(toks)}` } : o;
    }
    const s = runOracle(oracle, sql, params);
    if (!s.ok) return { v: "wrong-error", key: `SQLite fails: ${errorKey(message(s.err))}`, detail: message(s.err) };
    return compareRows(pair, sql, params, s.res, d.res);
  }
  if (/^(BEGIN|COMMIT|END|ROLLBACK|SAVEPOINT|RELEASE)$/.test(head)) {
    const s = runOracle(oracle, sql, params);
    const d = await pair.dinf(sql, params);
    if (s.ok !== d.ok || oracle.db.isTransaction !== engine.inTransaction()) {
      if (oracle.db.isTransaction) oracle.exec("ROLLBACK");
      if (engine.inTransaction()) await pair.dinf("ROLLBACK");
      if (item.err === undefined && !s.ok) return { v: "blocked", key: causeOf() ?? `drift: ${errorKey(message(s.err))}` };
      if (!d.ok && s.ok) return failure(d.err);
      return { v: "wrong-error", key: `transaction state differs after ${head}`, detail: `SQLite: ${s.ok ? "ok" : message(s.err)}; D∞: ${d.ok ? "ok" : message(d.err)}` };
    }
    return { v: "match" };
  }

  // OR FAIL は途中までの書込を残し、OR ROLLBACK は取引ごと戻す。D∞ の側を SAVEPOINT で包むと、その違いが見えなくなる。
  const keepsPartial = /^(INSERT|REPLACE|UPDATE)$/.test(head) && toks.some((t, i) => (t.upper === "FAIL" || t.upper === "ROLLBACK") && toks[i - 1]?.upper === "OR");
  oracle.exec("SAVEPOINT dinf_h");
  const s = runOracle(oracle, sql, params);
  const release = (undo: boolean) => {
    // OR ROLLBACK は、失敗すると SAVEPOINT ごと取引を閉じる。
    if (!oracle.db.isTransaction) return;
    if (undo) oracle.exec("ROLLBACK TO dinf_h");
    oracle.exec("RELEASE dinf_h");
  };

  if (!s.ok) {
    release(false);
    // D∞ が受け付けてしまったときに戻せるよう、取引か SAVEPOINT の中で流す。
    const open = engine.inTransaction();
    const wrap = !keepsPartial && !/^(SELECT|VALUES)$/.test(head);
    if (wrap) await pair.dinf(open ? "SAVEPOINT dinf_h" : "BEGIN");
    const d = await pair.dinf(sql, params);
    if (wrap && engine.inTransaction()) {
      if (open) {
        await pair.dinf("ROLLBACK TO dinf_h");
        await pair.dinf("RELEASE dinf_h");
      } else await pair.dinf("ROLLBACK");
    }
    if (oracle.db.isTransaction !== engine.inTransaction()) {
      if (oracle.db.isTransaction) oracle.exec("ROLLBACK");
      if (engine.inTransaction()) await pair.dinf("ROLLBACK");
      if (!d.ok && (d.err as Error).name === "UnsupportedError") return failure(d.err);
      if (!d.ok) return { v: "wrong-error", key: "transaction state differs after a failed statement", detail: `SQLite: ${message(s.err)}; D∞: ${message(d.err)}` };
    }
    // SQLite だけが途中までの書込を残した。写しておかないと、後の文が食い違って見える。
    if (!d.ok && keepsPartial && (d.err as Error).name === "UnsupportedError") {
      const target = dmlTarget(toks);
      if (target !== undefined && !(await syncTable(pair, target))) pair.poisoned.set(target, `refused: ${errorKey(message(d.err))}`);
      return failure(d.err);
    }
    const sm = message(s.err);
    if (!d.ok && !SQL_ERRORS.has((d.err as Error).name)) return failure(d.err);
    if (item.err === undefined) {
      if (ddl && ddl.verb === "CREATE") pair.missing.set(ddl.name, causeOf() ?? `drift: ${errorKey(sm)}`);
      return { v: "blocked", key: causeOf() ?? `drift: ${errorKey(sm)}`, detail: sm };
    }
    if (d.ok) {
      const cause = causeOf();
      if (cause) return { v: "blocked", key: cause };
      return { v: "wrong-error", key: `SQLite fails: ${errorKey(sm)}`, detail: `SQLite: ${sm}; D∞: ok` };
    }
    const dm = message(d.err);
    return dm === sm ? { v: "match" } : { v: "match", note: "error-text", key: `${errorKey(sm)}  →  ${errorKey(dm)}`, detail: `SQLite: ${sm}; D∞: ${dm}` };
  }

  const d = await pair.dinf(sql, params);
  if (!d.ok) {
    if (oracle.db.isTransaction && (ddl === undefined || ddl.verb === "CREATE")) {
      const o = failure(d.err);
      const written = ddl ? undefined : dmlTarget(toks);
      if (written !== undefined && (await syncTable(pair, written))) {
        release(false);
        return o;
      }
      const plain = ddl ? fallbackCreate(pair, sql, toks, ddl.name) : undefined;
      if (plain !== undefined && (await pair.dinf(plain, params)).ok) {
        // CREATE … AS SELECT は SQLite の表をそのまま残して中身を写し、ほかは書き換えた文で作り直す。
        if (toks.some((t) => t.upper === "SELECT")) {
          if (await syncTable(pair, ddl!.name)) {
            release(false);
            pair.missing.delete(ddl!.name);
            return o;
          }
        } else {
          oracle.exec("ROLLBACK TO dinf_h");
          if (runOracle(oracle, plain, params).ok) {
            release(false);
            pair.missing.delete(ddl!.name);
            return o;
          }
        }
        await pair.dinf(`DROP TABLE ${ident(ddl!.name)}`);
      }
    }
    release(true);
    if (oracle.db.isTransaction !== engine.inTransaction()) {
      if (oracle.db.isTransaction) oracle.exec("ROLLBACK");
      if (engine.inTransaction()) await pair.dinf("ROLLBACK");
    }
    return drop(failure(d.err));
  }
  release(false);
  if (ddl) {
    if (ddl.verb === "CREATE") pair.missing.delete(ddl.name);
    if (ddl.verb === "DROP") pair.rowidDrift.delete(ddl.name);
  }
  const target = dmlTarget(toks);
  if (target !== undefined && /^(INSERT|REPLACE|UPDATE|DELETE|WITH)$/.test(head)) {
    const bad = await stateDiff(pair, target, STATE_CHECK_ROWS);
    // RETURNING のない INSERT だけ、最後に付いた rowid を比べる。
    const rowidDiffers =
      /^(INSERT|REPLACE)$/.test(head) && s.changes !== undefined && s.changes > 0 && s.changes === d.changes && d.rowid != null && d.rowid !== s.rowid;
    if (bad) {
      const fromSelect = toks.some((t) => t.upper === "SELECT") && head !== "UPDATE" && head !== "DELETE";
      const tail = selectTail(toks);
      let key = rowidDiffers && !fromSelect ? ROWID_KEY : "table contents differ after a write";
      if (fromSelect && !tail.orderBy && (await onlyRowNumbersDiffer(pair, target))) key = "INSERT … SELECT numbers the rows in another order";
      if (fromSelect && !tail.orderBy && tail.limitAt !== undefined) {
        const ok = await syncTable(pair, target);
        if (!ok) pair.poisoned.set(target, "unspecified: LIMIT without ORDER BY");
        return { v: "unspecified", key: "LIMIT without ORDER BY", detail: bad };
      }
      if (!(await syncTable(pair, target))) pair.poisoned.set(target, `wrong-answer: ${key}`);
      return { v: "wrong-answer", key, detail: bad };
    }
    if (rowidDiffers && !pair.rowidDrift.has(target)) {
      pair.rowidDrift.add(target);
      if (toks.some((t) => t.upper === "SELECT")) return { v: "wrong-answer", key: "INSERT … SELECT numbers the rows in another order", detail: `last rowid: SQLite: ${s.rowid}; D∞: ${d.rowid}` };
      return { v: "wrong-answer", key: ROWID_KEY, detail: `SQLite: ${s.rowid}; D∞: ${d.rowid}` };
    }
    if (s.res.columns.length === 0) {
      if (d.changes !== s.changes && head !== "WITH") return { v: "wrong-answer", key: "changes differ", detail: `SQLite: ${s.changes}; D∞: ${d.changes}` };
      return { v: "match" };
    }
    // RETURNING の行の順は決まっていない。書いた後では、同じ文を流し直して確かめることもできない。
    const cmp = compareStrictResults(s.res, d.res, { sortMode: "rowsort" });
    return cmp.ok ? { v: "match" } : { v: "wrong-answer", key: "RETURNING rows differ", detail: cmp.diff! };
  }
  return compareRows(pair, sql, params, s.res, d.res);
}

function compareRows(pair: Pair, sql: string, params: SqlValue[], s: OracleResult, d: OracleResult): Omit<Outcome, "n"> {
  const toks = scan(sql);
  const tail = selectTail(toks);
  const ordered = tail.orderBy !== undefined;
  const rowsort = compareStrictResults(s, d, { sortMode: "rowsort" });
  const inOrder = !ordered || compareStrictResults(s, d).ok;
  if (rowsort.ok && inOrder) {
    if (s.columns.length === d.columns.length && s.columns.some((c, i) => c !== d.columns[i])) {
      const i = s.columns.findIndex((c, k) => c !== d.columns[k]);
      return { v: "match", note: "column-name", key: "column name differs", detail: `SQLite: ${s.columns[i]}; D∞: ${d.columns[i]}` };
    }
    return { v: "match" };
  }
  if (rowsort.ok) {
    const keys = orderKeyColumns(tail, s.columns);
    const project = (r: OracleResult): OracleResult => ({ columns: [], rows: r.rows.map((row) => keys!.map((k) => row[k]!)) });
    if (keys && compareStrictResults(project(s), project(d)).ok) return { v: "unspecified", key: "order of rows with equal ORDER BY keys" };
  }
  if (!ordered && tail.limitAt !== undefined && s.rows.length === d.rows.length) {
    // ORDER BY のない LIMIT は、どの行を返してもよい。LIMIT を外した答えに含まれていればよい。
    const whole = runOracle(pair.oracle, sql.slice(0, tail.limitAt), params.slice(0, countParams(sql.slice(0, tail.limitAt))));
    if (whole.ok && contains(whole.res.rows, d.rows)) return { v: "unspecified", key: "LIMIT without ORDER BY" };
  }
  const seen = unspecifiedBySqlite(pair.oracle, sql, params, s, d, ordered);
  if (seen) return { v: "unspecified", key: seen, detail: rowsort.diff ?? "order" };
  return { v: "wrong-answer", key: rowsort.ok ? "row order differs" : "rows differ", detail: rowsort.diff ?? "same rows, other order" };
}

/** 文面に出てくる ?N の最大の番号。取り出した文の引数は、すべて ?N に直してある。 */
const countParams = (sql: string) => Math.max(0, ...scan(sql).filter((t) => t.kind === "param").map((t) => Number(t.text.slice(1))));

/** 行の多重集合として、all が some を含むか。 */
function contains(all: readonly SqlValue[][], some: readonly SqlValue[][]): boolean {
  const left = new Map<string, number>();
  const key = (r: readonly SqlValue[]) => r.map(formatStrictValue).join("|");
  for (const r of all) left.set(key(r), (left.get(key(r)) ?? 0) + 1);
  return some.every((r) => {
    const n = left.get(key(r)) ?? 0;
    left.set(key(r), n - 1);
    return n > 0;
  });
}

/**
 * SQLite 自身の答えが、表の行の読み順で変わるか。変わるなら、もともと決まっていない答え (同順位の並び、ORDER BY のない LIMIT、集約の
 * 素の列、照合で等しい値の代表など) である。
 *
 * 表と同じ名前の TEMP VIEW (行をでたらめな順に返す) を手前に置いて、同じ文を何度か流す。D∞ の答えがその中に出てくれば、許された
 * 答えの 1 つだと分かる。出てこなければ別の見出しにして、人が見られるようにする。
 */
function unspecifiedBySqlite(o: SqliteOracle, sql: string, params: SqlValue[], s: OracleResult, d: OracleResult, ordered: boolean): string | undefined {
  const toks = scan(sql);
  const names = new Set(toks.filter((t) => t.kind === "word" || t.kind === "quoted").map(foldName));
  const same = (a: OracleResult, b: OracleResult) => compareStrictResults(a, b, { sortMode: ordered ? "nosort" : "rowsort" }).ok;
  let varies = false;
  let reached = false;
  const attempt = () => {
    const r = runOracle(o, sql, params);
    if (!r.ok) return false;
    if (!same(s, r.res)) varies = true;
    if (same(d, r.res)) reached = true;
    return true;
  };
  o.exec("PRAGMA reverse_unordered_selects=ON");
  attempt();
  o.exec("PRAGMA reverse_unordered_selects=OFF");
  o.exec("SAVEPOINT dinf_shuffle");
  try {
    const rowid = [...names].find((n) => /^(rowid|_rowid_|oid)$/.test(n));
    for (const [t] of o.run("SELECT name FROM main.sqlite_schema WHERE type='table'").rows) {
      const name = (t as { value: string }).value;
      if (!names.has(name.toLowerCase())) continue;
      // LIMIT -1 がないと、外側の形によって SQLite が内側の ORDER BY を省く。
      const cols = rowid ? `${rowid} AS ${rowid}, *` : "*";
      o.exec(`CREATE TEMP VIEW ${ident(name)} AS SELECT ${cols} FROM main.${ident(name)} ORDER BY random() LIMIT -1`);
    }
    for (let i = 0; i < 60 && !(varies && reached); i++) {
      if (!attempt()) break;
      if (i === 12 && !varies) break;
    }
  } catch {
    // 仮想表など、VIEW で隠せないもの。
  } finally {
    o.exec("ROLLBACK TO dinf_shuffle");
    o.exec("RELEASE dinf_shuffle");
  }
  if (!varies) return undefined;
  return reached ? "SQLite gives the same answer for another row order" : "SQLite's answer depends on the row order; D∞'s answer was not among those tried";
}

function isTimeDependent(toks: readonly TextToken[]): boolean {
  return toks.some(
    (t, i) =>
      /^(CURRENT_TIME|CURRENT_DATE|CURRENT_TIMESTAMP)$/.test(t.upper) ||
      (t.kind === "string" && /^'now'$/i.test(t.text)) ||
      (/^(RANDOM|RANDOMBLOB|SQLITE_VERSION|SQLITE_SOURCE_ID|SQLITE_COMPILEOPTION_GET|SQLITE_COMPILEOPTION_USED)$/.test(t.upper) && toks[i + 1]?.text === "(") ||
      (/^(DATE|TIME|DATETIME|JULIANDAY|UNIXEPOCH)$/.test(t.upper) && toks[i + 1]?.text === "(" && toks[i + 2]?.text === ")"),
  );
}

function pragmaName(toks: readonly TextToken[]): string {
  const i = toks[2]?.text === "." ? 3 : 1;
  return toks[i]?.text.toLowerCase() ?? "";
}

/** 取り出したスクリプトを読んで比べ、文ごとの結果を 1 行ずつ書く。途中で止められても、それまでの結果は残る。 */
export async function compareFile(script: string, out: string, opts: CompareOptions = {}): Promise<void> {
  const items = readFileSync(script, "utf8").trim().split("\n").map((l) => JSON.parse(l) as ScriptItem);
  const fd = openSync(out, "w");
  try {
    const started = performance.now();
    const complete = await compareScript(items, (o) => void writeSync(fd, JSON.stringify(o) + "\n"), {
      ...opts,
      onStart: (n, sql) => process.send?.({ n, sql: sql.slice(0, 4000) }),
    });
    writeSync(fd, JSON.stringify({ done: true, complete, ms: Math.round(performance.now() - started) }) + "\n");
  } finally {
    closeSync(fd);
  }
}
