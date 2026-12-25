// 1 つのアプリの migration と問い合わせを、D∞ と node:sqlite の両方で順に実行し、文ごとの違いを数える。
//
// 入力: <アプリ>/migrations/*.sql (名前の順に流す) と、あれば <アプリ>/queries.sql (`;` 区切り。引数は `?` か `?N`)。
// 出力: AppReport (JSON)。集計は scripts/real-schemas.mjs がする。
//
// SQLite は 2 つ使う。
// - orig: 元の文のまま流す。文がそもそも SQLite で通るかを見る。
// - mirror: D∞ と同じ形の表を持たせる。D∞ が断った句 (CHECK、外部キーなど) を外した文を、D∞ と mirror の両方に流す。
//   句を外しても通らない文 (VIEW、ALTER … DROP COLUMN など) は mirror だけに流し、変わった表を D∞ に作り直す。
//   こうして、1 文が断られても後の文と問い合わせを比べ続ける。

import { readFileSync, readdirSync, existsSync, writeFileSync } from "node:fs";
import { basename, join } from "node:path";
import { SqlEngine } from "../../src/exec/engine";
import { asciiFold, sqlBlob, sqlInt, sqlReal, sqlText, type SqlValue } from "../../src/value";
import { SqliteOracle, compareStrictResults, type OracleResult } from "../oracle/sqlite-oracle";
import { InMemTxnClient } from "../sim/inmem-txn";
import { SeededRng } from "../sim/virtual-runtime";
import { bare, featuresOf, functionsOf, lex, splitStatements, strip, type StripKind } from "./statements";

export interface Finding {
  readonly where: "migration" | "schema" | "data" | "query" | "generated insert";
  readonly kind: string;
  readonly sql: string;
  readonly params?: string;
  readonly detail: string;
}

export interface AppReport {
  readonly app: string;
  readonly files: number;
  readonly statements: number;
  /** 元の文のまま両方が受けた文。 */
  readonly accepted: number;
  /** SQLite も断った文 (移行の順や、データに依る)。 */
  readonly sqliteRefused: number;
  /** この移行の履歴を最後まで流すのに要る機能。空なら、いま全部が流れる。機能 → それを要した文の数。 */
  readonly blockers: Record<string, number>;
  /** 移行で使う機能 → 文の数。 */
  readonly schemaFeatures: Record<string, number>;
  readonly queryFeatures: Record<string, number>;
  readonly tables: number;
  readonly generatedRows: number;
  readonly queries: { total: number; equal: number; orderOnly: number; bothError: number; refused: Record<string, number>; different: number };
  readonly findings: Finding[];
}

const errText = (e: unknown): string => (e instanceof Error ? e.message : String(e));

type Outcome = { ok: true; res: OracleResult & { changes?: number } } | { ok: false; err: string };
async function attempt(f: () => unknown): Promise<Outcome> {
  try {
    return { ok: true, res: (await f()) as OracleResult };
  } catch (e) {
    return { ok: false, err: errText(e) };
  }
}

const STRIP_OF: readonly [RegExp, StripKind, string][] = [
  [/CHECK constraints/, "check", "CHECK"],
  [/FOREIGN KEY/, "foreign-key", "foreign keys"],
  [/GENERATED/, "generated", "generated columns"],
  [/STRICT/, "strict", "STRICT"],
  [/constraint ON CONFLICT/, "constraint-on-conflict", "ON CONFLICT on a constraint"],
];

/** 断りの文面を、機能の名前に直す。 */
function labelOf(err: string, sql: string): string {
  for (const [re, , label] of STRIP_OF) if (re.test(err)) return label;
  if (/sqlite_(master|schema|sequence)/i.test(err)) return /sequence/i.test(err) ? "sqlite_sequence" : "sqlite_master";
  const pragma = /no such table: (pragma_\w+)/i.exec(err)?.[1];
  if (pragma) return `table-valued ${pragma}`;
  const m = /no such function: (\w+)/i.exec(err);
  if (m) return `function ${m[1]!.toLowerCase()}`;
  if (/VIEW/.test(err)) return "views";
  if (/TRIGGER|RAISE/.test(err)) return "triggers";
  if (/expression indexes/.test(err)) return "expression indexes";
  if (/partial index WHERE/.test(err)) return "partial index predicate";
  if (/^unsupported: PRAGMA/.test(err)) return `PRAGMA ${bare(lex(sql)[1]).toLowerCase()}`;
  if (/^unsupported: table-valued function/.test(err)) return `table-valued ${/function (\w+)/.exec(err)?.[1] ?? ""}`;
  if (/^Cannot add a (NOT NULL column|column with non-constant default)/.test(err)) return "ADD COLUMN with NOT NULL without DEFAULT, or a non-constant DEFAULT, on an empty table";
  const column = /no such column: (.+)$/.exec(err)?.[1];
  if (column !== undefined && sql.includes(`"${column}"`)) return 'double-quoted string literal ("x" that is not a column)';
  if (/^unsupported: /.test(err)) return err.slice("unsupported: ".length).slice(0, 80);
  return `error: ${err.replace(/["'`][^"'`]*["'`]/g, "…").replace(/: \S+$/, ": …").slice(0, 90)}`;
}

/** 一番外の LIMIT を外した文。外す物がなければ null を返す。引数の番号が変わらないように、式は 0 を掛けて残す。 */
function withoutLimit(sql: string): string | null {
  const toks = lex(sql);
  let depth = 0;
  let at = -1;
  toks.forEach((t, i) => {
    if (t.text === "(") depth++;
    else if (t.text === ")") depth--;
    else if (depth === 0 && t.upper === "LIMIT") at = i;
  });
  if (at < 0) return null;
  const rest = toks.slice(at + 1).filter((t) => t.kind === "param").map((t) => t.text);
  return `${sql.slice(0, toks[at]!.start)} LIMIT -1 OFFSET ${["0", ...rest.map((p) => `0 * coalesce(${p}, 0)`)].join(" + ")}`;
}

/** 新しく振られた rowid (前の最大より大きい値) を同じ物に置き換える。D∞ は巻き戻した取引の番号を使い回さない。 */
function hideNewIds(r: OracleResult, column: string | undefined, before: bigint): OracleResult {
  const at = column === undefined ? -1 : r.columns.findIndex((c) => asciiFold(c) === asciiFold(column));
  if (at < 0) return r;
  return { columns: r.columns, rows: r.rows.map((row) => row.map((v, i) => (i === at && v !== null && v.tag === "int" && v.value > before ? sqlText("<new id>") : v))) };
}

const STARTED_MS = Date.now();

/** SQLite の時計と乱数は止められないので、このプロセスが動いている間の時刻を指す値と乱数を、同じ物に置き換えてから比べる。 */
function clockless(r: OracleResult): OracleResult {
  const now = Date.now();
  const near = (ms: number): boolean => ms > STARTED_MS - 2000 && ms < now + 2000;
  const cell = (v: SqlValue): SqlValue => {
    if (v === null || v.tag === "blob") return v;
    if (v.tag === "text") {
      // `hex(randomblob(16))` のような乱数の ID も、両方で同じにはならない。
      if (/[0-9a-f]{24}/i.test(v.value)) return sqlText(v.value.replace(/[0-9a-f]{24,}/gi, "<random>"));
      return /^\d{4}-\d\d-\d\d[ T]\d\d:\d\d:\d\d/.test(v.value) && near(Date.parse(`${v.value.slice(0, 19).replace(" ", "T")}Z`)) ? sqlText("<now>") : v;
    }
    const n = Number(v.value);
    return near(n) || near(n * 1000) || near((n - 2440587.5) * 86_400_000) ? sqlText("<now>") : v;
  };
  return { columns: r.columns, rows: r.rows.map((row) => row.map(cell)) };
}

const q = (name: string): string => `"${name.replaceAll('"', '""')}"`;
const show = (v: SqlValue): string => (v === null ? "NULL" : v.tag === "blob" ? "x''" : JSON.stringify(typeof v.value === "bigint" ? Number(v.value) : v.value));

/** 正解の SQLite。D∞ は外部キーを覚えるだけで効かせないので、文が `PRAGMA foreign_keys = ON` と書いても切ったままにする。 */
class Sqlite extends SqliteOracle {
  constructor() {
    super(":memory:", { enableDoubleQuotedStringLiterals: true, enableForeignKeyConstraints: false });
  }
  override run(sql: string, params: readonly SqlValue[] = []): OracleResult {
    const result = super.run(sql, params);
    if (/foreign_keys/i.test(sql)) this.db.exec("PRAGMA foreign_keys = OFF");
    return result;
  }
}

class App {
  readonly orig = new Sqlite();
  readonly mirror = new Sqlite();
  readonly engine = new SqlEngine(new InMemTxnClient(), { nowMs: () => Date.now() });

  readonly functions = new Set<string>(
    (this.orig.db.prepare("SELECT DISTINCT lower(name) AS n FROM pragma_function_list").all() as { n: string }[]).map((r) => r.n),
  );
  readonly findings: Finding[] = [];
  readonly blockers: Record<string, number> = {};
  /** D∞ に作れなかった物 (VIEW、FTS の一部など) → そのために要る機能。 */
  readonly missing = new Map<string, string>();
  private readonly known = new Map<string, boolean>();

  /** D∞ が知らない関数。1 度だけ `SELECT f()` で確かめる。 */
  async unknownFunctions(sql: string): Promise<string[]> {
    const out: string[] = [];
    for (const f of functionsOf(sql, this.functions)) {
      let has = this.known.get(f);
      if (has === undefined) {
        const r = await attempt(() => this.engine.run(`SELECT ${f}()`));
        has = r.ok || !/no such function/.test(r.err);
        this.known.set(f, has);
      }
      if (!has) out.push(`function ${f}`);
    }
    return out;
  }

  note(f: Finding): void {
    if (this.findings.length < 400) this.findings.push({ ...f, sql: f.sql.slice(0, 1500), detail: f.detail.slice(0, 500) });
  }

  userTables(db = this.mirror): string[] {
    const rows = db.db.prepare("PRAGMA table_list").all() as { schema: string; name: string; type: string }[];
    return rows.filter((r) => r.schema === "main" && r.type === "table" && !/^sqlite_/i.test(r.name)).map((r) => r.name).sort();
  }

  /** mirror の表を、いまの定義と行で D∞ に作り直す。 */
  async resync(table: string): Promise<void> {
    const objs = this.mirror.run("SELECT type, sql FROM sqlite_master WHERE lower(tbl_name) = lower(?) AND sql IS NOT NULL ORDER BY type DESC", [sqlText(table)]).rows;
    await attempt(() => this.engine.run(`DROP TABLE IF EXISTS ${q(table)}`));
    let first = true;
    for (const [type, sql] of objs) {
      if (type?.tag !== "text" || sql?.tag !== "text" || (type.value !== "table" && type.value !== "index")) continue;
      const r = await attempt(() => this.engine.run(sql.value));
      if (!r.ok && first) {
        this.missing.set(asciiFold(table), labelOf(r.err, sql.value));
        return;
      }
      if (first) {
        const data = this.mirror.run(`SELECT * FROM ${q(table)}`);
        for (const row of data.rows) {
          await attempt(() => this.engine.run(`INSERT INTO ${q(table)} (${data.columns.map(q).join(", ")}) VALUES (${row.map(() => "?").join(", ")})`, row));
        }
        this.missing.delete(asciiFold(table));
      }
      first = false;
    }
  }

  private renamedTo(sql: string): string | undefined {
    return /RENAME\s+TO\s+(["`[]?)([^\s"`\]]+)/i.exec(sql)?.[2];
  }

  /** 文が書き換える表の名前。 */
  private target(sql: string): string {
    const toks = lex(sql);
    const i = toks.findIndex((t) => ["TABLE", "INTO", "UPDATE"].includes(t.upper) || (t.upper === "FROM" && toks[0]!.upper === "DELETE"));
    let j = i + 1;
    while (["IF", "NOT", "EXISTS", "OR", "REPLACE", "IGNORE"].includes(toks[j]?.upper ?? "")) j++;
    return bare(toks[j]);
  }

  /** 移行の 1 文。元のまま両方で通れば true。 */
  async migrate(sql: string): Promise<"accepted" | "sqlite-refused" | "refused"> {
    const o = await attempt(() => this.orig.run(sql));
    const block = (label: string): void => {
      this.blockers[label] = (this.blockers[label] ?? 0) + 1;
    };
    if (!o.ok) {
      // SQLite が断る文は、アプリの履歴でも通らない (移行の順、二重の定義など)。D∞ が受けたら違いとして残す。
      const m = await attempt(() => this.mirror.run(sql));
      const d = await attempt(() => this.engine.run(sql));
      if (d.ok !== m.ok) {
        if (d.ok) this.note({ where: "migration", kind: "D∞ accepts, SQLite refuses", sql, detail: m.ok ? "" : m.err });
        await this.resync(this.renamedTo(sql) ?? this.target(sql));
      }
      return "sqlite-refused";
    }
    let text = sql;
    let refused = false;
    for (let round = 0; round < 8; round++) {
      const cur = text;
      const d = await attempt(() => this.engine.run(cur));
      if (d.ok) {
        const m = await attempt(() => this.mirror.run(cur));
        if (!m.ok) this.note({ where: "migration", kind: "D∞ accepts, mirror refuses", sql: cur, detail: m.err });
        return refused ? "refused" : "accepted";
      }
      // 前の文から外した句の影響で、同じ形の表を持つ SQLite でも通らないなら、新しい理由ではない。
      if (round === 0 && !/^unsupported:/.test(d.err)) {
        this.mirror.db.exec("SAVEPOINT probe");
        const m = await attempt(() => this.mirror.run(cur));
        await attempt(() => this.mirror.db.exec("ROLLBACK TO probe"));
        await attempt(() => this.mirror.db.exec("RELEASE probe"));
        if (!m.ok) return "refused";
      }
      refused = true;
      const label = labelOf(d.err, sql);
      const rule = STRIP_OF.find(([re]) => re.test(d.err));
      const next = rule ? strip(cur, rule[1]) : null;
      if (next !== null) {
        block(label);
        text = next;
        continue;
      }
      // 句を外しても通らない。mirror に流し、変わった表を D∞ に写す。
      const features = featuresOf(sql, this.functions);
      const name = this.objectName(cur);
      const viaMissing = /no such (table|column|index)/.test(d.err) ? [...this.missing].find(([n]) => lex(cur).some((t) => asciiFold(bare(t)) === n)) : undefined;
      block(viaMissing ? viaMissing[1] : label);
      for (const f of await this.unknownFunctions(sql)) if (f !== label) block(f);
      if (label.startsWith("error:") && !viaMissing) this.note({ where: "migration", kind: "D∞ error, SQLite accepts", sql, detail: d.err });
      if (features.has("trigger")) return "refused"; // 引き金は mirror にも作らない (作ると、後のデータが D∞ とずれる)
      if (/^CREATE\s+(UNIQUE\s+)?INDEX/i.test(cur)) {
        this.missing.set(asciiFold(name), label); // 索引も mirror に作らない (UNIQUE や式の誤りで、後のデータがずれる)
        return "refused";
      }
      const virtual = [...features].some((f) => f.startsWith("virtual table"));
      if (/^CREATE/i.test(cur) && (virtual || features.has("view") || features.has("TEMP table"))) this.missing.set(asciiFold(name), label);
      const m = await attempt(() => this.mirror.run(cur));
      if (!m.ok) this.note({ where: "migration", kind: "runner: mirror refuses", sql: cur, detail: m.err });
      if (/^(ALTER|INSERT|REPLACE|UPDATE|DELETE|WITH|CREATE\s+TABLE)/i.test(cur)) {
        await this.resync(this.renamedTo(cur) ?? this.target(cur));
      } else if (/^DROP\s+TABLE/i.test(cur)) {
        await attempt(() => this.engine.run(`DROP TABLE IF EXISTS ${q(this.target(cur))}`));
      }
      return "refused";
    }
    return "refused";
  }

  private objectName(sql: string): string {
    const toks = lex(sql);
    let j = toks.findIndex((t) => ["TABLE", "VIEW", "INDEX", "TRIGGER"].includes(t.upper)) + 1;
    while (["IF", "NOT", "EXISTS"].includes(toks[j]?.upper ?? "")) j++;
    return bare(toks[j]);
  }

  /** 移行の後の、表の定義と行の一致。 */
  async compareSchema(where: "schema" | "data"): Promise<void> {
    for (const t of this.userTables()) {
      if (this.missing.has(asciiFold(t))) continue;
      for (const sql of where === "schema" ? [`PRAGMA table_info(${q(t)})`] : [`SELECT * FROM ${q(t)}`]) {
        const m = await attempt(() => this.mirror.run(sql));
        const d = await attempt(() => this.engine.run(sql));
        if (!m.ok) continue;
        if (!d.ok) this.note({ where, kind: "error", sql, detail: d.err });
        else {
          const c = compareStrictResults(clockless(m.res), clockless(d.res), { sortMode: "rowsort", checkColumnNames: true });
          if (!c.ok) this.note({ where, kind: "mismatch", sql, detail: c.diff ?? "" });
        }
      }
    }
  }
}

/** 列の名前 → 問い合わせや CHECK に出てくる値。作るデータと引数を、文が探す値に当てるために使う。 */
function literalPool(texts: readonly string[]): Map<string, SqlValue[]> {
  const pool = new Map<string, SqlValue[]>();
  const lit = (kind: string, text: string): SqlValue | undefined =>
    kind === "string" ? sqlText(text.slice(1, -1).replaceAll("''", "'")) : kind === "number" && /^\d{1,9}$/.test(text) ? sqlInt(BigInt(text)) : undefined;
  const add = (col: string, v: SqlValue | undefined): void => {
    if (v === undefined) return;
    const k = asciiFold(col);
    const list = pool.get(k) ?? [];
    if (list.length < 12 && !list.some((x) => show(x) === show(v))) list.push(v);
    pool.set(k, list);
  };
  for (const s of texts) {
    const toks = lex(s);
    toks.forEach((t, i) => {
      if (t.kind !== "word" && t.kind !== "quoted") return;
      const op = toks[i + 1];
      if (op && ["=", "==", "!=", "<>"].includes(op.text) && toks[i + 2]) add(bare(t), lit(toks[i + 2]!.kind, toks[i + 2]!.text));
      const j = op?.upper === "NOT" ? i + 2 : i + 1;
      if (toks[j]?.upper === "IN" && toks[j + 1]?.text === "(") {
        for (let k = j + 2; k < toks.length && toks[k]!.text !== ")"; k++) add(bare(t), lit(toks[k]!.kind, toks[k]!.text));
      }
    });
  }
  return pool;
}

interface Col {
  readonly name: string;
  readonly type: string;
  readonly notnull: boolean;
  readonly pk: number;
}

const BASE_MS = Date.UTC(2026, 0, 1);

class Generator {
  /** 列の名前 (小文字) → 表に入れた値。引数に使う。 */
  readonly values = new Map<string, SqlValue[]>();
  constructor(
    readonly rng: SeededRng,
    readonly pool: Map<string, SqlValue[]>,
  ) {}

  int(n: number): number {
    return Math.floor(this.rng.nextFloat() * n);
  }

  value(c: Col, row: number): SqlValue {
    const name = asciiFold(c.name);
    const type = c.type.toUpperCase();
    if (!c.notnull && c.pk === 0 && this.rng.nextFloat() < 0.2) return null;
    const lits = this.pool.get(name);
    if (lits && c.pk === 0 && this.rng.nextFloat() < 0.7) return lits[this.int(lits.length)]!;
    const time = /(_at|date|time|expires|timestamp|created|updated)/.test(name);
    if (/INT|BOOL/.test(type)) {
      if (/^(is_|has_)|enabled|active|BOOL/.test(name) || /BOOL/.test(type)) return sqlInt(BigInt(this.int(2)));
      if (time) return sqlInt(BigInt((BASE_MS + this.int(400) * 86_400_000) / (row % 5 === 0 ? 1000 : 1)));
      return sqlInt(BigInt(c.pk > 0 ? row + 1 : this.int(8)));
    }
    if (/REAL|FLOA|DOUB|DECIMAL|NUMERIC/.test(type)) return sqlReal(this.int(400) / 8);
    if (/BLOB/.test(type)) return sqlBlob(new Uint8Array([row, this.int(256)]));
    if (time) return sqlText(new Date(BASE_MS + this.int(400) * 86_400_000).toISOString().replace("T", " ").slice(0, 19));
    if (/json|metadata|settings|config|tags|payload/.test(name)) return sqlText(JSON.stringify({ a: this.int(5), tags: ["x", "y"].slice(this.int(3)), name: `n${this.int(4)}` }));
    if (/email/.test(name)) return sqlText(`User${row}@example.com`);
    if (c.pk > 0 || name === "id") return sqlText(`id-${row}`);
    if (/_?id$/.test(name)) return sqlText(`id-${this.int(8)}`);
    return sqlText(["alpha", "Beta", "gamma delta", "ünï", "100%_x", "zeta", ""][this.int(7)]! + (this.rng.nextFloat() < 0.5 ? String(row) : ""));
  }

  remember(col: string, v: SqlValue): void {
    const k = asciiFold(col);
    const l = this.values.get(k) ?? [];
    if (l.length < 40) l.push(v);
    this.values.set(k, l);
  }

  /** 列の名前から引数の値を選ぶ。半分以上は、表に入っている値にする。 */
  arg(col: string | undefined): SqlValue {
    if (col !== undefined) {
      if (/^(limit)$/i.test(col)) return sqlInt(BigInt(1 + this.int(10)));
      if (/^(offset)$/i.test(col)) return sqlInt(BigInt(this.int(3)));
      const have = this.values.get(asciiFold(col)) ?? this.pool.get(asciiFold(col));
      if (have && have.length > 0 && this.rng.nextFloat() < 0.9) return have[this.int(have.length)]!;
    }
    const generic: SqlValue[] = [sqlInt(1n), sqlInt(0n), sqlText("id-1"), sqlText("alpha"), sqlText("%a%"), sqlInt(BigInt(BASE_MS)), null];
    return generic[this.int(generic.length)]!;
  }
}

/** 引数ごとに、比べる・入れる列の名前を文面から推す。 */
export function paramColumns(sql: string, columnsOf: (table: string) => readonly string[]): (string | undefined)[] {
  const toks = lex(sql);
  const out: (string | undefined)[] = [];
  let next = 0;
  // INSERT … (列, …) VALUES (…), (…)
  let insertCols: string[] = [];
  let valuesAt = toks.findIndex((t) => t.upper === "VALUES");
  const into = toks.findIndex((t) => t.upper === "INTO");
  if (into >= 0 && valuesAt > into) {
    insertCols = toks[into + 2]?.text === "(" ? toks.slice(into + 3, valuesAt).filter((t) => t.kind === "word" || t.kind === "quoted").map(bare) : [...columnsOf(bare(toks[into + 1]))];
  } else valuesAt = Number.POSITIVE_INFINITY;
  let depth = 0;
  let pos = 0;
  let inValues = false;
  toks.forEach((t, i) => {
    if (i === valuesAt) inValues = true;
    else if (inValues && depth === 0 && t.kind === "word") inValues = false;
    if (t.text === "(") {
      if (inValues && depth === 0) pos = 0;
      depth++;
    } else if (t.text === ")") depth--;
    else if (t.text === "," && inValues && depth === 1) pos++;
    if (t.kind !== "param") return;
    const n = t.text === "?" ? next + 1 : Number(t.text.slice(1));
    next = Math.max(next, n);
    let col: string | undefined;
    if (inValues) col = insertCols[pos];
    else {
      for (let j = i - 1; j >= Math.max(0, i - 14); j--) {
        const p = toks[j]!;
        if (p.upper === "LIMIT" || p.upper === "OFFSET") {
          col = p.upper;
          break;
        }
        if (["AND", "OR", "WHERE", "SET", "SELECT", "WHEN", "THEN"].includes(p.upper)) break;
        if ((p.kind === "word" && !["IN", "NOT", "LIKE", "BETWEEN", "IS", "LOWER", "UPPER", "COALESCE", "ESCAPE", "GLOB", "COLLATE", "NOCASE"].includes(p.upper)) || p.kind === "quoted") {
          col = bare(p);
          break;
        }
      }
    }
    out[n - 1] ??= col;
  });
  for (let i = 0; i < out.length; i++) out[i] ??= undefined;
  return out;
}

export async function runApp(dir: string, opts: { seed: number; rows: number; rounds: number; skip: readonly string[]; progress: (sql: string) => void }): Promise<AppReport> {
  const app = new App();
  const skip = new Set<string>(opts.skip);
  const files = readdirSync(join(dir, "migrations")).filter((f) => f.endsWith(".sql")).sort();
  const schemaFeatures: Record<string, number> = {};
  const queryFeatures: Record<string, number> = {};
  const texts: string[] = [];
  let statements = 0;
  let accepted = 0;
  let sqliteRefused = 0;
  for (const f of files) {
    for (const sql of splitStatements(readFileSync(join(dir, "migrations", f), "utf8"))) {
      statements++;
      texts.push(sql);
      for (const k of featuresOf(sql, app.functions)) schemaFeatures[k] = (schemaFeatures[k] ?? 0) + 1;
      const r = await app.migrate(sql);
      if (r === "accepted") accepted++;
      else if (r === "sqlite-refused") sqliteRefused++;
    }
  }
  // 閉じ忘れの取引があれば、両方とも閉じる。
  await attempt(() => app.engine.run("COMMIT"));
  for (const db of [app.orig, app.mirror]) await attempt(() => db.run("COMMIT"));
  await app.compareSchema("schema");
  await app.compareSchema("data");

  const queries = existsSync(join(dir, "queries.sql")) ? splitStatements(readFileSync(join(dir, "queries.sql"), "utf8")) : [];
  const gen = new Generator(new SeededRng(opts.seed), literalPool([...texts.filter((s) => /^CREATE\s+TABLE/i.test(s)), ...queries]));
  const { mirror, engine } = app;
  const tables = app.userTables();
  const columns = new Map<string, Col[]>();
  for (const t of tables) {
    columns.set(asciiFold(t), (mirror.db.prepare(`PRAGMA table_info(${q(t)})`).all() as { name: string; type: string; notnull: bigint; pk: bigint }[]).map((c) => ({ name: c.name, type: c.type, notnull: c.notnull !== 0n, pk: Number(c.pk) })));
  }
  let generatedRows = 0;
  const failing: [string, SqlValue[]][] = [];
  for (const t of tables) {
    if (app.missing.has(asciiFold(t))) continue;
    const cols = columns.get(asciiFold(t))!;
    if (cols.length === 0) continue;
    for (let r = 0; r < opts.rows; r++) {
      const vals = cols.map((c) => gen.value(c, r));
      const sql = `INSERT INTO ${q(t)} (${cols.map((c) => q(c.name)).join(", ")}) VALUES (${cols.map(() => "?").join(", ")})`;
      const m = await attempt(() => mirror.run(sql, vals));
      if (!m.ok) {
        failing.push([sql, vals]);
        continue;
      }
      const d = await attempt(() => engine.run(sql, vals));
      generatedRows++;
      cols.forEach((c, i) => gen.remember(c.name, vals[i]!));
      if (!d.ok) app.note({ where: "generated insert", kind: "D∞ error, SQLite accepts", sql, params: vals.map(show).join(", "), detail: d.err });
    }
  }
  // 失敗する INSERT は、行を入れ終えてから比べる。D∞ では失敗した文も rowid を 1 つ使うので (文書にある違い)、先に流すと後の行の rowid がずれる。
  for (const [sql, vals] of failing) {
    const m = await attempt(() => mirror.run(sql, vals));
    const d = await attempt(() => engine.run(sql, vals));
    if (m.ok !== d.ok || (!m.ok && !d.ok && m.err !== d.err)) {
      app.note({ where: "generated insert", kind: m.ok ? "D∞ error, SQLite accepts" : d.ok ? "D∞ accepts, SQLite refuses" : "different error", sql, params: vals.map(show).join(", "), detail: `${m.ok ? "ok" : m.err} | ${d.ok ? "ok" : d.err}` });
    }
  }

  const counts = { total: 0, equal: 0, orderOnly: 0, bothError: 0, refused: {} as Record<string, number>, different: 0 };
  for (const sql of queries) {
    for (const k of featuresOf(sql, app.functions)) queryFeatures[k] = (queryFeatures[k] ?? 0) + 1;
    counts.total++;
    if (skip.has(sql)) {
      app.note({ where: "query", kind: "does not finish", sql, detail: "" });
      counts.different++;
      continue;
    }
    opts.progress(sql);
    const outcome = await compareQuery(app, gen, columns, sql, opts.rounds);
    if (outcome.kind === "refused") {
      for (const l of outcome.labels) counts.refused[l] = (counts.refused[l] ?? 0) + 1;
    } else counts[outcome.kind]++;
  }
  return {
    app: basename(dir), files: files.length, statements, accepted, sqliteRefused, blockers: app.blockers, schemaFeatures, queryFeatures,
    tables: tables.length, generatedRows, queries: counts, findings: app.findings,
  };
}

type QueryOutcome = { kind: "equal" | "orderOnly" | "bothError" | "different" } | { kind: "refused"; labels: string[] };

/** 問い合わせを、引数を変えて何度か両方で実行する。書き込む文は取引の中で実行し、表の中身を比べてから戻す。 */
async function compareQuery(app: App, gen: Generator, columns: Map<string, Col[]>, sql: string, rounds: number): Promise<QueryOutcome> {
  const { engine, mirror } = app;
  const params = paramColumns(sql, (t) => columns.get(asciiFold(t))?.map((c) => c.name) ?? []);
  const reads = /^(SELECT|VALUES|PRAGMA)\b/i.test(sql) || (/^WITH\b/i.test(sql) && !lex(sql).some((t) => ["INSERT", "UPDATE", "DELETE", "REPLACE"].includes(t.upper)));
  const target = reads ? "" : (/(?:INTO|UPDATE(?:\s+OR\s+\w+)?|DELETE\s+FROM)\s+["`[]?([\w$]+)/i.exec(sql)?.[1] ?? "");
  const ipk = columns.get(asciiFold(target))?.filter((c) => c.pk > 0);
  const idColumn = ipk?.length === 1 && /^INTEGER$/i.test(ipk[0]!.type) ? ipk[0]!.name : undefined;
  let before = 0n;
  if (idColumn) {
    const v = mirror.queryScalar(`SELECT max(${q(idColumn)}) FROM ${q(target)}`);
    if (v !== null && v.tag === "int") before = v.value;
  }
  const settle = (r: OracleResult): OracleResult => clockless(hideNewIds(r, idColumn, before));
  let best: QueryOutcome["kind"] = "bothError";
  for (let round = 0; round < (params.length === 0 ? 1 : rounds); round++) {
    const args = params.map((c) => gen.arg(c));
    const shown = args.map(show).join(", ");
    if (!reads) {
      await engine.run("BEGIN");
      mirror.db.exec("BEGIN");
    }
    try {
      const m = await attempt(() => mirror.run(sql, args));
      const mChanges = m.ok && !reads ? Number((mirror.db.prepare("SELECT changes() AS n").get() as { n: bigint }).n) : 0;
      const d = await attempt(() => engine.run(sql, args));
      if (!d.ok) {
        const refusal = /^unsupported:|no such function|no such table: pragma_|sqlite_(master|schema|sequence)/i.test(d.err);
        const via = /no such (table|column)/.test(d.err) ? [...app.missing].find(([n]) => lex(sql).some((t) => asciiFold(bare(t)) === n)) : undefined;
        if (refusal || via) return { kind: "refused", labels: [...new Set([via ? via[1] : labelOf(d.err, sql), ...(await app.unknownFunctions(sql))])] };
        if (!m.ok) continue;
        app.note({ where: "query", kind: "D∞ error, SQLite accepts", sql, params: shown, detail: d.err });
        return { kind: "different" };
      }
      const absent = !m.ok ? app.missing.get(asciiFold(/no such index: (\S+)/.exec(m.err)?.[1] ?? "")) : undefined;
      if (absent) return { kind: "refused", labels: [absent] }; // INDEXED BY が、D∞ に作れなかった索引を指す
      if (!m.ok) {
        app.note({ where: "query", kind: "D∞ accepts, SQLite refuses", sql, params: shown, detail: m.err });
        return { kind: "different" };
      }
      if (best === "bothError") best = "equal";
      const [want, got] = [settle(m.res), settle(d.res)];
      if (!compareStrictResults(want, got).ok) {
        const c = compareStrictResults(want, got, { sortMode: "rowsort" });
        // 順の決まらない文か: 走査の向きを変えた SQLite が別の答えを出せば、SQLite も約束していない順である。
        const bare = withoutLimit(sql);
        let unordered = false;
        if (reads) {
          const a = mirror.runPlain(sql, args);
          mirror.db.exec("PRAGMA reverse_unordered_selects = ON");
          const b = mirror.runPlain(sql, args);
          mirror.db.exec("PRAGMA reverse_unordered_selects = OFF");
          unordered = !compareStrictResults(settle(a), settle(b)).ok;
        }
        if (c.ok) {
          best = "orderOnly";
          app.note({ where: "query", kind: unordered ? "order (not defined by the statement)" : "order", sql, params: shown, detail: c.diff ?? compareStrictResults(want, got).diff ?? "" });
        } else {
          if (reads && bare !== null) {
            const [a, b] = [await attempt(() => mirror.run(bare, args)), await attempt(() => engine.run(bare, args))];
            if (a.ok && b.ok && compareStrictResults(settle(a.res), settle(b.res), { sortMode: "rowsort" }).ok) {
              best = "orderOnly";
              app.note({ where: "query", kind: "LIMIT picks another row (order not defined)", sql, params: shown, detail: c.diff ?? "" });
              continue;
            }
          }
          app.note({ where: "query", kind: unordered ? "mismatch (order not defined)" : "mismatch", sql, params: shown, detail: c.diff ?? "" });
          return { kind: "different" };
        }
      }
      if (m.res.columns.join() !== d.res.columns.join()) {
        app.note({ where: "query", kind: "column names", sql, params: shown, detail: `${m.res.columns.join()} | ${d.res.columns.join()}` });
      }
      if (!reads) {
        // RETURNING のある文は node:sqlite の changes() が読めないことがあるので、表の中身だけを比べる。
        if (!/RETURNING/i.test(sql) && d.res.changes !== undefined && d.res.changes !== mChanges) {
          app.note({ where: "query", kind: "changes()", sql, params: shown, detail: `SQLite ${mChanges} | D∞ ${d.res.changes}` });
          return { kind: "different" };
        }
        if (target) {
          const a = await attempt(() => mirror.run(`SELECT * FROM ${q(target)}`));
          const b = await attempt(() => engine.run(`SELECT * FROM ${q(target)}`));
          if (a.ok && b.ok) {
            const c = compareStrictResults(settle(a.res), settle(b.res), { sortMode: "rowsort" });
            if (!c.ok) {
              app.note({ where: "query", kind: "table after write", sql, params: shown, detail: c.diff ?? "" });
              return { kind: "different" };
            }
          }
        }
      }
    } finally {
      if (/^PRAGMA/i.test(sql)) mirror.db.exec("PRAGMA query_only = OFF"); // 後の書き込みを止めてしまう設定だけを戻す
      if (!reads) {
        await attempt(() => engine.rollback());
        await attempt(() => mirror.db.exec("ROLLBACK"));
      }
    }
  }
  return { kind: best };
}

/**
 * 子プロセスの入口: node run.mjs <アプリのディレクトリ> <出力の JSON> <seed> <行数> <引数の組の数>
 * 実行中の問い合わせを <出力>.current に書く。終わらない問い合わせがあれば、親が止めて <出力>.skip に足し、流し直す。
 */
const [dir, out, seed, rows, rounds] = process.argv.slice(2);
if (dir && out) {
  const skip = existsSync(`${out}.skip`) ? (JSON.parse(readFileSync(`${out}.skip`, "utf8")) as string[]) : [];
  const report = await runApp(dir, {
    seed: Number(seed ?? 1), rows: Number(rows ?? 12), rounds: Number(rounds ?? 3), skip,
    progress: (sql) => writeFileSync(`${out}.current`, sql),
  });
  writeFileSync(out, JSON.stringify(report));
}
