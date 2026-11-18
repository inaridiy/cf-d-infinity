// DDL の名前の解決の検査 (docs/design-unique-keys.md の「段 1 の続き」、未解決の問題 44 と 68)。
//
// 表、index、view の名前を、大文字と小文字、引用の仕方、`main.` の付け方を変えて書いた DDL の列を seed から作り、同じ列を D∞ (Db を
// シミュレータのクラスタにつないだもの) と本物の SQLite (node:sqlite) に流して、1 文ずつ比べる。比べるのは次の 3 つである。
// - 文の結果。成功か失敗か、失敗なら誤りの種類 (classOf)。読みの文は答えの行も比べる。
// - 表定義。SQLite が受け付けた DDL の後で、D∞ が記録した表定義 (Meta のカタログの表、index、view と、表の列) を、SQLite の
//   sqlite_master と PRAGMA table_xinfo と比べる。Worker の SQLite が再生した履歴 (D∞ に sqlite_master を問う) も比べる。
// - 行。表と view を全部読んで比べる (シャードに残った表定義が、カタログと食い違っていないか)。最後に、静止した状態の不変条件
//   (test/invariants.ts の quiescentProblems) を確かめる。
//
// 名前は 1 つの小さな集まり (NAMES) から取り、表、index、view のどれにも使う。大文字と小文字だけが違う名前が、同じ名前空間と
// 別の名前空間でぶつかる。SQLite は名前の大文字と小文字を ASCII だけ畳んで比べるので、`té` と `TÉ` は同じ名前ではない (`té` と
// `Té` は同じ名前である)。`main.` のほかに、`temp.` と、ない schema の名前も付ける。シャードの数は seed ごとに 1 から 4 である。
//
// D∞ が `unsupported:` で断った文は、SQLite に流さない (test/diff.ts と同じ)。断ってよい形は REFUSALS に挙げ、数える。挙げていない
// `unsupported:` は違いとして報告する (名前の綴りで断るのは、形の拒否ではない)。
import { DatabaseSync } from "node:sqlite";
import { Db } from "../src/client/db";
import { isInternalName } from "../src/sql/ddl";
import type { Value } from "../src/types";
import { quiescentProblems } from "./invariants";
import { asNumbers, prng, SimCluster } from "./sim";

/** D∞ が、文の形で断る DDL。 */
export const REFUSALS: { id: string; message: RegExp }[] = [
  { id: "RENAME COLUMN", message: /^unsupported: ALTER TABLE \.\.\. RENAME COLUMN$/ },
  { id: "DROP COLUMN", message: /^unsupported: ALTER TABLE \.\.\. DROP COLUMN$/ },
  { id: "TEMP", message: /^unsupported: TEMP / },
];

/** 誤りの種類。名前の綴りと引用は比べない (SQLite の文言は、書いた綴りか、定義の綴りか、引用符付きの綴りを、文によって使い分ける)。 */
const CLASSES: [string, RegExp][] = [
  ["syntax", /syntax error|incomplete input|unrecognized token/],
  ["no such table", /^no such table/],
  ["no such index", /^no such index/],
  ["no such view", /^no such view/],
  ["no such column", /no such column/],
  ["already exists", /already exists$/],
  ["name taken", /^there is already (a|an|another) /],
  ["unknown database", /^unknown database/],
  ["wrong kind", /^use DROP (TABLE|VIEW) to delete/],
  ["view", /^views may not be indexed|^view .* may not be altered|^Cannot add a column to a view|^cannot modify .* because it is a view/],
  ["duplicate column", /^duplicate column name/],
  ["unique", /UNIQUE constraint failed/],
];
export const classOf = (message: string): string => CLASSES.find(([, re]) => re.test(message))?.[0] ?? message;

/** 名前の集まり。表、index、view のどれにも使う。`té` は、ASCII でない文字の大文字と小文字を持つ。 */
const NAMES = ["t", "u", "ix", "v", "té"];

type Rnd = () => number;
const pick = <T,>(r: Rnd, xs: readonly T[]): T => xs[Math.floor(r() * xs.length)]!;

/** 名前の大文字と小文字を変える。ASCII でない文字も変える (SQLite では別の名前になる)。 */
function spell(r: Rnd, base: string): string {
  const k = Math.floor(r() * 5);
  if (k === 0) return base;
  if (k === 1) return base.toUpperCase();
  if (k === 2) return base[0]!.toUpperCase() + base.slice(1);
  if (k === 3) return [...base].map((ch, i) => (i % 2 ? ch.toUpperCase() : ch)).join("");
  return [...base].map((ch, i) => (i % 2 ? ch : ch.toUpperCase())).join("");
}
/** 名前を引用する。引用は大文字と小文字を変えない。 */
const quote = (r: Rnd, s: string): string => pick(r, [s, `"${s}"`, `[${s}]`, `\`${s}\``]);
const nameOf = (r: Rnd, base = pick(r, NAMES)): string => quote(r, spell(r, base));
/** schema の名前。多くは付けない。付けるときは、ほとんどが main である。 */
function prefix(r: Rnd): string {
  const x = r();
  if (x < 0.72) return "";
  if (x < 0.92) return `${quote(r, spell(r, "main"))}.`;
  if (x < 0.96) return `${quote(r, spell(r, "temp"))}.`;
  return `${quote(r, pick(r, ["aux", "other"]))}.`;
}
const ifNot = (r: Rnd) => (r() < 0.3 ? "IF NOT EXISTS " : "");
const ifExists = (r: Rnd) => (r() < 0.3 ? "IF EXISTS " : "");

/** seed から、DDL と行の書き込みと読みの列を作る。取引の区切り (BEGIN と COMMIT) も 1 文として入る。 */
export function generate(seed: number): { shards: number; statements: string[] } {
  const r = prng(seed * 7919 + 17);
  const shards = 1 + Math.floor(r() * 4);
  const out: string[] = [];
  let column = 0;
  // 最初の表を作る。名前の集まりのどれかの表がないと、ほとんどの文が「表がない」で終わる。
  out.push(`CREATE TABLE ${nameOf(r, pick(r, ["t", "u"]))} (id INTEGER PRIMARY KEY, a INTEGER, b TEXT${r() < 0.3 ? " UNIQUE" : ""})`);
  const steps = 14 + Math.floor(r() * 12);
  for (let i = 0; i < steps; i++) {
    const x = r();
    if (x < 0.15) {
      out.push(`CREATE TABLE ${ifNot(r)}${prefix(r)}${nameOf(r)} (id INTEGER PRIMARY KEY, a INTEGER, b TEXT${r() < 0.3 ? " UNIQUE" : ""})`);
    } else if (x < 0.28) {
      const unique = r() < 0.4;
      // UNIQUE の b は shard key (id) を含まないので、シャードをまたぐ index になる。(id, a) はシャードの中の UNIQUE である。
      const cols = unique ? pick(r, ["b", "B", '"b"', "id, a"]) : pick(r, ["a", "A", "b", '"a"', "a, b"]);
      // CREATE INDEX の ON の表には schema を付けられない (SQLite の構文の誤り)。まれに付けて、同じ誤りになるかを見る。
      const on = r() < 0.04 ? `main.${nameOf(r)}` : nameOf(r);
      out.push(`CREATE ${unique ? "UNIQUE " : ""}INDEX ${ifNot(r)}${prefix(r)}${nameOf(r)} ON ${on} (${cols})`);
    } else if (x < 0.37) {
      out.push(`DROP TABLE ${ifExists(r)}${prefix(r)}${nameOf(r)}`);
    } else if (x < 0.46) {
      out.push(`DROP INDEX ${ifExists(r)}${prefix(r)}${nameOf(r)}`);
    } else if (x < 0.53) {
      out.push(`ALTER TABLE ${prefix(r)}${nameOf(r)} RENAME TO ${nameOf(r)}`);
    } else if (x < 0.6) {
      // 列の名前は、まれに、もうある列と大文字と小文字だけが違う名前にする (SQLite は duplicate column name で断る)。
      const col = r() < 0.15 ? pick(r, ["A", "B", "Id"]) : `c${column++}`;
      out.push(`ALTER TABLE ${prefix(r)}${nameOf(r)} ADD COLUMN ${col} INTEGER DEFAULT 7`);
    } else if (x < 0.62) {
      out.push(r() < 0.5 ? `ALTER TABLE ${prefix(r)}${nameOf(r)} RENAME COLUMN a TO a2` : `ALTER TABLE ${prefix(r)}${nameOf(r)} DROP COLUMN b`);
    } else if (x < 0.68) {
      out.push(`CREATE VIEW ${ifNot(r)}${prefix(r)}${nameOf(r)} AS SELECT id, a FROM ${nameOf(r)}`);
    } else if (x < 0.73) {
      out.push(`DROP VIEW ${ifExists(r)}${prefix(r)}${nameOf(r)}`);
    } else if (x < 0.88) {
      // id は書く。D∞ の採番は SQLite と違う番号を振る (docs/sql-language.md の「暗黙の rowid の採番」。一意で増えるが連続しない)。
      const k = 1 + Math.floor(r() * 9);
      out.push(`INSERT INTO ${nameOf(r)} (id, a, b) VALUES (${1 + Math.floor(r() * 12)}, ${k}, 'b${k % 4}')`);
    } else if (x < 0.94) {
      out.push(`SELECT id, a, b FROM ${nameOf(r)} ORDER BY id`);
    } else {
      // 表を読んだ取引の中で、その表を別の綴りで消す (Worker が DROP の guard を決める所。Db.droppedAfterRead)。
      const base = pick(r, NAMES);
      out.push("BEGIN", `SELECT count(*) FROM ${nameOf(r, base)}`, `DROP TABLE ${prefix(r)}${nameOf(r, base)}`, "COMMIT");
    }
  }
  return { shards, statements: out };
}

/** 引用を外した名前 (生成した形の引用だけを外す)。 */
const unquote = (s: string): string => (/^["[`]/.test(s) ? s.slice(1, -1) : s);
/** SQLite の名前の畳み方 (ASCII の大文字だけを小文字にする)。 */
const asciiLower = (s: string): string => s.replace(/[A-Z]/g, (ch) => ch.toLowerCase());

/**
 * 既知の欠陥に当たる文か (OPEN=1 のときは見ない)。当たる文は、D∞ にも SQLite にも流さず、数える。
 * 行の読み書きの文 (INSERT と SELECT) の表の名前が、ASCII でない文字の大文字と小文字だけが違う別の表を名指す形。プランナは名前を
 * JS の toLowerCase で畳んで表定義を引く (src/sql/plan.ts の findTable) ので、SQLite では別の名前 (`té` と `tÉ`) を同じ表として
 * 読み書きする。test/open/dml-name-unicode-case.test.ts が再現する。
 */
function knownOpen(lite: DatabaseSync, sql: string): string | null {
  if (process.env.OPEN) return null;
  const m = /^(?:INSERT INTO|SELECT .*? FROM) ((?:"[^"]*"|\[[^\]]*\]|`[^`]*`|[^\s(]+))/.exec(sql);
  if (!m) return null;
  const written = unquote(m[1]!);
  const names = (lite.prepare("SELECT name FROM sqlite_master").all() as { name: string }[]).map((x) => x.name);
  const conflated = names.some((n) => n.toLowerCase() === written.toLowerCase() && asciiLower(n) !== asciiLower(written));
  return conflated ? "DML naming another table by non-ASCII case (test/open/dml-name-unicode-case)" : null;
}

// ---- 1 つの seed ----

interface Out {
  ok: boolean;
  columns: string[];
  values: unknown[][];
  message: string;
}

const real = (lite: DatabaseSync, sql: string): Out => {
  try {
    const st = lite.prepare(sql);
    const columns = st.columns().map((c) => c.name);
    if (columns.length === 0) {
      st.run();
      return { ok: true, columns, values: [], message: "" };
    }
    st.setReturnArrays(true);
    return { ok: true, columns, values: st.all() as unknown as unknown[][], message: "" };
  } catch (e) {
    return { ok: false, columns: [], values: [], message: (e as Error).message };
  }
};

const ours = async (db: Db, sql: string, params: Value[] = []): Promise<Out & { crash: boolean }> => {
  try {
    const r = await db.query(sql, params);
    return { ok: true, columns: r.columns, values: asNumbers(r.values), message: "", crash: false };
  } catch (e) {
    return { ok: false, columns: [], values: [], message: (e as Error).message, crash: (e as Error).name !== "SqlError" };
  }
};

const rows = (v: unknown[][]) => JSON.stringify(v, (_k, x) => (typeof x === "bigint" ? Number(x) : x));
const quoted = (n: string) => `"${n.replaceAll('"', '""')}"`;

export interface NamesRun {
  problems: string[];
  /** 断った形の id ごとの数。 */
  refused: Record<string, number>;
  /** 既知の欠陥に当たるので流さなかった文の、欠陥ごとの数 (knownOpen)。 */
  masked: Record<string, number>;
  /** SQLite と D∞ の両方が受け付けた DDL の数と、両方が断った DDL の数。 */
  accepted: number;
  rejected: number;
  shards: number;
}

const isDdl = (sql: string) => /^(CREATE|DROP|ALTER)\b/i.test(sql);

/** SQLite の表定義 (利用者のもの)。`種類 名前 on 表` の集まりと、表ごとの列。 */
function sqliteSchema(lite: DatabaseSync): { objects: string[]; columns: Record<string, string[]> } {
  const list = lite.prepare(`SELECT type, name, tbl_name FROM sqlite_master WHERE type IN ('table', 'index', 'view') AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\'`)
    .all() as { type: string; name: string; tbl_name: string }[];
  const columns: Record<string, string[]> = {};
  for (const o of list) {
    if (o.type !== "table") continue;
    columns[o.name] = (lite.prepare("SELECT name FROM pragma_table_xinfo(?) ORDER BY cid").all(o.name) as { name: string }[]).map((c) => c.name);
  }
  return { objects: list.map((o) => `${o.type} ${o.name} on ${o.tbl_name}`).sort(), columns };
}

/** D∞ が記録した表定義 (Meta のカタログ)。内部の表 (__gidx_*) は除く。 */
async function dinfSchema(c: SimCluster): Promise<{ objects: string[]; columns: Record<string, string[]> }> {
  const cat = await c.catalog();
  const objects: string[] = [];
  const columns: Record<string, string[]> = {};
  for (const [name, def] of Object.entries(cat.tables)) {
    if (isInternalName(name)) continue;
    objects.push(`table ${name} on ${name}`);
    columns[name] = def.columns;
  }
  for (const [name, info] of Object.entries(cat.indexes)) objects.push(`index ${name} on ${info.table}`);
  for (const name of Object.keys(cat.views)) objects.push(`view ${name} on ${name}`);
  return { objects: objects.sort(), columns };
}

/** 表定義と行を比べる。違いの説明を返す。 */
async function compareState(lite: DatabaseSync, c: SimCluster, db: Db, after: string): Promise<string[]> {
  const want = sqliteSchema(lite);
  const got = await dinfSchema(c);
  const problems: string[] = [];
  if (rows([want.objects]) !== rows([got.objects])) {
    problems.push(`after ${after}\n  schema: sqlite ${JSON.stringify(want.objects)}\n          D∞ catalog ${JSON.stringify(got.objects)}`);
    return problems;
  }
  for (const [t, cols] of Object.entries(want.columns)) {
    if (rows([cols]) !== rows([got.columns[t] ?? []])) problems.push(`after ${after}\n  columns of ${t}: sqlite ${JSON.stringify(cols)}, D∞ ${JSON.stringify(got.columns[t])}`);
  }
  // Worker の SQLite が再生した履歴。D∞ は、sqlite_master を読む文を Worker の SQLite で答える。
  const history = await ours(db, `SELECT type, name, tbl_name FROM sqlite_master WHERE type IN ('table', 'index', 'view') AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\'`);
  const replayed = history.values.map((v) => `${v[0]} ${v[1]} on ${v[2]}`).sort();
  if (!history.ok || rows([replayed]) !== rows([want.objects])) {
    problems.push(`after ${after}\n  history: sqlite ${JSON.stringify(want.objects)}\n           D∞ Worker ${history.ok ? JSON.stringify(replayed) : history.message}`);
  }
  // 行。表と view を全部読む。
  for (const o of want.objects) {
    const [type, name] = o.split(" ") as [string, string];
    if (type === "index") continue;
    const sql = type === "table" ? `SELECT * FROM ${quoted(name)} ORDER BY id` : `SELECT * FROM ${quoted(name)} ORDER BY 1`;
    const a = real(lite, sql);
    const b = await ours(db, sql);
    if (a.ok !== b.ok || (a.ok && rows(a.values) !== rows(b.values)) || (!a.ok && classOf(a.message) !== classOf(b.message))) {
      problems.push(`after ${after}\n  ${sql}\n  sqlite: ${a.ok ? rows(a.values).slice(0, 200) : `ERROR ${a.message}`}\n  D∞:     ${b.ok ? rows(b.values).slice(0, 200) : `ERROR ${b.message}`}`);
    }
  }
  return problems;
}

/** seed の列を D∞ と SQLite に流して比べる。最初の違いで止める (後の文は、違った状態の上で比べることになる)。 */
export async function runNames(seed: number): Promise<NamesRun> {
  const { shards, statements } = generate(seed);
  const out: NamesRun = { problems: [], refused: {}, masked: {}, accepted: 0, rejected: 0, shards };
  const lite = new DatabaseSync(":memory:");
  const c = new SimCluster({ shards, seed });
  const db = new Db(c, { idBlock: 1000 });
  const trail: string[] = [];
  const fail = (p: string) => out.problems.push(`${p}\n  trail: ${trail.slice(-8).join(" | ")}`);
  for (const sql of statements) {
    const open = knownOpen(lite, sql);
    if (open) {
      out.masked[open] = (out.masked[open] ?? 0) + 1;
      trail.push(`${sql} [masked]`);
      continue;
    }
    const b = await ours(db, sql);
    await c.settle();
    if (!b.ok && /^unsupported:/.test(b.message)) {
      const hit = REFUSALS.find((x) => x.message.test(b.message));
      if (!hit) {
        fail(`${sql}\n  D∞ refused it with an unlisted refusal: ${b.message}`);
        return out;
      }
      out.refused[hit.id] = (out.refused[hit.id] ?? 0) + 1;
      trail.push(`${sql} [refused]`);
      continue;
    }
    const a = real(lite, sql);
    trail.push(`${sql}${a.ok ? "" : " [E]"}`);
    // 誤りの種類は DDL だけで比べる。行の読み書きの文は、成功か失敗かを比べる (誤りの文言はプランナが作り、この検査の対象ではない)。
    if (b.crash || a.ok !== b.ok || (!a.ok && isDdl(sql) && classOf(a.message) !== classOf(b.message))) {
      fail(`${sql}\n  sqlite: ${a.ok ? "ok" : `ERROR ${a.message}`}\n  D∞:     ${b.ok ? "ok" : `${b.crash ? "CRASH " : "ERROR "}${b.message}`}`);
      return out;
    }
    if (a.ok && a.columns.length > 0 && rows(a.values) !== rows(b.values)) {
      fail(`${sql}\n  sqlite: ${rows(a.values).slice(0, 200)}\n  D∞:     ${rows(b.values).slice(0, 200)}`);
      return out;
    }
    if (!isDdl(sql)) continue;
    if (a.ok) out.accepted++;
    else out.rejected++;
    if (!a.ok) continue;
    const p = await compareState(lite, c, db, sql);
    if (p.length) {
      for (const x of p) fail(x);
      return out;
    }
  }
  // 取引が開いたまま終わった列はない (BEGIN の後には必ず COMMIT がある) が、COMMIT が失敗したときのために閉じておく。
  if (db.inTransaction) await ours(db, "ROLLBACK");
  const q = await quiescentProblems(c);
  for (const x of q) fail(`at the end: ${x}`);
  return out;
}
