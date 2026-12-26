// 論理ダンプの往復の試験が使う、表と行の生成器。
//
// ダンプが落としやすいものを、種から決まる順で混ぜる: 引用の要る名前、型の違う表 (INTEGER PRIMARY KEY・AUTOINCREMENT・隠し rowid・
// 宣言した主キー・WITHOUT ROWID・STRICT)、生成列、既定値、COLLATE、CHECK、どの記憶クラスの値も入る列、SQLite が読み違えやすい値
// (64 ビットの端の整数、指数の端の REAL、無限大、引用符・改行・NUL を含む文字列、数に見える文字列)、64 KiB を超える値、
// 行を足した後の ADD COLUMN・DROP COLUMN、明示した rowid、消した行、索引 (部分・式・UNIQUE)、VIEW、トリガ、FTS5。
// 値は束縛の引数で渡す。文面に書くと、試される側の書き方 (src/dump/sql-text.ts) で値を作ることになる。

import type { SqlValue } from "../../src/value";
import type { SeededRng } from "./virtual-runtime";

export interface Step {
  readonly sql: string;
  readonly params?: readonly SqlValue[];
  /** 行を足す文なら、その表。 */
  readonly into?: string;
}
export interface WorldOptions {
  /** NUL を含む文字列を入れる (`sqlite3 .dump` は NUL の後ろを落とすので、SQLite から始める往復では入れない)。 */
  readonly nul: boolean;
  /** FTS5 の表を作る (`sqlite3 .dump` の仮想表は読み込めない)。 */
  readonly fts: boolean;
  /** 64 KiB を超える値を入れる。 */
  readonly large: boolean;
  /** 表 1 つの行の数の上限。 */
  readonly rows: number;
  /**
   * REAL を、`sqlite3 .dump` が落とさない数に限る: 絶対値が 1e-60 から 1e+60 の数と、0 と、無限大。`.dump` は REAL を 20 桁で
   * 書くが、その桁は指数の端では正しくなく (SQLite の 10 進への変換が正確でない)、負のゼロは `0.0` と書く。SQLite から始める
   * 往復では、そういう数は最初の文面で既に別の数になっている。
   */
  readonly moderateReals?: boolean;
}
export interface WorldTable {
  readonly name: string;
  /** auto は AUTOINCREMENT、none は WITHOUT ROWID。 */
  readonly rowid: "ipk" | "auto" | "hidden" | "none";
  /** rowid を指せる名前 (rowid という名前の列を持つ表では _rowid_)。 */
  readonly rowidName: string;
  /** 自動で採番される行を 1 つ足す文。 */
  fresh(): Step;
}
export interface World {
  readonly steps: Step[];
  readonly tables: WorldTable[];
  /** 全文検索で引く (表, 語)。 */
  readonly searches: { readonly table: string; readonly term: string }[];
  /** ダンプに入らないと注釈が付くはずの表。 */
  readonly notKept: string[];
}

export const q = (name: string) => `"${name.replaceAll('"', '""')}"`;
const int = (value: bigint | number): SqlValue => ({ tag: "int", value: BigInt(value) });
const real = (value: number): SqlValue => ({ tag: "real", value });
const text = (value: string): SqlValue => ({ tag: "text", value });
const blob = (value: Uint8Array): SqlValue => ({ tag: "blob", value });

const INTS = [0n, 1n, -1n, 127n, -128n, 255n, 32767n, -32769n, 2147483647n, -2147483648n, 4294967296n, 9007199254740992n, 9007199254740993n, -9007199254740993n, 9223372036854775807n, -9223372036854775808n, -9223372036854775807n];
const REALS = [0, -0, 1, -1.5, 0.1, 0.2 + 0.1, 19.99, 0.184128, 123456.789, 1e15, 1e16, 9007199254740993, 2 ** 63, -(2 ** 63), 1e21, 1e22, 1e59, 9.99e59, 1e60, 1.5e-60, 9e-61, 1e100, 1e-100, 1e300, 1.7976931348623157e308, 2.2250738585072014e-308, 5e-324, 4.9406564584124654e-320, Infinity, -Infinity, 3.141592653589793, 2.718281828459045e-200, 6.02214076e23];
const TEXTS = ["", "a", "it's", "''", "'", 'say "hi"', "line1\nline2", "cr\r\nlf\rend", "tab\there", "ユニコード", "😀 emoji 𝄞", "--not a comment", "/* nor this */", "semi;colon", "x'41'", "NULL", "1.0", "123", " 12 ", "1e5", "0x10", "-0", "9223372036854775808", "back\\slash\\n", "%_", "END;", "CREATE TRIGGER x BEGIN SELECT 1; END;", "\\n and\nnewline", "é".repeat(40), "long ".repeat(60)];
const WORDS = ["alpha", "beta", "gamma", "delta", "running", "runs", "quick", "brown", "fox", "jumped", "über", "Straße", "data", "base", "shard", "region", "日本語", "x1", "42"];
const NAMES = ["plain", "Order", "sel ect", 'quo"te', "表", "UPPER", "group", "t-dash", "under_score", "x1y"];
const COLUMN_NAMES = ["a", "b", "c", "Value", "from", "col umn", 'd"q', "列", "n1", "z"];
const TYPES = ["", "INTEGER", "INT", "TEXT", "REAL", "BLOB", "NUMERIC", "VARCHAR(20)", "DOUBLE PRECISION", "BOOLEAN"];
const STRICT_TYPES = ["INT", "INTEGER", "REAL", "TEXT", "BLOB", "ANY"];

interface Column {
  name: string;
  type: string;
  notNull: boolean;
  extra: string;
  /** 生成列。値を入れない。 */
  generated: boolean;
}
interface Table extends WorldTable {
  strict: boolean;
  columns: Column[];
  /** 行を見分ける列 (どの表にもある。値は通し番号)。 */
  mark: string;
  /** 主キーの列 (rowid の別名か、宣言した鍵)。 */
  key: string[];
  /** 今ある行の mark。 */
  live: number[];
  /** 64 KiB を超える値を入れた列。索引を付けない (D∞ の索引のキーは 64 KiB まで)。 */
  wide: Set<string>;
}

export function generateWorld(rng: SeededRng, options: WorldOptions): World {
  const steps: Step[] = [];
  const tables: Table[] = [];
  const searches: World["searches"] = [];
  const notKept: string[] = [];
  let serial = 0;
  const step = (sql: string, params: readonly SqlValue[] = []) => void steps.push(params.length ? { sql, params } : { sql });
  const some = <T>(xs: readonly T[], n: number): T[] => {
    const pool = [...xs];
    const out: T[] = [];
    while (out.length < n && pool.length) out.push(pool.splice(rng.int(0, pool.length), 1)[0]!);
    return out;
  };

  const moderate = (x: number) => !options.moderateReals || Object.is(x, 0) || !Number.isFinite(x) || (Math.abs(x) >= 1e-60 && Math.abs(x) < 1e60);
  const reals = REALS.filter(moderate);
  const randomReal = (): number => {
    for (;;) {
      const b = rng.bytes(8);
      const x = new DataView(b.buffer).getFloat64(0);
      if (Number.isFinite(x) && moderate(x)) return x;
    }
  };
  const randomText = (): string => {
    const pick = rng.int(0, 10);
    if (pick < 6) return rng.pick(TEXTS);
    if (pick < 8) return Array.from({ length: rng.int(1, 6) }, () => rng.pick(WORDS)).join(" ");
    if (pick < 9 && options.nul) return rng.pick(["nul\u0000inside", "\u0000", "a\u0000'b\u0000\n", "end\u0000"]);
    return String.fromCharCode(...Array.from({ length: rng.int(1, 30) }, () => rng.int(32, 127)));
  };
  const large = (): SqlValue => {
    const size = rng.pick([70_000, 70_000, 200_000, 600_000, 1_200_000]);
    if (rng.bool()) return blob(rng.bytes(size));
    const unit = rng.pick(["x", "é", "'q'\n", "日本"]);
    return text(unit.repeat(Math.ceil(size / new TextEncoder().encode(unit).length)));
  };
  let largeLeft = options.large ? rng.int(1, 4) : 0;
  const valueOf = (kind: "int" | "real" | "text" | "blob" | "any"): SqlValue => {
    switch (kind === "any" ? rng.pick(["int", "real", "text", "blob", "null"] as const) : kind) {
      case "int":
        return int(rng.bool(0.6) ? rng.pick(INTS) : rng.bool() ? rng.bigint64() : BigInt(rng.int(-1000, 1000)));
      case "real":
        return real(rng.bool(0.6) ? rng.pick(reals) : rng.bool() ? randomReal() : rng.int(-100000, 100000) / 100);
      case "text":
        return text(randomText());
      case "blob":
        return blob(rng.bool(0.3) ? new Uint8Array(rng.pick([0, 1, 3])) : rng.bytes(rng.int(1, 40)));
      default:
        return null;
    }
  };
  /** 列 c に入れる値。STRICT の表では型に合う値だけ、ほかの表では、たまに型と違う値も入れる (親和性が変えた後の値がダンプに出る)。 */
  const cell = (t: Table, c: Column): SqlValue => {
    if (!c.notNull && rng.bool(0.12)) return null;
    const type = c.type.toUpperCase();
    const natural = /INT/.test(type) ? "int" : /REAL|DOUB/.test(type) ? "real" : /TEXT|CHAR/.test(type) ? "text" : type === "BLOB" ? "blob" : "any";
    const kind = t.strict ? natural : rng.bool(0.25) ? "any" : natural;
    if (largeLeft > 0 && (kind === "text" || kind === "blob" || kind === "any") && !t.key.includes(c.name) && rng.bool(0.08)) {
      const v = large();
      if (kind === "any" || v!.tag === kind) {
        largeLeft--;
        t.wide.add(c.name);
        return v;
      }
    }
    let v = valueOf(kind);
    while (v === null && c.notNull) v = valueOf(kind);
    return v;
  };

  const tableCount = rng.int(3, 7);
  const tableNames = some(NAMES, tableCount);
  for (const base of tableNames) {
    const name = rng.bool(0.3) ? `${base} ${tables.length}` : base;
    const shape = rng.pick(["ipk", "auto", "hidden", "declared", "composite", "without", "without2"] as const);
    const strict = rng.bool(0.25);
    const mark = rng.pick(["mark", "Mark Id", "m"]);
    const names = some(COLUMN_NAMES, rng.int(2, 6)).filter((n) => n !== mark);
    // 隠し rowid の表には、たまに rowid という名前の列を置く (ダンプは別の名前で rowid を指す)。
    if ((shape === "hidden" || shape === "declared") && rng.bool(0.2)) names.push("rowid");
    const columns: Column[] = [];
    const key: string[] = [];
    const defs: string[] = [];
    if (shape === "ipk" || shape === "auto") {
      key.push("id");
      columns.push({ name: "id", type: "INTEGER", notNull: false, extra: ` PRIMARY KEY${shape === "auto" ? " AUTOINCREMENT" : ""}`, generated: false });
    } else if (shape === "declared" || shape === "without") {
      key.push("k");
      columns.push({ name: "k", type: "TEXT", notNull: shape === "without", extra: ` PRIMARY KEY${shape === "without" ? " NOT NULL" : ""}`, generated: false });
    } else if (shape !== "hidden") {
      key.push("k", "k2");
      columns.push({ name: "k", type: "TEXT", notNull: true, extra: " NOT NULL", generated: false }, { name: "k2", type: "INT", notNull: true, extra: " NOT NULL", generated: false });
      defs.push(`PRIMARY KEY(${q("k")}, ${q("k2")}${rng.bool(0.3) ? " DESC" : ""})`);
    }
    columns.push({ name: mark, type: "INT", notNull: true, extra: " NOT NULL", generated: false });
    for (const n of names) {
      const type = rng.pick(strict ? STRICT_TYPES : TYPES);
      const notNull = rng.bool(0.2);
      let extra = notNull ? " NOT NULL" : "";
      if (/TEXT|CHAR/.test(type) && rng.bool(0.3)) extra += ` COLLATE ${rng.pick(["NOCASE", "RTRIM", "BINARY"])}`;
      if (!notNull && rng.bool(0.25)) extra += ` DEFAULT ${rng.pick(/INT/.test(type) ? ["7", "-1"] : /REAL/.test(type) ? ["1.5", "2"] : type === "BLOB" ? ["x'00ff'"] : type === "TEXT" ? ["'dflt'", "'it''s'"] : ["7", "'d'", "1.5", "NULL"])}`;
      if (rng.bool(0.1)) extra += ` CHECK (${q(n)} IS NULL OR ${q(n)} IS NOT NULL)`;
      columns.push({ name: n, type, notNull, extra, generated: false });
    }
    if (rng.bool(0.35)) {
      // D∞ と SQLite で答えの違う式は使わない: length() は、D∞ では NUL の先まで数える (既知の差)。REAL を文字列にする式は、
      // 指数の大きい数で 15 桁目が違う (test/open/real-to-text-extreme-exponent.test.ts)。
      const of = rng.pick(columns.filter((c) => c.name !== "id"));
      columns.push({
        name: "gen",
        type: strict ? "ANY" : "",
        notNull: false,
        extra: ` GENERATED ALWAYS AS (${rng.pick([`typeof(${q(of.name)})`, `${q(mark)} + 1`, `(${q(of.name)} IS NULL) + 10`])}) ${rng.pick(["STORED", "VIRTUAL"])}`,
        generated: true,
      });
    }
    if (rng.bool(0.2)) defs.push(`CHECK (${q(mark)} >= 0)`);
    const options_ = [...(shape.startsWith("without") ? ["WITHOUT ROWID"] : []), ...(strict ? ["STRICT"] : [])];
    step(`CREATE TABLE ${q(name)}(${[...columns.map((c) => `${q(c.name)}${c.type ? ` ${c.type}` : ""}${c.extra}`), ...defs].join(", ")})${options_.length ? ` ${options_.join(", ")}` : ""}`);
    const table: Table = {
      name,
      rowid: shape === "auto" ? "auto" : shape === "ipk" ? "ipk" : shape.startsWith("without") ? "none" : "hidden",
      strict,
      columns,
      mark,
      key,
      live: [],
      wide: new Set(),
      rowidName: names.includes("rowid") ? "_rowid_" : "rowid",
      fresh: () => insert(table, false),
    };
    tables.push(table);
  }

  /** 行を 1 つ足す文。explicit なら、rowid を明示する。 */
  function insert(t: Table, explicit: boolean): Step {
    const n = ++serial;
    const names: string[] = [];
    const params: SqlValue[] = [];
    for (const c of t.columns) {
      if (c.generated) continue;
      if (c.name === "id") {
        if (!explicit) continue;
        names.push(q("id"));
        // 明示する番号は、後の行ほど小さくする。自動の採番は最初に明示した番号の後から続くので、後で明示する番号と重ならない。
        params.push(int(1_000_000_000 - n * 1000));
      } else if (c.name === "k") {
        names.push(q("k"));
        params.push(text(t.key.length === 2 ? rng.pick(["tenant-a", "tenant-b", "T"]) : `key-${n}-${rng.pick(["x", "'", "é", ""])}`));
      } else if (c.name === "k2") {
        names.push(q("k2"));
        params.push(int(n));
      } else if (c.name === t.mark) {
        names.push(q(c.name));
        params.push(int(n));
      } else if (!c.notNull && rng.bool(0.15)) continue; // 既定値に任せる
      else {
        names.push(q(c.name));
        params.push(cell(t, c));
      }
    }
    if (explicit && t.rowid === "hidden") {
      names.push(t.columns.some((c) => c.name === "rowid") ? "_rowid_" : "rowid");
      params.push(int(rng.bool(0.2) ? -n : 5_000_000_000 - n * 1000));
    }
    t.live.push(n);
    return { sql: `INSERT INTO ${q(t.name)}(${names.join(", ")}) VALUES(${names.map(() => "?").join(", ")})`, params, into: t.name };
  }
  const fill = (t: Table, count: number) => {
    for (let i = 0; i < count; i++) steps.push(insert(t, t.rowid !== "none" && rng.bool(0.1)));
  };
  const churn = (t: Table) => {
    for (const m of some(t.live, Math.floor(t.live.length * 0.2))) {
      const c = rng.pick(t.columns.filter((x) => !x.generated && x.name !== "id" && x.name !== "k2" && x.name !== t.mark));
      // 宣言した鍵の先頭の列を書き換えると、鍵の項目が別の slot に移る。
      step(`UPDATE ${q(t.name)} SET ${q(c.name)} = ? WHERE ${q(t.mark)} = ?`, [c.name === "k" ? text(`moved-${m}`) : cell(t, c), int(m)]);
    }
    for (const m of some(t.live, Math.floor(t.live.length * 0.15))) {
      step(`DELETE FROM ${q(t.name)} WHERE ${q(t.mark)} = ?`, [int(m)]);
      t.live.splice(t.live.indexOf(m), 1);
    }
    // AUTOINCREMENT の表では、たまに最後の行を消す: 採番の位置が、残った行の最大より先にある。
    if (t.rowid === "auto" && t.live.length && rng.bool(0.6)) step(`DELETE FROM ${q(t.name)} WHERE ${q(t.mark)} = ?`, [int(t.live.pop()!)]);
  };

  for (const t of tables) {
    fill(t, rng.int(0, options.rows + 1));
    churn(t);
  }
  // 行を足した後で列を足し、列を落とす。古い行は、足した列を持たないまま残る。
  for (const t of tables) {
    if (rng.bool(0.4)) {
      const type = t.strict ? rng.pick(["INT", "TEXT", "ANY"]) : rng.pick(["", "INT", "TEXT", "REAL"]);
      const added: Column = { name: "added", type, notNull: false, extra: rng.bool(0.7) ? ` DEFAULT ${type === "TEXT" ? "'new'" : "5"}` : "", generated: false };
      step(`ALTER TABLE ${q(t.name)} ADD COLUMN ${q(added.name)}${type ? ` ${type}` : ""}${added.extra}`);
      t.columns.push(added);
      fill(t, rng.int(0, 6));
    }
    const droppable = t.columns.filter((c) => !c.generated && !t.key.includes(c.name) && c.name !== t.mark && !c.extra.includes("CHECK"));
    const generatedFrom = t.columns.find((c) => c.generated)?.extra ?? "";
    const victim = droppable.find((c) => !generatedFrom.includes(q(c.name)));
    if (victim && rng.bool(0.3)) {
      step(`ALTER TABLE ${q(t.name)} DROP COLUMN ${q(victim.name)}`);
      t.columns.splice(t.columns.indexOf(victim), 1);
      fill(t, rng.int(0, 4));
    }
  }

  // 索引。ここから先は、大きい値を入れない (索引の付いた列に入ると、D∞ は断る)。
  largeLeft = 0;
  let indexes = 0;
  for (const t of tables) {
    const plain = t.columns.filter((c) => !c.generated && c.name !== "id" && !t.wide.has(c.name));
    for (let i = rng.int(0, 3); i > 0; i--) {
      const c = rng.pick(plain);
      const name = `ix ${++indexes}`;
      const shape = rng.int(0, 5);
      if (shape === 0) step(`CREATE UNIQUE INDEX ${q(name)} ON ${q(t.name)}(${q(t.mark)})`);
      else if (shape === 1) step(`CREATE INDEX ${q(name)} ON ${q(t.name)}(${q(c.name)}) WHERE ${q(c.name)} IS NOT NULL`);
      else if (shape === 2) step(`CREATE INDEX ${q(name)} ON ${q(t.name)}(typeof(${q(c.name)}), ${q(t.mark)} DESC)`);
      else step(`CREATE INDEX ${q(name)} ON ${q(t.name)}(${q(c.name)}${rng.bool(0.3) ? " COLLATE NOCASE" : ""}${rng.bool(0.3) ? " DESC" : ""}, ${q(t.mark)})`);
    }
  }

  // トリガ。記録の表に書く。読み込みの間に動けば、記録の表の行が増えて分かる。
  if (rng.bool(0.7)) {
    step(`CREATE TABLE "audit log"(n INTEGER PRIMARY KEY AUTOINCREMENT, what TEXT, ref)`);
    const log: Table = { name: "audit log", rowid: "auto", rowidName: "rowid", strict: false, columns: [], mark: "", key: ["n"], live: [], wide: new Set(), fresh: () => ({ sql: `INSERT INTO "audit log"(what) VALUES('fresh')` }) };
    for (const t of some(tables, rng.int(1, 3))) {
      const event = rng.pick(["INSERT", "UPDATE", "DELETE"]);
      const row = event === "DELETE" ? "old" : "new";
      step(
        `CREATE TRIGGER ${q(`trg ${t.name} ${event}`)} AFTER ${event} ON ${q(t.name)} BEGIN\n` +
          `  INSERT INTO "audit log"(what, ref) VALUES('${event.toLowerCase()}; END;', ${row}.${q(t.mark)});\n` +
          `  SELECT CASE WHEN ${row}.${q(t.mark)} IS NULL THEN 'a;' ELSE 'b' END;\nEND`,
      );
      fill(t, rng.int(1, 4));
      churn(t);
    }
    tables.push(log);
  }

  // VIEW。
  for (let i = rng.int(0, 3); i > 0; i--) {
    const t = rng.pick(tables.filter((x) => x.mark));
    step(`CREATE VIEW ${q(`view ${i}`)} AS SELECT ${q(t.mark)} AS m, typeof(${q(t.mark)}) AS ty FROM ${q(t.name)} WHERE ${q(t.mark)} % 2 = ${i % 2}`);
  }

  if (options.fts) {
    const sentence = () => Array.from({ length: rng.int(1, 8) }, () => rng.pick(WORDS)).join(rng.pick([" ", ", ", " - "]));
    if (rng.bool(0.8)) {
      const name = rng.pick(["notes", "Search Index"]);
      const tokenize = rng.pick(["", ", tokenize='porter'", ", tokenize='trigram'", ", tokenize=\"unicode61 remove_diacritics 0\""]);
      step(`CREATE VIRTUAL TABLE ${q(name)} USING fts5(title, body UNINDEXED${tokenize})`);
      for (let i = rng.int(0, 12); i > 0; i--) {
        if (rng.bool(0.2)) step(`INSERT INTO ${q(name)}(rowid, title, body) VALUES(?, ?, ?)`, [int(1000 + i * 5), text(sentence()), valueOf("any")]);
        else step(`INSERT INTO ${q(name)}(title, body) VALUES(?, ?)`, [text(sentence()), text(randomText())]);
      }
      if (rng.bool(0.5)) step(`DELETE FROM ${q(name)} WHERE rowid = (SELECT min(rowid) FROM ${q(name)})`);
      for (const term of some(WORDS, 4)) searches.push({ table: name, term });
      tables.push({ name, rowid: "hidden", rowidName: "rowid", strict: false, columns: [], mark: "", key: [], live: [], wide: new Set(), fresh: () => ({ sql: `INSERT INTO ${q(name)}(title, body) VALUES('fresh', 'row')` }) });
    }
    if (rng.bool(0.6)) {
      // 外部コンテンツ: 索引だけを持ち、列は元の表から読む。元の表の一部の行だけを索引に入れる。
      step(`CREATE TABLE "docs"(id INTEGER PRIMARY KEY, body TEXT, lang TEXT)`);
      const count = rng.int(1, 15);
      for (let i = 1; i <= count; i++) step(`INSERT INTO "docs" VALUES(?, ?, ?)`, [int(i * 3), text(sentence()), text(rng.pick(["en", "ja"]))]);
      step(`CREATE VIRTUAL TABLE "docs fts" USING fts5(body, content='docs', content_rowid='id')`);
      step(`INSERT INTO "docs fts"(rowid, body) SELECT id, body FROM "docs" WHERE id % 2 = ${rng.int(0, 2)} OR id < 7`);
      for (const term of some(WORDS, 4)) searches.push({ table: "docs fts", term });
    }
    if (rng.bool(0.3)) {
      step(`CREATE VIRTUAL TABLE "bare" USING fts5(t, content='', contentless_delete=1)`);
      step(`INSERT INTO "bare"(rowid, t) VALUES(1, ?)`, [text(sentence())]);
      notKept.push("bare");
    }
  }

  if (rng.bool(0.7)) step(`PRAGMA user_version = ${rng.int(1, 100000)}`);
  if (rng.bool(0.3)) step(`PRAGMA application_id = ${rng.int(1, 100000)}`);
  return { steps, tables, searches, notKept };
}
