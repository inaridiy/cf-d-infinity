// 費用オラクルの生成器: アプリケーションが書く形の表定義・データ・文を、乱数の列から作る。
//
// データは 2 種類の行でできている。
// - 熱い行: 表ごとに十数〜数十行。文に書く定数は、すべてここから取る。NULL・大文字小文字・型の混ざった値を含む。
// - 詰め物: N 行。索引の付く列の値は熱い行と重ならず、順序ではすべて熱い行の後ろに来る。詰め物どうしは親子で結ばれる。
//   例外は「濃い」列 (g と s。表ごとに決める): 詰め物の一部が熱い値を持つ。持ち主や状態のように、当たりの多い条件を表す。
// こう置くと、文の当たる行は N を増やしても変わらない。SQLite が索引で引く文は、D∞ でも読む行が N に依らないはずである。
//
// 乱数は Draws を通して引く。引いた列を記録して再生でき、列を短く・小さくすると、作られる文も単純になる
// (どの選択肢も 0 がいちばん単純)。落ちた文を小さくするのに、文の形ごとの手続きは要らない。

import type { SeededRng } from "../sim/virtual-runtime";

export class Draws {
  readonly used: number[] = [];
  private at = 0;
  constructor(private readonly source: SeededRng | readonly number[]) {}

  /** [0, n) の整数。再生する列が尽きたら 0。 */
  int(n: number): number {
    const raw = Array.isArray(this.source) ? ((this.source as readonly number[])[this.at] ?? 0) : (this.source as SeededRng).nextUint32();
    this.at++;
    const v = raw % n;
    this.used.push(v);
    return v;
  }
  pick<T>(xs: readonly T[]): T {
    return xs[this.int(xs.length)]!;
  }
  /** 百分率 pct で真。0 を引くと偽。 */
  maybe(pct: number): boolean {
    return this.int(100) >= 100 - pct;
  }
}

export type KeyKind = "int" | "text" | "wide";
export type Row = Record<string, string>;

export interface Index {
  name: string;
  unique: boolean;
  cols: string[];
  desc: boolean[];
  where?: string;
}

export interface Table {
  name: string;
  /** id の型。複合主キーの表では使わない。 */
  keyKind: KeyKind;
  pkCols: string[];
  /** `INT PRIMARY KEY`: rowid の別名にならない整数の主キー。 */
  plainIntPk: boolean;
  withoutRowid: boolean;
  /** p の参照先と、(p, q) を主キーに持つ表の q の参照先。 */
  parent?: string;
  parent2?: string;
  /** 詰め物が熱い値を持つ列。 */
  dense: { g: boolean; s: boolean };
  uniqueN: "no" | "inline" | "index";
  indexes: Index[];
  hot: Row[];
}

export interface Schema {
  tables: Table[];
}

const NAMES = ["Ann", "bob", "CID", "dan", "Eve", "FAY", "gus", "Hal", "ivy", "JON", "kay", "Lee", "mia", "Ned", "OLA", "pam", "Quy", "rex", "SUE", "tom", "Una", "vic", "WES", "xan"];
const CHILD_COUNTS = [3, 0, 1, 5, 2, 0, 3, 1, 8, 2, 0, 1];
const LINK_COUNTS = [2, 0, 1, 4, 1, 0, 3];
const ROOT_ROWS = 12;

const pad = (n: number, width: number) => String(n).padStart(width, "0");
const quote = (s: string) => `'${s}'`;

/** 表の鍵。熱い行は 1 始まりの番号、詰め物は 0 始まりの番号から作る。詰め物の鍵は、どの型でも熱い鍵より後ろに並ぶ。 */
export function keyLiteral(kind: KeyKind, i: number, filler: boolean): string {
  if (kind === "int") return String(filler ? 1000 + i : i);
  if (kind === "text") return quote(filler ? `z${pad(i, 6)}` : `k${pad(i, 2)}`);
  return quote(filler ? `z0000000-0000-4000-8000-${pad(i, 12)}` : `a0000000-0000-4000-8000-${pad(i, 12)}`);
}

export function tableOf(schema: Schema, name: string): Table {
  const t = schema.tables.find((x) => x.name === name);
  if (!t) throw Error(`no table ${name}`);
  return t;
}

const keyKindOf = (schema: Schema, name: string) => tableOf(schema, name).keyKind;

export function columnsOf(t: Table): string[] {
  const key = t.pkCols.length === 1 ? ["id", ...(t.parent ? ["p"] : [])] : t.pkCols;
  return [...key, "g", "s", "n", "c", "v", "w"];
}

function sqlType(kind: KeyKind) {
  return kind === "int" ? "INTEGER" : "TEXT";
}

export function ddlOf(schema: Schema): string[] {
  const out: string[] = [];
  for (const t of schema.tables) {
    const cols: string[] = [];
    if (t.pkCols.length === 1) {
      const type = t.keyKind === "int" ? (t.plainIntPk ? "INT" : "INTEGER") : "TEXT NOT NULL";
      cols.push(`id ${type} PRIMARY KEY`);
      if (t.parent) cols.push(`p ${sqlType(keyKindOf(schema, t.parent))}`);
    } else {
      cols.push(`p ${sqlType(keyKindOf(schema, t.parent!))} NOT NULL`);
      cols.push(t.parent2 ? `q ${sqlType(keyKindOf(schema, t.parent2))} NOT NULL` : "k INTEGER NOT NULL");
    }
    cols.push("g INTEGER", "s TEXT", `n TEXT COLLATE NOCASE${t.uniqueN === "inline" ? " UNIQUE" : ""}`, "c INTEGER NOT NULL", "v", "w TEXT");
    if (t.pkCols.length > 1) cols.push(`PRIMARY KEY (${t.pkCols.join(", ")})`);
    out.push(`CREATE TABLE ${t.name} (${cols.join(", ")})${t.withoutRowid ? " WITHOUT ROWID" : ""}`);
    for (const ix of t.indexes) {
      const list = ix.cols.map((c, i) => (ix.desc[i] ? `${c} DESC` : c)).join(", ");
      out.push(`CREATE ${ix.unique ? "UNIQUE " : ""}INDEX ${ix.name} ON ${t.name} (${list})${ix.where ? ` WHERE ${ix.where}` : ""}`);
    }
  }
  return out;
}

function commonValues(t: Table, i: number, base: number): Row {
  const name = NAMES[i % NAMES.length]! + (i >= NAMES.length ? String(Math.floor(i / NAMES.length)) : "");
  // 一意でない n には、大文字小文字だけが違う重複と NULL を混ぜる。
  const n =
    t.uniqueN !== "no" ? quote(name) : i % 13 === 12 ? "NULL" : i % 7 === 6 ? quote(NAMES[(i - 6) % NAMES.length]!.toUpperCase()) : quote(name);
  return {
    g: i % 11 === 10 ? "NULL" : String((i % 3) + 1),
    s: ["'a'", "'b'", "NULL", "'a'", "'c'"][i % 5]!,
    n,
    c: String(base + ((i * 37) % 101) + 1),
    v: ["NULL", "0", "1", "2", "'1'", "1.5", "3", "'x'"][i % 8]!,
    w: quote(`w${i}`),
  };
}

function buildHotRows(schema: Schema, t: Table): Row[] {
  const rows: Row[] = [];
  const add = (key: Row) => rows.push({ ...key, ...commonValues(t, rows.length, 0) });
  if (!t.parent) {
    for (let i = 1; i <= ROOT_ROWS; i++) add({ id: keyLiteral(t.keyKind, i, false) });
    return rows;
  }
  const parent = tableOf(schema, t.parent);
  if (t.parent2) {
    const other = tableOf(schema, t.parent2);
    parent.hot.forEach((pr, j) => {
      for (let m = 0; m < LINK_COUNTS[j % LINK_COUNTS.length]!; m++) {
        const q = other.hot[(j * 5 + m * 3) % other.hot.length]!.id!;
        if (!rows.some((r) => r.p === pr.id && r.q === q)) add({ p: pr.id!, q });
      }
    });
    return rows;
  }
  const counts = t.name === "t3" ? [2, 0, 1, 3] : CHILD_COUNTS;
  let id = 1;
  parent.hot.forEach((pr, j) => {
    for (let m = 1; m <= counts[j % counts.length]!; m++)
      add(t.pkCols.length === 1 ? { id: keyLiteral(t.keyKind, id++, false), p: pr.id! } : { p: pr.id!, k: String(m) });
  });
  // 親のない行。親の鍵が NULL のものと、どの行も指さないもの。
  const missing = keyLiteral(parent.keyKind, 90, false);
  if (t.pkCols.length === 1) {
    add({ id: keyLiteral(t.keyKind, id++, false), p: "NULL" });
    add({ id: keyLiteral(t.keyKind, id++, false), p: "NULL" });
    add({ id: keyLiteral(t.keyKind, id++, false), p: missing });
  } else add({ p: missing, k: "1" });
  return rows;
}

/** 詰め物の i 行目 (列は columnsOf の順)。 */
export function fillerRow(schema: Schema, t: Table, i: number): string[] {
  const key: string[] = [];
  if (t.pkCols.length === 1) {
    key.push(keyLiteral(t.keyKind, i, true));
    if (t.parent) key.push(keyLiteral(keyKindOf(schema, t.parent), Math.floor(i / 2), true));
  } else if (t.parent2) {
    key.push(keyLiteral(keyKindOf(schema, t.parent!), i, true), keyLiteral(keyKindOf(schema, t.parent2), i, true));
  } else {
    key.push(keyLiteral(keyKindOf(schema, t.parent!), Math.floor(i / 2), true), String(i % 2));
  }
  const g = t.dense.g && i % 2 === 0 ? "1" : String(100 + (i % 37));
  const s = t.dense.s ? ["NULL", "'a'", "'zx'"][i % 3]! : ["'zx'", "'zy'"][i % 2]!;
  return [...key, g, s, quote(`zn${pad(i, 7)}`), String(100_000 + i * 3), String(i % 5), "'f'"];
}

/** 表を埋める INSERT 文。詰め物は from 行目から to 行目の手前まで (熱い行は from が 0 のときだけ入れる)。 */
export function loadStatements(schema: Schema, from: number, to: number): string[] {
  const out: string[] = [];
  for (const t of schema.tables) {
    const cols = columnsOf(t);
    const rows: string[] = [];
    if (from === 0) for (const r of t.hot) rows.push(`(${cols.map((c) => r[c]).join(", ")})`);
    for (let i = from; i < to; i++) rows.push(`(${fillerRow(schema, t, i).join(", ")})`);
    for (let at = 0; at < rows.length; at += 400)
      out.push(`INSERT INTO ${t.name} (${cols.join(", ")}) VALUES ${rows.slice(at, at + 400).join(", ")}`);
  }
  return out;
}

export function generateSchema(d: Draws): Schema {
  const schema: Schema = { tables: [] };
  const count = 1 + d.int(3);
  for (let i = 0; i < count; i++) {
    const name = `t${i + 1}`;
    const singles = schema.tables.filter((t) => t.pkCols.length === 1);
    const t: Table = {
      name,
      keyKind: d.pick(["int", "text", "wide"] as const),
      pkCols: ["id"],
      plainIntPk: false,
      withoutRowid: false,
      dense: { g: d.maybe(60), s: d.maybe(60) },
      uniqueN: d.pick(["no", "index", "inline"] as const),
      indexes: [],
      hot: [],
    };
    if (i > 0) {
      t.parent = d.pick(singles).name;
      // 子の表の主キー: 自分の id / (親, 連番) / (親, もう 1 つの親)。
      const shape = d.int(singles.length >= 2 ? 3 : 2);
      if (shape === 1) t.pkCols = ["p", "k"];
      if (shape === 2) {
        t.pkCols = ["p", "q"];
        t.parent = singles[0]!.name;
        t.parent2 = singles[1]!.name;
      }
    }
    if (t.pkCols.length > 1) t.withoutRowid = d.maybe(50);
    else if (t.keyKind === "int") t.plainIntPk = d.maybe(25);
    else t.withoutRowid = d.maybe(20);

    const add = (cols: string, opts: { unique?: boolean; where?: string } = {}) => {
      const parts = cols.split(",").map((c) => c.trim());
      t.indexes.push({
        name: `${name}_${parts.map((c) => c.replace(" DESC", "d")).join("_")}${opts.where ? "_part" + t.indexes.length : ""}`,
        unique: Boolean(opts.unique),
        cols: parts.map((c) => c.replace(" DESC", "")),
        desc: parts.map((c) => c.endsWith(" DESC")),
        ...(opts.where ? { where: opts.where } : {}),
      });
    };
    // 親を指す列の索引。主キーの先頭が p の表には要らない。
    if (t.parent && t.pkCols[0] !== "p" && d.maybe(85)) add(d.pick(["p", "p, c", "p, c DESC"]));
    if (t.parent2 && d.maybe(85)) add("q");
    if (d.maybe(60)) add(d.pick(["g", "g, c", "g, s, c", "g, c DESC"]));
    if (t.uniqueN === "index") add("n", { unique: true });
    else if (t.uniqueN === "no" && d.maybe(50)) add("n");
    if (d.maybe(50)) add(d.pick(["c", "c DESC"]));
    if (d.maybe(35)) add(d.pick(["s", "s, c"]));
    if (d.maybe(35))
      add(...d.pick<[string, { where: string }]>([
        ["c", { where: "s = 'a'" }],
        ["g, c", { where: "s IS NULL" }],
        ["n", { where: "g = 1" }],
        ["c DESC", { where: "v IS NOT NULL" }],
      ]));
    schema.tables.push(t);
    t.hot = buildHotRows(schema, t);
  }
  return schema;
}

export interface Stmt {
  sql: string;
  kind: "select" | "insert" | "update" | "delete";
  /** ORDER BY が行の順を 1 つに決めている (順まで比べる)。 */
  ordered: boolean;
  /**
   * 索引の順に読めば途中で止められる形 (LIMIT、または 1 つの min / max)。SQLite の索引の条件が whereCols を
   * すべて使い切っていれば、条件に残りがなく、読む行は詰め物の数に依らない。
   */
  earlyStop?: { whereCols: string[]; minmax?: string; skipsHotOnly?: boolean };
  /**
   * どの行を返すかが SQL で決まっていない文 (順のない LIMIT など)。答えは SQLite の行と比べられないので、行の数と、
   * 返した行ごとの性質を確かめる: 1 列目の値 (その行の鍵) を `check` の `?1` に渡して求め直した値が、最後の列と同じである。
   */
  perRow?: { check: string };
  /**
   * 1 行を返し、その列が全部同じ値でなければならない文 (同じ CTE を何か所かで読んで数えたもの)。最初の列は SQLite とも比べる。
   * narrow は同じ文で、CTE の中身の選択リストを、参照のどれかが読む列だけにしたもの。元の文が Region から受け取る値は、
   * narrow より多くてはならない (どの参照も読まない列は、覚える行に入れない)。
   */
  sameColumns?: { narrow: string };
  /**
   * 外側の行に依らない副問い合わせ (中に、自分の行への相関副問い合わせを持つ) を、外側の行ごとに使う文。副問い合わせは
   * 1 度だけ評価すれば足りるので、文の費用は、副問い合わせを除いた文 (outer) と、副問い合わせだけの文 (inner) の和を超えない。
   */
  once?: { outer: string; inner: string };
  /**
   * 主キーの順に読んで、ほかの列の条件に当たる行を n 件取る文 (続きから読むページ送り)。counted は同じ文で、その条件を
   * tick() で包んだもの: SQLite が条件を確かめた行、つまり止まるまでに調べた行を数える。density は、詰め物の行のうち
   * 条件に当たる割合 (dense: 半分以上、thin: 1〜2%、none: 当たらない) で、rate はその下限。need は LIMIT + OFFSET。
   * whole: 鍵の範囲がなく、鍵の順が索引の項目にある (主キーを宣言した rowid の表)。D∞ は表を 1 度読む。
   */
  keyOrder?: { counted: string; density: "dense" | "thin" | "none"; rate: number; need: number; whole: boolean };
  /**
   * 外側の値との範囲で相関する副問い合わせ (tags の corr-range) を、定数の 1 に替えた文。費用が増える原因が、その副問い合わせか
   * ほかの部分 (結合の順序、索引の選び方) かを分ける: これでも増えるなら、相関の範囲が原因ではない。
   */
  withoutRange?: string;
  tags: string[];
  draws: number[];
}

interface Atom {
  sql: string;
  /** 索引の条件になれる単純な比較だけでできているとき、その列。そうでなければ null。 */
  cols: string[] | null;
}

const ALIASES = "abcdefghijklmnopqrstuvwxyz";

class Gen {
  private aliasAt = 0;
  readonly tags = new Set<string>();
  private readonly ranges: string[] = [];
  constructor(
    readonly d: Draws,
    readonly schema: Schema,
    /** 文ごとに違う番号。新しく入れる行の鍵に使う。 */
    readonly serial: number,
  ) {}

  alias(): string {
    return ALIASES[this.aliasAt++ % ALIASES.length]! + (this.aliasAt > ALIASES.length ? String(this.aliasAt) : "");
  }
  /** 外側の値との範囲で相関する副問い合わせ (条件か値)。書いた式を覚えておく (Stmt.withoutRange)。 */
  range(tag: "corr-range" | "corr-range-only", sql: string): string {
    this.tag(tag);
    this.ranges.push(sql);
    return sql;
  }
  tag(t: string) {
    this.tags.add(t);
  }
  anyTable(): Table {
    return this.d.pick(this.schema.tables);
  }
  children(t: Table): { table: Table; col: string }[] {
    if (t.pkCols.length !== 1) return [];
    return this.schema.tables.flatMap((c) => [
      ...(c.parent === t.name ? [{ table: c, col: "p" }] : []),
      ...(c.parent2 === t.name ? [{ table: c, col: "q" }] : []),
    ]);
  }
  parents(t: Table): { table: Table; col: string }[] {
    return [
      ...(t.parent ? [{ table: tableOf(this.schema, t.parent), col: "p" }] : []),
      ...(t.parent2 ? [{ table: tableOf(this.schema, t.parent2), col: "q" }] : []),
    ];
  }
  row(t: Table): Row {
    return this.d.pick(t.hot);
  }
  /** NULL でない値を持つ熱い行の、その列の値。 */
  value(t: Table, col: string): string {
    const rows = t.hot.filter((r) => r[col] !== undefined && r[col] !== "NULL");
    return this.d.pick(rows)[col]!;
  }
  values(t: Table, col: string, n: number): string {
    return [...new Set(Array.from({ length: n }, () => this.value(t, col)))].join(", ");
  }
  eq(a: string, col: string, v: string): string {
    return v === "NULL" ? `${a}.${col} IS NULL` : `${a}.${col} = ${v}`;
  }

  /** 熱い行だけに当たり、索引で引ける条件。 */
  anchor(t: Table, a: string): Atom {
    const d = this.d;
    const r = this.row(t);
    const single = t.pkCols.length === 1;
    const range = (col: string): string => {
      const c = Number(this.value(t, "c"));
      return d.pick([`${a}.${col} BETWEEN ${c} AND ${c + 12}`, `${a}.${col} < ${c + 1}`, `${a}.${col} >= ${c} AND ${a}.${col} < ${c + 20}`, `${a}.${col} <= ${c}`]);
    };
    const options: (() => Atom)[] = [];
    if (single) {
      options.push(() => ({ sql: `${a}.id = ${r.id}`, cols: ["id"] }));
      options.push(() => ({ sql: `${a}.id IN (${this.values(t, "id", 3)})`, cols: ["id"] }));
      if (t.parent) options.push(() => ({ sql: `${a}.p = ${this.value(t, "p")}`, cols: ["p"] }));
      options.push(() => {
        const [x, y] = [this.value(t, "id"), this.value(t, "id")].sort((p, q) => (t.keyKind === "int" ? Number(p) - Number(q) : p < q ? -1 : 1));
        return { sql: d.pick([`${a}.id BETWEEN ${x} AND ${y}`, `${a}.id >= ${x} AND ${a}.id < ${y}`, `${a}.id <= ${x}`]), cols: ["id"] };
      });
      if (t.parent) options.push(() => ({ sql: `${a}.p IN (${this.values(t, "p", 3)})`, cols: ["p"] }));
      if (t.parent) options.push(() => ({ sql: `${a}.p = ${this.value(t, "p")} AND ${range("c")}`, cols: ["p", "c"] }));
    } else {
      const second = t.pkCols[1]!;
      options.push(() => ({ sql: `${a}.p = ${r.p} AND ${a}.${second} = ${r[second]}`, cols: ["p", second] }));
      options.push(() => ({ sql: `${a}.p = ${r.p}`, cols: ["p"] }));
      options.push(() => ({ sql: `${a}.p IN (${this.values(t, "p", 3)})`, cols: ["p"] }));
      if (t.parent2) options.push(() => ({ sql: `${a}.q = ${r.q}`, cols: ["q"] }));
      else options.push(() => ({ sql: `${a}.p = ${r.p} AND ${a}.k ${d.pick([">", ">=", "<"])} ${r.k}`, cols: ["p", "k"] }));
      options.push(() => ({ sql: `${a}.p = ${r.p} AND ${a}.${second} IN (${this.values(t, second, 3)})`, cols: ["p", second] }));
    }
    options.push(() => ({ sql: `${a}.n = ${this.value(t, "n")}`, cols: ["n"] }));
    options.push(() => ({ sql: `${a}.c = ${r.c}`, cols: ["c"] }));
    options.push(() => ({ sql: range("c"), cols: ["c"] }));
    options.push(() => ({ sql: `${a}.g = ${this.value(t, "g")} AND ${range("c")}`, cols: ["g", "c"] }));
    options.push(() => ({ sql: `${a}.g = ${this.value(t, "g")} AND ${this.eq(a, "s", r.s!)} AND ${range("c")}`, cols: ["g", "s", "c"] }));
    options.push(() => ({ sql: `${a}.n IN (${this.values(t, "n", 3)})`, cols: ["n"] }));
    // 列をまたぐ OR。
    options.push(() => {
      this.tag("or");
      const left = single ? `${a}.id = ${r.id}` : `(${a}.p = ${r.p} AND ${a}.${t.pkCols[1]} = ${r[t.pkCols[1]!]})`;
      const right = d.pick([`${a}.n = ${this.value(t, "n")}`, `${a}.c = ${this.value(t, "c")}`, ...(single && t.parent ? [`${a}.p = ${this.value(t, "p")}`] : [])]);
      return { sql: `(${left} OR ${right})`, cols: null };
    });
    return d.pick(options)();
  }

  /** 当たりの多いことがある条件と、索引では引けない条件。 */
  weak(t: Table, a: string): Atom {
    const d = this.d;
    return d.pick<() => Atom>([
      () => ({ sql: `${a}.g = ${this.value(t, "g")}`, cols: ["g"] }),
      () => ({ sql: `${a}.s = 'a'`, cols: ["s"] }),
      () => ({ sql: `${a}.s IS NULL`, cols: ["s"] }),
      () => ({ sql: `${a}.v IS NOT NULL`, cols: null }),
      () => ({ sql: `${a}.v > 0`, cols: null }),
      () => ({ sql: `${a}.s IS NOT NULL`, cols: null }),
      () => ({ sql: `${a}.w LIKE 'w1%'`, cols: null }),
      () => ({ sql: `${a}.c > ${this.value(t, "c")}`, cols: ["c"] }),
      () => ({ sql: `${a}.g IN (1, 2)`, cols: ["g"] }),
      () => ({ sql: `${a}.v <> 2`, cols: null }),
      () => ({ sql: `lower(${a}.n) = ${this.value(t, "n").toLowerCase()}`, cols: null }),
      () => ({ sql: `${a}.n LIKE 'a%'`, cols: null }),
    ])();
  }

  /** 相関副問い合わせの内側に足す条件 (ないことが多い)。 */
  innerExtra(t: Table, x: string): string {
    if (!this.d.maybe(40)) return "";
    return ` AND ${this.d.maybe(70) ? this.weak(t, x).sql : this.anchor(t, x).sql}`;
  }

  /** 真偽を返す副問い合わせ。 */
  subPredicate(t: Table, a: string): string | null {
    const d = this.d;
    const options: (() => string)[] = [];
    for (const { table: ch, col } of this.children(t)) {
      const body = (x: string) => `FROM ${ch.name} ${x} WHERE ${x}.${col} = ${a}.id${this.innerExtra(ch, x)}`;
      options.push(() => `EXISTS (SELECT 1 ${body(this.alias())})`);
      options.push(() => `NOT EXISTS (SELECT 1 ${body(this.alias())})`);
      options.push(() => `(SELECT count(*) ${body(this.alias())}) ${d.pick(["> 1", "= 0", ">= 2"])}`);
      options.push(() => {
        const x = this.alias();
        return `${a}.id IN (SELECT ${x}.${col} FROM ${ch.name} ${x} WHERE ${(d.maybe(60) ? this.anchor(ch, x) : this.weak(ch, x)).sql})`;
      });
    }
    for (const { table: par, col } of this.parents(t)) {
      options.push(() => {
        const x = this.alias();
        return `EXISTS (SELECT 1 FROM ${par.name} ${x} WHERE ${x}.id = ${a}.${col}${this.innerExtra(par, x)})`;
      });
      options.push(() => {
        const x = this.alias();
        return `${a}.${col} ${d.pick(["IN", "IN", "NOT IN"])} (SELECT ${x}.id FROM ${par.name} ${x} WHERE ${(d.maybe(50) ? this.weak(par, x) : this.anchor(par, x)).sql})`;
      });
      options.push(() => {
        const x = this.alias();
        return `(SELECT ${x}.g FROM ${par.name} ${x} WHERE ${x}.id = ${a}.${col}) = ${this.value(par, "g")}`;
      });
    }
    // 同じ表への相関: 組ごとの最新、順位、前後の行。
    const x = () => this.alias();
    if (t.parent) {
      options.push(() => {
        const i = x();
        return this.range("corr-range", `NOT EXISTS (SELECT 1 FROM ${t.name} ${i} WHERE ${i}.p = ${a}.p AND ${i}.c > ${a}.c)`);
      });
      options.push(() => {
        const i = x();
        return `${a}.c = (SELECT max(${i}.c) FROM ${t.name} ${i} WHERE ${i}.p = ${a}.p)`;
      });
    }
    options.push(() => {
      const i = x();
      return this.range("corr-range-only", `(SELECT count(*) FROM ${t.name} ${i} WHERE ${i}.c < ${a}.c) ${d.pick(["< 3", "= 0", ">= 5"])}`);
    });
    options.push(() => {
      const i = x();
      return this.range("corr-range-only", `EXISTS (SELECT 1 FROM ${t.name} ${i} WHERE ${i}.c > ${a}.c AND ${i}.c <= ${a}.c + 3)`);
    });
    if (options.length === 0) return null;
    this.tag("subquery");
    return d.pick(options)();
  }

  /** 値を返す副問い合わせ。 */
  subValue(t: Table, a: string): string {
    const d = this.d;
    const options: (() => string)[] = [];
    for (const { table: ch, col } of this.children(t)) {
      const body = (x: string) => `FROM ${ch.name} ${x} WHERE ${x}.${col} = ${a}.id${this.innerExtra(ch, x)}`;
      options.push(() => `(SELECT count(*) ${body(this.alias())})`);
      options.push(() => {
        const x = this.alias();
        return `(SELECT max(${x}.c) ${body(x)})`;
      });
      options.push(() => {
        const x = this.alias();
        return `(SELECT ${x}.w ${body(x)} ORDER BY ${x}.c ${d.pick(["DESC", "ASC"])} LIMIT 1)`;
      });
      options.push(() => `EXISTS (SELECT 1 ${body(this.alias())})`);
      options.push(() => {
        const x = this.alias();
        return `(SELECT sum(${x}.c) ${body(x)})`;
      });
    }
    for (const { table: par, col } of this.parents(t)) {
      options.push(() => {
        const x = this.alias();
        return `(SELECT ${x}.${d.pick(["n", "g", "c"])} FROM ${par.name} ${x} WHERE ${x}.id = ${a}.${col})`;
      });
    }
    options.push(() => {
      const x = this.alias();
      return this.range("corr-range", `(SELECT count(*) FROM ${t.name} ${x} WHERE ${x}.g = ${a}.g AND ${x}.c <= ${a}.c)`);
    });
    options.push(() => {
      const x = this.alias();
      return this.range("corr-range-only", `(SELECT max(${x}.c) FROM ${t.name} ${x} WHERE ${x}.c < ${a}.c)`);
    });
    this.tag("subquery");
    return d.pick(options)();
  }

  /** WHERE の中身。索引で引ける条件を 1 つと、残りを 0〜2 個。 */
  where(t: Table, a: string, opts: { sub?: boolean } = {}): { sql: string; cols: string[] | null } {
    const d = this.d;
    const parts: Atom[] = [];
    // 0 を引いたときは、索引で引ける条件だけを持つ。
    const anchored = d.int(10) < 9;
    if (anchored) parts.push(this.anchor(t, a));
    const extras = d.int(anchored ? 3 : 2) + (anchored ? 0 : 1);
    for (let i = 0; i < extras; i++) {
      if (opts.sub !== false && d.maybe(35)) {
        const sub = this.subPredicate(t, a);
        if (sub) {
          parts.push({ sql: d.maybe(15) ? (this.tag("sub-in-or"), `(${this.weak(t, a).sql} OR ${sub})`) : sub, cols: null });
          continue;
        }
      }
      parts.push(this.weak(t, a));
    }
    if (!anchored) this.tag("unanchored");
    const cols = parts.every((p) => p.cols) ? [...new Set(parts.flatMap((p) => p.cols!))] : null;
    return { sql: parts.map((p) => p.sql).join(" AND "), cols };
  }

  selectList(t: Table, a: string, allowSub = true): string {
    const d = this.d;
    const key = t.pkCols.map((c) => `${a}.${c}`).join(", ");
    const kind = d.int(6);
    if (kind === 0) return `${key}, ${a}.c`;
    if (kind === 1) return `${a}.*`;
    if (kind === 2) return `${key}, ${a}.n, ${a}.v`;
    if (kind === 3) return `${a}.c`;
    if (kind === 4 && allowSub) {
      this.tag("sub-in-select");
      return `${key}, ${this.subValue(t, a)}`;
    }
    if (allowSub) {
      this.tag("sub-in-select");
      return `${key}, CASE WHEN ${this.subPredicate(t, a) ?? `${a}.v > 0`} THEN 'y' ELSE 'n' END`;
    }
    return `${key}, ${a}.w`;
  }

  /** ORDER BY と LIMIT。順は c か主キーで終わるので、必ず 1 つに決まる。 */
  tail(t: Table, a: string): { sql: string; ordered: boolean; limit: boolean } {
    const d = this.d;
    const key = t.pkCols.map((c) => `${a}.${c}`).join(", ");
    const limit = () => (d.maybe(30) ? ` LIMIT ${1 + d.int(5)} OFFSET ${1 + d.int(4)}` : ` LIMIT ${1 + d.int(6)}`);
    const kind = d.int(9);
    if (kind === 0) return { sql: "", ordered: false, limit: false };
    if (kind === 1) return { sql: ` ORDER BY ${a}.c`, ordered: true, limit: false };
    if (kind === 2) return { sql: ` ORDER BY ${a}.c DESC${limit()}`, ordered: true, limit: true };
    if (kind === 3) return { sql: ` ORDER BY ${a}.c${limit()}`, ordered: true, limit: true };
    if (kind === 4) return { sql: ` ORDER BY ${key}${limit()}`, ordered: true, limit: true };
    if (kind === 5) return { sql: ` ORDER BY ${key}`, ordered: true, limit: false };
    if (kind === 6) return { sql: ` ORDER BY ${a}.g, ${a}.c${d.maybe(50) ? " DESC" : ""}${limit()}`, ordered: true, limit: true };
    if (kind === 7) return { sql: ` ORDER BY ${a}.s, ${a}.c DESC`, ordered: true, limit: false };
    return { sql: ` ORDER BY ${t.pkCols.map((c) => `${a}.${c} DESC`).join(", ")}${limit()}`, ordered: true, limit: true };
  }

  single(): Stmt {
    const t = this.anyTable();
    const a = this.alias();
    this.tag("single");
    const list = this.selectList(t, a);
    const w = this.where(t, a);
    const tail = this.tail(t, a);
    return this.done(`SELECT ${list} FROM ${t.name} ${a} WHERE ${w.sql}${tail.sql}`, "select", tail.ordered, tail.limit && w.cols ? { whereCols: w.cols } : undefined);
  }

  /** 新しい順 (古い順) の先頭の数行。条件はないか、持ち主や親での等値だけ。 */
  latest(): Stmt {
    const d = this.d;
    const t = this.anyTable();
    const a = this.alias();
    this.tag("latest");
    const scopeCol = d.pick([null, null, "g", ...(t.parent ? ["p"] : [])]);
    const where = scopeCol ? ` WHERE ${a}.${scopeCol} = ${this.value(t, scopeCol)}` : "";
    const dir = d.pick([" DESC", ""]);
    const key = t.pkCols.map((c) => `${a}.${c}${dir}`).join(", ");
    const order = d.pick([`${a}.c${dir}`, `${a}.c${dir}, ${key}`]);
    const limit = d.maybe(30) ? ` LIMIT ${1 + d.int(5)} OFFSET ${1 + d.int(4)}` : ` LIMIT ${1 + d.int(8)}`;
    const sql = `SELECT ${this.selectList(t, a, false)} FROM ${t.name} ${a}${where} ORDER BY ${order}${limit}`;
    return this.done(sql, "select", true, { whereCols: scopeCol ? [scopeCol] : [] });
  }

  /** 先頭から次のページを読む形。`(c, id) > (?, ?)` を OR と AND で書く。 */
  paging(): Stmt {
    const d = this.d;
    const t = this.anyTable();
    const a = this.alias();
    this.tag("paging");
    const r = this.row(t);
    const key = t.pkCols.map((c) => `${a}.${c}`);
    const down = d.maybe(40);
    const op = down ? "<" : ">";
    const dir = down ? " DESC" : "";
    const scopeCol = d.maybe(50) ? "g" : t.parent && d.maybe(50) ? "p" : null;
    const scope = scopeCol ? `${a}.${scopeCol} = ${this.value(t, scopeCol)} AND ` : "";
    const form = d.int(3);
    const composite = form === 0 || key.length > 1;
    // 主キーだけ、c だけでのページ送りは、ふつうの範囲の条件になる。
    const cursor = composite
      ? `(${a}.c ${op} ${r.c} OR (${a}.c = ${r.c} AND ${key[0]} ${op} ${r[t.pkCols[0]!]}))`
      : form === 1
        ? `${key[0]} ${op} ${r.id}`
        : `${a}.c ${op} ${r.c}`;
    const order = !composite && form === 1 ? `${key[0]}${dir}` : `${a}.c${dir}, ${key.map((k) => k + dir).join(", ")}`;
    const sql = `SELECT ${this.selectList(t, a, false)} FROM ${t.name} ${a} WHERE ${scope}${cursor} ORDER BY ${order} LIMIT ${2 + d.int(6)}`;
    const scopeCols = scopeCol ? [scopeCol] : [];
    // OR で書いたカーソルは索引の条件にならず、行ごとに確かめる条件として残る。昇順なら、読み飛ばすのは熱い行だけで済む。
    const earlyStop = composite ? (down ? undefined : { whereCols: scopeCols, skipsHotOnly: true }) : { whereCols: [...scopeCols, form === 1 ? "id" : "c"] };
    return this.done(sql, "select", true, earlyStop);
  }

  /** 2〜4 表の結合。親子の関係をたどって表を足す。 */
  join(): Stmt {
    const d = this.d;
    this.tag("join");
    const first = this.anyTable();
    const used: { t: Table; a: string }[] = [{ t: first, a: this.alias() }];
    let from = `${first.name} ${used[0]!.a}`;
    const steps = 1 + d.int(3);
    let left = false;
    for (let i = 0; i < steps; i++) {
      const at = d.pick(used);
      const edges = [
        ...this.parents(at.t).map((e) => ({ t: e.table, on: (n: string) => `${n}.id = ${at.a}.${e.col}` })),
        ...this.children(at.t).map((e) => ({ t: e.table, on: (n: string) => `${n}.${e.col} = ${at.a}.id` })),
      ];
      if (edges.length === 0) break;
      const e = d.pick(edges);
      const n = this.alias();
      const outer = d.maybe(30);
      if (outer) {
        left = true;
        this.tag("left-join");
      }
      // 結合の条件に書く、内側の表だけの条件。
      const extra = d.maybe(20) ? ` AND ${this.weak(e.t, n).sql}` : "";
      from += ` ${outer ? "LEFT JOIN" : "JOIN"} ${e.t.name} ${n} ON ${e.on(n)}${extra}`;
      used.push({ t: e.t, a: n });
    }
    if (used.length === 1) return this.single();
    const w = this.where(first, used[0]!.a);
    const others = used.slice(1).filter(() => d.maybe(25)).map((u) => this.weak(u.t, u.a).sql);
    const list = used.map((u) => d.pick([`${u.a}.c`, `${u.a}.n`, `${u.a}.w`, `${u.a}.c, ${u.a}.v`])).join(", ");
    const all = used.map((u) => `${u.a}.c`).join(", ");
    const tail = d.pick(["", ` ORDER BY ${all}`, ` ORDER BY ${all} LIMIT ${1 + d.int(8)}`, ` ORDER BY ${used[0]!.a}.c DESC, ${used.slice(1).map((u) => `${u.a}.c`).join(", ")} LIMIT ${1 + d.int(8)}`]);
    // LEFT JOIN の外れた行は c が NULL になるが、外側の行ごとに 1 行なので順は決まる。
    void left;
    const sql = `SELECT ${list} FROM ${from} WHERE ${[w.sql, ...others].join(" AND ")}${tail}`;
    return this.done(sql, "select", tail !== "");
  }

  aggregate(): Stmt {
    const d = this.d;
    const t = this.anyTable();
    const a = this.alias();
    const w = this.where(t, a);
    const kind = d.int(7);
    if (kind === 0) {
      this.tag("count");
      return this.done(`SELECT count(*) FROM ${t.name} ${a} WHERE ${w.sql}`, "select", true);
    }
    if (kind === 1) {
      // 1 つの min / max。索引の端の 1 行で答えられる。
      this.tag("minmax");
      const scope = d.pick<Atom | null>([null, { sql: `${a}.g = ${this.value(t, "g")}`, cols: ["g"] }, ...(t.parent ? [{ sql: `${a}.p = ${this.value(t, "p")}`, cols: ["p"] }] : [])]);
      const col = d.pick(["c", t.pkCols[t.pkCols.length - 1]!]);
      const sql = `SELECT ${d.pick(["max", "min"])}(${a}.${col}) FROM ${t.name} ${a}${scope ? ` WHERE ${scope.sql}` : ""}`;
      return this.done(sql, "select", true, { whereCols: scope?.cols ?? [], minmax: col });
    }
    if (kind === 2) {
      this.tag("group");
      const col = d.pick(["g", "s", ...(t.parent ? ["p"] : [])]);
      const having = d.maybe(25) ? ` HAVING count(*) > 1` : "";
      return this.done(`SELECT ${a}.${col}, count(*), max(${a}.c) FROM ${t.name} ${a} WHERE ${w.sql} GROUP BY ${a}.${col}${having} ORDER BY ${a}.${col}`, "select", false);
    }
    if (kind === 3) {
      this.tag("distinct");
      return this.done(`SELECT DISTINCT ${a}.${d.pick(["s", "g", "s, " + a + ".g"])} FROM ${t.name} ${a} WHERE ${w.sql}`, "select", false);
    }
    if (kind === 4) {
      this.tag("count");
      return this.done(`SELECT count(*), sum(${a}.c), min(${a}.c), count(${a}.s) FROM ${t.name} ${a} WHERE ${w.sql}`, "select", true);
    }
    // 親ごとの子の数。
    const ch = this.children(t);
    if (ch.length > 0) {
      this.tag("group-join");
      const e = d.pick(ch);
      const b = this.alias();
      const outer = d.maybe(60) ? "LEFT JOIN" : "JOIN";
      return this.done(
        `SELECT ${a}.id, ${a}.n, count(${b}.c), max(${b}.c) FROM ${t.name} ${a} ${outer} ${e.table.name} ${b} ON ${b}.${e.col} = ${a}.id WHERE ${w.sql} GROUP BY ${a}.id, ${a}.n ORDER BY ${a}.id`,
        "select",
        true,
      );
    }
    this.tag("exists-top");
    return this.done(`SELECT EXISTS (SELECT 1 FROM ${t.name} ${a} WHERE ${w.sql})`, "select", true);
  }

  compound(): Stmt {
    const d = this.d;
    this.tag("union");
    const t = this.anyTable();
    const u = d.maybe(40) ? this.anyTable() : t;
    const a = this.alias();
    const b = this.alias();
    const cols = (x: string) => `${x}.c, ${x}.w`;
    const op = d.pick(["UNION ALL", "UNION", "UNION ALL"]);
    const tail = d.pick(["", " ORDER BY 1", " ORDER BY 1 DESC LIMIT 4"]);
    const sql = `SELECT ${cols(a)} FROM ${t.name} ${a} WHERE ${this.where(t, a, { sub: false }).sql} ${op} SELECT ${cols(b)} FROM ${u.name} ${b} WHERE ${this.where(u, b, { sub: false }).sql}${tail}`;
    // 2 つの表の c は重なるので、UNION ALL の順は決まらないことがある。
    return this.done(sql, "select", false);
  }

  /** ビューを、導出表か CTE として書いたもの。 */
  derived(): Stmt {
    const d = this.d;
    const t = this.anyTable();
    const a = this.alias();
    const kind = d.int(5);
    const cte = d.maybe(50);
    this.tag(cte ? "cte" : "derived");
    const wrap = (body: string, rest: (v: string) => string) => (cte ? `WITH v AS (${body}) ${rest("v")}` : rest(`(${body}) v`));
    const cols = columnsOf(t).map((c) => `${a}.${c}`).join(", ");
    if (kind === 0) {
      const w = this.where(t, a, { sub: false });
      return this.done(wrap(`SELECT ${cols} FROM ${t.name} ${a} WHERE ${w.sql}`, (v) => `SELECT v.c, v.n FROM ${v} WHERE v.v IS NOT NULL ORDER BY v.c`), "select", true);
    }
    if (kind === 1) {
      // 条件はビューの外に書く。
      const w = this.where(t, "v", { sub: false });
      return this.done(wrap(`SELECT ${cols} FROM ${t.name} ${a} WHERE ${a}.s IS NOT NULL`, (v) => `SELECT v.c, v.w FROM ${v} WHERE ${w.sql} ORDER BY v.c`), "select", true);
    }
    const par = this.parents(t);
    if (kind === 2 && par.length > 0) {
      const e = d.pick(par);
      const b = this.alias();
      const w = this.where(t, a, { sub: false });
      return this.done(
        wrap(`SELECT ${cols} FROM ${t.name} ${a} WHERE ${w.sql}`, (v) => `SELECT v.c, ${b}.n FROM ${v} JOIN ${e.table.name} ${b} ON ${b}.id = v.${e.col} ORDER BY v.c`),
        "select",
        true,
      );
    }
    const ch = this.children(t);
    if (ch.length > 0) {
      // 子を親ごとに集計したビューを、絞った親に結合する。
      this.tag("derived-agg");
      const e = d.pick(ch);
      const x = this.alias();
      const inner = `SELECT ${x}.${e.col} AS pid, count(*) AS cnt, max(${x}.c) AS last FROM ${e.table.name} ${x}${kind === 3 ? ` WHERE ${x}.${e.col} IN (${this.values(e.table, e.col, 3)})` : ""} GROUP BY ${x}.${e.col}`;
      const w = this.where(t, a, { sub: false });
      const outer = d.maybe(50) ? "LEFT JOIN" : "JOIN";
      return this.done(wrap(inner, (v) => `SELECT ${a}.id, v.cnt, v.last FROM ${t.name} ${a} ${outer} ${v} ON v.pid = ${a}.id WHERE ${w.sql} ORDER BY ${a}.id`), "select", true);
    }
    const w = this.where(t, a, { sub: false });
    return this.done(wrap(`SELECT ${a}.g AS g, count(*) AS cnt FROM ${t.name} ${a} WHERE ${w.sql} GROUP BY ${a}.g`, (v) => `SELECT v.g, v.cnt FROM ${v} WHERE v.cnt > 0 ORDER BY v.g`), "select", false);
  }

  /** 副問い合わせを ORDER BY・HAVING・結合の条件に書いたもの。 */
  subAnywhere(): Stmt {
    const d = this.d;
    const t = this.anyTable();
    const a = this.alias();
    const w = this.where(t, a, { sub: false });
    const key = t.pkCols.map((c) => `${a}.${c}`).join(", ");
    const kind = d.int(4);
    if (kind === 0) {
      this.tag("sub-in-order");
      return this.done(`SELECT ${key} FROM ${t.name} ${a} WHERE ${w.sql} ORDER BY ${this.subValue(t, a)}, ${a}.c`, "select", true);
    }
    if (kind === 1) {
      this.tag("sub-in-select");
      return this.done(`SELECT ${key}, ${this.subValue(t, a)}, ${this.subValue(t, a)} FROM ${t.name} ${a} WHERE ${w.sql} ORDER BY ${a}.c`, "select", true);
    }
    if (kind === 2) {
      this.tag("sub-in-having");
      const x = this.alias();
      return this.done(`SELECT ${a}.g, count(*) FROM ${t.name} ${a} WHERE ${w.sql} GROUP BY ${a}.g HAVING max(${a}.c) >= (SELECT min(${x}.c) FROM ${t.name} ${x} WHERE ${x}.g = ${a}.g)`, "select", false);
    }
    this.tag("sub-in-where");
    const sub = this.subPredicate(t, a) ?? `${a}.v > 0`;
    return this.done(`SELECT ${key}, ${a}.c FROM ${t.name} ${a} WHERE ${w.sql} AND ${sub} ORDER BY ${a}.c`, "select", true);
  }

  update(): Stmt {
    const d = this.d;
    const t = this.anyTable();
    this.tag("update");
    const w = this.where(t, t.name);
    const set = d.pick([
      () => `v = 7`,
      () => `w = w || 'u'`,
      () => `s = ${d.pick(["'b'", "'a'", "NULL"])}`,
      () => `g = ${this.value(t, "g")}, w = 'm'`,
      () => (this.tag("sub-in-set"), `v = ${this.subValue(t, t.name)}`),
    ])();
    const returning = d.pick(["", "", ` RETURNING ${t.pkCols.join(", ")}`, " RETURNING *"]);
    return this.done(`UPDATE ${t.name} SET ${set} WHERE ${w.sql}${returning}`, "update", false);
  }

  delete(): Stmt {
    const t = this.anyTable();
    this.tag("delete");
    const w = this.where(t, t.name);
    return this.done(`DELETE FROM ${t.name} WHERE ${w.sql}${this.d.pick(["", "", ` RETURNING ${t.pkCols.join(", ")}`])}`, "delete", false);
  }

  /** まだない鍵。文ごとに違い、詰め物とも重ならない。 */
  freshKey(t: Table, k: number): Row {
    // 整数の鍵は詰め物より上に置く。詰め物の鍵は 1000 から続くので、下に置くと文の番号が大きくなったときに重なる。
    const n = 500_000 + this.serial * 10 + k;
    if (t.pkCols.length === 1)
      return { id: t.keyKind === "int" ? String(n) : quote(`m${pad(n, 7)}`), ...(t.parent ? { p: this.value(t, "p") } : {}) };
    if (t.parent2)
      return { p: this.row(tableOf(this.schema, t.parent!)).id!, q: keyKindOf(this.schema, t.parent2) === "int" ? String(n + 500) : quote(`m${pad(n, 7)}`) };
    return { p: this.value(t, "p"), k: String(n) };
  }

  insert(): Stmt {
    const d = this.d;
    const t = this.anyTable();
    const cols = columnsOf(t);
    const n = 200 + this.serial * 10;
    const rowSql = (r: Row) => `(${cols.map((c) => r[c]).join(", ")})`;
    const rest = (k: number): Row => ({ g: this.value(t, "g"), s: d.pick(["'a'", "'b'", "NULL"]), n: quote(`new${n + k}`), c: String(500 + n + k), v: d.pick(["1", "NULL", "'t'"]), w: "'i'" });
    const kind = d.int(6);
    if (kind === 0) {
      this.tag("insert");
      const rows = Array.from({ length: 1 + d.int(3) }, (_, k) => rowSql({ ...this.freshKey(t, k), ...rest(k) }));
      return this.done(`INSERT INTO ${t.name} (${cols.join(", ")}) VALUES ${rows.join(", ")}`, "insert", false);
    }
    if (kind === 1 || kind === 2) {
      // 主キーが既にある行とぶつかる UPSERT と、ぶつからない UPSERT。
      this.tag("upsert");
      const hit = d.maybe(60);
      const old = this.row(t);
      const key: Row = hit ? Object.fromEntries(Object.entries(old).filter(([c]) => t.pkCols.includes(c) || c === "p")) : this.freshKey(t, 0);
      const action = d.pick([`DO UPDATE SET v = excluded.v, w = ${t.name}.w || 'x'`, "DO NOTHING", `DO UPDATE SET c = ${t.name}.c, s = excluded.s WHERE ${t.name}.v IS NOT NULL`]);
      const r = { ...rest(0), ...key };
      return this.done(`INSERT INTO ${t.name} (${cols.join(", ")}) VALUES ${rowSql(r)} ON CONFLICT (${t.pkCols.join(", ")}) ${action}`, "insert", false);
    }
    if (kind === 3 && t.uniqueN !== "no") {
      // 一意な列でぶつかる UPSERT。
      this.tag("upsert");
      const r = { ...rest(0), ...this.freshKey(t, 0), n: d.maybe(60) ? this.value(t, "n") : quote(`new${n}`) };
      return this.done(`INSERT INTO ${t.name} (${cols.join(", ")}) VALUES ${rowSql(r)} ON CONFLICT (n) DO UPDATE SET w = excluded.w`, "insert", false);
    }
    if (kind === 4) {
      this.tag("insert-or");
      const old = this.row(t);
      const key: Row = d.maybe(50) ? Object.fromEntries(Object.entries(old).filter(([c]) => t.pkCols.includes(c) || c === "p")) : this.freshKey(t, 0);
      return this.done(`INSERT OR ${d.pick(["IGNORE", "REPLACE"])} INTO ${t.name} (${cols.join(", ")}) VALUES ${rowSql({ ...rest(0), ...key })}`, "insert", false);
    }
    // INSERT ... SELECT。選んだ行を、鍵をずらして同じ表へ写す。
    this.tag("insert-select");
    const a = this.alias();
    const base = (this.serial + 1) * 1_000_000;
    const shift = (col: string, kindOf: KeyKind | "num") => (kindOf === "int" || kindOf === "num" ? `${a}.${col} + ${base}` : `'c${this.serial}-' || ${a}.${col}`);
    const exprs = cols.map((c) => {
      if (c === "id") return shift("id", t.keyKind);
      if (c === "k") return shift("k", "num");
      if (c === "q") return shift("q", keyKindOf(this.schema, t.parent2!));
      if (c === "n") return `'c${this.serial}-' || ${a}.n`;
      if (c === "c") return `${a}.c + ${base}`;
      return `${a}.${c}`;
    });
    const w = this.where(t, a);
    return this.done(`INSERT INTO ${t.name} (${cols.join(", ")}) SELECT ${exprs.join(", ")} FROM ${t.name} ${a} WHERE ${w.sql}`, "insert", false);
  }

  /**
   * 外側の行ごとの値 (相関スカラー副問い合わせ) を、どの行を返すかが決まっていない導出表の上で求める文。
   *
   * 導出表を 2 度評価する書換え (鍵を取り出す側と、値を結び付ける側) は、2 度が違う行を選ぶと、値が別の行のものになる。
   * SQLite と行を比べても見つからない (SQLite の行も決まっていない) ので、返した行ごとに、その行の鍵から値を求め直して比べる。
   */
  perRow(): Stmt {
    const d = this.d;
    this.tag("per-row");
    const t = this.anyTable();
    const [a, b, x] = [this.alias(), this.alias(), this.alias()];
    const single = t.pkCols.length === 1;
    // 外側の行の鍵の列と、それで決まる値。
    const subs: { key: string; sql: string }[] = [
      { key: "g", sql: `SELECT count(*) FROM ${t.name} ${b} WHERE ${b}.g = ${a}.g` },
      { key: "g", sql: `SELECT max(${b}.c) FROM ${t.name} ${b} WHERE ${b}.g = ${a}.g AND ${b}.v IS NOT NULL` },
      { key: "c", sql: `SELECT count(*) FROM ${t.name} ${b} WHERE ${b}.c = ${a}.c` },
      ...(single ? this.children(t).flatMap((e) => [
        { key: "id", sql: `SELECT count(*) FROM ${e.table.name} ${b} WHERE ${b}.${e.col} = ${a}.id` },
        { key: "id", sql: `SELECT max(${b}.c) FROM ${e.table.name} ${b} WHERE ${b}.${e.col} = ${a}.id` },
      ]) : []),
      ...(single ? this.parents(t).map((e) => ({ key: e.col, sql: `SELECT min(${b}.c) FROM ${e.table.name} ${b} WHERE ${b}.id = ${a}.${e.col}` })) : []),
    ];
    const sub = d.pick(subs);
    // 行ごとの評価に残る 8 行を超える行数にする。
    const n = 9 + d.int(24);
    const where = d.pick(["", "", ` WHERE ${x}.c >= 0`, ` WHERE ${x}.v IS NOT NULL`, ` WHERE ${x}.g IN (1, 2, 3)`]);
    const from = d.pick([
      // 順のない LIMIT。
      () => `SELECT ${x}.* FROM ${t.name} ${x}${where} LIMIT ${n}`,
      () => `SELECT ${x}.* FROM ${t.name} ${x}${where} LIMIT ${n} OFFSET ${d.int(40)}`,
      // 同じ順位の行がある ORDER BY ... LIMIT。
      () => `SELECT ${x}.* FROM ${t.name} ${x}${where} ORDER BY ${x}.${d.pick(["g", "s", "g DESC", "s DESC"])} LIMIT ${n}`,
      () => `SELECT ${x}.* FROM ${t.name} ${x}${where} ORDER BY ${x}.g LIMIT ${n} OFFSET ${d.int(20)}`,
      // 同じ順位の行に、番号を振る。
      () => `SELECT * FROM (SELECT ${x}.*, row_number() OVER (PARTITION BY ${x}.c % 8 ORDER BY ${x}.g) AS r FROM ${t.name} ${x}${where}) WHERE r <= 3`,
      // 集約の外の列 (群のどの行の値かが決まっていない)。
      () => `SELECT ${x}.${sub.key}, count(*) AS cnt FROM ${t.name} ${x}${where} GROUP BY ${x}.c % ${12 + d.int(20)}`,
    ])();
    // 外側は、鍵のほかの列も読む。鍵を取り出す側は鍵の列だけに刈られるので、2 つの側で読み方 (索引) が分かれる。
    const others = /GROUP BY/.test(from) ? `${a}.cnt` : d.pick([`${a}.w, ${a}.n`, `${a}.v`, `${a}.s, ${a}.c, ${a}.w`]);
    const sql = `SELECT ${a}.${sub.key}, ${others}, (${sub.sql}) FROM (${from}) ${a}`;
    const check = `SELECT (${sub.sql}) FROM ${t.name} ${a} WHERE ${a}.${sub.key} IS ?1 LIMIT 1`;
    return { ...this.done(sql, "select", false), perRow: { check } };
  }

  /**
   * どの行を返すかが決まっていない CTE を、1 つの文の何か所かで読む。SQLite は 2 度以上読まれる CTE を 1 度だけ評価するので、
   * どの参照も同じ行を見る: v の行は、v の中に自分と同じ鍵の行を持ち、鍵で自分と結合すれば 1 行ずつになる。
   * 参照ごとに評価すると、読む列が違う参照は別の索引を読み、違う行を選ぶ。
   */
  cteTwice(): Stmt {
    const d = this.d;
    this.tag("cte-twice");
    const t = this.anyTable();
    const [x, y, z] = [this.alias(), this.alias(), this.alias()];
    const n = 5 + d.int(28);
    const where = d.pick(["", "", ` WHERE ${z}.c >= 0`, ` WHERE ${z}.v IS NOT NULL`]);
    // 中身の中で終わる相関 (CTE の外には届かない)。行ごとの件数を付けた 1 ページ、子を持つ行だけの 1 ページ。
    const inner = this.alias();
    const counted = `(SELECT count(*) FROM ${t.name} ${inner} WHERE ${inner}.g = ${z}.g) AS cnt`;
    const having = `EXISTS (SELECT 1 FROM ${t.name} ${inner} WHERE ${inner}.c = ${z}.c)`;
    // COLS は中身の選択リスト、EXTRA は、どの参照も読まない列 (行ごとの件数)。
    const [COLS, EXTRA] = ["\u0001", "\u0002"];
    const body = d.pick([
      () => `SELECT ${COLS} FROM ${t.name} ${z}${where} LIMIT ${n}`,
      () => `SELECT ${COLS} FROM ${t.name} ${z}${where} LIMIT ${n} OFFSET ${d.int(40)}`,
      () => `SELECT ${COLS} FROM ${t.name} ${z}${where} ORDER BY ${z}.${d.pick(["g", "s DESC"])} LIMIT ${n}`,
      // 並べ替えが行を 1 つの順に決めない結合の上の LIMIT。
      () => `SELECT ${COLS} FROM ${t.name} ${z} JOIN (SELECT 1 AS one) o ON o.one = 1${where} ORDER BY ${z}.g LIMIT ${n}`,
      () => `SELECT ${COLS}${EXTRA} FROM ${t.name} ${z}${where} LIMIT ${n}`,
      () => `SELECT ${COLS} FROM ${t.name} ${z} WHERE ${having} LIMIT ${n}`,
      // 乱数の順。相関副問い合わせがあっても、1 度だけ評価する。
      () => `SELECT ${COLS}${EXTRA} FROM ${t.name} ${z} ORDER BY random() LIMIT ${n}`,
      () => `SELECT ${COLS} FROM ${t.name} ${z} WHERE ${having} ORDER BY random() LIMIT ${n}`,
      // 同じ順位の行に番号を振る窓関数。
      () => `SELECT * FROM (SELECT ${COLS}, row_number() OVER (PARTITION BY ${z}.c % 8 ORDER BY ${z}.g) AS r FROM ${t.name} ${z}${where}) WHERE r <= 2`,
      () => `SELECT * FROM (SELECT ${COLS}, row_number() OVER (ORDER BY ${z}.s) AS r FROM ${t.name} ${z}${where}) WHERE r <= ${n}`,
    ])();
    const same = t.pkCols.map((c) => `${y}.${c} = ${x}.${c}`).join(" AND ");
    // 片方の参照だけが、鍵のほかの列を読む (2 つの参照で、読む列が分かれる)。
    const reads = `length(coalesce(${x}.w, '')) + length(coalesce(${x}.n, '')) >= 0`;
    const statement = (cols: string, extra: string) =>
      `WITH v AS (${body.replace(COLS, cols).replace(EXTRA, extra)}) SELECT (SELECT count(*) FROM v), ` +
      `(SELECT count(*) FROM v ${x} WHERE ${reads} AND EXISTS (SELECT 1 FROM v ${y} WHERE ${same})), ` +
      `(SELECT count(*) FROM v ${x} JOIN v ${y} ON ${same} WHERE ${reads})`;
    const sql = statement(`${z}.*`, `, ${counted}`);
    const narrow = statement([...new Set([...t.pkCols, "w", "n"])].map((c) => `${z}.${c}`).join(", "), "");
    return { ...this.done(sql, "select", false), sameColumns: { narrow: this.done(narrow, "select", false).sql } };
  }

  /**
   * 外側の行に依らない副問い合わせの中に、その副問い合わせ自身の行への相関副問い合わせを入れる (「組ごとの最新」を IN で
   * 使う形など)。外側は熱い行の全部で、副問い合わせは外側の行に依らない。
   */
  nestedOnce(): Stmt {
    const d = this.d;
    this.tag("nested-once");
    const t = this.anyTable();
    const [a, b, e] = [this.alias(), this.alias(), this.alias()];
    const hot = (x: string) => `${x}.c < 200`;
    // b の行への相関。b の組 (g) の中で c が最大の行、同じ組に自分より後の行がある行、同じ組の行の数。
    const latest = `${b}.c = (SELECT max(${e}.c) FROM ${t.name} ${e} WHERE ${hot(e)} AND ${e}.g = ${b}.g)`;
    const later = `EXISTS (SELECT 1 FROM ${t.name} ${e} WHERE ${hot(e)} AND ${e}.g = ${b}.g AND ${e}.c > ${b}.c)`;
    const many = `(SELECT count(*) FROM ${t.name} ${e} WHERE ${hot(e)} AND ${e}.g = ${b}.g) >= ${1 + d.int(3)}`;
    const inside = d.pick([latest, later, many]);
    const from = `FROM ${t.name} ${b} WHERE ${hot(b)} AND ${inside}`;
    const cols = `${t.pkCols.map((c) => `${a}.${c}`).join(", ")}, ${a}.w`;
    const [inner, use] = d.pick<() => [string, (sub: string) => string]>([
      // 選択リストの値。
      () => [`SELECT count(*) ${from}`, (sub) => `SELECT ${cols}, ${sub} FROM ${t.name} ${a} WHERE ${hot(a)}`],
      // WHERE の比較の相手。
      () => [`SELECT min(${b}.c) ${from}`, (sub) => `SELECT ${cols} FROM ${t.name} ${a} WHERE ${hot(a)} AND ${a}.c >= ${sub}`],
      () => [`SELECT ${b}.c ${from}`, (sub) => `SELECT ${cols} FROM ${t.name} ${a} WHERE ${hot(a)} AND ${a}.c IN ${sub}`],
      () => [`SELECT ${b}.g ${from}`, (sub) => `SELECT ${cols} FROM ${t.name} ${a} WHERE ${hot(a)} AND ${a}.g NOT IN ${sub}`],
      () => [`SELECT 1 ${from}`, (sub) => `SELECT ${cols} FROM ${t.name} ${a} WHERE ${hot(a)} AND EXISTS ${sub}`],
    ])();
    const outer = `SELECT ${cols} FROM ${t.name} ${a} WHERE ${hot(a)}`;
    return { ...this.done(use(`(${inner})`), "select", false), once: { outer, inner } };
  }

  /**
   * 主キーの順に読んで、ほかの列の条件に当たる行を n 件取る (Stmt.keyOrder)。SQLite は鍵の順に行を調べ、n 件当たったら止まる。
   * 条件は索引の付かない式にする (SQLite が条件の索引で読んで並べ替える計画にしないため)。
   */
  orderedFilter(): Stmt {
    const d = this.d;
    this.tag("ordered-filter");
    const t = this.anyTable();
    const a = this.alias();
    const density = d.pick(["dense", "thin", "none"] as const);
    // 詰め物の行: w は 'f'、v は 0〜4、c は 100000 + 3i。熱い行の w は 'w…'。
    const cond = {
      dense: () => d.pick([`${a}.w = 'f'`, `length(${a}.w) = 1`, `${a}.v + 0 < 3`, `${a}.v % 2 = 0`]),
      thin: () => d.pick([`${a}.c % 100 = 0`, `${a}.c % 50 = 0`]),
      none: () => d.pick([`${a}.w = 'nope'`, `length(${a}.w) > 9`]),
    }[density]();
    const first = t.pkCols[0]!;
    // 続きの位置。熱い行の鍵より後ろには、詰め物の行が全部ある。
    const from = d.pick([null, null, `${a}.${first} > ${this.value(t, first)}`, `${a}.${first} >= ${this.value(t, first)}`]);
    const desc = d.maybe(30);
    const order = t.pkCols.map((c) => `${a}.${c}${desc ? " DESC" : ""}`).join(", ");
    const limit = 1 + d.int(8);
    const offset = d.maybe(25) ? 1 + d.int(5) : 0;
    const tail = ` ORDER BY ${order} LIMIT ${limit}${offset ? ` OFFSET ${offset}` : ""}`;
    const list = `${t.pkCols.map((c) => `${a}.${c}`).join(", ")}, ${a}.w, ${a}.c`;
    const statement = (c: string) => `SELECT ${list} FROM ${t.name} ${a} WHERE ${[from, c].filter(Boolean).join(" AND ")}${tail}`;
    const rate = { dense: 0.5, thin: 0.01, none: 0 }[density];
    const rowKey = t.withoutRowid || (t.pkCols.length === 1 && t.keyKind === "int" && !t.plainIntPk);
    return { ...this.done(statement(cond), "select", true), keyOrder: { counted: statement(`tick(${cond})`), density, rate, need: limit + offset, whole: !from && !rowKey } };
  }

  /**
   * 主キーの範囲と、索引の列の範囲の両方を持つ文 (カーソルでのページ送り)。SQLite は主キーの範囲で読む。
   *   WHERE id > ? AND deleted_at IS NULL AND c > ? ORDER BY id LIMIT n
   *   WHERE id > ? AND id <= ? AND deleted_at IS NULL AND c > ?
   * 索引が部分索引なら、その条件も書く (条件が含意されて、索引が読み方の候補になる)。
   */
  keyRange(): Stmt {
    const d = this.d;
    this.tag("key-range");
    const t = this.anyTable();
    const a = this.alias();
    const first = t.pkCols[0]!;
    // 範囲を掛ける列を先頭に持つ索引。部分索引があれば、たいていそれを選ぶ。
    const usable = t.indexes.filter((ix) => ix.cols[0] !== first && ["c", "g", "n"].includes(ix.cols[0]!));
    const partial = usable.filter((ix) => ix.where);
    const ix = partial.length > 0 && d.maybe(75) ? d.pick(partial) : usable.length > 0 ? d.pick(usable) : undefined;
    const col = ix?.cols[0] ?? "c";
    // 詰め物の行の多くに当たる条件か (カーソルの形は、当たる行が続かなければ SQLite も表を読み進める)。
    const implied = ix?.where === "v IS NOT NULL" ? d.pick(["v IS NOT NULL", "v > 0"]) : ix?.where;
    const dense = col !== "n" && (!implied || implied.startsWith("v ") || (implied.startsWith("s ") ? t.dense.s : t.dense.g));
    const other = col === "c" ? `${a}.c ${d.pick([">", ">="])} ${this.value(t, "c")}` : col === "g" ? `${a}.g >= 1` : `${a}.n >= ${this.value(t, "n")}`;
    const rest = [implied ? `${a}.${implied}` : null, other].filter(Boolean).join(" AND ");
    const [x, y] = [this.value(t, first), this.value(t, first)].sort((p, q) => (/^-?\d+$/.test(p) ? Number(p) - Number(q) : p < q ? -1 : 1));
    const list = this.selectList(t, a, false);
    if (dense && d.maybe(50)) {
      const desc = d.maybe(30);
      const order = t.pkCols.map((c) => `${a}.${c}${desc ? " DESC" : ""}`).join(", ");
      const sql = `SELECT ${list} FROM ${t.name} ${a} WHERE ${a}.${first} ${desc ? "<" : ">"} ${desc ? y : x} AND ${rest} ORDER BY ${order} LIMIT ${2 + d.int(6)}`;
      // 降順のカーソルは、熱い行 (鍵の小さい側) だけを読む。昇順は、主キーの順に読んで LIMIT で止まる。
      return this.done(sql, "select", true, { whereCols: [first === "id" ? "id" : first] });
    }
    const range = d.pick([`${a}.${first} BETWEEN ${x} AND ${y}`, `${a}.${first} >= ${x} AND ${a}.${first} < ${y}`, `${a}.${first} > ${x} AND ${a}.${first} <= ${y}`]);
    return this.done(`SELECT ${list} FROM ${t.name} ${a} WHERE ${range} AND ${rest}`, "select", false);
  }

  /**
   * 同じ形の副問い合わせを UPDATE の SET に置く。副問い合わせは書き換える表そのものを読むが、行に依らないので、SQLite は
   * 書き換える前に 1 度だけ評価する。行ごとに評価すると、前の行の書込が見えて、行によって違う値になる。
   */
  nestedOnceUpdate(): Stmt {
    const d = this.d;
    this.tag("nested-once");
    this.tag("update");
    const t = this.anyTable();
    const [b, e] = [this.alias(), this.alias()];
    const hot = (x: string) => `${x}.c < 200`;
    const inside = d.pick([
      `${b}.c = (SELECT max(${e}.c) FROM ${t.name} ${e} WHERE ${hot(e)} AND ${e}.g = ${b}.g AND ${e}.v IS NOT NULL)`,
      `EXISTS (SELECT 1 FROM ${t.name} ${e} WHERE ${hot(e)} AND ${e}.g = ${b}.g AND ${e}.c > ${b}.c AND ${e}.v IS NOT NULL)`,
    ]);
    const value = d.pick([`count(*)`, `count(${b}.v)`, `coalesce(sum(${b}.v), 0)`]);
    const sub = `(SELECT ${value} FROM ${t.name} ${b} WHERE ${hot(b)} AND ${b}.v IS NOT NULL AND ${inside})`;
    const set = d.pick([`v = ${sub}`, `v = coalesce(v, 0) + ${sub}`, `v = CASE WHEN ${sub} > ${d.int(4)} THEN NULL ELSE ${sub} END`]);
    return this.done(`UPDATE ${t.name} SET ${set} WHERE c < 200`, "update", false);
  }

  done(text: string, kind: Stmt["kind"], ordered: boolean, earlyStop?: Stmt["earlyStop"]): Stmt {
    // 手元の SQLite (3.51 系) は、WHERE の EXISTS を結合に直すとき OFFSET を読み飛ばさない誤りがある。その組合せは作らない。
    const sql = / EXISTS \(/.test(text) ? text.replace(/ OFFSET \d+$/, "") : text;
    const withoutRange = this.ranges.reduce((s, range) => s.split(range).join("1"), sql);
    return { sql, kind, ordered, ...(earlyStop ? { earlyStop } : {}), ...(withoutRange !== sql ? { withoutRange } : {}), tags: [...this.tags].sort(), draws: [...this.d.used] };
  }
}

/** 返す行が決まっていない導出表の上の、行ごとの値の文 (Stmt.perRow)。ほかの文とは別に作る (乱数の列を混ぜない)。 */
export function generatePerRowStatement(d: Draws, schema: Schema, serial: number): Stmt {
  return new Gen(d, schema, serial).perRow();
}

/** どの行を返すかが決まっていない CTE を、何か所かで読む文 (Stmt.sameColumns)。 */
export function generateCteTwiceStatement(d: Draws, schema: Schema, serial: number): Stmt {
  return new Gen(d, schema, serial).cteTwice();
}

/** 外側の行に依らない副問い合わせの中に、相関副問い合わせを持つ文 (Stmt.once)。 */
export function generateNestedOnceStatement(d: Draws, schema: Schema, serial: number): Stmt {
  return new Gen(d, schema, serial).nestedOnce();
}

/** 主キーの順に読んで、ほかの列の条件に当たる行を n 件取る文 (Stmt.keyOrder)。 */
export function generateOrderedFilterStatement(d: Draws, schema: Schema, serial: number): Stmt {
  return new Gen(d, schema, serial).orderedFilter();
}

/** 主キーの範囲と、索引の列の範囲の両方を持つ文 (tags の key-range)。 */
export function generateKeyRangeStatement(d: Draws, schema: Schema, serial: number): Stmt {
  return new Gen(d, schema, serial).keyRange();
}

/** 同じ副問い合わせを SET に持ち、副問い合わせの読む表を書き換える UPDATE。 */
export function generateNestedOnceUpdate(d: Draws, schema: Schema, serial: number): Stmt {
  return new Gen(d, schema, serial).nestedOnceUpdate();
}

/** 文を 1 つ作る。serial は、新しく入れる行の鍵を文ごとに変えるための番号。 */
export function generateStatement(d: Draws, schema: Schema, serial: number): Stmt {
  const g = new Gen(d, schema, serial);
  // 0 がいちばん単純な形 (1 表の SELECT)。
  const form = d.int(22);
  if (form >= 20) return g.latest();
  if (form < 4) return g.single();
  if (form < 8) return g.join();
  if (form < 10) return g.aggregate();
  if (form < 11) return g.paging();
  if (form < 12) return g.compound();
  if (form < 14) return g.derived();
  if (form < 16) return g.subAnywhere();
  if (form < 18) return g.update();
  if (form < 19) return g.delete();
  return g.insert();
}
