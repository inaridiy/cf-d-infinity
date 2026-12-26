// 不変条件: 計画を書き換えて、値を比べる場所を変えても、どの値とどの値が等しいかは変わらない。
//
// SQL の `=` は、両辺の親和性と照合で決まる。索引の区間・重複の除去・準結合の鍵は、どれも「同じ値か」を別の場所で決め直すので、
// 元の比較と違う親和性や照合を使うと、行を落とすか余らせる。ここでは、列・主キー・索引・式索引・副問い合わせの親和性と照合を
// わざとずらした表に、値を比べる文を流し、SQLite の答えと比べる。
//
// DISTINCT・UNION・GROUP BY は、等しいとみなした値のうち、どれか 1 つを残す。どれが残るかは読む順で決まり、D∞ の順は SQLite と
// 違う。そこで、答えが違うときは、副問い合わせの表 u の行の並びを変えた全ての SQLite の答えを作り、そのどれかと同じなら認める。
// 左辺が誤りになりうる IN には、行の無い副問い合わせも置く: SQLite は、右が空でも左辺を評価して、誤りを出す。
// seed は CMP_SEEDS=1,2,... で差し替えられる。

import { expect, it } from "vitest";
import { compareStrictResults, SqliteOracle, type OracleResult } from "./oracle/sqlite-oracle";
import { DiffWorld, show } from "./sim/diff-world";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.CMP_SEEDS?.split(",").map(Number) ?? Array.from({ length: 40 }, (_, i) => i + 1);
const QUERIES = 100;
// 親和性か照合が違えば、等しくも違ってもなる値の組。1 つの seed は、1 つの組と、その外の値を少しだけ使う。
const FAMILIES = [
  ["1", "1.0", "'1'", "'01'", "'1.0'"],
  ["'a'", "'A'", "'a '", "'A '", "x'61'"],
  ["1", "'1'", "'01'", "'a'", "'A'"],
];
const OTHERS = ["NULL", "0", "2", "'b'", "''"];
const COLLATIONS = ["BINARY", "NOCASE", "RTRIM"];

class Gen {
  private readonly family: readonly string[];
  /** 索引に使った式。条件も、同じ式を同じ割合で使う。 */
  private readonly indexed: string[] = [];
  /** t の索引の先頭の式。等値で比べれば、その索引で読める。 */
  private readonly leading: string[] = [];
  constructor(private readonly rng: SeededRng) {
    this.family = this.pick(FAMILIES);
  }
  int = (n: number) => Math.floor(this.rng.nextFloat() * n);
  pick = <T>(xs: readonly T[]): T => xs[this.int(xs.length)]!;
  chance = (p: number) => this.rng.nextFloat() < p;
  value = () => this.pick(this.chance(0.85) ? this.family : OTHERS);
  collate = (p: number) => (this.chance(p) ? ` COLLATE ${this.pick(COLLATIONS)}` : "");
  type = () => this.pick(["TEXT", "TEXT", "INT", "NUMERIC", "REAL", "BLOB", ""]);

  /** 索引にも条件にも使う式。両方が同じ少数の形から選ぶので、式索引が条件に当たる。 */
  indexable(col: string): string {
    return this.pick([() => col, () => col, () => `lower(${col})`, () => `CAST(${col} AS TEXT)`, () => `CAST(${col} AS INTEGER)`, () => `${col} || ''`, () => `coalesce(${col}, 1)`])();
  }
  constant(): string {
    return this.pick([() => this.value(), () => this.value(), () => this.value(), () => `CAST(${this.value()} AS ${this.pick(["INTEGER", "TEXT", "REAL", "BLOB"])})`, () => `+${this.value()}`])() + this.collate(0.1);
  }
  operand(col: string): string {
    const bare = col.slice(col.indexOf(".") + 1);
    const known = this.indexed.filter((e) => new RegExp(`\\b${bare}\\b`).test(e));
    if (known.length && this.chance(0.4)) return this.pick(known).replace(new RegExp(`\\b${bare}\\b`), col);
    return this.pick([() => col, () => this.indexable(col), () => `+${col}`])() + this.collate(0.25);
  }

  /** 値の並びを返す副問い合わせ。width が 2 なら 2 列目は定数。 */
  source(width: 1 | 2): string {
    const rest = width === 2 ? ", 0" : "";
    const distinct = this.chance(0.6) ? "DISTINCT " : "";
    const col = () => this.pick(["p", "q"]);
    const json = () => `json_each('[${Array.from({ length: 1 + this.int(4) }, () => this.value().replace(/^'(.*)'$/, '"$1"').replace(/^x'61'$/, '"a"').toLowerCase().replace(/^"a"$/, () => this.pick(['"a"', '"A"']))).join(",")}]')`;
    return this.pick([
      () => `SELECT ${distinct}${this.operand(col())}${rest} FROM u`,
      () => `SELECT ${distinct}${this.operand(col())}${rest} FROM u WHERE ${this.compare("u", 0)}`,
      () => `SELECT ${distinct}value${this.collate(0.5)}${rest} FROM ${json()}`,
      () => `SELECT w${rest} FROM (SELECT ${distinct}value${this.collate(0.5)} AS w FROM ${json()})${this.chance(0.5) ? ` WHERE w ${this.pick(["=", "<>"])} ${this.constant()}` : ""}`,
      () => `SELECT ${this.operand("p")}${rest} FROM u ${this.pick(["UNION", "UNION ALL"])} SELECT ${this.operand("q")}${rest} FROM u`,
      () => `SELECT ${this.operand(col())}${rest} FROM u GROUP BY ${this.operand(col())}`,
      () => `VALUES (${this.constant()}${rest}), (${this.constant()}${rest})`,
    ])();
  }

  /** 行によって誤りになる式。 */
  risky = (x: string) => this.pick([`abs(CASE WHEN ${x} = ${this.value()} THEN -9223372036854775808 ELSE 1 END)`, `json_extract(${x}, '$')`, `+abs(-9223372036854775808 + (${x} IS NULL))`]);
  /** 行の無い副問い合わせ。 */
  empty = () => this.pick(["SELECT p FROM u WHERE id < 0", "SELECT value FROM json_each('[]')", `SELECT w FROM (SELECT value AS w FROM json_each('[1]')) WHERE w > 5`, "SELECT q FROM u LIMIT 0"]);

  compare(table: "t" | "u", depth: number): string {
    const cols = table === "t" ? ["k", "a", "b"] : ["p", "q"];
    const x = () => this.operand(this.pick(cols));
    const not = this.chance(0.2) ? "NOT " : "";
    const shapes = [
      () => `${x()} ${this.pick(["=", "=", "=", "<", "<=", ">", ">=", "IS", "<>"])} ${this.chance(0.75) ? this.constant() : x()}`,
      () => `${x()} ${not}IN (${Array.from({ length: 1 + this.int(3) }, () => this.constant()).join(", ")})`,
      () => `${x()} BETWEEN ${this.constant()} AND ${this.constant()}`,
      () => `${x()} IS ${not}NULL`,
    ];
    if (depth > 0) {
      shapes.push(
        () => `${x()} ${not}IN (${this.source(1)})`,
        () => `${x()} IN (${this.source(1)})`,
        () => `(${x()}, 0) IN (${this.source(2)})`,
        () => `${this.risky(x())} ${not}IN (${this.pick([this.empty(), this.source(1)])})`,
        () => `${not}EXISTS (SELECT 1 FROM u WHERE ${this.operand("u.p")} = ${this.operand(`t.${this.pick(cols)}`)})`,
        () => `(${this.compare(table, 0)} OR ${this.compare(table, 0)})`,
        () => `(${this.seek()} OR ${this.seek()})`,
        () => `(${this.seek()} OR ${this.seek()})`,
        () => `${this.compare(table, 0)} AND ${this.compare(table, 0)}`,
      );
    }
    return this.pick(shapes)();
  }

  /** t の索引で引ける等値。 */
  seek = () => `${this.pick(this.leading)} = ${this.pick(this.family)}`;

  query(): string {
    const where = `WHERE ${this.compare("t", 1)}`;
    return this.pick([
      () => `SELECT id FROM t ${where}`,
      () => `SELECT id FROM t ${where}`,
      () => `SELECT count(*) FROM t ${where}`,
      () => `SELECT t.id, u.id FROM t ${this.pick(["JOIN", "LEFT JOIN"])} u ON ${this.operand(`t.${this.pick(["k", "a", "b"])}`)} = ${this.operand(`u.${this.pick(["p", "q"])}`)}${this.chance(0.3) ? ` ${where}` : ""}`,
      () => `SELECT id, (SELECT count(*) FROM u WHERE ${this.operand("u.p")} = ${this.operand(`t.${this.pick(["a", "b"])}`)}) FROM t`,
      () => `SELECT count(*) FROM (SELECT ${this.operand(this.pick(["k", "a", "b"]))} AS w FROM t ${this.chance(0.5) ? where : ""} GROUP BY 1)`,
    ])();
  }

  key(cols: readonly string[]): string {
    const width = 1 + this.int(2);
    return Array.from({ length: width }, (_, i) => {
      const expr = this.indexable(this.pick(cols));
      this.indexed.push(expr);
      if (i === 0 && cols.includes("k")) this.leading.push(expr);
      return expr + this.collate(0.4) + (this.chance(0.2) ? " DESC" : "");
    }).join(", ");
  }
  schema(): { tables: string[]; indexes: string[] } {
    const col = (name: string, notNull = "") => `${name} ${this.type()}${notNull}${this.collate(0.5)}`;
    const pk = `k${this.collate(0.7)}${this.chance(0.2) ? " DESC" : ""}`;
    const tables = [
      this.chance(0.4)
        ? `CREATE TABLE t(id INTEGER PRIMARY KEY, ${col("k")}, ${col("a")}, ${col("b")})`
        : `CREATE TABLE t(id INT, ${col("k", " NOT NULL")}, ${col("a")}, ${col("b")}, PRIMARY KEY(${pk}))${this.chance(0.6) ? " WITHOUT ROWID" : ""}`,
      `CREATE TABLE u(id INTEGER PRIMARY KEY, ${col("p")}, ${this.pick(["q", "q TEXT"])}${this.collate(0.5)})`,
    ];
    const where = (cols: readonly string[]) => (this.chance(0.25) ? ` WHERE ${this.indexable(this.pick(cols))} ${this.pick(["=", ">", "IS NOT"])} ${this.pick(["NULL", this.value(), this.constant()])}` : "");
    const indexes = [
      ...Array.from({ length: 1 + this.int(4) }, (_, i) => `CREATE INDEX t${i} ON t(${this.key(["k", "a", "b"])})${where(["a", "b"])}`),
      ...Array.from({ length: this.int(3) }, (_, i) => `CREATE INDEX u${i} ON u(${this.key(["p", "q"])})${where(["p", "q"])}`),
    ];
    return { tables, indexes };
  }
}

const attempt = <T>(run: () => T): T | Error => {
  try {
    return run();
  } catch (e) {
    return e as Error;
  }
};
const permutations = <T>(xs: readonly T[]): T[][] =>
  xs.length < 2 ? [[...xs]] : xs.flatMap((x, i) => permutations([...xs.slice(0, i), ...xs.slice(i + 1)]).map((rest) => [x, ...rest]));

it.each(SEEDS)("seed %i", async (seed) => {
  const g = new Gen(new SeededRng(seed));
  const w = new DiffWorld(seed);
  const { tables, indexes } = g.schema();
  const rowsT = Array.from({ length: 10 }, (_, i) => `INSERT OR IGNORE INTO t(id, k, a, b) VALUES (${i + 1}, ${[g.value(), g.value(), g.value()].join(", ")})`);
  const rowsU = Array.from({ length: 4 }, (_, i) => `(${i + 1}, ${g.value()}, ${g.value()})`);
  await w.checkAll([...tables, ...indexes, ...rowsT, `INSERT INTO u VALUES ${rowsU.join(", ")}`]);

  // 主キーも索引もない SQLite の表に、同じ行を、u の並びを変えて入れたもの。SQLite 自身も、索引の選び方で答えを変えることがある
  // (照合の違う索引で IN を引くと、同じ行を 2 度返す) ので、索引のない答えも正しいとみなす。
  const plain = (sql: string) => sql.replace(/, PRIMARY KEY\(.*$/, ")").replace("INTEGER PRIMARY KEY", "INT").replaceAll("NOT NULL", "");
  const stored = (table: string, cols: string) =>
    (w.oracle.db.prepare(`SELECT ${cols.split(",").map((c) => `quote(${c})`).join(" || ',' || ")} AS r FROM ${table} ORDER BY id`).all() as { r: string }[]).map(({ r }) => `(${r})`);
  const reordered: SqliteOracle[] = [];
  const allowed = (sql: string): (OracleResult | Error)[] => {
    if (!reordered.length)
      for (const rows of permutations(stored("u", "id,p,q"))) {
        const o = new SqliteOracle();
        for (const s of [...tables.map(plain), `INSERT INTO t VALUES ${stored("t", "id,k,a,b").join(", ")}`, `INSERT INTO u VALUES ${rows.join(", ")}`]) o.run(s);
        reordered.push(o);
      }
    // t だけの条件が誤りになるかは、u に相手のない行まで評価するかで決まる。u から読み、結合の条件を先に見る順の答えも正しいとみなす。
    const joinedFirst = sql.replace(/FROM t JOIN u ON (.*?) WHERE (.*)$/, "FROM u CROSS JOIN t WHERE $1 AND ($2)");
    const orders = joinedFirst === sql ? [sql] : [sql, joinedFirst];
    return reordered.flatMap((o) => orders.map((q) => attempt(() => o.run(q))));
  };
  const same = (want: OracleResult, got: OracleResult) => compareStrictResults(want, got, { sortMode: "rowsort", checkColumnNames: false }).ok;

  const failures: string[] = [];
  for (let i = 0; i < QUERIES; i++) {
    const sql = g.query();
    const want = attempt(() => w.oracle.run(sql));
    for (const { name, engine } of w.engines) {
      const got = await engine.run(sql).catch((e: Error) => e);
      if (want instanceof Error) {
        // どの行まで評価するかは計画で変わるので、索引のない SQLite が答える文は、答えてもよい。
        if (!(got instanceof Error) && !allowed(sql).some((a) => !(a instanceof Error) && same(a, got))) failures.push(`[${name}] ${sql}\n  SQLite は誤り: ${want.message}\n  D∞     ${show(got.rows)}`);
      } else if (got instanceof Error) {
        if (!allowed(sql).some((a) => a instanceof Error)) failures.push(`[${name}] ${sql}\n  D∞ は誤り: ${got.message}`);
      } else if (!same(want, got) && !allowed(sql).some((a) => !(a instanceof Error) && same(a, got))) failures.push(`[${name}] ${sql}\n  SQLite ${show(want.rows)}\n  D∞     ${show(got.rows)}`);
    }
  }
  for (const o of reordered) o.close();
  w.close();
  expect(failures.join("\n"), [...tables, ...indexes, ...rowsT, rowsU.join(", ")].join(";\n")).toBe("");
});

/** 生成器を書くきっかけになった 6 文。 */
const FOUND: Record<string, readonly string[]> = {
  "定数の IN: DISTINCT の照合が、IN の照合より粗い": [
    "CREATE TABLE t(x TEXT)",
    "INSERT INTO t VALUES ('a'), ('A')",
    `DELETE FROM t WHERE x IN (SELECT DISTINCT value COLLATE NOCASE FROM json_each('["a","A"]')) RETURNING x`,
  ],
  "OR の和: 主キーの照合が、列の照合と違う": [
    "CREATE TABLE t(k TEXT COLLATE NOCASE, a INT, b INT, PRIMARY KEY(k COLLATE BINARY)) WITHOUT ROWID",
    "CREATE INDEX ia ON t(a)",
    "CREATE INDEX ib ON t(b)",
    "INSERT INTO t VALUES ('a', 1, 0), ('A', 0, 1)",
    "DELETE FROM t WHERE a = 1 OR b = 1 RETURNING k",
  ],
  "式索引: CAST した定数の親和性": [
    "CREATE TABLE t(id INTEGER PRIMARY KEY, x TEXT)",
    "CREATE INDEX e ON t(lower(x))",
    "INSERT INTO t VALUES (1, '01'), (2, '1')",
    "SELECT id FROM t WHERE lower(x) = CAST(1 AS INTEGER)",
    "CREATE INDEX f ON t(x)",
    "SELECT id FROM t WHERE x = CAST(1 AS INTEGER)",
  ],
  "準結合: DISTINCT がまとめた 1 と 1.0 は、TEXT と比べると違う": [
    "CREATE TABLE a(x TEXT)",
    "INSERT INTO a VALUES ('1'), ('1.0')",
    "CREATE TABLE b(id INTEGER PRIMARY KEY, v)",
    "INSERT INTO b VALUES (1, 1), (2, 1.0)",
    "SELECT count(*) FROM a WHERE x IN (SELECT DISTINCT +v FROM b)",
    "SELECT count(*) FROM a WHERE (x, 0) IN (SELECT DISTINCT +v, 0 FROM b)",
  ],
};
it.each(Object.keys(FOUND))("%s", async (name) => {
  const w = new DiffWorld(1);
  await w.checkAll(FOUND[name]!);
  w.close();
});
