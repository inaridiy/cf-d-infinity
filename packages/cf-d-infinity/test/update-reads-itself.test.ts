// UPDATE の SET が、更新する表そのものを読むときの値を、SQLite と比べる。
//
// SQLite は行を主キーの順に 1 つずつ書き換えながら、次の行の SET を評価する。だから副問い合わせが見る値は、いつ評価するかで変わる。
// 相関のない副問い合わせは 1 度しか走らないが、それは初めて要る時で、CASE の後の枝や coalesce の後の引数なら、何行か書き換えた
// 後になる。D∞ は、値が書き換えの前に決まるとき (dml-subqueries.ts) だけ、先にまとめて評価する。ここでは、条件の付いた場所、
// 相関のある副問い合わせ、導出表と CTE (ほかの CTE を読むものも)、トリガーの有無を混ぜ、UPSERT と RETURNING でも同じことを見る。
// WHERE には、書いてあっても評価されない副問い合わせ (`1 OR (…)`、CASE の枝) も置く: CTE は、初めて評価された時に作られる。
//
// SQLite が導出表を 1 度だけ作るかは、費用の見積もりでも決まる。D∞ は、自動索引を作れる形なら、いつも `AS MATERIALIZED` と書かれたもの
// として扱う。だから正しい答えは、文をそのように書き直して (`render` の pinned)、SQLite に走らせたものとする。
// 副問い合わせの WHERE に、外側の行だけの条件 (`t.id = 3`) は置かない。SQLite は、最初の参照でだけ、それが真になるまで一時表を作らない。
// D∞ は待たない (docs/overview.md に書いた違い)。その規則は、下の決まった文で見る。
// seed は UPDATE_SEEDS=1,2,... で差し替えられる。

import { expect, it } from "vitest";
import { compareStrictResults, SqliteOracle } from "./oracle/sqlite-oracle";
import { DiffWorld, show } from "./sim/diff-world";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.UPDATE_SEEDS?.split(",").map(Number) ?? Array.from({ length: 30 }, (_, i) => i + 1);
const UPDATES = 25;

/** 書き方。SET の式はどれも同じ生成器が作り、それを置く文と、書き換えの起こり方を替える。 */
const FORMS = ["UPDATE", "UPSERT", "TRIGGER", "RETURNING"] as const;
type Form = (typeof FORMS)[number];

/**
 * FROM に置く導出表。`once` は、自動索引を作れる形なので D∞ が 1 度だけ作るもの (SQLite が作るかどうかは、見積もりで決まる)。
 * `merged` は、外へ開かれて、表を直に読むもの。"merged unless aggregated" は、集約する問い合わせには開かれない `UNION ALL`。
 */
interface Derived {
  readonly sql: string;
  readonly built: "once" | "per row" | "merged" | "merged unless aggregated";
}

interface Source {
  readonly aggregated: boolean;
  readonly body?: Derived;
  readonly cte?: number;
  readonly after?: number;
  /** RETURNING の中にある。 */
  returning?: boolean;
  /** 結合の両側で、同じ CTE を読む。 */
  selfJoined?: boolean;
}

class Gen {
  /** 文の頭に付ける CTE と、それを読む場所の数 (作ったまま使わなかった部分は数えないので、文が決まってから数える)。 */
  private ctes: { readonly body: Derived; readonly hint: "" | "MATERIALIZED " | "NOT MATERIALIZED "; refs: number }[] = [];
  /** FROM の導出表。文の中では `#番号#` と書き、最後に中身を入れる。`after` は、結合の左にある導出表。 */
  private sources: Source[] = [];
  constructor(private readonly rng: SeededRng) {}
  int = (n: number) => Math.floor(this.rng.nextFloat() * n);
  pick = <T>(xs: readonly T[]): T => xs[this.int(xs.length)]!;
  chance = (p: number) => this.rng.nextFloat() < p;

  small = () => `${this.int(7)}`;
  test = () => this.pick([() => `t.id ${this.pick(["=", "<", ">", "<>"])} ${this.small()}`, () => `t.v ${this.pick(["=", "<", ">"])} ${this.small()}`, () => "t.w IS NULL", () => `t.id % 2 = ${this.int(2)}`])();
  /** 導出表。1 行だけのもの、何行もあるもの、件数を絞ったものを混ぜる。 */
  derived(): Derived {
    const limit = this.pick([1, 2, 3, 5, 10, 50]);
    return this.pick<Derived>([
      { sql: "SELECT id, row_number() OVER (ORDER BY v DESC, id) AS v FROM t", built: "once" },
      { sql: "SELECT id, max(v) AS v FROM t GROUP BY id", built: "once" },
      { sql: `SELECT ${this.small()} AS id, sum(v) AS v FROM t`, built: "per row" },
      { sql: `SELECT id, v FROM t ORDER BY id LIMIT ${limit}`, built: limit < 8 ? "per row" : "once" },
      { sql: "SELECT id, v FROM t UNION SELECT id + 10, v FROM t", built: "once" },
      { sql: "SELECT id, v FROM t", built: "merged" },
      { sql: "SELECT id, v FROM t UNION ALL SELECT id + 10, w FROM t", built: "once" },
      { sql: "SELECT id, v FROM t WHERE id <= 3 UNION ALL SELECT id, x FROM o WHERE id > 3", built: "merged unless aggregated" },
      { sql: "SELECT id, sum(x) OVER (ORDER BY id) AS v FROM o", built: "once" },
    ]);
  }
  /** CTE `c番号` を読む導出表。 */
  over = (cte: number): Derived => ({
    sql: this.pick([`SELECT id, v FROM c${cte}`, `SELECT id, max(v) AS v FROM c${cte} GROUP BY id`, `SELECT ${this.small()} AS id, sum(v) AS v FROM c${cte}`, `SELECT t.id, c${cte}.v FROM t JOIN c${cte} ON t.id = c${cte}.id`]),
    built: "once",
  });
  /** 1 度だけ作る CTE を何か所からも読む文にする。ほかの形を混ぜると、同じ CTE を 2 か所で読む文がほとんど出ない。 */
  private fewCtes = false;
  source(alias: string, { aggregated = false, after }: { aggregated?: boolean; after?: number } = {}): string {
    const place = { aggregated, ...(after !== undefined ? { after } : {}) };
    if (!this.fewCtes && this.chance(0.6)) this.sources.push({ ...place, body: this.derived() });
    else {
      const shared = this.ctes.flatMap((c, i) => (c.hint === "MATERIALIZED " ? [i] : []));
      // ほかの CTE を読む CTE。どちらも 1 度だけ作られ、初めて要る時が違えば、別の時の中身になる。
      if (shared.length > 0 && this.ctes.length < (this.fewCtes ? 3 : 9) && this.chance(0.35)) this.ctes.push({ body: this.over(this.pick(shared)), hint: "MATERIALIZED ", refs: 0 });
      else if (this.ctes.length === 0 || (!this.fewCtes && this.chance(0.6)))
        this.ctes.push({ body: this.derived(), hint: this.fewCtes ? "MATERIALIZED " : this.pick(["", "", "MATERIALIZED ", "NOT MATERIALIZED "] as const), refs: 0 });
      const cte = this.int(this.ctes.length);
      this.sources.push({ ...place, cte });
    }
    return `#${this.sources.length - 1}# AS ${alias}`;
  }
  private bodyOf = (s: Source): Derived => s.body ?? this.ctes[s.cte!]!.body;
  private isMerged(s: Source): boolean {
    if (s.cte !== undefined && this.ctes[s.cte]!.hint === "MATERIALIZED ") return false;
    const { built } = this.bodyOf(s);
    return built === "merged" || (built === "merged unless aggregated" && !s.aggregated);
  }
  /** 何か所かで読む CTE は、SQLite も 1 度だけ作って分け合う。 */
  private isSharedCte(s: Source): boolean {
    const cte = s.cte === undefined ? undefined : this.ctes[s.cte]!;
    return cte !== undefined && (cte.hint === "MATERIALIZED " || (cte.hint === "" && (cte.refs > 1 || s.returning === true)));
  }
  /** D∞ が 1 度だけ作る導出表か。行の少ないものも、結合でほかの導出表の右にあれば、一時表になる。 */
  private isOnce(s: Source): boolean {
    if (this.isMerged(s)) return false;
    const left = s.after === undefined ? undefined : this.sources[s.after]!;
    return this.isSharedCte(s) || s.selfJoined === true || this.bodyOf(s).built !== "per row" || (left !== undefined && !this.isMerged(left));
  }
  /**
   * 導出表の中身を入れる。`pinned` なら、D∞ が 1 度だけ作るものを、SQLite にも同じ時に 1 度だけ作らせる: `AS MATERIALIZED` と書き、
   * それを読む副問い合わせ (`{…}` で囲む結合) の前に、全部の行を数えさせる。
   */
  private render(text: string, pinned: boolean): string {
    const own = new Map<string, string>();
    const name = (i: number): string => {
      const s = this.sources[i]!;
      if (pinned && this.isOnce(s) && !this.isSharedCte(s)) {
        own.set(`m${i}`, this.bodyOf(s).sql);
        return `m${i}`;
      }
      return s.cte === undefined ? `(${s.body!.sql})` : `c${s.cte}`;
    };
    const body = text
      .replace(/\{([^{}]*)\}/g, (_, join: string) => {
        const once = [...join.matchAll(/#(\d+)#/g)].map((m) => Number(m[1])).filter((i) => this.isOnce(this.sources[i]!));
        return pinned && once.length ? `(CASE WHEN ${once.map((i) => `(SELECT count(*) FROM ${name(i)}) >= 0`).join(" AND ")} THEN ${join} END)` : join;
      })
      .replace(/#(\d+)#/g, (_, i) => name(Number(i)));
    // SQLite は CASE の基底の式を複製するので、そこで 1 度読むだけの CTE も「2 か所で読む」と数え、1 度だけ作る。文に書かれた読む場所は
    // 1 つなので、1 度だけ作らないものとして走らせる。
    const readOnce = (i: number) => this.ctes[i]!.refs === 1 && !this.sources.some((s) => s.cte === i && s.returning === true);
    const hint = (i: number) => (pinned && this.ctes[i]!.hint === "" && readOnce(i) ? "NOT MATERIALIZED " : this.ctes[i]!.hint);
    const withs = [...this.ctes.map((c, i) => `c${i} AS ${hint(i)}(${c.body.sql})`), ...[...own].map(([m, sql]) => `${m} AS MATERIALIZED (${sql})`)];
    return `${withs.length ? `WITH ${withs.join(", ")} ` : ""}${body}`;
  }
  joined(): string {
    const table = this.pick(["", "", "o AS s", "t AS s", "o AS r"]);
    const a = table.endsWith("s") ? table : this.source("s");
    const b = table.endsWith("r") ? table : this.source("r", table === "" ? { after: this.sources.length - 1 } : {});
    if (table === "") {
      const [l, r] = this.sources.slice(-2) as [Source, Source];
      if (l.cte !== undefined && l.cte === r.cte) l.selfJoined = r.selfJoined = true;
    }
    const column = (x: string, from: string) => `${x}.${from.startsWith("o ") ? "x" : "v"}`;
    return `{(SELECT ${column("s", a)} + ${column("r", b)} FROM ${a} JOIN ${b} ON r.id = s.id WHERE s.id = t.id - ${this.int(2)})}`;
  }
  subquery(): string {
    return this.pick([
      () => `(SELECT ${this.pick(["v", "w"])} FROM t WHERE id = ${this.small()})`,
      () => `(SELECT ${this.pick(["sum(v)", "count(w)", "max(v)", "min(w)"])} FROM t)`,
      () => `(SELECT s.v FROM t AS s WHERE s.id = t.id - ${this.small()})`,
      () => `(SELECT count(*) FROM t AS s WHERE s.v < t.v)`,
      () => `(SELECT s.v FROM ${this.source("s")} WHERE s.id = t.id - ${this.int(3)})`,
      () => `(SELECT count(*) FROM ${this.source("s", { aggregated: true })} WHERE s.id = t.id)`,
      () => `(SELECT ${this.pick(["sum(s.v)", "count(*)", "max(s.id)"])} FROM ${this.source("s", { aggregated: true })})`,
      () => this.joined(),
      () => `(SELECT (SELECT max(v) FROM t) FROM o WHERE o.id = t.id)`,
      () => `(SELECT o.x + (SELECT v FROM t WHERE id = ${this.small()}) FROM o WHERE o.id = t.id)`,
      () => `(SELECT o.x FROM o WHERE o.id = t.id)`,
      () => `(SELECT sum(x) FROM o)`,
      () => `EXISTS (SELECT 1 FROM t AS s WHERE s.v = ${this.small()})`,
      () => `(t.id IN (SELECT v FROM t))`,
    ])();
  }
  value(depth = 0): string {
    const sub = () => (depth < 2 && this.chance(0.35) ? this.value(depth + 1) : this.subquery());
    return this.pick([
      sub,
      () => `coalesce(${this.pick([`t.w`, sub()])}, ${sub()})`,
      () => `ifnull(${this.pick([`t.w`, sub()])}, ${sub()})`,
      () => `CASE WHEN ${this.test()} THEN ${this.pick([this.small(), sub()])} ELSE ${sub()} END`,
      () => `CASE ${this.pick(["t.id", sub()])} WHEN ${this.small()} THEN ${this.small()} WHEN ${sub()} THEN ${this.small()} ELSE t.v END`,
      () => `iif(${this.test()}, ${sub()}, ${this.pick(["t.v", sub()])})`,
      () => `(${this.test()} ${this.pick(["AND", "OR"])} ${sub()} > ${this.small()})`,
      () => `(${sub()} > ${this.small()} ${this.pick(["AND", "OR"])} ${this.test()})`,
      () => `${this.pick(["t.v", "t.w", this.small()])} ${this.pick(["+", "-", "*"])} ${sub()}`,
      () => `${sub()} ${this.pick(["+", "-"])} ${this.pick(["t.v", "t.w"])}`,
      // SQLite は、BETWEEN の範囲に副問い合わせがあることを外側の演算子に伝えない (評価の順が変わる)。ほかの式の中には置かない。
      ...(depth === 0 ? [() => `(t.v BETWEEN ${this.small()} AND ${this.subquery()})`] : []),
      () => `(${this.pick(["t.v", "t.w"])} IN (${this.pick([`${this.small()}, `, "0 + "])}${sub()}))`,
      () => `max(${this.small()}, ${sub()})`,
      // 右の行が無くても、左は評価される。
      () => `(${sub()} ${this.pick(["", "NOT "])}IN (${this.few()}))`,
    ])();
  }
  /** 行の無いことが多い副問い合わせ。 */
  few(): string {
    return this.pick([
      () => `SELECT s.v FROM t AS s WHERE s.id < t.id - ${1 + this.int(4)}`,
      () => `SELECT s.v FROM ${this.source("s")} WHERE s.id = t.id + ${1 + this.int(6)}`,
      () => `SELECT v FROM t WHERE id > ${4 + this.int(4)}`,
      () => "SELECT value FROM json_each('[]')",
      () => "SELECT x FROM o WHERE id < 0",
    ])();
  }
  /** 副問い合わせを読まない行では、列をそのままにする文。値を先にまとめて評価してよい (dml-subqueries.ts の unchangedUntilRead)。 */
  keeps(col: string): string {
    return this.pick([
      () => `CASE WHEN ${this.test()} THEN ${this.value()} ELSE t.${col} END`,
      () => `iif(${this.test()}, t.${col}, ${this.value()})`,
      () => `coalesce(t.${col}, ${this.value()}, ${this.pick([this.small(), this.subquery()])})`,
      () => `CASE t.id WHEN ${this.small()} THEN t.${col} WHEN ${this.small()} THEN ${this.value()} ELSE t.${this.pick(["v", "w"])} END`,
    ])();
  }
  sets(): string {
    return this.pick([() => `v = ${this.keeps("v")}`, () => `w = ${this.keeps("w")}`, () => `v = ${this.value()}`, () => `w = ${this.value()}`, () => `v = ${this.value()}, w = ${this.value()}`])();
  }
  statement(form: Form): { readonly sql: string; readonly pinned: string } {
    this.ctes = [];
    this.sources = [];
    this.fewCtes = this.chance(0.4);
    const read = () => `(SELECT ${this.pick(["max(s.v)", "count(*)"])} FROM ${this.source("s", { aggregated: true })})`;
    const picked = () =>
      this.pick([
        () => this.test(),
        () => "t.id IN (SELECT id FROM p)",
        () => `t.id IN (SELECT s.id FROM ${this.source("s")})`,
        () => `t.id NOT IN (SELECT s.id FROM ${this.source("s")} WHERE s.id > ${this.small()})`,
        () => `(1 OR ${read()} > ${this.small()})`,
        () => `(${this.test()} OR ${read()} > ${this.small()})`,
        () => `CASE WHEN ${this.pick(["0", this.test()])} THEN ${read()} ELSE 1 END`,
        () => `CASE WHEN t.id = 99 THEN (SELECT max(s.v) FROM ${this.source("s", { aggregated: true })} WHERE s.id = t.id) ELSE 1 END`,
        () => `EXISTS (SELECT 1 FROM ${this.source("s")} WHERE s.id = t.id)`,
      ])();
    const where = () => (this.chance(0.4) ? ` WHERE ${picked()}` : "");
    // SQLite は、書き換えた行と足した行の RETURNING を別々に作り、副問い合わせも 1 度ずつ走らせる。D∞ は文の中で 1 度だけ走らせるので、
    // RETURNING があるときは、どちらか一方だけが起きる行にする。
    const last = form === "RETURNING" ? 6 : 99;
    const rows = (id: string) => (this.chance(0.7) ? `SELECT ${id}, s.v, NULL FROM p AS s` : `SELECT ${id}, s.v, 1 FROM ${this.source("s")}`) + ` WHERE s.id <= ${last} ORDER BY s.id`;
    const upsert = () => `INSERT INTO t(id, v, w) ${rows("s.id")} ON CONFLICT(id) DO UPDATE SET ${this.sets()}${where()}`;
    const insert = () => `INSERT INTO t(id, v, w) ${rows("s.id + 100")}`;
    const update = () => `UPDATE t SET ${this.sets()}${where()}`;
    const written = form === "UPSERT" ? upsert() : form === "RETURNING" ? this.pick([update, update, upsert, insert, () => `DELETE FROM t${where()}`])() : update();
    const returning = form === "RETURNING" ? ` RETURNING id, ${this.subquery()}, ${this.value()}` : "";
    const used = (text: string) => [...text.matchAll(/#(\d+)#/g)].map(([, i]) => this.sources[Number(i)]!);
    for (const { cte } of used(written)) if (cte !== undefined) this.ctes[cte]!.refs++;
    for (const s of used(returning)) s.returning = true;
    return { sql: this.render(written + returning, false), pinned: this.render(written + returning, true) };
  }
}

const TABLES = [
  "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT)",
  "CREATE TABLE o(id INTEGER PRIMARY KEY, x INT)",
  "CREATE TABLE p(id INTEGER PRIMARY KEY, v INT)",
  "INSERT INTO p VALUES (2, 9), (3, 8), (5, 7), (6, 6), (8, 5)",
];
const TRIGGERS = [
  "CREATE TRIGGER tr AFTER UPDATE ON t BEGIN UPDATE o SET x = coalesce(x, 0) + new.id WHERE id <> new.id; END",
  "CREATE TRIGGER tr BEFORE UPDATE ON t BEGIN INSERT INTO o VALUES (old.id + 20, old.v); END",
];

it.each(SEEDS)("seed %i", async (seed) => {
  const g = new Gen(new SeededRng(seed));
  const w = new DiffWorld(seed);
  const form = FORMS[seed % FORMS.length]!;
  const setup = [...TABLES, ...(form === "TRIGGER" || (form === "RETURNING" && g.chance(0.5)) ? [g.pick(TRIGGERS)] : [])];
  await w.checkAll([...setup, ...(g.chance(0.5) ? ["CREATE INDEX t_v ON t(v)"] : [])]);
  // SQLite の答えは、SQLite の計画にもよる (`t.id IN (SELECT v FROM t)` は、v に索引があると、書き換わっていく索引を引く)。
  // 索引のない表と、統計を取った表の答えも、正しいとみなす。
  const others = [false, true].map((analyze) => {
    const o = new SqliteOracle();
    for (const s of setup) o.run(s);
    return { o, analyze };
  });
  const all = "SELECT * FROM t ORDER BY id";
  const failures: string[] = [];
  for (let i = 0; i < UPDATES; i++) {
    const rows = Array.from({ length: 6 }, (_, k) => `(${k + 1}, ${g.chance(0.15) ? "NULL" : g.int(7)}, ${g.chance(0.4) ? "NULL" : g.int(7)})`).join(", ");
    const { sql, pinned } = g.statement(form);
    const reset = ["DELETE FROM t", "DELETE FROM o", `INSERT INTO t VALUES ${rows}`, "INSERT INTO o VALUES (2, 7), (3, 1), (5, NULL)"];
    const onSqlite = (o: SqliteOracle, before: readonly string[] = []) => {
      for (const s of [...reset, ...before]) o.run(s);
      return { returned: o.run(pinned), stored: o.run(all) };
    };
    const want = onSqlite(w.oracle);
    const allowed = [want, ...others.map(({ o, analyze }) => onSqlite(o, analyze ? ["ANALYZE"] : []))];
    for (const { name, engine } of w.engines) {
      const got = await (async () => {
        for (const s of reset) await engine.run(s);
        return { returned: await engine.run(sql), stored: await engine.run(all) };
      })().catch((e: Error) => e);
      if (got instanceof Error) failures.push(`[${name}] ${form} ${sql}\n  D∞ は誤り: ${got.message}`);
      else if (
        !allowed.some(
          (a) =>
            compareStrictResults(a.stored, got.stored, { sortMode: "nosort", checkColumnNames: false }).ok &&
            compareStrictResults(a.returned, got.returned, { sortMode: "rowsort", checkColumnNames: false }).ok,
        )
      )
        failures.push(
          `[${name}] ${form} ${sql}\n  前      ${rows}\n  SQLite ${show(want.stored.rows)} / ${show(want.returned.rows)}\n  D∞     ${show(got.stored.rows)} / ${show(got.returned.rows)}`,
        );
    }
  }
  for (const { o } of others) o.close();
  w.close();
  expect(failures.join("\n")).toBe("");
});

it("1 度だけ作られる副問い合わせは、書く前の中身のまま、行を書く間も読まれる", async () => {
  const w = new DiffWorld(1);
  const reset = ["DELETE FROM t", "DELETE FROM o", "INSERT INTO t VALUES (1, 5), (2, 3), (3, 1), (4, 4)", "INSERT INTO o VALUES (1, 10), (2, 20), (3, 30), (4, 40)"];
  await w.checkAll([
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT)",
    "CREATE TABLE o(id INTEGER PRIMARY KEY, x INT)",
    ...[
      "WITH n AS MATERIALIZED (SELECT id, v FROM t) UPDATE t SET v = (SELECT v FROM n WHERE n.id = t.id - 1)",
      "UPDATE t SET v = (SELECT r FROM (SELECT id, v AS r FROM t UNION ALL SELECT id + 100, x FROM o) n WHERE n.id = t.id - 1)",
      "UPDATE t SET v = (SELECT n.r + m.r FROM (SELECT id, sum(v) OVER () AS r FROM t) n JOIN (SELECT id, count(*) OVER () AS r FROM t WHERE v > 2) m ON n.id = m.id WHERE n.id = t.id)",
      "INSERT INTO t SELECT id, x FROM o WHERE true ON CONFLICT(id) DO UPDATE SET v = (SELECT o.x + (SELECT sum(v) FROM t) FROM o WHERE o.id = t.id)",
      "WITH n AS MATERIALIZED (SELECT id, v FROM t) INSERT INTO t SELECT id, x FROM o WHERE true ON CONFLICT(id) DO UPDATE SET v = (SELECT v FROM n WHERE n.id = t.id - 1)",
      // RETURNING の中の CTE は、1 か所で読むだけでも一時表になる。
      "WITH n AS (SELECT id, v FROM t ORDER BY id LIMIT 3) UPDATE t SET v = v + 10 RETURNING id, (SELECT v FROM n WHERE n.id = t.id - 1)",
      "WITH n AS NOT MATERIALIZED (SELECT id, v FROM t ORDER BY id LIMIT 3) UPDATE t SET v = v + 10 RETURNING id, (SELECT v FROM n WHERE n.id = t.id - 1)",
      // 書く前に評価する WHERE と SET が読んだ CTE を、行を書きながら読む。
      "WITH n AS MATERIALIZED (SELECT id, v FROM t) UPDATE t SET v = v + 10 WHERE id IN (SELECT id FROM n) RETURNING id, (SELECT v FROM n WHERE n.id = t.id), (SELECT sum(v) FROM n)",
      "WITH n AS MATERIALIZED (SELECT id, v FROM t) UPDATE t SET v = (SELECT v + 10 FROM n WHERE n.id = t.id) RETURNING id, (SELECT v FROM n WHERE n.id = t.id)",
      "WITH n AS MATERIALIZED (SELECT id, v FROM t) DELETE FROM t WHERE id IN (SELECT id FROM n WHERE v > 1) RETURNING id, (SELECT count(*) FROM n)",
      "WITH n AS MATERIALIZED (SELECT id, v FROM t) INSERT INTO t SELECT id + 10, v FROM n RETURNING id, (SELECT count(*) FROM n)",
    ].flatMap((sql) => [...reset, sql, "SELECT * FROM t ORDER BY id"]),
    ...reset,
    "CREATE TRIGGER tr AFTER UPDATE ON t BEGIN UPDATE o SET x = x + 1; END",
  ]);
  // TRIGGER が書く表。SQLite の変更行数は TRIGGER の分も数えるので、結果だけを比べる。
  for (const sql of ["UPDATE t SET v = (SELECT t2.v + (SELECT sum(x) FROM o) FROM t t2 WHERE t2.id = t.id)", "UPDATE t SET v = v + 1 RETURNING id, (SELECT sum(x) FROM o)"]) {
    const want = w.oracle.run(sql).rows;
    for (const { name, engine } of w.engines) expect(show((await engine.run(sql)).rows), `${name} ${sql}`).toBe(show(want));
    await w.check("SELECT * FROM t ORDER BY id");
  }
  w.close();
});

it("要る時に初めて走る副問い合わせと、小さい導出表は、先に書き換わった行を見る", async () => {
  const w = new DiffWorld(1);
  const reset = ["DELETE FROM t", "INSERT INTO t VALUES (1, 1), (2, 2), (3, 3)"];
  await w.checkAll([
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT)",
    ...[
      "UPDATE t SET v = CASE WHEN id = 1 THEN 100 ELSE (SELECT v FROM t WHERE id = 1) END",
      "UPDATE t SET v = coalesce((SELECT v FROM (SELECT id, v FROM t ORDER BY id LIMIT 1) s WHERE s.id = t.id - 1), 100)",
      // 番号の振り直し。窓関数の導出表は 1 度だけ作られるので、振り直した番号は次の行に影響しない。
      "WITH n AS (SELECT id, row_number() OVER (ORDER BY v DESC) AS r FROM t) UPDATE t SET v = (SELECT r FROM n WHERE n.id = t.id)",
      "WITH n AS (SELECT id, row_number() OVER (ORDER BY v DESC) AS r FROM t) UPDATE t SET v = CASE WHEN id = 1 THEN 9 ELSE (SELECT r FROM n WHERE n.id = t.id) END",
    ].flatMap((sql) => [...reset, sql, "SELECT * FROM t ORDER BY id"]),
  ]);
  w.close();
});

it("外側の行だけの条件が偽でも、一時表は、それを読む副問い合わせを初めて評価した時に作る", async () => {
  const w = new DiffWorld(2);
  const c = "WITH c AS MATERIALIZED (SELECT id, v FROM t)";
  // 書く前の合計は 9。SQLite は、条件が初めて真になる行 3 で作るので、行 1 と 2 が NULL になった後の 1 を入れる。
  const cases = [
    [`${c} UPDATE t SET v = (SELECT sum(c.v) FROM c WHERE t.id = 3)`, "(NULL) (NULL) (INT(9))"],
    [`${c} UPDATE t SET v = (SELECT sum(c.v) FROM c WHERE t.id > 2 AND c.id <= t.id)`, "(NULL) (NULL) (INT(9))"],
    [`${c} UPDATE t SET v = (SELECT s.v FROM c AS s JOIN o ON o.id = s.id WHERE s.id = t.id - 1 AND t.id >= 2)`, "(NULL) (INT(5)) (INT(3))"],
    ["UPDATE t SET v = (SELECT s.r FROM (SELECT id, sum(v) OVER (ORDER BY id) AS r FROM t) AS s WHERE s.id = t.id AND t.id = 3)", "(NULL) (NULL) (INT(9))"],
  ] as const;
  for (const s of ["CREATE TABLE t(id INTEGER PRIMARY KEY, v INT)", "CREATE TABLE o(id INTEGER PRIMARY KEY)", "INSERT INTO o VALUES (1), (2), (3)"]) await w.check(s);
  for (const [sql, want] of cases)
    for (const { name, engine } of w.engines) {
      for (const s of ["DELETE FROM t", "INSERT INTO t VALUES (1, 5), (2, 3), (3, 1)", sql]) await engine.run(s);
      const { rows } = await engine.run("SELECT v FROM t ORDER BY id");
      expect(show(rows), `${name} ${sql}`).toBe(want);
    }
  w.close();
});
