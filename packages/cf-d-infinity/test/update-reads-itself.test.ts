// UPDATE の SET が、更新する表そのものを読むときの値を、SQLite と比べる。
//
// SQLite は行を主キーの順に 1 つずつ書き換えながら、次の行の SET を評価する。だから副問い合わせが見る値は、いつ評価するかで変わる。
// 相関のない副問い合わせは 1 度しか走らないが、それは初めて要る時で、CASE の後の枝や coalesce の後の引数なら、何行か書き換えた
// 後になる。D∞ は、値が書き換えの前に決まるとき (update-values.ts) だけ、先にまとめて評価する。ここでは、条件の付いた場所、
// 相関のある副問い合わせ、導出表、トリガーの有無を混ぜる。seed は UPDATE_SEEDS=1,2,... で差し替えられる。

import { expect, it } from "vitest";
import { compareStrictResults, SqliteOracle } from "./oracle/sqlite-oracle";
import { DiffWorld, show } from "./sim/diff-world";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.UPDATE_SEEDS?.split(",").map(Number) ?? Array.from({ length: 30 }, (_, i) => i + 1);
const UPDATES = 25;

class Gen {
  constructor(private readonly rng: SeededRng) {}
  int = (n: number) => Math.floor(this.rng.nextFloat() * n);
  pick = <T>(xs: readonly T[]): T => xs[this.int(xs.length)]!;
  chance = (p: number) => this.rng.nextFloat() < p;

  small = () => `${this.int(7)}`;
  test = () => this.pick([() => `t.id ${this.pick(["=", "<", ">", "<>"])} ${this.small()}`, () => `t.v ${this.pick(["=", "<", ">"])} ${this.small()}`, () => "t.w IS NULL", () => `t.id % 2 = ${this.int(2)}`])();
  /** 導出表。1 行だけのもの、何行もあるもの、件数を絞ったものを混ぜる。 */
  derived(): string {
    return this.pick([
      () => "SELECT id, row_number() OVER (ORDER BY v DESC, id) AS v FROM t",
      () => "SELECT id, max(v) AS v FROM t GROUP BY id",
      () => `SELECT ${this.small()} AS id, sum(v) AS v FROM t`,
      () => `SELECT id, v FROM t ORDER BY id LIMIT ${this.pick([1, 2, 3, 5, 10, 50])}`,
      () => "SELECT id, v FROM t UNION SELECT id + 10, v FROM t",
      () => "SELECT id, v FROM t",
    ])();
  }
  subquery(): string {
    return this.pick([
      () => `(SELECT ${this.pick(["v", "w"])} FROM t WHERE id = ${this.small()})`,
      () => `(SELECT ${this.pick(["sum(v)", "count(w)", "max(v)", "min(w)"])} FROM t)`,
      () => `(SELECT s.v FROM t AS s WHERE s.id = t.id - ${this.small()})`,
      () => `(SELECT count(*) FROM t AS s WHERE s.v < t.v)`,
      () => `(SELECT s.v FROM (${this.derived()}) AS s WHERE s.id = t.id - ${this.int(3)})`,
      () => `(SELECT (SELECT max(v) FROM t) FROM o WHERE o.id = t.id)`,
      () => `(SELECT o.x + (SELECT v FROM t WHERE id = ${this.small()}) FROM o WHERE o.id = t.id)`,
      () => `(SELECT o.x FROM o WHERE o.id = t.id)`,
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
      () => `(t.v IN (${this.small()}, ${sub()}))`,
      () => `max(${this.small()}, ${sub()})`,
    ])();
  }
  /** 副問い合わせを読まない行では、列をそのままにする文。値を先にまとめて評価してよい (update-values.ts の unchangedUntilRead)。 */
  keeps(col: string): string {
    return this.pick([
      () => `CASE WHEN ${this.test()} THEN ${this.value()} ELSE t.${col} END`,
      () => `iif(${this.test()}, t.${col}, ${this.value()})`,
      () => `coalesce(t.${col}, ${this.value()}, ${this.pick([this.small(), this.subquery()])})`,
      () => `CASE t.id WHEN ${this.small()} THEN t.${col} WHEN ${this.small()} THEN ${this.value()} ELSE t.${this.pick(["v", "w"])} END`,
    ])();
  }
  update(): string {
    const sets = this.pick([() => `v = ${this.keeps("v")}`, () => `w = ${this.keeps("w")}`, () => `v = ${this.value()}`, () => `w = ${this.value()}`, () => `v = ${this.value()}, w = ${this.value()}`])();
    return `UPDATE t SET ${sets}${this.chance(0.4) ? ` WHERE ${this.test()}` : ""}`;
  }
}

it.each(SEEDS)("seed %i", async (seed) => {
  const g = new Gen(new SeededRng(seed));
  const w = new DiffWorld(seed);
  await w.checkAll([
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT)",
    "CREATE TABLE o(id INTEGER PRIMARY KEY, x INT)",
    ...(g.chance(0.5) ? ["CREATE INDEX t_v ON t(v)"] : []),
    "INSERT INTO o VALUES (2, 7), (3, 1), (5, NULL)",
  ]);
  // SQLite の答えは、SQLite の計画にもよる (`t.id IN (SELECT v FROM t)` は、v に索引があると、書き換わっていく索引を引く)。
  // 索引のない表と、統計を取った表の答えも、正しいとみなす。
  const others = [false, true].map((analyze) => {
    const o = new SqliteOracle();
    for (const s of ["CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT)", "CREATE TABLE o(id INTEGER PRIMARY KEY, x INT)", "INSERT INTO o VALUES (2, 7), (3, 1), (5, NULL)"]) o.run(s);
    return { o, analyze };
  });
  const failures: string[] = [];
  for (let i = 0; i < UPDATES; i++) {
    const rows = Array.from({ length: 6 }, (_, k) => `(${k + 1}, ${g.int(7)}, ${g.chance(0.4) ? "NULL" : g.int(7)})`).join(", ");
    const sql = g.update();
    const reset = ["DELETE FROM t", `INSERT INTO t VALUES ${rows}`];
    const all = "SELECT * FROM t ORDER BY id";
    for (const s of [...reset, sql]) w.oracle.run(s);
    const want = w.oracle.run(all);
    const allowed = [want, ...others.map(({ o, analyze }) => {
      for (const s of [...reset, ...(analyze ? ["ANALYZE"] : []), sql]) o.run(s);
      return o.run(all);
    })];
    for (const { name, engine } of w.engines) {
      const got = await (async () => {
        for (const s of [...reset, sql]) await engine.run(s);
        return engine.run(all);
      })().catch((e: Error) => e);
      if (got instanceof Error) failures.push(`[${name}] ${sql}\n  D∞ は誤り: ${got.message}`);
      else if (!allowed.some((a) => compareStrictResults(a, got, { sortMode: "nosort", checkColumnNames: false }).ok))
        failures.push(`[${name}] ${sql}\n  前      ${rows}\n  SQLite ${show(want.rows)}\n  D∞     ${show(got.rows)}`);
    }
  }
  for (const { o } of others) o.close();
  w.close();
  expect(failures.join("\n")).toBe("");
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
