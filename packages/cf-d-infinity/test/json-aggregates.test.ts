// 並びに依る集約 (group_concat, string_agg, json(b)_group_array, json(b)_group_object) の差分試験。node:sqlite を正解とする。
//
// 見るもの:
// - FILTER・DISTINCT・集約の中の ORDER BY (DESC、NULLS、COLLATE、複数の項、式) の組み合わせ。GROUP BY、HAVING、窓としての使用。
// - 行が複数の Region にあるとき、集約に入る行の並び。並びは問い合わせが決めたものだけを比べる。ORDER BY を持つ副問い合わせからの
//   集約か、集約の中の ORDER BY が主キーで終わるもの。どちらもない集約は、表を読む順 (D∞ では主キーのハッシュの順) になる。
// - 同じ取引で書いた行、メモリの上限、最適化あり・なし。
//
// 種は JSON_AGG_SEEDS で変えられる (`node scripts/sweep.mjs test/json-aggregates.test.ts 1 200`)。

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { SqlEngine } from "../src/exec/engine";
import { SqliteOracle, compareStrictResults, type OracleResult } from "./oracle/sqlite-oracle";
import { InMemTxnClient, buildRandomRegionSpans } from "./sim/inmem-txn";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.JSON_AGG_SEEDS?.split(",").map(Number) ?? [1, 2, 3];

async function attempt(run: () => OracleResult | Promise<OracleResult>): Promise<OracleResult | string> {
  try {
    return await run();
  } catch (e) {
    return (e as Error).message;
  }
}

const show = (r: OracleResult | string): string =>
  typeof r === "string"
    ? `error: ${r}`
    : JSON.stringify(r.rows, (_, v: unknown) => (typeof v === "bigint" ? `${v}n` : v instanceof Uint8Array ? `x${Buffer.from(v).toString("hex")}` : v));

/** 1 文を SQLite と engine で動かし、違いを文にする。一致なら null。 */
async function diff(oracle: SqliteOracle, engine: SqlEngine, sql: string, sorted: boolean): Promise<string | null> {
  const want = await attempt(() => oracle.run(sql));
  const got = await attempt(() => engine.run(sql));
  const same =
    typeof want === "string" || typeof got === "string"
      ? want === got
      : compareStrictResults(want, got, { sortMode: sorted ? "nosort" : "rowsort", checkColumnNames: true }).ok;
  return same ? null : `${sql}\n    sqlite: ${show(want)}\n    dinf:   ${show(got)}`;
}

class Gen {
  constructor(readonly rng: SeededRng) {}
  chance(p: number): boolean {
    return this.rng.int(0, 1000) < p * 1000;
  }
  pick<T>(xs: readonly T[]): T {
    return this.rng.pick(xs);
  }

  /** 列から作る式。q は表の別名。 */
  value(q: string): string {
    return this.pick([
      `${q}a`, `${q}b`, `${q}c`, `${q}id`, `${q}j`, `${q}a`, `${q}c`, `json(${q}j)`, `json(${q}j)`, `${q}a || ${q}c`, `${q}c COLLATE BINARY`, `abs(${q}b)`,
      `json_array(${q}id, ${q}c)`, `json_object('id', ${q}id, 'c', ${q}c, 'j', json(${q}j))`, `${q}j -> '$[0]'`, `CASE WHEN ${q}id % 2 THEN ${q}a ELSE json(${q}j) END`,
      "NULL", "1", "'k'", `(SELECT max(u.y) FROM u WHERE u.x = ${q}g)`, `jsonb(${q}j)`, ...(this.chance(0.1) ? ["x'41'", "json('{')"] : []),
    ]);
  }

  order(q: string): string {
    const n = this.pick([1, 1, 2, 3]);
    return ` ORDER BY ${Array.from({ length: n }, () => `${this.pick([this.value(q), `${q}a`, `${q}b`, `${q}c`, `${q}id`])}${this.pick(["", "", " COLLATE NOCASE", " COLLATE BINARY"])}${this.pick(["", " ASC", " DESC", " DESC"])}${this.pick(["", "", " NULLS FIRST", " NULLS LAST"])}`).join(", ")}`;
  }

  /** 集約の式。free は、行の並びを FROM が決めていないとき。並びに依る集約には、主キーで終わる ORDER BY を付ける。 */
  aggregate(q: string, over = "", free = false): string {
    const func = this.pick(["group_concat", "group_concat", "string_agg", "json_group_array", "json_group_array", "json_group_object", "jsonb_group_array", "jsonb_group_object", "count", "sum", "max", "min", "Total"]);
    const sensitive = func.includes("group_") || func === "string_agg";
    let args: string;
    let distinct = "";
    if (func === "string_agg" || (func === "group_concat" && this.chance(0.4))) args = `${this.value(q)}, ${this.pick(["','", "''", "NULL", `${q}c`, `${q}a`, "json('[1]')"])}`;
    else if (func.endsWith("object")) args = `${this.pick([`${q}c`, `${q}c`, `${q}a`, `${q}id`, "'k'"])}, ${this.value(q)}`;
    else {
      args = this.value(q);
      // 同じとみなす値 (1 と 1.0、'a' と 'A') のどれが残るかは、行の並びに依る。
      if (over === "" && (!free || func === "count") && this.chance(0.3)) distinct = "DISTINCT ";
      if ((func === "min" || func === "max") && (free || over !== "")) args = this.pick([`${q}c COLLATE BINARY`, `${q}b`, `json(${q}j)`]);
    }
    const order = over === "" && free && sensitive ? `${this.order(q)}, ${q}id` : over === "" && this.chance(0.5) ? this.order(q) : "";
    // JSONB を文字列につなぐと UTF-8 でないバイト列になり、D∞ の TEXT では表せない。
    if (func === "group_concat" || func === "string_agg") args = args.replaceAll("jsonb(", "json(");
    const filter = this.chance(0.3) ? ` FILTER (WHERE ${this.pick([`${q}id % 3`, `${q}b > 0`, `${q}a IS NOT NULL`, `${q}c <> 'a'`, "0", `${q}g IN (SELECT x FROM u)`])})` : "";
    const call = `${func}(${distinct}${args}${order})${filter}${over}`;
    if (func.startsWith("jsonb") || (args.includes("jsonb") && !func.startsWith("json"))) return `hex(${call})`;
    return over === "" ? this.pick([call, call, call, `json_array(${call})`, `length(${call})`, `coalesce(${call}, 'none')`]) : call;
  }

  /** FROM。free でないものは、行の並びを問い合わせが決めている。 */
  source(): { from: string; q: string; free?: boolean } {
    return this.pick([
      { from: "t", q: "", free: true },
      { from: "t", q: "t.", free: true },
      { from: `(SELECT * FROM t ORDER BY ${this.pick(["a", "b DESC", "c", "c COLLATE BINARY DESC", "abs(b)"])}, id${this.pick(["", " DESC"])}) s`, q: "s." },
      { from: `(SELECT * FROM t ORDER BY b, id DESC LIMIT ${this.rng.int(0, 25)}) s`, q: "s." },
      { from: `(SELECT * FROM t WHERE id > ${this.rng.int(0, 60)}) s`, q: "", free: true },
    ]);
  }

  query(): { sql: string; sorted: boolean } {
    const { from, q, free } = this.source();
    const where = this.chance(0.3) ? ` WHERE ${this.pick([`${q}g = ${this.rng.int(0, 5)}`, `${q}b > 0`, `${q}id < 30`, "0", `${q}c = 'b'`])}` : "";
    const aggs = Array.from({ length: this.rng.int(1, 4) }, () => this.aggregate(q, "", free));
    switch (this.rng.int(0, 5)) {
      case 0:
        return { sql: `SELECT ${aggs.join(", ")} FROM ${from}${where}`, sorted: true };
      case 1:
      case 2:
        return { sql: `SELECT ${q}g, ${aggs.join(", ")} FROM ${from}${where} GROUP BY ${q}g${this.chance(0.3) ? ` HAVING ${this.aggregate(q, "", free)} IS NOT NULL` : ""}`, sorted: false };
      case 3:
        return { sql: `SELECT ${q}c COLLATE BINARY, ${aggs.join(", ")} FROM ${from}${where} GROUP BY ${q}c COLLATE BINARY, ${q}g % 2 ORDER BY ${q}c COLLATE BINARY, ${q}g % 2`, sorted: true };
      default: {
        // Drizzle の関係問い合わせと同じ、相関した副問い合わせの集約。
        const open = this.chance(0.5);
        const inner = open ? "t" : `(SELECT * FROM t WHERE t.g = u.x ORDER BY t.b DESC, t.id LIMIT ${this.rng.int(1, 6)}) t`;
        return { sql: `SELECT u.x, (SELECT ${this.aggregate("t.", "", open)} FROM ${inner} WHERE t.g = u.x) AS v FROM u ORDER BY u.rowid`, sorted: true };
      }
    }
  }

  window(): string {
    const over = ` OVER (${this.pick(["", "PARTITION BY g ", "PARTITION BY g % 2 "])}ORDER BY ${this.pick(["id", "b, id", "c DESC, id"])}${this.pick(["", " ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING", " ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING", " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"])})`;
    let agg = this.aggregate("", over);
    // SQLite の逆関数は、名前が NULL の行を外すときに、別の組を 1 つ消す。
    while (agg.includes("group_object")) agg = this.aggregate("", over);
    // jsonb_* の空の結果は、行が一度も入っていなければ文面、入ったあとで外れたのなら JSONB になる。どちらかは SQLite の計算の仕方に依る。
    agg = agg.replace(/^hex\(jsonb/, "json(jsonb");
    // 空文字列を外すときの SQLite の逆関数は、つないだ文字列を 1 文字多く削る。空文字列だけの結果は長さ 1 の "\\0" になる。
    const concat = agg.includes("concat") || agg.includes("string_agg");
    return `SELECT id, ${agg} FROM ${concat ? "(SELECT id, g, nullif(a, '') AS a, b, c, j FROM t) t" : "t"}`;
  }
}

function setupSql(seed: number, rows: number): string[] {
  const g = new Gen(new SeededRng(seed));
  const out = ["CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, a, b REAL, c TEXT COLLATE NOCASE, j TEXT)", "CREATE TABLE u (x INTEGER, y TEXT)"];
  for (let i = 1; i <= rows; i++) {
    const a = g.pick(["NULL", "1", "1.0", "2", "-3", "2.5", "'x'", "'X'", "'a\"b'", "'1'", "'é'", "''"]);
    const c = g.pick(["NULL", "'a'", "'A'", "'b'", "'B'", "'c'", "'q\"'"]);
    const j = g.pick(["NULL", "'[1,2]'", `'{"a":[1,{"b":null}]}'`, "'\"s\"'", "'3'", "' [ 1 , 2 ] '", "'[]'"]);
    out.push(`INSERT INTO t VALUES (${i * 3 - (i % 2)}, ${g.pick(["NULL", "0", "1", "2", "3", "4"])}, ${a}, ${g.pick(["NULL", "0", "1", "-1", "2.5", "-2.5", "7"])}, ${c}, ${j})`);
  }
  for (const x of ["0", "1", "2", "2", "9", "NULL"]) out.push(`INSERT INTO u VALUES (${x}, ${g.pick(["'p'", "'q'", "NULL"])})`);
  return out;
}

describe.each(SEEDS)("並びに依る集約 (種 %i)", (SEED) => {
  const oracle = new SqliteOracle();
  const engine = new SqlEngine(new InMemTxnClient({ regionSpans: buildRandomRegionSpans(SEED, 4), maxBatchRows: 3 }));
  const plain = new SqlEngine(new InMemTxnClient(), { disableOptimizations: true });

  beforeAll(async () => {
    for (const sql of setupSql(SEED, 40)) {
      oracle.exec(sql);
      await engine.run(sql);
      await plain.run(sql);
    }
  });
  afterAll(() => oracle.close());

  it("集約: 値・記憶クラス・誤りの文言", async () => {
    const g = new Gen(new SeededRng(SEED + 1));
    const failures: string[] = [];
    for (let i = 0; i < 800; i++) {
      const { sql, sorted } = g.query();
      for (const e of i % 4 === 0 ? [engine, plain] : [engine]) {
        const d = await diff(oracle, e, sql, sorted);
        if (d) failures.push(d);
      }
    }
    expect(failures.slice(0, 8).join("\n"), `${failures.length} failures`).toBe("");
  });

  it("窓: 値・記憶クラス・誤りの文言", async () => {
    const g = new Gen(new SeededRng(SEED + 2));
    const failures: string[] = [];
    for (let i = 0; i < 200; i++) {
      const d = await diff(oracle, engine, g.window(), false);
      if (d) failures.push(d);
    }
    expect(failures.slice(0, 8).join("\n"), `${failures.length} failures`).toBe("");
  });

  it("同じ取引で書いた行も、同じ並びに混ざる", async () => {
    const o = new SqliteOracle();
    const e = new SqlEngine(new InMemTxnClient({ regionSpans: buildRandomRegionSpans(SEED + 9, 4), maxBatchRows: 3 }));
    const failures: string[] = [];
    const both = async (sql: string): Promise<void> => {
      o.exec(sql);
      await e.run(sql);
    };
    for (const sql of setupSql(SEED + 4, 20)) await both(sql);
    await both("BEGIN");
    for (const sql of [
      "INSERT INTO t VALUES (4, 1, 'new', 1, 'a', '[9]'), (100, 2, 'new', NULL, 'b', NULL), (-5, 1, 2, 3, NULL, '{}')",
      "UPDATE t SET a = json_array(a), id = id + 1000 WHERE g = 2",
      "DELETE FROM t WHERE b < 0",
    ]) {
      await both(sql);
    }
    const g = new Gen(new SeededRng(SEED + 5));
    for (let i = 0; i < 100; i++) {
      const { sql, sorted } = g.query();
      const d = await diff(o, e, sql, sorted);
      if (d) failures.push(d);
    }
    await both("ROLLBACK");
    o.close();
    expect(failures.slice(0, 8).join("\n"), `${failures.length} failures`).toBe("");
  });
});

describe("並びに依る集約の決まった形", () => {
  const setup = [
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a, b)",
    "INSERT INTO t VALUES (1, 'x', 3), (2, NULL, 1), (3, 'y', 2), (4, 'x', NULL)",
    "CREATE TABLE e (a, b)",
  ];

  it("行のない集約、引数の数、使えない場所の誤り", async () => {
    const oracle = new SqliteOracle();
    const engine = new SqlEngine(new InMemTxnClient({ regionSpans: buildRandomRegionSpans(3, 4) }));
    for (const sql of setup) {
      oracle.exec(sql);
      await engine.run(sql);
    }
    const aggs = ["group_concat(a ORDER BY id)", "string_agg(a, '-' ORDER BY id)", "json_group_array(a ORDER BY id)", "json_group_object(a, b ORDER BY id)", "jsonb_group_array(a ORDER BY id)", "jsonb_group_object(a, b ORDER BY id)", "group_concat(a, b ORDER BY b)", "json_array(jsonb_group_array(a) FILTER (WHERE 0))"];
    const failures: string[] = [];
    for (const sql of [
      `SELECT ${aggs.join(", ")} FROM e`,
      `SELECT ${aggs.join(", ")} FROM t WHERE 0`,
      `SELECT b, ${aggs.join(", ")} FROM e GROUP BY b`,
      `SELECT ${aggs.join(", ")} FROM t WHERE id = 2`,
      "SELECT json_group_array(a) FILTER (WHERE id > 9), json_array(json_group_array(a) FILTER (WHERE id > 9)) FROM t",
      "SELECT json_group_object('k', a), json_group_object(NULL, a), json_group_object(x'41', a), json_group_object(1.5, a), json_group_object('a' || char(0) || 'b', a) FROM (SELECT * FROM t ORDER BY id)",
      "SELECT json_group_array(x'41') FILTER (WHERE id > 9) FROM t",
      "SELECT json_group_array(x'41') FROM t",
      "SELECT json_group_object('k', x'41' ORDER BY a) FROM t",
      "SELECT string_agg(a) FROM t",
      "SELECT String_Agg(*) FROM t",
      "SELECT string_agg(a, b, 1) FROM t",
      "SELECT json_group_array() FROM t",
      "SELECT json_group_array(a, b) FROM t",
      "SELECT json_group_array(*) FROM t",
      "SELECT json_group_object(a) FROM t",
      "SELECT json_group_object(DISTINCT a, b) FROM t",
      "SELECT string_agg(DISTINCT a, ',') FROM t",
      "SELECT string_agg(DISTINCT a, ',' ORDER BY a) FROM t",
      "SELECT group_concat(a ORDER BY zz) FROM t",
      "SELECT group_concat(a ORDER BY count(*)) FROM t",
      "SELECT group_concat(a ORDER BY json('x')) FROM t",
      "SELECT count(a ORDER BY json('x')), sum(b ORDER BY a), max(a ORDER BY b), min(b ORDER BY a DESC) FROM t",
      "SELECT count(a ORDER BY b), sum(b ORDER BY a), count() FROM t",
      "SELECT max(b ORDER BY a), a FROM t",
      "SELECT min(b ORDER BY a DESC), a FROM t",
      "SELECT ABS(a ORDER BY b) FROM t",
      "SELECT ABS(a, b ORDER BY b) FROM t",
      "SELECT nosuch(a ORDER BY b) FROM t",
      "SELECT max(a, b ORDER BY b) FROM t",
      "SELECT GROUP_CONCAT(a ORDER BY b) OVER () FROM t",
      "SELECT lag(a ORDER BY b) OVER () FROM t",
      "SELECT string_agg(a) OVER () FROM t",
      "SELECT json_group_object(a) OVER () FROM t",
      "SELECT group_concat(a ORDER BY 1), group_concat(a ORDER BY 1 DESC), group_concat(a ORDER BY b), group_concat(a ORDER BY b DESC) FROM (SELECT * FROM t ORDER BY id DESC)",
      "SELECT group_concat(a, b ORDER BY b DESC), group_concat(b, NULL ORDER BY id DESC) FROM t",
      "SELECT json_group_array(a ORDER BY (SELECT -x.id FROM t x WHERE x.id = t.id)) FROM t",
      "SELECT json_group_array(json_group_array(a)) FROM t",
      "SELECT json_group_array(v ORDER BY v) FROM (SELECT json_group_array(a) v FROM t GROUP BY b)",
      "SELECT json_group_array(json(v) ORDER BY v) FROM (SELECT json_group_array(a ORDER BY id DESC) v FROM t GROUP BY a)",
      "SELECT DISTINCT json_group_array(a ORDER BY b) FROM t GROUP BY id % 2 ORDER BY json_group_array(a ORDER BY b) DESC",
      "SELECT id % 2, json_group_array(a ORDER BY id) FROM t GROUP BY 1 HAVING json_group_array(a ORDER BY b) <> '[]' ORDER BY group_concat(b ORDER BY b)",
    ]) {
      const d = await diff(oracle, engine, sql, true);
      if (d) failures.push(d);
    }
    oracle.close();
    expect(failures.join("\n")).toBe("");
  });

  it.each([
    "json_group_array(a)", "json_group_object(id, a)", "group_concat(a ORDER BY b)", "json_group_array(id ORDER BY a)", "json_group_array(DISTINCT a || id)", "jsonb_group_array(a)",
  ])("%s は、演算子のメモリの上限を越えると ResourceLimitError になる", async (agg) => {
    const engine = new SqlEngine(new InMemTxnClient({ regionSpans: buildRandomRegionSpans(3, 4) }), { maxMemoryBytes: 64 * 1024 });
    await engine.run("CREATE TABLE t (id INTEGER PRIMARY KEY, a, b)");
    for (let i = 0; i < 8; i++) await engine.run(`INSERT INTO t SELECT ${i * 20} + value, printf('%01000d', value), -value FROM (${Array.from({ length: 20 }, (_, k) => `SELECT ${k} AS value`).join(" UNION ALL ")})`);
    await expect(engine.run(`SELECT ${agg} FROM t`)).rejects.toThrow(/memory limit exceeded/);
    await expect(engine.run(`SELECT ${agg} FROM t WHERE id < 5`)).resolves.toBeDefined();
  });
});
