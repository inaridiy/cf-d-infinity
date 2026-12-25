// JSON 関数の差分試験。node:sqlite を正解とし、生成した式の値・記憶クラス・誤りの文言を比べる。
//
// 見るもの:
// - 文面から JSONB への読み取り (JSON5 を含む)、経路、編集、文面への書き出し。入力は、正しいもの、JSON5 だけのもの、壊したものを混ぜる。
// - JSON の印 (subtype) がどこまで流れるか。関数の結果、CASE、COALESCE、CAST、スカラー副問い合わせ、集約の結果では残り、
//   導出表と CTE の列では消える。生成器は、JSON 関数の引数に、これらを入れ子にした式を置く。
// - 表の列を引数にして、行が複数の Region にあり、式が Region でも Worker でも評価されるとき。
//
// SQLite と比べないもの: json_valid に、JSON5 を編集した結果を渡したとき。SQLite は編集前の「JSON5 だった」という記録を、結果の文面と
// 一緒に覚えていて (jsonCacheInsert)、標準の JSON になった文面にも 0 を返す。同じ文面を別の道で作れば 1 なので、値の性質ではない。
//
// 種は JSON_SEEDS で変えられる (`node scripts/sweep.mjs test/json-functions.test.ts 1 200`)。

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { SqlEngine } from "../src/exec/engine";
import { SqliteOracle, compareStrictResults, type OracleResult } from "./oracle/sqlite-oracle";
import { DiffWorld } from "./sim/diff-world";
import { InMemTxnClient, buildRandomRegionSpans } from "./sim/inmem-txn";
import { SeededRng } from "./sim/virtual-runtime";
import { sqlInt } from "../src/value";

const SEEDS = process.env.JSON_SEEDS?.split(",").map(Number) ?? [1, 2, 3];

const lit = (s: string): string => `'${s.replaceAll("'", "''")}'`;

/** 1 文を両方で動かし、値と誤りの文言を比べる。一致なら null。 */
async function diff(oracle: SqliteOracle, engine: SqlEngine, sql: string): Promise<string | null> {
  let expected: OracleResult | string;
  try {
    expected = oracle.run(sql);
  } catch (e) {
    expected = (e as Error).message;
  }
  let actual: OracleResult | string;
  try {
    actual = await engine.run(sql);
  } catch (e) {
    actual = (e as Error).message;
  }
  if (typeof expected === "string" || typeof actual === "string") {
    if (expected === actual) return null;
    // SQLite は COLLATE の付いた定数の式を、文の先頭で 1 回だけ評価する。通らない分岐の誤りや、後ろの引数の誤りが先に出る。
    if (typeof expected === "string" && sql.includes("COLLATE")) return null;
    const show = (r: OracleResult | string): string =>
      typeof r === "string"
        ? `error: ${r}`
        : JSON.stringify(r.rows, (_, v: unknown) => (typeof v === "bigint" ? `${v}n` : v instanceof Uint8Array ? `x${Buffer.from(v).toString("hex")}` : v));
    return `${sql}\n    sqlite: ${show(expected)}\n    dinf:   ${show(actual)}`;
  }
  const cmp = compareStrictResults(expected, actual, { sortMode: /order by[^)]*$/i.test(sql) ? "nosort" : "rowsort" });
  return cmp.ok ? null : `${sql}\n    ${cmp.diff}`;
}

// ---- 入力の生成 ----

const NUMBERS = [
  "0", "-0", "1", "-1", "12", "1.0", "1.50", "-0.0", "1e2", "1E+2", "2.5e-3", "123456789012", "9007199254740993",
  "9223372036854775807", "-9223372036854775808", "9223372036854775808", "18446744073709551616", "1e400", "-1e400", "0.1", "100000000000000000000.5",
];
const NUMBERS5 = ["+1", "0x1F", "-0xff", "0xffffffffffffffff", "0x1ffffffffffffffff", ".5", "-.5", "5.", "5.e1", "+.5", "Infinity", "-Infinity", "+inf", "NaN", "nan", "QNaN"];
const BAD_NUMBERS = ["01", "-", "+", "1e", "1e+", "1.2.3", "0x", "--1", "1x", ".", "-.", "1_000", "00", "-01", "1ee2"];
const STRINGS = ['""', '"a"', '"a b"', '"é日本"', '"😀"', '"\\u0041"', '"\\ud83d\\ude00"', '"\\n\\t\\"\\\\\\/"', `"it's"`, '"\\u0000x"', '"\\ud800"', '"1"', '"null"', '"[1]"', '"\u007f"'];
const STRINGS5 = ["'a'", "'it\\'s'", "'a\"b'", '"\\x41"', '"\\v"', '"\\0"', '"a\\\nb"', '"a\tb"', "'\\\r\nz'", '"\\\u2028q"'];
const BAD_STRINGS = ['"a', "'a", '"\\q"', '"\\u12"', '"\\x4"', '"\\01"', "\"a'"];
const KEYS = ['"a"', '"b"', '"c d"', '"a.b"', '"1"', '""', '"\\u0061"', '"é"', '"a[0]"', '"\\"q"'];
const KEYS5 = ["a", "b", "$x", "_y", "'a'", "é", "\\u0061b"];
const SPACES = ["", "", "", " ", "\n", "\t "];
const SPACES5 = ["/*c*/", "//x\n", "\u00a0", "\ufeff", "\u000b", "\u3000", "/* a */ "];

class Gen {
  constructor(readonly rng: SeededRng) {}
  chance(p: number): boolean {
    return this.rng.int(0, 1000) < p * 1000;
  }
  pick<T>(xs: readonly T[]): T {
    return this.rng.pick(xs);
  }

  /** JSON の文面。five は JSON5 の書き方を、bad は誤った書き方を混ぜる確率。 */
  json(depth: number, five: number, bad: number): string {
    const sp = (): string => (this.chance(five / 2) ? this.pick(SPACES5) : this.pick(SPACES));
    const r = this.rng.int(0, 12);
    if (depth <= 0 || r < 6) {
      if (this.chance(bad)) return this.pick([...BAD_NUMBERS, ...BAD_STRINGS, "nul", "True", "undefined", "", "truex", "@"]);
      if (this.chance(five)) return this.pick([...NUMBERS5, ...STRINGS5]);
      return this.pick([this.pick(NUMBERS), this.pick(STRINGS), "null", "true", "false"]);
    }
    const n = this.rng.int(0, 4);
    const items: string[] = [];
    for (let i = 0; i < n; i++) {
      const v = `${sp()}${this.json(depth - 1, five, bad)}${sp()}`;
      if (r < 9) items.push(v);
      else {
        const k = this.chance(five) ? this.pick(KEYS5) : this.chance(bad) ? this.pick(["1", "null", "a-b", ""]) : this.pick(KEYS);
        items.push(`${sp()}${k}${sp()}${this.chance(bad / 2) ? "" : ":"}${v}`);
      }
    }
    const tail = this.chance(five / 2) ? "," : "";
    const close = this.chance(bad / 2) ? "" : r < 9 ? "]" : "}";
    return `${r < 9 ? "[" : "{"}${items.join(this.chance(bad / 4) ? ",," : ",")}${tail}${close}`;
  }

  doc(): string {
    const five = this.chance(0.4) ? 0.3 : 0;
    const bad = this.chance(0.15) ? 0.15 : 0;
    const s = this.json(3, five, bad);
    return this.chance(0.05) ? `${s}${this.pick([" ", " x", "/**/", "]", "\n"])}` : s;
  }

  path(): string {
    if (this.chance(0.06)) return this.pick(["", "a", "$.", "$[", "$[a]", "$a", "$..a", "$[#", "$[#-", "$.a.", '$."a', "$[-1]", "$x[0]", "$[1", "$[#-1x]", "it's"]);
    let p = "$";
    for (let n = this.rng.int(0, 4); n > 0; n--) {
      p += this.pick([".a", ".b", '."c d"', '."a.b"', ".1", '.""', '."\\u0061"', ".é", ".new", '."\\"q"', "[0]", "[0]", "[1]", "[2]", "[#]", "[#-1]", "[#-2]", "[7]", "[00]"]);
    }
    return p;
  }

  /** SQL の値。JSON でない値と、JSON 関数の結果を混ぜる。 */
  value(depth: number): string {
    if (depth <= 0 || this.chance(0.45)) {
      return this.pick([
        "NULL", "0", "1", "-7", "9223372036854775807", "1.5", "2.0", "1e20", "9e999", "-9e999", "0.1", "''", "'x'", `'a"b'`, "'[1]'", "'{\"a\":1}'",
        "'é\n'", "'null'", "x''", "x'00'", "x'6162'", "x'2b1331'", "x'7b7d'", "x'5b315d'", "x'0b'",
      ]);
    }
    return this.carrier(depth, () => (this.chance(0.75) ? this.call(depth - 1) : this.value(depth - 1)));
  }

  /** 印を渡す、または渡さない式で inner を包む。 */
  carrier(depth: number, inner: () => string): string {
    const x = inner();
    switch (this.rng.int(0, depth > 0 ? 22 : 1)) {
      case 1:
        return `+${x}`;
      case 2:
        return `(${x} COLLATE NOCASE)`;
      case 3:
        return `CAST(${x} AS ${this.pick(["TEXT", "BLOB", "INTEGER", "REAL", "NUMERIC"])})`;
      case 4:
        return `(${x} || '')`;
      case 5:
        return `CASE WHEN ${this.pick(["1", "0", "NULL"])} THEN ${x} ELSE ${this.value(depth - 1)} END`;
      case 6:
        return `coalesce(${this.pick(["NULL", "1", this.value(depth - 1)])}, ${x})`;
      case 7:
        return `ifnull(${x}, 'z')`;
      case 8:
        return `iif(${this.pick(["1", "0"])}, ${x}, ${this.value(depth - 1)})`;
      case 9:
        return `nullif(${x}, 1)`;
      case 10:
        return `${this.pick(["max", "min"])}(${x}, ${this.value(depth - 1)})`;
      case 11:
        return `(SELECT ${x})`;
      case 12:
        return `(SELECT q FROM (SELECT ${x} AS q))`;
      case 13:
        return `(WITH c AS (SELECT ${x} AS q) SELECT q FROM c)`;
      case 14:
        return `(SELECT max(${x}))`;
      case 15:
        return `likely(${x})`;
      case 16:
        return `lower(${x})`;
      case 17:
        return `(SELECT ${x} UNION ALL SELECT 1 LIMIT 1)`;
      default:
        return x;
    }
  }

  document(depth: number): string {
    if (this.chance(0.08)) return this.value(0);
    if (depth > 0 && this.chance(0.35)) return this.carrier(depth, () => this.call(depth - 1));
    return lit(this.doc());
  }

  /** 列 doc・k・v を引数に取る呼び出し。どの行でも誤りにならない形だけを作る (誤りの行が先に出るかは走査の順に依る)。 */
  columnCall(): string {
    const p = (): string => lit(this.pick(["$", "$.a", "$.b", "$[0]", "$[#-1]", "$.a[0]", "$.a.b"]));
    const v = (): string => this.pick(["v2", "k", "id", "json(doc)", "doc", "json_array(k)", `json_extract(doc, ${p()})`, `(doc -> ${p()})`, `(doc ->> ${p()})`, "NULL", "json('[1]')"]).replace("v2", "typeof(v)");
    const wrap = (x: string): string =>
      this.pick([x, x, x, `+${x}`, `coalesce(${x}, k)`, `ifnull(${v()}, ${x})`, `CASE WHEN k > 1 THEN ${x} END`, `iif(k > 2, ${x}, ${v()})`, `(SELECT ${x})`, `(${x} || '')`, `CAST(${x} AS TEXT)`, `max(${x}, ${v()})`, `nullif(${x}, k)`]);
    return wrap(
      this.pick([
        () => `json_array(${v()}, ${v()})`,
        () => `json_object('a', ${v()}, 'b', ${wrap(v())})`,
        () => `json_set(doc, ${p()}, ${v()})`,
        () => `json_insert(doc, '$.new', ${v()}, ${p()}, ${v()})`,
        () => `json_replace(doc, ${p()}, ${wrap(v())})`,
        () => `json_remove(doc, ${p()})`,
        () => `json_patch(doc, json_object('a', ${v()}))`,
        () => `json_quote(${v()})`,
        () => `json_extract(doc, ${p()})`,
        () => `json_extract(doc, ${p()}, ${p()})`,
        () => `(doc -> ${p()})`,
        () => `(doc ->> ${p()})`,
        () => `json_type(doc, ${p()})`,
        () => `json_array_length(doc, ${p()})`,
        () => "json(doc)",
        () => "json_pretty(doc)",
        () => "json_valid(doc)",
        () => `json_quote(${wrap(v())})`,
      ])(),
    );
  }

  /** どの行でも印の付く (または、どの行でも付かない) 式。等しい値のどれが代表になるかで、結果が変わらない。 */
  marked(): string {
    return this.pick(["json(doc)", "json_array(k)", "json_object('k', k)", "(doc -> '$')", "json_array(json(doc), k)", "json_quote(k)", "(doc ->> '$.a')", "typeof(v)", "json_pretty(doc)"]);
  }

  /** JSON 関数の呼び出し。 */
  call(depth: number): string {
    const text = this.textCall(depth);
    return this.chance(0.15) ? this.jsonb(text) : text;
  }

  /** jsonb_* は同じ計算で、結果の形だけが違う。 */
  jsonb(call: string): string {
    return call.replace(/^(\(?)json_(array|object|set|insert|replace|remove|patch|extract)\(/, "$1jsonb_$2(").replace(/^json\(/, "jsonb(");
  }

  textCall(depth: number): string {
    const values = (n: number): string[] => Array.from({ length: n }, () => this.value(depth));
    const path = (): string => (this.chance(0.03) ? "NULL" : lit(this.path()));
    const edits = (): string => {
      const parts = [this.document(depth)];
      for (let n = this.rng.int(0, 3); n > 0; n--) parts.push(path(), this.value(depth));
      if (this.chance(0.02)) parts.push(path());
      return parts.join(", ");
    };
    switch (this.rng.int(0, 18)) {
      case 0:
        return `json(${this.document(depth)})`;
      case 1:
      case 2:
        return `json_array(${values(this.rng.int(0, 4)).join(", ")})`;
      case 3:
      case 4: {
        const parts: string[] = [];
        for (let n = this.rng.int(0, 3); n > 0; n--) {
          parts.push(this.chance(0.03) ? this.value(0) : this.pick(["'a'", "'b'", "'a\"'", "'é'", "''"]), this.value(depth));
        }
        if (this.chance(0.03)) parts.push("'a'");
        return `json_object(${parts.join(", ")})`;
      }
      case 5:
        return `json_set(${edits()})`;
      case 6:
        return `json_insert(${edits()})`;
      case 7:
        return `json_replace(${edits()})`;
      case 8:
        return `json_remove(${[this.document(depth), ...Array.from({ length: this.rng.int(0, 3) }, path)].join(", ")})`;
      case 9:
        return `json_patch(${this.document(depth)}, ${this.document(depth)})`;
      case 10:
        return `json_quote(${this.value(depth)})`;
      case 11:
        return `json_error_position(${this.document(depth)})`;
      case 12:
        return `json_pretty(${this.document(depth)}${this.pick(["", "", ", NULL", ", '\t'", ", ''", ", '--'"])})`;
      case 13:
        return `json_valid(${this.document(0)}${this.chance(0.6) ? `, ${this.rng.int(0, 17)}` : ""})`;
      case 14:
        return `json_type(${this.document(depth)}${this.chance(0.7) ? `, ${path()}` : ""})`;
      case 15:
        return `json_array_length(${this.document(depth)}${this.chance(0.5) ? `, ${path()}` : ""})`;
      case 16:
        return `json_extract(${[this.document(depth), ...Array.from({ length: this.pick([1, 1, 1, 2, 3]) }, path)].join(", ")})`;
      default: {
        const rhs = this.chance(0.4) ? path() : this.pick(["0", "1", "-1", "-2", "'a'", "'b'", "'c d'", "'a.b'", "'[1]'", "'[#-1]'", "NULL", "''", "'1'", "1.5", "'a\"'", "'é'"]);
        return `(${this.document(depth)} ${this.pick(["->", "->>"])} ${rhs})`;
      }
    }
  }
}

describe("JSON 関数の決まった形", () => {
  /** 前の文の結果を次の文が読む並びを、最適化あり・なしと、取引の中・外で動かす。 */
  async function sequence(inTxn: boolean, statements: readonly string[]): Promise<string[]> {
    const oracle = new SqliteOracle();
    const engines = [
      new SqlEngine(new InMemTxnClient({ regionSpans: buildRandomRegionSpans(7, 4), maxBatchRows: 3 })),
      new SqlEngine(new InMemTxnClient(), { disableOptimizations: true }),
    ];
    const failures: string[] = [];
    const ddl = statements.filter((s) => s.startsWith("CREATE"));
    const rest = statements.filter((s) => !s.startsWith("CREATE"));
    for (const sql of [...ddl, ...(inTxn ? ["BEGIN", ...rest, "COMMIT"] : rest)]) {
      const expected = sql === "BEGIN" || sql === "COMMIT" ? null : sql;
      if (expected === null) {
        oracle.exec(sql);
        for (const e of engines) await e.run(sql);
        continue;
      }
      let want: OracleResult | string;
      try {
        want = oracle.run(sql);
      } catch (e) {
        want = (e as Error).message;
      }
      for (const e of engines) {
        let got: OracleResult | string;
        try {
          got = await e.run(sql);
        } catch (x) {
          got = (x as Error).message;
        }
        const ok = typeof want === "string" || typeof got === "string" ? want === got : compareStrictResults(want, got, { sortMode: "rowsort", checkColumnNames: true }).ok;
        if (!ok) failures.push(`${sql}\n  sqlite: ${JSON.stringify(want, (_, v: unknown) => (typeof v === "bigint" ? `${v}n` : v))}\n  dinf: ${JSON.stringify(got, (_, v: unknown) => (typeof v === "bigint" ? `${v}n` : v))}`);
      }
    }
    oracle.close();
    return failures;
  }

  it.each([false, true])("書き込みと RETURNING (取引の中: %s)。印は、格納した値と、一度書いてから入れる INSERT には残らない", async (inTxn) => {
    expect(
      await sequence(inTxn, [
        "CREATE TABLE a (id INTEGER PRIMARY KEY, d TEXT, e, n INTEGER)",
        "CREATE TABLE b (d TEXT, e)",
        "CREATE INDEX a_d ON a (d)",
        `INSERT INTO a VALUES (1, json('[1]'), json('{"a":2}'), json('5')) RETURNING json_array(d), json_array(e), json_array(n), typeof(n)`,
        "INSERT INTO a SELECT 2, json(d), e, 3 FROM a RETURNING json_array(d, e)",
        "INSERT INTO b SELECT json(d), json(e) FROM a RETURNING json_array(d, e)",
        "INSERT INTO b SELECT json('[3]'), json(4) RETURNING json_array(d, e)",
        "INSERT INTO b VALUES (json('[3]'), json(4)) RETURNING json_array(d, e)",
        "INSERT INTO b VALUES (json('[3]'), json(4)), (json('[3]'), NULL) RETURNING json_array(d, e)",
        "SELECT json_array(d, e, n) FROM a",
        "UPDATE a SET d = json_set(d, '$[1]', json('[9]')), e = json('[3]') RETURNING json_array(d, e)",
        "SELECT json_array(d, e, n) FROM a WHERE d = '[1,[9]]'",
        "INSERT INTO a VALUES (1, 'x', 'y', 0) ON CONFLICT (id) DO UPDATE SET d = json_insert(d, '$[#]', excluded.d), e = json(excluded.n) RETURNING json_array(d, e)",
        "UPDATE a SET d = json_set(d, 'bad', 1)",
        "UPDATE a SET d = json_set('{', '$.a', 1) WHERE id = 99",
        "SELECT * FROM a",
        "DELETE FROM a WHERE json_extract(d, '$[0]') = 1 AND id = 2 RETURNING json_array(json(d))",
        "SELECT * FROM b",
      ]),
    ).toEqual([]);
  });

  // SQLite は、行に依らない項を行を読む前に調べる。どの項が先に書いてあっても、残りの項は評価しない。
  it("絞り込みの定数の項が真でなければ、JSON でない行を読まない", async () => {
    const w = new DiffWorld(1);
    try {
      await w.checkAll(["CREATE TABLE d (id INTEGER PRIMARY KEY, j, k)", `INSERT INTO d VALUES (1, '{"a":1}', 1), (2, 'x', 2), (3, NULL, 1)`]);
      const optimized = w.engines.filter((e) => e.name !== "最適化なし");
      for (const v of [null, sqlInt(0n), sqlInt(1n)])
        for (const where of ["?1 AND json_extract(j, '$.a') = 1", "json_extract(j, '$.a') = 1 AND ?1", "k = 1 AND ?1 AND json_extract(j, '$.a') = 1", "j = 'x' AND ?1 AND json_extract(j, '$.a') = 1"])
          for (const sql of [`SELECT id FROM d WHERE ${where}`, `SELECT d.id FROM d JOIN d AS e ON e.id = d.id AND ${where.replace(/\b([jk])\b/g, "d.$1")}`]) {
            const answer = (run: () => unknown) => Promise.resolve().then(run).then((r) => JSON.stringify((r as { rows: { value: bigint }[][] }).rows.map((x) => String(x[0]!.value)).sort()), (e: Error) => e.message);
            const want = await answer(() => w.oracle.run(sql, [v]));
            for (const { name, engine } of optimized) expect(await answer(() => engine.run(sql, [v])), `[${name}] ${sql} -- ${v?.value}`).toBe(want);
          }
    } finally {
      w.close();
    }
  });

  it("引数の数の誤りは、行がなくても出る。選ばれない引数は評価しない", async () => {
    expect(
      await sequence(false, [
        "CREATE TABLE a (id INTEGER PRIMARY KEY, d TEXT)",
        "SELECT json(d, 2) FROM a",
        "SELECT json_type() FROM a",
        "SELECT Json_Patch(d) FROM a",
        "SELECT json_extract(), json_extract('x'), json_remove(), json_set()",
        "SELECT json_nothing(1) FROM a",
        "SELECT abs() FROM a",
        "SELECT iif(1) FROM a",
        "SELECT coalesce(d) FROM a",
        "SELECT iif(0, 1), iif(1, 2), iif(0, 1, 0, 2, 3), iif(0, 1, 1, 2), iif(NULL, 1)",
        "SELECT coalesce(1, json('x')), ifnull(2, json('x')), iif(1, 3, json('x')), coalesce(NULL, (SELECT NULL), 4, (SELECT json('x')))",
        "SELECT ifnull(NULL, json('x'))",
      ]),
    ).toEqual([]);
  });

  it("深さの上限と、大きな文書", async () => {
    const nest = (n: number): string => `SELECT json_valid('${"[".repeat(n)}${"]".repeat(n)}'), json_error_position('${"[".repeat(n)}${"]".repeat(n)}')`;
    const big = `[${Array.from({ length: 3000 }, (_, i) => `{"id":${i},"t":"${"x".repeat(i % 300)}"}`).join(",")}]`;
    expect(
      await sequence(false, [
        nest(1000),
        nest(1001),
        `SELECT json_array_length('${big}'), json_extract('${big}', '$[2999].t'), length(json_remove('${big}', '$[0]')), hex(substr(json_set('${big}', '$[1500].t', 'y'), 200000, 40))`,
      ]),
    ).toEqual([]);
  });
});

describe.each(SEEDS)("JSON 関数 (種 %i)", (SEED) => {
  const oracle = new SqliteOracle();
  const engine = new SqlEngine(new InMemTxnClient({ regionSpans: buildRandomRegionSpans(SEED, 4), maxBatchRows: 3 }));
  const plain = new SqlEngine(new InMemTxnClient(), { disableOptimizations: true });

  beforeAll(async () => {
    const g = new Gen(new SeededRng(SEED));
    const setup = ["CREATE TABLE t (id INTEGER PRIMARY KEY, doc TEXT, k INTEGER, v)", "CREATE INDEX t_k ON t (k)"];
    for (let i = 1; i <= 40; i++) {
      let doc = g.json(3, i % 3 === 0 ? 0.3 : 0, 0);
      while (doc.length > 2000 || oracle.queryScalar(`SELECT json_error_position(${lit(doc)}) = 0`)?.value !== 1n) doc = g.json(2, 0, 0);
      setup.push(`INSERT INTO t VALUES (${i * 7}, ${i % 11 === 0 ? "NULL" : lit(doc)}, ${i % 5}, ${g.value(0)})`);
    }
    for (const sql of setup) {
      oracle.exec(sql);
      await engine.run(sql);
      await plain.run(sql);
    }
  });
  afterAll(() => oracle.close());

  it("定数の式: 値・記憶クラス・誤りの文言", async () => {
    const g = new Gen(new SeededRng(SEED + 1));
    const failures: string[] = [];
    for (let i = 0; i < 4000; i++) {
      let e = g.call(2);
      // JSONB を TEXT に直すと UTF-8 でないバイト列になり、D∞ の TEXT (JS の文字列) では表せない。
      if (/CAST\(|lower\(|\|\| ''/.test(e)) e = e.replaceAll("jsonb", "json");
      // 結果のバイト列は次の試験で比べる。ここでは入れ子にするので、SQLite が編集の途中の JSONB を覚えていて使い回し、同じ JSON の
      // 別の綴り (16 進の整数、エスケープの要らない文字列) が結果に出ることがある。
      const d = await diff(oracle, engine, `SELECT ${/^jsonb/.test(e) ? `json(${e})` : e}`);
      if (d) failures.push(d);
    }
    expect(failures.slice(0, 10).join("\n"), `${failures.length} failures`).toBe("");
  });

  it("jsonb_*: 結果のバイト列", async () => {
    const g = new Gen(new SeededRng(SEED + 3));
    const failures: string[] = [];
    for (let i = 0; i < 1500; i++) {
      const d = await diff(oracle, engine, `SELECT ${g.jsonb(g.textCall(0))}`);
      if (d) failures.push(d);
    }
    expect(failures.slice(0, 10).join("\n"), `${failures.length} failures`).toBe("");
  });

  it("表の列の式: 選択・絞り込み・並べ替え・グループ化・結合と、導出表の列", async () => {
    const g = new Gen(new SeededRng(SEED + 2));
    const failures: string[] = [];
    for (let i = 0; i < 500; i++) {
      const e = (): string => g.columnCall();
      const sql = g.pick([
        () => `SELECT id, ${e()} FROM t`,
        () => `SELECT id, ${e()} FROM t WHERE k = ${g.pick([0, 1, 2, 9])}`,
        () => `SELECT id FROM t WHERE ${e()} IS NOT NULL ORDER BY id`,
        () => `SELECT id, ${e()} AS x FROM t ORDER BY x, id LIMIT 7`,
        () => `SELECT id, json_array(x) FROM (SELECT id, ${e()} AS x FROM t) ORDER BY id`,
        () => `SELECT id, json_array(x) FROM (SELECT id, ${e()} AS x FROM t ORDER BY k, id LIMIT 99)`,
        () => `SELECT json_array(x) FROM (SELECT DISTINCT ${g.marked()} AS x FROM t)`,
        () => `WITH c AS (SELECT id, ${e()} AS x FROM t) SELECT a.id, json_array(a.x, b.x) FROM c a JOIN c b ON a.id = b.id`,
        () => `SELECT t.id, json_array(d.x) FROM t LEFT JOIN (SELECT id, ${e()} AS x FROM t WHERE k = 1) d ON d.id = t.id`,
        () => `SELECT json_array(x) FROM (SELECT ${e()} AS x FROM t UNION ALL SELECT ${e()} FROM t WHERE k = 2)`,
        () => `SELECT json_array(${e()}), count(*) FROM t GROUP BY id`,
        () => {
          const x = g.marked();
          return `SELECT json_array(${x}), count(*) FROM t GROUP BY ${x}`;
        },
        () => `SELECT json_array(max(${g.marked()})), json_array(min(${g.marked()})) FROM t`,
        () => `SELECT k, json_array(max(${g.marked()})) FROM t GROUP BY k`,
        () => `SELECT id, json_array((SELECT ${e()} FROM t i WHERE i.id = t.id)) FROM t`,
        () => `SELECT id, json_array((SELECT ${e().replaceAll("doc", "i.doc")} FROM t i WHERE i.id = t.id)) FROM t`,
        () => `SELECT id, json_array((SELECT max(${g.marked().replaceAll("doc", "i.doc")}) FROM t i WHERE i.k = t.k)) FROM t`,
        () => {
          // 並べ替えが要るかどうかで、印の残り方が変わる (id は主キー、k は索引、v には索引がない)。
          const where = g.pick(["i.k = t.k", "i.id = t.id", "i.id > t.id", "i.k = 2", "1"]);
          // 主キーの範囲と索引の並びが両方あるときは、SQLite が費用で選ぶので比べない。
          const order = where === "i.id > t.id" ? g.pick(["i.id", "i.id DESC", "i.v, i.id"]) : g.pick(["i.id", "i.id DESC", "i.k, i.id", "i.k DESC, i.id DESC", "i.k, i.id DESC", "i.v, i.id", "typeof(i.v), i.id", "i.k + 0, i.id"]);
          return `SELECT id, json_array((SELECT ${g.marked().replaceAll("doc", "i.doc").replaceAll("k)", "i.k)")} FROM t i WHERE ${where} ORDER BY ${order} LIMIT 1)) FROM t`;
        },
        () => `SELECT id, json_array((SELECT json(doc) ${g.pick(["UNION SELECT json(doc)", "UNION ALL SELECT 1", "EXCEPT SELECT 1", "INTERSECT SELECT json(doc)"])} LIMIT 1)) FROM t WHERE k > 0`,
        () => `SELECT id, CASE WHEN k = 1 THEN ${e()} ELSE json_array(${e()}, k) END FROM t`,
      ])();
      for (const [label, en] of [["on", engine], ["off", plain]] as const) {
        const d = await diff(oracle, en, sql);
        if (d) failures.push(`[${label}] ${d}`);
      }
    }
    expect(failures.slice(0, 10).join("\n"), `${failures.length} failures`).toBe("");
  });
});
