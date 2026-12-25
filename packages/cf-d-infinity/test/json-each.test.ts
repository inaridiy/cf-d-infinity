// 表値関数 json_each / json_tree (と jsonb_*) の差分試験。node:sqlite を正解とする。
//
// 見るもの:
// - 行の並び、全部の列 (隠れた json・root・rowid を含む)、経路の引数、JSON5、JSONB、壊れた文書の誤り。
// - 引数が左の表の列を指す結合 (カンマ、JOIN ... ON、LEFT JOIN)、相関した副問い合わせの中、値の印 (subtype) の流れ。
// - `x IN (SELECT value FROM json_each(?))` が、値の IN と同じに索引を引き、表の大きさに比例して読まないこと。親和性・照合・
//   NULL・重複する値のときの答え。
//
// 種は JSON_EACH_SEEDS で変えられる (`node scripts/sweep.mjs test/json-each.test.ts 1 200`)。

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlText, type SqlValue } from "../src/value";
import { SqliteOracle, compareStrictResults, type OracleResult } from "./oracle/sqlite-oracle";
import { DiffWorld } from "./sim/diff-world";
import { InMemTxnClient, buildRandomRegionSpans } from "./sim/inmem-txn";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.JSON_EACH_SEEDS?.split(",").map(Number) ?? [1, 2, 3];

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

async function diff(oracle: SqliteOracle, engine: SqlEngine, sql: string, params: readonly SqlValue[] = []): Promise<string | null> {
  const want = await attempt(() => oracle.run(sql, params));
  const got = await attempt(() => engine.run(sql, params));
  const same =
    typeof want === "string" || typeof got === "string"
      ? want === got
      : compareStrictResults(want, got, { sortMode: / ORDER BY [^)]*$/.test(sql) ? "nosort" : "rowsort", checkColumnNames: true }).ok;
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

  json(depth: number): string {
    const r = this.rng.int(0, 10);
    if (depth <= 0 || r < 3) return this.pick(["null", "true", "false", "0", "-1", "2.50", "1e3", '"a"', '"a b"', '"\\u00e9\\n"', '""', "0x1F", "'s'", "+5", '"1"', "NaN"]);
    const items = Array.from({ length: this.rng.int(0, 4) }, () => this.json(depth - 1));
    if (r < 7) return `[${items.join(this.pick([",", ", "]))}]`;
    return `{${items.map((v) => `${this.pick(['"a"', '"b"', '"a.b"', '"c d"', '"1x"', "k", '""', '"\\u0061"', '"q\\"r"', "é"])}:${v}`).join(",")}}`;
  }

  /** 引数に書く文書。t の列、定数、JSONB、壊れたもの。 */
  doc(q: string | null): string {
    const lit = `'${this.json(3).replaceAll("'", "''")}'`;
    if (q !== null && this.chance(0.8)) return this.pick([`${q}tags`, `${q}doc`, `${q}doc`, `jsonb(${q}doc)`, `${q}doc -> '$.a'`, `json_array(${q}id, ${q}name)`, `(SELECT x.doc FROM t x WHERE x.id = ${q}id)`]);
    return this.pick([lit, lit, lit, `jsonb(${lit})`, "NULL", "'[1,2'", "5", "x'0b'", ...(this.chance(0.1) ? ["x'ff'", "''"] : [])]);
  }

  call(q: string | null): string {
    const root = this.chance(0.35) ? `, ${this.pick(["'$'", "'$[0]'", "'$.a'", "'$.a[1]'", "'$[#-1]'", "'$.\"a.b\"'", "'$.k'", "'$.zz'", "NULL", "'bad'", "'$['"])}` : "";
    return `${this.pick(["json_each", "json_each", "json_tree", "json_tree", "jsonb_each", "jsonb_tree"])}(${this.doc(q)}${root})`;
  }

  column(q: string): string {
    return this.pick([`${q}key`, `${q}value`, `${q}value`, `${q}type`, `${q}atom`, `${q}parent`, `${q}fullkey`, `${q}path`, `${q}rowid`, `json_array(${q}value)`, `typeof(${q}value)`, `${q}key || ''`]);
  }

  condition(q: string): string {
    return this.pick([`${q}value = 'a'`, `${q}type = 'integer'`, `${q}type <> 'object'`, `${q}atom IS NOT NULL`, `${q}key = 0`, `${q}key = 'a'`, `${q}value > 1`, `${q}parent IS NULL`, `${q}path = '$'`, "1", "0"]);
  }

  query(): string {
    const cols = (q: string) => Array.from({ length: this.rng.int(1, 4) }, () => this.column(q)).join(", ");
    switch (this.rng.int(0, 12)) {
      case 0:
        return `SELECT *, json, root, rowid FROM ${this.call(null)} ORDER BY rowid`;
      case 1:
        return `SELECT ${cols("j.")} FROM ${this.call(null)} AS j WHERE ${this.condition("j.")} ORDER BY j.rowid LIMIT ${this.rng.int(0, 5)}`;
      case 2:
        return `SELECT t.id, ${cols("j.")} FROM t, ${this.call("t.")} j${this.chance(0.5) ? ` WHERE j.key IS NOT NULL OR ${this.condition("j.")}` : ""}`;
      case 3:
        return `SELECT t.id, j.* FROM t JOIN ${this.call("t.")} j ON ${this.condition("j.")} WHERE t.id < ${this.rng.int(0, 60)} ORDER BY t.id DESC, j.rowid`;
      case 4:
        return `SELECT t.id, ${cols("j.")} FROM t LEFT JOIN ${this.call("t.")} j ON ${this.condition("j.")}${this.chance(0.3) ? " WHERE j.key IS NULL" : ""} ORDER BY t.id, j.rowid`;
      case 5:
        return `SELECT t.id, a.key, b.value FROM t JOIN ${this.pick(["json_each", "json_tree"])}(t.doc) a JOIN ${this.pick(["json_each", "json_tree"])}(t.doc, a.fullkey) b WHERE t.name <> 'zz'`;
      case 6:
        return `SELECT id, (SELECT ${this.pick(["count(*)", "max(value)", "json_group_array(value ORDER BY j.rowid)", "group_concat(atom ORDER BY j.rowid DESC)", "value"])} FROM ${this.call("t.")} j WHERE ${this.condition("")}) v FROM t`;
      case 7:
        return `SELECT id FROM t WHERE ${this.pick(["", "NOT "])}EXISTS (SELECT 1 FROM ${this.call("t.")} j WHERE ${this.condition("j.")})`;
      case 8:
        return `SELECT id FROM t WHERE ${this.pick(["'a'", "1", "name", "NULL"])} ${this.pick(["", "NOT "])}IN (SELECT value FROM ${this.call("t.")})`;
      case 9:
        return `SELECT type, count(*), json_group_array(DISTINCT t.id ORDER BY t.id) FROM t, ${this.call("t.")} GROUP BY type ORDER BY type`;
      case 10:
        return `SELECT json_array(value), typeof(value) FROM (SELECT value${this.pick(["", ", key", ", rowid r"])} FROM ${this.call(null)}${this.pick(["", " LIMIT 3"])})`;
      default:
        return `SELECT t.id, j.key, u.v FROM t JOIN ${this.call("t.")} j JOIN u ON u.k = j.value ORDER BY t.id, j.rowid, u.k`;
    }
  }

  /** 値の並び。INTEGER の主キー、TEXT、NOCASE、型のない列に当たる値と、当たりそうで当たらない値。 */
  list(): string {
    const n = this.pick([0, 1, 3, 8]);
    return `[${Array.from({ length: n }, () => this.pick(["1", "2", "3", "8", "2.0", '"2"', '"8"', "null", '"a"', '"A"', '"b"', "8.5", "true", "[2]", '" 3"', "1e0", '"3.0"', "999"])).join(",")}]`;
  }

  inList(): { sql: string; params: SqlValue[] } {
    const list = this.list();
    const arg = this.chance(0.7) ? "?" : `'${list}'`;
    const fn = this.pick(["json_each", "json_each", "jsonb_each", "json_tree"]);
    const src = this.pick([
      `SELECT value FROM ${fn}(${arg})`, `SELECT value FROM ${fn}(${arg})`, `SELECT j.value FROM ${fn}(${arg}) AS j WHERE j.type <> 'null'`, `SELECT DISTINCT value FROM ${fn}(${arg}) ORDER BY 1`,
      `SELECT CAST(value AS INTEGER) FROM ${fn}(${arg})`, `SELECT CAST(value AS TEXT) FROM ${fn}(${arg})`, `SELECT value || '' FROM ${fn}(${arg})`, `SELECT +value FROM ${fn}(${arg})`, `SELECT value COLLATE NOCASE FROM ${fn}(${arg})`,
      `SELECT value FROM ${fn}(${arg}) LIMIT 2`, `SELECT v FROM (SELECT value AS v FROM ${fn}(${arg}) WHERE key < 5)`, `SELECT value FROM ${fn}(${arg}) UNION ALL SELECT 3`,
    ]);
    // 右辺が COLLATE を明示すると、SQLite の答えは左の列に索引があるかで変わる (索引を引くと索引の照合で比べる)。索引のない左辺で見る。
    const col = src.includes("COLLATE") ? this.pick(["+id", "r", "+name", "+code"]) : this.pick(["id", "id", "name", "code", "n", "n", "r", "any", "any", "+id", "name || ''"]);
    const table = this.pick(["w", "w", "w JOIN u ON u.k = w.name"]);
    const sql = `SELECT w.id, ${col} FROM ${table} WHERE ${this.pick([col, col, `${col} COLLATE NOCASE`])} ${this.pick(["IN", "IN", "NOT IN"])} (${src})${this.chance(0.3) ? " AND w.id < 40" : ""}${this.chance(0.3) ? " ORDER BY w.id LIMIT 4" : ""}`;
    return { sql, params: arg === "?" ? [sqlText(list)] : [] };
  }
}

describe.each(SEEDS)("json_each / json_tree (種 %i)", (SEED) => {
  const oracle = new SqliteOracle();
  const engine = new SqlEngine(new InMemTxnClient({ regionSpans: buildRandomRegionSpans(SEED, 4), maxBatchRows: 3 }));
  const plain = new SqlEngine(new InMemTxnClient(), { disableOptimizations: true });

  beforeAll(async () => {
    const g = new Gen(new SeededRng(SEED));
    const setup = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, tags TEXT, doc TEXT)",
      "CREATE TABLE u (k TEXT PRIMARY KEY, v)",
      "INSERT INTO u VALUES ('a', 1), ('b', 2), ('1', 3), ('A', 4)",
      "CREATE TABLE w (id INTEGER PRIMARY KEY, name TEXT, code TEXT COLLATE NOCASE, n INTEGER, r REAL, \"any\")",
      "CREATE INDEX w_name ON w (name)",
      "CREATE INDEX w_code ON w (code)",
      "CREATE UNIQUE INDEX w_n ON w (n, id)",
      'CREATE INDEX w_any ON w ("any")',
    ];
    for (let i = 1; i <= 15; i++) {
      const doc = g.json(3).replaceAll("'", "''");
      setup.push(`INSERT INTO t VALUES (${i * 5}, ${g.pick(["NULL", "'a'", "'b'"])}, ${g.pick(["NULL", "'[]'", "'[\"a\",\"b\"]'", "'[1,\"a\",null]'"])}, ${i % 7 === 0 ? "NULL" : `'${doc}'`})`);
    }
    const value = () => g.pick(["NULL", "'a'", "'A'", "'b'", "'2'", "1", "2", "3", "8", "8.5", "' 3'", "'[2]'"]);
    for (let i = 1; i <= 60; i++) setup.push(`INSERT INTO w VALUES (${i}, ${value()}, ${value()}, ${g.pick(["NULL", "1", "2", "3", "8", "'a'"])}, ${g.pick(["NULL", "1", "2.0", "8.5"])}, ${value()})`);
    for (const sql of setup) {
      oracle.exec(sql);
      await engine.run(sql);
      await plain.run(sql);
    }
  });
  afterAll(() => oracle.close());

  it("FROM の中: 値・記憶クラス・列の名前・誤りの文言", async () => {
    const g = new Gen(new SeededRng(SEED + 1));
    const failures: string[] = [];
    for (let i = 0; i < 700; i++) {
      const sql = g.query();
      for (const e of i % 4 === 0 ? [engine, plain] : [engine]) {
        const d = await diff(oracle, e, sql);
        // 最適化なしは WHERE を下ろさないので、SQLite が開かない文書も開く。壊れた文書の誤りが余分に出るのは、ここでは見ない。
        if (d && !(e === plain && /dinf: {3}error: (malformed JSON|bad JSON path)/.test(d))) failures.push(d);
      }
    }
    expect(failures.slice(0, 8).join("\n"), `${failures.length} failures`).toBe("");
  });

  it("IN の右辺: 親和性・照合・NULL・重複", async () => {
    const g = new Gen(new SeededRng(SEED + 2));
    const failures: string[] = [];
    for (let i = 0; i < 500; i++) {
      const { sql, params } = g.inList();
      for (const e of i % 4 === 0 ? [engine, plain] : [engine]) {
        const d = await diff(oracle, e, sql, params);
        if (d) failures.push(`${d}\n    params: ${show({ columns: [], rows: [params] } as unknown as OracleResult)}`);
      }
    }
    expect(failures.slice(0, 8).join("\n"), `${failures.length} failures`).toBe("");
  });
});

describe("json_each の決まった形", () => {
  const setup = ["CREATE TABLE q (id INTEGER PRIMARY KEY, tags TEXT)", `INSERT INTO q VALUES (1, '[1,2]'), (2, '[]'), (3, NULL), (4, '["a",{"b":1}]')`];

  it.each([false, true])("書き込み文の中と、同じ取引で書いた行 (取引の中: %s)", async (inTxn) => {
    const oracle = new SqliteOracle();
    const engine = new SqlEngine(new InMemTxnClient({ regionSpans: buildRandomRegionSpans(5, 4), maxBatchRows: 3 }));
    for (const s of [...setup, ...(inTxn ? ["BEGIN"] : [])]) {
      oracle.exec(s);
      await engine.run(s);
    }
    const failures: string[] = [];
    for (const sql of [
      `INSERT INTO q SELECT value + 10, json_array(value) FROM json_each('[1,2,3]') RETURNING id, tags`,
      "SELECT id, value FROM (SELECT q.id, j.value FROM q, json_each(q.tags) j) ORDER BY id, value",
      "UPDATE q SET tags = (SELECT json_group_array(value ORDER BY j.rowid DESC) FROM json_each(tags) j) RETURNING *",
      "UPDATE q SET tags = json_insert(tags, '$[#]', 'x') WHERE EXISTS (SELECT 1 FROM json_each(q.tags) WHERE value = 'a') RETURNING *",
      "DELETE FROM q WHERE id IN (SELECT value FROM json_each('[1, 2, 11, 99]')) RETURNING id",
      "SELECT * FROM q ORDER BY id",
      "SELECT value FROM json_each((SELECT tags FROM q WHERE id = 4))",
      "WITH ids AS (SELECT value FROM json_each('[3,4,4]')) SELECT q.id FROM ids JOIN q ON q.id = ids.value",
    ]) {
      const d = await diff(oracle, engine, sql);
      if (d) failures.push(d);
    }
    oracle.close();
    expect(failures.join("\n")).toBe("");
  });

  it("書き方と、名前と引数の誤り", async () => {
    const oracle = new SqliteOracle();
    const engine = new SqlEngine(new InMemTxnClient());
    for (const s of setup) {
      oracle.exec(s);
      await engine.run(s);
    }
    const failures: string[] = [];
    for (const sql of [
      "SELECT * FROM JSON_EACH('[1]') WHERE Json_Each.key = 0",
      "SELECT * FROM main.json_each('[1]')",
      "SELECT json_each.rowid, _rowid_, oid FROM json_each('[5]')",
      "SELECT j.* FROM q JOIN json_each(q.tags) j ON 1 WHERE q.id = 1",
      "SELECT q.id FROM q NATURAL JOIN json_each('[[1]]')",
      "SELECT value FROM json_each('[1,2]') WHERE json = '[3]'",
      "SELECT x.value, y.value FROM json_each('[[1,2],[3]]') x, json_each(x.value) y",
      "SELECT * FROM q, json_each('{') WHERE 0",
      "SELECT * FROM json_each('{')",
      "SELECT * FROM json_each(1, 2, 3)",
      "SELECT * FROM abs(1)",
      "SELECT * FROM q(1)",
      "SELECT value FROM json_each(tags)",
      "SELECT * FROM q JOIN (SELECT * FROM json_each(q.tags))",
      "SELECT id FROM q WHERE 1 IN json_each('[1]')",
      "SELECT id FROM q WHERE 1 IN nosuch('[1]')",
      "SELECT value FROM json_each(count(*))",
      "SELECT id FROM q WHERE id IN (SELECT value FROM json_each('[1'))",
      "SELECT id FROM q WHERE 0 AND id IN (SELECT value FROM json_each('[1'))",
    ]) {
      const d = await diff(oracle, engine, sql);
      if (d) failures.push(d);
    }
    oracle.close();
    expect(failures.join("\n")).toBe("");
    // SQLite は、WHERE の `json = ...` から引数を取る。D∞ は書き方だけで断る。
    for (const sql of ["SELECT * FROM json_each", "SELECT * FROM json_each()", "SELECT * FROM json_tree WHERE json = '[1]'"]) await expect(engine.run(sql)).rejects.toThrow(/^unsupported: table-valued function/);
  });
});

describe("再帰 CTE の腕の中", () => {
  // 作業表の行を引数に取る表値関数は、展開のたびに開き直す。前の段の結果を使い回すと、再帰が終わらない。
  it("引数が作業表の列、表の列、定数のとき", async () => {
    const w = new DiffWorld(1);
    try {
      await w.checkAll([
        "CREATE TABLE n (id INTEGER PRIMARY KEY, kids TEXT)",
        "INSERT INTO n VALUES (1, '[2,3]'), (2, '[4]'), (3, '[]'), (4, NULL), (5, '[1]')",
        `WITH RECURSIVE c(x, d) AS (SELECT '{"k":[{"k":[]},{"k":[{"k":[]}]}]}', 0 UNION ALL SELECT e.value, d + 1 FROM c JOIN json_each(c.x, '$.k') e) SELECT x, d FROM c`,
        "WITH RECURSIVE c(x) AS (SELECT '[[1,[2]],3]' UNION ALL SELECT e.value FROM c, json_each(c.x) e WHERE e.type = 'array') SELECT x FROM c",
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT e.value + c.x FROM c, json_each('[1,2]') e WHERE c.x < 4) SELECT x FROM c",
        "WITH RECURSIVE c(id) AS (SELECT 1 UNION SELECT e.value FROM c JOIN n ON n.id = c.id JOIN json_each(n.kids) e) SELECT id FROM c ORDER BY id",
        "WITH RECURSIVE c(id) AS (SELECT 1 UNION SELECT k.id FROM n p JOIN json_each(p.kids) e JOIN n k ON k.id = e.value JOIN c ON c.id = p.id) SELECT id FROM c ORDER BY id",
        "WITH RECURSIVE c(id, p) AS (SELECT 1, '1' UNION ALL SELECT e.value, p || '/' || e.value FROM c LEFT JOIN n ON n.id = c.id LEFT JOIN json_each(n.kids) e WHERE c.id IS NOT NULL) SELECT id, p FROM c ORDER BY p, id",
        // JSON の印は、作業表を通ると消える。
        "WITH RECURSIVE c(x, d) AS (SELECT json('[1]'), 0 UNION ALL SELECT json_array(x), d + 1 FROM c WHERE d < 3) SELECT x, json_array(x) FROM c",
      ]);
    } finally {
      w.close();
    }
  });
});

describe("値の並びで引くときに読む行", () => {
  async function setup(rows: number) {
    const probe = new StorageProbe();
    const c = new SimCluster<V2CoprocessorPlan>({ seed: 3, regions: 4, splitTables: [1, 2], coprocessorRunner: runV2Coprocessor, storageProbe: probe });
    const engine = new SqlEngine(c.client);
    await engine.run("CREATE TABLE item (id TEXT PRIMARY KEY, grp INTEGER, body TEXT)");
    await engine.run("CREATE INDEX item_grp ON item (grp)");
    for (let at = 0; at < rows; at += 500)
      await engine.run(`INSERT INTO item VALUES ${Array.from({ length: Math.min(500, rows - at) }, (_, k) => `('k${at + k}', ${at + k}, 'b')`).join(", ")}`);
    return { probe, c, engine };
  }
  const read = (p: StorageProbe) => p.accesses.reduce((n, a) => n + a.rows.length, 0);

  it("表の大きさに依らない。値が区間の上限 (2048) を越えても同じ", async () => {
    const { probe, c, engine } = await setup(6000);
    const run = async (sql: string, list: unknown[]) => {
      probe.accesses.length = 0;
      const r = await engine.run(sql, [sqlText(JSON.stringify(list))]);
      return { rows: r.rows.length, read: read(probe) };
    };
    const three = ["k5", "k4000", "k5", "none"];
    for (const sql of [
      "SELECT id, body FROM item WHERE id IN (SELECT value FROM json_each(?))",
      "SELECT item.id, body FROM json_each(?) j JOIN item ON item.id = j.value WHERE j.key < 2",
      "SELECT item.id, body FROM item JOIN json_each(?) j ON item.id = j.value WHERE j.key > 0",
      "WITH ids AS (SELECT DISTINCT value FROM json_each(?)) SELECT id, body FROM item WHERE id IN (SELECT value FROM ids)",
      "UPDATE item SET body = 'c' WHERE id IN (SELECT value FROM json_each(?)) RETURNING id",
    ]) {
      const r = await run(sql, three);
      expect(r.rows, sql).toBe(2);
      expect(r.read, sql).toBeLessThan(20);
    }
    const byIndex = await run("SELECT id, body FROM item WHERE grp IN (SELECT value FROM json_each(?))", [1, 5999, 7, 7]);
    expect(byIndex).toEqual({ rows: 3, read: expect.any(Number) });
    expect(byIndex.read).toBeLessThan(20);

    const many = Array.from({ length: 2500 }, (_, i) => `k${i}`);
    const big = await run("SELECT id, body FROM item WHERE id IN (SELECT value FROM json_each(?))", [...many, ...many]);
    expect(big.rows).toBe(2500);
    expect(big.read).toBeLessThan(6000);
    c.close();
  });
});
