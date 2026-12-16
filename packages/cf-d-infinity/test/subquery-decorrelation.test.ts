// 相関副問い合わせの非相関化 (src/sql/decorrelate.ts) の計画と結果の検査。
//
// 結果: 同じ問い合わせを SQLite・4 Region 最適化なし (入れ子の相関評価)・4 Region 最適化あり (非相関化) で実行し、
// 型まで厳密に一致させる (maxBatchRows = 3)。NULL を両側に、NOCASE と BINARY の列、親和性の違う列 ('1' と 1) を置く。
// 計画: 最適化ありでは HashSemiJoin / HashAntiJoin / HashAntiJoin(null-aware) / LEFT HashJoin + HashAgg に、
// 最適化なしと書き換えない形 (LIMIT・OR・sum()・2 段の相関・親和性変換) では入れ子のままになることを EXPLAIN で見る。

import { describe, expect, it } from "vitest";
import { SqlEngine } from "../src/exec/engine";
import { SqlError } from "../src/errors";
import { SqliteOracle, compareStrictResults, type OracleResult } from "./oracle/sqlite-oracle";
import { InMemTxnClient, buildRandomRegionSpans } from "./sim/inmem-txn";

const SCHEMA = [
  "CREATE TABLE o(id INTEGER PRIMARY KEY, k INTEGER, t TEXT, tn TEXT COLLATE NOCASE, v, n NUMERIC)",
  "CREATE TABLE i(id INTEGER PRIMARY KEY, k INTEGER, t TEXT, tn TEXT COLLATE NOCASE, v, x INTEGER, y REAL)",
  "CREATE TABLE big(id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
  `INSERT INTO o VALUES
    (1, 1, 'a', 'A', 1, 1.5), (2, 2, 'A', 'b', '1', 2), (3, 3, 'b', 'B', 'x', 0.5), (4, NULL, NULL, NULL, NULL, NULL),
    (5, 1, '1', 'a', 2.0, 10), (6, 5, 'c', 'C', '2', -1), (7, 2, 'B', 'z', 1, 3), (8, 4, 'a ', 'a ', '01', 4)`,
  `INSERT INTO i VALUES
    (1, 1, 'a', 'a', '1', 1, 0.5), (2, 1, 'A', 'A', 1, 2, 1.5), (3, 2, 'b', 'B', 2, NULL, 2.5), (4, NULL, 'z', NULL, NULL, 3, NULL),
    (5, 3, '1', 'c', 'x', 4, 0.25), (6, 2, 'B', 'b', '01', 5, -1.0), (7, 6, NULL, 'Z', 1.0, 1, 7.0), (8, 3, '01', 'C', 3, NULL, 0.125)`,
  // 外側のどの行とも鍵が一致しない群 (k = 99) の sum() は int64 を溢れる。入れ子の評価はこの群を集計しない。
  `INSERT INTO big VALUES (1, 99, 9223372036854775807), (2, 99, 9223372036854775807), (3, 1, 5), (4, 2, 7)`,
];

class Env {
  readonly oracle = new SqliteOracle();
  readonly off: SqlEngine;
  readonly on: SqlEngine;
  constructor(seed: number) {
    this.off = new SqlEngine(new InMemTxnClient({ regionSpans: buildRandomRegionSpans(seed, 4), maxBatchRows: 3 }), {
      disableOptimizations: true,
    });
    this.on = new SqlEngine(new InMemTxnClient({ regionSpans: buildRandomRegionSpans(seed + 1, 4), maxBatchRows: 3 }));
  }
  async exec(sql: string): Promise<void> {
    this.oracle.run(sql);
    await this.off.run(sql);
    await this.on.run(sql);
  }
  async check(sql: string): Promise<void> {
    let expected: OracleResult | undefined;
    let oracleErr: Error | undefined;
    try {
      expected = this.oracle.run(sql);
    } catch (e) {
      oracleErr = e as Error;
    }
    for (const [name, engine] of [
      ["opt-off", this.off],
      ["opt-on", this.on],
    ] as const) {
      let actual: OracleResult | undefined;
      let err: Error | undefined;
      try {
        actual = await engine.run(sql);
      } catch (e) {
        err = e as Error;
      }
      if (oracleErr) {
        expect(err, `${name} should fail like SQLite (${oracleErr.message}): ${sql}`).toBeInstanceOf(SqlError);
        continue;
      }
      if (err) throw new Error(`${name} failed on:\n${sql}\n${err.message}`);
      const cmp = compareStrictResults(expected!, actual!);
      if (!cmp.ok) {
        const plan = (await engine.explain(sql)).physical;
        throw new Error(`${name} vs SQLite mismatch on:\n${sql}\n${plan}\n${cmp.diff}`);
      }
    }
  }
  async plan(sql: string, engine: "on" | "off" = "on"): Promise<string> {
    return (await (engine === "on" ? this.on : this.off).explain(sql)).physical;
  }
}

let shared: Promise<Env> | undefined;
function env(): Promise<Env> {
  return (shared ??= (async () => {
    const e = new Env(23);
    for (const s of SCHEMA) await e.exec(s);
    return e;
  })());
}

const NESTED = /HashSemiJoin|HashAntiJoin|HashJoin\(LEFT/;

describe("非相関化: 計画 (EXPLAIN)", () => {
  const shapes: [string, RegExp][] = [
    ["SELECT id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k)", /HashSemiJoin\(keys=1\)/],
    ["SELECT id FROM o WHERE NOT EXISTS (SELECT 1 FROM i WHERE i.k = o.k AND i.x > 1)", /HashAntiJoin\(keys=1\)/],
    ["SELECT id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k AND i.y < o.n)", /HashSemiJoin\(keys=1, residual\)/],
    ["SELECT id FROM o WHERE k IN (SELECT x FROM i WHERE i.tn = o.tn)", /HashSemiJoin\(keys=2\)/],
    ["SELECT id FROM o WHERE k IN (SELECT k FROM i)", /HashSemiJoin\(keys=1\)/],
    ["SELECT id FROM o WHERE k NOT IN (SELECT x FROM i WHERE i.tn = o.tn)", /HashAntiJoin\(null-aware, keys=2\)/],
    ["SELECT id FROM o WHERE k NOT IN (SELECT k FROM i)", /HashAntiJoin\(null-aware, keys=1\)/],
    ["SELECT id, (SELECT count(*) FROM i WHERE i.k = o.k) FROM o", /HashJoin\(LEFT, keys=1\)[\s\S]*HashAgg\(mode=(full|final), groups=1, aggs=1\)/],
    ["SELECT id FROM o WHERE n > (SELECT avg(y) FROM i WHERE i.k = o.k)", /HashJoin\(LEFT, keys=1\)/],
    // 集約クエリの出力式・HAVING。外側参照は集約の出力 (群の鍵) を指すように束縛されるので、集約の上で書き換えられる。
    ["SELECT k, (SELECT count(*) FROM i WHERE i.k = o.k) FROM o GROUP BY k", /HashJoin\(LEFT, keys=1\)[\s\S]*HashAgg/],
    ["SELECT k FROM o GROUP BY k HAVING EXISTS (SELECT 1 FROM i WHERE i.k = o.k)", /HashSemiJoin\(keys=1\)[\s\S]*HashAgg/],
  ];
  for (const [sql, re] of shapes) {
    it(`最適化ありで書き換え、なしで入れ子のまま: ${sql}`, async () => {
      const e = await env();
      const on = await e.plan(sql, "on");
      expect(on, on).toMatch(re);
      const off = await e.plan(sql, "off");
      expect(off, off).not.toMatch(NESTED);
    });
  }

  const fallbacks = [
    // LIMIT / OFFSET は件数に意味があるので入れ子に残す。
    "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k LIMIT 1)",
    // OR に混ざった副問い合わせは最上位の連言ではない。
    "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k) OR id > 6",
    // sum() は外側が参照しない群でも int64 の溢れで誤りになりうる。
    "SELECT id, (SELECT sum(x) FROM i WHERE i.k = o.k) FROM o",
    // 2 段の相関 (内側の副問い合わせが外側を参照する)。
    "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k AND EXISTS (SELECT 1 FROM i i3 WHERE i3.x = o.id))",
    // 内側の鍵に親和性変換が掛かる (外側 INTEGER と内側の親和性なし) と群の等しさが比較とずれる。
    "SELECT id, (SELECT count(*) FROM i WHERE i.v = o.k) FROM o",
    // NOT IN の相関条件が等号でない。
    "SELECT id FROM o WHERE k NOT IN (SELECT x FROM i WHERE i.k > o.k)",
    // スカラー集約の相関条件が等号でない。
    "SELECT id, (SELECT max(y) FROM i WHERE i.k < o.k) FROM o",
    // 誤りを投げうる関数を引数に持つ集約。
    "SELECT id, (SELECT max(abs(x)) FROM i WHERE i.k = o.k) FROM o",
  ];
  for (const sql of fallbacks) {
    it(`入れ子に残す: ${sql}`, async () => {
      const e = await env();
      const on = await e.plan(sql, "on");
      expect(on, on).not.toMatch(NESTED);
    });
  }
});

describe("非相関化: SQLite・最適化なし・最適化ありの厳密一致", () => {
  const cases: Record<string, string[]> = {
    "EXISTS / NOT EXISTS": [
      "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k) ORDER BY id",
      "SELECT id FROM o WHERE NOT EXISTS (SELECT 1 FROM i WHERE i.k = o.k) ORDER BY id",
      "SELECT id FROM o WHERE EXISTS (SELECT * FROM i WHERE i.k = o.k AND i.x > 1 AND i.y < o.n) ORDER BY id",
      "SELECT id FROM o WHERE NOT EXISTS (SELECT 1 FROM i WHERE o.k = i.k AND i.y >= o.n) ORDER BY id",
      "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.tn = o.t) ORDER BY id",
      "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE o.t = i.tn) ORDER BY id",
      "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.t = o.t COLLATE NOCASE) ORDER BY id",
      "SELECT id FROM o WHERE NOT EXISTS (SELECT 1 FROM i WHERE i.tn = o.tn AND i.k = o.k) ORDER BY id",
      "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.v = o.k) ORDER BY id",
      "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.t = o.k) ORDER BY id",
      "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.t) ORDER BY id",
      "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.v = o.v) ORDER BY id",
      "SELECT id FROM o WHERE NOT EXISTS (SELECT 1 FROM i WHERE i.v = o.n) ORDER BY id",
      "SELECT id FROM o WHERE NOT (EXISTS (SELECT 1 FROM i WHERE i.k = o.k)) ORDER BY id",
      "SELECT o.id, j.id FROM o JOIN i j ON j.id = o.id WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k AND i.id <> j.id) ORDER BY o.id",
      "SELECT id FROM o WHERE id > 1 AND EXISTS (SELECT 1 FROM i WHERE i.k = o.k) AND NOT EXISTS (SELECT 1 FROM i WHERE i.tn = o.tn) ORDER BY id",
      "SELECT id FROM o WHERE EXISTS (SELECT DISTINCT k FROM i WHERE i.k = o.k ORDER BY k) ORDER BY id",
      "SELECT id FROM o WHERE id < 0 AND EXISTS (SELECT 1 FROM i WHERE i.k = o.k)",
      "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k LIMIT 1) ORDER BY id",
      "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k) OR id > 6 ORDER BY id",
      "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k AND EXISTS (SELECT 1 FROM i i3 WHERE i3.x = o.id)) ORDER BY id",
    ],
    "IN / NOT IN (両側の NULL・照合・親和性)": [
      "SELECT id FROM o WHERE k IN (SELECT k FROM i) ORDER BY id",
      "SELECT id FROM o WHERE k NOT IN (SELECT k FROM i) ORDER BY id",
      "SELECT id FROM o WHERE k NOT IN (SELECT k FROM i WHERE k IS NOT NULL) ORDER BY id",
      "SELECT id FROM o WHERE k NOT IN (SELECT k FROM i WHERE 0) ORDER BY id",
      "SELECT id FROM o WHERE k IN (SELECT x FROM i WHERE i.tn = o.tn) ORDER BY id",
      "SELECT id FROM o WHERE k NOT IN (SELECT x FROM i WHERE i.tn = o.tn) ORDER BY id",
      "SELECT id FROM o WHERE k NOT IN (SELECT x FROM i WHERE i.k = o.k) ORDER BY id",
      "SELECT id FROM o WHERE t IN (SELECT v FROM i) ORDER BY id",
      "SELECT id FROM o WHERE v IN (SELECT k FROM i) ORDER BY id",
      // 親和性 BLOB の列と TEXT の列は変換せずに比べる (BLOB は「親和性なし」とは別物)。
      "SELECT id FROM o WHERE v IN (SELECT t FROM i) ORDER BY id",
      "SELECT id FROM o WHERE t NOT IN (SELECT v FROM i WHERE v IS NOT NULL) ORDER BY id",
      "SELECT id FROM o WHERE v NOT IN (SELECT tn FROM i WHERE tn IS NOT NULL) ORDER BY id",
      "SELECT id FROM o WHERE v NOT IN (SELECT k FROM i WHERE k IS NOT NULL) ORDER BY id",
      "SELECT id FROM o WHERE v NOT IN (SELECT k FROM i) ORDER BY id",
      "SELECT id FROM o WHERE tn IN (SELECT t FROM i) ORDER BY id",
      "SELECT id FROM o WHERE t IN (SELECT tn FROM i) ORDER BY id",
      "SELECT id FROM o WHERE t COLLATE NOCASE NOT IN (SELECT tn FROM i WHERE tn IS NOT NULL) ORDER BY id",
      "SELECT id FROM o WHERE n IN (SELECT v FROM i WHERE i.k = o.k) ORDER BY id",
      "SELECT id FROM o WHERE k IN (SELECT DISTINCT x FROM i WHERE i.y > 0) ORDER BY id",
      "SELECT id FROM o WHERE k IN (SELECT x FROM i WHERE i.k = o.k AND i.y > o.n) ORDER BY id",
      "SELECT id FROM o WHERE k NOT IN (SELECT x FROM i WHERE i.k > o.k) ORDER BY id",
    ],
    "相関スカラー集約 (空の群の既定値・照合・親和性)": [
      "SELECT id, (SELECT count(*) FROM i WHERE i.k = o.k) FROM o ORDER BY id",
      "SELECT id, (SELECT count(x) FROM i WHERE i.k = o.k), (SELECT total(y) FROM i WHERE i.k = o.k), (SELECT avg(y) FROM i WHERE i.k = o.k) FROM o ORDER BY id",
      // NOCASE で等しい値どうしの max() はどちらの行が残るかが走査順に依るので、照合の確認は BINARY の値で行う。
      "SELECT id, (SELECT min(t) FROM i WHERE i.k = o.k), (SELECT max(t) FROM i WHERE i.k = o.k), typeof((SELECT max(y) FROM i WHERE i.k = o.k)) FROM o ORDER BY id",
      "SELECT id, (SELECT count(*) FROM i WHERE i.tn = o.t), (SELECT count(*) FROM i WHERE o.t = i.tn), (SELECT count(*) FROM i WHERE i.t = o.tn) FROM o ORDER BY id",
      "SELECT id, (SELECT count(*) FROM i WHERE i.k = o.k AND i.tn = o.tn) FROM o ORDER BY id",
      "SELECT id, (SELECT count(*) FILTER (WHERE x > 1) FROM i WHERE i.k = o.k) FROM o ORDER BY id",
      "SELECT id FROM o WHERE n > (SELECT avg(y) FROM i WHERE i.k = o.k) ORDER BY id",
      "SELECT id FROM o WHERE (SELECT count(*) FROM i WHERE i.k = o.k) = 0 ORDER BY id",
      "SELECT id, CASE WHEN id > 3 THEN (SELECT max(y) FROM i WHERE i.k = o.k) ELSE -1 END, (SELECT min(y) FROM i WHERE i.k = o.k) + 1 FROM o WHERE (SELECT count(*) FROM i WHERE i.tn = o.tn) < 2 ORDER BY id",
      // 副問い合わせの値は照合を持たないので、NOCASE 列との比較は列の照合になる。
      "SELECT id, (SELECT max(t) FROM i WHERE i.k = o.k) = 'A', (SELECT max(t) FROM i WHERE i.k = o.k) || o.tn FROM o ORDER BY id",
      "SELECT id, (SELECT max(t) FROM i WHERE i.k = o.k) = o.tn, o.tn = (SELECT min(tn) FROM i WHERE i.k = o.k) FROM o ORDER BY id",
      "SELECT id, (SELECT count(*) FROM i WHERE i.v = o.t), (SELECT count(*) FROM i WHERE i.t = o.v) FROM o ORDER BY id",
      "SELECT id, (SELECT count(*) FROM i WHERE i.v = o.k), (SELECT count(*) FROM i WHERE i.t = o.k), (SELECT count(*) FROM i WHERE i.k = o.v) FROM o ORDER BY id",
      "SELECT id, (SELECT sum(x) FROM i WHERE i.k = o.k) FROM o ORDER BY id",
      "SELECT id, (SELECT sum(x) FROM big WHERE big.k = o.k) FROM o ORDER BY id",
      "SELECT id, (SELECT max(y) FROM i WHERE i.k < o.k) FROM o ORDER BY id",
      "SELECT id FROM o WHERE id < 0 AND (SELECT count(*) FROM i WHERE i.k = o.k) = 0",
    ],
    "集約クエリの出力式・HAVING・ORDER BY の相関副問い合わせ (外側参照は集約の出力)": [
      "SELECT k, (SELECT count(*) FROM i WHERE i.k = o.k) FROM o GROUP BY k ORDER BY k",
      "SELECT k, count(*), (SELECT total(y) FROM i WHERE i.k = o.k) FROM o GROUP BY k ORDER BY k",
      "SELECT k FROM o GROUP BY k HAVING EXISTS (SELECT 1 FROM i WHERE i.k = o.k) ORDER BY k",
      "SELECT k FROM o GROUP BY k HAVING NOT EXISTS (SELECT 1 FROM i WHERE i.k = o.k) ORDER BY k",
      "SELECT k FROM o GROUP BY k HAVING k IN (SELECT x FROM i) ORDER BY k",
      "SELECT k FROM o GROUP BY k HAVING k NOT IN (SELECT x FROM i WHERE x IS NOT NULL) ORDER BY k",
      "SELECT k, sum(n) FROM o GROUP BY k HAVING sum(n) > (SELECT avg(y) FROM i WHERE i.k = o.k) ORDER BY k",
      "SELECT tn, (SELECT count(*) FROM i WHERE i.tn = o.tn COLLATE BINARY) FROM o GROUP BY tn COLLATE BINARY ORDER BY tn COLLATE BINARY",
      "SELECT k FROM o GROUP BY k ORDER BY (SELECT count(*) FROM i WHERE i.k = o.k), k",
    ],
    "結合の鍵の照合は書かれた向きで決まる (鍵を左右入れ替えても同じ)": [
      "SELECT a.id, b.id FROM o a JOIN i b ON b.tn = a.t ORDER BY 1, 2",
      "SELECT a.id, b.id FROM o a JOIN i b ON a.t = b.tn ORDER BY 1, 2",
      "SELECT a.id, b.id FROM o a LEFT JOIN i b ON b.tn = a.tn ORDER BY 1, 2",
    ],
  };
  for (const [title, sqls] of Object.entries(cases)) {
    it(title, async () => {
      const e = await env();
      for (const sql of sqls) await e.check(sql);
    });
  }
});

describe("非相関化: 乱択 (小さな値域・両側の NULL・照合と親和性の組合せ)", () => {
  // BLOB 列と TEXT 列 (変換しない)、副問い合わせの値と NOCASE 列 (列の照合) の組も生成する。
  const KEY_PAIRS: [string, string][] = [
    ["i.v", "o.t"],
    ["o.t", "i.v"],
    ["i.t", "o.v"],
    ["i.tn", "o.v"],
    ["i.k", "o.k"],
    ["o.k", "i.k"],
    ["i.tn", "o.t"],
    ["o.t", "i.tn"],
    ["i.t", "o.tn"],
    ["i.tn", "o.tn"],
    ["i.t", "o.t COLLATE NOCASE"],
    ["i.v", "o.k"],
    ["i.k", "o.v"],
    ["i.t", "o.k"],
    ["i.k", "o.t"],
  ];
  const LOCAL = ["", " AND i.x > 1", " AND i.y IS NOT NULL", " AND i.tn <> 'b'"];
  const RESIDUAL = ["", " AND i.y < o.n", " AND i.x <> o.k"];
  const IN_PAIRS: [string, string][] = [
    ["o.t", "i.v"],
    ["o.v", "i.t"],
    ["o.v", "i.tn"],
    ["o.k", "i.x"],
    ["o.k", "i.k"],
    ["o.tn", "i.t"],
    ["o.t", "i.tn"],
    ["o.v", "i.k"],
    ["o.n", "i.y"],
  ];
  const AGGS = ["count(*)", "count(i.x)", "total(i.y)", "avg(i.y)", "min(i.y)", "max(i.x)", "count(*) FILTER (WHERE i.x > 1)"];

  for (const seed of [1, 2, 3]) {
    it(`seed ${seed}: 生成した EXISTS / NOT EXISTS / IN / NOT IN / スカラー集約が 3 者で一致する`, async () => {
      const { SeededRng } = await import("./sim/virtual-runtime");
      const rng = new SeededRng(seed);
      const pick = <T,>(xs: readonly T[]): T => rng.pick(xs);
      const e = new Env(100 + seed);
      const ks = ["NULL", "0", "1", "2", "3"];
      const ts = ["NULL", "'a'", "'A'", "'b'", "'1'", "'a '"];
      const vs = ["NULL", "1", "'1'", "2.0", "'x'", "'01'"];
      await e.exec("CREATE TABLE o(id INTEGER PRIMARY KEY, k INTEGER, t TEXT, tn TEXT COLLATE NOCASE, v, n NUMERIC)");
      await e.exec("CREATE TABLE i(id INTEGER PRIMARY KEY, k INTEGER, t TEXT, tn TEXT COLLATE NOCASE, v, x INTEGER, y REAL)");
      for (let r = 1; r <= 14; r++) {
        await e.exec(`INSERT INTO o VALUES (${r}, ${pick(ks)}, ${pick(ts)}, ${pick(ts)}, ${pick(vs)}, ${pick(["NULL", "0.5", "1", "2", "'3'"])})`);
        await e.exec(`INSERT INTO i VALUES (${r}, ${pick(ks)}, ${pick(ts)}, ${pick(ts)}, ${pick(vs)}, ${pick(ks)}, ${pick(["NULL", "0.5", "1.0", "2.5", "-1.0"])})`);
      }
      let rewritten = 0;
      for (let q = 0; q < 60; q++) {
        const [a, b] = pick(KEY_PAIRS);
        const corr = `${a} = ${b}${rng.bool(0.3) ? ` AND ${pick(KEY_PAIRS).join(" = ")}` : ""}`;
        const kind = rng.int(0, 7);
        let sql: string;
        if (kind === 0 || kind === 1) {
          sql = `SELECT id FROM o WHERE ${kind === 1 ? "NOT " : ""}EXISTS (SELECT 1 FROM i WHERE ${corr}${pick(LOCAL)}${pick(RESIDUAL)}) ORDER BY id`;
        } else if (kind === 2 || kind === 3) {
          const [lhs, rhs] = pick(IN_PAIRS);
          const where = rng.bool(0.3) ? pick(LOCAL).replace(/^ AND /, "") || "1" : corr + pick(LOCAL);
          sql = `SELECT id FROM o WHERE ${lhs} ${kind === 3 ? "NOT " : ""}IN (SELECT ${rhs} FROM i WHERE ${where}) ORDER BY id`;
        } else if (kind === 4) {
          sql = rng.bool(0.3)
            ? `SELECT id, (SELECT ${pick(["max(i.t)", "min(i.tn)", "max(i.v)"])} FROM i WHERE ${corr}) = ${pick(["o.tn", "o.t", "o.v", "o.k"])} FROM o ORDER BY id`
            : `SELECT id, (SELECT ${pick(AGGS)} FROM i WHERE ${corr}${pick(LOCAL)}) FROM o ORDER BY id`;
        } else {
          // 集約クエリの上の副問い合わせ。外側参照は群の鍵 (o.k / o.tn) だけにする (裸の列はどの行が残るかに依る)。
          // NOCASE で群にした o.tn は代表値 ('a' か 'A') がどの行かに依るので、NOCASE で比べる形だけを作る。
          const [g, gcond] = pick<[string, string]>([
            ["k", `${pick(["i.k", "i.x", "i.v", "i.t"])} = o.k`],
            ["tn", pick(["i.tn = o.tn", "o.tn = i.t", "o.tn = i.v"])],
          ]);
          const gcorr = `${gcond}${pick(LOCAL)}`;
          sql =
            kind === 5
              ? `SELECT ${g === "tn" ? "lower(tn)" : g}, (SELECT ${pick(AGGS)} FROM i WHERE ${gcorr}) FROM o GROUP BY ${g} ORDER BY 1`
              : `SELECT count(*) FROM o GROUP BY ${g} HAVING ${rng.bool() ? "NOT " : ""}EXISTS (SELECT 1 FROM i WHERE ${gcorr}) ORDER BY 1`;
        }
        await e.check(sql);
        if (NESTED.test(await e.plan(sql))) rewritten++;
      }
      // 生成した問い合わせの多くが実際に書き換え後の計画を通っていること (空振りの検査でないこと)。
      expect(rewritten).toBeGreaterThan(35);
    });
  }
});
