// SQLite 互換の監査: 式の親和性・照合、集約の外側参照、実 sqllogictest の厳密差分。
//
// 各問い合わせを SqliteOracle (node:sqlite)・4 Region 最適化なし・4 Region 最適化ありの 3 つで実行し、型まで
// 厳密に一致させる (maxBatchRows = 3)。同じ問い合わせを索引なしと索引ありで 2 回流す (索引の鍵の作り方が
// 比較の親和性を別の経路で決めていないかを見る)。
//
// 不変条件ごとの節:
// 1. 親和性 (SQLite datatype3 §4.2・sqlite3CompareAffinity): BLOB 親和性の列 (型なし・BLOB 型) と「親和性なし」の式
//    (リテラル・関数・集約・演算の結果) は別物。TEXT と BLOB の列どうしは変換しない。TEXT と親和性なしは TEXT へ。
//    集約の結果は親和性を持たない。導出表・CTE の列は内側の式の親和性 (無ければ無し)。複合問い合わせの列は
//    sqlite3SubqueryColumnTypes の規則。スカラー副問い合わせと IN (副問い合わせ) は最右の腕の式の親和性。
// 2. 照合 (sqlite3ExprCollSeq): 集約とスカラー副問い合わせの結果は同じ問い合わせの中では照合を持たない
//    (相手の照合が使われる)。導出表・CTE の列としては内側の照合、無ければ BINARY を持つ。明示 COLLATE は
//    演算子・関数を通して上へ伝わる。CAST と単項 + は内側の照合を通す。
// 3. 集約問い合わせの SELECT / HAVING / ORDER BY にある相関副問い合わせの外側参照は、集約後の行
//    (群の鍵・裸の列) を指す。
// 4. 実 sqllogictest (select4・random/*_0) を厳密差分で流す。既定は先頭の一部、SLT_FULL=1 で全件。

import { describe, expect, it } from "vitest";
import { SqlEngine } from "../src/exec/engine";
import { UnsupportedError } from "../src/errors";
import { SqliteOracle, compareStrictResults, type OracleResult } from "./oracle/sqlite-oracle";
import { InMemTxnClient, buildRandomRegionSpans } from "./sim/inmem-txn";
import { resolveSltPath, runSlt } from "./slt/runner";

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
  /** 3 者の結果を厳密に比べ、食い違いを文字列で返す (一致なら null)。 */
  async diff(sql: string): Promise<string | null> {
    const expected = this.oracle.run(sql);
    // 最上位に ORDER BY がある問い合わせだけ順序まで比べる。
    const sortMode = /ORDER BY[^)]*$/i.test(sql) ? "nosort" : "rowsort";
    const out: string[] = [];
    for (const [label, engine] of [
      ["off", this.off],
      ["on", this.on],
    ] as const) {
      let actual: OracleResult;
      try {
        actual = await engine.run(sql);
      } catch (e) {
        out.push(`[${label}] error: ${(e as Error).message}`);
        continue;
      }
      const cmp = compareStrictResults(expected, actual, { sortMode });
      if (!cmp.ok) out.push(`[${label}] ${cmp.diff}`);
    }
    return out.length === 0 ? null : `${sql}\n    ${out.join("\n    ")}`;
  }
  close(): void {
    this.oracle.close();
  }
}

/** setup を流し、queries を索引なしで比べ、indexes を作ってもう一度比べる。 */
async function auditCases(
  seed: number,
  setup: readonly string[],
  indexes: readonly string[],
  queries: readonly string[],
): Promise<void> {
  const env = new Env(seed);
  try {
    for (const s of setup) await env.exec(s);
    const failures: string[] = [];
    for (const q of queries) {
      const d = await env.diff(q);
      if (d) failures.push(`(no index) ${d}`);
    }
    for (const s of indexes) await env.exec(s);
    for (const q of queries) {
      const d = await env.diff(q);
      if (d) failures.push(`(indexed) ${d}`);
    }
    expect(failures, failures.join("\n")).toEqual([]);
  } finally {
    env.close();
  }
}

describe("1. 親和性: BLOB 親和性の列と親和性なしの式を分ける", () => {
  const SETUP = [
    "CREATE TABLE a(id INTEGER PRIMARY KEY, v)",
    "CREATE TABLE b(id INTEGER PRIMARY KEY, t TEXT)",
    "CREATE TABLE c(id INTEGER PRIMARY KEY, x BLOB)",
    "CREATE TABLE n(id INTEGER PRIMARY KEY, k INTEGER)",
    "INSERT INTO a VALUES (1, 1), (2, '1'), (3, 2), (4, NULL)",
    "INSERT INTO b VALUES (1, '1'), (2, '2'), (3, 'x'), (4, NULL)",
    "INSERT INTO c VALUES (1, 1), (2, '2')",
    "INSERT INTO n VALUES (1, 1), (2, 2)",
  ];
  const INDEXES = ["CREATE INDEX a_v ON a(v)", "CREATE INDEX b_t ON b(t)", "CREATE INDEX c_x ON c(x)"];

  it("TEXT 列と BLOB 親和性の列の比較は変換しない (結合・WHERE・IN・EXISTS・CASE・BETWEEN・副問い合わせ)", async () => {
    await auditCases(101, SETUP, INDEXES, [
      "SELECT a.id, b.id FROM a, b WHERE a.v = b.t",
      "SELECT a.id, b.id FROM a JOIN b ON a.v = b.t",
      "SELECT a.id, b.id FROM a JOIN b ON b.t = a.v",
      "SELECT a.id, b.id FROM a LEFT JOIN b ON a.v = b.t",
      "SELECT a.id, b.id FROM a, b WHERE a.v < b.t",
      "SELECT c.id, b.id FROM c JOIN b ON c.x = b.t",
      "SELECT a.id, b.id, a.v = b.t FROM a, b ORDER BY a.id, b.id",
      "SELECT a.id, b.id, b.t = a.v FROM a, b ORDER BY a.id, b.id",
      "SELECT a.id, b.id, a.v IS b.t FROM a, b ORDER BY a.id, b.id",
      "SELECT a.id, b.id FROM a, b WHERE a.v IN (b.t)",
      "SELECT a.id, b.id FROM a, b WHERE b.t IN (a.v)",
      "SELECT a.id, b.id FROM a, b WHERE a.v BETWEEN b.t AND b.t",
      "SELECT a.id, b.id FROM a, b WHERE CASE a.v WHEN b.t THEN 1 ELSE 0 END",
      "SELECT a.id FROM a WHERE a.v IN (SELECT t FROM b)",
      "SELECT a.id FROM a WHERE a.v NOT IN (SELECT t FROM b WHERE t IS NOT NULL)",
      "SELECT b.id FROM b WHERE b.t IN (SELECT v FROM a)",
      "SELECT b.id FROM b WHERE b.t NOT IN (SELECT v FROM a WHERE v IS NOT NULL)",
      "SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.t = a.v)",
      "SELECT a.id FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.t = a.v)",
      "SELECT a.id, (SELECT count(*) FROM b WHERE b.t = a.v) FROM a",
      "SELECT a.id, b.id FROM a, b WHERE a.v = (SELECT b.t)",
      "SELECT a.id, b.id FROM a, b WHERE (SELECT a.v) = b.t",
      "SELECT a.id FROM a WHERE a.v IN (SELECT t FROM b UNION SELECT t FROM b)",
      "SELECT a.id, b.id FROM a, b WHERE CAST(a.v AS BLOB) = b.t",
      "SELECT a.id, b.id FROM (SELECT id, v FROM a) a, b WHERE a.v = b.t",
      "WITH w(v) AS (SELECT v FROM a) SELECT w.v, b.id FROM w, b WHERE w.v = b.t",
    ]);
  });

  it("親和性なしの式と TEXT 列は TEXT へ寄せ、数値の親和性は両側に効く (今まで通り)", async () => {
    await auditCases(102, SETUP, INDEXES, [
      "SELECT a.id, b.id FROM (SELECT id, v + 0 AS v FROM a) a, b WHERE a.v = b.t",
      "SELECT a.id, b.id FROM (SELECT id, 1 AS v FROM a) a, b WHERE a.v = b.t",
      "SELECT a.id, b.id FROM (SELECT id, '1' AS v FROM a) a JOIN b ON a.v = b.t",
      "SELECT x.v, b.id FROM (SELECT 1 AS v UNION ALL SELECT 2) x, b WHERE x.v = b.t",
      "SELECT b.id FROM b WHERE b.t = 1",
      "SELECT b.id FROM b WHERE 1 = b.t",
      "SELECT b.id FROM b WHERE b.t IN (1, 2)",
      "SELECT a.id FROM a WHERE a.v = '1'",
      "SELECT a.id FROM a WHERE a.v IN ('2', 1)",
      "SELECT a.id, n.id FROM a, n WHERE a.v = n.k",
      "SELECT b.id, n.id FROM b, n WHERE b.t = n.k",
      "SELECT b.id, n.id FROM b JOIN n ON n.k = b.t",
      "SELECT a.id FROM a WHERE a.v IN (SELECT k FROM n)",
      "SELECT b.id FROM b WHERE b.t IN (SELECT k FROM n)",
      "SELECT b.id FROM b WHERE b.t IN (SELECT v || '' FROM a)",
      "SELECT a.id FROM a WHERE a.v IN (SELECT v || '' FROM a)",
      "SELECT b.id FROM b WHERE b.t = (SELECT v || '' FROM a WHERE id = 3)",
    ]);
  });

  it("集約の結果は親和性を持たない (同じ問い合わせの中でも導出表の列としても)", async () => {
    await auditCases(
      103,
      [
        "CREATE TABLE b(id INTEGER PRIMARY KEY, t TEXT, n INTEGER, v)",
        "INSERT INTO b VALUES (1, '1', 1, '1'), (2, '2', 2, 2)",
      ],
      ["CREATE INDEX b_t ON b(t)", "CREATE INDEX b_n ON b(n)"],
      [
        "SELECT max(t) = 2 FROM b",
        "SELECT min(t) = 1 FROM b",
        "SELECT max(t) = '2' FROM b",
        "SELECT count(*) = '2' FROM b",
        "SELECT sum(n) = '3' FROM b",
        "SELECT total(n) = '3' FROM b",
        "SELECT avg(n) = '1.5' FROM b",
        "SELECT max(n) = '2' FROM b",
        "SELECT max(v) = '2' FROM b",
        "SELECT min(v) = 1 FROM b",
        "SELECT group_concat(n) = 1 FROM b WHERE id = 1",
        "SELECT * FROM (SELECT max(t) f FROM b) WHERE f = 2",
        "SELECT * FROM (SELECT count(*) f FROM b) WHERE f = '2'",
        "SELECT * FROM (SELECT max(n) f FROM b) WHERE f = '2'",
        "SELECT f FROM (SELECT max(n) f FROM b GROUP BY id) WHERE f = '2'",
        "SELECT id FROM b GROUP BY id HAVING max(n) = '2'",
        "SELECT b.id FROM b WHERE b.t = (SELECT max(n) FROM b)",
        "SELECT b.id FROM b WHERE b.n = (SELECT max(t) FROM b)",
        "SELECT b.id FROM b WHERE b.t IN (SELECT max(n) FROM b)",
        "SELECT b.id FROM b WHERE b.n IN (SELECT max(t) FROM b)",
        "SELECT x.f, b.id FROM (SELECT max(n) f FROM b GROUP BY id) x JOIN b ON x.f = b.t",
        "SELECT n, max(t) FROM b GROUP BY n HAVING n = '2'",
      ],
    );
  });

  it("複合問い合わせの列の親和性 (導出表は sqlite3SubqueryColumnTypes、副問い合わせは最右の腕)", async () => {
    await auditCases(
      104,
      [
        "CREATE TABLE b(id INTEGER PRIMARY KEY, t TEXT, n INTEGER, v)",
        "INSERT INTO b VALUES (1, '1', 1, '1'), (2, '2', 2, 2)",
      ],
      ["CREATE INDEX b_t ON b(t)", "CREATE INDEX b_v ON b(v)"],
      [
        "SELECT x.k, b.id FROM (SELECT v k FROM b UNION ALL SELECT t FROM b) x JOIN b ON x.k = b.t",
        "SELECT x.k, b.id FROM (SELECT t k FROM b UNION ALL SELECT v FROM b) x JOIN b ON x.k = b.n",
        "SELECT x.k, b.id FROM (SELECT t k FROM b UNION ALL SELECT n FROM b) x JOIN b ON x.k = b.v",
        "SELECT x.k, b.id FROM (SELECT t k FROM b UNION ALL SELECT n FROM b) x JOIN b ON x.k = b.t",
        "SELECT x.k, b.id FROM (SELECT n k FROM b UNION ALL SELECT t FROM b) x JOIN b ON x.k = b.t",
        "SELECT x.k, b.id FROM (SELECT t k FROM b UNION ALL SELECT 1 FROM b) x JOIN b ON x.k = b.n",
        "SELECT x.k, b.id FROM (SELECT 1 k UNION ALL SELECT t FROM b) x JOIN b ON x.k = b.t",
        "SELECT x.k, b.id FROM (SELECT t k FROM b UNION ALL SELECT '2' FROM b) x JOIN b ON x.k = b.n",
        "SELECT x.k, b.id FROM (SELECT n k FROM b UNION ALL SELECT '2' FROM b) x JOIN b ON x.k = b.t",
        "SELECT x.k, b.id FROM (SELECT t k FROM b UNION SELECT v FROM b) x JOIN b ON x.k = b.n",
        "SELECT x.k, b.id FROM (SELECT t k FROM b UNION ALL SELECT n FROM b UNION ALL SELECT v FROM b) x JOIN b ON x.k = b.t",
        "SELECT x.k, b.id FROM (SELECT NULL k UNION ALL SELECT n FROM b) x JOIN b ON x.k = b.t",
        "SELECT x.k, b.id FROM (SELECT CAST(t AS INTEGER) k FROM b UNION ALL SELECT '1') x JOIN b ON x.k = b.t",
        "SELECT k, count(*) FROM (SELECT v k FROM b UNION ALL SELECT t FROM b) GROUP BY k",
        "SELECT b.id FROM b WHERE b.n IN (SELECT t FROM b UNION ALL SELECT v FROM b)",
        "SELECT b.id FROM b WHERE b.t IN (SELECT n FROM b UNION ALL SELECT v FROM b)",
        "SELECT b.id FROM b WHERE b.t IN (SELECT v FROM b UNION ALL SELECT n FROM b)",
        "SELECT b.id FROM b WHERE b.v IN (SELECT n FROM b UNION SELECT t FROM b)",
        "SELECT b.id FROM b WHERE b.t = (SELECT v FROM b WHERE id = 2)",
        "SELECT b.id FROM b WHERE b.t = (SELECT n FROM b WHERE 0 UNION ALL SELECT v FROM b WHERE id = 2)",
        "SELECT b.id FROM b WHERE b.t = (SELECT v FROM b WHERE 0 UNION ALL SELECT n FROM b WHERE id = 2)",
        "SELECT b.id FROM b WHERE b.n = (SELECT v FROM b WHERE id = 2 UNION ALL SELECT t FROM b WHERE 0)",
      ],
    );
  });

  it("窓関数の結果・VALUES の列も同じ規則に従う", async () => {
    await auditCases(
      105,
      [
        "CREATE TABLE b(id INTEGER PRIMARY KEY, t TEXT, n INTEGER, v, s TEXT COLLATE NOCASE)",
        "INSERT INTO b VALUES (1, '1', 1, '1', 'a'), (2, '2', 2, 2, 'B')",
      ],
      ["CREATE INDEX b_t ON b(t)"],
      [
        "SELECT x FROM (SELECT row_number() OVER (ORDER BY id) x FROM b) WHERE x = '1'",
        "SELECT id, row_number() OVER (ORDER BY id) = '1' FROM b",
        "SELECT x, b.id FROM (SELECT max(s) OVER () x FROM b) y JOIN b ON y.x = b.s",
        "SELECT id, max(s) OVER () = 'b' FROM b",
        "SELECT column1, b.id FROM (VALUES (1), ('2')) x JOIN b ON x.column1 = b.t",
        "SELECT column1, b.id FROM (VALUES (CAST(1 AS TEXT)), (2)) x JOIN b ON x.column1 = b.n",
        "SELECT column1, b.id FROM (VALUES (CAST(1 AS TEXT)), ('2')) x JOIN b ON x.column1 = b.n",
        "SELECT b.id FROM b WHERE b.t IN (VALUES (1), (2))",
        "SELECT b.id FROM b WHERE b.v IN (VALUES ('2'))",
      ],
    );
  });
});

describe("2. 照合: 集約・スカラー副問い合わせの結果は照合を持たず、導出表の列は持つ", () => {
  const SETUP = [
    "CREATE TABLE a(id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE, t TEXT)",
    "CREATE TABLE b(id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE, t TEXT)",
    "INSERT INTO a VALUES (1, 'abc', 'abc'), (2, 'X', 'X'), (3, 'y', 'y')",
    "INSERT INTO b VALUES (1, 'ABC', 'ABC'), (2, 'Y', 'Y'), (3, 'x', 'x')",
  ];
  const INDEXES = ["CREATE INDEX a_name ON a(name)", "CREATE INDEX b_t ON b(t)", "CREATE INDEX b_name ON b(name)"];

  it("集約 min / max の結果は同じ問い合わせの中で照合を持たない (相手の照合か BINARY)", async () => {
    await auditCases(201, SETUP, INDEXES, [
      "SELECT min(name) = 'ABC' FROM a",
      "SELECT max(name) = 'Y' FROM a",
      "SELECT 'Y' = max(name) FROM a",
      "SELECT min(name), max(name) FROM a",
      "SELECT nullif(max(name), 'Y') FROM a",
      "SELECT max(name) FROM a HAVING max(name) = 'Y'",
      "SELECT max(name) m FROM a GROUP BY id HAVING max(name) = 'Y'",
      "SELECT max(name) m FROM a GROUP BY id ORDER BY m",
      "SELECT max(name) m FROM a GROUP BY id ORDER BY max(name)",
      "SELECT min(name) FROM a GROUP BY id ORDER BY 1",
      "SELECT max(name) FROM a UNION SELECT t FROM b",
      "SELECT t FROM b UNION SELECT max(name) FROM a GROUP BY id",
      "SELECT DISTINCT f FROM (SELECT max(name) f FROM a GROUP BY id UNION ALL SELECT name FROM b)",
      "SELECT f, count(*) FROM (SELECT max(name) f FROM a GROUP BY id UNION ALL SELECT name FROM b) GROUP BY f",
      "SELECT b.id FROM b WHERE b.t IN (SELECT max(name) FROM a)",
      "SELECT b.id FROM b WHERE b.name IN (SELECT max(t) FROM a)",
      // 明示 COLLATE は集約を通して伝わる。集約の比較そのもの (min / max の勝者) は引数の照合のまま。
      "SELECT max(t COLLATE NOCASE) = 'Y' FROM a",
      "SELECT min(name) COLLATE NOCASE = 'ABC' FROM a",
      "SELECT f FROM (SELECT max(t COLLATE NOCASE) f FROM a) WHERE f = 'Y'",
      "SELECT f FROM (SELECT max(t) COLLATE NOCASE f FROM a) WHERE f = 'Y'",
    ]);
  });

  it("スカラー副問い合わせの結果は照合を持たない (IN 副問い合わせの右辺は内側の式の照合)", async () => {
    await auditCases(202, SETUP, INDEXES, [
      "SELECT b.id FROM b WHERE (SELECT name FROM a WHERE id = 3) = b.t",
      "SELECT b.id FROM b WHERE b.t = (SELECT name FROM a WHERE id = 3)",
      "SELECT b.id FROM b WHERE (SELECT t FROM a WHERE id = 3) = b.name",
      "SELECT b.id FROM b WHERE b.name = (SELECT t FROM a WHERE id = 3)",
      "SELECT b.id FROM b WHERE (SELECT max(name) FROM a) = b.t",
      "SELECT b.id FROM b WHERE (SELECT max(t) FROM a) = b.name",
      "SELECT b.id FROM b WHERE (SELECT t || '' FROM a WHERE id = 3) = b.name",
      "SELECT (SELECT max(name) FROM a) = 'Y'",
      "SELECT (SELECT name FROM a WHERE id = 3) = 'Y'",
      "SELECT CASE (SELECT name FROM a WHERE id = 3) WHEN 'Y' THEN 1 ELSE 0 END",
      "SELECT b.id FROM b WHERE b.t IN (SELECT name FROM a)",
      "SELECT b.id FROM b WHERE b.name IN (SELECT t FROM a)",
      "SELECT b.id FROM b WHERE b.t NOT IN (SELECT name FROM a)",
      "SELECT b.id FROM b WHERE EXISTS (SELECT 1 FROM a WHERE a.name = b.t)",
      "SELECT b.id, (SELECT count(*) FROM a WHERE a.t = b.name) FROM b",
    ]);
  });

  it("導出表・CTE の列は内側の照合、無ければ BINARY を持つ", async () => {
    await auditCases(203, SETUP, INDEXES, [
      "SELECT * FROM (SELECT max(name) f FROM b) WHERE f = 'y'",
      "SELECT * FROM (SELECT min(name) f FROM b GROUP BY id) WHERE f = 'y'",
      "SELECT b.id, f FROM b JOIN (SELECT max(name) f FROM a) ON f = b.t",
      "SELECT b.id, f FROM b JOIN (SELECT max(name) f FROM a GROUP BY id) ON f = b.t",
      "SELECT b.id, f FROM b JOIN (SELECT max(name) f FROM a GROUP BY id) ON b.t = f",
      "SELECT b.id, x.f FROM (SELECT max(name) f FROM a GROUP BY id) x JOIN b ON x.f = b.name",
      "SELECT b.id, x.f FROM (SELECT max(t) f FROM a GROUP BY id) x JOIN b ON x.f = b.name",
      "SELECT b.id, x.f FROM (SELECT t || '' f FROM a) x JOIN b ON x.f = b.name",
      "SELECT b.id, x.f FROM (SELECT t || '' f FROM a) x JOIN b ON b.name = x.f",
      "SELECT b.id, x.f FROM (SELECT DISTINCT t || '' f FROM a) x JOIN b ON x.f = b.name",
      "SELECT b.id, f FROM b JOIN (SELECT name f FROM a) ON b.t = f",
      "SELECT f FROM (SELECT max(name) f FROM a GROUP BY id) ORDER BY f",
      "SELECT f FROM (SELECT name f FROM a) ORDER BY f",
      "WITH w AS (SELECT max(name) f FROM a) SELECT f = 'Y' FROM w",
      "WITH w AS (SELECT t || '' f FROM a) SELECT b.id, w.f FROM w JOIN b ON w.f = b.name",
      "SELECT f FROM (SELECT name COLLATE BINARY f FROM a) WHERE f = 'x'",
      "SELECT f FROM (SELECT t COLLATE NOCASE f FROM a) WHERE f = 'x'",
    ]);
  });

  it("明示 COLLATE は演算子・関数を通して伝わり、CAST と単項 + は内側の照合を通す", async () => {
    await auditCases(204, SETUP, INDEXES, [
      "SELECT a.id FROM a WHERE (t COLLATE NOCASE) || '' = 'ABC'",
      "SELECT a.id FROM a WHERE 'ABC' = (t COLLATE NOCASE) || ''",
      "SELECT a.id FROM a WHERE lower(t COLLATE NOCASE) = 'ABC'",
      "SELECT a.id FROM a WHERE substr(t COLLATE NOCASE, 1) = 'ABC'",
      "SELECT a.id FROM a WHERE CAST(name AS TEXT) = 'ABC'",
      "SELECT a.id FROM a WHERE +name = 'ABC'",
      "SELECT a.id FROM a WHERE name || '' = 'ABC'",
      "SELECT a.id, b.id FROM a JOIN b ON CAST(a.name AS TEXT) = b.t",
      "SELECT a.id, b.id FROM a JOIN b ON a.name || '' = b.t",
      "SELECT a.id, b.id FROM a JOIN b ON (a.t COLLATE NOCASE) || '' = b.t",
      "SELECT a.id, b.id FROM a JOIN b ON b.t = (a.t COLLATE NOCASE) || ''",
      "SELECT a.id, b.id FROM a JOIN b ON +a.name = b.t",
      "SELECT a.id FROM a WHERE (t COLLATE NOCASE) || '' IN ('ABC', 'Y')",
      "SELECT a.id FROM a ORDER BY (t COLLATE NOCASE) || '', id",
      "SELECT DISTINCT (t COLLATE NOCASE) || '' FROM (SELECT t FROM a UNION ALL SELECT t FROM b)",
    ]);
  });
});

describe("2b. 複合問い合わせの重複排除は照合で等しい行のうち後から来た行を残す", () => {
  // SQLite は UNION / INTERSECT / EXCEPT の行を一時索引へ上書き挿入するので、照合で等しい行は後の行が残る
  // (DISTINCT と GROUP BY は先の行)。同じ腕の中で照合が等しい行のどれが残るかは走査順に依り、走査順は
  // ORDER BY が無ければ決まらない (D∞ の表の走査は rowid 順とは限らない) ので、腕をまたぐ重複だけを置く。
  it("UNION・INTERSECT・EXCEPT の代表値が SQLite と一致する", async () => {
    await auditCases(
      205,
      [
        "CREATE TABLE a(id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE, t TEXT)",
        "CREATE TABLE b(id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE, t TEXT)",
        "INSERT INTO a VALUES (1, 'abc', 'abc'), (2, 'X', 'X'), (3, 'y', 'y'), (4, 'Q', 'q')",
        "INSERT INTO b VALUES (1, 'ABC', 'ABC'), (2, 'Y', 'Y'), (3, 'x', 'x'), (4, 'z', 'z')",
      ],
      ["CREATE INDEX a_name ON a(name)", "CREATE INDEX b_t ON b(t)"],
      [
        "SELECT name FROM a UNION SELECT t FROM b",
        "SELECT name FROM a UNION SELECT name FROM b",
        "SELECT name FROM a UNION SELECT 'zz'",
        "SELECT name FROM a INTERSECT SELECT t FROM b",
        "SELECT name FROM a EXCEPT SELECT 'zz'",
        "SELECT name FROM a UNION SELECT t FROM b UNION ALL SELECT 'q'",
        "SELECT 'q' UNION ALL SELECT name FROM a UNION SELECT t FROM b",
        "SELECT name, t FROM a UNION SELECT name, t FROM b",
        "SELECT name FROM a UNION SELECT t FROM b ORDER BY 1",
        "SELECT DISTINCT name FROM a",
      ],
    );
  });
});

describe("3. 集約問い合わせの相関副問い合わせは集約後の行を外側として見る", () => {
  const SETUP = [
    "CREATE TABLE o(id INTEGER PRIMARY KEY, k INTEGER, v INTEGER, s TEXT COLLATE NOCASE)",
    "CREATE TABLE i(id INTEGER PRIMARY KEY, k INTEGER, w INTEGER, s TEXT)",
    "INSERT INTO o VALUES (1, 1, 10, 'a'), (2, 1, 20, 'A'), (3, 2, 30, 'b'), (4, 3, 40, 'c'), (5, NULL, 50, NULL)",
    "INSERT INTO i VALUES (1, 1, 5, 'a'), (2, 2, 6, 'B'), (3, 2, 7, 'b'), (4, 4, 8, 'x'), (5, NULL, 9, NULL)",
  ];
  const INDEXES = ["CREATE INDEX i_k ON i(k)", "CREATE INDEX o_k ON o(k)"];

  it("SELECT・HAVING・ORDER BY の相関副問い合わせが群の鍵と裸の列を正しく読む", async () => {
    await auditCases(301, SETUP, INDEXES, [
      "SELECT k, (SELECT count(*) FROM i WHERE i.k = o.k) FROM o GROUP BY k",
      "SELECT (SELECT count(*) FROM i WHERE i.k = o.k) FROM o GROUP BY k",
      "SELECT k, (SELECT count(*) FROM i WHERE i.k = o.k) c FROM o GROUP BY k ORDER BY c DESC, k",
      "SELECT k FROM o GROUP BY k HAVING (SELECT count(*) FROM i WHERE i.k = o.k) > 0",
      "SELECT k, sum(v) FROM o GROUP BY k HAVING EXISTS (SELECT 1 FROM i WHERE i.k = o.k)",
      "SELECT k, sum(v) FROM o GROUP BY k HAVING NOT EXISTS (SELECT 1 FROM i WHERE i.k = o.k)",
      "SELECT k, sum(v) FROM o GROUP BY k HAVING o.k IN (SELECT k FROM i)",
      "SELECT k, sum(v) FROM o GROUP BY k HAVING o.k NOT IN (SELECT k FROM i WHERE k IS NOT NULL)",
      "SELECT k, sum(v) FROM o GROUP BY k HAVING sum(v) > (SELECT sum(w) FROM i WHERE i.k = o.k)",
      "SELECT k, (SELECT max(w) FROM i WHERE i.k = o.k) + sum(v) FROM o GROUP BY k",
      "SELECT k FROM o GROUP BY k ORDER BY (SELECT count(*) FROM i WHERE i.k = o.k), k",
      "SELECT k, EXISTS (SELECT 1 FROM i WHERE i.k = o.k) FROM o GROUP BY k",
      "SELECT k, o.k IN (SELECT k FROM i) FROM o GROUP BY k",
      "SELECT k, (SELECT count(*) FROM i WHERE i.k = o.k) FROM o GROUP BY k + 0",
      "SELECT k + 1, (SELECT count(*) FROM i WHERE i.k = o.k + 1) FROM o GROUP BY k + 1",
      "SELECT count(*), (SELECT count(*) FROM i WHERE i.k = o.k) FROM o WHERE k = 2",
      "SELECT k, (SELECT count(*) FROM i WHERE i.k = o.k), (SELECT sum(w) FROM i WHERE i.k = o.k) FROM o GROUP BY k",
      "SELECT k, (SELECT (SELECT count(*) FROM i i2 WHERE i2.k = o.k) FROM i WHERE i.k = o.k LIMIT 1) FROM o GROUP BY k",
      "SELECT k, (SELECT count(*) FROM i WHERE i.k = o.k AND i.w > (SELECT min(v) FROM o o2 WHERE o2.k = o.k) / 10) FROM o GROUP BY k",
      "SELECT DISTINCT k, (SELECT count(*) FROM i WHERE i.k = o.k) FROM o",
      "SELECT k, (SELECT count(*) FROM i WHERE i.k = o.k) FROM o GROUP BY k ORDER BY k LIMIT 2",
      "SELECT k, (SELECT count(*) FROM i WHERE i.k = o.k) FROM o WHERE v > 10 GROUP BY k",
      // NOCASE で群にした列の代表値 ('a' か 'A') はどの行が残るかに依るので、代表値に依らない形で見る。
      "SELECT lower(s), (SELECT count(*) FROM i WHERE i.s = o.s COLLATE NOCASE) FROM o GROUP BY s",
      "SELECT k, (SELECT sum(w) FROM i WHERE i.k = o.k AND i.w < o.v) FROM o GROUP BY k HAVING count(*) = 1",
      "SELECT k, (SELECT count(*) FROM i WHERE i.k = o.k) FROM o GROUP BY 1",
      "SELECT k, (SELECT count(*) FROM i WHERE i.k = o.k), row_number() OVER (ORDER BY k) FROM o GROUP BY k",
    ]);
  });

  it("副問い合わせの中の外側の列の集約 (sum(o.v) など) は形で拒否する", async () => {
    // SQLite は外側の列だけを引数に持つ集約を外側の問い合わせの集約として扱う。D∞ はこの所属替えを持たないので、
    // 文の形とスキーマだけで決まる `UnsupportedError` にする (規則 4)。
    const env = new Env(302);
    try {
      for (const s of SETUP) await env.exec(s);
      for (const q of [
        "SELECT k, (SELECT max(w) FROM i WHERE i.w < sum(o.v)) FROM o GROUP BY k",
        "SELECT (SELECT count(*) FROM i WHERE i.k = max(o.k)) FROM o",
        "SELECT k FROM o GROUP BY k HAVING (SELECT count(*) FROM i WHERE i.w * 5 < sum(o.v)) > 0",
        // 外側が集約クエリでなくても、外側の列の集約は外側の問い合わせを集約にする (結果は 1 行)。
        "SELECT (SELECT sum(o.v) FROM i) FROM o",
        "SELECT id, (SELECT count(o.v) FILTER (WHERE o.v > 1) FROM i) FROM o",
      ]) {
        expect(() => env.oracle.run(q), q).not.toThrow();
        for (const engine of [env.off, env.on]) {
          await expect(engine.run(q), q).rejects.toBeInstanceOf(UnsupportedError);
        }
      }
    } finally {
      env.close();
    }
  });
});

describe("4. 実 sqllogictest の厳密差分 (既定は先頭の一部、SLT_FULL=1 で全件)", () => {
  const FULL = process.env.SLT_FULL === "1";
  // [教材, 既定の問い合わせ件数, 全件の問い合わせ件数 (skipif / onlyif を除いた数)]
  const FIXTURES: readonly (readonly [string, number, number])[] = [
    ["select4.test", 120, 2832],
    ["random/aggregates_slt_good_0.test", 1500, 10000],
    ["random/expr_slt_good_0.test", 1500, 10000],
    ["random/groupby_slt_good_0.test", 1500, 10000],
    ["random/select_slt_good_0.test", 1500, 10000],
  ];
  for (const [fixture, prefix, total] of FIXTURES) {
    it(`${fixture}: ${FULL ? `全 ${total}` : `先頭 ${prefix}`} 件が SqliteOracle と厳密に一致する`, async () => {
      const engine = new SqlEngine(new InMemTxnClient());
      const report = await runSlt(resolveSltPath(fixture), engine, {
        strict: true,
        ...(FULL ? {} : { limit: prefix }),
      });
      expect(report.samples).toEqual([]);
      expect(report.statementFailures).toBe(0);
      expect(report.queries).toBe(FULL ? total : prefix);
      expect(report.passed).toBe(report.queries);
      expect(report.failed).toBe(0);
      expect(report.strictMismatches).toBe(0);
    }, 600_000);
  }
});
