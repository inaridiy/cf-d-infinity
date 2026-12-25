// End-to-End 厳密差分テスト (DDL / SELECT / JOIN / サブクエリ / DML / UPSERT / Savepoint / RYOW /
// 規則 4 静的拒否 / オプティマイザ ON vs 全表走査 OFF 等価性検証)。

import { describe, expect, it } from "vitest";
import { ConstraintError, UnsupportedError } from "../src/errors";
import { SqlEngine } from "../src/exec/engine";
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import { SqliteOracle, compareStrictResults } from "./oracle/sqlite-oracle";
import { InMemTxnClient } from "./sim/inmem-txn";

async function execBoth(
  engine: SqlEngine,
  oracle: SqliteOracle,
  sql: string,
  params: readonly SqlValue[] = [],
): Promise<void> {
  oracle.run(sql, params);
  await engine.run(sql, params);
}

async function queryAndCompare(
  engine: SqlEngine,
  oracle: SqliteOracle,
  sql: string,
  opts: {
    params?: readonly SqlValue[];
    sortMode?: "nosort" | "rowsort";
    checkColumnNames?: boolean;
  } = {},
): Promise<void> {
  const params = opts.params ?? [];
  const expected = oracle.run(sql, params);
  const actual = await engine.run(sql, params);
  const cmp = compareStrictResults(expected, actual, {
    sortMode: opts.sortMode ?? "nosort",
    checkColumnNames: opts.checkColumnNames,
  });
  if (!cmp.ok) {
    throw new Error(`strict mismatch for SQL:\n${sql}\nDiff: ${cmp.diff}`);
  }
}

describe("SQL E2E differential tests vs strict SqliteOracle", () => {
  it("supports all 3 rowidModes (ipk, hidden_rowid, without_rowid), implicit rowid, DDL rename/add column, and indexes", async () => {
    const client = new InMemTxnClient();
    const engine = new SqlEngine(client);
    const oracle = new SqliteOracle();
    try {
      await execBoth(engine, oracle, "CREATE TABLE t_ipk (id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE, score REAL DEFAULT 1.5)");
      await execBoth(engine, oracle, "CREATE TABLE t_hidden (k TEXT UNIQUE, v INTEGER NOT NULL DEFAULT 10)");
      await execBoth(engine, oracle, "CREATE TABLE t_wor (a TEXT COLLATE NOCASE, b INTEGER, payload TEXT, PRIMARY KEY (a, b)) WITHOUT ROWID");

      await execBoth(engine, oracle, "INSERT INTO t_ipk (name) VALUES ('Alice'), ('bob'), ('ALICE')");
      await execBoth(engine, oracle, "INSERT INTO t_ipk VALUES (10, 'Charlie', 9.25)");
      await execBoth(engine, oracle, "INSERT INTO t_ipk (id, name) VALUES (NULL, 'Dave')");

      await execBoth(engine, oracle, "INSERT INTO t_hidden (k) VALUES ('k1'), (NULL), (NULL)");
      await execBoth(engine, oracle, "INSERT INTO t_hidden VALUES ('k2', 42)");

      await execBoth(engine, oracle, "INSERT INTO t_wor VALUES ('Alpha', 1, 'p1'), ('beta', 2, 'p2'), ('ALPHA', 2, 'p3')");

      // 暗黙 rowid / _rowid_ / oid の解決
      await queryAndCompare(engine, oracle, "SELECT id, rowid, _rowid_, oid, name, score FROM t_ipk ORDER BY id");
      await queryAndCompare(engine, oracle, "SELECT rowid, k, v FROM t_hidden ORDER BY rowid");
      await queryAndCompare(engine, oracle, "SELECT a, b, payload FROM t_wor ORDER BY a, b");

      // WITHOUT ROWID に rowid は存在しない
      await expect(engine.run("SELECT rowid FROM t_wor")).rejects.toThrow(/no such column/i);

      // ALTER TABLE ADD COLUMN (旧行への defaultValue 補完) & RENAME TO
      await execBoth(engine, oracle, "ALTER TABLE t_ipk ADD COLUMN tag TEXT NOT NULL DEFAULT 'legacy'");
      await execBoth(engine, oracle, "INSERT INTO t_ipk (name, tag) VALUES ('Eve', 'fresh')");
      await queryAndCompare(engine, oracle, "SELECT id, name, score, tag FROM t_ipk ORDER BY id");

      await execBoth(engine, oracle, "ALTER TABLE t_hidden RENAME TO t_hidden_v2");
      await queryAndCompare(engine, oracle, "SELECT rowid, k, v FROM t_hidden_v2 ORDER BY rowid");

      // CREATE INDEX (local / global / unique) バックフィル + 重複 UNIQUE 拒否 + DROP INDEX + DROP TABLE
      await execBoth(engine, oracle, "CREATE INDEX idx_wor_local ON t_wor (a, b DESC)");
      await execBoth(engine, oracle, "CREATE INDEX idx_ipk_name ON t_ipk (name, score DESC)");
      // 'Alice' と 'ALICE' は NOCASE で重複するため CREATE UNIQUE INDEX は双方で失敗すること
      expect(() => oracle.run("CREATE UNIQUE INDEX idx_dup ON t_ipk (tag, name)")).toThrow();
      await expect(engine.run("CREATE UNIQUE INDEX idx_dup ON t_ipk (tag, name)")).rejects.toThrow(ConstraintError);
      await execBoth(engine, oracle, "CREATE UNIQUE INDEX idx_ipk_tag_id ON t_ipk (tag, id)");
      await queryAndCompare(engine, oracle, "SELECT id, name, score FROM t_ipk WHERE name = 'alice' ORDER BY id");
      await queryAndCompare(engine, oracle, "SELECT a, b, payload FROM t_wor WHERE a = 'alpha' AND b >= 1 ORDER BY b DESC");

      await execBoth(engine, oracle, "DROP INDEX idx_ipk_name");
      await execBoth(engine, oracle, "DROP TABLE t_hidden_v2");
      await execBoth(engine, oracle, "DROP TABLE IF EXISTS t_hidden_v2");
    } finally {
      oracle.close();
    }
  });

  it("handles JOIN / LEFT JOIN pushdown trap / GROUP BY / HAVING / compound / CTE / correlated subqueries", async () => {
    const client = new InMemTxnClient();
    const engine = new SqlEngine(client);
    const oracle = new SqliteOracle();
    try {
      const setup = [
        "CREATE TABLE dept (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE emp (id INTEGER PRIMARY KEY, dept_id INTEGER, name TEXT, salary INTEGER)",
        "INSERT INTO dept VALUES (1, 'Eng'), (2, 'Sales'), (3, 'Empty'), (4, 'Ops')",
        "INSERT INTO emp VALUES (1, 1, 'Ann', 100), (2, 1, 'Ben', 150), (3, 2, 'Cat', 120), (4, NULL, 'Dan', 80), (5, 4, 'Eli', 200)",
      ];
      for (const s of setup) await execBoth(engine, oracle, s);

      const queries: [string, "nosort" | "rowsort"][] = [
        // 有名な LEFT JOIN 述語押し下げ罠: `WHERE e.id IS NULL` は絶対に右表へ押し下げてはならない!
        ["SELECT d.id, d.name, e.name FROM dept d LEFT JOIN emp e ON d.id = e.dept_id WHERE e.id IS NULL ORDER BY d.id", "nosort"],
        // LEFT JOIN の ON 句の右条件は右表へ押し下げ可能で、未一致左行は NULL 補完される
        ["SELECT d.id, d.name, e.name, e.salary FROM dept d LEFT JOIN emp e ON d.id = e.dept_id AND e.salary > 130 ORDER BY d.id, e.id", "nosort"],
        // LEFT JOIN の ON 句の左条件は左表から行を消してはならない
        ["SELECT d.id, e.name FROM dept d LEFT JOIN emp e ON d.id = e.dept_id AND d.id = 1 ORDER BY d.id, e.id", "nosort"],
        // INNER JOIN + GROUP BY + HAVING (SELECT 別名参照含む)
        ["SELECT d.name, count(e.id) AS cnt, sum(e.salary) AS total_sal FROM dept d LEFT JOIN emp e ON d.id = e.dept_id GROUP BY d.id, d.name HAVING cnt >= 1 ORDER BY total_sal DESC, d.name", "nosort"],
        // CROSS JOIN + DISTINCT
        ["SELECT DISTINCT d.id FROM dept d CROSS JOIN emp e WHERE e.salary >= 150 ORDER BY d.id", "nosort"],
        // CTE + 複合クエリ (UNION / UNION ALL / INTERSECT / EXCEPT + 全体 ORDER BY / LIMIT)
        ["WITH hi AS (SELECT dept_id FROM emp WHERE salary >= 120 AND dept_id IS NOT NULL) SELECT id FROM dept INTERSECT SELECT dept_id FROM hi ORDER BY 1", "nosort"],
        ["SELECT id FROM dept EXCEPT SELECT dept_id FROM emp WHERE dept_id IS NOT NULL ORDER BY 1", "nosort"],
        ["SELECT id FROM dept WHERE id <= 2 UNION SELECT dept_id FROM emp WHERE dept_id >= 2 ORDER BY 1 DESC LIMIT 2 OFFSET 1", "nosort"],
        ["SELECT id FROM dept WHERE id <= 2 UNION ALL SELECT id FROM dept WHERE id <= 2 ORDER BY 1", "nosort"],
        // 相関サブクエリ (EXISTS / スカラー / IN)
        ["SELECT e.name, (SELECT count(*) FROM emp x WHERE x.salary > e.salary) AS richer FROM emp e WHERE EXISTS (SELECT 1 FROM dept d WHERE d.id = e.dept_id) ORDER BY e.id", "nosort"],
        ["SELECT name FROM dept WHERE id IN (SELECT dept_id FROM emp WHERE salary >= 120) ORDER BY id", "nosort"],
        // パラメータバインド
        ["SELECT name, salary FROM emp WHERE salary >= ? AND dept_id = ? ORDER BY id", "nosort"],
      ];

      for (const [sql, sortMode] of queries) {
        const params = sql.includes("?") ? [sqlInt(100n), sqlInt(1n)] : [];
        await queryAndCompare(engine, oracle, sql, { sortMode, params });
      }
    } finally {
      oracle.close();
    }
  });

  it("enforces DML conflict resolution (OR IGNORE, OR REPLACE, ON CONFLICT DO NOTHING/DO UPDATE, RETURNING) and statement-level rollback inside BEGIN", async () => {
    const client = new InMemTxnClient();
    const engine = new SqlEngine(client);
    const oracle = new SqliteOracle();
    try {
      await execBoth(engine, oracle, "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT UNIQUE, score INTEGER NOT NULL DEFAULT 0)");
      await execBoth(engine, oracle, "INSERT INTO users VALUES (1, 'a@x', 10), (2, 'b@x', 20)");

      // OR IGNORE
      await execBoth(engine, oracle, "INSERT OR IGNORE INTO users VALUES (1, 'dup@x', 99), (3, 'c@x', 30)");
      await queryAndCompare(engine, oracle, "SELECT * FROM users ORDER BY id");

      // OR REPLACE (PK と UNIQUE の両方に別行と衝突するケースを原子置換)
      await execBoth(engine, oracle, "INSERT OR REPLACE INTO users VALUES (1, 'b@x', 77)");
      await queryAndCompare(engine, oracle, "SELECT * FROM users ORDER BY id");

      // ON CONFLICT DO NOTHING / DO UPDATE SET ... (excluded.*) + WHERE + RETURNING
      await queryAndCompare(
        engine,
        oracle,
        "INSERT INTO users VALUES (1, 'ignored@x', 1), (4, 'd@x', 40) ON CONFLICT(id) DO NOTHING RETURNING id, email, score",
      );
      await queryAndCompare(
        engine,
        oracle,
        "INSERT INTO users VALUES (1, 'b@x', 5), (5, 'e@x', 50) ON CONFLICT(id) DO UPDATE SET score = users.score + excluded.score WHERE excluded.score > 0 RETURNING id, email, score",
      );
      await queryAndCompare(engine, oracle, "SELECT * FROM users ORDER BY id");

      // UPDATE RETURNING + DELETE RETURNING
      await queryAndCompare(
        engine,
        oracle,
        "UPDATE users SET score = score + 1 WHERE id >= 3 RETURNING id, score",
        { sortMode: "rowsort" },
      );
      await queryAndCompare(
        engine,
        oracle,
        "DELETE FROM users WHERE id = 5 RETURNING id, email",
      );

      // 明示 BEGIN 取引内での statement-level atomicity (行 2 で ConstraintError -> その INSERT 文だけロールバックし、取引は継続!)
      await execBoth(engine, oracle, "BEGIN");
      await execBoth(engine, oracle, "INSERT INTO users VALUES (10, 'tx1@x', 100)");
      // RYOW: コミット前でも自身の書込が見える (Coprocessor から自動フォールバック!)
      await queryAndCompare(engine, oracle, "SELECT count(*), sum(score) FROM users");

      // 2 行目で重複エラーを起こすマルチ行 INSERT
      let oracleThrew = false;
      try {
        oracle.run("INSERT INTO users VALUES (11, 'tx2@x', 110), (10, 'clash@x', 120)");
      } catch {
        oracleThrew = true;
      }
      expect(oracleThrew).toBe(true);
      await expect(
        engine.run("INSERT INTO users VALUES (11, 'tx2@x', 110), (10, 'clash@x', 120)"),
      ).rejects.toThrow(ConstraintError);

      // 取引は開いたままで、10 は残り 11 は巻き戻っていること!
      expect(engine.inTransaction()).toBe(true);
      await queryAndCompare(engine, oracle, "SELECT * FROM users ORDER BY id");

      // SAVEPOINT / ROLLBACK TO / RELEASE
      await execBoth(engine, oracle, "SAVEPOINT sp1");
      await execBoth(engine, oracle, "INSERT INTO users VALUES (12, 'sp@x', 120)");
      await execBoth(engine, oracle, "ROLLBACK TO sp1");
      await execBoth(engine, oracle, "RELEASE sp1");
      await execBoth(engine, oracle, "COMMIT");

      await queryAndCompare(engine, oracle, "SELECT * FROM users ORDER BY id");
    } finally {
      oracle.close();
    }
  });

  it("enforces Rule 4 static rejection (UnsupportedError) purely from AST + schema", async () => {
    const client = new InMemTxnClient();
    const engine = new SqlEngine(client);
    await engine.run("CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)");
    await engine.run("CREATE VIEW w AS SELECT a FROM t");
    await engine.run("CREATE VIRTUAL TABLE f USING fts5(a)");

    // README の「断る SQL」と docs/overview.md の表に書いたもの。
    const unsupportedSqls = [
      "CREATE TABLE c AS SELECT * FROM t",
      "CREATE TRIGGER tr INSTEAD OF INSERT ON w BEGIN SELECT 1; END",
      "SELECT * FROM sqlite_sequence",
      "DELETE FROM sqlite_sequence WHERE name = 't'",
      "UPDATE sqlite_sequence SET seq = 0",
      "CREATE VIRTUAL TABLE vt USING fts5(x, prefix='2 3')",
      "CREATE VIRTUAL TABLE vt USING fts5(x, columnsize=0)",
      "CREATE VIRTUAL TABLE vt USING fts5(x, detail=none)",
      "SELECT snippet(f, 0, '<', '>', '…', 8) FROM f WHERE f MATCH 'x'",
      "SELECT highlight(f, 0, '<', '>') FROM f WHERE f MATCH 'x'",
      "INSERT INTO f(f, rank) VALUES ('rank', 'bm25(10.0)')",
      "VACUUM INTO 'x.db'",
      "CREATE TEMP TABLE tmp (x INT)",
      "CREATE VIRTUAL TABLE vt USING rtree(id, minX, maxX)",
      "CREATE VIRTUAL TABLE vt USING fts5(x, locale=1)",
      "CREATE TEMP TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END",
      "CREATE TEMP VIEW v AS SELECT * FROM t",
      "ATTACH DATABASE ':memory:' AS aux",
      "INSERT OR FAIL INTO t VALUES (1, 2)",
      "INSERT OR ROLLBACK INTO t VALUES (1, 2)",
    ];
    for (const sql of unsupportedSqls) {
      await expect(engine.run(sql), sql).rejects.toThrow(UnsupportedError);
    }
  });

  it("proves Optimizer Equivalence (Optimizations ON vs Forced Full-Scan OFF vs SqliteOracle) across PK, local, global ASC/DESC, unique, covering, HashJoin, PartialAgg, and TopN", async () => {
    const client = new InMemTxnClient();
    const engineOpt = new SqlEngine(client, { disableOptimizations: false });
    const engineNoOpt = new SqlEngine(client, { disableOptimizations: true });
    const oracle = new SqliteOracle();

    try {
      const setup = [
        "CREATE TABLE orders (tenant TEXT COLLATE NOCASE, seq INTEGER, amount REAL, tag TEXT COLLATE RTRIM, code TEXT UNIQUE, PRIMARY KEY (tenant, seq)) WITHOUT ROWID",
        "CREATE INDEX idx_orders_local ON orders (tenant, amount DESC)",
        "CREATE INDEX idx_orders_amt_desc ON orders (amount DESC, seq ASC)",
        "CREATE INDEX idx_orders_tag ON orders (tag ASC, seq DESC)",
        "CREATE TABLE customers (id INTEGER PRIMARY KEY, tenant TEXT COLLATE NOCASE, tier INTEGER)",
        "CREATE INDEX idx_cust_tier ON customers (tier DESC)",
      ];
      for (const s of setup) {
        oracle.exec(s);
        await engineOpt.run(s);
      }

      const orderRows: [string, number, number | null, string | null, string | null][] = [
        ["Acme", 1, 10.0, "vip", "C1"],
        ["acme", 2, 25.5, "vip  ", "C2"],
        ["ACME", 3, null, "std", null],
        ["Acme", 4, -5.0, null, "C4"],
        ["Beta", 1, 0.0, "std ", "C5"],
        ["beta", 2, -0.0, "vip", null],
        ["Beta", 3, 25.5, "new", "C7"],
        ["Gamma", 1, 100.0, "vip", "C8"],
        ["Gamma", 2, null, null, "C9"],
        ["Delta", 1, 10.0, "std", "C10"],
        ["Delta", 2, 50.0, "vip   ", "C11"],
        ["Epsilon", 1, 5.0, "new ", "C12"],
      ];
      for (const [t, seq, amt, tag, code] of orderRows) {
        const sql = "INSERT INTO orders VALUES (?, ?, ?, ?, ?)";
        const params: SqlValue[] = [
          sqlText(t),
          sqlInt(BigInt(seq)),
          amt === null ? null : { tag: "real", value: amt },
          tag === null ? null : sqlText(tag),
          code === null ? null : sqlText(code),
        ];
        oracle.run(sql, params);
        await engineOpt.run(sql, params);
      }

      const custRows: [number, string, number | null][] = [
        [1, "ACME", 1],
        [2, "Beta", 2],
        [3, "Gamma", 1],
        [4, "Zeta", 3],
        [5, "delta", null],
      ];
      for (const [id, t, tier] of custRows) {
        const sql = "INSERT INTO customers VALUES (?, ?, ?)";
        const params: SqlValue[] = [
          sqlInt(BigInt(id)),
          sqlText(t),
          tier === null ? null : sqlInt(BigInt(tier)),
        ];
        oracle.run(sql, params);
        await engineOpt.run(sql, params);
      }

      const equivalenceQueries: string[] = [
        // 1. PK 点参照・接頭辞範囲 (NOCASE slot16!)
        "SELECT tenant, seq, amount, code FROM orders WHERE tenant = 'acme' AND seq = 2",
        "SELECT tenant, seq, amount FROM orders WHERE tenant = 'ACME' AND seq >= 2 AND seq <= 4 ORDER BY seq",
        "SELECT tenant, seq, amount FROM orders WHERE tenant IN ('acme', 'beta') ORDER BY tenant, seq",
        // 2. DESC 索引の Carbon Gate 境界テスト (<, <=, >, >=, BETWEEN, IS NULL — NULL 除外と suffix 列保全!)
        "SELECT tenant, seq, amount FROM orders WHERE amount < 25.5 ORDER BY amount, tenant, seq",
        "SELECT tenant, seq, amount FROM orders WHERE amount <= 25.5 ORDER BY amount, tenant, seq",
        "SELECT tenant, seq, amount FROM orders WHERE amount > 10.0 ORDER BY amount, tenant, seq",
        "SELECT tenant, seq, amount FROM orders WHERE amount >= 10.0 ORDER BY amount, tenant, seq",
        "SELECT tenant, seq, amount FROM orders WHERE amount BETWEEN 0.0 AND 25.5 ORDER BY amount, tenant, seq",
        "SELECT tenant, seq, amount FROM orders WHERE amount IS NULL ORDER BY tenant, seq",
        "SELECT tenant, seq, amount FROM orders WHERE amount = 0 ORDER BY tenant, seq",
        "SELECT amount, seq FROM orders WHERE amount >= 10.0 AND amount <= 50.0 ORDER BY amount DESC, seq ASC",
        // 3. ASC + RTRIM 索引の NULL 除外とカバーリング走査
        "SELECT tag, seq FROM orders WHERE tag < 'std' ORDER BY tag, seq, length(tag)",
        "SELECT tag, seq FROM orders WHERE tag <= 'std' ORDER BY tag, seq, length(tag)",
        "SELECT tag, seq FROM orders WHERE tag = 'vip' ORDER BY seq DESC, length(tag) ASC",
        "SELECT tag, seq FROM orders WHERE tag IS NULL ORDER BY seq",
        // 4. UNIQUE 索引 (`u/`) の点参照・カバーリング・NULL 複数存在
        "SELECT code, tenant, seq FROM orders WHERE code = 'C7'",
        "SELECT code, tenant, seq FROM orders WHERE code IS NULL ORDER BY tenant, seq",
        "SELECT code, amount FROM orders WHERE code >= 'C4' AND code <= 'C8' ORDER BY code",
        // 5. ローカル索引 (`d/.../idxId`)
        "SELECT tenant, amount FROM orders WHERE tenant = 'acme' AND amount >= 10.0 ORDER BY amount DESC",
        // 6. 2 段階 Partial/Final 集約 (Coprocessor 押し下げ vs Full HashAgg)
        "SELECT count(*), count(amount), sum(amount), total(amount), avg(amount), min(amount), max(amount) FROM orders",
        "SELECT tenant, count(*), sum(amount), avg(amount), min(seq), max(seq) FROM orders GROUP BY tenant ORDER BY tenant",
        "SELECT count(*) FROM orders WHERE amount >= 10.0",
        // 7. Coprocessor TopN + Worker TopN vs Sort + Limit
        "SELECT tenant, seq, amount FROM orders ORDER BY amount DESC, seq ASC LIMIT 4 OFFSET 1",
        "SELECT id, tenant, tier FROM customers ORDER BY tier ASC NULLS LAST, id DESC LIMIT 3",
        // 8. HashJoin vs NestedLoopJoin (NOCASE 結合キー + LEFT JOIN + 残余条件)
        "SELECT c.id, o.tenant, o.seq, o.amount FROM customers c INNER JOIN orders o ON c.tenant = o.tenant WHERE o.amount >= 10.0 ORDER BY c.id, o.seq",
        "SELECT c.id, c.tenant, o.seq, o.amount FROM customers c LEFT JOIN orders o ON c.tenant = o.tenant AND o.amount > 20.0 ORDER BY c.id, o.seq",
        "SELECT c.id, c.tenant FROM customers c LEFT JOIN orders o ON c.tenant = o.tenant WHERE o.seq IS NULL ORDER BY c.id",
        // 9. 単項 `+` による親和性・索引抑止
        "SELECT id, tier FROM customers WHERE +tier = '1' ORDER BY id",
        "SELECT id, tier FROM customers WHERE tier = '1' ORDER BY id",
        // 10. 定数畳み込みによる Empty 計画
        "SELECT * FROM orders WHERE 1 = 2",
      ];

      for (const sql of equivalenceQueries) {
        const expected = oracle.run(sql);
        const resOpt = await engineOpt.run(sql);
        const resNoOpt = await engineNoOpt.run(sql);

        const cmpOpt = compareStrictResults(expected, resOpt);
        if (!cmpOpt.ok) {
          const exp = await engineOpt.explain(sql);
          throw new Error(`OPT mismatch for:\n${sql}\nPlan:\n${exp.physical}\nDiff: ${cmpOpt.diff}`);
        }
        const cmpNoOpt = compareStrictResults(expected, resNoOpt);
        if (!cmpNoOpt.ok) {
          throw new Error(`NO-OPT mismatch for:\n${sql}\nDiff: ${cmpNoOpt.diff}`);
        }
        const cmpEquiv = compareStrictResults(resOpt, resNoOpt);
        expect(cmpEquiv.ok, `OPT vs NO-OPT diverged on: ${sql}`).toBe(true);
      }

      // EXPLAIN で索引・Coprocessor・PartialAgg・HashJoin・TopN が実際に選択されていることを確認
      const expPoint = await engineOpt.explain("SELECT code, tenant, seq FROM orders WHERE code = 'C7'");
      expect(expPoint.physical).toContain("CoprocessorScan(idx:sqlite_autoindex_orders_1");

      const expAgg = await engineOpt.explain("SELECT count(*), sum(amount) FROM orders");
      expect(expAgg.physical).toContain("partialAgg");
      expect(expAgg.physical).toContain("HashAgg(mode=final");

      const expTopN = await engineOpt.explain("SELECT tenant, seq FROM orders ORDER BY seq DESC LIMIT 3");
      expect(expTopN.physical).toContain("topN(3)");

      const expJoin = await engineOpt.explain("SELECT c.id, o.seq FROM customers c JOIN orders o ON c.tenant = o.tenant");
      expect(expJoin.physical).toContain("HashJoin");

      // 点参照が全 4 Region ではなく 1 Region のみにルーティングされることを確認
      client.resetMetrics();
      await engineOpt.run("SELECT tenant, seq, amount FROM orders WHERE tenant = 'acme' AND seq = 2");
      expect(client.metrics.coprocessorRegionsTouched).toBe(1);
    } finally {
      oracle.close();
    }
  });

  it("handles multi-page Coprocessor resumeKey pagination across 4 virtual regions (> 1,024 rows per region)", async () => {
    const client = new InMemTxnClient();
    const engineOpt = new SqlEngine(client, { disableOptimizations: false });
    const engineNoOpt = new SqlEngine(client, { disableOptimizations: true });
    const oracle = new SqliteOracle();
    try {
      await execBoth(engineOpt, oracle, "CREATE TABLE big (id INTEGER PRIMARY KEY, bucket INTEGER, val INTEGER)");
      await execBoth(engineOpt, oracle, "CREATE INDEX idx_big_val ON big (val DESC)");

      // 4,800 行を 100 行ずつ INSERT (4 仮想 Region すべてが DEFAULT_BATCH_SIZE=1024 超となる)
      await execBoth(engineOpt, oracle, "BEGIN");
      for (let start = 1; start <= 4800; start += 100) {
        const tuples: string[] = [];
        for (let id = start; id < start + 100; id++) {
          tuples.push(`(${id}, ${id % 7}, ${(id * 37) % 1000})`);
        }
        await execBoth(engineOpt, oracle, `INSERT INTO big VALUES ${tuples.join(", ")}`);
      }
      await execBoth(engineOpt, oracle, "COMMIT");

      const queries = [
        "SELECT id, val FROM big WHERE val >= 200 AND val < 800 AND val > 250 AND val <= 750 ORDER BY id",
        "SELECT bucket, count(*), sum(val), avg(val), min(val), max(val) FROM big GROUP BY bucket ORDER BY bucket",
        "SELECT id, val FROM big ORDER BY val DESC, id ASC LIMIT 15 OFFSET 7",
        "SELECT count(*) FROM big WHERE val % 2 = 0",
      ];

      for (const sql of queries) {
        const expected = oracle.run(sql);
        const resOpt = await engineOpt.run(sql);
        const resNoOpt = await engineNoOpt.run(sql);
        expect(compareStrictResults(expected, resOpt).ok, sql).toBe(true);
        expect(compareStrictResults(expected, resNoOpt).ok, sql).toBe(true);
      }
    } finally {
      oracle.close();
    }
  });
});
