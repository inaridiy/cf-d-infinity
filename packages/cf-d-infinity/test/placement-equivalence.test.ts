// 3-way 配置等価性・最適化等価性・厳密差分オラクルテスト。
//
// 同一スキーマ・データ・クエリを以下 3 環境で実行し、厳密一致を検証する:
//   (1) SqliteOracle (`node:sqlite` 厳密 5 型取得)
//   (2) 1-Region + `disableOptimizations: true` (最適化なし単一シャード)
//   (3) ランダム 4〜16 Region + Coprocessor 有効 + 極小 `maxBatchRows = 3` (多段 resumeKey 強制)
//
// 規則 2 / 規則 4: 行の配置 (Region 分割数・境界) によって結果やエラーが変化してはならない。

import { describe, expect, it } from "vitest";
import { KEY_PREFIX_DATA } from "../src/codec/key";
import { ConflictError, ConstraintError, ResourceLimitError, SqlError, StaleSchemaError } from "../src/errors";
import { compareHlc } from "../src/hlc";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import { SqliteOracle, compareStrictResults } from "./oracle/sqlite-oracle";
import {
  InMemTxnClient,
  SINGLE_REGION_SPANS,
  buildRandomRegionSpans,
} from "./sim/inmem-txn";
import { SeededRng } from "./sim/virtual-runtime";

interface ThreeWayEnv {
  readonly oracle: SqliteOracle;
  readonly clientSingle: InMemTxnClient;
  readonly engineSingle: SqlEngine;
  readonly clientMulti: InMemTxnClient;
  readonly engineMulti: SqlEngine;
  execAll(sql: string, params?: readonly SqlValue[]): Promise<void>;
  query3Way(
    sql: string,
    opts?: { params?: readonly SqlValue[]; sortMode?: "nosort" | "rowsort" },
  ): Promise<void>;
  queryPlacement2Way(
    sql: string,
    opts?: { params?: readonly SqlValue[]; sortMode?: "nosort" | "rowsort" },
  ): Promise<void>;
  close(): void;
}

function createThreeWayEnv(seed: number, regionCount: number, maxBatchRows = 3): ThreeWayEnv {
  const oracle = new SqliteOracle();
  const clientSingle = new InMemTxnClient({ regionSpans: SINGLE_REGION_SPANS });
  const engineSingle = new SqlEngine(clientSingle, { disableOptimizations: true });
  const clientMulti = new InMemTxnClient({
    regionSpans: buildRandomRegionSpans(seed, regionCount),
    maxBatchRows,
  });
  const engineMulti = new SqlEngine(clientMulti, { disableOptimizations: false });

  return {
    oracle,
    clientSingle,
    engineSingle,
    clientMulti,
    engineMulti,
    async execAll(sql: string, params: readonly SqlValue[] = []): Promise<void> {
      oracle.run(sql, params);
      await engineSingle.run(sql, params);
      await engineMulti.run(sql, params);
    },
    async query3Way(
      sql: string,
      opts: { params?: readonly SqlValue[]; sortMode?: "nosort" | "rowsort" } = {},
    ): Promise<void> {
      const params = opts.params ?? [];
      const sortMode = opts.sortMode ?? "nosort";

      let oRes: ReturnType<SqliteOracle["run"]> | undefined;
      let oErr: Error | undefined;
      try {
        oRes = oracle.run(sql, params);
      } catch (e) {
        oErr = e as Error;
      }

      let sRes: Awaited<ReturnType<SqlEngine["run"]>> | undefined;
      let sErr: Error | undefined;
      try {
        sRes = await engineSingle.run(sql, params);
      } catch (e) {
        sErr = e as Error;
      }

      let mRes: Awaited<ReturnType<SqlEngine["run"]>> | undefined;
      let mErr: Error | undefined;
      try {
        mRes = await engineMulti.run(sql, params);
      } catch (e) {
        mErr = e as Error;
      }

      if (oErr) {
        expect(sErr, `1-region should fail like SQLite on:\n${sql}\nSQLite err: ${oErr.message}`).toBeDefined();
        expect(mErr, `multi-region should fail like SQLite on:\n${sql}\nSQLite err: ${oErr.message}`).toBeDefined();
        return;
      }
      if (sErr) {
        throw new Error(`1-region unexpected error on:\n${sql}\nError: ${sErr.message}`);
      }
      if (mErr) {
        throw new Error(`multi-region unexpected error on:\n${sql}\nError: ${mErr.message}`);
      }

      const cmpS = compareStrictResults(oRes!, sRes!, { sortMode });
      if (!cmpS.ok) {
        throw new Error(`1-region vs SQLite mismatch on:\n${sql}\nDiff: ${cmpS.diff}`);
      }
      const cmpM = compareStrictResults(oRes!, mRes!, { sortMode });
      if (!cmpM.ok) {
        const exp = await engineMulti.explain(sql, params);
        throw new Error(`multi-region vs SQLite mismatch on:\n${sql}\nPlan:\n${exp.physical}\nDiff: ${cmpM.diff}`);
      }
      const cmpSM = compareStrictResults(sRes!, mRes!, { sortMode });
      if (!cmpSM.ok) {
        throw new Error(`1-region vs multi-region placement divergence on:\n${sql}\nDiff: ${cmpSM.diff}`);
      }
    },
    async queryPlacement2Way(
      sql: string,
      opts: { params?: readonly SqlValue[]; sortMode?: "nosort" | "rowsort" } = {},
    ): Promise<void> {
      const params = opts.params ?? [];
      const sortMode = opts.sortMode ?? "nosort";

      let sRes: Awaited<ReturnType<SqlEngine["run"]>> | undefined;
      let sErr: Error | undefined;
      try {
        sRes = await engineSingle.run(sql, params);
      } catch (e) {
        sErr = e as Error;
      }

      let mRes: Awaited<ReturnType<SqlEngine["run"]>> | undefined;
      let mErr: Error | undefined;
      try {
        mRes = await engineMulti.run(sql, params);
      } catch (e) {
        mErr = e as Error;
      }

      expect(Boolean(sErr), `placement error flip on:\n${sql}\nsingle=${sErr?.message}\nmulti=${mErr?.message}`).toBe(
        Boolean(mErr),
      );
      if (!sErr && !mErr) {
        const cmp = compareStrictResults(sRes!, mRes!, { sortMode });
        if (!cmp.ok) {
          throw new Error(`placement divergence (1-region vs multi-region) on:\n${sql}\nDiff: ${cmp.diff}`);
        }
      }
    },
    close(): void {
      oracle.close();
    },
  };
}

describe("3-way placement equivalence oracle (SQLite vs 1-Region NoOpt vs 4-16 Regions Coprocessor)", () => {
  it("keeps SUM() commutative & lossless across mixed INT64_MAX, INT64_MIN, +10, -10, and 1.5 across Regions", async () => {
    for (const [seed, regions] of [
      [101, 4],
      [202, 8],
      [303, 16],
    ] as const) {
      const env = createThreeWayEnv(seed, regions, 3);
      try {
        await env.execAll("CREATE TABLE mix_sum (id INTEGER PRIMARY KEY, grp TEXT, v NUMERIC)");
        // グループ a: INT64_MAX + 10 + 1.5 (部分集約の int64 オーバーフロー後も値を失わず REAL 昇格)
        // グループ b: INT64_MAX + INT64_MIN + 10 + 1.5 (= 10.5、配置に依存せず厳密一致)
        // グループ c: INT64_MAX + 10 + (-10) (= INT64_MAX、配置依存のエラー反転が起きてはならない!)
        // グループ d: 2*INT64_MAX + 2*INT64_MIN (= -2、任意精度 BigInt なら常に -2!)
        // グループ e: INT64_MAX + 10 (真に int64 範囲超過 -> 全環境で integer overflow!)
        await env.execAll(`
          INSERT INTO mix_sum VALUES
            (1, 'a', 9223372036854775807),
            (2, 'a', 10),
            (3, 'a', 1.5),
            (10, 'b', 9223372036854775807),
            (11, 'b', -9223372036854775808),
            (12, 'b', 10),
            (13, 'b', 1.5),
            (20, 'c', 9223372036854775807),
            (21, 'c', 10),
            (22, 'c', -10),
            (30, 'd', 9223372036854775807),
            (31, 'd', 9223372036854775807),
            (32, 'd', -9223372036854775808),
            (33, 'd', -9223372036854775808),
            (40, 'e', 9223372036854775807),
            (41, 'e', 10)
        `);

        // グループ a, b: 3-way 厳密一致 (SQLite, 1-Region, Multi-Region すべて同一 REAL 値!)
        await env.query3Way("SELECT sum(v) FROM mix_sum WHERE grp = 'a'");
        await env.query3Way("SELECT sum(v) FROM mix_sum WHERE grp = 'b'");
        await env.query3Way("SELECT grp, sum(v) FROM mix_sum WHERE grp IN ('a', 'b') GROUP BY grp ORDER BY grp");

        // グループ c, d: 規則 4 配置非依存 (1-Region vs Multi-Region が必ず一致し、どちらも int64 範囲内なら成功!)
        await env.queryPlacement2Way("SELECT sum(v) FROM mix_sum WHERE grp = 'c'");
        const cRes = await env.engineMulti.run("SELECT sum(v) FROM mix_sum WHERE grp = 'c'");
        expect(cRes.rows).toEqual([[sqlInt(9223372036854775807n)]]);

        await env.queryPlacement2Way("SELECT sum(v) FROM mix_sum WHERE grp = 'd'");
        const dRes = await env.engineMulti.run("SELECT sum(v) FROM mix_sum WHERE grp = 'd'");
        expect(dRes.rows).toEqual([[sqlInt(-2n)]]);

        // グループ e: 真のオーバーフロー -> 全 3 環境でエラー
        await env.query3Way("SELECT sum(v) FROM mix_sum WHERE grp = 'e'");
      } finally {
        env.close();
      }
    }
  });

  it("tracks winning bare columns for single MIN() / MAX() across multiple Regions", async () => {
    for (const [seed, regions] of [
      [404, 4],
      [505, 9],
      [606, 16],
    ] as const) {
      const env = createThreeWayEnv(seed, regions, 3);
      try {
        await env.execAll("CREATE TABLE scores (id INTEGER PRIMARY KEY, dept TEXT, name TEXT, score INTEGER)");
        await env.execAll(`
          INSERT INTO scores VALUES
            (1, 'eng', 'null_first', NULL),
            (2, 'eng', 'alice', 40),
            (3, 'eng', 'bob', 95),
            (4, 'eng', 'carol', 12),
            (5, 'eng', 'dave', 60),
            (6, 'sales', 'eve', 100),
            (7, 'sales', 'frank', 25),
            (8, 'sales', 'grace', 88),
            (9, 'sales', 'heidi', NULL),
            (10, 'ops', 'ivan', 50),
            (11, 'ops', 'judy', 5),
            (12, 'ops', 'mallory', 77)
        `);

        await env.query3Way("SELECT name, MAX(score) FROM scores");
        await env.query3Way("SELECT name, MIN(score) FROM scores");
        await env.query3Way("SELECT name, COUNT(*), MAX(score) FROM scores");
        await env.query3Way("SELECT name, COUNT(*), MIN(score) FROM scores");
        await env.query3Way("SELECT dept, name, MAX(score) FROM scores GROUP BY dept ORDER BY dept");
        await env.query3Way("SELECT dept, name, MIN(score) FROM scores GROUP BY dept ORDER BY dept");
        await env.query3Way("SELECT name, MAX(score) FROM scores WHERE dept = 'eng'");
        await env.query3Way("SELECT name, MIN(score) FROM scores WHERE dept = 'eng'");
      } finally {
        env.close();
      }
    }
  });

  it("preserves COLLATE NOCASE / RTRIM in DISTINCT, Compound, multi-collation composite index, nullif, and scalar min/max", async () => {
    const env = createThreeWayEnv(707, 8, 3);
    try {
      await env.execAll(`
        CREATE TABLE tc (
          id INTEGER PRIMARY KEY,
          a TEXT COLLATE NOCASE,
          b TEXT COLLATE RTRIM,
          ab TEXT COLLATE BINARY
        )
      `);
      await env.execAll(`
        INSERT INTO tc VALUES
          (1, 'alpha', 'x ', 'a'),
          (2, 'ALPHA', 'x  ', 'A'),
          (3, 'Beta', 'y', 'b'),
          (4, 'beta', 'y   ', 'B'),
          (5, 'Gamma', 'z ', 'c')
      `);

      // Multi-collation composite index on the SAME column with different collations!
      await env.execAll("CREATE TABLE t_mc (id INTEGER PRIMARY KEY, a TEXT, payload TEXT)");
      await env.execAll("CREATE INDEX idx_mc_bin_nc ON t_mc (a COLLATE BINARY, a COLLATE NOCASE)");
      await env.execAll(`
        INSERT INTO t_mc VALUES
          (1, 'b', 'lower-b'),
          (2, 'B', 'upper-B'),
          (3, 'a', 'lower-a'),
          (4, 'B', 'upper-B-2'),
          (5, 'c', 'lower-c')
      `);

      // 1. SELECT DISTINCT with NOCASE / RTRIM
      await env.query3Way("SELECT count(*) FROM (SELECT DISTINCT a FROM tc)");
      await env.query3Way("SELECT count(*) FROM (SELECT DISTINCT b FROM tc)");
      await env.query3Way("SELECT lower(x) FROM (SELECT DISTINCT a AS x FROM tc) ORDER BY 1");
      await env.query3Way("SELECT rtrim(x) FROM (SELECT DISTINCT b AS x FROM tc) ORDER BY 1");

      // 2. UNION / INTERSECT / EXCEPT with NOCASE / RTRIM
      await env.query3Way("SELECT count(*) FROM (SELECT a FROM tc UNION SELECT 'ALPHA' UNION SELECT 'beta')");
      await env.query3Way("SELECT count(*) FROM (SELECT 'ALPHA' UNION SELECT a FROM tc)");
      await env.query3Way("SELECT count(*) FROM (SELECT b FROM tc UNION SELECT 'x' UNION SELECT 'y    ')");
      await env.query3Way("SELECT lower(a) FROM (SELECT a FROM tc INTERSECT SELECT 'ALPHA') ORDER BY 1");
      await env.query3Way("SELECT lower(a) FROM (SELECT a FROM tc EXCEPT SELECT 'ALPHA' EXCEPT SELECT 'BETA') ORDER BY 1");
      await env.query3Way("SELECT rtrim(b) FROM (SELECT b FROM tc EXCEPT SELECT 'x' EXCEPT SELECT 'y') ORDER BY 1");
      // BINARY vs NOCASE precedence in UNION
      await env.query3Way("SELECT count(*) FROM (SELECT ab FROM tc UNION SELECT a FROM tc)");
      await env.query3Way("SELECT count(*) FROM (SELECT a FROM tc UNION SELECT ab FROM tc)");

      // 3. Multi-collation composite index (a COLLATE BINARY, a COLLATE NOCASE)
      await env.query3Way("SELECT id, a, payload FROM t_mc WHERE a = 'b' COLLATE NOCASE ORDER BY id");
      await env.query3Way("SELECT id, a, payload FROM t_mc WHERE a = 'b' COLLATE BINARY ORDER BY id");
      await env.query3Way("SELECT id, a, payload FROM t_mc WHERE a = 'B' COLLATE BINARY AND a = 'b' COLLATE NOCASE ORDER BY id");

      // 4. nullif(a, b) with NOCASE / RTRIM / explicit COLLATE
      await env.query3Way("SELECT id, nullif(a, 'ALPHA'), nullif('ALPHA', a), nullif(b, 'x'), nullif('x', b) FROM tc ORDER BY id");
      await env.query3Way("SELECT id, nullif(ab, 'A'), nullif(ab, 'A' COLLATE NOCASE), nullif('a' COLLATE BINARY, a), nullif(a, 'ALPHA' COLLATE BINARY) FROM tc ORDER BY id");

      // 5. Scalar min(a, b) / max(a, b) with column and explicit collations
      await env.query3Way("SELECT id, min(a, 'B'), max(a, 'B'), min('B', a), max('B', a) FROM tc ORDER BY id");
      await env.query3Way("SELECT min('b' COLLATE NOCASE, 'A'), max('b' COLLATE NOCASE, 'A'), min('a' COLLATE BINARY, 'B' COLLATE NOCASE), max('a' COLLATE BINARY, 'B' COLLATE NOCASE)");
      await env.query3Way("SELECT id, min(ab, a), max(ab, a), min(a, ab), max(a, ab) FROM tc ORDER BY id");
    } finally {
      env.close();
    }
  });

  it("matches SQLite on IN affinity/collation, SELECT DISTINCT ORDER BY, ON CONFLICT IPK NULL guard, and excluded.* in all expressions", async () => {
    const env = createThreeWayEnv(808, 6, 3);
    try {
      await env.execAll("CREATE TABLE ti (id INTEGER PRIMARY KEY, col_int INTEGER, col_txt TEXT, col_nc TEXT COLLATE NOCASE)");
      await env.execAll("INSERT INTO ti VALUES (1, 1, '1', 'Abc'), (2, 2, '2', 'Def')");

      // IN list & IN subquery affinity/collation vs SQLite
      await env.query3Way("SELECT id, '1' IN (col_int), '1' IN (col_int, 2), col_int IN ('1'), '1' IN (SELECT col_int FROM ti) FROM ti ORDER BY id");
      await env.query3Way("SELECT id, 1 IN (col_txt), col_txt IN (1), 1 IN (SELECT col_txt FROM ti) FROM ti ORDER BY id");
      await env.query3Way("SELECT id, 'abc' IN (col_nc), col_nc IN ('abc'), 'abc' IN (SELECT col_nc FROM ti), 'abc' IN ('ABC' COLLATE NOCASE) FROM ti ORDER BY id");

      // SELECT DISTINCT + ORDER BY (alias, original column, table-qualified, non-selected)
      await env.execAll("CREATE TABLE td (a INTEGER, b INTEGER)");
      await env.execAll("INSERT INTO td VALUES (3, 10), (1, 30), (2, 20), (3, 5), (1, 40)");
      await env.query3Way("SELECT DISTINCT a AS col1 FROM td ORDER BY a");
      await env.query3Way("SELECT DISTINCT a AS col1 FROM td ORDER BY col1");
      await env.query3Way("SELECT DISTINCT a AS col1 FROM td ORDER BY td.a DESC");
      await env.query3Way("SELECT DISTINCT a FROM td ORDER BY td.a");
      await env.query3Way("SELECT DISTINCT a + 1 AS col1 FROM td ORDER BY a + 1 DESC");
      await env.query3Way("SELECT DISTINCT a AS col1, count(*) AS cnt FROM td GROUP BY a ORDER BY a DESC");
      await env.query3Way("SELECT DISTINCT a, count(*) AS cnt FROM td GROUP BY a ORDER BY td.a");

      // ON CONFLICT (u) DO UPDATE SET id = NULL on IPK MUST fail with ConstraintError (NEVER write PK = NULL!)
      await env.execAll("CREATE TABLE tup (id INTEGER PRIMARY KEY, u INTEGER UNIQUE, v INTEGER, tag TEXT)");
      await env.execAll("INSERT INTO tup VALUES (1, 100, 10, 'init'), (2, 200, 20, 'ok_two')");

      expect(() =>
        env.oracle.run("INSERT INTO tup VALUES (9, 100, 99, 'bad') ON CONFLICT (u) DO UPDATE SET id = NULL"),
      ).toThrow();
      await expect(
        env.engineSingle.run("INSERT INTO tup VALUES (9, 100, 99, 'bad') ON CONFLICT (u) DO UPDATE SET id = NULL"),
      ).rejects.toThrow(ConstraintError);
      await expect(
        env.engineMulti.run("INSERT INTO tup VALUES (9, 100, 99, 'bad') ON CONFLICT (u) DO UPDATE SET id = NULL"),
      ).rejects.toThrow(ConstraintError);
      await env.query3Way("SELECT id, u, v, tag FROM tup ORDER BY id");

      // ON CONFLICT DO UPDATE with excluded.* inside IS DISTINCT FROM, BETWEEN, IN, LIKE, subquery
      await env.execAll(
        "INSERT INTO tup VALUES (1, 100, 10, 'skip'), (2, 200, 25, 'updated') ON CONFLICT (id) DO UPDATE SET v = excluded.v, tag = excluded.tag WHERE tup.v IS DISTINCT FROM excluded.v",
      );
      await env.query3Way("SELECT id, u, v, tag FROM tup ORDER BY id");

      await env.execAll(
        "INSERT INTO tup VALUES (1, 100, 15, 'betw'), (2, 200, 99, 'out') ON CONFLICT (id) DO UPDATE SET v = excluded.v, tag = excluded.tag WHERE excluded.v BETWEEN 10 AND 50",
      );
      await env.query3Way("SELECT id, u, v, tag FROM tup ORDER BY id");

      await env.execAll(
        "INSERT INTO tup VALUES (1, 100, 30, 'in_hit'), (2, 200, 31, 'in_miss') ON CONFLICT (id) DO UPDATE SET v = excluded.v, tag = excluded.tag WHERE excluded.v IN (20, 30, 40)",
      );
      await env.query3Way("SELECT id, u, v, tag FROM tup ORDER BY id");

      await env.execAll(
        "INSERT INTO tup VALUES (1, 100, 40, 'ok_like'), (2, 200, 41, 'no_like') ON CONFLICT (id) DO UPDATE SET v = excluded.v, tag = excluded.tag WHERE excluded.tag LIKE 'ok%'",
      );
      await env.query3Way("SELECT id, u, v, tag FROM tup ORDER BY id");

      // excluded.* inside correlated subquery in ON CONFLICT DO UPDATE (single unified bindExpr)
      await env.execAll(
        "INSERT INTO tup VALUES (1, 100, 50, 'subq_hit'), (2, 200, 5, 'subq_miss') ON CONFLICT (id) DO UPDATE SET v = excluded.v, tag = excluded.tag WHERE EXISTS (SELECT 1 FROM tup t2 WHERE t2.v < excluded.v)",
      );
      await env.query3Way("SELECT id, u, v, tag FROM tup ORDER BY id");
    } finally {
      env.close();
    }
  });

  it("terminates Coprocessor pagination accurately when plan.limit > batchSize", async () => {
    const client = new InMemTxnClient({ regionSpans: SINGLE_REGION_SPANS, maxBatchRows: 3 });
    const engine = new SqlEngine(client);
    await engine.run("CREATE TABLE lim_t (id INTEGER PRIMARY KEY, v INTEGER)");
    // 1,600 行挿入 (DEFAULT_BATCH_SIZE=1024 も maxBatchRows=3 も両方超えるサイズ)
    await engine.run("BEGIN");
    for (let start = 1; start <= 1600; start += 100) {
      const vals: string[] = [];
      for (let id = start; id < start + 100; id++) vals.push(`(${id}, ${id * 2})`);
      await engine.run(`INSERT INTO lim_t VALUES ${vals.join(", ")}`);
    }
    await engine.run("COMMIT");

    const catalog = await client.getCatalog();
    const table = catalog.tablesByFoldedName.get("lim_t")!;
    const dataSpan = {
      startKey: new Uint8Array([KEY_PREFIX_DATA]),
      endKey: new Uint8Array([KEY_PREFIX_DATA + 1]),
    };

    // Case 1: plan.limit = 1100 > DEFAULT_BATCH_SIZE (1024), total rows = 1600
    // 正確に 1100 行で停止すること (全 1600 行まで走査し続けてはならない!)
    const txn1 = await client.begin({ readOnly: true });
    const planLarge: V2CoprocessorPlan = {
      kind: "v2_scan",
      outputTypes: ["mixed", "mixed"],
      scanKind: "table",
      table,
      exactHeaderMatched: false,
      outputSlots: [0, 1],
      limit: 1100,
      params: [],
    };
    let countLarge = 0;
    for await (const b of txn1.execCoprocessor([dataSpan], () => planLarge)) {
      countLarge += b.rowCount;
    }
    await txn1.commit();
    expect(countLarge).toBe(1100);

    // Case 2: plan.limit = 5 > maxBatchRows = 3 -> 正確に 5 行 (2 ページ: 3 + 2) で停止!
    client.resetMetrics();
    const txn2 = await client.begin({ readOnly: true });
    const planSmall: V2CoprocessorPlan = {
      ...planLarge,
      limit: 5,
    };
    let countSmall = 0;
    for await (const b of txn2.execCoprocessor([dataSpan], () => planSmall)) {
      countSmall += b.rowCount;
    }
    await txn2.commit();
    expect(countSmall).toBe(5);
    expect(client.metrics.coprocessorPages).toBe(2);
  });

  it("rejects oversized parameter index ?1000000000 cleanly before allocating", async () => {
    const client = new InMemTxnClient();
    const engine = new SqlEngine(client);
    await expect(engine.run("SELECT ?1000000000")).rejects.toThrow(SqlError);
    await expect(engine.run("SELECT ?99999999")).rejects.toThrow(SqlError);
  });

  it("passes randomized 3-way placement equivalence sweep across 5 seeds (4-16 Regions, batchSize=3)", async () => {
    for (let seed = 1; seed <= 5; seed++) {
      const rng = new SeededRng(seed * 9973);
      const regionCount = rng.int(4, 16);
      const env = createThreeWayEnv(seed * 1009, regionCount, 3);
      try {
        await env.execAll(
          "CREATE TABLE items (id INTEGER PRIMARY KEY, cat TEXT COLLATE NOCASE, price REAL, qty INTEGER, code TEXT UNIQUE)",
        );
        await env.execAll("CREATE INDEX idx_items_cat_price ON items (cat, price DESC)");
        await env.execAll("CREATE TABLE cats (cat TEXT COLLATE NOCASE PRIMARY KEY, label TEXT) WITHOUT ROWID");

        const cats = ["Alpha", "alpha", "Beta", "BETA", "Gamma", "Delta"];
        await env.execAll(
          "INSERT INTO cats VALUES ('Alpha', 'A-label'), ('Beta', 'B-label'), ('Gamma', 'G-label'), ('Omega', 'O-label')",
        );

        for (let i = 1; i <= 45; i++) {
          const cat = cats[rng.int(0, cats.length - 1)]!;
          const price = i % 7 === 0 ? null : Math.round((rng.int(-50, 200) + rng.int(0, 3) * 0.25) * 100) / 100;
          const qty = i % 9 === 0 ? null : rng.int(-5, 25);
          const code = i % 6 === 0 ? null : `C${i}`;
          await env.execAll("INSERT INTO items VALUES (?, ?, ?, ?, ?)", [
            sqlInt(BigInt(i)),
            sqlText(cat),
            price === null ? null : { tag: "real", value: price },
            qty === null ? null : sqlInt(BigInt(qty)),
            code === null ? null : sqlText(code),
          ]);
        }

        const queries: [string, "nosort" | "rowsort"][] = [
          ["SELECT id, cat, price, qty FROM items WHERE id IN (2, 7, 15, 29, 44) ORDER BY id", "nosort"],
          ["SELECT id, cat, price FROM items WHERE cat = 'alpha' AND price >= 0 ORDER BY price DESC, id ASC", "nosort"],
          ["SELECT id, code FROM items WHERE code IS NULL ORDER BY id", "nosort"],
          ["SELECT id, code FROM items WHERE code >= 'C10' AND code <= 'C25' ORDER BY code", "nosort"],
          ["SELECT count(*), count(price), sum(qty), total(price), min(price), max(price) FROM items", "nosort"],
          ["SELECT lower(cat), count(*), sum(qty), min(price), max(price) FROM items GROUP BY cat ORDER BY 1", "nosort"],
          ["SELECT id, price FROM items ORDER BY price DESC NULLS LAST, id ASC LIMIT 7 OFFSET 2", "nosort"],
          ["SELECT i.id, i.cat, c.label FROM items i INNER JOIN cats c ON i.cat = c.cat WHERE i.qty > 0 ORDER BY i.id", "nosort"],
          ["SELECT c.cat, c.label, i.id FROM cats c LEFT JOIN items i ON c.cat = i.cat AND i.price > 50 ORDER BY c.cat, i.id", "nosort"],
          ["SELECT c.cat FROM cats c LEFT JOIN items i ON c.cat = i.cat WHERE i.id IS NULL ORDER BY c.cat", "nosort"],
          ["SELECT lower(c_alias) FROM (SELECT DISTINCT cat AS c_alias FROM items ORDER BY cat) ORDER BY 1", "nosort"],
          ["SELECT count(*) FROM (SELECT cat FROM items INTERSECT SELECT cat FROM cats)", "nosort"],
          ["SELECT count(*) FROM (SELECT cat FROM cats EXCEPT SELECT cat FROM items)", "nosort"],
          ["SELECT id FROM items WHERE price > (SELECT avg(price) FROM items) ORDER BY id", "nosort"],
        ];

        for (const [sql, sortMode] of queries) {
          await env.query3Way(sql, { sortMode });
        }

        // 多段ページングが実際に発火していることを検証
        expect(env.clientMulti.metrics.coprocessorPages).toBeGreaterThan(regionCount);
      } finally {
        env.close();
      }
    }
  });

  it("enforces SqlEngine session contract: minReadTs propagation, BEGIN behavior, StaleSchemaError retry, multi-stmt params slicing, and post-commit-failure ROLLBACK", async () => {
    const client = new InMemTxnClient({
      regionSpans: buildRandomRegionSpans(42, 6),
      enforceSerializable: true,
    });
    const engine = new SqlEngine(client);
    await engine.run("CREATE TABLE mp (id INTEGER PRIMARY KEY, v TEXT)");

    // 1. Multi-statement params slicing (including WITH CTE + subsequent statement)
    const multiRes = await engine.run(
      "INSERT INTO mp VALUES (?, ?); INSERT INTO mp VALUES (?, ?); WITH c AS (SELECT ? AS lim) SELECT id, v FROM mp WHERE id <= (SELECT lim FROM c) ORDER BY id",
      [sqlInt(1n), sqlText("one"), sqlInt(2n), sqlText("two"), sqlInt(2n)],
    );
    expect(multiRes.rows).toEqual([
      [sqlInt(1n), sqlText("one")],
      [sqlInt(2n), sqlText("two")],
    ]);

    // 2. lastCommitTs -> minReadTs monotonic propagation
    expect(client.beginCalls.length).toBeGreaterThanOrEqual(3);
    const secondCall = client.beginCalls[1]!;
    const thirdCall = client.beginCalls[2]!;
    expect(secondCall.minReadTs).toBeDefined();
    expect(thirdCall.minReadTs).toBeDefined();
    expect(compareHlc(thirdCall.minReadTs!, secondCall.minReadTs!)).toBeGreaterThanOrEqual(0);

    // 3. BEGIN DEFERRED / IMMEDIATE / EXCLUSIVE behavior forwarding
    for (const behavior of ["DEFERRED", "IMMEDIATE", "EXCLUSIVE"] as const) {
      await engine.run(`BEGIN ${behavior}`);
      expect(client.beginCalls[client.beginCalls.length - 1]!.behavior).toBe(behavior);
      await engine.run("COMMIT");
    }

    // 4. Autocommit StaleSchemaError refresh + retry (succeeds after 2 injected failures)
    client.injectStaleSchemaErrors(2);
    const afterRetry = await engine.run("SELECT count(*) FROM mp");
    expect(afterRetry.rows).toEqual([[sqlInt(2n)]]);

    // StaleSchemaError inside explicit BEGIN is NOT retried and propagates immediately
    await engine.run("BEGIN");
    client.injectStaleSchemaErrors(1);
    await expect(engine.run("SELECT count(*) FROM mp")).rejects.toThrow(StaleSchemaError);
    await engine.run("ROLLBACK");

    // 5. Post-COMMIT-failure graceful ROLLBACK on Serializable ConflictError
    const t2 = new SqlEngine(client);
    await engine.run("BEGIN");
    await t2.run("BEGIN");
    await engine.run("SELECT v FROM mp WHERE id = 1");
    await engine.run("INSERT INTO mp VALUES (3, 'three')");
    await t2.run("DELETE FROM mp WHERE id = 1");
    await t2.run("COMMIT");
    await expect(engine.run("COMMIT")).rejects.toThrow(ConflictError);
    expect(engine.inTransaction()).toBe(false);
    // Immediate ROLLBACK after failed COMMIT succeeds gracefully (idempotent cleanup)
    await expect(engine.run("ROLLBACK")).resolves.toEqual({ columns: [], rows: [] });
    // A second ROLLBACK with no active txn still throws SqlError
    await expect(engine.run("ROLLBACK")).rejects.toThrow(SqlError);
  });

  it("enforces ResourceLimitError on blocking operators, Coprocessor state, and DML buffers", async () => {
    const client = new InMemTxnClient({ regionSpans: buildRandomRegionSpans(99, 4) });
    const setup = new SqlEngine(client);
    await setup.run("CREATE TABLE big (id INTEGER PRIMARY KEY, grp INTEGER, pad TEXT)");
    const pad = "x".repeat(256);
    await setup.run("BEGIN");
    for (let i = 1; i <= 40; i++) {
      await setup.run("INSERT INTO big VALUES (?, ?, ?)", [
        sqlInt(BigInt(i)),
        sqlInt(BigInt(i)),
        sqlText(`${pad}_${i}`),
      ]);
    }
    await setup.run("COMMIT");

    const tight = new SqlEngine(client, { maxMemoryBytes: 1024 });
    // Sort
    await expect(tight.run("SELECT id, pad FROM big ORDER BY pad")).rejects.toThrow(ResourceLimitError);
    // HashAgg / Coprocessor PartialAgg
    await expect(tight.run("SELECT grp, count(*), min(pad) FROM big GROUP BY grp")).rejects.toThrow(
      ResourceLimitError,
    );
    // Coprocessor TopN
    await expect(tight.run("SELECT id, pad FROM big ORDER BY pad LIMIT 30")).rejects.toThrow(
      ResourceLimitError,
    );
    // Distinct
    await expect(tight.run("SELECT DISTINCT pad FROM big")).rejects.toThrow(ResourceLimitError);
    // Compound UNION
    await expect(tight.run("SELECT pad FROM big UNION SELECT pad FROM big")).rejects.toThrow(
      ResourceLimitError,
    );
    // HashJoin
    await expect(
      tight.run("SELECT a.id, b.pad FROM big a JOIN big b ON a.id = b.id"),
    ).rejects.toThrow(ResourceLimitError);
    // DML materialized buffer (UPDATE / DELETE)
    await expect(tight.run("UPDATE big SET grp = grp + 1")).rejects.toThrow(ResourceLimitError);
    await expect(tight.run("DELETE FROM big")).rejects.toThrow(ResourceLimitError);
  });
});
