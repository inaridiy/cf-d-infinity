// 3-way 配置等価性・最適化等価性・厳密差分オラクルテスト。
//
// 同一スキーマ・データ・クエリを以下 3 環境で実行し、厳密一致を検証する:
//   (1) SqliteOracle (`node:sqlite` 厳密 5 型取得)
//   (2) 1-Region + `disableOptimizations: true` (最適化なし単一シャード)
//   (3) ランダム 4〜16 Region + Coprocessor 有効 + 極小 `maxBatchRows = 3` (多段 resumeKey 強制)
//
// 規則 2 / 規則 4: 行の配置 (Region 分割数・境界) によって結果やエラーが変化してはならない。

import { describe, expect, it } from "vitest";
import { getValue } from "../src/batch";
import { KEY_PREFIX_DATA, KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX, compareBytes, encodeDataTableSpan } from "../src/codec/key";
import type { KeySpan } from "../src/contracts/phase1";
import { ConflictError, ConstraintError, ResourceLimitError, SqlError, StaleSchemaError } from "../src/errors";
import { compareHlc } from "../src/hlc";
import { SqlEngine } from "../src/exec/engine";
import { bindSingleStatement } from "../src/sql/binder";
import { optimizeAndPlan } from "../src/sql/optimizer";
import type { PhysicalPlan, V2CoprocessorPlan } from "../src/sql/plan";
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import { onAll } from "./open/helpers";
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
      ).toThrow(/datatype mismatch/);
      await expect(
        env.engineSingle.run("INSERT INTO tup VALUES (9, 100, 99, 'bad') ON CONFLICT (u) DO UPDATE SET id = NULL"),
      ).rejects.toThrow(/datatype mismatch/);
      await expect(
        env.engineMulti.run("INSERT INTO tup VALUES (9, 100, 99, 'bad') ON CONFLICT (u) DO UPDATE SET id = NULL"),
      ).rejects.toThrow(/datatype mismatch/);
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
    // 計画器と同じく、全表走査は表の区間だけを読む (軸 B)。
    const dataSpan = encodeDataTableSpan(table.tableId);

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
    // DML materialized buffer (UPDATE / DELETE): 主キー射影 (40行×16B=640B) と RETURNING バッファの両方が上限に従う
    const tightDml = new SqlEngine(client, { maxMemoryBytes: 512 });
    await expect(tightDml.run("UPDATE big SET grp = grp + 1")).rejects.toThrow(ResourceLimitError);
    await expect(tightDml.run("DELETE FROM big")).rejects.toThrow(ResourceLimitError);
    await expect(tight.run("UPDATE big SET grp = grp + 1 RETURNING pad")).rejects.toThrow(ResourceLimitError);
  });
});

// ---- Phase 1 ゲート硬化 Track B の規則 2 オラクル ----
//
// いずれも先に失敗を確認してから直した欠陥の検出器。エラーになる文は SQLite と同じ文言まで比べる
// (UPSERT の対象選択や制約の検査順はエラーの表示に出るため)。

/** 3 環境で同じ文を流し、SQLite が失敗すれば両方が同じ文言で失敗し、成功すれば厳密に同じ結果を返すことを確かめる。 */
async function sameOutcome(
  env: ThreeWayEnv,
  sql: string,
  opts: { params?: readonly SqlValue[]; sortMode?: "nosort" | "rowsort" } = {},
): Promise<void> {
  const params = opts.params ?? [];
  const attempt = async <T>(f: () => Promise<T> | T): Promise<{ ok: T } | { err: string }> => {
    try {
      return { ok: await f() };
    } catch (e) {
      return { err: (e as Error).message };
    }
  };
  const o = await attempt(() => env.oracle.run(sql, params));
  const s = await attempt(() => env.engineSingle.run(sql, params));
  const m = await attempt(() => env.engineMulti.run(sql, params));
  if ("err" in o) {
    expect("err" in s ? s.err : "(succeeded)", `1-region on:\n${sql}`).toBe(o.err);
    expect("err" in m ? m.err : "(succeeded)", `multi-region on:\n${sql}`).toBe(o.err);
    return;
  }
  if ("err" in s) throw new Error(`1-region unexpected error on:\n${sql}\nError: ${s.err}`);
  if ("err" in m) throw new Error(`multi-region unexpected error on:\n${sql}\nError: ${m.err}`);
  const sortMode = opts.sortMode ?? "nosort";
  for (const [label, res] of [
    ["1-region", s.ok],
    ["multi-region", m.ok],
  ] as const) {
    const cmp = compareStrictResults(o.ok, res, { sortMode });
    if (!cmp.ok) throw new Error(`${label} vs SQLite mismatch on:\n${sql}\nDiff: ${cmp.diff}`);
  }
}

describe("Phase 1 gate hardening Track B oracles (SQLite vs 1-Region vs 4-16 Regions)", () => {
  it("SUM/TOTAL/AVG は正確な和を 1 回だけ丸め、Region 数・分割境界に依らず SQLite と一致する", async () => {
    for (const [seed, regions] of [
      [11, 4],
      [12, 9],
      [13, 16],
    ] as const) {
      const env = createThreeWayEnv(seed, regions, 3);
      try {
        // 2 進で正確でない REAL を 40 行。部分和の切れ目は Region 境界とページ境界 (3 行) で変わる。
        await env.execAll("CREATE TABLE ev (v INTEGER, r REAL)");
        for (let i = 0; i < 40; i++) {
          await env.execAll(`INSERT INTO ev VALUES (${(i * 13) % 17}, ${i}.0 / 3)`);
        }
        await env.query3Way("SELECT v, sum(r), total(r), avg(r), count(r) FROM ev GROUP BY v ORDER BY v");
        await env.query3Way("SELECT sum(r), total(r), avg(r), sum(r * 7.1), avg(r / 9) FROM ev");

        // 型の付かない列で記憶域クラスを保ったまま、群ごとに 1 つの性質を確かめる。
        await env.execAll("CREATE TABLE s (g INTEGER, x)");
        const groups: [number, string[]][] = [
          [1, ["0.1", "0.2", "0.3"]], // 補償和: 0.6 (素朴な和は 0.6000000000000001)
          [2, ["9223372036854775807", "-9223372036854775808"]], // sum は INTEGER -1、total -1.0、avg -0.5
          [3, ["1e308", "1", "-1e308"]], // 大きな打ち消し: 1.0
          [4, ["'12'", "' 7 '", "3"]], // 整数表記の TEXT は整数として数える: INTEGER 22
          [5, ["'true'", "'abc'"]], // 非数値 TEXT は REAL 0.0
          [6, ["x'3132'", "1"]], // BLOB は常に実数 (先頭の数値接頭辞): 13.0
          [7, ["'12.0'", "'1e2'", "'12abc'", "3"]], // 整数でない TEXT は REAL: 127.0
          [8, ["'9223372036854775808'", "1"]], // int64 を超える整数表記は REAL
          [9, ["NULL", "NULL"]], // sum NULL・total 0.0・avg NULL
          [10, ["4.9406564584124654e-324", "4.9406564584124654e-324", "-0.0"]], // 非正規数の正確な和
          [11, ["1e308", "1e308"]], // 正しく溢れて Inf
          [12, ["0.1", "7", "0.7", "-3"]], // 整数と実数の混在
        ];
        for (const [g, xs] of groups) {
          for (const x of xs) await env.execAll(`INSERT INTO s VALUES (${g}, ${x})`);
        }
        await env.query3Way(
          "SELECT g, sum(x), typeof(sum(x)), total(x), typeof(total(x)), avg(x), count(x) FROM s GROUP BY g ORDER BY g",
        );
        await env.query3Way("SELECT g, sum(DISTINCT x), typeof(sum(DISTINCT x)) FROM s GROUP BY g ORDER BY g");
        await env.query3Way("SELECT sum(x), total(x), avg(x) FROM s WHERE g IN (1, 3, 12)");
        await env.query3Way("SELECT sum(x), typeof(sum(x)) FROM s WHERE g IN (4, 9)");
        await env.query3Way("SELECT total(x), sum(x) FROM s WHERE g = 99");
        // 未確定の書込がある取引の中 (Coprocessor を使わず scanKv で全集約する経路) でも同じ値になる。
        await env.execAll("BEGIN");
        await env.execAll("INSERT INTO ev VALUES (3, 0.1), (3, 0.2), (99, 1e308), (99, 1), (99, -1e308)");
        await env.query3Way("SELECT v, sum(r), total(r), avg(r) FROM ev GROUP BY v ORDER BY v");
        await env.execAll("COMMIT");
        await env.query3Way("SELECT v, sum(r), total(r), avg(r) FROM ev GROUP BY v ORDER BY v");
      } finally {
        env.close();
      }
    }
  });

  it("途中で float64 や int64 の範囲を超える和は SQLite では走査順依存なので、配置の間で一致することだけを確かめる", async () => {
    const env = createThreeWayEnv(21, 12, 3);
    try {
      await env.execAll("CREATE TABLE o (g INTEGER, x)");
      for (const [g, x] of [
        [1, "1e308"],
        [1, "1e308"],
        [1, "-1e308"], // 正確な和は 1e308 (SQLite は順により Inf)
        [2, "9223372036854775807"],
        [2, "1"],
        [2, "-1"], // 全体和は int64 に収まる (SQLite は途中溢れでエラーになりうる)
        [3, "9223372036854775807"],
        [3, "1"], // 全体和が溢れる: どの配置でも integer overflow
      ] as const) {
        await env.execAll(`INSERT INTO o VALUES (${g}, ${x})`);
      }
      await env.queryPlacement2Way("SELECT g, sum(x), total(x), avg(x) FROM o WHERE g IN (1, 2) GROUP BY g ORDER BY g");
      await env.queryPlacement2Way("SELECT sum(x) FROM o WHERE g = 3");
      await expect(env.engineMulti.run("SELECT sum(x) FROM o WHERE g = 3")).rejects.toThrow("integer overflow");
      const r = await env.engineMulti.run("SELECT sum(x), typeof(sum(x)) FROM o WHERE g IN (1, 2) GROUP BY g ORDER BY g");
      expect(r.rows).toEqual([
        [{ tag: "real", value: 1e308 }, sqlText("real")],
        [sqlInt(9223372036854775807n), sqlText("integer")],
      ]);
    } finally {
      env.close();
    }
  });

  it("ADD COLUMN の DEFAULT は列の親和性を適用した値で旧行・新行・索引に現れる", async () => {
    const env = createThreeWayEnv(31, 8, 3);
    try {
      await env.execAll("CREATE TABLE d (k INTEGER PRIMARY KEY, x TEXT)");
      for (let k = 1; k <= 12; k++) await env.execAll(`INSERT INTO d VALUES (${k}, 'old${k}')`);
      await env.execAll("ALTER TABLE d ADD COLUMN c INTEGER DEFAULT '42'");
      await env.execAll("ALTER TABLE d ADD COLUMN r REAL DEFAULT '3.5'");
      await env.execAll("ALTER TABLE d ADD COLUMN t TEXT DEFAULT 123");
      await env.execAll("ALTER TABLE d ADD COLUMN n NUMERIC DEFAULT '1e2'");
      await env.execAll("ALTER TABLE d ADD COLUMN i2 INTEGER DEFAULT 2.0");
      await env.execAll("ALTER TABLE d ADD COLUMN z REAL DEFAULT -0.0");
      for (let k = 13; k <= 18; k++) await env.execAll(`INSERT INTO d (k, x) VALUES (${k}, 'new${k}')`);
      await env.execAll("INSERT INTO d (k, x, c, t) VALUES (19, 'explicit', '7', 8)");
      await env.execAll("CREATE INDEX d_c ON d (c)");
      await env.execAll("CREATE INDEX d_t ON d (t, n)");
      await env.execAll("CREATE UNIQUE INDEX d_kc ON d (c, k)");

      const cols = "k, c, typeof(c), r, typeof(r), t, typeof(t), n, typeof(n), i2, typeof(i2), z";
      await env.query3Way(`SELECT ${cols} FROM d ORDER BY k`);
      // 索引経由と全走査が同じ行を返すこと (旧行の索引エントリが TEXT '42' で作られていれば外れる)。
      for (const where of ["c = 42", "+c = 42", "c = '42'", "t = '123'", "+t = '123'", "t = 123 AND n = 100", "c > 40"]) {
        await env.query3Way(`SELECT k FROM d WHERE ${where} ORDER BY k`);
      }
      await env.query3Way("SELECT c, count(*) FROM d GROUP BY c ORDER BY c");
    } finally {
      env.close();
    }
  });

  it("制約索引は表に従属する: RENAME 後に旧名で作り直せる・DROP INDEX できない・sqlite_ 名と表名の索引は拒否", async () => {
    const env = createThreeWayEnv(41, 6, 3);
    try {
      const steps = [
        "CREATE TABLE t1 (id INTEGER PRIMARY KEY, u TEXT UNIQUE)",
        "INSERT INTO t1 VALUES (1, 'a'), (2, 'b')",
        "DROP INDEX sqlite_autoindex_t1_1",
        "ALTER TABLE t1 RENAME TO t2",
        "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v TEXT UNIQUE)",
        "INSERT INTO t1 VALUES (1, 'a'), (2, 'b')",
        "INSERT INTO t2 (id, u) VALUES (3, 'a')",
        "INSERT INTO t1 (id, v) VALUES (3, 'b')",
        "INSERT INTO t2 (id, u) VALUES (3, 'c')",
        "SELECT id, u FROM t2 ORDER BY id",
        "SELECT id, v FROM t1 ORDER BY id",
        "DROP INDEX sqlite_autoindex_t2_1",
        "DROP INDEX sqlite_autoindex_t1_1",
        "CREATE TABLE sqlite_foo (x)",
        "CREATE TABLE SQLite_Foo (x)",
        "CREATE INDEX sqlite_i ON t1 (v)",
        "CREATE INDEX IF NOT EXISTS sqlite_i ON t1 (v)",
        "ALTER TABLE t2 RENAME TO sqlite_t2",
        "CREATE INDEX t2 ON t1 (v)",
        "CREATE INDEX IF NOT EXISTS t2 ON t1 (v)",
        "CREATE INDEX t1_v ON t1 (v)",
        "CREATE INDEX IF NOT EXISTS t1_v ON t1 (id)",
        "CREATE INDEX t1_v ON t1 (id)",
        "CREATE TABLE t1_v (x)",
        "ALTER TABLE t2 RENAME TO t1_v",
        "DROP INDEX t1_v",
        "SELECT v FROM t1 WHERE v = 'b'",
        // 複合主キーの hidden rowid 表: 主キーの制約索引も落とせず、RENAME 後の作り直しで衝突しない。
        "CREATE TABLE h (a INTEGER, b TEXT, PRIMARY KEY (a, b))",
        "DROP INDEX sqlite_autoindex_h_1",
        "ALTER TABLE h RENAME TO h_old",
        "CREATE TABLE h (a INTEGER, b TEXT, PRIMARY KEY (a, b))",
        "INSERT INTO h VALUES (1, 'x'), (1, 'y')",
        "INSERT INTO h VALUES (1, 'x')",
        "INSERT INTO h_old VALUES (1, 'x')",
        "INSERT INTO h_old VALUES (1, 'x')",
      ];
      for (const sql of steps) await sameOutcome(env, sql);
    } finally {
      env.close();
    }
  });

  it("UPSERT は SQLite と同じ制約順で最初の衝突を選ぶ (対象制約優先・作成の逆順・IPK の後回し)", async () => {
    const run = async (seed: number, setup: readonly string[], stmts: readonly string[]) => {
      const env = createThreeWayEnv(seed, 4 + (seed % 9), 3);
      try {
        for (const sql of setup) await env.execAll(sql);
        for (const sql of stmts) await sameOutcome(env, sql);
      } finally {
        env.close();
      }
    };
    const u = ["CREATE TABLE u (a INTEGER UNIQUE, b INTEGER UNIQUE, v)", "INSERT INTO u VALUES (1, 10, 'r1'), (2, 20, 'r2')"];
    const uq = "SELECT a, b, v FROM u ORDER BY a";
    await run(51, u, ["INSERT INTO u VALUES (1, 20, 'x')", uq]);
    await run(52, u, ["INSERT INTO u VALUES (1, 20, 'x') ON CONFLICT(a) DO UPDATE SET v = 'ta' RETURNING a, b, v", uq]);
    await run(53, u, ["INSERT INTO u VALUES (3, 20, 'x') ON CONFLICT(a) DO UPDATE SET v = 'ta'", uq]);
    await run(54, u, ["INSERT INTO u VALUES (1, 20, 'x') ON CONFLICT DO UPDATE SET v = 'catch'", uq]);
    await run(55, u, [
      "INSERT INTO u VALUES (1, 20, 'x') ON CONFLICT(b) DO UPDATE SET v = 'tb' ON CONFLICT(a) DO UPDATE SET v = 'ta'",
      uq,
    ]);
    await run(56, u, [
      "INSERT INTO u VALUES (1, 20, 'x') ON CONFLICT(a) DO UPDATE SET v = 'ta' ON CONFLICT(b) DO UPDATE SET v = 'tb'",
      uq,
    ]);
    await run(57, u, ["INSERT INTO u VALUES (1, 20, 'x') ON CONFLICT(b) DO NOTHING ON CONFLICT DO UPDATE SET v = 'c'", uq]);
    await run(58, u, ["INSERT INTO u VALUES (1, 20, 'x') ON CONFLICT(v) DO NOTHING", "INSERT INTO u VALUES (1, 20, 'x') ON CONFLICT(a, b) DO NOTHING"]);
    await run(59, [...u, "CREATE UNIQUE INDEX uv ON u (v)"], [
      "INSERT INTO u VALUES (1, 20, 'r2')",
      "INSERT INTO u VALUES (3, 20, 'r1') ON CONFLICT DO UPDATE SET v = v || '!'",
      uq,
    ]);
    // DO UPDATE の結果が別の行と衝突すれば ABORT (UPDATE と同じ検査)。
    await run(60, u, ["INSERT INTO u VALUES (1, 30, 'x') ON CONFLICT(a) DO UPDATE SET b = 20", uq]);

    const p = ["CREATE TABLE p (id INTEGER PRIMARY KEY, a INTEGER UNIQUE, v)", "INSERT INTO p VALUES (1, 10, 'r1'), (2, 20, 'r2')"];
    const pq = "SELECT id, a, v FROM p ORDER BY id";
    await run(61, p, ["INSERT INTO p VALUES (1, 20, 'x')", pq]);
    await run(62, p, ["INSERT INTO p VALUES (1, 20, 'x') ON CONFLICT(a) DO UPDATE SET v = 'by-a'", pq]);
    await run(63, p, ["INSERT INTO p VALUES (1, 30, 'x') ON CONFLICT(a) DO UPDATE SET v = 'by-a'", pq]);
    await run(64, p, ["INSERT INTO p VALUES (1, 20, 'x') ON CONFLICT DO UPDATE SET v = 'any'", pq]);
    await run(65, p, [
      "INSERT INTO p VALUES (1, 20, 'x') ON CONFLICT(a) DO NOTHING ON CONFLICT(id) DO UPDATE SET v = 'tid'",
      pq,
    ]);
    await run(66, p, [
      "INSERT INTO p VALUES (1, 20, 'x') ON CONFLICT(id) DO UPDATE SET v = 'tid' ON CONFLICT(a) DO UPDATE SET v = 'ta'",
      pq,
    ]);
    await run(67, p, [
      "INSERT INTO p VALUES (1, 30, 'x') ON CONFLICT(a) DO UPDATE SET v = 'ta' ON CONFLICT DO UPDATE SET v = 'catch'",
      pq,
    ]);
    await run(68, p, ["INSERT INTO p VALUES (1, 20, 'x') ON CONFLICT(a) DO UPDATE SET id = 1", pq]);
    await run(69, p, ["INSERT INTO p VALUES (1, 20, 'x') ON CONFLICT(rowid) DO UPDATE SET v = 'rid'", pq]);
    await run(70, p, ["UPDATE p SET id = 2, a = 10 WHERE id = 1", "UPDATE OR REPLACE p SET a = 20 WHERE id = 1", pq]);
    // rowid を後の句が対象にするときは、対象の制約の並び (句の順) の中で検査する (残りの索引より先)。
    const p3 = [
      "CREATE TABLE p3 (id INTEGER PRIMARY KEY, a UNIQUE, b UNIQUE, v)",
      "INSERT INTO p3 VALUES (1, 10, 100, 'r1'), (2, 20, 200, 'r2')",
    ];
    const p3q = "SELECT id, a, b, v FROM p3 ORDER BY id";
    await run(78, p3, [
      "INSERT INTO p3 VALUES (1, 30, 200, 'x') ON CONFLICT(a) DO NOTHING ON CONFLICT(id) DO UPDATE SET v = 'tid'",
      p3q,
    ]);
    await run(79, p3, [
      "INSERT INTO p3 VALUES (1, 30, 200, 'x') ON CONFLICT(a) DO NOTHING ON CONFLICT(id) DO UPDATE SET v = 'tid' ON CONFLICT DO UPDATE SET v = 'catch'",
      p3q,
    ]);
    await run(80, p3, ["INSERT INTO p3 VALUES (1, 30, 200, 'x') ON CONFLICT(a) DO UPDATE SET v = 'ta'", p3q]);
    // 後回しの rowid は、対象になった一意索引をすべて検査した後、残りの索引の前に検査する。
    const p4 = [
      "CREATE TABLE p4 (id INTEGER PRIMARY KEY, a UNIQUE, b UNIQUE, c UNIQUE, v)",
      "INSERT INTO p4 VALUES (1, 10, 100, 1000, 'r1'), (2, 20, 200, 2000, 'r2'), (3, 30, 300, 3000, 'r3')",
    ];
    const p4q = "SELECT id, a, b, c, v FROM p4 ORDER BY id";
    for (const [seed, stmt] of [
      [82, "INSERT INTO p4 VALUES (1, 40, 200, 4000, 'x') ON CONFLICT(a) DO NOTHING ON CONFLICT(b) DO UPDATE SET v = 'tb'"],
      [83, "INSERT INTO p4 VALUES (1, 40, 400, 3000, 'x') ON CONFLICT(a) DO NOTHING ON CONFLICT DO UPDATE SET v = 'catch'"],
      [84, "INSERT INTO p4 VALUES (1, 40, 200, 3000, 'x')"],
      [85, "INSERT INTO p4 VALUES (5, 40, 200, 3000, 'x') ON CONFLICT(a) DO NOTHING ON CONFLICT DO UPDATE SET v = 'catch'"],
      [86, "INSERT INTO p4 VALUES (5, 40, 200, 3000, 'x') ON CONFLICT(b) DO UPDATE SET v = 'tb' ON CONFLICT(c) DO UPDATE SET v = 'tc'"],
      [87, "INSERT INTO p4 VALUES (5, 40, 200, 3000, 'x') ON CONFLICT(c) DO UPDATE SET v = 'tc' ON CONFLICT(b) DO UPDATE SET v = 'tb'"],
    ] as const) {
      await run(seed, p4, [stmt, p4q]);
    }

    // WITHOUT ROWID (主キーを先に宣言) と、複合主キーの hidden rowid 表。
    const w = ["CREATE TABLE w (k TEXT PRIMARY KEY, a INTEGER UNIQUE, v) WITHOUT ROWID", "INSERT INTO w VALUES ('k1', 10, 'r1'), ('k2', 20, 'r2')"];
    const wq = "SELECT k, a, v FROM w ORDER BY k";
    await run(71, w, ["INSERT INTO w VALUES ('k1', 20, 'x')", wq]);
    await run(72, w, ["INSERT INTO w VALUES ('k1', 20, 'x') ON CONFLICT DO UPDATE SET v = 'catch'", wq]);
    await run(73, w, ["INSERT INTO w VALUES ('k1', 20, 'x') ON CONFLICT(k) DO UPDATE SET v = 'tk'", wq]);
    const h = [
      "CREATE TABLE h (a INTEGER, b INTEGER, v, PRIMARY KEY (a, b))",
      "CREATE UNIQUE INDEX hv ON h (v)",
      "INSERT INTO h VALUES (1, 1, 'r1'), (2, 2, 'r2')",
    ];
    const hq = "SELECT a, b, v FROM h ORDER BY a";
    await run(74, h, ["INSERT INTO h VALUES (1, 1, 'r2')", hq]);
    await run(75, h, ["INSERT INTO h VALUES (1, 1, 'r2') ON CONFLICT DO UPDATE SET v = 'catch'", hq]);
    await run(76, h, ["INSERT INTO h VALUES (1, 1, 'r2') ON CONFLICT(a, b) DO UPDATE SET v = v || 'T'", hq]);
    await run(77, h, ["INSERT INTO h VALUES (3, 3, 'r9'), (3, 3, 'r8')", "INSERT OR REPLACE INTO h VALUES (1, 1, 'r2')", hq]);
  });

  it("hidden rowid / IPK 表へ rowid・_rowid_・oid で明示値を挿入でき、同じ取引内の自動採番は max(rowid)+1 を超える", async () => {
    const env = createThreeWayEnv(81, 10, 3);
    try {
      const steps = [
        "CREATE TABLE h (v TEXT)",
        "INSERT INTO h (rowid, v) VALUES (500, 'explicit')",
        "INSERT INTO h (v) VALUES ('auto')",
        "INSERT INTO h (OID, v) VALUES (7, 'oid')",
        "INSERT INTO h (_rowid_, v) VALUES ('12', 'text int')",
        "INSERT INTO h (rowid, v) VALUES (3.0, 'real int')",
        "INSERT INTO h (rowid, v) VALUES (NULL, 'null means auto')",
        "INSERT INTO h (rowid, v) VALUES (1.5, 'x')",
        "INSERT INTO h (rowid, v) VALUES ('abc', 'x')",
        "INSERT INTO h (rowid, v) VALUES (12, 'dup')",
        "INSERT INTO h (rowid, v) VALUES (12, 'dup') ON CONFLICT(rowid) DO UPDATE SET v = 'upd'",
        "INSERT OR IGNORE INTO h (rowid, v) VALUES (7, 'ignored')",
        "INSERT OR REPLACE INTO h (rowid, v) VALUES (7, 'replaced')",
        "SELECT rowid, v FROM h ORDER BY rowid",
        "CREATE TABLE p (id INTEGER PRIMARY KEY, v TEXT)",
        "INSERT INTO p (rowid, v) VALUES (9, 'via rowid')",
        "BEGIN",
        "INSERT INTO p VALUES (100, 'x')",
        "INSERT INTO p (v) VALUES ('auto'), ('auto2')",
        "INSERT INTO h (rowid, v) VALUES (900, 'in txn')",
        "INSERT INTO h (v) VALUES ('after 900')",
        "COMMIT",
        "SELECT id, v FROM p ORDER BY id",
        "SELECT rowid, v FROM h ORDER BY rowid",
        "CREATE TABLE w (k TEXT PRIMARY KEY, v) WITHOUT ROWID",
        "INSERT INTO w (rowid, v) VALUES (1, 'x')",
      ];
      for (const sql of steps) await sameOutcome(env, sql);
    } finally {
      env.close();
    }
  });

  it("reverse の Coprocessor 走査は複数 Region を endKey 降順に巡回し、1 Region と同じ降順を返す (d/・g/・u/)", async () => {
    const setup = [
      "CREATE TABLE rv (id INTEGER PRIMARY KEY, g INTEGER, u TEXT UNIQUE, pad TEXT)",
      "CREATE INDEX rv_g ON rv (g DESC, pad)",
    ];
    const load = async (engine: SqlEngine) => {
      for (const sql of setup) await engine.run(sql);
      for (let i = 1; i <= 60; i++) {
        await engine.run(`INSERT INTO rv VALUES (${i}, ${(i * 37) % 23}, 'u${String((i * 11) % 61).padStart(2, "0")}', 'p${i}')`);
      }
    };
    const single = new InMemTxnClient({ regionSpans: SINGLE_REGION_SPANS, maxBatchRows: 3 });
    await load(new SqlEngine(single));

    // 実際のキーから分割点を選び、d/・g/・u/ のそれぞれの内側に Region 境界を置く。
    const keysIn = (prefix: number): Uint8Array[] => {
      const cur = single.getStore().openCursor(
        { startKey: new Uint8Array([prefix]), endKey: new Uint8Array([prefix + 1]) },
        single.currentReadTs(),
      );
      const out: Uint8Array[] = [];
      for (let e = cur.next(); e; e = cur.next()) out.push(e.key);
      cur.close();
      return out;
    };
    const splits = [KEY_PREFIX_DATA, KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX]
      .flatMap((prefix) => keysIn(prefix).filter((_, i) => i > 0 && i % 7 === 0))
      .sort(compareBytes);
    const spans: KeySpan[] = [];
    let prev: Uint8Array = new Uint8Array([0x00]);
    for (const cut of splits) {
      spans.push({ startKey: prev, endKey: cut });
      prev = cut;
    }
    spans.push({ startKey: prev, endKey: new Uint8Array([0xff]) });
    expect(spans.length).toBeGreaterThan(12);
    const multi = new InMemTxnClient({ regionSpans: spans, maxBatchRows: 3 });
    await load(new SqlEngine(multi));

    const findCopro = (plan: PhysicalPlan): Extract<PhysicalPlan, { kind: "coprocessor_scan" }> => {
      if (plan.kind === "coprocessor_scan") return plan;
      for (const v of Object.values(plan)) {
        if (v && typeof v === "object" && "kind" in v && typeof (v as { kind: unknown }).kind === "string") {
          try {
            return findCopro(v as PhysicalPlan);
          } catch {
            // 他の枝を探す
          }
        }
      }
      throw new Error("no coprocessor_scan in plan");
    };
    const scanned: string[] = [];
    const scanRows = async (client: InMemTxnClient, sql: string, reverse: boolean): Promise<SqlValue[][]> => {
      const catalog = await client.getCatalog();
      const stmt = bindSingleStatement(sql, catalog);
      if (stmt.kind !== "query") throw new Error("query expected");
      const copro = findCopro(optimizeAndPlan(stmt.plan, { params: [] }));
      const plan = { ...(copro.coprocessorPlan as V2CoprocessorPlan), reverse };
      scanned.push(`${plan.scanKind}:${plan.index?.kind ?? "table"}`);
      const txn = await client.begin({ readOnly: true });
      const rows: SqlValue[][] = [];
      for await (const b of txn.execCoprocessor(copro.spans, () => plan)) {
        for (let r = 0; r < b.rowCount; r++) {
          rows.push(Array.from({ length: b.columns.length }, (_, c) => getValue(b, c, r)));
        }
      }
      await txn.commit();
      return rows;
    };
    for (const sql of [
      "SELECT id, g, u FROM rv", // d/ の表走査
      "SELECT g, pad FROM rv WHERE g >= 0", // g/ の被覆索引走査
      "SELECT u FROM rv WHERE u >= 'u'", // u/ の被覆索引走査
    ]) {
      const forward = await scanRows(single, sql, false);
      expect(forward.length, sql).toBe(60);
      const expected = [...forward].reverse();
      expect(await scanRows(single, sql, true), sql).toEqual(expected);
      expect(await scanRows(multi, sql, true), sql).toEqual(expected);
      expect(await scanRows(multi, sql, false), sql).toEqual(forward);
    }
    expect(multi.metrics.coprocessorRegionsTouched).toBeGreaterThan(12);
    // 3 つの問合せが実際に d/ の表走査・g/ の大域索引・u/ の一意索引を Coprocessor で走査したこと。
    expect([...new Set(scanned)]).toEqual(["table:table", "index_covering:global", "index_covering:unique"]);
  });

  it("Binder は制約索引に origin を付け、DEFAULT を親和性適用済みで DDL に載せる (分散カタログ経路も同じ値を見る)", async () => {
    const empty = await new InMemTxnClient().getCatalog();
    const ct = bindSingleStatement(
      "CREATE TABLE o (a INTEGER UNIQUE, b TEXT, c INTEGER DEFAULT '42', r REAL DEFAULT '3.5', t TEXT DEFAULT 123, PRIMARY KEY (b, a), UNIQUE (b))",
      empty,
    );
    if (ct.kind !== "ddl" || ct.mutation.kind !== "create_table") throw new Error("create_table expected");
    expect(ct.mutation.uniqueIndexes.map((u) => [u.name, u.origin, u.columns.map((c) => c.columnName)])).toEqual([
      ["sqlite_autoindex_o_1", "unique_constraint", ["a"]],
      ["sqlite_autoindex_o_2", "pk", ["b", "a"]],
      ["sqlite_autoindex_o_3", "unique_constraint", ["b"]],
    ]);
    expect(ct.mutation.columns.map((c) => c.defaultValue)).toEqual([
      null,
      null,
      sqlInt(42n),
      { tag: "real", value: 3.5 },
      sqlText("123"),
    ]);
    const ac = bindSingleStatement("ALTER TABLE o ADD COLUMN n NUMERIC DEFAULT '1e2'", empty);
    if (ac.kind !== "ddl" || ac.mutation.kind !== "add_column") throw new Error("add_column expected");
    expect(ac.mutation.column.defaultValue).toEqual(sqlInt(100n));

    // SimCluster (MetaKernel) は Binder の値をそのまま載せるので、旧行の補完と索引で同じ親和性が見える。
    const r = await onAll(
      [
        "CREATE TABLE d (k INTEGER PRIMARY KEY, x TEXT)",
        "INSERT INTO d VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')",
        "ALTER TABLE d ADD COLUMN c INTEGER DEFAULT '42'",
        "ALTER TABLE d ADD COLUMN t TEXT DEFAULT 123",
        "INSERT INTO d (k, x) VALUES (6, 'f')",
        "CREATE INDEX d_c ON d (c)",
      ],
      "SELECT k, c, typeof(c), t, typeof(t), (SELECT count(*) FROM d WHERE c = 42), (SELECT count(*) FROM d WHERE +c = 42) FROM d ORDER BY k",
    );
    expect(r.oneRegion).toEqual(r.sqlite);
    expect(r.fourRegions).toEqual(r.sqlite);
  });
});
