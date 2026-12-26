// 3,000 件超のランダム式・CAST・親和性・3 値論理・算術オーバーフロー・スカラー/集約関数の
// 厳密差分テスト (`SqlEngine` vs `SqliteOracle`)。

import { describe, expect, it } from "vitest";
import { SqlEngine } from "../src/exec/engine";
import { SqliteOracle, compareStrictResults } from "./oracle/sqlite-oracle";
import { InMemTxnClient } from "./sim/inmem-txn";
import { SeededRng } from "./sim/virtual-runtime";

async function assertSameAsOracle(
  engine: SqlEngine,
  oracle: SqliteOracle,
  sql: string,
  sortMode: "nosort" | "rowsort" = "nosort",
): Promise<void> {
  let oracleRes: ReturnType<SqliteOracle["run"]> | undefined;
  let oracleErr: Error | undefined;
  try {
    oracleRes = oracle.run(sql);
  } catch (e) {
    oracleErr = e as Error;
  }

  let actualRes: Awaited<ReturnType<SqlEngine["run"]>> | undefined;
  let actualErr: Error | undefined;
  try {
    actualRes = await engine.run(sql);
  } catch (e) {
    actualErr = e as Error;
  }

  if (oracleErr) {
    expect(actualErr, `expected error for SQL: ${sql} (oracle=${oracleErr.message})`).toBeDefined();
    return;
  }
  if (actualErr) {
    throw new Error(`unexpected engine error for SQL:\n${sql}\nError: ${actualErr.message}`);
  }
  const cmp = compareStrictResults(oracleRes!, actualRes!, { sortMode });
  if (!cmp.ok) {
    throw new Error(`strict mismatch for SQL:\n${sql}\nDiff: ${cmp.diff}`);
  }
}

describe("expr differential tests (3,000+ randomized checks vs strict SqliteOracle)", () => {
  it("matches SQLite across 3,000+ randomized arithmetic, bitwise, 3VL, CAST, affinity, and scalar function expressions", async () => {
    const client = new InMemTxnClient();
    const engine = new SqlEngine(client);
    const oracle = new SqliteOracle();
    const rng = new SeededRng(20261215);

    try {
      const setup = [
        "CREATE TABLE vals (id INTEGER PRIMARY KEY, ci INTEGER, cr REAL, ct TEXT, cb BLOB, cn NUMERIC, cnocase TEXT COLLATE NOCASE, crtrim TEXT COLLATE RTRIM)",
        "INSERT INTO vals VALUES (1, 0, 0.0, '0', X'30', 0, 'AbC', 'abc   ')",
        "INSERT INTO vals VALUES (2, 1, -0.0, '1', X'31', 1.5, 'abc', 'abc')",
        "INSERT INTO vals VALUES (3, -5, 2.5, '123abc', X'3132', -10, 'DEF', 'def ')",
        "INSERT INTO vals VALUES (4, 9223372036854775807, 1e20, '12.5abc', X'00ff', '5.0', 'xyz', '   ')",
        "INSERT INTO vals VALUES (5, -9223372036854775808, -1e20, 'abc', X'', NULL, NULL, NULL)",
        "INSERT INTO vals VALUES (6, NULL, NULL, '', NULL, '1e5', 'Ä', 'a\tb')",
      ];
      for (const s of setup) {
        oracle.exec(s);
        await engine.run(s);
      }

      const atoms = [
        "NULL",
        "0",
        "1",
        "-1",
        "2",
        "-3",
        "5",
        "10",
        "0.0",
        "-0.0",
        "1.5",
        "-2.5",
        "5.0",
        "9223372036854775807",
        "-9223372036854775808",
        "9007199254740993",
        "1e999",
        "-1e999",
        "'0'",
        "'1'",
        "'5'",
        "'5.0'",
        "'-12.5'",
        "'123abc'",
        "'12.5abc'",
        "'12.0abc'",
        "'1e5'",
        "'abc'",
        "'ABC'",
        "'abc   '",
        "''",
        "X'3132'",
        "X'00ff'",
        "X''",
        "ci",
        "cr",
        "ct",
        "cb",
        "cn",
        "+ci",
        "+ct",
        "+cn",
        "cnocase",
        "crtrim",
      ];

      const pick = <T,>(arr: readonly T[]): T => arr[rng.int(0, arr.length - 1)]!;

      const arithOps = ["+", "-", "*", "/", "%"];
      const bitOps = ["&", "|", "<<", ">>"];
      const cmpOps = ["=", "!=", "<", "<=", ">", ">=", "IS", "IS NOT"];
      const logicOps = ["AND", "OR"];
      const castTypes = ["INTEGER", "INT", "REAL", "TEXT", "BLOB", "NUMERIC"];

      const exprs: string[] = [];

      // 1. 算術 + int64 オーバーフロー昇格 (600 式)
      for (let i = 0; i < 600; i++) {
        const a = pick(atoms);
        const b = pick(atoms);
        const op = pick(arithOps);
        exprs.push(`(${a}) ${op} (${b})`);
      }

      // 2. ビット演算 & 単項演算 (400 式)
      for (let i = 0; i < 400; i++) {
        const kind = i % 4;
        if (kind === 0) {
          exprs.push(`(${pick(atoms)}) ${pick(bitOps)} (${pick(["-65", "-1", "0", "1", "3", "63", "64", "NULL", "'2'"])})`);
        } else if (kind === 1) {
          exprs.push(`-(${pick(atoms)})`);
        } else if (kind === 2) {
          exprs.push(`~(${pick(atoms)})`);
        } else {
          exprs.push(`NOT (${pick(atoms)})`);
        }
      }

      // 3. 比較・親和性・照合順序・単項+剥ぎ取り (600 式)
      for (let i = 0; i < 600; i++) {
        const a = pick(atoms);
        const b = pick(atoms);
        const op = pick(cmpOps);
        if (i % 5 === 0) {
          const coll = pick(["BINARY", "NOCASE", "RTRIM"]);
          exprs.push(`(${a}) ${op} (${b}) COLLATE ${coll}`);
        } else {
          exprs.push(`(${a}) ${op} (${b})`);
        }
      }

      // 4. 3 値論理・BETWEEN・IN・CASE (500 式)
      for (let i = 0; i < 500; i++) {
        const kind = i % 5;
        if (kind === 0) {
          exprs.push(`((${pick(atoms)}) ${pick(cmpOps)} (${pick(atoms)})) ${pick(logicOps)} ((${pick(atoms)}) ${pick(cmpOps)} (${pick(atoms)}))`);
        } else if (kind === 1) {
          const not = i % 2 === 0 ? "" : "NOT ";
          exprs.push(`(${pick(atoms)}) ${not}BETWEEN (${pick(atoms)}) AND (${pick(atoms)})`);
        } else if (kind === 2) {
          const not = i % 2 === 0 ? "" : "NOT ";
          exprs.push(`(${pick(atoms)}) ${not}IN (${pick(atoms)}, ${pick(atoms)}, ${pick(atoms)})`);
        } else if (kind === 3) {
          exprs.push(`CASE (${pick(atoms)}) WHEN (${pick(atoms)}) THEN (${pick(atoms)}) WHEN (${pick(atoms)}) THEN (${pick(atoms)}) ELSE (${pick(atoms)}) END`);
        } else {
          exprs.push(`CASE WHEN (${pick(atoms)}) THEN (${pick(atoms)}) WHEN (${pick(atoms)}) THEN (${pick(atoms)}) ELSE (${pick(atoms)}) END`);
        }
      }

      // 5. CAST vs applyAffinity & 文字列連結 (400 式)
      for (let i = 0; i < 400; i++) {
        if (i % 4 === 0) {
          exprs.push(`(${pick(atoms)}) || (${pick(atoms)})`);
        } else {
          exprs.push(`CAST((${pick(atoms)}) AS ${pick(castTypes)})`);
        }
      }

      // 6. スカラー組み込み関数 (600 式)
      for (let i = 0; i < 600; i++) {
        const a = pick(atoms);
        const b = pick(atoms);
        const c = pick(atoms);
        const idx = i % 24;
        switch (idx) {
          case 0: exprs.push(`coalesce(${a}, ${b}, ${c})`); break;
          case 1: exprs.push(`ifnull(${a}, ${b})`); break;
          case 2: exprs.push(`nullif(${a}, ${b})`); break;
          case 3: exprs.push(`iif(${a}, ${b}, ${c})`); break;
          case 4: exprs.push(`typeof(${a})`); break;
          case 5: exprs.push(`length(${a})`); break;
          case 6: exprs.push(`octet_length(${a})`); break;
          case 7: exprs.push(`lower(${a})`); break;
          case 8: exprs.push(`upper(${a})`); break;
          case 9: exprs.push(`substr(${a}, ${pick(["-10", "-2", "0", "1", "2", "5", "NULL"])}, ${pick(["-3", "-1", "0", "1", "3", "10", "NULL"])})`); break;
          case 10: exprs.push(`trim(${a}, ${pick(["' '", "'a'", "'ab'", "''", "NULL"])})`); break;
          case 11: exprs.push(`ltrim(${a})`); break;
          case 12: exprs.push(`rtrim(${a})`); break;
          case 13: exprs.push(`replace(${a}, ${pick(["'a'", "'0'", "''", "NULL"])}, ${pick(["'Z'", "''", "NULL"])})`); break;
          case 14: exprs.push(`instr(${a}, ${pick(["'a'", "'1'", "''", "'bc'", "X'31'", "NULL"])})`); break;
          case 15: exprs.push(`hex(${a})`); break;
          case 16: exprs.push(`quote(${a})`); break;
          case 17: exprs.push(`unicode(${a})`); break;
          case 18: exprs.push(`sign(${a})`); break;
          case 19: exprs.push(`min(${a}, ${b}, ${c})`); break;
          case 20: exprs.push(`max(${a}, ${b}, ${c})`); break;
          case 21: exprs.push(`concat(${a}, ${b}, ${c})`); break;
          case 22: exprs.push(`concat_ws(',', ${a}, ${b}, ${c})`); break;
          case 23: exprs.push(`round(${pick(["0.0", "2.5", "-2.5", "12.345", "'5.678'", "5", "NULL", "'abc'"])}, ${pick(["0", "1", "2", "-1", "NULL"])})`); break;
        }
      }

      expect(exprs.length).toBeGreaterThanOrEqual(3100);

      // 20 式ずつ 1 SELECT にまとめて全 6 行 (= 18,600 セル超!) を厳密突合する
      const chunkSize = 20;
      for (let i = 0; i < exprs.length; i += chunkSize) {
        const chunk = exprs.slice(i, i + chunkSize);
        const sql = `SELECT ${chunk.join(", ")} FROM vals ORDER BY id`;
        await assertSameAsOracle(engine, oracle, sql);
      }
    } finally {
      oracle.close();
    }
  });

  it("matches SQLite on LIKE, GLOB, printf, char/zeroblob/unhex, abs overflow, and JSON operators", async () => {
    const client = new InMemTxnClient();
    const engine = new SqlEngine(client);
    const oracle = new SqliteOracle();
    try {
      const queries = [
        "SELECT 'hello' LIKE 'HE%', 'hello' LIKE 'h_ll_', 'Ä' LIKE 'ä', '100%' LIKE '100\\%' ESCAPE '\\', NULL LIKE '%', 'a' LIKE NULL, 'a' NOT LIKE 'b'",
        "SELECT 'abc' GLOB 'a*c', 'abc' GLOB 'a?c', 'Abc' GLOB 'a*', 'abc' GLOB '[a-z][a-z][a-z]', '9bc' GLOB '[^0-9]*', 'abc' NOT GLOB 'x*'",
        "SELECT printf('%d %05d %+d %x %X %s %Q %q %%', 42, 7, 3, 255, 255, 'hi', 'a''b', NULL)",
        "SELECT format('%s=%d', 'k', 99), char(65, 66, 0, 67), hex(zeroblob(4)), hex(unhex('0aFF')), unhex('0a-FF', '-'), unhex('zz')",
        "SELECT abs(0), abs(-5), abs(-5.5), abs('-5abc'), abs('-5.5abc'), abs('abc'), abs(NULL)",
        "SELECT abs(-9223372036854775808)", // どちらも integer overflow エラーになること
        "SELECT json_extract('{\"a\":[10,20.5,\"hi\",true,null]}', '$.a[0]', '$.a[1]', '$.a[2]', '$.a[3]', '$.a[4]')",
        "SELECT '{\"a\":{\"b\":\"hello\"},\"arr\":[1,2]}' -> '$.a.b', '{\"a\":{\"b\":\"hello\"},\"arr\":[1,2]}' ->> '$.a.b'",
        "SELECT '{\"k\":123}' -> 'k', '{\"k\":123}' ->> 'k', json_type('[1,2]'), json_valid('{\"x\":1}'), json_valid('{bad'), json_array_length('[1,2,3]')",
        "SELECT 1 IN (), NULL IN (), 1 NOT IN (), NULL NOT IN (), 1 IN (NULL, 1), 1 IN (NULL, 2), 1 NOT IN (NULL, 2), 1 NOT IN (NULL, 1)",
        "SELECT NULL IN (1, abs(-9223372036854775808))", // 左辺が NULL でも、要素は評価される
        "SELECT x IN (1, (SELECT abs(-9223372036854775808))) FROM (SELECT NULL AS x)",
      ];
      for (const q of queries) {
        await assertSameAsOracle(engine, oracle, q);
      }
    } finally {
      oracle.close();
    }
  });

  it("matches SQLite on all aggregate functions (DISTINCT, FILTER, empty input, SUM overflow, and 2-phase multi-region merge)", async () => {
    const client = new InMemTxnClient();
    const engine = new SqlEngine(client);
    const oracle = new SqliteOracle();
    try {
      const ddls = [
        "CREATE TABLE nums (id INTEGER PRIMARY KEY, grp TEXT, x INTEGER, r REAL, s TEXT)",
        "CREATE TABLE empty_t (id INTEGER PRIMARY KEY, x INTEGER)",
        "CREATE TABLE ovf (id INTEGER PRIMARY KEY, x INTEGER)",
      ];
      for (const d of ddls) {
        oracle.exec(d);
        await engine.run(d);
      }

      // 40 行を挿入し 4 つの仮想 Region すべてに分散させる
      for (let i = 1; i <= 40; i++) {
        const grp = i % 4 === 0 ? "NULL" : `'g${i % 3}'`;
        const x = i % 5 === 0 ? "NULL" : String((i % 7) - 3);
        const r = i % 6 === 0 ? "NULL" : String(i * 0.25);
        const s = i % 7 === 0 ? "NULL" : `'v${i % 5}'`;
        const ins = `INSERT INTO nums VALUES (${i}, ${grp}, ${x}, ${r}, ${s})`;
        oracle.exec(ins);
        await engine.run(ins);
      }
      oracle.exec("INSERT INTO ovf VALUES (1, 9223372036854775807), (2, 1)");
      await engine.run("INSERT INTO ovf VALUES (1, 9223372036854775807), (2, 1)");

      const aggQueries = [
        "SELECT count(*), count(x), count(DISTINCT x), sum(x), sum(DISTINCT x), total(x), avg(x), avg(DISTINCT x), min(x), max(x) FROM nums",
        "SELECT grp, count(*), count(x), sum(x), total(x), avg(r), min(s), max(s) FROM nums GROUP BY grp ORDER BY grp",
        "SELECT grp, count(*) FILTER (WHERE x > 0), sum(x) FILTER (WHERE x > 0), avg(r) FILTER (WHERE r >= 2.0) FROM nums GROUP BY grp ORDER BY grp",
        "SELECT count(*), count(x), sum(x), total(x), avg(x), min(x), max(x), group_concat(x) FROM empty_t",
        "SELECT x, count(*) FROM empty_t GROUP BY x",
        // group_concat(s, '|') は順序非依存となるソート済みサブクエリ経由で厳密比較
        "SELECT grp, group_concat(s, '|') FROM (SELECT grp, s FROM nums WHERE id <= 15 ORDER BY id) sub GROUP BY grp ORDER BY grp",
        "SELECT sum(x) FROM ovf", // integer overflow (2-phase Partial/Final でも検出すること!)
        "SELECT total(x) FROM ovf", // total は float64 のため成功すること
      ];

      client.resetMetrics();
      for (const q of aggQueries) {
        await assertSameAsOracle(engine, oracle, q, "nosort");
      }

      // group_concat(DISTINCT s) は SQL 仕様上連結順が未規定のため、要素集合の一致を検証
      const gcOracle = oracle.run("SELECT grp, group_concat(DISTINCT s) FROM nums GROUP BY grp ORDER BY grp");
      const gcActual = await engine.run("SELECT grp, group_concat(DISTINCT s) FROM nums GROUP BY grp ORDER BY grp");
      expect(gcActual.rows.length).toBe(gcOracle.rows.length);
      for (let i = 0; i < gcOracle.rows.length; i++) {
        expect(gcActual.rows[i]![0]).toEqual(gcOracle.rows[i]![0]);
        const expParts = (gcOracle.rows[i]![1] as { value: string }).value.split(",").sort();
        const actParts = (gcActual.rows[i]![1] as { value: string }).value.split(",").sort();
        expect(actParts).toEqual(expParts);
      }
      // Coprocessor が複数仮想 Region にまたがって実行されたことを確認
      expect(client.metrics.coprocessorCalls).toBeGreaterThan(0);
      expect(client.metrics.coprocessorRegionsTouched).toBeGreaterThanOrEqual(4);
    } finally {
      oracle.close();
    }
  });
});
