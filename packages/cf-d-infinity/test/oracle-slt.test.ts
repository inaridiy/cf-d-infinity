// 厳密 SQLite 差分オラクル (`node:sqlite`) と sqllogictest 実行器の検証。

import { describe, expect, it } from "vitest";
import { INT64_MAX, INT64_MIN, sqlBlob, sqlInt, sqlNull, sqlReal, sqlText } from "../src/value";
import {
  SqliteOracle,
  compareStrictResults,
  strictValueEqual,
} from "./oracle/sqlite-oracle";
import { resolveSltPath, runSlt } from "./slt/runner";

describe("SqliteOracle (strict node:sqlite differential oracle)", () => {
  it("preserves exact typeof, int64 vs real, full float64 precision, -0.0, Inf, BLOB, and embedded NUL", () => {
    const oracle = new SqliteOracle();
    try {
      const res = oracle.query(
        `SELECT
           5 AS i_val,
           5.0 AS r_val,
           -0.0 AS neg_zero,
           1e999 AS pos_inf,
           -1e999 AS neg_inf,
           1e999 - 1e999 AS nan_becomes_null,
           9223372036854775807 AS i64_max,
           -9223372036854775808 AS i64_min,
           3.141592653589793 AS pi_exact,
           'a' || char(0) || 'b' || char(0) || 'c' AS nul_text,
           X'00ff8001' AS blob_val,
           NULL AS null_val`,
      );
      expect(res.rows.length).toBe(1);
      const row = res.rows[0]!;

      // 5n と 5.0 は厳密に別型として返る
      expect(row[0]).toEqual(sqlInt(5n));
      expect(row[1]).toEqual(sqlReal(5.0));
      expect(strictValueEqual(row[0]!, row[1]!)).toBe(false);

      // -0.0, ±Infinity, NaN->NULL
      expect(strictValueEqual(row[2]!, sqlReal(-0.0), { distinguishNegZero: true })).toBe(true);
      expect(row[3]).toEqual(sqlReal(Infinity));
      expect(row[4]).toEqual(sqlReal(-Infinity));
      expect(row[5]).toBeNull();

      // 64-bit 整数と全ビット精度 float64
      expect(row[6]).toEqual(sqlInt(INT64_MAX));
      expect(row[7]).toEqual(sqlInt(INT64_MIN));
      expect(row[8]).toEqual(sqlReal(Math.PI));

      // 埋め込み NUL が途中で切られず完全復元される
      expect(row[9]).toEqual(sqlText("a\0b\0c"));
      expect((row[9] as { value: string }).value.length).toBe(5);

      // BLOB と NULL
      expect(strictValueEqual(row[10]!, sqlBlob(new Uint8Array([0x00, 0xff, 0x80, 0x01])))).toBe(true);
      expect(row[11]).toBeNull();
    } finally {
      oracle.close();
    }
  });

  it("handles duplicate column names, nested CTEs, VALUES, and DML RETURNING", () => {
    const oracle = new SqliteOracle();
    try {
      const dup = oracle.query("SELECT 1, 1.0, 1");
      expect(dup.rows).toEqual([[sqlInt(1n), sqlReal(1.0), sqlInt(1n)]]);

      const nested = oracle.query(
        "WITH a(x) AS (VALUES (10), (20)) SELECT x, x + 0.5 FROM a ORDER BY x DESC",
      );
      expect(nested.rows).toEqual([
        [sqlInt(20n), sqlReal(20.5)],
        [sqlInt(10n), sqlReal(10.5)],
      ]);

      oracle.exec("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)");
      const ret = oracle.run("INSERT INTO items VALUES (?, ?) RETURNING id, label", [
        sqlInt(1n),
        sqlText("ok"),
      ]);
      expect(ret.rows).toEqual([[sqlInt(1n), sqlText("ok")]]);
    } finally {
      oracle.close();
    }
  });

  it("catches type and float-precision discrepancies that lossy SLT toFixed(3) would miss", () => {
    const a = { columns: ["x"], rows: [[sqlInt(5n)]] };
    const b = { columns: ["x"], rows: [[sqlReal(5.0)]] };
    expect(compareStrictResults(a, b).ok).toBe(false);

    // 小数第 4 位の差 (1.2341 vs 1.2342) も確実に検出する
    const f1 = { columns: ["x"], rows: [[sqlReal(1.2341)]] };
    const f2 = { columns: ["x"], rows: [[sqlReal(1.2342)]] };
    expect(compareStrictResults(f1, f2).ok).toBe(false);

    // rowsort は順不同の一致を許容し、厳密型一致を保つ
    const r1 = { columns: ["a", "b"], rows: [[sqlInt(2n), sqlNull()], [sqlInt(1n), sqlReal(1.5)]] };
    const r2 = { columns: ["a", "b"], rows: [[sqlInt(1n), sqlReal(1.5)], [sqlInt(2n), sqlNull()]] };
    expect(compareStrictResults(r1, r2, { sortMode: "nosort" }).ok).toBe(false);
    expect(compareStrictResults(r1, r2, { sortMode: "rowsort" }).ok).toBe(true);
  });
});

describe("sqllogictest runner (standard + strict differential mode)", () => {
  it("runs all 1,000 queries of select1.test against SqliteOracle in strict differential mode", async () => {
    const path = resolveSltPath("select1.test");
    const engine = new SqliteOracle();
    try {
      const report = await runSlt(path, engine, { strict: true });
      expect(report.statements).toBeGreaterThan(0);
      expect(report.statementFailures).toBe(0);
      expect(report.queries).toBe(1000);
      expect(report.passed).toBe(1000);
      expect(report.failed).toBe(0);
      expect(report.strictMismatches).toBe(0);
      expect(report.samples).toEqual([]);
    } finally {
      engine.close();
    }
  });

  it("runs evidence/in1.test and evidence/slt_lang_update.test (onlyif/halt/statement error/labels) cleanly", async () => {
    for (const fixture of ["evidence/in1.test", "evidence/slt_lang_update.test"]) {
      const path = resolveSltPath(fixture);
      const engine = new SqliteOracle();
      try {
        const report = await runSlt(path, engine, { strict: true });
        expect(report.samples, fixture).toEqual([]);
        expect(report.statementFailures, fixture).toBe(0);
        expect(report.queries, fixture).toBeGreaterThan(0);
        expect(report.failed, fixture).toBe(0);
        expect(report.strictMismatches, fixture).toBe(0);
      } finally {
        engine.close();
      }
    }
  });
});
