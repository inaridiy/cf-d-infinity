// D∞ v2 Pure TypeScript SqlEngine に対する実 sqllogictest 厳密差分検証。
//
// `select1.test` (全 1,000 クエリ) + `evidence/in1.test` + `evidence/slt_lang_update.test` を
// `SqliteOracle` (`node:sqlite` 厳密モード) と全セル `(typeof, value)` 完全一致で実行し、
// 失敗 0 件・誤答 0 件・厳密不一致 0 件を検証する。

import { describe, expect, it } from "vitest";
import { SqlEngine } from "../src/exec/engine";
import { InMemTxnClient } from "./sim/inmem-txn";
import { resolveSltPath, runSlt } from "./slt/runner";

describe("D∞ v2 sqllogictest strict differential verification", () => {
  it("passes all 1,000 queries of select1.test with 0 failures and 0 strict oracle mismatches", async () => {
    const client = new InMemTxnClient();
    const engine = new SqlEngine(client);
    const report = await runSlt(resolveSltPath("select1.test"), engine, { strict: true });

    expect(report.samples).toEqual([]);
    expect(report.statementFailures).toBe(0);
    expect(report.queries).toBe(1000);
    expect(report.passed).toBe(1000);
    expect(report.failed).toBe(0);
    expect(report.strictMismatches).toBe(0);
  });

  it("passes evidence/in1.test with 0 failures and 0 strict oracle mismatches", async () => {
    const client = new InMemTxnClient();
    const engine = new SqlEngine(client);
    const report = await runSlt(resolveSltPath("evidence/in1.test"), engine, { strict: true });

    expect(report.samples).toEqual([]);
    expect(report.statementFailures).toBe(0);
    expect(report.queries).toBeGreaterThan(0);
    expect(report.failed).toBe(0);
    expect(report.strictMismatches).toBe(0);
  });

  it.each(["createview", "dropview"])("passes evidence/slt_lang_%s.test except for TEMP views", async (name) => {
    const engine = new SqlEngine(new InMemTxnClient());
    const report = await runSlt(resolveSltPath(`evidence/slt_lang_${name}.test`), engine, { strict: true });
    // TEMP の VIEW は作れないので、それを消す文も失敗する。
    expect([...report.errors.keys()].filter((why) => !/unsupported: .*TEMP|no such view: view/.test(why))).toEqual([]);
    expect(report.strictMismatches).toBe(0);
    expect(report.queries).toBeGreaterThan(0);
  });

  it("passes evidence/slt_lang_update.test with 0 failures and 0 strict oracle mismatches", async () => {
    const client = new InMemTxnClient();
    const engine = new SqlEngine(client);
    const report = await runSlt(resolveSltPath("evidence/slt_lang_update.test"), engine, {
      strict: true,
    });

    expect(report.samples).toEqual([]);
    expect(report.statementFailures).toBe(0);
    expect(report.queries).toBeGreaterThan(0);
    expect(report.failed).toBe(0);
    expect(report.strictMismatches).toBe(0);
  });
});
