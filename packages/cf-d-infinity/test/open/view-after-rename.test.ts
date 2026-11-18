// 未解決: view が読む表の名前を ALTER TABLE ... RENAME TO で変えると、その view を読む文が `no such table: t` で失敗する。
//
// SQLite は、RENAME TO で、表を名指す view の定義の文も書き換える (legacy_alter_table が OFF の既定)。D∞ の Worker の SQLite は、
// 履歴を再生するので、書き換えた view を持つ。プランナは、view が読む表を、カタログに記録した view の文 (CREATE VIEW のときの文面)
// から引く (src/sql/plan.ts の viewTables、findView)。その文は書き換えないので、もうない名前の表を引いて断る。
//
// 見つけたのは、DDL の名前の解決の検査 (test/ddl-names.ts の seed 4、463。2026-11-18)。その検査は、カタログの view の文が SQLite の
// view の文と違う view を読む文を、流さずに数える (knownOpen)。名前の解決 (段 1 の続き) の前からある。不変条件は、計画書の規則 4 の
// 「SQLite と同じ答えを返すか、文の形で断る」で、持ち主は、カタログの view の文 (src/sql/ddl.ts の alterTable の RENAME TO と、
// src/catalog.ts の applyParsed) か、view を読むプランナである。直したら test/ へ移す。
import { describe, expect, it } from "vitest";
import { diff } from "../diff";

describe("a view over a renamed table", () => {
  it("reads the renamed table, as SQLite does", async () => {
    const problems = await diff(`
      CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER);
      INSERT INTO t (id, a) VALUES (1, 1);
      CREATE VIEW v AS SELECT id, a FROM t;
      ALTER TABLE t RENAME TO u;
      SELECT * FROM v;
    `, 2);
    expect(problems).toEqual([]);
  });
});
