// 未解決の問題 31 (2026-11-18 に UNIQUE の段 1 で直した) を、列の解決の検査 (test/unique-columns.ts、docs/design-unique-keys.md の
// 段 0 の (b)) で見つける形。
//
// 表の制約 (PRIMARY KEY、UNIQUE) と CREATE INDEX に、列を定義と違う大文字と小文字で書くと、DDL の解釈が、書いてある綴りのまま
// 列を記録するか、`no such column` で断っていた。SQLite は列の名前の大文字と小文字を区別しないので、PRAGMA の答えと食い違った。
// 小さな再現は test/constraint-column-case.test.ts にある。不変条件は 7 と 6、持ち主は ddl.ts の createTable と createIndex。
// 表定義を記録する読み (PRAGMA の読み。src/sql/resolve.ts) で直った。test/unique-columns.test.ts は、caseVariants を既定に入れた。
// 構文木の読み (scratch を渡さない parseDdl。試験だけが使う) は、この形で食い違う。Worker の確かめ (Db.assertReplays) も、2026-11-18 から
// PRAGMA の読みを使う (test/create-index-table-case.test.ts)。
import { describe, expect, it } from "vitest";
import { checkColumns } from "./unique-columns";

describe("constraint columns spelled in another case than their definition", () => {
  it("are read as the defined columns, as SQLite's PRAGMA reports them", () => {
    const problems = Array.from({ length: 100 }, (_v, i) => i + 1).flatMap((seed) => checkColumns(seed, { caseVariants: true }, "pragma").problems.map((p) => `seed ${seed}: ${p}`));
    expect(problems.slice(0, 5)).toEqual([]);
  });
});
