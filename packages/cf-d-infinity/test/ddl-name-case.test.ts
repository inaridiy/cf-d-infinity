// 問題 68 (2026-11-18 に直った): DROP TABLE、DROP INDEX、ALTER TABLE、IF NOT EXISTS の付いた CREATE に、表か index の名前を定義と違う
// 大文字と小文字で書いても、SQLite と同じに通る (IF NOT EXISTS は何もしない)。`main.` を付けた名前 (`CREATE TABLE main.x`、
// `CREATE INDEX main.i ON t (a)`) も、付けない名前と同じに通る。
//
// SQLite は名前の大文字と小文字を ASCII だけ畳んで比べる。DDL の解釈 (src/sql/ddl.ts) は、これらの文の名前を、表定義の鍵の綴りのまま
// 引いていた (誤った拒否。表定義と行は壊れない)。`main.` を付けた名前は、名前の節 (member_expr) から名前を取れず、TypeError で落ちていた
// (段 1 の前の `4b8567d` から)。未解決の問題 44 (test/create-index-table-case.test.ts) と同じ種類で、不変条件は計画書の規則 4 の
// 「SQLite と同じ答えを返すか、文の形で断る」である。見つけたのは、UNIQUE の段 1 (2026-11-18) でコードを読んだとき。
//
// 直し方 (docs/design-unique-keys.md の「段 1 の続き」)。文が名指す表、view、index は、表定義の名前から、SQLite の比べ方 (COLLATE NOCASE)
// で引く (src/sql/ddl.ts の Names、src/sql/resolve.ts の findObject)。schema の名前は main だけを受け付け、temp は形で断り (TEMP の表と
// view)、ほかは SQLite と同じく unknown database で断る。乱択の検査は test/ddl-names.test.ts にある。どちらの試験も、断った文がないことも
// 確かめる (test/diff.ts は `unsupported:` の文を飛ばす)。
import { describe, expect, it } from "vitest";
import { Db } from "../src/client/db";
import { readEpochs } from "../src/meta";
import { diff } from "./diff";
import { SimCluster } from "./sim";

describe("DDL that names a table or an index in another case than its definition", () => {
  it("drops, alters and skips as SQLite does", async () => {
    const unsupported: string[] = [];
    const problems = await diff(`
      CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER);
      INSERT INTO t VALUES (1, 1), (2, 2);
      CREATE TABLE IF NOT EXISTS T (id INTEGER PRIMARY KEY);
      CREATE INDEX ix ON t (n);
      CREATE INDEX IF NOT EXISTS IX ON t (n);
      DROP INDEX IX;
      ALTER TABLE T ADD COLUMN m INTEGER DEFAULT 7;
      SELECT id, n, m FROM t ORDER BY id;
      DROP TABLE T;
      SELECT count(*) FROM sqlite_master WHERE name = 't';
    `, 2, [], unsupported);
    expect(problems).toEqual([]);
    expect(unsupported).toEqual([]);
  });

  // 取引が読んだ表の DROP は、読んだ範囲を確かめてから確定する (mode guard。src/client/db.ts の droppedAfterRead)。消す表は、Meta と同じ
  // 解釈 (parseDdl) が引いた表である。別の綴りと `main.` で名指しても guard になり、`temp.` の名前は何も名指さない。
  it("keeps the DROP guard of a transaction that read the table, whatever the spelling", async () => {
    const c = new SimCluster({ shards: 2 });
    await new Db(c).ddl("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)");
    await new Db(c).query("INSERT INTO t VALUES (1, 1), (2, 2)");
    const db = new Db(c);
    const outcome = (sql: string) => db.query(sql).then(() => "ok", (e: Error) => e.message);
    expect(await outcome("BEGIN")).toBe("ok");
    expect(await outcome("SELECT count(*) FROM t")).toBe("ok");
    expect(await outcome("DROP TABLE temp.T")).toMatch(/^no such table: temp\.T/);
    expect(await outcome('DROP TABLE "MAIN".T')).toBe("ok");
    expect(await outcome("COMMIT")).toBe("ok");
    const guards = readEpochs(c.metaBackend).flatMap((x) => (x.rec.kind === "prepare" && x.rec.mode === "guard" ? [x.rec.fence] : []));
    expect(guards).toEqual([["t"]]);
  });

  it("creates a table and an index named with the main schema, as SQLite does", async () => {
    const unsupported: string[] = [];
    const problems = await diff(`
      CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER);
      CREATE TABLE main.x (id INTEGER PRIMARY KEY, a INTEGER);
      CREATE INDEX main.i ON t (a);
      INSERT INTO x VALUES (1, 1);
      SELECT name FROM sqlite_master WHERE name IN ('x', 'i') ORDER BY name;
    `, 2, [], unsupported);
    expect(problems).toEqual([]);
    expect(unsupported).toEqual([]);
  });
});
