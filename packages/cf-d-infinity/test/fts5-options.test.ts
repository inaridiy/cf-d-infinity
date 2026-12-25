// CREATE VIRTUAL TABLE ... USING fts5(...) の引数を SQLite と同じに読むことと、トークナイザの指定が検索に効くことの検査。

import { describe, expect, it } from "vitest";
import { UnsupportedError } from "../src/errors";
import { SqlEngine } from "../src/exec/engine";
import { tableText } from "../src/sql/schema-text";
import { SqliteOracle } from "./oracle/sqlite-oracle";
import { Fts5Diff } from "./sim/fts5-diff";
import { InMemTxnClient } from "./sim/inmem-txn";
import { SeededRng } from "./sim/virtual-runtime";

/** 引数の断片。組み合わせて、省略形・引用・重複・壊れた値を作る。 */
const COLUMN_ARGS = [
  "a", "b", "A", '"a b"', "'x''y'", "[z]", "`q`", "ft", "FT", "rank", "Rank", "rowid", "日本", "a unindexed", "b UNINDEXED", "c  UNINDEXED",
  "a UNINDEXED x", "a TEXT", "a INTEGER PRIMARY KEY", "a-b", "a (b)", '"a" "unindexed"', "a /* c */", "",
];
const OPTION_ARGS = [
  "tokenize=porter", "tokenize='porter'", 'tokenize="porter ascii"', "tokenize=''", "tokenize=", "tokenize = trigram", "tok=ascii", "t='porter'", "TOKENIZE=x",
  'tokenize="unicode61 foo 1"', "tokenize='unicode61 remove_diacritics'", "tokenize='unicode61 remove_diacritics 2'", "tokenize='unicode61 remove_diacritics 3'",
  `tokenize="unicode61 tokenchars '-_'"`, 'tokenize="unicode61 tokenchars -_"', "tokenize='unicode61 tokenchars ''-_'''", `tokenize="unicode61 tokenchars '"`,
  `tokenize="unicode61 categories 'L* Xx'"`, `tokenize="unicode61 categories ''"`, `tokenize="unicode61 categories 'L*' separators 'x' tokenchars '.'"`,
  "tokenize='trigram case_sensitive 1 remove_diacritics 1'", "tokenize='trigram case_sensitive 2'", "tokenize='porter porter ascii'", "tokenize='porter foo'",
  "tokenize='porter trigram case_sensitive 1'", "tokenize='PORTER Unicode61 REMOVE_DIACRITICS 0'", "tokenize=unicode61 remove_diacritics 2",
  "tokenize='unicode61\tremove_diacritics 2'", "tokenize='unicode61  remove_diacritics   2 '", '"tokenize"=porter', "tokenize=\nporter",
  "prefix='2 3'", "prefix='2,3'", "prefix=2", "prefix='0'", "prefix='1000'", "prefix='x'", "prefix='2 3x'", "prefix=2 3", "prefix=''", "p='1, 2'",
  `prefix='${Array.from({ length: 32 }, (_, i) => i + 1).join(" ")}'`,
  "content=''", "content=", "content='t'", "c=x", "content='x' 'y'", "content_rowid=id", "contentless_delete=1", "contentless_delete=2", "contentless=0",
  "contentless_unindexed=1", "contentless_unindexed=x", "columnsize=0", "columnsize=1", "columnsize=2", "detail=full", "detail=f", "detail=column", "detail=none",
  "detail=x", "detail=''", "locale=0", "locale=1", "tokendata=0", "tokendata=1", "tokendata=x", "foo=1", "rowid=1", "a=b",
];

describe("CREATE VIRTUAL TABLE ... USING fts5(...) の引数", () => {
  it("SQLite と同じものを受け取り、同じ文面で断る。受け取れないオプションは UnsupportedError で断る", async () => {
    const rng = new SeededRng(7);
    const argLists = [...COLUMN_ARGS.map((c) => [c]), ...OPTION_ARGS.map((o) => ["a", o]), ...OPTION_ARGS.map((o) => [o])];
    for (let i = 0; i < 600; i++)
      argLists.push(Array.from({ length: 1 + rng.int(0, 4) }, (_, k) => rng.pick(k === 0 || rng.bool(0.4) ? COLUMN_ARGS : OPTION_ARGS)));
    const wrong: string[] = [];
    const refused = new Set<string>();
    for (const args of argLists) {
      const sql = `CREATE VIRTUAL TABLE ft USING fts5(${args.join(", ")})`;
      const oracle = new SqliteOracle();
      let expected = "ok";
      try {
        oracle.exec(sql);
      } catch (e) {
        expected = (e as Error).message;
      }
      oracle.close();
      let actual = "ok";
      try {
        await new SqlEngine(new InMemTxnClient()).run(sql);
      } catch (e) {
        actual = (e as Error).message;
        if (e instanceof UnsupportedError && expected === "ok") {
          refused.add(actual);
          continue;
        }
      }
      if (actual !== expected) wrong.push(`${sql}: SQLite は ${expected}、D∞ は ${actual}`);
    }
    expect(wrong).toEqual([]);
    expect([...refused].sort()).toMatchInlineSnapshot(`
      [
        "unsupported: fts5 option "columnsize"",
        "unsupported: fts5 option "detail"",
        "unsupported: fts5 option "locale"",
        "unsupported: fts5 option "prefix"",
        "unsupported: fts5 option "tokendata"",
      ]
    `);
  });

  it("sqlite_master と PRAGMA は、書いたままの文面と列を見せる。文面の無い定義からも、同じ表を作る文面ができる", async () => {
    for (const args of [
      "a, b UNINDEXED",
      "a, tokenize = 'trigram case_sensitive 1'",
      `"a b", c, tokenize="unicode61 categories 'L* N*' tokenchars '-''.'"`,
      "a, b, content='t', content_rowid='id', tokenize='porter unicode61 remove_diacritics 2'",
      "a, content='', contentless_delete=1",
      "a, content='it''s'",
    ]) {
      const s = new Fts5Diff();
      try {
        await s.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, a, b)");
        await s.exec(`create virtual table  f using fts5(${args})`);
        await s.query("SELECT type, name, tbl_name, sql FROM sqlite_master WHERE name = 'f'");
        await s.query("PRAGMA table_info(f)");
        await s.query("SELECT schema, name, type, ncol FROM pragma_table_list WHERE name = 'f'");
        const table = s.clusters[0]!.meta.getCatalog().tablesByFoldedName.get("f")!;
        const again = new Fts5Diff();
        await again.exec(tableText(table));
        const made = again.clusters[0]!.meta.getCatalog().tablesByFoldedName.get("f")!;
        expect(made.fts).toEqual(table.fts);
        expect(made.columns.map((c) => c.name)).toEqual(table.columns.map((c) => c.name));
        again.close();
      } finally {
        s.close();
      }
    }
  });

  it("rank という名前の表は作れない", async () => {
    await expect(new SqlEngine(new InMemTxnClient()).run("CREATE VIRTUAL TABLE rank USING fts5(a)")).rejects.toThrow("reserved fts5 table name: rank");
  });
});

describe("トークナイザの指定は索引と問い合わせの両方に効く", { timeout: 60_000 }, () => {
  const DOCS = [
    ["Running runners ran", "Connected connections, connecting"],
    ["Café résumé naïve", "e-mail: foo_bar@example.com v2.0"],
    ["Cafe resume naive", "EMAIL Foo-Bar C++ C#"],
    ["日本語の全文検索", "東京都庁と京都"],
    ["Ệ ệ e", "ṩ s Ṥ"],
    ["Привет мир", "ПРИВЕТ"],
    ["🚀 launch", "❤️ relational relations"],
    ["", "x"],
  ];
  const QUERIES = [
    "run", "running", "connect*", '"connected connections"', "cafe", "café", "RESUME", "e", "ệ", "s", '"foo_bar"', '"e-mail"', '"c++"', '"2.0"',
    '"東京都"', '"京都"', '"全文検"', "привет", '"🚀"', "relate", "relation*", "body : connect", "naive NOT resume", '"foo" + "bar"', '"zzz"',
  ];
  for (const tokenize of [
    "unicode61 remove_diacritics 2",
    "unicode61 tokenchars '-_.@+#'",
    "unicode61 categories 'L* N* Co So' separators 'x'",
    "porter",
    "porter unicode61 remove_diacritics 2",
    "porter ascii",
    "ascii",
    "trigram remove_diacritics 1",
  ])
    it(tokenize, async () => {
      const s = new Fts5Diff();
      try {
        await s.exec(`CREATE VIRTUAL TABLE docs USING fts5(title, body, tokenize="${tokenize}")`);
        for (const d of DOCS.slice(0, 5)) await s.exec("INSERT INTO docs VALUES (?, ?)", ...d);
        // 残りは取引の中で書き、確定する前にも引く。
        await s.exec("BEGIN");
        for (const d of DOCS.slice(5)) await s.exec("INSERT INTO docs VALUES (?, ?)", ...d);
        await s.exec("UPDATE docs SET body = 'connecting ' || title WHERE rowid IN (2, 6)");
        await s.exec("DELETE FROM docs WHERE rowid = 1");
        const check = async () => {
          for (const q of QUERIES) await s.query("SELECT rowid, title, bm25(docs), rank FROM docs WHERE docs MATCH ? ORDER BY rowid", q);
        };
        await check();
        await s.exec("COMMIT");
        await check();
      } finally {
        s.close();
      }
    });
});
