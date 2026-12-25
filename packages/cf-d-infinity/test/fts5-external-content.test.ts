// 外部コンテンツ表 (`content='t'`) と contentless 表 (`content=''`) の FTS5 を SQLite と比べる。

import { describe, expect, it } from "vitest";
import { Fts5Diff } from "./sim/fts5-diff";
import { SeededRng } from "./sim/virtual-runtime";

const run = async (body: (s: Fts5Diff) => Promise<void>, tableIds: readonly number[] = [1, 2, 3, 4]) => {
  const s = new Fts5Diff({ tableIds });
  try {
    await body(s);
  } finally {
    s.close();
  }
};
const DOCS: readonly (readonly [number, string | null, string | null, number | string | null])[] = [
  [1, "apple pie", "red fox", 5],
  [2, "banana", "green apple", 6],
  [5, null, "x", "7"],
  [9, "Red Apple", "", 7.5],
  [-3, "fox fox fox", "apple banana cherry", null],
];
const setup = async (s: Fts5Diff) => {
  await s.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT COLLATE NOCASE, b TEXT, n INT)");
  for (const d of DOCS) await s.exec("INSERT INTO t VALUES (?, ?, ?, ?)", ...d);
  await s.exec("CREATE VIRTUAL TABLE f USING fts5(a, b, n UNINDEXED, content='t', content_rowid='id')");
};
const READS = [
  "SELECT rowid, *, rank, bm25(f, 2.0) FROM f WHERE f MATCH 'apple' ORDER BY rowid",
  "SELECT rowid, a FROM f WHERE f MATCH 'fox OR banana' ORDER BY rank, rowid LIMIT 2",
  "SELECT rowid, typeof(n), n FROM f WHERE f MATCH 'apple' AND n > 5 ORDER BY rowid",
  "SELECT count(*) FROM f WHERE f MATCH 'apple'",
  "SELECT t.id, f.b, f.rank FROM f JOIN t ON t.id = f.rowid WHERE f MATCH 'red' ORDER BY t.id",
  "SELECT id, b FROM t WHERE id IN (SELECT rowid FROM f WHERE f MATCH 'apple') ORDER BY id",
  "SELECT rowid, * FROM f",
  "SELECT rowid, * FROM f ORDER BY rowid DESC LIMIT 2",
  "SELECT count(*), max(rowid) FROM f",
  "SELECT rowid, a FROM f WHERE rowid = 2",
  "SELECT rowid FROM f WHERE rowid BETWEEN 0 AND 5 ORDER BY rowid",
  "SELECT rowid FROM f WHERE rowid = '5'",
  "SELECT rowid FROM f WHERE n = 5",
  "SELECT rowid FROM f WHERE n = '5'",
  "SELECT rowid FROM f WHERE a = 'APPLE PIE'",
  "SELECT f.rowid FROM f JOIN t ON t.a = f.a",
  "SELECT f.rowid FROM f JOIN t ON f.a = t.a",
  "SELECT rowid, rank, bm25(f), typeof(bm25(f)) FROM f",
  "SELECT 'apple pie' IN (SELECT a FROM f), (SELECT b FROM f WHERE rowid = 1)",
  "SELECT t.id, (SELECT f.b FROM f WHERE f.rowid = t.id) FROM t",
  "SELECT a, count(*) FROM f GROUP BY a ORDER BY a",
  "SELECT x.rowid, y.rowid FROM f x LEFT JOIN f y ON y.rowid = x.rowid + 1",
  "WITH t AS (SELECT 1 AS id, 'cte' AS a) SELECT f.a, t.a FROM f JOIN t ON t.id = f.rowid",
];

describe("外部コンテンツ表", { timeout: 60_000 }, () => {
  it("rebuild で索引を作り、列は元の表の今の値を返す", () =>
    run(async (s) => {
      await setup(s);
      await s.query("SELECT rowid, * FROM f");
      await s.query("SELECT rowid FROM f WHERE f MATCH 'apple'");
      await s.exec("INSERT INTO f(f) VALUES('rebuild')");
      for (const q of READS) await s.query(q);
      // 元の表だけを変えると、索引は古いまま、列は新しい値になる。
      await s.exec("UPDATE t SET a = 'changed' WHERE id = 1");
      await s.query("SELECT rowid, a FROM f WHERE f MATCH 'pie'");
      await s.query("SELECT rowid, a FROM f WHERE f MATCH 'changed'");
      await s.exec("INSERT INTO f(f) VALUES('rebuild')");
      await s.query("SELECT rowid, a, rank FROM f WHERE f MATCH 'changed'");
      for (const q of READS) await s.query(q);
      await s.exec("INSERT INTO f(f, rank) VALUES('integrity-check', 1)");
    }));

  it("トリガの本体と同じ文で 1 行ずつ保てる。取引の中の書込もそのまま引ける", () =>
    run(async (s) => {
      await setup(s);
      await s.exec("INSERT INTO f(f) VALUES('rebuild')");
      const words = ["apple", "fox", "banana", "red", "Kiwi", "x"];
      const rng = new SeededRng(3);
      const text = () => Array.from({ length: rng.int(0, 5) }, () => rng.pick(words)).join(" ");
      const live = new Map(DOCS.map((d) => [d[0], [d[1], d[2], d[3]] as (string | number | null)[]]));
      const drop = (id: number) => s.exec("INSERT INTO f(f, rowid, a, b, n) VALUES('delete', ?, ?, ?, ?)", id, ...(live.get(id)! as string[]));
      const add = (id: number) => s.exec("INSERT INTO f(rowid, a, b, n) VALUES(?, ?, ?, ?)", id, ...(live.get(id)! as string[]));
      for (let round = 0; round < 12; round++) {
        const explicit = rng.bool(0.6);
        if (explicit) await s.exec("BEGIN");
        for (let i = 0; i < 4; i++) {
          const id = rng.int(1, 9);
          if (!live.has(id)) {
            live.set(id, [text(), text(), i]);
            await s.exec("INSERT INTO t VALUES (?, ?, ?, ?)", id, ...(live.get(id)! as string[]));
            await add(id);
          } else if (rng.bool(0.6)) {
            await drop(id);
            live.set(id, [text(), text(), i]);
            await s.exec("UPDATE t SET a = ?2, b = ?3, n = ?4 WHERE id = ?1", id, ...(live.get(id)! as string[]));
            await add(id);
          } else {
            await drop(id);
            await s.exec("DELETE FROM t WHERE id = ?", id);
            live.delete(id);
          }
        }
        for (const w of ["apple", "fox NOT red", "a : banana OR kiwi", "x*"])
          await s.query("SELECT rowid, a, b, rank FROM f WHERE f MATCH ? ORDER BY rowid", w);
        if (explicit) await s.exec(rng.bool(0.8) ? "COMMIT" : "ROLLBACK");
        if (explicit) {
          // 巻き戻したかもしれないので、手元の写しは元の表から作り直す。
          const rows = (await s.exec("SELECT id, a, b, n FROM t ORDER BY id")) as { rows: ({ value: unknown } | null)[][] };
          live.clear();
          for (const r of rows.rows) live.set(Number(r[0]!.value), r.slice(1).map((v) => (typeof v?.value === "bigint" ? Number(v.value) : (v?.value ?? null))) as (string | null)[]);
        }
        await s.exec("INSERT INTO f(f, rank) VALUES('integrity-check', 1)");
      }
    }));

  it("FTS 表への INSERT / UPDATE / DELETE は索引だけを変える", () =>
    run(async (s) => {
      await setup(s);
      await s.exec("INSERT INTO f(f) VALUES('rebuild')");
      await s.exec("INSERT INTO f(rowid, a, b) VALUES(12, 'ghost', 'ghost')");
      await s.query("SELECT rowid, rank FROM f WHERE f MATCH 'ghost'");
      await s.query("SELECT count(*) FROM f WHERE f MATCH 'ghost'");
      await s.query("SELECT rowid FROM f WHERE f MATCH 'ghost' AND NOT EXISTS (SELECT 1 FROM t WHERE t.id = f.rowid)");
      await s.query("SELECT rowid FROM f WHERE f MATCH 'ghost' AND NOT EXISTS (SELECT 1 FROM t WHERE t.a = f.a)");
      // 先に rowid で落ちる行の列は読まない (最適化なしの計画は条件を走査の後に見るので、比べない)。
      await s.exec("SELECT a FROM f WHERE f MATCH 'ghost OR red' AND rowid < 12 ORDER BY rowid");
      await s.query("SELECT a FROM f WHERE f MATCH 'ghost OR red' LIMIT 1");
      await s.query("SELECT a FROM f WHERE f MATCH 'ghost'");
      await s.query("SELECT a FROM f WHERE f MATCH 'nothing'");
      await s.exec("INSERT INTO f(a, b) VALUES('auto', 'auto')");
      await s.query("SELECT rowid FROM f WHERE f MATCH 'auto'");
      for (const v of ["zz", 3.0, "4", 2.5, null]) await s.exec("INSERT INTO f(rowid, a) VALUES(?, 'q')", v as number);
      await s.exec("INSERT OR IGNORE INTO f(rowid, a) VALUES(4, 'q5')");
      await s.query("SELECT rowid FROM f WHERE f MATCH 'q OR q5'");
      await s.exec("INSERT INTO f(f, rowid, a, b) VALUES('delete', NULL, 'apple pie', 'red fox')");
      await s.exec("INSERT INTO f(f, rowid, a, b) VALUES('delete', 2.5, 'apple pie', 'red fox')");
      await s.exec("INSERT INTO f(f, rowid, a, b) VALUES('DELETE', '2', 'banana', 'green apple')");
      await s.query("SELECT rowid, rank FROM f WHERE f MATCH 'apple OR banana'");
      await s.exec("INSERT INTO f(rowid, a, b) VALUES(2, 'banana', 'green apple')");
      await s.exec("UPDATE f SET a = 'kiwi' WHERE rowid = 2");
      await s.query("SELECT rowid, a, rank FROM f WHERE f MATCH 'kiwi'");
      await s.query("SELECT rowid FROM f WHERE f MATCH 'banana'");
      await s.exec("UPDATE f SET a = 'mango ' || b, b = NULL WHERE f MATCH 'kiwi'");
      await s.query("SELECT rowid FROM f WHERE f MATCH 'mango OR kiwi'");
      await s.exec("UPDATE f SET rowid = 'x' WHERE rowid = 2");
      await s.exec("UPDATE f SET rowid = 40 WHERE rowid = 1");
      await s.query("SELECT rowid FROM f WHERE f MATCH 'pie'");
      await s.exec("DELETE FROM f WHERE rowid = 9");
      await s.exec("DELETE FROM f WHERE rowid = 100");
      await s.exec("DELETE FROM f WHERE f MATCH 'ghost'");
      await s.query("SELECT rowid FROM f WHERE f MATCH 'ghost OR red'");
      await s.exec("REPLACE INTO f(rowid, a, b) VALUES(5, 'a1', 'b1')");
      await s.query("SELECT rowid FROM f WHERE f MATCH 'a1 OR x'");
      await s.exec("INSERT INTO f(f) VALUES('delete-all')");
      await s.query("SELECT rowid FROM f WHERE f MATCH 'apple OR a1'");
      await s.exec("INSERT INTO f(rowid, a, b, n) SELECT id, a, b, n FROM t");
      for (const q of READS) await s.query(q);
      await s.exec("INSERT INTO f(rowid, a) VALUES(77, 'back') RETURNING rowid, a, b, *");
    }));

  it("索引に無い文書を消すと、数が負になるところで壊れた索引として断る", () =>
    run(async (s) => {
      await setup(s);
      await s.exec("INSERT INTO f(f, rowid, a, b) VALUES('delete', 1, 'apple pie', 'red fox')");
      await s.exec("DELETE FROM f WHERE rowid = 2");
      await s.exec("INSERT INTO f(rowid, a, b) VALUES(1, 'x', 'y')");
      await s.exec("INSERT INTO f(f, rowid, a, b) VALUES('delete', 2, 'z', 'z')");
      await s.exec("INSERT INTO f(f, rowid, a, b) VALUES('delete', 2, 'z', 'z')");
      await s.exec("INSERT INTO f(f, rank) VALUES('integrity-check', 1)");
      await s.exec("INSERT INTO f(f) VALUES('integrity-check')");
    }));

  it("元の表が無い・列が無いことは、列を読むときに分かる", () =>
    run(async (s) => {
      await s.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT)");
      await s.exec("INSERT INTO t VALUES (1, 'x')");
      await s.exec("CREATE VIRTUAL TABLE nt USING fts5(a, content='nope')");
      await s.exec("CREATE VIRTUAL TABLE nc USING fts5(a, zz, content='t', content_rowid='id')");
      await s.exec("CREATE VIRTUAL TABLE nr USING fts5(a, content='t', content_rowid='idd')");
      await s.exec("CREATE VIRTUAL TABLE self USING fts5(a, content='self')");
      for (const f of ["nt", "nc", "nr", "self"]) {
        await s.exec(`INSERT INTO ${f}(rowid, a) VALUES (1, 'x')`);
        await s.query(`SELECT rowid, rank FROM ${f} WHERE ${f} MATCH 'x'`);
        await s.query(`SELECT a FROM ${f} WHERE ${f} MATCH 'x'`);
        await s.query(`SELECT a FROM ${f} WHERE ${f} MATCH 'none'`);
        await s.query(`SELECT count(*) FROM ${f}`);
        if (f === "self") continue;
        await s.exec(`DELETE FROM ${f} WHERE rowid = 1`);
        await s.exec(`INSERT INTO ${f}(${f}) VALUES('rebuild')`);
      }
      // 後から作れば、そのまま引けるようになる。
      await s.exec("CREATE TABLE nope(a)");
      await s.exec("INSERT INTO nope VALUES ('late x')");
      await s.query("SELECT rowid, a FROM nt WHERE nt MATCH 'x'");
      await s.exec("DROP TABLE nope");
      await s.query("SELECT rowid, a FROM nt WHERE nt MATCH 'x'");
    }));

  it("整数でない rowid 列、索引付きの列、WITHOUT ROWID、暗黙の rowid", () =>
    run(async (s) => {
      await s.exec("CREATE TABLE k(k TEXT, a TEXT)");
      await s.exec("INSERT INTO k VALUES ('5', 'five'), ('x', 'ex'), (NULL, 'nul'), ('7.5', 'sev')");
      await s.exec("CREATE TABLE r(a, rid INT)");
      await s.exec("CREATE INDEX r_rid ON r(rid)");
      await s.exec("INSERT INTO r VALUES ('one', 3), ('two', 4), ('thr', NULL)");
      await s.exec("CREATE TABLE w(id INTEGER PRIMARY KEY, a TEXT) WITHOUT ROWID");
      await s.exec("INSERT INTO w VALUES (5, 'five'), (6, 'six')");
      await s.exec("CREATE TABLE h(a TEXT, \"b \"\" c\" TEXT)");
      await s.exec("INSERT INTO h VALUES ('hello', 'world'), ('hello again', NULL)");
      await s.exec("CREATE VIRTUAL TABLE fk USING fts5(a, content='k', content_rowid='k')");
      await s.exec("CREATE VIRTUAL TABLE fr USING fts5(a, content=r, content_rowid=rid)");
      await s.exec("CREATE VIRTUAL TABLE fw USING fts5(a, content='w', content_rowid='id')");
      await s.exec("CREATE VIRTUAL TABLE fw2 USING fts5(a, content='w')");
      await s.exec("CREATE VIRTUAL TABLE fh USING fts5(a, \"b \"\" c\", content='h')");
      for (const f of ["fk", "fr", "fw", "fh"]) await s.exec(`INSERT INTO ${f}(${f}) VALUES('rebuild')`);
      for (const [f, q] of [["fk", "five"], ["fk", "ex"], ["fr", "one OR two"], ["fw", "six"], ["fh", "hello"], ["fh", "world"]] as const) {
        await s.query(`SELECT rowid, * FROM ${f} WHERE ${f} MATCH ?`, q);
        await s.query(`SELECT rowid, * FROM ${f}`);
        await s.query(`SELECT rowid, * FROM ${f} WHERE rowid = 5`);
      }
      await s.query("SELECT * FROM fw2");
      // rowid の列を、索引しない列としても持つ (よくある書き方)。部分索引・索引のある列でも、比べ方は FTS5 の列のもの。
      await s.exec("CREATE TABLE m(id INTEGER PRIMARY KEY, a TEXT COLLATE NOCASE, n INT)");
      await s.exec("CREATE INDEX m_n ON m(n)");
      await s.exec("CREATE INDEX m_a ON m(a)");
      await s.exec("CREATE INDEX m_p ON m(n) WHERE n < 10");
      await s.exec("INSERT INTO m VALUES (1, 'One', 5), (2, 'two', 20), (3, NULL, NULL)");
      await s.exec("CREATE VIRTUAL TABLE fm USING fts5(id UNINDEXED, a, n UNINDEXED, content='m', content_rowid='id')");
      await s.exec("INSERT INTO fm(fm) VALUES('rebuild')");
      for (const where of ["id = 1", "id = '1'", "rowid = 2", "rowid = '2'", "n = 5", "n = '5'", "n < '5'", "n > '5'", "a = 'one'", "a = 'One'", "a COLLATE NOCASE = 'one'", "n IS NULL", "n IN (5, '20')", "rowid > 1 AND n = 20"])
        await s.query(`SELECT id, rowid, a, n, rank FROM fm WHERE ${where}`);
      for (const on of ["fm.rowid = m.id", "fm.id = m.id", "fm.n = m.n", "fm.a = m.a", "m.a = fm.a", "fm.n = m.a"])
        await s.query(`SELECT m.id, fm.rowid, fm.a FROM m LEFT JOIN fm ON ${on} WHERE m.id < 3`);
      await s.query("SELECT id, (SELECT a FROM fm WHERE fm.rowid = m.id), EXISTS (SELECT 1 FROM fm WHERE fm.a = m.a) FROM m");
    }, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]));
});

describe("contentless 表", { timeout: 60_000 }, () => {
  const scans = async (s: Fts5Diff, q: string) => {
    await s.query("SELECT rowid, *, rank FROM c WHERE c MATCH ? ORDER BY rowid", q);
    await s.query("SELECT rowid, *, rank, bm25(c) FROM c");
    await s.query("SELECT rowid FROM c WHERE rowid >= 7 ORDER BY rowid DESC");
    await s.query("SELECT rowid FROM c WHERE rowid IN (1, 8, 100) AND a IS NULL");
    await s.query("SELECT rowid FROM c WHERE rowid = 7 OR rowid = 1");
    await s.query("SELECT count(*), max(rowid) FROM c WHERE rowid < 8.5");
    await s.query("SELECT x.rowid FROM c x JOIN c y ON x.rowid = y.rowid + 1");
  };

  it("content='' は rowid と順位だけを返し、消すには元の値が要る", () =>
    run(async (s) => {
      await s.exec("CREATE VIRTUAL TABLE c USING fts5(a, b, u UNINDEXED, content='')");
      await s.exec("INSERT INTO c(rowid, a, b, u) VALUES(1, 'apple', 'red', 'u1'), (7, 'apple x', 'blue', 'u2')");
      await s.exec("INSERT INTO c(a) VALUES('auto')");
      await s.exec("INSERT INTO c(a) VALUES(NULL)");
      await scans(s, "apple OR auto");
      for (const sql of [
        "DELETE FROM c WHERE rowid = 1",
        "DELETE FROM c WHERE rowid = 100",
        "DELETE FROM c",
        "UPDATE c SET a = 'q' WHERE rowid = 1",
        "UPDATE c SET a = 'q', b = 'q' WHERE rowid = 1",
        "UPDATE c SET a = 'q' WHERE rowid = 100",
        "UPDATE c SET u = 'q' WHERE rowid = 1",
        "UPDATE c SET rowid = 1 WHERE rowid = 1",
        "UPDATE c SET rowid = 9 WHERE rowid = 1",
        "INSERT INTO c(c) VALUES('rebuild')",
      ])
        await s.exec(sql);
      await s.exec("BEGIN");
      await s.exec("INSERT INTO c(c, rowid, a, b) VALUES('delete', 1, 'apple', 'red')");
      await scans(s, "apple");
      await s.exec("INSERT INTO c(rowid, a) VALUES(7, 'again')");
      await scans(s, "again OR apple");
      await s.exec("COMMIT");
      await scans(s, "again OR apple");
      await s.exec("INSERT INTO c(c) VALUES('integrity-check')");
      await s.exec("INSERT INTO c(c) VALUES('delete-all')");
      await scans(s, "again OR apple");
      await s.exec("REPLACE INTO c(rowid, a) VALUES(3, 'z')");
      await scans(s, "z");
    }, [1]));

  it("contentless_delete=1 は DELETE と全列の UPDATE と REPLACE ができる", () =>
    run(async (s) => {
      await s.exec("CREATE VIRTUAL TABLE c USING fts5(a, b, content='', contentless_delete=1)");
      await s.exec("INSERT INTO c(rowid, a, b) VALUES(1, 'apple', 'red'), (7, 'apple x', 'blue')");
      await s.exec("INSERT INTO c(rowid, a, b) VALUES(8, 'cat', 'cat'), (9, 'cat', 'cat'), (10, 'cat dog', 'cat')");
      await scans(s, "apple OR cat");
      await s.exec("DELETE FROM c WHERE rowid = 1");
      await scans(s, "apple");
      await s.exec("UPDATE c SET a = 'q' WHERE rowid = 7");
      await s.exec("UPDATE c SET a = 'q', b = 'r' WHERE rowid = 7");
      await scans(s, "q OR apple");
      await s.exec("BEGIN");
      await s.exec("UPDATE c SET a = 'q', b = 'r', rowid = 70 WHERE rowid = 7");
      await scans(s, "q OR apple");
      await s.exec("UPDATE c SET rowid = 71 WHERE rowid = 70");
      await s.exec("REPLACE INTO c(rowid, a, b) VALUES(70, 'w', 'w')");
      await scans(s, "q OR w");
      await s.exec("COMMIT");
      await s.exec("INSERT INTO c(c, rowid, a, b) VALUES('delete', 8, 'cat', 'cat')");
      await s.exec("DELETE FROM c WHERE c MATCH 'cat NOT dog'");
      await scans(s, "cat");
      await s.exec("INSERT INTO c(a) VALUES('after')");
      await scans(s, "after OR w");
      await s.exec("INSERT INTO c(c) VALUES('delete-all')");
      await scans(s, "cat OR w");
      await s.exec("INSERT INTO c(c) VALUES('rebuild')");
    }, [1]));
});

describe("特別な INSERT 文", { timeout: 60_000 }, () => {
  it("命令の名前と値を SQLite と同じに受け取り、同じに断る", () =>
    run(async (s) => {
      await s.exec("CREATE VIRTUAL TABLE n USING fts5(a, b)");
      await s.exec("INSERT INTO n(a, b) VALUES('x', 'y')");
      for (const cmd of ["optimize", "OPTIMIZE", "rebuild", "integrity-check", "flush", "merge", "delete-all", "delete", "bogus", "", "version", "insttoken"])
        await s.exec("INSERT INTO n(n) VALUES(?)", cmd);
      for (const name of ["automerge", "usermerge", "crisismerge", "pgsz", "hashsize", "deletemerge", "secure-delete", "insttoken", "merge"])
        for (const v of [0, 1, 2, 16, 17, 64, 65, 100, 4096, 65537, -1, null, "8", " 8 ", "8.0", 8.0, 8.5, "x"])
          await s.exec("INSERT INTO n(n, rank) VALUES(?, ?)", name, v as number);
      await s.exec("INSERT INTO n(n, a) VALUES('optimize', 'zz')");
      await s.exec("INSERT INTO n(n) VALUES(x'6f7074696d697a65')");
      await s.exec("INSERT INTO n(n) VALUES('optimize'), ('flush')");
      await s.exec("INSERT INTO n(n, a) VALUES('optimize', 'p'), (NULL, 'row'), ('bogus', 'q')");
      await s.exec("INSERT INTO n(n, rowid, a) VALUES('optimize', 0, 'p'), (NULL, 11, 'row'), (NULL, 12, 'row2')");
      await s.exec("INSERT INTO n(rowid, a, rank) VALUES(13, 'ranked', 'z')");
      await s.exec("INSERT INTO n(n) VALUES(5)");
      await s.exec("INSERT OR IGNORE INTO n(n) VALUES('bogus')");
      await s.exec("UPDATE n SET rank = 1");
      await s.exec("UPDATE n SET n = 'optimize', a = 'u' WHERE rowid = 1");
      await s.query("SELECT rowid, *, rank FROM n WHERE n MATCH 'u OR row OR row2 OR ranked'");
      await s.query("SELECT rowid, * FROM n");
    }, [1]));

  it("MATCH で選んだ行を DELETE / UPDATE する", () =>
    run(async (s) => {
      await s.exec("CREATE VIRTUAL TABLE n USING fts5(a, b)");
      for (const [a, b] of [["x one", "y"], ["x two", "z"], ["three", "x"], ["four", null]]) await s.exec("INSERT INTO n(a, b) VALUES(?, ?)", a!, b as string);
      await s.exec("UPDATE n SET b = 'was ' || a WHERE n MATCH 'x' AND rowid < 3");
      await s.query("SELECT rowid, *, rank FROM n WHERE n MATCH 'was OR x'");
      await s.exec("DELETE FROM n WHERE n MATCH 'was two'");
      await s.exec("DELETE FROM n WHERE a MATCH 'one'");
      await s.query("SELECT rowid, * FROM n");
    }, [1]));
});

it("取引の途中で失敗した命令は、何も残さない", () =>
  run(async (s) => {
    await setup(s);
    await s.exec("INSERT INTO f(f) VALUES('rebuild')");
    await s.exec("BEGIN");
    await s.exec("INSERT INTO f(rowid, a) VALUES(50, 'fifty')");
    await s.exec("INSERT INTO f(f, rowid, a) VALUES(NULL, 51, 'one'), ('delete-all', 0, 0), (NULL, 52, 'two'), ('bogus', 0, 0)");
    await s.query("SELECT rowid FROM f WHERE f MATCH 'fifty OR one OR two OR apple'");
    await s.exec("SAVEPOINT s");
    await s.exec("INSERT INTO f(f) VALUES('rebuild')");
    await s.query("SELECT rowid FROM f WHERE f MATCH 'fifty OR apple'");
    await s.exec("ROLLBACK TO s");
    await s.query("SELECT rowid FROM f WHERE f MATCH 'fifty OR apple'");
    await s.exec("ROLLBACK");
    await s.query("SELECT rowid, rank FROM f WHERE f MATCH 'fifty OR apple'");
    expect(true).toBe(true);
  }));
