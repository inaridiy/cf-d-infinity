// TRIGGER の差分試験。行ごとの順序、OLD / NEW、WHEN、UPDATE OF、RAISE、入れ子、OR 句の引き継ぎ、件数と rowid、RETURNING、
// ALTER TABLE による本体の書き換えが SQLite と同じであること。

import { describe, expect, it } from "vitest";
import { withEnv } from "./schema-env";

const LOG = "CREATE TABLE log(n INTEGER PRIMARY KEY, m)";
const READ_LOG = "SELECT m, typeof(m) FROM log ORDER BY n";
const COUNTS = "SELECT changes(), total_changes(), last_insert_rowid()";
const MASTER = "SELECT rowid, type, name, tbl_name, sql FROM sqlite_master ORDER BY rowid";

describe("行ごとの TRIGGER", () => {
  it("行を書くたびに、新しい TRIGGER から順に動き、それまでに書いた行だけが見える", () =>
    withEnv(9700, (env) =>
      env.same(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a)", LOG,
        "CREATE TRIGGER t1 AFTER INSERT ON t BEGIN INSERT INTO log(m) SELECT 't1 ' || new.id || ' sees ' || count(*) FROM t; END",
        "CREATE TRIGGER t2 AFTER INSERT ON t FOR EACH ROW BEGIN INSERT INTO log(m) VALUES ('t2 ' || new.id); END",
        "INSERT INTO t VALUES (3, 1), (1, 1), (2, 1)", COUNTS, READ_LOG,
        "CREATE TRIGGER d AFTER DELETE ON t BEGIN INSERT INTO log(m) VALUES ('del ' || old.id || ' left ' || (SELECT count(*) FROM t)); END",
        "CREATE TRIGGER db BEFORE DELETE ON t BEGIN INSERT INTO log(m) VALUES ('bef ' || old.id || ' left ' || (SELECT count(*) FROM t)); END",
        "DELETE FROM t WHERE id IN (1, 3)", COUNTS, "DELETE FROM t", COUNTS, READ_LOG, "SELECT * FROM t",
      )));

  it("BEFORE INSERT は、既定値・親和性・生成列の入った行を、制約を調べる前に見る。自動の rowid は -1 に見える", () =>
    withEnv(9701, (env) =>
      env.same(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, i INTEGER NOT NULL DEFAULT 3, g AS (i * 2), h AS (i + 1) STORED, s DEFAULT (upper('d')), CHECK (i < 100))", LOG,
        "CREATE TRIGGER z BEFORE INSERT ON t BEGIN INSERT INTO log(m) VALUES (new.id || ' ' || new.i || ' ' || typeof(new.i) || ' ' || new.g || ' ' || new.h || ' ' || new.s || ' ' || new.rowid); SELECT RAISE(ABORT, 'guard') WHERE new.i IS NULL OR new.i > 99; END",
        // D∞ では、失敗した INSERT も自動の rowid を使う。その違いが見えないよう、成功する文を先に置く。
        "INSERT INTO t(i) VALUES ('7')", "INSERT INTO t(i) VALUES (NULL)", "INSERT INTO t(i) VALUES (200)", "INSERT INTO t(id, i) VALUES ('x', NULL)",
        "INSERT INTO t(id) VALUES (9)", "INSERT INTO t DEFAULT VALUES", "INSERT INTO t(id, i) VALUES ('12', 5.0)", "INSERT INTO t(id, i) VALUES (12, 5)", READ_LOG, "SELECT * FROM t ORDER BY id",
        "CREATE TABLE h(a TEXT, b)", "CREATE TRIGGER hb BEFORE INSERT ON h BEGIN INSERT INTO log(m) VALUES (new.rowid || new.a || typeof(new.a)); END",
        "INSERT INTO h VALUES (1, 2)", "INSERT INTO h(rowid, a) VALUES (7, 2)", READ_LOG,
        "CREATE TABLE s(id INTEGER PRIMARY KEY, i INTEGER) STRICT", "CREATE TRIGGER sb BEFORE INSERT ON s BEGIN SELECT RAISE(ABORT, 'guard'); END",
        "INSERT INTO s VALUES (1, 'x')", "INSERT INTO s VALUES (1, 1)",
      )));

  it("UPDATE OF・WHEN・UPSERT・REPLACE・OR IGNORE で動くものが SQLite と同じ", () =>
    withEnv(9702, (env) =>
      env.same(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a, b UNIQUE)", LOG,
        "CREATE TRIGGER x AFTER UPDATE OF a, nope ON t BEGIN INSERT INTO log(m) VALUES ('ua ' || old.a || '>' || new.a || ' b' || new.b); END",
        "CREATE TRIGGER xw AFTER UPDATE ON t WHEN new.b IS NOT old.b BEGIN INSERT INTO log(m) VALUES ('b changed'); END",
        "CREATE TRIGGER y BEFORE INSERT ON t BEGIN INSERT INTO log(m) VALUES ('bi ' || new.a); END",
        "CREATE TRIGGER z AFTER INSERT ON t BEGIN INSERT INTO log(m) VALUES ('ai ' || new.a); END",
        "CREATE TRIGGER d AFTER DELETE ON t BEGIN INSERT INTO log(m) VALUES ('d ' || old.a); END",
        "INSERT INTO t VALUES (1, 1, 1), (2, 2, 2)", "UPDATE t SET b = b + 10", "UPDATE t SET b = b", "UPDATE t SET A = a", "UPDATE t SET a = 8, a = 9 WHERE id = 1",
        "INSERT INTO t VALUES (1, 5, 5) ON CONFLICT(id) DO UPDATE SET a = excluded.a", COUNTS,
        "INSERT INTO t VALUES (1, 5, 5) ON CONFLICT(id) DO UPDATE SET a = excluded.a WHERE t.a > 100", COUNTS,
        "INSERT INTO t VALUES (1, 5, 5) ON CONFLICT DO NOTHING", "INSERT OR IGNORE INTO t VALUES (1, 6, 6), (3, 6, 6)", COUNTS,
        "REPLACE INTO t VALUES (1, 7, 7)", "INSERT OR REPLACE INTO t VALUES (4, 8, 7)", "UPDATE OR REPLACE t SET b = 6 WHERE id = 4", COUNTS,
        READ_LOG, "SELECT * FROM t ORDER BY id",
      )));

  it("自動の rowid は BEFORE の後に決まり、UPDATE OF は SET に書いた綴りと比べる", () =>
    withEnv(9720, (env) =>
      env.same(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, x)", LOG,
        "CREATE TRIGGER z BEFORE INSERT ON t WHEN new.x = 1 BEGIN INSERT INTO t VALUES (1, 2); END",
        "INSERT OR REPLACE INTO t(x) VALUES (1)", "SELECT * FROM t ORDER BY id", COUNTS, "DROP TRIGGER z",
        // 採番の範囲 (1,024 件ずつ) を越える番号を、本体が明示して入れる。
        "CREATE TRIGGER z BEFORE INSERT ON t WHEN new.x = 3 BEGIN INSERT INTO t VALUES (5000, 4); END",
        "INSERT INTO t(x) VALUES (9), (3), (8)", "SELECT * FROM t ORDER BY id", COUNTS, "DROP TRIGGER z", "DELETE FROM t WHERE id > 1",
        ...["id", "rowid", "oid", "_ROWID_"].map((c) => `CREATE TRIGGER of${c} AFTER UPDATE OF ${c} ON t BEGIN INSERT INTO log(m) VALUES ('${c} ' || old.id || '>' || new.id); END`),
        ...["id", "rowid", "OID", "_rowid_"].map((c, i) => `UPDATE t SET ${c} = ${i + 10}`), "UPDATE t SET (x, rowid) = (1, 20)",
        "INSERT INTO t VALUES (20, 0) ON CONFLICT(id) DO UPDATE SET rowid = 30", READ_LOG,
      )));

  it("OLD と NEW の比較は、照合だけを元の列から取る", () =>
    withEnv(9703, (env) =>
      env.same(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, i INTEGER, s TEXT COLLATE NOCASE, b)", "CREATE TABLE r(a, b, c, d, e, f, g, h)",
        "CREATE TABLE k(x TEXT, y INTEGER, zz)", "CREATE INDEX kx ON k(x)", "CREATE INDEX ky ON k(y)", "CREATE INDEX kz ON k(zz)", "INSERT INTO k VALUES ('1', 1, '1'), ('1', 1, 1), ('Abc', 'Abc', 'Abc')",
        "CREATE TRIGGER z AFTER INSERT ON t BEGIN INSERT INTO r SELECT new.i = '1', new.s = 'ABC', 'ABC' = new.s, new.s = 5, new.id = '1', typeof(new.i), new.rowid = '1', new.b = 1; END",
        "INSERT INTO t VALUES (1, '1', 'abc', '1'), (2, 1, 5, 1), (3, NULL, NULL, NULL)", "SELECT * FROM r", "DELETE FROM r",
        "CREATE TRIGGER u AFTER UPDATE ON t BEGIN INSERT INTO r(a, b, c, d, e) SELECT (SELECT count(*) FROM k WHERE x = new.i), (SELECT count(*) FROM k WHERE y = new.s), (SELECT count(*) FROM k WHERE zz = new.i), (SELECT count(*) FROM k WHERE zz = new.s), (SELECT count(*) FROM k WHERE new.s = zz); END",
        "UPDATE t SET b = 5", "SELECT * FROM r",
      )));
});

describe("BEFORE の TRIGGER が書く", () => {
  it("書き換えた列は、代入しない列に残り、消した行は飛ばす", () =>
    withEnv(9704, (env) =>
      env.same(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a, b, g AS (b || '!'))", "CREATE INDEX tb ON t(b)", LOG,
        "INSERT INTO t(id, a, b) VALUES (1, 1, 1), (2, 2, 2), (3, 3, 3)",
        "CREATE TRIGGER x BEFORE UPDATE OF a ON t BEGIN UPDATE t SET b = 'trg' || old.a, a = 'lost' WHERE id = new.id; DELETE FROM t WHERE id = new.id AND id = 2; END",
        "CREATE TRIGGER y AFTER UPDATE OF a ON t BEGIN INSERT INTO log(m) VALUES (old.a || '|' || old.b || '|' || old.g || '>' || new.a || '|' || new.b || '|' || new.g); END",
        "UPDATE t SET a = a + 10 RETURNING *", COUNTS, "SELECT * FROM t ORDER BY id", READ_LOG, "SELECT id FROM t WHERE b = 'trg1'", "SELECT id FROM t WHERE b = 1",
        "CREATE TRIGGER d BEFORE DELETE ON t BEGIN DELETE FROM t WHERE id = old.id; END", "DELETE FROM t", COUNTS, "SELECT * FROM t",
        "DROP TRIGGER d", "INSERT INTO t(id, a) VALUES (1, 1), (2, 2), (3, 3)", "CREATE TRIGGER d2 AFTER DELETE ON t BEGIN INSERT INTO log(m) VALUES (old.id); DELETE FROM t WHERE id = old.id + 1; END",
        "DELETE FROM t", COUNTS, READ_LOG, "SELECT * FROM t",
      )));

  it("BEFORE INSERT が作った行との衝突は、その後の検査で見つかる", () =>
    withEnv(9705, (env) =>
      env.same(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a UNIQUE)", "CREATE TRIGGER b BEFORE INSERT ON t WHEN new.id < 10 BEGIN INSERT INTO t VALUES (new.id + 10, new.a); END",
        "INSERT INTO t VALUES (1, 1)", "SELECT * FROM t", "INSERT OR REPLACE INTO t VALUES (1, 1)", "SELECT * FROM t", "INSERT INTO t VALUES (2, 5) ON CONFLICT(a) DO UPDATE SET a = 6", "SELECT * FROM t ORDER BY id", COUNTS,
      )));
});

describe("RAISE", () => {
  it("ABORT は文を戻し、IGNORE は行だけをやめる", () =>
    withEnv(9706, (env) =>
      env.same(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a)", LOG,
        "CREATE TRIGGER b BEFORE INSERT ON t WHEN new.a < 0 BEGIN INSERT INTO log(m) VALUES ('before'); SELECT RAISE(IGNORE); INSERT INTO log(m) VALUES ('never'); END",
        "INSERT INTO t VALUES (1, -1), (2, 2)", COUNTS, "SELECT * FROM t", READ_LOG,
        "CREATE TRIGGER c AFTER INSERT ON t WHEN new.a = 5 BEGIN SELECT RAISE(ABORT, 'five'); END",
        "INSERT INTO t VALUES (3, 3), (4, 5)", COUNTS, "SELECT * FROM t", "INSERT OR IGNORE INTO t VALUES (6, 5)", "INSERT OR REPLACE INTO t VALUES (6, 5)",
        "CREATE TRIGGER e AFTER INSERT ON t WHEN new.a = 6 BEGIN SELECT CASE WHEN new.id > 0 THEN RAISE(IGNORE) ELSE 1 END; END",
        "INSERT INTO t VALUES (7, 6), (8, 8)", COUNTS, "SELECT * FROM t ORDER BY id",
        "CREATE TRIGGER u BEFORE UPDATE ON t BEGIN SELECT RAISE(IGNORE) WHERE old.id = 2; SELECT CASE WHEN new.a > 100 THEN RAISE(ABORT, 'big: ''x''') END; END",
        "UPDATE t SET a = a * 2", COUNTS, "UPDATE t SET a = a * 20", "SELECT * FROM t ORDER BY id",
        "CREATE TRIGGER d BEFORE DELETE ON t BEGIN SELECT RAISE(IGNORE) FROM t WHERE id = old.id AND a > 10; END", "DELETE FROM t", COUNTS, "SELECT * FROM t ORDER BY id",
        "BEGIN", "INSERT INTO t VALUES (20, 20)", "INSERT INTO t VALUES (21, 5)", "COMMIT", "SELECT * FROM t ORDER BY id",
      )));

  it("入れ子の本体の IGNORE は、内側の行だけをやめる", () =>
    withEnv(9707, (env) =>
      env.same(
        "CREATE TABLE a(x)", "CREATE TABLE b(x)", "CREATE TABLE c(x)",
        "CREATE TRIGGER tb BEFORE INSERT ON b WHEN new.x = 1 BEGIN SELECT RAISE(IGNORE); END",
        "CREATE TRIGGER ta AFTER INSERT ON a BEGIN INSERT INTO b VALUES (1), (2); INSERT INTO c VALUES (new.x); END",
        "INSERT INTO a VALUES (3)", COUNTS, "SELECT * FROM a", "SELECT * FROM b", "SELECT * FROM c",
      )));
});

describe("入れ子と、外の文からの引き継ぎ", () => {
  it("動いている TRIGGER は、自分でも回り道でも、もう一度は動かない", () =>
    withEnv(9708, (env) =>
      env.same(
        "CREATE TABLE a(x)", "CREATE TABLE b(x)",
        "CREATE TRIGGER ta AFTER INSERT ON a BEGIN INSERT INTO b VALUES (new.x); END",
        "CREATE TRIGGER tb AFTER INSERT ON b WHEN new.x > 0 BEGIN INSERT INTO a VALUES (new.x - 1); END",
        "INSERT INTO a VALUES (3)", "SELECT * FROM a", "SELECT * FROM b", "INSERT INTO b VALUES (9)", COUNTS, "SELECT * FROM a", "SELECT * FROM b",
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v, updated DEFAULT 0)", "INSERT INTO t(id, v) VALUES (1, 1), (2, 2)",
        "CREATE TRIGGER touch AFTER UPDATE ON t BEGIN UPDATE t SET updated = updated + 1 WHERE id = new.id; END", "UPDATE t SET v = v + 1 RETURNING *", COUNTS, "SELECT * FROM t ORDER BY id",
      )));

  it("外の文の OR 句は本体の文に勝ち、DO UPDATE は ABORT になる", () =>
    withEnv(9709, (env) =>
      env.same(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a)", "CREATE TABLE u(k UNIQUE, v)", "INSERT INTO u VALUES (1, 'orig')",
        "CREATE TRIGGER z AFTER INSERT ON t BEGIN INSERT INTO u VALUES (new.a, 'trg'); END",
        "CREATE TRIGGER zu AFTER UPDATE ON t BEGIN INSERT OR IGNORE INTO u VALUES (new.a, 'upd'); END",
        "CREATE TRIGGER zd AFTER DELETE ON t BEGIN INSERT OR REPLACE INTO u VALUES (old.a, 'del'); END",
        "INSERT INTO t VALUES (1, 1)", "INSERT OR IGNORE INTO t VALUES (1, 1)", "SELECT * FROM t",
        "INSERT INTO t VALUES (1, 1) ON CONFLICT(id) DO UPDATE SET a = 1", "INSERT OR IGNORE INTO t VALUES (1, 1) ON CONFLICT(id) DO UPDATE SET a = 1",
        "UPDATE t SET a = 1", "SELECT * FROM u", "UPDATE OR REPLACE t SET a = 1", "SELECT * FROM u", "UPDATE OR ABORT t SET a = 1", "DELETE FROM t", "SELECT * FROM u",
        "CREATE TABLE e(k UNIQUE)", "CREATE TRIGGER ez AFTER INSERT ON u BEGIN INSERT INTO e VALUES (new.v); END", "INSERT INTO t VALUES (5, 5)", "INSERT INTO t VALUES (6, 6)", "INSERT OR IGNORE INTO t VALUES (6, 6)", "SELECT * FROM t", "SELECT * FROM u", "SELECT * FROM e",
        "CREATE TRIGGER up AFTER INSERT ON e BEGIN INSERT INTO u VALUES (1, new.k) ON CONFLICT(k) DO UPDATE SET v = excluded.v || '+'; END", "INSERT INTO e VALUES ('up')", "SELECT * FROM u", "SELECT changes(), total_changes()",
      )));

  it("changes()・total_changes()・last_insert_rowid() と RETURNING", () =>
    withEnv(9710, (env) =>
      env.same(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a)", LOG,
        "CREATE TRIGGER z AFTER INSERT ON t BEGIN INSERT INTO log(m) VALUES (changes() || '/' || total_changes() || '/' || last_insert_rowid()), (0); INSERT INTO log(m) VALUES (changes() || '/' || total_changes() || '/' || last_insert_rowid()); UPDATE t SET a = 99 WHERE id = new.id; END",
        "INSERT INTO t(a) VALUES (1), (2) RETURNING *", COUNTS, READ_LOG, "SELECT * FROM t ORDER BY id",
        "CREATE TRIGGER y AFTER INSERT ON t BEGIN SELECT RAISE(ABORT, 'no'); END", "INSERT INTO t VALUES (7, 3)", COUNTS,
        "DROP TRIGGER y", "INSERT INTO t(a) VALUES (last_insert_rowid()), (last_insert_rowid())", "SELECT * FROM t ORDER BY id",
      )));

  it("本体の SELECT・副問い合わせ・UPDATE FROM・CTE から OLD と NEW が見える", () =>
    withEnv(9711, (env) =>
      env.same(
        "CREATE TABLE o(id INTEGER PRIMARY KEY, total DEFAULT 0, n DEFAULT 0)", "CREATE TABLE i(id INTEGER PRIMARY KEY, o INTEGER, p)", "CREATE INDEX io ON i(o)", LOG,
        "INSERT INTO o(id) VALUES (1), (2)",
        "CREATE TRIGGER ii AFTER INSERT ON i BEGIN UPDATE o SET total = (SELECT sum(p) FROM i WHERE o = new.o), n = n + 1 WHERE id = new.o; END",
        "CREATE TRIGGER iu AFTER UPDATE OF p, o ON i WHEN EXISTS (SELECT 1 FROM o WHERE id = old.o) BEGIN UPDATE o SET total = s.t FROM (SELECT o AS k, sum(p) AS t FROM i GROUP BY o) AS s WHERE s.k = o.id AND o.id IN (old.o, new.o); INSERT INTO log(m) SELECT m FROM (WITH q(m) AS (SELECT old.p || '>' || new.p UNION ALL SELECT i.id FROM i WHERE i.o = new.o AND i.id <> new.id) SELECT * FROM q) ORDER BY 1; END",
        "CREATE TRIGGER id AFTER DELETE ON i BEGIN UPDATE o SET total = total - old.p, n = n - 1 WHERE id = old.o; DELETE FROM o WHERE n = 0 AND id = old.o; END",
        "INSERT INTO i(o, p) VALUES (1, 10), (1, 20), (2, 5), (9, 1)", "SELECT * FROM o ORDER BY id", "UPDATE i SET p = p + 1 WHERE o = 1", "UPDATE i SET o = 2 WHERE id = 1", "SELECT * FROM o ORDER BY id", READ_LOG,
        "DELETE FROM i WHERE o = 2", "SELECT * FROM o ORDER BY id",
      )));
});

describe("CREATE TRIGGER と DROP TRIGGER", () => {
  it("作れる形・作れない形と、sqlite_master の文面", () =>
    withEnv(9712, (env) =>
      env.same(
        "CREATE TABLE t(a)", "CREATE VIEW v AS SELECT * FROM t", "CREATE VIRTUAL TABLE f USING fts5(x)",
        "CREATE TRIGGER z AFTER INSERT ON nope BEGIN SELECT 1; END", "CREATE TRIGGER z AFTER INSERT ON sqlite_master BEGIN SELECT 1; END", "CREATE TRIGGER z AFTER INSERT ON f BEGIN SELECT 1; END",
        "CREATE TRIGGER sqlite_z AFTER INSERT ON t BEGIN SELECT 1; END", "CREATE TRIGGER t AFTER INSERT ON t BEGIN SELECT 1; END", "CREATE TRIGGER T AFTER INSERT ON t BEGIN SELECT 1; END",
        "CREATE TRIGGER IF NOT EXISTS T AFTER INSERT ON t BEGIN SELECT 1; END", "DROP TRIGGER nope", "DROP TRIGGER IF EXISTS nope",
        "create   trigger if not exists  main.q   after insert on   t begin select 1 ; /* c */ end  ", "SELECT type, name, tbl_name, rootpage, sql FROM sqlite_master WHERE type = 'trigger'",
        "CREATE TRIGGER z AFTER INSERT ON v BEGIN SELECT 1; END", "CREATE TRIGGER z BEFORE DELETE ON v BEGIN SELECT 1; END", "CREATE TRIGGER z INSTEAD OF INSERT ON t BEGIN SELECT 1; END",
        "CREATE TRIGGER z AFTER INSERT ON t BEGIN INSERT INTO t AS q VALUES (1); END", "CREATE TRIGGER z AFTER INSERT ON t BEGIN UPDATE t SET a = 1 LIMIT 1; END", "CREATE TRIGGER z AFTER INSERT ON t BEGIN DELETE FROM t ORDER BY a LIMIT 1; END",
        "CREATE TRIGGER z AFTER INSERT ON t BEGIN UPDATE t AS q SET a = 1; END", "CREATE TRIGGER z AFTER INSERT ON t BEGIN DELETE FROM t NOT INDEXED; END", "CREATE TRIGGER z AFTER INSERT ON t BEGIN INSERT INTO main.t VALUES (1); END",
        "CREATE TRIGGER z AFTER INSERT ON t BEGIN INSERT INTO t DEFAULT VALUES; END", "CREATE TRIGGER z AFTER INSERT ON t BEGIN INSERT INTO t VALUES (1) RETURNING a; END", "CREATE TRIGGER z AFTER INSERT ON t BEGIN WITH q AS (SELECT 1) INSERT INTO t SELECT * FROM q; END",
        "CREATE TRIGGER z AFTER INSERT ON t BEGIN INSERT INTO t VALUES (?); END", "CREATE TRIGGER z AFTER INSERT ON t WHEN ?1 BEGIN SELECT 1; END", "CREATE TRIGGER z AFTER INSERT ON t FOR EACH STATEMENT BEGIN SELECT 1; END",
        "SELECT RAISE(IGNORE)", "SELECT RAISE(ABORT, 'x') FROM t",
        "DROP TABLE t", "SELECT type, name FROM sqlite_master WHERE type = 'trigger' OR name = 'v' ORDER BY rowid", "DROP TRIGGER t",
      )));

  it("本体の名前は、書く文が引く", () =>
    withEnv(9713, (env) =>
      env.same(
        "CREATE TABLE t(a)",
        ...["INSERT INTO nope VALUES (new.a)", "SELECT old.a", "SELECT new.nope", "SELECT a", "UPDATE t SET nope = 1", "SELECT * FROM nope", "DELETE FROM sqlite_master"].flatMap((body) => [
          `CREATE TRIGGER z AFTER INSERT ON t BEGIN ${body}; END`, "INSERT INTO t VALUES (1)", "DELETE FROM t", "DROP TRIGGER z",
        ]),
        "CREATE TRIGGER z AFTER INSERT ON t WHEN old.a BEGIN SELECT 1; END", "INSERT INTO t VALUES (1)", "SELECT * FROM t",
      )));

  it("TEMP・FAIL・ROLLBACK は、作る文が断る", () =>
    withEnv(9714, async (env) => {
      await env.same("CREATE TABLE t(a)", "CREATE VIEW v AS SELECT a FROM t");
      await env.refused(/^unsupported: CREATE TEMP TRIGGER/, "CREATE TEMP TRIGGER z AFTER INSERT ON t BEGIN SELECT 1; END");
      await env.refused(/^unsupported: RAISE\(/, "CREATE TRIGGER z AFTER INSERT ON t BEGIN SELECT RAISE(FAIL, 'x'); END", "CREATE TRIGGER z AFTER INSERT ON t WHEN raise(rollback, 'x') BEGIN SELECT 1; END");
      await env.refused(/^unsupported: /, "CREATE TRIGGER z AFTER INSERT ON t BEGIN INSERT OR FAIL INTO t VALUES (1); END");
    }));
});

describe("ALTER TABLE と TRIGGER", () => {
  it("表と列の改名は、本体・WHEN・UPDATE OF の字句だけを書き換える", () =>
    withEnv(9715, (env) =>
      env.same(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a, b)", "CREATE TABLE log(n INTEGER PRIMARY KEY, a UNIQUE, m)",
        "CREATE TRIGGER x AFTER UPDATE OF a, \"b\" ON t WHEN new.a > old.a /* a */ BEGIN INSERT INTO log(a, m) VALUES (new.a, 'a') ON CONFLICT(a) DO UPDATE SET a = new.a + 100, m = log.a || old.a WHERE log.a = new.a; UPDATE t SET b = a WHERE t.a = new.a AND id = old.id; DELETE FROM log WHERE a IN (SELECT t.a FROM t WHERE t.b = -1); SELECT a FROM t x WHERE x.a = NEW.a; END",
        "INSERT INTO t VALUES (1, 1, 1), (2, 2, 2)", "UPDATE t SET a = a + 1", "SELECT * FROM log ORDER BY n",
        "ALTER TABLE t RENAME a TO zed", MASTER, "ALTER TABLE log RENAME COLUMN a TO \"q r\"", MASTER, "ALTER TABLE t RENAME TO t2", MASTER, "ALTER TABLE log RENAME TO [log 2]", MASTER,
        "UPDATE t2 SET zed = zed + 1", "SELECT * FROM [log 2] ORDER BY n", "SELECT * FROM t2 ORDER BY id",
        "ALTER TABLE t2 DROP COLUMN zed", "ALTER TABLE t2 DROP COLUMN b", "ALTER TABLE t2 ADD COLUMN extra DEFAULT 4", MASTER,
        "CREATE TRIGGER y AFTER UPDATE OF extra ON t2 BEGIN SELECT 1; END", "ALTER TABLE t2 DROP COLUMN extra", MASTER,
        "CREATE TRIGGER w AFTER INSERT ON t2 BEGIN INSERT INTO nope VALUES (1); END", "ALTER TABLE t2 RENAME b TO c", "ALTER TABLE t2 RENAME TO t3", "DROP TRIGGER w", "ALTER TABLE t2 RENAME b TO c",
      )));

  it("SQLite の表の作り直し: TRIGGER は表と一緒に消え、作り直せば動く", () =>
    withEnv(9716, (env) =>
      env.same(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a)", LOG, "CREATE TRIGGER z AFTER INSERT ON t BEGIN INSERT INTO log(m) VALUES (new.a); END", "INSERT INTO t VALUES (1, 'x')",
        "BEGIN", "CREATE TABLE new_t(id INTEGER PRIMARY KEY, a TEXT NOT NULL)", "INSERT INTO new_t SELECT * FROM t", "DROP TABLE t", "ALTER TABLE new_t RENAME TO t",
        "INSERT INTO t VALUES (2, 'y')", READ_LOG, "CREATE TRIGGER z AFTER INSERT ON t BEGIN INSERT INTO log(m) VALUES ('new ' || new.a); END", "INSERT INTO t VALUES (3, 'z')", "COMMIT",
        "INSERT INTO t VALUES (4, 'w')", READ_LOG, MASTER,
      )));
});
