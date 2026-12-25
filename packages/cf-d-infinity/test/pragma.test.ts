// PRAGMA の差分試験。答える PRAGMA は、文の形も表の形 (`pragma_table_info('t')`) も SQLite と列の名前・値・型まで一致させる。
// 受けるだけの PRAGMA は結果の形 (列と行の数) を SQLite に合わせ、黙って受けると誤解を招くものは形で断る。

import { describe, expect, it } from "vitest";
import { sqlInt } from "../src/value";
import { withEnv } from "./schema-env";
import { cluster, worker } from "./sim/ddl-workload";

const SETUP = [
  "CREATE TABLE users(id INTEGER PRIMARY KEY, email TEXT NOT NULL UNIQUE, age int DEFAULT -1, note varchar(10) DEFAULT 'it''s', at DEFAULT CURRENT_TIMESTAMP, r real default 1e3, e DEFAULT (1 + 2))",
  "CREATE TABLE h(a, b TEXT COLLATE NOCASE, c, PRIMARY KEY (b, a))",
  "CREATE TABLE w(k TEXT, b INT, c, d, PRIMARY KEY (k, b), UNIQUE (d)) WITHOUT ROWID",
  "CREATE INDEX users_age ON users(age DESC, email COLLATE NOCASE) WHERE age > 0",
  "CREATE UNIQUE INDEX h_c ON h(c)",
  "CREATE INDEX w_c ON w(c, b)",
];
const TABLES = ["users", "h", "w"];
const INDEXES = ["users_age", "h_c", "w_c", "sqlite_autoindex_users_1", "sqlite_autoindex_h_1", "sqlite_autoindex_w_1", "sqlite_autoindex_w_2", "w"];

describe("答える PRAGMA", () => {
  it("表と索引を引数に取る PRAGMA は、文でも表の形でも SQLite と同じ", () =>
    withEnv(9200, async (env) => {
      await env.same(...SETUP);
      const cases: string[] = [];
      for (const [pragmas, names] of [
        [["table_info", "table_xinfo", "index_list", "table_list", "foreign_key_list", "foreign_key_check"], [...TABLES, "USERS", "sqlite_master", "sqlite_schema"]],
        [["index_info", "index_xinfo"], [...INDEXES, "USERS_AGE"]],
      ] as const)
        for (const p of pragmas)
          for (const n of names) {
            cases.push(`PRAGMA ${p}(${n})`, `PRAGMA main.${p}('${n}')`, `PRAGMA ${p} = "${n}"`);
            cases.push(`SELECT rowid, * FROM pragma_${p}('${n}') ORDER BY 1`);
          }
      for (const p of ["table_info", "table_xinfo", "index_list", "index_info", "index_xinfo", "foreign_key_list", "table_list"])
        cases.push(`PRAGMA ${p}(nope)`, `SELECT * FROM pragma_${p}('nope')`);
      for (const p of ["table_info", "index_list", "foreign_key_list", "table_list", "foreign_key_check"])
        cases.push(`PRAGMA ${p}`, `SELECT * FROM pragma_${p}`, `SELECT * FROM pragma_${p}()`);
      await env.same(...cases.filter((c) => c !== "PRAGMA foreign_key_check(nope)"));
    }));

  it("表の形は、前の表の列を引数に取れて、LEFT JOIN・副問い合わせ・集約でも使える", () =>
    withEnv(9202, async (env) => {
      await env.same(...SETUP, "CREATE TABLE names(n TEXT, k INT)", "INSERT INTO names VALUES ('Users', 1), ('h', 2), ('nope', 3), (NULL, 4)");
      await env.same(
        "SELECT m.name, p.name, p.type, p.pk FROM sqlite_master m, pragma_table_info(m.name) p WHERE m.type = 'table' ORDER BY m.name, p.cid",
        "SELECT m.name AS t, p.* FROM sqlite_master AS m JOIN pragma_table_info(m.name) AS p ON p.pk > 0 ORDER BY 1, 2",
        "SELECT x.n, p.name FROM names x LEFT JOIN pragma_table_info(x.n) p ORDER BY x.k, p.cid",
        "SELECT x.n, p.name FROM names x LEFT JOIN pragma_table_info(x.n) p ON p.cid = 0 ORDER BY x.k",
        "SELECT x.k, (SELECT count(*) FROM pragma_table_info(x.n)) AS c FROM names x ORDER BY x.k",
        "SELECT x.k FROM names x WHERE EXISTS (SELECT 1 FROM pragma_table_info(x.n) WHERE name = 'email')",
        "SELECT i.name, c.name FROM pragma_index_list('users') i, pragma_index_info(i.name) c ORDER BY i.seq, c.seqno",
        "SELECT m.name, il.name, ii.name FROM sqlite_master m, pragma_index_list(m.name) il, pragma_index_info(il.name) ii WHERE m.type = 'table' ORDER BY 1, 2, ii.seqno",
        "SELECT p.name FROM names x JOIN sqlite_master m ON m.name = lower(x.n) JOIN pragma_table_info(m.name) p WHERE x.k = 1 ORDER BY p.cid",
        "SELECT group_concat(name, ',') FROM (SELECT name FROM pragma_table_info('users') ORDER BY cid)",
        "SELECT name FROM pragma_table_info('users', 'main') WHERE \"notnull\" = 1",
        "SELECT name FROM pragma_table_info('users', 'temp')",
        "SELECT name FROM pragma_table_info('users', 'ZZZ')",
        "SELECT pragma_table_info.name FROM main.pragma_table_info('h') ORDER BY cid",
        ["SELECT count(*) FROM pragma_table_info(?)", ["w"]],
        "SELECT * FROM pragma_table_info('a', 'main', 1)",
        "SELECT * FROM pragma_nope",
        "SELECT * FROM pragma_nope('x')",
        "SELECT user_version FROM pragma_user_version",
        "SELECT encoding FROM pragma_encoding",
        "SELECT seq, name FROM pragma_collation_list ORDER BY seq",
      );
    }));

  it("取引の中の PRAGMA は、その取引の DDL を見る", () =>
    withEnv(9204, async (env) => {
      await env.same(
        "CREATE TABLE a(x)", "BEGIN", "ALTER TABLE a ADD COLUMN y TEXT DEFAULT 'q'", "CREATE INDEX i ON a(y)",
        "PRAGMA table_info(a)", "PRAGMA index_list(a)", "SELECT * FROM pragma_index_info('i')", "PRAGMA user_version = 7", "PRAGMA user_version",
        "ROLLBACK", "PRAGMA table_info(a)", "PRAGMA index_list(a)", "PRAGMA user_version",
      );
    }));

  it("user_version と application_id は書けて残る", () =>
    withEnv(9206, async (env) => {
      for (const p of ["user_version", "application_id"])
        await env.same(`PRAGMA ${p}`, ...["12", "-3", "+4", "2147483647", "2147483648", "'17'", "abc", "0x10", "1.9"].flatMap((x) => [`PRAGMA ${p} = ${x}`, `PRAGMA ${p}`]), `PRAGMA ${p}(5)`, `PRAGMA main.${p}`);
    }));

  it("MetaDO を通しても、user_version と定義の文面は他の Worker から見え、取引の中の変更は ROLLBACK で消える", async () => {
    const { c } = cluster({});
    try {
      await c.run(
        (async () => {
          const a = worker(c);
          await a.run("CREATE TABLE  t(x UNIQUE)");
          await a.run("PRAGMA user_version = 41");
          for (const end of ["ROLLBACK", "COMMIT"]) {
            await a.run("BEGIN");
            await a.run("PRAGMA user_version = 42");
            await a.run("CREATE INDEX i ON t(x) ");
            expect((await a.run("SELECT user_version, (SELECT count(*) FROM sqlite_master) FROM pragma_user_version")).rows).toEqual([[sqlInt(42n), sqlInt(3n)]]);
            await a.run(end);
            const [version, objects] = end === "COMMIT" ? [42n, 3n] : [41n, 2n];
            for (const w of [a, worker(c)]) {
              expect((await w.run("PRAGMA user_version")).rows, end).toEqual([[sqlInt(version)]]);
              expect((await w.run("SELECT count(*) FROM sqlite_master")).rows, end).toEqual([[sqlInt(objects)]]);
            }
          }
        })(),
      );
    } finally {
      c.close();
    }
  });

  it("schema_version は DDL のたびに増え、書けない", () =>
    withEnv(9208, async (env) => {
      const read = async () => (await env.dinf("PRAGMA schema_version")).map((r) => Number((r.rows[0]![0] as { value: bigint }).value));
      const before = await read();
      await env.dinf("CREATE TABLE a(x)");
      (await read()).forEach((after, i) => expect(after).toBeGreaterThan(before[i]!));
      await env.refused(/PRAGMA schema_version/, "PRAGMA schema_version = 5");
    }));
});

describe("受けるだけの PRAGMA", () => {
  it("結果の列の名前と行の数は SQLite と同じ", () =>
    withEnv(9210, async (env) => {
      const failures: string[] = [];
      for (const sql of [
        "optimize", "optimize(0x10002)", "optimize = 1", "analysis_limit", "analysis_limit = 400", "synchronous", "synchronous = NORMAL", "synchronous = 1",
        "busy_timeout", "busy_timeout = 5000", "busy_timeout(100)", "cache_size", "cache_size = -20000", "temp_store", "temp_store = MEMORY",
        "page_size", "page_size = 8192", "auto_vacuum", "auto_vacuum = INCREMENTAL", "incremental_vacuum(10)", "incremental_vacuum", "journal_mode", "journal_mode = WAL", "journal_mode = DELETE",
        "journal_size_limit", "journal_size_limit = 1000", "wal_autocheckpoint = 100", "wal_checkpoint", "wal_checkpoint(TRUNCATE)", "locking_mode", "locking_mode = NORMAL",
        "read_uncommitted", "read_uncommitted = 1", "secure_delete", "secure_delete = 1", "recursive_triggers", "recursive_triggers = OFF", "trusted_schema", "trusted_schema = OFF", "cell_size_check", "fullfsync = 1",
        "checkpoint_fullfsync", "automatic_index", "automatic_index = off", "foreign_keys = ON", "defer_foreign_keys = ON", "encoding", "encoding = 'UTF-8'", "collation_list", "shrink_memory",
        "case_sensitive_like = OFF", "ignore_check_constraints", "legacy_alter_table = 0", "query_only", "query_only = false", "reverse_unordered_selects = no", "writable_schema",
      ].map((p) => `PRAGMA ${p}`)) {
        const expected = env.oracle.run(sql);
        for (const actual of await env.dinf(sql)) {
          const [e, a] = [expected, actual].map((r) => `${r.columns.join()} x${r.rows.length}`);
          if (e !== a) failures.push(`${sql}: ${a} (sqlite: ${e})`);
        }
      }
      expect(failures).toEqual([]);
    }));

  it("黙って受けると誤解を招くものは断る", () =>
    withEnv(9212, async (env) => {
      await env.refused(
        /PRAGMA/,
        ...["integrity_check", "integrity_check(1)", "quick_check", "page_count", "freelist_count", "nope", "nope = 1", "data_version", "compile_options"].map((p) => `PRAGMA ${p}`),
        ...["query_only = ON", "recursive_triggers = ON", "case_sensitive_like = 1", "ignore_check_constraints = ON", "legacy_alter_table = ON", "reverse_unordered_selects = 1", "writable_schema = ON"].map((p) => `PRAGMA ${p}`),
        ...["locking_mode = EXCLUSIVE", "encoding = 'UTF-16'", "foreign_keys = maybe"].map((p) => `PRAGMA ${p}`),
      );
    }));
});
