// SQL・ORM 互換の仕上げ (Workstream 3-C2) の差分試験。全て node:sqlite (SQLite 3) を正解とする。
//
// 1. 引数の番号: `?` は文面の順で「それまでの最大 + 1」、`?NNN` はその番号、`:a`・`@a`・`$a` は初出で「最大 + 1」。
//    束縛の順 (FROM・WHERE が SELECT の列より先) に依らない。入口 (D1・Hrana) を通さず SqlEngine を直に叩く
//    (入口の書き換えが、この欠陥を隠していた)。
// 2. 別名のない結果列の名前: 列の参照 (括弧の中も) は宣言の名前、rowid の別名は INTEGER PRIMARY KEY の名前か "rowid"、
//    それ以外は式の文面 (前後の空白を除き、中の空白と注釈は残す)。RETURNING も同じ規則。
// 3. ORM が使う PRAGMA: table_info・index_list・index_info を列の名前と値の型まで一致させる。foreign_keys と
//    defer_foreign_keys は D∞ が外部キーを持たないので常に 0 を返し、代入は何もしない。ほかの PRAGMA は形で断る。

import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "vitest";
import { SqlError, UnsupportedError } from "../src/errors";
import { SqlEngine } from "../src/exec/engine";
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import { SqliteOracle, compareStrictResults, type OracleResult } from "./oracle/sqlite-oracle";
import { InMemTxnClient, buildRandomRegionSpans } from "./sim/inmem-txn";

type P = number | string | null;
const v = (x: P): SqlValue => (x === null ? null : typeof x === "number" ? sqlInt(BigInt(x)) : sqlText(x));
const vs = (xs: readonly P[]) => xs.map(v);

/** node:sqlite と、4 Region に散らした SqlEngine 2 つ (最適化なし・あり) を同じ文で動かす。 */
class Env {
  readonly oracle = new SqliteOracle();
  readonly engines: readonly (readonly [string, SqlEngine])[];
  constructor(seed: number) {
    this.engines = [
      ["off", new SqlEngine(new InMemTxnClient({ regionSpans: buildRandomRegionSpans(seed, 4), maxBatchRows: 3 }), { disableOptimizations: true })],
      ["on", new SqlEngine(new InMemTxnClient({ regionSpans: buildRandomRegionSpans(seed + 1, 4), maxBatchRows: 3 }))],
    ];
  }
  async exec(sql: string): Promise<void> {
    this.oracle.run(sql);
    for (const [, e] of this.engines) await e.run(sql);
  }
  /** 3 者の結果 (列の名前を含む) を比べ、食い違いを文字列で返す。一致なら null。 */
  async diff(sql: string, params: readonly SqlValue[] = []): Promise<string | null> {
    let expected: OracleResult;
    try {
      expected = this.oracle.run(sql, params);
    } catch (e) {
      return `${sql}\n    [sqlite] error: ${(e as Error).message}`;
    }
    const sortMode = /ORDER BY[^)]*$/i.test(sql) ? "nosort" : "rowsort";
    const out: string[] = [];
    for (const [label, engine] of this.engines) {
      let actual: OracleResult;
      try {
        actual = await engine.run(sql, params);
      } catch (e) {
        out.push(`[${label}] error: ${(e as Error).message}`);
        continue;
      }
      const cmp = compareStrictResults(expected, actual, { sortMode, checkColumnNames: true });
      if (!cmp.ok) out.push(`[${label}] ${cmp.diff}`);
    }
    return out.length === 0 ? null : `${sql}\n    ${out.join("\n    ")}`;
  }
  close(): void {
    this.oracle.close();
  }
}

async function diffAll(env: Env, cases: readonly (readonly [string, readonly P[]] | string)[]): Promise<string[]> {
  const failures: string[] = [];
  for (const c of cases) {
    const [sql, params] = typeof c === "string" ? [c, []] : c;
    const d = await env.diff(sql, vs(params));
    if (d) failures.push(d);
  }
  return failures;
}

describe("引数の番号は文面の順 (SqlEngine を直に)", () => {
  const SETUP = [
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b TEXT)",
    "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'x'), (4, 40, 'z'), (5, 50, 'y')",
  ];
  const TABLE = "SELECT id, a, b FROM t ORDER BY id";

  it("SELECT の列・FROM の副問い合わせ・WHERE・GROUP BY / HAVING・ORDER BY・LIMIT / OFFSET の `?`", async () => {
    const env = new Env(301);
    try {
      for (const s of SETUP) await env.exec(s);
      const failures = await diffAll(env, [
        ["SELECT ? AS p, b FROM t WHERE a > ? ORDER BY id", ["P", 15]],
        ["SELECT ?, x FROM (SELECT ? AS x) WHERE ? ORDER BY ? LIMIT ? OFFSET ?", ["s1", "s2", 1, 1, 5, 0]],
        ["SELECT id FROM t WHERE a BETWEEN ? AND ? AND b = ? ORDER BY id", [15, 45, "x"]],
        ["SELECT CASE ? WHEN 1 THEN ? ELSE ? END AS c, id FROM t WHERE id = ?", [1, "one", "other", 2]],
        ["SELECT ? AS k, b, count(*) AS n FROM t GROUP BY b HAVING count(*) >= ? ORDER BY n DESC, b LIMIT ?", ["K", 2, 5]],
        ["SELECT ?, (SELECT ?), id FROM t WHERE id IN (SELECT id FROM t WHERE a > ?) ORDER BY id", ["a", "b", 25]],
        ["WITH c AS (SELECT ? AS x) SELECT x, ? FROM c", [1, 2]],
        ["SELECT ?, t.id FROM t JOIN t AS u ON u.id = t.id + ? WHERE t.id < ? ORDER BY t.id", ["j", 1, 4]],
        ["SELECT id FROM t ORDER BY id LIMIT ?, ?", [1, 2]],
        ["SELECT id, ? FROM t ORDER BY id LIMIT ? OFFSET ?", ["v", 2, 1]],
        ["SELECT b, ? || max(a) FROM t WHERE a < ? GROUP BY b ORDER BY b", ["m", 45]],
        ["SELECT ? FROM t WHERE EXISTS (SELECT 1 FROM t AS u WHERE u.a = t.a + ?) ORDER BY id", ["e", 10]],
      ]);
      expect(failures).toEqual([]);
    } finally {
      env.close();
    }
  });

  it("UPDATE・UPSERT・DELETE と RETURNING の `?`", async () => {
    const env = new Env(302);
    try {
      for (const s of SETUP) await env.exec(s);
      const failures: string[] = [];
      for (const [sql, params] of [
        ["UPDATE t SET a = ? WHERE id = ?", [100, 2]],
        ["UPDATE t SET a = a + ?, b = ? WHERE b = ? RETURNING id, a, ?", [1, "w", "x", "r"]],
        ["INSERT INTO t (id, a, b) VALUES (?, ?, ?) ON CONFLICT (id) DO UPDATE SET a = ? WHERE b = ?", [3, 0, "q", 333, "w"]],
        ["INSERT INTO t (id, a, b) VALUES (?, ?, ?) ON CONFLICT (id) DO UPDATE SET b = ? RETURNING ?, id", [9, 90, "n", "m", "ret"]],
        ["INSERT INTO t (id, a, b) VALUES (?, ?, ?) ON CONFLICT (id) DO UPDATE SET b = ? RETURNING ?, id", [9, 91, "n", "m", "ret"]],
        ["DELETE FROM t WHERE a > ? AND b <> ? RETURNING ?, id", [45, "y", "d"]],
      ] as const) {
        const d = await env.diff(sql, vs(params));
        if (d) failures.push(d);
        const t = await env.diff(TABLE);
        if (t) failures.push(`after ${sql}: ${t}`);
      }
      expect(failures).toEqual([]);
    } finally {
      env.close();
    }
  });

  it("1 つの文面に複数の文があれば、文ごとに 1 から数えて、引数を前から切り分ける", async () => {
    const env = new Env(303);
    try {
      for (const s of SETUP) await env.exec(s);
      // node:sqlite は文を 1 つずつ準備する。SqlEngine.execute は文ごとの最大の番号で引数を切り分ける。
      env.oracle.run("UPDATE t SET b = ? WHERE a > ?", vs(["u", 25]));
      env.oracle.run("INSERT INTO t (id, a, b) VALUES (?, ?, ?)", vs([20, 1, "p"]));
      for (const [, e] of env.engines)
        await e.execute("UPDATE t SET b = ? WHERE a > ?; INSERT INTO t (id, a, b) VALUES (?, ?, ?)", vs(["u", 25, 20, 1, "p"]));
      expect(await env.diff(TABLE)).toBeNull();
    } finally {
      env.close();
    }
  });

  it("`?NNN`・`:a`・`@a`・`$a` が混ざっても SQLite と同じ番号になる", async () => {
    // node:sqlite は位置で渡した値を名前のある引数 (`?NNN` を含む) に束縛しないので、番号は SQLite の規則から書く。
    const env = new Env(304);
    try {
      for (const [, e] of env.engines) {
        const params = vs([1, 2, 3, 4, 5, 6, 7, 8]);
        // ? → 1、:a → 2、?5 → 5、? → 6、:a → 2、@b → 7、$c → 8
        expect((await e.run("SELECT ?, :a, ?5, ?, :a, @b, $c", params)).rows).toEqual([vs([1, 2, 5, 6, 2, 7, 8])]);
        // ?1 → 1、? → 2、? → 3、?2 → 2
        expect((await e.run("SELECT ?1 + ?, ?, ?2", vs([10, 2, 7]))).rows).toEqual([vs([12, 7, 2])]);
        // 副問い合わせと FROM の中の名前つき引数も、文面で先に出た方が小さい番号を取る。
        expect((await e.run("SELECT :x, y FROM (SELECT :y AS y) WHERE :x IS NOT NULL", vs(["X", "Y"]))).rows).toEqual([vs(["X", "Y"])]);
        await expect(e.run("SELECT ?0")).rejects.toBeInstanceOf(SqlError);
        await expect(e.run("SELECT ?10001")).rejects.toBeInstanceOf(SqlError);
      }
    } finally {
      env.close();
    }
  });
});

describe("別名のない結果列の名前は SQLite と同じ", () => {
  it("式は文面のまま、列の参照は宣言の名前、rowid の別名は INTEGER PRIMARY KEY の名前", async () => {
    const env = new Env(311);
    try {
      await env.exec("CREATE TABLE n (Id INTEGER PRIMARY KEY, Name TEXT, v REAL, a INTEGER, b INTEGER)");
      await env.exec("CREATE TABLE h (x, y)");
      await env.exec("INSERT INTO n VALUES (1, 'p', 1.5, 1, 2), (2, 'q', 2.5, 3, 4), (3, 'p', NULL, 5, NULL)");
      await env.exec("INSERT INTO h VALUES (1, 2), (3, 4)");
      const failures = await diffAll(env, [
        // 集約の中の裸の列はどの行の値でもよいので、1 行に絞る。
        "SELECT count(*), sum(v), a + b, upper(name) FROM n WHERE Id = 1",
        'SELECT   a  +  b   , (a), (a+b), name, NAME, n.name, "name" FROM n ORDER BY Id',
        "SELECT rowid, ROWID, _rowid_, oid FROM n ORDER BY 1",
        "SELECT rowid, ROWID, _rowid_, oid, h.rowid FROM h ORDER BY 1",
        "SELECT a /* c */ + b FROM n ORDER BY Id",
        "SELECT a+b-- c\n FROM n ORDER BY Id",
        "SELECT 1, 'a', NULL, x'00', 1.50, -1, - 1, +a FROM n ORDER BY Id",
        "SELECT a COLLATE nocase, CAST(a AS TEXT), * FROM n ORDER BY Id",
        "SELECT * FROM (SELECT a+1, b FROM n) ORDER BY 1",
        "SELECT q.* FROM (SELECT a+1, b FROM n) q ORDER BY 1",
        "SELECT a+1 FROM n UNION SELECT b FROM n ORDER BY 1",
        "WITH c AS (SELECT a+1 FROM n) SELECT * FROM c ORDER BY 1",
        "SELECT (SELECT 1), EXISTS(SELECT 1), a IN (1,2), CASE WHEN a THEN 1 END FROM n ORDER BY Id",
        "SELECT count(DISTINCT a), max(name) FROM n",
        "SELECT row_number() OVER (ORDER BY a) FROM n ORDER BY 1",
        "SELECT\n a\n+\nb\n FROM n ORDER BY Id",
        'SELECT [a], `b`, "Name" FROM n ORDER BY Id',
        "SELECT NAME FROM n GROUP BY name ORDER BY 1",
        "SELECT n.NAME, N.name FROM n ORDER BY Id",
        "SELECT Id+0, ID FROM n ORDER BY 1",
        "SELECT * FROM (SELECT 1+1)",
        "SELECT q.b FROM (SELECT 1 AS B) AS q",
        "SELECT X FROM (SELECT a+1 AS x FROM n) ORDER BY 1",
        "SELECT ?, ?1, :x, @y, $z",
        "SELECT EXISTS (SELECT 1) FROM n ORDER BY Id",
        "SELECT max(a), b FROM n GROUP BY b ORDER BY 2",
      ]);
      expect(failures).toEqual([]);
    } finally {
      env.close();
    }
  });

  it("RETURNING の列の名前も同じ規則", async () => {
    const env = new Env(312);
    try {
      await env.exec("CREATE TABLE n (Id INTEGER PRIMARY KEY, Name TEXT, a INTEGER, b INTEGER)");
      const failures = await diffAll(env, [
        "INSERT INTO n (Id, Name, a, b) VALUES (100, 'r', 1, 2) RETURNING a+b, NAME, *",
        "UPDATE n SET a = a WHERE Id = 100 RETURNING  a + 1 , rowid, (Name)",
        "DELETE FROM n WHERE Id = 100 RETURNING upper(name), oid",
      ]);
      expect(failures).toEqual([]);
    } finally {
      env.close();
    }
  });
});

describe("ORM が使う PRAGMA", () => {
  // Drizzle が書く形の DDL (小文字の型、引用した名前、表制約、WITHOUT ROWID、ADD COLUMN、DROP INDEX)。
  const DDL = [
    `CREATE TABLE "users" ("id" integer PRIMARY KEY NOT NULL, "email" text NOT NULL, "name" text DEFAULT 'it''s',
      "score" real DEFAULT 1.5, "age" integer DEFAULT 0, "neg" integer DEFAULT -3, "bio" Text, "price" decimal(10,2),
      "flag" numeric, "tag" varchar( 20 ))`,
    `CREATE UNIQUE INDEX "users_email_unique" ON "users" ("email")`,
    `CREATE INDEX "users_name_age_idx" ON "users" ("name", "age" DESC)`,
    `CREATE TABLE "posts" ("id" text PRIMARY KEY, "author" integer NOT NULL, "title" text UNIQUE, "slug" text, UNIQUE("author", "slug"))`,
    `CREATE INDEX "posts_author_idx" ON "posts" ("author")`,
    `CREATE TABLE "tags" ("k" integer, "v" text, PRIMARY KEY("v", "k"))`,
    `CREATE TABLE "kv" ("a" UNIQUE, "k" text PRIMARY KEY, "b" UNIQUE) WITHOUT ROWID`,
    `CREATE TABLE "w3" ("k" integer PRIMARY KEY, "u" UNIQUE, "v" UNIQUE) WITHOUT ROWID`,
    `CREATE TABLE "plain" ("x", "y" blob, "w" INT)`,
    `ALTER TABLE "plain" ADD COLUMN "z" integer DEFAULT 7`,
    `CREATE INDEX "plain_zy" ON "plain" ("z", "y")`,
    `CREATE INDEX "gone" ON "plain" ("w")`,
    `DROP INDEX "gone"`,
  ];

  it("table_info・index_list・index_info が node:sqlite と列の名前・値・型まで一致する", async () => {
    const env = new Env(321);
    try {
      for (const s of DDL) await env.exec(s);
      const failures = await diffAll(env, [
        "PRAGMA table_info(users)",
        "PRAGMA table_info('posts')",
        'PRAGMA table_info("tags")',
        "PRAGMA table_info(kv)",
        "PRAGMA table_info(w3)",
        "PRAGMA table_info(plain)",
        "PRAGMA TABLE_INFO(USERS)",
        "PRAGMA main.table_info(users)",
        "PRAGMA table_info = users",
        "PRAGMA table_info(nosuch)",
        "PRAGMA table_info",
        "PRAGMA index_list(users)",
        "PRAGMA index_list(posts)",
        "PRAGMA index_list(tags)",
        "PRAGMA index_list(kv)",
        "PRAGMA index_list(w3)",
        "PRAGMA index_list(plain)",
        "PRAGMA index_list(nosuch)",
        "PRAGMA index_info(users_name_age_idx)",
        "PRAGMA index_info(users_email_unique)",
        "PRAGMA index_info(sqlite_autoindex_posts_1)",
        "PRAGMA index_info(sqlite_autoindex_posts_2)",
        "PRAGMA index_info(sqlite_autoindex_posts_3)",
        "PRAGMA index_info(sqlite_autoindex_tags_1)",
        "PRAGMA index_info(sqlite_autoindex_kv_2)",
        "PRAGMA index_info(sqlite_autoindex_w3_3)",
        "PRAGMA index_info(plain_zy)",
        "PRAGMA index_info(kv)",
        "PRAGMA index_info(users)",
        "PRAGMA index_info(gone)",
        "PRAGMA index_info(nosuch)",
      ]);
      expect(failures).toEqual([]);
    } finally {
      env.close();
    }
  });

  it("DDL の後の PRAGMA は新しいカタログを読み、取引の中でも読める", async () => {
    const env = new Env(322);
    try {
      await env.exec("CREATE TABLE a (x INTEGER)");
      expect(await env.diff("PRAGMA table_info(a)")).toBeNull();
      await env.exec("ALTER TABLE a ADD COLUMN y text DEFAULT 'd'");
      await env.exec("CREATE INDEX a_y ON a (y)");
      expect(await env.diff("PRAGMA table_info(a)")).toBeNull();
      expect(await env.diff("PRAGMA index_list(a)")).toBeNull();
      for (const [, e] of env.engines) {
        await e.run("BEGIN");
        expect((await e.run("PRAGMA index_info(a_y)")).rows).toEqual([[sqlInt(0n), sqlInt(1n), sqlText("y")]]);
        await e.run("COMMIT");
      }
    } finally {
      env.close();
    }
  });

  it("foreign_keys は 0 を返し、foreign_keys・defer_foreign_keys の代入は何もしない (drizzle-kit の移行の形)", async () => {
    const plain = new DatabaseSync(":memory:", { enableForeignKeyConstraints: false });
    const env = new Env(323);
    try {
      const fk = plain.prepare("PRAGMA foreign_keys");
      expect(fk.columns().map((c) => c.name)).toEqual(["foreign_keys"]);
      for (const [, e] of env.engines) {
        expect(await e.run("PRAGMA foreign_keys")).toEqual({ columns: ["foreign_keys"], rows: [[sqlInt(0n)]] });
        expect(await e.run("PRAGMA defer_foreign_keys")).toEqual({ columns: ["defer_foreign_keys"], rows: [[sqlInt(0n)]] });
        for (const sql of [
          "PRAGMA foreign_keys = OFF",
          "PRAGMA foreign_keys=ON",
          "PRAGMA foreign_keys = 0",
          "PRAGMA foreign_keys = 1",
          "PRAGMA foreign_keys = true",
          "PRAGMA defer_foreign_keys = ON",
          "PRAGMA defer_foreign_keys = off",
          // SQLite は `PRAGMA x(値)` を `PRAGMA x = 値` と同じに読む。
          "PRAGMA foreign_keys(1)",
          "PRAGMA main.foreign_keys = 'off'",
        ])
          expect(await e.run(sql)).toEqual({ columns: [], rows: [] });
        // drizzle-kit が表を作り直す移行は PRAGMA foreign_keys=OFF; ...; PRAGMA foreign_keys=ON; で囲む。
        await e.execute(
          "PRAGMA foreign_keys=OFF;\nCREATE TABLE m (id integer PRIMARY KEY, v text);\nINSERT INTO m VALUES (1, 'a');\nPRAGMA foreign_keys=ON;",
        );
        expect((await e.run("SELECT v FROM m")).rows).toEqual([[sqlText("a")]]);
      }
    } finally {
      plain.close();
      env.close();
    }
  });

  it("ほかの PRAGMA と、引数の形の誤りは、どの配置でも同じく形で断る", async () => {
    const env = new Env(324);
    try {
      for (const [, e] of env.engines) {
        for (const sql of [
          "PRAGMA journal_mode",
          "PRAGMA journal_mode = WAL",
          "PRAGMA table_xinfo(t)",
          "PRAGMA user_version = 3",
          "PRAGMA foreign_key_list(t)",
          "PRAGMA foreign_keys = maybe",
          "PRAGMA defer_foreign_keys = 'x'",
        ])
          await expect(e.run(sql), sql).rejects.toBeInstanceOf(UnsupportedError);
        await expect(e.run("PRAGMA other.table_info(t)")).rejects.toThrow(/unknown database other/);
      }
    } finally {
      env.close();
    }
  });
});
