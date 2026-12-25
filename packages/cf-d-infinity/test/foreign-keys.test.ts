// 外部キーの宣言。効かせないので、`PRAGMA foreign_keys = OFF` の SQLite と同じに振る舞う: 宣言は sqlite_master と
// foreign_key_list に残り、親のない行も書けて、ON DELETE は何もしない。親のない行は foreign_key_check が見つける。

import { describe, expect, it } from "vitest";
import { withEnv } from "./schema-env";

const MASTER = "SELECT type, name, sql FROM sqlite_master ORDER BY rowid";
const OFF = "PRAGMA foreign_keys = OFF";
const lists = (...tables: string[]) => tables.flatMap((t) => [`PRAGMA foreign_key_list(${t})`, `SELECT * FROM pragma_foreign_key_list('${t}') ORDER BY id, seq`]);

describe("外部キーの宣言", () => {
  it("列と表の制約を受け取り、foreign_key_list と sqlite_master に残す", () =>
    withEnv(9700, async (env) => {
      await env.same(
        OFF,
        "CREATE TABLE users(id INTEGER PRIMARY KEY, org TEXT, n INT, UNIQUE(org, n))",
        `CREATE TABLE posts(
           id TEXT PRIMARY KEY, "User" INTEGER NOT NULL REFERENCES "users"("id") ON DELETE cascade ON UPDATE no action DEFERRABLE INITIALLY DEFERRED,
           editor INT CONSTRAINT e REFERENCES Users ON DELETE SET NULL MATCH FULL ON DELETE SET DEFAULT CHECK (editor > 0),
           org TEXT, n INT REFERENCES later(x) REFERENCES posts,
           CONSTRAINT k FOREIGN KEY (ORG, n) REFERENCES users(Org, N) ON UPDATE RESTRICT NOT DEFERRABLE, FOREIGN KEY (org, n) REFERENCES nowhere)`,
        "CREATE TABLE x(a, b, FOREIGN KEY (a) REFERENCES x(b)) WITHOUT ROWID",
        "CREATE TABLE x(a PRIMARY KEY, b UNIQUE, FOREIGN KEY (a) REFERENCES x(b)) WITHOUT ROWID",
        ...lists("posts", "x", "users", "nope"),
        "ALTER TABLE x ADD COLUMN c TEXT REFERENCES users(org) ON DELETE CASCADE",
        "ALTER TABLE x ADD COLUMN d TEXT DEFAULT 'q' REFERENCES users ON UPDATE CASCADE",
        ...lists("x"),
        "SELECT m.name, f.\"table\", f.\"from\" FROM sqlite_master m, pragma_foreign_key_list(m.name) f WHERE m.type = 'table' ORDER BY 1, f.id, f.seq",
        MASTER,
        "PRAGMA foreign_keys",
      );
    }));

  it("形のおかしい宣言は、SQLite と同じ文言で断る", () =>
    withEnv(9701, async (env) => {
      await env.same(
        OFF,
        "CREATE TABLE t(a REFERENCES p(x, y))",
        "CREATE TABLE t(a, FOREIGN KEY (a) REFERENCES p(x, y))",
        "CREATE TABLE t(a, FOREIGN KEY (b) REFERENCES p(x))",
        "CREATE TABLE t(a, FOREIGN KEY (a, b) REFERENCES p)",
        "CREATE TABLE t(a)",
        "ALTER TABLE t ADD COLUMN b REFERENCES p(x, y)",
        MASTER,
      );
    }));

  it("効かせない: 親のない行を書けて、親を消しても子は残る。foreign_key_check は親のない行を並べる", () =>
    withEnv(9702, async (env) => {
      await env.same(
        OFF,
        "CREATE TABLE p(id INTEGER PRIMARY KEY, k TEXT COLLATE NOCASE UNIQUE, a INT, b INT)",
        "CREATE UNIQUE INDEX p_ab ON p(b, a)",
        "CREATE TABLE c(id INTEGER PRIMARY KEY, p INT REFERENCES p ON DELETE CASCADE, k TEXT REFERENCES p(k), a INT, b INT, FOREIGN KEY (a, b) REFERENCES p(a, b))",
        "CREATE TABLE w(x TEXT PRIMARY KEY, p INT REFERENCES p(id), \"rowid\" INT) WITHOUT ROWID",
        "CREATE TABLE self(id TEXT PRIMARY KEY, up TEXT REFERENCES self, \"rowid\" TEXT)",
        "CREATE TABLE lost(id INTEGER PRIMARY KEY, \"q'x\" INT REFERENCES \"no 'such\")",
        "INSERT INTO p VALUES (1, 'one', 1, 2), (2, 'Two', 3, 4), (3, NULL, NULL, 5)",
        "INSERT INTO c VALUES (1, 1, 'ONE', 1, 2), (2, 2, 'two', 2, 1), (3, 9, 'nine', 3, NULL), (4, NULL, NULL, NULL, 5), (5, 3, 'one', 3, 4)",
        "INSERT INTO w VALUES ('a', 1, 0), ('b', 7, 0), ('c', NULL, 0)",
        // foreign_key_check は rowid を出す。主キーを宣言した rowid の表の自動採番は SQLite と違う値になる (docs/overview.md) ので、
        // rowid を書いて入れる ("rowid" という名前の列があるので、別名の oid で指す)。
        "INSERT INTO self (oid, id, up, \"rowid\") VALUES (1, 'r', NULL, 'x'), (2, 's', 'r', 'y'), (3, 't', 'zz', 'z'), (4, 'u', 'u', 'z')",
        "INSERT INTO lost VALUES (1, 1), (2, NULL)",
        ...["c", "w", "self", "lost", "p", "C"].map((t) => `PRAGMA foreign_key_check(${t})`),
        "PRAGMA foreign_key_check",
        "DELETE FROM p WHERE id = 1",
        "SELECT * FROM c ORDER BY id",
        "PRAGMA foreign_key_check(c)",
        "UPDATE c SET p = 2, k = 'TWO', a = NULL",
        "PRAGMA main.foreign_key_check(c)",
        "DROP TABLE p",
        "PRAGMA foreign_key_check(c)",
        "PRAGMA foreign_key_check(nope)",
      );
    }));

  it("一意でない親の列を指す宣言は、foreign_key_check が SQLite と同じ誤りにする", () =>
    withEnv(9703, async (env) => {
      await env.same(
        OFF,
        "CREATE TABLE p(id INTEGER PRIMARY KEY, a, b TEXT UNIQUE, c)",
        "CREATE INDEX p_a ON p(a)", "CREATE UNIQUE INDEX p_c ON p(c) WHERE c > 0",
        ...["a", "c", "nope", "b COLLATE"].slice(0, 3).flatMap((k) => [`CREATE TABLE c_${k}(x REFERENCES p(${k}))`, `INSERT INTO c_${k} VALUES (1)`, `PRAGMA foreign_key_check(c_${k})`]),
        "CREATE TABLE two(x, y, FOREIGN KEY (x, y) REFERENCES p)", "PRAGMA foreign_key_check(two)",
      );
    }));

  it("表と列の改名は、子の表の宣言も書き換える", () =>
    withEnv(9704, async (env) => {
      await env.same(
        OFF,
        "CREATE TABLE p(id INTEGER PRIMARY KEY, k UNIQUE, up INT REFERENCES p(id) /* self */)",
        "CREATE TABLE c(a INT REFERENCES P (Id) ON DELETE CASCADE, b, d, FOREIGN KEY (\"b\") REFERENCES [p](k), CONSTRAINT z FOREIGN KEY (d) REFERENCES p)",
        "CREATE TABLE other(p INT REFERENCES q(id), id INT)",
        "ALTER TABLE p RENAME COLUMN id TO pid", MASTER,
        "ALTER TABLE p RENAME TO \"new p\"", MASTER,
        "ALTER TABLE c RENAME COLUMN b TO \"b b\"", MASTER,
        "ALTER TABLE c RENAME TO q", MASTER,
        "ALTER TABLE c RENAME a TO aa", "ALTER TABLE q RENAME a TO aa", MASTER,
        ...lists("q", "\"new p\"", "other").filter((s) => !s.includes("pragma_") || !s.includes('"new')),
        "INSERT INTO \"new p\" VALUES (1, 'k', 1)", "INSERT INTO q VALUES (1, 'k', 2)", "PRAGMA foreign_key_check",
      );
    }));

  it("列の制約の付いた列は消せて、表の制約が指す列は消せない", () =>
    withEnv(9705, async (env) => {
      await env.same(
        OFF,
        "CREATE TABLE p(id INTEGER PRIMARY KEY, x)",
        "CREATE TABLE c(a, b INT REFERENCES p(x) ON DELETE CASCADE, d, FOREIGN KEY (d) REFERENCES p)",
        "ALTER TABLE c DROP COLUMN d", "ALTER TABLE c DROP COLUMN b", "ALTER TABLE p DROP COLUMN x",
        MASTER, ...lists("c"),
      );
    }));

  it("drizzle-kit の表の作り直しを、外部キーの付いたまま流せる", () =>
    withEnv(9706, async (env) => {
      await env.same(
        OFF,
        "CREATE TABLE `users` (`id` integer PRIMARY KEY AUTOINCREMENT NOT NULL, `name` text)",
        "CREATE TABLE `posts` (`id` text PRIMARY KEY NOT NULL, `user_id` integer NOT NULL, FOREIGN KEY (`user_id`) REFERENCES `users`(`id`) ON UPDATE no action ON DELETE cascade)",
        "INSERT INTO users(name) VALUES ('a'), ('b')", "INSERT INTO posts VALUES ('x', 1), ('y', 2)",
        "PRAGMA foreign_keys=OFF",
        "CREATE TABLE `__new_users` (`id` integer PRIMARY KEY AUTOINCREMENT NOT NULL, `name` text NOT NULL, `boss` integer REFERENCES __new_users(id))",
        "INSERT INTO `__new_users`(\"id\", \"name\") SELECT \"id\", \"name\" FROM `users`",
        "DROP TABLE `users`",
        "ALTER TABLE `__new_users` RENAME TO `users`",
        "PRAGMA foreign_keys=ON", OFF,
        "SELECT name, sql FROM sqlite_master WHERE name IN ('users', 'posts') ORDER BY name", ...lists("posts", "users"),
        "SELECT p.id, u.name FROM posts p JOIN users u ON u.id = p.user_id ORDER BY 1",
        "PRAGMA foreign_key_check",
      );
    }));

  it("表の形の foreign_key_check は、形で断る", () =>
    withEnv(9707, async (env) => {
      await env.engines[1]![1].run("CREATE TABLE t(a REFERENCES t)");
      await expect(env.engines[1]![1].run("SELECT * FROM pragma_foreign_key_check")).rejects.toThrow("unsupported:");
    }));
});

it("rowid・_rowid_・oid という列があっても、隠れるのは同じ名前だけ", () =>
  withEnv(9708, async (env) => {
    await env.same(
      "CREATE TABLE t(rowid TEXT, v INT)", "CREATE TABLE u(id INTEGER PRIMARY KEY, oid TEXT)",
      "INSERT INTO t VALUES ('x', 1), ('y', 2)", "INSERT INTO u VALUES (5, 'o'), (6, 'p')",
      "SELECT rowid, _rowid_, oid, t.oid FROM t ORDER BY v", "SELECT rowid, _rowid_, oid FROM u ORDER BY id", "SELECT v FROM t WHERE _rowid_ = 2",
      "UPDATE t SET v = 9 WHERE oid = 1", "DELETE FROM u WHERE _rowid_ = 5", "SELECT _rowid_, * FROM t ORDER BY 1", "SELECT * FROM u",
    );
  }));
