// 主キーと UNIQUE の書き方の差分試験。列制約と表制約、向き、照合順序、AUTOINCREMENT、宣言の順のどれを組み合わせても、
// rowid の別名になるか、自動索引の番号、制約違反の文言が SQLite と同じになることを、でたらめに作った表で確かめる。

import { expect, it } from "vitest";
import { withEnv, type SchemaEnv } from "./schema-env";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = Number(process.env.PK_SEEDS ?? 60);
const FROM = Number(process.env.PK_FROM ?? 1);

/** 自動索引の名前と列。D∞ は rowid の別名だけの UNIQUE を索引にしないので (番号は使う)、SQLite の側からはそれを除く。 */
const INDEXES = `SELECT l.name, l."unique", l.origin, group_concat(i.name) AS cols FROM pragma_index_list('t') AS l, pragma_index_info(l.name) AS i GROUP BY l.name ORDER BY l.name`;

async function expectSameIndexes(env: SchemaEnv, ddl: string, aliasUnique: boolean): Promise<void> {
  const text = (rows: readonly (readonly unknown[])[]) => rows.map((r) => JSON.stringify(r, (_k, x: unknown) => (typeof x === "bigint" ? String(x) : x)));
  const sqlite = text(env.oracle.run(INDEXES).rows);
  for (const r of await env.dinf(INDEXES)) {
    const dinf = text(r.rows);
    const missing = sqlite.filter((x) => !dinf.includes(x));
    expect(dinf.filter((x) => !sqlite.includes(x)), ddl).toEqual([]);
    for (const m of missing) expect(aliasUnique && /"value":"a"\}\]$/.test(m), `${ddl}: ${m}`).toBe(true);
  }
}

function randomTable(rng: SeededRng): string {
  const pick = <T,>(xs: readonly T[]): T => xs[rng.int(0, xs.length)]!;
  const maybe = (s: string, percent: number) => (rng.int(0, 100) < percent ? s : "");
  const conflict = () => maybe(pick([" ON CONFLICT IGNORE", " ON CONFLICT REPLACE", " ON CONFLICT ABORT"]), 12);
  const key = (c: string) => c + maybe(pick([" COLLATE NOCASE", " COLLATE BINARY"]), 15) + maybe(pick([" DESC", " ASC"]), 40);
  const pkAt = pick(["column", "table", "table", "none"]);
  const pkColumn = " PRIMARY KEY" + maybe(pick([" DESC", " ASC"]), 40) + conflict() + maybe(" AUTOINCREMENT", 25);
  const own = [maybe(` UNIQUE${conflict()}`, 25), pkAt === "column" ? pkColumn : "", maybe(" NOT NULL", 10)];
  if (rng.int(0, 2) === 0) own.reverse();
  const columns = [`a ${pick(["INTEGER", "INTEGER", "INTEGER", "integer", "INT", "TEXT", ""])}${own.join("")}`, `b${maybe(" UNIQUE", 40)}`, "c"];
  const constraints = Array.from({ length: rng.int(0, 3) }, () => `UNIQUE (${pick([key("a"), key("b"), `${key("a")}, b`, "c"])})${conflict()}`);
  if (pkAt === "table")
    constraints.splice(rng.int(0, constraints.length + 1), 0, `PRIMARY KEY (${pick([key("a"), key("a"), key("a"), key("b"), `${key("a")}, b`])}${maybe(" AUTOINCREMENT", 30)})${conflict()}`);
  return `CREATE TABLE t (${[...columns, ...constraints].join(", ")})${maybe(" WITHOUT ROWID", 20)}`;
}

it(`でたらめな主キーと UNIQUE の宣言 (${SEEDS} 種) が、SQLite と同じ表になる`, async () => {
  let made = 0;
  for (let seed = FROM; seed < FROM + SEEDS; seed++) {
    await withEnv(seed, async (env) => {
      const rng = new SeededRng(seed * 7919);
      const ddl = randomTable(rng);
      await env.same(ddl);
      if (env.oracle.run("SELECT 1 FROM sqlite_master WHERE name = 't'").rows.length === 0) return;
      made++;
      // a を省いた 1 行目に、a が rowid の別名なら 1、別名でなければ NULL が入る。自動で振る rowid は連番でないことがあるので
      // (README)、a を省くのは空の表への 1 行目だけにする。
      const all = "SELECT * FROM t ORDER BY b, c, a";
      await expectSameIndexes(env, ddl, !/WITHOUT ROWID/.test(ddl));
      const value = () => String([1, 2, 3, "NULL", "'x'", "'X'", "'2'"][rng.int(0, 7)]);
      const given = () => String([1, 2, 3, "'x'", "'X'", "'2'"][rng.int(0, 6)]);
      const writes = Array.from({ length: 10 }, () => {
        const verb = ["INSERT", "INSERT", "INSERT OR IGNORE", "INSERT OR REPLACE"][rng.int(0, 4)];
        const [a, b, c] = [given(), value(), value()];
        return [`${verb} INTO t VALUES (${a}, ${b}, ${c})`, `${verb} INTO t (c, a) VALUES (${c}, ${a})`, `UPDATE t SET a = ${a} WHERE b = ${b}`][rng.int(0, 3)]!;
      });
      await env.same("SELECT * FROM pragma_table_info('t')", ...["INSERT INTO t (b, c) VALUES (7, 7)", ...writes].flatMap((w) => [w, all]));
    }).catch((e: Error) => {
      e.message = `seed ${seed}: ${e.message}`;
      throw e;
    });
  }
  expect(made).toBeGreaterThan(SEEDS / 3);
});

it("表制約の PRIMARY KEY は、DESC でも AUTOINCREMENT でも rowid の別名になる", () =>
  withEnv(1, async (env) => {
    await env.same(
      // DB Browser for SQLite が書く形。
      'CREATE TABLE "d" ("id" INTEGER NOT NULL UNIQUE, "v" TEXT UNIQUE, PRIMARY KEY("id" AUTOINCREMENT))',
      "INSERT INTO d (v) VALUES ('p'), ('q')",
      "DELETE FROM d WHERE id = 2",
      "INSERT INTO d (v) VALUES ('r') RETURNING id, rowid",
      "SELECT rowid, * FROM d ORDER BY id",
      "SELECT name FROM pragma_index_list('d') WHERE name LIKE '%2'",
      "INSERT INTO d VALUES (1, 's')",
      'ALTER TABLE d RENAME COLUMN "id" TO key',
      "ALTER TABLE d ADD COLUMN w DEFAULT 5",
      "INSERT INTO d (v) VALUES ('t') RETURNING key, w",
      "SELECT sql FROM sqlite_master WHERE name = 'd'",
      "CREATE TABLE e (a INTEGER, b, PRIMARY KEY (a DESC))",
      "INSERT INTO e (b) VALUES ('x') RETURNING a, rowid",
      "CREATE TABLE f (a INTEGER, b, PRIMARY KEY (a, b AUTOINCREMENT))",
      "CREATE TABLE f (a TEXT, b, PRIMARY KEY (a AUTOINCREMENT))",
      "CREATE TABLE f (a INTEGER, b, PRIMARY KEY (a AUTOINCREMENT)) WITHOUT ROWID",
      "CREATE TABLE f (a INTEGER, b, PRIMARY KEY (a AUTOINCREMENT, b))",
      "CREATE TABLE f (a INTEGER, b, UNIQUE (a AUTOINCREMENT))",
    );
  }));

it("WITHOUT ROWID の INTEGER の主キーは、表制約に書いた照合順序ではなく列の照合順序を使う", () =>
  withEnv(2, async (env) => {
    await env.same(
      "CREATE TABLE t (a INTEGER UNIQUE, b, PRIMARY KEY (a COLLATE NOCASE)) WITHOUT ROWID",
      "SELECT name, origin FROM pragma_index_list('t') ORDER BY name",
      "INSERT INTO t VALUES ('x', 1), ('X', 2)",
      "SELECT * FROM t ORDER BY b",
      "CREATE TABLE u (a INTEGER, PRIMARY KEY (a COLLATE NOCASE) ON CONFLICT ABORT, UNIQUE (a) ON CONFLICT REPLACE) WITHOUT ROWID",
    );
  }));
