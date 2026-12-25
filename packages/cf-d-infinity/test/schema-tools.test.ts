// スキーマを読む道具からの差分試験。問い合わせは自分で書かず、drizzle-kit の push (内省と差分の計算) をそのまま動かす。
// Prisma の内省は Rust の中にあるので、同じ形の問い合わせ (文の形の PRAGMA と、二重引用符の文字列) を並べる。

import { sql, type SQL } from "drizzle-orm";
import { SQLiteSyncDialect, index, integer, primaryKey, real, sqliteTable, text, uniqueIndex } from "drizzle-orm/sqlite-core";
import { describe, expect, it } from "vitest";
import type { OracleResult } from "./oracle/sqlite-oracle";
import { withEnv } from "./schema-env";

const { pushSQLiteSchema } = (await import("drizzle-kit/api")) as unknown as {
  pushSQLiteSchema(schema: Record<string, unknown>, db: unknown): Promise<{ statementsToExecute: string[]; warnings: string[] }>;
};

const dialect = new SQLiteSyncDialect();
/** drizzle-kit が使う口 (all・run) だけを持つ接続。行は列の名前を鍵にした object で返す。 */
const connection = (run: (sql: string) => OracleResult | Promise<OracleResult>) => {
  const all = async (q: SQL) => {
    const { columns, rows } = await run(dialect.sqlToQuery(q).sql);
    return rows.map((r) => Object.fromEntries(columns.map((c, i) => {
      const x = r[i]!;
      return [c, x === null ? null : x.tag === "int" ? Number(x.value) : x.value];
    })));
  };
  return { all, run: all };
};

// 式の DEFAULT (CURRENT_TIMESTAMP) を持つ表は、drizzle-kit が SQLite に対しても毎回作り直そうとして失敗するので、ここには置かない。
const v1 = {
  users: sqliteTable("users", {
    id: integer("id").primaryKey(),
    email: text("email").notNull().unique(),
    name: text("name").default("anon"),
    score: real("score").default(1.5),
  }, (t) => [index("users_name_score").on(t.score, t.name), uniqueIndex("users_partial").on(t.name).where(sql`name IS NOT NULL`)]),
  members: sqliteTable("members", { org: text("org").notNull(), uid: integer("uid").notNull(), role: text("role") }, (t) => [primaryKey({ columns: [t.org, t.uid] })]),
};
const v2 = {
  ...v1,
  members: sqliteTable("members", { org: text("org").notNull(), uid: integer("uid").notNull(), role: text("role"), bio: text("bio") }, (t) => [
    primaryKey({ columns: [t.org, t.uid] }),
    index("members_role_org").on(t.role, t.org),
  ]),
  tags: sqliteTable("tags", { id: integer("id").primaryKey(), label: text("label") }),
};

describe("drizzle-kit push", () => {
  it("内省して作る移行の文が SQLite と同じで、流した後は差分がない", () =>
    withEnv(9300, async (env) => {
      const connections = [["sqlite", connection((s) => env.oracle.run(s))], ...env.engines.map(([l, e]) => [l, connection((s) => e.run(s))] as const)] as const;
      for (const schema of [v1, v2]) {
        const plans = new Map<string, string[]>();
        for (const [label, db] of connections) {
          const { statementsToExecute } = await pushSQLiteSchema(schema, db);
          plans.set(label, statementsToExecute);
          for (const s of statementsToExecute) await db.run(sql.raw(s));
          expect((await pushSQLiteSchema(schema, db)).statementsToExecute, label).toEqual((await pushSQLiteSchema(schema, connections[0][1])).statementsToExecute);
        }
        expect(plans.get("sqlite")!.length).toBeGreaterThan(0);
        for (const [label, plan] of plans) expect(plan, label).toEqual(plans.get("sqlite"));
      }
      await env.same("SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY name");
    }), 30_000);
});

describe("Prisma の内省の形", () => {
  it("表の一覧・文の形の PRAGMA・部分索引の文面", () =>
    withEnv(9302, async (env) => {
      await env.same(
        "CREATE TABLE \"User\" (\"id\" INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT, \"email\" TEXT NOT NULL, \"n\" DECIMAL DEFAULT 0, \"at\" DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP)",
        "CREATE UNIQUE INDEX \"User_email_key\" ON \"User\"(\"email\")",
        "CREATE INDEX \"User_part\" ON \"User\"(\"n\" DESC, \"email\") WHERE \"n\" > 0",
        "SELECT name, type, sql FROM sqlite_master WHERE (type='table' OR type='view') AND name <> 'sqlite_sequence' ORDER BY name ASC",
        "PRAGMA table_info (\"User\")",
        "PRAGMA foreign_key_list(\"User\");",
        "PRAGMA index_list(\"User\");",
        "PRAGMA index_info(\"User_part\");",
        "PRAGMA index_xinfo(\"User_part\");",
        // Prisma は名前を "User_part" と書く。二重引用符の文字列を許さない SQLite (node:sqlite・DQS=0) と D∞ は、ここで失敗する。
        "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'User_part';",
      );
    }));
});
