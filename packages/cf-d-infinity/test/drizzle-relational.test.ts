// Drizzle の関係問い合わせ (`db.query.*.findMany({ with })`) の端から端までの試験。
//
// drizzle-orm/d1 を 2 つ動かす。片方は node:sqlite の上の D1 の形の包み、もう片方は D∞ の D1 互換 API (4 Region の SimCluster) に
// つなぐ。Drizzle が組み立てた文がそのまま両方に渡り、Drizzle が組み立て直した結果のオブジェクトを比べる。
//
// Drizzle は入れ子の表を、相関した副問い合わせの中の json_group_array(json_array(...)) で読む。orderBy や limit があれば、
// その内側に ORDER BY / LIMIT を持つ副問い合わせを置くので、集約に入る行の順は問い合わせが決めている。

import { DatabaseSync } from "node:sqlite";
import { asc, desc, eq, gt, relations, sql as dsql } from "drizzle-orm";
import { drizzle } from "drizzle-orm/d1";
import { blob, integer, real, sqliteTable, text } from "drizzle-orm/sqlite-core";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { D1Database } from "../src/api/d1-api";
import { EngineExecutor } from "../src/api/executor";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { SimCluster } from "./sim/sim-cluster";
import { SeededRng } from "./sim/virtual-runtime";

const users = sqliteTable("users", {
  id: integer("id").primaryKey(),
  name: text("name").notNull(),
  score: real("score"),
  active: integer("active", { mode: "boolean" }).notNull(),
  settings: text("settings", { mode: "json" }).$type<unknown>(),
  createdAt: integer("created_at", { mode: "timestamp" }),
  invitedBy: integer("invited_by"),
});
const posts = sqliteTable("posts", {
  id: integer("id").primaryKey(),
  authorId: integer("author_id").notNull(),
  title: text("title").notNull(),
  rank: integer("rank"),
  meta: text("meta", { mode: "json" }).$type<unknown>(),
});
const comments = sqliteTable("comments", {
  id: integer("id").primaryKey(),
  postId: integer("post_id").notNull(),
  userId: integer("user_id"),
  body: text("body"),
});
const files = sqliteTable("files", { id: integer("id").primaryKey(), postId: integer("post_id").notNull(), data: blob("data", { mode: "buffer" }) });

const schema = {
  users,
  posts,
  comments,
  files,
  usersRelations: relations(users, ({ one, many }) => ({
    posts: many(posts),
    comments: many(comments),
    inviter: one(users, { fields: [users.invitedBy], references: [users.id], relationName: "inviter" }),
    invited: many(users, { relationName: "inviter" }),
  })),
  postsRelations: relations(posts, ({ one, many }) => ({
    author: one(users, { fields: [posts.authorId], references: [users.id] }),
    comments: many(comments),
    files: many(files),
  })),
  commentsRelations: relations(comments, ({ one }) => ({
    post: one(posts, { fields: [comments.postId], references: [posts.id] }),
    user: one(users, { fields: [comments.userId], references: [users.id] }),
  })),
  filesRelations: relations(files, ({ one }) => ({ post: one(posts, { fields: [files.postId], references: [posts.id] }) })),
};

const DDL = [
  "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, score REAL, active INTEGER NOT NULL, settings TEXT, created_at INTEGER, invited_by INTEGER)",
  "CREATE TABLE posts (id INTEGER PRIMARY KEY, author_id INTEGER NOT NULL, title TEXT NOT NULL, rank INTEGER, meta TEXT)",
  "CREATE INDEX posts_author ON posts (author_id)",
  "CREATE TABLE comments (id INTEGER PRIMARY KEY, post_id INTEGER NOT NULL, user_id INTEGER, body TEXT)",
  "CREATE INDEX comments_post ON comments (post_id)",
  "CREATE TABLE files (id INTEGER PRIMARY KEY, post_id INTEGER NOT NULL, data BLOB)",
];

/** node:sqlite の、drizzle-orm/d1 が呼ぶところだけの D1 の包み。 */
class OracleD1 {
  readonly db = new DatabaseSync(":memory:");
  prepare(sql: string) {
    const db = this.db;
    const bound = (params: (string | number | null | Uint8Array)[]) => ({
      bind: (...p: (string | number | null | Uint8Array)[]) => bound(p),
      run: async () => ({ success: true, meta: db.prepare(sql).run(...params) }),
      all: async () => ({ success: true, results: db.prepare(sql).all(...params) }),
      raw: async () => {
        const stmt = db.prepare(sql);
        stmt.setReturnArrays(true);
        return stmt.all(...params);
      },
    });
    return bound([]);
  }
}

type Db = ReturnType<typeof connect>;
const connect = (d: unknown, log?: (sql: string) => void) =>
  drizzle(d as Parameters<typeof drizzle>[0], { schema, ...(log ? { logger: { logQuery: log } } : {}) });

describe("Drizzle の関係問い合わせ (4 Region)", () => {
  const oracle = new OracleD1();
  let cluster: SimCluster<V2CoprocessorPlan>;
  let want: Db;
  let got: Db;
  const statements: string[] = [];

  beforeAll(async () => {
    cluster = new SimCluster<V2CoprocessorPlan>({ seed: 11, regions: 4, splitTables: [1, 2, 3, 4], coprocessorRunner: runV2Coprocessor, maxBatchRows: 3 });
    const d1 = new D1Database(new EngineExecutor(cluster.client, { runtime: cluster.rt }));
    want = connect(oracle);
    got = connect(d1, (sql) => statements.push(sql));
    for (const s of DDL) {
      oracle.db.exec(s);
      await cluster.run(d1.exec(s));
    }
    const rng = new SeededRng(5);
    const id = (n: number) => n * 7 + 1;
    const rows = {
      users: Array.from({ length: 9 }, (_, i) => ({
        id: id(i), name: `u${i}"é`, score: rng.pick([null, 1, 2.5, -0.5]), active: i % 2 === 0, settings: rng.pick([null, { theme: "dark", tags: ["a", 1] }, []]),
        createdAt: new Date(1_700_000_000_000 + i * 1000), invitedBy: i === 0 ? null : id(rng.int(0, i)),
      })),
      posts: Array.from({ length: 30 }, (_, i) => ({ id: id(i), authorId: id(rng.int(0, 7)), title: `post ${i}`, rank: rng.pick([null, 1, 2, 3, 4]), meta: rng.pick([null, { k: [1, { x: null }] }, "s"]) })),
      comments: Array.from({ length: 70 }, (_, i) => ({ id: id(i), postId: id(rng.int(0, 25)), userId: rng.pick([null, id(rng.int(0, 9))]), body: rng.pick([null, "", "it's", "行\n2"]) })),
      files: Array.from({ length: 4 }, (_, i) => ({ id: id(i), postId: id(i), data: Buffer.from([i, 255, 0]) })),
    };
    for (const db of [want, got]) {
      const run = async () => {
        await db.insert(users).values(rows.users);
        await db.insert(posts).values(rows.posts);
        for (let i = 0; i < rows.comments.length; i += 20) await db.insert(comments).values(rows.comments.slice(i, i + 20));
        await db.insert(files).values(rows.files);
      };
      await cluster.run(run());
    }
  });
  afterAll(() => {
    cluster.close();
    oracle.db.close();
  });

  const cases: Record<string, (db: Db) => PromiseLike<unknown>> = {
    "1 段。子の orderBy": (db) => db.query.users.findMany({ with: { posts: { orderBy: [asc(posts.id)] } }, orderBy: [asc(users.id)] }),
    "2 段。どの段にも limit と orderBy": (db) =>
      db.query.users.findMany({
        with: { posts: { with: { comments: { orderBy: [desc(comments.id)], limit: 2 } }, orderBy: [desc(posts.rank), asc(posts.id)], limit: 3 } },
        orderBy: [asc(users.id)],
        limit: 5,
      }),
    "2 段。多から一へ、一から多へ": (db) =>
      db.query.posts.findMany({
        with: { author: { with: { invited: { orderBy: [asc(users.id)] }, inviter: true } }, comments: { with: { user: true }, orderBy: [asc(comments.id)] } },
        orderBy: [desc(posts.id)],
        limit: 12,
        offset: 3,
      }),
    "3 段": (db) =>
      db.query.users.findMany({
        with: { posts: { orderBy: [asc(posts.id)], with: { comments: { orderBy: [asc(comments.body), asc(comments.id)], with: { user: { with: { inviter: true } } } } } } },
        orderBy: [desc(users.id)],
        limit: 4,
        offset: 2,
      }),
    "列の選択・where・extras": (db) =>
      db.query.users.findMany({
        columns: { id: true, name: true },
        extras: { upper: dsql<string>`upper(${users.name})`.as("upper") },
        with: { posts: { columns: { title: true, meta: true }, where: gt(posts.rank, 1), orderBy: (p, { asc: up }) => [up(p.title)], extras: { twice: dsql<number>`${posts.rank} * 2`.as("twice") } } },
        where: (u, { inArray }) => inArray(u.id, [1, 8, 15, 22, 57, 999]),
        orderBy: (u, { desc: down }) => [down(u.id)],
      }),
    "子がいない親と、いない親": (db) => db.query.users.findMany({ with: { posts: true, comments: true, inviter: true }, where: gt(users.id, 1000) }),
    "子の limit 0": (db) => db.query.users.findMany({ with: { posts: { limit: 0 } }, orderBy: [asc(users.id)] }),
    "json_group_array を手で書く": (db) =>
      db
        .select({
          id: users.id,
          titles: dsql<string>`json_group_array(${posts.title} order by ${posts.id} desc) filter (where ${posts.id} is not null)`,
          byRank: dsql<string>`json_group_object(${posts.id}, json(${posts.meta}) order by ${posts.id})`,
        })
        .from(users)
        .leftJoin(posts, eq(posts.authorId, users.id))
        .groupBy(users.id)
        .orderBy(users.id),
  };
  it.each(Object.keys(cases))("%s", async (name) => {
    const expected = await cases[name]!(want);
    statements.length = 0;
    const actual = await cluster.run((async () => cases[name]!(got))());
    expect(actual, statements.join("\n")).toEqual(expected);
    // 比べる中身があること。空どうしの一致では何も見ていない。
    if (!name.includes("いない親")) expect(JSON.stringify(expected).length).toBeGreaterThan(150);
  });

  it("BLOB の列を入れ子で読むと、SQLite と同じく断る (JSON は BLOB を持てない)", async () => {
    const q = (db: Db) => db.query.posts.findMany({ with: { files: true }, where: eq(posts.id, 1) });
    await expect(q(want)).rejects.toThrow();
    const e = await cluster.run((async () => q(got))()).then(() => null, (x: unknown) => x as Error);
    expect(`${e?.message} ${(e?.cause as Error | undefined)?.message}`).toContain("JSON cannot hold BLOB values");
  });
});
