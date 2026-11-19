// Service Binding の入口 (Database) とクライアント (connect) を、本物の workerd の RPC で確かめる。
// 同じ Worker の中の binding と、別の Worker からの binding の両方を通す。
import { readFileSync, rmSync } from "node:fs";
import { generateSQLiteDrizzleJson, generateSQLiteMigration } from "drizzle-kit/api";
import { drizzle } from "drizzle-orm/d1";
import { migrate } from "drizzle-orm/d1/migrator";
import { index, integer, sqliteTable, text } from "drizzle-orm/sqlite-core";
import { build } from "esbuild";
import { Miniflare } from "miniflare";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { drizzleMigrationsTable } from "../src/binding";
// @ts-expect-error -- JavaScript のモジュール
import { workerBundle } from "../scripts/esbuild-options.mjs";
import { migrations } from "./drizzle-fixtures";
import { HTTP_LITERALS, JS_VALUES, shownValue } from "./entry-values";

let mf: Miniflare;
let consumerBundle = "";
const call = async (name: string) => {
  const r = await mf.dispatchFetch(`http://x/${name}`);
  return (await r.json()) as Record<string, any>;
};

/**
 * workerd の中の connect(env.DINF_DB) を D1Database の形で見せる橋渡し。
 * drizzle-orm/d1/migrator は node:fs で移行ファイルを読むため Node 側で動かし、
 * D1 の呼び出し (prepare / batch) を Service Binding 経由の connect(env.DINF_DB) へ送る。
 */
function bindingD1() {
  let bookmark = "0";
  const rpc = async (payload: Record<string, unknown>) => {
    const r = await mf.dispatchFetch("http://x/d1-rpc", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ ...payload, bookmark }),
    });
    const out = (await r.json()) as { ok: boolean; result?: unknown; bookmark?: string; error?: string };
    if (out.bookmark) bookmark = out.bookmark;
    if (!out.ok) throw new Error(out.error ?? "d1-rpc failed");
    return out.result;
  };
  const make = (sql: string, params: unknown[] = []) => ({
    sql,
    params,
    bind: (...values: unknown[]) => make(sql, values),
    all: () => rpc({ op: "all", sql, params }),
    run: () => rpc({ op: "run", sql, params }),
    raw: (opts?: { columnNames?: boolean }) => rpc({ op: "raw", sql, params, opts }),
    first: (column?: string) => rpc({ op: "first", sql, params, column }),
  });
  return {
    prepare: (sql: string) => make(sql),
    batch: (stmts: { sql: string; params: unknown[] }[]) =>
      rpc({ op: "batch", statements: stmts.map((s) => ({ sql: s.sql, params: s.params })) }),
  };
}

beforeAll(async () => {
  await build({
    entryPoints: { "fixture-app": "test/fixtures/app.ts", "fixture-consumer": "test/fixtures/consumer.ts" },
    ...workerBundle, outdir: "dist", logLevel: "error",
    external: ["cloudflare:workers", "*.wasm"],
  });
  consumerBundle = readFileSync("dist/fixture-consumer.js", "utf8");
  const database = { name: "app", entrypoint: "DinfDatabase" };
  mf = new Miniflare({
    workers: [
      {
        name: "app",
        modules: [
          { type: "ESModule", path: "dist/fixture-app.js", contents: readFileSync("dist/fixture-app.js", "utf8") },
          { type: "CompiledWasm", path: "dist/sql-wasm.wasm", contents: readFileSync("src/sql-wasm.wasm") },
        ],
        // 利用者のプロジェクトの多くは nodejs_compat を有効にしている。そこでは process があり、
        // sql.js が Node で動いていると誤認すると `__dirname is not defined` で落ちる。
        compatibilityDate: "2026-07-01",
        compatibilityFlags: ["nodejs_compat"],
        bindings: { DINF_SHARD_COUNT: "4", DINF_API_TOKEN: "data-token" },
        durableObjects: {
          DINF_SHARD: { className: "DinfShard", useSQLite: true },
          DINF_META: { className: "DinfMeta", useSQLite: true },
          DINF_AUTOSCALER: { className: "DinfAutoscaler", useSQLite: true },
        },
        serviceBindings: { DINF_DB: database },
      },
      {
        name: "consumer",
        modules: [{ type: "ESModule", path: "dist/fixture-consumer.js", contents: consumerBundle }],
        compatibilityDate: "2026-07-01",
        serviceBindings: { DINF_DB: database },
      },
    ],
  });
}, 60000);
afterAll(() => mf?.dispose());

describe("the Database binding inside the same Worker", () => {
  it("speaks the D1 API without a token", async () => {
    expect(await call("d1")).toEqual({
      batch: [1, 1, 1],
      column: 100,
      row: { id: 2, balance: 100 },
      missing: null,
      all: [{ id: 1, balance: 100 }, { id: 2, balance: 100 }, { id: 3, balance: 100 }],
      raw: [[1, 100], [2, 100], [3, 100]],
      rawNames: ["id", "balance"],
      changes: 2,
    });
  });

  it("runs interactive transactions across shards: commit, rollback, and a helper that rolls back on throw", async () => {
    expect(await call("tx")).toEqual({
      read: [{ balance: 100 }],
      thrown: "changed my mind",
      helper: 1,
      all: [{ id: 1, balance: 70 }, { id: 2, balance: 130 }, { id: 3, balance: 101 }],
      total: 301,
    });
  });

  // 放っておかれた取引の行ロックは、取引の最後の文から 7.5 秒までに切れる。すぐ後に同じ行を書く取引は、5 秒待って SQLITE_BUSY に
  // なり得るので (行ロックの待ちの上限)、やり直す。やり直しは、ロックが切れた後で通る。
  it("discards a transaction the caller left open; its row locks expire with the transaction's lease", async () => {
    expect(await call("abandon")).toEqual({ left: "open" });
    const after = await call("afterAbandon");
    expect(after.balance).toBe(70);
    for (const m of after.failed as string[]) expect(m).toMatch(/^(SQLITE_BUSY|conflict)/);
    expect((after.failed as string[]).length).toBeLessThanOrEqual(1);
    expect(after.ms).toBeLessThan(10_000);
  }, 20000);

  it("rolls back at once when the transaction is disposed, as `await using` does", async () => {
    const r = await call("scoped");
    expect(r.balance).toBe(130);
    expect(r.ms).toBeLessThan(2000);
  });

  it("fails an optimistic transaction at commit when a row it read has changed", async () => {
    const r = await call("conflict");
    expect(r.error).toMatch(/SQLITE_BUSY|conflict/i);
    expect(r.total).toBe(301);
  });

  it("is accepted by Drizzle's D1 driver, including batch", async () => {
    expect(await call("drizzle")).toEqual({
      before: [{ id: 2, balance: 130 }],
      after: [{ id: 1, balance: 70 }, { id: 2, balance: 130 }, { id: 3, balance: 101 }],
    });
  });

  it("runs a migration batch that rebuilds a table and re-creates its UNIQUE index", async () => {
    const r = await call("migrate");
    expect({ rows: r.rows, journal: r.journal }).toEqual({
      rows: [{ id: 1, email: "a@x", name: "A" }, { id: 2, email: "b@x", name: "" }, { id: 3, email: "c@x", name: "C" }],
      journal: 2,
    });
    expect(r.duplicate).toMatch(/UNIQUE constraint failed/);
  });

  it("runs real drizzle-kit migrations (including table rebuild) through Drizzle's D1 driver and connect(env.DINF_DB)", async () => {
    const v1 = {
      users: sqliteTable("dk_users", { id: integer("id").primaryKey(), email: text("email").notNull().unique(), name: text("name") }),
      posts: sqliteTable("dk_posts", { id: integer("id").primaryKey(), userId: integer("user_id").notNull(), title: text("title").notNull() },
        (t) => [index("dk_posts_user").on(t.userId)]),
    };
    const v2 = {
      ...v1,
      users: sqliteTable("dk_users", { id: integer("id").primaryKey(), email: text("email").notNull().unique(), name: text("name"), age: integer("age") }),
    };
    // 列を NOT NULL + DEFAULT へ変える。drizzle-kit は __new_dk_users を介して表を作り直す移行を作る。
    const v3 = {
      ...v2,
      users: sqliteTable("dk_users", {
        id: integer("id").primaryKey(), email: text("email").notNull().unique(), name: text("name").notNull().default(""), age: integer("age"),
      }),
    };
    const [s0, s1, s2, s3] = await Promise.all([{}, v1, v2, v3].map((s) => generateSQLiteDrizzleJson(s)));
    const list = [
      { tag: "0000_init", sql: await generateSQLiteMigration(s0!, s1!) },
      { tag: "0001_add_age", sql: await generateSQLiteMigration(s1!, s2!) },
      { tag: "0002_name_not_null", sql: await generateSQLiteMigration(s2!, s3!) },
    ];
    expect(list[2]!.sql.join("\n")).toMatch(/CREATE TABLE `__new_dk_users`/);

    const d1 = bindingD1();
    const orm = drizzle(d1 as never);
    const dirUnfixed = migrations([{ tag: "0000_unfixed", sql: ["CREATE TABLE `dk_unfixed` (`id` integer PRIMARY KEY NOT NULL);"] }]);
    const dirEarly = migrations(list.slice(0, 2));
    const dirAll = migrations(list);
    const migrationsTable = "__drizzle_migrations_kit";
    try {
      // 事前に drizzleMigrationsTable() を実行しなければ、SERIAL PRIMARY KEY による NULL 主キー拒否が返る。
      await expect(migrate(orm, { migrationsFolder: dirUnfixed, migrationsTable: "__drizzle_migrations_unfixed" }))
        .rejects.toThrow(/unsupported: NULL in the primary key column id of __drizzle_migrations_unfixed/);

      await d1.prepare(drizzleMigrationsTable(migrationsTable)).run();
      await migrate(orm, { migrationsFolder: dirEarly, migrationsTable });
      await orm.insert(v2.users).values([
        { id: 1, email: "a@dk", name: "A", age: 30 },
        { id: 2, email: "b@dk", name: "B", age: 40 },
        { id: 3, email: "c@dk", name: "C", age: null },
      ]);
      await orm.insert(v2.posts).values([{ id: 1, userId: 1, title: "p1" }, { id: 2, userId: 2, title: "p2" }]);

      // 作り直しの移行を流し、行の保持と再実行の冪等性、UNIQUE 制約と既定値を確かめる。
      await migrate(orm, { migrationsFolder: dirAll, migrationsTable });
      await migrate(orm, { migrationsFolder: dirAll, migrationsTable });
      expect(await orm.select().from(v3.users).orderBy(v3.users.id)).toEqual([
        { id: 1, email: "a@dk", name: "A", age: 30 },
        { id: 2, email: "b@dk", name: "B", age: 40 },
        { id: 3, email: "c@dk", name: "C", age: null },
      ]);
      expect(await d1.prepare(`SELECT count(*) AS n FROM "${migrationsTable}"`).first("n")).toBe(3);
      const dupErr = await orm.insert(v3.users).values({ id: 9, email: "a@dk", name: "Z" }).catch((e: Error & { cause?: Error }) => e);
      expect((dupErr as { cause?: Error }).cause?.message).toMatch(/UNIQUE constraint failed/);
      await d1.prepare("INSERT INTO dk_users(id, email) VALUES (?, ?)").bind(10, "z@dk").run();
      expect(await d1.prepare("SELECT name FROM dk_users WHERE id = ?").bind(10).first("name")).toBe("");
      expect(await d1.prepare("SELECT count(*) AS n FROM dk_posts WHERE user_id = ?").bind(1).first("n")).toBe(1);
    } finally {
      rmSync(dirUnfixed, { recursive: true, force: true });
      rmSync(dirEarly, { recursive: true, force: true });
      rmSync(dirAll, { recursive: true, force: true });
    }
  });

  it("carries the HLC token as a D1 session bookmark", async () => {
    expect(await call("session")).toEqual({ zero: "0", advanced: true, carried: true, read: 70 });
  });
});

describe("the binding's fetch", () => {
  it("reaches the HTTP endpoint, which still checks the token", async () => {
    expect(await call("http")).toEqual({ none: 401, wrong: 401, ok: 200, rows: [{ n: 3 }] });
  });
});

// docs/design-values.md の「D1 互換の API、Service Binding、HTTP の JSON」と、決めたことの 1 と 2。fixtures/app.ts が、bigint を
// `<数字>n` の文字列にして返す。
describe("64-bit integers and NUL through the binding and HTTP", () => {
  const NUL = "a\u0000b";
  const MAX = "9223372036854775807";
  const MIN = "-9223372036854775808";
  const ABOVE = "9007199254740993";

  it("refuses a wide INTEGER in the result by default, and returns every INTEGER as bigint or string with intMode", async () => {
    const r = await call("wide");
    for (const k of ["plainScan", "plainKey", "plainRaw"]) expect(r[k], k).toMatch(/cannot hold exactly/);
    expect(r.returningPlain).toMatch(/cannot hold exactly/);
    expect(r.tooWide).toMatch(/does not fit in 64 bits/);
    expect(r.badMode).toMatch(/intMode/);
    const { plainScan: _a, plainKey: _b, plainRaw: _c, returningPlain: _d, tooWide: _e, badMode: _f, ...exact } = r;
    expect(exact).toEqual({
      safe: { id: 1, s: NUL },
      bigScan: [
        { id: "1n", n: `${MAX}n`, v: `${MAX}n`, s: NUL },
        { id: "2n", n: `${MIN}n`, v: `${MIN}n`, s: NUL },
        { id: "3n", n: `${ABOVE}n`, v: "4611686018427387905n", s: NUL },
      ],
      bigRaw: [["1n", `${MAX}n`, `${MAX}n`, NUL], ["2n", `${MIN}n`, `${MIN}n`, NUL], ["3n", `${ABOVE}n`, "4611686018427387905n", NUL]],
      strScan: [
        { id: "1", n: MAX, v: MAX, s: NUL },
        { id: "2", n: MIN, v: MIN, s: NUL },
        { id: "3", n: ABOVE, v: "4611686018427387905", s: NUL },
      ],
      session: `${MAX}n`,
      batch: [{ n: `${MIN}n` }],
      inTx: [{ n: `${MIN}n` }],
      afterTx: "4611686018427387905n",
      // RETURNING のない INSERT は成功し、既定の last_row_id は丸めずに 0 (返す rowid がない) になる。
      lastRowPlain: 0,
      lastRowBig: "1152921504606846977n",
      lastRowStr: "1152921504606846978",
      // 安全な範囲の外の整数の値の JS の数は REAL である (決めたことの 2)。INTEGER の列は、型の親和性で整数にする。
      unsafe: { t: "real", x: 2 ** 60 },
      unsafeStored: { tn: "integer", n: "1152921504606846976n", tv: "real", v: 2 ** 60 },
    });
  });

  it("answers HTTP /sql and /batch in the intMode the body names; integer literals in the JSON are read exactly", async () => {
    const r = await call("httpWide");
    expect(r.plain).toMatchObject({ status: 400, error: expect.stringMatching(/cannot hold exactly/) });
    expect(r.batchPlain).toMatchObject({ status: 400, error: expect.stringMatching(/cannot hold exactly/) });
    expect(r.lastRowPlain).toMatchObject({ status: 200, changes: 1, lastInsertRowid: null });
    expect(r.bigint).toMatchObject({ status: 400, error: expect.stringMatching(/JSON cannot carry a bigint/) });
    expect(r.bad).toMatchObject({ status: 400, error: expect.stringMatching(/intMode/) });
    expect(r.str).toMatchObject({
      status: 200, columns: ["id", "n", "s"], changes: 0, lastInsertRowid: null,
      rows: [{ id: "1", n: MAX, s: NUL }, { id: "2", n: MIN, s: NUL }, { id: "3", n: ABOVE, s: NUL }],
    });
    expect(r.num).toMatchObject({ status: 200, rows: [{ id: 1, s: NUL }] });
    // 数字だけの literal で 64 ビットに収まるものは INTEGER、小数点か指数のあるものと、64 ビットに収まらないものは REAL。
    expect(r.literals).toMatchObject({ status: 200, rows: [{ a: "integer", b: MIN, c: "real", d: "real", e: ABOVE, f: "integer" }] });
    expect(r.lastRow).toMatchObject({ status: 200, changes: 1, lastInsertRowid: "1152921504606846981" });
    expect(r.batch).toMatchObject({ status: 200, results: [{ rows: [{ n: MIN }], changes: 0 }, { rows: [{ s: NUL }], changes: 0 }] });
    expect(r.nul).toMatchObject({ status: 200, rows: [{ s: NUL, h: "610062" }] });
  });
});

// 入口の値 (test/entry-values.ts。計画書の未解決の問題 47)。HTTP は JSON の literal の文面で、Service Binding と D1 互換の API は
// JS の値の型で、INTEGER か REAL かを決める。値でないものは、文を実行する前に利用者の誤りとして断る。
describe("argument values at every entry, on workerd", () => {
  // HTTP の結果は intMode "string" の JSON である。INTEGER は 10 進の文字列、REAL は JSON の数。
  const overHttp = (v: unknown) => (typeof v === "bigint" ? String(v) : v);
  const row = (want: { t: string; v: unknown }, key: boolean, show: (v: unknown) => unknown) =>
    key ? { t: want.t, v: show(want.v), tx: want.t, vx: show(want.v) } : { t: want.t, v: show(want.v) };

  it("reads an HTTP JSON number by its text, and a binding or D1 API value by its JS type", async () => {
    const r = await call("entryValues");
    for (const [i, [literal, want]] of HTTP_LITERALS.entries()) {
      const got = r.http[i];
      for (const step of ["select", "batch", "insert", "key"] as const) {
        const label = `HTTP ${literal} ${step}`;
        if ("error" in want) {
          expect.soft(got[step], label).toMatchObject({ status: 400, error: expect.stringMatching(want.error) });
        } else if (step !== "insert") {
          expect.soft(got[step], label).toEqual({ status: 200, row: row(want, step === "key", overHttp) });
        } else expect.soft(got[step].status, label).toBe(200);
      }
    }
    // local は、この Worker の中の D1 互換の API である。数の配列だけ、期待が Service Binding と違う (c.d1)。
    const wantOf = (name: "binding" | "local", c: (typeof JS_VALUES)[number]) => (name === "local" ? c.d1 ?? c.want : c.want);
    for (const name of ["binding", "local"] as const) {
      for (const [i, c] of JS_VALUES.entries()) {
        const got = r[name][i];
        if (got === null) continue;
        const want = wantOf(name, c);
        for (const step of Object.keys(got)) {
          const label = `${name} ${c.label} ${step}`;
          if ("error" in want) {
            expect.soft(got[step], label).toMatchObject({ error: expect.stringMatching(want.error) });
            expect.soft(got[step].name, label).not.toBe("TypeError");
          } else if (step === "insert") expect.soft(got[step], label).toEqual({ row: null });
          else expect.soft(got[step], label).toEqual({ row: row(want, step === "key", shownValue) });
        }
      }
    }
    // 断った値の行は、どの入口でも入っていない。
    const accepted = HTTP_LITERALS.filter(([, w]) => !("error" in w)).length
      + JS_VALUES.filter((c) => c.rpc !== false && !("error" in wantOf("binding", c))).length
      + JS_VALUES.filter((c) => !("error" in wantOf("local", c))).length;
    expect(r.rows).toBe(String(accepted));
  });
});

describe("the Database binding from another Worker", () => {
  it("works with only the client in the consumer's bundle", async () => {
    const consumer = await mf.getWorker("consumer");
    const r = await consumer.fetch("http://x/");
    expect(await r.json()).toEqual([{ id: 1, body: "a!" }, { id: 2, body: "b?" }]);
    expect(consumerBundle).not.toMatch(/ShardCore|sql-wasm|sql-parser-cst/);
    expect(consumerBundle.length).toBeLessThan(10_000);
  });
});
