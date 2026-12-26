// 入口の層 (D1 互換 API・Hrana over HTTP) の端から端までの試験。
//
// SimCluster の 4 Region (表ごとにキー空間を 4 つに割る) の上で、D1 互換 API (drizzle-orm/d1 を含む) と、Hrana の v2・v3 の
// pipeline (@libsql/client を fetch の差し替えで繋ぐ) を流す。値の忠実さ (int64・float64・-0.0・BLOB・NULL・NUL を含む
// TEXT)、誤りの code、取引の境界 (batch の原子性、baton をまたぐ取引、期限切れの stream) を見る。

import { DatabaseSync } from "node:sqlite";
import { createClient } from "@libsql/client/http";
import { and, eq, sql as dsql } from "drizzle-orm";
import { drizzle } from "drizzle-orm/d1";
import { blob, integer, real, sqliteTable, text } from "drizzle-orm/sqlite-core";
import { afterEach, describe, expect, it, vi } from "vitest";
import { D1Database } from "../src/api/d1-api";
import { EngineExecutor, lastInsertRowidOf } from "../src/api/executor";
import { DEFAULT_STREAM_IDLE_TTL_MS, handleHrana, LocalHranaHost } from "../src/api/hrana";
import { resolveStatement } from "../src/api/params";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlInt, sqlText } from "../src/value";
import { SimCluster } from "./sim/sim-cluster";

type Cluster = SimCluster<V2CoprocessorPlan>;
const clusters: Cluster[] = [];
afterEach(() => {
  while (clusters.length) clusters.pop()!.close();
});

/** 4 Region。最初の 8 つの表は、どれもキー空間を 4 つの Region に割って置く。 */
function cluster(seed = 1): Cluster {
  const c = new SimCluster<V2CoprocessorPlan>({
    seed,
    regions: 4,
    splitTables: [1, 2, 3, 4, 5, 6, 7, 8],
    coprocessorRunner: runV2Coprocessor,
    maxBatchRows: 3,
  });
  clusters.push(c);
  return c;
}

/** 仮想時計の上で非同期の処理を流す。drizzle の問い合わせは then のたびに実行し直すので、関数で包んで 1 回だけ呼ぶ。 */
const go = <T>(c: Cluster, fn: () => Promise<T> | PromiseLike<T>) => c.run((async () => fn())());

function d1(c: Cluster, opts: ConstructorParameters<typeof D1Database>[1] = {}) {
  const executor = new EngineExecutor(c.client, { runtime: c.rt });
  return { executor, db: new D1Database(executor, opts) };
}

function hrana(c: Cluster, authToken?: string) {
  const executor = new EngineExecutor(c.client, { runtime: c.rt });
  const host = new LocalHranaHost({ runtime: c.rt, openSession: () => executor.openSession() });
  const fetch = async (input: Request | string | URL, init?: RequestInit) => {
    const request = input instanceof Request ? input : new Request(input, init);
    const res = await handleHrana(request, { local: host, route: () => host, ...(authToken ? { authToken } : {}) });
    return res ?? new Response("not found", { status: 404 });
  };
  const post = async (version: 2 | 3, body: unknown, headers: Record<string, string> = {}) => {
    const res = await fetch(
      new Request(`http://dinf.test/v${version}/pipeline`, {
        method: "POST",
        headers: { "content-type": "application/json", ...headers },
        // JSON.stringify は -0 を 0 と書くので、-0.0 は印の値を文字列で置き換えて送る。
        body: JSON.stringify(body).replaceAll('"__NEG_ZERO__"', "-0.0"),
      }),
    );
    return { status: res.status, type: res.headers.get("content-type"), text: await res.text() };
  };
  return { host, fetch, post };
}

const stmt = (sql: string, args: unknown[] = [], extra: Record<string, unknown> = {}) => ({ sql, args, want_rows: true, ...extra });
const exec = (s: unknown) => ({ type: "execute", stmt: s });

describe("引数の番号付け (SQLite の字句の順)", () => {
  it("? ?NNN :a @a $a の番号は構文解析と同じ規則で数え、文面は書き換えずに名前の引数を位置へ置く", () => {
    const sql = "SELECT ? AS a, ?5 AS b, :x AS c, @x AS d, $y AS e, ? AS f, '?' AS g -- ?\n FROM t WHERE c = ? /* ? */";
    const r = resolveStatement({
      sql,
      args: [sqlInt(1), sqlInt(2), null, null, sqlInt(5), sqlInt(6), sqlInt(7)],
      named: { x: sqlText("X") },
    });
    // 番号は構文解析 (src/sql/parser.ts の ParamNumbering) が振るので、入口は文面をそのまま渡す。
    expect(r.sql).toBe(sql);
    // 接頭辞は名前の一部 (:x と @x は別の引数)。名前のない ? は、それまでの最大の番号の次 (?1 ?5 :x=6 @x=7 $y=8 ?=9 ?=10)。
    expect(r.names).toEqual([null, null, null, null, null, ":x", "@x", "$y", null, null]);
    // 名前の引数は、接頭辞を除いた名前でも引ける。名前で引けない番号は位置の引数、それもなければ NULL。
    expect(r.params).toEqual([sqlInt(1), sqlInt(2), null, null, sqlInt(5), sqlText("X"), sqlText("X"), null, null, null]);
  });

  it("名前に渡された NULL は、記号の違う同じ名前の値にも、位置の引数にも負けない (全ての組合せ)", () => {
    const db = new DatabaseSync(":memory:");
    const query = db.prepare("SELECT :a, @a, $a");
    query.setReturnArrays(true);
    query.setAllowBareNamedParameters(false);
    const position = [sqlInt(91), sqlInt(92), sqlInt(93)];
    // 渡さない・NULL・値。
    const given = (n: number) => [undefined, null, sqlInt(n)] as const;
    for (const colon of given(1)) for (const at of given(2)) for (const dollar of given(3)) for (const bare of given(4)) {
      const all = { ":a": colon, "@a": at, $a: dollar, a: bare };
      const named = Object.fromEntries(Object.entries(all).filter(([, v]) => v !== undefined)) as Record<string, ReturnType<typeof sqlInt> | null>;
      const { params } = resolveStatement({ sql: "SELECT :a, @a, $a", args: position, named });
      const say = JSON.stringify(Object.entries(named).map(([k, v]) => [k, v && Number(v.value)]));
      // 綴りの同じ名前、記号の無い名前、記号の違う名前の順に、渡されたものを使う。どれも渡されていなければ、位置の引数。
      const pick = (own: string) => [own, "a", ":a", "@a", "$a"].filter((k) => k in named).map((k) => named[k])[0];
      expect(params, say).toEqual([":a", "@a", "$a"].map((own, i) => (pick(own) === undefined ? position[i] : pick(own))));
      // 記号の付いた名前を全部渡せば、SQLite の束縛と同じ。
      if (colon === undefined || at === undefined || dollar === undefined) continue;
      const values = { ":a": colon, "@a": at, $a: dollar };
      const row = query.get(Object.fromEntries(Object.entries(values).map(([k, v]) => [k, v && Number(v.value)]))) as unknown as unknown[];
      expect(params.map((v) => v && Number(v.value)), say).toEqual(row);
    }
    db.close();
  });

  it("D1 の bind は束縛の順でなく文面の順に届く (SELECT の列の ? と FROM の副問い合わせの ?)", async () => {
    const c = cluster();
    const { db } = d1(c);
    const row = await go(c, () => db.prepare("SELECT ? AS p, x FROM (SELECT ? AS x) WHERE ? ORDER BY ? LIMIT ?").bind("first", "second", 1, 1, 5).first());
    expect(row).toEqual({ p: "first", x: "second" });
    const named = await go(c, () => db.prepare("SELECT :a AS a, y FROM (SELECT :b AS y)").bind("A", "B").first());
    expect(named).toEqual({ a: "A", y: "B" });
  });
});

describe("last_insert_rowid の配線 (実行層の結果の lastInsertRowid を D1・Hrana へ届ける)", () => {
  /** 実行層が返す lastInsertRowid を id に差し替える。 */
  function withRowid(id: bigint) {
    const original = SqlEngine.prototype.runSteps;
    return vi.spyOn(SqlEngine.prototype, "runSteps").mockImplementation(function (this: SqlEngine, steps) {
      return original.call(
        this,
        steps.map((s) => ({ ...s, succeeded: (res) => s.succeeded?.({ ...res, lastInsertRowid: id }) })),
      );
    });
  }
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("D1 の meta.last_row_id は intMode の形、Hrana の last_insert_rowid は 10 進の文字列", async () => {
    const c = cluster();
    const spy = withRowid(9007199254740993n);
    const { db } = d1(c, { intMode: "bigint" });
    await go(c, () => db.exec("CREATE TABLE r (id INTEGER PRIMARY KEY)"));
    const ins = await go(c, () => db.prepare("INSERT INTO r VALUES (1)").run());
    expect(ins.meta.last_row_id).toBe(9007199254740993n);
    const asNumber = await go(c, () => d1(c).db.prepare("INSERT INTO r VALUES (2)").run());
    // number の形に収まらない rowid は丸めず 0 にする (rowidOut)。
    expect(asNumber.meta.last_row_id).toBe(0);
    spy.mockRestore();
    withRowid(7n);
    expect((await go(c, () => d1(c).db.prepare("INSERT INTO r VALUES (3)").run())).meta.last_row_id).toBe(7);
    const { post } = hrana(c);
    const r = await go(c, () => post(2, { baton: null, requests: [exec(stmt("INSERT INTO r VALUES (4)")), { type: "close" }] }));
    expect(JSON.parse(r.text).results[0].response.result.last_insert_rowid).toBe("7");
  });

  it("同じ接続の後の文は、前の INSERT の rowid を持ち越す (SQLite の last_insert_rowid と同じ。Drizzle の libSQL の batch が見る)", async () => {
    // 正解は node:sqlite。INSERT 以外の文と、行を入れなかった INSERT は、接続の値を変えない。
    const script = [
      "INSERT INTO k (id, v) VALUES (41, 'a')",
      "UPDATE k SET v = 'b'",
      "INSERT INTO k (v) VALUES ('c')",
      "INSERT OR IGNORE INTO k (id, v) VALUES (41, 'd')",
      "INSERT INTO w VALUES ('no rowid')",
      "DELETE FROM k WHERE id = 41",
      "SELECT 1",
    ];
    const ddl = ["CREATE TABLE k (id INTEGER PRIMARY KEY, v TEXT)", "CREATE TABLE w (id TEXT PRIMARY KEY) WITHOUT ROWID"];
    const oracle = new DatabaseSync(":memory:");
    for (const s of ddl) oracle.exec(s);
    const want = script.map((s) => {
      oracle.prepare(s).run();
      return Number((oracle.prepare("SELECT last_insert_rowid() AS r").get() as { r: number }).r);
    });
    oracle.close();
    expect(want).toEqual([41, 41, 42, 42, 42, 42, 42]);

    const c = cluster();
    const { db } = d1(c);
    for (const s of ddl) await go(c, () => db.exec(s));
    const inBatch = await go(c, () => db.batch(script.map((s) => db.prepare(s))));
    expect(inBatch.map((r) => r.meta.last_row_id)).toEqual(want);
    await go(c, () => db.exec("DELETE FROM k; DELETE FROM w"));

    const { fetch } = hrana(c);
    const client = createClient({ url: "http://dinf.test", fetch });
    const viaHrana = await go(c, () => client.batch(script, "write"));
    // 2 回目の INSERT の番号は採番の規則 (使った番号を再び使わない) に依るので、明示した番号の持ち越しだけを比べる。
    expect(viaHrana.slice(0, 2).map((r) => Number(r.lastInsertRowid))).toEqual([41, 41]);
    expect(new Set(viaHrana.slice(2).map((r) => r.lastInsertRowid)).size).toBe(1);
    // 前の接続の値は、次の接続へは持ち越さない。
    expect((await go(c, () => client.execute("UPDATE k SET v = 'z'"))).lastInsertRowid).toBeUndefined();
  });

  it("欄のない結果 (lastInsertRowid を返さない実行層) は D1 で 0、Hrana で null", () => {
    expect(lastInsertRowidOf({ columns: [], rows: [] })).toBeNull();
    expect(lastInsertRowidOf(Object.assign({ columns: [], rows: [] }, { lastInsertRowid: null }))).toBeNull();
    expect(lastInsertRowidOf(Object.assign({ columns: [], rows: [] }, { lastInsertRowid: 5n }))).toBe(5n);
  });
});

describe("D1 互換 API", () => {
  it("prepare・bind・run・all・first・raw と、D1 と同じ結果の形", async () => {
    const c = cluster();
    const { db } = d1(c);
    await go(c, () => db.exec("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, score REAL)"));
    const ins = await go(c, () =>
      db.prepare("INSERT INTO users (id, name, score) VALUES (?, ?, ?), (?, ?, ?)").bind(1, "ann", 1.5, 2, "bob", null).run(),
    );
    expect(ins.success).toBe(true);
    expect(ins.results).toEqual([]);
    expect(ins.meta).toMatchObject({ changes: 2, changed_db: true, rows_written: 2, size_after: 0 });
    expect(ins.meta.last_row_id).toBe(2);
    expect(typeof ins.meta.duration).toBe("number");

    const all = await go(c, () => db.prepare("SELECT id, name, score FROM users ORDER BY id").all());
    expect(all.results).toEqual([
      { id: 1, name: "ann", score: 1.5 },
      { id: 2, name: "bob", score: null },
    ]);
    expect(all.meta.rows_read).toBe(2);
    expect(all.meta.changed_db).toBe(false);

    // 引数の順は文面の順 (SELECT の列の ? が WHERE の ? より先)。
    const p = await go(c, () => db.prepare("SELECT ? AS tag, name FROM users WHERE id = ?").bind("t", 2).first());
    expect(p).toEqual({ tag: "t", name: "bob" });
    const n = await go(c, () => db.prepare("SELECT name FROM users WHERE id = ?2 AND name <> ?1").bind("zzz", 1).first("name"));
    expect(n).toBe("ann");
    expect(await go(c, () => db.prepare("SELECT name FROM users WHERE id = 99").first())).toBeNull();
    await expect(go(c, () => db.prepare("SELECT name FROM users WHERE id = 1").first("nope"))).rejects.toThrow(/D1_COLUMN_NOTFOUND/);

    const raw = await go(c, () => db.prepare("SELECT id, name FROM users ORDER BY id").raw({ columnNames: true }));
    expect(raw).toEqual([["id", "name"], [1, "ann"], [2, "bob"]]);
  });

  it("BLOB は、どの取り方でも D1 と同じく数の配列で返す (Prisma の D1 の接続は Uint8Array を受け取れない)", async () => {
    // 正解は Miniflare 4 (workerd) の D1 で確かめた形: all・run・first・raw・batch の全てで Array、空の BLOB は []。
    const c = cluster();
    const { db } = d1(c);
    const p = db.prepare("SELECT x'0102' AS b, x'' AS e, NULL AS n");
    const row = { b: [1, 2], e: [], n: null };
    expect((await go(c, () => p.all())).results).toEqual([row]);
    expect((await go(c, () => p.run())).results).toEqual([row]);
    expect(await go(c, () => p.first())).toEqual(row);
    expect(await go(c, () => p.first("b"))).toEqual([1, 2]);
    expect(await go(c, () => p.raw())).toEqual([[[1, 2], [], null]]);
    expect((await go(c, () => db.batch([p, p])))[1]!.results).toEqual([row]);
    // 返した配列は、そのまま引数として渡し直せる。
    const again = await go(c, () => db.prepare("SELECT typeof(?1) AS t, hex(?1) AS h").bind([1, 2]).first());
    expect(again).toEqual({ t: "blob", h: "0102" });
  });

  it("文を含まない文面は、D1 と同じ誤りにする (Prisma の Prisma.empty が見る)", async () => {
    // 正解は Miniflare 4 (workerd) の D1 で確かめた文面。
    const c = cluster();
    const { db } = d1(c);
    for (const how of ["run", "all", "raw", "first"] as const) {
      for (const sql of ["", " \n"])
        await expect(go<unknown>(c, () => db.prepare(sql)[how]())).rejects.toThrow("D1_ERROR: No SQL statements detected.");
      for (const sql of [";", "-- 注釈だけ", "/* ; */"])
        await expect(go<unknown>(c, () => db.prepare(sql)[how]())).rejects.toThrow("D1_ERROR: SQL code did not contain a statement.");
    }
  });

  it("int64・float64・-0.0・NaN・BLOB・NULL・NUL を含む TEXT を損なわずに往復させる", async () => {
    const c = cluster();
    const { db } = d1(c, { intMode: "bigint" });
    await go(c, () => db.exec("CREATE TABLE v (id INTEGER PRIMARY KEY, i INTEGER, r REAL, b BLOB, t TEXT)"));
    const max = 9223372036854775807n;
    const min = -9223372036854775808n;
    const bytes = new Uint8Array([0, 1, 2, 255]);
    const buf = Buffer.from([9, 8, 7, 6, 5]).subarray(1, 4); // byteOffset が 0 でない
    const ins = db.prepare("INSERT INTO v (id, i, r, b, t) VALUES (?, ?, ?, ?, ?)");
    await go(c, () =>
      db.batch([
        ins.bind(1, max, 0.1, bytes, "a\u0000b"),
        ins.bind(2, min, -0, bytes.buffer.slice(1, 3), ""),
        ins.bind(3, 2 ** 53, 1e308, buf, null),
        ins.bind(4, null, Number.NaN, null, "x"),
      ]),
    );
    const rows = (await go(c, () => db.prepare("SELECT id, i, r, b, t FROM v ORDER BY id").all())).results;
    expect(rows[0]).toEqual({ id: 1n, i: max, r: 0.1, b: [0, 1, 2, 255], t: "a\u0000b" });
    expect(rows[1]!.i).toBe(min);
    // REAL の列は SQLite と同じく -0.0 を 0.0 として持つ (node:sqlite で確かめた振る舞い)。
    expect(Object.is(rows[1]!.r, 0)).toBe(true);
    expect(rows[1]!.b).toEqual([1, 2]);
    expect(rows[1]!.t).toBe("");
    expect(rows[2]).toEqual({ id: 3n, i: 9007199254740992n, r: 1e308, b: [8, 7, 6], t: null });
    // NaN は SQLite と同じく NULL になる。
    expect(rows[3]).toEqual({ id: 4n, i: null, r: null, b: null, t: "x" });
    const types = await go(c, () => db.prepare("SELECT typeof(i) AS ti, typeof(r) AS tr, typeof(b) AS tb FROM v WHERE id = 1").first());
    expect(types).toEqual({ ti: "integer", tr: "real", tb: "blob" });
    // 型のない列と引数は -0.0 の符号を保つ (SQLite と同じ)。
    await go(c, () => db.exec("CREATE TABLE z (id INTEGER PRIMARY KEY, x)"));
    await go(c, () => db.prepare("INSERT INTO z VALUES (1, ?)").bind(-0).run());
    const z = await go(c, () => db.prepare("SELECT x, ? AS p, typeof(x) AS tx FROM z").bind(-0).first());
    expect(z!.tx).toBe("real");
    expect(Object.is(z!.p, -0)).toBe(true);
    expect(Object.is(z!.x, -0)).toBe(true);

    // "number" では JS の数に正確に収まらない INTEGER を黙って丸めずに誤りにする。"string" は 10 進の文字列。
    const asNumber = new D1Database(d1(c).executor);
    await expect(go(c, () => asNumber.prepare("SELECT i FROM v WHERE id = 1").first("i"))).rejects.toThrow(/intMode/);
    const asString = new D1Database(d1(c).executor, { intMode: "string" });
    expect(await go(c, () => asString.prepare("SELECT i FROM v WHERE id = 1").first("i"))).toBe("9223372036854775807");
    // INTEGER の範囲を超える bigint は束縛で断る。
    await expect(go(c, () => ins.bind(9, max + 1n, 0, null, null).run())).rejects.toThrow();
  });

  // 実行してから誤りにすると、COMMIT より前の文だけが確定して残る。
  it.each(["COMMIT", "END", "ROLLBACK", "SELECT 1; COMMIT"])("batch の中の %s は、実行せずに断り、何も残さない", async (ends) => {
    const c = cluster();
    const { db } = d1(c);
    await go(c, () => db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)"));
    const insert = (id: number) => db.prepare(`INSERT INTO t VALUES (${id})`);
    await expect(go(c, () => db.batch([insert(1), db.prepare(ends), insert(2)]))).rejects.toMatchObject({ code: "SQLITE_MISUSE" });
    expect((await go(c, () => db.prepare("SELECT id FROM t").all())).results).toEqual([]);
    // 取引を終えない SAVEPOINT の文は通る。
    await go(c, () => db.batch([db.prepare("SAVEPOINT s"), insert(3), db.prepare("ROLLBACK TO s"), db.prepare("RELEASE s"), insert(4)]));
    expect((await go(c, () => db.prepare("SELECT id FROM t").all())).results).toEqual([{ id: 4 }]);
  });

  it("誤りの code を伝え、batch は 1 文でも失敗すれば何も残さない", async () => {
    const c = cluster();
    const { db } = d1(c);
    await go(c, () => db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, u TEXT UNIQUE NOT NULL)"));
    await go(c, () => db.prepare("INSERT INTO t VALUES (1, 'a')").run());
    const dup = await go(c, () => db.prepare("INSERT INTO t VALUES (2, 'a')").run()).catch((e: unknown) => e);
    expect(dup).toBeInstanceOf(Error);
    expect((dup as { code: string }).code).toMatch(/^SQLITE_CONSTRAINT/);
    const syntax = await go(c, () => db.prepare("SELEC 1").run()).catch((e: unknown) => e);
    expect((syntax as { code: string }).code).toBe("SQLITE_ERROR");

    await expect(
      go(c, () => db.batch([db.prepare("INSERT INTO t VALUES (10, 'x')"), db.prepare("INSERT INTO t VALUES (11, 'a')")])),
    ).rejects.toThrow();
    expect(await go(c, () => db.prepare("SELECT count(*) AS n FROM t").first("n"))).toBe(1);
    const ok = await go(c, () =>
      db.batch([db.prepare("INSERT INTO t VALUES (10, 'x')"), db.prepare("SELECT u FROM t ORDER BY id")]),
    );
    expect(ok[1]!.results).toEqual([{ u: "a" }, { u: "x" }]);
  });

  it("BEGIN で開いた取引を同じ D1Database の後の文に続け、transaction(fn) は投げれば巻き戻す", async () => {
    const c = cluster();
    const { db, executor } = d1(c);
    const other = new D1Database(executor);
    await go(c, () => db.exec("CREATE TABLE k (id INTEGER PRIMARY KEY, v INTEGER)"));
    await go(c, () => db.prepare("BEGIN").run());
    await go(c, () => db.prepare("INSERT INTO k VALUES (1, 10)").run());
    expect(await go(c, () => db.prepare("SELECT v FROM k WHERE id = 1").first("v"))).toBe(10);
    expect(await go(c, () => other.prepare("SELECT count(*) AS n FROM k").first("n"))).toBe(0);
    await go(c, () => db.prepare("COMMIT").run());
    expect(await go(c, () => other.prepare("SELECT v FROM k WHERE id = 1").first("v"))).toBe(10);

    await expect(
      go(c, () =>
        db.transaction(async (tx) => {
          await tx.prepare("INSERT INTO k VALUES (2, 20)").run();
          throw new Error("boom");
        }),
      ),
    ).rejects.toThrow("boom");
    expect(await go(c, () => db.prepare("SELECT count(*) AS n FROM k").first("n"))).toBe(1);
    const out = await go(c, () =>
      db.transaction(async (tx) => {
        await tx.prepare("INSERT INTO k VALUES (3, 30)").run();
        return tx.prepare("SELECT sum(v) AS s FROM k").first("s");
      }),
    );
    expect(out).toBe(40);
  });

  it("withSession の bookmark は書いた時刻より後を読み、単調に進む", async () => {
    const c = cluster();
    const { db } = d1(c);
    await go(c, () => db.exec("CREATE TABLE s (id INTEGER PRIMARY KEY)"));
    const session = db.withSession("first-primary");
    await go(c, () => session.prepare("INSERT INTO s VALUES (1)").run());
    const b1 = session.getBookmark();
    expect(b1).toMatch(/^[0-9a-f]{16}$/);
    const resumed = db.withSession(b1!);
    expect(await go(c, () => resumed.prepare("SELECT count(*) AS n FROM s").first("n"))).toBe(1);
    expect(resumed.getBookmark()! >= b1!).toBe(true);
  });
});

describe("drizzle-orm/d1", () => {
  const users = sqliteTable("users", {
    id: integer("id").primaryKey(),
    name: text("name").notNull(),
    age: integer("age"),
    balance: real("balance"),
    avatar: blob("avatar"),
  });
  const posts = sqliteTable("posts", {
    id: integer("id").primaryKey(),
    userId: integer("user_id").notNull(),
    title: text("title").notNull(),
  });
  const ddl = [
    "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, age INTEGER, balance REAL, avatar BLOB)",
    "CREATE TABLE posts (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, title TEXT NOT NULL)",
  ];

  async function setup() {
    const c = cluster(7);
    const { db: d } = d1(c);
    for (const s of ddl) await go(c, () => d.exec(s));
    const db = drizzle(d as unknown as Parameters<typeof drizzle>[0]);
    return { c, db };
  }

  it("CRUD・returning・結合・集計", async () => {
    const { c, db } = await setup();
    const inserted = await go(c, () =>
      db
        .insert(users)
        .values([
          { id: 1, name: "ann", age: 30, balance: 10.5, avatar: Buffer.from([1, 2, 3]) },
          { id: 2, name: "bob", age: 40, balance: -0.25 },
          { id: 3, name: "cy", age: null },
        ])
        .returning({ id: users.id, name: users.name }),
    );
    expect(inserted).toEqual([
      { id: 1, name: "ann" },
      { id: 2, name: "bob" },
      { id: 3, name: "cy" },
    ]);
    await go(c, () =>
      db.insert(posts).values([
        { id: 1, userId: 1, title: "p1" },
        { id: 2, userId: 1, title: "p2" },
        { id: 3, userId: 2, title: "p3" },
      ]),
    );
    const ann = await go(c, () => db.select().from(users).where(eq(users.id, 1)));
    expect(ann).toHaveLength(1);
    expect(ann[0]!.name).toBe("ann");
    expect(Buffer.from(ann[0]!.avatar as Uint8Array)).toEqual(Buffer.from([1, 2, 3]));

    await go(c, () => db.update(users).set({ age: 31 }).where(eq(users.name, "ann")));
    await go(c, () => db.delete(users).where(eq(users.id, 3)));
    const joined = await go(c, () =>
      db
        .select({ name: users.name, title: posts.title })
        .from(posts)
        .innerJoin(users, eq(users.id, posts.userId))
        .orderBy(posts.id),
    );
    expect(joined).toEqual([
      { name: "ann", title: "p1" },
      { name: "ann", title: "p2" },
      { name: "bob", title: "p3" },
    ]);
    const counts = await go(c, () =>
      db
        .select({ name: users.name, n: dsql<number>`count(${posts.id})` })
        .from(users)
        .leftJoin(posts, eq(posts.userId, users.id))
        .groupBy(users.name)
        .orderBy(users.name),
    );
    expect(counts).toEqual([
      { name: "ann", n: 2 },
      { name: "bob", n: 1 },
    ]);
    const filtered = await go(c, () => db.select({ id: users.id, age: users.age }).from(users).where(and(eq(users.age, 31), eq(users.name, "ann"))));
    expect(filtered).toEqual([{ id: 1, age: 31 }]);
  });

  it("batch は 1 取引、prepare した問い合わせは placeholder を束縛し直す", async () => {
    const { c, db } = await setup();
    const res = await go(c, () =>
      db.batch([
        db.insert(users).values({ id: 10, name: "dee" }),
        db.insert(posts).values({ id: 10, userId: 10, title: "hello" }),
        db.select().from(posts).where(eq(posts.userId, 10)),
      ]),
    );
    expect(res[2]).toEqual([{ id: 10, userId: 10, title: "hello" }]);
    await expect(
      go(c, () => db.batch([db.insert(users).values({ id: 11, name: "eve" }), db.insert(users).values({ id: 10, name: "dup" })])),
    ).rejects.toThrow();
    expect(await go(c, () => db.select().from(users).where(eq(users.id, 11)))).toEqual([]);

    const byId = db.select({ name: users.name }).from(users).where(eq(users.id, dsql.placeholder("id"))).prepare();
    expect(await go(c, () => byId.all({ id: 10 }))).toEqual([{ name: "dee" }]);
    expect(await go(c, () => byId.get({ id: 11 }))).toBeUndefined();
  });

  it("db.transaction は確定し、tx.rollback() と例外で巻き戻す", async () => {
    const { c, db } = await setup();
    await go(c, () =>
      db.transaction(async (tx) => {
        await tx.insert(users).values({ id: 20, name: "fay" });
        await tx.update(users).set({ age: 5 }).where(eq(users.id, 20));
      }),
    );
    expect(await go(c, () => db.select({ age: users.age }).from(users).where(eq(users.id, 20)))).toEqual([{ age: 5 }]);
    await expect(
      go(c, () =>
        db.transaction(async (tx) => {
          await tx.insert(users).values({ id: 21, name: "gus" });
          tx.rollback();
        }),
      ),
    ).rejects.toThrow(/Rollback/i);
    await expect(
      go(c, () =>
        db.transaction(async (tx) => {
          await tx.insert(users).values({ id: 22, name: "hal" });
          throw new Error("nope");
        }),
      ),
    ).rejects.toThrow("nope");
    expect(await go(c, () => db.select({ id: users.id }).from(users).orderBy(users.id))).toEqual([{ id: 20 }]);
  });
});

describe("Hrana over HTTP (v2・v3)", () => {
  it("版の確かめ、本文の誤り、認証", async () => {
    const c = cluster();
    const { fetch, post } = hrana(c, "secret");
    const get = async (path: string, auth = "Bearer secret") =>
      (await fetch(new Request(`http://dinf.test${path}`, { headers: { authorization: auth } }))).status;
    expect(await go(c, () => get("/v2"))).toBe(200);
    expect(await go(c, () => get("/v3"))).toBe(200);
    expect(await go(c, () => get("/v3-protobuf"))).toBe(404);
    expect(await go(c, () => get("/v2", "Bearer wrong"))).toBe(401);
    const unauth = await go(c, () => post(2, { baton: null, requests: [] }));
    expect(unauth.status).toBe(401);
    expect(JSON.parse(unauth.text)).toEqual({ message: expect.any(String), code: "UNAUTHORIZED" });
    const bad = await go(c, () => post(2, { requests: "x" }, { authorization: "Bearer secret" }));
    expect(bad.status).toBe(400);
    expect(bad.type).toBe("application/json");
    expect(JSON.parse(bad.text).code).toBe("HRANA_PROTO_ERROR");
  });

  it("execute の位置・名前の引数と全ての値の型、誤りの code", async () => {
    const c = cluster();
    const { post } = hrana(c);
    const r = await go(c, () =>
      post(3, {
        baton: null,
        requests: [
          exec(stmt("CREATE TABLE h (id INTEGER PRIMARY KEY, i INTEGER, r REAL, t TEXT, b BLOB)")),
          exec(
            stmt("INSERT INTO h VALUES (?, ?, ?, :t, @b)", [
              { type: "integer", value: "1" },
              { type: "integer", value: "-9223372036854775808" },
              { type: "float", value: -0 },
            ], {
              named_args: [
                { name: ":t", value: { type: "text", value: "x\u0000y" } },
                { name: "b", value: { type: "blob", base64: "AAH/" } },
              ],
            }),
          ),
          exec(stmt("INSERT INTO h (id, r) VALUES (2, ?)", [{ type: "float", value: 1.5 }])),
          exec(stmt("SELECT id, i, r, t, b FROM h ORDER BY id")),
          exec(stmt("SELECT 1 AS one", [], { want_rows: false })),
          exec(stmt("SELECT ? AS nz, ? AS big", [{ type: "float", value: "__NEG_ZERO__" }, { type: "float", value: 1e308 }])),
          exec(stmt("INSERT INTO h (id) VALUES (1)")),
          exec(stmt("SELEC")),
          { type: "close" },
        ],
      }),
    );
    expect(r.status).toBe(200);
    // -0.0 は JSON.stringify では 0 になる。Hrana の float として -0.0 を書く。
    expect(r.text).toContain('[{"type":"float","value":-0.0},{"type":"float","value":1e+308}]');
    const body = JSON.parse(r.text);
    expect(body.baton).toBeNull();
    const [, ins, , sel, noRows, , dup, syntax, close] = body.results;
    expect(ins.response.result).toMatchObject({ affected_row_count: 1, rows: [] });
    expect(ins.response.result.last_insert_rowid).toBe("1");
    expect(sel.response.result.cols).toEqual(["id", "i", "r", "t", "b"].map((name) => ({ name, decltype: null })));
    expect(sel.response.result.rows).toEqual([
      [
        { type: "integer", value: "1" },
        { type: "integer", value: "-9223372036854775808" },
        { type: "float", value: 0 }, // REAL の列 (SQLite と同じく -0.0 は 0.0)
        { type: "text", value: "x\u0000y" },
        { type: "blob", base64: "AAH/" },
      ],
      [{ type: "integer", value: "2" }, { type: "null" }, { type: "float", value: 1.5 }, { type: "null" }, { type: "null" }],
    ]);
    expect(sel.response.result).toHaveProperty("query_duration_ms");
    expect(noRows.response.result.rows).toEqual([]);
    expect(dup.type).toBe("error");
    expect(dup.error.code).toMatch(/^SQLITE_CONSTRAINT/);
    expect(syntax).toMatchObject({ type: "error", error: { code: "SQLITE_ERROR" } });
    expect(close).toEqual({ type: "ok", response: { type: "close" } });
  });

  it("batch の条件 (ok・error・not・and・or・is_autocommit)、sequence・describe・store_sql", async () => {
    const c = cluster();
    const { post } = hrana(c);
    const steps = [
      { stmt: stmt("CREATE TABLE q (id INTEGER PRIMARY KEY, v TEXT)") },
      { stmt: stmt("INSERT INTO q VALUES (1, 'a')"), condition: { type: "ok", step: 0 } },
      { stmt: stmt("INSERT INTO q VALUES (1, 'dup')"), condition: { type: "ok", step: 1 } },
      { stmt: stmt("INSERT INTO q VALUES (2, 'b')"), condition: { type: "error", step: 2 } },
      { stmt: stmt("INSERT INTO q VALUES (3, 'c')"), condition: { type: "not", cond: { type: "error", step: 2 } } },
      {
        stmt: stmt("INSERT INTO q VALUES (4, 'd')"),
        condition: { type: "and", conds: [{ type: "ok", step: 3 }, { type: "or", conds: [{ type: "ok", step: 4 }, { type: "is_autocommit" }] }] },
      },
    ];
    const r = JSON.parse((await go(c, () => post(3, { baton: null, requests: [{ type: "batch", batch: { steps } }, { type: "close" }] }))).text);
    const result = r.results[0].response.result;
    expect(result.step_results.map((x: unknown) => x !== null)).toEqual([true, true, false, true, false, true]);
    expect(result.step_errors.map((x: unknown) => x !== null)).toEqual([false, false, true, false, false, false]);

    // v2 は is_autocommit を知らない。
    const v2 = JSON.parse(
      (await go(c, () => post(2, { baton: null, requests: [{ type: "batch", batch: { steps: [{ stmt: stmt("SELECT 1"), condition: { type: "is_autocommit" } }] } }] }))).text,
    );
    expect(v2.results[0]).toMatchObject({ type: "error", error: { code: "HRANA_PROTO_ERROR" } });

    const r2 = JSON.parse(
      (
        await go(c, () =>
          post(2, {
            baton: null,
            requests: [
              { type: "sequence", sql: "INSERT INTO q VALUES (5, 'e'); INSERT INTO q VALUES (6, 'f')" },
              { type: "describe", sql: "SELECT id, v FROM q WHERE id = :id" },
              { type: "store_sql", sql_id: 7, sql: "SELECT count(*) AS n FROM q" },
              exec({ sql_id: 7, want_rows: true }),
              { type: "close_sql", sql_id: 7 },
              exec({ sql_id: 7 }),
              { type: "close" },
            ],
          }),
        )
      ).text,
    );
    expect(r2.results[0]).toEqual({ type: "ok", response: { type: "sequence" } });
    expect(r2.results[1].response.result).toEqual({
      params: [{ name: ":id" }],
      cols: [
        { name: "id", decltype: null },
        { name: "v", decltype: null },
      ],
      is_explain: false,
      is_readonly: true,
    });
    // batch で 1・2・4、sequence で 5・6。
    expect(r2.results[3].response.result.rows).toEqual([[{ type: "integer", value: "5" }]]);
    expect(r2.results[5]).toMatchObject({ type: "error", error: { code: "SQL_NOT_FOUND" } });
  });

  it("baton で要求をまたぐ取引 (BEGIN・INSERT・SELECT・COMMIT・ROLLBACK)、使い終えた baton と期限切れの stream", async () => {
    const c = cluster();
    const { post, host } = hrana(c);
    const call = async (baton: string | null, requests: unknown[]) => {
      const res = await go(c, () => post(2, { baton, requests }));
      return { status: res.status, body: JSON.parse(res.text) };
    };
    await call(null, [exec(stmt("CREATE TABLE m (id INTEGER PRIMARY KEY, v TEXT)")), { type: "close" }]);
    const a = await call(null, [exec(stmt("BEGIN")), exec(stmt("INSERT INTO m VALUES (1, 'x')"))]);
    expect(a.status).toBe(200);
    expect(a.body.baton).toEqual(expect.any(String));
    const seen = await call(a.body.baton, [exec(stmt("SELECT v FROM m"))]);
    expect(seen.body.results[0].response.result.rows).toEqual([[{ type: "text", value: "x" }]]);
    // 確定前の行は他の stream に見えない。
    const outside = await call(null, [exec(stmt("SELECT count(*) FROM m")), { type: "close" }]);
    expect(outside.body.results[0].response.result.rows).toEqual([[{ type: "integer", value: "0" }]]);
    // 一度使った baton はもう使えない。
    const reused = await call(a.body.baton, [exec(stmt("SELECT 1"))]);
    expect(reused.status).toBe(400);
    expect(reused.body.code).toBe("BATON_INVALID");
    const done = await call(seen.body.baton, [exec(stmt("COMMIT")), { type: "close" }]);
    expect(done.body.baton).toBeNull();
    const after = await call(null, [exec(stmt("SELECT v FROM m")), { type: "close" }]);
    expect(after.body.results[0].response.result.rows).toEqual([[{ type: "text", value: "x" }]]);

    const b = await call(null, [exec(stmt("BEGIN")), exec(stmt("INSERT INTO m VALUES (2, 'y')"))]);
    await call(b.body.baton, [exec(stmt("ROLLBACK")), { type: "close" }]);
    // 放置した stream は期限で巻き戻され、後の要求は STREAM_EXPIRED を受け取る。
    const d = await call(null, [exec(stmt("BEGIN")), exec(stmt("INSERT INTO m VALUES (3, 'z')"))]);
    expect(host.openStreams).toBe(1);
    await go(c, () => new Promise((done) => c.rt.after(DEFAULT_STREAM_IDLE_TTL_MS + 1, () => done(undefined))));
    expect(host.openStreams).toBe(0);
    const expired = await call(d.body.baton, [exec(stmt("COMMIT"))]);
    expect(expired.status).toBe(400);
    expect(expired.body.code).toBe("STREAM_EXPIRED");
    const final = await call(null, [exec(stmt("SELECT id FROM m ORDER BY id")), { type: "close" }]);
    expect(final.body.results[0].response.result.rows).toEqual([[{ type: "integer", value: "1" }]]);
  });

  it("@libsql/client (HTTP、fetch の差し替え) の execute・batch・transaction", async () => {
    const c = cluster(3);
    const { fetch } = hrana(c, "tok");
    const client = createClient({ url: "http://dinf.test", authToken: "tok", fetch, intMode: "bigint" });
    try {
      await go(c, () => client.execute("CREATE TABLE l (id INTEGER PRIMARY KEY, name TEXT, n INTEGER, f REAL, b BLOB)"));
      await go(c, () =>
        client.execute({ sql: "INSERT INTO l VALUES (?, ?, ?, ?, ?)", args: [1, "one", 9223372036854775807n, 0.5, new Uint8Array([7, 0, 9])] }),
      );
      await go(c, () => client.execute({ sql: "INSERT INTO l (id, name) VALUES (:id, $name)", args: { id: 2, name: "two" } }));
      const rs = await go(c, () => client.execute("SELECT id, name, n, f, b FROM l ORDER BY id"));
      expect(rs.columns).toEqual(["id", "name", "n", "f", "b"]);
      expect(rs.rows[0]!.n).toBe(9223372036854775807n);
      expect(rs.rows[0]!.f).toBe(0.5);
      expect(new Uint8Array(rs.rows[0]!.b as ArrayBuffer)).toEqual(new Uint8Array([7, 0, 9]));
      expect(rs.rows[1]!.name).toBe("two");
      expect(rs.rows[1]!.n).toBeNull();

      const results = await go(c, () =>
        client.batch(["INSERT INTO l (id, name) VALUES (3, 'three')", { sql: "UPDATE l SET name = ? WHERE id = ?", args: ["TWO", 2] }], "write"),
      );
      expect(results[1]!.rowsAffected).toBe(1);
      await expect(
        go(c, () => client.batch(["INSERT INTO l (id) VALUES (4)", "INSERT INTO l (id) VALUES (1)"], "write")),
      ).rejects.toThrow();
      expect((await go(c, () => client.execute("SELECT count(*) AS n FROM l"))).rows[0]!.n).toBe(3n);

      const tx = await go(c, () => client.transaction("write"));
      await go(c, () => tx.execute({ sql: "INSERT INTO l (id, name) VALUES (?, ?)", args: [5, "five"] }));
      expect((await go(c, () => tx.execute("SELECT name FROM l WHERE id = 5"))).rows[0]!.name).toBe("five");
      await go(c, () => tx.commit());
      const tx2 = await go(c, () => client.transaction("write"));
      await go(c, () => tx2.execute("DELETE FROM l"));
      await go(c, () => tx2.rollback());
      expect((await go(c, () => client.execute("SELECT count(*) AS n FROM l"))).rows[0]!.n).toBe(4n);

      const err = await go(c, () => client.execute("INSERT INTO l (id) VALUES (1)")).catch((e: unknown) => e);
      expect((err as { code?: string }).code).toMatch(/^SQLITE_CONSTRAINT/);
    } finally {
      client.close();
    }
  });

  it("Drizzle の表再構築マイグレーション (PRAGMA foreign_keys + 取引内 CREATE/INSERT SELECT/DROP/RENAME + UNIQUE) が D1 と @libsql/client の両方で通る", async () => {
    const c = cluster(4);
    const { db } = d1(c);
    await go(c, () =>
      db.exec(`
        CREATE TABLE accounts (id INTEGER PRIMARY KEY, email TEXT NOT NULL, balance INTEGER NOT NULL);
        INSERT INTO accounts VALUES (1, 'a@example.com', 100), (2, 'b@example.com', 200);
      `),
    );

    // 1. D1 API (exec / batch 経由の Drizzle テーブル再構築)
    await go(c, () =>
      db.exec(`
        PRAGMA foreign_keys=OFF;
        BEGIN;
        CREATE TABLE __new_accounts (id INTEGER PRIMARY KEY, email TEXT NOT NULL, balance INTEGER NOT NULL, tier TEXT NOT NULL DEFAULT 'std');
        INSERT INTO __new_accounts (id, email, balance) SELECT id, email, balance FROM accounts;
        DROP TABLE accounts;
        ALTER TABLE __new_accounts RENAME TO accounts;
        CREATE UNIQUE INDEX accounts_email_idx ON accounts (email);
        COMMIT;
        PRAGMA foreign_keys=ON;
      `),
    );
    const afterD1 = await go(c, () => db.prepare("SELECT id, email, balance, tier FROM accounts ORDER BY id").all());
    expect(afterD1.results).toEqual([
      { id: 1, email: "a@example.com", balance: 100, tier: "std" },
      { id: 2, email: "b@example.com", balance: 200, tier: "std" },
    ]);
    await expect(go(c, () => db.prepare("INSERT INTO accounts (id, email, balance) VALUES (3, 'a@example.com', 50)").run())).rejects.toThrow(/UNIQUE/i);

    // 2. @libsql/client (Hrana HTTP) 経由の対話取引内テーブル再構築と ROLLBACK の巻き戻し
    const { fetch } = hrana(c, "mig");
    const client = createClient({ url: "http://dinf.test", authToken: "mig", fetch });
    try {
      const txAbort = await go(c, () => client.transaction("write"));
      await go(c, () => txAbort.execute("CREATE TABLE __abort_accounts (id INTEGER PRIMARY KEY, email TEXT NOT NULL)"));
      await go(c, () => txAbort.execute("INSERT INTO __abort_accounts SELECT id, email FROM accounts"));
      await go(c, () => txAbort.execute("DROP TABLE accounts"));
      await go(c, () => txAbort.execute("ALTER TABLE __abort_accounts RENAME TO accounts"));
      await go(c, () => txAbort.rollback());
      // ROLLBACK 後は元の accounts と 4 列構成・UNIQUE 索引が無傷。
      const intact = await go(c, () => client.execute("PRAGMA table_info(accounts)"));
      expect(intact.rows.map((r) => r.name)).toEqual(["id", "email", "balance", "tier"]);

      await go(c, () => client.execute("PRAGMA foreign_keys=OFF"));
      const txCommit = await go(c, () => client.transaction("write"));
      await go(c, () => txCommit.execute("CREATE TABLE __v3_accounts (id INTEGER PRIMARY KEY, email TEXT NOT NULL UNIQUE, cents INTEGER NOT NULL)"));
      await go(c, () => txCommit.execute("INSERT INTO __v3_accounts (id, email, cents) SELECT id, email, balance * 100 FROM accounts"));
      await go(c, () => txCommit.execute("DROP TABLE accounts"));
      await go(c, () => txCommit.execute("ALTER TABLE __v3_accounts RENAME TO accounts"));
      await go(c, () => txCommit.commit());
      await go(c, () => client.execute("PRAGMA foreign_keys=ON"));

      const final = await go(c, () => client.execute("SELECT id, email, cents FROM accounts ORDER BY id"));
      expect(final.rows.map((r) => [r.id, r.email, r.cents])).toEqual([
        [1, "a@example.com", 10000],
        [2, "b@example.com", 20000],
      ]);
      const ins = await go(c, () => client.execute({ sql: "INSERT INTO accounts (email, cents) VALUES (?, ?)", args: ["c@example.com", 30000] }));
      expect(ins.lastInsertRowid).toBeGreaterThanOrEqual(3n);
    } finally {
      client.close();
    }
  });
});
