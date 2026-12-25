// 取引の外で始めた SAVEPOINT は、それ自体が取引を開く。最も外側を RELEASE すると、COMMIT と同じく確定する (SQLite)。
//
// RELEASE が確定しないと、書いた行がいつまでも他から見えず、後の ROLLBACK で消える。文を受け取るどの入口でも確かめる:
// SqlEngine、同じ isolate の接続 (Service Binding の向こうの接続も同じ EngineSession)、D1 互換 API、Hrana (@libsql/client)。
import { createClient } from "@libsql/client/http";
import { afterEach, describe, expect, it } from "vitest";
import { D1Database } from "../src/api/d1-api";
import { EngineExecutor } from "../src/api/executor";
import { handleHrana, LocalHranaHost } from "../src/api/hrana";
import { ConflictError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { SqliteOracle, compareStrictResults } from "./oracle/sqlite-oracle";
import { SimCluster } from "./sim/sim-cluster";

const clusters: SimCluster<V2CoprocessorPlan>[] = [];
afterEach(() => {
  while (clusters.length) clusters.pop()!.close();
});
function cluster(regions: 1 | 4 = 4) {
  const c = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions, splitTables: [1, 2], coprocessorRunner: runV2Coprocessor });
  clusters.push(c);
  return c;
}
const ints = (rows: readonly (readonly ({ value: unknown } | null)[])[]) => rows.map((r) => Number(r[0]!.value));

/** 1 文ずつ流し、答え・誤り・取引の中かどうかが SQLite と同じかを見る。 */
const SCRIPTS: Record<string, string[]> = {
  "最も外側の RELEASE は確定する": ["SAVEPOINT s", "INSERT INTO t VALUES (1)", "RELEASE s", "BEGIN", "INSERT INTO t VALUES (2)", "ROLLBACK"],
  "内側の RELEASE は確定しない": ["SAVEPOINT a", "INSERT INTO t VALUES (1)", "SAVEPOINT b", "INSERT INTO t VALUES (2)", "RELEASE b", "ROLLBACK TO a", "RELEASE a"],
  "外側を RELEASE すると、内側もまとめて確定する": ["SAVEPOINT a", "SAVEPOINT b", "INSERT INTO t VALUES (1)", "RELEASE a", "RELEASE b"],
  "BEGIN の中の SAVEPOINT は、RELEASE しても取引が続く": ["BEGIN", "SAVEPOINT s", "INSERT INTO t VALUES (1)", "RELEASE s", "ROLLBACK"],
  "SAVEPOINT で開いた取引も COMMIT・ROLLBACK で終わる": [
    "SAVEPOINT s", "INSERT INTO t VALUES (1)", "BEGIN", "COMMIT", "RELEASE s", "SAVEPOINT s", "INSERT INTO t VALUES (2)", "ROLLBACK", "RELEASE s",
  ],
  "同じ名前は、内側のものから外す": ["SAVEPOINT s", "INSERT INTO t VALUES (1)", "SAVEPOINT S", "INSERT INTO t VALUES (2)", "ROLLBACK TO s", "RELEASE s", "RELEASE s"],
  "COMMIT した後の BEGIN は、前の SAVEPOINT の影響を受けない": ["SAVEPOINT s", "COMMIT", "BEGIN", "SAVEPOINT s", "INSERT INTO t VALUES (1)", "RELEASE s", "ROLLBACK"],
  "DDL も RELEASE で公開する": ["SAVEPOINT s", "CREATE TABLE u (x)", "INSERT INTO u VALUES (1)", "RELEASE s", "SELECT * FROM u"],
};

describe("SAVEPOINT で開いた取引", () => {
  for (const regions of [1, 4] as const)
    for (const [title, script] of Object.entries(SCRIPTS))
      it(`${regions}R: ${title}`, async () => {
        const c = cluster(regions);
        const engine = new SqlEngine(c.client);
        const other = new SqlEngine(c.client);
        const oracle = new SqliteOracle();
        for (const sql of ["CREATE TABLE t (x)", ...script, "SELECT x FROM t ORDER BY x"]) {
          const expected = await Promise.resolve().then(() => oracle.run(sql)).catch((e: Error) => e);
          const actual = await c.run(engine.run(sql)).catch((e: Error) => e);
          if (expected instanceof Error) expect(actual, sql).toMatchObject({ message: expected.message });
          else {
            if (actual instanceof Error) throw actual;
            expect(compareStrictResults(expected, actual), sql).toMatchObject({ ok: true });
          }
          expect(engine.inTransaction(), sql).toBe(oracle.db.isTransaction);
        }
        // 確定した行は、別の接続からも見える。
        const all = "SELECT x FROM t ORDER BY x";
        expect(ints((await c.run(other.run(all))).rows)).toEqual(ints(oracle.run(all).rows));
        oracle.close();
      });

  it("RELEASE の確定が競合で失敗すれば、その文が誤りになり、取引は終わっている", async () => {
    const c = cluster();
    const a = new SqlEngine(c.client);
    const b = new SqlEngine(c.client);
    await c.run(a.run("CREATE TABLE t (id INTEGER PRIMARY KEY, v)"));
    await c.run(a.run("INSERT INTO t VALUES (1, 0), (2, 0)"));
    await c.run(a.run("SAVEPOINT s"));
    await c.run(a.run("SELECT v FROM t WHERE id = 1"));
    await c.run(b.run("UPDATE t SET v = 5 WHERE id = 1"));
    await c.run(a.run("UPDATE t SET v = 9 WHERE id = 2"));
    await expect(c.run(a.run("RELEASE s"))).rejects.toBeInstanceOf(ConflictError);
    expect(a.inTransaction()).toBe(false);
    // もう一度 RELEASE しても、確定したことにはしない。定型の後始末の ROLLBACK は COMMIT の失敗の後と同じく受け取る。
    await expect(c.run(a.run("RELEASE s"))).rejects.toThrow("no such savepoint: s");
    await expect(c.run(b.run("SAVEPOINT s"))).resolves.toBeDefined();
    await c.run(b.run("RELEASE s"));
    expect(ints((await c.run(a.run("SELECT v FROM t ORDER BY id"))).rows)).toEqual([5, 0]);
    // 2 回目は別の行で競合させる。id = 1 は上の競合で「取り合いの多いキー」として覚えられ、次に鍵で読む取引が助言ロックを取る
    // (Q2d) ので、b の書込はそれを待ち、競合にならない。
    await c.run(a.run("SAVEPOINT s"));
    await c.run(a.run("SELECT v FROM t WHERE id = 2"));
    await c.run(b.run("UPDATE t SET v = 6 WHERE id = 2"));
    await c.run(a.run("UPDATE t SET v = 9 WHERE id = 1"));
    await expect(c.run(a.run("RELEASE s"))).rejects.toBeInstanceOf(ConflictError);
    await c.run(a.run("ROLLBACK"));
    expect(ints((await c.run(a.run("SELECT v FROM t ORDER BY id"))).rows)).toEqual([5, 6]);
  });
});

describe("入口ごとの SAVEPOINT … RELEASE", () => {
  const setup = async () => {
    const c = cluster();
    const executor = new EngineExecutor(c.client, { runtime: c.rt });
    await c.run(executor.execute({ sql: "CREATE TABLE t (x)" }));
    const count = async () => ints((await c.run(executor.execute({ sql: "SELECT count(*) FROM t" }))).rows)[0];
    return { c, executor, count };
  };

  it("1 回の呼び出しに収めた複数の文は、自動確定の入口でも通る", async () => {
    const { c, executor, count } = await setup();
    await c.run(executor.execute({ sql: "SAVEPOINT s; INSERT INTO t VALUES (1); RELEASE s" }));
    expect(await count()).toBe(1);
    await expect(c.run(executor.execute({ sql: "SAVEPOINT s; INSERT INTO t VALUES (2)" }))).rejects.toThrow("open a session");
    expect(await count()).toBe(1);
    // batch は自分の取引を持つので、その中の RELEASE は batch を終わらせない。
    await c.run(executor.batch(["SAVEPOINT s", "INSERT INTO t VALUES (3)", "RELEASE s", "INSERT INTO t VALUES (4)"].map((sql) => ({ sql }))));
    expect(await count()).toBe(3);
  });

  it("接続 (Service Binding の接続と同じもの)", async () => {
    const { c, executor, count } = await setup();
    const session = await executor.openSession();
    expect((await c.run(session.execute({ sql: "SAVEPOINT s" }))).inTransaction).toBe(true);
    await c.run(session.execute({ sql: "INSERT INTO t VALUES (1)" }));
    const released = await c.run(session.execute({ sql: "RELEASE s" }));
    expect(released.inTransaction).toBe(false);
    // 確定した時刻が bookmark に載るので、それを渡した別の接続は必ず読める。
    const read = await c.run(executor.execute({ sql: "SELECT x FROM t" }, { bookmark: released.bookmark }));
    expect(ints(read.rows)).toEqual([1]);
    await c.run(session.close());
    expect(await count()).toBe(1);
  });

  it("D1 互換 API は、RELEASE の後で接続を手放す", async () => {
    const { c, executor, count } = await setup();
    const db = new D1Database(executor);
    const run = (sql: string) => c.run((async () => db.prepare(sql).run())());
    for (const sql of ["SAVEPOINT s", "INSERT INTO t VALUES (1)", "RELEASE s"]) await run(sql);
    expect(await count()).toBe(1);
    await run("INSERT INTO t VALUES (2)");
    expect(await count()).toBe(2);
    // 開いた取引の中の BEGIN は誤りになるだけで、取引は続く。
    await run("BEGIN");
    await run("INSERT INTO t VALUES (3)");
    await expect(run("BEGIN")).rejects.toThrow("cannot start a transaction within a transaction");
    await run("COMMIT");
    expect(await count()).toBe(3);
  });

  it("Hrana (@libsql/client)", async () => {
    const { c, executor, count } = await setup();
    const host = new LocalHranaHost({ runtime: c.rt, openSession: () => executor.openSession() });
    const client = createClient({
      url: "http://dinf.test",
      fetch: async (input: Request | string | URL, init?: RequestInit) =>
        (await handleHrana(input instanceof Request ? input : new Request(input, init), { local: host, route: () => host }))!,
    });
    await c.run(client.executeMultiple("SAVEPOINT s; INSERT INTO t VALUES (1); RELEASE s;"));
    expect(await count()).toBe(1);
    const tx = await c.run(client.transaction("write"));
    await c.run(tx.executeMultiple("SAVEPOINT s; INSERT INTO t VALUES (2); RELEASE s;"));
    await c.run(tx.rollback());
    expect(await count()).toBe(1);
    client.close();
  });
});

describe("取引の中の DDL と SAVEPOINT", () => {
  // DDL の前の版は、戻れる SAVEPOINT があるときだけ残す。残し損ねると、ROLLBACK TO で表や列が戻らない。
  for (let seed = 1; seed <= 12; seed++)
    it(`でたらめな順の DDL・書込・SAVEPOINT・ROLLBACK TO・RELEASE が SQLite と一致する (seed ${seed})`, async () => {
      const c = cluster();
      const engine = new SqlEngine(c.client);
      const oracle = new SqliteOracle();
      let x = seed * 7919;
      const pick = (n: number) => (x = (x * 48271) % 2147483647) % n;
      let made = 0;
      const step = (): string => {
        const table = `t${pick(4)}`;
        const mark = `s${pick(3)}`;
        switch (pick(10)) {
          case 0: case 1: return `CREATE TABLE ${table} (a, b)`;
          case 2: return `DROP TABLE ${table}`;
          case 3: return `ALTER TABLE ${table} ADD COLUMN c${made++} DEFAULT ${made}`;
          case 4: return `INSERT INTO ${table} (a) VALUES (${made++})`;
          case 5: return `CREATE UNIQUE INDEX i${pick(3)} ON ${table} (a)`;
          case 6: case 7: return `SAVEPOINT ${mark}`;
          case 8: return `ROLLBACK TO ${mark}`;
          default: return `RELEASE ${mark}`;
        }
      };
      const both = async (sql: string) => {
        const expected = await Promise.resolve().then(() => oracle.run(sql)).catch((e: Error) => e);
        const actual = await c.run(engine.run(sql)).catch((e: Error) => e);
        expect(actual instanceof Error, `${sql}: ${String(actual)}`).toBe(expected instanceof Error);
        if (!(expected instanceof Error) && !(actual instanceof Error) && /^SELECT/.test(sql)) expect(compareStrictResults(expected, actual), sql).toMatchObject({ ok: true });
        return expected instanceof Error ? undefined : expected;
      };
      for (let round = 0; round < 3; round++) {
        await both("BEGIN");
        for (let i = 0; i < 40; i++) {
          await both(step());
          const names = await both("SELECT name, sql FROM sqlite_master ORDER BY name");
          for (const [name] of names!.rows) if (/^t/.test(String(name!.value))) await both(`SELECT * FROM ${String(name!.value)} ORDER BY a`);
        }
        await both(round === 1 ? "ROLLBACK" : "COMMIT");
      }
      oracle.close();
    });

  it("多くの表を 1 つの取引で作っても、途中の版を溜めない", async () => {
    const c = cluster(1);
    const engine = new SqlEngine(c.client);
    await c.run(engine.run("BEGIN"));
    const kept = () => (engine as unknown as { activeTxn: { ddlLog: { before?: unknown }[] } }).activeTxn.ddlLog.filter((e) => e.before).length;
    for (let i = 0; i < 20; i++) {
      await c.run(engine.run(`CREATE TABLE t${i} (x)`));
      await c.run(engine.run(`INSERT INTO t${i} VALUES (1)`));
    }
    expect(kept()).toBe(0);
    await c.run(engine.run("SAVEPOINT s"));
    for (let i = 20; i < 30; i++) await c.run(engine.run(`CREATE TABLE t${i} (x)`));
    expect(kept()).toBe(1);
    await c.run(engine.run("RELEASE s"));
    expect(kept()).toBe(0);
    await c.run(engine.run("ROLLBACK"));
  });
});
