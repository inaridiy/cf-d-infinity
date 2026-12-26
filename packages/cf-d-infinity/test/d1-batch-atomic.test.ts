// D1 互換の batch() は、どこから呼んでも全部か無か、という規則の検査。
//
// 外側の状態 (自動確定、BEGIN の取引の中、SAVEPOINT の中) と、文の並び (長さ 2 までは総当たり、3 と 4 は乱数) を組み合わせ、
// 次を SQLite (node:sqlite) の上に書いた規則と比べる。
// - 1 文でも失敗するか、batch の外側の取引・SAVEPOINT を終える文があれば、batch は誤りになり、表は batch の前と同じ。
// - 開いていた取引は、失敗の後も開いていて、前の書込を持ったまま確定できる。
// - 成功した batch の結果と表は、同じ文を 1 本の接続で流した SQLite と同じ。
//
//   D1BATCH_SEEDS=7 npx vitest run test/d1-batch-atomic.test.ts

import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "vitest";
import { D1Database } from "../src/api/d1-api";
import { EngineExecutor } from "../src/api/executor";
import { enveloped, type SqlExecutorLike } from "../src/api/wire";
import { bindingExecutor } from "../src/binding";
import { cluster } from "./sim/backup-fixtures";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.D1BATCH_SEEDS?.split(",").map(Number) ?? Array.from({ length: 6 }, (_, i) => i + 1);

/** 外側の状態を作る文と、終わりに確定する文。 */
const OUTER = {
  autocommit: { open: [], close: null },
  begin: { open: ["BEGIN", "INSERT INTO t VALUES (90, 'before')"], close: "COMMIT" },
  "begin + savepoint": { open: ["BEGIN", "SAVEPOINT s", "INSERT INTO t VALUES (90, 'before')"], close: "COMMIT" },
  savepoint: { open: ["SAVEPOINT s", "INSERT INTO t VALUES (90, 'before')"], close: "RELEASE s" },
  // batch が中で使う名前と同じ名前を、利用者が先に使っている。
  "savepoint of our name": { open: ["SAVEPOINT __dinf_batch", "INSERT INTO t VALUES (90, 'before')"], close: "RELEASE __dinf_batch" },
} as const;
type Outer = keyof typeof OUTER;

const STATEMENTS = [
  "INSERT INTO t VALUES ((SELECT count(*) FROM t) + 10, 'x')",
  "INSERT INTO t VALUES (1, 'dup')",
  "UPDATE t SET v = v || '!'",
  "SELECT id, v FROM t ORDER BY id",
  "INSERT INTO t VALUES (70, 'first'); INSERT INTO t VALUES (1, 'dup')",
  "CREATE TABLE u (x)",
  "INSERT INTO u VALUES (1)",
  "SAVEPOINT s",
  "ROLLBACK TO s",
  "RELEASE s",
  // batch が中で使う名前と同じ名前の SAVEPOINT。利用者の物として働き、batch の取り消しを変えない。
  "SAVEPOINT __DINF_batch",
  "ROLLBACK TO __dinf_batch",
  "RELEASE __dinf_batch",
  "COMMIT",
  "ROLLBACK",
  "BEGIN",
] as const;

/** 規則: batch の中で開いた SAVEPOINT だけを閉じてよく、取引を終える文はどれも断る。 */
function byTheRule(db: DatabaseSync, batch: readonly string[]): unknown[][] | null {
  db.exec("SAVEPOINT outermost");
  const own: string[] = [];
  const results: unknown[][] = [];
  try {
    for (const text of batch)
      for (const [i, sql] of text.split("; ").entries()) {
        const word = sql.split(" ")[0];
        if (word === "COMMIT" || sql === "ROLLBACK" || sql === "BEGIN") throw new Error("ends the transaction");
        const name = sql.split(" ").at(-1)!.toLowerCase();
        if (word === "SAVEPOINT") own.push(name);
        if (word === "ROLLBACK" || word === "RELEASE") {
          const at = own.lastIndexOf(name);
          if (at < 0) throw new Error("not a savepoint of this batch");
          own.length = word === "RELEASE" ? at : at + 1;
        }
        const rows = db.prepare(sql).all();
        if (i === text.split("; ").length - 1) results.push(rows);
      }
    db.exec("RELEASE outermost");
    return results;
  } catch {
    db.exec("ROLLBACK TO outermost; RELEASE outermost");
    return null;
  }
}

/** Service Binding を越えるときと同じに、値だけを運ぶ (関数や、同じ物への参照は渡らない)。 */
function throughBinding(executor: EngineExecutor): SqlExecutorLike {
  return bindingExecutor({
    execute: (stmt, opts) => enveloped(() => executor.execute(structuredClone(stmt), opts)),
    batch: (stmts, opts) => enveloped(() => executor.batch(structuredClone(stmts), opts)),
    openSession: async (opts) => {
      const session = await executor.openSession(opts);
      return {
        execute: (stmt) => enveloped(() => session.execute(structuredClone(stmt))),
        batch: (stmts) => enveloped(() => session.batch(structuredClone(stmts))),
        inTransaction: async () => session.inTransaction(),
        close: () => session.close(),
      };
    },
  });
}

/** 並びを 1 つずつ、両方のデータベースで流す。返り値は、失敗した batch と通った batch の数。 */
async function compare(cases: Iterable<{ outer: Outer; batch: readonly string[] }>, binding: boolean) {
  const c = cluster({ regions: 4 });
  const lite = new DatabaseSync(":memory:");
  const count = { failed: 0, passed: 0 };
  try {
    const local = new EngineExecutor(c.client, { runtime: c.rt });
    const executor = binding ? throughBinding(local) : local;
    const reset = ["DROP TABLE IF EXISTS u", "DELETE FROM t", "INSERT INTO t VALUES (1, 'a')"];
    await c.run(new D1Database(executor).exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)"));
    lite.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)");
    for (const { outer, batch } of cases) {
      const label = `${outer}: ${batch.join(" | ")}`;
      await c.run(
        (async () => {
          const db = new D1Database(executor);
          await db.batch(reset.map((s) => db.prepare(s)));
          for (const s of reset) lite.exec(s);
          const { open, close } = OUTER[outer];
          for (const s of open) {
            await db.prepare(s).run();
            lite.exec(s);
          }
          const expected = byTheRule(lite, batch);
          const actual = await db.batch(batch.map((s) => db.prepare(s))).then((rs) => rs.map((r) => r.results), () => null);
          expect(actual, label).toEqual(expected);
          count[expected ? "passed" : "failed"]++;
          const seen = async (d: D1Database) => (await d.prepare("SELECT id, v FROM t ORDER BY id").all()).results;
          const table = () => lite.prepare("SELECT id, v FROM t ORDER BY id").all();
          expect(await seen(db), `${label}: 同じ接続`).toEqual(table());
          if (!close) return;
          // 取引は開いたままで、SAVEPOINT も残っている。
          if (outer === "begin + savepoint") {
            await db.prepare("RELEASE s").run();
            lite.exec("RELEASE s");
          }
          await db.prepare(close).run();
          lite.exec(close);
          expect(await seen(new D1Database(executor)), `${label}: 確定の後`).toEqual(table());
        })(),
      );
    }
  } finally {
    c.close();
    lite.close();
  }
  return count;
}

describe("D1 互換の batch() は全部か無か", () => {
  for (const outer of Object.keys(OUTER) as Outer[])
    it(`${outer}: 長さ 2 までの並びを総当たり`, async () => {
      const cases = [...STATEMENTS.map((a) => [a]), ...STATEMENTS.flatMap((a) => STATEMENTS.map((b) => [a, b]))].map((batch) => ({ outer, batch }));
      const { failed, passed } = await compare(cases, false);
      expect(failed).toBeGreaterThan(50);
      expect(passed).toBeGreaterThan(30);
    }, 60_000);

  for (const seed of SEEDS)
    it(`seed ${seed}: 長い並びを、Service Binding と同じ運び方で`, async () => {
      const rng = new SeededRng(seed * 7_907 + 3);
      const cases = Array.from({ length: 60 }, () => ({
        outer: rng.pick(Object.keys(OUTER) as Outer[]),
        // 失敗しない文を多めにする。
        batch: Array.from({ length: rng.int(3, 6) }, () => (rng.int(0, 100) < 60 ? rng.pick([STATEMENTS[0], STATEMENTS[2], STATEMENTS[3], STATEMENTS[7]]) : rng.pick([...STATEMENTS]))),
      }));
      const { failed, passed } = await compare(cases, true);
      expect(failed).toBeGreaterThan(5);
      expect(passed).toBeGreaterThan(5);
    }, 60_000);
});
