// 外部コンテンツ表・contentless 表の、1 行だけに触る文の費用。読む行が表の大きさに比例しないことと、rebuild の上限。

import { describe, expect, it } from "vitest";
import { ResourceLimitError } from "../src/errors";
import { SqlEngine } from "../src/exec/engine";
import { Fts5Diff } from "./sim/fts5-diff";
import { InMemTxnClient } from "./sim/inmem-txn";
import { StorageProbe } from "./sim/storage-probe";

const ROWS = 400;

describe("1 行に触る文は、表の大きさに依らない", { timeout: 60_000 }, () => {
  it("外部コンテンツ表と contentless 表", async () => {
    const probe = new StorageProbe();
    const s = new Fts5Diff({ probe, tableIds: [1, 2, 3] });
    try {
      await s.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT, b TEXT)");
      await s.exec("CREATE VIRTUAL TABLE f USING fts5(a, b, content='t', content_rowid='id')");
      await s.exec("CREATE VIRTUAL TABLE c USING fts5(a, b, content='', contentless_delete=1)");
      const rows = Array.from({ length: ROWS }, (_, i) => `(${i + 1}, 'common w${i} g${i % 10}', 'body text ${i}')`).join(", ");
      await s.exec(`INSERT INTO t VALUES ${rows}`);
      await s.exec("INSERT INTO f(rowid, a, b) SELECT id, a, b FROM t");
      await s.exec("INSERT INTO c(rowid, a, b) SELECT id, a, b FROM t");
      const costs: string[] = [];
      const cost = async (sql: string, limit: number) => {
        await (sql.startsWith("SELECT") ? s.query(sql) : s.exec(sql)); // 答えの照合。カタログの写しもここで温まる。

        await s.engines[1]!.run("BEGIN");
        probe.reset();
        await s.engines[1]!.run(sql);
        const read = probe.accesses.reduce((n, a) => n + a.rows.length, 0);
        await s.engines[1]!.run("ROLLBACK");
        costs.push(`${read} 行: ${sql}`);
        if (read > limit) throw new Error(`${read} 行を読んだ (上限 ${limit}): ${sql}`);
      };
      await cost("SELECT rowid, a FROM f WHERE rowid = 7", 3);
      await cost("SELECT rowid, a FROM f WHERE rowid IN (7, 9)", 6);
      await cost("SELECT rowid, a, rank FROM f WHERE f MATCH 'w7'", 24);
      await cost("SELECT t.id, f.a FROM t JOIN f ON f.rowid = t.id WHERE t.id = 7", 6);
      await cost("SELECT rowid FROM c WHERE rowid = 7", 3);
      await cost("SELECT rowid FROM c WHERE rowid > 398", 6);
      // トリガの本体になる文は、統計の 1 行だけを読む。
      await cost("INSERT INTO f(f, rowid, a, b) VALUES('delete', 7, 'common w6 g6', 'body text 6')", 2);
      await cost("INSERT INTO f(rowid, a, b) VALUES(7, 'common new', 'body')", 2);
      await cost("UPDATE f SET a = 'common other' WHERE rowid = 8", 6);
      await cost("DELETE FROM f WHERE rowid = 9", 6);
      await cost("REPLACE INTO c(rowid, a, b) VALUES(7, 'common new', 'body')", 4);
      await cost("UPDATE c SET a = 'x', b = 'y' WHERE rowid = 8", 6);
      await cost("DELETE FROM c WHERE rowid = 9", 4);
      await cost("INSERT INTO c(a, b) VALUES('auto', 'y')", 12);
      await cost("INSERT INTO c(c) VALUES('delete-all')", 0);
      expect(costs).toHaveLength(15);
    } finally {
      s.close();
    }
  });
});

it("contentless_delete の表に多くの行を書く文は、語の一覧をまとめて読む", async () => {
  const s = new Fts5Diff({ tableIds: [1, 2] });
  try {
    await s.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT)");
    await s.exec("CREATE VIRTUAL TABLE c USING fts5(a, content='', contentless_delete=1)");
    await s.exec(`INSERT INTO t VALUES ${Array.from({ length: ROWS }, (_, i) => `(${i + 1}, 'common w${i}')`).join(", ")}`);
    await s.exec("INSERT INTO c(rowid, a) SELECT id, a FROM t WHERE id <= 300");
    const [engine, cluster] = [s.engines[1]!, s.clusters[1]!];
    /** 確定までに、キー 1 つずつの読取が何度あるか。 */
    const points = async (sql: string) => {
      await engine.run("BEGIN");
      cluster.resetRpcStats();
      await engine.run(sql);
      const n = cluster.regionRpcCounts.get("get") ?? 0;
      await engine.run("ROLLBACK");
      return n;
    };
    const over: string[] = [];
    for (const sql of [
      "INSERT INTO c(rowid, a) SELECT id, a FROM t WHERE id > 300",
      "INSERT INTO c(a) SELECT a FROM t WHERE id > 300 ORDER BY id",
      "INSERT INTO c(rowid, a) SELECT iif(id % 3, NULL, id * 1000), a FROM t WHERE id > 300 ORDER BY id",
      "INSERT OR REPLACE INTO c(rowid, a) SELECT id, a || ' new' FROM t WHERE id > 200",
      "UPDATE c SET a = 'other' WHERE rowid > 200",
      "DELETE FROM c WHERE rowid <= 280",
    ]) {
      const n = await points(sql);
      if (n > 1) over.push(`${n} 回: ${sql}`);
      await s.exec(sql);
      await s.query("SELECT rowid FROM c WHERE c MATCH 'common OR new OR other' ORDER BY rowid");
    }
    expect(over).toEqual([]);
  } finally {
    s.close();
  }
}, 60_000);

it("rebuild は、1 つの取引で持てる大きさを超えると、何も変えずに断る。分けて入れ直せば作れる", async () => {
  const engine = new SqlEngine(new InMemTxnClient(), { maxMemoryBytes: 400_000 });
  await engine.run("CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT)");
  for (let at = 0; at < 200; at += 50)
    await engine.run(`INSERT INTO t VALUES ${Array.from({ length: 50 }, (_, i) => `(${at + i + 1}, 'one two three w${at + i}')`).join(", ")}`);
  await engine.run("CREATE VIRTUAL TABLE f USING fts5(a, content='t', content_rowid='id')");
  await engine.run("INSERT INTO f(rowid, a) VALUES(1, 'before')");
  await expect(engine.run("INSERT INTO f(f) VALUES('rebuild')")).rejects.toThrow(ResourceLimitError);
  await expect(engine.run("INSERT INTO f(f) VALUES('rebuild')")).rejects.toThrow("run 'delete-all' and insert the rows in several transactions instead");
  expect((await engine.run("SELECT rowid FROM f WHERE f MATCH 'before'")).rows).toHaveLength(1);
  await engine.run("INSERT INTO f(f) VALUES('delete-all')");
  for (let at = 0; at < 200; at += 50) await engine.run(`INSERT INTO f(rowid, a) SELECT id, a FROM t WHERE id > ${at} AND id <= ${at + 50}`);
  await engine.run("INSERT INTO f(f, rank) VALUES('integrity-check', 1)");
  expect((await engine.run("SELECT count(*) FROM f WHERE f MATCH 'two'")).rows[0]![0]).toEqual({ tag: "int", value: 200n });
});
