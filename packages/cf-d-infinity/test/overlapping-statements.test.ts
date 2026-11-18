// 生成器 12: 1 つの取引の文を並べて流す (test/overlapping-statements.ts)。判定は、送った順に 1 つずつ実行した SQLite と同じ答えである。
import { describe, expect, it } from "vitest";
import { Db, type ClientFaults } from "../src/client/db";
import { SimCluster, seedsOr } from "./sim";
import { runOverlap, type OverlapMode, type OverlapRun } from "./overlapping-statements";

// 1 つの取引の文を、受け取った順に 1 つずつ実行する (src/client/db.ts の Turns。2026-11-18 に入れた)。入れる前は、並べた文が並べて実行され、
// 既定の seed の 16 の実行のうち 13 が、送った順の SQLite と違う答えを返した (seed 1 から 40 では sql の 30、object の 28)。
// 欠陥のスイッチ overlapStatements が、その形を戻す。

const defaults = [1, 2, 3, 4, 5, 6, 7, 8];
const memo = new Map<string, Promise<OverlapRun>>();
const once = (seed: number, mode: OverlapMode, serial: boolean) => {
  const key = `${seed}/${mode}/${serial}`;
  if (!memo.has(key)) memo.set(key, runOverlap(seed, mode, { serial }));
  return memo.get(key)!;
};

describe("generator 12: statements of one transaction sent together", () => {
  for (const mode of ["sql", "object"] as const) {
    for (const seed of seedsOr(defaults)) {
      // 並べない台本。比べる側が正しいことの確かめである。
      it(`answers one statement at a time like serial SQLite (${mode}, seed ${seed})`, async () => {
        const r = await once(seed, mode, true);
        expect(r.wrong, r.script).toEqual([]);
      });
      it(`answers statements sent together like serial SQLite in the order they were sent (${mode}, seed ${seed})`, async () => {
        const r = await once(seed, mode, false);
        expect(r.wrong, r.script).toEqual([]);
      });
    }
  }
  // 決まった順の再生。欠陥のスイッチ overlapStatements (並べて実行する、2026-11-18 までの形) で落ちる。
  const replay = async (faults: ClientFaults) => {
    const c = new SimCluster({ shards: 2 });
    await new Db(c).ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
    await new Db(c).query("INSERT INTO t VALUES (1, 10), (2, 20)");
    // Service Binding の取引の道 (1 つの Db の SQL の BEGIN)。同じ行を 2 回足す文と、UNIQUE で失敗する文と、COMMIT を並べて送る。
    const db = new Db(c, { retries: 0, faults });
    await db.query("BEGIN IMMEDIATE");
    const sent = await Promise.all([
      db.query("UPDATE t SET v = v + 1 WHERE id = 1 RETURNING v").then((r) => r.rows, (e: Error) => e.message),
      db.query("UPDATE t SET v = v + 1 WHERE id = 1 RETURNING v").then((r) => r.rows, (e: Error) => e.message),
      db.query("INSERT INTO t VALUES (3, 30)").then((r) => r.changes, (e: Error) => e.message),
      db.query("INSERT INTO t VALUES (2, 99)").then((r) => r.changes, (e: Error) => e.message.slice(0, 24)),
      db.query("COMMIT").then(() => "ok", (e: Error) => e.message),
    ]);
    // Worker の中の取引の道 (Txn.query と Txn.commit)。
    const tx = await new Db(c, { retries: 0, faults }).begin();
    const inner = await Promise.all([
      tx.query("UPDATE t SET v = v * 2 WHERE id = 2 RETURNING v").then((r) => r.rows, (e: Error) => e.message),
      tx.query("UPDATE t SET v = v * 2 WHERE id = 2 RETURNING v").then((r) => r.rows, (e: Error) => e.message),
      tx.commit().then(() => "ok", (e: Error) => e.message),
    ]);
    const table = (await new Db(c).query("SELECT id, v FROM t ORDER BY id")).rows;
    return { sent, inner, table };
  };
  it("replays statements, a failed statement and COMMIT sent together, one at a time in the order they were sent", async () => {
    expect(await replay({})).toEqual({
      sent: [[{ v: 11 }], [{ v: 12 }], 1, "UNIQUE constraint failed", "ok"],
      inner: [[{ v: 40 }], [{ v: 80 }], "ok"],
      table: [{ id: 1, v: 12 }, { id: 2, v: 80 }, { id: 3, v: 30 }],
    });
  });
  it("answers differently from serial SQLite with overlapStatements", async () => {
    const r = await replay({ overlapStatements: true });
    expect(r).not.toEqual({
      sent: [[{ v: 11 }], [{ v: 12 }], 1, "UNIQUE constraint failed", "ok"],
      inner: [[{ v: 40 }], [{ v: 80 }], "ok"],
      table: [{ id: 1, v: 12 }, { id: 2, v: 80 }, { id: 3, v: 30 }],
    });
  });
  // 検査が何も確かめていない実行にならないこと。既定の seed で数える。
  it("sends statements together", async () => {
    const all = await Promise.all(defaults.flatMap((s) => (["sql", "object"] as const).map((m) => once(s, m, false))));
    const overlapped = all.reduce((n, r) => n + r.overlapped, 0);
    console.info(`generator 12: ${overlapped} groups sent together in ${all.length} runs`);
    expect(overlapped).toBeGreaterThan(all.length);
  });
});
