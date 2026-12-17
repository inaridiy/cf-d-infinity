// `EngineSession` の接続内 FIFO 直列化 (I2) および未確定カタログ `describe` の回帰テスト。
//
// 元 `test/open/session-concurrent-execute.test.ts` を P0-2 修正に伴い昇格 (規則 2)。

import { afterEach, expect, it } from "vitest";
import { EngineExecutor } from "../src/api/executor";
import { DinfError } from "../src/api/wire";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlInt, sqlText } from "../src/value";
import { SimCluster } from "./sim/sim-cluster";

const clusters: SimCluster<V2CoprocessorPlan>[] = [];
afterEach(() => {
  while (clusters.length) clusters.pop()!.close();
});

function makeCluster(seed = 1) {
  const c = new SimCluster<V2CoprocessorPlan>({
    seed,
    regions: 4,
    splitTables: [1],
    coprocessorRunner: runV2Coprocessor,
    maxBatchRows: 3,
  });
  clusters.push(c);
  return c;
}

it("同一 EngineSession 取引内で並行実行した 2 文の片方が一意違反でも、成功した他方の書込は COMMIT 後に失われない", async () => {
  const c = makeCluster(1);
  const go = <T>(fn: () => Promise<T>) => c.run(fn());
  const executor = new EngineExecutor(c.client, { runtime: c.rt });

  await go(async () => {
    await executor.execute({ sql: "CREATE TABLE t (id INTEGER PRIMARY KEY, u TEXT UNIQUE)" });
    await executor.execute({ sql: "INSERT INTO t VALUES (1, 'dup')" });
  });

  const expectedIds = [1n];
  for (let i = 0; i < 40; i++) {
    const okId = BigInt(100 + i);
    const failId = BigInt(1000 + i);
    const succeeded = await go(async () => {
      const session = await executor.openSession();
      try {
        await session.execute({ sql: "BEGIN IMMEDIATE" });
        const [rOk, rFail] = await Promise.allSettled([
          session.execute({ sql: "INSERT INTO t VALUES (?, ?)", args: [sqlInt(okId), sqlText(`ok-${i}`)] }),
          session.execute({ sql: "INSERT INTO t VALUES (?, ?)", args: [sqlInt(failId), sqlText("dup")] }),
        ]);
        expect(rFail.status).toBe("rejected");
        await session.execute({ sql: "COMMIT" });
        return rOk.status === "fulfilled";
      } finally {
        await session.close();
      }
    });
    if (succeeded) expectedIds.push(okId);
  }

  const rows = await go(async () => {
    const res = await executor.execute({ sql: "SELECT id FROM t ORDER BY id" });
    return res.rows.map((r) => (r[0]?.tag === "int" ? r[0].value : null));
  });
  expect(rows).toEqual(expectedIds);
});

it("INSERT と COMMIT を投入した直後に close() しても投入済み操作が最後まで実行され確定する (P2-1)", async () => {
  const c = makeCluster(2);
  const executor = new EngineExecutor(c.client, { runtime: c.rt });

  const go = <T>(fn: () => Promise<T>) => c.run(fn());
  await go(async () => {
    await executor.execute({ sql: "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)" });
    const session = await executor.openSession();
    const pBegin = session.execute({ sql: "BEGIN IMMEDIATE" });
    const pIns = session.execute({ sql: "INSERT INTO t VALUES (1, 'queued')" });
    const pCommit = session.execute({ sql: "COMMIT" });
    const pClose = session.close();

    // close() 呼び出し直後に到着した要求は即座に SQLITE_MISUSE で拒否される。
    await expect(session.execute({ sql: "SELECT 1" })).rejects.toMatchObject({ code: "SQLITE_MISUSE" });
    await expect(session.describe("SELECT 1")).rejects.toMatchObject({ code: "SQLITE_MISUSE" });
    await expect(session.sequence("SELECT 1")).rejects.toMatchObject({ code: "SQLITE_MISUSE" });

    const [rBegin, rIns, rCommit] = await Promise.all([pBegin, pIns, pCommit]);
    await pClose;
    expect(rBegin.inTransaction).toBe(true);
    expect(rIns.inTransaction).toBe(true);
    expect(rCommit.inTransaction).toBe(false);

    const res = await executor.execute({ sql: "SELECT v FROM t WHERE id = 1" });
    expect(res.rows).toEqual([[sqlText("queued")]]);
  });
});

it("途中の execute が失敗しても後続の投入済み操作が止まらず取引が開いたまま維持される (P2-1)", async () => {
  const c = makeCluster(3);
  const executor = new EngineExecutor(c.client, { runtime: c.rt });

  const go = <T>(fn: () => Promise<T>) => c.run(fn());
  await go(async () => {
    await executor.execute({ sql: "CREATE TABLE t (id INTEGER PRIMARY KEY)" });
    const session = await executor.openSession();
    try {
      const p1 = session.execute({ sql: "BEGIN" });
      const p2 = session.execute({ sql: "INSERT INTO t VALUES (1)" });
      const p3 = session.execute({ sql: "INSERT INTO t VALUES (1)" });
      const p4 = session.execute({ sql: "INSERT INTO t VALUES (2)" });
      const p5 = session.execute({ sql: "COMMIT" });

      await p1;
      await p2;
      await expect(p3).rejects.toThrow(/UNIQUE|PRIMARY KEY/);
      const r4 = await p4;
      expect(r4.inTransaction).toBe(true);
      const r5 = await p5;
      expect(r5.inTransaction).toBe(false);
    } finally {
      await session.close();
    }

    const res = await executor.execute({ sql: "SELECT id FROM t ORDER BY id" });
    expect(res.rows).toEqual([[sqlInt(1n)], [sqlInt(2n)]]);
  });
});

it("実行中の未確定取引に close() を重ねても完了後に 1 回だけロールバックされ重複 close() は冪等", async () => {
  const c = makeCluster(4);
  const executor = new EngineExecutor(c.client, { runtime: c.rt });

  const go = <T>(fn: () => Promise<T>) => c.run(fn());
  await go(async () => {
    await executor.execute({ sql: "CREATE TABLE t (id INTEGER PRIMARY KEY)" });
    const session = await executor.openSession();
    const pBegin = session.execute({ sql: "BEGIN IMMEDIATE" });
    const pIns = session.execute({ sql: "INSERT INTO t VALUES (1)" });
    const c1 = session.close();
    const c2 = session.close();
    expect(c1).toBe(c2);
    await Promise.all([pBegin, pIns, c1]);
    expect(session.inTransaction()).toBe(false);

    const err = await session.execute({ sql: "SELECT 1" }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(DinfError);
    expect((err as DinfError).code).toBe("SQLITE_MISUSE");

    const res = await executor.execute({ sql: "SELECT COUNT(*) FROM t" });
    expect(res.rows).toEqual([[sqlInt(0n)]]);
  });
});

it("並行 describe / sequence / execute が直列化され、取引内の未確定 CREATE TABLE を describe できる (P2-2)", async () => {
  const c = makeCluster(5);
  const executor = new EngineExecutor(c.client, { runtime: c.rt });

  const go = <T>(fn: () => Promise<T>) => c.run(fn());
  await go(async () => {
    const session = await executor.openSession();
    try {
      const pBegin = session.execute({ sql: "BEGIN" });
      const pSeq = session.sequence("CREATE TABLE nt (a INTEGER PRIMARY KEY, b TEXT); INSERT INTO nt VALUES (1, 'hi')");
      const pDesc = session.describe("SELECT a, b FROM nt WHERE a = :id");
      const pSel = session.execute({ sql: "SELECT b FROM nt WHERE a = 1" });
      const pCommit = session.execute({ sql: "COMMIT" });

      const [, , desc, sel] = await Promise.all([pBegin, pSeq, pDesc, pSel, pCommit]);
      expect(desc.columns).toEqual(["a", "b"]);
      expect(desc.params).toEqual([":id"]);
      expect(desc.isReadonly).toBe(true);
      expect(sel.rows).toEqual([[sqlText("hi")]]);
    } finally {
      await session.close();
    }
  });
});
