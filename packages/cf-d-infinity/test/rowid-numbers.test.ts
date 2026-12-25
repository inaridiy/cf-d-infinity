// 自動採番は、一度出した番号へ戻らない (docs/overview.md の Data layout)。SQLite は今ある行の max(rowid) + 1 を付けるので、最後の行を
// 消した後・挿入に失敗した後・取り消した後の番号が違う。消した後は SQLite の AUTOINCREMENT と同じになる。

import { DatabaseSync } from "node:sqlite";
import { expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { SimCluster } from "./sim/sim-cluster";

const NEXT = "INSERT INTO t VALUES (NULL, 'next')";
/** 文の並びと、NEXT の行に付く番号。! で始まる文は失敗する。 */
const CASES: Record<string, { steps: string[]; next: bigint }> = {
  "続けて入れる": { steps: ["INSERT INTO t VALUES (NULL, 'a'), (NULL, 'b')", NEXT], next: 3n },
  "大きい番号を明示した後": { steps: ["INSERT INTO t VALUES (100, 'a')", NEXT], next: 101n },
  "最後の行を消した後": { steps: ["INSERT INTO t VALUES (NULL, 'a'), (NULL, 'b')", "DELETE FROM t WHERE id = 2", NEXT], next: 3n },
  "全部の行を消した後": { steps: ["INSERT INTO t VALUES (NULL, 'a'), (NULL, 'b')", "DELETE FROM t", NEXT], next: 3n },
};

it.each(Object.entries(CASES))("%s: AUTOINCREMENT の SQLite と同じ番号", async (_name, { steps, next }) => {
  const c = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions: 1, coprocessorRunner: runV2Coprocessor });
  const sqlite = new DatabaseSync(":memory:");
  try {
    const e = new SqlEngine(c.client);
    await e.run("CREATE TABLE t (id INTEGER PRIMARY KEY, w TEXT NOT NULL)");
    sqlite.exec("CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, w TEXT NOT NULL)");
    for (const sql of steps) {
      await e.run(sql);
      sqlite.exec(sql);
    }
    const last = "SELECT id FROM t WHERE w = 'next'";
    expect((await e.run(last)).rows).toEqual([[{ tag: "int", value: next }]]);
    expect(BigInt(sqlite.prepare(last).get()!.id as number)).toBe(next);
  } finally {
    sqlite.close();
    c.close();
  }
});

it("失敗した挿入と取り消した挿入の番号は使い直さず、後の行の番号は必ず大きくなる", async () => {
  const c = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions: 1, coprocessorRunner: runV2Coprocessor });
  try {
    const e = new SqlEngine(c.client);
    await e.run("CREATE TABLE t (id INTEGER PRIMARY KEY, w TEXT NOT NULL)");
    let given = 0n;
    const insert = async () => {
      const id = (await e.run("INSERT INTO t VALUES (NULL, 'x') RETURNING id")).rows[0]![0]!;
      if (id.tag !== "int") throw new Error(`rowid ${id.tag}`);
      expect(id.value).toBeGreaterThan(given);
      given = id.value;
    };
    await insert();
    await expect(e.run("INSERT INTO t VALUES (NULL, 'b'), (NULL, NULL)")).rejects.toThrow("NOT NULL");
    await insert();
    await e.begin();
    await insert();
    await insert();
    await e.rollback();
    await insert();
    await e.begin();
    await e.run("SAVEPOINT s");
    await insert();
    await e.run("ROLLBACK TO s");
    await insert();
    await e.commit();
    // 取り消した 3 行は残っていない。
    expect((await e.run("SELECT count(*) FROM t")).rows).toEqual([[{ tag: "int", value: 4n }]]);
  } finally {
    c.close();
  }
});
