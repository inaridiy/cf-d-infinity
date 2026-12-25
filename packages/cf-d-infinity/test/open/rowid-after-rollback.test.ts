// 取り消した取引が入れた行の rowid を、次の自動採番が飛ばす (直していない)。
//
// `INTEGER PRIMARY KEY` の表の自動採番は max(rowid) + 1 で、SQLite と同じ値になる (docs/overview.md)。取引を取り消した後は、
// 取り消された行は表にないので、SQLite は元の max(rowid) + 1 から振り直す。D∞ は、取り消した取引が振った番号の次から振る。
// rowid は主キーの値として見えるので、答えが SQLite と違う。
//
//   OPEN=1 npx vitest run test/open/rowid-after-rollback.test.ts

import { expect, it } from "vitest";
import { runV2Coprocessor } from "../../src/exec/coprocessor";
import { SqlEngine } from "../../src/exec/engine";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import { SimCluster } from "../sim/sim-cluster";

it("ROLLBACK の後の自動採番は、取り消した行の番号を使い直す", async () => {
  const c = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions: 1, coprocessorRunner: runV2Coprocessor });
  try {
    const e = new SqlEngine(c.client);
    await e.run("CREATE TABLE log (id INTEGER PRIMARY KEY, what TEXT)");
    await e.begin();
    await e.run("INSERT INTO log VALUES (NULL, 'a')");
    await e.run("INSERT INTO log VALUES (NULL, 'b')");
    await e.rollback();
    await e.run("INSERT INTO log VALUES (NULL, 'c')");
    // SQLite は 1。
    expect((await e.run("SELECT id FROM log")).rows).toEqual([[{ tag: "int", value: 1n }]]);
  } finally {
    c.close();
  }
});
