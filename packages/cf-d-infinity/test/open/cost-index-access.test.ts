// 費用オラクル (test/cost-oracle.test.ts) が見つけて、まだ直していない原因の再現。SQLite は索引で引くのに、D∞ は表を読み切る。
// どれも答えは SQLite と一致する。直れば test/ へ移し、test/cost/oracle.ts の KNOWN から外す。
//
//   OPEN=1 npx vitest run test/open/cost-index-access.test.ts

import { describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../../src/exec/coprocessor";
import { SqlEngine } from "../../src/exec/engine";
import type { V2CoprocessorPlan } from "../../src/sql/plan";
import { SimCluster } from "../sim/sim-cluster";
import { StorageProbe } from "../sim/storage-probe";

const ROWS = 600;

async function setup() {
  const probe = new StorageProbe();
  const c = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions: 1, coprocessorRunner: runV2Coprocessor, storageProbe: probe });
  const e = new SqlEngine(c.client);
  await e.run("CREATE TABLE p (id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE, at INTEGER NOT NULL)");
  await e.run("CREATE INDEX p_name ON p (name)");
  await e.run("CREATE INDEX p_at ON p (at)");
  await e.run("CREATE TABLE c (id INTEGER PRIMARY KEY, p INTEGER, tag TEXT)");
  await e.run("CREATE INDEX c_p ON c (p)");
  await e.run("CREATE INDEX c_tag ON c (tag)");
  for (let at = 0; at < ROWS; at += 300) {
    const ids = Array.from({ length: 300 }, (_, i) => at + i + 1);
    await e.run(`INSERT INTO p VALUES ${ids.map((i) => `(${i}, 'n${String(i).padStart(4, "0")}', ${i * 10})`).join(", ")}`);
    await e.run(`INSERT INTO c VALUES ${ids.map((i) => `(${i}, ${i}, 't${i}')`).join(", ")}`);
  }
  const rowsRead = async (sql: string) => {
    probe.reset();
    await e.run(sql);
    return probe.accesses.reduce((n, a) => n + a.rows.length, 0);
  };
  return { rowsRead, close: () => c.close() };
}

describe("SQLite が索引で引き、D∞ が表を読み切る形", () => {
  const cases: [string, string, string][] = [
    // 行は主キーのハッシュで散らばるので、1 列の主キーの順には読めない。
    ["pk-order", "主キーの範囲", "SELECT name FROM p WHERE id BETWEEN 10 AND 12"],
    ["pk-order", "主キーの順の先頭", "SELECT name FROM p WHERE id > 100 ORDER BY id LIMIT 3"],
    ["pk-order", "主キーの最大", "SELECT max(id) FROM p"],
    // SQLite は NOCASE の列への前方一致を、索引の範囲 (name >= 'n0007' AND name < 'n0008') にする。
    ["like-prefix", "NOCASE の列への前方一致", "SELECT id FROM p WHERE name LIKE 'n0007%'"],
    // SQLite は副問い合わせの結果 (1 行) から、外側を主キーで引く。
    ["in-subquery-driver", "IN (副問い合わせ) から外側を引く", "SELECT name FROM p WHERE id IN (SELECT p FROM c WHERE tag = 't7')"],
    // SQLite は外側の `p.id = 7` をビューの中の `c.p = 7` に移す。
    ["derived-aggregate", "集約したビューとの結合", "SELECT p.name, v.n FROM p JOIN (SELECT c.p AS pid, count(*) AS n FROM c GROUP BY c.p) v ON v.pid = p.id WHERE p.id = 7"],
    // 並びの等しい行がありうると、索引の順に読まない (表を読んで並べ替える計画と、違う行を取らないため)。
    ["order-ties", "新しい順の先頭 (主キーで順を決めていない)", "SELECT name FROM p ORDER BY at DESC LIMIT 5"],
  ];
  for (const [cause, name, sql] of cases)
    it(`${cause}: ${name}`, async () => {
      const s = await setup();
      try {
        expect(await s.rowsRead(sql), sql).toBeLessThanOrEqual(64);
      } finally {
        s.close();
      }
    });
});
