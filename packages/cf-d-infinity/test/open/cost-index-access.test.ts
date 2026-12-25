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
  // d: st は行の半分が同じ値 (当たりの多い列)、at は行ごとに違う。
  await e.run("CREATE TABLE d (id INTEGER PRIMARY KEY, st TEXT, at INTEGER NOT NULL)");
  await e.run("CREATE INDEX d_st ON d (st)");
  await e.run("CREATE INDEX d_at ON d (at)");
  for (let at = 0; at < ROWS; at += 300) {
    const ids = Array.from({ length: 300 }, (_, i) => at + i + 1);
    await e.run(`INSERT INTO p VALUES ${ids.map((i) => `(${i}, 'n${String(i).padStart(4, "0")}', ${i * 10})`).join(", ")}`);
    await e.run(`INSERT INTO c VALUES ${ids.map((i) => `(${i}, ${i}, 't${i}')`).join(", ")}`);
    await e.run(`INSERT INTO d VALUES ${ids.map((i) => `(${i}, '${i % 2 ? "a" : `s${i}`}', ${i * 10})`).join(", ")}`);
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
    // SQLite は NOCASE の列への前方一致を、索引の範囲 (name >= 'n0007' AND name < 'n0008') にする。
    ["like-prefix", "NOCASE の列への前方一致", "SELECT id FROM p WHERE name LIKE 'n0007%'"],
    // SQLite は副問い合わせの結果 (1 行) から、外側を主キーで引く。
    ["in-subquery-driver", "IN (副問い合わせ) から外側を引く", "SELECT name FROM p WHERE id IN (SELECT p FROM c WHERE tag = 't7')"],
    // 主キーで 1 行に決まる文の ORDER BY を、SQLite は評価しない。D∞ は、並べ替えの鍵の副問い合わせを評価する。
    ["order-by-one-row", "1 行に決まる文の ORDER BY の副問い合わせ", "SELECT name FROM p WHERE id = 7 ORDER BY (SELECT max(c.id + 0) FROM c)"],
    // SQLite は外側の `p.id = 7` をビューの中の `c.p = 7` に移す。
    ["derived-aggregate", "集約したビューとの結合", "SELECT p.name, v.n FROM p JOIN (SELECT c.p AS pid, count(*) AS n FROM c GROUP BY c.p) v ON v.pid = p.id WHERE p.id = 7"],
  ];
  // 表の統計がないので選べない読み方 (test/cost/oracle.ts の PENDING の other:*)。費用オラクルの seed 127 と 154 の形。
  cases.push(
    // SQLite は ORDER BY の順に読める at の索引を範囲で引く (3 行)。D∞ は、等値の st の索引で半分の行を読む。
    ["other:*", "当たりの多い列の等値より、ORDER BY の順に読めて範囲で絞れる索引", "SELECT id FROM d WHERE st = 'a' AND at < 40 ORDER BY at"],
    // SQLite は tag で 1 行に絞れる x から読み始め、残りを主キーと索引で引く。D∞ は書いた順に c と p を読み切って結合する。
    ["other:*", "内部結合の順序 (絞れる表から読み始める)", "SELECT a.id FROM c a JOIN p b ON b.id = a.p JOIN p y ON y.id = a.p JOIN c x ON x.p = b.id AND x.tag = 't7'"],
  );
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
