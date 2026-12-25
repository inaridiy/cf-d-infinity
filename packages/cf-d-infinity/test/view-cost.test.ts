// 規則 2 オラクル (I6): VIEW と導出表を読む文は、同じ問い合わせを書き下した文と同じだけの行と往復で答える。
//
// 後のパスは決まった形の計画だけを索引に結び付けるので、導出表の境目が 1 つ残るだけで全表走査に戻る。書き下した文を基準に、
// Region が読んだ行の数と RPC の数を比べる。答えは SQLite とも比べる。

import { describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { SqliteOracle, compareStrictResults } from "./oracle/sqlite-oracle";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";

const N = 400;
const VIEWS = {
  recent: "SELECT id, uid, at, note FROM ev WHERE at >= 100",
  calc: "SELECT id, uid, at * 2 AS twice, upper(note) AS up FROM ev",
  joined: "SELECT ev.id AS eid, u.id AS uid, u.name AS name, ev.at AS at FROM u JOIN ev ON ev.uid = u.id",
  outerj: "SELECT u.id AS uid, u.name AS name, ev.at AS at FROM u LEFT JOIN ev ON ev.uid = u.id",
  nested: "SELECT id, uid, at FROM recent WHERE uid IS NOT NULL",
  sorted: "SELECT id, uid, at FROM ev ORDER BY at DESC, id",
  counts: "SELECT uid, count(*) AS n, max(at) AS last FROM ev GROUP BY uid",
  both: "SELECT id, uid, 'ev' AS src FROM ev UNION ALL SELECT id, uid, 'old' FROM old",
};
/** [VIEW を読む文, 書き下した文]。 */
const PAIRS: readonly (readonly [string, string])[] = [
  ["SELECT * FROM recent WHERE uid = 7", "SELECT id, uid, at, note FROM ev WHERE at >= 100 AND uid = 7"],
  ["SELECT note FROM recent WHERE id = 7", "SELECT note FROM ev WHERE at >= 100 AND id = 7"],
  ["SELECT id FROM recent WHERE uid = 7 ORDER BY at DESC LIMIT 2", "SELECT id FROM ev WHERE at >= 100 AND uid = 7 ORDER BY at DESC LIMIT 2"],
  ["SELECT id, at FROM nested WHERE uid IN (3, 4) ORDER BY id", "SELECT id, at FROM ev WHERE at >= 100 AND uid IS NOT NULL AND uid IN (3, 4) ORDER BY id"],
  ["SELECT count(*), max(at) FROM recent", "SELECT count(*), max(at) FROM ev WHERE at >= 100"],
  ["SELECT uid, count(*) FROM recent GROUP BY uid", "SELECT uid, count(*) FROM ev WHERE at >= 100 GROUP BY uid"],
  ["SELECT twice, up FROM calc WHERE uid = 9", "SELECT at * 2, upper(note) FROM ev WHERE uid = 9"],
  ["SELECT id FROM calc WHERE twice > 1000 AND up LIKE 'N1%'", "SELECT id FROM ev WHERE at * 2 > 1000 AND upper(note) LIKE 'N1%'"],
  ["SELECT up, count(*) FROM calc GROUP BY up", "SELECT upper(note), count(*) FROM ev GROUP BY upper(note)"],
  ["SELECT * FROM joined WHERE uid = 5", "SELECT ev.id, u.id, u.name, ev.at FROM u JOIN ev ON ev.uid = u.id WHERE u.id = 5"],
  ["SELECT o.id, j.name FROM old o JOIN joined j ON j.uid = o.uid WHERE o.id = 3", "SELECT o.id, u.name FROM old o JOIN u ON u.id = o.uid JOIN ev ON ev.uid = u.id WHERE o.id = 3"],
  ["SELECT u.name, r.id FROM u JOIN recent r ON r.uid = u.id WHERE u.id = 5", "SELECT u.name, r.id FROM u JOIN ev r ON r.uid = u.id AND r.at >= 100 WHERE u.id = 5"],
  ["SELECT u.name, r.id FROM u LEFT JOIN recent r ON r.uid = u.id WHERE u.id = 5", "SELECT u.name, r.id FROM u LEFT JOIN ev r ON r.uid = u.id AND r.at >= 100 WHERE u.id = 5"],
  ["SELECT u.name, c.id FROM u LEFT JOIN calc c ON c.uid = u.id WHERE u.id = 5", "SELECT u.name, c.id FROM u LEFT JOIN ev c ON c.uid = u.id WHERE u.id = 5"],
  ["SELECT * FROM outerj WHERE uid = 5", "SELECT u.id, u.name, ev.at FROM u LEFT JOIN ev ON ev.uid = u.id WHERE u.id = 5"],
  ["SELECT name FROM u WHERE id < 4 AND EXISTS (SELECT 1 FROM recent r WHERE r.uid = u.id)", "SELECT name FROM u WHERE id < 4 AND EXISTS (SELECT 1 FROM ev r WHERE r.uid = u.id AND r.at >= 100)"],
  ["SELECT name, (SELECT count(*) FROM recent r WHERE r.uid = u.id) FROM u WHERE id = 4", "SELECT name, (SELECT count(*) FROM ev r WHERE r.uid = u.id AND r.at >= 100) FROM u WHERE id = 4"],
  ["SELECT id FROM recent r WHERE uid = 8 AND EXISTS (SELECT 1 FROM u WHERE u.id = r.uid)", "SELECT id FROM ev r WHERE at >= 100 AND uid = 8 AND EXISTS (SELECT 1 FROM u WHERE u.id = r.uid)"],
  ["SELECT id FROM sorted WHERE uid = 6", "SELECT id FROM ev WHERE uid = 6 ORDER BY at DESC, id"],
  ["SELECT id FROM sorted LIMIT 3", "SELECT id FROM ev ORDER BY at DESC, id LIMIT 3"],
  ["SELECT id FROM sorted ORDER BY id LIMIT 3", "SELECT id FROM ev ORDER BY id LIMIT 3"],
  ["SELECT u.name, s.id FROM u JOIN sorted s ON s.uid = u.id WHERE u.id = 2", "SELECT u.name, s.id FROM u JOIN ev s ON s.uid = u.id WHERE u.id = 2"],
  ["SELECT * FROM counts WHERE uid = 6", "SELECT uid, count(*), max(at) FROM ev WHERE uid = 6 GROUP BY uid"],
  ["SELECT id, src FROM both WHERE uid = 6", "SELECT id, 'ev' FROM ev WHERE uid = 6 UNION ALL SELECT id, 'old' FROM old WHERE uid = 6"],
  ["SELECT id FROM both WHERE uid = 6 AND src = 'old'", "SELECT id FROM old WHERE uid = 6"],
  ["SELECT id, row_number() OVER (ORDER BY id) FROM recent WHERE uid = 7", "SELECT id, row_number() OVER (ORDER BY id) FROM ev WHERE at >= 100 AND uid = 7"],
];

describe("VIEW は書き下した文と同じ費用で読む", () => {
  it.each([1, 4] as const)("%i Region", async (regions) => {
    const probe = new StorageProbe();
    const c = new SimCluster<V2CoprocessorPlan>({ seed: 17, regions, coprocessorRunner: runV2Coprocessor, storageProbe: probe });
    const engine = new SqlEngine(c.client);
    const oracle = new SqliteOracle();
    try {
      const exec = async (sql: string) => {
        oracle.run(sql);
        await c.run(engine.run(sql));
      };
      const measure = async (sql: string) => {
        const before = c.regionRpcCounts;
        const [rows, rpcs] = [probe.accesses.length, total(before)];
        const result = await c.run(engine.run(sql));
        return { result, rows: probe.accesses.slice(rows).reduce((n, a) => n + a.rows.length, 0), rpcs: total(c.regionRpcCounts) - rpcs };
      };
      await exec("CREATE TABLE u (id INTEGER PRIMARY KEY, name TEXT)");
      await exec("CREATE TABLE ev (id INTEGER PRIMARY KEY, uid INT, at INT, note TEXT)");
      await exec("CREATE TABLE old (id INTEGER PRIMARY KEY, uid INT)");
      await exec("CREATE INDEX ev_uid_at ON ev(uid, at)");
      await exec("CREATE INDEX old_uid ON old(uid)");
      const many = (n: number, row: (i: number) => string) => Array.from({ length: n }, (_, i) => row(i)).join(", ");
      await exec(`INSERT INTO u VALUES ${many(N / 4, (i) => `(${i}, 'n${i}')`)}`);
      await exec(`INSERT INTO ev VALUES ${many(N, (i) => `(${i}, ${i % 11 === 0 ? "NULL" : i % (N / 4)}, ${(i * 37) % 601}, 'n${i % 13}')`)}`);
      await exec(`INSERT INTO old VALUES ${many(N, (i) => `(${i}, ${i % (N / 4)})`)}`);
      for (const [name, body] of Object.entries(VIEWS)) await exec(`CREATE VIEW ${name} AS ${body}`);

      const failures: string[] = [];
      for (const [viaView, written] of PAIRS) {
        await measure(written);
        const [a, b] = [await measure(viaView), await measure(written)];
        const cmp = compareStrictResults(oracle.run(viaView), a.result, { sortMode: /ORDER BY|sorted/.test(viaView) ? "nosort" : "rowsort", checkColumnNames: true });
        if (!cmp.ok) failures.push(`${viaView}\n  ${cmp.diff}`);
        if (a.rows > b.rows || a.rpcs > b.rpcs) failures.push(`${viaView}\n  rows ${a.rows} (written ${b.rows}), rpcs ${a.rpcs} (written ${b.rpcs})`);
        if (process.env.STATS) console.log(`${viaView}\t${a.rows}/${b.rows}\t${a.rpcs}/${b.rpcs}`);
      }
      expect(failures).toEqual([]);
    } finally {
      oracle.close();
      c.close();
    }
  });
});

const total = (counts: unknown): number =>
  counts instanceof Map ? [...counts.values()].reduce((n, x) => n + total(x), 0) : typeof counts === "number" ? counts : Object.values(counts as object).reduce((n: number, x) => n + total(x), 0);
