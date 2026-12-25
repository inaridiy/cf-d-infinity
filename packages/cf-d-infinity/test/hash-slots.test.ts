// 表ごとの slot の数 (TableSchema.hashSlots)。
//
// - 新しい表は 256。鍵の中の欄は 16 ビットのままで、slot の番号は 256 おきに並ぶ。
// - 欄のない表 (この欄ができる前に作った表) は 65,536 のまま読み書きできる。
// - 行と同じ slot に置くもの (ローカル索引の項目、TOAST のチャンク) と、行の鍵を自分で作る所 (自動の rowid、索引引き、
//   結合の探索、FTS5 の行) が、全て表の slot の数に従う。両方の配置で、同じ文が SQLite と同じ答えを返す。

import { describe, expect, it } from "vitest";
import { encodeDataKeyForPk } from "../src/codec/index-entry";
import { MAX_HASH_SLOTS, NEW_TABLE_HASH_SLOTS, decodeDataKeyHeader, encodeDataTableSpan, encodeOverflowRowSpan, slot16Of, slotOf } from "../src/codec/key";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { bindSingleStatement } from "../src/sql/binder";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlInt } from "../src/value";
import { SqliteOracle, compareStrictResults } from "./oracle/sqlite-oracle";
import { SimCluster } from "./sim/sim-cluster";

type Cluster = SimCluster<V2CoprocessorPlan>;

/** 表の区間にある鍵を、Region をまたいで全部読む。 */
function keysOf(c: Cluster, tableId: number) {
  const out: { slot16: number; kind: number }[] = [];
  for (const { regionId } of c.meta.routes()) {
    const region = c.region(regionId);
    const cursor = region.store.openCursor(encodeDataTableSpan(tableId), region.issue());
    for (let row = cursor.next(); row; row = cursor.next()) out.push(decodeDataKeyHeader(row.key)!);
  }
  return out;
}

const DDL = [
  "CREATE TABLE t (id INTEGER PRIMARY KEY, g INT, body TEXT)",
  "CREATE INDEX t_g ON t (g)",
  // 複合の主キー。先頭の列が同じ行は 1 つの slot に集まり、(owner, at) の索引はその slot の中に置かれる (ローカル索引)。
  "CREATE TABLE m (owner TEXT, seq INT, at INT, PRIMARY KEY (owner, seq)) WITHOUT ROWID",
  "CREATE INDEX m_owner_at ON m (owner, at)",
  "CREATE TABLE h (k TEXT PRIMARY KEY, v INT)",
];
const big = "x".repeat(700_000);
const LOAD = [
  `INSERT INTO t VALUES ${Array.from({ length: 300 }, (_, i) => `(${i + 1}, ${i % 7}, 'b${i}')`).join(", ")}`,
  // 自動の rowid。
  "INSERT INTO t (g, body) VALUES (1, 'auto'), (2, 'auto')",
  // TOAST のチャンクになる大きさ。
  `INSERT INTO t VALUES (1000, 3, '${big}')`,
  `INSERT INTO m VALUES ${Array.from({ length: 200 }, (_, i) => `('o${i % 20}', ${i}, ${(i * 7) % 50})`).join(", ")}`,
  `INSERT INTO h VALUES ${Array.from({ length: 100 }, (_, i) => `('k${i}', ${i})`).join(", ")}`,
  "UPDATE t SET g = g + 1 WHERE id % 10 = 0",
  "DELETE FROM t WHERE id % 13 = 0",
  "UPDATE m SET seq = seq + 1000 WHERE owner = 'o3'",
  // 主キーを変えて slot を移す。大きい値も一緒に移る。
  "UPDATE t SET id = 2000 WHERE id = 1000",
];
const QUERIES = [
  "SELECT id, g, body FROM t WHERE id = 7",
  "SELECT id, length(body) FROM t WHERE id = 2000",
  "SELECT id, body FROM t WHERE id IN (1, 2, 3, 301, 302, 999)",
  "SELECT count(*), sum(g) FROM t",
  "SELECT id FROM t WHERE g = 3 ORDER BY id",
  "SELECT seq, at FROM m WHERE owner = 'o3' ORDER BY seq",
  "SELECT seq FROM m WHERE owner = 'o5' AND at > 10 ORDER BY at, seq",
  "SELECT t.id, m.seq FROM m JOIN t ON t.id = m.seq WHERE m.owner = 'o7' ORDER BY m.seq",
  "SELECT k, v FROM h WHERE k = 'k42'",
  "SELECT v FROM h WHERE v BETWEEN 10 AND 14 ORDER BY v",
];

describe("表ごとの slot の数", () => {
  for (const [layout, hashSlots] of [["新しい表 (256)", NEW_TABLE_HASH_SLOTS], ["欄のない表 (65,536)", MAX_HASH_SLOTS]] as const) {
    it(`${layout}: 行・ローカル索引・TOAST が表の slot に置かれ、読み書きが SQLite と一致する`, async () => {
      const c: Cluster = new SimCluster<V2CoprocessorPlan>({ seed: 5, regions: 4, splitTables: [1, 2, 3], coprocessorRunner: runV2Coprocessor });
      const oracle = new SqliteOracle();
      try {
        const sql = new SqlEngine(c.client);
        for (const ddl of DDL) {
          oracle.db.exec(ddl);
          const stmt = bindSingleStatement(ddl, await c.client.getCatalog());
          if (stmt.kind !== "ddl") throw Error("not DDL");
          const { mutation } = stmt;
          // 前の版の配置の表は、SQL からは作れない。作るときの操作に slot の数を渡す。
          await c.client.executeDdl(mutation.kind === "create_table" ? { ...mutation, hashSlots } : mutation);
        }
        const catalog = await c.client.getCatalog({ fresh: true });
        const tables = ["t", "m", "h"].map((name) => catalog.tablesByFoldedName.get(name)!);
        // 65,536 は欄を持たない (前の版のカタログと同じ形)。
        expect(tables.map((t) => t.hashSlots)).toEqual(tables.map(() => (hashSlots === MAX_HASH_SLOTS ? undefined : hashSlots)));

        for (const stmt of LOAD) {
          oracle.db.exec(stmt);
          await c.run(sql.run(stmt));
        }
        for (const q of QUERIES) {
          const cmp = compareStrictResults(oracle.run(q), await c.run(sql.run(q)), { sortMode: /ORDER BY/.test(q) ? "nosort" : "rowsort" });
          expect(cmp, `${q}\n${cmp.diff ?? ""}`).toMatchObject({ ok: true });
        }

        const stride = MAX_HASH_SLOTS / hashSlots;
        for (const table of tables) {
          const keys = keysOf(c, table.tableId);
          expect(keys.length).toBeGreaterThan(0);
          // 行とローカル索引の項目は、表の slot の番号に載る。
          expect(keys.filter((k) => k.slot16 % stride !== 0)).toEqual([]);
          const rowSlots = new Set(keys.filter((k) => k.kind === 0).map((k) => k.slot16));
          // 行と一緒に置くものは、行のある slot にしかない。
          expect(keys.filter((k) => k.kind !== 0 && !rowSlots.has(k.slot16))).toEqual([]);
          if (table.name === "t") {
            // 大きい値のチャンクは、行が今あるキーの下に置かれ、主キーを変える前のキーの下には残らない。
            const chunks = (id: bigint) => {
              const span = encodeOverflowRowSpan(encodeDataKeyForPk(table, [sqlInt(id)]));
              let n = 0;
              for (const { regionId } of c.meta.routes()) {
                const region = c.region(regionId);
                const cursor = region.store.openCursor(span, region.issue());
                while (cursor.next()) n++;
              }
              return n;
            };
            expect(chunks(2000n)).toBeGreaterThan(0);
            expect(chunks(1000n)).toBe(0);
            expect(rowSlots.has(slotOf(table, sqlInt(7n)))).toBe(true);
            // 連番の主キーは slot に散る。65,536 では、ほぼ行ごとに違う slot になる。
            expect(rowSlots.size).toBeGreaterThan(hashSlots === MAX_HASH_SLOTS ? 250 : 150);
          }
          if (table.name === "m") expect(keys.some((k) => k.kind !== 0)).toBe(true);
        }
        // 256 個の表では、16 ビットのハッシュを 256 の倍数に切り下げた所に入る。
        if (hashSlots === NEW_TABLE_HASH_SLOTS) expect(slotOf(tables[0]!, sqlInt(7n))).toBe(slot16Of(sqlInt(7n)) & 0xff00);
      } finally {
        oracle.close();
        c.close();
      }
    });
  }

  it("FTS5 の表の行も、表の slot から読む", async () => {
    const c: Cluster = new SimCluster<V2CoprocessorPlan>({ seed: 5, regions: 4, coprocessorRunner: runV2Coprocessor });
    const oracle = new SqliteOracle();
    try {
      const sql = new SqlEngine(c.client);
      for (const stmt of [
        "CREATE VIRTUAL TABLE f USING fts5(title, body)",
        `INSERT INTO f (rowid, title, body) VALUES ${Array.from({ length: 80 }, (_, i) => `(${i + 1}, 'title ${i % 5}', 'word${i % 9} text')`).join(", ")}`,
      ]) {
        oracle.db.exec(stmt);
        await c.run(sql.run(stmt));
      }
      expect((await c.client.getCatalog({ fresh: true })).tablesByFoldedName.get("f")!.hashSlots).toBe(NEW_TABLE_HASH_SLOTS);
      for (const q of ["SELECT rowid, title, body FROM f WHERE f MATCH 'word3' ORDER BY rowid", "SELECT title FROM f WHERE rowid = 40", "SELECT count(*) FROM f"]) {
        const cmp = compareStrictResults(oracle.run(q), await c.run(sql.run(q)), { sortMode: /ORDER BY/.test(q) ? "nosort" : "rowsort" });
        expect(cmp, `${q}\n${cmp.diff ?? ""}`).toMatchObject({ ok: true });
      }
    } finally {
      oracle.close();
      c.close();
    }
  });
});
