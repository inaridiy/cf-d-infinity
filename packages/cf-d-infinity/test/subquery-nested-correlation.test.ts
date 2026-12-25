// 外側の行に依らない副問い合わせは、中に「自分の行への相関副問い合わせ」があっても、文の中で 1 度だけ評価する。
//
// 副問い合わせの `correlated` は、その計画が自分の外の行を参照するかどうかで決める (binder-scope.ts の planReachesOutside)。
// 前は、中に相関副問い合わせが 1 つでもあれば真になり、外側の行ごとに評価し直していた。「組ごとの最新の行」を IN で使う
// 普通の形で、外側の行の数だけ副問い合わせを読み直す。UPDATE の SET に置くと、前の行の書込が見えて、SQLite と違う値になった。
// 乱択の検査は test/cost-oracle.test.ts (Stmt.once と、SET に置いた UPDATE)。

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { CostBed } from "./cost/harness";
import { spansFromCuts } from "./sim/region-cuts";

describe("中に相関副問い合わせを持つ、外側の行に依らない副問い合わせ", () => {
  let bed: CostBed;
  const sorted = (o: Awaited<ReturnType<CostBed["measure"]>>["outcome"]) =>
    "error" in o ? o.error : o.rows.map((r) => r.map((v) => (v === null ? "NULL" : String(v.value))).join("|")).sort();
  beforeAll(async () => {
    // t: 300 行。c: t の 1 行につき 3 行。
    bed = await CostBed.of(
      [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INT, title TEXT)",
        "CREATE TABLE c (id INTEGER PRIMARY KEY, pid INT, at INT)",
        "CREATE INDEX c_pid ON c (pid, at)",
        `INSERT INTO t VALUES ${Array.from({ length: 300 }, (_, i) => `(${i + 1}, ${i % 10}, 't${i}')`).join(", ")}`,
        `INSERT INTO c VALUES ${Array.from({ length: 900 }, (_, i) => `(${i + 1}, ${(i % 300) + 1}, ${i % 7})`).join(", ")}`,
      ],
      spansFromCuts([]),
    );
  });
  afterAll(() => bed.close());

  // [文、副問い合わせだけの文、副問い合わせを除いた文]
  const latest = "SELECT c.pid FROM c WHERE c.at = (SELECT max(c2.at) FROM c c2 WHERE c2.pid = c.pid)";
  const later = "SELECT count(*) FROM c WHERE EXISTS (SELECT 1 FROM c c2 WHERE c2.pid = c.pid AND c2.id > c.id)";
  for (const [sql, inner, outer] of [
    // 組ごとの最新の行を IN で使う。
    [`SELECT t.id FROM t WHERE t.id IN (${latest})`, latest, "SELECT t.id FROM t"],
    [`SELECT t.id, (${later}) FROM t WHERE t.id <= 10`, later, "SELECT t.id FROM t WHERE t.id <= 10"],
    [`SELECT t.id FROM t WHERE t.id <= 10 AND t.a < (${later})`, later, "SELECT t.id, t.a FROM t WHERE t.id <= 10"],
    [`SELECT t.id FROM t WHERE t.id <= 10 AND EXISTS (${latest})`, latest, "SELECT t.id FROM t WHERE t.id <= 10"],
    [`SELECT t.id FROM t WHERE t.id <= 10 AND t.id NOT IN (${latest} AND c.at = 6)`, `${latest} AND c.at = 6`, "SELECT t.id FROM t WHERE t.id <= 10"],
  ] as const)
    it(sql, async () => {
      const got = await bed.measure(sql, "auto");
      expect(sorted(got.outcome)).toEqual(sorted(bed.sqlite(sql, "auto")));
      const [alone, rest] = [await bed.measure(inner, "auto"), await bed.measure(outer, "auto")];
      // 前は、外側の行ごとに副問い合わせを読み直した (最初の文で、読む行 540,300、RPC 601)。
      expect(got.rows, got.methods).toBeLessThanOrEqual(alone.rows + rest.rows);
      expect(got.rpcs, got.methods).toBeLessThanOrEqual(alone.rpcs + rest.rpcs);
    });

  it("UPDATE の SET に置いた副問い合わせは、書き換える前に 1 度だけ評価する (SQLite と同じ値)", async () => {
    for (const sql of [
      "UPDATE t SET a = (SELECT count(*) FROM t b WHERE b.a > 3 AND EXISTS (SELECT 1 FROM t e WHERE e.a = b.a AND e.id <> b.id)) WHERE id <= 50",
      "UPDATE t SET a = a + (SELECT max(b.a) FROM t b WHERE b.id = (SELECT max(e.id) FROM t e WHERE e.a = b.a)) WHERE id > 250",
    ]) {
      const got = await bed.measure(sql, "auto");
      expect("error" in got.outcome ? got.outcome.error : "ok", sql).toBe("ok");
      bed.sqlite(sql, "auto");
      const all = "SELECT id, a FROM t";
      expect(sorted((await bed.measure(all, "auto")).outcome), sql).toEqual(sorted(bed.sqlite(all, "auto")));
    }
  });
});
