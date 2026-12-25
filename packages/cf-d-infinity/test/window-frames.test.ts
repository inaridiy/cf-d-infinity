// 窓の枠を SQLite と厳密に比べる: ROWS / RANGE / GROUPS、EXCLUDE、offset の式と引数、誤り。

import { describe, it } from "vitest";
import { sqlBlob, sqlInt, sqlReal, sqlText, type SqlValue } from "../src/value";
import { DiffWorld, seedRange } from "./sim/diff-world";
import { SeededRng } from "./sim/virtual-runtime";

async function world(seed: number, fn: (w: DiffWorld) => Promise<void>) {
  const w = new DiffWorld(seed);
  try {
    await fn(w);
  } finally {
    w.close();
  }
}

describe("窓の枠", () => {
  it("書き方ごとの答えと誤り", () =>
    world(1, async (w) => {
      await w.checkAll(["CREATE TABLE t (a, k)", "CREATE TABLE e (a)", "INSERT INTO t VALUES (1, 1), (2, 1), (2, 2), (3, 2), (5, 2), (NULL, 1)"]);
      await w.checkAll([
        "SELECT sum(a) OVER (ROWS -1 PRECEDING) FROM e",
        "SELECT sum(a) OVER (ORDER BY a ROWS -1 PRECEDING) FROM t",
        "SELECT sum(a) OVER (ORDER BY a ROWS a PRECEDING) FROM t",
        "SELECT sum(a) OVER (ORDER BY a ROWS a PRECEDING) FROM e",
        "SELECT sum(a) OVER (ORDER BY a ROWS (SELECT 1) PRECEDING) FROM t",
        "SELECT sum(a) OVER (ORDER BY a ROWS 1+1 PRECEDING) FROM t",
        "SELECT sum(a) OVER (ORDER BY a ROWS abs(-1) PRECEDING) FROM t",
        "SELECT sum(a) OVER (ORDER BY a ROWS '1' PRECEDING) FROM t",
        "SELECT sum(a) OVER (ORDER BY a ROWS 1.5 PRECEDING) FROM t",
        "SELECT sum(a) OVER (ORDER BY a RANGE 1.5 PRECEDING) FROM t",
        "SELECT sum(a) OVER (ORDER BY a RANGE '1' PRECEDING) FROM t",
        "SELECT sum(a) OVER (ORDER BY a RANGE x'31' PRECEDING) FROM t",
        "SELECT sum(a) OVER (ORDER BY a RANGE NULL PRECEDING) FROM t",
        "SELECT sum(a) OVER (ORDER BY a GROUPS 1 PRECEDING) FROM t",
        "SELECT sum(a) OVER (GROUPS 1 PRECEDING) FROM t",
        "SELECT sum(a) OVER (GROUPS CURRENT ROW) FROM t",
        "SELECT sum(a) OVER (ORDER BY a GROUPS 1.0 PRECEDING) FROM t",
        "SELECT sum(a) OVER (ORDER BY a GROUPS -1 PRECEDING) FROM t",
        "SELECT sum(a) OVER (ORDER BY a GROUPS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM t",
        "SELECT sum(a) OVER (ORDER BY a GROUPS BETWEEN 2 PRECEDING AND 1 PRECEDING) FROM t",
        "SELECT a, count(*) OVER (ORDER BY a ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) FROM t",
        "SELECT a, count(*) OVER (ORDER BY a EXCLUDE GROUP) FROM t",
        "SELECT a, count(*) OVER (ORDER BY a RANGE UNBOUNDED PRECEDING EXCLUDE GROUP) FROM t",
        "SELECT a, count(*) OVER (ORDER BY a RANGE UNBOUNDED PRECEDING EXCLUDE TIES) FROM t",
        "SELECT a, first_value(a) OVER (ORDER BY a ROWS 1 PRECEDING EXCLUDE CURRENT ROW), last_value(a) OVER (ORDER BY a ROWS 1 PRECEDING EXCLUDE CURRENT ROW), nth_value(a, 1) OVER (ORDER BY a ROWS 1 PRECEDING EXCLUDE CURRENT ROW) FROM t",
        "SELECT a, rank() OVER (ORDER BY a ROWS 1 PRECEDING EXCLUDE CURRENT ROW) FROM t",
        "SELECT a, row_number() OVER (ORDER BY a ROWS 1 PRECEDING EXCLUDE GROUP), lag(a) OVER (ORDER BY a GROUPS 1 PRECEDING EXCLUDE GROUP) FROM t",
        "SELECT sum(a) OVER (EXCLUDE CURRENT ROW) FROM t",
        "SELECT count(DISTINCT a) OVER () FROM t",
        "SELECT group_concat(a) OVER (ORDER BY a ROWS 2 PRECEDING EXCLUDE CURRENT ROW) FROM t",
        "SELECT row_number() OVER (ROWS -1 PRECEDING) FROM t",
      ], { ordered: false });
    }));

  it("offset の引数", () =>
    world(2, async (w) => {
      await w.checkAll(["CREATE TABLE t (a INTEGER)", "INSERT INTO t VALUES (1), (2), (2), (4), (7), (NULL)"]);
      const values: SqlValue[] = [null, sqlInt(0n), sqlInt(2n), sqlInt(-1n), sqlReal(1), sqlReal(1.5), sqlReal(-0.5), sqlText("1"), sqlText("x"), sqlText("1.5"), sqlBlob(new Uint8Array([49]))];
      for (const units of ["ROWS", "RANGE", "GROUPS"])
        for (const v of values) {
          await w.check(`SELECT a, sum(a) OVER (ORDER BY a ${units} ? PRECEDING) AS s FROM t ORDER BY a, s`, [v]);
          await w.check(`SELECT a, count(*) OVER w AS s FROM t WINDOW w AS (ORDER BY a DESC ${units} BETWEEN ?1 PRECEDING AND ?1 + 1 FOLLOWING) ORDER BY a, s`, [v]);
          await w.check(`SELECT a, count(*) OVER (ORDER BY a ${units} BETWEEN CURRENT ROW AND ? FOLLOWING) AS s FROM t WHERE a > 100`, [v]);
        }
    }));

  for (const seed of seedRange(16))
    it(`乱数の枠 seed ${seed}`, () =>
      world(seed, async (w) => {
        const rng = new SeededRng(seed * 41 + 7);
        const pick = <T>(xs: readonly T[]) => xs[rng.int(0, xs.length)]!;
        await w.check("CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, o, v)");
        // 順序の値は整数・実数・文字列・NULL を混ぜ、同順位が多くなるように狭い範囲から選ぶ。
        const o = () => pick(["1", "2", "3", "4", "6", "2.5", "NULL", ...(seed % 3 === 0 ? ["'a'", "'b'"] : []), ...(seed % 4 === 1 ? ["2979304511135040515", "2979304511135040516", "-9007199254740993"] : [])]);
        const v = () => pick(["1", "2", "3", "10", "NULL", ...(seed % 2 === 0 ? ["0.5"] : [])]);
        await w.check(`INSERT INTO t (g, o, v) VALUES ${Array.from({ length: rng.int(1, 25) }, () => `(${rng.int(0, 3)}, ${o()}, ${v()})`).join(", ")}`);
        for (let i = 0; i < 40; i++) {
          if (i === 25) await w.checkAll(["BEGIN", "INSERT INTO t (g, o, v) VALUES (1, 2, 4), (1, 2, 5)", "DELETE FROM t WHERE id = 2"]);
          const units = pick(["ROWS", "RANGE", "GROUPS", "GROUPS"]);
          const n = () => pick(["0", "1", "2", "5", ...(units === "RANGE" ? ["0.5", "0.3"] : [])]);
          const edge = () => pick(["UNBOUNDED PRECEDING", `${n()} PRECEDING`, "CURRENT ROW", `${n()} FOLLOWING`, "UNBOUNDED FOLLOWING"]);
          const extent = pick([() => edge(), () => `BETWEEN ${edge()} AND ${edge()}`, () => `BETWEEN ${edge()} AND ${edge()}`])();
          const exclude = pick(["", "", " EXCLUDE NO OTHERS", " EXCLUDE CURRENT ROW", " EXCLUDE GROUP", " EXCLUDE TIES"]);
          // RANGE の offset は ORDER BY が 1 項のときだけ書ける。同順位の並びは不定なので、行の並びで変わる関数では id で決める。
          const total = units !== "RANGE" && pick([true, false]);
          const order = `ORDER BY o${pick(["", " DESC", " NULLS LAST"])}${total || units === "ROWS" ? ", id" : ""}`;
          const byRow = total || units === "ROWS";
          const f = pick([
            "sum(v)",
            "count(*)",
            "count(v)",
            "min(v)",
            "max(v)",
            "total(v)",
            "sum(v) FILTER (WHERE v > 1)",
            ...(byRow ? ["group_concat(v)", "first_value(id)", "last_value(id)", "nth_value(id, 2)", "nth_value(id, 3)", "lag(id)", "row_number()"] : ["first_value(o)", "last_value(o)", "rank()", "dense_rank()"]),
          ]);
          await w.check(
            `SELECT id, ${f} OVER (${pick(["", "PARTITION BY g "])}${order} ${units} ${extent}${exclude}) AS r FROM t ORDER BY id`,
          );
        }
        await w.check("ROLLBACK");
      }));

  // SQLite の sum() は、枠に入る行を足し、出た行を引く。実数が一度でも混じると、枠を出た後も実数で数える。整数だけの和が途中で
  // 桁あふれすると、枠の中の和が収まっていても誤りになる。D∞ は枠の中の和だけを見るので、大きい整数は、途中の和が枠の和を超えない
  // 形だけで比べる。nth_value の番号は、EXCLUDE のある枠では、枠に行があるときだけ調べる。
  for (const seed of seedRange(16))
    it(`大きい整数と実数の混ざる枠、行で変わる nth_value の番号 seed ${seed}`, () =>
      world(seed, async (w) => {
        const rng = new SeededRng(seed * 53 + 11);
        const pick = <T>(xs: readonly T[]) => xs[rng.int(0, xs.length)]!;
        for (let round = 0; round < 8; round++) {
          await w.checkAll(["DROP TABLE IF EXISTS t", "CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, o INTEGER, v, k)"]);
          const big = rng.int(0, 2) === 1;
          const v = () => pick(["1", "2", "NULL", "'3'", ...(big ? ["9223372036854775807", "4611686018427387904"] : ["-4"]), ...(round % 2 ? ["1.5", "0.25", "'x'"] : [])]);
          const k = () => pick(["1", "1", "2", "3", ...(round % 4 > 1 ? ["0", "NULL", "'2'", "1.5", "2.0"] : [])]);
          await w.check(`INSERT INTO t (g, o, v, k) VALUES ${Array.from({ length: rng.int(3, 8) }, () => `(${rng.int(0, 2)}, ${rng.int(0, 5)}, ${v()}, ${k()})`).join(", ")}`);
          for (let i = 0; i < 12; i++) {
            const f = pick(["sum(v)", "sum(v)", "sum(v)", "sum(v) FILTER (WHERE id <> 2)", "avg(v)", "total(v)", "nth_value(id, k)", "nth_value(id, 0)", "nth_value(id, 2)"]);
            const plain = big && !f.startsWith("nth");
            const units = pick(["ROWS", "ROWS", "GROUPS", ...(plain ? [] : ["RANGE"])]);
            const byId = plain || units === "ROWS" || f.startsWith("nth");
            const start = () => pick(["UNBOUNDED PRECEDING", "1 PRECEDING", "2 PRECEDING", "CURRENT ROW", ...(plain ? [] : ["1 FOLLOWING", "2 FOLLOWING"])]);
            const end = () => pick(["1 PRECEDING", "2 PRECEDING", "CURRENT ROW", "1 FOLLOWING", "2 FOLLOWING", ...(plain ? [] : ["UNBOUNDED FOLLOWING"])]);
            const exclude = pick(["", "", "", " EXCLUDE NO OTHERS", " EXCLUDE CURRENT ROW", " EXCLUDE GROUP", " EXCLUDE TIES"]);
            const order = byId && units === "RANGE" ? "id" : `o${byId ? ", id" : ""}`;
            await w.check(`SELECT id, ${f} OVER (${pick(["", "PARTITION BY g "])}ORDER BY ${order} ${units} BETWEEN ${start()} AND ${end()}${exclude}) AS r FROM t ORDER BY id`);
          }
        }
      }));
});
