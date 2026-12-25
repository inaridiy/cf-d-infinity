// ORDER BY の同じ順位の行の順 (src/sql/tie-order.ts) の検査。
//
// 1 つの表を読む ORDER BY は、最後に主キーを暗黙の項として持つ (向きは、書かれた最後の項の向き)。すると順は 1 つに決まるので、
// 同じ文はどの読み方でも同じ行を同じ順で返す。ここでは、同じ順を SQLite に全部書いて渡した答え (`ORDER BY 項, 主キー`) と、
// 次の読み方の答えを 1 行ずつ比べる:
// - Tier 1 (Region の Coprocessor と索引の順の読取)。Region は 1・4・8
// - 最適化を止めた計画
// - Tier 2 (分散問い合わせ)
// - 取引の中で、確定していない書込をした後
// 索引の組は seed ごとに変える。索引が変わっても答えは変わらない。
// 主キーの範囲と、主キーから始まる並びも混ぜる (slot ごとの区間と、その併合。test/pk-order.test.ts)。

import { describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { buildRegionSst, flushRegionWalToR2 } from "../src/r2/wal-sst";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import type { SqlValue } from "../src/value";
import { SqliteOracle } from "./oracle/sqlite-oracle";
import { SimCluster } from "./sim/sim-cluster";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.TIE_SEEDS?.split(",").map(Number) ?? [1, 2, 3];

interface Table {
  readonly name: string;
  readonly ddl: string;
  /** 主キーの列と、鍵の中の向き。主キーを書いていない表は rowid。 */
  readonly key: readonly (readonly [column: string, dir: "ASC" | "DESC"])[];
  /** 行の鍵とは別に、宣言した主キーの先頭の列 (rowid の表)。並びの先頭の項に混ぜる。 */
  readonly lead?: string;
  /** 行を 1 つ作る VALUES の中身 (i は 0 から)。 */
  readonly row: (i: number, cells: string) => string;
  /** 主キーの先頭の列への範囲の条件 (slot ごとの区間になる)。 */
  readonly ranges: readonly string[];
}

// a・b・n は同じ値の行が多い。t は NOCASE で、大文字と小文字だけが違う値を持つ。n と t は NULL を持つ。
const COLS = "a INT, b INT, t TEXT COLLATE NOCASE, n INT";
const TABLES: readonly Table[] = [
  { name: "r", ddl: `CREATE TABLE r (id INTEGER PRIMARY KEY, ${COLS})`, key: [["id", "ASC"]], row: (i, c) => `(${i * 7 + 1}, ${c})`, ranges: ["id > 150", "id BETWEEN 40 AND 260", "id <= 99"] },
  // TEXT の主キーは索引になり、行の鍵は隠れた rowid になる。rowid は挿入の順に増えるが、値は SQLite と違う (docs/overview.md) ので、
  // 範囲は宣言した主キーに掛ける (その項目も slot ごとの区間に並ぶ)。
  { name: "h", ddl: `CREATE TABLE h (k TEXT PRIMARY KEY, ${COLS})`, key: [["rowid", "ASC"]], lead: "k", row: (i, c) => `('k${(i * 37) % 101}', ${c})`, ranges: ["k > 'k5'", "k BETWEEN 'k2' AND 'k6'"] },
  { name: "x", ddl: `CREATE TABLE x (${COLS})`, key: [["rowid", "ASC"]], row: (_, c) => `(${c})`, ranges: ["rowid >= 30", "rowid < 12"] },
  { name: "w", ddl: `CREATE TABLE w (k INT, ${COLS}, PRIMARY KEY (k)) WITHOUT ROWID`, key: [["k", "ASC"]], row: (i, c) => `(${(i * 37) % 101}, ${c})`, ranges: ["k > 60", "k BETWEEN 10 AND 45"] },
  { name: "wd", ddl: `CREATE TABLE wd (k TEXT, ${COLS}, PRIMARY KEY (k DESC)) WITHOUT ROWID`, key: [["k", "DESC"]], row: (i, c) => `('k${(i * 37) % 101}', ${c})`, ranges: ["k > 'k5'", "k BETWEEN 'k2' AND 'k6'"] },
  {
    name: "w2",
    ddl: `CREATE TABLE w2 (p INT, k INT, ${COLS}, PRIMARY KEY (p, k DESC)) WITHOUT ROWID`,
    key: [["p", "ASC"], ["k", "DESC"]],
    row: (i, c) => `(${i % 3}, ${i}, ${c})`,
    ranges: ["p >= 1", "p = 1 AND k > 20", "p = 2", "p < 2 AND k < 30"],
  },
];
const VIEW = "CREATE VIEW rv AS SELECT id, a, b, t FROM r WHERE b <> 1";
const ROWS = 48;

const INDEXES = ["(a)", "(a DESC)", "(a, b)", "(a DESC, b)", "(b, a)", "(t)", "(n)", "(a) WHERE b > 0", "(n, a DESC)"];
const TERMS = ["a", "b", "t", "n", "a + b", "t COLLATE BINARY", "-a"];
const WHERES = ["", "", "", "WHERE a = 1", "WHERE b > 0", "WHERE n IS NULL", "WHERE a IN (0, 2)", "WHERE a = 2 AND b = 1", "WHERE t = 'x'"];

const cells = (rng: SeededRng): string => {
  const t = rng.pick(["'x'", "'X'", "'y'", "'Y '", "NULL"]);
  const n = rng.pick(["NULL", "0", "1"]);
  return `${rng.int(0, 4)}, ${rng.int(0, 3)}, ${t}, ${n}`;
};

/** 書かれた項の後ろに、主キーを最後の項の向きで足した ORDER BY。SQLite には、これを全部書いて渡す。 */
function totalOrder(table: Table, terms: readonly string[]): string {
  const reversed = / DESC( NULLS (FIRST|LAST))?$/.test(terms[terms.length - 1]!);
  const key = table.key.map(([column, dir]) => `${column} ${(dir === "DESC") !== reversed ? "DESC" : "ASC"}`);
  return [...terms, ...key].join(", ");
}

interface Query {
  /** D∞ に渡す文 (主キーは書かない)。 */
  readonly sql: string;
  /** SQLite に渡す文 (主キーまで書く)。 */
  readonly total: string;
}

function randomQuery(rng: SeededRng): Query {
  const table = rng.pick(TABLES);
  const shape = rng.int(0, 10);
  const view = table.name === "r" && shape === 0;
  const derived = shape === 1;
  const rowid = table.key[0]![0] === "rowid";
  const terms: string[] = [];
  const count = rng.pick([1, 1, 1, 2, 2, 3]);
  for (let i = 0; i < count; i++) {
    // 主キーの一部だけを書いた並び (残りの列が足される)。導出表の外からは rowid が見えないので、そこでは書かない。
    // 先頭の項は、4 回に 1 回は主キーの先頭の列にする (主キーの順に slot を併合して読む)。
    const lead = i === 0 && rng.int(0, 4) === 0;
    const declared = lead && table.lead && rng.bool(0.5) ? table.lead : undefined;
    const key = declared ?? ((lead || rng.int(0, 10) === 0) && !(derived && rowid) ? table.key[lead ? 0 : rng.int(0, table.key.length)]![0] : undefined);
    const term = key ?? rng.pick(view ? TERMS.filter((t) => !/\bn\b/.test(t)) : TERMS);
    const nulls = rng.int(0, 8) === 0 ? rng.pick([" NULLS FIRST", " NULLS LAST"]) : "";
    terms.push(`${term}${rng.pick(["", "", " ASC", " DESC", " DESC"])}${nulls}`);
  }
  const where = rng.int(0, 3) === 0 ? `WHERE ${rng.pick(table.ranges)}` : rng.pick(WHERES);
  const limit = rng.pick(["", "LIMIT 1", "LIMIT 5", "LIMIT 9", "LIMIT 5 OFFSET 3", "LIMIT 7 OFFSET 11", "LIMIT 40"]);
  // 主キーを選ばない文は、索引だけで答えられる (カバリング)。同じ順位の行の順は、他の列に現れる。
  const list = rng.pick(["*", "*", "a, b, t, n", "b, n", "a, t"]);
  const cols = view ? (list === "*" ? "*" : "a, b, t") : derived && list === "*" ? "a, b, t, n" : list;
  // SQLite に渡す側だけ、導出表の内側で rowid に名前を付けて出す。
  const from = (total: boolean) =>
    view ? "rv" : derived ? `(SELECT ${total && rowid ? "rowid AS rid, " : ""}* FROM ${table.name} ${where})` : `${table.name} ${where}`;
  const build = (order: string, total: boolean) => `SELECT ${cols} FROM ${from(total)} ORDER BY ${order} ${limit}`.replace(/\s+/g, " ").trim();
  const total = totalOrder(table, terms);
  return { sql: build(terms.join(", "), false), total: build(derived && rowid ? total.replace(/\browid (ASC|DESC)$/, "rid $1") : total, true) };
}

const show = (rows: readonly (readonly SqlValue[])[]) =>
  rows.map((r) => r.map((v) => (v === null ? "NULL" : v.tag === "blob" ? "x" + Buffer.from(v.value).toString("hex") : `${v.tag[0]}:${String(v.value)}`)).join("|"));

for (const seed of SEEDS) {
  describe(`同じ順位の行の順: seed ${seed}`, () => {
    for (const regions of [1, 4, 8] as const) {
      it(`Region ${regions}: どの読み方も、主キーまで書いた SQLite の順と同じ行を返す`, async () => {
        const rng = new SeededRng(seed * 1000 + regions);
        const c = new SimCluster<V2CoprocessorPlan>({
          seed,
          regions,
          splitTables: TABLES.map((_, i) => i + 1),
          coprocessorRunner: runV2Coprocessor,
        });
        const oracle = new SqliteOracle();
        try {
          const tier1 = new SqlEngine(c.client);
          const plain = new SqlEngine(c.client, { disableOptimizations: true });
          const both = async (sql: string) => {
            oracle.db.exec(sql);
            await tier1.run(sql);
          };
          for (const table of TABLES) {
            await both(table.ddl);
            for (let at = 0; at < ROWS; at += 12) {
              await both(`INSERT INTO ${table.name} VALUES ${Array.from({ length: 12 }, (_, i) => table.row(at + i, cells(rng))).join(", ")}`);
            }
            for (const index of INDEXES.filter(() => rng.int(0, 4) === 0)) {
              await both(`CREATE INDEX ${table.name}_${INDEXES.indexOf(index)} ON ${table.name} ${index}`);
            }
          }
          await both(VIEW);
          for (const { regionId } of c.meta.routes()) {
            await flushRegionWalToR2(c.rpc, c.r2, regionId);
            await buildRegionSst(c.rpc, c.r2, regionId, c.rt.uuid(), 4_000);
          }

          const queries = Array.from({ length: 60 }, () => randomQuery(rng));
          for (const q of queries) {
            const expected = show(oracle.run(q.total).rows);
            expect(show((await c.run(tier1.run(q.sql))).rows), `Tier 1: ${q.sql}`).toEqual(expected);
            expect(show((await c.run(plain.run(q.sql))).rows), `最適化なし: ${q.sql}`).toEqual(expected);
            expect(show((await c.run(c.mpp().run(q.sql))).rows), `Tier 2: ${q.sql}`).toEqual(expected);
          }

          // 確定していない書込の後。読む範囲に、足した行・消した行・並びの列を変えた行がある。
          oracle.db.exec("BEGIN");
          await c.run(tier1.begin());
          for (const table of TABLES) {
            const fresh = Array.from({ length: 6 }, (_, i) => table.row(ROWS + i, cells(rng))).join(", ");
            for (const sql of [
              `INSERT INTO ${table.name} VALUES ${fresh}`,
              `DELETE FROM ${table.name} WHERE a = 1 AND b = 0`,
              `UPDATE ${table.name} SET a = 3 - a, t = 'X' WHERE b = 2`,
            ]) {
              oracle.db.exec(sql);
              await c.run(tier1.run(sql));
            }
          }
          for (const q of queries) {
            expect(show((await c.run(tier1.run(q.sql))).rows), `取引の中: ${q.sql}`).toEqual(show(oracle.run(q.total).rows));
          }
          oracle.db.exec("ROLLBACK");
          await c.run(tier1.rollback());
        } finally {
          oracle.close();
          c.close();
        }
      });
    }
  });
}
