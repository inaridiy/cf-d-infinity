// 範囲だけで絞る読み方どうしの順 (src/sql/optimizer-spans.ts の rankRangeReads)。
//
//   CREATE INDEX t_c ON t (c) WHERE deleted_at IS NULL
//   SELECT id, body FROM t WHERE id > ? AND deleted_at IS NULL AND c > 5 ORDER BY id LIMIT 20     -- カーソルでのページ送り
//   SELECT id, body FROM t WHERE id > ? AND id <= ? AND deleted_at IS NULL AND c > 5
//
// 主キーの範囲と二次索引の範囲のどちらが狭いかは、表の統計がないので分からない。点数は 部分索引 > 主キー > 普通の索引 の順
// なので、上の文は部分索引の範囲 (論理削除していない行の、ほとんど全部) を読み、項目の数だけ行を引いていた。
// 主キーの範囲が、欲しい並びで読める (LIMIT の行数で止まれる) か、両側が閉じているのに相手が片側だけなら、主キーを先にする。
// SQLite も、どちらの文も主キーの範囲で読む。
//
// 乱択の検査: test/cost-oracle.test.ts (生成器の key-range の文。費用オラクルの seed 4037 が最初に見つけた)。

import { describe, expect, it } from "vitest";
import type { SqlValue } from "../src/value";
import { CostBed, type Outcome } from "./cost/harness";
import { spansFromCuts } from "./sim/region-cuts";

const text = (o: Outcome) => ("error" in o ? [`error: ${o.error}`] : o.rows.map((r) => r.map((v: SqlValue) => (v === null ? "NULL" : String(v.value))).join("|")));
const batches = (n: number, row: (i: number) => string) =>
  Array.from({ length: Math.ceil(n / 500) }, (_, b) => `INSERT INTO t VALUES ${Array.from({ length: Math.min(500, n - b * 500) }, (_, k) => row(b * 500 + k)).join(", ")}`);

/** 主キーの形ごとの、宣言・i 行目の鍵・鍵の定数。 */
const KEYS = {
  "INTEGER PRIMARY KEY": { id: (i: number) => String(i + 1), at: (i: number) => String(i) },
  "TEXT PRIMARY KEY": { id: (i: number) => `'k${String(i + 1).padStart(5, "0")}'`, at: (i: number) => `'k${String(i).padStart(5, "0")}'` },
} as const;
type Key = keyof typeof KEYS;

/** n 行の表。10 行に 1 行が論理削除済み、20 行に 1 行が done = 0。c は 0〜96、u は行ごとに違う。 */
const table = (key: Key, n: number, indexes: readonly string[]) => [
  `CREATE TABLE t (id ${key}, c INT, deleted_at INT, done INT, u INT, body TEXT)`,
  ...indexes,
  ...batches(n, (i) => `(${KEYS[key].id(i)}, ${i % 97}, ${i % 10 === 0 ? i : "NULL"}, ${i % 20 === 0 ? 0 : 1}, ${i + 10}, printf('%.60c', 'b'))`),
];
const SOFT_DELETE = "CREATE INDEX t_c ON t (c) WHERE deleted_at IS NULL";
const QUEUE = "CREATE INDEX t_run ON t (c) WHERE done = 0";

async function costs(key: Key, indexes: readonly string[], statement: (a: string, b: string) => string) {
  const out: { rows: number; trips: number; plan: string; sqlite: string }[] = [];
  for (const n of [600, 2_400]) {
    const bed = await CostBed.of(table(key, n, indexes), spansFromCuts([]));
    try {
      const sql = statement(KEYS[key].at(n / 2), KEYS[key].at(n / 2 + 20));
      const got = await bed.measure(sql, "auto");
      expect(text(got.outcome).sort(), sql).toEqual(text(bed.sqlite(sql, "auto")).sort());
      out.push({ rows: got.rows, trips: got.trips, plan: await bed.explain(sql), sqlite: bed.queryPlan(sql).join(" / ") });
    } finally {
      bed.close();
    }
  }
  if (process.env.STATS) console.log(key, statement("?", "?"), JSON.stringify(out.map((c) => [c.rows, c.trips])));
  return out;
}

describe("カーソルでのページ送り: 主キーの範囲で読み、読む行は表の大きさに依らない", () => {
  // [索引, 文, 読む行の上限 (INTEGER の主キー / 宣言した TEXT の主キー), 往復の上限]
  // 宣言した主キーは、鍵の項目とその行を読む (2 往復)。並びの文は、Region ごとの上位 n 件と slot の頭出しの分だけ余分に読む。
  const cases = [
    ["部分索引", [SOFT_DELETE], (a: string) => `SELECT id, body FROM t WHERE id > ${a} AND deleted_at IS NULL AND c > 5 ORDER BY id LIMIT 20`, 150, 400],
    ["部分索引", [SOFT_DELETE], (a: string, b: string) => `SELECT id, body FROM t WHERE id > ${a} AND id <= ${b} AND deleted_at IS NULL AND c > 5`, 20, 40],
    // 費用オラクルの seed 4037 の形: 範囲の両端が同じ値。
    ["降順の部分索引", ["CREATE INDEX t_cd ON t (c DESC) WHERE done IS NOT NULL"], (a: string) => `SELECT c FROM t WHERE id BETWEEN ${a} AND ${a} AND c > 1 AND done > 0 ORDER BY c`, 1, 2],
    // 索引だけで答えられる範囲 (一意索引は主キーの値も持つ) でも、同じ。
    ["索引だけで答えられる一意索引", ["CREATE UNIQUE INDEX t_u ON t (u)"], (a: string) => `SELECT id, u FROM t WHERE id > ${a} AND u > 5 ORDER BY id LIMIT 20`, 150, 400],
    ["索引だけで答えられる一意索引", ["CREATE UNIQUE INDEX t_u ON t (u)"], (a: string, b: string) => `SELECT id, u FROM t WHERE id > ${a} AND id <= ${b} AND u > 5`, 20, 40],
  ] as const;
  for (const key of Object.keys(KEYS) as Key[])
    for (const [name, indexes, statement, intRows, textRows] of cases)
      it(`${key}、${name}: ${statement("?", "?")}`, async () => {
        const [small, large] = await costs(key, indexes, statement);
        const rows = key === "INTEGER PRIMARY KEY" ? intRows : textRows;
        for (const c of [small!, large!]) {
          expect(c.rows, c.plan).toBeLessThanOrEqual(rows);
          expect(c.trips, c.plan).toBeLessThanOrEqual(key === "INTEGER PRIMARY KEY" ? 1 : 2);
          expect(c.plan).not.toMatch(/t_c\b|t_cd\b|t_u\b/);
          // SQLite も主キーで読む。
          expect(c.sqlite).toMatch(/PRIMARY KEY|sqlite_autoindex_t_1/);
        }
      }, 120_000);
});

describe("二次索引の範囲のままにする形 (どちらの範囲も片側だけで、並びが主キーの順でない)", () => {
  // 部分索引は、条件で行を絞ってある分だけ狭いと見なす。SQLite も部分索引を選ぶ。
  for (const [name, indexes, statement, index, rows] of [
    ["仕事の待ち行列", [QUEUE], () => "SELECT id, body FROM t WHERE done = 0 AND c <= 30", "t_run", 100],
    ["仕事の待ち行列を、並びの順に", [QUEUE], () => "SELECT id, body FROM t WHERE done = 0 AND c <= 30 ORDER BY c LIMIT 20", "t_run", 100],
    ["仕事の待ち行列と、片側だけの主キーの範囲", [QUEUE], (a: string) => `SELECT id, body FROM t WHERE id > ${a} AND done = 0 AND c <= 30`, "t_run", 100],
    ["並びが部分索引の列", [SOFT_DELETE], (a: string) => `SELECT id, body FROM t WHERE id > ${a} AND deleted_at IS NULL AND c > 90 ORDER BY c LIMIT 20`, "t_c", 250],
  ] as const)
    it(`${name}: ${statement("?")}`, async () => {
      for (const key of Object.keys(KEYS) as Key[]) {
        const [small, large] = await costs(key, indexes, statement);
        for (const c of [small!, large!]) {
          expect(c.plan).toContain(index);
          expect(c.sqlite).toContain(index);
          expect(c.rows).toBeLessThanOrEqual(rows);
        }
      }
    }, 120_000);

  it("主キーの範囲が片側だけで、並びが部分索引の列、索引の列に条件がない: 主キーの範囲を読んで上位を選ぶ", async () => {
    // SQLite は部分索引を並びの順に読み、行ごとに id > ? を確かめて、n 件で止まる。D∞ は、条件を残したまま索引を順に読む
    // 読み方を持たない (当たる行が稀だと、表を 1 度読むより往復が増える。docs/overview.md)。主キーの範囲は、カーソルより後ろの行を
    // 1 往復で読む。この文の読み方は、規則の前後で変わらない。
    const [small, large] = await costs("INTEGER PRIMARY KEY", [SOFT_DELETE], (a) => `SELECT id, body FROM t WHERE id > ${a} AND deleted_at IS NULL ORDER BY c LIMIT 20`);
    expect(small!.sqlite).toContain("t_c");
    for (const [c, n] of [[small!, 600], [large!, 2_400]] as const) {
      expect(c.plan).not.toContain("t_c");
      expect(c.rows).toBeLessThanOrEqual(n / 2);
      expect(c.trips).toBe(1);
    }
  }, 120_000);
});

describe("主キーの順を選んで、前より多く読む形", () => {
  it("当たる行の稀な部分索引と、主キーのカーソルと、主キーの順の LIMIT: カーソルより後ろの行を 1 往復で読む", async () => {
    // 部分索引の範囲なら、当たる項目 (done = 0 の行だけ) を読んで並べ替える: 2,400 行の表で 80 行、2 往復。主キーの順に読むと、
    // n 件当たるまで進むので、当たる行が稀ならカーソルより後ろを全部読む: 1,200 行、1 往復。どちらの条件が稀かは分からない。
    // 主キーの順の読取は、悪い場合でも表を 1 度読むまでで済み (部分索引の範囲は、項目と行で 2 倍、往復は項目の数に比例する)、
    // 論理削除の部分索引 (行のほとんどが入っている) では大きく得をするので、主キーを選ぶ。SQLite も主キーで読む。
    const [small, large] = await costs("INTEGER PRIMARY KEY", [QUEUE], (a) => `SELECT id, body FROM t WHERE id > ${a} AND done = 0 AND c <= 30 ORDER BY id LIMIT 20`);
    for (const [c, n] of [[small!, 600], [large!, 2_400]] as const) {
      expect(c.sqlite).toContain("PRIMARY KEY");
      expect(c.plan).not.toContain("t_run");
      expect(c.rows).toBeLessThanOrEqual(n / 2);
      expect(c.trips).toBe(1);
    }
  }, 120_000);
});
