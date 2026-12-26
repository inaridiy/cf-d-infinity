// 上位 n 件の下の走査が、上位 n 件に残らない行を落とすことの、答えの検査 (src/exec/operators.ts の topNBelow と LateTopN)。
//
// `ORDER BY 小さい列 LIMIT n` で大きい値を読む文は、候補の全部の行の大きい値 (行の外に置いたチャンク) を読んでから上位 n 件を
// 選んでいた。行を鍵で引く走査は、上の上位 n 件の並びと n を受け取り、走査を通して上位 n 件の鍵を持って、そこに残らない行は、
// 大きい値を読まずに落とす。比べ方と同じ順位の扱いは、上位 n 件と同じもの (SyncTopNState) を使う。
//
// 落としてよいのは、落とした行が上位 n 件に入らないと言えるときだけ: 上位 n 件から射影だけを通って走査に着くとき。間に条件・結合・
// 集約・DISTINCT があれば渡さない。並びや射影の式が、副問い合わせ・乱数・行の値で誤りになる式を含むときも渡さない。
//
// ここでは、同じ順位の行の多い表に大きい値を混ぜ、並び・条件・LIMIT・OFFSET を乱数で組んだ文の、答えの行と並びを比べる:
// - 相手は、主キーまで書いた並びを渡した SQLite (D∞ の ORDER BY は、最後に主キーを暗黙の項として持つ。test/tie-order.test.ts)。
// - 読み方は、Tier 1 (索引引き、鍵の一覧、表の走査)、最適化を止めた計画、取引の中で確定していない書込をした後。Region は 1 と 4。
// - 行の値で誤りになる式を持つ文は、SQLite と誤りの出方が違う (SQLite は、上位に入りえない行の式を評価しない) ので、最適化を
//   止めた計画と比べる。
// 陰性対照: 渡してはいけない場所に渡す変異 (間に条件の節がある走査に渡す) と、n に OFFSET を足さない変異で、この検査が落ちること。
//
//   TOPN_SEEDS=7 npx vitest run test/top-n-late-values.test.ts
//   node scripts/sweep.mjs test/top-n-late-values.test.ts 1 100 --procs 2

import { describe, expect, it } from "vitest";
import { KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX } from "../src/codec/key";
import { runV2Coprocessor, v2CoprocessorWithFaults, type CoprocessorFaults } from "../src/exec/coprocessor";
import { SqlEngine, type SqlEngineOptions } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import type { SqlValue } from "../src/value";
import { SqliteOracle } from "./oracle/sqlite-oracle";
import { spansFromCuts, tableSlotCuts } from "./sim/region-cuts";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.TOPN_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4, 5, 6];
const ROWS = 60;
const STATEMENTS = 70;

interface Table {
  readonly name: string;
  readonly ddl: string;
  /** 主キーの列 (並びの最後に足される)。 */
  readonly key: string;
  /** i 番目の行の鍵の値。 */
  readonly id: (i: number) => string;
}
// a・b・t は同じ値の行が多い。big と blob は、一部の行で行の外に出る (64 KiB 超)。v は、abs() が誤りになる値を持つ。
const COLS = "g INT, a INT, b INT, t TEXT COLLATE NOCASE, v INT, big TEXT, blob BLOB, note TEXT";
const TABLES: readonly Table[] = [
  { name: "r", ddl: `CREATE TABLE r (id INTEGER PRIMARY KEY, ${COLS})`, key: "id", id: (i) => String(i * 3 + 1) },
  { name: "h", ddl: `CREATE TABLE h (id TEXT PRIMARY KEY, ${COLS})`, key: "rowid", id: (i) => `'k${String((i * 37) % 101).padStart(3, "0")}'` },
  { name: "w", ddl: `CREATE TABLE w (id INT, ${COLS}, PRIMARY KEY (id)) WITHOUT ROWID`, key: "id", id: (i) => String((i * 37) % 101) },
];
const large = (mark: string, bytes: number) => `'${mark}:' || substr(replace(hex(zeroblob(${bytes / 2})), '00', 'ab'), 1, ${bytes})`;
function cells(rng: SeededRng, mark: string): string {
  const t = rng.pick(["'x'", "'X'", "'y'", "'Y '", "NULL"]);
  const big = rng.bool(0.4) ? large(mark, rng.int(66, 80) * 1024) : rng.bool(0.2) ? "NULL" : `'small ${mark}'`;
  const blob = rng.bool(0.2) ? `CAST(${large(mark, 70 * 1024)} AS BLOB)` : "NULL";
  const v = rng.bool(0.1) ? "-9223372036854775808" : String(rng.int(-5, 6));
  return `${rng.int(0, 3)}, ${rng.int(0, 4)}, ${rng.int(0, 3)}, ${t}, ${v}, ${big}, ${blob}, 'n${rng.int(0, 10)}'`;
}

interface Query {
  /** D∞ に渡す文。 */
  readonly sql: string;
  /** SQLite に渡す文 (並びに主キーまで書く)。 */
  readonly total: string;
  /** 行の値で誤りになりうる式を持つ。SQLite ではなく、最適化を止めた計画と比べる。 */
  readonly fallible: boolean;
}
const TERMS = ["a", "b", "t", "a + b", "-a", "note", "t COLLATE BINARY", "big IS NULL", "length(big)", "g", "big", "id", "substr(big, 1, 9)"];
const LISTS = ["id, big", "big, a", "*", "id, length(big), b", "id, big IS NULL", "id, blob, big", "id, a", "id, substr(big, 1, 12)", "a, b, t", "id, big, t, note"];
const FALLIBLE_LISTS = ["id, abs(v)", "id, abs(v), big"];
const FALLIBLE_TERMS = ["abs(v)"];

function randomQuery(rng: SeededRng, table: Table): Query {
  const ids = () => Array.from({ length: rng.int(2, 9) }, () => table.id(rng.int(0, ROWS))).join(", ");
  const where = rng.pick([
    `WHERE g = ${rng.int(0, 3)}`,
    `WHERE g = ${rng.int(0, 3)}`,
    `WHERE g IN (0, 2)`,
    `WHERE id IN (${ids()})`,
    "",
    `WHERE a = ${rng.int(0, 4)}`,
    `WHERE g = ${rng.int(0, 3)} AND b > 0`,
    `WHERE g = ${rng.int(0, 3)} AND note <> 'n${rng.int(0, 10)}'`,
    `WHERE g = ${rng.int(0, 3)} AND length(big) > 1000`,
    // 条件が副問い合わせを持つと、走査の外の条件の節になる (上位 n 件と走査の間に入る)。
    `WHERE g = ${rng.int(0, 3)} AND b + (SELECT 0) > ${rng.int(0, 3)}`,
    `WHERE g = ${rng.int(0, 3)} AND b + (SELECT 0) > ${rng.int(0, 3)}`,
    `WHERE a + (SELECT 0) <> ${rng.int(0, 4)}`,
  ]);
  // 上位 n 件と走査の間に、DISTINCT・集約・結合が入る形。並びは、選んだ列だけで 1 つに決まるように書く。
  const other = rng.int(0, 12);
  if (other < 3) {
    const g = rng.int(0, 3);
    const sql = [
      `SELECT DISTINCT a, b, big IS NULL FROM ${table.name} WHERE g = ${g} ORDER BY a DESC, b, big IS NULL LIMIT ${rng.int(1, 6)}`,
      `SELECT a, count(*), max(length(big)) FROM ${table.name} WHERE g = ${g} GROUP BY a ORDER BY a DESC LIMIT 2 OFFSET 1`,
      `SELECT x.id, x.big, y.b FROM ${table.name} x JOIN ${table.name} y ON y.id = x.id WHERE x.g = ${g} ORDER BY x.a DESC, x.id LIMIT ${rng.int(1, 6)}`,
    ][other]!;
    return { sql, total: sql, fallible: false };
  }
  // 誤りになりうる式の文は、索引の順に読んで途中で止まる計画にならない形だけにする (先頭の項が索引の列でない)。途中で止まる
  // 上位 n 件は、後ろの行の式を評価しないので、最適化を止めた計画と誤りの出方が違う (この変更の前から)。
  const fallible = rng.bool(0.12) && !/^WHERE a = /.test(where);
  const terms: string[] = [];
  for (let i = rng.pick([1, 1, 2, 2, 3]); i > 0; i--) {
    const term = fallible && i === 1 && rng.bool(0.5) ? rng.pick(FALLIBLE_TERMS) : rng.pick(fallible ? TERMS.filter((t) => !["g", "a", "b", "id"].includes(t)) : TERMS);
    terms.push(`${term}${rng.pick(["", "", " ASC", " DESC", " DESC"])}`);
  }
  const list = fallible ? rng.pick(FALLIBLE_LISTS) : rng.pick(LISTS);
  const limit = rng.pick(["LIMIT 1", "LIMIT 2", "LIMIT 5", "LIMIT 9", "LIMIT 5 OFFSET 3", "LIMIT 2 OFFSET 20", "LIMIT 3 OFFSET 1", "LIMIT 40"]);
  const reversed = / DESC$/.test(terms[terms.length - 1]!);
  const build = (order: string) => `SELECT ${list} FROM ${table.name} ${where} ORDER BY ${order} ${limit}`.replace(/\s+/g, " ").trim();
  return { sql: build(terms.join(", ")), total: build([...terms, `${table.key} ${reversed ? "DESC" : "ASC"}`].join(", ")), fallible };
}

const show = (rows: readonly (readonly SqlValue[])[]) =>
  rows.map((r) => r.map((v) => (v === null ? "NULL" : v.tag === "blob" ? `x${v.value.byteLength}` : v.tag === "text" && v.value.length > 40 ? `${v.value.slice(0, 12)}…${v.value.length}` : `${v.tag[0]}:${String(v.value)}`)).join("|")).join("\n");

async function run(seed: number, faults?: SqlEngineOptions["faults"], regionFaults?: CoprocessorFaults) {
  const rng = new SeededRng(seed * 9_973 + 1);
  const regions = seed % 2 ? spansFromCuts([]) : spansFromCuts([...tableSlotCuts([1, 2, 3], 2), Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX), Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX)]);
  const c = new SimCluster<V2CoprocessorPlan>({ seed, regionSpans: regions, coprocessorRunner: regionFaults ? v2CoprocessorWithFaults(regionFaults) : runV2Coprocessor });
  const oracle = new SqliteOracle();
  const violations: string[] = [];
  const stats = { statements: 0, errors: 0, afterWrites: 0 };
  try {
    const tier1 = new SqlEngine(c.client, faults ? { faults } : {});
    const plain = new SqlEngine(c.newClient(), { disableOptimizations: true });
    const both = async (sql: string) => {
      oracle.db.exec(sql);
      await c.run(tier1.run(sql));
    };
    for (const table of TABLES) {
      await both(table.ddl);
      await both(`CREATE INDEX ${table.name}_g ON ${table.name} (g)`);
      if (rng.bool(0.5)) await both(`CREATE INDEX ${table.name}_a ON ${table.name} (a, b)`);
      for (let i = 0; i < ROWS; i++) await both(`INSERT INTO ${table.name} VALUES (${table.id(i)}, ${cells(rng, `${table.name}${i}`)})`);
    }
    const outcome = async (engine: SqlEngine, sql: string) => {
      try {
        return show((await c.run(engine.run(sql))).rows);
      } catch (e) {
        return `error: ${(e as Error).message}`;
      }
    };
    const sqlite = (sql: string) => {
      try {
        return show(oracle.run(sql).rows);
      } catch (e) {
        return `error: ${(e as Error).message}`;
      }
    };
    const check = async (q: Query, how: string) => {
      stats.statements++;
      const got = await outcome(tier1, q.sql);
      // 誤りになりうる式の文は、最適化を止めた計画 (候補の全部の行で式を評価する) と同じ答えか誤りになる。
      const want = q.fallible ? await outcome(plain, q.sql) : sqlite(q.total);
      if (want.startsWith("error")) stats.errors++;
      if (got !== want) violations.push(`${how}: ${q.sql}\n  D∞:\n${got}\n  ${q.fallible ? "最適化を止めた計画" : "SQLite"}:\n${want}`);
    };
    for (let i = 0; i < STATEMENTS && violations.length === 0; i++) await check(randomQuery(rng, rng.pick(TABLES)), "単独");
    // 取引の中で、確定していない書込をした後。行を足し、大きい値を書き換え、行を消す。
    const table = rng.pick(TABLES);
    const writes = [
      `INSERT INTO ${table.name} VALUES (${table.name === "h" ? "'k200'" : "200"}, 1, 0, 0, 'x', 1, ${large("new", 70 * 1024)}, NULL, 'n1')`,
      `UPDATE ${table.name} SET a = 0, big = ${large("upd", 68 * 1024)} WHERE id = ${table.id(3)}`,
      `UPDATE ${table.name} SET b = b + 1 WHERE g = 1`,
      `DELETE FROM ${table.name} WHERE id = ${table.id(7)}`,
    ];
    oracle.db.exec("BEGIN");
    await c.run(tier1.run("BEGIN"));
    try {
      for (const sql of writes) await both(sql);
      for (let i = 0; i < 20 && violations.length === 0; i++) {
        const q = randomQuery(rng, table);
        // 最適化を止めた計画の接続は、この取引の書込を見ない。SQLite と比べられる文だけを流す。
        if (q.fallible) continue;
        stats.afterWrites++;
        await check(q, "取引の中で、書いた後");
      }
    } finally {
      oracle.db.exec("ROLLBACK");
      await c.run(tier1.run("ROLLBACK"));
    }
  } finally {
    oracle.close();
    c.close();
  }
  return { violations, stats };
}

describe("上位 n 件の下の走査が、上位 n 件に残らない行を落とす", () => {
  for (const seed of SEEDS)
    it(`seed ${seed}: 答えの行と並びが、主キーまで書いた SQLite の順と同じ`, async () => {
      const { violations, stats } = await run(seed);
      expect(violations, violations.slice(0, 2).join("\n\n")).toEqual([]);
      expect(stats.statements).toBeGreaterThan(STATEMENTS);
      expect(stats.afterWrites).toBeGreaterThan(5);
    }, 300_000);

  // 陰性対照: Region の上位 n 件の走査が、並びの読む列の大きい値も後に回す。並びが、値の代わりの仮の値を比べる。
  it("陰性対照 topNDefersOrderedValues (Region): この検査が落ちる", async () => {
    let found: number | undefined;
    for (let seed = 1; seed <= 12 && found === undefined; seed++) if ((await run(seed, undefined, { topNDefersOrderedValues: true })).violations.length > 0) found = seed;
    if (process.env.STATS) console.log("topNDefersOrderedValues seed", found);
    expect(found).toBeDefined();
  }, 900_000);

  // 陰性対照: 渡してはいけない場所に渡す。間の条件で落ちる行が、走査の上位 n 件の枠を取って、答えの行が足りなくなる。
  it.each(["lateTopNThroughFilter", "lateTopNIgnoresOffset"] as const)("陰性対照 %s: この検査が落ちる", async (fault) => {
    let found: number | undefined;
    for (let seed = 1; seed <= 12 && found === undefined; seed++) if ((await run(seed, { [fault]: true })).violations.length > 0) found = seed;
    if (process.env.STATS) console.log(fault, "seed", found);
    expect(found).toBeDefined();
  }, 900_000);
});

// 走査は、行を束 (索引引きなら 256 行) で受け取る。束の終わりに、走査を通した上位 n 件にまだ残っている行だけを水和するので、
// 束の中で押し出された行の値は読まない。後の束の行に押し出される行の値は、読んだ後で捨てることになる。
describe("候補が何束にも分かれる走査で、読む値の数", () => {
  const ROWS_3_BATCHES = 600;
  /** 行は主キーの順に届く。seq は届く順に増え、rev は届く順に減る。 */
  const setup = async () => {
    const probe = new StorageProbe();
    const c = new SimCluster<V2CoprocessorPlan>({ seed: 1, regionSpans: spansFromCuts([]), coprocessorRunner: runV2Coprocessor, storageProbe: probe });
    const engine = new SqlEngine(c.client);
    await c.run(engine.run("CREATE TABLE q (id INTEGER PRIMARY KEY, g INT, seq INT, rev INT, mix INT, big TEXT)"));
    await c.run(engine.run("CREATE INDEX q_g ON q (g)"));
    for (let at = 0; at < ROWS_3_BATCHES; at += 20)
      await c.run(
        engine.run(
          `INSERT INTO q VALUES ${Array.from({ length: 20 }, (_, k) => at + k).map((i) => `(${i + 1}, 1, ${i}, ${ROWS_3_BATCHES - i}, ${(i * 7919) % 601}, ${large(`q${i}`, 66 * 1024)})`).join(", ")}`,
        ),
      );
    const chunks = async (sql: string) => {
      probe.reset();
      const { rows } = await c.run(engine.run(sql));
      return { rows: rows.map((r) => Number(r[0]!.value)), chunks: probe.overflow.reduce((n, a) => n + a.rows.length, 0) };
    };
    return { c, chunks };
  };

  it("600 行から上位 3 件: 読む値は、束ごとに残った行の分まで (前は 600)", async () => {
    const { c, chunks } = await setup();
    try {
      // 最初の束に上位 3 件が全部ある: 3 つだけ読む。
      expect(await chunks("SELECT id, big FROM q WHERE g = 1 ORDER BY seq LIMIT 3")).toEqual({ rows: [1, 2, 3], chunks: 3 });
      // 後の束ほど上位に入る (いちばん悪い届き方): どの束でも 3 行が残り、前の束の 3 行は読んだ後で押し出される。3 束で 9。
      expect(await chunks("SELECT id, big FROM q WHERE g = 1 ORDER BY rev LIMIT 3")).toEqual({ rows: [600, 599, 598], chunks: 9 });
      // 届く順と関わりのない並び: 束の数 × n (9) を超えない。この並びでは 7。
      const mixed = await chunks("SELECT id, big FROM q WHERE g = 1 ORDER BY mix LIMIT 3");
      expect(mixed.rows.length).toBe(3);
      expect(mixed.chunks).toBe(7);
      // OFFSET の分も、上位に残る行に数える。
      expect((await chunks("SELECT id, big FROM q WHERE g = 1 ORDER BY seq LIMIT 3 OFFSET 4")).chunks).toBe(7);
    } finally {
      c.close();
    }
  }, 120_000);
});
