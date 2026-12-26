// 束の先読み (src/exec/batch-prefetch.ts) の、答えの検査。
//
// 1 つの要求で届いた文の束は、最初から全部が Worker の手元にある。エンジンは、鍵が文と引数だけで決まる文 (鍵で読む・書き換える・
// 消す、INSERT … VALUES) の鍵を、束を流す前にまとめて読んで、取引に覚えさせる。文はその後で今までどおりに動き、覚えた値で答える。
// 先読みは往復を減らすだけのもので、どの文の答えも誤りも変えてはならない。危ないのは、同じ束の中で書いてから読む鍵である:
// 先に読んだ値 (書く前の値) が、取引の自分の書込より先に見えれば、書く前の値で答えてしまう。
//
// ここでは、同じ鍵を何度も触る束を乱数で作り、同じ束を流した SQLite と、文ごとの答え・誤りと、束の後の表の中身を比べる。
// - 表: `TEXT PRIMARY KEY` (主キーは索引にあり、行は rowid にある) + 一意索引、`INTEGER PRIMARY KEY` + 一意索引、複合の主キー
//   (rowid の表と WITHOUT ROWID)、TRIGGER のある表、採番する表、行の大きい表 (先読みの大きさの上限で、窓が途中で切れる)。
// - 文: 鍵と一意索引での SELECT / UPDATE / DELETE (主キーや一意の列を書き換えるものを含む)、INSERT … VALUES (ON CONFLICT、
//   OR REPLACE、OR IGNORE、複数行、RETURNING)、先読みしない形 (範囲、集約、INSERT … SELECT、changes()、SAVEPOINT、文面に 2 文)。
// - 実行されない文: 条件 (Hrana の batch の condition) で飛ばされる文と、前の文の誤りで届かない文。先読みは、実行されるか分からない文の
//   鍵も読む。その文が残してよいものは何も無い: 採番の位置を進めると、INT64_MAX に近い明示値を持つ文が、走らないまま以後の採番を
//   全部失敗させる。
// - 流し方: 誤りで止めて巻き戻す束 (D1 の batch)、誤りを受け取って続ける束 (Hrana の batch)、前の要求で開いた取引の中の束
//   (取引が既に書いている)、取引で包まない束 (文ごとに確定する。先読みしない)。
// - Region は 1 つと、表ごとに 2 つ + g/ + u/。
//
// 陰性対照: 取引のクライアントが、自分の書込より先に、覚えた値を見るスイッチ (cacheBeforeOwnWrites) で、この検査が落ちること。
// 先読みの RPC が失敗するスイッチ (batchPrefetchFails) では、答えも誤りも変わらないこと (先読みは捨てて、文は今までどおり読む)。
//
//   BATCH_SEEDS=7 npx vitest run test/batch-prefetch.test.ts
//   node scripts/sweep.mjs test/batch-prefetch.test.ts 1 200 --procs 2

import { describe, expect, it } from "vitest";
import { KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX } from "../src/codec/key";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine, type RequestStep, type SqlEngineOptions } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import { SqliteOracle } from "./oracle/sqlite-oracle";
import { spansFromCuts, tableSlotCuts } from "./sim/region-cuts";
import { SimCluster, type Faults } from "./sim/sim-cluster";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.BATCH_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4, 5, 6, 7, 8];
/** 1 つの種で流す束の数。 */
const BATCHES = 60;

const DDL = [
  "CREATE TABLE a (id TEXT PRIMARY KEY, tag TEXT UNIQUE, v INT NOT NULL)",
  "CREATE TABLE b (id INTEGER PRIMARY KEY, tag TEXT UNIQUE, v INT NOT NULL)",
  "CREATE TABLE c (k1 TEXT, k2 INT, v INT NOT NULL, PRIMARY KEY (k1, k2)) WITHOUT ROWID",
  "CREATE TABLE d (k1 TEXT, k2 INT, v INT, PRIMARY KEY (k1, k2))",
  // 採番する表。rowid は SQLite と同じ値になるとは限らないので、読むときは rowid を出さない。
  "CREATE TABLE log (n INTEGER PRIMARY KEY, who TEXT, v INT)",
  // 行の大きい表 (1 行 60 KiB)。9 行で、1 回の先読みの大きさの上限 (512 KiB) を超える: 窓が途中で切れ、続きは次の窓が読む。
  "CREATE TABLE big (id INTEGER PRIMARY KEY, v INT NOT NULL, pad TEXT)",
  // TRIGGER のある表は先読みしない。
  "CREATE TABLE t (id TEXT PRIMARY KEY, v INT NOT NULL)",
  "CREATE TRIGGER t_au AFTER UPDATE ON t BEGIN INSERT INTO log (who, v) VALUES ('t:' || new.id, new.v); END",
];
const A_IDS = Array.from({ length: 12 }, (_, i) => `k${i}`);
const B_IDS = Array.from({ length: 12 }, (_, i) => i + 1);
const TAGS = Array.from({ length: 8 }, (_, i) => `t${i}`);
const K1 = ["p0", "p1", "p2", "p3"];
/** 60,000 文字の値。 */
const PAD = "replace(hex(zeroblob(30000)), '00', 'ab')";
const LOAD = [
  `INSERT INTO a VALUES ${A_IDS.filter((_, i) => i % 2 === 0).map((id, i) => `('${id}', ${i % 3 === 2 ? "NULL" : `'t${i}'`}, ${i * 10})`).join(", ")}`,
  `INSERT INTO b VALUES ${B_IDS.filter((_, i) => i % 2 === 1).map((id, i) => `(${id}, 't${i + 3}', ${i})`).join(", ")}`,
  `INSERT INTO c VALUES ${K1.slice(0, 2).flatMap((k) => [0, 1].map((n) => `('${k}', ${n}, 1)`)).join(", ")}`,
  `INSERT INTO d VALUES ${K1.slice(1, 3).flatMap((k) => [0, 2].map((n) => `('${k}', ${n}, 5)`)).join(", ")}`,
  `INSERT INTO t VALUES ${A_IDS.slice(0, 4).map((id) => `('${id}', 0)`).join(", ")}`,
  ...B_IDS.slice(0, 10).map((id) => `INSERT INTO big VALUES (${id}, 0, ${PAD})`),
];
const FINAL = [
  "SELECT id, tag, v FROM a ORDER BY id",
  "SELECT id, tag, v FROM b ORDER BY id",
  "SELECT k1, k2, v FROM c ORDER BY k1, k2",
  "SELECT k1, k2, v FROM d ORDER BY k1, k2",
  "SELECT who, v, count(*) FROM log GROUP BY who, v ORDER BY who, v",
  "SELECT id, v FROM t ORDER BY id",
  "SELECT id, v, length(pad) FROM big ORDER BY id",
];

type Stmt = readonly [sql: string, params?: readonly (string | number | null)[]];
const value = (v: string | number | null): SqlValue => (v === null ? null : typeof v === "number" ? sqlInt(v) : sqlText(v));

/** 答えを文字にする。ORDER BY のない文は行の順が決まっていないので、並べ直す。 */
const text = (rows: readonly (readonly SqlValue[])[], sql: string) => {
  const lines = rows.map((r) => JSON.stringify(r.map((v) => (v === null ? null : String(v.value)))));
  return `[${(/ORDER BY/.test(sql) ? lines : lines.sort()).join(",")}]`;
};

/** 束の文を 1 つ作る。鍵の種類が少ないので、同じ束の中で同じ鍵に何度も当たる。 */
function statement(rng: SeededRng): Stmt {
  const a = () => rng.pick(A_IDS);
  const b = () => rng.pick(B_IDS);
  const tag = () => rng.pick(TAGS);
  const k = (): [string, number] => [rng.pick(K1), rng.int(0, 4)];
  const n = () => rng.int(1, 9);
  const ret = (cols: string) => (rng.bool(0.4) ? ` RETURNING ${cols}` : "");
  /** 同じ文を、引数で渡す形と、文面に書く形のどちらかにする。 */
  const either = (sql: string, params: readonly (string | number | null)[]): Stmt => {
    if (rng.bool(0.5)) return [sql, params];
    let i = 0;
    return [sql.replace(/\?/g, () => (typeof params[i] === "string" ? `'${params[i++]}'` : String(params[i++]).replace("null", "NULL")))];
  };
  const shapes: (() => Stmt)[] = [
    // 鍵で読む。
    () => either("SELECT id, tag, v FROM a WHERE id = ?", [a()]),
    () => either("SELECT id, tag, v FROM a WHERE id = ?", [a()]),
    () => either("SELECT id, v FROM a WHERE tag = ?", [tag()]),
    () => either("SELECT id, tag, v FROM b WHERE id = ?", [b()]),
    () => either("SELECT id, v FROM b WHERE tag = ?", [tag()]),
    () => either("SELECT v FROM c WHERE k1 = ? AND k2 = ?", k()),
    () => either("SELECT v FROM d WHERE k1 = ? AND k2 = ?", k()),
    () => either("SELECT id, v FROM a WHERE id IN (?, ?, ?)", [a(), a(), a()]),
    () => either("SELECT id, v FROM t WHERE id = ?", [rng.pick(A_IDS.slice(0, 5))]),
    // 鍵で書き換える。主キーや一意の列を書き換えると、一意制約の誤りになることがある。
    () => either(`UPDATE a SET v = v + ? WHERE id = ?${ret("id, v")}`, [n(), a()]),
    () => either(`UPDATE a SET v = v + ? WHERE id = ?${ret("id, v")}`, [n(), a()]),
    () => either(`UPDATE a SET tag = ? WHERE id = ?${ret("id, tag")}`, [rng.bool(0.2) ? null : tag(), a()]),
    () => either("UPDATE a SET id = ? WHERE id = ?", [a(), a()]),
    () => either(`UPDATE a SET v = v * 2 WHERE tag = ?${ret("id, v")}`, [tag()]),
    () => either(`UPDATE b SET v = v + ? WHERE id = ?${ret("v")}`, [n(), b()]),
    () => either("UPDATE b SET tag = ? WHERE id = ?", [tag(), b()]),
    () => either("UPDATE b SET id = ? WHERE tag = ?", [b(), tag()]),
    () => either(`UPDATE c SET v = v + 1 WHERE k1 = ? AND k2 = ?${ret("v")}`, k()),
    () => either("UPDATE d SET v = ? WHERE k1 = ? AND k2 = ?", [rng.bool(0.2) ? null : n(), ...k()]),
    () => either("UPDATE t SET v = v + 1 WHERE id = ?", [rng.pick(A_IDS.slice(0, 5))]),
    // 鍵で消す。
    () => either(`DELETE FROM a WHERE id = ?${ret("id, tag, v")}`, [a()]),
    () => either("DELETE FROM a WHERE tag = ?", [tag()]),
    () => either(`DELETE FROM b WHERE id = ?${ret("tag")}`, [b()]),
    () => either("DELETE FROM c WHERE k1 = ? AND k2 = ?", k()),
    () => either("DELETE FROM d WHERE k1 = ? AND k2 = ?", k()),
    // 入れる。既にある鍵や一意の値に当たれば誤りになる。
    () => either(`INSERT INTO a VALUES (?, ?, ?)${ret("id")}`, [a(), rng.bool(0.3) ? null : tag(), n()]),
    () => either("INSERT INTO a VALUES (?, ?, ?)", [a(), null, n()]),
    () => either(`INSERT INTO a VALUES (?, ?, ?) ON CONFLICT (id) DO UPDATE SET v = v + excluded.v${ret("id, v")}`, [a(), null, n()]),
    () => either("INSERT INTO a VALUES (?, ?, ?) ON CONFLICT (tag) DO UPDATE SET v = excluded.v", [a(), tag(), n()]),
    () => either("INSERT INTO a VALUES (?, ?, ?) ON CONFLICT DO NOTHING", [a(), tag(), n()]),
    () => either("INSERT OR REPLACE INTO a VALUES (?, ?, ?)", [a(), rng.bool(0.5) ? null : tag(), n()]),
    () => either("INSERT OR IGNORE INTO b VALUES (?, ?, ?)", [b(), tag(), n()]),
    () => either(`INSERT INTO b VALUES (?, ?, ?) ON CONFLICT (id) DO UPDATE SET v = v + 1${ret("v")}`, [b(), null, n()]),
    () => either("INSERT INTO b VALUES (?, ?, ?)", [b(), null, n()]),
    () => either("INSERT INTO c VALUES (?, ?, ?) ON CONFLICT (k1, k2) DO UPDATE SET v = v + excluded.v", [...k(), n()]),
    () => either("INSERT INTO c VALUES (?, ?, ?)", [...k(), n()]),
    () => either("INSERT INTO d VALUES (?, ?, ?), (?, ?, ?)", [...k(), n(), ...k(), n()]),
    () => either("INSERT OR REPLACE INTO d VALUES (?, ?, ?)", [...k(), n()]),
    () => either("INSERT INTO log (who, v) VALUES (?, ?)", [`w${rng.int(0, 3)}`, n()]),
    () => either("INSERT INTO t VALUES (?, 0) ON CONFLICT (id) DO UPDATE SET v = v + 10", [rng.pick(A_IDS.slice(0, 6))]),
    // 行の大きい表。束の中に 9 行より多く出ると、先読みの窓が切れる。
    () => either("SELECT v, length(pad) FROM big WHERE id = ?", [b()]),
    () => either("SELECT v, length(pad) FROM big WHERE id = ?", [b()]),
    () => either(`UPDATE big SET v = v + ? WHERE id = ?${ret("v")}`, [n(), b()]),
    () => either(`UPDATE big SET v = v + ? WHERE id = ?${ret("v")}`, [n(), b()]),
    () => either(`INSERT INTO big VALUES (?, ?, ${PAD}) ON CONFLICT (id) DO UPDATE SET v = v + excluded.v`, [b(), n()]),
    () => either("DELETE FROM big WHERE id = ?", [b()]),
    // 先読みしない形。
    () => ["SELECT count(*), sum(v) FROM a"],
    () => either("SELECT id FROM a WHERE v > ? ORDER BY id", [n() * 5]),
    () => either("UPDATE b SET v = v + 1 WHERE v < ?", [n()]),
    () => either("SELECT k2, v FROM d WHERE k1 = ? ORDER BY k2", [rng.pick(K1)]),
    () => either("DELETE FROM c WHERE k1 = ?", [rng.pick(K1)]),
    () => either("INSERT OR IGNORE INTO a SELECT 'z' || id, NULL, v FROM a WHERE id = ?", [a()]),
    () => ["SELECT changes()"],
    () => ["SELECT last_insert_rowid() >= 0"],
    () => either("SELECT who, count(*) FROM log WHERE v = ? GROUP BY who ORDER BY who", [n()]),
    // 1 つの文面に 2 文 (答えは後ろの文のもの)。
    () => [`UPDATE a SET v = v + 1 WHERE id = '${a()}'; SELECT id, v FROM a WHERE id = '${a()}'`],
    () => [`INSERT INTO c VALUES ('${rng.pick(K1)}', ${rng.int(0, 4)}, 1) ON CONFLICT DO NOTHING; SELECT count(*) FROM c`],
  ];
  return rng.pick(shapes)();
}

/** 実行されない所にだけ置く文。走れば、以後の自動採番は残りの数個で尽きる。 */
const NEVER: Stmt = ["INSERT INTO log (n, who, v) VALUES (9223372036854775805, 'never', 1), (NULL, 'never', 2)"];
/** 束の文と、条件で飛ばすか。 */
interface Placed {
  readonly stmt: Stmt;
  readonly skip: boolean;
}
/** 実行されない文を混ぜる。 */
function withUnreached(rng: SeededRng, mode: Mode, stmts: readonly Stmt[]): Placed[] {
  const placed = stmts.map((stmt) => ({ stmt, skip: false }));
  if (rng.bool(0.4)) for (let n = rng.int(1, 4); n > 0; n--) placed.splice(rng.int(0, placed.length + 1), 0, { stmt: rng.bool(0.5) ? NEVER : statement(rng), skip: true });
  // 誤りで止まる束の、止まった後の文。
  if (mode === "stop" && rng.bool(0.3)) placed.push({ stmt: ["INSERT INTO a VALUES ('stop', NULL, NULL)"], skip: false }, { stmt: NEVER, skip: false });
  return placed;
}

/** 束の流し方。 */
type Mode = "stop" | "continue" | "open" | "auto";

/** SAVEPOINT の中に入れて、巻き戻すか閉じる。取引の中だけ。 */
function withSavepoint(rng: SeededRng, stmts: Stmt[]): Stmt[] {
  if (stmts.length < 3 || !rng.bool(0.25)) return stmts;
  const from = rng.int(0, stmts.length - 1);
  const to = rng.int(from + 1, stmts.length + 1);
  return [...stmts.slice(0, from), ["SAVEPOINT s"], ...stmts.slice(from, to), [rng.bool(0.5) ? "ROLLBACK TO s" : "RELEASE s"], ...stmts.slice(to)];
}

interface Result {
  readonly answers: string[];
}

/** SQLite に束を流す。文ごとの答えか誤り。stop は最初の誤りで巻き戻して終わる。 */
function runSqlite(oracle: SqliteOracle, mode: Mode, stmts: readonly Stmt[]): Result {
  const answers: string[] = [];
  const one = ([sql, params = []]: Stmt) => {
    // 文面に 2 文あるときは、前の文を流してから、最後の文の答えを取る。
    const parts = sql.split("; ");
    for (const part of parts.slice(0, -1)) oracle.db.exec(part);
    return text(oracle.run(parts[parts.length - 1]!, params.map(value)).rows, sql);
  };
  if (mode !== "auto") oracle.db.exec("BEGIN");
  for (const stmt of stmts) {
    try {
      answers.push(one(stmt));
    } catch (e) {
      answers.push(`error: ${(e as Error).message}`);
      if (mode === "stop") {
        oracle.db.exec("ROLLBACK");
        return { answers };
      }
    }
  }
  if (mode !== "auto") oracle.db.exec("COMMIT");
  return { answers };
}

/** D∞ に束を流す。 */
async function runDinf(engine: SqlEngine, mode: Mode, stmts: readonly Placed[], rng: SeededRng): Promise<Result> {
  const answers: string[] = [];
  const step = ({ stmt: [sql, params = []], skip }: Placed): RequestStep => ({
    ...(skip ? { when: () => false } : {}),
    statement: () => ({ sql, params: params.map(value) }),
    succeeded: (r) => answers.push(text(r.rows, sql)),
    ...(mode === "stop" ? {} : { failed: (e: unknown) => void answers.push(`error: ${(e as Error).message}`) }),
  });
  const control = (sql: string): RequestStep => ({ statement: () => ({ sql }) });
  if (mode === "auto") {
    await engine.runSteps(stmts.map(step));
  } else if (mode === "open") {
    // 取引を前の要求で開き、文を 2 つの要求に分けて送る。2 つ目の要求の束は、取引が既に書いた後に流れる。
    await engine.runSteps([control("BEGIN")]);
    const cut = rng.int(0, stmts.length + 1);
    await engine.runSteps(stmts.slice(0, cut).map(step));
    await engine.runSteps(stmts.slice(cut).map(step));
    await engine.runSteps([control("COMMIT")]);
  } else {
    try {
      await engine.runSteps([control("BEGIN"), ...stmts.map(step), control("COMMIT")]);
    } catch (e) {
      answers.push(`error: ${(e as Error).message}`);
      if (engine.inTransaction()) await engine.rollback();
    }
  }
  return { answers };
}

async function run(seed: number, opts: { faults?: Faults; engine?: SqlEngineOptions } = {}) {
  const spans = seed % 2 ? spansFromCuts([]) : spansFromCuts([...tableSlotCuts([1, 2, 3, 4, 5, 6], 2), Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX), Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX)]);
  const c = new SimCluster<V2CoprocessorPlan>({ seed, regionSpans: spans, coprocessorRunner: runV2Coprocessor, ...(opts.faults ? { faults: opts.faults } : {}) });
  const oracle = new SqliteOracle();
  const rng = new SeededRng(seed * 104_729 + 7);
  const violations: string[] = [];
  const stats = { batches: 0, statements: 0, errors: 0, rpcs: 0, unreached: 0 };
  try {
    const engine = new SqlEngine(c.client, opts.engine);
    for (const sql of [...DDL, ...LOAD]) {
      oracle.db.exec(sql);
      await c.run(engine.run(sql));
    }
    for (let i = 0; i < BATCHES && violations.length === 0; i++) {
      const mode = rng.pick<Mode>(["stop", "stop", "continue", "continue", "open", "auto"]);
      let stmts = Array.from({ length: rng.int(2, rng.bool(0.2) ? 40 : 14) }, () => statement(rng));
      if (mode !== "auto") stmts = withSavepoint(rng, stmts);
      const placed = withUnreached(rng, mode, stmts);
      stmts = placed.flatMap((p) => (p.skip ? [] : [p.stmt]));
      stats.unreached += placed.length - stmts.length;
      const want = runSqlite(oracle, mode, stmts);
      // 束を流す間の、Region への RPC の数 (束の後で表を読む分は数えない)。
      c.resetRpcStats();
      const got = await c.run(runDinf(engine, mode, placed, new SeededRng(seed * 31 + i)));
      for (const n of c.regionRpcCounts.values()) stats.rpcs += n;
      stats.batches++;
      stats.statements += stmts.length;
      stats.errors += want.answers.filter((a) => a.startsWith("error")).length;
      const at = want.answers.findIndex((a, j) => a !== got.answers[j]);
      if (at >= 0 || want.answers.length !== got.answers.length) {
        const j = at >= 0 ? at : Math.min(want.answers.length, got.answers.length);
        violations.push(
          `束 ${i} (${mode}) の ${j} 番目の答えが違う: ${JSON.stringify(stmts[j])}\n  SQLite: ${want.answers[j]}\n  D∞:     ${got.answers[j]}\n` +
            stmts.slice(0, j + 1).map((s, n) => `  ${n}: ${JSON.stringify(s)}`).join("\n"),
        );
        break;
      }
      for (const sql of FINAL) {
        const mine = text((await c.run(engine.run(sql))).rows, sql);
        if (mine !== text(oracle.run(sql).rows, sql)) violations.push(`束 ${i} (${mode}) の後の中身が違う: ${sql}\n` + stmts.map((s, n) => `  ${n}: ${JSON.stringify(s)}`).join("\n"));
      }
    }
  } finally {
    oracle.close();
    c.close();
  }
  return { violations, stats, regions: spans.length };
}

describe("束の先読みと、同じ束の中で書いてから読む文", () => {
  for (const seed of SEEDS)
    it(`seed ${seed}: 文ごとの答えと誤り、束の後の表が、SQLite と同じ`, async () => {
      const r = await run(seed);
      if (process.env.STATS) console.log(`seed ${seed}:`, r.stats, `${r.regions} Region`);
      expect(r.violations).toEqual([]);
      expect(r.stats.statements).toBeGreaterThan(BATCHES * 4);
      // 誤りで止まる束も、誤りを越えて続く束も流れている。
      expect(r.stats.errors).toBeGreaterThan(5);
      expect(r.stats.unreached).toBeGreaterThan(10);
    }, 120_000);

  it("先読みの RPC が失敗しても、答えも誤りも変わらない (先読みは捨てて、文は今までどおり読む)", async () => {
    for (const seed of SEEDS.slice(0, 4)) expect((await run(seed, { engine: { faults: { batchPrefetchFails: true } } })).violations, `seed ${seed}`).toEqual([]);
  }, 240_000);

  it("先読みを切っても、答えも誤りも変わらない。Region への RPC は、先読みをしたほうが少ない", async () => {
    for (const seed of SEEDS.slice(0, 4)) {
      const [on, off] = [await run(seed), await run(seed, { engine: { batchPrefetch: false } })];
      expect(off.violations, `seed ${seed}`).toEqual([]);
      if (process.env.STATS) console.log(`seed ${seed}: RPC ${on.stats.rpcs} (先読みあり) / ${off.stats.rpcs} (なし)`);
      // 先読みが働いていなければ、ここまでの検査は何も確かめていない。
      expect(on.stats.rpcs).toBeLessThan(off.stats.rpcs);
    }
  }, 240_000);

  // 陰性対照: 自分の書込より先に、覚えた値を見る。書く前の値で答える文が出る。
  it("採番の予約の境 (1,024) をまたぐ束でも、番号は飛ばない (先読みの見積りは、新しい範囲を予約しない)", async () => {
    const c = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions: 1, coprocessorRunner: runV2Coprocessor });
    try {
      const e = new SqlEngine(c.client);
      await e.run("CREATE TABLE log (n INTEGER PRIMARY KEY, v INT)");
      for (let i = 0; i < 10; i++) await e.run(`INSERT INTO log (v) VALUES ${Array.from({ length: 101 }, () => "(0)").join(", ")}`);
      const steps = ["BEGIN", ...Array.from({ length: 40 }, (_, i) => `INSERT INTO log (v) VALUES (${i + 1})`), "COMMIT"];
      await e.runSteps(steps.map((sql) => ({ statement: () => ({ sql, params: [] }), succeeded: () => {} })));
      const got = await e.run("SELECT min(n), max(n), count(*) FROM log WHERE v > 0");
      expect(got.rows).toEqual([[sqlInt(1_011), sqlInt(1_050), sqlInt(40)]]);
    } finally {
      c.close();
    }
  });

  it("陰性対照: 取引が自分の書込より先に、覚えた値を見ると、この検査が落ちる", async () => {
    let found: number | undefined;
    for (let seed = 1; seed <= 20 && found === undefined; seed++) if ((await run(seed, { faults: { cacheBeforeOwnWrites: true } })).violations.length > 0) found = seed;
    if (process.env.STATS) console.log("cacheBeforeOwnWrites: seed", found);
    expect(found).toBeDefined();
  }, 600_000);
});
