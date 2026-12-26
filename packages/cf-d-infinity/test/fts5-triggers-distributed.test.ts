// 外部コンテンツの FTS5 表を TRIGGER で保つ組を、並行する書き手・Region の分割・再起動・通信の障害の中で確かめる。
//
// 書き手は少ない文書を取り合い、読んだ値を書き戻す取引と、多くの行を書く文を混ぜる。その間に、元の表の行、索引の語、文書長、
// 統計の途中で Region を割る。どの時刻に読んでも、索引は元の表から作り直したものと同じでなければならない (`integrity-check` が
// 索引の全てのエントリと比べる)。検索の答えは LIKE とも比べ、最後の順位は SQLite が作った索引と比べる。
//
// 同じ検査を、元の表が主キーを宣言した rowid の表 (`k TEXT PRIMARY KEY`) である形でも流す。索引は隠し rowid につながる
// (content_rowid を省く)。その表では、主キーの項目が行と同じ slot に置かれ、自動の rowid は項目の slot を下位の桁に持つ
// (src/codec/key.ts の placesRowsByRowid)。rowid を明示した行と、主キーを書き換えた行は、項目と行が別の slot になる。
//
// seed は FTS_CHAOS_SEEDS=1,2,... で差し替えられる。`STATS=1` で計測値を表示する。

import { describe, expect, it } from "vitest";
import { FTS_SUBKIND_DOCLEN, FTS_SUBKIND_POSTING, encodeFtsStatsKey } from "../src/codec/fts";
import { compareBytes, concatBytes, encodeDataSlotPrefix, encodeFtsHeader, encodeFtsTermBytes } from "../src/codec/key";
import { ConstraintError } from "../src/errors";
import type { SqlEngine } from "../src/exec/engine";
import type { SplitServices } from "../src/split/split-coordinator";
import { sleep } from "../src/runtime";
import { SqliteOracle } from "./oracle/sqlite-oracle";
import { indexDiff, keyPlacement } from "./sim/ddl-oracles";
import { cluster, inTxn, int, json, retry, retryable, worker } from "./sim/ddl-workload";
import { Fts5Diff } from "./sim/fts5-diff";
import { expectRareScenes } from "./sim/rare-scenes";
import type { Faults } from "./sim/sim-cluster";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.FTS_CHAOS_SEEDS?.split(",").map(Number) ?? [1, 2, 3, 4];
const DELETE_OLD = "INSERT INTO f(f, rowid, a, b) VALUES ('delete', old.id, old.a, old.b);";
const INSERT_NEW = "INSERT INTO f(rowid, a, b) VALUES (new.id, new.a, new.b);";
const SCHEMA = [
  "CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT, b TEXT)",
  "CREATE VIRTUAL TABLE f USING fts5(a, b, content='t', content_rowid='id')",
  `CREATE TRIGGER t_ai AFTER INSERT ON t BEGIN ${INSERT_NEW} END`,
  `CREATE TRIGGER t_ad AFTER DELETE ON t BEGIN ${DELETE_OLD} END`,
  `CREATE TRIGGER t_au AFTER UPDATE ON t BEGIN ${DELETE_OLD} ${INSERT_NEW} END`,
];
/** 元の表の形。key は主キーの列、lit は n 番目の文書の主キーの値、row は索引がつながる列。 */
interface Shape {
  readonly schema: readonly string[];
  readonly key: string;
  readonly lit: (n: number) => string;
  readonly row: string;
}
const INTEGER_KEY: Shape = { schema: SCHEMA, key: "id", lit: String, row: "id" };
const DECLARED_KEY: Shape = {
  schema: [
    "CREATE TABLE t(k TEXT PRIMARY KEY, a TEXT, b TEXT)",
    "CREATE VIRTUAL TABLE f USING fts5(a, b, content='t')",
    ...["t_ai AFTER INSERT ON t BEGIN " + INSERT_NEW, "t_ad AFTER DELETE ON t BEGIN " + DELETE_OLD, `t_au AFTER UPDATE ON t BEGIN ${DELETE_OLD} ${INSERT_NEW}`].map(
      (body) => `CREATE TRIGGER ${body.replace(/\b(old|new)\.id\b/g, "$1.rowid")} END`,
    ),
  ],
  key: "k",
  lit: (n) => `'k${n}'`,
  row: "rowid",
};
const [T, F] = [1, 2];
const WORDS = ["w0", "w1", "w2", "w3", "w4", "w5"];
const DOCS = 10;
const utf8 = new TextEncoder();

async function chaos(seed: number, faults?: Faults, shape: Shape = INTEGER_KEY) {
  const { key: K, lit: L, row: R } = shape;
  const { c } = cluster({
    seed, regions: 1, skewMs: [0], childSkewMs: [60, -45, 110, 0], maxDelayMs: 3, duplicateRate: 0.05, dropRate: 0.05,
    restartRate: 0.003, metaRestartRate: 0.01, txRestartRate: 0.002, intentTtlMs: 400, genMaxBatches: 4,
    split: { catchUpLag: 2, drainGraceMs: 30 }, faults,
  });
  const rng = new SeededRng(seed * 977 + 11);
  const violations: string[] = [];
  const stats = { writes: 0, retries: 0, duplicates: 0, restarts: 0, checks: 0, splits: 0, aborted: 0, crashed: 0, regions: 1 };
  let stop = false;
  const guard = async (name: string, run: () => Promise<void>) => {
    try {
      await run();
    } catch (e) {
      violations.push(`${name}: ${(e as Error).name}: ${(e as Error).message}`);
    }
  };
  const again = <R>(run: () => Promise<R>) => retry(c, rng, run, () => stats.retries++);
  const text = () => Array.from({ length: rng.int(0, 4) }, () => rng.pick(WORDS)).join(" ");
  const id = () => rng.int(1, DOCS);
  let explicit = 0;

  /** 1 つの時刻で、索引を元の表と比べる。 */
  const check = (e: SqlEngine) =>
    again(() =>
      inTxn(e, async () => {
        const w = rng.pick(WORDS);
        const hits = json((await e.run(`SELECT rowid FROM f WHERE f MATCH '${w}' ORDER BY rowid`)).rows);
        const rows = json((await e.run(`SELECT ${R} FROM t WHERE ' ' || a || ' ' || b || ' ' LIKE '% ${w} %' ORDER BY ${R}`)).rows);
        if (hits !== rows) violations.push(`${w}: MATCH ${hits}, LIKE ${rows}`);
        await e.run("INSERT INTO f(f, rank) VALUES ('integrity-check', 1)");
      }),
    ).then(() => void stats.checks++);

  const writer = (n: number) => guard(`writer${n}`, async () => {
    const e = worker(c);
    while (!stop) {
      const [x, y, p, q] = [id(), id(), text(), text()];
      const work: () => Promise<unknown> = rng.pick([
        () => e.run(`INSERT INTO t VALUES (${L(x)}, '${p}', '${q}') ON CONFLICT(${K}) DO UPDATE SET a = excluded.a || ' ' || b, b = ''`),
        () => e.run(`INSERT OR IGNORE INTO t VALUES (${L(x)}, '${p}', '${q}'), (${L(y)}, '${q}', '${p}')`),
        () => e.run(`UPDATE t SET a = '${p}' WHERE ${K} IN (${L(x)}, ${L(y)})`),
        () => e.run(`UPDATE t SET b = '${p}' WHERE ${K} > ${L(x)}`),
        () => e.run(`UPDATE t SET ${K} = ${L(y)} WHERE ${K} = ${L(x)}`),
        () => e.run(`DELETE FROM t WHERE ${K} = ${L(x)}`),
        () => e.run(`DELETE FROM t WHERE ${R} IN (SELECT rowid FROM f WHERE f MATCH 'w0 w1')`),
        // 2 つの文書の中身を入れ替える。読んだ値が古ければ、'delete' に渡る値とも食い違う。
        () => inTxn(e, async () => {
          const rows = (await e.run(`SELECT ${K}, a FROM t WHERE ${K} IN (${L(x)}, ${L(y)}) ORDER BY ${K}`)).rows;
          await sleep(c.rt, rng.int(0, 10));
          for (const [i, r] of rows.entries()) await e.run(`UPDATE t SET a = ? WHERE ${K} = ?`, [rows[rows.length - 1 - i]![1]!, r[0]!]);
          if (rng.bool(0.3)) await e.run(`DELETE FROM t WHERE ${K} = ${L(x)}`);
        }),
        // rowid を書き換える (主キーを宣言した表だけ)。行は、主キーの項目とは別の slot へ移り、索引は新しい rowid につなぎ直される。
        // 値は大きい方から下げていく: 自動採番は、明示した最大の値の次から続く。
        ...(shape === DECLARED_KEY ? [() => e.run(`UPDATE t SET rowid = ${9_000_000_000_000_000 - ++explicit * 1_000} WHERE k = ${L(x)}`)] : []),
      ]);
      await again(work).catch((err: unknown) => {
        // 使われている番号への移動は、正しい失敗。TRIGGER の書いたものも残らない。
        if (!(err instanceof ConstraintError)) throw err;
        stats.duplicates++;
      });
      stats.writes++;
      await sleep(c.rt, rng.int(0, 12));
    }
  });
  const reader = () => guard("reader", async () => {
    const e = worker(c);
    while (!stop) {
      await check(e);
      await sleep(c.rt, rng.int(5, 30));
    }
  });

  // 元の表、語の途中、文書長、統計の途中を順に割り、その後は最も行の多い Region を中央で割る。
  const forced = [
    encodeFtsStatsKey(F, 7),
    concatBytes([encodeFtsHeader(F, FTS_SUBKIND_POSTING), encodeFtsTermBytes(utf8.encode("w2"), false)]),
    encodeDataSlotPrefix(T, 32),
    encodeFtsHeader(F, FTS_SUBKIND_DOCLEN),
  ];
  const nextCut = () => {
    for (; forced.length; forced.shift()) {
      const key = forced[0]!;
      const r = c.meta.routes().find((r) => compareBytes(r.span.startKey, key) < 0 && compareBytes(key, r.span.endKey) < 0);
      if (r) return { parent: r.regionId, key };
    }
    const sized = c.meta.routes().map(({ regionId }) => ({ regionId, rows: c.region(regionId).store.exportPage(null, Infinity).latest }));
    const { regionId, rows } = sized.sort((a, b) => b.rows.length - a.rows.length)[0]!;
    return rows.length < 4 ? undefined : { parent: regionId, key: rows[rows.length >> 1]!.key };
  };
  /** 途中の要求で消える、分割の協調側。 */
  const vanishing = (): SplitServices => {
    const services = c.splitServices();
    let left = rng.int(1, 40);
    const rpc = services.rpc as unknown as (...args: unknown[]) => Promise<unknown>;
    return { ...services, rpc: ((...args: unknown[]) => (--left > 0 ? rpc(...args) : new Promise(() => {}))) as unknown as SplitServices["rpc"] };
  };
  const splitter = () => guard("splitter", async () => {
    for (let attempt = 0; attempt < 60 && c.meta.routes().length < 7; attempt++) {
      await sleep(c.rt, rng.int(20, 80));
      const cut = nextCut();
      if (!cut) continue;
      const crash = rng.bool(0.25);
      const run = c.splitter(crash ? vanishing() : undefined).splitRegion(cut.parent, cut.key).then(
        () => "splits" as const,
        (e: unknown) => {
          if (retryable(e)) return "aborted" as const;
          throw e;
        },
      );
      const result = await Promise.race([run, ...(crash ? [sleep(c.rt, 1_500).then(() => "crashed" as const)] : [])]);
      stats[result]++;
      if (result !== "splits") await c.splitter().recover();
    }
    await sleep(c.rt, 200);
  }).finally(() => (stop = true));
  const restarter = () => guard("restarter", async () => {
    while (!stop) {
      await sleep(c.rt, rng.int(60, 200));
      c.restartRegion(rng.pick(c.meta.routes()).regionId);
      stats.restarts++;
      if (rng.bool(0.3)) await c.restartTx();
    }
  });

  const oracle = new SqliteOracle();
  try {
    const admin = worker(c);
    await c.run((async () => {
      for (const sql of shape.schema) await again(() => admin.run(sql));
      await again(() => admin.run(`INSERT INTO t VALUES ${Array.from({ length: DOCS }, (_, i) => `(${L(i + 1)}, '${text()}', '${text()}')`).join(", ")}`));
      await Promise.all([writer(0), writer(1), writer(2), reader(), splitter(), restarter()]);
      await c.splitter().recover();
    })());
    await c.rt.drain();
    stats.regions = c.meta.routes().length;
    // 静止した後の順位を、同じ行から SQLite が作った索引と比べる。
    await c.run(guard("final", async () => {
      const e = worker(c);
      await check(e);
      for (const sql of shape.schema) oracle.exec(sql);
      // 主キーを宣言した表は、D∞ が付けた rowid をそのまま SQLite に渡す (自動の rowid の値は SQLite と違う)。
      const columns = shape === DECLARED_KEY ? "rowid, k, a, b" : "id, a, b";
      const rows = (await again(() => e.run(`SELECT ${columns} FROM t ORDER BY ${R}`))).rows;
      for (const r of rows) oracle.run(`INSERT INTO t (${columns}) VALUES (${r.map(() => "?").join(", ")})`, r);
      for (const q of [...WORDS, "w1 OR w2", "a : w3 NOT w4", '"w0 w1"']) {
        const sql = `SELECT rowid, rank FROM f WHERE f MATCH '${q}' ORDER BY 1`;
        const d = Fts5Diff.diff(oracle.run(sql), await again(() => e.run(sql)), true);
        if (d) violations.push(`${sql}: ${d}`);
      }
      const known = new Set(Array.from({ length: DOCS }, (_, i) => L(i + 1)));
      const keys = rows.map((r) => (shape === DECLARED_KEY ? `'${(r[1] as { value: string }).value}'` : String(int(r[0]))));
      if (keys.some((k) => !known.has(k)) || new Set(keys).size !== keys.length) violations.push("unexpected id");
      // 索引の項目 (主キーを宣言した表では、主キーの項目も) は、行と 1 対 1。鍵の空間を直接読む。
      for (const i of c.meta.getCatalog().tablesByFoldedName.get("t")!.indexes) {
        const d = indexDiff(c, "t", i.name);
        if (d.missing || d.orphans) violations.push(`index t.${i.name}: missing=${d.missing} orphans=${d.orphans}`);
      }
    }));
    return { violations, stats, trace: [...c.trace], placed: shape === DECLARED_KEY ? keyPlacement(c, "t") : undefined, explicit };
  } finally {
    oracle.close();
    c.close();
  }
}

describe("TRIGGER が保つ外部コンテンツの索引は、分割と障害の中でも元の表と一致する", () => {
  it.each(SEEDS)("seed %i: どの時刻でも、索引は作り直したものと同じ", async (seed) => {
    const { violations, stats, trace } = await chaos(seed);
    if (process.env.STATS === "1") console.log(seed, JSON.stringify(stats));
    expect(violations.slice(0, 5)).toEqual([]);
    expect(stats.regions).toBeGreaterThanOrEqual(5);
    expect(stats.writes).toBeGreaterThan(30);
    expect(stats.checks).toBeGreaterThan(5);
    expect(stats.retries).toBeGreaterThan(0);
    expect(stats.restarts).toBeGreaterThan(3);
    expect(trace.some((t) => t.includes("lost "))).toBe(true);
  }, 60_000);

  it.each(process.env.FTS_CHAOS_SEEDS ? SEEDS : [1, 2])("seed %i: 元の表が主キーを宣言した rowid の表でも、索引は作り直したものと同じで、主キーの項目も行と 1 対 1", async (seed) => {
    const { violations, stats, placed, explicit } = await chaos(seed, undefined, DECLARED_KEY);
    if (process.env.STATS === "1") console.log(seed, JSON.stringify(stats), JSON.stringify(placed), explicit);
    expect(violations.slice(0, 5)).toEqual([]);
    expect(stats.regions).toBeGreaterThanOrEqual(5);
    expect(stats.writes).toBeGreaterThan(30);
    expect(stats.checks).toBeGreaterThan(5);
    expectRareScenes("FTS_CHAOS_SEEDS", () => expect(explicit).toBeGreaterThan(0));
  }, 60_000);

  // 並行制御・再起動・分割の欠陥を 1 つずつ入れる。例外で止まることではなく、索引の食い違いだけを数える。
  it.each(["refreshIgnoresIntent", "noHlcCeiling", "staleRouteDoubleRead", "cutoverWithIntent"] as const)("陰性対照: %s なら、同じ検査器が違反を出す", async (fault) => {
    let caught = 0;
    // 欠陥が現れる seed は、文の往復の数が変わるたびに動く (cutoverWithIntent は 24 個のうち 5〜9 個で現れる)。
    for (let seed = 1; seed <= 12 && !caught; seed++) if ((await chaos(seed, { [fault]: true })).violations.some((v) => /malformed|MATCH/.test(v))) caught++;
    expect(caught).toBeGreaterThan(0);
  }, 120_000);
});
