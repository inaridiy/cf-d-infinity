// 窓関数 (順位・位置・集約、名前付き窓、ROWS / RANGE 枠、FILTER) の厳密差分オラクル。
//
// 同じスキーマ・データ・問い合わせを次の 4 つで実行し、型 (INTEGER と REAL の区別) まで厳密に一致させる:
//   (1) SqliteOracle (node:sqlite)
//   (2) 1 Region・最適化なし
//   (3) 乱択 4 Region・最適化あり・maxBatchRows = 3
//   (4) SimCluster 4 Region (実 SQLite の MVCC ストア・時計ずれ付き)
// 窓関数は Worker で全行を集めてから計算するので、行の配置で結果が変わってはならない (規則 4)。
// 順序に依存する関数 (row_number・lag・first_value・ROWS 枠など) の問い合わせには、同順位が出ない ORDER BY を付ける。

import { afterAll, describe, expect, it } from "vitest";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { ResourceLimitError, SqlError, UnsupportedError } from "../src/errors";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { SqliteOracle, compareStrictResults, type OracleResult } from "./oracle/sqlite-oracle";
import { InMemTxnClient, SINGLE_REGION_SPANS, buildRandomRegionSpans } from "./sim/inmem-txn";
import { SimCluster } from "./sim/sim-cluster";

interface Target {
  readonly name: string;
  run(sql: string): Promise<OracleResult>;
}

class Env {
  readonly oracle = new SqliteOracle();
  readonly single = new SqlEngine(new InMemTxnClient({ regionSpans: SINGLE_REGION_SPANS }), {
    disableOptimizations: true,
  });
  readonly multi: SqlEngine;
  readonly cluster = new SimCluster<V2CoprocessorPlan>({
    regions: 4,
    // emp (表 1) と nums (表 2) をどちらも 4 つの Region に分ける (軸 B: 表ごとの区間の中を slot16 で切る)。
    splitTables: [1, 2],
    skewMs: [160, -80, 40, -120],
    coprocessorRunner: runV2Coprocessor,
    maxBatchRows: 3,
  });
  readonly sim = new SqlEngine(this.cluster.newClient());
  readonly targets: Target[];

  constructor(seed: number) {
    this.multi = new SqlEngine(
      new InMemTxnClient({ regionSpans: buildRandomRegionSpans(seed, 4), maxBatchRows: 3 }),
    );
    this.targets = [
      { name: "1-region", run: (sql) => this.single.run(sql) },
      { name: "4-region", run: (sql) => this.multi.run(sql) },
      { name: "sim-cluster", run: (sql) => this.cluster.run(this.sim.run(sql)) },
    ];
  }

  async exec(sql: string): Promise<void> {
    this.oracle.run(sql);
    for (const t of this.targets) await t.run(sql);
  }

  /** SQLite と全環境の結果 (または誤り) が一致することを確かめる。 */
  async check(sql: string): Promise<void> {
    let expected: OracleResult | undefined;
    let oracleErr: Error | undefined;
    try {
      expected = this.oracle.run(sql);
    } catch (e) {
      oracleErr = e as Error;
    }
    for (const t of this.targets) {
      let actual: OracleResult | undefined;
      let err: Error | undefined;
      try {
        actual = await t.run(sql);
      } catch (e) {
        err = e as Error;
      }
      if (oracleErr) {
        expect(err, `${t.name} should fail like SQLite (${oracleErr.message}) on:\n${sql}`).toBeDefined();
        expect(err).toBeInstanceOf(SqlError);
        continue;
      }
      if (err) throw new Error(`${t.name} failed on:\n${sql}\n${err.message}`);
      const cmp = compareStrictResults(expected!, actual!);
      if (!cmp.ok) {
        const plan = t.name === "4-region" ? (await this.multi.explain(sql)).physical : "";
        throw new Error(`${t.name} vs SQLite mismatch on:\n${sql}\n${plan}\n${cmp.diff}`);
      }
    }
  }

  /** SQLite は受け付けるが D∞ が形で拒否する文。どの環境でも同じ UnsupportedError になる。 */
  async expectUnsupported(sql: string): Promise<void> {
    for (const t of this.targets) {
      await expect(t.run(sql), `${t.name}: ${sql}`).rejects.toBeInstanceOf(UnsupportedError);
    }
  }

  close(): void {
    this.cluster.close();
  }
}

const SCHEMA = [
  "CREATE TABLE emp(id INTEGER PRIMARY KEY, dept TEXT COLLATE NOCASE, name TEXT, sal INTEGER, bonus REAL, tag TEXT COLLATE RTRIM, g INTEGER)",
  `INSERT INTO emp VALUES
    (1, 'Eng', 'ann', 100, 1.5, 'a', 1),
    (2, 'eng', 'bob', 200, NULL, 'a  ', 1),
    (3, 'ENG', 'cat', 200, 0.25, 'b', 2),
    (4, 'ops', 'dan', 50, 2.0, 'b ', NULL),
    (5, 'Ops', 'eve', 300, NULL, NULL, 2),
    (6, NULL, 'fay', 150, 0.1, 'c', NULL),
    (7, NULL, 'gus', 150, 0.2, 'c', 3),
    (8, 'hr', 'hal', NULL, 0.3, 'a', 3),
    (9, 'eng', 'ivy', 100, 1e16, 'A', 1),
    (10, 'hr', 'jon', 250, -1e16, 'a ', 2),
    (11, 'ops', 'kim', 50, 3.5, NULL, 1),
    (12, 'Eng', 'lea', 400, 0.7, 'b', 3)`,
  "CREATE TABLE nums(id INTEGER PRIMARY KEY, x, y REAL, s TEXT)",
  `INSERT INTO nums VALUES
    (1, 1, 1.5, 'p'), (2, 2, 2.0, 'q'), (3, 2, NULL, 'p'), (4, 3.5, 3.0, NULL), (5, NULL, 0.1, 'q'),
    (6, 7, 0.2, 'r'), (7, NULL, 0.3, 'p'), (8, 'x', 9007199254740993, 'q'), (9, 'X', 4.0, 'r'),
    (10, 10, -2.5, 'p'), (11, 9223372036854775807, 1.0, 'q'), (12, -3, 2.5, 'r')`,
];

describe("窓関数: SQLite・1 Region・4 Region・SimCluster の厳密一致", () => {
  const env = new Env(41);
  afterAll(() => env.close());
  let ready: Promise<void> | undefined;
  const setup = () => (ready ??= (async () => {
    for (const s of SCHEMA) await env.exec(s);
  })());

  const cases: Record<string, string[]> = {
    "順位関数 (同順位・区分・NOCASE 区分・NULL 区分)": [
      "SELECT id, row_number() OVER (ORDER BY sal, id), rank() OVER (ORDER BY sal), dense_rank() OVER (ORDER BY sal), percent_rank() OVER (ORDER BY sal), cume_dist() OVER (ORDER BY sal) FROM emp ORDER BY id",
      "SELECT id, rank() OVER (PARTITION BY dept ORDER BY sal DESC), dense_rank() OVER (PARTITION BY dept ORDER BY sal DESC), row_number() OVER (PARTITION BY dept ORDER BY sal DESC, id) FROM emp ORDER BY id",
      "SELECT id, rank() OVER (PARTITION BY g ORDER BY bonus NULLS LAST), rank() OVER (PARTITION BY g ORDER BY bonus DESC NULLS FIRST), cume_dist() OVER (PARTITION BY g) FROM emp ORDER BY id",
      "SELECT id, rank() OVER (ORDER BY dept), dense_rank() OVER (ORDER BY dept DESC), rank() OVER (ORDER BY name COLLATE NOCASE) FROM emp ORDER BY id",
      "SELECT id, count(*) OVER (PARTITION BY tag), rank() OVER (ORDER BY tag) FROM emp ORDER BY id",
      "SELECT id, ntile(3) OVER (ORDER BY id), ntile(5) OVER (PARTITION BY dept ORDER BY id), ntile(100) OVER (ORDER BY id), ntile(2.5) OVER (ORDER BY id), ntile('2') OVER (ORDER BY id) FROM emp ORDER BY id",
      "SELECT id, percent_rank() OVER (), cume_dist() OVER (), rank() OVER (), row_number() OVER (PARTITION BY id) FROM emp ORDER BY id",
    ],
    "位置関数 (lag / lead / first_value / last_value / nth_value)": [
      "SELECT id, lag(sal) OVER (ORDER BY id), lead(sal) OVER (ORDER BY id), lag(name, 2) OVER (ORDER BY id), lead(name, 2, 'none') OVER (ORDER BY id) FROM emp ORDER BY id",
      "SELECT id, lag(sal, 1, -1) OVER (PARTITION BY dept ORDER BY id), lead(bonus, 1, sal) OVER (PARTITION BY dept ORDER BY id) FROM emp ORDER BY id",
      "SELECT id, lag(sal, NULL, 'd') OVER (ORDER BY id), lag(sal, 1.5, 'd') OVER (ORDER BY id), lag(sal, '1', 'd') OVER (ORDER BY id), lag(sal, 2.0, 'd') OVER (ORDER BY id), lag(sal, 'x', 'd') OVER (ORDER BY id), lag(sal, -1) OVER (ORDER BY id), lead(sal, 0) OVER (ORDER BY id), lead(sal, 9223372036854775807) OVER (ORDER BY id) FROM emp ORDER BY id",
      "SELECT id, lag(name, g) OVER (ORDER BY id), lead(name, g, '-') OVER (ORDER BY id) FROM emp ORDER BY id",
      "SELECT id, first_value(name) OVER (PARTITION BY dept ORDER BY sal, id), last_value(name) OVER (PARTITION BY dept ORDER BY sal, id), nth_value(name, 2) OVER (PARTITION BY dept ORDER BY sal, id) FROM emp ORDER BY id",
      "SELECT id, first_value(name) OVER w, last_value(name) OVER w, nth_value(name, 3) OVER w, nth_value(name, '2') OVER w FROM emp WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING) ORDER BY id",
      "SELECT id, nth_value(sal, g) OVER (ORDER BY id) FROM emp WHERE g IS NOT NULL ORDER BY id",
      "SELECT id, first_value(sal) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING), last_value(sal) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND 2 PRECEDING) FROM emp ORDER BY id",
      "SELECT id, last_value(sal) OVER (ORDER BY sal), first_value(sal) OVER (ORDER BY sal RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING), last_value(sal * 10) OVER (ORDER BY sal RANGE BETWEEN 60 PRECEDING AND 60 FOLLOWING) FROM emp ORDER BY id",
    ],
    "集約の窓 (既定枠は同順位を含む・枠なしは区分全体)": [
      "SELECT id, count(*) OVER (), count(bonus) OVER (PARTITION BY dept), sum(sal) OVER (PARTITION BY dept), sum(sal) OVER (PARTITION BY dept ORDER BY sal), total(sal) OVER (ORDER BY sal), avg(sal) OVER (ORDER BY sal DESC) FROM emp ORDER BY id",
      "SELECT id, min(sal) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), max(name) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), avg(sal) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING), count(sal) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 4 FOLLOWING) FROM emp ORDER BY id",
      "SELECT id, sum(sal) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 1 FOLLOWING), total(sal) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 1 FOLLOWING), count(*) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 1 FOLLOWING) FROM emp ORDER BY id",
      "SELECT id, sum(sal) OVER (ORDER BY sal, id ROWS UNBOUNDED PRECEDING), sum(sal) OVER (ORDER BY sal ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), sum(sal) OVER (ORDER BY id ROWS 2 PRECEDING), sum(sal) OVER (ORDER BY id ROWS CURRENT ROW) FROM emp ORDER BY id",
      "SELECT id, group_concat(name, '|') OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), group_concat(name) OVER (PARTITION BY dept ORDER BY id) FROM emp ORDER BY id",
      "SELECT id, count(*) FILTER (WHERE sal > 100) OVER (PARTITION BY dept), sum(sal) FILTER (WHERE bonus IS NOT NULL) OVER (ORDER BY id ROWS 2 PRECEDING), max(name) FILTER (WHERE g = 1) OVER (ORDER BY id) FROM emp ORDER BY id",
      "SELECT id, min(dept) OVER (ORDER BY id), max(dept) OVER (ORDER BY id), min(tag) OVER (PARTITION BY g ORDER BY id) FROM emp ORDER BY id",
    ],
    "RANGE と ROWS (offset・DESC・NULL・実数・TEXT の値)": [
      "SELECT id, sum(sal) OVER (ORDER BY sal RANGE BETWEEN 100 PRECEDING AND 50 FOLLOWING), count(*) OVER (ORDER BY sal RANGE 50 PRECEDING), count(*) OVER (ORDER BY sal ROWS 1 PRECEDING) FROM emp ORDER BY id",
      "SELECT id, count(*) OVER (ORDER BY sal DESC RANGE BETWEEN 100 PRECEDING AND 0 FOLLOWING), sum(sal) OVER (ORDER BY sal DESC NULLS FIRST RANGE BETWEEN 50 FOLLOWING AND 150 FOLLOWING) FROM emp ORDER BY id",
      "SELECT id, count(*) OVER (ORDER BY bonus RANGE BETWEEN 0.5 PRECEDING AND 0.5 FOLLOWING), sum(id) OVER (ORDER BY bonus NULLS LAST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM emp ORDER BY id",
      "SELECT id, count(*) OVER (ORDER BY x RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING), group_concat(id) OVER (ORDER BY x, id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), sum(id) OVER (ORDER BY x RANGE BETWEEN '1' PRECEDING AND 2.5 FOLLOWING) FROM nums ORDER BY id",
      "SELECT id, count(*) OVER (ORDER BY s RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING), count(*) OVER (ORDER BY x COLLATE NOCASE RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM nums ORDER BY id",
      "SELECT id, count(*) OVER (ORDER BY x DESC RANGE BETWEEN 2 PRECEDING AND 1 FOLLOWING), count(*) OVER (ORDER BY x RANGE BETWEEN 5 FOLLOWING AND 10 FOLLOWING) FROM nums ORDER BY id",
      "SELECT id, count(*) OVER (ORDER BY sal RANGE BETWEEN CURRENT ROW AND CURRENT ROW), count(*) OVER (ORDER BY sal RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), count(*) OVER (ORDER BY sal ROWS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE NO OTHERS) FROM emp ORDER BY id",
    ],
    "sum() の型と精度 (ExactSumState、区分内で一度でも実数を積むと REAL)": [
      "SELECT id, sum(y) OVER (ORDER BY id ROWS 1 PRECEDING), typeof(sum(y) OVER (ORDER BY id ROWS 1 PRECEDING)), total(y) OVER (ORDER BY id ROWS 2 PRECEDING), avg(y) OVER (ORDER BY id ROWS 2 PRECEDING) FROM nums ORDER BY id",
      "SELECT id, sum(bonus) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), sum(bonus) OVER (ORDER BY id), total(bonus) OVER (PARTITION BY dept) FROM emp ORDER BY id",
      "SELECT id, sum(v) OVER (ORDER BY id ROWS 1 PRECEDING), typeof(sum(v) OVER (ORDER BY id ROWS 1 PRECEDING)) FROM (SELECT id, CASE WHEN id = 1 THEN 1.5 ELSE id * 1000000000000000 + 3 END v FROM emp) ORDER BY id",
      "SELECT id, sum(v) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM (SELECT id, CASE WHEN id = 1 THEN 0.5 ELSE id END v FROM emp) ORDER BY id",
      "SELECT id, sum(x) OVER (ORDER BY id ROWS 1 PRECEDING), sum(s) OVER (ORDER BY id ROWS 1 PRECEDING) FROM nums WHERE id <> 11 ORDER BY id",
    ],
    "名前付き窓・複数の窓・式の中の窓・別名の ORDER BY": [
      "SELECT id, rank() OVER w, sum(sal) OVER w, first_value(name) OVER (w2 ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), last_value(name) OVER (w3 ROWS 1 PRECEDING), count(*) OVER w2 FROM emp WINDOW w AS (PARTITION BY dept ORDER BY sal), w2 AS (PARTITION BY dept), w3 AS (w2 ORDER BY id) ORDER BY id",
      "SELECT id, count(*) OVER (w3 ROWS 1 PRECEDING), sum(sal) OVER w3 FROM emp WINDOW w2 AS (PARTITION BY g), w3 AS (w2 ORDER BY id) ORDER BY id",
      "SELECT id, sal - avg(sal) OVER (PARTITION BY dept), CASE WHEN row_number() OVER (ORDER BY id) % 2 = 0 THEN 'even' ELSE 'odd' END, 10 * rank() OVER (ORDER BY name DESC) + dense_rank() OVER (ORDER BY g) FROM emp ORDER BY id",
      "SELECT id, rank() OVER (ORDER BY sal DESC) r FROM emp ORDER BY r, id",
      "SELECT id, name FROM emp ORDER BY row_number() OVER (ORDER BY name DESC, id)",
      "SELECT DISTINCT dense_rank() OVER (ORDER BY g) FROM emp ORDER BY 1",
      "SELECT id, row_number() OVER (ORDER BY id) rn FROM emp ORDER BY rn DESC LIMIT 3 OFFSET 2",
      "SELECT id, first_value(dept) OVER (ORDER BY id) = dept, dept = first_value(dept) OVER (ORDER BY id), max(name) OVER () FROM emp ORDER BY id",
    ],
    "CTE・副問い合わせ・相関副問い合わせ": [
      "WITH x AS (SELECT id, dept, sal, row_number() OVER (PARTITION BY dept ORDER BY sal DESC, id) rn FROM emp) SELECT id, rn FROM x WHERE rn <= 2 ORDER BY id",
      "SELECT * FROM (SELECT id, row_number() OVER (ORDER BY id) rn FROM emp) WHERE rn = '2'",
      "SELECT * FROM (SELECT id, row_number() OVER (ORDER BY id) rn FROM emp) WHERE rn = 2",
      "SELECT id FROM (SELECT id, dept, first_value(dept) OVER (ORDER BY id) fv FROM emp) WHERE fv = 'ENG' ORDER BY id",
      "SELECT id, sum((SELECT count(*) FROM emp e2 WHERE e2.g = emp.g)) OVER (ORDER BY id), rank() OVER (PARTITION BY (SELECT max(n.id) FROM nums n WHERE n.id <= emp.id % 3) ORDER BY id) FROM emp ORDER BY id",
      "SELECT e.id, n.id, row_number() OVER (PARTITION BY e.g ORDER BY n.id, e.id) FROM emp e JOIN nums n ON n.id = e.id % 4 ORDER BY e.id, n.id",
      "SELECT id, (SELECT max(r) FROM (SELECT rank() OVER (ORDER BY y) r FROM nums WHERE nums.id <= emp.id)) FROM emp ORDER BY id",
    ],
    "GROUP BY + 窓 (窓は集約・HAVING の後)": [
      "SELECT g, count(*), sum(count(*)) OVER (ORDER BY g), rank() OVER (ORDER BY sum(sal) DESC) FROM emp GROUP BY g ORDER BY g",
      "SELECT count(*) OVER (), count(*) FROM emp",
      "SELECT g, sum(sal) s, avg(sum(sal)) OVER (), lag(sum(sal)) OVER (ORDER BY g) FROM emp GROUP BY g HAVING count(*) > 1 ORDER BY g",
      "SELECT g, max(name), row_number() OVER (ORDER BY max(name) DESC) FROM emp WHERE sal IS NOT NULL GROUP BY g ORDER BY g",
      "SELECT name, count(*) OVER (PARTITION BY g) FROM emp GROUP BY name, g ORDER BY name",
    ],
    "SQLite が拒否する形は同じく拒否する": [
      "SELECT id FROM emp WHERE row_number() OVER (ORDER BY id) > 1",
      "SELECT row_number() FROM emp",
      "SELECT sum(sal) OVER () FROM emp GROUP BY row_number() OVER ()",
      "SELECT id, abs(sal) OVER () FROM emp",
      "SELECT row_number(1) OVER () FROM emp",
      "SELECT row_number() FILTER (WHERE id > 1) OVER () FROM emp",
      "SELECT sum(sal) OVER w FROM emp",
      "SELECT sum(sal) OVER (w PARTITION BY g) FROM emp WINDOW w AS (ORDER BY id)",
      "SELECT sum(sal) OVER (w ORDER BY g) FROM emp WINDOW w AS (ORDER BY id)",
      "SELECT sum(sal) OVER (w) FROM emp WINDOW w AS (ORDER BY id ROWS 1 PRECEDING)",
      "SELECT sum(sal) OVER (ORDER BY id ROWS -1 PRECEDING) FROM emp",
      "SELECT sum(sal) OVER (ORDER BY id ROWS 1.5 PRECEDING) FROM emp",
      "SELECT sum(sal) OVER (ORDER BY id ROWS sal PRECEDING) FROM emp",
      "SELECT sum(sal) OVER (ORDER BY id RANGE 'a' PRECEDING) FROM emp",
      "SELECT sum(sal) OVER (ORDER BY id, sal RANGE 1 PRECEDING) FROM emp",
      "SELECT sum(sal) OVER (RANGE 1 PRECEDING) FROM emp",
      "SELECT sum(sal) OVER (ORDER BY id ROWS 1 FOLLOWING) FROM emp",
      "SELECT sum(sal) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 PRECEDING) FROM emp",
      "SELECT sum(sal) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND CURRENT ROW) FROM emp",
      "SELECT nth_value(name, 0) OVER (ORDER BY id) FROM emp",
      "SELECT nth_value(name, g - 1) OVER (ORDER BY id) FROM emp",
      "SELECT ntile(0) OVER (ORDER BY id) FROM emp",
      "SELECT ntile(NULL) OVER (ORDER BY id) FROM emp",
      "SELECT g FROM emp GROUP BY g HAVING row_number() OVER () > 1",
    ],
  };

  for (const [title, sqls] of Object.entries(cases)) {
    it(title, async () => {
      await setup();
      for (const sql of sqls) await env.check(sql);
    });
  }

  it("GROUPS 枠・EXCLUDE は形で拒否する (UnsupportedError、配置に依らない)。窓集約の DISTINCT は SQLite も断る", async () => {
    await setup();
    await env.expectUnsupported("SELECT sum(sal) OVER (ORDER BY sal GROUPS 1 PRECEDING) FROM emp");
    await env.expectUnsupported("SELECT sum(sal) OVER (ORDER BY id ROWS 1 PRECEDING EXCLUDE TIES) FROM emp");
    await env.expectUnsupported("SELECT sum(sal) OVER (ORDER BY id ROWS 1 PRECEDING EXCLUDE GROUP) FROM emp");
    await env.expectUnsupported("SELECT sum(sal) OVER (ORDER BY id ROWS 1 PRECEDING EXCLUDE CURRENT ROW) FROM emp");
    for (const t of env.targets) await expect(t.run("SELECT count(DISTINCT sal) OVER (ORDER BY id) FROM emp"), t.name).rejects.toThrow("DISTINCT is not supported for window functions");
  });

  it("EXPLAIN に Window 演算子が現れ、区分と順序が同じ呼出しは並べ替えを共有する", async () => {
    await setup();
    const plan = (
      await env.multi.explain(
        "SELECT id, rank() OVER (PARTITION BY dept ORDER BY sal), sum(sal) OVER (PARTITION BY dept ORDER BY sal ROWS 1 PRECEDING), lag(id) OVER (ORDER BY id) FROM emp WHERE g = 1 ORDER BY id",
      )
    ).physical;
    expect(plan).toMatch(/Window\(specs=2, funcs=\[rank,sum,lag\]\)/);
    // 窓の上の述語は窓の下へ押し下げない。
    const sub = (
      await env.multi.explain("SELECT * FROM (SELECT id, row_number() OVER (ORDER BY id) rn FROM emp) WHERE rn = 2")
    ).physical;
    expect(sub.indexOf("Filter")).toBeLessThan(sub.indexOf("Window"));
  });
});

describe("窓関数: 順序が不定な窓も行の配置には依らない", () => {
  it("同順位の並び・ORDER BY の無い区分は Region 数と境界が違っても同じ結果になる", async () => {
    const engines = [1, 4, 8].map(
      (regions, i) =>
        new SqlEngine(
          new InMemTxnClient({
            regionSpans: regions === 1 ? SINGLE_REGION_SPANS : buildRandomRegionSpans(100 + i, regions),
            maxBatchRows: 3,
          }),
        ),
    );
    for (const s of SCHEMA) for (const e of engines) await e.run(s);
    const queries = [
      "SELECT id, row_number() OVER (), first_value(name) OVER (PARTITION BY dept), last_value(id) OVER (ORDER BY sal), lag(id) OVER (PARTITION BY g) FROM emp ORDER BY id",
      "SELECT id, group_concat(name) OVER (), max(dept) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM emp ORDER BY id",
      "SELECT id, row_number() OVER (ORDER BY sal), sum(sal) OVER (ORDER BY g ROWS 1 PRECEDING) FROM emp ORDER BY id",
    ];
    for (const q of queries) {
      const base = await engines[0]!.run(q);
      for (const e of engines.slice(1)) {
        const cmp = compareStrictResults(base, await e.run(q));
        expect(cmp.ok, `${q}\n${cmp.diff}`).toBe(true);
      }
    }
  });
});

describe("窓関数: 資源上限", () => {
  it("全行の実体化が maxMemoryBytes を超えると ResourceLimitError、上限内なら SQLite と一致する", async () => {
    const client = new InMemTxnClient({ regionSpans: buildRandomRegionSpans(5, 4), maxBatchRows: 3 });
    const loose = new SqlEngine(client);
    const tight = new SqlEngine(client, { maxMemoryBytes: 4096 });
    const oracle = new SqliteOracle();
    const ddl = "CREATE TABLE big(id INTEGER PRIMARY KEY, v TEXT)";
    const rows = Array.from({ length: 200 }, (_, i) => `(${i + 1}, '${"v".repeat(20)}${i}')`).join(", ");
    for (const sql of [ddl, `INSERT INTO big VALUES ${rows}`]) {
      oracle.run(sql);
      await loose.run(sql);
    }
    const q = "SELECT id, row_number() OVER (ORDER BY v DESC) FROM big ORDER BY id";
    await expect(tight.run(q)).rejects.toBeInstanceOf(ResourceLimitError);
    const cmp = compareStrictResults(oracle.run(q), await loose.run(q));
    expect(cmp.ok, cmp.diff).toBe(true);
  });
});
