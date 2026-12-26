// 内部結合を読み始める表 (src/sql/join-start.ts)。
//
//   SELECT … FROM member m JOIN usr u ON u.id = m.user_id JOIN tenant t ON t.id = m.tenant_id WHERE t.slug = ?
//
// 表の統計はないので、結合は書いた順に組む。絞れる条件が 3 番目より後ろの表にしかないと、先頭の表を読み切っていた。
// 内部結合だけが 3 表以上つながり、先頭の表が読み切る形で、後ろの表に主キーか索引の列への等値か IN があるときだけ、
// その表から読み始める。2 表の結合は、物理計画がどちらの表からも始められる。
//
// ここで確かめること:
// - 規則が当たる文は、読む行が表の大きさに依らなくなる。答えは SQLite と同じ
// - 規則を当てない場合 (CROSS JOIN、外部結合、表関数、誤りになりうる条件、乱数、並べ替えのない LIMIT など) は、計画が変わらない
// - 並べ直すのは読む順だけで、列の並びと名前は変わらない。列の対応を付けない変異 (joinStart: "unmapped") は、答えの検査が見つける
// - 等値が多くの行に当たると、書いた順より多く読む。その上限
//
//   node scripts/sweep.mjs test/join-start.test.ts 1 200     # 乱数で作った結合を SQLite と比べる検査を、多くの seed で

import { describe, expect, it } from "vitest";
import type { SqlEngineOptions } from "../src/exec/engine";
import type { SqlValue } from "../src/value";
import { Draws } from "./cost/generator";
import { CostBed, type Outcome } from "./cost/harness";
import { spansFromCuts, tableSlotCuts } from "./sim/region-cuts";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = (process.env.JOIN_START_SEEDS ?? "1,2,3,4").split(",").map(Number);
const WRITTEN: SqlEngineOptions = { joinStart: "written" };

const cell = (v: SqlValue) => (v === null ? "NULL" : `${v.tag}:${String(v.value)}`);
const text = (o: Outcome) => ("error" in o ? [`error: ${o.error}`] : o.rows.map((r) => r.map(cell).join("|")));
const sorted = (o: Outcome) => text(o).sort();
const batches = (head: string, n: number, row: (i: number) => string) =>
  Array.from({ length: Math.ceil(n / 500) }, (_, b) => `${head} ${Array.from({ length: Math.min(500, n - b * 500) }, (_, k) => row(b * 500 + k)).join(", ")}`);

/** 会員 n 行、利用者 n/2 行、組織 n/20 行。kinds は組織の kind の種類の数 (1 なら、どの組織も同じ kind)。 */
const members = (n: number, kinds = 4) => [
  "CREATE TABLE tenant (id INTEGER PRIMARY KEY, slug TEXT UNIQUE, kind TEXT, name TEXT)",
  "CREATE INDEX tenant_kind ON tenant (kind)",
  "CREATE TABLE usr (id INTEGER PRIMARY KEY, email TEXT, name TEXT, meta TEXT)",
  "CREATE TABLE member (id INTEGER PRIMARY KEY, tenant_id INT, user_id INT, role TEXT)",
  "CREATE INDEX member_tenant ON member (tenant_id)",
  "CREATE INDEX member_role ON member (role)",
  "CREATE TABLE plan (id INTEGER PRIMARY KEY, tenant_id INT, tier TEXT)",
  "CREATE INDEX plan_tenant ON plan (tenant_id)",
  "CREATE TABLE log (id INTEGER PRIMARY KEY, v TEXT)",
  ...batches("INSERT INTO tenant VALUES", n / 20, (i) => `(${i}, 's${i}', 'k${i % kinds}', 'tenant ${i}')`),
  ...batches("INSERT INTO usr VALUES", n / 2, (i) => `(${i}, 'u${i}@example.test', 'user ${i}', '{"tags":[${i % 3}]}')`),
  ...batches("INSERT INTO member VALUES", n, (i) => `(${i}, ${i % (n / 20)}, ${(i * 7) % (n / 2)}, 'r${i % 3}')`),
  ...batches("INSERT INTO plan VALUES", n / 20, (i) => `(${i}, ${i}, 't${i % 2}')`),
];
const two = (tables: readonly number[]) => spansFromCuts(tableSlotCuts(tables, 2));
const FROM = "FROM member m JOIN usr u ON u.id = m.user_id JOIN tenant t ON t.id = m.tenant_id";

describe("絞れる表が後ろに書かれた内部結合: 読む行が表の大きさに依らない", () => {
  for (const [name, sql, rows] of [
    ["3 表、一意の列の等値", `SELECT u.id, u.email, m.role ${FROM} WHERE t.slug = 's3'`, 60],
    ["3 表、IN", `SELECT u.id, m.role, t.name ${FROM} WHERE t.slug IN ('s1', 's3')`, 120],
    ["4 表", `SELECT u.email, p.tier ${FROM} JOIN plan p ON p.tenant_id = t.id WHERE t.slug = 's3'`, 70],
    ["コンマで書いた結合", "SELECT u.id, m.role FROM member m, usr u, tenant t WHERE u.id = m.user_id AND t.id = m.tenant_id AND t.slug = 's3'", 60],
    ["上に副問い合わせの条件と ORDER BY … LIMIT", `SELECT u.id, m.id ${FROM} WHERE t.slug = 's3' AND EXISTS (SELECT 1 FROM plan p WHERE p.tenant_id = m.tenant_id) ORDER BY u.id, m.id LIMIT 5`, 90],
  ] as const)
    it(`${name}: 1,000 行でも 4,000 行でも同じ行数。書いた順は表とともに伸びる`, async () => {
      const costs: Record<string, number[][]> = { rule: [], written: [] };
      for (const n of [1_000, 4_000])
        for (const mode of ["rule", "written"] as const) {
          const bed = await CostBed.of(members(n), two([1, 2, 3]), 1, mode === "written" ? WRITTEN : {});
          try {
            const got = await bed.measure(sql, "auto");
            expect(sorted(got.outcome), mode).toEqual(sorted(bed.sqlite(sql, "auto")));
            costs[mode]!.push([got.rows, got.trips, got.rpcs]);
          } finally {
            bed.close();
          }
        }
      if (process.env.STATS) console.log(name, JSON.stringify(costs));
      const [small, large] = costs.rule!;
      expect(small![0]).toBeLessThanOrEqual(rows);
      expect(large![0]).toBeLessThanOrEqual(rows);
      // 往復は、表が 4 倍になっても増えない。
      expect(large![1]).toBeLessThanOrEqual(small![1]!);
      // 書いた順は会員の表を読み切る。
      expect(costs.written![0]![0]).toBeGreaterThanOrEqual(1_000);
      expect(costs.written![1]![0]).toBeGreaterThanOrEqual(4_000);
    }, 120_000);
});

describe("費用オラクルが見つけた形 (seed 154): 同じ表を 2 度結ぶ 4 表の結合で、絞れる表が最後にある", () => {
  // SQLite は tag で 1 行に絞れる x から読み始め、残りを主キーと索引で引く。書いた順では c と p を読み切って結合していた。
  it("読む行は 64 行まで", async () => {
    const ids = Array.from({ length: 600 }, (_, i) => i + 1);
    const schema = [
      "CREATE TABLE p (id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE, at INTEGER NOT NULL)",
      "CREATE INDEX p_name ON p (name)",
      "CREATE TABLE c (id INTEGER PRIMARY KEY, p INTEGER, tag TEXT)",
      "CREATE INDEX c_p ON c (p)",
      "CREATE INDEX c_tag ON c (tag)",
      ...batches("INSERT INTO p VALUES", 600, (i) => `(${ids[i]}, 'n${String(ids[i]).padStart(4, "0")}', ${ids[i]! * 10})`),
      ...batches("INSERT INTO c VALUES", 600, (i) => `(${ids[i]}, ${ids[i]}, 't${ids[i]}')`),
    ];
    const sql = "SELECT a.id FROM c a JOIN p b ON b.id = a.p JOIN p y ON y.id = a.p JOIN c x ON x.p = b.id AND x.tag = 't7'";
    const rule = await CostBed.of(schema, spansFromCuts([]));
    const written = await CostBed.of(schema, spansFromCuts([]), 1, WRITTEN);
    try {
      const got = await rule.measure(sql, "auto");
      expect(sorted(got.outcome)).toEqual(sorted(rule.sqlite(sql, "auto")));
      expect(got.rows).toBeLessThanOrEqual(64);
      expect((await written.measure(sql, "auto")).rows).toBeGreaterThanOrEqual(1_200);
    } finally {
      rule.close();
      written.close();
    }
  }, 120_000);
});

describe("規則を当てない文は、計画が変わらない", () => {
  // [名前, 文, 答えを SQLite と比べるか (順のない LIMIT は、どの行を返すかが決まっていない)]
  const cases: readonly (readonly [string, string, boolean?])[] = [
    ["CROSS JOIN と書かれた結合がある", "SELECT u.id, m.role FROM member m CROSS JOIN usr u JOIN tenant t ON t.id = m.tenant_id WHERE u.id = m.user_id AND t.slug = 's3'"],
    ["2 表", "SELECT m.id FROM member m JOIN tenant t ON t.id = m.tenant_id WHERE t.slug = 's3'"],
    ["外部結合が連なりにある", `SELECT m.id, p.tier ${FROM} LEFT JOIN plan p ON p.tenant_id = t.id WHERE t.slug = 's3'`],
    ["左の表の列を引数に取る表関数", `SELECT m.id, j.value ${FROM}, json_each(u.meta, '$.tags') j WHERE t.slug = 's3'`],
    ["葉が導出表", `SELECT m.id, x.c FROM member m JOIN (SELECT tenant_id, count(*) c FROM plan GROUP BY tenant_id) x ON x.tenant_id = m.tenant_id JOIN tenant t ON t.id = m.tenant_id WHERE t.slug = 's3'`],
    ["束縛の外側の行を見る副問い合わせの中", `SELECT p.id, (SELECT count(*) ${FROM} WHERE t.slug = 's3' AND m.tenant_id = p.tenant_id) FROM plan p WHERE p.id < 5`],
    ["表の条件が誤りになりうる", `SELECT m.id ${FROM} WHERE t.slug = 's3' AND json_extract(u.meta, '$.tags[0]') >= 0`],
    ["結合の条件が誤りになりうる", "SELECT m.id FROM member m JOIN usr u ON u.id = m.user_id AND json_extract(u.meta, '$.tags[0]') >= 0 JOIN tenant t ON t.id = m.tenant_id WHERE t.slug = 's3'"],
    ["WHERE に乱数", `SELECT m.id ${FROM} WHERE t.slug = 's3' AND abs(random()) >= 0`],
    ["並べ替えのない LIMIT", `SELECT m.id ${FROM} WHERE t.slug = 's3' LIMIT 5`, false],
    ["後ろの表の条件が範囲だけ", `SELECT m.id ${FROM} WHERE t.id > 45`],
    ["先頭の表も索引で絞れる", `SELECT m.id ${FROM} WHERE m.role = 'r1' AND t.slug = 's3'`],
    ["等値で結ばれていない表がある", "SELECT m.id, u.id FROM member m JOIN usr u ON u.id < m.user_id JOIN tenant t ON t.id = m.tenant_id WHERE t.slug = 's3' AND m.id < 3"],
  ];
  for (const [name, sql, compare = true] of cases)
    it(name, async () => {
      const rule = await CostBed.of(members(200), two([1, 2, 3]));
      const written = await CostBed.of(members(200), two([1, 2, 3]), 1, WRITTEN);
      try {
        expect(await rule.explain(sql)).toEqual(await written.explain(sql));
        const got = await rule.measure(sql, "auto");
        const base = await written.measure(sql, "auto");
        expect([got.rows, got.trips, got.rpcs, got.methods]).toEqual([base.rows, base.trips, base.rpcs, base.methods]);
        if (compare) expect(sorted(got.outcome)).toEqual(sorted(rule.sqlite(sql, "auto")));
        else expect(text(got.outcome)).toEqual(text(base.outcome));
      } finally {
        rule.close();
        written.close();
      }
    }, 120_000);

  it("上の文のうち、条件を外した形は並べ直される (検査が計画の違いを見分けている)", async () => {
    const rule = await CostBed.of(members(200), two([1, 2, 3]));
    const written = await CostBed.of(members(200), two([1, 2, 3]), 1, WRITTEN);
    try {
      const sql = `SELECT m.id ${FROM} WHERE t.slug = 's3'`;
      expect(await rule.explain(sql)).not.toEqual(await written.explain(sql));
      expect(await rule.explain(sql)).toMatch(/IndexLookupJoin[\s\S]*IndexLookupJoin[\s\S]*sqlite_autoindex_tenant_1/);
    } finally {
      rule.close();
      written.close();
    }
  }, 120_000);
});

describe("並べ直すのは読む順だけ: 列の並びと名前、書き込む行は変わらない", () => {
  const schema = [
    "CREATE TABLE a (id INTEGER PRIMARY KEY, k INT, x TEXT)",
    "CREATE TABLE b (id INTEGER PRIMARY KEY, k INT, y TEXT)",
    "CREATE TABLE c (id INTEGER PRIMARY KEY, k INT, tag TEXT, z TEXT)",
    "CREATE INDEX c_tag ON c (tag)",
    ...batches("INSERT INTO a VALUES", 60, (i) => `(${i}, ${i % 20}, 'x${i}')`),
    ...batches("INSERT INTO b VALUES", 40, (i) => `(${i}, ${i % 20}, 'y${i}')`),
    ...batches("INSERT INTO c VALUES", 40, (i) => `(${i}, ${i % 20}, 't${i % 10}', 'z${i}')`),
  ];
  for (const sql of [
    "SELECT * FROM a JOIN b ON b.k = a.k JOIN c ON c.k = a.k WHERE c.tag = 't3'",
    "SELECT * FROM a JOIN b USING (k) JOIN c USING (k) WHERE c.tag = 't3'",
    "SELECT * FROM a NATURAL JOIN b JOIN c ON c.k = a.k WHERE c.tag = 't3'",
    "SELECT k, x, y, z, c.* FROM a JOIN b USING (k) JOIN c USING (k) WHERE tag = 't3'",
    "SELECT b.*, a.*, x, y, tag FROM a, b, c WHERE b.k = a.k AND c.k = a.k AND c.tag = 't3'",
  ])
    it(sql, async () => {
      const rule = await CostBed.of(schema, two([1, 2, 3]));
      const written = await CostBed.of(schema, two([1, 2, 3]), 1, WRITTEN);
      try {
        // 並べ直されている文であること。
        expect(await rule.explain(sql)).not.toEqual(await written.explain(sql));
        const got = await rule.cluster.run(rule.engine.run(sql));
        const want = rule.oracle.run(sql);
        expect(got.columns).toEqual(want.columns);
        expect(sorted(got)).toEqual(sorted(want));
      } finally {
        rule.close();
        written.close();
      }
    }, 120_000);

  it("INSERT … SELECT は、並べ直す前と同じ行に同じ番号を振り、読む行は減る", async () => {
    // 読んだ順に rowid を振るので、順は書いた順の結合のもの (先頭の表の主キーの順) のままにする (src/exec/dml.ts)。
    const one = `INSERT INTO log (v) SELECT u.email || '/' || m.id ${FROM} WHERE t.slug = 's3'`;
    const many = `INSERT INTO log (v) SELECT u.email || '/' || m.id ${FROM} WHERE t.slug IN ('s7', 's3')`;
    const read = "SELECT id, v FROM log ORDER BY id";
    const rule = await CostBed.of(members(200), two([1, 2, 3]));
    const written = await CostBed.of(members(200), two([1, 2, 3]), 1, WRITTEN);
    try {
      const costs: number[] = [];
      for (const bed of [rule, written]) {
        costs.push((await bed.measure(one, "auto")).rows);
        bed.oracle.run(one);
        // 1 つの組織なら、SQLite がどの表から読んでも会員の主キーの順になる。
        expect(text(await bed.cluster.run(bed.engine.run(read)))).toEqual(text(bed.oracle.run(read)));
        costs.push((await bed.measure(many, "auto")).rows);
      }
      expect(text(await rule.cluster.run(rule.engine.run(read)))).toEqual(text(await written.cluster.run(written.engine.run(read))));
      if (process.env.STATS) console.log("INSERT … SELECT: 読む行 [規則 × 2, 書いた順 × 2]", JSON.stringify(costs));
      expect(costs[0]).toBeLessThan(costs[2]! / 2);
      expect(costs[1]).toBeLessThan(costs[3]! / 2);
    } finally {
      rule.close();
      written.close();
    }
  }, 120_000);

  it("UPDATE … FROM と DELETE は、SQLite と同じ行を同じ値で書く", async () => {
    // 相手のどの行でも同じ値になる UPDATE … FROM。1 行に違う値の相手が複数当たるとき、どれを使うかは決めていない
    // (SQLite も決めていない)。計画が最後に出した相手を使うので、読み始める表が変われば、使う相手も変わりうる。
    const update = "UPDATE usr SET name = t.name FROM member m, plan p, tenant t WHERE m.user_id = usr.id AND p.tenant_id = m.tenant_id AND t.id = m.tenant_id AND t.slug = 's3'";
    const del = "DELETE FROM usr WHERE id IN (SELECT u.id FROM member m JOIN usr u ON u.id = m.user_id JOIN tenant t ON t.id = m.tenant_id WHERE t.slug = 's4')";
    const read = "SELECT id, name FROM usr ORDER BY id";
    const rule = await CostBed.of(members(200), two([1, 2, 3]));
    const written = await CostBed.of(members(200), two([1, 2, 3]), 1, WRITTEN);
    try {
      const costs: number[] = [];
      for (const bed of [rule, written]) {
        for (const sql of [update, del]) {
          costs.push((await bed.measure(sql, "auto")).rows);
          bed.oracle.run(sql);
        }
        expect(text(await bed.cluster.run(bed.engine.run(read)))).toEqual(text(bed.oracle.run(read)));
      }
      if (process.env.STATS) console.log("UPDATE … FROM / DELETE: 読む行 [規則 × 2, 書いた順 × 2]", JSON.stringify(costs));
      // UPDATE … FROM の相手も、DELETE の副問い合わせも、絞れる表から読む。
      expect(costs[0]).toBeLessThan(costs[2]! / 2);
      expect(costs[1]).toBeLessThan(costs[3]! / 2);
    } finally {
      rule.close();
      written.close();
    }
  }, 120_000);
});

describe("計画を 2 度評価する書換えと、参照ごとに評価する CTE は、並べ直した結合でも同じ行を見る", () => {
  // 並べ直しは行の集まりを変えず、射影と結合しか足さないので、「行が決まるか」の判定 (determined.ts、cte-rows.ts) は変わらない。
  // 決まらない計画 (順のない LIMIT) は、すぐ下の結合を並べ直さないうえ、1 度だけ評価される。
  for (const sql of [
    // 相関スカラー集約: 外側の結合を、鍵を取り出す側と値を結び付ける側の 2 度評価する。
    `SELECT m.id, (SELECT count(*) FROM plan p WHERE p.tenant_id = m.tenant_id) FROM member m JOIN usr u ON u.id = m.user_id JOIN tenant t ON t.id = m.tenant_id WHERE t.slug = 's3'`,
    `SELECT u.id, (SELECT max(m2.id) FROM member m2 WHERE m2.user_id = u.id) ${FROM} WHERE t.slug IN ('s3', 's5')`,
    // 行の決まる CTE を 2 度参照する (参照ごとに評価してよい)。
    `WITH x AS (SELECT m.id AS mid, u.id AS uid ${FROM} WHERE t.slug = 's3') SELECT a.mid, b.uid FROM x a JOIN x b ON b.mid = a.mid + 10`,
    `WITH x AS (SELECT m.id AS mid, u.id AS uid ${FROM} WHERE t.slug = 's3' ORDER BY m.id LIMIT 7) SELECT a.mid, b.uid FROM x a JOIN x b ON b.mid = a.mid + 10`,
    // 行の決まらない CTE (順のない LIMIT) を 2 度参照する: どの参照も同じ行を見る。
    `WITH x AS (SELECT m.id AS mid ${FROM} WHERE t.slug = 's3' LIMIT 7) SELECT count(*), (SELECT count(*) FROM x a JOIN x b ON b.mid = a.mid) FROM x`,
    // 副問い合わせの中の結合。
    `SELECT count(*) FROM usr WHERE id IN (SELECT u.id ${FROM} WHERE t.slug = 's3')`,
    `SELECT p.id FROM plan p WHERE EXISTS (SELECT 1 ${FROM} WHERE t.slug = 's3' AND t.id = p.tenant_id)`,
  ])
    it(sql, async () => {
      const bed = await CostBed.of(members(200), two([1, 2, 3]));
      try {
        expect(sorted((await bed.measure(sql, "auto")).outcome)).toEqual(sorted(bed.sqlite(sql, "auto")));
      } finally {
        bed.close();
      }
    }, 120_000);
});

describe("等値が多くの行に当たると、書いた順より多く読む: その上限", () => {
  // 等値は当たる行が少ないと見なして、その表から読み始める。当たる行が多いと、表を 1 度ずつ読む書いた順に比べて、索引の項目と
  // 行の両方を読み、相手を束ごとに引く分だけ損をする。表の統計がないので見分けられない。1 つの表の索引を選ぶときと同じ仮定である。
  // [名前, kind の種類, 文, 書いた順に対する 読む行・往復・RPC の倍率の上限]
  for (const [name, kinds, sql, rows, trips, rpcs] of [
    // いちばん悪い場合。どの組織も同じ kind で、組織を索引で全部読み、会員も利用者も全部引く。
    // 測った値 (行 / 往復 / RPC): 1,000 行で 2,600 / 7 / 13 (書いた順 1,600 / 5 / 7)、4,000 行で 10,429 / 16 / 39 (6,480 / 6 / 9)、
    // 16,000 行で 45,264 / 46 / 128 (26,504 / 21 / 27)。
    ["等値が全部の行に当たる", 1, `SELECT count(*) ${FROM} WHERE t.kind = 'k0' AND u.name LIKE 'user 1%'`, 1.8, 3, 5],
    // 半分の組織が当たる、4 表。読む行は減り、往復と RPC が増える。
    // 測った値: 1,000 行で 1,325 / 8 / 12 (書いた順 1,575 / 6 / 8)、4,000 行で 5,336 / 12 / 23 (6,442 / 8 / 11)。
    ["等値が半分の行に当たる (4 表)", 2, `SELECT count(*) ${FROM} JOIN plan p ON p.tenant_id = t.id WHERE t.kind = 'k0' AND u.name LIKE 'user 1%'`, 1, 1.6, 2.2],
  ] as const)
    it(`${name}: 読む行は書いた順の ${rows} 倍、往復は ${trips} 倍、RPC は ${rpcs} 倍まで`, async () => {
      const costs: Record<string, number[][]> = { rule: [], written: [] };
      for (const n of [1_000, 4_000])
        for (const mode of ["rule", "written"] as const) {
          const bed = await CostBed.of(members(n, kinds), two([1, 2, 3]), 1, mode === "written" ? WRITTEN : {});
          try {
            const got = await bed.measure(sql, "auto");
            expect(text(got.outcome), mode).toEqual(text(bed.sqlite(sql, "auto")));
            costs[mode]!.push([got.rows, got.trips, got.rpcs]);
          } finally {
            bed.close();
          }
        }
      if (process.env.STATS) console.log(name, JSON.stringify(costs));
      for (const i of [0, 1]) {
        const [rule, written] = [costs.rule![i]!, costs.written![i]!];
        // 並べ直されている (書いた順と同じ費用ではない)。
        expect(rule).not.toEqual(written);
        expect(rule[0]).toBeLessThanOrEqual(written[0]! * rows);
        expect(rule[1]).toBeLessThanOrEqual(written[1]! * trips);
        expect(rule[2]).toBeLessThanOrEqual(written[2]! * rpcs);
      }
    }, 120_000);
});

// ---- 乱数で作った 3〜5 表の結合を、SQLite と比べる ----

const TABLES = {
  p: { cols: ["id", "k", "tag", "v"], join: { P: "id", K: "k" }, narrow: ["id = 7", "id IN (3, 11, 40)", "tag = 'b'", "tag IN ('a', 'e')"], other: ["v > 20", "v IS NULL", "k <> 2", "id > 12", "tag LIKE 'a%'"] },
  c: { cols: ["id", "pid", "k", "tag", "v"], join: { P: "pid", C: "id", K: "k" }, narrow: ["id = 9", "pid = 4", "pid IN (2, 5, 33)", "tag = 'c'"], other: ["v < 30", "tag IS NOT NULL", "k = 1", "pid IS NOT NULL"] },
  d: { cols: ["id", "pid", "cid", "tag"], join: { P: "pid", C: "cid" }, narrow: ["id = 'd7'", "tag = 't12'", "cid = 6", "cid IN (1, 2, 70)"], other: ["tag IS NULL", "pid > 10", "id LIKE 'd1%'"] },
  e: { cols: ["pid", "k", "v"], join: { P: "pid", K: "k" }, narrow: ["pid = 5", "pid = 3 AND k = 1", "pid IN (1, 8)"], other: ["v % 2 = 0", "k > 1"] },
  z: { cols: ["id", "pid", "tag"], join: { P: "pid" }, narrow: ["id = 2", "pid = 4"], other: ["tag IS NULL", "pid > 3"] },
} as const;
type TableName = keyof typeof TABLES;
const NAMES = Object.keys(TABLES) as TableName[];

/** 親 30 行、子 80 行 (親のない子と NULL の鍵を含む 1 対多)。z は、奇数の seed では空。 */
function joinData(seed: number): string[] {
  const d = new Draws(new SeededRng(seed * 7919));
  const tag = () => (d.maybe(15) ? "NULL" : `'${d.pick(["a", "b", "c", "d", "e"])}'`);
  const parent = () => (d.maybe(10) ? "NULL" : String(d.int(36)));
  return [
    "CREATE TABLE p (id INTEGER PRIMARY KEY, k INT, tag TEXT, v INT)",
    "CREATE INDEX p_tag ON p (tag)",
    "CREATE TABLE c (id INTEGER PRIMARY KEY, pid INT, k INT, tag TEXT, v INT)",
    "CREATE INDEX c_pid ON c (pid)",
    "CREATE INDEX c_tag ON c (tag)",
    "CREATE TABLE d (id TEXT PRIMARY KEY, pid INT, cid INT, tag TEXT)",
    "CREATE INDEX d_cid ON d (cid)",
    "CREATE UNIQUE INDEX d_tag ON d (tag)",
    "CREATE TABLE e (pid INT, k INT, v INT, PRIMARY KEY (pid, k)) WITHOUT ROWID",
    "CREATE TABLE z (id INTEGER PRIMARY KEY, pid INT, tag TEXT)",
    ...batches("INSERT INTO p VALUES", 30, (i) => `(${i}, ${d.int(4)}, ${tag()}, ${d.maybe(10) ? "NULL" : d.int(50)})`),
    ...batches("INSERT INTO c VALUES", 80, (i) => `(${i}, ${parent()}, ${d.int(4)}, ${tag()}, ${d.int(50)})`),
    ...batches("INSERT INTO d VALUES", 60, (i) => `('d${i}', ${parent()}, ${d.maybe(10) ? "NULL" : d.int(90)}, ${d.maybe(20) ? "NULL" : `'t${i}'`})`),
    ...batches("INSERT INTO e VALUES", 60, (i) => `(${Math.floor(i / 3)}, ${i % 3}, ${d.int(50)})`),
    ...(seed % 2 === 0 ? batches("INSERT INTO z VALUES", 12, (i) => `(${i}, ${parent()}, ${tag()})`) : []),
  ];
}

function joinStatement(d: Draws): string {
  const n = 3 + d.int(3);
  const tables: TableName[] = [];
  const from: string[] = [];
  const where: string[] = [];
  const comma = d.maybe(12);
  // 2 番目の表を USING か NATURAL で結ぶと、同じ名前の列が 1 つに重なる。
  let merged: string | null = null;
  let usedK = false;
  for (let i = 0; i < n; i++) {
    const name = d.pick(NAMES);
    const alias = `t${i}`;
    if (i === 0) {
      tables.push(name);
      from.push(`${name} ${alias}`);
      continue;
    }
    const k = d.int(i);
    const other = TABLES[tables[k]!];
    const mine = TABLES[name];
    // k は値が 4 種類しかないので、k で結ぶのは 1 つの文に 1 度まで (何度も結ぶと、行が数万に膨らむ)。
    const columns = (t: (typeof TABLES)[TableName]): Record<string, string> => t.join;
    const domain = d.pick(Object.keys(columns(mine)).filter((x) => x in other.join && !(x === "K" && usedK)));
    usedK ||= domain === "K";
    const on = `${alias}.${columns(mine)[domain]} = t${k}.${columns(other)[domain]}`;
    tables.push(name);
    if (comma) {
      from.push(`, ${name} ${alias}`);
      where.push(on);
    } else if (i === 1 && d.maybe(15) && "pid" in Object.fromEntries(mine.cols.map((c) => [c, 1])) && (TABLES[tables[0]!].cols as readonly string[]).includes("pid")) {
      from.push(`JOIN ${name} ${alias} USING (pid)`);
      merged = "pid";
    } else if (i === 1 && d.maybe(5)) {
      from.push(`NATURAL JOIN ${name} ${alias}`);
    } else if (i === n - 1 && d.maybe(8)) {
      from.push(`LEFT JOIN ${name} ${alias} ON ${on}`);
    } else if (d.maybe(4)) {
      from.push(`CROSS JOIN ${name} ${alias} ON ${on}`);
    } else {
      from.push(`JOIN ${name} ${alias} ON ${on}${d.maybe(15) ? ` AND ${alias}.${d.pick(mine.other)}` : ""}`);
    }
  }
  const cond = (i: number, c: string) => c.replace(/\b(id|pid|cid|k|tag|v)\b/g, `t${i}.$1`);
  // 絞れる条件は、たいてい後ろの表に置く。先頭の表は、条件なし・絞れない条件・絞れる条件のどれか。
  const first = d.int(100);
  if (first >= 85) where.push(cond(0, d.pick(TABLES[tables[0]!].narrow)));
  else if (first >= 50) where.push(cond(0, d.pick(TABLES[tables[0]!].other)));
  for (let i = 1; i < n; i++) {
    if (d.maybe(i === n - 1 ? 70 : 25)) where.push(cond(i, d.pick(TABLES[tables[i]!].narrow)));
    else if (d.maybe(15)) where.push(cond(i, d.pick(TABLES[tables[i]!].other)));
  }
  const column = () => {
    const i = d.int(n);
    return `t${i}.${d.pick(TABLES[tables[i]!].cols)}`;
  };
  const shape = d.int(100);
  let select: string;
  let tail = "";
  if (shape < 25) select = "*";
  else if (shape < 35) select = `t${d.int(n)}.*, ${column()}`;
  else if (shape < 45) select = `count(*), count(${column()}), min(${column()})`;
  else {
    const cols = Array.from({ length: 2 + d.int(3) }, column);
    // USING で重ねた列を、表の名前なしで読む。ほかの表に同じ名前の列があると、どれを指すか決まらないので書かない。
    if (merged && tables.slice(2).every((t) => !(TABLES[t].cols as readonly string[]).includes(merged!)) && d.maybe(60)) cols.push(merged);
    select = cols.join(", ");
    if (d.maybe(30)) tail = ` ORDER BY ${cols.map((_, i) => i + 1).join(", ")} LIMIT ${1 + d.int(8)}`;
  }
  return `SELECT ${select} FROM ${from.join(" ")}${where.length ? ` WHERE ${where.join(" AND ")}` : ""}${tail}`;
}

/** seed の文を流し、SQLite と違う文と、並べ直された文の数を返す。 */
async function compareJoins(seed: number, statements: number, options: SqlEngineOptions = {}) {
  const spans = two([1, 2, 3, 4]);
  const bed = await CostBed.of(joinData(seed), spans, seed, options);
  const written = await CostBed.of(joinData(seed), spans, seed, WRITTEN);
  const wrong: string[] = [];
  let reordered = 0;
  try {
    const d = new Draws(new SeededRng(seed));
    for (let i = 0; i < statements; i++) {
      const sql = joinStatement(d);
      if ((await bed.explain(sql)) !== (await written.explain(sql))) reordered++;
      let want: { columns: readonly string[]; rows: SqlValue[][] };
      try {
        want = bed.oracle.run(sql);
      } catch (e) {
        // 生成器は、SQLite が断る文を作らない。
        throw new Error(`${sql}\n  SQLite: ${(e as Error).message}`);
      }
      let got: { columns: readonly string[]; rows: SqlValue[][] } | { error: string };
      try {
        got = await bed.cluster.run(bed.engine.run(sql));
      } catch (e) {
        got = { error: (e as Error).message };
      }
      const same = !("error" in got) && JSON.stringify(got.columns) === JSON.stringify(want.columns) && JSON.stringify(sorted(got)) === JSON.stringify(sorted(want));
      if (!same) wrong.push(`${sql}\n  D∞: ${"error" in got ? got.error : `${got.columns.join(",")} / ${sorted(got).slice(0, 4).join("  ")} (${got.rows.length} 行)`}\n  SQLite: ${want.columns.join(",")} / ${sorted(want).slice(0, 4).join("  ")} (${want.rows.length} 行)`);
    }
  } finally {
    bed.close();
    written.close();
  }
  return { wrong, reordered };
}

describe("乱数で作った 3〜5 表の結合の答えと列は、SQLite と同じ", () => {
  const STATEMENTS = Number(process.env.JOIN_START_STATEMENTS ?? 120);
  for (const seed of SEEDS)
    it(`seed ${seed}`, async () => {
      const { wrong, reordered } = await compareJoins(seed, STATEMENTS);
      if (process.env.STATS) console.log(`seed ${seed}: 並べ直された文 ${reordered} / ${STATEMENTS}`);
      expect(wrong.join("\n\n")).toBe("");
      // 生成器が、規則の当たる文を作っていること。
      expect(reordered).toBeGreaterThanOrEqual(STATEMENTS / 20);
    }, 240_000);

  it("並べ直した結合の列を元の並びに戻さない変異を、見つける", async () => {
    const { wrong, reordered } = await compareJoins(1, 120, { joinStart: "unmapped" });
    expect(reordered).toBeGreaterThan(0);
    expect(wrong.length).toBeGreaterThan(0);
  }, 240_000);
});
