// 規則 2 オラクル (I6): 相関副問い合わせは、文のどこに書かれても、内側の表の大きさに依らず要る行だけを索引で引く。
//
// WHERE の最上位の EXISTS / IN は準結合に直る (test/semi-join-index-lookup.test.ts)。SELECT の列・CASE・OR・ORDER BY の
// 中のものや、LIMIT を持つスカラー副問い合わせは、外側の行ごとの評価に残る。その評価が毎回、内側の表を全部読んでいた。
// 本番 Shadow の `SELECT CASE WHEN EXISTS (...) OR EXISTS (...) THEN 1 ELSE 0 END FROM requests WHERE display_id = ?` は、
// 1 行の答えのために章の断片を全部読み、毎回 2 秒の期限を超えた。
// - 読む行は内側の表の大きさに比例しない
// - 答えは、NULL・照合順序・親和性・結合・未確定の書込があっても SqliteOracle と一致する

import { describe, expect, it } from "vitest";
import { KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX } from "../src/codec/key";
import type { KeySpan } from "../src/contracts/phase1";
import { ConflictError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { compareBytes } from "../src/value";
import { SqliteOracle, compareStrictResults } from "./oracle/sqlite-oracle";
import { InMemTxnClient, buildRandomRegionSpans } from "./sim/inmem-txn";
import { spansFromCuts } from "./sim/region-cuts";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";
import { SeededRng } from "./sim/virtual-runtime";

const LAYOUTS = {
  "1R": undefined,
  "d/g/u 分離": [Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX), Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX)],
};
const REQUESTS = 300;

async function setup(cuts: Uint8Array[] | undefined) {
  const probe = new StorageProbe();
  const c = new SimCluster<V2CoprocessorPlan>({
    seed: 11,
    ...(cuts ? { regionSpans: spansFromCuts(cuts) } : { regions: 1 }),
    coprocessorRunner: runV2Coprocessor,
    storageProbe: probe,
  });
  const engine = new SqlEngine(c.client);
  const oracle = new SqliteOracle();
  const exec = async (sql: string) => {
    oracle.run(sql);
    await engine.run(sql);
  };
  await exec("CREATE TABLE req (display_id TEXT NOT NULL PRIMARY KEY, owner_id TEXT NOT NULL, note TEXT)");
  await exec("CREATE TABLE chk (r TEXT NOT NULL, c TEXT NOT NULL, i INTEGER NOT NULL, body TEXT, PRIMARY KEY (r, c, i))");
  await exec("CREATE TABLE ev (id INTEGER PRIMARY KEY, r TEXT, at INTEGER, body TEXT)");
  await exec("CREATE INDEX ev_r_at ON ev (r, at)");
  await exec("CREATE TABLE lbl (id INTEGER PRIMARY KEY, name TEXT)");
  const insert = async (table: string, n: number, row: (k: number) => string) => {
    for (let at = 0; at < n; at += 500)
      await exec(`INSERT INTO ${table} VALUES ${Array.from({ length: Math.min(500, n - at) }, (_, k) => row(at + k)).join(", ")}`);
  };
  await insert("req", REQUESTS, (k) => `('r${k}', 'o${k % 5}', NULL)`);
  await insert("chk", REQUESTS * 5, (k) => `('r${Math.floor(k / 5)}', 'c', ${k % 5}, '${k % 5 === 3 ? "<ref>" : "text"}')`);
  await insert("ev", REQUESTS * 5, (k) => `(${k + 1}, 'r${k % REQUESTS}', ${(k * 7) % 100}, 'b${k}')`);
  await insert("lbl", REQUESTS * 5, (k) => `(${k + 1}, 'l${k}')`);
  return { probe, c, engine, oracle, close: () => (oracle.close(), c.close()) };
}

const rowsRead = (probe: StorageProbe) => probe.accesses.reduce((n, a) => n + a.rows.length, 0);

describe("相関副問い合わせは要る行だけを読む", () => {
  const CHK = "SELECT 1 FROM chk WHERE chk.r = req.display_id";
  const EV = "FROM ev WHERE ev.r = req.display_id";
  const one = "FROM req WHERE req.display_id = 'r7'";
  const shapes = [
    // 本番 Shadow の hasReferenceEntryMarkup の形。
    `SELECT CASE WHEN EXISTS (${CHK} AND lower(chk.body) LIKE lower('%<ref>%')) OR EXISTS (SELECT 1 ${EV} AND lower(ev.body) LIKE '%zzz%') THEN 1 ELSE 0 END AS found ${one} AND owner_id = 'o2'`,
    `SELECT EXISTS (${CHK}) ${one}`,
    `SELECT NOT EXISTS (${CHK} AND chk.body = 'none') ${one}`,
    `SELECT display_id ${one} AND (owner_id = 'zz' OR EXISTS (${CHK} AND chk.i > 3))`,
    `SELECT display_id FROM req WHERE display_id IN ('r7', 'r8') ORDER BY EXISTS (SELECT 1 ${EV} AND ev.at > 90), display_id`,
    `SELECT (SELECT body ${EV} ORDER BY at DESC, id LIMIT 1) ${one}`,
    `SELECT (SELECT sum(at) ${EV}) ${one}`,
    `SELECT (SELECT count(*) ${EV}) ${one}`,
    `SELECT 'c' IN (SELECT chk.c FROM chk WHERE chk.r = req.display_id) ${one}`,
    // 内側が結合。相関の条件が結合のどちらの側にあっても、結合条件に書かれていても同じ。
    `SELECT EXISTS (SELECT 1 FROM ev JOIN lbl ON lbl.id = ev.id WHERE ev.r = req.display_id AND lbl.name = 'l7') ${one}`,
    `SELECT (SELECT max(lbl.name) FROM lbl JOIN ev ON lbl.id = ev.id WHERE ev.r = req.display_id) ${one}`,
    `SELECT (SELECT group_concat(lbl.name) FROM ev LEFT JOIN lbl ON lbl.id = ev.id WHERE ev.r = req.display_id AND ev.at = 7) ${one}`,
    `SELECT EXISTS (SELECT 1 FROM lbl JOIN ev ON lbl.id = ev.id AND ev.r = req.display_id) ${one}`,
    // JSON の集約。後ろの形は Drizzle の関係問い合わせ (2 段の with、どちらにも orderBy と limit)。
    `SELECT (SELECT json_group_array(json_array(id, body) ORDER BY at, id) ${EV}) ${one}`,
    `SELECT display_id, (SELECT coalesce(json_group_array(json_array(x.id, x.body, x.data)), json_array()) AS data FROM (SELECT id, body, (SELECT coalesce(json_group_array(json_array(y.name)), json_array()) FROM (SELECT * FROM lbl WHERE lbl.id = ev.id ORDER BY lbl.name DESC LIMIT 2) y) AS data ${EV} ORDER BY at DESC, id LIMIT 3) x) AS evs ${one} LIMIT 1`,
    // 2 段の相関。
    `SELECT EXISTS (${CHK} AND EXISTS (SELECT 1 ${EV} AND ev.at > chk.i)) ${one}`,
    `UPDATE req SET note = (SELECT body ${EV} ORDER BY id LIMIT 1) WHERE display_id = 'r7' RETURNING note`,
  ];
  for (const [layout, cuts] of Object.entries(LAYOUTS))
    it(layout, async () => {
      const s = await setup(cuts);
      try {
        const over: string[] = [];
        for (const sql of shapes) {
          s.probe.reset();
          const got = await s.engine.run(sql);
          const n = rowsRead(s.probe);
          expect(compareStrictResults(s.oracle.run(sql), got), sql).toMatchObject({ ok: true });
          if (n > 60) over.push(`${n} 行: ${sql}`);
        }
        expect(over).toEqual([]);
      } finally {
        s.close();
      }
    });
});

describe("相関 EXISTS は、当たる行が多くても 1 行で止まる", () => {
  for (const [name, inner] of [
    ["列の足りる索引", "SELECT 1 FROM i WHERE i.k = o.k"],
    ["本体を引く索引", "SELECT 1 FROM i WHERE i.k = o.k AND i.b <> 'x'"],
  ] as const)
    it(name, async () => {
      const probe = new StorageProbe();
      const c = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions: 1, coprocessorRunner: runV2Coprocessor, storageProbe: probe });
      try {
        const e = new SqlEngine(c.client);
        await e.run("CREATE TABLE o (id INTEGER PRIMARY KEY, k INTEGER)");
        await e.run("CREATE TABLE i (id INTEGER PRIMARY KEY, k INTEGER, b TEXT)");
        await e.run("CREATE INDEX i_k ON i (k)");
        await e.run("INSERT INTO o VALUES (1, 1)");
        for (let at = 0; at < 6_000; at += 500)
          await e.run(`INSERT INTO i VALUES ${Array.from({ length: 500 }, (_, n) => `(${at + n}, 1, 'b')`).join(", ")}`);
        probe.reset();
        c.resetRpcStats();
        const res = await e.run(`SELECT EXISTS (${inner}) FROM o WHERE id = 1`);
        expect(res.rows).toEqual([[{ tag: "int", value: 1n }]]);
        // 読むのは、束ねて届く索引の 1,024 件ずつの先読み 2 回までと、本体の最初の窓だけ。当たる 6,000 行には比例しない。
        expect(rowsRead(probe)).toBeLessThanOrEqual(2_200);
        expect([...c.regionRpcCounts.values()].reduce((a, b) => a + b, 0)).toBeLessThanOrEqual(4);
      } finally {
        c.close();
      }
    });
});

describe("内側が定数の条件で数行に決まっているなら、当たりの多い索引より、そちらを読む", () => {
  const INNER = "SELECT 1 FROM i WHERE i.id IN (499, 500) AND i.b = 'z' AND i.k = o.k";
  for (const [sql, want] of [
    [`SELECT EXISTS (${INNER}) FROM o WHERE id = 1`, [[{ tag: "int", value: 0n }]]],
    [`SELECT (SELECT count(*) FROM i WHERE i.id IN (499, 500) AND i.k = o.k) FROM o WHERE id = 1`, [[{ tag: "int", value: 2n }]]],
    [`SELECT id FROM o WHERE id = 1 AND EXISTS (${INNER})`, []],
    ["SELECT i.id FROM o JOIN i ON i.k = o.k WHERE o.id = 1 AND i.id IN (499, 500) AND i.b = 'z'", []],
    // 一意に決まる引き方ができるなら、定数の条件より 1 行の点読みがよい。
    ["SELECT EXISTS (SELECT 1 FROM i WHERE i.u IN (497, 498, 499, 500) AND i.id = o.k) FROM o WHERE id = 1", [[{ tag: "int", value: 0n }]]],
  ] as const)
    it(sql, async () => {
      const probe = new StorageProbe();
      const c = new SimCluster<V2CoprocessorPlan>({ seed: 1, regions: 1, coprocessorRunner: runV2Coprocessor, storageProbe: probe });
      try {
        const e = new SqlEngine(c.client);
        await e.run("CREATE TABLE o (id INTEGER PRIMARY KEY, k INTEGER)");
        await e.run("CREATE TABLE i (id INTEGER PRIMARY KEY, k INTEGER, b TEXT, u INTEGER UNIQUE)");
        await e.run("CREATE INDEX i_k ON i (k)");
        await e.run("INSERT INTO o VALUES (1, 1)");
        await e.run(`INSERT INTO i VALUES ${Array.from({ length: 500 }, (_, n) => `(${n + 1}, 1, 'x', ${n + 1})`).join(", ")}`);
        probe.reset();
        expect((await e.run(sql)).rows).toEqual(want);
        expect(rowsRead(probe)).toBeLessThanOrEqual(5);
      } finally {
        c.close();
      }
    });
});

describe("行ごとの索引引きと、並行する書込", () => {
  const NOT_THERE = "SELECT EXISTS (SELECT 1 FROM ev WHERE ev.r = req.display_id AND ev.at = 1000) FROM req WHERE display_id = 'r7'";
  for (const [other, conflicts] of [
    ["INSERT INTO ev VALUES (90001, 'r8', 1000, 'x')", false],
    // 無いことを確かめた行が、確定の前に作られた。
    ["INSERT INTO ev VALUES (90002, 'r7', 1000, 'x')", true],
  ] as const)
    it(`並行する「${other}」とは${conflicts ? "競合する" : "競合しない"}`, async () => {
      const s = await setup(LAYOUTS["d/g/u 分離"]);
      try {
        const t1 = new SqlEngine(s.c.newClient());
        await t1.begin();
        expect((await t1.run(NOT_THERE)).rows).toHaveLength(1);
        await t1.run("UPDATE req SET note = 'checked' WHERE display_id = 'r7'");
        await new SqlEngine(s.c.newClient()).run(other);
        if (conflicts) await expect(t1.commit()).rejects.toThrow(ConflictError);
        else await t1.commit();
      } finally {
        s.close();
      }
    });
});

describe("行ごとの索引引きは SQLite と一致する", () => {
  const SHAPES = 80;
  for (const seed of [1, 2, 3, 4])
    it(`seed ${seed}`, async () => {
      const rng = new SeededRng(seed);
      const pick = <T,>(xs: readonly T[]): T => xs[rng.nextUint32() % xs.length]!;
      const client = new InMemTxnClient({ regionSpans: buildRandomRegionSpans(seed, 4), maxBatchRows: 3 });
      const engine = new SqlEngine(client);
      const oracle = new SqliteOracle();
      const both = async (sql: string) => {
        const want = oracle.run(sql);
        const got = await engine.run(sql);
        const cmp = compareStrictResults(want, got);
        if (!cmp.ok) throw new Error(`${sql}\n${(await engine.explain(sql)).physical}\n${cmp.diff}`);
      };
      const text = () => pick(["NULL", "'a'", "'A'", "'b'", "'B'", "'1'", "'01'", "'a '"]);
      const int = () => pick(["NULL", "0", "1", "2", "3", "4", "5"]);
      const row = () => `${int()}, ${text()}, ${text()}, ${pick([int(), text(), "1.0", "2.5"])}, ${int()}`;
      let nextId = 1;
      const rows = (n: number) => Array.from({ length: n }, () => `(${nextId++}, ${row()})`).join(", ");
      try {
        const cols = "id INTEGER PRIMARY KEY, k INTEGER, t TEXT, tn TEXT COLLATE NOCASE, v, x INTEGER";
        for (const t of ["o", "i", "j"]) await both(`CREATE TABLE ${t} (${cols})`);
        for (const t of ["i", "j"]) {
          await both(`CREATE INDEX ${t}_k_t ON ${t} (k, t)`);
          await both(`CREATE INDEX ${t}_t ON ${t} (t DESC)`);
          await both(`CREATE INDEX ${t}_tn ON ${t} (tn)`);
          await both(`CREATE INDEX ${t}_v ON ${t} (v)`);
          await both(`CREATE INDEX ${t}_part ON ${t} (k) WHERE x = 1`);
        }
        await both(`INSERT INTO o VALUES ${rows(16)}`);
        nextId = 1;
        await both(`INSERT INTO i VALUES ${rows(24)}`);
        nextId = 1;
        await both(`INSERT INTO j VALUES ${rows(12)}`);
        nextId = 25;
        // 内側を読み切る走査は、表か、列の足りる索引のどれか。
        const whole: KeySpan[] = [];
        for (const c of ["*", "k", "t", "tn", "v"]) {
          await engine.run(`SELECT ${c} FROM i`);
          whole.push(...client.getLastReadSpans());
        }
        const readsWholeInner = () =>
          whole.some((w) =>
            client.getLastReadSpans().some((r) => compareBytes(r.startKey, w.startKey) <= 0 && compareBytes(r.endKey, w.endKey) >= 0),
          );
        let lookups = 0;
        for (let n = 0; n < SHAPES; n++) {
          // 後の半分は取引の中で、未確定の書込を重ねながら比べる。
          const inTxn = n >= SHAPES / 2;
          if (n === SHAPES / 2) await both("BEGIN");
          if (n % 8 === 7) await both(`INSERT INTO i VALUES ${rows(2)}`);
          if (n % 10 === 9) await both(`DELETE FROM i WHERE id = ${1 + (rng.nextUint32() % 24)}`);
          const key = (a: string) =>
            pick([`${a}.k = o.k`, `${a}.t = o.t`, `${a}.tn = o.tn`, `${a}.t = o.tn`, `o.tn = ${a}.t`, `${a}.id = o.k`, `${a}.v = o.v`, `${a}.k = o.v`,
              `${a}.v = o.k`, `${a}.t = o.k`, `${a}.k = o.t`, `${a}.k = o.k AND ${a}.t = o.t`, `${a}.k = o.k + 1`, `${a}.t = o.t COLLATE NOCASE`, `${a}.tn = upper(o.t)`, `${a}.k IS o.k`, `o.x = ${a}.k AND ${a}.x = 1`]);
          const extra = pick(["", "", " AND i.x = 1", " AND i.x > 1", " AND i.x < o.id", " AND i.v IS NOT o.v", " AND i.t = 'a'", " AND i.k = 2",
            " AND EXISTS (SELECT 1 FROM j WHERE j.k = i.k AND j.x = o.x)", " AND i.x IN (SELECT j.x FROM j WHERE j.t = o.t)"]);
          const from = pick([
            `i WHERE ${key("i")}${extra}`,
            `i WHERE ${key("i")}${extra}`,
            `i JOIN j ON j.k = i.k WHERE ${key("i")}${extra}`,
            `j JOIN i ON j.id = i.x WHERE ${key("i")}${extra} AND ${key("j")}`,
            `i LEFT JOIN j ON j.k = i.x AND ${key("j")} WHERE ${key("i")}${extra}`,
            `j LEFT JOIN i ON i.k = j.k WHERE ${key("i")}${extra}`,
            `i JOIN j ON j.k = i.x AND ${key("i")} WHERE j.x > 0`,
            `(SELECT id, k, t, tn, v, x FROM i WHERE x > 0) i WHERE ${key("i")}${extra}`,
          ]);
          // 値が行の順に依らない形だけを比べる。
          const sub = pick([
            `EXISTS (SELECT 1 FROM ${from})`,
            `NOT EXISTS (SELECT 1 FROM ${from})`,
            `o.x IN (SELECT i.x FROM ${from})`,
            `o.x NOT IN (SELECT i.x FROM ${from})`,
            `(SELECT count(*) FROM ${from})`,
            `(SELECT sum(i.x) FROM ${from})`,
            `(SELECT max(i.id) FROM ${from})`,
            `(SELECT i.id FROM ${from} ORDER BY i.id DESC LIMIT 1)`,
            // DISTINCT は比べない。手元の SQLite (3.51 系) は、相関の `i.v = o.k` で 1, '1', '01' を別の値として重ねて数える誤りがある。
            `(SELECT total(i.x) FROM ${from})`,
          ]);
          const bound = pick(["o.id IN (2, 5, 9)", "o.id BETWEEN 3 AND 12", "o.id = 4", "o.id > 0"]);
          const sql = pick([
            `SELECT o.id, ${sub} FROM o WHERE ${bound} ORDER BY o.id`,
            `SELECT o.id, CASE WHEN o.x = 1 OR ${sub} THEN 'y' ELSE 'n' END FROM o WHERE ${bound} ORDER BY o.id`,
            `SELECT o.id FROM o WHERE ${bound} AND (o.x = 1 OR ${sub}) ORDER BY o.id`,
            `SELECT o.id FROM o WHERE ${bound} ORDER BY ${sub}, o.id`,
            `SELECT count(*), sum(${sub}) FROM o WHERE ${bound} GROUP BY o.id ORDER BY o.id`,
          ]);
          await both(sql);
          // 取引の中では、読んだ範囲が文をまたいで積み重なるので数えない。
          if (!inTxn && !readsWholeInner()) lookups++;
          if (n % 7 === 6) {
            await both(`UPDATE o SET x = ${sub} WHERE ${bound}`);
            await both("SELECT * FROM o ORDER BY id");
          }
        }
        await both("COMMIT");
        await both("SELECT * FROM o ORDER BY id");
        // 索引で引く計画を実際に通っていることを確かめる。直す前は、内側を読まずに済む形だけの 7〜13 件だった。
        expect(lookups).toBeGreaterThanOrEqual(18);
      } finally {
        oracle.close();
      }
    });
});
