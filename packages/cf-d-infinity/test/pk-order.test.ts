// 主キーの順に読む (規則 2 オラクル、I6)。乱択の検査は test/cost-oracle.test.ts と test/tie-order.test.ts。
//
// 行は `d | 表 | slot | 主キー` に並ぶ。新しい表の slot は 256 個で、1 つの slot の中は主キーの順なので、
// - 主キーの範囲は、同じ範囲を slot の数だけ並べた区間を読む (当たる行だけを読む)
// - 主キーの順の上位 n 件と max / min は、Region の中で slot ごとに頭出しして併合する (slot の数 + n 行ほどを読む)
// どちらも読む行が表の大きさに依らない。読取集合には、答えを決めた範囲だけが入る。

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { MAX_HASH_SLOTS } from "../src/codec/key";
import { ConflictError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { sleep } from "../src/runtime";
import { bindSingleStatement } from "../src/sql/binder";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { SqliteOracle, compareStrictResults } from "./oracle/sqlite-oracle";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";
import { inserts } from "./cost/fixture";

const ROWS = 3_000;
/** 小さい表の行数。 */
const FEW = 40;
/** p: id は 10 おき (10, 20, …) と 5。m: 複合の主キー。old: slot が 65,536 個の、前の版の配置の表。 */
const DDL = [
  "CREATE TABLE marks (id INTEGER PRIMARY KEY)",
  "CREATE TABLE p (id INTEGER PRIMARY KEY, name TEXT, g INT)",
  "CREATE TABLE m (owner INT, seq INT, v TEXT, PRIMARY KEY (owner, seq)) WITHOUT ROWID",
  "CREATE TABLE old (id INTEGER PRIMARY KEY, name TEXT)",
  "CREATE TABLE few (id INTEGER PRIMARY KEY, name TEXT)",
];
const LOAD = [
  ...inserts("p", ROWS, (i) => `(${i * 10}, 'n${i}', ${i % 7})`),
  // abs(g) が誤りになる行。主キーはいちばん小さい。
  "INSERT INTO p VALUES (5, 'min', -9223372036854775808)",
  ...inserts("m", ROWS, (i) => `(${i % 10}, ${i * 10}, 'v${i}')`),
  ...inserts("old", 600, (i) => `(${i * 10}, 'n${i}')`),
  ...inserts("few", FEW, (i) => `(${i * 10}, 'n${i}')`),
];

async function bed(regions: 1 | 8) {
  const probe = new StorageProbe();
  const c = new SimCluster<V2CoprocessorPlan>({ seed: 11, regions, splitTables: [1, 2, 3, 4, 5], coprocessorRunner: runV2Coprocessor, storageProbe: probe });
  const engine = new SqlEngine(c.client);
  const oracle = new SqliteOracle();
  for (const ddl of DDL) {
    oracle.db.exec(ddl);
    const stmt = bindSingleStatement(ddl, await c.client.getCatalog());
    if (stmt.kind !== "ddl" || stmt.mutation.kind !== "create_table") throw Error("not CREATE TABLE");
    await c.client.executeDdl(ddl.includes("TABLE old") ? { ...stmt.mutation, hashSlots: MAX_HASH_SLOTS } : stmt.mutation);
  }
  for (const sql of LOAD) {
    oracle.db.exec(sql);
    await engine.run(sql);
  }
  /** 答えを SQLite と比べ、Region の SQLite から読んだ行と RPC を返す。 */
  const cost = async (sql: string) => {
    probe.reset();
    c.resetRpcStats();
    const got = await c.run(engine.run(sql));
    const cmp = compareStrictResults(oracle.run(sql), got, { sortMode: /ORDER BY/i.test(sql) ? "nosort" : "rowsort" });
    expect(cmp, `${sql}\n${cmp.diff ?? ""}`).toMatchObject({ ok: true });
    return {
      rows: probe.accesses.reduce((n, a) => n + a.rows.length, 0),
      // Region の SQLite に投げた文の数。頭出し 1 回が 1 文。
      queries: probe.accesses.length,
      rpcs: [...c.regionRpcCounts.entries()].filter(([m]) => m !== "probe").reduce((n, [, k]) => n + k, 0),
      plan: (await engine.explain(sql)).physical,
    };
  };
  /** 取引で read を読んでから別の表に書き、別の接続が other を確定する。read が決めた範囲に other が掛かれば、確定は競合になる。 */
  const conflicts = async (read: string, other: string): Promise<boolean> => {
    const t = new SqlEngine(c.newClient());
    await c.run(t.begin());
    await c.run(t.run(read));
    await c.run(t.run("INSERT INTO marks VALUES (NULL)"));
    await c.run(new SqlEngine(c.newClient()).run(other));
    // Region の時計は少しずつずれている。other の確定の時刻が、この取引の確定の時刻より必ず前になるまで待つ
    // (後になれば、この取引が先に起きたことになり、競合しなくても直列である)。
    await c.run(sleep(c.rt, 200));
    try {
      await c.run(t.commit());
      return false;
    } catch (e) {
      if (e instanceof ConflictError) return true;
      throw e;
    } finally {
      // 次の検査のために、other を元に戻す。
      const undo = /^INSERT INTO (\w+) VALUES \((\d+)(?:, (\d+))?/.exec(other);
      if (undo) await c.run(engine.run(undo[1] === "m" ? `DELETE FROM m WHERE owner = ${undo[2]} AND seq = ${undo[3]}` : `DELETE FROM ${undo[1]} WHERE id = ${undo[2]}`));
    }
  };
  return { c, engine, cost, conflicts, close: () => (oracle.close(), c.close()) };
}

for (const regions of [1, 8] as const) {
  describe(`主キーの順に読む: Region ${regions}`, () => {
    let b: Awaited<ReturnType<typeof bed>>;
    beforeAll(async () => {
      b = await bed(regions);
    });
    afterAll(() => b.close());

    // [文, 読む行の上限 (Region 1), 読む行の上限 (Region 8)]。表は 3,000 行。
    // 併合は slot ごとに 1 行を頭出しするので、256 行ほどが下限になる。Region が 8 つなら、それぞれが自分の上位 n 件を返す。
    const cases: [string, number, number][] = [
      ["SELECT name FROM p WHERE id BETWEEN 100 AND 120", 3, 3],
      ["SELECT name FROM p WHERE id > 29950", 5, 5],
      ["SELECT count(*), max(g) FROM p WHERE id >= 100 AND id < 300", 20, 20],
      ["SELECT name FROM p WHERE id > 1000 ORDER BY id LIMIT 3", 280, 360],
      ["SELECT id, name FROM p ORDER BY id DESC LIMIT 20", 320, 640],
      ["SELECT id FROM p ORDER BY id LIMIT 20 OFFSET 40", 400, 1_200],
      ["SELECT max(id) FROM p", 270, 320],
      ["SELECT min(id) FROM p WHERE id > 5000", 270, 320],
      // 条件が残る。当たる行が n 件見つかるまで、主キーの順に進む。
      ["SELECT id FROM p WHERE g = 3 ORDER BY id LIMIT 5", 360, 900],
      // 複合の主キー。先頭の列が決まれば 1 つの slot の中だけを読む。
      ["SELECT seq FROM m WHERE owner = 3 ORDER BY seq DESC LIMIT 5", 12, 12],
      ["SELECT seq FROM m WHERE owner = 3 AND seq > 20000 ORDER BY seq LIMIT 5", 12, 12],
      ["SELECT owner, seq FROM m ORDER BY owner, seq LIMIT 5", 24, 60],
      ["SELECT owner, seq FROM m WHERE owner >= 8 ORDER BY owner DESC, seq DESC LIMIT 5", 12, 24],
      ["SELECT id FROM p WHERE id IN (50, 9000, 170, 25000, 330) ORDER BY id LIMIT 3", 5, 5],
      // 範囲の OR は、枝ごとの区間の和を読む。
      ["SELECT id FROM p WHERE id < 30 OR id > 29980", 6, 6],
      ["SELECT id FROM p WHERE id = 500 OR id > 29980", 6, 6],
    ];
    for (const [sql, one, eight] of cases)
      it(sql, async () => {
        const { rows, rpcs, plan } = await b.cost(sql);
        expect(rows, plan).toBeLessThanOrEqual(regions === 1 ? one : eight);
        // 1 つの Region に 1 回ずつ。
        expect(rpcs, plan).toBeLessThanOrEqual(regions);
      });

    // 併合では Region がそれぞれ自分の上位を選ぶので、どの行まで読むかが Region の分かれ方で変わる。行の値で誤りになる式を
    // Region で評価すると、同じ文が分かれ方によって誤りになったりならなかったりする。
    it("誤りになりうる出力の式は、上位 n 件を決めた後に、返す行についてだけ評価する", async () => {
      // abs(g) が誤りになる行 (id = 5) は、新しい順の先頭 3 行に入らない。
      const { rows, plan } = await b.cost("SELECT id, abs(g) FROM p ORDER BY id DESC LIMIT 3");
      expect(rows, plan).toBeLessThanOrEqual(regions === 1 ? 280 : 360);
      expect(plan).toMatch(/^Project/);
      // 古い順の先頭には入る。どちらの分かれ方でも誤りになる。
      await expect(b.c.run(b.engine.run("SELECT id, abs(g) FROM p ORDER BY id LIMIT 3"))).rejects.toThrow(/integer overflow/);
    });

    it("誤りになりうる条件は、併合せずに全部の行で評価する (どの分かれ方でも同じ誤りになる)", async () => {
      await expect(b.c.run(b.engine.run("SELECT id FROM p WHERE abs(g) >= 0 ORDER BY id DESC LIMIT 3"))).rejects.toThrow(/integer overflow/);
    });

    // slot ごとの頭出しは、行がなくても 1 回ずつ SQLite に文を投げる。表が小さければ、区間の全体を 1 度に読む方が安い
    // (256 回の頭出しは、数千行を続けて読むのと同じ時間が掛かる)。Region は、まず全体を少しだけ読んでみる。
    it("小さい表は、slot ごとに頭出しせず、全体を 1 度に読む", async () => {
      for (const sql of [
        "SELECT name FROM few WHERE id BETWEEN 100 AND 120",
        "SELECT id FROM few WHERE id > 50 ORDER BY id LIMIT 3",
        "SELECT id FROM few ORDER BY id DESC LIMIT 5 OFFSET 2",
        "SELECT max(id), min(id) FROM few",
        "SELECT count(*) FROM few WHERE id >= 100",
      ]) {
        const { rows, queries, plan } = await b.cost(sql);
        expect(queries, `${sql}\n${plan}`).toBeLessThanOrEqual(regions * 4);
        expect(rows, sql).toBeLessThanOrEqual(FEW * 2 + 8);
      }
    });

    it("大きい表は、鍵を数えるだけで、余分な行を読まない", async () => {
      const sql = "SELECT name FROM p WHERE id BETWEEN 100 AND 120";
      for (let k = 0; k < 130; k++) expect((await b.cost(sql)).rows).toBe(3);
    });

    it("slot が 65,536 個の表 (前の版の配置) は、今までどおり表を読んで同じ答えを返す", async () => {
      for (const sql of ["SELECT name FROM old WHERE id BETWEEN 100 AND 120", "SELECT id FROM old ORDER BY id DESC LIMIT 5", "SELECT max(id) FROM old"]) {
        const { rows } = await b.cost(sql);
        expect(rows, sql).toBeGreaterThanOrEqual(600);
      }
    });

    it("確定していない書込が範囲に掛かる取引は、表を読んで同じ答えを返す", async () => {
      const t = new SqlEngine(b.c.newClient());
      await b.c.run(t.begin());
      await b.c.run(t.run("INSERT INTO p VALUES (105, 'new', 1), (30005, 'last', 2)"));
      await b.c.run(t.run("DELETE FROM p WHERE id = 110"));
      const rows = async (sql: string) => (await b.c.run(t.run(sql))).rows.map((r) => r.map((v) => (v === null ? null : String(v.value))).join("|"));
      expect(await rows("SELECT id FROM p WHERE id BETWEEN 100 AND 120 ORDER BY id")).toEqual(["100", "105", "120"]);
      expect(await rows("SELECT id FROM p ORDER BY id DESC LIMIT 3")).toEqual(["30005", "30000", "29990"]);
      expect(await rows("SELECT max(id), min(id) FROM p WHERE id > 100")).toEqual(["30005|105"]);
      await b.c.run(t.rollback());
    });

    // 読取集合に入るのは、答えを決めた範囲だけである: どの slot でも、読み始めた端から、返した最後の行の主キーまで。
    // その中への書込は必ず競合になり (見落とさない)、その外への書込は競合にならない (1 ページ読んだだけで、表への全ての
    // 挿入を競合にしない)。
    it("範囲: 中への書込だけが競合する", async () => {
      const read = "SELECT name FROM p WHERE id BETWEEN 100 AND 200";
      expect(await b.conflicts(read, "INSERT INTO p VALUES (155, 'in', 0)")).toBe(true);
      expect(await b.conflicts(read, "UPDATE p SET name = 'x' WHERE id = 150")).toBe(true);
      expect(await b.conflicts(read, "INSERT INTO p VALUES (95, 'below', 0)")).toBe(false);
      expect(await b.conflicts(read, "INSERT INTO p VALUES (205, 'above', 0)")).toBe(false);
      expect(await b.conflicts(read, "UPDATE p SET name = 'y' WHERE id = 5000")).toBe(false);
    });

    it("主キーの順の上位 n 件: 返した最後の行までへの書込だけが競合する", async () => {
      // 110, 120, 130, 140, 150 を返す。
      const read = "SELECT id FROM p WHERE id > 100 ORDER BY id LIMIT 5";
      expect(await b.conflicts(read, "INSERT INTO p VALUES (125, 'in', 0)")).toBe(true);
      expect(await b.conflicts(read, "DELETE FROM p WHERE id = 130")).toBe(true);
      await b.engine.run("INSERT INTO p VALUES (130, 'n13', 6)");
      expect(await b.conflicts(read, "UPDATE p SET name = 'x' WHERE id = 150")).toBe(true);
      // 最後の行のすぐ後ろ、範囲の手前、ずっと後ろ。
      expect(await b.conflicts(read, "INSERT INTO p VALUES (151, 'after', 0)")).toBe(false);
      expect(await b.conflicts(read, "INSERT INTO p VALUES (95, 'before', 0)")).toBe(false);
      expect(await b.conflicts(read, "INSERT INTO p VALUES (40005, 'far', 0)")).toBe(false);
      expect(await b.conflicts(read, "UPDATE p SET name = 'y' WHERE id = 160")).toBe(false);
    });

    it("新しい順の先頭: 先頭より新しい行の挿入は競合し、古い方への書込は競合しない", async () => {
      // 30000, 29990, 29980 を返す。
      const read = "SELECT id, name FROM p ORDER BY id DESC LIMIT 3";
      expect(await b.conflicts(read, "INSERT INTO p VALUES (30005, 'newest', 0)")).toBe(true);
      expect(await b.conflicts(read, "INSERT INTO p VALUES (29985, 'between', 0)")).toBe(true);
      expect(await b.conflicts(read, "INSERT INTO p VALUES (29975, 'older', 0)")).toBe(false);
      expect(await b.conflicts(read, "UPDATE p SET name = 'x' WHERE id = 10")).toBe(false);
    });

    it("OFFSET で読み飛ばした行への書込も競合する", async () => {
      // 5, 10 を飛ばして 20, 30 を返す。
      const read = "SELECT id FROM p ORDER BY id LIMIT 2 OFFSET 2";
      expect(await b.conflicts(read, "INSERT INTO p VALUES (15, 'skipped', 0)")).toBe(true);
      expect(await b.conflicts(read, "INSERT INTO p VALUES (45, 'after', 0)")).toBe(false);
    });

    it("max: それより大きい行の挿入だけが競合する", async () => {
      expect(await b.conflicts("SELECT max(id) FROM p", "INSERT INTO p VALUES (30005, 'newest', 0)")).toBe(true);
      expect(await b.conflicts("SELECT max(id) FROM p", "INSERT INTO p VALUES (29995, 'older', 0)")).toBe(false);
      expect(await b.conflicts("SELECT min(id) FROM p WHERE id > 5000", "INSERT INTO p VALUES (5005, 'first', 0)")).toBe(true);
      expect(await b.conflicts("SELECT min(id) FROM p WHERE id > 5000", "INSERT INTO p VALUES (5015, 'second', 0)")).toBe(false);
      expect(await b.conflicts("SELECT min(id) FROM p WHERE id > 5000", "INSERT INTO p VALUES (4995, 'outside', 0)")).toBe(false);
    });

    it("行が LIMIT に満たなければ、範囲の全体が競合する", async () => {
      // 29990, 30000 の 2 行だけ。その先に行が増えれば、答えが変わる。
      const read = "SELECT id FROM p WHERE id > 29980 ORDER BY id LIMIT 5";
      expect(await b.conflicts(read, "INSERT INTO p VALUES (40005, 'more', 0)")).toBe(true);
      expect(await b.conflicts(read, "INSERT INTO p VALUES (29975, 'before', 0)")).toBe(false);
    });

    it("複合の主キー: 決まった先頭の列の中の、返した最後の行までが競合する", async () => {
      // owner = 3 の seq は 30, 130, 230, …。30, 130, 230 を返す。
      const read = "SELECT seq FROM m WHERE owner = 3 ORDER BY seq LIMIT 3";
      expect(await b.conflicts(read, "INSERT INTO m VALUES (3, 135, 'in')")).toBe(true);
      expect(await b.conflicts(read, "INSERT INTO m VALUES (3, 235, 'after')")).toBe(false);
      expect(await b.conflicts(read, "INSERT INTO m VALUES (4, 135, 'other owner')")).toBe(false);
      // 先頭の列から順に読む。(0, 100), (0, 200) を返す。
      const all = "SELECT owner, seq FROM m ORDER BY owner, seq LIMIT 2";
      expect(await b.conflicts(all, "INSERT INTO m VALUES (0, 150, 'in')")).toBe(true);
      expect(await b.conflicts(all, "INSERT INTO m VALUES (0, 250, 'after')")).toBe(false);
      expect(await b.conflicts(all, "INSERT INTO m VALUES (1, 5, 'next owner')")).toBe(false);
    });
  });
}
