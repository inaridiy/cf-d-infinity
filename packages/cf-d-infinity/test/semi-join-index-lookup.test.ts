// 規則 2 オラクル (I6): 外側が絞れている EXISTS / NOT EXISTS / IN は、内側の表の大きさに依らず、要る行だけを索引で引く。
//
// 本番 Shadow の「図の仕上げ」は、章の断片を 1 行ずつ更新する約 100 文の取引で、どの文にも持ち主を確かめる
// `EXISTS (SELECT 1 FROM requests WHERE requests.display_id = chunks.request_display_id AND owner_id = ?)` が付く。
// 準結合だけが索引を使えず、1 文ごとに requests を全部読み、取引が 10 秒を超えた。
// - 読む行は内側の表の大きさに比例しない
// - 全部を読んだことにならないので、無関係な行の書込とは競合しない。確かめた行の削除とは競合する (I2)
// - 答えは、NULL・照合順序・残差条件・未確定の書込・LIMIT があっても SqliteOracle と一致する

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
const REQUESTS = 1_500;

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
  await exec("CREATE INDEX req_owner ON req (owner_id)");
  await exec("CREATE TABLE chk (r TEXT NOT NULL, c TEXT NOT NULL, i INTEGER NOT NULL, s TEXT NOT NULL, PRIMARY KEY (r, c, i))");
  for (let k = 0; k < REQUESTS; k += 500)
    await exec(`INSERT INTO req VALUES ${Array.from({ length: 500 }, (_, i) => `('r${k + i}', 'o${(k + i) % 5}', 'n')`).join(", ")}`);
  await exec(`INSERT INTO chk VALUES ${Array.from({ length: 200 }, (_, i) => `('r${Math.floor(i / 5)}', 'c', ${i % 5}, 's')`).join(", ")}`);
  return { probe, c, engine, oracle, close: () => (oracle.close(), c.close()) };
}

const OWNED = (owner: string) => `EXISTS (SELECT 1 FROM req WHERE req.display_id = chk.r AND req.owner_id = '${owner}')`;
const rowsRead = (probe: StorageProbe) => probe.accesses.reduce((n, a) => n + a.rows.length, 0);

describe("EXISTS / IN の内側は要る行だけを読む", () => {
  for (const [layout, cuts] of Object.entries(LAYOUTS))
    it(layout, async () => {
      const s = await setup(cuts);
      try {
        const one = "chk.r = 'r7' AND chk.c = 'c' AND chk.i = 1";
        for (const sql of [
          `SELECT s FROM chk WHERE ${one} AND ${OWNED("o2")}`,
          `SELECT s FROM chk WHERE ${one} AND NOT ${OWNED("o1")}`,
          `SELECT s FROM chk WHERE ${one} AND chk.r IN (SELECT display_id FROM req WHERE owner_id = 'o2')`,
          `SELECT i FROM chk WHERE chk.r = 'r7' AND ${OWNED("o2")} ORDER BY i`,
          `UPDATE chk SET s = 'u' WHERE ${one} AND ${OWNED("o2")} RETURNING i`,
          `UPDATE chk SET s = 'x' WHERE ${one} AND ${OWNED("o1")} RETURNING i`,
          `DELETE FROM chk WHERE ${one} AND ${OWNED("o2")} RETURNING i`,
        ]) {
          s.probe.reset();
          const got = await s.engine.run(sql);
          expect(rowsRead(s.probe), `${sql}\n${(await s.engine.explain(sql)).physical}`).toBeLessThanOrEqual(20);
          expect(compareStrictResults(s.oracle.run(sql), got), sql).toMatchObject({ ok: true });
        }
      } finally {
        s.close();
      }
    });

  it("同じ持ち主の確認を繰り返す取引は、2 文目から内側を読み直さない", async () => {
    const s = await setup(LAYOUTS["d/g/u 分離"]);
    try {
      const e = new SqlEngine(s.c.newClient());
      await e.begin();
      const rpcs: number[] = [];
      for (let i = 0; i < 5; i++) {
        s.c.resetRpcStats();
        const res = await e.run(`UPDATE chk SET s = 'u' WHERE r = 'r7' AND c = 'c' AND i = ${i} AND ${OWNED("o2")} RETURNING i`);
        expect(res.rows).toHaveLength(1);
        rpcs.push([...s.c.regionRpcCounts.values()].reduce((a, b) => a + b, 0));
      }
      await e.commit();
      // 更新する行そのものを読む 1 往復だけが残る (主キーの項目と行は同じ Region にあり、1 回の点読取で両方が返る)。
      expect(rpcs.slice(1)).toEqual([1, 1, 1, 1]);
    } finally {
      s.close();
    }
  });

  const ABSENT = "NOT EXISTS (SELECT 1 FROM req WHERE req.display_id = chk.s)";
  for (const [other, conflicts, check] of [
    ["INSERT INTO req VALUES ('zzz', 'o9', 'new')", false, OWNED("o2")],
    ["UPDATE req SET note = 'other' WHERE display_id = 'r900'", false, OWNED("o2")],
    ["DELETE FROM req WHERE display_id = 'r7'", true, OWNED("o2")],
    ["INSERT INTO req VALUES ('zz', 'o9', 'new')", false, ABSENT],
    // 無いことを確かめた行が、確定の前に作られた。
    ["INSERT INTO req VALUES ('s', 'o9', 'new')", true, ABSENT],
  ] as const)
    it(`並行する「${other}」とは${conflicts ? "競合する" : "競合しない"}`, async () => {
      const s = await setup(LAYOUTS["d/g/u 分離"]);
      try {
        const t1 = new SqlEngine(s.c.newClient());
        const t2 = new SqlEngine(s.c.newClient());
        await t1.begin();
        const res = await t1.run(`UPDATE chk SET s = 'u' WHERE r = 'r7' AND c = 'c' AND i = 1 AND ${check} RETURNING i`);
        expect(res.rows).toHaveLength(1);
        await t2.run(other);
        if (conflicts) await expect(t1.commit()).rejects.toThrow(ConflictError);
        else await t1.commit();
      } finally {
        s.close();
      }
    });
});

describe("索引で引く準結合は SQLite と一致する", () => {
  // 往復が続くと内側をハッシュ表に読み切って残りを答える。切り替えの前と後の行が、同じ答えになること。
  it("途中でハッシュ結合へ切り替わる", async () => {
    const OUTER = 800;
    const client = new InMemTxnClient();
    const engine = new SqlEngine(client, { maxMemoryBytes: 256 * 1024 });
    const oracle = new SqliteOracle();
    const both = async (sql: string) => {
      const cmp = compareStrictResults(oracle.run(sql), await engine.run(sql));
      expect(cmp, sql).toMatchObject({ ok: true });
    };
    try {
      await both("CREATE TABLE o (id INTEGER PRIMARY KEY, k INTEGER, v INTEGER, g INTEGER, pad TEXT)");
      await both("CREATE INDEX o_g ON o (g)");
      await both("CREATE TABLE i (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)");
      await both("CREATE INDEX i_k ON i (k)");
      // 外側の鍵は重複と NULL を、内側は同じ鍵の複数行と NULL を含む。外側の行を太らせ、1 往復に少しずつ束ねさせる。
      for (let at = 0; at < OUTER; at += 100)
        await both(`INSERT INTO o VALUES ${Array.from({ length: 100 }, (_, i) => at + i).map((n) => `(${n}, ${n % 7 === 0 ? "NULL" : n % 20}, ${n % 4}, ${n < 20 ? 0 : 1}, '${"p".repeat(1_000)}')`).join(", ")}`);
      await both(`INSERT INTO i VALUES ${Array.from({ length: 40 }, (_, n) => `(${n}, ${n % 9 === 0 ? "NULL" : (n % 13) * 2}, ${n % 5})`).join(", ")}`);
      // 内側を読み切る走査は、表か、列の足りる索引のどちらか。
      const whole: KeySpan[] = [];
      for (const cols of ["*", "k"]) {
        await engine.run(`SELECT ${cols} FROM i`);
        whole.push(...client.getLastReadSpans());
      }
      const readsAll = () =>
        whole.some((w) =>
          client.getLastReadSpans().some((r) => compareBytes(r.startKey, w.startKey) <= 0 && compareBytes(r.endKey, w.endKey) >= 0),
        );
      for (const not of ["", "NOT "])
        for (const residual of ["", " AND i.x < o.v", " AND i.x = 1"]) {
          const sql = (g: 0 | 1) =>
            `SELECT id, k, length(pad) FROM o WHERE g = ${g} AND ${not}EXISTS (SELECT 1 FROM i WHERE i.k = o.k${residual}) ORDER BY id`;
          expect((await engine.explain(sql(1))).physical).toMatch(/IndexLookupJoin\((SEMI|ANTI)/);
          await both(sql(0));
          expect(readsAll(), sql(0)).toBe(false);
          await both(sql(1));
          expect(readsAll(), sql(1)).toBe(true);
        }
    } finally {
      oracle.close();
    }
  });

  const SHAPES = 60;
  for (const seed of [1, 2, 3, 4])
    it(`seed ${seed}`, async () => {
      const rng = new SeededRng(seed);
      const pick = <T,>(xs: readonly T[]): T => xs[rng.nextUint32() % xs.length]!;
      const engine = new SqlEngine(new InMemTxnClient({ regionSpans: buildRandomRegionSpans(seed, 4), maxBatchRows: 3 }));
      const oracle = new SqliteOracle();
      const both = async (sql: string) => {
        const want = oracle.run(sql);
        const got = await engine.run(sql);
        const cmp = compareStrictResults(want, got);
        if (!cmp.ok) throw new Error(`${sql}\n${(await engine.explain(sql)).physical}\n${cmp.diff}`);
      };
      const text = () => pick(["NULL", "'a'", "'A'", "'b'", "'B'", "'1'", "'01'", "'a '"]);
      const int = () => pick(["NULL", "0", "1", "2", "3", "4", "5"]);
      const outer = () => `(${int()}, ${text()}, ${text()}, ${pick([int(), text(), "1.0", "2.5"])})`;
      const inner = () => `(${int()}, ${text()}, ${text()}, ${pick([int(), text(), "1.0", "2.5"])}, ${int()})`;
      // 採番の仕方は SQLite と違ってよいので、番号はテストが付ける。
      let nextId = 1;
      const rows = (n: number, f: () => string) => Array.from({ length: n }, () => `(${nextId++}, ${f().slice(1)}`).join(", ");
      try {
        await both("CREATE TABLE o (id INTEGER PRIMARY KEY, k INTEGER, t TEXT, tn TEXT COLLATE NOCASE, v)");
        await both("CREATE TABLE i (id INTEGER PRIMARY KEY, k INTEGER, t TEXT, tn TEXT COLLATE NOCASE, v, x INTEGER)");
        await both("CREATE INDEX i_k_t ON i (k, t)");
        await both("CREATE INDEX i_t ON i (t)");
        await both("CREATE INDEX i_tn ON i (tn)");
        await both("CREATE INDEX i_v ON i (v)");
        await both("CREATE INDEX i_part ON i (k) WHERE x = 1");
        await both(`INSERT INTO o VALUES ${rows(24, outer)}`);
        nextId = 1;
        await both(`INSERT INTO i VALUES ${rows(30, inner)}`);
        let lookups = 0;
        await both("BEGIN");
        for (let n = 0; n < SHAPES; n++) {
          // 取引の中で、未確定の書込を重ねながら比べる。
          if (n % 6 === 5) await both(`INSERT INTO i VALUES ${rows(2, inner)}`);
          if (n % 10 === 9) await both(`DELETE FROM i WHERE id = ${1 + (rng.nextUint32() % 30)}`);
          const keys = pick(["i.k = o.k", "i.t = o.t", "i.tn = o.tn", "i.t = o.tn", "o.tn = i.t", "i.id = o.k", "i.v = o.v", "i.k = o.v", "i.k = o.k AND i.t = o.t", "i.id = o.id"]);
          const extra = pick(["", "", " AND i.x = 1", " AND i.x > 1", " AND i.x < o.id", " AND i.v IS NOT o.v", " AND i.t = 'a'"]);
          const bound = pick(["o.id IN (2, 5, 9)", "o.id BETWEEN 3 AND 17", "o.id = 4", "o.id > 0"]);
          const exists = pick([`EXISTS (SELECT 1 FROM i WHERE ${keys}${extra})`, `NOT EXISTS (SELECT 1 FROM i WHERE ${keys}${extra})`,
            `o.k IN (SELECT i.k FROM i WHERE ${keys}${extra})`, `o.k NOT IN (SELECT i.k FROM i WHERE ${keys}${extra})`]);
          // OFFSET は比べない。手元の SQLite (3.51 系) は、EXISTS を結合に直すとき OFFSET を読み飛ばさない誤りがある。
          const tail = pick(["ORDER BY o.id", "ORDER BY o.id DESC LIMIT 3", "ORDER BY o.id LIMIT 2"]);
          const sql = `SELECT o.id, o.t FROM o WHERE ${bound} AND ${exists} ${tail}`;
          if (/IndexLookupJoin\((SEMI|ANTI)/.test((await engine.explain(sql)).physical)) lookups++;
          await both(sql);
          // RETURNING の行の順は決まっていないので、更新の結果は表で比べる。
          if (n % 7 === 6) {
            await both(`UPDATE o SET t = ${text()} WHERE ${bound} AND ${exists}`);
            await both("SELECT * FROM o ORDER BY id");
          }
        }
        await both("COMMIT");
        await both("SELECT * FROM o ORDER BY id");
        // 索引で引く計画を実際に通っていることを確かめる (通らなければ、この照合は何も見ていない)。
        expect(lookups).toBeGreaterThan(SHAPES / 8);
      } finally {
        oracle.close();
      }
    });
});
