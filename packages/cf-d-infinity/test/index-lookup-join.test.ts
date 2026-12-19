// [DINF-R1] IndexLookupJoin と HashJoin lazyBuild の網羅差分・配置等価テスト (I6)。
//
// `OPT (1 Region)` / `OPT (4 Region)` / `NO-OPT (全表走査 + NLJ)` / `SqliteOracle` の 4 者で
// 全種アクセス経路 (PK / unique / global / local / covering / prefix / point)、
// SQLite 親和性・照合・DESC・NULL・多対多重複・部分索引除外・RYOW・境界メモリ・乱択クエリを検証する。

import { describe, expect, it } from "vitest";
import {
  decodeDataKeyHeader,
  encodeDataTableSpan,
  KEY_PREFIX_GLOBAL_INDEX,
  KEY_PREFIX_UNIQUE_INDEX,
} from "../src/codec/key";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import type { SqlValue } from "../src/value";
import { SqliteOracle } from "./oracle/sqlite-oracle";
import { spansFromCuts, tableSlotCuts } from "./sim/region-cuts";
import { SimCluster } from "./sim/sim-cluster";
import { StorageProbe } from "./sim/storage-probe";

function canonicalizeRows(rows: readonly (readonly SqlValue[])[], ordered: boolean): string[] {
  const encoded = rows.map((r) =>
    JSON.stringify(r, (_, v) => {
      if (typeof v === "bigint") return `i:${v}`;
      if (v instanceof Uint8Array) return `b:${Buffer.from(v).toString("hex")}`;
      if (Object.is(v, -0)) return "r:0";
      return v;
    }),
  );
  return ordered ? encoded : encoded.sort();
}

function make4WayCluster(seed = 101, probe?: StorageProbe) {
  return new SimCluster<V2CoprocessorPlan>({
    seed,
    regions: 1,
    regionSpans: spansFromCuts([
      ...tableSlotCuts([1, 2, 3, 4], 2),
      Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX),
      Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX),
    ]),
    maxBatchRows: 7,
    coprocessorRunner: runV2Coprocessor,
    ...(probe ? { storageProbe: probe } : {}),
  });
}

async function setupFourWay(ddl: readonly string[], seedSql: readonly string[]) {
  const oracle = new SqliteOracle();
  const c1 = new SimCluster<V2CoprocessorPlan>({ seed: 11, regions: 1, coprocessorRunner: runV2Coprocessor });
  const c4 = make4WayCluster(22);
  const e1 = new SqlEngine(c1.client);
  const e4 = new SqlEngine(c4.client);
  const eNoOpt = new SqlEngine(c1.newClient(), { disableOptimizations: true });

  for (const s of ddl) {
    oracle.run(s);
    await e1.run(s);
    await e4.run(s);
  }
  await e1.begin();
  await e4.begin();
  for (const s of seedSql) {
    oracle.run(s);
    await e1.run(s);
    await e4.run(s);
  }
  await e1.commit();
  await e4.commit();

  const check = async (sql: string, ordered = false, expectPlan?: RegExp) => {
    const exp = await e4.explain(sql);
    if (expectPlan) {
      expect(exp.physical, `plan mismatch for:\n${sql}\n${exp.physical}`).toMatch(expectPlan);
    }
    const want = canonicalizeRows(oracle.run(sql).rows, ordered);
    const r1 = canonicalizeRows((await e1.run(sql)).rows, ordered);
    const r4 = canonicalizeRows((await e4.run(sql)).rows, ordered);
    const rNo = canonicalizeRows((await eNoOpt.run(sql)).rows, ordered);
    expect(r1, `1R mismatch for:\n${sql}\nplan:\n${exp.physical}`).toEqual(want);
    expect(r4, `4R mismatch for:\n${sql}\nplan:\n${exp.physical}`).toEqual(want);
    expect(rNo, `NO-OPT mismatch for:\n${sql}`).toEqual(want);
  };

  return {
    oracle,
    c1,
    c4,
    e1,
    e4,
    check,
    close() {
      oracle.close();
      c1.close();
      c4.close();
    },
  };
}

describe("[DINF-R1] IndexLookupJoin / lazyBuild 差分・配置等価テスト", () => {
  it("PK (IPK / WITHOUT ROWID)・unique (point/prefix/covering)・global・local (ASC/DESC)・部分索引除外が全配置で一致する", async () => {
    const env = await setupFourWay(
      [
        `CREATE TABLE l (id INT PRIMARY KEY, k INT, s TEXT, tag TEXT, active INT)`,
        `CREATE INDEX l_tag ON l (tag)`,
        `CREATE INDEX l_active ON l (active)`,
        `CREATE TABLE r_ipk (id INTEGER PRIMARY KEY, val TEXT)`,
        `CREATE TABLE r_wr (a TEXT NOT NULL, b INT NOT NULL, val TEXT, PRIMARY KEY (a, b)) WITHOUT ROWID`,
        `CREATE INDEX r_wr_local ON r_wr (a, val)`,
        `CREATE TABLE r_idx (id INT PRIMARY KEY, u1 TEXT, u2 INT, g1 TEXT, g2 INT, active INT, payload TEXT, UNIQUE (u1, u2))`,
        `CREATE INDEX r_idx_g ON r_idx (g1, g2 DESC)`,
        `CREATE INDEX r_idx_part ON r_idx (u1) WHERE active = 1`,
        `CREATE TABLE r_part_only (id INT PRIMARY KEY, k INT, active INT, payload TEXT)`,
        `CREATE INDEX r_po_idx ON r_part_only (k) WHERE active = 1`,
      ],
      [
        `INSERT INTO l VALUES (1, 10, 'a', 'x', 1), (2, 10, 'a', 'y', 1), (3, 20, 'b', 'x', 0), (4, NULL, NULL, 'x', 1), (5, 99, 'z', 'x', 1)`,
        `INSERT INTO r_ipk VALUES (10, 'ten'), (20, 'twenty'), (30, 'thirty')`,
        `INSERT INTO r_wr VALUES ('a', 10, 'v1'), ('a', 20, 'v2'), ('b', 20, 'v3'), ('c', 30, 'v4')`,
        `INSERT INTO r_idx VALUES
          (1, 'a', 10, 'a', 1, 1, 'p1'),
          (2, 'a', 20, 'a', 2, 0, 'p2'),
          (3, 'a', NULL, 'a', 3, 1, 'p3'),
          (4, 'b', 20, 'b', 1, 0, 'p4'),
          (5, NULL, 10, NULL, 5, 1, 'p5')`,
        `INSERT INTO r_part_only VALUES (1, 10, 1, 'on'), (2, 10, 0, 'off'), (3, 20, 0, 'off2')`,
      ],
    );
    try {
      // IPK 厳密点引き (INNER / LEFT / NULL / 重複)
      await env.check(
        `SELECT l.id, r_ipk.val FROM l JOIN r_ipk ON r_ipk.id = l.k WHERE l.tag = 'x'`,
        false,
        /IndexLookupJoin\(INNER, via=r_ipk\[pk\], point\)/,
      );
      await env.check(
        `SELECT l.id, r_ipk.val FROM l LEFT JOIN r_ipk ON r_ipk.id = l.k WHERE l.id <= 5`,
        false,
        /IndexLookupJoin\(LEFT, via=r_ipk\[pk\], point\)/,
      );
      // WITHOUT ROWID 複合 PK (point / prefix)
      await env.check(
        `SELECT l.id, r_wr.val FROM l JOIN r_wr ON r_wr.a = l.s AND r_wr.b = l.k WHERE l.active = 1`,
        false,
        /IndexLookupJoin\(INNER, via=r_wr\[pk\], point\)/,
      );
      await env.check(
        `SELECT l.id, r_wr.b, r_wr.val FROM l LEFT JOIN r_wr ON r_wr.a = l.s AND r_wr.b > 15 WHERE l.id <= 4`,
        false,
        /IndexLookupJoin\(LEFT, via=r_wr\[pk\], prefix=1, filter\)/,
      );
      // unique 複合索引 (point 非カバーリング / point カバーリング / prefix で NULL 含む右行も拾う)
      await env.check(
        `SELECT l.id, r_idx.payload FROM l JOIN r_idx ON r_idx.u1 = l.s AND r_idx.u2 = l.k WHERE l.tag = 'x'`,
        false,
        /IndexLookupJoin\(INNER, via=r_idx\.sqlite_autoindex_r_idx_2\[unique\], point\)/,
      );
      await env.check(
        `SELECT l.id, r_idx.u1 FROM l JOIN r_idx ON r_idx.u1 = l.s AND r_idx.u2 = l.k WHERE l.tag = 'x'`,
        false,
        /IndexLookupJoin\(INNER, via=r_idx\.sqlite_autoindex_r_idx_2\[unique\], point, covering\)/,
      );
      await env.check(
        `SELECT l.id, r_idx.id, r_idx.u2, r_idx.payload FROM l LEFT JOIN r_idx ON r_idx.u1 = l.s WHERE l.id IN (1, 4, 5)`,
        false,
        /IndexLookupJoin\(LEFT, via=r_idx\.sqlite_autoindex_r_idx_2\[unique\], prefix=1\)/,
      );
      // global 複合索引 (定数先頭 + DESC 2 列目)
      await env.check(
        `SELECT l.id, r_idx.id, r_idx.payload FROM l JOIN r_idx ON r_idx.g2 = l.id WHERE l.active = 1 AND r_idx.g1 = 'a'`,
        false,
        /IndexLookupJoin\(INNER, via=r_idx\.r_idx_g\[global\], prefix=2, filter\)/,
      );
      // local 索引 (定数先頭 + 2 列目カバーリング)
      await env.check(
        `SELECT l.id, r_wr.val FROM l JOIN r_wr ON r_wr.val = 'v' || l.id WHERE l.id <= 3 AND r_wr.a = 'a'`,
        false,
        /IndexLookupJoin\(INNER, via=r_wr\.r_wr_local\[local\], prefix=2, covering, filter\)/,
      );
      // 非公開・部分索引は選ばない (active = 0 の行を見落とさない)
      await env.check(
        `SELECT l.id, r.id, r.payload FROM l JOIN r_part_only r ON r.k = l.k WHERE l.id IN (1, 3)`,
        false,
        /HashJoin\(INNER/,
      );
      // 無条件 × 無条件は HashJoin を維持
      await env.check(
        `SELECT l.id, r_ipk.val FROM l JOIN r_ipk ON r_ipk.id = l.k`,
        false,
        /HashJoin\(INNER/,
      );
      // 単項 `+` で索引抑止時は HashJoin
      await env.check(
        `SELECT l.id, r_ipk.val FROM l JOIN r_ipk ON +r_ipk.id = l.k WHERE l.tag = 'x'`,
        false,
        /HashJoin\(INNER/,
      );
      // 右側が定数 1 点引きのときは HashJoin を維持
      await env.check(
        `SELECT l.id, r_ipk.val FROM l JOIN r_ipk ON r_ipk.id = l.k WHERE l.tag = 'x' AND r_ipk.id = 10`,
        false,
        /HashJoin\(INNER/,
      );
      // 全件 NULL 鍵の外側 LEFT JOIN
      await env.check(
        `SELECT l.id, r_ipk.val FROM l LEFT JOIN r_ipk ON r_ipk.id = l.k WHERE l.id = 4`,
        false,
        /IndexLookupJoin\(LEFT/,
      );
      // 3 段連鎖結合 (l -> r_ipk -> r_idx) + ORDER BY LIMIT
      await env.check(
        `SELECT l.id, r_ipk.val, r_idx.payload
         FROM l
         JOIN r_ipk ON r_ipk.id = l.k
         LEFT JOIN r_idx ON r_idx.u1 = l.s AND r_idx.u2 = r_ipk.id
         WHERE l.id <= 5
         ORDER BY l.id DESC
         LIMIT 3`,
        true,
        /IndexLookupJoin\(LEFT[\s\S]*IndexLookupJoin\(INNER/,
      );
      // 逆順 INNER JOIN (非選択大表 r_idx × 選択小表 l): 左右入替で IndexLookupJoin になり、SELECT * 列順も一致する
      await env.check(
        `SELECT r_idx.id, r_idx.payload, l.id, l.tag
         FROM r_idx
         INNER JOIN l ON r_idx.u1 = l.s AND r_idx.u2 = l.k
         WHERE l.tag = 'x' AND r_idx.active >= 0`,
        false,
        /IndexLookupJoin\(INNER, via=r_idx\.sqlite_autoindex_r_idx_2\[unique\], point, filter\)[\s\S]*IndexLookup\(l\.l_tag/,
      );
      await env.check(
        `SELECT * FROM r_idx INNER JOIN l ON r_idx.u1 = l.s AND r_idx.u2 = l.k AND r_idx.id <> l.id WHERE l.tag = 'x'`,
        false,
        /IndexLookupJoin\(INNER, via=r_idx\.sqlite_autoindex_r_idx_2\[unique\], point, filter\)/,
      );
      // 逆順 INNER JOIN + LIMIT: 上位 LIMIT があっても非選択左ではなく選択右 (l.l_tag) を外側にする
      await env.check(
        `SELECT r_idx.id, l.id FROM r_idx INNER JOIN l ON r_idx.u1 = l.s AND r_idx.u2 = l.k WHERE l.tag = 'x' ORDER BY r_idx.id LIMIT 2`,
        true,
        /IndexLookupJoin\(INNER, via=r_idx\.sqlite_autoindex_r_idx_2\[unique\], point\)[\s\S]*IndexLookup\(l\.l_tag/,
      );
      // 逆順 LEFT JOIN は非対称のため左右入替しない
      await env.check(
        `SELECT r_idx.id, l.id FROM r_idx LEFT JOIN l ON r_idx.u1 = l.s AND r_idx.u2 = l.k AND l.tag = 'x'`,
        false,
        /HashJoin\(LEFT/,
      );
    } finally {
      env.close();
    }
  });

  it("非選択的な残余フィルタのみの全表走査 (deleted_at IS NULL 等) は LIMIT なしなら HashJoin を保ち、LIMIT ありで IndexLookupJoin に切り替わる", async () => {
    const probe = new StorageProbe();
    const c = make4WayCluster(55, probe);
    try {
      const e = new SqlEngine(c.client);
      await e.run(`CREATE TABLE big (id INTEGER PRIMARY KEY, k INTEGER NOT NULL, deleted_at TEXT, note TEXT)`);
      await e.run(`CREATE TABLE dim (k INTEGER PRIMARY KEY, label TEXT NOT NULL)`);
      await e.begin();
      for (let i = 0; i < 30; i++) await e.run(`INSERT INTO dim VALUES (${i}, 'lbl-${i}')`);
      for (let i = 0; i < 300; i++) {
        await e.run(`INSERT INTO big VALUES (${i}, ${i % 30}, NULL, 'row-${i}')`);
      }
      await e.commit();

      const reader = new SqlEngine(c.newClient());
      // LIMIT なし: 索引なしの deleted_at IS NULL だけでは HashJoin (300 行を 64 行ずつ直列 lookup しない)
      const qNoLimit = `SELECT big.id, dim.label FROM big JOIN dim ON dim.k = big.k WHERE big.deleted_at IS NULL`;
      expect((await reader.explain(qNoLimit)).physical).toContain("HashJoin(INNER");
      // ORDER BY ... LIMIT (ブロッキング TopN) でも非選択全表走査は HashJoin のまま
      const qOrderLimit = `SELECT big.id, dim.label FROM big JOIN dim ON dim.k = big.k WHERE big.deleted_at IS NULL ORDER BY big.id LIMIT 5`;
      expect((await reader.explain(qOrderLimit)).physical).toContain("HashJoin(INNER");
      // 単純 LIMIT 5: 早期終了できるため IndexLookupJoin
      const qLimit = `SELECT big.id, dim.label FROM big JOIN dim ON dim.k = big.k WHERE big.deleted_at IS NULL LIMIT 5`;
      expect((await reader.explain(qLimit)).physical).toContain("IndexLookupJoin(INNER, via=dim[pk], point)");

      // RPC 数も比較: LIMIT なしで 1 波 HashJoin になることを確認
      c.regionRpcCounts.clear();
      expect((await reader.run(qNoLimit)).rows).toHaveLength(300);
      expect(c.regionRpcCounts.get("batchGet") ?? 0).toBe(0);
    } finally {
      c.close();
    }
  });

  it("SQLite 親和性・照合順序 (INT=TEXT / INT=REAL / -0.0 / BLOB / NOCASE / RTRIM) で 1 件も見落とさない", async () => {
    const env = await setupFourWay(
      [
        `CREATE TABLE l (id INT PRIMARY KEY, ni INT, nr REAL, tx TEXT, tx_nc TEXT COLLATE NOCASE, bl BLOB)`,
        `CREATE TABLE r_tx (k TEXT NOT NULL PRIMARY KEY, v TEXT)`,
        `CREATE TABLE r_ni (k INT NOT NULL PRIMARY KEY, v TEXT)`,
        `CREATE TABLE r_nr (k REAL NOT NULL PRIMARY KEY, v TEXT)`,
        `CREATE TABLE r_bl (k BLOB NOT NULL PRIMARY KEY, v TEXT)`,
        `CREATE TABLE r_nc (k TEXT COLLATE NOCASE NOT NULL PRIMARY KEY, v TEXT)`,
        `CREATE TABLE r_rt (k TEXT COLLATE RTRIM NOT NULL PRIMARY KEY, v TEXT)`,
      ],
      [
        `INSERT INTO l VALUES
          (1, 1, 1.0, '1', 'Abc', X'01'),
          (2, 0, -0.0, '01', 'abc', '1'),
          (3, 2, 1.5, '1.0', 'XYZ', NULL),
          (4, NULL, NULL, 'abc', 'abc  ', 1)`,
        `INSERT INTO r_tx VALUES ('1', 'one'), ('01', 'z-one'), ('1.0', 'f-one'), ('abc', 'word')`,
        `INSERT INTO r_ni VALUES (0, 'zero'), (1, 'one'), (2, 'two')`,
        `INSERT INTO r_nr VALUES (0.0, 'zero'), (1.0, 'one'), (1.5, 'half')`,
        `INSERT INTO r_bl VALUES (X'01', 'blob1'), ('1', 'text1'), (1, 'int1')`,
        `INSERT INTO r_nc VALUES ('ABC', 'nc-abc')`,
        `INSERT INTO r_rt VALUES ('abc', 'rt-abc')`,
      ],
    );
    try {
      // INT = TEXT: NUMERIC 親和性のため TEXT 右列は IndexLookupJoin にせず '1'/'01'/'1.0' を全件拾う
      await env.check(`SELECT l.id, r.k, r.v FROM l JOIN r_tx r ON l.ni = r.k WHERE l.id <= 4`, false, /HashJoin/);
      await env.check(`SELECT l.id, r.k, r.v FROM l LEFT JOIN r_tx r ON r.k = l.ni WHERE l.id <= 4`, false, /HashJoin/);
      // TEXT = INT: 右列 INT へ NUMERIC 変換して安全に引ける
      await env.check(`SELECT l.id, r.k, r.v FROM l JOIN r_ni r ON l.tx = r.k WHERE l.id <= 4`, false, /IndexLookupJoin/);
      // INT = REAL / -0.0 = 0
      await env.check(`SELECT l.id, r.k, r.v FROM l JOIN r_nr r ON l.ni = r.k WHERE l.id <= 4`, false, /IndexLookupJoin/);
      await env.check(`SELECT l.id, r.k, r.v FROM l JOIN r_ni r ON l.nr = r.k WHERE l.id <= 4`, false, /IndexLookupJoin/);
      // INT = BLOB: BLOB 右列に TEXT '1' が混在するため安全に HashJoin へ退避
      await env.check(`SELECT l.id, r.v FROM l JOIN r_bl r ON l.ni = r.k WHERE l.id <= 4`, false, /HashJoin/);
      // TEXT = TEXT / 親和性なし式 = TEXT
      await env.check(`SELECT l.id, r.k, r.v FROM l JOIN r_tx r ON l.tx = r.k WHERE l.id <= 4`, false, /IndexLookupJoin/);
      await env.check(`SELECT l.id, r.k, r.v FROM l JOIN r_tx r ON l.ni || '' = r.k WHERE l.id <= 4`, false, /IndexLookupJoin/);
      // 照合順序の左右非対称 (SQLite 7.2: 左辺優先)
      await env.check(`SELECT l.id, r.v FROM l JOIN r_nc r ON l.tx = r.k WHERE l.id <= 4`, false, /HashJoin/);
      await env.check(`SELECT l.id, r.v FROM l JOIN r_nc r ON r.k = l.tx WHERE l.id <= 4`, false, /IndexLookupJoin/);
      await env.check(`SELECT l.id, r.v FROM l JOIN r_nc r ON l.tx_nc = r.k WHERE l.id <= 4`, false, /IndexLookupJoin/);
      // SQLite 7.2: r.k = l.tx_nc は左辺 r.k (RTRIM) が勝つため IndexLookupJoin 可、逆順 l.tx_nc = r.k は NOCASE が勝つため HashJoin
      await env.check(`SELECT l.id, r.v FROM l JOIN r_rt r ON r.k = l.tx_nc WHERE l.id <= 4`, false, /IndexLookupJoin/);
      await env.check(`SELECT l.id, r.v FROM l JOIN r_rt r ON l.tx_nc = r.k WHERE l.id <= 4`, false, /HashJoin/);
      await env.check(`SELECT l.id, r.v FROM l JOIN r_rt r ON r.k = l.tx WHERE l.id <= 4`, false, /IndexLookupJoin/);
    } finally {
      env.close();
    }
  });

  it("未確定書込 (INSERT / UPDATE / DELETE / SAVEPOINT) の RYOW が point / prefix 両経路で一致する", async () => {
    const env = await setupFourWay(
      [
        `CREATE TABLE l (id INT PRIMARY KEY, k TEXT)`,
        `CREATE TABLE r (id INT PRIMARY KEY, k TEXT NOT NULL, u TEXT NOT NULL UNIQUE, v TEXT)`,
        `CREATE INDEX r_k ON r (k)`,
      ],
      [
        `INSERT INTO l VALUES (1, 'a'), (2, 'b'), (3, 'c')`,
        `INSERT INTO r VALUES (1, 'a', 'ua', 'old-a'), (2, 'b', 'ub', 'old-b')`,
      ],
    );
    try {
      const steps = [
        `BEGIN`,
        `INSERT INTO r VALUES (3, 'c', 'uc', 'new-c')`,
        `UPDATE r SET k = 'a', u = 'ua2', v = 'moved-b' WHERE id = 2`,
        `DELETE FROM r WHERE id = 1`,
        `SAVEPOINT sp1`,
        `INSERT INTO r VALUES (4, 'a', 'ua3', 'temp-a')`,
      ];
      for (const s of steps) {
        env.oracle.run(s);
        await env.e1.run(s);
        await env.e4.run(s);
      }
      const qPrefix = `SELECT l.id, r.id, r.v FROM l LEFT JOIN r ON r.k = l.k WHERE l.id <= 3 ORDER BY l.id, r.id`;
      const qPoint = `SELECT l.id, r.id, r.v FROM l LEFT JOIN r ON r.u = 'u' || l.k || '2' WHERE l.id <= 3 ORDER BY l.id`;
      expect(await env.e4.run(qPrefix)).toMatchObject({ rows: env.oracle.run(qPrefix).rows });
      expect(await env.e4.run(qPoint)).toMatchObject({ rows: env.oracle.run(qPoint).rows });

      for (const s of [`ROLLBACK TO sp1`, `RELEASE sp1`]) {
        env.oracle.run(s);
        await env.e1.run(s);
        await env.e4.run(s);
      }
      expect(await env.e4.run(qPrefix)).toMatchObject({ rows: env.oracle.run(qPrefix).rows });
      expect(await env.e1.run(qPrefix)).toMatchObject({ rows: env.oracle.run(qPrefix).rows });

      env.oracle.run(`ROLLBACK`);
      await env.e1.rollback();
      await env.e4.rollback();
    } finally {
      env.close();
    }
  });

  it("無条件 HashJoin でも左が空なら lazyBuild により右表を 0 行読取のまま終了する", async () => {
    const probe = new StorageProbe();
    const c = make4WayCluster(99, probe);
    try {
      const e = new SqlEngine(c.client);
      await e.run(`CREATE TABLE empty_l (id INT PRIMARY KEY, k INT)`);
      await e.run(`CREATE TABLE big_r (id INT PRIMARY KEY, k INT, body TEXT)`);
      const body = "X".repeat(8_000);
      await e.begin();
      for (let i = 0; i < 60; i++) await e.run(`INSERT INTO big_r VALUES (${i}, ${i}, '${body}')`);
      await e.commit();

      const rTableId = c.meta.getCatalog().tablesByFoldedName.get("big_r")!.tableId;
      const rSpan = encodeDataTableSpan(rTableId);
      const reader = new SqlEngine(c.newClient(), { maxMemoryBytes: 128 * 1024 });

      for (const jt of ["INNER", "LEFT"] as const) {
        const sql = `SELECT empty_l.id, big_r.body FROM empty_l ${jt} JOIN big_r ON big_r.k = empty_l.k`;
        expect((await reader.explain(sql)).physical).toContain(`HashJoin(${jt}`);
        probe.reset();
        const res = await reader.run(sql);
        expect(res.rows).toHaveLength(0);
        const read = probe
          .touching(rSpan)
          .reduce((n, a) => n + a.rows.filter((k) => decodeDataKeyHeader(k)?.tableId === rTableId).length, 0);
        expect(read).toBe(0);
      }
    } finally {
      c.close();
    }
  });

  it("単一外側行に対する大量ファンアウト (120 × 8 KB ≒ 960 KB) も 256 KiB 上限でストリーミング完了する", async () => {
    const c = make4WayCluster(77);
    try {
      const e = new SqlEngine(c.client);
      await e.run(`CREATE TABLE l (id INT PRIMARY KEY, k TEXT)`);
      await e.run(`CREATE TABLE r (id INT PRIMARY KEY, k TEXT, body TEXT)`);
      await e.run(`CREATE INDEX r_k ON r (k)`);
      await e.run(`INSERT INTO l VALUES (1, 'hot')`);
      const body = "Z".repeat(8_000);
      await e.begin();
      for (let i = 0; i < 120; i++) await e.run(`INSERT INTO r VALUES (${i}, 'hot', '${body}')`);
      await e.commit();

      const reader = new SqlEngine(c.newClient(), { maxMemoryBytes: 256 * 1024 });
      const lim = await reader.run(`SELECT l.id, length(r.body) FROM l JOIN r ON r.k = l.k WHERE l.id = 1 LIMIT 5`);
      expect(lim.rows).toHaveLength(5);
      const cnt = await reader.run(`SELECT COUNT(*), SUM(length(r.body)) FROM l JOIN r ON r.k = l.k WHERE l.id = 1`);
      expect(cnt.rows).toEqual([
        [
          { tag: "int", value: 120n },
          { tag: "int", value: 960_000n },
        ],
      ]);
    } finally {
      c.close();
    }
  });

  it("乱択 80 クエリで IndexLookupJoin / HashJoin / NO-OPT / SqliteOracle が全件一致する", async () => {
    const env = await setupFourWay(
      [
        `CREATE TABLE a (id INT PRIMARY KEY, k1 INT, k2 TEXT, grp INT)`,
        `CREATE TABLE b (id INT PRIMARY KEY, k1 INT, k2 TEXT, grp INT, v INT, UNIQUE (k1, k2))`,
        `CREATE INDEX b_grp ON b (grp, k1 DESC)`,
      ],
      [
        `INSERT INTO a VALUES
          (1,1,'x',1),(2,1,'x',2),(3,1,'y',1),(4,2,'x',1),(5,NULL,'x',1),
          (6,1,NULL,2),(7,3,'z',3),(8,4,'w',NULL),(9,2,'y',2),(10,NULL,NULL,1)`,
        `INSERT INTO b VALUES
          (1,1,'x',1,10),(2,1,'y',1,20),(3,1,NULL,2,30),(4,2,'x',2,40),
          (5,NULL,'x',1,50),(6,2,'z',1,60),(7,3,'x',3,70),(8,1,NULL,1,80)`,
      ],
    );
    let seed = 20261219;
    const next = () => {
      seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
      return seed / 4294967296;
    };
    const pick = <T,>(arr: readonly T[]) => arr[Math.floor(next() * arr.length)]!;
    const leftPreds = ["a.id <= 6", "a.grp = 1", "a.grp IS NOT NULL", "a.id IN (1, 2, 5, 7)", "a.k1 IS NULL"];
    const ons = [
      "a.k1 = b.k1",
      "b.k1 = a.k1 AND b.k2 = a.k2",
      "a.k1 = b.k1 AND b.grp = 1",
      "a.grp = b.grp AND b.v >= 20",
      "a.k1 = b.k1 AND a.id <> b.id",
      "b.k1 = a.k1 AND a.grp = b.grp AND b.k2 = a.k2",
      "b.id = a.id",
    ];
    const wheres = ["", " AND (b.v IS NULL OR b.v > 15)", " AND b.id IS NOT NULL", " AND a.id % 2 = 1"];
    try {
      for (let i = 0; i < 80; i++) {
        const jt = pick(["INNER", "LEFT"] as const);
        const cols = pick(["a.id, b.id, b.v", "a.id, b.k1", "a.id, a.k2, b.k2, b.grp"] as const);
        const sql = `SELECT ${cols} FROM a ${jt} JOIN b ON ${pick(ons)} WHERE ${pick(leftPreds)}${pick(wheres)}`;
        await env.check(sql, false);
      }
    } finally {
      env.close();
    }
  });
});
