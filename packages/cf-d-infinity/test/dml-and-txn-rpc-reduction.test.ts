// [DINF-R2A] DML 冗長書込/読取の省略・allocateRowid 遅延・取引内点読取キャッシュ・
// 複数スパン IndexLookup 束ね実行の境界・不変条件 (I2 / I5 / Q4) テスト。

import { describe, expect, it } from "vitest";
import { KEY_PREFIX_GLOBAL_INDEX, KEY_PREFIX_UNIQUE_INDEX } from "../src/codec/key";
import { ConflictError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { RegionMethod, RegionRpc } from "../src/region/region-kernel";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { DistributedTxnClient } from "../src/txn/txn-client";
import { sqlInt, sqlText } from "../src/value";
import { SqliteOracle } from "./oracle/sqlite-oracle";
import { spansFromCuts } from "./sim/region-cuts";
import { SimCluster } from "./sim/sim-cluster";

function makeSplitCluster(seed = 1) {
  return new SimCluster<V2CoprocessorPlan>({
    seed,
    regions: 1,
    regionSpans: spansFromCuts([
      Uint8Array.of(KEY_PREFIX_GLOBAL_INDEX),
      Uint8Array.of(KEY_PREFIX_UNIQUE_INDEX),
    ]),
    coprocessorRunner: runV2Coprocessor,
  });
}

function withRpcLog(c: SimCluster<V2CoprocessorPlan>) {
  const calls: string[] = [];
  const writeKeysByRegion = new Map<string, number>();
  const rpc = (async (regionId: string, method: RegionMethod, ...args: unknown[]) => {
    calls.push(`${regionId}:${method}`);
    if (method === "prepare2pc" || method === "commit1pc") {
      const req = args[0] as { writeOps?: unknown[] };
      writeKeysByRegion.set(regionId, (writeKeysByRegion.get(regionId) ?? 0) + (req.writeOps?.length ?? 0));
    }
    return (c.rpc as (...a: unknown[]) => Promise<unknown>)(regionId, method, ...args);
  }) as RegionRpc;
  const client = new DistributedTxnClient({
    runtime: c.rt,
    rpc,
    meta: c.metaRpc,
    tx: c.txRpc,
    cache: c.workers[0]!,
  });
  return { client, calls, writeKeysByRegion };
}

describe("[DINF-R2A] 冗長 RPC / 書込省略の安全性と境界条件", () => {
  it("public 索引: 値不変は省略、COLLATE NOCASE 大文字小文字変更と部分索引の反転は必ず書く", async () => {
    const c = makeSplitCluster();
    const o = new SqliteOracle();
    try {
      const ddl = [
        `CREATE TABLE t (id INTEGER PRIMARY KEY, u TEXT COLLATE NOCASE UNIQUE, g TEXT, active INT, note TEXT)`,
        `CREATE INDEX t_g ON t (g)`,
        `CREATE UNIQUE INDEX t_part ON t (g) WHERE active = 1`,
      ];
      const admin = new SqlEngine(c.client);
      for (const s of ddl) {
        await admin.run(s);
        o.run(s);
      }
      await admin.run(`INSERT INTO t VALUES (1, 'abc', 'k1', 1, 'v0'), (2, NULL, 'k2', 0, 'v0')`);
      o.run(`INSERT INTO t VALUES (1, 'abc', 'k1', 1, 'v0'), (2, NULL, 'k2', 0, 'v0')`);

      // 1. 非索引列のみ更新 -> g/・u/ へ writeOp 0 件 (1PC で r0 のみ!)
      const { client, calls, writeKeysByRegion } = withRpcLog(c);
      const e = new SqlEngine(client);
      await e.run(`UPDATE t SET note = 'v1' WHERE id = 1`);
      o.run(`UPDATE t SET note = 'v1' WHERE id = 1`);
      expect(writeKeysByRegion.get("r1") ?? 0).toBe(0);
      expect(writeKeysByRegion.get("r2") ?? 0).toBe(0);
      expect(calls.filter((x) => x.includes("prepare2pc"))).toHaveLength(0);

      // NULL 一意キー行の非索引列更新も u/ へ writeOp 0 件
      calls.length = 0;
      writeKeysByRegion.clear();
      await e.run(`UPDATE t SET note = 'v2' WHERE id = 2`);
      o.run(`UPDATE t SET note = 'v2' WHERE id = 2`);
      expect(writeKeysByRegion.get("r2") ?? 0).toBe(0);

      // 2. COLLATE NOCASE の値ケース変更 ('abc' -> 'ABC') はキー同値でも値 (payload) が変わるため u/ へ書く
      writeKeysByRegion.clear();
      await e.run(`UPDATE t SET u = 'ABC' WHERE id = 1`);
      o.run(`UPDATE t SET u = 'ABC' WHERE id = 1`);
      expect(writeKeysByRegion.get("r2") ?? 0).toBe(1);
      // カバーリング読みで新しい 'ABC' が見える
      expect((await e.run(`SELECT u FROM t WHERE u = 'abc'`)).rows).toEqual(o.run(`SELECT u FROM t WHERE u = 'abc'`).rows);

      // 3. 部分一意索引の述語反転: id=1 を active=0 にすると k1 が解放され、id=2 を (k1, active=1) にできる
      await e.run(`UPDATE t SET active = 0 WHERE id = 1`);
      o.run(`UPDATE t SET active = 0 WHERE id = 1`);
      await e.run(`UPDATE t SET g = 'k1', active = 1 WHERE id = 2`);
      o.run(`UPDATE t SET g = 'k1', active = 1 WHERE id = 2`);
      // 再度 id=1 を active=1 に戻すと重複で拒否される
      await expect(e.run(`UPDATE t SET active = 1 WHERE id = 1`)).rejects.toThrow(/UNIQUE constraint failed/);
    } finally {
      o.close();
      c.close();
    }
  });

  it("public 一意索引の ON CONFLICT DO NOTHING は衝突時に d/ 行を読まず、並行 DELETE とは SSI で競合する", async () => {
    const c = makeSplitCluster();
    try {
      const admin = new SqlEngine(c.client);
      await admin.run(`CREATE TABLE b (owner_id TEXT NOT NULL PRIMARY KEY, plan TEXT NOT NULL)`);
      await admin.run(`INSERT INTO b VALUES ('u1', 'pro')`);

      // 衝突時の DO NOTHING: 主キーの項目 (行と同じ d/ の r0 にある) を読む RPC が 1 回だけ。行は読まず、allocateRowid も 0 回。
      // 入れることになったときの rowid の空きは、同じ RPC に相乗りして読む (新しい行の往復が 1 つ減る。RPC は増えない)。
      const { client, calls } = withRpcLog(c);
      const e = new SqlEngine(client);
      const res = await e.run(`INSERT INTO b VALUES ('u1', 'free') ON CONFLICT (owner_id) DO NOTHING`);
      expect(res.changes).toBe(0);
      expect(calls).toEqual(["r0:batchGet"]);

      // 並行 SSI: T1 が DO NOTHING で 'u1' の u/ を読み別行へ書く間に T2 が 'u1' を DELETE すると T1 は ConflictError
      await admin.run(`CREATE TABLE log (id INTEGER PRIMARY KEY, msg TEXT)`);
      const t1 = new SqlEngine(c.newClient());
      const t2 = new SqlEngine(c.newClient());
      await t1.begin();
      await t1.run(`INSERT INTO b VALUES ('u1', 'free') ON CONFLICT (owner_id) DO NOTHING`);
      await t1.run(`INSERT INTO log VALUES (1, 'saw-u1')`);
      await t2.run(`DELETE FROM b WHERE owner_id = 'u1'`);
      await expect(t1.commit()).rejects.toThrow(ConflictError);
    } finally {
      c.close();
    }
  });

  it("allocateRowid 遅延: 衝突時は採番せず、非衝突・excluded.id 参照・明示値エラーは SQLite と一致する", async () => {
    const c = makeSplitCluster();
    const o = new SqliteOracle();
    try {
      const admin = new SqlEngine(c.client);
      await admin.run(`CREATE TABLE t (id INTEGER PRIMARY KEY, u TEXT NOT NULL UNIQUE, note TEXT)`);
      o.run(`CREATE TABLE t (id INTEGER PRIMARY KEY, u TEXT NOT NULL UNIQUE, note TEXT)`);
      await admin.run(`INSERT INTO t (u, note) VALUES ('a', 'init')`);
      o.run(`INSERT INTO t (u, note) VALUES ('a', 'init')`);

      const { client, calls } = withRpcLog(c);
      const e = new SqlEngine(client);
      // 衝突 DO NOTHING -> r2:get のみ、r0:get (allocateRowid) なし、lastInsertRowid は null
      const r1 = await e.run(`INSERT INTO t (u, note) VALUES ('a', 'x') ON CONFLICT (u) DO NOTHING`);
      expect(r1.changes).toBe(0);
      expect(r1.lastInsertRowid).toBeNull();
      expect(calls.filter((x) => x.startsWith("r0:"))).toHaveLength(0);

      // 非衝突 INSERT -> 採番され lastInsertRowid が返る
      const r2 = await e.run(`INSERT INTO t (u, note) VALUES ('b', 'ok') ON CONFLICT (u) DO NOTHING`);
      expect(r2.changes).toBe(1);
      expect(r2.lastInsertRowid).toBe(2n);

      // excluded.id 参照ありの DO UPDATE (非 null の採番済み id が入る、例外にならない)
      const r3 = await e.run(
        `INSERT INTO t (u, note) VALUES ('a', 'y') ON CONFLICT (u) DO UPDATE SET note = CASE WHEN excluded.id IS NOT NULL THEN 'has-id' ELSE 'null' END`,
      );
      expect(r3.changes).toBe(1);

      // サブクエリ内で excluded.id を参照する場合も安全に採番される
      const r4 = await e.run(
        `INSERT INTO t (u, note) VALUES ('a', 'z') ON CONFLICT (u) DO UPDATE SET note = 'sub' WHERE (SELECT excluded.id IS NOT NULL)`,
      );
      expect(r4.changes).toBe(1);

      // 明示 IPK の非整数は従来どおり datatype mismatch
      await expect(
        e.run(`INSERT INTO t (id, u, note) VALUES ('bad', 'a', 'z') ON CONFLICT (u) DO NOTHING`),
      ).rejects.toThrow(/datatype mismatch/);
    } finally {
      o.close();
      c.close();
    }
  });

  it("取引内 pointCache: 再読取 0 RPC・返却配列破壊耐性・recordReadSpan 昇格・SAVEPOINT・64 KiB 超非キャッシュ", async () => {
    const c = makeSplitCluster();
    try {
      const k1 = Uint8Array.from([0x64, 0x00, 0x00, 0x00, 0x01, 0x01]);
      const kMiss = Uint8Array.from([0x64, 0x00, 0x00, 0x00, 0x01, 0x02]);
      const kBig = Uint8Array.from([0x64, 0x00, 0x00, 0x00, 0x01, 0x03]);
      const kWrite = Uint8Array.from([0x64, 0x00, 0x00, 0x00, 0x01, 0x04]);
      const bigVal = new Uint8Array(70_000).fill(7);

      const init = await c.client.begin();
      init.stageWrites([
        { kind: "put", key: k1, value: Uint8Array.from([1, 2, 3]) },
        { kind: "put", key: kBig, value: bigVal },
      ]);
      await init.commit();

      const { client, calls } = withRpcLog(c);
      const txn = await client.begin();
      // recordReadSpan: false で 1 回目取得 -> 返却配列を破壊してもキャッシュは無傷
      const v1 = await txn.getPoint(k1, { recordReadSpan: false });
      expect(v1).toEqual(Uint8Array.from([1, 2, 3]));
      v1![0] = 99;
      expect(calls).toHaveLength(1);

      // recordReadSpan: true で 2 回目取得 -> 0 RPC だが ReadSpan に昇格する
      const v2 = await txn.getPoint(k1);
      expect(v2).toEqual(Uint8Array.from([1, 2, 3]));
      expect(calls).toHaveLength(1);

      // batchGet でもヒットし、null ミスも 1 回だけ読んでキャッシュされる
      const b1 = await txn.batchGet([k1, kMiss]);
      expect(b1[0]).toEqual(Uint8Array.from([1, 2, 3]));
      expect(b1[1]).toBeNull();
      expect(calls).toHaveLength(2);
      expect(await txn.getPoint(kMiss)).toBeNull();
      expect(calls).toHaveLength(2);

      // SAVEPOINT で上書き -> ロールバック後もキャッシュから確定版を 0 RPC で返す
      const sp = txn.createSavepoint();
      txn.stageWrites([{ kind: "put", key: k1, value: Uint8Array.from([9]) }]);
      expect(await txn.getPoint(k1)).toEqual(Uint8Array.from([9]));
      txn.rollbackToSavepoint(sp);
      expect(await txn.getPoint(k1)).toEqual(Uint8Array.from([1, 2, 3]));
      expect(calls).toHaveLength(2);

      // 64 KiB 超はキャッシュしない (2 回とも RPC が飛ぶ)
      expect((await txn.getPoint(kBig))?.byteLength).toBe(70_000);
      expect((await txn.getPoint(kBig))?.byteLength).toBe(70_000);
      expect(calls).toHaveLength(4);

      // 別取引が k1 を変更 -> ReadSpan 昇格が効いていれば ConflictError
      const other = await c.newClient().begin();
      other.stageWrites([{ kind: "put", key: k1, value: Uint8Array.from([4, 5, 6]) }]);
      await other.commit();

      txn.stageWrites([{ kind: "put", key: kWrite, value: Uint8Array.from([1]) }]);
      await expect(txn.commit()).rejects.toThrow(ConflictError);
    } finally {
      c.close();
    }
  });

  it("IN (20) の非カバーリング IndexLookup は scan 20 回ではなく Region あたり execCoprocessor 1 回に束ねられ、RYOW と逆順も一致する", async () => {
    const c = makeSplitCluster();
    const o = new SqliteOracle();
    try {
      const admin = new SqlEngine(c.client);
      await admin.run(`CREATE TABLE tags (id INT PRIMARY KEY, paper_id TEXT NOT NULL, name TEXT NOT NULL)`);
      await admin.run(`CREATE INDEX tags_paper ON tags (paper_id)`);
      o.run(`CREATE TABLE tags (id INT PRIMARY KEY, paper_id TEXT NOT NULL, name TEXT NOT NULL)`);
      o.run(`CREATE INDEX tags_paper ON tags (paper_id)`);

      await admin.begin();
      for (let i = 0; i < 60; i++) {
        const pid = `p${String(i).padStart(2, "0")}`;
        await admin.run(`INSERT INTO tags VALUES (?, ?, ?)`, [sqlInt(BigInt(i)), sqlText(pid), sqlText(`t${i}`)]);
        o.run(`INSERT INTO tags VALUES (${i}, '${pid}', 't${i}')`);
      }
      await admin.commit();

      const in20 = Array.from({ length: 20 }, (_, i) => `'p${String(i * 2).padStart(2, "0")}'`).join(",");
      const sql = `SELECT paper_id, name FROM tags WHERE paper_id IN (${in20}) ORDER BY paper_id DESC`;

      const { client, calls } = withRpcLog(c);
      const e = new SqlEngine(client);
      const res = await e.run(sql);
      expect(res.rows).toEqual(o.run(sql).rows);
      // g/ (r1) へ execCoprocessor 1 回 + d/ (r0) へ batchGet 1 回、scan は 0 回
      expect(calls.filter((x) => x.endsWith(":scan"))).toHaveLength(0);
      expect(calls.filter((x) => x === "r1:execCoprocessor")).toHaveLength(1);
      expect(calls.filter((x) => x === "r0:batchGet")).toHaveLength(1);

      // 未確定書込あり (RYOW) でも scanKv フォールバックで SqliteOracle と一致
      await e.begin();
      o.run(`BEGIN`);
      await e.run(`INSERT INTO tags VALUES (999, 'p04', 'staged')`);
      o.run(`INSERT INTO tags VALUES (999, 'p04', 'staged')`);
      await e.run(`DELETE FROM tags WHERE id = 2`);
      o.run(`DELETE FROM tags WHERE id = 2`);
      const sqlOrd = `SELECT paper_id, name FROM tags WHERE paper_id IN (${in20}) ORDER BY paper_id DESC, name ASC`;
      expect((await e.run(sqlOrd)).rows).toEqual(o.run(sqlOrd).rows);
      await e.rollback();
      o.run(`ROLLBACK`);
    } finally {
      o.close();
      c.close();
    }
  });

  it("pointCache は uncertainty_bump による readTs 昇格時に全消去される", async () => {
    const c = makeSplitCluster();
    try {
      const k1 = Uint8Array.from([0x64, 0x00, 0x00, 0x00, 0x01, 0x10]);
      const k3 = Uint8Array.from([0x75, 0x00, 0x00, 0x00, 0x01, 0x11]); // r2 (u/)
      const init = await c.client.begin();
      init.stageWrites([{ kind: "put", key: k1, value: Uint8Array.from([1]) }]);
      await init.commit();

      const { client, calls } = withRpcLog(c);
      const txn = await client.begin();
      expect(await txn.getPoint(k1)).toEqual(Uint8Array.from([1]));
      const beforeBump = calls.length;

      // 別 Region r2 (k3) を不確実性窓内で更新してから k3 を読むと uncertainty_bump -> raise() が走る
      const other = await c.newClient().begin();
      other.stageWrites([{ kind: "put", key: k3, value: Uint8Array.from([3]) }]);
      await other.commit();
      expect(await txn.getPoint(k3)).toEqual(Uint8Array.from([3]));
      const afterBump = calls.length;
      expect(calls.slice(beforeBump)).toContain("r0:refresh");

      // pointCache が消去されたため、次の k1 読取は再度 r0:get を送る (値は変わらず 1)
      expect(await txn.getPoint(k1)).toEqual(Uint8Array.from([1]));
      expect(calls.slice(afterBump)).toEqual(["r0:get"]);
      await txn.rollback();
    } finally {
      c.close();
    }
  });
});
