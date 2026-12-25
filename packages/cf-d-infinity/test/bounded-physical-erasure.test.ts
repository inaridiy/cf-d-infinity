// 時間有界の物理消去オラクル & 故障スイッチ再生 (I1 + I7 / Q1 boundedErasure)。
//
// 確定数が世代閉鎖閾値 (genMaxBatches=1024) や .sst 再構築閾値 (sstRebuildWalEntries=4096) に届かない
// 静かな Region でも、上書き・削除された本体行・一意索引キー・TOAST 溢れチャンク・盲目墓標のバイト列が、
// 有界な保守時間経過後に DO SQLite の全表および R2 の全オブジェクト (.sst / .wal) から完全に消えることを検証する。

import { describe, expect, it } from "vitest";
import { encodeUniqueIndexKey } from "../src/codec/key";
import type { CoprocessorPlanBase } from "../src/contracts/phase1";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { readR2Snapshot } from "../src/mpp/r2-snapshot";
import { buildRegionSst, flushRegionWalToR2 } from "../src/r2/wal-sst";
import { RegionMaintenance, type RegionMaintenanceOptions } from "../src/region/maintenance";
import type { SqliteKvBackend } from "../src/storage/backend";
import type { StorageFaults } from "../src/storage/mvcc-store";
import { sqlInt, sqlText } from "../src/value";
import { scanRegionStats } from "../src/split/region-probe";
import { collect, SimCluster } from "./sim/sim-cluster";
import { SqliteBackend } from "./sim/sqlite-backend";

const encoder = new TextEncoder();

function containsSubsequence(haystack: Uint8Array, needle: Uint8Array): boolean {
  if (needle.length === 0) return true;
  if (haystack.length < needle.length) return false;
  outer: for (let i = 0, limit = haystack.length - needle.length; i <= limit; i++) {
    for (let j = 0; j < needle.length; j++) {
      if (haystack[i + j] !== needle[j]) continue outer;
    }
    return true;
  }
  return false;
}

function valueToBytes(v: unknown): Uint8Array | null {
  if (v instanceof Uint8Array) return v;
  if (typeof v === "string") return encoder.encode(v);
  return null;
}

/** Region 群の全 SQLite 内部表と R2 全オブジェクトをバイト走査し、目印が残っている場所を返す。 */
function findCanaryLocations<P extends CoprocessorPlanBase>(c: SimCluster<P>, markerText: string): string[] {
  const needle = encoder.encode(markerText);
  const hits: string[] = [];

  for (const { regionId } of c.meta.routes()) {
    const region = c.region(regionId);
    const db = (region as unknown as { db: SqliteKvBackend }).db;
    const tables = db
      .exec("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")
      .map((r) => r.name as string);
    for (const tbl of tables) {
      const rows = db.exec(`SELECT * FROM "${tbl}"`);
      rows.forEach((row, idx) => {
        for (const [col, val] of Object.entries(row)) {
          const bytes = valueToBytes(val);
          if (bytes && containsSubsequence(bytes, needle)) {
            hits.push(`sqlite:${regionId}:${tbl}[${idx}].${col}`);
          }
        }
      });
    }
  }

  for (const [key, body] of c.r2.objects.entries()) {
    if (containsSubsequence(encoder.encode(key), needle) || containsSubsequence(body, needle)) {
      hits.push(`r2:${key}`);
    }
  }
  return hits;
}

async function drainAllMaintenance<P extends CoprocessorPlanBase>(
  c: SimCluster<P>,
  maintDbs: Map<string, SqliteBackend>,
  horizonMs: number,
  opts: RegionMaintenanceOptions = {},
): Promise<Map<string, number>> {
  const tickCounts = new Map<string, number>();
  const deadlineMs = c.rt.now() + horizonMs;
  while (c.rt.now() <= deadlineMs) {
    let earliestNext: number | null = null;
    for (const { regionId } of c.meta.routes()) {
      let mdb = maintDbs.get(regionId);
      if (!mdb) {
        mdb = new SqliteBackend();
        maintDbs.set(regionId, mdb);
      }
      const m = new RegionMaintenance(regionId, () => c.region(regionId), c.r2, mdb, c.rt, {
        meta: () => c.metaRpc,
        tx: () => c.txRpc,
        ...opts,
      });
      const rep = await m.tick();
      tickCounts.set(regionId, (tickCounts.get(regionId) ?? 0) + 1);
      if (rep.nextAtMs !== null) {
        earliestNext = earliestNext === null ? rep.nextAtMs : Math.min(earliestNext, rep.nextAtMs);
      }
    }
    if (earliestNext === null) break;
    const stepMs = Math.max(1_000, earliestNext - c.rt.now());
    await c.rt.advanceBy(stepMs);
  }
  return tickCounts;
}

describe("時間有界の物理消去 (Q1 boundedErasure)", () => {
  it("静かな複数 Region でも、削除・上書き・TOAST・盲目墓標の目印バイトが有界アラーム回数内で DO SQLite と R2 から完全消滅する", async () => {
    const c = new SimCluster({
      regions: 2,
      indexCuts: [],
      genMaxBatches: 1024,
      sstLeaseMs: 60_000,
      coprocessorRunner: runV2Coprocessor,
    });
    const maintDbs = new Map<string, SqliteBackend>();
    try {
      const engine = new SqlEngine(c.client);
      await engine.run(
        "CREATE TABLE users (id TEXT NOT NULL PRIMARY KEY, email TEXT NOT NULL UNIQUE, token TEXT NOT NULL, notes TEXT NOT NULL)",
      );

      const deletedEmail = "CANARY_DELETED_EMAIL_alice_secret@example.invalid";
      const deletedToken = "CANARY_DELETED_SESSION_TOKEN_99f8e7d6c5b4a3";
      const toastMarker = "CANARY_DELETED_TOAST_CHUNK_PAYLOAD_77112233";
      const deletedToastNotes = `${toastMarker}:` + "X".repeat(90_000) + `:${toastMarker}`;

      const oldOverwrittenToken = "CANARY_OVERWRITTEN_OLD_TOKEN_112233445566";
      const liveToken = "LIVE_BOB_CURRENT_TOKEN_keep";
      const liveEmail = "bob_live@example.invalid";

      await engine.run("INSERT INTO users VALUES (?, ?, ?, ?)", [
        sqlText("u-alice"),
        sqlText(deletedEmail),
        sqlText(deletedToken),
        sqlText(deletedToastNotes),
      ]);
      await engine.run("INSERT INTO users VALUES (?, ?, ?, ?)", [
        sqlText("u-bob"),
        sqlText(liveEmail),
        sqlText(oldOverwrittenToken),
        sqlText("bob-short-note"),
      ]);

      for (const { regionId } of c.meta.routes()) {
        await flushRegionWalToR2(c.rpc, c.r2, regionId);
        await buildRegionSst(c.rpc, c.r2, regionId, `init-${regionId}`);
      }
      expect(findCanaryLocations(c, deletedEmail).length).toBeGreaterThan(0);
      expect(findCanaryLocations(c, toastMarker).length).toBeGreaterThan(0);

      await engine.run("DELETE FROM users WHERE id = ?", [sqlText("u-alice")]);
      await engine.run("UPDATE users SET token = ? WHERE id = ?", [sqlText(liveToken), sqlText("u-bob")]);

      const blindMarker = "CANARY_BLIND_TOMBSTONE_ghost@example.invalid";
      const blindKey = encodeUniqueIndexKey(1, 1, [sqlText(blindMarker)], []);
      for (const r of c.meta.routes()) {
        if (
          Buffer.compare(Buffer.from(blindKey), Buffer.from(r.span.startKey)) >= 0 &&
          Buffer.compare(Buffer.from(blindKey), Buffer.from(r.span.endKey)) < 0
        ) {
          const reg = c.region(r.regionId);
          reg.store.applyCommitBatch(reg.issue(), [{ kind: "delete", key: blindKey }]);
        }
      }
      expect(findCanaryLocations(c, blindMarker).length).toBeGreaterThan(0);

      const ticks = await drainAllMaintenance(c, maintDbs, 120 * 60_000);

      expect(findCanaryLocations(c, deletedEmail)).toEqual([]);
      expect(findCanaryLocations(c, deletedToken)).toEqual([]);
      expect(findCanaryLocations(c, toastMarker)).toEqual([]);
      expect(findCanaryLocations(c, oldOverwrittenToken)).toEqual([]);
      expect(findCanaryLocations(c, blindMarker)).toEqual([]);

      // 60 分待機中に 30 秒ごとの無駄な空振り起動を繰り返さないこと。
      for (const count of ticks.values()) {
        expect(count).toBeLessThanOrEqual(30);
      }

      const expectedRows = [[sqlText("u-bob"), sqlText(liveEmail), sqlText(liveToken), sqlText("bob-short-note")]];
      const res = await engine.run("SELECT id, email, token, notes FROM users ORDER BY id");
      expect(res.rows).toEqual(expectedRows);

      const mppRes = await c.mpp().run("SELECT id, email, token, notes FROM users ORDER BY id");
      expect(mppRes.rows).toEqual(expectedRows);
    } finally {
      for (const mdb of maintDbs.values()) mdb.close();
      c.close();
    }
  });

  it("DROP COLUMN は消した列の値を消さない。全ての行を 1 度更新すれば、そこから有界に消える", async () => {
    const c = new SimCluster({ regions: 2, indexCuts: [], genMaxBatches: 1024, sstLeaseMs: 60_000, coprocessorRunner: runV2Coprocessor });
    const maintDbs = new Map<string, SqliteBackend>();
    try {
      const engine = new SqlEngine(c.client);
      const inline = "CANARY_DROPPED_COLUMN_INLINE_4b1d";
      const chunk = "CANARY_DROPPED_COLUMN_CHUNK_9e27";
      await engine.run("CREATE TABLE t (id INTEGER PRIMARY KEY, secret TEXT, big TEXT, n INTEGER)");
      await engine.run("INSERT INTO t VALUES (1, ?1, ?2, 1), (2, ?1, 'b', 1), (3, 'c', ?2, 1)", [sqlText(inline), sqlText(chunk + "X".repeat(90_000))]);
      await engine.run("ALTER TABLE t DROP COLUMN secret");
      await engine.run("ALTER TABLE t DROP COLUMN big");

      // 文書に書いた制限: 行を書き直さない限り、保守がどれだけ進んでも値は残る。
      await drainAllMaintenance(c, maintDbs, 60 * 60_000);
      expect(findCanaryLocations(c, inline).length).toBeGreaterThan(0);
      expect(findCanaryLocations(c, chunk).length).toBeGreaterThan(0);

      // 文書に書いた手順: 値の変わらない UPDATE でも行は書き直され、消した列の値とチャンクが前の版になる。
      await engine.run("UPDATE t SET n = n");
      await drainAllMaintenance(c, maintDbs, 120 * 60_000);
      expect(findCanaryLocations(c, inline)).toEqual([]);
      expect(findCanaryLocations(c, chunk)).toEqual([]);
      expect((await engine.run("SELECT * FROM t ORDER BY id")).rows).toEqual([1n, 2n, 3n].map((id) => [sqlInt(id), sqlInt(1n)]));
    } finally {
      for (const mdb of maintDbs.values()) mdb.close();
      c.close();
    }
  });

  it("消去完了前に Split (P -> L, R) が起きても、子 Region が消去義務と退役祖先の R2 回収を引き継いで完全消滅させる", async () => {
    const c = new SimCluster({
      regions: 1,
      genMaxBatches: 1024,
      sstLeaseMs: 30_000,
      coprocessorRunner: runV2Coprocessor,
    });
    const maintDbs = new Map<string, SqliteBackend>();
    try {
      const engine = new SqlEngine(c.client);
      await engine.run("CREATE TABLE items (id TEXT NOT NULL PRIMARY KEY, secret TEXT NOT NULL)");
      const deletedSecret = "CANARY_SPLIT_INHERITED_SECRET_88776655";
      await engine.run("INSERT INTO items VALUES (?, ?)", [sqlText("a-del"), sqlText(deletedSecret)]);
      await engine.run("INSERT INTO items VALUES (?, ?)", [sqlText("m-keep-1"), sqlText("keep-1")]);
      await engine.run("INSERT INTO items VALUES (?, ?)", [sqlText("z-keep-2"), sqlText("keep-2")]);

      await flushRegionWalToR2(c.rpc, c.r2, "r0");
      await buildRegionSst(c.rpc, c.r2, "r0", "pre-split-sst");
      await engine.run("DELETE FROM items WHERE id = ?", [sqlText("a-del")]);

      // 保守期限が来る前に推奨分割キーで P -> L, R に分割する。
      const stats = await scanRegionStats(c.rpc, "r0");
      expect(stats.suggestedSplitKey).not.toBeNull();
      await c.splitter().splitRegion("r0", stats.suggestedSplitKey!, "split-before-erase");
      expect(c.meta.routes()).toHaveLength(2);

      await drainAllMaintenance(c, maintDbs, 90 * 60_000, { eraseRetentionMs: 5 * 60_000 });

      expect(findCanaryLocations(c, deletedSecret)).toEqual([]);
      const rows = (await engine.run("SELECT id, secret FROM items ORDER BY id")).rows;
      expect(rows).toEqual([
        [sqlText("m-keep-1"), sqlText("keep-1")],
        [sqlText("z-keep-2"), sqlText("keep-2")],
      ]);
    } finally {
      for (const mdb of maintDbs.values()) mdb.close();
      c.close();
    }
  });

  it("Q6 のスナップショット pin 保持中は削除前の旧版を守り、pin 解放後に DO SQLite と R2 から完全消去する", async () => {
    const c = new SimCluster({
      regions: 1,
      genMaxBatches: 1024,
      sstLeaseMs: 10_000,
      coprocessorRunner: runV2Coprocessor,
    });
    const maintDbs = new Map<string, SqliteBackend>();
    try {
      const engine = new SqlEngine(c.client);
      await engine.run("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL)");
      const pinnedSecret = "CANARY_PINNED_HISTORICAL_ROW_55443322";
      await engine.run("INSERT INTO notes VALUES (1, ?)", [sqlText(pinnedSecret)]);
      await flushRegionWalToR2(c.rpc, c.r2, "r0");
      await buildRegionSst(c.rpc, c.r2, "r0", "pinned-base");

      const route = c.meta.routes()[0]!;
      const pinTs = c.region("r0").issue();
      const acq = await c.rpc("r0", "acquireSnapshotPin", {
        pinId: "long-analytical-query",
        pinTs,
        spans: [route.span],
        expiresAtMs: c.rt.now() + 25 * 60_000,
        maxWalEntries: 1024,
        maxTailBytes: 1 << 20,
        buildId: "unused-build",
        routeEpoch: route.routeEpoch,
        schemaEpoch: c.meta.getCatalog().schemaEpoch,
      });
      expect(acq.status).toBe("ok");
      if (acq.status !== "ok") throw new Error("expected pin ok");

      await engine.run("DELETE FROM notes WHERE id = 1");

      // 消去期限 (5 分) を過ぎても、pin の有効期限内 (15 分時点) では旧版が R2 から読めること。
      await c.rt.advanceBy(15 * 60_000);
      const mdb = new SqliteBackend();
      maintDbs.set("r0", mdb);
      const m = new RegionMaintenance("r0", () => c.region("r0"), c.r2, mdb, c.rt, {
        meta: () => c.metaRpc,
        tx: () => c.txRpc,
        eraseRetentionMs: 5 * 60_000,
      });
      await m.tick();
      const snapChunks = await collect(readR2Snapshot(c.r2, acq.snapshot, { spans: [route.span] }));
      expect(snapChunks.reduce((n, ch) => n + ch.entries.length, 0)).toBe(1);

      // pin 解放後、残りの保守を進めると DO SQLite と R2 の両方から完全に消えること。
      await c.rpc("r0", "releaseSnapshotPin", "long-analytical-query");
      await drainAllMaintenance(c, maintDbs, 60 * 60_000, { eraseRetentionMs: 5 * 60_000 });
      expect(findCanaryLocations(c, pinnedSecret)).toEqual([]);
    } finally {
      for (const mdb of maintDbs.values()) mdb.close();
      c.close();
    }
  });

  it("OLTP_RETENTION_MS より短い間隔で連続的に上書きが続いても、最初の削除済み秘密が飢餓せず有界時間内に消滅する", async () => {
    const c = new SimCluster({
      regions: 1,
      genMaxBatches: 1024,
      sstLeaseMs: 10_000,
      coprocessorRunner: runV2Coprocessor,
    });
    const mdb = new SqliteBackend();
    try {
      const engine = new SqlEngine(c.client);
      await engine.run("CREATE TABLE sessions (id INTEGER PRIMARY KEY, token TEXT NOT NULL)");
      const firstToken = "CANARY_TRICKLE_FIRST_TOKEN_11223344";
      await engine.run("INSERT INTO sessions VALUES (1, ?)", [sqlText(firstToken)]);
      await engine.run("INSERT INTO sessions VALUES (2, 'rotating-0')");
      await flushRegionWalToR2(c.rpc, c.r2, "r0");
      await buildRegionSst(c.rpc, c.r2, "r0", "trickle-base");

      const m = new RegionMaintenance("r0", () => c.region("r0"), c.r2, mdb, c.rt, {
        meta: () => c.metaRpc,
        tx: () => c.txRpc,
      });

      // t=0 で firstToken を削除したのち、60 秒ごと (< OLTP_RETENTION_MS = 120 秒) に別行を上書きし続ける。
      await engine.run("DELETE FROM sessions WHERE id = 1");
      await m.tick();
      for (let step = 1; step <= 8; step++) {
        await c.rt.advanceBy(60_000);
        await engine.run("UPDATE sessions SET token = ? WHERE id = 2", [sqlText(`rotating-${step}`)]);
        await m.tick();
      }
      // 8 分経過時点で後続書込が続いていても、t=0 で削除した firstToken は DO SQLite と R2 から完全に消えていること。
      expect(findCanaryLocations(c, firstToken)).toEqual([]);
    } finally {
      mdb.close();
      c.close();
    }
  });

  describe("Q1 boundedErasure の故障スイッチ", () => {
    async function runFaultScenario(
      fault: keyof Pick<
        StorageFaults,
        "eraseNoTimeSeal" | "eraseUndoOnlyLowWater" | "eraseSstBeforeDoGc" | "eraseSettleBeforeR2Sweep"
      >,
      enabled: boolean,
    ): Promise<boolean> {
      const c = new SimCluster({
        regions: 1,
        genMaxBatches: 1024,
        // settleBeforeR2Sweep では新しい .sst が建った時点で旧 .sst の猶予がまだ生きている状況を作る。
        sstLeaseMs: fault === "eraseSettleBeforeR2Sweep" ? 20 * 60_000 : 10_000,
        coprocessorRunner: runV2Coprocessor,
        faults: { [fault]: enabled },
      });
      const maintDbs = new Map<string, SqliteBackend>();
      try {
        const marker = `CANARY_FAULT_${fault}_998877`;
        if (fault === "eraseUndoOnlyLowWater") {
          // 旧版を 1 件も作らない盲目墓標のみの世代。
          await buildRegionSst(c.rpc, c.r2, "r0", "init-empty");
          const reg = c.region("r0");
          const blindKey = encodeUniqueIndexKey(1, 1, [sqlText(marker)], []);
          reg.store.applyCommitBatch(reg.issue(), [{ kind: "delete", key: blindKey }]);
        } else {
          const engine = new SqlEngine(c.client);
          await engine.run("CREATE TABLE t (id TEXT NOT NULL PRIMARY KEY, v TEXT NOT NULL)");
          await engine.run("INSERT INTO t VALUES ('k1', ?)", [sqlText(marker)]);
          await engine.run("INSERT INTO t VALUES ('k2', 'survivor')");
          await flushRegionWalToR2(c.rpc, c.r2, "r0");
          await buildRegionSst(c.rpc, c.r2, "r0", "init-with-secret");

          if (fault === "eraseSstBeforeDoGc") {
            // 消去期限 (1 分) が保持期間 OLTP_RETENTION_MS (2 分) より先に来ても、DO 側回収を待ってから .sst を建てること。
            await engine.run("DELETE FROM t WHERE id = 'k1'");
            await drainAllMaintenance(c, maintDbs, 60 * 60_000, { eraseRetentionMs: 60_000 });
            return findCanaryLocations(c, marker).length === 0;
          }

          await engine.run("DELETE FROM t WHERE id = 'k1'");
        }

        await drainAllMaintenance(c, maintDbs, 60 * 60_000, { eraseRetentionMs: 5 * 60_000 });
        return findCanaryLocations(c, marker).length === 0;
      } finally {
        for (const mdb of maintDbs.values()) mdb.close();
        c.close();
      }
    }

    for (const fault of [
      "eraseNoTimeSeal",
      "eraseUndoOnlyLowWater",
      "eraseSstBeforeDoGc",
      "eraseSettleBeforeR2Sweep",
    ] as const) {
      it(`Q1 ${fault} → physicalErasureComplete`, async () => {
        expect(await runFaultScenario(fault, false), `${fault}=false`).toBe(true);
        expect(await runFaultScenario(fault, true), `${fault}=true`).toBe(false);
      });
    }
  });
});
