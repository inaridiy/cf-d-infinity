// 時間有界の物理消去オラクル (I1 + I7 / Q1 boundedErasure)。
//
// 確定数が世代閉鎖閾値 (genMaxBatches=1024) や .sst 再構築閾値 (sstRebuildWalEntries=4096) に届かない
// 静かな Region でも、上書き・削除された本体行・一意索引キー・TOAST 溢れチャンク・盲目墓標のバイト列が、
// 有界な保守時間経過後に DO SQLite の全表および R2 の全オブジェクト (.sst / .wal) から完全に消えることを検証する。

import { describe, expect, it } from "vitest";
import { encodeUniqueIndexKey } from "../../src/codec/key";
import { runV2Coprocessor } from "../../src/exec/coprocessor";
import { SqlEngine } from "../../src/exec/engine";
import { readR2Snapshot } from "../../src/mpp/r2-snapshot";
import { buildRegionSst, flushRegionWalToR2 } from "../../src/r2/wal-sst";
import { RegionMaintenance } from "../../src/region/maintenance";
import type { SqliteKvBackend } from "../../src/storage/backend";
import { sqlText } from "../../src/value";
import { collect, SimCluster } from "../sim/sim-cluster";
import { SqliteBackend } from "../sim/sqlite-backend";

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
function findCanaryLocations(c: SimCluster, markerText: string): string[] {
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

describe("時間有界の物理消去 (Q1 boundedErasure)", () => {
  it("静かな複数 Region でも、削除・上書き・TOAST・盲目墓標の目印バイトが DO SQLite と R2 から有界時間内に完全消滅する", async () => {
    const c = new SimCluster({
      regions: 2,
      indexCuts: [],
      genMaxBatches: 1024,
      sstLeaseMs: 60_000,
      coprocessorRunner: runV2Coprocessor,
    });
    const maintDbs: SqliteBackend[] = [];
    try {
      const engine = new SqlEngine(c.client);
      await engine.run(
        "CREATE TABLE users (id TEXT NOT NULL PRIMARY KEY, email TEXT NOT NULL UNIQUE, token TEXT NOT NULL, notes TEXT NOT NULL)",
      );

      const deletedEmail = "CANARY_DELETED_EMAIL_alice_secret@example.invalid";
      const deletedToken = "CANARY_DELETED_SESSION_TOKEN_99f8e7d6c5b4a3";
      const toastMarker = "CANARY_DELETED_TOAST_CHUNK_PAYLOAD_77112233";
      // 64 KiB を超えて K_overflow (TOAST) へ分割格納される長文列。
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

      // 削除前の初期状態が全 Region で R2 の .sst と .wal に書き出されている状態を作る。
      for (const { regionId } of c.meta.routes()) {
        await flushRegionWalToR2(c.rpc, c.r2, regionId);
        await buildRegionSst(c.rpc, c.r2, regionId, `init-${regionId}`);
      }
      expect(findCanaryLocations(c, deletedEmail).length).toBeGreaterThan(0);
      expect(findCanaryLocations(c, toastMarker).length).toBeGreaterThan(0);

      // 1) alice を退会削除、2) bob のトークンを上書き、3) 旧版のない一意キーに盲目墓標を書く。
      await engine.run("DELETE FROM users WHERE id = ?", [sqlText("u-alice")]);
      await engine.run("UPDATE users SET token = ? WHERE id = ?", [sqlText(liveToken), sqlText("u-bob")]);

      const blindMarker = "CANARY_BLIND_TOMBSTONE_ghost@example.invalid";
      const blindKey = encodeUniqueIndexKey(1, 1, [sqlText(blindMarker)]);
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

      // 以後は新規書込が 1 件も来ない静かな状態のまま、保守アラームだけを上限 120 分まで進める。
      const maints = new Map<string, RegionMaintenance>();
      for (const { regionId } of c.meta.routes()) {
        const mdb = new SqliteBackend();
        maintDbs.push(mdb);
        maints.set(
          regionId,
          new RegionMaintenance(regionId, () => c.region(regionId), c.r2, mdb, c.rt, {
            meta: () => c.metaRpc,
            tx: () => c.txRpc,
          }),
        );
      }

      const deadlineMs = c.rt.now() + 120 * 60_000;
      while (c.rt.now() <= deadlineMs) {
        let earliestNext: number | null = null;
        for (const m of maints.values()) {
          const rep = await m.tick();
          if (rep.nextAtMs !== null) {
            earliestNext = earliestNext === null ? rep.nextAtMs : Math.min(earliestNext, rep.nextAtMs);
          }
        }
        if (earliestNext === null) break;
        const stepMs = Math.max(1_000, earliestNext - c.rt.now());
        await c.rt.advanceBy(stepMs);
      }

      // 削除・上書きされた全 4 種の目印が DO SQLite にも R2 にも 1 バイトも残っていないこと。
      expect(findCanaryLocations(c, deletedEmail)).toEqual([]);
      expect(findCanaryLocations(c, deletedToken)).toEqual([]);
      expect(findCanaryLocations(c, toastMarker)).toEqual([]);
      expect(findCanaryLocations(c, oldOverwrittenToken)).toEqual([]);
      expect(findCanaryLocations(c, blindMarker)).toEqual([]);

      // 生存している bob の最新データは Tier-1 SQL でも R2 スナップショットでも無傷で読めること。
      const res = await engine.run("SELECT id, email, token, notes FROM users");
      expect(res.rows).toEqual([
        [sqlText("u-bob"), sqlText(liveEmail), sqlText(liveToken), sqlText("bob-short-note")],
      ]);

      const pinTs = c.region(c.meta.routes()[0]!.regionId).issue();
      let r2EntryCount = 0;
      for (const route of c.meta.routes()) {
        const acq = await c.rpc(route.regionId, "acquireSnapshot", {
          pinId: "verify-pin",
          pinTs,
          ttlMs: 30_000,
          maxTailBytes: 1 << 20,
          expectedRouteEpoch: route.routeEpoch,
          minSchemaEpoch: 1,
        });
        expect(acq.status).toBe("ok");
        if (acq.status === "ok") {
          const chunks = await collect(readR2Snapshot(c.r2, acq.snapshot, { spans: [route.span] }));
          for (const ch of chunks) r2EntryCount += ch.entries.length;
          await c.rpc(route.regionId, "releaseSnapshotPin", "verify-pin");
        }
      }
      // bob の本体行 (d/) + email 一意索引 (u/) = 2 エントリのみ。
      expect(r2EntryCount).toBe(2);
    } finally {
      for (const mdb of maintDbs) mdb.close();
      c.close();
    }
  });
});
