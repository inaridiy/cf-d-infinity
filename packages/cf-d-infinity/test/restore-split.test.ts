// バックアップの復元 (Q12) と自動 Split (Q3b) の境目。片方だけの試験では見えないことを確かめる。
//
//   1. 復元した Region の境は、表の slot を割らない (1 つの slot が大きさのほとんどを占めるときを除く)。slot の途中で割れた表の走査は
//      Coprocessor に渡せない (shouldBypassCoprocessor)。部品の境目は 4 MiB ごとの行のキーなので、必ず slot の途中にある。
//   2. 復元したばかりの Region は、どれも分割を望まない。Region の大きさの目安が閾値より大きいと、戻した直後に分割が続く。
//   3. 復元の途中は、運用者の splitRegion を断る。受けると、アラームが経路を読めずに失敗し続ける。
//   4. 分割の希望があるデータベースは「使われている」ので、復元しない。
import { describe, expect, it } from "vitest";
import { planRestoreLayout } from "../src/backup/restore";
import { bytesToHex, compareBytes, encodeDataRowKey, encodeOverflowChunkKey } from "../src/codec/key";
import type { BackupPart } from "../src/backup/format";
import { KEYSPACE_END, KEYSPACE_START } from "../src/contracts/phase1";
import { SqlEngine } from "../src/exec/engine";
import { sqlInt } from "../src/value";
import { cluster, emptyCluster, same } from "./sim/backup-fixtures";
import { insideSlot } from "./sim/region-cuts";
import { SqliteOracle } from "./oracle/sqlite-oracle";
import { SeededRng } from "./sim/virtual-runtime";

const MIB = 1 << 20;

/** 表の slot ごとの大きさから、バックアップが作るのと同じ切り方 (4 MiB ごとの行かチャンクのキー) の部品を作る。 */
function partsOf(tables: readonly { readonly tableId: number; readonly slots: readonly { readonly slot: number; readonly bytes: number }[] }[], rowBytes = 512 * 1024): BackupPart[] {
  const parts: BackupPart[] = [];
  let start: Uint8Array = KEYSPACE_START;
  let bytes = 0;
  const cut = (end: Uint8Array) => {
    parts.push({ start: bytesToHex(start), end: bytesToHex(end), key: bytes ? `p${parts.length}` : null, rows: bytes ? 1 : 0, bytes, sha256: null });
    start = end;
    bytes = 0;
  };
  for (const { tableId, slots } of tables)
    for (const { slot, bytes: size } of slots)
      for (let at = 0, pk = 0; at < size; at += rowBytes, pk++) {
        if (bytes >= 4 * MIB) {
          // 部品の境目は、行のキーか、その行のチャンクのキー (チャンクは行のキーの下にある)。
          const row = encodeDataRowKey(tableId, slot, [sqlInt(pk)]);
          cut(pk % 3 === 2 ? encodeOverflowChunkKey(row, new Uint8Array(16).fill(1), pk) : row);
        }
        bytes += Math.min(rowBytes, size - at);
      }
  cut(KEYSPACE_END);
  return parts;
}
const sizesOf = (parts: readonly BackupPart[], spans: ReturnType<typeof planRestoreLayout>) =>
  spans.map((s) => parts.filter((p) => p.start >= bytesToHex(s.startKey) && p.start < bytesToHex(s.endKey)).reduce((n, p) => n + p.bytes, 0));

describe("復元した Region の境", () => {
  for (const seed of [1, 2, 3, 4, 5, 6, 7, 8])
    it(`seed ${seed}: 全キー空間を覆い、slot の頭にあり、大きさが揃う`, () => {
      const rng = new SeededRng(seed * 31 + 5);
      const tables = Array.from({ length: rng.int(1, 5) }, (_, t) => ({
        tableId: t + 1,
        slots: Array.from({ length: 256 }, (_, i) => ({ slot: i * 256, bytes: rng.int(1, 8) * (MIB / 2) })),
      }));
      const parts = partsOf(tables);
      const total = parts.reduce((n, p) => n + p.bytes, 0);
      const wanted = rng.int(2, 12);
      const spans = planRestoreLayout(parts, wanted);
      expect(spans).toHaveLength(wanted);
      let at: Uint8Array = KEYSPACE_START;
      for (const { startKey, endKey } of spans) {
        expect(compareBytes(startKey, at)).toBe(0);
        expect(compareBytes(startKey, endKey)).toBeLessThan(0);
        at = endKey;
      }
      expect(compareBytes(at, KEYSPACE_END)).toBe(0);
      for (const { endKey } of spans) for (const { tableId } of tables) expect(insideSlot(endKey, tableId)).toBe(false);
      // 部品の境目と slot の頭のずれは、部品 1 つと slot 1 つまで。
      for (const size of sizesOf(parts, spans)) expect(Math.abs(size - total / wanted)).toBeLessThan(0.25 * (total / wanted) + 16 * MIB);
    });

  it("1 つの slot が大きさのほとんどを占めるときだけ、slot の途中で割る", () => {
    const parts = partsOf([{ tableId: 1, slots: [{ slot: 0, bytes: MIB }, { slot: 256, bytes: 900 * MIB }, { slot: 512, bytes: MIB }] }]);
    const spans = planRestoreLayout(parts, 4);
    expect(spans).toHaveLength(4);
    for (const size of sizesOf(parts, spans)) expect(size).toBeGreaterThan(200 * MIB);
  });

  it("Region の数を省くと、自動 Split の閾値の半分ほどずつに分ける。大きいデータベースでも、数に上限がある", () => {
    const slots = Array.from({ length: 256 }, (_, i) => ({ slot: i * 256, bytes: 4 * MIB }));
    expect(planRestoreLayout(partsOf([{ tableId: 1, slots }]))).toHaveLength(8);
    const huge = Array.from({ length: 256 }, (_, i) => ({ slot: i * 256, bytes: 4 * 1024 * MIB }));
    expect(planRestoreLayout(partsOf([{ tableId: 1, slots: huge }], 64 * MIB)).length).toBeLessThanOrEqual(1024);
  });
});

describe("復元と自動 Split", () => {
  const THRESHOLD = 256 * 1024;
  const autoSplit = { thresholdBytes: THRESHOLD, alarm: { recoveryDelayMs: 40, intervalMs: 10 } };
  const seeded = async (seed: number) => {
    const source = cluster({ seed, regions: 1, prefix: "old" });
    const sql = new SqlEngine(source.client);
    const oracle = new SqliteOracle();
    const both = async (text: string) => {
      oracle.run(text);
      await sql.run(text);
    };
    await both("CREATE TABLE t (id INTEGER PRIMARY KEY, n INT, v TEXT)");
    for (let at = 0; at < 900; at += 100)
      await both(`INSERT INTO t VALUES ${Array.from({ length: 100 }, (_, i) => `(${at + i + 1}, ${i % 9}, '${"x".repeat(900)}')`).join(", ")}`);
    await source.run(source.backup({ partBytes: 8 * 1024 }).backup("a"));
    return { source, oracle };
  };

  it("戻した Region は、どれも分割を望まず、表の走査を Coprocessor に渡せる", async () => {
    const { source, oracle } = await seeded(3);
    const target = await emptyCluster(source, { seed: 4, autoSplit });
    try {
      await target.run(target.restorer({ splitThresholdBytes: THRESHOLD }).restore("a"));
      const regions = target.meta.routes().length;
      expect(regions).toBeGreaterThan(3);
      const engine = new SqlEngine(target.newWorker());
      const table = (await target.client.getCatalog()).tablesByFoldedName.get("t")!;
      for (const r of target.meta.routes()) expect(insideSlot(r.span.endKey, table.tableId)).toBe(false);
      await same(engine, oracle, "SELECT n, count(*), sum(id) FROM t GROUP BY n ORDER BY n");
      for (let round = 0; round < 3; round++) {
        for (const { regionId } of target.meta.routes()) await target.run(target.maintain(regionId, { sst: true, retentionMs: 0, pins: [] }));
        await target.run(target.fireMetaAlarm());
      }
      expect(target.meta.splitWishes()).toEqual([]);
      expect(target.meta.routes()).toHaveLength(regions);
    } finally {
      target.close();
      source.close();
      oracle.close();
    }
  });

  it("復元の途中は splitRegion を断り、アラームは失敗しない。希望の残るデータベースには戻さない", async () => {
    const { source, oracle } = await seeded(5);
    const target = await emptyCluster(source, { seed: 6, autoSplit });
    const used = await emptyCluster(source, { seed: 7, autoSplit });
    try {
      // 進行役が、公開の直前で消えた。
      const meta = new Proxy(target.metaRpc, {
        get: (m, prop) => (prop === "publishRestore" ? () => Promise.reject(new Error("the driver died")) : Reflect.get(m, prop)),
      });
      await expect(target.run(target.restorer({}, { meta }).restore("a"))).rejects.toThrow("the driver died");
      expect(() => target.meta.requestSplit("s1", "restore-a-0", null)).toThrow(/restor/i);
      await target.run(target.fireMetaAlarm());
      expect((await target.run(target.restorer().restore("a"))).backupId).toBe("a");

      used.meta.requestSplit("s2", "r0", null);
      await expect(used.run(used.restorer().restore("a"))).rejects.toThrow(/never been used/);
    } finally {
      used.close();
      target.close();
      source.close();
      oracle.close();
    }
  });
});
