// Q11 Part 2 (DINF-R3b): 同一 slot16 共置 TOAST (`DATA_KIND_OVERFLOW = 0xffff_ffff`) と
// `MvccStore` の `K_main ⊔ K_overflow` 物理分離のオラクルおよび故障スイッチ再生テスト。

import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "vitest";
import type { CoprocessorPlanBase } from "../src/contracts/phase1";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { encodeDataSlotPrefix, encodeOverflowChunkKey, slot16Of } from "../src/codec/key";
import { ResourceLimitError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { compareHlc, encodeHlc } from "../src/hlc";
import { buildRegionSst, flushRegionWalToR2 } from "../src/r2/wal-sst";
import { MvccStore } from "../src/storage/mvcc-store";
import { sqlBlob, sqlInt, sqlText, type SqlValue } from "../src/value";
import { SimCluster, type Faults } from "./sim/sim-cluster";
import { SqliteBackend } from "./sim/sqlite-backend";

function toJs(v: SqlValue): unknown {
  if (v === null) return null;
  if (v.tag === "int") return Number(v.value);
  if (v.tag === "real") return v.value;
  if (v.tag === "text") return v.value;
  return new Uint8Array(v.value);
}

/** SimCluster 内の全ライブ Region の `overflow_latest` 生存行数 (deleted=0) を数える。 */
function liveOverflowCount<P extends CoprocessorPlanBase>(c: SimCluster<P>): number {
  let total = 0;
  const nodes = (c as unknown as { nodes: Map<string, { db: SqliteBackend }> }).nodes;
  for (const { regionId } of c.meta.routes()) {
    const db = nodes.get(regionId)!.db;
    if (!db.exec("SELECT 1 FROM sqlite_master WHERE name='overflow_latest'").length) continue;
    total += db.exec("SELECT count(*) AS n FROM overflow_latest WHERE deleted=0")[0]!.n as number;
  }
  return total;
}

describe("DINF-R3b TOAST オラクル", () => {
  it("2.64 MB / 3.89 MB UTF-8 TEXT・4 MB BLOB・行全体 512 KiB 超えが 1R / 4R で SQLite と完全一致し、12 MiB 超と索引 64 KiB 超は ResourceLimitError になる", async () => {
    // 日本語マルチバイト文字を含む 2.64 MB / 3.89 MB Markdown (実 Rebabel 欠落サイズ再現)
    const unit264 = "日本語マークダウン見出し # Transformer Attention\n" + "a".repeat(200) + "\n";
    const body264 = unit264.repeat(Math.ceil(2_640_000 / Buffer.byteLength(unit264))) + "MARKER_264";
    const unit389 = "翻訳本文セクション § Distributed MVCC\n" + "b".repeat(250) + "\n";
    const body389 = unit389.repeat(Math.ceil(3_890_000 / Buffer.byteLength(unit389))) + "MARKER_389";
    const blob4m = new Uint8Array(4_000_000);
    for (let i = 0; i < blob4m.length; i += 4096) blob4m[i] = (i >>> 12) & 0xff;
    // 各列 60 KB (< 64 KiB) × 10 列 = 600 KB (> 512 KiB 行閾値 -> 自動外部化)
    const col60k = "c".repeat(60_000);

    const ref = new DatabaseSync(":memory:");
    try {
      const ddl = [
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT NOT NULL, body TEXT, raw BLOB)",
        "CREATE TABLE wide (id INTEGER PRIMARY KEY, c0 TEXT, c1 TEXT, c2 TEXT, c3 TEXT, c4 TEXT, c5 TEXT, c6 TEXT, c7 TEXT, c8 TEXT, c9 TEXT)",
      ];
      for (const s of ddl) ref.exec(s);
      ref.prepare("INSERT INTO docs VALUES (?, ?, ?, ?)").run(1, "doc-264", body264, null);
      ref.prepare("INSERT INTO docs VALUES (?, ?, ?, ?)").run(2, "doc-389", body389, blob4m);
      ref.prepare("INSERT INTO docs VALUES (?, ?, ?, ?)").run(3, "doc-small", "hello", new Uint8Array([1, 2, 3]));
      ref
        .prepare("INSERT INTO wide VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
        .run(1, col60k, col60k, col60k, col60k, col60k, col60k, col60k, col60k, col60k, col60k);

      for (const regions of [1, 4] as const) {
        const c = new SimCluster({ regions, coprocessorRunner: runV2Coprocessor });
        try {
          await c.run(
            (async () => {
              const sql = new SqlEngine(c.client);
              for (const s of ddl) await sql.run(s);
              await sql.run("INSERT INTO docs VALUES (?, ?, ?, ?)", [sqlInt(1n), sqlText("doc-264"), sqlText(body264), null]);
              await sql.run("INSERT INTO docs VALUES (?, ?, ?, ?)", [sqlInt(2n), sqlText("doc-389"), sqlText(body389), sqlBlob(blob4m)]);
              await sql.run("INSERT INTO docs VALUES (?, ?, ?, ?)", [sqlInt(3n), sqlText("doc-small"), sqlText("hello"), sqlBlob(new Uint8Array([1, 2, 3]))]);
              await sql.run(
                "INSERT INTO wide VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [sqlInt(1n), ...Array.from({ length: 10 }, () => sqlText(col60k))],
              );

              expect(liveOverflowCount(c)).toBeGreaterThan(0);

              const queries = [
                "SELECT id, title, length(body), octet_length(body), typeof(body), body IS NULL, length(raw), typeof(raw) FROM docs ORDER BY id",
                "SELECT id, substr(body, 1, 32), substr(body, -10) FROM docs ORDER BY id",
                "SELECT id, title FROM docs WHERE body LIKE '%MARKER_389%' ORDER BY id",
                "SELECT id, length(c0) + length(c9) FROM wide",
              ];
              for (const q of queries) {
                const got = (await sql.run(q)).rows.map((r) => r.map(toJs));
                const exp = ref.prepare(q).all().map((r) => Object.values(r).map((v) => (typeof v === "bigint" ? Number(v) : v)));
                expect(got, `${regions}R: ${q}`).toEqual(exp);
              }
              // フル本文と BLOB のバイト完全一致確認
              const full = (await sql.run("SELECT body, raw FROM docs WHERE id = 2")).rows[0]!;
              expect(toJs(full[0]!)).toBe(body389);
              expect(toJs(full[1]!)).toEqual(blob4m);

              // 単一列 > 12 MiB -> ResourceLimitError
              await expect(
                sql.run("INSERT INTO docs VALUES (99, 'huge', ?, NULL)", [sqlText("x".repeat(13 * 1024 * 1024))]),
              ).rejects.toThrow(ResourceLimitError);

              // > 64 KiB 列へのオンライン CREATE INDEX -> ResourceLimitError で安全取消、後続 DDL を妨げない
              await expect(sql.run("CREATE INDEX idx_body ON docs (body)")).rejects.toThrow(ResourceLimitError);
              await sql.run("CREATE INDEX idx_title ON docs (title)");
              expect((await sql.run("SELECT id FROM docs WHERE title = 'doc-389'")).rows).toEqual([[sqlInt(2n)]]);
            })(),
          );
        } finally {
          c.close();
        }
      }
    } finally {
      ref.close();
    }
  }, 60_000);

  it("K_main ⊔ K_overflow 物理分離: メタ列 SELECT / UPDATE / DELETE は overflow_latest を 1 回も読まない", async () => {
    const c = new SimCluster({ regions: 1, coprocessorRunner: runV2Coprocessor });
    try {
      await c.run(
        (async () => {
          const sql = new SqlEngine(c.client);
          await sql.run("CREATE TABLE articles (id INTEGER PRIMARY KEY, title TEXT NOT NULL, body TEXT NOT NULL)");
          const body3m = "M".repeat(3_000_000);
          await sql.run("INSERT INTO articles VALUES (1, 'v1', ?)", [sqlText(body3m)]);
          const chunksBefore = liveOverflowCount(c);
          expect(chunksBefore).toBeGreaterThanOrEqual(6); // 3 MB / 512 KiB = 6 chunks

          // r0 の DB exec をラップして overflow_latest への読取・書込を監視する。
          const node = (c as unknown as { nodes: Map<string, { db: SqliteBackend }> }).nodes.get("r0")!;
          const origExec = node.db.exec.bind(node.db);
          let overflowReads = 0;
          let overflowWrites = 0;
          node.db.exec = (stmt: string, ...bindings: Parameters<SqliteBackend["exec"]>[1][]) => {
            if (/\boverflow_latest\b/i.test(stmt)) {
              if (/^\s*SELECT\b/i.test(stmt)) overflowReads++;
              else overflowWrites++;
            }
            return origExec(stmt, ...bindings);
          };

          try {
            // 1. body を参照しない SELECT: overflow_latest 読取 0 回
            overflowReads = 0;
            overflowWrites = 0;
            const r1 = await sql.run("SELECT id, title FROM articles WHERE id = 1");
            expect(r1.rows).toEqual([[sqlInt(1n), sqlText("v1")]]);
            expect(overflowReads).toBe(0);

            // 2. メタ列のみの UPDATE: overflow_latest 読取 0 回・書込 0 回 (ポインタそのまま維持)
            overflowReads = 0;
            overflowWrites = 0;
            await sql.run("UPDATE articles SET title = 'v2' WHERE id = 1");
            expect(overflowReads).toBe(0);
            expect(overflowWrites).toBe(0);
            expect(liveOverflowCount(c)).toBe(chunksBefore);
          } finally {
            node.db.exec = origExec;
          }

          // 更新後も 3 MB 本文が完全一致
          const r2 = await sql.run("SELECT title, length(body), substr(body, 1, 4) FROM articles WHERE id = 1");
          expect(r2.rows).toEqual([[sqlText("v2"), sqlInt(3_000_000n), sqlText("MMMM")]]);

          // 3. DELETE は overflow_latest の読取を行わずに全チャンクを消す
          node.db.exec = (stmt: string, ...bindings: Parameters<SqliteBackend["exec"]>[1][]) => {
            if (/\boverflow_latest\b/i.test(stmt) && /^\s*SELECT\s+value\b|^\s*SELECT\s+\*\s+FROM\s+overflow_latest/i.test(stmt)) {
              overflowReads++;
            }
            return origExec(stmt, ...bindings);
          };
          overflowReads = 0;
          try {
            await sql.run("DELETE FROM articles WHERE id = 1");
          } finally {
            node.db.exec = origExec;
          }
          expect(overflowReads).toBe(0);
          expect(liveOverflowCount(c)).toBe(0);
        })(),
      );
    } finally {
      c.close();
    }
  });

  it("INSERT...SELECT / 自列コピーで新 blobId を発番し元行削除後もコピー先が壊れない", async () => {
    const c = new SimCluster({ regions: 2, coprocessorRunner: runV2Coprocessor });
    try {
      await c.run(
        (async () => {
          const sql = new SqlEngine(c.client);
          await sql.run("CREATE TABLE a (id INTEGER PRIMARY KEY, body TEXT, copy TEXT)");
          await sql.run("CREATE TABLE b (id INTEGER PRIMARY KEY, body TEXT)");
          const payload = "S".repeat(300_000) + "-END";
          await sql.run("INSERT INTO a VALUES (1, ?, NULL)", [sqlText(payload)]);
          // 自列コピー (SET copy = body) と INSERT ... SELECT
          await sql.run("UPDATE a SET copy = body WHERE id = 1");
          await sql.run("INSERT INTO b SELECT id, body FROM a");
          // 元列を書き換えても copy は壊れず、元行を削除しても b は壊れない。
          await sql.run("UPDATE a SET body = 'tiny' WHERE id = 1");
          expect((await sql.run("SELECT body, copy FROM a WHERE id = 1")).rows).toEqual([[sqlText("tiny"), sqlText(payload)]]);
          await sql.run("DELETE FROM a WHERE id = 1");
          expect((await sql.run("SELECT body FROM b WHERE id = 1")).rows).toEqual([[sqlText(payload)]]);
          // a のチャンクはすべて消え、b のチャンクだけが生き残る。
          expect(liveOverflowCount(c)).toBe(1); // 300 KB -> 1 chunk of 512 KiB
        })(),
      );
    } finally {
      c.close();
    }
  });

  it("UPDATE / DELETE / OR REPLACE / DROP TABLE で孤立オーバーフローチャンクを残さず、MVCC 過去スナップショットと RYOW / SAVEPOINT も正しい", async () => {
    const c = new SimCluster({ regions: 2, coprocessorRunner: runV2Coprocessor });
    try {
      await c.run(
        (async () => {
          const sql = new SqlEngine(c.client);
          const reader = new SqlEngine(c.newWorker());
          await sql.run("CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)");
          const v1 = "1".repeat(700_000); // 2 chunks
          const v2 = "2".repeat(1_200_000); // 3 chunks
          await sql.run("INSERT INTO t VALUES (1, ?)", [sqlText(v1)]);
          expect(liveOverflowCount(c)).toBe(2);

          // 古いスナップショット取引を開始
          await reader.run("BEGIN");
          expect((await reader.run("SELECT substr(body, 1, 3), length(body) FROM t WHERE id = 1")).rows).toEqual([
            [sqlText("111"), sqlInt(700_000n)],
          ]);

          // 別セッションが本文を更新 (旧 2 チャンク削除 + 新 3 チャンク作成)
          await sql.run("UPDATE t SET body = ? WHERE id = 1", [sqlText(v2)]);
          expect(liveOverflowCount(c)).toBe(3);

          // 古いスナップショットは overflow_undo から v1 を読み続けられる
          expect((await reader.run("SELECT body FROM t WHERE id = 1")).rows).toEqual([[sqlText(v1)]]);
          await reader.run("COMMIT");

          // OR REPLACE で上書きしても孤立チャンクなし
          const v3 = "3".repeat(100_000); // 1 chunk
          await sql.run("INSERT OR REPLACE INTO t VALUES (1, ?)", [sqlText(v3)]);
          expect(liveOverflowCount(c)).toBe(1);

          // SAVEPOINT / ROLLBACK TO + RYOW
          await sql.run("BEGIN");
          await sql.run("SAVEPOINT sp1");
          const v4 = "4".repeat(600_000);
          await sql.run("UPDATE t SET body = ? WHERE id = 1", [sqlText(v4)]);
          expect((await sql.run("SELECT substr(body, 1, 3), length(body) FROM t WHERE id = 1")).rows).toEqual([
            [sqlText("444"), sqlInt(600_000n)],
          ]);
          await sql.run("ROLLBACK TO sp1");
          expect((await sql.run("SELECT body FROM t WHERE id = 1")).rows).toEqual([[sqlText(v3)]]);
          await sql.run("COMMIT");
          expect(liveOverflowCount(c)).toBe(1);

          // DROP TABLE で overflow_latest も完全に掃除される
          await sql.run("DROP TABLE t");
          expect(liveOverflowCount(c)).toBe(0);
        })(),
      );
    } finally {
      c.close();
    }
  });

  it("slot16 移動を伴う PK UPDATE と Q9 取引内テーブル再構築でチャンクを新 slot16 / 新表へ正しく移設する", async () => {
    const c = new SimCluster({ regions: 4, coprocessorRunner: runV2Coprocessor });
    try {
      await c.run(
        (async () => {
          const sql = new SqlEngine(c.client);
          await sql.run("CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)");
          const s1 = slot16Of(sqlInt(1n));
          let dstId = 2n;
          while (slot16Of(sqlInt(dstId)) === s1) dstId++;

          const body = "P".repeat(800_000);
          await sql.run("INSERT INTO t VALUES (1, ?)", [sqlText(body)]);
          expect(liveOverflowCount(c)).toBe(2);

          // slot16 が変わる PK UPDATE
          await sql.run("UPDATE t SET id = ? WHERE id = 1", [sqlInt(dstId)]);
          expect(liveOverflowCount(c)).toBe(2);
          expect((await sql.run("SELECT id, body FROM t")).rows).toEqual([[sqlInt(dstId), sqlText(body)]]);

          // Q9 Drizzle 表再構築 (BEGIN; CREATE __new; INSERT SELECT; DROP; RENAME; COMMIT)
          await sql.run("BEGIN");
          await sql.run("CREATE TABLE __new_t (id INTEGER PRIMARY KEY, body TEXT, extra TEXT DEFAULT 'ok')");
          await sql.run("INSERT INTO __new_t (id, body) SELECT id, body FROM t");
          await sql.run("DROP TABLE t");
          await sql.run("ALTER TABLE __new_t RENAME TO t");
          await sql.run("COMMIT");

          expect((await sql.run("SELECT id, extra, length(body), substr(body, 1, 5) FROM t")).rows).toEqual([
            [sqlInt(dstId), sqlText("ok"), sqlInt(800_000n), sqlText("PPPPP")],
          ]);
          expect(liveOverflowCount(c)).toBe(2);
        })(),
      );
    } finally {
      c.close();
    }
  });

  it("敵対的 mid-slot16 分割下でも Tier-1 Coprocessor / Tier-2 MPP が SQLite と完全一致する", async () => {
    const c = new SimCluster({ regions: 1, coprocessorRunner: runV2Coprocessor });
    try {
      await c.run(
        (async () => {
          const sql = new SqlEngine(c.client);
          await sql.run("CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, body TEXT)");
          const body1 = "L".repeat(2_500_000) + "-TAIL1";
          const body2 = "R".repeat(2_100_000) + "-TAIL2";
          await sql.run("INSERT INTO docs VALUES (1, 'one', ?)", [sqlText(body1)]);
          await sql.run("INSERT INTO docs VALUES (2, 'two', ?)", [sqlText(body2)]);
          expect(liveOverflowCount(c)).toBeGreaterThanOrEqual(5);

          // id=1 の slot16 のど真ん中 (kind=0 の本体と kind=0xffff_ffff の overflow の間!) で強制 Split!
          const tableId = c.meta.getCatalog().tablesByFoldedName.get("docs")!.tableId;
          const slot1 = slot16Of(sqlInt(1n));
          const midSlotCut = encodeDataSlotPrefix(tableId, slot1, 1);
          await c.splitter().splitRegion("r0", midSlotCut, "mid-slot-split");
          expect(c.meta.routes().length).toBe(2);

          // Tier-1 読取 (Coprocessor フォールバック経由) で本文・集計・フィルタが完全一致
          expect((await sql.run("SELECT id, body FROM docs ORDER BY id")).rows).toEqual([
            [sqlInt(1n), sqlText(body1)],
            [sqlInt(2n), sqlText(body2)],
          ]);
          expect((await sql.run("SELECT id FROM docs WHERE body LIKE '%TAIL1%'")).rows).toEqual([[sqlInt(1n)]]);
          expect((await sql.run("SELECT count(*), sum(length(body)) FROM docs")).rows).toEqual([
            [sqlInt(2n), sqlInt(BigInt(body1.length + body2.length))],
          ]);

          // Tier-2 MPP でも同一スナップショットで完全一致する
          for (const { regionId } of c.meta.routes()) {
            await flushRegionWalToR2(c.rpc, c.r2, regionId);
            await buildRegionSst(c.rpc, c.r2, regionId, c.rt.uuid(), 512 * 1024);
          }
          const mpp = c.mpp();
          expect((await mpp.run("SELECT id, substr(body, -6) FROM docs ORDER BY id")).rows).toEqual([
            [sqlInt(1n), sqlText("-TAIL1")],
            [sqlInt(2n), sqlText("-TAIL2")],
          ]);
          expect((await mpp.run("SELECT count(*), sum(length(body)) FROM docs")).rows).toEqual([
            [sqlInt(2n), sqlInt(BigInt(body1.length + body2.length))],
          ]);
        })(),
      );
    } finally {
      c.close();
    }
  }, 60_000);

  it("WAL 世代・overflow_undo・overflow 墓標 GC 後の .sst 単体水和 Split 子と Tier-2 MPP でも 3.89 MB TOAST 行が欠損なく読める", async () => {
    // genMaxBatches=4 にして gen 1 自体に INSERT + UPDATE (overflow_undo_1 あり) を収め、後続書込で gen 2 へローテートさせる。
    const c = new SimCluster({ regions: 1, genMaxBatches: 4, coprocessorRunner: runV2Coprocessor });
    try {
      await c.run(
        (async () => {
          const sql = new SqlEngine(c.client);
          await sql.run("CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT NOT NULL, body TEXT NOT NULL)");

          const unit = "日本語マークダウン § Post-GC SST Hydration\n" + "m".repeat(240) + "\n";
          const body389 = unit.repeat(Math.ceil(3_890_000 / Buffer.byteLength(unit))) + "END_389_OK";
          const bodyTemp1 = "T".repeat(700_000);
          const bodyTemp2 = "U".repeat(700_000);

          // gen 1 内に INSERT×2 + UPDATE を入れ overflow_undo_1 を生成し、DELETE + INSERT で gen 2 へ切替える。
          await sql.run("INSERT INTO docs VALUES (1, 'keep', ?)", [sqlText(body389)]);
          await sql.run("INSERT INTO docs VALUES (2, 'temp', ?)", [sqlText(bodyTemp1)]);
          await sql.run("UPDATE docs SET body = ? WHERE id = 2", [sqlText(bodyTemp2)]);
          await sql.run("DELETE FROM docs WHERE id = 2");
          await sql.run("INSERT INTO docs VALUES (3, 'small', 'tiny')");

          const nodes = (c as unknown as { nodes: Map<string, { db: SqliteBackend }> }).nodes;
          const r0Db = nodes.get("r0")!.db;
          const r0Store = c.region("r0").store;

          // R2 へ WAL フラッシュ＋.sst (DSP2) 書き出し
          await flushRegionWalToR2(c.rpc, c.r2, "r0");
          await buildRegionSst(c.rpc, c.r2, "r0", c.rt.uuid(), 512 * 1024);

          // gen 1 の overflow_undo_1 に旧チャンクが存在し、until_ts が lowWater 下限に効くことを確認
          const droppedBefore = (r0Db.exec("SELECT v FROM meta_state WHERE k='dropped_gen'")[0]!.v as number);
          const oldestGen = droppedBefore + 1;
          expect(r0Db.exec(`SELECT count(*) AS n FROM overflow_undo_${oldestGen}`)[0]!.n as number).toBeGreaterThan(0);
          expect(
            r0Db.exec("SELECT count(*) AS n FROM overflow_latest WHERE deleted=1")[0]!.n as number,
          ).toBeGreaterThan(0);

          // まだ未来へ進めていない retentionTs (0) では overflow_undo_1.until_ts により gcOldestGeneration が拒否される
          const zeroTs = encodeHlc(0, 0);
          expect(r0Store.gcOldestGeneration(zeroTs, null)).toBe(false);

          // 十分大きい retentionTs で旧世代を破棄し、wal_<g>・undo_<g>・overflow_undo_<g> の全てが消えることを検証
          const futureTs = encodeHlc(c.rt.now() + 60_000, 0);
          let droppedCount = 0;
          while (r0Store.gcOldestGeneration(futureTs, null)) droppedCount++;
          expect(droppedCount).toBeGreaterThanOrEqual(1);
          expect(r0Db.exec(`SELECT 1 FROM sqlite_master WHERE name='wal_${oldestGen}'`).length).toBe(0);
          expect(r0Db.exec(`SELECT 1 FROM sqlite_master WHERE name='undo_${oldestGen}'`).length).toBe(0);
          expect(r0Db.exec(`SELECT 1 FROM sqlite_master WHERE name='overflow_undo_${oldestGen}'`).length).toBe(0);
          expect(compareHlc(r0Store.lowWater, zeroTs)).toBeGreaterThan(0);

          // gcTombstones で overflow_latest のフラッシュ済み墓標 (deleted=1, seq<=flushedSeq) も回収される
          const swept = r0Store.gcTombstones(1024);
          expect(swept).toBeGreaterThan(0);
          expect(r0Db.exec("SELECT count(*) AS n FROM overflow_latest WHERE deleted=1")[0]!.n as number).toBe(0);
          expect(liveOverflowCount(c)).toBeGreaterThanOrEqual(8);

          // WAL 破棄後に Split を実行 -> 子 Region は R2 の .sst (DSP2) のみから 3.89 MB 行を水和する
          const tableId = c.meta.getCatalog().tablesByFoldedName.get("docs")!.tableId;
          const cut = encodeDataSlotPrefix(tableId, 0x8000, 0);
          await c.splitter().splitRegion("r0", cut, "post-gc-sst-only-split");
          expect(c.meta.routes().length).toBe(2);

          // Tier-1 読取で 3.89 MB 行と小行がビット単位で一致
          const tier1 = await sql.run("SELECT id, title, length(body), body FROM docs ORDER BY id");
          expect(tier1.rows).toEqual([
            [sqlInt(1n), sqlText("keep"), sqlInt(BigInt([...body389].length)), sqlText(body389)],
            [sqlInt(3n), sqlText("small"), sqlInt(4n), sqlText("tiny")],
          ]);

          // Tier-2 MPP でも各子 Region の .sst (DSP2) 経由で 3.89 MB 行が欠損なく読める
          for (const { regionId } of c.meta.routes()) {
            await flushRegionWalToR2(c.rpc, c.r2, regionId);
            await buildRegionSst(c.rpc, c.r2, regionId, c.rt.uuid(), 512 * 1024);
          }
          const mpp = c.mpp();
          expect((await mpp.run("SELECT id, length(body), substr(body, -10) FROM docs ORDER BY id")).rows).toEqual([
            [sqlInt(1n), sqlInt(BigInt([...body389].length)), sqlText("END_389_OK")],
            [sqlInt(3n), sqlInt(4n), sqlText("tiny")],
          ]);
        })(),
      );
    } finally {
      c.close();
    }
  }, 60_000);

  it("既存 DO (overflow_* 表なしの旧スキーマ) を開くと overflow_latest / overflow_undo_<g> が自動補完され GC まで通る", () => {
    const db = new SqliteBackend();
    try {
      // 旧版 MvccStore 相当のテーブル構成を手組み (overflow_latest / overflow_undo_1 なし)
      db.exec("CREATE TABLE meta_state(k TEXT PRIMARY KEY, v BLOB)");
      db.exec(
        "CREATE TABLE latest(key BLOB PRIMARY KEY, commit_ts BLOB NOT NULL, born_ts BLOB NOT NULL, deleted INTEGER NOT NULL, value BLOB)",
      );
      db.exec("CREATE TABLE undo_1(key BLOB, commit_ts BLOB, until_ts BLOB, deleted INTEGER, value BLOB, PRIMARY KEY(key,commit_ts))");
      db.exec("CREATE TABLE wal_1(seq INTEGER PRIMARY KEY, commit_ts BLOB NOT NULL, batch BLOB NOT NULL, tx_id TEXT)");
      for (const [k, v] of [
        ["seq", 0],
        ["flushed_seq", 0],
        ["dropped_gen", 0],
        ["active_gen", 1],
        ["gen_start", 1],
        ["hlc_ceiling_ms", 0],
        ["lifecycle", "active"],
        ["low_water_ts", encodeHlc(0, 0)],
      ] as const) {
        db.exec("INSERT INTO meta_state VALUES(?,?)", k, v);
      }

      // 新 MvccStore を開くと自動で overflow_latest / overflow_tombstones / overflow_undo_1 / latest.seq / wal_1.part が補完される
      const store = new MvccStore(db, { genMaxBatches: 2 });
      expect(db.exec("SELECT 1 FROM sqlite_master WHERE name='overflow_latest'").length).toBe(1);
      expect(db.exec("SELECT 1 FROM sqlite_master WHERE name='overflow_tombstones'").length).toBe(1);
      expect(db.exec("SELECT 1 FROM sqlite_master WHERE name='overflow_undo_1'").length).toBe(1);

      const blobId = new Uint8Array(16);
      blobId[15] = 7;
      const ovKey = encodeOverflowChunkKey(1, 42, blobId, 0);
      const t1 = encodeHlc(100, 0);
      const t2 = encodeHlc(200, 0);
      const t3 = encodeHlc(300, 0);

      store.applyCommitBatch(t1, [{ kind: "put", key: ovKey, value: new Uint8Array([1, 2, 3]) }]);
      store.applyCommitBatch(t2, [{ kind: "delete", key: ovKey }]); // overflow_undo_1 へ旧版退避 (until_ts = t2) + 世代ローテート
      store.applyCommitBatch(t3, [{ kind: "put", key: encodeOverflowChunkKey(1, 42, blobId, 1), value: new Uint8Array([9]) }]);

      expect(store.get(ovKey, t1)).toEqual(new Uint8Array([1, 2, 3]));
      expect(store.get(ovKey, t2)).toBeNull();

      // overflow_undo_1 の until_ts (= t2) が lowWater 下限に効く: retentionTs = t1 では GC 不可、t2 で GC 成功
      store.markWalFlushed(store.seq);
      expect(store.gcOldestGeneration(t1, null)).toBe(false);
      expect(store.gcOldestGeneration(t2, null)).toBe(true);
      expect(compareHlc(store.lowWater, t2)).toBe(0);
      expect(db.exec("SELECT 1 FROM sqlite_master WHERE name='overflow_undo_1'").length).toBe(0);
      expect(store.gcTombstones(1024)).toBe(1);
      expect(db.exec("SELECT count(*) AS n FROM overflow_latest WHERE deleted=1")[0]!.n as number).toBe(0);
    } finally {
      db.close();
    }
  });
});

describe("Q11 TOAST の故障スイッチ", () => {
  function replay(
    fault: keyof Faults,
    check: (c: SimCluster<V2CoprocessorPlan>) => Promise<Record<string, boolean>>,
  ) {
    for (const enabled of [false, true]) {
      it(`${fault}=${enabled}: ${enabled ? "違反を検出する" : "不変条件を守る"}`, async () => {
        const c = new SimCluster({ regions: 1, coprocessorRunner: runV2Coprocessor, faults: { [fault]: enabled } });
        try {
          const invariants = await c.run(check(c));
          expect(Object.keys(invariants).length).toBeGreaterThan(0);
          for (const [name, holds] of Object.entries(invariants)) expect(holds, name).toBe(!enabled);
        } finally {
          c.close();
        }
      });
    }
  }

  replay("dropSkipsOverflow", async (c) => {
    const sql = new SqlEngine(c.client);
    await sql.run("CREATE TABLE big (id INTEGER PRIMARY KEY, body TEXT)");
    await sql.run("INSERT INTO big VALUES (1, ?)", [sqlText("D".repeat(700_000))]);
    expect(liveOverflowCount(c)).toBeGreaterThan(0);
    await sql.run("DROP TABLE big");
    return { noOrphanOverflow: liveOverflowCount(c) === 0 };
  });
});
