// Q11 Part 2 (DINF-R3b): 行のキーの下に置く TOAST (`行のキー | 0x80 | blobId | chunk`) と
// `MvccStore` の `K_main ⊔ K_overflow` 物理分離のオラクルおよび故障スイッチ再生テスト。

import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "vitest";
import type { CoprocessorPlanBase, TxnClient } from "../src/contracts/phase1";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { fromRows } from "../src/batch";
import { encodeDataKeyForPk } from "../src/codec/index-entry";
import { bytesToHex, decodeDataKeyHeader, encodeDataRowKey, encodeDataSlotPrefix, encodeOverflowChunkKey, hashSlotOf } from "../src/codec/key";
import { decodeRawRow, isToastPointer, type ToastPointer } from "../src/codec/row";
import { ResourceLimitError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { compareHlc, encodeHlc } from "../src/hlc";
import { encodeExchange } from "../src/mpp/exchange";
import { buildRegionSst, flushRegionWalToR2 } from "../src/r2/wal-sst";
import { MvccStore } from "../src/storage/mvcc-store";
import { sqlBlob, sqlInt, sqlText, type SqlValue } from "../src/value";
import { CostBed, type Outcome } from "./cost/harness";
import { insideRowKeys, spansFromCuts, tableSlotCuts } from "./sim/region-cuts";
import { SimCluster, type Faults } from "./sim/sim-cluster";
import { SqliteBackend } from "./sim/sqlite-backend";

function toJs(v: SqlValue): unknown {
  if (v === null) return null;
  if (v.tag === "int") return Number(v.value);
  if (v.tag === "real") return v.value;
  if (v.tag === "text") return v.value;
  return new Uint8Array(v.value);
}

/** 表 name の主キー id の行のキーと、その行の最初の TOAST の blobId。 */
function bigRowOf<P extends CoprocessorPlanBase>(c: SimCluster<P>, name: string, id: bigint): { rowKey: Uint8Array; blobId: Uint8Array } {
  const rowKey = encodeDataKeyForPk(c.meta.getCatalog().tablesByFoldedName.get(name)!, [sqlInt(id)]);
  for (const { regionId, span } of c.meta.routes()) {
    if (bytesToHex(span.startKey) > bytesToHex(rowKey) || bytesToHex(rowKey) >= bytesToHex(span.endKey)) continue;
    const region = c.region(regionId);
    const ptr = decodeRawRow(region.store.get(rowKey, region.issue())!).find(isToastPointer) as ToastPointer;
    return { rowKey, blobId: ptr.blobId };
  }
  throw Error("row not found");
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
  }, 300_000);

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

  it("取引の中で書いた大きい値のチャンクは、同じ取引の表の走査に行として現れない (チャンクのキーは行の区間の中にある)", async () => {
    for (const regions of [1, 4] as const) {
      const c = new SimCluster({ regions, coprocessorRunner: runV2Coprocessor });
      try {
        await c.run(
          (async () => {
            const sql = new SqlEngine(c.client);
            await sql.run("CREATE TABLE t (id INTEGER PRIMARY KEY, n INT, body TEXT)");
            await sql.run("INSERT INTO t VALUES (1, 1, ?)", [sqlText("a".repeat(700_000))]);
            await sql.run("BEGIN");
            await sql.run("INSERT INTO t VALUES (2, 2, ?), (3, 3, 'small')", [sqlText("b".repeat(1_300_000))]);
            await sql.run("UPDATE t SET body = ? WHERE id = 1", [sqlText("c".repeat(600_001))]);
            // 未確定の書込があるので、Worker が表を読んで自分の書込を重ねる。
            const scan = "SELECT id, n, length(body) FROM t WHERE n > 0 ORDER BY id";
            const want = [[sqlInt(1n), sqlInt(1n), sqlInt(600_001n)], [sqlInt(2n), sqlInt(2n), sqlInt(1_300_000n)], [sqlInt(3n), sqlInt(3n), sqlInt(5n)]];
            expect((await sql.run(scan)).rows).toEqual(want);
            expect((await sql.run("SELECT count(*), sum(n) FROM t")).rows).toEqual([[sqlInt(3n), sqlInt(6n)]]);
            // 取引の中の索引の作成も、行だけを読む。
            await sql.run("CREATE INDEX t_n ON t (n)");
            expect((await sql.run("SELECT id FROM t WHERE n = 2")).rows).toEqual([[sqlInt(2n)]]);
            await sql.run("COMMIT");
            expect((await sql.run(scan)).rows).toEqual(want);
          })(),
        );
      } finally {
        c.close();
      }
    }
  });

  it("行のキーが変わる PK UPDATE と Q9 取引内テーブル再構築でチャンクを新しい行のキーの下 / 新表へ正しく移設する", async () => {
    const c = new SimCluster({ regions: 4, coprocessorRunner: runV2Coprocessor });
    try {
      await c.run(
        (async () => {
          const sql = new SqlEngine(c.client);
          await sql.run("CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)");
          const s1 = hashSlotOf(sqlInt(1n));
          let dstId = 2n;
          while (hashSlotOf(sqlInt(dstId)) === s1) dstId++;

          const body = "P".repeat(800_000);
          await sql.run("INSERT INTO t VALUES (1, ?)", [sqlText(body)]);
          expect(liveOverflowCount(c)).toBe(2);

          // 同じ slot の中で主キーを変える。チャンクは古い行のキーの下にあるので、slot が同じでも移す。
          let sameSlotId = 2n;
          while (hashSlotOf(sqlInt(sameSlotId)) !== s1) sameSlotId++;
          await sql.run("UPDATE t SET id = ? WHERE id = 1", [sqlInt(sameSlotId)]);
          expect(liveOverflowCount(c)).toBe(2);
          expect((await sql.run("SELECT id, body FROM t")).rows).toEqual([[sqlInt(sameSlotId), sqlText(body)]]);
          expect(bigRowOf(c, "t", sameSlotId).rowKey).toHaveLength(encodeDataRowKey(1, s1, [sqlInt(sameSlotId)]).length);

          // slot16 が変わる PK UPDATE
          await sql.run("UPDATE t SET id = ? WHERE id = ?", [sqlInt(dstId), sqlInt(sameSlotId)]);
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

  it("行の中を指されても行の頭で分かれ、Tier-1 は Region が自分のチャンクで答え、Tier-2 MPP も SQLite と完全一致する", async () => {
    const body1 = "L".repeat(2_500_000) + "-TAIL1";
    const body2 = "R".repeat(2_100_000) + "-TAIL2";
    // 指すキー: 行とチャンクの間、最初のチャンク、チャンクとチャンクの間。
    for (const kind of [0, 1, 2] as const) {
      const c = new SimCluster({ regions: 1, coprocessorRunner: runV2Coprocessor });
      try {
        await c.run(
          (async () => {
            const sql = new SqlEngine(c.client);
            await sql.run("CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, body TEXT)");
            await sql.run("INSERT INTO docs VALUES (1, 'one', ?)", [sqlText(body1)]);
            await sql.run("INSERT INTO docs VALUES (2, 'two', ?)", [sqlText(body2)]);
            expect(liveOverflowCount(c)).toBeGreaterThanOrEqual(5);

            // キーの順で後ろにある方の行の中を指す (前の行の中を指すと、左の子に行が残らない)。
            const [first, second] = [bigRowOf(c, "docs", 1n), bigRowOf(c, "docs", 2n)].sort((a, b) => (bytesToHex(a.rowKey) < bytesToHex(b.rowKey) ? -1 : 1));
            const { left, right } = await c.splitter().splitRegion("r0", insideRowKeys(second!.rowKey, second!.blobId)[kind]!, "inside-row-split");
            // 境目は、指された行の頭。行とそのチャンクは、同じ Region にある。
            expect(bytesToHex(right.span.startKey)).toBe(bytesToHex(second!.rowKey));
            expect(bytesToHex(left.span.endKey)).toBe(bytesToHex(second!.rowKey));
            expect(bytesToHex(first!.rowKey) < bytesToHex(second!.rowKey)).toBe(true);

            // Tier-1: 条件と集約は Region の Coprocessor が、自分の持つチャンクだけで答える (Worker は行を読みに行かない)。
            c.resetRpcStats();
            expect((await sql.run("SELECT id, body FROM docs ORDER BY id")).rows).toEqual([
              [sqlInt(1n), sqlText(body1)],
              [sqlInt(2n), sqlText(body2)],
            ]);
            expect((await sql.run("SELECT id FROM docs WHERE body LIKE '%TAIL1%'")).rows).toEqual([[sqlInt(1n)]]);
            expect((await sql.run("SELECT count(*), sum(length(body)) FROM docs")).rows).toEqual([
              [sqlInt(2n), sqlInt(BigInt(body1.length + body2.length))],
            ]);
            expect(c.regionRpcCounts.get("execCoprocessor") ?? 0).toBeGreaterThanOrEqual(3);
            expect(c.regionRpcCounts.get("scan") ?? 0).toBe(0);
            expect(c.regionRpcCounts.get("batchGet") ?? 0).toBe(0);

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
    }
  }, 120_000);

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
          const cut = encodeDataSlotPrefix(tableId, 32, 0);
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
      const rowKey = encodeDataRowKey(1, 42, [sqlInt(1n)]);
      const ovKey = encodeOverflowChunkKey(rowKey, blobId, 0);
      const t1 = encodeHlc(100, 0);
      const t2 = encodeHlc(200, 0);
      const t3 = encodeHlc(300, 0);

      store.applyCommitBatch(t1, [{ kind: "put", key: ovKey, value: new Uint8Array([1, 2, 3]) }]);
      store.applyCommitBatch(t2, [{ kind: "delete", key: ovKey }]); // overflow_undo_1 へ旧版退避 (until_ts = t2) + 世代ローテート
      store.applyCommitBatch(t3, [{ kind: "put", key: encodeOverflowChunkKey(rowKey, blobId, 1), value: new Uint8Array([9]) }]);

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

  it("Bundle A P0-1: 行の中を指す境目 (行とチャンクの間 / 最初のチャンク / チャンクの間 / 2 度の分割) でも範囲走査・DML・backfill が SQLite と完全一致する", async () => {
    const N = 40;
    for (const cutKind of [0, 1, 2] as const) {
      const c = new SimCluster({ regions: 1, coprocessorRunner: runV2Coprocessor });
      try {
        await c.run(
          (async () => {
            const sql = new SqlEngine(c.client);
            await sql.run("CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, body TEXT)");
            for (let i = 1; i <= N; i++) {
              await sql.run("INSERT INTO docs VALUES (?, ?, 'small')", [sqlInt(BigInt(i)), sqlText(`t${i}`)]);
            }
            const bigBody = "L".repeat(700_000);
            await sql.run("INSERT INTO docs VALUES (1000, 'big', ?)", [sqlText(bigBody)]);
            await sql.run("INSERT INTO docs VALUES (2000, 'big2', ?)", [sqlText(bigBody + "2")]);
            const big = bigRowOf(c, "docs", 1000n);
            await c.splitter().splitRegion("r0", insideRowKeys(big.rowKey, big.blobId)[cutKind]!, `split-ov-${cutKind}`);
            // もう 1 つの大きい行の中も指して、2 度分ける。
            if (cutKind === 1) {
              const other = bigRowOf(c, "docs", 2000n);
              const holder = c.meta.routes().find((r) => bytesToHex(r.span.startKey) <= bytesToHex(other.rowKey) && bytesToHex(other.rowKey) < bytesToHex(r.span.endKey))!;
              await c.splitter().splitRegion(holder.regionId, insideRowKeys(other.rowKey, other.blobId)[2]!, "split-ov-double");
              expect(c.meta.routes().length).toBe(3);
            }

            expect((await sql.run("SELECT count(*) FROM docs")).rows).toEqual([[sqlInt(BigInt(N + 2))]]);
            expect((await sql.run("SELECT id FROM docs ORDER BY id")).rows.length).toBe(N + 2);
            expect((await sql.run("SELECT length(body) FROM docs WHERE id = 1000")).rows).toEqual([[sqlInt(700_000n)]]);
            expect((await sql.run("SELECT length(body) FROM docs WHERE id = 2000")).rows).toEqual([[sqlInt(700_001n)]]);

            // UPDATE とオンライン CREATE INDEX backfill も全行に届く。
            const upd = await sql.run("UPDATE docs SET title = 'updated' WHERE id <= 40");
            expect(upd.changes).toBe(N);
            await sql.run("CREATE INDEX idx_docs_title ON docs (title)");
            expect((await sql.run("SELECT count(*) FROM docs WHERE title = 'updated'")).rows).toEqual([[sqlInt(BigInt(N))]]);
          })(),
        );
      } finally {
        c.close();
      }
    }
  }, 60_000);

  it("Bundle A P1-1 & P1-2(a): Tier-2 MPP が狭域 PK / IN 走査で TOAST を正しく読み、非 TOAST 問合せは overflow .sst ページを 0 回しか読まない", async () => {
    const c = new SimCluster({ regions: 1, coprocessorRunner: runV2Coprocessor });
    try {
      await c.run(
        (async () => {
          const sql = new SqlEngine(c.client);
          await sql.run("CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, body TEXT)");
          const N = 12;
          for (let i = 1; i <= N; i++) {
            await sql.run("INSERT INTO docs VALUES (?, ?, ?)", [
              sqlInt(BigInt(i)),
              sqlText(`t${i}`),
              sqlText(String(i % 10).repeat(1_500_000)),
            ]);
          }
          for (const { regionId } of c.meta.routes()) {
            await flushRegionWalToR2(c.rpc, c.r2, regionId);
            await buildRegionSst(c.rpc, c.r2, regionId, c.rt.uuid(), 512 * 1024);
          }
          const mpp = c.mpp();

          // 非 TOAST 問合せ: overflow_latest ページ (36+ ページ) を一切読まない (R2 GET <= 4 回程度)。
          const beforeCount = c.r2.counts.get;
          expect((await mpp.run("SELECT count(*) FROM docs")).rows).toEqual([[sqlInt(12n)]]);
          const countGets = c.r2.counts.get - beforeCount;
          expect(countGets).toBeLessThanOrEqual(4);

          const beforeMeta = c.r2.counts.get;
          const metaRows = (await mpp.run("SELECT id, title FROM docs ORDER BY id")).rows;
          expect(metaRows.length).toBe(12);
          expect(c.r2.counts.get - beforeMeta).toBeLessThanOrEqual(4);

          // 狭域 PK 点読取・IN 走査: 同一 slot16 の overflow チャンクをポインタから引き当て成功する。
          const beforePoint = c.r2.counts.get;
          expect((await mpp.run("SELECT id, length(body) FROM docs WHERE id = 3")).rows).toEqual([
            [sqlInt(3n), sqlInt(1_500_000n)],
          ]);
          // 1 行 (3 チャンク) だけ読むので全 36+ ページは開かない。
          expect(c.r2.counts.get - beforePoint).toBeLessThanOrEqual(8);

          expect((await mpp.run("SELECT id, length(body) FROM docs WHERE id IN (5, 7) ORDER BY id")).rows).toEqual([
            [sqlInt(5n), sqlInt(1_500_000n)],
            [sqlInt(7n), sqlInt(1_500_000n)],
          ]);

          // 全行集約も Tier-1 と一致。
          expect((await mpp.run("SELECT count(*), sum(length(body)) FROM docs")).rows).toEqual([
            [sqlInt(12n), sqlInt(18_000_000n)],
          ]);
        })(),
      );
    } finally {
      c.close();
    }
  }, 120_000);

  it("Bundle A P1-2(b) & Audit 1 P2-1: Worker 側 TOAST 水和 (TableScan / IndexLookup / IndexLookupJoin) は 1 回の batchGet 返却量を予算以下に抑える", async () => {
    const c = new SimCluster({ regions: 4, coprocessorRunner: runV2Coprocessor });
    try {
      await c.run(
        (async () => {
          const loader = new SqlEngine(c.client);
          await loader.run("CREATE TABLE a (id INTEGER PRIMARY KEY, x INTEGER)");
          await loader.run("CREATE TABLE b (id INTEGER PRIMARY KEY, k INTEGER, body TEXT)");
          await loader.run("CREATE INDEX b_k ON b (k)");
          await loader.run("INSERT INTO a VALUES (1, 7)");
          const body = "x".repeat(1024 * 1024); // 1 MiB × 24 行 = 24 MiB
          for (let i = 1; i <= 24; i++) {
            await loader.run("INSERT INTO b VALUES (?, 7, ?)", [sqlInt(BigInt(i)), sqlText(body)]);
          }

          const measure = async (q: string, maxMemoryBytes: number, disableOptimizations = false) => {
            const stat = { maxCallBytes: 0, totalBytes: 0, calls: 0 };
            const base = c.newClient();
            const wrapped: TxnClient = new Proxy(base, {
              get(target, prop) {
                if (prop === "begin") {
                  return async (...args: Parameters<TxnClient["begin"]>) => {
                    const h = await target.begin(...args);
                    return new Proxy(h, {
                      get(ht, hp) {
                        if (hp === "batchGet") {
                          return async (keys: readonly Uint8Array[], opts?: { readonly recordReadSpan?: boolean }) => {
                            const res = await ht.batchGet(keys, opts);
                            let bytes = 0;
                            for (const v of res) bytes += v?.byteLength ?? 0;
                            stat.calls++;
                            stat.totalBytes += bytes;
                            if (bytes > stat.maxCallBytes) stat.maxCallBytes = bytes;
                            return res;
                          };
                        }
                        const v = Reflect.get(ht, hp, ht);
                        return typeof v === "function" ? v.bind(ht) : v;
                      },
                    });
                  };
                }
                const v = Reflect.get(target, prop, target);
                return typeof v === "function" ? v.bind(target) : v;
              },
            });
            const eng = new SqlEngine(wrapped, { maxMemoryBytes, disableOptimizations });
            const res = await eng.run(q);
            return { res, stat };
          };

          // 1. IndexLookupJoin (maxMemoryBytes = 8 MiB -> budget = 2 MiB)
          const j1 = await measure("SELECT a.id, b.id, length(b.body) FROM a JOIN b ON b.k = a.x WHERE a.id = 1", 8 * 1024 * 1024);
          expect(j1.res.rows.length).toBe(24);
          expect(j1.stat.maxCallBytes).toBeLessThanOrEqual(2 * 1024 * 1024 + 64 * 1024);

          // 2. IndexLookupJoin + LIMIT 1: 1 行しか返さないのに 24 MiB 読まない。
          const jLimit = await measure(
            "SELECT a.id, b.id, length(b.body) FROM a JOIN b ON b.k = a.x WHERE a.id = 1 LIMIT 1",
            32 * 1024 * 1024,
          );
          expect(jLimit.res.rows.length).toBe(1);
          expect(jLimit.stat.totalBytes).toBeLessThanOrEqual(4 * 1024 * 1024 + 64 * 1024);

          // 3. 単表 IndexLookup (maxMemoryBytes = 32 MiB -> budget = 4 MiB)
          const idx = await measure("SELECT id, length(body) FROM b WHERE k = 7", 32 * 1024 * 1024);
          expect(idx.res.rows.length).toBe(24);
          expect(idx.stat.maxCallBytes).toBeLessThanOrEqual(4 * 1024 * 1024 + 64 * 1024);

          // 4. Worker TableScan (disableOptimizations = true -> TableScanOperator 経路、LIMIT 1)
          const scan = await measure("SELECT id, length(body) FROM b LIMIT 1", 8 * 1024 * 1024, true);
          expect(scan.res.rows.length).toBe(1);
          expect(scan.stat.maxCallBytes).toBeLessThanOrEqual(2 * 1024 * 1024 + 64 * 1024);
          expect(scan.stat.totalBytes).toBeLessThanOrEqual(4 * 1024 * 1024 + 64 * 1024);
        })(),
      );
    } finally {
      c.close();
    }
  }, 120_000);

  it("値の大きさは読む前に分かるので、チャンクは 1 回の応答に載る分ずつに分けて並べて送る: 全部が 1 つの Region にあっても、往復は増えない", async () => {
    // 分けずに送ると、1 つの Region の応答は 1 MiB で切れ、続きを 1 つずつ待つ。6 MB の行の読取で 9 往復になっていた。
    for (const cuts of [[], tableSlotCuts([1], 2)]) {
      const bed = await CostBed.of(
        [
          "CREATE TABLE f (id TEXT PRIMARY KEY, b0 TEXT, b1 TEXT)",
          ...Array.from({ length: 12 }, (_, i) => `INSERT INTO f VALUES ('k${10 + i}', printf('%.300000c', 'x'), printf('%.300000c', 'y'))`),
          "CREATE TABLE g (id INTEGER PRIMARY KEY, body TEXT)",
          "INSERT INTO g VALUES (1, printf('%.8000000c', 'z'))",
        ],
        spansFromCuts(cuts),
      );
      try {
        for (const [sql, trips] of [
          ["SELECT * FROM f WHERE id > 'k1' ORDER BY id LIMIT 10", 7],
          ["SELECT * FROM g WHERE id = 1", 8],
        ] as const) {
          const got = await bed.measure(sql, "auto");
          const shape = (o: Outcome) => ("error" in o ? o.error : o.rows.map((r) => r.map((v) => (v && v.tag === "text" ? `${v.value.length}${v.value[0]}` : String((v as { value?: unknown } | null)?.value)))));
          expect(shape(got.outcome), sql).toEqual(shape(bed.sqlite(sql, "auto")));
          if (process.env.STATS) console.log("TOAST", cuts.length, got.trips, got.methods, sql);
          expect(got.trips, `${sql}: ${got.methods}`).toBeLessThanOrEqual(trips);
        }
      } finally {
        bed.close();
      }
    }
  }, 120_000);

  it("Bundle A P1-2(c): Coprocessor は WHERE フィルタで落ちる行の TOAST チャンクを水和しない", async () => {
    const c = new SimCluster({ regions: 1, coprocessorRunner: runV2Coprocessor });
    try {
      await c.run(
        (async () => {
          const sql = new SqlEngine(c.client);
          await sql.run("CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, body TEXT)");
          for (let i = 1; i <= 12; i++) {
            await sql.run("INSERT INTO docs VALUES (?, ?, ?)", [
              sqlInt(BigInt(i)),
              sqlText(`t${i}`),
              sqlText(String(i % 10).repeat(1_500_000)),
            ]);
          }
          const db = (c as unknown as { nodes: Map<string, { db: SqliteBackend }> }).nodes.get("r0")!.db;
          let ovSelects = 0;
          const origExec = db.exec.bind(db);
          db.exec = ((q: string, ...args: unknown[]) => {
            if (q.includes("FROM overflow_latest")) ovSelects++;
            return origExec(q, ...(args as Parameters<SqliteBackend["exec"]> extends [string, ...infer R] ? R : never));
          }) as SqliteBackend["exec"];
          try {
            const res = await sql.run("SELECT length(body) FROM docs WHERE title = 't7'");
            expect(res.rows).toEqual([[sqlInt(1_500_000n)]]);
            // 1.5 MB = 3 チャンクだけ読む (12 行全水和 = 36 チャンクではない)。
            expect(ovSelects).toBe(3);
          } finally {
            db.exec = origExec;
          }
        })(),
      );
    } finally {
      c.close();
    }
  }, 60_000);

  it("Bundle A P2-1: WITHOUT ROWID 表で行閾値 512 KiB を超えても主キー列は外部化されず CREATE INDEX が SQLite と一致する", async () => {
    const ref = new DatabaseSync(":memory:");
    const c = new SimCluster({ regions: 1, coprocessorRunner: runV2Coprocessor });
    try {
      await c.run(
        (async () => {
          const sql = new SqlEngine(c.client);
          const cols = Array.from({ length: 14 }, (_, i) => `c${i} TEXT`).join(", ");
          const ddl = `CREATE TABLE w (k TEXT PRIMARY KEY, meta TEXT, ${cols}) WITHOUT ROWID`;
          ref.exec(ddl);
          await sql.run(ddl);
          const k = "K".repeat(50_000);
          const vals = [k, "m", ...Array.from({ length: 14 }, (_, i) => String.fromCharCode(97 + i).repeat(40_000))];
          const ph = vals.map(() => "?").join(",");
          ref.prepare(`INSERT INTO w VALUES (${ph})`).run(...vals);
          await sql.run(`INSERT INTO w VALUES (${ph})`, vals.map((v) => sqlText(v)));

          // 主キー列 (slot 0) は本体行にインラインのまま残る。
          const db = (c as unknown as { nodes: Map<string, { db: SqliteBackend }> }).nodes.get("r0")!.db;
          for (const r of db.exec("SELECT key, value FROM latest WHERE deleted=0")) {
            const h = decodeDataKeyHeader(r.key as Uint8Array);
            if (!h || h.kind !== 0) continue;
            const raw = decodeRawRow(r.value as Uint8Array);
            expect(isToastPointer(raw[0]!)).toBe(false);
          }

          ref.exec("UPDATE w SET meta = 'm2'");
          await sql.run("UPDATE w SET meta = 'm2'");
          ref.exec("CREATE INDEX w_meta ON w(meta)");
          await sql.run("CREATE INDEX w_meta ON w(meta)");
          ref.exec("CREATE UNIQUE INDEX w_c0 ON w(c0)");
          await sql.run("CREATE UNIQUE INDEX w_c0 ON w(c0)");
          expect((await sql.run("SELECT length(k), meta FROM w WHERE meta = 'm2'")).rows).toEqual([
            [sqlInt(50_000n), sqlText("m2")],
          ]);
          expect((await sql.run(`SELECT length(k), meta FROM w WHERE c0 = '${"a".repeat(40_000)}'`)).rows).toEqual([
            [sqlInt(50_000n), sqlText("m2")],
          ]);
        })(),
      );
    } finally {
      c.close();
      ref.close();
    }
  }, 60_000);

  it("Bundle A P2-2: encodeExchange は余剰容量を持たない実寸 Uint8Array を返す (構造化複製での倍増防止)", () => {
    const big = fromRows([[sqlText("Z".repeat(2_000_000))]]);
    const encoded = encodeExchange({
      from: { queryId: "q1", stageId: 0, taskId: 0, attemptId: "a1" },
      batches: [big],
    });
    expect(encoded.byteOffset).toBe(0);
    expect(encoded.byteLength).toBe(encoded.buffer.byteLength);
  });

  it("Bundle A P3-1/P3-2: 旧 tombstones(commit_ts) 索引が (commit_ts,seq) へ移行され、gcTombstones は本体連続削除下でも overflow を飢餓させない", () => {
    const db = new SqliteBackend();
    try {
      db.exec("CREATE TABLE meta_state(k TEXT PRIMARY KEY, v BLOB)");
      db.exec(
        "CREATE TABLE latest(key BLOB PRIMARY KEY, commit_ts BLOB NOT NULL, born_ts BLOB NOT NULL, deleted INTEGER NOT NULL, value BLOB)",
      );
      db.exec("CREATE INDEX tombstones ON latest(commit_ts) WHERE deleted=1");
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

      const store = new MvccStore(db, { genMaxBatches: 2 });
      const idxCols = db.exec("PRAGMA index_info(tombstones)").map((r) => r.name);
      expect(idxCols).toEqual(["commit_ts", "seq"]);

      // 本体 10 件・overflow 10 件の削除墓標を作り、limit=6 でも両側が公平に回収されることを確認。
      const blobId = new Uint8Array(16);
      blobId[15] = 9;
      const t1 = encodeHlc(100, 0);
      const t2 = encodeHlc(200, 0);
      const t3 = encodeHlc(300, 0);
      const puts = [];
      const dels = [];
      for (let i = 0; i < 10; i++) {
        const mk = new Uint8Array([0x64, 0, 0, 0, 1, 0, i, 0, 0, 0, 0, i]);
        const ok = encodeOverflowChunkKey(encodeDataRowKey(1, 0, [sqlInt(BigInt(i + 1))]), blobId, 0);
        puts.push({ kind: "put" as const, key: mk, value: new Uint8Array([i]) });
        puts.push({ kind: "put" as const, key: ok, value: new Uint8Array([i]) });
        dels.push({ kind: "delete" as const, key: mk });
        dels.push({ kind: "delete" as const, key: ok });
      }
      store.applyCommitBatch(t1, puts);
      store.applyCommitBatch(t2, dels);
      store.applyCommitBatch(t3, [{ kind: "put", key: new Uint8Array([0x64, 0, 0, 0, 1, 0, 99, 0, 0, 0, 0, 1]), value: new Uint8Array([1]) }]);
      store.markWalFlushed(store.seq);
      expect(store.gcOldestGeneration(t2, null)).toBe(true);
      expect(store.gcTombstones(6)).toBe(6);
      const remMain = db.exec("SELECT count(*) AS n FROM latest WHERE deleted=1")[0]!.n as number;
      const remOv = db.exec("SELECT count(*) AS n FROM overflow_latest WHERE deleted=1")[0]!.n as number;
      expect(remMain).toBe(7);
      expect(remOv).toBe(7);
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

  // 指されたキーを行の頭へ切り下げなければ、行とそのチャンクが別の Region に分かれ、行を持つ Region は値を組み立てられない。
  replay("splitInsideRow", async (c) => {
    const sql = new SqlEngine(c.client);
    await sql.run("CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, body TEXT)");
    for (let i = 1; i <= 20; i++) await sql.run("INSERT INTO docs VALUES (?, ?, ?)", [sqlInt(BigInt(i)), sqlText(`t${i}`), sqlText("B".repeat(700_000) + i)]);
    // キーの順で 2 番目より後ろの行の、チャンクとチャンクの間を指す。
    const rows = Array.from({ length: 20 }, (_, i) => bigRowOf(c, "docs", BigInt(i + 1))).sort((a, b) => (bytesToHex(a.rowKey) < bytesToHex(b.rowKey) ? -1 : 1));
    const target = rows[7]!;
    const { right } = await c.splitter().splitRegion("r0", insideRowKeys(target.rowKey, target.blobId)[2]!, "fault-split-inside-row");
    const read = await sql.run("SELECT count(*), sum(length(body)) FROM docs").then(
      (r) => r.rows[0]!.map((v) => (v as { value: bigint }).value),
      () => null,
    );
    return {
      rowAndChunksTogether: bytesToHex(right.span.startKey) === bytesToHex(target.rowKey),
      snapshotExact: read !== null && read[0] === 20n && read[1] === BigInt(20 * 700_000 + 9 + 11 * 2),
    };
  });
});
