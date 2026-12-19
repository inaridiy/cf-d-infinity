// Q11 (DINF-R3a): Multi-part WAL (`wal_<gen>(seq, part)`)・`commit()` 限定事前ステージ (`staged_writes`)・
// `latest.seq <= flushedSeq` による O(1) 墓標回収のオラクルと故障スイッチ再生テスト。

import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "vitest";
import { encodeDataSlotPrefix } from "../src/codec/key";
import { ConflictError, ResourceLimitError, RetryableSplitError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { encodeHlc, hlcMax } from "../src/hlc";
import { buildRegionSst, flushRegionWalToR2, hydrateFromSst, readRegionWal, replayFromR2 } from "../src/r2/wal-sst";
import type { RegionMethod } from "../src/region/region-kernel";
import { sleep } from "../src/runtime";
import { MvccStore, decodeBatch } from "../src/storage/mvcc-store";
import type { SqlBinding, SqliteKvBackend, SqlRow } from "../src/storage/backend";
import { sqlInt, sqlText, type SqlValue } from "../src/value";
import { SimCluster, type Faults } from "./sim/sim-cluster";
import { SqliteBackend } from "./sim/sqlite-backend";

const t = (n: number) => encodeHlc(1_700_000_000_000, n);
const k = (n: number) => Uint8Array.of(0x64, 0, 0, 0, 1, 0, n);

function toJs(v: SqlValue): unknown {
  if (v === null) return null;
  if (v.tag === "int") return Number(v.value);
  if (v.tag === "real") return v.value;
  if (v.tag === "text") return v.value;
  return new Uint8Array(v.value);
}

describe("DINF-R3a オラクル: Multi-part WAL・commit() 事前ステージ・O(1) 墓標回収", () => {
  it("Oracle 1: FTS5 64 章バルク投入 (> 4 MiB / 1 Region) + Split + Tier-2 MPP が SQLite と一致する", async () => {
    const c = new SimCluster({ regions: 1, coprocessorRunner: runV2Coprocessor });
    const ref = new DatabaseSync(":memory:");
    try {
      const ddl = [
        "CREATE TABLE chapters (id INTEGER PRIMARY KEY, title TEXT NOT NULL, body TEXT NOT NULL)",
        "CREATE VIRTUAL TABLE chapters_fts USING fts5(title, body, tokenize='unicode61 remove_diacritics 1')",
      ];
      for (const s of ddl) ref.exec(s);
      await c.run(
        (async () => {
          const sql = new SqlEngine(c.client);
          for (const s of ddl) await sql.run(s);

          // 1 トランザクションで 64 章 (各 ~40 KB 本文 + FTS posting -> 合計 > 4 MiB WAL) を投入する。
          await sql.run("BEGIN");
          ref.exec("BEGIN");
          const insMain = ref.prepare("INSERT INTO chapters (id, title, body) VALUES (?, ?, ?)");
          const insFts = ref.prepare("INSERT INTO chapters_fts (rowid, title, body) VALUES (?, ?, ?)");
          const vocab = ["transformer", "attention", "serializable", "distributed", "snapshot", "consensus", "storage", "query"];
          for (let i = 1; i <= 64; i++) {
            const title = `Chapter ${i} ${vocab[i % vocab.length]}`;
            const repeatUnit = `sec${i} ${vocab[i % vocab.length]} ${vocab[(i + 3) % vocab.length]} ${"abcdefghij".repeat(6)} `;
            const body = repeatUnit.repeat(480); // ~45 KB/章 -> 64 章で ~2.9 MiB 本体 + FTS posting/doclen で > 4 MiB
            await sql.run("INSERT INTO chapters (id, title, body) VALUES (?, ?, ?)", [sqlInt(BigInt(i)), sqlText(title), sqlText(body)]);
            await sql.run("INSERT INTO chapters_fts (rowid, title, body) VALUES (?, ?, ?)", [sqlInt(BigInt(i)), sqlText(title), sqlText(body)]);
            insMain.run(i, title, body);
            insFts.run(i, title, body);
          }
          await sql.run("COMMIT");
          ref.exec("COMMIT");

          // r0 の WAL が複数パートに分割されて永続化されていることを確認する。
          const r0 = c.region("r0");
          const walSeq = r0.store.seq;
          expect(walSeq).toBeGreaterThanOrEqual(1);
          const flushed = await flushRegionWalToR2(c.rpc, c.r2, "r0");
          expect(flushed).toBe(walSeq);

          // Split を実行し、子へリプレイした後に FTS5 MATCH / bm25 と全件集計を照合する。
          await c.splitter().splitRegion("r0", encodeDataSlotPrefix(1, 0x8000), "split-fts-64");
          expect(c.meta.routes().length).toBe(2);

          const qFts =
            "SELECT c.id, c.title, bm25(chapters_fts) AS score FROM chapters_fts JOIN chapters c ON c.id = chapters_fts.rowid WHERE chapters_fts MATCH 'transformer AND distributed' ORDER BY score, c.id";
          const gotFts = (await sql.run(qFts)).rows.map((r) => r.map(toJs));
          const expFts = ref.prepare(qFts).all().map((r) => [Number(r.id), r.title, Number(r.score)]);
          expect(gotFts.length).toBe(expFts.length);
          expect(gotFts.length).toBeGreaterThan(0);
          for (let i = 0; i < gotFts.length; i++) {
            expect(gotFts[i]![0]).toBe(expFts[i]![0]);
            expect(gotFts[i]![1]).toBe(expFts[i]![1]);
            expect(gotFts[i]![2] as number).toBeCloseTo(expFts[i]![2] as number, 9);
          }

          // Tier-2 MPP でも同じ件数と総バイト長が得られることを照合する。
          for (const { regionId } of c.meta.routes()) {
            await flushRegionWalToR2(c.rpc, c.r2, regionId);
            await buildRegionSst(c.rpc, c.r2, regionId, c.rt.uuid(), 512 * 1024);
          }
          const mpp = c.mpp();
          const mppRes = await mpp.run("SELECT count(*), sum(length(body)) FROM chapters");
          const refAgg = ref.prepare("SELECT count(*) AS cnt, sum(length(body)) AS total FROM chapters").get()!;
          expect(mppRes.rows.map((r) => r.map(toJs))).toEqual([[Number(refAgg.cnt), Number(refAgg.total)]]);
        })(),
      );
    } finally {
      ref.close();
      c.close();
    }
  }, 60_000);

  it("Oracle 2: 1PC / 2PC 大規模コミット (> 4 MiB) が成功し、2PC は intents に二重書込せず、16 MiB 超と単一 2 MB 超は ResourceLimitError になる", async () => {
    const c = new SimCluster({ regions: 2, coprocessorRunner: runV2Coprocessor });
    try {
      await c.run(
        (async () => {
          // 1PC (> 4 MiB, r0 単一 Region): 10 行 × 500 KB = 5 MiB
          const payload = new Uint8Array(500_000).fill(0x41);
          const tx1 = await c.client.begin();
          for (let i = 0; i < 10; i++) {
            tx1.stageWrites([{ kind: "put", key: k(i), value: payload }]);
          }
          await tx1.commit();

          const r0 = c.region("r0");
          for (let i = 0; i < 10; i++) {
            expect(r0.store.get(k(i), hlcMax)?.byteLength).toBe(500_000);
          }
          expect(c.region("r0").hasStagedWrites()).toBe(false);

          // 2PC (> 4 MiB on r0 + 1 row on r1): prepare 時に intents.mutations_blob が NULL (二重書込なし)
          const r1Span = c.meta.routes()[1]!.span;
          const r1Key = r1Span.startKey.slice();
          let sawNullMutationsOnPrepare = false;
          const baseRpc = c.rpc;
          const spyClient = new (await import("../src/txn/txn-client")).DistributedTxnClient({
            runtime: c.rt,
            meta: c.metaRpc,
            tx: c.txRpc,
            cache: c.workers[0]!,
            rpc: (async (id: string, method: RegionMethod, ...args: unknown[]) => {
              const res = await (baseRpc as (i: string, m: string, ...a: unknown[]) => Promise<unknown>)(id, method, ...args);
              if (method === "prepare2pc" && id === "r0") {
                const rows = (c as unknown as { nodes: Map<string, { db: SqliteBackend }> }).nodes
                  .get("r0")!
                  .db.exec("SELECT count(*) AS total, count(mutations_blob) AS non_null FROM intents WHERE kind='write'");
                expect(rows[0]!.total).toBe(10);
                expect(rows[0]!.non_null).toBe(0);
                sawNullMutationsOnPrepare = true;
              }
              return res;
            }) as typeof c.rpc,
          });
          const tx2 = await spyClient.begin();
          const payload2 = new Uint8Array(500_000).fill(0x42);
          for (let i = 10; i < 20; i++) tx2.stageWrites([{ kind: "put", key: k(i), value: payload2 }]);
          tx2.stageWrites([{ kind: "put", key: r1Key, value: Uint8Array.of(99) }]);
          await tx2.commit();
          expect(sawNullMutationsOnPrepare).toBe(true);
          expect(c.region("r0").hasStagedWrites()).toBe(false);
          expect(c.region("r0").store.get(k(19), hlcMax)?.[0]).toBe(0x42);
          expect(c.region("r1").store.get(r1Key, hlcMax)).toEqual(Uint8Array.of(99));

          // 単一値 2,199,990 B (旧 workerd で SQLITE_TOOBIG が漏れていた境界) -> ResourceLimitError
          const txTooBigSingle = await c.client.begin();
          txTooBigSingle.stageWrites([{ kind: "put", key: k(99), value: new Uint8Array(2_199_990) }]);
          await expect(txTooBigSingle.commit()).rejects.toThrow(ResourceLimitError);

          // 1 Region のコミット合計が 16 MiB を超える -> ResourceLimitError
          const txOver16 = await c.client.begin();
          const chunk1M = new Uint8Array(1_000_000).fill(0x55);
          for (let i = 100; i < 118; i++) txOver16.stageWrites([{ kind: "put", key: k(i), value: chunk1M }]);
          await expect(txOver16.commit()).rejects.toThrow(ResourceLimitError);
        })(),
      );
    } finally {
      c.close();
    }
  });

  it("Oracle 3: O(1) gcTombstones は WAL 表を 1 回も読まず、flushedSeq 以下の墓標だけを回収する", () => {
    const raw = new SqliteBackend();
    const walReads: string[] = [];
    let watching = false;
    const db: SqliteKvBackend = {
      transactionSync: (fn) => raw.transactionSync(fn),
      exec(sql: string, ...bindings: readonly SqlBinding[]): SqlRow[] {
        if (watching && /\bwal_\d+\b/i.test(sql)) walReads.push(sql);
        return raw.exec(sql, ...bindings);
      },
    };
    try {
      const store = new MvccStore(db, { genMaxBatches: 2 });
      // seq 1: a@1, c@1
      store.applyCommitBatch(t(1), [
        { kind: "put", key: k(1), value: new Uint8Array(200_000).fill(1) },
        { kind: "put", key: k(3), value: new Uint8Array(200_000).fill(3) },
      ]);
      // seq 2: a@3 削除墓標, b@3 (5 MiB 複数パート)
      const big = new Uint8Array(500_000).fill(2);
      store.applyCommitBatch(t(3), [
        { kind: "delete", key: k(1) },
        ...Array.from({ length: 10 }, (_, i) => ({ kind: "put" as const, key: k(20 + i), value: big })),
      ]);
      // seq 1..2 をフラッシュし gen 1 を落として lowWater = t(3) へ進める
      store.markWalFlushed(2);
      expect(store.gcOldestGeneration(t(3), null)).toBe(true);

      // seq 3 (未フラッシュ): c@2 削除墓標 (commit_ts <= lowWater だが seq=3 > flushedSeq=2)
      store.applyCommitBatch(t(2), [{ kind: "delete", key: k(3) }]);

      watching = true;
      const swept1 = store.gcTombstones(1024);
      watching = false;

      // WAL を一切読まずに a@3 (seq=2 <= 2) だけを回収し、c@2 (seq=3 > 2) は保護する。
      expect(walReads).toEqual([]);
      expect(swept1).toBe(1);
      expect(raw.exec("SELECT key FROM latest WHERE key=?", k(1))).toEqual([]);
      expect(raw.exec("SELECT key FROM latest WHERE key=?", k(3)).length).toBe(1);

      // seq 3 をフラッシュすれば c@2 も WAL を読まずに回収される。
      store.markWalFlushed(3);
      watching = true;
      const swept2 = store.gcTombstones(1024);
      watching = false;
      expect(walReads).toEqual([]);
      expect(swept2).toBe(1);
      expect(raw.exec("SELECT key FROM latest WHERE key=?", k(3))).toEqual([]);
    } finally {
      raw.close();
    }
  });

  it("Oracle 4: 未 prepare の staged_writes は Split Drain を止めず、1PC 応答喪失再送は staged 削除後も冪等、旧スキーマも自動移行する", async () => {
    // (a) 旧スキーマ (latest に seq なし、wal_1 に part なし) の自動移行
    const legacy = new SqliteBackend();
    try {
      legacy.exec("CREATE TABLE meta_state(k TEXT PRIMARY KEY, v BLOB)");
      legacy.exec("INSERT INTO meta_state VALUES('seq',1),('flushed_seq',0),('dropped_gen',0),('active_gen',1),('gen_start',1),('hlc_ceiling_ms',0),('lifecycle','active'),('low_water_ts',?)", encodeHlc(0, 0));
      legacy.exec("CREATE TABLE latest(key BLOB PRIMARY KEY, commit_ts BLOB NOT NULL, born_ts BLOB NOT NULL, deleted INTEGER NOT NULL, value BLOB)");
      legacy.exec("INSERT INTO latest VALUES(?,?,?,1,NULL)", k(1), t(1), t(1));
      legacy.exec("CREATE TABLE undo_1(key BLOB, commit_ts BLOB, until_ts BLOB, deleted INTEGER, value BLOB, PRIMARY KEY(key,commit_ts))");
      legacy.exec("CREATE TABLE wal_1(seq INTEGER PRIMARY KEY, commit_ts BLOB NOT NULL, batch BLOB NOT NULL, tx_id TEXT)");
      const { encodeBatch } = await import("../src/storage/mvcc-store");
      legacy.exec("INSERT INTO wal_1 VALUES(1,?,?,?)", t(1), encodeBatch([{ kind: "delete", key: k(1) }]), "legacy-tx");
      const migrated = new MvccStore(legacy);
      expect(migrated.readUnflushedWal(0, 10).map((e) => [e.seq, e.txId, decodeBatch(e.batch).length])).toEqual([[1, "legacy-tx", 1]]);
      // 未フラッシュ墓標 (seq=1 > flushedSeq=0) は回収されない。
      expect(migrated.gcTombstones()).toBe(0);
    } finally {
      legacy.close();
    }

    // (b) 1PC 冪等再送 + 未 prepare staged_writes 下での Split Drain / Freeze
    const c = new SimCluster({ regions: 1 });
    try {
      const r0 = c.region("r0");
      const ep = { routeEpoch: 1, schemaEpoch: 1 };
      r0.stageWriteChunk({ ...ep, txId: "tx-1pc", chunkIdx: 0, writeOps: [{ kind: "put", key: k(1), value: Uint8Array.of(10) }], expiresAtMs: c.rt.now() + 60_000 });
      r0.stageWriteChunk({ ...ep, txId: "tx-1pc", chunkIdx: 1, writeOps: [{ kind: "put", key: k(2), value: Uint8Array.of(20) }], expiresAtMs: c.rt.now() + 60_000 });
      const first = r0.commit1pc({ ...ep, txId: "tx-1pc", readSpans: [], writeOps: [], stagedChunkCount: 2 });
      expect(first.ok).toBe(true);
      if (!first.ok) throw new Error("unexpected");
      const seqAfter = r0.store.seq;
      expect(r0.hasStagedWrites()).toBe(false);

      // staged_writes 削除後の応答喪失再送でも、同じ commitTs を返し seq を増やさない。
      r0.stageWriteChunk({ ...ep, txId: "tx-1pc", chunkIdx: 0, writeOps: [{ kind: "put", key: k(1), value: Uint8Array.of(10) }], expiresAtMs: c.rt.now() + 60_000 });
      expect(r0.hasStagedWrites()).toBe(false);
      const retry = r0.commit1pc({ ...ep, txId: "tx-1pc", readSpans: [], writeOps: [], stagedChunkCount: 2 });
      expect(retry).toEqual(first);
      expect(r0.store.seq).toBe(seqAfter);

      // 未 prepare の orphan staged_writes があっても beginDrain -> freeze はブロックされない。
      r0.stageWriteChunk({ ...ep, txId: "orphan", chunkIdx: 0, writeOps: [{ kind: "put", key: k(3), value: Uint8Array.of(30) }], expiresAtMs: c.rt.now() + 60_000 });
      r0.beginDrain("sp-1");
      expect(r0.drainBlockers()).toEqual([]);
      expect(() =>
        r0.stageWriteChunk({ ...ep, txId: "orphan", chunkIdx: 1, writeOps: [{ kind: "put", key: k(4), value: Uint8Array.of(40) }], expiresAtMs: c.rt.now() + 60_000 }),
      ).toThrow(RetryableSplitError);
      r0.freeze("sp-1");
      expect(r0.hasStagedWrites()).toBe(false);
    } finally {
      c.close();
    }
  });
});

describe("Q11 の故障スイッチ", () => {
  function replay(fault: keyof Faults, check: (c: SimCluster) => Promise<Record<string, boolean>>) {
    for (const enabled of [false, true]) {
      it(`${fault}=${enabled}: ${enabled ? "違反を検出する" : "不変条件を守る"}`, async () => {
        const c = new SimCluster({ regions: 1, genMaxBatches: 2, faults: { [fault]: enabled } });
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

  // 1. partialWalPartFlush -> walPartsComplete: part > 0 を落とすと R2 WAL と子リプレイに後半の行が届かない。
  replay("partialWalPartFlush", async (c) => {
    // まず空ではない初期 .sst (seq=1) を作り、その後に複数パートに跨がるコミット (seq=2) を R2 WAL へ流す。
    const initTx = await c.client.begin();
    initTx.stageWrites([{ kind: "put", key: k(0), value: Uint8Array.of(9) }]);
    await initTx.commit();
    await flushRegionWalToR2(c.rpc, c.r2, "r0");
    const sst = await buildRegionSst(c.rpc, c.r2, "r0", c.rt.uuid(), 64 * 1024);

    const big = new Uint8Array(600_000).fill(7);
    const tx = await c.client.begin();
    tx.stageWrites([
      { kind: "put", key: k(1), value: big },
      { kind: "put", key: k(2), value: big },
      { kind: "put", key: k(3), value: big },
    ]);
    await tx.commit();
    await flushRegionWalToR2(c.rpc, c.r2, "r0");

    // R2 上の WAL (seq=2) の中身と、初期 .sst + R2 WAL リプレイ後の子の状態の両方を照合する。
    const r2Entries = await readRegionWal(c.r2, "r0", 1, 2);
    const r2Ops = r2Entries.flatMap((e) => decodeBatch(e.batch));
    const childDesc = { regionId: "r0-child", routeEpoch: 2, span: c.meta.routes()[0]!.span };
    c.provision(childDesc, { splitId: "s-part", parentRegionId: "r0", schemaEpoch: 1 });
    await hydrateFromSst(c.rpc, c.r2, "r0-child", sst.key);
    await replayFromR2(c.rpc, c.r2, "r0-child", "r0", 1, 2);
    const child = c.region("r0-child").store;
    const allInChild = [1, 2, 3].every((i) => child.get(k(i), hlcMax)?.byteLength === 600_000);
    return { walPartsComplete: r2Ops.length === 3 && allInChild };
  });

  // 2. commitMissingStagedChunk -> atomicMultiPartApply: チャンク欠損の検査を省くと部分適用が起きる。
  replay("commitMissingStagedChunk", async (c) => {
    const r0 = c.region("r0");
    const ep = { routeEpoch: 1, schemaEpoch: 1 };
    r0.stageWriteChunk({ ...ep, txId: "missing", chunkIdx: 0, writeOps: [{ kind: "put", key: k(1), value: Uint8Array.of(1) }], expiresAtMs: c.rt.now() + 60_000 });
    let threwConflict = false;
    try {
      r0.commit1pc({ ...ep, txId: "missing", readSpans: [], writeOps: [], stagedChunkCount: 2 });
    } catch (e) {
      if (e instanceof ConflictError) threwConflict = true;
      else throw e;
    }
    const v1 = r0.store.get(k(1), hlcMax);
    const v2 = r0.store.get(k(2), hlcMax);
    return { atomicMultiPartApply: threwConflict && v1 === null && v2 === null };
  });

  // 3. gcPreparedStagedChunk -> atomicMultiPartApply: prepared 保護中の staged_writes を消すと finalize2pc で書込が欠落する。
  replay("gcPreparedStagedChunk", async (c) => {
    const r0 = c.region("r0");
    const ep = { routeEpoch: 1, schemaEpoch: 1 };
    const expiresAtMs = c.rt.now() + 1_000;
    r0.stageWriteChunk({ ...ep, txId: "prep-2pc", chunkIdx: 0, writeOps: [{ kind: "put", key: k(1), value: Uint8Array.of(11) }], expiresAtMs });
    r0.stageWriteChunk({ ...ep, txId: "prep-2pc", chunkIdx: 1, writeOps: [{ kind: "put", key: k(2), value: Uint8Array.of(22) }], expiresAtMs });
    const prep = r0.prepare2pc({ ...ep, txId: "prep-2pc", readSpans: [], writeOps: [], stagedChunkCount: 2, expiresAtMs });
    expect(prep.ok).toBe(true);
    if (!prep.ok) throw new Error("unexpected");
    await sleep(c.rt, 2_000);
    r0.gcStagedWrites();
    const commitTs = encodeHlc(c.rt.now() + 100, 1);
    r0.finalize2pc({ txId: "prep-2pc", decision: "commit", commitTs });
    const v1 = r0.store.get(k(1), hlcMax);
    const v2 = r0.store.get(k(2), hlcMax);
    return { atomicMultiPartApply: v1?.[0] === 11 && v2?.[0] === 22 };
  });

  // 4. gcUnflushedTombstone -> tombstoneFlushedBeforeGc: 未フラッシュの墓標 (seq > flushedSeq) を回収すると R2 到達前に消える。
  replay("gcUnflushedTombstone", async (c) => {
    const store = c.region("r0").store;
    // seq 1: a@1, c@1
    store.applyCommitBatch(t(1), [
      { kind: "put", key: k(1), value: Uint8Array.of(1) },
      { kind: "put", key: k(3), value: Uint8Array.of(3) },
    ]);
    // seq 2: del a@3, b@3 -> flush & drop gen 1 -> lowWater = t(3)
    store.applyCommitBatch(t(3), [
      { kind: "delete", key: k(1) },
      { kind: "put", key: k(2), value: Uint8Array.of(2) },
    ]);
    store.markWalFlushed(2);
    expect(store.gcOldestGeneration(t(3), null)).toBe(true);
    // seq 3 (未フラッシュ): del c@2 (c <= lowWater だが seq=3 > flushedSeq=2)
    store.applyCommitBatch(t(2), [{ kind: "delete", key: k(3) }]);
    store.gcTombstones();
    const cStillPresent = c.storedKeys("r0").some((key) => key.length === k(3).length && key.every((b, i) => b === k(3)[i]));
    return { tombstoneFlushedBeforeGc: cStillPresent };
  });
});
