// 反例の成否は観測値だけで判定する。例外や再生自体の失敗で赤を通さない。
import { expect, it } from "vitest";
import { encodeDataRowKey, encodeKeyIndexKey, hashSlotOf, rowidSlot } from "../src/codec/key";
import { encodeRow } from "../src/codec/row";
import { ConflictError } from "../src/errors";
import { compareHlc, encodeHlc, nextHlcAfter } from "../src/hlc";
import { flushRegionWalToR2 } from "../src/r2/wal-sst";
import { OUTCOME_RETENTION_MS } from "../src/region/region-kernel";
import { MvccStore, type StorageFaults } from "../src/storage/mvcc-store";
import { success, SimCluster, collect, type Faults } from "./sim/sim-cluster";
import { spansFromCuts } from "./sim/region-cuts";
import { SqliteBackend } from "./sim/sqlite-backend";
import { sqlInt, sqlText } from "../src/value";

const x = Uint8Array.of(1),
  y = Uint8Array.of(200);
const put = (key: Uint8Array, value = key) => ({ kind: "put", key, value }) as const;
const span = { startKey: x, endKey: Uint8Array.of(2) };
const t = (n: number) => encodeHlc(n, 0);

function q1(fault: keyof StorageFaults, invariant: string, check: (store: MvccStore) => boolean) {
  it(`Q1 ${fault} → ${invariant}`, () => {
    for (const enabled of [false, true]) {
      const db = new SqliteBackend();
      const store = new MvccStore(db, { genMaxBatches: 2, faults: { [fault]: enabled } });
      expect(check(store), invariant).toBe(!enabled);
      db.close();
    }
  });
}

q1("flushByC", "walComplete", (s) => {
  s.applyCommitBatch(t(2), [put(x)]);
  const uploaded = s.readUnflushedWal(0, 1);
  s.markWalFlushed(1);
  s.applyCommitBatch(t(1), [put(y)]);
  uploaded.push(...s.readUnflushedWal(1, 1));
  return uploaded.length === 2 && uploaded[1]!.seq === 2;
});
q1("gcEarly", "snapshotExact", (s) => {
  s.applyCommitBatch(t(1), [put(x)]);
  s.applyCommitBatch(t(3), [{ kind: "delete", key: x }]);
  s.markWalFlushed(2);
  s.gcOldestGeneration(t(4), t(2));
  return s.get(x, t(2))?.[0] === 1;
});
q1("ignoreTombstone", "snapshotExact", (s) => {
  s.applyCommitBatch(t(1), [put(x)]);
  s.applyCommitBatch(t(3), [{ kind: "delete", key: x }]);
  s.applyCommitBatch(t(4), [put(x)]);
  return s.get(x, t(3)) === null;
});

// 墓標を早く消すと、まだ見えるはずの旧版も、削除があったことも辿れなくなる。
q1("gcTombstoneEarly", "snapshotExact", (s) => {
  s.applyCommitBatch(t(1), [put(x)]);
  s.applyCommitBatch(t(3), [{ kind: "delete", key: x }]);
  s.markWalFlushed(2);
  s.gcTombstones();
  const visible = s.get(x, t(2))?.[0] === 1;
  expect(s.changedSince(span, t(2))).toBe(visible);
  return visible;
});
q1("wrongBornTs", "snapshotExact", (s) => {
  s.applyCommitBatch(t(1), [put(x)]);
  s.applyCommitBatch(t(3), [put(x, y)]);
  return s.get(x, t(2))?.[0] === 1;
});

/** クラスタで再生する。故障を切れば check が真、入れれば偽になることを確かめる。 */
const replay = (model: string) => (
  fault: keyof Faults,
  invariant: string,
  check: (cluster: SimCluster) => Promise<boolean>,
  opts: ConstructorParameters<typeof SimCluster>[0] = {},
) =>
  it(`${model} ${fault} → ${invariant}`, async () => {
    for (const enabled of [false, true]) {
      const c = new SimCluster({ regions: 2, ...opts, faults: { [fault]: enabled } });
      try {
        expect(await check(c), invariant).toBe(!enabled);
      } finally {
        c.close();
      }
    }
  });
const q2 = replay("Q2");

const epoch = { routeEpoch: 1, schemaEpoch: 1 };
const txId = "writer";
function prepared(c: SimCluster) {
  const readTs = c.region("r0").issue();
  const expiresAtMs = c.rt.now() + 500;
  c.tx.register(txId, readTs, ["r0", "r1"], expiresAtMs);
  const times = [x, y].map(
    (key, i) =>
      success(c.region("r" + i).prepare2pc({
        ...epoch,
        txId,
        readTs,
        expiresAtMs,
        readSpans: [],
        writeOps: [put(key)],
      })).prepTs,
  );
  const commitTs = nextHlcAfter(times.sort(compareHlc)[1]!);
  c.tx.decideCommit(txId, commitTs);
  c.region("r0").finalize2pc({ txId, decision: "commit", commitTs });
  c.tx.recordParticipantAck(txId, "r0");
  return commitTs;
}

q2("readThroughIntent", "serializable", async (c) => {
  const commitTs = prepared(c);
  const ro = await c.client.begin({ readOnly: true, minReadTs: commitTs });
  return (await ro.getPoint(x))?.[0] === 1 && (await ro.getPoint(y))?.[0] === 200;
});
q2("gcBeforeAck", "atomicOutcome", async (c) => {
  const commitTs = prepared(c);
  c.tx.forget(txId);
  const decision = c.tx.inquireOrAbortExpired(txId, c.rt.now());
  const r = c.region("r1");
  r.finalize2pc(
    decision.state === "committed"
      ? { txId, decision: "commit", commitTs: decision.commitTs }
      : { txId, decision: "abort" },
  );
  return r.store.get(y, commitTs)?.[0] === 200;
});
q2("asyncFinalize", "postCommitVisible", async (c) => {
  const w = await c.client.begin();
  w.stageWrites([put(x), put(y)]);
  const { commitTs } = await w.commit();
  return [x, y].every((key, i) => {
    const r = c.region("r" + i);
    const now = r.current();
    return compareHlc(now, commitTs) >= 0 && r.store.get(key, now)?.[0] === key[0];
  });
});
q2("noHlcCeiling", "serializable", async (c) => {
  const r = c.region("r0");
  const early = r.issue();
  const readTs = encodeHlc(c.rt.now() + 500, 1);
  const seen = r.get({ ...epoch, key: x, readTs });
  expect(seen).toEqual({ status: "ok", value: null });
  c.restartRegion("r0");
  const { commitTs } = success(c
    .region("r0")
    .commit1pc({ ...epoch, txId, readTs: early, readSpans: [], writeOps: [put(x)] }));
  // 読取済みの時刻以下に後から書き込めてはならない。
  return compareHlc(commitTs, readTs) > 0;
});
q2("noEmptyCheck", "serializable", async (c) => {
  const a = await c.client.begin(),
    b = await c.client.begin();
  expect(await collect(a.scanKv(span))).toEqual([]);
  expect(await b.getPoint(y)).toBeNull();
  b.stageWrites([put(x)]);
  await b.commit();
  a.stageWrites([put(y)]);
  try {
    await a.commit();
    return false;
  } catch (e) {
    if (e instanceof ConflictError) return true;
    throw e;
  }
});
q2("noReadIntent", "serializable", async (c) => {
  const readTs = (await c.client.begin()).readTs;
  const req = { ...epoch, readTs, txId, expiresAtMs: c.rt.now() + 500 };
  // A は x を先に予約し、B が y を読んで x を書き終えた後で y を予約する。
  expect(c.region("r0").scan({ ...epoch, span, readTs })).toEqual({ status: "ok", value: [] });
  c.tx.register(txId, readTs, ["r0", "r1"], req.expiresAtMs);
  const p = c.region("r0").prepare2pc({ ...req, readSpans: [span], writeOps: [] });
  const b = await c.client.begin();
  expect(await b.getPoint(y)).toBeNull();
  b.stageWrites([put(x)]);
  try {
    await b.commit();
  } catch (e) {
    if (e instanceof ConflictError) return true;
    throw e;
  }
  const q = c.region("r1").prepare2pc({ ...req, readSpans: [], writeOps: [put(y)] });
  const commitTs = nextHlcAfter([success(p).prepTs, success(q).prepTs].sort(compareHlc)[1]!);
  c.tx.decideCommit(txId, commitTs);
  await c.tx.driveFinalize(txId, c.rpc, c.metaRpc);
  return c.region("r0").store.get(x, commitTs) === null || c.region("r1").store.get(y, commitTs) === null;
});

// ---- Q1 の確定結果の回収 ----

replay("Q1")("gcEndedEarly", "appliedOnce", async (c) => {
  const req = { ...epoch, txId, readSpans: [], writeOps: [put(x)] };
  const first = success(c.region("r0").commit1pc(req));
  // 応答を失った利用者が、保持期間の終わる直前に同じ ID で送り直す。WAL は R2 に届いているので、早い回収を止めるものは期間だけ。
  await flushRegionWalToR2(c.rpc, c.r2, "r0");
  await c.rt.advanceBy(OUTCOME_RETENTION_MS - 1_000);
  c.region("r0").issue();
  c.region("r0").gcEndedTxns();
  const again = success(c.region("r0").commit1pc(req));
  return c.region("r0").store.seq === 1 && compareHlc(first.commitTs, again.commitTs) === 0;
});

// ---- Q2 の不確実性窓と Read-Refresh ----
// 書き手と読み手は別々の Worker に置く。どちらも相手の時刻を知らされない。

async function write(c: SimCluster, ...keys: [Uint8Array, number][]) {
  const tx = await c.newWorker().begin();
  tx.stageWrites(keys.map(([key, v]) => put(key, Uint8Array.of(v))));
  return (await tx.commit()).commitTs;
}
/** x から読み始める取引。x を持つ r0 の時計が readTs を決める。 */
async function readerFromX(c: SimCluster) {
  const tx = await c.newWorker().begin({ readOnly: true });
  await tx.getPoint(x);
  return { y: async () => (await tx.getPoint(y))?.[0] ?? null };
}

q2(
  "skipUncertaintyRefresh",
  "strictExternalOrder",
  async (c) => {
    // r1 の時計は 500 ms 進んでいる。OK 済みの y の確定時刻は、遅れた r0 から始めた取引の readTs より後になる。
    await write(c, [y, 7]);
    return (await (await readerFromX(c)).y()) === 7;
  },
  { skewMs: [0, 500] },
);
q2(
  "windowIgnoresLogical",
  "strictExternalOrder",
  async (c) => {
    // ずれがちょうど窓の幅に等しい。同じ 1 ms の 2 回目の確定は、物理部が窓の端にあり、論理部だけが readTs より大きい。
    await write(c, [y, 6]);
    await write(c, [y, 7]);
    return (await (await readerFromX(c)).y()) === 7;
  },
  { skewMs: [0, 500], maxClockOffsetMs: 500 },
);
q2(
  "windowLatestOnly",
  "strictExternalOrder",
  async (c) => {
    await write(c, [y, 6]);
    const reader = await readerFromX(c);
    // 開始後の上書きは窓より後になる。その下に残る OK 済みの版は窓の中にある。
    await c.rt.advanceBy(200);
    await write(c, [y, 7]);
    return (await reader.y()) === 6;
  },
  { skewMs: [0, 500], maxClockOffsetMs: 600 },
);
q2(
  "followSkipsWindow",
  "strictExternalOrder",
  async (c) => {
    // 宣言した主キーの項目と、その指す行。行の slot は項目と同じ (自動採番の rowid) で、どちらも r0 にある (d/ の鍵)。
    // r0 の時計は 500 ms 進んでいる。
    const follow = { tableId: 1, indexId: 2 };
    const rowid = sqlInt(64 * 5 + hashSlotOf(sqlText("k")));
    const entry = encodeKeyIndexKey(follow.tableId, follow.indexId, [sqlText("k")], []);
    const row = encodeDataRowKey(follow.tableId, rowidSlot(rowid.value), [rowid]);
    const tx0 = await c.newWorker().begin();
    tx0.stageWrites([put(entry, encodeRow([sqlText("k"), rowid])), put(row, Uint8Array.of(6))]);
    await tx0.commit();
    // 項目の版が、後から始まる読み手の窓より前になるまで待ってから、行だけを書き換える (項目は変わらない)。
    await c.rt.advanceBy(700);
    await write(c, [row, 7]);
    // 遅れた r1 の y から読み始める。OK 済みの行の版は readTs より後で、窓の中にある。項目の窓には何もないので、行の窓を
    // 調べなければ、Region は古い行を返す。
    const tx = await c.newWorker().begin({ readOnly: true });
    await tx.getPoint(y);
    await tx.batchGet([entry], { follow });
    // 行は、項目と一緒に読んだ値で答える (Region へは行かない)。
    const gets = c.regionRpcCounts.get("get");
    const value = (await tx.getPoint(row))?.[0];
    expect(c.regionRpcCounts.get("get")).toBe(gets);
    return value === 7;
  },
  // 表の鍵 (d/) の全部を r0 に、y を r1 に置く。
  { skewMs: [500, 0], regionSpans: spansFromCuts([Uint8Array.of(0x80)]) },
);
q2("hlcAheadOfWall", "strictExternalOrder", async (c) => {
  // r1 が続けて再起動する。物理時計のずれはない。
  for (let i = 0; i < 5; i++) {
    c.restartRegion("r1");
    c.region("r1").issue();
  }
  await write(c, [y, 7]);
  return (await (await readerFromX(c)).y()) === 7;
});
q2("refreshIgnoresIntent", "serializable", async (c) => {
  // y を読んだ後に、x と y への 2PC が確定し、x にだけ適用された。y の予約は readTs より後なので、読取時には無視できた。
  const tx = await c.newWorker().begin({ readOnly: true });
  expect(await tx.getPoint(y)).toBeNull();
  prepared(c);
  try {
    // 引き上げた後の時刻では y も確定済みなので、x の新しい値を、読んだ y と並べて返してはならない。
    return (await tx.getPoint(x)) === null;
  } catch (e) {
    if (e instanceof ConflictError) return true;
    throw e;
  }
});
q2(
  "refreshNoClock",
  "serializable",
  async (c) => {
    // r0 の時計は 500 ms 進んでいる。遅れた r1 で y を読み、x の確定時刻まで readTs を引き上げる。
    await write(c, [x, 5]);
    const tx = await c.newWorker().begin({ readOnly: true });
    expect(await tx.getPoint(y)).toBeNull();
    const started = tx.readTs;
    expect((await tx.getPoint(x))?.[0]).toBe(5);
    expect(compareHlc(tx.readTs, started)).toBe(1);
    // その後の y への確定は、引き上げた readTs より後でなければならない。
    await write(c, [y, 7]);
    return (await tx.getPoint(y)) === null;
  },
  { skewMs: [500, 0] },
);
