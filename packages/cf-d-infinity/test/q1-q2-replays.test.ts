// 反例の成否は観測値だけで判定する。例外や再生自体の失敗で赤を通さない。
import { expect, it } from "vitest";
import { ConflictError } from "../src/errors";
import { compareHlc, encodeHlc, nextHlcAfter } from "../src/hlc";
import { MvccStore, type StorageFaults } from "../src/storage/mvcc-store";
import { success, SimCluster, collect, type Faults } from "./sim/sim-cluster";
import { SqliteBackend } from "./sim/sqlite-backend";

const x = Uint8Array.of(1),
  y = Uint8Array.of(200);
const put = (key: Uint8Array) => ({ kind: "put", key, value: key }) as const;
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

function q2(fault: keyof Faults, invariant: string, check: (cluster: SimCluster) => Promise<boolean>) {
  it(`Q2 ${fault} → ${invariant}`, async () => {
    for (const enabled of [false, true]) {
      const c = new SimCluster({ regions: 2, faults: { [fault]: enabled } });
      try {
        expect(await check(c), invariant).toBe(!enabled);
      } finally {
        c.close();
      }
    }
  });
}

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
