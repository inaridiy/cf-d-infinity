// Q2b (Single-Writer HLC Read-Fence) & Q2c (3-RTT 2PC: 暗黙登録・commitAndFinalize・ピギーバック forget・単調時計期限合意) の
// 規則 2 オラクルおよび全 10 故障スイッチ反例再生テスト。

import { describe, expect, it } from "vitest";
import { encodeDataRowKey, encodeDataSlotPrefix, nextKeyAfter } from "../src/codec/key";
import { ConflictError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { compareHlc, DEFAULT_MAX_CLOCK_OFFSET_MS, encodeHlc, nextHlcAfter, type HlcBytes } from "../src/hlc";
import { RegionMaintenance } from "../src/region/maintenance";
import { COMMIT_RETRY_BUDGET_MS, type RegionMethod, type RegionRpc } from "../src/region/region-kernel";
import { sleep, type Runtime } from "../src/runtime";
import { SW_TX_PREFIX } from "../src/txn/fan-out";
import { TxDO, type TxRpc } from "../src/txn/txdo";
import { DistributedTxnClient } from "../src/txn/txn-client";
import { sqlInt, sqlText } from "../src/value";
import { simSlot } from "./sim/region-cuts";
import { SimCluster, success, type Faults } from "./sim/sim-cluster";
import { SqliteBackend } from "./sim/sqlite-backend";

// 位置 (0..65535) を slot に縮める。位置も鍵に入れるので、同じ slot に入る位置どうしでも別のキーになる。
const keyOf = (position: number, id = 1) => encodeDataRowKey(1, simSlot(position), [sqlInt(BigInt(position)), sqlInt(BigInt(id))]);
const put = (key: Uint8Array, tag: number) => ({ kind: "put" as const, key, value: Uint8Array.of(tag) });
const point = (key: Uint8Array) => ({ startKey: key, endKey: nextKeyAfter(key) });

describe("DINF-R2B-1 オラクル (3-RTT 2PC & Single-Writer HLC Read-Fence)", () => {
  it("Single-Writer (1 書込 + N 読取 Region) は TxDO RPC 0 回・読取先への書込/intent 0 回・3 RTT で SQLite と一致する", async () => {
    const c = new SimCluster({ regions: 4, coprocessorRunner: runV2Coprocessor });
    try {
      await c.run(
        (async () => {
          const sql = new SqlEngine(c.client);
          await sql.run("CREATE TABLE kv (id INTEGER PRIMARY KEY, v TEXT NOT NULL)");
          // 4 Region (r0..r3) すべてに少なくとも 1 行ずつ配置する。
          for (let id = 1; id <= 24; id++) {
            await sql.run("INSERT INTO kv VALUES (?, ?)", [sqlInt(BigInt(id)), sqlText(`init-${id}`)]);
          }
          // r0, r1, r2, r3 それぞれに属する id を 1 件ずつ選ぶ。
          const routes = c.meta.routes();
          const idInRegion = new Map<string, number>();
          for (let id = 1; id <= 24; id++) {
            const k = encodeDataRowKey(1, 0, [sqlInt(BigInt(id))]);
            void k;
            const table = c.meta.getCatalog().tablesByFoldedName.get("kv")!;
            const { encodeDataKeyForPk } = await import("../src/codec/index-entry");
            const rk = encodeDataKeyForPk(table, [sqlInt(BigInt(id))]);
            const owner = routes.find(
              (r) =>
                Buffer.compare(r.span.startKey, rk) <= 0 && Buffer.compare(rk, r.span.endKey) < 0,
            )!;
            if (!idInRegion.has(owner.regionId)) idInRegion.set(owner.regionId, id);
          }
          expect(idInRegion.size).toBe(4);
          const [id0, id1, id2, id3] = ["r0", "r1", "r2", "r3"].map((r) => idInRegion.get(r)!);

          c.trace.length = 0;
          await sql.run("BEGIN");
          const r0v = await sql.run("SELECT v FROM kv WHERE id = ?", [sqlInt(BigInt(id0!))]);
          const r1v = await sql.run("SELECT v FROM kv WHERE id = ?", [sqlInt(BigInt(id1!))]);
          const r2v = await sql.run("SELECT v FROM kv WHERE id = ?", [sqlInt(BigInt(id2!))]);
          const combined = `${(r0v.rows[0]![0] as { value: string }).value}|${(r1v.rows[0]![0] as { value: string }).value}|${(r2v.rows[0]![0] as { value: string }).value}`;
          await sql.run("UPDATE kv SET v = ? WHERE id = ?", [sqlText(combined), sqlInt(BigInt(id3!))]);
          await sql.run("COMMIT");

          // TxDO への RPC は 0 回、読取先 r0..r2 への prepare2pc/finalize2pc も 0 回、r3 に Single-Writer だけ！
          const events = c.trace.map((e) => {
            const [, id, method] = e.split(" ");
            return `${id} ${method}`;
          });
          const txCalls = events.filter((e) => e.startsWith("tx "));
          const readRegionWrites = events.filter((e) =>
            /^r[012] (prepare2pc|finalize2pc|commit1pc|prepareSingleWriter|commitSingleWriter)$/.test(e),
          );
          expect(txCalls).toEqual([]);
          expect(readRegionWrites).toEqual([]);
          expect(events).toContain("r3 prepareSingleWriter");
          expect(events).toContain("r3 commitSingleWriter");
          expect(events.filter((e) => /^r[012] refresh$/.test(e)).length).toBe(3);

          const verified = await sql.run("SELECT v FROM kv WHERE id = ?", [sqlInt(BigInt(id3!))]);
          expect(verified.rows).toEqual([[sqlText(combined)]]);
        })(),
      );
    } finally {
      c.close();
    }
  });

  it("Multi-Writer 2PC (M >= 2 書込 Region) は register/decideCommit/driveFinalize/単独 forget を使わず commitAndFinalize 1 RPC + 次回ピギーバック forget で完結する", async () => {
    const c = new SimCluster({ regions: 2, txStripes: 1 });
    try {
      await c.run(
        (async () => {
          const k0 = keyOf(0x1000);
          const k1 = keyOf(0x9000);

          // 1 回目の 2-Region 書込
          c.trace.length = 0;
          const tx1 = await c.client.begin();
          await tx1.getPoint(k0);
          await tx1.getPoint(k1);
          tx1.stageWrites([put(k0, 1), put(k1, 1)]);
          await tx1.commit();

          const txCalls1 = c.trace
            .map((e) => e.split(" ").slice(1, 3).join(" "))
            .filter((e) => e.startsWith("tx "));
          expect(txCalls1).toEqual(["tx commitAndFinalize"]);
          expect(c.tx.hasAnyTxRecords()).toBe(true); // commitAndFinalize 内では消さない

          // 2 回目の同ストライプ 2-Region 書込で 1 回目の tx_records がピギーバック回収される (追加 RPC 0)
          c.trace.length = 0;
          const tx2 = await c.client.begin();
          await tx2.getPoint(k0);
          await tx2.getPoint(k1);
          tx2.stageWrites([put(k0, 2), put(k1, 2)]);
          await tx2.commit();

          const txCalls2 = c.trace
            .map((e) => e.split(" ").slice(1, 3).join(" "))
            .filter((e) => e.startsWith("tx "));
          expect(txCalls2).toEqual(["tx commitAndFinalize"]);
          // 1 件目だけ回収され、2 件目の記録 1 件だけが残る
          expect(c.tx.countTxRecords()).toBe(1);
        })(),
      );
    } finally {
      c.close();
    }
  });

  it("Single-Writer: resolveSingleWriter(abort) 後の遅着 commitSingleWriter は必ず拒否される (q2b_red_sw_commit_after_abort)", async () => {
    const c = new SimCluster({ regions: 2 });
    try {
      await c.run(
        (async () => {
          const k1 = keyOf(0x9000);
          const r1 = c.region("r1");
          const txId = `${SW_TX_PREFIX}drain-race-1`;
          const readTs = r1.issue();
          const prep = success(
            r1.prepareSingleWriter({
              routeEpoch: 1,
              schemaEpoch: r1.schemaEpoch,
              txId,
              readTs,
              readSpans: [],
              writeOps: [put(k1, 42)],
              expiresAtMs: c.rt.now() + 10_000,
            }),
          );
          expect(compareHlc(prep.commitTs, prep.prepTs)).toBeGreaterThan(0);

          // Split Drain が abort=true で即時中止する
          const resolved = r1.resolveSingleWriter({ txId, abort: true });
          expect(resolved).toEqual({ decision: "abort" });

          // 遅れて届いた commitSingleWriter は abort を返し、行も書かれない
          const committed = r1.commitSingleWriter({ txId, commitTs: prep.commitTs });
          expect(committed).toEqual({ decision: "abort" });
          expect(r1.store.get(k1, nextHlcAfter(prep.commitTs))).toBeNull();
        })(),
      );
    } finally {
      c.close();
    }
  });

  it("RegionMaintenance は期限切れの孤立 prepared (sw: と暗黙 2PC) を安全に回収する", async () => {
    const c = new SimCluster({ regions: 2, txStripes: 1 });
    try {
      await c.run(
        (async () => {
          const k0 = keyOf(0x1000);
          const r0 = c.region("r0");
          const expiresAtMs = c.rt.now() + 500;
          const swId = `${SW_TX_PREFIX}orphan-sw`;
          const twopcId = "orphan-2pc";
          success(
            r0.prepareSingleWriter({
              routeEpoch: 1,
              schemaEpoch: r0.schemaEpoch,
              txId: swId,
              readTs: r0.issue(),
              readSpans: [],
              writeOps: [put(k0, 1)],
              expiresAtMs,
            }),
          );
          success(
            r0.prepare2pc({
              routeEpoch: 1,
              schemaEpoch: r0.schemaEpoch,
              txId: twopcId,
              readTs: r0.issue(),
              readSpans: [],
              writeOps: [put(keyOf(0x1001), 2)],
              expiresAtMs,
            }),
          );
          expect(r0.hasIntents()).toBe(true);

          const maintDb = new SqliteBackend();
          try {
            const maint = new RegionMaintenance("r0", () => r0, c.r2, maintDb, c.rt, {
              meta: () => c.metaRpc,
              tx: () => c.txRpc,
            });
            // 期限前はまだ回収されない
            await maint.tick();
            expect(r0.hasIntents()).toBe(true);

            // 期限後に tick() すると両方とも安全に中止・解放され、2PC 側は TxDO に aborted 墓標が立つ
            await c.rt.advanceBy(1_000);
            await maint.tick();
            expect(r0.hasIntents()).toBe(false);
            expect(c.tx.inquireOrAbortExpired(twopcId, c.rt.now(), { expiresAtMs })).toEqual({
              state: "aborted",
              participants: [],
            });
          } finally {
            maintDb.close();
          }
        })(),
      );
    } finally {
      c.close();
    }
  });
});

describe("Q2b/Q2c の故障スイッチ", () => {
  function replay(
    fault: keyof Faults,
    opts: { skewMs?: readonly number[]; txStripes?: number } = {},
    check: (c: SimCluster) => Promise<Record<string, boolean>>,
  ) {
    for (const enabled of [false, true]) {
      it(`${fault}=${enabled}: ${enabled ? "違反を検出する" : "不変条件を守る"}`, async () => {
        const c = new SimCluster({
          regions: 2,
          txStripes: opts.txStripes ?? 1,
          ...(opts.skewMs ? { skewMs: opts.skewMs } : {}),
          faults: { [fault]: enabled },
        });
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

  // Q2b-1: swCommitAtPrepTs -> c == prepTs のとき 2 つの SW 取引が互いに prep < c を素通りし Write Skew
  replay("swCommitAtPrepTs", { skewMs: [0, 0] }, async (c) => {
    const x = keyOf(0x1000);
    const y = keyOf(0x9000);
    const r0 = c.region("r0");
    const r1 = c.region("r1");
    const readTs = r0.issue();
    expect(compareHlc(r1.issue(), readTs)).toBe(0);
    const ep0 = { routeEpoch: 1, schemaEpoch: r0.schemaEpoch };
    const ep1 = { routeEpoch: 1, schemaEpoch: r1.schemaEpoch };
    const exp = c.rt.now() + 10_000;

    // T1 は r0:x を読み r1:y に書く、T2 は r1:y を読み r0:x に書く。両方が同じ prepTs で prepareSingleWriter。
    expect(r0.get({ ...ep0, key: x, readTs })).toMatchObject({ status: "ok", value: null });
    expect(r1.get({ ...ep1, key: y, readTs })).toMatchObject({ status: "ok", value: null });

    const p1 = success(r1.prepareSingleWriter({ ...ep1, txId: `${SW_TX_PREFIX}t1`, readTs, readSpans: [], writeOps: [put(y, 1)], expiresAtMs: exp }));
    const p2 = success(r0.prepareSingleWriter({ ...ep0, txId: `${SW_TX_PREFIX}t2`, readTs, readSpans: [], writeOps: [put(x, 2)], expiresAtMs: exp }));

    // 読取先を refresh(readTs, commitTs) で検査: 正常系 (commitTs > prepTs) なら必ず blocked_by_intent になる。
    const v1 = r0.refresh({ ...ep0, readTs, bumpTs: p1.commitTs, spans: [point(x)] });
    const v2 = r1.refresh({ ...ep1, readTs, bumpTs: p2.commitTs, spans: [point(y)] });
    const bothPassed = v1.status === "ok" && v1.value && v2.status === "ok" && v2.value;
    if (bothPassed) {
      r1.commitSingleWriter({ txId: `${SW_TX_PREFIX}t1`, commitTs: p1.commitTs });
      r0.commitSingleWriter({ txId: `${SW_TX_PREFIX}t2`, commitTs: p2.commitTs });
    }
    return { serializable: !bothPassed };
  });

  // Q2b-2: refreshIgnoresIntent -> R_i.refresh が prep < c の SW write-intent を無視すると Write Skew
  replay("refreshIgnoresIntent", {}, async (c) => {
    const x = keyOf(0x1000);
    const y = keyOf(0x9000);
    const r0 = c.region("r0");
    const r1 = c.region("r1");
    const readTs = r0.issue();
    r1.issue(readTs);
    const ep0 = { routeEpoch: 1, schemaEpoch: r0.schemaEpoch };
    const ep1 = { routeEpoch: 1, schemaEpoch: r1.schemaEpoch };
    const exp = c.rt.now() + 10_000;

    const p1 = success(r1.prepareSingleWriter({ ...ep1, txId: `${SW_TX_PREFIX}t1`, readTs, readSpans: [], writeOps: [put(y, 1)], expiresAtMs: exp }));
    const p2 = success(r0.prepareSingleWriter({ ...ep0, txId: `${SW_TX_PREFIX}t2`, readTs, readSpans: [], writeOps: [put(x, 2)], expiresAtMs: exp }));

    const v1 = r0.refresh({ ...ep0, readTs, bumpTs: p1.commitTs, spans: [point(x)] });
    const v2 = r1.refresh({ ...ep1, readTs, bumpTs: p2.commitTs, spans: [point(y)] });
    const bothPassed = v1.status === "ok" && v1.value && v2.status === "ok" && v2.value;
    return { serializable: !bothPassed };
  });

  // Q2b-3: refreshNoClock -> R_i.refresh が時計を commitTs へ進めないと、後続 1PC 書込が c2 <= c1 で確定し SW 読取と矛盾
  replay("refreshNoClock", {}, async (c) => {
    const x = keyOf(0x1000);
    const y = keyOf(0x9000);
    const r0 = c.region("r0");
    const r1 = c.region("r1");
    const readTs = r0.issue();
    // r1 の時計だけ先に進めて p1.commitTs > r0 の現在時計 にする
    r1.issue();
    r1.issue();
    r1.issue();
    const ep0 = { routeEpoch: 1, schemaEpoch: r0.schemaEpoch };
    const ep1 = { routeEpoch: 1, schemaEpoch: r1.schemaEpoch };
    const exp = c.rt.now() + 10_000;

    const p1 = success(r1.prepareSingleWriter({ ...ep1, txId: `${SW_TX_PREFIX}t1`, readTs, readSpans: [], writeOps: [put(y, 1)], expiresAtMs: exp }));
    const v1 = r0.refresh({ ...ep0, readTs, bumpTs: p1.commitTs, spans: [point(x)] });
    expect(v1).toEqual({ status: "ok", value: true });
    r1.commitSingleWriter({ txId: `${SW_TX_PREFIX}t1`, commitTs: p1.commitTs });

    // 直後に r0 上で 1PC が x を書く。r0 の時計が p1.commitTs 以上へ進んでいれば c2 > p1.commitTs となる。
    const c2 = success(r0.commit1pc({ ...ep0, txId: "t2-1pc", readTs: r0.issue(), readSpans: [point(x)], writeOps: [put(x, 2)] })).commitTs;
    return { serializable: compareHlc(c2, p1.commitTs) > 0 };
  });

  // Q2b-4: swIgnoresObservedClock -> 先行 1PC (時計の進んだ r0) の別キー確定後に SW が r1 -> r0(未変更別キー) を読むと c2 < c1
  replay("swIgnoresObservedClock", { skewMs: [200, 0] }, async (c) => {
    const x = keyOf(0x1000, 1); // r0
    const z = keyOf(0x1000, 2); // r0 (別キー、未変更)
    const y = keyOf(0x9000, 1); // r1

    // T1: r0 上の 1PC が x を書いて OK を返す (c1 は r0 の進んだ時計)
    const w1 = c.newWorker();
    const tx1 = await w1.begin();
    tx1.stageWrites([put(x, 1)]);
    const { commitTs: c1 } = await tx1.commit();

    // T2: 別 Worker (observedTs を知らない) が遅れた r1 を先に読み、次に r0 の別キー z を読み、r1 の y を書く (SW)
    const w2 = c.newWorker();
    const tx2 = await w2.begin();
    await tx2.getPoint(y);
    await tx2.getPoint(z);
    tx2.stageWrites([put(y, 2)]);
    const { commitTs: c2 } = await tx2.commit();

    return { strictExternalOrder: compareHlc(c2, c1) > 0 };
  });

  // Q2b-5: refreshIgnoresDdlFence -> R_i 上の非オンライン DDL 予約 (next_epoch IS NOT NULL, prep_ts < bumpTs) を refresh が通さない
  replay("refreshIgnoresDdlFence", {}, async (c) => {
    const x = keyOf(0x1000);
    const r0 = c.region("r0");
    const ep0 = { routeEpoch: 1, schemaEpoch: r0.schemaEpoch };
    const readTs = r0.issue();
    const ddlPrep = success(
      r0.prepare2pc({
        ...ep0,
        txId: "offline-ddl",
        readTs,
        readSpans: [],
        writeOps: [],
        expiresAtMs: c.rt.now() + 10_000,
        newSchemaEpoch: r0.schemaEpoch + 1,
      }),
    );
    const bumpTs = nextHlcAfter(ddlPrep.prepTs);
    const res = r0.refresh({ ...ep0, readTs, bumpTs, spans: [point(x)] });
    return { ddlFenceSafe: res.status === "blocked_by_intent" && res.blockingTxIds.includes("offline-ddl") };
  });

  // Q2c-1: forgetInsideCommitAndFinalize -> commitAndFinalize 内で即時 erase すると、応答喪失後の期限超過再送で偽の中止になる
  replay("forgetInsideCommitAndFinalize", {}, async (c) => {
    const x = keyOf(0x1000);
    const y = keyOf(0x9000);
    const r0 = c.region("r0");
    const r1 = c.region("r1");
    const readTs = r0.issue();
    const txId = "q2c-lost-reply";
    const expiresAtMs = c.rt.now() + 1_000;
    const p0 = success(r0.prepare2pc({ routeEpoch: 1, schemaEpoch: r0.schemaEpoch, txId, readTs, readSpans: [], writeOps: [put(x, 1)], expiresAtMs }));
    const p1 = success(r1.prepare2pc({ routeEpoch: 1, schemaEpoch: r1.schemaEpoch, txId, readTs, readSpans: [], writeOps: [put(y, 1)], expiresAtMs }));
    const commitTs = nextHlcAfter(compareHlc(p0.prepTs, p1.prepTs) > 0 ? p0.prepTs : p1.prepTs);
    const req = { txId, readTs, commitTs, participants: ["r0", "r1"], expiresAtMs };

    // 初回 commitAndFinalize は成功して全参加者に適用されるが、応答が落ちた想定で再送する (期限到達後・再送予算内)
    const firstTs = await c.tx.commitAndFinalize(req, c.rpc, c.metaRpc);
    await c.rt.advanceBy(2_000);
    let retryOk = false;
    try {
      const retryTs = await c.tx.commitAndFinalize(req, c.rpc, c.metaRpc);
      retryOk = compareHlc(retryTs, firstTs) === 0;
    } catch (e) {
      if (!(e instanceof ConflictError)) throw e;
      retryOk = false;
    }
    return { idempotentCommitReply: retryOk };
  });

  // Q2c-2: commitIgnoresExpiry -> 期限切れ中止 + GC 後に遅着 commitAndFinalize が来ても r1 を確定させない
  replay("commitIgnoresExpiry", {}, async (c) => {
    const x = keyOf(0x1000);
    const y = keyOf(0x9000);
    const r0 = c.region("r0");
    const r1 = c.region("r1");
    const readTs = r0.issue();
    const txId = "q2c-expired-late-commit";
    const expiresAtMs = c.rt.now() + 1_000;
    const p0 = success(r0.prepare2pc({ routeEpoch: 1, schemaEpoch: r0.schemaEpoch, txId, readTs, readSpans: [], writeOps: [put(x, 1)], expiresAtMs }));
    const p1 = success(r1.prepare2pc({ routeEpoch: 1, schemaEpoch: r1.schemaEpoch, txId, readTs, readSpans: [], writeOps: [put(y, 1)], expiresAtMs }));
    const commitTs = nextHlcAfter(compareHlc(p0.prepTs, p1.prepTs) > 0 ? p0.prepTs : p1.prepTs);

    // 期限切れ -> r0 が abort され、GC 猶予経過後に TxDO の aborted 墓標が消える
    await c.rt.advanceBy(1_500);
    expect(c.tx.inquireOrAbortExpired(txId, c.rt.now(), { expiresAtMs })).toEqual({ state: "aborted", participants: [] });
    r0.finalize2pc({ txId, decision: "abort" });
    await c.rt.advanceBy(COMMIT_RETRY_BUDGET_MS + DEFAULT_MAX_CLOCK_OFFSET_MS + 5_000);
    c.tx.gcDecidedTxns(c.rt.now());

    // 遅れて届いた commitAndFinalize は txNow >= expiresAtMs で拒否されなければならない
    try {
      await c.tx.commitAndFinalize({ txId, readTs, commitTs, participants: ["r0", "r1"], expiresAtMs }, c.rpc, c.metaRpc);
    } catch (e) {
      if (!(e instanceof ConflictError) && !(e instanceof Error && e.message === "inconsistent participant decision")) throw e;
    }
    const r0Val = r0.store.get(x, nextHlcAfter(commitTs));
    const r1Val = r1.store.get(y, nextHlcAfter(commitTs));
    return { atomicOutcome: (r0Val === null) === (r1Val === null) };
  });

  // Q2c-3: gcAbortTombstoneEarly -> Split Drain の早期中止墓標を期限前に GC すると、遅着 commitAndFinalize が r1 を確定させる
  replay("gcAbortTombstoneEarly", {}, async (c) => {
    const x = keyOf(0x1000);
    const y = keyOf(0x9000);
    const r0 = c.region("r0");
    const r1 = c.region("r1");
    const readTs = r0.issue();
    const txId = "q2c-early-drain-gc";
    const expiresAtMs = c.rt.now() + 10_000;
    const p0 = success(r0.prepare2pc({ routeEpoch: 1, schemaEpoch: r0.schemaEpoch, txId, readTs, readSpans: [], writeOps: [put(x, 1)], expiresAtMs }));
    const p1 = success(r1.prepare2pc({ routeEpoch: 1, schemaEpoch: r1.schemaEpoch, txId, readTs, readSpans: [], writeOps: [put(y, 1)], expiresAtMs }));
    const commitTs = nextHlcAfter(compareHlc(p0.prepTs, p1.prepTs) > 0 ? p0.prepTs : p1.prepTs);

    // Split Drain が期限前 (t < expiresAtMs) に強制中止 -> r0 に abort 適用 -> TxDO GC 実行
    expect(c.tx.decideAbort(txId, expiresAtMs)).toEqual({ state: "aborted", participants: [] });
    r0.finalize2pc({ txId, decision: "abort" });
    c.tx.gcDecidedTxns(c.rt.now());

    // まだ期限前なので、墓標が消えていたら遅着 commitAndFinalize が r1 を確定してしまう！
    try {
      await c.tx.commitAndFinalize({ txId, readTs, commitTs, participants: ["r0", "r1"], expiresAtMs }, c.rpc, c.metaRpc);
    } catch (e) {
      if (!(e instanceof ConflictError) && !(e instanceof Error && e.message === "inconsistent participant decision")) throw e;
    }
    const r0Val = r0.store.get(x, nextHlcAfter(commitTs));
    const r1Val = r1.store.get(y, nextHlcAfter(commitTs));
    return { atomicOutcome: (r0Val === null) === (r1Val === null) };
  });

  // Q2c-4: trustCallerClock -> 進んだ Region の時計だけを信用して墓標なしで abort 返却すると、遅れた TxDO へ commitAndFinalize が通る
  replay("trustCallerClock", {}, async (c) => {
    const x = keyOf(0x1000);
    const y = keyOf(0x9000);
    const r0 = c.region("r0");
    const r1 = c.region("r1");
    const readTs = r0.issue();
    const txId = "q2c-clock-skew-inquire";
    const expiresAtMs = c.rt.now() + 500;
    const p0 = success(r0.prepare2pc({ routeEpoch: 1, schemaEpoch: r0.schemaEpoch, txId, readTs, readSpans: [], writeOps: [put(x, 1)], expiresAtMs }));
    const p1 = success(r1.prepare2pc({ routeEpoch: 1, schemaEpoch: r1.schemaEpoch, txId, readTs, readSpans: [], writeOps: [put(y, 1)], expiresAtMs }));
    const commitTs = nextHlcAfter(compareHlc(p0.prepTs, p1.prepTs) > 0 ? p0.prepTs : p1.prepTs);

    // 呼び出し側 Region の時計だけ 1,000ms 進んでいるが、TxDO 自身の時計はまだ expiresAtMs 未満
    const callerNow = c.rt.now() + 1_000;
    const res = c.tx.inquireOrAbortExpired(txId, callerNow, { expiresAtMs });
    if (res.state === "aborted") r0.finalize2pc({ txId, decision: "abort" });

    try {
      await c.tx.commitAndFinalize({ txId, readTs, commitTs, participants: ["r0", "r1"], expiresAtMs }, c.rpc, c.metaRpc);
    } catch (e) {
      if (!(e instanceof ConflictError) && !(e instanceof Error && e.message === "inconsistent participant decision")) throw e;
    }
    const r0Val = r0.store.get(x, nextHlcAfter(commitTs));
    const r1Val = r1.store.get(y, nextHlcAfter(commitTs));
    return { atomicOutcome: (r0Val === null) === (r1Val === null) };
  });

  // Q2c-5: nonMonotonicTxClock -> GC 後に TxDO の物理時計が逆行しても、永続化した max_now_ms で遅着 commitAndFinalize を弾く
  replay("nonMonotonicTxClock", {}, async (c) => {
    const x = keyOf(0x1000);
    const y = keyOf(0x9000);
    const r0 = c.region("r0");
    const r1 = c.region("r1");
    const readTs = r0.issue();
    const txId = "q2c-clock-step-back";
    const startNow = c.rt.now();
    const expiresAtMs = startNow + 1_000;
    const p0 = success(r0.prepare2pc({ routeEpoch: 1, schemaEpoch: r0.schemaEpoch, txId, readTs, readSpans: [], writeOps: [put(x, 1)], expiresAtMs }));
    const p1 = success(r1.prepare2pc({ routeEpoch: 1, schemaEpoch: r1.schemaEpoch, txId, readTs, readSpans: [], writeOps: [put(y, 1)], expiresAtMs }));
    const commitTs = nextHlcAfter(compareHlc(p0.prepTs, p1.prepTs) > 0 ? p0.prepTs : p1.prepTs);

    // 期限切れ abort + GC 完了 (max_now_ms が進行)
    await c.rt.advanceBy(1_500);
    expect(c.tx.inquireOrAbortExpired(txId, c.rt.now(), { expiresAtMs })).toEqual({ state: "aborted", participants: [] });
    r0.finalize2pc({ txId, decision: "abort" });
    await c.rt.advanceBy(COMMIT_RETRY_BUDGET_MS + DEFAULT_MAX_CLOCK_OFFSET_MS + 5_000);
    c.tx.gcDecidedTxns(c.rt.now());

    // TxDO の物理時計が NTP ステップで startNow へ逆行した状態を模擬 (仮想時計の現在値を戻す)
    const savedNow = c.rt.now();
    const origNow = c.rt.now.bind(c.rt);
    (c.rt as unknown as { now: () => number }).now = () => startNow;
    try {
      await c.tx.commitAndFinalize({ txId, readTs, commitTs, participants: ["r0", "r1"], expiresAtMs }, c.rpc, c.metaRpc);
    } catch (e) {
      if (!(e instanceof ConflictError) && !(e instanceof Error && e.message === "inconsistent participant decision")) throw e;
    } finally {
      (c.rt as unknown as { now: () => number }).now = origNow;
      void savedNow;
    }
    const r0Val = r0.store.get(x, nextHlcAfter(commitTs));
    const r1Val = r1.store.get(y, nextHlcAfter(commitTs));
    return { atomicOutcome: (r0Val === null) === (r1Val === null) };
  });
});

describe("Bundle B オラクル (Q2b/Q2c 活性・単調時計・防御検証)", () => {
  const gate = () => {
    let open!: () => void;
    const wait = new Promise<void>((r) => (open = r));
    return { wait, open };
  };

  it("Bundle B P1-1: 確定→ピギーバック forget 済み 2PC 取引の古い intent に当たった読取が 5 秒停滞せず即座に読める", async () => {
    const c = new SimCluster({ regions: 2, txStripes: 1 });
    try {
      await c.run(
        (async () => {
          const k0 = keyOf(0x1000);
          const k1 = keyOf(0x9000);
          const init = await c.client.begin();
          init.stageWrites([put(k0, 0), put(k1, 0)]);
          await init.commit();

          const g1 = gate();
          const sent = gate();
          const txA: TxRpc = {
            ...c.txRpc,
            commitAndFinalize: async (req) => {
              sent.open();
              await g1.wait;
              return c.txRpc.commitAndFinalize(req);
            },
          };
          const writer = new DistributedTxnClient({ runtime: c.rt, rpc: c.rpc, meta: c.metaRpc, tx: txA, cache: c.workers[0]! });
          const a = await writer.begin();
          await a.getPoint(k0);
          await a.getPoint(k1);
          a.stageWrites([put(k0, 1), put(k1, 1)]);
          const aDone = a.commit();
          await sent.wait;

          const g2 = gate();
          const asked = gate();
          let inquiries = 0;
          const txR: TxRpc = {
            ...c.txRpc,
            inquireOrAbortExpired: async (...args) => {
              if (inquiries++ === 0) {
                asked.open();
                await g2.wait;
              }
              return c.txRpc.inquireOrAbortExpired(...args);
            },
          };
          const reader = new DistributedTxnClient({ runtime: c.rt, rpc: c.rpc, meta: c.metaRpc, tx: txR });
          const r = await reader.begin({ readOnly: true });
          const t0 = c.rt.now();
          const read = r.getPoint(k0);
          await asked.wait;

          // A を確定し、同じ Worker の次の 2PC (B) で A をピギーバック forget させる。
          g1.open();
          await aDone;
          const b = await c.client.begin();
          await b.getPoint(k0);
          await b.getPoint(k1);
          b.stageWrites([put(k0, 2), put(k1, 2)]);
          await b.commit();

          g2.open();
          const val = await read;
          const elapsed = c.rt.now() - t0;
          await r.rollback();
          // r は A 確定前に開始しているため、スナップショット値 0 を停滞ゼロ・TxDO 再照会なしで即座に返せること。
          expect(val?.[0]).toBe(0);
          expect(inquiries).toBe(1);
          expect(elapsed).toBeLessThan(100);
        })(),
      );
    } finally {
      c.close();
    }
  });

  it("Bundle B P1-2: 交差する Single-Writer 取引が互いの intent を 5 秒待ち合わず、片方が即時確定し書込スキューも起きない", async () => {
    for (const [seed, delay] of [[1, undefined], [2, 3], [7, 3], [19, 3]] as const) {
      const c = new SimCluster({ regions: 2, seed, skewMs: [0, 7], ...(delay ? { maxDelayMs: delay } : {}) });
      try {
        await c.run(
          (async () => {
            const k0 = keyOf(0x1000);
            const k1 = keyOf(0x9000);
            const init = await c.client.begin();
            init.stageWrites([put(k0, 0), put(k1, 0)]);
            await init.commit();

            const w1 = c.newWorker();
            const w2 = c.newWorker();
            const t0 = c.rt.now();
            const run = async (w: typeof w1, readKey: Uint8Array, writeKey: Uint8Array, tag: number) => {
              try {
                const tx = await w.begin();
                const seen = (await tx.getPoint(readKey))?.[0];
                tx.stageWrites([put(writeKey, tag)]);
                await tx.commit();
                return { ok: true as const, seen };
              } catch {
                return { ok: false as const, seen: undefined };
              }
            };
            const [a, b] = await Promise.all([run(w1, k1, k0, 1), run(w2, k0, k1, 2)]);
            const elapsed = c.rt.now() - t0;
            expect(elapsed, `seed=${seed} must not stall`).toBeLessThan(1_000);
            expect(a.ok || b.ok, `seed=${seed} at least one should commit`).toBe(true);
            // I2: 双方が初期値 0 を読んで両方確定 (書込スキュー) してはならない。
            expect(a.ok && b.ok && a.seen === 0 && b.seen === 0).toBe(false);
          })(),
        );
      } finally {
        c.close();
      }
    }
  });

  it("Bundle B P2-2: prepareSingleWriter の応答喪失時に resolveSingleWriter(abort) で孤立 intent を即時解放する", async () => {
    const c = new SimCluster({ regions: 2 });
    try {
      await c.run(
        (async () => {
          const k0 = keyOf(0x1000);
          const k1 = keyOf(0x9000);
          const init = await c.client.begin();
          init.stageWrites([put(k0, 0), put(k1, 0)]);
          await init.commit();

          let lost = 0;
          const rpc = (async (id: string, m: RegionMethod, ...a: unknown[]) => {
            const out = await (c.rpc as (id: string, m: RegionMethod, ...a: unknown[]) => Promise<unknown>)(id, m, ...a);
            if (m === "prepareSingleWriter" && id === "r1" && lost++ === 0) throw new Error("Network connection lost.");
            return out;
          }) as RegionRpc;
          const client = new DistributedTxnClient({ runtime: c.rt, rpc, meta: c.metaRpc, tx: c.txRpc });
          const tx = await client.begin();
          await tx.getPoint(k0);
          tx.stageWrites([put(k1, 1)]);
          await expect(tx.commit()).rejects.toThrow();

          expect(c.region("r1").hasIntents()).toBe(false);
          const next = await c.client.begin();
          next.stageWrites([put(k1, 9)]);
          await next.commit();
        })(),
      );
    } finally {
      c.close();
    }
  });

  it("Bundle B P3-1: TxDO が lease expired で拒否した後も max_now_ms を永続化し、再起動＋時計逆行後の再送を受理しない", async () => {
    const db = new SqliteBackend();
    try {
      const clock = { now: 1_000 };
      const fakeRuntime: Runtime = {
        now: () => clock.now,
        random: () => 0.5,
        randomBytes: (n) => new Uint8Array(n),
        uuid: () => "u",
        after: () => 0,
        cancel: () => {},
      };
      const mk = (d: SqliteBackend) => new TxDO(d, {}, { runtime: fakeRuntime, finalize: () => {} });
      const rpc = (async () => ({ decision: "commit", commitTs: encodeHlc(5, 0) })) as never;
      const meta = {} as never;
      const req = {
        txId: "t-exp",
        readTs: encodeHlc(1, 0),
        commitTs: encodeHlc(5, 0),
        participants: ["r0", "r1"],
        expiresAtMs: 500,
      };
      await expect(mk(db).commitAndFinalize(req, rpc, meta)).rejects.toThrow(/lease expired/);
      clock.now = 100;
      const restarted = mk(db.crashRestart());
      await expect(restarted.commitAndFinalize(req, rpc, meta)).rejects.toThrow(/lease expired/);
    } finally {
      db.close();
    }
  });

  it("Bundle B P3-4: RegionKernel の Single-Writer メソッドは sw: 接頭辞のない取引 ID を拒否する", async () => {
    const c = new SimCluster({ regions: 1 });
    try {
      const r0 = c.region("r0");
      const k0 = keyOf(0x1000);
      const readTs = r0.issue();
      expect(() =>
        r0.prepareSingleWriter({
          routeEpoch: 1,
          schemaEpoch: r0.schemaEpoch,
          txId: "not-sw-id",
          readTs,
          readSpans: [],
          writeOps: [put(k0, 1)],
          expiresAtMs: c.rt.now() + 30_000,
        }),
      ).toThrow(ConflictError);
      expect(() => r0.commitSingleWriter({ txId: "not-sw-id", commitTs: nextHlcAfter(readTs) })).toThrow(ConflictError);
      expect(() => r0.resolveSingleWriter({ txId: "not-sw-id", abort: true })).toThrow(ConflictError);
    } finally {
      c.close();
    }
  });

  it("Bundle B P1-1 負荷: 4 並列 2-Region 書込＋8 並列読取 (1/64 ストライプ) でピギーバック forget 由来の読取失敗・停滞が 0 件", async () => {
    for (const txStripes of [1, 64] as const) {
      for (let seed = 1; seed <= 5; seed++) {
        const c = new SimCluster({ regions: 2, txStripes, seed, maxDelayMs: 10 });
        try {
          await c.run(
            (async () => {
              const rows = Array.from({ length: 4 }, (_, i) => [keyOf(0x1000, i + 1), keyOf(0x9000, i + 1)] as const);
              const init = await c.client.begin();
              init.stageWrites(rows.flatMap(([a, b]) => [put(a, 0), put(b, 0)]));
              await init.commit();

              // 同一 WorkerCache から 4 並列で 2-Region 書込を流し、ピギーバック forget を高頻度で発火させる。
              const writerClient = c.newWorker();
              const readerClient = c.newWorker();
              const end = c.rt.now() + 1_500;
              let failedReads = 0;
              let slowReads = 0;
              const writerTasks = rows.map(async ([a, b]) => {
                for (let n = 1; c.rt.now() < end; n++) {
                  const tx = await writerClient.begin();
                  try {
                    tx.stageWrites([put(a, n & 0xff), put(b, n & 0xff)]);
                    await tx.commit();
                  } catch (e) {
                    await tx.rollback().catch(() => {});
                    if (!(e instanceof ConflictError)) throw e;
                  }
                }
              });
              const readerTasks = Array.from({ length: 8 }, async (_, idx) => {
                const [a] = rows[idx % rows.length]!;
                while (c.rt.now() < end) {
                  const t0 = c.rt.now();
                  const tx = await readerClient.begin({ readOnly: true });
                  try {
                    await tx.getPoint(a);
                    await tx.commit();
                    if (c.rt.now() - t0 >= 1_000) slowReads++;
                  } catch {
                    await tx.rollback().catch(() => {});
                    failedReads++;
                  }
                  await sleep(c.rt, 1);
                }
              });
              await Promise.all([...writerTasks, ...readerTasks]);
              expect({ failedReads, slowReads }, `stripes=${txStripes} seed=${seed}`).toEqual({
                failedReads: 0,
                slowReads: 0,
              });
            })(),
          );
        } finally {
          c.close();
        }
      }
    }
  });

  it("Bundle B P3-3: abandonFast は TxDO が committed を返した取引を abort せず commit 決定で全参加者を完了する", async () => {
    const c = new SimCluster({ regions: 2, txStripes: 1 });
    try {
      await c.run(
        (async () => {
          const k0 = keyOf(0x1000, 7);
          const k1 = keyOf(0x9000, 7);
          const finalized: { regionId: string; decision: string }[] = [];
          const rpc = (async (id: string, m: RegionMethod, ...a: unknown[]) => {
            if (m === "finalize2pc") {
              const req = a[0] as { decision: string };
              finalized.push({ regionId: id, decision: req.decision });
            }
            return (c.rpc as (id: string, m: RegionMethod, ...a: unknown[]) => Promise<unknown>)(id, m, ...a);
          }) as RegionRpc;
          // commitAndFinalize が TxDO 上で既に committed になった直後に ConflictError を模した例外が返った最悪ケースでも
          // abandonFast が decideAbort の committed 応答を尊重し、abort を送らないことを検証。
          const txRpc: TxRpc = {
            ...c.txRpc,
            commitAndFinalize: async (req) => {
              // TxDO に committed だけ刻んで (finalize せずに) 確定的エラーを投げ、abandonFast 経路を踏ませる。
              c.tx.register(req.txId, req.readTs, req.participants, req.expiresAtMs);
              c.tx.decideCommit(req.txId, req.commitTs);
              throw new ConflictError("simulated late rejection after commit");
            },
          };
          const client = new DistributedTxnClient({ runtime: c.rt, rpc, meta: c.metaRpc, tx: txRpc });
          const tx = await client.begin();
          tx.stageWrites([put(k0, 77), put(k1, 88)]);
          await expect(tx.commit()).rejects.toThrow(ConflictError);
          expect(finalized.length).toBeGreaterThanOrEqual(2);
          expect(finalized.every((f) => f.decision === "commit")).toBe(true);
        })(),
      );
    } finally {
      c.close();
    }
  });
});
