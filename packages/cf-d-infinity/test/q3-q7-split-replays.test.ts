// Q3 (Split の切替) と Q7 (2PC × Split × DDL) の再生。
// 故障スイッチごとに同じ手順を 2 回流し、切れば全不変条件が成り立ち、入れれば破れることを観測値で確かめる。
// 反例の成否は観測値だけで判定する。例外や再生自体の失敗で赤を通さない。
import { describe, expect, it } from "vitest";
import { fromRows, toRows } from "../src/batch";
import { compareBytes } from "../src/codec/key";
import { KEYSPACE_END, KEYSPACE_START, type CatalogDdlMutation, type CoprocessorRunner } from "../src/contracts/phase1";
import { ConflictError, NotOwnerError, RetryableSplitError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import { compareHlc, nextHlcAfter, type HlcBytes } from "../src/hlc";
import type { R2BucketBackend } from "../src/r2/r2-backend";
import { flushRegionWalToR2, readRegionWal, sstKey, walKey } from "../src/r2/wal-sst";
import type { MetaRpc } from "../src/meta/meta-kernel";
import { SELF_UNFENCE_MS, type RegionKernel, type RegionRpc } from "../src/region/region-kernel";
import { sleep } from "../src/runtime";
import type { SplitServices } from "../src/split/split-coordinator";
import { decodeBatch } from "../src/storage/mvcc-store";
import { DistributedTxnClient } from "../src/txn/txn-client";
import { sqlInt } from "../src/value";
import { simDataKey } from "./sim/region-cuts";
import { collect, SimCluster, success, type Faults } from "./sim/sim-cluster";

// r0 = P が x と z、r1 = Q が y を持つ。P は cut で L(x) と R(z) に分かれる。pin は x/z をキャッシュさせず readTs だけ固定する鍵。
const x = Uint8Array.of(1),
  pin = Uint8Array.of(2),
  z = Uint8Array.of(0x50),
  y = Uint8Array.of(200),
  cut = Uint8Array.of(0x40);
const all = { startKey: KEYSPACE_START, endKey: KEYSPACE_END };
const put = (key: Uint8Array, v = 1) => ({ kind: "put", key, value: Uint8Array.of(v) }) as const;
const epoch = { routeEpoch: 1, schemaEpoch: 1 };
const create: CatalogDdlMutation = {
  kind: "create_table", name: "t", rowidMode: "ipk", ifNotExists: false, uniqueIndexes: [],
  columns: [{ name: "id", declaredType: "INTEGER", affinity: "INTEGER", collation: "BINARY", notNull: false, defaultValue: null }],
  pkColumns: [{ columnName: "id", dir: "ASC", collation: "BINARY" }],
};

/** 協調側・クライアントが送る全ての要求の境目に around を挟む。 */
type Around = (method: string, args: unknown[], send: () => Promise<unknown>) => Promise<unknown>;
function wrapMeta(meta: MetaRpc, around: Around): MetaRpc {
  const entries = Object.entries(meta) as [string, (...args: unknown[]) => Promise<unknown>][];
  return Object.fromEntries(
    entries.map(([method, call]) => [method, (...args: unknown[]) => around(method, args, () => call(...args))]),
  ) as unknown as MetaRpc;
}
function wrapRpc(rpc: RegionRpc, around: Around): RegionRpc {
  const call = rpc as unknown as (...args: unknown[]) => Promise<unknown>;
  return ((id: string, method: string, ...args: unknown[]) =>
    around(method, [id, ...args], () => call(id, method, ...args))) as unknown as RegionRpc;
}
function wrapped(c: SimCluster, around: Around): SplitServices {
  const base = c.splitServices();
  return {
    ...base,
    rpc: wrapRpc(base.rpc, around),
    meta: wrapMeta(base.meta, around),
    provision: async (...args) => void (await around("provision", args, () => base.provision(...args))),
  };
}
type Hooks = Record<string, (...args: never[]) => unknown>;
/** 協調側が method を送る直前に割り込む。割込みが投げれば、その要求は届かず協調側だけが失敗を見る。 */
const hooked = (c: SimCluster, hooks: Hooks) =>
  wrapped(c, async (method, args, send) => {
    await hooks[method]?.(...(args as never[]));
    return send();
  });
const split = (c: SimCluster, hooks: Hooks = {}, splitId = "s", parent = "r0", at = cut) =>
  c.splitter(hooked(c, hooks)).splitRegion(parent, at, splitId);

// どちらも写しの空の Worker から送る。他の取引が見た経路にも時刻にも頼らない。
async function write(c: SimCluster, ...ops: Parameters<typeof put>[]) {
  const tx = await c.newWorker().begin();
  tx.stageWrites(ops.map((op) => put(...op)));
  return (await tx.commit()).commitTs;
}
async function read(c: SimCluster, key: Uint8Array) {
  return (await (await c.newWorker().begin({ readOnly: true })).getPoint(key))?.[0] ?? null;
}
/** 応答できる全ての Region の時計より後の時刻。経路もクライアントも介さずに Region を直接調べるときに使う。 */
function freshTs(c: SimCluster): HlcBytes {
  const clocks = c.regionIds().flatMap((id) => {
    const region = c.region(id);
    return region.lifecycle === "retired" || region.lifecycle === "hydrating" ? [] : [region.current()];
  });
  return nextHlcAfter(clocks.sort(compareHlc).at(-1)!);
}
/** 経路表を介さず、key の読取に実際に答える Region を数える。 */
function serving(c: SimCluster, key: Uint8Array): string[] {
  const readTs = freshTs(c);
  return c.regionIds().filter((id) => {
    const r = c.region(id);
    try {
      return r.get({ routeEpoch: id.startsWith("r") ? 1 : 2, schemaEpoch: r.schemaEpoch, readTs, key }).status === "ok";
    } catch (e) {
      if (e instanceof NotOwnerError || e instanceof RetryableSplitError) return false;
      throw e;
    }
  });
}

const ownerId = (c: SimCluster, key: Uint8Array) =>
  c.meta.routes().find((r) => compareBytes(r.span.startKey, key) <= 0 && compareBytes(key, r.span.endKey) < 0)!.regionId;

function replay(
  fault: keyof Faults,
  check: (c: SimCluster) => Promise<Record<string, boolean>>,
  opts: ConstructorParameters<typeof SimCluster>[0] = {},
) {
  for (const enabled of [false, true]) {
    it(`${fault}=${enabled}: ${enabled ? "違反を検出する" : "不変条件を守る"}`, async () => {
      const c = new SimCluster({ regions: 2, ...opts, faults: { [fault]: enabled } });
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

describe("Q3 の故障スイッチ", () => {
  replay("parentSelfUnfence", async (c) => {
    const stale = await c.client.begin();
    stale.stageWrites([put(x, 2)]);
    // 経路の公開後、親への退役通知だけが届かない。親の時計では待ち切った時刻まで進める。
    await split(c, { retireDeleteAll: () => { throw Error("lost"); } });
    expect(c.region("r0").lifecycle).toBe("frozen");
    await sleep(c.rt, SELF_UNFENCE_MS + 1);
    await stale.commit();
    const postCommitVisible = (await read(c, x)) === 2;
    return { singleOwner: serving(c, x).length === 1, postCommitVisible };
  });

  replay("drainSkipsReadIntent", async (c) => {
    // T1 は x の空区間を読んで y を書く。P に共有予約を置いたところで Split が始まる。T2 は逆に y を読んで x を書く。
    const span = { startKey: x, endKey: Uint8Array.of(2) };
    const { readTs } = await c.client.begin();
    const req = { ...epoch, readTs, txId: "t1", expiresAtMs: c.rt.now() + 60_000 };
    expect(c.region("r0").scan({ ...epoch, span, readTs })).toEqual({ status: "ok", value: [] });
    c.tx.register("t1", readTs, ["r0", "r1"], req.expiresAtMs);
    const p = success(c.region("r0").prepare2pc({ ...req, readSpans: [span], writeOps: [] }));
    const t2 = await c.client.begin();
    expect(await t2.getPoint(y)).toBeNull();
    let zeroLiveStateMoved = false;
    await split(c, { commitSplit: () => { zeroLiveStateMoved = !c.region("r0").hasIntents(); } });
    t2.stageWrites([put(x)]);
    await t2.commit();
    try {
      const q = success(c.region("r1").prepare2pc({ ...req, readSpans: [], writeOps: [put(y)] }));
      c.tx.decideCommit("t1", nextHlcAfter([p.prepTs, q.prepTs].sort(compareHlc)[1]!));
      await c.txRpc.driveFinalize("t1");
    } catch (e) {
      if (!(e instanceof ConflictError)) throw e;
    }
    return { zeroLiveStateMoved, serializable: (await read(c, x)) === null || (await read(c, y)) === null };
  });

  // 子の物理時計は親より 1 分遅れている。下限を継がなければ、親で読取済みの時刻以前に確定できてしまう。
  replay(
    "noClockInherit",
    async (c) => {
      const w = await c.client.begin();
      for (let i = 0; i < 3; i++) await c.client.begin();
      const r = await c.client.begin({ readOnly: true });
      // x 自身ではなく r0 の別キーで readTs を固定し、Split 後の r.getPoint(x) が子 Region を直接読むようにする。
      expect(await r.getPoint(pin)).toBeNull();
      let floor: HlcBytes | undefined;
      const { left, right } = await split(c, { inheritClockFloor: (_id: string, h: HlcBytes) => { floor = h; } });
      const clockPreserved = [left, right].every((d) => compareHlc(c.region(d.regionId).current(), floor!) >= 0);
      w.stageWrites([put(x)]);
      await w.commit();
      return { clockPreserved, snapshotExact: (await r.getPoint(x)) === null };
    },
    { childSkewMs: [-60_000] },
  );

  replay("noHistorySst", async (c) => {
    await write(c, [x, 1], [z, 1]);
    const r = await c.client.begin({ readOnly: true });
    expect(await r.getPoint(pin)).toBeNull(); // r0 が readTs を決める (x はキャッシュさせず Split 後に子から直接読む)
    await write(c, [x, 2]);
    const d = await c.client.begin();
    d.stageWrites([{ kind: "delete", key: z }]);
    await d.commit();
    await split(c);
    expect([await read(c, x), await read(c, z)]).toEqual([2, null]);
    return {
      overwrittenVersion: (await r.getPoint(x))?.[0] === 1,
      deletedVersion: (await r.getPoint(z))?.[0] === 1,
    };
  });

  replay("duplicateSplit", async (c) => {
    await write(c, [x, 1]);
    // 2 つの協調側を、どちらも両方の子を確認し終えて公開するだけの状態に揃える。
    let running = 2;
    const waiting: (() => void)[] = [];
    const release = () => { if (waiting.length >= running) for (const go of waiting.splice(0)) go(); };
    const meet = () => new Promise<void>((go) => { waiting.push(go); release(); });
    const results = await Promise.allSettled(
      ["a", "b"].map((id) => split(c, { commitSplit: meet }, id).finally(() => { running--; release(); })),
    );
    for (const r of results) if (r.status === "rejected") expect(r.reason).toBeInstanceOf(ConflictError);
    expect(results.some((r) => r.status === "fulfilled")).toBe(true);
    return { singleOwner: serving(c, x).length === 1 && serving(c, z).length === 1 };
  });
});

describe("Q7 の故障スイッチ", () => {
  replay("lost1pcOutcomeOnSplit", async (c) => {
    // 読まずに書くだけの 1PC。適用された後で応答を失い、再送が届く頃には親が結果ごと消えている。
    let applied: HlcBytes | undefined;
    const rpc = wrapRpc(c.rpc, async (method, _args, send) => {
      if (method === "commit1pc" && !applied) {
        applied = success((await send()) as ReturnType<RegionKernel["commit1pc"]>).commitTs;
        await split(c);
      }
      return send();
    });
    const tx = await new DistributedTxnClient({ runtime: c.rt, rpc, tx: c.txRpc, meta: c.metaRpc }).begin();
    tx.stageWrites([put(z, 5)]);
    const { commitTs } = await tx.commit();
    expect(c.region("r0").lifecycle).toBe("retired");
    const { latest, undo } = c.region(ownerId(c, z)).store.exportPage(null, Infinity);
    return {
      appliedOnce: [...latest, ...undo].filter((r) => compareBytes(r.key, z) === 0).length === 1,
      firstOutcome: compareHlc(commitTs, applied!) === 0,
    };
  });

  replay("cutoverWithIntent", async (c) => {
    // x,y への 2PC が確定し、Q にだけ適用された状態で P を切り替える。
    const { readTs } = await c.client.begin();
    const req = { ...epoch, readTs, txId: "t1", expiresAtMs: c.rt.now() + 60_000, readSpans: [] };
    c.tx.register("t1", readTs, ["r0", "r1"], req.expiresAtMs);
    const preps = [x, y].map((key, i) => success(c.region("r" + i).prepare2pc({ ...req, writeOps: [put(key)] })).prepTs);
    const commitTs = nextHlcAfter(preps.sort(compareHlc)[1]!);
    c.tx.decideCommit("t1", commitTs);
    c.region("r1").finalize2pc({ txId: "t1", decision: "commit", commitTs });
    let resolvedBeforeCutover = false;
    await split(c, { commitSplit: () => { resolvedBeforeCutover = !c.region("r0").hasIntents(); } });
    await c.txRpc.driveFinalize("t1");
    expect(await c.txRpc.forget("t1")).toBe(true);
    expect(await read(c, y)).toBe(1);
    return { resolvedBeforeCutover, atomicOutcome: (await read(c, x)) === 1 };
  });

  replay("ddlIgnoresSplit", async (c) => {
    let ddl: Promise<unknown> | undefined;
    // 水和が済み Drain に入る直前に DDL が始まる。排他されていれば、DDL は切替の後まで自分で待つ。
    await split(c, {
      beginDrain: async () => {
        ddl = c.newClient().executeDdl(create);
        await sleep(c.rt, 5);
      },
    });
    await ddl;
    const catalog = c.meta.getCatalog().schemaEpoch;
    expect(catalog).toBe(2);
    const owners = c.meta.routes().map((r) => c.region(r.regionId).schemaEpoch);
    expect(owners).toHaveLength(3);
    return { schemaMonotonic: owners.every((e) => e === catalog) };
  });

  replay("staleRouteDoubleRead", async (c) => {
    await write(c, [x, 1], [z, 1]);
    const old = c.meta.routes();
    await split(c);
    expect(c.region("r0").lifecycle).toBe("retired");
    // 古い経路表と新しい経路表が混ざった走査。同じ行を 2 つの Region が返してはならない。
    const readTs = freshTs(c);
    const seen: number[] = [];
    for (const r of [...old, ...c.meta.routes()]) {
      if (r.regionId === "r1") continue;
      try {
        const res = await c.rpc(r.regionId, "scan", { ...epoch, routeEpoch: r.routeEpoch, readTs, span: r.span });
        if (res.status === "ok") seen.push(...res.value.map((e) => e.key[0]!));
      } catch (e) {
        if (!(e instanceof NotOwnerError)) throw e;
      }
    }
    return {
      noDuplicateRowOwnership: serving(c, x).length === 1 && serving(c, z).length === 1,
      noDuplicateRows: new Set(seen).size === seen.length,
    };
  });
});

// ---------------------------------------------------------------------------
// 中止・協調側の消失・遅着
// ---------------------------------------------------------------------------

/** 切替の成否に依らず成り立つこと: 1 キー 1 所有者、確定済みの行の保存、全 Region での書込、後始末の完了。 */
async function assertHealthy(c: SimCluster, expected: [Uint8Array, number | null][]) {
  expect(c.meta.unfinishedSplits()).toEqual([]);
  for (const r of c.meta.routes()) expect(c.region(r.regionId).lifecycle, r.regionId).toBe("active");
  for (const id of c.regionIds())
    if (!c.meta.routes().some((r) => r.regionId === id)) expect(c.region(id).lifecycle, id).toBe("retired");
  for (const [key, value] of expected) {
    expect(serving(c, key)).toHaveLength(1);
    expect(await read(c, key)).toBe(value);
  }
  await write(c, [x, 91], [z, 92], [y, 93]);
  expect((await collect((await c.client.begin()).scanKv(all))).map((e) => e.value[0])).toEqual([91, 92, 93]);
}

describe("RegionDO の切替状態", () => {
  it("親は Drain で新しい予約だけを断り、intent が残る間は凍結せず、凍結後も適用済みの結果に答える", () => {
    const c = new SimCluster({ regions: 2 });
    try {
      let p = c.region("r0");
      const req = (txId: string, key = x) => ({
        ...epoch, txId, readTs: freshTs(c), readSpans: [], writeOps: [put(key)], expiresAtMs: c.rt.now() + 100,
      });
      const one = req("one");
      const first = p.commit1pc(one);
      const two = req("two", z);
      const prep = success(p.prepare2pc(two));
      expect(() => p.freeze("s")).toThrow(ConflictError);
      p.beginDrain("s");
      p.beginDrain("s");
      expect(() => p.beginDrain("other")).toThrow(ConflictError);
      c.restartRegion("r0");
      p = c.region("r0");
      expect(p.lifecycle).toBe("draining");
      expect(() => p.commit1pc(req("new"))).toThrow(RetryableSplitError);
      expect(() => p.prepare2pc(req("new"))).toThrow(RetryableSplitError);
      expect(() => p.bumpSchemaEpoch(2)).toThrow(RetryableSplitError);
      // 受理済みの要求の再送と読取には答え続ける。
      expect(p.commit1pc(one)).toEqual(first);
      expect(p.prepare2pc(two)).toEqual({ ok: true, prepTs: prep.prepTs });
      expect(p.get({ ...epoch, readTs: freshTs(c), key: x })).toMatchObject({ status: "ok" });
      expect(p.drainBlockers()).toEqual(["two"]);
      expect(() => p.freeze("s")).toThrow(ConflictError);
      const decision = { txId: "two", decision: "commit", commitTs: nextHlcAfter(prep.prepTs) } as const;
      p.finalize2pc(decision);
      const frozen = p.freeze("s");
      expect(frozen).toMatchObject({ frozenSeq: 2, schemaEpoch: 1 });
      expect(compareHlc(frozen.clockFloor, decision.commitTs)).toBeGreaterThanOrEqual(0);
      c.restartRegion("r0");
      p = c.region("r0");
      expect(p.freeze("s")).toEqual(frozen);
      expect(() => p.freeze("other")).toThrow(ConflictError);
      expect(p.finalize2pc(decision)).toEqual({ decision: "commit", commitTs: decision.commitTs });
      expect(p.commit1pc(one)).toEqual(first);
      // 準備が届く前に凍結した取引の中止は、退役を待たずに受け付ける。
      expect(p.finalize2pc({ txId: "never", decision: "abort" })).toEqual({ decision: "abort" });
      expect(p.store.seq).toBe(2);
      expect(() => p.scan({ ...epoch, readTs: freshTs(c), span: { startKey: x, endKey: cut } })).toThrow(RetryableSplitError);
      p.unfreeze("other");
      expect(p.lifecycle).toBe("frozen");
      p.retireDeleteAll();
      p.retireDeleteAll();
      p.unfreeze("s");
      c.restartRegion("r0");
      expect(c.storedTables("r0")).toEqual(["meta_state"]);
      expect(() => c.region("r0").commit1pc(one)).toThrow(expect.objectContaining({ retiredOrUninitialized: true }));
    } finally {
      c.close();
    }
  });

  it("子は F まで揃うまで要求を受けず、確認の前後で届く再送を無視し、公開後は破棄できない", () => {
    const c = new SimCluster({ regions: 2 });
    try {
      const p = c.region("r0");
      const commit = (txId: string, key: Uint8Array) =>
        p.commit1pc({ ...epoch, txId, readTs: freshTs(c), readSpans: [], writeOps: [put(key)] });
      commit("a", x);
      const { next, ...page } = p.exportSnapshotPage(null, Infinity);
      expect(next).toBeNull();
      const snapshot = { ...page, snapshotId: "x", index: 0, last: true, through: page.seq };
      commit("b", z);
      const [entry] = p.readUnflushedWal(1, 1);
      const span = { startKey: KEYSPACE_START, endKey: cut };
      c.provision({ regionId: "L", routeEpoch: 2, span }, { splitId: "s", parentRegionId: "r0", schemaEpoch: 1 });
      c.restartRegion("L");
      const child = c.region("L");
      const get = () => child.get({ ...epoch, routeEpoch: 2, readTs: freshTs(c), key: x });
      expect(get).toThrow(NotOwnerError);
      expect(child.installSnapshotPage(snapshot)).toBe(1);
      expect(child.installSnapshotPage(snapshot)).toBe(1);
      expect(get).toThrow(NotOwnerError);
      expect(() => child.inheritClockFloor(p.current(), 2)).toThrow(/parent froze at 2/);
      expect(() => child.applyReplay([{ ...entry!, seq: 3 }])).toThrow(/WAL gap/);
      // 担当外の z だけのバッチでも seq は進む。
      expect(child.applyReplay([entry!])).toBe(2);
      expect(child.applyReplay([entry!])).toBe(2);
      const clock = child.inheritClockFloor(p.current(), 2);
      expect(compareHlc(clock, p.current())).toBeGreaterThanOrEqual(0);
      child.inheritClockFloor(p.current(), 2);
      expect(get()).toEqual({ status: "ok", value: Uint8Array.of(1) });
      expect(child.outcome("b")).toMatchObject({ decision: "commit" });
      expect(() => child.discardChild("other")).toThrow(ConflictError);
      child.commit1pc({ ...epoch, routeEpoch: 2, txId: "c", readTs: freshTs(c), readSpans: [], writeOps: [put(x, 2)] });
      expect(() => child.discardChild("s")).toThrow(ConflictError);
      expect(() => child.retireDeleteAll()).toThrow(ConflictError);
    } finally {
      c.close();
    }
  });
});

describe("SPLIT_ABORT と復旧", () => {
  it("凍結後に失敗したら MetaDO が中止を決め、親が解除されて新しい書込を受ける", async () => {
    const c = new SimCluster({ regions: 2 });
    try {
      await c.run((async () => {
        await write(c, [x, 1], [z, 1]);
        const aborted = split(c, {
          commitSplit: () => {
            expect(c.region("r0").lifecycle).toBe("frozen");
            throw Error("meta unreachable");
          },
        });
        await expect(aborted).rejects.toThrow("meta unreachable");
        expect(c.region("r0").lifecycle).toBe("active");
        expect(c.meta.routes().map((r) => r.regionId)).toEqual(["r0", "r1"]);
        // 中止した splitId の遅着は、予約・Drain・確定のどれも受け付けない。
        expect(() => c.meta.reserveSplit("s", "r0", 1, cut, "s-L", "s-R")).toThrow(ConflictError);
        expect(() => c.region("r0").beginDrain("s")).toThrow(ConflictError);
        expect(() => c.region("r0").freeze("s")).toThrow(ConflictError);
        expect(() => c.meta.commitSplit("s", 1)).toThrow(ConflictError);
        await assertHealthy(c, [[x, 1], [z, 1]]);
        // 別の splitId ならやり直せる。確定後は中止できない。
        await split(c, {}, "again");
        expect(() => c.meta.abortSplit("again")).toThrow(ConflictError);
        c.meta.commitSplit("again", 2);
        await assertHealthy(c, [[x, 91], [z, 92]]);
      })());
    } finally {
      c.close();
    }
  });

  // 協調側の n 回目の要求で、crash: 届く前に消える / reply: 届いたが応答を見る前に消える /
  // zombie: 復旧が先に片付けた後で、何も知らずに続きを送る。
  it.each(["crash", "reply", "zombie"] as const)("協調側が全ての手順の境目で %s しても、復旧後は片方の世代だけが残る", async (mode) => {
    const outcomes = new Set<string>();
    let steps = 0;
    for (let n = 1; ; n++) {
      const c = new SimCluster({ regions: 2, split: { catchUpLag: 0, drainGraceMs: 10 } });
      let calls = 0;
      let reached = false;
      try {
        await c.run((async () => {
          await write(c, [x, 1], [z, 1]);
          await write(c, [x, 2]);
          // 書き手が消えた 2PC。Drain はこれを TxDO の中止で解いてから進む。
          const { readTs } = await c.client.begin();
          c.tx.register("orphan", readTs, ["r0", "r1"], c.rt.now() + 60_000);
          c.region("r0").prepare2pc({ ...epoch, readTs, txId: "orphan", expiresAtMs: c.rt.now() + 60_000, readSpans: [], writeOps: [put(z, 7)] });
          const services = wrapped(c, async (_method, _args, send) => {
            if (++calls !== n) return send();
            reached = true;
            if (mode === "zombie") await c.splitter().recover();
            if (mode === "reply") await send().catch(() => {});
            return mode === "zombie" ? send() : new Promise(() => {});
          });
          const running = c.splitter(services).splitRegion("r0", cut, "s").then(() => "done", (e: Error) => e.name);
          // どの Region からも消えた後も進む。待ちは Drain の猶予より長い。
          const result = await Promise.race([running, sleep(c.rt, 2_000).then(() => "gone")]);
          await c.splitter().recover();
          c.tx.decideAbort("orphan");
          await c.txRpc.driveFinalize("orphan");
          outcomes.add(c.meta.routes().length === 3 ? "committed" : "aborted");
          if (result === "done") expect(c.meta.routes()).toHaveLength(3);
          await assertHealthy(c, [[x, 2], [z, 1]]);
        })());
      } catch (e) {
        throw new Error(`${mode} at step ${n}: ${(e as Error).message}`, { cause: e });
      } finally {
        c.close();
      }
      if (!reached) break;
      steps = n;
    }
    expect(steps).toBeGreaterThan(20);
    expect(outcomes).toEqual(new Set(["aborted", "committed"]));
  });

  it("DDL は参加者を登録してから経路が替わったら、新しい経路の全 Region に配り直す", async () => {
    const c = new SimCluster({ regions: 2 });
    try {
      await c.run((async () => {
        let once = false;
        const meta = wrapMeta(c.metaRpc, async (method, _args, send) => {
          if (method === "reserveDdl" && !once) {
            once = true;
            await split(c);
          }
          return send();
        });
        const client = new DistributedTxnClient({ runtime: c.rt, rpc: c.rpc, tx: c.txRpc, meta });
        await client.executeDdl(create);
        expect((await client.getCatalog()).schemaEpoch).toBe(2);
        for (const r of c.meta.routes()) expect(c.region(r.regionId).schemaEpoch).toBe(2);
        expect(c.meta.pendingDdlTxId()).toBeNull();
        // 逆向き: DDL の予約中は Split を断る。
        c.meta.reserveDdl("ddl", 2, c.meta.planDdl({ ...create, name: "u" }, 2)!.candidate);
        expect(() => c.meta.reserveSplit("s2", "r1", 1, y, "s2-L", "s2-R")).toThrow(ConflictError);
      })());
    } finally {
      c.close();
    }
  });
});

// ---------------------------------------------------------------------------
// 開いた取引から見た切替
// ---------------------------------------------------------------------------

describe("切替を跨ぐ取引", () => {
  // README の Q7 が実装側の宿題とした条件。退役した親は適用結果も消すので、子が引き継いでいなければ、
  // 適用済みの確定を ConflictError と応答してしまう (利用者は再実行して二重に適用する)。
  for (const keys of [[x], [x, z]])
    it.each(["applied", "undelivered"])(`1PC が %s のまま親が退役しても、ちょうど 1 回だけ適用して成功を返す keys=${keys.length}`, async (first) => {
      const c = new SimCluster({ regions: 2 });
      try {
        await c.run((async () => {
          await write(c, [x, 1], [z, 1]);
          let applied: HlcBytes | undefined;
          let intercepted = false;
          const rpc = wrapRpc(c.rpc, async (method, _args, send) => {
            if (method === "commit1pc" && !intercepted) {
              intercepted = true;
              if (first === "applied")
                applied = success((await send()) as ReturnType<RegionKernel["commit1pc"]>).commitTs;
              // 応答を失い、再送が届く頃には切替も退役も済んでいる。さらに子ももう一度分かれている。
              await split(c);
              await split(c, {}, "s2", "s-L", Uint8Array.of(0x20));
            }
            return send();
          });
          const client = new DistributedTxnClient({ runtime: c.rt, rpc, tx: c.txRpc, meta: c.metaRpc });
          const tx = await client.begin();
          for (const key of keys) expect((await tx.getPoint(key))?.[0]).toBe(1);
          tx.stageWrites(keys.map((key) => put(key, 2)));
          const { commitTs } = await tx.commit();
          if (applied) expect(commitTs).toEqual(applied);
          for (const key of [x, z]) {
            expect(await read(c, key)).toBe(keys.includes(key) ? 2 : 1);
            const owner = c.region(ownerId(c, key));
            const versions = owner.store.exportPage(null, Infinity);
            expect([...versions.undo, ...versions.latest].filter((r) => compareBytes(r.key, key) === 0)).toHaveLength(
              keys.includes(key) ? 2 : 1,
            );
          }
        })());
      } finally {
        c.close();
      }
    });
  it("親で読んだ区間は子の墓標と追加に対しても検証され、競合がなければ 2PC で確定する", async () => {
    for (const change of ["none", "delete", "insert"]) {
      const c = new SimCluster({ regions: 2 });
      try {
        await c.run((async () => {
          await write(c, [x, 1]);
          const tx = await c.client.begin();
          expect(await tx.getPoint(x)).toEqual(Uint8Array.of(1));
          expect(await collect(tx.scanKv({ startKey: cut, endKey: z }))).toEqual([]);
          if (change !== "none") {
            const other = await c.newClient().begin();
            other.stageWrites([change === "delete" ? { kind: "delete", key: x } : put(Uint8Array.of(0x45))]);
            await other.commit();
          }
          await split(c);
          tx.stageWrites([put(z, 5), put(y, 5)]);
          if (change === "none") await tx.commit();
          else await expect(tx.commit()).rejects.toThrow(ConflictError);
          expect(await read(c, z)).toBe(change === "none" ? 5 : null);
          expect(await read(c, y)).toBe(change === "none" ? 5 : null);
        })());
      } finally {
        c.close();
      }
    }
  });

  // ページの間で P → L,R → LL,LR と分かれても、開始時の版と未確定の書込を過不足なく 1 回ずつ返す。
  it("走査と Coprocessor のページの間で分割されても、行を落とさず重複させない", async () => {
    const runner: CoprocessorRunner = (store, spans, ts, plan, resume, max) => {
      const rows = [];
      const ordered = plan.reverse ? [...spans].reverse() : spans;
      for (const s of ordered) {
        const startKey = resume && !plan.reverse && compareBytes(resume, s.startKey) > 0 ? resume : s.startKey;
        const endKey = resume && plan.reverse && compareBytes(resume, s.endKey) < 0 ? resume : s.endKey;
        if (compareBytes(startKey, endKey) >= 0) continue;
        const cur = store.openCursor({ startKey, endKey }, ts, plan.reverse);
        for (let row; (row = cur.next()); ) {
          rows.push(row.key[0]!);
          if (rows.length === max) {
            const next = plan.reverse ? row.key : Uint8Array.of(...row.key, 0);
            return { batch: fromRows(rows.map((n) => [sqlInt(BigInt(n))])), nextResumeKey: next };
          }
        }
      }
      return { batch: fromRows(rows.map((n) => [sqlInt(BigInt(n))])), nextResumeKey: null };
    };
    const keys = [1, 5, 9, 0x21, 0x25, 0x41, 0x45, 0x50, 0x60, 200, 210];
    for (const reverse of [false, true])
      for (const mode of ["kv", "copro"])
        for (let at = 0; at <= keys.length; at++) {
          const c = new SimCluster({ regions: 2, maxBatchRows: 2, coprocessorRunner: runner });
          try {
            await c.run((async () => {
              await write(c, ...keys.map((n): [Uint8Array, number] => [Uint8Array.of(n), n]));
              const tx = await c.client.begin();
              const expected = [...keys];
              if (mode === "kv") {
                tx.stageWrites([put(Uint8Array.of(0x22), 0x22), put(Uint8Array.of(0x42), 0x42), { kind: "delete", key: Uint8Array.of(0x45) }]);
                expected.push(0x22, 0x42);
                expected.splice(expected.indexOf(0x45), 1);
              }
              expected.sort((a, b) => (reverse ? b - a : a - b));
              // 両方の Region に触れて、取引の開始を先に固定する。
              await tx.batchGet([Uint8Array.of(0), Uint8Array.of(0xfe)]);
              const seen: number[] = [];
              const disturb = async () => {
                if (seen.length < at || c.meta.routes().length > 2) return;
                await split(c);
                await split(c, {}, "s2", "s-L", Uint8Array.of(0x20));
                // 開始後の更新は、どの世代の所有者から読んでも見えてはならない。
                await write(c, ...keys.map((n): [Uint8Array, number] => [Uint8Array.of(n), 0]));
              };
              await disturb();
              if (mode === "kv")
                for await (const e of tx.scanKv(all, { reverse })) {
                  seen.push(e.value[0]!);
                  await disturb();
                }
              else
                for await (const b of tx.execCoprocessor([all], () => ({ kind: "probe", outputTypes: ["int"], reverse }))) {
                  seen.push(...toRows(b).map((r) => Number((r[0] as { value: bigint }).value)));
                  await disturb();
                }
              expect(seen).toEqual(expected);
            })());
          } finally {
            c.close();
          }
        }
  });
});

// ---------------------------------------------------------------------------
// O(k) の開始と R2 の非同期性
// ---------------------------------------------------------------------------

/** 以降に送られた RPC を宛先ごとに数える。 */
function counter(c: SimCluster) {
  const from = c.trace.length;
  return () => {
    const counts: Record<string, number> = {};
    for (const line of c.trace.slice(from)) {
      const id = line.split(" ")[1]!;
      counts[id] = (counts[id] ?? 0) + 1;
    }
    return counts;
  };
}

describe("触れた Region の数だけに比例する取引", () => {
  it("8 Region のうち 1 つに閉じた点読取と 1PC は、その Region にだけ RPC を送り、MetaDO と TxDO には送らない", async () => {
    const c = new SimCluster({ regions: 8, skewMs: [160, -80, 40, -120, 95, -35, 15, -150] });
    try {
      const key = simDataKey(0x70); // r3
      let count = counter(c);
      const tx = await c.newClient().begin();
      // 写しが空の Worker だけが、カタログと経路を 1 度ずつ尋ねる。
      expect(count()).toEqual({ meta: 2 });
      count = counter(c);
      expect(await tx.getPoint(key)).toBeNull();
      tx.stageWrites([put(key, 7)]);
      await tx.commit();
      expect(count()).toEqual({ r3: 2 });
      count = counter(c);
      const ro = await c.newClient().begin({ readOnly: true });
      expect(await ro.getPoint(key)).toEqual(Uint8Array.of(7));
      await ro.commit();
      expect(count()).toEqual({ r3: 1 });
      count = counter(c);
      const two = await c.newClient().begin({ readOnly: true });
      await collect(two.scanKv({ startKey: simDataKey(0x70), endKey: simDataKey(0x90) }));
      expect(count()).toEqual({ r3: 1, r4: 1 });
      // 同時に読む 4 つを超える Region には、最初の行を渡す前に窓の検査だけを 1 度送る。
      count = counter(c);
      await collect((await c.newClient().begin({ readOnly: true })).scanKv(all));
      expect(count()).toEqual({ r0: 1, r1: 1, r2: 1, r3: 1, r4: 2, r5: 2, r6: 2, r7: 2 });
    } finally {
      c.close();
    }
  });

  it("SQL の主キー指定の読取と更新も 8 Region 中 1 つで済む", async () => {
    const c = new SimCluster({ regions: 8, coprocessorRunner: runV2Coprocessor as never });
    try {
      const engine = new SqlEngine(c.client);
      await engine.run("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)");
      await engine.run(`INSERT INTO t VALUES ${Array.from({ length: 120 }, (_, i) => `(${i + 1}, 0)`).join(", ")}`);
      const touched = new Set<string>();
      for (let id = 1; id <= 120; id++) {
        for (const sql of ["SELECT v FROM t WHERE id = ?", "UPDATE t SET v = v + 1 WHERE id = ?"]) {
          const count = counter(c);
          await engine.run(sql, [sqlInt(BigInt(id))]);
          const regions = Object.keys(count()).filter((r) => r.startsWith("r"));
          expect(regions, sql).toHaveLength(1);
          expect(count().tx).toBeUndefined();
          touched.add(regions[0]!);
        }
      }
      expect(touched.size).toBe(8);
      expect((await engine.run("SELECT sum(v), count(*) FROM t")).rows).toEqual([[sqlInt(120n), sqlInt(120n)]]);
    } finally {
      c.close();
    }
  });

  it.each([
    ["既定の窓の幅", 900, undefined],
    ["窓を広げた構成", 30_000, 31_000],
  ])("時計の進んだ Region で OK を返した確定は、どの Worker がどの Region から読み始めても見える (%s)", async (_, ahead, maxClockOffsetMs) => {
    const c = new SimCluster({ regions: 8, skewMs: [0, 0, 0, 0, 0, 0, 0, ahead], maxClockOffsetMs });
    try {
      const far = Uint8Array.of(250); // r7
      for (let i = 1; i <= 5; i++) {
        const w = await c.newWorker().begin();
        w.stageWrites([put(far, i)]);
        const { commitTs } = await w.commit();
        if (i % 2) c.restartMeta();
        const tx = await c.newWorker().begin({ readOnly: true });
        await tx.getPoint(x); // 遅れた r0 が readTs を決める
        expect(compareHlc(tx.readTs, commitTs)).toBe(-1);
        expect((await tx.getPoint(far))?.[0]).toBe(i);
        expect(compareHlc(tx.readTs, commitTs)).toBeGreaterThanOrEqual(0);
        expect(await read(c, far)).toBe(i);
      }
    } finally {
      c.close();
    }
  });
});

describe("R2 への WAL と .sst", () => {
  it("Cloudflare の R2Bucket はそのまま使える型になっている", () => {
    const accepts = (bucket: R2Bucket): R2BucketBackend => bucket;
    expect(accepts).toBeTypeOf("function");
  });

  it("PUT の応答喪失と記録前の再起動では同じ seq を再送し、記録済みの全 seq が R2 に揃う", async () => {
    const c = new SimCluster({ regions: 1, dropRate: 1, duplicateRate: 1, genMaxBatches: 3 });
    try {
      for (let i = 1; i <= 20; i++) await write(c, [x, i], [z, i]);
      const r = c.region("r0");
      // PUT は届いたが、位置を記録する前に Region が落ちる。
      const crash = hooked(c, { markWalFlushed: () => { throw Error("crash"); } }).rpc;
      await expect(flushRegionWalToR2(crash, c.r2, "r0")).rejects.toThrow("crash");
      expect(r.store.flushedSeq).toBe(0);
      expect(c.r2.objects.has(walKey("r0", 1, 20))).toBe(true);
      c.restartRegion("r0");
      expect(await flushRegionWalToR2(c.rpc, c.r2, "r0")).toBe(20);
      // 応答を失った PUT は同じキーへの 1 回の再送で済み、落ちた後の書き直しも同じ範囲なら同じキーになる。
      expect(c.r2.counts).toMatchObject({ lost: 1, put: 3 });
      expect(c.region("r0").store.flushedSeq).toBe(20);
      const wal = await readRegionWal(c.r2, "r0", 0, 20);
      expect(wal.map((e) => [e.seq, decodeBatch(e.batch).map((op) => op.kind === "put" && op.value[0])])).toEqual(
        Array.from({ length: 20 }, (_, i) => [i + 1, [i + 1, i + 1]]),
      );
      expect((await c.r2.list({ prefix: "wal/r0/" })).objects.map((o) => o.key)).toEqual([walKey("r0", 1, 20)]);
    } finally {
      c.close();
    }
  });

  it("OLTP の読取と確定は R2 に触れず、Split の大量コピーは親ではなく R2 から読む", async () => {
    const c = new SimCluster({ regions: 2, split: { catchUpLag: 0 } });
    try {
      await c.run((async () => {
        for (let i = 1; i <= 30; i++) await write(c, [x, i], [z, i]);
        expect(await read(c, x)).toBe(30);
        expect(Object.values(c.r2.counts).every((n) => n === 0)).toBe(true);
        const count = counter(c);
        const { left, right } = await split(c);
        expect(c.r2.objects.has(sstKey("r0", 30))).toBe(true);
        // 子ごとに、.sst の目録と、最新版・旧版・確定結果の 1 ページずつを読むだけ。凍結までに新しい確定がないので WAL は
        // 1 件も読まない。
        expect(c.r2.counts.get).toBe(8);
        const parentReads = c.trace.filter((t) => / r0 exportSnapshotPage /.test(t));
        expect(parentReads).toHaveLength(1);
        expect(count()[left.regionId]).toBe(count()[right.regionId]);
        const gets = c.r2.counts.get;
        expect(await read(c, x)).toBe(30);
        await write(c, [x, 31]);
        expect(c.r2.counts.get).toBe(gets);
        // 子の WAL は親の seq に続き、最初の確定から自分の R2 の列に流れる。
        expect(await flushRegionWalToR2(c.rpc, c.r2, left.regionId)).toBe(31);
        expect(c.r2.objects.has(walKey(left.regionId, 31, 31))).toBe(true);
      })());
    } finally {
      c.close();
    }
  });
});
