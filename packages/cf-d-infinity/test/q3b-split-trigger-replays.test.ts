// Q3b (specs/q3b_split_trigger.qnt): 自動 Split を「誰が、いつ、始めるか」の筋書きと、故障スイッチの再現。
//
// 足場は SimCluster の autoSplit。Region の保守 (本番と同じ wishSplitIfLarge) が分割を望み、MetaDO のアラーム (本番の
// MetaAlarmMultiplexer) が SplitCoordinator を動かす。アラームは試験が鳴らし、実行の中の好きな呼び出しで消せる。
//
// 故障スイッチの再現は、スイッチを切った実行で不変条件が保たれ、入れた実行で破れることを、観測した値だけで判定する
// (例外や再現の失敗は、欠陥を見つけたことにしない)。

import { describe, expect, it } from "vitest";
import { DATA_KEY_HEADER_LEN, decodeDataKeyHeader, hashSlotOf } from "../src/codec/key";
import { ConflictError } from "../src/errors";
import { runV2Coprocessor } from "../src/exec/coprocessor";
import { SqlEngine } from "../src/exec/engine";
import type { MetaAlarmReport } from "../src/meta/meta-alarm";
import { sleep } from "../src/runtime";
import { scanRegionStats } from "../src/split/region-probe";
import { SPLIT_COOLDOWN_MS, SPLIT_MAX_TRIES, splitLiveFloor } from "../src/split/split-policy";
import type { V2CoprocessorPlan } from "../src/sql/plan";
import { sqlBlob, sqlInt, type SqlValue } from "../src/value";
import { insideSlot } from "./sim/region-cuts";
import { SimCluster, type Faults } from "./sim/sim-cluster";

type Cluster = SimCluster<V2CoprocessorPlan>;
const KIB = 1024;
/** 試験の閾値。生きた行の下限は 160 KiB。物理の大きさは、積んだ直後で生きた行の 2.4 倍ほどになる。 */
const T = 256 * KIB;

function cluster(faults?: Faults, seed = 1): Cluster {
  return new SimCluster<V2CoprocessorPlan>({
    seed,
    regions: 1,
    coprocessorRunner: runV2Coprocessor,
    autoSplit: { thresholdBytes: T },
    // .sst を小さいページに分け、書き出しと水和の途中に境目を多く作る。
    split: { snapshotPageBytes: 32 * KIB },
    faults,
  });
}
const blob = (bytes: number, seed: number) => Uint8Array.from({ length: bytes }, (_, i) => (i * 31 + seed * 7) & 255);
/** 表 t に rows 行 (1 行およそ rowBytes) を積む。 */
async function load(engine: SqlEngine, rows: number, rowBytes = KIB, from = 1) {
  await engine.execute("CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, v BLOB)");
  for (let at = 0; at < rows; at += 20) {
    const n = Math.min(20, rows - at);
    const params: SqlValue[] = [];
    for (let i = 0; i < n; i++) params.push(sqlInt(from + at + i), sqlBlob(blob(rowBytes, from + at + i)));
    await engine.execute(`INSERT INTO t (id, v) VALUES ${Array.from({ length: n }, () => "(?, ?)").join(", ")}`, params);
  }
}
const count = async (engine: SqlEngine) => Number((await engine.execute("SELECT count(*), sum(length(v)) FROM t")).rows[0]!.map((v) => (v as { value: bigint }).value)[0]);
const routes = (c: Cluster) => c.meta.routes().map((r) => r.regionId);
/** 経路にある Region のうち、読み書きを断っているもの。 */
const refusing = (c: Cluster) => routes(c).filter((id) => c.region(id).lifecycle !== "active");
/** 全ての Region の保守 (WAL を R2 へ流し、大きくなっていれば分割を望む)。 */
async function maintainAll(c: Cluster) {
  for (const id of routes(c)) await c.maintain(id, { sst: false, retentionMs: 60_000, pins: [] });
}
type Fired = MetaAlarmReport | "lost";
/**
 * 仮想の時間を ms だけ進めながら、期限の来たアラームを鳴らす。lose は、アラームの実行が消える境目。maintain を真にすると、
 * 保守も回す (Region が希望を送る)。
 */
async function drive(c: Cluster, ms: number, opts: { lose?: (point: string, n: number, run: number) => boolean; maintain?: boolean; stepMs?: number } = {}) {
  const fired: Fired[] = [];
  const until = c.rt.now() + ms;
  for (;;) {
    if (opts.maintain) await maintainAll(c);
    const run = fired.length;
    const r = await c.fireMetaAlarm(opts.lose ? (point, n) => opts.lose!(point, n, run) : undefined);
    if (r) fired.push(r);
    if (c.rt.now() >= until) break;
    // 次の予約か、刻みの小さい方まで進める。
    const next = c.metaAlarmAt === null ? until : Math.max(c.rt.now() + 1, Math.min(until, c.metaAlarmAt));
    await sleep(c.rt, opts.maintain ? Math.min(next - c.rt.now(), opts.stepMs ?? 1_000) : next - c.rt.now());
  }
  return fired;
}
const jobs = (fired: Fired[]) => fired.flatMap((r) => (r !== "lost" && r.splits.job ? [r.splits.job] : []));
/** 書き出しを始めた試行の数 (R2 に .sst のページを置いた調整役の数)。 */
const exportsStarted = (c: Cluster) => new Set(c.trace.flatMap((l) => / r2 put sst-pages\/r0\/[^/]+\/([^/]+)\//.exec(l)?.[1] ?? [])).size;

/** 1 つの筋書きを仮想の時計の上で実行する。 */
async function scenario<R>(faults: Faults | undefined, body: (c: Cluster, engine: SqlEngine) => Promise<R>, seed = 1): Promise<R> {
  const c = cluster(faults, seed);
  try {
    return await c.run(body(c, new SqlEngine(c.client)));
  } finally {
    c.close();
  }
}

describe("Q3b: 自動 Split の筋書き", () => {
  it("大きくなった Region が望み、アラームが分割し、子は育つまで望まない。終われば予約は消える", async () => {
    await scenario(undefined, async (c, engine) => {
      await load(engine, 200);
      expect(c.metaAlarmAt).toBeNull();
      const fired = await drive(c, 5_000, { maintain: true });
      expect(jobs(fired).map((j) => j.outcome)).toEqual(["committed"]);
      expect(routes(c)).toHaveLength(2);
      expect(refusing(c)).toEqual([]);
      expect(await count(engine)).toBe(200);
      // 子は親の半分ずつ。生きた行は下限を下回り、希望も予約も残らない。
      for (const id of routes(c)) {
        const s = await scanRegionStats(c.rpc, id);
        expect(s.liveRows).toBeGreaterThan(80);
        expect(s.liveRows).toBeLessThan(120);
        expect(s.liveBytes).toBeLessThan(splitLiveFloor(T));
      }
      await drive(c, 60_000, { maintain: true, stepMs: 5_000 });
      expect(routes(c)).toHaveLength(2);
      expect(c.meta.splitWishes()).toEqual([]);
      expect(c.metaAlarmAt).toBeNull();
    });
  });

  it("閾値を大きく超えた Region は、子も下限を超えているので続けて割れ、どの Region も閾値を下回って止まる", async () => {
    await scenario(undefined, async (c, engine) => {
      await load(engine, 900);
      await drive(c, 120_000, { maintain: true, stepMs: 2_000 });
      expect(routes(c).length).toBeGreaterThanOrEqual(4);
      expect(refusing(c)).toEqual([]);
      expect(await count(engine)).toBe(900);
      for (const id of routes(c)) expect((await scanRegionStats(c.rpc, id)).liveBytes).toBeLessThan(splitLiveFloor(T));
      expect(c.meta.splitWishes().filter((w) => w.state !== "dropped")).toEqual([]);
      expect(c.metaAlarmAt).toBeNull();
    });
  });

  it("履歴だけで閾値を超える Region と、エントリが 1 つだけの Region は望まない", async () => {
    await scenario(undefined, async (c, engine) => {
      // 生きた行 120 KiB は下限 (160 KiB) に足りないが、未回収の WAL で物理の大きさは閾値を超える。
      await load(engine, 120);
      expect(c.region("r0").storageStats().databaseBytes!).toBeGreaterThanOrEqual(T);
      expect(await c.wishSplit("r0")).toMatchObject({ wished: false, refusal: expect.stringMatching(/history/) });
      await drive(c, 30_000, { maintain: true, stepMs: 5_000 });
      expect(routes(c)).toEqual(["r0"]);
      expect(c.metaAlarmAt).toBeNull();
    });
    await scenario(undefined, async (c, engine) => {
      // TOAST にならない大きさの 1 行。エントリが 1 つなので、内側のキーが無い。
      await load(engine, 1, 40 * KIB);
      const s = await scanRegionStats(c.rpc, "r0");
      expect([s.liveRows, s.overflowChunks, s.suggestedSplitKey]).toEqual([1, 0, null]);
      await drive(c, 30_000, { maintain: true, stepMs: 5_000 });
      expect(routes(c)).toEqual(["r0"]);
      expect(c.metaAlarmAt).toBeNull();
    });
  });

  it("望んだ後に縮んだ Region の希望は、始めずに理由を残して捨てる", async () => {
    await scenario(undefined, async (c, engine) => {
      await load(engine, 200);
      await maintainAll(c);
      expect(c.meta.splitWishes().map((w) => w.state)).toEqual(["open"]);
      await engine.execute("DELETE FROM t WHERE id > 60");
      const fired = await drive(c, 2_000);
      expect(jobs(fired)).toMatchObject([{ kind: "wish", outcome: "dropped", reason: expect.stringMatching(/history|threshold/) }]);
      expect(routes(c)).toEqual(["r0"]);
      expect(c.meta.splitWishes()).toMatchObject([{ state: "dropped", tries: 0 }]);
      expect(c.metaAlarmAt).toBeNull();
    });
  });

  it("取引の中の DDL が予約を持つ間は始めず (数えない)、終われば進む", async () => {
    await scenario(undefined, async (c, engine) => {
      await load(engine, 200);
      const ddl = new SqlEngine(c.newWorker());
      await ddl.execute("BEGIN");
      await ddl.execute("CREATE TABLE held (id INTEGER PRIMARY KEY)");
      const fired = await drive(c, 25_000, { maintain: true, stepMs: 5_000 });
      expect(jobs(fired).every((j) => j.outcome === "blocked")).toBe(true);
      expect(jobs(fired).length).toBeGreaterThan(0);
      expect(routes(c)).toEqual(["r0"]);
      expect(c.meta.splitWishes()).toMatchObject([{ state: "open", tries: 0 }]);
      await ddl.execute("COMMIT");
      await drive(c, 15_000);
      expect(routes(c)).toHaveLength(2);
      expect(await count(engine)).toBe(200);
    });
  });

  it("試行を使い切ると冷却に入り、冷却が明ければ Region の送り直しなしに MetaDO がやり直す", async () => {
    await scenario(undefined, async (c, engine) => {
      await load(engine, 200);
      await maintainAll(c);
      // 水和の途中でアラームの実行が消える。次のアラームが片付け、失敗として数える。
      const lose = (point: string) => point === "region:installSnapshotPage";
      const fired = await drive(c, 20 * 60_000, { lose });
      expect(fired.filter((r) => r === "lost")).toHaveLength(SPLIT_MAX_TRIES);
      expect(c.meta.splitWishes()).toMatchObject([{ state: "cool", tries: SPLIT_MAX_TRIES, reason: "the split coordinator was lost" }]);
      expect(refusing(c)).toEqual([]);
      // アラームは冷却が明ける時刻に置かれている。
      expect(c.metaAlarmAt! - c.rt.now()).toBeGreaterThan(SPLIT_COOLDOWN_MS - 21 * 60_000);
      // 保守を回さず (Region は何も送らない)、時間だけを進める。
      await drive(c, SPLIT_COOLDOWN_MS);
      expect(routes(c)).toHaveLength(2);
      expect(await count(engine)).toBe(200);
      expect(c.metaAlarmAt).toBeNull();
    });
  });

  it("運用者の splitRegion は希望になり、閾値に依らず 1 度だけ試される。同じ splitId は同じ結果を返す", async () => {
    await scenario(undefined, async (c, engine) => {
      await load(engine, 40);
      // 閾値に届かない Region でも、運用者の希望は進める。キーを省けば、生きた行の真ん中で分ける。
      expect(c.meta.requestSplit("op-1", "r0", null)).toMatchObject({ state: "open", tries: 0 });
      await c.metaRpc.requestSplit("op-1", "r0", null);
      expect(c.metaAlarmAt).not.toBeNull();
      await drive(c, 2_000);
      const done = c.meta.splitRequest("op-1")!;
      expect(done).toMatchObject({ state: "committed", tries: 1, left: { regionId: "op-1-L" }, right: { regionId: "op-1-R" } });
      expect(routes(c)).toEqual(["op-1-L", "op-1-R"]);
      expect(await count(engine)).toBe(40);
      // 同じ splitId の呼び直しは同じ結果。もう経路にない Region への新しい要求は、始めずに中止で決着する。
      expect(c.meta.requestSplit("op-1", "r0", null)).toEqual(done);
      await c.metaRpc.requestSplit("op-2", "r0", null);
      await drive(c, 2_000);
      expect(c.meta.splitRequest("op-2")).toMatchObject({ state: "aborted", tries: 0, error: { name: "NotOwnerError" } });
      expect(c.metaAlarmAt).toBeNull();
    });
    await scenario(undefined, async (c, engine) => {
      await load(engine, 1);
      await c.metaRpc.requestSplit("op-3", "r0", null);
      await drive(c, 2_000);
      expect(c.meta.splitRequest("op-3")).toMatchObject({
        state: "aborted",
        error: { name: "ConflictError", message: new ConflictError("region r0 has no interior split key").message },
      });
      expect(() => c.meta.requestSplit("bad id", "r0", null)).toThrow(RangeError);
    });
  });
});

describe("Q3b: 分割キーは slot の境に置く", () => {
  /** 経路の境目のうち、表 tableId の slot の途中にあるもの。 */
  const midSlot = (c: Cluster, tableId: number) =>
    c.meta.routes().slice(1).filter((r) => insideSlot(r.span.startKey, tableId)).map((r) => r.regionId);
  const tableId = async (c: Cluster, name: string) => (await c.client.getCatalog()).tablesByFoldedName.get(name)!.tableId;

  it("何度自動で割れても、2 つ以上の slot を持つ Region の境目は slot の途中にならず、表の走査は Coprocessor に渡る", async () => {
    await scenario(undefined, async (c, engine) => {
      await load(engine, 900);
      const t = await tableId(c, "t");
      // 勧める分割キーは slot の頭 (行のキーではない)。
      const suggested = (await scanRegionStats(c.rpc, "r0")).suggestedSplitKey!;
      expect(insideSlot(suggested, t)).toBe(false);
      expect(decodeDataKeyHeader(suggested)).toMatchObject({ tableId: t, kind: 0 });
      expect(suggested).toHaveLength(DATA_KEY_HEADER_LEN);
      await drive(c, 120_000, { maintain: true, stepMs: 2_000 });
      expect(routes(c).length).toBeGreaterThanOrEqual(4);
      expect(midSlot(c, t)).toEqual([]);
      // 押し下げが使われている: 条件つきの集約が Region の Coprocessor で実行される。
      c.resetRpcStats();
      const fresh = new SqlEngine(c.newWorker());
      expect((await fresh.execute("SELECT count(*) FROM t WHERE length(v) > 10")).rows[0]![0]).toMatchObject({ value: 900n });
      expect(c.regionRpcCounts.get("execCoprocessor") ?? 0).toBeGreaterThanOrEqual(routes(c).length);
      // 子の大きさは、半分から 1 slot 分 (ここでは 1 行) と目印の間隔までしかずれない。どの子も下限を下回っている。
      for (const id of routes(c)) expect((await scanRegionStats(c.rpc, id)).liveBytes).toBeLessThan(splitLiveFloor(T));
    });
  });

  it("大きさのほとんどが TOAST にある Region は、TOAST を合わせた大きさの真ん中で分かれる (小さい行の真ん中ではない)", async () => {
    await scenario(undefined, async (c, engine) => {
      // 小さい行 60 個 (合わせて 6 KiB ほど) と、TOAST に出る大きい行 6 個 (それぞれ 100 KiB)。
      await engine.execute("CREATE TABLE doc (id INTEGER PRIMARY KEY, body BLOB)");
      for (let i = 1; i <= 60; i++) await engine.execute("INSERT INTO doc (id, body) VALUES (?, ?)", [sqlInt(i), sqlBlob(blob(100, i))]);
      // 大きい行は、別々の slot に入る id を選ぶ (同じ slot に 2 つ入ると、その slot の途中でしか分けられない)。
      const used = new Set<number>();
      const bigIds: number[] = [];
      for (let id = 1_001; bigIds.length < 6; id++) {
        const slot = hashSlotOf(sqlInt(id));
        if (!used.has(slot)) bigIds.push(id);
        used.add(slot);
      }
      for (const [i, id] of bigIds.entries()) await engine.execute("INSERT INTO doc (id, body) VALUES (?, ?)", [sqlInt(id), sqlBlob(blob(100 * KIB, i + 1))]);
      const before = await scanRegionStats(c.rpc, "r0");
      expect(before.overflowBytes).toBeGreaterThan(20 * before.liveBytes);
      const t = await tableId(c, "doc");
      // 勧められたキーで 1 度分ける。どちらの子にも、行と TOAST を合わせた大きさの 10% 以上がある。境目は slot の頭。
      expect(insideSlot(before.suggestedSplitKey!, t)).toBe(false);
      const { left, right } = await c.splitter().splitRegion("r0", before.suggestedSplitKey!);
      const sizes = await Promise.all([left, right].map(async (r) => {
        const s = await scanRegionStats(c.rpc, r.regionId);
        return s.liveBytes + s.overflowBytes;
      }));
      expect(Math.min(...sizes) / (sizes[0]! + sizes[1]!)).toBeGreaterThanOrEqual(0.3);
      // その後は自動で割れ続ける。境目は slot の途中にならず、何も失わない。
      await drive(c, 30_000, { maintain: true });
      expect(routes(c).length).toBeGreaterThanOrEqual(3);
      expect(refusing(c)).toEqual([]);
      expect(midSlot(c, t)).toEqual([]);
      const rows = (await new SqlEngine(c.newWorker()).execute("SELECT count(*), sum(length(body)) FROM doc")).rows[0]!;
      expect(rows.map((v) => Number((v as { value: bigint }).value))).toEqual([66, 60 * 100 + 6 * 100 * KIB]);
    });
  });

  it("1 行とその TOAST だけの Region は分かれない。行が増えれば行の頭で分かれ、どの行もチャンクと同じ Region にある", async () => {
    await scenario(undefined, async (c, engine) => {
      // 3 MiB の 1 行。チャンクは 6 つで、行のキーの下にある。境目は、行とチャンクの間にも、チャンクの間にも置けない。
      await engine.execute("CREATE TABLE big (id INTEGER PRIMARY KEY, body BLOB)");
      const body = blob(3 * 1024 * KIB, 5);
      await engine.execute("INSERT INTO big (id, body) VALUES (1, ?)", [sqlBlob(body)]);
      const t = await tableId(c, "big");
      const s = await scanRegionStats(c.rpc, "r0");
      expect(s.liveRows).toBe(1);
      expect(s.overflowChunks).toBeGreaterThanOrEqual(2);
      expect(s.suggestedSplitKey).toBeNull();
      await drive(c, 20_000, { maintain: true });
      expect(routes(c)).toHaveLength(1);
      expect(refusing(c)).toEqual([]);
      // 同じ slot に、もう 1 行。境目は 2 行目の頭にしか置けない (slot の途中)。
      const next = blob(2 * 1024 * KIB + 17, 9);
      await engine.execute("INSERT INTO big (id, body) VALUES (1 + 256 * 65536, ?)", [sqlBlob(next)]);
      await drive(c, 40_000, { maintain: true });
      expect(refusing(c)).toEqual([]);
      const fresh = new SqlEngine(c.newWorker());
      const read = async (id: string) => ((await fresh.execute(`SELECT body FROM big WHERE id = ${id}`)).rows[0]![0] as { value: Uint8Array }).value;
      expect(Buffer.compare(await read("1"), body)).toBe(0);
      expect(Buffer.compare(await read("1 + 256 * 65536"), next)).toBe(0);
      // 条件つきの集約は、Region が自分のチャンクだけで答える。
      c.resetRpcStats();
      expect((await fresh.execute("SELECT count(*) FROM big WHERE length(body) > 1000")).rows[0]![0]).toMatchObject({ value: 2n });
      expect(c.regionRpcCounts.get("execCoprocessor") ?? 0).toBeGreaterThanOrEqual(1);
      expect(c.regionRpcCounts.get("scan") ?? 0).toBe(0);
      void t;
      await fresh.execute("UPDATE big SET body = ? WHERE id = 1", [sqlBlob(next)]);
      expect(Buffer.compare(await read("1"), next)).toBe(0);
      await fresh.execute("DELETE FROM big WHERE id = 1");
      expect((await fresh.execute("SELECT count(*) FROM big")).rows[0]![0]).toMatchObject({ value: 1n });
    });
  });

  it("生きた行が全て 1 つの slot にある Region は、slot の途中 (行の頭) で分かれ、その表の走査は押し下げたまま", async () => {
    await scenario(undefined, async (c, engine) => {
      // 主キーの先頭の列が同じ行は、同じ slot に入る。
      await engine.execute("CREATE TABLE s (g INTEGER, id INTEGER, v BLOB, PRIMARY KEY (g, id)) WITHOUT ROWID");
      for (let at = 0; at < 200; at += 20) {
        const params: SqlValue[] = [];
        for (let i = 0; i < 20; i++) params.push(sqlInt(at + i), sqlBlob(blob(KIB, at + i)));
        await engine.execute(`INSERT INTO s (g, id, v) VALUES ${Array.from({ length: 20 }, () => "(7, ?, ?)").join(", ")}`, params);
      }
      const s = await tableId(c, "s");
      await drive(c, 10_000, { maintain: true });
      expect(routes(c)).toHaveLength(2);
      expect(midSlot(c, s)).toHaveLength(1);
      expect(refusing(c)).toEqual([]);
      const fresh = new SqlEngine(c.newWorker());
      c.resetRpcStats();
      expect((await fresh.execute("SELECT count(*), min(id), max(id) FROM s WHERE length(v) > 10")).rows[0]!.map((v) => (v as { value: bigint }).value)).toEqual([200n, 0n, 199n]);
      expect(c.regionRpcCounts.get("execCoprocessor") ?? 0).toBeGreaterThanOrEqual(2);
      expect(c.regionRpcCounts.get("scan") ?? 0).toBe(0);
    });
  });
});

describe("Q3b: アラームの実行がどの境目で消えても、次のアラームが決着させる", () => {
  it("1 回の分割の全ての呼び出しの前で順に消し、Region が断ったまま残らず、行が失われず、やり直しで分割が終わる", async () => {
    // 消さない実行で、アラームの中の呼び出しの数を数える。
    const points = await scenario(undefined, async (c, engine) => {
      await load(engine, 200);
      await maintainAll(c);
      let n = 0;
      await drive(c, 2_000, { lose: (_point, i) => ((n = i + 1), false) });
      expect(routes(c)).toHaveLength(2);
      return n;
    });
    expect(points).toBeGreaterThan(40);
    const seen = new Set<string>();
    for (let k = 0; k < points; k++) {
      await scenario(undefined, async (c, engine) => {
        await load(engine, 200);
        await maintainAll(c);
        let lostAt = "";
        const fired = await drive(c, 3_000, { lose: (point, i, run) => run === 0 && i === k && ((lostAt = point), true) });
        seen.add(lostAt);
        expect(fired[0], `k=${k}`).toBe("lost");
        // 消えた直後は、親が断ったままのことがある。次のアラームの後は、どの Region も断っていない。
        await drive(c, 15_000);
        expect(refusing(c), `k=${k} ${lostAt}`).toEqual([]);
        expect(c.meta.unfinishedSplits(), `k=${k} ${lostAt}`).toEqual([]);
        expect(await count(engine), `k=${k} ${lostAt}`).toBe(200);
        // 待ちが明ければ、やり直して分割を終える (決定の後に消えた回は、通知を配り直すだけで終わっている)。
        await drive(c, 60_000);
        expect(routes(c), `k=${k} ${lostAt}`).toHaveLength(2);
        expect(refusing(c)).toEqual([]);
        expect(await count(engine)).toBe(200);
        expect(c.meta.splitWishes()).toEqual([]);
        expect(c.metaAlarmAt).toBeNull();
      });
    }
    // 予約・書き出し・水和・Drain・凍結・再生・経路の公開・通知の全てで消している。
    for (const p of ["meta:reserveSplit", "region:exportSnapshotPage", "r2:put", "region:installSnapshotPage", "region:beginDrain", "region:freeze", "region:inheritClockFloor", "meta:commitSplit", "region:retireDeleteAll", "meta:markSplitDelivered"])
      expect([...seen], p).toContain(p);
  }, 180_000);

  it("片付けの途中でもう一度消えても、捨てた書き出しは 1 つずつ数えられ、運用者の要求は 1 度で決着する", async () => {
    // 1 回目は書き出しか水和か Drain の途中で消し、2 回目 (片付け) は、その中の呼び出しの前で順に消す。
    const secondLost = new Set<string>();
    for (const operator of [false, true]) {
      for (const at of ["region:exportSnapshotPage", "region:installSnapshotPage", "region:freeze", "meta:commitSplit"]) {
        for (let k = 0; k < 14; k++) {
          await scenario(undefined, async (c, engine) => {
            const label = `${operator ? "operator" : "wish"} ${at} k=${k}`;
            await load(engine, 200);
            if (operator) await c.metaRpc.requestSplit("op", "r0", null);
            else await maintainAll(c);
            let point = "";
            const lose = (p: string, i: number, run: number) => (run === 0 ? p === at : run === 1 && i === k && ((point = p), true));
            // 最後まで走れた最初の実行まで。その実行は片付けだけをし、試行の待ちが明けるまで、次の書き出しを始めない。
            for (let run = 0; ; run++) {
              await sleep(c.rt, Math.max(0, c.metaAlarmAt! - c.rt.now()));
              if ((await c.fireMetaAlarm((p, i) => lose(p, i, run))) !== "lost") break;
            }
            if (point) secondLost.add(point);
            expect(refusing(c), label).toEqual([]);
            expect(exportsStarted(c), label).toBeLessThanOrEqual(1);
            if (operator) expect(c.meta.splitRequest("op"), label).toMatchObject({ state: "aborted", tries: 1 });
            else expect(c.meta.splitWishes(), label).toMatchObject([{ state: "open", tries: 1 }]);
            expect(await count(engine), label).toBe(200);
          });
        }
      }
    }
    for (const p of ["meta:abortSplit", "region:unfreeze", "meta:markSplitDelivered"]) expect([...secondLost], p).toContain(p);
  }, 180_000);
});

describe("Q3b: 利用者から見た自動 Split", () => {
  it("分割のどの時点で CREATE TABLE が届いても、15 秒の予算の中で終わる (Drain の前なら Split が譲り、後なら切替だけを待つ)", async () => {
    const points = await scenario(undefined, async (c, engine) => {
      await load(engine, 200);
      await maintainAll(c);
      let n = 0;
      await drive(c, 2_000, { lose: (_point, i) => ((n = i + 1), false) });
      return n;
    });
    const outcomes = { yielded: 0, committed: 0, blocked: 0 };
    let slowest = 0;
    for (let k = 0; k < points; k++) {
      await scenario(undefined, async (c, engine) => {
        await load(engine, 200);
        await maintainAll(c);
        const ddl = new SqlEngine(c.newWorker());
        let sent: { done: Promise<number>; point: string } | undefined;
        const fired = await c.fireMetaAlarm((point, i) => {
          if (i === k && !sent) {
            const at = c.rt.now();
            sent = { point, done: ddl.execute("CREATE TABLE during_split (id INTEGER PRIMARY KEY, v TEXT)").then(() => c.rt.now() - at) };
          }
          return false;
        });
        expect(sent, `k=${k}`).toBeDefined();
        const took = await sent!.done;
        slowest = Math.max(slowest, took);
        expect(took, `k=${k} ${sent!.point}`).toBeLessThan(15_000);
        const job = fired && fired !== "lost" ? fired.splits.job : undefined;
        if (job?.outcome === "committed") outcomes.committed++;
        else if (job?.yielded) outcomes.yielded++;
        else outcomes.blocked++;
        expect(refusing(c), `k=${k} ${sent!.point}`).toEqual([]);
        // 譲った Split は、待ちの後にやり直して終わる。
        await drive(c, 5 * 60_000);
        expect(routes(c), `k=${k} ${sent!.point}`).toHaveLength(2);
        expect(await count(engine)).toBe(200);
        expect((await engine.execute("SELECT count(*) FROM during_split")).rows).toHaveLength(1);
      });
    }
    // 空の検査でないこと: 譲った回も、切替を待った回もある。
    expect(outcomes.yielded).toBeGreaterThan(10);
    expect(outcomes.committed).toBeGreaterThan(5);
    if (process.env.STATS) console.log("create table during an automatic split", points, JSON.stringify(outcomes), "slowest ms", slowest);
  }, 180_000);

  it("自動 Split をまたいで開いたままの対話的な取引は、確定できる。読んだ行を他の取引が変えていれば、普通の競合になる", async () => {
    await scenario(undefined, async (c, engine) => {
      await load(engine, 200);
      await maintainAll(c);
      const int = (v: SqlValue | undefined) => Number((v as { value: bigint }).value);
      // 要求をまたぐ取引。分割の前に読み、書く。
      const tx = new SqlEngine(c.newWorker());
      await tx.execute("BEGIN");
      expect(int((await tx.execute("SELECT count(*) FROM t WHERE id <= 50")).rows[0]![0])).toBe(50);
      await tx.execute("UPDATE t SET v = x'aa' WHERE id = 7");
      await tx.execute("INSERT INTO t (id, v) VALUES (1001, x'bb')");
      const fired = await drive(c, 5_000);
      expect(jobs(fired).map((j) => j.outcome)).toEqual(["committed"]);
      expect(routes(c)).toHaveLength(2);
      // 分割の後に確定する。親はもう無く、書込は子へ届け直される。
      await tx.execute("COMMIT");
      expect(await count(engine)).toBe(201);
      expect(int((await engine.execute("SELECT length(v) FROM t WHERE id = 7")).rows[0]![0])).toBe(1);

      // 読んだ行を、分割の間に他の取引が変えた場合。
      const loser = new SqlEngine(c.newWorker());
      await loser.execute("BEGIN");
      await loser.execute("SELECT v FROM t WHERE id = 9");
      await engine.execute("UPDATE t SET v = x'cc' WHERE id = 9");
      await loser.execute("UPDATE t SET v = x'dd' WHERE id = 9");
      await expect(loser.execute("COMMIT")).rejects.toBeInstanceOf(ConflictError);
    });
  });
});

describe("Q3b の故障スイッチ", () => {
  /** 冷却が明けるまでに始めた書き出しの数。希望は数秒おきに届き続ける。 */
  async function exportsUnderLoss(faults: Faults, make: (c: Cluster) => { lose?: (point: string) => boolean; around?: () => void }) {
    return scenario(faults, async (c, engine) => {
      await load(engine, 200);
      const { lose } = make(c);
      const until = c.rt.now() + 30 * 60_000;
      while (c.rt.now() < until) {
        // 同じ Region の希望が届き続ける (保守の送り直し、遅れた希望)。
        await c.metaRpc.recordSplitWish("r0", 1);
        await c.fireMetaAlarm(lose ? (p) => lose(p) : undefined);
        await sleep(c.rt, 5_000);
      }
      expect(refusing(c)).toEqual([]);
      return exportsStarted(c);
    });
  }

  it.each([false, true])("rewishResetsBackoff=%s → noSpin: 同じ希望が届き続けても、冷却が明けるまでの書き出しは 3 回まで", async (on) => {
    const lose = () => ({ lose: (p: string) => p === "region:installSnapshotPage" });
    const n = await exportsUnderLoss({ rewishResetsBackoff: on }, lose);
    if (on) expect(n).toBeGreaterThan(SPLIT_MAX_TRIES);
    else expect(n).toBe(SPLIT_MAX_TRIES);
  });

  it.each([false, true])("abortNotCounted=%s → noSpin: 中止の決定が、捨てた試行を数える", async (on) => {
    const n = await exportsUnderLoss({ abortNotCounted: on }, () => ({ lose: (p) => p === "region:installSnapshotPage" }));
    if (on) expect(n).toBeGreaterThan(SPLIT_MAX_TRIES);
    else expect(n).toBe(SPLIT_MAX_TRIES);
  });

  it.each([false, true])("yieldNotCounted=%s → noSpin: DDL に譲って捨てた書き出しも数える", async (on) => {
    // 書き出しの最初のページの後で、いつも DDL が来る (予約中の Split に断られて待つ)。
    const c = cluster({ yieldNotCounted: on });
    try {
      const n = await c.run((async () => {
        await load(new SqlEngine(c.client), 200);
        const until = c.rt.now() + 30 * 60_000;
        let waited = 0;
        while (c.rt.now() < until) {
          await c.metaRpc.recordSplitWish("r0", 1);
          const before = exportsStarted(c);
          const fired = await c.fireMetaAlarm((point) => {
            // アラームは消さない。書き出しが始まっていれば、DDL の予約を試みて断られる (印が付く)。
            if (point === "region:exportSnapshotPage" && exportsStarted(c) > before) {
              expect(() => c.meta.holdDdl("waiting-ddl", c.meta.epochWindow().schemaEpoch, routes(c))).toThrow(/draining for split/);
              waited++;
            }
            return false;
          });
          if (fired && fired !== "lost" && fired.splits.job?.yielded) expect(fired.splits.job.outcome).toBe("aborted");
          await sleep(c.rt, 5_000);
        }
        expect(waited).toBeGreaterThan(0);
        expect(routes(c)).toEqual(["r0"]);
        expect(refusing(c)).toEqual([]);
        return exportsStarted(c);
      })());
      if (on) expect(n).toBeGreaterThan(SPLIT_MAX_TRIES);
      else expect(n).toBe(SPLIT_MAX_TRIES);
    } finally {
      c.close();
    }
  });

  it.each([false, true])("autoSplitIgnoresDdl=%s → ddlNotStarved: 待っている DDL を、Drain の前の Split は追い越さない", async (on) => {
    const passed = await scenario({ autoSplitIgnoresDdl: on }, async (c, engine) => {
      await load(engine, 200);
      await maintainAll(c);
      let marked = false;
      const fired = await c.fireMetaAlarm((point) => {
        if (point === "region:installSnapshotPage" && !marked) {
          marked = true;
          expect(() => c.meta.holdDdl("waiting-ddl", c.meta.epochWindow().schemaEpoch, routes(c))).toThrow(/draining for split/);
        }
        return false;
      });
      expect(marked).toBe(true);
      expect(refusing(c)).toEqual([]);
      const job = fired && fired !== "lost" ? fired.splits.job : undefined;
      // 譲った後は、DDL が待っている間、次の Split も始めない。
      if (job?.outcome !== "committed") {
        await sleep(c.rt, 1_000);
        expect(c.meta.ddlWaiting()).toBe(true);
      }
      return job?.outcome === "committed";
    });
    expect(passed).toBe(on);
  });

  it.each([false, true])("keepWishOfRetired=%s → noStaleWish: 分割が済んだ Region の希望は残らず、後から届いても受け取らない", async (on) => {
    const stale = await scenario({ keepWishOfRetired: on }, async (c, engine) => {
      await load(engine, 200);
      await maintainAll(c);
      expect(c.meta.splitWishes().map((w) => w.regionId)).toEqual(["r0"]);
      // 運用者の希望が先に進み、親を退役させる。
      await c.metaRpc.requestSplit("op", "r0", null);
      await drive(c, 2_000);
      expect(c.meta.splitRequest("op")!.state).toBe("committed");
      const kept = c.meta.splitWishes().some((w) => w.regionId === "r0");
      // 分割の後に届いた希望。
      const accepted = await c.metaRpc.recordSplitWish("r0", 1);
      return kept || accepted || c.meta.splitWishes().some((w) => w.regionId === "r0");
    });
    expect(stale).toBe(on);
  });

  it.each([false, true])("wishDoesNotArm=%s → alarmOnTime: 希望を記録したらアラームを予約する", async (on) => {
    const armed = await scenario({ wishDoesNotArm: on }, async (c, engine) => {
      await load(engine, 200);
      expect(c.metaAlarmAt).toBeNull();
      await maintainAll(c);
      expect(c.meta.splitWishes().map((w) => w.state)).toEqual(["open"]);
      return c.metaAlarmAt !== null && c.metaAlarmAt <= c.rt.now();
    });
    expect(armed).toBe(!on);
  });

  it.each([false, true])("alarmStaysLate=%s → alarmOnTime: 冷却の遠い予約があっても、新しい仕事の期限まで前へ動かす", async (on) => {
    const lateBy = await scenario({ alarmStaysLate: on }, async (c, engine) => {
      await load(engine, 200);
      await maintainAll(c);
      await drive(c, 20 * 60_000, { lose: (point) => point === "region:installSnapshotPage" });
      expect(c.meta.splitWishes()).toMatchObject([{ state: "cool" }]);
      expect(c.metaAlarmAt! - c.rt.now()).toBeGreaterThan(30 * 60_000);
      // 冷却の間に、運用者の希望と、協調側の消えたオンライン DDL が来る。どちらもすぐに見る仕事。
      await c.metaRpc.requestSplit("op", "r0", null);
      const afterRequest = c.metaAlarmAt! - c.rt.now();
      await c.metaRpc.startOnlineDdl("job", { kind: "create_index", table: "t", name: "tv", columns: [{ column: "v" }], unique: false, ifNotExists: false } as never).catch(() => {});
      return Math.max(afterRequest, c.metaAlarmAt! - c.rt.now());
    });
    if (on) expect(lateBy).toBeGreaterThan(30 * 60_000);
    else expect(lateBy).toBeLessThanOrEqual(0);
  });

  it.each([false, true])("autoSplitSkipsRecover=%s → deadSplitRecovered: 凍結の後に消えた調整役の Split を、次のアラームが片付ける", async (on) => {
    const frozen = await scenario({ autoSplitSkipsRecover: on }, async (c, engine) => {
      await load(engine, 200);
      await maintainAll(c);
      expect(await c.fireMetaAlarm((point) => point === "region:inheritClockFloor")).toBe("lost");
      expect(refusing(c)).toEqual(["r0"]);
      // 次のアラーム。
      await sleep(c.rt, 15_000);
      expect(await c.fireMetaAlarm()).not.toBeNull();
      return refusing(c);
    });
    expect(frozen).toEqual(on ? ["r0"] : []);
  });

  it.each([false, true])("operatorRetriesSameId=%s → operatorOnce: 中止で決着した運用者の希望を、同じ splitId でもう一度試さない", async (on) => {
    const tries = await scenario({ operatorRetriesSameId: on }, async (c, engine) => {
      await load(engine, 40);
      await c.metaRpc.requestSplit("op", "r0", null);
      const lose = (point: string, _n: number, run: number) => run === 0 && point === "region:installSnapshotPage";
      await drive(c, 30_000, { lose });
      expect(c.meta.splitRequest("op")).toMatchObject({ state: "aborted", tries: 1, error: { message: "the split coordinator was lost" } });
      expect(refusing(c)).toEqual([]);
      // 呼んだ側が、同じ splitId で呼び直す。
      await c.metaRpc.requestSplit("op", "r0", null);
      await drive(c, 30_000);
      return c.meta.splitRequest("op")!.tries;
    });
    expect(tries).toBe(on ? 2 : 1);
  });

  it.each([false, true])("splitAtFirstKey=%s → childrenSmaller: 分割で、どちらの子も親より小さくなる (空の子ができない)", async (on) => {
    const smallest = await scenario({ splitAtFirstKey: on }, async (c, engine) => {
      await load(engine, 200);
      await maintainAll(c);
      const fired = await c.fireMetaAlarm();
      expect(fired && fired !== "lost" ? fired.splits.job?.outcome : undefined).toBe("committed");
      expect(routes(c)).toHaveLength(2);
      expect(refusing(c)).toEqual([]);
      expect(await count(engine)).toBe(200);
      const rows = await Promise.all(routes(c).map(async (id) => (await scanRegionStats(c.rpc, id)).liveRows));
      return Math.min(...rows);
    });
    if (on) expect(smallest).toBe(0);
    else expect(smallest).toBeGreaterThanOrEqual(20);
  });

  it.each([false, true])("wishOnTotalOnly=%s → noSplitBelowFloor: 履歴だけで閾値を超える Region は分割しない", async (on) => {
    const split = await scenario({ wishOnTotalOnly: on }, async (c, engine) => {
      await load(engine, 120);
      const s = await scanRegionStats(c.rpc, "r0");
      expect(s.databaseBytes!).toBeGreaterThanOrEqual(T);
      expect(s.liveBytes).toBeLessThan(splitLiveFloor(T));
      await drive(c, 30_000, { maintain: true, stepMs: 5_000 });
      expect(refusing(c)).toEqual([]);
      expect(await count(engine)).toBe(120);
      return routes(c).length > 1;
    });
    expect(split).toBe(on);
  });
});
