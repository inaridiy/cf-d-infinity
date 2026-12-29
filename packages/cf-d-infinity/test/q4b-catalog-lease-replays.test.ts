// カタログの借用の、Worker の側 (specs/q4b_catalog_lease.qnt)。
//
// 1 つの isolate で並行する文が、期限の切れた借用をどう借り直すかだけを調べる。MetaDO は、名義ごとの行と、1 件ずつ
// 処理する時間を持つ小さな模型で、返事の遅れ・追い越し・失敗・依頼主の取消を起こす。
//
// 実機では、2 秒ごとに切れる借用を 16 以上の文が同時に借り直すと、先の返事を後の問い合わせが無効にし続け、全ての文が
// MetaDO へ尋ね続けて、文の数が 1/6 に落ちた。64 本の翻訳では MetaDO が要求を断るまで悪化した。
// 「負荷」の試験は、その形を再現する。

import { AsyncLocalStorage } from "node:async_hooks";
import { describe, expect, it } from "vitest";
import type { CatalogSnapshot } from "../src/contracts/phase1";
import type { MetaRpc } from "../src/meta/meta-kernel";
import { sleep } from "../src/runtime";
import { CATALOG_ASK_PATIENCE_MS, WorkerCache, type CatalogLeaseFaults } from "../src/txn/worker-cache";
import { VirtualRuntime } from "./sim/virtual-runtime";

const TTL = 2_000;
const catalog = (schemaEpoch: number): CatalogSnapshot => ({ schemaEpoch, tablesById: new Map(), tablesByFoldedName: new Map() });
const never = new Promise<never>(() => {});

/** 名義ごとの行と、公開中の版。DDL の 1 段は、1 つ前の版の行が全て切れてから進む。 */
class MetaModel {
  epoch = 1;
  asks = 0;
  readonly rows = new Map<string, { epoch: number; until: number }>();
  constructor(private readonly rt: VirtualRuntime) {}
  grant({ workerId, ttlMs }: { workerId: string; ttlMs: number }) {
    this.rows.set(workerId, { epoch: this.epoch, until: this.rt.now() + ttlMs });
    return catalog(this.epoch);
  }
  tryAdvance() {
    if ([...this.rows.values()].some((r) => r.until > this.rt.now() && r.epoch < this.epoch)) return false;
    this.epoch++;
    return true;
  }
}
const cacheOf = (rt: VirtualRuntime, getCatalog: (lease: { workerId: string; ttlMs: number }) => Promise<CatalogSnapshot>, faults: CatalogLeaseFaults = {}) =>
  new WorkerCache({ getCatalog } as unknown as MetaRpc, rt, { workerId: "w", catalogLeaseMs: TTL, faults });

/** 64 の文を隙間なく流す。MetaDO は 1 件に serviceMs かかり、1 件ずつ処理する。 */
async function load(seed: number, faults: CatalogLeaseFaults = {}, statements = 64, serviceMs = 5) {
  const rt = new VirtualRuntime(seed);
  const meta = new MetaModel(rt);
  let freeAt = rt.now();
  const cache = cacheOf(rt, async (lease) => {
    meta.asks++;
    await sleep(rt, rt.rng.int(2, 8));
    freeAt = Math.max(freeAt, rt.now()) + serviceMs;
    await sleep(rt, freeAt - rt.now());
    const out = meta.grant(lease);
    await sleep(rt, rt.rng.int(2, 8));
    return out;
  }, faults);
  const start = rt.now(), end = start + 20_000;
  let done = 0, slowest = 0;
  for (let i = 0; i < statements; i++)
    void (async () => {
      while (rt.now() < end) {
        const at = rt.now();
        await cache.catalog.get();
        slowest = Math.max(slowest, rt.now() - at);
        done++;
        await sleep(rt, rt.rng.int(5, 30));
      }
    })();
  await rt.advanceTo(end);
  return { asks: meta.asks, done, slowest };
}

/**
 * 返事の遅れ・追い越し・失敗・取消と、進み続ける DDL の中で、文を出し続ける。
 * 返り値は、破れた条件の一覧。版の正しさは、文が受け取った値だけから判定する。
 */
async function chaos(seed: number, faults: CatalogLeaseFaults = {}) {
  const rt = new VirtualRuntime(seed);
  const { rng } = rt;
  const meta = new MetaModel(rt);
  const broken = new Set<string>();
  const slow = rng.pick([20, 200, 900]);
  let cancelling = true;
  // 依頼主ごと取り消された問い合わせは、MetaDO では処理されるかもしれないが、返事は誰にも届かない。
  const request = new AsyncLocalStorage<{ cancelled: boolean }>();
  const cache = cacheOf(rt, async (lease) => {
    meta.asks++;
    await sleep(rt, rng.int(1, slow));
    if (cancelling && rng.bool(0.05)) throw new Error("meta unavailable");
    const out = meta.grant(lease);
    await sleep(rt, rng.int(1, slow));
    if (request.getStore()?.cancelled) await never;
    return out;
  }, faults);
  const pending = new Map<number, number>();
  const seen = { cancelled: 0, failed: 0, leased: 0, epochs: 0 };
  const statement = async (id: number, fresh: boolean) => {
    const me = { cancelled: cancelling && rng.bool(0.2) };
    const since = meta.epoch;
    const start = rt.now();
    if (!me.cancelled) pending.set(id, start);
    else seen.cancelled++;
    try {
      const held = cache.catalog.heldEpoch();
      const got = (await request.run(me, () => (fresh ? cache.catalog.reload() : cache.catalog.get()))).schemaEpoch;
      if (!fresh && held !== undefined) seen.leased++;
      if (fresh && got < since) broken.add("answersFresh");
    } catch {
      seen.failed++;
    }
    pending.delete(id);
  };
  // 手元の版は、いつ見ても公開中の版かその 1 つ前。
  const watch = async () => {
    for (;;) {
      const held = cache.catalog.heldEpoch();
      if (held !== undefined && held < meta.epoch - 1) broken.add("leaseCovered");
      if (rng.bool(0.1) && meta.tryAdvance()) seen.epochs++;
      await sleep(rt, 5);
    }
  };
  void watch();
  const statements = 400;
  for (let id = 0; id < statements; id++) {
    void statement(id, rng.bool(0.05));
    await rt.advanceBy(rng.int(0, 60));
  }
  cancelling = false;
  await rt.advanceBy(20_000);
  if (pending.size) broken.add("noStall");
  return { broken: [...broken].sort(), asks: meta.asks, seen };
}

describe("Q4b: カタログの借り直し", () => {
  for (let seed = 1; seed <= 8; seed++)
    it(`負荷 seed ${seed}: 尋ねる回数は、並行する文の数に比例しない`, async () => {
      const one = await load(seed, {}, 1), many = await load(seed);
      expect(one.asks).toBeLessThanOrEqual(12);
      expect(many.asks).toBeLessThanOrEqual(12);
      expect(many.slowest).toBeLessThanOrEqual(60);
      expect(many.done).toBeGreaterThan(one.done * 55);
    });

  it("負荷 everyStatementAsks=true: MetaDO が尋ねられ続け、文が進まなくなる (実機で見た形)", async () => {
    const ok = await load(1), bad = await load(1, { everyStatementAsks: true });
    expect(bad.asks).toBeGreaterThan(1_000);
    expect(bad.done).toBeLessThan(ok.done / 4);
  });

  for (let seed = 1; seed <= 40; seed++)
    it(`障害 seed ${seed}: 遅れ・追い越し・失敗・取消・DDL の中でも、版は覆われ、文は待ち続けない`, async () => {
      const { broken, asks } = await chaos(seed);
      expect(broken).toEqual([]);
      expect(asks).toBeLessThan(400);
    });

  it("障害の試験は、取消・失敗・借用・DDL の全てに実際に当たっている", async () => {
    const sum = { cancelled: 0, failed: 0, leased: 0, epochs: 0 };
    for (let seed = 1; seed <= 10; seed++) {
      const { seen } = await chaos(seed);
      for (const k of Object.keys(sum) as (keyof typeof sum)[]) sum[k] += seen[k];
    }
    for (const n of Object.values(sum)) expect(n).toBeGreaterThan(5);
  });

  it.each([
    ["everyStatementAsks", (r: Awaited<ReturnType<typeof chaos>>) => r.asks >= 400],
    ["takeoverKeepsName", (r: Awaited<ReturnType<typeof chaos>>) => r.broken.includes("leaseCovered")],
    ["joinEarlierAsk", (r: Awaited<ReturnType<typeof chaos>>) => r.broken.includes("answersFresh")],
    ["waitForever", (r: Awaited<ReturnType<typeof chaos>>) => r.broken.includes("noStall")],
  ] as const)("障害の試験は、%s=true を見つける", async (fault, found) => {
    let hits = 0;
    for (let seed = 1; seed <= 40; seed++) if (found(await chaos(seed, { [fault]: true }))) hits++;
    if (process.env.HITS) console.log(fault, hits);
    expect(hits).toBeGreaterThan(0);
  });

  // ---- モデルの反例の再生 ----

  /** 問い合わせを、試験が決めた順に処理し、決めた順に返す。 */
  function scripted(faults: CatalogLeaseFaults) {
    const rt = new VirtualRuntime(1);
    const meta = new MetaModel(rt);
    const asks: { process(): void; reply(): Promise<void> }[] = [];
    const cache = cacheOf(rt, (lease) => {
      let out: CatalogSnapshot | undefined, done!: (c: CatalogSnapshot) => void;
      const answered = new Promise<CatalogSnapshot>((r) => (done = r));
      asks.push({ process: () => void (out = meta.grant(lease)), reply: async () => (done(out!), void (await rt.advanceBy(20))) });
      return answered;
    }, faults);
    return { rt, meta, asks, lease: cache.catalog };
  }

  for (const on of [false, true]) {
    it(`everyStatementAsks=${on}: 返事を待つ間に来た文は、尋ねずに待つ (asksBounded)`, async () => {
      const { rt, asks, lease } = scripted({ everyStatementAsks: on });
      const got = [lease.get(), lease.get(), lease.get()];
      await rt.advanceBy(50);
      expect(asks.length).toBe(on ? 3 : 1);
      for (const a of asks) (a.process(), await a.reply());
      expect((await Promise.all(got)).map((c) => c.schemaEpoch)).toEqual([1, 1, 1]);
    });

    it(`takeoverKeepsName=${on}: 後から処理された先の問い合わせが、使っている版の行を書き換えない (leaseCovered)`, async () => {
      const { rt, meta, asks, lease } = scripted({ takeoverKeepsName: on });
      void lease.get(); // 取り消された要求。返事は誰も受け取らない
      await rt.advanceBy(CATALOG_ASK_PATIENCE_MS);
      void lease.get();
      await rt.advanceBy(20);
      expect(asks.length).toBe(2);
      asks[1]!.process();
      expect(meta.tryAdvance()).toBe(true); // 版 2 を公開。Worker は 1 つ前の版 1 を使ってよい
      asks[0]!.process();
      await asks[1]!.reply();
      expect(lease.heldEpoch()).toBe(1);
      // 版 1 の借用が切れるまで、次の版 3 を公開してはならない。
      expect(meta.tryAdvance()).toBe(on);
      expect(lease.heldEpoch()! >= meta.epoch - 1).toBe(!on);
    });

    it(`joinEarlierAsk=${on}: 自分より先に出ていた問い合わせの返事を、新しいものとして受け取らない (answersFresh)`, async () => {
      const { rt, meta, asks, lease } = scripted({ joinEarlierAsk: on });
      void lease.get();
      asks[0]!.process();
      expect(meta.tryAdvance()).toBe(true);
      const fresh = lease.reload();
      await asks[0]!.reply();
      if (!on) (asks[1]!.process(), await asks[1]!.reply());
      expect((await fresh).schemaEpoch).toBe(on ? 1 : 2);
      void rt;
    });

    it(`waitForever=${on}: 尋ねた要求が取り消されても、待っていた文が代わりに尋ねる (noStall)`, async () => {
      const { rt, asks, lease } = scripted({ waitForever: on });
      void lease.get();
      let got: number | undefined;
      void lease.get().then((c) => (got = c.schemaEpoch));
      await rt.advanceBy(CATALOG_ASK_PATIENCE_MS + 20);
      if (asks[1]) (asks[1].process(), await asks[1].reply());
      await rt.advanceBy(10_000);
      expect(got).toBe(on ? undefined : 1);
    });
  }

  it("期限より遅い返事は借用にならないが、待っていた文はその返事で進む", async () => {
    const { rt, asks, lease } = scripted({});
    const got = lease.get();
    asks[0]!.process();
    await rt.advanceBy(TTL + 1);
    await asks[0]!.reply();
    expect((await got).schemaEpoch).toBe(1);
    expect(lease.heldEpoch()).toBeUndefined();
  });

  it("失敗は分け合わない: 尋ねた要求の失敗は、待っていた文の失敗にならない", async () => {
    const rt = new VirtualRuntime(1);
    const meta = new MetaModel(rt);
    const cache = cacheOf(rt, async (l) => {
      const n = ++meta.asks;
      await sleep(rt, 10);
      if (n === 1) throw new Error("Too many subrequests by single Worker invocation");
      return meta.grant(l);
    });
    const first = cache.catalog.get().catch((e: Error) => e.message);
    const second = cache.catalog.get();
    await rt.advanceBy(60);
    expect(await first).toMatch(/Too many subrequests/);
    expect((await second).schemaEpoch).toBe(1);
  });

  /** 64 の文が待つ間、MetaDO は failMs の間だけ失敗し続ける。1 回の失敗に slowMs かかる。 */
  async function failing(failMs: number, slowMs: number) {
    const rt = new VirtualRuntime(1);
    const meta = new MetaModel(rt);
    const start = rt.now();
    let flying = 0, most = 0, lastAt = 0;
    const cache = cacheOf(rt, async (l) => {
      most = Math.max(most, ++flying);
      await sleep(rt, slowMs);
      flying--;
      if (rt.now() - start < failMs) throw new Error("Durable Object is overloaded");
      return meta.grant(l);
    });
    const done = { ok: 0, failed: 0 };
    for (let i = 0; i < 64; i++)
      void cache.catalog.get().then(() => done.ok++, () => done.failed++).then(() => (lastAt = rt.now() - start));
    await rt.advanceBy(60_000);
    return { ...done, most, lastAt };
  }
  it("失敗の後も、尋ねるのは 1 度に 1 つ: 過負荷で断られた直後に、待っていた全員が押し寄せない", async () => {
    const r = await failing(300, 20);
    expect(r.ok + r.failed).toBe(64);
    expect(r.most).toBe(1);
    expect(r.failed).toBeLessThanOrEqual(15);
  });
  it("失敗が続いても、待つ文は順番を待ち続けず、借用の期間の後に自分で 1 度尋ねて終わる", async () => {
    const r = await failing(Infinity, 700);
    expect(r).toMatchObject({ ok: 0, failed: 64 });
    expect(r.lastAt).toBeLessThanOrEqual(TTL + 2 * 700 + 50);
  });
});
