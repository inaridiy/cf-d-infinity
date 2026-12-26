// 仕事の残っている DO には、いつもアラームの予約がある。
//
// DO は、要求が来なければアラームでしか動かない。仕事 (R2 へ流していない WAL、決着していない取引、消していない問い合わせの記録) が残った
// まま予約が消えると、次に DO が作り直されるまで、誰も片付けない。予約を置く者は 2 人いて (届いた要求と、アラームの実行の終わり)、
// アラームの実行は R2 や RPC を待つ間に要求を通すので、2 人は入れ違う。ここでは本番と同じ配線 (sim/mini-cloud.ts) の上で、書込・ロック・
// バックアップのピン・問い合わせを、アラームの実行の途中にも届け、保守が静まるまでの長い休みを挟む。
// seed は ALARM_SEEDS=1,2,... で差し替えられる。

import { expect, it, vi } from "vitest";

vi.mock("cloudflare:workers", () => ({ DurableObject: class {}, WorkerEntrypoint: class {}, RpcTarget: class {} }));

import type { RegionKernel } from "../src/region/region-kernel";
import { sleep } from "../src/runtime";
import { MiniCloud, type Obj } from "./sim/mini-cloud";
import { tableSlotSpans } from "./sim/region-cuts";
import { SeededRng } from "./sim/virtual-runtime";

const SEEDS = process.env.ALARM_SEEDS?.split(",").map(Number) ?? Array.from({ length: 12 }, (_, i) => i + 1);
const STEPS = 20;
const FLUSH_MS = 2_000;

/** この DO に残っている仕事。なければ null。 */
function workLeft(o: Obj): string | null {
  const count = (sql: string) => Number(o.db.exec(sql)[0]!.n);
  const has = (table: string) => count(`SELECT count(*) AS n FROM sqlite_master WHERE type='table' AND name='${table}'`) > 0;
  switch (o.kind) {
    case "region": {
      const kernel = (o.host as unknown as { kernel?: RegionKernel }).kernel;
      if (kernel?.lifecycle !== "active") return null;
      const { seq, flushedSeq } = kernel.status();
      return seq > flushedSeq ? `R2 へ流していない WAL ${flushedSeq + 1}..${seq}` : null;
    }
    case "tx":
      return has("tx_records") && count("SELECT count(*) AS n FROM tx_records") > 0 ? "取引の記録" : null;
    case "query":
      return has("queries") ? "問い合わせの記録の表" : null;
    default:
      return null;
  }
}

it.each(SEEDS)("seed %i", { timeout: 60_000 }, async (seed) => {
  const rng = new SeededRng(seed);
  const pending = new Set<Promise<unknown>>();
  let n = 0;
  let started = false;
  const c: MiniCloud = new MiniCloud({
    seed,
    spans: tableSlotSpans(2),
    maintenance: { sstRebuildWalEntries: rng.pick([1, 4, 64]) },
    queryMaintainIntervalMs: 10_000,
    queryRetentionMs: 60_000,
    delay: async () => {
      if (!started) return;
      // アラームの実行が R2 か RPC を待つ間に、別の要求が届く。
      if (rng.bool(0.15) && [...c.objects.values()].some((o) => o.running)) request(quiet);
      // 待たないときも、必ず別のイベントとして届ける。本物の DO は、続けて走る処理の途中や、自分の記憶の操作を待つ間に、要求を通さない。
      await sleep(c.rt, rng.bool(0.5) ? rng.int(1, 40) : 0);
    },
  });
  const db = c.d1();
  let schemaEpoch = 0;
  const writes: (() => Promise<unknown>)[] = [
    () => db.prepare("UPDATE t SET v = v + 1 WHERE id = ?").bind(rng.int(1, 9)).run(),
    () => db.prepare("UPDATE t SET v = v + 1").run(),
  ];
  /** WAL を伸ばさない要求。これだけが届く間は、Region の保守はやがて静まる。 */
  const others: (() => Promise<unknown>)[] = [
    async () => {
      const { regionId, routeEpoch, span } = rng.pick(c.routes);
      const ownerId = `o${n++}`;
      await c.rpc(regionId, "acquireVolatileLock", { routeEpoch, schemaEpoch, key: new Uint8Array([...span.startKey, 1]), ownerId });
      await c.rpc(regionId, "releaseVolatileLocks", { ownerId });
    },
    () => c.query.progress(`q${rng.int(0, 3)}`),
    // 出力を書く途中で進行役が消えた問い合わせ。
    async () => {
      const id = `q${rng.int(0, 3)}`;
      await c.query.beginQuery(id, new Uint8Array([1]), [1], c.rt.now() + 5_000);
      await c.query.registerAttempt(id, 0, 0, `a${n++}`, `mpp/${id}/a${n}`);
    },
    // 登録したまま協調側が消えた取引。
    () => c.tx.inquireOrAbortExpired(`gone-${n++}`, c.rt.now()),
  ];
  const errors: string[] = [];
  let quiet = false;
  const request = (onlyOthers = false) => {
    if (pending.size >= 4) return;
    const p: Promise<unknown> = rng
      .pick(onlyOthers ? others : [...writes, ...others])()
      .catch((e: Error) => errors.push(e.message))
      .finally(() => pending.delete(p));
    pending.add(p);
  };
  await c.go(() => db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)"));
  await c.go(() => db.exec("INSERT INTO t VALUES (1,0),(2,0),(3,0),(4,0),(5,0),(6,0),(7,0),(8,0)"));
  schemaEpoch = (await c.go(() => c.meta.getCatalog())).schemaEpoch;
  started = true;

  const lost: string[] = [];
  const check = () => {
    for (const o of c.objects.values()) {
      const work = o.running ? null : workLeft(o);
      if (work === null) continue;
      const late = o.alarmAt === null ? "予約なし" : o.kind === "region" && o.alarmAt > c.rt.now() + FLUSH_MS ? `予約は ${o.alarmAt - c.rt.now()} ms 先` : null;
      if (late) lost.push(`${c.rt.now()} ${o.kind}:${o.name} ${work}: ${late}`);
    }
  };
  /** 届いた要求が全て終わってから確かめる。処理の途中の要求は、終わる前に予約を置けばよい。 */
  const settle = async () => {
    await c.go(async () => {
      while (pending.size) await Promise.all(pending);
    });
    check();
  };
  try {
    for (let i = 0; i < STEPS && lost.length === 0; i++) {
      for (let k = rng.int(0, 4); k > 0; k--) request();
      await settle();
      const ms = rng.pick([10, 500, 3_000, 20_000, 20 * 60_000]);
      quiet = ms > 60_000;
      await c.wait(ms);
      await settle();
    }
    expect(lost.join("\n")).toBe("");
    // どの要求も通っている (断られてばかりで何も確かめていない、にしない)。
    expect(errors).toEqual([]);
  } finally {
    c.close();
  }
});
