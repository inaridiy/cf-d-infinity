// 複数回の移動をまたぐ履歴の確かめと同期区間の入口の確かめ直し (docs/design-refresh-across-move.md の不変条件 C・D、
// モデル M23b・M23g: historyFromArrival、enterSkipsRecordCheck) の乱択の検査。
//
// 既存の生成器 4 (test/move-returns.test.ts) と生成器 15 (test/history.test.ts の AskChaos) がこの 2 つを捕まえられなかったのは、
//   1. historyFromArrival は「2PC の phase 2 (finalize) が移動 1 をまたいで遅れて子に m1 未満の c で適用され、続いて同じ範囲が
//      別のシャードへ動く (移動 2)」間に、c より前にその行を読んだ取引が確定または refresh する必要がある。
//   2. enterSkipsRecordCheck は「持ち主が前の持ち主へ history / historyRead を尋ねている間に、範囲が別シャードへ出て、そこで
//      別の接続の書き込み (または遅れた phase 2) が確定し、再び戻ってくる」必要がある (生成器 15 の awayAndBack は出した直後に
//      待ち時間なしで戻すため、別シャード滞在中の書き込みが起きなかった)。
//
// ここでは、少ないキー空間 (6 tenant × 1 行) に 2PC 書き込み・読み後書き込み・複数読みの取引を並行で流し、
//   - finalize の配送を乱択で移動をまたぐ長さまで遅らせる、
//   - 持ち主の history / historyRead の応答を乱択で止め、その間に範囲を別シャードへ出してしばらく滞在させてから戻す、
// という 2 つの一般的な網・移動のカオスを混ぜる。判定は直列化可能性 (checkHistory) と最終読みの純粋な意味的オラクルである。
// 省いた形はない (未解決の問題による伏せはない)。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { readEpochs } from "../src/meta";
import { overlaps, regionsOf, shardsOf, slotOf, type Interval } from "../src/routing";
import { SqlError } from "../src/types";
import { ASK_RPCS, checkHistory, internalError, type Read, type TxRecord } from "./history";
import { expectQuiescent } from "./invariants";
import { prng, seedsOr, SimCluster, USERS, type Rpc } from "./sim";

const TENANTS = 6;

export interface HistoryChainChaosResult {
  c: SimCluster;
  history: TxRecord[];
  violations: ReturnType<typeof checkHistory>;
  problems: string[];
  moves: number;
  delayedPhase2: number;
  dwelledAsks: number;
}

export async function runHistoryChainChaos(seed: number): Promise<HistoryChainChaosResult> {
  const rnd = prng(seed);
  const rMove = prng(seed ^ 0x6a09e667);
  const rNet = prng(seed ^ 0xbb67ae85);
  const c = new SimCluster({ shards: 2, seed });
  c.net.jitter = () => (rNet() < 0.5 ? 0 : rNet() * 2);

  const admin = c.client();
  await admin.ddl(USERS);
  const initial = new Map<string, number>();
  for (let t = 1; t <= TENANTS; t++) {
    const v = t * 10 + 1;
    await admin.query("INSERT INTO users(tenant_id, id, n) VALUES (?, 1, ?)", [BigInt(t), BigInt(v)]);
    initial.set(`${t}/1`, v);
  }
  // 初期行の確定時刻より後の物理 ms から取引を始める (fresh なクライアントが同じ ms で別シャードから T を取り、初期行の確定より前を読む誤検出を防ぐ)。
  await c.sleep(5);

  const problems: string[] = [];
  const history: TxRecord[] = [];
  let seq = 0;
  let moves = 0;
  let delayedPhase2 = 0;
  let dwelledAsks = 0;
  let stop = false;
  let askBusy = false;
  let nextShard = 2;
  const MAX_SHARDS = 5;

  const emptyShard = async (rng: () => number): Promise<string | null> => {
    const { routing } = await c.catalog();
    const open = await c.moves();
    const busy = new Set(open.flatMap((x) => [x.from, x.to]));
    const owners = shardsOf(routing);
    const empty = [...c.backends.keys()].filter((id) => !owners.includes(id) && !busy.has(id)).sort();
    if (empty.length > 0 && (rng() < 0.65 || nextShard >= MAX_SHARDS)) {
      return empty[Math.floor(rng() * empty.length)]!;
    }
    return nextShard < MAX_SHARDS ? `s${nextShard++}` : (empty[0] ?? null);
  };

  const moveWhole = async (from: string, to: string, range: Interval): Promise<boolean> => {
    const since = readEpochs(c.metaBackend).at(-1)?.epoch ?? -1;
    for (let i = 0; i < 15; i++) {
      const err = await split(c, from, to, { range }).then(() => null, (e: unknown) => e);
      if (err === null) break;
      const msg = err instanceof Error ? err.message : String(err);
      if (!/split busy:|schema busy:|already handing|still receiving|unfinished move|fenced|dropped/.test(msg)) break;
      await c.sleep(10 + rMove() * 15);
    }
    const ok = readEpochs(c.metaBackend).some(
      (x) =>
        x.epoch > since &&
        x.rec.kind === "move-start" &&
        x.rec.from === from &&
        x.rec.to === to &&
        x.rec.start === range.start &&
        x.rec.end === range.end,
    );
    if (ok) moves++;
    return ok;
  };

  const askedToken = (x: Rpc): number | null => {
    const span = (x.req as { items?: { span: { sk?: string; claim?: Interval[] } }[] }).items?.[0]?.span;
    return span?.claim?.[0]?.start ?? (span?.sk !== undefined ? slotOf(span.sk) : null);
  };

  /** 尋ねたシャードが、いまその範囲の持ち主としての尋ねか (再帰的な尋ねではない)。 */
  const ownAsk = (x: Rpc): boolean => {
    const at = askedToken(x);
    if (at === null) return false;
    const routing = c.routingAt(readEpochs(c.metaBackend).at(-1)?.epoch ?? 0);
    if (routing.ranges.find((r) => r.start <= at && at < r.end)?.shard !== x.from) return false;
    const db = c.backends.get(x.from)?.db;
    const newest = db?.prepare(`SELECT max(epoch) AS e FROM __incoming WHERE lo <= ? AND ? < hi`).get(at, at) as { e: number | null } | undefined;
    return newest?.e === (x.req as { epoch: number }).epoch;
  };

  // finalize の配送を遅らせ、pull に乗った intent が子で到着時刻未満の c で適用される形を作る。
  c.net.gate = (x) => {
    if (x.method === "finalize" && x.from !== "client" && rNet() < 0.65) {
      delayedPhase2++;
      return c.sleep(150 + rNet() * 350);
    }
    return undefined;
  };

  // 持ち主の history / historyRead の応答を止め、その間に範囲を別シャードへ出して滞在させ (並行書き手が書く)、戻してから応答を届ける。
  c.net.reply = (x) => {
    if (stop || askBusy || !ASK_RPCS.has(x.method) || x.from === "client" || moves >= 24 || !ownAsk(x) || rNet() >= 0.7) {
      return undefined;
    }
    const at = askedToken(x);
    if (at === null) return undefined;
    askBusy = true;
    return (async () => {
      try {
        const A = x.from;
        const { routing } = await c.catalog();
        const range = regionsOf(routing, A).find((r) => r.start <= at && at < r.end);
        const Z = range ? await emptyShard(rNet) : null;
        if (!range || !Z) return;
        if (!(await moveWhole(A, Z, range))) return;
        // 範囲が Z にある間に少し待ち、並行する書き手が Z で書き込みを確定できるようにする。
        await c.sleep(120 + rNet() * 180);
        if (await moveWhole(Z, A, range)) dwelledAsks++;
      } finally {
        askBusy = false;
      }
    })();
  };

  // 背景の移動。鎖 (s0 -> s2 -> s3) と戻り (s0 -> s2 -> s0) の両方を混ぜる。
  let lastChild: string | null = null;
  const mover = (async () => {
    while (!stop && moves < 24) {
      await c.sleep(45 + rMove() * 90);
      if (stop || askBusy) continue;
      const { routing } = await c.catalog();
      const open = await c.moves();
      const busy = new Set(open.flatMap((x) => [x.from, x.to]));
      const owners = shardsOf(routing).filter((id) => !busy.has(id));
      if (owners.length === 0) continue;
      // 半分はいちばん新しい子から次へ送る (2 段の鎖を作り、historyFromArrival の中間の持ち主を増やす)。
      const from: string = lastChild && owners.includes(lastChild) && rMove() < 0.55
        ? lastChild
        : owners[Math.floor(rMove() * owners.length)]!;
      const regs = regionsOf(routing, from);
      const range = regs[Math.floor(rMove() * regs.length)]!;
      const to = await emptyShard(rMove);
      if (!to || to === from) continue;
      // 範囲全体か半分を動かす (全体なら 2 段の移動と戻りが同じ範囲に掛かる)。
      if (await moveWhole(from, to, range)) lastChild = to;
    }
  })();

  const pick = (n: number) => 1 + Math.floor(rnd() * n);
  const oneTxn = async () => {
    const name = `tx${++seq}`;
    const tx = await c.client().begin();
    const reads: Read[] = [];
    const writes: TxRecord["writes"] = [];
    const v = seq * 10 + 1;
    const kind = rnd();

    const readT = async (t: number) => {
      const r = await tx.query("SELECT n FROM users WHERE tenant_id = ? AND id = 1", [BigInt(t)]);
      reads.push({ key: `${t}/1`, value: (r.rows[0]?.n as number | undefined) ?? null });
    };
    const writeT = async (t: number, val: number) => {
      await tx.query("UPDATE users SET n = ? WHERE tenant_id = ? AND id = 1", [BigInt(val), BigInt(t)]);
      writes.push({ key: `${t}/1`, value: val });
    };

    try {
      if (kind < 0.4) {
        // 読み後書き込み (検証の窓が 1〜2 回の移動をまたぐ)。
        const a = pick(TENANTS);
        let b = pick(TENANTS);
        while (b === a) b = pick(TENANTS);
        await readT(a);
        await c.sleep(50 + rnd() * 220);
        await writeT(b, v);
      } else if (kind < 0.75) {
        // 2PC の書き込み。別の行を先に読んで anchor を別シャードに寄せ、2 つの行を更新する。
        const a = pick(TENANTS);
        let b = pick(TENANTS);
        while (b === a) b = pick(TENANTS);
        let cKey = pick(TENANTS);
        while (cKey === a || cKey === b) cKey = pick(TENANTS);
        await readT(cKey);
        await writeT(a, v);
        await writeT(b, v + 1);
      } else {
        // 読むだけの取引。別の行の書き込みで refresh を起こし、元の行を読み直す (refresh と古い読みの両方を通る)。
        const a = pick(TENANTS);
        let b = pick(TENANTS);
        while (b === a) b = pick(TENANTS);
        await readT(a);
        await c.sleep(50 + rnd() * 220);
        await readT(b);
        await c.sleep(20 + rnd() * 100);
        await readT(a);
      }
      await tx.commit();
      const ts = tx.commitTs ?? tx.T;
      if (ts !== undefined) history.push({ name, ts, readOnly: writes.length === 0, reads, writes });
    } catch (e) {
      await tx.unlockAll().catch(() => undefined);
      const msg = e instanceof Error ? e.message : String(e);
      if (internalError(msg)) {
        problems.push(`${name} internal error: ${msg.slice(0, 160)}`);
      } else if (!/^(conflict|read too old)/.test(msg) && !(e instanceof SqlError && /UNIQUE/.test(msg))) {
        problems.push(`${name} unexpected failure: ${msg.slice(0, 160)}`);
      }
    }
  };

  const client = async () => {
    for (let i = 0; i < 18; i++) {
      await c.sleep(rnd() * 25);
      await oneTxn();
    }
  };

  await Promise.all(Array.from({ length: 4 }, client));
  stop = true;
  await mover;
  for (let i = 0; i < 400 && (await c.moves()).length > 0; i++) await c.sleep(50);
  await c.settle();

  const finalRows = (await c.client().query("SELECT tenant_id, id, n FROM users ORDER BY tenant_id, id")).rows;
  history.push({
    name: "final",
    ts: Number.MAX_SAFE_INTEGER,
    readOnly: true,
    reads: [{ all: "rows", value: finalRows.map((r) => [Number(r.tenant_id), Number(r.id), Number(r.n)]) }],
    writes: [],
  });
  if (!process.env.FAULT) await expectQuiescent(c);

  const violations = checkHistory(history, initial);
  return { c, history, violations, problems, moves, delayedPhase2, dwelledAsks };
}

describe("multi-move history checks and entry rechecks with delayed phase 2 and dwelled asks (M23b, M23g: historyFromArrival, enterSkipsRecordCheck)", () => {
  const defaults = [1, 2, 3, 4, 5, 6];
  const memo = new Map<number, Promise<HistoryChainChaosResult>>();
  const once = (seed: number) => {
    if (!memo.has(seed)) memo.set(seed, runHistoryChainChaos(seed));
    return memo.get(seed)!;
  };

  for (const seed of seedsOr(defaults)) {
    it(`stays serializable across chained moves, slow phase 2 and dwelled asks (seed ${seed})`, async () => {
      const r = await once(seed);
      expect(r.moves).toBeGreaterThan(0);
      expect(r.problems.slice(0, 5)).toEqual([]);
      expect(r.violations.slice(0, 3)).toEqual([]);
    }, 60_000);
  }

  it("reaches chained moves with slow phase 2 and dwelled asks across away-and-back moves", async () => {
    const all = await Promise.all(defaults.map(once));
    const sum = (f: (r: HistoryChainChaosResult) => number) => all.reduce((a, r) => a + f(r), 0);
    expect({
      moves: sum((r) => r.moves) > 0,
      delayedPhase2: sum((r) => r.delayedPhase2) > 0,
      dwelledAsks: sum((r) => r.dwelledAsks) > 0,
    }).toEqual({ moves: true, delayedPhase2: true, dwelledAsks: true });
  }, 60_000);

  it("is deterministic for the same seed", async () => {
    const a = await runHistoryChainChaos(2);
    const b = await runHistoryChainChaos(2);
    expect(b.c.fingerprint()).toBe(a.c.fingerprint());
    expect(b.history.length).toBe(a.history.length);
  }, 60_000);
});
