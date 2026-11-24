// 同じシャードへ範囲が戻って再び出る列 (P -> C -> P -> C) で、前の移動の遅れた pull が後の移動の受け取り中に届く乱択の検査
// (計画書の不変条件 15、モデル M5d: finishIncomingByInterval、askOnce)。
//
// 既存の生成器 10 (test/move-returns.test.ts の LateMoves) は、止めた pull を「後の移動が閉じた後」か「1 つ目の後の移動の直後」に
// 届け、さらに移動が進まないときに送り手を再起動して古い instance を殺すため、移動 1 の遅れた「渡し終えた」の答えが、生きている同じ
// 子の移動 3 の受け取り中に届く形を作れなかった。
// ここでは、行のないグループ (on-demand pull が drain を止めない) と行のあるグループを混ぜて読み書きし、範囲を前の持ち主へ戻しては
// 再び出す移動を速い間隔で走らせ、pull を乱択で止めて「同じ子が同じ区間をもう一度受け取り始めたとき」に届ける (移動 1 自体が詰まった
// ときは再起動せず短時間で放す)。
//
// 判定は意味的な性質だけで行う:
//   - 直列化可能性と最後の全表読み (finishIncomingByInterval で移動 3 の受け取りが早閉じすると、親で確定した書き込みが消える)。
//   - 再起動も DDL もなく保持期間内の実行で、読むだけの取引が競合で失敗しないこと (askOnce で group not arrived が利用者に返る)。
//   - 移動が閉じた後の行の置き場所と内部エラーの不在。
// 省いた形はない (未解決の問題による伏せはない)。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { keyString } from "../src/keys";
import { readEpochs } from "../src/meta";
import { overlaps, ownerOf, regionsOf, shardsOf, slotOf, type Interval } from "../src/routing";
import { SqlError } from "../src/types";
import { checkHistory, internalError, type Read, type TxRecord } from "./history";
import { expectQuiescent } from "./invariants";
import { prng, seedsOr, SimCluster, USERS, type Rpc } from "./sim";

const TENANTS = 16;
const IDS = 2;

export interface ReenterChaosResult {
  c: SimCluster;
  history: TxRecord[];
  violations: ReturnType<typeof checkHistory>;
  /** 読むだけの取引の失敗 (再起動なし・保持期間内では移動を理由に落ちてはならない)。 */
  readOnlyFailures: string[];
  problems: string[];
  moves: number;
  reenteredPulls: number;
}

export async function runMoveReenterChaos(seed: number): Promise<ReenterChaosResult> {
  const rnd = prng(seed);
  const rMove = prng(seed ^ 0x510e527f);
  const rLate = prng(seed ^ 0x9b05688c);
  const c = new SimCluster({ shards: 2, seed });
  c.net.jitter = () => (rMove() < 0.5 ? 0 : rMove() * 2);

  const admin = c.client();
  await admin.ddl(USERS);
  const initial = new Map<string, number>();
  // 半分の tenant にだけ初期行を置く。残り半分は空のグループから始まり、移動中の on-demand pull が drain を止めずに移動 1 を閉じさせる。
  for (let t = 1; t <= TENANTS / 2; t++) {
    const v = t * 10 + 1;
    await admin.query("INSERT INTO users(tenant_id, id, n) VALUES (?, 1, ?)", [BigInt(t), BigInt(v)]);
    initial.set(`${t}/1`, v);
  }
  // 初期行の確定時刻より後の物理 ms から取引を始める (同じ ms で別シャードから T を取り初期行の確定より前を読む誤検出を防ぐ)。
  await c.sleep(5);

  const problems: string[] = [];
  const readOnlyFailures: string[] = [];
  const history: TxRecord[] = [];
  let seq = 0;
  let moves = 0;
  let reenteredPulls = 0;
  let holding = true;
  let moverDone = false;
  const holds = new Set<Promise<void>>();

  const epochs = () => readEpochs(c.metaBackend);
  const rangeOfPull = (x: Rpc): Interval | null => {
    const req = x.req as Partial<Interval> & { want?: { g: string }[] };
    const g = req.want?.[0]?.g;
    if (g !== undefined) return { start: slotOf(g), end: slotOf(g) + 1 };
    return req.start !== undefined && req.end !== undefined ? { start: req.start, end: req.end } : null;
  };

  /**
   * 移動 E の pull (送り手 C) を止め、E が閉じてから C が同じ区間を含む後の移動を受け取り始めた瞬間に届ける。
   * 止めた pull を E 自身の drain が待っている場合は、C を再起動せずに短時間 (200 ms) で放し、C の instance を生かしたままにする。
   */
  const holdPull = (x: Rpc): Promise<void> => {
    const own = (x.req as { epoch?: number }).epoch ?? null;
    const range = rangeOfPull(x);
    const sender = x.from;
    const at = c.time;
    const waitReenter = rLate() < 0.75;
    const p = (async () => {
      for (;;) {
        await c.sleep(20);
        const log = epochs();
        const ended = new Set(log.flatMap((e) => (e.rec.kind === "move-end" ? [e.rec.of] : [])));
        const ownClosed = own === null || ended.has(own);
        if (!ownClosed && c.time - at >= 200) return;
        if (ownClosed && range !== null) {
          if (waitReenter) {
            const receivingAgain = log.some(
              (e) =>
                e.rec.kind === "move-start" &&
                e.epoch > (own ?? -1) &&
                e.rec.to === sender &&
                !ended.has(e.epoch) &&
                overlaps(e.rec, range),
            );
            if (receivingAgain) {
              reenteredPulls++;
              return;
            }
          } else {
            const closedAfter = log.filter(
              (e) =>
                e.rec.kind === "move-start" &&
                e.epoch > (own ?? -1) &&
                ended.has(e.epoch) &&
                overlaps(e.rec, range),
            ).length;
            if (closedAfter >= 2) return;
          }
        }
        if (moverDone || c.time - at >= 2_500) return;
      }
    })();
    holds.add(p);
    void p.finally(() => holds.delete(p));
    return p;
  };

  c.net.gate = (x) => {
    if (holding && x.method === "pull" && x.from !== "client" && holds.size < 3 && rLate() < 0.6) {
      return holdPull(x);
    }
    // 移動の listGroups と pull を少し遅らせ、受け取り中の窓に文と遅れた応答が重なりやすくする。
    if ((x.method === "listGroups" || x.method === "pull") && x.from !== "client" && rMove() < 0.45) {
      return c.sleep(20 + rMove() * 70);
    }
    return undefined;
  };

  // 範囲を丸ごと空のシャードへ出し入れし、P -> C -> P -> C の往復を作る。
  const formerly: { shard: string; range: Interval }[] = [];
  const pool = ["s0", "s1", "s2"];
  let stop = false;
  const mover = (async () => {
    for (let step = 0; !stop && step < 18 && moves < 14; step++) {
      await c.sleep(30 + rMove() * 80);
      if (stop) break;
      const { routing } = await c.catalog();
      const open = await c.moves();
      const busy = new Set(open.flatMap((x) => [x.from, x.to]));
      const holdingShards = shardsOf(routing);
      const owners = holdingShards.filter((id) => !busy.has(id));
      const empty = pool.filter((id) => !holdingShards.includes(id) && !busy.has(id));
      if (owners.length === 0 || empty.length === 0) continue;
      // 前に範囲を持っていた空シャードへ戻すか、戻った範囲を再び前と同じ子へ出す動きを優先する。
      const from = owners[Math.floor(rMove() * owners.length)]!;
      const regs = regionsOf(routing, from);
      const range = regs[Math.floor(rMove() * regs.length)]!;
      const back = empty.filter((id) => formerly.some((f) => f.shard === id && overlaps(f.range, range)));
      const to = back.length > 0 ? back[Math.floor(rMove() * back.length)]! : empty[Math.floor(rMove() * empty.length)]!;
      try {
        await split(c, from, to, { range });
        moves++;
        formerly.push({ shard: from, range });
      } catch (e) {
        const msg = e instanceof Error ? e.message : String(e);
        if (!/split busy:|schema busy:|already handing|still receiving|unfinished move|already owns|fenced|dropped/.test(msg)) {
          problems.push(`split failed unexpectedly: ${msg.slice(0, 160)}`);
        }
      }
    }
    moverDone = true;
  })();

  const pick = (n: number) => 1 + Math.floor(rnd() * n);
  const oneOp = async () => {
    const name = `tx${++seq}`;
    const t = pick(TENANTS);
    const id = pick(IDS);
    const v = seq * 10 + 1;
    const kind = rnd();
    const tx = await c.client().begin();
    const reads: Read[] = [];
    const writes: TxRecord["writes"] = [];
    const readOnly = kind < 0.45;
    try {
      if (readOnly) {
        const r = await tx.query("SELECT n FROM users WHERE tenant_id = ? AND id = ?", [BigInt(t), BigInt(id)]);
        reads.push({ key: `${t}/${id}`, value: (r.rows[0]?.n as number | undefined) ?? null });
      } else if (kind < 0.75) {
        // 空のグループにも行を入れる。移動 2 で親に戻った後に書いた行が、移動 3 の早閉じで消えないことを確かめる。
        const r = await tx.query("SELECT n FROM users WHERE tenant_id = ? AND id = ?", [BigInt(t), BigInt(id)]);
        reads.push({ key: `${t}/${id}`, value: (r.rows[0]?.n as number | undefined) ?? null });
        await tx.query("DELETE FROM users WHERE tenant_id = ? AND id = ?", [BigInt(t), BigInt(id)]);
        await tx.query("INSERT INTO users(tenant_id, id, n) VALUES (?, ?, ?)", [BigInt(t), BigInt(id), BigInt(v)]);
        writes.push({ key: `${t}/${id}`, value: v });
      } else {
        const r = await tx.query("UPDATE users SET n = ? WHERE tenant_id = ? AND id = ? RETURNING n", [BigInt(v), BigInt(t), BigInt(id)]);
        if (r.rows.length > 0) {
          writes.push({ key: `${t}/${id}`, value: v });
        } else {
          reads.push({ key: `${t}/${id}`, value: null });
        }
      }
      await tx.commit();
      const ts = tx.commitTs ?? tx.T;
      if (ts !== undefined) history.push({ name, ts, readOnly: writes.length === 0, reads, writes });
    } catch (e) {
      await tx.unlockAll().catch(() => undefined);
      const msg = e instanceof Error ? e.message : String(e);
      if (internalError(msg)) {
        problems.push(`${name} internal error: ${msg.slice(0, 160)}`);
      } else if (readOnly) {
        // 再起動なしの実行で、読むだけの単一読み取引が移動だけで失敗してはならない (規則 4)。
        readOnlyFailures.push(`${name} (tenant ${t}/${id}): ${msg.slice(0, 160)}`);
      } else if (!/^(conflict|read too old)/.test(msg) && !(e instanceof SqlError && /UNIQUE/.test(msg))) {
        problems.push(`${name} unexpected failure: ${msg.slice(0, 160)}`);
      }
    }
  };

  const client = async () => {
    for (let i = 0; i < 20; i++) {
      await c.sleep(rnd() * 35);
      await oneOp();
    }
  };

  await Promise.all(Array.from({ length: 4 }, client));
  stop = true;
  await mover;
  holding = false;
  while (holds.size > 0) await Promise.all([...holds]);

  // 開いた移動が閉じるのを待つ。
  for (let i = 0; i < 400 && (await c.moves()).length > 0; i++) await c.sleep(50);
  const stillOpen = await c.moves();
  if (stillOpen.length > 0) problems.push(`moves stayed open: ${stillOpen.map((x) => `${x.from}->${x.to}`).join(", ")}`);
  await c.settle();

  // 最後の全表読みを履歴に足し、移動の早閉じで失われた書き込みを直列化検査で見つける。
  const finalRows = (await c.client().query("SELECT tenant_id, id, n FROM users ORDER BY tenant_id, id")).rows;
  history.push({
    name: "final",
    ts: Number.MAX_SAFE_INTEGER,
    readOnly: true,
    reads: [{ all: "rows", value: finalRows.map((r) => [Number(r.tenant_id), Number(r.id), Number(r.n)]) }],
    writes: [],
  });

  // どの行も現在の持ち主にだけ 1 度あることを確かめる。
  const { routing } = await c.catalog();
  for (const [id, b] of c.backends) {
    if (b.exec(`SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'users'`).length === 0) continue;
    for (const row of b.exec(`SELECT tenant_id, id FROM users`)) {
      const owner = ownerOf(routing, keyString([BigInt(row.tenant_id as number)]));
      if (owner !== id) problems.push(`row ${row.tenant_id}/${row.id} stranded on ${id}, owner is ${owner}`);
    }
  }
  if (!process.env.FAULT) await expectQuiescent(c);

  const violations = checkHistory(history, initial);
  return { c, history, violations, readOnlyFailures, problems, moves, reenteredPulls };
}

describe("late pulls reaching a shard that re-entered receiving the same range (M5d: finishIncomingByInterval, askOnce)", () => {
  const defaults = [1, 2, 3, 4, 5, 6];
  const memo = new Map<number, Promise<ReenterChaosResult>>();
  const once = (seed: number) => {
    if (!memo.has(seed)) memo.set(seed, runMoveReenterChaos(seed));
    return memo.get(seed)!;
  };

  for (const seed of seedsOr(defaults)) {
    it(`stays serializable, loses no write, and never refuses a read-only transaction because of moves (seed ${seed})`, async () => {
      const r = await once(seed);
      expect(r.moves).toBeGreaterThan(0);
      expect(r.readOnlyFailures.slice(0, 5)).toEqual([]);
      expect(r.problems.slice(0, 5)).toEqual([]);
      expect(r.violations.slice(0, 3)).toEqual([]);
    }, 60_000);
  }

  it("reaches late pulls landing while the same shard receives the same range again", async () => {
    const all = await Promise.all(defaults.map(once));
    const sum = (f: (r: ReenterChaosResult) => number) => all.reduce((a, r) => a + f(r), 0);
    expect({ moves: sum((r) => r.moves) > 0, reentered: sum((r) => r.reenteredPulls) > 0 }).toEqual({ moves: true, reentered: true });
  }, 60_000);

  it("is deterministic for the same seed", async () => {
    const a = await runMoveReenterChaos(2);
    const b = await runMoveReenterChaos(2);
    expect(b.c.fingerprint()).toBe(a.c.fingerprint());
    expect(b.history.length).toBe(a.history.length);
  }, 60_000);
});
