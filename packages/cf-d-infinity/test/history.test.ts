import { describe, expect, it } from "vitest";
import { REFERENCE_ONLY, seedsOr } from "./sim";
import { runHistory, type OwnCause, type RunResult } from "./history";
import { countLeaks, KNOWN_CARRIED_AFTER_COMMIT, unmaskedLeaks, type LeakReport } from "./lock-leaks";
import type { Faults } from "../src/types";

const run = runHistory;

// 終わった取引の行ロックは、どのシャードにも残らない (test/lock-leaks.ts)。未解決の問題 69 の形 (確定した取引の、運ばれた読みのロック) だけを、
// 既定では伏せて数える (OPEN=1 では伏せない。test/open/carried-lock-outlives-commit.test.ts)。例外と決めてある形 (届かなかった unlock、結果の
// 分からない取引) は数えるだけにする。分割か再起動のある実行で確かめる。
const leakReports: LeakReport[] = [];
const expectNoLeaks = (seed: number, r: RunResult) => {
  if (process.env.TALLY) console.info(`TALLY history seed ${seed}: ${r.c.fingerprint()} ended ${r.leaks?.ended} carried ${r.leaks?.endedWithCarry} ${JSON.stringify(r.leaks ? countLeaks(r.leaks) : {})}`);
  if (!r.leaks) return; // LEAK_WATCH=0
  if (process.env.LEAK_TRACE) for (const l of r.leaks.leaks) console.info(l.message);
  leakReports.push(r.leaks);
  expect(unmaskedLeaks(r.leaks).map((l) => l.message).slice(0, 3)).toEqual([]);
};

describe("history checker on the real shard code", () => {
  for (const seed of seedsOr([1, 2, 3, 4, 5, 6])) {
    it(`stays serializable with clock skew (seed ${seed})`, async () => {
      const { history, violations } = await run({ seed, skewMs: 40 });
      expect(history.filter((h) => !h.readOnly).length).toBeGreaterThan(20);
      expect(violations.slice(0, 3)).toEqual([]);
    });
  }
  for (const seed of seedsOr([11, 12, 13, 14])) {
    it(`stays serializable with restarts (seed ${seed})`, async () => {
      const r = await run({ seed, skewMs: 20, restarts: true });
      const { history, violations, unknown } = r;
      expect(history.length).toBeGreaterThan(20);
      expect(unknown).toBeGreaterThanOrEqual(0);
      expect(violations.slice(0, 3)).toEqual([]);
      expectNoLeaks(seed, r);
    });
  }
});

describe("history checker across live splits", () => {
  for (const seed of seedsOr([21, 22, 23, 24, 25, 26])) {
    it(`stays serializable while shards are added (seed ${seed})`, async () => {
      const r = await run({ seed, skewMs: 20, splits: true, ops: 60 });
      const { history, violations, splits } = r;
      expect(splits).toBeGreaterThan(0);
      expect(history.filter((h) => !h.readOnly).length).toBeGreaterThan(20);
      expect(violations.slice(0, 3)).toEqual([]);
      expectNoLeaks(seed, r);
    });
  }
  for (const seed of seedsOr([31, 32, 33, 34])) {
    it(`stays serializable with splits and restarts together (seed ${seed})`, async () => {
      const r = await run({ seed, skewMs: 20, splits: true, restarts: true, ops: 60 });
      const { history, violations, splits } = r;
      expect(splits).toBeGreaterThan(0);
      expect(history.length).toBeGreaterThan(20);
      expect(violations.slice(0, 3)).toEqual([]);
      expectNoLeaks(seed, r);
    });
  }
});

describe("history checker with pessimistic transactions", () => {
  for (const seed of seedsOr([41, 42, 43, 44, 45, 46])) {
    it(`stays serializable (seed ${seed})`, async () => {
      const r = await run({ seed, skewMs: 20, pessimistic: true, ops: 25 });
      const { history, violations } = r;
      expect(history.filter((h) => !h.readOnly).length).toBeGreaterThan(10);
      expect(violations.slice(0, 3)).toEqual([]);
      expectNoLeaks(seed, r);
    }, 60000);
  }
  for (const seed of seedsOr([51, 52, 53, 54])) {
    it(`stays serializable with splits and restarts (seed ${seed})`, async () => {
      const r = await run({ seed, skewMs: 20, pessimistic: true, splits: true, restarts: true, ops: 25 });
      const { history, violations } = r;
      expect(history.length).toBeGreaterThan(10);
      expect(violations.slice(0, 3)).toEqual([]);
      expectNoLeaks(seed, r);
    }, 60000);
  }
  it("reports what the check for row locks of ended transactions saw", () => {
    const all = leakReports.flatMap((r) => r.leaks);
    const by: Record<string, number> = {};
    for (const l of all) by[l.cls] = (by[l.cls] ?? 0) + 1;
    console.info(
      `row locks of ended transactions: ${leakReports.length} runs, ${leakReports.reduce((n, r) => n + r.ended, 0)} transactions ended, ` +
        `${leakReports.reduce((n, r) => n + r.endedWithCarry, 0)} of them had a lock carried; found ${JSON.stringify(by)}; masked ${by[KNOWN_CARRIED_AFTER_COMMIT] ?? 0} (problem 69)`,
    );
    if (!process.env.SEEDS && process.env.LEAK_WATCH !== "0") expect(leakReports.reduce((n, r) => n + r.ended, 0)).toBeGreaterThan(0);
  });
});

// 段 4 から、子が自分で移動を進める (move-start を適用したときの応答の後の仕事と、5 秒ごとの alarm)。ここでは、移動の手順の要求の前に
// 子か親を乱択で再起動し、進める側 (Autoscaler の split) を、ときどき startMove の後で止めるか、再起動で失敗した drain をやり直さずに
// 離れさせる。子は、alarm で続きを進める (シミュレータの alarm は仮想の時計で発火する)。取引の間に待ちを置き、作業負荷を alarm が何度か
// 発火するまで続ける。phase 2 と移動の手順の要求の配送を遅らせ、tenant を多くし、移動を詰めて流す (test/move-returns.test.ts と同じ値で、
// 移動の選び方だけが Autoscaler と同じ半分の分割である)。確かめるのは、履歴の直列化可能性と、最後の読み (失われた書き込み)、移動の後の
// 確定して届け終えた取引の intent の残り (history.ts の strandedIntents)、受け取り終える前の move-end (END_AFTER_DRAIN)、移動が閉じた後の
// 行の置き場所、後始末である。
// 遅らせない値 (4 シャード、tenant 6、移動の間に最大 800 ms) では、欠陥のスイッチ pullWithoutEpoch を seed 1 から 40 で 1 度も見つけず、
// phase 2 を遅らせるだけで 8、ここの値で 28 になった (tenant を 40 にするだけ、移動を詰めるだけでは 1 のまま。2026-11-16)。
describe("history checker while the shards of a move restart and its driver stops", () => {
  const memo = new Map<number, ReturnType<typeof runHistory>>();
  const once = (seed: number) => {
    if (!memo.has(seed)) {
      memo.set(seed, run({
        seed, shards: 3, tenants: 40, slowPhase2Ms: 2_000, skewMs: 20, ops: 40, thinkMs: 400,
        moves: { kind: "split", restarts: true, stops: true, slowMoveRpcMs: 60, paceMs: 200 },
      }));
    }
    return memo.get(seed)!;
  };
  const defaults = [61, 62, 63, 64];
  for (const seed of seedsOr(defaults)) {
    it(`stays serializable, and every move finishes (seed ${seed})`, async () => {
      const r = await once(seed);
      expect(r.counts.moves).toBeGreaterThan(0);
      // 全部の文を基準経路で実行する組 (REFERENCE=full) では、どの読みも全表の読みで、移動の途中の親と子は、それを migrating で断る。
      // 子が再起動すると、alarm (5 秒後) が続きを進めるまで受け取り中なので、その間の取引はほとんど断られる (seed 1 から 300 の 15 個で、
      // 確定した書き込みの取引が 20 以下だった。seed 2 は 240 のうち 15)。その組では、確定した取引の数を求めない。
      expect(r.history.filter((h) => !h.readOnly).length).toBeGreaterThan(process.env.REFERENCE === "full" ? 0 : 20);
      expect(r.violations.slice(0, 3)).toEqual([]);
      expect(r.problems.slice(0, 5)).toEqual([]);
    }, 120_000);
  }
  // 検査が何も確かめていない実行にならないこと。子と親は移動の途中で再起動し、進める側の drain が完了を返さないまま閉じる移動がある。
  // 既定の seed で数える (SEEDS で 1 つの seed だけを流しても、この試験は変わらない)。
  it("restarts children and parents mid-move, and some moves finish without their driver", async () => {
    const all = await Promise.all(defaults.map(once));
    const sum = (f: (r: Awaited<ReturnType<typeof runHistory>>) => number) => all.reduce((a, r) => a + f(r), 0);
    expect({ restarts: sum((r) => r.counts.restarts) > 0, byChild: sum((r) => r.counts.byChild) > 0 }).toEqual({ restarts: true, byChild: true });
  }, 240_000);
});

// ---- 生成器 1 と 2 (docs/design-refresh-across-move.md の「乱択の検査に足す生成器」) ----
//
// 1. 全表の集計と、範囲の分割。前の文で行を読んだ取引が、主キーでも shard key でも絞れない文で、全行の数と和か、全行の値を読む。
//    その間に、分割が読む範囲を動かし、ほかの接続が書く。Worker の refresh と exec の配送を遅らせ、分割が文の途中に入る実行を増やす。
//    宛先が 1 つの形 (1 シャードから始める実行の、最初の分割の前) と、2 つ以上の形を混ぜる。
// 2. 1 つの文が、要求を 2 回に分けて送る形。集める予算を小さくし、1 つの tenant の行を大きくして、行の多いシャードが取り分を超え、
//    予算の残りで 2 回目を送る (ReadScope.budgeted)。2 つの表を集める文 (表ごとに送る。ReadScope.collect) と、計画の途中で別の読みを
//    する文 (INSERT の値の副問い合わせを、先に取引の読みとして集めてから、INSERT を送る) も混ぜる。
// 判定は、履歴の検査 (数と和、全行の値) と、どの試験にも掛かる全表の読みの区間の検査 (test/sim.ts の checkTiling) である。
// どの組 (sim、reference-scans、reference-full) でも、全表の読みは全表の経路を通る。
// foundation-4 (517b674) のコードは、移動をまたいだ全表の読みを、範囲の床 (read too old) か、移動の途中の拒否 (migrating) か、範囲表を
// 取り替えた後の競合で断る。断るのは許す (worker が数えて飛ばす)。答えたなら、正しくなければならない。数えた形は、最後の試験が確かめ、
// 1 行で出す。2 回目の実装の枝 (eba3354) では、生成器 1 と 2 の seed 1 から 40 (80 の実行) のうち 74 で、区間の検査が、1 つの文の答えの claim が 2 つの
// 範囲表から来たことを報告した (未解決の問題 56。送り直す要求の claim を、取り替えた後の範囲表で作る)。
// 2026-11-17 から、取引の文は、範囲表が途中で取り替わると計画し直し (src/client/db.ts の Attempt)、確定と、T を進める確かめは、読んだ範囲を
// いまの持ち主へ送る。範囲の移動で断られた COMMIT (`not owner`) は、あってはならないので、数えて 0 を確かめる (commitNotOwner)。
describe("history checker with whole-table reads across live splits (generators 1 and 2)", () => {
  const memo = new Map<string, ReturnType<typeof runHistory>>();
  // 半分の seed は、Autoscaler の分割を最後まで進める (splits)。残りは、移動の手順の要求を遅らせ、進める側をときどき startMove の後で
  // 止める (moves)。移動が開いている間 (親が行を渡したが、まだ ack を受けていない間) の全表の読みは、後者でしか起きない。
  const once = (rounds: boolean, seed: number) => {
    const key = `${rounds}/${seed}`;
    if (!memo.has(key)) {
      const slow = Math.floor(seed / 2) % 2 === 1;
      memo.set(key, run({
        seed, skewMs: 20, ops: 30, tenants: 20, shards: seed % 2 === 1 ? 1 : 3,
        ...(slow ? { moves: { kind: "returns" as const, stops: true, slowMoveRpcMs: 60, paceMs: 150 } } : { splits: true, splitPaceMs: 120 }),
        wide: { share: 0.5, thinkMs: 60, holdMs: 40, ...(rounds ? { rounds: { bytes: 16_000 } } : {}) },
      }));
    }
    return memo.get(key)!;
  };
  const defaults = { aggregates: [71, 72, 73, 74], rounds: [81, 82, 83, 84] };
  for (const seed of seedsOr(defaults.aggregates)) {
    it(`1. answers whole-table aggregates at the transaction's snapshot, or refuses (seed ${seed})`, async () => {
      const r = await once(false, seed);
      expect(r.violations.slice(0, 3)).toEqual([]);
      // 確定は、読んだ範囲をいまの持ち主へ送る。範囲の移動で断られた COMMIT (`not owner`) は、あってはならない。
      expect(r.wide.commitNotOwner).toBe(0);
    }, 120_000);
  }
  for (const seed of seedsOr(defaults.rounds)) {
    it(`2. answers statements that send their requests in two rounds, or refuses (seed ${seed})`, async () => {
      const r = await once(true, seed);
      expect(r.violations.slice(0, 3)).toEqual([]);
      expect(r.wide.commitNotOwner).toBe(0);
    }, 120_000);
  }
  // 検査が何も確かめていない実行にならないこと。既定の seed で数える。
  it("reaches the shapes: a statement across a move, to one shard and to several, and a second round across a move", async () => {
    const agg = await Promise.all(defaults.aggregates.map((s) => once(false, s)));
    const rounds = await Promise.all(defaults.rounds.map((s) => once(true, s)));
    const sum = (rs: Awaited<ReturnType<typeof runHistory>>[], f: (w: Awaited<ReturnType<typeof runHistory>>["wide"]) => number) => rs.reduce((a, r) => a + f(r.wide), 0);
    const byShape = (rs: Awaited<ReturnType<typeof runHistory>>[]) => {
      const out: Record<string, string> = {};
      const all: Record<string, { statements: number; rounds: number }> = {};
      for (const r of rs) for (const [k, v] of Object.entries(r.wide.byShape)) all[k] = { statements: (all[k]?.statements ?? 0) + v.statements, rounds: (all[k]?.rounds ?? 0) + v.rounds };
      for (const [k, v] of Object.entries(all)) out[k] = `${v.rounds}/${v.statements}`;
      return out;
    };
    const outcomes = (rs: Awaited<ReturnType<typeof runHistory>>[]) => {
      const out: Record<string, number> = {};
      for (const r of rs) for (const [k, n] of Object.entries(r.wide.outcomes)) out[k] = (out[k] ?? 0) + n;
      return out;
    };
    console.info(
      `generator 1: ${sum(agg, (w) => w.statements)} whole-table reads (${sum(agg, (w) => w.oneShard)} to one shard, ${sum(agg, (w) => w.manyShards)} to several), ` +
        `${sum(agg, (w) => w.acrossMove)} across a move: ${JSON.stringify(outcomes(agg))}\n` +
        `generator 2: ${sum(rounds, (w) => w.rounds)} statements in two or more rounds, ${sum(rounds, (w) => w.roundsAcrossMove)} with a move between rounds; ` +
        `${sum(rounds, (w) => w.acrossMove)} across a move: ${JSON.stringify(outcomes(rounds))}; rounds by shape ${JSON.stringify(byShape(rounds))}; ` +
        `${sum(rounds, (w) => w.planReads)} statements that read while planning, ${sum(rounds, (w) => w.planReadsAcrossMove)} with a move after the read`,
    );
    expect({
      across: sum(agg, (w) => w.acrossMove) > 0,
      oneShard: sum(agg, (w) => w.oneShard) > 0,
      manyShards: sum(agg, (w) => w.manyShards) > 0,
      rounds: sum(rounds, (w) => w.rounds) > 0,
      roundsAcrossMove: sum(rounds, (w) => w.roundsAcrossMove) > 0,
      planReadsAcrossMove: sum(rounds, (w) => w.planReadsAcrossMove) > 0,
    }).toEqual({ across: true, oneShard: true, manyShards: true, rounds: true, roundsAcrossMove: true, planReadsAcrossMove: true });
  }, 240_000);
});

// ---- 生成器 9 と 11 (docs/design-refresh-across-move.md の「Worker 側の残り (2026-11-17)」の「まだない生成器」) ----
//
// 9. 自分の書き込みを読み直す取引と分割 (history.ts の OwnWrites)。取引は、ほかの誰も書かない行を書き、分割の後で読み直す。判定は、
//    文の答えが、同じ文を 1 つずつ実行した SQLite と同じであることと、取引が確定することである。混ぜる実行 (mixed) は、ほかの作業負荷と
//    並べ、履歴の検査も掛ける。単独の実行 (alone) は、シャードの欠陥のスイッチ servePastMove で、新しい持ち主が到着より前の読みと確かめに
//    答える形 (不変条件 B と D の約束。誰もその行を書かないので、答えは同じである) を真似る。
// 11. 範囲を動かし続ける (history.ts の MoveChaos.relentless と watchStatements)。選んだ文の要求を止め、止めるたびに宛先の範囲を動かす
//    実行 (relentless) と、受け取りに時間の掛かる移動を、文と並べる実行 (slow) である。判定は、`not owner` と `migrating` が利用者に
//    返らないこと、文の期限の SQLITE_BUSY が、文を始めてから 5 秒より前に返らないことと、履歴の検査である。
//
// 既定の実行では、この切れの外の規則が持つ、知られた失敗を数えて伏せる。OPEN=1 では伏せない。伏せる理由は、どれも、誰も書いていない
// 行の取引が、置き場所だけで失敗するものである (history.ts の ownCause)。
//   - 新しい持ち主が、受け持ち始めた時刻より前の読みと確かめを断る (`read too old`。不変条件 B と D。シャードの読みの経路)。
// 生成器 11 の relentless で、前の持ち主への尋ねの間に範囲が出て行って戻り、戻る移動の受け取り中に、シャードが文を `group not arrived`
// で断る形 (未解決の問題 65。seed 1 から 200 では 83 と 163) は、伏せない (2026-11-18。生成器 11 の判定の problems が、網の失敗の記録で数える)。
// 全部の文を基準経路で実行する組 (REFERENCE=full) では、読みが全部、表の全体で確かめられるので、ほかの取引の行の確定と衝突する。文の形で
// 決まる競合で、置き場所に依らないので、その組では、伏せるのではなく許す (OPEN=1 でも。下の WHOLE_TABLE_ONLY)。
// この切れで入れた Worker の規則のものは、入れるまで同じく伏せた。いまは伏せない (2026-11-18)。
//   - 書いた行が動いた、という競合と、baton の取引が、動いた行の自分の書き込みを見ないこと (M23k)。
//   - `not owner` と `migrating` が利用者に返ること (M23m。やり直しを回数で抑えていた)。
//   - 範囲の移動で断られた確定のやり直しの prepare が、同じ取引の中止した試みの intent で断られること (OWN_ABORTED。M24d のシャードの
//     側を入れるまで)。
//   - 行ロックを取って読んだ範囲 (悲観の取引の書き込みも) が動いた、という競合 (不変条件 F の Worker の側、M23o。seed 1 から 40 で、
//     伏せていたのは 585 (mixed 276、alone 309))。
const OPEN = Boolean(process.env.OPEN);
const MASKED_ELSEWHERE = new Set<OwnCause>([
  "below the new owner's arrival (invariants B and D)",
  "restart",
]);
// 全部の文を基準経路で実行する組 (REFERENCE=full) では、読みが全部、表の全体で確かめられるので、取引は、ほかの取引の行 (別の tenant) の確定と、
// どの道でも衝突する (確定の検証、T を進める確かめ、前の持ち主への尋ね。誤りの文は道ごとに違う)。その組では、確定を判定せず、答えだけを比べる。
const WHOLE_TABLE_ONLY = process.env.REFERENCE === "full";
const maskedOwn = (cause: OwnCause, alone: boolean) =>
  WHOLE_TABLE_ONLY ||
  (!OPEN && MASKED_ELSEWHERE.has(cause) && !(alone && cause === "below the new owner's arrival (invariants B and D)"));

describe("generator 9: transactions that read their own writes across live splits", () => {
  const memo = new Map<string, ReturnType<typeof runHistory>>();
  const once = (alone: boolean, seed: number) => {
    const key = `${alone}/${seed}`;
    if (!memo.has(key)) {
      memo.set(key, run({
        seed, skewMs: 20, ops: 25, tenants: 12, shards: seed % 2 === 1 ? 1 : 3, splits: true, splitPaceMs: 120,
        ownWrites: { share: 0.4, thinkMs: 80, holdMs: 30, ...(alone ? { alone: true } : {}) },
        ...(alone ? { faults: { servePastMove: true } } : {}),
      }));
    }
    return memo.get(key)!;
  };
  const defaults = { mixed: [91, 92, 93, 94], alone: [95, 96, 97, 98] };
  for (const [shape, alone] of [["mixed", false], ["alone", true]] as const) {
    for (const seed of seedsOr(defaults[shape])) {
      it(`${shape}: answers like serial SQLite and commits transactions nobody else wrote (seed ${seed})`, async () => {
        const r = await once(alone, seed);
        // TALLY=1 で、seed ごとの結末を 1 行ずつ出す (seed の範囲を流して数えるため)。
        if (process.env.TALLY) console.info(`TALLY generator 9 ${shape} seed ${seed}: ${JSON.stringify(r.own.outcomes)} wrong ${r.own.wrong.length} across ${r.own.acrossMove} moved ${r.own.ownRowMoved}`);
        expect(r.violations.slice(0, 3)).toEqual([]);
        expect(r.own.wrong.slice(0, 5)).toEqual([]);
        expect(r.own.failures.filter((f) => !maskedOwn(f.cause, alone)).slice(0, 5)).toEqual([]);
      }, 120_000);
    }
  }
  // 検査が何も確かめていない実行にならないこと。伏せたものがあれば、それも報告する。既定の seed で数える。
  it("reaches the shapes: own rows that moved after they were written, in every way of sending a transaction", async () => {
    const all = await Promise.all([...defaults.mixed.map((s) => once(false, s)), ...defaults.alone.map((s) => once(true, s))]);
    const sum = (f: (r: Awaited<ReturnType<typeof runHistory>>) => number) => all.reduce((a, r) => a + f(r), 0);
    const outcomes: Record<string, number> = {};
    const modes: Record<string, number> = {};
    for (const r of all) {
      for (const [k, n] of Object.entries(r.own.outcomes)) outcomes[k] = (outcomes[k] ?? 0) + n;
      for (const [k, n] of Object.entries(r.own.byMode)) modes[k] = (modes[k] ?? 0) + n;
    }
    const masked = all.flatMap((r, i) => r.own.failures.filter((f) => maskedOwn(f.cause, i >= defaults.mixed.length)));
    console.info(
      `generator 9: ${sum((r) => r.own.txns)} transactions ${JSON.stringify(modes)}, ${sum((r) => r.own.acrossMove)} across a move, ` +
        `${sum((r) => r.own.ownRowMoved)} whose own rows moved; outcomes ${JSON.stringify(outcomes)}; masked ${masked.length} failures` +
        `${masked.length > 0 ? `: ${masked.map((f) => f.message).slice(0, 3).join(" || ")}` : ""}`,
    );
    expect({ across: sum((r) => r.own.acrossMove) > 0, moved: sum((r) => r.own.ownRowMoved) > 0, modes: Object.keys(modes).sort() })
      .toEqual({ across: true, moved: true, modes: ["baton", "object", "sql"] });
    // 伏せたものの数は、上で報告するだけで、確かめない。2026-11-18 まで、既定の seed で伏せたものは、ほとんどが行ロックを取って読んだ範囲が
    // 動いた競合 (M23o で消えた) で、ほかの原因 (到着より前の読み、再起動) は、既定の seed には出ない。その原因を伏せるのは、ほかの seed で
    // 出たときのためである。
  }, 240_000);
});

describe("generator 11: transaction statements while the ranges they read keep moving", () => {
  const memo = new Map<string, ReturnType<typeof runHistory>>();
  const once = (slow: boolean, seed: number) => {
    const key = `${slow}/${seed}`;
    if (!memo.has(key)) {
      memo.set(key, run({
        seed, skewMs: 20, ops: 25, tenants: 20, shards: seed % 2 === 1 ? 1 : 3, watchStatements: true,
        moves: slow
          ? { kind: "returns", slowMoveRpcMs: 3_000, paceMs: 150, maxMoves: 16 }
          : { kind: "returns", paceMs: 400, relentless: { share: 0.2, burst: 5 }, maxMoves: 30 },
        wide: { share: 0.5, thinkMs: 60, holdMs: 0 },
      }));
    }
    return memo.get(key)!;
  };
  const defaults = { relentless: [101, 102, 103, 104], slow: [105, 106, 107, 108] };
  for (const [shape, slow] of [["relentless", false], ["slow", true]] as const) {
    for (const seed of seedsOr(defaults[shape])) {
      it(`${shape}: never returns not owner or migrating, and no statement is busy before its deadline (seed ${seed})`, async () => {
        const r = await once(slow, seed);
        if (process.env.TALLY) console.info(`TALLY generator 11 ${shape} seed ${seed}: ${JSON.stringify(r.moving.outcomes)} route ${r.moving.routeErrors.length} busy ${r.moving.busy} early ${r.moving.earlyBusy.length} held ${r.moving.held} max ${r.moving.maxHeldPerStatement}`);
        expect(r.violations.slice(0, 3)).toEqual([]);
        expect(r.problems.slice(0, 5)).toEqual([]);
        expect(r.moving.routeErrors.slice(0, 5)).toEqual([]);
        expect(r.moving.earlyBusy.slice(0, 5)).toEqual([]);
      }, 180_000);
    }
  }
  it("reaches the shapes: a statement refused by several moves in a row, and statements that meet a receiving shard", async () => {
    const rel = await Promise.all(defaults.relentless.map((s) => once(false, s)));
    const slow = await Promise.all(defaults.slow.map((s) => once(true, s)));
    const all = [...rel, ...slow];
    const migrating = (rs: typeof all) => rs.reduce((n, r) => n + r.c.net.failed.filter((f) => /migrating/.test(f.message)).length, 0);
    const outcomes: Record<string, number> = {};
    for (const r of all) for (const [k, n] of Object.entries(r.moving.outcomes)) outcomes[k] = (outcomes[k] ?? 0) + n;
    const routeErrors = all.flatMap((r) => r.moving.routeErrors);
    console.info(
      `generator 11: held ${rel.reduce((n, r) => n + r.moving.held, 0)} requests and moved ${rel.reduce((n, r) => n + r.moving.movedWhileHeld, 0)} ranges while holding ` +
        `(at most ${Math.max(...rel.map((r) => r.moving.maxHeldPerStatement))} times for one statement); ${migrating(slow)} requests refused as migrating in the slow runs; ` +
        `statement deadlines ${all.reduce((n, r) => n + r.moving.busy, 0)}; outcomes ${JSON.stringify(outcomes)}; ` +
        `${routeErrors.length} not owner or migrating reached the user${routeErrors.length > 0 ? `: ${routeErrors.slice(0, 3).join(" || ")}` : ""}`,
    );
    // 不変条件 B の後 (2026-11-18)、受け取り中の子は、全表の読みを、受け取り終えるまで待たせる (移動を MOVE_WAITS 回待っても受け取り中の
    // ときだけ `migrating` で断る)。slow の実行で、文が受け取り中の子に待たされることは、移動が始まっていることで見る。
    expect({
      heldOften: Math.max(...rel.map((r) => r.moving.maxHeldPerStatement)) >= 4,
      slowMoves: slow.every((r) => r.counts.moves > 0),
    }).toEqual({ heldOften: true, slowMoves: true });
  }, 360_000);
});

// ---- 生成器 14、15、16 (docs/design-refresh-across-move.md の「期限と入口の尋ね直し (2026-11-18)」の「まだない生成器」) ----
//
// 14. anchor の尋ね直し (history.ts の AskChaos の anchor)。Worker の 2PC の COMMIT を受けた anchor が前の持ち主に尋ねている間に、尋ねた範囲を
//     出して戻し、戻る移動の受け取り中に、尋ねの答えを届ける。判定は、`group not arrived` と、尋ね直しの上限を超えた競合が利用者に返らないこと、
//     尋ね直しの上限を超えたと答えるシャードがないこと (1 つの尋ねの間に、範囲は 2 回しか動かない。尋ね直しの数は、移動の数で抑えられる)、
//     `not owner` と `migrating` が利用者に返らないことと、履歴の検査である。DROP の前の確かめ (unchanged) の形は、この生成器では作れない。
//     Meta は、表定義の遷移が開いている間、移動を始めない (test/entry-reask-and-deadline.test.ts の DROP の前の確かめの節の最後の試験)。その形は、
//     同じ節が、シャードの入口を直に呼んで再生する。
// 15. 1 つの要求の間に、範囲を何度も出して戻す (AskChaos の storm)。1 つの要求の尋ねを、合わせて 10 回止め、止めるたびに範囲を出して戻す
//     (尋ね直しの上限 REASKS は 8)。判定は、尋ね直しの上限を超えた競合が利用者に返らないこと、文の期限の SQLITE_BUSY が 5 秒より前に返らないこと、
//     文が、期限と網の遅れの合計 (history.ts の LATE_SLACK_MS) より長く掛からないことと、履歴の検査である。
// 16. 長く掛かった文 (RunOpts.autocommit と watchStatements)。生成器 11 の slow (受け取りに時間の掛かる移動) に autocommit の文を並べ、取引の文、
//     COMMIT、autocommit の文を包む。判定は、文が期限と網の遅れの合計より長く掛からないこと、`not owner` と `migrating` が利用者に返らないこと、
//     SQLITE_BUSY が 5 秒より前に返らないことと、履歴の検査である。
describe("generators 14, 15 and 16: asks across moves away and back, and statement deadlines", () => {
  type Gen = "14" | "15" | "16";
  const memo = new Map<string, ReturnType<typeof runHistory>>();
  const once = (gen: Gen, seed: number) => {
    const key = `${gen}/${seed}`;
    if (!memo.has(key)) {
      const base = { seed, skewMs: 20, ops: 25, tenants: 20, shards: seed % 2 === 1 ? 1 : 3, watchStatements: true, wide: { share: 0.3, thinkMs: 60, holdMs: 0 } };
      memo.set(key, run(
        gen === "14" ? { ...base, ops: 40, moves: { kind: "returns", paceMs: 100, maxMoves: 60, asks: { shape: "anchor", share: 0.8 } } }
          : gen === "15" ? { ...base, moves: { kind: "returns", paceMs: 150, maxMoves: 60, asks: { shape: "storm", share: 0.5, rounds: 10 } } }
            : { ...base, moves: { kind: "returns", slowMoveRpcMs: 8_000, paceMs: 150, maxMoves: 16 }, autocommit: { share: 0.3 } },
      ));
    }
    return memo.get(key)!;
  };
  const defaults: Record<Gen, number[]> = { 14: [141, 142, 143, 144], 15: [151, 152, 153, 154], 16: [161, 162, 163, 164] };
  const tally = (gen: Gen, seed: number, r: Awaited<ReturnType<typeof runHistory>>) => {
    if (!process.env.TALLY) return;
    const m = r.moving;
    console.info(
      `TALLY generator ${gen} seed ${seed}: ${JSON.stringify(m.outcomes)} asks ${m.heldAsks} moved ${m.askMoves} receiving ${m.askedWhileReceiving} ` +
        `max ${m.maxAsksPerRequest} exhausted ${m.reaskExhausted} reask ${m.reaskErrors.length} late ${m.late.length} longest ${m.longest} busy ${m.busy} watched ${JSON.stringify(m.watched)}`,
    );
  };
  for (const gen of ["14", "15", "16"] as const) {
    for (const seed of seedsOr(defaults[gen])) {
      it(`generator ${gen}: no refusal caused only by moves reaches the user, and statements end by their deadline (seed ${seed})`, async () => {
        const r = await once(gen, seed);
        tally(gen, seed, r);
        expect(r.violations.slice(0, 3)).toEqual([]);
        expect(r.problems.slice(0, 5)).toEqual([]);
        expect(r.moving.reaskErrors.slice(0, 5)).toEqual([]);
        expect(r.moving.routeErrors.slice(0, 5)).toEqual([]);
        expect(r.moving.earlyBusy.slice(0, 5)).toEqual([]);
        if (gen === "14") expect(r.moving.reaskExhausted).toBe(0);
        if (gen !== "14") expect(r.moving.late.slice(0, 5)).toEqual([]);
      }, 180_000);
    }
  }
  // 検査が何も確かめていない実行にならないこと。既定の seed で数える。
  it("reaches the shapes: an anchor's ask answered while the range is received back, a request asked again past REASKS, and long receives", async () => {
    const all = (gen: Gen) => Promise.all(defaults[gen].map((s) => once(gen, s)));
    const [g14, g15, g16] = [await all("14"), await all("15"), await all("16")];
    const sum = (rs: Awaited<ReturnType<typeof runHistory>>[], f: (m: Awaited<ReturnType<typeof runHistory>>["moving"]) => number) => rs.reduce((n, r) => n + f(r.moving), 0);
    console.info(
      `generator 14: held ${sum(g14, (m) => m.heldAsks)} asks of anchors, moved ${sum(g14, (m) => m.askMoves)} ranges while holding, ` +
        `${sum(g14, (m) => m.askedWhileReceiving)} answered while the asker received the range back\n` +
        `generator 15: held ${sum(g15, (m) => m.heldAsks)} asks, moved ${sum(g15, (m) => m.askMoves)} ranges, at most ${Math.max(...g15.map((r) => r.moving.maxAsksPerRequest))} asks of one request; ` +
        `${sum(g15, (m) => m.busy)} statement deadlines\n` +
        `generator 16: ${sum(g16, (m) => m.watched.autocommit ?? 0)} autocommit statements, longest statement ${Math.max(...g16.map((r) => r.moving.longest))} ms, ` +
        `${sum(g16, (m) => m.busy)} statement deadlines`,
    );
    expect({
      receiving: sum(g14, (m) => m.askedWhileReceiving) > 0,
      pastReasks: Math.max(...g15.map((r) => r.moving.maxAsksPerRequest)) > 8,
      autocommit: sum(g16, (m) => m.watched.autocommit ?? 0) > 0,
      slowMoves: g16.every((r) => r.counts.moves > 0),
    }).toEqual({ receiving: true, pastReasks: true, autocommit: true, slowMoves: true });
  }, 600_000);
});

// 範囲の移動で時計を渡さない欠陥 (finishWithoutClock) は、この作業負荷では見つからない (2026-11-12 に seed 1 から 1000 で 0 件。
// その前は 1000 のうち 1 つだった)。決定的な再現は test/move-timestamp.test.ts にある。見つける作業負荷は、計画書の
// 「Early 版の線」の順番の 4 で作る。

describe("the simulator is deterministic for this workload", () => {
  it("the same seed gives the same run, with clock skew, restarts and splits", async () => {
    const o = { seed: 31, skewMs: 20, splits: true, restarts: true, ops: 60 };
    const a = await run(o);
    const b = await run(o);
    expect(b.c.fingerprint()).toBe(a.c.fingerprint());
    expect(b.history.length).toBe(a.history.length);
    // 同じ実行を 2 回流すので、単独でも 25 秒かかる (基準経路だけの実行)。既定の 30 秒では、ほかの試験と CPU を取り合うと落ちる。
  }, 120000);
});

// 欠陥を戻して、検査が気付くことを確かめる。欠陥は最適化の経路の上で現れるものなので、基準経路だけの実行では流さない。
describe.skipIf(REFERENCE_ONLY)("the checker is not vacuous", () => {
  // 欠陥を入れた実装で異常を検出できなければ、上の合格は意味を持たない。
  const detects = async (faults: Faults, skewMs = 40) => {
    for (let seed = 100; seed < 112; seed++) {
      const { violations } = await run({ seed, faults, skewMs, ops: 30 });
      if (violations.length > 0) return true;
    }
    return false;
  };
  it("detects a reader that passes pending intents", async () => {
    expect(await detects({ readerTimeoutPass: true })).toBe(true);
  });
  it("detects validation that ignores intents", async () => {
    expect(await detects({ ignoreIntentsInValidation: true })).toBe(true);
  });
});
