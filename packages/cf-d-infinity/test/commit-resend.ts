// 問題 66 (M23q: specs/m23q_resend_id.qnt / docs/design-refresh-across-move.md の「確定の再送と移動 (2026-11-18)」) の
// 乱択生成器・オラクル (生成器 17)。
//
// Hrana の baton 取引で、利用者が COMMIT の応答を失って同じ baton から再送するとき、範囲の移動を挟むと
// 2PC ID (participants の並びと swaps) や anchor が変わり、次の不変条件が破れ得る:
//   - writeOnce: 書き込んだ行は 1 回だけ適用され、同じ baton の競合する 2 つの続きは高々 1 つしか確定しない。
//   - noLostAck: "ok" を返した続きの書き込みは、必ず状態に残る。
//   - noForeignApply: 1 回も "ok" を返さずに終わった続き (refusal / busy) は、状態を変えてはならない。
//   - noWrongRefusal: 確定した続きに対する再送は、BUSY 以外の断り (conflict 等) を返してはならない。
//   - refusalFinal: 一度 BUSY 以外の断りを返した続きは、その前にも後にも確定してはならない (CONT2 を含む)。
//   - noWrongBusy / busyNotAfterCommit: 長引く移動がなければ StatementBusy にならず、確定が済んで移動が落ち着いた後の再送も busy にならない。
//   - noRouteFailure: 経路や internal error 等の想定外の誤りで落ちない。
//   - quiescentProblems: 静止後に未処理の intent や未適用の __txn が残らない。
//
// 関係のない既知の未解決 (不変条件 F: BEGIN の悲観ロック付き読み/書きの移動による assertInPlace 失敗) を踏まないよう、
// SAVEPOINT (楽観) と、x1 を動かさない BEGIN + 非ロック SELECT (since なし) の形を使う。
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { type Catalog } from "../src/meta";
import { handlePipeline, type PipelineReq } from "../src/client/hrana";
import { keyString } from "../src/keys";
import { regionsOf, SUBSLOTS, tokenOf } from "../src/routing";
import { quiescentProblems } from "./invariants";
import { prng, SimCluster } from "./sim";

export const KNOWN_RESEND_WRONG_REFUSAL = "commit resend wrongly refused (Problem 66)";
export const KNOWN_RESEND_NOT_FINAL = "refused continuation committed on resend (Problem 66)";

const ROWS = 40;
const key = (id: number) => keyString([BigInt(id)]);
const token = (id: number) => tokenOf(key(id), key(id));

export type TxShape = "optimistic" | "mixed_pessimistic";
export type MovePlan = "split_part" | "split_anchor" | "split_both" | "split_fanout" | "split_to_two" | "two_moves";
export type MoveTiming = "before_w1" | "during_w1" | "between_w1_w2";
export type ResenderRouting = "fresh" | "stale" | "both";
export type Cont2Kind = "cross_abort" | "race";

export interface ResendScript {
  seed: number;
  txShape: TxShape;
  movePlan: MovePlan;
  timing: MoveTiming;
  resenderRouting: ResenderRouting;
  cont2: boolean;
  cont2Kind: Cont2Kind;
  concurrentResend: boolean;
  slowPullMs: number;
  retries: number;
}

export type OutcomeKind = "ok" | "busy" | "refusal" | "unexpected";

export interface AttemptRecord {
  seq: number;
  continuation: "b1" | "b2";
  label: string;
  routing: "fresh" | "stale";
  startedAt: number;
  endedAt: number;
  kind: OutcomeKind;
  message: string;
  moveActiveDuring: boolean;
}

export interface ResendFinding {
  kind: string;
  detail: string;
}

export interface ResendRun {
  script: ResendScript;
  attempts: AttemptRecord[];
  movesCompleted: number;
  rows: { x1: number; x2: number; v1: number | null; v2: number | null };
  expected: { v1Init: number; v2Init: number; d1: number; d2: number };
  quiescent: string[];
}

export interface ResendReport {
  run: ResendRun;
  findings: ResendFinding[];
}

const BUSY_MSG = /^(?:conflict: )?busy: /;
const REFUSAL_MSG = /^(conflict|read too old|not owner|migrating|upgrading|the read timestamp|rows this transaction|commit outcome|another connection|the schema changed|the transaction in this baton)/;

export function classifyError(msg: string): OutcomeKind {
  if (BUSY_MSG.test(msg)) return "busy";
  if (REFUSAL_MSG.test(msg)) return "refusal";
  return "unexpected";
}

export function resendScript(seed: number): ResendScript {
  const rnd = prng(seed ^ 0x5f3759df);
  const pick = <T,>(xs: readonly T[]): T => xs[Math.floor(rnd() * xs.length)]!;

  const cont2 = rnd() < 0.42;
  const txShape: TxShape = cont2 ? "optimistic" : rnd() < 0.72 ? "optimistic" : "mixed_pessimistic";
  const movePlan: MovePlan =
    txShape === "mixed_pessimistic"
      ? pick(["split_part", "two_moves"])
      : cont2
        ? pick(["split_part", "split_anchor", "split_both", "split_fanout", "two_moves"])
        : pick(["split_part", "split_anchor", "split_both", "split_fanout", "split_to_two", "two_moves"]);
  const timing: MoveTiming = cont2
    ? pick(["between_w1_w2", "during_w1", "between_w1_w2"])
    : pick(["before_w1", "during_w1", "between_w1_w2"]);
  const resenderRouting: ResenderRouting = cont2
    ? pick(["fresh", "stale", "both"])
    : pick(["fresh", "stale", "both"]);
  const cont2Kind: Cont2Kind = rnd() < 0.72 ? "cross_abort" : "race";
  const concurrentResend = !cont2 && txShape === "optimistic" && timing !== "between_w1_w2" && rnd() < 0.25;
  const slowPullMs = !cont2 && !concurrentResend && timing === "during_w1" && rnd() < 0.25 ? 6_000 : 0;
  const retries = rnd() < 0.5 ? 0 : 4;

  return { seed, txShape, movePlan, timing, resenderRouting, cont2, cont2Kind, concurrentResend, slowPullMs, retries };
}

type PipeRes = {
  baton: string | null;
  results: { type: "ok" | "error"; response?: { result: { rows: { value?: string }[][] } }; error?: { message: string; code?: string } }[];
};

async function runPipe(
  c: SimCluster,
  baton: string | null,
  sqls: string[],
  opts: { retries: number; catalog?: Catalog },
): Promise<PipeRes> {
  const req = { baton, requests: sqls.map((sql) => ({ type: "execute", stmt: { sql } })) } as unknown as PipelineReq;
  return (await handlePipeline(
    req,
    async (tok) => new Db(c, { token: tok, retries: opts.retries, ...(opts.catalog ? { catalog: opts.catalog } : {}) }),
  )) as unknown as PipeRes;
}

export async function runResendScript(s: ResendScript): Promise<ResendRun> {
  const c = new SimCluster({ shards: 1, seed: s.seed });
  const admin = new Db(c);
  await admin.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await admin.query(`INSERT INTO t VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
  await c.settle();

  // token 順に並べ、十分な距離を置いて 4 行選ぶ。
  // cut1 未満に rA、x1、cut1 以上かつ cut2 未満に rB、cut2 以上に x2 を置く。
  const sorted = Array.from({ length: ROWS }, (_v, i) => i + 1).sort((a, b) => token(a) - token(b));
  const fullRange = regionsOf((await c.catalog()).routing, "s0")[0]!;
  const cut1 = Math.floor(token(sorted[12]!) / SUBSLOTS) * SUBSLOTS;
  const onLow = sorted.filter((id) => token(id) < cut1);
  const onHigh = sorted.filter((id) => token(id) >= cut1);
  const rA = onLow[0]!;
  const x1 = onLow[Math.min(2, onLow.length - 1)]!;
  const rB = onHigh[0]!;
  const x2 = onHigh.at(-1)!;
  const cut2 = Math.floor(token(x2) / SUBSLOTS) * SUBSLOTS;
  const cutX1 = Math.floor(token(x1) / SUBSLOTS) * SUBSLOTS;
  if (!(cut1 > fullRange.start && cutX1 > token(rA) && cut2 > cut1 && token(rB) < cut2)) {
    throw new Error(`bad row partition for seed ${s.seed}`);
  }

  // split_to_two 以外は、初期配置で s0 (rA, x1) と s1 (rB, x2) の 2 シャードに分けておく。
  if (s.movePlan !== "split_to_two") {
    await split(c, "s0", "s1", { range: { start: cut1, end: fullRange.end } });
  }
  const catQ = await c.catalog();

  let movesCompleted = 0;
  let activeMoves = 0;

  const execMove = async (step: 1 | 2) => {
    activeMoves++;
    try {
      const cat = await c.catalog();
      if (s.movePlan === "split_part") {
        if (step === 1) {
          const r1 = regionsOf(cat.routing, "s1").find((r) => token(x2) >= r.start && token(x2) < r.end)!;
          await split(c, "s1", "s2", { range: { start: cut2, end: r1.end } });
          movesCompleted++;
        }
      } else if (s.movePlan === "split_anchor") {
        if (step === 1) {
          // rA と x1 の両方を s0 -> s2 へ移し、anchor だったシャードごと移す。
          await split(c, "s0", "s2", { range: { start: fullRange.start, end: cut1 } });
          movesCompleted++;
        }
      } else if (s.movePlan === "split_both") {
        if (step === 1) {
          // s0 -> s2 と s1 -> s3 へ両方移し、古い範囲表のシャードを両方とも関係先から外す。
          await split(c, "s0", "s2", { range: { start: fullRange.start, end: cut1 } });
          await split(c, "s1", "s3", { range: { start: cut1, end: fullRange.end } });
          movesCompleted++;
        }
      } else if (s.movePlan === "split_fanout") {
        if (step === 1) {
          // x1 だけを s0 -> s2 へ移し (rA は s0 に残る)、2 シャードの取引を 3 シャードへ広げる。
          const r0 = regionsOf(cat.routing, "s0").find((r) => token(x1) >= r.start && token(x1) < r.end)!;
          await split(c, "s0", "s2", { range: { start: cutX1, end: r0.end } });
          movesCompleted++;
        }
      } else if (s.movePlan === "split_to_two") {
        if (step === 1) {
          await split(c, "s0", "s1", { range: { start: cut1, end: fullRange.end } });
          movesCompleted++;
        }
      } else if (s.movePlan === "two_moves") {
        if (step === 1) {
          const r1 = regionsOf(cat.routing, "s1").find((r) => token(x2) >= r.start && token(x2) < r.end)!;
          await split(c, "s1", "s2", { range: { start: cut2, end: r1.end } });
          movesCompleted++;
        } else {
          const r2 = regionsOf(cat.routing, "s2").find((r) => token(x2) >= r.start && token(x2) < r.end);
          if (r2) {
            await split(c, "s2", "s3", { range: { start: cut2, end: r2.end } });
            movesCompleted++;
          }
        }
      }
    } finally {
      activeMoves--;
    }
  };

  // slowPullMs > 0 のときは、移動の pull を遅らせて 5 秒の期限 (StatementBusy) とその後の回復を両方踏ませる。
  const prevGate = c.net.gate;
  const enableSlowPull = () => {
    if (s.slowPullMs <= 0) return;
    c.net.gate = (m) => (m.method === "pull" ? c.sleep(s.slowPullMs) : prevGate(m));
  };
  const disableSlowPull = () => {
    c.net.gate = prevGate;
  };

  const d1 = 11;
  const d2 = 29;
  const openSql = s.txShape === "optimistic" ? "SAVEPOINT s" : "BEGIN";
  const root = await runPipe(c, null, [openSql], { retries: s.retries, catalog: catQ });
  if (root.results[0]!.type !== "ok" || !root.baton) {
    throw new Error(`pre-commit root failed on seed ${s.seed}: ${root.results[0]!.error?.message}`);
  }

  // mixed_pessimistic では x1 だけをロック付きで書き、x2 (または rB) は since なしの SELECT に留めて無関係な不変条件 F を避ける。
  const b1SetupSqls =
    s.txShape === "optimistic"
      ? [`SELECT v FROM t WHERE id = ${rA}`, `UPDATE t SET v = v + ${d1} WHERE id = ${x1}`, `UPDATE t SET v = v + ${d1} WHERE id = ${x2}`]
      : [`SELECT v FROM t WHERE id = ${rA}`, `UPDATE t SET v = v + ${d1} WHERE id = ${x1}`, `SELECT v FROM t WHERE id = ${x2}`];

  const b1Pre = await runPipe(c, root.baton, b1SetupSqls, { retries: s.retries, catalog: catQ });
  if (b1Pre.results.some((r) => r.type !== "ok") || !b1Pre.baton) {
    throw new Error(`pre-commit b1 failed on seed ${s.seed}: ${b1Pre.results.find((r) => r.type === "error")?.error?.message}`);
  }
  const b1Baton = b1Pre.baton;

  let b2Baton: string | null = null;
  if (s.cont2) {
    const b2Pre = await runPipe(
      c,
      root.baton,
      [`SELECT v FROM t WHERE id = ${rB}`, `UPDATE t SET v = v + ${d2} WHERE id = ${x1}`, `UPDATE t SET v = v + ${d2} WHERE id = ${x2}`],
      { retries: s.retries, catalog: catQ },
    );
    if (b2Pre.results.some((r) => r.type !== "ok") || !b2Pre.baton) {
      throw new Error(`pre-commit b2 failed on seed ${s.seed}: ${b2Pre.results.find((r) => r.type === "error")?.error?.message}`);
    }
    b2Baton = b2Pre.baton;
  }

  const attempts: AttemptRecord[] = [];
  let seq = 0;
  const callCommit = async (
    continuation: "b1" | "b2",
    label: string,
    baton: string,
    routing: "fresh" | "stale",
    useSlowPull: boolean,
  ): Promise<AttemptRecord> => {
    const startedAt = c.runtime.now();
    const moveActiveDuring = activeMoves > 0 || (useSlowPull && s.slowPullMs > 0);
    const res = await runPipe(c, baton, ["COMMIT"], {
      retries: s.retries,
      ...(routing === "stale" ? { catalog: catQ } : {}),
    });
    const endedAt = c.runtime.now();
    const r0 = res.results[0]!;
    const kind: OutcomeKind = r0.type === "ok" ? "ok" : classifyError(r0.error?.message ?? "");
    const rec: AttemptRecord = {
      seq: seq++,
      continuation,
      label,
      routing,
      startedAt,
      endedAt,
      kind,
      message: r0.type === "ok" ? "ok" : (r0.error?.message ?? "unknown error"),
      moveActiveDuring: moveActiveDuring || activeMoves > 0,
    };
    attempts.push(rec);
    return rec;
  };

  if (s.cont2 && b2Baton) {
    // 2 つの続き (b1, b2) が同じ baton から分岐して競合し、その前後で移動が起きる形 (CONT2)。
    if (s.timing === "before_w1") await execMove(1);

    const w1Routing: "fresh" | "stale" = s.timing === "before_w1" ? "stale" : "stale";
    if (s.cont2Kind === "cross_abort" && s.timing !== "before_w1") {
      // prepare 応答 10 ms、abort 20 ms の遅延で cross-abort を誘い、両者が conflict で返るようにする。
      c.net.reply = (m) => (m.method === "prepare" ? c.sleep(10) : undefined);
      c.net.gate = (m) => (m.method === "abort" ? c.sleep(20) : undefined);
      await Promise.all([
        callCommit("b1", "w1-b1", b1Baton, w1Routing, false),
        callCommit("b2", "w1-b2", b2Baton, w1Routing, false),
      ]);
      c.net.reply = () => {};
      c.net.gate = () => {};
      await c.settle();
    } else {
      // race: 並行または順序を変えて走らせ、勝った方の記録/負けた方の拒否の後に移動して再送する。
      if (s.timing === "during_w1") {
        await Promise.all([
          callCommit("b1", "w1-b1", b1Baton, w1Routing, false),
          c.sleep(1).then(() => execMove(1)),
          callCommit("b2", "w1-b2", b2Baton, "fresh", false),
        ]);
      } else {
        await Promise.all([
          callCommit("b1", "w1-b1", b1Baton, w1Routing, false),
          callCommit("b2", "w1-b2", b2Baton, w1Routing, false),
        ]);
      }
      await c.settle();
    }

    if (s.timing !== "before_w1" && movesCompleted === 0) await execMove(1);
    if (s.movePlan === "two_moves") await execMove(2);
    await c.settle();

    if (s.resenderRouting === "fresh" || s.resenderRouting === "both") {
      await callCommit("b1", "w2-b1-fresh", b1Baton, "fresh", false);
      await callCommit("b2", "w2-b2-fresh", b2Baton, "fresh", false);
    }
    if (s.resenderRouting === "stale" || s.resenderRouting === "both") {
      await callCommit("b1", "w2-b1-stale", b1Baton, "stale", false);
    }
  } else {
    // 単一の続き b1 の COMMIT 応答を失い、移動の前後/最中に同じ baton を再送する形。
    // before_w1 で stale 再送を試すときは、w1 を新しい範囲表で通らせて w2 を古い catQ に当てる。
    const w1Routing: "fresh" | "stale" = s.timing === "before_w1" && s.resenderRouting === "stale" ? "fresh" : "stale";

    if (s.timing === "before_w1") {
      if (s.slowPullMs > 0) enableSlowPull();
      await execMove(1);
      disableSlowPull();
      await c.settle();
    }

    if (s.concurrentResend) {
      // w1 と w2 が移動の最中に同時に走るとき (間に w1 の完了を待たない)。
      const w2Routing: "fresh" | "stale" = s.resenderRouting === "stale" ? "stale" : "fresh";
      const tasks: Promise<unknown>[] = [
        callCommit("b1", "w1-b1", b1Baton, w1Routing, false),
        c.sleep(1).then(() => callCommit("b1", `w2-b1-${w2Routing}`, b1Baton, w2Routing, false)),
      ];
      if (s.timing === "during_w1") tasks.push(c.sleep(1).then(() => execMove(1)));
      await Promise.all(tasks);
      if (s.movePlan === "two_moves") await execMove(2);
      await c.settle();
      // 移動後に落ち着いた状態で追加の再送 (stale / fresh の両方を確かめる場合) も試す。
      if (s.resenderRouting === "both") {
        await callCommit("b1", "w2-b1-fresh-settled", b1Baton, "fresh", false);
        await callCommit("b1", "w2-b1-stale-settled", b1Baton, "stale", false);
      }
    } else {
      if (s.timing === "during_w1") {
        if (s.slowPullMs > 0) {
          enableSlowPull();
          // 長引く移動の最中に COMMIT を入れ、5 秒の期限 (StatementBusy) を踏ませてから移動後の再送を見る。
          const mp = execMove(1);
          const w1p = c.sleep(2).then(() => callCommit("b1", "w1-b1", b1Baton, w1Routing, true));
          await Promise.all([mp, w1p]);
        } else {
          // w1 が catQ へ COMMIT を送りつつ、1 ms 後に移動が始まる。
          const w1p = callCommit("b1", "w1-b1", b1Baton, w1Routing, false);
          const mp = c.sleep(1).then(() => execMove(1));
          await Promise.all([w1p, mp]);
        }
        disableSlowPull();
        await c.settle();
      } else {
        await callCommit("b1", "w1-b1", b1Baton, w1Routing, false);
        await c.settle();
        if (s.timing === "between_w1_w2") {
          if (s.slowPullMs > 0) enableSlowPull();
          await execMove(1);
          disableSlowPull();
          await c.settle();
        }
      }

      if (s.movePlan === "two_moves") {
        await execMove(2);
        await c.settle();
      }

      if (s.resenderRouting === "fresh" || s.resenderRouting === "both") {
        await callCommit("b1", "w2-b1-fresh", b1Baton, "fresh", false);
      }
      if (s.resenderRouting === "stale" || s.resenderRouting === "both") {
        await callCommit("b1", "w2-b1-stale", b1Baton, "stale", false);
      }
    }
  }

  const quiescent = await quiescentProblems(c);
  const fetched = (await admin.query(`SELECT id, v FROM t WHERE id IN (${x1}, ${x2})`)).rows as { id: number; v: number }[];
  const v1 = fetched.find((r) => Number(r.id) === x1)?.v ?? null;
  const v2 = fetched.find((r) => Number(r.id) === x2)?.v ?? null;

  return {
    script: s,
    attempts,
    movesCompleted,
    rows: { x1, x2, v1: v1 === null ? null : Number(v1), v2: v2 === null ? null : Number(v2) },
    expected: {
      v1Init: x1 * 10,
      v2Init: x2 * 10,
      d1: s.txShape === "optimistic" ? d1 : 0, // mixed_pessimistic は x1 のみ書く
      d2,
    },
    quiescent,
  };
}

export function checkResendRun(run: ResendRun): ResendFinding[] {
  const findings: ResendFinding[] = [];
  const add = (kind: string, detail: string) => findings.push({ kind, detail });
  const { script: s, attempts, rows, expected, quiescent } = run;

  for (const q of quiescent) add("quiescent", q);

  // noRouteFailure: unexpected エラーが出ないこと。
  for (const a of attempts) {
    if (a.kind === "unexpected") add("unexpected error", `${a.label} (${a.continuation}, ${a.routing}): ${a.message}`);
  }

  // noWrongBusy: 長引く移動がなければ StatementBusy が出ないこと。
  if (s.slowPullMs === 0) {
    for (const a of attempts) {
      if (a.kind === "busy") add("busy without slow move", `${a.label}: ${a.message}`);
    }
  }

  // 最終行の識別 (writeOnce / torn / atomicity)。
  const d1OnX1 = 11;
  const d1OnX2 = expected.d1;
  const x1Tag = classifyRow(rows.v1, expected.v1Init, d1OnX1, s.cont2 ? expected.d2 : null);
  const x2Tag = classifyRow(rows.v2, expected.v2Init, d1OnX2, s.cont2 ? expected.d2 : null);

  if (x1Tag === "corrupt" || x2Tag === "corrupt") {
    add("writeOnce", `corrupt row values x1=${rows.v1} (init ${expected.v1Init}), x2=${rows.v2} (init ${expected.v2Init})`);
  } else if (s.txShape === "optimistic" && x1Tag !== x2Tag) {
    add("writeOnce", `torn transaction state: x1=${x1Tag} (${rows.v1}), x2=${x2Tag} (${rows.v2})`);
  }

  const dbWinner: "none" | "b1" | "b2" | "unknown" =
    x1Tag === "corrupt" || x2Tag === "corrupt" || (s.txShape === "optimistic" && x1Tag !== x2Tag)
      ? "unknown"
      : x1Tag;

  const byCont = (cont: "b1" | "b2") => attempts.filter((a) => a.continuation === cont);
  const b1Attempts = byCont("b1");
  const b2Attempts = byCont("b2");

  // writeOnce (mutual exclusion): 2 つの競合する続きが両方 ok にならないこと。
  if (b1Attempts.some((a) => a.kind === "ok") && b2Attempts.some((a) => a.kind === "ok")) {
    add("writeOnce", "both continuations b1 and b2 returned ok");
  }

  for (const [cont, list] of [["b1", b1Attempts], ["b2", b2Attempts]] as const) {
    if (list.length === 0) continue;
    const oks = list.filter((a) => a.kind === "ok");
    const refusals = list.filter((a) => a.kind === "refusal");
    const busys = list.filter((a) => a.kind === "busy");
    const committedInDb = dbWinner === cont;

    // noLostAck: ok を返したのに DB に残っていない。
    if (oks.length > 0 && dbWinner !== "unknown" && !committedInDb) {
      add("noLostAck", `${cont} returned ok (${oks.map((a) => a.label).join(",")}) but DB reflects ${dbWinner}`);
    }

    // noForeignApply: ok を 1 回も返していないのに DB を変えた (refusal で変わったなら refusalFinal で扱う)。
    if (oks.length === 0 && refusals.length === 0 && committedInDb) {
      add("noForeignApply", `${cont} never returned ok (outcomes: ${list.map((a) => `${a.label}=${a.kind}`).join(",")}) yet committed to DB`);
    }

    // 時系列 (仮想時刻と完了順 seq) で最初の refusal と最初の ok / DB 適用を比較し、refusalFinal と noWrongRefusal を分ける。
    const firstOk = oks[0];
    const firstRefusal = refusals[0];
    const okCompletedBefore = (ref: AttemptRecord) =>
      oks.some((o) => o.endedAt < ref.startedAt || (o.endedAt <= ref.startedAt && o.seq < ref.seq));
    const hasRefusalBeforeCommit = Boolean(firstRefusal && !okCompletedBefore(firstRefusal));

    // refusalFinal: 最初に refusal を返した続きが、その後 (あるいは同時/DB 上で) 確定してはならない。
    if (hasRefusalBeforeCommit && (committedInDb || oks.length > 0)) {
      const tag = run.movesCompleted > 0 ? KNOWN_RESEND_NOT_FINAL : "refusalFinal without move";
      add(
        tag,
        `${cont} returned refusal (${firstRefusal!.label}: ${firstRefusal!.message}) yet ${
          oks.length ? `ok at ${oks.map((o) => o.label).join(",")}` : "applied in DB"
        }`,
      );
    } else if ((oks.length > 0 || committedInDb) && refusals.length > 0) {
      // noWrongRefusal: 確定した続き (ok が返ったか DB に適用された) に非 BUSY の拒否を返してはならない。
      const tag = run.movesCompleted > 0 ? KNOWN_RESEND_WRONG_REFUSAL : "noWrongRefusal without move";
      add(
        tag,
        `${cont} committed (${oks.map((o) => o.label).join(",") || "in DB"}) but refusal at ${refusals.map((r) => `${r.label}:${r.routing}(${r.message})`).join(",")}`,
      );
    }

    // busyNotAfterCommit: 先行する試みが ok で終わって移動も落ち着いた後の再送が busy になってはならない。
    if (firstOk) {
      const busyAfterSettledOk = busys.filter(
        (b) => (b.startedAt > firstOk.endedAt || (b.startedAt >= firstOk.endedAt && b.seq > firstOk.seq)) && !b.moveActiveDuring,
      );
      for (const b of busyAfterSettledOk) {
        add("busyNotAfterCommit", `${cont} got busy (${b.label}: ${b.message}) after ${firstOk.label} already committed at ${firstOk.endedAt}`);
      }
    }
  }

  return findings;
}

function classifyRow(v: number | null, init: number, d1: number, d2: number | null): "none" | "b1" | "b2" | "corrupt" {
  if (v === init) return "none";
  if (d1 !== 0 && v === init + d1) return "b1";
  if (d2 !== null && v === init + d2) return "b2";
  return "corrupt";
}

export async function commitResendSeed(seed: number): Promise<ResendReport> {
  const script = resendScript(seed);
  const run = await runResendScript(script);
  const findings = checkResendRun(run);
  return { run, findings };
}
