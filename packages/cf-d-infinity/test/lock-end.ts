// 生成器 19: 取引の終わりと、範囲の移動 (docs/design-refresh-across-move.md の「取引の終わりと、運んだロック」、不変条件 F の終わりの側、
// モデル specs/m23r_lock_end.qnt)。
//
// elle-sim と history は、問題 69、75、76 を見つけたが、当たるのは、reference-full の重い実行の、少しの seed である。生成器 8
// (test/lock-across-split.ts) の台本には、prepare と確定の適用の間の移動も、失敗した COMMIT の後の移動もない。ここでは、取引の終わり
// (確定の適用、中止の abort、unlock) と、範囲の移動 (pull の応答、渡した側の再起動) の順を、形ごとに決め、ほかを seed の乱数で振る
// (網の遅れ、シャードの時計のずれ、行、手の間の待ち、終わりの前後の 2 回目の移動)。形は seed を形の数で割った余りで決まる。
//
// 形 (L は悲観の取引。X は s0 の行で、X の範囲が s2 へ動く)。
//   commit           L は X をロックして読み、s1 の行を書いて確定する。s0 への finalize より先に、X の範囲が動く (問題 69)
//   commitEarly      同じ。pull の応答が飛んでいる間に、finalize が s0 に届く
//   commitRestart    同じ。移動の後、finalize の前に、s0 が再起動する
//   commitDrop       同じ。s0 から s2 への終わりの転送が、1 回失われる。anchor の再駆動が、finalize を送り直す
//   conflictMove     L は X を書く。COMMIT は確かめの競合で失敗する。unlock の後、遅れた abort の前に、X の範囲が動く (問題 75)
//   conflictRestart  同じ。unlock の後、遅れた abort の前に、s0 が再起動する (問題 76)
//   conflictAbort    同じ。X の範囲が動き、abort が運んだ先で与え直した後で、unlock が届く
//   retry            L は X と X2 をロックして読む。X2 の範囲が動き、COMMIT の最初の試みが範囲の移動で中止される。やり直しの前に、別の
//                    接続が X を書こうとする
//
// 確かめること (どの形でも)。
//   1. 終わった取引の行ロックは、どのシャードにも残らない (test/lock-leaks.ts の判定。例外と決めてある形のほかは、伏せない)。
//   2. 終わった後の、別の接続の X への書き込みは、待たない。
//   3. COMMIT の答えは、形で決まる (確定か、確かめの競合)。retry の形では、やり直す取引が X のロックを持ち続け、別の接続の書き込みは、
//      分割しない置き場所と同じに、COMMIT まで待つ。
// 欠陥のスイッチごとに、当たる形が決まっている (test/lock-end.test.ts の表)。
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { keyString } from "../src/keys";
import { ownerOf, regionsOf, SUBSLOTS, tokenOf } from "../src/routing";
import type { Faults } from "../src/types";
import { DOCUMENTED, unmaskedLeaks, watchLockLeaks, type LeakReport } from "./lock-leaks";
import { prng, SimCluster, type Rpc } from "./sim";

export const END_SHAPES = ["commit", "commitEarly", "commitRestart", "commitDrop", "conflictMove", "conflictRestart", "conflictAbort", "retry"] as const;
export type EndShape = (typeof END_SHAPES)[number];
export const endShapeOf = (seed: number): EndShape => END_SHAPES[seed % END_SHAPES.length]!;

export interface EndRun {
  seed: number;
  shape: EndShape;
  /** 終わりの前に、X の範囲が、運んだ先からさらに動いた (鎖)。 */
  chained: boolean;
  commit: string;
  problems: string[];
  leaks: LeakReport;
  fingerprint: string;
}

const ROWS = 60;
const key = (id: number) => keyString([BigInt(id)]);
const token = (id: number) => tokenOf(key(id), key(id));
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message.replace(/:.*/s, ""));

/** 条件に合う要求 (gate) か応答 (reply) を、放すまで止める。重ねて掛けられる。 */
function holds(c: SimCluster) {
  const gates: ((m: Rpc) => Promise<void> | undefined)[] = [];
  const replies: ((m: Rpc) => Promise<void> | undefined)[] = [];
  c.net.gate = (m) => {
    for (const g of gates) {
      const p = g(m);
      if (p) return p;
    }
    return undefined;
  };
  c.net.reply = (m) => {
    for (const g of replies) {
      const p = g(m);
      if (p) return p;
    }
    return undefined;
  };
  const hold = (list: typeof gates, pred: (m: Rpc) => boolean) => {
    let release!: () => void;
    const held = new Promise<void>((r) => (release = r));
    const h = { caught: false, open: false, release: () => ((h.open = true), release()) };
    list.push((m) => {
      if (h.open || !pred(m)) return undefined;
      h.caught = true;
      return held;
    });
    return h;
  };
  return {
    gate: (pred: (m: Rpc) => boolean) => hold(gates, pred),
    reply: (pred: (m: Rpc) => boolean) => hold(replies, pred),
    /** 条件に合う要求を、ms だけ遅らせる。 */
    delay: (pred: (m: Rpc) => boolean, ms: number) => void gates.push((m) => (pred(m) ? c.sleep(ms) : undefined)),
  };
}

export async function runLockEnd(seed: number, faults?: Faults): Promise<EndRun> {
  const shape = endShapeOf(seed);
  const rnd = prng(seed * 7919 + 11);
  const skew = new Map<string, number>();
  const c = new SimCluster({
    shards: 2,
    ...(faults ? { faults } : {}),
    skewMs: (id) => {
      if (!skew.has(id)) skew.set(id, Math.floor(rnd() * 20));
      return skew.get(id)!;
    },
  });
  c.net.jitter = () => (rnd() < 0.5 ? 0 : rnd() * 3);
  const watch = watchLockLeaks(c);
  const h = holds(c);
  const problems: string[] = [];
  const pause = () => c.sleep(Math.floor(rnd() * 20));
  const until = async (what: string, seen: () => boolean) => {
    for (let k = 0; k < 600 && !seen(); k++) await c.sleep(1);
    if (!seen()) throw new Error(`generator 19, seed ${seed} (${shape}): ${what} never happened`);
  };

  const db = new Db(c);
  await db.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO a VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
  await c.settle();
  const { routing } = await c.catalog();
  const on = (shard: string) => Array.from({ length: ROWS }, (_v, i) => i + 1).filter((id) => ownerOf(routing, key(id)) === shard).sort((a, b) => token(a) - token(b));
  const s0 = on("s0");
  const s1 = on("s1");
  const region = regionsOf(routing, "s0")[0]!;
  // X は、s0 の区間の上半分の行 (retry の形では下半分。上半分の X2 の範囲が動く)。動かす範囲は、X (X2) の slot の境目から、区間の終わりまで。
  const mid = Math.floor((region.start + region.end) / 2 / SUBSLOTS) * SUBSLOTS;
  const upper = s0.filter((id) => token(id) >= mid);
  const lower = s0.filter((id) => token(id) < mid);
  const pick = <T>(list: T[]): T => list[Math.floor(rnd() * list.length)]!;
  const X = shape === "retry" ? pick(lower) : pick(upper);
  const X2 = pick(upper);
  const moved = shape === "retry" ? X2 : X;
  const range = { start: shape === "retry" ? mid : Math.floor(token(moved) / SUBSLOTS) * SUBSLOTS, end: region.end };
  const others = [...s1].sort(() => rnd() - 0.5);
  const [R, R2, Y] = others as [number, number, number];
  /** X の範囲を、いまの持ち主から、新しいシャードへ動かす。最初は s0 から s2 へ。2 回目は、s2 から s3 へ (鎖)。 */
  let owner = "s0";
  let next = 2;
  const move = async () => {
    const to = `s${next++}`;
    await split(c, owner, to, { range });
    owner = to;
  };
  let chained = false;
  const maybeChain = async () => {
    if (rnd() >= 0.4) return;
    await pause();
    await move();
    chained = true;
  };

  const L = new Db(c, { retries: 0 });
  let commit = "";
  const committed = shape.startsWith("commit");
  if (committed) {
    await L.query("BEGIN IMMEDIATE");
    for (const id of [X, R, R2]) await L.query("SELECT v FROM a WHERE id = ?", [id]);
    await L.query("UPDATE a SET v = v + 1 WHERE id = ?", [Y]);
    await pause();
    const finalize = h.gate((m) => m.method === "finalize" && m.to === "s0");
    let dropped = 0;
    if (shape === "commitDrop") c.net.drop = (m) => m.method === "unlock" && m.from === "s0" && m.to === "s2" && dropped++ === 0;
    commit = await outcome(L.query("COMMIT"));
    await pause();
    if (shape === "commitEarly") {
      const pull = h.reply((m) => m.method === "pull" && m.to === "s0");
      const moving = move();
      await until("the held answer of the pull", () => pull.caught);
      finalize.release();
      await c.sleep(30 + Math.floor(rnd() * 30));
      pull.release();
      await moving;
    } else {
      await move();
      // 鎖にするのは、転送を落とさない形だけ (落とす転送は、s0 から s2 へのものと決めてある)。
      if (shape !== "commitDrop") await maybeChain();
      if (shape === "commitRestart") {
        await pause();
        c.restart("s0");
      }
      await pause();
      finalize.release();
    }
    await c.sleep(50);
    if (shape === "commitDrop") for (let k = 0; k < 3; k++) await c.fireAlarms();
  } else if (shape === "retry") {
    await L.query("BEGIN IMMEDIATE");
    for (const id of [X, X2]) await L.query("SELECT v FROM a WHERE id = ?", [id]);
    await L.query("UPDATE a SET v = v + 1 WHERE id = ?", [Y]);
    await pause();
    await move();
    let ended = false;
    let wWaitedForCommit = false;
    const w = outcome(new Db(c).query("UPDATE a SET v = v * 10 WHERE id = ?", [X])).then((x) => {
      wWaitedForCommit = ended;
      return x;
    });
    await c.sleep(300 + Math.floor(rnd() * 200));
    // やり直しの COMMIT を少し止めて、中止の abort が先に届くようにする。
    let commits = 0;
    h.delay((m) => m.from === "client" && m.method === "commit" && ++commits > 1, 100 + Math.floor(rnd() * 100));
    commit = await outcome(L.query("COMMIT"));
    ended = true;
    const wOut = await w;
    if (wOut !== "ok") problems.push(`the writer that waited for the transaction failed: ${wOut}`);
    if (!wWaitedForCommit) problems.push(`the writer wrote X while the transaction, whose first COMMIT attempt was aborted by the move, was still open (the lock it took by reading X was lost)`);
  } else {
    await L.query("BEGIN");
    await L.query("UPDATE a SET v = v + 1 WHERE id = ?", [X]);
    for (const id of [R, R2]) await L.query("SELECT v FROM a WHERE id = ?", [id]);
    await L.query("UPDATE a SET v = v + 1 WHERE id = ?", [Y]);
    // 別の接続が、L の読んだ行を書く。L の COMMIT は、確かめで断られる。
    await new Db(c).query("UPDATE a SET v = v + 1000 WHERE id = ?", [R]);
    await pause();
    const abort = h.gate((m) => m.method === "abort" && m.to === "s0");
    if (shape === "conflictAbort") {
      const unlock = h.gate((m) => m.method === "unlock" && m.from === "client" && m.to === "s0");
      const committing = outcome(L.query("COMMIT"));
      await until("the held unlock", () => unlock.caught);
      await move();
      await maybeChain();
      abort.release();
      await c.sleep(30 + Math.floor(rnd() * 30));
      unlock.release();
      commit = await committing;
    } else {
      commit = await outcome(L.query("COMMIT"));
      await pause();
      if (shape === "conflictMove") {
        await move();
        await maybeChain();
      } else c.restart("s0");
      await pause();
      abort.release();
    }
    await c.sleep(50);
  }

  const want = shape.startsWith("conflict") ? "conflict" : "ok";
  if (commit !== want) problems.push(`COMMIT answered ${commit}, expected ${want}`);
  // 終わった後の、別の接続の X への書き込み。
  await c.settle();
  const t0 = c.runtime.now();
  const after = await outcome(new Db(c).query("UPDATE a SET v = v + 7 WHERE id = ?", [X]));
  const waited = c.runtime.now() - t0;
  await c.settle();
  const leaks = watch.finish();
  const excused = leaks.leaks.some((l) => DOCUMENTED.has(l.cls));
  if (after !== "ok") problems.push(`the write to X after the transaction ended failed: ${after}`);
  if (waited > 500 && !excused) problems.push(`the write to X after the transaction ended waited ${waited} ms`);
  for (const l of unmaskedLeaks(leaks)) problems.push(l.message);
  return { seed, shape, chained, commit, problems, leaks, fingerprint: c.fingerprint() };
}
