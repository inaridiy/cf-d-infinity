// Worker の 1 つの文の 1 回の試みは、範囲表のスナップショットを 1 つ持つ (docs/design-refresh-across-move.md の「3 回目の実装の規則」の
// 不変条件 A。src/client/db.ts の Attempt)。モデル M23f (specs/m23f_statement_snapshot.qnt) と M19 (m19_claim_resplit.qnt) の反例の
// 手順を、本物のシャードのコードで再生する。どの場面も、欠陥のスイッチを入れると誤り、外すと正しく答えるか断ることを確かめる。
//
//   claimAtSend          m23f_red_claim_at_send の soleTargetTest (宛先が 1 つで、区間が宛先にないシャードへ動く)。staleTest の形は
//                        test/wide-read-stale-answer-across-move.test.ts にある。keptAnswerTest (答えを残した宛先から、送り直す宛先へ
//                        区間が動く) は、いまは作れない。Meta が、範囲を持つシャードを子にする移動を断るからである (child-owns)
//   recheckResendsOnly   m23f_red_resend_only の lateFirstSendTest。送り直しのない道で、範囲表を取り替えた後の最初の送信が混ざる
//   keepAnswersOnReplan  m23f_red_keep_answers の mixedTest。計画し直した文が、前の試みの答えを残す
//   keepStaleAnswer      m19_red_mixed_t。T を進めた後に、確かめが見ていない古い T の答えを残す
//   (スイッチなし)       m23f_green の restartTest。確かめが範囲表を取り直して通り、T が進んだ後、送り直しの前の確かめが計画し直す
//   (スイッチなし)       送る前の確かめが試みを捨てた回数は、シャードに断られた回数とは別に数える (最後の節)
//
// モデルのシャードは、受け持ち始めた時刻より前の T の読みと確かめにも答える (前の持ち主に尋ねる)。本物のシャードも、不変条件 B と D
// (2026-11-17) から、そう答える。それまでは、そういう読みと確かめを `read too old` で断っていたので、答えまで再生する場面は、シャードの
// 欠陥のスイッチ servePastMove でモデルのシャードの代わりにしていた。
// T を進める確かめが通らなければ、取引は範囲表を取り替えない (Txn.refreshTo)。モデルの advRefused は、確かめが断られたところで
// 取り替えるが、実装は、分け直した確かめが通ったときにだけ取り替える。通らなかった取引は、前の範囲表のままスナップショットで読み続け、
// 前の範囲表の claim をもう持っていないシャードの `not owner` が、文を計画し直させる (m23f_green_plan の形)。
//
// 同じ取引の別の読みが範囲表を取り替える手 (モデルの otherSwap) は、取引の文を 2 つ並べて流して作る。並べて流す形は、Service Binding の
// 取引 (src/entrypoint.ts の RemoteTx) で起きる。
// 2026-11-18 から、1 つの取引の利用者の文は、受け取った順に 1 つずつ実行する (src/client/db.ts の Turns。docs/design-refresh-across-move.md の
// 「Worker 側の残り (2026-11-17)」の 5)。この試験は、同じ取引の別の文が、文の要求を待つ間に範囲表を取り替える形を作るために、取引の Db に
// 欠陥のスイッチ overlapStatements (並べて実行する、それまでの形) を入れる。確かめる守り (文の試み、送る前の確かめ、T と違う時刻の答えの
// 読み直し) は、文の中で範囲表が取り替わる道 (T を進める確かめが、範囲の移動で断られて範囲表を取り直し、それで通る道。不変条件 B と D の
// 後で開く) のために、いまも要る。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db, routingStats, type ClientFaults } from "../src/client/db";
import { keyString } from "../src/keys";
import { REGION_TOKENS, SUBSLOTS, tokenOf, type Interval } from "../src/routing";
import type { ExecReq, Faults } from "../src/types";
import { allTilingProblems, SimCluster, type Rpc } from "./sim";

const ROWS = 40;
const key = (id: number) => keyString([BigInt(id)]);
const ids = Array.from({ length: ROWS }, (_v, i) => i + 1);
const token = (id: number) => tokenOf(key(id), key(id));
const HALF = Math.floor(REGION_TOKENS / 2 / SUBSLOTS) * SUBSLOTS;
const QUARTER = Math.floor(REGION_TOKENS / 4 / SUBSLOTS) * SUBSLOTS;
const THREE_QUARTERS = Math.floor((REGION_TOKENS * 3) / 4 / SUBSLOTS) * SUBSLOTS;
const inRange = (x: Interval) => ids.filter((id) => token(id) >= x.start && token(id) < x.end);

/** 表 t (と、要れば u) を作って行を入れる。pad は、行ごとの TEXT の長さである。 */
async function seeded(shards: number, o: { faults?: Faults; u?: boolean; pad?: (id: number) => number } = {}): Promise<SimCluster> {
  const c = new SimCluster({ shards, ...(o.faults ? { faults: o.faults } : {}) });
  const db = new Db(c);
  await db.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL, pad TEXT NOT NULL)");
  // 1 つの文の引数は 100 個までなので、行を分けて入れる。
  for (let at = 0; at < ROWS; at += 20) {
    const part = ids.slice(at, at + 20);
    await db.query(`INSERT INTO t VALUES ${part.map(() => "(?, ?, ?)").join(", ")}`, part.flatMap((i) => [BigInt(i), BigInt(i), "x".repeat(o.pad?.(i) ?? 0)]));
  }
  if (o.u) {
    await db.ddl("CREATE TABLE u(id INTEGER PRIMARY KEY, w INTEGER NOT NULL)");
    await db.query(`INSERT INTO u VALUES ${ids.map((i) => `(${i}, ${i})`).join(", ")}`);
  }
  return c;
}

/** 条件に合う最初の RPC の、要求 (gate) か応答 (reply) を 1 つ止める。 */
function holdFirst(c: SimCluster, on: "gate" | "reply", match: (m: Rpc) => boolean): { holding: boolean; release: () => void } {
  let open!: () => void;
  const held = new Promise<void>((done) => (open = done));
  const state = { holding: false, release: () => open() };
  const prior = c.net[on];
  c.net[on] = (m) => {
    if (!state.holding && match(m)) {
      state.holding = true;
      return held;
    }
    return prior(m);
  };
  return state;
}
const until = async (c: SimCluster, what: string, cond: () => boolean) => {
  for (let i = 0; i < 400 && !cond(); i++) await c.sleep(5);
  expect(cond(), what).toBe(true);
};
/** 範囲を動かし、移動が閉じるのを待つ。 */
async function move(c: SimCluster, from: string, to: string, range: Interval): Promise<void> {
  await c.moveAt(from, to, range, [from, to]);
  for (let i = 0; i < 400 && (await c.moves()).length > 0; i++) await c.sleep(50);
  expect(await c.moves()).toEqual([]);
}
const outcome = <T>(p: Promise<T>) => p.then((x) => x, (e: Error) => `error ${e.message}`);
const clientExec = (m: Rpc, to: string, sql: RegExp) => m.from === "client" && m.to === to && m.method === "exec" && sql.test((m.req as ExecReq).sql);
/** ここで確かめた区間の検査の報告を取り出す。残すと、試験の後の検査 (test/setup.ts) が、この試験を落とす。 */
const tilingProblems = () => allTilingProblems.splice(0);

describe("M23f soleTargetTest: a whole-table read to one shard, sent again after the check that advances T met a moved range", () => {
  // 1. 取引が、後で動く区間の行を読む (PRIOR)。T = T0。
  // 2. 別の接続が、s0 の行を書き換える (write)。
  // 3. 取引の全表の読みを s0 へ送る。s0 は `moved at` と答え、取引は T を進める確かめ (refresh) を送る。確かめは、試験が止めておく。
  // 4. その間に、s0 の上の半分が s1 へ移る (move)。
  // 5. 確かめを通す。s0 は、読んだ行を手放したので断り、取引は範囲表を取り直して、読んだ行の範囲を s1 へ送り直す (advRefused)。
  //    全表の読みを、s0 へ送り直す。
  // written は、2 で書き換える行である。取引が読んだ行 (moved) なら、確かめは通らない (モデルの soleTargetTest そのもの)。s0 に残る行
  // (kept) なら、新しい持ち主が、到着より前からの確かめを前の持ち主に尋ねて答え、確かめが通って T が進む。
  const scenario = async (faults: ClientFaults, written: "moved" | "kept", shard: Faults = {}) => {
    const c = await seeded(1, { faults: shard });
    const stay = inRange({ start: 0, end: HALF });
    const moving = inRange({ start: HALF, end: REGION_TOKENS });
    const tx = await new Db(c, { retries: 0, faults: { ...faults, overlapStatements: true } }).begin();
    await tx.query("SELECT v FROM t WHERE id = ?", [BigInt(moving[0]!)]);
    const T0 = tx.T!;
    await new Db(c).query("UPDATE t SET v = v + 100 WHERE id = ?", [BigInt(written === "moved" ? moving[0]! : stay[0]!)]);
    const refresh = holdFirst(c, "gate", (m) => m.from === "client" && m.method === "refresh");
    const before = { ...routingStats };
    const counted = outcome(tx.query("SELECT count(*) AS n FROM t").then((x) => x.rows[0]));
    await until(c, "the transaction sent a refresh", () => refresh.holding);
    await move(c, "s0", "s1", { start: HALF, end: REGION_TOKENS });
    refresh.release();
    const out = await counted;
    return { out, stay: stay.length, advanced: tx.T! > T0, replanned: routingStats.replanned - before.replanned, rerouted: routingStats.rerouted - before.rerouted };
  };
  it("claimAtSend: after the check passed and swapped the range table, the request sent again claims only what s0 holds now, and the count drops the rows that moved", async () => {
    const r = await scenario({ claimAtSend: true }, "kept");
    expect(r).toMatchObject({ out: { n: r.stay }, advanced: true });
    expect(tilingProblems()).toEqual([expect.stringMatching(/table t, routing at epoch \d+: did not ask s1/)]);
  });
  it("plans the statement again after the check passed and swapped the range table, and counts every row", async () => {
    const r = await scenario({}, "kept");
    expect(r).toMatchObject({ out: { n: ROWS }, advanced: true, replanned: 1 });
  });
  it("keeps the transaction's range table when the check does not pass; the request sent again is refused by s0, and the statement planned again reads the moved range at T0", async () => {
    // 読んだ行が書き換えられていて、新しい持ち主が、到着より前からの確かめを前の持ち主に尋ね、書き換えを見つける。T は進まない。
    // 取引は範囲表を取り替えず、前の範囲表の claim で s0 へ送り直す。s0 は、手放した区間を含む claim を断り、文が計画し直される。
    // 計画し直した文は、動いた範囲を、新しい持ち主で T0 のまま読む (新しい持ち主が、前の持ち主に尋ねる)。
    // (servePastMove は、ここでは使えない。s1 は、s0 での書き換えを自分の記録に持たないので、確かめを誤って通す。前の持ち主に尋ねる
    // 規則が要る理由である。)
    const r = await scenario({}, "moved");
    expect(r.out).toEqual({ n: ROWS });
    expect(r).toMatchObject({ advanced: false, replanned: 0, rerouted: 1 });
  });
});

describe("M23f lateFirstSendTest: a statement's first send to a shard, after another read of the same transaction swapped the range table", () => {
  // 2 つの表を集める文は、表ごとに要求を送る。1 つ目の表の答えが揃ってから、2 つ目の表の最初の要求を送る。
  // 1. 取引が、後で動く区間 (s1 の上の半分) の行を読む。T = T0。
  // 2. 文が、表 t の読みを s0 と s1 へ送る。どちらも答える。s1 の答えは、試験が止めておく。
  // 3. その間に、s1 の上の半分が s2 へ移る。
  // 4. 同じ取引の別の文 (移った行の主キーの読み) を並べて流す。s1 に断られて、取引の範囲表を取り替える (otherSwap)。
  // 5. 止めていた答えを通す。文は、表 u の最初の要求を送る。送り直しは 1 つもない。
  const scenario = async (faults: ClientFaults, shard: Faults = {}) => {
    const c = await seeded(2, { faults: shard, u: true });
    const moving = inRange({ start: THREE_QUARTERS, end: REGION_TOKENS });
    const tx = await new Db(c, { retries: 0, faults: { ...faults, overlapStatements: true } }).begin();
    await tx.query("SELECT v FROM t WHERE id = ?", [BigInt(moving[0]!)]);
    const answer = holdFirst(c, "reply", (m) => clientExec(m, "s1", /FROM "t"/));
    const replanned = routingStats.replanned;
    const joined = outcome(tx.query("SELECT count(*) AS n FROM t JOIN u ON u.w = t.v").then((x) => x.rows[0]));
    await until(c, "s1 answered the scan of t", () => answer.holding);
    // 文は、まだ表 u を読んでいない (表ごとに、順に読む)。
    expect(c.net.log.some((m) => m.from === "client" && m.method === "exec" && /FROM "u"/.test((m.req as ExecReq).sql))).toBe(false);
    await move(c, "s1", "s2", { start: THREE_QUARTERS, end: REGION_TOKENS });
    const other = await outcome(tx.query("SELECT v FROM t WHERE id = ?", [BigInt(moving[1]!)]).then((x) => x.rows[0]));
    answer.release();
    return { out: await joined, other, moved: moving.length, replanned: routingStats.replanned - replanned };
  };
  it("recheckResendsOnly: the scan of the second table claims what the shards hold now, and drops the rows that moved", async () => {
    const r = await scenario({ recheckResendsOnly: true });
    expect(r.out).toEqual({ n: ROWS - r.moved });
    expect(tilingProblems()).toEqual([expect.stringMatching(/table u, routing at epoch \d+: did not ask s2/)]);
  });
  it("plans the statement again before the first send too, and joins every row", async () => {
    const r = await scenario({});
    expect(r.other).toEqual({ v: expect.any(Number) });
    expect(r.out).toEqual({ n: ROWS });
    expect(r.replanned).toBe(1);
  });
  it("on today's shards too: the read of the moved row advances T past the move (the new owner asks the former owner), and the statement joins every row", async () => {
    const r = await scenario({});
    expect(r.out).toEqual({ n: ROWS });
    expect(r.replanned).toBe(1);
  });
});

describe("M23f mixedTest: a statement planned again after one shard answered and another went over its share of the budget", () => {
  // 1. 取引が、s0 に残る行を読む。T = T0。
  // 2. 文 (行を集める全表の読み) を s0 と s1 へ送る。s0 は答える。s1 は、行が大きく、予算の取り分を超える (2 回目の送信が要る)。
  //    s1 の応答は、試験が止めておく。
  // 3. その間に、s0 の上の半分が s2 へ移る (move)。s0 は、動いた行を、移動の前に答えている。
  // 4. 同じ取引の別の文 (移った行の主キーの読み) を並べて流す。s0 に断られて、取引の範囲表を取り替える (otherSwap)。
  // 5. 止めていた応答を通す。s1 への送り直しの前の確かめが、文を計画し直す (restart)。
  const scenario = async (faults: ClientFaults) => {
    // s1 の行だけを大きくする。シャードは、TEXT を 1 文字 2 バイト、ほかの値を 8 バイトと数える。予算は、全部の答えの合計より大きく、
    // s1 の答えは取り分 (シャードの数で割った分) を超える。
    const c = await seeded(2, { pad: (id) => (token(id) >= HALF ? 400 : 0) });
    const stay = inRange({ start: 0, end: QUARTER });
    const moving = inRange({ start: QUARTER, end: HALF });
    const big = inRange({ start: HALF, end: REGION_TOKENS }).length * (400 * 2 + 16);
    const tx = await new Db(c, { retries: 0, faults: { ...faults, overlapStatements: true }, limits: { bytes: big + 2000 } }).begin();
    await tx.query("SELECT v FROM t WHERE id = ?", [BigInt(stay[0]!)]);
    const scan = /^SELECT .*"pad"/;
    const over = holdFirst(c, "reply", (m) => clientExec(m, "s1", scan));
    const replanned = routingStats.replanned;
    const rows = outcome(tx.query("SELECT id, pad FROM t WHERE v > ? ORDER BY id", [0n]).then((x) => x.rows.map((row) => Number(row.id))));
    await until(c, "s1 answered the first round", () => over.holding);
    await move(c, "s0", "s2", { start: QUARTER, end: HALF });
    const other = await outcome(tx.query("SELECT v FROM t WHERE id = ?", [BigInt(moving[0]!)]).then((x) => x.rows[0]));
    over.release();
    const out = await rows;
    const rounds = c.net.log.filter((m) => clientExec(m, "s1", scan)).length;
    return { out, other, moving, rounds, replanned: routingStats.replanned - replanned };
  };
  it("keepAnswersOnReplan: s0's earlier answer and s2's answer both carry the rows that moved", async () => {
    const r = await scenario({ keepAnswersOnReplan: true });
    expect(r.other).toEqual({ v: r.moving[0]! });
    // 動いた行が 2 度届く。集めた行を入れる Worker の SQLite が、主キーの重複で断る (移動がなければ通る文が、移動だけで失敗する)。
    expect(r.out).toBe("error UNIQUE constraint failed: t.id");
    expect(tilingProblems()).toEqual([expect.stringMatching(/table t: the answers come from routing snapshots at epochs/)]);
  });
  it("drops every answer of the earlier attempt and reads each row once", async () => {
    const r = await scenario({});
    expect(r.out).toEqual(ids);
    expect(r.replanned).toBe(1);
    // s1 には、捨てた試みで 1 回、計画し直した試みで 2 回 (取り分を超えて、もう 1 回) 送っている。
    expect(r.rounds).toBe(3);
  });
});

describe("M19 m19_red_mixed_t: an answer at the old T that arrives after the transaction advanced T", () => {
  // 1. 取引が、s0 の行 p を読む。T = T0。
  // 2. 取引の全表の和を、s0 と s1 へ送る。s0 は T0 で答える。その答えと、s1 への要求は、試験が止めておく。
  // 3. 別の接続が、1 つの取引で、s0 の行 a から 10 を引き、s1 の行 b に 10 を足す。和は変わらない。
  // 4. s1 への要求を通す。s1 は `moved at` と答え、取引は、記録した読み (p だけ) が変わっていないことを確かめて、T を進める。
  //    s1 は、進めた T で答える (b は足した後)。
  // 5. 止めていた s0 の答えを通す。T0 の答えで (a は引く前)、確かめは、その範囲を見ていない。
  const scenario = async (faults: ClientFaults) => {
    const c = await seeded(2);
    const [p, a] = inRange({ start: 0, end: HALF }) as [number, number];
    const b = inRange({ start: HALF, end: REGION_TOKENS })[0]!;
    const sum = (ROWS * (ROWS + 1)) / 2;
    const tx = await new Db(c, { retries: 0, faults: { ...faults, overlapStatements: true } }).begin();
    await tx.query("SELECT v FROM t WHERE id = ?", [BigInt(p)]);
    const T0 = tx.T!;
    const answer = holdFirst(c, "reply", (m) => clientExec(m, "s0", /SUM/i));
    const request = holdFirst(c, "gate", (m) => clientExec(m, "s1", /SUM/i));
    const total = outcome(tx.query("SELECT sum(v) AS s FROM t").then((x) => x.rows[0]));
    await until(c, "s0 answered and the request to s1 is held", () => answer.holding && request.holding);
    await new Db(c).transaction(async (w) => {
      await w.query("UPDATE t SET v = v - 10 WHERE id = ?", [BigInt(a)]);
      await w.query("UPDATE t SET v = v + 10 WHERE id = ?", [BigInt(b)]);
    });
    await c.settle();
    request.release();
    await until(c, "the transaction advanced T", () => tx.T! > T0);
    answer.release();
    return { out: await total, sum };
  };
  it("keepStaleAnswer: the sum mixes s0 before the transfer with s1 after it", async () => {
    const r = await scenario({ keepStaleAnswer: true });
    expect(r.out).toEqual({ s: r.sum + 10 });
  });
  it("reads the stale answer again at the advanced T", async () => {
    const r = await scenario({});
    expect(r.out).toEqual({ s: r.sum });
  });
});

describe("M23f restartTest: the check that advances T swaps the range table and passes", () => {
  // 1. 取引が、後で動く区間 (s0 の上の半分) の行を読む。T = T0。
  // 2. 取引の全表の読みを s0 と s1 へ送る。s0 は答える。s1 への要求は、試験が止めておく。
  // 3. 別の接続が、s1 の行を書き換える。s1 への要求を通すと、s1 は `moved at` と答え、取引は T を進める確かめを送る。確かめも止めておく。
  // 4. その間に、s0 の上の半分が s2 へ移る。
  // 5. 確かめを通す。s0 は断り、取引は範囲表を取り直して、分け直した範囲を s0 と s2 へ送る (advRefused)。誰も書いていないので通り、
  //    T が進む (advEnd)。s1 への送り直しの前の確かめが、文を計画し直す。s0 の答えは捨てる。
  const scenario = async (faults: ClientFaults) => {
    const c = await seeded(2, {});
    const moving = inRange({ start: QUARTER, end: HALF });
    const onS1 = inRange({ start: HALF, end: REGION_TOKENS });
    const tx = await new Db(c, { retries: 0, faults: { ...faults, overlapStatements: true } }).begin();
    await tx.query("SELECT v FROM t WHERE id = ?", [BigInt(moving[0]!)]);
    const T0 = tx.T!;
    const request = holdFirst(c, "gate", (m) => clientExec(m, "s1", /COUNT/i));
    const counted = outcome(tx.query("SELECT count(*) AS n FROM t").then((x) => x.rows[0]));
    await until(c, "the request to s1 is held", () => request.holding);
    await new Db(c).query("UPDATE t SET v = v + 100 WHERE id = ?", [BigInt(onS1[0]!)]);
    const refresh = holdFirst(c, "gate", (m) => m.from === "client" && m.method === "refresh");
    const replanned = routingStats.replanned;
    const rehomed = routingStats.rehomed;
    request.release();
    await until(c, "the transaction sent a refresh", () => refresh.holding);
    await move(c, "s0", "s2", { start: QUARTER, end: HALF });
    refresh.release();
    const out = await counted;
    return { out, advanced: tx.T! > T0, replanned: routingStats.replanned - replanned, rehomed: routingStats.rehomed - rehomed };
  };
  it("advances T across the swap, plans the statement again and counts every row", async () => {
    const r = await scenario({});
    expect(r.out).toEqual({ n: ROWS });
    expect(r).toMatchObject({ advanced: true, replanned: 1 });
    // 分け直したのは、最初に読んだ行と、s0 の全表の答えの範囲である。
    expect(r.rehomed).toBe(2);
  });
  it("noRehome: the check goes to the shard that read, which refuses it; T stays, and the statement answers at its snapshot from the old range table", async () => {
    const r = await scenario({ noRehome: true });
    expect(r.out).toEqual({ n: ROWS });
    expect(r).toMatchObject({ advanced: false, rehomed: 0 });
  });
});

describe("a span recorded while the re-split check that advances T is in flight", () => {
  // 1. 取引が、後で動く区間の行を読む。T = T0。別の接続が、s0 に残る行を書き換える。
  // 2. 取引の全表の読みを s0 へ送る。s0 は `moved at` と答え、取引は T を進める確かめを送る。確かめは、試験が止めておく。
  // 3. その間に、s0 の上の半分が s1 へ移る。確かめを通すと、s0 は断り、取引は範囲表を取り直して、分け直した確かめを s1 へ送る。
  //    その確かめも、試験が止めておく。
  // 4. 分け直した確かめを待つ間に、同じ取引の別の文が、s0 に残る行を書く (悲観の取引。行ロックを取り、読んだ範囲を F から記録する。
  //    古い T の答えの読み直しを通らない)。
  // 5. 確かめを通す。確かめが通り、取引は範囲表を取り替える。4 で記録した範囲は、取引の記録に残っていなければならない。確かめに
  //    送った範囲 (4 より前のもの) で記録を置き換えると、4 の範囲が、確定の検証から漏れる。
  it("stays in the transaction's record after the check passes and the range table is swapped", async () => {
    const c = await seeded(1, {});
    const stay = inRange({ start: 0, end: HALF });
    const moving = inRange({ start: HALF, end: REGION_TOKENS });
    const tx = await new Db(c, { retries: 0, faults: { overlapStatements: true } }).begin();
    tx.pessimistic = true;
    await tx.query("SELECT v FROM t WHERE id = ?", [BigInt(moving[0]!)]);
    const T0 = tx.T!;
    await new Db(c).query("UPDATE t SET v = v + 100 WHERE id = ?", [BigInt(stay[0]!)]);
    const first = holdFirst(c, "gate", (m) => m.from === "client" && m.to === "s0" && m.method === "refresh");
    const second = holdFirst(c, "gate", (m) => m.from === "client" && m.to === "s1" && m.method === "refresh");
    const counted = outcome(tx.query("SELECT count(*) AS n FROM t").then((x) => x.rows[0]));
    await until(c, "the transaction sent a refresh to s0", () => first.holding);
    await move(c, "s0", "s1", { start: HALF, end: REGION_TOKENS });
    first.release();
    await until(c, "the transaction sent the re-split refresh to s1", () => second.holding);
    await tx.query("UPDATE t SET v = v + 1 WHERE id = ?", [BigInt(stay[2]!)]);
    second.release();
    expect(await counted).toEqual({ n: ROWS });
    expect(tx.T!).toBeGreaterThan(T0);
    const recorded = tx.dump().spans.flatMap(([, list]) => list);
    expect(recorded.filter((s) => s.kind === "pk" && s.pk === key(stay[2]!) && s.since !== undefined).length).toBeGreaterThan(0);
    await tx.unlockAll();
  });
});

describe("a statement dropped by the check before a send more often than a shard may refuse it", () => {
  // 試みを捨てた回数は、シャードに断られてよい回数 (REROUTES、3 回) とは別に数える (REPLANS)。同じ上限で数えると、捨てた試みの分だけ、
  // 文が早く失敗する。
  // 取引の INSERT が、値の副問い合わせ (全表を数える。行を集めて数える) を、計画の途中で読む。その読みの、s0 への要求を止め、s0 の範囲の半分を新しい
  // シャードへ動かしてから届ける。読みは断られ、範囲表を取り替えて読み直す (副問い合わせの読みは、それ自身が 1 つの文である)。
  // その後の INSERT の送信は、試みのスナップショットが古いので、送る前の確かめが試みを捨てる。これを 4 回くり返す。
  // 動いた行は誰も書かない。新しい持ち主は、到着より前の T の読みに、前の持ち主に尋ねて答える。
  it("is planned again each time and inserts the count of every row", async () => {
    const c = await seeded(1, { u: true });
    let moves = 0;
    let moving = false;
    const before = { ...routingStats };
    const prior = c.net.gate;
    c.net.gate = async (m) => {
      // k 回目の移動は、文が k - 1 回計画し直された後の、最初の読みで起こす。
      if (!moving && moves < 4 && routingStats.replanned - before.replanned === moves && clientExec(m, "s0", /FROM "t"/)) {
        moving = true;
        moves++;
        expect(await split(c, "s0", `s${moves}`)).not.toBeNull();
        moving = false;
      }
      return prior(m);
    };
    const tx = await new Db(c, { retries: 0, faults: { overlapStatements: true } }).begin();
    const inserted = await outcome(tx.query("INSERT INTO u(id, w) VALUES (?, (SELECT count(*) FROM t))", [1000n]).then((r) => r.changes));
    expect({ inserted, moves, replanned: routingStats.replanned - before.replanned }).toEqual({ inserted: 1, moves: 4, replanned: 4 });
    expect((await tx.query("SELECT w FROM u WHERE id = ?", [1000n])).rows).toEqual([{ w: ROWS }]);
    expect(await outcome(tx.commit().then(() => "ok"))).toBe("ok");
    expect((await new Db(c).query("SELECT w FROM u WHERE id = ?", [1000n])).rows).toEqual([{ w: ROWS }]);
  });
});
