// 入口の尋ね直しと、文の期限の再生 (docs/design-refresh-across-move.md の「期限と入口の尋ね直し (2026-11-18)」、モデル M23p)。
//
// 規則ごとに、M23p の赤の順序を、決まった順で再生する。直した形で通ることと、欠陥のスイッチを入れると、モデルの破れる性質が実行で破れる
// ことを確かめる (put back の試験は、スイッチの下で破れることを確かめる)。
//   reaskAtOnce             anchor の確定が、尋ね直しを、グループの到着の待ちを通らずに繰り返す (m23p_reask_red_anchor、
//                           m23p_enter_red_reask_at_once の boundedReasks)。DROP の前の確かめ (unchangedStep) も同じ形である。
//   reaskConflict           尋ね直しの上限 (REASKS) を超えた要求を、競合で断る (m23p_reask_red_conflict の noRouteFailure)。
//   noShardDeadline         受け取り中の子が、文を期限より長く待たせる (m23p_wait_impl の endsByDeadline)。
//   workerCutsWait          Worker が期限で待ちを捨て、SQLITE_BUSY と答えた文の書き込みと COMMIT が、後で効く (m23p_auto_red_cut、
//                           m23p_commit_red_cut の busyNoEffect)。
//   innerCommitOwnDeadline  複数のシャードに書く autocommit の文の中の確定が、自分の期限を持つ (m23p_auto2_red_fresh_deadline の
//                           retriesInDeadline)。
// enterRefusesUnarrived (入口の `group not arrived` の競合。m23p_enter_today_read) の再生は、test/ask-across-move-and-back-while-receiving.test.ts
// にある。ここでは、anchor の形 (m23p_reask_today の COMMIT) も確かめる。
//
// 舞台は、初めのシャードが s0 と s1 の、表 t(id, v) に 40 行を入れたクラスタである。s0 の範囲の全体を、s2 との間で動かす。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db, STATEMENT_DEADLINE_MS, type ClientFaults } from "../src/client/db";
import { rowSpan } from "../src/client/spans";
import { keyString } from "../src/keys";
import { ownerOf, type Interval } from "../src/routing";
import type { Faults } from "../src/types";
import { SimCluster, type Rpc } from "./sim";

const ROWS = 40;
const ids = Array.from({ length: ROWS }, (_v, i) => i + 1);
const key = (id: number) => keyString([BigInt(id)]);
const outcome = <T>(p: Promise<T>) => p.then((v) => ({ ok: v }), (e: Error) => ({ err: e.message }));
const BUSY = /^conflict: busy: .* kept moving for 5 seconds/;

async function seeded(o: { faults?: Faults; clientFaults?: ClientFaults } = {}) {
  const c = new SimCluster({ shards: 2, faults: o.faults, clientFaults: o.clientFaults });
  const db = new Db(c);
  await db.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO t VALUES ${ids.map((i) => `(${i}, ${i})`).join(", ")}`);
  const { routing } = await c.catalog();
  const r = routing.ranges.find((x) => x.shard === "s0")!;
  const whole: Interval = { start: r.start, end: r.end };
  const onS0 = ids.filter((id) => ownerOf(routing, key(id)) === "s0");
  const onS1 = ids.filter((id) => ownerOf(routing, key(id)) === "s1");
  return { c, whole, onS0, onS1 };
}

async function move(c: SimCluster, from: string, to: string, range: Interval): Promise<void> {
  expect(await outcome(split(c, from, to, { range }).then(() => "moved"))).toEqual({ ok: "moved" });
  for (let i = 0; i < 400 && (await c.moves()).length > 0; i++) await c.sleep(20);
  expect(await c.moves()).toEqual([]);
}

/** 網の口 (gate は要求、reply は応答) で、match に当たるメッセージを、release まで止める。 */
function hold(c: SimCluster, on: "gate" | "reply", match: (m: Rpc) => boolean): { held: () => number; release: () => void } {
  let open!: () => void;
  const gate = new Promise<void>((done) => (open = done));
  let held = 0;
  let released = false;
  const prior = c.net[on];
  c.net[on] = (m: Rpc) => {
    if (!released && match(m)) {
      held++;
      return gate;
    }
    return prior(m);
  };
  return { held: () => held, release: () => ((released = true), open()) };
}

async function until(c: SimCluster, what: string, cond: () => boolean): Promise<void> {
  for (let i = 0; i < 400 && !cond(); i++) await c.sleep(5);
  expect(cond(), what).toBe(true);
}

/** 移動 s0 → s2 を始め、s2 の pull を止めて、受け取り中のままにする。 */
async function receiving(c: SimCluster, whole: Interval) {
  const pulls = hold(c, "gate", (m) => m.method === "pull" && m.from === "s2");
  const moving = split(c, "s0", "s2", { range: whole });
  void moving.catch(() => undefined);
  await until(c, "s2 is receiving the range", () => pulls.held() > 0);
  return {
    release: async () => {
      pulls.release();
      await moving.catch(() => undefined);
      for (let i = 0; i < 400 && (await c.moves()).length > 0; i++) await c.sleep(20);
    },
  };
}

/** 文 p が答えるか失敗した時刻 (仮想の時刻、ms)。まだなら null。 */
function settled(c: SimCluster, p: Promise<unknown>): () => number | null {
  let at: number | null = null;
  void p.then(() => (at = c.time), () => (at = c.time));
  return () => at;
}

// ---- 規則 6 の 2: 尋ね直しを受けた anchor は、グループの到着の待ちからやり直す (reaskAtOnce) ----
//
// m23p_reask_red_anchor の順序。取引 X は、s0 の行を 2 つ読み、s1 の行を書く。読んだ範囲は s2 へ動き、COMMIT の anchor は、読んだ範囲を
// 受け持つ s2 になる (確かめる範囲の多い参加者)。s2 は、確定の検証の窓が受け持ち始める前から始まるので、前の持ち主 s0 に尋ねる。その答えを
// 止めている間に、範囲を s0 へ戻し、また s2 へ動かし始める (s2 の pull を止める)。答えを放すと、s2 の入口は、戻る移動のまだ届いていない
// グループに当たる。
async function anchorScenario(faults?: Faults) {
  const s = await seeded({ faults });
  const [a, b] = s.onS0;
  const [B] = s.onS1;
  const x = await new Db(s.c, { retries: 0 }).begin();
  await x.query("SELECT v FROM t WHERE id = ?", [BigInt(a!)]);
  await x.query("SELECT v FROM t WHERE id = ?", [BigInt(b!)]);
  await x.query("UPDATE t SET v = ? WHERE id = ?", [-1n, BigInt(B!)]);
  await s.c.sleep(20);
  await move(s.c, "s0", "s2", s.whole);
  // anchor の s2 の、COMMIT への答え (Worker の最初の COMMIT は、取引の古い範囲表の s0 へ送られ、not owner で断られる)。
  const answers: string[] = [];
  const prior = s.c.net.answered;
  s.c.net.answered = (m, out) => {
    if (m.from === "client" && m.method === "commit" && m.to === "s2") answers.push((out as { ok: boolean; reason?: string }).reason ?? "ok");
    prior(m, out);
  };
  const answer = hold(s.c, "reply", (m) => m.method === "history" && m.from === "s2" && m.to === "s0");
  const result = outcome(x.commit());
  await until(s.c, "s2 asked s0 as the anchor", () => answer.held() > 0);
  await move(s.c, "s2", "s0", s.whole);
  const pulls = hold(s.c, "gate", (m) => m.method === "pull" && m.from === "s2");
  const back = split(s.c, "s0", "s2", { range: s.whole });
  void back.catch(() => undefined);
  await until(s.c, "s2 is receiving the range again", () => pulls.held() > 0);
  answer.release();
  // 直した anchor は、グループの到着を待つ。止めた pull を、結果を待たずに放す。
  await Promise.race([result, s.c.sleep(50)]);
  pulls.release();
  const r = await result;
  await back.catch(() => undefined);
  const v = (await new Db(s.c).query("SELECT v FROM t WHERE id = ?", [BigInt(B!)])).rows[0]?.v;
  return { r, answers, v };
}

describe("the anchor of a COMMIT whose ask outlasts a move away and a move back that is still being received (M23p, NA)", () => {
  it("waits for the group to arrive, asks again, and commits in one attempt", async () => {
    const { r, answers, v } = await anchorScenario();
    expect(r).toEqual({ ok: undefined });
    expect(v).toBe(-1);
    expect(answers).toEqual(["ok"]);
  });
  it("put back reaskAtOnce: the anchor asks again without waiting, uses REASKS up in three moves, and refuses the attempt (m23p_reask_red_anchor)", async () => {
    const { r, answers } = await anchorScenario({ reaskAtOnce: true });
    // 断りは移動の断りなので、Worker はやり直して確定する。最初の試みは、移動 3 回で、尋ね直しの上限を超えた。
    expect(r).toEqual({ ok: undefined });
    expect(answers[0]).toMatch(/^migrating: a range kept moving away and back/);
  });
  it("put back reaskAtOnce with reaskConflict: the COMMIT fails with a conflict caused only by the moves", async () => {
    const { r } = await anchorScenario({ reaskAtOnce: true, reaskConflict: true });
    expect(r).toEqual({ err: expect.stringMatching(/a range kept moving away and back/) });
  });
  it("put back enterRefusesUnarrived: the anchor refuses with group not arrived (m23p_reask_today, the COMMIT)", async () => {
    const { r } = await anchorScenario({ enterRefusesUnarrived: true });
    expect(r).toEqual({ err: expect.stringMatching(/group not arrived/) });
  });
});

// ---- 同じ規則の、DROP の前の確かめ (unchangedStep) ----
//
// DROP の前の確かめは、表定義の遷移が開いている間に送られ、Meta は、その間、移動を始めない (下の最後の試験)。だから、この形は、Worker から
// は作れない。シャードの入口を直に呼んで、anchor と同じ順序を再生する (test/check-below-arrival.test.ts と同じ使い方)。
async function guardScenario(faults?: Faults) {
  const s = await seeded({ faults });
  const [K] = s.onS0;
  const T0 = await s.c.shard("s0").now({});
  s.c.time += 10;
  await move(s.c, "s0", "s2", s.whole);
  const answer = hold(s.c, "reply", (m) => m.method === "history" && m.from === "s2" && m.to === "s0");
  const res = outcome(s.c.shard("s2").unchanged({ spans: [rowSpan("t", key(K!), key(K!))], from: T0 }));
  await until(s.c, "s2 asked s0 for the check", () => answer.held() > 0);
  await move(s.c, "s2", "s0", s.whole);
  const pulls = hold(s.c, "gate", (m) => m.method === "pull" && m.from === "s2");
  const back = split(s.c, "s0", "s2", { range: s.whole });
  void back.catch(() => undefined);
  await until(s.c, "s2 is receiving the range again", () => pulls.held() > 0);
  answer.release();
  await Promise.race([res, s.c.sleep(50)]);
  pulls.release();
  await back.catch(() => undefined);
  return res;
}

describe("the check before a DROP whose ask outlasts a move away and a move back (M23p, NA; called directly)", () => {
  it("waits for the group to arrive, asks again, and answers unchanged", async () => {
    expect(await guardScenario()).toEqual({ ok: { ok: true } });
  });
  it("put back reaskAtOnce: the check asks again without waiting and refuses after REASKS", async () => {
    expect(await guardScenario({ reaskAtOnce: true })).toEqual({ ok: { ok: false, reason: expect.stringMatching(/^migrating: a range kept moving away and back/) } });
  });
  it("Meta starts no move while the DROP's schema transition is open, so a Worker cannot reach this shape", async () => {
    const s = await seeded();
    const db = new Db(s.c, { retries: 0 });
    await db.query("BEGIN");
    await db.query("SELECT count(*) FROM t");
    await db.query("CREATE TABLE u(id INTEGER PRIMARY KEY)");
    const guard = hold(s.c, "gate", (m) => m.method === "unchanged");
    const dropping = outcome(db.query("DROP TABLE t"));
    await until(s.c, "the DROP sent its check", () => guard.held() > 0);
    expect(await outcome(split(s.c, "s0", "s2", { range: s.whole }))).toEqual({ err: expect.stringMatching(/schema busy/) });
    guard.release();
    await dropping;
    await db.query("ROLLBACK").catch(() => undefined);
  });
});

// ---- 規則 6 の 3: 尋ね直しの上限を超えたら、移動の断りで答える (reaskConflict) ----
//
// m23p_reask_red_conflict の順序。取引 X が T を決めた後、s0 の範囲が s2 へ動く。X が、動いた行を読む。s2 は、T が受け持ち始める前なので、
// 前の持ち主に尋ねる。尋ねを止めるたびに、範囲を s0 へ動かして s2 へ戻す (受け取り終えるまで)。答えを放すと、入口が、受け取りの記録が
// 替わったとして尋ね直させる。尋ねを 10 回止める。尋ね直しは 9 回目で REASKS (8) を超える。
async function stormScenario(faults?: Faults) {
  const s = await seeded({ faults });
  const [K] = s.onS0;
  const [B] = s.onS1;
  const x = await new Db(s.c, { retries: 0 }).begin();
  await x.query("SELECT v FROM t WHERE id = ?", [BigInt(B!)]);
  await s.c.sleep(20);
  await move(s.c, "s0", "s2", s.whole);
  let rounds = 0;
  let busy = false;
  // s2 が持ち主として尋ねる要求だけを止める。s2 は、前の持ち主として尋ねられると、さらに前の持ち主にも尋ねる (古い受け取りの記録の epoch)。
  const newest = () => (s.c.backends.get("s2")!.db.prepare(`SELECT max(epoch) AS e FROM __incoming`).get() as { e: number | null }).e;
  const prior = s.c.net.gate;
  s.c.net.gate = (m: Rpc) => {
    if (m.method !== "historyRead" || m.from !== "s2" || busy || rounds >= 10 || (m.req as { epoch: number }).epoch !== newest()) return prior(m);
    rounds++;
    busy = true;
    return (async () => {
      await move(s.c, "s2", "s0", s.whole);
      await move(s.c, "s0", "s2", s.whole);
      busy = false;
    })();
  };
  const t0 = s.c.time;
  const r = await outcome(x.query("SELECT v FROM t WHERE id = ?", [BigInt(K!)]).then((q) => q.rows));
  return { r, rounds, ms: s.c.time - t0, K: K! };
}

describe("a read whose asks are made stale by the range moving away and back more than REASKS times (M23p, OVER)", () => {
  it("is refused as migrating past REASKS, sent again by the Worker, and answered", async () => {
    const { r, rounds, ms, K } = await stormScenario();
    expect(rounds).toBe(10);
    // 範囲が 20 回動いても、期限のうちである (尋ね直しの上限が、期限より先に来る)。
    expect(ms).toBeLessThan(STATEMENT_DEADLINE_MS);
    expect(r).toEqual({ ok: [{ v: K }] });
  });
  it("put back reaskConflict: the read fails with a conflict caused only by the moves", async () => {
    const { r } = await stormScenario({ reaskConflict: true });
    expect(r).toEqual({ err: "conflict: a range kept moving away and back while its former owners were asked" });
  });
});

// ---- 規則 2: シャードが、期限で待ちを終える (noShardDeadline) ----
//
// m23p_wait_impl の順序 (endsByDeadline)。取引 X が T を決めた後、s0 の範囲が s2 へ動き始め、s2 は受け取り中のまま、期限より長く受け取る
// (pull を止める)。X が、全表を読む。s2 は、受け取り終えるのを待つ (M23h の WAIT)。
async function waitScenario(faults?: Faults) {
  const s = await seeded({ faults });
  const [B] = s.onS1;
  const x = await new Db(s.c, { retries: 0 }).begin();
  await x.query("SELECT v FROM t WHERE id = ?", [BigInt(B!)]);
  const recv = await receiving(s.c, s.whole);
  const t0 = s.c.time;
  const p = outcome(x.query("SELECT count(*) AS n FROM t").then((q) => q.rows));
  const at = settled(s.c, p);
  await s.c.sleep(STATEMENT_DEADLINE_MS + 200);
  const by = at();
  await recv.release();
  return { r: await p, ms: by === null ? null : by - t0 };
}

describe("a whole-table read at a child that receives for longer than the statement's deadline (M23p, CUT = 2)", () => {
  it("is cut at the shard at the deadline and fails with SQLITE_BUSY then, not later", async () => {
    const { r, ms } = await waitScenario();
    expect(ms).not.toBeNull();
    expect(ms!).toBeGreaterThanOrEqual(STATEMENT_DEADLINE_MS);
    expect(ms!).toBeLessThan(STATEMENT_DEADLINE_MS + 100);
    expect(r).toEqual({ err: expect.stringMatching(BUSY) });
  });
  it("put back noShardDeadline: the child keeps the statement waiting past the deadline (m23p_wait_impl, endsByDeadline)", async () => {
    const { r, ms } = await waitScenario({ noShardDeadline: true });
    expect(ms).toBeNull();
    expect(r).toEqual({ ok: [{ n: ROWS }] });
  });
});

// ---- 規則 2: Worker は、期限で、待っている要求を捨てない (workerCutsWait) ----
//
// m23p_auto_red_cut と m23p_commit_red_cut の順序 (busyNoEffect)。s0 の範囲が s2 へ動き始め、s2 は受け取り中のまま、期限より長く受け取る。
// 1 シャードの autocommit の書き込みと、取引の COMMIT が、s2 でグループの到着を待つ。SQLITE_BUSY と答えた文は、何も効かせていてはならない。
async function busyScenario(kind: "autocommit" | "COMMIT", clientFaults?: ClientFaults) {
  const s = await seeded({ clientFaults });
  const [K] = s.onS0;
  const x = kind === "COMMIT" ? await new Db(s.c, { retries: 0 }).begin() : null;
  if (x) await x.query("UPDATE t SET v = ? WHERE id = ?", [-9n, BigInt(K!)]);
  const recv = await receiving(s.c, s.whole);
  const p = outcome<unknown>(x ? x.commit() : new Db(s.c, { retries: 0 }).query("UPDATE t SET v = ? WHERE id = ?", [-9n, BigInt(K!)]));
  const at = settled(s.c, p);
  await s.c.sleep(STATEMENT_DEADLINE_MS + 200);
  const by = at();
  await recv.release();
  await s.c.sleep(200);
  await s.c.settle();
  const v = (await new Db(s.c).query("SELECT v FROM t WHERE id = ?", [BigInt(K!)])).rows[0]?.v;
  return { r: await p, by, v, K: K! };
}

describe("a write and a COMMIT that wait for a group at a child receiving past the deadline (M23p, CUT = 2 against CUT = 1)", () => {
  for (const kind of ["autocommit", "COMMIT"] as const) {
    it(`${kind}: fails with SQLITE_BUSY at the deadline and has no effect`, async () => {
      const { r, by, v, K } = await busyScenario(kind);
      expect(by).not.toBeNull();
      expect(r).toEqual({ err: expect.stringMatching(BUSY) });
      expect(v).toBe(K);
    });
    it(`${kind}: put back workerCutsWait: the Worker answers SQLITE_BUSY, and the shard applies the write later (${kind === "COMMIT" ? "m23p_commit_red_cut" : "m23p_auto_red_cut"})`, async () => {
      const { r, v } = await busyScenario(kind, { workerCutsWait: true });
      expect(r).toEqual({ err: expect.stringMatching(BUSY) });
      expect(v).toBe(-9);
    });
  }
});

// ---- 問い 4: 複数のシャードに書く autocommit の文の中の確定は、外の文の期限を分け合う (innerCommitOwnDeadline) ----
//
// m23p_auto2_red_fresh_deadline の順序 (retriesInDeadline)。全部の行を書く autocommit の文は、取引として実行する。中の文の s1 への要求を、
// 網で 4 秒遅らせる。その間に、s0 の範囲が s2 へ動き始め、s2 は受け取り中のまま、期限より長く受け取る。中の確定は、s2 で、グループの
// 到着を待つ。
async function innerScenario(clientFaults?: ClientFaults) {
  const s = await seeded({ clientFaults });
  const prior = s.c.net.gate;
  let delayed = 0;
  s.c.net.gate = (m: Rpc) => {
    if (m.from === "client" && m.to === "s1" && m.method === "exec" && /UPDATE|v >= /.test(String((m.req as { sql: string }).sql)) && delayed === 0) {
      delayed++;
      return s.c.sleep(4_000);
    }
    return prior(m);
  };
  const t0 = s.c.time;
  const p = outcome(new Db(s.c, { retries: 0 }).query("UPDATE t SET v = v + 1000 WHERE v >= ?", [0n]));
  const at = settled(s.c, p);
  await s.c.sleep(3_500);
  const recv = await receiving(s.c, s.whole);
  await s.c.sleep(STATEMENT_DEADLINE_MS);
  const by = at();
  await recv.release();
  return { r: await p, ms: by === null ? null : by - t0, delayed };
}

// 生成器 16 が見つけた形 (2026-11-18)。全部の行を書く autocommit の文の、最初の計画のまま送る中の文 (Db.dispatch の tx.execute) が、
// 受け取り中の s2 に期限まで待たされ、期限の断り (migrating) を受ける。断りは Txn.statement のやり直しを通らずに Db.transaction へ届く。
// 2026-11-18 までは、競合として数えてやり直し (m23p_auto2_red_counted の COUNTED。欠陥のスイッチ rerouteCount)、やり直した取引の中の文が、
// 外の文の期限ではなく自分の期限を持った (SHARED。innerCommitOwnDeadline)。2 つが揃うと、文は、競合のやり直しの回数 (12) だけ、5 秒ずつ
// 掛かる。
async function executeScenario(clientFaults?: ClientFaults) {
  const s = await seeded({ clientFaults });
  const recv = await receiving(s.c, s.whole);
  const t0 = s.c.time;
  const p = outcome(new Db(s.c).query("UPDATE t SET v = v + 1000 WHERE v >= ?", [0n]));
  const at = settled(s.c, p);
  await s.c.sleep(STATEMENT_DEADLINE_MS + 200);
  const by = at();
  await recv.release();
  return { r: await p, ms: by === null ? null : by - t0 };
}

describe("the first plan of an autocommit statement that writes several shards, refused at a receiving shard (M23p, KIND 4, COUNTED and SHARED)", () => {
  it("is not counted as a conflict, shares the statement's deadline, and fails with SQLITE_BUSY at it", async () => {
    const { r, ms } = await executeScenario();
    expect(ms).not.toBeNull();
    expect(ms!).toBeLessThan(STATEMENT_DEADLINE_MS + 100);
    expect(r).toEqual({ err: expect.stringMatching(BUSY) });
  });
  // 数え切る前に受け取りが終わるので、文は答えるが、期限の後もやり直しを決め続ける (m23p_auto2_red_counted の形。モデルでは、数え切って
  // `migrating` が利用者に返る。ここでは、retriesInDeadline が破れる)。
  it("put back rerouteCount: the move refusals are retried as counted conflicts past the deadline (m23p_auto2_red_counted)", async () => {
    const { ms } = await executeScenario({ rerouteCount: true });
    expect(ms).toBeNull();
  });
  it("put back rerouteCount with innerCommitOwnDeadline (the code until 2026-11-18): each retried attempt takes a fresh deadline, and the statement outlasts its own", async () => {
    const { ms } = await executeScenario({ rerouteCount: true, innerCommitOwnDeadline: true });
    expect(ms).toBeNull();
  });
});

describe("the inner COMMIT of an autocommit statement that writes several shards (M23p, KIND 4, SHARED)", () => {
  it("shares the outer statement's deadline, and the statement fails with SQLITE_BUSY at it", async () => {
    const { r, ms, delayed } = await innerScenario();
    expect(delayed).toBe(1);
    expect(ms).not.toBeNull();
    expect(ms!).toBeLessThan(STATEMENT_DEADLINE_MS + 100);
    expect(r).toEqual({ err: expect.stringMatching(BUSY) });
  });
  it("put back innerCommitOwnDeadline: the inner COMMIT keeps retrying past the outer deadline (m23p_auto2_red_fresh_deadline)", async () => {
    const { ms } = await innerScenario({ innerCommitOwnDeadline: true });
    expect(ms === null || ms > STATEMENT_DEADLINE_MS + 100).toBe(true);
  });
});
