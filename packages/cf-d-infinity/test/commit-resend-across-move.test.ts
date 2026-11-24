// 問題 66 (docs/design-refresh-across-move.md の「確定の再送と index の作成の期限 (2026-11-18)」の 66、specs/m23q_resend_id.qnt): Hrana の
// baton で COMMIT の応答を失い、同じ baton から送り直すと、送り直しは、元の COMMIT と同じ答えを受ける。2026-11-24 までは、範囲の移動を
// 挟むと、別の 2PC の ID と別の anchor になり、確定した取引に失敗を答え (noWrongRefusal)、失敗を答えた続きを確定させた (refusalFinal)。
// 1 シャードの確定 (commitLocal) の送り直しは、移動がなくても断られた。
//
// 決めた規則 (M23q の案 A)。取引の home を baton が運び、どの試みも home を anchor にする。確定の鍵は「取引の ID # 続きの指紋 # 試みの
// 回数」で、指紋は範囲表に依らない。home は、範囲の移動で中止した記録の鍵に、やり直せる断りを答え、送り直しは、記録をたどる。
// 1 シャードの確定は、参加者が home のときだけで、同じ鍵の記録を見て、残す。
//
// 前半は、規則のとおりの答えを確かめる。後半は、欠陥のスイッチで規則を 1 つずつ外し、モデルの赤と同じ誤りが戻ることを確かめる。
//   anchorFromParticipants    m23q_red_anchor_moves        commitIdByPlacement       m23q_red_fp_routing
//   commitIdPerExecution      m23q_red_unique(_cont2)      recordedMoveAbortFinal    m23q_red_no_rec
//   recordStepsCountDeadline  m23q_red_rec_deadline        localCommitUnrecorded     m23q_local_red_no_rec、m23q_local_today_seq
//   localRefusalUnrecorded    m23q_local_red_no_tomb       localMovedSkipsNumber     m23q_local_red_skip
//   commitLocalAwayFromHome   m23q_local_red_away
// 持ち主: Worker の確定の鍵と home (src/client/db.ts の Txn.commitNow)、home の記録 (src/shard/kernel.ts の outcomeOf)。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { type Catalog } from "../src/meta";
import { handlePipeline, type PipelineReq } from "../src/client/hrana";
import { keyString } from "../src/keys";
import { regionsOf, SUBSLOTS, tokenOf } from "../src/routing";
import { LOCK_TTL_MS } from "../src/types";
import { SimCluster, type SimOptions } from "./sim";

const ROWS = 40;
const key = (id: number) => keyString([BigInt(id)]);
const token = (id: number) => tokenOf(key(id), key(id));

type PipeRes = {
  baton: string | null;
  results: { type: "ok" | "error"; response?: { result: { rows: { value?: string }[][] } }; error?: { message: string } }[];
};

async function runPipeline(
  c: SimCluster,
  baton: string | null,
  sqls: string[],
  catalog?: Catalog,
): Promise<PipeRes> {
  const req = { baton, requests: sqls.map((sql) => ({ type: "execute", stmt: { sql } })) } as unknown as PipelineReq;
  return (await handlePipeline(req, async (tok) => new Db(c, { token: tok, ...(catalog ? { catalog } : {}) }))) as unknown as PipeRes;
}

async function setupSplitCluster(o: SimOptions = {}) {
  const c = new SimCluster({ shards: 1, ...o });
  const admin = new Db(c);
  await admin.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await admin.query(`INSERT INTO t VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
  await c.settle();

  // token 順に並べて、s0 (rA, x1) と s1 (rB, x2) へきれいに分ける。さらに後で x2 だけを s1 -> s2 へ移せるようにする。
  const sorted = Array.from({ length: ROWS }, (_v, i) => i + 1).sort((a, b) => token(a) - token(b));
  const r0 = regionsOf((await c.catalog()).routing, "s0")[0]!;
  const cut1 = Math.floor(token(sorted[12]!) / SUBSLOTS) * SUBSLOTS;
  await split(c, "s0", "s1", { range: { start: cut1, end: r0.end } });

  const onS0 = sorted.filter((id) => token(id) < cut1);
  const onS1 = sorted.filter((id) => token(id) >= cut1);
  const rA = onS0[0]!;
  const x1 = onS0[1]!;
  const rB = onS1[0]!;
  const x2 = onS1.at(-1)!;
  const r1 = regionsOf((await c.catalog()).routing, "s1")[0]!;
  const cut2 = Math.floor(token(x2) / SUBSLOTS) * SUBSLOTS;
  expect(cut2).toBeGreaterThan(cut1);

  return { c, admin, rA, x1, rB, x2, r1, cut2 };
}

const told = (r: PipeRes): string => (r.results[0]!.type === "ok" ? "ok" : (r.results[0]!.error?.message ?? "error"));
/** この後に Worker が送った確定の要求 (commit と commitLocal) の、宛先と入口。 */
const commitsSince = (c: SimCluster, from: number): string[] =>
  c.net.log.slice(from).filter((m) => m.from === "client" && (m.method === "commit" || m.method === "commitLocal")).map((m) => `${m.method}@${m.to}`);
const valueOf = async (admin: Db, id: number): Promise<number> => Number((await admin.query(`SELECT v FROM t WHERE id = ${id}`)).rows[0]!.v);

describe("resending a lost Hrana COMMIT from the same baton across a range move (M23q / Problem 66)", () => {
  it("accepts a fresh-routing resend after w1 committed across a move (noWrongRefusal)", async () => {
    const { c, admin, rA, x1, x2, r1, cut2 } = await setupSplitCluster();
    const catQ = await c.catalog();

    // s0 の rA を読む (since なしの楽観読み) ことで、catQ でも catR でも s0 が anchor になるが、swaps = 1 で ID が変わる。
    const pre = await runPipeline(
      c,
      null,
      [
        "SAVEPOINT s",
        `SELECT v FROM t WHERE id = ${rA}`,
        `UPDATE t SET v = v + 10 WHERE id = ${x1}`,
        `UPDATE t SET v = v + 10 WHERE id = ${x2}`,
      ],
      catQ,
    );
    expect(pre.results.every((r) => r.type === "ok")).toBe(true);

    // x2 を s1 -> s2 へ移す。
    await split(c, "s1", "s2", { range: { start: cut2, end: r1.end } });

    // w1 は移動前の範囲表 catQ のまま COMMIT を受け、not owner を受けてやり直し (swaps = 1) 確定する。
    const w1 = await runPipeline(c, pre.baton, ["COMMIT"], catQ);
    expect(w1.results[0]!.type).toBe("ok");

    // 応答を失った利用者が、新しい範囲表 (swaps = 0) の w2 へ同じ baton の COMMIT を再送する。
    const w2 = await runPipeline(c, pre.baton, ["COMMIT"]);
    expect(w2.results[0]!.type).toBe("ok");

    const rows = (await admin.query(`SELECT id, v FROM t WHERE id IN (${x1}, ${x2}) ORDER BY id`)).rows;
    expect(rows).toEqual([
      { id: Math.min(x1, x2), v: Math.min(x1, x2) * 10 + 10 },
      { id: Math.max(x1, x2), v: Math.max(x1, x2) * 10 + 10 },
    ]);
  });

  it("accepts a stale-routing resend after w1 recorded an aborted move retry and committed (noWrongRefusal)", async () => {
    const { c, admin, rA, x1, x2, r1, cut2 } = await setupSplitCluster();
    const catQ = await c.catalog();

    const pre = await runPipeline(
      c,
      null,
      [
        "SAVEPOINT s",
        `SELECT v FROM t WHERE id = ${rA}`,
        `UPDATE t SET v = v + 10 WHERE id = ${x1}`,
        `UPDATE t SET v = v + 10 WHERE id = ${x2}`,
      ],
      catQ,
    );
    expect(pre.results.every((r) => r.type === "ok")).toBe(true);

    await split(c, "s1", "s2", { range: { start: cut2, end: r1.end } });

    // w1 の 1 回目 (swaps = 0) は catQ の anchor (s0) に aborted を残してから、catR (swaps = 1) で確定する。
    const w1 = await runPipeline(c, pre.baton, ["COMMIT"], catQ);
    expect(w1.results[0]!.type).toBe("ok");

    // 古い範囲表 catQ をまだ持つ w2 へ同じ COMMIT を再送しても、確定済みなので断ってはならない。
    const w2 = await runPipeline(c, pre.baton, ["COMMIT"], catQ);
    expect(w2.results[0]!.type).toBe("ok");

    const rows = (await admin.query(`SELECT id, v FROM t WHERE id IN (${x1}, ${x2}) ORDER BY id`)).rows;
    expect(rows).toEqual([
      { id: Math.min(x1, x2), v: Math.min(x1, x2) * 10 + 10 },
      { id: Math.max(x1, x2), v: Math.max(x1, x2) * 10 + 10 },
    ]);
  });

  it("keeps a refused baton continuation refused when resent after a range move (refusalFinal, CONT2)", async () => {
    const { c, admin, rA, x1, rB, x2, r1, cut2 } = await setupSplitCluster();
    const catQ = await c.catalog();

    // 同じ SAVEPOINT baton (同じ取引 ID と開始時点) から 2 つの続き b1、b2 を分岐させる。
    const root = await runPipeline(c, null, ["SAVEPOINT s"], catQ);
    expect(root.results[0]!.type).toBe("ok");

    const b1Pre = await runPipeline(
      c,
      root.baton,
      [
        `SELECT v FROM t WHERE id = ${rA}`,
        `UPDATE t SET v = v + 10 WHERE id = ${x1}`,
        `UPDATE t SET v = v + 10 WHERE id = ${x2}`,
      ],
      catQ,
    );
    const b2Pre = await runPipeline(
      c,
      root.baton,
      [
        `SELECT v FROM t WHERE id = ${rB}`,
        `UPDATE t SET v = v + 20 WHERE id = ${x1}`,
        `UPDATE t SET v = v + 20 WHERE id = ${x2}`,
      ],
      catQ,
    );
    expect(b1Pre.results.every((r) => r.type === "ok")).toBe(true);
    expect(b2Pre.results.every((r) => r.type === "ok")).toBe(true);

    // b1 (anchor = s0、参加者 s1) と b2 (anchor = s1、参加者 s0) の prepare を交差させて両方とも conflict で断らせる。
    // 両方の参加者の prepare 応答を 10 ms、abort を 20 ms 遅らせると、両方が相手の intent を見て中止する。
    c.net.reply = (m) => (m.method === "prepare" ? c.sleep(10) : undefined);
    c.net.gate = (m) => (m.method === "abort" ? c.sleep(20) : undefined);
    const [r1Out, r2Out] = await Promise.all([
      runPipeline(c, b1Pre.baton, ["COMMIT"], catQ),
      runPipeline(c, b2Pre.baton, ["COMMIT"], catQ),
    ]);
    c.net.reply = () => {};
    c.net.gate = () => {};
    await c.settle();

    expect(r1Out.results[0]!.type).toBe("error");
    expect(r2Out.results[0]!.type).toBe("error");

    // b1 が断られて返った後で x2 を s1 -> s2 へ移し、b1 の同じ COMMIT を再送する。
    await split(c, "s1", "s2", { range: { start: cut2, end: r1.end } });
    const resend = await runPipeline(c, b1Pre.baton, ["COMMIT"]);
    expect(resend.results[0]!.type).toBe("error");

    // どちらも確定していないので、x1 と x2 は元の値のまま残る。
    const rows = (await admin.query(`SELECT id, v FROM t WHERE id IN (${x1}, ${x2}) ORDER BY id`)).rows;
    expect(rows).toEqual([
      { id: Math.min(x1, x2), v: Math.min(x1, x2) * 10 },
      { id: Math.max(x1, x2), v: Math.max(x1, x2) * 10 },
    ]);
  });
});

// ---- 2PC の規則を外した形 --------------------------------------------------------------------------------------------------------------

/**
 * s0 の rA を読み、x1 (s0) と x2 (s1) を書く取引。home は s0 になる (読んだだけの範囲を持つ参加者)。x2 を s1 から s2 へ移した後、古い
 * 範囲表の w1 が COMMIT する (試み 0 は移動で中止を記録し、試み 1 が確定する)。その後、w2 が、同じ baton の COMMIT を送り直す。
 */
async function resendAfterRetry(o: SimOptions, resend: "fresh" | "stale", read = true) {
  const { c, admin, rA, x1, x2, r1, cut2 } = await setupSplitCluster(o);
  const catQ = await c.catalog();
  const pre = await runPipeline(
    c, null,
    ["SAVEPOINT s", ...(read ? [`SELECT v FROM t WHERE id = ${rA}`] : []), `UPDATE t SET v = v + 10 WHERE id = ${x1}`, `UPDATE t SET v = v + 10 WHERE id = ${x2}`],
    catQ,
  );
  expect(pre.results.every((r) => r.type === "ok")).toBe(true);
  await split(c, "s1", "s2", { range: { start: cut2, end: r1.end } });
  const w1 = await runPipeline(c, pre.baton, ["COMMIT"], catQ);
  await c.settle();
  const w2 = await runPipeline(c, pre.baton, ["COMMIT"], resend === "stale" ? catQ : undefined);
  await c.settle();
  return { c, w1: told(w1), w2: told(w2), x1: (await valueOf(admin, x1)) - x1 * 10, x2: (await valueOf(admin, x2)) - x2 * 10 };
}

describe("the rules of plan A, one switched off at a time (2PC)", () => {
  it("with the rules, both routings of the resend are told committed", async () => {
    for (const routing of ["fresh", "stale"] as const) {
      expect(await resendAfterRetry({}, routing)).toMatchObject({ w1: "ok", w2: "ok", x1: 10, x2: 10 });
    }
  });

  it("commitIdByPlacement (m23q_red_fp_routing): a resend under another range table finds no record under its key", async () => {
    const r = await resendAfterRetry({ clientFaults: { commitIdByPlacement: true } }, "fresh");
    expect(r).toMatchObject({ w1: "ok", x1: 10, x2: 10 });
    expect(r.w2).toMatch(/^conflict: /);
  });

  it("commitIdPerExecution (m23q_red_unique): the resend never meets the records of the original", async () => {
    const r = await resendAfterRetry({ clientFaults: { commitIdPerExecution: true } }, "stale");
    expect(r).toMatchObject({ w1: "ok", x1: 10, x2: 10 });
    expect(r.w2).toMatch(/^conflict: /);
  });

  it("recordedMoveAbortFinal (m23q_red_no_rec): attempt 0 of the resend is told the recorded abort of a move", async () => {
    const r = await resendAfterRetry({ faults: { recordedMoveAbortFinal: true } }, "stale");
    expect(r).toMatchObject({ w1: "ok", w2: "conflict: aborted", x1: 10, x2: 10 });
  });

  it("anchorFromParticipants (m23q_red_anchor_moves): the anchor of the resend is another shard and holds no record", async () => {
    // 読みのない取引では、anchor は、取引の ID とシャードの hash で決まる。試み 0 の anchor が、x2 を手放した s1 のとき、試み 1 と送り直しは
    // 別の anchor になる。取引の ID は seed で変わるので、いくつかの seed のうちに、その形がある。
    let refused = 0;
    for (let seed = 1; seed <= 12; seed++) {
      const r = await resendAfterRetry({ seed, clientFaults: { anchorFromParticipants: true } }, "fresh", false);
      expect(r).toMatchObject({ w1: "ok", x1: 10, x2: 10 });
      if (r.w2 !== "ok") refused++;
      expect((await resendAfterRetry({ seed }, "fresh", false)).w2).toBe("ok");
    }
    expect(refused).toBeGreaterThan(0);
  }, 60000);

  it("keeps walking the records past the deadline; recordStepsCountDeadline (m23q_red_rec_deadline) answers SQLITE_BUSY after the commit", async () => {
    for (const fault of [false, true]) {
      const { c, admin, rA, x1, x2, r1, cut2 } = await setupSplitCluster(fault ? { clientFaults: { recordStepsCountDeadline: true } } : {});
      const catQ = await c.catalog();
      const pre = await runPipeline(c, null, ["SAVEPOINT s", `SELECT v FROM t WHERE id = ${rA}`, `UPDATE t SET v = v + 10 WHERE id = ${x1}`, `UPDATE t SET v = v + 10 WHERE id = ${x2}`], catQ);
      await split(c, "s1", "s2", { range: { start: cut2, end: r1.end } });
      expect(told(await runPipeline(c, pre.baton, ["COMMIT"], catQ))).toBe("ok");
      await c.settle();
      // 送り直しの、home の答えを 6 秒遅らせる。試み 0 の答え (記録した移動の中止) が届くのは、送り直しの期限 (5 秒) の後である。
      c.net.reply = (m) => (m.from === "client" && m.method === "commit" ? c.sleep(6_000) : undefined);
      const w2 = told(await runPipeline(c, pre.baton, ["COMMIT"], catQ));
      c.net.reply = () => {};
      if (fault) expect(w2).toMatch(/^conflict: busy: /);
      else expect(w2).toBe("ok");
      expect((await valueOf(admin, x2)) - x2 * 10).toBe(10);
    }
  });

  it("commitIdPerExecution (m23q_red_unique_cont2): a refused continuation is committed by its resend", async () => {
    for (const fault of [false, true]) {
      const { c, admin, rA, x1, rB, x2 } = await setupSplitCluster(fault ? { clientFaults: { commitIdPerExecution: true } } : {});
      const catQ = await c.catalog();
      const root = await runPipeline(c, null, ["SAVEPOINT s"], catQ);
      const b1 = await runPipeline(c, root.baton, [`SELECT v FROM t WHERE id = ${rA}`, `UPDATE t SET v = v + 10 WHERE id = ${x1}`, `UPDATE t SET v = v + 10 WHERE id = ${x2}`], catQ);
      const b2 = await runPipeline(c, root.baton, [`SELECT v FROM t WHERE id = ${rB}`, `UPDATE t SET v = v + 20 WHERE id = ${x1}`, `UPDATE t SET v = v + 20 WHERE id = ${x2}`], catQ);
      // 2 つの続きの prepare を交差させて、両方を競合で断らせる (上の 3 つ目の試験と同じ)。移動はない。
      c.net.reply = (m) => (m.method === "prepare" ? c.sleep(10) : undefined);
      c.net.gate = (m) => (m.method === "abort" ? c.sleep(20) : undefined);
      const [o1, o2] = await Promise.all([runPipeline(c, b1.baton, ["COMMIT"], catQ), runPipeline(c, b2.baton, ["COMMIT"], catQ)]);
      c.net.reply = () => {};
      c.net.gate = () => {};
      await c.settle();
      expect(told(o1)).toMatch(/^conflict: /);
      expect(told(o2)).toMatch(/^conflict: /);
      const again = told(await runPipeline(c, b1.baton, ["COMMIT"], catQ));
      if (fault) expect(again).toBe("ok");
      else expect(again).toBe(told(o1));
      expect((await valueOf(admin, x1)) - x1 * 10).toBe(fault ? 10 : 0);
    }
  });
});

// ---- 1 シャードの確定 ------------------------------------------------------------------------------------------------------------------

describe("a single-shard commit and its resend (M23q, LOCAL = 2)", () => {
  /** x2 (s1) だけを書く取引。home は s1 である。 */
  const single = async (o: SimOptions = {}, open = "BEGIN") => {
    const s = await setupSplitCluster(o);
    const catQ = await s.c.catalog();
    const pre = await runPipeline(s.c, null, [open, `UPDATE t SET v = v + 10 WHERE id = ${s.x2}`], catQ);
    expect(pre.results.every((r) => r.type === "ok")).toBe(true);
    return { ...s, catQ, baton: pre.baton, delta: async () => (await valueOf(s.admin, s.x2)) - s.x2 * 10 };
  };

  for (const open of ["SAVEPOINT s", "BEGIN", "BEGIN IMMEDIATE"]) {
    it(`${open}: a resend without any move is told committed, with one request and no record row`, async () => {
      const t = await single({}, open);
      const from = t.c.net.log.length;
      expect(told(await runPipeline(t.c, t.baton, ["COMMIT"], t.catQ))).toBe("ok");
      expect(commitsSince(t.c, from)).toEqual(["commitLocal@s1"]);
      expect(told(await runPipeline(t.c, t.baton, ["COMMIT"], t.catQ))).toBe("ok");
      expect(told(await runPipeline(t.c, t.baton, ["COMMIT"]))).toBe("ok");
      expect(await t.delta()).toBe(10);
      // 1 シャードの確定の記録は、鍵の名前の変更ログの行である。取引の記録の表には、行を足さない。
      expect(t.c.backends.get("s1")!.exec(`SELECT count(*) n FROM __txn`)[0]!.n).toBe(0);
    });
  }

  // 約束は「確定から 10 分のうちの送り直しは、同じ答え」である。悲観の取引の行ロックの lease (LOCK_TTL_MS) は、それより先に切れる。
  // lease の切れた取引の送り直しも、記録を見る前に断られない。1 シャードの確定と、2 シャードの確定で確かめる。
  for (const open of ["BEGIN", "BEGIN IMMEDIATE"]) {
    it(`${open}: a resend after the transaction's lock lease ran out is still told committed`, async () => {
      for (const two of [false, true]) {
        const s = await setupSplitCluster();
        const catQ = await s.c.catalog();
        const pre = await runPipeline(s.c, null, [open, ...(two ? [`UPDATE t SET v = v + 10 WHERE id = ${s.x1}`] : []), `SELECT v FROM t WHERE id = ${s.rB}`, `UPDATE t SET v = v + 10 WHERE id = ${s.x2}`], catQ);
        expect(pre.results.every((r) => r.type === "ok")).toBe(true);
        const from = s.c.net.log.length;
        expect(told(await runPipeline(s.c, pre.baton, ["COMMIT"], catQ))).toBe("ok");
        expect(commitsSince(s.c, from).map((x) => x.split("@")[0])).toEqual([two ? "commit" : "commitLocal"]);
        await s.c.sleep(2 * LOCK_TTL_MS);
        expect(told(await runPipeline(s.c, pre.baton, ["COMMIT"], catQ))).toBe("ok");
        expect(told(await runPipeline(s.c, pre.baton, ["COMMIT"]))).toBe("ok");
        expect((await valueOf(s.admin, s.x2)) - s.x2 * 10).toBe(10);
      }
    });
  }

  it("localCommitUnrecorded (m23q_local_today_seq): the resend conflicts with the version it committed itself", async () => {
    const t = await single({ faults: { localCommitUnrecorded: true } });
    expect(told(await runPipeline(t.c, t.baton, ["COMMIT"], t.catQ))).toBe("ok");
    expect(told(await runPipeline(t.c, t.baton, ["COMMIT"], t.catQ))).toMatch(/^conflict: write after T/);
    expect(await t.delta()).toBe(10);
  });

  it("after the row moved away, the resend arrives as a 2PC at the home and is answered from the record of the single-shard commit", async () => {
    for (const fault of [false, true]) {
      const t = await single(fault ? { faults: { localCommitUnrecorded: true } } : {});
      expect(told(await runPipeline(t.c, t.baton, ["COMMIT"], t.catQ))).toBe("ok");
      await split(t.c, "s1", "s2", { range: { start: t.cut2, end: t.r1.end } });
      const from = t.c.net.log.length;
      const w2 = told(await runPipeline(t.c, t.baton, ["COMMIT"]));
      // 新しい範囲表では、参加者は s2 で、home (s1) ではない。home を anchor にした 2PC の形で届く。home は、prepare を送らずに答える。
      expect(commitsSince(t.c, from)).toEqual(["commit@s1"]);
      if (fault) expect(w2).toMatch(/^conflict: /); // m23q_local_red_no_rec
      else {
        expect(w2).toBe("ok");
        expect(t.c.net.log.slice(from).filter((m) => m.method === "prepare")).toEqual([]);
      }
      // 古い範囲表の送り直しは、1 シャードの形で home に届き、範囲の移動で断られ、範囲表を取り替えて、同じ番号の 2PC の形で届く。
      if (!fault) expect(told(await runPipeline(t.c, t.baton, ["COMMIT"], t.catQ))).toBe("ok");
      await t.c.settle();
      expect(await t.delta()).toBe(10);
    }
  });

  it("a lost answer of the home does not turn a committed key into an abort (status reads the same record)", async () => {
    const t = await single();
    expect(told(await runPipeline(t.c, t.baton, ["COMMIT"], t.catQ))).toBe("ok");
    await split(t.c, "s1", "s2", { range: { start: t.cut2, end: t.r1.end } });
    // 送り直しの commit の答えを 1 回失う。Worker は、home に決着を尋ねる (status)。home は、変更ログの確定を答える。記録がないことから
    // 中止と推定して行を書くと、その後の送り直しは、ずっと断られる。
    let lost = 0;
    t.c.net.reply = (m) => (m.from === "client" && m.method === "commit" && lost++ === 0 ? Promise.reject(new Error("rpc dropped: the answer was lost")) : undefined);
    expect(told(await runPipeline(t.c, t.baton, ["COMMIT"]))).toBe("ok");
    t.c.net.reply = () => {};
    expect(lost).toBeGreaterThan(0);
    expect(told(await runPipeline(t.c, t.baton, ["COMMIT"]))).toBe("ok");
    expect(await t.delta()).toBe(10);
  });

  it("when the only participant is not the home, the commit is a 2PC anchored at the home; commitLocalAwayFromHome (m23q_local_red_away) keeps the hole", async () => {
    for (const fault of [false, true]) {
      const t = await single(fault ? { clientFaults: { commitLocalAwayFromHome: true } } : {});
      // 確定の前に、x2 を s1 から s2 へ移す。新しい範囲表の w1 の参加者は s2 だけで、home (s1) ではない。
      await split(t.c, "s1", "s2", { range: { start: t.cut2, end: t.r1.end } });
      const from = t.c.net.log.length;
      expect(told(await runPipeline(t.c, t.baton, ["COMMIT"]))).toBe("ok");
      expect(commitsSince(t.c, from)).toEqual([fault ? "commitLocal@s2" : "commit@s1"]);
      await t.c.settle();
      // x2 をさらに s3 へ移してから、送り直す。home の外の 1 シャードの確定は、home に記録がなく、変更ログは s2 に残る。
      const r2 = regionsOf((await t.c.catalog()).routing, "s2")[0]!;
      await split(t.c, "s2", "s3", { range: { start: t.cut2, end: r2.end } });
      const w2 = told(await runPipeline(t.c, t.baton, ["COMMIT"]));
      if (fault) expect(w2).toMatch(/^conflict: /);
      else expect(w2).toBe("ok");
      await t.c.settle();
      expect(await t.delta()).toBe(10);
    }
  });

  it("a single-shard commit refused by a range move keeps its attempt number; localMovedSkipsNumber (m23q_local_red_skip) lets the resend start that number", async () => {
    for (const fault of [false, true]) {
      const t = await single(fault ? { clientFaults: { localMovedSkipsNumber: true } } : {});
      await split(t.c, "s1", "s2", { range: { start: t.cut2, end: t.r1.end } });
      const from = t.c.net.log.length;
      // 古い範囲表の w1 は、1 シャードの確定を home へ送り、範囲の移動で断られる。記録は残らない。範囲表を取り替えて、2PC で確定する。
      expect(told(await runPipeline(t.c, t.baton, ["COMMIT"], t.catQ))).toBe("ok");
      expect(commitsSince(t.c, from)).toEqual(["commitLocal@s1", "commit@s1"]);
      await t.c.settle();
      const w2 = told(await runPipeline(t.c, t.baton, ["COMMIT"]));
      if (fault) expect(w2).toMatch(/^conflict: /);
      else expect(w2).toBe("ok");
      await t.c.settle();
      expect(await t.delta()).toBe(10);
    }
  });

  it("a refused single-shard commit stays refused; localRefusalUnrecorded (m23q_local_red_no_tomb) lets the resend commit after the intent is gone", async () => {
    for (const fault of [false, true]) {
      const t = await single(fault ? { faults: { localRefusalUnrecorded: true } } : {}, "SAVEPOINT s");
      const { c, admin, rA, x1, x2, catQ } = t;
      // 別の接続の取引 X は、s0 の rA を読み (anchor は s0)、x1 と x2 を書く。X の T の後で、x1 を autocommit で書き換えておく。X の COMMIT は、
      // s1 の prepare で x2 に intent を置いた後、anchor の検証で競合になり、中止する。s1 への abort を止めておく。
      const x = await runPipeline(c, null, ["SAVEPOINT s", `SELECT v FROM t WHERE id = ${rA}`, `UPDATE t SET v = v + 1000 WHERE id = ${x1}`, `UPDATE t SET v = v + 1000 WHERE id = ${x2}`], catQ);
      expect(x.results.every((r) => r.type === "ok")).toBe(true);
      await admin.query(`UPDATE t SET v = v + 5 WHERE id = ${x1}`);
      let release!: () => void;
      const held = new Promise<void>((r) => { release = r; });
      c.net.gate = (m) => (m.method === "abort" ? held : undefined);
      expect(told(await runPipeline(c, x.baton, ["COMMIT"], catQ))).toMatch(/^conflict: /);
      expect(c.backends.get("s1")!.exec(`SELECT count(*) n FROM __intents`)[0]!.n).toBe(1);
      // 続きの 1 シャードの確定は、X の intent で断られる。
      const first = told(await runPipeline(c, t.baton, ["COMMIT"], catQ));
      expect(first).toMatch(/^conflict: /);
      release();
      c.net.gate = () => {};
      await c.settle();
      expect(c.backends.get("s1")!.exec(`SELECT count(*) n FROM __intents`)[0]!.n).toBe(0);
      const again = told(await runPipeline(c, t.baton, ["COMMIT"], catQ));
      if (fault) expect(again).toBe("ok");
      else expect(again).toBe(first);
      expect(await t.delta()).toBe(fault ? 10 : 0);
    }
  });

  it("waits for a running 2PC of the same key before it commits on one shard (the range came back to the home)", async () => {
    // モデルにない形 (M23q は、戻る移動を持たない)。s1 の範囲を丸ごと s2 へ移す。w1 は、s1 (home) を anchor にした 2PC を始め、s2 への
    // prepare が網で止まる。その間に、範囲が s1 へ戻る。w2 は、新しい範囲表で、同じ鍵の 1 シャードの確定を home へ送る。home は、同じ鍵の
    // 2PC の決着を待つ。待たないと (欠陥のスイッチ concurrentDrives)、w2 が鍵 0 で確定した後に、w1 の試みが鍵 0 の中止を記録し、w1 は、
    // 確定した続きに失敗を答える。
    for (const fault of [false, true]) {
      const t = await single(fault ? { faults: { concurrentDrives: true } } : {});
      const whole = { start: t.r1.start, end: t.r1.end };
      await split(t.c, "s1", "s2", { range: whole });
      let release!: () => void;
      const held = new Promise<void>((r) => { release = r; });
      t.c.net.gate = (m) => (m.method === "prepare" ? held : undefined);
      const w1 = runPipeline(t.c, t.baton, ["COMMIT"]);
      await t.c.sleep(20);
      expect(t.c.net.log.filter((m) => m.method === "prepare").length).toBe(1);
      await split(t.c, "s2", "s1", { range: whole });
      const from = t.c.net.log.length;
      const w2 = runPipeline(t.c, t.baton, ["COMMIT"]);
      await t.c.sleep(20);
      expect(commitsSince(t.c, from)).toEqual(["commitLocal@s1"]);
      release();
      t.c.net.gate = () => {};
      const answers = [told(await w1), told(await w2)];
      await t.c.settle();
      if (fault) expect(answers.some((a) => /^conflict: /.test(a))).toBe(true);
      else expect(answers).toEqual(["ok", "ok"]);
      expect(await t.delta()).toBe(10);
    }
  });

  it("a resend later than the change log is refused and never applied twice", async () => {
    // 1 シャードの確定の記録は、変更ログの行で、LOG_RETAIN_MS で消える (2PC の記録は TXN_RETAIN_MS)。消えた後の送り直しは、確かめの
    // 窓の外として断られる。確定した書き込みが 2 度入ることはない。
    const t = await single({ logRetainMs: 200, logGenMs: 20 });
    expect(told(await runPipeline(t.c, t.baton, ["COMMIT"], t.catQ))).toBe("ok");
    for (let i = 0; i < 6; i++) {
      await t.c.sleep(100);
      await t.admin.query(`UPDATE t SET v = v + 0 WHERE id = ${t.rB}`);
    }
    const late = told(await runPipeline(t.c, t.baton, ["COMMIT"], t.catQ));
    expect(late).toMatch(/^conflict: /);
    expect(await t.delta()).toBe(10);
  });
});

describe("an answer of the home that is lost (status)", () => {
  it("a COMMIT refused by a move before the home started the attempt leaves a record the resend can pass", async () => {
    const { c, admin, rA, x1, x2 } = await setupSplitCluster();
    const catQ = await c.catalog();
    const pre = await runPipeline(c, null, ["SAVEPOINT s", `SELECT v FROM t WHERE id = ${rA}`, `UPDATE t SET v = v + 10 WHERE id = ${x1}`, `UPDATE t SET v = v + 10 WHERE id = ${x2}`], catQ);
    // 最初の commit の要求は、home に届く前に、移動の断りで終わる。home には、鍵 0 の記録も実行もない。Worker は決着を尋ね、home は、
    // その理由で鍵 0 の中止を記録する。Worker は鍵 1 で確定し、送り直しは、鍵 0 の記録を越えて、確定と答える。
    let refused = 0;
    c.net.arrive = (m) => {
      if (m.from === "client" && m.method === "commit" && refused++ === 0) throw new Error("migrating: the shard is receiving the range");
    };
    expect(told(await runPipeline(c, pre.baton, ["COMMIT"], catQ))).toBe("ok");
    c.net.arrive = () => {};
    expect(refused).toBe(2);
    expect(c.backends.get("s0")!.exec(`SELECT status, retry FROM __txn ORDER BY txn`)).toEqual([{ status: "aborted", retry: 1 }, { status: "committed", retry: 0 }]);
    expect(told(await runPipeline(c, pre.baton, ["COMMIT"], catQ))).toBe("ok");
    expect(told(await runPipeline(c, pre.baton, ["COMMIT"]))).toBe("ok");
    await c.settle();
    expect([(await valueOf(admin, x1)) - x1 * 10, (await valueOf(admin, x2)) - x2 * 10]).toEqual([10, 10]);
  });

  it("a recorded abort of a move whose answer was lost is followed, not reported as a failure", async () => {
    const { c, admin, rA, x1, x2, r1, cut2 } = await setupSplitCluster();
    const catQ = await c.catalog();
    const pre = await runPipeline(c, null, ["SAVEPOINT s", `SELECT v FROM t WHERE id = ${rA}`, `UPDATE t SET v = v + 10 WHERE id = ${x1}`, `UPDATE t SET v = v + 10 WHERE id = ${x2}`], catQ);
    await split(c, "s1", "s2", { range: { start: cut2, end: r1.end } });
    // 試み 0 は、s1 の `not owner` で中止になり、home が記録する。その答えを失う。Worker は、status で、記録した中止と、次の番号が続いて
    // よいことを知り、範囲表を取り替えて、試み 1 で確定する。
    let lost = 0;
    c.net.reply = (m) => (m.from === "client" && m.method === "commit" && lost++ === 0 ? Promise.reject(new Error("rpc dropped: the answer was lost")) : undefined);
    expect(told(await runPipeline(c, pre.baton, ["COMMIT"], catQ))).toBe("ok");
    c.net.reply = () => {};
    expect(lost).toBe(2);
    expect(told(await runPipeline(c, pre.baton, ["COMMIT"]))).toBe("ok");
    expect(told(await runPipeline(c, pre.baton, ["COMMIT"], catQ))).toBe("ok");
    await c.settle();
    expect([(await valueOf(admin, x1)) - x1 * 10, (await valueOf(admin, x2)) - x2 * 10]).toEqual([10, 10]);
  });
});
