// 未解決の問題 66 (docs/design-refresh-across-move.md の「確定の再送と移動 (M23q)」、specs/m23q_resend_id.qnt の
// m23q_today_seq / m23q_today_cont2_seq): Hrana の baton で COMMIT の応答を失い、範囲の移動を挟んで同じ baton から再送すると、
// 別の 2PC ID と別の anchor になり、次の 2 つの誤りが起きる。
//
// 1. noWrongRefusal (確定済みのやり直しを断る):
//    w1 が移動前の古い範囲表 (または 1 回目の移動の後で swaps >= 1 になった ID) で確定した後に、同じ COMMIT を別の接続から再送する。
//    - w2 が新しい範囲表を持っていると、別の 2PC ID (participants の変化、または swaps = 0) になり、anchor の記録を見落とす。
//      再送は古い時点で改めて prepare を走り、w1 自身の書き込みと競合して conflict で断られる。
//    - w2 が移動前の古い範囲表を持っていて、w1 の 1 回目の試み (swaps = 0) が移動先への not owner で中止を記録していたときも、
//      w2 はその古い ID で古い anchor に当たり、記録されていた aborted を受けて conflict で断られる。
// 2. refusalFinal (断った続きが、再送で確定する — CONT2):
//    1 つの SAVEPOINT baton から 2 つの続き b1、b2 を出し、競合で b1 が conflict で断られて利用者に返った後で、書き先や読み先が
//    移動する。その後に w2 が b1 と同じ要求を再送すると、別の 2PC ID になるため b1 の aborted の記録に当たらず、w2 が確定してしまう。
//
// 不変条件: M17 / M23q の noWrongRefusal (確定した続きは再送で BUSY 以外の断りを受けない) と refusalFinal (断りを返した続きは、
// その前後を通じて確定しない)。
// 持ち主: Worker の 2PC ID・anchor の決め方と再送の引き当て (src/client/db.ts、src/shard/kernel.ts)。
// 関係のない未解決の問題 (不変条件 F: 悲観ロックを取った読み・書き込みが移動後に assertInPlace で落ちる) を避けるため、
// SAVEPOINT で開く楽観の baton 取引 (since なし) を使う。
import { describe, expect, it } from "vitest";
import { split } from "../../src/autoscaler";
import { Db } from "../../src/client/db";
import { type Catalog } from "../../src/meta";
import { handlePipeline, type PipelineReq } from "../../src/client/hrana";
import { keyString } from "../../src/keys";
import { regionsOf, SUBSLOTS, tokenOf } from "../../src/routing";
import { SimCluster } from "../sim";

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

async function setupSplitCluster() {
  const c = new SimCluster({ shards: 1 });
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
