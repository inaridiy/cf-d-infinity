// 溜めた書き込みを行ごとに持ち、宛先を使うたびに引く規則 (docs/design-refresh-across-move.md の「Worker 側の残り (2026-11-17)」の 1、
// モデル specs/m23k_rehome_writes.qnt) の、決まった順の再生。M23k の赤ごとに、その形を戻す欠陥のスイッチ (src/client/db.ts の ClientFaults) を
// 入れると落ちることを確かめる。
//
// 新しい持ち主は、受け持ち始めた時刻より前の T の読みと確かめを、いまのシャードでは断る (不変条件 B と D は、まだない)。M23k のモデルは、
// 約束どおりに答えるシャードを置く。ここでは、誰も動いた行を書かない場面に限って、シャードの欠陥のスイッチ servePastMove で、その答えを
// 真似る (test/rehomed-checks.test.ts と同じ使い方。新しい持ち主が受け取った行は、T の時点の行である)。
//   1. m23k_red_at_follow (writesByShard): 取り替えるときに分け直すと、savepoint の写しが、溜めたシャードの鍵を残す。`ROLLBACK TO` の後の
//      文が、動いた行の自分の書き込みを見ない。もう 1 本の道 (baton) は test/baton-own-write-across-split.test.ts。
//   2. m23k_red_commit_only (rehomeAtCommitOnly): 確定のときだけ分け直すと、取り替えた後の文の overlay が、動いた行の自分の書き込みを落とす。
//   3. m23k_red_no_buffer_check (writesByShard と noBufferCheck): 範囲表が取り替わった後に届いた書き込みの応答が、手放したシャードの鍵で溜まる。
//      noBufferCheck だけでは欠陥でない (行ごとに溜めるので。m23k_green は、溜める前の確かめなしで確かめた)。
//   4. m23k_red_since (rehomedWriteFromNow): 分け直した書き込みの確かめの下限を、分け直した時刻にすると、T から移動までの、前の持ち主での
//      別の接続の書き込みを、新しい持ち主の検証が見ない。新しい持ち主は、受け持ち始める前の窓を前の持ち主に尋ねる (不変条件 D、2026-11-18)。
//      正しい形では、その書き込みが見つかって、確定が断られる。スイッチの再生は、確定が新しい持ち主へ運ぶ下限 (要求の中身) を確かめる
//      (guard-only)。書き込みの文は、書いた行を読んだ範囲も記録し、その範囲は T から確かめられるので、スイッチだけでは書き込みは失われない。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db, type ClientFaults } from "../src/client/db";
import { keyString } from "../src/keys";
import { ownerOf, SUBSLOTS, tokenOf } from "../src/routing";
import type { Change, Faults } from "../src/types";
import { SimCluster } from "./sim";

const ROWS = 40;
const key = (id: number) => keyString([BigInt(id)]);
const outcome = <T>(p: Promise<T>) => p.then((v) => ({ ok: v as unknown }), (e: Error) => ({ err: e.message }));

async function scene(clientFaults: ClientFaults = {}, faults: Faults = { servePastMove: true }) {
  const c = new SimCluster({ shards: 1, clientFaults, faults });
  const admin = new Db(c);
  await admin.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await admin.query(`INSERT INTO t VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${i + 1})`).join(", ")}`);
  const r = (await c.catalog()).routing.ranges.find((x) => x.shard === "s0")!;
  const cut = Math.floor((r.start + r.end) / 2 / SUBSLOTS) * SUBSLOTS;
  const ids = Array.from({ length: ROWS }, (_v, i) => i + 1);
  const moving = ids.find((id) => tokenOf(key(id), key(id)) >= cut)!;
  const staying = ids.find((id) => tokenOf(key(id), key(id)) < cut)!;
  return { c, moving, staying, splitIt: () => split(c, "s0", "s1", { range: { start: cut, end: r.end } }) };
}

describe("m23k_red_at_follow: a savepoint copy keeps the rows it copied, not the shards they were on", () => {
  const run = async (f: ClientFaults) => {
    const { c, moving, staying, splitIt } = await scene(f);
    const tx = await new Db(c, { retries: 0 }).begin();
    await tx.query("UPDATE t SET v = v + 100 WHERE id = ?", [BigInt(moving)]);
    await tx.query("UPDATE t SET v = v + 100 WHERE id = ?", [BigInt(staying)]);
    tx.savepoint("s");
    await splitIt();
    expect(ownerOf((await c.catalog()).routing, key(moving))).toBe("s1");
    // 前の範囲表の持ち主 (s0) に断られ、取引の範囲表を取り替えて、s1 で計画し直す。
    const bumped = await outcome(tx.query("UPDATE t SET v = v + 1 WHERE id = ? RETURNING v", [BigInt(moving)]).then((r) => r.rows));
    tx.rollbackTo("s");
    const read = await outcome(tx.query("SELECT v FROM t WHERE id = ?", [BigInt(moving)]).then((r) => r.rows));
    const committed = await outcome(tx.commit());
    const after = (await new Db(c).query("SELECT id, v FROM t WHERE id IN (?, ?) ORDER BY id", [BigInt(moving), BigInt(staying)])).rows;
    return { bumped, read, committed, after, moving, staying };
  };
  it("answers from the new owner with its own write after ROLLBACK TO, and commits both rows", async () => {
    const r = await run({});
    expect(r.bumped).toEqual({ ok: [{ v: r.moving + 101 }] });
    expect(r.read).toEqual({ ok: [{ v: r.moving + 100 }] });
    expect(r.committed).toEqual({ ok: undefined });
    expect(r.after).toEqual([{ id: r.moving, v: r.moving + 100 }, { id: r.staying, v: r.staying + 100 }].sort((a, b) => a.id - b.id));
  });
  it("loses its own write after ROLLBACK TO with writesByShard", async () => {
    const r = await run({ writesByShard: true });
    expect(r.read).not.toEqual({ ok: [{ v: r.moving + 100 }] });
  });
});

describe("m23k_red_commit_only: a statement after the routing table was swapped sends its own write to the new owner", () => {
  const run = async (f: ClientFaults) => {
    const { c, moving, splitIt } = await scene(f);
    const tx = await new Db(c, { retries: 0 }).begin();
    await tx.query("UPDATE t SET v = v + 100 WHERE id = ?", [BigInt(moving)]);
    await splitIt();
    const bumped = await outcome(tx.query("UPDATE t SET v = v + 1 WHERE id = ? RETURNING v", [BigInt(moving)]).then((r) => r.rows));
    const committed = await outcome(tx.commit());
    const after = (await new Db(c).query("SELECT v FROM t WHERE id = ?", [BigInt(moving)])).rows;
    return { bumped, committed, after, moving };
  };
  it("sees its own write at the new owner and commits once", async () => {
    const r = await run({});
    expect(r.bumped).toEqual({ ok: [{ v: r.moving + 101 }] });
    expect(r.committed).toEqual({ ok: undefined });
    expect(r.after).toEqual([{ v: r.moving + 101 }]);
  });
  it("answers without its own write with rehomeAtCommitOnly", async () => {
    const r = await run({ rehomeAtCommitOnly: true });
    expect(r.bumped).not.toEqual({ ok: [{ v: r.moving + 101 }] });
  });
});

describe("m23k_red_no_buffer_check: a write answered by the old owner arrives after the routing table was swapped", () => {
  // 書き込みの文の応答を止めている間に、行が s1 へ動き、取引の範囲表が取り替わる (M23k の swapOther。T を進める確かめ、計画の途中の読み、
  // 並んだ別の文が取り替える形の代わりに、試験が Txn.follow を呼ぶ)。
  const run = async (f: ClientFaults) => {
    const { c, moving, splitIt } = await scene(f);
    const tx = await new Db(c, { retries: 0 }).begin();
    await tx.query("SELECT v FROM t WHERE id = ?", [BigInt(moving)]);
    let held: (() => void) | null = null;
    const release = new Promise<void>((r) => (held = r));
    let hold = true;
    c.net.reply = (m) => {
      if (!hold || m.from !== "client" || m.method !== "exec" || !/^UPDATE/.test((m.req as { sql: string }).sql)) return undefined;
      hold = false;
      return release;
    };
    const writing = outcome(tx.query("UPDATE t SET v = v + 100 WHERE id = ?", [BigInt(moving)]));
    for (let i = 0; i < 200 && hold; i++) await c.sleep(1);
    expect(hold).toBe(false);
    await splitIt();
    tx.follow(await c.catalog());
    held!();
    const wrote = await writing;
    const read = await outcome(tx.query("UPDATE t SET v = v + 1 WHERE id = ? RETURNING v", [BigInt(moving)]).then((r) => r.rows));
    await outcome(tx.commit());
    return { wrote, read, moving };
  };
  it("sees the write at the new owner", async () => {
    const r = await run({});
    expect(r.wrote).toEqual({ ok: expect.anything() });
    expect(r.read).toEqual({ ok: [{ v: r.moving + 101 }] });
  });
  it("still sees it without the check before buffering, since writes are kept by row (noBufferCheck alone is not a defect)", async () => {
    const r = await run({ noBufferCheck: true });
    expect(r.read).toEqual({ ok: [{ v: r.moving + 101 }] });
  });
  it("loses it with writes kept by shard and no check before buffering (writesByShard and noBufferCheck)", async () => {
    const r = await run({ writesByShard: true, noBufferCheck: true });
    expect(r.read).not.toEqual({ ok: [{ v: r.moving + 101 }] });
  });
});

describe("m23k_red_since: a rehomed write keeps the lower bound of its check", () => {
  // 取引は、動く行を T で読んで書く。別の接続が、T の後、分割の前に、同じ行を s0 で書いて確定する。分割の後の COMMIT は、その行の書き込みを
  // 新しい持ち主 s1 へ送る。s1 は、T からの確かめの窓のうち、受け持ち始める前の部分を、前の持ち主 s0 に尋ねて (不変条件 D)、別の接続の書き込みを
  // 見つけ、確定を断る。分け直した書き込みの下限を、分け直した時刻にすると (rehomedWriteFromNow)、s1 は、その書き込みを見ずに確定させ、
  // 別の接続の書き込みが失われる。
  const run = async (f: ClientFaults) => {
    const { c, moving, splitIt } = await scene(f, {});
    const tx = await new Db(c, { retries: 0 }).begin();
    await tx.query("UPDATE t SET v = v + 100 WHERE id = ?", [BigInt(moving)]);
    const T = tx.T!;
    await new Db(c).query("UPDATE t SET v = v + 1000 WHERE id = ?", [BigInt(moving)]);
    await splitIt();
    const sent: Change[] = [];
    c.net.gate = (m) => {
      if (m.to === "s1" && (m.method === "commitLocal" || m.method === "prepare")) sent.push(...((m.req as { writes: Change[] }).writes ?? []));
      return undefined;
    };
    const committed = await outcome(tx.commit());
    const after = (await new Db(c).query("SELECT v FROM t WHERE id = ?", [BigInt(moving)])).rows;
    return { sent, T, committed, after, moving };
  };
  it("refuses the commit: the new owner asks the former owner about the window from T", async () => {
    const r = await run({});
    expect(r.sent.map((w) => w.pk)).toEqual([key(r.moving)]);
    expect(r.sent.every((w) => w.since === undefined || w.since <= r.T)).toBe(true);
    expect(r.committed).toEqual({ err: expect.stringMatching(/^conflict/) });
    expect(r.after).toEqual([{ v: r.moving + 1000 }]);
  });
  // guard-only。書き込みの文は、書いた行を T で読んだ範囲も記録し、その範囲は、分け直しても T から確かめる (rehomeSpans)。だから、スイッチを
  // 入れても、この取引は、範囲の確かめで断られる。確かめるのは、確定が新しい持ち主へ運ぶ書き込みの下限である。
  it("sends the moved row's write with a lower bound after T with rehomedWriteFromNow (the row's read span still catches the write)", async () => {
    const r = await run({ rehomedWriteFromNow: true });
    expect(r.sent.some((w) => w.since !== undefined && w.since > r.T)).toBe(true);
    expect(r.committed).toEqual({ err: expect.stringMatching(/^conflict/) });
  });
});
