// 前の持ち主に尋ねている間に、範囲が出て行って戻り、戻る移動の受け取りがまだ終わっていないとき、新しい持ち主は文を断っていた
// (`conflict: group not arrived`。未解決の問題 65)。断る理由は移動だけである (計画書の規則 4)。2026-11-18 から、同期区間の入口は、まだ届いて
// いないグループに当たったら尋ね直させ、呼び出し側は、グループの到着の待ちからやり直す (docs/design-refresh-across-move.md の「期限と入口の
// 尋ね直し (2026-11-18)」の 6、モデル M23p の ENTER_NA = 1)。欠陥のスイッチ enterRefusesUnarrived は、競合で断る (m23p_enter_today_read)。
// test/open/ から移した。
//
// 見つけたのは生成器 11 (test/history.test.ts の「generator 11」の relentless) の seed 83 と 163 である (seed 1 から 200 のうち。どちらも、
// この再現を書いた日の Worker の変更の前のコードでも落ちる)。止めた Worker の exec の宛先の範囲を、止めている間に動かすので、取引の文が、
// 受け持ち始める前の行を前の持ち主に尋ねている間に (不変条件 B と D の historyRead)、範囲が別のシャードへ出て、また戻ってくる。
// 尋ねの答えが返った後、同期区間の入口 (enter) は、先に所有を確かめ (assertOwned)、戻る移動のまだ届いていないグループを
// `group not arrived` で断る。その後ろにある、受け取りの記録が変わったことの確かめ (不変条件 C、M23g の RECHECK) まで届かない。
// RECHECK まで届けば、Reask で、呼び出し側が、グループの到着の待ち (arrive) と尋ねをやり直せる。
//
// 持ち主はシャード (src/shard/kernel.ts の enter と notOwned)。不変条件 C の、受け取り中の形である。Worker は、`group not arrived` を、
// ほかの競合と同じに、取引の失敗として返す (やり直さない。シャードは、この断りを出さないことを約束しているので、Worker で隠さない)。
//
// 舞台は test/old-read-replays.test.ts の m23g_red_no_recheck と同じである。初めのシャードは s0 と s1 で、表 t(id, v) に 40 行を入れる。
// K2 は s0 の行で、s0 の範囲の全体と一緒に s2 へ動き、s0 へ戻り、また s2 へ動く。3 回目の移動の pull を止めて、s2 を受け取り中にしておく。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { keyString } from "../src/keys";
import { ownerOf, type Interval } from "../src/routing";
import type { Faults } from "../src/types";
import { SimCluster, type Rpc } from "./sim";

const ROWS = 40;
const ids = Array.from({ length: ROWS }, (_v, i) => i + 1);
const key = (id: number) => keyString([BigInt(id)]);
const outcome = (p: Promise<unknown>) => p.then((v) => ({ ok: v }), (e: Error) => ({ err: e.message }));

async function seeded(faults?: Faults) {
  const c = new SimCluster({ shards: 2, faults });
  const db = new Db(c);
  await db.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO t VALUES ${ids.map((i) => `(${i}, ${i})`).join(", ")}`);
  const { routing } = await c.catalog();
  const r = routing.ranges.find((x) => x.shard === "s0")!;
  const whole: Interval = { start: r.start, end: r.end };
  const [K2] = ids.filter((id) => ownerOf(routing, key(id)) === "s0");
  const [B, D] = ids.filter((id) => ownerOf(routing, key(id)) === "s1");
  return { c, whole, K2: K2!, B: B!, D: D! };
}

async function move(c: SimCluster, from: string, to: string, range: Interval): Promise<void> {
  expect(await outcome(split(c, from, to, { range }).then(() => "moved"))).toEqual({ ok: "moved" });
  for (let i = 0; i < 400 && (await c.moves()).length > 0; i++) await c.sleep(20);
  expect(await c.moves()).toEqual([]);
}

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

/**
 * 取引 X が s1 の行 B と D を読んで T を決める (別の接続が D を T の後に書いて、X が T を進められないようにする。m23g_red_no_recheck と同じ)。
 * K2 の範囲を s2 へ動かした後、X が文 stmt を出す。s2 は、T が受け持ち始める前なので、s0 に尋ねる。その答えを止めている間に、範囲を s0 へ
 * 戻し、また s2 へ動かし始める (s2 の pull を止める)。答えを放して、文の結果を返す。
 */
async function scenario(stmt: (x: Awaited<ReturnType<Db["begin"]>>, K2: number) => Promise<unknown>, faults?: Faults) {
  const s = await seeded(faults);
  const x = await new Db(s.c, { retries: 0 }).begin();
  await x.query("SELECT v FROM t WHERE id = ?", [s.B]);
  await x.query("SELECT v FROM t WHERE id = ?", [s.D]);
  await new Db(s.c).query("UPDATE t SET v = ? WHERE id = ?", [-400, s.D]);
  await s.c.sleep(20);
  await move(s.c, "s0", "s2", s.whole);
  const answer = hold(s.c, "reply", (m) => m.method === "historyRead" && m.from === "s2" && m.to === "s0");
  const result = outcome(stmt(x, s.K2));
  await until(s.c, "s0 answered s2's first ask", () => answer.held() > 0);
  await move(s.c, "s2", "s0", s.whole);
  const pulls = hold(s.c, "gate", (m) => m.method === "pull" && m.from === "s2");
  const back = split(s.c, "s0", "s2", { range: s.whole });
  void back.catch(() => undefined);
  await until(s.c, "s2 is receiving the range again", () => pulls.held() > 0);
  answer.release();
  // 直ったシャードは、グループの到着を待ち、尋ね直す。止めた pull を、結果を待たずに放す (放さないと、正しく待つ文が終わらない)。
  await Promise.race([result, s.c.sleep(50)]);
  pulls.release();
  const r = await result;
  await back.catch(() => undefined);
  return r;
}

describe("a statement whose ask to the former owner outlasts a move away and a move back that is still being received", () => {
  it("a read at T answers the row as of T", async () => {
    const r = await scenario((x, K2) => x.query("SELECT v FROM t WHERE id = ?", [K2]).then((q) => q.rows));
    expect(r).toEqual({ ok: [{ v: (await seeded()).K2 }] });
  });
  it("a write of the row is applied (nobody else wrote it)", async () => {
    const r = await scenario((x, K2) => x.query("UPDATE t SET v = ? WHERE id = ?", [-7, K2]).then((q) => q.changes));
    expect(r).toEqual({ ok: 1 });
  });
  // 入口の尋ね直しを外すと、誰も書いていない行の読みと書き込みが、移動だけで失敗する (m23p_enter_today_read の placementIndependent)。
  it("put back enterRefusesUnarrived: the read fails with group not arrived (m23p_enter_today_read)", async () => {
    const r = await scenario((x, K2) => x.query("SELECT v FROM t WHERE id = ?", [K2]).then((q) => q.rows), { enterRefusesUnarrived: true });
    expect(r).toEqual({ err: expect.stringMatching(/^conflict: group not arrived: /) });
  });
  it("put back enterRefusesUnarrived: the write fails with group not arrived", async () => {
    const r = await scenario((x, K2) => x.query("UPDATE t SET v = ? WHERE id = ?", [-7, K2]).then((q) => q.changes), { enterRefusesUnarrived: true });
    expect(r).toEqual({ err: expect.stringMatching(/^conflict: group not arrived: /) });
  });
});
