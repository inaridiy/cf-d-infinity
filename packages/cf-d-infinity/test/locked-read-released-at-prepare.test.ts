// 2026-11-18 まで未解決だった (問題 64。広げた生成器 8 が分割なしで見つけた。seed 4、11、34、59、71、82): BEGIN IMMEDIATE の取引が、ある行を
// 主キーで読んで行ロックを取り、そのシャードが 2PC の anchor でない参加者になると、COMMIT が `refresh: span changed` の競合で失敗した。
// 行が 1 つのシャードにあれば通る。
//
// 不変条件: 計画書の不変条件 13 (文の成否は、行の置き場所とシャードの数で変わらない) と規則 4。直列化可能性は破れない (取引が中止する)。
// 範囲の移動は要らない (不変条件 F ではない)。
// 持ち主: シャードの 2PC の prepare (src/shard/kernel.ts の prepareSync)。確かめた後に取引の行ロックを全部放していた。書いた行は intent が
// 守るが、ロックを取って読んだだけの行は、何も守らなかった。いまは、intent を置いた行のロックだけを放す (M24d の KEEP_LOCKS。intent の
// ない行は、形 (1) の「prepare は行ロックを放さない」。確定の適用、取引の終わりの unlock、lease の期限で放す)。欠陥のスイッチ
// prepareReleasesLocks は、前の形に戻す。
//
// 順序。取引 L は、シャード s0 の行 X を BEGIN IMMEDIATE の主キーの読みでロックし、シャード s1 の 2 行 Z をロックして読み、s1 の行 Y を書く。
// Worker は、書いていない読みの範囲の多い参加者 (s1) を anchor にする。別の接続の W が X を書こうとして、L のロックを待つ。L が COMMIT する。
// anchor が s0 に prepare を送ると、s0 は L の読みを確かめる。前は、ここで L のロックを放し、X には intent がないので、待っていた W が X を
// 書いて確定し、anchor が確定の時刻を決めた後に L が読んだ範囲を s0 に確かめさせると (prepare の時刻から確定の時刻まで)、s0 は W の
// 書き込みを見つけて、L を中止させた。行が 1 つのシャードにあれば、確定は 1 歩で済み、W は L の後で書く。SQLite でも、BEGIN IMMEDIATE の
// 取引の COMMIT は、待っている書き手に負けない (W は busy_timeout まで待つ)。X のシャードが anchor なら (anchor は最後に prepare する)、起きない。
import { describe, expect, it } from "vitest";
import { Db } from "../src/client/db";
import { keyString } from "../src/keys";
import { ownerOf } from "../src/routing";
import type { Faults } from "../src/types";
import { SimCluster } from "./sim";

const ROWS = 30;
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message);

/**
 * L が X をロックして読み、ほかの 2 行 Z をロックして読み、ほかの行 Y を書き、W が X を待つ間に COMMIT する。shards は、クラスタのシャードの数。
 * 2 シャードでは、Z と Y を、X と別のシャードに置く。Worker は、書いていない読みの範囲の多い参加者を anchor にするので、anchor は Z と Y の
 * シャードになり、X のシャードは、先に prepare する参加者になる (anchor は最後に prepare するので、確定の後の確かめが要らない)。
 */
async function run(shards: number, faults?: Faults) {
  const c = new SimCluster({ shards, ...(faults ? { faults } : {}) });
  const db = new Db(c);
  await db.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO a VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
  await c.settle();
  const { routing } = await c.catalog();
  const own = (id: number) => ownerOf(routing, keyString([BigInt(id)]));
  const X = 1;
  const ids = Array.from({ length: ROWS - 1 }, (_v, i) => i + 2);
  const others = shards === 1 ? ids : ids.filter((id) => own(id) !== own(X));
  const [Z1, Z2, Y] = others as [number, number, number];
  const L = new Db(c, { retries: 0 });
  await L.query("BEGIN IMMEDIATE");
  const read = (await L.query("SELECT v FROM a WHERE id = ?", [X])).values;
  await L.query("SELECT v FROM a WHERE id = ?", [Z1]);
  await L.query("SELECT v FROM a WHERE id = ?", [Z2]);
  await L.query("UPDATE a SET v = v + 1 WHERE id = ?", [Y]);
  let wDone = false;
  const w = outcome(new Db(c).query("UPDATE a SET v = v * 10 WHERE id = ?", [X])).then((x) => {
    wDone = true;
    return x;
  });
  await c.sleep(500);
  const wWaited = !wDone;
  const commit = await outcome(L.query("COMMIT"));
  const wOut = await w;
  const x = (await db.query("SELECT v FROM a WHERE id = ?", [X])).values;
  return { read, wWaited, commit, w: wOut, x, separate: own(X) !== own(Y) && own(Y) === own(Z1) && own(Y) === own(Z2) };
}

describe("a BEGIN IMMEDIATE transaction that read a row under a lock on a shard that is not its 2PC anchor", () => {
  const WANT = { read: [[10n]], wWaited: true, commit: "ok", w: "ok", x: [[100n]] };

  it("commits, and the writer that waited for its lock writes after it, as when both rows are on one shard", async () => {
    expect(await run(1)).toEqual({ ...WANT, separate: false });
    expect(await run(2)).toEqual({ ...WANT, separate: true });
  });

  it("loses the COMMIT to the waiting writer on two shards with prepareReleasesLocks (the form before 2026-11-18)", async () => {
    const r = await run(2, { prepareReleasesLocks: true });
    expect({ commit: r.commit, w: r.w, x: r.x }).toEqual({ commit: expect.stringMatching(/refresh: span changed/), w: "ok", x: [[100n]] });
  });
});
