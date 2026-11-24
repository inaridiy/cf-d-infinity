// 未解決 (2026-11-24 に、問題 66 の作業の途中で見つけた。66 とは別の欠陥で、cf17645 にもある): 応答まで返った 2 シャードの確定の後で
// 始まった取引が、その書き込みを見ない。
//
// 順序。
//   1. 取引 W が、s0 (anchor) と s1 に書いて確定する。確定の時刻 c は、anchor が、参加者の prepare の後で決める。anchor は、c を記録して
//      から Worker に答え、参加者への phase 2 (finalize) は、その後で、背景で送る。
//   2. s1 の時計は s0 より遅れていて、W の読み取り時刻 T を見た分しか進んでいない (c は、T から確定までに anchor で経った時間だけ先にある)。
//   3. W の応答の後で始まった取引 R の最初の文が、finalize より先に s1 に届く。その文は W の書いた行に触れないので、s1 は W の intent を
//      決着させず、R の読み取り時刻を、自分の時計 (c より小さい) で決める。
//   4. 別の接続が、R の読んだ行を書く。R が W の行を読むと、s1 は「より新しい確定がある」と知らせるが、R は、読んだ行が変わっているので、
//      読み取り時刻を進められず、スナップショットのまま読む (W の書き込みの前の値)。
// R は、W の応答の後で始まったのに、W より前の時点で読む。直列化可能性は破れていない (R は W の前に並ぶ) が、実時間の順序が破れる。
// 見つけたのは、乱択の検査 test/replay.test.ts の「statement replay with a UNIQUE index that spans shards built during the run」の
// seed 14 (project reference-scans。`a read started after a write was acknowledged, and its result does not include that write`) で、
// 問題 66 の変更が、この順序を、その seed に寄せた (cf17645 では、その seed は通る。seed 41 から 420 の 660 個の実行でも出なかった)。
//
// 不変条件: 応答まで返った書き込みは、その後で始まった取引の読みに含まれる (test/replay.ts の実時間の順序の判定。「取引の読む時点は、
// 最初に触ったシャードの時計で決まる」)。
// 持ち主: 2PC の応答と、参加者が c を知る順 (src/shard/kernel.ts の driveStep の phase 2)、取引の最初の文の時刻の決め方 (execStep)。
import { describe, expect, it } from "vitest";
import { Db } from "../../src/client/db";
import { keyString } from "../../src/keys";
import { ownerOf } from "../../src/routing";
import { SimCluster } from "../sim";

describe("a transaction that starts after an acknowledged two-shard commit", () => {
  it("reads the committed row although its first statement reached a participant before the commit time did", async () => {
    // s1 の時計は 400 ms 遅れている。
    const c = new SimCluster({ shards: 2, skewMs: (id) => (id === "s1" ? -400 : 0) });
    await new Db(c).ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
    const { routing } = await c.catalog();
    const on = (s: string, skip = 0) => {
      for (let i = 1, n = 0; ; i++) if (ownerOf(routing, keyString([BigInt(i)])) === s && n++ === skip) return i;
    };
    const [a, b, other] = [on("s0"), on("s1"), on("s1", 1)];
    await new Db(c).query(`INSERT INTO t VALUES (${a}, 0), (${b}, 0), (${other}, 0)`);
    await c.settle();
    await c.sleep(1000);
    // s1 への finalize を 50 ms 遅らせる (網の遅れ)。
    c.net.gate = (m) => (m.method === "finalize" && m.to === "s1" ? c.sleep(50) : undefined);
    const from = c.net.log.length;
    // W: s0 の行を読んで (anchor は s0 になる)、s0 と s1 の行を書く。確定までに 5 ms 経つ。
    await new Db(c).transaction(async (tx) => {
      await tx.query(`SELECT v FROM t WHERE id = ${a}`);
      await tx.query(`UPDATE t SET v = 1 WHERE id = ${a}`);
      await tx.query(`UPDATE t SET v = 1 WHERE id = ${b}`);
      await c.sleep(5);
    });
    expect(c.net.log.slice(from).filter((m) => m.method === "commit").map((m) => m.to)).toEqual(["s0"]);
    // R: W の応答の後で始まる。最初の文は、s1 の、W が書いていない行を読む。
    const r = await new Db(c, { retries: 0 }).begin();
    await r.query(`SELECT v FROM t WHERE id = ${other}`);
    // 別の接続が、R の読んだ行を書く (R は、読み取り時刻を進められなくなる)。
    await new Db(c).query(`UPDATE t SET v = 9 WHERE id = ${other}`);
    await c.sleep(100);
    const seen = (await r.query(`SELECT v FROM t WHERE id = ${b}`)).rows[0]!.v;
    await r.commit();
    c.net.gate = () => {};
    expect(seen).toBe(1);
  });
});
