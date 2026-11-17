// 未解決: 取引の最初の 2 つの文を並べて流すと、取引の読み取り時刻 T が、どの確かめも通らずに、片方の文の読んだ時刻より後になる。
// 取引は、古い値を読んだまま、確定する (直列化可能でない。AGENTS.md の規則 5)。範囲の移動は要らない。
//
// 取引の T は、最初の読みが決める。T を後へ進めてよいのは、それまでの読みが変わっていないことを確かめたときだけである (Txn.advance)。
// 確定の検証は、行ロックなしで読んだ範囲を、取引の T から確かめる。読んだ時刻が T より前の答えがあると、その間の書き込みを見落とす。
// いまのコード (foundation-4 の b33d1e9) には、確かめなしに T と読んだ時刻が食い違う道が 2 つある。どちらも、T がまだ決まっていない間に、
// 2 つの文が並ぶ形である。
//   1 つ目 (pickT): 複数のシャードを読む文は、送る前に、対象のシャードの時計を尋ねて T を決める (ReadScope.pickT)。尋ねている間に、
//     並んだ別の文が T を決めて読んでいても、時計の答えで T を上書きする。
//   2 つ目 (最初の読みが 2 つ): 時点を付けずに送った読みは、シャードが選んだ時刻で答える。2 つの文がそれぞれ別のシャードへ送ると、
//     読んだ時刻が 2 つでき、T は、先に届いた答えの時刻になる。後から届いた答えは、T と違う時刻の答えのまま使われる
//     (Txn.conflicting の「並べて出さない」が避けているのと同じ形を、利用者の文が作る)。
// 1 つの取引の文を並べて流す形は、Service Binding の取引 (src/entrypoint.ts の RemoteTx) で起きる。
// 不変条件: 1 つの取引の、行ロックなしで読んだ答えは、どれも取引の T の答えである。T は、確かめ (Txn.advance) でだけ進む
// (計画書の不変条件 1。docs/design-refresh-across-move.md の「3 回目の実装の規則」の不変条件 A の 4 つ目の規則、M19 の SAME_T)。
// 持ち主は、Worker の文の実行 (ReadScope.pickT、Txn.call)。この規則は、読んだ範囲をいまの持ち主へ分け直す規則の前提でもある
// (新しい持ち主は、所有を取引の T で確かめる。test/check-below-arrival.test.ts)。
import { describe, expect, it } from "vitest";
import { Db } from "../../src/client/db";
import { keyString } from "../../src/keys";
import { REGION_TOKENS, SUBSLOTS, tokenOf } from "../../src/routing";
import type { ExecReq } from "../../src/types";
import { SimCluster, type Rpc } from "../sim";

const ROWS = 40;
const key = (id: number) => keyString([BigInt(id)]);
const ids = Array.from({ length: ROWS }, (_v, i) => i + 1);
const token = (id: number) => tokenOf(key(id), key(id));
const HALF = Math.floor(REGION_TOKENS / 2 / SUBSLOTS) * SUBSLOTS;
const onS0 = ids.filter((id) => token(id) < HALF);
const onS1 = ids.filter((id) => token(id) >= HALF);
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message);

async function seeded(): Promise<SimCluster> {
  const c = new SimCluster({ shards: 2 });
  const db = new Db(c);
  await db.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO t VALUES ${ids.map((i) => `(${i}, ${i})`).join(", ")}`);
  return c;
}
/** 条件に合う RPC の要求 (gate) か応答 (reply) を、放すまで全部止める。 */
function hold(c: SimCluster, on: "gate" | "reply", match: (m: Rpc) => boolean): { held: number; release: () => void } {
  let open!: () => void;
  const wait = new Promise<void>((done) => (open = done));
  const state = { held: 0, release: () => open() };
  let released = false;
  wait.then(() => (released = true));
  const prior = c.net[on];
  c.net[on] = (m) => {
    if (!released && match(m)) {
      state.held++;
      return wait;
    }
    return prior(m);
  };
  return state;
}
const until = async (c: SimCluster, what: string, cond: () => boolean) => {
  for (let i = 0; i < 400 && !cond(); i++) await c.sleep(5);
  expect(cond(), what).toBe(true);
};

describe("the read time of a transaction whose first two statements run concurrently", () => {
  it("is not moved, without a check, by a statement that asked the shards' clocks before another statement read (pickT)", async () => {
    // 1. 取引の最初の文 (全表の和) が、s0 と s1 の時計を尋ねる。その要求は、試験が止めておく。
    // 2. 並べて流した別の文が、s0 の行 r を読む。T = Ta。
    // 3. 別の接続が、行 r を書き換える。
    // 4. 時計の要求を通す。最初の文は、時計の答えで T を決めて、全表を読む。
    // 5. 取引が、読んだ r の値を別の行へ書いて COMMIT する。r は、取引が読んだ後に書き換えられているので、競合で断られなければならない。
    const c = await seeded();
    const [r, other] = onS0 as [number, number];
    const total = (ROWS * (ROWS + 1)) / 2;
    const tx = await new Db(c, { retries: 0 }).begin();
    const clocks = hold(c, "gate", (m) => m.from === "client" && m.method === "now");
    const summed = tx.query("SELECT sum(v) AS s FROM t").then((x) => x.rows[0]!.s as number, (e: Error) => `error ${e.message}`);
    await until(c, "the first statement asked both shards for their clocks", () => clocks.held === 2);
    const seen = (await tx.query("SELECT v FROM t WHERE id = ?", [BigInt(r)])).rows[0]!.v as number;
    const Ta = tx.T!;
    await new Db(c).query("UPDATE t SET v = v + 100 WHERE id = ?", [BigInt(r)]);
    c.time += 10;
    clocks.release();
    const sum = await summed;
    await tx.query("UPDATE t SET v = ? WHERE id = ?", [BigInt(seen), BigInt(other)]);
    const commit = await outcome(tx.commit());
    // 取引の 2 つの読みは、同じ時刻の答えである (和は、r を書き換える前の和か、書き換えた後の和で、後なら r も後の値で読み直している)。
    expect({ seen, sum, moved: tx.T! > Ta }).toEqual({ seen: r, sum: total, moved: false });
    expect(commit).toMatch(/^conflict/);
  });

  it("is the read time of every answer: an answer read at another time is read again", async () => {
    // 1. 取引の最初の文が、s0 の行 r を読む。s0 は、自分の選んだ時刻 Ta で答える。その応答は、試験が止めておく。
    // 2. 別の接続が、行 r を書き換える。
    // 3. 並べて流した別の文が、s1 の行を読む。s1 は、書き換えより後の時刻 Tb で答える。T = Tb。
    // 4. 止めていた応答を通す。Ta の答え (書き換える前の値) で、T (Tb) の答えではない。
    // 5. 取引が、読んだ r の値を s1 の行へ書いて COMMIT する。
    const c = await seeded();
    const r = onS0[0]!;
    const [q, target] = onS1 as [number, number];
    const tx = await new Db(c, { retries: 0 }).begin();
    const answer = hold(c, "reply", (m) => m.from === "client" && m.to === "s0" && m.method === "exec" && (m.req as ExecReq).params?.[0] === BigInt(r));
    const first = tx.query("SELECT v FROM t WHERE id = ?", [BigInt(r)]).then((x) => x.rows[0]!.v as number);
    await until(c, "s0 answered the first statement", () => answer.held === 1);
    await new Db(c).query("UPDATE t SET v = v + 100 WHERE id = ?", [BigInt(r)]);
    c.time += 10;
    expect((await tx.query("SELECT v FROM t WHERE id = ?", [BigInt(q)])).rows).toEqual([{ v: q }]);
    answer.release();
    const seen = await first;
    await tx.query("UPDATE t SET v = ? WHERE id = ?", [BigInt(seen), BigInt(target)]);
    const commit = await outcome(tx.commit());
    // 取引の T は、r の書き換えより後である。r を T で読み直していれば、書き換えた後の値を見て、確定する。書き換える前の値を使ったなら、
    // 確定は競合で断られなければならない。
    if (seen === r) expect(commit).toMatch(/^conflict/);
    else expect({ seen, commit }).toEqual({ seen: r + 100, commit: "ok" });
  });
});
