// 未解決 (計画書の未解決の問題 37 の続き): 取引が範囲表を取り替えた後で、前の持ち主が移動の前に答えた応答が届くと、その範囲が前の
// 持ち主のものとして記録に残り、誰も書いていないのに、COMMIT が `not owner` で失敗する。
//
//   1. 取引が、s0 に残る行を読む。T = T0。
//   2. 取引が、後で動く行 a の読みを s0 へ送る。s0 は T0 で答える。その応答は、試験が止めておく。
//   3. その間に、s0 の上の半分 (行 a を含む) が s1 へ移る。
//   4. 同じ取引の別の文 (移った別の行の読み) を、並べて流す。s0 は `not owner` で断り、取引は範囲表を取り替えて、文を s1 へ送る。
//      s1 は `moved at m` と答え、取引は、記録した読み (1 の行だけ) が変わっていないことを確かめて、T を m へ進める。
//   5. 止めていた応答を通す。T0 の古い答えなので、取引は使わずに、行 a を s1 で読み直す。捨てた答えの範囲は、s0 のものとして記録に
//      残っている (範囲は、応答が届いたときに記録する)。
//   6. 取引が、s0 に残る行を書いて COMMIT する。誰も、取引が読んだ行を書いていない。
//
// いまのコード (foundation-4 の e4190e4) は、確定の検証で、行 a の範囲を、記録したシャード s0 へ送る。s0 は、手放した範囲の確かめを
// `not owner` で断り、COMMIT が `conflict: not owner: s1` で失敗する。分割がなければ、同じ取引は確定する (AGENTS.md の規則 4)。
// 1 つの取引の文を並べて流す形は、Service Binding の取引 (src/entrypoint.ts の RemoteTx) で起きる。
// 取引の T は s1 の到着以降なので、範囲を s1 へ送れば、s1 は自分の記録で確かめに答えられる (test/check-below-arrival.test.ts の 2 つ目)。
// 不変条件: 読んだ範囲は、確かめと確定に送るときに、いまの範囲表で分け直す。範囲表を取り替えた後に届いた応答の範囲も、同じである
// (docs/design-refresh-across-move.md の「3 回目の実装の規則」の不変条件 A の 5 つ目の規則)。持ち主は、Worker の文の実行と確定。
import { describe, expect, it } from "vitest";
import { split } from "../../src/autoscaler";
import { Db } from "../../src/client/db";
import { keyString } from "../../src/keys";
import { REGION_TOKENS, SUBSLOTS, tokenOf } from "../../src/routing";
import type { ExecReq } from "../../src/types";
import { SimCluster } from "../sim";

const ROWS = 40;
const key = (id: number) => keyString([BigInt(id)]);
const ids = Array.from({ length: ROWS }, (_v, i) => i + 1);
const token = (id: number) => tokenOf(key(id), key(id));
const HALF = Math.floor(REGION_TOKENS / 2 / SUBSLOTS) * SUBSLOTS;
const stay = ids.filter((id) => token(id) < HALF);
const moving = ids.filter((id) => token(id) >= HALF);
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message);

describe("a transaction that took a newer range table before an answer of the old owner arrived", () => {
  it("commits when nobody wrote the rows it read", async () => {
    const c = new SimCluster({ shards: 1 });
    const admin = new Db(c);
    await admin.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
    await admin.query(`INSERT INTO t VALUES ${ids.map((i) => `(${i}, ${i})`).join(", ")}`);
    const tx = await new Db(c, { retries: 0 }).begin();
    await tx.query("SELECT v FROM t WHERE id = ?", [BigInt(stay[1]!)]);
    const T0 = tx.T!;

    // 動く行 a の読みの応答を止める。
    let release!: () => void;
    const held = new Promise<void>((done) => (release = done));
    let holding = false;
    c.net.reply = (m) => {
      if (!holding && m.from === "client" && m.to === "s0" && m.method === "exec" && (m.req as ExecReq).params?.[0] === BigInt(moving[0]!)) {
        holding = true;
        return held;
      }
      return undefined;
    };
    const pending = tx.query("SELECT v FROM t WHERE id = ?", [BigInt(moving[0]!)]);
    for (let i = 0; i < 200 && !holding; i++) await c.sleep(5);
    expect(holding).toBe(true);
    await split(c, "s0", "s1", { range: { start: HALF, end: REGION_TOKENS } });

    // 同じ取引の別の文。取引の範囲表を取り替え、T を移動の時刻へ進める。
    expect((await tx.query("SELECT v FROM t WHERE id = ?", [BigInt(moving[1]!)])).rows).toEqual([{ v: moving[1]! }]);
    expect(tx.T!).toBeGreaterThan(T0);
    release();
    expect((await pending).rows).toEqual([{ v: moving[0]! }]);

    await tx.query("UPDATE t SET v = v + 100 WHERE id = ?", [BigInt(stay[0]!)]);
    expect(await outcome(tx.commit())).toBe("ok");
    expect((await new Db(c).query("SELECT v FROM t WHERE id = ?", [BigInt(stay[0]!)])).rows).toEqual([{ v: stay[0]! + 100 }]);
  });
});
