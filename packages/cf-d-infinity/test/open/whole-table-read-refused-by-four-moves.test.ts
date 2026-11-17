// 未解決: 取引の 1 つの文が、範囲の移動で 4 回続けて断られると、文が `not owner` で失敗する。誰も書いていないので、文は答えなければ
// ならない (AGENTS.md の規則 4。docs/sql-language.md の「取引」は、`not owner` で失敗することはない、と約束している)。
//
// 取引の文は、シャードに範囲の移動で断られると、範囲表を取り替えて計画し直す (src/client/db.ts の Txn.reroute)。断られてよい回数に
// 上限があり (REROUTES、3 回)、4 回目の断りは、そのまま利用者に返る。上限は、範囲表が進まないまま回り続けるのを止めるためのものだが、
// ここでは、断られるたびに、より新しい範囲表がある。
//
// 再現。1 シャードのクラスタで、取引の最初の文として全表を数える。文の、s0 への要求を止め、その間に s0 の範囲の半分を新しいシャードへ
// 動かしてから、要求を届ける。これを 4 回くり返す。文は fresh を付けて読むので、新しい持ち主が「到着より前」と断るたびに、取引の T は
// 移動の時刻まで進む (読んだ範囲は、誰も書いていないので、確かめは通る)。4 回目の `not owner` で、文が失敗する。
//
// 見つけたのは、history の生成器 2 (全表の読みと分割。test/history.test.ts) の seed 65 と 101 である (2026-11-17。sim の組)。
// seed 1 から 200 の、生成器 1 と 2 の 800 の実行 (sim と reference-full) で、3 つの文がこう失敗した。この再現は、不変条件 A の実装
// (docs/design-refresh-across-move.md の「不変条件 A の実装」) の前の `b33d1e9` でも、同じ誤りで落ちる。
// 不変条件: 取引は、範囲の移動だけでは失敗しない (計画書の未解決の問題 37)。持ち主は、Worker の文の計画し直し (Txn.reroute と、それを
// 呼ぶ 2 つのループ)。
import { describe, expect, it } from "vitest";
import { split } from "../../src/autoscaler";
import { Db } from "../../src/client/db";
import type { ExecReq } from "../../src/types";
import { SimCluster } from "../sim";

const ROWS = 40;

describe("a whole-table read in a transaction, refused by four successive moves while nobody writes", () => {
  it("counts every row", async () => {
    const c = new SimCluster({ shards: 1 });
    await new Db(c).ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
    await new Db(c).query(`INSERT INTO t VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${i + 1})`).join(", ")}`);
    // 文の、s0 への要求を止めて、s0 の範囲の半分を動かしてから届ける。4 回まで。
    let moves = 0;
    let moving = false;
    const prior = c.net.gate;
    c.net.gate = async (m) => {
      if (!moving && moves < 4 && m.from === "client" && m.to === "s0" && m.method === "exec" && /count/i.test((m.req as ExecReq).sql)) {
        moving = true;
        moves++;
        expect(await split(c, "s0", `s${moves}`)).not.toBeNull();
        moving = false;
      }
      return prior(m);
    };
    const tx = await new Db(c, { retries: 0 }).begin();
    const counted = await tx.query("SELECT count(*) AS n FROM t").then((r) => r.rows, (e: Error) => `error ${e.message}`);
    expect(moves).toBe(4);
    expect(counted).toEqual([{ n: ROWS }]);
  });
});
