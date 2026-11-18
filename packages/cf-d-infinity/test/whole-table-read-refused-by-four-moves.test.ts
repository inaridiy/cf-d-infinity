// 取引の 1 つの文が、範囲の移動で 4 回続けて断られても、文は答える (2026-11-18 に直した。M23m の m23m_red_count)。
//
// 取引の文は、シャードに範囲の移動で断られると、範囲表を取り替えて計画し直す (src/client/db.ts の Txn.retryMove)。2026-11-18 までは、
// 断られてよい回数に上限があり (REROUTES、3 回)、4 回目の断りは、`not owner` のまま利用者に返った。誰も書いていないので、文は答えなければ
// ならない (AGENTS.md の規則 4。docs/sql-language.md の「取引」は、`not owner` で失敗することはない、と約束している)。いまは、回数を数えず、
// 文の期限 (5 秒。STATEMENT_DEADLINE_MS) で抑える (docs/design-refresh-across-move.md の「Worker 側の残り (2026-11-17)」の 3、モデル M23m)。
// 断られるたびに、より新しい範囲表があるので、文はすぐにやり直す。
//
// 再現。1 シャードのクラスタで、取引の最初の文として全表を数える。文の、s0 への要求を止め、その間に s0 の範囲の半分を新しいシャードへ
// 動かしてから、要求を届ける。これを 4 回くり返す。文は fresh を付けて読むので、新しい持ち主が「到着より前」と断るたびに、取引の T は
// 移動の時刻まで進む (読んだ範囲は、誰も書いていないので、確かめは通る)。
// 見つけたのは、history の生成器 2 (全表の読みと分割。test/history.test.ts) の seed 65 と 101 である (2026-11-17。sim の組)。乱択の版は、
// 生成器 11 (test/history.test.ts の「generator 11」の relentless) である。欠陥のスイッチ rerouteCount が、回数の上限を戻す。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db, type ClientFaults } from "../src/client/db";
import type { ExecReq } from "../src/types";
import { SimCluster } from "./sim";

const ROWS = 40;

async function run(faults: ClientFaults = {}) {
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
  const tx = await new Db(c, { retries: 0, faults }).begin();
  const counted = await tx.query("SELECT count(*) AS n FROM t").then((r) => r.rows, (e: Error) => `error ${e.message}`);
  return { moves, counted };
}

describe("a whole-table read in a transaction, refused by four successive moves while nobody writes", () => {
  it("counts every row", async () => {
    const r = await run();
    expect(r.moves).toBe(4);
    expect(r.counted).toEqual([{ n: ROWS }]);
  });
  it("fails with not owner on the fourth refusal with rerouteCount (m23m_red_count)", async () => {
    const r = await run({ rerouteCount: true });
    expect(r.moves).toBe(4);
    expect(r.counted).toMatch(/^error not owner/);
  });
});
