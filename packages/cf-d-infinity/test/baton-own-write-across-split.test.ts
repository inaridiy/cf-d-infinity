// Hrana の baton で続く取引が、分割の前に書いた行を、分割の後の文で見る (未解決の問題 49。2026-11-18 に直した)。
//
// baton は、要求ごとに取引を組み立て直す (Txn.load)。組み立て直した取引の範囲表は、その要求の接続の範囲表 (いまのもの) で、取引の範囲表を
// 取り替えるところ (Txn.follow) を通らない。2026-11-18 までは、取引が溜めた書き込みは、書いたときのシャードのものとして残った。書いた行が
// 分割で動いていると、文は新しい持ち主へ送られ、その文の overlay (取引自身の書き込み) に、その行が入らなかった。`UPDATE ... RETURNING` は
// 最新の状態で実行して行ロックを取るので、子の範囲の床にも止められず、取引の書き込みの前の値に足した値を返した (COMMIT は、その後
// `conflict: not owner` で失敗した)。見つけたのは、段 2 の作業の確かめ (2026-11-15)。
// いまは、溜めた書き込みを行ごとに持ち、宛先を使うたびに、その要求を作るスナップショットで引く (docs/design-refresh-across-move.md の
// 「Worker 側の残り (2026-11-17)」の 1、モデル specs/m23k_rehome_writes.qnt の m23k_red_today_baton)。baton の書き出しも、行ごとの集まりで、
// 範囲表を持たない。
// 欠陥のスイッチ writesByShard (シャードごとに持ち、取り替えるときだけ分け直す。M23k の m23k_red_at_follow) は、baton の道で、溜めたときの
// シャードを残すので、同じ欠陥を戻す。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db, type ClientFaults } from "../src/client/db";
import { handlePipeline, type PipelineReq } from "../src/client/hrana";
import { keyString } from "../src/keys";
import { SUBSLOTS, tokenOf } from "../src/routing";
import { SimCluster } from "./sim";

const ROWS = 40;
const key = (id: number) => keyString([BigInt(id)]);

async function run(clientFaults: ClientFaults = {}) {
  const c = new SimCluster({ shards: 1, clientFaults });
  const admin = new Db(c);
  await admin.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await admin.query(`INSERT INTO t VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${i + 1})`).join(", ")}`);
  const r = (await c.catalog()).routing.ranges.find((x) => x.shard === "s0")!;
  const cut = Math.floor((r.start + r.end) / 2 / SUBSLOTS) * SUBSLOTS;
  const moving = Array.from({ length: ROWS }, (_v, i) => i + 1).find((id) => tokenOf(key(id), key(id)) >= cut)!;
  let baton: string | null = null;
  const one = async (sql: string): Promise<{ type: string; response?: { result: { rows: { value?: string }[][] } } }> => {
    const req = { baton, requests: [{ type: "execute", stmt: { sql } }] } as unknown as PipelineReq;
    const res = (await handlePipeline(req, async (token) => new Db(c, { token }))) as unknown as { baton: string | null; results: never[] };
    baton = res.baton;
    return res.results[0]!;
  };
  await one("BEGIN");
  await one(`UPDATE t SET v = v + 100 WHERE id = ${moving}`);
  await split(c, "s0", "s1", { range: { start: cut, end: r.end } });
  const answer = await one(`UPDATE t SET v = v + 1 WHERE id = ${moving} RETURNING v`);
  await one("ROLLBACK");
  return { answer, moving };
}

describe("a Hrana baton transaction whose own write moved in a split", () => {
  it("answers a locking statement with its own write", async () => {
    const { answer, moving } = await run();
    expect(answer.type).toBe("ok");
    expect(answer.response!.result.rows.map((row) => Number(row[0]!.value))).toEqual([moving + 101]);
  });
  it("answers without its own write with writesByShard (the baton keeps the shard the write was buffered on)", async () => {
    const { answer, moving } = await run({ writesByShard: true });
    expect(answer.type === "ok" ? answer.response!.result.rows.map((row) => Number(row[0]!.value)) : answer.type).not.toEqual([moving + 101]);
  });
});
