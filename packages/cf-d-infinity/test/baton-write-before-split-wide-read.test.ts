// 分割の前に、動く行を書いた Hrana の baton の取引が、分割の後に全表を数える。文は、書いた行を 2 度数えずに、やり直せる競合で断られる。
//
// baton は、要求ごとに取引を組み立て直す (Txn.load)。組み立て直した取引の範囲表は、いまのものだが、溜めた書き込みは、書いたときの
// シャード (s0) のものとして残る (書き込みを分け直す規則がない。未解決の問題 49、test/open/baton-own-write-across-split.test.ts)。全表の
// 読みは、いまの範囲表で、s0 と s1 へ行く。s0 への要求は、取引の溜めた書き込み (動いた行) を overlay に運ぶ。s1 は、動いた行を、移動の前の
// 時刻のまま、前の持ち主 s0 に尋ねて答える (docs/design-refresh-across-move.md の不変条件 B)。s0 が overlay をそのまま重ねると、動いた行を
// 2 つのシャードが答え、数え上げが 1 つ多くなる (placement-differential の seed 2 と 29 が、2026-11-17 に、Worker の SQLite の UNIQUE の
// 誤りとして見つけた)。不変条件 B が入る前は、s1 が古い時刻の読みを `read too old` で断っていたので、表に出なかった。
// シャードは、overlay の行を、いま持っていて、全表の範囲の claim の中にあるときだけ重ね、そうでなければ、やり直せる競合で断る
// (src/shard/kernel.ts の assertOverlayOwned)。書き込みを分け直す規則が入れば、文は答える。
// 2026-11-18 から、溜めた書き込みは行ごとに持ち、文の要求の overlay は、試みのスナップショットで、そのシャードが持つ行の、文の範囲の中の
// 書き込みだけである (M23k。src/client/db.ts の Txn.overlay)。動いた行の書き込みは s1 への要求に乗り、s0 への要求には乗らない。文は、
// 全行を 1 度ずつ数え、自分の書き込みを含めて足して答える。シャードごとに溜める形 (欠陥のスイッチ writesByShard) では、動いた行の書き込みは
// s0 のものとして残り、s0 への要求からは claim の外として外れ (守りには届かない)、s1 への要求にも乗らないので、和が自分の書き込みを落とす。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db, type ClientFaults } from "../src/client/db";
import { handlePipeline, type PipelineReq } from "../src/client/hrana";
import { keyString } from "../src/keys";
import { SUBSLOTS, tokenOf } from "../src/routing";
import { SimCluster } from "./sim";

const ROWS = 40;
const key = (id: number) => keyString([BigInt(id)]);

describe("a Hrana baton transaction that wrote a moved row before a split, then counts the whole table", () => {
  const run = async (clientFaults: ClientFaults) => {
    const c = new SimCluster({ shards: 1, clientFaults });
    const admin = new Db(c);
    await admin.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
    await admin.query(`INSERT INTO t VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${i + 1})`).join(", ")}`);
    const r = (await c.catalog()).routing.ranges.find((x) => x.shard === "s0")!;
    const cut = Math.floor((r.start + r.end) / 2 / SUBSLOTS) * SUBSLOTS;
    const moving = Array.from({ length: ROWS }, (_v, i) => i + 1).find((id) => tokenOf(key(id), key(id)) >= cut)!;
    let baton: string | null = null;
    const one = async (sql: string) => {
      const req = { baton, requests: [{ type: "execute", stmt: { sql } }] } as unknown as PipelineReq;
      const res = (await handlePipeline(req, async (token) => new Db(c, { token }))) as unknown as {
        baton: string | null; results: { type: string; response?: { result: { rows: { value?: string }[][] } }; error?: { message: string } }[];
      };
      baton = res.baton;
      return res.results[0]!;
    };
    expect((await one("BEGIN")).type).toBe("ok");
    expect((await one(`UPDATE t SET v = v + 100 WHERE id = ${moving}`)).type).toBe("ok");
    await split(c, "s0", "s1", { range: { start: cut, end: r.end } });
    const counted = await one("SELECT count(*) AS n, sum(v) AS s FROM t");
    await one("ROLLBACK");
    return counted.type === "ok" ? counted.response!.result.rows[0]!.map((x) => Number(x.value)) : counted.error!.message;
  };
  // 1 から 40 の和に、取引が足した 100。
  const want = [ROWS, (ROWS * (ROWS + 1)) / 2 + 100];
  it("counts every row once, with its own write", async () => {
    expect(await run({})).toEqual(want);
  });
  it("loses its own write with writesByShard (m23k_red_today_baton)", async () => {
    expect(await run({ writesByShard: true })).not.toEqual(want);
  });
});
