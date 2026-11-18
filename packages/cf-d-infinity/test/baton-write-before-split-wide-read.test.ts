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
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { handlePipeline, type PipelineReq } from "../src/client/hrana";
import { keyString } from "../src/keys";
import { SUBSLOTS, tokenOf } from "../src/routing";
import { SimCluster } from "./sim";

const ROWS = 40;
const key = (id: number) => keyString([BigInt(id)]);

describe("a Hrana baton transaction that wrote a moved row before a split, then counts the whole table", () => {
  it("is refused with a conflict instead of counting the written row twice", async () => {
    const c = new SimCluster({ shards: 1 });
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
    const counted = await one("SELECT count(*) AS n FROM t");
    if (counted.type === "ok") expect(Number(counted.response!.result.rows[0]![0]!.value)).toBe(ROWS);
    else expect(counted.error!.message).toMatch(/^conflict: rows this transaction wrote moved to another shard in a split/);
    // いまは、断る。
    expect(counted.type).toBe("error");
    await one("ROLLBACK");
  });
});
