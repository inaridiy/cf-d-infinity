// 未解決 (2026-11-18 に、生成器 13 (test/ddl-lock-restarts.test.ts) が、M24d の実装の後に見つけた。seed 1 から 200 で 3、15、27、51、75、81、
// 93、99、111、135、147、165): 行ロックを全部失った取引が、index を作っている最中の DDL を取り消させると、DDL は、待ちの期限 (5 秒) の
// 後にそれを知り、やり直さずに SQLITE_BUSY になる。取引は続き、確定する。
//
// 取り消させるのは、取引の書き込みの文 (M24 の WOUND。`4157f51` でも同じに落ちる。この切れの前からある) と、COMMIT (M24d の WOUND_COMMIT。
// 持ち主の決めた WOUND_PREPARED の案 A で、全部のシャードが prepare を適用した試みも取り消させるようになって、届くようになった) である。
// 不変条件: M24c と M24d の asSqlite (DDL が SQLITE_BUSY になってよいのは、DDL より前にロックを取った取引が、5 秒より後まで終わらなかった
// ときだけである)。M24 の KEEP_BUDGET (取り消させられた DDL のやり直しも、最初の試みからの 5 秒で抑える) は、DDL の時間が、ロックを待つ
// 時間だけだと置いている。どのモデルも、index を作る時間を持たない。
// 持ち主: DDL を進める側 (src/client/db.ts の Db.changeSchema の、やり直すかの判断。`this.rt.now() < waitUntil`)。index を作る間の読みの
// 答えを待っている間に取り消され、答えを受けてから取り消しを知る。それまでの時間が、ロックを待った時間ではなく、index を作った時間でも、
// 期限に数える。
// 起きる順。取引が行を書く。そのシャードが再起動して、ロックが消える (故障)。CREATE UNIQUE INDEX は、ロックがないので、すぐに全部のシャードで
// prepare を適用し、既存の行を読み始める (ここでは読みを 6 秒遅らせる。行の多い表の代わり)。取引の次の書き込みか COMMIT は、書き込み禁止に
// 当たり、ロックを持つと名乗るので、全部のシャードが prepare を適用した試みを取り消させる (M24d の witnessLostAllWound)。進める側は、6 秒後に
// 読みの答えを受け、取り消しを知るが、期限の 5 秒を過ぎているので、やり直さない。
// SQLite では、取引が書き込みのロックを持つ間、CREATE UNIQUE INDEX は待ち、取引の確定の後で index を作り、確定する。
// 移動は要らない。行が 1 つのシャードにあり、再起動は 1 回である。
import { describe, expect, it } from "vitest";
import { Db } from "../../src/client/db";
import { SimCluster } from "../sim";

const BUSY = /^(conflict|read too old|not owner|migrating|upgrading)/;
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => (BUSY.test(e.message) ? `busy (${e.message.slice(0, 120)})` : e.message));

describe("a transaction that withdraws a DDL while it builds its index (WOUND_PREPARED option A)", () => {
  for (const by of ["COMMIT", "write"] as const) {
    it(`lets the DDL run again after the transaction commits, as SQLite's DDL waits for the transaction (withdrawn by a ${by})`, async () => {
      const c = new SimCluster({ shards: 1 });
      await new Db(c).ddl("CREATE TABLE x(id INTEGER PRIMARY KEY, v INTEGER NOT NULL, w INTEGER NOT NULL DEFAULT 0)");
      await new Db(c).query("INSERT INTO x(id, v) VALUES (1, 10), (2, 20), (3, 30)");
      await c.settle();
      const tx = new Db(c, { retries: 0 });
      await tx.query("BEGIN");
      await tx.query("UPDATE x SET w = w + 1 WHERE id = 1");
      c.restart("s0");
      // index を作る間の、既存の行の読みを遅らせる (test/ddl-lock-holders.ts の slowBuildMs と同じ)。
      c.net.gate = (m) => {
        const req = m.req as { sql?: string; lock?: unknown };
        if (m.from === "client" && m.method === "exec" && !req.lock && /FROM "x" .*ORDER BY .* LIMIT \d+$/.test(req.sql ?? "")) return c.sleep(6_000);
        return undefined;
      };
      const ddl = outcome(new Db(c).ddl("CREATE UNIQUE INDEX xu ON x(v)"));
      await c.sleep(1_000);
      const write = by === "write" ? await outcome(tx.query("UPDATE x SET w = w + 1 WHERE id = 2")) : "ok";
      const commit = await outcome(tx.query("COMMIT"));
      expect({ write, commit, ddl: await ddl }).toEqual({ write: "ok", commit: "ok", ddl: "ok" });
    });
  }
});
