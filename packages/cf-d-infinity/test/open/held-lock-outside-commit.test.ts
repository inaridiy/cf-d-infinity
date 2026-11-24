// 未解決 (番号はまだない。2026-11-24 に、問題 69、75、76 を直すときの問い「1 シャードの確定は、運んだロックをどこかに残すか」から
// 見つけた、4 つめの形): 書き込み禁止で断られた文に与えたロック (M24 の HOLD) が、その文が失敗で終わった後、取引が確定しても残る。
// ロックは、lease の期限 (最後の文から 5 秒から 7.5 秒) まで、別の接続の書き込みを待たせる。範囲の移動は要らない。
//
// 順序。悲観の取引 L は、s1 の行 B を書く (表 x の行ロックを持つ)。別の接続が x に列を足す。s1 は L のロックを待ち、s0 は prepare を適用する
// (書き込み禁止)。L が s0 の行 A を書こうとして、禁止に当たる。s0 は、断るときに、A のロックを L に与える (kernel.ts の heldAtFence)。
// Worker は、DDL を取り消させてやり直す (db.ts の Db.query の isTableLocked の枝) が、Meta に届かない。4 回 (LOCK_WAITS) で、文は
// `locked` で失敗する。取引は開いたままである (SQLite と同じく、失敗した文は取引を終わらせない)。L は COMMIT する。確定の参加者は、
// 書いた行の持ち主と、読んだ範囲を持つシャードで (Txn.commitParts)、s0 は、失敗した文の範囲を記録していないので、入らない。確定は s1 だけの
// 1 シャードの確定になり、成功した COMMIT は unlock を送らない (Db.control の commit)。s0 の A のロックは、誰も放さない。
//
// 問題 69、75、76 とは持ち主が違う。あの 3 つは、シャードが終わりを受けたのに、運んだ先へ伝えない形で、シャードの「取引の終わり」の入口
// (kernel.ts の endTxn) で直した。ここでは、s0 に、終わりが 1 つも届かない。Worker は、s0 を、取引がロックを持ち得るシャード
// (Txn.lockShards) に数えているが、それを使うのは、延長と、失敗した COMMIT と ROLLBACK の unlock だけである。不変条件は同じ F の
// 「終わった取引のロックは残らない」で、持ち主は、Worker の「取引の終わり」(成功した COMMIT) である。
// 直す案: 成功した COMMIT の後、確定の参加者でなかった lockShards へ unlock を送る (ふつうの取引では、lockShards は参加者に含まれるので、
// RPC は増えない)。文が断られて失敗したときに、その文が与えられたロックを放す unlock を送る案もある。
// 故障 (Meta に届かない) か、DDL の取り消しが 4 回続くことが要るので、乱択の検査 (elle-sim、history、生成器 8) は、当たっていない。
// 直したら test/ へ移す。
import { describe, expect, it } from "vitest";
import { Db } from "../../src/client/db";
import type { ShardKernel } from "../../src/shard/kernel";
import { tenantOn } from "../ddl-harness";
import { SimCluster } from "../sim";

const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message.replace(/:.*/s, ""));
const liveLocks = (c: SimCluster, id: string) => {
  const k = (c.cores.get(id) as unknown as { k: ShardKernel }).k;
  return [...(k as unknown as { locks: Map<string, unknown> }).locks.keys()].filter((key) => k.liveLock(key)).length;
};

async function run(metaDown: boolean) {
  const c = new SimCluster({ shards: 2 });
  await new Db(c).ddl("CREATE TABLE x(tenant_id INTEGER NOT NULL, id INTEGER NOT NULL, v INTEGER, PRIMARY KEY (tenant_id, id))");
  const A = await tenantOn(c, "s0");
  const B = await tenantOn(c, "s1");
  await new Db(c).query("INSERT INTO x VALUES (?, 1, 1)", [A]);
  await new Db(c).query("INSERT INTO x VALUES (?, 1, 1)", [B]);
  const abort = c.abort.bind(c);
  let refusedWounds = 0;
  c.abort = async (epoch: number, reason: string, wound?: boolean) => {
    if (wound && metaDown) {
      refusedWounds++;
      throw new Error("meta unreachable");
    }
    return abort(epoch, reason, wound);
  };
  const L = new Db(c, { retries: 0 });
  await L.query("BEGIN");
  await L.query("UPDATE x SET v = v + 1 WHERE tenant_id = ? AND id = 1", [B]);
  const ddl = outcome(new Db(c).ddl("ALTER TABLE x ADD COLUMN y INTEGER"));
  await c.sleep(1000);
  const stmt = await outcome(L.query("UPDATE x SET v = v + 1 WHERE tenant_id = ? AND id = 1", [A]));
  const commit = await outcome(L.query("COMMIT"));
  await c.sleep(100);
  // 取引は終わった。s0 に、取引のロックは残っていないはず。
  const leftOnS0 = liveLocks(c, "s0");
  const ddlOut = await ddl;
  const t0 = c.runtime.now();
  const w = await outcome(new Db(c).query("UPDATE x SET v = v * 10 WHERE tenant_id = ? AND id = 1", [A]));
  return { stmt, commit, leftOnS0, ddl: ddlOut, w, wWaited: c.runtime.now() - t0 > 500, refusedWounds };
}

describe("a row lock given to a statement that was refused at a table's write lock", () => {
  it("is released by COMMIT when the statement went through after the schema change was withdrawn (control)", async () => {
    expect(await run(false)).toEqual({ stmt: "ok", commit: "ok", leftOnS0: 0, ddl: "ok", w: "ok", wWaited: false, refusedWounds: 0 });
  });
  it("is released by COMMIT when the statement failed and the transaction committed on another shard", async () => {
    expect(await run(true)).toEqual({ stmt: "conflict", commit: "ok", leftOnS0: 0, ddl: "ok", w: "ok", wWaited: false, refusedWounds: 4 });
  });
});
