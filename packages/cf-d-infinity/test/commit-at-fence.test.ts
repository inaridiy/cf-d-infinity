// 行ロックを失った取引の COMMIT が、表の書き込み禁止に当たる (未解決の問題 59。docs/design-refresh-across-move.md の「Worker 側の残り
// (2026-11-17)」の 4、モデル specs/m24d_commit_at_fence.qnt)。決まった順の再生で、M24d の緑の順と、規則を 1 つずつ外した赤を流す。
//
// 約束 (docs/design-catalog-epoch.md の「表ごとの epoch」の「シャード」と「Worker」)。X の行のロックを別のシャードに持つ取引の書き込みか
// COMMIT が、X の書き込み禁止に当たったら、シャードは、断るときに、その行のロックを取引に与え、Worker は、DDL を取り消させて、
// やり直す。取引は失敗しない。SQLite では、書いた取引の COMMIT は、ほかの接続の DDL では失敗しない (DDL のほうが待つ)。
//
// ロックを持つシャードでは、prepare がロックを待つので、ロックが生きている取引の COMMIT は、書き込み禁止に当たらない
// (test/ddl-waits-for-row-locks.test.ts の「does not refuse the COMMIT …」)。当たるのは、ロックを故障で失ったときである。ここでは、
// 取引が行を書いたシャードが再起動して、メモリのロックが消える。
//
// 場面 (M24d の commitAtFenceTest)。取引が x1 (s0) と x2 (s1) を書く。s0 が再起動する。別の接続が x に列を足す。s0 は、ロックがないので
// prepare を適用し、s1 は、取引のロックを待つ。取引が COMMIT する。s0 は、確かめてから x1 のロックを与えて断り (HOLD_COMMIT、
// VALIDATE_FIRST)、Worker は DDL を取り消させて (WOUND_COMMIT)、新しい 2PC の ID でやり直す (NEW_ID)。s1 の行は、intent か、中止の
// abort が与え直したロックに守られ続ける (KEEP_LOCKS の (2))。DDL は、取引の確定の後で確定する。
// 2026-11-18 までは、COMMIT が SQLITE_BUSY (conflict: locked) で失敗した (test/open/commit-hits-fence-after-lock-loss.test.ts から移した)。
//
// 欠陥のスイッチごとに、同じ場面が落ちる (M24d の赤)。
//   commitNoWound            m24d_red_today       COMMIT が競合で失敗する
//   commitWaitsFence         m24d_red_wait        COMMIT が禁止の解けるのを待ち、DDL が取引のロックを待って、期限に SQLITE_BUSY になる
//   commitNoHold             m24d_red_no_hold     s0 がロックを与えないので、取り消しの後に、やり直しの prepare を先に適用し、やり直した
//                                                 COMMIT が、また当たる (DDL を 2 度以上取り消させる)
//   retrySameCommitId        m24d_red_same_id     やり直しが同じ ID で、anchor が記録した中止を答える
//   prepareReleasesLocks     m24d_red_release     s0 を anchor にする (s0 の別の行を読む)。s1 が先に prepare を通してロックを放し、中止が
//                                                 s1 の intent を、ロックに戻さずに消す。s1 は DDL の prepare を適用する
//   commitGrantUnvalidated   m24d_red_unvalidated 再起動の後、別の接続が x1 を書く。s0 が確かめずにロックを与え、Worker が DDL を
//                                                 取り消させてから、取引は確かめの競合で失敗する (取り消させてはならない)
// OWN_ABORTED (ownAbortedIntentConflicts) は、この場面では、DDL の適用の前の intent の決着 (settleAll) が、前の試みの intent を先に
// 片付けるので、届かない。test/late-abort.test.ts の再生が見る。
import { describe, expect, it } from "vitest";
import { Db, type ClientFaults } from "../src/client/db";
import type { ShardKernel } from "../src/shard/kernel";
import type { Faults } from "../src/types";
import { tenantOn } from "./ddl-harness";
import { SimCluster } from "./sim";

const BUSY = /^(conflict|read too old|not owner|migrating|upgrading)/;
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => (BUSY.test(e.message) ? `busy (${e.message.slice(0, 120)})` : e.message));

interface Scene {
  faults?: Faults;
  clientFaults?: ClientFaults;
  /** 取引が、s0 の別の行を読む (確かめる範囲が多い参加者が anchor になるので、s0 が anchor になる)。 */
  anchorOnP?: boolean;
  /** 再起動の後、DDL の前に、別の接続が x1 を書く。 */
  otherWrite?: boolean;
  /** シャードの数。1 なら、x1 と x2 は同じシャードにあり、再起動で、取引はロックを全部失う。 */
  shards?: number;
  /** DDL の commit を、この ms だけ遅らせる (全部のシャードが prepare を適用した試みに、COMMIT を当てる)。 */
  holdDdlCommitMs?: number;
  /** s1 も再起動する (取引は、2 つのシャードのロックを全部失う)。 */
  restartBoth?: boolean;
  /**
   * anchor (s0) から s1 への abort と、s1 から anchor への決着の照会を、COMMIT が返る (失敗した COMMIT の後の unlock が届く) まで止める。
   * 中止の abort が、取引の終わりの後に届く形にする。
   */
  holdAbortPastEnd?: boolean;
}

/** シャード id の、生きている行ロックの数。 */
const liveLocks = (c: SimCluster, id: string) => {
  const k = (c.cores.get(id) as unknown as { k: ShardKernel }).k;
  return [...(k as unknown as { locks: Map<string, unknown> }).locks.keys()].filter((key) => k.liveLock(key)).length;
};

async function scene(o: Scene = {}) {
  const shards = o.shards ?? 2;
  const c = new SimCluster({ shards, ...(o.faults ? { faults: o.faults } : {}), ...(o.clientFaults ? { clientFaults: o.clientFaults } : {}) });
  await new Db(c).ddl("CREATE TABLE x(tenant_id INTEGER NOT NULL, id INTEGER NOT NULL, v INTEGER, PRIMARY KEY (tenant_id, id))");
  const A = await tenantOn(c, "s0");
  const B = await tenantOn(c, shards === 1 ? "s0" : "s1", shards === 1 ? 1 : 0);
  await new Db(c).query("INSERT INTO x VALUES (?, 1, 1)", [A]);
  await new Db(c).query("INSERT INTO x VALUES (?, 2, 1)", [A]);
  await new Db(c).query("INSERT INTO x VALUES (?, 1, 1)", [B]);
  const wounds: string[] = [];
  const abort = c.abort.bind(c);
  c.abort = async (epoch: number, reason: string, wound?: boolean) => {
    if (wound) wounds.push(reason);
    return abort(epoch, reason, wound);
  };
  if (o.holdDdlCommitMs) {
    const commit = c.commit.bind(c);
    c.commit = async (...a: Parameters<typeof commit>) => {
      await c.sleep(o.holdDdlCommitMs!);
      return commit(...a);
    };
  }
  const tx = new Db(c, { retries: 0 });
  await tx.query("BEGIN");
  if (o.anchorOnP) await tx.query("SELECT v FROM x WHERE tenant_id = ? AND id = 2", [A]);
  await tx.query("UPDATE x SET v = v + 1 WHERE tenant_id = ? AND id = 1", [A]);
  await tx.query("UPDATE x SET v = v + 1 WHERE tenant_id = ? AND id = 1", [B]);
  c.restart("s0");
  if (o.restartBoth) c.restart("s1");
  let release = () => {};
  if (o.holdAbortPastEnd) {
    const held = new Promise<void>((r) => (release = r));
    c.net.gate = (m) => ((m.from === "s0" && m.to === "s1" && m.method === "abort") || (m.from === "s1" && m.to === "s0" && m.method === "queryTxn") ? held : undefined);
  }
  const other = o.otherWrite ? await outcome(new Db(c).query("UPDATE x SET v = v + 10 WHERE tenant_id = ? AND id = 1", [A])) : null;
  const t0 = c.runtime.now();
  let ddlAt = -1;
  const ddl = outcome(new Db(c).ddl("ALTER TABLE x ADD COLUMN y INTEGER")).then((r) => ((ddlAt = c.runtime.now() - t0), r));
  await c.sleep(1000);
  const commit = await outcome(tx.query("COMMIT"));
  const commitAt = c.runtime.now() - t0;
  release();
  await c.sleep(100);
  // 取引は終わった。s1 に、取引のロックが残っていない (lease の期限は、まだ先である)。
  const leftOnS1 = shards > 1 ? liveLocks(c, "s1") : 0;
  const ddlOut = await ddl;
  await c.settle();
  const rows = (await new Db(c).query("SELECT tenant_id, id, v FROM x ORDER BY tenant_id, id")).values.map((r) => r.map(Number));
  return { commit, ddl: ddlOut, commitAt, ddlAt, other, rows, A, B, leftOnS1, commitWounds: wounds.filter((r) => /COMMIT/.test(r)).length };
}

/** 行 (tenant_id, id, v) を、表の読みと同じ順に並べる。 */
const sorted = (rows: number[][]) => [...rows].sort((a, b) => a[0]! - b[0]! || a[1]! - b[1]!);

describe("a transaction that lost a row lock to a shard restart (open problem 59, M24d)", () => {
  it("still commits while a DDL on its table waits for its other lock, and the DDL commits after it (m24d_green)", async () => {
    const r = await scene();
    expect({ commit: r.commit, ddl: r.ddl, commitWounds: r.commitWounds }).toEqual({ commit: "ok", ddl: "ok", commitWounds: 1 });
    // DDL は、取引の確定を待ってから確定する。
    expect(r.ddlAt).toBeGreaterThanOrEqual(r.commitAt);
    expect(r.rows).toEqual(sorted([[r.A, 1, 2], [r.A, 2, 1], [r.B, 1, 2]]));
  });

  it("commits the same way when the shard that lost the lock is the 2PC anchor (m24d_green)", async () => {
    const r = await scene({ anchorOnP: true });
    expect({ commit: r.commit, ddl: r.ddl, commitWounds: r.commitWounds }).toEqual({ commit: "ok", ddl: "ok", commitWounds: 1 });
  });

  it("withdraws a DDL every shard has prepared, when the transaction lost every lock it took (m24d_green witnessLostAllWound, WOUND_PREPARED option A)", async () => {
    const r = await scene({ shards: 1, holdDdlCommitMs: 2000 });
    expect({ commit: r.commit, ddl: r.ddl, commitWounds: r.commitWounds }).toEqual({ commit: "ok", ddl: "ok", commitWounds: 1 });
    expect(r.rows).toEqual(sorted([[r.A, 1, 2], [r.A, 2, 1], [r.B, 1, 2]]));
  });

  it("fails on the conflict, and does not withdraw the DDL, when another connection wrote the row whose lock was lost (m24d_green witnessConflictNoWound)", async () => {
    const r = await scene({ otherWrite: true });
    expect(r.other).toBe("ok");
    expect({ commit: r.commit.replace(/ \(.*/, ""), ddl: r.ddl, commitWounds: r.commitWounds }).toEqual({ commit: "busy", ddl: "ok", commitWounds: 0 });
    expect(r.commit).toMatch(/write after T/);
    expect(r.rows).toEqual(sorted([[r.A, 1, 11], [r.A, 2, 1], [r.B, 1, 1]]));
  });

  it("withdraws the DDL once when the transaction lost the locks on both shards and the anchor's shard refuses too (the anchor holds its own rows)", async () => {
    const r = await scene({ restartBoth: true, holdDdlCommitMs: 2000 });
    expect({ commit: r.commit, ddl: r.ddl, commitWounds: r.commitWounds }).toEqual({ commit: "ok", ddl: "ok", commitWounds: 1 });
  });

  it("grants no lock back for an abort that arrives after the failed transaction ended (KEEP_LOCKS gives nothing once the transaction is over)", async () => {
    const r = await scene({ anchorOnP: true, otherWrite: true, holdAbortPastEnd: true });
    expect(r.commit).toMatch(/^busy \(.*write after T/);
    expect({ leftOnS1: r.leftOnS1, ddl: r.ddl }).toEqual({ leftOnS1: 0, ddl: "ok" });
  });

  // 赤。規則を 1 つずつ外す (欠陥のスイッチ)。どれも、上の緑の再生のどれかが落ちる形になる。
  describe("with a rule taken out, the same scene goes wrong", () => {
    it("commitNoWound (m24d_red_today): the COMMIT fails on the table's write lock", async () => {
      const r = await scene({ clientFaults: { commitNoWound: true } });
      expect(r.commit).toMatch(/^busy \(.*locked: table x/);
    });
    it("commitWaitsFence (m24d_red_wait): the DDL waits for the transaction's other lock until its wait runs out", async () => {
      const r = await scene({ clientFaults: { commitWaitsFence: true } });
      expect(r.ddl).toMatch(/^busy/);
      expect(r.commitWounds).toBe(0);
    });
    it("commitNoHold (m24d_red_no_hold): the refusing shard applies the retried prepare first, and the retried COMMIT is refused again", async () => {
      const r = await scene({ faults: { commitNoHold: true } });
      expect(r.commitWounds).toBeGreaterThan(1);
    });
    it("retrySameCommitId (m24d_red_same_id): the retry reuses the 2PC ID and the anchor answers the recorded abort", async () => {
      const r = await scene({ clientFaults: { retrySameCommitId: true } });
      expect(r.commit).toMatch(/^busy \(conflict: aborted/);
    });
    it("prepareReleasesLocks (m24d_red_release): the other shard's prepare drops the lock, the abort drops the intent, and the transaction fails", async () => {
      const r = await scene({ anchorOnP: true, faults: { prepareReleasesLocks: true } });
      expect(r.commit).not.toBe("ok");
    });
    it("anchorSkipsHold: the anchor's shard gives no lock, applies the retry's prepare first, and the retried COMMIT withdraws the DDL again", async () => {
      const r = await scene({ restartBoth: true, holdDdlCommitMs: 2000, faults: { anchorSkipsHold: true } });
      expect(r.commitWounds).toBeGreaterThan(1);
    });
    it("regrantAfterEnd with endKeepsIntentOwner: the late abort grants the ended transaction's row lock back, and it is left until the lease ends", async () => {
      // 2026-11-24 から、守りは 2 つある。unlock が intent から行ロックの持ち主を消し (M23r の STRIP。再起動と移動をまたぐ)、シャードが
      // メモリに終わりを覚える (ended)。この場面では、どちらか 1 つがあれば与え直さない。それぞれが 1 つで要る場面は、
      // test/ended-transaction-relocked-after-restart.test.ts (STRIP) と test/lock-end-replays.test.ts (ended) にある。
      for (const faults of [{ regrantAfterEnd: true }, { endKeepsIntentOwner: true }]) {
        expect((await scene({ anchorOnP: true, otherWrite: true, holdAbortPastEnd: true, faults })).leftOnS1).toBe(0);
      }
      const r = await scene({ anchorOnP: true, otherWrite: true, holdAbortPastEnd: true, faults: { regrantAfterEnd: true, endKeepsIntentOwner: true } });
      expect(r.leftOnS1).toBeGreaterThan(0);
    });
    it("commitGrantUnvalidated (m24d_red_unvalidated): the shard grants the lock of a row another connection wrote, and the COMMIT withdraws the DDL before it fails", async () => {
      const r = await scene({ otherWrite: true, faults: { commitGrantUnvalidated: true } });
      expect(r.commit).toMatch(/^busy/);
      expect(r.commitWounds).toBeGreaterThan(0);
    });
  });
});
