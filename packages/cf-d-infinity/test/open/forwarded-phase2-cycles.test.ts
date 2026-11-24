// 未解決 (番号なし。2026-11-24、問題 78 の調査で、決着の途中の行を動かす生成器の試作が見つけた。78 とは別の欠陥): 2 つの範囲に書いた取引の
// phase 2 (finalize と abort) の転送が、シャードの間を回り続けて止まらない。
//
// 移動で渡した intent の phase 2 は、渡した先へ転送される (src/shard/kernel.ts の forwards)。転送は、運んだ piece の名前 (pieces) を運ぶが、
// 受け取ったシャードは、その piece に限らず、その取引のほかの piece も、自分が渡した先へ転送する (finalizeStep と abortStep は、req.pieces を
// 到着の待ちにだけ使い、forwards(req.txn) を全部たどる)。グループ 1 つの転送の列は、移動の列なので止まる (M5c の boundedForwards)。2 つの
// グループの列をつなぐと、輪ができる。
//
// 順序。取引 W が、s0 の z と s1 の y を書いて確定する (anchor は s2。中止でも同じ)。s0 と s1 への phase 2 は遅れる。intent は範囲と一緒に
// 動く。どの移動も、終わってから次を始め、宛先は、範囲を持たないシャードである (Meta の child-owns)。
//   移動 1: z の範囲が s0 から s3 へ (s0 の印 z → s3)。
//   移動 2: y の範囲が s1 から s0 へ (s1 の印 y → s0)。
//   移動 3: z の範囲が s3 から s1 へ (s3 の印 z → s1)。
// 遅れた phase 2 が s0 に届く。s0 は y を適用し、z を s3 へ転送する。s3 は s1 へ転送する。s1 は z を適用し、y を s0 へ転送する (y は、この転送の
// piece ではない)。s0 は、もう何もないのに、また z を s3 へ転送する。転送の答えは、その先の答えを待つので、待つ要求がつながったまま増え続け、
// anchor は phase 2 を届け終えない (__txn の done = 0)。再駆動は、同じ輪をもう一度始める。データは正しい (最初の 1 周で決着する)。
// 見つけた実行 (試作の生成器、seed 10、sim) では、abort が s0、s5、s2 の間を回り、20 万回の RPC の後も終わらず、上限を付けないと、プロセスの
// メモリ (4 GB) を使い切った。
// Autoscaler は、子をいつも新しい番号のシャードにする (src/autoscaler.ts の nextShardNumber) ので、いまの Autoscaler の移動だけでは、輪は
// できない。範囲が、前に何かを持っていたシャードへ動く移動 (Meta は許す。乱択の検査の returns) で起きる。
//
// 不変条件: 1 つの phase 2 の転送の数は、その piece の移動の数以下である (M5c の boundedForwards。グループが 1 つなので、輪を見ない)。
// 持ち主: シャードの「取引の終わり」の転送 (finalizeStep、abortStep、forwards)。1 つの取引の 2 つの範囲を、この順で動かし、その間 phase 2 を
// 止める実行を、既定の乱択の検査は作っていなかった。
// 直したら test/ へ移す。
import { describe, expect, it } from "vitest";
import { split } from "../../src/autoscaler";
import { Db } from "../../src/client/db";
import { keyString } from "../../src/keys";
import { ownerOf, regionsOf, type Interval } from "../../src/routing";
import { quiescentProblems } from "../invariants";
import { SimCluster } from "../sim";

/** 止まらない転送を止める上限。これより後の転送は届かない (転送は、合わせて 3 回で済むはずである)。 */
const CAP = 60;

async function run(o: { moves: number; aborted?: boolean }) {
  const c = new SimCluster({ shards: 3 });
  await new Db(c).ddl("CREATE TABLE items(id INTEGER PRIMARY KEY, n INTEGER NOT NULL)");
  const { routing } = await c.catalog();
  const [r0] = regionsOf(routing, "s0");
  const [r1] = regionsOf(routing, "s1");
  const on = (shard: string) => {
    for (let i = 1; ; i++) if (ownerOf(routing, keyString([BigInt(i)])) === shard) return i;
  };
  const [z, y, w] = [on("s0"), on("s1"), on("s2")];
  await new Db(c).query("INSERT INTO items VALUES (?, 1), (?, 1), (?, 1)", [z, y, w]);
  await c.settle();

  let release!: () => void;
  const held = new Promise<void>((r) => (release = r));
  const isEnd = (m: { method: unknown }) => m.method === "finalize" || m.method === "abort";
  const isForward = (m: { method: unknown; req: unknown }) => isEnd(m) && (m.req as { pieces?: unknown }).pieces !== undefined;
  // anchor (s2) からの phase 2 を、移動の後まで止める。転送は止めない。
  c.net.gate = (m) => (isEnd(m) && !isForward(m) ? held : undefined);
  let forwards = 0;
  c.net.drop = (m) => isForward(m) && ++forwards > CAP;

  const tx = await new Db(c, { retries: 0 }).begin();
  await tx.query("SELECT n FROM items WHERE id = ?", [w]);
  await tx.query("UPDATE items SET n = 5 WHERE id = ?", [z]);
  await tx.query("UPDATE items SET n = 5 WHERE id = ?", [y]);
  if (o.aborted) await new Db(c).query("UPDATE items SET n = 7 WHERE id = ?", [w]);
  const commit = await tx.commit().then(() => "committed", (e: Error) => e.message.replace(/:.*/s, ""));

  const move = async (from: string, to: string, range: Interval) => {
    expect(await split(c, from, to, { range }).then(() => "ok", (e: Error) => e.message)).toBe("ok");
    for (let i = 0; i < 400 && (await c.moves()).length > 0; i++) await c.sleep(50);
  };
  if (o.moves >= 1) await move("s0", "s3", r0!);
  if (o.moves >= 2) await move("s1", "s0", r1!);
  if (o.moves >= 3) await move("s3", "s1", r0!);
  release();
  await c.sleep(2_000);
  const ended = forwards <= CAP;
  // 読み手が来る前に、直に SQLite を読む。行は、どれもいまの持ち主で決着している。
  const now = (await c.catalog()).routing;
  const row = (id: number) => Number(c.backends.get(ownerOf(now, keyString([BigInt(id)])))!.exec("SELECT n FROM items WHERE id = ?", id)[0]!.n);
  const left = [...c.backends].flatMap(([id, b]) => b.exec("SELECT pk FROM __intents").map((r) => `${id} ${String(r.pk)}`));
  const data = { z: row(z), y: row(y), left };
  return { commit, ended, forwards: ended ? forwards : null, data, problems: await quiescentProblems(c) };
}

const settled = (aborted: boolean) => ({ commit: aborted ? "conflict" : "committed", ended: true, data: { z: aborted ? 1 : 5, y: aborted ? 1 : 5, left: [] as string[] }, problems: [] });

describe("phase 2 of a transaction that wrote two ranges, each of which moved", () => {
  for (const aborted of [false, true]) {
    it(`ends after three moves that make the two ranges' forwards a cycle (${aborted ? "aborted" : "committed"})`, async () => {
      const r = await run({ moves: 3, aborted });
      expect(r).toMatchObject(settled(aborted));
      expect(r.forwards).toBeLessThanOrEqual(3);
    });
    for (const moves of [0, 1, 2]) {
      it(`ends after ${moves} move(s) (control, ${aborted ? "aborted" : "committed"})`, async () => {
        expect(await run({ moves, aborted })).toMatchObject(settled(aborted));
      });
    }
    it(`settles the rows on their owners although the forwards do not end (control, ${aborted ? "aborted" : "committed"})`, async () => {
      expect((await run({ moves: 3, aborted })).data).toEqual(settled(aborted).data);
    });
  }
});
