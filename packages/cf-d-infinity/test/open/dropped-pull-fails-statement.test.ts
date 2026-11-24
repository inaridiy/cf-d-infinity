// 未解決 (問題 84。2026-11-24、生成器 27 `test/move-metamorphic.test.ts` の seed 54, 56, 158 が発見。
// 自動縮小 seed 158: 1 取引 `UPDATE a SET v = v + 3 WHERE id = 14` + 1 移動 + pull の 1 回喪失;
// 自動縮小 seed 56: 1 取引の COMMIT 時の pull 喪失で `conflict: commit outcome: rpc dropped: pull`):
// 範囲の移動を受け取り中の子シャードが、利用者の文や COMMIT のために必要なグループを親からオンデマンドで
// 引き取る (`arriveStep` -> `fetchStep`) 際、その `pull` RPC が 1 通失われるか親が再起動すると、
// 移動内部の一時的な通信エラー (`rpc dropped: pull` / `fenced instance`) がそのまま利用者の文・COMMIT の
// 失敗として返り、Worker もやり直さない。
//
// 原因:
//   - `fetchStep` (`src/shard/kernel.ts:5204-5207`) は `this.peer(from, "pull", ...)` を `caught` なしで待ち、
//     通信エラーや親の再起動を捕捉してやり直すことも、`migrating:` / `isAskInterrupted` のような
//     再試行可能な断りに包むこともしない。
//   - そのため `arriveStep` (`src/shard/kernel.ts:5075`) を呼んだ `execStep` / `lockedStep` / `prepareStep` /
//     `commitLocalStep` が生の `rpc dropped: pull` (または `fenced instance`) を返し、
//     Worker (`src/client/db.ts:473-475`, `src/types.ts:1452-1453`) は再試行せず利用者に失敗を返す。
//   - 同じ移動経路の旧持ち主への尋ね (`history`/`historyRead`) は、`a former owner could not answer...` に包んで
//     Worker が 5 秒の期限までやり直す約束になっている (`docs/sql-language.md:188 (6)`)。
//
// 不変条件: 規則 4 (AGENTS.md: 行の移動だけで文が失敗してはならない)、
// docs/sql-language.md:181-188 (移動の途中の障害は文の 5 秒の期限のうちはやり直す)。
// 持ち主: シャードのグループ引き取り (`src/shard/kernel.ts:5060-5209` の `arriveStep`/`fetchStep`) と
// Worker の移動再試行判定 (`src/client/db.ts:832`, `src/types.ts:1445-1455`)。
// 直したら test/ へ移す。
import { describe, expect, it } from "vitest";
import { Db } from "../../src/client/db";
import { keyString } from "../../src/keys";
import { ownerOf, regionsOf } from "../../src/routing";
import { SimCluster } from "../sim";

const key = (id: number) => keyString([BigInt(id)]);

async function setupReceivingMove() {
  const c = new SimCluster({ shards: 2, seed: 158 });
  const db = new Db(c);
  await db.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  const rows = Array.from({ length: 16 }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ");
  await db.query(`INSERT INTO a(id, v) VALUES ${rows}`);
  await c.settle();

  const { routing } = await c.catalog();
  const s0Range = regionsOf(routing, "s0")[0]!;
  const on = (shard: string) => {
    for (let i = 1; i <= 16; i++) if (ownerOf(routing, key(i)) === shard) return i;
    throw new Error(`no row on ${shard}`);
  };
  const x = on("s0");
  const y = on("s1");

  // 移動を開いて s2 に move-start だけを知らせる (背景の drain の pull を止めるため listGroups を少し遅らせる)。
  c.net.gate = (m) => (m.method === "listGroups" && m.from === "s2" ? c.sleep(2_000) : undefined);
  await c.moveAt("s0", "s2", s0Range, ["s0", "s2"]);
  return { c, x, y };
}

describe("on-demand pull failure while a shard is receiving a moved range", () => {
  it("retries a dropped pull RPC during a user UPDATE statement instead of failing with rpc dropped: pull", async () => {
    const { c, x } = await setupReceivingMove();
    let dropped = 0;
    c.net.drop = (m) => m.method === "pull" && m.from === "s2" && dropped++ === 0;

    const tx = new Db(c, { retries: 0 });
    await tx.query("BEGIN IMMEDIATE");
    await tx.query("UPDATE a SET v = v + 3 WHERE id = ?", [x]);
    await tx.query("COMMIT");

    expect(dropped).toBe(1);
    const after = await new Db(c).query("SELECT v FROM a WHERE id = ?", [x]);
    expect(after.rows).toEqual([{ v: x * 10 + 3 }]);
  });

  it("retries a dropped pull RPC during COMMIT instead of failing with commit outcome: rpc dropped: pull", async () => {
    const { c, x, y } = await setupReceivingMove();
    // 移動前に x には触れず、y だけ書いた取引ではなく、移動後に x を書いて COMMIT するケース (s2 が prepare/commitLocal で arrive を呼ぶ)。
    // ここでは object 取引 (楽観) で x と y に書いて COMMIT する (x の最初の読み込みも s2 で pull を起こすため、
    // 読み込み後に別の移動で pull を落とす)。
    const c2 = new SimCluster({ shards: 2, seed: 56 });
    await new Db(c2).ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
    await new Db(c2).query(`INSERT INTO a(id, v) VALUES ${Array.from({ length: 16 }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
    await c2.settle();
    const { routing } = await c2.catalog();
    const s0Range = regionsOf(routing, "s0")[0]!;
    const x0 = Array.from({ length: 16 }, (_v, i) => i + 1).find((i) => ownerOf(routing, key(i)) === "s0")!;
    const y0 = Array.from({ length: 16 }, (_v, i) => i + 1).find((i) => ownerOf(routing, key(i)) === "s1")!;

    const tx = await new Db(c2, { retries: 0 }).begin();
    await tx.query("UPDATE a SET v = v + 5 WHERE id = ?", [x0]);
    await tx.query("UPDATE a SET v = v + 5 WHERE id = ?", [y0]);

    // COMMIT の直前に s0 の範囲を s2 へ移動開始し、s2 のオンデマンド pull を 1 回だけ落とす。
    c2.net.gate = (m) => (m.method === "listGroups" && m.from === "s2" ? c2.sleep(2_000) : undefined);
    await c2.moveAt("s0", "s2", s0Range, ["s0", "s2"]);
    let dropped = 0;
    c2.net.drop = (m) => m.method === "pull" && m.from === "s2" && dropped++ === 0;

    await tx.commit();
    expect(dropped).toBe(1);
    const after = await new Db(c2).query("SELECT v FROM a WHERE id = ?", [x0]);
    expect(after.rows).toEqual([{ v: x0 * 10 + 5 }]);
    // c の後始末
    c.net.gate = () => {};
    await c.settle();
  });

  it("retries when the parent shard restarts while on-demand pull is in flight", async () => {
    const { c, x } = await setupReceivingMove();
    let restarted = false;
    c.net.arrive = (m) => {
      if (m.method === "pull" && m.from === "s2" && !restarted) {
        restarted = true;
        // pull が親 s0 の処理に入った直後 (sync() 待ちの間) に親が再起動すると、in-flight の pull が fenced instance で失敗する。
        c.runtime.after(0, () => c.restart("s0"));
      }
    };

    const res = await new Db(c).query("SELECT v FROM a WHERE id = ?", [x]);
    expect(restarted).toBe(true);
    expect(res.rows).toEqual([{ v: x * 10 }]);
  });

  it("control: succeeds when no pull RPC is dropped", async () => {
    const { c, x } = await setupReceivingMove();
    const tx = new Db(c, { retries: 0 });
    await tx.query("BEGIN IMMEDIATE");
    await tx.query("UPDATE a SET v = v + 3 WHERE id = ?", [x]);
    await tx.query("COMMIT");
    const after = await new Db(c).query("SELECT v FROM a WHERE id = ?", [x]);
    expect(after.rows).toEqual([{ v: x * 10 + 3 }]);
  });
});
