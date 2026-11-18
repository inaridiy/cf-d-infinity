// 未解決 (計画書の未解決の問題 37 の続き。docs/design-refresh-across-move.md の「不変条件 F の実装」の「Worker の側に残したもの」): 分割の
// 前に、動く行を行ロックを取って読んだ取引は、分割の後の文と COMMIT が競合で断られる。
//
// シャードは、2026-11-18 から、行ロックを行と一緒に新しい持ち主へ運ぶ。ほかの接続の書き込みは、分割がないときと同じに、取引が終わるまで
// 待つ (test/lock-carry-replays.test.ts)。断るのは Worker で、範囲表を取り替えるときに、行ロックを取って読んだ範囲 (since のある範囲) が
// 動いていれば、競合を投げる (src/client/db.ts の Txn.assertInPlace)。この条件は、ロックが読んだシャードのメモリにだけある、という前提で
// 置かれた。直すには、その範囲を、since のない範囲と同じく、確かめと確定に送るときに、いまの持ち主へ分け直す規則が要る。
// 分割がなければ、同じ取引は、読み直しも COMMIT も通り、ほかの接続の書き込みは COMMIT まで待つ。
import { describe, expect, it } from "vitest";
import { split } from "../../src/autoscaler";
import { Db } from "../../src/client/db";
import { keyString } from "../../src/keys";
import { regionsOf, SUBSLOTS, tokenOf } from "../../src/routing";
import { SimCluster } from "../sim";

const ROWS = 30;
const key = (id: number) => keyString([BigInt(id)]);
const token = (id: number) => tokenOf(key(id), key(id));
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message);

describe("a transaction that read a row under a lock before the row's range moved", () => {
  it("reads the row again and commits, and another connection's write waits for the COMMIT", async () => {
    const c = new SimCluster({ shards: 1 });
    const db = new Db(c);
    await db.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
    await db.query(`INSERT INTO a VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
    await c.settle();
    const X = Array.from({ length: ROWS }, (_v, i) => i + 1).sort((a, b) => token(a) - token(b)).at(-1)!;
    const L = new Db(c, { retries: 0 });
    await L.query("BEGIN IMMEDIATE");
    const first = (await L.query("SELECT v FROM a WHERE id = ?", [X])).rows;
    const cut = Math.floor(token(X) / SUBSLOTS) * SUBSLOTS;
    await split(c, "s0", "s1", { range: { start: cut, end: regionsOf((await c.catalog()).routing, "s0").find((x) => token(X) >= x.start && token(X) < x.end)!.end } });
    let wroteAt = -1;
    const t0 = c.runtime.now();
    const w = outcome(new Db(c).query("UPDATE a SET v = v + 1 WHERE id = ?", [X])).then((x) => {
      wroteAt = c.runtime.now() - t0;
      return x;
    });
    await c.sleep(500);
    const again = await L.query("SELECT v FROM a WHERE id = ?", [X]).then((r) => r.rows, (e: Error) => e.message);
    const commit = await outcome(L.query("COMMIT"));
    expect({ first, again, commit, w: await w, waitedForCommit: wroteAt >= 500 }).toEqual({
      first: [{ v: X * 10 }], again: [{ v: X * 10 }], commit: "ok", w: "ok", waitedForCommit: true,
    });
  });
});
