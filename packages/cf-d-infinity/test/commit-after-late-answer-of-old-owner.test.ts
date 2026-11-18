// 取引が範囲表を取り替えた後で、前の持ち主が移動の前に答えた応答が届き、その範囲が前の持ち主のものとして記録に残る場合の COMMIT
// (docs/design-refresh-across-move.md の「3 回目の実装の規則」の不変条件 A の規則 5 の、「範囲表を取り替えた後に届いた応答の範囲」)。
//
//   1. 取引が、s0 に残る行を読む。T = T0。
//   2. 取引が、後で動く行 a の読みを s0 へ送る。s0 は T0 で答える。その応答は、試験が止めておく。
//   3. その間に、s0 の上の半分 (行 a を含む) が s1 へ移る。
//   4. 別の接続が、移った別の行 b を、移動の後に s1 で書く。同じ取引の別の文 (b の読み) を、並べて流す。s0 は `not owner` で断り、取引は
//      範囲表を取り替えて、文を s1 へ送る。s1 は、b に T0 より新しい確定があるので `moved at` と答え (fresh な読み)、取引は、記録した読み
//      (1 の行だけ) が変わっていないことを確かめて、T を進める。
//   5. 止めていた応答を通す。T0 の古い答えなので、取引は使わずに、行 a を s1 で読み直す。捨てた答えの範囲は、s0 のものとして記録に
//      残っている (範囲は、応答が届いたときに記録する)。
//   6. 取引が、s0 に残る行を書いて COMMIT する。誰も、取引が読んだ行を書いていない。
//
// 2026-11-17 までのコードは、確定の検証で、行 a の範囲を、記録したシャード s0 へ送った。s0 は、手放した範囲の確かめを `not owner` で
// 断り、COMMIT が `not owner` で失敗した (foundation-4 の e4190e4 で落ちる)。分割がなければ、同じ取引は確定する (AGENTS.md の規則 4)。
// 1 つの取引の文を並べて流す形は、Service Binding の取引 (src/entrypoint.ts の RemoteTx) で起きる。
// いまは、確定が、読んだ範囲をいまの範囲表の持ち主へ分け直して送る (src/client/db.ts の Txn.rehome)。取引の T は s1 の到着以降なので、
// s1 は、自分の記録で確かめに答える。
// 2026-11-18 から、1 つの取引の利用者の文は、受け取った順に 1 つずつ実行する (src/client/db.ts の Turns。docs/design-refresh-across-move.md の
// 「Worker 側の残り (2026-11-17)」の 5)。この試験は、同じ取引の別の文が、文の要求を待つ間に範囲表を取り替える形を作るために、取引の Db に
// 欠陥のスイッチ overlapStatements (並べて実行する、それまでの形) を入れる。確かめる守り (文の試み、送る前の確かめ、T と違う時刻の答えの
// 読み直し) は、文の中で範囲表が取り替わる道 (T を進める確かめが、範囲の移動で断られて範囲表を取り直し、それで通る道。不変条件 B と D の
// 後で開く) のために、いまも要る。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { keyString } from "../src/keys";
import { REGION_TOKENS, SUBSLOTS, tokenOf } from "../src/routing";
import type { ExecReq } from "../src/types";
import { SimCluster } from "./sim";

const ROWS = 40;
const key = (id: number) => keyString([BigInt(id)]);
const ids = Array.from({ length: ROWS }, (_v, i) => i + 1);
const token = (id: number) => tokenOf(key(id), key(id));
const HALF = Math.floor(REGION_TOKENS / 2 / SUBSLOTS) * SUBSLOTS;
const stay = ids.filter((id) => token(id) < HALF);
const moving = ids.filter((id) => token(id) >= HALF);
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message);

describe("a transaction that took a newer range table before an answer of the old owner arrived", () => {
  it("commits when nobody wrote the rows it read", async () => {
    const c = new SimCluster({ shards: 1 });
    const admin = new Db(c);
    await admin.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
    await admin.query(`INSERT INTO t VALUES ${ids.map((i) => `(${i}, ${i})`).join(", ")}`);
    const tx = await new Db(c, { retries: 0, faults: { overlapStatements: true } }).begin();
    await tx.query("SELECT v FROM t WHERE id = ?", [BigInt(stay[1]!)]);
    const T0 = tx.T!;

    // 動く行 a の読みの応答を止める。
    let release!: () => void;
    const held = new Promise<void>((done) => (release = done));
    let holding = false;
    c.net.reply = (m) => {
      if (!holding && m.from === "client" && m.to === "s0" && m.method === "exec" && (m.req as ExecReq).params?.[0] === BigInt(moving[0]!)) {
        holding = true;
        return held;
      }
      return undefined;
    };
    const pending = tx.query("SELECT v FROM t WHERE id = ?", [BigInt(moving[0]!)]);
    for (let i = 0; i < 200 && !holding; i++) await c.sleep(5);
    expect(holding).toBe(true);
    await split(c, "s0", "s1", { range: { start: HALF, end: REGION_TOKENS } });

    // 同じ取引の別の文。取引の範囲表を取り替え、T を、b の確定の後へ進める。
    await admin.query("UPDATE t SET v = -1 WHERE id = ?", [BigInt(moving[1]!)]);
    expect((await tx.query("SELECT v FROM t WHERE id = ?", [BigInt(moving[1]!)])).rows).toEqual([{ v: -1 }]);
    expect(tx.T!).toBeGreaterThan(T0);
    release();
    expect((await pending).rows).toEqual([{ v: moving[0]! }]);

    await tx.query("UPDATE t SET v = v + 100 WHERE id = ?", [BigInt(stay[0]!)]);
    expect(await outcome(tx.commit())).toBe("ok");
    expect((await new Db(c).query("SELECT v FROM t WHERE id = ?", [BigInt(stay[0]!)])).rows).toEqual([{ v: stay[0]! + 100 }]);
  });
});
