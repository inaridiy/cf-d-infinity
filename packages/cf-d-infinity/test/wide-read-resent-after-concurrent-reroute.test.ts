// 取引の全表の読みが要求を送り直すまでの間に、同じ取引の別の文が、範囲の移動で断られて取引の範囲表を取り替える場合
// (docs/design-refresh-across-move.md の「3 回目の実装の規則」の不変条件 A、specs/m23f_statement_snapshot.qnt の otherSwap と staleTest)。
//
//   1. 取引が、s0 に残る行を読む。T = T0。
//   2. 取引の全表の読みを、s0 と s1 へ送る。どちらも T0 で答える。s0 の答えは、試験が止めておく。
//   3. その間に、s0 の上の半分が s2 へ移る。
//   4. 別の接続が、移った行 b を、移動の後に s2 で書く。同じ取引の別の文 (b の主キーの読み) を、並べて流す。s0 は `not owner` で断り、
//      取引は範囲表を取り替えて、文を s2 へ送る。s2 は、b に T0 より新しい確定があるので `moved at` と答え (fresh な読み)、取引は、記録した
//      読み (1 の行と、s1 の全表の答え) が変わっていないことを確かめて、T を進める。
//   5. 止めていた s0 の答えを通す。T0 の古い答えなので、取引は s0 へ同じ文を送り直す (Txn.call の stale)。
//
// 2026-11-17 までのコードは、宛先を、文を実行し始めたときの範囲表 (s0 と s1) で決め、送り直す要求の claim を、送るときの取引の範囲表
// (s0 は下の半分) で作った。s2 へ移った区間を誰にも尋ねず、数え上げが移った行を落とした (foundation-4 の e4190e4 で落ちる)。
// 1 つの取引の文を並べて流す形は、Service Binding の取引 (src/entrypoint.ts の RemoteTx) で起きる。
// 正しい振る舞いは、全部の行を数えるか、文を誤りで終えることである。いまは、送る前の確かめが試みを捨て、文を新しい範囲表で計画し直す
// (src/client/db.ts の Attempt)。全表の読みの区間の検査 (test/sim.ts の checkTiling) も、抜けた区間を報告する。
// 2026-11-18 から、1 つの取引の利用者の文は、受け取った順に 1 つずつ実行する (src/client/db.ts の Turns。docs/design-refresh-across-move.md の
// 「Worker 側の残り (2026-11-17)」の 5)。この試験は、同じ取引の別の文が、文の要求を待つ間に範囲表を取り替える形を作るために、取引の Db に
// 欠陥のスイッチ overlapStatements (並べて実行する、それまでの形) を入れる。確かめる守り (文の試み、送る前の確かめ、T と違う時刻の答えの
// 読み直し) は、文の中で範囲表が取り替わる道 (T を進める確かめが、範囲の移動で断られて範囲表を取り直し、それで通る道。不変条件 B と D の
// 後で開く) のために、いまも要る。
import { describe, expect, it } from "vitest";
import { Db } from "../src/client/db";
import { keyString } from "../src/keys";
import { REGION_TOKENS, SUBSLOTS, tokenOf } from "../src/routing";
import { SimCluster } from "./sim";

const ROWS = 40;
const key = (id: number) => keyString([BigInt(id)]);
const ids = Array.from({ length: ROWS }, (_v, i) => i + 1);
const token = (id: number) => tokenOf(key(id), key(id));

describe("a transaction's whole-table read that is sent again after another statement of the same transaction took a newer range table", () => {
  it("counts every row or fails, and never drops the rows that moved", async () => {
    const c = new SimCluster({ shards: 2 });
    const db = new Db(c);
    await db.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
    await db.query(`INSERT INTO t VALUES ${ids.map((i) => `(${i}, ${i})`).join(", ")}`);
    const half = Math.floor(REGION_TOKENS / 2 / SUBSLOTS) * SUBSLOTS;
    const cut = Math.floor(REGION_TOKENS / 4 / SUBSLOTS) * SUBSLOTS;
    const stay = ids.filter((id) => token(id) < cut);
    const moving = ids.filter((id) => token(id) >= cut && token(id) < half);
    expect(stay.length).toBeGreaterThan(0);
    expect(moving.length).toBeGreaterThan(0);

    const tx = await new Db(c, { retries: 0, faults: { overlapStatements: true } }).begin();
    await tx.query("SELECT v FROM t WHERE id = ?", [stay[0]!]);

    // s0 の全表の読みの答えを止める。
    let release!: () => void;
    const held = new Promise<void>((done) => (release = done));
    let holding = false;
    c.net.reply = (m) => {
      if (m.from === "client" && m.to === "s0" && m.method === "exec" && /count/i.test((m.req as { sql: string }).sql) && !holding) {
        holding = true;
        return held;
      }
      return undefined;
    };
    const counted = tx.query("SELECT count(*) AS n FROM t").then((x) => x.rows[0], (e: Error) => `error ${e.message}`);
    for (let i = 0; i < 200 && !holding; i++) await c.sleep(5);
    expect(holding).toBe(true);
    await c.moveAt("s0", "s2", { start: cut, end: half }, ["s0", "s2"]);
    for (let i = 0; i < 400 && (await c.moves()).length > 0; i++) await c.sleep(50);
    expect(await c.moves()).toEqual([]);

    // 同じ取引の別の文。s0 に断られて、取引の範囲表を取り替え、T を、b の確定の後へ進める。
    const T0 = tx.T!;
    await db.query("UPDATE t SET v = -1 WHERE id = ?", [moving[0]!]);
    expect((await tx.query("SELECT v FROM t WHERE id = ?", [moving[0]!])).rows).toEqual([{ v: -1 }]);
    expect(tx.T!).toBeGreaterThan(T0);

    release();
    const out = await counted;
    if (typeof out === "string") expect(out).toMatch(/^error (conflict|read too old)/);
    else expect(out).toEqual({ n: ROWS });
  });
});
