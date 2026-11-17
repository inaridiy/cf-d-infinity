// 範囲を受け取ったシャードは、その範囲の確かめを、読んだ時刻が自分の受け持ち始めた時刻より前なら断る
// (docs/design-refresh-across-move.md の「3 回目の実装の規則」の不変条件 A の規則 5 の、安全の条件)。
//
// Worker は、取引が読んだ範囲を、確かめ (T を進める refresh、確定の検証、取引が読んだ表の DROP の前の確かめ) に送るときに、いまの
// 範囲表の持ち主へ分け直す (src/client/db.ts の rehomeSpans)。取引が前の持ち主で読んだ後に範囲が動いていると、確かめは、新しい持ち主に
// 届く。新しい持ち主は、読んだ時刻より後に自分で確定した書き込みがなくても、「変わっていない」と答えてはならない。到着より後の自分の
// 記録だけを見ると、移動の前に前の持ち主で確定した書き込みと、pull に乗って、到着より小さい時刻で自分に適用された確定を見落とす
// (specs/m23_refresh_across_move.qnt の m23_red_child_from_arrival と m23_red_child_alone、m23i_guard_across_move.qnt の
// m23i_red_from_arrival)。前の持ち主に尋ねて窓を埋める規則 (不変条件 B と D) が入るまでは、断るのが正しい。
//
// シャードの確かめの入口は、どれも、同期区間の入口 (src/shard/kernel.ts の enter) を、読んだ時刻で通る。enter の assertOwned が、時刻を、
// グループの到着の m、範囲の床、全表の範囲ではそのシャードの到着と床の最大と比べて、`read too old: moved at` で断る。この試験は、
// シャードの入口を直に呼んで、それを確かめる (foundation-4 の e4190e4 のシャードで通る。Worker が分け直すようになる前から、シャードは
// 断っていた)。読んだ時刻が到着以降の確かめには、自分の記録で答える。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { rowSpan, tableSpan } from "../src/client/spans";
import { keyString } from "../src/keys";
import { REGION_TOKENS, regionsOf, SUBSLOTS, tokenOf } from "../src/routing";
import type { Span } from "../src/types";
import { depsFor, SimCluster } from "./sim";

const ROWS = 40;
const key = (id: number) => keyString([BigInt(id)]);
const ids = Array.from({ length: ROWS }, (_v, i) => i + 1);
const token = (id: number) => tokenOf(key(id), key(id));
const HALF = Math.floor(REGION_TOKENS / 2 / SUBSLOTS) * SUBSLOTS;
const moving = ids.filter((id) => token(id) >= HALF);
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message);

describe("a check sent to the new owner of a range", () => {
  // 取引が s0 で読んだ (時刻 T0)。その後、s0 の上の半分が s1 へ動いた。T1 は、s1 が受け取り終えた後の時刻である。
  const setup = async () => {
    const c = new SimCluster({ shards: 1 });
    const db = new Db(c);
    await db.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
    await db.query(`INSERT INTO t VALUES ${ids.map((i) => `(${i}, ${i})`).join(", ")}`);
    const T0 = await c.shard("s0").now({});
    c.time += 10;
    await split(c, "s0", "s1", { range: { start: HALF, end: REGION_TOKENS } });
    c.time += 10;
    const cat = await c.catalog();
    const deps = depsFor(cat, ["t"]);
    const T1 = await c.shard("s1").now({});
    // 行を運んだグループ (到着の記録)、行のないグループ (範囲の床)、全表の範囲 (claim は s1 の区間)。
    const absent = Array.from({ length: 400 }, (_v, i) => ROWS + 1 + i).find((id) => token(id) >= HALF)!;
    const spans: Record<string, Span[]> = {
      "a row that moved": [rowSpan("t", key(moving[0]!), key(moving[0]!))],
      "a key with no row in the moved range": [rowSpan("t", key(absent), key(absent))],
      "the whole table, claimed for the moved range": [{ ...tableSpan("t"), claim: regionsOf(cat.routing, "s1") }],
    };
    return { c, cat, deps, T0, T1, spans };
  };
  it("is refused with read too old when the read time is below its arrival: refresh, the validation of a commit and of a prepare, the check before a DROP", async () => {
    const { c, cat, deps, T0, T1, spans } = await setup();
    const s1 = c.shard("s1");
    const refused = /^read too old: moved at \d+$/;
    for (const [what, list] of Object.entries(spans)) {
      expect(await s1.refresh({ txn: "t-x", spans: list, from: T0, to: T1, deps }), `refresh, ${what}`).toEqual({ ok: false, reason: expect.stringMatching(refused) });
      expect(await outcome(s1.commitLocal({ txn: `t-c-${what}`, T: T0, writes: [], spans: list, deps, epoch: cat.epoch })), `commit, ${what}`).toMatch(refused);
      expect(await s1.prepare({ txn: `t-p-${what}`, T: T0, writes: [], spans: list, anchor: "s0", deps, epoch: cat.epoch }), `prepare, ${what}`)
        .toEqual({ ok: false, reason: expect.stringMatching(refused) });
      expect(await s1.unchanged({ spans: list, from: T0 }), `the check before a DROP, ${what}`).toEqual({ ok: false, reason: expect.stringMatching(refused) });
    }
  });
  it("is answered from the read time on, once the read time is at or after its arrival", async () => {
    const { c, cat, deps, T1, spans } = await setup();
    const s1 = c.shard("s1");
    c.time += 10;
    const T2 = await s1.now({});
    for (const [what, list] of Object.entries(spans)) {
      expect(await s1.refresh({ txn: "t-x", spans: list, from: T1, to: T2, deps }), `refresh, ${what}`).toEqual({ ok: true });
      expect(await s1.unchanged({ spans: list, from: T1 }), `the check before a DROP, ${what}`).toEqual({ ok: true });
      expect(await s1.commitLocal({ txn: `t-c-${what}`, T: T1, writes: [], spans: list, deps, epoch: cat.epoch }), `commit, ${what}`).toMatchObject({ ok: true });
    }
    // 読んだ時刻より後に s1 で確定した書き込みは、変更として数える。
    await new Db(c).query("UPDATE t SET v = v + 1 WHERE id = ?", [BigInt(moving[0]!)]);
    const T3 = await s1.now({});
    expect(await s1.refresh({ txn: "t-x", spans: spans["a row that moved"]!, from: T1, to: T3, deps })).toMatchObject({ ok: false, reason: "refresh: span changed" });
    expect(await s1.unchanged({ spans: spans["a row that moved"]!, from: T1 })).toMatchObject({ ok: false });
  });
});
