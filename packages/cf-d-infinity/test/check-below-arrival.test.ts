// 範囲を受け取ったシャードは、その範囲の確かめを、読んだ時刻が自分の受け持ち始めた時刻より前なら、前の持ち主に尋ねて答える
// (docs/design-refresh-across-move.md の「3 回目の実装の規則」の不変条件 D)。
//
// Worker は、取引が読んだ範囲を、確かめ (T を進める refresh、確定の検証、取引が読んだ表の DROP の前の確かめ) に送るときに、いまの
// 範囲表の持ち主へ分け直す (src/client/db.ts の rehomeSpans)。取引が前の持ち主で読んだ後に範囲が動いていると、確かめは、新しい持ち主に
// 届く。新しい持ち主は、到着より後の自分の記録だけで「変わっていない」と答えてはならない。移動の前に前の持ち主で確定した書き込みと、
// pull に乗って、到着より小さい時刻で自分に適用された確定を見落とす (specs/m23_refresh_across_move.qnt の m23_red_no_peer と
// m23_red_child_from_arrival、m23i_guard_across_move.qnt の m23i_red_no_ask と m23i_red_from_arrival)。だから、窓のうち、受け持ち始める前の
// 部分を、受け取りの記録の渡した側に尋ね (ShardApi.history)、自分の記録は窓の下限から確かめる。
//
// foundation-4 のシャードは、この確かめを `read too old: moved at` で断っていた (不変条件 A の実装の、安全の条件)。この試験は、シャードの
// 入口を直に呼んで、4 つの入口 (refresh、commitLocal、prepare、unchanged) と、3 つの形の範囲 (行を運んだグループ、行のないグループ、
// 全表の claim) で、断らずに答えることと、前の持ち主での確定を見つけることを確かめる。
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
const absent = Array.from({ length: 400 }, (_v, i) => ROWS + 1 + i).find((id) => token(id) >= HALF)!;

describe("a check sent to the new owner of a range", () => {
  // 取引が s0 で読んだ (時刻 T0)。written なら、その後、移動の前に、別の接続が s0 で、動く行を書き、行のない鍵に行を入れて消す。
  // その後、s0 の上の半分が s1 へ動いた。T1 は、s1 が受け取り終えた後の時刻である。
  const setup = async (written: boolean) => {
    const c = new SimCluster({ shards: 1 });
    const db = new Db(c);
    await db.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
    await db.query(`INSERT INTO t VALUES ${ids.map((i) => `(${i}, ${i})`).join(", ")}`);
    const T0 = await c.shard("s0").now({});
    c.time += 10;
    if (written) {
      await db.query("UPDATE t SET v = -1 WHERE id = ?", [BigInt(moving[0]!)]);
      await db.query("INSERT INTO t VALUES (?, 0)", [BigInt(absent)]);
      await db.query("DELETE FROM t WHERE id = ?", [BigInt(absent)]);
      c.time += 10;
    }
    await split(c, "s0", "s1", { range: { start: HALF, end: REGION_TOKENS } });
    c.time += 10;
    const cat = await c.catalog();
    const deps = depsFor(cat, ["t"]);
    const T1 = await c.shard("s1").now({});
    // 行を運んだグループ (到着の記録)、行のないグループ (範囲の床)、全表の範囲 (claim は s1 の区間)。
    const spans: Record<string, Span[]> = {
      "a row that moved": [rowSpan("t", key(moving[0]!), key(moving[0]!))],
      "a key with no row in the moved range": [rowSpan("t", key(absent), key(absent))],
      "the whole table, claimed for the moved range": [{ ...tableSpan("t"), claim: regionsOf(cat.routing, "s1") }],
    };
    return { c, cat, deps, T0, T1, spans };
  };
  it("asks the former owner when the read time is below its arrival, and answers: refresh, the validation of a commit and of a prepare, the check before a DROP", async () => {
    const { c, cat, deps, T0, T1, spans } = await setup(false);
    const s1 = c.shard("s1");
    const before = c.net.log.filter((m) => m.method === "history").length;
    for (const [what, list] of Object.entries(spans)) {
      expect(await s1.refresh({ txn: "t-x", spans: list, from: T0, to: T1, deps, epoch: cat.epoch }), `refresh, ${what}`).toEqual({ ok: true });
      expect(await s1.commitLocal({ txn: `t-c-${what}`, T: T0, writes: [], spans: list, deps, epoch: cat.epoch }), `commit, ${what}`).toMatchObject({ ok: true });
      expect(await s1.prepare({ txn: `t-p-${what}`, T: T0, writes: [], spans: list, anchor: "s0", deps, epoch: cat.epoch }), `prepare, ${what}`).toMatchObject({ ok: true });
      expect(await s1.unchanged({ spans: list, from: T0 }), `the check before a DROP, ${what}`).toEqual({ ok: true });
    }
    // 4 つの入口の、3 つの形の範囲のどれもが、前の持ち主 s0 に尋ねた。
    const asked = c.net.log.filter((m) => m.method === "history").slice(before);
    expect(asked.length).toBe(12);
    expect(asked.every((m) => m.from === "s1" && m.to === "s0")).toBe(true);
  });
  it("fails the check when the former owner committed a change in the window before the move", async () => {
    const { c, cat, deps, T0, T1, spans } = await setup(true);
    const s1 = c.shard("s1");
    const changed = /^history: t changed on shard s0$/;
    for (const [what, list] of Object.entries(spans)) {
      expect(await s1.refresh({ txn: "t-x", spans: list, from: T0, to: T1, deps, epoch: cat.epoch }), `refresh, ${what}`).toEqual({ ok: false, reason: expect.stringMatching(changed) });
      expect(await s1.commitLocal({ txn: `t-c-${what}`, T: T0, writes: [], spans: list, deps, epoch: cat.epoch }), `commit, ${what}`).toEqual({ ok: false, reason: expect.stringMatching(changed) });
      expect(await s1.prepare({ txn: `t-p-${what}`, T: T0, writes: [], spans: list, anchor: "s0", deps, epoch: cat.epoch }), `prepare, ${what}`)
        .toEqual({ ok: false, reason: expect.stringMatching(changed) });
      expect(await s1.unchanged({ spans: list, from: T0 }), `the check before a DROP, ${what}`).toEqual({ ok: false, reason: expect.stringMatching(changed) });
    }
  });
  it("is answered from the read time on by its own records, without asking, once the read time is at or after its arrival", async () => {
    const { c, cat, deps, T1, spans } = await setup(true);
    const s1 = c.shard("s1");
    c.time += 10;
    const T2 = await s1.now({});
    const before = c.net.log.filter((m) => m.method === "history").length;
    for (const [what, list] of Object.entries(spans)) {
      expect(await s1.refresh({ txn: "t-x", spans: list, from: T1, to: T2, deps, epoch: cat.epoch }), `refresh, ${what}`).toEqual({ ok: true });
      expect(await s1.unchanged({ spans: list, from: T1 }), `the check before a DROP, ${what}`).toEqual({ ok: true });
      expect(await s1.commitLocal({ txn: `t-c-${what}`, T: T1, writes: [], spans: list, deps, epoch: cat.epoch }), `commit, ${what}`).toMatchObject({ ok: true });
    }
    expect(c.net.log.filter((m) => m.method === "history").length).toBe(before);
    // 読んだ時刻より後に s1 で確定した書き込みは、変更として数える。
    await new Db(c).query("UPDATE t SET v = v + 1 WHERE id = ?", [BigInt(moving[0]!)]);
    const T3 = await s1.now({});
    expect(await s1.refresh({ txn: "t-x", spans: spans["a row that moved"]!, from: T1, to: T3, deps, epoch: cat.epoch })).toMatchObject({ ok: false, reason: "refresh: span changed" });
    expect(await s1.unchanged({ spans: spans["a row that moved"]!, from: T1 })).toMatchObject({ ok: false });
  });
});
