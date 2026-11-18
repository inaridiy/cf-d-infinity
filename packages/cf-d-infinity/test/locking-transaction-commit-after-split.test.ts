// SQL の BEGIN の取引 (書き込みが行ロックを取る悲観的な取引) は、分割の前に動いた範囲に触れていなければ、分割の後に動いた行を書いて
// 確定する (計画書の未解決の問題 37 の続き。2026-11-17 に、docs/design-refresh-across-move.md の不変条件 D で直した)。
//
// SQL の BEGIN の取引は、書き込みを最新の状態で実行して行ロックを取る (読み取り時刻 T は最初の文のまま)。子は、その書き込みを受ける。
// COMMIT では、子の prepare が、書き込みと読んだ範囲の窓の下限 (書き込みは、行ロックを取って読んだ時刻 F) から検証する。窓が、子の
// 受け持ち始めた時刻より前から始まる部分は、前の持ち主に尋ねる。T では所有を確かめない。直す前は、子が、取引の T で所有を確かめて、
// `read too old: moved at m` で断り、anchor が取引を中止していた。同じ取引の、行ロックを取らない読み (2 文目以降の SELECT) も、
// 読み取り時刻を進めようとして断られていた。分割がなければ、同じ取引は確定する (AGENTS.md の規則 4)。見つけたのは、段 2 の作業の確かめ
// (2026-11-15)。行ロックを取って読んだ後に、その行の範囲が動く形は、行ロックを運ぶ規則 (不変条件 F) が要り、ここでは作らない。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { keyString } from "../src/keys";
import { ownerOf, SUBSLOTS, tokenOf } from "../src/routing";
import { SimCluster } from "./sim";

const ROWS = 40;
const key = (id: number) => keyString([BigInt(id)]);
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message);

describe("a locking transaction (SQL BEGIN) that writes a moved row after a split", () => {
  for (const begin of ["BEGIN", "BEGIN IMMEDIATE"]) {
    it(`commits, as it would without the split (${begin})`, async () => {
      const c = new SimCluster({ shards: 1 });
      const admin = new Db(c);
      await admin.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
      await admin.query(`INSERT INTO t VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${i + 1})`).join(", ")}`);
      const r = (await c.catalog()).routing.ranges.find((x) => x.shard === "s0")!;
      const cut = Math.floor((r.start + r.end) / 2 / SUBSLOTS) * SUBSLOTS;
      const ids = Array.from({ length: ROWS }, (_v, i) => i + 1);
      const stay = ids.find((id) => tokenOf(key(id), key(id)) < cut)!;
      const db = new Db(c, { retries: 0 });
      await db.query(begin);
      expect((await db.query("SELECT v FROM t WHERE id = ?", [stay])).rows).toEqual([{ v: stay }]);
      await split(c, "s0", "s1", { range: { start: cut, end: r.end } });
      const { routing } = await c.catalog();
      const moved = ids.find((id) => ownerOf(routing, key(id)) === "s1")!;
      expect(await outcome(db.query("UPDATE t SET v = v + 100 WHERE id = ?", [moved]))).toBe("ok");
      expect(await outcome(db.query("COMMIT"))).toBe("ok");
      expect((await new Db(c).query("SELECT v FROM t WHERE id = ?", [moved])).rows).toEqual([{ v: moved + 100 }]);
    });
  }
});
