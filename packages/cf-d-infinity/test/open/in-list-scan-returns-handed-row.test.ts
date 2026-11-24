// 未解決 (問題 83。2026-11-24、生成器 27 `test/move-metamorphic.test.ts` の seed 109, 111, 254 が発見。
// 遅延・喪失・再起動なしの自動縮小 seed 111: 1 文 `UPDATE a SET v = v + 8 WHERE id IN (3, 8)` + 1 回の半分割):
// 範囲の移動で片方の鍵 k2 が子シャードへ移り、親シャード s0 に k2 の行が (fence 中または ack 待ちで) まだ残っている間に、
// 親に残る鍵 k1 と移った鍵 k2 の両方を指す `WHERE id IN (k1, k2)` の文を実行すると、
// 親シャードが自分の宣言した span (sk(k1)) の外の k2 も返してしまい (spanEscape)、
// Worker の SQLite が同じ主キー k2 を 2 回取り込んで `UNIQUE constraint failed: a.id` で失敗する。
//
// 原因:
//   - プランナ `scanOf` (`src/sql/plan.ts:583-590`) は `WHERE (id IN (k1, k2))` の条件全体をそのまま走査 SQL に押し下げ、
//     `sks: [k1, k2]` を付ける。
//   - Worker `ReadScope.resolve` -> `groupByShard` (`src/client/db.ts:851-858, 956`) は、新しい範囲表で
//     s0 に `spans: [sk(k1)]`、子 s2 に `spans: [sk(k2)]` を割り当てて、同じ `WHERE (id IN (k1, k2))` を両シャードへ送る。
//   - シャードの `claimCuts` (`src/shard/kernel.ts:2251-2255`) は `if (!isWideSpan(span)) continue;` として
//     全表走査 (wide span) しか切らず、shard key で絞った span について fence 中 / ack 待ちの行を隠さない。
//   - そのため s0 は k1 だけでなく手放した k2 の行も返し、s2 も k2 を返す。
//     UPDATE / SELECT のどちらも Worker の SQLite への行読み込みで `UNIQUE constraint failed: a.id` になる。
//
// 不変条件: 不変条件 B (移動で手放した行は、いまの読みに使わない。docs/design-refresh-across-move.md) と
// 規則 4 (AGENTS.md: 行の移動だけで文が失敗してはならない)。
// 持ち主: シャードの読みの経路の所有外の行の除去 (`src/shard/kernel.ts:2251-2274` の `claimCuts`/`cut`)、
// または Worker の走査条件の shard key ごとの絞り込み (`src/client/db.ts` / `src/sql/plan.ts`)。
// 直したら test/ へ移す。
import { describe, expect, it } from "vitest";
import { split } from "../../src/autoscaler";
import { Db } from "../../src/client/db";
import { keyString } from "../../src/keys";
import { ownerOf, regionsOf, SUBSLOTS, tokenOf } from "../../src/routing";
import { SimCluster } from "../sim";

const key = (id: number) => keyString([BigInt(id)]);
const tok = (id: number) => tokenOf(key(id), key(id));

async function setupWithSplit(opts: { move: boolean; holdAck: boolean }) {
  const c = new SimCluster({ shards: 2, seed: 111 });
  const db = new Db(c);
  await db.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, g INTEGER NOT NULL, v INTEGER NOT NULL)");
  const rows = Array.from({ length: 20 }, (_v, i) => `(${i + 1}, ${i % 4}, ${(i + 1) * 10})`).join(", ");
  await db.query(`INSERT INTO a(id, g, v) VALUES ${rows}`);
  await c.settle();

  const { routing } = await c.catalog();
  const s0Reg = regionsOf(routing, "s0")[0]!;
  const s0Ids = Array.from({ length: 20 }, (_v, i) => i + 1)
    .filter((id) => ownerOf(routing, key(id)) === "s0")
    .sort((a, b) => tok(a) - tok(b));
  const mid = Math.floor((s0Reg.start + s0Reg.end) / 2 / SUBSLOTS) * SUBSLOTS;
  const k1 = s0Ids.find((id) => tok(id) < mid)!;
  const k2 = s0Ids.find((id) => tok(id) >= mid)!;
  const moveRange = { start: Math.floor(tok(k2) / SUBSLOTS) * SUBSLOTS, end: s0Reg.end };

  let releaseAck!: () => void;
  const ackHeld = new Promise<void>((r) => (releaseAck = r));
  let ackSeen = false;
  if (opts.holdAck) {
    c.net.gate = (m) => {
      if (m.method === "ack" && m.to === "s0") {
        ackSeen = true;
        return ackHeld;
      }
      return undefined;
    };
  }

  let moving: Promise<unknown> | null = null;
  if (opts.move) {
    moving = split(c, "s0", "s2", { range: moveRange }).catch((e) => e);
    if (opts.holdAck) {
      for (let i = 0; i < 400 && !ackSeen; i++) await c.sleep(1);
      expect(ackSeen).toBe(true);
    } else {
      await moving;
      for (let i = 0; i < 200 && (await c.moves()).length > 0; i++) await c.sleep(20);
    }
  }

  const finish = async () => {
    releaseAck?.();
    if (moving) await moving;
    for (let i = 0; i < 200 && (await c.moves()).length > 0; i++) await c.sleep(20);
    await c.settle();
  };

  return { c, k1, k2, finish };
}

describe("multi-key IN-list scan while one key was handed off and awaits ack on the former owner", () => {
  it("UPDATE ... WHERE id IN (k1, k2) succeeds without duplicate row or span escape", async () => {
    const { c, k1, k2, finish } = await setupWithSplit({ move: true, holdAck: true });
    try {
      const tx = await new Db(c, { retries: 0 }).begin();
      const res = await tx.query("UPDATE a SET v = v + 8 WHERE id IN (?, ?)", [k1, k2]);
      await tx.commit();
      expect(res.changes).toBe(2);
    } finally {
      await finish();
    }
    const after = await new Db(c).query("SELECT id, v FROM a WHERE id IN (?, ?) ORDER BY id", [k1, k2]);
    expect(after.rows).toEqual(
      [k1, k2]
        .sort((a, b) => a - b)
        .map((id) => ({ id, v: id * 10 + 8 })),
    );
  });

  it("SELECT ... WHERE id IN (k1, k2) returns each row once without duplicate row or span escape", async () => {
    const { c, k1, k2, finish } = await setupWithSplit({ move: true, holdAck: true });
    try {
      const res = await new Db(c).query("SELECT id, v FROM a WHERE id IN (?, ?) ORDER BY id", [k1, k2]);
      expect(res.rows).toEqual(
        [k1, k2]
          .sort((a, b) => a - b)
          .map((id) => ({ id, v: id * 10 })),
      );
    } finally {
      await finish();
    }
  });

  it("control: succeeds when no move happens", async () => {
    const { c, k1, k2, finish } = await setupWithSplit({ move: false, holdAck: false });
    try {
      const res = await new Db(c).query("UPDATE a SET v = v + 8 WHERE id IN (?, ?)", [k1, k2]);
      expect(res.changes).toBe(2);
    } finally {
      await finish();
    }
  });

  it("control: succeeds after the move's ack has deleted the handed copy on the parent", async () => {
    const { c, k1, k2, finish } = await setupWithSplit({ move: true, holdAck: false });
    try {
      const res = await new Db(c).query("UPDATE a SET v = v + 8 WHERE id IN (?, ?)", [k1, k2]);
      expect(res.changes).toBe(2);
    } finally {
      await finish();
    }
  });
});
