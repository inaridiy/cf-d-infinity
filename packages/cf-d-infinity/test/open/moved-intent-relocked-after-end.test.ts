// 未解決 (番号はまだない。2026-11-24 に、取引がシャードで終わる場所の一覧 (docs/design-refresh-across-move.md の「取引の終わりと、運んだロック」)
// から予想して、再現で確かめた): 失敗した COMMIT の後 (取引は終わり、Worker は unlock を送った)、取引が書いた行の範囲が、遅れた abort より
// 先に動くと、abort は、intent を運んだ先で、終わった取引に行のロックを与え直す。ロックは、lease の期限 (prepare から 5 秒から 7.5 秒) まで、
// 別の接続の書き込みを待たせる。分割がなければ起きない (規則 4)。
// 終わった取引の行ロックの判定 (test/lock-leaks.ts) は、elle-sim の reference-full の seed 6、10、12 で、同じ形を見つける (残ったロックは、
// その後の分割で運ばれ続け、実行は時間の上限 60 秒を超える)。
//
// 順序。悲観の取引 L は、s0 の行 X を書き (ロックを取る)、s1 の行 R を読み、s1 の行 Y を書く。別の接続が R を書くので、L の COMMIT は
// anchor (s1) の確かめで断られる。s0 は、その前に prepare に答えていて、X の intent を持つ (intent は、行ロックの持ち主を保存している。
// prepare は、intent を置いた行のロックを放す。M24d の KEEP_LOCKS の形 2)。anchor の abort が s0 に届く前に、Worker の unlock が s0 に届き、
// s0 は取引が終わったと覚える (ended)。X の範囲が s2 へ動く。pull は intent を運ぶ。ロックは、prepare が放したので、運ばれず、運んだ記録
// (__carried) もない。だから、s0 は unlock を s2 へ転送していないし、これからも転送しない。遅れて届いた abort は、s0 から、intent の
// 行き先 s2 へ転送され (forwards)、s2 は、取引が終わったことを知らないので、X のロックを与え直す (dropAbortedIntent)。
// 移動がなければ、s0 の ended が与え直しを止める (下の 1 つめ)。
//
// 問題 69 と同じ不変条件 (F の「終わった取引のロックは残らない」) で、持ち主も同じ (シャードの「取引の終わり」) だが、形が違う。問題 69 は、
// 確定の適用が、運んだロックへ終わりを伝えない。こちらは、unlock が、運んだ intent へ終わりを伝えない。終わりの転送が見るのは、運んだ
// ロックの記録だけで、運んだ intent の記録 (__moved_txn) ではない。この再現では、unlock は intent が動く前に届くので、転送だけでは足りず、
// 終わりが intent から行ロックの持ち主を消す規則も要る (モデルは specs/m23r_lock_end.qnt の m23rw_core。m23rw_red_fwd_only が、この順)。
// 直したら test/ へ移す。
import { describe, expect, it } from "vitest";
import { split } from "../../src/autoscaler";
import { Db } from "../../src/client/db";
import { keyString } from "../../src/keys";
import { ownerOf, regionsOf, SUBSLOTS, tokenOf } from "../../src/routing";
import type { ShardKernel } from "../../src/shard/kernel";
import { SimCluster } from "../sim";

const ROWS = 40;
const key = (id: number) => keyString([BigInt(id)]);
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message.replace(/:.*/s, ""));

const token = (id: number) => tokenOf(key(id), key(id));
async function run(moves: boolean) {
  const c = new SimCluster({ shards: 2 });
  const db = new Db(c);
  await db.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO a VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
  await c.settle();
  const { routing } = await c.catalog();
  const ids = Array.from({ length: ROWS }, (_v, i) => i + 1);
  const X = ids.filter((id) => ownerOf(routing, key(id)) === "s0").sort((a, b) => token(a) - token(b)).at(-1)!;
  const cut = Math.floor(token(X) / SUBSLOTS) * SUBSLOTS;
  const range = { start: cut, end: regionsOf(routing, "s0").find((x) => token(X) >= x.start && token(X) < x.end)!.end };
  const [R, R2, Y] = ids.filter((id) => ownerOf(routing, key(id)) === "s1") as [number, number, number];

  const L = new Db(c, { retries: 0 });
  await L.query("BEGIN");
  await L.query("UPDATE a SET v = v + 1 WHERE id = ?", [X]);
  for (const id of [R, R2]) await L.query("SELECT v FROM a WHERE id = ?", [id]);
  await L.query("UPDATE a SET v = v + 1 WHERE id = ?", [Y]);
  // 別の接続が、L の読んだ行を書く。L の COMMIT は、確かめで断られる。
  await new Db(c).query("UPDATE a SET v = v + 1000 WHERE id = ?", [R]);

  // s0 への abort を、unlock と X の範囲の移動の後まで止める (本番では、遅い RPC)。
  let release!: () => void;
  const held = new Promise<void>((r) => (release = r));
  let caught = false;
  c.net.gate = (m) => {
    if (m.method !== "abort" || m.to !== "s0") return undefined;
    caught = true;
    return held;
  };
  const commit = await outcome(L.query("COMMIT"));
  if (moves) await split(c, "s0", "s2", { range });
  release();
  await c.sleep(50);
  // X の生きているロックを持つシャード (取引は終わっているので、どこにもないはず)。
  const holders = [...c.cores.keys()].filter((id) => (c.cores.get(id) as unknown as { k: ShardKernel }).k.liveLock(`a\0${key(X)}`) !== undefined);

  const t0 = c.runtime.now();
  const w = await outcome(new Db(c).query("UPDATE a SET v = v * 10 WHERE id = ?", [X]));
  return { caught, commit, holders, w, wWaited: c.runtime.now() - t0 > 500 };
}

const EXPECTED = { caught: true, commit: "conflict", holders: [], w: "ok", wWaited: false };

describe("the row lock of a transaction whose COMMIT failed, on a row it wrote", () => {
  it("is not given back by a late abort when nothing moves (control)", async () => {
    expect(await run(false)).toEqual(EXPECTED);
  });
  it("is not given back by a late abort when the row's range moved before the abort arrived", async () => {
    expect(await run(true)).toEqual(EXPECTED);
  });
});
