// 未解決 (番号はまだない。2026-11-24 に、終わった取引の行ロックの判定 test/lock-leaks.ts が、elle-sim の reference-full の seed 32 で
// 見つけた): 失敗した COMMIT の後 (取引は終わり、Worker は unlock を送った)、参加者が再起動すると、遅れて届いた前の試みの abort が、
// 終わった取引に、intent の行のロックを与え直す。ロックは、lease の期限 (prepare から 5 秒から 7.5 秒) まで、別の接続の書き込みを待たせる。
//
// 順序。悲観の取引 L は、s0 の行 X を書き (ロックを取る)、s1 の行 R を読み、s1 の行 Y を書く。別の接続が R を書くので、L の COMMIT は
// anchor (s1) の確かめで断られる。s0 は、その前に prepare に答えていて、X の intent を持つ (intent は、行ロックの持ち主を保存している。
// M24d の KEEP_LOCKS の形 2)。anchor の abort が s0 に届く前に、Worker の unlock が s0 に届き、s0 は取引が終わったと覚える (ended。メモリ)。
// s0 が再起動すると、その覚えは消える。遅れて届いた abort は、intent を消して、X のロックを、終わった取引に与え直す (dropAbortedIntent)。
// 再起動がなければ、ended が与え直しを止める (欠陥のスイッチ regrantAfterEnd が外す守り。test/commit-at-fence.test.ts)。
//
// 問題 69 (運んだロックが COMMIT の後に残る) とは形が違う。移動はなく、取引は unlock で終わっている。不変条件は同じ F の「終わった取引の
// ロックは残らない」で、持ち主は、シャードの「取引の終わり」である。終わりの覚えがメモリにしかないので、再起動をまたいで、与え直しを
// 止められない。モデルは specs/m23r_lock_end.qnt の m23rw_core (m23rw_red_restart が、この順。終わりが intent から行ロックの持ち主を消す
// 規則 STRIP が塞ぐ)。設計と、持ち主の判断は、docs/design-refresh-across-move.md の「取引の終わりと、運んだロック」にある。再起動は故障
// なので、lease の期限で切れるロックが残ることを、例外と決めることもできる。直したら test/ へ移す。
import { describe, expect, it } from "vitest";
import { Db } from "../../src/client/db";
import { keyString } from "../../src/keys";
import { ownerOf } from "../../src/routing";
import { SimCluster } from "../sim";

const ROWS = 40;
const key = (id: number) => keyString([BigInt(id)]);
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message.replace(/:.*/s, ""));

async function run(restart: boolean) {
  const c = new SimCluster({ shards: 2 });
  const db = new Db(c);
  await db.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO a VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
  await c.settle();
  const { routing } = await c.catalog();
  const ids = Array.from({ length: ROWS }, (_v, i) => i + 1);
  const X = ids.find((id) => ownerOf(routing, key(id)) === "s0")!;
  const [R, R2, Y] = ids.filter((id) => ownerOf(routing, key(id)) === "s1") as [number, number, number];

  const L = new Db(c, { retries: 0 });
  await L.query("BEGIN");
  await L.query("UPDATE a SET v = v + 1 WHERE id = ?", [X]);
  for (const id of [R, R2]) await L.query("SELECT v FROM a WHERE id = ?", [id]);
  await L.query("UPDATE a SET v = v + 1 WHERE id = ?", [Y]);
  // 別の接続が、L の読んだ行を書く。L の COMMIT は、確かめで断られる。
  await new Db(c).query("UPDATE a SET v = v + 1000 WHERE id = ?", [R]);

  // s0 への abort を、unlock と再起動の後まで止める (本番では、遅い RPC)。
  let release!: () => void;
  const held = new Promise<void>((r) => (release = r));
  let caught = false;
  c.net.gate = (m) => {
    if (m.method !== "abort" || m.to !== "s0") return undefined;
    caught = true;
    return held;
  };
  const commit = await outcome(L.query("COMMIT"));
  if (restart) c.restart("s0");
  release();
  await c.sleep(50);

  const t0 = c.runtime.now();
  const w = await outcome(new Db(c).query("UPDATE a SET v = v * 10 WHERE id = ?", [X]));
  return { caught, commit, w, wWaited: c.runtime.now() - t0 > 500 };
}

const EXPECTED = { caught: true, commit: "conflict", w: "ok", wWaited: false };

describe("the row lock of a transaction whose COMMIT failed, on a row it wrote", () => {
  it("is not given back by a late abort (control: no restart)", async () => {
    expect(await run(false)).toEqual(EXPECTED);
  });
  it("is not given back by a late abort after the participant restarted", async () => {
    expect(await run(true)).toEqual(EXPECTED);
  });
});
