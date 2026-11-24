// 問題 76 (2026-11-24 に、終わった取引の行ロックの判定 test/lock-leaks.ts が、elle-sim の reference-full の seed 32 で見つけ、同じ日に
// 直した): 失敗した COMMIT の後 (取引は終わり、Worker は unlock を送った)、参加者が再起動すると、遅れて届いた前の試みの abort が、
// 終わった取引に、intent の行のロックを与え直した。ロックは、lease の期限 (prepare から 5 秒から 7.5 秒) まで、別の接続の書き込みを待たせた。
//
// 順序。悲観の取引 L は、s0 の行 X を書き (ロックを取る)、s1 の行 R を読み、s1 の行 Y を書く。別の接続が R を書くので、L の COMMIT は
// anchor (s1) の確かめで断られる。s0 は、その前に prepare に答えていて、X の intent を持つ (intent は、行ロックの持ち主を保存している。
// M24d の KEEP_LOCKS の形 2)。anchor の abort が s0 に届く前に、Worker の unlock が s0 に届く。unlock は、取引の終わりの入口 (kernel.ts の
// endTxn) を通り、L の intent から、行ロックの持ち主を消して、保存する (M23r の STRIP)。s0 が再起動しても、印は intent の行に残る。
// 遅れて届いた abort は、intent を消すが、ロックは与えない。直す前は、終わりの覚え (ended) がメモリにしかなく、再起動で消えた。
//
// 終わりの覚えを保存する形は、ほかにもあった (終わった取引ごとに表の行を書く)。それは、どの取引の終わりにも課金の行を 1 つ足す。
// STRIP は、unlock のときに intent がある取引 (失敗した COMMIT の abort が unlock より遅れた取引) でだけ書く。
// モデルは specs/m23r_lock_end.qnt の m23rw_core (m23rw_red_restart が、この順)。欠陥のスイッチ endKeepsIntentOwner が、赤に戻す。
// メモリの覚え (ended) は、終わりのときに intent がまだなかった形 (終わりより後に届いた prepare) のために残してある
// (test/lock-end-replays.test.ts の regrantAfterEnd)。
import { describe, expect, it } from "vitest";
import { Db } from "../src/client/db";
import { keyString } from "../src/keys";
import { ownerOf } from "../src/routing";
import type { Faults } from "../src/types";
import { SimCluster } from "./sim";

const ROWS = 40;
const key = (id: number) => keyString([BigInt(id)]);
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message.replace(/:.*/s, ""));

async function run(restart: boolean, faults?: Faults) {
  const c = new SimCluster({ shards: 2, ...(faults ? { faults } : {}) });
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
  it("is not given back by a late abort after the participant restarted (STRIP)", async () => {
    expect(await run(true)).toEqual(EXPECTED);
  });
  it("put back with endKeepsIntentOwner (m23rw_red_restart, the code until 2026-11-24): the restart forgets the end, and the late abort gives the lock back", async () => {
    expect(await run(true, { endKeepsIntentOwner: true })).toEqual({ ...EXPECTED, wWaited: true });
    // 再起動がなければ、メモリの覚え (ended) が止める。
    expect(await run(false, { endKeepsIntentOwner: true })).toEqual(EXPECTED);
  });
});
