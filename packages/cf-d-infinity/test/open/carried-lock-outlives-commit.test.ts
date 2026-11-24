// 未解決 (問題 69): 2PC で確定した取引の、ロックを取って読んだだけの行のロックが、範囲の移動で運ばれた先に残り、lease の期限 (最後の文から
// 5 秒から 7.5 秒) まで、別の接続の書き込みを待たせる。待つ文の期限 (5 秒) のほうが先に来れば、SQLITE_BUSY (lock wait timeout) で失敗する。
// 分割がなければ起きない (規則 4)。SQLite では、COMMIT した接続のロックは残らない。
//
// 順序。取引 L は、s0 の行 X を BEGIN IMMEDIATE の主キーの読みでロックし (X は書かない)、s1 の行 Y を書いて COMMIT する。s0 は参加者で、
// prepare は、intent を置かない X のロックを放さない (M24d の KEEP_LOCKS の形 (1))。s0 への finalize が届く前に、X の範囲が s2 へ動き、
// pull が X のロックを運ぶ (M23e の CARRY)。finalize は、s0 の写しを放し (releaseLocks)、動いた intent の行き先へ転送する (forwards) が、
// X には intent がないので、どこへも転送しない。運んだロックの行き先 (carried) へ転送するのは、unlock と renew だけである (leaseStep の
// forwardsOf)。s2 のロックは、誰も放さない。s2 から先へ範囲が動けば、ロックはさらに運ばれる。
//
// 見つけたのは elle-sim の seed 1 (reference-full、2026-11-24)。時間の上限 (60 秒) を超えたので見つかった: 失われたロックを 5 つの取引が
// 5 秒待ち、その間も試験が 30 ms ごとに分割を続けて、シャードが 54 から 303 に増えた。どの判定も、残ったロックを直には見ていない
// (test/invariants.ts の quiescentProblems は、時計を進めてから見るので、期限の切れたロックは見えない)。
// 不変条件は F (行ロックは行と一緒に動く) と規則 4 で、持ち主は、シャードの「取引の終わり」である。取引の終わりは、unlock (leaseStep) と
// 確定の適用 (finalizeStep) の 2 か所にあり、運んだロックへ終わりを伝えるのは片方だけである。M23e と M23n に finalize はなく、M24d に
// 読みのロックはない (モデルの穴)。直したら test/ へ移す。
import { describe, expect, it } from "vitest";
import { split } from "../../src/autoscaler";
import { Db } from "../../src/client/db";
import { keyString } from "../../src/keys";
import { ownerOf, regionsOf, SUBSLOTS, tokenOf } from "../../src/routing";
import { SimCluster } from "../sim";

const ROWS = 60;
const key = (id: number) => keyString([BigInt(id)]);
const token = (id: number) => tokenOf(key(id), key(id));
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message);

async function run(moves: boolean) {
  const c = new SimCluster({ shards: 2 });
  const db = new Db(c);
  await db.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO a VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
  await c.settle();
  const { routing } = await c.catalog();
  const own = (id: number) => ownerOf(routing, key(id));
  const ids = Array.from({ length: ROWS }, (_v, i) => i + 1).sort((a, b) => token(a) - token(b));
  // X は s0 の、token のいちばん大きい行。Z1、Z2、Y は s1 の行 (Worker は、書いていない読みの範囲の多い参加者を anchor にするので、s1 が anchor)。
  const X = ids.filter((id) => own(id) === "s0").at(-1)!;
  const [Z1, Z2, Y] = ids.filter((id) => own(id) === "s1") as [number, number, number];
  const cut = Math.floor(token(X) / SUBSLOTS) * SUBSLOTS;
  const range = { start: cut, end: regionsOf(routing, "s0").find((x) => token(X) >= x.start && token(X) < x.end)!.end };

  const L = new Db(c, { retries: 0 });
  await L.query("BEGIN IMMEDIATE");
  for (const id of [X, Z1, Z2]) await L.query("SELECT v FROM a WHERE id = ?", [id]);
  await L.query("UPDATE a SET v = v + 1 WHERE id = ?", [Y]);

  // s0 への finalize を、X の範囲の移動が終わるまで止める (本番では、anchor の再起動や遅い RPC)。COMMIT の答えは、その前に返っている。
  let release!: () => void;
  const held = new Promise<void>((r) => (release = r));
  let caught = false;
  c.net.gate = (m) => {
    if (m.method !== "finalize" || m.to !== "s0") return undefined;
    caught = true;
    return held;
  };
  const commit = await outcome(L.query("COMMIT"));
  if (moves) await split(c, "s0", "s2", { range });
  release();
  await c.sleep(50);

  const t0 = c.runtime.now();
  const w = await outcome(new Db(c).query("UPDATE a SET v = v * 10 WHERE id = ?", [X]));
  return { caught, commit, w, wWaited: c.runtime.now() - t0 > 500 };
}

const EXPECTED = { caught: true, commit: "ok", w: "ok", wWaited: false };

describe("the row lock of a committed transaction on a row it only read", () => {
  it("is gone after COMMIT when nothing moves (control)", async () => {
    expect(await run(false)).toEqual(EXPECTED);
  });
  it("is gone after COMMIT when the row's range moved before the participant heard the outcome", async () => {
    expect(await run(true)).toEqual(EXPECTED);
  });
});
