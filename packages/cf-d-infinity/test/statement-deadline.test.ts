// 範囲の移動で断られた文のやり直しを、回数ではなく、5 秒の期限で抑える規則 (docs/design-refresh-across-move.md の「Worker 側の残り
// (2026-11-17)」の 3、モデル specs/m23m_retry_deadline.qnt) の、決まった順の再生。
//
// 場面は、受け取りに時間の掛かる移動である。1 シャードのクラスタで、s0 の範囲の半分を s1 へ動かし始め、s1 の pull の応答を止める
// (s1 は受け取り中のまま)。その間に、取引の文が全表を読む。不変条件 B の後 (2026-11-18)、受け取り中の子は、全表の読みを、受け取り終えるまで
// 待たせ (M23h の WAIT)、移動を MOVE_WAITS 回待っても受け取り中のときだけ、`migrating` で断る。この再生は、その断り (新しい範囲表を運ばない
// 断り) を、網の上で作る。受け取りを止めている間、Worker から移動のシャードへの全表の読みの要求を、`migrating` で断る (refuse)。
//   1. 受け取りが期限のうちに終われば、文は待って尋ね直し、答える (m23m_green_migrating の witnessDoneAfterWait)。
//      欠陥のスイッチ retryWithoutProgress (待たずに尋ね直す。m23m_red_spin) では、仮想の時刻が進まず、受け取りが終わらない。
//      欠陥のスイッチ rerouteCount (2026-11-18 までの形。m23m_red_count_migrating) では、文は `migrating` ですぐに失敗する。
//   2. 受け取りが期限を越えれば、文は期限に SQLITE_BUSY で失敗する (m23m_green_slow の witnessBusy)。期限より前には失敗せず
//      (busyOnlyAtDeadline)、`not owner` も `migrating` も返さない。これは、1 つのシャードでは起きない失敗で、規則 4 の資源の限りとして
//      docs/sql-language.md の「取引」に書いた。
//   3. COMMIT の確かめが、参加者に `migrating` で断られても、COMMIT は待ってやり直す (同じ期限。Txn.commit)。やり直しは、中身が同じでも、
//      別の 2PC の ID で行う (anchor は、同じ ID に、記録した中止を答える)。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db, STATEMENT_DEADLINE_MS, type ClientFaults } from "../src/client/db";
import { keyString } from "../src/keys";
import { ownerOf, planSplit, REGION_TOKENS, SUBSLOTS, tokenOf } from "../src/routing";
import type { Faults } from "../src/types";
import { SimCluster, type Rpc } from "./sim";

const ROWS = 40;
const HALF = Math.floor(REGION_TOKENS / 2 / SUBSLOTS) * SUBSLOTS;
const key = (id: number) => keyString([BigInt(id)]);
const outcome = <T>(p: Promise<T>) => p.then((v) => ({ ok: v as unknown }), (e: Error) => ({ err: e.message }));

/** 受け取り中のシャードが、待っても受け取り終えなかった全表の読みを断る誤り (src/types.ts の Migrating)。 */
const MIGRATING = "migrating: a whole-table read must wait for the move to finish";

/**
 * s0 の上の半分を s1 へ動かし始める。s1 の pull の応答を holdMs だけ止める。move-start が記録されてから返す。止めている間、Worker から s0 と s1
 * への全表の読み (count を含む exec) を、`migrating` で断る (受け取り中の子が、MOVE_WAITS 回待った後に断るのと同じ誤り)。refusals は、
 * 断った数である。
 */
async function receiving(holdMs: number, clientFaults: ClientFaults = {}, faults: Faults = {}) {
  const c = new SimCluster({ shards: 1, clientFaults, faults });
  await new Db(c).ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await new Db(c).query(`INSERT INTO t VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${i + 1})`).join(", ")}`);
  let held = false;
  let receivingNow = true;
  let release!: () => void;
  const released = new Promise<void>((r) => (release = r));
  c.net.reply = (m) => {
    if (held || m.method !== "pull" || m.to !== "s0") return undefined;
    held = true;
    return Promise.race([c.sleep(holdMs), released]).then(() => void (receivingNow = false));
  };
  const counter = { refusals: 0, hook: (_m: Rpc) => undefined as void };
  c.net.gate = (m) => {
    counter.hook(m);
    if (receivingNow && m.from === "client" && m.method === "exec" && /count/i.test((m.req as { sql: string }).sql)) {
      counter.refusals++;
      return Promise.reject(new Error(MIGRATING));
    }
    return undefined;
  };
  const moved = split(c, "s0", "s1", { range: { start: HALF, end: REGION_TOKENS } });
  void moved.catch(() => undefined);
  for (let i = 0; i < 1000 && (await c.moves()).length === 0; i++) await c.sleep(1);
  expect((await c.moves()).length).toBe(1);
  return { c, moved, release, counter };
}

/**
 * 待たずに尋ね直す形 (m23m_red_spin) は、同じ仮想の時刻のまま、断りを受け続ける。受け取りの続き (止めた pull の応答の待ち、子の手順の
 * 待ち) は、仮想の時刻が進まないと終わらないので、文は終わらない。終わらない実行にしないために、移動のシャードへの文の要求が SPIN を
 * 超えたら、仮想の時計を文の期限の後まで進める (文は、次の断りで SQLITE_BUSY になって終わる)。
 */
const SPIN = 300;

describe("a transaction statement that meets a shard still receiving the range", () => {
  const read = async (holdMs: number, faults: ClientFaults) => {
    const { c, moved, release, counter } = await receiving(holdMs, faults);
    const tx = await new Db(c, { retries: 0, faults }).begin();
    const t0 = c.runtime.now();
    let asked = 0;
    let spunAt: number | null = null;
    counter.hook = (m) => {
      if (m.from === "client" && m.method === "exec" && ++asked === SPIN) {
        spunAt = c.runtime.now() - t0;
        release();
        c.time = c.runtime.now() + STATEMENT_DEADLINE_MS + 1;
      }
    };
    const counted = await outcome(tx.query("SELECT count(*) AS n FROM t").then((r) => r.rows));
    const ms = c.runtime.now() - t0;
    await moved.catch(() => undefined);
    return { counted, ms, refusals: counter.refusals, spunAt };
  };
  it("waits for the receive and answers (m23m_green_migrating)", async () => {
    const r = await read(1_500, {});
    expect(r.counted).toEqual({ ok: [{ n: ROWS }] });
    expect(r.refusals).toBeGreaterThan(0);
    // 待ってから尋ね直すので、断りの数は、待った時間を待ちの長さで割った数ほどである。
    expect(r.refusals).toBeLessThan(60);
    expect(r.spunAt).toBeNull();
    expect(r.ms).toBeGreaterThanOrEqual(1_500);
  });
  it("asks again and again without time passing with retryWithoutProgress (m23m_red_spin)", async () => {
    const r = await read(1_500, { retryWithoutProgress: true });
    // SPIN 回尋ねても、仮想の時刻は進まない。
    expect(r.spunAt).toBe(0);
  });
  it("fails with migrating at once with rerouteCount (m23m_red_count_migrating)", async () => {
    const r = await read(1_500, { rerouteCount: true });
    expect(r.counted).toEqual({ err: expect.stringMatching(/^migrating/) });
  });
  it("fails with SQLITE_BUSY at its deadline, not before, when the receive outlasts it (m23m_green_slow witnessBusy)", async () => {
    const r = await read(STATEMENT_DEADLINE_MS + 3_000, {});
    expect(r.counted).toEqual({ err: expect.stringMatching(/^conflict: busy: .*kept moving for 5 seconds/) });
    expect((r.counted as { err: string }).err).not.toMatch(/not owner|migrating/);
    expect(r.ms).toBeGreaterThanOrEqual(STATEMENT_DEADLINE_MS);
  });
});

describe("two statements of one transaction sent together while the range they read is received for longer than the deadline", () => {
  // 列で待つ時間は、文の期限に数えない (期限は、文の番が来てから決める。src/client/db.ts の Turns と STATEMENT_DEADLINE_MS)。受け取りを
  // 期限より 2 秒長く止め、取引の 2 つの全表の読みを並べて送る。1 つ目は、5 秒の期限に SQLITE_BUSY で失敗する。2 つ目は、1 つ目の後に番が来て、
  // そこから 5 秒の期限を持つので、受け取りが終わってから答える。期限を文を受け取ったときに決めると、2 つ目は、番が来たときにもう期限を過ぎて
  // いて、最初の断りで失敗する。
  for (const mode of ["sql", "object"] as const) {
    it(`fails the first at its deadline and answers the second after the receive (${mode})`, async () => {
      const { c, moved } = await receiving(STATEMENT_DEADLINE_MS + 2_000);
      const db = new Db(c, { retries: 0 });
      const read = (q: (sql: string) => Promise<{ rows: unknown[] }>) => outcome(q("SELECT count(*) AS n FROM t").then((r) => r.rows));
      let sent: Promise<unknown>[];
      if (mode === "sql") {
        await db.query("BEGIN");
        sent = [read((x) => db.query(x)), read((x) => db.query(x))];
      } else {
        const tx = await db.begin();
        sent = [read((x) => tx.query(x)), read((x) => tx.query(x))];
      }
      const t0 = c.runtime.now();
      const [first, second] = await Promise.all(sent);
      const ms = c.runtime.now() - t0;
      await moved.catch(() => undefined);
      expect(first).toEqual({ err: expect.stringMatching(/^conflict: busy: .*kept moving for 5 seconds/) });
      expect(second).toEqual({ ok: [{ n: ROWS }] });
      expect(ms).toBeGreaterThan(STATEMENT_DEADLINE_MS + 2_000);
    });
  }
});

describe("a COMMIT refused as migrating by a participant", () => {
  // 2 つのシャードに書く取引の確定 (2PC)。anchor から、もう 1 つの参加者への prepare を、1.5 秒のあいだ `migrating` で断る (送り出している途中か、
  // 受け取り中の参加者が、全表の範囲の確かめを、移動を MOVE_WAITS 回待った後に断るのと同じ誤り)。anchor は中止を記録して答える。Worker は、
  // 待ってから、同じ参加者と範囲で、確定をやり直す。中身が同じなので、2PC の ID は、やり直しの回数で分ける (同じ ID には、anchor が、
  // 記録した中止を答える)。
  const commit = async (faults: ClientFaults) => {
    const c = new SimCluster({ shards: 2, clientFaults: faults });
    await new Db(c).ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
    await new Db(c).query(`INSERT INTO t VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${i + 1})`).join(", ")}`);
    const routing = (await c.catalog()).routing;
    const ids = Array.from({ length: ROWS }, (_v, i) => i + 1);
    const a = ids.find((id) => ownerOf(routing, key(id)) === "s0")!;
    const b = ids.find((id) => ownerOf(routing, key(id)) === "s1")!;
    const tx = await new Db(c, { retries: 0, faults }).begin();
    await tx.query("SELECT count(*) AS n FROM t");
    await tx.query("UPDATE t SET v = v + 100 WHERE id = ?", [BigInt(a)]);
    await tx.query("UPDATE t SET v = v + 100 WHERE id = ?", [BigInt(b)]);
    const until = c.runtime.now() + 1_500;
    let refused = 0;
    c.net.gate = (m) => {
      if (m.method === "prepare" && m.from !== "client" && c.runtime.now() < until) {
        refused++;
        return Promise.reject(new Error(MIGRATING));
      }
      return undefined;
    };
    const commits = () => c.net.log.filter((m) => m.from === "client" && m.method === "commit").length;
    const committed = await outcome(tx.commit());
    const tries = commits();
    await c.settle();
    const v = (await new Db(c).query("SELECT id, v FROM t WHERE id IN (?, ?) ORDER BY id", [BigInt(a), BigInt(b)])).rows;
    return { committed, tries, refused, v, a, b };
  };
  it("waits and commits", async () => {
    const r = await commit({});
    expect(r.committed).toEqual({ ok: undefined });
    expect(r.refused).toBeGreaterThan(0);
    expect(r.tries).toBeGreaterThan(1);
    expect(r.v).toEqual([{ id: r.a, v: r.a + 100 }, { id: r.b, v: r.b + 100 }].sort((x, y) => x.id - y.id));
  });
  it("fails with migrating with rerouteCount (2026-11-18's code did not retry a COMMIT refused as migrating)", async () => {
    const r = await commit({ rerouteCount: true });
    expect(r.committed).toEqual({ err: expect.stringMatching(/migrating/) });
  });
});

describe("a read below the new owner's arrival whose ask to the former owner is interrupted", () => {
  // 取引が、動く行を分割の前に読み、分割の後に同じ行を同じ時刻 T で読む。新しい持ち主 s1 は、受け持ち始める前の行を、前の持ち主 s0 に
  // 尋ねる (不変条件 B の historyRead)。最初の尋ねを、s0 の再起動で失わせる (網の上で `fenced instance` で断る)。s1 は、`a former owner could not
  // answer the rows before a move: ...` で答える。尋ねは記録の読みで、何もしていないので、Worker は、文の期限のうちに、待ってからやり直す。
  it("asks again and answers at T", async () => {
    const c = new SimCluster({ shards: 1 });
    await new Db(c).ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
    await new Db(c).query(`INSERT INTO t VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${i + 1})`).join(", ")}`);
    const moving = Array.from({ length: ROWS }, (_v, i) => i + 1).find((id) => tokenOf(key(id), key(id)) >= HALF)!;
    const tx = await new Db(c, { retries: 0 }).begin();
    expect((await tx.query("SELECT v FROM t WHERE id = ?", [BigInt(moving)])).rows).toEqual([{ v: moving }]);
    await split(c, "s0", "s1", { range: { start: HALF, end: REGION_TOKENS } });
    await new Db(c).query("UPDATE t SET v = v + 1000 WHERE id = ?", [BigInt(moving)]);
    let asks = 0;
    c.net.gate = (m) => {
      if (m.method !== "historyRead") return undefined;
      asks++;
      return asks === 1 ? Promise.reject(new Error("fenced instance: the shard restarted while the request was in flight")) : undefined;
    };
    const again = await outcome(tx.query("SELECT v FROM t WHERE id = ?", [BigInt(moving)]).then((r) => r.rows));
    expect(again).toEqual({ ok: [{ v: moving }] });
    expect(asks).toBeGreaterThan(1);
  });
});
