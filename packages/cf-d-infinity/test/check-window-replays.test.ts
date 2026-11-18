// 確かめの窓の規則 (docs/design-refresh-across-move.md の「3 回目の実装の規則」の不変条件 C と D) の、モデルの反例の再生。
// specs/m23_refresh_across_move.qnt (M23)、m23b_refresh_two_moves.qnt (M23b)、m23i_guard_across_move.qnt (M23i)、m23g_ask_then_enter.qnt
// (M23g) の赤ごとに、欠陥のスイッチ (src/types.ts の Faults) を入れた形と、入れない形を、反例と同じ順で流す (計画書の規則 2 の oracle)。
// どの再生も、スイッチを入れると、モデルの反例と同じ性質が破れることを確かめる。
//
// 舞台。初めのシャードは s0 と s1 で、表 t(id, v) に 40 行を入れる (v の初めの値は id)。K2 は、s0 の範囲の後ろ半分 (移る範囲) の行で、
// 移動で s2 へ (2 回目の移動で s3 へ) 動く。A と B は s1 の行で、動かない。
// 確かめの窓が、いまの持ち主の受け持ち始めた時刻より前から始まる道は、2 つある。
//   - T を進める refresh。取引が、T の後に別の接続が書いた s1 の行を初めて読むと、s1 は fresh な読みを `read too old: moved at` で断り、
//     取引は、それまでの読み (K2 の範囲) を確かめて T を進めようとする (Txn.advance。モデルの OTHER)。確かめは、取引の範囲表の持ち主へ
//     送られる。範囲表が古ければ、手放した親が断り、取引は範囲表を取り直して、いまの持ち主へ送り直す。
//   - 確定の検証 (prepare と commitLocal)。読んだ範囲は、いまの持ち主へ分け直して送られる。
// 確かめが通らなければ、取引は T のまま、移動の前のスナップショットで読み続ける。いまの持ち主は、移動の前の時刻の読みに、前の持ち主に
// 尋ねて答える (不変条件 B)。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { keyString } from "../src/keys";
import { ownerOf, SUBSLOTS, tokenOf, type Interval } from "../src/routing";
import type { Faults } from "../src/types";
import { SimCluster, withOverrides, type Rpc } from "./sim";

const ROWS = 40;
const ids = Array.from({ length: ROWS }, (_v, i) => i + 1);
const key = (id: number) => keyString([BigInt(id)]);
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message);

/** 舞台を作る。half は s0 の範囲の後ろ半分、whole は s0 の範囲の全体である。 */
async function seeded(faults: Faults = {}) {
  const c = new SimCluster({ shards: 2, faults });
  const db = new Db(c);
  await db.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO t VALUES ${ids.map((i) => `(${i}, ${i})`).join(", ")}`);
  const { routing } = await c.catalog();
  const r = routing.ranges.find((x) => x.shard === "s0")!;
  const cut = Math.floor((r.start + r.end) / 2 / SUBSLOTS) * SUBSLOTS;
  const half: Interval = { start: cut, end: r.end };
  const whole: Interval = { start: r.start, end: r.end };
  const token = (id: number) => tokenOf(key(id), key(id));
  const K2 = ids.find((id) => token(id) >= cut && token(id) < r.end)!;
  const [A, B, C] = ids.filter((id) => ownerOf(routing, key(id)) === "s1");
  return { c, half, whole, K2, A: A!, B: B!, C: C! };
}

/** 範囲 range を from から to へ動かし、移動が閉じるのを待つ。 */
async function move(c: SimCluster, from: string, to: string, range: Interval): Promise<void> {
  expect(await outcome(split(c, from, to, { range }))).toBe("ok");
  for (let i = 0; i < 400 && (await c.moves()).length > 0; i++) await c.sleep(20);
  expect(await c.moves()).toEqual([]);
}

const v = async (q: { query: Db["query"] }, id: number) => ((await q.query("SELECT v FROM t WHERE id = ?", [id])).rows[0]?.v ?? null) as number | null;
const write = (c: SimCluster, id: number, n: number) => new Db(c).query("UPDATE t SET v = ? WHERE id = ?", [n, id]);

/** 送るものを 1 つ止める。返す関数で放す。on は、止める口 (要求の gate か、応答の reply) である。 */
function hold(c: SimCluster, on: "gate" | "reply", match: (m: Rpc) => boolean): { held: () => boolean; release: () => void } {
  let open!: () => void;
  const gate = new Promise<void>((done) => (open = done));
  let held = false;
  const prior = c.net[on];
  c.net[on] = (m: Rpc) => {
    if (!held && match(m)) {
      held = true;
      return gate;
    }
    return prior(m);
  };
  return { held: () => held, release: () => open() };
}

async function until(c: SimCluster, what: string, cond: () => boolean): Promise<void> {
  for (let i = 0; i < 400 && !cond(); i++) await c.sleep(5);
  expect(cond(), what).toBe(true);
}

/**
 * 2 つのシャードに書く取引 Y を、anchor を s1 にして確定させる。s0 への phase 2 (finalize) は止めておく (返す関数で放す)。Y は、K2 (s0) を
 * n にし、s1 の行 at を書く。anchor は、守られていない範囲の多い参加者なので、Y は先に s1 の行 read を読む。
 */
async function commitHeldAtS0(c: SimCluster, K2: number, at: number, read: number, n: number): Promise<() => void> {
  const finalize = hold(c, "gate", (m) => m.method === "finalize" && m.to === "s0");
  const y = await new Db(c, { retries: 0 }).begin();
  await y.query("SELECT v FROM t WHERE id = ?", [read]);
  await y.query("UPDATE t SET v = ? WHERE id = ?", [n, K2]);
  await y.query("UPDATE t SET v = ? WHERE id = ?", [n, at]);
  expect(await outcome(y.commit())).toBe("ok");
  await until(c, "the anchor sent phase 2 to s0", finalize.held);
  return finalize.release;
}

/**
 * 古い読みの形 (refresh)。X が K2 を T0 で読む。between がほかの接続の書き込みと移動をする。X が、T0 の後に書かれた s1 の行 A を読み、
 * T を進めようとする refresh を始める。X が K2 をもう一度読む。正しい形では、refresh は窓 (T0, to] の K2 の変更を見つけて通らず、X は
 * T0 のまま、2 回とも同じ K2 を読む。
 */
async function readTwice(faults: Faults, between: (s: Awaited<ReturnType<typeof seeded>>) => Promise<void>) {
  const s = await seeded(faults);
  const { c, K2, A } = s;
  const x = await new Db(c, { retries: 0 }).begin();
  const first = await v(x, K2);
  const T0 = x.T!;
  await between(s);
  // モデルの時計は 1 つである。シャードの時計を、ここまでの確定より後へ進めてから、A を書く。
  await c.sleep(20);
  await write(c, A, -100); // s1 の A を、T0 の後に書く
  await c.sleep(20);
  const a = await v(x, A); // s1 は fresh な読みを断り、X は T を進めようとする
  const again = await v(x, K2);
  const commit = await outcome(x.commit());
  return { first, again, a, advanced: x.T! > T0, commit };
}

describe("m23_red_parent_alone: the shard that handed a range refuses a stale Worker's refresh of it", () => {
  // モデル: X が P で T = 0 で読む。K2 が C へ移り、C が W を確定する。範囲表の古い X が、ほかのシャードの ReadTooOld で T を進める。
  // 確かめは P へ行き、P は自分の記録に変更がないので通す。X は K2 を C で読み直して W の値を見る。
  const between = async ({ c, half, K2 }: Awaited<ReturnType<typeof seeded>>) => {
    await move(c, "s0", "s2", half);
    await write(c, K2, -1); // W: 子 s2 で、到着の後に確定する
  };
  it("refuses at s0; s2 finds W, and the transaction reads K2 the same way twice", async () => {
    const r = await readTwice({}, between);
    expect(r).toMatchObject({ first: r.first, again: r.first, advanced: false });
  });
  it("put back (parentAnswersMoved): s0 passes the refresh on its own records, and the transaction reads two values of K2", async () => {
    const r = await readTwice({ parentAnswersMoved: true }, between);
    expect(r).toMatchObject({ again: -1, a: -100, advanced: true });
  });
});

describe("m23_red_no_peer: the new owner asks the former owner about the part of the window before its arrival", () => {
  // モデル: X が読んだ後、fence の前に、W が K2 を s0 で確定する。分割の後で X が T を進めて読み直す。
  const between = async ({ c, half, K2 }: Awaited<ReturnType<typeof seeded>>) => {
    await write(c, K2, -1); // W: 親 s0 で、移動の前に確定する
    await move(c, "s0", "s2", half);
  };
  it("finds W in s0's records; the transaction keeps T0 and reads K2 as of T0 from s2, which asks s0", async () => {
    const r = await readTwice({}, between);
    expect(r).toMatchObject({ again: r.first, advanced: false });
  });
  it("put back (childAlone): s2 passes the refresh on its own records, and the transaction reads W", async () => {
    const r = await readTwice({ childAlone: true }, between);
    expect(r).toMatchObject({ again: -1, advanced: true });
  });
});

describe("m23_red_child_from_floor: the new owner checks its own records from the window's floor, not from the range floor", () => {
  // モデル: 子が K2 を受け取った後、範囲の移動を終える前に、W が K2 を子で確定する。その後で X が T を進めて読み直す。
  // 子の finishMove を止め、その間に W を書く。W は、子の範囲の床より前の時刻で、到着より後である。
  const between = async ({ c, half, K2 }: Awaited<ReturnType<typeof seeded>>) => {
    const finish = hold(c, "gate", (m) => m.method === "finishMove" && m.from === "s2");
    const moving = outcome(split(c, "s0", "s2", { range: half }));
    await until(c, "s2 drained the range and asked s0 to finish", finish.held);
    await write(c, K2, -1); // W: 子 s2 で、到着の後、床の前に確定する
    await c.sleep(20); // 親が床として発行する時刻は、W の確定の時刻より後である
    finish.release();
    expect(await moving).toBe("ok");
  };
  it("finds W, which s2 committed between the arrival and the floor", async () => {
    const r = await readTwice({}, between);
    expect(r).toMatchObject({ again: r.first, advanced: false });
  });
  it("put back (childFromFloor): s2 looks only after the floor, passes the refresh, and the transaction reads W", async () => {
    const r = await readTwice({ childFromFloor: true }, between);
    expect(r).toMatchObject({ again: -1, advanced: true });
  });
});

describe("m23_red_child_from_arrival: the new owner checks its own records from the window's floor, not from its arrival", () => {
  // モデル: 2PC の取引 Y が、fence の前に s0 で K2 の intent を置く。intent が pull に乗り、anchor が m 以下の c を決め、子で適用される。
  // その後で X が T を進めて読み直す。Y の確定は s0 にも子の記録にもあるが、子の記録の c は到着より前である。
  const between = async ({ c, half, K2, B, C }: Awaited<ReturnType<typeof seeded>>) => {
    const release = await commitHeldAtS0(c, K2, B, C, -1); // c が決まり、s0 への phase 2 は止まっている
    await move(c, "s0", "s2", half); // pull が Y の intent を運ぶ (到着の m は c より後)
    release(); // phase 2 は s0 から s2 へ転送され、s2 が c で適用する
    await c.settle();
    expect(await v(new Db(c), K2)).toBe(-1);
  };
  it("finds Y, which s2 applied with a commit time below its arrival", async () => {
    const r = await readTwice({}, between);
    expect(r).toMatchObject({ again: r.first, advanced: false });
  });
  it("put back (childFromArrival): s2 looks only after its arrival, passes the refresh, and the transaction reads Y", async () => {
    const r = await readTwice({ childFromArrival: true }, between);
    expect(r).toMatchObject({ again: -1, advanced: true });
  });
});

/**
 * 書く取引の形 (確定の検証)。X が K2 を T0 で読み、その値を s1 の行 A へ書く (A は動かない)。between がほかの接続の書き込みと移動を
 * する。X が確定する。正しい形では、確定の検証が、窓 (T0, ∞) の K2 の変更を、K2 を受け持ったシャードの記録の全部から見つけ、競合で
 * 断る。見落とすと、X は、もう成り立たない読み (書かれる前の K2) から計算した値で確定する (書き込みの偏り)。
 */
async function readThenWrite(faults: Faults, between: (s: Awaited<ReturnType<typeof seeded>>) => Promise<void>) {
  const s = await seeded(faults);
  const { c, K2, A } = s;
  const x = await new Db(c, { retries: 0 }).begin();
  const seen = await v(x, K2);
  await x.query("UPDATE t SET v = ? WHERE id = ?", [seen! + 1000, A]);
  await between(s);
  const commit = await outcome(x.commit());
  return { commit, a: await v(new Db(c), A), k2: await v(new Db(c), K2) };
}

describe("m23_red_prepare_alone: the new owner asks the former owner when it validates a commit, too", () => {
  // モデル: X が、移動の前に動く行を読み、書く。別の接続 W が同じ行を s0 で確定する。分割の後で X が確定する。
  const between = async ({ c, half, K2 }: Awaited<ReturnType<typeof seeded>>) => {
    await write(c, K2, -1);
    await move(c, "s0", "s2", half);
  };
  it("fails the commit with a conflict", async () => {
    const r = await readThenWrite({}, between);
    expect(r.commit).toMatch(/^conflict: /);
    expect(r).toMatchObject({ a: expect.any(Number), k2: -1 });
    expect(r.a).toBeLessThan(1000);
  });
  it("put back (prepareAlone): s2 validates on its own records only, and X commits on a value of K2 that W replaced", async () => {
    const r = await readThenWrite({ prepareAlone: true }, between);
    expect(r).toMatchObject({ commit: "ok", k2: -1 });
    expect(r.a).toBeGreaterThan(1000);
  });
});

describe("m23i_red_no_ask: the new owner asks the former owner before a DROP of a table the transaction read", () => {
  // モデル: 写す取引が P で読んで確定した後、W が P で確定し、範囲が C へ動く。DROP の前の確かめは C へ行き、C は P に尋ねて W を見つける。
  // 外すと、C の記録に W はなく、DROP が commit され、W の書き込みは、写した表にも残らない。s0 の範囲の全体を動かす。s0 に範囲が残ると、
  // s0 の全表の範囲の確かめが、自分の記録の W を (表の単位で) 数えて、別に断る。
  const scenario = async (faults: Faults) => {
    const { c, whole: half, K2 } = await seeded(faults);
    let moved = false;
    const cluster = withOverrides(c, {
      prepare: async (sql, opts, basedOn) => {
        if (!moved && /^\s*DROP TABLE/i.test(sql)) {
          moved = true;
          await write(c, K2, -1); // W: 写した後、DROP の前に、s0 で
          await move(c, "s0", "s2", half);
        }
        return c.prepare(sql, opts, basedOn);
      },
    });
    const db = new Db(cluster, { retries: 0 });
    await db.query("BEGIN");
    await db.query("CREATE TABLE __new_t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
    await db.query("INSERT INTO __new_t(id, v) SELECT id, v FROM t");
    const drop = await outcome(db.query("DROP TABLE t"));
    const end = drop === "ok" ? await outcome(db.query("COMMIT")) : await outcome(db.query("ROLLBACK"));
    expect(moved).toBe(true);
    const k2 = await new Db(c).query("SELECT v FROM t WHERE id = ?", [K2]).then((x) => x.rows[0]?.v ?? null, (e: Error) => e.message);
    const copied = await new Db(c).query("SELECT v FROM __new_t WHERE id = ?", [K2]).then((x) => x.rows[0]?.v ?? null, (e: Error) => e.message);
    return { drop, end, k2, copied };
  };
  it("finds W at s0 and drops nothing", async () => {
    const r = await scenario({});
    expect(r.drop).toMatch(/^conflict: another connection wrote to t after this transaction read it/);
    expect(r.k2).toBe(-1);
  });
  it("put back (childAlone): s2 answers on its own records, the DROP commits, and W is lost", async () => {
    const r = await scenario({ childAlone: true });
    expect(r).toMatchObject({ drop: "ok", end: "ok" });
    expect(r.k2).not.toBe(-1);
  });
});

describe("m23b_red_stop_first: an asked shard keeps asking along its own receive records", () => {
  // モデル: X が K2 を読む。移動 1 の前に、W が K2 を s0 で確定する。範囲を 2 回動かし (s0 から s2、s2 から s3)、X が確定する。s3 は s2 に、
  // s2 は自分の受け取りの記録をたどって s0 に尋ね、W を見つける。
  const between = async ({ c, half, K2 }: Awaited<ReturnType<typeof seeded>>) => {
    await write(c, K2, -1);
    await move(c, "s0", "s2", half);
    await move(c, "s2", "s3", half);
  };
  it("finds W two moves back and fails the commit with a conflict", async () => {
    const r = await readThenWrite({}, between);
    expect(r.commit).toMatch(/^conflict: /);
  });
  it("put back (historyStopsAtFirst): s2 answers on its own records, and X commits on a replaced value", async () => {
    const r = await readThenWrite({ historyStopsAtFirst: true }, between);
    expect(r.commit).toBe("ok");
    expect(r.a).toBeGreaterThan(1000);
  });
});

describe("m23b_red_forget: receive records outlive the end of the receive", () => {
  // モデル: 移動 1 回の形。受け取りを終えた後に、X が確定する。受け取り終えた記録を忘れると、s2 は誰にも尋ねない。
  const between = async ({ c, half, K2 }: Awaited<ReturnType<typeof seeded>>) => {
    await write(c, K2, -1);
    await move(c, "s0", "s2", half);
  };
  it("asks s0 after the receive finished and fails the commit with a conflict", async () => {
    const r = await readThenWrite({}, between);
    expect(r.commit).toMatch(/^conflict: /);
  });
  it("put back (historyForgetsSource): s2 forgets the finished receive, and X commits on a replaced value", async () => {
    const r = await readThenWrite({ historyForgetsSource: true }, between);
    expect(r.commit).toBe("ok");
    expect(r.a).toBeGreaterThan(1000);
  });
});

describe("m23b_red_mid_from_arrival: an asked shard checks its own records from the window's floor, not from its arrival", () => {
  // モデル: 2PC の取引 Y の intent が、移動 1 の pull に乗り、m 以下の c で s2 で適用される。範囲を s3 へ動かし、X が確定する。s3 に
  // 尋ねられた s2 は、自分の記録を窓の下限から見て、Y を見つける。
  const between = async ({ c, half, K2, B, C }: Awaited<ReturnType<typeof seeded>>) => {
    const release = await commitHeldAtS0(c, K2, B, C, -1);
    await move(c, "s0", "s2", half);
    release();
    await c.settle();
    await move(c, "s2", "s3", half);
  };
  it("finds Y, applied on s2 below its arrival, and fails the commit with a conflict", async () => {
    const r = await readThenWrite({}, between);
    expect(r.commit).toMatch(/^conflict: /);
  });
  it("put back (historyFromArrival): s2 looks only after its arrival, and X commits on a replaced value", async () => {
    const r = await readThenWrite({ historyFromArrival: true }, between);
    expect(r.commit).toBe("ok");
    expect(r.a).toBeGreaterThan(1000);
  });
});

describe("m23b_live_red_cycle: an asked shard chooses its receive record by time, so the asks end when a range came back", () => {
  // モデル: 範囲が前の持ち主へ戻る (s0 から s2、s2 から s0)。X が確定すると、s0 は s2 に、s2 は s0 に尋ねる。s0 は、窓の上端より後に
  // 受け取った記録をたどらないので、止まる。いちばん新しい記録をたどると、s0 と s2 が互いに尋ね合い、終わらない。
  const scenario = async (faults: Faults) => {
    const s = await seeded(faults);
    const { c, whole, K2, A } = s;
    const x = await new Db(c, { retries: 0 }).begin();
    const seen = await v(x, K2);
    await x.query("UPDATE t SET v = ? WHERE id = ?", [seen! + 1000, A]);
    await move(c, "s0", "s2", whole);
    await move(c, "s2", "s0", whole);
    // 尋ね合いは、どの要求も待たずに続くので、仮想の時計が進まない。50 回を超えた尋ねは、届けずに落とす。
    let asks = 0;
    const drop = c.net.drop;
    c.net.drop = (m) => (m.method === "history" && ++asks > 50) || drop(m);
    const commit = await outcome(x.commit());
    return { commit, asks };
  };
  it("asks twice, once per move, and commits", async () => {
    expect(await scenario({})).toEqual({ commit: "ok", asks: 2 });
  });
  it("put back (historyNewestRecord): s0 and s2 keep asking each other", async () => {
    const r = await scenario({ historyNewestRecord: true });
    expect(r.asks).toBeGreaterThan(50);
    expect(r.commit).not.toBe("ok");
  });
});

describe("m23g_red_no_recheck_validate: the entry checks that the receive record it asked about is still the newest", () => {
  // モデル: X が T = 0 で読む。範囲が C (s2) へ動き、C が P (s0) に (0, 1] を尋ねる。答えを待つ間に、範囲が P へ戻り、W が P で確定し、
  // 範囲が C へ戻る。C の記録にも、前の答えにも W はない。入口が受け取りの記録の変わったことを見て、尋ね直せば、W を見つける。
  const scenario = async (faults: Faults) => {
    const s = await seeded(faults);
    const { c, whole, K2, A } = s;
    const x = await new Db(c, { retries: 0 }).begin();
    const seen = await v(x, K2);
    await x.query("UPDATE t SET v = ? WHERE id = ?", [seen! + 1000, A]);
    await move(c, "s0", "s2", whole);
    // s2 の確定の検証が s0 に尋ねた答えを止める。
    const answer = hold(c, "reply", (m) => m.method === "history" && m.from === "s2" && m.to === "s0");
    const commit = outcome(x.commit());
    await until(c, "s0 answered s2's ask", answer.held);
    await move(c, "s2", "s0", whole);
    await write(c, K2, -1); // W: 範囲が s0 へ戻っている間に
    await move(c, "s0", "s2", whole);
    const asked = c.net.log.filter((m) => m.method === "history" && m.from === "s2").length;
    answer.release();
    const done = await commit;
    return { commit: done, asksAgain: c.net.log.filter((m) => m.method === "history" && m.from === "s2").length - asked, a: await v(new Db(c), A) };
  };
  it("asks again after the range came back, finds W, and fails the commit with a conflict", async () => {
    const r = await scenario({});
    expect(r.commit).toMatch(/^conflict: /);
    expect(r.asksAgain).toBeGreaterThan(0);
  });
  it("put back (enterSkipsRecordCheck): s2 uses the answer about its first receive, and X commits on a replaced value", async () => {
    const r = await scenario({ enterSkipsRecordCheck: true });
    expect(r.commit).toBe("ok");
    expect(r.a).toBeGreaterThan(1000);
  });
});
