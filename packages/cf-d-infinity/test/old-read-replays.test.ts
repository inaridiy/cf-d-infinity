// シャードの読みの規則 (docs/design-refresh-across-move.md の「3 回目の実装の規則」の不変条件 B と「読みの経路の述語」) の、モデルの
// 反例の再生。specs/m23c_old_reads_across_move.qnt (M23c)、m23d_old_read_retention.qnt (M23d)、m23g_ask_then_enter.qnt (M23g)、
// m23h_wide_read.qnt (M23h) の赤ごとに、欠陥のスイッチ (src/types.ts の Faults) を入れた形と、入れない形を、反例と同じ順で流す
// (計画書の規則 2 の oracle)。どの再生も、スイッチを入れると、読みが T の値と違う答えを返すことを確かめる (モデルの readConsistent、
// answersAtT、answersClaim)。
//
// 舞台。初めのシャードは s0 と s1 で、表 t(id, v) に 40 行を入れる (v の初めの値は id)。K2 は、s0 の範囲の後ろ半分 (移る範囲) の行で、
// 移動で s2 へ (2 回目の移動で s3 へ) 動く。B と C は s1 の行で、動かない。
// 読む取引 X は、先に s1 の行を読んで T を決める。その後で、移動の前の時刻 T のまま、動いた行を読む。いまの持ち主は、T が受け持ち始めた
// 時刻より前なので、前の持ち主に尋ね、自分の残した版を重ねて答える (不変条件 B)。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db, type Txn } from "../src/client/db";
import { keyString } from "../src/keys";
import { ownerOf, SUBSLOTS, tokenOf, type Interval } from "../src/routing";
import type { Faults } from "../src/types";
import { SimCluster, type Rpc, type SimOptions } from "./sim";

const ROWS = 40;
const ids = Array.from({ length: ROWS }, (_v, i) => i + 1);
const key = (id: number) => keyString([BigInt(id)]);
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message);

async function seeded(faults: Faults = {}, extra: Omit<SimOptions, "shards" | "faults"> = {}) {
  const c = new SimCluster({ shards: 2, faults, ...extra });
  const db = new Db(c);
  await db.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO t VALUES ${ids.map((i) => `(${i}, ${i})`).join(", ")}`);
  const { routing } = await c.catalog();
  const r = routing.ranges.find((x) => x.shard === "s0")!;
  const cut = Math.floor((r.start + r.end) / 2 / SUBSLOTS) * SUBSLOTS;
  const half: Interval = { start: cut, end: r.end };
  const whole: Interval = { start: r.start, end: r.end };
  const token = (id: number) => tokenOf(key(id), key(id));
  const inHalf = ids.filter((id) => token(id) >= cut && token(id) < r.end);
  const [B, C, D] = ids.filter((id) => ownerOf(routing, key(id)) === "s1");
  return { c, half, whole, K2: inHalf[0]!, K4: inHalf[1]!, moved: inHalf.length, B: B!, C: C!, D: D! };
}
type Stage = Awaited<ReturnType<typeof seeded>>;

async function move(c: SimCluster, from: string, to: string, range: Interval): Promise<void> {
  expect(await outcome(split(c, from, to, { range }))).toBe("ok");
  for (let i = 0; i < 400 && (await c.moves()).length > 0; i++) await c.sleep(20);
  expect(await c.moves()).toEqual([]);
}
const v = async (q: { query: Db["query"] }, id: number) => ((await q.query("SELECT v FROM t WHERE id = ?", [id])).rows[0]?.v ?? null) as number | null;
const write = (c: SimCluster, id: number, n: number) => new Db(c).query("UPDATE t SET v = ? WHERE id = ?", [n, id]);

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
 * 2 つのシャードに書く取引 Y を、anchor を s1 にして確定させる。s0 への phase 2 (finalize) は止めておく (返す関数で放す)。Y は、K2 (s0) と
 * s1 の行 B を n にする。anchor は、守られていない範囲の多い参加者なので、Y は先に s1 の行 C を読む。
 */
async function commitHeldAtS0({ c, K2, B, C }: Stage, n: number): Promise<() => void> {
  const finalize = hold(c, "gate", (m) => m.method === "finalize" && m.to === "s0");
  const y = await new Db(c, { retries: 0 }).begin();
  await y.query("SELECT v FROM t WHERE id = ?", [C]);
  await y.query("UPDATE t SET v = ? WHERE id = ?", [n, K2]);
  await y.query("UPDATE t SET v = ? WHERE id = ?", [n, B]);
  expect(await outcome(y.commit())).toBe("ok");
  await until(c, "the anchor sent phase 2 to s0", finalize.held);
  return finalize.release;
}

/**
 * 読む取引 X を始め、s1 の行 B と D を読んで T を決める。モデルの X は、T のまま読む。実装の取引は、読む範囲に T より新しい確定がある
 * と、それまでの読みを確かめて T を進めようとする (fresh な読みと Txn.advance)。別の接続が D を T の後に書いておき、その確かめを
 * 通らなくする。X は、以後、T のまま読む。
 */
async function reader(s: Stage): Promise<{ x: Txn; b: number | null }> {
  const x = await new Db(s.c, { retries: 0 }).begin();
  const b = await v(x, s.B);
  await v(x, s.D);
  await write(s.c, s.D, -400);
  await s.c.sleep(20); // モデルの時計は 1 つである。この後の移動の時刻は、T より後である。
  return { x, b };
}

describe("m23c_red_child_below: the new owner asks the former owner below its arrival", () => {
  // モデル: X が T = 0 で読む。W が K2 を s0 で確定する。分割の後、s2 が T = 0 に、受け取った行 (W の値) で答える。
  const scenario = async (faults: Faults) => {
    const s = await seeded(faults);
    const { x } = await reader(s);
    await write(s.c, s.K2, -1);
    await move(s.c, "s0", "s2", s.half);
    return v(x, s.K2);
  };
  it("answers K2 as of T", async () => {
    expect(await scenario({})).toBe((await seeded()).K2);
  });
  it("put back (servePastMove): s2 answers with the row it received, which has W", async () => {
    expect(await scenario({ servePastMove: true })).toBe(-1);
  });
});

describe("m23c_red_no_merge: the owner overlays its own versions on the former owner's answer", () => {
  // モデル: Y が s0 で prepare し、X が T を決める。Y の intent が pull に乗り、anchor が c (到着の m より小さい) を決め、s2 で適用する。
  // s0 は Y を適用していないので、s0 の答えは最初の行である。「受け取る前に、子の書き込みはない」は成り立たない。
  const scenario = async (faults: Faults) => {
    const s = await seeded(faults);
    const release = await commitHeldAtS0(s, -1);
    const { x, b } = await reader(s); // T は Y の c の後
    await s.c.sleep(20);
    await move(s.c, "s0", "s2", s.half); // 到着の m は T の後
    release();
    await s.c.settle();
    return { b, k2: await v(x, s.K2) };
  };
  it("reads both writes of Y", async () => {
    expect(await scenario({})).toEqual({ b: -1, k2: -1 });
  });
  it("put back (historyNoOverlay): s2 returns s0's row without Y's write, and X sees half of Y", async () => {
    expect(await scenario({ historyNoOverlay: true })).toEqual({ b: -1, k2: (await seeded()).K2 });
  });
});

describe("m23c_red_prev_above: a whole-table read below the range floor overlays the child's commit after its arrival", () => {
  // モデル: K2 が s2 に着いた後、範囲の移動を終える前に、W が K2 を s2 で確定する。X は、W の後、範囲の床の前の T で、全表を読む。
  // 全表の読みは、範囲の床を閾値にするので、s2 は s0 に尋ね、自分の残した版 (W) を重ねる。
  const scenario = async (faults: Faults) => {
    const s = await seeded(faults);
    const finish = hold(s.c, "gate", (m) => m.method === "finishMove" && m.from === "s2");
    const moving = outcome(split(s.c, "s0", "s2", { range: s.half }));
    await until(s.c, "s2 drained the range and asked s0 to finish", finish.held);
    await write(s.c, s.K2, -1); // W: 到着の後、床の前
    await s.c.sleep(20);
    const { x } = await reader(s); // T は W の後
    await s.c.sleep(20);
    finish.release(); // 床は T の後
    expect(await moving).toBe("ok");
    const sum = (await x.query("SELECT sum(v) AS s FROM t")).rows[0]!.s as number;
    return sum - (ROWS * (ROWS + 1)) / 2;
  };
  it("counts W", async () => {
    const { K2 } = await seeded();
    expect(await scenario({})).toBe(-1 - K2);
  });
  it("put back (historyNoOverlay): s2 answers the moved range with s0's rows only, and the sum misses W", async () => {
    expect(await scenario({ historyNoOverlay: true })).toBe(0);
  });
});

describe("m23c_red_no_retain: the former owner keeps the rows it handed until its logLowWater passes the hand-off", () => {
  // モデル: X が T で読む。移動を終えると、s0 が渡した行を消す (今の ack)。s2 に尋ねられた s0 は、T の行を答えられず、行なしと答える。
  const scenario = async (faults: Faults) => {
    const s = await seeded(faults);
    const { x } = await reader(s);
    await move(s.c, "s0", "s2", s.half);
    return v(x, s.K2);
  };
  it("answers the moved row as of T", async () => {
    expect(await scenario({})).toBe((await seeded()).K2);
  });
  it("put back (dropHandedRows): s0 forgot the row, and the read misses it", async () => {
    expect(await scenario({ dropHandedRows: true })).toBe(null);
  });
});

describe("m23c_red_no_epoch: the former owner refuses a stale Worker's read and answers only the shard it handed the range to", () => {
  // モデル: m23c_red_no_merge と同じ intent の形で、範囲表を取り直していない X が読む。s0 は、渡した区間の読みを断り、X は範囲表を取り
  // 直して s2 で読む。s2 は、自分の残した版 (Y) を重ねる。外すと、s0 が、渡した行で答え、s2 で適用された Y を見ない。
  const scenario = async (faults: Faults) => {
    const s = await seeded(faults);
    const release = await commitHeldAtS0(s, -1);
    const { x, b } = await reader(s);
    await s.c.sleep(20);
    await move(s.c, "s0", "s2", s.half);
    release();
    await s.c.settle();
    const k2 = await v(x, s.K2);
    return { b, k2, askedS0: s.c.net.log.some((m) => m.from === "client" && m.to === "s0" && m.method === "exec") };
  };
  it("reads both writes of Y", async () => {
    expect(await scenario({})).toMatchObject({ b: -1, k2: -1, askedS0: true });
  });
  it("put back (historyForWorker): s0 answers the stale read from the rows it handed, without Y", async () => {
    expect(await scenario({ historyForWorker: true })).toMatchObject({ b: -1, k2: (await seeded()).K2 });
  });
});

describe("m23d_red_log_only and m23d_red_keep_until_c: the owner keeps the versions it applied below its start apart from its change log", () => {
  // モデル: Y が c で確定し、X が T を決め、範囲が m で s2 に着き、s2 が Y を c で適用する (pull に乗った intent の遅れた phase 2)。s2 の
  // 変更ログの、Y のある世代が消え (logLowWater は c になり、T より小さい)、X の古い読みは、s0 の土台に、s2 の残した版 (Y) を重ねて答える。
  // 変更ログは c で世代を分けるので、Y の版は、T より先に切り詰められる。
  const scenario = async (faults: Faults) => {
    const s = await seeded(faults, { logGenMs: 20, logRetainMs: 60 });
    const release = await commitHeldAtS0(s, -1);
    const { x, b } = await reader(s);
    await s.c.sleep(20);
    await move(s.c, "s0", "s2", s.half);
    release();
    await s.c.settle();
    // s2 の範囲の別の行を書き、s2 の変更ログの世代を切り替える。Y の世代が消える。
    await s.c.sleep(200);
    await write(s.c, s.K4, -4);
    const low = s.c.backends.get("s2")!.exec("SELECT v FROM __meta WHERE k = 'log_low_water'")[0]?.v as number;
    return { b, k2: await v(x, s.K2), truncated: low > 0 && low <= x.T! };
  };
  it("reads Y from the kept version after the change log lost it", async () => {
    expect(await scenario({})).toEqual({ b: -1, k2: -1, truncated: true });
  });
  it("put back (keptLogOnly): the overlay comes from the change log, which lost Y, and X sees half of Y", async () => {
    expect(await scenario({ keptLogOnly: true })).toEqual({ b: -1, k2: (await seeded()).K2, truncated: true });
  });
  it("put back (keptUntilC): the kept version went when logLowWater passed its commit time, and X sees half of Y", async () => {
    expect(await scenario({ keptUntilC: true })).toEqual({ b: -1, k2: (await seeded()).K2, truncated: true });
  });
});

describe("m23g_red_no_window: a former owner rolls its handed rows back with the commits of the period it handed only", () => {
  // モデル: X が T を決める。範囲が C (s2) へ動いて W1 が確定し、P (s0) へ戻って W2 が確定し、C へ戻る。P は、最初の期間の行 (最初の行) を、
  // 最初の期間の確定だけで T まで戻す。変更ログの全部で戻すと、W2 の before-image (W1) を答える。
  const scenario = async (faults: Faults) => {
    const s = await seeded(faults);
    const { x } = await reader(s);
    await s.c.sleep(20);
    await move(s.c, "s0", "s2", s.whole);
    await write(s.c, s.K2, -1); // W1 (s2)
    await move(s.c, "s2", "s0", s.whole);
    await write(s.c, s.K2, -2); // W2 (s0)
    await move(s.c, "s0", "s2", s.whole);
    return v(x, s.K2);
  };
  it("answers K2 as of T, three periods back", async () => {
    expect(await scenario({})).toBe((await seeded()).K2);
  });
  it("put back (historyAllPeriods): s0 restores the before-image of W2, which is W1", async () => {
    expect(await scenario({ historyAllPeriods: true })).toBe(-1);
  });
});

describe("m23g_red_held_overlaid: a former owner answers the part it held at T with its base only", () => {
  // モデル: Y の intent が C (s2) へ動き、到着の m より小さい c で適用される (残した版)。W1 が、範囲の床の後で、C に確定し、X が T を
  // 決める。範囲が D (s3) へ動く。D に尋ねられた C は、T に持っていたので、土台 (W1) だけを答える。残した版 Y も答えると、D は、時刻の
  // ない土台より Y を新しいと見る。
  const scenario = async (faults: Faults) => {
    const s = await seeded(faults);
    const release = await commitHeldAtS0(s, -1);
    await s.c.sleep(20);
    await move(s.c, "s0", "s2", s.half);
    release();
    await s.c.settle();
    await write(s.c, s.K2, -2); // W1 (s2)。床の後
    await s.c.sleep(20);
    const { x } = await reader(s); // T は W1 の後
    await s.c.sleep(20);
    await move(s.c, "s2", "s3", s.half);
    return v(x, s.K2);
  };
  it("answers W1", async () => {
    expect(await scenario({})).toBe(-2);
  });
  it("put back (heldOverlaid): s2 overlays Y on its base, and X reads Y, which W1 replaced", async () => {
    expect(await scenario({ heldOverlaid: true })).toBe(-1);
  });
});

describe("m23h_red_ignore_claim: a whole-table read answers the rows of its claim only", () => {
  // モデル: 親が区間を渡して本体の表から消した後、その区間の確定より前の T の読みが、変更ログの before-image で、渡した行を戻す。親が
  // claim の外の行も答えると、子の答えと合わせて、同じ行を 2 度数える。
  const scenario = async (faults: Faults) => {
    const s = await seeded(faults);
    const { x } = await reader(s);
    await write(s.c, s.K2, -1); // W: T の後、s0 で
    await move(s.c, "s0", "s2", s.half);
    return (await x.query("SELECT count(*) AS n FROM t")).rows[0]!.n;
  };
  it("counts every row once", async () => {
    expect(await scenario({})).toBe(ROWS);
  });
  it("put back (wideReadIgnoresClaim): s0 answers the row it handed, restored by W's before-image, and the count has it twice", async () => {
    expect(await scenario({ wideReadIgnoresClaim: true })).toBe(ROWS + 1);
  });
});

describe("m23h_red_no_wait: a receiving child waits for the receive to finish before it answers a whole-table read", () => {
  // モデル: 受け取り中の子が、届いていないグループのある claim に答える。その区間の行がない。正しい子は、受け取り終えるまで待つ。
  const scenario = async (faults: Faults) => {
    const s = await seeded(faults);
    const pull = hold(s.c, "gate", (m) => m.method === "pull" && m.from === "s2");
    const moving = outcome(split(s.c, "s0", "s2", { range: s.half }));
    await until(s.c, "s2 started to drain", pull.held);
    const counted = new Db(s.c).query("SELECT count(*) AS n FROM t").then((x) => x.rows[0]!.n, (e: Error) => e.message);
    await s.c.sleep(50);
    pull.release();
    expect(await moving).toBe("ok");
    return counted;
  };
  it("waits and counts every row", async () => {
    expect(await scenario({})).toBe(ROWS);
  });
  it("put back (wideReadNoWait): s2 answers before the rows arrived, and the count drops them", async () => {
    const { moved } = await seeded();
    expect(await scenario({ wideReadNoWait: true })).toBe(ROWS - moved);
  });
});

describe("m23h_red_ignore_claim (a narrow claim): a parent that has not applied move-start answers the claim of a newer range table only", () => {
  // モデル: Meta が move-start を記録し、親はまだ適用していない。新しい範囲表の Worker が、親に、残る区間だけを聞く。親は、自分の
  // スナップショットでは全部の区間を持つので断らないが、claim の行だけを答える。子は、受け取り終えるのを待ってから、動いた区間を答える。
  const scenario = async (faults: Faults) => {
    const s = await seeded(faults);
    await s.c.moveAt("s0", "s2", s.half, []); // 誰にも知らせない
    return (await new Db(s.c).query("SELECT count(*) AS n FROM t")).rows[0]!.n;
  };
  it("counts every row once", async () => {
    expect(await scenario({})).toBe(ROWS);
  });
  it("put back (wideReadIgnoresClaim): s0 answers the rows that the newer range table gives s2, and the count has them twice", async () => {
    const { moved } = await seeded();
    expect(await scenario({ wideReadIgnoresClaim: true })).toBe(ROWS + moved);
  });
});

describe("m23g_red_no_recheck: the entry of a read checks that the receive record it asked about is still the newest", () => {
  // モデル: Y が P (s0) で prepare し、X が T を決める。範囲と Y の intent が C (s2) へ動き、C が P に尋ねる。答えを待つ間に、範囲と intent が
  // P へ戻り、Y が P に適用され、範囲が C へ戻る。前の答えは Y を持たない。入口が、受け取りの記録の変わったことを見て、尋ね直せば、P が
  // 戻っていた期間に残した版 (Y) を答える。
  const scenario = async (faults: Faults) => {
    const s = await seeded(faults);
    const release = await commitHeldAtS0(s, -1);
    const { x, b } = await reader(s);
    await move(s.c, "s0", "s2", s.whole);
    const answer = hold(s.c, "reply", (m) => m.method === "historyRead" && m.from === "s2" && m.to === "s0");
    const asked = s.c.net.log.filter((m) => m.method === "historyRead" && m.from === "s2").length;
    const read = v(x, s.K2);
    await until(s.c, "s0 answered s2's first ask", answer.held);
    await move(s.c, "s2", "s0", s.whole);
    release();
    await s.c.settle();
    await move(s.c, "s0", "s2", s.whole);
    answer.release();
    const k2 = await read;
    return { b, k2, asksAgain: s.c.net.log.filter((m) => m.method === "historyRead" && m.from === "s2").length - asked - 1 };
  };
  it("asks again after the range came back and reads both writes of Y", async () => {
    const r = await scenario({});
    expect(r).toMatchObject({ b: -1, k2: -1 });
    expect(r.asksAgain).toBeGreaterThan(0);
  });
  it("put back (enterSkipsRecordCheck): s2 uses the answer about its first receive, and X sees half of Y", async () => {
    expect(await scenario({ enterSkipsRecordCheck: true })).toMatchObject({ b: -1, k2: (await seeded()).K2 });
  });
});
