// 残した行イメージと表定義の変更 (docs/design-refresh-across-move.md の不変条件 E) の、モデルの反例の再生。specs/m23j_ddl_retained_images.qnt
// (M23j) と specs/m23j2_floor_scope.qnt (M23j2) の赤ごとに、欠陥のスイッチ (src/types.ts の Faults) を入れた形と、入れない形を、反例と
// 同じ順で流す (計画書の規則 2 の oracle)。
//
// 舞台。初めのシャードは s0 と s1 で、表 t(id, v) に 40 行を入れる (v の初めの値は id)。表 o は行がなく、読み手の最初の文の対象である。
// 読み手は、BEGIN の後の最初の文で o を全表で読む。文は、2 つのシャードの時計で T を決めてから要求を送る (ReadScope.pickT)。試験は、その
// 要求を止め、その間に s0 の範囲 (後ろ半分か全部) を s2 へ動かし、o に列を足し (止めた要求は、o の古い表定義で断られ、取引はまだ何も読んで
// いないので、DDL の後の表定義へ移って、同じ T で o を読み直す)、t の表定義を変える (RENAME TO、作り直し、ADD COLUMN)。読み手は、次の文で、
// DDL の後の t を、DDL の前の T のまま読む。動いた行の T の時点の値は、s0 の渡した行にしかない。いまの持ち主 s2 は、s0 に尋ねる
// (不変条件 B の historyRead)。test/ddl-old-reads.ts (生成器 7) の、読み手の形と同じである。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { keyString } from "../src/keys";
import { imageChecks } from "../src/shard/rows";
import { SUBSLOTS, tokenOf, type Interval } from "../src/routing";
import type { Faults } from "../src/types";
import { SimCluster } from "./sim";

const ROWS = 40;
const ids = Array.from({ length: ROWS }, (_v, i) => i + 1);
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message);
const inRange = (x: Interval, id: number) => {
  const t = tokenOf(keyString([BigInt(id)]), keyString([BigInt(id)]));
  return t >= x.start && t < x.end;
};

type Kind = "rename" | "recreate" | "add column";

interface Scene {
  kind: Kind;
  faults?: Faults;
  /** s0 の範囲の全部を動かす。s0 は範囲表から外れ、表定義の変更の参加者でなくなる (尋ねられたときに追いつく)。 */
  whole?: boolean;
  /** 読み手が T を決めた後、移動の前に、動く行の 1 つを s0 で書く (s0 の変更ログに、T の後の t の確定ができる)。 */
  writeAfterT?: boolean;
  /** 読み手の最初の文の後に、別の接続が o に書く。読み手は T を進められない (pinned)。 */
  pin?: boolean;
}

/** 読み手の 2 つ目の文 (DDL の後の t の読み) の結果。at は答えた時刻 (T0 なら、DDL の前に決めた T のまま答えた)。 */
async function oldReadAcrossDdl(s: Scene) {
  const c = new SimCluster({ shards: 2, faults: s.faults });
  const db = new Db(c);
  await db.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.ddl("CREATE TABLE o(id INTEGER PRIMARY KEY)");
  await db.query(`INSERT INTO t VALUES ${ids.map((i) => `(${i}, ${i})`).join(", ")}`);
  const { routing } = await c.catalog();
  const r = routing.ranges.find((x) => x.shard === "s0")!;
  const cut = Math.floor((r.start + r.end) / 2 / SUBSLOTS) * SUBSLOTS;
  const range: Interval = s.whole ? { start: r.start, end: r.end } : { start: cut, end: r.end };
  const moved = ids.filter((id) => inRange(range, id));
  await c.sleep(5);

  const reader = new Db(c);
  await reader.query("BEGIN");
  let release!: () => void;
  const held = new Promise<void>((done) => (release = done));
  let holding = true;
  let T0: number | undefined;
  c.net.gate = (m) => {
    if (holding && m.from === "client" && m.method === "exec") {
      T0 ??= (m.req as { T?: number }).T;
      return held;
    }
    return undefined;
  };
  const first = reader.query("SELECT id FROM o ORDER BY id");
  for (let i = 0; i < 400 && T0 === undefined; i++) await c.sleep(1);
  if (s.writeAfterT) await db.query("UPDATE t SET v = v + 1000 WHERE id = ?", [moved[0]!]);
  expect(await outcome(split(c, "s0", "s2", { range }))).toBe("ok");
  for (let i = 0; i < 400 && (await c.moves()).length > 0; i++) await c.sleep(20);
  expect(await c.moves()).toEqual([]);
  await db.ddl("ALTER TABLE o ADD COLUMN z INTEGER");
  if (s.kind === "rename") await db.ddl("ALTER TABLE t RENAME TO u");
  else if (s.kind === "recreate") {
    await db.ddl("DROP TABLE t");
    await db.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  } else await db.ddl("ALTER TABLE t ADD COLUMN x INTEGER DEFAULT '7'");
  holding = false;
  release();
  const firstRead = await first.then((q) => ({ at: q.ts }), (e: Error) => ({ error: e.message }));
  if (s.pin) await db.query("INSERT INTO o(id) VALUES (1)");
  const later = s.kind === "rename" ? "u" : "t";
  // 最初の文が失敗したら、取引の文は、それで終わる (2 つ目の文は送らない)。
  const read: { rows: Record<string, unknown>[]; at: number | undefined } | { error: string } = "error" in firstRead ? firstRead
    : await reader.query(`SELECT * FROM ${later} ORDER BY id`).then((q) => ({ rows: q.rows, at: q.ts }), (e: Error) => ({ error: e.message }));
  await reader.query("ROLLBACK").catch(() => undefined);
  c.net.gate = () => undefined;
  return { T0, firstAt: "at" in firstRead ? firstRead.at : undefined, read, moved: moved.length, written: s.writeAfterT ? moved[0]! : undefined };
}

/** 行イメージの検査 (test/setup.ts) の報告を、この試験の間だけ、ここで集める。スイッチを入れた再生が、報告そのものを確かめる。 */
async function imageProblems<T>(run: () => Promise<T>): Promise<{ out: T; problems: string[] }> {
  const prior = imageChecks.report;
  const problems: string[] = [];
  imageChecks.report = (p) => problems.push(p);
  try {
    return { out: await run(), problems: [...new Set(problems)] };
  } finally {
    imageChecks.report = prior;
  }
}

const all = ids.map((id) => ({ id, v: id }));

describe("m23j_red_no_reshape_rename: a shard applies RENAME TO to the rows it handed in the same write as its table", () => {
  it("answers the renamed table at the T picked before the move and the RENAME, with every row", async () => {
    const r = await oldReadAcrossDdl({ kind: "rename" });
    expect(r.moved).toBeGreaterThan(0);
    expect(r.firstAt).toBe(r.T0);
    expect(r.read).toEqual({ rows: all, at: r.T0 });
  });
  it("put back (keptOldShape): s0's handed rows keep the old name, and the read misses the rows that moved", async () => {
    const r = await oldReadAcrossDdl({ kind: "rename", faults: { keptOldShape: true } });
    expect("rows" in r.read && r.read.rows.length).toBe(ROWS - r.moved);
  });
});

describe("m23j_red_no_reshape_recreate: a shard drops the rows it handed of a dropped table", () => {
  it("answers the re-created table at the T picked before the DROP with no rows", async () => {
    const r = await oldReadAcrossDdl({ kind: "recreate" });
    expect(r.read).toEqual({ rows: [], at: r.T0 });
  });
  it("put back (keptOldShape): s0 answers the rows it handed of the dropped table as rows of the new one", async () => {
    const r = await oldReadAcrossDdl({ kind: "recreate", faults: { keptOldShape: true } });
    expect("rows" in r.read && r.read.rows.length).toBe(r.moved);
  });
});

describe("m23j_addcol_no_reshape: a shard pads the rows it handed with the added column's value", () => {
  it("answers with the default under the column's affinity, and every row image has the table's columns", async () => {
    const { out, problems } = await imageProblems(() => oldReadAcrossDdl({ kind: "add column" }));
    expect(out.read).toEqual({ rows: ids.map((id) => ({ id, v: id, x: 7 })), at: out.T0 });
    expect(problems).toEqual([]);
  });
  it("put back (keptOldShape): the answer is the same, but s0's handed rows are shorter than the table (only the row-image check sees it)", async () => {
    const { out, problems } = await imageProblems(() => oldReadAcrossDdl({ kind: "add column", faults: { keptOldShape: true } }));
    expect(out.read).toEqual({ rows: ids.map((id) => ({ id, v: id, x: 7 })), at: out.T0 });
    expect(problems.some((p) => /a row image of t has 2 values, but the table has 3 columns/.test(p))).toBe(true);
  });
});

describe("m23j_red_no_reshape_kept: the owner applies RENAME TO to the versions it kept below its start", () => {
  // モデル: Y が P (s0) で prepare し、確定する (c)。s0 への phase 2 は止める。X が T (c の後) を決め、範囲が C (s2) へ動き、phase 2 が
  // 渡した印をたどって s2 へ転送され、s2 が、受け持ち始める前の c で適用する (残した版)。RENAME TO の後、X が、DDL の後の計画で、T のまま
  // 後の名前を読む。s2 は s0 に尋ね (s0 の土台は Y の前の行)、自分の残した版 (Y) を重ねる。
  const scenario = async (faults: Faults) => {
    const c = new SimCluster({ shards: 2, faults });
    const db = new Db(c);
    await db.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
    await db.ddl("CREATE TABLE o(id INTEGER PRIMARY KEY)");
    await db.query(`INSERT INTO t VALUES ${ids.map((i) => `(${i}, ${i})`).join(", ")}`);
    const { routing } = await c.catalog();
    const r = routing.ranges.find((x) => x.shard === "s0")!;
    const cut = Math.floor((r.start + r.end) / 2 / SUBSLOTS) * SUBSLOTS;
    const half: Interval = { start: cut, end: r.end };
    const K2 = ids.find((id) => inRange(half, id))!;
    const [B, C] = ids.filter((id) => routing.ranges.some((x) => x.shard === "s1" && inRange(x, id)));
    let finalizeHeld = false;
    let openFinalize!: () => void;
    const finalize = new Promise<void>((done) => (openFinalize = done));
    let readerHeld = true;
    let openReader!: () => void;
    const readerGate = new Promise<void>((done) => (openReader = done));
    let T0: number | undefined;
    c.net.gate = (m) => {
      if (!finalizeHeld && m.method === "finalize" && m.to === "s0") {
        finalizeHeld = true;
        return finalize;
      }
      if (readerHeld && T0 !== undefined && m.from === "client" && m.method === "exec") return readerGate;
      return undefined;
    };
    // Y は、anchor を s1 にする (s1 の行 C を先に読む)。s0 と s1 の行 K2 と B を -1 にする。
    const y = await new Db(c, { retries: 0 }).begin();
    await y.query("SELECT v FROM t WHERE id = ?", [C!]);
    await y.query("UPDATE t SET v = -1 WHERE id = ?", [K2]);
    await y.query("UPDATE t SET v = -1 WHERE id = ?", [B!]);
    expect(await outcome(y.commit())).toBe("ok");
    for (let i = 0; i < 400 && !finalizeHeld; i++) await c.sleep(5);
    expect(finalizeHeld).toBe(true);
    await c.sleep(20);
    const reader = new Db(c);
    await reader.query("BEGIN");
    const prior = c.net.gate;
    c.net.gate = (m) => {
      if (T0 === undefined && m.from === "client" && m.method === "exec") T0 = (m.req as { T?: number }).T;
      return prior(m);
    };
    const first = reader.query("SELECT id FROM o ORDER BY id");
    for (let i = 0; i < 400 && T0 === undefined; i++) await c.sleep(1);
    await c.sleep(20);
    expect(await outcome(split(c, "s0", "s2", { range: half }))).toBe("ok");
    for (let i = 0; i < 400 && (await c.moves()).length > 0; i++) await c.sleep(20);
    openFinalize();
    await c.settle();
    await db.ddl("ALTER TABLE o ADD COLUMN z INTEGER");
    await db.ddl("ALTER TABLE t RENAME TO u");
    readerHeld = false;
    openReader();
    expect((await first).ts).toBe(T0);
    const read = await reader.query("SELECT id, v FROM u WHERE id IN (?, ?) ORDER BY id", [K2, B!]);
    await reader.query("ROLLBACK");
    const kept = c.backends.get("s2")!.exec("SELECT tbl FROM __kept").map((x) => x.tbl);
    return { at: read.ts === T0, rows: Object.fromEntries(read.rows.map((x) => [x.id === K2 ? "K2" : "B", x.v])), kept };
  };
  it("reads both writes of Y from the renamed table at T", async () => {
    expect(await scenario({})).toEqual({ at: true, rows: { K2: -1, B: -1 }, kept: ["u"] });
  });
  it("put back (keptOldShape): s2's kept version keeps the old name, and X sees half of Y", async () => {
    const r = await scenario({ keptOldShape: true });
    expect(r.rows.B).toBe(-1);
    expect(r.rows.K2).not.toBe(-1);
    expect(r.kept).toEqual(["t"]);
  });
});

describe("m23j_red_no_chain_epoch: a former owner asked about rows it handed catches up with the table's epoch first", () => {
  // s0 は範囲の全部を渡したので、範囲表から外れ、RENAME TO を適用していない。尋ねが運ぶ表の epoch で、適用してから答える。
  it("answers the renamed table at T with every row, though s0 left the range table before the RENAME", async () => {
    const r = await oldReadAcrossDdl({ kind: "rename", whole: true });
    expect(r.moved).toBeGreaterThan(0);
    expect(r.read).toEqual({ rows: all, at: r.T0 });
  });
  it("put back (historyIgnoresSchema): s0 answers with the table it has, which has no u, and the read misses the rows that moved", async () => {
    const r = await oldReadAcrossDdl({ kind: "rename", whole: true, faults: { historyIgnoresSchema: true } });
    expect("rows" in r.read && r.read.rows.length).toBe(ROWS - r.moved);
  });
  it("put back (historyIgnoresSchema): after a re-create, s0 answers the rows of the table it still has", async () => {
    const r = await oldReadAcrossDdl({ kind: "recreate", whole: true, faults: { historyIgnoresSchema: true } });
    expect("rows" in r.read && r.read.rows.length).toBe(r.moved);
  });
});

describe("m23j2_red_former_skips_floor: the former owner that rolls its handed rows back looks at the table's floor", () => {
  // s0 は、T の後、移動の前に、動く行を書いた (前の名前 t で)。読み手は T を進められない。T まで戻すには、その確定の前の形の before-image が
  // 要るので、s0 の床 (その確定の時刻) が断る。
  it("is busy at T, because s0 committed to t between T and the RENAME", async () => {
    const r = await oldReadAcrossDdl({ kind: "rename", whole: true, writeAfterT: true, pin: true });
    expect("error" in r.read && r.read.error).toMatch(/^read too old/);
  });
  it("put back (formerSkipsFloor): s0 does not look at its floor, skips the commit under the old name, and answers the row with the write after T", async () => {
    const r = await oldReadAcrossDdl({ kind: "rename", whole: true, writeAfterT: true, pin: true, faults: { formerSkipsFloor: true } });
    expect("rows" in r.read && r.read.at).toBe(r.T0);
    expect("rows" in r.read && r.read.rows.find((x) => x.id === r.written)).toEqual({ id: r.written, v: r.written! + 1000 });
  });
  it("put back (noFloorOnChange, m23j_red_no_floor): no floor at all gives the same answer", async () => {
    const r = await oldReadAcrossDdl({ kind: "rename", whole: true, writeAfterT: true, pin: true, faults: { noFloorOnChange: true } });
    expect("rows" in r.read && r.read.rows.find((x) => x.id === r.written)).toEqual({ id: r.written, v: r.written! + 1000 });
  });
});

describe("m23j_always_rename and m23j2_mixed_rename: a floor only where an old-shape before-image would be restored", () => {
  // どのシャードも、T の後に t を確定していない。床は、変更ログにある t の確定 (初めの INSERT) の時刻で、T より前である。
  it("answers at T, though s0 holds the rows it handed and applied the RENAME after T", async () => {
    const r = await oldReadAcrossDdl({ kind: "rename" });
    expect(r.read).toEqual({ rows: all, at: r.T0 });
  });
  it("put back (ddlFloorAtApply, m23j_always_rename): a floor at the time s0 applied the RENAME refuses T", async () => {
    const r = await oldReadAcrossDdl({ kind: "rename", faults: { ddlFloorAtApply: true } });
    expect("at" in r.read && r.read.at === r.T0).toBe(false);
  });
  it("put back (floorOnRetained, m23j2_mixed_rename): s0 puts the floor at its clock because it holds handed rows, refuses the read and the refresh that would move T, and the read fails though nothing pinned T", async () => {
    const r = await oldReadAcrossDdl({ kind: "rename", faults: { floorOnRetained: true } });
    expect("error" in r.read && r.read.error).toMatch(/^read too old/);
  });
});
