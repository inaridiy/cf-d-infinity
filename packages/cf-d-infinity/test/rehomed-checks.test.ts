// 読んだ範囲は、確かめと確定に送るときに、いまの範囲表の持ち主へ分け直す (docs/design-refresh-across-move.md の「3 回目の実装の規則」の
// 不変条件 A の規則 5。src/client/db.ts の rehomeSpans、Txn.rehome)。範囲は、答えたシャードのものとして記録される。記録した後で区間が
// 別のシャードへ動くと、渡したシャードは、その範囲の確かめを `not owner` で断る。2026-11-17 までは、確かめを読んだシャードへ送り、
// 取引の COMMIT と、取引が読んだ表の DROP が、誰も書いていなくても `not owner` で失敗した (欠陥のスイッチ noRehome。specs の
// m23i_guard_across_move.qnt の m23i_red_no_rehome)。
//
// 分け直した先の持ち主は、読んだ時刻が自分の受け持ち始めた時刻より前なら、窓のその部分を前の持ち主に尋ねて答える (不変条件 D。
// test/check-below-arrival.test.ts)。2026-11-17 の不変条件 A の実装の後、不変条件 D が入るまでは、`read too old` で断っていた。
import { describe, expect, it } from "vitest";
import { split } from "../src/autoscaler";
import { Db, rehomeSpans, routingStats, type ClientFaults } from "../src/client/db";
import { handlePipeline, type PipelineReq } from "../src/client/hrana";
import { rowSpan, tableSpan } from "../src/client/spans";
import { keyString } from "../src/keys";
import { applyMove, initialRouting, REGION_TOKENS, regionsOf, SUBSLOTS, tokenOf, type Interval } from "../src/routing";
import type { ExecReq, Faults, Span } from "../src/types";
import { SimCluster, withOverrides, type Rpc } from "./sim";

const ROWS = 40;
const key = (id: number) => keyString([BigInt(id)]);
const ids = Array.from({ length: ROWS }, (_v, i) => i + 1);
const token = (id: number) => tokenOf(key(id), key(id));
const HALF = Math.floor(REGION_TOKENS / 2 / SUBSLOTS) * SUBSLOTS;
const stay = ids.filter((id) => token(id) < HALF);
const moving = ids.filter((id) => token(id) >= HALF);
const outcome = (p: Promise<unknown>) => p.then(() => "ok", (e: Error) => e.message);

async function seeded(shard: Faults = {}): Promise<SimCluster> {
  const c = new SimCluster({ shards: 1, faults: shard });
  const db = new Db(c);
  await db.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.query(`INSERT INTO t VALUES ${ids.map((i) => `(${i}, ${i})`).join(", ")}`);
  return c;
}
/** s0 の上の半分を s1 へ動かす。 */
const splitHalf = (c: SimCluster) => split(c, "s0", "s1", { range: { start: HALF, end: REGION_TOKENS } });
const sent = (c: SimCluster, method: Rpc["method"]) => c.net.log.filter((m) => m.from === "client" && m.method === method).map((m) => m.to);

describe("splitting read spans by the owners of a range table (rehomeSpans)", () => {
  const before = initialRouting(["s0", "s1"]);
  // s0 の上の半分 (全体の 4 分の 1 から半分まで) を s2 へ動かした範囲表。
  const QUARTER = Math.floor(REGION_TOKENS / 4 / SUBSLOTS) * SUBSLOTS;
  const after = applyMove(before, { start: QUARTER, end: HALF, to: "s2" });
  const kept = ids.find((id) => token(id) < QUARTER)!;
  const gone = ids.find((id) => token(id) >= QUARTER && token(id) < HALF)!;
  const wide = (claim: Interval[] | undefined): Span => ({ ...tableSpan("t"), ...(claim ? { claim } : {}) });
  it("returns the recorded spans untouched when no span changed its owner", () => {
    const recorded = new Map<string, Span[]>([
      ["s0", [rowSpan("t", key(kept), key(kept)), wide(regionsOf(before, "s0"))]],
      ["s1", [wide(regionsOf(before, "s1"))]],
    ]);
    const r = rehomeSpans(before, recorded);
    expect(r.moved).toBe(0);
    expect(r.spans).toBe(recorded);
    // 動いた区間を claim に含まない範囲は、範囲表が変わっても、そのまま残る。
    const elsewhere = new Map<string, Span[]>([["s1", [wide(regionsOf(before, "s1"))]], ["s0", [rowSpan("t", key(kept), key(kept))]]]);
    expect(rehomeSpans(after, elsewhere).spans).toBe(elsewhere);
  });
  it("sends a row span to the owner of its shard key, and cuts a whole-table claim by the current owners", () => {
    const row = rowSpan("t", key(gone), key(gone));
    const group: Span = { kind: "sk", table: "t", sk: key(gone) };
    const stays = rowSpan("t", key(kept), key(kept));
    const r = rehomeSpans(after, new Map([["s0", [stays, row, group, wide(regionsOf(before, "s0"))]]]));
    expect(r.moved).toBe(3);
    expect([...r.spans.keys()]).toEqual(["s0", "s2"]);
    expect(r.spans.get("s0")).toEqual([stays, wide([{ start: 0, end: QUARTER }])]);
    expect(r.spans.get("s2")).toEqual([row, group, wide([{ start: QUARTER, end: HALF }])]);
    expect([...r.sources].map(([to, from]) => [to, [...from]])).toEqual([["s0", ["s0"]], ["s2", ["s0"]]]);
  });
  it("leaves with the reading shard: whole-table spans without a claim, and claims the range table does not cover", () => {
    const uncovered = wide([{ start: QUARTER, end: REGION_TOKENS * 2 }]);
    const recorded = new Map<string, Span[]>([["s0", [wide(undefined), uncovered]]]);
    const r = rehomeSpans(after, recorded);
    expect(r.moved).toBe(0);
    expect(r.spans).toBe(recorded);
  });
  it("moves spans read under a row lock like the others, and keeps their since (M23o's SINCE = 0)", () => {
    const locked: Span = { ...rowSpan("t", key(gone), key(gone)), since: 5 };
    const lockedWide: Span = { ...wide(regionsOf(before, "s0")), since: 5 };
    const r = rehomeSpans(after, new Map([["s0", [locked, lockedWide]]]));
    expect(r.moved).toBe(2);
    expect(r.spans.get("s0")).toEqual([{ ...wide([{ start: 0, end: QUARTER }]), since: 5 }]);
    expect(r.spans.get("s2")).toEqual([locked, { ...wide([{ start: QUARTER, end: HALF }]), since: 5 }]);
    // 欠陥のスイッチの形: keepLocked (refuseMovedLockedRead と rehomeOnlyAtFollow) は読んだシャードに残し、relabel (dropSinceOnRehome) は
    // 別の持ち主へ移すものだけを書き換える。
    const kept = new Map([["s0", [locked, lockedWide]]]);
    expect(rehomeSpans(after, kept, { keepLocked: true }).spans).toBe(kept);
    const relabeled = rehomeSpans(after, kept, { relabel: (s) => ({ ...s, since: 1 }) });
    expect(relabeled.spans.get("s0")).toEqual([{ ...wide([{ start: 0, end: QUARTER }]), since: 5 }]);
    expect(relabeled.spans.get("s2")).toEqual([{ ...locked, since: 1 }, { ...wide([{ start: QUARTER, end: HALF }]), since: 1 }]);
  });
});

describe("the COMMIT of a transaction that read a range before it moved", () => {
  // 取引が、後で動く範囲を s0 で読み、動かない行を書く。範囲が s1 へ動いた後に確定する。
  //   followed  移動の後に、動いた行を読む文が s0 に断られて、取引は範囲表を取り替えている。読んだ範囲は、s0 のものとして残っている
  //   stale     取引は移動を知らない。確定が s0 に断られて、範囲表を取り直す
  //   late      取引が範囲表を取り替えた後で、s0 が移動の前に答えた応答が届く。その範囲も、s0 のものとして記録される。範囲表は、同じ取引の
  //             別の文が取り替える。1 つの取引の文は、2026-11-18 から 1 つずつ実行するので (src/client/db.ts の Turns)、この形だけは、取引の
  //             Db に欠陥のスイッチ overlapStatements (並べて実行する、それまでの形) を入れて作る。文の中で範囲表が取り替わる道 (T を進める
  //             確かめが、取り直した範囲表で通る道。不変条件 B と D の後で開く) でも、同じ形になる。
  // read は、読んだ範囲の形である (主キーの 1 行か、全表)。
  type How = "followed" | "stale" | "late";
  const scenario = async (how: How, read: "row" | "table", faults: ClientFaults, shard: Faults = {}) => {
    const c = await seeded(shard);
    const rehomed = routingStats.rehomed;
    const tx = await new Db(c, { retries: 0, faults: how === "late" ? { ...faults, overlapStatements: true } : faults }).begin();
    const firstRead = () => (read === "row" ? tx.query("SELECT v FROM t WHERE id = ?", [BigInt(moving[0]!)]) : tx.query("SELECT count(*) AS n FROM t"));
    let other = "not run";
    if (how === "late") {
      // 取引の T を決めてから、動く行の読みを送り、応答を止める。
      await tx.query("SELECT v FROM t WHERE id = ?", [BigInt(stay[1]!)]);
      let release!: () => void;
      const held = new Promise<void>((done) => (release = done));
      let holding = false;
      c.net.reply = (m) => {
        if (!holding && m.from === "client" && m.to === "s0" && m.method === "exec" && (m.req as ExecReq).params?.[0] === BigInt(moving[0]!)) {
          holding = true;
          return held;
        }
        return undefined;
      };
      const pending = tx.query("SELECT v FROM t WHERE id = ?", [BigInt(moving[0]!)]);
      for (let i = 0; i < 200 && !holding; i++) await c.sleep(5);
      expect(holding).toBe(true);
      await splitHalf(c);
      other = await outcome(tx.query("SELECT v FROM t WHERE id = ?", [BigInt(moving[1]!)]));
      release();
      expect((await pending).rows).toEqual([{ v: moving[0]! }]);
    } else {
      await firstRead();
      await splitHalf(c);
      if (how === "followed") other = await outcome(tx.query("SELECT v FROM t WHERE id = ?", [BigInt(moving[1]!)]));
    }
    const epochBefore = tx.catalog.epoch;
    await tx.query("UPDATE t SET v = v + 100 WHERE id = ?", [BigInt(stay[0]!)]);
    const commit = await outcome(tx.commit());
    const after = (await new Db(c).query("SELECT v FROM t WHERE id = ?", [BigInt(stay[0]!)])).rows[0]!.v;
    return { commit, other, written: after === stay[0]! + 100, rehomed: routingStats.rehomed - rehomed, swappedAtCommit: tx.catalog.epoch > epochBefore };
  };
  for (const how of ["followed", "stale", "late"] as const) {
    for (const read of how === "late" ? ["row"] as const : ["row", "table"] as const) {
      const name = `${how}, read ${read === "row" ? "a row" : "the whole table"}`;
      it(`commits: the new owner asks the former owner about the window below its arrival (${name})`, async () => {
        // 取引の範囲表が古い場面 (stale) では、最初の確定が s0 に断られ、範囲表を取り直して、やり直す。
        const r = await scenario(how, read, {});
        expect(r).toMatchObject({ commit: "ok", written: true, swappedAtCommit: how === "stale" });
        expect(r.rehomed).toBeGreaterThan(0);
      });
      it(`noRehome: the shard that read refuses with not owner (${name})`, async () => {
        const r = await scenario(how, read, { noRehome: true });
        expect(r.commit).toMatch(/not owner: s1/);
        expect(r).toMatchObject({ written: false, rehomed: 0 });
      });
    }
  }
});

describe("the COMMIT of a transaction that read a row under a lock before the row's range moved", () => {
  // Hrana の baton の取引は、要求ごとに、いまの範囲表で組み立て直すので、範囲表を取り替えるところ (Txn.follow) を通らない。取引の範囲表は
  // 新しいのに、行ロックを取って読んだ範囲は、読んだシャードのものとして記録されている。確定は、その範囲を、使うときの範囲表で、いまの
  // 持ち主へ since のまま分け直す (rehomeSpans、M23o の AT_USE)。新しい持ち主は、窓のうち受け持ち始める前の部分を前の持ち主に尋ね、
  // 誰も書いていないので確定する。
  // 欠陥のスイッチ rehomeOnlyAtFollow (M23o の m23o_red_at_follow の、範囲の側) は、follow でだけ分け直すので、範囲が手放したシャードに
  // 残り、確定は `not owner` で断られ続け、文の期限で SQLITE_BUSY になる。refuseMovedLockedRead (2026-11-18 までの形。m23o_red_today) は、
  // 分け直さず、より新しい範囲表のない断りを、follow が断るのと同じ競合で返す。
  const scenario = async (faults: ClientFaults) => {
    const c = await seeded();
    let baton: string | null = null;
    const one = async (sql: string): Promise<string> => {
      const req = { baton, requests: [{ type: "execute", stmt: { sql } }] } as unknown as PipelineReq;
      const res = (await handlePipeline(req, async (token) => new Db(c, { token, faults }))) as unknown as { baton: string | null; results: { type: string; error?: { message: string } }[] };
      baton = res.baton;
      const r = res.results[0]!;
      return r.type === "ok" ? "ok" : r.error!.message;
    };
    expect(await one("BEGIN IMMEDIATE")).toBe("ok");
    expect(await one(`SELECT v FROM t WHERE id = ${moving[0]!}`)).toBe("ok");
    await splitHalf(c);
    expect(await one(`UPDATE t SET v = v + 100 WHERE id = ${stay[0]!}`)).toBe("ok");
    const commit = await one("COMMIT");
    const after = (await new Db(c).query("SELECT v FROM t WHERE id = ?", [BigInt(stay[0]!)])).rows[0]!.v;
    return { commit, written: after === stay[0]! + 100 };
  };
  it("commits: the locked read span is rehomed at the COMMIT and the new owner asks the former owner", async () => {
    expect(await scenario({})).toEqual({ commit: "ok", written: true });
  });
  it("rehomeOnlyAtFollow: the span stays with the shard that read it and the COMMIT is refused until its deadline", async () => {
    const r = await scenario({ rehomeOnlyAtFollow: true });
    expect(r.commit).toMatch(/^conflict: busy: .*kept moving/);
    expect(r.written).toBe(false);
  });
  it("refuseMovedLockedRead (the form until 2026-11-18): is refused as the conflict that names the cause, not with not owner", async () => {
    const r = await scenario({ refuseMovedLockedRead: true });
    expect(r.commit).toMatch(/^conflict: rows this transaction read under a lock moved to another shard in a split \(t\)/);
    expect(r.written).toBe(false);
  });
  it("noRehome: the shard that read refuses with not owner", async () => {
    const r = await scenario({ noRehome: true });
    expect(r.commit).toMatch(/not owner: s1/);
    expect(r.written).toBe(false);
  });
});

describe("M23i notOwnerTest: a DROP of a table the transaction read, after the range it read moved", () => {
  // 表を作り直す取引 (新しい表へ写し、古い表を消す)。写す区切りが確定した後、DROP の prepare の前に、写した範囲が s1 へ動く
  // (モデルの copyRead、copyCommit、pull、recv、prepareOp、gSend)。誰も古い表に書いていない。
  const scenario = async (faults: ClientFaults, shard: Faults = {}) => {
    const c = await seeded(shard);
    let moved = false;
    const cluster = withOverrides(c, {
      prepare: async (sql, opts, basedOn) => {
        if (!moved && /^\s*DROP TABLE/i.test(sql)) {
          moved = true;
          await splitHalf(c);
        }
        return c.prepare(sql, opts, basedOn);
      },
    });
    const db = new Db(cluster, { retries: 0, faults });
    await db.query("BEGIN");
    await db.query("CREATE TABLE __new_t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL, w INTEGER)");
    await db.query("INSERT INTO __new_t(id, v) SELECT id, v FROM t");
    const drop = await outcome(db.query("DROP TABLE t"));
    const rename = drop === "ok" ? await outcome(db.query("ALTER TABLE __new_t RENAME TO t")) : "skipped";
    const end = drop === "ok" ? await outcome(db.query("COMMIT")) : await outcome(db.query("ROLLBACK"));
    expect(moved).toBe(true);
    const left = (await new Db(c).query("SELECT count(*) AS n, sum(v) AS s FROM t")).rows[0];
    return { drop, rename, end, left, asked: sent(c, "unchanged") };
  };
  it("asks the current owners, and drops the table: the new owner asks the former owner about the window below its arrival", async () => {
    const r = await scenario({});
    expect(r).toMatchObject({ drop: "ok", rename: "ok", end: "ok", asked: ["s0", "s1"] });
    expect(r.left).toEqual({ n: ROWS, s: (ROWS * (ROWS + 1)) / 2 });
  });
  it("noRehome: the check goes to the shard that read, which refuses it with not owner", async () => {
    const r = await scenario({ noRehome: true });
    expect(r.asked).toEqual(["s0"]);
    expect(r.drop).toMatch(/\(not owner: s1\); nothing was dropped/);
  });
});
