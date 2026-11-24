// 未解決 (問題 78。2026-11-24 に、test/history.test.ts の generator 11 slow の seed 38 (project reference-full) で見つかった): 範囲の移動で
// 渡した行の intent の写しを、渡した側 (s0) の読みの決着 (src/shard/kernel.ts の settleStep) が、自分の intent として決着させようとし続け、
// 移動の ack が 426 ms より遅れると、文が `stuck: transaction ... is decided but its write ... cannot be applied` で失敗する。
//
// 書き込みは失われていない。intent は、渡した先 (s2) へ運ばれ、s0 の finalize が s2 へ転送し、s2 が適用し終えている (下の 3 つめの節で
// 確かめる)。誤りの文が言うこと (確定したのに適用できない) は起きていない。破れているのは、規則 4 (移動だけで文が失敗しない。範囲が動いた
// ことを Worker が知れば、新しい持ち主へ送り直せる) である。中止した取引の intent でも、同じ文で失敗する。
//
// 順序 (下の台本)。
//   1. 取引 W が、s0 の行 z と s1 の行 y を書いて確定する (anchor は s1)。s0 への phase 2 は、まだ届いていない。s0 に z の intent が残る。
//   2. 利用者の文が、z を読みに s0 へ届く。持ち主の確かめ (assertOwned) を通り、intent の決着を始める。s0 は anchor に W を尋ね、答えを待つ。
//   3. 待つ間に、範囲が s2 へ動く。s0 は move-start を適用し (fence)、z を渡す (「渡した」印、__moved_txn)。s2 は z と intent を受け取り、ack を
//      送る。ack は、まだ s0 に届いていない。s0 の表には、z の古い行と intent の写しが、ack まで残る (応答が失われたときに渡し直すため)。
//   4. anchor の答え (確定) が s0 に届く。s0 の finalize は、渡した z を自分では適用せず (localIntents)、s2 へ転送する (forwards)。s2 が適用する。
//      s0 の写しは残る。
//   5. settleStep は、残った写し (overlapping は「渡した」印を見ない) を見て、また anchor に尋ね、また転送する。2、4、8、16、32、64、100、100、
//      100 ms ずつ待って 10 回繰り返し (SETTLE_TRIES)、諦めて `stuck:` を投げる。ack が先に届けば、写しは消え、文は、待った後の持ち主の
//      確かめ (enter の assertOwned) で not owner になり、Worker が s2 へ送り直して、正しく答える。
// `stuck:` は、競合でも not owner でもない SqlError なので、Worker はやり直さない。Hrana では SQLITE_ERROR になる。
//
// seed 38 の実物 (HEAD 75268ad。時刻は仮想の ms で、s0 の時計は 5 進んでいる。RPC の記録と、作業用の写しの kernel に足した記録で追った)。
//   1004604  s0 に、取引 t-2z-d18a02a6-0 の commit が届く (anchor は s0。書くのは s0 の users [20,3] の 202 から 1081 だけ。s2 と s3 は読んだ
//            だけ)。c = 1028733953。
//   1004607  s0 の全表の読み (claim は [0, 1431633920)) が、[20,3] の intent の決着を始め、自分の中の確定の途中の取引を待つ。
//   1004609  s1 の listGroups (epoch 7) が s0 に届き、s0 が move-start (epoch 7、[715784192, 1431633920) を s0 から s1 へ) を適用する。s1 の
//            pull で、s0 は [14] と [20] を渡す (行は 202、intent つき、m = 1028734978)。
//   1004611  s1 が受け取って ack を送る (配送の遅れで、s0 に届くのは 1006670)。s0 の確定が終わり、待っていた読みに答えが返る。s0 は、適用せずに
//            (印がある)、s1 へ finalize (pieces つき) を転送し、s1 が適用する (1 行)。
//   1004611 から 1005043  読みが、決着を 10 回繰り返し (転送のたびに s1 は 0 行を適用する)、失敗する。
//   1006670  ack が届き、s0 は [20] の行と intent の写しを消す。
//   1007036  s1 が次の移動 (epoch 9) で s4 へ渡す [20,3] は 1081 で、intent はない。
// 検査で失敗したのは `a statement failed: stuck:` だけで、履歴の検査 (violations) と、最後の読みと、後始末 (quiescentProblems) は通る。
//
// 同じ形は、文の形に依らない (主キーの読み、BEGIN IMMEDIATE の書き込み、autocommit の書き込みも。下)。文の形や表定義では決まらず、置き場所と
// 移動の時だけで決まる。落ちない実行でも、文は ack が届くまで待たされる (ack が 300 ms 遅れる対照で、決着だけに 326 ms)。docs/sql-language.md
// の「5 秒より前には失敗せず」に反して、決着を始めてから 0.43 秒で失敗する。
//
// 乱択の検査で見えなかった理由。この形に届く実行が少ない。生成器 11 slow (seed 1 から 100、HEAD、reference-full) で、渡した行の intent を待つ読みは
// 1 つ (seed 38) しか起きず、生成器 11 relentless では 2 つ (どちらも 100 ms 以下の待ち)、16 と 1 では 0 だった (seed 1 から 60、reference-full。作業用の
// 写しで settleStep を見張って数えた)。範囲を動かし、読みの決着の尋ねを止めて、ack を最大 2 秒遅らせる試作の生成器 (試験側だけ) は、通常の経路
// (sim) の seed 1 から 40 の全部でこの形に届き、10 で `stuck:` を見つけた。
// 見張るべきことは、`stuck:` の誤りではなく、「読みの決着が、渡した行の intent (「渡した」印のあるもの) を相手にし続けていないこと」(見たら、
// 待たずに持ち主を確かめ直す) と、その答えと待ちが ack の時刻に依らないことである。
//
// 不変条件 B (docs/design-refresh-across-move.md の「読みの経路の述語」。移動で手放した行は、いまの読みに使わない) と、規則 4 (計画書の不変条件
// 13 の移動の部分)。持ち主: シャードの読みの経路の、intent の決着 (settleStep) と、決着させる intent の集合 (overlapping)。不変条件 2 (確定した
// 取引は必ず適用できる) ではない。`stuck:` は、不変条件 2 の症状として書かれているが、いまのコードで残り得るのは、渡した行の intent だけである
// (適用の失敗は、適用の誤りがそのまま返る。test/health.test.ts の UNIQUE)。
// モデル: M5c (specs/m5c_phase2_return.qnt) の `resolve` は、「渡した」印のない intent だけを決着させる (mark が 0) と書いてあり、実装の settleStep には
// その条件がない。M5c に、決着を待つ読み手と、その答えはない。M23h (readEnds) と M23 (yBlocks) の読み手は、intent を移動と一緒に動かし、親に ack を
// 待つ写しを持たない。M9 の読み手には移動がない。
// 直したら test/ へ移す。
import { describe, expect, it } from "vitest";
import { split } from "../../src/autoscaler";
import { Db } from "../../src/client/db";
import { keyString } from "../../src/keys";
import { ownerOf, regionsOf } from "../../src/routing";
import { quiescentProblems } from "../invariants";
import { SimCluster } from "../sim";

type Shape = "a read by key" | "a whole-table read" | "a BEGIN IMMEDIATE write" | "an autocommit write";
const SHAPES: Shape[] = ["a read by key", "a whole-table read", "a BEGIN IMMEDIATE write", "an autocommit write"];
interface Opts {
  shape: Shape;
  /** 範囲を動かすか (既定は動かす)。 */
  moves?: boolean;
  /** W が、s0 で prepare した後に中止する。 */
  aborted?: boolean;
  /** s2 から s0 への ack が、anchor の答えの後、何 ms 遅れて届くか。 */
  ackMs?: number;
  /** s2 から s0 への最初の ack が届かない (s2 は、alarm (5 秒後) で、残りを続ける)。 */
  loseAck?: boolean;
  /** W の確定の時刻 c 以上、z を渡した時刻 m 未満で読む取引を、移動の前に始める (進めない読み取り時刻。w を後で書き換える)。 */
  snapshot?: boolean;
}
const latch = () => {
  let resolve!: () => void;
  const promise = new Promise<void>((r) => (resolve = r));
  return { promise, resolve };
};

async function run(o: Opts) {
  const c = new SimCluster({ shards: 2 });
  await new Db(c).ddl("CREATE TABLE items(id INTEGER PRIMARY KEY, n INTEGER NOT NULL)");
  const { routing } = await c.catalog();
  const [range] = regionsOf(routing, "s0");
  const on = (shard: string, skip = 0) => {
    for (let i = 1; ; i++) if (ownerOf(routing, keyString([BigInt(i)])) === shard && skip-- === 0) return i;
  };
  const [z, y, w] = [on("s0"), on("s1"), on("s1", 1)];
  await new Db(c).query("INSERT INTO items VALUES (?, 1), (?, 1), (?, 1)", [z, y, w]);
  await c.settle();

  const [asked, phase2, ack] = [latch(), latch(), latch()];
  let askSent = false;
  let lost = 0;
  c.net.gate = (m) => {
    if (m.from === "s1" && m.to === "s0" && (m.method === "finalize" || m.method === "abort")) return phase2.promise;
    if (m.from === "s0" && m.to === "s1" && m.method === "queryTxn") return (askSent = true), asked.promise;
    if (m.from === "s2" && m.to === "s0" && m.method === "ack") return ack.promise;
    return undefined;
  };
  c.net.drop = (m) => Boolean(o.loseAck) && m.method === "ack" && lost++ === 0;

  // 1. W。w (s1 の行) を読むので、s1 が anchor になる。中止させるときは、別の接続が w を書く。
  const tx = await new Db(c, { retries: 0 }).begin();
  await tx.query("SELECT n FROM items WHERE id = ?", [w]);
  await tx.query("UPDATE items SET n = 5 WHERE id = ?", [z]);
  await tx.query("UPDATE items SET n = 5 WHERE id = ?", [y]);
  if (o.aborted) await new Db(c).query("UPDATE items SET n = 7 WHERE id = ?", [w]);
  const commit = await tx.commit().then(() => "committed", (e: Error) => e.message.replace(/:.*/s, ""));
  const intents = (id: string) => c.backends.get(id)?.exec("SELECT txn FROM __intents").length ?? 0;
  const prepared = intents("s0");
  // s1 (anchor) の時計は c を見ているので、ここで始める取引の読み取り時刻は c 以上である。
  const snap = o.snapshot ? await new Db(c, { retries: 0 }).begin() : null;
  await snap?.query("SELECT n FROM items WHERE id = ?", [w]);
  if (snap) await new Db(c).query("UPDATE items SET n = 8 WHERE id = ?", [w]);

  // 2. 利用者の文。s0 が W を anchor に尋ねるまで待つ。
  const statement = async (): Promise<unknown> => {
    const db = new Db(c);
    switch (o.shape) {
      case "a read by key": return (await db.query("SELECT n FROM items WHERE id = ?", [z])).rows;
      case "a whole-table read": return (await db.query("SELECT count(*) AS k, max(id = ? AND n = 5) AS five FROM items", [z])).rows;
      case "a BEGIN IMMEDIATE write":
        await db.query("BEGIN IMMEDIATE");
        await db.query("UPDATE items SET n = n + 10 WHERE id = ?", [z]);
        await db.query("COMMIT");
        return "ok";
      case "an autocommit write": return (await db.query("UPDATE items SET n = n + 10 WHERE id = ? RETURNING n", [z])).rows;
    }
  };
  const answer = statement().then((x) => x, (e: Error) => e.message.replace(/transaction \S+/, "transaction W"));
  for (let i = 0; i < 200 && !askSent; i++) await c.sleep(1);

  // 3. 範囲が動き、s2 が受け取って、ack を送る。
  let moved: Promise<unknown> | undefined;
  if (o.moves !== false) {
    moved = split(c, "s0", "s2", { range: range! }).then(() => "ok", (e: Error) => e.message);
    for (let i = 0; i < 400 && !c.net.log.some((m) => m.from === "s2" && m.method === "ack"); i++) await c.sleep(1);
    expect(intents("s2")).toBe(1); // intent は s2 へ運ばれた
  }
  // 4、5. anchor の答えが s0 に届く。ack は、その後で届く。
  asked.resolve();
  if (o.ackMs) await c.sleep(o.ackMs);
  const row = (id: string) => c.backends.get(id)?.exec("SELECT n FROM items WHERE id = ?", z).map((r) => Number(r.n));
  const atAck = { copyOnS0: intents("s0"), rowOnS0: row("s0"), intentOnS2: intents("s2"), rowOnS2: row("s2") };
  ack.resolve();
  const out = await answer;
  // 読み取り時刻を進められない取引が、渡した先で z を読む (渡した側に、渡した行を尋ねる。不変条件 B)。
  const snapshotRead = snap ? (await snap.query("SELECT n FROM items WHERE id = ?", [z])).rows : null;

  // 後始末。遅れた phase 2 も届け、移動を閉じる。
  phase2.resolve();
  await moved;
  for (let i = 0; i < 400 && (await c.moves()).length > 0; i++) await c.sleep(50);
  await c.settle();
  const final = Number((await new Db(c).query("SELECT n FROM items WHERE id = ?", [z])).rows[0]!.n);
  return { setup: { commit, prepared, askSent }, out, atAck, snapshotRead, final, problems: await quiescentProblems(c) };
}

/** 文の正しい答えと、文の後の z の値。SQLite で、W の後に文を 1 つ実行したもの。 */
const expected = (shape: Shape, aborted = false) => {
  const n = aborted ? 1 : 5;
  switch (shape) {
    case "a read by key": return { out: [{ n }], final: n };
    case "a whole-table read": return { out: [{ k: 3, five: aborted ? 0 : 1 }], final: n };
    case "a BEGIN IMMEDIATE write": return { out: "ok", final: n + 10 };
    case "an autocommit write": return { out: [{ n: n + 10 }], final: n + 10 };
  }
};
const SETUP = { commit: "committed", prepared: 1, askSent: true };
const ABORTED = { commit: "conflict", prepared: 1, askSent: true };

describe("a statement that is settling another transaction's write on a shard while that row moves away", () => {
  for (const shape of SHAPES) {
    it(`${shape} is answered when the move's ack arrives a second later`, async () => {
      expect(await run({ shape, ackMs: 1000 })).toMatchObject({ setup: SETUP, ...expected(shape), problems: [] });
    });
    it(`${shape} is answered when that other transaction was aborted`, async () => {
      expect(await run({ shape, ackMs: 1000, aborted: true })).toMatchObject({ setup: ABORTED, ...expected(shape, true), problems: [] });
    });
  }
  // ack の遅れは、網の遅れでなくてもよい。1 通失われれば、子の次の ack は 5 秒後 (alarm) である。
  for (const shape of SHAPES.filter((s) => s !== "a whole-table read")) {
    it(`${shape} is answered when the move's first ack is lost`, async () => {
      expect(await run({ shape, loseAck: true })).toMatchObject({ setup: SETUP, ...expected(shape), problems: [] });
    });
  }
});

describe("controls: the same statements", () => {
  for (const shape of SHAPES) {
    it(`${shape} is answered when the range does not move`, async () => {
      expect(await run({ shape, moves: false })).toMatchObject({ setup: SETUP, ...expected(shape), problems: [] });
    });
    it(`${shape} is answered when the move's ack arrives at once`, async () => {
      expect(await run({ shape })).toMatchObject({ setup: SETUP, ...expected(shape), problems: [] });
    });
    it(`${shape} is answered when the move's ack arrives after 300 ms`, async () => {
      expect(await run({ shape, ackMs: 300 })).toMatchObject({ setup: SETUP, ...expected(shape), problems: [] });
    });
  }
});

// 書き込みが失われていないこと。文の失敗に依らず、ack が届く前に、s2 は W を適用し終えていて、s0 に残るのは写しだけである。ack の後には
// 写しも消え、最後の読みも後始末も正しい。
describe("controls: the committed write itself", () => {
  for (const aborted of [false, true]) {
    it(`is settled on the new owner before the ack (${aborted ? "aborted" : "committed"}); only a copy is left on the old owner until then`, async () => {
      const r = await run({ shape: "a read by key", ackMs: 1000, aborted, snapshot: true });
      expect(r.setup).toEqual(aborted ? ABORTED : SETUP);
      expect(r.atAck).toEqual({ copyOnS0: 1, rowOnS0: [1], intentOnS2: 0, rowOnS2: [aborted ? 1 : 5] });
      expect(r.snapshotRead).toEqual([{ n: aborted ? 1 : 5 }]);
      expect({ final: r.final, problems: r.problems }).toEqual({ final: aborted ? 1 : 5, problems: [] });
    });
  }
});
