// 生成器 26: 確定した書き込みが失われる欠陥の乱択検査 (モデル M3、M5b、M5c、M9、M10)。
//
// 目的:
//   確定したと利用者に答えた書き込みが、後の読みや最後の全表読みから消える欠陥のスイッチを、
//   内部の表 (__intents や __txn) ではなく、利用者に見える結果 (文の成否、点読み、最後の全表読み、
//   確定した取引だけの直列再生との一致) だけで見つける。
//
// 乱択の空間に入れる interleaving (5 つの形。seed % 5 で形を決め、シャード数・anchor の選択・
// 対象の行と初期値と増分・時計のずれ (0..20 ms)・網の jitter・手の間の待ち・BEGIN と BEGIN IMMEDIATE・
// 保持時間 txnRetainMs・移動中の応答止めと受信後の切替・戻る途中の再起動の有無・鎖移動の有無を seed から振る):
//   1. unsyncedAnchor       (phase2BeforeSync / m3_red):
//      anchor で未 sync の書き込みが再起動で消える模擬 (c.loseUnsynced) を有効にし、3 シャードの 2PC で
//      片方の参加者への finalize を落として、もう片方の finalize の応答時に anchor を再起動する。
//   2. gcUndone             (gcUndone / m10_red_gc_undone):
//      2PC で参加者への finalize を落としたまま仮想時刻を txnRetainMs 超まで進め、anchor への別行の書き込みで
//      変更ログの新世代と GC を起こした後、網を戻して利用者が読む。
//   3. woundPrepared        (woundPrepared / m9_red_wound_prepared):
//      古い取引 O が先に開始して行ロックを取り、若い 2PC 取引 W が X と Y を更新して確定を始める。
//      X のシャードの prepare 応答を WOUND_DELAY_MS (200 ms) 超止めた間に O が X を更新・確定する。
//   4. moveDuringFinalize   (applyAfterMoved / m5b_red_p2, m5b_red_p2_window):
//      2PC 確定後に親への finalize を止め、X の範囲を子へ動かす。pull 応答が飛行中のまま finalize を放す形と、
//      子が受け取った後に finalize を放す形、およびその後の鎖移動を混ぜ、txnRetainMs 経過と anchor の GC の後に読む。
//   5. returnDuringFinalize (unmarkOnReturn / m5c_red_clear_at_start):
//      2PC 確定後に親への finalize を止め、X の範囲を s0 -> s2 (一部は s2 -> s3 を中継) へ動かした後、
//      s0 へ戻る移動の listGroups を止めて s0 が受け取り始めただけ (__incoming.done = 0) の状態で
//      (半分は s0 を再起動して) finalize を放す。txnRetainMs 経過と anchor の GC の後に移動を閉じて利用者が読む。
//
// 乱択の空間から外した interleaving と理由:
//   - 同一取引が書いた 2 つの範囲を循環配置 (s0 -> s3, s1 -> s0, s3 -> s1) で動かす形:
//     未解決の問題 79 (test/open/forwarded-phase2-cycles.test.ts: phase 2 転送の無限ループ) に当たるため、
//     移動させる範囲は 1 つのシャード (s0) の系統に限定している。
//   - 渡した側 (s0) で読みの決着 (settleStep) が進行中に移動の ack を 426 ms 超遅らせる形:
//     未解決の問題 78 (test/open/settle-on-handed-intent.test.ts: stuck: エラー) に当たるため、
//     移動の ack は止めず、利用者の読みは移動完了後に行う。
//   - unsyncedAnchor で c.loseUnsynced(anchor) 有効後に anchor へ単シャード書き込みを行い再起動する形:
//     SimBackend.holdUnsynced() は明示的な sync() だけを確定させる模擬であり、本番 DO の RPC ごとの
//     output gate を模擬しないため、anchor への別書き込みは行わない。
//   - 単一スイッチでは到達不能な 3 つ (unchangedIgnoresIntents、guardFromCommitTs、noWriteSetLimit) と、
//     既存生成器が HEAD で既に検出する 3 つ (dropWithoutGuard: 生成器 6、commitWithoutAcks: 生成器 9、
//     commitAfterAbort: 生成器 13) は、この生成器の空間に入れていない。
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { keyString } from "../src/keys";
import { ownerOf, regionsOf, SUBSLOTS, tokenOf } from "../src/routing";
import type { Faults } from "../src/types";
import { prng, SimCluster, type Rpc } from "./sim";

export const LOST_SHAPES = [
  "unsyncedAnchor",
  "gcUndone",
  "woundPrepared",
  "moveDuringFinalize",
  "returnDuringFinalize",
] as const;
export type LostShape = (typeof LOST_SHAPES)[number];
export const lostShapeOf = (seed: number): LostShape => LOST_SHAPES[seed % LOST_SHAPES.length]!;

export interface TxOutcome {
  name: string;
  ops: { id: number; delta: number }[];
  status: "committed" | "conflict" | "error";
  error?: string;
}

export interface LostWriteRun {
  seed: number;
  shape: LostShape;
  variant: string;
  txns: TxOutcome[];
  findings: string[];
  fingerprint: string;
}

const ROWS = 36;
const key = (id: number) => keyString([BigInt(id)]);
const token = (id: number) => tokenOf(key(id), key(id));

function classifyError(e: unknown): { status: "conflict" | "error"; error: string } {
  const msg = e instanceof Error ? e.message : String(e);
  if (/^conflict:|SQLITE_BUSY/i.test(msg)) return { status: "conflict", error: msg };
  return { status: "error", error: msg };
}

/** 条件に合う要求 (gate) か応答 (reply) を放すまで止める。重ねて掛けられる。 */
function holds(c: SimCluster) {
  const gates: ((m: Rpc) => Promise<void> | undefined)[] = [];
  const replies: ((m: Rpc) => Promise<void> | undefined)[] = [];
  c.net.gate = (m) => {
    for (const g of gates) {
      const p = g(m);
      if (p) return p;
    }
    return undefined;
  };
  c.net.reply = (m) => {
    for (const g of replies) {
      const p = g(m);
      if (p) return p;
    }
    return undefined;
  };
  const hold = (list: typeof gates, pred: (m: Rpc) => boolean, once = false) => {
    let release!: () => void;
    const held = new Promise<void>((r) => (release = r));
    const h = {
      caught: false,
      open: false,
      release: () => {
        h.open = true;
        release();
      },
    };
    list.push((m) => {
      if (h.open || (once && h.caught) || !pred(m)) return undefined;
      h.caught = true;
      return held;
    });
    return h;
  };
  return {
    gate: (pred: (m: Rpc) => boolean, once = false) => hold(gates, pred, once),
    reply: (pred: (m: Rpc) => boolean, once = false) => hold(replies, pred, once),
    onReply: (fn: (m: Rpc) => void) => {
      replies.push((m) => {
        fn(m);
        return undefined;
      });
    },
    clear: () => {
      gates.length = 0;
      replies.length = 0;
    },
  };
}

/** 確定した取引だけを初期状態に直列適用し、点読みと最終全表読みと照合する (利用者に見える結果のみ。例外の許容なし)。 */
async function checkSerialReplay(
  c: SimCluster,
  initial: Map<number, number>,
  txns: TxOutcome[],
  focusIds: number[],
): Promise<string[]> {
  const findings: string[] = [];
  const expected = new Map(initial);

  for (const t of txns) {
    if (t.status !== "committed") {
      findings.push(`${t.name}: expected committed, got ${t.status}: ${t.error}`);
    } else {
      for (const op of t.ops) {
        expected.set(op.id, (expected.get(op.id) ?? 0) + op.delta);
      }
    }
  }

  // 1. 注目行を 1 行ずつ利用者の SELECT で読む (intent 決着を踏み、点読みでの欠損も検出する)。
  const reader = new Db(c);
  for (const id of focusIds) {
    try {
      const res = await reader.query("SELECT v FROM a WHERE id = ?", [id]);
      const got = res.rows.length === 1 ? Number(res.rows[0]!.v) : null;
      const want = expected.get(id) ?? null;
      if (got !== want) {
        findings.push(`point read id=${id}: got ${got}, expected ${want} (serial replay of committed txns)`);
      }
    } catch (e) {
      findings.push(`point read id=${id} failed: ${e instanceof Error ? e.message : String(e)}`);
    }
  }

  // 2. 全表読みで最終状態と直列再生の全行を照合する。
  try {
    const res = await new Db(c).query("SELECT id, v FROM a ORDER BY id");
    const got = new Map<number, number>();
    for (const r of res.rows) got.set(Number(r.id), Number(r.v));
    for (const id of new Set([...expected.keys(), ...got.keys()])) {
      if (got.get(id) !== expected.get(id)) {
        findings.push(`final row id=${id}: got ${got.get(id) ?? "missing"}, expected ${expected.get(id) ?? "missing"}`);
      }
    }
  } catch (e) {
    findings.push(`final scan failed: ${e instanceof Error ? e.message : String(e)}`);
  }

  return findings;
}

export async function runLostWrite(seed: number, faults?: Faults): Promise<LostWriteRun> {
  const shape = lostShapeOf(seed);
  const rnd = prng(seed * 2654435761 + 17);
  const pick = <T>(list: readonly T[]): T => list[Math.floor(rnd() * list.length)]!;
  const skew = new Map<string, number>();

  const shards = shape === "unsyncedAnchor" ? 3 : shape === "gcUndone" || shape === "woundPrepared" ? (rnd() < 0.5 ? 2 : 3) : 2;
  const txnRetainMs = 1400 + Math.floor(rnd() * 900); // 1400..2299 ms (< MOVE_ALARM_MS=5000)
  const c = new SimCluster({
    shards,
    seed,
    ...(faults ? { faults } : {}),
    txnRetainMs,
    logGenMs: 200,
    logRetainMs: 60_000,
    skewMs: (id) => {
      if (!skew.has(id)) skew.set(id, Math.floor(rnd() * 20));
      return skew.get(id)!;
    },
  });
  c.net.jitter = () => (rnd() < 0.5 ? 0 : rnd() * 2);

  const admin = new Db(c);
  await admin.ddl("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  const initial = new Map<number, number>();
  const seedRows: string[] = [];
  for (let i = 1; i <= ROWS; i++) {
    const v = 10 + Math.floor(rnd() * 90);
    initial.set(i, v);
    seedRows.push(`(${i}, ${v})`);
  }
  await admin.query(`INSERT INTO a VALUES ${seedRows.join(", ")}`);
  await c.settle();

  const { routing } = await c.catalog();
  const rowsOn = (shard: string) =>
    Array.from({ length: ROWS }, (_v, i) => i + 1)
      .filter((id) => ownerOf(routing, key(id)) === shard)
      .sort((a, b) => token(a) - token(b));
  const distinct = (list: number[], n: number): number[] => {
    const pool = [...list];
    const out: number[] = [];
    for (let i = 0; i < n && pool.length > 0; i++) {
      const idx = Math.floor(rnd() * pool.length);
      out.push(pool.splice(idx, 1)[0]!);
    }
    return out;
  };
  const until = async (what: string, seen: () => boolean, limit = 600) => {
    for (let k = 0; k < limit && !seen(); k++) await c.sleep(1);
    if (!seen()) throw new Error(`generator 26, seed ${seed} (${shape}): ${what} never happened`);
  };

  const h = holds(c);
  const txns: TxOutcome[] = [];
  const focusIds: number[] = [];
  let variant = "";

  const runUpdateTx = async (
    name: string,
    db: Db,
    mode: "BEGIN" | "BEGIN IMMEDIATE",
    reads: number[],
    writes: { id: number; delta: number }[],
  ): Promise<TxOutcome> => {
    try {
      await db.query(mode);
      for (const id of reads) await db.query("SELECT v FROM a WHERE id = ?", [id]);
      for (const w of writes) await db.query("UPDATE a SET v = v + ? WHERE id = ?", [w.delta, w.id]);
      await db.query("COMMIT");
      const out: TxOutcome = { name, ops: writes, status: "committed" };
      txns.push(out);
      return out;
    } catch (e) {
      await db.query("ROLLBACK").catch(() => undefined);
      const out: TxOutcome = { name, ops: writes, ...classifyError(e) };
      txns.push(out);
      return out;
    }
  };

  if (shape === "unsyncedAnchor") {
    // 3 シャードのうちランダムな 1 つを anchor (読むだけの参加者) とし、残り 2 つに書く 2PC を行う。
    const order = ["s0", "s1", "s2"].sort(() => rnd() - 0.5);
    const [anchor, fastP, slowP] = order as [string, string, string];
    const [R1, R2] = distinct(rowsOn(anchor), 2);
    const [X] = distinct(rowsOn(fastP), 1);
    const [Y] = distinct(rowsOn(slowP), 1);
    const dX = 100 + Math.floor(rnd() * 900);
    const dY = 100 + Math.floor(rnd() * 900);
    const mode = rnd() < 0.5 ? "BEGIN" : "BEGIN IMMEDIATE";
    variant = `anchor=${anchor} fast=${fastP} slow=${slowP} ${mode}`;
    focusIds.push(X!, Y!);

    c.loseUnsynced(anchor);
    c.net.drop = (m) => m.method === "finalize" && m.to === slowP;
    let restarted = false;
    h.onReply((m) => {
      if (m.method === "finalize" && m.to === fastP && !restarted) {
        restarted = true;
        c.restart(anchor);
      }
    });

    await runUpdateTx("W", new Db(c, { retries: 0 }), mode, [R1!, R2!], [
      { id: X!, delta: dX },
      { id: Y!, delta: dY },
    ]);
    await until("anchor restart after fast participant finalize", () => restarted);
    await c.sleep(5);
    c.net.drop = () => false;
    h.clear();
  } else if (shape === "gcUndone") {
    // anchor に 2 つ以上の非保護読みを置いて anchor を固定し、参加者への finalize を落として txnRetainMs を越えさせる。
    const shardList = Array.from({ length: shards }, (_v, i) => `s${i}`).sort(() => rnd() - 0.5);
    const anchor = shardList[0]!;
    const slowP = shardList[1]!;
    const anchorRows = distinct(rowsOn(anchor), 4);
    const [R1, R2, X, Z] = anchorRows as [number, number, number, number];
    const [Y] = distinct(rowsOn(slowP), 1);
    const dX = 100 + Math.floor(rnd() * 900);
    const dY = 100 + Math.floor(rnd() * 900);
    const dZ = 1 + Math.floor(rnd() * 50);
    const mode = rnd() < 0.5 ? "BEGIN" : "BEGIN IMMEDIATE";
    variant = `shards=${shards} anchor=${anchor} slow=${slowP} retain=${txnRetainMs} ${mode}`;
    focusIds.push(X, Y!, Z);

    c.net.drop = (m) => m.method === "finalize" && m.to === slowP;
    await runUpdateTx("W", new Db(c, { retries: 0 }), mode, [R1, R2], [
      { id: X, delta: dX },
      { id: Y!, delta: dY },
    ]);
    await c.sleep(10);
    // 保持時間 txnRetainMs を超えて時計を進め、anchor への別書き込みで新世代を作り GC を走らせる。
    c.time += txnRetainMs + 200 + Math.floor(rnd() * 600);
    await runUpdateTx("GC_trigger", new Db(c), "BEGIN", [], [{ id: Z, delta: dZ }]);
    c.net.drop = () => false;
  } else if (shape === "woundPrepared") {
    // 古い取引 O が先にロック開始時刻を取り、若い 2PC 取引 W の prepare 応答を 200 ms 超止めている間に O が X を書く。
    const shardList = Array.from({ length: shards }, (_v, i) => `s${i}`).sort(() => rnd() - 0.5);
    const pShard = shardList[0]!;
    const aShard = shardList[1]!;
    const [X, U] = distinct(rowsOn(pShard), 2);
    const [R1, R2, Y] = distinct(rowsOn(aShard), 3);
    const dX = 10 + Math.floor(rnd() * 90);
    const dY = 10 + Math.floor(rnd() * 90);
    const dO = 1000 + Math.floor(rnd() * 900);
    const holdMs = 260 + Math.floor(rnd() * 340); // > WOUND_DELAY_MS (200 ms)
    const wMode = rnd() < 0.5 ? "BEGIN" : "BEGIN IMMEDIATE";
    variant = `shards=${shards} p=${pShard} a=${aShard} hold=${holdMs}ms ${wMode}`;
    focusIds.push(X!, Y!, U!);

    // 1. 古い取引 O を先に開始し、無関係な行 U をロックして lockOwner.start を確定させる。
    const dbO = new Db(c, { retries: 0 });
    await dbO.query("BEGIN IMMEDIATE");
    await dbO.query("SELECT v FROM a WHERE id = ?", [U!]);
    // 時計のずれ (最大 20 ms) を超えて進め、W の prepare_ts が確実に O より新しくなるようにする。
    await c.sleep(50 + Math.floor(rnd() * 80));

    // 2. 若い 2PC 取引 W。pShard の prepare 応答を止めて、intent だけ置かれて c が未定の窓を作る。
    const dbW = new Db(c, { retries: 0 });
    await dbW.query(wMode);
    await dbW.query("SELECT v FROM a WHERE id = ?", [R1!]);
    await dbW.query("SELECT v FROM a WHERE id = ?", [R2!]);
    await dbW.query("UPDATE a SET v = v + ? WHERE id = ?", [dX, X!]);
    await dbW.query("UPDATE a SET v = v + ? WHERE id = ?", [dY, Y!]);

    const prepReply = h.reply((m) => m.method === "prepare" && m.to === pShard, true);
    const wCommit = dbW.query("COMMIT").then(
      () => ({ name: "W", ops: [{ id: X!, delta: dX }, { id: Y!, delta: dY }], status: "committed" as const }),
      async (e) => {
        await dbW.query("ROLLBACK").catch(() => undefined);
        return { name: "W", ops: [{ id: X!, delta: dX }, { id: Y!, delta: dY }], ...classifyError(e) };
      },
    );
    await until("prepare reply from participant", () => prepReply.caught);

    // 3. O が X を更新しに行く。WOUND_DELAY_MS を超えるまで prepare 応答を止めたまま待つ。
    const oRun = (async (): Promise<TxOutcome> => {
      try {
        await dbO.query("UPDATE a SET v = v + ? WHERE id = ?", [dO, X!]);
        await dbO.query("COMMIT");
        return { name: "O", ops: [{ id: X!, delta: dO }], status: "committed" };
      } catch (e) {
        await dbO.query("ROLLBACK").catch(() => undefined);
        return { name: "O", ops: [{ id: X!, delta: dO }], ...classifyError(e) };
      }
    })();

    await c.sleep(holdMs);
    prepReply.release();
    const [wOut, oOut] = await Promise.all([wCommit, oRun]);
    txns.push(wOut, oOut);
    h.clear();
    await c.settle();
  } else if (shape === "moveDuringFinalize") {
    // s0 の範囲を s2 へ動かす間に、s1 (anchor) から s0 への finalize を届ける。
    const region = regionsOf(routing, "s0")[0]!;
    const s0Rows = rowsOn("s0");
    const X = pick(s0Rows);
    const range = { start: Math.floor(token(X) / SUBSLOTS) * SUBSLOTS, end: region.end };
    const [R1, R2, Y, Z] = distinct(rowsOn("s1"), 4);
    const dX = 100 + Math.floor(rnd() * 900);
    const dY = 100 + Math.floor(rnd() * 900);
    const dZ = 1 + Math.floor(rnd() * 50);
    const pullInFlight = rnd() < 0.5;
    const chain = rnd() < 0.4;
    const mode = rnd() < 0.5 ? "BEGIN" : "BEGIN IMMEDIATE";
    variant = `${pullInFlight ? "pullInFlight" : "afterReceive"}${chain ? "+chain" : ""} retain=${txnRetainMs} ${mode}`;
    focusIds.push(X, Y!, Z!);

    const finGate = h.gate((m) => m.method === "finalize" && m.to === "s0");
    await runUpdateTx("W", new Db(c, { retries: 0 }), mode, [R1!, R2!], [
      { id: X, delta: dX },
      { id: Y!, delta: dY },
    ]);
    await until("finalize to s0 held", () => finGate.caught);

    if (pullInFlight) {
      // pull の最初の応答が飛行中に finalize を s0 へ届ける (m5b_red_p2_window)。
      const pullReply = h.reply((m) => m.method === "pull" && m.from === "s2" && m.to === "s0", true);
      const moving = split(c, "s0", "s2", { range });
      await until("pull reply held", () => pullReply.caught);
      finGate.release();
      await c.sleep(30 + Math.floor(rnd() * 50));
      pullReply.release();
      await moving;
    } else {
      // 子が受け取って移動が終わった後に finalize を s0 へ届ける (m5b_red_p2)。
      await split(c, "s0", "s2", { range });
      if (chain) await split(c, "s2", "s3", { range });
      finGate.release();
      await c.sleep(40);
    }
    for (let i = 0; i < 400 && (await c.moves()).length > 0; i++) await c.sleep(20);
    h.clear();

    // 保持時間を超えて anchor (s1) の GC を走らせ、done = 1 の記録を消させる。
    // 正しいコードでは s2 (または s3) が既に適用済みなので失われない。
    // applyAfterMoved では s0 が適用した振りをして s1 が done = 1 にしたため、GC 後の読みで子の intent が捨てられる。
    c.time += txnRetainMs + 300 + Math.floor(rnd() * 400);
    await runUpdateTx("GC_trigger", new Db(c), "BEGIN", [], [{ id: Z!, delta: dZ }]);
  } else {
    // returnDuringFinalize (unmarkOnReturn / m5c_red_clear_at_start):
    // s0 の区間全体を s2 へ動かして s0 を空にした後 (Meta の child-owns を満たすため)、s0 へ戻る移動の
    // listGroups を止めて、s0 が受け取り始めただけのときに finalize を放す。
    const region = regionsOf(routing, "s0")[0]!;
    const X = pick(rowsOn("s0"));
    const range = region;
    const [R1, R2, Y, Z] = distinct(rowsOn("s1"), 4);
    const dX = 100 + Math.floor(rnd() * 900);
    const dY = 100 + Math.floor(rnd() * 900);
    const dZ = 1 + Math.floor(rnd() * 50);
    const restartS0 = rnd() < 0.5;
    const hop = rnd() < 0.3;
    const mode = rnd() < 0.5 ? "BEGIN" : "BEGIN IMMEDIATE";
    variant = `${restartS0 ? "restart" : "noRestart"}${hop ? "+hop" : ""} retain=${txnRetainMs} ${mode}`;
    focusIds.push(X, Y!, Z!);

    const finGate = h.gate((m) => m.method === "finalize" && m.to === "s0");
    await runUpdateTx("W", new Db(c, { retries: 0 }), mode, [R1!, R2!], [
      { id: X, delta: dX },
      { id: Y!, delta: dY },
    ]);
    await until("finalize to s0 held", () => finGate.caught);

    // 移動 1: s0 の区間全体 (X とその intent) が s2 へ動く (hop のときは s3 へも継ぐ)。
    await split(c, "s0", "s2", { range });
    let holder = "s2";
    if (hop) {
      await split(c, "s2", "s3", { range });
      holder = "s3";
    }

    // 移動 2: holder -> s0 へ戻る。s0 の listGroups を止め、move-start 適用直後 (done = 0) の窓を作る。
    const listGate = h.gate((m) => m.method === "listGroups" && m.from === "s0");
    const back = split(c, holder, "s0", { range }).then(() => "ok", (e: Error) => e.message);
    await until("s0 started receiving move 2", () => listGate.caught);
    if (restartS0) c.restart("s0");

    let finAnswered = false;
    h.onReply((m) => {
      if (m.method === "finalize" && m.to === "s0" && m.from === "s1") finAnswered = true;
    });
    finGate.release();
    await until("s0 replied to finalize", () => finAnswered);
    await c.sleep(20);

    if (restartS0) {
      // s0 の再起動後は move alarm (5000 ms) が移動 2 を進めて redrive も走らせる。
      // その前に anchor (s1) の保持時間を超えて GC を走らせ、done = 1 になった記録を消させる。
      c.time += txnRetainMs + 300;
      await runUpdateTx("GC_trigger", new Db(c), "BEGIN", [], [{ id: Z!, delta: dZ }]);
      listGate.release();
      await back;
      for (let i = 0; i < 400 && (await c.moves()).length > 0; i++) await c.sleep(50);
    } else {
      listGate.release();
      const res = await back;
      if (res !== "ok") throw new Error(`generator 26, seed ${seed} (${shape}): return split failed: ${res}`);
      for (let i = 0; i < 400 && (await c.moves()).length > 0; i++) await c.sleep(20);
      c.time += txnRetainMs + 300;
      await runUpdateTx("GC_trigger", new Db(c), "BEGIN", [], [{ id: Z!, delta: dZ }]);
    }
    h.clear();
  }

  const findings = await checkSerialReplay(c, initial, txns, focusIds);
  const fingerprint = [
    shape,
    variant,
    txns.map((t) => `${t.name}:${t.status}`).join(","),
    c.net.log.map((m) => `${m.from}>${m.to}:${String(m.method)}`).join(";"),
  ].join("|");
  return { seed, shape, variant, txns, findings, fingerprint };
}
