// 生成器 10 (docs/design-refresh-across-move.md の「Worker 側の残り (2026-11-17)」の「まだない生成器」)。確定のやり直しと、遅れた abort。
// (test/history.ts の LateMoves は、移動のメッセージを遅らせる別の生成器である。名前は LateAborts とした。)
//
// 2PC の確定の参加者の 1 つが、範囲の移動で断ると、anchor は中止を記録して Worker にすぐ答え、ok と答えた参加者の intent を消す
// abort は、後から届く (src/shard/kernel.ts の decideAbort)。Worker は、範囲表を取り替えて、別の 2PC の ID でやり直す (Txn.commit)。
// やり直しの prepare が abort より先に届くと、参加者は、ID の違う自分の intent を、別の取引のものとして断る (`intent on`)。
// 誰もその行を書いていないので、取引は確定しなければならない (M23k と M24d の OWN_ABORTED。シャードの prepare の規則である)。
//
// seed から 1 つの場面を作る。3 つのシャードに 1 行ずつ、取引が書くか読む行を置く。COMMIT の、ある参加者への prepare (その参加者が
// anchor なら、Worker から anchor への commit) を止め、その間に、その参加者の、取引の行を含む範囲を新しいシャードへ動かしてから届ける。
// 参加者は `not owner` で断り、anchor は中止する。anchor から、ok と答えた参加者への abort を、seed で選んだ時間だけ止める (止めないことも
// ある)。動く行は、取引が書いた行か、読んだだけの行である。取引は、Db.begin() の取引 (楽観) か、SQL の BEGIN (悲観) である。
// 新しい持ち主は、受け持ち始めた時刻より前からの確かめを、いまのシャードでは断る (不変条件 B と D)。ここでは、誰もその行を書かないので、
// シャードの欠陥のスイッチ servePastMove で、約束どおりのシャードの答えを真似る (test/rehomed-checks.test.ts と同じ使い方)。
//
// 判定は、取引が確定することと、確定した行 (か、確定しなかった取引の行の元の値) が残ることと、後始末 (intent も、取引の行ロックも残らない)
// である。中止の abort は、悲観の取引の intent の行のロックを与え直すので (M24d の KEEP_LOCKS の (2))、遅れて届いた abort が、終わった取引の
// ロックを与え直していないことも見る (2026-11-18)。
// 失敗の理由は、test/history.ts の ownCause で、その持ち主の規則に分ける。
import { split } from "../src/autoscaler";
import { Db } from "../src/client/db";
import { keyString } from "../src/keys";
import { ownerOf, regionsOf, SUBSLOTS, tokenOf } from "../src/routing";
import type { Faults } from "../src/types";
import type { ShardKernel } from "../src/shard/kernel";
import { ownCause, type OwnCause } from "./history";
import { quiescentProblems } from "./invariants";
import { prng, SimCluster } from "./sim";

export interface LateAbortRun {
  /** 確定したか、失敗の理由の持ち主。 */
  outcome: "committed" | OwnCause;
  message: string;
  /** 確定をやり直したか (Worker が anchor へ送った commit の数が 2 つ以上)。 */
  retried: boolean;
  /** abort を止めたか。 */
  abortHeld: boolean;
  /** やり直しの prepare が、止めた abort より先に、ok と答えた参加者へ届いたか (危険な形)。 */
  retryBeforeAbort: boolean;
  /** 範囲の移動で断られた参加者があったか (場面が成り立ったか)。 */
  refused: boolean;
  wrong: string[];
  shape: string;
}

const key = (id: number) => keyString([BigInt(id)]);
const token = (id: number) => tokenOf(key(id), key(id));
const ROWS = 60;

export async function lateAbort(seed: number, o: { faults?: Faults } = {}): Promise<LateAbortRun> {
  const rnd = prng(seed * 2654435761 + 7);
  const c = new SimCluster({ shards: 3, seed, faults: { servePastMove: true, ...o.faults } });
  const admin = new Db(c);
  await admin.ddl("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await admin.query(`INSERT INTO t VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${i + 1})`).join(", ")}`);
  const { routing } = await c.catalog();
  // 3 つのシャードに 1 行ずつ。
  const byShard = new Map<string, number[]>();
  for (let id = 1; id <= ROWS; id++) byShard.set(ownerOf(routing, key(id)), [...(byShard.get(ownerOf(routing, key(id))) ?? []), id]);
  const rows = ["s0", "s1", "s2"].map((s) => {
    const list = byShard.get(s)!;
    return list[Math.floor(rnd() * list.length)]!;
  });
  const readOnly = rnd() < 0.5 ? rows[2]! : null; // 3 つ目の行を、読むだけにするか
  const moving = rows[Math.floor(rnd() * 3)]!;
  const mode = rnd() < 0.65 ? "object" : "sql";
  const abortDelay = rnd() < 0.25 ? 0 : 50 + Math.floor(rnd() * 350);
  const shape = [`${mode}`, `rows ${rows.join(", ")}${readOnly ? ` (${readOnly} read only)` : ""}`, `row ${moving} moves`, abortDelay ? `abort held ${abortDelay} ms` : "abort not held"];

  // 取引。
  const db = new Db(c, { retries: 0 });
  let tx: Awaited<ReturnType<Db["begin"]>> | null = null;
  const run = async (sql: string, params: bigint[]) => (tx ? tx.query(sql, params) : db.query(sql, params));
  if (mode === "object") tx = await db.begin();
  else await db.query("BEGIN");
  for (const id of rows) {
    if (id === readOnly) await run("SELECT v FROM t WHERE id = ?", [BigInt(id)]);
    else await run("UPDATE t SET v = v + 1 WHERE id = ?", [BigInt(id)]);
  }

  // COMMIT の、動く行の持ち主への prepare (か、その持ち主が anchor なら commit) を止め、その範囲を動かしてから届ける。
  const owner = ownerOf((await c.catalog()).routing, key(moving));
  const region = regionsOf((await c.catalog()).routing, owner).find((r) => token(moving) >= r.start && token(moving) < r.end)!;
  const cut = Math.max(region.start, Math.floor(token(moving) / SUBSLOTS) * SUBSLOTS);
  const range = { start: cut, end: region.end };
  let refused = false;
  let firstId: string | null = null;
  let anchor: string | null = null;
  let commits = 0;
  let abortHeld = false;
  let retryBeforeAbort = false;
  /** 止めている abort の宛先 (abort を、まだ届けていない参加者)。 */
  const pendingAborts = new Set<string>();
  let moved = false;
  c.net.gate = (m) => {
    const req = m.req as { txn?: string; writes?: unknown[]; spans?: unknown[] };
    if (m.from === "client" && m.method === "commit") {
      commits++;
      anchor ??= m.to;
      firstId ??= req.txn ?? null;
    }
    // やり直しの prepare (最初の試みとは別の ID) が、abort をまだ受けていない参加者へ向かう。
    if (m.method === "prepare" && firstId && req.txn !== firstId && pendingAborts.has(m.to)) retryBeforeAbort = true;
    if (!moved && ((m.method === "prepare" && m.to === owner) || (m.from === "client" && m.method === "commit" && m.to === owner))) {
      moved = true;
      return (async () => {
        await split(c, owner, "s3", { range });
      })();
    }
    if (abortDelay > 0 && m.method === "abort" && firstId && req.txn === firstId && m.from !== "client" && m.from !== m.to) {
      abortHeld = true;
      pendingAborts.add(m.to);
      return c.sleep(abortDelay).then(() => void pendingAborts.delete(m.to));
    }
    return undefined;
  };
  let message = "";
  try {
    if (tx) await tx.commit();
    else await db.query("COMMIT");
  } catch (e) {
    message = e instanceof Error ? e.message : String(e);
    if (tx) await tx.unlockAll().catch(() => undefined);
  }
  refused = moved;
  c.net.gate = () => undefined;
  await c.sleep(1_000);
  await c.settle();
  const outcome = message === "" ? "committed" : ownCause(message);
  shape.push(`anchor ${anchor}`, `${commits} commit requests`, outcome);

  const wrong: string[] = [];
  const got = new Map((await new Db(c).query("SELECT id, v FROM t WHERE id IN (?, ?, ?)", rows.map(BigInt))).rows.map((r) => [Number(r.id), Number(r.v)]));
  for (const id of rows) {
    const want = id + (outcome === "committed" && id !== readOnly ? 1 : 0);
    if (got.get(id) !== want) wrong.push(`row ${id} is ${got.get(id) ?? "missing"}, expected ${want} (${outcome})`);
  }
  wrong.push(...(await quiescentProblems(c)));
  for (const id of c.cores.keys()) {
    const k = (c.cores.get(id) as unknown as { k: ShardKernel }).k;
    const left = [...(k as unknown as { locks: Map<string, { txn: string }> }).locks].filter(([key]) => k.liveLock(key));
    if (left.length > 0) wrong.push(`${id}: ${left.length} live row lock(s) remain after the transaction ended, e.g. ${left[0]![0].replace("\0", " ")} of ${left[0]![1].txn}`);
  }
  return { outcome, message, retried: commits > 1, abortHeld, retryBeforeAbort, refused, wrong: wrong.slice(0, 5), shape: shape.join(" | ") };
}
