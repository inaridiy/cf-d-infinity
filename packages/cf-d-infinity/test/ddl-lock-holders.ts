// 主キーで読んでから書く取引と、同じ表の index の DDL と ADD COLUMN を並べる乱択 (test/ddl-concurrent.test.ts の 9)。
//
// 台本は seed から作り、置き場所を知らない (test/placement-oracle.ts と同じ)。同じ台本を、1 シャードと 2 シャード、通常の経路と
// 基準経路 (scans か full) の 4 つの実行で流し、結果を SQLite (WAL、busy_timeout 5 秒) の答えと比べ、4 つの間でも比べる。
//
// 台本
//   表 x(id INTEGER PRIMARY KEY, v, w) に 16 行。v は一意で、書き手は w だけを書く (UNIQUE の index はいつも作れる)。
//   DDL は 1 つ (DDL_KINDS): 一意でない CREATE INDEX、DROP INDEX (シャード内の index と、シャードをまたぐ UNIQUE)、
//   シャードをまたぐ CREATE UNIQUE INDEX (build)、shard key を含む CREATE UNIQUE INDEX (trial)、ADD COLUMN (trial)。
//   取引は 1 つから 3 つで、行は取引ごとに別である (行ロックの取り合いを作らない。答えが 1 つに決まる)。
//     holder  DDL を始める前に、行ロックを取る (BEGIN IMMEDIATE の主キーの読み、か書き込み)。DDL を始めた後に、ときどきもう 1 行
//             (別のシャードのこともある) を書き、COMMIT か ROLLBACK を、5 秒の期限の前 (0.7〜3.8 秒) か後 (5.9〜6.8 秒) に送る。
//             期限の後まで持つ取引は、間に読みを挟み、5 秒より長く黙らない (行ロックは、黙った取引のものだけが切れる)。
//             BEGIN IMMEDIATE の取引の一部は、DDL の前には読むだけで、書くのは DDL の後である (読みがロックを取る)。
//     late    全シャードが DDL の prepare を適用した後に始める (下の「合図」。半分は合図の窓の中、半分は窓が閉じた後)。主キーで読み、
//             書き、COMMIT する。一部は 2.5〜4.5 秒、ロックを持つ。
//     reader  素の BEGIN で、DDL の前に読み、DDL の後 (150〜1500 ms) に書く。半分は 100〜300 ms で COMMIT し、半分 (past) は、間に読みを
//             挟んで、5 秒の期限の後 (5.9〜6.8 秒) まで取引を開けておく。DDL が holder のロックを待っている間に書く reader は、SQLite では
//             DDL の後ろで待つ。その書き込みが通ってロックを持ち続けると、DDL は reader も待ち、SQLITE_BUSY になる。行が、もう prepare を
//             適用したシャードにあれば、reader は禁止で待ち、DDL は通るので、成否が置き場所で決まる (下の D3)。
//   合図: Worker への prepared の答えのうち、範囲表の全シャードがその epoch の prepare を適用した後の最後の答えを、windowMs だけ止め、
//   その間に late の取引を始める。シャードは、表の行ロックがある間は prepare を適用しないので、そのとき x の行ロックはどこにもない。
//   build の DDL では、既存の行を読む要求を slowBuildMs だけ遅らせる (index を作る間の窓。5 秒の待ちの期限を越えることもある)。
//
// SQLite の答え (M24 の asSqlite と holderSurvives。specs/m24_table_epochs.qnt の m24_retry):
//   DDL      DDL を始める前にロックを取った取引 (holder) が、始めてから 5 秒より後まで終わらなければ、5 秒で SQLITE_BUSY (conflict) に
//            なる。そうでなければ確定し、holder の終わりを待つ。失敗するなら busy の類の誤りだけである。late は DDL を待たせも
//            失敗させもしない (SQLite では、late が DDL の書き込みのロックを待つ)。全シャードが prepare を適用した後の遷移を、行ロックを
//            持つ取引が取り消させたら (M24 の WOUND)、その取引のロックは prepare の後に取られたもので、違反である。
//   holder   どの文も COMMIT も断られない (DDL のほうが待つ)。
//   late     BEGIN IMMEDIATE なら、どの文も通る (SQLite の BEGIN IMMEDIATE は DDL を待ってから始まる)。素の BEGIN は、読みが DDL の前の
//            スナップショットなので、DDL が確定すれば書き込みが SQLITE_BUSY になってよい。
//   reader   SQLITE_BUSY になってよい (SQLite でも、DDL の確定の後の書き込みは BUSY_SNAPSHOT になる)。
//   表       確定した取引の書き込みだけが残る。DDL が確定したなら、その変更がある。行イメージの形は test/setup.ts の検査が確かめる。
//   誤り     どの取引の文も、断られるなら busy の類の誤りだけである。
// 4 つの実行の間では、DDL の結果 (ok、busy、ほかの誤り) と、holder と BEGIN IMMEDIATE の late の確定の成否が同じでなければならない。
// 素の BEGIN の取引 (late と reader) は、SQLite でも成否が間合いで決まるので比べない (DDL の前に読んだ取引は、DDL が確定すれば断られ、
// 失敗すれば通る。DDL の確定のすぐ前後に始めた late は、どちらの表定義で計画したかで決まる)。
//
// 不変条件 16 (計画書。モデル specs/m24c_lock_holders.qnt) を、答えのほかに、シャードの状態でも直に確かめる。2026-11-17 までは、3 つとも
// 既知の欠陥の印で、その実行の違反を伏せていた (D1、D2、D3。再現は test/locking-read-on-fenced-table.test.ts、
// test/index-ddl-ignores-row-locks.test.ts、test/ddl-busy-by-writer-during-its-wait.test.ts)。直ったので、どれも違反として数える。
//   lock granted on a fenced table   シャードが、ロックを取る読みに、x が書き込み禁止の間に答えた (D1。ANY_DEP)。
//   ddl committed under a row lock   DDL の commit を Meta が記録したとき、どこかのシャードに x の生きた行ロックがあった (D2。FENCE_COVERS)。
//                                    生成器の DDL は、どれも x の書き込みの epoch を進めるので、x の行ロックを待つ。
//   lock granted during the wait     DDL を始めて 100 ms より後、DDL が終わる前に、x のロックを持たない取引 (要求の lock.holds に x が
//                                    ない) の、ロックを取る要求に、シャードが答えた (D3。CLOSE_WINDOW と ONE_RESTART)。
import { Db } from "../src/client/db";
import { DDL_WAIT_MS } from "../src/meta";
import { fencedBy, fold, type EpochRecord } from "../src/catalog";
import { keyString } from "../src/keys";
import { ownerOf, shardsOf } from "../src/routing";
import type { Reference } from "../src/sql/plan";
import { prng, rawRows } from "./ddl-harness";
import { SimCluster } from "./sim";

export type DdlKind = "create index" | "drop index" | "drop unique index" | "create unique index" | "create local unique index" | "add column";
interface DdlSpec { sql: string; setup: string[]; build: boolean; check: (cat: CatalogLike) => boolean }
interface CatalogLike { indexes: Record<string, unknown>; tables: Record<string, { columns: string[] }> }
export const DDL_KINDS: Record<DdlKind, DdlSpec> = {
  "create index": { sql: "CREATE INDEX xi ON x(w)", setup: [], build: false, check: (c) => "xi" in c.indexes },
  "drop index": { sql: "DROP INDEX xi0", setup: ["CREATE INDEX xi0 ON x(w)"], build: false, check: (c) => !("xi0" in c.indexes) },
  "drop unique index": { sql: "DROP INDEX xu0", setup: ["CREATE UNIQUE INDEX xu0 ON x(v)"], build: false, check: (c) => !("xu0" in c.indexes) },
  "create unique index": { sql: "CREATE UNIQUE INDEX xu ON x(v)", setup: [], build: true, check: (c) => "xu" in c.indexes },
  "create local unique index": { sql: "CREATE UNIQUE INDEX xl ON x(id, w)", setup: [], build: false, check: (c) => "xl" in c.indexes },
  "add column": { sql: "ALTER TABLE x ADD COLUMN y INTEGER NOT NULL DEFAULT 0", setup: [], build: false, check: (c) => c.tables.x!.columns.includes("y") },
};

export interface TxnPlan {
  name: string;
  role: "holder" | "late" | "reader";
  immediate: boolean;
  r1: number;
  r2: number | null;
  /** holder (BEGIN IMMEDIATE だけ): DDL の前には r1 を読むだけで、r1 を書くのは DDL の後 (writeAt) である。 */
  readOnlyBefore: boolean;
  /** holder と reader は DDL を始めた時刻から、late は自分が始めた時刻からの ms。 */
  writeAt: number | null;
  keepAliveAt: number | null;
  endAt: number;
  rollback: boolean;
  /** late: 合図から始めるまでの ms。負なら、合図の窓 (windowMs) が閉じてから、その絶対値の ms の後に始める。 */
  delay: number;
  /** holder (生成器 13 だけ): r2 も DDL の前に書く (行ロックを 2 つ持って DDL を待たせる。2 シャードでは、ときどき別のシャード)。 */
  early2?: boolean;
}

/**
 * 生成器 13 の再起動 (docs/design-refresh-across-move.md の「Worker 側の残り (2026-11-17)」の「まだない生成器」の 13)。DDL を始める
 * 直前に、holder が DDL の前に取った行ロックの、r1 の行のシャードを再起動する (メモリの行ロックが消える。intent と DDL の列の適用は残る)。
 * 再起動は、どの取引の要求も飛んでいない時に起こす (M24d は、COMMIT の prepare が飛んでいる間の再起動と、RPC の喪失を持たない)。
 * otherWrite なら、再起動の後、DDL の前に、別の接続が holder の r1 を書く (ロックの消えた行。M24d の otherWrite と VALIDATE_FIRST)。
 */
export interface RestartPlan {
  holder: string;
  otherWrite: boolean;
}

export interface LockScript {
  seed: number;
  ddl: DdlKind;
  txns: TxnPlan[];
  windowMs: number;
  slowBuildMs: number;
  restart?: RestartPlan;
}

const ROWS = 16;
const int = (r: () => number, lo: number, hi: number) => lo + Math.floor(r() * (hi - lo + 1));

export function lockScript(seed: number): LockScript {
  const r = prng(seed * 4099 + 7);
  const kinds = Object.keys(DDL_KINDS) as DdlKind[];
  const ddl = kinds[seed % kinds.length]!;
  const free = Array.from({ length: ROWS }, (_v, i) => i + 1);
  for (let i = free.length - 1; i > 0; i--) {
    const j = Math.floor(r() * (i + 1));
    [free[i], free[j]] = [free[j]!, free[i]!];
  }
  const take = () => free.pop()!;
  const n = int(r, 1, 3);
  const txns: TxnPlan[] = [];
  for (let i = 0; i < n; i++) {
    const roll = r();
    const role: TxnPlan["role"] = roll < 0.45 ? "holder" : roll < 0.85 ? "late" : "reader";
    const immediate = role !== "reader" && r() < 0.55;
    const base = { name: `${role[0]}${i + 1}`, role, immediate, r1: take(), r2: null as number | null, readOnlyBefore: false, writeAt: null as number | null, keepAliveAt: null as number | null, rollback: r() < 0.15, delay: 0 };
    if (role === "holder") {
      const past = r() < 0.3;
      const readOnlyBefore = immediate && r() < 0.35;
      const second = !readOnlyBefore && r() < 0.6;
      const writeAt = readOnlyBefore || second ? int(r, 200, 900) : null;
      txns.push({
        ...base, readOnlyBefore, r2: second ? take() : null, writeAt,
        keepAliveAt: past ? int(r, 2800, 3500) : null,
        endAt: past ? int(r, 5900, 6800) : int(r, Math.max(700, (writeAt ?? 0) + 300), 3800),
      });
    } else if (role === "late") {
      const long = r() < 0.3;
      const endAt = long ? int(r, 2500, 4500) : int(r, 150, 900);
      // 半分は合図の窓の中で始め、半分は窓の後 (build なら既存の行を読んでいる間、ほかの DDL なら確定の後) に始める。
      const delay = r() < 0.5 ? int(r, 0, 80) : -int(r, 50, 1500);
      txns.push({ ...base, r2: r() < 0.4 ? take() : null, keepAliveAt: long ? Math.floor(endAt / 2) : null, endAt, delay });
    } else {
      const writeAt = int(r, 150, 1500);
      txns.push({ ...base, writeAt, endAt: writeAt + int(r, 100, 300) });
    }
  }
  const slowBuildMs = DDL_KINDS[ddl].build ? [0, int(r, 300, 1500), int(r, 5500, 8000)][int(r, 0, 2)]! : 0;
  const windowMs = int(r, 100, 600);
  // reader の半分は、5 秒の期限の後まで取引を開けておく (D3 の形)。乱数は別の列から引く (前からある台本の、ほかの値を変えない)。
  const r2 = prng(seed * 7919 + 13);
  for (const t of txns) {
    if (t.role !== "reader" || r2() >= 0.5) continue;
    t.keepAliveAt = int(r2, 2800, 3500);
    t.endAt = int(r2, 5900, 6800);
  }
  return { seed, ddl, txns, windowMs, slowBuildMs };
}

/**
 * 生成器 13 の台本。生成器 9 の台本 (lockScript) に、再起動を足す。乱数は別の列から引く (生成器 9 の台本を変えない)。
 *   holder がなければ、最初の取引を holder にする (素の BEGIN か BEGIN IMMEDIATE で r1 を書き、0.7〜3.8 秒で COMMIT する)。
 *   再起動する holder を 1 つ選ぶ。その holder は、6 割で r2 も DDL の前に書く (early2。DDL の後の書き込みは、しない)。2 シャードの
 *   置き場所では、r1 と r2 が別のシャードにあることがある。r1 のシャードが再起動すると、その holder は r2 のロックだけを持ち続け、
 *   COMMIT が、r1 のシャードの書き込み禁止に当たる (未解決の問題 59 の形)。
 *   2 割で、再起動の後に別の接続が r1 を書く (otherWrite)。
 */
export function restartScript(seed: number): LockScript {
  const s = lockScript(seed);
  const r = prng(seed * 6007 + 29);
  const used = new Set(s.txns.flatMap((t) => [t.r1, ...(t.r2 === null ? [] : [t.r2])]));
  const free = Array.from({ length: ROWS }, (_v, i) => i + 1).filter((id) => !used.has(id));
  const take = () => free.splice(Math.floor(r() * free.length), 1)[0]!;
  if (!s.txns.some((t) => t.role === "holder")) {
    const t = s.txns[0]!;
    Object.assign(t, {
      role: "holder", name: `h${t.name.slice(1)}`, immediate: r() < 0.5, readOnlyBefore: false, r2: null, writeAt: null, keepAliveAt: null,
      endAt: int(r, 700, 3800), delay: 0,
    } satisfies Partial<TxnPlan>);
  }
  const holders = s.txns.filter((t) => t.role === "holder");
  const h = holders[Math.floor(r() * holders.length)]!;
  if (!h.readOnlyBefore && r() < 0.6) {
    h.early2 = true;
    h.r2 ??= take();
    h.writeAt = null;
  }
  return { ...s, restart: { holder: h.name, otherWrite: r() < 0.2 } };
}

export type Path = "sim" | Reference;
/**
 * sentAt は文を送った時刻、at は答えを受けた時刻 (どちらも DDL を始めた時刻からの ms)。seq は、送った順の番号である (同じ仮想の時刻の
 * 出来事を並べる。生成器 13 が、再起動の前に送った文と後に送った文を分ける)。
 */
export interface StmtOutcome { sql: string; outcome: string; sentAt: number; at: number; seq?: number }
export interface TxnOutcome { name: string; stmts: StmtOutcome[]; committed: boolean; endSentAt: number | null; endDoneAt: number | null; startedAt: number }
export interface LockRun {
  script: LockScript;
  shards: number;
  path: Path;
  ddl: string;
  /** DDL を始めた時刻からの ms。 */
  ddlMs: number;
  /** DDL の確定を Meta が記録した時刻 (DDL を始めた時刻からの ms)。確定しなければ null。 */
  committedAt: number | null;
  /** 合図 (全シャードが prepare を適用した) の時刻。来なければ null。 */
  signalAt: number | null;
  txns: TxnOutcome[];
  /** 行ごとの w (最後の表)。 */
  w: Record<number, number>;
  schemaApplied: boolean;
  /** 不変条件 16 を、シャードの状態で直に確かめた結果 (ファイルの初め)。 */
  marks: { lockOnFence: boolean; lockAtCommit: boolean };
  /** DDL が進んでいる間に、x のロックを持たない取引のロックを取る要求に、シャードが答えた。 */
  grantsInWait: { shard: string; at: number }[];
  /** 行ロックを持つ取引が DDL を取り消させた回数 (M24 の WOUND)。 */
  wounds: number;
  /** そのうち、合図の epoch (全シャードが prepare を適用した遷移) を取り消させた回数。そのとき x の行ロックはどこにもなかった。 */
  woundsAfterSignal: number;
  /** 取り消させる手の、時刻 (DDL を始めた時刻からの ms) と理由。生成器 13 が、COMMIT の取り消させる手を数える。 */
  woundLog: { at: number; reason: string }[];
  /** 生成器 13: 再起動したシャードと時刻 (DDL を始めた時刻からの ms)。 */
  restarted?: { shard: string; at: number; seq: number };
  /** 生成器 13: 再起動の後に、別の接続が holder の r1 を書いた (RestartPlan.otherWrite)。 */
  otherWrote?: boolean;
  /** DDL の commit が記録されたときに、生きた行ロックのあった行 (marks.lockAtCommit の行)。 */
  lockedAtCommit: number[];
  /** 生成器 13: 行ごとの、DDL の前の範囲表の持ち主。 */
  owners?: Record<number, string>;
}

const BUSY = /^(conflict|read too old|not owner|migrating|upgrading)/;
export const classOf = (outcome: string): "ok" | "busy" | "error" => (outcome === "ok" ? "ok" : BUSY.test(outcome) ? "busy" : "error");

type KernelPeek = {
  snap: { opens: { epoch: number; fence: string[] }[] };
  locks: Map<string, { txn: string }>;
  leases: Map<string, { until: number }>;
  deps: { clock: { now(): number } };
};
const kernelOf = (c: SimCluster, id: string): KernelPeek => (c.cores.get(id) as unknown as { k: KernelPeek }).k;

/** 台本を 1 つの置き場所と経路で流す。 */
export async function runLockScript(s: LockScript, o: { shards: number; path: Path }): Promise<LockRun> {
  const c = new SimCluster({ shards: o.shards, seed: s.seed });
  const reference = o.path === "sim" ? undefined : o.path;
  const conn = () => new Db(c, { retries: 0, ...(reference ? { reference } : {}) });
  const admin = new Db(c);
  await admin.ddl("CREATE TABLE x(id INTEGER PRIMARY KEY, v INTEGER NOT NULL, w INTEGER NOT NULL DEFAULT 0)");
  await admin.query(`INSERT INTO x(id, v) VALUES ${Array.from({ length: ROWS }, (_v, i) => `(${i + 1}, ${(i + 1) * 10})`).join(", ")}`);
  const spec = DDL_KINDS[s.ddl];
  for (const sql of spec.setup) await admin.ddl(sql);
  await c.settle();

  // ---- 見張り ----
  const marks = { lockOnFence: false, lockAtCommit: false };
  const lockedAtCommit: number[] = [];
  const grantsInWait: { shard: string; at: number }[] = [];
  // DDL が進んでいるか。最初の prepare の記録から、commit か、取り消させる手でない abort の記録まで (取り消させる手の abort の後は、
  // やり直しが続く)。DDL の文が終われば、進んでいない。
  let ddlOpen = false;
  let signal!: () => void;
  const signalled = new Promise<void>((r) => (signal = r));
  let signalAt: number | null = null;
  let signalEpoch: number | null = null;
  let d0 = 0;
  const now = () => c.runtime.now() - d0;
  let routingShards: string[] = [];
  c.net.reply = (m) => {
    if (m.from !== "client") return undefined;
    if (m.method === "exec") {
      // ロックを取る読みに、x が書き込み禁止の間に答えた。
      const req = m.req as { lockRows?: { table: string }[]; write?: unknown; lock?: { holds?: string[] } };
      if (req.lockRows?.some((l) => l.table.toLowerCase() === "x") && fencedBy(kernelOf(c, m.to).snap as Parameters<typeof fencedBy>[0], "x")) marks.lockOnFence = true;
      // DDL が進んでいる間に、x のロックを持たない取引の、ロックを取る要求に答えた。DDL を始めてすぐ (100 ms) は、prepared が
      // シャードへ届く前のことがあるので、数えない (同じ時刻の競り。SQLite でも、どちらが先にロックを取るかは決まっていない)。
      // 生成器 13 では、Meta の記録に、x を止める開いた試みがあるときだけ数える。ロックを全部失った holder が、全部のシャードが prepare を
      // 適用した試み (index を作っている途中のこともある) を取り消させると (案 A)、やり直しの試みが期限で閉じた後も、進める側は、遅い読みの
      // 答えを待っていて、DDL の文がまだ返らないことがある。
      if (req.lock && (req.write || req.lockRows) && !req.lock.holds?.includes("x") && ddlOpen && now() >= 100 && (!s.restart || metaFences(c))) grantsInWait.push({ shard: m.to, at: now() });
      return undefined;
    }
    if (m.method !== "prepared" || signalAt !== null) return undefined;
    const epoch = (m.req as { epoch: number }).epoch;
    if (!routingShards.every((id) => kernelOf(c, id).snap.opens.some((x) => x.epoch === epoch))) return undefined;
    signalAt = now();
    signalEpoch = epoch;
    signal();
    return c.sleep(s.windowMs);
  };
  if (spec.build && s.slowBuildMs > 0) {
    c.net.gate = (m) => {
      const req = m.req as { sql?: string; lock?: unknown };
      if (m.from === "client" && m.method === "exec" && !req.lock && /FROM "x" .*ORDER BY .* LIMIT \d+$/.test(req.sql ?? "")) return c.sleep(s.slowBuildMs);
      return undefined;
    };
  }
  let committedAt: number | null = null;
  const commit = c.commit.bind(c);
  const idOfKey = new Map(Array.from({ length: ROWS }, (_v, i) => [`x\0${keyString([BigInt(i + 1)])}`, i + 1]));
  c.commit = async (...a: Parameters<typeof commit>) => {
    // DDL の commit のとき、x の生きた行ロックがある。commit が記録されたときだけ数える (取り消させる手と競って断られた commit は数えない)。
    const locked = routingShards.flatMap((id) => {
      const k = kernelOf(c, id);
      return [...k.locks].filter(([key, l]) => key.startsWith("x\0") && (k.leases.get(l.txn)?.until ?? 0) > k.deps.clock.now()).map(([key]) => idOfKey.get(key) ?? -1);
    });
    const out = await commit(...a);
    if (locked.length > 0) {
      marks.lockAtCommit = true;
      lockedAtCommit.push(...locked);
    }
    committedAt = now();
    ddlOpen = false;
    return out;
  };
  const prepare = c.prepare.bind(c);
  c.prepare = async (...a: Parameters<typeof prepare>) => {
    const out = await prepare(...a);
    if (out.epoch !== null) ddlOpen = true;
    return out;
  };
  const wounds: number[] = [];
  const woundLog: { at: number; reason: string }[] = [];
  const abort = c.abort.bind(c);
  c.abort = async (epoch: number, reason: string, wound?: boolean) => {
    if (wound) wounds.push(epoch);
    if (wound) woundLog.push({ at: now(), reason });
    const out = await abort(epoch, reason, wound);
    // 取り消させる手の abort の後は、やり直しが続く。ほかの abort で、DDL は終わる。
    if (!out.wound) ddlOpen = false;
    return out;
  };

  // ---- 取引 ----
  const outcomes = new Map<string, TxnOutcome>();
  let sent = 0;
  const until = async (t: number) => {
    const left = t - now();
    if (left > 0) await c.sleep(left);
  };
  const runTxn = async (p: TxnPlan, at: () => number, before?: () => Promise<void>) => {
    const db = conn();
    const out: TxnOutcome = { name: p.name, stmts: [], committed: false, endSentAt: null, endDoneAt: null, startedAt: now() };
    outcomes.set(p.name, out);
    let failed = false;
    const stmt = async (sql: string, params: number[] = []) => {
      if (failed) return;
      const sentAt = now();
      const seq = ++sent;
      const r = await db.query(sql, params).then(() => "ok", (e: Error) => e.message);
      out.stmts.push({ sql, outcome: r, sentAt, at: now(), seq });
      if (r !== "ok") failed = true;
    };
    const read = (id: number) => stmt("SELECT v, w FROM x WHERE id = ?", [id]);
    const write = (id: number) => stmt("UPDATE x SET w = w + 1 WHERE id = ?", [id]);
    await stmt(p.immediate ? "BEGIN IMMEDIATE" : "BEGIN");
    await read(p.r1);
    if (p.role === "holder" && !p.readOnlyBefore) await write(p.r1);
    if (p.role === "holder" && p.early2) await write(p.r2!);
    if (before) await before();
    if (p.role === "late") await write(p.r1);
    const base = at();
    if (p.writeAt !== null) {
      await until(base + p.writeAt);
      if (p.role === "holder" && !p.readOnlyBefore) await write(p.r2!);
      else await write(p.r1);
    } else if (p.role === "late" && p.r2 !== null) await write(p.r2);
    if (p.keepAliveAt !== null) {
      await until(base + p.keepAliveAt);
      await read(p.r1);
    }
    await until(base + p.endAt);
    out.endSentAt = now();
    if (failed) {
      await db.query("ROLLBACK").catch(() => undefined);
    } else {
      const end = p.rollback ? "ROLLBACK" : "COMMIT";
      const seq = ++sent;
      const r = await db.query(end).then(() => "ok", (e: Error) => e.message);
      out.stmts.push({ sql: end, outcome: r, sentAt: out.endSentAt ?? now(), at: now(), seq });
      out.committed = end === "COMMIT" && r === "ok";
      if (r !== "ok") await db.query("ROLLBACK").catch(() => undefined);
    }
    out.endDoneAt = now();
  };

  // DDL の前の文 (holder と reader)。DDL は、その 200 ms 後に始める。
  d0 = c.runtime.now() + 200;
  routingShards = shardsOf((await c.catalog()).routing);
  let ready!: () => void;
  const started = new Promise<void>((r) => (ready = r));
  // 生成器 13: DDL の前の文を全部終えて、DDL を待っている取引の数。
  const earlyPlans = s.txns.filter((t) => t.role !== "late");
  let parked = 0;
  let allParked!: () => void;
  const quiet = new Promise<void>((r) => (allParked = r));
  if (earlyPlans.length === 0) allParked();
  const early = earlyPlans.map((t) => runTxn(t, () => 0, async () => {
    if (++parked === earlyPlans.length) allParked();
    await started;
  }));
  let restarted: { shard: string; at: number; seq: number } | undefined;
  let otherWrote = false;
  let owners: Record<number, string> | undefined;
  if (s.restart) {
    // 生成器 13: DDL の前の文が終わるのを待ち、再起動するシャードに飛んでいる要求がなくなってから、再起動する。
    await quiet;
    const routing = (await c.catalog()).routing;
    owners = Object.fromEntries(Array.from({ length: ROWS }, (_v, i) => [i + 1, ownerOf(routing, keyString([BigInt(i + 1)]))]));
    const plan = s.txns.find((t) => t.name === s.restart!.holder)!;
    const shard = owners[plan.r1]!;
    for (let i = 0; i < 200 && inflightAt(c, shard) > 0; i++) await c.sleep(1);
    c.restart(shard);
    restarted = { shard, at: now(), seq: ++sent };
    if (s.restart.otherWrite) otherWrote = await conn().query("UPDATE x SET w = w + 1 WHERE id = ?", [plan.r1]).then(() => true, () => false);
  }
  await until(0);
  let ddlMs = -1;
  const ddl = admin.ddl(spec.sql).then(() => "ok", (e: Error) => e.message).then((r) => ((ddlMs = now()), (ddlOpen = false), r));
  ready();
  const late = s.txns.filter((t) => t.role === "late").map(async (t) => {
    await Promise.race([signalled, ddl]);
    await c.sleep(t.delay >= 0 ? t.delay : s.windowMs - t.delay);
    const startAt = now();
    await runTxn(t, () => startAt);
  });
  const ddlOutcome = await ddl;
  await Promise.all([...early, ...late]);
  c.net.reply = () => undefined;
  c.net.gate = () => undefined;
  await c.settle();
  const rows = await rawRows(c, "x");
  const w: Record<number, number> = {};
  for (const { row } of rows) w[Number(row.id)] = Number(row.w);
  const cat = await c.catalog();
  return {
    script: s, shards: o.shards, path: o.path, ddl: ddlOutcome, ddlMs, committedAt, signalAt,
    woundsAfterSignal: wounds.filter((e) => e === signalEpoch).length, wounds: wounds.length, woundLog,
    txns: s.txns.map((t) => outcomes.get(t.name)!), w, schemaApplied: spec.check(cat as unknown as CatalogLike), marks, grantsInWait,
    lockedAtCommit,
    ...(restarted ? { restarted, otherWrote, owners } : {}),
  };
}

/** Meta の記録 (epoch の列) に、x を書き込み禁止にする、開いた試みがあるか。Meta の入口 (期限切れを記録し得る) を通らずに、記録を直に読む。 */
function metaFences(c: SimCluster): boolean {
  const rows = c.metaBackend.db.prepare(`SELECT epoch, rec FROM __epoch ORDER BY epoch`).all() as { epoch: number; rec: string }[];
  return fencedBy(fold(rows.map((x) => ({ epoch: x.epoch, rec: JSON.parse(x.rec) as EpochRecord }))), "x") !== null;
}

/** シャード id に届いていて、まだ答えていない要求の数 (生成器 13 が、何も飛んでいない時に再起動するために読む)。 */
function inflightAt(c: SimCluster, id: string): number {
  return (c as unknown as { inflight: Map<string, Set<unknown>> }).inflight.get(id)?.size ?? 0;
}

// ---- 検査 ----

export interface Finding { kind: string; detail: string }

/**
 * 生成器 13 が見つけた、既知の未解決の欠陥の種類 (test/open/build-withdrawn-past-its-wait.test.ts)。DDL を進める側の、やり直すかの判断が、
 * index を作った時間も、ロックを待つ期限に数える。test/ddl-lock-restarts.test.ts は、既定の実行で、数えて伏せる (OPEN=1 では伏せない)。
 */
export const KNOWN_BUILD_WITHDRAWN = "known: a COMMIT withdrew a DDL while it built its index, and the DDL learned it past its wait";

/**
 * 基準経路の full は、条件を押し下げずに表の全行を読む (src/sql/plan.ts の Reference)。取引の読みの範囲は表の全体になり、ほかの取引が
 * 表のどこかを書いて先に確定すれば、COMMIT が `span changed after T` の競合になる。主キーの範囲で読む経路では起きない。DDL とは関係が
 * なく、試験の経路の形の違いなので、その COMMIT の断りは数えず、比べない。
 */
const fullSpan = (r: LockRun, x: StmtOutcome) => r.path === "full" && x.sql === "COMMIT" && /^conflict: span changed after T/.test(x.outcome);

/** holder p の、ロックを取る文か (書き込みと、BEGIN IMMEDIATE の読み)。 */
const takesLock = (p: TxnPlan, sql: string) => /^UPDATE/.test(sql) || (p.immediate && /^SELECT/.test(sql));

/**
 * 生成器 13: holder p が、時刻 t (DDL を始めた時刻からの ms) に、取ったロックを全部失っていたか (M24d の lostAllNow)。DDL の前に
 * ロックを取った行 (r1 と、early2 なら r2) が、どれも再起動したシャードにあり、再起動の後に送って、t までに答えを受けたロックを取る文が
 * ないとき、である (再起動の後に通った、ロックを取る文のロックは生きている)。before を渡すと、時刻ではなく、その文より前に送った文で決める
 * (取引の文は 1 つずつ送るので、その文を送った時に答えを受けていた文である)。
 */
function lostAllAt(r: LockRun, p: TxnPlan, t: number, before?: StmtOutcome): boolean {
  if (!r.restarted || p.role !== "holder") return false;
  const shard = r.restarted.shard;
  const locked = [p.r1, ...(p.early2 ? [p.r2!] : [])];
  if (!locked.every((id) => r.owners?.[id] === shard)) return false;
  const out = r.txns.find((x) => x.name === p.name)!;
  const answered = (x: StmtOutcome) => (before ? (x.seq ?? 0) < (before.seq ?? 0) : x.at <= t);
  return !out.stmts.some((x) => (x.seq ?? 0) > r.restarted!.seq && answered(x) && x.outcome === "ok" && takesLock(p, x.sql));
}

/** 生成器 13: 取り消させる手のうち、COMMIT のもの (Worker の理由の文に COMMIT がある) で、p の COMMIT の間のもの。 */
function commitWounds(r: LockRun, t: TxnOutcome): number {
  const end = t.stmts.find((x) => x.sql === "COMMIT");
  if (!end) return 0;
  return r.woundLog.filter((w) => /COMMIT/.test(w.reason) && w.at >= end.sentAt && w.at <= end.at).length;
}

/** 1 つの実行を SQLite の答えと比べ、不変条件 16 をシャードの状態で確かめる。 */
export function checkRun(r: LockRun): Finding[] {
  const out: Finding[] = [];
  const add = (kind: string, detail: string) => out.push({ kind, detail });
  const plans = r.script.txns;
  const byName = new Map(r.txns.map((t) => [t.name, t]));
  // DDL
  const holders = plans.filter((p) => p.role === "holder");
  const ends = holders.map((p) => byName.get(p.name)!.endSentAt ?? Infinity);
  const busyExpected = ends.some((e) => e > DDL_WAIT_MS);
  const cls = classOf(r.ddl);
  if (cls === "error") add("ddl error", `the DDL failed with an error that is not busy: ${r.ddl}`);
  if (r.restarted) {
    // 生成器 13 (M24d の asSqlite)。DDL が期限に SQLITE_BUSY になってよいのは、holder が 5 秒より後まで終わらなかったときだけで、そう
    // ならなければならないのは、その holder が、5 秒の時に生きているロックを持っていたときである。DDL が holder の終わりより前に確定して
    // よいのは、確定の時に、その holder がロックを全部失っていたときだけである。
    // 確定してはならないのに確定した DDL は、下の「ddl did not wait」が見る (期限の後まで持つ holder の終わりも、確定より後である)。
    const endOf = (p: TxnPlan) => byName.get(p.name)!.endSentAt ?? Infinity;
    const mayBusy = holders.some((p) => endOf(p) > DDL_WAIT_MS);
    // 既知の未解決の欠陥 (test/open/build-withdrawn-past-its-wait.test.ts。KNOWN_BUILD_WITHDRAWN): ロックを全部失った holder の COMMIT が、
    // index を作っている最中の試みを取り消させると (案 A)、進める側は、読みの答えを待つ間に期限を過ぎ、やり直さずに SQLITE_BUSY になる。
    const buildWithdrawn = DDL_KINDS[r.script.ddl].build && r.woundsAfterSignal > 0 && /withdrawn to be run again/.test(r.ddl);
    if (!mayBusy && cls !== "ok") add(buildWithdrawn ? KNOWN_BUILD_WITHDRAWN : "ddl failed", `no holder kept its locks past 5 s, but the DDL failed after ${r.ddlMs} ms: ${r.ddl}`);
    // 全部のシャードが prepare を適用した試みを、ロックを全部失った holder が、index を作っている途中で取り消させると (案 A)、進める側は、
    // 遅い読み (slowBuildMs。シャードごとに 1 つ) の答えを受けてから取り消しを知るので、期限の後に SQLITE_BUSY を返すことがある。下の
    // KNOWN_BUILD_WITHDRAWN と同じ欠陥なので、同じ種類として数える (既定の実行では伏せ、OPEN=1 では報告する)。
    const late = DDL_KINDS[r.script.ddl].build && r.woundsAfterSignal > 0 ? r.script.slowBuildMs * r.shards : 0;
    if (cls === "busy" && (r.ddlMs < DDL_WAIT_MS - 100 || r.ddlMs > DDL_WAIT_MS + 700)) {
      const known = late > 0 && r.ddlMs > DDL_WAIT_MS && r.ddlMs <= DDL_WAIT_MS + 700 + late;
      add(known ? KNOWN_BUILD_WITHDRAWN : "ddl busy at the wrong time", `the DDL was busy after ${r.ddlMs} ms, not at 5 s`);
    }
    const at = r.committedAt ?? r.ddlMs;
    for (const p of holders) {
      if (cls === "ok" && at < endOf(p) && !lostAllAt(r, p, at)) add("ddl did not wait", `the DDL committed after ${at} ms, before ${p.name} ended at ${endOf(p)} ms, and ${p.name} still held a lock`);
    }
  } else if (busyExpected) {
    if (cls !== "busy") add("ddl not busy", `a holder kept its locks past 5 s, but the DDL ${r.ddl} after ${r.ddlMs} ms`);
    else if (r.ddlMs < DDL_WAIT_MS - 100 || r.ddlMs > DDL_WAIT_MS + 700) add("ddl busy at the wrong time", `the DDL was busy after ${r.ddlMs} ms, not at 5 s`);
  } else {
    if (cls !== "ok") add("ddl failed", `no holder kept its locks past 5 s, but the DDL failed after ${r.ddlMs} ms: ${r.ddl}`);
    const lastEnd = Math.max(0, ...ends.filter(Number.isFinite));
    if (cls === "ok" && r.ddlMs < lastEnd) add("ddl did not wait", `the DDL committed after ${r.ddlMs} ms, before a holder ended at ${lastEnd} ms`);
  }
  // 全シャードが prepare を適用したとき、x の行ロックはどこにもなかった。その後にロックを取った取引が、DDL を取り消させてはならない
  // (asSqlite: その後の取引は、SQLite では DDL の書き込みのロックを待つ)。生成器 13 では、再起動でロックを全部失った holder が
  // 取り消させてよい (M24d の preparedStays と、持ち主の決めた WOUND_PREPARED の案 A)。
  const lostAllAtRestart = r.restarted !== undefined && holders.some((p) => lostAllAt(r, p, r.restarted!.at));
  if (r.woundsAfterSignal > 0 && !lostAllAtRestart) add("ddl withdrawn by a later lock", `a lock taken after every shard had applied the prepare withdrew the DDL ${r.woundsAfterSignal} time(s); the DDL ${r.ddl} after ${r.ddlMs} ms`);
  // 生成器 13: COMMIT の取り消させる手 (M24d の noReblock と VALIDATE_FIRST)。1 つの COMMIT は、書いた行のシャードごとに、高々 1 度しか
  // DDL を取り消させない (断ったシャードは、断るときにロックを与えるので、やり直しの prepare を適用しない)。検証の競合で失敗した COMMIT は、
  // 取り消させない (シャードは、ロックを与える前に検証する)。
  if (r.restarted) {
    for (const p of holders) {
      const t = byName.get(p.name)!;
      const n = commitWounds(r, t);
      const shards = new Set([p.r1, ...(p.r2 === null ? [] : [p.r2])].map((id) => r.owners?.[id])).size;
      if (n > shards) add("commit withdrew the DDL again", `${p.name}'s COMMIT withdrew the DDL ${n} times, more than once for each of its ${shards} shard(s)`);
      const end = t.stmts.find((x) => x.sql === "COMMIT");
      if (n > 0 && end && /write after T|span changed|row locked/.test(end.outcome)) add("commit withdrew the DDL and then failed validation", `${p.name}'s COMMIT withdrew the DDL and then failed: ${end.outcome}`);
    }
  }
  // 不変条件 16 を、シャードの状態で直に確かめる。
  if (r.marks.lockOnFence) add("lock granted on a fenced table", `a shard answered a lock-taking read of x while x was fenced; the DDL ${r.ddl} after ${r.ddlMs} ms`);
  // 生成器 13: 書き込み禁止に当たった COMMIT か書き込みにシャードが与えたロック (HOLD) は、DDL の commit を止めない (prepare を適用した
  // シャードのロックである)。ロックを全部失った holder の、そういうロックの行は数えない (M24d の asSqlite の ddlPastLost)。
  const ownerOfRow = (id: number) => plans.find((p) => p.r1 === id || p.r2 === id);
  const lockedNotLost = r.lockedAtCommit.filter((id) => {
    const p = ownerOfRow(id);
    return !(r.restarted && p && r.committedAt !== null && lostAllAt(r, p, r.committedAt));
  });
  if (r.marks.lockAtCommit && lockedNotLost.length > 0) add("ddl committed under a row lock", `the DDL's commit was recorded while a transaction held a row lock on x (rows ${[...new Set(lockedNotLost)].join(", ")}); the DDL ${r.ddl} after ${r.ddlMs} ms`);
  // DDL が進んでいる間、x のロックを持たない取引は、ロックを得ない (SQLite では、その取引は DDL の後ろで待つ)。
  if (r.grantsInWait.length > 0) {
    const g = r.grantsInWait[0]!;
    add("lock granted during the wait", `${r.grantsInWait.length} lock request(s) of transactions that held no lock on x were granted while the DDL was running (first on ${g.shard} at ${g.at} ms); the DDL ${r.ddl} after ${r.ddlMs} ms`);
  }
  if ((cls === "ok") !== r.schemaApplied) add("schema", `the DDL ${r.ddl}, but its change is ${r.schemaApplied ? "" : "not "}in the catalog`);
  // 取引
  for (const p of plans) {
    const t = byName.get(p.name)!;
    const refused = t.stmts.filter((x) => x.outcome !== "ok" && !fullSpan(r, x));
    for (const x of refused) if (classOf(x.outcome) === "error") add("statement error", `${p.name}: ${x.sql} failed with an error that is not busy: ${x.outcome}`);
    const mustPass = p.role === "holder" || (p.role === "late" && p.immediate);
    // 生成器 13 (M24d の holderSurvives)。holder が失敗してよいのは、失敗した文を送った時に、ロックを全部失っていたときと、ロックの
    // 消えた行を別の接続が書いたとき (検証の競合) だけである。
    // DDL が、holder がロックを全部失っていた間に確定したなら、その後の holder の文が古い計画として断られてもよい (M24d の ddlPastLost)。
    const ddlPastLost = r.committedAt !== null && lostAllAt(r, p, r.committedAt);
    const excused = (x: StmtOutcome) => lostAllAt(r, p, x.sentAt, x) || (ddlPastLost && x.sentAt >= r.committedAt!) || (r.otherWrote === true && r.script.restart?.holder === p.name && classOf(x.outcome) === "busy");
    if (mustPass && refused.length > 0 && !(p.role === "holder" && excused(refused[0]!))) {
      add(p.role === "holder" ? "holder refused" : "late immediate refused", `${p.name} (${p.immediate ? "BEGIN IMMEDIATE" : "BEGIN"}, ${p.role}): ${refused[0]!.sql} at ${refused[0]!.at} ms: ${refused[0]!.outcome}`);
    }
  }
  // 表
  const want: Record<number, number> = {};
  for (let id = 1; id <= ROWS; id++) want[id] = 0;
  if (r.otherWrote) want[plans.find((p) => p.name === r.script.restart!.holder)!.r1]! += 1;
  for (const p of plans) {
    const t = byName.get(p.name)!;
    if (!t.committed) continue;
    want[p.r1]! += 1;
    if (p.r2 !== null) want[p.r2]! += 1;
  }
  for (let id = 1; id <= ROWS; id++) if ((r.w[id] ?? -1) !== want[id]) add("table", `row ${id} has w = ${r.w[id]}, the committed transactions wrote ${want[id]}`);
  return out;
}

/** 実行の要約 (4 つの実行の間で比べるもの)。 */
const summary = (r: LockRun) => ({
  ddl: classOf(r.ddl),
  txns: Object.fromEntries(r.script.txns.filter((p) => p.role === "holder" || (p.role === "late" && p.immediate)).map((p) => [p.name, r.txns.find((t) => t.name === p.name)!.committed])),
});

/** 2 つの実行を比べる。 */
export function compareRuns(a: LockRun, b: LockRun): Finding[] {
  const sa = summary(a);
  const sb = summary(b);
  const out: Finding[] = [];
  const label = (r: LockRun) => `${r.shards} shard${r.shards > 1 ? "s" : ""} ${r.path}`;
  if (sa.ddl !== sb.ddl) out.push({ kind: "differs: ddl", detail: `${label(a)}: ${a.ddl}; ${label(b)}: ${b.ddl}` });
  const spanRefused = (r: LockRun, name: string) => r.txns.find((t) => t.name === name)!.stmts.some((x) => fullSpan(r, x));
  for (const p of a.script.txns) {
    if (!(p.name in sa.txns) || sa.txns[p.name] === sb.txns[p.name]) continue;
    if (spanRefused(a, p.name) || spanRefused(b, p.name)) continue;
    out.push({ kind: "differs: transaction", detail: `${p.name}: ${label(a)} ${sa.txns[p.name] ? "committed" : "did not commit"}; ${label(b)} ${sb.txns[p.name] ? "committed" : "did not commit"}` });
  }
  return out;
}

export interface SeedReport { script: LockScript; runs: LockRun[]; findings: Finding[] }

/** seed の台本を、1 シャードと 2 シャード、通常の経路と基準経路で流し、調べる。基準経路は、seed の偶奇で scans か full にする。 */
export async function lockHoldersSeed(seed: number): Promise<SeedReport> {
  const script = lockScript(seed);
  const ref: Reference = seed % 2 === 0 ? "scans" : "full";
  const runs: LockRun[] = [];
  for (const path of ["sim", ref] as const) for (const shards of [1, 2]) runs.push(await runLockScript(script, { shards, path }));
  const findings = runs.flatMap((r) => checkRun(r).map((f) => ({ ...f, detail: `${r.shards} shard(s) ${r.path}: ${f.detail}` })));
  const [sim1, sim2, ref1, ref2] = runs as [LockRun, LockRun, LockRun, LockRun];
  findings.push(...compareRuns(sim1, sim2), ...compareRuns(ref1, ref2), ...compareRuns(sim1, ref1), ...compareRuns(sim2, ref2));
  return { script, runs, findings };
}

/**
 * 生成器 13 (行ロックを持つ取引のシャードの再起動と、DDL。未解決の問題 59、M24d)。seed の台本 (restartScript) を、1 シャードと 2 シャード、
 * 通常の経路と基準経路で流し、1 つずつ調べる (M24d の asSqlite と holderSurvives。checkRun の「生成器 13」の分)。再起動は、そのシャードの
 * ロックを失わせる故障で、1 シャードでは全部のロックを失い、2 シャードでは一部だけを失うので、実行の間では比べない (M24d と M25 と同じく、
 * 置き場所をまたぐ性質は、故障のない走りについて言う。生成器 9 が確かめる)。
 */
export async function lockRestartSeed(seed: number): Promise<SeedReport> {
  const script = restartScript(seed);
  const ref: Reference = seed % 2 === 0 ? "scans" : "full";
  const runs: LockRun[] = [];
  for (const path of ["sim", ref] as const) for (const shards of [1, 2]) runs.push(await runLockScript(script, { shards, path }));
  const findings = runs.flatMap((r) => checkRun(r).map((f) => ({ ...f, detail: `${r.shards} shard(s) ${r.path}: ${f.detail}` })));
  return { script, runs, findings };
}

/**
 * 生成器 13 の実行が、問題 59 の形か。2 シャードで、再起動した holder が、DDL の前に別のシャードの 2 行のロックを取り、r1 のシャードが
 * 再起動し、DDL が開いている間に COMMIT を送った (DDL の確定より前か、DDL が確定しなかった)。
 */
export function commitAtFenceShape(r: LockRun): boolean {
  const h = r.script.restart && r.script.txns.find((t) => t.name === r.script.restart!.holder);
  if (!h || !h.early2 || !r.owners || r.owners[h.r1] === r.owners[h.r2!]) return false;
  const end = r.txns.find((t) => t.name === h.name)!.stmts.find((x) => x.sql === "COMMIT");
  return end !== undefined && (r.committedAt === null || end.sentAt < r.committedAt);
}
