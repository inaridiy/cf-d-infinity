// 生成器 27: 範囲の移動に対するメタモルフィック (差分) 検査。
//
// 目的:
//   cf-d-infinity の持ち主の規則 (AGENTS.md 規則 4、docs/sql-language.md:172-188):
//   「D∞ が範囲を動かしたという理由だけで、文が失敗してはならず、待たされてもならない」を、
//   既知の欠陥や欠陥スイッチに寄せない 1 つの統一された乱択空間から確かめる。
//
// 設計 (1 つの空間、seed % n の筋書きメニューなし):
//   1. 1 つの seed から純粋なデータ構造 MoveMetaScript を生成する:
//      - 初期シャード数 (2 または 3)、時計のずれ (0..25 ms)、小さな網の揺れ (0..4 ms)。
//      - 表 a(id INTEGER PRIMARY KEY, g INTEGER NOT NULL, v INTEGER NOT NULL) に初期 20 行。
//        作業集合として 5..8 個の鍵 (既存 1..20 と未存在 21..24 を混ぜる) を引く。
//      - 2..4 台のクライアントに 5..12 個の単位 (autocommit 文、または BEGIN / BEGIN IMMEDIATE の取引;
//        driver は sql / Hrana baton / Db.begin() object) を割り当てる。
//        文は点読み (BEGIN IMMEDIATE ではロック読み)、範囲読み (WHERE g = ?)、全表読み (count/sum)、
//        単一行更新 / INSERT OR REPLACE、複数鍵更新 (IN (?, ?)、シャード跨ぎ書き込み) を 1 つの分布から引く。
//        取引の終わりは COMMIT または ROLLBACK。baton の COMMIT は一定の確率で応答喪失・再送も行う。
//      - 開始条件は 1 つの DAG トリガ空間: 独立時刻 (at)、先行単位の終了後 (afterUnit)、
//        先行取引の途中の文の終了後 (afterStmt) に乱択の遅れを足す。
//      - 範囲の移動 (moved のみ、1..6 回): split / chain / return、区間全体 (whole) または半分割 (half) を
//        同じ DAG トリガ空間上の乱択の点に置く。
//      - 網の遅れ (0..3 個のメソッド別 gate/reply 遅延)、メッセージ喪失 (0..2 個の背景/転送 RPC 喪失)、
//        初期シャードの再起動 (0..2 回) を、意味のある範囲で control と moved の両方に同じ規則で掛ける。
//   2. 同じ MoveMetaScript を同じ seed で 2 回走らせる:
//      - control: 移動なし (moves = [])。
//      - moved:   script.moves を実行 (split / chain / return)。
//      問題 79 (phase 2 転送の無限循環) によるメモリ枯渇を防ぐため、転送 phase 2 RPC に上限
//      (PHASE2_FORWARD_CAP = 80)、ロック転送 RPC に上限 (LOCK_FORWARD_CAP = 120)、
//      実行全体に仮想時間と出来事数の上限 (SimCluster.stalled(60_000, 40_000)) を設ける。
//   3. 並行スケジュールの差をどう比べるか (比較と許容規則 (a), (b), (c)):
//      各文・各取引の結末 (ok / 拒否の種類)、返った行と変更行数、仮想経過時間を記録し、以下で判定する:
//      - 単独不変条件 (control / moved の両方):
//        * 確定した全取引を test/replay.ts の replay() で SQLite に直列再生し、行と変更行数と実時間順序を確かめる。
//        * 最終全表読みが直列再生の最終状態と一致し、quiescentProblems() が空であること (問題 79 発生時を除く)。
//        * test/sim.ts の全表読み区間検査 (allTilingProblems)、範囲外依存 (allSpanEscapes)、
//          範囲外書き込み (allWriteEscapes) に違反がないこと。
//        * 移動由来の禁止エラー (not owner / migrating / group not arrived / kept moving away and back /
//          a former owner could not answer / rows this transaction read under a lock moved / stuck: /
//          保持期間内の read too old) が利用者に返らないこと (docs/sql-language.md:178,180,185,188)。
//        * Hrana baton COMMIT 再送の一貫性 (docs/sql-language.md:338-348): 確定済みの再送が拒否されず、
//          拒否済みの再送が確定しないこと。
//      - メタモルフィック比較 (moved vs control、文ごと・取引ごと):
//        差は次の (a)(b)(c) のいずれかで説明できない限り finding とする:
//        (a) 実際の書き込み競合 (実在の重複書き込み):
//            moved で conflict (検証競合・ロック待ちタイムアウト) になった取引/文について、その読み書き集合と
//            重なる行を書いた他単位が存在し、かつ「ロック保持者が先行してロックを取り、再起動も lease 期限切れも
//            なく、非ロック範囲の被書換もないのに、後発の書き手に割り込まれた」形でない場合。
//            逆に、競合のない文・取引では、結末・行・変更行数が control と厳密に一致しなければならない。
//        (b) コードから正当化できる有界な追加待ち時間:
//            control と比べて moved の文・COMMIT の仮想時間が伸びた場合、以下の合計を超えれば finding とする:
//            * 基礎の移動やり直し上限 BASE_MOVE_OVERHEAD_MS = 400 ms:
//              - Worker の再試行待ち pause(): 5, 10, 20, 40, 80, 160 ms (src/client/db.ts:826-827)
//              - 経路表取り直し・再送と旧持ち主への history/historyRead 尋ね (src/shard/core.ts:148,199-225)
//              - backend.sync() の 0..2 ms (src/shard/core.ts:142, test/sim.ts:353) と網の jitter
//            * 文の実行区間 [startMs, endMs] と重なって実際に進行した移動 (move-start から move-end) に
//              投入された pull/listGroups/finishMove の遅延 (wide/point の到着待ち: src/shard/kernel.ts:1750-1759,
//              5060, 5255-5325) と、その区間に当たったスクリプト遅延 (exec/prepare/commit/finalize/abort/queryTxn) の和。
//              注意: 渡した側の ack 遅延は、移動完了前の点読みや書き込みを待たせる理由にならない
//              (test/open/settle-on-handed-intent.test.ts:35-43) ので加算しない。
//            * 文が書く/ロック読みする鍵について、moved 実行時に [startMs, endMs] の時点で実際にまだ終わっていない
//              他取引がロックを保持していた場合 (wound-wait の WOUND_DELAY_MS = 200 ms: src/shard/kernel.ts:246、
//              あるいは先発ロック保持者の終了までの残り時間、最大 LOCK_WAIT_MS = 5000 ms: src/shard/kernel.ts:240)。
//            * 逆に、先発取引がロックを取得し終えた後に開始した若い書き手が、control では待ったのに moved では
//              先発取引が終わる前に素通りした場合 (再起動も lease 切れ 7500 ms (src/types.ts:233,238) もない) も finding。
//        (c) docs/sql-language.md に文書化された例外:
//            * StatementBusy (`busy: ... kept moving for 5 seconds`): 実行時間が STATEMENT_DEADLINE_MS (5000 ms,
//              src/client/db.ts:805,838-843) 以上で、その間に移動が継続していた場合 (docs/sql-language.md:181-187)。
//            * 失われた unlock 後の残存ロック (lease 期限 5〜7.5 秒まで): スクリプトの drop 規則が当該取引の
//              unlock RPC を実際に落とした場合 (docs/sql-language.md:141)。
//            * シャード再起動によるロック喪失と競合: 取引の生存中にシャード再起動が起きた場合 (docs/sql-language.md:128)。
//            * シャード再起動による直接の `fenced instance`: 文の実行区間中にシャードが再起動し、
//              かつ `a former owner could not answer` (docs/sql-language.md:188(6) で再試行必須) でない場合。
//            * baton COMMIT 再送の並行時 SQLITE_BUSY (docs/sql-language.md:345) および
//              読み取り専用 BEGIN IMMEDIATE の再送再検証 (docs/sql-language.md:348)。
//
// 死角 (Blind Spots):
//   1. DDL (CREATE/ALTER/DROP TABLE, CREATE UNIQUE INDEX) を既定の負荷に含めないため、
//      問題 67 (index 作成中の DDL 取り消し) や問題 80 (書き込み禁止 fence で与えたロックの漏れ) は到達しない。
//   2. シャード跨ぎ UNIQUE 制約、SAVEPOINT / ROLLBACK TO、loseUnsynced (未 sync 書き込みの喪失)、
//      LOG_RETAIN_MS (10 分) を超える古い読み、GROUP_MAX_BYTES (16 MB) 超過は対象外。
//   3. 待ち時間の基礎余裕 BASE_MOVE_OVERHEAD_MS (400 ms) 未満の小さな移動由来遅延 (例: ack が 300 ms 遅れて
//      stuck: に至らず 326 ms だけ待たされる問題 78 の非失敗形) は待ち finding として検出しない。
//   4. ロックを持たない楽観取引どうしが同一鍵で真に競合する場合、スケジュールのずれで勝者が入れ替わることは
//      規則 (a) で許容するため、移動が競合率を偏らせるだけの現象は検出しない (直列化可能性は常に検査する)。
//   5. スクリプトがシャード再起動を起こした区間と重なった文の直接の `fenced instance` は規則 (c) で除外するため、
//      移動によるタイミング変化で再起動窓に入っただけの失敗と、再試行すべき内部経路の再起動失敗のうち
//      `a former owner could not answer` 以外の文言で返るものは見落とし得る。
//   6. SimCluster 上の仮想時間・RPC 模擬のみであり、workerd の実 CPU / subrequest 制限や DO の実 output gate は検査しない。
import { split } from "../src/autoscaler";
import { Db, STATEMENT_DEADLINE_MS, Txn, type ClientFaults, type Cluster } from "../src/client/db";
import { handlePipeline, type PipelineReq } from "../src/client/hrana";
import { keyString } from "../src/keys";
import { ownerOf, regionsOf, shardsOf, SUBSLOTS, tokenOf, type Interval } from "../src/routing";
import { LOCK_LEASE_SLACK_MS, LOCK_TTL_MS, type Faults, type ShardApi, type Ts, type Value } from "../src/types";
import { quiescentProblems } from "./invariants";
import { replay, type StatementRecord, type TxnRecord } from "./replay";
import {
  allSpanEscapes,
  allTilingProblems,
  allWriteEscapes,
  asNumbers,
  prng,
  SimCluster,
  withOverrides,
  type Rpc,
} from "./sim";

/** 問題 79 (phase 2 転送の無限循環) によるメモリ枯渇を防ぐ上限。 */
export const PHASE2_FORWARD_CAP = 80;
/** ロック延長 / unlock 転送の循環を防ぐ上限。 */
export const LOCK_FORWARD_CAP = 120;
/** 1 回のシミュレーションの仮想時間上限 (ms) とイベント数上限。 */
const STALL_MS = 60_000;
const STALL_STEPS = 40_000;
/** 基礎の移動やり直し許容時間 (ms)。根拠: pause() の初期バックオフ列 (src/client/db.ts:826-827) + 再送・尋ね + sync()。 */
export const BASE_MOVE_OVERHEAD_MS = 400;
/** 取引 lease の総寿命 (ms): LOCK_TTL_MS (5000) + LOCK_LEASE_SLACK_MS (2500) = 7500 (src/types.ts:233,238)。 */
const LEASE_MS = LOCK_TTL_MS + LOCK_LEASE_SLACK_MS;

export const INITIAL_ROWS = 20;
export const MISSING_START = 21;
export const MISSING_END = 24;
export const GROUPS = 4;

const DDL = ["CREATE TABLE a(id INTEGER PRIMARY KEY, g INTEGER NOT NULL, v INTEGER NOT NULL)"];

export type TriggerSpec =
  | { kind: "at"; ms: number }
  | { kind: "afterUnit"; unitId: number; delayMs: number }
  | { kind: "afterStmt"; unitId: number; stmtIdx: number; delayMs: number };

export type StmtSpec =
  | { op: "pointRead"; id: number }
  | { op: "rangeRead"; g: number }
  | { op: "wideRead" }
  | { op: "pointWrite"; id: number; delta: number; replace?: boolean }
  | { op: "multiWrite"; ids: [number, number]; delta: number };

export interface TxnStmtSpec {
  stmt: StmtSpec;
  thinkMs: number;
}

export type UnitOp =
  | { kind: "auto"; stmt: StmtSpec; retries: number }
  | {
      kind: "txn";
      driver: "sql" | "baton" | "object";
      immediate: boolean;
      stmts: TxnStmtSpec[];
      end: "COMMIT" | "ROLLBACK";
      resendCommit?: { delayMs: number; staleCatalog: boolean };
    };

export interface UnitSpec {
  id: number;
  client: number;
  trigger: TriggerSpec;
  op: UnitOp;
}

export interface MoveSpec {
  id: number;
  trigger: TriggerSpec;
  kind: "split" | "chain" | "return";
  whole: boolean;
  sourcePick: number;
  focusKey: number;
}

export interface DelayRule {
  id: number;
  methods: (keyof ShardApi)[];
  side: "gate" | "reply";
  delayMs: number;
  maxHits: number;
  afterMs: number;
}

export interface DropRule {
  id: number;
  method: keyof ShardApi;
  nth: number;
}

export interface RestartRule {
  id: number;
  shardIdx: number;
  trigger: TriggerSpec;
}

export interface MoveMetaScript {
  seed: number;
  initialShards: number;
  numClients: number;
  skewMs: number[];
  jitterMaxMs: number;
  initialValues: number[];
  activeKeys: number[];
  units: UnitSpec[];
  moves: MoveSpec[];
  delays: DelayRule[];
  drops: DropRule[];
  restarts: RestartRule[];
}

export type ErrorKind =
  | "ok"
  | "conflict"
  | "busy_deadline"
  | "route_refusal"
  | "moved_lock_refusal"
  | "stuck"
  | "read_too_old"
  | "fenced"
  | "rpc_dropped"
  | "ask_interrupted"
  | "other_error";

export interface StmtTrace {
  unitId: number;
  stmtIdx: number;
  label: string;
  spec?: StmtSpec;
  outcome: ErrorKind;
  error?: string;
  rows?: Value[][];
  changes?: number;
  startMs: number;
  endMs: number;
  durationMs: number;
}

export interface UnitTrace {
  unitId: number;
  client: number;
  driver: "auto" | "sql" | "baton" | "object";
  immediate: boolean;
  endKind: "auto" | "COMMIT" | "ROLLBACK";
  startMs: number;
  endMs: number;
  durationMs: number;
  stmts: StmtTrace[];
  endOutcome: ErrorKind;
  endError?: string;
  endStartMs: number;
  endEndMs: number;
  endDurationMs: number;
  resend?: {
    outcome: ErrorKind;
    error?: string;
    startMs: number;
    endMs: number;
    durationMs: number;
  };
  /** 取引がロックを獲得した鍵ごとの獲得時刻 (ms)。 */
  lockedAt: Record<number, number>;
  /** 取引がロックを獲得した最後の文の時刻 (lease 延長基準)。 */
  lastActivityMs: number;
  /** 取引が触った鍵の集合 (読み / 書き / 全表読み)。 */
  readKeys: number[];
  writeKeys: number[];
  readWide: boolean;
  readGroups: number[];
  committed: boolean;
  commitTs?: Ts;
  txnId?: string;
}

export interface MoveEvent {
  moveId: number;
  kind: "split" | "chain" | "return";
  from: string;
  to: string;
  range: Interval;
  startMs: number;
  endMs: number;
  status: string;
}

export interface DelayHit {
  ruleId: number;
  method: keyof ShardApi;
  side: "gate" | "reply";
  from: string;
  to: string;
  atMs: number;
  delayMs: number;
}

export interface DropHit {
  ruleId: number;
  method: keyof ShardApi;
  from: string;
  to: string;
  atMs: number;
  txn?: string;
}

export interface RunTrace {
  mode: "control" | "moved";
  units: UnitTrace[];
  history: TxnRecord[];
  moves: MoveEvent[];
  delayHits: DelayHit[];
  dropHits: DropHit[];
  restarts: { shard: string; atMs: number }[];
  finalRows: Value[][];
  quiescent: string[];
  replayProblems: string[];
  tilingProblems: string[];
  spanEscapes: string[];
  writeEscapes: string[];
  phase2Forwards: number;
  phase2Capped: boolean;
  lockForwards: number;
  lockForwardCapped: boolean;
  stalledError?: string;
  totalRpcs: number;
  fingerprint: string;
}

export type ProblemClass = "67" | "77" | "78" | "79" | "80" | "unclassified";

export interface Finding {
  cls: ProblemClass;
  category:
    | "phase2_cycle"
    | "lock_forward_cycle"
    | "stall"
    | "forbidden_error"
    | "serializability"
    | "realtime_order"
    | "final_state"
    | "quiescent"
    | "tiling"
    | "span_escape"
    | "write_escape"
    | "outcome_diff"
    | "row_diff"
    | "wait_excess"
    | "lock_bypass"
    | "resend_inconsistent";
  unitId?: number;
  stmtIdx?: number;
  detail: string;
}

export interface MetaReport {
  seed: number;
  script: MoveMetaScript;
  control: RunTrace;
  moved: RunTrace;
  findings: Finding[];
}

export interface FaultBundle {
  faults?: Faults;
  clientFaults?: ClientFaults;
}

const key = (id: number) => keyString([BigInt(id)]);
const token = (id: number) => tokenOf(key(id), key(id));

export function classifyError(msg: string | undefined): ErrorKind {
  if (msg === undefined) return "ok";
  if (/^stuck:/i.test(msg)) return "stuck";
  if (/rows this transaction read under a lock moved/i.test(msg)) return "moved_lock_refusal";
  if (/a former owner could not answer/i.test(msg)) return "ask_interrupted";
  if (/^(?:conflict: )?busy: .*kept moving for/i.test(msg)) return "busy_deadline";
  if (/^(?:conflict: )?(not owner|migrating|group not arrived|kept moving away and back)/i.test(msg)) return "route_refusal";
  if (/read too old/i.test(msg)) return "read_too_old";
  if (/rpc dropped/i.test(msg)) return "rpc_dropped";
  if (/fenced instance/i.test(msg)) return "fenced";
  if (/^conflict:|SQLITE_BUSY|lock wait timeout|deadlock|aborted/i.test(msg)) return "conflict";
  return "other_error";
}

function sqlOf(s: StmtSpec): { sql: string; params: Value[]; write: boolean; shape: string } {
  switch (s.op) {
    case "pointRead":
      return { sql: "SELECT id, v FROM a WHERE id = ?", params: [BigInt(s.id)], write: false, shape: "R point" };
    case "rangeRead":
      return { sql: "SELECT id, v FROM a WHERE g = ? ORDER BY id", params: [BigInt(s.g)], write: false, shape: "R range" };
    case "wideRead":
      return { sql: "SELECT count(*) AS cnt, coalesce(sum(v), 0) AS s FROM a", params: [], write: false, shape: "R wide" };
    case "pointWrite":
      if (s.replace || s.id > INITIAL_ROWS) {
        return {
          sql: "INSERT OR REPLACE INTO a(id, g, v) VALUES (?, ?, ?)",
          params: [BigInt(s.id), BigInt((s.id - 1) % GROUPS), BigInt(100 + s.delta)],
          write: true,
          shape: "W replace",
        };
      }
      return { sql: "UPDATE a SET v = v + ? WHERE id = ?", params: [BigInt(s.delta), BigInt(s.id)], write: true, shape: "W point" };
    case "multiWrite":
      return {
        sql: "UPDATE a SET v = v + ? WHERE id IN (?, ?)",
        params: [BigInt(s.delta), BigInt(s.ids[0]), BigInt(s.ids[1])],
        write: true,
        shape: "W multi",
      };
  }
}

function inlineSql(s: StmtSpec): string {
  switch (s.op) {
    case "pointRead":
      return `SELECT id, v FROM a WHERE id = ${s.id}`;
    case "rangeRead":
      return `SELECT id, v FROM a WHERE g = ${s.g} ORDER BY id`;
    case "wideRead":
      return `SELECT count(*) AS cnt, coalesce(sum(v), 0) AS s FROM a`;
    case "pointWrite":
      if (s.replace || s.id > INITIAL_ROWS) {
        return `INSERT OR REPLACE INTO a(id, g, v) VALUES (${s.id}, ${(s.id - 1) % GROUPS}, ${100 + s.delta})`;
      }
      return `UPDATE a SET v = v + ${s.delta} WHERE id = ${s.id}`;
    case "multiWrite":
      return `UPDATE a SET v = v + ${s.delta} WHERE id IN (${s.ids[0]}, ${s.ids[1]})`;
  }
}

function keysReadBy(s: StmtSpec): { keys: number[]; groups: number[]; wide: boolean } {
  switch (s.op) {
    case "pointRead":
      return { keys: [s.id], groups: [], wide: false };
    case "rangeRead":
      return { keys: [], groups: [s.g], wide: false };
    case "wideRead":
      return { keys: [], groups: [], wide: true };
    case "pointWrite":
      return { keys: [s.id], groups: [], wide: false };
    case "multiWrite":
      return { keys: [...s.ids], groups: [], wide: false };
  }
}

function keysWrittenBy(s: StmtSpec): number[] {
  switch (s.op) {
    case "pointWrite":
      return [s.id];
    case "multiWrite":
      return [...s.ids];
    default:
      return [];
  }
}

function stmtTakesLock(s: StmtSpec, driver: "auto" | "sql" | "baton" | "object", immediate: boolean): number[] {
  if (driver === "object" || driver === "auto") return [];
  if (s.op === "pointWrite") return [s.id];
  if (s.op === "multiWrite") return [...s.ids];
  if (s.op === "pointRead" && immediate) return [s.id];
  return [];
}

/** 1 つの統一された乱択空間からワークロード台本を生成する (seed % n の分岐や既知欠陥名なし)。 */
export function makeMoveMetaScript(seed: number): MoveMetaScript {
  const rnd = prng((seed * 2654435761 + 1013904223) >>> 0);
  const int = (lo: number, hi: number) => lo + Math.floor(rnd() * (hi - lo + 1));
  const pick = <T,>(xs: readonly T[]): T => xs[Math.floor(rnd() * xs.length)]!;

  const initialShards = rnd() < 0.55 ? 2 : 3;
  const numClients = int(2, 4);
  const skewMs = Array.from({ length: 16 }, () => Math.floor(rnd() * 25));
  const jitterMaxMs = rnd() < 0.4 ? 0 : int(1, 4);
  const initialValues = Array.from({ length: INITIAL_ROWS }, () => int(10, 99));

  // 作業集合の鍵を 5..8 個引く (既存行と未存在行を自然に混ぜる)。
  const pool = Array.from({ length: MISSING_END }, (_v, i) => i + 1);
  const activeCount = int(5, 8);
  const activeKeys: number[] = [];
  for (let i = 0; i < activeCount && pool.length > 0; i++) {
    const idx = Math.floor(rnd() * pool.length);
    activeKeys.push(pool.splice(idx, 1)[0]!);
  }
  activeKeys.sort((a, b) => a - b);

  const pickKey = () => pick(activeKeys);
  const pickTwoKeys = (): [number, number] => {
    const a = pickKey();
    let b = pickKey();
    for (let i = 0; i < 6 && b === a; i++) b = pickKey();
    if (b === a) b = activeKeys[(activeKeys.indexOf(a) + 1) % activeKeys.length]!;
    return a < b ? [a, b] : [b, a];
  };

  const makeStmt = (): StmtSpec => {
    const p = rnd();
    if (p < 0.28) return { op: "pointRead", id: pickKey() };
    if (p < 0.40) return { op: "rangeRead", g: int(0, GROUPS - 1) };
    if (p < 0.50) return { op: "wideRead" };
    if (p < 0.80) return { op: "pointWrite", id: pickKey(), delta: int(1, 9), replace: rnd() < 0.2 };
    return { op: "multiWrite", ids: pickTwoKeys(), delta: int(1, 9) };
  };

  const THINK_POOL = [0, 0, 10, 30, 80, 180, 350] as const;
  const units: UnitSpec[] = [];
  const numUnits = int(5, 11);

  const makeTrigger = (maxUnitId: number): TriggerSpec => {
    const openTxns = units.filter((u) => u.id < maxUnitId && u.op.kind === "txn");
    const r = rnd();
    if (maxUnitId === 0 || r < 0.35) {
      return { kind: "at", ms: int(0, 450) };
    }
    if (openTxns.length > 0 && r < 0.68) {
      const target = pick(openTxns);
      const stmts = target.op.kind === "txn" ? target.op.stmts.length : 1;
      return { kind: "afterStmt", unitId: target.id, stmtIdx: int(0, stmts - 1), delayMs: pick([0, 10, 30, 80, 180]) };
    }
    const target = units[int(0, maxUnitId - 1)]!;
    return { kind: "afterUnit", unitId: target.id, delayMs: pick([0, 10, 30, 80, 180]) };
  };

  for (let id = 0; id < numUnits; id++) {
    const client = int(0, numClients - 1);
    const trigger = makeTrigger(id);
    if (rnd() < 0.38) {
      units.push({
        id,
        client,
        trigger,
        op: { kind: "auto", stmt: makeStmt(), retries: 4 },
      });
    } else {
      const driver = pick(["sql", "sql", "baton", "object"] as const);
      const immediate = driver !== "object" && rnd() < 0.55;
      const stmtCount = int(1, 4);
      const stmts: TxnStmtSpec[] = Array.from({ length: stmtCount }, () => ({
        stmt: makeStmt(),
        thinkMs: pick(THINK_POOL),
      }));
      const end = rnd() < 0.72 ? "COMMIT" : "ROLLBACK";
      const resendCommit =
        driver === "baton" && end === "COMMIT" && rnd() < 0.35
          ? { delayMs: pick([0, 20, 100, 250]), staleCatalog: rnd() < 0.5 }
          : undefined;
      units.push({
        id,
        client,
        trigger,
        op: { kind: "txn", driver, immediate, stmts, end, ...(resendCommit ? { resendCommit } : {}) },
      });
    }
  }

  // 範囲の移動 (1..5 回): split / chain / return を同じ DAG トリガ空間に配置する。
  const numMoves = int(1, 5);
  const moves: MoveSpec[] = [];
  for (let id = 0; id < numMoves; id++) {
    const p = rnd();
    const kind: MoveSpec["kind"] = p < 0.45 ? "split" : p < 0.75 ? "chain" : "return";
    moves.push({
      id,
      trigger: makeTrigger(units.length),
      kind,
      whole: rnd() < 0.48,
      sourcePick: rnd(),
      focusKey: pickKey(),
    });
  }

  // 網の遅れ (0..3 個): control と moved の両方に適用する (pull/ack 等は moved のみ発火)。
  const METHOD_GROUPS: (keyof ShardApi)[][] = [
    ["finalize", "abort"],
    ["unlock"],
    ["exec"],
    ["prepare", "commit"],
    ["queryTxn"],
    ["pull"],
    ["ack"],
    ["history", "historyRead"],
  ];
  const DELAY_POOL = [40, 100, 250, 550, 1000] as const;
  const numDelays = int(0, 3);
  const delays: DelayRule[] = [];
  for (let id = 0; id < numDelays; id++) {
    delays.push({
      id,
      methods: pick(METHOD_GROUPS),
      side: rnd() < 0.65 ? "gate" : "reply",
      delayMs: pick(DELAY_POOL),
      maxHits: int(1, 3),
      afterMs: rnd() < 0.5 ? 0 : int(10, 250),
    });
  }

  // 背景/転送 RPC の喪失 (0..2 個)。
  const DROP_METHODS: (keyof ShardApi)[] = ["finalize", "abort", "ack", "pull", "unlock"];
  const numDrops = rnd() < 0.55 ? 0 : int(1, 2);
  const drops: DropRule[] = [];
  for (let id = 0; id < numDrops; id++) {
    drops.push({
      id,
      method: pick(DROP_METHODS),
      nth: int(0, 1),
    });
  }

  // 初期シャードの再起動 (0..1 回、まれに 2 回)。
  const numRestarts = rnd() < 0.62 ? 0 : rnd() < 0.85 ? 1 : 2;
  const restarts: RestartRule[] = [];
  for (let id = 0; id < numRestarts; id++) {
    restarts.push({
      id,
      shardIdx: int(0, initialShards - 1),
      trigger: makeTrigger(units.length),
    });
  }

  return {
    seed,
    initialShards,
    numClients,
    skewMs,
    jitterMaxMs,
    initialValues,
    activeKeys,
    units,
    moves,
    delays,
    drops,
    restarts,
  };
}

/** トリガの解決を管理するイベントラッチ。 */
class Signals {
  private map = new Map<string, { promise: Promise<void>; resolve: () => void; done: boolean }>();
  private get(k: string) {
    let e = this.map.get(k);
    if (!e) {
      let resolve!: () => void;
      const promise = new Promise<void>((r) => (resolve = r));
      e = { promise, resolve, done: false };
      this.map.set(k, e);
    }
    return e;
  }
  fire(k: string): void {
    const e = this.get(k);
    if (!e.done) {
      e.done = true;
      e.resolve();
    }
  }
  wait(k: string): Promise<void> {
    return this.get(k).promise;
  }
  async waitTrigger(c: SimCluster, t: TriggerSpec): Promise<void> {
    if (t.kind === "at") {
      if (t.ms > 0) await c.sleep(t.ms);
      return;
    }
    const key = t.kind === "afterUnit" ? `u:${t.unitId}` : `s:${t.unitId}:${t.stmtIdx}`;
    await this.wait(key);
    if (t.delayMs > 0) await c.sleep(t.delayMs);
  }
}

/** Hrana の応答の行を Value[][] に変換する。 */
function hranaRows(res: { response?: { result?: { rows?: { type?: string; value?: string | number | null }[][] } } }): Value[][] {
  const rows = res.response?.result?.rows ?? [];
  return rows.map((row) =>
    row.map((cell) => {
      if (!cell || cell.type === "null" || cell.value === undefined || cell.value === null) return null;
      if (cell.type === "integer") return Number(cell.value);
      if (cell.type === "float") return Number(cell.value);
      return cell.value as Value;
    }),
  );
}

/** 1 回のシミュレーション (control または moved) を実行し、全トレースを返す。 */
export async function runSingle(
  script: MoveMetaScript,
  mode: "control" | "moved",
  bundle: FaultBundle = {},
): Promise<RunTrace> {
  // この実行の検査収集を隔離するため、開始前の長さを控える。
  const preTiling = allTilingProblems.length;
  const preSpan = allSpanEscapes.length;
  const preWrite = allWriteEscapes.length;

  const shardSkew = new Map<string, number>();
  const skewFor = (id: string) => {
    if (!shardSkew.has(id)) {
      const m = /^s(\d+)$/.exec(id);
      const idx = m ? Number(m[1]) % script.skewMs.length : 0;
      shardSkew.set(id, script.skewMs[idx] ?? 0);
    }
    return shardSkew.get(id)!;
  };

  const c = new SimCluster({
    shards: script.initialShards,
    seed: script.seed,
    skewMs: skewFor,
    ...(bundle.faults ? { faults: bundle.faults } : {}),
    ...(bundle.clientFaults ? { clientFaults: bundle.clientFaults } : {}),
  });

  // 初期スキーマと初期行を投入 (この間は遅延・喪失・jitter なし)。
  const admin = new Db(c);
  await admin.ddl(DDL[0]!);
  const initValuesSql = script.initialValues.map((v, i) => `(${i + 1}, ${i % GROUPS}, ${v})`).join(", ");
  await admin.query(`INSERT INTO a(id, g, v) VALUES ${initValuesSql}`);
  await c.settle();

  // 負荷開始後の網制御を設定する。
  const netRnd = prng((script.seed * 65537 + 19) >>> 0);
  if (script.jitterMaxMs > 0) {
    c.net.jitter = () => netRnd() * script.jitterMaxMs;
  }

  const workloadStartMs = c.time;
  const delayCounts = script.delays.map(() => 0);
  const delayHits: DelayHit[] = [];
  const dropSeen = script.drops.map(() => 0);
  const dropHits: DropHit[] = [];

  let phase2Forwards = 0;
  let phase2Capped = false;
  let lockForwards = 0;
  let lockForwardCapped = false;
  let draining = false;

  const isPhase2Forward = (m: Rpc) =>
    (m.method === "finalize" || m.method === "abort") &&
    m.req !== null &&
    typeof m.req === "object" &&
    (m.req as { pieces?: unknown }).pieces !== undefined;
  const isLockForward = (m: Rpc) =>
    (m.method === "renew" || m.method === "unlock") &&
    m.req !== null &&
    typeof m.req === "object" &&
    (m.req as { via?: unknown }).via !== undefined;

  c.net.gate = (m) => {
    if (draining) return undefined;
    const rel = c.time - workloadStartMs;
    for (let i = 0; i < script.delays.length; i++) {
      const r = script.delays[i]!;
      if (r.side !== "gate" || rel < r.afterMs || delayCounts[i]! >= r.maxHits) continue;
      if (!r.methods.includes(m.method)) continue;
      delayCounts[i]!++;
      delayHits.push({ ruleId: r.id, method: m.method, side: "gate", from: m.from, to: m.to, atMs: c.time, delayMs: r.delayMs });
      return c.sleep(r.delayMs);
    }
    return undefined;
  };

  c.net.reply = (m) => {
    if (draining) return undefined;
    const rel = c.time - workloadStartMs;
    for (let i = 0; i < script.delays.length; i++) {
      const r = script.delays[i]!;
      if (r.side !== "reply" || rel < r.afterMs || delayCounts[i]! >= r.maxHits) continue;
      if (!r.methods.includes(m.method)) continue;
      delayCounts[i]!++;
      delayHits.push({ ruleId: r.id, method: m.method, side: "reply", from: m.from, to: m.to, atMs: c.time, delayMs: r.delayMs });
      return c.sleep(r.delayMs);
    }
    return undefined;
  };

  c.net.drop = (m) => {
    if (isPhase2Forward(m)) {
      if (++phase2Forwards > PHASE2_FORWARD_CAP) {
        phase2Capped = true;
        return true;
      }
    }
    if (isLockForward(m)) {
      if (++lockForwards > LOCK_FORWARD_CAP) {
        lockForwardCapped = true;
        return true;
      }
    }
    if (draining) return false;
    for (let i = 0; i < script.drops.length; i++) {
      const r = script.drops[i]!;
      if (m.method !== r.method) continue;
      const n = dropSeen[i]!++;
      if (n === r.nth) {
        const req = m.req as { txn?: string } | null;
        dropHits.push({ ruleId: r.id, method: m.method, from: m.from, to: m.to, atMs: c.time, txn: req?.txn });
        return true;
      }
    }
    return false;
  };

  const signals = new Signals();
  const unitTraces: UnitTrace[] = new Array(script.units.length);
  const history: TxnRecord[] = [];
  let tick = 0;
  let nextRecId = 1;

  // 初期データを SQLite 再生の前提として先頭に積む。
  history.push({
    id: 0,
    statements: [{ shape: "W seed", sql: `INSERT INTO a(id, g, v) VALUES ${initValuesSql}`, params: [], values: [], changes: INITIAL_ROWS }],
    outcome: "committed",
    at: 0,
    readOnly: false,
    start: 0,
    end: 0,
    shards: new Set(c.shardIds),
  });

  // 各単位が実行されたときのシャード・commit_ts 観測用ラッパ。
  const trackedCluster = (
    shards: Set<string>,
    onFirst: (s: string) => void,
    onTs: (kind: "commit" | "read", ts: Ts, txn?: string) => void,
  ): Cluster =>
    withOverrides(c, {
      shard: (id: string) => {
        shards.add(id);
        onFirst(id);
        const real = c.shard(id);
        return new Proxy(real, {
          get: (target, prop: keyof ShardApi) => {
            const fn = target[prop] as (req: unknown) => Promise<unknown>;
            return async (req: unknown) => {
              const out = await fn.call(target, req);
              if (out && typeof out === "object") {
                const q = req as { txn?: string; lock?: { txn?: string } } | null;
                const tid = q?.txn ?? q?.lock?.txn;
                if ((prop === "commit" || prop === "commitLocal") && (out as { ok?: boolean; c?: Ts }).ok === true) {
                  onTs("commit", (out as { c: Ts }).c, tid);
                } else if (prop === "exec" || prop === "execAuto") {
                  const res = out as { T?: Ts; F?: Ts; hlc?: Ts };
                  const t = res.F ?? res.T;
                  if (t !== undefined) onTs("read", t, tid);
                }
              }
              return out;
            };
          },
        });
      },
    });

  // 各単位の実行関数。
  const runUnit = async (u: UnitSpec): Promise<void> => {
    try {
      await signals.waitTrigger(c, u.trigger);
      const startMs = c.time;
      const startTick = ++tick;
      const shards = new Set<string>();
      const firstShards = new Set<string>();
      let firstStmtDone = false;
      let observedCommitTs: Ts | undefined;
      let observedMaxReadTs: Ts | undefined;
      let observedTxnId: string | undefined;

      const cluster = trackedCluster(
        shards,
        (s) => {
          if (!firstStmtDone) firstShards.add(s);
        },
        (kind, ts, tid) => {
          if (tid && !observedTxnId) observedTxnId = tid.split("#")[0];
          if (kind === "commit") observedCommitTs = ts;
          else if (observedMaxReadTs === undefined || ts > observedMaxReadTs) observedMaxReadTs = ts;
        },
      );

      const stmtsTrace: StmtTrace[] = [];
      const stmtRecords: StatementRecord[] = [];
      const lockedAt: Record<number, number> = {};
      const readKeys = new Set<number>();
      const writeKeys = new Set<number>();
      const readGroups = new Set<number>();
      let readWide = false;
      let lastActivityMs = startMs;

      const recordKeys = (s: StmtSpec) => {
        const r = keysReadBy(s);
        for (const k of r.keys) readKeys.add(k);
        for (const g of r.groups) readGroups.add(g);
        if (r.wide) readWide = true;
        for (const k of keysWrittenBy(s)) writeKeys.add(k);
      };

      if (u.op.kind === "auto") {
        const s = u.op.stmt;
        recordKeys(s);
        const { sql, params, write, shape } = sqlOf(s);
        const stStart = c.time;
        const spanStart = ++tick;
        let outcome: ErrorKind = "ok";
        let error: string | undefined;
        let rows: Value[][] | undefined;
        let changes: number | undefined;
        let ts: Ts | undefined;
        try {
          const res = await new Db(cluster, { retries: u.op.retries }).query(sql, params);
          rows = asNumbers(res.values);
          changes = write ? res.changes : undefined;
          ts = res.ts;
        } catch (e) {
          error = e instanceof Error ? e.message : String(e);
          outcome = classifyError(error);
        }
        firstStmtDone = true;
        const stEnd = c.time;
        const spanEnd = ++tick;
        lastActivityMs = stEnd;
        stmtsTrace.push({
          unitId: u.id,
          stmtIdx: 0,
          label: shape,
          spec: s,
          outcome,
          error,
          rows,
          changes,
          startMs: stStart,
          endMs: stEnd,
          durationMs: stEnd - stStart,
        });
        stmtRecords.push({
          shape,
          sql,
          params,
          ...(error !== undefined ? { error } : { values: rows, ...(changes !== undefined ? { changes } : {}) }),
          span: [spanStart, spanEnd],
        });
        signals.fire(`s:${u.id}:0`);

        const committed = outcome === "ok";
        const readOnly = !write || (changes ?? 0) === 0;
        const at = committed ? (ts ?? observedCommitTs ?? observedMaxReadTs) : undefined;
        history.push({
          id: nextRecId++,
          statements: stmtRecords,
          outcome: committed ? "committed" : "aborted",
          at,
          readOnly,
          start: startTick,
          end: ++tick,
          shards,
          firstShards,
        });
        unitTraces[u.id] = {
          unitId: u.id,
          client: u.client,
          driver: "auto",
          immediate: false,
          endKind: "auto",
          startMs,
          endMs: stEnd,
          durationMs: stEnd - startMs,
          stmts: stmtsTrace,
          endOutcome: outcome,
          endError: error,
          endStartMs: stStart,
          endEndMs: stEnd,
          endDurationMs: stEnd - stStart,
          lockedAt,
          lastActivityMs,
          readKeys: [...readKeys],
          writeKeys: [...writeKeys],
          readWide,
          readGroups: [...readGroups],
          committed,
          commitTs: at,
          txnId: observedTxnId,
        };
        return;
      }

      // 対話的な取引 (sql / baton / object)。
      const op = u.op;
      let txOpen = true;
      let hadWrite = false;
      let baton: string | null = null;
      let sqlDb: Db | null = null;
      let objTx: Txn | null = null;
      let staleCatForResend = op.resendCommit?.staleCatalog ? await c.catalog() : undefined;

      try {
        if (op.driver === "sql") {
          sqlDb = new Db(cluster, { retries: 0 });
          await sqlDb.query(op.immediate ? "BEGIN IMMEDIATE" : "BEGIN");
        } else if (op.driver === "object") {
          objTx = await new Db(cluster, { retries: 0 }).begin();
        } else {
          const res = await handlePipeline(
            { baton: null, requests: [{ type: "execute", stmt: { sql: op.immediate ? "BEGIN IMMEDIATE" : "BEGIN" } }] } as unknown as PipelineReq,
            async (tok) => new Db(cluster, { token: tok, retries: 0 }),
          );
          baton = res.baton;
          if (res.results[0]?.type === "error") throw new Error(res.results[0].error?.message ?? "BEGIN failed");
        }
      } catch (e) {
        txOpen = false;
        const msg = e instanceof Error ? e.message : String(e);
        const now = c.time;
        for (let k = 0; k < op.stmts.length; k++) signals.fire(`s:${u.id}:${k}`);
        unitTraces[u.id] = {
          unitId: u.id,
          client: u.client,
          driver: op.driver,
          immediate: op.immediate,
          endKind: op.end,
          startMs,
          endMs: now,
          durationMs: now - startMs,
          stmts: [],
          endOutcome: classifyError(msg),
          endError: msg,
          endStartMs: startMs,
          endEndMs: now,
          endDurationMs: now - startMs,
          lockedAt,
          lastActivityMs: now,
          readKeys: [],
          writeKeys: [],
          readWide: false,
          readGroups: [],
          committed: false,
          txnId: observedTxnId,
        };
        return;
      }

      let abortedMidway = false;
      for (let k = 0; k < op.stmts.length; k++) {
        const stSpec = op.stmts[k]!;
        if (k > 0 && stSpec.thinkMs > 0) await c.sleep(stSpec.thinkMs);
        recordKeys(stSpec.stmt);
        const { sql, params, write, shape } = sqlOf(stSpec.stmt);
        const stStart = c.time;
        const spanStart = ++tick;
        let outcome: ErrorKind = "ok";
        let error: string | undefined;
        let rows: Value[][] | undefined;
        let changes: number | undefined;

        if (!abortedMidway && txOpen) {
          try {
            if (op.driver === "sql") {
              const res = await sqlDb!.query(sql, params);
              rows = asNumbers(res.values);
              changes = write ? res.changes : undefined;
            } else if (op.driver === "object") {
              const res = await objTx!.query(sql, params);
              rows = asNumbers(res.values);
              changes = write ? res.changes : undefined;
            } else {
              const res = await handlePipeline(
                { baton, requests: [{ type: "execute", stmt: { sql: inlineSql(stSpec.stmt) } }] } as unknown as PipelineReq,
                async (tok) => new Db(cluster, { token: tok, retries: 0 }),
              );
              baton = res.baton;
              const r0 = res.results[0] as { type: string; response?: { result?: { rows?: { type?: string; value?: string | number | null }[][]; affected_row_count?: number } }; error?: { message: string } };
              if (r0.type === "error") throw new Error(r0.error?.message ?? "hrana error");
              rows = hranaRows(r0);
              changes = write ? (r0.response?.result?.affected_row_count ?? 0) : undefined;
            }
            if (write && (changes ?? 0) > 0) hadWrite = true;
            const stNow = c.time;
            for (const lk of stmtTakesLock(stSpec.stmt, op.driver, op.immediate)) {
              if (lockedAt[lk] === undefined) lockedAt[lk] = stNow;
            }
          } catch (e) {
            error = e instanceof Error ? e.message : String(e);
            outcome = classifyError(error);
            // 取引途中の競合・再起動・禁止エラーでも、残りの文は流さず終わりへ進む。
            abortedMidway = true;
          }
        } else {
          outcome = "conflict";
          error = "skipped after earlier statement failure";
        }

        if (k === 0) firstStmtDone = true;
        const stEnd = c.time;
        const spanEnd = ++tick;
        lastActivityMs = stEnd;
        stmtsTrace.push({
          unitId: u.id,
          stmtIdx: k,
          label: shape,
          spec: stSpec.stmt,
          outcome,
          error,
          rows,
          changes,
          startMs: stStart,
          endMs: stEnd,
          durationMs: stEnd - stStart,
        });
        if (!abortedMidway) {
          stmtRecords.push({
            shape,
            sql,
            params,
            values: rows,
            ...(changes !== undefined ? { changes } : {}),
            span: [spanStart, spanEnd],
          });
        }
        signals.fire(`s:${u.id}:${k}`);
      }

      // 取引の終わり (COMMIT または ROLLBACK)。途中失敗していたら ROLLBACK でロックを放す。
      const doCommit = op.end === "COMMIT" && !abortedMidway;
      const preCommitBaton = baton;
      const endStartMs = c.time;
      let endOutcome: ErrorKind = "ok";
      let endError: string | undefined;
      let commitTs: Ts | undefined;

      if (txOpen) {
        try {
          if (op.driver === "sql") {
            const cur = (sqlDb as unknown as { current: Txn | null }).current;
            const curT = cur?.T;
            await sqlDb!.query(doCommit ? "COMMIT" : "ROLLBACK");
            if (doCommit) {
              commitTs = observedCommitTs ?? observedMaxReadTs ?? curT;
            }
          } else if (op.driver === "object") {
            if (doCommit) {
              await objTx!.commit();
              commitTs = observedCommitTs ?? objTx!.T ?? observedMaxReadTs;
            } else {
              await objTx!.unlockAll();
            }
          } else {
            const res = await handlePipeline(
              { baton: preCommitBaton, requests: [{ type: "execute", stmt: { sql: doCommit ? "COMMIT" : "ROLLBACK" } }] } as unknown as PipelineReq,
              async (tok) => new Db(cluster, { token: tok, retries: 0 }),
            );
            baton = res.baton;
            const r0 = res.results[0] as { type: string; error?: { message: string } };
            if (r0.type === "error") throw new Error(r0.error?.message ?? "end failed");
            if (doCommit) {
              commitTs = observedCommitTs ?? observedMaxReadTs;
            }
          }
        } catch (e) {
          endError = e instanceof Error ? e.message : String(e);
          endOutcome = classifyError(endError);
          if (op.driver === "object" && doCommit) {
            await objTx!.unlockAll().catch(() => undefined);
          }
        }
      }
      const endEndMs = c.time;

      // Hrana baton の COMMIT 再送 (応答喪失後の同一 baton 再送)。
      let resend: UnitTrace["resend"];
      if (op.driver === "baton" && op.resendCommit && doCommit && preCommitBaton !== null) {
        if (op.resendCommit.delayMs > 0) await c.sleep(op.resendCommit.delayMs);
        const rStart = c.time;
        let rOut: ErrorKind = "ok";
        let rErr: string | undefined;
        try {
          const catOpt = staleCatForResend;
          const res = await handlePipeline(
            { baton: preCommitBaton, requests: [{ type: "execute", stmt: { sql: "COMMIT" } }] } as unknown as PipelineReq,
            async (tok) => new Db(cluster, { token: tok, retries: 0, ...(catOpt ? { catalog: catOpt } : {}) }),
          );
          const r0 = res.results[0] as { type: string; error?: { message: string } };
          if (r0.type === "error") throw new Error(r0.error?.message ?? "resend failed");
        } catch (e) {
          rErr = e instanceof Error ? e.message : String(e);
          rOut = classifyError(rErr);
        }
        const rEnd = c.time;
        resend = { outcome: rOut, error: rErr, startMs: rStart, endMs: rEnd, durationMs: rEnd - rStart };
      }

      const committed = doCommit && endOutcome === "ok";
      if (committed && stmtRecords.length > 0) {
        history.push({
          id: nextRecId++,
          statements: stmtRecords,
          outcome: "committed",
          at: commitTs ?? observedMaxReadTs,
          readOnly: !hadWrite,
          start: startTick,
          end: ++tick,
          shards,
          firstShards,
        });
      }

      const firstFailure = abortedMidway ? stmtsTrace.find((x) => x.outcome !== "ok") : undefined;
      unitTraces[u.id] = {
        unitId: u.id,
        client: u.client,
        driver: op.driver,
        immediate: op.immediate,
        endKind: op.end,
        startMs,
        endMs: resend ? resend.endMs : endEndMs,
        durationMs: (resend ? resend.endMs : endEndMs) - startMs,
        stmts: stmtsTrace,
        endOutcome: firstFailure ? firstFailure.outcome : endOutcome,
        endError: firstFailure ? firstFailure.error : endError,
        endStartMs,
        endEndMs,
        endDurationMs: endEndMs - endStartMs,
        resend,
        lockedAt,
        lastActivityMs: endEndMs,
        readKeys: [...readKeys],
        writeKeys: [...writeKeys],
        readWide,
        readGroups: [...readGroups],
        committed,
        commitTs,
        txnId: observedTxnId,
      };
    } finally {
      signals.fire(`u:${u.id}`);
      if (u.op.kind === "txn") {
        for (let k = 0; k < u.op.stmts.length; k++) signals.fire(`s:${u.id}:${k}`);
      }
    }
  };

  // 範囲の移動タスク (moved のみ)。
  const moveEvents: MoveEvent[] = [];
  let nextShardNum = script.initialShards;
  const everOwned = new Set<string>(c.shardIds);
  const receivedFromMove = new Set<string>();
  let moveQueue = Promise.resolve();

  const runMove = async (m: MoveSpec): Promise<void> => {
    await signals.waitTrigger(c, m.trigger);
    // 移動は Meta の条件 (moves-overlap / child-owns) に従うため、直列に計画・実行する。
    const task = moveQueue.then(async () => {
      const cat = await c.catalog();
      const openMoves = await c.moves();
      const busyShards = new Set<string>();
      for (const om of openMoves) {
        busyShards.add(om.from);
        busyShards.add(om.to);
      }
      const ownedShards = shardsOf(cat.routing).filter((s) => !busyShards.has(s));
      if (ownedShards.length === 0) return;

      // 移動先の決定: return は過去に範囲を持っていた空きシャード、split/chain は新しいシャード。
      const emptyFormer = [...everOwned].filter((s) => !shardsOf(cat.routing).includes(s) && !busyShards.has(s));
      let from: string;
      let to: string;
      let actualKind = m.kind;

      if (m.kind === "return" && emptyFormer.length > 0) {
        to = emptyFormer[Math.floor(m.sourcePick * emptyFormer.length)]!;
        const candidates = ownedShards.filter((s) => s !== to);
        if (candidates.length === 0) return;
        const focusOwner = ownerOf(cat.routing, key(m.focusKey));
        from = candidates.includes(focusOwner) ? focusOwner : candidates[Math.floor(m.sourcePick * candidates.length)]!;
      } else if (m.kind === "chain") {
        const chainSources = ownedShards.filter((s) => receivedFromMove.has(s));
        const pool = chainSources.length > 0 ? chainSources : ownedShards;
        const focusOwner = ownerOf(cat.routing, key(m.focusKey));
        from = pool.includes(focusOwner) ? focusOwner : pool[Math.floor(m.sourcePick * pool.length)]!;
        to = `s${nextShardNum++}`;
        if (chainSources.length === 0) actualKind = "split";
      } else {
        actualKind = "split";
        const focusOwner = ownerOf(cat.routing, key(m.focusKey));
        from = ownedShards.includes(focusOwner) ? focusOwner : ownedShards[Math.floor(m.sourcePick * ownedShards.length)]!;
        to = `s${nextShardNum++}`;
      }

      const regs = regionsOf(cat.routing, from);
      if (regs.length === 0) return;
      const focusTok = token(m.focusKey);
      const reg = regs.find((x) => focusTok >= x.start && focusTok < x.end) ?? regs[0]!;
      let range: Interval;
      const slots = Math.floor((reg.end - reg.start) / SUBSLOTS);
      if (m.whole || slots < 2) {
        range = { start: reg.start, end: reg.end };
      } else {
        const focusSlot = Math.floor(focusTok / SUBSLOTS) * SUBSLOTS;
        if (focusSlot > reg.start && focusSlot < reg.end) {
          range = { start: focusSlot, end: reg.end };
        } else {
          const mid = reg.start + Math.floor(slots / 2) * SUBSLOTS;
          range = { start: mid, end: reg.end };
        }
      }

      const startMs = c.time;
      let status = "ok";
      try {
        await split(c, from, to, { range });
        for (let k = 0; k < 200 && (await c.moves()).length > 0; k++) await c.sleep(25);
        everOwned.add(to);
        receivedFromMove.add(to);
      } catch (e) {
        status = e instanceof Error ? e.message : String(e);
      }
      moveEvents.push({ moveId: m.id, kind: actualKind, from, to, range, startMs, endMs: c.time, status });
    });
    moveQueue = task.catch(() => undefined);
    await task;
  };

  // シャード再起動タスク (control と moved の両方で実行)。
  const restarts: { shard: string; atMs: number }[] = [];
  const runRestart = async (r: RestartRule): Promise<void> => {
    await signals.waitTrigger(c, r.trigger);
    const id = `s${r.shardIdx}`;
    if (!c.cores.has(id)) return;
    restarts.push({ shard: id, atMs: c.time });
    c.restart(id);
  };

  let stalledError: string | undefined;
  const work = async () => {
    const tasks: Promise<void>[] = [
      ...script.units.map((u) => runUnit(u)),
      ...(mode === "moved" ? script.moves.map((m) => runMove(m)) : []),
      ...script.restarts.map((r) => runRestart(r)),
    ];
    await Promise.all(tasks);
    // 後始末: 網の遅延と喪失を外し、進行中の移動と背景処理を閉じる。
    draining = true;
    for (let k = 0; k < 100 && (await c.moves()).length > 0; k++) {
      await c.fireAlarms();
      await c.sleep(50);
    }
    await c.settle();
  };

  try {
    await Promise.race([work(), c.stalled(STALL_MS, STALL_STEPS)]);
  } catch (e) {
    stalledError = e instanceof Error ? e.message : String(e);
  }

  let quiescent: string[] = [];
  let finalRows: Value[][] = [];
  if (!stalledError) {
    try {
      quiescent = await Promise.race([quiescentProblems(c), c.stalled(20_000, 15_000)]);
    } catch (e) {
      quiescent = [`drain stalled: ${e instanceof Error ? e.message : String(e)}`];
    }
    try {
      const res = await new Db(c).query("SELECT id, g, v FROM a ORDER BY id");
      finalRows = asNumbers(res.values);
    } catch (e) {
      quiescent.push(`final scan failed: ${e instanceof Error ? e.message : String(e)}`);
    }
  }

  // 直列再生 + 実時間順序の検査。
  const rep = replay(DDL, history);
  const replayProblems = [...rep.problems];

  // 最終全表読みが直列再生の最終状態と一致するかを確かめる。
  if (!stalledError && finalRows.length > 0) {
    const checkHist: TxnRecord[] = [
      ...history,
      {
        id: nextRecId++,
        statements: [
          {
            shape: "R final",
            sql: "SELECT id, g, v FROM a ORDER BY id",
            params: [],
            values: finalRows,
          },
        ],
        outcome: "committed",
        at: Number.MAX_SAFE_INTEGER / 2,
        readOnly: true,
        start: ++tick,
        end: ++tick,
        shards: new Set(c.shardIds),
      },
    ];
    const finalRep = replay(DDL, checkHist);
    for (const p of finalRep.problems) {
      if (!replayProblems.includes(p)) replayProblems.push(`final state mismatch: ${p}`);
    }
  }

  // この実行で増えた global 検査結果を回収する (テスト全体へ漏らさない)。
  const tilingProblems = allTilingProblems.splice(preTiling);
  const spanEscapes = allSpanEscapes.splice(preSpan).map((e) => `${e.shard}: ${e.sql}`);
  const writeEscapes = allWriteEscapes.splice(preWrite).map((e) => `${e.shard}: ${e.row} ${e.problem}`);

  return {
    mode,
    units: unitTraces.filter(Boolean),
    history,
    moves: moveEvents,
    delayHits,
    dropHits,
    restarts,
    finalRows,
    quiescent,
    replayProblems,
    tilingProblems,
    spanEscapes,
    writeEscapes,
    phase2Forwards,
    phase2Capped,
    lockForwards,
    lockForwardCapped,
    stalledError,
    totalRpcs: c.net.log.length,
    fingerprint: c.fingerprint(),
  };
}

/** 単位 a の読み書き集合と、単位 b の書き込み集合が重なるか。 */
function writesOverlapUnit(writer: UnitTrace, target: UnitTrace): boolean {
  if (writer.writeKeys.length === 0) return false;
  if (target.readWide) return true;
  const tKeys = new Set([...target.readKeys, ...target.writeKeys]);
  for (const k of writer.writeKeys) {
    if (tKeys.has(k)) return true;
    if (target.readGroups.includes((k - 1) % GROUPS)) return true;
  }
  return false;
}

/** 単位 u の実行中に、別の単位 v の書き込みが重なっていたか (規則 (a) の競合判定)。 */
function overlappingWriters(trace: RunTrace, u: UnitTrace): UnitTrace[] {
  return trace.units.filter((v) => {
    if (v.unitId === u.unitId) return false;
    if (!writesOverlapUnit(v, u)) return false;
    // v が u の終了前に開始し、u の開始後に終了 (またはコミット) していれば重なり得る。
    return v.startMs <= u.endMs && v.endMs >= u.startMs;
  });
}

/**
 * 取引 u の全競合鍵について、u が先行して行ロックを取っており、
 * 再起動も lease 期限切れも非ロック範囲の被書換もなく、後発の書き手に割り込まれてはならない状態だったか。
 */
function shouldBeProtectedByLocks(trace: RunTrace, u: UnitTrace, writers: UnitTrace[]): boolean {
  if (u.driver === "object" || u.driver === "auto") return false;
  // 非ロックの範囲・全表読みがあれば、そこへの書き込みは正当な競合 (docs/sql-language.md:127)。
  if (u.readWide || u.readGroups.length > 0) return false;
  // 非ロックの点読み (BEGIN 非 IMMEDIATE の SELECT) が書き換えられたら正当な競合。
  const lockedKeys = new Set(Object.keys(u.lockedAt).map(Number));
  // 取引中にシャード再起動が起きていればロック喪失は文書化された例外 (docs/sql-language.md:128)。
  if (trace.restarts.some((r) => r.atMs >= u.startMs && r.atMs <= u.endMs)) return false;
  // 文と文の間隔が lease (7500 ms) に近い/超えていれば期限切れし得る (docs/sql-language.md:139)。
  if (u.endMs - u.startMs >= LOCK_TTL_MS - 100) return false;
  for (const v of writers) {
    for (const k of v.writeKeys) {
      if (!u.readKeys.includes(k) && !u.writeKeys.includes(k)) continue;
      const gotLockAt = u.lockedAt[k];
      if (gotLockAt === undefined) return false; // この鍵はロックしていない
      // v が u のロック取得より前に始まっていたら、v の方が古い可能性がある (wound-wait)。
      if (v.startMs <= gotLockAt) return false;
    }
  }
  return lockedKeys.size > 0;
}

/**
 * 規則 (b) の追加待ち時間上限 (ms) を、ソースコードの根拠付きで算出する。
 *   - BASE_MOVE_OVERHEAD_MS = 400 ms (src/client/db.ts:826-827 の pause バックオフ、再送、尋ね、sync)
 *   - 実行区間と重なった移動の pull / listGroups / finishMove に対するスクリプト遅延
 *   - 実行区間と重なったスクリプトの exec / prepare / commit / finalize / abort / queryTxn / history 遅延
 *   - 渡した側の ack 遅延は加算しない (問題 78 の通り ack を待つべきでない)
 */
function extraWaitBoundMs(
  mov: RunTrace,
  startMs: number,
  endMs: number,
  stmtKeys: number[],
  unitId: number,
  isWriteOrLocked: boolean,
  opts: { usesWideWait?: boolean; awaitsUnlock?: boolean } = {},
): { boundMs: number; liveHolder: boolean; droppedUnlock: boolean } {
  let boundMs = BASE_MOVE_OVERHEAD_MS;

  // 実行区間と重なったスクリプト遅延を加算。
  // 全表・範囲の読み (および全表・範囲の検証を含む COMMIT) は受け取り側の drainStep が ack を待つ
  // (src/shard/kernel.ts:1750-1759, 5294) ため ack 遅延を許容する。点読み・点書き込みは fetchStep が
  // ack を非同期 fork する (src/shard/kernel.ts:5189) ため ack 遅延を加算しない。
  // ROLLBACK や失敗した COMMIT は unlockAll() を待つ (src/client/db.ts:4003, 4013) ため unlock 遅延を許容する。
  const MOVE_WAIT_METHODS = new Set<keyof ShardApi>([
    "pull",
    "listGroups",
    "finishMove",
    "history",
    "historyRead",
    ...(opts.usesWideWait ? (["ack"] as const) : []),
  ]);
  const RPC_WAIT_METHODS = new Set<keyof ShardApi>([
    "exec",
    "execAuto",
    "prepare",
    "commit",
    "commitLocal",
    "finalize",
    "abort",
    "queryTxn",
    ...(opts.awaitsUnlock ? (["unlock"] as const) : []),
  ]);
  for (const h of mov.delayHits) {
    if (h.atMs + h.delayMs < startMs || h.atMs > endMs) continue;
    if (MOVE_WAIT_METHODS.has(h.method) || RPC_WAIT_METHODS.has(h.method)) {
      boundMs += h.delayMs;
    }
  }

  // 実行区間と重なった移動が複数回ある場合、移動 1 回あたり 80 ms の基礎コスト (listGroups+pull+finishMove+endMove) を足す。
  const activeMoves = mov.moves.filter((m) => m.startMs <= endMs && m.endMs >= startMs);
  boundMs += activeMoves.length * 80;

  // スクリプトが unlock を落としていた場合 (docs/sql-language.md:141 の文書化された例外)。
  const droppedUnlock = mov.dropHits.some((d) => d.method === "unlock" && d.atMs <= endMs);

  // この文が書く / ロック読みする鍵について、実行中にまだ生きている (未終了の) 他取引がロックを持っていたか。
  let liveHolder = false;
  if (isWriteOrLocked && stmtKeys.length > 0) {
    for (const other of mov.units) {
      if (other.unitId === unitId) continue;
      // other がこの文の開始後にまだ終わっていない (endEndMs > startMs) かつ開始前に始まっていた / 重なっていた。
      if (other.endEndMs <= startMs || other.startMs > endMs) continue;
      for (const k of stmtKeys) {
        if (other.lockedAt[k] !== undefined || other.writeKeys.includes(k)) {
          liveHolder = true;
          break;
        }
      }
      if (liveHolder) break;
    }
  }

  return { boundMs, liveHolder, droppedUnlock };
}

function normRows(rows: Value[][] | undefined): string {
  return JSON.stringify(rows ?? []);
}

/** 1 つの finding が既知の未解決問題 (67, 77, 78, 79, 80) の再現と一致するかを分類する。 */
function classifySingleRunProblem(msg: string, category: Finding["category"]): ProblemClass {
  if (category === "phase2_cycle") return "79";
  if (category === "forbidden_error" && /^stuck: transaction .* is decided but its write .* cannot be applied/i.test(msg)) {
    return "78";
  }
  if (category === "realtime_order") {
    return "77";
  }
  return "unclassified";
}

/** control と moved の 2 つの実行を突き合わせ、規則 (a)(b)(c) で説明できない差をすべて findings に積む。 */
export function compareRuns(script: MoveMetaScript, ctrl: RunTrace, mov: RunTrace): Finding[] {
  const findings: Finding[] = [];

  // ---- 1. 単独不変条件 (control / moved) ----
  for (const run of [ctrl, mov]) {
    const tag = run.mode;
    if (run.phase2Capped) {
      findings.push({
        cls: "79",
        category: "phase2_cycle",
        detail: `[${tag}] forwarded phase 2 RPCs exceeded cap (${run.phase2Forwards} > ${PHASE2_FORWARD_CAP})`,
      });
    }
    if (run.lockForwardCapped) {
      findings.push({
        cls: "unclassified",
        category: "lock_forward_cycle",
        detail: `[${tag}] forwarded lock renew/unlock RPCs exceeded cap (${run.lockForwards} > ${LOCK_FORWARD_CAP})`,
      });
    }
    if (run.stalledError) {
      findings.push({
        cls: run.phase2Capped ? "79" : "unclassified",
        category: "stall",
        detail: `[${tag}] ${run.stalledError}`,
      });
    }
    for (const p of run.tilingProblems) {
      findings.push({ cls: "unclassified", category: "tiling", detail: `[${tag}] ${p}` });
    }
    for (const p of run.spanEscapes) {
      findings.push({ cls: "unclassified", category: "span_escape", detail: `[${tag}] ${p}` });
    }
    for (const p of run.writeEscapes) {
      findings.push({ cls: "unclassified", category: "write_escape", detail: `[${tag}] ${p}` });
    }
    for (const p of run.replayProblems) {
      const isRt = p.startsWith("a read started after a write was acknowledged");
      const isFinal = p.startsWith("final state mismatch:");
      const cat: Finding["category"] = isRt ? "realtime_order" : isFinal ? "final_state" : "serializability";
      // 問題 77 の再現 (test/open/read-after-ack-on-late-participant.test.ts) は、2 文以上の取引の 2 文目以降が
      // 遅れた参加者で確定済み 2PC 書き込みを見落とす形。1 文だけの読み (autocommit や 1 文取引) なら 77 ではない。
      let cls: ProblemClass = classifySingleRunProblem(p, cat);
      if (isRt) {
        const m = /read:\s+txn (\d+)/.exec(p);
        const rec = m ? run.history.find((h) => h.id === Number(m[1])) : undefined;
        if (rec && rec.statements.length <= 1) cls = "unclassified";
      }
      findings.push({ cls, category: cat, detail: `[${tag}] ${p.slice(0, 320)}` });
    }
    if (!run.phase2Capped) {
      for (const q of run.quiescent) {
        findings.push({ cls: "unclassified", category: "quiescent", detail: `[${tag}] ${q}` });
      }
    }

    // 禁止エラー (移動由来の拒否や stuck: など) の検査。
    for (const u of run.units) {
      const checkErr = (kind: ErrorKind, msg: string | undefined, sMs: number, eMs: number, stmtIdx?: number) => {
        if (kind === "ok" || kind === "conflict") return;
        if (kind === "busy_deadline") {
          // docs/sql-language.md:181-187: 範囲が 5 秒動き続けた場合のみ許容。
          const activeMove = run.moves.some((m) => m.startMs <= eMs && m.endMs >= sMs);
          if (eMs - sMs >= STATEMENT_DEADLINE_MS - 10 && activeMove) return;
          findings.push({
            cls: "unclassified",
            category: "forbidden_error",
            unitId: u.unitId,
            stmtIdx,
            detail: `[${tag}] unit ${u.unitId}${stmtIdx !== undefined ? ` stmt ${stmtIdx}` : ""}: StatementBusy without 5s of continuous moves (${eMs - sMs} ms): ${msg}`,
          });
          return;
        }
        if (kind === "fenced") {
          // 規則 (c): スクリプトが実行区間中にシャード再起動を起こした場合の直接の fenced instance のみ許容。
          const restarted = run.restarts.some((r) => r.atMs >= sMs && r.atMs <= eMs);
          if (restarted) return;
        }
        const cls = classifySingleRunProblem(msg ?? "", "forbidden_error");
        findings.push({
          cls,
          category: "forbidden_error",
          unitId: u.unitId,
          stmtIdx,
          detail: `[${tag}] unit ${u.unitId}${stmtIdx !== undefined ? ` stmt ${stmtIdx}` : ""}: forbidden error (${kind}): ${msg}`,
        });
      };

      let stmtFailed = false;
      for (const st of u.stmts) {
        if (st.error === "skipped after earlier statement failure") continue;
        if (st.outcome !== "ok") stmtFailed = true;
        checkErr(st.outcome, st.error, st.startMs, st.endMs, st.stmtIdx);
      }
      if (u.endKind !== "auto" && !stmtFailed) {
        checkErr(u.endOutcome, u.endError, u.endStartMs, u.endEndMs);
      }

      // Hrana baton COMMIT 再送の整合性 (docs/sql-language.md:338-348)。
      if (u.resend) {
        const origOk = u.endOutcome === "ok";
        const resendOk = u.resend.outcome === "ok";
        const readOnlyImm = u.immediate && u.writeKeys.length === 0;
        if (origOk && !resendOk && !readOnlyImm) {
          const restarted = run.restarts.some((r) => r.atMs >= u.resend!.startMs && r.atMs <= u.resend!.endMs);
          if (!(u.resend.outcome === "fenced" && restarted)) {
            findings.push({
              cls: classifySingleRunProblem(u.resend.error ?? "", "forbidden_error"),
              category: "resend_inconsistent",
              unitId: u.unitId,
              detail: `[${tag}] unit ${u.unitId}: baton COMMIT succeeded, but resend failed (${u.resend.outcome}): ${u.resend.error}`,
            });
          }
        }
        if (!origOk && u.endOutcome === "conflict" && resendOk) {
          findings.push({
            cls: "unclassified",
            category: "resend_inconsistent",
            unitId: u.unitId,
            detail: `[${tag}] unit ${u.unitId}: baton COMMIT was refused (${u.endError}), but resend committed`,
          });
        }
      }
    }
  }

  // 既に stall していれば比較の続きは省略する。
  if (ctrl.stalledError || mov.stalledError) return findings;

  // ---- 2. メタモルフィック比較 (moved vs control) ----
  for (let i = 0; i < script.units.length; i++) {
    const cu = ctrl.units.find((x) => x.unitId === i);
    const mu = mov.units.find((x) => x.unitId === i);
    if (!cu || !mu) continue;

    // 2a. 単位全体の結末の比較 (control=ok なのに moved が失敗)。
    if (cu.endOutcome === "ok" && mu.endOutcome !== "ok") {
      // 既に禁止エラーとして報告済みなら重複計上しない。
      const alreadyReported = findings.some((f) => f.unitId === i && f.category === "forbidden_error");
      if (!alreadyReported) {
        if (mu.endOutcome === "conflict") {
          const writers = overlappingWriters(mov, mu);
          const droppedUnlock = mov.dropHits.some((d) => d.method === "unlock" && d.atMs <= mu.endMs);
          const lockWaitTimeout = /lock wait timeout/i.test(mu.endError ?? "");
          if (writers.length === 0 && !(lockWaitTimeout && droppedUnlock)) {
            // 規則 (a) で説明不能: 重なる書き手が 1 つもいないのに conflict!
            findings.push({
              cls: "unclassified",
              category: "outcome_diff",
              unitId: i,
              detail: `unit ${i} (${mu.driver}${mu.immediate ? " IMM" : ""}): control=ok, moved=conflict with no overlapping writer: ${mu.endError}`,
            });
          } else if (writers.length > 0 && shouldBeProtectedByLocks(mov, mu, writers) && !droppedUnlock) {
            // ロック保持者が先発で保護されているべきだったのに conflict (例: locksStayOnMove)!
            findings.push({
              cls: "unclassified",
              category: "outcome_diff",
              unitId: i,
              detail: `unit ${i} (${mu.driver}${mu.immediate ? " IMM" : ""}): lock holder succeeded in control but conflicted in moved despite holding locks before writers [${writers.map((w) => w.unitId).join(",")}]: ${mu.endError}`,
            });
          }
        } else if (mu.endOutcome === "fenced") {
          // fenced は上の単独検査で再起動窓のみ許容済み。
        } else if (mu.endOutcome === "busy_deadline") {
          // busy_deadline も上の単独検査で 5 秒継続移動のみ許容済み。
        } else {
          findings.push({
            cls: "unclassified",
            category: "outcome_diff",
            unitId: i,
            detail: `unit ${i}: control=ok, moved=${mu.endOutcome}: ${mu.endError}`,
          });
        }
      }
    }

    // 2b. 文ごとの比較 (結末・行・仮想時間)。
    const maxStmts = Math.min(cu.stmts.length, mu.stmts.length);
    for (let k = 0; k < maxStmts; k++) {
      const cs = cu.stmts[k]!;
      const ms = mu.stmts[k]!;
      if (ms.error === "skipped after earlier statement failure") continue;

      const spec = ms.spec;
      const stmtKeys = spec ? [...new Set([...keysReadBy(spec).keys, ...keysWrittenBy(spec)])] : [];
      const isWriteOrLocked = spec !== undefined && (keysWrittenBy(spec).length > 0 || (mu.immediate && spec.op === "pointRead"));

      // 競合のない文の行・変更行数の厳密一致検査。
      if (cs.outcome === "ok" && ms.outcome === "ok" && spec) {
        const ctrlWriters = overlappingWriters(ctrl, cu);
        const movWriters = overlappingWriters(mov, mu);
        // この単位と重なる書き手が両方に無く、かつ先行して終わった書き手の確定集合も同一なら、行は完全一致する。
        const noRace = ctrlWriters.length === 0 && movWriters.length === 0;
        const priorWritesSame =
          noRace &&
          ctrl.units.every((x) => {
            if (x.unitId === i || !writesOverlapUnit(x, cu)) return true;
            const mx = mov.units.find((y) => y.unitId === x.unitId);
            return mx !== undefined && x.committed === mx.committed && (x.endMs < cs.startMs) === (mx.endMs < ms.startMs);
          });
        if (priorWritesSame) {
          if (normRows(cs.rows) !== normRows(ms.rows) || cs.changes !== ms.changes) {
            findings.push({
              cls: "unclassified",
              category: "row_diff",
              unitId: i,
              stmtIdx: k,
              detail: `unit ${i} stmt ${k} (${ms.label}): conflict-free rows differ: control=${normRows(cs.rows)} (ch=${cs.changes}), moved=${normRows(ms.rows)} (ch=${ms.changes})`,
            });
          }
        }
      }

      // 仮想時間の比較 (規則 (b): 有界な追加待ち時間を超えた待ち)。
      const extraMs = ms.durationMs - cs.durationMs;
      const usesWideWait = spec !== undefined && (spec.op === "wideRead" || spec.op === "rangeRead");
      const { boundMs, liveHolder, droppedUnlock } = extraWaitBoundMs(mov, ms.startMs, ms.endMs, stmtKeys, i, isWriteOrLocked, { usesWideWait });
      if (extraMs > boundMs && !liveHolder && !droppedUnlock) {
        // もし moved でロック待ちタイムアウトしていたら、待ち finding として明確に報告する。
        findings.push({
          cls: "unclassified",
          category: "wait_excess",
          unitId: i,
          stmtIdx: k,
          detail: `unit ${i} stmt ${k} (${ms.label}): moved took ${ms.durationMs} ms vs control ${cs.durationMs} ms (+${extraMs} ms > bound ${boundMs} ms) with no live lock holder (outcome=${ms.outcome}${ms.error ? `: ${ms.error}` : ""})`,
        });
      }

      // ロックの素通り検査: control では先発ロック保持者を待ったのに、moved では保持者が COMMIT/ROLLBACK を始める前に素通りした。
      if (isWriteOrLocked && ms.outcome === "ok" && stmtKeys.length > 0 && cs.durationMs - ms.durationMs > 50) {
        for (const holder of mov.units) {
          if (holder.unitId === i || holder.driver === "object" || holder.driver === "auto") continue;
          // 保持者がこの文の開始前にロックを獲得し、文が終わった時点でもまだ COMMIT/ROLLBACK に入っていなかった。
          const heldBefore = stmtKeys.some((keyId) => holder.lockedAt[keyId] !== undefined && holder.lockedAt[keyId]! <= ms.startMs);
          if (!heldBefore) continue;
          if (ms.endMs < holder.endStartMs - 5) {
            // 保持者が再起動や lease 切れでロックを失っていたなら例外 (docs/sql-language.md:128,139)。
            const restarted = mov.restarts.some((r) => r.atMs >= holder.startMs && r.atMs <= ms.endMs);
            const expired = ms.startMs - holder.startMs >= LEASE_MS - 200;
            // autocommit や若い取引は古い保持者を傷つけられない (docs/sql-language.md:151-152)。
            const younger = mu.driver === "auto" || mu.startMs > holder.startMs;
            if (younger && !restarted && !expired) {
              findings.push({
                cls: "unclassified",
                category: "lock_bypass",
                unitId: i,
                stmtIdx: k,
                detail: `unit ${i} stmt ${k} (${ms.label}) finished at ${ms.endMs} ms before older lock holder unit ${holder.unitId} started ${holder.endKind} at ${holder.endStartMs} ms (control waited ${cs.durationMs} ms, moved took ${ms.durationMs} ms)`,
              });
            }
          }
        }
      }
    }

    // 2c. COMMIT / ROLLBACK の仮想時間比較。
    if (cu.endKind !== "auto" && mu.endKind !== "auto") {
      const extraEndMs = mu.endDurationMs - cu.endDurationMs;
      const usesWideWait = mu.readWide || mu.readGroups.length > 0;
      const awaitsUnlock = mu.endKind === "ROLLBACK" || mu.endOutcome !== "ok";
      const { boundMs, liveHolder, droppedUnlock } = extraWaitBoundMs(mov, mu.endStartMs, mu.endEndMs, mu.writeKeys, i, false, {
        usesWideWait,
        awaitsUnlock,
      });
      if (extraEndMs > boundMs && !liveHolder && !droppedUnlock) {
        findings.push({
          cls: "unclassified",
          category: "wait_excess",
          unitId: i,
          detail: `unit ${i} ${mu.endKind}: moved took ${mu.endDurationMs} ms vs control ${cu.endDurationMs} ms (+${extraEndMs} ms > bound ${boundMs} ms, outcome=${mu.endOutcome}${mu.endError ? `: ${mu.endError}` : ""})`,
        });
      }
    }
  }

  return findings;
}

/** 1 つの seed について control と moved を実行し、比較結果を返す。 */
export async function runMoveMetamorphic(seed: number, bundle: FaultBundle = {}): Promise<MetaReport> {
  const script = makeMoveMetaScript(seed);
  return runMoveMetamorphicScript(script, bundle);
}

/** 任意の MoveMetaScript (縮小済みを含む) を control と moved で実行し、比較結果を返す。 */
export async function runMoveMetamorphicScript(script: MoveMetaScript, bundle: FaultBundle = {}): Promise<MetaReport> {
  const control = await runSingle(script, "control", bundle);
  const moved = await runSingle(script, "moved", bundle);
  const findings = compareRuns(script, control, moved);
  return { seed: script.seed, script, control, moved, findings };
}

/** 単位削除後に壊れた ID 参照とトリガを整合させる。 */
function removeUnit(s: MoveMetaScript, removeId: number): MoveMetaScript {
  const kept = s.units.filter((u) => u.id !== removeId);
  const remap = new Map<number, number>();
  kept.forEach((u, idx) => remap.set(u.id, idx));

  const fixTrig = (t: TriggerSpec): TriggerSpec => {
    if (t.kind === "at") return t;
    const mapped = remap.get(t.unitId);
    if (mapped === undefined) return { kind: "at", ms: t.delayMs };
    return { ...t, unitId: mapped };
  };

  return {
    ...s,
    units: kept.map((u, idx) => ({ ...u, id: idx, trigger: fixTrig(u.trigger) })),
    moves: s.moves.map((m, idx) => ({ ...m, id: idx, trigger: fixTrig(m.trigger) })),
    restarts: s.restarts.map((r, idx) => ({ ...r, id: idx, trigger: fixTrig(r.trigger) })),
  };
}

/** 取引内の 1 文を削除し、afterStmt トリガを調整する。 */
function removeStmt(s: MoveMetaScript, unitId: number, stmtIdx: number): MoveMetaScript {
  const fixTrig = (t: TriggerSpec): TriggerSpec => {
    if (t.kind !== "afterStmt" || t.unitId !== unitId) return t;
    if (t.stmtIdx === stmtIdx) return stmtIdx > 0 ? { ...t, stmtIdx: stmtIdx - 1 } : { kind: "at", ms: t.delayMs };
    if (t.stmtIdx > stmtIdx) return { ...t, stmtIdx: t.stmtIdx - 1 };
    return t;
  };
  return {
    ...s,
    units: s.units.map((u) => {
      const trigger = fixTrig(u.trigger);
      if (u.id !== unitId || u.op.kind !== "txn") return { ...u, trigger };
      return { ...u, trigger, op: { ...u.op, stmts: u.op.stmts.filter((_x, idx) => idx !== stmtIdx) } };
    }),
    moves: s.moves.map((m) => ({ ...m, trigger: fixTrig(m.trigger) })),
    restarts: s.restarts.map((r) => ({ ...r, trigger: fixTrig(r.trigger) })),
  };
}

/**
 * 自動縮小器 (shrinker):
 * 述語 pred(report) を満たす最小の MoveMetaScript を探索する。
 * 単位削除 → 移動削除 → 遅延/喪失/再起動削除 → 文削除 → パラメータ単純化 を不動点まで反復する。
 */
export async function shrinkMoveMetaScript(
  initial: MoveMetaScript,
  pred: (r: MetaReport) => boolean,
  bundle: FaultBundle = {},
  maxEvals = 160,
): Promise<{ script: MoveMetaScript; report: MetaReport; evals: number }> {
  let best = structuredClone(initial);
  let bestRep = await runMoveMetamorphicScript(best, bundle);
  let evals = 1;
  if (!pred(bestRep)) return { script: best, report: bestRep, evals };

  const tryCandidate = async (cand: MoveMetaScript): Promise<boolean> => {
    if (evals >= maxEvals) return false;
    evals++;
    const rep = await runMoveMetamorphicScript(cand, bundle);
    if (pred(rep)) {
      best = cand;
      bestRep = rep;
      return true;
    }
    return false;
  };

  let changed = true;
  while (changed && evals < maxEvals) {
    changed = false;

    // 1. 単位を 1 つずつ削る (後ろから)。
    for (let i = best.units.length - 1; i >= 0 && evals < maxEvals; i--) {
      if (best.units.length <= 1) break;
      if (await tryCandidate(removeUnit(best, best.units[i]!.id))) {
        changed = true;
        break;
      }
    }
    if (changed) continue;

    // 2. 移動を 1 つずつ削る。
    for (let i = best.moves.length - 1; i >= 0 && evals < maxEvals; i--) {
      const cand: MoveMetaScript = {
        ...best,
        moves: best.moves.filter((_x, idx) => idx !== i).map((m, idx) => ({ ...m, id: idx })),
      };
      if (await tryCandidate(cand)) {
        changed = true;
        break;
      }
    }
    if (changed) continue;

    // 3. 遅延・喪失・再起動を 1 つずつ削る。
    for (let i = best.delays.length - 1; i >= 0 && evals < maxEvals; i--) {
      const cand: MoveMetaScript = { ...best, delays: best.delays.filter((_x, idx) => idx !== i) };
      if (await tryCandidate(cand)) {
        changed = true;
        break;
      }
    }
    if (changed) continue;

    for (let i = best.drops.length - 1; i >= 0 && evals < maxEvals; i--) {
      const cand: MoveMetaScript = { ...best, drops: best.drops.filter((_x, idx) => idx !== i) };
      if (await tryCandidate(cand)) {
        changed = true;
        break;
      }
    }
    if (changed) continue;

    for (let i = best.restarts.length - 1; i >= 0 && evals < maxEvals; i--) {
      const cand: MoveMetaScript = { ...best, restarts: best.restarts.filter((_x, idx) => idx !== i) };
      if (await tryCandidate(cand)) {
        changed = true;
        break;
      }
    }
    if (changed) continue;

    // 4. 取引内の文を 1 つずつ削る。
    for (let i = 0; i < best.units.length && evals < maxEvals; i++) {
      const u = best.units[i]!;
      if (u.op.kind !== "txn" || u.op.stmts.length <= 1) continue;
      for (let k = u.op.stmts.length - 1; k >= 0 && evals < maxEvals; k--) {
        if (await tryCandidate(removeStmt(best, u.id, k))) {
          changed = true;
          break;
        }
      }
      if (changed) break;
    }
    if (changed) continue;

    // 5. 揺れ・時計のずれ・待ち時間・シャード数の単純化。
    if (best.jitterMaxMs > 0 && (await tryCandidate({ ...best, jitterMaxMs: 0 }))) {
      changed = true;
      continue;
    }
    if (best.skewMs.some((x) => x !== 0) && (await tryCandidate({ ...best, skewMs: best.skewMs.map(() => 0) }))) {
      changed = true;
      continue;
    }
    if (best.initialShards > 2 && best.restarts.every((r) => r.shardIdx < 2)) {
      if (await tryCandidate({ ...best, initialShards: 2 })) {
        changed = true;
        continue;
      }
    }
    for (let i = 0; i < best.units.length && evals < maxEvals; i++) {
      const u = best.units[i]!;
      if (u.op.kind === "txn" && u.op.resendCommit) {
        const op = { ...u.op };
        delete op.resendCommit;
        const cand: MoveMetaScript = { ...best, units: best.units.map((x, idx) => (idx === i ? { ...x, op } : x)) };
        if (await tryCandidate(cand)) {
          changed = true;
          break;
        }
      }
      if (u.op.kind === "txn" && u.op.stmts.some((st) => st.thinkMs > 0)) {
        const op = { ...u.op, stmts: u.op.stmts.map((st) => ({ ...st, thinkMs: 0 })) };
        const cand: MoveMetaScript = { ...best, units: best.units.map((x, idx) => (idx === i ? { ...x, op } : x)) };
        if (await tryCandidate(cand)) {
          changed = true;
          break;
        }
      }
    }
  }

  return { script: best, report: bestRep, evals };
}

/** 台本を人間が読める要約文字列に整形する。 */
export function formatScript(s: MoveMetaScript): string {
  const trig = (t: TriggerSpec) =>
    t.kind === "at" ? `@${t.ms}ms` : t.kind === "afterUnit" ? `after u${t.unitId}+${t.delayMs}ms` : `after u${t.unitId}.s${t.stmtIdx}+${t.delayMs}ms`;
  const lines: string[] = [
    `seed=${s.seed} shards=${s.initialShards} clients=${s.numClients} jitter=${s.jitterMaxMs}ms skew=${s.skewMs.slice(0, s.initialShards).join(",")}`,
  ];
  for (const u of s.units) {
    if (u.op.kind === "auto") {
      lines.push(`  u${u.id} [c${u.client} ${trig(u.trigger)}] AUTO ${inlineSql(u.op.stmt)}`);
    } else {
      const hdr = `${u.op.driver}${u.op.immediate ? " BEGIN IMMEDIATE" : " BEGIN"}`;
      const body = u.op.stmts.map((st, idx) => `s${idx}(+${st.thinkMs}ms): ${inlineSql(st.stmt)}`).join(" ; ");
      const tail = u.op.resendCommit ? ` + RESEND(+${u.op.resendCommit.delayMs}ms${u.op.resendCommit.staleCatalog ? ",stale" : ""})` : "";
      lines.push(`  u${u.id} [c${u.client} ${trig(u.trigger)}] ${hdr} { ${body} } ${u.op.end}${tail}`);
    }
  }
  for (const m of s.moves) {
    lines.push(`  m${m.id} [${trig(m.trigger)}] ${m.kind} ${m.whole ? "whole" : "half"} focus=${m.focusKey}`);
  }
  for (const d of s.delays) {
    lines.push(`  delay${d.id} ${d.side} [${d.methods.join(",")}] ${d.delayMs}ms max=${d.maxHits} after=${d.afterMs}ms`);
  }
  for (const dr of s.drops) {
    lines.push(`  drop${dr.id} ${dr.method} nth=${dr.nth}`);
  }
  for (const rs of s.restarts) {
    lines.push(`  restart${rs.id} [${trig(rs.trigger)}] s${rs.shardIdx}`);
  }
  return lines.join("\n");
}
