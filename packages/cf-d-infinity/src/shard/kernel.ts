// シャードの核。シャードの状態 (SQLite の表、時計、行ロック、範囲の記録) を読み書きするのは、ここだけである。
//
// 核は同期である。async の関数も、await も、Promise も、タイマーも持たない (test/determinism.test.ts が確かめる)。
// Durable Object は、保存の入出力のほかを await しないかぎり、1 本の糸で動く原子的な状態機械なので、同期の関数 1 つは、
// ほかの要求から見て原子的である。
//
// 待ちを含む要求は、手続き (xxxStep) で処理する。手続きは同期の 1 歩で、frame (待ちをまたいで残るデータ) を見て、
// 済んでいない最初のことをする。待つ必要があれば、待ちたいこと (step.ts の Effect) を返す。殻 (core.ts) が待ちを実行し、
// 同じ 1 歩を先頭から呼び直す。状態に頼る処理 (文の実行、検証、書き込みの受け入れ) は、同期区間の印 (Section) を受け取る。
// 印は enter が、表定義の epoch と範囲の持ち主を確かめてから作る。印は frame に入れられないので、待ちの後は、必ず確かめ直す。
import { Hlc, SECOND, physicalToTs, tsToPhysical } from "../hlc";
import { SHARD_LIMITS, ShardLimit, shardLimitOf, withinShardLimits } from "../shard-limits";
import type {
  Backend, CarriedLock, Change, Clock, CommitReq, CommitRes, Dep, ExecReq, ExecRes, Faults, FlushRes, Forwarded, GroupCursor, HistoryReadReq, HistoryReq, LocalCommitReq, LockOwner, RowVersion, TxnLease,
  Participant, Piece, PiecePayload, PieceWant, Pos, PrepareReq, PrepareRes, PullRes, RefreshReq, Row, ShardApi, ShardHealth, ShardMetrics, Span, TableDef, Ts,
  TxnStatus, Plain, Value,
} from "../types";
import {
  ConflictError, LOCK_LEASE_SLACK_MS, LOCK_TTL_MS, MAX_WRITE_SET_BYTES, Migrating, NotOwner, ReadTooOld, STORAGE_FORMAT, SqlError, TableLocked, WriteOutsideClaim, checkStorageFormat, isRetryableCommitRefusal, isTableLocked, isWideSpan,
  spanCovers, utf8Length, unprotectedSpans,
} from "../types";
import { ALL_OBJECTS, describeOpen, fencedBy, fold, isDdlRecord, objectKey, type Logged, type OpenDdl, type Snapshot } from "../catalog";
import type { ParsedDdl } from "../sql/ddl";
import { TOKENS, blockOf, checkInterval, contains, overlaps, rangeText, sameInterval, slotAligned, slotOf, tokenOf, type Interval } from "../routing";
import { keyString, keyValues } from "../keys";
import { type Runtime, systemRuntime } from "../runtime";
import { attempt, done, tail, unwrap, wait, type Effect, type Fork, type Outcome, type PeerCall, type Program, type Step } from "./step";
import {
  CAPTURE_TABLES, applyChanges, asSqlError, capturedChanges, checkAfter, decode, deleteRow, encode, imageColumns, imageSql, insertRow, pkValues, predicateRowSql, q,
  queryAll, returnedRows, rowwiseRestore, selectGroup, selectRow, setBasedRestore, tupleKey,
} from "./rows";
import { decodeElem, decodeReturned, decodeTuple, parseTuple, selectElemSql, tupleSql, typedReadSql, type Tuple } from "../value";

/**
 * 核の依存。同期のものだけである。相手のシャード、Meta、背景の仕事は、殻の依存 (core.ts の ShardDeps) にあり、核からは見えない。
 * 保存先の確定の待ち (sync) は呼ばない (test/determinism.test.ts が確かめる)。実行環境からは、実時間だけを読む。
 */
export interface KernelDeps {
  id: string;
  backend: Backend;
  clock: Clock;
  /** 実時間の出どころ。指定しなければ実物を使う。シミュレータは seed から決まる実装を渡す。 */
  runtime?: Pick<Runtime, "now">;
  /**
   * phase 2 の再駆動と、子として受け取っている移動の続きを予約する。DO では storage.setAlarm に渡す (alarm は 1 つで、どちらも redrive が
   * 進める)。why が "move" なら、子として進める移動のための予約である (シミュレータは、これを仮想の時計の alarm にする)。
   */
  scheduleRedrive?(why?: "move"): void;
  K?: number;
  faults?: Faults;
  /** ロックの TTL。既定は LOCK_TTL_MS である。 */
  lockTtlMs?: number;
  /** 変更ログを残す時間。これより古い T の取引と過去読みは ReadTooOld になる。 */
  logRetainMs?: number;
  /** 変更ログの世代の表 1 つが受け持つ時間。 */
  logGenMs?: number;
  /** 決着済みの取引記録を残す時間。 */
  txnRetainMs?: number;
  /** 直近の書き込みの索引に持つ項目の上限。超えたら索引を捨てて、それより前から続く検証を失敗させる。 */
  recentMax?: number;
  /**
   * 試験用の検査。文が、宣言した範囲 (span) の外の行に依存していたら呼ばれる。
   * 指定すると、文ごとに、範囲の外の行を消した状態でも同じ結果になるかを確かめる。本番では指定しない。
   */
  spanEscape?: (e: SpanEscape) => void;
  /**
   * 試験用の検査。シャードが書き込みを受け入れる前に、その書き込みを渡す (書き込みの守り claimed の入口)。守りを欠陥のスイッチで
   * 外していても呼ぶ。シミュレータは、守りとは別に、宣言した範囲と、範囲表での持ち主を確かめる。本番では指定しない。
   */
  writeCheck?: (e: WriteCheck) => void;
}

/** シャードが受け入れようとしている書き込み (KernelDeps.writeCheck)。 */
export interface WriteCheck {
  shard: string;
  /**
   * 文の実行なら、その文と、文が宣言した範囲。取引が溜めた変更を確定のときに受け取る経路 (commitLocal、prepare) では null である。
   * そこでは、変更それぞれが名乗る行が、宣言である。
   */
  sql: string | null;
  spans: Span[] | null;
  changes: Change[];
  /** 変更の表の定義。行イメージから行のキーを読むのに使う。 */
  def(table: string): TableDef;
}

/** 文の結果が、宣言した範囲の外の行に依存していた。範囲の外の行は決着も検証もされないので、取引の検証が成り立たない。 */
export interface SpanEscape {
  shard: string;
  sql: string;
  params: Value[];
  spans: Span[];
  /** 全部の行がある状態での結果と、範囲の外の行を消した状態での結果。 */
  full: string;
  narrowed: string;
}

/** 範囲の検査をする行数の上限。全行を読んで消すので、大きな表を使う試験では検査を省く。 */
const SPAN_CHECK_MAX_ROWS = 3000;

/** 受け取る時刻が、このシャードの時計よりこれ以上先なら断る。DO の間の時計のずれと、再起動後の先取り (1 秒) より十分に大きい。 */
export const MAX_CLOCK_AHEAD_MS = 10 * 60_000;

/** TiDB の既定の GC 窓 (10 分) に合わせる。 */
export const LOG_RETAIN_MS = 10 * 60_000;
export const LOG_GEN_MS = 2 * 60_000;
export const TXN_RETAIN_MS = 60 * 60_000;
/** この時間を過ぎた intent は、anchor に問い合わせて決着させる。 */
export const ORPHAN_AGE_MS = 2000;
/**
 * 1 回の要求でシャードが返す結果の上限。要求が小さい値を指定すればそちらが効く。
 * 上限がないと、絞り込みのない SELECT が全行を送り返し、シャードと Worker の両方がメモリを使い切る。
 * バイト数は DO の RPC の上限 (32 MiB) より十分小さくしてある。
 */
/** 移動できる 1 グループ (同じ shard key の行の集まり) の大きさの上限。分割転送がないので、これより大きいと移動が終わらない。 */
export const GROUP_MAX_BYTES = 16_000_000;
export const SHARD_MAX_ROWS = 200_000;
export const SHARD_MAX_BYTES = SHARD_LIMITS.resultBytes;
/** 取引の大きさの上限を超えた書き込みの誤り。 */
const writeSetTooLarge = (): string =>
  `transaction too large: it changes more than ${MAX_WRITE_SET_BYTES} bytes of rows on one shard; split it into smaller transactions`;
/**
 * 書き込みの文を実行する。行イメージのタプルが DO の SQLite の値の長さの上限を超えると、SQLite が捕捉の中で文を止める
 * (「string or blob too big」。BLOB は 16 進で 2 倍になり、JSON は文字を逃がす)。1 行のイメージがその上限を超える書き込みは、
 * 取引の大きさの上限 (MAX_WRITE_SET_BYTES) も必ず超えるので、同じ誤りにする (docs/design-values.md の「大きさの勘定」)。
 * 値そのものが上限を超える書き込みも、同じく大きすぎる。捕捉の経路 (trigger と RETURNING) は、どちらもここを通る。
 */
function imageFits<T>(write: () => T): T {
  try {
    return write();
  } catch (e) {
    if (e instanceof Error && /string or blob too big/i.test(e.message)) throw new SqlError(writeSetTooLarge());
    throw e;
  }
}
/**
 * 宣言した範囲 s が、変更の行を覆うか (書き込みの守り ShardKernel.claimed)。覆い方は spanCovers と同じで、全表の範囲に claim が
 * あれば、claim の token の区間に載る行だけを覆う (Span.claim)。
 */
function declares(s: Span, c: Pick<Change, "table" | "pk" | "sk">): boolean {
  if (!spanCovers(s, c.table, c.pk, c.sk)) return false;
  if (!isWideSpan(s) || s.claim === undefined) return true;
  const token = tokenOf(c.sk, c.pk);
  return s.claim.some((x) => token >= x.start && token < x.end);
}
/**
 * 行の版の集まりから、行ごとに、いちばん新しい版を取る (docs/design-refresh-across-move.md の「読みの経路の述語」の「尋ねる」)。土台
 * (c が null) は、どの版よりも古い。
 */
function newestVersions(all: readonly RowVersion[]): RowVersion[] {
  const out = new Map<string, RowVersion>();
  for (const v of all) {
    const key = `${v.table}\0${v.pk}`;
    const had = out.get(key);
    if (!had || (v.c ?? -1) > (had.c ?? -1)) out.set(key, v);
  }
  return [...out.values()];
}
/** 型つきの読みに包んだ文。同じ形の読みが何度も届くので、文ごとに覚える (ShardKernel.executed)。 */
const wrappedReads = new Map<string, string>();

/**
 * 値のおおよその大きさ (バイト)。上限の判定に使うだけで、正確である必要はない。値に戻した後で数える (INTEGER と REAL は 8 バイト)。
 * 型つきの読みの印 (`i`、`t`) は数えないので、段 2 までと同じ数になり、集める予算の配り方は変わらない。
 */
const sizeOf = (v: Value): number =>
  typeof v === "string" ? v.length * 2 : v instanceof Uint8Array ? v.byteLength : 8;

export interface Intent {
  tbl: string; pk: string; sk: string; txn: string; anchor: string; prepare_ts: Ts; change: string;
  /**
   * 悲観の取引の行ロックの持ち主 (IntentLock の JSON。保存の形式の版 10)。楽観の取引の intent は null。中止の abort は、消す intent の行の
   * ロックを、この持ち主に与え直す (M24d の KEEP_LOCKS の (2))。
   */
  lock: string | null;
}
/**
 * intent に書く、取引の行ロックの持ち主 (Intent.lock)。txn と start と holds は LockOwner のもの、until と epoch は、prepare を受けた
 * ときの取引の lease の期限 (このシャードの時計の時刻) と版である。与え直すロックは、新しい期限を作らず、この lease に加わる (M25 の
 * EXTEND_ONLY。期限を過ぎていれば与え直さない)。
 */
interface IntentLock {
  txn: string;
  start: Ts;
  holds?: string[];
  until: number;
  epoch: number;
}
/** 進行中の確定 (anchor の drive) の記録。 */
export interface Flight {
  /** 読み手が、確定の時刻をこれより後へ押した。 */
  pushed: Ts;
  /** 確定の時刻を決めた。決めた後は押せない。 */
  decided: boolean;
  /** 決着を待つもの。殻が、起こしてもらう関数を登録する。 */
  waiters: (() => void)[];
}

/**
 * 送り出した範囲 (__fenced の行)。token の区間である。epoch は、その移動の move-start の epoch で、親が move-start を適用したときに
 * 書く (段 4)。終えた後も残す (移動をまたぐ確かめが、尋ねたシャードが fence の宛先かを確かめるのに使う)。所有は、この記録ではなく、
 * スナップショットの範囲表で引く。
 */
export interface FencedRange extends Interval { to: string; done: number; epoch: number }
/** 受け取り中の範囲 (__incoming の、終えていない行)。終えた行は表に残るが、メモリには載せない。epoch は、その移動の move-start の epoch。 */
export interface IncomingRange extends Interval { from_id: string; epoch: number }
/**
 * 受け取りの記録 (__incoming の行。受け取り中のものも、終えたものも)。docs/design-refresh-across-move.md の「読みの経路の述語」が、
 * 受け持ち始めた時刻と、受け持った期間を、これから引く。
 *   from_id  渡した側。受け持ち始める前の時刻の読みと確かめを、ここへ尋ねる。
 *   epoch    その移動の move-start の epoch。区間ごとの、移動の同一性である (不変条件 C が比べる)。
 *   since    受け取りを始めたときの、このシャードの時計。それより前に適用した確定 (変更ログの at は since より小さい) は、前の期間の
 *            ものである。
 *   m        範囲の床。受け取り終えたときに、渡した側から受け取った時刻。受け取り中は null。
 */
export interface ReceiveRecord extends Interval { from_id: string; epoch: number; since: Ts; m: Ts | null }
/** 範囲の記録から、区間だけを取り出す。要求や応答には、これを載せる。 */
const intervalOf = (x: Interval): Interval => ({ start: x.start, end: x.end });

/**
 * 位置を、記録の表 (__moved、__moved_txn、__arrived) の列に書く形にする。JSON の文字列で、端は `null` である。
 * 主キーの列なので NULL にはしない (SQLite は、主キーの NULL を互いに別の値として扱う)。
 */
const posKey = (p: Pos): string => JSON.stringify(p);
const posOf = (key: string): Pos => JSON.parse(key) as Pos;
/** グループの全体を 1 つで運ぶ piece の区間の端。いまは、どの piece も、始まりも終わりもこれである。 */
const END = posKey(null);
/** 運んだデータから、piece の名前だけを取り出す。 */
const pieceOf = (p: PiecePayload): Piece => ({ g: p.g, range: p.range, after: p.after, epoch: p.epoch });

const ROLLBACK = Symbol("rollback");
const FALLBACK = Symbol("fallback");
const BLOCKED = Symbol("blocked");
const PENDING_UNIQUE = Symbol("pending unique");
/** 述語の検証で読む commit の上限。超えたら競合とみなす。 */
const PRED_WINDOW = 2000;
/** 読みが、1 つの取引の intent を決着させようとする回数の上限。間で待つので、合わせて 1 秒ほど待つ。 */
const SETTLE_TRIES = 10;
/** ロックを待つ時間の上限。SQLite の busy_timeout に相当する。 */
const LOCK_WAIT_MS = 5000;
/**
 * 古い取引が保持者からロックを奪うまで待つ時間。
 * 保持者は多くの場合すぐ終わるので、すぐ奪うと無駄な abort を増やす。
 * 奪う時期を遅らせても閉路はいずれ解ける。ロックはいつ消えてもよいので安全性は変わらない。
 */
export const WOUND_DELAY_MS = 200;
/** DDL の適用が、進行中の取引の決着を待つ上限。超えたら再試行できる誤りを返す。 */
const SCHEMA_WAIT_MS = 5000;
/** prepare の適用が、fence の表の行ロックが空いたかを見直す間隔。 */
const LOCK_POLL_MS = 10;
/** その待ちの間に、遷移が閉じたかを Meta の列で確かめる間隔 (最初と、上限)。確かめるたびに 2 倍にする。 */
const LOCK_REFETCH_MS = 50;
const LOCK_REFETCH_MAX_MS = 400;

/** 行ロック。期限は持たない。取引の lease (ShardKernel.leases) で生きる。 */
export type RowLock = LockOwner;

/** 親が、範囲の移動で運んだ行ロック 1 つの記録 (ShardKernel.carried、表 __carried)。 */
interface CarriedRecord {
  /** ロックを運んだ移動の move-start の epoch と、運んだ先。 */
  epoch: number;
  dest: string;
  table: string;
  pk: string;
  start: Ts;
  holds?: string[];
  /** 取引の lease の期限 (このシャードの時計) と版。転送した延長で進める。期限から lease の長さが過ぎたら、gc が記録を消す。 */
  until: number;
  leaseEpoch: number;
}
/** ShardKernel.early の鍵。 */
const carriedKey = (txn: string, epoch: number): string => `${txn}\0${epoch}`;
export interface Waiter extends LockOwner {
  wake(): void;
}

/** 要求の文を実行した結果 (ExecRes の、時刻を除いた部分)。inserted は書き込みの文だけにある。 */
type Ran = Pick<ExecRes, "columns" | "values" | "changes" | "count" | "bytes" | "over" | "inserted">;

/**
 * 待ちの後で確かめ直すこと。schema は、要求が頼る表定義のもの (ExecReq.deps) の epoch が、どれも、いまも現行であること。owned は、
 * 読む範囲と書く行を、読む時刻でこのシャードが持っていること。
 */
export type Check = "schema" | "owned";

/** 同期区間が頼る表定義のもの。要求を計画したスナップショットでの、ものごとの epoch (ExecReq.deps) である。 */
export interface Plan {
  deps: Dep[];
}

/**
 * 同期区間が頼る行。読む範囲、書く行、読む時刻 (null は最新の状態) である。書く行は、主キーで token が決まる。
 * 確かめ (refresh、確定の検証、DROP の前の確かめ) は、読む時刻の代わりに、確かめる窓 (windows) を渡す。確かめは、時刻では断らない。
 * 窓が、その範囲を受け持ち始めた時刻より前から始まるなら、同期区間に入る前に、前の持ち主に尋ねてある (asked は、尋ねた窓の名前)。
 */
export interface Rows {
  spans: Span[];
  writes: Pick<Change, "table" | "pk" | "sk">[];
  at: Ts | null;
  windows?: readonly Window[];
  /** 確定の検証の窓か (欠陥のスイッチ prepareAlone が、確定の検証でだけ尋ねないのに使う)。 */
  validating?: boolean;
  asked?: readonly string[];
}

/** 確かめる窓。範囲 span に、lo より後の確定がないかを確かめる。lo は、取引がその範囲を読んだ時刻 (行ロックを取った読みは F、ほかは T)。 */
export interface Window {
  span: Span;
  lo: Ts;
}

/**
 * 前の持ち主への尋ね 1 つ (docs/design-refresh-across-move.md の不変条件 D)。受け取りの記録 (移動 epoch、渡した側 to) の範囲 span の、
 * 窓 (lo, up]。up は、その記録で受け持ち始めた時刻である。
 */
interface Ask {
  to: string;
  epoch: number;
  span: Span;
  lo: Ts;
  up: Ts;
}
/**
 * 読みの経路の述語の答え 1 つ (ShardKernel.sources。docs/design-refresh-across-move.md の「読みの経路の述語」)。span は、全表の範囲なら、
 * claim をその部分に切った範囲である。r は、その部分を受け持った期間の受け取りの記録 (最初から持っていた部分は undefined)、start は、
 * その期間に受け持ち始めた時刻である。
 *   own   自分の行で答える。
 *   ask   r の渡した側に尋ねる。
 *   wait  受け取り中で、まだ受け持ち始めていない。
 */
type Source =
  | { held: "own"; span: Span; r: ReceiveRecord | undefined; start: Ts }
  | { held: "ask"; span: Span; r: ReceiveRecord; start: Ts }
  | { held: "wait"; span: Span; r: ReceiveRecord };
/** 尋ねの名前。同期区間の入口が、尋ねたものと、いまの記録から決まる尋ねを、これで比べる。移動の epoch を含む (不変条件 C)。 */
const askKey = (a: Ask): string => `${a.to}\0${a.epoch}\0${a.lo}\0${a.up}\0${encode(a.span)}`;

/**
 * 同期区間の入口が、尋ね直しを求めた (不変条件 C、モデル M23g の RECHECK)。尋ねてから同期区間に入るまでの間に、受け取りの記録が
 * 変わっていた。要求を処理する手続きが受け取って、いまの記録で尋ね直す。手続きの外へは出さない。
 */
class Reask extends Error {
  constructor() {
    super("the range moved between asking its former owner and entering");
  }
}
/**
 * 1 つの要求が、尋ね直す回数の上限。尋ね直すのは、尋ねた範囲が、答えを待つ間に動いて戻ったときと、入口が、戻る移動のまだ届いていない
 * グループに当たったときだけである。呼び出し側は、グループの到着の待ちからやり直すので、どちらも移動の数で抑えられる (M23p の
 * m23p_reask_three_moves)。上限は、実装の誤りへの守りで、超えたら移動の断り (Migrating) で答える (M23p の OVER = 1)。文の期限 (StatementLeft)
 * も、尋ね直しを終わらせる (m23p_reask_shard)。
 */
const REASKS = 8;

/**
 * 受け取り中の範囲の、まだ届いていないグループ (notOwned)。競合である。同期区間の入口 (enter) は、これを尋ね直し (Reask) にする
 * (M23p の ENTER_NA = 1。未解決の問題 65)。書き込みの守り (claimed) と、溜めた書き込みの確かめ (assertOverlayOwned) では、競合のままである。
 */
class NotArrived extends ConflictError {
  constructor(sk: string) {
    super(`group not arrived: ${sk}`);
  }
}

/**
 * 要求の期限 (StatementLeft) が来たので、範囲の移動の待ちを終えた (M23p の CUT = 2)。移動の断りで、Worker は期限の後の断りを SQLITE_BUSY に
 * する。殻 (core.ts) が、期限を付けた待ちを終えるときに、この誤りで待ちを失敗させる。尋ねの失敗 (前の持ち主が断った) とは区別する。
 * 前の持ち主の断りは確定の検証の失敗で、取引の行ロックを放す (prepareSync の final) が、これは、やり直す断りである。
 */
export class Overdue extends Migrating {
  constructor(what: string) {
    super(`the statement's deadline passed while ${what}`);
  }
}
/**
 * 1 つの読みか確かめが、受け取り中の範囲を受け取り終えるのを待つ回数の上限 (M23h の WAIT)。待つのは、全表の範囲の claim が受け取り中の
 * 範囲に掛かるときだけである。受け取りは、子が自分で進めて終える (move の手続き) ので、待ちは終わる。待つたびに、別の移動が始まって
 * いれば、もう一度待つ。上限を超えたら、移動の途中として断る (Migrating)。
 */
const MOVE_WAITS = 8;

/** Section を作る鍵。このファイルの外へは出さない。使うのは ShardCore.enter だけである。 */
const ENTER = Symbol("enter");

/**
 * 同期区間に入った印。ShardCore.enter が、待ちの後の確かめ直しを済ませてから作る。コンストラクタは private で、作る関数は、
 * このファイルの外へ出さない鍵 (ENTER) でしか呼べない。このファイルの中でも、enter のほかでは作らない。
 *
 * 要求の文を実行する関数 (run、checked)、取引を検証する関数 (validate、changedSince)、書き込みを受け入れる関数
 * (assertWriteSetFits、prepareSync) は、この印を受け取る。確かめ直しを飛ばした入口は、印を持てないので、型の検査を通らない。
 * 型の引数は、確かめ直したことである。版を確かめ直していない印は、版に頼る関数へ渡せない。
 *
 * 印は、作った 1 歩の中だけで使う。待ちをまたいで残るのは frame だけで、frame には印を入れない (frame の宣言に Section が
 * 現れないことを、test/determinism.test.ts が確かめる)。だから、待ちの後で印が要る処理は、enter をもう一度通る。
 */
class Section<K extends Check> {
  /** 確かめ直したこと。多く確かめた印は、少なく求める関数へ渡せる。逆は渡せない。 */
  protected readonly rechecked: { readonly [P in K]: true };
  private constructor(rechecked: { readonly [P in K]: true }) {
    this.rechecked = rechecked;
  }
  static [ENTER]<K extends Check>(rechecked: { readonly [P in K]: true }): Section<K> {
    return new Section(rechecked);
  }
}

/** 移動の記録を書く印を作る鍵。このファイルの外へは出さない。使うのは ShardKernel の handing と receiving だけである。 */
const HAND = Symbol("hand");
const RECEIVE = Symbol("receive");

/**
 * 渡す側の入口の印 (計画書の不変条件 15。docs/design-move-messages.md の「実装がすること」の 1)。ShardKernel.handing が、要求の名指しする
 * 移動の fence が生きている (__fenced の done = 0) ことを確かめてから作る。渡した記録を書く関数 (handGroup、dropHanded、markHanded) は、
 * この印を受け取る。生きた fence を確かめていない入口は、印を持てないので、型の検査を通らない。
 *
 * Section と同じ作りである。コンストラクタは private で、作る関数は、このファイルの外へ出さない鍵でしか呼べない。印は、作った 1 歩の
 * 中だけで使い、frame には入れない (test/determinism.test.ts が確かめる)。待ちの間に、移動は終わり得る。
 */
class Handing {
  /** 型を名前で区別するための欄。これがないと、同じ形の object が印として通る。 */
  protected readonly live = true;
  private constructor(readonly fence: FencedRange) {}
  static [HAND](fence: FencedRange): Handing {
    return new Handing(fence);
  }
}

/**
 * 受け取る側の入口の印。ShardKernel.receiving が、応答の名指しする移動を受け取り中である (__incoming の done = 0) ことを確かめてから作る。
 * 受け取った記録を書く関数 (storePieces、markReceived) は、この印を受け取る。作りは Handing と同じである。
 */
class Receiving {
  protected readonly live = true;
  private constructor(readonly range: IncomingRange) {}
  static [RECEIVE](range: IncomingRange): Receiving {
    return new Receiving(range);
  }
}

/**
 * 移動の記録を書いたこと。記録を書く関数 (handGroup、dropHanded、storePieces、markReceived) が、書いた後で、印を作り直すのに渡す
 * (ShardKernel.marked)。handed はグループを渡した、acked は ack で行と intent を消した、arrived は piece を入れた、received は範囲を
 * 受け取り終えた、である。
 */
type MoveWrite =
  | { kind: "handed"; g: string; m: Ts; to: string; epoch: number }
  | { kind: "acked"; groups: Iterable<string> }
  | { kind: "arrived"; pieces: PiecePayload[]; epoch: number }
  | { kind: "received"; range: IncomingRange };

/**
 * 2PC の ID (`<取引の ID>#<続きの中身の指紋>`、Txn.commit) から、行ロックの持ち主の ID を取り出す。ロックは、COMMIT の前の
 * 文が取引の ID で取るので、prepare と確定と中止は、この ID で自分のロックを見分けて手放す。
 */
/**
 * 2PC の確定の参加者の断りのうち、anchor が Worker に答える理由。やり直せない理由 (確かめの競合など) を、やり直す理由 (書き込み禁止、
 * 範囲の移動) より先にする。Worker は、書き込み禁止だけで断られた確定のときだけ、DDL を取り消させる (M24d の WOUND_COMMIT)。やり直す
 * 理由だけなら、書き込み禁止を先にする (取り消させた後のやり直しで、範囲の移動の断りは、範囲表を取り直してやり直す)。
 */
function commitReason(reasons: string[]): string {
  const route = (r: string) => /^not owner: (?!stale schema)|^migrating: /.test(r);
  const fence = (r: string) => isTableLocked(new Error(r));
  return reasons.find((r) => !fence(r) && !route(r)) ?? reasons.find(fence) ?? reasons[0]!;
}

export const lockIdOf = (txn: string): string => {
  const at = txn.indexOf("#");
  return at < 0 ? txn : txn.slice(0, at);
};

// ---- 手続きの frame ----
//
// frame は、手続きが待ちをまたいで持ち越すものの全部である。3 種類に分けて書く。
//   確かめ直さないこと: 待ちの前に 1 回だけ待った (確かめた) ことの印。印がある間、その待ちは繰り返さない。
//                       核と殻に分ける前の振る舞いを写したものである。待ちの後で確かめ直すべきことを、ここに足さない。
//                       表定義の版と範囲の持ち主は、印ではなく、同期区間に入るたびに enter が確かめる。
//   持ち越す選択:       要求の時刻、期限、起こされた行、手順のどこまで済んだかなど、1 度決めたら変えない値。
//   待ちの結果:         殻が書く。
// frame はデータだけである。同期区間の印 (Section) は入れない。

/** 要求の入口の確かめ (schemaStep) の frame。 */
export interface SchemaFrame {
  /** 要求が頼る表定義のもの (ExecReq.deps)。 */
  deps: Dep[];
  /**
   * 要求の epoch (ExecReq.epoch) と、要求が読み書きする行。これがあれば、表定義の epoch を確かめた後で、所有を見る。要求の epoch が
   * 自分の epoch より新しく、行が自分のスナップショットで自分のものでなければ、範囲の記録を適用してから進む (M21 の gate)。
   */
  epoch?: number;
  rows?: Pick<Rows, "spans" | "writes">;
  /** 少なくともここまで列を適用してから答える epoch (ExecReq.atLeast。表定義の遷移の仕事の要求が運ぶ prepare の epoch)。 */
  atLeast?: number;
  /**
   * 新しい仕事を始める要求か (文の実行)。記録の適用が、その記録の変える表の intent の決着を待っている間、その表に頼る新しい文は、
   * 適用が終わるまで待つ。確定の途中の要求 (prepare、commitLocal、commit) は待たせない。待たせると、2 つのシャードの適用と、2 つの取引の
   * prepare が、互いを待つ輪になる。
   */
  statement?: true;
  /** atLeast の epoch まで、列の適用を待った。 */
  reached?: true;
  /** 要求のほうが新しいものの epoch まで、列の適用を待った回数。 */
  ahead?: number;
  /** 進行中の適用が終わるのを待った回数。 */
  waited?: number;
  /** 書く表の書き込み禁止を解く記録を適用した。 */
  unfenced?: true;
  /** 範囲の記録を適用した (catchUpStep)。確かめ直しは、同期区間の入口 (enter) が行う。 */
  caught?: true;
}

/** reach (少なくともこの epoch まで、列の全部を適用する) の frame。 */
export interface ReachFrame {
  /** 少なくともここまで写しを進める epoch。 */
  epoch: number;
  catchUp: boolean;
  /** 適用を待つ前の、写しの最後の epoch。適用の後も同じなら、Meta にその epoch がまだない。 */
  before?: number;
}

/** applySchema の frame。 */
export interface ApplyFrame {
  catchUp: boolean;
  /** 移動の途中でないことを、最初に確かめた。 */
  checked?: true;
  /** Meta から受け取った、写しの続きの記録。 */
  got?: Logged[];
  /** intent の決着を待つ期限 (実時間)。 */
  deadline?: number;
}

/** catchUp (範囲の記録だけを適用する) の frame。 */
export interface CatchUpFrame {
  /** 少なくともここまで写しを進めたい epoch (要求の epoch)。 */
  epoch: number;
  got?: Logged[];
}

/** prepared (表定義の遷移の prepare を適用したかを答える) の frame。 */
export interface PreparedFrame {
  req: { epoch: number; early?: true };
  /** prepare の epoch まで、列の適用を待った。 */
  reached?: true;
  /** 欠陥のスイッチ checkBeforePrepare: 適用せずに読んだ、その prepare の記録。 */
  got?: Logged[];
  /**
   * prepare の適用が、fence の表の行ロックが空くのを待っている (ShardKernel.pending)。待つ間に、その遷移が閉じることがある。Meta の列を、
   * ときどき取り直して確かめる。refetchAt は次に取り直す時刻 (実時間)、every は、その間隔。
   */
  lockWait?: { refetchAt: number; every: number };
}

/** settleAllIntents の frame。 */
export interface SettleAllFrame {
  /** 決着させる intent の表 (小文字の名前)。なければ、全部の表。 */
  tables?: string[];
  deadline?: number;
  /** いま決着させている intent の一覧 (取引ごとに 1 つ)。先頭が、いまの取引である。 */
  batch?: Intent[];
  res?: TxnStatus;
  finishing?: true;
  slept?: true;
}

/** ensureArrived の frame。 */
export interface ArriveFrame {
  groups: string[];
  /** グループごとの、最後に引き取りを頼んだときの受け取り中の移動の epoch と、その移動で頼んだ回数。 */
  asked?: Map<string, { epoch: number; times: number }>;
  /** 呼び出した要求の期限 (StatementLeft から決めたもの)。期限が来たら、引き取りを待たずに Overdue で断る。null か undefined は期限なし。 */
  until?: number | null;
}

/** toEpoch (少なくともこの epoch まで列を適用する) の frame。 */
export interface EpochFrame {
  epoch: number;
  /** 範囲の記録だけを適用した (catchUp)。 */
  caught?: true;
  /** 表定義の記録が手前にあったので、列の全部を適用した回数と、その最後の結果。 */
  full?: number;
  out?: Outcome<unknown>;
}

/** pull の frame。 */
export interface PullFrame {
  req: Interval & { want: PieceWant[]; to: string; maxBytes: number; epoch: number };
  /** 移動の epoch まで列を適用した (fence が付いた)。 */
  reached?: true;
  out?: PullRes;
}

/** listGroups の frame。 */
export interface GroupsFrame {
  req: Interval & { limit: number; cursor?: GroupCursor | null; epoch: number };
  reached?: true;
}

/** finishMove の frame。 */
export interface FinishMoveFrame {
  req: Interval & { epoch: number };
  reached?: true;
}

/**
 * move (子が移動を終えるまで進める) の frame。epoch は移動の move-start の epoch である。
 * 手は、受け取る (drain)、親の時計を受け取る (親の finishMove)、受け取り終えた印を付ける (finishIncoming)、Meta に move-end を記録させる
 * (endMove)、その記録まで写しを進める、の順である。
 */
export interface MoveFrame {
  epoch: number;
  /** 移動の epoch まで列を適用した。 */
  reached?: true;
  /** 受け取り中の範囲と、渡す側。受け取り終えていれば undefined のまま、drain と finishIncoming を飛ばす。 */
  range?: IncomingRange | null;
  total?: { groups: number; rows: number; bytes: number };
  m?: { m: Ts };
  finished?: true;
  /** 欠陥のスイッチ endBeforeDrained: 受け取り終える前に記録させた。 */
  early?: { epoch: number };
  ended?: { epoch: number };
  caught?: true;
}

/** fetchGroups の frame。 */
export interface FetchFrame {
  groups: string[];
  /** 受け取り中の範囲ごとの、まだ届いていないグループ。先頭が、いまの範囲である。 */
  queue?: { range: IncomingRange; rest: string[] }[];
  /** 渡す側の答えと、そのうち受け取った piece (receive の結果)。捨てた応答の piece は入らない。 */
  res?: PullRes;
  taken?: Piece[];
}

/** receive の frame。res は、渡す側の pull の応答である。 */
export interface ReceiveFrame {
  res: PullRes;
  reached?: true;
  /** 受け取った piece (入れたか、この移動でもう届いていた)。受け取り中でない移動の piece は入らない。書き込みを終えた印でもある。 */
  taken?: Piece[];
}

/** drain の frame。epoch は、受け取っている移動の move-start の epoch である。 */
export interface DrainFrame {
  epoch: number;
  /** 渡す側のシャードと、範囲。 */
  from?: string;
  interval?: Interval;
  total?: { groups: number; rows: number; bytes: number };
  /** 何周目か、この周で見たグループの数、列挙の続きの位置。 */
  pass?: number;
  moved?: number;
  cursor?: GroupCursor | null;
  /** いまのページ、その中のまだ届いていないグループ、いま受け取っている分。 */
  page?: { groups: string[]; cursor: GroupCursor | null };
  ackedArrived?: true;
  rest?: string[];
  /** 渡す側の答えと、そのうち受け取った piece (receive の結果)。 */
  res?: PullRes;
  taken?: Piece[];
  acked?: true;
}

/**
 * renew と unlock の frame (不変条件 F の FWD_RENEW と FWD_UNLOCK)。lease があれば延長、なければ unlock である。sent は、運んだ先への転送を
 * 送った印で、答えは待つが、失敗しても、この要求は失敗させない (out)。
 */
export interface LeaseFrame {
  req: { txn: string; lease?: TxnLease; via?: Forwarded };
  /** 記録の lease を延ばしたので、保存を待ってから送る転送 (leaseStep)。 */
  calls?: PeerCall[];
  stored?: Outcome<unknown>;
  sent?: true;
  out?: Outcome<unknown>;
}

/** waitForForeignLocks の frame。 */
export interface ForeignLocksFrame {
  txn: string;
  writes: Pick<Change, "table" | "pk">[];
  deadline?: number;
  /** 何番目の行まで見たか。 */
  at?: number;
}

/** lockedExec の frame。 */
export interface LockedFrame {
  req: ExecReq;
  me: LockOwner;
  // ---- 持ち越す選択 ----
  deadline?: number;
  /** 要求が着いた時刻 (シャードの時計)。新しく与えるロックの期限は、行を待った後でも、ここから数える。 */
  since?: number;
  /** 起こされた行。取らずに去るなら、次の待ち手を起こす。起こすのは先頭の 1 件だけだからである。 */
  woken?: string | null;
  /** 待っている行。 */
  waiting?: string;
  /** ロックを与えられなかったので、断る前に、要求の epoch まで列を適用した。1 度だけ。 */
  caughtUp?: true;
  /** 要求の期限 (StatementLeft から決めたもの。null は期限なし) と、入口に尋ね直しを求められて、到着の待ちからやり直した回数。 */
  until?: number | null;
  reasks?: number;
  // ---- 1 周 (行を待つたびにやり直す) の間だけ持ち越すもの ----
  arrived?: true;
  F?: Ts;
  // ---- 待ちの結果 ----
  applied?: Ts;
}

/** settleIntents の frame。 */
export interface SettleFrame {
  spans: Span[];
  T: Ts;
  /** 確定の時刻を T より後へ押した取引。もう尋ねない。 */
  pushed?: Set<string>;
  /** 取引ごとの、この手続きで決着させた回数。 */
  tries?: Map<string, number>;
  /** 適用した取引の commit 時刻の最大値。何も適用していなければ 0。 */
  applied?: Ts;
  /** いま決着させている intent の一覧 (取引ごとに 1 つ)。先頭が、いまの取引である。 */
  batch?: Intent[];
  slept?: true;
  res?: TxnStatus;
  finishing?: true;
}

/** exec の frame。 */
export interface ExecFrame {
  req: ExecReq;
  // ---- 確かめ直さないこと ----
  /** 表定義の同期を、入口で待った。待つのは 1 回だけで、版そのものは、文を実行する同期区間で確かめ直す。 */
  planned?: true;
  /** グループの到着を待った。 */
  arrived?: true;
  // ---- 持ち越す選択 ----
  /** 読む時刻。 */
  T?: Ts;
  // ---- 待ちの結果 ----
  /** T 以下の intent を決着させた。undefined なら、まだ決着させていない (受け取りを待った後と、尋ね直す前は、決着させ直す)。 */
  applied?: Ts;
  locked?: Outcome<ExecRes>;
  // ---- 範囲の移動をまたぐ読み (docs/design-refresh-across-move.md の不変条件 B と C) ----
  /** 受け取り中の範囲に掛かる全表の読みが、受け取り終えるのを待った回数と、その待ちの結果 (M23h の WAIT。waitForReceive)。 */
  moveWaits?: number;
  received?: Outcome<unknown>;
  /** 前の持ち主に尋ねた読みの名前 (askKey)。尋ねるものがなかったときは、空の配列。同期区間の入口が、いまの記録から決まる尋ねと比べる。 */
  asks?: string[];
  /** その答え。 */
  answers?: Outcome<{ rows: RowVersion[] }[]>;
  /** 尋ね直した回数。 */
  reasks?: number;
  /** 要求の期限 (StatementLeft から決めたもの)。null は期限なし。 */
  until?: number | null;
}

/** execAuto の frame。 */
export interface AutoFrame {
  req: ExecReq;
  // ---- 確かめ直さないこと ----
  /** 表定義の同期を、入口で待った。版そのものは、書き込む同期区間に入るたびに確かめる。 */
  planned?: true;
  /** グループの到着を待った。 */
  arrived?: true;
  /** intent の決着を待った後の、最初の同期区間に入った。要求を数えるのは、そこで 1 回だけである (counted)。 */
  entered?: true;
  counted?: true;
  // ---- 持ち越す選択 ----
  /** 要求の期限 (StatementLeft から決めたもの。null は期限なし) と、入口に尋ね直しを求められて、到着の待ちからやり直した回数。 */
  until?: number | null;
  reasks?: number;
  /** この要求の時刻。決着させる intent の上限で、行を待つときの名前にもなる。 */
  now?: Ts;
  me?: LockOwner;
  deadline?: number;
  /** 待っている行と、起こされた行。 */
  key?: string;
  woken?: Set<string>;
  // ---- 待ちの結果 ----
  direct?: Outcome<ExecRes | null>;
  waited?: Outcome<void>;
}

/** execDirect の frame。 */
export interface DirectFrame {
  req: ExecReq;
  claim: Plan & Rows;
  now: Ts;
  // ---- 持ち越す選択 ----
  me?: LockOwner;
  deadline?: number;
  key?: string;
  woken?: Set<string>;
}

/**
 * 確かめの入口 (refresh、commitLocal、prepare、anchor の確定、unchanged) が、前の持ち主への尋ねのために持ち越すもの
 * (docs/design-refresh-across-move.md の不変条件 C と D)。
 *   asks     尋ねた窓の名前 (askKey)。尋ねるものがなかったときは、空の配列。同期区間の入口が、いまの記録から決まる尋ねと比べる。
 *   answers  その答え。尋ねの失敗 (相手が断った、届かなかった) も、結果として受け取る。
 *   reasks   尋ね直した回数。
 */
export interface AskFrame {
  asks?: string[];
  answers?: Outcome<{ ok: boolean; reason?: string }[]>;
  reasks?: number;
  /** 受け取り中の範囲に掛かる全表の範囲が、受け取り終えるのを待った回数と、その待ちの結果 (waitForReceive)。 */
  moveWaits?: number;
  received?: Outcome<unknown>;
  /** 要求の期限 (StatementLeft から、このシャードの時計で決めたもの)。null は期限なし。 */
  until?: number | null;
  /** 尋ね直した後の、グループの到着の待ちの結果 (anchor の確定と、DROP の前の確かめ)。 */
  pulled?: Outcome<void>;
}

/** commitLocal と prepare の frame。 */
export interface PrepareFrame<R> extends AskFrame {
  req: R;
  /** 表定義の epoch を、入口で確かめた (表定義の同期を待った)。待ちの後で、もう一度確かめる。 */
  planned?: true;
  arrived?: true;
  /** 欠陥 prepareWaits: 書く行の、他の取引のロックを待った。 */
  waitedLocks?: true;
  /** 1 シャードの確定が、確定した後、取引の終わりを、運んだロックの先へ転送している (commitLocalStep)。答えは、転送の後に返す。 */
  committed?: CommitRes;
  endOut?: Outcome<unknown>;
}

/** unchanged の frame。 */
export interface UnchangedFrame extends AskFrame {
  req: { spans: Span[]; from: Ts; atLeast?: number };
  synced?: Outcome<void>;
}

/** refresh の frame。 */
export interface RefreshFrame extends AskFrame {
  req: RefreshReq;
  /** 表定義と範囲の記録の同期と、グループの到着を待った結果。失敗は、確かめの答え (ok: false) になる。 */
  synced?: Outcome<void>;
}

/** history (前の持ち主として、確かめの尋ねに答える) の frame。 */
export interface HistoryFrame {
  req: HistoryReq;
  /** 移動の epoch まで列を適用し、表定義の epoch を確かめた。 */
  reached?: true;
  planned?: true;
  /** 自分の記録を確かめた後、さらに前の持ち主に尋ねた答え。 */
  chained?: Outcome<{ ok: boolean; reason?: string }[]>;
}

/** historyRead (前の持ち主として、古い読みの尋ねに答える) の frame。 */
export interface HistoryReadFrame {
  req: HistoryReadReq;
  /** 移動の epoch まで列を適用し、表定義の epoch を確かめた。 */
  reached?: true;
  planned?: true;
  /** 自分の記録から作った版 (T に持っていた部分の土台と、持っていなかった部分の残した版)。作った後で、さらに前の持ち主に尋ねる。 */
  mine?: RowVersion[];
  /** さらに前の持ち主に尋ねた答え。 */
  chained?: Outcome<{ rows: RowVersion[] }[]>;
}

/** syncSchema の frame。 */
export interface SyncSchemaFrame {
  req: { atLeast: number };
  asked?: true;
}

/** commit の frame。 */
export interface CommitFrame {
  req: CommitReq;
  planned?: true;
  /** 登録した、この実行の記録。 */
  flight?: Flight;
  driving?: true;
  res?: CommitRes;
  /** COMMIT の期限 (StatementLeft から決めたもの。null は期限なし)。drive も、同じ期限を使う。anchor のグループの到着の待ちの結果。 */
  until?: number | null;
  pulled?: Outcome<void>;
}

/** drive の frame。asks は、anchor 自身の参加者としての確かめの尋ねである。 */
export interface DriveFrame extends AskFrame {
  req: CommitReq;
  flight: Flight;
  /** 参加者の prepare の答え。 */
  acks?: PrepareRes[];
  /** 入口に尋ね直しを求められた。グループの到着の待ちからやり直す (M23p の NA = 1)。 */
  rearrive?: true;
  /** 欠陥 prepareWaits: 自分の書く行の、他の取引のロックを待った。 */
  waitedLocks?: true;
  /** 決めた確定の時刻。 */
  c?: Ts;
  refreshed?: { ok: boolean; reason?: string }[];
  /** 確定の記録を書いた。 */
  recorded?: true;
}

/** phase2 の frame。 */
export interface Phase2Frame {
  txn: string;
  c: Ts;
  shards: string[];
  local?: true;
  sent?: true;
}

/** finalize と abort の frame。 */
export interface SettleTxnFrame<R> {
  req: R;
  arrived?: true;
  /** 運んだ piece の決着を、まだ転送していない先。 */
  queue?: [string, Piece[]][];
  /** 取引の終わりの、まだ転送していない要求 (運んだロックの先への unlock。endTxn)。 */
  end?: PeerCall[];
  /** 終わりを転送して、答えを受けた (finalize。運んだ記録を消す)。 */
  endSent?: true;
  /** 失敗を見ない転送の結果 (欠陥のスイッチ finalizeForwardUnchecked と abortEndsTxn)。 */
  endOut?: Outcome<unknown>;
}

/** queryTxn と status の frame。 */
export interface TxnQueryFrame<R> {
  req: R;
  waited?: true;
}

/** redrive の frame。 */
export interface RedriveFrame {
  more?: boolean;
  errors?: string[];
  /** 届け終えていない確定、子として進める移動の epoch (配列と位置)、取り残された intent。 */
  txns?: Row[];
  moves?: number[];
  at?: number;
  orphans?: Intent[];
  last?: Outcome<unknown>;
}

/** 失敗しても続ける仕事 1 つの frame。待ちの失敗を、結果として返す。 */
export interface GuardedFrame {
  effect: Effect;
  out?: Outcome<unknown>;
}

/** 取り残された intent の決着の frame。 */
export interface OrphanFrame {
  anchor: string;
  txn: string;
  res?: TxnStatus;
  finishing?: true;
}

/** 手続きごとの、frame と結果の型。 */
export interface Sig {
  schema: [SchemaFrame, void];
  reach: [ReachFrame, void];
  apply: [ApplyFrame, void];
  catchUp: [CatchUpFrame, void];
  prepared: [PreparedFrame, { ok: boolean; reason?: string }];
  settleAll: [SettleAllFrame, void];
  arrive: [ArriveFrame, void];
  toEpoch: [EpochFrame, void];
  pull: [PullFrame, PullRes];
  groups: [GroupsFrame, { groups: string[]; cursor: GroupCursor | null }];
  finishMove: [FinishMoveFrame, { m: Ts }];
  fetch: [FetchFrame, void];
  receive: [ReceiveFrame, Piece[]];
  drain: [DrainFrame, { groups: number; rows: number; bytes: number }];
  move: [MoveFrame, { groups: number; rows: number; bytes: number }];
  foreignLocks: [ForeignLocksFrame, void];
  lease: [LeaseFrame, void];
  locked: [LockedFrame, ExecRes];
  settle: [SettleFrame, Ts];
  exec: [ExecFrame, ExecRes];
  execAuto: [AutoFrame, ExecRes];
  direct: [DirectFrame, ExecRes | null];
  commitLocal: [PrepareFrame<LocalCommitReq>, CommitRes];
  prepare: [PrepareFrame<PrepareReq>, PrepareRes];
  unchanged: [UnchangedFrame, { ok: boolean; reason?: string }];
  refresh: [RefreshFrame, { ok: boolean; reason?: string }];
  history: [HistoryFrame, { ok: boolean; reason?: string }];
  historyRead: [HistoryReadFrame, { rows: RowVersion[] }];
  syncSchema: [SyncSchemaFrame, { moving: boolean }];
  commit: [CommitFrame, CommitRes];
  drive: [DriveFrame, CommitRes];
  phase2: [Phase2Frame, void];
  finalize: [SettleTxnFrame<{ txn: string; c: Ts; pieces?: Piece[] }>, void];
  abort: [SettleTxnFrame<{ txn: string; pieces?: Piece[] }>, void];
  queryTxn: [TxnQueryFrame<{ txn: string; pushTo: Ts }>, TxnStatus];
  status: [TxnQueryFrame<{ txn: string; T?: Ts; why?: string }>, TxnStatus];
  redrive: [RedriveFrame, boolean];
  guarded: [GuardedFrame, Outcome<unknown>];
  orphan: [OrphanFrame, void];
}

export class ShardKernel {
  readonly id: string;
  epoch = 0;
  private b: Backend;
  private hlc = new Hlc(0);
  private ceiling: Ts = 0;
  private defs = new Map<string, TableDef>();
  /** スナップショットの、どれかの DDL が最後に確定した epoch (snap.schema)。渡す行の形の版として運ぶ (PiecePayload.schema)。 */
  private schema = 0;
  /**
   * Meta の epoch の列のうち、このシャードが適用した分の写し (__epoch の行) と、それを畳んだスナップショット (src/catalog.ts の fold)。
   * 表定義 (defs、schema) と所有を引く範囲表は、ここから作る。写しは epoch 0 から隙間なく続く。適用するたびに畳み直す。
   * 起動の回数の epoch (this.epoch、ExecRes.epoch) とは別の数である。
   */
  private log: Logged[] = [];
  private snap: Snapshot = fold([]);
  /** 表定義の適用が進行中か。殻が、適用を始めるときと終えたときに書く。 */
  private schemaChanging = false;
  /**
   * 適用が、いま intent の決着を待っている記録の、変えるもの (小文字の名前)。待っていなければ null。"all" は、欠陥のスイッチ
   * applyRefusesAll (段 3 の形) で、全部の表である。これに頼る新しい文は、適用が終わるまで待つ (schemaStep)。受けると、その表の intent が
   * 増え続けて、適用がいつまでも終わらない。ほかの表の文は通す (docs/design-catalog-epoch.md の「表ごとの epoch」の「シャード」)。
   */
  private applying: Set<string> | "all" | null = null;
  /**
   * 適用が、行ロックを待って止めている prepare (計画書の不変条件 16。モデル M24c の PENDING)。待っていなければ null。
   * 表の prepare は、その表 (fence) に行ロックがある間は適用しない (M24 の WAIT_LOCKS)。適用は、その prepare の手前で終わり、ここに
   * 覚える。待つのは、prepare を適用させたい者 (preparedStep。DDL を進める側の要求) で、ロックが空いたら、適用をやり直す。
   * 待っている間、シャードは、tables の表の新しい行ロックを、その表の行ロックを持たない取引に与えず、その取引の書き込みも受けない (tableGate)。与えると、後から来た
   * 取引が DDL を待たせ、成否が、行の置き場所で決まる (もう prepare を適用したシャードでは、その取引は禁止で待つ)。
   * その prepare を適用したとき (ロックが空いたか、取ってきた続きで、もう閉じていた) に消す。メモリだけに持つ。再起動すれば行ロックも
   * 消えるので、prepare は待たずに適用される。
   *   epoch      待っている prepare の epoch
   *   tables     fence の表 (小文字の名前)
   *   by         誤りの文に書く、遷移の名前
   *   waitUntil  DDL の待ちの期限 (prepare の記録が運ぶ。進める側の時計の時刻)。ない記録は、待たない
   */
  private pending: { epoch: number; tables: Set<string>; by: string; waitUntil: number | undefined } | null = null;
  /** 直近の write の索引。キーごとの最新 commit 時刻だけを持ち、検査を O(1) にする。 */
  private recent = new Map<string, Ts>();
  private recentLowWater: Ts = 0;
  private maxCommit: Ts = 0;
  /** 変更ログに書いた at (確定を適用したときの時計) の最大。受け取りを始める時刻を、これより大きくする (moveRows)。 */
  private lastAt: Ts = 0;
  private logLowWater: Ts = 0;
  /**
   * 表ごとの、表定義の変更の床 (docs/design-catalog-epoch.md の「表ごとの epoch」の「シャード」の床)。鍵は小文字の表の名前で、値は、その表の
   * 読みの epoch を進める commit を適用したときに、このシャードの変更ログにあった、その表の確定の時刻の最大である (lastLogged。モデル
   * M23j の m23j_exact_*)。それらの確定の行イメージは、commit より前の表の形なので、床より古い時刻には、その表の行を読み戻せない。床より
   * 古い時刻の、その表の読み戻し、refresh、述語の検証を断る。床以上の時刻の読みが戻す行イメージは、commit の後の形のものだけである。
   * その表の確定が変更ログにないシャードは、床を置かない。ほかの表の読みは断らない (M24 の m24_floor_red_global)。
   * 床を見るのは、行を T まで戻すシャードである (自分の変更ログで戻すので、自分の床を見る)。
   * 欠陥のスイッチ globalDdlFloor は、どの commit でも、全部の表 (ALL_OBJECTS) の床を、適用した時刻に置く (段 3 の形)。ddlFloorAtApply は、
   * 表ごとの床を、適用した時刻に置く (M23j の m23j_always_*。前の形の最後の確定から適用までの間の時刻の読みを、要らないのに断る)。
   */
  private tableFloors = new Map<string, Ts>();
  private flushedTs: Ts = 0;
  private inflight = new Map<string, Flight>();
  private fenced: FencedRange[] = [];
  private incoming: IncomingRange[] = [];
  // 送り出しと到着の記録は、表では移動と piece ごと (g, epoch, after) に持つ。範囲が前の持ち主へ戻ると、同じシャードが同じグループを
  // 何度も渡し、受け取るからである。いまは、どの piece もグループの全体 (位置の区間が端から端まで) で、fence はブロックを途中で
  // 切らないので、メモリではグループの名前で、いまの状態だけを引く。
  /** 親：渡して、まだ受け取り直していないグループ。epoch は、渡した移動の move-start の epoch。 */
  private moved = new Map<string, { m: Ts; to: string; acked: boolean; epoch: number }>();
  /** 子：いちばん新しい到着と、その m と、その移動の epoch。 */
  private arrived = new Map<string, { m: Ts; epoch: number }>();
  private maxArrived: Ts = 0;
  /**
   * 受け取りの記録 (__incoming の全部の行。受け取った順)。表から作る (loadReceives)。ここで書き換えない。
   * 受け取り終えた記録の m は、範囲の床である。渡した側が fence の後に発行した時刻で、渡した側がその範囲に確定したどの書き込みよりも
   * 大きい。このシャードは、範囲の m より前の状態を持っていない。行のあったグループは到着の記録 (arrived) が同じことを守るが、渡した側が
   * 移動の前に空にしたグループは運ばれず、到着の記録がない。だから、範囲ごとに m を残し、その範囲のキーを T < m で読む要求は、前の持ち主に
   * 尋ねる (specs/m5b_live_migration.qnt の RANGE_FLOOR、docs/design-refresh-across-move.md の「読みの経路の述語」)。
   */
  private receives: ReceiveRecord[] = [];
  /** 行ロック。メモリだけに置く。消えても検証が F 以降の変更を見るので安全である。 */
  private locks = new Map<string, RowLock>();
  /**
   * 取引ごとの lease (docs/design-lock-lease.md、モデル M25)。鍵は取引の ID で、until は期限 (このシャードの時計の時刻)、epoch は、受けた
   * lease の版である。取引の行ロックは、どれも、この lease で生きる。期限は時刻で決まる。期限を過ぎた取引のロックは、誰かが見たか
   * どうかに関わらず、消えたものである。取引の生きているロックがなくなれば、lease も忘れる。再起動では、ロックと一緒に消える。
   */
  private leases = new Map<string, { until: number; epoch: number }>();
  /**
   * 親: 範囲の移動で運んだ行ロックの記録 (不変条件 F の DURABLE。表 __carried の写し)。鍵は取引の ID で、値は、運んだロックごとの、運んだ
   * 移動の epoch、運んだ先、行、持ち主、記録を消してよい時刻の元になる lease の期限と版である。延長と unlock は、ここから運んだ先へ転送する
   * (forwardsOf)。pull と同じ書き込みで表に書き、起動のときに表から読み戻す。期限の過ぎた記録は gc が消す。
   */
  private carried = new Map<string, CarriedRecord[]>();
  /**
   * 子: ロックより先に届いた転送 (不変条件 F の EARLY)。鍵は取引の ID と、ロックを運ぶ移動の epoch (carriedKey) である。released は unlock が
   * 届いたこと、lease は届いた延長のうち版のいちばん新しいもの (期限は、このシャードの時計の時刻) である。その移動の piece が運んだ取引の
   * ロックは、released なら入れず、lease の版が新しければ、その期限で入れる。その移動を受け取り終えたら消す。メモリだけに持つ。再起動で
   * 消えたら、届くロックも、再起動の前に応答を受け取っていた instance のものだけである。
   */
  private early = new Map<string, { released: boolean; lease?: { epoch: number; until: number } }>();
  /**
   * 終わった取引 (鍵は取引の ID、値は終わりを知った時計の時刻)。取引の終わりの入口 (endTxn) が覚える。中止の abort は、終わった取引の
   * intent の行のロックを与え直さず (dropAbortedIntent)、終わりの後に届いた prepare は、intent に行ロックの持ち主を書かない (intentLock)。
   * メモリだけに持つ。再起動と範囲の移動をまたぐ覚えは、これではなく、intent に書いた印である (unlock が、その取引の intent から行ロックの
   * 持ち主を消す。M23r の STRIP。stripIntentOwners)。ここに残るのは、終わりのときに intent がまだなかった形 (終わりより後に届いた prepare)
   * だけで、その後に再起動すれば、与え直されたロックは lease の期限で切れる (決めてある例外)。
   */
  private ended = new Map<string, number>();
  private waiters = new Map<string, Waiter[]>();
  private stats = { at: 0, reads: 0, writes: 0, groups: new Map<string, number>() };
  private faults: Faults;
  private K: number;
  private rt: Pick<Runtime, "now">;

  constructor(private deps: KernelDeps) {
    this.id = deps.id;
    this.b = deps.backend;
    this.rt = deps.runtime ?? systemRuntime;
    this.faults = deps.faults ?? {};
    this.K = deps.K ?? 50;
    this.boot();
  }

  /** 試験が、状態を確かめるのに覗く。moves は、子として進める移動の数 (childMoves) である。 */
  peek(): { locks: ReadonlyMap<string, RowLock>; recentLowWater: Ts; moves: number } {
    return { locks: this.locks, recentLowWater: this.recentLowWater, moves: this.childMoves().length };
  }

  // ---- 起動と永続メタデータ ----

  private boot(): void {
    const b = this.b;
    b.exec(`CREATE TABLE IF NOT EXISTS __meta(k TEXT PRIMARY KEY, v)`);
    // ほかの表に触る前に確かめる。新しい形式の DO を、古いコードが作り変えてしまわないようにする。
    checkStorageFormat(b, "__meta", "shard");
    // Meta の epoch の列の写し (docs/design-catalog-epoch.md の段 2)。適用した記録を、Meta と同じ epoch と形で持つ。
    b.exec(`CREATE TABLE IF NOT EXISTS __epoch(epoch INTEGER PRIMARY KEY, rec TEXT NOT NULL)`);
    // lock は、悲観の取引の行ロックの持ち主 (Intent.lock。保存の形式の版 10)。
    b.exec(`CREATE TABLE IF NOT EXISTS __intents(
      tbl TEXT NOT NULL, pk TEXT NOT NULL, sk TEXT NOT NULL, txn TEXT NOT NULL, anchor TEXT NOT NULL,
      prepare_ts INTEGER NOT NULL, change TEXT NOT NULL, lock TEXT, PRIMARY KEY(tbl, pk))`);
    for (const ddl of CAPTURE_TABLES) b.exec(ddl);
    // 範囲の移動の記録 (docs/design-subslots.md の「シャードの記録」、docs/storage-format.md)。
    // 範囲は token の区間 [lo, hi) である。どの記録も、その移動の move-start の epoch を持つ (段 4)。範囲が前の持ち主へ戻ると、同じ
    // シャードが同じ区間とグループを何度も渡し、受け取るので、記録は移動ごとに分ける (docs/design-refresh-across-move.md の
    // 「受け取りの記録を残す期間」)。
    // piece は (グループ g, 移動の epoch, 位置の区間 (after, up_to]) で、after と up_to は位置の JSON (端は 'null') である。
    // __fenced と __incoming は、親と子が move-start を適用したときに書く。__incoming は、受け取り終えても消さず、done と、渡した側から
    // 受け取った時刻 m を残す。since は、受け取りを始めたときの時計の時刻である (受け持った期間の始まり。保存の形式の版 8)。
    b.exec(`CREATE TABLE IF NOT EXISTS __fenced(lo INTEGER NOT NULL, hi INTEGER NOT NULL, "to" TEXT NOT NULL, done INTEGER NOT NULL DEFAULT 0,
      epoch INTEGER PRIMARY KEY)`);
    b.exec(`CREATE TABLE IF NOT EXISTS __incoming(lo INTEGER NOT NULL, hi INTEGER NOT NULL, from_id TEXT NOT NULL,
      done INTEGER NOT NULL DEFAULT 0, m INTEGER, epoch INTEGER PRIMARY KEY, since INTEGER NOT NULL)`);
    b.exec(`CREATE TABLE IF NOT EXISTS __moved(g TEXT NOT NULL, lo INTEGER NOT NULL, hi INTEGER NOT NULL, "after" TEXT NOT NULL, up_to TEXT NOT NULL,
      m INTEGER NOT NULL, dest TEXT NOT NULL, acked INTEGER NOT NULL DEFAULT 0, epoch INTEGER NOT NULL, PRIMARY KEY(g, epoch, "after"))`);
    b.exec(`CREATE TABLE IF NOT EXISTS __moved_txn(txn TEXT NOT NULL, g TEXT NOT NULL, lo INTEGER NOT NULL, "after" TEXT NOT NULL,
      dest TEXT NOT NULL, epoch INTEGER NOT NULL, PRIMARY KEY(txn, g, epoch, "after"))`);
    b.exec(`CREATE TABLE IF NOT EXISTS __arrived(g TEXT NOT NULL, lo INTEGER NOT NULL, hi INTEGER NOT NULL, "after" TEXT NOT NULL, up_to TEXT NOT NULL,
      m INTEGER NOT NULL, epoch INTEGER NOT NULL, PRIMARY KEY(g, epoch, "after"))`);
    // 渡した行と、残した版 (docs/design-refresh-across-move.md の「読みの経路の述語」。保存の形式の版 8)。
    // __handed は、移動 epoch で渡して、ack で本体の表から消した行である。前の持ち主として、受け持っていた時刻の読みに尋ねられたときの
    // 土台になる。m は、そのグループを渡した時刻 (__moved の m)。消すのは、その移動を受け取った側が受け取り終えた後の、自分の時計の
    // 時刻を、logLowWater が越えてからである (gc の handed_until)。
    // __kept は、受け取りの記録 epoch の範囲に、その範囲の床より小さい c で適用した確定の、行ごとの after-image である (受け取りの途中の
    // 確定と、pull に乗った intent の遅れた phase 2。M23d の残した版)。image が NULL なら、その確定は行を消した。at は、適用したときの
    // 時計である。変更ログの世代は c で分かれるので、こういう版は古い世代に入り、読みの時刻より先に消える。だから、変更ログとは別に残し、
    // logLowWater が、その範囲の床以上になってから消す。
    b.exec(`CREATE TABLE IF NOT EXISTS __handed(epoch INTEGER NOT NULL, tbl TEXT NOT NULL, pk TEXT NOT NULL, sk TEXT NOT NULL, m INTEGER NOT NULL,
      image TEXT NOT NULL, PRIMARY KEY(epoch, tbl, pk))`);
    b.exec(`CREATE TABLE IF NOT EXISTS __kept(epoch INTEGER NOT NULL, tbl TEXT NOT NULL, pk TEXT NOT NULL, sk TEXT NOT NULL, c INTEGER NOT NULL,
      at INTEGER NOT NULL, image TEXT, PRIMARY KEY(epoch, tbl, pk, c))`);
    // 範囲の移動で運んだ行ロックの記録 (docs/design-refresh-across-move.md の不変条件 F、持ち主の判断 8 の案 B。保存の形式の版 9)。
    // 移動 epoch で、取引 txn の、表 tbl の主キー pk の行ロックを、シャード dest へ運んだ。延長と unlock は、ここから dest へ転送する。
    // start と holds はロックの持ち主の欄 (LockOwner)、until と lease_epoch は、取引の lease の期限 (このシャードの時計) と版である。
    b.exec(`CREATE TABLE IF NOT EXISTS __carried(txn TEXT NOT NULL, epoch INTEGER NOT NULL, tbl TEXT NOT NULL, pk TEXT NOT NULL, dest TEXT NOT NULL,
      start INTEGER NOT NULL, holds TEXT, until INTEGER NOT NULL, lease_epoch INTEGER NOT NULL, PRIMARY KEY(txn, epoch, tbl, pk))`);
    b.exec(`CREATE TABLE IF NOT EXISTS __txn(
      txn TEXT PRIMARY KEY, status TEXT NOT NULL, c INTEGER, participants TEXT, done INTEGER NOT NULL DEFAULT 0, at INTEGER,
      reason TEXT, retry INTEGER NOT NULL DEFAULT 0)`);
    this.initStorage();

    this.log = b.exec(`SELECT epoch, rec FROM __epoch ORDER BY epoch`).map((r) => ({ epoch: r.epoch as number, rec: JSON.parse(r.rec as string) }));
    this.resnap();
    this.fenced = b.exec(`SELECT lo AS start, hi AS "end", "to", done, epoch FROM __fenced ORDER BY epoch`) as unknown as FencedRange[];
    // 受け取り終えた範囲は、メモリに載せない。載せると、移動の途中として扱われる。
    this.incoming = b.exec(`SELECT lo AS start, hi AS "end", from_id, epoch FROM __incoming WHERE done = 0 ORDER BY epoch`) as unknown as IncomingRange[];
    // 受け取りの記録 (受け取り終えた範囲の床も) は、表から読み戻す。再起動で忘れると、床のない実装と同じになる (モデル m5b_red_floor_volatile)。
    this.loadReceives();
    // グループごとの印 (渡した印と到着の印) を、記録から作る。動いている間と同じ関数である (remark)。
    this.remark();
    // 運んだ行ロックの記録を読み戻す。再起動の後も、延長と unlock を運んだ先へ転送する (不変条件 F の DURABLE)。
    this.loadCarried();
    // 渡したときに発行した時刻は、印が外れたグループのものも、時計の下限に入れる。
    const maxMoved = (b.exec(`SELECT max(m) v FROM __moved`)[0]?.v as Ts | null) ?? 0;
    this.epoch = ((this.metaGet("epoch") as number) ?? 0) + 1;
    this.metaSet("epoch", this.epoch);
    this.ceiling = (this.metaGet("ceiling") as number) ?? 0;
    this.flushedTs = (this.metaGet("flushed") as number) ?? 0;
    this.logLowWater = (this.metaGet("log_low_water") as number) ?? 0;
    this.tableFloors = new Map(JSON.parse((this.metaGet("ddl_floors") as string | null) ?? "[]") as [string, Ts][]);

    // 直近 write の索引はメモリにしかないので __log から作り直す。GC で消えた commit は logLowWater 以下にある。
    this.maxCommit = this.logLowWater;
    this.logEach("", [], (ts, _txn, blob, at) => {
      this.maxCommit = Math.max(this.maxCommit, ts);
      this.lastAt = Math.max(this.lastAt, at);
      for (const c of decode<Change[]>(blob)) this.touch(c.table, c.pk, c.sk, ts);
    });
    const maxPrepare = (b.exec(`SELECT max(prepare_ts) v FROM __intents`)[0]?.v as number) ?? 0;
    // 再起動の前に予約した alarm がなくても、残った intent と phase 2 を片付け、子として受け取っている移動を進める
    // (docs/design-catalog-epoch.md の決めたこと 4)。
    const pendingWork = b.exec(`SELECT (SELECT count(*) FROM __intents) + (SELECT count(*) FROM __txn WHERE status = 'committed' AND done = 0) n`)[0]?.n as number;
    if (this.childMoves().length > 0) this.deps.scheduleRedrive?.("move");
    else if (pendingWork > 0) this.deps.scheduleRedrive?.();
    // 受け取りを始めた時刻 (since) も、時計の下限に入れる。再起動の後に適用する確定の at が、それより小さくならないように。
    // 残した版の at も、変更ログの世代を消した後に残るので、数える。
    this.lastAt = Math.max(this.lastAt, (b.exec(`SELECT max(at) v FROM __kept`)[0]?.v as Ts | null) ?? 0);
    const maxSince = Math.max(0, ...this.receives.map((r) => r.since));
    const maxFloor = Math.max(0, ...this.receives.map((r) => r.m ?? 0));
    const resume = Math.max(this.faults.hlcNoCeiling ? 0 : this.ceiling, this.maxCommit, maxPrepare, maxMoved, this.maxArrived, maxFloor, maxSince);
    this.hlc = new Hlc(resume);
  }

  /**
   * 受け取りの記録を、表 (__incoming) から作る。受け持ち始めた時刻と、受け持った期間は、これだけから引く。記録を書いた後 (move-start の
   * 適用、受け取り終えた印) と、起動のときに、同じこの関数で作り直す。epoch の順 (受け取った順) に並べる。
   */
  private loadReceives(): void {
    this.receives = this.b.exec(`SELECT lo, hi, from_id, epoch, since, done, m FROM __incoming ORDER BY epoch`).map((r) => ({
      start: r.lo as number, end: r.hi as number, from_id: r.from_id as string, epoch: r.epoch as number, since: r.since as Ts,
      m: r.done === 1 ? ((r.m as Ts | null) ?? 0) : null,
    }));
  }

  /** 初めて開く DO に、変更ログの世代の一覧を作る。保存の形式を変えたときの移行は checkStorageFormat (src/types.ts) に置く。 */
  private initStorage(): void {
    if (this.metaGet("log_gens") === null) this.metaSet("log_gens", JSON.stringify([]));
  }

  private logGens(): number[] {
    return JSON.parse((this.metaGet("log_gens") as string | null) ?? "[]") as number[];
  }

  /**
   * 変更ログを commit_ts の昇順で読む。世代は commit_ts の範囲で分かれているので、古い世代から順に読めば全体も昇順になる。
   * where は `commit_ts > ?` のような条件で、各世代の表に同じものを付ける。
   */
  private logScan(where: string, params: Plain[], limit?: number): Row[] {
    const out: Row[] = [];
    for (const g of this.logGens()) {
      const rest = limit === undefined ? "" : ` LIMIT ${limit - out.length}`;
      out.push(...this.b.exec(`SELECT commit_ts, txn, blob FROM __log_g${g} ${where} ORDER BY commit_ts${rest}`, ...params));
      if (limit !== undefined && out.length >= limit) break;
    }
    return out;
  }

  /**
   * 変更ログを commit 時刻の順に 1 行ずつ読む。fn が false を返したらそこでやめる。
   * 保持窓の全行を配列にすると、書き込みの多いシャードでは起動と過去時点の読みがメモリを使い切る。
   */
  private logEach(where: string, params: Plain[], fn: (commitTs: Ts, txn: string, blob: string, at: Ts) => boolean | void): void {
    for (const g of this.logGens()) {
      const { rows } = this.b.iterate(`SELECT commit_ts, txn, blob, at FROM __log_g${g} ${where} ORDER BY commit_ts`, ...params);
      for (const r of rows) {
        if (fn(r[0] as Ts, r[1] as string, r[2] as string, r[3] as Ts) === false) return;
      }
    }
  }

  /**
   * commit の変更ログを、c の世代の表へ書く。必ず書き込みの取引の中で呼ぶ。
   * at は、適用したときの、このシャードの時計である (受け持った期間。docs/design-refresh-across-move.md の「読みの経路の述語」、モデル
   * M23g の HELD_WINDOW)。範囲が前の持ち主へ戻ると、1 つのシャードが同じ区間を 2 度受け持つ。pull に乗った intent は、受け持ち始めた
   * 時刻より小さい c で適用されるので、確定の時刻 c では、どの期間に適用した確定か分からない。受け取りを始めた時刻 (__incoming の since) は
   * それまでに適用したどの確定の at よりも大きい時刻なので (moveRows)、それより前に適用した確定の at は since より小さく、後に適用した
   * 確定の at は since 以上である。
   */
  private logInsert(c: Ts, txn: string, blob: string): void {
    const g = Math.floor(tsToPhysical(c) / (this.deps.logGenMs ?? LOG_GEN_MS));
    const gens = this.logGens();
    if (!gens.includes(g)) {
      this.b.exec(`CREATE TABLE IF NOT EXISTS __log_g${g}(
        commit_ts INTEGER NOT NULL, txn TEXT NOT NULL, blob TEXT NOT NULL, at INTEGER NOT NULL, PRIMARY KEY(commit_ts, txn)) WITHOUT ROWID`);
      const next = [...gens, g].sort((a, b) => a - b);
      this.metaSet("log_gens", JSON.stringify(next));
      this.gc(g);
    }
    this.b.exec(`INSERT OR IGNORE INTO __log_g${g}(commit_ts, txn, blob, at) VALUES (?, ?, ?, ?)`, c, txn, blob, this.hlc.value);
    this.lastAt = Math.max(this.lastAt, this.hlc.value);
  }

  /**
   * 保持窓より古い変更ログの世代を DROP し、決着済みの取引記録を消す。
   * DROP TABLE は行の書き込みとして課金されないので、GC の費用は世代の数にしかよらない。
   * 消す前に logLowWater を上げるので、消した範囲を必要とする読みと検証は ReadTooOld か abort になる。
   */
  private gc(writing?: number): void {
    const now = this.deps.clock.now();
    let water = Math.min(this.hlc.value, physicalToTs(now)) - physicalToTs(this.deps.logRetainMs ?? LOG_RETAIN_MS);
    // 未決着の intent は、その prepare 以降に commit し得る。分析へ未送出の範囲も残す。
    const minPrepare = this.b.exec(`SELECT min(prepare_ts) v FROM __intents`)[0]?.v as number | null;
    if (minPrepare !== null && minPrepare !== undefined) water = Math.min(water, minPrepare - 1);
    if (this.flushedTs > 0) water = Math.min(water, this.flushedTs);
    const gens = this.logGens();
    const current = gens.at(-1);
    const drop: number[] = [];
    let low = this.logLowWater;
    for (const g of gens) {
      // 書き込もうとしている世代は消さない。遅れて届いた phase 2 は、最新より古い世代へ書くことがあり、
      // 作ったばかりの空の表は「期限切れ」に見える。消すと、確定済みの取引がいつまでも適用できない。
      if (g === current || g === writing) break;
      const max = (this.b.exec(`SELECT max(commit_ts) v FROM __log_g${g}`)[0]?.v as number | null) ?? 0;
      if (max > water) break;
      drop.push(g);
      low = Math.max(low, max);
    }
    if (drop.length > 0) {
      // dropNoLowWater は、消した範囲を窓の外として扱わない欠陥を戻す。索引の掃除もこの low-water に頼るので、一緒に外す。
      const raise = !this.faults.dropNoLowWater;
      if (raise) this.logLowWater = low;
      this.maxCommit = Math.max(this.maxCommit, low);
      if (raise) this.metaSet("log_low_water", low);
      const keep = gens.filter((g) => !drop.includes(g));
      this.metaSet("log_gens", JSON.stringify(keep));
      for (const g of drop) this.b.exec(`DROP TABLE __log_g${g}`);
      // logLowWater 以下の索引は、検証が先に窓の外として abort するので要らない。
      if (raise) for (const [k, ts] of this.recent) if (ts <= low) this.recent.delete(k);
    }
    this.gcRetained();
    this.gcCarried();
    const cutoff = now - (this.deps.txnRetainMs ?? TXN_RETAIN_MS);
    // 消すのは、全参加者へ決着を届け終えた (done = 1) 記録だけである。届け終えていない committed の記録を消すと、
    // intent を持つ参加者が「記録なし」から tombstone を書き、確定した取引の書き込みを捨てる (specs/m10_txn_record_gc.qnt)。
    if (this.faults.gcUndone) this.b.exec(`DELETE FROM __txn WHERE at < ?`, cutoff);
    else this.b.exec(`DELETE FROM __txn WHERE done = 1 AND at < ?`, cutoff);
  }

  /**
   * 残した版 (__kept) と、渡した行 (__handed) のうち、もう尋ねられないものを消す (docs/design-refresh-across-move.md の「読みの経路の述語」。
   * M23d の KEEP_START、M23c の RETAIN)。どちらも、要る読みの時刻 T を、logLowWater が先に断るようになってから消す。
   *   残した版    受け取りの記録の範囲の床より前の T の読みに重ねる。logLowWater が、その床以上になったら消す。
   *   渡した行    移動 epoch を受け取った側が、受け持ち始めた時刻 (グループの到着の m か、範囲の床) より前の T で尋ねる。全表の読みは、
   *               グループを渡した時刻より後でも、範囲の床より前なら尋ねてくる。範囲の床は、受け取った側が受け取り終えるときに、
   *               このシャードが発行した時刻だが、このシャードは、どの時刻が床になったかを知らない。そこで、その移動が閉じたこと
   *               (move-end の記録。受け取った側が、受け取り終えた後で記録させる) を写しで見た後の、自分の時計の時刻を覚える
   *               (__meta の handed_until)。床は、それ以下である。logLowWater が、その時刻以上になったら消す。
   * 変更ログの世代を消したときに限らず、gc のたびに見る (覚える時刻を、移動が閉じた後の最初の gc で決めるため)。
   */
  private gcRetained(): void {
    const low = this.logLowWater;
    // 欠陥のスイッチ keptUntilC: 残した版を、logLowWater がその版の確定の時刻以上になったところで消す (M23d の m23d_red_keep_until_c)。
    if (this.faults.keptUntilC) this.b.exec(`DELETE FROM __kept WHERE c <= ?`, low);
    else if (this.receives.some((r) => r.m !== null && r.m <= low)) {
      this.b.exec(`DELETE FROM __kept WHERE epoch IN (SELECT epoch FROM __incoming WHERE done = 1 AND m <= ?)`, low);
    }
    const held = this.b.exec(`SELECT DISTINCT epoch FROM __handed`).map((r) => r.epoch as number);
    if (held.length === 0 && this.metaGet("handed_until") === null) return;
    const until = new Map(JSON.parse((this.metaGet("handed_until") as string | null) ?? "[]") as [number, Ts][]);
    const before = JSON.stringify([...until]);
    for (const e of held) {
      const closed = this.log.some((x) => x.rec.kind === "move-end" && x.rec.of === e);
      if (closed && !until.has(e)) until.set(e, this.hlc.value);
    }
    for (const [e, at] of [...until]) {
      if (at > low) continue;
      this.b.exec(`DELETE FROM __handed WHERE epoch = ?`, e);
      until.delete(e);
    }
    const after = JSON.stringify([...until]);
    if (after !== before) this.metaSet("handed_until", after);
  }

  /** 渡した行か残した版を持つ表 (小文字の名前)。欠陥のスイッチ floorOnRetained だけが使う。 */
  private retainedTables(): Set<string> {
    return new Set(this.b.exec(`SELECT DISTINCT lower(tbl) t FROM __handed UNION SELECT DISTINCT lower(tbl) t FROM __kept`).map((r) => r.t as string));
  }

  // ---- 残した行イメージと表定義の変更 (docs/design-refresh-across-move.md の不変条件 E。モデル M23j、M23j2) ----

  /**
   * 表定義の変更の commit を、渡した行 (__handed) と残した版 (__kept) にも当てる (M23j の RESHAPE)。applyStep が、commit の文を実行した後、
   * 同じ取引の中で呼ぶ。本体の表と、そこから作ったイメージの形は、同じ書き込みで変わる。いまの表定義 (this.defs) は、まだ commit の前の
   * 形である。commit の記録の ParsedDdl (src/sql/ddl.ts) が、変えるものを決める。
   *   RENAME TO   イメージの表の名前を、後の名前に付け替える。後の名前の古い読みが、名前を変える前の行を全部見つける。
   *   DROP TABLE  イメージを消す (一緒に消える index の表も)。同じ名前で作り直した表の古い読みに、消した表の行が出てこない。
   *   ADD COLUMN  イメージのタプルの末尾に、足した列の値を足す。値は、前からある行を SQLite が読んだときと同じ (addedDefaults)。
   * イメージを持たない表の commit (CREATE TABLE、index の DDL) は、何も変えない。変更ログの行イメージは、変えない (床が守る)。
   * 欠陥のスイッチ keptOldShape は、当てない (m23j_red_no_reshape_*、m23j_addcol_no_reshape)。
   */
  private reshapeRetained(ddl: ParsedDdl): void {
    if (this.faults.keptOldShape) return;
    const RETAINED = ["__handed", "__kept"];
    // RENAME TO は、前の名前を drops に、後の名前の表定義を defs に持つ。文の形 (src/sql/ddl.ts の alterTable) で、ほかの DDL と見分ける。
    const renamed = new Map<string, string>();
    for (const from of ddl.drops) {
      const to = ddl.defs.find((d) => ddl.sql.includes(`ALTER TABLE ${q(from)} RENAME TO ${q(d.name)}`));
      if (to) renamed.set(from, to.name);
    }
    for (const t of RETAINED) {
      for (const [from, to] of renamed) {
        // 後の名前のイメージは、ないはずである (その名前の表を消したときに消した)。あれば、消した表のものなので、先に消す。
        this.b.exec(`DELETE FROM ${t} WHERE lower(tbl) = lower(?)`, to);
        this.b.exec(`UPDATE ${t} SET tbl = ? WHERE lower(tbl) = lower(?)`, to, from);
      }
      for (const name of ddl.drops) if (!renamed.has(name)) this.b.exec(`DELETE FROM ${t} WHERE lower(tbl) = lower(?)`, name);
    }
    for (const def of ddl.defs) {
      const old = this.defs.get(def.name);
      if (!old || def.columns.length <= old.columns.length) continue;
      // ADD COLUMN は、列を末尾にだけ足す。前の形のイメージは、前の表定義の列の数だけ値を持つ。足す値は、そういうイメージがあるときだけ
      // 作る (どのシャードの、どの ADD COLUMN の適用でも一時の表を作ると、その失敗が、イメージのないシャードの適用まで止める)。
      const width = imageColumns(old).length;
      let pad: Tuple | null = null;
      for (const t of RETAINED) {
        for (const r of this.b.exec(`SELECT rowid AS id, image FROM ${t} WHERE lower(tbl) = lower(?) AND image IS NOT NULL`, def.name)) {
          const image = decode<Tuple>(r.image as string);
          if (image.length !== width) continue;
          pad ??= this.addedDefaults(def.name, def.columns.slice(old.columns.length));
          this.b.exec(`UPDATE ${t} SET image = ? WHERE rowid = ?`, encode([...image, ...pad]), r.id as number);
        }
      }
    }
  }

  /**
   * ADD COLUMN で表 table に足した列 cols の、前からある行の値 (タプルの要素)。SQLite は、列を足す前に書いた行を読むと、列の既定の値に、
   * 列の型の親和性を掛けた値を返す (`INTEGER DEFAULT '7'` は INTEGER の 7)。同じ値を SQLite に作らせる。足した列の宣言の型と既定の値の
   * 式を、表定義 (pragma_table_info) から取り、その列だけを持つ一時の表を作って、既定の値の行を 1 つ入れて読み、消す。どれも、commit を
   * 適用する同じ取引の中である。一時の表の名前は、シャードにまだない名前を選ぶ (取引の中で消すので、後で作られる表とぶつからない)。
   */
  private addedDefaults(table: string, cols: string[]): Tuple {
    const info = new Map(this.b.exec(`SELECT name, type, dflt_value FROM pragma_table_info(?)`, table).map((r) => [r.name as string, r]));
    const decl = cols.map((c, i) => {
      const r = info.get(c);
      if (!r) throw new SqlError(`shard ${this.id}: the column ${c} that the schema change added to ${table} is not in the table`);
      return `${q(`c${i}`)} ${(r.type as string | null) ?? ""}${r.dflt_value === null ? "" : ` DEFAULT ${r.dflt_value as string}`}`;
    });
    let name = "__kept_default";
    for (let i = 0; this.b.exec(`SELECT 1 FROM sqlite_master WHERE lower(name) = lower(?)`, name).length > 0; i++) name = `__kept_default_${i}`;
    this.b.exec(`CREATE TABLE ${q(name)}(${decl.join(", ")})`);
    this.b.exec(`INSERT INTO ${q(name)} DEFAULT VALUES`);
    const t = parseTuple(this.b.exec(`SELECT ${tupleSql(cols.map((_c, i) => q(`c${i}`)))} AS t FROM ${q(name)}`)[0]!.t as string);
    this.b.exec(`DROP TABLE ${q(name)}`);
    return t;
  }

  private metaGet(k: string): Plain {
    return this.b.exec(`SELECT v FROM __meta WHERE k = ?`, k)[0]?.v ?? null;
  }
  private metaSet(k: string, v: Plain): void {
    this.b.exec(`INSERT INTO __meta(k, v) VALUES (?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v`, k, v);
  }

  /**
   * 適用に失敗した commit。試しに通った文が、同じ行に対して通らなかった (保存の障害のほかには起きないはずである。M21 の commitApplies)。
   * 取り消しはないので、直るまで、このシャードは要求を受けられない。health が報告する。
   */
  private schemaStuck: { epoch: number; message: string } | null = null;

  private def(table: string): TableDef {
    const d = this.defs.get(table);
    if (!d) throw new SqlError(`no such table: ${table}`);
    return d;
  }
  /** 写しを畳み直し、表定義と表定義の epoch を取り直す。 */
  private resnap(): void {
    this.snap = fold(this.log, undefined, this.faults);
    this.defs = new Map(Object.entries(this.snap.tables));
    this.schema = this.snap.schema;
  }
  /** 写しが進んだ最後の epoch。まだ何も適用していなければ -1。 */
  private get applied(): number {
    return this.log.at(-1)?.epoch ?? -1;
  }
  /** 記録を写しに足す。呼び出し側は、同じ取引の中で、記録の文を実行していてよい。畳み直しは呼び出し側が resnap で行う。 */
  private store(x: Logged): void {
    this.b.exec(`INSERT INTO __epoch(epoch, rec) VALUES (?, ?)`, x.epoch, JSON.stringify(x.rec));
  }






  // ---- 時計 ----

  /** HLC を進めた値が保存済みの上限を超えたら、上限を先取りして保存する (最大で毎秒 1 回)。 */
  private guardCeiling(): void {
    if (this.faults.hlcNoCeiling || this.hlc.value <= this.ceiling) return;
    this.ceiling = this.hlc.value + SECOND;
    this.metaSet("ceiling", this.ceiling);
  }
  private issue(): Ts {
    const t = this.hlc.tick(this.deps.clock.now());
    this.guardCeiling();
    return t;
  }
  private observe(ts: Ts | undefined): void {
    if (ts === undefined) return;
    // 時刻は呼び出し側から届く。接続をまたいで順序を保つ token は、利用者のブラウザを経由することもある。
    // そのまま受け入れると、大きな値 1 つで時計が進みきり、以後の時刻が重複して、変更ログの行が失われる。
    if (!Number.isSafeInteger(ts) || ts < 0) throw new SqlError(`invalid timestamp: ${ts}`);
    if (ts > physicalToTs(this.deps.clock.now() + MAX_CLOCK_AHEAD_MS)) {
      throw new SqlError(`timestamp is more than ${MAX_CLOCK_AHEAD_MS / 60_000} minutes ahead of shard ${this.id}'s clock; the session token is not from this database`);
    }
    this.hlc.observe(ts);
    this.guardCeiling();
  }

  // ---- 所有権 ----

  // 所有は token の区間で引く。1 行 (書く行、主キーの span) は token 1 つで、shard key の span は、そのブロックの全体である。
  // いまは、fence も受け取り中の範囲もブロックを途中で切らないので、同じ shard key の 1 行と全体は、同じ範囲に当たる。

  /** 所有を確かめる対象の区間。pk を省くと、その shard key のブロックの全体である。 */
  private areaOf(sk: string, pk?: string): Interval {
    if (pk === undefined) return blockOf(sk);
    const token = tokenOf(sk, pk);
    return { start: token, end: token + 1 };
  }
  private incomingIn(area: Interval): IncomingRange | undefined {
    return this.incoming.find((f) => overlaps(f, area));
  }
  /**
   * 区間 area に掛かる受け取りの記録のうち、いちばん新しいもの。その区間を、いま受け持っている期間の記録である。なければ (最初から
   * 持っている区間)、undefined。
   */
  private receiveOf(area: Interval): ReceiveRecord | undefined {
    for (let i = this.receives.length - 1; i >= 0; i--) if (overlaps(this.receives[i]!, area)) return this.receives[i];
    return undefined;
  }
  /** グループ g が、受け取り中の移動 range で、もう届いたか。前の移動で届いて、その後に渡したグループは、届いていない。 */
  private arrivedIn(g: string, range: IncomingRange): boolean {
    return this.arrived.get(g)?.epoch === range.epoch;
  }
  /**
   * 印 (メモリの moved と arrived) を、記録から作る (計画書の不変条件 15。docs/design-move-messages.md の規則 4。モデル M5d の dMark と dArr)。
   * 印を書き換えるのは、この関数だけである。起動のときは全部のグループの印を作り、移動の記録を書いた後は、その記録のグループの印を
   * 作り直す。起動のときと動いている間で作り方が違うと、同じ記録から、再起動の前と後で別の印ができる。
   *   到着の印: そのグループの __arrived の行のうち、epoch のいちばん大きいもの。
   *   「渡した」印: そのグループの __moved の行のうち、epoch のいちばん大きいもの。ただし、それより大きい epoch の __arrived の行があるか
   *     (グループが届き直した)、それより大きい epoch の、終えた __incoming の行がグループを含むなら (範囲を受け取り終えた。行も intent も
   *     ないグループは運ばれず、到着の記録がない)、印はない。
   * 「渡した」印のある間、g の intent はここでは適用せず、phase 2 は渡した先へ転送する (localIntents、forwards)。範囲を受け取り始めただけ
   * では、印は外れない。外すと、g が届く前に来た phase 2 を、ここでは intent がないので何もせず、印がないので転送もせずに、受け取ったと
   * 答える。anchor は届け終えた印を付け、記録を消した後は、届いた intent を presumed abort で捨てる (未解決の問題 54、
   * specs/m5c_phase2_return.qnt の m5c_red_clear_at_start。不変条件: 参加者は、intent を適用したか、いまの持ち主へ転送した後でだけ、
   * phase 2 を受け取ったと答える)。欠陥のスイッチ unmarkOnReturn は、段 4 のコードのとおり、受け取り始めただけの範囲でも外す。
   */
  private remark(groups?: Iterable<string>): void {
    const b = this.b;
    if (groups === undefined) {
      this.moved.clear();
      this.arrived.clear();
      const all = new Set<string>();
      for (const r of b.exec(`SELECT DISTINCT g FROM __moved`)) all.add(r.g as string);
      for (const r of b.exec(`SELECT DISTINCT g FROM __arrived`)) all.add(r.g as string);
      groups = all;
      this.maxArrived = (b.exec(`SELECT max(m) v FROM __arrived`)[0]?.v as Ts | null) ?? 0;
    }
    const todo = [...groups];
    // 作り直すグループがなければ、記録を読まない。
    if (todo.length === 0) return;
    const received = b.exec(`SELECT lo, hi, epoch FROM __incoming ${this.faults.unmarkOnReturn ? "" : "WHERE done = 1"}`)
      .map((r) => ({ start: r.lo as number, end: r.hi as number, epoch: r.epoch as number }));
    for (const g of todo) {
      const a = b.exec(`SELECT m, epoch FROM __arrived WHERE g = ? ORDER BY epoch DESC LIMIT 1`, g)[0];
      if (a) {
        this.arrived.set(g, { m: a.m as Ts, epoch: a.epoch as number });
        this.maxArrived = Math.max(this.maxArrived, a.m as Ts);
      } else this.arrived.delete(g);
      const k = b.exec(`SELECT m, dest, acked, epoch FROM __moved WHERE g = ? ORDER BY epoch DESC LIMIT 1`, g)[0];
      const epoch = k ? (k.epoch as number) : -1;
      const back = a !== undefined && (a.epoch as number) > epoch;
      if (k && !back && !received.some((r) => r.epoch > epoch && overlaps(blockOf(g), r))) {
        this.moved.set(g, { m: k.m as Ts, to: k.dest as string, acked: k.acked === 1, epoch });
      } else this.moved.delete(g);
    }
  }

  /**
   * 移動の記録を書いた後で、その記録のグループの印を、記録から作り直す (remark)。受け取り終えた記録が変えるのは、その範囲のグループの
   * 「渡した」印だけである。
   *
   * 欠陥のスイッチ bootMarksDiffer と markBeforeWrite は、記録から作らずに、書いた手ごとに印を書き換える (5808b08 のコード。記録から
   * 作るのは起動のときだけ。M5d の MARKS = 1 と 2)。markBeforeWrite は、それに加えて、渡した印を記録の書き込みより前に付ける (handGroup)。
   * 生きた記録の下の書き換えは、remark と同じ印を作るので、どちらも、それだけでは何も破らない (M5d の m5d_marks_*)。親の規則を外す
   * スイッチ rehandFinished と一緒に入れると、渡し直しの印が残り、確定した書き込みを失う (m5d_red_boot_differs、m5d_red_mark_before_write)。
   */
  private marked(wrote: MoveWrite): void {
    if (!this.faults.bootMarksDiffer && !this.faults.markBeforeWrite) {
      this.remark(
        wrote.kind === "handed" ? [wrote.g]
          : wrote.kind === "acked" ? wrote.groups
            : wrote.kind === "arrived" ? wrote.pieces.map((p) => p.g)
              : [...this.moved.keys()].filter((g) => overlaps(blockOf(g), wrote.range)),
      );
      return;
    }
    switch (wrote.kind) {
      case "handed":
        this.moved.set(wrote.g, { m: wrote.m, to: wrote.to, acked: false, epoch: wrote.epoch });
        return;
      case "acked":
        for (const g of wrote.groups) {
          const k = this.moved.get(g);
          if (k) k.acked = true;
        }
        return;
      case "arrived":
        // 届いたグループの「渡した」印を、移動を比べずに外す。
        for (const p of wrote.pieces) {
          this.arrived.set(p.g, { m: p.m, epoch: wrote.epoch });
          this.moved.delete(p.g);
          this.maxArrived = Math.max(this.maxArrived, p.m);
        }
        return;
      case "received":
        for (const [g, k] of [...this.moved]) {
          const back = (this.arrived.get(g)?.epoch ?? -1) > k.epoch;
          if (back || (wrote.range.epoch > k.epoch && overlaps(blockOf(g), wrote.range))) this.moved.delete(g);
        }
        return;
    }
  }
  /** 子として進める移動の epoch。受け取り中の移動と、受け取り終えたが、自分の写しでまだ閉じていない (move-end を記録させていない) 移動である。 */
  private childMoves(): number[] {
    const out = new Set(this.incoming.map((x) => x.epoch));
    for (const m of this.snap.moves) if (m.to === this.id) out.add(m.epoch);
    return [...out].sort((a, b) => a - b);
  }
  /**
   * 所有を確かめる対象。書く行、範囲の順に並べる。この順は、sksOf の順と同じである。
   * 複数の対象が別々の理由で断られるとき、先に並んだものの理由が、要求の答えになる。
   */
  private areasOf(spans: Span[], writes: Pick<Change, "pk" | "sk">[]): { sk: string; area: Interval }[] {
    const out = writes.map((w) => ({ sk: w.sk, area: this.areaOf(w.sk, w.pk) }));
    for (const s of spans) {
      if (s.kind === "pk") out.push({ sk: s.sk, area: this.areaOf(s.sk, s.pk) });
      else if (s.kind === "sk" || (s.kind === "pred" && s.sk)) out.push({ sk: s.sk!, area: this.areaOf(s.sk!) });
    }
    return out;
  }
  /**
   * 両端が slot の境目にない範囲を断る。ブロックを途中で切る移動は、形式 (範囲表、記録の表、要求) が扱えるだけで、
   * シャードの手順 (グループの列挙、pull、ack) は、まだグループの全体を運ぶことを前提にしている。途中まで受けると、
   * 同じ shard key の、範囲の外の行まで運んでしまうので、範囲の移動の入口で断る。
   */
  private wholeSlotsOnly(x: Interval): void {
    try {
      checkInterval(x);
    } catch (e) {
      throw new SqlError((e as Error).message);
    }
    if (!slotAligned(x)) throw new SqlError(`moving a part of a slot is not supported yet: ${rangeText(x)}`);
  }
  /**
   * 区間 area の全体が、自分のスナップショットの範囲表で、自分の区間に入るか (docs/design-catalog-epoch.md の「要求ごとの確かめ」)。
   * 範囲表の項目は、区間の始まりの順に並び、重ならない。まだ何も適用していないシャードの範囲表は空で、どの区間も持たない。
   */
  private mineInSnapshot(area: Interval): boolean {
    let at = area.start;
    for (const r of this.snap.routing.ranges) {
      if (r.shard !== this.id || r.end <= at) continue;
      if (r.start > at) return false;
      at = r.end;
      if (at >= area.end) return true;
    }
    return false;
  }
  /** スナップショットの範囲表で、区間 area に掛かる、自分でない持ち主。断る誤りに書く。 */
  private ownerInSnapshot(area: Interval): string {
    return this.snap.routing.ranges.find((r) => r.shard !== this.id && overlaps(r, area))?.shard ?? `nobody in the range table of epoch ${this.applied}`;
  }
  /**
   * 要求の行と範囲が、どれも自分のスナップショットで自分のものか。入口 (schemaStep) が、範囲の記録を適用するかを決めるのに使う。
   * 1 行は token 1 つ、shard key の範囲はそのブロック、全表の範囲は読み手の claim である。claim のない全表の範囲は数えない。
   */
  private ownsRows({ spans, writes }: Pick<Rows, "spans" | "writes">): boolean {
    for (const { area } of this.areasOf(spans, writes)) if (!this.mineInSnapshot(area)) return false;
    for (const s of spans) if (isWideSpan(s)) for (const c of s.claim ?? []) if (!this.mineInSnapshot(c)) return false;
    return true;
  }
  /**
   * 区間 area (shard key sk の 1 行か、そのブロック) を、このシャードが持っていないときの、断る誤り。持っていれば null。
   * 時刻に依らない部分だけを見る。断るのは 2 つで、先に当たったものの誤りを返す。
   *   1. 自分のスナップショットの範囲表で自分のものでない範囲。NotOwner (宛先はスナップショットの持ち主)。要求の epoch が新しければ、
   *      入口で範囲の記録を適用してから、ここへ来る (schemaStep)。親の fence は、move-start を適用したことで、そのときから
   *      スナップショットの範囲表が区間を子に渡す (段 4)。手放した記録 (__fenced) とは比べない。比べると、範囲が前の持ち主へ戻った後も、
   *      前の持ち主が断り続ける。
   *   2. 受け取り中の範囲の、まだ届いていないグループ。競合である (NotArrived。同期区間の入口 enter は、尋ね直させる)。
   * 同期区間の入口 (assertOwned) と、書き込みの守り (claimed) が、同じこの規則で所有を引く。欠陥のスイッチ ignoreFence は、1 を外す。
   */
  private notOwned(sk: string, area: Interval, anyOwner = false): Error | null {
    if (!this.faults.ignoreFence && !anyOwner && !this.mineInSnapshot(area)) return new NotOwner(this.ownerInSnapshot(area));
    const range = this.incomingIn(area);
    if (range && !this.arrivedIn(sk, range)) return new NotArrived(sk);
    return null;
  }
  private sksOf(spans: Span[], writes: Pick<Change, "sk">[] = []): string[] {
    const out = new Set<string>(writes.map((w) => w.sk));
    for (const s of spans) if (s.kind === "pk" || s.kind === "sk" || (s.kind === "pred" && s.sk)) out.add(s.sk!);
    return [...out];
  }


  /**
   * 読む範囲と書く行を、このシャードがいま持っているか。持っていなければ断る。時刻では断らない。読みの時刻か確かめの窓の下限が、範囲を
   * 受け持ち始めた時刻より前なら、読みの経路の述語 (sources) が、その部分を前の持ち主に尋ねる部分にする (docs/design-refresh-across-move.md の
   * 不変条件 B と D)。親は、fence した (move-start を適用した) 範囲を一切受理しない。
   *
   * 全表の範囲は、claim (読み手の範囲表で、このシャードが持つ区間) の全部を、自分のスナップショットで持っていなければ断る (M23h の
   * OWN_WHOLE)。持っていれば、claim の中の行だけを答える (cutToClaims)。claim が受け取り中の範囲に掛かれば、受け取り終えるまで答えない
   * (WAIT)。呼び出し側が、同期区間に入る前に待つ (receivingUnder)。送り出している範囲は、claim に入っていなければ (入っていれば、
   * OWN_WHOLE で断った)、答えてよい (PARENT_ANSWERS)。送り出して ack を待つ行は、claim で切る。
   *
   * 同期区間の入口では、enter がこれを呼ぶ。ほかに呼ぶのは、intent の決着を始める前だけである (exec、lockedExec、execAuto)。
   * 決着の問い合わせは、相手の取引の確定の時刻を押し上げる。持ち主でない要求は結局断るので、問い合わせる前に断る。
   * そこで通っても、決着を待った後で enter がもう一度確かめる。
   */
  private assertOwned({ spans, writes, windows }: Rows): void {
    // 欠陥のスイッチ parentAnswersMoved: 渡した側が、渡した区間の確かめを断らずに、自分の記録で答える。
    const anyOwner = windows !== undefined && Boolean(this.faults.parentAnswersMoved);
    for (const { sk, area } of this.areasOf(spans, writes)) {
      const refused = this.notOwned(sk, area, anyOwner);
      if (refused) throw refused;
    }
    if (!spans.some(isWideSpan)) return;
    // claim が自分のスナップショットで自分の区間に入らなければ (手放した範囲を含めば)、読み手の範囲表は古く、読み手は子を読まない。
    // 移動が終わった後も断り続ける。親が残りの行だけを答えると、子へ移った行はどのシャードからも返らない (1 行と同じ規則。notOwned)。
    if (!this.faults.ignoreFence && !this.faults.staleWideRead && !anyOwner) {
      for (const s of spans) {
        if (!isWideSpan(s)) continue;
        for (const range of s.claim ?? []) if (!this.mineInSnapshot(range)) throw new NotOwner(this.ownerInSnapshot(range));
      }
    }
    if (this.receivingUnder(spans) !== null) throw new Migrating();
  }

  /**
   * 全表の範囲の claim が、受け取り中の範囲に掛かるなら、その移動の epoch。掛からなければ null。受け取り中の範囲のグループは、届いて
   * いないものがあり、全表の読みは、まだ届いていないグループを名指しして引き取れない。受け取り終えれば、範囲の床が決まり、届かなかった
   * グループは行がないと分かる (M23h の WAIT)。欠陥のスイッチ wideReadNoWait は、待たずに答えさせる (m23h_red_no_wait)。
   */
  private receivingUnder(spans: readonly Span[]): number | null {
    if (this.faults.wideReadNoWait || this.incoming.length === 0) return null;
    for (const s of spans) {
      if (!isWideSpan(s)) continue;
      for (const c of this.claimOf(s)) {
        const r = this.incoming.find((x) => overlaps(x, c));
        if (r) return r.epoch;
      }
    }
    return null;
  }

  /**
   * 全表の範囲の claim が受け取り中の範囲に掛かるなら、受け取り終えるまで待つ待ちを返す (M23h の WAIT)。読みも確かめも、同期区間に入る前に
   * これを通る。受け取りは、子が自分で進める移動の手続き (move) に合流して待つ。待ちの失敗 (移動の手続きの誤り) は受け取り、もう一度
   * 確かめる。待つのは MOVE_WAITS 回までで、超えたら待たずに進み、同期区間の入口が、移動の途中として断る (assertOwned の Migrating)。
   * 要求の期限 (StatementLeft) が来たら、待ちを終え、もう待たない (M23p の CUT = 2。入口が、同じく Migrating で断る)。
   */
  private waitForReceive(
    f: { moveWaits?: number; received?: Outcome<unknown>; until?: number | null }, spans: readonly Span[],
  ): { done: false; wait: Effect; into: "received"; caught: true } | null {
    const epoch = this.receivingUnder(spans);
    if (epoch === null || (f.moveWaits ?? 0) >= MOVE_WAITS || this.overdue(f)) return null;
    f.moveWaits = (f.moveWaits ?? 0) + 1;
    return attempt({ kind: "move", epoch, ...this.by(f) }, "received");
  }

  // ---- 読みの経路の述語 (docs/design-refresh-across-move.md の「読みの経路の述語」。不変条件 B と D) ----
  //
  // 行 g の確定は、g を受け持ったシャードの記録に分かれる。シャードが、時刻 at の行に、どこから答えるかは、1 つの述語 (sources) で決める。
  // 読み、確かめの窓 (refresh、確定の検証、DROP の前の確かめ)、前の持ち主としての答え (history、historyRead) が、同じ述語を通る。行を集める
  // 場所ごとに、持っているかどうかを確かめ直さない。
  //   own   自分の行。区間をいま持っていて、at は受け持ち始めた時刻以降である。本体の行と、自分の変更ログで答える。
  //   ask   いま持っているが、at は受け持ち始めた時刻より前である。受け取りの記録の渡した側に尋ね、自分の残した版を重ねる。
  //   wait  受け取り中で、まだ受け持ち始めていない。グループの到着か、受け取り終えるのを待つ。
  // 移動で手放した行 (渡した行) は、いまの読みに使わない。前の持ち主として尋ねられたときだけ、土台にする。
  // 受け持ち始めた時刻は、主キーとグループの範囲では、グループの到着の m (届かずに受け取り終えたグループは範囲の床) で、全表の範囲では、
  // claim を受け取りの記録ごとに分けた、記録ごとの範囲の床である (M23h の SPLIT)。
  // 尋ねる時点は、同期区間の前である。前の持ち主の、渡した範囲の記録は、渡した後は変わらない (phase 2 は、渡した印をたどって、いまの
  // 持ち主へ転送される)。ただし、尋ねてから同期区間に入るまでに、範囲が別のシャードを回って戻ってくることがあるので、同期区間の入口が、
  // 尋ねたときの受け取りの記録が、いまも同じであることを確かめ直す (enter。不変条件 C)。

  /** 受け取りの記録。欠陥のスイッチ historyForgetsSource は、受け取り中のものだけを見る (受け取り終えた記録を忘れる)。 */
  private records(): ReceiveRecord[] {
    return this.faults.historyForgetsSource ? this.receives.filter((r) => r.m === null) : this.receives;
  }

  /**
   * 受け取りの記録 r で、グループ g を受け持ち始めた時刻。g がその移動で届いていれば、到着の m。届かずに受け取り終えていれば (渡した側に
   * 行も intent もなかった)、範囲の床。受け取り中で、まだ届いていなければ null。
   * メモリの到着の印は、グループごとに、いちばん新しい到着だけを持つ。それより前の移動の到着は、表 (__arrived) から引く。
   * 欠陥のスイッチ noRangeFloor は、届かずに受け取り終えたグループに床を使わず、最初から持っていたものとして答える (m23c_red_empty_no_floor)。
   */
  private startIn(r: ReceiveRecord, g: string): Ts | null {
    const now = this.arrived.get(g);
    if (now?.epoch === r.epoch) return now.m;
    if (now !== undefined && now.epoch > r.epoch) {
      const a = this.b.exec(`SELECT m FROM __arrived WHERE g = ? AND epoch = ? LIMIT 1`, g, r.epoch)[0];
      if (a) return a.m as Ts;
    }
    if (r.m !== null && this.faults.noRangeFloor) return 0;
    return r.m;
  }

  /**
   * 全表の範囲で、受け取りの記録 r の部分を受け持ち始めた時刻。範囲の床で、受け取り中なら null である。欠陥のスイッチ noRangeFloor は、
   * 床の代わりに、その移動で届いたグループの到着の m の最大を使う (届いたグループがなければ、最初から持っていたものとして答える)。
   */
  private recordStart(r: ReceiveRecord): Ts | null {
    if (r.m === null || !this.faults.noRangeFloor) return r.m;
    return (this.b.exec(`SELECT max(m) v FROM __arrived WHERE epoch = ?`, r.epoch)[0]?.v as Ts | null) ?? 0;
  }

  /** 全表の範囲 s が覆う区間。claim がなければ (組み立て直した取引の古い記録)、自分のスナップショットで持つ区間の全部である。 */
  private claimOf(s: Span): Interval[] {
    return s.claim ?? this.snap.routing.ranges.filter((r) => r.shard === this.id).map(intervalOf);
  }

  /**
   * 読みの経路の述語 (上の注釈)。範囲 span を、時刻 at の行について、どこから答えるかで分ける。全表の範囲は、claim を受け取りの記録ごとの
   * 部分に分け、部分ごとに、claim をその部分に切った範囲を返す。主キーとグループの範囲は、部分が 1 つである。返す r は、その部分を受け持った
   * 期間の受け取りの記録で、最初から持っていた部分は undefined である。start は、その期間に受け持ち始めた時刻である。
   * before を省くと、いまの持ち主としての述語で、区間に掛かるいちばん新しい受け取りの記録が、いま受け持っている期間の記録である。欠陥の
   * スイッチ servePastMove は、尋ねずに自分の行で答える (m23c_red_child_below)。
   * before を渡すと、前の持ち主としての述語である。受け取りの記録のうち、before (尋ねたシャードが受け持ち始めた時刻) より前に受け持ち
   * 始めたいちばん新しいものを、時刻で選ぶ (M23b。範囲が前の持ち主へ戻った後、上端より後の記録をたどると、2 つのシャードが互いに尋ね合う。
   * 欠陥のスイッチ historyNewestRecord は、時刻で選ばない)。
   * 欠陥のスイッチ wideFloorNewest と wideFloorOldest は、全表の範囲の claim を記録ごとに比べずに、claim に掛かる記録の床のうち、いちばん
   * 新しいもの (古いもの) 1 つで、部分の全部を決める (m23h_red_newest_floor、m23h_red_oldest_floor)。
   */
  private sources(span: Span, at: Ts, before?: Ts): Source[] {
    const records = this.records();
    const chosen = (start: Ts | null) => before === undefined || (start !== null && (this.faults.historyNewestRecord || start < before));
    const held = (s: Span, r: ReceiveRecord | undefined, start: Ts | null): Source => {
      if (!r) return { held: "own", span: s, r: undefined, start: 0 };
      if (start === null) return { held: "wait", span: s, r };
      if (at >= start || (before === undefined && this.faults.servePastMove)) return { held: "own", span: s, r, start };
      return { held: "ask", span: s, r, start };
    };
    if (!isWideSpan(span)) {
      const sk = (span as { sk: string }).sk;
      const area = span.kind === "pk" ? this.areaOf(sk, span.pk) : this.areaOf(sk);
      for (let i = records.length - 1; i >= 0; i--) {
        const r = records[i]!;
        if (!overlaps(r, area)) continue;
        const start = this.startIn(r, sk);
        if (chosen(start)) return [held(span, r, start)];
      }
      return [held(span, undefined, 0)];
    }
    const parts: { r: ReceiveRecord | undefined; claim: Interval[]; start: Ts | null }[] = [];
    let rest = [...this.claimOf(span)];
    for (let i = records.length - 1; i >= 0 && rest.length > 0; i--) {
      const r = records[i]!;
      const start = this.recordStart(r);
      if (!chosen(start)) continue;
      const part = rest.flatMap((x) => (overlaps(x, r) ? [{ start: Math.max(x.start, r.start), end: Math.min(x.end, r.end) }] : []));
      if (part.length === 0) continue;
      parts.push({ r, claim: part, start });
      rest = rest.flatMap((x) => {
        if (!overlaps(x, r)) return [x];
        return [...(x.start < r.start ? [{ start: x.start, end: r.start }] : []), ...(r.end < x.end ? [{ start: r.end, end: x.end }] : [])];
      });
    }
    if (rest.length > 0) parts.push({ r: undefined, claim: rest, start: 0 });
    if (this.faults.wideFloorNewest || this.faults.wideFloorOldest) {
      const floors = parts.flatMap((p) => (p.r && p.start !== null ? [p.start] : []));
      if (floors.length > 0) {
        const one = this.faults.wideFloorNewest ? Math.max(...floors) : Math.min(...floors);
        for (const p of parts) if (p.r && p.start !== null) p.start = one;
      }
    }
    return parts.map((p) => held({ ...span, claim: p.claim }, p.r, p.start));
  }

  /**
   * いまの持ち主として、確かめの窓のうち、受け持ち始める前に始まる部分を、前の持ち主への尋ねにする (不変条件 D の「持ち主は、窓の下限が
   * 受け持ち始めた時刻より前なら、前の持ち主に尋ねる」)。どの部分を尋ねるかは、読みの経路の述語 (sources) が、窓の下限で決める。
   * 欠陥のスイッチ childAlone は、何も尋ねない。prepareAlone は、確定の検証 (validating) でだけ尋ねない。
   */
  private checkAsks(windows: readonly Window[], validating = false): Ask[] {
    if (this.faults.childAlone || (validating && this.faults.prepareAlone)) return [];
    const out: Ask[] = [];
    for (const { span, lo } of windows) {
      for (const s of this.sources(span, lo)) if (s.held === "ask") out.push({ to: s.r.from_id, epoch: s.r.epoch, span: s.span, lo, up: s.start });
    }
    return out;
  }

  /**
   * いまの持ち主が、自分の記録を確かめる下限。窓の下限 lo そのものである (不変条件 D の「持ち主は、自分の記録を、窓の下限から確かめる」)。
   * 持ち主の記録には、受け持ち始める前の時刻の確定がある (pull に乗った intent を、到着より小さい c で適用したもの。グループが届いた後、
   * 範囲の床より前に確定したもの)。欠陥のスイッチ childFromFloor は、受け取りの記録の範囲の床から (m23_red_child_from_floor)、
   * childFromArrival は、尋ねる部分を受け持ち始めた時刻から確かめる (m23_red_child_from_arrival、m23i_red_from_arrival)。
   */
  private ownFrom({ span, lo }: Window): Ts {
    if (!this.faults.childFromFloor && !this.faults.childFromArrival) return lo;
    let from = lo;
    for (const s of this.sources(span, lo)) {
      if (!s.r || s.held === "wait") continue;
      if (this.faults.childFromFloor) from = Math.max(from, s.r.m ?? 0);
      if (this.faults.childFromArrival && s.held === "ask") from = Math.max(from, s.start);
    }
    return from;
  }

  /** 確定の検証の窓。書く行と読んだ範囲のそれぞれの、下限 (行ロックを取った読みは F、ほかは取引の T。欠陥のスイッチ validateFromT は、どれも T)。 */
  private windowsOf(T: Ts, writes: readonly Change[], spans: readonly Span[]): Window[] {
    const lo = (since: Ts | undefined) => (this.faults.validateFromT ? T : (since ?? T));
    return [
      ...writes.map((w) => ({ span: { kind: "pk", table: w.table, pk: w.pk, sk: w.sk } as Span, lo: lo(w.since) })),
      ...spans.map((s) => ({ span: s, lo: lo(s.since) })),
    ];
  }

  /** 尋ねを、宛先 (渡した側と、移動の epoch) ごとの history の要求にまとめる。 */
  private historyCalls(asks: readonly Ask[], deps: Dep[]): PeerCall[] {
    const by = new Map<string, { to: string; req: HistoryReq }>();
    for (const a of asks) {
      const key = `${a.to}\0${a.epoch}`;
      const g = by.get(key) ?? { to: a.to, req: { from: this.id, epoch: a.epoch, items: [], deps } };
      by.set(key, g);
      g.req.items.push({ span: a.span, lo: a.lo, up: a.up });
    }
    return [...by.values()].map((g) => this.peer(g.to, "history", g.req));
  }

  /**
   * 確かめの入口が、同期区間に入る前に、前の持ち主に尋ねる。尋ねる待ちを返す。もう尋ねてあれば (尋ねるものがなかったときも)、null を返す。
   * 尋ねの失敗は、手続きを終わらせずに、答えとして受け取る (refusedBy)。
   */
  private ask(f: AskFrame, windows: readonly Window[], deps: Dep[], validating: boolean): { done: false; wait: Effect; into: "answers"; caught: true } | null {
    if (f.asks !== undefined) return null;
    const asks = this.checkAsks(windows, validating);
    f.asks = asks.map(askKey);
    f.answers = undefined;
    if (asks.length === 0) return null;
    // 期限の後は尋ねない。殻が期限で終えた尋ねと同じ答えにする (cutBy)。
    if (this.overdue(f)) {
      f.answers = { ok: false, error: new Overdue("asking the former owners") };
      return null;
    }
    // 欠陥のスイッチ trustCarriedLock (M23o の m23o_red_trust_lock): 確かめる取引が行の生きているロックを持つ尋ねを、送らない。
    const sent = validating && this.faults.trustCarriedLock ? this.untrusted(f, asks) : asks;
    if (sent.length === 0) return null;
    return attempt({ kind: "peers", calls: this.historyCalls(sent, deps), ...this.by(f) }, "answers");
  }

  // ---- 欠陥のスイッチ trustCarriedLock と requireCarriedLock (M23o の m23o_red_trust_lock と m23o_red_need_lock。types.ts の Faults) ----

  /** 取引 txn (2PC の ID でもよい) が、範囲 span の行の、生きている行ロックを持つか。主キーの範囲だけを見る。 */
  private lockHeldBy(txn: string, span: Span): boolean {
    return span.kind === "pk" && this.liveLock(this.lockKey(span.table, span.pk))?.txn === lockIdOf(txn);
  }

  /**
   * trustCarriedLock: 確かめる取引が、行の生きているロックを持つ尋ねを除く (送らない)。尋ねた記録 (f.asks) は、除く前のままにするので、
   * 同期区間の入口の確かめ直し (enter の checkAsks) は、尋ねたものと同じと見る。取引の分からない frame では、何も除かない。
   */
  private untrusted(f: AskFrame, asks: Ask[]): Ask[] {
    const txn = (f as { req?: { txn?: unknown } }).req?.txn;
    return typeof txn === "string" ? asks.filter((a) => !this.lockHeldBy(txn, a.span)) : asks;
  }

  /**
   * requireCarriedLock: 受け持ち始める前から始まる、行ロックを取った窓 (since のある行の書き込みと、主キーの範囲) の行に、取引 txn の
   * 生きているロックがなければ、断る理由を返す。
   */
  private missingCarriedLock(txn: string, writes: readonly Change[], spans: readonly Span[]): string | null {
    const locked: Window[] = [
      ...writes.flatMap((w) => (w.since === undefined ? [] : [{ span: { kind: "pk", table: w.table, pk: w.pk, sk: w.sk } as Span, lo: w.since }])),
      ...spans.flatMap((s) => (s.since === undefined || s.kind !== "pk" ? [] : [{ span: s, lo: s.since }])),
    ];
    for (const w of locked) {
      if (!this.sources(w.span, w.lo).some((s) => s.held === "ask") || this.lockHeldBy(txn, w.span)) continue;
      return `no carried lock on ${w.span.table} ${(w.span as { pk: string }).pk}: the transaction's row lock did not come with the move`;
    }
    return null;
  }

  /** 尋ねた答えのうち、通らなかったものの理由。全部通ったか、尋ねるものがなかったなら、null。 */
  private refusedBy(f: AskFrame): string | null {
    if (!f.answers) return null;
    if (!f.answers.ok) return f.answers.error instanceof Error ? f.answers.error.message : String(f.answers.error);
    const bad = f.answers.value.find((a) => !a.ok);
    return bad ? (bad.reason ?? "history: a former owner refused") : null;
  }

  /**
   * 同期区間の入口が、尋ね直しを求めた (Reask)。尋ねた記録を捨てる。呼び出し側は、グループの到着の待ちからやり直して、いまの記録で尋ね直す
   * (M23p の NA = 1)。尋ね直すのは、尋ねた範囲が答えを待つ間に動いて戻ったときと、入口が、戻る移動のまだ届いていないグループに当たったとき
   * だけである。上限 (REASKS) を超えたら、移動の断り (Migrating) で断る (M23p の OVER = 1。Worker は、期限のうちは待ってからやり直す)。
   * 欠陥のスイッチ reaskConflict は、競合で断る (2026-11-18 までの形)。要求の期限が来ていれば、尋ね直さずに、期限の断り (Overdue) で断る
   * (M23p の CUT = 2)。
   */
  private reask(f: { reasks?: number; asks?: string[]; answers?: unknown; until?: number | null }): void {
    f.reasks = (f.reasks ?? 0) + 1;
    const why = "a range kept moving away and back while its former owners were asked";
    if (f.reasks > REASKS) throw this.faults.reaskConflict ? new ConflictError(why) : new Migrating(why);
    if (this.overdue(f)) throw new Overdue("asking the former owners again");
    f.asks = undefined;
    f.answers = undefined;
  }

  // ---- 要求の期限 (docs/design-refresh-across-move.md の「期限と入口の尋ね直し (2026-11-18)」の 2、モデル M23p の CUT = 2) ----
  //
  // 要求は、文の期限までの残り (StatementLeft) を運ぶ。シャードは、要求が着いたときの自分の時計に残りを足して、要求の期限 (frame の until) に
  // する。期限が来たら、範囲の移動の待ちを終えて、移動の断りで答える。終える待ちは、受け取り中の子の待ち (waitForReceive)、グループの到着の
  // 待ち (arrive の pull)、前の持ち主への尋ね (ask と、読みの尋ね)、尋ね直し (reask) である。殻は、期限を付けた待ち (Effect の until) を、
  // 期限に Overdue で失敗させる。待たずに済む要求は、期限の後でも答える (M23p の deliver は、待たない要求をそのまま答える)。Worker は、どの
  // 要求の答えも待ち、期限の後の断りを SQLITE_BUSY にする (Worker が待ちを捨てる形は、捨てた要求が後でロックを取るか、書き込みを適用するか、
  // 確定する。m23p_lock_worker_cut、m23p_auto_red_cut、m23p_commit_red_cut)。行ロックの待ちは切らない (LOCK_WAIT_MS。モデルにない)。
  // 欠陥のスイッチ noShardDeadline は、残りを読まない。

  /** 要求の期限 (このシャードの時計)。最初に呼んだときに、要求が運ぶ残り left から決める。運ばなければ null (期限なし)。 */
  private untilOf(f: { until?: number | null }, left: number | undefined): number | null {
    if (f.until === undefined) f.until = left === undefined || this.faults.noShardDeadline ? null : this.deps.clock.now() + Math.max(0, left);
    return f.until;
  }
  /** 要求の期限が来たか。期限のない要求は、来ない。 */
  private overdue(f: { until?: number | null }): boolean {
    return f.until !== undefined && f.until !== null && this.deps.clock.now() >= f.until;
  }
  /** 期限を、待ち (Effect) に付ける形。期限がなければ、何も付けない。 */
  private by(f: { until?: number | null }): { until?: number } {
    return f.until === undefined || f.until === null ? {} : { until: f.until };
  }
  /** 期限の残りを、相手のシャードへの要求に運ぶ形 (anchor の prepare と確かめ)。期限がなければ、何も運ばない。 */
  private leftOf(f: { until?: number | null }): { left?: number } {
    return f.until === undefined || f.until === null ? {} : { left: Math.max(0, f.until - this.deps.clock.now()) };
  }
  /** 待ちの結果が、期限で終えた待ちか。そうなら、その誤り。 */
  private cutBy(o: Outcome<unknown> | undefined): Overdue | null {
    return o !== undefined && !o.ok && o.error instanceof Overdue ? o.error : null;
  }

  // ---- 受け持ち始める前の時刻の読み (docs/design-refresh-across-move.md の不変条件 B。モデル M23c、M23d、M23g、M23h) ----

  /**
   * 読みのうち、受け持ち始めた時刻より前の部分 (sources の ask)。前の持ち主に尋ねる。lo は、読みの時刻 T である。
   * 主キーの範囲は、そのグループの全体を尋ねて、グループの全体を取り替える (askedSpans)。グループの行は、どれも同じ時刻から受け持って
   * いる。1 行だけを T の行に取り替えると、同じグループの、いまの行と、シャードの中の UNIQUE で当たることがある。同じ範囲を 2 度は尋ねない。
   */
  private readAsks(spans: readonly Span[], T: Ts): Ask[] {
    const out: Ask[] = [];
    const seen = new Set<string>();
    for (const span of spans) {
      for (const s of this.askedSpans(span, T)) {
        const a: Ask = { to: s.r.from_id, epoch: s.r.epoch, span: s.span, lo: T, up: s.start };
        const k = askKey(a);
        if (!seen.has(k)) out.push(a);
        seen.add(k);
      }
    }
    return out;
  }

  /** 範囲 span の、T が受け持ち始めた時刻より前の部分。主キーの範囲は、そのグループの範囲にする (readAsks)。 */
  private askedSpans(span: Span, T: Ts): Extract<Source, { held: "ask" }>[] {
    const asked = this.sources(span, T).filter((s): s is Extract<Source, { held: "ask" }> => s.held === "ask");
    return asked.map((s) => (s.span.kind === "pk" ? { ...s, span: { kind: "sk", table: s.span.table, sk: s.span.sk } } : s));
  }

  /** 読みの尋ねを、宛先 (渡した側と、移動の epoch) ごとの historyRead の要求にまとめる。 */
  private historyReadCalls(asks: readonly Ask[], T: Ts, deps: Dep[]): PeerCall[] {
    const by = new Map<string, { to: string; req: HistoryReadReq }>();
    for (const a of asks) {
      const key = `${a.to}\0${a.epoch}`;
      const g = by.get(key) ?? { to: a.to, req: { from: this.id, epoch: a.epoch, T, items: [], deps } };
      by.set(key, g);
      g.req.items.push({ span: a.span, up: a.up });
    }
    return [...by.values()].map((g) => this.peer(g.to, "historyRead", g.req));
  }

  /**
   * 前の持ち主への読みの尋ねが失敗した。読みの誤りにする。誤りの種類は、文言で決める (シャードの間の RPC では、誤りの型が失われる)。
   * 前の持ち主が断るのは、T が自分の logLowWater か表定義の変更の床より古いとき (read too old)、変わった行が多すぎるとき (read too old)、
   * 要求の表定義が古いとき (not owner: stale schema) だけである。ほかの誤りは、尋ね方の誤りなので、そのまま利用者に見せる。
   */
  private askFailed(e: unknown): Error {
    const m = e instanceof Error ? e.message : String(e);
    if (m.startsWith("read too old: ")) return new ReadTooOld(m.slice("read too old: ".length));
    if (m.startsWith("conflict: ")) return new ConflictError(m.slice("conflict: ".length));
    if (m.startsWith("not owner: stale schema")) return new NotOwner(m.slice("not owner: ".length));
    return new SqlError(`a former owner could not answer the rows before a move: ${m}`);
  }

  /**
   * 残した版と渡した行で答える読みの時刻 T を、logLowWater と比べる。古ければ断る。比べるのは、残した版と渡した行を読むのと同じ同期区間で
   * ある (不変条件 D の「logLowWater との比べと、自分の記録の読みを、同じ同期区間で行う」)。残した版は、logLowWater が範囲の床以上になると
   * 消え (gcRetained)、渡した行を T まで戻す変更ログは、logLowWater まで切り詰められている。
   */
  private assertRetained(T: Ts): void {
    if (T < this.logLowWater) throw new ReadTooOld(`moved at ${this.logLowWater}`);
  }

  /**
   * 行を自分の変更ログで T まで戻す読みの時刻 T を、読む表の表定義の変更の床と比べる。古ければ断る (不変条件 E の「床は、行を T まで戻す
   * シャードが見る」。M23j2 の m23j2_exact_*)。床より古い時刻まで戻すと、表定義の変更の前の形の before-image を、後の形の表に戻すことになる。
   * 見るのは、渡した行を戻す前の持ち主 (historyRead) と、自分の行を戻す読み (deltaAfter) である。いまの持ち主が尋ねた部分は、残した版を
   * 重ねるだけで戻さないので見ない (M23j の持ち主)。残した行イメージは、表定義の変更を受けている (reshapeRetained)。
   */
  private assertFloor(T: Ts, tables: readonly string[]): void {
    const floor = Math.max(this.logLowWater, this.floorOf(tables));
    if (T < floor) throw new ReadTooOld(`moved at ${floor}`);
  }

  /** 範囲 span が覆う表の定義。表の名前が "*" の範囲は、全部の表である。知らない表 (消した表) は、数えない。 */
  private defsOfSpan(span: Span): TableDef[] {
    if (span.table === ALL_OBJECTS) return [...this.defs.values()];
    const def = this.defs.get(span.table);
    return def ? [def] : [];
  }

  /** 範囲 span が掛かる token の区間。全表の範囲は claim、ほかは、その行かグループの区間である。 */
  private areasOfSpan(span: Span): Interval[] {
    if (isWideSpan(span)) return this.claimOf(span);
    const sk = (span as { sk: string }).sk;
    return [span.kind === "pk" ? this.areaOf(sk, span.pk) : this.areaOf(sk)];
  }

  /** 表 def の、区間 areas に掛かるグループ (shard key のキー文字列)。本体の表を、shard key の値ごとに 1 回読む。 */
  private groupsIn(def: TableDef, areas: readonly Interval[], outside = false): string[] {
    const cols = def.shardKey.map(q).join(", ");
    const { rows } = this.b.query(`SELECT ${tupleSql(def.shardKey.map(q))} FROM (SELECT DISTINCT ${cols} FROM ${q(def.name)})`, []);
    const out: string[] = [];
    for (const raw of rows) {
      const g = keyString(decodeTuple(parseTuple(raw[0] as string)));
      const inside = areas.some((x) => contains(x, blockOf(g)));
      if (inside !== outside) out.push(g);
    }
    return out;
  }

  /**
   * 残した版 (M23d。__kept) のうち、受け取りの記録 r の部分 span の、T 以下の確定の版。持ち主が、受け持っている間に、受け持ち始めた時刻
   * より小さい c で適用した確定の after-image である (pull に乗った intent の遅れた phase 2 と、受け取りの途中の確定)。
   * 欠陥のスイッチ keptLogOnly は、別に残した版ではなく、変更ログから取る (m23d_red_log_only)。変更ログは c で世代を分けるので、こういう版は
   * 古い世代に入り、T より先に切り詰められる。
   */
  private keptVersions(r: ReceiveRecord, span: Span, T: Ts): RowVersion[] {
    const out: RowVersion[] = [];
    if (this.faults.keptLogOnly) {
      const until = this.periodEnd(r.epoch, span);
      this.logEach(`WHERE commit_ts <= ?`, [T], (c, _txn, blob, at) => {
        if (at < r.since || at >= until || (r.m !== null && c >= r.m)) return;
        for (const ch of decode<Change[]>(blob)) {
          if (this.defs.has(ch.table) && declares(span, ch)) out.push({ table: ch.table, pk: ch.pk, sk: ch.sk, c, image: ch.after });
        }
      });
      return out;
    }
    for (const row of this.b.exec(`SELECT tbl, pk, sk, c, image FROM __kept WHERE epoch = ? AND c <= ?`, r.epoch, T)) {
      const v: RowVersion = {
        table: row.tbl as string, pk: row.pk as string, sk: row.sk as string, c: row.c as Ts, image: row.image === null ? null : decode<Tuple>(row.image as string),
      };
      if (this.defs.has(v.table) && declares(span, v)) out.push(v);
    }
    return out;
  }

  /**
   * 区間を受け持った期間の終わり (M23g の HELD_WINDOW)。after より後の epoch の受け取りの記録のうち、span の区間に掛かるものの、受け取りを
   * 始めた時計の最小である。なければ、期間は終わっていない。前の持ち主は、移動 after で手放してから、その区間を次に受け取り始めるまで、
   * その区間の確定を適用しない (phase 2 は、渡した印をたどって転送される)。
   */
  private periodEnd(after: number, span: Span): Ts {
    const areas = this.areasOfSpan(span);
    let end = Number.MAX_SAFE_INTEGER;
    for (const r of this.receives) if (r.epoch > after && r.since < end && areas.some((x) => overlaps(x, r))) end = r.since;
    return end;
  }

  /**
   * 前の持ち主として、T にその区間を持っていた部分 s の土台 (「前の持ち主の答え」、M23g の HELD_WINDOW と BASE_ONLY、M23c の RETAIN)。
   * 移動 h で渡した行を、その受け持ちの期間に適用した確定だけで、T まで戻す。渡した行は、ack の後は __handed に、ack の前は本体の表に
   * ある。期間は、s の受け取りの記録 (最初から持っていた部分は 0) の since から、その区間を次に受け取り始めた since までである。土台は
   * 時刻を持たない (c は null)。欠陥のスイッチ historyAllPeriods は、期間で区切らず、変更ログの全部の確定で戻す (m23g_red_no_window)。
   */
  private handedBase(h: number, s: Source, T: Ts): RowVersion[] {
    const span = s.span;
    const rows = new Map<string, RowVersion>();
    const put = (table: string, image: Tuple) => {
      const k = tupleKey(this.def(table), image);
      if (declares(span, { table, ...k })) rows.set(`${table}\0${k.pk}`, { table, pk: k.pk, sk: k.sk, c: null, image });
    };
    const group = isWideSpan(span) ? null : (span as { sk: string }).sk;
    const handed = group === null
      ? this.b.exec(`SELECT tbl, image FROM __handed WHERE epoch = ?`, h)
      : this.b.exec(`SELECT tbl, image FROM __handed WHERE epoch = ? AND sk = ?`, h, group);
    // 範囲の表の行だけを読む。ほかの表の行は、この尋ねの答えではなく、表定義の変更の後の古い形のこともある (その表の読みは、床が断る)。
    for (const r of handed) {
      const table = r.tbl as string;
      if (this.defs.has(table) && (span.table === ALL_OBJECTS || span.table === table)) put(table, decode<Tuple>(r.image as string));
    }
    const areas = this.areasOfSpan(span);
    for (const [g, k] of this.moved) {
      if (k.epoch !== h || k.acked || !areas.some((x) => overlaps(x, blockOf(g)))) continue;
      for (const def of this.defsOfSpan(span)) for (const row of selectGroup(this.b, def, g)) put(def.name, row);
    }
    const from = s.r?.since ?? 0;
    const until = this.periodEnd(h, span);
    const seen = new Set<string>();
    this.logEach(`WHERE commit_ts > ?`, [T], (_c, _txn, blob, at) => {
      if (!this.faults.historyAllPeriods && (at < from || at >= until)) return;
      for (const ch of decode<Change[]>(blob)) {
        if (!this.defs.has(ch.table) || !declares(span, ch)) continue;
        const key = `${ch.table}\0${ch.pk}`;
        if (seen.has(key)) continue;
        seen.add(key);
        if (ch.before === null) rows.delete(key);
        else rows.set(key, { table: ch.table, pk: ch.pk, sk: ch.sk, c: null, image: ch.before });
      }
      return seen.size <= this.K;
    });
    if (seen.size > this.K) throw new ReadTooOld(`delta exceeds K=${this.K}`);
    return [...rows.values()];
  }

  /**
   * 尋ねた部分の答え。前の持ち主の答えに、自分の残した版 (T 以下) を重ね、行ごとに、いちばん新しい版を取る (M23c の「重ねる」)。
   * 欠陥のスイッチ historyNoOverlay は、重ねない (m23c_red_no_merge、m23c_red_prev_above)。
   */
  private overlaid(asked: readonly Extract<Source, { held: "ask" }>[], answers: readonly { rows: RowVersion[] }[], T: Ts): RowVersion[] {
    const all = answers.flatMap((a) => a.rows);
    if (!this.faults.historyNoOverlay) for (const s of asked) all.push(...this.keptVersions(s.r, s.span, T));
    return newestVersions(all);
  }

  /** 範囲 span の区間の行を、本体の表から消す。呼び出し側の巻き戻しの中で呼ぶ。 */
  private clearSpan(span: Span): void {
    for (const def of this.defsOfSpan(span)) {
      if (span.kind === "pk") deleteRow(this.b, def, span.pk);
      else {
        const groups = isWideSpan(span) ? this.groupsIn(def, this.claimOf(span)) : [(span as { sk: string }).sk];
        for (const g of groups) for (const row of selectGroup(this.b, def, g)) deleteRow(this.b, def, tupleKey(def, row).pk);
      }
    }
  }

  /** 尋ねた部分の行を、答えの版と取り替える。呼び出し側の巻き戻しの中で呼ぶ。 */
  private replaceRows(spans: readonly Span[], rows: readonly RowVersion[]): void {
    for (const span of spans) this.clearSpan(span);
    for (const v of rows) if (v.image !== null) insertRow(this.b, this.def(v.table), v.image);
  }

  /**
   * 全表の読みが答える行を、claim の中の行に切る (M23h の BY_CLAIM)。本体の表には、claim の外の行があることがある。読み手の範囲表のほうが
   * 新しいときの、子へ渡す範囲の行、送り出して ack を待つ行、変更ログの before-image で戻った、渡した行である。切る表と claim を返す。
   * 切る要のないとき (claim が、自分のスナップショットの区間の全部を覆い、送り出し中の範囲も、ack を待つグループもなく、戻す行
   * restored が claim の中にある) は、何も返さず、表を読まない。呼び出し側は、行を T まで戻した後で、巻き戻しの中で切る (cut)。
   * 欠陥のスイッチ wideReadIgnoresClaim は、切らない (m23h_red_ignore_claim)。
   */
  private claimCuts(spans: readonly Span[], restored: readonly { table: string; image: Tuple | null }[]): { def: TableDef; claim: Interval[] }[] {
    if (this.faults.wideReadIgnoresClaim) return [];
    const out: { def: TableDef; claim: Interval[] }[] = [];
    for (const span of spans) {
      if (!isWideSpan(span)) continue;
      const claim = this.claimOf(span);
      const outside = this.snap.routing.ranges.some((r) => r.shard === this.id && !claim.some((x) => contains(x, r)))
        || this.fenced.some((x) => !x.done)
        || [...this.moved.values()].some((k) => !k.acked)
        || restored.some((t) => {
          if (t.image === null || !this.defs.has(t.table) || (span.table !== ALL_OBJECTS && t.table !== span.table)) return false;
          return !declares(span, { table: t.table, ...tupleKey(this.def(t.table), t.image) });
        });
      if (outside) for (const def of this.defsOfSpan(span)) out.push({ def, claim });
    }
    return out;
  }

  /** claimCuts が返した表から、claim の外のグループの行を消す。呼び出し側の巻き戻しの中で呼ぶ。 */
  private cut(cuts: readonly { def: TableDef; claim: Interval[] }[]): void {
    for (const { def, claim } of cuts) {
      for (const g of this.groupsIn(def, claim, true)) for (const row of selectGroup(this.b, def, g)) deleteRow(this.b, def, tupleKey(def, row).pk);
    }
  }

  /**
   * 取引が溜めた書き込み (要求の overlay) の行を、このシャードがいま持っているか。持っていなければ、やり直せる競合で断る。読みは、いま持つ
   * 行だけで答える (読みの経路の述語の「渡した」)。分割の前に書いた行が動くと、取引の溜めた書き込みは、書いたときのシャードのものとして
   * 残り、新しい持ち主への要求に乗らない (Hrana の baton で組み立て直した取引。未解決の問題 49、test/open/baton-own-write-across-split.test.ts)。
   * 受け取りの記録が動いた行を答えるようになった後 (不変条件 B) は、その書き込みを前の持ち主で重ねて答えると、同じ行を 2 つのシャードが
   * 答える。書き込みを分け直す規則が入るまでは、断る側にする。
   */
  private assertOverlayOwned(req: ExecReq): void {
    // 全表の範囲は、claim の中の行だけを答える (cutToClaims)。溜めた書き込みは、claim で切った後に重ねるので、claim の外の行の書き込みは、
    // 読み手の範囲表でその行を持つシャードの答えと、同じ行を 2 度答える (読み手の範囲表が、まだ move-start を適用していないこのシャードより
    // 新しいとき)。
    const wide = req.spans.filter(isWideSpan);
    for (const c of req.overlay ?? []) {
      const outside = wide.some((s) => (s.table === c.table || s.table === ALL_OBJECTS) && !declares(s, c));
      if (outside || this.notOwned(c.sk, this.areaOf(c.sk, c.pk)) !== null) {
        throw new ConflictError(`rows this transaction wrote moved to another shard in a split (${c.table} ${c.pk} is no longer on ${this.id}); roll back and run the transaction again`);
      }
    }
  }

  /**
   * 欠陥のスイッチ historyForWorker (m23c_red_no_epoch) の範囲。Worker の読みのうち、このシャードが移動で手放した区間の、手放した時刻
   * より前の T の読みである。正しいシャードは、こういう読みを not owner で断る (assertOwned)。スイッチは、渡した行で答えさせる。
   */
  private handedToWorker(spans: readonly Span[], T: Ts): { span: Span; fence: FencedRange; before: Ts }[] {
    const out: { span: Span; fence: FencedRange; before: Ts }[] = [];
    for (const span of spans) {
      if (isWideSpan(span)) continue;
      const sk = (span as { sk: string }).sk;
      const area = span.kind === "pk" ? this.areaOf(sk, span.pk) : this.areaOf(sk);
      if (this.mineInSnapshot(area)) continue;
      const fence = [...this.fenced].reverse().find((x) => contains(x, area));
      const m = this.moved.get(sk)?.m;
      if (fence && m !== undefined && T < m) out.push({ span, fence, before: m });
    }
    return out;
  }

  // ---- 表定義のものの epoch ----

  /**
   * 頼るもの d の、このシャードのスナップショットでの epoch (docs/design-catalog-epoch.md の「表ごとの epoch」)。書き込みとして頼るものは
   * 書き込みの epoch、ほかは読みの epoch である。このシャードが知らない名前は 0 で、要求のほうが新しければ、列を適用してから比べ直す。
   * 欠陥のスイッチ writeComparesRead は、書き込みも読みの epoch と比べる (M24 の m24_red_write_epoch)。
   */
  private epochOf(d: Dep): number {
    const o = this.snap.objects[d.name];
    if (!o) return 0;
    return d.write && !this.faults.writeComparesRead ? o.write : o.read;
  }
  /** 要求が頼るもの d の epoch が、このシャードのものと違うときの、断る誤り。計画を取り直させる (経路の拒否と同じ)。 */
  private staleSchema(d: Dep): NotOwner {
    return new NotOwner(`stale schema: ${d.name} is at ${d.write ? "write " : ""}epoch ${this.epochOf(d)} on shard ${this.id}, and the request was planned at epoch ${d.epoch}`);
  }

  // ---- 同期区間 ----

  /**
   * 同期区間に入る。要求を処理する関数は、待つ段 (表定義の適用、グループの到着、intent の決着、行ロックの待ち) を終えたら
   * これを呼び、返った印を使って、await を挟まずに状態を読み書きする。もう一度待ったら、もう一度呼ぶ。
   *
   * 待っている間に変わり得ることを、ここで確かめ直す。入口ごとに手で並べない。確かめるのは、引数に挙げたことである。
   *   deps: 要求が頼る表定義のもの (表と view) が、どれも、まだ現行か。入口で確かめた後、行ロックや intent の決着を待っている間に
   *     DDL が適用されることがある。そのまま書くと、新しいグローバル index を保守しない古い計画が通ってしまう。
   *   spans、writes、at: 読む範囲と書く行を、読む時刻でこのシャードが持っているか (assertOwned)。所有は token の区間で
   *     確かめる。1 行は token 1 つ、shard key の範囲はブロックの全体、全表の範囲は読み手の claim である。
   * 確かめるだけで、状態は変えない。時計を進める、数える、ロックを延ばすのは、呼び出し側が区間の中でする。
   */
  private enter(claim: Plan & Rows): Section<Check>;
  private enter(claim: Plan): Section<"schema">;
  private enter(claim: Rows): Section<"owned">;
  private enter(claim: Partial<Plan> & Partial<Rows>): Section<Check> {
    const rechecked: { schema?: true; owned?: true } = {};
    if ("deps" in claim) {
      const moved = this.faults.noSchemaRecheck ? undefined : claim.deps!.find((d) => d.epoch !== this.epochOf(d));
      if (moved) throw this.staleSchema(moved);
      rechecked.schema = true;
    }
    if ("spans" in claim) {
      const rows = claim as Rows;
      try {
        this.assertOwned(rows);
      } catch (e) {
        // 入口の尋ね直し (M23p の ENTER_NA = 1。未解決の問題 65)。待ちの後の入口が、受け取り中の範囲の、まだ届いていないグループに当たった。
        // 前の持ち主に尋ねている間 (か、intent の決着や行ロックを待つ間) に、範囲が出て行って、また戻り始めた。断る理由は移動だけなので、
        // 競合で断らずに尋ね直させる。呼び出し側は、グループの到着の待ちからやり直し、届いた後のいまの記録で尋ね直す。尋ねない入口
        // (lockedExec、execAuto) も、同じに到着の待ちからやり直す。欠陥のスイッチ enterRefusesUnarrived は、競合で断る。
        if (e instanceof NotArrived && !this.faults.enterRefusesUnarrived) throw new Reask();
        throw e;
      }
      // 不変条件 C (M23g の RECHECK)。読みと確かめが、同期区間に入る前に前の持ち主に尋ねたものは、いまの受け取りの記録から決まる尋ねと
      // 同じでなければならない。尋ねてから入るまでに、範囲が別のシャードを回って戻ってくると、受け取りの記録 (区間ごとの、移動の epoch) が
      // 変わっている。その間の確定は、自分の記録にも、尋ねた答えにもない。「尋ねるものがない」と決めたことも、同じに確かめ直す。
      // 違えば、呼び出し側に尋ね直させる (Reask)。欠陥のスイッチ enterSkipsRecordCheck は、確かめ直さない。
      const need = this.faults.enterSkipsRecordCheck ? null
        : rows.windows !== undefined ? this.checkAsks(rows.windows, rows.validating)
          : rows.at !== null && rows.asked !== undefined ? this.readAsks(rows.spans, rows.at) : null;
      if (need !== null) {
        const asked = rows.asked ?? [];
        if (need.length !== asked.length || need.some((a, i) => askKey(a) !== asked[i])) throw new Reask();
      }
      rechecked.owned = true;
    }
    return Section[ENTER](rechecked as { schema: true; owned: true });
  }

  // ---- ライブ移動 ----

  /** 範囲の移動の途中か。送り出し中 (fence 済みで未完了) か、受け取り中である。 */
  private moving(): boolean {
    return this.incoming.length > 0 || this.fenced.some((f) => !f.done);
  }

  moves(_req: Record<string, never>): { outgoing: (Interval & { to: string })[]; incoming: (Interval & { from: string })[] } {
    return {
      outgoing: this.fenced.filter((f) => !f.done).map((f) => ({ start: f.start, end: f.end, to: f.to })),
      incoming: this.incoming.map((x) => ({ start: x.start, end: x.end, from: x.from_id })),
    };
  }



  // ---- 移動の記録の入口 (計画書の不変条件 15。docs/design-move-messages.md、モデル M5d) ----
  //
  // シャードの間の要求と応答には期限がないので、移動の要求と応答は、その移動が閉じた後に届くことがある。シャードは、自分が生きた記録を
  // 持つ移動の epoch を名指しする要求と応答でだけ、渡した記録 (__moved、__moved_txn、ack で消す行と intent、__fenced の done) と、受け取った
  // 記録 (入れる行と intent、__arrived、__incoming の done と m) を変える。生きた記録は、親では __fenced の done = 0 の行、子では
  // __incoming の done = 0 の行である。ほかの epoch の要求と応答には、状態を変えずに答える。親は「渡し終えた」と、いまの時計を答え、子は
  // 応答を捨てる。
  // 入口は、渡す側 (handing) と受け取る側 (receiving) に 1 つずつある。入口だけが印 (Handing、Receiving) を作り、記録を書く関数は、
  // その印を引数に取る。印 (メモリの moved と arrived) は、記録を書いた後で、記録から作り直す (remark)。

  /**
   * 渡す側の入口。子からの移動の要求 (listGroups、pull、ack、finishMove) が名指しする移動の fence を引く。epoch は移動の move-start の
   * epoch で、親はその epoch まで列を適用してから引く (M21 の PULL_AT_EPOCH)。区間も、その fence の区間でなければならない。fence は epoch で
   * 名指しする。区間で引くと、終わった移動の遅れた要求が、同じ区間の後の移動の fence に当たる。
   *   fence が生きている (done = 0)   印を返す。渡した記録を書けるのは、この印を持つ関数だけである。
   *   fence が終わっている (done = 1) "finished" を返す。呼び出し側は、状態を変えずに答える。
   *   その fence がない               null を返す。
   * 欠陥のスイッチ pullWithoutEpoch は、move-start を適用していない (fence していない) 親が、頼まれた区間を、頼んだシャードへ渡す。
   * 欠陥のスイッチ rehandFinished は、終わった fence にも印を返す (5808b08 のコード。M5d の m5d_red_rehand)。
   */
  private handing(req: Interval & { epoch: number; to?: string }): Handing | "finished" | null {
    const fence = this.fenced.find((x) => x.epoch === req.epoch && sameInterval(x, req));
    if (!fence) {
      return this.faults.pullWithoutEpoch ? Handing[HAND]({ ...intervalOf(req), to: req.to ?? "", done: 0, epoch: req.epoch }) : null;
    }
    return fence.done && !this.faults.rehandFinished ? "finished" : Handing[HAND](fence);
  }

  /**
   * 受け取る側の入口。渡す側の応答が名指しする移動 epoch を、受け取り中 (__incoming の done = 0) なら、印を返す。受け取った記録を書ける
   * のは、この印を持つ関数だけである。受け取り中でなければ null を返し、呼び出し側は応答を捨てる。受け取りも epoch で名指しする。
   * pieces は、応答が piece を運ぶか (運ばなければ、受け取り終える答えである)。欠陥のスイッチが、応答の種類ごとにある。どちらも 5808b08 の
   * コードで、M5d の m5d_red_child_stale の 2 つの run である。
   *   childAcceptsStale         受け取り終えた移動の piece も受け取る (member6Test。受け取り直した後に消した行が戻る)。
   *   finishIncomingByInterval  受け取り終える答えを、epoch ではなく区間で引く。名指しされた移動と同じ区間の、いまの受け取りを終える
   *                             (closeEarlyTest。移動 1 の遅れた答えが、移動 3 の受け取りを終える)。
   */
  private receiving(epoch: number, pieces = false): Receiving | null {
    const range = this.incoming.find((x) => x.epoch === epoch);
    if (range) return Receiving[RECEIVE](range);
    if (!(pieces ? this.faults.childAcceptsStale : this.faults.finishIncomingByInterval)) return null;
    const past = this.b.exec(`SELECT lo AS start, hi AS "end", from_id, epoch FROM __incoming WHERE epoch = ?`, epoch)[0] as unknown as IncomingRange | undefined;
    if (!past) return null;
    if (pieces) return Receiving[RECEIVE](past);
    const same = this.incoming.find((x) => sameInterval(x, past));
    return same ? Receiving[RECEIVE](same) : null;
  }

  /**
   * 範囲のグループを列挙する。fence の後に呼べば取り残しはない。
   * ack されていないグループは移動済みでも返す。子が受け取る前に落ちると応答が失われるからである。
   * 渡して ack を受けたと数えるのは、この移動 (fence の epoch) で渡したグループだけである。前の移動で渡して、受け取り直したグループは数えない。
   * 状態は変えない。生きた fence がなければ (渡し終えたか、その移動の fence がない)、挙げるものがないと答える。渡し終えた親の範囲には、
   * その移動の行も intent も残っていない。範囲が戻った後なら、そこにあるのは、いまの持ち主としての行である。
   */
  private listGroups(req: Interval & { limit: number; cursor?: GroupCursor | null; epoch: number }): { groups: string[]; cursor: GroupCursor | null } {
    // ブロックを途中で切る範囲では、範囲の中に行か intent を持つグループだけを挙げることになる。いまは、切らない範囲だけを受ける。
    this.wholeSlotsOnly(req);
    const h = this.handing(req);
    if (!(h instanceof Handing)) return { groups: [], cursor: null };
    const epoch = h.fence.epoch;
    const handed = (g: string) => {
      const k = this.moved.get(g);
      return k !== undefined && k.epoch === epoch && k.acked;
    };
    const out: string[] = [];
    const seen = new Set<string>();
    const add = (g: string) => {
      const slot = slotOf(g);
      if (slot >= req.start && slot < req.end && !handed(g) && !seen.has(g)) {
        seen.add(g);
        out.push(g);
      }
    };
    // 表は名前の順に、表の中は shard key の順に読み、前回の続きから始める。
    // 毎回先頭から読むと、行ごとに shard key が違う表 (既定の `id INTEGER PRIMARY KEY`) では、
    // 呼ぶたびに全行を読み直し、全部を配列に持つことになる。
    const tables = [...this.defs.keys()].sort();
    let cursor: GroupCursor = req.cursor ?? { table: tables[0] ?? null, after: null };
    while (cursor.table !== null) {
      const def = this.defs.get(cursor.table);
      if (def) {
        const cols = def.shardKey.map(q).join(", ");
        const keyset = cursor.after !== null && cursor.after.every((v) => v !== null);
        const where = keyset ? `WHERE (${cols}) > (${def.shardKey.map(() => "?").join(", ")})` : "";
        const skip = keyset ? 0 : (cursor.skip ?? 0);
        // shard key の値は、タプルで読む。素の列で読むと、DO のドライバは 2^53 を超える INTEGER を丸める。丸めたキーのグループは、
        // 移動で運ばれずに取り残される。
        const { rows } = this.b.query(
          `SELECT ${tupleSql(def.shardKey.map(q))} FROM (SELECT DISTINCT ${cols} FROM ${q(def.name)} ${where} ORDER BY ${cols} LIMIT -1 OFFSET ${skip})`,
          keyset ? cursor.after! : [],
        );
        let read = 0;
        for (const raw of rows) {
          read++;
          const r = decodeTuple(parseTuple(raw[0] as string));
          add(keyString(r));
          if (out.length >= req.limit) {
            // NULL を含む shard key は行の比較で絞れないので、読んだ数で続きを表す。
            const next: GroupCursor = r.every((v) => v !== null)
              ? { table: cursor.table, after: r }
              : { table: cursor.table, after: null, skip: skip + read };
            return { groups: out, cursor: next };
          }
        }
      }
      const name: string = cursor.table;
      cursor = { table: tables.find((t) => t > name) ?? null, after: null };
    }
    // 行のないグループも運ぶ。intent だけがある場合と、ack が届いていない場合である。
    for (const r of this.b.exec(`SELECT DISTINCT sk FROM __intents`)) add(r.sk as string);
    for (const [g, k] of this.moved) if (k.epoch === epoch) add(g);
    // 生きている行ロックだけがあるグループも運ぶ (不変条件 F)。取引が入れて、まだ確定していない行のロックと、ない行のロック読みである。
    // 行はシャードの表にないので、上の列挙に出ない。運ばないと、ロックが親に取り残される。欠陥のスイッチ locksStayOnMove は運ばない。
    // skipLockOnlyGroups (M23n の規則 3 を外す) は、ロックだけのグループを挙げない。
    if (!this.faults.locksStayOnMove && !this.faults.skipLockOnlyGroups) for (const g of this.lockedGroups()) add(g);
    return { groups: out, cursor: null };
  }





  /**
   * グループ g を、生きた fence の宛先へ渡したと記録し、渡した時刻 m を返す (__moved と、g の intent の取引ごとの __moved_txn)。
   * 印は、記録を書いた後で、記録から作る。書き込みが失敗すれば、印は付かない。
   */
  private handGroup(h: Handing, g: string, intents: Row[]): Ts {
    const f = h.fence;
    const m = this.issue();
    const wrote: MoveWrite = { kind: "handed", g, m, to: f.to, epoch: f.epoch };
    // 欠陥のスイッチ markBeforeWrite: 印を、記録の書き込みより前に付ける。書き込みが失敗しても、印はメモリにだけ残る (5808b08 のコード)。
    if (this.faults.markBeforeWrite) this.marked(wrote);
    this.b.tx(() => {
      this.b.exec(
        `INSERT INTO __moved(g, lo, hi, "after", up_to, m, dest, epoch) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, g, f.start, f.end, END, END, m, f.to, f.epoch,
      );
      for (const i of intents) {
        this.b.exec(
          `INSERT OR IGNORE INTO __moved_txn(txn, g, lo, "after", dest, epoch) VALUES (?, ?, ?, ?, ?, ?)`, i.txn as string, g, f.start, END, f.to, f.epoch,
        );
      }
    });
    if (!this.faults.markBeforeWrite) this.marked(wrote);
    return m;
  }

  /**
   * 生きた fence の移動で渡して、ack を待っているグループの、行と intent を消す。子が受け取った後である。その移動で渡していない
   * グループと、もう ack を受けたグループには、何もしない。
   * 消す行は、同じ取引で、渡した行の表 (__handed) へ移す (docs/design-refresh-across-move.md の「読みの経路の述語」の「渡した行」。M23c の
   * RETAIN)。前の持ち主として、受け持っていた時刻の読みに尋ねられたときの土台である。本体の表には残さない。いまの読みは、渡した行を
   * 使わず、範囲が戻ってくれば、戻った行と同じ主キーで並ぶからである。
   */
  private dropHanded(h: Handing, groups: string[]): void {
    const acked = new Set<string>();
    this.b.tx(() => {
      for (const g of groups) {
        const known = this.moved.get(g);
        if (!known || known.acked || known.epoch !== h.fence.epoch || acked.has(g)) continue;
        for (const def of this.defs.values()) {
          for (const row of selectGroup(this.b, def, g)) {
            const pk = tupleKey(def, row).pk;
            // 欠陥のスイッチ dropHandedRows: 渡した行を残さない (foundation-4 までの ack。M23c の m23c_red_no_retain)。
            if (!this.faults.dropHandedRows) {
              this.b.exec(
                `INSERT OR REPLACE INTO __handed(epoch, tbl, pk, sk, m, image) VALUES (?, ?, ?, ?, ?, ?)`, h.fence.epoch, def.name, pk, g, known.m, encode(row),
              );
            }
            deleteRow(this.b, def, pk);
          }
        }
        this.b.exec(`DELETE FROM __intents WHERE sk = ?`, g);
        this.b.exec(`UPDATE __moved SET acked = 1 WHERE g = ? AND epoch = ?`, g, h.fence.epoch);
        acked.add(g);
      }
    });
    // 印は、記録を書いた取引の後で作り直す。取引が失敗して巻き戻れば、印も変えない。
    this.marked({ kind: "acked", groups: acked });
    // 運んだ行ロックの、ここに残した写しも消す (不変条件 F。M23e の ack)。
    this.dropLockCopies(h, acked);
  }

  /** 生きた fence に、渡し終えた印を付ける。以後、この移動の要求には、状態を変えずに答える。 */
  private markHanded(h: Handing): void {
    this.b.exec(`UPDATE __fenced SET done = 1 WHERE epoch = ?`, h.fence.epoch);
    h.fence.done = 1;
  }

  /**
   * 子が受け取った piece の ack (ShardApi.ack)。piece は、運んだ移動の epoch と fence の区間を運ぶ。生きた fence の移動の piece だけを
   * 数える。終わった移動の遅れた ack は数えない。範囲が戻った後なら、受け取り直した行を消してしまう。
   */
  ack(req: { pieces: Piece[] }): void {
    // いまは、渡した piece はどれもグループの全体で、移動ごとにグループに 1 つである。グループの一部を指す ack は、渡した piece のものではない。
    const byMove = new Map<number, { range: Interval; groups: string[] }>();
    for (const p of req.pieces) {
      if (p.after !== null) continue;
      const of = byMove.get(p.epoch) ?? { range: p.range, groups: [] };
      of.groups.push(p.g);
      byMove.set(p.epoch, of);
    }
    for (const [epoch, { range, groups }] of byMove) {
      const h = this.handing({ ...range, epoch });
      if (h instanceof Handing) this.dropHanded(h, groups);
    }
  }

  /**
   * 範囲を渡し終えた印を付けて、子に渡す時刻を返す。呼ぶのは、移動の epoch まで列を適用した後である (finishMoveStep)。
   * もう渡し終えた移動には、時刻だけを答える。
   */
  private finishHanding(req: Interval & { epoch: number }): { m: Ts } {
    const h = this.handing(req);
    if (h instanceof Handing) this.markHanded(h);
    // fence の後、このシャードは範囲の行について何も答えていない。いま発行する時刻は、範囲について答えたどの読みの時刻よりも、
    // 確定したどの書き込みの時刻よりも大きい。もう終えた範囲にもう一度呼ばれても、新しく発行してよい (どちらの時刻も、この性質を持つ)。
    return { m: this.issue() };
  }

  /**
   * 受け取り中の移動の piece を入れる。この移動で、まだ届いていない piece の行と intent を入れ、到着を記録する (__arrived)。到着の
   * 記録は移動ごとにある。前の移動で届いて、その後に渡したグループが、範囲と一緒に戻ってきたら、それは新しい到着である
   * (docs/design-refresh-across-move.md の「実装がすること」の 5)。この移動でもう届いている piece には、何もしない。
   * 到着の印は、挿入と同じ同期区間で付ける。確定の待ちの間に、要求駆動の pull と背景の drain が同じグループを受け取ると、二重に
   * 挿入してしまう。応答は output gate が確定まで止めるので安全である。印は、書いた記録から作る (remark)。届いたグループの
   * 「渡した」印は、到着の記録のほうが新しいので外れる。
   */
  private storePieces(r: Receiving, pieces: PiecePayload[]): void {
    const fresh = pieces.filter((p) => !this.arrivedIn(p.g, r.range));
    this.b.tx(() => {
      for (const p of fresh) {
        for (const { table, row } of p.rows) insertRow(this.b, this.def(table), row);
        for (const i of p.intents) {
          // intent より先に届いた、転送された終わり (EARLY)。終わった取引の intent は、行ロックの持ち主を消して入れる (STRIP)。
          const ended = typeof i.txn === "string" && this.early.get(carriedKey(lockIdOf(i.txn), r.range.epoch))?.released && !this.faults.endKeepsIntentOwner;
          this.b.exec(
            `INSERT OR IGNORE INTO __intents(tbl, pk, sk, txn, anchor, prepare_ts, change, lock) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
            i.tbl ?? null, i.pk ?? null, i.sk ?? null, i.txn ?? null, i.anchor ?? null, i.prepare_ts ?? null, i.change ?? null, ended ? null : (i.lock ?? null),
          );
        }
        this.b.exec(
          `INSERT OR IGNORE INTO __arrived(g, lo, hi, "after", up_to, m, epoch) VALUES (?, ?, ?, ?, ?, ?, ?)`,
          p.g, p.range.start, p.range.end, posKey(p.after), posKey(p.upTo), p.m, r.range.epoch,
        );
      }
    });
    this.marked({ kind: "arrived", pieces: fresh, epoch: r.range.epoch });
    for (const p of fresh) this.observe(p.m);
    // 運ばれた行ロックを入れる (不変条件 F)。行と同じ 1 歩の中で入れるので、届いた行を読む文は、どれもロックを見る。もう届いていた piece の
    // ロックは入れない。その後に放されたロックが、遅れた応答で戻るからである。ロックが戻ってきたなら (範囲が前の持ち主へ戻った)、前の移動で
    // ここから運んだ記録は、もう転送に使わない。
    for (const p of fresh) {
      this.installCarried(r, p.locks);
      this.dropReturnedRecords(r, p.locks);
    }
  }

  /**
   * 受け取り中の移動に、受け取り終えた印を付ける。m は、渡した側が、渡し終えた後に発行した時刻である (finishMove の応答か、pull への
   * 「渡し終えた」の答え)。
   * 行のあるグループは、pull が時刻を運び、時計はそこまで進んでいる (storePieces)。渡す側に行のなかったグループは運ばれないので、
   * 渡す側の時計を、ここで受け取る。受け取らないと、渡す側が「行はない」と答えた時刻より小さい時刻で、その行を書いてしまい、
   * 答え済みの読みが、後から書き込みの後になる (モデル M5b の noWriteBelowRead)。
   * 記録は消さずに、終えた印と、渡した側から受け取った時刻を残す。メモリからは外すので、移動の途中ではなくなる。残した記録が、範囲の床で
   * あり、移動をまたぐ確かめがたどる受け取りの記録である。記録は受け取りごとにあり、書き換えるのは、いま受け取っている移動の行だけで
   * ある (docs/design-refresh-across-move.md の「実装がすること」の 5)。前の受け取りの m を書き換えると、尋ねる列が、どの受け取りを
   * たどるかを選べなくなる。
   */
  private markReceived(r: Receiving, m: Ts): void {
    const cur = r.range;
    if (!this.faults.finishWithoutClock) this.observe(m);
    this.b.exec(`UPDATE __incoming SET done = 1, m = ? WHERE epoch = ? AND done = 0`, m, cur.epoch);
    this.incoming = this.incoming.filter((x) => x !== cur);
    // この移動の piece は、もう受け取らない。ロックより先に届いた転送 (不変条件 F の EARLY) も、もう当てるロックがない。
    for (const k of [...this.early.keys()]) if (k.endsWith(`\0${cur.epoch}`)) this.early.delete(k);
    // 受け取りの記録 (範囲の床が決まった) を、表から作り直す。
    this.loadReceives();
    // 範囲が前の持ち主へ戻ったとき、運ばれなかった (行も intent もない) グループの「渡した」印は、受け取り終えたここで外れる。終えた
    // 記録が変えるのは、その範囲のグループの「渡した」印だけなので、その印を作り直す (marked)。
    this.marked({ kind: "received", range: cur });
  }

  /**
   * 移動 epoch を受け取り終えた印を付ける (ShardApi.finishIncoming)。その移動を受け取り中でなければ (もう受け取り終えた)、何もしない。
   * 時計も進めない。
   */
  finishIncoming(req: { epoch: number; m: Ts }): void {
    const r = this.receiving(req.epoch);
    if (r) this.markReceived(r, req.m);
  }

  health(_req: Record<string, never>): ShardHealth {
    const one = (sql: string, ...params: Plain[]) => (this.b.exec(sql, ...params)[0]?.v as number | null) ?? 0;
    const oldest = one(`SELECT min(prepare_ts) v FROM __intents`);
    return {
      id: this.id, schema: this.schema, format: STORAGE_FORMAT, bytes: this.b.size(),
      intents: one(`SELECT count(*) v FROM __intents`),
      oldestIntentMs: oldest === 0 ? 0 : Math.max(0, this.deps.clock.now() - tsToPhysical(oldest)),
      unapplied: one(`SELECT count(*) v FROM __txn WHERE status = 'committed' AND done = 0`),
      redriveErrors: this.lastRedriveErrors,
      schemaError: this.schemaStuck ? `schema change of epoch ${this.schemaStuck.epoch}: ${this.schemaStuck.message}` : null,
      incoming: this.incoming.length,
      outgoing: this.fenced.filter((f) => !f.done).length,
      logGenerations: this.logGens().length,
    };
  }

  /**
   * 表の行を主キーの順に、after より後から limit 行まで返す。pk は columns の中の主キーの列の位置である。
   * 最新の確定済みの状態を読むだけで、時点はそろえない。移動の途中のシャードでは、同じ行が親と子の両方にあるので断る。
   */
  exportRows(req: { table: string; after: Value[] | null; limit: number; skip?: number }): { columns: string[]; rows: Value[][]; pk: number[] } {
    if (this.incoming.length > 0 || this.fenced.some((f) => !f.done)) throw new Migrating();
    const def = this.defs.get(req.table);
    if (!def) throw new SqlError(`no such table: ${req.table}`);
    const cols = def.pk.map(q).join(", ");
    // 列ごとに要素の式を掛けて、型ごと読む (docs/design-values.md の「エクスポートと取り込み」)。D∞ が作る文で、列の参照だけを
    // 読むので、包む CTE は要らない。PRIMARY KEY のない表は rowid も読む (行の所在を決める値である)。
    const columns = [...(def.implicitRowid ? ["rowid"] : []), ...def.columns];
    const list = columns.map((c) => selectElemSql(c === "rowid" ? "rowid" : q(c))).join(", ");
    const keyset = req.after !== null && req.after.every((v) => v !== null);
    const where = keyset ? `WHERE (${cols}) > (${def.pk.map(() => "?").join(", ")})` : "";
    const limit = Math.max(1, Math.min(req.limit, 5000));
    // 主キーに NULL を含む行は、行の比較では「その次」を表せない。その場合は、読んだ行数で続きを表す。
    const offset = keyset ? "" : ` OFFSET ${Math.max(0, Math.floor(req.skip ?? 0))}`;
    const { rows } = this.b.query(
      `SELECT ${list} FROM ${q(def.name)} ${where} ORDER BY ${cols} LIMIT ${limit}${offset}`, keyset ? req.after! : [],
    );
    const out: Value[][] = [];
    let bytes = 0;
    for (const raw of rows) {
      const r = raw.map(decodeElem);
      out.push(r);
      for (const v of r) bytes += sizeOf(v);
      // 1 回の応答が大きくなりすぎないよう、行数の上限より先にバイト数で切る。続きは次の呼び出しで読む。
      if (bytes > 4_000_000) break;
    }
    return { columns, rows: out, pk: def.pk.map((c) => columns.indexOf(c)) };
  }

  metrics(_req: Record<string, never>): ShardMetrics {
    const now = this.deps.clock.now();
    const s = this.stats;
    const total = [...s.groups.values()].reduce((a, b) => a + b, 0);
    const top = [...s.groups.entries()].sort((a, b) => b[1] - a[1])[0];
    const out: ShardMetrics = {
      id: this.id, size: this.b.size(), reads: s.reads, writes: s.writes,
      elapsedMs: s.at === 0 ? 0 : now - s.at,
      topGroup: top && total > 0 ? { g: top[0], share: top[1] / total } : null,
      migrating: this.incoming.length > 0 || this.fenced.some((f) => !f.done),
    };
    this.stats = { at: now, reads: 0, writes: 0, groups: new Map() };
    return out;
  }

  private count(kind: "reads" | "writes", spans: Span[], writes: Pick<Change, "sk">[] = []): void {
    // 起動後の最初の要求から数え始める。0 のままだと最初の報告の経過時間が 0 になり、
    // Autoscaler は眠っていたシャードの負荷を次の問い合わせまで判断できない。
    if (this.stats.at === 0) this.stats.at = this.deps.clock.now();
    this.stats[kind]++;
    if (this.stats.groups.size > 4096) return;
    for (const sk of this.sksOf(spans, writes)) this.stats.groups.set(sk, (this.stats.groups.get(sk) ?? 0) + 1);
  }

  // ---- 行ロック ----

  private lockKey(table: string, pk: string): string {
    return `${table}\0${pk}`;
  }

  liveLock(key: string): RowLock | undefined {
    const l = this.locks.get(key);
    if (!l) return undefined;
    const lease = this.leases.get(l.txn);
    if (!lease || lease.until <= this.deps.clock.now()) {
      this.expire(l.txn);
      return undefined;
    }
    return l;
  }

  /** 行のロックの期限 (持ち主の取引の lease の期限)。ロックがなければ undefined。殻が、待ち手を起こすタイマーを掛けるのに使う。 */
  lockExpiry(key: string): number | undefined {
    const l = this.locks.get(key);
    return l ? this.leases.get(l.txn)?.until : undefined;
  }

  /** 取引の lease が切れた。取引のロックを全部消し、待ち手を起こす。lease も忘れる。 */
  private expire(txn: string): void {
    this.leases.delete(txn);
    for (const [key, l] of this.locks) {
      if (l.txn !== txn) continue;
      this.locks.delete(key);
      this.wakeNext(key);
    }
  }

  /** 取引 txn に、生きている行ロックがあるか。期限を過ぎた lease は、ここで片付ける。 */
  private hasLocks(txn: string): boolean {
    const lease = this.leases.get(txn);
    if (!lease) return false;
    if (lease.until <= this.deps.clock.now()) {
      this.expire(txn);
      return false;
    }
    return true;
  }

  /**
   * 取引の lease を、要求か renew が運ぶ lease で延ばす (docs/design-lock-lease.md の「シャードがすること」)。
   *   取引の生きているロックがなければ、何もしない。lease も作らない。期限を過ぎたロックは、延長では戻らない (EXTEND_ONLY)。
   *   運ばれた版が、持っている版より大きければ、期限を、受けた時刻 + 残りにする。等しいか小さければ、何もしない。受けたことのある版の
   *   延長が、ランタイムの再試行で何度届いても、延びない (EPOCH_CHECK)。
   * 欠陥のスイッチ perShardLockTtl は、運ばれた lease を見ない。leaseIgnoresEpoch は、版を比べずに延ばす。
   */
  private extend(txn: string, lease: TxnLease | undefined): void {
    if (!lease || this.faults.perShardLockTtl || !this.hasLocks(txn)) return;
    const mine = this.leases.get(txn)!;
    const until = this.deps.clock.now() + lease.ms;
    if (this.faults.leaseIgnoresEpoch) mine.until = Math.max(mine.until, until);
    else if (lease.epoch > mine.epoch) mine.until = until;
    mine.epoch = Math.max(mine.epoch, lease.epoch);
  }

  wakeNext(key: string): void {
    const q2 = this.waiters.get(key);
    const next = q2?.shift();
    if (q2 && q2.length === 0) this.waiters.delete(key);
    next?.wake();
  }

  private wakeAll(key: string): void {
    // 列の写しをたどる。起こされた待ち手は、その場で同じ列から自分を消す (殻の waitForRow の leave)。列そのものをたどると、
    // 1 つおきに飛ばされ、飛ばされた待ち手は、行が空いた後も待ちの期限 (5 秒) まで待って失敗した
    // (test/waiters-behind-intent.test.ts。2026-11-14 に、核と殻に分ける作業で見つけた)。
    const list = [...(this.waiters.get(key) ?? [])];
    this.waiters.delete(key);
    for (const w of list) w.wake();
  }

  /**
   * 行のロックを与える。ロックは、取引の lease に加わる。lease がまだなければ、要求の lease で作る。arrived は、要求が着いた時刻である
   * (ロックを待った後で与えるときも、期限は、着いた時刻 + 残りで決める。待っている間の文を、文を受けたシャードだけが延ばすと、行が 1 つの
   * シャードにある取引だけが、長くロックを持つ)。lease を運ばない要求 (試験が直に送る) の期限は、着いた時刻 + TTL である。
   */
  private grant(key: string, owner: LockOwner, arrived: number): void {
    if (!this.hasLocks(owner.txn)) {
      // 欠陥のスイッチ perShardLockTtl と localLockLease は、自分の時計で期限を決める (arrive)。
      const own = this.faults.perShardLockTtl ? this.ttl() : this.faults.localLockLease ? this.leaseMs() : undefined;
      const until = own !== undefined ? this.deps.clock.now() + own : arrived + (owner.lease?.ms ?? this.ttl());
      this.leases.set(owner.txn, { until, epoch: owner.lease?.epoch ?? 0 });
    }
    this.locks.set(key, owner);
  }

  private ttl(): number {
    return this.deps.lockTtlMs ?? LOCK_TTL_MS;
  }

  /** 取引の lease の長さ (TTL + 余裕。docs/design-lock-lease.md)。 */
  private leaseMs(): number {
    return this.ttl() + this.ttl() * (LOCK_LEASE_SLACK_MS / LOCK_TTL_MS);
  }

  /**
   * ロックを取る文が着いた。取引の lease を、要求の lease で延ばす。
   * 欠陥のスイッチ perShardLockTtl (2026-11-17 までの形) は、自分の時計で TTL だけ延ばす。localLockLease は、自分の時計で lease の長さ
   * (TTL + 余裕) だけ延ばす。どちらも、文を受けたシャードのロックだけが延びる。
   */
  private arrive(me: LockOwner): void {
    if (this.faults.perShardLockTtl || this.faults.localLockLease) {
      const mine = this.hasLocks(me.txn) ? this.leases.get(me.txn)! : undefined;
      const ttl = this.ttl();
      if (mine) mine.until = this.deps.clock.now() + (this.faults.localLockLease ? this.leaseMs() : ttl);
      if (mine && me.lease) mine.epoch = Math.max(mine.epoch, me.lease.epoch);
      return;
    }
    this.extend(me.txn, me.lease);
  }

  private releaseLocks(txn: string): void {
    const id = lockIdOf(txn);
    this.leases.delete(id);
    for (const [key, l] of this.locks) {
      if (l.txn !== id) continue;
      this.locks.delete(key);
      this.wakeNext(key);
    }
  }

  // ---- 行ロックを失った取引の COMMIT (未解決の問題 59、64。docs/design-refresh-across-move.md の「Worker 側の残り (2026-11-17)」の 4、
  // モデル M24d) ----
  //
  // COMMIT を、表の行ロックを持つ取引の文として、書き込みの文と同じに扱う。シャードの側の規則は 4 つである。
  //   HOLD_COMMIT     COMMIT の書き込みが、開いている試みの書き込み禁止に当たったら、断るときに、その行のロックを取引に与える (holdAtCommitFence)。
  //   VALIDATE_FIRST  与える前に、その書き込みを確かめる。別の接続が書いた行なら、競合で断り、ロックを与えない (prepareSync、commitLocalStep)。
  //   KEEP_LOCKS      中止された試みの後も、取引の行は、ロックか intent に守られ続ける。持ち主の決めた形 (2): prepare は、intent を置いた行の
  //                   ロックだけを放し (releaseRowLocks)、中止の abort は、消す intent の行のロックを与え直す (dropAbortedIntent)。intent を
  //                   置かない行 (ロックを取って読んだだけの行) のロックは、prepare で放さない (形 (1)。確定の適用、取引の終わりの unlock、
  //                   lease の期限で放す。未解決の問題 64)。やり直す断り (範囲の移動と、書き込み禁止) でも、ロックを放さない。
  //   OWN_ABORTED     やり直しの prepare は、同じ取引の、中止と決まった前の試みの intent を、確かめる前に片付ける (clearOwnAborted)。

  /**
   * 取引 txn の、行 rows のロックだけを放す (2PC の prepare が、intent を置いた行のロックを放す。KEEP_LOCKS の (2))。ほかの行のロック
   * (ロックを取って読んだだけの行) は放さない。取引のロックがなくなれば、lease も忘れる。
   */
  private releaseRowLocks(txn: string, rows: readonly Pick<Change, "table" | "pk">[]): void {
    const id = lockIdOf(txn);
    for (const r of rows) {
      const key = this.lockKey(r.table, r.pk);
      if (this.locks.get(key)?.txn !== id) continue;
      this.locks.delete(key);
      this.wakeNext(key);
    }
    if (![...this.locks.values()].some((l) => l.txn === id)) this.leases.delete(id);
  }

  /**
   * prepare が置く intent に書く、取引の行ロックの持ち主 (Intent.lock)。lease は、このシャードにある取引の lease で、なければ要求が運ぶ
   * 残りである。楽観の取引 (要求が lock を運ばない) は null。
   */
  private intentLock(req: Pick<PrepareReq, "txn" | "lock">): string | null {
    if (!req.lock) return null;
    const id = lockIdOf(req.txn);
    // 終わった取引の、遅れて届いた prepare。中止の abort が与え直すロックは、もう誰も放さないので、持ち主を書かない。
    if (this.ended.has(id) && !this.faults.regrantAfterEnd) return null;
    const mine = this.hasLocks(id) ? this.leases.get(id)! : undefined;
    const now = this.deps.clock.now();
    const until = mine?.until ?? (req.lock.lease ? now + req.lock.lease.ms : now);
    const epoch = mine?.epoch ?? req.lock.lease?.epoch ?? 0;
    return JSON.stringify({ txn: id, start: req.lock.start, ...(req.lock.holds ? { holds: req.lock.holds } : {}), until, epoch } satisfies IntentLock);
  }

  /**
   * 中止と決まった試みの intent i を消す。中止の abort (abortStep。anchor が送るもの、読み手と DDL の適用と再駆動が anchor に尋ねて決着
   * させるもの) と、やり直しの prepare の OWN_ABORTED が、どれもここを通る。悲観の取引の intent なら、その行のロックを、intent に書いた
   * 持ち主に与え直す (KEEP_LOCKS の (2)。intent が、ここまで行を守ったので、確かめは要らない)。与え直したロックは、取引の lease に加わる
   * (このシャードに lease がなければ、intent に書いた lease。期限を過ぎていれば与え直さない。M25 の EXTEND_ONLY)。取引が終わっていれば
   * (ended)、与え直さない。欠陥のスイッチ prepareReleasesLocks は、与え直さない (2026-11-18 までの形)。regrantAfterEnd は、取引が終わって
   * いても与え直す。
   */
  private dropAbortedIntent(i: Intent): void {
    this.b.exec(`DELETE FROM __intents WHERE tbl = ? AND pk = ?`, i.tbl, i.pk);
    const key = this.lockKey(i.tbl, i.pk);
    if (i.lock && !this.faults.prepareReleasesLocks) {
      const o = JSON.parse(i.lock) as IntentLock;
      const held = this.liveLock(key);
      const live = this.hasLocks(o.txn);
      const ended = this.ended.has(o.txn) && !this.faults.regrantAfterEnd;
      if (!ended && (!held || held.txn === o.txn) && (live || o.until > this.deps.clock.now())) {
        if (!live) this.leases.set(o.txn, { until: o.until, epoch: o.epoch });
        this.locks.set(key, { txn: o.txn, start: o.start, ...(o.holds ? { holds: o.holds } : {}) });
      }
    }
    this.wakeAll(key);
  }

  /**
   * やり直しの prepare (と 1 シャードの確定) が、同じ取引の、中止と決まった前の試みの intent を、確かめる前に片付ける (OWN_ABORTED)。
   * req.aborted は、Worker が、anchor から中止と答えられた試みの 2PC の ID である (anchor は、中止を記録してから答える)。片付け方は、中止の
   * abort と同じである (dropAbortedIntent)。同じ取引の ID の、ほかの試みだけを片付ける。欠陥のスイッチ ownAbortedIntentConflicts は、
   * 片付けない (前の試みの intent を、別の取引のものとして、確かめの競合 `intent on` に数える)。
   */
  private clearOwnAborted(req: Pick<PrepareReq, "txn" | "aborted">): void {
    if (!req.aborted || this.faults.ownAbortedIntentConflicts) return;
    const id = lockIdOf(req.txn);
    for (const a of req.aborted) {
      if (a === req.txn || lockIdOf(a) !== id) continue;
      for (const i of this.localIntents(a)) this.dropAbortedIntent(i);
    }
  }

  /** 取引 txn が終わったことを覚える (ended)。lease の長さの 2 倍より古い覚えは捨てる。 */
  private markEnded(txn: string): void {
    const now = this.deps.clock.now();
    this.ended.set(lockIdOf(txn), now);
    if (this.ended.size > 256) for (const [k, at] of this.ended) if (at < now - 2 * this.leaseMs()) this.ended.delete(k);
  }

  // ---- 取引の終わり (不変条件 F の終わりの側。docs/design-refresh-across-move.md の「取引の終わりと、運んだロック」、モデル M23r) ----
  //
  // 取引が終わった後、その取引の飛んでいる要求が届けば、どのシャードにも、その取引の生きている行ロックはない。取引がシャードで終わる
  // 入口は 1 つ (endTxn) で、Worker の unlock (leaseStep)、確定の適用 (finalizeStep)、1 シャードの確定の成功 (commitLocalStep)、転送されて
  // きた終わり (unlock の形で届く) が、どれもここを通る。規則は 6 つである。
  //   END_FWD     入口は、取引のロックを全部放し、終わりを覚え、その取引のロックを運んだ記録の先へ、終わりを転送する。
  //   EARLY       受け取る側は、ロックや intent より先に届いた、転送された終わりを覚え、届いたロックを入れず、届いた intent から行ロックの
  //               持ち主を消す (forwardArrived、installCarried、storePieces)。
  //   ABORT       中止は、入口を通らない (abortStep)。やり直す取引は、ロックを持ち続ける (M24d の KEEP_LOCKS)。
  //   RETRY       確定の適用からの転送は、答えを待ち、失敗すれば finalize を失敗させる (anchor が送り直す)。運んだ記録は、答えの後に消す
  //               (持ち主の判断 9 の案 B)。unlock と 1 シャードの確定には送り直す者がいないので、転送の失敗は見ない (届かなかった先の
  //               ロックは、lease の期限で切れる。決めてある例外)。
  //   STRIP       unlock で終わるとき、その取引の intent から、行ロックの持ち主を消す (保存する)。持ち主のない intent の abort は、ロックを
  //               与え直さない (dropAbortedIntent)。印は intent の行にあるので、再起動で消えず、範囲の移動で intent と一緒に動く。
  //   INTENT_FWD  unlock で終わるとき、終わりを、運んだ intent の記録 (__moved_txn) の先へも転送する。abort が先に届いて、運んだ先で
  //               与え直したロックを、転送された終わりが放す。
  // STRIP と INTENT_FWD は、unlock の終わりにだけ要る (M23r の m23rw_core)。確定で終わる取引では、前の試みの intent は、確定した試みの
  // prepare が、行の持ち主のシャードで片付けている (clearOwnAborted)。だから、確定の適用と 1 シャードの確定は、__intents も __moved_txn も
  // 引かず、ロックを運んでいない取引では、メモリの Map を 1 回引くだけである (M23r の fastPath)。

  /**
   * 取引 txn が、このシャードで終わった。by は、終わり方 (unlock か、確定)。via は、転送されてきた終わりの、運んだ移動である。
   * 返すのは、転送する要求 (calls)、STRIP が intent を書き換えたか (wrote。呼び出し側は、保存を待ってから転送して答える)、転送した記録の
   * 下限 (after。呼び出し側が、送る前か、答えの後に、dropRecords で消す) である。
   * 欠陥のスイッチ unlockNotForwarded (unlock) と finalizeEndNotForwarded (確定) は、転送しない。
   */
  private endTxn(txn: string, by: "unlock" | "commit", via?: Forwarded): { calls: PeerCall[]; wrote: boolean; after: number } {
    const id = lockIdOf(txn);
    this.releaseLocks(id);
    // 前の試みの abort が後から届いても、ロックを与え直さない (dropAbortedIntent)。
    this.markEnded(id);
    const wrote = by === "unlock" && this.stripIntentOwners(id);
    if (via) this.forwardArrived(id, via, undefined);
    const after = this.faults.forwardToAllRecords ? -1 : (via?.epoch ?? -1);
    if (by === "unlock" ? this.faults.unlockNotForwarded : this.faults.finalizeEndNotForwarded) return { calls: [], wrote, after };
    const also = by === "unlock" && !this.faults.endNotForwardedToIntents ? this.movedIntentsOf(id, after) : [];
    return { calls: this.forwardsOf(id, after, undefined, also), wrote, after };
  }

  /**
   * 取引 id の intent から、行ロックの持ち主を消す (STRIP)。渡して ack を待っているグループの intent の写しも消す (応答を失った子が、
   * もう一度 pull すると、写しが運ばれる)。消したものがあれば true を返す。intent があるのは、失敗した COMMIT の abort が unlock より
   * 遅れたときだけである。__intents に取引の ID の索引はない (足すと、prepare ごとに課金の行が増える) ので、持ち主のある intent を
   * 全部読む。読む行の数は、そのときシャードにある intent の数で、確定の適用 (localIntents) と同じである。
   * 欠陥のスイッチ endKeepsIntentOwner は消さない。
   */
  private stripIntentOwners(id: string): boolean {
    if (this.faults.endKeepsIntentOwner) return false;
    const mine = (this.b.exec(`SELECT tbl, pk, lock FROM __intents WHERE lock IS NOT NULL`) as unknown as Pick<Intent, "tbl" | "pk" | "lock">[])
      .filter((i) => (JSON.parse(i.lock!) as IntentLock).txn === id);
    if (mine.length === 0) return false;
    this.b.tx(() => {
      for (const i of mine) this.b.exec(`UPDATE __intents SET lock = NULL WHERE tbl = ? AND pk = ?`, i.tbl, i.pk);
    });
    return true;
  }

  /**
   * 取引 id の intent を運んだ先と移動 (INTENT_FWD)。いまも渡したままのグループの記録で (forwards と同じ。戻ってきたグループの intent は
   * ここにある)、移動の epoch が after より大きいものである。2PC の ID は「取引の ID # …」なので、主キーの範囲で引く。
   */
  private movedIntentsOf(id: string, after: number): { dest: string; epoch: number }[] {
    const out: { dest: string; epoch: number }[] = [];
    for (const r of this.b.exec(`SELECT DISTINCT g, dest, epoch FROM __moved_txn WHERE txn = ? OR (txn > ? AND txn < ?)`, id, `${id}#`, `${id}$`)) {
      const epoch = r.epoch as number;
      if (epoch <= after || r.dest === this.id || this.moved.get(r.g as string)?.epoch !== epoch) continue;
      out.push({ dest: r.dest as string, epoch });
    }
    return out;
  }

  /**
   * COMMIT の書き込みが、表の書き込み禁止に当たるか (tableGate)。当たれば、断る答えを返す。開いている試みの禁止に当たった、行ロックを
   * 持つと名乗る取引には、断るときに、書こうとした行のロックを与える (HOLD_COMMIT。書き込みの文の heldAtFence と同じ)。prepare の適用を
   * 待っているシャードは、要求の運ぶ holds の表の行ロックを持つ取引を通す (M24c。持つのはどのシャードでもよい)。断った試みはやり直すので、
   * 取引のほかのロックは放さない。書き込み禁止は、このシャードのスナップショットの開いている遷移なので、版を確かめた同期区間の印を受け取る
   * (assertWriteSetFits と同じ)。欠陥のスイッチ commitNoHold は、ロックを与えない。
   */
  private holdAtCommitFence(_sec: Section<"schema">, req: Pick<PrepareReq, "txn" | "writes" | "lock">): TableLocked | null {
    const refused = this.tableGate(req.writes, req.lock ?? { txn: lockIdOf(req.txn) });
    if (!refused) return null;
    return req.lock && !this.faults.commitNoHold ? this.heldAtFence(refused, req.lock, this.deps.clock.now()) : refused;
  }

  /** 取引の書き込みの大きさが、変更ログの 1 行に収まるか (assertWriteSetFits の、書き込み禁止を見ない部分)。 */
  private fitsWriteSet(writes: Change[]): void {
    if (this.faults.noWriteSetLimit || writes.length === 0) return;
    let bytes = 0;
    for (const w of writes) {
      bytes += utf8Length(encode(w));
      if (bytes > MAX_WRITE_SET_BYTES) throw new SqlError(writeSetTooLarge());
    }
  }

  // ---- 行ロックを運ぶ (不変条件 F。docs/design-refresh-across-move.md の「3 回目の実装の規則」、モデル M23e) ----
  //
  // 範囲の移動は、渡す範囲の行の、生きている行ロックを運ぶ (CARRY)。運んだロックは、取引の lease の版と期限をそのまま持つ (KEEP_LEASE)。
  // ロックを運んだ親は、運んだ先を保存した記録に持ち (DURABLE)、その取引の延長と unlock を、運んだ先へ転送する (FWD_RENEW、FWD_UNLOCK)。
  // Worker は、取引が行を書き直さないかぎり移動を知らず、延長と unlock を、ロックを取ったシャードへ送るからである。受け取る側は、ロックより
  // 先に届いた転送を覚えて、届いたロックに当てる (EARLY)。延長が届いたときに新しい持ち主がロックを与え直す形は、代わりにならない。届くまでの
  // 間に別の接続が書けるからである (M23e の m23e_red_regrant、M25 の m25_red_regrant と同じ)。
  // ロックを運ぶのは、移動の手続きの入口 (handing、receiving) が作る印を取る関数だけである。渡す側は Handing を取る carryLocks、
  // recordCarried、dropLockCopies、受け取る側は Receiving を取る installCarried と dropReturnedRecords で、別の道は足さない。

  /** 運んだ行ロックの記録を、表 (__carried) から読み戻す。起動のときに呼ぶ。 */
  private loadCarried(): void {
    this.carried.clear();
    for (const r of this.b.exec(`SELECT txn, epoch, tbl, pk, dest, start, holds, until, lease_epoch FROM __carried ORDER BY epoch`)) {
      const list = this.carried.get(r.txn as string) ?? [];
      list.push({
        epoch: r.epoch as number, dest: r.dest as string, table: r.tbl as string, pk: r.pk as string, start: r.start as Ts,
        ...(r.holds !== null ? { holds: JSON.parse(r.holds as string) as string[] } : {}), until: r.until as number, leaseEpoch: r.lease_epoch as number,
      });
      this.carried.set(r.txn as string, list);
    }
  }

  /** 行ロックの鍵 (表と主キー) の行のグループ (shard key の値)。shard key は主キーの列の部分である。表がなければ null。 */
  private lockGroup(key: string): string | null {
    const cut = key.indexOf("\0");
    const table = key.slice(0, cut);
    const def = this.defs.get(table) ?? [...this.defs.values()].find((d) => objectKey(d.name) === objectKey(table));
    if (!def) return null;
    const values = keyValues(key.slice(cut + 1));
    return keyString(def.shardKey.map((c) => values[def.pk.indexOf(c)] ?? null));
  }

  /** 生きている行ロックのあるグループ。 */
  private lockedGroups(): Set<string> {
    const out = new Set<string>();
    for (const key of [...this.locks.keys()]) {
      if (!this.liveLock(key)) continue;
      const g = this.lockGroup(key);
      if (g !== null) out.add(g);
    }
    return out;
  }

  /**
   * 生きた fence の移動で渡すグループ g の、生きている行ロックを運ぶ (CARRY)。ロックごとに、取引の lease の版と期限を付け (KEEP_LEASE)、運んだ
   * 先を記録に書いてから (DURABLE。pull の応答は、同じ 1 歩の書き込みの sync の後に返る)、運ぶロックを返す。ロックの写しは、ack まで、ここに
   * 残す。応答が失われた子が、もう一度 pull するからである。
   * 欠陥のスイッチ locksStayOnMove は、運ばず、記録もしない。relockOnRenew は、記録はするが運ばない (転送した延長が、与え直す)。
   */
  private carryLocks(h: Handing, g: string): CarriedLock[] {
    if (this.faults.locksStayOnMove) return [];
    const out: CarriedLock[] = [];
    for (const key of [...this.locks.keys()]) {
      const l = this.liveLock(key);
      if (!l || this.lockGroup(key) !== g) continue;
      const lease = this.leases.get(l.txn)!;
      const cut = key.indexOf("\0");
      out.push({
        table: key.slice(0, cut), pk: key.slice(cut + 1), txn: l.txn, start: l.start, ...(l.holds ? { holds: l.holds } : {}),
        epoch: lease.epoch, until: lease.until,
      });
    }
    for (const lk of out) this.recordCarried(h, lk);
    return this.faults.relockOnRenew ? [] : out;
  }

  /**
   * 生きた fence の移動で、行ロック lk を、fence の宛先へ運んだと記録する (DURABLE)。同じ移動で渡し直したロックは、記録を書き直す。
   * 欠陥のスイッチ carriedInMemory は、表に書かず、メモリにだけ持つ (再起動で消える)。
   */
  private recordCarried(h: Handing, lk: CarriedLock): void {
    const rec: CarriedRecord = {
      epoch: h.fence.epoch, dest: h.fence.to, table: lk.table, pk: lk.pk, start: lk.start, ...(lk.holds ? { holds: lk.holds } : {}), until: lk.until, leaseEpoch: lk.epoch,
    };
    const list = (this.carried.get(lk.txn) ?? []).filter((x) => !(x.epoch === rec.epoch && x.table === rec.table && x.pk === rec.pk));
    list.push(rec);
    this.carried.set(lk.txn, list);
    if (this.faults.carriedInMemory) return;
    this.b.exec(
      `INSERT OR REPLACE INTO __carried(txn, epoch, tbl, pk, dest, start, holds, until, lease_epoch) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      lk.txn, rec.epoch, rec.table, rec.pk, rec.dest, rec.start, rec.holds ? JSON.stringify(rec.holds) : null, rec.until, rec.leaseEpoch,
    );
  }

  /**
   * ack を受けたグループの、運んだ行ロックの、ここに残した写しを消す (M23e の ack)。行は子へ渡ったので、写しは、もう行を守らない。写しを
   * 待っていた待ち手を起こす。起きた待ち手は、同期区間の入口で、範囲が動いたことを知り (NotOwner)、Worker が新しい持ち主へ送り直す。
   * そこで、運んだロックを待つ (M23e の recv。親の fence の前から待っていた W)。
   */
  private dropLockCopies(_h: Handing, groups: Iterable<string>): void {
    const acked = new Set(groups);
    if (acked.size === 0 || this.locks.size === 0) return;
    const keys: string[] = [];
    const txns = new Set<string>();
    for (const [key, l] of [...this.locks]) {
      const g = this.lockGroup(key);
      if (g === null || !acked.has(g)) continue;
      this.locks.delete(key);
      keys.push(key);
      txns.add(l.txn);
    }
    for (const txn of txns) if (![...this.locks.values()].some((l) => l.txn === txn)) this.leases.delete(txn);
    for (const key of keys) this.wakeAll(key);
  }

  /**
   * 運ばれた行ロックを入れる (CARRY と KEEP_LEASE)。ロックは、取引の lease の版と期限をそのまま持つ。この取引の lease がもうあれば (ここで
   * 取ったロックか、先に届いたグループのロックの lease)、運ばれた版のほうが新しいときだけ、その期限にする。ロックより先に届いた転送 (EARLY)
   * を当てる。unlock なら入れず、延長の版が新しければ、その期限にする (延長はロックを作らない。届いたロックの期限を延ばすだけである)。
   * 期限の過ぎたロックも入れるが、生きていないので、誰も待たせない (liveLock が消す)。
   * 欠陥のスイッチ freshCarriedLease は、受け取った時刻から新しい期限を与える。noEarlyUnlock は、先に届いた転送を覚えない (forwardArrived)。
   */
  private installCarried(r: Receiving, locks: readonly CarriedLock[]): void {
    const now = this.deps.clock.now();
    for (const lk of locks) {
      const early = this.early.get(carriedKey(lk.txn, r.range.epoch));
      if (early?.released) continue;
      const key = this.lockKey(lk.table, lk.pk);
      const held = this.liveLock(key);
      // この範囲を受け取り始める前に、この行のロックを、ほかの取引に与えることはない (行を読み書きする文は、グループが届くまで待つ)。
      if (held && held.txn !== lk.txn) continue;
      const until = this.faults.freshCarriedLease ? now + this.leaseMs() : lk.until;
      const mine = this.hasLocks(lk.txn) ? this.leases.get(lk.txn)! : undefined;
      if (!mine) this.leases.set(lk.txn, { until, epoch: lk.epoch });
      else if (lk.epoch > mine.epoch) {
        mine.until = until;
        mine.epoch = lk.epoch;
      }
      this.locks.set(key, { txn: lk.txn, start: lk.start, ...(lk.holds ? { holds: lk.holds } : {}) });
      const lease = this.leases.get(lk.txn)!;
      if (early?.lease && early.lease.epoch > lease.epoch) {
        lease.until = early.lease.until;
        lease.epoch = early.lease.epoch;
      }
    }
  }

  /**
   * 受け取ったロックが、前の移動でこのシャードから運んだものなら (範囲が前の持ち主へ戻った)、その記録を消す。ロックは、ここにある。
   * 残すと、延長と unlock を、ロックのない前の宛先へ転送し続ける (M23n の規則 2、noHomeForward)。
   * 欠陥のスイッチ keepReturnedRecords は消さない。
   */
  private dropReturnedRecords(r: Receiving, locks: readonly CarriedLock[]): void {
    if (this.faults.keepReturnedRecords) return;
    for (const lk of locks) {
      const list = this.carried.get(lk.txn);
      if (!list) continue;
      const kept = list.filter((x) => !(x.table === lk.table && x.pk === lk.pk && x.epoch < r.range.epoch));
      if (kept.length === list.length) continue;
      if (kept.length > 0) this.carried.set(lk.txn, kept);
      else this.carried.delete(lk.txn);
      this.b.exec(`DELETE FROM __carried WHERE txn = ? AND tbl = ? AND pk = ? AND epoch < ?`, lk.txn, lk.table, lk.pk, r.range.epoch);
    }
  }

  /**
   * 取引の延長 (ShardApi.renew) と unlock (ShardApi.unlock)。lease があれば延長、なければ unlock である。
   *   1. 自分のロックに当てる (延長は、生きているロックの lease を延ばす。unlock は、取引のロックを全部放す)。
   *   2. 転送として届いたもの (via) なら、その移動を受け取り中のときは、ロックより先に届いた転送として覚える (EARLY。forwardArrived)。
   *   3. その取引のロックを運んだ記録があれば、運んだ先へ転送し (FWD_RENEW、FWD_UNLOCK)、答えを待つ。転送として届いたものは、それより後の
   *      移動の記録にだけ転送する (forwardsOf)。unlock を待つのは、unlock を返した後に来た別の接続の書き込みが、運んだ先のロックに当たらない
   *      ようにするためである。転送が失敗しても、この要求は失敗させない (届かなかった先のロックは、lease の期限で切れる)。
   * unlock は、転送した記録を消す。延長は、記録の lease の期限を進める (記録を消してよい時刻の元である)。記録の lease が切れていれば
   * 進めず、転送する延長に、生きていた印を付けない (M23n の m23n_slow_live。forwardsOf と noteRenewed)。
   * 欠陥のスイッチ renewNotForwarded と unlockNotForwarded は、転送しない。forwardToAllRecords (M23n の規則 1 を外す) は、届いた転送も、
   * 全部の記録へ転送する。
   */
  private leaseStep(f: LeaseFrame): Step<void, LeaseFrame> {
    if (f.sent) return done(undefined);
    if (f.calls) {
      f.sent = true;
      if (f.calls.length === 0) return done(undefined);
      return attempt({ kind: "peers", calls: f.calls }, "out");
    }
    const { txn, lease, via } = f.req;
    if (!lease) {
      // unlock。取引の終わりの入口を通る (endTxn)。転送した記録は、送る前に消す。STRIP が intent を書き換えたら、保存を待ってから
      // 転送して答える (答えた後の再起動で印が消えると、遅れた abort が与え直す。M23r は、印を、書いたら保存されるものとした)。
      const end = this.endTxn(txn, "unlock", via);
      if (!this.faults.unlockNotForwarded && this.carried.has(lockIdOf(txn))) this.dropRecords(lockIdOf(txn), end.after);
      if (end.wrote) {
        f.calls = end.calls;
        return attempt({ kind: "sync" }, "stored");
      }
      if (end.calls.length === 0) return done(undefined);
      f.sent = true;
      return attempt({ kind: "peers", calls: end.calls }, "out");
    }
    this.extend(txn, lease);
    if (via) this.forwardArrived(lockIdOf(txn), via, lease);
    if (this.faults.renewNotForwarded) return done(undefined);
    const after = this.faults.forwardToAllRecords ? -1 : (via?.epoch ?? -1);
    // 印は、記録の lease を進める前に決める (進めた後なら、切れていた記録も生きて見える)。
    const calls = this.forwardsOf(txn, after, lease);
    if (calls.length === 0) return done(undefined);
    // 欠陥のスイッチ forwardBeforeStored は、保存を待たずに転送する。
    if (this.noteRenewed(lockIdOf(txn), lease, after) && !this.faults.forwardBeforeStored) {
      // 延ばした記録の lease を保存してから転送する。転送の後に保存の前で再起動すると、記録の lease は前の期限に戻り、その期限の後の延長に
      // 生きていた印が付かず、子は、生きているロックの延長を覚えない (M23n は、記録の書き換えを、転送と同じ 1 歩で保存されるものとした)。
      f.calls = calls;
      return attempt({ kind: "sync" }, "stored");
    }
    f.sent = true;
    return attempt({ kind: "peers", calls }, "out");
  }

  /**
   * 取引 txn の延長か unlock を、ロックを運んだ先へ転送する要求。移動の epoch が after より大きい記録にだけ送る。範囲が前の持ち主へ戻ると、
   * 2 つのシャードが、互いへ運んだ記録を持つことがある (前の移動の記録は、ロックが戻ってきたときに消すが、戻る前に切れたロックの記録は
   * 残る)。転送を記録の新しい順にしか進めなければ、2 つのシャードの間を回らない。運んだ先と移動ごとに、1 つ送る。
   * 延長の転送には、その運んだ先と移動の記録の lease が、いまも生きていれば印を付ける (Forwarded.live。M23n の m23n_slow_live)。記録は
   * 保存したもの (__carried の until と lease_epoch。起動のときに読み戻す) で、メモリのロックの写しではない。写しは、pull の応答が
   * 飛んでいる間の再起動で消えるが、運んだロックは飛び続けるからである (m23n_slow_copy_gate)。延長は、印がなくても転送する (受け取る側の
   * 生きているロックは、延長で延びる。印が決めるのは、ロックより先に届いた延長として覚えるかだけである)。
   */
  private forwardsOf(txn: string, after: number, lease: TxnLease | undefined, also: readonly { dest: string; epoch: number }[] = []): PeerCall[] {
    const id = lockIdOf(txn);
    const now = this.deps.clock.now();
    const by = new Map<string, { dest: string; epoch: number; live: boolean; relock: CarriedLock[] }>();
    // also は、unlock を、運んだ intent の先へも送るときの、その先と移動 (INTENT_FWD。endTxn)。
    for (const x of also) by.set(`${x.dest}\0${x.epoch}`, { dest: x.dest, epoch: x.epoch, live: false, relock: [] });
    for (const x of this.carried.get(id) ?? []) {
      if (x.epoch <= after || x.dest === this.id) continue;
      const k = `${x.dest}\0${x.epoch}`;
      const e = by.get(k) ?? { dest: x.dest, epoch: x.epoch, live: false, relock: [] };
      e.live ||= x.until > now;
      e.relock.push({ table: x.table, pk: x.pk, txn: id, start: x.start, ...(x.holds ? { holds: x.holds } : {}), epoch: x.leaseEpoch, until: x.until });
      by.set(k, e);
    }
    return [...by.values()].map((e) => {
      const via: Forwarded = { epoch: e.epoch, ...(lease && e.live ? { live: true as const } : {}), ...(this.faults.relockOnRenew && lease ? { relock: e.relock } : {}) };
      return lease ? this.peer(e.dest, "renew", { txn, lease, via }) : this.peer(e.dest, "unlock", { txn, via });
    });
  }

  /**
   * 転送した延長で、記録の lease の期限を進める (版が新しいときだけ)。after より後の移動の記録である。進めるのは、lease がまだ生きている
   * 記録だけである (M23n の m23n_slow_live)。切れた記録を進めると、次の延長の転送に生きていた印が付き、期限の過ぎたロックを生き返らせる。
   * メモリの記録と表の記録は、同じ条件で進める (表だけが古いと、再起動の後に、生きていたロックの記録が切れて見える)。
   * 表の記録を書き換えたら true を返す (呼び出し側が、保存を待ってから転送する)。
   * 欠陥のスイッチ earlyRenewUngated は、生きているかを見ずに進める (2026-11-18 までの形)。
   */
  private noteRenewed(txn: string, lease: TxnLease, after: number): boolean {
    const now = this.deps.clock.now();
    const until = now + lease.ms;
    const ungated = Boolean(this.faults.earlyRenewUngated);
    let changed = false;
    for (const x of this.carried.get(txn) ?? []) {
      if (x.epoch <= after || lease.epoch <= x.leaseEpoch || (!ungated && x.until <= now)) continue;
      x.until = until;
      x.leaseEpoch = lease.epoch;
      changed = true;
    }
    if (!changed || this.faults.carriedInMemory) return false;
    this.b.exec(
      `UPDATE __carried SET until = ?, lease_epoch = ? WHERE txn = ? AND epoch > ? AND lease_epoch < ? AND (? OR until > ?)`,
      until, lease.epoch, txn, after, lease.epoch, ungated ? 1 : 0, now,
    );
    return true;
  }

  /** unlock を転送した記録を消す。after より後の移動の記録である。 */
  private dropRecords(txn: string, after: number): void {
    const kept = (this.carried.get(txn) ?? []).filter((x) => x.epoch <= after);
    if (kept.length > 0) this.carried.set(txn, kept);
    else this.carried.delete(txn);
    this.b.exec(`DELETE FROM __carried WHERE txn = ? AND epoch > ?`, txn, after);
  }

  /**
   * 転送として届いた延長か unlock (via)。この移動を受け取り中なら、ロックより先に届いた転送として覚える (EARLY)。この移動のロックが、
   * もう届いていても覚える (同じ取引のロックが、別のグループで後から届くことがある)。受け取り中でなければ、覚えない (その移動の piece は、
   * もう受け取らない)。
   * 延長は、送った親の記録で、運んだロックの lease がまだ生きていたもの (via.live) だけを覚える (M23n の m23n_slow_live)。印のない延長を
   * 覚えると、pull の応答が飛んでいる間に lease が切れた後の延長で、届いた期限の過ぎたロックが生き返る (m23n_slow_today)。unlock は、
   * いつも覚える。
   * 欠陥のスイッチ noEarlyUnlock は覚えない。earlyRenewUngated は、印を見ずに延長を覚える。relockOnRenew は、延長が届いたとき、運ばなかった
   * ロックを、その行のグループを受け取った後なら与え直す (M23e の CARRY = 2)。
   */
  private forwardArrived(txn: string, via: Forwarded, lease: TxnLease | undefined): void {
    const receivingIt = this.incoming.some((x) => x.epoch === via.epoch);
    if (this.faults.relockOnRenew && lease && via.relock) {
      const now = this.deps.clock.now();
      for (const lk of via.relock) {
        const key = this.lockKey(lk.table, lk.pk);
        const g = this.lockGroup(key);
        if (g === null || (receivingIt && this.arrived.get(g)?.epoch !== via.epoch) || this.liveLock(key)) continue;
        this.grant(key, { txn, start: lk.start, ...(lk.holds ? { holds: lk.holds } : {}), lease }, now);
      }
    }
    if (!receivingIt || this.faults.noEarlyUnlock) return;
    if (lease && !via.live && !this.faults.earlyRenewUngated) return;
    const k = carriedKey(txn, via.epoch);
    const memo = this.early.get(k) ?? { released: false };
    if (!lease) memo.released = true;
    else if (!memo.lease || lease.epoch > memo.lease.epoch) memo.lease = { epoch: lease.epoch, until: this.deps.clock.now() + lease.ms };
    this.early.set(k, memo);
  }

  /**
   * 運んだ行ロックの記録と、先に届いた転送のうち、もう要らないものを消す (gc)。記録は、取引の lease の期限から lease の長さが過ぎたら
   * 消す (延長が転送されていれば、期限は進んでいる。運んだ先のロックも、もう生きていない)。先に届いた転送は、その移動を受け取り終えたら消す。
   */
  private gcCarried(): void {
    const cutoff = this.deps.clock.now() - this.leaseMs();
    let stale = false;
    for (const [txn, list] of [...this.carried]) {
      const kept = list.filter((x) => x.until > cutoff);
      if (kept.length === list.length) continue;
      stale = true;
      if (kept.length > 0) this.carried.set(txn, kept);
      else this.carried.delete(txn);
    }
    if (stale) this.b.exec(`DELETE FROM __carried WHERE until <= ?`, cutoff);
    for (const k of [...this.early.keys()]) {
      const epoch = Number(k.slice(k.lastIndexOf("\0") + 1));
      if (!this.incoming.some((x) => x.epoch === epoch)) this.early.delete(k);
    }
  }

  // ---- 行を待つ (殻の waitForRow が使う) ----
  //
  // 待ち手の列と、奪う判断は、核が持つ。殻は、期限、奪うまでの猶予、保持者の期限切れの 3 つのタイマーを掛け、起こされるのを待つ。

  /**
   * 行を押さえている相手。ロックの持ち主か、欠陥 woundPrepared のときは、ロックのない行の intent の持ち主 (prepare 済みの取引) である。
   * intent に開始時刻はないので、prepare_ts の物理時刻で代える。
   */
  holderOf(key: string): { lock: RowLock | undefined; intent: Intent | undefined; held: LockOwner | undefined } {
    const lock = this.liveLock(key);
    const cut = key.indexOf("\0");
    const intent = !lock && this.faults.woundPrepared ? this.intentAt(key.slice(0, cut), key.slice(cut + 1)) : undefined;
    const held: LockOwner | undefined = lock ?? (intent && { txn: intent.txn, start: tsToPhysical(intent.prepare_ts) });
    return { lock, intent, held };
  }

  /**
   * 待ち手を、行の列に入れる。古い取引を先に起こす。同じ開始時刻の間は到着順である。
   * 返すのは、入れた列である。待ち手は、去るときに、入れた列から自分を消す (leave)。
   */
  enqueue(key: string, w: Waiter): Waiter[] {
    const list = this.waiters.get(key) ?? [];
    const at = list.findIndex((x) => this.older(w, x));
    list.splice(at < 0 ? list.length : at, 0, w);
    this.waiters.set(key, list);
    return list;
  }

  leave(list: Waiter[], w: Waiter): void {
    const at = list.indexOf(w);
    if (at >= 0) list.splice(at, 1);
  }

  /**
   * 古い取引が、猶予の後で、若い保持者から行を奪う (wound-wait)。保持者が替わっていたら、奪わずに false を返す。
   * 奪われた取引は commit の検証で気付く。
   */
  wound(key: string, held: LockOwner, intent: Intent | undefined): boolean {
    if (intent) {
      if (this.intentAt(intent.tbl, intent.pk)?.txn !== intent.txn) return false;
      this.b.exec(`DELETE FROM __intents WHERE tbl = ? AND pk = ?`, intent.tbl, intent.pk);
    } else {
      if (this.locks.get(key)?.txn !== held.txn) return false;
      this.locks.delete(key);
      // 取引のロックが全部なくなったら、lease も忘れる。
      if (![...this.locks.values()].some((l) => l.txn === held.txn)) this.leases.delete(held.txn);
    }
    return true;
  }

  /** 進行中の確定の決着を待つものを登録する。 */
  onSettled(txn: string, wake: () => void): void {
    this.inflight.get(txn)!.waiters.push(wake);
  }

  /** 殻が、表定義の適用を始めたときと、終えたときに呼ぶ。 */
  schemaChangeStarted(): void {
    this.schemaChanging = true;
  }
  schemaChangeEnded(): void {
    this.schemaChanging = false;
  }

  /**
   * 行ロックの待ちの順序 (wound-wait。古い者が先に起き、若い保持者から行を奪う)。全順序である。
   *   1. 開始時刻の早いほうが古い。
   *   2. 同じ開始時刻なら、取引が autocommit の書き込みより古い。autocommit はロックを持たず、行が空くのを待つ側にしかいない (autoStep)。
   *      取引の行を奪うと、取引の COMMIT が検証で競合になる。前は ID の文字列で比べ、`auto-` が `t-` より前なので、同じミリ秒の
   *      autocommit がいつも取引を奪った (test/wound-wait-tie.test.ts)。
   *   3. autocommit どうしは、シャードが発行した時刻 (auto) の順である。
   *   4. 取引どうしは ID で比べる。どちらが先でもよいが、順序は全体で 1 つに決まっていなければならない (specs/m9_protocol.qnt の older は
   *      取引の番号で比べる)。
   */
  older(a: LockOwner, b: LockOwner): boolean {
    if (a.start !== b.start) return a.start < b.start;
    if ((a.auto === undefined) !== (b.auto === undefined)) return a.auto === undefined;
    if (a.auto !== undefined && b.auto !== undefined && a.auto !== b.auto) return a.auto < b.auto;
    return a.txn < b.txn;
  }



  private blockedBy(changes: Pick<Change, "table" | "pk">[], me: LockOwner): string | null {
    for (const c of changes) {
      const key = this.lockKey(c.table, c.pk);
      const held = this.liveLock(key);
      if (held && held.txn !== me.txn) return key;
      const intent = this.intentAt(c.table, c.pk);
      if (intent && intent.txn !== me.txn) return key;
    }
    return null;
  }



  now(_req: Record<string, never>): Ts {
    return this.issue();
  }

  // ---- intent の解決 ----

  /**
   * 範囲 spans に掛かる、prepare_ts が upTo 以下の intent。全表の範囲は、claim の中の行の intent だけである (declares)。claim の外の行の
   * intent は、その行の持ち主のものか、送り出して ack を待つグループのもので、その phase 2 は渡した先へ転送されるので、ここでは決着しない。
   */
  private overlapping(spans: Span[], upTo: Ts): Intent[] {
    const all = this.b.exec(`SELECT * FROM __intents WHERE prepare_ts <= ?`, upTo) as unknown as Intent[];
    return all.filter((i) => spans.some((s) => declares(s, { table: i.tbl, pk: i.pk, sk: i.sk }) && this.intentMatches(s, i)));
  }

  /** intent が述語に関わるか。適用後の行と、本体の現在の行のどちらかが満たせば関わる。 */
  private intentMatches(s: Span, i: Intent): boolean {
    if (s.kind !== "pred") return true;
    const c = decode<Change>(i.change);
    const def = this.defs.get(s.table);
    if (!def) return true;
    const current = selectRow(this.b, def, c.pk);
    return [c.after, current].some((row) => row !== null && this.rowMatches(s, def, c.pk, row));
  }

  /**
   * 行イメージが述語を満たすかを本物の表で判定する。型親和性と照合順序が読み取りと同じになるからである。
   * 判定できないときは競合側へ倒す。誤って「関係ない」と答えると Serializable が破れる。
   */
  private rowMatches(s: Extract<Span, { kind: "pred" }>, def: TableDef, pk: string, row: Tuple): boolean {
    try {
      return this.rollback(() => {
        deleteRow(this.b, def, pk);
        insertRow(this.b, def, row);
        // 利用者の表に触る文なので、query で読む。結果に INTEGER を返さない (query は INTEGER をドライバの数で読む文を受けない)。
        return queryAll(this.b, predicateRowSql(def, s.alias, s.where), [...s.params, ...pkValues(pk)]).length > 0;
      });
    } catch {
      return true;
    }
  }

  /** (from, 現在] の commit のうち、述語に関わるものがあるか。 */
  private predicateChanged(s: Extract<Span, { kind: "pred" }>, from: Ts): boolean {
    const def = this.defs.get(s.table);
    if (!def || from < this.logLowWater || from < this.floorOf([s.table])) return true;
    const rows = this.logScan(`WHERE commit_ts > ?`, [from], PRED_WINDOW + 1);
    if (rows.length > PRED_WINDOW) return true;
    for (const r of rows) {
      for (const c of decode<Change[]>(r.blob as string)) {
        if (c.table !== s.table || !spanCovers(s, c.table, c.pk, c.sk)) continue;
        // 各版はどれかの commit の before か after に現れるので、途中の版も見逃さない。
        if ([c.before, c.after].some((row) => row !== null && this.rowMatches(s, def, c.pk, row))) return true;
      }
    }
    return false;
  }



  // ---- rollback-read ----

  private rollback<T>(fn: () => T): T {
    let out: { v: T } | undefined;
    try {
      this.b.tx(() => {
        out = { v: fn() };
        throw ROLLBACK;
      });
    } catch (e) {
      if (e !== ROLLBACK) throw e;
    }
    return out!.v;
  }

  /**
   * 変更ログにある、表 keys (小文字の名前) の行の確定の時刻の最大。なければ 0。表定義の変更の床に使う (tableFloors)。
   * 表ごとの最新の確定の時刻は、直近 write の索引が持つ (touch の `t\0表`。起動のときに変更ログから作り直す)。索引は、膨らむと捨てる
   * (pruneRecent)。捨てた時刻以下の確定は索引にないので、変更ログから探す。変更ログの切り詰めで消えた確定は、数えない (それより古い
   * 時刻の読みは、logLowWater が断る)。
   * RENAME TO は、前の名前と後の名前の両方が keys に入る。後の名前の床は、前の名前で記録された確定の時刻になる。
   */
  private lastLogged(keys: ReadonlySet<string>): Ts {
    let last = 0;
    for (const [k, ts] of this.recent) {
      if (ts > last && k.startsWith("t\0") && keys.has(objectKey(k.slice(2)))) last = ts;
    }
    if (last < this.recentLowWater && this.recentLowWater > this.logLowWater) {
      this.logEach(`WHERE commit_ts > ? AND commit_ts <= ?`, [last, this.recentLowWater], (ts, _txn, blob) => {
        if (decode<Change[]>(blob).some((c) => keys.has(objectKey(c.table)))) last = Math.max(last, ts);
      });
    }
    return last;
  }

  /**
   * 表 tables (範囲の表の名前。"*" は全部の表) の、表定義の変更の床のうち、いちばん大きいもの。床がなければ 0。
   */
  private floorOf(tables: Iterable<string>): Ts {
    let floor = this.tableFloors.get(ALL_OBJECTS) ?? 0;
    for (const t of tables) {
      if (t === ALL_OBJECTS) for (const f of this.tableFloors.values()) floor = Math.max(floor, f);
      else floor = Math.max(floor, this.tableFloors.get(objectKey(t)) ?? 0);
    }
    return floor;
  }

  /**
   * T より後の commit について、pk ごとに最も古い before-image を集める。集めるのは、文が読む表 (範囲 spans の表) の行だけである。
   * 見る床も、その表のものだけである。ほかの表の DDL の後でも、古い時刻の読みに答えられる (M24 の m24_floor_red_restore_all)。
   * 欠陥のスイッチ restoreAllTables は、T より後に確定した全部の表の行を戻し、全部の表の床を見る (段 3 の形)。
   */
  private deltaAfter(T: Ts, spans: readonly Span[]): { table: string; pk: string; image: Tuple | null }[] {
    if (T >= this.maxCommit) return [];
    const all = this.faults.restoreAllTables || spans.some((s) => s.table === ALL_OBJECTS);
    const tables = new Set(spans.map((s) => s.table));
    const floor = Math.max(this.logLowWater, this.floorOf(all ? [ALL_OBJECTS] : tables));
    if (T < floor) throw new ReadTooOld(`moved at ${floor}`);
    const seen = new Map<string, { table: string; pk: string; image: Tuple | null }>();
    // K を超えた時点で読むのをやめる。T 以降の全ログを読んでから数えると、古い T の読みが来るたびに保持窓の全行を読む。
    this.logEach(`WHERE commit_ts > ?`, [T], (_ts, _txn, blob) => {
      for (const c of decode<Change[]>(blob)) {
        if (!all && !tables.has(c.table)) continue;
        const key = `${c.table}\0${c.pk}`;
        if (!seen.has(key) && this.defs.has(c.table)) seen.set(key, { table: c.table, pk: c.pk, image: c.before });
      }
      return seen.size <= this.K;
    });
    if (seen.size > this.K) throw new ReadTooOld(`delta exceeds K=${this.K}`);
    return [...seen.values()];
  }

  private restore(targets: { table: string; pk: string; image: Tuple | null }[]): void {
    if (targets.length === 0) return;
    const cat = (t: string) => this.def(t);
    if (this.faults.rowwiseUndo) rowwiseRestore(this.b, cat, targets);
    else setBasedRestore(this.b, cat, targets);
  }

  /**
   * 文を実行し、書き込み文なら行の変更に落とす。書き込み文は必ず rollback の中で呼ぶ。
   * 文の意味は SQLite が解釈し、変更行は trigger が捕捉するので、UPSERT や
   * INSERT ... SELECT のような構文でも Worker 側で解析する必要がない。
   */
  private run(sec: Section<"owned">, req: ExecReq): Ran {
    const out = this.checked(sec, req, () => this.runStatement(req));
    // 取引の文は、ここでは変更を返すだけで、確定のときにもう一度確かめられる (assertWriteSetFits)。
    // ここでも断るのは、COMMIT まで待たずに、文の時点で伝えるためである。悲観の取引の文は、取引とその行ロックの表を運ぶ (req.lock)。
    this.assertUnlocked(out.changes, req.lock ?? null);
    return out;
  }

  /**
   * 範囲の検査 (試験用)。範囲の外の行を消した状態で同じ文を実行し、全部の行がある状態と結果を比べる。
   * 結果が違えば、文は宣言していない行を読んでいる。そういう行は intent の決着も commit の検証も受けない。
   * どの文の形にも同じ検査が掛かるので、範囲の作り方を文の形ごとに確かめなくてよい。
   *
   * 要求の文は、run か、ここを通して実行する。同期区間の印を受け取るのは、区間に入っていない入口が文を実行できないように
   * するためである。文が捕捉した変更は、ここで書き込みの守り (claimed) に掛ける。要求の文を実行する経路 (exec の下書き、悲観的な
   * DML、autocommit の下書きと高速経路) は、どれもここを通るので、守りを経路ごとに並べない。
   */
  private checked<T extends { changes: Change[] } | null>(sec: Section<"owned">, req: ExecReq, exec: () => T): T {
    // 範囲の検査の下書きの中では、守りを掛けない。下書きは巻き戻すので、守りは、結果を返す 1 回に掛ければ足りる。
    if (this.checking) return exec();
    const report = this.deps.spanEscape;
    if (report) {
      this.checking = true;
      try {
        const probe = (): string => {
          try {
            return encode(exec());
          } catch (e) {
            return `error: ${e === FALLBACK ? "fallback" : ((e as Error)?.message ?? String(e))}`;
          }
        };
        const narrowed = this.rollback(() => (this.deleteOutside(req) ? probe() : null));
        if (narrowed !== null) {
          const full = this.rollback(probe);
          // random() などで実行のたびに結果が変わる文は、比べても意味がない。同じ状態で 2 回実行して確かめる。
          const stable = full === this.rollback(probe);
          if (stable && full !== narrowed) report({ shard: this.id, sql: req.sql, params: req.params, spans: req.spans, full, narrowed });
        }
      } finally {
        this.checking = false;
      }
    }
    const out = exec();
    // 守りが断ると、呼び出し側の巻き戻し (rollback か b.tx) が、文の書き込みを全部取り消す。変更は、返しも溜めもしない。
    if (out) this.claimed(sec, out.changes, req);
    return out;
  }
  private checking = false;

  /**
   * 書き込みの守り (計画書の不変条件 1 の書き込みの側: 行は、その token を持つシャードにだけある。未解決の問題 35)。
   * シャードが受け入れようとしている変更の行のどれもが、次の 2 つを満たすことを確かめる。満たさない行が 1 つでもあれば、
   * WriteOutsideClaim で書き込みの全体を断る。断った書き込みは、本体にも、intent にも、Worker へ返す変更にも残らない。
   *   1. 行の token を、このシャードが持っている。所有は、同期区間の入口 (assertOwned) と同じ規則 (notOwned) で引く。
   *   2. 行が、宣言の中にある。文の実行なら、文が宣言した範囲のどれかが行を覆う (全表の範囲は、claim の token の区間の中の行だけを
   *      覆う)。取引が溜めた変更を確定のときに受け取る経路 (req が null。commitLocal と prepare) では、変更が名乗る行 (持ち主を
   *      enter が確かめた行) が宣言で、変更後の行イメージのキーが、名乗る行と同じでなければならない。
   *
   * Worker は文を、宣言した範囲の持ち主へ送る。宣言の外の行を書いた文は、行を持ち主でないシャードに置くか、同じ行を 2 つの
   * シャードに置く。今までは Worker だけがこれを守っていた。所有は「手放していない」で引くので、分割で生まれた兄弟のシャードの
   * 行は、所有の確かめ (1) を通ってしまう。それを止めるのは 2 である。
   *
   * 掛けるのは、要求の文の実行 (checked) と、取引の変更の受け入れ (commitLocal、prepareSync) だけである。もう決まった書き込みは
   * 掛けずに受け入れる: 確定した intent の適用 (finalize)、移動の後に転送された phase 2、届いた piece (receive、pull の応答)、
   * 過去の時点への巻き戻し (restore)、overlay の適用。どれも、行の置き場所を、すでに一度この守りか移動の手順が決めている。
   * 断ると、確定した取引が適用できなくなるか、移動が終わらない。
   *
   * いまの Worker は、書き込みの文に全表の範囲を付けない (書き込みは shard key で絞った宛先へだけ送る)。付ける経路を足すなら、
   * 次に気を付ける。範囲表の古い Worker の claim は、後で受け取った範囲を含まない。受け取ったシャードは同じ文をこの守りで断り、
   * 渡した側は NotOwner で断る。その経路を足す者は、Worker が経路の拒否を先に扱い、範囲表を取り直して文を計画し直すように
   * しなければならない (いまの Worker は、先に返った誤りを返す)。そうしないと、分割の途中の文が、どちらの拒否が先に返るかで、
   * やり直されたり失敗したりする (AGENTS.md の規則 4)。
   */
  private claimed(_sec: Section<"owned">, changes: Change[], req: Pick<ExecReq, "sql" | "spans"> | null): void {
    if (changes.length === 0) return;
    this.deps.writeCheck?.({ shard: this.id, sql: req?.sql ?? null, spans: req?.spans ?? null, changes, def: (t) => this.def(t) });
    if (this.faults.ignoreWriteClaim) return;
    const report = "nothing was written; the request was built wrongly, please report this";
    for (const c of changes) {
      const row = `${c.table} row ${c.pk}`;
      if (!req && c.after) {
        const k = tupleKey(this.def(c.table), c.after);
        if (k.pk !== c.pk || k.sk !== c.sk) {
          throw new WriteOutsideClaim(`a change for ${row} on shard ${this.id} carries the image of ${c.table} row ${k.pk}; ${report}`);
        }
      }
      const refused = this.notOwned(c.sk, this.areaOf(c.sk, c.pk));
      if (refused) throw new WriteOutsideClaim(`shard ${this.id} does not own ${row} (${refused.message}); ${report}`);
      if (req && !req.spans.some((s) => declares(s, c))) {
        throw new WriteOutsideClaim(`the statement wrote ${row} (shard key ${c.sk}) on shard ${this.id}, outside the spans it declared; ${report}`);
      }
    }
  }

  /** 範囲の外の行を、利用者の表と index の表から消す。行が多すぎて検査を省くときは false を返す。 */
  private deleteOutside(req: ExecReq): boolean {
    const own = new Set((req.overlay ?? []).map((c) => `${c.table}\0${c.pk}`));
    const doomed: { def: TableDef; pk: string }[] = [];
    let seen = 0;
    for (const def of this.defs.values()) {
      const spans = req.spans.filter((s) => s.table === def.name || s.table === "*");
      // 条件の span は、条件に合う行の主キーを先に求める。
      const matching = spans.flatMap((s) => {
        if (s.kind !== "pred") return [];
        const keys = queryAll(this.b, `SELECT ${imageSql(def)} FROM ${q(def.name)} AS ${q(s.alias)} WHERE (${s.where})`, s.params)
          .map((r) => tupleKey(def, parseTuple(r[0] as string))).filter((k) => s.sk === undefined || s.sk === k.sk);
        return [new Set(keys.map((k) => k.pk))];
      });
      for (const r of queryAll(this.b, `SELECT ${imageSql(def)} FROM ${q(def.name)}`, [])) {
        if (++seen > SPAN_CHECK_MAX_ROWS) return false;
        const key = tupleKey(def, parseTuple(r[0] as string));
        // 取引が自分で書いた行は、ほかの取引から守る必要がないので、範囲に入っていなくてよい。
        if (own.has(`${def.name}\0${key.pk}`)) continue;
        const covered = spans.some((s) => s.kind !== "pred" && spanCovers(s, def.name, key.pk, key.sk)) || matching.some((m) => m.has(key.pk));
        if (!covered) doomed.push({ def, pk: key.pk });
      }
    }
    for (const d of doomed) deleteRow(this.b, d.def, d.pk);
    return true;
  }

  private runStatement(req: ExecReq): Ran {
    if (!req.write) return { ...this.readLimited(req), changes: [] };
    return imageFits(() => this.runWrite(req));
  }

  private runWrite(req: ExecReq): Ran {
    const captured = this.runCaptured(req);
    if (captured) return captured;
    // REPLACE が暗黙に消す行は recursive_triggers がないと DELETE trigger を発火しない。
    this.b.exec(`PRAGMA recursive_triggers = ON`);
    this.b.exec(`INSERT INTO __cap_on VALUES (1)`);
    const out = this.returned(req, queryAll(this.b, req.sql, req.params));
    // 文が変更した行の数は、SQLite に尋ねる。捕捉した変更の数とは違う。REPLACE が消した行は、SQLite は数えない。
    // 捕捉のための trigger の中の書き込みは、changes() に入らない。
    const count = this.b.exec(`SELECT changes() AS n`)[0]!.n as number;
    const { changes, inserted } = capturedChanges(this.b, (t) => this.def(t));
    const sk = req.write!.sk;
    if (sk !== null) {
      for (const c of changes) {
        if (c.sk !== sk) throw new SqlError(`row of shard key ${c.sk} written through shard key ${sk}`);
      }
    }
    return { ...out, changes, count, inserted };
  }

  /**
   * 書き込みの文の結果 (利用者の RETURNING) を値に戻す。Worker は RETURNING の項を要素の式に書き換えて送り (src/sql/returning.ts)、
   * 書き換える前の文の列名を columns に付ける。列名のない書き込みが行を返したら、書き換えていない RETURNING なので、断る。
   * 素のまま返すと、DO のドライバが丸めた INTEGER を、黙って REAL として返すことになる。
   */
  private returned(req: ExecReq, rows: Plain[][]): { columns: string[]; values: Value[][] } {
    if (rows.length > 0 && req.columns.length === 0) throw new SqlError("a write that returns rows must name its result columns (protocol 5); please report this");
    return { columns: req.columns, values: rows.map((r) => r.map(decodeReturned)) };
  }

  /**
   * シャードが実行する形の文。読みは、型つきの読みに包む (src/value.ts の typedReadSql、docs/design-values.md の「シャードからの
   * 読み」)。DO の SQL の API は INTEGER を丸めた数で返すので、それを知る場所をここ 1 か所にする。列の数は Worker が渡す
   * (ExecReq.columns)。書き込みは、Worker が RETURNING を書き換えた文をそのまま実行する。
   */
  private executed(req: Pick<ExecReq, "sql" | "columns" | "write">): string {
    if (req.write) return req.sql;
    if (req.columns.length === 0) throw new SqlError("a read must name its result columns (protocol 5); please report this");
    const fenced = !this.faults.unfencedRead;
    const key = `${req.columns.length}\0${fenced}\0${req.sql}`;
    let hit = wrappedReads.get(key);
    if (hit === undefined) {
      hit = typedReadSql(req.sql, req.columns.length, selectElemSql, fenced);
      if (wrappedReads.size >= 512) wrappedReads.delete(wrappedReads.keys().next().value!);
      wrappedReads.set(key, hit);
    }
    return hit;
  }

  /** 読み取りの文を実行し、上限を超えた時点で打ち切る。全行を集めてから数えると、数える前にメモリが尽きる。 */
  private readLimited(req: ExecReq): { columns: string[]; values: Value[][]; bytes?: number; over?: boolean } {
    const maxRows = Math.min(req.maxRows ?? SHARD_MAX_ROWS, SHARD_MAX_ROWS);
    const maxBytes = Math.min(req.maxBytes ?? SHARD_MAX_BYTES, SHARD_MAX_BYTES);
    // 文の種類ごとの行数の集計 (src/worker.ts の rowStats) は、包む前の文面で数える。
    const { rows } = this.b.query(this.executed(req), req.params, req.sql);
    const columns = req.columns;
    const values: Value[][] = [];
    let bytes = 0;
    for (const raw of rows) {
      const row = raw.map(decodeElem);
      values.push(row);
      for (const v of row) bytes += sizeOf(v);
      if (values.length > maxRows) throw new SqlError(`result too large: more than ${maxRows} rows from one shard; narrow the query`);
      if (bytes > maxBytes) {
        // 予算を配り直す読みは、拒否せずに溢れたことだけを返す。Worker が残りの予算で読み直すか、合計で断る。
        if (req.budgeted) return { columns, values: [], bytes, over: true };
        throw new SqlError(`result too large: more than ${maxBytes} bytes from one shard; narrow the query or select fewer columns`);
      }
    }
    return req.maxBytes !== undefined ? { columns, values, bytes } : { columns, values };
  }

  /**
   * Worker から届いた文を、DO の SQLite の上限で測る。超える文は、何も読まず書かずに ShardLimit で断る。Worker はそれを受けて、
   * 文を基準経路で実行し直す (src/shard-limits.ts、計画書の不変条件 13)。
   */
  private withinLimits(req: Pick<ExecReq, "sql" | "params" | "columns" | "write">): void {
    // 実行する形 (読みは包んだ後の文) で測る。
    const over = shardLimitOf(this.executed(req), req.params ?? []);
    if (over) throw new ShardLimit(over);
  }



  /**
   * 書き込み文を実行し、変更行を trigger ではなく RETURNING と主キーの読みで捕捉する。
   * trigger の捕捉は __cap と __cap_on へ書くので、ROLLBACK しても 1 行の文で 2 行が課金される。
   * 文の形が想定と合わなければ、その文だけを巻き戻して null を返す。呼び出し側は trigger の経路に任せる。
   */
  private runCaptured(req: ExecReq): Ran | null {
    const capture = req.write?.capture;
    const span = req.spans[0];
    // 2 つ目以降の範囲は、同じ表の、UNIQUE の検査で読む行だけである (spans.ts の規則 3)。ほかの表を読む文は、ここでは扱わない。
    if (!capture || this.faults.triggerCapture || !span || req.spans.some((s) => s.table !== span.table)) return null;
    if (capture === "update" && span.kind !== "pk") return null;
    const def = this.def(span.table);
    // RETURNING で行を読むと文が長くなる (行のタプルの式)。DO の SQLite の上限を超えるなら、文をそのまま実行する trigger の
    // 捕捉に任せる。入口の確かめ (withinLimits) は、受け取った文を測っている (Codex の 2 回目の見直し、指摘 7)。
    const returning = `${req.sql} RETURNING ${imageSql(def)}`;
    if (!withinShardLimits(returning, req.params)) return null;
    const sk = req.write!.sk;
    try {
      return this.b.tx(() => {
        const before = span.kind === "pk" && capture === "update" ? selectRow(this.b, def, span.pk) : null;
        const was = before && tupleKey(def, before).pk;
        const rows = returnedRows(def, queryAll(this.b, returning, req.params), capture !== "delete");
        if (capture === "update" && (rows.length > 1 || (rows.length === 1 && was !== tupleKey(def, rows[0]!).pk))) {
          throw FALLBACK;
        }
        const changes: Change[] = rows.map((row) => ({
          table: def.name, ...tupleKey(def, row),
          before: capture === "insert" ? null : capture === "delete" ? row : before,
          after: capture === "delete" ? null : row,
        }));
        for (const c of changes) checkAfter(this.b, def, c.pk, c.after, "the RETURNING capture");
        if (sk !== null) {
          for (const c of changes) {
            if (c.sk !== sk) throw new SqlError(`row of shard key ${c.sk} written through shard key ${sk}`);
          }
        }
        // RETURNING で捕捉する INSERT は、返った行の全部を入れた (OR 句も UPSERT もない形だけを、ここで扱う)。
        return { columns: [], values: [], changes, inserted: capture === "insert" ? changes.map((c) => ({ table: c.table, pk: c.pk })) : [] };
      });
    } catch (e) {
      if (e === FALLBACK) return null;
      return imageFits(() => {
        throw e;
      });
    }
  }


  private intentAt(table: string, pk: string): Intent | undefined {
    return this.b.exec(`SELECT * FROM __intents WHERE tbl = ? AND pk = ?`, table, pk)[0] as unknown as Intent | undefined;
  }

  // ---- 検証 ----

  private touch(table: string, pk: string, sk: string, ts: Ts): void {
    for (const k of [`p\0${table}\0${pk}`, `s\0${table}\0${sk}`, `t\0${table}`, `s\0*\0${sk}`, `t\0*`]) {
      if ((this.recent.get(k) ?? 0) < ts) this.recent.set(k, ts);
    }
  }

  /**
   * from より後の write があるか。to より後の write も含むので保守的に abort する側へ倒れる。
   * 答えは、範囲をこのシャードが持っているときだけ意味がある。だから、持ち主を確かめた同期区間の印を受け取る。
   */
  private changedSince(_sec: Section<"owned">, span: Span, from: Ts): boolean {
    const key =
      span.kind === "pk" ? `p\0${span.table}\0${span.pk}`
      : span.kind === "sk" ? `s\0${span.table}\0${span.sk}`
      : span.kind === "pred" && span.sk ? `s\0${span.table}\0${span.sk}`
      : `t\0${span.table}`;
    // 索引を捨てた時点より前からは、書き込みがなかったとは言えない。検証も読み直しの確認も、ここで失敗させる。
    if (from < this.recentLowWater) return true;
    if ((this.recent.get(key) ?? 0) <= from) return false;
    return span.kind === "pred" ? this.predicateChanged(span, from) : true;
  }

  /**
   * 前の持ち主として、範囲 span に、窓 (lo, up] の確定があるか (docs/design-refresh-across-move.md の不変条件 D の「尋ねられたシャードは、
   * 自分の記録を lo から、(lo, up] で確かめる」)。数えるのは、変更ログにある、自分が適用した確定だけである。intent は見ない (渡した範囲の
   * intent は、pull で、いまの持ち主へ運ばれる)。全表の範囲は、claim の区間の行の確定だけを数える。claim の外の行は、このシャードが
   * まだ持っているか、別の移動で渡した行で、その持ち主が確かめる。
   * 直近 write の索引は、鍵ごとの最新の時刻しか持たないので、lo より後に確定があるときは、変更ログを窓で引き直す。読む確定の数には
   * 上限を置き、超えたら変わったものとして答える。
   */
  private changedIn(span: Span, lo: Ts, up: Ts): boolean {
    const key =
      span.kind === "pk" ? `p\0${span.table}\0${span.pk}`
      : span.kind === "sk" ? `s\0${span.table}\0${span.sk}`
      : span.kind === "pred" && span.sk ? `s\0${span.table}\0${span.sk}`
      : `t\0${span.table}`;
    if (lo >= this.recentLowWater && (this.recent.get(key) ?? 0) <= lo) return false;
    const rows = this.logScan(`WHERE commit_ts > ? AND commit_ts <= ?`, [lo, up], PRED_WINDOW + 1);
    if (rows.length > PRED_WINDOW) return true;
    const def = span.kind === "pred" ? this.defs.get(span.table) : undefined;
    for (const r of rows) {
      for (const c of decode<Change[]>(r.blob as string)) {
        if (!declares(span, c)) continue;
        if (span.kind !== "pred") return true;
        if (!def || [c.before, c.after].some((row) => row !== null && this.rowMatches(span, def, c.pk, row))) return true;
      }
    }
    return false;
  }

  /**
   * 検証に失敗したら理由を返す。`unique:` で始まる理由はリトライしても通らない。
   * 通った取引は、このまま確定するか intent を置く。だから、版と持ち主の両方を確かめた同期区間の印を受け取る。
   * 窓ごとの下限 (行ロックを取った読みは F、ほかは T) を logLowWater と比べるのも、自分の記録を読むのも、この同期区間の中である。
   */
  private validate(sec: Section<Check>, txn: string, T: Ts, writes: Change[], spans: Span[]): string | null {
    if (T < this.logLowWater || T < this.recentLowWater) return "T older than conflict window";
    if (this.windowsOf(T, writes, spans).some((w) => w.lo < this.logLowWater)) return "T older than conflict window";
    // 欠陥のスイッチ requireCarriedLock (M23o の m23o_red_need_lock)。
    const noLock = this.faults.requireCarriedLock ? this.missingCarriedLock(txn, writes, spans) : null;
    if (noLock) return noLock;
    const inf = Number.MAX_SAFE_INTEGER;
    for (const w of writes) {
      const held = this.intentAt(w.table, w.pk);
      if (held && held.txn !== txn) return `intent on ${w.table} ${w.pk}`;
      // prepare は待たない。待つと、prepare 済みの取引を待つ DML との間に閉路ができる。
      const lock = this.liveLock(this.lockKey(w.table, w.pk));
      if (lock && lock.txn !== lockIdOf(txn)) return `row locked by ${lock.txn}`;
      // ロックを持っていても検証は省かない。ロックは再起動、TTL、wound で消えているかもしれない。
      const row1: Span = { kind: "pk", table: w.table, pk: w.pk, sk: w.sk };
      const since = this.ownFrom({ span: row1, lo: this.faults.validateFromT ? T : (w.since ?? T) });
      const trusted = this.faults.trustLocks && w.since !== undefined;
      if (!trusted && this.changedSince(sec, row1, since)) return `write after T on ${w.pk}`;
      const def = this.def(w.table);
      const row = selectRow(this.b, def, w.pk);
      if (row && w.before === null) return `unique: ${w.table} ${w.pk}`;
    }
    for (const s of spans) {
      if (this.faults.trustLocks && s.since !== undefined) continue;
      if (this.changedSince(sec, s, this.ownFrom({ span: s, lo: this.faults.validateFromT ? T : (s.since ?? T) }))) return `span changed after T`;
      if (this.faults.ignoreIntentsInValidation) continue;
      const hit = this.overlapping([s], inf).find((i) => i.txn !== txn);
      if (hit) return `intent inside read span (${hit.txn})`;
    }
    return this.checkUnique(txn, writes);
  }

  /** シャード内 UNIQUE。本体は SQLite に試適用して、未確定の値は intent と比べて確かめる。 */
  /**
   * 他の取引の intent が、同じ UNIQUE の値を持つ行を書こうとしているか。
   * intent は本体にないので、SQLite の制約では見つからない。見逃すと、確定済みの取引の phase 2 が
   * UNIQUE 違反で適用できなくなり、再駆動が永久に失敗する。書き込みの経路はすべてこれを通す。
   */
  private uniquePending(txn: string, writes: Change[]): string | null {
    const constrained = writes.filter((w) => this.hasUniqueBeyondKey(w.table));
    if (!constrained.some((w) => w.after)) return null;
    // 衝突し得るのは、同じ表の、同じ shard key の値 (グループ) の行だけである。シャードの中の UNIQUE は、shard key の列を
    // すべて含む (sql/ddl.ts が、含まないものをシャードをまたぐ index にするか断る)。shard key の列の照合順序は BINARY なので、
    // 同じグループかはキー文字列の一致で決まる。絞らないと、試しに適用する intent が、そのシャードのその表の未確定の取引の数だけ
    // 増え、巻き戻した書き込みも課金される (未解決の問題 6)。
    const groups = new Set(constrained.map((w) => `${w.table}\0${w.sk}`));
    const others = (this.b.exec(`SELECT * FROM __intents WHERE txn <> ?`, txn) as unknown as Intent[])
      .filter((i) => groups.has(`${i.tbl}\0${i.sk}`))
      .map((i) => decode<Change>(i.change));
    if (others.length === 0) return null;
    // 値を自前で比べない。照合順序、BLOB、部分 index の条件まで SQLite と同じに判定するのは難しく、外すと適用できない取引が残る。
    // ほかの取引の intent をすべて適用した状態を作り、そこへこの取引の変更を入れて、SQLite に判定させる。
    // intent のない状態との衝突は、呼び出し側が本体への試適用か実際の実行で確かめている。行ごとに見れば、相手は本体の版か intent の版の
    // どちらかなので、この 2 つの状態で通れば、どの intent が確定しても衝突しない。
    try {
      this.rollback(() => {
        setBasedRestore(this.b, (t) => this.def(t), others.map((o) => ({ table: o.table, pk: o.pk, image: o.after })));
        setBasedRestore(this.b, (t) => this.def(t), constrained.map((w) => ({ table: w.table, pk: w.pk, image: w.after })));
      });
      return null;
    } catch (e) {
      return `unique pending: ${e instanceof Error ? e.message : String(e)}`;
    }
  }

  /**
   * 取引がこのシャードに書く変更を、確定の前に確かめる。書き込みは、取引でも autocommit でも、必ずここを通る。
   *   表が書き込み禁止でないこと。表定義の遷移の prepare から commit か abort まで、fence の表の行は変わってはならない。
   *   変更ログの 1 行に収まること。
   * 書き込み禁止は、このシャードのスナップショットの開いている遷移なので、要求の表定義の epoch が現行であることを確かめた
   * 同期区間の印を受け取る。who は、書く取引である (その表の行ロックを持つ取引は、prepare の適用を待っているシャードで通る)。
   * autocommit の書き込みは null。
   */
  private assertWriteSetFits(_sec: Section<"schema">, writes: Change[], who: Pick<LockOwner, "txn" | "holds"> | null): void {
    this.assertUnlocked(writes, who);
    this.fitsWriteSet(writes);
  }

  /**
   * 表定義の遷移が、行を書くことと、行ロックを取ることを、止めているか (計画書の不変条件 16。モデル M24c の mayLock。
   * docs/design-catalog-epoch.md の「ロックを与える判断と fence」)。書き込みも、ロックを取る読みも、ここの 1 つの判断を通る。rows は、
   * 要求が書く行か、ロックを取る行で、表への頼り方 (書き込みとして頼るか、読みとして頼るか) を見ない。止めているなら、その理由を返す。
   *   その表の prepare を適用している (書き込み禁止)   止める。prepare を適用したときから、commit か abort を適用するまで続く。
   *   その表の prepare の適用を待っている (pending)     その表の行ロックを持たない取引を、止める。持つ取引は通す (その後の文と COMMIT を
   *                                                     待たせない)。持つかは、要求が運ぶ (LockOwner.holds。どのシャードに持っていても
   *                                                     よい) か、このシャードのロックで分かる。autocommit の書き込みと、楽観の取引の
   *                                                     COMMIT は、ロックを持たない (who が null か、ロックのない取引)。
   * 止められた要求は、DDL の後ろで待つ (Worker が、DDL が終わるのを待って、送り直す。行ロックを持たない取引の COMMIT は、送り直さずに競合に
   * なる。行ロックを持つ取引の COMMIT は、書き込みの文と同じに、DDL を取り消させてやり直す。M24d と holdAtCommitFence)。SQLite で、
   * DDL が書き込みのロックを待つ間に来た書き手が、DDL の後ろで待つのと同じである。待っている間も通すと、後から来た取引が DDL を待たせ、
   * 成否が、行の置き場所で決まる (もう prepare を適用したシャードでは、その取引は止められる)。
   * その表の行ロックを持つ取引が、適用した prepare に当たったときは、呼び出し側が、断るときに行のロックを与える (heldAtFence)。
   * ロックについては、与える直前に呼ぶ。行を待っていた要求は、起こされた後で、もう一度ここを通る。
   * 欠陥のスイッチ lockDuringDdlWait (D3) は、待っている prepare を見ない。holdsOnlyHere は、待っている間、このシャードにロックを持つ
   * 取引だけを通す。
   */
  private tableGate(rows: readonly Pick<Change, "table" | "pk">[], who: Pick<LockOwner, "txn" | "holds"> | null): TableLocked | null {
    if (this.faults.ignoreTableLock || rows.length === 0 || (this.snap.opens.length === 0 && this.pending === null)) return null;
    const refuse = (table: string, by: string, epoch: number, closed: (t: string) => boolean): TableLocked => {
      const refused = new TableLocked(table, by, epoch);
      refused.rows = rows.filter((x) => closed(x.table)).map((x) => ({ table: x.table, pk: x.pk }));
      return refused;
    };
    for (const r of rows) {
      const by = fencedBy(this.snap, r.table);
      if (by) return refuse(r.table, describeOpen(by), by.epoch, (t) => fencedBy(this.snap, t) !== null);
    }
    const p = this.faults.lockDuringDdlWait ? null : this.pending;
    if (p === null) return null;
    // 欠陥のスイッチ holdsOnlyHere: 要求の運ぶ holds を見ない (このシャードにロックを持つ取引だけを、ロックを持つ取引とする)。
    const holds = new Set(this.faults.holdsOnlyHere ? [] : (who?.holds ?? []));
    const waited = (t: string) => p.tables.has(objectKey(t)) && !holds.has(objectKey(t)) && !(who !== null && this.holdsRowOf(who.txn, t));
    for (const r of rows) if (waited(r.table)) return refuse(r.table, p.by, p.epoch, waited);
    return null;
  }

  /** 行を書いてよいか、行ロックを取ってよいかを確かめ、止められていれば TableLocked を投げる (tableGate)。 */
  private assertUnlocked(rows: readonly Pick<Change, "table" | "pk">[], who: Pick<LockOwner, "txn" | "holds"> | null): void {
    const refused = this.tableGate(rows, who);
    if (refused) throw refused;
  }

  /** 取引 txn が、このシャードに、表 table の生きている行ロックを持つか。 */
  private holdsRowOf(txn: string, table: string): boolean {
    if (!this.hasLocks(txn)) return false;
    const key = objectKey(table);
    for (const [k, l] of this.locks) if (l.txn === txn && objectKey(k.slice(0, k.indexOf("\0"))) === key) return true;
    return false;
  }

  /**
   * ロックを持つ取引の文が、書き込み禁止に当たった (docs/design-catalog-epoch.md の「表ごとの epoch」の「シャード」、M24 の HOLD)。
   * 要求が、取引がその表の行ロックを (ほかのシャードに) 持つと運んでいれば、文を断るときに、文が書こうとした行のロックを取引に与える。
   * 行は書かない。そのロックは、ほかの行ロックと同じく、やり直しの prepare を待たせ、取引の COMMIT か ROLLBACK で放され、期限で切れる。
   * ほかの取引がロックか intent を持つ行は、与えない。1 つでも与えたら、与えた印の付いた誤りを返す。
   */
  private heldAtFence(e: TableLocked, me: LockOwner, arrived: number): TableLocked {
    if (this.faults.noLockAtFence || !me.holds || me.holds.length === 0) return e;
    // 適用を待っている prepare に止められたのは、その表の行ロックを持たない取引である (tableGate)。与えるロックはない。
    if (this.pending !== null && e.epoch === this.pending.epoch) return e;
    const holds = new Set(me.holds);
    let granted = false;
    for (const r of e.rows) {
      if (!holds.has(objectKey(r.table)) || this.blockedBy([r], me) !== null) continue;
      this.grant(this.lockKey(r.table, r.pk), me, arrived);
      granted = true;
    }
    if (!granted) return e;
    const held = new TableLocked(e.table, e.by, e.epoch, true);
    held.rows = e.rows;
    return held;
  }

  /**
   * 表 tables のどれかに、生きている行ロックがあれば、その表の名前。なければ null。表の prepare は、その表の行ロックがある間は
   * 適用しない (M24 の WAIT_LOCKS)。
   */
  private lockedTable(tables: readonly string[]): string | null {
    if (this.locks.size === 0 || tables.length === 0) return null;
    const wanted = new Set(tables.map(objectKey));
    for (const key of [...this.locks.keys()]) {
      if (!this.liveLock(key)) continue;
      const table = key.slice(0, key.indexOf("\0"));
      if (wanted.has(objectKey(table))) return table;
    }
    return null;
  }

  /** 主キーが違っても衝突し得る表か。UNIQUE index のある表である。 */
  private hasUniqueBeyondKey(table: string): boolean {
    return this.def(table).uniques.length > 0;
  }

  private checkUnique(txn: string, writes: Change[]): string | null {
    const constrained = writes.filter((w) => this.hasUniqueBeyondKey(w.table));
    if (constrained.length === 0) return null;
    const pending = this.uniquePending(txn, constrained);
    if (pending) return pending;
    try {
      this.rollback(() => applyChanges(this.b, (t) => this.def(t), constrained));
      return null;
    } catch (e) {
      return `unique: ${e instanceof Error ? e.message : String(e)}`;
    }
  }

  // ---- 書き込み ----

  private applyAndLog(txn: string, c: Ts, changes: Change[]): void {
    const logged = changes.map((ch) => {
      const before = selectRow(this.b, this.def(ch.table), ch.pk);
      return { ...ch, before };
    });
    applyChanges(this.b, (t) => this.def(t), logged);
    this.logChanges(txn, c, logged);
  }

  /** 本体へ適用済みの変更を変更ログと直近 write の索引へ記録する。 */
  private logChanges(txn: string, c: Ts, logged: Change[]): void {
    this.logInsert(c, txn, encode(logged));
    this.keepBelowFloor(c, logged);
    this.maxCommit = Math.max(this.maxCommit, c);
    for (const ch of logged) this.touch(ch.table, ch.pk, ch.sk, c);
    this.pruneRecent();
  }

  /**
   * 残した版 (__kept。docs/design-refresh-across-move.md の「読みの経路の述語」、M23d の KEEP)。いま受け持っている受け取りの記録の、範囲の床
   * より小さい c で適用した確定の after-image を、変更ログとは別に残す。受け取りの途中 (床がまだない) の確定は、どれも残す。
   * そういう確定は 2 種類ある。pull に乗った intent の、遅れた phase 2 (c は anchor が決めるので、到着の m より小さいことがある) と、
   * グループが届いた後、範囲を受け取り終える前の確定である。持ち主が、床より前の T の読みを前の持ち主に尋ねるとき、その答えに重ねる。
   * 変更ログは c で世代を分けるので、こういう版の世代は、T より先に消える (m23d_red_log_only)。
   * 必ず、変更ログを書く取引の中で呼ぶ。最初から持っている区間 (受け取りの記録がない) の確定は、残さない。
   */
  private keepBelowFloor(c: Ts, logged: Change[]): void {
    if (this.receives.length === 0) return;
    for (const ch of logged) {
      const r = this.receiveOf(this.areaOf(ch.sk, ch.pk));
      if (!r || (r.m !== null && c >= r.m)) continue;
      this.b.exec(
        `INSERT OR REPLACE INTO __kept(epoch, tbl, pk, sk, c, at, image) VALUES (?, ?, ?, ?, ?, ?, ?)`,
        r.epoch, ch.table, ch.pk, ch.sk, c, this.hlc.value, ch.after === null ? null : encode(ch.after),
      );
    }
  }

  /** 索引が膨らんだら捨てて low-water を上げる。それより古い T の取引は保守的に abort する。 */
  private pruneRecent(): void {
    if (this.recent.size < (this.deps.recentMax ?? 200_000)) return;
    this.recentLowWater = this.hlc.value;
    this.recent.clear();
  }



  /**
   * prepare の同期区間。呼び出し側 (prepare と、anchor の drive) が、版を確かめて区間に入ってから呼ぶ。
   * 持ち主は、ここで確かめる。再送への答えと、書き込みの大きさの確認が、その前に来るからである。
   * asked は、呼び出し側が、区間に入る前に前の持ち主に尋ねた窓と、その答えである。入口が尋ね直しを求めたら (Reask)、何も変えずに、
   * そのまま呼び出し側へ投げる。
   */
  private prepareSync(plan: Section<"schema">, req: PrepareReq, asked: AskFrame, holdOnly = false): PrepareRes {
    const dup = this.b.exec(`SELECT prepare_ts FROM __intents WHERE txn = ? LIMIT 1`, req.txn)[0];
    // 同じ 2PC の ID の intent がもうある。ID は続きの中身の指紋を含むので、同じ書き込みの prepare の再送である。同じ答えを返す。
    if (dup) return { ok: true, prepareTs: dup.prepare_ts as Ts };
    // 断る。final は、取引がやり直さない断り (確かめの競合、大きすぎる書き込み、古い計画など) で、いままでどおり取引の行ロックを放す
    // (失敗した取引のロックを残すと、Worker の unlock が届くまで、ほかの接続が待つ)。やり直す断り (範囲の移動) では放さない (KEEP_LOCKS)。
    // 欠陥のスイッチ prepareReleasesLocks は、どの断りでも放す (2026-11-18 までの形)。
    const refuse = (reason: string, final: boolean): PrepareRes => {
      if (final || this.faults.prepareReleasesLocks) this.releaseLocks(req.txn);
      return { ok: false, reason };
    };
    // phase 2 で初めて上限に当たると、確定した取引が適用できなくなる。intent を置く前に拒否する。書き込み禁止は、確かめの後で見る
    // (VALIDATE_FIRST)。
    try {
      this.fitsWriteSet(req.writes);
    } catch (e) {
      return refuse((e as Error).message, true);
    }
    this.observe(req.T);
    let sec: Section<Check>;
    try {
      sec = this.enter({
        deps: req.deps, spans: req.spans, writes: req.writes, at: null,
        windows: this.windowsOf(req.T, req.writes, req.spans), validating: true, asked: asked.asks,
      });
    } catch (e) {
      if (e instanceof Reask) throw e;
      // 参加者が非オーナーなら取引は abort で、Worker が経路を更新して再実行する (やり直す断り)。
      return refuse(e instanceof Error ? e.message : String(e), !(e instanceof NotOwner || e instanceof Migrating));
    }
    // 前の持ち主への尋ねを、要求の期限で終えた (Overdue)。前の持ち主の断りではなく、やり直す断りなので、行ロックを放さない。
    const cut = this.cutBy(asked.answers);
    if (cut) return refuse(cut.message, false);
    // 窓の、受け持ち始める前の部分に、前の持ち主が確定を見つけた。
    const before = this.refusedBy(asked);
    if (before) return refuse(before, true);
    try {
      // 取引が溜めた変更の行を、intent を置く前に確かめる (書き込みの守り)。断れば、anchor が取引を中止する。
      this.claimed(sec, req.writes, null);
    } catch (e) {
      return refuse((e as Error).message, true);
    }
    // 同じ取引の、中止と決まった前の試みの intent を、確かめる前に片付ける (OWN_ABORTED)。
    this.clearOwnAborted(req);
    // 欠陥のスイッチ commitGrantUnvalidated: 書き込みを確かめる前に、書き込み禁止を見て、ロックを与える (VALIDATE_FIRST を外す)。
    const early = this.faults.commitGrantUnvalidated ? this.holdAtCommitFence(plan, req) : null;
    if (early) return { ok: false, reason: early.message };
    this.count("writes", req.spans, req.writes);
    const reason = this.validate(sec, req.txn, req.T, req.writes, req.spans);
    if (reason) return refuse(reason, true);
    // 確かめが通った書き込みが、開いている試みの書き込み禁止に当たれば、その行のロックを与えて断る (HOLD_COMMIT、VALIDATE_FIRST)。
    const fenced = this.holdAtCommitFence(plan, req);
    if (fenced) return { ok: false, reason: fenced.message };
    // anchor が、参加者の断りが書き込み禁止だけのときに、自分の書き込みが禁止に当たるかだけを確かめる (driveStep)。intent は置かない。
    if (holdOnly) return { ok: true, prepareTs: 0 };
    const prepareTs = this.issue();
    if (req.writes.length) {
      const lock = this.intentLock(req);
      this.b.tx(() => {
        for (const w of req.writes) {
          this.b.exec(
            `INSERT INTO __intents(tbl, pk, sk, txn, anchor, prepare_ts, change, lock) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
            w.table, w.pk, w.sk, req.txn, req.anchor, prepareTs, encode(w), lock,
          );
        }
      });
    }
    // 以後は intent が同じ行を守る。intent を置かない行 (ロックを取って読んだだけの行) のロックは放さない (KEEP_LOCKS)。そのロックは、確定の
    // 適用 (finalize)、取引の終わりの unlock、lease の期限で放す。放すと、待っていた書き手が先に確定し、anchor が確定の時刻を決めた後の
    // 確かめ (refresh) が、その書き込みを見つけて取引を中止させた (未解決の問題 64。行が 1 つのシャードにあれば、確定は 1 歩で済む)。
    if (this.faults.prepareReleasesLocks) this.releaseLocks(req.txn);
    else this.releaseRowLocks(req.txn, req.writes);
    // anchor が決着を送り損ねても、参加者が自分で決着させる。
    this.deps.scheduleRedrive?.();
    return { ok: true, prepareTs };
  }

  /**
   * 範囲 spans に、窓 (from, to] の変更がないかを確かめる (ShardApi.refresh)。読みの時刻を進める Worker の確かめと、anchor が確定の時刻を
   * 決めた後に参加者へ送る確かめが、ここを通る。
   * 確かめは、読んだシャードではなく、いまの持ち主へ送られる。だから、ほかの確かめの入口 (prepare) と同じ段を踏む。要求の epoch まで
   * 範囲の記録を適用し、グループの到着を待ち、窓が受け持ち始めた時刻より前から始まるなら、前の持ち主に尋ねてから、同期区間に入る。
   * 通らない理由は、どれも、誤りではなく答え (ok: false) にする。
   */
  private refreshStep(f: RefreshFrame): Step<{ ok: boolean; reason?: string }, RefreshFrame> {
    const req = f.req;
    const no = (e: unknown) => done({ ok: false, reason: e instanceof Error ? e.message : String(e) });
    this.untilOf(f, req.left);
    if (!f.synced) {
      // 先に HLC を to まで進める。これ以後に置かれる intent は prepare_ts > to になる。
      if (!this.faults.refreshNoBump) this.observe(req.to);
      // 取引が読んだ表の DDL が、読んだ後に確定していれば、断る (deps が、このシャードの epoch と違う)。表の床は、適用した時刻より前に
      // あるので、床だけでは、行の変更のない DDL をまたぐ前進を止められない。取引は、DDL の前の表と、DDL の後のほかの表を見ることになる。
      // 欠陥のスイッチ refreshIgnoresSchema は、比べない。
      return attempt(this.call("schema", { deps: this.faults.refreshIgnoresSchema ? [] : req.deps, epoch: req.epoch, rows: { spans: req.spans, writes: [] } }), "synced");
    }
    if (!f.synced.ok) return no(f.synced.error);
    if (!f.pulled) return attempt(this.call("arrive", { groups: this.sksOf(req.spans), until: f.until }), "pulled");
    if (!f.pulled.ok) return no(f.pulled.error);
    const receiving = this.waitForReceive(f, req.spans);
    if (receiving) return receiving;
    const windows = req.spans.map((s) => ({ span: s, lo: Math.max(req.from, s.since ?? 0) }));
    const deps = this.faults.refreshIgnoresSchema ? [] : req.deps;
    const asking = this.ask(f, windows, deps, false);
    if (asking) return asking;
    let sec: Section<"owned">;
    try {
      sec = this.enter({ deps, spans: req.spans, writes: [], at: null, windows, asked: f.asks });
    } catch (e) {
      if (!(e instanceof Reask)) return no(e);
      try {
        this.reask(f);
      } catch (over) {
        return no(over);
      }
      // 範囲は、戻ってきたところか、戻る途中である。届いていないグループを、引き取り直す (到着の待ちからやり直す。M23p の NA = 1)。
      f.pulled = undefined;
      return this.refreshStep(f);
    }
    // 前の形の確定が窓に入る表や、変更ログの切り詰めより古い窓は、変更の有無を確かめられない。ほかの表の DDL は、窓を古くしない。
    // 自分の記録を読むのと同じ同期区間で比べる。
    if (req.from < this.floorOf(req.spans.map((s) => s.table)) || req.from < this.logLowWater) return done({ ok: false, reason: "refresh: window too old" });
    const before = this.refusedBy(f);
    if (before) return done({ ok: false, reason: before });
    for (const w of windows) {
      if (this.changedSince(sec, w.span, this.ownFrom(w))) return done({ ok: false, reason: "refresh: span changed" });
      if (this.faults.ignoreIntentsInValidation) continue;
      const hit = this.overlapping([w.span], req.to).find((i) => i.txn !== req.txn);
      if (hit) return done({ ok: false, reason: `refresh: intent ${hit.txn}` });
    }
    return done({ ok: true });
  }

  /**
   * 前の持ち主として、確かめの尋ねに答える (ShardApi.history。docs/design-refresh-across-move.md の不変条件 D、モデル M23、M23b)。
   *   - 尋ねたシャードが、その移動 (epoch) の fence の宛先で、尋ねる範囲が、その移動で渡した区間の中にあることを確かめる。そうでなければ
   *     答えない。Worker の要求は、ここを通らない (渡した範囲の確かめを、今までどおり not owner で断る。m23_red_parent_alone)。
   *   - 窓の下限を logLowWater と表定義の変更の床と比べ、自分の記録 (変更ログ) を (lo, up] で確かめる。2 つは、同じ同期区間で行う。
   *     intent は見ない。渡した範囲の intent は、pull で、いまの持ち主へ運ばれ、いまの持ち主が見る。
   *   - 自分も、窓の上端 up より前に、その範囲を受け取っていて、lo がそのとき受け持ち始めた時刻より前なら、その渡した側に、さらに尋ねる
   *     (M23b の「移し直し」)。受け取りの記録は、受け取り終えた後も、範囲を渡した後も残っている。
   * 欠陥のスイッチ historyStopsAtFirst は、さらに尋ねない。historyFromArrival は、自分の記録を、窓の下限からではなく、自分がその範囲を
   * 受け持ち始めた時刻から確かめる。
   */
  /**
   * 前の持ち主への尋ね (history、historyRead) を受けてよいか。尋ねたシャード to が、移動 epoch の fence の宛先で、尋ねる範囲が、どれも
   * その移動で渡した区間の中にあることを確かめる。そうでなければ断る。Worker の要求は、ここを通らない (渡した範囲を、今までどおり
   * not owner で断る。m23_red_parent_alone、m23c_red_no_epoch)。
   */
  private assertHandedTo(to: string, epoch: number, spans: readonly Span[]): FencedRange {
    const fence = this.fenced.find((x) => x.epoch === epoch);
    if (!fence || fence.to !== to) throw new SqlError(`shard ${this.id} handed no range to ${to} in the move of epoch ${epoch}`);
    for (const span of spans) {
      const inside = isWideSpan(span)
        ? span.claim !== undefined && span.claim.every((x) => contains(fence, x))
        : contains(fence, span.kind === "pk" ? this.areaOf(span.sk, span.pk) : this.areaOf((span as { sk: string }).sk));
      if (!inside) throw new SqlError(`the range asked about on ${span.table} is outside what shard ${this.id} handed in the move of epoch ${epoch}`);
    }
    return fence;
  }

  private historyStep(f: HistoryFrame): Step<{ ok: boolean; reason?: string }, HistoryFrame> {
    const req = f.req;
    if (!f.reached) {
      f.reached = true;
      if (req.epoch > this.applied) return wait(this.call("toEpoch", { epoch: req.epoch }));
    }
    // 尋ねは、尋ねた側の計画が頼る表の epoch を運ぶ (不変条件 E の CHAIN_EPOCH)。自分が古ければ、表定義の記録を適用してから答え、要求が
    // 古ければ断る (Worker の要求と同じ schemaStep と enter)。欠陥のスイッチ historyIgnoresSchema は、比べず、適用もしない。
    if (!f.planned) {
      f.planned = true;
      if (!this.faults.historyIgnoresSchema) return wait(this.call("schema", { deps: req.deps }));
    }
    if (!f.chained) {
      this.enter({ deps: this.faults.historyIgnoresSchema ? [] : req.deps });
      this.assertHandedTo(req.from, req.epoch, req.items.map((x) => x.span));
      const next: Ask[] = [];
      // 窓の下限を logLowWater と表定義の変更の床と比べるのと、自分の記録を読むのは、この同じ同期区間である。
      for (const { span, lo, up } of req.items) {
        if (lo < this.logLowWater || lo < this.floorOf([span.table])) return done({ ok: false, reason: "history: window too old" });
        // さらに前の持ち主。窓の上端 up より前に受け持ち始めた受け取りの記録を、時刻で選ぶ (sources の before)。
        let from = lo;
        for (const s of this.sources(span, lo, up)) {
          if (s.held === "ask") next.push({ to: s.r.from_id, epoch: s.r.epoch, span: s.span, lo, up: s.start });
          if (this.faults.historyFromArrival && s.held !== "wait" && s.r) from = Math.max(from, s.start);
        }
        if (this.changedIn(span, from, up)) return done({ ok: false, reason: `history: ${span.table} changed on shard ${this.id}` });
      }
      if (next.length === 0 || this.faults.historyStopsAtFirst) return done({ ok: true });
      return attempt({ kind: "peers", calls: this.historyCalls(next, req.deps) }, "chained");
    }
    const before = this.refusedBy({ answers: f.chained });
    return done(before ? { ok: false, reason: before } : { ok: true });
  }

  /**
   * 前の持ち主の答えの大きさの限り。答えは、尋ねられた部分の、T の時点の行の全部である (全表の読みなら、受け取った区間の全部)。1 回の RPC で
   * 返すので、1 つのグループを運ぶのと同じ上限 (GROUP_MAX_BYTES) を超える答えは、返さずに断る。資源の限りである (docs/sql-language.md の
   * 「取引」)。断られた読みは、T を進められれば、受け持ち始めた後の時刻で、いまの持ち主の行で答えられる。
   */
  private boundedVersions(rows: RowVersion[]): RowVersion[] {
    let bytes = 0;
    for (const v of rows) {
      bytes += v.pk.length + v.sk.length + (v.image === null ? 0 : encode(v.image).length);
      if (bytes > GROUP_MAX_BYTES) {
        throw new ReadTooOld(`the rows before the move that shard ${this.id} would answer are more than ${GROUP_MAX_BYTES} bytes; read at a later time`);
      }
    }
    return rows;
  }

  /**
   * 前の持ち主として、古い読みの尋ねに答える (ShardApi.historyRead。docs/design-refresh-across-move.md の不変条件 B の「前の持ち主の答え」、
   * モデル M23c、M23g)。
   *   - 尋ねたシャードが、その移動 (epoch) の fence の宛先で、尋ねる範囲が、その移動で渡した区間の中にあることを確かめる (assertHandedTo)。
   *     Worker の読みは、ここを通らない (渡した範囲を、今までどおり not owner で断る。m23c_red_no_epoch)。
   *   - 尋ねる範囲を、読みの経路の述語で、窓の上端 up より前に受け持ち始めた期間ごとに分ける (sources の before)。T にその区間を持っていた
   *     部分には、渡した行を、その期間の確定だけで T まで戻した土台を答え、版を重ねない (BASE_ONLY)。持っていなかった部分は、その期間の
   *     受け取りの記録の渡した側に、さらに尋ね、その期間の残した版を重ねる。
   *   - T を logLowWater と表定義の変更の床と比べるのと (assertFloor)、渡した行と変更ログと残した版を読むのは、同じ同期区間である。前の
   *     持ち主の、終わった期間の記録は変わらないので、さらに尋ねた答えを待つ間に、読んだものは古くならない (M23g の answerStable)。
   *   - 尋ねは、尋ねた側の計画が頼る表の epoch を運ぶ。自分が古ければ、表定義の記録を適用してから答える。適用は、渡した行と残した版の
   *     形も、同じ書き込みで変える (不変条件 E の CHAIN_EPOCH と RESHAPE)。範囲表から外れて、表定義の変更の参加者でなくなった前の持ち主も、
   *     ここで追いつく。
   *   - intent は見ない。渡した範囲の intent は、pull で、いまの持ち主へ運ばれ、いまの持ち主が決着させる。
   * 欠陥のスイッチ heldOverlaid は、T に持っていた部分にも、残した版を重ねる (m23g_red_held_overlaid)。
   */
  private historyReadStep(f: HistoryReadFrame): Step<{ rows: RowVersion[] }, HistoryReadFrame> {
    const req = f.req;
    if (!f.reached) {
      f.reached = true;
      if (req.epoch > this.applied) return wait(this.call("toEpoch", { epoch: req.epoch }));
    }
    // 尋ねが運ぶ表の epoch (不変条件 E の CHAIN_EPOCH)。historyStep と同じである。欠陥のスイッチ historyIgnoresSchema は、比べず、適用もしない。
    if (!f.planned) {
      f.planned = true;
      if (!this.faults.historyIgnoresSchema) return wait(this.call("schema", { deps: req.deps }));
    }
    if (!f.mine) {
      this.enter({ deps: this.faults.historyIgnoresSchema ? [] : req.deps });
      this.assertHandedTo(req.from, req.epoch, req.items.map((x) => x.span));
      // 前の持ち主は、尋ねられたら、いつも床を見る (M23j の前の持ち主)。渡した行を自分の変更ログで T まで戻す部分 (土台) のためである。
      // さらに前の持ち主に尋ねる部分は、自分の残した版を重ねるだけで戻さないので、床は要らないが、その形 (尋ねが 2 段以上になる形) は、
      // M23j も M23j2 も確かめていないので、狭めない。欠陥のスイッチ formerSkipsFloor は、床を見ない (m23j2_red_former_skips_floor)。
      if (this.faults.formerSkipsFloor) this.assertRetained(req.T);
      else this.assertFloor(req.T, req.items.map((x) => x.span.table));
      const mine: RowVersion[] = [];
      const next: Ask[] = [];
      for (const { span, up } of req.items) {
        for (const s of this.sources(span, req.T, up)) {
          if (s.held === "ask") {
            next.push({ to: s.r.from_id, epoch: s.r.epoch, span: s.span, lo: req.T, up: s.start });
            mine.push(...this.keptVersions(s.r, s.span, req.T));
            continue;
          }
          mine.push(...this.handedBase(req.epoch, s, req.T));
          if (this.faults.heldOverlaid && s.r) mine.push(...this.keptVersions(s.r, s.span, req.T));
        }
      }
      f.mine = mine;
      if (next.length === 0) return done({ rows: this.boundedVersions(newestVersions(mine)) });
      return attempt({ kind: "peers", calls: this.historyReadCalls(next, req.T, req.deps) }, "chained");
    }
    if (!f.chained!.ok) throw this.askFailed(f.chained!.error);
    return done({ rows: this.boundedVersions(newestVersions([...f.chained!.value.flatMap((a) => a.rows), ...f.mine])) });
  }

  /** 移動済みグループの intent は親で適用しない。応答が飛行中だと、適用した分が子に届かず消えるからである。 */
  private localIntents(txn: string): Intent[] {
    const rows = this.b.exec(`SELECT * FROM __intents WHERE txn = ?`, txn) as unknown as Intent[];
    return this.faults.applyAfterMoved ? rows : rows.filter((r) => !this.moved.has(r.sk));
  }

  /** 取引の intent を運んだ piece を、転送先ごとに返す。 */
  private forwards(txn: string): Map<string, Piece[]> {
    const out = new Map<string, Piece[]>();
    if (this.faults.applyAfterMoved) return out;
    for (const r of this.b.exec(`SELECT g, "after", dest, epoch FROM __moved_txn WHERE txn = ?`, txn)) {
      const g = r.g as string;
      // いまも渡したままの移動の記録だけを転送する。グループが範囲と一緒に戻っていれば、intent も戻っていて、ここで適用する
      // (localIntents)。前の移動の記録をたどると、戻した先と戻ってきた先が互いに転送し合い、終わらない。
      if (this.moved.get(g)?.epoch !== r.epoch) continue;
      // piece が運ぶ区間は、送り出した fence の区間である。fence の記録は消さないので、移動の epoch から引ける。
      const f = this.fenced.find((x) => x.epoch === r.epoch);
      if (!f) throw new SqlError(`group ${g} was moved to ${r.dest as string}, but shard ${this.id} has no record of the range it moved with`);
      const piece: Piece = { g, range: intervalOf(f), after: posOf(r.after as string), epoch: r.epoch as number };
      out.set(r.dest as string, [...(out.get(r.dest as string) ?? []), piece]);
    }
    return out;
  }



  // ---- anchor への照会 ----

  private decided(txn: string): TxnStatus | null {
    const r = this.b.exec(`SELECT status, c FROM __txn WHERE txn = ?`, txn)[0];
    if (!r) return null;
    return r.status === "committed" ? { status: "committed", c: r.c as Ts } : { status: "aborted" };
  }

  // ---- 確定の鍵の決着 (docs/design-refresh-across-move.md の 66、モデル M23q) ----
  //
  // 確定の鍵は「取引の ID # 続きの指紋 # 試みの回数」で、取引の home が、鍵ごとに決着を 1 つ持つ。決着の置き場所は 2 つある。
  //   __txn の行       2PC の確定と中止、1 シャードの確定のやり直せない断り、照会が書いた中止 (理由のない行)。
  //   変更ログの行     1 シャードの確定 (commitLocal)。適用と一緒に、鍵の名前で書く行が、そのまま記録になる (行を増やさない)。
  // 鍵の決着を尋ねる入口 (commit、commitLocal、status) は、どれも outcomeOf を通る。置き場所ごとに別々に読むと、1 シャードの確定を知らない
  // 入口が、確定した鍵に中止を書く。

  /**
   * 鍵 txn の決着。T は取引の時点で、あれば、1 シャードの確定の記録 (T より後の、鍵の名前の変更ログの行) も見る。lazy は、__txn に行が
   * ないとき、変更ログを見ずに null を返す (1 シャードの確定が、確かめの前に使う。確定済みの鍵の確かめは、自分の版に当たって必ず断られる
   * ので、変更ログは、断るときにだけ見ればよい)。
   * 理由のない中止の行 (照会が書いたもの) より、変更ログの確定を先に答える。その行は、記録がないことから中止と推定しただけである。
   * 欠陥のスイッチ localCommitUnrecorded は、変更ログを見ない。
   */
  private outcomeOf(txn: string, T: Ts | null, lazy = false): { status: "committed"; c: Ts } | { status: "aborted"; reason: string | null; retry: boolean } | null {
    const r = this.b.exec(`SELECT status, c, reason, retry FROM __txn WHERE txn = ?`, txn)[0];
    if (r?.status === "committed") return { status: "committed", c: r.c as Ts };
    const reason = (r?.reason as string | null | undefined) ?? null;
    if (r && reason !== null) {
      return { status: "aborted", reason, retry: (r.retry as number) === 1 };
    }
    if (T !== null && !(lazy && !r)) {
      const c = this.loggedCommit(txn, T);
      if (c !== null) return { status: "committed", c };
    }
    return r ? { status: "aborted", reason: null, retry: false } : null;
  }

  /**
   * 鍵 txn の 1 シャードの確定の時刻 (なければ null)。変更ログの、T より後の行を、鍵の名前で探す。T の世代より古い世代は見ない。変更ログは
   * LOG_RETAIN_MS で消えるが、消えた後は、同じ T の確かめも窓の外として断られる (validate の `T older than conflict window`) ので、
   * 記録がないまま確定し直すことはない。
   */
  private loggedCommit(txn: string, T: Ts): Ts | null {
    if (this.faults.localCommitUnrecorded) return null;
    const from = Math.floor(tsToPhysical(T) / (this.deps.logGenMs ?? LOG_GEN_MS));
    for (const g of this.logGens()) {
      if (g < from) continue;
      const r = this.b.exec(`SELECT commit_ts FROM __log_g${g} WHERE commit_ts > ? AND txn = ? LIMIT 1`, T, txn)[0];
      if (r) return r.commit_ts as Ts;
    }
    return null;
  }

  /**
   * 前からあった記録による、確定の答え。欠陥のスイッチ recordedMoveAbortFinal は、範囲の移動で中止した記録にも、やり直せない中止
   * (`aborted`) を答える (2026-11-24 までの形)。
   */
  private knownAnswer(o: NonNullable<ReturnType<ShardKernel["outcomeOf"]>>): CommitRes {
    if (o.status === "committed") return { ok: true, c: o.c };
    if (o.retry && this.faults.recordedMoveAbortFinal) return { ok: false, reason: "aborted", recorded: "final", known: true };
    return { ok: false, reason: o.reason ?? "aborted", recorded: o.retry ? "retry" : "final", known: true };
  }

  /** 鍵 txn の中止を記録する。もう行があれば変えない。残った行のとおりに、確定の答えを作る (記録と答えを、いつも同じにする)。 */
  private recordAbort(txn: string, reason: string): CommitRes {
    const retry = isRetryableCommitRefusal(reason);
    this.b.exec(`INSERT OR IGNORE INTO __txn(txn, status, done, at, reason, retry) VALUES (?, 'aborted', 1, ?, ?, ?)`, txn, this.deps.clock.now(), reason, retry ? 1 : 0);
    const kept = this.outcomeOf(txn, null);
    if (kept?.status === "committed") return { ok: true, c: kept.c };
    if (!kept || kept.reason === null) return { ok: false, reason: "aborted", recorded: "final" };
    return { ok: false, reason: kept.reason, recorded: kept.retry ? "retry" : "final" };
  }



  // ---- 保守 ----

  /** alarm の本体。phase 2 の再駆動と、取り残された intent の掃除を行う。 */
  /**
   * 未完了の仕事が残っていれば true を返す。呼び出し側 (DO の alarm) は true なら次の alarm を予約する。
   * 参加者の intent は、anchor が再起動で決着を送り損ねると読み手が来るまで残る。残った intent は変更ログの GC を止めるので、
   * 読み手を待たずにここで決着させる。
   */
  /** 直近の redrive で失敗した処理の理由。運用の診断に使う。 */
  lastRedriveErrors: string[] = [];


  // ---- 手続き ----
  //
  // ここから下は、待ちを含む要求の処理である。どれも同期の 1 歩 (xxxStep) で、殻 (core.ts の walk) が、終わるまで繰り返し呼ぶ。
  // 1 歩は、frame を見て、済んでいない最初のことをする。待つ必要があれば、待ち (Effect) を返す。待ちの後は、同じ 1 歩が
  // 先頭から呼ばれるので、待ちの前に読んだ状態は、frame に書いたもの以外、残らない。

  /** 核の別の手続きを走らせる待ち。 */
  private call<N extends keyof Sig>(program: N, frame: Sig[N][0]): Effect {
    return { kind: "call", program, frame };
  }
  private peer<M extends keyof ShardApi>(to: string, method: M, req: Parameters<ShardApi[M]>[0]): PeerCall {
    return { to, method, req };
  }

  // ---- 手続き: 表定義 ----

  /**
   * 要求の入口の確かめ (docs/design-catalog-epoch.md の「要求ごとの確かめ」と「表ごとの epoch」、M21 の gate、M24)。
   *   遷移の仕事: f.atLeast があれば、その epoch まで列を適用する (prepare は、どのものの epoch も進めないので、別に運ぶ)。
   *   表定義: 要求が頼るもの (f.deps) ごとに、要求の epoch を自分の epoch と比べる。要求のほうが古いものが 1 つでもあれば断る。新しい
   *     ものがあれば、Meta の列をその epoch まで適用してから、もう一度比べる。運ばれなかった表の DDL は、要求を古くしない。
   *   適用中: 記録の適用が、その記録の変える表の intent の決着を待っている間、その表に頼る新しい文は、適用が終わるまで待つ。断らない
   *     (失敗する DDL が、触った表の取引を断らないように。M24 の m24_red_apply_touched)。ほかの表の文は通す (m24_red_apply_all)。
   *   書き込み禁止: 書く表が、自分のスナップショットで書き込み禁止で、要求の epoch (f.epoch) が自分の epoch より新しければ、列を適用して
   *     から進む。commit だけが epoch を進める形では、abort の後に、要求が頼るものの epoch は進まない。禁止を解く記録を適用させるのは、
   *     遷移が閉じたと知った Worker の、この要求である。
   *   所有: f.epoch と f.rows があれば、表定義を確かめた後で見る。要求の epoch が自分の epoch より新しく、要求の行が自分の
   *     スナップショットでは自分のものでないときだけ、範囲の記録を適用する (catchUpStep)。要求の epoch が古いことでは断らない。
   *     範囲表だけが進んだ epoch は、動いていない行の要求を古くしない (M21 の pinnedSurvives、m21_red_strict_epoch)。
   *     断るかどうかは、同期区間の入口 (enter の assertOwned) が、自分のスナップショットと移動の記録で決める。
   */
  private schemaStep(f: SchemaFrame): Step<void, SchemaFrame> {
    if (!f.reached && f.atLeast !== undefined && f.atLeast > this.applied) {
      f.reached = true;
      return wait(this.call("reach", { epoch: f.atLeast, catchUp: false }));
    }
    // 遷移の仕事の要求 (atLeast は prepare の epoch) は、その prepare を適用したシャードの行を見なければならない。適用が、行ロックを待って
    // 止まっているなら (pending)、答えない。進める側は、全シャードの prepared の ok の後で送るので、起きるのは、順序が破れたときだけである。
    if (f.atLeast !== undefined && f.atLeast > this.applied && this.pending !== null) {
      throw new ConflictError(`the schema change of epoch ${this.pending.epoch} (${this.pending.by}) is waiting for transactions that hold row locks on shard ${this.id}`);
    }
    // 古い表定義の要求を通すと、新しいグローバル index の更新が漏れる。経路と同じく取り直させる。
    const older = f.deps.find((d) => d.epoch < this.epochOf(d));
    if (older) throw this.staleSchema(older);
    const newer = f.deps.filter((d) => d.epoch > this.epochOf(d));
    if (newer.length > 0) {
      // Meta にある記録は全部適用するので、適用の後で、要求のほうが古くなっていることがある。もう一度、先頭から比べる。
      // 2 度適用しても届かない epoch は、Meta の列にない。
      f.ahead = (f.ahead ?? 0) + 1;
      if (f.ahead > 2) throw new SqlError(`schema epoch ${newer[0]!.epoch} of ${newer[0]!.name} is not recorded yet (shard ${this.id} has applied the epoch log up to ${this.applied})`);
      return wait(this.call("reach", { epoch: Math.max(...newer.map((d) => d.epoch)), catchUp: false }));
    }
    // 欠陥のスイッチ applyRefusesAll (段 3 の形): 適用が進んでいる間は、どの表の、どの要求も断る。
    if (this.faults.applyRefusesAll && this.schemaChanging) throw new NotOwner(`stale schema: a schema change is being applied on shard ${this.id}`);
    if (f.statement && this.applying !== null) {
      const touched = this.applying;
      const hit = touched === "all" || f.deps.some((d) => touched.has(d.name));
      // 欠陥のスイッチ applyRefusesTouched: 変わるものに頼る文を、待たせずに断る。
      if (hit && this.faults.applyRefusesTouched) throw new NotOwner(`stale schema: a schema change is being applied on shard ${this.id}`);
      if (hit) {
        f.waited = (f.waited ?? 0) + 1;
        // 適用は、決着の待ちの期限 (SCHEMA_WAIT_MS) で終わる。待ち続けることはない。
        if (f.waited > 50) throw new ConflictError(`a schema change is being applied on shard ${this.id}`);
        return wait({ kind: "schemaChangeOver" });
      }
    }
    if (!f.unfenced && f.epoch !== undefined && f.epoch > this.applied && this.snap.opens.length > 0
      && f.deps.some((d) => d.write && this.snap.opens.some((o) => o.fence.some((t) => objectKey(t) === d.name)))) {
      f.unfenced = true;
      return wait(this.call("reach", { epoch: f.epoch, catchUp: false }));
    }
    // 適用が、行ロックを待って止めている prepare (pending) は、もう閉じているかもしれない。prepare の次の記録は、その遷移の commit か
    // abort である (Meta は、遷移を 1 つしか開かない) ので、要求の epoch が、その prepare より新しければ、閉じている。列を適用して、
    // 待ちを解く (やり直しの prepare が続いていれば、そちらを待ち始める)。要求の epoch が、その prepare と同じなら (取り消させた取引の
    // 送り直しは、やり直しの prepare の epoch を運ぶ)、適用しない。
    if (!f.unfenced && f.epoch !== undefined && this.pending !== null && f.epoch > this.pending.epoch && f.deps.some((d) => this.pending!.tables.has(d.name))) {
      f.unfenced = true;
      return wait(this.call("reach", { epoch: f.epoch, catchUp: false }));
    }
    if (!f.caught && f.epoch !== undefined && f.rows && f.epoch > this.applied && !this.ownsRows(f.rows)) {
      f.caught = true;
      return wait(this.call("catchUp", { epoch: f.epoch }));
    }
    return done(undefined);
  }

  /**
   * 少なくとも epoch まで、Meta の列の全部 (表定義の記録も) を適用する。先まで進んでもよい。
   * 要求の入口 (schemaStep)、prepare の適用の答え (preparedStep)、増設の手順 (行の受け取り) が使う。
   */
  private reachStep(f: ReachFrame): Step<void, ReachFrame> {
    if (f.before !== undefined) {
      // 適用が、行ロックを待つ prepare の手前で終わった (pending)。その手前までは適用してある。それより先へは、ロックが空くまで進めない。
      // 待つかどうかは、呼び出し側が決める (prepare を適用させたい preparedStep は待つ。文の要求は、待たずに進む)。
      if (f.epoch > this.applied && this.pending !== null && this.pending.epoch === this.applied + 1) return done(undefined);
      if (this.applied === f.before) throw new SqlError(`epoch ${f.epoch} is not recorded yet (shard ${this.id} has applied the epoch log up to ${f.before})`);
      f.before = undefined;
    }
    if (f.epoch <= this.applied) return done(undefined);
    // 追いつくための適用は、移動の途中でも通る。進行中の通常の適用 (移動の途中は断られる) には合流しない。
    if (f.catchUp && this.schemaChanging) return wait({ kind: "schemaChangeOver" });
    f.before = this.applied;
    return wait({ kind: "schemaChange", catchUp: f.catchUp });
  }

  /**
   * Meta の列の続きを取り、順に 1 つずつ写しに足す (docs/design-catalog-epoch.md の「列の適用」と「表ごとの epoch」の「シャード」)。
   * 表定義の記録は、その記録が変える表 (fence の表、文が作る、変える、消す表、index の表) の intent を決着させてから適用する。intent の
   * 行イメージは DDL より前の表の形なので、表や列が消えた後では適用できない。確定済みの取引がそうなると、再駆動が永久に失敗する。
   * ほかの表の intent は待たない。決着を待つ間、その表に頼る新しい文は入口で待つ (schemaStep) ので、待つ intent は増え続けない。
   * prepare の後は fence の表に新しい intent ができないので、commit の文は、決着していない書き込みのない表に掛かる。
   * 記録ごとの手は次のとおりで、どれも記録を写しに足すのと同じ 1 つの同期の取引で行う。
   *   prepare  staging の表 (index の表) を作る。以後、fence の表への書き込みを断る (assertUnlocked)。利用者の表には触らない。
   *   commit   prepare の ddl の文を実行する。at があれば時計を進め、読みの epoch が進む表の床を置く (tableFloors)。
   *   abort    staging の表を名前で消す。禁止が解ける。
   *   範囲の記録 (genesis、move-start、move-end)  文を持たない (catchUpStep も、これだけを適用する)。move-start は、親と子の移動の
   *            記録を書く (moveRows)。
   * commit の文が通らなければ (試しに通った文が、同じ行に対して通らない。保存の障害のほかには起きないはずである)、取り消しはせず、
   * このシャードは止まる (schemaStuck。health が報告する)。
   */
  private applyStep(f: ApplyFrame): Step<void, ApplyFrame> {
    this.applying = null;
    if (!f.checked) {
      // 範囲の移動の途中は適用しない。親と子の版がずれると、運ぶ行と intent の形が受け取る側の表と合わなくなる。
      // 親は intent を決着させないと DDL を適用できず、その決着は子へ転送され、子はその行を受け取れない、という行き詰まりになる。
      // 子が親の版へ追いつく場合 (catchUp) だけは通す。届く行がその版の形だからである。
      if (!f.catchUp && this.moving()) throw new ConflictError(`schema change is waiting for a shard split on ${this.id} to finish`);
      f.checked = true;
    }
    if (!f.got) return wait({ kind: "meta", method: "epochsSince", args: [this.applied] }, "got");
    // 待ちは実時間のタイマーなので、期限も実時間で測る。
    f.deadline ??= this.rt.now() + SCHEMA_WAIT_MS;
    // 範囲の記録の後は、畳み直しを後回しにする。表定義の記録の文は、直前までを畳んだスナップショットから決めるので、その前に畳む。
    let stale = false;
    const forks: Fork[] = [];
    for (const x of f.got) {
      if (x.epoch <= this.applied) continue;
      if (x.epoch !== this.applied + 1) throw new SqlError(`shard ${this.id} has applied the epoch log up to ${this.applied}, but the next record is epoch ${x.epoch}`);
      const rec = x.rec;
      // 先頭の確かめと同じ。同じ続きの中で move-start を適用して、移動の途中になることがある (Meta は、移動が開いている間に表定義の
      // 記録を足さないので、起きるのは Meta の条件が破れたときだけである。M21 の movingNow)。適用した分は残し、続きは移動の後にする。
      // 移動を進め始める仕事は捨てるが、子は alarm を予約している (moveStarted)。
      if (isDdlRecord(rec) && !f.catchUp && this.moving()) {
        if (stale) this.resnap();
        throw new ConflictError(`schema change is waiting for a shard split on ${this.id} to finish`);
      }
      if (stale && isDdlRecord(rec)) {
        this.resnap();
        stale = false;
      }
      // 表の prepare は、その表 (fence) に行ロックがある間は適用しない (M24 の WAIT_LOCKS)。行を書いた取引がロックを持つ間、その表の DDL の
      // ほうが待つ。SQLite で、書いた取引が書き込みのロックを持つ間、ほかの接続の DDL が busy_timeout まで待つのと同じである。
      // 適用は、ここで終わる (その手前までは適用した)。待ち始めたことを覚え (pending)、その表の新しい行ロックを、ロックを持たない取引に
      // 与えず、その取引の書き込みも受けなくなる (tableGate)。待つのは、prepare を適用させたい者 (preparedStep) である。ほかの要求は通す (ロックを持つ取引の、その後の
      // 文と COMMIT を待たせない)。取ってきた続きで、もう閉じている prepare は、待たない (遅れたシャードが prepare と abort を続けて
      // 適用するときに、ロックの持ち主が追いつきを止めないように)。
      if (rec.kind === "prepare" && !this.faults.prepareIgnoresLocks && !f.got.some((y) => (y.rec.kind === "abort" || y.rec.kind === "commit") && y.rec.of === x.epoch)) {
        if (this.lockedTable(rec.fence) !== null) {
          if (stale) this.resnap();
          this.pending = { epoch: x.epoch, tables: new Set(rec.fence.map(objectKey)), by: describeOpen(rec), waitUntil: rec.waitUntil };
          return done(undefined, forks.length > 0 ? forks : undefined);
        }
      }
      // この記録が変える表の intent を、先に決着させる。決着を待つ間は、その表に頼る新しい文を入口で待たせる (applying)。
      // 待ちの後は、この 1 歩を先頭から呼び直し、intent がなくなったことを確かめた同じ 1 歩の中で、記録を適用する。
      const touched = this.faults.ddlIgnoresIntents ? null : this.touchedBy(x, f.got);
      if (touched !== null && this.intentsOn(touched)) {
        if (stale) this.resnap();
        if (this.rt.now() > f.deadline) throw new ConflictError("schema change is waiting for transactions on this shard to finish");
        this.applying = touched;
        const settle = this.call("settleAll", touched === "all" ? {} : { tables: [...touched] });
        return forks.length > 0 ? { done: false, wait: settle, forks } : wait(settle);
      }
      const statements = this.statementsOf(rec);
      // 欠陥のスイッチ floorOnRetained のために、commit の前に、残した行イメージを持つ表を覚える (イメージは、この取引で形を変える)。
      const retained = this.faults.floorOnRetained && rec.kind === "commit" ? this.retainedTables() : null;
      try {
        this.b.tx(() => {
          for (const stmt of statements) this.b.exec(stmt);
          // 不変条件 E の RESHAPE。残した行イメージにも、本体の表と同じ書き込みで、表定義の変更を当てる。
          if (rec.kind === "commit") this.reshapeRetained(this.openOf(rec.of).ddl);
          this.moveRows(x);
          this.store(x);
        });
      } catch (err) {
        if (stale) this.resnap();
        if (rec.kind !== "commit") throw err;
        this.schemaStuck = { epoch: x.epoch, message: (err as Error).message };
        throw new SqlError(`schema change of epoch ${x.epoch} cannot be applied on shard ${this.id}: ${(err as Error).message}`);
      }
      this.log.push(x);
      // 待っていた prepare を適用した (ロックが空いたか、取ってきた続きで、もう閉じていた)。
      if (this.pending !== null && this.pending.epoch <= x.epoch) this.pending = null;
      forks.push(...this.moveStarted(x));
      stale = !isDdlRecord(rec);
      if (!stale) this.resnap();
      if (rec.kind !== "commit") continue;
      this.schemaStuck = null;
      // index を公開する commit は、時刻を運ぶ。index を使わずに確定した書き込みは、どのシャードのものも、この時刻以下である。
      // ここから先、このシャードで読む文は index を使う。その文が、時刻の順で、それらの書き込みの後ろに来るようにする。
      if (rec.at !== undefined && !this.faults.publishWithoutClock) this.observe(rec.at);
      // 変更ログの行イメージは DDL より前の形なので、それより古い T には、形の変わった表の行を読み戻せない。読みの epoch が進む表に床を置く。
      // 床は、変更ログにある、その表の確定の時刻の最大である (lastLogged)。それ以上の T の読みが戻す行イメージは、この commit の後の
      // 形のものだけなので、断らなくてよい (M23j の m23j_exact_*)。その表の確定が変更ログになければ、床を置かない。
      // index を作るか消すだけの DDL (書き込みの epoch だけが進む) は、行の形を変えないので、床を置かない。
      // 欠陥のスイッチ globalDdlFloor は、どの commit でも全部の表の床を、ddlFloorAtApply は、形の変わった表の床を、適用した時刻に置く。
      // noFloorOnChange は、床を置かない。
      const changed = this.faults.globalDdlFloor ? [ALL_OBJECTS] : this.faults.noFloorOnChange ? []
        : Object.entries(this.snap.objects).filter(([k, o]) => k !== ALL_OBJECTS && o.read === x.epoch).map(([k]) => k);
      if (changed.length > 0) {
        let floor = this.faults.globalDdlFloor || this.faults.ddlFloorAtApply ? this.issue() : this.lastLogged(new Set(changed));
        // 残した行イメージ (渡した行と残した版) は、上の取引で、表定義の変更を受けた (reshapeRetained)。だから、イメージを持つシャードも、
        // 床は変更ログの床だけである (M23j2 の m23j2_exact_*)。床は、行を T まで戻すシャードが見る (assertFloor)。
        // 欠陥のスイッチ floorOnRetained は、不変条件 E を入れる前の守りのとおり、その表のイメージを持っていたシャードの床を、適用した
        // 時刻に置く (M23j2 の m23j2_mixed_*。答えは誤らないが、イメージを使わない読みも断る)。
        if (retained && changed.some((k) => retained.has(k))) floor = Math.max(floor, this.hlc.value);
        if (floor > 0) {
          for (const k of changed) this.tableFloors.set(k, Math.max(this.tableFloors.get(k) ?? 0, floor));
          this.metaSet("ddl_floors", JSON.stringify([...this.tableFloors]));
        }
      }
    }
    if (stale) this.resnap();
    return done(undefined, forks.length > 0 ? forks : undefined);
  }

  /** 適用が、intent の決着を待ったまま終わったとき (期限、失敗) の後始末。入口で待つ文を、通す。 */
  private applyExit(_f: ApplyFrame): Fork[] {
    this.applying = null;
    return [];
  }

  /**
   * 記録 x を適用する前に、intent を決着させる表 (小文字の名前)。決着の要らない記録なら null。
   *   prepare  fence の表と、その DDL が確定で変えるもの、作る内部の表。取ってきた続き (got) で、もう abort で閉じている prepare は、
   *            禁止を掛けた途端に解くだけなので、何も待たない。
   *   commit   閉じる prepare と同じもの。fence の表には、prepare の適用の後、新しい intent ができていない。
   * 欠陥のスイッチ applyRefusesAll (段 3 の形) は、どの表定義の記録の前にも、全部の表の intent を決着させる。
   */
  private touchedBy(x: Logged, got: readonly Logged[]): Set<string> | "all" | null {
    const rec = x.rec;
    if (!isDdlRecord(rec)) return null;
    if (this.faults.applyRefusesAll) return "all";
    const names = (o: Pick<OpenDdl, "fence" | "ddl" | "staging">) => new Set(
      [...o.fence, ...(o.ddl.changes?.read ?? []), ...(o.ddl.changes?.write ?? []), ...(o.staging?.defs ?? []).map((d) => d.name)].map(objectKey),
    );
    if (rec.kind === "prepare") return got.some((y) => y.rec.kind === "abort" && y.rec.of === x.epoch) ? null : names(rec);
    if (rec.kind === "commit") return names(this.openOf(rec.of));
    return null;
  }

  /** 表 tables (小文字の名前。"all" なら全部) に、決着していない intent があるか。 */
  private intentsOn(tables: Set<string> | "all"): boolean {
    if (tables === "all") return (this.b.exec(`SELECT count(*) n FROM __intents`)[0]!.n as number) > 0;
    return this.b.exec(`SELECT DISTINCT tbl FROM __intents`).some((r) => tables.has(objectKey(r.tbl as string)));
  }

  /** 記録を写しに足すときに、同じ取引で実行する文。いまのスナップショット (記録の直前まで畳んだもの) から決める。 */
  private statementsOf(rec: Logged["rec"]): string[] {
    switch (rec.kind) {
      case "prepare":
        return rec.staging?.sql ?? [];
      case "commit":
        return this.openOf(rec.of).ddl.sql;
      case "abort":
        return (this.openOf(rec.of).staging?.defs ?? []).map((d) => `DROP TABLE IF EXISTS ${q(d.name)}`);
      default:
        return [];
    }
  }
  private openOf(epoch: number): OpenDdl {
    const o = this.snap.opens.find((x) => x.epoch === epoch);
    if (!o) throw new SqlError(`shard ${this.id}: epoch ${epoch} is not an open schema change in the epoch log it applied`);
    return o;
  }

  /**
   * 移動の記録 (move-start) を写しに足すときに、同じ取引で書く移動の記録 (docs/design-catalog-epoch.md の「列の適用」、段 4)。
   * 親 (from) は __fenced に、子 (to) は __incoming に、移動の epoch の行を足す。親にとって、これが fence である。以後、スナップショットの
   * 範囲表が区間を子に渡すので、親はその区間の書き込みと prepare を断る。子は、これで受け取り始める。intent は決着させない (行と一緒に運ぶ)。
   */
  private moveRows(x: Logged): void {
    const rec = x.rec;
    if (rec.kind !== "move-start") return;
    if (rec.from === this.id) this.b.exec(`INSERT INTO __fenced(lo, hi, "to", epoch) VALUES (?, ?, ?, ?)`, rec.start, rec.end, rec.to, x.epoch);
    // 受け取りを始めた時刻 (since) を残す。受け持った期間の始まりである。これより前に適用した確定の at (適用したときの時計。logInsert) は、
    // どれも since より小さくなければならない。いまの時計の時刻で確定を適用していれば、時刻を 1 つ発行して、それより大きくする。
    // 適用していなければ、時計を進めない (確定を 1 つも適用していない新しいシャードは、受け取りを始めても、時計が変わらない)。
    if (rec.to === this.id) {
      const since = this.lastAt > 0 && this.lastAt >= this.hlc.value ? this.issue() : this.hlc.value;
      this.b.exec(`INSERT INTO __incoming(lo, hi, from_id, epoch, since) VALUES (?, ?, ?, ?, ?)`, rec.start, rec.end, rec.from, x.epoch, since);
    }
  }

  /**
   * moveRows を書いた取引の後で、メモリの記録を足す。子なら、自分で移動を進め始める (決めたこと 4)。応答の後の仕事ですぐに始め、
   * DO が落ちて仕事が消えても続くように、alarm も予約する。返す fork を、手続きの 1 歩の結果に付ける。
   * 範囲が前の持ち主へ戻るときも、その範囲のグループの「渡した」印は、ここでは外れない。グループが届くか、受け取り終えたときに外れる
   * (remark)。欠陥のスイッチ unmarkOnReturn は、段 4 のコードのとおり、受け取り始めただけの範囲でも外すので、ここで印を作り直す。
   */
  private moveStarted(x: Logged): Fork[] {
    const rec = x.rec;
    if (rec.kind !== "move-start") return [];
    const range = { start: rec.start, end: rec.end };
    if (rec.from === this.id) this.fenced.push({ ...range, to: rec.to, done: 0, epoch: x.epoch });
    if (rec.to !== this.id) return [];
    this.incoming.push({ ...range, from_id: rec.from, epoch: x.epoch });
    this.loadReceives();
    if (this.faults.unmarkOnReturn) this.remark([...this.moved.keys()].filter((g) => overlaps(blockOf(g), range)));
    this.deps.scheduleRedrive?.("move");
    return [{ kind: "background", effect: { kind: "move", epoch: x.epoch } }];
  }

  /**
   * 表定義の遷移の prepare を適用したかを答える (ShardApi.prepared)。epoch まで列を適用し (intent を決着させ、fence の表への
   * 書き込みを止める)、その遷移が自分のスナップショットで開いていれば ok を返す。mode が trial なら、書き込みを止めた表に文を試して
   * 巻き戻し、SQLite が通したかを返す。表は止まっているので、試した結果は commit を適用するまで変わらない。
   * 遷移がもう開いていなければ (先に abort を適用した)、ok: false を返す。
   */
  private preparedStep(f: PreparedFrame): Step<{ ok: boolean; reason?: string }, PreparedFrame> {
    const { epoch, early } = f.req;
    if (early) {
      // 欠陥のスイッチ checkBeforePrepare (Worker の側): 列を適用せずに、記録だけを読んで、いまの表で試す。表は止まっていない。
      if (!f.got) return wait({ kind: "meta", method: "epochsSince", args: [epoch - 1] }, "got");
      const rec = f.got.find((x) => x.epoch === epoch)?.rec;
      if (rec?.kind !== "prepare") return done({ ok: false, reason: `epoch ${epoch} is not a schema change` });
      return done(rec.mode === "trial" ? this.trial(rec.ddl) : { ok: true });
    }
    if (!f.reached) {
      f.reached = true;
      return wait(this.call("reach", { epoch, catchUp: false }));
    }
    // 適用が、この prepare の手前で、fence の表の行ロックを待って止まっている。ロックが空くのを、prepare の記録が運ぶ DDL の待ちの期限
    // (waitUntil) まで待つ。過ぎれば断る (進める側の DDL が SQLITE_BUSY で失敗する)。待つ間、ロックが空いたかを LOCK_POLL_MS ごとに見直し、
    // 空いていれば、適用をやり直す。その遷移が、待っている間に閉じることがある (ロックを持つ取引が取り消させる、進める側が止まって
    // 期限が切れる) ので、空いていなくても、ときどき列の続きを取り直して、適用をやり直す。
    const p = this.pending;
    if (p !== null && p.epoch === epoch) {
      const now = this.rt.now();
      const held = this.lockedTable([...p.tables]);
      if (held !== null && (p.waitUntil === undefined || now >= p.waitUntil)) {
        throw new ConflictError(`a transaction holds row locks on table ${held}, and the schema change (${p.by}) of epoch ${epoch} did not get the table within its wait`);
      }
      const w = (f.lockWait ??= { refetchAt: now + LOCK_REFETCH_MS, every: LOCK_REFETCH_MS });
      if (held === null || now >= w.refetchAt) {
        if (now >= w.refetchAt) {
          w.every = Math.min(LOCK_REFETCH_MAX_MS, w.every * 2);
          w.refetchAt = now + w.every;
        }
        return wait(this.call("reach", { epoch, catchUp: false }));
      }
      return wait({ kind: "sleep", ms: Math.max(1, Math.min(LOCK_POLL_MS, p.waitUntil! - now)) });
    }
    const open = this.snap.opens.find((o) => o.epoch === epoch);
    if (!open) return done({ ok: false, reason: `stale epoch: the schema change of epoch ${epoch} is no longer open on shard ${this.id}` });
    return done(open.mode === "trial" ? this.trial(open.ddl) : { ok: true });
  }

  /** 表定義の変更の文を、巻き戻す取引の中で実行し、SQLite が通したかを返す (mode trial)。 */
  private trial(d: Pick<ParsedDdl, "sql">): { ok: boolean; reason?: string } {
    try {
      this.rollback(() => {
        for (const stmt of d.sql) this.b.exec(stmt);
      });
      return { ok: true };
    } catch (e) {
      return { ok: false, reason: (e as Error)?.message ?? String(e) };
    }
  }

  /**
   * 範囲の記録だけを適用する。要求の epoch が自分より新しく、要求の行が自分のスナップショットで自分のものでないときに、入口
   * (schemaStep) が呼ぶ。子は、範囲表の切り替え (move-start) を適用するまで、自分が宛先だと知らない。
   * 表定義の記録の手前で止まる。表定義の記録は、intent を決着させてから適用するもので (applyStep)、要求の表定義の epoch が
   * 自分より新しいときに、入口がそちらへ回す。続きを取っている間に、別の要求がもう適用していれば、その分は飛ばす。
   */
  private catchUpStep(f: CatchUpFrame): Step<void, CatchUpFrame> {
    if (f.epoch <= this.applied) return done(undefined);
    if (!f.got) return wait({ kind: "meta", method: "epochsSince", args: [this.applied] }, "got");
    let stored = false;
    const forks: Fork[] = [];
    for (const x of f.got) {
      if (x.epoch <= this.applied) continue;
      if (x.epoch !== this.applied + 1 || isDdlRecord(x.rec)) break;
      this.b.tx(() => {
        this.moveRows(x);
        this.store(x);
      });
      this.log.push(x);
      forks.push(...this.moveStarted(x));
      stored = true;
    }
    if (stored) this.resnap();
    return done(undefined, forks.length > 0 ? forks : undefined);
  }

  /**
   * 少なくとも epoch まで、Meta の列を適用する。子からの移動の要求 (listGroups、pull、finishMove) を受けた親と、子が移動を進める手順が
   * 使う (M21 の PULL_AT_EPOCH)。先に範囲の記録だけを適用し (catchUp。intent を決着させない)、手前に表定義の記録があれば、列の全部を
   * 適用する (applyStep。intent を決着させる)。移動が開いている間、Meta は表定義の記録を足さないので、表定義の記録が手前にあるのは、
   * move-start より前に確定した DDL を、まだ適用していないときだけである。親は、その DDL を適用してから行を渡す。渡す行の形が、子の表と
   * 同じになる (m21_red_pull_unfenced の pullOldShapeTest)。全部の適用は、進行中の適用に合流することがあるので、何度か試す。
   */
  private toEpochStep(f: EpochFrame): Step<void, EpochFrame> {
    if (f.epoch <= this.applied) return done(undefined);
    if (!f.caught) {
      f.caught = true;
      return wait(this.call("catchUp", { epoch: f.epoch }));
    }
    if (f.epoch <= this.applied) return done(undefined);
    // 全部の適用は、epoch を越えた先の表定義の記録で断られることがある (移動の途中になった後の記録。Meta の条件が破れたときだけ
    // 起きる)。epoch まで適用できていれば、それでよいので、断られたことを結果として受け取る。
    if (f.out && !f.out.ok && f.full! >= 3) throw f.out.error;
    f.full = (f.full ?? 0) + 1;
    if (f.full <= 3) return attempt({ kind: "schemaChange", catchUp: false }, "out");
    throw new SqlError(`epoch ${f.epoch} is not recorded yet (shard ${this.id} has applied the epoch log up to ${this.applied})`);
  }

  /**
   * 表 f.tables の intent (なければ、持っている intent の全部) を、anchor に尋ねて決着させる。進行中の取引は終わるまで待つ。
   * 待っている間、その表に頼る新しい文は、入口で待つ (schemaStep) ので、intent は増え続けない。確定の途中の取引の prepare は通るので、
   * その intent も、ここで決着を待つ。
   */
  private settleAllStep(f: SettleAllFrame): Step<void, SettleAllFrame> {
    // 待ちは実時間のタイマーなので、期限も実時間で測る。
    f.deadline ??= this.rt.now() + SCHEMA_WAIT_MS;
    const tables = f.tables ? new Set(f.tables) : null;
    const pendingNow = (): Intent[] => {
      const all = this.b.exec(`SELECT DISTINCT txn, anchor, tbl FROM __intents`) as unknown as Intent[];
      const seen = new Set<string>();
      return all.filter((i) => (tables === null || tables.has(objectKey(i.tbl))) && !seen.has(i.txn) && seen.add(i.txn));
    };
    for (;;) {
      if (!f.batch) {
        const pending = pendingNow();
        if (pending.length === 0) return done(undefined);
        f.batch = pending;
      }
      const i = f.batch[0];
      if (i) {
        if (!f.res) return wait({ kind: "ask", anchor: i.anchor, txn: i.txn, pushTo: 0 }, "res");
        if (!f.finishing) {
          f.finishing = true;
          if (f.res.status === "committed") return wait(this.call("finalize", { req: { txn: i.txn, c: f.res.c } }));
          if (f.res.status === "aborted") return wait(this.call("abort", { req: { txn: i.txn } }));
        }
        f.batch.shift();
        f.res = undefined;
        f.finishing = undefined;
        continue;
      }
      if (!f.slept) {
        if (pendingNow().length === 0) return done(undefined);
        if (this.rt.now() > f.deadline) {
          throw new ConflictError("schema change is waiting for transactions on this shard to finish");
        }
        f.slept = true;
        return wait({ kind: "sleep", ms: 5 });
      }
      f.slept = undefined;
      f.batch = undefined;
    }
  }

  private syncSchemaStep(f: SyncSchemaFrame): Step<{ moving: boolean }, SyncSchemaFrame> {
    if (!f.asked && f.req.atLeast > this.applied) {
      f.asked = true;
      return wait(this.call("toEpoch", { epoch: f.req.atLeast }));
    }
    return done({ moving: this.moving() });
  }

  // ---- 手続き: ライブ移動 ----

  /**
   * 未着のグループを引き取る。引き取りの答えが返った後も、受け取り中の範囲にあって、まだ届いていないグループがあれば、いまの受け取り中の
   * 移動で、もう一度頼む (docs/design-move-messages.md の規則 5。モデル M5d の ASK_AGAIN)。答えは、捨てられていることがある。前の移動の
   * 間に頼んだ引き取りの答えは、その移動を受け取り終えた後に届くと捨てられ、そのとき範囲が戻って、また出ていれば、グループは、いまの
   * 移動ではまだ届いていない。1 回だけ頼んで進むと、文は group not arrived で断られる。断られる理由は移動だけである (計画書の規則 4)。
   *
   * 頼み直す回数は、移動の数で抑えられる。受け取り中の移動の答えは、いつも、グループを届かせるか、受け取り終えさせるからである。
   * 同じ移動で 2 回頼んでも届かないグループは、もう頼まない。殻は、引き取りをグループの名前でまとめるので、1 回目は、前の移動の間に
   * 始まった引き取りに合流していることがある (その答えは捨てられる)。2 回目の引き取りは、その引き取りが終わった後に始まるので、いまの
   * 移動のものである。その答えでも届かなければ、3 回目も同じ答えになる。
   * 欠陥のスイッチ askOnce は、1 回だけ頼んで、届いたかを見ずに進む。
   * 呼び出した要求に期限 (f.until) があれば、引き取りの待ちに期限を付ける。期限が来たら、待ちを終えて Overdue で断る (M23p の CUT = 2。
   * 引き取りそのものは続く。合流したほかの要求と、移動の手続きが待つ)。引き取りの要らない要求は、期限の後でも通す。
   */
  private arriveStep(f: ArriveFrame): Step<void, ArriveFrame> {
    if (this.faults.askOnce && f.asked) return done(undefined);
    const asked = (f.asked ??= new Map());
    const wanted: string[] = [];
    for (const g of f.groups) {
      const range = this.incomingIn(this.areaOf(g));
      if (range === undefined || this.arrivedIn(g, range)) continue;
      const last = asked.get(g);
      const times = last?.epoch === range.epoch ? last.times : 0;
      if (times >= 2) continue;
      asked.set(g, { epoch: range.epoch, times: times + 1 });
      wanted.push(g);
    }
    if (!wanted.length) return done(undefined);
    if (this.overdue(f)) throw new Overdue("waiting for its groups to arrive");
    return wait({ kind: "pull", groups: wanted, ...this.by(f) });
  }

  /**
   * 子から親への移動の要求 (listGroups、pull、finishMove) を受けた親が、答える前に、要求が運ぶ move-start の epoch まで列を適用するか
   * (M21 の PULL_AT_EPOCH)。適用すると fence が付く。欠陥のスイッチ pullWithoutEpoch は、適用せずに (fence の前に) 答える。
   */
  private reachMove(req: { epoch: number }): boolean {
    return !this.faults.pullWithoutEpoch && req.epoch > this.applied;
  }

  /** 範囲のグループを列挙する (ShardApi.listGroups)。親は、移動の epoch まで列を適用してから (fence が付いてから) 答える。 */
  private groupsStep(f: GroupsFrame): Step<{ groups: string[]; cursor: GroupCursor | null }, GroupsFrame> {
    if (!f.reached) {
      f.reached = true;
      if (this.reachMove(f.req)) return wait(this.call("toEpoch", { epoch: f.req.epoch }));
    }
    return done(this.listGroups(f.req));
  }

  /** 範囲を渡し終えた印を付ける (ShardApi.finishMove)。親は、移動の epoch まで列を適用してから答える。 */
  private finishMoveStep(f: FinishMoveFrame): Step<{ m: Ts }, FinishMoveFrame> {
    if (!f.reached) {
      f.reached = true;
      if (this.reachMove(f.req)) return wait(this.call("toEpoch", { epoch: f.req.epoch }));
    }
    return done(this.finishHanding(f.req));
  }

  /**
   * piece を子へ渡す。m を確定してから応答するので、再送しても同じ m になる。
   * 親は ack まで行を保持する。子が受け取る前に落ちても再送で取り戻せるからである。
   *
   * 要求は、区間 [start, end) で fence を名指しする。区間の境目をブロックの中に置くと、同じグループが別々の fence に
   * 入り得るからである。
   * いまは、どの piece もグループの全体である (区間は端から端まで)。1 通に収まらないグループを主キーの順の区間に切るのは、
   * 後の段で足す (docs/design-subslots.md の「piece の pull」)。
   */
  private pullStep(f: PullFrame): Step<PullRes, PullFrame> {
    if (f.out) return done(f.out);
    if (!f.reached) {
      // 移動の epoch まで列を適用してから渡す。適用で fence が付き、以後、この区間の書き込みを断る。適用する前に渡すと、渡した後も古い
      // 範囲表の書き込みを受け、子へ渡した行に届かない (M21 の m21_red_pull_unfenced)。
      f.reached = true;
      if (this.reachMove(f.req)) return wait(this.call("toEpoch", { epoch: f.req.epoch }));
    }
    f.out = this.pullPieces(f.req);
    return wait({ kind: "sync" });
  }

  /**
   * pull に答える。生きた fence の下でだけ、グループを渡す (渡した記録を書く)。渡し終えた移動の pull には、記録も印も変えずに、
   * 「渡し終えた」と、いま発行した時刻を答える。渡し終えた親の範囲には、その移動の行も intent も残っていない (子の drain は、親の
   * グループを列挙し直し、行か intent のあるグループを全部受け取って ack してから、finishMove を頼む)。だから、その後に届いた pull が
   * 名指しするグループは、もう子に届いているか、行も intent もないかである。子は、どちらでも、受け取り終えれば答えられる。
   * 渡し直すと、範囲が戻った後の持ち主の行を、終わった移動の宛先へ渡してしまう (未解決だった問題 58 と、その類)。
   */
  private pullPieces(req: Interval & { want: PieceWant[]; to: string; maxBytes: number; epoch: number }): PullRes {
    const h = this.handing(req);
    if (h === "finished") return { finished: { epoch: req.epoch, m: this.issue() } };
    const out: PiecePayload[] = [];
    let bytes = 0;
    for (const w of req.want) {
      const g = w.g;
      // 続きの位置からの要求は、グループを分けて運ぶようになってから受ける。
      if ("from" in w && w.from !== null) throw new SqlError(`pull of group ${g} from a position: a group is still moved as one piece`);
      const f = h && overlaps(h.fence, blockOf(g)) ? h.fence : undefined;
      if (!h || !f) throw new SqlError(`pull of unfenced group ${g}`);
      // fence の宛先でないシャードには渡さない。渡すと、行が範囲表の指さないシャードへ行く。
      if (f.to !== req.to) throw new NotOwner(f.to);
      const rows = [...this.defs.values()].flatMap((def) =>
        selectGroup(this.b, def, g).map((row) => ({ table: def.name, row })),
      );
      const intents = this.faults.dropIntentsOnMove ? [] : this.b.exec(`SELECT * FROM __intents WHERE sk = ?`, g);
      const size = encode(rows).length + encode(intents).length;
      // 1 グループは 1 回の RPC で運ぶ。RPC の上限 (32 MiB) を超える大きさは運べないので、はっきり断る。
      // 断らないと、運べないまま再試行を続け、原因が見えない。
      if (size > GROUP_MAX_BYTES) {
        throw new SqlError(`group too large to move: shard key ${g} holds ${size} bytes (limit ${GROUP_MAX_BYTES}); this split cannot finish`);
      }
      if (out.length > 0 && bytes + size > req.maxBytes) break;
      bytes += size;
      // この移動で、もう渡したグループなら、同じ m で渡し直す (応答が失われた子の再送)。前の移動で渡した印は、範囲が戻って、グループが
      // 届くか受け取り終えたときに外れている (remark)。範囲を送り出すのは受け取り終えた後だけなので、ここにあるのは、この移動の印である。
      const known = this.moved.get(g);
      const m = known && known.epoch === f.epoch ? known.m : this.handGroup(h, g, intents);
      // 行ロックも運ぶ (不変条件 F)。渡し直しでも、いまの生きているロックを運ぶ。ロックの写しは ack まで残すので、延長と unlock が届いて
      // いれば、写しに当たっている。
      const locks = this.carryLocks(h, g);
      out.push({ g, range: intervalOf(f), after: null, epoch: f.epoch, upTo: null, m, rows, intents, locks, schema: this.schema });
    }
    return { pieces: out };
  }

  /** グループを、渡す側から引き取る。 */
  private fetchStep(f: FetchFrame): Step<void, FetchFrame> {
    if (!f.queue) {
      // pull は、渡す側の fence を範囲で名指しする。受け取り中の範囲ごとにまとめて送る。
      const byRange = new Map<IncomingRange, string[]>();
      for (const g of f.groups) {
        // 頼まれてから、ここへ来るまでに、その範囲を受け取り終えていることがある。そのグループは、もう引き取らない。
        const range = this.incomingIn(this.areaOf(g));
        if (range) byRange.set(range, [...(byRange.get(range) ?? []), g]);
      }
      f.queue = [...byRange].map(([range, rest]) => ({ range, rest }));
    }
    let forks: Fork[] | undefined;
    for (;;) {
      const cur = f.queue[0];
      if (!cur) return done(undefined, forks);
      const from = cur.range.from_id;
      if (f.res) {
        if (!f.taken) return wait(this.call("receive", { res: f.res }), "taken");
        // 受け取った piece (入れたか、もう届いていた) にだけ、待たずに ack を送る。捨てた応答の piece には送らない。
        if (f.taken.length) forks = [{ kind: "detached", effect: { kind: "peer", call: this.peer(from, "ack", { pieces: f.taken }) } }];
        if ("finished" in f.res) {
          // 渡す側は、この移動を渡し終えている。この範囲のグループは、もう引き取るものがない。
          cur.rest = [];
        } else {
          const got = new Set(f.res.pieces.map((p) => p.g));
          cur.rest = cur.rest.filter((g) => !got.has(g));
        }
        f.res = undefined;
        f.taken = undefined;
      }
      if (!cur.rest.length) {
        f.queue.shift();
        continue;
      }
      const pull = this.peer(from, "pull", {
        ...intervalOf(cur.range), want: cur.rest.map((g) => ({ g, from: null })), to: this.id, maxBytes: 1_000_000, epoch: cur.range.epoch,
      });
      return wait({ kind: "peer", call: pull }, "res", forks);
    }
  }

  /**
   * 渡す側の pull の応答を受け取る。受け取った記録を変えるのは、応答の名指しする移動を、いま受け取り中のときだけである (receiving)。
   * 受け取り中でない移動の応答は、捨てる。受け取った piece (入れたか、この移動でもう届いていた) を返す。呼び出し側は、それにだけ ack を送る。
   */
  private receiveStep(f: ReceiveFrame): Step<Piece[], ReceiveFrame> {
    if (f.taken) return done(f.taken);
    if ("finished" in f.res) {
      // 渡す側は、この移動を渡し終えている。行か intent のあるグループは、もう届いている。受け取り中なら、渡す側の時計を受け取って、
      // ここで受け取り終える。答えを待っていた文は、行のないグループを、到着の記録なしで、範囲の床から受け持つ。
      // 欠陥のスイッチ finishedAsRefusal は、この答えを断りとして読み飛ばす (取り下げた直し 89d99c8。M5d の m5d_red_finished_refusal)。
      // 子は受け取り中のままで、行のないグループを待っていた文は group not arrived で断られる。
      const r = this.faults.finishedAsRefusal ? null : this.receiving(f.res.finished.epoch);
      if (r) this.markReceived(r, f.res.finished.m);
      f.taken = [];
      return done(f.taken);
    }
    const payload = f.res.pieces;
    if (!f.reached) {
      // グループの一部だけの piece は、まだ受け取れない。受け取ると、一部しか届いていないグループを「到着した」と記録してしまう。
      const part = payload.find((p) => p.after !== null || p.upTo !== null);
      if (part) throw new SqlError(`received a part of group ${part.g}: a group is still moved as one piece`);
      // 親の表定義の版まで追いついてから受け取る。子は増設の途中で生まれるので、DDL の「全シャードへの適用」から
      // 漏れることがある。古い版のままだと、届いた行と表の形が合わず、新しい index を保守しない古い計画の書き込みも通る。
      const schema = Math.max(0, ...payload.map((p) => p.schema));
      f.reached = true;
      if (!this.faults.childKeepsOldSchema) return wait(this.call("reach", { epoch: schema, catchUp: true }));
    }
    // 入口は、待ちの後で通る。待っている間に、その移動を受け取り終えていることがある。piece は、運んだ移動の epoch を運ぶ。
    // 1 つの応答の piece は、どれも同じ移動のものだが、移動ごとに入口を通す。
    const byMove = new Map<number, PiecePayload[]>();
    for (const p of payload) byMove.set(p.epoch, [...(byMove.get(p.epoch) ?? []), p]);
    const taken: Piece[] = [];
    for (const [epoch, pieces] of byMove) {
      const r = this.receiving(epoch, true);
      // 受け取り中でない移動の応答は、捨てる。受け取ると、受け取り直した後に消した行が戻り、受け取り終えた移動に到着の記録が付く。
      if (!r) continue;
      this.storePieces(r, pieces);
      taken.push(...pieces.map(pieceOf));
    }
    f.taken = taken;
    return wait({ kind: "sync" }); // 親が行を消すのは到着の確定後である。
  }

  /** 子が、受け取り中の範囲の全グループを引き取る。f.epoch は、受け取っている移動の move-start の epoch である。 */
  private drainStep(f: DrainFrame): Step<{ groups: number; rows: number; bytes: number }, DrainFrame> {
    if (!f.total) {
      const range = this.incoming.find((x) => x.epoch === f.epoch);
      if (!range) return done({ groups: 0, rows: 0, bytes: 0 });
      f.from = range.from_id;
      f.interval = intervalOf(range);
      f.total = { groups: 0, rows: 0, bytes: 0 };
      f.pass = 0;
      f.moved = 0;
    }
    const from = f.from!;
    const interval = f.interval!;
    const total = f.total;
    // 到着済みのグループの piece。いまは、グループの全体の 1 つである。
    const whole = (g: string): Piece => ({ g, range: interval, after: null, epoch: f.epoch });
    const here = (g: string) => this.arrived.get(g)?.epoch === f.epoch;
    // 親のグループを先頭から順に列挙して運ぶ。最後まで行ったら、もう一度先頭から列挙して、取り残しがないことを確かめる。
    // ack 済みのグループは親から消えているので、2 周目は残る側のグループを読むだけである。
    for (;;) {
      if (!f.rest) {
        if (!f.page) return wait({ kind: "peer", call: this.peer(from, "listGroups", { ...interval, limit: 256, cursor: f.cursor, epoch: f.epoch }) }, "page");
        const page = f.page;
        if (!f.ackedArrived) {
          f.cursor = page.cursor;
          f.ackedArrived = true;
          // 受け取り済みで親に ack が届いていないグループは、ack だけを送り直す。
          const arrived = page.groups.filter(here);
          if (arrived.length) return wait({ kind: "peer", call: this.peer(from, "ack", { pieces: arrived.map(whole) }) });
        }
        f.rest = page.groups.filter((g) => !here(g));
        f.moved! += page.groups.length;
      }
      if (f.res) {
        const res = f.res;
        if (!f.taken) return wait(this.call("receive", { res }), "taken");
        const taken = f.taken;
        if (!f.acked) {
          f.acked = true;
          // 受け取った piece にだけ ack を送る。捨てた応答の piece には送らない。
          if (taken.length) return wait({ kind: "peer", call: this.peer(from, "ack", { pieces: taken }) });
        }
        // 渡す側は、この移動を渡し終えている。行か intent のあるグループは、もう届いている。引き取るものは残っていない。
        if ("finished" in res) return done(total);
        const got = new Set(taken.map((p) => p.g));
        for (const p of res.pieces) {
          if (!got.has(p.g)) continue;
          total.groups++;
          total.rows += p.rows.length;
          total.bytes += encode(p.rows).length;
        }
        const answered = new Set(res.pieces.map((p) => p.g));
        f.rest = f.rest.filter((g) => !answered.has(g));
        f.res = undefined;
        f.taken = undefined;
        f.acked = undefined;
      }
      // pull は大きさの上限で途中までしか返さないことがある。残りを取り終えるまで繰り返す。
      if (f.rest.length) {
        const pull = this.peer(from, "pull", { ...interval, want: f.rest.map((g) => ({ g, from: null })), to: this.id, maxBytes: 1_000_000, epoch: f.epoch });
        return wait({ kind: "peer", call: pull }, "res");
      }
      f.rest = undefined;
      f.page = undefined;
      f.ackedArrived = undefined;
      if (f.cursor !== null) continue;
      if (f.moved === 0) return done(total);
      if (f.pass! > 100) throw new SqlError("drain does not converge");
      f.pass!++;
      f.cursor = undefined;
      f.moved = 0;
    }
  }

  /**
   * 子が、移動を終えるまで進める (docs/design-catalog-epoch.md の「移動の遷移」と決めたこと 4)。f.epoch は移動の move-start の epoch で
   * ある。move-start を適用したときに応答の後の仕事として始まり (moveStarted)、alarm (redrive) と、進める側の drain の要求も、同じ手順に
   * 合流する (殻が epoch ごとに 1 つにまとめる)。手は次の順で、どれも、やり直してよい。
   *   1. 移動の epoch まで列を適用する (適用すると受け取り始める)。
   *   2. 全グループを親から引き取る (drainStep)。
   *   3. 親に finishMove を頼み、親の時計を受け取る。
   *   4. 受け取り終えた印を付ける (finishIncoming)。以後、このシャードは移動の途中ではない。
   *   5. Meta に move-end を記録させる。受け取り終えた後でだけ記録させる (M21 の END_AFTER_DRAIN。列からは決まらないので、ここで守る)。
   *      受け取り終える前に記録されると、その後に開いた表定義の遷移を、受け取り中のこのシャードが適用できない (m21_red_end_early)。
   *   6. その記録まで、自分の写しを進める。写しで閉じた移動は、alarm がもう進めない。
   * 受け取り終えた後に呼ばれたら (4 まで済んでいる)、5 から進める。写しでも閉じていれば、何もしない。
   */
  private moveStep(f: MoveFrame): Step<{ groups: number; rows: number; bytes: number }, MoveFrame> {
    if (!f.reached) {
      f.reached = true;
      if (f.epoch > this.applied) return wait(this.call("toEpoch", { epoch: f.epoch }));
    }
    if (f.range === undefined) {
      const rec = this.log.find((x) => x.epoch === f.epoch)?.rec;
      if (rec?.kind !== "move-start" || rec.to !== this.id) throw new SqlError(`epoch ${f.epoch} is not a move to shard ${this.id}`);
      f.range = this.incoming.find((x) => x.epoch === f.epoch) ?? null;
      if (!f.range && !this.snap.moves.some((m) => m.epoch === f.epoch)) return done({ groups: 0, rows: 0, bytes: 0 });
    }
    const range = f.range;
    if (range) {
      // 欠陥のスイッチ endBeforeDrained: 受け取り終える前に、move-end を記録させる。
      if (this.faults.endBeforeDrained && !f.early) return wait({ kind: "meta", method: "endMove", args: [f.epoch] }, "early");
      if (!f.total) return wait(this.call("drain", { epoch: f.epoch }), "total");
      if (!f.m) return wait({ kind: "peer", call: this.peer(range.from_id, "finishMove", { ...intervalOf(range), epoch: f.epoch }) }, "m");
      if (!f.finished) {
        // 親の答えを待っている間に、この移動を受け取り終えていることがある (文の pull への「渡し終えた」の答え)。そのときは、何もしない。
        this.finishIncoming({ epoch: f.epoch, m: f.m.m });
        f.finished = true;
      }
    }
    if (!f.ended) return wait({ kind: "meta", method: "endMove", args: [f.epoch] }, "ended");
    if (!f.caught) {
      f.caught = true;
      return wait(this.call("catchUp", { epoch: f.ended.epoch }));
    }
    return done(f.total ?? { groups: 0, rows: 0, bytes: 0 });
  }

  // ---- 手続き: 行ロックの待ち ----

  /**
   * 欠陥 prepareWaits だけが使う。prepare が、書く行の他の取引のロックが空くのを待つ。prepare の要求に開始時刻はないので、
   * 最も若い待ち手として待ち、wound はしない。期限を過ぎたら待つのをやめ、検証に任せる (ロックが残っていれば abort)。
   */
  private foreignLocksStep(f: ForeignLocksFrame): Step<void, ForeignLocksFrame> {
    f.deadline ??= this.deps.clock.now() + LOCK_WAIT_MS;
    const me: LockOwner = { txn: lockIdOf(f.txn), start: Number.MAX_SAFE_INTEGER };
    for (f.at ??= 0; f.at < f.writes.length; f.at++) {
      const w = f.writes[f.at]!;
      const key = this.lockKey(w.table, w.pk);
      const l = this.liveLock(key);
      if (l && l.txn !== me.txn) {
        if (this.deps.clock.now() >= f.deadline) return done(undefined);
        return wait({ kind: "row", key, me, deadline: f.deadline, quiet: true });
      }
    }
    return done(undefined);
  }

  /**
   * 悲観的な DML。最新の状態 F で実行し、変更行のロックを取る。
   * 先に intent を決着させる。確定済みで未適用の行を読み飛ばすと、T も F も新しいのに見えない commit ができる。
   */
  private lockedStep(f: LockedFrame): Step<ExecRes, LockedFrame> {
    const { req, me } = f;
    f.deadline ??= this.deps.clock.now() + LOCK_WAIT_MS;
    const deadline = f.deadline;
    if (f.since === undefined) {
      // 要求が着いた。取引の lease を、要求の lease で延ばす。延ばすのは、着いたときだけである (行を待った後では延ばさない)。
      f.since = this.deps.clock.now();
      this.arrive(me);
    }
    const since = f.since;
    // 最新の状態を読むので、読む時刻はない。
    const claim: Plan & Rows = { deps: req.deps, spans: req.spans, writes: [], at: null };
    if (f.waiting !== undefined) {
      // 行を待って、起こされた。到着の待ちからやり直す。
      f.woken = f.waiting;
      f.waiting = undefined;
      f.arrived = undefined;
      f.F = undefined;
    }
    if (!f.arrived) {
      f.arrived = true;
      return wait(this.call("arrive", { groups: this.sksOf(req.spans), until: this.untilOf(f, req.left) }));
    }
    // 欠陥 dmlAtT は、F を発行せず、取引の T を F として使う。T は別のシャードの時計から来ることがある。
    const atT = this.faults.dmlAtT && req.T !== undefined;
    if (f.F === undefined) {
      // F はこのシャードが発行する時刻である。取引の T と因果トークンまで時計を進めてから発行するので、F より後の確定は F より大きい
      // (specs/m9_protocol.qnt の m9_red_f_is_t)。
      if (!this.faults.dmlSkipsClock) {
        this.observe(req.minTs);
        this.observe(req.T);
      }
      f.F = atT ? req.T! : this.issue();
      this.assertOwned(claim);
      return wait(this.call("settle", { spans: req.spans, T: f.F }), "applied");
    }
    if (f.applied) {
      if (!atT) f.F = this.issue();
      return wait(this.call("settle", { spans: req.spans, T: f.F }), "applied");
    }
    const F = f.F;
    // ここから先は待たない。行ロックや intent の決着を待っている間に DDL が適用されていたら、この文は古い計画である。
    // 入口で断るのと同じに、ここで断る (待ちの後の確かめ直し)。
    let sec: Section<Check>;
    try {
      sec = this.enter(claim);
    } catch (e) {
      if (!(e instanceof Reask)) throw e;
      // intent の決着を待つ間に、範囲が出て行って、また戻り始めた (入口が、まだ届いていないグループに当たった)。前の持ち主には尋ねていないが、
      // 尋ね直しと同じに、到着の待ちからやり直す (M23p の NA = 1 を、尋ねない入口にも。回数は、同じ REASKS で抑える)。
      this.reask(f);
      f.arrived = undefined;
      f.F = undefined;
      f.applied = undefined;
      return this.lockedStep(f);
    }
    this.count("writes", req.spans);
    // 欠陥のスイッチ perShardLockTtl (2026-11-17 までの形): 文を実行するたびに、このシャードのロックだけを、自分の時計で延ばす。
    if (this.faults.perShardLockTtl) this.arrive(me);
    const overlay = (req.overlay ?? []).map((c) => ({ table: c.table, pk: c.pk, image: c.after }));
    let out: { columns: string[]; values: Value[][]; changes: Change[]; count?: number } | undefined;
    // ロックを与える判断 (tableGate)。文が書いた行は、文の実行 (run) が確かめる。ロックを取る読みの行 (BEGIN IMMEDIATE の主キーの読み、
    // Worker の SQLite で実行した文が書いた行の Txn.lockWritten) も、表への頼り方に依らず、同じ判断を通す。表の prepare を適用しているか、
    // その適用を待っている間は、その表の行ロックを持たない取引に、ロックを与えない。与えると、後から来た取引が DDL を取り消させるか、
    // 待たせる。欠陥のスイッチ lockGateWritesOnly (D1) は、書き込みとして頼る表 (Dep.write) の行だけを確かめる。
    let refused: TableLocked | null = null;
    // 欠陥 lockedReadAtT は、ロック読みを T の snapshot で読む (返す F は変えない)。dmlAtT は、F = T の状態で実行する。
    const readAt = atT ? F : this.faults.lockedReadAtT && !req.write ? req.T : undefined;
    try {
      out = this.rollback(() => {
        if (readAt !== undefined) this.restore(this.deltaAfter(readAt, req.spans));
        if (overlay.length) setBasedRestore(this.b, (t) => this.def(t), overlay);
        return this.run(sec, req);
      });
      const locked = req.lockRows ?? [];
      refused = this.tableGate(this.faults.lockGateWritesOnly ? locked.filter((r) => req.deps.some((d) => d.write === true && d.name === objectKey(r.table))) : locked, me);
    } catch (e) {
      if (e instanceof ReadTooOld || e instanceof ConflictError && !(e instanceof TableLocked) || e instanceof NotOwner || e instanceof ShardLimit) throw e;
      // 文は F の状態を読んだうえで失敗した。読んだ時刻を付けて返し、呼び出し側に範囲を記録させる (ExecRes.error)。
      if (!(e instanceof TableLocked)) return done({ columns: [], values: [], changes: [], error: asSqlError(e).message, F, T: req.T ?? F, hlc: this.hlc.value, epoch: this.epoch });
      refused = e;
    }
    if (refused || !out) {
      // 適用した prepare に止められたなら、断る前に、要求の epoch まで列を適用する。遷移は、もう閉じているかもしれない (Worker は、
      // DDL が終わったと知ってから送り直す)。書き込みとして頼る表の禁止と、もう閉じた prepare の待ち (pending) は、入口 (schemaStep) が
      // 同じことをしている。読みとして頼る表の禁止は、ここで見る。適用の後は、先頭からやり直す (到着の待ち、intent の決着、版の確かめ)。
      if (!f.caughtUp && refused!.epoch !== this.pending?.epoch && req.epoch !== undefined && req.epoch > this.applied) {
        f.caughtUp = true;
        f.arrived = undefined;
        f.F = undefined;
        return wait(this.call("reach", { epoch: req.epoch, catchUp: false }));
      }
      // 取引がその表の行ロックを持つなら、断る前に、書こうとした行のロックを与える (heldAtFence)。
      throw this.heldAtFence(refused!, me, since);
    }
    const rows = [...out.changes, ...(req.lockRows ?? [])] as Pick<Change, "table" | "pk">[];
    const blocked = this.blockedBy(rows, me);
    if (!blocked) {
      for (const c of rows) this.grant(this.lockKey(c.table, c.pk), me, since);
      if (f.woken && this.locks.get(f.woken)?.txn === me.txn) f.woken = null;
      return done({ ...out, changes: out.changes.map((c) => ({ ...c, since: F })), F, T: req.T ?? F, hlc: this.hlc.value, epoch: this.epoch });
    }
    if (f.woken && f.woken !== blocked) this.wakeNext(f.woken);
    f.woken = null;
    if (this.deps.clock.now() >= deadline) throw new ConflictError("lock wait timeout");
    f.waiting = blocked;
    return wait({ kind: "row", key: blocked, me, deadline });
  }

  /** 起こされた行を取らずに去るなら、次の待ち手を起こす。 */
  private lockedExit(f: LockedFrame): Fork[] {
    if (f.woken) this.wakeNext(f.woken);
    return [];
  }

  // ---- 手続き: intent の決着 ----

  /**
   * T 以下で確定し得る intent をすべて決着させる。
   * 無視してよいのは commit 時刻が T を超えると確定した intent だけである。
   */
  private settleStep(f: SettleFrame): Step<Ts, SettleFrame> {
    const pushed = (f.pushed ??= new Set());
    // 取引ごとの、この手続きで決着させた回数。決着させた後も intent が残ることはある (運ばれた行の到着を待つ、など)。
    // その場合は、イベントループへ制御を返して待ってから、もう 1 度問い合わせる。上限を超えて残るなら、ここでは適用できない
    // (不変条件 2 の症状)。
    const tries = (f.tries ??= new Map());
    f.applied ??= 0;
    for (;;) {
      if (!f.batch) {
        const pending = this.overlapping(f.spans, f.T).filter((i) => !pushed.has(i.txn));
        if (pending.length === 0) return done(f.applied);
        f.batch = [...new Set(pending.map((i) => i.txn))].map((txn) => pending.find((i) => i.txn === txn)!);
      }
      const intent = f.batch[0];
      if (!intent) {
        f.batch = undefined;
        continue;
      }
      const txn = intent.txn;
      if (!f.res) {
        const n = tries.get(txn) ?? 0;
        if (!f.slept) {
          if (n >= SETTLE_TRIES) {
            // 待たずに問い合わせを繰り返すと止まらない。anchor が自分なら問い合わせも適用も microtask だけで済み、イベントループが回らず、
            // どの時間の制限も効かない (未解決の問題 18)。読みを、理由を付けて失敗させる。
            throw new SqlError(`stuck: transaction ${txn} is decided but its write to ${intent.tbl} cannot be applied on ${this.id}`);
          }
          f.slept = true;
          if (n > 0) return wait({ kind: "sleep", ms: Math.min(100, 2 ** n) });
        }
        tries.set(txn, n + 1);
        if (this.faults.readerTimeoutPass) pushed.add(txn);
        else return wait({ kind: "ask", anchor: intent.anchor, txn, pushTo: f.T }, "res");
      } else if (f.res.status === "committed") {
        if (!f.finishing) {
          f.finishing = true;
          return wait(this.call("finalize", { req: { txn, c: f.res.c } }));
        }
        f.applied = Math.max(f.applied, f.res.c);
      } else if (f.res.status === "aborted") {
        if (!f.finishing) {
          f.finishing = true;
          return wait(this.call("abort", { req: { txn } }));
        }
      } else pushed.add(txn);
      f.batch.shift();
      f.slept = undefined;
      f.res = undefined;
      f.finishing = undefined;
    }
  }

  /** 取り残された intent を、anchor に尋ねて決着させる (redrive)。 */
  private orphanStep(f: OrphanFrame): Step<void, OrphanFrame> {
    if (!f.res) return wait({ kind: "ask", anchor: f.anchor, txn: f.txn, pushTo: 0 }, "res");
    if (!f.finishing) {
      f.finishing = true;
      if (f.res.status === "committed") return wait(this.call("finalize", { req: { txn: f.txn, c: f.res.c } }));
      if (f.res.status === "aborted") return wait(this.call("abort", { req: { txn: f.txn } }));
    }
    return done(undefined);
  }

  // ---- 手続き: 文の実行 ----

  /**
   * 時刻 T の状態 (と自分の未 commit write) の上で文を実行し、ROLLBACK する。
   * 範囲のどこから答えるかは、読みの経路の述語 (sources) で決める (docs/design-refresh-across-move.md の不変条件 B)。T が、範囲を受け持ち
   * 始めた時刻より前の部分は、同期区間に入る前に前の持ち主に尋ね (historyRead)、同期区間の中で、自分の残した版を重ねて、本体の行と
   * 取り替えてから、文を実行する。尋ねてから入るまでに受け取りの記録が変われば、入口が尋ね直させる (不変条件 C)。全表の読みは、受け取り中の
   * 範囲に掛かれば、受け取り終えるまで待ち (M23h の WAIT)、答える行を、T まで戻した後に claim で切る (BY_CLAIM)。
   */
  private execStep(f: ExecFrame): Step<ExecRes, ExecFrame> {
    const req = f.req;
    this.untilOf(f, req.left);
    if (!f.planned) {
      this.withinLimits(req);
      f.planned = true;
      return wait(this.call("schema", { deps: req.deps, epoch: req.epoch, rows: { spans: req.spans, writes: [] }, atLeast: req.atLeast, statement: true }));
    }
    if (req.lock && (req.write || req.lockRows)) {
      if (!f.locked) return attempt(this.call("locked", { req, me: req.lock, until: f.until }), "locked");
      if (f.locked.ok) return done(f.locked.value);
      const e = f.locked.error;
      // 移動の断り (尋ね直しの上限と期限。Migrating) も、そのまま返す (SqlError に包むと、Worker がやり直さない)。
      if (e instanceof ReadTooOld || e instanceof ConflictError || e instanceof NotOwner || e instanceof Migrating || e instanceof ShardLimit) throw e;
      throw asSqlError(e);
    }
    if (!f.arrived) {
      // 悲観の取引の、ロックを取らない文。取引の lease を、要求の lease で延ばす (取引のどの文も、取引の全部のロックを延ばす)。
      if (req.lease) this.extend(req.lease.txn, req.lease);
      f.arrived = true;
      return wait(this.call("arrive", { groups: this.sksOf(req.spans), until: f.until }));
    }
    // 受け取り中の子は、全表の読みの claim が受け取り中の範囲に掛かるなら、受け取り終えるまで待つ (M23h の WAIT)。受け取りは、子が
    // 自分で進める移動の手続きに合流して待つ。受け取った intent は、待った後で決着させ直す。
    const receiving = this.waitForReceive(f, req.spans);
    if (receiving) {
      f.applied = undefined;
      return receiving;
    }
    // 欠陥のスイッチ historyForWorker: 手放した区間の、手放した時刻より前の読みに、渡した行で答える。その範囲は、持ち主を確かめない。
    const handed = this.faults.historyForWorker && req.T !== undefined ? this.handedToWorker(req.spans, req.T) : [];
    const spans = handed.length > 0 ? req.spans.filter((s) => !handed.some((h) => h.span === s)) : req.spans;
    if (f.T === undefined) {
      this.observe(req.minTs);
      const first = req.T ?? this.issue();
      this.observe(first);
      f.T = first;
      this.assertOwned({ spans, writes: [], at: first });
      this.assertOverlayOwned(req);
      return wait(this.call("settle", { spans, T: first }), "applied");
    }
    // 時刻が未指定の読みは、決着させた取引より後の時刻で読む。先に取った T のままだと、
    // 読み取りの開始前に確定した書き込みが見えない。push した取引の c が新しい T 以下になり得るので、
    // 決着が起きなくなるまで取り直す。
    if (req.T === undefined && f.applied) {
      f.T = this.issue();
      return wait(this.call("settle", { spans, T: f.T }), "applied");
    }
    if (f.applied === undefined) return wait(this.call("settle", { spans, T: f.T }), "applied");
    const T = f.T;
    const applied = f.applied;
    // T を指定した autocommit の読み (複数シャードの読み) も同じである。T は対象シャードの時計の最大値だが、
    // phase 2 が届いていない参加者の時計は commit 時刻に追いついていない。anchor の時計が進んでいると c > T になり、
    // そのまま T で読むと、開始前に確定して応答まで返った書き込みが見えない。T を取り直させる。
    if (req.T !== undefined && req.realtime && applied > T && !this.faults.noRealtimeBump) throw new ReadTooOld(`moved at ${this.hlc.value}`);
    // 受け持ち始めた時刻より前の部分を、前の持ち主に尋ねる (不変条件 B)。intent は、ここまでに、自分で決着させてある (前の持ち主は intent を
    // 見ない)。
    if (f.asks === undefined) {
      const asks = this.readAsks(spans, T);
      f.asks = asks.map(askKey);
      f.answers = undefined;
      // 期限 (StatementLeft) の後は尋ねない。尋ねは、期限に終える (殻の cut)。
      if (asks.length > 0 && this.overdue(f)) throw new Overdue("asking the former owners");
      if (asks.length > 0) return attempt({ kind: "peers", calls: this.historyReadCalls(asks, T, req.deps), ...this.by(f) }, "answers");
    }
    if (f.answers && !f.answers.ok) throw this.cutBy(f.answers) ?? this.askFailed(f.answers.error);
    // ここから先は待たない。intent の決着を待っている間に DDL が適用されていたら、この文は古い計画である。入口で断るのと同じに、
    // ここで断る。断らないと、読むだけの取引が、古い計画の読みの答えを、検証なしでそのまま使う
    // (test/stale-plan-after-wait.test.ts)。入口は、尋ねた読みが、いまの受け取りの記録から決まる尋ねと同じであることも確かめる (不変条件 C)。
    let sec: Section<Check>;
    try {
      sec = this.enter({ deps: req.deps, spans, writes: [], at: T, asked: f.asks });
    } catch (e) {
      if (!(e instanceof Reask)) throw e;
      // 尋ねた範囲が、答えを待つ間に動いて戻った (戻る途中で、まだ届いていないグループに当たったときも)。グループを引き取り直し、intent を
      // 決着させ直して、いまの記録で尋ね直す (到着の待ちからやり直す。M23p の NA = 1)。
      this.reask(f);
      f.arrived = undefined;
      f.applied = undefined;
      return this.execStep(f);
    }
    this.assertOverlayOwned(req);
    this.count(req.write ? "writes" : "reads", req.spans);
    if (req.fresh && spans.some((s) => this.changedSince(sec, s, T))) {
      throw new ReadTooOld(`moved at ${this.hlc.value}`);
    }
    // 尋ねた部分。入口で確かめた尋ね (readAsks) と同じである。同じ範囲は 1 度だけ取り替える。
    const asked = [...new Map(spans.flatMap((s) => this.askedSpans(s, T)).map((s) => [encode(s.span), s])).values()];
    // 尋ねた部分は、答えに自分の残した版を重ねるだけで、自分の変更ログでは戻さない。見るのは logLowWater だけである (不変条件 E。表定義の
    // 変更の床は、戻す前の持ち主が見る)。自分の行を戻す部分の床は、deltaAfter が見る。
    if (asked.length > 0 || handed.length > 0) this.assertRetained(T);
    if (handed.length > 0) this.assertFloor(T, handed.map((h) => h.span.table));
    const delta = this.deltaAfter(T, req.spans);
    const answered = asked.length > 0 ? this.overlaid(asked, f.answers!.ok ? f.answers!.value : [], T) : [];
    const former = handed.flatMap((h) => this.handedBase(h.fence.epoch, this.sources(h.span, T, h.before)[0]!, T));
    const cuts = this.claimCuts(spans, delta);
    const overlay = (req.overlay ?? []).map((c) => ({ table: c.table, pk: c.pk, image: c.after }));
    try {
      if (delta.length === 0 && overlay.length === 0 && !req.write && asked.length === 0 && handed.length === 0 && cuts.length === 0) {
        // 差分がなければ本体がそのまま T の状態なので、トランザクションは要らない。
        return done({ ...this.run(sec, req), T, hlc: this.hlc.value, epoch: this.epoch });
      }
      const out = this.rollback(() => {
        this.restore(delta);
        if (asked.length > 0) this.replaceRows(asked.map((s) => s.span), answered);
        if (handed.length > 0) this.replaceRows(handed.map((h) => h.span), former);
        this.cut(cuts);
        if (overlay.length) setBasedRestore(this.b, (t) => this.def(t), overlay);
        return this.run(sec, req);
      });
      return done({ ...out, T, hlc: this.hlc.value, epoch: this.epoch });
    } catch (e) {
      if (e instanceof ReadTooOld || e instanceof ConflictError || e instanceof NotOwner || e instanceof ShardLimit) throw e;
      // 文は T の状態を読んだうえで失敗した。読んだ時刻を付けて返し、呼び出し側に範囲を記録させる。
      return done({ columns: [], values: [], changes: [], error: asSqlError(e).message, T, hlc: this.hlc.value, epoch: this.epoch });
    }
  }

  /** シングルシャードの autocommit 書き込み。1 回の RPC で完結する。 */
  private autoStep(f: AutoFrame): Step<ExecRes, AutoFrame> {
    const req = f.req;
    if (!f.planned) {
      this.withinLimits(req);
      f.planned = true;
      return wait(this.call("schema", { deps: req.deps, epoch: req.epoch, rows: { spans: req.spans, writes: [] }, statement: true }));
    }
    if (!f.arrived) {
      f.arrived = true;
      return wait(this.call("arrive", { groups: this.sksOf(req.spans), until: this.untilOf(f, req.left) }));
    }
    // 最新の状態に書くので、読む時刻はない。
    const claim: Plan & Rows = { deps: req.deps, spans: req.spans, writes: [], at: null };
    if (f.now === undefined) {
      this.observe(req.minTs);
      f.now = this.issue();
      this.assertOwned(claim);
      return wait(this.call("settle", { spans: req.spans, T: f.now }));
    }
    const now = f.now;
    const woken = (f.woken ??= new Set());
    let sec: Section<Check> | undefined;
    try {
      if (!f.entered) {
        f.entered = true;
        sec = this.enter(claim);
        if (!f.counted) this.count("writes", req.spans);
        f.counted = true;
        // 読む範囲に未決着の intent があると commit 時刻の順序を保証できないので no-wait で返す。
        if (!this.faults.ignoreIntentsInValidation && this.overlapping(req.spans, Number.MAX_SAFE_INTEGER).length > 0) {
          throw new ConflictError("pending intent");
        }
      }
    } catch (e) {
      if (!(e instanceof Reask)) throw e;
      return this.autoAgain(f);
    }
    try {
      if (sec) {
        // 入口の同期区間の続き。捕捉できる形の文は、先に高速経路 (directStep) を試す。
        if (req.write?.capture && !this.faults.triggerCapture) return attempt(this.call("direct", { req, claim, now }), "direct");
      } else if (f.direct) {
        const direct = unwrap(f.direct);
        f.direct = undefined;
        if (direct) return done(direct);
        // 高速経路は使えなかった。その結果を待つ間に、制御を 1 回手放している。区間に入り直して、入口と同じことを確かめ直す。
        // 手放している間に走れるのは、もう起こされていた行の待ち手の続きだけで、持ち主も intent も変えない
        // (test/autocommit-fallback.test.ts)。それでも、待ちの前の確かめは、待ちの後へ持ち越さない。
        sec = this.enter(claim);
        if (!this.faults.ignoreIntentsInValidation && this.overlapping(req.spans, Number.MAX_SAFE_INTEGER).length > 0) {
          throw new ConflictError("pending intent");
        }
      } else {
        // 行を待った後。autocommit は取引より若いものとして順番を待つ。待っている間に行が変わるので、区間に入り直して実行し直す。
        unwrap(f.waited!);
        f.waited = undefined;
        woken.add(f.key!);
        sec = this.enter(claim);
        if (this.overlapping(req.spans, Number.MAX_SAFE_INTEGER).length > 0) throw new ConflictError("pending intent");
      }
      const dry = this.rollback(() => this.run(sec!, req));
      if (!f.me) {
        f.me = { txn: `auto-${now}`, start: this.deps.clock.now(), auto: now };
        f.deadline = this.deps.clock.now() + LOCK_WAIT_MS;
      }
      const me = f.me;
      const key = this.blockedBy(dry.changes, me);
      if (key !== null) {
        f.key = key;
        return attempt({ kind: "row", key, me, deadline: f.deadline! }, "waited");
      }
      // 同じ主キーでなくても、他の取引の intent が同じ UNIQUE の値を持っていれば確定できない。
      const pending = this.faults.autoIgnoresUniqueIntents ? null : this.uniquePending(me.txn, dry.changes);
      if (pending) throw new ConflictError(pending);
      this.assertWriteSetFits(sec, dry.changes, null);
      // 下書きを取った区間の続きで、間に待ちはない。版も持ち主も、この区間の入口 (enter) で確かめてある。
      const c = this.issue();
      if (dry.changes.length) this.b.tx(() => this.applyAndLog(`auto-${c}`, c, dry.changes));
      return done({ ...dry, T: c, hlc: this.hlc.value, epoch: this.epoch });
    } catch (e) {
      if (e instanceof Reask) return this.autoAgain(f);
      if (e instanceof ConflictError || e instanceof NotOwner || e instanceof Migrating) throw e;
      throw asSqlError(e);
    }
  }

  /**
   * autocommit の書き込みの入口が、受け取り中の範囲の、まだ届いていないグループに当たった (Reask)。intent の決着か行ロックを待つ間に、範囲が
   * 出て行って、また戻り始めた。尋ね直しと同じに、到着の待ちからやり直す (M23p の NA = 1 を、尋ねない入口にも。回数は REASKS で抑え、
   * 超えたら移動の断り)。行ロックの待ちの持ち主 (me) と期限、起こされた行は持ち越す (起こされた行は、終わるときに次の待ち手を起こす)。
   */
  private autoAgain(f: AutoFrame): Step<ExecRes, AutoFrame> {
    this.reask(f);
    f.arrived = undefined;
    f.now = undefined;
    f.entered = undefined;
    f.direct = undefined;
    f.waited = undefined;
    f.key = undefined;
    return this.autoStep(f);
  }

  /** autocommit はロックを取らないので、起こされたら、用が済み次第、次の待ち手を起こす。 */
  private autoExit(f: { woken?: Set<string> }): Fork[] {
    return [...(f.woken ?? [])].map((key) => ({ kind: "wake", key }));
  }

  /**
   * autocommit の高速経路。文を下書きせずに 1 回だけ実行し、そのまま確定する。
   * ROLLBACK した書き込みも課金されるので、下書きと再適用をやめると 1 行の更新が 6 行から 2 行になる。
   * 行ロックに当たったときだけ ROLLBACK して待つ。捕捉できない形なら null を返し、通常の経路に任せる。
   */
  private directStep(f: DirectFrame): Step<ExecRes | null, DirectFrame> {
    const { req, claim } = f;
    if (!f.me) {
      f.me = { txn: `auto-${f.now}`, start: this.deps.clock.now(), auto: f.now };
      f.deadline = this.deps.clock.now() + LOCK_WAIT_MS;
    }
    const me = f.me;
    const woken = (f.woken ??= new Set());
    if (f.key !== undefined) woken.add(f.key);
    // 最初の 1 歩は、autoStep が入った同期区間の続きで、間に待ちはない。行を待った後は、ここで区間に入り直す。入口が尋ね直しを求めたら
    // (行を待つ間に、範囲が出て行って戻り始めた)、高速経路を使わずに返す。autoStep が、区間に入り直して、到着の待ちからやり直す。
    let sec: Section<Check>;
    try {
      sec = this.enter(claim);
    } catch (e) {
      if (e instanceof Reask) return done(null);
      throw e;
    }
    if (f.key !== undefined && this.overlapping(req.spans, Number.MAX_SAFE_INTEGER).length > 0) throw new ConflictError("pending intent");
    const hit: { key: string | null } = { key: null };
    const pending: { reason: string | null } = { reason: null };
    let out: { changes: Change[]; inserted: Ran["inserted"]; c: Ts } | undefined;
    try {
      out = this.b.tx(() => {
        const r = this.checked(sec, req, () => this.runCaptured(req));
        if (!r) throw FALLBACK;
        hit.key = this.blockedBy(r.changes, me);
        if (hit.key !== null) throw BLOCKED;
        pending.reason = this.faults.autoIgnoresUniqueIntents ? null : this.uniquePending(me.txn, r.changes);
        if (pending.reason) throw PENDING_UNIQUE;
        this.assertWriteSetFits(sec, r.changes, null);
        const c = this.issue();
        if (r.changes.length) this.logChanges(`auto-${c}`, c, r.changes);
        return { changes: r.changes, inserted: r.inserted, c };
      });
    } catch (e) {
      if (e === FALLBACK) return done(null);
      if (e === PENDING_UNIQUE) throw new ConflictError(pending.reason!);
      if (e !== BLOCKED) throw e;
    }
    if (out) return done({ columns: [], values: [], changes: out.changes, inserted: out.inserted, T: out.c, hlc: this.hlc.value, epoch: this.epoch });
    f.key = hit.key!;
    return wait({ kind: "row", key: f.key, me, deadline: f.deadline! });
  }

  // ---- 手続き: 確定 ----

  private commitLocalStep(f: PrepareFrame<LocalCommitReq>): Step<CommitRes, PrepareFrame<LocalCommitReq>> {
    const req = f.req;
    // 確定して、終わりの転送の答えを待った後。
    if (f.committed) return done(f.committed);
    this.untilOf(f, req.left);
    if (!f.planned) {
      f.planned = true;
      this.extend(lockIdOf(req.txn), req.lease);
      return wait(this.call("schema", { deps: req.deps, epoch: req.epoch, rows: { spans: req.spans, writes: req.writes } }));
    }
    if (!f.arrived) {
      f.arrived = true;
      return wait(this.call("arrive", { groups: this.sksOf(req.spans, req.writes), until: f.until }));
    }
    if (this.faults.prepareWaits && !f.waitedLocks) {
      f.waitedLocks = true;
      return wait(this.call("foreignLocks", { txn: req.txn, writes: req.writes }));
    }
    // グループの到着を待っている間に DDL が適用されることがある。古い計画のまま書かない。
    // 時計は、版を確かめた後、持ち主を確かめる前に進める。版の古い要求の T は、時計に取り込まない。
    this.enter({ deps: req.deps });
    this.observe(req.T);
    // 全表の範囲の claim が受け取り中の範囲に掛かるなら、受け取り終えるまで待つ (読みと同じ。M23h の WAIT)。
    const receiving = this.waitForReceive(f, req.spans);
    if (receiving) return receiving;
    // 確定の検証の窓 (書く行と読んだ範囲の、それぞれの下限から) が、受け持ち始めた時刻より前から始まるなら、同期区間に入る前に、
    // 前の持ち主に尋ねる。所有を、取引の T では確かめない (docs/design-refresh-across-move.md の不変条件 D)。
    const windows = this.windowsOf(req.T, req.writes, req.spans);
    const asking = this.ask(f, windows, req.deps, true);
    if (asking) return asking;
    let sec: Section<Check>;
    try {
      sec = this.enter({ deps: req.deps, spans: req.spans, writes: req.writes, at: null, windows, validating: true, asked: f.asks });
    } catch (e) {
      if (!(e instanceof Reask)) throw e;
      this.reask(f);
      f.arrived = undefined;
      return this.commitLocalStep(f);
    }
    // 前の持ち主への尋ねを、期限で終えた。移動の断りで答える (取引の行ロックは放さない。Worker の COMMIT は、期限の後の断りを SQLITE_BUSY に
    // して、取引の終わりの unlock を送る)。
    const cut = this.cutBy(f.answers);
    if (cut) throw cut;
    // COMMIT を送り直せる取引の、home での確定 (recorded。M23q の LOCAL = 2)。先に、鍵の記録を見る。同じ鍵の 2PC の実行が走っていれば
    // (範囲表の違う Worker が、同じ試みを 2PC の形で送った)、その決着を待つ。待った後は、区間の入口からやり直す。記録が確定なら確定を、
    // 中止なら、記録のとおりの断りを答える。記録をたどって来た要求 (stepped) は、記録がなく、期限が過ぎていれば、確かめを始めない。
    if (req.recorded) {
      if (this.inflight.get(req.txn) && !this.faults.concurrentDrives) return wait({ kind: "flight", txn: req.txn });
      const known = this.outcomeOf(req.txn, req.T, true);
      if (known) return done(this.knownAnswer(known));
      if (req.stepped && this.overdue(f)) throw new Overdue("starting another attempt of the COMMIT");
    }
    try {
      // 書き込み禁止は、確かめの後で見る (VALIDATE_FIRST。prepareSync と同じ)。
      this.fitsWriteSet(req.writes);
      // 取引が溜めた変更の行を、適用する前に確かめる (書き込みの守り)。
      this.claimed(sec, req.writes, null);
    } catch (e) {
      this.releaseLocks(req.txn);
      throw e;
    }
    // 同じ取引の、中止と決まった前の試み (2PC で断られた確定) の intent を、確かめる前に片付ける (OWN_ABORTED)。やり直しで参加者が
    // 1 つになることがある (範囲の移動)。
    this.clearOwnAborted(req);
    // 書き込み禁止に当たったら、書こうとした行のロックを与えて断る (HOLD_COMMIT)。取引のほかのロックは放さない (Worker が DDL を取り消させて、
    // やり直す)。欠陥のスイッチ commitGrantUnvalidated は、確かめる前に見る。
    const early = this.faults.commitGrantUnvalidated ? this.holdAtCommitFence(sec, req) : null;
    if (early) throw early;
    const reason = this.refusedBy(f) ?? this.validate(sec, req.txn, req.T, req.writes, req.spans);
    if (reason) {
      // やり直せない断り。送り直せる取引では、この鍵が前に 1 シャードの確定で確定していれば (その版に当たって断られた)、確定を答える。
      // そうでなければ、中止を鍵の記録として残してから答える (M23q の LOCAL_TOMB。残さないと、断りの理由だった別の取引の intent が
      // 中止で消えた後、送り直しが確かめを通って確定する)。範囲の移動による断りは、記録を残さない (Worker は、同じ番号でやり直す)。
      // 欠陥のスイッチ localRefusalUnrecorded は、記録を残さない。
      if (req.recorded && !isRetryableCommitRefusal(reason)) {
        const c = this.loggedCommit(req.txn, req.T);
        if (c !== null) return done({ ok: true, c });
        this.releaseLocks(req.txn);
        if (this.faults.localRefusalUnrecorded) return done({ ok: false, reason });
        return done(this.recordAbort(req.txn, reason));
      }
      this.releaseLocks(req.txn); // 失敗した取引のロックを残すと、TTL まで全員が待つ
      return done({ ok: false, reason });
    }
    const fenced = this.holdAtCommitFence(sec, req);
    if (fenced) throw fenced;
    const c = this.issue();
    if (req.writes.length) this.b.tx(() => this.applyAndLog(req.txn, c, req.writes));
    // 確定した取引は終わった (取引の終わりの入口)。このシャードが取引のロックを運んだ記録があれば (取引の読んだ範囲に入らないロック。
    // 書き込み禁止で断られた文に与えたもの)、その先へ終わりを転送し、答えを待ってから COMMIT に答える (答えた後に来た別の接続の書き込みが、
    // 運んだ先のロックに当たらないように。unlock と同じ)。1 シャードの確定には送り直す者がいないので、転送の失敗は見ない (unlock と同じ)。
    const end = this.endTxn(req.txn, "commit");
    this.count("writes", req.spans, req.writes);
    if (end.calls.length === 0) return done({ ok: true, c });
    this.dropRecords(lockIdOf(req.txn), -1);
    f.committed = { ok: true, c };
    return attempt({ kind: "peers", calls: end.calls }, "endOut");
  }

  private prepareStep(f: PrepareFrame<PrepareReq>): Step<PrepareRes, PrepareFrame<PrepareReq>> {
    const req = f.req;
    this.untilOf(f, req.left);
    if (!f.planned) {
      f.planned = true;
      this.extend(lockIdOf(req.txn), req.lease);
      return wait(this.call("schema", { deps: req.deps, epoch: req.epoch, rows: { spans: req.spans, writes: req.writes } }));
    }
    if (!f.arrived) {
      f.arrived = true;
      return attempt(this.call("arrive", { groups: this.sksOf(req.spans, req.writes), until: f.until }), "pulled");
    }
    // anchor の期限 (StatementLeft) で、グループの到着の待ちを終えた。移動の断りで答える (anchor は、中止を記録して Worker に答える)。
    // ほかの失敗は、いままでどおり、prepare の失敗にする。
    if (f.pulled && !f.pulled.ok) {
      const cut = this.cutBy(f.pulled);
      if (!cut) throw f.pulled.error;
      return done({ ok: false, reason: cut.message });
    }
    if (this.faults.prepareWaits && !f.waitedLocks) {
      f.waitedLocks = true;
      return wait(this.call("foreignLocks", { txn: req.txn, writes: req.writes }));
    }
    const receiving = this.waitForReceive(f, req.spans);
    if (receiving) return receiving;
    const asking = this.ask(f, this.windowsOf(req.T, req.writes, req.spans), req.deps, true);
    if (asking) return asking;
    try {
      return done(this.prepareSync(this.enter({ deps: req.deps }), req, f));
    } catch (e) {
      if (!(e instanceof Reask)) throw e;
      // 尋ね直しの上限 (REASKS) と期限は、移動の断りで答える。行ロックは放さない (やり直す断り。prepareSync の final でない断りと同じ)。
      try {
        this.reask(f);
      } catch (over) {
        if (!(over instanceof Migrating)) throw over;
        return done({ ok: false, reason: over.message });
      }
      f.arrived = undefined;
      f.pulled = undefined;
      return this.prepareStep(f);
    }
  }

  /**
   * 表を消す前の確認 (Db の changeSchema の mode guard、M21 の DROP の場面)。
   * 先に、表を書き込み禁止にする prepare (要求の atLeast) を適用する。適用の前に、その表の intent を決着させ、適用の後は、その表への
   * 書き込みを断る。だから、ここで変更がなければ、表を消すまで、読んだ範囲は変わらない。
   */
  private unchangedStep(f: UnchangedFrame): Step<{ ok: boolean; reason?: string }, UnchangedFrame> {
    const req = f.req;
    const no = (e: unknown) => done({ ok: false, reason: e instanceof Error ? e.message : String(e) });
    if (!f.synced) return attempt(this.call("schema", { deps: [], atLeast: req.atLeast }), "synced");
    if (!f.synced.ok) return no(f.synced.error);
    // グループの到着と、受け取り中の範囲に掛かる全表の範囲の受け取りを待つ (確かめのほかの入口と同じ段)。入口が尋ね直しを求めたら (Reask)、
    // ここからやり直す (M23p の NA = 1)。DROP の前の確かめは、表定義の遷移が開いている間に送られ、Meta は、その間、移動を始めない
    // (move-waits-ddl) ので、受け取り中の範囲には当たらない。それでも、確かめのほかの入口と同じ形にしておく。期限 (StatementLeft) はない
    // (表定義の変更は、文の期限で抑えない)。
    if (!f.pulled) return attempt(this.call("arrive", { groups: this.sksOf(req.spans) }), "pulled");
    if (!f.pulled.ok) return no(f.pulled.error);
    const receiving = this.waitForReceive(f, req.spans);
    if (receiving) return receiving;
    // 読んだ範囲が、読んだ後に、このシャードへ動いていることがある (Worker は、確かめを、DROP の範囲表の持ち主へ送る)。窓が、受け持ち
    // 始めた時刻より前から始まるなら、前の持ち主に尋ねる (M23i の ASK)。確定の検証と同じ規則である。
    const windows = req.spans.map((s) => ({ span: s, lo: Math.max(req.from, s.since ?? 0) }));
    const asking = this.ask(f, windows, [], false);
    if (asking) return asking;
    let sec: Section<"owned">;
    try {
      sec = this.enter({ spans: req.spans, writes: [], at: null, windows, asked: f.asks });
    } catch (e) {
      if (!(e instanceof Reask)) return no(e);
      try {
        this.reask(f);
      } catch (over) {
        return no(over);
      }
      // 到着の待ちからやり直す。欠陥のスイッチ reaskAtOnce は、待たずに、いまの記録ですぐに尋ね直す (2026-11-18 までの形)。
      if (!this.faults.reaskAtOnce) f.pulled = undefined;
      return this.unchangedStep(f);
    }
    // 窓の下限と logLowWater の比べは、自分の記録を読むのと同じ同期区間で行う。
    if (windows.some((w) => w.lo < this.logLowWater)) return done({ ok: false, reason: `${req.spans[0]?.table ?? "the table"} was read too long ago to check for changes` });
    const before = this.refusedBy(f);
    if (before) return done({ ok: false, reason: before });
    for (const w of windows) {
      const s = w.span;
      if (this.changedSince(sec, s, this.ownFrom(w))) return done({ ok: false, reason: `${s.table} changed after it was read` });
      // 版の適用は intent を決着させてから行う (settleAllStep) が、それに頼らず、決着していない書き込みも変更として数える。
      const hit = this.faults.unchangedIgnoresIntents ? undefined : this.overlapping([s], Number.MAX_SAFE_INTEGER)[0];
      if (hit) return done({ ok: false, reason: `${s.table} has a pending write of ${hit.txn}` });
    }
    return done({ ok: true });
  }

  /** 複数のシャードに書く取引の確定。このシャードが anchor である。 */
  private commitStep(f: CommitFrame): Step<CommitRes, CommitFrame> {
    const req = f.req;
    this.untilOf(f, req.left);
    if (!f.planned) {
      f.planned = true;
      this.extend(lockIdOf(req.txn), req.lease);
      const me = req.participants.find((p) => p.shard === this.id);
      return wait(this.call("schema", { deps: me?.deps ?? [], epoch: req.epoch, ...(me ? { rows: { spans: me.spans, writes: me.writes } } : {}) }));
    }
    if (!f.flight) {
      // 同じ 2PC の ID の実行は 1 つずつにする。同じ中身の COMMIT が 2 つ同時に届くと (再送が元の COMMIT を追い越す)、後の実行の
      // prepare は、先の実行が適用した行に当たって断られ、中止の abort(ID) が先の実行の残りの intent を消した
      // (specs/m17_txn_id_reuse.qnt の m17_red_resend、2026-11-13 の Codex の 2 回目の見直し、指摘 1)。先の実行が終わるのを待って
      // から記録を確かめ、待ち終えてから実行を登録するまで待ちを挟まない。
      if (this.inflight.get(req.txn) && !this.faults.concurrentDrives) return wait({ kind: "flight", txn: req.txn });
      // 2PC の ID は、取引の ID と続きの中身の指紋である (Txn.commit)。同じ ID の記録があるのは、同じ中身の COMMIT の再送なので、
      // 前の結果を返す。baton の使い回しでできた中身の違う続きは、別の ID の別の 2PC になる。
      // 送り直せる取引 (recorded) では、鍵が 1 シャードの確定で確定していることがある (その記録は、鍵の名前の変更ログの行である)。
      // 参加者へ prepare を送る前に見る。送った後では、同じ鍵の intent が、確定した鍵のものとして残る。
      // 中止の記録は、理由のとおりに答える。範囲の移動 (と書き込み禁止) で中止した記録には、やり直せる断りを答え、Worker は、次の番号へ
      // 進む (M23q の REC_MOVED)。
      const known = this.outcomeOf(req.txn, req.recorded ? req.T : null);
      if (known) return done(this.knownAnswer(known));
      // 記録をたどって来た要求は、たどった先に記録がなく、期限が過ぎていれば、新しい試みを始めない (M23q の begin の x.rs)。
      if (req.stepped && this.overdue(f)) return done({ ok: false, reason: new Overdue("starting another attempt of the COMMIT").message });
      // 決着の記録は保持時間の後に消す。消した tombstone の後に同じ取引の COMMIT が届いて確定すると、
      // 中止と判断して intent を無視した読み手と矛盾する (specs/m10_txn_record_gc.qnt の反例)。
      // 保持時間の半分より古い取引の COMMIT を受け付けなければ、消した後に確定することはない。
      if (this.deps.clock.now() - tsToPhysical(req.T) > (this.deps.txnRetainMs ?? TXN_RETAIN_MS) / 2) {
        return done({ ok: false, reason: "conflict: transaction older than the commit window" });
      }
      f.flight = { pushed: 0, decided: false, waiters: [] };
      this.inflight.set(req.txn, f.flight);
      const me = req.participants.find((p) => p.shard === this.id);
      if (me) return attempt(this.call("arrive", { groups: this.sksOf(me.spans, me.writes), until: f.until }), "pulled");
    }
    // anchor のグループの到着を、期限 (StatementLeft) まで待っても届かなかった。参加者へは何も送っていない。中止を記録して、移動の断りで答える
    // (Worker は、期限の後の断りを SQLITE_BUSY にする)。ほかの失敗は、いままでどおり、確定の失敗にする。
    if (f.pulled && !f.pulled.ok) {
      const cut = this.cutBy(f.pulled);
      if (!cut) throw f.pulled.error;
      f.pulled = undefined;
      return this.decideAbort(req, cut.message);
    }
    if (!f.driving) {
      f.driving = true;
      return wait(this.call("drive", { req, flight: f.flight, until: f.until }), "res");
    }
    return done(f.res!);
  }

  /** 実行の登録を消し、決着を待っていたものを起こす。 */
  private commitExit(f: CommitFrame): Fork[] {
    if (f.flight) {
      this.inflight.delete(f.req.txn);
      for (const wake of f.flight.waiters) wake();
    }
    return [];
  }

  private driveStep(f: DriveFrame): Step<CommitRes, DriveFrame> {
    const { req, flight } = f;
    const self = req.participants.find((p) => p.shard === this.id);
    if (!self) throw new SqlError("anchor must be a participant");
    let others = req.participants.filter((p) => p.shard !== this.id);
    if (this.faults.skipReadOnlyPrepare) others = others.filter((p) => p.writes.length > 0);

    // anchor 自身の参加者としての確かめの窓が、受け持ち始めた時刻より前から始まるなら、先に、前の持ち主に尋ねる。確定の時刻を決める
    // 同期区間 (下) は待てないので、その前に済ませる。区間の入口が尋ね直しを求めたら (Reask)、グループの到着の待ちからやり直す
    // (M23p の NA = 1。下の rearrive)。待たずに尋ね直すと、戻る移動の受け取りの間、尋ね直しが続き、移動 3 回で REASKS を使い切る
    // (m23p_reask_red_anchor)。到着の待ちは commitStep にあり、参加者の prepare の後 (acks) は、受け取りの待ちも通らなかった。
    // 期限 (StatementLeft) は、COMMIT の期限 (commitStep が決めた f.until) である。
    if (f.rearrive) {
      f.rearrive = undefined;
      return attempt(this.call("arrive", { groups: this.sksOf(self.spans, self.writes), until: f.until }), "pulled");
    }
    if (f.pulled) {
      const pulled = f.pulled;
      f.pulled = undefined;
      if (!pulled.ok) return this.decideAbort(req, pulled.error instanceof Error ? pulled.error.message : String(pulled.error));
    }
    if (!f.acks || (f.reasks !== undefined && !this.faults.reaskAtOnce)) {
      const receiving = this.waitForReceive(f, self.spans);
      if (receiving) return receiving;
    }
    const asking = this.ask(f, this.windowsOf(req.T, self.writes, self.spans), self.deps, true);
    if (asking) return asking;
    // 参加者への prepare と、anchor 自身の prepare は、同じ取引の lease、行ロックの持ち主、中止と決まった前の試みを運ぶ (M24d)。参加者への
    // prepare と確かめは、COMMIT の期限の残りも運ぶ。
    const carried = { ...(req.lease ? { lease: req.lease } : {}), ...(req.lock ? { lock: req.lock } : {}), ...(req.aborted ? { aborted: req.aborted } : {}) };
    if (!f.acks) {
      const calls = others.map((p) =>
        this.peer(p.shard, "prepare", {
          txn: req.txn, T: req.T, writes: p.writes, spans: p.spans, anchor: this.id, deps: p.deps, epoch: req.epoch, ...carried, ...this.leftOf(f),
        }),
      );
      return wait({ kind: "peers", calls }, "acks");
    }
    if (f.c === undefined) {
      const acks = f.acks;
      const failed = acks.filter((a): a is { ok: false; reason: string } => !a.ok);
      if (failed.length > 0) {
        // Worker が DDL を取り消させるのは、確定が書き込み禁止だけで断られたときである (M24d の WOUND_COMMIT)。断りが、どれも書き込み禁止
        // なら、anchor も、自分の書き込みが禁止に当たるかを確かめ、当たれば行のロックを与える (HOLD_COMMIT。M24d の参加者の prepare は、
        // 順に依らない)。確かめで競合が見つかれば、その理由で中止する。ほかの断りがあれば、やり直せない理由を先に答える (commitReason)。
        // 欠陥のスイッチ anchorSkipsHold は、anchor の分を確かめない (anchor のシャードは、取り消しの後、やり直しの prepare を先に適用し、
        // やり直した COMMIT が、そこでもう一度当たる)。
        if (failed.every((a) => isTableLocked(new Error(a.reason))) && self.writes.length > 0 && !this.faults.anchorSkipsHold) {
          const own = this.anchorHold(req, self, f, carried);
          if (own !== null) return this.decideAbort(req, own);
        }
        return this.decideAbort(req, commitReason(failed.map((a) => a.reason)));
      }
      const stamps = acks.map((a) => (a as { prepareTs: Ts }).prepareTs);
      if (this.faults.prepareWaits && !f.waitedLocks) {
        f.waitedLocks = true;
        return wait(this.call("foreignLocks", { txn: req.txn, writes: self.writes }));
      }

      // ここから c の確定までは待たない。
      // 参加者の応答を待っている間に、この anchor に DDL が適用されていれば、取引は古い表定義で計画されている。
      let plan: Section<"schema">;
      try {
        plan = this.enter({ deps: self.deps });
      } catch (e) {
        return this.decideAbort(req, (e as Error).message);
      }
      if (!this.faults.anchorNoAbsorb) this.observe(Math.max(0, ...stamps, flight.pushed));
      let mine: PrepareRes;
      try {
        mine = this.prepareSync(plan, {
          txn: req.txn, T: req.T, writes: self.writes, spans: self.spans, anchor: this.id, deps: self.deps, epoch: req.epoch, ...carried,
        }, f);
      } catch (e) {
        if (!(e instanceof Reask)) throw e;
        try {
          this.reask(f);
        } catch (over) {
          return this.decideAbort(req, (over as Error).message);
        }
        // グループの到着の待ちからやり直す。欠陥のスイッチ reaskAtOnce は、待たずに、いまの記録ですぐに尋ね直す (2026-11-18 までの形)。
        if (!this.faults.reaskAtOnce) f.rearrive = true;
        return this.driveStep(f);
      }
      if (!mine.ok) return this.decideAbort(req, mine.reason);
      const c = this.faults.anchorNoAbsorb
        ? Math.max(mine.prepareTs, ...stamps, flight.pushed + 1)
        : mine.prepareTs;
      flight.decided = true;
      f.c = c;

      const stale = others.flatMap((p, i) => {
        const spans = this.faults.predicateProtected
          ? p.spans.filter((s) => !p.writes.some((w) => w.table === s.table))
          : unprotectedSpans(p.spans, p.writes);
        return spans.length > 0 && stamps[i]! < c ? [{ p, spans, from: stamps[i]! }] : [];
      });
      // 確かめは、参加者の prepare と同じ deps を運ぶ。prepare の後に、読んだだけの表の DDL が確定していれば、参加者は断る。
      const calls = stale.map((s) => this.peer(s.p.shard, "refresh", { txn: req.txn, spans: s.spans, from: s.from, to: c, deps: s.p.deps, epoch: req.epoch, ...this.leftOf(f) }));
      return wait({ kind: "peers", calls }, "refreshed");
    }
    const c = f.c;
    if (!f.recorded) {
      const bad = f.refreshed!.find((r) => !r.ok);
      if (bad) return this.decideAbort(req, bad.reason ?? "refresh failed");

      this.b.exec(
        `INSERT INTO __txn(txn, status, c, participants, at) VALUES (?, 'committed', ?, ?, ?)`,
        req.txn, c, JSON.stringify(req.participants.map((p) => p.shard)), this.deps.clock.now(),
      );
      f.recorded = true;
      // record の確定を待ってから phase 2 と応答を送る。先に送ると、確定の前に再起動したとき、記録が消えて
      // 照会した参加者が tombstone を書き、phase 2 を受けた参加者とで決着が割れる (specs/m3_anchor_recovery.qnt の m3_red)。
      if (!this.faults.phase2BeforeSync) return wait({ kind: "sync" });
    }
    this.deps.scheduleRedrive?.();
    const phase2 = this.call("phase2", { txn: req.txn, c, shards: req.participants.map((p) => p.shard) });
    return done({ ok: true, c }, [{ kind: "background", effect: phase2 }]);
  }

  /**
   * 参加者の断りが、どれも書き込み禁止だったとき、anchor 自身の書き込みが禁止に当たるかを確かめる (driveStep)。intent は置かない。
   * 確かめの競合なら、その理由を返す (取引は失敗する)。そうでなければ null を返す (書き込み禁止に当たっていれば、ロックを与えてある)。
   * 版が古いか、尋ね直しが要るときは、何もしない (ロックを与えない。やり直しの COMMIT が、もう一度、DDL を取り消させることがある)。
   */
  private anchorHold(req: CommitReq, self: Participant, f: DriveFrame, carried: Pick<PrepareReq, "lease" | "lock" | "aborted">): string | null {
    let plan: Section<"schema">;
    try {
      plan = this.enter({ deps: self.deps });
    } catch {
      return null;
    }
    try {
      const own = this.prepareSync(plan, {
        txn: req.txn, T: req.T, writes: self.writes, spans: self.spans, anchor: this.id, deps: self.deps, epoch: req.epoch, ...carried,
      }, f, true);
      return own.ok || isTableLocked(new Error(own.reason)) ? null : own.reason;
    } catch (e) {
      if (e instanceof Reask) return null;
      throw e;
    }
  }

  private decideAbort(req: CommitReq, reason: string): { done: true; value: CommitRes; forks?: Fork[] } {
    // 中止を、理由と、次の番号の試みが続いてよいか (範囲の移動か書き込み禁止による中止) と一緒に記録する (M23q の REC_MOVED)。答えは、
    // 残った記録のとおりに作る。
    const answer = this.recordAbort(req.txn, reason);
    // 記録が確定のまま残ったなら、同じ ID の別の実行が確定させている。abort を送るとその intent を消すので、送らずにその決着を
    // 答える (同じ ID は同じ中身なので、確定が正しい答えである)。実行を 1 つずつにしてあるので、ここには来ないはずの 2 つ目の守り
    // である (specs/m17_txn_id_reuse.qnt の ABORT_CHECKS)。
    if (answer.ok && !this.faults.abortIgnoresRecord) return done(answer);
    const aborts: Fork[] = req.participants.map((p) => ({
      kind: "background",
      effect: p.shard === this.id ? this.call("abort", { req: { txn: req.txn } }) : { kind: "peer", call: this.peer(p.shard, "abort", { txn: req.txn }) },
    }));
    return done(answer.ok ? { ok: false, reason } : answer, aborts);
  }

  /** 確定した取引を、自分と、ほかの参加者に適用させる。全員に届いたら、記録に印を付ける。 */
  private phase2Step(f: Phase2Frame): Step<void, Phase2Frame> {
    if (!f.local) {
      f.local = true;
      return wait(this.call("finalize", { req: { txn: f.txn, c: f.c } }));
    }
    if (!f.sent) {
      f.sent = true;
      const calls = f.shards.filter((shard) => shard !== this.id).map((shard) => this.peer(shard, "finalize", { txn: f.txn, c: f.c }));
      return wait({ kind: "peers", calls });
    }
    this.b.exec(`UPDATE __txn SET done = 1 WHERE txn = ?`, f.txn);
    return done(undefined);
  }

  private finalizeStep(f: SettleTxnFrame<{ txn: string; c: Ts; pieces?: Piece[] }>): Step<void, SettleTxnFrame<{ txn: string; c: Ts; pieces?: Piece[] }>> {
    const req = f.req;
    if (!f.arrived) {
      f.arrived = true;
      // いまは、どの piece もグループの全体なので、到着はグループの名前で確かめる。
      if (req.pieces) return wait(this.call("arrive", { groups: req.pieces.map((p) => p.g) }));
    }
    if (!f.queue) {
      this.observe(req.c);
      const rows = this.localIntents(req.txn);
      if (rows.length) {
        this.b.tx(() => {
          this.applyAndLog(req.txn, req.c, rows.map((r) => decode<Change>(r.change)));
          for (const r of rows) this.b.exec(`DELETE FROM __intents WHERE tbl = ? AND pk = ?`, r.tbl, r.pk);
        });
      }
      // 確定した取引は終わった (取引の終わりの入口)。ロックを運んだ記録があれば、その先へ終わりを転送する (END_FWD)。
      f.end = this.endTxn(req.txn, "commit").calls;
      for (const r of rows) this.wakeAll(this.lockKey(r.tbl, r.pk));
      f.queue = [...this.forwards(req.txn)];
    }
    const next = f.queue.shift();
    if (next) return wait({ kind: "peer", call: this.peer(next[0], "finalize", { txn: req.txn, c: req.c, pieces: next[1] }) });
    // 動いた intent の決着を配り終えてから、運んだロックの先へ終わりを転送する。答えを待ち、失敗すれば、この finalize を失敗させる
    // (anchor が、届くまで送り直す。RETRY)。運んだ記録は、答えの後に消す。やり直しの finalize は、残った記録で、もう一度転送する
    // (終わりは、何度届いてもよい)。欠陥のスイッチ finalizeForwardUnchecked は、記録を先に消し、失敗を見ない (案 A)。
    if (f.end && f.end.length > 0) {
      const calls = f.end;
      f.end = [];
      if (this.faults.finalizeForwardUnchecked) {
        this.dropRecords(lockIdOf(req.txn), -1);
        return attempt({ kind: "peers", calls }, "endOut");
      }
      f.endSent = true;
      return wait({ kind: "peers", calls });
    }
    if (f.endSent) this.dropRecords(lockIdOf(req.txn), -1);
    return done(undefined);
  }

  private abortStep(f: SettleTxnFrame<{ txn: string; pieces?: Piece[] }>): Step<void, SettleTxnFrame<{ txn: string; pieces?: Piece[] }>> {
    const req = f.req;
    if (!f.arrived) {
      f.arrived = true;
      if (req.pieces) return wait(this.call("arrive", { groups: req.pieces.map((p) => p.g) }));
    }
    if (!f.queue) {
      // 中止された試みの intent を消し、悲観の取引なら、その行のロックを与え直す (M24d の KEEP_LOCKS の (2)。dropAbortedIntent)。取引の
      // ほかのロック (ロックを取って読んだ行、書き込み禁止で与えられた行) は放さない。中止された試みの取引は、やり直すか (範囲の移動か
      // 書き込み禁止で断られた確定)、終わって unlock を送る (Worker は、失敗した COMMIT の後に、取引のロックを放す)。どの中止かを、
      // 参加者は知らない (読み手と DDL の適用が anchor に尋ねて決着させる中止も、ここを通る)。欠陥のスイッチ prepareReleasesLocks は、
      // いままでどおり、取引のロックを全部放し、与え直さない。
      // 中止は、取引の終わりではない。終わりの入口 (endTxn) を通らない (M23r の ABORT)。欠陥のスイッチ abortEndsTxn は、通す。
      if (this.faults.prepareReleasesLocks) this.releaseLocks(req.txn);
      if (this.faults.abortEndsTxn) {
        f.end = this.endTxn(req.txn, "commit").calls;
        this.dropRecords(lockIdOf(req.txn), -1);
      }
      for (const r of this.localIntents(req.txn)) this.dropAbortedIntent(r);
      f.queue = [...this.forwards(req.txn)];
    }
    const next = f.queue.shift();
    if (next) return wait({ kind: "peer", call: this.peer(next[0], "abort", { txn: req.txn, pieces: next[1] }) });
    if (f.end && f.end.length > 0) {
      const calls = f.end;
      f.end = [];
      return attempt({ kind: "peers", calls }, "endOut");
    }
    return done(undefined);
  }

  // ---- 手続き: anchor への照会 ----

  private queryTxnStep(f: TxnQueryFrame<{ txn: string; pushTo: Ts }>): Step<TxnStatus, TxnQueryFrame<{ txn: string; pushTo: Ts }>> {
    const req = f.req;
    if (f.waited) return done(this.decided(req.txn) ?? { status: "aborted" });
    const known = this.decided(req.txn);
    if (known) return done(known);
    const flight = this.inflight.get(req.txn);
    // push は c の決定前だけ受理する。決定後に受理しても c は動かず、読み手が intent を誤って無視する。
    if (flight && (!flight.decided || this.faults.pushAfterDecide)) {
      flight.pushed = Math.max(flight.pushed, req.pushTo);
      return done({ status: "pushed" });
    }
    if (flight) {
      f.waited = true;
      return wait({ kind: "flight", txn: req.txn }); // c の決定後は決着まで保留する。
    }
    // 記録がなく in-flight でもない。presumed abort を tombstone で確定させる。
    this.b.exec(`INSERT OR IGNORE INTO __txn(txn, status, done, at) VALUES (?, 'aborted', 1, ?)`, req.txn, this.deps.clock.now());
    return done(this.decided(req.txn)!);
  }

  private statusStep(f: TxnQueryFrame<{ txn: string; T?: Ts; why?: string }>): Step<TxnStatus, TxnQueryFrame<{ txn: string; T?: Ts; why?: string }>> {
    if (!f.waited) {
      f.waited = true;
      if (this.inflight.get(f.req.txn)) return wait({ kind: "flight", txn: f.req.txn });
    }
    // 鍵の決着は、確定の入口と同じ読み方で読む (outcomeOf)。記録した中止の理由と、次の番号が続いてよいかを運ぶ。1 シャードの確定の記録
    // (変更ログの行) を見ずに照会へ回すと、確定した鍵に、理由のない中止を書く。
    const known = this.outcomeOf(f.req.txn, f.req.T ?? null);
    if (known?.status === "committed") return done(known);
    if (known && known.reason !== null) return done({ status: "aborted", reason: known.reason, ...(known.retry ? { retry: true as const } : {}) });
    // 記録も実行もない鍵。Worker の要求は、範囲の移動による断りで、試みを始める前に終わっている (why)。その理由で中止を記録する。Worker は
    // 次の番号へ進み、送り直しは、この記録を越える。理由のない中止 (下の照会が書く) にすると、この鍵は、やり直せない中止になる。
    if (!known && f.req.why !== undefined && isRetryableCommitRefusal(f.req.why)) {
      const a = this.recordAbort(f.req.txn, f.req.why);
      if (a.ok) return done({ status: "committed", c: a.c });
      return done({ status: "aborted", reason: a.reason, ...(a.recorded === "retry" ? { retry: true as const } : {}) });
    }
    return tail(this.call("queryTxn", { req: { txn: f.req.txn, pushTo: 0 } }));
  }

  // ---- 手続き: 保守 ----

  /**
   * alarm の本体。phase 2 の再駆動と、取り残された intent の掃除を行う。
   * 未完了の仕事が残っていれば true を返す。呼び出し側 (DO の alarm) は true なら次の alarm を予約する。
   * 参加者の intent は、anchor が再起動で決着を送り損ねると読み手が来るまで残る。残った intent は変更ログの GC を止めるので、
   * 読み手を待たずにここで決着させる。
   */
  private redriveStep(f: RedriveFrame): Step<boolean, RedriveFrame> {
    const errors = (f.errors ??= []);
    if (f.last) {
      if (!f.last.ok) {
        f.more = true;
        const e = f.last.error;
        if (errors.length < 10) errors.push(String((e as Error)?.message ?? e).slice(0, 160));
      }
      f.last = undefined;
    }
    const guarded = (effect: Effect) => wait(this.call("guarded", { effect }), "last");
    f.txns ??= this.b.exec(`SELECT txn, c, participants FROM __txn WHERE status = 'committed' AND done = 0`);
    const r = f.txns.shift();
    if (r) {
      const shards = JSON.parse(r.participants as string) as string[];
      return guarded(this.call("phase2", { txn: r.txn as string, c: r.c as Ts, shards }));
    }
    // 子として受け取っている移動と、受け取り終えたが move-end を記録させていない移動を、終えるまで進める (決めたこと 4)。
    f.moves ??= this.childMoves();
    f.at ??= 0;
    if (f.at < f.moves.length) return guarded({ kind: "move", epoch: f.moves[f.at++]! });
    if (!f.orphans) {
      // 進行中の取引の intent には触れない。anchor がまだ決着を送っている最中かもしれないからである。
      const cutoff = physicalToTs(this.deps.clock.now() - ORPHAN_AGE_MS);
      f.orphans = this.b.exec(`SELECT DISTINCT txn, anchor FROM __intents WHERE prepare_ts < ?`, cutoff) as unknown as Intent[];
    }
    const o = f.orphans.shift();
    if (o) return guarded(this.call("orphan", { anchor: o.anchor, txn: o.txn }));
    const left = this.b.exec(`SELECT (SELECT count(*) FROM __intents) + (SELECT count(*) FROM __txn WHERE status = 'committed' AND done = 0) n`)[0]?.n as number;
    this.lastRedriveErrors = errors;
    return done(Boolean(f.more) || left > 0 || this.childMoves().length > 0);
  }

  /** 待ち 1 つを実行し、失敗しても、結果として返す。 */
  private guardedStep(f: GuardedFrame): Step<Outcome<unknown>, GuardedFrame> {
    if (!f.out) return attempt(f.effect, "out");
    return done(f.out);
  }

  /** 手続きの表。殻は、名前で手続きを引いて走らせる。 */
  readonly programs: { [N in keyof Sig]: Program<ShardKernel, Sig[N][0], Sig[N][1]> } = {
    schema: { step: this.schemaStep },
    reach: { step: this.reachStep },
    apply: { step: this.applyStep, exit: this.applyExit },
    catchUp: { step: this.catchUpStep },
    prepared: { step: this.preparedStep },
    settleAll: { step: this.settleAllStep },
    arrive: { step: this.arriveStep },
    toEpoch: { step: this.toEpochStep },
    pull: { step: this.pullStep },
    groups: { step: this.groupsStep },
    finishMove: { step: this.finishMoveStep },
    fetch: { step: this.fetchStep },
    receive: { step: this.receiveStep },
    drain: { step: this.drainStep },
    move: { step: this.moveStep },
    foreignLocks: { step: this.foreignLocksStep },
    lease: { step: this.leaseStep },
    locked: { step: this.lockedStep, exit: this.lockedExit },
    settle: { step: this.settleStep },
    exec: { step: this.execStep },
    execAuto: { step: this.autoStep, exit: this.autoExit },
    direct: { step: this.directStep, exit: this.autoExit },
    commitLocal: { step: this.commitLocalStep },
    prepare: { step: this.prepareStep },
    unchanged: { step: this.unchangedStep },
    refresh: { step: this.refreshStep },
    history: { step: this.historyStep },
    historyRead: { step: this.historyReadStep },
    syncSchema: { step: this.syncSchemaStep },
    commit: { step: this.commitStep, exit: this.commitExit },
    drive: { step: this.driveStep },
    phase2: { step: this.phase2Step },
    finalize: { step: this.finalizeStep },
    abort: { step: this.abortStep },
    queryTxn: { step: this.queryTxnStep },
    status: { step: this.statusStep },
    redrive: { step: this.redriveStep },
    guarded: { step: this.guardedStep },
    orphan: { step: this.orphanStep },
  };

  /** 分析パスへ渡す変更を読み出す。flushTs は未解決 intent の prepare_ts 未満に抑える。 */
  flush(req: { upTo?: Ts }): FlushRes {
    const minPrepare = this.b.exec(`SELECT min(prepare_ts) v FROM __intents`)[0]?.v as number | null;
    const now = this.issue();
    // 未解決の intent は、prepare_ts 以上のどこか (この flush の時刻以下のこともある) で確定する。flush 時刻をそれより前に抑えないと、
    // 後で届いた phase 2 の commit が flush 済みの範囲に入り、分析へ送られない (specs/m6_watermark.qnt の m6_red_resolved)。
    const resolved = minPrepare === null || this.faults.flushPastIntents ? now : minPrepare - 1;
    const limit = Math.min(req.upTo ?? now, resolved);
    const rows = this.logScan(`WHERE commit_ts > ? AND commit_ts <= ?`, [this.flushedTs, limit]);
    const entries = rows.map((r) => ({
      commitTs: r.commit_ts as Ts, txn: r.txn as string, changes: decode<Change[]>(r.blob as string),
    }));
    this.flushedTs = Math.max(this.flushedTs, limit);
    this.metaSet("flushed", this.flushedTs);
    return { flushTs: this.flushedTs, entries };
  }
}
