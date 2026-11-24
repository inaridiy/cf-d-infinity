import type {
  Change, CommitRes, Dep, ExecReq, ExecRes, GlobalIndexDef, LockOwner, Participant, Row, ShardApi, Span, TableDef, Ts, TxnLease, Value,
} from "../types";
import {
  ConflictError, LOCK_LEASE_SLACK_MS, LOCK_TTL_MS, MAX_WRITE_SET_BYTES, ReadTooOld, SqlError, isAskInterrupted, isMigrating, isRouteRefusal, isTableLocked, isWideSpan, isWriteOutsideClaim, spanCovers, tableLockOf, utf8Length,
} from "../types";
import { CAPTURE_TABLES, capturedChanges, captureDdl, decode, encode, encodeKey, imageAt, imageStatements, joinTerms, pkValues, q, scanList, tupleOfRow } from "../shard/rows";
import { decodeReturned, typedReadSql, type Tuple } from "../value";
import { DDL_WAIT_MS, type Catalog, type Prepared } from "../meta";
import { ALL_OBJECTS, applyParsed, objectKey, type Move, type OpenMove } from "../catalog";
import { hashKey, ownerOf, regionsOf, shardsOf, tokenOf, type Interval, type Routing } from "../routing";
import { type Runtime, sleep, systemRuntime } from "../runtime";
import { ident, parseStatements, text, type Node, type Params } from "../sql/cst";
import { keyString } from "../keys";
import { sha256Text } from "../sha256";
import { physicalToTs } from "../hlc";
import { SHARD_LIMITS, builtLimitOf, isShardLimit, withinShardLimits } from "../shard-limits";
import { scanColumns, scanFits, SCHEMA_STATEMENTS, findTable, fullScan, planStatement, type Plan, type PlanContext, type Reference, type Route, type Scan, type WriteTarget } from "../sql/plan";
import { sqlJs } from "../sql/scratch";
import { initStoredValue, storedValueReady } from "../sql/stored";
import { isInternalName, ONE_STATEMENT, parseDdl, type DdlMode, type ParsedDdl } from "../sql/ddl";
import { userObjects } from "../sql/resolve";
import { openScratch, ScratchDb, type Compiled } from "../sql/scratch";
import { groupSpan, rowSpan, scanSpans, statementSpans, tableSpan } from "./spans";
import { rowsOut } from "./results";

export interface Cluster {
  shard(id: string): ShardApi;
  catalog(): Promise<Catalog>;
  /**
   * 表定義の epoch が schema だったときの表定義に、いまの範囲表を合わせたスナップショット (meta.ts の catalogAt)。接続をまたぐ取引を、
   * その取引の表定義で組み立て直すのに使う (Txn.load)。
   */
  catalogAt(schema: number): Promise<Catalog>;
  /**
   * 表定義の遷移を開く (meta.ts の prepare)。basedOn は、呼び出し側が文を解釈した表定義の epoch で、最新と違えば `schema moved` で
   * 断られる。guard は、取引が読んだ表の DROP で、その取引が読んだ表である。waitUntil は、DDL の待ちの期限 (この Worker の時計の時刻)。
   */
  prepare(sql: string, opts: { guard?: string[]; waitUntil?: number }, basedOn?: number): Promise<Prepared>;
  /** 遷移を確定する。acks は prepared に ok と答えたシャード、at は index を公開する commit が運ぶ時刻 (meta.ts の commit)。 */
  commit(epoch: number, acks: string[], at?: Ts): Promise<Catalog>;
  /**
   * 遷移を取り消す。もう取り消されていれば (期限切れか、取り消させる手)、記録した理由を返す。wound は、fence の表の行ロックを持つ取引が
   * 取り消させる手である。答えの wound は、記録された abort がその手のものか、である。next は、Meta が取り消させる手の abort と同じ手で
   * 記録した、やり直しの prepare (をたどった先) の epoch で、まだ開いているときだけ付く (meta.ts の abort)。
   */
  abort(epoch: number, reason: string, wound?: boolean): Promise<{ reason: string; wound: boolean; next?: number }>;
  /** 開いている遷移の期限を延ばす。epoch は prepare の epoch。期限の長さを返す。 */
  renew(epoch: number): Promise<{ leaseMs: number }>;
  /**
   * 範囲の移動を開く (meta.ts の startMove。move-start を記録する)。同じ移動がもう開いていれば、その epoch を返す。表定義の遷移が
   * 開いていれば `schema busy`、重なる移動が開いていれば `split busy` で断られる。
   */
  startMove(move: Move): Promise<{ epoch: number; routing: Routing }>;
  /** 開いている移動 (move-start の後、move-end の前)。 */
  moves(): Promise<OpenMove[]>;
  allocate(table: string, n: number, min?: number): Promise<number>;
  /** 実時間、待ち、乱数、識別子の出どころ。なければ実物を使う。シミュレータのクラスタは、seed から決まる実装を持つ。 */
  runtime?: Runtime;
  /** このクラスタへつなぐ Db の、基準経路だけで実行する指定の既定。試験が使う。 */
  reference?: Reference;
  /** このクラスタへつなぐ Db の、欠陥を再導入するスイッチの既定。検査が欠陥を見つけるかを測る試験だけが使う。 */
  clientFaults?: ClientFaults;
  /** 行ロックの TTL (ms)。なければ LOCK_TTL_MS。試験が、短い TTL で流すのに使う。取引の lease の長さは、これの 1.5 倍になる。 */
  lockTtlMs?: number;
}

/** Worker の側の欠陥を再導入するスイッチ (シャードの側は types.ts の Faults)。検査が欠陥を見つけることを確かめる試験だけが使う。 */
export interface ClientFaults {
  /**
   * 2PC の ID に、続きの中身の指紋を付けず、取引の ID をそのまま使う (specs/m17_txn_id_reuse.qnt の m17_red_impl)。同じ baton の
   * 2 つの続きが 1 つの 2PC に混ざり、確定と答えた書き込みが消える。
   */
  commitIdIsTxn?: boolean;
  /** 書き出した取引を組み立て直すとき、表定義が変わっていても、新しい版を名乗らせる (モデル m13_red_repin)。 */
  repinOnRestore?: boolean;
  /** DDL を実行した batch も、競合したら頭からやり直す (モデル m13_red_retry_whole)。 */
  replayAcrossSchemaChange?: boolean;
  /** 取引が読んだ表を、書き込みを止めず、確かめずに DROP する (2026-11 までの挙動。モデル m14_red_no_lock と m14_red_no_check)。 */
  dropWithoutGuard?: boolean;
  /** 取引の中の DDL が、開いている取引を先に確定しない。取引の版はそのままである (モデル m13_red_pin_only)。 */
  noImplicitCommit?: boolean;
  /** 取引の中の DDL が、先の確定に失敗しても実行される (モデル m13_red_ddl_anyway)。 */
  ddlAfterFailedCommit?: boolean;
  /** 既存の行から作る index を、行を読んで項目を書く前に commit する (モデル m11_red_early_public、M21 の m21_red_early_commit)。 */
  publishBeforeBackfill?: boolean;
  /**
   * 表定義の遷移の確かめ (index の作成の行の走査、試し、取引が読んだ表の DROP の前の unchanged) を、シャードが prepare を適用する前に
   * 行う (M21 の m21_red_scan_early、m21_red_trial_early、m21_red_drop_check_early。段 3 まではあった scanBeforeLock の意味を広げた)。
   * 走査と unchanged は prepare の前の表定義の epoch を名乗り、試しは列を適用しないシャードで行う。prepared の ok は、その後で集める。
   */
  checkBeforePrepare?: boolean;
  /**
   * 1 つのシャード (範囲表の最後のシャード) の prepared を待たずに commit を記録させる (M21 の m21_red_early_commit、_trial_missing_ack、
   * _drop_missing_ack)。Meta の側の同じ名前のスイッチ (types.ts の Faults) と組で、Meta は ok の集合を確かめない。
   */
  commitWithoutAcks?: boolean;
  /** 既存の行から index を作るとき、行のないシャードの時計を公開の時刻に入れない (モデル m12_clock_red_skip_empty、M21 の m21_clock_red_skip_empty)。 */
  scanSkipsEmpty?: boolean;
  /** 取引が読んだ表を DROP する前の確認を、どのシャードでも、読んだ時刻ではなく確定の時刻から行う (モデル m14_red_commit_ts、M21 の m21_guard_red_commit_ts)。 */
  guardFromCommitTs?: boolean;
  /** 読みだけの取引は、ロックを取って最新を読んだ範囲があっても、COMMIT で検証せずにロックを手放して終える (モデル m9_red_ro_skip)。 */
  lockedReadsSkipValidation?: boolean;
  /** 同じ行への 2 回目の DML で、書き込みの since を 2 回目の F にする (モデル m9_red_second_f。守りの 1 つ目、Txn.buffer の min)。 */
  secondDmlNewSince?: boolean;
  /** 後の DML が同じ範囲を記録すると、前の DML が F で記録した範囲を捨てる (モデル m9_red_second_f。守りの 2 つ目、最初の F の範囲)。 */
  secondDmlNewSpanSince?: boolean;
  /**
   * どの要求も、表定義の全体 (どれかの DDL が最後に確定した epoch) に頼る (段 3 の形を、commit だけで進めたもの。M24 の m24_red_global と
   * m24_red_global_commit_only)。関係のない表の DDL が確定すると、開いている取引が全部古くなる。
   */
  globalSchemaEpoch?: boolean;
  /** view を名指す文の要求が、view にだけ頼り、その元の表に頼らない (M24 の m24_red_view)。元の表を作り直した後も、古い計画の読みが通る。 */
  viewDepsOnly?: boolean;
  /**
   * 書き込みの要求と、書いた取引の COMMIT が、書く表にだけ頼り、文が読んだ表に頼らない (M24 の m24_red_read_deps)。読んだ表の形が
   * 変わった後も、古い計画の書き込みが通る。
   */
  writeDepsOnlyWritten?: boolean;
  /**
   * 表定義の全体の epoch が変わっていたら、取引を続けさせない (段 3 の形。M24 の m24_red_global の Worker の側)。接続をまたぐ取引を
   * 組み立て直すときに失敗させ (Txn.load)、範囲の移動で断られた文の範囲表を取り替えない (Txn.reroute)。
   */
  doomOnSchemaChange?: boolean;
  /**
   * 行ロックを持つ取引の文が、その表の書き込み禁止に当たっても、DDL を取り消させず、禁止が解けるのを待つ (M24 の m24_lock_red_no_wound、
   * m24_retry_red_no_wound)。DDL は、取引のほかのシャードの行ロックを待っているので、取引の文は、DDL の待ちの期限まで待たされる。
   */
  noWound?: boolean;
  /**
   * DDL を進める側が、ロックを持つ取引に取り消させられた DDL を、やり直さない (やり直しを入れる前の形。M24 の m24_retry_red_no_retry)。
   * 取引の行が 2 つのシャードにあると DDL が失敗し、1 つのシャードにあると通る。
   */
  noRetryAfterWound?: boolean;
  /** 取り消させられた DDL をやり直すたびに、DDL の待ちの期限を数え直す (M24 の m24_retry_red_restart)。DDL が、始めてから 5 秒を過ぎても終わらない。 */
  retryRestartsBudget?: boolean;
  /**
   * 取り消させられた DDL のやり直しが、取り消された試みで集めた ok を使い続ける (M24 の m24_retry_red_same_epoch)。その ok を答えた
   * シャードには、やり直しの prepare を適用させない。そのシャードの確かめ (CHECK の試し) は、取引がその後に書いた行を見ていない。
   */
  retrySameEpoch?: boolean;
  /**
   * 取引の lease の延長を、renew ではなく、書いた行のロックを取り直す要求で済ませる (M25 の m25_red_regrant)。期限で切れた後に、別の接続が
   * 書いた行のロックを、取引が取り直す。取引の COMMIT は検証で競合になるが、それまで、ほかの書き込みを待たせる。
   */
  renewRelocks?: boolean;
  // ---- Worker の文と範囲表 (docs/design-refresh-across-move.md の「3 回目の実装の規則」の不変条件 A、モデル M23f、M19、M23i) ----
  /**
   * 要求の claim (と、要求が運ぶ epoch と頼るもの) を、文の試みのスナップショットではなく、送るときの取引のスナップショットで作り、
   * 送る前に確かめない (M23f の m23f_red_claim_at_send。2026-11-17 までの形)。宛先は、試みのスナップショットのままである。試みの途中で
   * 取引の範囲表が取り替わると、送り直す要求の claim の和が、文の区間を覆わない (動いた区間を、誰にも尋ねない)。
   */
  claimAtSend?: boolean;
  /**
   * 送る前の確かめを、送り直しの前にだけ行う (M23f の m23f_red_resend_only)。同じ試みが、同じシャードへ同じ文をまだ送っていなければ、
   * 確かめずに、送るときの取引のスナップショットで claim を作る。
   */
  recheckResendsOnly?: boolean;
  /**
   * 文を計画し直すとき、前の試みが受け取った答えを残し、同じシャードへの同じ要求には、送らずにその答えを使う (M23f の
   * m23f_red_keep_answers)。2 つのスナップショットの答えが、1 つの文の答えに混ざる。Txn.statement の計画し直しにだけ効く。
   */
  keepAnswersOnReplan?: boolean;
  /**
   * 応答を待つ間に取引の読み取り時刻 T が進んでも、古い T の答えを読み直さずに使う (M19 の m19_red_mixed_t)。T を進める確かめは、
   * その答えの範囲を見ていない。1 つの文の答えに、違う時刻の行が混ざる。
   */
  keepStaleAnswer?: boolean;
  /**
   * 読んだ範囲を、確かめ (T を進める refresh、確定の検証、取引が読んだ表の DROP の前の確かめ) に送るときに、いまの範囲表の持ち主へ
   * 分け直さず、読んだシャードへ送る (M23i の m23i_red_no_rehome。2026-11-17 までの形)。範囲を渡したシャードは `not owner` で断る。
   * 断られた確定は、範囲表を取り直してやり直さない。
   */
  noRehome?: boolean;
  // ---- 溜めた書き込みの宛先 (docs/design-refresh-across-move.md の「Worker 側の残り (2026-11-17)」の 1、モデル M23k) ----
  /**
   * 溜めた書き込みを、答えたシャードごとに持ち、取引の範囲表を取り替えるとき (Txn.follow) にだけ、新しい持ち主へ分け直す
   * (M23k の m23k_red_at_follow)。savepoint の写しと baton の書き出しは、写したときのシャードを持ったまま残る。`ROLLBACK TO` の後と、
   * baton で組み立て直した後 (follow を通らない) の文の overlay と確定の参加者が、動いた行の書き込みを、手放したシャードのものとして持つ。
   */
  writesByShard?: boolean;
  /**
   * 溜めた書き込みを、答えたシャードごとに持ち、確定のときだけ、取引の範囲表の持ち主へ分け直す (M23k の m23k_red_commit_only)。範囲表を
   * 取り替えた後の文の overlay が、動いた行の自分の書き込みを落とす。
   */
  rehomeAtCommitOnly?: boolean;
  /**
   * 分け直した書き込み (確定の参加者が、答えたシャードと違う) の確かめの下限 (since) を、分け直した時刻にする (M23k の m23k_red_since)。
   * 取引の T から移動までの、前の持ち主での別の接続の書き込みを、新しい持ち主の検証が見ない。
   */
  rehomedWriteFromNow?: boolean;
  /**
   * 書き込みを溜める前の確かめ (Txn.wrote と Txn.indexWrite の assertCurrent) をしない。行ごとに溜める形では、それだけでは欠陥でない
   * (M23k の m23k_green は、この確かめなしで確かめた)。シャードごとに溜める形 (writesByShard) と組で、M23k の m23k_red_no_buffer_check になる
   * (範囲表が取り替わった後に届いた書き込みの応答が、手放したシャードの鍵で溜まる)。
   */
  noBufferCheck?: boolean;
  // ---- やり直しの期限 (同じ節の 3、モデル M23m) ----
  /**
   * 範囲の移動による断りでのやり直しを、期限ではなく回数で抑える (REROUTES と REPLANS。2026-11-18 までの形、M23m の m23m_red_count と
   * m23m_red_count_migrating)。取引の文と確定は、受け取り中の `migrating` をやり直さず、より新しい範囲表のない断りも、そのまま返す。
   * autocommit の文は、どの断りも、競合と同じ回数 (retries) で数える。
   */
  rerouteCount?: boolean;
  /** 新しい範囲表のない断り (受け取り中の `migrating` など) の後、待たずに尋ね直す (M23m の m23m_red_spin)。 */
  retryWithoutProgress?: boolean;
  // ---- 1 つの取引の文を並べる (同じ節の 5) ----
  /** 1 つの取引 (か接続) の利用者の文を、受け取った順に並べず、並べて実行する (2026-11-18 までの形)。 */
  overlapStatements?: boolean;
  // ---- 行ロックを失った取引の COMMIT (同じ節の 4、未解決の問題 59、モデル M24d) ----
  /**
   * COMMIT が書き込み禁止だけで断られても、DDL を取り消させず、取引を競合で失敗させる (2026-11-18 までの形。M24d の m24d_red_today、
   * WOUND_COMMIT = 0)。書いたときのロックを 1 つでも持ち続けた取引が、DDL のために失敗する。
   */
  commitNoWound?: boolean;
  /**
   * COMMIT が書き込み禁止だけで断られたら、DDL を取り消させず、禁止が解けるのを待ってからやり直す (M24d の m24d_red_wait、
   * WOUND_COMMIT = 2)。DDL は取引のほかのシャードのロックを待つので、互いに DDL の待ちの期限まで待ち、DDL が SQLITE_BUSY になる。
   */
  commitWaitsFence?: boolean;
  /**
   * 確定のやり直しを、最初の試みと同じ 2PC の ID で行う (やり直しの回数を指紋に入れない。M24d の m24d_red_same_id、NEW_ID を外す)。
   * DDL を取り消させただけでは中身が変わらないので、anchor は、同じ ID の、記録した中止を答える。
   */
  retrySameCommitId?: boolean;
  // ---- 確定の再送と、取引の home (docs/design-refresh-across-move.md の 66、モデル M23q) ----
  /**
   * anchor を、取引の home ではなく、試みごとに、そのときの参加者から選ぶ (2026-11-24 までの形。M23q の m23q_red_anchor_moves)。範囲表の
   * 違う送り直しは、別の anchor に尋ね、そこには記録がない。
   */
  anchorFromParticipants?: boolean;
  /**
   * 確定の鍵の指紋を、範囲表に依る中身 (参加者ごとの書き込みと範囲) から作る (2026-11-24 までの形。M23q の m23q_red_fp_routing)。
   * 範囲表の違う送り直しの鍵に、記録がない。
   */
  commitIdByPlacement?: boolean;
  /**
   * 確定の鍵に、実行ごとに違う印を入れる (M23q の m23q_red_unique と m23q_red_unique_cont2)。送り直しが記録に当たらず、確定した版と
   * 競合し、失敗を答えた続きを確定させる。
   */
  commitIdPerExecution?: boolean;
  /**
   * 記録をたどる 1 歩ごとに、文の期限を見る (M23q の m23q_red_rec_deadline)。確定の記録の手前で SQLITE_BUSY を答える。
   */
  recordStepsCountDeadline?: boolean;
  /**
   * 範囲の移動で断られた 1 シャードの確定が、記録のない番号を飛ばして、次の番号へ進む (M23q の m23q_local_red_skip)。送り直しが、
   * 飛ばした番号で別の試みを始める。
   */
  localMovedSkipsNumber?: boolean;
  /**
   * 参加者が 1 つなら、home でなくても、そのシャードの 1 シャードの確定にする (2026-11-24 までの形。M23q の m23q_local_red_away)。
   * home の外の確定は、home に記録を残せない。
   */
  commitLocalAwayFromHome?: boolean;
  // ---- 文の期限を、どこで切るか (docs/design-refresh-across-move.md の「期限と入口の尋ね直し (2026-11-18)」の 2、モデル M23p の CUT) ----
  /**
   * Worker が、文の期限に、待っている要求を捨てて SQLITE_BUSY で終える (M23p の CUT = 1、M23m の expire)。要求は期限の残り (StatementLeft) を
   * 運ばない。捨てた要求は、シャードでは続き、SQLITE_BUSY と答えた文の書き込みが後で適用され (m23p_auto_red_cut)、取引の ROLLBACK の後に
   * 行ロックを取り (m23p_lock_worker_cut)、COMMIT が後で確定する (m23p_commit_red_cut)。設計の文書の仮の名前は workerCutsWaits である。
   */
  workerCutsWait?: boolean;
  /**
   * autocommit の文を取引として実行するとき (Db.transaction の outer)、中の文と中の確定が、外の文の期限ではなく、自分の期限 (始めてから 5 秒)
   * を持つ (M23p の KIND 4 で SHARED = false、m23p_auto2_red_fresh_deadline)。外の文の期限の後に、やり直しを決め、文が 5 秒より長く掛かる。
   */
  innerCommitOwnDeadline?: boolean;
  // ---- 行ロックを取って読んだ範囲の分け直し (docs/design-refresh-across-move.md の「不変条件 F の残り」の「Worker の側の規則 (M23o)」) ----
  /**
   * 2026-11-18 までの形 (M23o の m23o_red_today)。行ロックを取って読んだ範囲 (since のある範囲。悲観の取引の書き込みの範囲も) を分け直さず、
   * 読んだシャードに残す。範囲表を取り替えるところ (Txn.follow、T を進める確かめの取り替え) と、より新しい範囲表のない確定の断り
   * (Txn.retryCommit) は、そういう範囲が動いていれば、競合で断る (Txn.assertInPlace の範囲の条件)。誰も書いていなくても、分割だけで、
   * 分割の前に動く行をロックを取って読んだ取引の文と COMMIT が失敗する。
   */
  refuseMovedLockedRead?: boolean;
  /**
   * 行ロックを取って読んだ範囲を、読んだシャードと別の持ち主へ分け直すとき、確かめの下限 (since) を落とす (M23o の m23o_red_since_t)。
   * シャードは窓を取引の T から始める (since ?? T) ので、取引が T を決めた後、ロックを取る前に別の接続が書いた行を、競合に数える。
   * 範囲には、落とした since の代わりに、そのときの T を載せる (行ロックを取って読んだ範囲であることは残す。確定の検証と、検証で
   * ロックを手放すことは、それで決まる)。
   */
  dropSinceOnRehome?: boolean;
  /**
   * 行ロックを取って読んだ範囲を、使うたび (確定の試み、T を進める確かめ) ではなく、範囲表を取り替えるとき (Txn.follow) にだけ、いまの
   * 持ち主へ分け直す (M23o の m23o_red_at_follow の、範囲の側。溜めた書き込みの側は M23k の writesByShard)。follow を通らない取引 (Hrana の
   * baton で組み立て直した取引) と、取り替えた後に届いた応答の範囲が、手放したシャードのものとして残り、確定が `not owner` で断られ続ける。
   */
  rehomeOnlyAtFollow?: boolean;
  /**
   * 範囲表を取り替えるとき (Txn.follow)、行ロックを取って読んだ範囲が動いたシャードを、延長と unlock の宛先 (Txn.lockShards) から外し、
   * 新しい持ち主で置き換える (M23o の m23o_red_replace_targets)。pull の応答が飛んでいる間の延長は、via のない要求として子に届き、子は、
   * それを先に届いた転送として覚えない (kernel.ts の forwardArrived)。届いたロックは、取引が働いている間に、最初の lease で切れる。
   */
  replaceParentInLockShards?: boolean;
}

/**
 * 要求に載せる、文の期限 deadline までの残り (StatementLeft。M23p の CUT = 2)。期限のない要求と、欠陥のスイッチ workerCutsWait (期限を Worker で
 * 切る形。残りを運ばない) では、何も載せない。
 */
function leftOf(db: Db, deadline: number | null): { left?: number } {
  if (deadline === null || db.faults.workerCutsWait) return {};
  return { left: Math.max(0, deadline - db.rt.now()) };
}

/**
 * 要求の答え p を待つ。Worker は、どの要求の答えも待つ (M23p の CUT = 2。期限は、シャードが、要求の運ぶ残りで切る)。欠陥のスイッチ
 * workerCutsWait だけが、期限 deadline に、待ちを捨てて SQLITE_BUSY で終える (捨てた要求は、シャードで続く)。
 */
function cutAtDeadline<T>(db: Db, p: Promise<T>, deadline: number | null, what = "statement"): Promise<T> {
  if (deadline === null || !db.faults.workerCutsWait) return p;
  return new Promise<T>((resolve, reject) => {
    const timer = db.rt.after(Math.max(0, deadline - db.rt.now()), () => reject(new StatementBusy(what)));
    p.then((v) => {
      db.rt.cancel(timer);
      resolve(v);
    }, (e: unknown) => {
      db.rt.cancel(timer);
      reject(e);
    });
  });
}

/**
 * 試験が数える、Worker の文の計画し直しと、読んだ範囲の分け直しの数。処理は、これを読まない。
 *   rerouted   シャードに範囲の移動で断られて (`not owner`)、捨てた試み
 *   replanned  送る前の確かめで、取引のスナップショットが試みのものでなくなっていて、捨てた試み (Replan)
 *   rehomed    確かめと確定に送るときに、読んだシャードとは別の持ち主へ分け直した範囲
 */
export const routingStats = { rerouted: 0, replanned: 0, rehomed: 0 };

/**
 * 文の 1 回の試み (docs/design-refresh-across-move.md の「3 回目の実装の規則」の不変条件 A、specs/m23f_statement_snapshot.qnt)。
 * 1 回の試みは、スナップショット (表定義と範囲表) を 1 つ持つ。文の計画も、宛先も、どの要求の claim も、要求が運ぶ epoch と頼るものも、
 * 書いた行の置き場所も、これで決まる。取引のスナップショット (Txn.catalog) は、試みの途中で取り替わることがある。同じ取引の別の文
 * (計画の途中の読み、並べて流した文) が範囲の移動で断られたときと、T を進める確かめか確定が断られたときである。取引は、要求を送る前に
 * 毎回 (最初の送信の前にも)、自分のスナップショットが試みのものであることを確かめ、違えば、試みを捨てて文を計画し直す (Replan)。
 * 捨てた試みの答えは、1 つも使わない。
 * 2026-11-17 までは、宛先を、文を実行し始めたときの取引の範囲表で決め、claim を、送るたびに、そのときの取引の範囲表で作っていた。
 * 途中で範囲表が取り替わると、送り直す要求の claim が狭くなり、動いた区間の行が、どのシャードからも返らなかった
 * (test/wide-read-resent-after-concurrent-reroute.test.ts)。
 * 取引でない読み (ReadScope) のスナップショットは変わらないので、試みは 1 つで、確かめは要らない。
 */
export class Attempt {
  /** この試みが送った要求 (シャードと文)。欠陥のスイッチ recheckResendsOnly だけが使う。 */
  readonly sent = new Set<string>();
  /** この試みが受け取った答え (answers) と、前の試みから残した答え (kept)。欠陥のスイッチ keepAnswersOnReplan だけが使う。 */
  readonly answers = new Map<string, ExecRes>();
  constructor(readonly cat: Catalog, readonly kept: ReadonlyMap<string, ExecRes> | null = null) {}
  /** 要求を送ったことを覚える。スイッチが入っていなければ、何もしない。 */
  note(faults: ClientFaults, shard: string, req: Pick<ExecReq, "sql" | "params">): void {
    if (faults.recheckResendsOnly) this.sent.add(requestKey(shard, req));
  }
}

/** 試みが送る要求の名前 (Attempt.sent と Attempt.answers の鍵)。 */
const requestKey = (shard: string, req: Pick<ExecReq, "sql" | "params">): string => `${shard}\0${req.sql}\0${encode(req.params)}`;

/**
 * 取引のスナップショットが、文の試みの途中で取り替わった。試みを捨てて、文を、いまのスナップショットで計画し直す (Attempt)。
 * 受けるのは、取引の文を計画するところ (Txn.statement と Db.attemptStatement。Txn.reroute を通る) である。試みを捨てる回数の上限
 * (REPLANS) を超えたときと、文の外の読み (index を作る取引) では、やり直せる競合として呼び出し側へ届く。
 */
export class Replan extends ConflictError {
  constructor() {
    super("the range table changed while this statement was running; run the statement again");
    this.name = "Replan";
  }
}

/** 要求には載せない、要求が頼るものの材料 (depsOf)。 */
export interface Reliance {
  /** 書き込みの epoch で頼る表。要求が書く表と、文が INDEXED BY で index を名指す表。 */
  write?: readonly string[];
  /** 文が名指す view (view を通して読む view も)。 */
  views?: readonly string[];
}

/**
 * 要求が頼る表定義のもの (ExecReq.deps。docs/design-catalog-epoch.md の「表ごとの epoch」の「規則」)。要求の範囲と書き込みが名指す表と、
 * 文が名指す view を、要求を計画したスナップショット cat の epoch で運ぶ。書く表と、index を名指す表は書き込みの epoch、ほかは読みの
 * epoch である。view を通る読みは、走査の範囲が元の表を名指すので、元の表にも頼る。
 * スナップショットが知らない名前 (どの表を読むか分からない範囲の "*") は、表定義の全体に頼る。
 */
export function depsOf(cat: Catalog, faults: ClientFaults, spans: readonly Span[], rely: Reliance = {}, writes: readonly Pick<Change, "table">[] = []): Dep[] {
  const write = new Set<string>();
  for (const t of rely.write ?? []) write.add(objectKey(t));
  for (const w of writes) write.add(objectKey(w.table));
  const views = new Set((rely.views ?? []).map(objectKey));
  const tables = new Set<string>();
  // 欠陥のスイッチ viewDepsOnly: view を名指す文は、元の表に頼らない。writeDepsOnlyWritten: 書く要求は、読む表に頼らない。
  if (!(faults.viewDepsOnly && views.size > 0) && !(faults.writeDepsOnlyWritten && write.size > 0)) for (const s of spans) tables.add(objectKey(s.table));
  for (const t of write) tables.add(t);
  const out: Dep[] = [];
  let all = faults.globalSchemaEpoch === true;
  for (const name of tables) {
    const o = cat.objects[name];
    if (!o || name === ALL_OBJECTS) all = true;
    else out.push(write.has(name) ? { name, epoch: o.write, write: true } : { name, epoch: o.read });
  }
  for (const name of views) {
    const o = cat.objects[name];
    if (!o) all = true;
    else if (!tables.has(name)) out.push({ name, epoch: o.read });
  }
  if (all) out.push({ name: ALL_OBJECTS, epoch: cat.schema });
  return out;
}

/** 取引の表定義 (cat) に、新しいスナップショット (fresh) の範囲表と、その epoch を合わせる。表定義と、ものの epoch は、取引のままである。 */
function withRouting(cat: Catalog, fresh: Catalog): Catalog {
  const { open: _o, aborted: _a, ...kept } = cat;
  return {
    ...kept, routing: fresh.routing, epoch: fresh.epoch,
    ...(fresh.open ? { open: fresh.open } : {}), ...(fresh.aborted ? { aborted: fresh.aborted } : {}),
  };
}

/** シャードへ送る文の、Worker が決める部分。時点、因果トークン、頼るもの、epoch、overlay は、送るときに足す。rely は送らない。 */
type Outgoing = Omit<ExecReq, "T" | "minTs" | "deps" | "epoch" | "overlay"> & { rely?: Reliance };

/**
 * 取引が、あるシャードで読んだ範囲と、その時刻。表を消す前の確認に使う (Db.changeSchema の mode guard)。
 * from は、そのシャードがこの範囲の変更を確かめてよい最初の時刻である。読んだ時刻、ただし同じ取引がそこへ書いたなら確定の時刻。
 * どちらも、そのシャードが見た時刻である (読みの要求が運ぶ時刻、確定の phase 2 が運ぶ時刻)。
 */
export interface ReadRecord {
  shard: string;
  spans: Span[];
  from: Ts;
}

/** 表定義を変える文を含むか。読めない文は、含まないものとして扱う (実行すれば、その誤りが返る)。 */
export function changesSchema(sql: string): boolean {
  try {
    return parseStatements(sql).some((s) => SCHEMA_STATEMENTS.has(s.type));
  } catch {
    return false;
  }
}

/** 接続をまたいで渡された token を時刻にする。時刻として読めない値は「何も見ていない」として扱う。 */
export function cleanToken(token: unknown): Ts {
  return typeof token === "number" && Number.isSafeInteger(token) && token > 0 ? token : 0;
}

const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER);

export class QueryResult {
  constructor(
    readonly columns: string[],
    /** 型のある値 (bigint は INTEGER、number は REAL)。Hrana と Worker の中の計算が使う。 */
    readonly values: Value[][],
    readonly changes = 0,
    readonly lastInsertRowid: bigint | null = null,
    /** 読み取りの T、または autocommit の commit 時刻。 */
    readonly ts?: Ts,
  ) {}
  /**
   * 列名で引ける行。同名の列は後の列が勝つ。値は D1 と同じ形で、INTEGER は JS の数である (src/client/results.ts の intMode "number"。
   * JS の数で正確に表せない INTEGER は誤りにする)。入口は、利用者の選んだ intMode で rowsOut を呼ぶ。
   */
  get rows(): Row[] {
    return rowsOut(this.columns, this.values, "number");
  }
}

/**
 * やり直してよい失敗か。シャードが「何も書かずに断った」と分かるものだけを数える。
 * 基盤が返す一時的な失敗 (`retryable` の付いた例外) は数えない。要求がシャードに届いて実行された後で応答だけが
 * 失われた場合もあり、autocommit の書き込みや 1 シャードの commit をやり直すと、同じ変更が 2 回入る。
 */
const isRetryable = (e: unknown) =>
  e instanceof ConflictError || e instanceof ReadTooOld ||
  /^(conflict|read too old|not owner|migrating|upgrading):/.test((e as Error)?.message ?? "");

/** 区間 x の全体が、区間の組 parts (重ならない) の和に入るか。 */
function covered(x: Interval, parts: Interval[]): boolean {
  let at = x.start;
  for (const p of [...parts].sort((a, b) => a.start - b.start)) {
    if (p.end <= at) continue;
    if (p.start > at) return false;
    at = p.end;
    if (at >= x.end) return true;
  }
  return false;
}

/** 区間の組 a と b の、重なる部分。始まりの順に返す。 */
function intersect(a: readonly Interval[], b: readonly Interval[]): Interval[] {
  const out: Interval[] = [];
  for (const x of a) {
    for (const y of b) {
      const start = Math.max(x.start, y.start);
      const end = Math.min(x.end, y.end);
      if (start < end) out.push({ start, end });
    }
  }
  return out.sort((p, q) => p.start - q.start);
}
const tokensIn = (xs: readonly Interval[]): number => xs.reduce((n, x) => n + (x.end - x.start), 0);

/**
 * 読んだ範囲 recorded (読んだシャードごと) を、範囲表 routing の持ち主ごとに分け直す (docs/design-refresh-across-move.md の
 * 「3 回目の実装の規則」の不変条件 A の規則 5、M23i の REHOME)。範囲は、答えたシャードのものとして記録されている。記録した後で区間が
 * 別のシャードへ動くと、渡したシャードは、その範囲の確かめを `not owner` で断る。確かめに答えられるのは、いまの持ち主である。
 *   主キーと shard key の範囲: shard key の持ち主へ。
 *   全表の範囲: 読んだときの claim (読んだシャードが、そのときの範囲表で持っていた区間) を、いまの持ち主ごとに切り直す。読んだ
 *     シャードが、いまも claim の全部を持っていれば、そのまま残す。claim のない全表の範囲と、切り直した claim が元の claim を
 *     覆わない範囲 (範囲表に持ち主のない区間がある) は、読んだシャードに残す (そのシャードが断る)。
 *   行ロックを取って読んだ範囲 (since のある範囲。悲観の取引の書き込みの範囲も): 上と同じに分け直し、since をそのまま運ぶ
 *     (docs/design-refresh-across-move.md の「不変条件 F の残り」の「Worker の側の規則 (M23o)」の 2、specs/m23o_rehome_locked_reads.qnt
 *     の AT_USE と SINCE = 0)。検証の窓は、取引の T ではなく F (since) から始まる。新しい持ち主は、窓 (since, いま] を確かめ、窓の下限が
 *     受け持ち始めた時刻より前なら、その部分を前の持ち主に尋ねる (kernel.ts の windowsOf と checkAsks。不変条件 B と D の窓を、since から
 *     始める)。運ばれた行ロックは、求めも信じもしない (M23o の CHECK = 1)。行ロックは、行と一緒に新しい持ち主へ動く (不変条件 F の
 *     シャードの側) が、確かめは、ロックに頼らない。
 *     2026-11-18 までは、分け直さずに読んだシャードに残し、範囲表を取り替えるところ (Txn.follow) が、そういう範囲が動いていれば競合で
 *     断った (欠陥のスイッチ refuseMovedLockedRead。M23o の m23o_red_today)。
 * どの範囲の窓も、受け持ち始めた時刻より前から始まれば、いまの持ち主が前の持ち主に尋ねる (不変条件 B と D)。所有を、取引の T でも
 * since でも断らない (kernel.ts の assertOwned)。
 * 何も動いていなければ、recorded をそのまま返す (要求の中身も、送る順も変えない)。moved は、持ち主が変わった範囲の数、sources は、
 * 持ち主ごとの、範囲を読んだシャードである (読んだシャードごとに持つ view の名前を、範囲と一緒に運ぶのに使う)。
 * o は、欠陥のスイッチの形だけが使う (RehomeOptions)。
 */
export function rehomeSpans(routing: Routing, recorded: ReadonlyMap<string, Span[]>, o: RehomeOptions = {}): { spans: ReadonlyMap<string, Span[]>; moved: number; sources: Map<string, Set<string>> } {
  const spans = new Map<string, Span[]>();
  const sources = new Map<string, Set<string>>();
  let moved = 0;
  const put = (to: string, s: Span, read: string) => {
    const list = spans.get(to);
    if (list) list.push(s);
    else spans.set(to, [s]);
    const from = sources.get(to) ?? new Set<string>();
    sources.set(to, from.add(read));
  };
  for (const [read, list] of recorded) {
    const mine = regionsOf(routing, read);
    // 範囲 x を、持ち主 to のものにする。欠陥のスイッチ dropSinceOnRehome は、別の持ち主へ移す、行ロックを取って読んだ範囲を書き換える。
    const home = (to: string, x: Span) => put(to, to !== read && x.since !== undefined && o.relabel ? o.relabel(x) : x, read);
    for (const s of list) {
      // 欠陥のスイッチ refuseMovedLockedRead と rehomeOnlyAtFollow: 行ロックを取って読んだ範囲を、読んだシャードに残す。
      if (s.since !== undefined && o.keepLocked) {
        put(read, s, read);
        continue;
      }
      if (!isWideSpan(s)) {
        const to = ownerOf(routing, (s as { sk: string }).sk);
        if (to !== read) moved++;
        home(to, s);
        continue;
      }
      if (s.claim === undefined || s.claim.every((x) => covered(x, mine))) {
        put(read, s, read);
        continue;
      }
      const parts = shardsOf(routing).flatMap((to) => {
        const claim = intersect(s.claim!, regionsOf(routing, to));
        return claim.length > 0 ? [{ to, claim }] : [];
      });
      if (tokensIn(parts.flatMap((p) => p.claim)) !== tokensIn(s.claim)) {
        put(read, s, read);
        continue;
      }
      moved++;
      for (const p of parts) home(p.to, { ...s, claim: p.claim });
    }
  }
  return moved === 0 ? { spans: recorded, moved, sources } : { spans, moved, sources };
}

/** rehomeSpans の、欠陥のスイッチの形 (ClientFaults の M23o の節)。どれもなければ、決めた規則のとおりに分け直す。 */
export interface RehomeOptions {
  /** 行ロックを取って読んだ範囲を、分け直さず、読んだシャードに残す (refuseMovedLockedRead。rehomeOnlyAtFollow の、使うときの分け直し)。 */
  keepLocked?: boolean;
  /** 行ロックを取って読んだ範囲を、読んだシャードと別の持ち主へ移すとき、範囲を書き換える (dropSinceOnRehome)。 */
  relabel?: (s: Span) => Span;
}

/** 1 回の採番 (Db.nextId)。終わりが end のブロックから、first から n 個を取った。戻したら returned を付ける。 */
interface Allocation {
  table: string;
  first: number;
  n: number;
  end: number;
  returned?: true;
}

/**
 * 文の 1 回の試みが採番した番号 (計画書の未解決の問題 50。不変条件: 採番した rowid は、どの接続にも 1 度しか配らない)。
 * 試みを捨てるか、試みが失敗すると、Db.giveBack がこの番号を戻す (SQLite も、失敗した INSERT の rowid を使わない)。
 * 戻すのは、ブロックの次の番号が、まだその採番の直後にあるときだけである。同じブロックを共有する別の接続 (worker.ts の sharedIds) が
 * 後から取っていれば、戻さずに飛ばす。前は、試みの前のブロックの控えに戻していたので、その間に別の接続が取った番号を、もう一度配った。
 * 入れ子の試み (計画の途中の読み、INSERT … SELECT が分けた文、取引として計画し直した文) の採番は、外の試みの控えにも入る。
 * 外の試みが失敗すれば、中の試みが採番して使わなかった番号も戻せる。1 つの採番は 1 度しか戻さない (returned)。
 */
export class Taken {
  readonly list: Allocation[] = [];
  constructor(private readonly outer: Taken | null = null) {}
  add(a: Allocation): void {
    this.list.push(a);
    this.outer?.add(a);
  }
}

/**
 * 文の結果の lastInsertRowid (docs/sql-language.md の「lastInsertRowid」、計画書の未解決の問題 46)。文が最後に入れた行の rowid で、
 * 行を入れなかった文は null である。どの経路の結果も、ここだけで決める。
 * inserted は、文が入れた行を、SQLite が入れた順に並べたものである。文を実行した SQLite の捕捉が記録する (シャードの ExecRes.inserted、
 * Worker の SQLite の rows.ts の capturedChanges)。REPLACE で入れ直した行は入り、UPSERT の DO UPDATE で更新した行と、OR IGNORE が
 * 入れなかった行は入らない。SQLite の last_insert_rowid と同じである。
 * 前は経路ごとに数えていた。基準経路は Worker の SQLite の last_insert_rowid() を読み、捕捉の印の INSERT の rowid (1) や、TEXT の
 * 主キーの表の隠れた rowid を返した。シャードへ送る経路は、計画が VALUES の最後の行の rowid を返し、DO UPDATE で更新しただけの行も
 * 入れたことにした。利用者が明示した rowid 0 は null にしていた。
 * rowid が行のキーでない表 (INTEGER PRIMARY KEY でない主キーの表) の行は、rowid を返さない。D∞ の行は、そういう rowid を持たない。
 */
export function lastInsertRowid(cat: Catalog, inserted: readonly Pick<Change, "table" | "pk">[]): bigint | null {
  const last = inserted.at(-1);
  if (!last) return null;
  const def = cat.tables[last.table];
  if (!def || (def.rowidAlias === null && !def.implicitRowid)) return null;
  const id = pkValues(last.pk)[0];
  return typeof id === "bigint" ? id : null;
}

/**
 * 宛先ごとに分けて実行した文の、入れた行を、文の VALUES の順に並べる (lastInsertRowid に渡す)。宛先の中の順は、そのシャードの
 * SQLite が入れた順である。宛先の VALUES の行 (WriteTarget.rows) に、入れた行を前から当てて、VALUES の中の位置を知る。
 * 同じ主キーの行が 2 つあれば (OR IGNORE が 2 つ目を入れない)、先の行に当てる。行を知らない宛先 (UPDATE、DELETE) は、送った順に並べる。
 */
function valuesOrder(parts: readonly { rows?: WriteTarget["rows"]; inserted: readonly Pick<Change, "table" | "pk">[] }[]): Pick<Change, "table" | "pk">[] {
  const placed: { at: number; seq: number; row: Pick<Change, "table" | "pk"> }[] = [];
  for (const part of parts) {
    const rows = part.rows ?? [];
    let j = 0;
    for (const row of part.inserted) {
      let k = j;
      while (k < rows.length && rows[k]!.pk !== row.pk) k++;
      // 当たる行がなければ (行を知らない宛先)、後ろに置き、次の行は同じ位置から探す。
      const at = k < rows.length ? rows[k]!.at : Number.MAX_SAFE_INTEGER;
      if (k < rows.length) j = k + 1;
      placed.push({ at, seq: placed.length, row });
    }
  }
  return placed.sort((x, y) => x.at - y.at || x.seq - y.seq).map((x) => x.row);
}

/**
 * 確定が断られた理由を、呼び出し側へ返す誤りにする。1 シャードの確定 (commitLocal) が返す理由も、anchor が参加者の prepare の
 * 拒否を運んできた理由も、ここを通す。やり直して通り得る理由だけを競合 (ConflictError) にする。
 *   unique             UNIQUE の違反。SQLite と同じ誤りにする。
 *   write outside claim シャードの書き込みの守りの拒否 (src/types.ts の WriteOutsideClaim)。要求の作り方の誤りで、やり直しても同じ変更を
 *                      送るので、また断られる。前は競合として、Db.transaction が上限までやり直した (test/prepare-refusal-not-retried.test.ts)。
 */
function commitRefusal(reason: string): Error {
  if (reason.startsWith("unique")) return new SqlError(`UNIQUE constraint failed (${reason})`);
  if (isWriteOutsideClaim(new Error(reason))) return new SqlError(reason);
  return new ConflictError(reason);
}

/** 悲観的な取引が、書いた行のロックを取るために送る読み (Txn.lockWritten)。行を読まない。 */
const LOCK_SQL = `SELECT NULL AS "locked" WHERE 0`;

/** 1 文の実行の記録。遅い文の一覧に使う。 */
export interface StatementStat {
  sql: string;
  /** 文を受けてから結果を返すまでの時間 (ms)。リトライと待ちを含む。 */
  ms: number;
  /** 文の実行場所。shard は 1 シャードで完結、gather と partial は複数シャードから Worker へ集めた読み取りである。 */
  plan: string;
  /** 文の実行中に呼んだシャードの数。 */
  shards: number;
  rows: number;
  changes: number;
  /** 競合や経路の変化でやり直した回数を含む、試行の数。 */
  attempts: number;
  error?: string;
}

/** index を作るときに、1 回に読む行数、1 つの取引で書く項目の数、移動や競合でやり直す回数の上限。 */
const BUILD_PAGE = 500;
const BUILD_BATCH = 200;
const BUILD_RETRIES = 200;
/**
 * 表定義の変更が終わるのを待つ時間。表定義の遷移の prepare から commit か abort までは、fence の表への書き込みと、ほかの表定義の変更が待つ。
 * 進める側が止まれば、期限 (meta.ts の LEASE_MS、既定 5 秒) のうちに abort されて書ける。進める側が動き続けている間は、
 * これだけ待って、やり直してよい誤り (`conflict: locked: ...`) を返す。
 */
const SCHEMA_WAIT_MS = 30_000;

/**
 * 取引を開くかもしれない文 (BEGIN、SAVEPOINT)。接続の文の列 (Db.query) に並べるかを決めるだけなので、広く当てる (当たり過ぎても、列に
 * 並ぶだけである)。
 */
const OPENS_TRANSACTION = /\b(BEGIN|SAVEPOINT)\b/i;

/** 表定義が古いと出る誤り。取り直すと解けることがある。 */
const UNKNOWN_SCHEMA = /^(no such (table|column|index)|table \S+ has no column)/;

/**
 * 文が、制約の衝突を自分で解決する形か (OR IGNORE、OR REPLACE、REPLACE、ON CONFLICT)。
 * 1 シャードへ送った文は、そのシャードの中の衝突しか解決できない。別のシャードの行との衝突が見つかったら、基準経路で実行し直す。
 */
const resolvesConflicts = (sql: string): boolean => /^\s*(INSERT|UPDATE)\s+OR\s+(IGNORE|REPLACE)\b|^\s*REPLACE\b|\bON\s+CONFLICT\b/i.test(sql);

/**
 * 最適化の経路が、実行の途中で「この文は 1 シャードでは答えられない」と分かったときに投げる。
 * 受けるのは runPlanned だけで、同じ文を基準経路で計画し直して実行する。利用者には届かない。
 * 行がどのシャードにあるかで、文が断られたり通ったりしないようにするための切り替えである。
 */
export class NeedsReference extends Error {}

/**
 * シャードが DO の SQLite の上限で断った文 (src/shard-limits.ts) は、基準経路で実行し直す。上限に当たるかは、行がシャードに
 * どう分かれているかで変わるので、断ると成否が置き場所で決まる (計画書の不変条件 13)。シャードは何も読まず書かずに断るので、
 * 読んだ範囲も取引の変更も残らない。それ以外の誤りはそのまま投げる。
 */
/** 行の変更の大きさ (取引の大きさの上限で数える単位)。同じ変更を何度も数えないように覚えておく。 */
const changeSizes = new WeakMap<Change, number>();
const changeBytes = (c: Change): number => {
  let n = changeSizes.get(c);
  if (n === undefined) changeSizes.set(c, (n = utf8Length(encode(c))));
  return n;
};

const rerouted = (e: unknown): never => {
  throw isShardLimit(e) ? new NeedsReference((e as Error).message) : e;
};

/** 書き込みの文が表定義を読むときの拒否。文の形だけで決まる。 */
const METADATA_IN_WRITE =
  "unsupported: a statement that writes cannot read sqlite_master or a PRAGMA function inside it; read the schema in a statement of its own and pass the value as a parameter";

/**
 * 文を計画して実行する。最適化の経路から基準経路への切り替えは、ここにしかない。
 * stmt は計画の途中で書き換わるので、計画し直すときは source から読み直す。
 */
async function runPlanned(
  stmt: Node, source: string, params: Params, cat: Catalog, ctx: PlanContext, run: (p: Plan) => Promise<QueryResult>, seen?: (p: Plan) => void,
): Promise<QueryResult> {
  // プランナは、値が列に入ったときの値を Worker の SQLite に尋ねる (src/sql/stored.ts)。その SQLite は、sql.js と一緒に、isolate に
  // 1 度だけ開く。開いた後は待たない (待ちを足すと、並行する文の RPC の順序が変わる)。
  if (!storedValueReady()) await initStoredValue(sqlJs());
  try {
    const p = await planStatement(stmt, params, cat, ctx);
    seen?.(p);
    return await run(p);
  } catch (e) {
    if (!(e instanceof NeedsReference)) throw e;
    const p = await planStatement(parseStatements(source)[0], params, cat, { ...ctx, reference: "scans" });
    seen?.(p);
    try {
      return await run(p);
    } catch (again) {
      // 基準経路の走査は、作りとして上限に収まる (Scan を作るプランナが確かめる)。ここに来れば、それが崩れている。
      if (again instanceof NeedsReference) throw new SqlError(`the reference path sent a shard a statement over its limits (${again.message}); please report this`);
      throw again;
    }
  }
}

/** 集めた行の、`表名\0主キー` の形のキー。行の順に返す。主キーの列が走査の結果になければ、空を返す。 */
function keysOf(l: Loaded): string[] {
  const at = l.table.pk.map((c) => l.columns.indexOf(c));
  if (at.some((i) => i < 0)) return [];
  return l.rows.map((row) => `${l.table.name}\0${keyString(at.map((i) => row[i] ?? null))}`);
}

/** 基準経路で集めた行。Worker の SQLite を作り直すときに読み直さずに済むように、表ごとに持っておく。 */
interface Loaded {
  table: TableDef;
  columns: string[];
  rows: Value[][];
}

/**
 * 文が読む表を SQLite に尋ねた結果。キーは DDL の履歴と文の文面。
 *
 * 実行環境ごとに持つ。本番の実行環境は 1 つなので、isolate に 1 つの覚え書きになる。
 * シミュレータのクラスタは、それぞれ自分の実行環境を持つ。覚えているかどうかで await の回数が変わり、並行する処理の
 * 前後が変わるので、覚え書きをクラスタの間で共有すると、同じ seed の実行が、同じプロセスで前に流したものに依ってしまう。
 */
const tablesSeenBy = new WeakMap<Runtime, Map<string, Compiled>>();
/** DDL の履歴を表す短いキー。版番号だけだと、同じ isolate の別のクラスタと混ざる。 */
const historyKeys = new WeakMap<Catalog, string>();
function historyKey(cat: Catalog): string {
  let key = historyKeys.get(cat);
  if (key === undefined) {
    const all = cat.ddl.join("\0");
    key = `${cat.ddl.length}:${all.length}:${hashKey(all)}:${hashKey(`#${all}`)}`;
    historyKeys.set(cat, key);
  }
  return key;
}

/** DDL が、進行中のシャードの増設が終わるのを待つ時間。 */
const SPLIT_WAIT_MS = 60_000;
/**
 * 文の期限 (ms。docs/design-refresh-across-move.md の「Worker 側の残り (2026-11-17)」の 3、モデル M23m の POLICY)。busy_timeout と同じ
 * 5 秒である。範囲の移動による断り (`not owner`、受け取り中の `migrating`、送る前の確かめが捨てた試み) で文をやり直す回数は数えず、文の
 * 番が来てから (列で待つ時間は数えない。Turns)、この期限までやり直す。期限が来たら、文は SQLITE_BUSY で失敗する (StatementBusy)。
 * 期限は文の全体に掛かる (計画の途中の読み、文が分けた文、T を進める確かめの取り直し、COMMIT のやり直しも、同じ期限で抑える)。
 * 移動に時間が掛かる (fence と pull が要り、同じ範囲の次の移動は、子が受け取り終えるまで始まらない) ので、文は期限までに終わる。
 * 1 つのシャードでは起きないので、範囲が 5 秒動き続けたときの SQLITE_BUSY は、規則 4 の資源の限りとして docs/sql-language.md に書いた。
 */
export const STATEMENT_DEADLINE_MS = 5_000;
/**
 * 取引の 1 文が、範囲の移動で断られて範囲表を取り替え、計画し直す回数の上限 (Txn.reroute)。欠陥のスイッチ rerouteCount だけが使う
 * (2026-11-18 までの形)。
 */
const REROUTES = 3;
/**
 * 取引の 1 文が、送る前の確かめで試みを捨てて、計画し直す回数の上限 (Replan)。断られた回数 (REROUTES) とは別に数える。欠陥のスイッチ
 * rerouteCount だけが使う。
 */
const REPLANS = 8;
/** 1 文が、表への書き込みを止めている遷移が閉じるのを待って、やり直す回数の上限。 */
const LOCK_WAITS = 4;

const backoff = (rt: Runtime, attempt: number) => sleep(rt, rt.random() * Math.min(50, 2 ** attempt));

/**
 * 新しい範囲表のない断り (受け取り中の `migrating` など) の後の待ち (M23m の PROGRESS)。待たずに尋ね直すと、受け取りが終わるまで、同じ
 * 断りを受け続ける (モデルでは、時刻が進まない。m23m_red_spin)。n 回目の待ちは、おおよそ 5 ms から倍に延ばして 200 ms まで (同じ時刻に
 * 揃って尋ね直さないように乱れを入れる)。期限 until を越えては待たない (期限の後の最初の断りで、文は SQLITE_BUSY になる)。
 */
const pause = (rt: Runtime, n: number, until: number) =>
  sleep(rt, Math.max(0, Math.min(until - rt.now(), (0.5 + rt.random() / 2) * Math.min(200, 5 * 2 ** n))));

/** 受け取り中のシャードの断り (`migrating`。確定が運ぶ `conflict: migrating` も)。新しい範囲表は運ばない。 */

/** 範囲の移動による断りのうち、新しい範囲表を運ばないもの (待ってから尋ね直す)。 */
const isRefusalWithoutTable = (e: unknown): boolean => isMigrating(e) || isAskInterrupted(e);

/**
 * 文の期限が来た (M23m)。文が読み書きする範囲が、期限のあいだ動き続けた。競合と同じくやり直せる誤りで、Hrana では SQLITE_BUSY になる。
 * 文の誤りは、シャードの断りの文を含めない (`not owner` と `migrating` は、利用者に返さない)。
 */
export class StatementBusy extends ConflictError {
  constructor(what: string) {
    super(`busy: the rows this ${what} reads or writes kept moving for ${STATEMENT_DEADLINE_MS / 1000} seconds; run it again`);
    this.name = "StatementBusy";
  }
}

/** 文を送る先のシャード。sks が null なら全行が対象である。 */
interface Target {
  shard: string;
  sks: string[] | null;
}

function groupByShard(routing: Routing, sks: string[]): Target[] {
  const out = new Map<string, string[]>();
  for (const sk of sks) {
    const shard = ownerOf(routing, sk);
    out.set(shard, [...(out.get(shard) ?? []), sk]);
  }
  return [...out].map(([shard, list]) => ({ shard, sks: list }));
}

/**
 * shard key を絞らない span に、この範囲表で宛先のシャードが持つ範囲 (claim) を付ける。
 * 全表の読みは範囲表の全シャードへ送るが、範囲表が古いと、分割で生まれたシャードには送らない。
 * 親は自分に残った行だけを答えるので、範囲を付けないと、子へ移った行が黙って欠ける。
 * shard key で絞る span には、まだ付けない。区間の境目を shard key のブロックの中に置くようになったら、付ける
 * (docs/design-subslots.md の「宛先と claim」)。
 */
function withClaims(routing: Routing, shard: string, spans: Span[]): Span[] {
  if (!spans.some(isWideSpan)) return spans;
  const claim = regionsOf(routing, shard);
  return spans.map((s) => (isWideSpan(s) ? { ...s, claim } : s));
}

/** 1 回の読み取りで Worker へ集める行の上限。メモリからの推定で、本番で調整する。 */
export const ROW_BUDGET = 200_000;
/**
 * 1 文で Worker へ集めてよいバイト数の合計。isolate のメモリは 128 MB で、集めた行は wasm の SQLite にも入る。
 * 1 つのシャードが 1 回で返せる大きさ (SHARD_LIMITS.resultBytes) を超えない。超えると、行が 1 つのシャードに偏ったときだけ、
 * 予算の内側の結果を集められない (計画書の不変条件 13)。
 */
export const BYTE_BUDGET = SHARD_LIMITS.resultBytes;

/** 読み取りのコンテキスト。autocommit と Txn で実行経路を共有する。 */
class ReadScope {
  T: Ts | undefined;
  /** 取引でない読み取りは、開始前に確定した書き込みを必ず見る。取引は自分のスナップショットを読み続ける。 */
  protected realtime = true;
  /** stmtUntil は、autocommit の文の期限 (Db.attemptStatement の deadline)。要求は、その残りを運ぶ (statementLeft)。取引は deadline() を使う。 */
  constructor(protected db: Db, protected cat: Catalog, private stmtUntil: number | null = null) {}

  // ---- 文の期限の残り (docs/design-refresh-across-move.md の「期限と入口の尋ね直し (2026-11-18)」の 2、M23p の CUT = 2) ----
  /** いまの文の期限。なければ null (表定義の変更の仕事の読みなど)。 */
  protected statementDeadline(): number | null {
    return this.stmtUntil;
  }
  /** 要求に載せる、文の期限までの残り (StatementLeft)。シャードは、期限が来たら移動の待ちを終えて断る。 */
  protected statementLeft(): { left?: number } {
    return leftOf(this.db, this.statementDeadline());
  }

  /** 要求に付ける、取引が溜めた変更。cat は、その要求を作るスナップショットである (宛先の持ち主を、それで引く)。 */
  protected overlay(_cat: Catalog, _shard: string, _spans?: readonly Span[]): Change[] {
    return [];
  }
  /** ロックを取らない読みに載せる、取引の lease。取引でない読みにはない。 */
  protected leaseFor(_shard: string): ExecReq["lease"] {
    return undefined;
  }
  protected record(_shard: string, _spans: Span[], _views?: readonly string[]): void {}

  /**
   * 試み a の要求の claim、epoch、頼るものを決めるスナップショット。試みのものである (Attempt)。取引は、欠陥のスイッチで、送るときの
   * 自分のスナップショットに替える (Txn.snapshotAt)。
   */
  protected snapshotAt(a: Attempt, _shard: string, _req: Outgoing): Catalog {
    return a.cat;
  }

  /** 読みを 1 つ送る。autocommit の読みは T を進めないので、新しい確定を知らせてもらわない (fresh なし)。 */
  call(a: Attempt, shard: string, req: Outgoing): Promise<ExecRes> {
    return this.send(a, shard, req, { T: this.T, fresh: false });
  }

  /**
   * 試み a の要求を、時点 at.T で送る。claim も、要求が運ぶ epoch と頼るものも、試みのスナップショットで作る (Attempt)。at.fresh なら、
   * 範囲に at.T より新しい確定があるとき、シャードは読まずに `read too old: moved at` で答える。答えの判断は、この要求が運んだ at
   * だけで行う (Txn.call)。
   */
  protected async send(a: Attempt, shard: string, req: Outgoing, at: { T: Ts | undefined; fresh: boolean }): Promise<ExecRes> {
    const cat = this.snapshotAt(a, shard, req);
    a.note(this.db.faults, shard, req);
    const spans = withClaims(cat.routing, shard, req.spans);
    const { rely, ...wire } = req;
    const lease = this.leaseFor(shard);
    const full: ExecReq = {
      ...wire, spans, T: at.T, minTs: this.db.token, deps: depsOf(cat, this.db.faults, spans, rely), epoch: cat.epoch, overlay: this.overlay(cat, shard, spans),
      fresh: at.fresh, realtime: this.realtime, ...(lease ? { lease } : {}), ...this.statementLeft(),
    };
    const res = await cutAtDeadline(this.db, this.db.shardOf(shard).exec(full), this.statementDeadline()).catch(rerouted);
    this.T ??= res.T;
    this.db.observe(res.hlc);
    this.record(shard, spans, rely?.views);
    // 失敗した文も、読んだ範囲は記録してから失敗させる。
    if (res.error !== undefined) throw new SqlError(res.error);
    // 欠陥のスイッチ keepAnswersOnReplan のために、揃った答えを覚える (取り分を超えた答えは、読み直すので覚えない)。
    if (this.db.faults.keepAnswersOnReplan && !res.over) a.answers.set(requestKey(shard, req), res);
    return res;
  }

  /**
   * route を、試み a のスナップショットの範囲表で、実シャードに解決する。
   * 同じシャードに載る shard key は 1 つにまとめる。文を 2 回送ると結果が二重になるからである。
   */
  async resolve(a: Attempt, route: Route): Promise<Target[]> {
    switch (route.by) {
      case "all": return shardsOf(a.cat.routing).map((shard) => ({ shard, sks: null }));
      case "sk": return groupByShard(a.cat.routing, route.sks);
    }
  }

  /**
   * 行を集める読みが、主キーで決まる 1 行だけを読む。BEGIN IMMEDIATE の取引は、集める前に、その行のロックを取る (Txn.lockRead)。
   * ロックを取らないなら、null を返す (呼び出し側は待たない)。
   */
  protected lockRead(_a: Attempt, _row: { table: string; sk: string; pk: string }): Promise<void> | null {
    return null;
  }

  protected async shardRead(a: Attempt, p: Extract<Plan, { kind: "shard" }>, t: Target, maxBytes?: number): Promise<ExecRes> {
    const { tables, columns } = await this.db.shapeOf(p.sql, a.cat, p.tables, false);
    return this.call(a, t.shard, {
      sql: p.sql, params: p.params, columns, spans: statementSpans({ tables, sks: t.sks, pk: p.pk, write: false }),
      ...(maxBytes === undefined ? {} : { maxBytes, budgeted: true }),
      // INDEXED BY で index を名指す表には、書き込みの epoch で頼る。index が消えた後で古い計画のまま届くと、シャードの SQLite が断る。
      ...(p.indexed ? { rely: { write: p.indexed } } : {}),
    });
  }

  /** 文 1 つが集めてよいバイト数の合計。 */
  protected byteBudget(): number {
    return Math.min(this.db.byteBudget, SHARD_LIMITS.resultBytes);
  }

  /**
   * 複数のシャードから、合わせて budget バイトまでの結果を読む。
   *
   * 予算は、まず対象のシャードで等分する。溢れたシャードにだけ、ほかのシャードが使わなかった分を配り直して読み直す。
   * 1 回ごとに、少なくとも 1 つのシャードが読み終わるか (溢れたシャードの合計が残りの予算以下なら、平均以下のシャードがある)、
   * 溢れたシャード全部が取り分を超えて合計が予算を超えたと分かる。だから成否は結果の合計の大きさだけで決まり、行がどの
   * シャードに偏っているかでは変わらない (計画書の不変条件 13)。等分だけでは、同じ結果が偏った置き場所でだけ断られた
   * (2026-11-13 の README の確認の指摘 2)。読み直しは同じ時点 T で読むので、答えは 1 回で読んだときと同じである。
   * 届いている途中の行は、合計で予算と、シャードごとの 1 行の超過を超えない。
   */
  protected async budgeted(targets: Target[], budget: number, read: (t: Target, maxBytes: number) => Promise<ExecRes>): Promise<{ parts: ExecRes[]; bytes: number }> {
    const done = new Map<Target, ExecRes>();
    let pending = targets;
    let left = budget;
    while (pending.length > 0) {
      const share = Math.floor(left / pending.length);
      const res = await Promise.all(pending.map((t) => read(t, share)));
      const over = pending.filter((_t, i) => res[i]!.over);
      res.forEach((r, i) => {
        if (r.over) return;
        done.set(pending[i]!, r);
        left -= r.bytes ?? 0;
      });
      if (over.length === pending.length) {
        throw new SqlError(`result too large: the statement reads more than ${budget} bytes; narrow the query or select fewer columns`);
      }
      pending = over;
    }
    return { parts: targets.map((t) => done.get(t)!), bytes: budget - left };
  }

  /**
   * 複数シャードの読み取りの T を決める。対象シャードの時計の最大値を取る。
   * commit の時刻はそのシャードの時計以下なので、読み取りの開始前に確定した書き込みは必ず見える。
   * 接続ごとに切れるクライアントでも、別セッションの書き込みが見えないことが起きない。
   * 時計を尋ねている間に、同じ取引の並んだ別の文が T を決めていたら、その T を使う。上書きすると、その文の答えは古い時刻の答えになり、
   * 間の変更を誰も確かめていない (取引の T は、確かめでだけ進む。Txn.advance。test/concurrent-first-statements-read-time.test.ts)。
   */
  protected async pickT(shards: string[]): Promise<void> {
    if (this.T !== undefined || shards.length < 2) return;
    const clocks = await Promise.all(shards.map((id) => this.db.shardOf(id).now({})));
    this.T ??= Math.max(this.db.token, ...clocks);
  }

  /**
   * 走査を実行して行を返す。集める行は、合わせて budget バイトまでである (budgeted)。rely は、走査の要求が、範囲の表のほかに頼るもの
   * (元の文が名指す view、書き込みの文が書く表) である。
   */
  protected async scan(a: Attempt, s: Scan, budget = this.byteBudget(), rely?: Reliance): Promise<{ columns: string[]; rows: Value[][]; bytes: number }> {
    const targets = await this.resolve(a, s.sks ? { by: "sk", sks: s.sks } : { by: "all" });
    if (targets.length === 0) return { columns: [], rows: [], bytes: 0 };
    await this.pickT(targets.map((t) => t.shard));
    // 上限はシャードの側で打ち切らせる。全行が届いてから数えると、数える前に Worker のメモリが尽きる。
    // シャードは走査を型つきの読みで返すので、集めた行は型のある値である。Worker の SQLite に、そのまま入れ直せる。
    const { parts, bytes } = await this.budgeted(targets, budget, (t, maxBytes) =>
      this.call(a, t.shard, {
        sql: s.sql, params: s.params, columns: s.columns, spans: scanSpans(s, t.sks), maxRows: this.db.rowBudget, maxBytes, budgeted: true,
        ...(rely ? { rely } : {}),
      }),
    );
    return { columns: s.columns, rows: parts.flatMap((r) => r.values), bytes };
  }

  /**
   * 走査を実行して、行を集める。sql が実際に開く表は本物のプランナに尋ね、走査にない表は全行を読み足す。
   * 走査の要求は、sql が名指す view にも頼る (view を通る読みは、view と、その元の表に頼る)。write は、sql が書く表である。
   */
  protected async collect(a: Attempt, planned: Scan[], sql: string, write?: readonly string[]): Promise<Loaded[]> {
    const seen = await this.db.compiled(sql, a.cat);
    const used = seen.read;
    const rely: Reliance | undefined = seen.views.length > 0 || write ? { ...(seen.views.length > 0 ? { views: seen.views } : {}), ...(write ? { write } : {}) } : undefined;
    const have = new Set(planned.map((s) => s.table.name));
    const missing = used.filter((t) => !have.has(t)).flatMap((t) => {
      const def = findTable(a.cat, t);
      return def ? [fullScan(def)] : [];
    });
    const scans = [...planned, ...missing];
    const all = await Promise.all(scans.map((s) => this.resolve(a, s.sks ? { by: "sk", sks: s.sks } : { by: "all" })));
    await this.pickT([...new Set(all.flat().map((t) => t.shard))]);
    const out: Loaded[] = [];
    let total = 0;
    // バイト数の予算は文全体で 1 つである。走査ごとに、残りを渡す。
    let bytesLeft = this.byteBudget();
    for (const s of scans) {
      const { columns, rows, bytes } = await this.scan(a, s, bytesLeft, rely);
      bytesLeft -= bytes;
      total += rows.length;
      this.withinRowBudget(total);
      out.push({ table: s.table, columns, rows });
    }
    return out;
  }

  protected withinRowBudget(rows: number): void {
    if (rows > this.db.rowBudget) throw new SqlError(`query reads more than ${this.db.rowBudget} rows; narrow it or use the analytics tier`);
  }

  /** 集めた行を入れた Worker の SQLite を、試み a の表定義で開く。 */
  protected async scratch(a: Attempt, loaded: Loaded[]): Promise<ScratchDb> {
    const w = await openScratch(a.cat);
    try {
      for (const l of loaded) w.load(l.table.name, l.columns, l.rows);
      return w;
    } catch (e) {
      w.close();
      throw e;
    }
  }

  /** 行を集めた Worker の SQLite を開く。 */
  protected async gather(a: Attempt, planned: Scan[], sql: string): Promise<ScratchDb> {
    return this.scratch(a, await this.collect(a, planned, sql));
  }

  /** 読みの計画 p を、試み a として実行する。 */
  async read(a: Attempt, p: Plan): Promise<QueryResult> {
    switch (p.kind) {
      case "meta": {
        const w = await this.gather(a, [], p.sql);
        try {
          // 結果を返す文は、型ごと正確に読む (ScratchDb.select)。PRAGMA と EXPLAIN は包めないので、素の列で読む。
          const r = p.pragma ? w.pragma(p.sql, p.params) : w.select(p.sql, p.params);
          return new QueryResult(r.columns, r.values, 0, null, this.T);
        } finally {
          w.close();
        }
      }
      case "shard": {
        const targets = await this.resolve(a, p.route);
        await this.pickT(targets.map((t) => t.shard));
        // DO の SQLite の上限に当たる文は、シャードが断り、call が基準経路への切り替えにする (src/shard-limits.ts)。
        // 結果の大きさは、集める読みと同じ予算の合計で決める (budgeted)。
        const { parts } = await this.budgeted(targets, this.byteBudget(), (t, maxBytes) => this.shardRead(a, p, t, maxBytes));
        return new QueryResult(parts[0]!.columns, parts.flatMap((r) => r.values), 0, null, this.T);
      }
      case "gather": {
        // ロックを取らない読みでは、待ちを 1 つも足さない (足すと、基準経路の実行で、同じ seed の RPC の順が変わる)。
        const locking = p.lockRow ? this.lockRead(a, p.lockRow) : null;
        if (locking) await locking;
        const w = await this.gather(a, p.scans, p.sql);
        try {
          const r = w.select(p.sql, p.params);
          return new QueryResult(r.columns, r.values, 0, null, this.T);
        } finally {
          w.close();
        }
      }
      case "partial": {
        // 部分の集約は、型のない __p の表へ入れて計算し直す。走査は型つきで読むので、整数の値の REAL も REAL のまま入る。
        const { rows } = await this.scan(a, p.scan);
        const w = await openScratch({ ddl: [] });
        try {
          w.exec(`CREATE TABLE "__p" (${p.columns.map(q).join(", ")})`);
          w.load("__p", p.columns, rows);
          const r = w.select(p.mergeSql, p.mergeParams);
          return new QueryResult(r.columns, r.values, 0, null, this.T);
        } finally {
          w.close();
        }
      }
      default:
        throw new SqlError(`not a read plan: ${p.kind}`);
    }
  }
}

/**
 * baton が運ぶ取引の書き出し (TxnDump) の形式の版。形を変えたら上げる。版 2 (2026-11-18): 溜めた書き込みを、シャードごとの集まりから、行
 * ごとの集まりにした (M23k。TxnDump.writes)。版 1 (版の欄がないもの) は、その前の形である。配備をまたいで続く取引の baton が、別の版の
 * Worker に届くと、書き込みを読み違える。公開の前なので、古い形は読まず、取引を、やり直せる競合で失敗させる (Db.restore)。
 * 版 3 (2026-11-24): 取引の home (TxnDump.home。docs/design-refresh-across-move.md の 66)。home のない書き出しから組み立て直した取引の
 * COMMIT は、送り直しのたびに別の anchor を選び得るので、版 2 は読まない。
 */
export const BATON_FORMAT = 3;

export interface TxnDump {
  /** 形式の版 (BATON_FORMAT)。 */
  format: number;
  id: string;
  /** 同じ取引の、前の区切り (DDL の前に確定した分) で読んだ範囲。 */
  earlier?: ReadRecord[];
  /**
   * 取引が文を計画した表定義を名指す epoch (Txn.catalog の Catalog.schema。どれかの DDL が最後に確定した epoch)。組み立て直す側は、
   * Meta の列をこの epoch まで畳んだ表定義で、取引を続ける (Txn.load)。
   */
  schema: number;
  /** シャードごとの、取引の文が名指した view。COMMIT の要求が、それにも頼る。 */
  views?: [string, string[]][];
  /** 取引が行ロックを取った表と、行ロックを持ち得るシャード (Txn.lockTables、Txn.lockShards)。 */
  locks?: { tables: string[]; shards: string[] };
  /** 取引の lease の終わり (書き出した Worker の時計の時刻) と版 (Txn.lease)。 */
  lease?: { until: number; epoch: number };
  /**
   * 取引の home (Txn.home)。確定の記録を持つシャードで、取引が最初にシャードに触れた後の書き出しから載る。まだどのシャードにも触れて
   * いない取引 (BEGIN だけ) の書き出しには、ない。
   */
  home?: string;
  T: Ts | undefined;
  pessimistic: boolean;
  lockReads: boolean;
  lockOwner: LockOwner | null;
  /**
   * 溜めた書き込み。行 (`表\0主キー`) ごとに 1 つで、範囲表を持たない (M23k)。3 つ目は、その書き込みを答えたシャードで、欠陥のスイッチ
   * だけが読む (Buffered)。2026-11-18 までは、シャードごとの集まりだった ([シャード, [行, 変更][]][])。
   */
  writes: (readonly [string, Change, string])[];
  spans: [string, Span[]][];
  saves: (readonly [string, { writes: TxnDump["writes"]; spans: [string, Span[]][] }])[];
}

/**
 * 取引が溜めた 1 行の書き込み (M23k)。shard は、その書き込みを答えたシャード (Worker の SQLite で実行した文と index の項目なら、試みの
 * スナップショットでの持ち主) で、宛先には使わない。宛先は、使うたびに、その使いのスナップショットで引く (Txn.destOf)。shard を読むのは、
 * シャードごとに持つ形を戻す欠陥のスイッチ (writesByShard、rehomeAtCommitOnly) と、分け直した書き込みを見分ける rehomedWriteFromNow だけ
 * である。値は書き換えない (savepoint の写しと、文の前の控えが、同じ値を共有する)。
 */
interface Buffered {
  readonly c: Change;
  readonly shard: string;
}

/**
 * 1 つの文が、範囲の移動による断りでやり直した数え (Txn.retryMove)。refused と dropped は、欠陥のスイッチ rerouteCount の回数の上限
 * (REROUTES、REPLANS) だけが読む。waits は、新しい範囲表のない断りの後に待った回数で、待つ長さを決める (pause)。
 */
export interface MoveRetries {
  refused: number;
  dropped: number;
  waits: number;
}
const rowKey = (c: Pick<Change, "table" | "pk">) => `${c.table}\0${c.pk}`;
/** 行 c の token が、claim の区間のどれかに入るか。 */
const inClaim = (claim: readonly Interval[], c: Pick<Change, "pk" | "sk">): boolean => {
  const token = tokenOf(c.sk, c.pk);
  return claim.some((x) => token >= x.start && token < x.end);
};

/**
 * 1 つの取引 (か接続) の利用者の文の列 (docs/design-refresh-across-move.md の「Worker 側の残り (2026-11-17)」の 5)。受け取った順に 1 つずつ
 * 実行する。前の文が終わっていなければ、その後に並ぶ。SQLite も、1 つの接続の文を 1 つずつ実行する (`Promise.all` で並べた文も、送った
 * 順に 1 つずつ実行したのと同じ結果になる)。前の文がなければ、fn の Promise をそのまま返す (待ちを 1 つも足さない。足すと、並べない実行の
 * RPC の列が変わる)。並んだ文の失敗は、後の文を止めない (SQLite の接続でも、失敗した文の後の文は実行される)。
 * 列を置くのは、利用者の文の入口だけである (Txn.query と Txn.commit、接続の Db.query)。文の中の計画の途中の読みと、文が分けた文
 * (Txn.statement) は、外の文の番のまま実行する。列に入れると、外の文が終わるのを待って止まる。
 */
class Turns {
  private tail: Promise<unknown> | null = null;
  private pending = 0;
  /** 実行中か、並んで待つ文がある。 */
  get busy(): boolean {
    return this.pending > 0;
  }
  run<T>(fn: () => Promise<T>): Promise<T> {
    const prior = this.tail;
    this.pending++;
    const p = prior === null ? fn() : prior.then(fn, fn);
    this.tail = p;
    const done = () => {
      if (--this.pending === 0) this.tail = null;
    };
    p.then(done, done);
    return p;
  }
}

/** OCC の取引。commit まで書き込みは Worker のメモリにだけある。 */
export class Txn extends ReadScope {
  commitTs: Ts | undefined;
  /**
   * これから送る読みに、新しい確定を知らせてもらうか (ExecReq.fresh)。T を進められなかったら (advance)、以後はスナップショットのまま
   * 読み続けるので、付けない。送った読みの答えは、この値ではなく、その読みが運んだ値で判断する (call)。
   */
  private wantsFresh = true;
  protected override realtime = false;
  /**
   * 溜めた書き込み (docs/design-refresh-across-move.md の「Worker 側の残り (2026-11-17)」の 1、モデル M23k の KEYS)。行 (表と主キー) ごとに
   * 1 つだけ持ち、鍵にシャードを入れない。宛先は、使うたびに、その使いのスナップショットの範囲表で、行の shard key から引く (destOf)。
   * 文の overlay は文の試みのスナップショットで (不変条件 A)、確定の参加者は取引の範囲表で決める。savepoint の写し (saves)、baton の書き出し
   * (TxnDump.writes)、文の前の控え (atomically) は、行ごとの集まりを写すだけで、範囲表を持たない。範囲表を取り替えたときに分け直す手は
   * どこにもない。2026-11-18 までは、答えたシャードごとに溜め、書いた行が動いていれば、範囲表を取り替えるところ (follow) が競合で断った
   * (誰も書いていなくても取引が失敗する。未解決の問題 57)。baton で組み立て直した取引は、follow を通らないので、新しい持ち主へ送る文の
   * overlay から、自分の書き込みを落とした (未解決の問題 49)。
   */
  private writes = new Map<string, Buffered>();
  private spans = new Map<string, Span[]>();
  private saves = new Map<string, { writes: Map<string, Buffered>; spans: Map<string, Span[]> }>();
  /** 悲観的な取引は DML の時点で行ロックを取る。 */
  pessimistic = false;
  /** BEGIN IMMEDIATE。主キーの読みでもロックを取る。 */
  lockReads = false;
  private lockOwner: LockOwner | null = null;
  /**
   * 取引の home (docs/design-refresh-across-move.md の 66、モデル M23q の案 A)。確定の記録を持つシャードで、取引に 1 つである。どの
   * 実行のどの試みも、home を anchor にする。範囲が動いて home が参加者でなくなっても、home が決着を記録する。baton が運ぶ。
   * 決めるのは、取引がシャードに触れた後の最初の書き出し (dump) か、それより前に COMMIT が来れば、その COMMIT の最初の試みである。
   * まだ何にも触れていない取引 (BEGIN だけ) の書き出しには載らない。そこから分かれた 2 つの続きは、別の home を持ち得るが、確定の鍵は
   * 続きごとで、記録は交わらない (M23q の HOME3)。同じ続きの送り直しは、同じ baton から来るので、同じ home を持つ。
   */
  private home: string | null = null;
  /**
   * baton が運ぶ取引か (書き出したか、書き出しから組み立て直した)。そういう取引の COMMIT は、利用者が送り直せる。home を取引に 1 つに
   * 決め、home への確定に recorded を付ける。baton に載らない取引 (Db.transaction、batch、autocommit の文) の COMMIT は、送り直せない
   * (やり直すのは、新しい取引の ID の、別の取引である)。いままでどおり、anchor を試みごとに参加者から選び、記録を尋ねない。
   */
  private batoned = false;
  /** この取引で実行した文。遅い取引の記録に使う。 */
  readonly sqls: string[] = [];
  /** シャードごとの、取引の文が名指した view。そのシャードの読みは、view にも頼る。COMMIT の要求が運ぶ。 */
  private views = new Map<string, Set<string>>();
  /**
   * 取引が行ロックを取った表 (小文字の名前) と、取引が行ロックを持ち得るシャード。悲観の取引の、ロックを取る文 (書き込みと、行ロックを
   * 取る読み) が足す。書き込み禁止で断られて、シャードからロックを与えられた文 (M24 の HOLD) も、そのシャードを足す。その文は、範囲を
   * 記録しないので、ここにだけ残る。ROLLBACK は、このシャードのロックも放す (unlockAll)。
   */
  private lockTables = new Set<string>();
  private lockShards = new Set<string>();
  /**
   * 取引の lease (docs/design-lock-lease.md、モデル M25)。until は終わり (この Worker の時計の時刻)、epoch は版である。悲観の取引が、
   * 最初の文で作る。取引の行ロックは、どのシャードのものも、この lease で切れる。baton に載せる。
   */
  private lease: { until: number; epoch: number } | null = null;

  /** いまの lease を、要求に載せる形にする (版と、残り)。 */
  private leaseNow(): TxnLease | undefined {
    return this.lease ? { epoch: this.lease.epoch, ms: Math.max(0, this.lease.until - this.db.rt.now()) } : undefined;
  }
  protected override leaseFor(shard: string): ExecReq["lease"] {
    const lease = this.lockShards.has(shard) ? this.leaseNow() : undefined;
    return lease ? { txn: this.id, ...lease } : undefined;
  }

  /**
   * 開いている取引の文ごとに呼ぶ。取引のどの文も、どのシャードに行く文でも、シャードに行かない文でも、取引の全部の行ロックを延ばす
   * (M25 の TXN_LEASE)。lease の残りが TTL より短ければ (まだなければ)、終わりを今 + L (TTL + 余裕) にし、版を 1 つ進める。それより
   * 残っていれば、何もしない (前に延ばしてから、余裕の時間より後の文だけが延ばす)。
   * 延ばしたら、取引がロックを持ち得るシャードへ renew を、文と並べて送る。文の要求も同じ lease を運ぶので、文が行くシャードには、同じ版が
   * 2 度届くことがある (シャードは、先に着いたほうだけを使う)。文がどのシャードへ行くかは、文を計画するまで分からないので、送り先を
   * 絞らない。返す Promise は、renew の答えである。呼び出し側は、文の答えと一緒に待つ。届かなくても、文は失敗させない (届かなかった
   * シャードのロックは早く切れ得る。COMMIT の検証が受け止める)。延ばさなければ null を返す (待ちを足さない)。
   */
  private beat(): Promise<unknown> | null {
    if (!this.pessimistic) return null;
    const now = this.db.rt.now();
    const ttl = this.db.lockTtlMs;
    if (this.lease && this.lease.until - now >= ttl) return null;
    // lease が切れていた。シャードのロックは、もう消えている。取引は、どの表の行ロックも持っていない。
    if (this.lease && now >= this.lease.until) this.lockTables.clear();
    this.lease = { until: now + ttl + ttl * (LOCK_LEASE_SLACK_MS / LOCK_TTL_MS), epoch: (this.lease?.epoch ?? 0) + 1 };
    if (this.lockShards.size === 0) return null;
    // 欠陥のスイッチ renewRelocks: 延長を、書いた行のロックを取り直す要求で済ませる。
    if (this.db.faults.renewRelocks) {
      const rows = [...this.lockShards].flatMap((shard) => this.overlay(this.cat, shard).map((change) => ({ shard, change })));
      return this.lockWritten(this.attempt(), rows).catch(() => undefined);
    }
    const lease = this.leaseNow()!;
    return Promise.allSettled([...this.lockShards].map((id) => this.db.shardOf(id).renew({ txn: this.id, lease })));
  }

  /** シャードへ行かない取引の文 (SAVEPOINT など) も、lease を延ばす。 */
  async touch(): Promise<void> {
    if (this.doomed) return;
    const renewed = this.beat();
    if (renewed) await renewed;
  }
  constructor(db: Db, cat: Catalog, private id: string) {
    super(db, cat);
  }

  private get txnId(): string {
    return this.id;
  }

  /**
   * 取引が溜めた変更のうち、スナップショット cat の範囲表で、このシャードが持つ行のもの (M23k)。文の要求の overlay は、その要求を作る
   * スナップショット (試みのもの。Attempt) で引く。spans を渡すと、その範囲が名指す行の変更だけを返す (文に付けて送る overlay)。文は、
   * 範囲の外の行に依らない (test/setup.ts の範囲の検査が、どの文にも確かめる) ので、ほかの行の変更は要らない。要求が頼るのは、範囲の
   * 表だけである (depsOf)。ほかの表の変更まで送ると、その表の形がほかの接続の DDL で変わった後に、古い形の行イメージが、頼ると名乗って
   * いない表へ適用される。
   * 範囲の外の行を送らないので、試みのスナップショットが、シャードの範囲表より古くても (試みの間に移動が始まった)、シャードがもう持たない
   * 行の書き込みは、範囲の中の行でなければ届かない。範囲の中の行なら、シャードは、その範囲を `not owner` で断る (assertOwned)。Worker は、
   * 範囲表を取り直して計画し直す。だから、シャードの overlay の守り (src/shard/kernel.ts の assertOverlayOwned。持たない行の書き込みか、
   * 全表の範囲の claim の外の書き込みを、競合で断る) には、届かない。2026-11-18 の不変条件 B の後、シャードごとに溜めた書き込みは、
   * 動いた行を前の持ち主へ運び、同じ行を 2 つのシャードが答えた (test/baton-write-before-split-wide-read.test.ts)。
   */
  protected override overlay(cat: Catalog, shard: string, spans?: readonly Span[]): Change[] {
    if (this.writes.size === 0) return [];
    const all = this.writesOn(cat.routing, "statement").get(shard) ?? [];
    if (!spans || all.length === 0 || spans.some((s) => s.table === ALL_OBJECTS)) return all;
    return all.filter((c) => spans.some((s) => spanCovers(s, c.table, c.pk, c.sk) && (!isWideSpan(s) || !s.claim || inClaim(s.claim, c))));
  }

  /**
   * 書き込み b の、範囲表 routing での宛先 (M23k)。行の shard key の持ち主である。欠陥のスイッチ writesByShard は、溜めたときのシャード
   * (取り替えるときに分け直したもの) を使い、rehomeAtCommitOnly は、確定のほかでは溜めたときのシャードを使う。
   */
  private destOf(b: Buffered, routing: Routing, use: "statement" | "commit"): string {
    const f = this.db.faults;
    if (f.writesByShard || (f.rehomeAtCommitOnly && use === "statement")) return b.shard;
    return ownerOf(routing, b.c.sk);
  }

  /**
   * 溜めた書き込みを、範囲表 routing の持ち主ごとに分けたもの。同じ範囲表と同じ書き込みの集まりなら、前の答えを使う (文は、同じ試みの
   * 要求ごとに overlay を作るので、行の数だけ持ち主を引き直さない)。
   */
  private writesOn(routing: Routing, use: "statement" | "commit"): Map<string, Change[]> {
    const memo = this.ownedMemo;
    if (memo && memo.routing === routing && memo.writes === this.writes && memo.use === use && memo.version === this.writesVersion) return memo.by;
    const by = new Map<string, Change[]>();
    for (const b of this.writes.values()) {
      const to = this.destOf(b, routing, use);
      const list = by.get(to);
      if (list) list.push(b.c);
      else by.set(to, [b.c]);
    }
    this.ownedMemo = { routing, writes: this.writes, use, version: this.writesVersion, by };
    return by;
  }
  private ownedMemo: { routing: Routing; writes: Map<string, Buffered>; use: string; version: number; by: Map<string, Change[]> } | null = null;

  /**
   * 確定の参加者ごとの書き込み (M23k)。取引の範囲表 routing の持ち主で分ける。分け直した書き込み (答えたシャードと別の参加者へ行くもの) も、
   * 確かめの下限 (since) を変えない (KEEP_SINCE)。窓が移動をまたげば、新しい持ち主が前の持ち主に尋ねる (不変条件 D)。
   * 欠陥のスイッチ rehomedWriteFromNow は、分け直した書き込みの下限を、分け直した時刻 (この Worker が見た最新の時刻) にする (m23k_red_since)。
   */
  private commitWrites(routing: Routing): Map<string, Change[]> {
    if (!this.db.faults.rehomedWriteFromNow) return this.writesOn(routing, "commit");
    const by = new Map<string, Change[]>();
    const now = Math.max(this.T ?? 0, this.db.token, physicalToTs(this.db.rt.now()));
    for (const b of this.writes.values()) {
      const to = this.destOf(b, routing, "commit");
      by.set(to, [...(by.get(to) ?? []), to === b.shard ? b.c : { ...b.c, since: now }]);
    }
    return by;
  }
  /** 書き込みの集まりを変えるたびに進める (writesOn の覚えを捨てる)。 */
  private writesVersion = 0;
  protected override record(shard: string, spans: Span[], views?: readonly string[]): void {
    if (views && views.length > 0) {
      const seen = this.views.get(shard) ?? new Set<string>();
      for (const v of views) seen.add(v);
      this.views.set(shard, seen);
    }
    let prior = this.spans.get(shard) ?? [];
    if (this.db.faults.secondDmlNewSpanSince) {
      // 条件の範囲の引数には bigint が入るので、JSON は encode で作る。
      const bare = (s: Span) => encode({ ...s, since: undefined });
      const again = new Set(spans.filter((s) => s.since !== undefined).map(bare));
      prior = prior.filter((p) => p.since === undefined || !again.has(bare(p)));
    }
    this.spans.set(shard, [...prior, ...spans]);
  }

  /**
   * 読む行に T より新しい commit があれば、それまでの読みが変わっていないことを確かめて T を進める。
   * 別のシャードの時計が進んでいるだけで、確定済みの行が見えなくなるのを防ぐ。
   * 確かめた範囲に変更があれば、T を進めず、スナップショットのまま読み続ける。書き込みがあれば、commit の検証で競合になる。
   *
   * 答えは、その要求が運んだ時点と fresh だけで判断する。1 つの文が複数のシャードへ並べて送った要求の答えを、並んだ別の要求の答えが
   * 変えた取引の状態 (wantsFresh) で判断すると、答えが置き場所で変わる。前は、1 つ目の答えで T を進められないと決めた後、2 つ目の
   * シャードの `moved at` (fresh を付けて送った要求の答え) を、やり直さずに `read too old` として投げた。変わった行が 1 つのシャードに
   * あればスナップショットが返り、2 つのシャードにあれば失敗した (計画書の未解決の問題 34、test/snapshot-read-after-two-shards-changed.test.ts)。
   */
  override async call(a: Attempt, shard: string, req: Outgoing): Promise<ExecRes> {
    // 欠陥のスイッチ keepAnswersOnReplan: 前の試みが、このシャードの、この要求の答えを受け取っていれば、送らずに、その答えを使う。
    const kept = a.kept?.get(requestKey(shard, req));
    if (kept) return kept;
    for (let attempt = 0; ; attempt++) {
      // 送る前の確かめ。最初の送信の前にも、送り直しの前にも確かめる (Attempt)。
      this.assertPlanned(a, shard, req);
      // この要求が運ぶ時点と fresh。応答を待っている間に、別の読みが T を進めるか、T を進めるのをやめることがある。
      const at = { T: this.T, fresh: this.wantsFresh };
      let res: ExecRes | undefined;
      let failure: unknown;
      try {
        res = await this.send(a, shard, req, at);
      } catch (e) {
        failure = e;
      }
      // T を進める確認の最中に届いた応答は、その確認に入っていない。終わるのを待ってから、古い時点の読みかどうかを見る。
      while (this.advancing) await this.advancing;
      // 送った後で T が進んでいた。この応答は古い時点の状態で、進んだ T までの間に変わっていないことを誰も確かめていない。
      // そのまま使うと、1 つの文の中で別々の時点の行が混ざる。いまの T で読み直す。失敗した文の「読み」も同じである。
      // T を進めた後に残してよい答えは、確かめが窓で変わっていないことを見たもの (確かめの前に範囲を記録した答え) だけである
      // (M19 の m19_red_mixed_t、M23f の readAtT。欠陥のスイッチ keepStaleAnswer は、読み直さない)。
      // 時点を付けずに送った要求 (取引の最初の読み) は、シャードが選んだ時刻で答える。並んだ別の文が先に T を決めていたら、この答えは
      // T の答えではないので、同じく読み直す。行ロックなしで読んだ答えは、どれも取引の T の答えである。確定の検証と、読んだ範囲を
      // いまの持ち主へ分け直す規則 (rehomeSpans) は、それに頼る。
      const readAt = at.T ?? res?.T;
      const stale = !this.db.faults.keepStaleAnswer && readAt !== undefined && this.T !== undefined && readAt !== this.T;
      if (failure === undefined) {
        if (!stale) return res!;
        if (attempt >= 20) throw new ConflictError("the read timestamp kept moving while this statement was reading");
        continue;
      }
      // fresh を付けて送った要求の `moved at` は、範囲に新しい確定があるという知らせで、読みの失敗ではない。T を進められれば進めた T で、
      // 進められなければ (この要求か、並んだ別の要求の答えで、進めないと決めた後なら) fresh を付けずに、スナップショットで読み直す。
      // fresh を付けずに送った要求の `moved at` (範囲の床) は、そのまま返す。
      const moved = /moved at (\d+)/.exec((failure as Error)?.message ?? "");
      if (moved && at.fresh && attempt < 4 && this.T !== undefined) {
        if (this.wantsFresh) await this.advance(Number(moved[1]));
        continue;
      }
      if (stale && attempt < 20 && !isRetryable(failure)) continue;
      throw failure;
    }
  }

  /** いまの取引のスナップショットで始める、文の試み。 */
  attempt(kept: ReadonlyMap<string, ExecRes> | null = null): Attempt {
    return new Attempt(this.cat, kept);
  }

  /**
   * 送る前の確かめ (Attempt。M23f の SNAPSHOT = 1)。取引のスナップショットが、試み a のものでなくなっていたら、送らずに、試みを
   * 捨てさせる (Replan)。宛先は試みのスナップショットで決めてあるので、送ってしまうと、動いた区間を誰にも尋ねないか、2 つのシャードに
   * 尋ねることになる。欠陥のスイッチ claimAtSend は確かめず、recheckResendsOnly は、同じ要求をもう送った後 (送り直し) にだけ確かめる。
   */
  private assertPlanned(a: Attempt, shard: string, req: Outgoing): void {
    if (this.cat === a.cat) return;
    const f = this.db.faults;
    if (f.claimAtSend || (f.recheckResendsOnly && !a.sent.has(requestKey(shard, req)))) return;
    throw new Replan();
  }
  /** 欠陥のスイッチ claimAtSend と recheckResendsOnly は、claim を、送るときの取引のスナップショットで作る。 */
  protected override snapshotAt(a: Attempt, _shard: string, _req: Outgoing): Catalog {
    const f = this.db.faults;
    return f.claimAtSend || f.recheckResendsOnly ? this.cat : a.cat;
  }

  /** T を進める確認の最中なら、その完了。同時に 1 つだけ進める。 */
  private advancing: Promise<void> | null = null;

  /**
   * T を to まで進める。進められなければ、スナップショットのまま読み続ける。書き込みがあれば commit の検証で競合になる。
   * 確かめるのは、この時点までに記録した読みである。確認の最中に届く応答は、call が古い時点の読みとして読み直す。
   */
  private async advance(to: Ts): Promise<void> {
    if (this.advancing) return this.advancing;
    let done!: () => void;
    this.advancing = new Promise<void>((r) => (done = r));
    try {
      if (this.T !== undefined && this.T < to && !(await this.refreshTo(to))) this.wantsFresh = false;
    } finally {
      this.advancing = null;
      done();
    }
  }

  /**
   * 読んだ範囲の全部が、窓 (T, to] で変わっていないことを確かめて、T を進める。範囲は、取引の範囲表の持ち主へ分け直して送る (rehome)。
   * 範囲の移動だけで断られたら (`not owner`。取引の範囲表が古い)、範囲表を取り直し、その持ち主へ分け直して送り直す (M23f の advRefused、
   * M23 の設計 1)。取り直す回数は、取引の間に起きた移動の数で抑えられる (より新しい範囲表があるときだけ送り直す)。
   * 取り直した範囲表を取引のものにするのは、分け直した確かめが通ったときだけである。取り替えると、この確かめを待つ文の試みは、次に
   * 送る前に捨てられ (assertPlanned)、新しい範囲表で計画し直される。確かめが通らなければ、取引は T を進めず、前の範囲表のまま、
   * スナップショットで読み続ける (前の範囲表の claim を、もう持っていないシャードは、`not owner` で断る。そのとき reroute が取り替える)。
   * 通らなかったときにも取り替えると、文が計画し直され、新しい持ち主が、到着より前の T の読みを断る。前の範囲表のままなら、移動の前に
   * 答えたシャードの答えで揃う文まで、失敗する。
   * 分け直した先の持ち主は、窓 (T か since から to まで) のうち、受け持ち始める前の部分を、前の持ち主に尋ねる (不変条件 B と D)。
   * 行ロックを取って読んだ範囲も、同じに分け直す (M23o。rehomeSpans)。
   */
  private async refreshTo(to: Ts): Promise<boolean> {
    const from = this.T!;
    this.rehome();
    // 確かめも、読んだ表と view の epoch を運ぶ。読んだ後に、その表の DDL が確定していれば、シャードは断り、取引は T を進めない。
    // 確かめは、宛先を決めた範囲表の epoch を運ぶ。分け直した先のシャードは、まだ移動の記録を適用していないことがある。
    const ask = (spans: ReadonlyMap<string, Span[]>, views: ReadonlyMap<string, Set<string>>, epoch: number) => Promise.all([...spans].map(([shard, list]) =>
      this.db.shardOf(shard).refresh({
        txn: this.id, spans: list, from, to, deps: depsOf(this.cat, this.db.faults, list, { views: [...(views.get(shard) ?? [])] }), epoch, ...this.statementLeft(),
      }),
    ));
    let res = await ask(this.spans, this.views, this.cat.epoch);
    // 取り直した範囲表。それで分け直した確かめが通ったら、取引のものにする。
    let fresh: Catalog | null = null;
    for (let swaps = 0; !res.every((r) => r.ok); swaps++) {
      const routeOnly = res.every((r) => r.ok || isRouteRefusal(new Error(r.reason ?? "")));
      // 取り直す回数は数えず、文の期限で抑える (M23m)。期限が来たら、T を進めない (文は、スナップショットのまま読み続ける)。
      // 取り直すのは、より新しい範囲表があるときだけである (下)。欠陥のスイッチ rerouteCount は、回数で抑える。
      const spent = this.db.faults.rerouteCount ? swaps >= REROUTES : this.db.rt.now() >= this.deadline();
      if (!routeOnly || this.db.faults.noRehome || spent) return false;
      const next = await this.db.freshCatalog();
      // 欠陥のスイッチ doomOnSchemaChange (段 3 の形): 表定義全体の epoch が変わっていれば、取り替えない。
      if (this.db.faults.doomOnSchemaChange && next.schema !== this.cat.schema) return false;
      if (next.epoch <= (fresh ?? this.cat).epoch) return false;
      fresh = next;
      // 欠陥のスイッチ refuseMovedLockedRead: 行ロックを取って読んだ範囲が動いていれば、範囲表を取り替えられない (follow の競合)。T を
      // 進めないだけにする。決めた規則 (M23o) では、assertInPlace は何も断らない。
      try {
        this.assertInPlace(fresh.routing);
      } catch {
        return false;
      }
      const homed = this.homed(fresh.routing);
      res = await ask(homed.spans, homed.views, fresh.epoch);
    }
    if (fresh) {
      // 分け直した確かめが通った。取り直した範囲表を取引のものにし、読んだ範囲を、その持ち主のものとして記録し直す。記録は、いまの
      // ものから作り直す。確かめを待つ間に届いた応答の範囲 (確かめには送っていない) を、落とさないためである
      // (test/statement-snapshot.test.ts の最後の節)。欠陥のスイッチ refuseMovedLockedRead で、待つ間に、行ロックを取って読んだ範囲が
      // 増えて、取り替えられなくなっていたら (follow の競合)、T を進めない。
      try {
        this.follow(fresh);
      } catch {
        return false;
      }
      this.rehome();
    }
    this.T = Math.max(from, to);
    return true;
  }

  /**
   * 読んだ範囲を、範囲表 routing の持ち主ごとに分け直したもの (rehomeSpans)。読んだシャードごとに持つ view の名前は、範囲と一緒に、
   * 新しい持ち主にも持たせる (確かめが、その view にも頼る)。取引の状態は変えない。
   * 行ロックを取って読んだ範囲も、since のまま分け直す (M23o)。atFollow は、範囲表を取り替えるとき (follow) の分け直しで、欠陥のスイッチ
   * rehomeOnlyAtFollow だけが使う。
   */
  private homed(routing: Routing, atFollow = false): { spans: ReadonlyMap<string, Span[]>; views: ReadonlyMap<string, Set<string>>; moved: number } {
    // ---- 欠陥のスイッチ (M23o の赤。ClientFaults の M23o の節) ----
    const f = this.db.faults;
    const T = this.T;
    const o: RehomeOptions = {
      keepLocked: f.refuseMovedLockedRead || (f.rehomeOnlyAtFollow && !atFollow),
      ...(f.dropSinceOnRehome && T !== undefined ? { relabel: (s: Span) => ({ ...s, since: T }) } : {}),
    };
    const { spans, moved, sources } = rehomeSpans(routing, this.spans, o);
    if (moved === 0) return { spans, views: this.views, moved };
    const views = new Map(this.views);
    for (const [to, from] of sources) {
      const named = new Set(this.views.get(to) ?? []);
      for (const read of from) for (const v of this.views.get(read) ?? []) named.add(v);
      if (named.size > 0) views.set(to, named);
    }
    return { spans, views, moved };
  }
  /** 分け直した範囲を、取引の記録にする。 */
  private keep(h: ReturnType<Txn["homed"]>): void {
    if (h.moved === 0) return;
    routingStats.rehomed += h.moved;
    this.spans = new Map(h.spans);
    this.views = new Map(h.views);
  }

  /**
   * 読んだ範囲を、取引の範囲表の持ち主ごとに分け直す (rehomeSpans。不変条件 A の規則 5)。確かめ (refreshTo) と確定 (commit) が、送る前に
   * 呼ぶ。範囲表を取り替えた後に届いた応答の範囲 (答えたシャードのものとして記録される) も、次の確かめで分け直される。
   * 行ロックを取って読んだ範囲も、ここで、since のまま分け直す (M23o の AT_USE。使うたびに、その使いの範囲表で)。baton で組み立て直した
   * 取引の範囲と、取り替えた後に届いた応答の範囲が、手放したシャードのものとして残らない。溜めた書き込みは、ここでは分け直さない (行ごとに
   * 持ち、使うたびに宛先を引く。M23k)。
   * 欠陥のスイッチ noRehome は、分け直さない。
   */
  private rehome(): void {
    if (this.db.faults.noRehome) return;
    this.keep(this.homed(this.cat.routing));
  }

  /**
   * 取引が文を計画し、実行する表定義。取引は、最初に読むか書くかしてから確定まで、同じ表定義を使う (specs/m13_txn_schema_boundary.qnt)。
   * シャードは、要求が運ぶものの epoch を、その計画に使った表定義のものとして信じる (自分より古い epoch の計画を断る)。溜めた書き込みを
   * 計画し直さずに新しい epoch を運ぶと、新しい index を保守しない書き込みが通る。表定義が変わるのは、確定の境目だけである。
   * ほかの接続の DDL が確定しても、取引は、この表定義のまま続く。古くなるのは、その DDL が変えた表に頼る文と COMMIT だけである
   * (docs/design-catalog-epoch.md の「表ごとの epoch」)。範囲表は、文が範囲の移動で断られると、新しいものに取り替える (reroute)。
   */
  get catalog(): Catalog {
    return this.cat;
  }

  /** まだ何も読み書きしていない取引を、新しい表定義へ移す。 */
  rebase(cat: Catalog): void {
    if (!this.untouched) throw new Error("a transaction that has read or written keeps its schema version until it commits");
    this.cat = cat;
  }

  /**
   * 文が、範囲の移動で断られた (`not owner:`。表定義が古いという `not owner: stale schema` は除く)。範囲表がより新しいスナップショットが
   * あれば、取引の範囲表をそれに取り替えて true を返す。呼び出し側は、断られた試みを捨て、文を新しい範囲表で計画し直す (断られた試みの
   * 要求を、送り直さない)。表定義は、取引のスナップショットのまま計画する。範囲表と表定義は独立で、ほかの接続の DDL が確定していても、
   * 範囲表は取り替える (docs/design-catalog-epoch.md の「表ごとの epoch」の「Worker」。段 3 までは、表定義全体の epoch が同じ
   * スナップショットでなければ取り替えず、関係のない DDL の後の分割で、取引の文が `not owner` で失敗した)。
   * plannedWith は、断られた試みを計画したスナップショットである。その間に、同じ取引の別の文 (計画の途中の読み、並べて流した文) か、
   * T を進める確かめが取り替えていれば、取り直さずに true を返す。
   * 送る前の確かめが試みを捨てさせたとき (Replan) も、true を返す。取引のスナップショットは、もう取り替わっている。
   */
  async reroute(e: unknown, plannedWith: Catalog): Promise<boolean> {
    // 送る前の確かめが、試みを捨てさせた (Replan)。取引のスナップショットは、もう取り替わっている。
    if (e instanceof Replan) {
      routingStats.replanned++;
      return true;
    }
    if (!isRouteRefusal(e)) return false;
    // 待ちの数は、取り直すときの 1 つだけにする (待ちを足すと、並行する文の RPC の順序が変わる)。
    if (this.cat === plannedWith && !this.adopt(await this.db.freshCatalog())) return false;
    routingStats.rerouted++;
    return true;
  }

  /**
   * Meta から取り直したスナップショット fresh の範囲表が、取引のものより新しければ、取引の範囲表をそれに取り替えて (follow) true を返す。
   * 文の拒否 (reroute) と、確定の拒否 (commit) が使う。欠陥のスイッチ refuseMovedLockedRead では、行ロックを取って読んだ範囲が
   * 動いていれば、follow が競合を投げる。
   */
  private adopt(fresh: Catalog): boolean {
    // 欠陥のスイッチ doomOnSchemaChange (段 3 の形): 表定義全体の epoch が変わっていれば、取り替えない。
    if (this.db.faults.doomOnSchemaChange && fresh.schema !== this.cat.schema) return false;
    if (fresh.epoch <= this.cat.epoch) return false;
    this.follow(fresh);
    return true;
  }

  /**
   * 取引の範囲表を、より新しいスナップショット fresh のものに取り替える。まだ何も読み書きしていない取引は、表定義ごと fresh へ移る。
   * 読むか書くかした取引は、表定義と、ものの epoch を、自分のスナップショットのまま持つ。fresh の epoch を運ぶようになるので、シャードは、
   * 取引の書く表の書き込み禁止を解く記録 (abort) を、取引の次の要求で適用する。
   * 取り替えるのは範囲表だけである。取り替えた後は、実行中の文の試みが、次に送る前に捨てられて、計画し直される (Attempt)。
   * 溜めた書き込みは、行ごとに持つので (M23k)、取り替えた後の文の overlay と確定の参加者は、新しい範囲表の持ち主になる。分け直す手はない。
   * 読んだ範囲は、行ロックを取って読んだ範囲 (since のある範囲。悲観の取引の書き込みの範囲も) も、取り替えてよい。確かめと確定に送る
   * ときに、その使いの範囲表で、いまの持ち主へ since のまま分け直し (rehome)、新しい持ち主が、窓のうち受け持ち始める前の部分を、前の
   * 持ち主に尋ねる (不変条件 B と D。docs/design-refresh-across-move.md の「不変条件 F の残り」の「Worker の側の規則 (M23o)」の 1 と 2)。
   * 行ロックは、行と一緒に新しい持ち主へ動き (不変条件 F のシャードの側)、別の接続の書き込みは、新しい持ち主でも待つ。
   * 延長と unlock の宛先 (lockShards) は変えない。ロックを取った親は、ロックを運んだ先へ転送する (M23e)。pull の応答が飛んでいる間に
   * 親を新しい持ち主で置き換えると、延長は via のない要求として子に届き、子はそれを覚えない (M23o の m23o_red_replace_targets)。
   * 新しい持ち主は、そこへロックを取る文を送ったときに足される (dml)。
   * 2026-11-18 までは、行ロックを取って読んだ範囲が、新しい範囲表で、読んだシャードのものでなくなっていれば、取り替えずに競合で断った
   * (欠陥のスイッチ refuseMovedLockedRead。M23o の m23o_red_today。test/locked-read-commit-across-split.test.ts)。その前は、溜めた書き込みの
   * 行が動いていても断った (書き込みをシャードごとに溜めていたので、取り替えると、新しい持ち主へ送る文の overlay に、その行の書き込みが
   * 入らなかった)。
   * 欠陥のスイッチ writesByShard は、取り替えるときに、溜めた書き込みを新しい持ち主へ分け直す (M23k の m23k_red_at_follow)。
   * rehomeOnlyAtFollow は、行ロックを取って読んだ範囲を、ここでだけ分け直す (M23o の m23o_red_at_follow)。replaceParentInLockShards は、
   * lockShards の親を新しい持ち主で置き換える (M23o の m23o_red_replace_targets)。
   */
  follow(fresh: Catalog): void {
    if (fresh.epoch <= this.cat.epoch) return;
    if (this.untouched) {
      this.cat = fresh;
      return;
    }
    this.assertInPlace(fresh.routing);
    if (this.db.faults.writesByShard) {
      this.replaceWrites(new Map([...this.writes].map(([k, b]) => [k, { c: b.c, shard: ownerOf(fresh.routing, b.c.sk) }])));
    }
    // ---- 欠陥のスイッチ (M23o の赤) ----
    if (this.db.faults.replaceParentInLockShards) this.replaceParents(fresh.routing);
    if (this.db.faults.rehomeOnlyAtFollow) this.keep(this.homed(fresh.routing, true));
    this.cat = withRouting(this.cat, fresh);
  }

  /**
   * 欠陥のスイッチ replaceParentInLockShards (M23o の m23o_red_replace_targets): 行ロックを取って読んだ範囲が、範囲表 routing で別の持ち主の
   * ものになったシャードを、延長と unlock の宛先 (lockShards) から外し、その範囲の新しい持ち主を足す。
   */
  private replaceParents(routing: Routing): void {
    for (const [read, list] of [...this.spans]) {
      if (!this.lockShards.has(read)) continue;
      const locked = list.filter((s) => s.since !== undefined);
      const owners = [...rehomeSpans(routing, new Map([[read, locked]])).spans.keys()].filter((to) => to !== read);
      if (owners.length === 0) continue;
      this.lockShards.delete(read);
      for (const to of owners) this.lockShards.add(to);
    }
  }

  /**
   * 欠陥のスイッチ refuseMovedLockedRead (M23o の m23o_red_today。2026-11-18 までの形) だけが断る。行ロックを取って読んだ範囲が、範囲表
   * routing でも、それを読んだシャードのものであることを確かめ、違えば、競合を投げる (follow の条件)。確定も、範囲の移動で断られて、
   * より新しい範囲表がないときに呼ぶ (取引の範囲表は新しいのに、行ロックを取って読んだ範囲が、手放したシャードのものとして残っている。
   * 接続をまたいで組み立て直した取引と、範囲表を取り替えた後に届いた応答の範囲)。そのシャードの `not owner` を、同じ競合として返す。
   * 決めた規則 (M23o の REFUSE = false) では、何も断らない。行ロックを取って読んだ範囲も、使うたびに、いまの持ち主へ分け直すので
   * (rehome)、手放したシャードのものとして残らない。溜めた書き込みは確かめない (M23k。行ごとに持つので、いつも、いまの範囲表の持ち主へ
   * 行く)。
   */
  private assertInPlace(routing: Routing): void {
    if (!this.db.faults.refuseMovedLockedRead) return;
    for (const [shard, spans] of this.spans) {
      const mine = regionsOf(routing, shard);
      const kept = (x: Interval) => covered(x, mine);
      for (const sp of spans) {
        if (sp.since === undefined) continue;
        const moved = isWideSpan(sp) ? (sp.claim ?? []).some((x) => !kept(x)) : sp.kind !== "table" && sp.sk !== undefined && ownerOf(routing, sp.sk) !== shard;
        if (moved) throw new ConflictError(`rows this transaction read under a lock moved to another shard in a split (${sp.table}); roll back and run the transaction again`);
      }
    }
  }

  /**
   * 同じ取引 (BEGIN から) の、前の区切りで読んだ範囲。DDL が区切りを作るたびに、次の取引へ引き継ぐ。
   * 取引が読んだ表を DROP するときに、読んだ後に別の接続が書いていないかを確かめる (Db.changeSchema の mode guard)。
   */
  earlier: ReadRecord[] = [];

  /** この取引が読んだ範囲。確定した後に呼ぶ。 */
  readRecord(): ReadRecord[] {
    const T = this.T ?? 0;
    // 欠陥のスイッチ guardFromCommitTs: 書いていないシャードでも確定の時刻を使う。確定の時刻を見ていないシャードの書き込みを見落とす。
    // 書いたシャードは、確定の参加者 (取引の範囲表の持ち主) である。
    const owners = this.writesOn(this.cat.routing, "commit");
    const wrote = (shard: string) => this.db.faults.guardFromCommitTs || owners.has(shard);
    return [...this.spans].map(([shard, spans]) => ({
      shard, spans,
      from: this.commitTs !== undefined && wrote(shard) ? Math.max(T, this.commitTs) : T,
    }));
  }

  /** 以後、この取引の文と COMMIT を、この誤りで失敗させる。ROLLBACK は通る。 */
  doom(e: Error): void {
    this.doomed = e;
  }
  private doomed: Error | null = null;

  /** まだ何も読み書きしていない。 */
  get untouched(): boolean {
    return this.spans.size === 0 && this.writes.size === 0;
  }

  /**
   * 取引の最初の文が、答えを返す前に断られた (表の書き込み禁止か、古い表定義)。その文が記録した読みを捨てて、何もしていない取引に戻す。
   * 戻せたら true を返す。呼び出し側は、新しい表定義で計画し直す (rebase)。
   * 行を集める経路 (基準経路) の文は、ロックを求める前に、行を読む。最適化の経路の文は、読む前にロックを求めるので、断られたときに、
   * 何も記録していない。捨てないと、同じ文が、経路によって、計画し直せたり (通る)、直せなかったり (SQLITE_BUSY) する。
   * 文は答えを返していないので、取引は何も見ていない。読み取り時刻も捨てる (新しい表定義の計画は、DDL より後の時刻で読む)。
   * 行ロックを取っていたら、戻さない (ロックを持つ取引は、DDL のほうが待つ。取引は、自分の表定義のまま続ける)。
   */
  unread(): boolean {
    if (this.writes.size > 0 || this.lockShards.size > 0 || this.lockTables.size > 0) return false;
    this.spans.clear();
    this.views.clear();
    this.T = undefined;
    this.wantsFresh = true;
    return true;
  }

  /** 取引が、表 table の行ロックを持つ (と、Worker が信じる) か。 */
  holdsLocksOn(table: string): boolean {
    return this.lockTables.has(objectKey(table));
  }

  /**
   * 別の版の Worker が書き出した取引 (BATON_FORMAT。Db.restore)。読まずに、やり直せる競合で失敗させる取引にする。書き出すときは、受け取った
   * 書き出しをそのまま返す (次の要求でも、同じ誤りで失敗する。この版の空の取引として書き出すと、次の要求で、失敗しない取引に戻り、COMMIT が
   * 後の文だけを確定する)。ROLLBACK は通る。
   */
  static foreign(db: Db, cat: Catalog, d: TxnDump): Txn {
    const tx = new Txn(db, cat, typeof d.id === "string" ? d.id : "t-unknown");
    tx.doom(new ConflictError(`the transaction in this baton was written by a Worker of another version (baton format ${String(d.format ?? 1)}, this Worker reads ${BATON_FORMAT}); roll back and run the transaction again`));
    tx.foreignDump = d;
    return tx;
  }
  private foreignDump: TxnDump | null = null;

  /** 接続を跨ぐ取引のために状態を書き出す。Worker は状態を持たないので Hrana の baton に載せる。 */
  dump(): TxnDump {
    if (this.foreignDump) return this.foreignDump;
    // 書き出した取引の COMMIT は、送り直せる。シャードに触れていれば、ここで home を決めて載せる。
    this.batoned = true;
    if (this.home === null) {
      const { parts } = this.commitParts();
      if (parts.length > 0) this.home = this.anchorAmong(parts);
    }
    // 行ごとの集まりを写すだけで、範囲表を持たない (M23k)。答えたシャードは、欠陥のスイッチのために載せる。
    const m = (x: Map<string, Buffered>) => [...x].map(([k, b]) => [k, b.c, b.shard] as const);
    return {
      format: BATON_FORMAT, id: this.id, schema: this.cat.schema, earlier: this.earlier, T: this.T, writes: m(this.writes), spans: [...this.spans],
      pessimistic: this.pessimistic, lockReads: this.lockReads, lockOwner: this.lockOwner,
      saves: [...this.saves].map(([k, v]) => [k, { writes: m(v.writes), spans: [...v.spans] }] as const),
      ...(this.views.size > 0 ? { views: [...this.views].map(([k, v]) => [k, [...v]] as [string, string[]]) } : {}),
      ...(this.lockShards.size > 0 ? { locks: { tables: [...this.lockTables], shards: [...this.lockShards] } } : {}),
      ...(this.lease ? { lease: this.lease } : {}),
      ...(this.home !== null ? { home: this.home } : {}),
    };
  }

  /**
   * 書き出した取引を組み立て直す。cat は、いまのスナップショットである。
   * 書き出した後で、ほかの接続の DDL が確定していても、取引を失敗させない。取引は、最初に読むか書くかしたときの表定義で続く。その
   * 表定義は、Meta の列を、取引が運ぶ epoch まで畳んだものである (Cluster.catalogAt)。範囲表は、いまのものを使う。古くなるのは、
   * その DDL が変えた表に頼る文と COMMIT だけで、シャードが断る (docs/design-catalog-epoch.md の「表ごとの epoch」の「Worker」)。
   * 新しい表定義を名乗らせるわけにはいかない (Txn.catalog)。何もしていない取引は、いまの表定義で続ける。
   * 段 3 までは、表定義全体の epoch が変わっていれば、ここで取引を失敗させた (欠陥のスイッチ doomOnSchemaChange)。
   */
  static async load(db: Db, cat: Catalog, d: TxnDump): Promise<Txn> {
    const tx = Txn.restore(db, cat, d);
    // 何もしていない取引は、いまの表定義で続けてよい。欠陥のスイッチ repinOnRestore は、読み書きした取引にも、いまの表定義を名乗らせる。
    if (tx.untouched || db.faults.repinOnRestore || d.schema === cat.schema) return tx;
    if (db.faults.doomOnSchemaChange) {
      // 表定義の epoch は書き出し直しても変わらないので、次の要求でも、その次でも失敗する。
      tx.cat = { ...cat, schema: d.schema };
      tx.doom(new ConflictError(`the schema changed while the transaction was open (schema epoch ${d.schema} to ${cat.schema}); roll back and run the transaction again`));
      return tx;
    }
    tx.cat = await db.cluster.catalogAt(d.schema);
    return tx;
  }

  private static restore(db: Db, cat: Catalog, d: TxnDump): Txn {
    const tx = new Txn(db, cat, d.id);
    const m = (x: TxnDump["writes"]) => new Map(x.map(([k, c, shard]) => [k, { c, shard }] as const));
    tx.earlier = d.earlier ?? [];
    tx.T = d.T;
    tx.pessimistic = d.pessimistic;
    tx.lockReads = d.lockReads;
    tx.lockOwner = d.lockOwner;
    tx.replaceWrites(m(d.writes));
    tx.spans = new Map(d.spans);
    tx.saves = new Map(d.saves.map(([k, v]) => [k, { writes: m(v.writes), spans: new Map(v.spans) }]));
    tx.views = new Map((d.views ?? []).map(([k, v]) => [k, new Set(v)]));
    tx.lockTables = new Set(d.locks?.tables ?? []);
    tx.lockShards = new Set(d.locks?.shards ?? []);
    tx.lease = d.lease ?? null;
    tx.home = typeof d.home === "string" ? d.home : null;
    tx.batoned = true;
    return tx;
  }

  /** savepoint の写しは、行ごとの書き込みの集まりを写すだけである (M23k)。戻した書き込みの宛先も、使うときに引く。 */
  savepoint(name: string): void {
    this.saves.set(name.toLowerCase(), { writes: new Map(this.writes), spans: new Map(this.spans) });
  }
  rollbackTo(name: string): void {
    const s = this.saves.get(name.toLowerCase());
    if (!s) throw new SqlError(`no such savepoint: ${name}`);
    this.replaceWrites(new Map(s.writes));
  }
  release(name: string): void {
    if (!this.saves.delete(name.toLowerCase())) throw new SqlError(`no such savepoint: ${name}`);
  }

  /** 利用者の文と確定の列 (Turns)。 */
  private turns = new Turns();

  /**
   * いまの利用者の文 (か COMMIT) の期限 (M23m。STATEMENT_DEADLINE_MS)。文の番が来たときに決める (queryNow、commitNow、Db の文の setTurn)。
   * 計画の途中の読みと、文が分けた文は、外の文の期限を使う。文の入口を通らない内部の取引 (index を作る取引) は、最初に要るときに決める。
   */
  private until: number | null = null;
  /** この取引を中で実行する、外の文の期限 (Db の autocommit の文を、取引として実行するとき。Db.transaction)。 */
  outer: number | null = null;
  /**
   * いまの文の期限。autocommit の文を取引として実行するときは、外の文の期限である (M23p の KIND 4 の SHARED。中の文も中の確定も、外の文の
   * 1 つの期限を分け合う)。2026-11-18 までは、中の文 (Db.transaction の fn が送る文。利用者の文の入口を通らない) が、最初の要求のときに
   * 自分の期限を決めていた。欠陥のスイッチ innerCommitOwnDeadline は、中の文と中の確定に、自分の期限を持たせる (m23p_auto2_red_fresh_deadline)。
   */
  deadline(): number {
    return (this.until ??= (this.db.faults.innerCommitOwnDeadline ? null : this.outer) ?? this.db.rt.now() + STATEMENT_DEADLINE_MS);
  }
  /** 取引の要求は、いまの利用者の文 (か COMMIT) の期限の残りを運ぶ (ReadScope.statementLeft)。 */
  protected override statementDeadline(): number {
    return this.deadline();
  }
  /** 利用者の文の番が来た (Db の文。期限は、その文が決めたもの)。 */
  setTurn(deadline: number): void {
    this.until = deadline;
  }
  private startTurn(): void {
    this.until = (this.db.faults.innerCommitOwnDeadline ? null : this.outer) ?? this.db.rt.now() + STATEMENT_DEADLINE_MS;
  }

  /**
   * 利用者の文の入口。取引の文は、受け取った順に 1 つずつ実行する (Turns)。欠陥のスイッチ overlapStatements は、並べて実行する
   * (2026-11-18 までの形。並べた文が、同じ取引の書き込みを重ねずに読み、失敗した文の巻き戻し (atomically) が、並んだ別の文の書き込みまで
   * 戻した。test/overlapping-statements.test.ts)。
   */
  query(sql: string, params: Params = []): Promise<QueryResult> {
    if (this.db.faults.overlapStatements) return this.queryNow(sql, params);
    return this.turns.run(() => this.queryNow(sql, params));
  }

  private async queryNow(sql: string, params: Params): Promise<QueryResult> {
    this.startTurn();
    this.sqls.push(sql);
    let last = new QueryResult([], []);
    for (const stmt of parseStatements(sql)) last = await this.statement(stmt, params);
    return last;
  }

  /**
   * 文を、取引の表定義と範囲表で計画して実行する。1 回の試みは、取引のスナップショットを 1 つ持つ (Attempt)。範囲の移動で断られたか
   * (reroute)、送る前の確かめで、取引のスナップショットが試みのものでなくなっていたら (Replan)、試みを捨てて、新しい範囲表で計画し直す。
   * 捨てた試みの要求は送り直さず、答えも使わない。計画し直すと、宛先と文の分け方 (複数行の INSERT のまとめ) が、新しい範囲表で
   * 決まり直すからである。
   * 試みが採番した rowid は、試みを捨てるか、文が失敗したら戻す (Taken、Db.giveBack)。文が失敗しても、溜めた変更は文の前に戻る
   * (atomically) ので、番号はどこにも使われていない。outer は、この文を中に含む試みの控えである (INSERT … SELECT が分けた文など)。
   */
  async statement(stmt: Node, params: Params, outer: Taken | null = null): Promise<QueryResult> {
    if (this.doomed) throw this.doomed;
    const source = text(stmt);
    // 欠陥のスイッチ keepAnswersOnReplan だけが使う、捨てた試みの答え。
    let kept: ReadonlyMap<string, ExecRes> | null = null;
    // 範囲の移動による断りでやり直した数え (retryMove)。
    const moves: MoveRetries = { refused: 0, dropped: 0, waits: 0 };
    for (let attempt = 0; ; attempt++) {
      // 試みは、いまの取引のスナップショットを 1 つ持つ。計画も、実行も、それだけを使う (Attempt)。
      const a = this.attempt(kept);
      const taken = new Taken(outer);
      try {
        return await runPlanned(attempt === 0 ? stmt : parseStatements(source)[0], source, params, a.cat, this.planContext(taken), (p) => this.execute(a, p, taken));
      } catch (e) {
        this.db.giveBack(taken.list);
        const replan = e instanceof Replan;
        if (!(await this.retryMove(e, a.cat, moves))) throw e;
        if (this.db.faults.keepAnswersOnReplan && replan) kept = new Map([...(a.kept ?? []), ...a.answers]);
      }
    }
  }

  /**
   * 範囲の移動で断られた文の試み e の後、文をやり直すか (docs/design-refresh-across-move.md の「Worker 側の残り (2026-11-17)」の 3、
   * モデル M23m)。範囲の移動による断り (`not owner`、受け取り中の `migrating`、送る前の確かめが捨てた試み Replan) でなければ false を返す
   * (呼び出し側は e を投げる)。plannedWith は、断られた試みのスナップショットである。
   *   やり直す回数は数えない。文の期限 (deadline) が来ていれば、SQLITE_BUSY で失敗させる (StatementBusy。`not owner` と `migrating` は、
   *     利用者に返さない)。
   *   すぐにやり直すのは、断りが、より新しい範囲表を運ぶときだけである (PROGRESS)。試みを捨てた (取引のスナップショットは、もう新しい)、
   *     ほかの道が取り替えた、取り直した範囲表の epoch が試みのものより大きい (reroute)。
   *   新しい範囲表のない断り (受け取り中の `migrating` と、より新しい範囲表のない `not owner`) では、待ってから尋ね直す (pause)。
   * 欠陥のスイッチ rerouteCount は、2026-11-18 までの形 (回数で抑え、`migrating` と、より新しい範囲表のない断りは、そのまま返す)、
   * retryWithoutProgress は、待たずに尋ね直す。
   */
  async retryMove(e: unknown, plannedWith: Catalog, s: MoveRetries): Promise<boolean> {
    const f = this.db.faults;
    const replan = e instanceof Replan;
    const migrating = isRefusalWithoutTable(e);
    if (!replan && !migrating && !isRouteRefusal(e)) return false;
    if (f.rerouteCount) {
      if (migrating || (replan ? s.dropped >= REPLANS : s.refused >= REROUTES) || !(await this.reroute(e, plannedWith))) return false;
      if (replan) s.dropped++;
      else s.refused++;
      return true;
    }
    const until = this.deadline();
    if (this.db.rt.now() >= until) throw new StatementBusy("statement");
    if (!migrating && (await this.reroute(e, plannedWith))) return true;
    if (!f.retryWithoutProgress) await pause(this.db.rt, s.waits++, until);
    return true;
  }

  /** 計画の途中で表を読む式は、この取引の読みとして実行する。読んだ範囲が commit で検証される。taken は、計画している試みの控えである。 */
  planContext(taken: Taken | null = null): PlanContext {
    return {
      ...this.db.planContext(this.cat, taken),
      read: async (sql, params) => (await this.statement(parseStatements(sql)[0], params, taken)).values[0] ?? null,
    };
  }

  /**
   * BEGIN IMMEDIATE の主キー読みはロックを取って最新を読む。本物の SQLite も先に書き込みロックを取る。
   * 楽観の読みのまま後で同じ行を書くと、検証で競合になるのが正しい動きなので、ホットな行が崩壊する。
   */
  protected override async shardRead(a: Attempt, p: Extract<Plan, { kind: "shard" }>, t: Target): Promise<ExecRes> {
    if (!this.lockReads || !p.pk || p.tables.length !== 1) return super.shardRead(a, p, t);
    const { tables, columns } = await this.db.shapeOf(p.sql, a.cat, p.tables, false);
    return this.dml(a, t.shard, {
      sql: p.sql, params: p.params, columns, spans: statementSpans({ tables, sks: t.sks, pk: p.pk, write: false }),
      lockRows: [{ table: p.tables[0]!.name, pk: p.pk }],
      ...(p.indexed ? { rely: { write: p.indexed } } : {}),
    });
  }

  /**
   * BEGIN IMMEDIATE の主キーの読みが、行を集める経路 (基準経路) で実行される。行を集める前に、その行のロックを取る。最適化の経路
   * (shardRead) は、ロックを取って読む。取らないと、取引が行ロックを持つかどうかが、文の経路で変わり、表定義の変更との結果も変わる
   * (ロックを持つ取引は、DDL のほうが待つ。まだ何も読んでいない取引のロックの要求は、DDL の後ろで待ち、DDL の後の表定義で計画し直す。
   * ロックを取らずに読んだ取引は、DDL の後で断られる)。ロックを取る要求は行を読まない (LOCK_SQL)。行は、その後で、取引の読み取り時刻で
   * 集める。取引の最初の文なら、読み取り時刻は、ロックを取った時刻になる。後の文では、読み取り時刻とロックの間に別の接続がその行を
   * 確定していれば、COMMIT が競合になる (範囲で書く文と同じ。最適化の経路は、最新を読むので、競合にならない)。
   */
  protected override lockRead(a: Attempt, row: { table: string; sk: string; pk: string }): Promise<void> | null {
    if (!this.lockReads) return null;
    // 行の持ち主は、試みのスナップショットの範囲表で決める (Attempt)。
    const [t] = groupByShard(a.cat.routing, [row.sk]);
    if (!t) return null;
    return this.dml(a, t.shard, {
      sql: LOCK_SQL, params: [], columns: ["locked"],
      spans: [rowSpan(row.table, row.pk, row.sk)],
      lockRows: [{ table: row.table, pk: row.pk }],
    }, { overlay: false }).then(() => undefined);
  }

  /**
   * 悲観的な取引では最新の状態で実行してロックを取る。読んだ範囲は F から検証する。
   * overlay は、文が取引自身の書き込みを読むときに要る。何も読まない要求 (lockWritten) には送らない (シャードが巻き戻す書き込みも課金される)。
   */
  private async dml(a: Attempt, shard: string, req: Outgoing, o: { overlay?: false } = {}): Promise<ExecRes> {
    if (!this.pessimistic) return this.call(a, shard, req);
    // 送る前の確かめ (Attempt)。ロックを取る要求も、試みのスナップショットで作る。
    this.assertPlanned(a, shard, req);
    this.lockOwner ??= { txn: this.txnId, start: this.db.startStamp() };
    const cat = this.snapshotAt(a, shard, req);
    a.note(this.db.faults, shard, req);
    const spans = withClaims(cat.routing, shard, req.spans);
    const { rely, ...wire } = req;
    // 取引が行ロックを持つ表。この文が、その表の書き込み禁止に当たったら、シャードは、断るときに、その行のロックを与える (M24 の HOLD)。
    const lease = this.leaseNow();
    const lock: LockOwner = { ...this.lockOwner, ...(lease ? { lease } : {}), ...(this.lockTables.size > 0 ? { holds: [...this.lockTables] } : {}) };
    const res = await cutAtDeadline(this.db, this.db.shardOf(shard).exec({
      ...wire, spans, T: this.T, minTs: this.db.token, deps: depsOf(cat, this.db.faults, spans, rely), epoch: cat.epoch,
      overlay: o.overlay === false ? [] : this.overlay(cat, shard, spans),
      lock, ...this.statementLeft(),
    }), this.deadline()).catch((e) => {
      // 断ったシャードが、ロックを与えた。取引がロックを持ち得るシャードに数える (範囲は記録されないので、ここで覚える)。
      if (tableLockOf(e)?.held) this.lockShards.add(shard);
      return rerouted(e);
    });
    this.T ??= res.T;
    this.db.observe(res.hlc);
    if (wire.write || wire.lockRows) {
      this.lockShards.add(shard);
      for (const c of res.changes) this.lockTables.add(objectKey(c.table));
      for (const r of wire.lockRows ?? []) this.lockTables.add(objectKey(r.table));
    }
    this.record(shard, spans.map((s) => ({ ...s, since: res.F })), rely?.views);
    if (res.error !== undefined) throw new SqlError(res.error);
    return res;
  }

  /** rollback でロックを手放す。届かなくても TTL で消える。書き込み禁止で断られて、ロックだけを与えられたシャードにも送る。 */
  async unlockAll(): Promise<void> {
    if (!this.lockOwner) return;
    const shards = new Set([...this.spans.keys(), ...this.lockShards]);
    await Promise.allSettled([...shards].map((id) => this.db.shardOf(id).unlock({ txn: this.txnId })));
  }

  /** 文の途中で失敗したら、その文の変更だけを取り消す。SQLite の文の原子性と同じである。 */
  private async atomically(fn: () => Promise<QueryResult>): Promise<QueryResult> {
    // 行ごとの書き込みの集まりの控え (M23k。値は書き換えないので、Map を写すだけでよい)。
    const saved = new Map(this.writes);
    const savedBytes = this.writeBytes;
    try {
      const out = await fn();
      // 大きすぎる取引は、上限を超えさせた文で断る。COMMIT まで待つと、どの文が原因か分からない。
      this.assertWriteSetBudget();
      return out;
    } catch (e) {
      this.writes = saved;
      this.writesVersion++;
      this.writeBytes = savedBytes;
      throw e;
    }
  }

  /**
   * 計画 p を、試み a として実行する。p は、a のスナップショットで計画したものである。taken は、計画した試みの控えである
   * (INSERT … SELECT が分けた文の採番を、そこへ入れる)。
   */
  async execute(a: Attempt, p: Plan, taken: Taken | null = null): Promise<QueryResult> {
    if (this.doomed) throw this.doomed;
    // 取引の文である。lease の残りが少なければ延ばし、ロックを持つシャードへ renew を、文と並べて送る (beat)。
    const renewed = this.beat();
    if (!renewed) return this.run(a, p, taken);
    try {
      return await this.run(a, p, taken);
    } finally {
      await renewed;
    }
  }

  private async run(a: Attempt, p: Plan, taken: Taken | null): Promise<QueryResult> {
    switch (p.kind) {
      case "write": return this.atomically(() => this.write(a, p));
      case "wasmWrite": return this.atomically(() => this.wasmWrite(a, p));
      case "insertSelect": return this.atomically(() => this.insertSelect(a, p, taken));
      case "noop":
        return new QueryResult([], []);
      case "ddl":
      case "tcl":
        throw new SqlError(p.kind === "tcl"
          ? "unsupported: BEGIN, COMMIT, ROLLBACK and SAVEPOINT inside a transaction object; use the object's own methods"
          : "unsupported: a schema change inside a transaction");
      default: return this.read(a, p);
    }
  }

  private async write(a: Attempt, p: Extract<Plan, { kind: "write" }>): Promise<QueryResult> {
    const out: { columns: string[]; values: Value[][] } = { columns: [], values: [] };
    let changes = 0;
    // 宛先ごとの、入れた行。文の lastInsertRowid は、これを VALUES の順に並べて決める (valuesOrder)。
    const inserted: { rows?: WriteTarget["rows"]; inserted: Pick<Change, "table" | "pk">[] }[] = [];
    // 利用者の RETURNING の列名。書き換える前の文を、Worker の SQLite でコンパイルして取る。
    const columns = p.returning ? (await this.db.compiled(p.returning, a.cat)).columns : [];
    const one = async (t: WriteTarget, target: Target) => {
      // index 経由の UPDATE と DELETE は、文を shard key に絞らずに送る。読みと同じく、span も絞らない。
      // 絞ると、ほかの行の確定済みで適用待ちの更新が決着されず、文がその行を古い値から書き換えてしまう。
      const tables = await this.db.tablesOf(t.sql, a.cat, p.tables ?? [p.def], true);
      const spans = statementSpans({ tables, sks: target.sks, pk: t.pk, write: true, uniqueReads: t.uniqueReads });
      const res = await this.dml(a, target.shard, { sql: t.sql, params: t.params, columns, spans, write: t.write, rely: { write: [p.def.name] } });
      if (res.columns.length) out.columns = res.columns;
      out.values.push(...res.values);
      changes += res.count ?? res.changes.length;
      inserted.push({ rows: t.rows, inserted: res.inserted ?? [] });
      // 悲観的な取引では、シャードが文を実行するときに、変えた行のロックを取っている (dml)。
      const locking = this.wrote(a, res.changes.map((change) => ({ shard: target.shard, change })));
      if (locking) await locking;
      // 1 シャードへ送った文は、別のシャードの行との衝突を解決できない。衝突を自分で解決する文なら、基準経路で実行し直す。
      await this.indexChanges(a, res.changes, resolvesConflicts(t.sql) ? "resolve" : "fail");
    };
    const jobs: { t: WriteTarget; target: Target }[] = [];
    for (const t of p.targets) for (const target of await this.resolve(a, t.route)) jobs.push({ t, target });
    // 最初の要求で T を決めてから、シャードごとに並列に流す。同じシャードの中は順序を保つ。
    const byShard = new Map<string, typeof jobs>();
    for (const j of jobs) byShard.set(j.target.shard, [...(byShard.get(j.target.shard) ?? []), j]);
    if (jobs[0]) {
      const head = jobs[0];
      await one(head.t, head.target);
      byShard.get(head.target.shard)!.shift();
    }
    // 全部のシャードの応答を待ってから失敗を返す。1 つのシャードの失敗で先に返すと、まだ応答を待っているシャードの変更が、
    // 文を取り消した後 (atomically) に取引へ入る。基準経路で実行し直すときも同じで、失敗した文の変更が確定した
    // (2026-11-13 の Codex の 2 回目の見直し、指摘 2。test/shard-limits.test.ts の「stays atomic」)。
    const settled = await Promise.allSettled([...byShard.values()].map(async (list) => {
      for (const j of list) await one(j.t, j.target);
    }));
    // 試みを捨てる知らせ (Replan) があれば、それを先に返す。捨てる試みの、ほかのシャードの誤りは使わない。
    const rejected = settled.filter((r): r is PromiseRejectedResult => r.status === "rejected");
    const failed = rejected.find((r) => r.reason instanceof Replan) ?? rejected[0];
    if (failed) throw failed.reason;
    return new QueryResult(out.columns, out.values, changes, lastInsertRowid(a.cat, valuesOrder(inserted)));
  }

  /**
   * 書き込みの基準経路。行を集めて Worker の SQLite で文を実行し、捕捉した行の変更を、行を持つシャードへ振り分ける。
   *
   * 文の意味は SQLite が決める。そのためには、Worker の SQLite に、文が読む行と、文の結果が衝突し得る行が入っていなければならない。
   * 衝突し得る行は、実行してみるまで分からない (書き込まれる値は、式や DEFAULT で決まる)。そこで、次を繰り返す。
   *
   *   1. 集めた行で文を実行し、変更を捕捉する。
   *   2. 変更後の行と、主キーか UNIQUE の値が同じで、まだ集めていない行を探す (conflicting)。
   *   3. なければ、変更を確定する。あれば、その行を集め足して、1 からやり直す。
   *
   * 集め足した行があれば、無視するか、置き換えるか、UNIQUE 違反にするかは、SQLite が本物の表と同じに決める。
   * 探すための読みは、取引の読みとして範囲に記録されるので、後から同じ値の行が入れば、commit の検証が競合にする。
   * 1 回ごとに集めた行が 1 つ以上増えるので、いつか止まる。止めるのは、集める行数の上限だけである。
   */
  private async wasmWrite(a: Attempt, p: Extract<Plan, { kind: "wasmWrite" }>): Promise<QueryResult> {
    const catalog = (t: string) => {
      const d = findTable(a.cat, t);
      if (!d) throw new SqlError(`no such table: ${t}`);
      return d;
    };
    // 文が書く表。行を集める読みも、衝突し得る行を探す読みも、その表には書き込みの epoch で頼る。index の DDL が確定した後の古い計画を、
    // COMMIT まで待たずに、文の時点で断らせる。
    const write = [p.def.name];
    const loaded = await this.collect(a, p.scans, p.sql, write);
    // 利用者の RETURNING の列名。書き換える前の文を、Worker の SQLite でコンパイルして取る。
    const columns = p.returning ? (await this.db.compiled(p.returning, a.cat)).columns : [];
    // 集めた行の主キー。同じ行を 2 度入れないために持つ。
    const have = new Set<string>();
    for (const l of loaded) for (const key of keysOf(l)) have.add(key);
    // 済ませた探し方。取引は同じ時点を読み続けるので、同じ問いの答えは変わらない。
    const asked = new Set<string>();
    for (;;) {
      const w = await this.scratch(a, loaded);
      try {
        // 変更を捕捉するための表を作る前に確かめる。作った後では、文が見る表定義に、その表が混ざる。
        if (w.reads(p.sql).metadata) throw new SqlError(METADATA_IN_WRITE);
        for (const ddl of CAPTURE_TABLES) w.exec(ddl);
        // 捕捉の trigger は、Worker の SQLite を作った表定義 (試みのスナップショット) で作る。計画の表定義 (p.tables) は、計画した後に取引が
        // 新しい版で始まると古い。古い版の trigger は列の少ないタプルを書き、新しい列の値を落とす (REPLACE が入れ直した行の既定値など)。
        // 行イメージが列名を持っていた間は、変更後の行を本体から読み直していたので、見えなかった (test/setup.ts の行イメージの検査が
        // 基準経路だけの実行の test/ddl-concurrent.test.ts で見つけた)。
        for (const d of p.tables) for (const ddl of captureDdl(catalog(d.name))) w.exec(ddl);
        w.exec(`PRAGMA recursive_triggers = ON`);
        w.exec(`INSERT INTO __cap_on VALUES (1)`);
        // 利用者の RETURNING は、項ごとに要素の式に書き換えてある (src/sql/returning.ts)。TEXT は BLOB で届くので、NUL で切れない。
        const returned = [...w.query(p.sql, p.params).rows].map((row) => row.map(decodeReturned));
        // 変更した行の数は、SQLite の数え方そのままである。REPLACE が消した行は数えない。
        const counted = w.raw(`SELECT changes()`).values[0]?.[0] as number;
        // 文の lastInsertRowid は、捕捉が記録した、入れた行から決める (lastInsertRowid)。Worker の SQLite の last_insert_rowid() は
        // 読まない。捕捉の印の INSERT (__cap_on) の rowid や、利用者に見えない rowid を返すからである。
        const { changes, inserted } = capturedChanges(w, catalog);
        const more = await this.conflicting(a, changes, catalog, have, asked, write);
        if (more.length > 0) {
          loaded.push(...more);
          this.withinRowBudget(have.size);
          continue;
        }
        // 書いた行を、持ち主のシャードの変更として取引へ入れる。悲観的な取引では、ここでロックを取る (wrote)。
        const locking = this.wrote(a, changes.map((change) => ({ shard: ownerOf(a.cat.routing, change.sk), change })));
        if (locking) await locking;
        // 同じ値の行は全部ここにあり、SQLite が一意性を確かめ終えている。index の項目は、確かめ直さずに書く。
        await this.indexChanges(a, changes, "trusted");
        return new QueryResult(columns, returned, counted, lastInsertRowid(a.cat, inserted));
      } finally {
        w.close();
      }
    }
  }

  /**
   * 変更後の行と衝突し得る行のうち、まだ集めていないものを読む。
   * 衝突し得るのは、同じ主キーの行、同じシャード内 UNIQUE の値の行、同じシャードをまたぐ UNIQUE の値の行である。
   * シャードをまたぐ UNIQUE は、index の表を引いて、行の場所を知る。NULL のある値は、どの行とも衝突しない。
   */
  private async conflicting(a: Attempt, changes: Change[], catalog: (t: string) => TableDef, have: Set<string>, asked: Set<string>, write: readonly string[]): Promise<Loaded[]> {
    // 行の持ち主のシャードへの問いを、表と shard key の値ごとにまとめる。1 つの行が 2 つの条件に当たっても、1 回だけ返る。
    const wanted = new Map<string, { def: TableDef; sk: string; conds: { sql: string; params: Value[] }[] }>();
    const want = (def: TableDef, sk: string, cols: string[], vals: Value[], op: "=" | "IS") => {
      const id = `${def.name}\0${sk}\0${cols.join("\0")}\0${keyString(vals)}`;
      if (asked.has(id)) return;
      asked.add(id);
      const key = `${def.name}\0${sk}`;
      const g = wanted.get(key) ?? { def, sk, conds: [] };
      wanted.set(key, g);
      g.conds.push({ sql: `(${joinTerms(cols.map((c) => `${q(def.name)}.${q(c)} ${op} ?`), "AND")})`, params: vals });
    };
    for (const c of changes) {
      if (!c.after) continue;
      const def = catalog(c.table);
      // 主キー。新しく現れた主キーに、行が既にあるか。
      if (c.before === null && !have.has(`${def.name}\0${c.pk}`)) want(def, c.sk, def.pk, pkValues(c.pk), "IS");
      // シャード内の UNIQUE。shard key を含むので、同じ値の行は同じ shard key の値の中にある。`=` は列の照合順序で比べる。
      for (const cols of def.uniques) {
        const vals = cols.map((col) => imageAt(def, c.after!, col));
        if (vals.some((v) => v === null)) continue;
        if (c.before && cols.every((col, i) => keyString([imageAt(def, c.before!, col)]) === keyString([vals[i]!]))) continue;
        want(def, c.sk, cols, vals, "=");
      }
      // シャードをまたぐ UNIQUE。index の表を引き、同じ値を持つ行の主キーと場所を知ってから、その行を読む。
      for (const ix of def.globalIndexes) {
        const keyOf = (r: Tuple | null): string | null => {
          if (!r) return null;
          const vals = ix.columns.map((col) => imageAt(def, r, col));
          return vals.some((v) => v === null) ? null : keyString(vals);
        };
        const k = keyOf(c.after);
        if (k === null || k === keyOf(c.before) || asked.has(`${ix.table}\0${k}`)) continue;
        asked.add(`${ix.table}\0${k}`);
        const sk = keyString([k]);
        // 並べて出さない。取引の最初の読みが 2 つ並ぶと、読む時点が 2 つでき、片方は検証の窓から漏れる。
        const hit = await this.call(a, ownerOf(a.cat.routing, sk), {
          sql: `SELECT "pk", "sk" FROM ${q(ix.table)} WHERE "k" = ?`, params: [k], columns: ["pk", "sk"],
          spans: [rowSpan(ix.table, keyString([k]), sk)],
        });
        for (const [pk, at] of hit.values) {
          if (!have.has(`${def.name}\0${pk as string}`)) want(def, at as string, def.pk, pkValues(pk as string), "IS");
        }
      }
    }
    const out: Loaded[] = [];
    // 問いが多いと、1 つの走査が DO の SQLite の上限 (変数 100 個、文 100 KB) を超える。上限に収まる数ずつに分けて読む
    // (src/shard-limits.ts。基準経路の走査は、作りとして上限に収める)。
    const batches: { def: TableDef; sk: string; conds: { sql: string; params: Value[] }[] }[] = [];
    for (const g of wanted.values()) {
      let batch: typeof g.conds = [];
      const scanOf = (conds: typeof g.conds): Scan => {
        // 問いの数だけ OR でつなぐと、式の木が問いの数だけ深くなる (DO の SQLite の上限は 100)。釣り合った木に組む。
        const where = joinTerms(conds.map((x) => x.sql), "OR");
        const params = conds.flatMap((x) => x.params);
        return { table: g.def, sql: `SELECT ${scanList(g.def)} FROM ${q(g.def.name)} WHERE ${where}`, params, sks: [g.sk], where: { alias: g.def.name, sql: where, params }, columns: scanColumns(g.def) };
      };
      for (const c of g.conds) {
        const next = [...batch, c];
        const s = scanOf(next);
        if (batch.length > 0 && !scanFits(s)) {
          batches.push({ def: g.def, sk: g.sk, conds: batch });
          batch = [c];
        } else batch = next;
      }
      if (batch.length > 0) batches.push({ def: g.def, sk: g.sk, conds: batch });
    }
    for (const g of batches) {
      const where = joinTerms(g.conds.map((x) => x.sql), "OR");
      const params = g.conds.flatMap((x) => x.params);
      const scan: Scan = { table: g.def, sql: `SELECT ${scanList(g.def)} FROM ${q(g.def.name)} WHERE ${where}`, params, sks: [g.sk], where: { alias: g.def.name, sql: where, params }, columns: scanColumns(g.def) };
      const { columns, rows } = await this.scan(a, scan, undefined, { write });
      const found: Loaded = { table: g.def, columns, rows: [] };
      keysOf({ table: g.def, columns, rows }).forEach((key, i) => {
        if (have.has(key)) return;
        have.add(key);
        found.rows.push(rows[i]!);
      });
      if (found.rows.length > 0) out.push(found);
    }
    return out;
  }

  /**
   * INSERT … SELECT。SELECT を読み、読んだ行を引数にした INSERT … VALUES に分けて、順に実行する。分けた文の結果を、1 つの文の結果に
   * まとめる。RETURNING の行はつなぎ (前は捨てていた。計画書の未解決の問題 40)、変更した行の数は足し、lastInsertRowid は、最後に
   * 行を入れた文のものである。分けた文は VALUES の順に流すので、文の間の順は SQLite が入れる順と同じである。
   * 結果の列名は、元の文を Worker の SQLite でコンパイルして取る。行を 1 つも入れなくても、RETURNING の列名を返す (SQLite と同じ)。
   * taken は、この文を計画した試みの控えで、分けた文の採番もそこへ入れる (文が失敗したら、外の試みが戻す)。
   */
  private async insertSelect(a: Attempt, p: Extract<Plan, { kind: "insertSelect" }>, taken: Taken | null): Promise<QueryResult> {
    // 読みは型つきなので、読んだ値は型のある値である。INTEGER と REAL を取り違えずに、そのまま引数として束縛し直せる。
    const src = await this.read(a, p.select);
    const cols = p.columns ? `(${p.columns.map(q).join(", ")}) ` : "";
    const values: Value[][] = [];
    let changes = 0;
    let last: bigint | null = null;
    // DO の bound parameter の上限 (100) に収まる行数ずつ流す。
    const width = Math.max(1, src.columns.length);
    const per = Math.max(1, Math.floor((100 - p.tailParams.length) / width));
    for (let at = 0; at < src.values.length; at += per) {
      const chunk = src.values.slice(at, at + per);
      const rows = chunk.map((row) => `(${row.map(() => "?").join(", ")})`).join(", ");
      const sql = `${p.head} ${cols}VALUES ${rows}${p.tail ? ` ${p.tail}` : ""}`;
      this.sqls.push(sql);
      const r = await this.statement(parseStatements(sql)[0], [...chunk.flat(), ...p.tailParams], taken);
      values.push(...r.values);
      changes += r.changes;
      last = r.lastInsertRowid ?? last;
    }
    const columns = p.returning ? (await this.db.compiled(p.returning, a.cat)).columns : [];
    return new QueryResult(columns, values, changes, last);
  }

  /**
   * 書き込みの文が変えた行を、取引へ入れる。文をどこで実行したか (シャードの SQLite か、Worker の SQLite か) によらず、文の変更は
   * 全部ここを通る。index の項目 (indexWrite) は通らない。
   *   1. 悲観的な取引 (SQL の BEGIN、baton) では、まだロックのない行のロックを取る (lockWritten)。文書は、書き込みは経路によらず
   *      文の時点で行ロックを取ると約束している (docs/sql-language.md の「取引」、docs/design.md の「悲観的な取引」)。シャードで実行した
   *      文 (Txn.write) は、シャードが文を実行するときにロックを取り、変更に F (since) を付けて返すので、ここでは取らない。Worker の
   *      SQLite で実行した文 (Txn.wasmWrite) の行は、ここで取る。前は取らず、別の接続が待たずに書けて、COMMIT が競合になった
   *      (計画書の未解決の問題 36、test/ranged-write-in-begin-takes-no-lock.test.ts)。
   *   2. 行を持ち主のシャードの変更として溜める (buffer)。
   *   3. 文が新しいキーに置いた行 (入れた行と、主キーを書き換えた行) の rowid を採番に知らせる (Db.sawId。以後の採番は、それより
   *      大きくする)。前からあった行の rowid は、その行を入れた文が知らせている。
   * ロックを取らないなら待たない (Promise を返さない)。待ちを 1 つ足すと、並べて送る文の RPC の順序が変わる。
   */
  private wrote(a: Attempt, changes: { shard: string; change: Change }[]): Promise<void> | undefined {
    const finish = () => {
      // 溜める前の確かめ。応答を待つ間に取引の範囲表が取り替わっていたら、溜めずに試みを捨てる (Attempt)。行ごとに溜めるので (M23k)、
      // 溜めた書き込みは、取り替えた後も、いまの持ち主へ行く。この確かめは、行ごとに溜める形には要らないが (M23k の m23k_green は、
      // これなしで確かめた)、残しても安全で、往復が 1 つ増えるだけである。不変条件 A の形を変えないために残す。シャードごとに溜める形
      // (欠陥のスイッチ writesByShard) で外すと、届いた書き込みが手放したシャードの鍵で溜まる (m23k_red_no_buffer_check。noBufferCheck)。
      this.assertCurrent(a);
      for (const { shard, change } of changes) {
        this.buffer(shard, change);
        const def = a.cat.tables[change.table];
        const idColumn = def ? (def.rowidAlias ?? (def.implicitRowid ? "rowid" : null)) : null;
        const id = def && idColumn !== null && change.after && change.before === null ? imageAt(def, change.after, idColumn) : undefined;
        if (typeof id === "bigint") this.db.sawId(def!.name, id);
      }
    };
    const unlocked = this.pessimistic ? changes.filter((x) => x.change.since === undefined) : [];
    if (unlocked.length === 0) return void finish();
    return this.lockWritten(a, unlocked).then(finish);
  }

  /**
   * 試み a の書き込みを溜める前の確かめ。取引のスナップショットが、試みのものでなくなっていたら、試みを捨てさせる (Replan)。
   * 文は、溜めた変更を文の前に戻してから (atomically)、計画し直される。欠陥のスイッチ claimAtSend と recheckResendsOnly は、
   * 確かめない (2026-11-17 までの形)。
   */
  private assertCurrent(a: Attempt): void {
    const f = this.db.faults;
    if (this.cat === a.cat || f.claimAtSend || f.recheckResendsOnly || f.noBufferCheck) return;
    throw new Replan();
  }

  /**
   * 悲観的な取引で、文が書いた行のロックを取る (wrote)。シャードごとに 1 回、行ロックを取る読み (ExecReq.lockRows) を送る。BEGIN IMMEDIATE
   * の主キーの読み (shardRead) と同じ手順で、シャードは行の intent を決着させ、最新の時刻 F でロックを取る (specs/m9_protocol.qnt の
   * ロック読み。待ちは wound-wait)。読む文は行を読まず (LOCK_SQL)、範囲は書いた行の主キーである (持ち主の確かめと intent の決着に使う。
   * 範囲は F から検証される)。
   * 行の値は、文が読んだ時点 T のスナップショットから計算してある。T と F の間に別の接続が同じ行を確定していれば、文が読んだ範囲
   * (T から検証する) が COMMIT で競合になる。変更には F を付けない (書き込みも T から検証する。M9 の F からの検証より厳しい)。
   */
  private async lockWritten(a: Attempt, rows: { shard: string; change: Change }[]): Promise<void> {
    const byShard = new Map<string, Change[]>();
    for (const { shard, change } of rows) byShard.set(shard, [...(byShard.get(shard) ?? []), change]);
    const settled = await Promise.allSettled([...byShard].map(([shard, list]) =>
      this.dml(a, shard, {
        sql: LOCK_SQL, params: [], columns: ["locked"],
        spans: list.map((c) => rowSpan(c.table, c.pk, c.sk)),
        lockRows: list.map((c) => ({ table: c.table, pk: c.pk })),
        rely: { write: [...new Set(list.map((c) => c.table))] },
      }, { overlay: false })));
    const failed = settled.find((r): r is PromiseRejectedResult => r.status === "rejected");
    if (failed) throw failed.reason;
  }

  /**
   * 行の変更 c を溜める (M23k)。鍵は行 (表と主キー) で、シャードを入れない。shard は、その変更を答えたシャードで、欠陥のスイッチだけが
   * 読む (Buffered)。同じ行の 2 回目の変更は、最初の変更の前の行と、最初の確かめの下限 (since) を引き継ぐ。行が分割で動いた後に、
   * 新しい持ち主が答えた 2 回目の変更でも同じである (分け直した書き込みの確かめの下限は変えない。M23k の KEEP_SINCE)。
   */
  private buffer(shard: string, c: Change): void {
    const key = rowKey(c);
    const prior = this.writes.get(key)?.c;
    // 検証の窓は最初の F から取る。2 回目の DML は自分の overlay を読むだけで、他者の変更を見ていない。
    const first = prior?.since !== undefined && c.since !== undefined ? Math.min(prior.since, c.since) : (prior?.since ?? c.since);
    const since = this.db.faults.secondDmlNewSince && c.since !== undefined ? c.since : first;
    const next = prior ? { ...c, before: prior.before, since } : c;
    this.writeBytes += changeBytes(next) - (prior ? changeBytes(prior) : 0);
    this.writes.set(key, { c: next, shard });
    this.writesVersion++;
  }

  /**
   * 取引が変える行の大きさの合計 (行イメージの UTF-8 のバイト数)。上限は取引全体で数える。シャードごとに数えると、同じ取引が、
   * 行が分かれていれば通り、1 つのシャードに集まれば断られる (計画書の不変条件 13、test/shard-limits.test.ts)。
   * 合計が上限以下なら、シャードごとの変更ログの 1 行にも必ず収まる (ShardCore.assertWriteSetFits)。
   */
  private writeBytes = 0;
  /** 書き込みの集まりを丸ごと入れ替える (baton からの組み立て直し、SAVEPOINT への巻き戻し)。合計を数え直す。 */
  private replaceWrites(writes: Map<string, Buffered>): void {
    this.writes = writes;
    this.writesVersion++;
    this.writeBytes = 0;
    for (const b of writes.values()) this.writeBytes += changeBytes(b.c);
  }
  private assertWriteSetBudget(): void {
    if (this.writeBytes > this.db.writeSetBudget) {
      throw new SqlError(`transaction too large: it changes more than ${this.db.writeSetBudget} bytes of rows; split it into smaller transactions`);
    }
  }

  /**
   * グローバル index を同じ取引の参加者として更新する。
   * check は、新しい値を持つ行がほかにないかを、どう確かめるかである。
   *   "fail"    index の表を引き、ほかの行があれば UNIQUE 違反にする。1 シャードへ送った文は、別のシャードの行を見ていない。
   *   "resolve" 同じく引くが、ほかの行があれば基準経路で実行し直す。文が衝突を自分で解決する形のときである。
   *   "trusted" 引かない。基準経路が、同じ値の行を全部集めたうえで SQLite に確かめさせた後である。
   */
  private async indexChanges(a: Attempt, changes: Change[], check: "fail" | "resolve" | "trusted"): Promise<void> {
    const adds: { def: TableDef; ix: GlobalIndexDef; k: string; c: Change }[] = [];
    for (const c of changes) {
      const def = a.cat.tables[c.table];
      for (const ix of def?.globalIndexes ?? []) {
        const keyOf = (r: Tuple | null): string | null => {
          if (!r) return null;
          const vals = ix.columns.map((col) => imageAt(def!, r, col));
          return vals.some((v) => v === null) ? null : keyString(vals);
        };
        const oldK = keyOf(c.before);
        const newK = keyOf(c.after);
        if (oldK === newK) continue;
        if (oldK !== null) this.indexWrite(a, ix, { k: oldK, pk: c.pk, sk: c.sk }, true);
        if (newK !== null) adds.push({ def: def!, ix, k: newK, c });
      }
    }
    // 項目を消すほうを全部済ませてから、足す。1 つの文が、ある行を消して同じ値の行を入れる (REPLACE) とき、
    // 先に足そうとすると、消える行の項目と衝突する。
    for (const add of adds) {
      if (check !== "trusted") await this.assertUnique(a, add.def, add.ix, add.k, add.c.pk, check === "resolve");
      this.indexWrite(a, add.ix, { k: add.k, pk: add.c.pk, sk: add.c.sk }, false);
    }
  }

  /** SQLite と同じく文の時点で検査する。commit の検証だけだと、文が成功した後で COMMIT が失敗する。 */
  async assertUnique(a: Attempt, def: TableDef, ix: GlobalIndexDef, k: string, pk: string, resolve = false): Promise<void> {
    const sk = keyString([k]);
    const res = await this.call(a, ownerOf(a.cat.routing, sk), {
      sql: `SELECT "pk" FROM ${q(ix.table)} WHERE "k" = ?`, params: [k], columns: ["pk"],
      spans: [rowSpan(ix.table, keyString([k]), sk)],
    });
    if (res.values.some((r) => r[0] !== pk)) {
      if (resolve) throw new NeedsReference(`a row on another shard holds the same ${ix.columns.join(", ")}`);
      throw new SqlError(`UNIQUE constraint failed: ${def.name}.${ix.columns.join(", ")}`);
    }
  }

  /**
   * index の項目の書き込みを溜める。ほかの書き込みと同じく、項目の行ごとに溜め、宛先は使うときに引く (M23k)。答えたシャードの欄には、
   * 試み a のスナップショットでの持ち主を入れる (欠陥のスイッチだけが読む)。
   */
  indexWrite(a: Attempt, ix: GlobalIndexDef, row: Row, remove: boolean): void {
    this.assertCurrent(a);
    const def = a.cat.tables[ix.table]!;
    const key = encodeKey(def, row);
    const image = tupleOfRow(def, row);
    this.buffer(ownerOf(a.cat.routing, key.sk), {
      table: ix.table, ...key, before: remove ? image : null, after: remove ? null : image,
    });
  }

  /**
   * 取引を確定する。前の利用者の文の後に並ぶ (Turns)。deadline は、COMMIT を含む Db の文の期限で、なければ、番が来てから 5 秒である
   * (M23m。STATEMENT_DEADLINE_MS)。
   */
  commit(deadline?: number): Promise<void> {
    if (this.db.faults.overlapStatements) return this.commitNow(deadline);
    return this.turns.run(() => this.commitNow(deadline));
  }

  private async commitNow(deadline?: number): Promise<void> {
    if (deadline !== undefined) this.setTurn(deadline);
    else this.startTurn();
    if (this.doomed) throw this.doomed;
    // 大きすぎる取引は、シャードへ送る前にここで断る。シャードも同じ検査をするが、そちらの拒否は競合と同じ扱いで再試行される。
    // 文ごとにも確かめているが (atomically)、取引を組み立て直した後 (baton) にも効くように、ここでも確かめる。
    try {
      this.assertWriteSetBudget();
    } catch (e) {
      await this.unlockAll().catch(() => undefined);
      throw e;
    }
    // 範囲の移動で断られた確定 (`not owner`) は、範囲表を取り直し、読んだ範囲をいまの持ち主へ分け直して、やり直す (M23 の設計 1)。
    // 溜めた書き込みは、行ごとに持つので (M23k)、参加者は、そのときの取引の範囲表の持ち主になる。分け直した書き込みの確かめの下限は
    // 変えない (KEEP_SINCE。楽観の取引では T、悲観の取引では書いたときの F)。
    // 断られた試みは、何も適用していない (1 シャードの確定は適用の前に断り、2PC は anchor が中止を記録して intent を消す)。やり直しは、
    // 参加者と範囲が変わるので、別の 2PC の ID になる。取り直す回数は、取引の間に起きた移動の数で抑えられる (より新しい範囲表が
    // あるときだけやり直す)。行ロックを取って読んだ範囲が動いていれば、取り替えるところ (follow) の競合で断る。
    // やり直しの要求は、anchor が中止と答えた前の試みの 2PC の ID を運ぶ (aborted)。参加者は、その intent を、確かめる前に片付ける
    // (M23k と M24d の OWN_ABORTED。片付けないと、やり直しの prepare が前の試みの abort より先に届いたとき、自分の intent を別の取引の
    // ものとして `intent on` で断る)。
    // やり直す回数は数えず、文の期限で抑える (M23m。retryCommit)。受け取り中のシャードの `migrating` も、待ってからやり直す。
    // 書き込み禁止だけで断られた確定は、DDL を取り消させてから、やり直す (M24d の WOUND_COMMIT。woundAtCommit)。
    // 欠陥のスイッチ noRehome は、分け直さず、やり直さない。
    //
    // 確定の鍵と、取引の home (docs/design-refresh-across-move.md の 66、モデル M23q の案 A)。
    //   鍵は「取引の ID # 続きの指紋 # 試みの回数」である。指紋は、範囲表に依らない (continuationPrint)。回数は、home が記録した中止
    //   だけで進む。応答を失った COMMIT を同じ baton から送り直した実行も、0 から始め、home の記録をたどる: 確定の記録なら確定、
    //   範囲の移動 (と書き込み禁止) による中止の記録なら次の番号へ、ほかの中止なら同じ失敗。どの実行も、1 つの試みの列を分け合う。
    //   どの試みも、home を anchor にする。参加者が home だけなら、home の 1 シャードの確定で、そうでなければ、home を anchor にした
    //   2PC である (home が参加者でなければ、書き込みも範囲もない参加者として足す)。
    //   記録をたどる 1 歩は試みではないので、期限では止めない。たどった先の新しい試みは、期限が過ぎていれば、home が始めない (stepped)。
    //   範囲の移動で断られた 1 シャードの確定は、記録を残さないので、同じ番号でやり直す (番号を飛ばすと、送り直しが、その番号で別の
    //   試みを始める)。
    const waits = { waits: 0, wounds: 0 };
    const aborted: string[] = [];
    const f = this.db.faults;
    // 指紋は、範囲を分け直す前に作る (分け直しは、範囲を持つシャードと、全表の範囲の claim を変える)。
    const print = this.continuationPrint();
    const mark = f.commitIdPerExecution ? `${Math.floor(this.db.rt.random() * 2 ** 32).toString(36)}.` : "";
    let k = 0;
    let stepped = false;
    for (let swaps = 0; ; swaps++) {
      // 読んだ範囲を、いまの範囲表の持ち主へ分け直す (rehome)。分け直した先の持ち主は、取引の T が、その範囲を受け持ち始めた時刻より
      // 前なら断る (kernel.ts の assertOwned)。
      this.rehome();
      // 範囲の移動による拒否で、やり直すか。待たずに決める (断られた確定の大半は競合で、そこに待ちを足さない)。欠陥のスイッチ
      // rerouteCount は、`not owner` だけを、回数で抑えてやり直す (2026-11-18 までの形)。
      const moved = (refused: unknown): boolean =>
        !f.noRehome && (f.rerouteCount ? isRouteRefusal(refused) && swaps < REROUTES : isRouteRefusal(refused) || isRefusalWithoutTable(refused));
      const { owned, parts, latest } = this.commitParts();
      // 読み取りだけなら T の snapshot で完結する。ただしロックを取って最新を読んだ取引は、
      // 読みの時刻が揃っていないので検証が要る。検証でロックも手放す。
      if (owned.size === 0 && !latest) return;
      if (owned.size === 0 && f.lockedReadsSkipValidation) return this.unlockAll();

      const T = this.T ?? 0;
      const epoch = this.cat.epoch;
      // COMMIT は lease を延ばさない (終わった取引の文は、ロックを延ばさない)。いまの版と残りを運ぶ。悲観の取引は、行ロックの持ち主と、
      // ロックを持つ表も運ぶ (M24d。COMMIT を、その表の行ロックを持つ取引の文として扱う)。
      const lease = this.leaseNow();
      const lock = this.commitLock(lease);
      const carried = {
        ...(lease ? { lease } : {}), ...(lock ? { lock } : {}), ...(aborted.length > 0 ? { aborted: [...aborted] } : {}),
        ...(this.batoned ? { recorded: true as const } : {}), ...(stepped ? { stepped: true as const } : {}),
      };
      stepped = false;
      // home。送り直せる取引では、取引に 1 つで、ここまでに決まっていなければ、いまの参加者から選んで、この実行の間、変えない。
      // 送り直せない取引では、いままでどおり、試みごとに参加者から選ぶ。欠陥のスイッチ anchorFromParticipants は、いつもそうする。
      const fixed = this.batoned && !f.anchorFromParticipants;
      const home = fixed && this.home !== null ? this.home : this.anchorAmong(parts);
      if (fixed) this.home = home;
      // 参加者が home だけなら、1 シャードの確定にする。欠陥のスイッチ commitLocalAwayFromHome は、参加者が 1 つなら、home でなくても。
      const local = parts.length === 1 && (parts[0]!.shard === home || !!f.commitLocalAwayFromHome);
      // 確定の鍵。2PC の ID は、取引の ID と、この続きの中身の指紋である。baton は使い捨てではないので、同じ取引の ID の続きが 2 つ
      // できる。ID が取引の ID だけだと、2 つの COMMIT が 1 つの 2PC に混ざる。断られた続きの中止が、確定した続きの intent を消し、
      // 確定と答えた書き込みが消えた (2026-11-13 の Codex の指摘 C1、specs/m17_txn_id_reuse.qnt の m17_red_abort)。中身ごとに ID を
      // 分けると、2 つの続きは別の 2PC になり、同じ行を書けば普通の競合で片方が断られる。同じ中身の再送は同じ ID の列をたどるので、
      // home の記録から同じ答えを返す。指紋は SHA-256 で、利用者が中身を選んでも衝突を作れない。行ロックは取引の ID のままで、
      // シャードは ID の # の前で自分のロックを見分ける (lockIdOf)。1 シャードの確定も、同じ鍵を使う (変更ログの行に、鍵の名前で残る)。
      // 欠陥のスイッチ: commitIdIsTxn は取引の ID だけ、retrySameCommitId は回数を入れず、commitIdByPlacement は指紋を参加者ごとの
      // 中身から作り、commitIdPerExecution は実行ごとの印を入れる。
      const keyOf = (n: number): string => {
        if (f.commitIdIsTxn) return this.id;
        const fp = f.commitIdByPlacement ? sha256Text(encode([T, parts.map((p) => [p.shard, p.writes, p.spans, p.deps])])).slice(0, 32) : print;
        return f.retrySameCommitId ? `${this.id}#${fp}` : `${this.id}#${fp}#${mark}${n}`;
      };
      const txn = keyOf(k);
      let res: CommitRes;
      try {
        if (local) {
          const p = parts[0]!;
          // COMMIT の要求は、COMMIT の期限の残りを運ぶ (M23p の CUT = 2)。
          res = await cutAtDeadline(this.db, this.db.shardOf(p.shard).commitLocal({ txn, T, writes: p.writes, spans: p.spans, deps: p.deps, epoch, ...carried, ...this.statementLeft() }), this.deadline(), "COMMIT");
        } else {
          // home が参加者でなければ、書き込みも範囲もない参加者として足す。home は、ほかの参加者の prepare の後で、自分の (何も確かめない)
          // prepare で c を決め、記録する。参加者が anchor のとき (最後に prepare するので refresh が要らない) と同じ手順である。
          const members = parts.some((p) => p.shard === home) ? parts : [...parts, { shard: home, writes: [], spans: [], deps: [] }];
          const anchor = this.db.shardOf(home);
          try {
            res = await cutAtDeadline(this.db, anchor.commit({ txn, T, participants: members, epoch, ...carried, ...this.statementLeft() }), this.deadline(), "COMMIT");
          } catch (e) {
            // 欠陥のスイッチ workerCutsWait: 期限で捨てた COMMIT は、決着を尋ねずに SQLITE_BUSY で終える (M23p の m23p_commit_red_cut)。
            if (e instanceof StatementBusy) throw e;
            // 応答不明は status で決着を知る。home は、鍵の決着を、COMMIT と同じ読み方で答える (記録した中止は、理由と、次の番号が
            // 続いてよいかを運ぶ)。受けた誤りも運ぶ: 鍵に記録も実行もなく、誤りが範囲の移動による断りなら、home は、その理由で
            // 中止を記録する。
            const st = await anchor.status({ txn, T, why: e instanceof Error ? e.message : String(e) });
            if (st.status === "committed") res = { ok: true, c: st.c };
            else if (st.status === "aborted" && st.reason !== undefined) res = { ok: false, reason: st.reason, recorded: st.retry ? "retry" : "final" };
            else if (st.status === "aborted") throw new ConflictError(`commit outcome: ${e instanceof Error ? e.message : e}`);
            else throw e;
          }
        }
      } catch (e) {
        this.mayHoldOn(owned);
        // 断られた要求は、鍵に何も記録していない (1 シャードの確定は適用の前に断る)。同じ番号でやり直す。欠陥のスイッチ
        // localMovedSkipsNumber は、次の番号へ進む。
        if (moved(e) && (await this.retryCommit(e, waits))) {
          if (local && f.localMovedSkipsNumber) k++;
          continue;
        }
        // 1 シャードの確定は、書き込み禁止を TableLocked で断る。
        if (await this.woundAtCommit(e, waits)) continue;
        throw e;
      }
      if (!res.ok) {
        this.mayHoldOn(owned);
        const refused = new Error(res.reason);
        if (res.recorded === "final") throw commitRefusal(res.reason);
        if (res.recorded === "retry") {
          // home は、この鍵の中止を記録している。次の番号の要求は、この鍵を運ぶ (OWN_ABORTED。参加者は、その intent を数えずに消す)。
          aborted.push(txn);
          // 欠陥のスイッチ (commitIdIsTxn、retrySameCommitId): 次の鍵が同じなら、記録した中止を答える。
          if (keyOf(k + 1) === txn) throw commitRefusal("aborted");
          k++;
          if (res.known) {
            // 前からあった記録をたどる 1 歩。試みではないので、待たず、期限でも止めない (M23q の m23q_red_rec_deadline。欠陥の
            // スイッチ recordStepsCountDeadline は、期限を見る)。最初の 1 歩で、範囲表を取り直す (送り直した Worker の範囲表は古い
            // ことがある)。
            if (f.recordStepsCountDeadline && this.db.rt.now() >= this.deadline()) throw new StatementBusy("COMMIT");
            if (aborted.length === 1) this.adopt(await this.db.freshCatalog());
            stepped = true;
            continue;
          }
          if (moved(refused) && (await this.retryCommit(refused, waits))) continue;
          if (await this.woundAtCommit(refused, waits)) continue;
          throw commitRefusal(res.reason);
        }
        // 記録のない断り (期限の断り、範囲の移動で断られた 1 シャードの確定の検証)。同じ番号でやり直す。
        if (moved(refused) && (await this.retryCommit(refused, waits))) {
          if (local && f.localMovedSkipsNumber) k++;
          continue;
        }
        if (await this.woundAtCommit(refused, waits)) continue;
        throw commitRefusal(res.reason);
      }
      this.commitTs = res.c;
      this.db.observe(res.c);
      return;
    }
  }

  /**
   * 確定の参加者。書き込みの参加者 (取引の範囲表の持ち主で分ける。M23k) と、読んだ範囲を持つシャードである。参加者ごとに、その書き込みと
   * 確かめる範囲が頼るものを運ぶ。epoch は、取引が計画した表定義のものである (Txn.catalog)。書いた表には書き込みの epoch で、読んだ表と、
   * 文が名指した view には読みの epoch で頼る。範囲表は、文が断られて取り替えていれば、新しいスナップショットのもの。
   * latest は、行ロックを取って最新を読んだ範囲があるか (読むだけでも、確定の検証が要る)。
   */
  private commitParts(): { owned: Map<string, Change[]>; parts: Participant[]; latest: boolean } {
    const owned = this.commitWrites(this.cat.routing);
    const shards = new Set(owned.keys());
    const latest = [...this.spans.values()].some((list) => list.some((s) => s.since !== undefined));
    if (shards.size === 0 && !latest) return { owned, parts: [], latest };
    for (const s of this.spans.keys()) shards.add(s);
    const parts = [...shards].map((shard) => {
      const writes = owned.get(shard) ?? [];
      const spans = this.spans.get(shard) ?? [];
      return { shard, writes, spans, deps: depsOf(this.cat, this.db.faults, spans, { views: [...(this.views.get(shard) ?? [])] }, writes) };
    });
    return { owned, parts, latest };
  }

  /**
   * 参加者から anchor を選ぶ。anchor は最後に prepare するので refresh が要らない。未保護の span が多い参加者を選ぶ。送り直せる取引では、
   * 最初に選んだものが、取引の home になる。
   */
  private anchorAmong(parts: readonly Participant[]): string {
    const score = (p: Participant) =>
      p.spans.filter((s) => !(s.kind === "pk" && p.writes.some((w) => w.table === s.table && w.pk === s.pk))).length;
    return [...parts].sort((a, b) => score(b) - score(a) || hashKey(this.id + a.shard) - hashKey(this.id + b.shard))[0]!.shard;
  }

  /**
   * 続きの指紋 (確定の鍵の 2 つ目の部分)。baton の中身 (時点、表定義の epoch、行ごとの書き込み、読んだ範囲、名指した view) の指紋で、
   * 範囲表に依らない: 範囲を持つシャードと、全表の範囲の claim (読んだときの範囲表での区間) を入れず、並びを決める。範囲表の違う
   * Worker が同じ baton から作る指紋は、同じになる (M23q の FP = 2)。
   */
  private continuationPrint(): string {
    const order = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);
    const spans = [...new Set([...this.spans.values()].flatMap((list) => list.map(({ claim: _claim, ...rest }) => encode(rest))))].sort(order);
    const writes = [...this.writes].map(([key, b]) => [key, b.c] as const).sort((a, b) => order(a[0], b[0]));
    const views = [...new Set([...this.views.values()].flatMap((v) => [...v]))].sort(order);
    return sha256Text(encode([this.T ?? 0, this.cat.schema, writes, spans, views])).slice(0, 32);
  }

  // ---- 行ロックを失った取引の COMMIT (docs/design-refresh-across-move.md の「Worker 側の残り (2026-11-17)」の 4、未解決の問題 59、
  // モデル M24d) ----

  /**
   * 断られた確定の、書き込みの参加者を、悲観の取引がロックを持ち得るシャードに足す。中止の abort は、intent の行のロックを与え直し
   * (KEEP_LOCKS)、書き込み禁止で断ったシャードは、行のロックを与える (HOLD_COMMIT)。参加者は、書き込みを答えたシャードと違うことがある
   * (範囲の移動の後。M23k) ので、取引の終わりの unlock が、そのロックに届くようにする。
   */
  private mayHoldOn(owned: Map<string, Change[]>): void {
    if (!this.pessimistic) return;
    for (const shard of owned.keys()) this.lockShards.add(shard);
  }

  /** 悲観の取引の COMMIT が運ぶ、行ロックの持ち主 (取引の ID、開始時刻、lease、行ロックを持つ表)。楽観の取引は運ばない。 */
  private commitLock(lease: TxnLease | undefined): LockOwner | undefined {
    if (!this.pessimistic || !this.lockOwner) return undefined;
    return { ...this.lockOwner, ...(lease ? { lease } : {}), ...(this.lockTables.size > 0 ? { holds: [...this.lockTables] } : {}) };
  }

  /**
   * 確定が、書き込み禁止だけで断られた (e。M24d の WOUND_COMMIT)。取引が、その表の行ロックを持つ (と信じる) なら、Meta に、その試みを
   * 取り消させ (M24c の ONE_RESTART: Meta は、同じ手で、やり直しの prepare を記録する)、取り消しの後の範囲表の epoch を運ぶようにして
   * (断ったシャードは、取り消しの記録を、やり直しの要求で適用する)、true を返す。呼び出し側は、新しい 2PC の ID でやり直す (NEW_ID)。
   * 断ったシャードは、確かめてから、書こうとした行のロックを取引に与えている (HOLD_COMMIT と VALIDATE_FIRST)。そのロックと、中止の abort が
   * 与え直すロック (KEEP_LOCKS) は、やり直しの prepare を待たせ、取引の終わりの unlock で放す (確定の参加者は、断られたときに、ロックを
   * 持ち得るシャードに足してある。mayHoldOn)。全部のシャードが ok と答えた試みも取り消させる (持ち主の決めた WOUND_PREPARED の案 A。そういう試みに当たるのは、書いたときの
   * ロックを全部失った取引だけである)。取り消させる回数は、書き込みの文と同じ LOCK_WAITS で抑える (断ったシャードはロックを持つので、
   * 同じシャードで 2 度当たるのは、その間にそのシャードが再起動したときだけである)。
   * 行ロックを持たない取引 (楽観の取引) の確定は、取り消させない (DDL の待ちの間の楽観の取引の COMMIT は、どの置き場所でも SQLITE_BUSY)。
   * 欠陥のスイッチ commitNoWound は、取り消させない (2026-11-18 までの形)。commitWaitsFence は、取り消させずに、禁止が解けるのを待つ。
   */
  private async woundAtCommit(e: unknown, s: { wounds: number }): Promise<boolean> {
    const f = this.db.faults;
    const fence = tableLockOf(e);
    if (!fence || !this.holdsLocksOn(fence.table) || f.commitNoWound || s.wounds >= LOCK_WAITS) return false;
    s.wounds++;
    if (f.commitWaitsFence) await this.untilUnfenced(fence.table, fence.epoch);
    else await this.db.cluster.abort(fence.epoch, `a transaction that holds row locks on ${fence.table} reached the table's write lock at COMMIT, so the schema change was withdrawn to be run again`, true).catch(() => undefined);
    this.adopt(await this.db.freshCatalog());
    return true;
  }

  /** 欠陥のスイッチ commitWaitsFence: 表 table の書き込み禁止 (epoch の試み) が解けるまで、確定の期限のうち、待つ。 */
  private async untilUnfenced(table: string, epoch: number): Promise<void> {
    const until = this.deadline();
    const key = objectKey(table);
    for (let i = 0; this.db.rt.now() < until; i++) {
      const open = (await this.db.freshCatalog()).open;
      if (!open || (open.epoch !== epoch && !open.fence.some((t) => objectKey(t) === key))) return;
      await pause(this.db.rt, i, until);
    }
  }

  /**
   * 範囲の移動で断られた確定 (e) を、やり直すか (M23m)。やり直すなら true を返す。文の期限が来ていれば、SQLITE_BUSY で失敗させる
   * (StatementBusy)。より新しい範囲表があれば、それに取り替えて、すぐにやり直す。なければ (受け取り中の `migrating` と、より新しい
   * 範囲表のない `not owner`)、断ったのが、手放したシャードのものとして残っている、行ロックを取って読んだ範囲なら、`not owner` ではなく、
   * 範囲表を取り替えるときと同じ競合で断る (不変条件 F。assertInPlace)。そうでなければ、待ってからやり直す。
   * 欠陥のスイッチ rerouteCount は、より新しい範囲表のない断りを、そのまま返し (false)、retryWithoutProgress は、待たずにやり直す。
   */
  private async retryCommit(e: unknown, s: { waits: number }): Promise<boolean> {
    const f = this.db.faults;
    const until = this.deadline();
    if (!f.rerouteCount && this.db.rt.now() >= until) throw new StatementBusy("COMMIT");
    if (isRouteRefusal(e) && this.adopt(await this.db.freshCatalog())) return true;
    this.assertInPlace(this.cat.routing);
    if (f.rerouteCount) return false;
    if (!f.retryWithoutProgress) await pause(this.db.rt, s.waits++, until);
    return true;
  }
}

/** Worker の中で動く SQL の入口。1 つの Db が 1 つの接続に対応する。 */
export class Db {
  token: Ts = 0;
  private seq = 0;
  private cached: Catalog | null;
  private current: Txn | null = null;
  private ids: Map<string, { next: number; end: number }>;
  private touched = new Set<string>();
  /** 文の中から呼んだ transaction は、文の記録に含める。 */
  private inStatement = false;
  readonly rt: Runtime;
  readonly reference: Reference | undefined;
  readonly faults: ClientFaults;
  /**
   * この接続が、開いている取引の途中で確定したか、表定義を変えた回数。batch をやり直してよいかを決めるのに使う。
   * 増えていれば、batch の前のほうの文は、もう効いている。頭からやり直すと、2 度実行することになる。
   */
  boundaries = 0;
  constructor(
    readonly cluster: Cluster,
    private opts: {
      retries?: number; idPrefix?: string; token?: Ts; catalog?: Catalog; idBlock?: number;
      /** DDL が、進行中のシャードの増設が終わるのを待つ時間 (ms)。既定は 60 秒。 */
      splitWaitMs?: number;
      /** 書き込みが、表を書き込み禁止にしている表定義の変更が終わるのを待つ時間 (ms)。既定は 35 秒。 */
      schemaWaitMs?: number;
      /** 取り直した表定義を呼び出し側のキャッシュへ戻す。 */
      onCatalog?: (c: Catalog) => void;
      /** 採番のブロック。要求ごとに Db を作る環境では共有しないと番号が大きく飛ぶ。 */
      ids?: Map<string, { next: number; end: number }>;
      /** 上限の上書き。試験と、上限を下げたい利用者のためにある。既定は ROW_BUDGET、BYTE_BUDGET、MAX_WRITE_SET_BYTES。 */
      limits?: { rows?: number; bytes?: number; writeSetBytes?: number };
      /** 文が終わるたびに呼ぶ。失敗した文でも呼ぶ。 */
      onStatement?: (s: StatementStat) => void;
      /** 実時間、待ち、乱数、識別子の出どころ。指定しなければ、クラスタのもの、なければ実物を使う。 */
      runtime?: Runtime;
      /** 最適化の経路を使わず、基準経路だけで実行する (sql/plan.ts の Reference)。指定しなければ、クラスタのものを使う。試験が使う。 */
      reference?: Reference;
      /** 検証済みの欠陥を再導入するスイッチ。試験だけが使う。 */
      faults?: ClientFaults;
      /**
       * 接続の取引が確定するたびに呼ぶ (COMMIT、取引の中の DDL の前の確定、batch の区切り)。at は確定の時刻、読むだけなら読んだ時刻。
       * 文を再生する検査が、区切りを直列の順序に置くのに使う。Hrana の応答には時刻がないので、ここで受け取る。
       */
      onCommit?: (c: { at: Ts | undefined; readOnly: boolean }) => void;
    } = {},
  ) {
    this.rt = opts.runtime ?? cluster.runtime ?? systemRuntime;
    this.reference = opts.reference ?? cluster.reference;
    this.faults = opts.faults ?? cluster.clientFaults ?? {};
    this.token = cleanToken(opts.token);
    this.cached = opts.catalog ?? null;
    this.ids = opts.ids ?? new Map();
  }

  observe(ts: Ts): void {
    this.token = Math.max(this.token, ts);
  }

  /** ロックの優先順位に使う開始時刻。古い取引が勝つ。 */
  startStamp(): Ts {
    return this.rt.now();
  }

  async catalog(): Promise<Catalog> {
    if (!this.cached) {
      this.cached = await this.cluster.catalog();
      this.opts.onCatalog?.(this.cached);
    }
    return this.cached;
  }

  /** 覚えている表定義を捨てて、Meta から取り直す。 */
  async freshCatalog(): Promise<Catalog> {
    this.cached = null;
    return this.catalog();
  }

  /**
   * 捨てる試みか、失敗した試みが採番した番号を戻す (Taken。SQLite も、失敗した INSERT の rowid を使わない)。後の採番から順に見て、
   * ブロックの次の番号がまだその採番の直後にあれば、次の番号をその採番の先頭へ戻す。直後になければ (同じブロックを共有する別の接続が
   * 後から取った)、その表のそれより前の採番は戻さない。戻した番号は、もう一度配っても、どこにも使われていない。
   */
  giveBack(list: readonly Allocation[]): void {
    const kept = new Set<string>();
    for (let i = list.length - 1; i >= 0; i--) {
      const a = list[i]!;
      if (a.returned || kept.has(a.table)) continue;
      const b = this.ids.get(a.table);
      if (b && b.end === a.end && b.next === a.first + a.n) {
        b.next = a.first;
        a.returned = true;
      } else kept.add(a.table);
    }
  }

  /** リトライの前に呼ぶ。経路が古ければ捨て、移動の時刻を因果トークンへ取り込む。 */
  private onRetry(e: unknown): void {
    const m = (e as Error)?.message ?? "";
    if (/not owner:|^migrating/.test(m)) this.cached = null;
    const moved = /moved at (\d+)/.exec(m);
    if (moved) this.observe(Number(moved[1]));
  }

  /**
   * 文を Worker の SQLite でコンパイルして、開く表を知る。ここには利用者の表と view しかないので、コンパイルできない文は、
   * 内部の表を名指ししているか、SQLite が受け付けない文である。
   * 結果は、文の文面と表定義の履歴ごとに覚えておく。同じ文の 2 回目からは、Worker の SQLite を開かない。
   */
  async compiled(sql: string, cat: Catalog): Promise<Compiled> {
    const key = `${historyKey(cat)}\0${sql}`;
    let tablesSeen = tablesSeenBy.get(this.rt);
    if (!tablesSeen) tablesSeenBy.set(this.rt, (tablesSeen = new Map()));
    let seen = tablesSeen.get(key);
    if (seen === undefined) {
      const w = await openScratch(cat);
      try {
        seen = w.reads(sql);
      } finally {
        w.close();
      }
      if (tablesSeen.size >= 2000) tablesSeen.delete(tablesSeen.keys().next().value!);
      tablesSeen.set(key, seen);
    }
    return seen;
  }

  /**
   * 文が読む表を、SQLite のコンパイル結果で確かめる。構文から拾った表のほかに SQLite が開く表があれば、文を断る。
   * 手書きの解析は、サブクエリや `x IN 表` などの参照を見落とし得る。見落とした表は、経路の判断にも範囲にも入っていない。
   * コンパイルできない文は断る。Worker の SQLite には利用者の表しかないので、内部の表を名指す文もここで落ちる。
   * 結果は文の文面と表定義の版ごとに覚えておく。同じ文の 2 回目からは、Worker の SQLite を開かない。
   */
  async tablesOf(sql: string, cat: Catalog, known: TableDef[], write: boolean): Promise<TableDef[]> {
    return this.checkTables(await this.compiled(sql, cat), known, write);
  }

  /**
   * tablesOf と同じ確かめをして、文が読む表と、結果の列名 (シャードへ送る読みの ExecReq.columns) を返す。待つのは compiled の 1 回で、
   * tablesOf と同じである (待ちの数が変わると、並行する文の RPC の順序が変わる)。
   */
  async shapeOf(sql: string, cat: Catalog, known: TableDef[], write: boolean): Promise<{ tables: TableDef[]; columns: string[] }> {
    const seen = await this.compiled(sql, cat);
    return { tables: this.checkTables(seen, known, write), columns: seen.columns };
  }

  private checkTables(seen: Compiled, known: TableDef[], write: boolean): TableDef[] {
    // 表定義を読む文は、シャードへ送らない。シャードで実行すると、内部の表 (`__txn` など) について答えてしまう。
    // 読みは、基準経路で実行すれば、利用者の表しかない Worker の SQLite が答える。
    // 書き込みは断る。書き込みの基準経路は、変更を捕捉するための表を Worker の SQLite に作るので、そこでも利用者の表定義だけにはならない。
    if (seen.metadata) {
      if (write) throw new SqlError(METADATA_IN_WRITE);
      throw new NeedsReference("the statement reads the schema");
    }
    // プランナが知らない表を、SQLite が開くと答えた (`x IN 表名` など)。プランナは、知っている表についてだけ「この文が読む行は、
    // 送り先のシャードにある」と確かめている。知らない表の行は別のシャードにもあり得るので、そのまま送ると黙って行が欠ける。
    // 基準経路は、SQLite が開くと答えた表を全部集める。
    const have = new Set(known.map((d) => d.name));
    const unknown = seen.tables.filter((n) => !have.has(n));
    if (unknown.length > 0) throw new NeedsReference(`the statement reads ${unknown.join(", ")} outside its FROM clause`);
    return known;
  }

  /** 文を計画するときの、Db の側の材料。taken は、計画している試みの控えで、プランナの採番をそこへ入れる (null なら記録しない)。 */
  planContext(cat: Catalog, taken: Taken | null = null): PlanContext {
    return {
      reference: this.reference,
      nextId: (table, n) => this.nextId(table, n, taken),
      sawId: (table, big) => this.sawId(table, big),
      evaluate: async (sql, params) => {
        const w = await openScratch(cat);
        try {
          return w.select(sql, params).values[0] ?? null;
        } finally {
          w.close();
        }
      },
    };
  }

  /** 利用者が明示した rowid か、文が新しいキーに置いた行の rowid を知らせる。以後の採番は、それより大きくする。 */
  sawId(table: string, big: bigint): void {
    // 採番は 2^53 未満の範囲で続ける (docs/design-values.md の持ち主の判断の 4)。それより大きい ID は、採番した ID と重ならない。
    if (big > MAX_SAFE || big < -MAX_SAFE) return;
    const id = Number(big);
    const b = this.ids.get(table);
    if (!b || id >= b.next) this.pendingSeen.set(table, Math.max(this.pendingSeen.get(table) ?? 0, id));
  }

  private pendingSeen = new Map<string, number>();

  /**
   * rowid をブロック単位で採番する。Meta への問い合わせはブロックごとの 1 回で済む。番号は INTEGER (bigint) で返す。
   * 採番は taken (試みの控え) に記録する。試みを捨てるか、試みが失敗したら、giveBack が戻す。
   */
  private async nextId(table: string, n: number, taken: Taken | null): Promise<bigint> {
    const seen = this.pendingSeen.get(table);
    this.pendingSeen.delete(table);
    let b = this.ids.get(table);
    if (b && seen !== undefined && seen >= b.next && seen + n < b.end) b.next = seen + 1;
    if (!b || b.next + n > b.end || (seen !== undefined && seen >= b.next)) {
      const size = Math.max(n, this.opts.idBlock ?? 100);
      const start = await this.cluster.allocate(table, size, seen ?? 0);
      b = { next: start, end: start + size };
      this.ids.set(table, b);
    }
    const first = b.next;
    b.next += n;
    taken?.add({ table, first, n, end: b.end });
    return BigInt(first);
  }

  /**
   * DDL の履歴は、Worker の SQLite でも再生する (行を集めて実行する文のため)。記録する前に、ここで再生できることを確かめる。
   * Meta が確かめるのはシャードで実行する文だけで、利用者が書いた形の文は確かめない。再生できない文が履歴に入ると、
   * 履歴は書き換えられないので、以後、行を集める文がすべて失敗する。
   *
   * DDL の解釈 (parseDdl) には、履歴を再生した Worker の SQLite を渡す (docs/design-unique-keys.md の「段 1 の続き」。未解決の問題 44 と
   * 68)。文が名指す表、view、index は、SQLite の名前の比べ方で引き、CREATE TABLE と CREATE INDEX の列は、文をそこで実行して PRAGMA から
   * 読む。Meta も同じ解釈で記録する。2026-11-18 までは、ここだけ渡さず、名前を書いてある綴りのまま引いて、SQLite が通す文を断っていた。
   * 開く SQLite は 1 つで、解釈 (実行は巻き戻す)、再生、名前の判定 (assertSameObjects) に使う。
   */
  private async assertReplays(sql: string, cat: Catalog): Promise<void> {
    const w = await openScratch(cat);
    try {
      this.assertReplaysIn(w, sql, cat);
    } finally {
      w.close();
    }
  }

  private assertReplaysIn(w: ScratchDb, sql: string, cat: Catalog): void {
    const clean = sql.trim().replace(/;$/, "");
    let parsed: ParsedDdl;
    try {
      parsed = parseDdl(sql, cat, w);
    } catch (e) {
      // D∞ が断った文を SQLite も断るなら、SQLite の誤りを返す。誤りの文言と種類 (no such table、already exists など) が、SQLite と同じに
      // なる。形で断る文 (unsupported:、文が 1 つでない DDL) と、SQLite が通す文 (内部の名前を使う文など) は、D∞ の誤りのままである。
      // scratch は、この後は使わない。
      if (e instanceof SqlError && !/^unsupported:/.test(e.message) && e.message !== ONE_STATEMENT) {
        try {
          w.exec(clean);
        } catch (own) {
          throw new SqlError((own as Error)?.message ?? String(own));
        }
      }
      throw e;
    }
    // 基準経路は、条件を押し下げられなければ表を丸ごと読む (scanOf)。その走査と、シャードが行イメージを読み書きする文
    // (捕捉の trigger、主キーとグループの読み、行を入れ直す文。src/shard/rows.ts の imageStatements) は、作りとして DO の SQLite の
    // 上限 (文の長さ、束縛の変数の数、式の木の深さ) に収まらなければならない。収まらない表 (極端に長い列名、多すぎる列など) は、
    // 表定義で断る (src/shard-limits.ts の builtLimitOf、計画書の不変条件 13)。断るかどうかは表定義だけで決まる。
    // 確かめを落とすと、表は CREATE TABLE を通り、後でシャードが trigger を作れないか、1 行も書けない
    // (test/wide-table-expression-depth.test.ts)。
    for (const def of parsed.defs ?? []) {
      // 全表の走査は、シャードが実行する形 (型つきの読みに包んだ文) で測る。
      const scan = fullScan(def);
      const statements = [{ sql: typedReadSql(scan.sql, scan.columns.length), params: [] as Value[] }, ...imageStatements(def)];
      const over = statements.map((s) => builtLimitOf(s.sql, s.params)).find((x) => x !== null);
      if (over) {
        throw new SqlError(`unsupported: the table ${def.name} is too wide for a shard to scan and capture its rows within Durable Object SQLite limits (${over}); use fewer or shorter column names`);
      }
    }
    // 文は commit のときに Worker の SQLite の履歴に入る。ここで確かめておく。何もしない DDL (IF NOT EXISTS で表がある、など) も
    // 実行する。SQLite が断る形 (`CREATE INDEX IF NOT EXISTS i ON ない表`) を、何もせずに通さない。
    try {
      w.exec(parsed.user ?? clean);
    } catch (e) {
      throw new SqlError((e as Error)?.message ?? String(e));
    }
    this.assertSameObjects(w, cat, parsed, clean);
  }

  /**
   * 名前の判定。D∞ が記録する表定義 (いまの表定義に parsed を当てたもの。畳み込みと同じ src/catalog.ts の applyParsed) の表、view、
   * index の名前が、文を実行した後の Worker の SQLite の sqlite_master と同じであることを確かめる。parseDdl は、名前を表定義から引く
   * (Meta の SQLite には view と、シャードをまたぐ UNIQUE index の名前がない)。表定義の名前が SQLite の名前と食い違うか、文が作り、消し、
   * 名前を変えたものを読み違えれば、ここで分かる。記録すると履歴は書き換えられないので、記録の前に止める。
   */
  private assertSameObjects(w: ScratchDb, cat: Catalog, parsed: ParsedDdl, sql: string): void {
    const after = { tables: { ...cat.tables }, views: { ...cat.views }, indexes: { ...cat.indexes } };
    applyParsed(after, parsed);
    const want = [
      ...Object.keys(after.tables).filter((n) => !isInternalName(n)).map((n) => `table ${n} on ${n}`),
      ...Object.keys(after.views).map((n) => `view ${n} on ${n}`),
      ...Object.entries(after.indexes).map(([n, info]) => `index ${n} on ${info.table}`),
    ].sort();
    const got = userObjects(w).map((o) => `${o.kind} ${o.name} on ${o.table}`).sort();
    if (want.join("\n") !== got.join("\n")) {
      throw new Error(`the schema change ${JSON.stringify(sql.slice(0, 200))} would record ${JSON.stringify(want)}, but SQLite has ${JSON.stringify(got)}; it was not made. Please report this`);
    }
  }

  /**
   * 全シャードに、このスナップショットの epoch までの記録を適用させる。表定義の遷移を終えた後で、書き込みの禁止を早く解くために呼ぶ。
   * 正しさには要らないので、失敗は捨てる (届かなかったシャードは、次の要求が適用させる)。
   * 欠陥のスイッチ commitWithoutAcks では、prepared を尋ねなかったシャード (範囲表の最後のシャード) にも送らない。進める側は、
   * そのシャードと一度も話さずに完了を返す (M21 の m21_red_drop_missing_ack の「DDL が完了を返す」)。
   */
  private async syncAll(cat: Catalog): Promise<void> {
    const ids = shardsOf(cat.routing);
    const to = this.faults.commitWithoutAcks ? ids.slice(0, -1) : ids;
    await Promise.allSettled(to.map((id) => this.shardOf(id).syncSchema({ atLeast: cat.epoch })));
  }

  private publish(cat: Catalog): void {
    this.cached = cat;
    // 呼び出し側のキャッシュにも渡す。渡さないと、同じ isolate の次の要求が DDL の前の表定義で計画する。
    this.opts.onCatalog?.(cat);
  }

  /**
   * 表定義の遷移を開く (Meta の prepare)。先に、文を Worker の SQLite で再生できることを確かめる (assertReplays)。
   * Meta は、表定義が呼び出し側の見たものから進んでいれば `schema moved` で、遷移が開いているか分割の途中なら `schema busy` で断る。
   * どちらも、表定義を取り直してやり直す。待つ時間は 1 つの期限で測る。before は、文を解釈したスナップショットの表定義の epoch である。
   * waitUntil は DDL の待ちの期限で、prepare の記録が運ぶ (シャードは、fence の表の行ロックを、その時刻まで待つ)。
   */
  private async prepareDdl(sql: string, guard: string[], waitUntil: number): Promise<Prepared & { before: number }> {
    const deadline = this.rt.now() + (this.opts.splitWaitMs ?? SPLIT_WAIT_MS);
    const wait = async (what: string) => {
      if (this.rt.now() > deadline) throw new SqlError(`${what} is in progress; retry the schema change when it finishes`);
      await sleep(this.rt, 20);
    };
    for (let attempt = 0; ; attempt++) {
      const before = await this.cluster.catalog();
      try {
        await this.assertReplays(sql, before);
        return { ...(await this.cluster.prepare(sql, { guard, waitUntil }, before.schema)), before: before.schema };
      } catch (e) {
        const m = (e as Error)?.message ?? "";
        if (attempt < 5 && /schema moved to epoch/.test(m)) continue;
        // 別の表定義の遷移か分割が進行中である。終わるか、期限で abort されるまで待つ。
        if (/schema busy:/.test(m)) {
          attempt = Math.min(attempt, 3);
          await wait(m.replace(/^schema busy: | is in progress$/g, ""));
          continue;
        }
        throw e;
      }
    }
  }

  /**
   * 表定義を変える。取引の中なら、先に取引を確定し、DDL の後は新しい取引を開いておく (MySQL と同じ。specs/m13_txn_schema_boundary.qnt)。
   *
   * DDL は、取引の中でも、その場で全シャードに効き、取り消せない。書き込みは COMMIT まで手元に溜まる。先に確定しないと、
   * 効く順序が書いた順序と入れ替わる (行を写してから古い表を消す移行で、行が全部消える)。
   * 確定できなければ、DDL は実行せず、取引は終わる (SQLite が誤りで取引を巻き戻したときと同じ)。
   * 新しい取引を開いておくのは、利用者が最後に送る COMMIT のためである。libSQL のクライアントは、COMMIT を
   * 「autocommit でない」ことを条件に送る。ROLLBACK と SAVEPOINT が戻せるのは、最後の DDL より後だけになる。
   */
  async ddl(sql: string, reads: ReadRecord[] = []): Promise<void> {
    const open = this.current;
    if (!open) return this.changeSchema(sql, reads);
    if (this.faults.noImplicitCommit) return this.changeSchema(sql, reads);
    this.current = null;
    try {
      await open.commit();
    } catch (e) {
      await open.unlockAll().catch(() => undefined);
      if (this.faults.ddlAfterFailedCommit) await this.changeSchema(sql, reads).catch(() => undefined);
      throw e;
    }
    this.committed(open);
    this.boundaries++;
    const next = new Txn(this, await this.catalog(), this.nextTxnId());
    next.pessimistic = open.pessimistic;
    next.lockReads = open.lockReads;
    next.earlier = [...open.earlier, ...open.readRecord()];
    this.current = next;
    try {
      await this.changeSchema(sql, next.earlier);
      this.boundaries++;
    } finally {
      // 新しい取引は、まだ何もしていない。DDL の後の表定義で計画する。
      next.rebase(await this.catalog());
    }
  }

  /**
   * 表定義を変える (docs/design-catalog-epoch.md の「Worker」)。どの DDL も同じ 3 手で進む。
   *   1. Meta が prepare を記録する。fence の表への書き込みが止まる (シャードが prepare を適用したときから)。
   *   2. 全シャードに prepare を適用させ、答えを集める (ShardApi.prepared)。trial の DDL では、各シャードが書き込みを止めた表に文を試す。
   *      mode ごとの仕事をする。build は止まった行を読んで index の表へ項目を書き、guard は取引が読んだ範囲が変わっていないかを確かめる。
   *   3. 全シャードが ok なら、Meta が commit を記録する。どこかで失敗すれば abort を記録し、理由を利用者へ返す。
   * この呼び出しが途中で止まっても、期限 (meta.ts の LEASE_MS) が来れば Meta が abort を記録する。取り消しの文 (逆操作) はない。
   * commit の後で全シャードへ適用させるのは、書き込みの禁止を早く解くためで、正しさには要らない。
   * reads は、この DDL を含む取引が、それまでに読んだ範囲である。読んだ表を DROP するなら、mode guard になる。
   */
  private async changeSchema(sql: string, reads: ReadRecord[] = []): Promise<void> {
    const guard = this.faults.dropWithoutGuard ? [] : await this.droppedAfterRead(sql, reads);
    // DDL の待ちの期限 (docs/design-catalog-epoch.md の「表ごとの epoch」の「Worker」)。DDL を始めてから、busy_timeout と同じ 5 秒である。
    // 表の行を書いた取引が行ロックを持つ間、シャードは prepare の適用を待つ (M24 の WAIT_LOCKS)。その待ちの上限で、遷移ごとの期限
    // (lease) とは別のものである。取り消させられた DDL をやり直すときも、数え直さない (KEEP_BUDGET)。
    let waitUntil = this.rt.now() + DDL_WAIT_MS;
    // 取り消された試みで ok と答えたシャード。欠陥のスイッチ retrySameEpoch だけが、やり直しに使う。
    let stale: string[] = [];
    // Meta が、取り消させる手の abort と同じ手で記録した、やり直しの prepare。次の周で、新しく開かずに、これを進める。
    let adopted: (Prepared & { before: number }) | null = null;
    // この DDL の最初の試みの prepare の epoch。Meta の記録したやり直しは、これを運ぶ (Catalog.open.retryOf)。
    let origin: number | null = null;
    for (;;) {
      const p: Prepared & { before: number } = adopted ?? (await this.prepareDdl(sql, guard, waitUntil));
      if (!adopted) origin = p.epoch;
      adopted = null;
      this.publish(p.catalog);
      this.ids.clear();
      if (p.epoch === null) return; // 何も記録されなかった
      const epoch = p.epoch;
      const lease = this.keepLease(epoch);
      const acked: string[] = [];
      let committed: Catalog;
      try {
        committed = await this.drive({ ...p, epoch }, reads, guard, acked, stale);
      } catch (e) {
        // Worker の 1 回の呼び出しで使える要求の数を使い切ったときは、abort の要求も通らない。その場合は、期限が来れば Meta が abort する。
        const exhausted = p.mode === "build" && /too many subrequests|subrequest/i.test((e as Error)?.message ?? "");
        const index = p.catalog.open?.index ?? "";
        const reason = exhausted
          ? `CREATE INDEX ${index} did not finish: the table has too many rows to index within one request. The index was not created and the table is unchanged. A UNIQUE constraint declared in CREATE TABLE needs no build.`
          : ((e as Error)?.message ?? String(e));
        const withdrawn = await this.cluster.abort(epoch, reason).catch(() => null);
        // 行ロックを持つ取引が、書き込み禁止に当たって、この遷移を取り消させた (M24 の WOUND)。待ちの期限のうちなら、同じ DDL を、
        // 新しい遷移でやり直す。新しい遷移は、新しい epoch の prepare で、全部のシャードの ok を集め直す (FRESH_EPOCH)。
        // やり直さないと、DDL の成否が、取引の行の置き場所で決まる。取引の行が 1 つのシャードにあれば、DDL は、取引の確定を待って通る。
        // 行の確かめ (CHECK の試し、UNIQUE の重複) や、期限切れで取り消された遷移は、やり直さない。
        // やり直しの prepare は、Meta が、取り消しと同じ手で記録している (withdrawn.next。モデル M24c の ONE_RESTART)。それを引き継ぐ。
        // 進める側が後から記録すると、その間、シャードに禁止も待ちもなく、DDL の後ろで待っていた取引がロックを得る。
        const retry = withdrawn?.wound === true && !this.faults.noRetryAfterWound && this.rt.now() < waitUntil;
        // 欠陥のスイッチ retryRestartsBudget は、期限を数え直す。Meta の記録したやり直しは、前の期限を運ぶので、取り消して、開き直す。
        const adopt = retry && withdrawn?.next !== undefined && !this.faults.retryRestartsBudget;
        // やり直さないなら、Meta の記録したやり直しの prepare も、取り消す (その間に、また取り消させられていれば、その先も)。
        for (let next = adopt ? undefined : withdrawn?.next; next !== undefined; ) {
          next = (await this.cluster.abort(next, withdrawn!.reason).catch(() => null))?.next;
        }
        const now = await this.cluster.catalog().catch(() => null);
        // 引き継ぐのは、いま開いている、この DDL のやり直しである。abort の答えを受けた後で、それが、また取り消させられていることがある
        // (その先のやり直しが開いている)。
        const mine = adopt && now?.open?.retryOf === origin ? now.open : undefined;
        if (now) {
          this.publish(now);
          // 引き継ぐときは、すぐに、やり直しの prepared を全シャードに尋ねる。ここでは知らせない。
          if (!mine) await this.syncAll(now);
        }
        if (exhausted) throw new SqlError(reason);
        if (retry) {
          // 欠陥のスイッチ: やり直すたびに期限を数え直す (retryRestartsBudget)。取り消された試みの ok を使い続ける (retrySameEpoch)。
          if (this.faults.retryRestartsBudget) waitUntil = this.rt.now() + DDL_WAIT_MS;
          if (this.faults.retrySameEpoch) stale = [...new Set([...stale, ...acked])];
          if (mine && now) adopted = { ...p, epoch: mine.epoch, catalog: now };
          continue;
        }
        // 取り消させる手で取り消され、やり直さなかった DDL は、競合 (SQLITE_BUSY) で失敗する。取り消しを知った所 (prepared の答え、
        // index を作る途中の stillOpen) に依らない。
        if (withdrawn?.wound) throw new ConflictError(withdrawn.reason);
        // 期限で先に abort されていれば、その理由を返す。
        if (withdrawn && withdrawn.reason !== reason) throw new SqlError(withdrawn.reason);
        throw e;
      } finally {
        lease.stop();
      }
      this.publish(committed);
      this.ids.clear();
      // commit を全シャードへ適用させて、書き込みの禁止を早く解く。届かなくても、次の要求が適用させる。
      await this.syncAll(committed);
      return;
    }
  }

  /** 開いた遷移を、prepared の答えを集めて commit まで進める。commit の後のスナップショットを返す。 */
  private async drive(p: Prepared & { epoch: number; before: number }, reads: ReadRecord[], guard: string[], acked: string[], stale: string[]): Promise<Catalog> {
    // 欠陥のスイッチ retrySameEpoch: 取り消された試みで ok と答えたシャード (stale) には、尋ね直さない。
    const shards = shardsOf(p.catalog.routing).filter((id) => !stale.includes(id));
    // 欠陥のスイッチ checkBeforePrepare: 確かめを、シャードが prepare を適用する前に、prepare より前の表定義の epoch を名乗って行う。
    const early = this.faults.checkBeforePrepare === true;
    let at: Ts | undefined;
    if (early) at = await this.work(p, reads, guard, undefined);
    // trial の確かめは prepared そのものである。早すぎる確かめでは、列を適用しないシャードで試す。
    const acks = await this.preparedAll(p.epoch, shards, early && p.mode === "trial", acked);
    if (!early) at = await this.work(p, reads, guard, p.epoch);
    return this.cluster.commit(p.epoch, [...stale, ...acks], at);
  }

  /**
   * 範囲表の全シャードに prepared を尋ね、ok と答えたシャードを返す。どれかが ok でなければ、その理由で失敗する (trial なら SQLite の誤りの文)。
   * 移動の途中のシャードは表定義の記録を適用しないが、Meta は移動が開いている間に prepare を記録しない (M21 の DDL_WAITS_MOVE。段 4 から
   * 列で決まる)。移動が閉じるのは、子が受け取り終え、親が渡し終えた後なので、prepare の後に移動の途中のシャードはない。段 3 までの、
   * 移動の途中のシャードを待って尋ね直す手は消した。そのシャードの誤りは、そのまま DDL の失敗になる。
   */
  private async preparedAll(epoch: number, shards: string[], early: boolean, acked: string[]): Promise<string[]> {
    // 欠陥のスイッチ commitWithoutAcks: 最後のシャードの答えを待たない。
    const pending = this.faults.commitWithoutAcks ? shards.slice(0, -1) : shards;
    // 全部の答えを待ってから、シャードの順で最初の失敗を返す。
    const answers = await Promise.allSettled(pending.map((id) => this.shardOf(id).prepared(early ? { epoch, early: true } : { epoch })));
    // ok と答えたシャードは、失敗する試みの分も、呼び出し側に知らせる (acked。欠陥のスイッチ retrySameEpoch が使う)。
    for (const [i, a] of answers.entries()) if (a.status === "fulfilled" && a.value.ok) acked.push(pending[i]!);
    const acks: string[] = [];
    for (const [i, a] of answers.entries()) {
      const id = pending[i]!;
      if (a.status === "rejected") throw a.reason;
      if (!a.value.ok) throw new SqlError(a.value.reason ?? `shard ${id} did not prepare the schema change`);
      acks.push(id);
    }
    return acks;
  }

  /**
   * mode ごとの、commit の前の仕事。atLeast は、確かめの要求が運ぶ prepare の epoch で、シャードは、そこまで列を適用してから答える
   * (prepare は、どのものの epoch も進めないので、deps では運べない)。欠陥のスイッチ checkBeforePrepare では運ばず、シャードは prepare を
   * 適用せずに答える。build なら、index を公開する commit が運ぶ時刻を返す。
   */
  private async work(p: Prepared & { epoch: number }, reads: ReadRecord[], guard: string[], atLeast: number | undefined): Promise<Ts | undefined> {
    if (p.mode === "build") {
      const def = p.ddl!.defs[0]!;
      const ix = def.globalIndexes.at(-1)!;
      // 欠陥のスイッチ: 既存の行の項目を書く前に commit する。
      if (this.faults.publishBeforeBackfill) return 0;
      const { entries, at } = await this.scanForIndex(p.catalog.tables[def.name] ?? def, ix, p.epoch, atLeast);
      const written = await this.writeIndex(ix, entries, p.epoch);
      return Math.max(at, written);
    }
    if (p.mode === "guard") {
      // 取引が読んだ範囲を持つシャードごとに、読んだ後に変更がないかを確かめる。シャードは prepare を適用した後で答えるので
      // (intent を決着させ、以後の書き込みを断る)、ここで変更がなければ、表を消すまで読んだ範囲は変わらない (M21 の guardHolds)。
      // 読んだ範囲は、読んだシャードのものとして記録されている。DROP の範囲表 (prepare の後のスナップショット) の持ち主へ分け直して
      // 送る (rehomeSpans。M23i の REHOME)。遷移が開いている間は移動が始まらないので、この範囲表は commit まで変わらない。読んだ後に
      // 範囲が動いていると、渡したシャードは確かめを `not owner` で断り、誰も書いていなくても DROP が失敗した (欠陥のスイッチ noRehome)。
      // 分け直した先の持ち主は、窓 (from か since から) のうち、受け持ち始める前の部分を、前の持ち主に尋ねる (不変条件 D)。行ロックを
      // 取って読んだ範囲も、since のまま分け直す (M23o。欠陥のスイッチ refuseMovedLockedRead は、2026-11-18 までの形で、読んだシャードに残す)。
      const names = new Set(guard);
      for (const r of reads) {
        const read = r.spans.filter((s) => names.has(s.table));
        if (read.length === 0) continue;
        const recorded = new Map([[r.shard, read]]);
        const homed = this.faults.noRehome ? { spans: recorded, moved: 0 } : rehomeSpans(p.catalog.routing, recorded, { keepLocked: this.faults.refuseMovedLockedRead });
        routingStats.rehomed += homed.moved;
        for (const [shard, spans] of homed.spans) {
          const res = await this.shardOf(shard).unchanged({ spans, from: r.from, ...(atLeast === undefined ? {} : { atLeast }) });
          if (!res.ok) {
            throw new ConflictError(`another connection wrote to ${guard.join(", ")} after this transaction read it (${res.reason}); nothing was dropped, run the change again`);
          }
        }
      }
    }
    return undefined;
  }

  /** DROP TABLE が消す表のうち、reads が読んだもの。 */
  private async droppedAfterRead(sql: string, reads: ReadRecord[]): Promise<string[]> {
    if (reads.length === 0) return [];
    let stmt: Node | undefined;
    try {
      [stmt] = parseStatements(sql);
    } catch {
      return [];
    }
    if (stmt?.type !== "drop_table_stmt") return [];
    const cat = await this.catalog();
    const read = new Set(reads.flatMap((r) => r.spans.map((s) => s.table)));
    // 消す表は、Meta と同じ解釈 (parseDdl) が引いた表である。名前は SQLite の比べ方で引き、`main.` の外 (temp、ない schema) の名前は
    // 何も名指さない。前は、schema の名前を捨て、名前を JS の toLowerCase で畳んで引いていた (`DROP TABLE temp.t` の guard が main の t に
    // なった)。解釈できない文は guard を持たない (記録の前の確かめが、その誤りを返す)。
    const w = await openScratch(cat);
    try {
      return parseDdl(sql, cat, w).drops.filter((n) => !isInternalName(n) && read.has(n));
    } catch {
      return [];
    } finally {
      w.close();
    }
  }

  /**
   * 開いている遷移の期限を、期限の半分ごとに延ばし続ける (meta.ts の LEASE_MS)。期限の長さは Meta が返す。
   * 最初の延長は、すぐに行う。それまでは期限の長さを知らないからである。
   * 作業の段ごとではなく時計で延ばすのは、1 つの要求が長くかかる間 (シャードが取引の決着を待つ、など) も、延ばし続けるためである。
   * この呼び出しが止まれば、延長も止まり、Meta が abort する。延長が断られたら (もう abort された)、そこでやめる。
   */
  private keepLease(epoch: number): { stop(): void } {
    let stopped = false;
    let handle: unknown;
    const tick = () => {
      if (stopped) return;
      this.cluster.renew(epoch).then(
        ({ leaseMs }) => {
          if (!stopped) handle = this.rt.after(leaseMs / 2, tick);
        },
        () => undefined,
      );
    };
    tick();
    return {
      stop: () => {
        stopped = true;
        this.rt.cancel(handle);
      },
    };
  }

  /** epoch の遷移が、まだ開いているか。abort されていれば、その理由で失敗させる。 */
  private async stillOpen(epoch: number): Promise<Catalog> {
    const cat = await this.cluster.catalog();
    if (cat.open?.epoch === epoch) return cat;
    throw new SqlError(cat.aborted?.of === epoch ? cat.aborted.reason : `CREATE INDEX: the schema change of epoch ${epoch} was withdrawn while the index was being built`);
  }

  /**
   * 全シャードの行を読んで、index の項目を集める。値ごとに 1 行。同じ値を持つ行が 2 つあれば失敗する。
   * 返す at は、読んだシャードの時計の最大である。index を使わずに確定した書き込みは、どれもこの時刻以下である。
   * 行のないシャードも読む。そのシャードで行を消した書き込みの時刻も、at に入れなければならないからである。
   * 遷移が開いている間は、分割が始まらない (保守の操作の枠)。範囲表は変わらないので、1 度読めば足りる。
   */
  private async scanForIndex(
    def: TableDef, ix: GlobalIndexDef, epoch: number, atLeast: number | undefined,
  ): Promise<{ entries: Map<string, { pk: string; sk: string }>; at: Ts }> {
    const cat = await this.stillOpen(epoch);
    const entries = new Map<string, { pk: string; sk: string }>();
    let at: Ts = 0;
    for (const shard of shardsOf(cat.routing)) at = Math.max(at, await this.scanShard(def, ix, shard, cat, entries, atLeast));
    return { entries, at };
  }

  /**
   * 1 シャードの行を主キーの順に少しずつ読む。読んだ時点のシャードの時計を返す。要求は prepare の epoch を運ぶ (atLeast)。
   * シャードは、その epoch まで列を適用してから答えるので、読んだ時点で、そのシャードの行は止まっている。
   */
  private async scanShard(
    def: TableDef, ix: GlobalIndexDef, shard: string, cat: Catalog, entries: Map<string, { pk: string; sk: string }>, atLeast: number | undefined,
  ): Promise<Ts> {
    // 要るのは、行の同一性 (主キーと shard key) と、index の列だけである。
    const names = [...new Set([...def.pk, ...def.shardKey, ...ix.columns])];
    const cols = names.map(q).join(", ");
    const pkCols = def.pk.map(q).join(", ");
    let after: Value[] | null = null;
    let at: Ts = 0;
    for (;;) {
      const spans = withClaims(cat.routing, shard, [tableSpan(def.name)]);
      const res = await this.shardOf(shard).exec({
        sql: `SELECT ${cols} FROM ${q(def.name)} ${after ? `WHERE (${pkCols}) > (${def.pk.map(() => "?").join(", ")})` : ""} ORDER BY ${pkCols} LIMIT ${BUILD_PAGE}`,
        columns: names, params: after ?? [], spans, deps: depsOf(cat, this.faults, spans), epoch: cat.epoch, ...(atLeast === undefined ? {} : { atLeast }),
      });
      if (res.error !== undefined) throw new SqlError(res.error);
      // 欠陥のスイッチ scanSkipsEmpty: 行のないシャードは、読まなかったのと同じく、その時計を公開の時刻に入れない。
      if (!(this.faults.scanSkipsEmpty && after === null && res.values.length === 0)) at = Math.max(at, res.T, res.hlc);
      // 行は型のある値のまま使う (D1 と同じ形の rows は、2^53 を超える INTEGER を誤りにする)。
      const rows = res.values.map((v): Row => Object.fromEntries(names.map((c, i) => [c, v[i] ?? null])));
      for (const row of rows) {
        const vals = ix.columns.map((col) => row[col] ?? null);
        if (vals.some((v) => v === null)) continue; // NULL のある値は、どの行とも衝突しない
        const k = keyString(vals);
        const key = encodeKey(def, row);
        const prior = entries.get(k);
        if (prior !== undefined && prior.pk !== key.pk) throw new SqlError(`UNIQUE constraint failed: ${def.name}.${ix.columns.join(", ")}`);
        entries.set(k, key);
      }
      if (rows.length < BUILD_PAGE) return at;
      const last = rows[rows.length - 1]!;
      after = def.pk.map((col) => last[col] ?? null);
    }
  }

  /**
   * 集めた項目を index の表へ書く。確定の時刻の最大を返す。
   * 項目は、持ち主のシャードごとに、少しずつ取引で書く。先に、同じ値の項目がもうあるかを読む。あれば書かない。
   * こうすると、範囲が移ってやり直しても、書き終えた分を 2 度書くことがない。
   */
  private async writeIndex(ix: GlobalIndexDef, entries: Map<string, { pk: string; sk: string }>, epoch: number): Promise<Ts> {
    let at: Ts = 0;
    let left = [...entries].map(([k, row]) => ({ k, ...row }));
    let cat = await this.stillOpen(epoch);
    for (let attempt = 0; left.length > 0; ) {
      const owner = ownerOf(cat.routing, keyString([left[0]!.k]));
      const batch = left.filter((e) => ownerOf(cat.routing, keyString([e.k])) === owner).slice(0, BUILD_BATCH);
      const tx = new Txn(this, cat, this.nextTxnId());
      // この取引の読みと書き込みは、cat で決めた持ち主へ送る。途中で取引の範囲表が取り替われば (T を進める確かめが範囲の移動で
      // 断られた)、送る前の確かめが競合を投げ (Replan)、下で範囲表を取り直して、同じ項目からやり直す。
      const a = tx.attempt();
      try {
        const ks = batch.map((e) => e.k);
        // 値の一覧は 1 つの引数で渡す。1 つずつ渡すと、文に付けられる引数の数の上限 (100) に当たる。
        const found = await tx.call(a, owner, {
          sql: `SELECT "k", "pk" FROM ${q(ix.table)} WHERE "k" IN (SELECT value FROM json_each(?))`, columns: ["k", "pk"],
          params: [JSON.stringify(ks)],
          spans: ks.map((k) => rowSpan(ix.table, keyString([k]), keyString([k]))),
        });
        const existing = new Map(found.values as [string, string][]);
        for (const e of batch) {
          const have = existing.get(e.k);
          if (have !== undefined && have !== e.pk) throw new SqlError(`UNIQUE constraint failed: index ${ix.name} already has an entry for another row`);
          if (have === undefined) tx.indexWrite(a, ix, e, false);
        }
        await tx.commit();
        at = Math.max(at, tx.commitTs ?? tx.T ?? 0);
      } catch (e) {
        await tx.unlockAll().catch(() => undefined);
        // 範囲が移った、などの一時的な失敗。範囲表を取り直して、同じ項目からやり直す。abort されていれば、ここで失敗する。
        if (!isRetryable(e) || attempt++ >= BUILD_RETRIES) throw e;
        this.onRetry(e);
        await backoff(this.rt, attempt);
        cat = await this.stillOpen(epoch);
        continue;
      }
      attempt = 0;
      const done = new Set(batch.map((e) => e.k));
      left = left.filter((e) => !done.has(e.k));
    }
    return at;
  }

  private nextTxnId(): string {
    // UUID を丸ごと使う。anchor は同じ ID の記録があればその決着を返すので、ID が衝突すると、
    // 後の取引は何も書かずに「確定」と応答される。先頭 8 桁 (32 bit) では、負荷があれば 1 時間に何度か衝突する。
    return `${this.opts.idPrefix ?? "t"}-${this.rt.uuid()}-${this.seq++}`;
  }

  get rowBudget(): number {
    return this.opts.limits?.rows ?? ROW_BUDGET;
  }
  get byteBudget(): number {
    return this.opts.limits?.bytes ?? BYTE_BUDGET;
  }
  get writeSetBudget(): number {
    return this.opts.limits?.writeSetBytes ?? MAX_WRITE_SET_BYTES;
  }
  /** 行ロックの TTL (ms)。取引の lease の長さは、これに余裕 (半分) を足したものである。 */
  get lockTtlMs(): number {
    return this.cluster.lockTtlMs ?? LOCK_TTL_MS;
  }

  /** シャードを呼ぶ。呼んだ先は文の記録のために覚える。 */
  shardOf(id: string): ReturnType<Cluster["shard"]> {
    this.touched.add(id);
    return this.cluster.shard(id);
  }

  private report(sql: string, t0: number, info: { plan: string; attempts: number }, r: QueryResult | null, e?: unknown): void {
    this.opts.onStatement?.({
      sql, ms: this.rt.now() - t0, plan: info.plan, shards: this.touched.size,
      rows: r?.values.length ?? 0, changes: r?.changes ?? 0, attempts: info.attempts,
      ...(e === undefined ? {} : { error: (e as Error)?.message ?? String(e) }),
    });
  }

  /** リトライしない取引を開始する。commit の失敗は呼び出し側に見える。 */
  async begin(): Promise<Txn> {
    return new Txn(this, await this.catalog(), this.nextTxnId());
  }

  /**
   * fn を 1 取引として実行する。競合は jitter 付きでリトライするので fn は再実行に耐える必要がある。
   * 表が書き込み禁止なら (index を作っている最中)、表定義が変わるのを待ってやり直す。
   */
  async transaction<T>(fn: (tx: Txn) => Promise<T>, o: { deadline?: number } = {}): Promise<T> {
    const retries = this.opts.retries ?? 12;
    // 外の文の期限。表定義の変更を待った時間は数えない (attemptStatement と同じ)。
    let outer = o.deadline;
    let refreshed = false;
    const observed = this.opts.onStatement && !this.inStatement;
    const t0 = this.rt.now();
    if (observed) this.touched.clear();
    // 範囲の移動による断りでやり直した数と、その待ちの数え (下)。競合のやり直しの回数 (retries) には数えない。
    let moved = 0;
    const waits = { waits: 0 };
    for (let attempt = 0; ; attempt++) {
      const cat = await this.catalog();
      const tx = new Txn(this, cat, this.nextTxnId());
      // autocommit の文を、取引として実行する (dispatch)。取引の文と確定は、その文の期限を使う (M23m)。
      if (outer !== undefined) tx.outer = outer;
      const done = (e?: unknown) => {
        if (observed) this.report(`BEGIN; ${tx.sqls.join("; ")}; COMMIT`, t0, { plan: "transaction", attempts: attempt + 1 }, null, e);
      };
      try {
        const out = await fn(tx);
        await tx.commit();
        done();
        return out;
      } catch (e) {
        const fail = (): never => {
          done(e);
          throw e;
        };
        // 別の isolate の DDL を知らないだけかもしれないので、表定義を取り直して 1 度だけやり直す。
        if (!refreshed && UNKNOWN_SCHEMA.test((e as Error)?.message ?? "")) {
          refreshed = true;
          this.cached = null;
          continue;
        }
        // autocommit の文を取引として実行した試みの、範囲の移動による断り (M23p の KIND 4)。中の文を計画のまま送る試み (dispatch の
        // tx.execute) は、Txn.statement のやり直し (retryMove) を通らないので、断りがここへ来る。競合のやり直しの回数に数えず (COUNTED)、
        // 外の文の期限 (SHARED) のうちは、少し待ってからやり直し (onRetry が範囲表を捨てるので、より新しい範囲表があれば、それで計画し直す)、
        // 期限の後は SQLITE_BUSY にする (移動の断りを利用者に返さない)。2026-11-18 までは、競合と同じに数えてやり直し、やり直した試みの中の文が、
        // 外の文の期限ではなく、自分の期限を持った (生成器 16。文が 5 秒より長く掛かった)。欠陥のスイッチ rerouteCount は、数える。
        if (outer !== undefined && !this.faults.rerouteCount && (isRouteRefusal(e) || isRefusalWithoutTable(e))) {
          if (this.rt.now() >= outer) {
            done(e);
            throw new StatementBusy("statement");
          }
          moved++;
          this.onRetry(e);
          if (!this.faults.retryWithoutProgress) await pause(this.rt, waits.waits++, outer);
          continue;
        }
        // 文の期限 (M23m) が来た文は、やり直さない。範囲が期限のあいだ動き続けた。やり直すと、文の時間が期限を越える。
        if (e instanceof StatementBusy || !isRetryable(e) || attempt - moved >= retries) fail();
        this.onRetry(e);
        // 表定義の変更が、表への書き込みを止めている。その DDL が終わるのを待つ。
        const lock = tableLockOf(e);
        const waitedFrom = this.rt.now();
        if (lock && !(await this.tableUnfenced(lock.table, lock.epoch))) fail();
        if (outer !== undefined) outer += this.rt.now() - waitedFrom;
        await backoff(this.rt, attempt);
      }
    }
  }

  /**
   * 文の並びを実行する (D1 の batch)。表定義を変える文を含まなければ、全部を 1 つの取引で実行する。競合したら丸ごとやり直す。
   * 含むと、その位置で区切る。区切りごとに 1 つの取引で実行し、表定義を変える文は区切りの間で実行する。取引の中の DDL と同じ規則である
   * (Db.ddl、specs/m13_txn_schema_boundary.qnt)。競合でやり直すのは、断られた区切りだけである。
   * 途中で失敗したら、そこで止めて誤りを返す。それより前の区切りと DDL は、もう効いている。
   */
  async batch(statements: { sql: string; params?: Params }[]): Promise<QueryResult[]> {
    const out: QueryResult[] = [];
    let part: { sql: string; params: Params }[] = [];
    // 前の区切りで読んだ範囲。読んだ表を DROP するときに確かめる (Db.changeSchema の mode guard)。
    const reads: ReadRecord[] = [];
    const flush = async () => {
      if (part.length === 0) return;
      const run = part;
      part = [];
      let done: Txn | undefined;
      out.push(...(await this.transaction(async (tx) => {
        done = tx;
        const results: QueryResult[] = [];
        for (const s of run) results.push(await tx.query(s.sql, s.params));
        return results;
      })));
      reads.push(...done!.readRecord());
      this.committed(done!);
    };
    for (const s of statements) {
      if (!changesSchema(s.sql)) {
        part.push({ sql: s.sql, params: s.params ?? [] });
        continue;
      }
      await flush();
      // 1 文の DDL は、読んだ範囲を渡して実行する。複数の文を含むものは、1 文ずつ取引の外で実行する。
      const one = parseStatements(s.sql).length === 1;
      if (one && !this.current) {
        await this.ddl(s.sql, reads);
        out.push(new QueryResult([], []));
      } else out.push(await this.query(s.sql, s.params ?? []));
    }
    await flush();
    return out;
  }

  /** 接続の取引が確定したことを、試験の観察者 (opts.onCommit) に知らせる。 */
  private committed(tx: Txn): void {
    this.opts.onCommit?.({ at: tx.commitTs ?? tx.T, readOnly: tx.commitTs === undefined });
  }

  /**
   * 表 table への書き込みとロックを止めている DDL が終わるのを待つ。終わった後のスナップショットを返す。待ち切れなければ null を返す。
   * epoch は、断ったシャードが名指した prepare の epoch である。
   * 表定義の遷移の prepare から commit か abort まで、シャードは fence の表への書き込みを断り、その表の行ロックを持たない取引に、新しい
   * ロックを与えない (prepare の適用を待っている間も)。遷移には期限があるので、待てば必ず終わる。
   * 終わったと見るのは、その表を fence に持つ遷移が、開いていないときである。名指された試みが取り消させる手で取り消されても、Meta は、
   * 同じ手で、やり直しの prepare を記録するので、DDL が終わるまで、その表を fence に持つ遷移が開いている (モデル M24c の ONE_RESTART)。
   * 試みの epoch だけを見ると、やり直しのたびに送り直すことになる。
   * 段 3 までは、表定義全体の epoch が進むのを待った。commit だけが epoch を進める形では、abort の後に epoch が進まないので、遷移を見る。
   */
  private async tableUnfenced(table: string, epoch: number): Promise<Catalog | null> {
    const deadline = this.rt.now() + (this.opts.schemaWaitMs ?? SCHEMA_WAIT_MS);
    const key = objectKey(table);
    for (let i = 0; ; i++) {
      this.cached = null;
      const cat = await this.catalog();
      const open = cat.open;
      if (!open || (open.epoch !== epoch && !open.fence.some((t) => objectKey(t) === key))) return cat;
      if (this.rt.now() >= deadline) return null;
      await sleep(this.rt, Math.min(1000, 10 * 2 ** i));
    }
  }

  get inTransaction(): boolean {
    return this.current !== null;
  }

  /**
   * 実行中の取引を捨てる。取引が取った行ロックを、ここで手放す (sqld も、ストリームを閉じると取引を巻き戻す)。
   * 手放さないと、ほかの接続の書き込みが、ロックの期限 (5 秒) まで待たされる (test/closed-stream-locks.test.ts)。
   * 呼び出し側が消えて、閉じる要求も届かない取引のロックは、期限で切れる。
   */
  abandon(): Promise<void> {
    const tx = this.current;
    this.current = null;
    return tx ? tx.unlockAll().catch(() => undefined) : Promise.resolve();
  }

  /** 接続の状態を書き出す。 */
  dump(): { token: Ts; tx: TxnDump | null } {
    return { token: this.token, tx: this.current?.dump() ?? null };
  }

  async restore(d: { token: Ts; tx: TxnDump | null }): Promise<void> {
    this.token = cleanToken(d.token);
    if (!d.tx) {
      this.current = null;
      return;
    }
    let cat = await this.catalog();
    // 別の版の Worker が書き出した取引 (BATON_FORMAT)。古い形は読まない。取引を、やり直せる競合で失敗させる (文と COMMIT は、この誤りで
    // 失敗し、ROLLBACK は通る)。ロックは、その取引の lease の期限で切れる。
    if (d.tx.format !== BATON_FORMAT) {
      this.current = Txn.foreign(this, cat, d.tx);
      return;
    }
    // この接続の持つ表定義が、取引のものより古い。取り直す。
    if (cat.schema < d.tx.schema) {
      this.cached = null;
      cat = await this.catalog();
    }
    this.current = await Txn.load(this, cat, d.tx);
  }

  /** 接続の利用者の文の列 (Turns)。 */
  private turns = new Turns();

  /**
   * 文を実行する。`;` で区切った複数の文を渡すと順に実行し、最後の結果を返す。
   * 取引の中の文 (SQL の BEGIN か SAVEPOINT で開いた取引。Service Binding の取引 RemoteTx の文も、ここを通る) は、受け取った順に 1 つずつ
   * 実行する (Turns)。取引を開く文 (BEGIN、SAVEPOINT) と、前の文がまだ終わっていないときの文も、その列に並ぶ (取引を開く文の後に送った
   * 文は、その取引の文である)。取引の外で、ほかの文と並ばない autocommit の文は、列に入れない (並べない実行の RPC の列を変えない)。
   * 欠陥のスイッチ overlapStatements は、並べて実行する (2026-11-18 までの形)。
   */
  query(sql: string, params: Params = []): Promise<QueryResult> {
    if (this.faults.overlapStatements || (this.current === null && !this.turns.busy && !OPENS_TRANSACTION.test(sql))) return this.queryNow(sql, params);
    return this.turns.run(() => this.queryNow(sql, params));
  }

  private async queryNow(sql: string, params: Params): Promise<QueryResult> {
    let last = new QueryResult([], []);
    for (const stmt of parseStatements(sql)) last = await this.statement(stmt, params);
    return last;
  }

  /**
   * 開いている取引を巻き戻す。前の文の後に並び、番が来たときに取引が開いていれば ROLLBACK を実行する (Service Binding の取引の rollback。
   * 開いているかを番の前に見ると、並んだ COMMIT が終える前の取引を見て、ROLLBACK が「取引がない」と失敗する)。
   */
  rollbackIfOpen(): Promise<void> {
    const run = async () => {
      if (this.current) await this.queryNow("ROLLBACK", []);
    };
    return this.faults.overlapStatements ? run() : this.turns.run(run);
  }

  private async statement(stmt: Node, params: Params): Promise<QueryResult> {
    if (!this.opts.onStatement) return this.attemptStatement(stmt, params, { plan: "", attempts: 0 });
    const info = { plan: "", attempts: 0 };
    const t0 = this.rt.now();
    this.touched.clear();
    this.inStatement = true;
    try {
      const r = await this.attemptStatement(stmt, params, info);
      this.report(text(stmt), t0, info, r);
      return r;
    } catch (e) {
      this.report(text(stmt), t0, info, null, e);
      throw e;
    } finally {
      this.inStatement = false;
    }
  }

  private async attemptStatement(stmt: Node, params: Params, info: { plan: string; attempts: number }): Promise<QueryResult> {
    const retries = this.opts.retries ?? 12;
    const source = text(stmt);
    let refreshed = false;
    // 文の期限 (M23m)。文の番が来たときから数える (接続の文の列で待つ時間は数えない。Turns)。取引の中の文は、取引にも渡す (Txn.setTurn)。
    // 表定義の変更が表への書き込みを止めている間に待った時間 (tableUnfenced。SCHEMA_WAIT_MS で別に抑える) も数えない。期限が抑えるのは、
    // 文が読み書きする範囲が動き続けた時間である。数えると、DDL を待った後の最初の範囲の断りで、範囲が 5 秒動いていなくても文が失敗する。
    let deadline = this.rt.now() + STATEMENT_DEADLINE_MS;
    // 取引の中の文が、範囲の移動による断りでやり直した数え (Txn.retryMove)。
    const moves: MoveRetries = { refused: 0, dropped: 0, waits: 0 };
    // autocommit の文が、範囲の移動のほかの理由 (競合など) でやり直した回数 (retries で抑える)。範囲の移動による断りは、期限で抑える。
    let conflicts = 0;
    let lockWaits = 0;
    // この文の前に、取引が何も読み書きしていなかった。この文が、答えを返す前に断られたら、何もしていない取引に戻せる (Txn.unread)。
    // 文の最初の試みの前に見る。断られた試みが読みを記録した後の、次の試み (範囲の移動で計画し直した試みなど) でも、同じである。
    const first = this.current;
    const untouchedBefore = first?.untouched === true;
    for (let attempt = 0; ; attempt++) {
      info.attempts = attempt + 1;
      // 取引の中の文は、取引の表定義で計画する (Txn.catalog)。
      const txn = this.current;
      txn?.setTurn(deadline);
      const cat = txn?.catalog ?? (await this.catalog());
      const pristine = untouchedBefore && txn === first;
      // この試みの採番。文が失敗したら戻す (Taken)。SQLite でも失敗した INSERT は rowid を消費しない。
      const taken = new Taken();
      try {
        const fresh = attempt === 0 ? stmt : parseStatements(source)[0];
        const ctx = this.current ? this.current.planContext(taken) : this.planContext(cat, taken);
        return await runPlanned(fresh, source, params, cat, ctx, async (p) => {
          // 計画の途中で表を読む文は、読みと書き込みを 1 つの取引にする。試みごとに、取引の表定義で計画し直す。
          if (p.kind === "inTxn") {
            let at: (() => Ts | undefined) | undefined;
            const r = await this.transaction(async (tx) => {
              at = () => tx.commitTs ?? tx.T;
              return tx.statement(parseStatements(source)[0], params, taken);
            }, { deadline });
            return new QueryResult(r.columns, r.values, r.changes, r.lastInsertRowid, r.ts ?? at?.());
          }
          return this.dispatch(p, cat, { source, params, taken, deadline });
        }, (p) => (info.plan = p.kind));
      } catch (e) {
        this.giveBack(taken.list);
        // 文が取引を終えたか、別の取引に替えた (取引の中の DDL)。前の取引の分は、もう確定したか、失われた。やり直さない。
        // やり直すと、取引の外の文として、DDL だけが効く (specs/m13_txn_schema_boundary.qnt の m13_red_ddl_anyway)。
        if (txn && this.current !== txn) {
          if (isRetryable(e)) this.onRetry(e);
          throw e;
        }
        // 取引の中の文が、範囲の移動で断られた (受け取り中の `migrating`、送る前の確かめが捨てた試みも)。期限まで、計画し直してやり直す
        // (Txn.retryMove。より新しい範囲表があれば取り替えてすぐに、なければ待ってから)。断られた試みの要求は送り直さない。COMMIT は
        // 計画し直す文ではない (Txn.commit が、同じ期限で、確定をやり直す)。
        if (txn && stmt.type !== "commit_transaction_stmt" && (await txn.retryMove(e, cat, moves))) continue;
        // 別の接続の DDL を知らないだけかもしれないので、表定義を取り直して 1 度だけやり直す。
        // 取引の中では、まだ何も読み書きしていないときだけである。読み書きした取引の表定義は変えない (Txn.catalog)。
        // その取引から新しい表が見えないのは、SQLite で、読み始めた取引から、後で作られた表が見えないのと同じである。
        if (!refreshed && UNKNOWN_SCHEMA.test((e as Error)?.message ?? "") && (!this.current || this.current.untouched)) {
          refreshed = true;
          this.cached = null;
          this.current?.rebase(await this.catalog());
          continue;
        }
        // 取引の最初の文なら何も読んでいないので、表定義を取り直してやり直せる。行を集める経路の文は、断られる前に、ほかのシャードの行を
        // 読んでいることがある。その読みは捨てる (Txn.unread)。
        if (txn && this.current === txn && /stale schema/.test((e as Error)?.message ?? "") && attempt < retries && (txn.untouched || (pristine && txn.unread()))) {
          this.cached = null;
          txn.rebase(await this.catalog());
          continue;
        }
        // 表定義の変更が、表への書き込みを止めている (列を足している最中、index を作っている最中、DROP の前)。その遷移が閉じるのを待って、
        // やり直す。待ち切れなければ (SCHEMA_WAIT_MS)、やり直さずに誤りを返す。
        // 何もしていない取引と、取引の外の文は、新しい表定義で計画し直す。読むか書くかした取引は、自分の表定義のまま、同じ文を送り直す。
        // DDL が失敗していれば、文はそのまま通る (失敗した DDL は何も変えない)。確定していれば、その表の epoch が進んでいるので、シャードが
        // 古い計画として断る (docs/design-catalog-epoch.md の「表ごとの epoch」の「Worker」)。COMMIT は計画し直す文ではない (行ロックを持つ
        // 取引の COMMIT は、Txn.commit が、DDL を取り消させてやり直す。M24d の WOUND_COMMIT)。
        if (isTableLocked(e)) {
          const lock = tableLockOf(e);
          // 取引が、その表の行ロックを (ほかのシャードに) 持っている。DDL は、そのロックを待っているので、取引が禁止の解けるのを待つと、
          // 互いを DDL の待ちの期限まで待つ。取引は待たずに、Meta に、その遷移を取り消させる (M24 の WOUND)。断ったシャードは、断るときに、
          // 文が書こうとした行のロックを取引に与えている (HOLD)。DDL を進める側は、同じ待ちの期限の中で、新しい遷移でやり直す (RETRY)。
          // 取引の文は、取り消しの往復だけ待って、やり直す。
          if (lock && txn && this.current === txn && txn.holdsLocksOn(lock.table) && !this.faults.noWound && stmt.type !== "commit_transaction_stmt" && lockWaits++ < LOCK_WAITS) {
            await this.cluster.abort(lock.epoch, `a transaction that holds row locks on ${lock.table} reached the table's write lock on another shard, so the schema change was withdrawn to be run again`, true).catch(() => undefined);
            // 取り消しの後のスナップショットの epoch を運ばせる。断ったシャードは、禁止を解く記録を、取引の次の要求で適用する。
            txn.follow(await this.freshCatalog());
            continue;
          }
          const waitedFrom = this.rt.now();
          const fresh = lock && stmt.type !== "commit_transaction_stmt" && lockWaits++ < LOCK_WAITS ? await this.tableUnfenced(lock.table, lock.epoch) : null;
          deadline += this.rt.now() - waitedFrom;
          if (fresh && this.current === txn) {
            // DDL が終わった後のスナップショットの epoch を運ばせる。シャードは、禁止を解く記録を、その要求で適用する。
            // この文の前に何もしていなかった取引は、DDL の後の表定義で計画し直す。行を集める経路の文は、ロックを求める前に行を読んで
            // いるので、その読みを捨てる (Txn.unread)。読むか書くかした取引は、自分の表定義のまま、同じ文を送り直す。
            if (txn) txn.untouched || (pristine && txn.unread()) ? txn.rebase(fresh) : txn.follow(fresh);
            continue;
          }
          this.onRetry(e);
          throw e;
        }
        // autocommit の文の、範囲の移動による断り (`not owner`、受け取り中の `migrating`)。回数で数えず、文の期限まで、範囲表を取り直して
        // やり直す (M23m)。期限が来たら、SQLITE_BUSY で失敗させる。断りは、より新しい範囲表を運ぶか分からないので、少し待つ (pause)。
        // 欠陥のスイッチ rerouteCount は、競合と同じ回数 (retries) で数える (2026-11-18 までの形)。
        const move = !this.current && !txn && stmt.type !== "commit_transaction_stmt" && (isRouteRefusal(e) || isRefusalWithoutTable(e)) && !this.faults.rerouteCount;
        if (move) {
          if (this.rt.now() >= deadline) throw new StatementBusy("statement");
          this.onRetry(e);
          if (!this.faults.retryWithoutProgress) await pause(this.rt, moves.waits++, deadline);
          continue;
        }
        // COMMIT は取引を閉じた後で失敗するので再実行できない。競合は呼び出し側に見せる。文の期限が来た文も、やり直さない。
        if (this.current || stmt.type === "commit_transaction_stmt" || e instanceof StatementBusy || !isRetryable(e) || conflicts >= retries) {
          // 取引の中の文はやり直さないが、古い範囲表は捨てておく。捨てないと、利用者が取引をやり直しても、
          // 同じ接続では同じ「not owner」が続く。
          if (isRetryable(e)) this.onRetry(e);
          throw e;
        }
        this.onRetry(e);
        conflicts++;
        await backoff(this.rt, attempt);
      }
    }
  }

  /**
   * 計画を実行する。again は、計画し直すための材料 (文の文面と引数、計画の前の採番の控え) である。
   * 複数のシャードに書く autocommit の文は、取引として実行し、競合や移動で断られたらやり直す (Db.transaction)。やり直す試みの
   * スナップショットが、計画したもの (cat) と違えば (範囲表か表定義が進んだ)、計画は古いので捨て、その試みのスナップショットで
   * 文を計画し直す。古い計画を新しい範囲表で振り分け直すと、まとめた行の文が、別のシャードの行まで書く (未解決の問題 35)。
   * 古い表定義の計画は、足された列を知らない (未解決の問題 38)。スナップショットが同じなら、同じ計画で送り直す (計画は待ちを
   * 含み、採番もするので、競合のたびに計画し直すと、分割も DDL もない実行の RPC の列まで変わる)。
   */
  private async dispatch(p: Plan, cat: Catalog, again: { source: string; params: Params; taken: Taken; deadline: number }): Promise<QueryResult> {
    if (p.kind === "tcl") return this.control(p, again.deadline);
    if (p.kind === "noop") return new QueryResult([], []);
    if (p.kind === "ddl") {
      await this.ddl(p.sql);
      return new QueryResult([], []);
    }
    // 取引の文の試みは、文を計画したスナップショット cat を持つ。計画の途中の読みが取引の範囲表を取り替えていれば、送る前の確かめが
    // 試みを捨てさせ、attemptStatement が計画し直す (Attempt)。
    if (this.current) return this.current.execute(new Attempt(cat), p, again.taken);
    if (p.kind === "shard" || p.kind === "gather" || p.kind === "partial" || p.kind === "meta") {
      // autocommit の読みの要求は、文の期限の残りを運ぶ (M23p の CUT = 2)。
      const scope = new ReadScope(this, cat, again.deadline);
      const r = await scope.read(new Attempt(cat), p);
      return new QueryResult(r.columns, r.values, 0, null, scope.T);
    }
    const t = p.kind === "write" ? p.targets[0] : undefined;
    const fast = p.kind === "write" && p.targets.length === 1 && p.def.globalIndexes.length === 0
      && t!.route.by === "sk" && t!.route.sks.length === 1;
    if (fast) return this.autoWrite(p, t!, cat, again.deadline);
    // 取引として実行した autocommit の文にも、確定の時刻を付けて返す。読みだけなら、読んだ時刻である。
    let at: (() => Ts | undefined) | undefined;
    // 最初の計画 (p) の採番。計画し直すときに、捨てる計画の番号を戻す (giveBack)。
    let planned: Allocation[] | null = [...again.taken.list];
    const r = await this.transaction(async (tx) => {
      const now = tx.catalog;
      let out: QueryResult;
      // p は cat で計画したものである。試みのスナップショットが cat と違えば、その試みでも、後の試みでも、p は使わない
      // (計画し直した試みが競合で断られた後に p へ戻ると、古い計画を送り直すことになる)。
      if (now.epoch === cat.epoch && now.schema === cat.schema) out = await tx.execute(tx.attempt(), p, again.taken);
      else {
        // 捨てる最初の計画の採番を戻す (1 度だけ)。計画し直した文の採番は、この試みの控え (again.taken) に入り、文が失敗すれば
        // attemptStatement が戻す。
        if (planned) this.giveBack(planned);
        planned = null;
        out = await tx.statement(parseStatements(again.source)[0], again.params, again.taken);
      }
      at = () => tx.commitTs ?? tx.T;
      return out;
    }, { deadline: again.deadline });
    return new QueryResult(r.columns, r.values, r.changes, r.lastInsertRowid, r.ts ?? at?.());
  }

  /** 取引の制御の文。deadline は、その文の期限である (COMMIT が、確定のやり直しを抑える。M23m)。 */
  private async control(p: Extract<Plan, { kind: "tcl" }>, deadline: number): Promise<QueryResult> {
    const empty = new QueryResult([], []);
    switch (p.op) {
      case "begin":
        if (this.current) throw new SqlError("cannot start a transaction within a transaction");
        this.current = await this.begin();
        this.current.pessimistic = true; // 書き込みは文の時点でロックを取るので、COMMIT はほぼ失敗しない
        this.current.lockReads = p.immediate === true;
        return empty;
      case "commit": {
        if (!this.current) throw new SqlError("cannot commit - no transaction is active");
        const tx = this.current;
        this.current = null;
        try {
          await tx.commit(deadline);
        } catch (e) {
          await tx.unlockAll(); // 取引は終わったので、他のシャードのロックも手放す
          throw e;
        }
        this.committed(tx);
        return empty;
      }
      case "rollback": {
        if (!this.current) throw new SqlError("cannot rollback - no transaction is active");
        const tx = this.current;
        this.current = null;
        await tx.unlockAll();
        return empty;
      }
      case "savepoint":
        this.current ??= await this.begin();
        this.current.savepoint(p.name!);
        await this.current.touch();
        return empty;
      case "release":
        if (!this.current) throw new SqlError(`no such savepoint: ${p.name}`);
        this.current.release(p.name!);
        await this.current.touch();
        return empty;
      case "rollbackTo":
        if (!this.current) throw new SqlError(`no such savepoint: ${p.name}`);
        this.current.rollbackTo(p.name!);
        await this.current.touch();
        return empty;
    }
  }

  private async autoWrite(p: Extract<Plan, { kind: "write" }>, t: WriteTarget, cat: Catalog, deadline: number): Promise<QueryResult> {
    const sk = (t.route as { sks: string[] }).sks[0]!;
    const table = p.def.name;
    // サブクエリが読む表も span に入れる。入れないと、その表の確定済みで適用待ちの書き込みを待たずに実行してしまう。
    const tables = p.tables ?? [p.def];
    const spans = statementSpans({ tables: await this.tablesOf(t.sql, cat, p.tables ?? [p.def], true), sks: [sk], pk: t.pk, write: true, uniqueReads: t.uniqueReads });
    // 利用者の RETURNING の列名。書き換える前の文を、Worker の SQLite でコンパイルして取る。
    const columns = p.returning ? (await this.compiled(p.returning, cat)).columns : [];
    // 要求は、文の期限の残りを運ぶ (M23p の CUT = 2)。
    const res = await cutAtDeadline(this, this.shardOf(ownerOf(cat.routing, sk)).execAuto({
      sql: t.sql, params: t.params, columns, spans, write: t.write, deps: depsOf(cat, this.faults, spans, { write: [table] }), epoch: cat.epoch, minTs: this.token,
      ...leftOf(this, deadline),
    }), deadline).catch(rerouted);
    this.observe(res.hlc);
    return new QueryResult(res.columns, res.values, res.count ?? res.changes.length, lastInsertRowid(cat, res.inserted ?? []), res.T);
  }
}
