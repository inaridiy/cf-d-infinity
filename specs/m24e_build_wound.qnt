// -*- mode: Bluespec; -*-
// M24e: index を作っている最中の DDL を、取引が取り消させる (未解決の問題 67)
//
// 2026-11-18 に書いた。実装より先に書いたモデルである。答えは docs/design-refresh-across-move.md の
// 「確定の再送と index の作成の期限 (2026-11-18)」にある。
//
// 背景。生成器 13 (test/ddl-lock-restarts.test.ts) が、M24d の実装の後に見つけた (test/open/build-withdrawn-past-its-wait.test.ts)。
// 行ロックを再起動で全部失った取引が、CREATE UNIQUE INDEX の試みを取り消させる (M24d の WOUND_PREPARED の案 A。全部のシャードが
// prepare を適用して、進める側が既存の行を読んで index を作っている最中である)。進める側は、遅い読みの答えを受けてから取り消しを知り、
// そのとき待ちの期限 (5 秒) を過ぎているので、やり直さずに SQLITE_BUSY で失敗する。取引は、期限より前に確定している。SQLite では、
// DDL は取引の確定を待ち、その後で index を作って確定する。
// M24 の KEEP_BUDGET は「全部のシャードが prepare を適用した後の仕事は、遷移の lease の下で進み、待ちの期限では止めない」とした。
// どのモデルも、その仕事に時間を持たなかった。いまのコード (Db.changeSchema) は、やり直すかを、取り消しを知った時刻で決める
// (`this.rt.now() < waitUntil`)。
//
// このモデルは、M24d の m24d_core を写し (決めた規則は固定せず、定数のまま)、次を足した。
//   - index の作成 (BT 刻み)。進める側は、全部のシャードの ok を集めた後、BT 刻みのあいだ作り、その後で commit を記録する。時刻は
//     MAXT で止まる。作成が MAXT より後に終わるはずのときは、MAXT で終わったとする (地平)。
//   - 進める側の知らない取り消し。作成の最中に取引が取り消させると、Meta は、取り消しと、やり直しの prepare を記録する
//     (M24c の ONE_RESTART)。進める側は、作成の最中のいつか (ページの間の確かめ) か、遅くとも作成の終わり (最後の読みの答え) に知る。
//   - 3 つの時刻。取り消しの時刻 (Meta が記録する)、進める側が知る時刻、シャードの待ちが期限で切れる時刻。
//
// 条件。M24d の 7 つ (HOLD_COMMIT、VALIDATE_FIRST、WOUND_COMMIT、KEEP_LOCKS、OWN_ABORTED、NEW_ID、WOUND_PREPARED) は、M24d の決めた形で
// 使う (写しの確かめだけ、M24d の値で流す)。足した条件は次の 5 つである。
//   BT              index の作成の長さ (刻み)。0 は M24d (作成に時間がない)
//   DECIDE          取り消された DDL を、やり直すか。0 進める側が、知った時刻で決める (いまのコード。Meta はいつも、やり直しの
//                   prepare を記録する)。1 Meta が、取り消しの時刻で決める: 期限より前の取り消しなら、やり直しの prepare を記録し、
//                   期限の後なら、取り消しだけを記録する (進める側が作っている最中でも、ok を集めている間でも)。進める側は、知ったときに、
//                   記録されたやり直しがあれば、いつでも引き継ぐ
//   EXPIRE          待ちの期限が止めるもの。0 進める側が、期限で DDL を止める (作成の最中でも。M24d の形)。1 行ロックを待つ prepare だけ:
//                   期限に、まだ行ロックを待っているシャードの prepare は、その後でロックが空いても適用しない (期限で待ちを終える)。
//                   進める側が尋ねると断る。2 行ロックを待つ prepare だけで、シャードは、尋ねられた時にロックがまだあれば断る (いまの
//                   kernel.ts。期限の後でも、尋ねられる前にロックが空けば、適用する)
//   PAUSE           赤 (比べた案): 予算に、ロックを待つ時間だけを数える。進める側は、作成に掛かった時間だけ、期限を後ろへずらしてから、
//                   やり直すかを決める (DECIDE = 0 の判断に、ずらした期限を使う)
//   RESTART_BUDGET  赤 (M24 の m24_retry_red_restart の写し): 取り消しのたびに、期限を数え直す
//
// 舞台、時刻、内部の手、刻みは M24d と同じ (刻みは、内部の手がどれもできないときにだけ進む。期限 B は 2 刻み)。既定の場面は、
// 再現と同じく、行を同じシャードに置き (PLACES = 1)、再起動 1 回、別の接続の書き込みなし。置き場所 4 通りと別の接続は HEAVY にした。
//
// invariant
//   asSqlite          M24d のものを、作成に時間がある形に言い直した。
//                       - SQLITE_BUSY は、期限 (d0 + B) より前には答えず、取引が期限のうちにロックを放したときには答えない
//                       - DDL が、取引がロックを持ち続けたはずの間に確定してよいのは、その時か、その試みの全部のシャードの ok が
//                         そろった時 (作成を始めた時) に、取引が、書いたときのロックを全部失っていたときだけである (M24d のものを、
//                         ロックを得た時でも見るようにした。作成の後の commit は、取引が終わった後のことがある)
//                       - DDL は、期限の後に、行ロックを待たない: 期限より後の刻みに、進める側が、ロックを待つシャードの答えを待って
//                         いることがない (ただちに止めるときを除く)。DDL の commit は、ロックを待った後、期限より後の刻みに prepare を
//                         適用したシャードに頼らない
//                     3 つの部分を、busyInTime、okOnlyIfReleased、waitBounded と名付けた
//                     M24d の 3 つ目 (DDL は期限までに終わる) は、作成に時間があると成り立たない (SQLite でも、ロックを得た後の作成は
//                     期限に数えない)。M24d の形は asSqliteM24d として残した (写しの確かめで見る)
//   holderSurvives、faultFree、holderNotDelayed、noReblock、checkSawRows、serializable、lockProtects、preparedStays  M24d のまま
// 活性: commitLive (M24d のまま。始めた DDL は終わり、時刻は上限まで進み、送られた文は答えを得る)
module m24e_core {
  const HOLD_COMMIT: bool
  const VALIDATE_FIRST: bool
  const WOUND_COMMIT: int
  const KEEP_LOCKS: int
  const OWN_ABORTED: bool
  const NEW_ID: bool
  const WOUND_PREPARED: bool
  const BT: int
  const DECIDE: int
  const EXPIRE: int
  const PAUSE: bool
  const RESTART_BUDGET: bool
  // ---- 場面 ----
  const PLACES: int             // 0 どの置き場所も、1 行を同じシャードに、2 行を別のシャードに
  const RESTARTS_N: int
  const HAS_W: bool

  pure val P = 1
  pure val Q = 2
  pure val SHARDS = Set(1, 2)
  pure val X1 = 1
  pure val X2 = 2
  pure val ROWS = Set(1, 2)
  pure val B = 2                // DDL の期限 (busy_timeout の 5 秒) を、刻みの数で
  pure val MAXT = 4

  // いまの試み
  pure val NONE = 0
  pure val OPEN = 1
  pure val COMMITTED = 2
  pure val ABORTED = 3
  // DDL の結果
  pure val RUNNING = 0
  pure val OK = 1
  pure val BUSY = 2
  // シャードの、いまの試みについての位置 (M24c と同じ)
  pure val UNSEEN = 0
  pure val PENDING = 1
  pure val FENCED = 2
  pure val ENDED = 3
  // COMMIT の試みの、参加者の答え
  pure val A_NONE = 0
  pure val A_ASKED = 1
  pure val A_OK = 2
  pure val A_FENCE = 3
  pure val A_FINAL = 4
  // COMMIT の段
  pure val C_IDLE = 0
  pure val C_PREP = 1
  pure val C_REFUSED = 2
  // 取引が失敗した理由
  pure val WHY_DDL = 1
  pure val WHY_WRITE = 2
  pure val WHY_OWN = 3
  pure val WHY_ID = 4
  pure val WHY_AT_FENCE = 5
  // 進める側から見た、いまの試み (gone)
  pure val G_CURRENT = 0        // 進める側の試みが、Meta のいまの試みである
  pure val G_RETRY = 1          // 作成の最中に取り消された。Meta は、やり直しの prepare を記録した (進める側は、まだ知らない)
  pure val G_ABORTED = 2        // 作成の最中に取り消された。Meta は、やり直しを記録していない (DECIDE = 1 で、期限の後の取り消し)

  // ghost。M24d のものに、buildWound、woundT、learnLate、lateApply を足した。振る舞いを変えない
  type Ghost = {
    d0: int, dEnd: int, tW: int, tC: int, failWhy: Set[int], lost: Set[int], everLostAll: bool, ddlPastLost: bool, failLost: bool,
    commitFenced: bool, ownCleared: bool, delayed: bool, reblocked: bool, badCheck: bool, preparedWound: bool,
    preparedWoundHolder: bool, lostUpdate: bool, retried: bool, woundAt: Set[int], quiet: Set[int], late: Set[int],
    buildWound: bool,           // 進める側が index を作っている最中に、取引が取り消させた
    woundT: int,                // その取り消しの時刻 (-1 まだ)
    learnLate: bool,            // 進める側が、作成の最中の取り消しを、期限の刻みか、その後に知った
    lateAt: Set[int],           // いまの試みで、行ロックを待った後、期限より後の刻みに prepare を適用したシャード
    lateCommit: bool,           // DDL の commit が、そういうシャードの適用に頼った
    acqLost: bool,              // いまの試みで、全部のシャードの ok がそろった (作成を始めた) とき、取引は書いたときのロックを全部失って
                                // いた (作成の後の commit は、取引が終わった後のことがある。M24d の ddlPastLost を、ロックを得た時で見る)
  }

  var now: int
  var sh: int -> int
  // ---- DDL (M24c と同じ) ----
  var meta: int
  var dres: int
  var dstart: int
  var cur: int -> int
  var lag: int -> bool
  var acked: Set[int]
  // ---- 進める側 ----
  var bt: int                   // index を作り始めた刻み (-1 作っていない)
  var gone: int                 // 進める側から見た、いまの試み (G_CURRENT、G_RETRY、G_ABORTED)
  // ---- 取引 ----
  var pc: int
  var pend: bool
  var locks: Set[int]
  var rebased: bool
  // ---- COMMIT ----
  var cph: int
  var ans: int -> int
  var left: Set[int]
  var tried: bool
  var why: Set[int]
  // ---- 世界 ----
  var dirty: Set[int]
  var restarts: int
  var g: Ghost

  pure val noAns: int -> int = SHARDS.mapBy(_ => A_NONE)

  action initWith(a: int, b: int): bool = all {
    now' = 0, sh' = Map(X1 -> a, X2 -> b),
    meta' = NONE, dres' = RUNNING, dstart' = -1, cur' = SHARDS.mapBy(_ => UNSEEN), lag' = SHARDS.mapBy(_ => false), acked' = Set(),
    bt' = -1, gone' = G_CURRENT,
    pc' = 0, pend' = false, locks' = Set(), rebased' = false,
    cph' = C_IDLE, ans' = noAns, left' = Set(), tried' = false, why' = Set(),
    dirty' = Set(), restarts' = 0,
    g' = { d0: -1, dEnd: -1, tW: -1, tC: -1, failWhy: Set(), lost: Set(), everLostAll: false, ddlPastLost: false, failLost: false,
           commitFenced: false, ownCleared: false, delayed: false, reblocked: false, badCheck: false, preparedWound: false,
           preparedWoundHolder: false, lostUpdate: false, retried: false, woundAt: Set(), quiet: Set(), late: Set(),
           buildWound: false, woundT: -1, learnLate: false, lateAt: Set(), lateCommit: false, acqLost: false },
  }
  action init = {
    nondet a = oneOf(SHARDS)
    nondet b = oneOf(SHARDS)
    all { PLACES != 1 or a == b, PLACES != 2 or a != b, initWith(a, b) }
  }

  action keepDdl = all { meta' = meta, dres' = dres, dstart' = dstart, cur' = cur, lag' = lag, acked' = acked, bt' = bt, gone' = gone }
  action keepTxn = all { pc' = pc, pend' = pend, locks' = locks, rebased' = rebased }
  action keepCommit = all { cph' = cph, ans' = ans, left' = left, tried' = tried, why' = why }
  action keepWorld = all { dirty' = dirty, restarts' = restarts }
  action keepGhost = g' = g
  action keepEnv = all { now' = now, sh' = sh }
  action keepAdv = all { bt' = bt, gone' = gone }

  // ---- 見えるもの ----
  def deadline: int = dstart + B
  def closed: bool = meta == COMMITTED or meta == ABORTED
  def rowsAt(s: int): Set[int] = ROWS.filter(r => sh.get(r) == s)
  def written: Set[int] = if (pc == 1) Set(X1) else if (pc == 2) Set(X1, X2) else Set()
  def parts: Set[int] = written.map(r => sh.get(r))
  def claims: bool = pc == 1 or pc == 2
  def lostAllNow: bool = claims and written.subseteq(g.lost)
  def lockedAt(s: int): bool = locks.exists(r => sh.get(r) == s)
  def intentAt(s: int): bool = ans.get(s) == A_OK or left.contains(s)
  def held(s: int): bool = lockedAt(s) or intentAt(s)
  def fenced(s: int): bool = cur.get(s) == FENCED or lag.get(s)
  def openFence(s: int): bool = cur.get(s) == FENCED and meta == OPEN
  def pendingAt(s: int): bool = cur.get(s) == PENDING
  def stale(s: int): bool = cur.get(s) == ENDED and meta == COMMITTED and not(rebased)
  def nextRow: int = if (pc == 0) X1 else X2
  def nextShard: int = sh.get(nextRow)
  def blockers: Set[int] =
    (if (pc <= 1) Set(nextShard) else SHARDS.filter(s => ans.get(s) == A_FENCE)).filter(s => openFence(s))
  def seen(s: int): int = if (held(s)) PENDING else FENCED
  /** 進める側が、Meta のいまの試みの ok を集めている (index を作っていない)。 */
  def driving: bool = gone == G_CURRENT and bt < 0
  /** 作成の最後の読みの答えが返った (作成が終わった) か。時刻の地平 MAXT では、終わったとする。 */
  def buildOver: bool = bt >= 0 and (now >= bt + BT or now == MAXT)

  // ---- 内部の手ができるか。tick の条件と、手の条件の両方に、この定義だけを使う ----
  def canWrite: bool = pend and pc <= 1 and not(fenced(nextShard)) and (not(pendingAt(nextShard)) or claims)
  def canHold: bool = pend and pc == 1 and fenced(nextShard) and not(locks.contains(X2))
  def canStart: bool = pend and pc == 2 and cph == C_IDLE
  def canPrep(s: int): bool =
    cph == C_PREP and ans.get(s) == A_ASKED and not(lag.get(s)) and not(cur.get(s) == FENCED and meta != OPEN)
  def canDecide: bool = cph == C_PREP and SHARDS.forall(s => ans.get(s) != A_ASKED)
  def canWound: bool = and {
    meta == OPEN, pend, claims, blockers != Set(),
    if (pc <= 1) locks.contains(X2) else (cph == C_REFUSED and WOUND_COMMIT == 1),
    WOUND_PREPARED or acked != SHARDS,
  }
  def canRetryCommit: bool = cph == C_REFUSED and WOUND_COMMIT != 0 and blockers == Set()
  def canGiveUp: bool =
    cph == C_REFUSED and (WOUND_COMMIT == 0 or (WOUND_COMMIT == 1 and meta == OPEN and blockers != Set() and not(WOUND_PREPARED)
                                                 and acked == SHARDS))
  def canClear(s: int): bool = left.contains(s)
  def canSee(s: int): bool = meta == OPEN and cur.get(s) == UNSEEN and not(lag.get(s))
  // EXPIRE = 1: 期限に、まだロックを待っていたシャードは、その後でロックが空いても適用しない
  def canApplyPrep(s: int): bool = meta == OPEN and cur.get(s) == PENDING and not(held(s)) and (EXPIRE != 1 or now < deadline)
  def canApplyEnd(s: int): bool = closed and cur.get(s) != ENDED and not(lag.get(s))
  def canApplyLag(s: int): bool = lag.get(s)
  // ok は、進める側の prepared の問いへの答え。進める側が、いまの試みの ok を集めているときだけ
  def canAck(s: int): bool = meta == OPEN and cur.get(s) == FENCED and not(acked.contains(s)) and driving
  def canStartBuild: bool = BT > 0 and dres == RUNNING and meta == OPEN and driving and acked == SHARDS
  def canCommitDdl: bool = and {
    dres == RUNNING, meta == OPEN, gone == G_CURRENT, acked == SHARDS,
    if (BT == 0) now <= deadline else buildOver,                    // 作成の後の commit は、待ちの期限では止めない (lease の下)
  }
  // 作成の最中なら、ページの間の確かめか、最後の読みの答えで知る。ok を集めている間なら、次の prepared の答えで、すぐに知る
  def canLearn: bool = dres == RUNNING and gone != G_CURRENT
  def canLearnNow: bool = canLearn and (bt < 0 or buildOver)
  // 期限で DDL を止める。EXPIRE = 0 は、どの段でも (M24d)。1 と 2 は、進める側が、行ロックを待つシャードの ok を待っているときだけ
  def canExpire: bool = and {
    dres == RUNNING, now >= deadline,
    if (EXPIRE == 0) meta != NONE
    else and {
      meta == OPEN, driving,
      if (EXPIRE == 1) SHARDS.exists(s => cur.get(s) == PENDING) else SHARDS.exists(s => cur.get(s) == PENDING and held(s)),
    },
  }
  def urgent: bool = or {
    canWrite, canHold, canStart, canDecide, canWound, canRetryCommit, canGiveUp, canCommitDdl, canExpire, canStartBuild, canLearnNow,
    SHARDS.exists(s => canPrep(s) or canClear(s) or canSee(s) or canApplyPrep(s) or canApplyEnd(s) or canApplyLag(s) or canAck(s)),
  }

  // ---- 利用者 ----
  action issue = all {
    not(pend), pc <= 2,
    pend' = true, pc' = pc, locks' = locks, rebased' = rebased,
    g' = { ...g, tW: if (pc == 0) now else g.tW, tC: if (pc == 2) now else g.tC },
    keepDdl, keepCommit, keepWorld, keepEnv,
  }
  action startDdl = all {
    meta == NONE, now + B <= MAXT,
    meta' = OPEN, dres' = RUNNING, dstart' = now, cur' = cur, lag' = lag, acked' = acked, keepAdv,
    g' = { ...g, d0: now },
    keepTxn, keepCommit, keepWorld, keepEnv,
  }
  action tick = all {
    now < MAXT, not(urgent),
    now' = now + 1, sh' = sh,
    g' = { ...g, delayed: g.delayed or (pend and claims) },
    keepDdl, keepTxn, keepCommit, keepWorld,
  }

  // ---- 故障と、別の接続 (M24d のまま) ----
  action restart(s: int): bool = all {
    restarts < RESTARTS_N, cph != C_PREP,
    val gone2 = locks.intersect(rowsAt(s))
    val lost2 = g.lost.union(gone2.intersect(written))
    all {
      locks' = locks.exclude(gone2), restarts' = restarts + 1,
      g' = { ...g, lost: lost2, everLostAll: g.everLostAll or (claims and written.subseteq(lost2)), woundAt: g.woundAt.exclude(Set(s)),
             quiet: g.quiet.exclude(Set(s)) },
    },
    pc' = pc, pend' = pend, rebased' = rebased, dirty' = dirty,
    keepDdl, keepCommit, keepEnv,
  }
  action otherWrite(r: int): bool = all {
    HAS_W, written.contains(r), not(dirty.contains(r)), not(locks.contains(r)), not(intentAt(sh.get(r))),
    not(lag.get(sh.get(r))), cur.get(sh.get(r)) == UNSEEN or cur.get(sh.get(r)) == ENDED,
    dirty' = dirty.union(Set(r)), restarts' = restarts,
    keepDdl, keepTxn, keepCommit, keepGhost, keepEnv,
  }

  // ---- 取引: 書き込みの文 (M24d のまま) ----
  action write = all {
    canWrite,
    val s = nextShard
    all {
      if (stale(s) and pc == 0) all {
        rebased' = true, pc' = pc, pend' = pend, locks' = locks, g' = g,
      } else if (stale(s)) all {
        pc' = 4, pend' = false, locks' = Set(), rebased' = rebased,
        g' = { ...g, failWhy: Set(WHY_DDL), failLost: lostAllNow },
      } else all {
        pc' = pc + 1, pend' = false, locks' = locks.union(Set(nextRow)), rebased' = rebased,
        g' = { ...g, late: if (dres == RUNNING and acked.contains(s)) g.late.union(Set(s)) else g.late },
      },
      keepDdl, keepCommit, keepWorld, keepEnv,
    }
  }
  action holdAtFence = all {
    canHold,
    locks' = locks.union(Set(X2)), pc' = pc, pend' = pend, rebased' = rebased,
    g' = { ...g, quiet: g.quiet.union(Set(nextShard)) },
    keepDdl, keepCommit, keepWorld, keepEnv,
  }
  // WOUND (M24d)。作成の最中 (bt >= 0) なら、進める側は知らない (gone)。DECIDE = 1 では、期限の後の取り消しに、Meta はやり直しを記録しない
  // (Meta は進める側の段を知らないので、ok を集めている間の取り消しでも同じ。進める側は、次の問いの答えで知る)
  action wound = all {
    canWound,
    val building = bt >= 0
    val noRetry = DECIDE == 1 and now >= deadline
    all {
      if (noRetry) all {
        meta' = ABORTED, cur' = cur, lag' = lag, acked' = acked, gone' = G_ABORTED,
      } else all {
        meta' = OPEN,
        cur' = SHARDS.mapBy(s => if (cur.get(s) == PENDING) PENDING else UNSEEN),
        lag' = SHARDS.mapBy(s => lag.get(s) or cur.get(s) == FENCED),
        acked' = Set(), gone' = if (building) G_RETRY else gone,
      },
      dres' = dres, dstart' = if (RESTART_BUDGET) now else dstart, bt' = bt,
      g' = { ...g, late: Set(), retried: true,
             reblocked: g.reblocked or blockers.exists(s => g.woundAt.contains(s)),
             woundAt: g.woundAt.union(blockers.intersect(g.quiet)),
             preparedWound: g.preparedWound or acked == SHARDS,
             preparedWoundHolder: g.preparedWoundHolder or (acked == SHARDS and not(lostAllNow)),
             buildWound: g.buildWound or building, woundT: if (building) now else g.woundT, lateAt: Set(), acqLost: false },
      cph' = C_IDLE, ans' = noAns, left' = left, tried' = tried, why' = Set(),
      keepTxn, keepWorld, keepEnv,
    }
  }

  // ---- 取引: COMMIT (M24d のまま) ----
  action startCommit = all {
    canStart,
    if (tried and not(NEW_ID)) all {
      pc' = 4, pend' = false, locks' = Set(), cph' = cph, ans' = ans, why' = why,
      g' = { ...g, failWhy: Set(WHY_ID), failLost: lostAllNow },
    } else all {
      pc' = pc, pend' = pend, locks' = locks, cph' = C_PREP, why' = Set(), g' = g,
      ans' = SHARDS.mapBy(s => if (parts.contains(s)) A_ASKED else A_NONE),
    },
    rebased' = rebased, left' = left, tried' = tried,
    keepDdl, keepWorld, keepEnv,
  }
  action prep(s: int): bool = all {
    canPrep(s),
    val own = left.contains(s)
    val mine = rowsAt(s).intersect(written)
    val changed = mine.intersect(dirty) != Set()
    val fence = openFence(s)
    val out = if (own and not(OWN_ABORTED)) (A_FINAL, Set(WHY_OWN))
              else if (stale(s)) (A_FINAL, Set(WHY_DDL))
              else if (fence and VALIDATE_FIRST and changed) (A_FINAL, Set(WHY_WRITE, WHY_AT_FENCE))
              else if (fence) (A_FENCE, Set())
              else if (changed) (A_FINAL, Set(WHY_WRITE))
              else (A_OK, Set())
    all {
      ans' = ans.set(s, out._1),
      why' = why.union(out._2),
      left' = if (own and OWN_ABORTED) left.exclude(Set(s)) else left,
      locks' = if (out._1 == A_FENCE and HOLD_COMMIT) locks.union(mine)
               else if (out._1 == A_OK and KEEP_LOCKS != 1) locks.exclude(mine)
               else locks,
      g' = { ...g, commitFenced: g.commitFenced or out._1 == A_FENCE, ownCleared: g.ownCleared or (own and out._1 == A_OK),
             quiet: if (out._1 == A_FENCE) g.quiet.union(Set(s)) else g.quiet },
      cph' = cph, tried' = tried, pc' = pc, pend' = pend, rebased' = rebased,
      keepDdl, keepWorld, keepEnv,
    }
  }
  action decide = all {
    canDecide,
    val oks = SHARDS.filter(s => ans.get(s) == A_OK)
    val final = SHARDS.exists(s => ans.get(s) == A_FINAL)
    val fenceOnly = not(final) and SHARDS.exists(s => ans.get(s) == A_FENCE)
    all {
      if (final) all {
        pc' = 4, pend' = false, locks' = Set(), cph' = C_IDLE, ans' = noAns, left' = left.union(oks), tried' = true,
        g' = { ...g, failWhy: why, failLost: lostAllNow },
      } else if (fenceOnly) all {
        pc' = pc, pend' = pend, locks' = locks, cph' = C_REFUSED, left' = left.union(oks), tried' = true, g' = g,
        ans' = SHARDS.mapBy(s => if (ans.get(s) == A_FENCE) A_FENCE else A_NONE),
      } else all {
        pc' = 3, pend' = false, locks' = Set(), cph' = C_IDLE, ans' = noAns, left' = left, tried' = tried,
        g' = { ...g, late: if (dres == RUNNING) g.late.union(parts.intersect(acked)) else g.late,
               lostUpdate: g.lostUpdate or written.intersect(dirty) != Set() },
      },
      why' = why, rebased' = rebased,
      keepDdl, keepWorld, keepEnv,
    }
  }
  action retryCommit = all {
    canRetryCommit,
    cph' = C_IDLE, ans' = noAns, left' = left, tried' = tried, why' = Set(),
    keepDdl, keepTxn, keepWorld, keepGhost, keepEnv,
  }
  action giveUp = all {
    canGiveUp,
    pc' = 4, pend' = false, locks' = Set(), rebased' = rebased,
    g' = { ...g, failWhy: Set(WHY_DDL), failLost: lostAllNow },
    cph' = C_IDLE, ans' = noAns, left' = left, tried' = tried, why' = why,
    keepDdl, keepWorld, keepEnv,
  }
  action clear(s: int): bool = all {
    canClear(s),
    left' = left.exclude(Set(s)), cph' = cph, ans' = ans, tried' = tried, why' = why,
    locks' = if (KEEP_LOCKS == 2) locks.union(rowsAt(s).intersect(written)) else locks,
    pc' = pc, pend' = pend, rebased' = rebased,
    keepDdl, keepWorld, keepGhost, keepEnv,
  }

  // ---- 進める側 ----
  // 全部のシャードの ok を集めた。index を作り始める (BT 刻み。待ちの期限では止めない)
  action startBuild = all {
    canStartBuild,
    bt' = now, gone' = gone, meta' = meta, dres' = dres, dstart' = dstart, cur' = cur, lag' = lag, acked' = acked,
    g' = { ...g, acqLost: lostAllNow },
    keepTxn, keepCommit, keepWorld, keepEnv,
  }
  action commitDdl = all {
    canCommitDdl,
    meta' = COMMITTED, dres' = OK, dstart' = dstart, cur' = cur, lag' = lag, acked' = acked, bt' = -1, gone' = gone,
    g' = { ...g, dEnd: now, badCheck: g.badCheck or g.late != Set(), ddlPastLost: lostAllNow or g.acqLost,
           lateCommit: g.lateCommit or g.lateAt != Set() },
    keepTxn, keepCommit, keepWorld, keepEnv,
  }
  // 進める側が、作成の最中の取り消しを知る (ページの間の確かめか、最後の読みの答え)。やり直すなら、Meta の記録したやり直しを引き継いで、
  // その ok を集める。やり直さないなら、記録されたやり直しも取り消し、SQLITE_BUSY で失敗する
  action learn = all {
    canLearn,
    val ds = if (PAUSE and bt >= 0) dstart + (now - bt) else dstart       // PAUSE: 作成に掛かった時間を、予算に数えない
    val retry = gone == G_RETRY and (DECIDE == 1 or now < ds + B)
    all {
      bt' = -1, gone' = G_CURRENT, dstart' = ds,
      if (retry) all { meta' = meta, dres' = dres, g' = { ...g, learnLate: g.learnLate or now >= g.d0 + B } }
      else all { meta' = if (meta == OPEN) ABORTED else meta, dres' = BUSY, g' = { ...g, dEnd: now, learnLate: g.learnLate or now >= g.d0 + B } },
      cur' = cur, lag' = lag, acked' = acked,
      keepTxn, keepCommit, keepWorld, keepEnv,
    }
  }
  action expire = all {
    canExpire,
    meta' = if (meta == OPEN) ABORTED else meta, dres' = BUSY, dstart' = dstart, cur' = cur, lag' = lag, acked' = acked,
    bt' = -1, gone' = G_CURRENT,
    g' = { ...g, dEnd: now },
    keepTxn, keepCommit, keepWorld, keepEnv,
  }
  // ---- シャード ----
  action see(s: int): bool = all {
    canSee(s),
    cur' = cur.set(s, seen(s)), meta' = meta, dres' = dres, dstart' = dstart, lag' = lag, acked' = acked, keepAdv,
    keepTxn, keepCommit, keepWorld, keepGhost, keepEnv,
  }
  action applyPrep(s: int): bool = all {
    canApplyPrep(s),
    cur' = cur.set(s, FENCED), meta' = meta, dres' = dres, dstart' = dstart, lag' = lag, acked' = acked, keepAdv,
    g' = { ...g, lateAt: if (now > g.d0 + B) g.lateAt.union(Set(s)) else g.lateAt },
    keepTxn, keepCommit, keepWorld, keepEnv,
  }
  action applyEnd(s: int): bool = all {
    canApplyEnd(s),
    cur' = cur.set(s, ENDED), meta' = meta, dres' = dres, dstart' = dstart, lag' = lag, acked' = acked, keepAdv,
    keepTxn, keepCommit, keepWorld, keepGhost, keepEnv,
  }
  action applyLag(s: int): bool = all {
    canApplyLag(s),
    lag' = lag.set(s, false),
    cur' = if (meta == OPEN and cur.get(s) == UNSEEN) cur.set(s, seen(s)) else cur,
    meta' = meta, dres' = dres, dstart' = dstart, acked' = acked, keepAdv,
    keepTxn, keepCommit, keepWorld, keepGhost, keepEnv,
  }
  action ack(s: int): bool = all {
    canAck(s),
    acked' = acked.union(Set(s)), meta' = meta, dres' = dres, dstart' = dstart, cur' = cur, lag' = lag, keepAdv,
    keepTxn, keepCommit, keepWorld, keepGhost, keepEnv,
  }

  action step = any {
    issue, startDdl, tick, write, holdAtFence, wound, startCommit, decide, retryCommit, giveUp, commitDdl, expire, startBuild, learn,
    { nondet s = oneOf(SHARDS) any { restart(s), prep(s), clear(s), see(s), applyPrep(s), applyEnd(s), applyLag(s), ack(s) } },
    { nondet r = oneOf(ROWS) otherWrite(r) },
  }

  // ---- 不変条件 -------------------------------------------------------------
  def D0: int = g.d0 + B
  def heldThrough: bool = g.tW >= 0 and g.tW < g.d0 and not(g.tC >= 0 and g.tC <= D0)
  def releasedInTime: bool = not(g.tW >= 0 and g.tW <= g.d0) or (g.tC >= 0 and g.tC < D0)
  /** 期限より後の刻みに、進める側が、行ロックを待つシャードの ok を待っている (ただちに止めるときを除く)。 */
  def waitingPastD0: bool = and {
    dres == RUNNING, now > D0, meta == OPEN, driving, SHARDS.exists(s => cur.get(s) == PENDING), not(canExpire),
  }
  // asSqlite の 3 つの部分。赤は、どの部分で破れるかを、名前で確かめる
  val busyInTime = g.d0 < 0 or dres != BUSY or (g.dEnd >= D0 and not(releasedInTime))
  val okOnlyIfReleased = g.d0 < 0 or dres != OK or not(heldThrough) or g.ddlPastLost
  val waitBounded = g.d0 < 0 or (not(waitingPastD0) and not(g.lateCommit))
  val asSqlite = and { busyInTime, okOnlyIfReleased, waitBounded }
  val asSqliteM24d = g.d0 < 0 or and {
    dres != BUSY or (g.dEnd >= D0 and not(releasedInTime)),
    dres != OK or not(heldThrough) or g.ddlPastLost,
    not(dres == RUNNING and now > D0),
  }
  val holderSurvives = pc != 4 or g.failWhy.contains(WHY_WRITE) or (g.failWhy == Set(WHY_DDL) and g.failLost)
  val faultFree = restarts > 0 or (pc != 4 and not(g.commitFenced))
  val holderNotDelayed = not(g.delayed)
  val noReblock = not(g.reblocked)
  val checkSawRows = not(g.badCheck)
  val serializable = not(g.lostUpdate)
  val lockProtects = locks.intersect(dirty) == Set()
  val preparedStays = not(g.preparedWoundHolder)
  val buildSafe = and {
    asSqlite, holderSurvives, faultFree, holderNotDelayed, noReblock, checkSawRows, serializable, lockProtects, preparedStays,
  }
  // 写しの確かめ: M24d の commitSafe (asSqlite は M24d の形)
  val commitSafe = and {
    asSqliteM24d, holderSurvives, faultFree, holderNotDelayed, noReblock, checkSawRows, serializable, lockProtects, preparedStays,
  }

  // ---- witness ----
  def strictHolder: bool = g.tW >= 0 and g.tW < g.d0
  // 問題 67 の形を、直した後で。index の作成の最中に、期限より前に取り消され、進める側は期限の後に知り、やり直して確定する。取引は
  // 期限のうちに確定している
  val witnessBuildWoundCommit = not(g.buildWound and g.woundT < D0 and g.learnLate and dres == OK and pc == 3 and strictHolder
                                    and g.tC >= 0 and g.tC < D0)
  // 作成の最中の、期限より前の取り消しの後、取引が期限を過ぎてロックを持ち、DDL は SQLITE_BUSY になる
  val witnessBuildWoundBusy = not(g.buildWound and g.woundT < D0 and dres == BUSY and heldThrough)
  // 期限の後の取り消し。やり直さず、DDL は SQLITE_BUSY になる
  val witnessWoundAfterDeadline = not(g.buildWound and g.woundT >= D0 and dres == BUSY and heldThrough)
  // 作成が期限より長く掛かり、取り消されずに、期限の後に確定する
  val witnessLongBuild = not(not(g.retried) and dres == OK and g.dEnd > D0)

  // ---- 活性 -----------------------------------------------------------------
  val vars = (now, sh, meta, dres, dstart, cur, lag, acked, bt, gone, pc, pend, locks, rebased, cph, ans, left, tried, why, dirty,
              restarts, g)
  temporal fairness = and {
    weakFair(write, vars), weakFair(holdAtFence, vars), weakFair(wound, vars), weakFair(startCommit, vars), weakFair(decide, vars),
    weakFair(retryCommit, vars), weakFair(giveUp, vars), weakFair(commitDdl, vars), weakFair(expire, vars), weakFair(tick, vars),
    weakFair(startBuild, vars), weakFair(learn, vars),
    weakFair(prep(P), vars), weakFair(prep(Q), vars), weakFair(clear(P), vars), weakFair(clear(Q), vars),
    weakFair(see(P), vars), weakFair(see(Q), vars), weakFair(applyPrep(P), vars), weakFair(applyPrep(Q), vars),
    weakFair(applyEnd(P), vars), weakFair(applyEnd(Q), vars), weakFair(applyLag(P), vars), weakFair(applyLag(Q), vars),
    weakFair(ack(P), vars), weakFair(ack(Q), vars),
  }
  temporal commitLive = fairness implies and {
    always((g.d0 >= 0 and dres == RUNNING) implies eventually(dres != RUNNING)),
    eventually(now == MAXT),
    always(pend implies eventually(not(pend))),
  }
}

// ---- 写しの確かめ: 作成に時間がなく (BT = 0)、M24d の決めた規則と場面。m24d_green と同じ状態数になる ---------------------------------
module m24e_calib {
  import m24e_core(HOLD_COMMIT = true, VALIDATE_FIRST = true, WOUND_COMMIT = 1, KEEP_LOCKS = 1, OWN_ABORTED = true, NEW_ID = true,
                   WOUND_PREPARED = true, BT = 0, DECIDE = 0, EXPIRE = 0, PAUSE = false, RESTART_BUDGET = false,
                   PLACES = 0, RESTARTS_N = 1, HAS_W = true).*
}

// ---- 決めた規則 (案): 取り消しの時刻で、やり直すかを決める。期限は、行ロックを待つ prepare だけを止め、期限で待ちを終える --------------
// 作成は 3 刻み (期限の 2 刻みより長い。再現の 6 秒と 5 秒)
module m24e_green {
  import m24e_core(HOLD_COMMIT = true, VALIDATE_FIRST = true, WOUND_COMMIT = 1, KEEP_LOCKS = 1, OWN_ABORTED = true, NEW_ID = true,
                   WOUND_PREPARED = true, BT = 3, DECIDE = 1, EXPIRE = 1, PAUSE = false, RESTART_BUDGET = false,
                   PLACES = 1, RESTARTS_N = 1, HAS_W = false).*
  // 再現の順序 (test/open/build-withdrawn-past-its-wait.test.ts の COMMIT の形)。取引が x1 と x2 を書き、P が再起動してロックを全部
  // 失う。DDL は、どのシャードにもロックがないので、すぐに index を作り始める。取引の COMMIT (期限より前) が、P の書き込み禁止に
  // 当たり、取り消させて確定する。進める側は、作成の終わり (期限の後) に知り、記録されたやり直しを引き継いで、確定する
  run buildWithdrawnTest =
    initWith(P, P).then(issue).then(write).then(issue).then(write).then(tick)
        .then(restart(P))
        .expect(locks == Set() and lostAllNow)
        .then(startDdl).then(see(P)).then(see(Q)).then(ack(P)).then(ack(Q)).then(startBuild)
        .then(tick).then(issue).then(startCommit).then(prep(P))
        .expect(ans.get(P) == A_FENCE and locks == Set(X1, X2))
        .then(decide).then(wound)
        .expect(gone == G_RETRY and meta == OPEN and g.woundT == 2 and D0 == 3)
        .then(applyLag(P)).then(applyLag(Q))
        .expect(cur.get(P) == PENDING and cur.get(Q) == FENCED)
        .then(startCommit).then(prep(P)).then(decide)
        .expect(pc == 3 and g.tC == 2)
        .then(applyPrep(P)).then(tick).then(tick)
        .expect(now == 4 and canLearnNow)
        .then(learn).then(ack(P)).then(ack(Q)).then(startBuild).then(commitDdl)
        .expect(dres == OK and g.learnLate and buildSafe)
}
// 同じ規則で、作成が期限より短い (1 刻み)
module m24e_green_short {
  import m24e_core(HOLD_COMMIT = true, VALIDATE_FIRST = true, WOUND_COMMIT = 1, KEEP_LOCKS = 1, OWN_ABORTED = true, NEW_ID = true,
                   WOUND_PREPARED = true, BT = 1, DECIDE = 1, EXPIRE = 1, PAUSE = false, RESTART_BUDGET = false,
                   PLACES = 1, RESTARTS_N = 1, HAS_W = false).*
}
// 同じ規則で、置き場所 4 通りと、別の接続の書き込み
module m24e_green_wide {
  import m24e_core(HOLD_COMMIT = true, VALIDATE_FIRST = true, WOUND_COMMIT = 1, KEEP_LOCKS = 1, OWN_ABORTED = true, NEW_ID = true,
                   WOUND_PREPARED = true, BT = 3, DECIDE = 1, EXPIRE = 1, PAUSE = false, RESTART_BUDGET = false,
                   PLACES = 0, RESTARTS_N = 1, HAS_W = true).*
}

// ---- 赤 ----
// いまのコード: 進める側が、知った時刻で決め、シャードは、尋ねられた時にロックがあれば断る
module m24e_red_today {
  import m24e_core(HOLD_COMMIT = true, VALIDATE_FIRST = true, WOUND_COMMIT = 1, KEEP_LOCKS = 1, OWN_ABORTED = true, NEW_ID = true,
                   WOUND_PREPARED = true, BT = 3, DECIDE = 0, EXPIRE = 2, PAUSE = false, RESTART_BUDGET = false,
                   PLACES = 1, RESTARTS_N = 1, HAS_W = false).*
  // m24e_green の再現の順序を、いまのコードで。進める側は、作成の終わり (刻み 4) に取り消しを知り、期限 (刻み 3) を過ぎているので
  // やり直さない。取引は刻み 2 に確定していた
  run todayTest =
    initWith(P, P).then(issue).then(write).then(issue).then(write).then(tick)
        .then(restart(P)).then(startDdl).then(see(P)).then(see(Q)).then(ack(P)).then(ack(Q)).then(startBuild)
        .then(tick).then(issue).then(startCommit).then(prep(P)).then(decide).then(wound)
        .then(applyLag(P)).then(applyLag(Q)).then(startCommit).then(prep(P)).then(decide)
        .then(applyPrep(P)).then(tick).then(tick).then(learn)
        .expect(dres == BUSY and pc == 3 and g.tC == 2 and not(busyInTime))
}
// 決めた規則から DECIDE を外す (知った時刻で決める)。期限より前の取り消しを、期限の後に知ると、やり直さない
module m24e_red_learn_time {
  import m24e_core(HOLD_COMMIT = true, VALIDATE_FIRST = true, WOUND_COMMIT = 1, KEEP_LOCKS = 1, OWN_ABORTED = true, NEW_ID = true,
                   WOUND_PREPARED = true, BT = 3, DECIDE = 0, EXPIRE = 1, PAUSE = false, RESTART_BUDGET = false,
                   PLACES = 1, RESTARTS_N = 1, HAS_W = false).*
}
// 決めた規則から、期限で待ちを終えることを外す (いまのシャード)。期限の後、尋ねられる前にロックが空くと、やり直しの prepare を適用する
module m24e_red_lazy {
  import m24e_core(HOLD_COMMIT = true, VALIDATE_FIRST = true, WOUND_COMMIT = 1, KEEP_LOCKS = 1, OWN_ABORTED = true, NEW_ID = true,
                   WOUND_PREPARED = true, BT = 3, DECIDE = 1, EXPIRE = 2, PAUSE = false, RESTART_BUDGET = false,
                   PLACES = 1, RESTARTS_N = 1, HAS_W = false).*
}
// 待ちの期限が、作成も止める (EXPIRE = 0。M24d の形)。期限より長い作成は、ロックを持つ取引がなくても SQLITE_BUSY になる
module m24e_red_cut_build {
  import m24e_core(HOLD_COMMIT = true, VALIDATE_FIRST = true, WOUND_COMMIT = 1, KEEP_LOCKS = 1, OWN_ABORTED = true, NEW_ID = true,
                   WOUND_PREPARED = true, BT = 3, DECIDE = 1, EXPIRE = 0, PAUSE = false, RESTART_BUDGET = false,
                   PLACES = 1, RESTARTS_N = 1, HAS_W = false).*
}
// 比べた案: 予算に、ロックを待つ時間だけを数える (作成の時間だけ期限をずらす)。期限の後の取り消しでもやり直し、取引が期限を過ぎて
// ロックを持ったのに、DDL が確定する
module m24e_red_pause {
  import m24e_core(HOLD_COMMIT = true, VALIDATE_FIRST = true, WOUND_COMMIT = 1, KEEP_LOCKS = 1, OWN_ABORTED = true, NEW_ID = true,
                   WOUND_PREPARED = true, BT = 3, DECIDE = 0, EXPIRE = 1, PAUSE = true, RESTART_BUDGET = false,
                   PLACES = 1, RESTARTS_N = 1, HAS_W = false).*
}
// M24 の m24_retry_red_restart の写し: 取り消しのたびに期限を数え直す。言い直した asSqlite も、これを見つける。場面と、やり直しの判断は
// M24 の赤と同じ (行は 2 つのシャード、再起動なし、作成に時間なし、Meta はいつもやり直しを記録する: DECIDE = 0)。DECIDE = 1 では、
// やり直す取り消しは期限より前に限られ、数え直した期限は、期限の 1 刻み後までしか延びない。そこでは期限の切れが同じ刻みに来るので、
// 刻みの粒度では、期限の後の待ちとして見えない
module m24e_red_restart {
  import m24e_core(HOLD_COMMIT = true, VALIDATE_FIRST = true, WOUND_COMMIT = 1, KEEP_LOCKS = 1, OWN_ABORTED = true, NEW_ID = true,
                   WOUND_PREPARED = true, BT = 0, DECIDE = 0, EXPIRE = 1, PAUSE = false, RESTART_BUDGET = true,
                   PLACES = 0, RESTARTS_N = 0, HAS_W = false).*
}
