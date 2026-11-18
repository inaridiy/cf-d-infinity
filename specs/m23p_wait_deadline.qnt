// -*- mode: Bluespec; -*-
// M23p (2/3): 文の期限と、入口の尋ね直し (未解決の問題 37 の続き。Worker 側の残りの実装の後に残った問い)
//
// 2026-11-18 に書いた。実装より先に書いたモデルである。問いは docs/design-refresh-across-move.md の「Worker 側の残りの実装 (2026-11-18)」の
// 「モデルが要る問い」の 1、2、3、4、6 で、答えは同じ文書の「期限と入口の尋ね直し (2026-11-18)」にある。5 は M23o が答えた。
//
// M23p は、3 つのファイルからなる。検査の 1 回の起動は、ファイルの全部のモジュールを読むので、中心のモジュールごとに分けた。
//   m23p_enter_reask.qnt    m23p_enter_core  問い 6 の安全性。M23g の写しに、入口が、戻る移動のまだ届いていないグループに当たる形を足した。
//   m23p_wait_deadline.qnt  m23p_wait_core   問い 2、3、4 と、問い 6 の上限。M23m の写しに、受け取り中の子の待ちの回数 (MOVE_WAITS)、
//                                            シャードの中の尋ね直し、期限で待ちを切る形、悲観の書き込みの行ロック、autocommit の書き込み、
//                                            COMMIT の試み (2PC) を足した。
//   m23p_commit_resend.qnt  m23p_id_core     問い 1。M17 の baton の使い回しに、範囲の移動で断られた確定のやり直し (試みごとの 2PC の ID) と、
//                                            COMMIT の全体の再送 (別の Worker が、同じ baton から、試みを 0 から数え直す) を足した。
// このファイルは 2 つ目 である。
//
// 写したモデルの、足した条件を外した形 (calib) は、もとのモデルと同じ状態数になる (README の M23p の節)。

// =====================================================================================================================================
// 問い 2、3、4 と、問い 6 の上限: 文の期限と、シャードの中の待ち (M23m の写し)
//
// M23m の期限は、応答を待つ間と、受け取り中の子に待たされる間にも掛かり、期限の後に届いた答えは使わない (expire)。実装は、断りの後に
// やり直すかを決めるところ (Txn.retryMove、Txn.retryCommit、Db.attemptStatement) でだけ期限を見る。シャードの中の待ち (受け取り中の
// 子の waitForReceive は MOVE_WAITS 回まで、入口の尋ね直しは REASKS 回まで) の間、Worker は答えを待ち続ける。
//
// 足した条件 (どれも、M23m の形の値では、M23m と同じ振る舞いになる)。
//   KIND       文の種類。0 取引の全表の読み (M23m の文)。1 悲観の取引の書き込み (答えるときに、シャードが行ロックを取り、Worker は答えの
//              書き込みを溜める)。2 autocommit の 1 シャードの書き込み (答えるときに、シャードが適用する)。3 取引の COMMIT (2PC の試み。下)。
//              4 複数のシャードに書く autocommit の文 (中の取引の文と、中の確定。外の文の期限を分け合う)
//   CUT        期限で、何を切るか。0 実装: 期限は、断りの後にやり直すかを決めるところでだけ見る。1 M23m の形: Worker が、期限に、
//              待っている要求を捨てて SQLITE_BUSY で終える (捨てた要求は、シャードでは続く)。2 シャードの期限: 要求が期限 (残りの時間) を
//              運び、シャードは、期限が来たら、待ち (受け取り中の子の待ちと、前の持ち主への尋ね) を終えて、移動による断り (migrating) で
//              答える。Worker は、どの要求の答えも待つ
//   MW         受け取り中の子が、1 つの要求を待たせる回数 (MOVE_WAITS)。超えたら migrating で断る。-1 は上限なし
//   ASKS       シャードは、前の持ち主に尋ねてから、入口に入る (不変条件 B と D)。尋ねている間に範囲が出て行って戻ると、入口が尋ね直させる
//   NA         入口が、受け取り中の届いていないグループに当たった。0 いまのコード (group not arrived の競合)。1 到着の待ちから尋ね直す。
//              2 待たずに、すぐに尋ね直す (anchor の driveStep と、DROP の前の確かめ unchangedStep の Reask の道の形)
//   RX         1 つの要求が尋ね直す回数 (REASKS)。-1 は上限なし。OVER は、超えたときの答え: 0 いまのコード (競合)、1 migrating
//   LATE       赤: Worker が、捨てた要求の遅れた答えを使う (悲観の書き込みの答えを溜める)
//   REG_SEND   Worker は、ロックを取る要求を送る前に、そのシャードを unlock の宛先に数える。false はいまのコード (Txn.dml は、答えで数える)
//   OWN、NEWID COMMIT の試みの、M24d の OWN_ABORTED と NEW_ID
//   SHARED     KIND 4: 中の確定は、外の文の期限を分け合う。false は、中の確定が、自分の期限 (始めてから B 刻み) を持つ
//   COUNTED    KIND 4 の赤: 範囲の移動による断りを、外の文の競合のやり直しの回数 (retries。モデルでは CONF) に数える
//
// COMMIT の試み (KIND 3 と、KIND 4 の中の確定)。参加者は、動く範囲の持ち主 (要求の宛先で、anchor) と、動かないシャード P である。
// anchor は、自分の待ちと尋ねを済ませてから、P に prepare を送り、P の答えの後で、自分の入口に入る (kernel.ts の driveStep)。
// anchor が範囲の移動で断れば、中止を記録して Worker に答え、P の intent を消す abort は後から届く (abortLand)。やり直しの試みの
// prepare が、P で、その intent に当たる。OWN なら数えずに消し、そうでなければ intent on の競合で断る。NEWID でなければ、やり直しは
// 同じ ID になり、anchor は、記録した中止を答える (conflict: aborted)。
//
// 時刻、移動、網は M23m と同じである。MAXT は場面の定数にした。取引は、文の後に終わる (txnEnd: 取引の unlock は、Worker が数えた
// シャードにだけ届く)。
//
// invariant (M23m の noRouteFailure、busyOnlyAtDeadline、busyNeedsMove に足したもの)
//   noRouteFailure     M23m のもの。ほかの接続は書かないので、競合 (CONFLICT) も、範囲の移動だけが起こしたものである。それも数える
//   busyNoEffect       SQLITE_BUSY で終わった文は、何も効かせていない (溜めた書き込みも、適用した autocommit の書き込みも、確定した試みもない)。
//                      SQLite の SQLITE_BUSY と同じである
//   noOrphanLock       取引が終わった後に、取引の行ロックが残らない (lease の期限を待たずに)
//   retriesInDeadline  Worker は、文の期限 (外の文のもの) が来た後に、やり直しを決めない
//   endsByDeadline     文は、期限の刻みを越えて続かない (網が要求を遅らせない場面で)
// temporal
//   stmtEnds           文は、いつか答えるか、失敗する
// =====================================================================================================================================
module m23p_wait_core {
  const KIND: int
  const CUT: int
  const MW: int
  const ASKS: bool
  const NA: int
  const RX: int
  const OVER: int
  const LATE: bool
  const REG_SEND: bool
  const OWN: bool
  const NEWID: bool
  const SHARED: bool
  const COUNTED: bool
  const CONF: int
  // ---- M23m の場面 ----
  const WAIT_CHILD: bool
  const MOVE_RATE: bool
  const K: int
  const DELAY: bool
  const PULL_TICKS: int
  const MAXT: int
  const MAXMOVES: int           // 文の間に始まる移動の数の上限。-1 は上限なし (数えない)

  pure val A = 1
  pure val B = 2                // 期限 (5 秒) を、刻みの数で
  // 文
  pure val RUNNING = 0
  pure val DONE = 1
  pure val BUSY = 2
  pure val NOTOWNER = 3
  pure val MIGRATING = 4
  pure val CONFLICT = 5
  // 要求
  pure val R_NONE = 0
  pure val R_FLIGHT = 1
  pure val R_WAIT = 2
  pure val R_REFUSED_NEW = 3
  pure val R_REFUSED_SAME = 4
  pure val R_SLEEP = 5
  pure val R_ASK = 6            // 足した: シャードが前の持ち主に尋ね、答えを待っている

  // シャードの中の要求の進みと、期限
  type Sh = { waits: int, reasks: int, back: bool, phase: int, dl: int, orph: bool, orphDest: int }
  // 文の効き目と、取引の終わり
  type Fx = { lockAt: int, reg: Set[int], buffered: bool, applied: bool, committed: bool, ended: bool }
  // COMMIT の試み。pOk: P がこの試みを prepare した。oldI: P に残る、中止した試みの intent (0 なし、1 同じ取引、2 前の取引)。
  // sameId: いまの試みの ID は、中止を記録した ID である。conf: 外の文の競合のやり直しの回数
  type Cm = { pOk: bool, oldI: int, sameId: bool, conf: int, metOld: bool }
  // nmov: 始まった移動の数 (MAXMOVES を置く場面だけで数える)
  type Gh = { lateRetry: bool, pastDl: bool, didReask: bool, nmov: int }

  var now: int
  var owner: int
  var moving: bool
  var moveAt: int
  var movesNow: int
  var snap: int
  var req: int
  var dest: int
  var st: int
  var refusedAt: Set[int]
  var nref: int
  var moved: bool
  var lateNet: bool
  var sh: Sh
  var fx: Fx
  var cm: Cm
  var gh: Gh

  pure val CONFL = 9            // 答えの種類: 競合
  pure def other(s: int): int = 3 - s
  pure def min(a: int, b: int): int = if (a < b) a else b
  def canEnd: bool = moving and now >= moveAt + PULL_TICKS
  def commitNow: bool = KIND == 3 or (KIND == 4 and sh.phase == 1)
  def effectful: bool = KIND == 1 or KIND == 2 or commitNow
  // シャードの期限 (CUT = 2): 期限が来たら、シャードの中の待ちと尋ねを終える
  def timerCut: bool = CUT == 2 and st == RUNNING and now >= sh.dl and (req == R_WAIT or req == R_ASK)
  def urgent: bool = or {
    st == RUNNING and (req == R_NONE or req == R_REFUSED_NEW or req == R_REFUSED_SAME),
    st == RUNNING and req == R_FLIGHT and not(DELAY),
    canEnd,
    timerCut,
  }
  // P の prepare。COMMIT の試みの anchor が、自分の待ちと尋ねを済ませて、P に prepare を送ったとき
  def pConflict: bool = commitNow and not(cm.pOk) and (cm.oldI == 2 or (cm.oldI == 1 and not(OWN)))
  def pAfter: Cm =
    if (commitNow and not(cm.pOk)) { ...cm, pOk: true, oldI: if (cm.oldI == 1) 0 else cm.oldI, metOld: cm.metOld or cm.oldI == 1 }
    else cm
  action keepMove = all { owner' = owner, moving' = moving, moveAt' = moveAt, movesNow' = movesNow }
  action keepGhost = all { refusedAt' = refusedAt, nref' = nref, moved' = moved, lateNet' = lateNet }

  action init = all {
    now' = 0, owner' = A, moving' = false, moveAt' = 0, movesNow' = 0, snap' = A, req' = R_NONE, dest' = A, st' = RUNNING,
    refusedAt' = Set(), nref' = 0, moved' = false, lateNet' = false,
    sh' = { waits: 0, reasks: 0, back: false, phase: 0, dl: B, orph: false, orphDest: 0 },
    fx' = { lockAt: 0, reg: Set(), buffered: false, applied: false, committed: false, ended: false },
    cm' = { pOk: false, oldI: 0, sameId: false, conf: 0, metOld: false },
    gh' = { lateRetry: false, pastDl: false, didReask: false, nmov: 0 },
  }

  // ---- 範囲の移動 (M23m のまま。尋ねている要求には、範囲が動いたことを覚える) ----
  action moveStart = all {
    not(moving), not(MOVE_RATE) or movesNow < K, MAXMOVES < 0 or gh.nmov < MAXMOVES,
    owner' = other(owner), moving' = true, moveAt' = now, movesNow' = if (MOVE_RATE) movesNow + 1 else movesNow,
    now' = now, snap' = snap, req' = req, dest' = dest, st' = st,
    refusedAt' = refusedAt, nref' = nref, moved' = (moved or st == RUNNING), lateNet' = lateNet,
    sh' = if (req == R_ASK) sh.with("back", true) else sh, fx' = fx, cm' = cm,
    gh' = if (MAXMOVES >= 0) gh.with("nmov", gh.nmov + 1) else gh,
  }
  action moveEnd = all {
    canEnd,
    moving' = false, req' = if (req == R_WAIT) R_FLIGHT else req,
    now' = now, owner' = owner, moveAt' = 0, movesNow' = movesNow, snap' = snap, dest' = dest, st' = st,
    keepGhost, sh' = sh, fx' = fx, cm' = cm, gh' = gh,
  }
  action tick = all {
    not(urgent),
    now' = if (now < MAXT) now + 1 else now, movesNow' = 0,
    moveAt' = if (now < MAXT or not(moving)) moveAt else moveAt - PULL_TICKS,
    req' = if (req == R_SLEEP) R_NONE else req,
    owner' = owner, moving' = moving, snap' = snap, dest' = dest, st' = st,
    refusedAt' = refusedAt, nref' = nref, moved' = moved, lateNet' = (lateNet or (st == RUNNING and req == R_FLIGHT)),
    sh' = sh, fx' = fx, cm' = cm,
    // 期限の刻みを越えて続いた (M23m の形 CUT = 1 では数えない。写しの状態数を変えないため)
    gh' = gh.with("pastDl", gh.pastDl or (CUT != 1 and st == RUNNING and now >= B)),
  }

  // ---- 要求の結果 ----
  // 競合。COMMIT の試みで P にこの試みの intent があれば、abort は後から届く。KIND 4 は、外の文が新しい取引でやり直す (CONF 回まで)
  action conflictOut(c2: Cm, s2: Sh): bool = all {
    val pending = if (commitNow and c2.pOk) 1 else c2.oldI
    if (KIND == 4 and c2.conf < CONF) all {
      st' = st, req' = R_NONE, snap' = owner,
      cm' = { pOk: false, oldI: if (pending != 0) 2 else 0, sameId: false, conf: c2.conf + 1, metOld: c2.metOld },
      sh' = s2.with("phase", 0),
    } else all {
      st' = CONFLICT, req' = R_NONE, snap' = snap, cm' = { ...c2, pOk: false, oldI: pending }, sh' = s2,
    },
    now' = now, keepMove, dest' = dest, keepGhost, fx' = fx, gh' = gh,
  }
  // 答えた。KIND 4 の中の文なら、中の確定へ進む
  action servedOut(c2: Cm, s2: Sh): bool = all {
    if (KIND == 4 and s2.phase == 0) all {
      st' = st, req' = R_NONE, fx' = fx, cm' = c2,
      sh' = { ...s2, phase: 1, dl: if (SHARED) s2.dl else min(now + B, MAXT) },
    } else all {
      st' = DONE, req' = R_NONE, sh' = s2,
      fx' = if (KIND == 1) { ...fx, lockAt: dest, buffered: true, reg: fx.reg.union(Set(dest)) }
            else if (KIND == 2) fx.with("applied", true)
            else if (commitNow) fx.with("committed", true)
            else fx,
      cm' = c2.with("pOk", false),
    },
    now' = now, keepMove, snap' = snap, dest' = dest, keepGhost, gh' = gh,
  }
  // 待つ、尋ねる、断る、答える。範囲の移動による断りは、COMMIT の試みなら、anchor が中止を記録する (P の intent の abort は後から)
  action outcome(r: int, c2: Cm, s2: Sh): bool = all {
    val isRefusal = r == R_REFUSED_NEW or r == R_REFUSED_SAME
    val c3 = if (commitNow and isRefusal) { ...c2, pOk: false, oldI: if (c2.pOk) 1 else c2.oldI } else c2
    if (r == R_NONE) servedOut(c2, s2)
    else all {
      req' = r, st' = st,
      refusedAt' = if (isRefusal) refusedAt.union(Set(now)) else refusedAt,
      nref' = if (isRefusal and nref < 3) nref + 1 else nref, moved' = moved, lateNet' = lateNet,
      now' = now, keepMove, snap' = snap, dest' = dest, sh' = s2, fx' = fx, cm' = c3, gh' = gh,
    }
  }

  // ---- Worker ----
  action send = all {
    st == RUNNING, req == R_NONE,
    req' = R_FLIGHT, dest' = snap,
    now' = now, keepMove, snap' = snap, st' = st, keepGhost,
    sh' = { ...sh, waits: 0, reasks: 0, back: false },
    fx' = if (REG_SEND and KIND == 1) fx.with("reg", fx.reg.union(Set(snap))) else fx,
    cm' = cm, gh' = gh,
  }
  // 断りを扱う (M23m の POLICY = 1、PROGRESS)。期限は、外の文のもの (KIND 4 で SHARED でなければ、中の確定のもの)
  action onRefusal = all {
    st == RUNNING, req == R_REFUSED_NEW or req == R_REFUSED_SAME,
    val isNew = req == R_REFUSED_NEW
    if (COUNTED and cm.conf >= CONF) all {
      // 赤: 移動による断りを、外の文の競合のやり直しの回数に数えた。数え切ると、断りが利用者に返る
      st' = if (isNew) NOTOWNER else MIGRATING, req' = R_NONE, snap' = snap, sh' = sh, cm' = cm, gh' = gh,
    } else if (now >= sh.dl) all {
      st' = BUSY, req' = R_NONE, snap' = snap, sh' = sh, cm' = cm, gh' = gh,
    } else all {
      st' = st, snap' = owner, req' = if (not(isNew)) R_SLEEP else R_NONE,
      // やり直しの試み。COUNTED なら、外の文が新しい取引でやり直す (前の取引の intent は、ほかの取引のもの)
      sh' = if (COUNTED) sh.with("phase", 0) else sh,
      cm' = if (COUNTED) { pOk: false, oldI: if (cm.oldI != 0) 2 else 0, sameId: false, conf: cm.conf + 1, metOld: cm.metOld }
            // 新しい範囲表のない断り (migrating) の後は、参加者も範囲も同じなので、NEW_ID がなければ同じ ID になる
            else cm.with("sameId", commitNow and not(NEWID) and not(isNew)),
      gh' = gh.with("lateRetry", gh.lateRetry or now >= B),
    },
    now' = now, keepMove, dest' = dest, fx' = fx, keepGhost,
  }
  // M23m の形 (CUT = 1): Worker が、期限に、待っている要求を捨てる。効き目のある要求は、シャードでは続く (orph)
  action expire = all {
    CUT == 1, st == RUNNING, req == R_SLEEP or req == R_FLIGHT or req == R_WAIT or req == R_ASK, now >= sh.dl,
    st' = BUSY, req' = R_NONE,
    sh' = if (effectful and req != R_SLEEP) { ...sh, orph: true, orphDest: dest } else sh,
    now' = now, keepMove, snap' = snap, dest' = dest, keepGhost, fx' = fx, cm' = cm, gh' = gh,
  }

  // ---- シャード ----
  action deliver = all {
    st == RUNNING, req == R_FLIGHT,
    val canWait = (MW < 0 or sh.waits < MW) and not(CUT == 2 and now >= sh.dl)
    // 前の持ち主に尋ねるのは、文の間に範囲が動いて、文の時刻が、いまの持ち主が受け持ち始める前のときである (移動がなければ尋ねない)
    val kind = if (dest != owner) R_REFUSED_NEW else if (moving and WAIT_CHILD and canWait) R_WAIT
               else if (moving) R_REFUSED_SAME else if (ASKS and moved) R_ASK else R_NONE
    val s2 = if (kind == R_WAIT and MW >= 0) sh.with("waits", sh.waits + 1) else if (kind == R_ASK) sh.with("back", false) else sh
    if (commitNow and cm.sameId) conflictOut(cm, sh)                     // anchor は、記録した中止を答える (conflict: aborted)
    else if (kind == R_WAIT or kind == R_ASK) outcome(kind, cm, s2)     // anchor は、P に prepare を送る前に待つか尋ねる
    else if (pConflict) conflictOut(cm, s2)                              // P が、中止した試みの intent で断る (intent on)
    else outcome(kind, pAfter, s2)
  }
  // 前の持ち主の答えが届き、入口に入る。COMMIT の試みの anchor は、その前に P に prepare を送る
  action answer = all {
    st == RUNNING, req == R_ASK,
    val na = moving and dest == owner                  // 受け取り中で、グループがまだ届いていない
    val stale = not(moving) and dest == owner and sh.back   // 範囲が出て行って戻り、受け取り終えた (受け取りの記録が替わった)
    val over = RX >= 0 and sh.reasks >= RX
    val again = na or stale
    val c1 = pAfter
    if (pConflict) conflictOut(cm, sh)
    else if (dest != owner) outcome(R_REFUSED_NEW, c1, sh)
    else if (na and NA == 0) conflictOut(c1, sh)                         // いまのコード: group not arrived
    else if (again and over and OVER == 0) conflictOut(c1, sh)           // いまのコード: REASKS を超えた競合
    else if (again and (over or (CUT == 2 and now >= sh.dl))) outcome(R_REFUSED_SAME, c1, sh)
    else if (again) all {
      // 尋ね直す。NA = 1 と RECHECK は、到着の待ちから (受け取り中なら、子の待ちに入る)。NA = 2 は、待たずにすぐ尋ねる
      req' = if (na and NA == 2) R_ASK else R_FLIGHT, st' = st,
      sh' = { ...sh, reasks: if (RX >= 0) sh.reasks + 1 else sh.reasks, back: false },
      cm' = c1, gh' = gh.with("didReask", true),
      now' = now, keepMove, snap' = snap, dest' = dest, keepGhost, fx' = fx,
    }
    else outcome(R_NONE, c1, sh)
  }
  // シャードの期限 (CUT = 2)。待ちと尋ねを終えて、migrating で答える
  action shardExpire = all { timerCut, outcome(R_REFUSED_SAME, cm, sh) }
  // 捨てた要求 (CUT = 1) を、シャードが後で処理する。持ち主のままなら、答える (ロックを取る、適用する、確定する)
  action orphanServe = all {
    sh.orph,
    val ok = sh.orphDest == owner and not(moving)
    all {
      fx' = if (not(ok)) fx
            else if (KIND == 1) { ...fx, lockAt: sh.orphDest, buffered: fx.buffered or LATE, reg: if (LATE) fx.reg.union(Set(sh.orphDest)) else fx.reg }
            else if (KIND == 2) fx.with("applied", true)
            else if (commitNow) fx.with("committed", true)
            else fx,
      sh' = sh.with("orph", false),
      now' = now, keepMove, snap' = snap, req' = req, dest' = dest, st' = st, keepGhost, cm' = cm, gh' = gh,
    }
  }
  // 取引が終わる (悲観の取引)。unlock は、Worker が数えたシャードにだけ届く
  action txnEnd = all {
    KIND == 1, st != RUNNING, not(fx.ended),
    fx' = { ...fx, ended: true, lockAt: if (fx.reg.contains(fx.lockAt)) 0 else fx.lockAt },
    now' = now, keepMove, snap' = snap, req' = req, dest' = dest, st' = st, keepGhost, sh' = sh, cm' = cm, gh' = gh,
  }
  // 中止した試みの abort が P に届く
  action abortLand = all {
    cm.oldI != 0,
    cm' = cm.with("oldI", 0),
    now' = now, keepMove, snap' = snap, req' = req, dest' = dest, st' = st, keepGhost, sh' = sh, fx' = fx, gh' = gh,
  }

  action workerStep = any { send, onRefusal, expire }
  action shardStep = any { deliver, answer, shardExpire }
  action step = any { workerStep, shardStep, moveStart, moveEnd, tick, orphanServe, txnEnd, abortLand }

  // ---- 不変条件 ----
  val noRouteFailure = st != NOTOWNER and st != MIGRATING and st != CONFLICT
  val busyOnlyAtDeadline = st != BUSY or now >= B
  val busyNeedsMove = st != BUSY or moved or lateNet
  val busyNoEffect = st != BUSY or not(fx.buffered or fx.applied or fx.committed)
  val noOrphanLock = not(fx.ended and fx.lockAt != 0)
  val retriesInDeadline = not(gh.lateRetry)
  val endsByDeadline = not(gh.pastDl)
  val retrySafe = and { noRouteFailure, busyOnlyAtDeadline, busyNeedsMove }
  val retrySafeFast = and { retrySafe, st != BUSY }
  val waitSafe = and { retrySafe, busyNoEffect, noOrphanLock, retriesInDeadline }
  val waitSafeTimely = and { waitSafe, endsByDeadline }

  // ---- witness ----
  val witnessBusy = not(st == BUSY)
  // 受け取り中の子に待たされ、期限の刻みを越えてから答える (実装の形)
  val witnessDoneLate = not(st == DONE and gh.pastDl)
  // 子に MW 回待たされた後で、答える
  val witnessDoneAfterWaits = not(st == DONE and sh.waits >= 2)
  // シャードが尋ね直した後で、答える
  val witnessReaskDone = not(st == DONE and gh.didReask)
  // やり直しの試みの prepare が、P で、自分の中止した試みの intent に当たり、数えずに確定する
  val witnessOwnIgnored = not(st == DONE and cm.metOld)
  // シャードの期限が待ちを終えた (MW = -1 で、尋ねない場面では、受け取り中の子の migrating は、期限からしか来ない)
  val witnessShardCut = not(st == RUNNING and req == R_REFUSED_SAME and moving and dest == owner)

  // ---- 活性 ----
  val vars = (now, owner, moving, moveAt, movesNow, snap, req, dest, st, refusedAt, nref, moved, lateNet, sh, fx, cm, gh)
  temporal fairness = and {
    weakFair(workerStep, vars), weakFair(shardStep, vars), weakFair(moveEnd, vars), weakFair(tick, vars), weakFair(abortLand, vars),
  }
  temporal stmtEnds = fairness implies eventually(st != RUNNING)
}

// ---- 写しの確かめ: M23m の m23m_green と同じ場面と規則 (CUT = 1 は M23m の expire) -------------------------------------------------
module m23p_wait_calib {
  import m23p_wait_core(KIND = 0, CUT = 1, MW = -1, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 0, MAXT = 3, MAXMOVES = -1).*
}

// ---- 問い 2 (a): 期限で待ちを切らない形 (実装)。MOVE_WAITS が待ちの回数を抑える --------------------------------------------------

// 実装の形。受け取りが刻みをまたぐ。文は終わり、移動では失敗しないが、1 回の待ちが期限を越える
module m23p_wait_impl {
  import m23p_wait_core(KIND = 0, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 3, MAXT = 3, MAXMOVES = -1).*
  // 刻み 0 に始まった受け取りが、刻み 2 (期限) を越えて刻み 3 まで続く。子は、その間、文を待たせ、受け取り終えた後に答える
  run lateAnswerTest =
    init.then(send).then(moveStart).then(deliver).then(onRefusal)       // A は not owner で断る。Worker は B へ送り直す
        .then(send).then(deliver)                                        // B は受け取り中。文は B で待つ
        .expect(req == R_WAIT and sh.waits == 1)
        .then(tick).then(tick).then(tick)                                // 刻み 3。期限を越えた
        .then(moveEnd).then(deliver)
        .expect(st == DONE and now == 3 and not(endsByDeadline) and waitSafe)
}
// 網が要求を、刻みをまたいで遅らせる。範囲が子を出て戻り、遅れた要求がまた待たされる形でも、MOVE_WAITS 回で終わる
module m23p_wait_impl_delay {
  import m23p_wait_core(KIND = 0, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 1, DELAY = true, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: 待つ回数に上限がない。範囲が子を出て戻るたびに、遅れて届いた要求がまた待たされ、期限を見ないので、文は終わらない
module m23p_wait_red_no_bound {
  import m23p_wait_core(KIND = 0, CUT = 0, MW = -1, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 1, DELAY = true, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// シャードの期限。待つ回数に上限がなくても、文は期限の刻みのうちに終わる
module m23p_wait_shard {
  import m23p_wait_core(KIND = 0, CUT = 2, MW = -1, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 2, MAXT = 3, MAXMOVES = -1).*
}
module m23p_wait_shard_delay {
  import m23p_wait_core(KIND = 0, CUT = 2, MW = -1, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 1, DELAY = true, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}

// ---- 問い 2 (b): 悲観の書き込みの行ロックと、捨てた試みの遅れた答え --------------------------------------------------------------

// 実装の形 (切らない)
module m23p_lock_impl {
  import m23p_wait_core(KIND = 1, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 2, MAXT = 3, MAXMOVES = -1).*
}
// 赤: Worker が期限で待ちを切る。遅れた答えは使わず、ロックを取る要求は送る前に unlock の宛先に数える。それでも、捨てた要求が、取引の
// unlock の後に行ロックを取り、ロックは lease の期限まで残る
module m23p_lock_worker_cut {
  import m23p_wait_core(KIND = 1, CUT = 1, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = true,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 2, MAXT = 3, MAXMOVES = -1).*
  run orphanLockTest =
    init.then(send).then(moveStart).then(deliver).then(onRefusal)
        .then(send).then(deliver)                                        // 文は、受け取り中の B で待つ。B は unlock の宛先に数えてある
        .then(tick).then(tick).then(expire)                              // 期限。Worker は SQLITE_BUSY で終える
        .then(txnEnd)                                                    // 利用者が ROLLBACK する。unlock は B に届く (ロックはまだない)
        .then(moveEnd).then(orphanServe)                                 // 捨てた要求を、B が後で処理し、行ロックを取る
        .expect(st == BUSY and busyNoEffect and not(noOrphanLock))
}
// 赤: 同上で、Worker が遅れた答えを使う。SQLITE_BUSY で終わった文の書き込みが、取引に溜まる
module m23p_lock_red_late {
  import m23p_wait_core(KIND = 1, CUT = 1, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = true, REG_SEND = true,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 2, MAXT = 3, MAXMOVES = -1).*
}
// シャードの期限。Worker は、どの要求の答えも待つので、捨てた要求も遅れた答えもない
module m23p_lock_shard {
  import m23p_wait_core(KIND = 1, CUT = 2, MW = -1, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 2, MAXT = 3, MAXMOVES = -1).*
}

// ---- 問い 4: autocommit の文の期限 -----------------------------------------------------------------------------------------------

// 1 シャードの書き込み。実装の形
module m23p_auto_impl {
  import m23p_wait_core(KIND = 2, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 2, MAXT = 3, MAXMOVES = -1).*
}
// 赤: Worker が期限で待ちを切る。SQLITE_BUSY と答えた書き込みを、シャードが後で適用する
module m23p_auto_red_cut {
  import m23p_wait_core(KIND = 2, CUT = 1, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 2, MAXT = 3, MAXMOVES = -1).*
}
module m23p_auto_shard {
  import m23p_wait_core(KIND = 2, CUT = 2, MW = -1, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 2, MAXT = 3, MAXMOVES = -1).*
}
// 複数のシャードに書く文。中の文と中の確定が、外の文の 1 つの期限を分け合う。範囲の移動による断りは、競合の回数に数えない
module m23p_auto2_impl {
  import m23p_wait_core(KIND = 4, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: 中の確定が、自分の期限を持つ。外の文の期限の後に、やり直しを決める
module m23p_auto2_red_fresh_deadline {
  import m23p_wait_core(KIND = 4, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = false, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: 範囲の移動による断りを、外の文の競合のやり直しの回数に数える (2c2d423 より前の形)
module m23p_auto2_red_counted {
  import m23p_wait_core(KIND = 4, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = true, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: OWN_ABORTED がない。中の確定のやり直しが、自分の中止した試みの intent に当たり、外の文の新しい取引も、その intent に当たる
module m23p_auto2_red_own {
  import m23p_wait_core(KIND = 4, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = false, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}

// ---- 問い 3: COMMIT の期限 -------------------------------------------------------------------------------------------------------

// 実装の形 (不変条件 B の後: 送り出している親は、Worker の範囲表が古ければ not owner で断り、受け取り中の子は MOVE_WAITS 回待つ)。
// OWN_ABORTED と NEW_ID を入れた後
module m23p_commit_impl {
  import m23p_wait_core(KIND = 3, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 不変条件 B の前の形: 移動の全体のあいだ、確定を migrating で断る (問いの前提)。Worker は、待ってからやり直す
module m23p_commit_pre_b {
  import m23p_wait_core(KIND = 3, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = false, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: OWN_ABORTED がない。やり直しの prepare が、P で、自分の中止した試みの intent に当たる (intent on)
module m23p_commit_red_own {
  import m23p_wait_core(KIND = 3, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = false, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: NEW_ID がない。受け取り中の子の migrating (MOVE_WAITS を使い切った後。モデルでは MW = 0) の後のやり直しが同じ ID になり、anchor が
// 記録した中止を答える。不変条件 B の後、子は待つので、MW が残っていれば、この断りは届かない (m23p_commit_impl では緑)
module m23p_commit_red_same_id {
  import m23p_wait_core(KIND = 3, CUT = 0, MW = 0, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = false, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: Worker が期限で COMMIT の待ちを切る。SQLITE_BUSY と答えた取引が、後で確定する
module m23p_commit_red_cut {
  import m23p_wait_core(KIND = 3, CUT = 1, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
module m23p_commit_shard {
  import m23p_wait_core(KIND = 3, CUT = 2, MW = -1, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}

// ---- 問い 6 の上限: シャードの中の尋ね直し ----------------------------------------------------------------------------------------

// 直す形: 到着の待ちから尋ね直し、REASKS を超えたら migrating で答える (Worker が、期限のうちにやり直す)
module m23p_reask_bounded {
  import m23p_wait_core(KIND = 0, CUT = 0, MW = 2, ASKS = true, NA = 1, RX = 1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: 尋ね直す回数に上限がない。範囲が出て行って戻り続けると、シャードの中の尋ね直しが続き、Worker は期限を見ないので、文は終わらない
module m23p_reask_red_unbounded {
  import m23p_wait_core(KIND = 0, CUT = 0, MW = 2, ASKS = true, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: いまのコードの REASKS。超えたら競合 (a range kept moving away and back ...) で、利用者に返る
module m23p_reask_red_conflict {
  import m23p_wait_core(KIND = 0, CUT = 0, MW = 2, ASKS = true, NA = 1, RX = 1, OVER = 0, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: いまのコード。入口の group not arrived の競合 (m23p_enter_today_read の、時刻と網のある形)
module m23p_reask_today {
  import m23p_wait_core(KIND = 0, CUT = 0, MW = 2, ASKS = true, NA = 0, RX = 8, OVER = 0, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: COMMIT の anchor の形 (driveStep の Reask は、到着の待ちを通らない)。範囲が来て (尋ねる理由)、出て行って、戻り始める (移動 3 回)
// だけで、戻る移動の受け取りの間に REASKS を使い切り、競合で失敗する
module m23p_reask_red_anchor {
  import m23p_wait_core(KIND = 3, CUT = 0, MW = 2, ASKS = true, NA = 2, RX = 1, OVER = 0, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = 3).*
}
// 同じ 3 回の移動で、到着の待ちから尋ね直す形は、REASKS を使い切らない (いまの REASKS の競合のままでも)。尋ね直しの数は、移動の数で抑えられる
module m23p_reask_three_moves {
  import m23p_wait_core(KIND = 3, CUT = 0, MW = 2, ASKS = true, NA = 1, RX = 1, OVER = 0, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = 3).*
}
// シャードの期限があれば、尋ね直す回数に上限がなくても、文は期限のうちに終わる
module m23p_reask_shard {
  import m23p_wait_core(KIND = 0, CUT = 2, MW = -1, ASKS = true, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
