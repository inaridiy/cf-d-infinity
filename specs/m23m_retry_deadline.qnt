// -*- mode: Bluespec; -*-
// M23m: 範囲の移動で断られた文のやり直しを、回数ではなく時間で抑える (未解決の問題 37 の続き。Worker 側の残り)
//
// 2026-11-17 に書いた。実装より先に書いたモデルである。設計は docs/design-refresh-across-move.md の「Worker 側の残り (2026-11-17)」にある。
//
// 背景。取引の文は、シャードに範囲の移動で断られると (not owner)、範囲表を取り直して計画し直す。断られてよい回数は REROUTES (3 回) で、
// 4 回目の断りは、そのまま利用者に返る (src/client/db.ts の Txn.statement と Db.attemptStatement。確定のやり直しと、T を進める確かめの
// 取り直しも、同じ REROUTES で数える)。送る前の確かめで試みを捨てた回数は REPLANS (8 回) で数える。受け取り中の範囲に掛かる文は
// migrating で断られ、取引の中では、やり直さずに利用者に返る。どれも、文の成否が、文の間に起きた移動の数で決まる (規則 4。再現は
// test/open/whole-table-read-refused-by-four-moves.test.ts)。
//
// 決めた規則 (条件 2 つと、シャードの側の 1 つ)。
//   POLICY       やり直しを、文を始めてからの時間 (busy_timeout と同じ 5 秒) で抑える。期限が来たら、SQLite の busy と同じ
//                SQLITE_BUSY で失敗する。数は数えない。
//                  1  決めた形 (時間)
//                  0  赤: いまのコード (回数。REROUTES を超えたら not owner、受け取り中の migrating は、すぐに失敗)
//                  2  赤: 抑えない (時間も回数も)
//   PROGRESS     すぐにやり直すのは、断りが、より新しい範囲表を運ぶときだけである (取り直した範囲表が、試みのものより新しい)。
//                新しい範囲表がない断り (受け取り中の migrating) では、待ってから (次の刻みまで) 尋ね直す。false は、すぐに尋ね直す。
//   WAIT_CHILD   受け取り中の子は、文を断らずに、グループが届くまで待ってから答える (不変条件 B の「受け取り中の子は待つ」)。false は、
//                いまの assertOwned (全表の span は migrating で断る)。
//
// 時刻は刻みで、期限 B は 2 刻み (M24 と同じ)。内部の手 (Worker の送信と断りの扱い、子の受け取りの終わり) は、刻みより先に起きる。
// 範囲の移動は、移動を始める手 (Meta が新しい持ち主を記録し、前の持ち主が断り始める) と、子が受け取り終える手に分けた。移動は、
// 前の移動を子が受け取り終えるまで始まらない (fenceStep の still receiving)。PULL_TICKS = 1 では、受け取りが刻みをまたぐ (大きな
// グループの pull)。1 刻みに始まる移動は K までで、K を置かない形 (MOVE_RATE = false) では、移動がいくらでも速い。移動の数に上限は
// ない (時刻が上限に着いた後も、刻みは、時計を進めずに、その刻みの移動の数を戻す)。DELAY は、要求の配達が、刻みをまたいで遅れることが
// ある網である (false では、要求は、送った刻みのうちに届く)。
//
// invariant
//   noRouteFailure     文は、範囲の移動のために、not owner でも migrating でも失敗しない
//   busyOnlyAtDeadline 文が SQLITE_BUSY になるのは、期限が来た後だけである
//   busyNeedsMove      文が SQLITE_BUSY になるのは、文の間に範囲が動いたか、網が要求を刻みをまたいで遅らせたときだけである
//                      (どちらもなければ、1 つのシャードと同じく、答える)
//   neverBusy          文は SQLITE_BUSY にならない (DELAY = false で確かめる)
// temporal
//   stmtEnds           文は、いつか答えるか、失敗する
module m23m_core {
  const POLICY: int
  const PROGRESS: bool
  const WAIT_CHILD: bool
  const REROUTES: int           // POLICY = 0 の上限
  const MOVE_RATE: bool         // 1 刻みに始まる移動を K までにする
  const K: int
  const DELAY: bool
  const PULL_TICKS: int         // 子の受け取りが終わるのに要る刻み (0 か 1)

  pure val A = 1
  pure val B = 2                // 期限 (5 秒) を、刻みの数で
  pure val MAXT = 3
  // 文
  pure val RUNNING = 0
  pure val DONE = 1
  pure val BUSY = 2
  pure val NOTOWNER = 3
  pure val MIGRATING = 4
  // 要求
  pure val R_NONE = 0           // 送っていない
  pure val R_FLIGHT = 1         // 飛んでいる
  pure val R_WAIT = 2           // 受け取り中の子が、届くのを待たせている
  pure val R_REFUSED_NEW = 3    // 断られた。より新しい範囲表がある
  pure val R_REFUSED_SAME = 4   // 断られた。より新しい範囲表はない (受け取り中)
  pure val R_SLEEP = 5          // 次の刻みまで待っている

  var now: int
  var owner: int                // Meta の範囲表の持ち主
  var moving: bool              // 子が受け取り中
  var moveAt: int               // いまの移動を始めた刻み
  var movesNow: int             // この刻みに始まった移動の数
  var snap: int                 // 文の試みの範囲表の持ち主
  var req: int
  var dest: int
  var st: int
  var refused: int              // 断られた回数 (POLICY = 0 だけが数える)
  var refusedAt: Set[int]       // ghost: 文の要求が断られた刻み
  var nref: int                 // ghost: 断られた回数 (3 で止める)
  var moved: bool               // ghost: 文の間に、移動が始まった
  var lateNet: bool             // ghost: 要求が、飛んだまま刻みをまたいだ

  pure def other(s: int): int = 3 - s
  def deadline: int = B
  def canEnd: bool = moving and now >= moveAt + PULL_TICKS
  def urgent: bool = or {
    st == RUNNING and (req == R_NONE or req == R_REFUSED_NEW or req == R_REFUSED_SAME),
    st == RUNNING and req == R_FLIGHT and not(DELAY),
    canEnd,
  }
  action keepMove = all { owner' = owner, moving' = moving, moveAt' = moveAt, movesNow' = movesNow }
  action keepGhost = all { refusedAt' = refusedAt, nref' = nref, moved' = moved, lateNet' = lateNet }

  action init = all {
    now' = 0, owner' = A, moving' = false, moveAt' = 0, movesNow' = 0, snap' = A, req' = R_NONE, dest' = A, st' = RUNNING,
    refused' = 0, refusedAt' = Set(), nref' = 0, moved' = false, lateNet' = false,
  }

  // ---- 範囲の移動 ----
  action moveStart = all {
    not(moving), not(MOVE_RATE) or movesNow < K,
    owner' = other(owner), moving' = true, moveAt' = now, movesNow' = if (MOVE_RATE) movesNow + 1 else movesNow,
    now' = now, snap' = snap, req' = req, dest' = dest, st' = st, refused' = refused,
    refusedAt' = refusedAt, nref' = nref, moved' = (moved or st == RUNNING), lateNet' = lateNet,
  }
  // 子が受け取り終える。待たせていた要求は、もう一度、持ち主の確かめから答える (その前に、次の移動が始まり得る)
  action moveEnd = all {
    canEnd,
    moving' = false, req' = if (req == R_WAIT) R_FLIGHT else req,
    now' = now, owner' = owner, moveAt' = 0, movesNow' = movesNow, snap' = snap, dest' = dest, st' = st, refused' = refused,
    keepGhost,
  }
  // 時刻が進む。内部の手がどれもできないときだけ。時刻が上限に着いた後は、時計を進めずに、移動の数だけを戻す (移動は限りなく続き得る)
  action tick = all {
    not(urgent),
    now' = if (now < MAXT) now + 1 else now, movesNow' = 0,
    moveAt' = if (now < MAXT or not(moving)) moveAt else moveAt - PULL_TICKS,   // 時計が止まった後も、受け取りは終われる
    req' = if (req == R_SLEEP) R_NONE else req,
    owner' = owner, moving' = moving, snap' = snap, dest' = dest, st' = st, refused' = refused,
    refusedAt' = refusedAt, nref' = nref, moved' = moved, lateNet' = (lateNet or (st == RUNNING and req == R_FLIGHT)),
  }

  // ---- Worker ----
  action send = all {
    st == RUNNING, req == R_NONE,
    req' = R_FLIGHT, dest' = snap,
    now' = now, keepMove, snap' = snap, st' = st, refused' = refused, keepGhost,
  }
  // シャードが要求に答える。宛先が持ち主でなければ not owner (Meta に新しい範囲表がある)。持ち主の子が受け取り中なら、待たせるか
  // (WAIT_CHILD)、migrating で断る (Worker の範囲表は、もう新しい)。そうでなければ答える
  action deliver = all {
    st == RUNNING, req == R_FLIGHT,
    val kind = if (dest != owner) R_REFUSED_NEW else if (moving and WAIT_CHILD) R_WAIT else if (moving) R_REFUSED_SAME else R_NONE
    val isRefusal = kind == R_REFUSED_NEW or kind == R_REFUSED_SAME
    all {
      req' = kind, st' = if (kind == R_NONE) DONE else st,
      refusedAt' = if (isRefusal) refusedAt.union(Set(now)) else refusedAt,
      nref' = if (isRefusal and nref < 3) nref + 1 else nref, moved' = moved, lateNet' = lateNet,
      now' = now, keepMove, snap' = snap, dest' = dest, refused' = refused,
    }
  }
  // 断りを扱う
  action onRefusal = all {
    st == RUNNING, req == R_REFUSED_NEW or req == R_REFUSED_SAME,
    val isNew = req == R_REFUSED_NEW
    if (POLICY == 0) all {
      // いまのコード: not owner は REROUTES 回まで取り直して計画し直す。migrating は、取引の中では、やり直さない
      st' = if (not(isNew)) MIGRATING else if (refused >= REROUTES) NOTOWNER else st,
      refused' = if (isNew and refused < REROUTES) refused + 1 else refused,
      snap' = owner, req' = R_NONE,
      now' = now, keepMove, dest' = dest, keepGhost,
    } else if (POLICY == 1 and now >= deadline) all {
      st' = BUSY, req' = R_NONE,
      now' = now, keepMove, snap' = snap, dest' = dest, refused' = refused, keepGhost,
    } else all {
      // 取り直す。より新しい範囲表があればすぐに、なければ (PROGRESS なら) 次の刻みまで待ってから、計画し直して送る
      st' = st, snap' = owner, req' = if (not(isNew) and PROGRESS) R_SLEEP else R_NONE,
      now' = now, keepMove, dest' = dest, refused' = refused, keepGhost,
    }
  }
  // 期限が来た。期限は文の全体に掛かる。尋ね直す前に待っている間も、要求が飛んでいる間も、受け取り中の子に待たされている間も、
  // Worker は文を SQLITE_BUSY で終える (遅れて届いた答えは使わない)
  action expire = all {
    POLICY == 1, st == RUNNING, req == R_SLEEP or req == R_FLIGHT or req == R_WAIT, now >= deadline,
    st' = BUSY, req' = R_NONE,
    now' = now, keepMove, snap' = snap, dest' = dest, refused' = refused, keepGhost,
  }

  action workerStep = any { send, onRefusal, expire }
  action step = any { workerStep, deliver, moveStart, moveEnd, tick }

  // ---- 不変条件 ----
  val noRouteFailure = st != NOTOWNER and st != MIGRATING
  val busyOnlyAtDeadline = st != BUSY or now >= deadline
  val busyNeedsMove = st != BUSY or moved or lateNet
  val neverBusy = st != BUSY
  val retrySafe = and { noRouteFailure, busyOnlyAtDeadline, busyNeedsMove }
  val retrySafeFast = and { retrySafe, neverBusy }

  // ---- witness ----
  // 文が、4 回の移動に断られた後で、同じ刻みのうちに答える (再現の形)
  val witnessDoneAfterMoves = not(st == DONE and nref >= 3 and now == 0)
  // 文が、受け取り中の子に待たされた後で、次の刻みに答える
  val witnessDoneAfterWait = not(st == DONE and refusedAt == Set(0) and now >= 1)
  // 移動が文の要求を追い越し続け、期限に SQLITE_BUSY になる
  val witnessBusy = not(st == BUSY)

  // ---- 活性 ----
  val vars = (now, owner, moving, moveAt, movesNow, snap, req, dest, st, refused, refusedAt, nref, moved, lateNet)
  temporal fairness = and { weakFair(workerStep, vars), weakFair(deliver, vars), weakFair(moveEnd, vars), weakFair(tick, vars) }
  temporal stmtEnds = fairness implies eventually(st != RUNNING)
}

// ---- 決めた規則 (緑) ----------------------------------------------------------------------------------------------------------

// 決めた規則。移動は 1 刻みに 4 回まで、要求は送った刻みのうちに届く。文は、移動では失敗せず、SQLITE_BUSY にもならない
module m23m_green {
  import m23m_core(POLICY = 1, PROGRESS = true, WAIT_CHILD = true, REROUTES = 3, MOVE_RATE = true, K = 4, DELAY = false,
                   PULL_TICKS = 0).*
  // 再現の形。文の要求が届く前に移動が始まる、を 4 回くり返す (同じ刻みの中で)。5 回目の要求が答える
  run fourMovesTest =
    init.then(send)
        .then(moveStart).then(deliver).then(onRefusal).then(send).then(deliver).expect(req == R_WAIT).then(moveEnd)
        .then(moveStart).then(deliver).then(onRefusal).then(send).then(deliver).then(moveEnd)
        .then(moveStart).then(deliver).then(onRefusal).then(send).then(deliver).then(moveEnd)
        .then(moveStart).then(deliver).then(onRefusal).then(send).then(deliver).then(moveEnd)
        .then(deliver)
        .expect(st == DONE and now == 0 and refusedAt == Set(0) and retrySafe and neverBusy)
}
// 受け取りが刻みをまたぐ形。子は、届くまで待たせる
module m23m_green_slow {
  import m23m_core(POLICY = 1, PROGRESS = true, WAIT_CHILD = true, REROUTES = 3, MOVE_RATE = true, K = 4, DELAY = false,
                   PULL_TICKS = 1).*
}
// 受け取り中の子が migrating で断る形 (いまの全表の span)。待ってから尋ね直せば、これも移動のためには失敗しない
module m23m_green_migrating {
  import m23m_core(POLICY = 1, PROGRESS = true, WAIT_CHILD = false, REROUTES = 3, MOVE_RATE = true, K = 4, DELAY = false,
                   PULL_TICKS = 1).*
}
// 網が要求を、刻みをまたいで遅らせる。SQLITE_BUSY は、期限が来た後に、最後の要求が移動で断られたときだけである
module m23m_green_delay {
  import m23m_core(POLICY = 1, PROGRESS = true, WAIT_CHILD = true, REROUTES = 3, MOVE_RATE = true, K = 1, DELAY = true,
                   PULL_TICKS = 0).*
  run busyTest =
    init.then(send).then(moveStart).then(deliver).then(onRefusal)    // 刻み 0 で断られる
        .then(send).then(deliver).then(moveEnd)                        // 子が受け取り終え、要求はまた飛ぶ
        .then(tick)                                                    // 届かないまま、刻み 1
        .then(moveStart).then(deliver).then(onRefusal)                 // 刻み 1 で断られる
        .then(send).then(deliver).then(moveEnd).then(tick)             // 刻み 2
        .then(moveStart).then(deliver).then(onRefusal)                 // 期限
        .expect(st == BUSY and retrySafe)
}

// ---- 赤: 条件を 1 つずつ外す ----------------------------------------------------------------------------------------------

// 赤: いまのコード。同じ刻みの 4 回の移動で、文が not owner で失敗する
module m23m_red_count {
  import m23m_core(POLICY = 0, PROGRESS = true, WAIT_CHILD = true, REROUTES = 3, MOVE_RATE = true, K = 4, DELAY = false,
                   PULL_TICKS = 0).*
  run fourMovesTest =
    init.then(send)
        .then(moveStart).then(deliver).then(onRefusal).then(send).then(deliver).then(moveEnd)
        .then(moveStart).then(deliver).then(onRefusal).then(send).then(deliver).then(moveEnd)
        .then(moveStart).then(deliver).then(onRefusal).then(send).then(deliver).then(moveEnd)
        .then(moveStart).then(deliver).then(onRefusal)
        .expect(st == NOTOWNER and now == 0 and not(noRouteFailure))
}
// 赤: いまのコードで、受け取り中の子が migrating で断る。取引の文は、すぐに失敗する
module m23m_red_count_migrating {
  import m23m_core(POLICY = 0, PROGRESS = true, WAIT_CHILD = false, REROUTES = 3, MOVE_RATE = true, K = 4, DELAY = false,
                   PULL_TICKS = 1).*
}
// 赤: 抑えない。網が要求を遅らせ、移動が限りなく続くと、文は終わらない
module m23m_red_unbounded {
  import m23m_core(POLICY = 2, PROGRESS = true, WAIT_CHILD = true, REROUTES = 3, MOVE_RATE = true, K = 1, DELAY = true,
                   PULL_TICKS = 0).*
}
// 赤: 新しい範囲表のない断りで、待たずに尋ね直す。受け取りが刻みをまたぐと、同じ刻みの中で断られ続け、時刻が進まない
module m23m_red_spin {
  import m23m_core(POLICY = 1, PROGRESS = false, WAIT_CHILD = false, REROUTES = 3, MOVE_RATE = true, K = 4, DELAY = false,
                   PULL_TICKS = 1).*
}
// 赤: 移動がいくらでも速い (1 刻みに始まる移動の数に上限がない)。時間で抑えても、時刻が進まず、文は終わらない
module m23m_red_zeno {
  import m23m_core(POLICY = 1, PROGRESS = true, WAIT_CHILD = true, REROUTES = 3, MOVE_RATE = false, K = 4, DELAY = false,
                   PULL_TICKS = 0).*
}
// 同じ形を、回数で抑えても、文は終わらない。受け取り中の子が待たせた要求は、断りに数えないので、範囲が行き来し続けると、要求は
// 待たされては尋ね直されるのを限りなく続ける。回数の上限は、活性のためにも要らない (時刻が進めば、期限が終わらせる)
module m23m_zeno_count {
  import m23m_core(POLICY = 0, PROGRESS = true, WAIT_CHILD = true, REROUTES = 3, MOVE_RATE = false, K = 4, DELAY = false,
                   PULL_TICKS = 0).*
}
