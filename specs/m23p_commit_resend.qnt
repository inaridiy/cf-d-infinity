// -*- mode: Bluespec; -*-
// M23p (3/3): 文の期限と、入口の尋ね直し (未解決の問題 37 の続き。Worker 側の残りの実装の後に残った問い)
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
// このファイルは 3 つ目 である。
//
// 写したモデルの、足した条件を外した形 (calib) は、もとのモデルと同じ状態数になる (README の M23p の節)。

// =====================================================================================================================================
// 問い 1: 確定のやり直しの ID と、baton の再送 (M17 の続き)
//
// 2PC の ID は、試み k で fp(中身, k) である (k = 0 は前と同じ fp(中身)。Txn.commit の swaps)。中身は、時点と、参加者ごとの書き込み、
// 読んだ範囲、頼るものなので、取引の範囲表で決まる。応答を失った COMMIT を、同じ baton から別の Worker が送り直すと、k は 0 から
// 数え直し、範囲表は、その Worker のものになる。
//
// 舞台。取引は 1 つで、続きも 1 つ (同じ baton の COMMIT を、Worker 1 と、送り直しの Worker 2 が実行する)。ほかの接続は書かない。
// 行 x1 は P にあって動かない。行 x2 は、範囲の移動 1 回で Q から R へ動く (mv: 0 は Q、1 は移動の途中、2 は R)。範囲表 r は、0 (Q) か
// 1 (R) である。移動の途中は、Q は not owner で、R は受け取り中として断る (どちらも、範囲の移動による断りで、anchor は中止を記録する)。
// 試みは、anchor での始まり (記録があれば、それを答える。同じ ID の実行は 1 つずつ: M17 の SERIALIZE)、参加者ごとの prepare、決着に
// 分ける。決着は、全部の参加者の答えを待つ。中止した試みの intent は、abort が届くまで残る (abortLand)。確定した試みの intent は、phase 2 で適用される。
// Worker は、範囲の移動による断りの後、いまの範囲表に取り替えて、次の試みを送る (試みは KMAX 回まで。使い切ったら SQLITE_BUSY)。
//
// 条件。
//   RESEND       Worker 2 が、同じ COMMIT を送り直す。0 送り直さない。1 Worker 1 が答えた後 (応答を失った利用者の送り直し)。
//                2 Worker 1 が始めた後のいつでも (Worker 1 と並んで走ることもある)。範囲表は、Worker 2 のもの (古いこともある)
//   IDK          試みの番号。0 いまのコード (Worker のやり直しの回数)。1 同じ中身でのやり直しの回数 (範囲表が替わったら 0 に戻す)
//   NEWID        M24d の NEW_ID。false は、やり直しも同じ fp(中身)
//   OWNA         やり直しの prepare が、同じ取引のほかの試みの intent をどう数えるか。0 数える (競合)。1 Worker が中止と答えられた試みの
//                ID を載せ、それだけを数えずに消す (M24d と M23k の OWN_ABORTED。消してから確かめる)。2 赤: 取引の ID が同じなら数えない
//                (lockIdOf で見分ける形)。3 1 と同じだが、消さずに残す (abort が消す)
//   ABORT_PREFIX 赤: 参加者の abort が、取引の ID の同じ intent を全部消す
//   REC_MOVED    anchor は、範囲の移動で中止した記録の ID の COMMIT に、移動による断りを答える (いまは conflict: aborted)
//   OWNC         参加者は、同じ続きの別の試みの版と intent を、続きのものとして扱う。適用された版か、確定と決まった試みの intent があれば、
//                「続きは確定した」と答え、anchor は自分の試みを中止して、Worker に確定を答える。中止と決まった試みの intent は数えずに消す。
//                決まっていない試みの intent は、決まるまで待つ。2PC の ID が、範囲表に依らない続きの指紋を含むことが前提である
//
// invariant
//   writeOnce       1 つの続きの試みは、高々 1 つ確定する
//   noLostAck       確定と答えた続きの書き込みは、intent が残っていなければ、確定した 1 つの試みの値で、両方の行に適用されている (M17)
//   noWrongRefusal  失敗 (競合、中止) を答えるのは、そのとき、続きのどの試みも確定しておらず、同じ続きを実行しているほかの Worker も
//                   ないときだけである (M17 のものを、試みと送り直しに広げた。答えの後に始まった送り直しが確定するのは、利用者が COMMIT を
//                   やり直したのと同じで、前の答えを誤りにしない)
//   noWrongBusy     同じく、SQLITE_BUSY を答えるのは、そのときだけである
//   noRouteFailure  利用者に、競合も中止も答えない (ほかの接続は書かないので、どれも移動と再送だけが起こしたものである)
// =====================================================================================================================================
module m23p_id_core {
  const RESEND: int
  const IDK: int
  const NEWID: bool
  const OWNA: int
  const ABORT_PREFIX: bool
  const REC_MOVED: bool
  const OWNC: bool
  const KMAX: int

  pure val IDS = Set(0, 1, 2, 10, 11, 12)    // 試みの ID: 範囲表 r * 10 + 番号
  pure val PARTS = Set(1, 2)                 // 1: x1 (P)、2: x2 (Q か R)
  pure val WS = Set(1, 2)
  // 記録
  pure val NONE = 0
  pure val COMMITTED = 1
  pure val ABORT_MOVED = 2
  pure val ABORT_CONFLICT = 3
  // 参加者の答え
  pure val A_NONE = 0
  pure val A_OK = 1
  pure val A_MOVED = 2
  pure val A_CONFLICT = 3
  pure val A_OWN = 4
  // 利用者への答え
  pure val T_NONE = 0
  pure val T_COMMITTED = 1
  pure val T_CONFLICT = 2
  pure val T_ABORTED = 3
  pure val T_BUSY = 4

  // Worker の COMMIT の実行。st: 0 まだ、1 実行中、2 答えた。ph: 0 試みを始める、1 prepare の答えを待つ。abl: 中止と答えられた試みの ID。
  // wd、wb: ghost。失敗 (競合か中止)、SQLITE_BUSY を、答えてはいけないときに答えた
  type Wk = { st: int, r: int, k: int, same: int, ph: int, a1: int, a2: int, told: int, abl: Set[int], wd: bool, wb: bool }

  var mv: int
  var rec: int -> int
  var running: Set[int]
  var intents: int -> Set[int]
  var applied: int -> int
  var w: int -> Wk

  pure val idle: Wk = { st: 0, r: 0, k: 0, same: 0, ph: 0, a1: 0, a2: 0, told: T_NONE, abl: Set(), wd: false, wb: false }
  def cur: int = if (mv >= 1) 1 else 0
  def committedIds: Set[int] = IDS.filter(i => rec.get(i) == COMMITTED)
  // Worker i が、いま失敗を答えると誤りか。続きの試みがもう確定しているか、同じ続きを実行しているほかの Worker がある (その試みは、
  // まだ確定し得る)
  def failWrong(i: int): bool = committedIds != Set() or WS.exists(j => j != i and w.get(j).st == 1)
  def failed(i: int, x: Wk, t: int): Wk =
    { ...x, st: 2, told: t, wd: x.wd or (t != T_BUSY and failWrong(i)), wb: x.wb or (t == T_BUSY and failWrong(i)) }
  pure def idOf(x: Wk): int = x.r * 10 + (if (not(NEWID)) 0 else if (IDK == 0) x.k else x.same)
  pure def ansOf(x: Wk, p: int): int = if (p == 1) x.a1 else x.a2
  pure def setAns(x: Wk, p: int, a: int): Wk = if (p == 1) x.with("a1", a) else x.with("a2", a)
  // 範囲の移動で断られた試みの後。いまの範囲表に取り替えて、次の試みへ
  def retried(i: int, x: Wk, id: int): Wk =
    if (x.k + 1 >= KMAX) failed(i, x, T_BUSY)
    else { ...x, r: cur, k: x.k + 1, same: if (cur == x.r) x.same + 1 else 0, ph: 0, a1: A_NONE, a2: A_NONE, abl: x.abl.union(Set(id)) }

  action init = all {
    mv' = 0, rec' = IDS.mapBy(_ => NONE), running' = Set(), intents' = PARTS.mapBy(_ => Set()), applied' = PARTS.mapBy(_ => -1),
    w' = WS.mapBy(i => if (i == 1) { ...idle, st: 1 } else idle),
  }
  action moveStart = all { mv == 0, mv' = 1, rec' = rec, running' = running, intents' = intents, applied' = applied, w' = w }
  action moveEnd = all { mv == 1, mv' = 2, rec' = rec, running' = running, intents' = intents, applied' = applied, w' = w }
  // 応答を失った利用者が、同じ COMMIT を、別の Worker に送り直す。その Worker の範囲表は、古いこともある
  action resend(r: int): bool = all {
    RESEND > 0, w.get(2).st == 0, if (RESEND == 1) w.get(1).st == 2 else w.get(1).st != 0, r <= cur,
    w' = w.set(2, { ...idle, st: 1, r: r }),
    mv' = mv, rec' = rec, running' = running, intents' = intents, applied' = applied,
  }
  // anchor に試みが届く。同じ ID の実行は 1 つずつ。記録があれば、それを答える
  action begin(i: int): bool = all {
    val x = w.get(i)
    val id = idOf(x)
    val r = rec.get(id)
    all {
      x.st == 1, x.ph == 0, not(running.contains(id)),
      if (r == NONE) all { running' = running.union(Set(id)), w' = w.set(i, { ...x, ph: 1, a1: A_NONE, a2: A_NONE }) }
      else if (r == COMMITTED) all { running' = running, w' = w.set(i, { ...x, st: 2, told: T_COMMITTED }) }
      else if (r == ABORT_MOVED and REC_MOVED) all { running' = running, w' = w.set(i, retried(i, x, id)) }
      else all { running' = running, w' = w.set(i, failed(i, x, T_ABORTED)) },
      mv' = mv, rec' = rec, intents' = intents, applied' = applied,
    }
  }
  // 参加者 p が prepare に答える
  action prep(i: int, p: int): bool = all {
    val x = w.get(i)
    val id = idOf(x)
    val others = intents.get(p).exclude(Set(id))
    val moved = p == 2 and ((x.r == 0 and mv >= 1) or (x.r == 1 and mv == 1))
    val ownDone = OWNC and (applied.get(p) >= 0 or others.exists(j => rec.get(j) == COMMITTED))
    val ownPending = OWNC and others.exists(j => rec.get(j) == NONE)
    val conflict = not(OWNC) and or {
      applied.get(p) >= 0,                                          // T より後の版 (同じ続きの、確定した試みのもの)
      OWNA == 0 and others != Set(),
      (OWNA == 1 or OWNA == 3) and others.exists(j => not(x.abl.contains(j))),
    }
    // 数えずに消す intent (中止と決まった試みのもの)
    val cleaned = if (OWNC) others.filter(j => rec.get(j) >= ABORT_MOVED) else if (OWNA == 1) others.filter(j => x.abl.contains(j)) else Set()
    val a = if (moved) A_MOVED else if (ownDone) A_OWN else if (conflict) A_CONFLICT else A_OK
    all {
      x.st == 1, x.ph == 1, ansOf(x, p) == A_NONE,
      moved or ownDone or not(ownPending),                          // OWNC: 決まっていない同じ続きの試みの intent は、決まるまで待つ
      w' = w.set(i, setAns(x, p, a)),
      intents' = if (a == A_OK) intents.set(p, intents.get(p).exclude(cleaned).union(Set(id))) else intents,
      mv' = mv, rec' = rec, running' = running, applied' = applied,
    }
  }
  // anchor が決める。全部の参加者の答えを待つ (driveStep は prepare を並べて送り、全部の答えを受けてから決める)。全部が ok なら確定。
  // 「続きは確定した」の答えがあれば、それを答える。ほかに断った参加者があれば、その答えの 1 つを理由に中止する
  action decide(i: int, why: int): bool = all {
    val x = w.get(i)
    val id = idOf(x)
    val ans = Set(x.a1, x.a2)
    all {
      x.st == 1, x.ph == 1, not(ans.contains(A_NONE)),
      or {
        why == A_OK and ans == Set(A_OK),
        why == A_OWN and ans.contains(A_OWN),
        why >= A_MOVED and why != A_OWN and ans.contains(why) and not(ans.contains(A_OWN)),
      },
      running' = running.exclude(Set(id)),
      if (why == A_OK) all { rec' = rec.set(id, COMMITTED), w' = w.set(i, { ...x, st: 2, told: T_COMMITTED }) }
      else if (why == A_OWN) all { rec' = rec.set(id, ABORT_CONFLICT), w' = w.set(i, { ...x, st: 2, told: T_COMMITTED }) }
      else if (why == A_MOVED) all { rec' = rec.set(id, ABORT_MOVED), w' = w.set(i, retried(i, x, id)) }
      else all { rec' = rec.set(id, ABORT_CONFLICT), w' = w.set(i, failed(i, x, T_CONFLICT)) },
      mv' = mv, intents' = intents, applied' = applied,
    }
  }
  action abortLand(id: int, p: int): bool = all {
    rec.get(id) >= ABORT_MOVED, intents.get(p).contains(id),
    intents' = intents.set(p, if (ABORT_PREFIX) Set() else intents.get(p).exclude(Set(id))),
    mv' = mv, rec' = rec, running' = running, applied' = applied, w' = w,
  }
  action phase2(id: int, p: int): bool = all {
    rec.get(id) == COMMITTED, intents.get(p).contains(id),
    applied' = applied.set(p, id), intents' = intents.set(p, intents.get(p).exclude(Set(id))),
    mv' = mv, rec' = rec, running' = running, w' = w,
  }

  action step = {
    nondet i = WS.oneOf()
    nondet p = PARTS.oneOf()
    nondet id = IDS.oneOf()
    nondet why = Set(A_OK, A_MOVED, A_CONFLICT, A_OWN).oneOf()
    nondet r = Set(0, 1).oneOf()
    any { moveStart, moveEnd, resend(r), begin(i), prep(i, p), decide(i, why), abortLand(id, p), phase2(id, p) }
  }

  // ---- 不変条件 ----
  def quiet: bool = PARTS.forall(p => intents.get(p) == Set())
  def toldCommitted: bool = WS.exists(i => w.get(i).told == T_COMMITTED)
  val writeOnce = committedIds.size() <= 1
  val noLostAck = (quiet and toldCommitted) implies committedIds.exists(c => PARTS.forall(p => applied.get(p) == c))
  val noForeignApply = PARTS.forall(p => applied.get(p) < 0 or rec.get(applied.get(p)) == COMMITTED)
  val noWrongRefusal = WS.forall(i => not(w.get(i).wd))
  val noWrongBusy = WS.forall(i => not(w.get(i).wb))
  val noRouteFailure = WS.forall(i => w.get(i).told != T_CONFLICT and w.get(i).told != T_ABORTED)
  val idSafe = and { writeOnce, noLostAck, noForeignApply }
  val idGreen = and { idSafe, noWrongRefusal, noRouteFailure }
  val idGreenSeq = and { idGreen, noWrongBusy }

  // ---- witness ----
  // 中身の違う 2 つの試み (範囲表が違う) の一方が確定し、もう一方が、その確定の版か intent との競合で断られる (いまのコードが頼る形)
  val witnessTwoContents = not(IDS.exists(c => IDS.exists(j => c / 10 != j / 10 and rec.get(c) == COMMITTED and rec.get(j) == ABORT_CONFLICT)))
  // Worker 1 がやり直した試みで確定した後、送り直しの Worker 2 も、確定と答える
  val witnessResendCommitted = not(w.get(1).k >= 1 and committedIds != Set() and w.get(2).told == T_COMMITTED)
  // 送り直しが、Worker 1 の試みと並んで走り、Worker 1 の確定の後に答える
  val witnessResendConcurrent = not(w.get(2).told == T_COMMITTED and w.get(1).told == T_COMMITTED and w.get(2).k >= 1)
}

// ---- 問い 1: いまの規則 (NEW_ID と、中止と答えられた試みの ID を載せる OWN_ABORTED) -------------------------------------------------

// 送り直しがなければ、どの性質も成り立つ
module m23p_id_alone {
  import m23p_id_core(RESEND = 0, IDK = 0, NEWID = true, OWNA = 1, ABORT_PREFIX = false, REC_MOVED = false, OWNC = false, KMAX = 3).*
}
// 送り直しがあっても、2 つの試みが確定することはない (writeOnce)。後の試みは、先の試みの確定 (T より後の版) か intent と競合する
module m23p_id_today {
  import m23p_id_core(RESEND = 2, IDK = 0, NEWID = true, OWNA = 1, ABORT_PREFIX = false, REC_MOVED = false, OWNC = false, KMAX = 3).*
  // Worker 1 の試み 0 は Q に (not owner)、試み 1 は受け取り中の R に断られ、試み 2 (ID 12) が確定する。応答を失い、Worker 2 が、
  // 同じ範囲表 R で送り直す。Worker 2 は試み 0 (ID 10) から数え直し、ID 10 には記録がないので、確定した試みの intent と競合する。
  // 取引は確定したのに、利用者は失敗を受け取る
  run sameRoutingResendTest =
    init.then(moveStart)
        .then(begin(1)).then(prep(1, 1))                                 // Worker 1 の範囲表は古い (Q)。P は ok
        .then(prep(1, 2)).then(decide(1, A_MOVED))                       // Q は not owner。中止 (ID 0)。範囲表を取り替える (R)
        .then(begin(1)).then(prep(1, 1))                                 // 試み 1 (ID 11)。P は、中止した ID 0 の intent を数えない
        .then(prep(1, 2)).then(decide(1, A_MOVED))                       // R は受け取り中。中止 (ID 11)。同じ範囲表で次の試み (ID 12)
        .then(moveEnd).then(begin(1)).then(prep(1, 1)).then(prep(1, 2)).then(decide(1, A_OK))
        .expect(rec.get(12) == COMMITTED)
        .then(resend(1)).then(begin(2))                                  // Worker 2 は、範囲表 R で、試み 0 (ID 10) から数え直す
        .then(prep(2, 1)).then(prep(2, 2)).then(decide(2, A_CONFLICT))   // ID 10 は記録がない。ID 12 の intent と競合する
        .expect(w.get(2).told == T_CONFLICT and idSafe and not(noWrongRefusal))
}

// ---- 問い 1 の赤: 条件を 1 つずつ外す -------------------------------------------------------------------------------------------------

// 赤: OWN_ABORTED が、取引の ID の同じ intent を全部数えない。送り直しの試みが、確定する前の試みの intent を数えずに確定し、2 つ確定する
module m23p_id_red_own_prefix {
  import m23p_id_core(RESEND = 2, IDK = 0, NEWID = true, OWNA = 2, ABORT_PREFIX = false, REC_MOVED = false, OWNC = false, KMAX = 3).*
}
// 赤: やり直しの prepare が、中止と答えられた試みの intent を数えないが消さず (OWNA = 3)、abort が、取引の ID の同じ intent を全部消す。
// 中止した試みの abort が、確定した試みの intent を、phase 2 の前に消す。どちらか 1 つだけなら破れない (m23p_id_alone は消す形、
// m23p_id_keep_intents は消さない形で、abort は ID の intent だけを消す)
module m23p_id_red_abort_prefix {
  import m23p_id_core(RESEND = 0, IDK = 0, NEWID = true, OWNA = 3, ABORT_PREFIX = true, REC_MOVED = false, OWNC = false, KMAX = 3).*
}
module m23p_id_keep_intents {
  import m23p_id_core(RESEND = 0, IDK = 0, NEWID = true, OWNA = 3, ABORT_PREFIX = false, REC_MOVED = false, OWNC = false, KMAX = 3).*
}
// 赤: NEW_ID がない。受け取り中の R に断られた試みのやり直しが同じ ID になり、anchor が記録した中止を答える (送り直しがなくても)
module m23p_id_red_same_id {
  import m23p_id_core(RESEND = 0, IDK = 0, NEWID = false, OWNA = 1, ABORT_PREFIX = false, REC_MOVED = false, OWNC = false, KMAX = 3).*
}

// ---- 問い 1 の、送り直しに正しく答える形 (持ち主の判断が要る) -----------------------------------------------------------------------

// 同じ続きの試みを参加者が見分け (OWNC)、anchor は、範囲の移動で中止した記録に移動による断りを答える (REC_MOVED)。送り直しが
// Worker 1 と並んで走っても、確定した続きに、競合も中止も答えない。ただし、SQLITE_BUSY は残る (noWrongBusy が破れる): 同じ COMMIT の
// 2 つの実行の一方が、範囲の移動に断られ続けて試みを使い切り、SQLITE_BUSY を答えたとき、もう一方はまだ走っていて、確定し得る
module m23p_id_green_cont {
  import m23p_id_core(RESEND = 2, IDK = 0, NEWID = true, OWNA = 1, ABORT_PREFIX = false, REC_MOVED = true, OWNC = true, KMAX = 3).*
}
// 同じ規則で、送り直しが Worker 1 の答えの後に始まる (応答を失った利用者の送り直し)。SQLITE_BUSY も、確定した続きには答えない
module m23p_id_green_cont_seq {
  import m23p_id_core(RESEND = 1, IDK = 0, NEWID = true, OWNA = 1, ABORT_PREFIX = false, REC_MOVED = true, OWNC = true, KMAX = 3).*
}
// 同じ、送り直しが答えの後に始まる形で、いまの規則。確定した続きに、競合か中止を答える
module m23p_id_today_seq {
  import m23p_id_core(RESEND = 1, IDK = 0, NEWID = true, OWNA = 1, ABORT_PREFIX = false, REC_MOVED = false, OWNC = false, KMAX = 3).*
}
// 赤: OWNC だけ。送り直しの試み 0 が、中止した試みと同じ ID になり、anchor が記録した中止を答える
module m23p_id_red_cont_only {
  import m23p_id_core(RESEND = 1, IDK = 0, NEWID = true, OWNA = 1, ABORT_PREFIX = false, REC_MOVED = false, OWNC = true, KMAX = 3).*
}
// 赤: 参加者で見分けず、ID を同じ中身のやり直しの回数で数え (IDK = 1)、記録した移動の中止に断りを答える。送り直しの Worker が、
// Worker 1 の試みと同じ範囲表をたどれば、記録から答えるが、Worker 1 の確定の後に範囲が動くと、ID が合わず、競合する
module m23p_id_red_rec_only {
  import m23p_id_core(RESEND = 1, IDK = 1, NEWID = true, OWNA = 1, ABORT_PREFIX = false, REC_MOVED = true, OWNC = false, KMAX = 3).*
}
