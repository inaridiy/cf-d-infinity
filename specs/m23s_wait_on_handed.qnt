// M23s: 渡した行を、渡した側で待つ文 (未解決の問題 78 と、同じ不変条件の 2 つの形。不変条件 B と規則 4)
//
// 2026-11-24 に書いた。実装より先に書いたモデルである (計画書の規則 3)。
// 範囲の移動で行を渡すと、渡した側には、ack まで、行と intent (と行ロック) の写しが残る (応答が失われたときに渡し直すため)。移動より前に着いた
// 文が、渡した側で待っていることがある。待ちの場所は 3 つある。
//   1. intent の決着 (settleStep)。anchor に尋ね、答えのとおりに自分で決着させ (finalize、abort の手続き)、intent がなくなるまで繰り返す。
//      渡した行の intent の写しは、自分では決着させない (localIntents) ので、ack までなくならない。10 回で諦めて `stuck:` で失敗する (問題 78。
//      test/open/settle-on-handed-intent.test.ts)
//   2. 決着の手続きの中の転送。自分の手続きの finalize と abort は、取引のほかのグループの、渡した intent も転送し、その答えを待つ。動いていない
//      行を読む文が、動いた行の新しい持ち主の答えを待ち、転送が失われると、その誤りで失敗する
//   3. 行の待ち (waitForRow)。書き込みが、決まっていない取引の intent か行ロックの後ろに並ぶ。起こすのは、その行の決着とロックの解放だけで、
//      渡した行の決着は、渡した側では起きない。intent の待ち手は ack でも起こされない (dropLockCopies は、ロックの写しの待ち手だけを起こす)。
//      5 秒の `lock wait timeout` で失敗する
// モデル M5c の resolve は、「渡した」印のない intent だけを決着させ、決着を待つ文はない。M23h と M23 の読み手は、intent を移動と一緒に
// 動かし、渡した側の写しを持たない。M23e の待ち手 W は、写しを待ち、ack で起きる。
//
// 性質 (構造の規則)。文は、渡した行のことでは、渡した側で待たない (尋ねない、決着を待たない、並ばない)。渡した側の、渡した行の文は、どれも
// 同期区間の入口で断られ (NotOwner)、新しい持ち主で、届いた行と intent の上で答える。
//
// 舞台。シャード 0、1、2 と、動かない anchor (取引 W の決着を持つ)。W は、0 で、動くグループ G と、動かないグループ H に、intent を置いて prepare
// してある (HOLD = 0)。HOLD = 1 では、W は悲観の取引で、G の行のロックを持ち、終わり (finalize) は、そのときの持ち主へ届く (書いた行を
// 新しい持ち主へ送り直した取引。M23k)。ROUTE は、G の持ち主の列である。移動は 4 手 (start、pull、recv、ack) で、ack は移動を閉じる。ack が遅れる
// ことと失われることは、ack の手が (いつまでも) 来ないこととして表す。
// 文は 1 つで、利用者の文である。ROW が、触る行のグループ (1 は G、0 は H) を、KIND が、文の種類を決める。
//   KIND 0  読み取り時刻 T を進められない読み
//   KIND 1  最新を読む読み (autocommit、取引の最初の読み)
//   KIND 2  行を書く文 (最新を読み、行ロックを取る)
// 時刻は、W の確定の時刻 c が T 以下か (hi が偽)、T より大きいか (hi が真) だけを持つ。尋ねは、c が決まっていなければ、c を T より上へ押す。文が
// 渡した側に着いたのは移動の前なので、渡した時刻 m は T より大きい (着いたときに時計を T まで進める)。だから、c が T 以下なら、T は [c, m) にある。
// 新しい持ち主の、T の読みの答え (前の持ち主の土台と、自分の残した版) は、M23c と M23d が確かめた。ここでは、動いた列のどれかのシャードが
// 適用した W の確定のうち、c が T 以下のものを見る、として 1 手で答える。
//
// 文の進み。着く (持ち主でなければ NotOwner で、Worker が送り直す。受け取り中なら届くのを待つ) → 決着の繰り返し → 入口 → 答え (書き込みは、行が
// 空いていなければ並び、起こされたら着くところからやり直す)。
//
// 規則の条件 (定数)。
//   RULE         渡した行の intent の写しを、決着の待ちがどう扱うか
//                  0 いまのコード: 自分の intent と同じに、尋ねて決着させることを、TRIES 回まで繰り返し、残れば stuck で失敗する
//                  1 (案 a) 数えない。決着させる intent は、localIntents と同じ集合 (「渡した」印のないもの) である
//                  2 (案 b) 写しがなくなる (ack) まで待ち、文の期限が来たら、新しい持ち主へ行く
//                  3 (案 b') 写しがなくなるまで、文の期限より短く待ち、新しい持ち主へ行く
//                  4 (案 c) intent のある所で決着させる: 渡した先へ決着を転送し、その答えを待ってから、数えない
//   SETTLE_LOCAL 決着の手続きは、自分の intent だけを決着させ、転送しない (転送は、anchor の finalize と abort が運ぶ。M5e の LOCAL_FWD = false)
//   WAKE         行の待ち手を、いつ起こすか (決着と解放のほかに)。0 起こさない、1 ack、2 渡したとき (pull)、3 fence (move-start を適用したとき)
//   ENTER        同期区間の入口が、持っているかを確かめる (いまのコード)。false は赤
//   RESETTLE     入口が、届いていないグループに当たって戻したら (Reask)、届いた後に決着からやり直す (いまのコード)。false は赤
//   ATOMIC       決着に残りがないと見てから入口までに、何も挟まらない
//   RECHECK      入口は、決着していない自分の intent があれば、決着へ戻す
//   ORPHAN_SKIP  再駆動 (orphanStep) は、渡した行の写しを数えない
//   LOSSY        転送が失われることがある
//
// invariant
//   answerRight   答えは、移動がないときの答えである。KIND 0: W の c が T 以下なら新しい値、ほかは古い値 (後で確定する W も、c は T より大きい)。
//                 KIND 1: 文の前に確定した W は見え、確定していない W は見えない。KIND 2: W が決まった後の値の上に書く
//   noMoveFail    文は失敗しない (stuck、期限、転送の失敗)
//   waitsOnOwn    文は、渡した行のことで待たない。決着で止まらず、ほかのシャードの決着を待たず、並ぶのは、自分が持っている写しの後ろだけである
//   noAskHanded   渡した行の取引を、anchor に尋ねない (尋ねは c を押し、記録が消えていれば中止の記録を書く)
//   noFalseTomb   確定した取引の、中止の記録を、anchor に書かせない
//   noLost        確定した intent を捨てない
//   fewRounds     決着の繰り返しは、1 + (戻ってきた回数) 以下である (SETTLE_TRIES に届かない)
// temporal (どれも、ack は来ないことがある。移動の start も環境のもので、公平性を置かない)
//   readsOwn      動かない行の読みは、移動が進まず、anchor の phase 2 が届かなくても、いつか答える
//   reads         動く行の読みは、ack と phase 2 が届かなくても、いつか答える (pull と受け取りは進む)
//   writes        書き込みは、ack が届かなくても、いつか答える (W は決まり、phase 2 は届く)
//
// 置いていないこと。W は 1 つで、行は 1 つずつである。時刻の値 (T と m と床、押した後の取り直し) は M1、M23c、M23d が、期限の値は M23p が扱う。
// 前の持ち主への尋ねと入口の尋ね直しは M23g と M23p が扱う。再起動と、遅れた pull と ack は M5d が扱う。全表の読みは、claim の全部を
// 持っていなければ同じ入口で断られる (M23h) ので、1 行の文と同じとした。
module m23s_core {
  const ROUTE: List[int]
  const KIND: int
  const ROW: int
  const HOLD: int
  const RULE: int
  const SETTLE_LOCAL: bool
  const WAKE: int
  const ENTER: bool
  const RESETTLE: bool
  const ATOMIC: bool
  const RECHECK: bool
  const ORPHAN_SKIP: bool
  const LOSSY: bool
  const TRIES: int

  pure val SHARDS = Set(0, 1, 2)
  pure val MOVES_N = ROUTE.length() - 1
  pure def src(i: int): int = ROUTE[i - 1]
  pure def dst(i: int): int = ROUTE[i]
  // 文の進み
  pure val IDLE = 0
  pure val SENT = 1        // Worker が送った (か、シャードの中で、着くところからやり直す)
  pure val SETTLE = 2
  pure val ASK = 3
  pure val RES = 4
  pure val FWD = 5         // 決着の手続きが、転送の答えを待っている
  pure val PARK = 6        // 写しがなくなるのを待っている (案 b)
  pure val ENTERING = 7
  pure val REARRIVE = 8    // 赤 (RESETTLE = false): 届くのを待って、入口へ戻る
  pure val ROWWAIT = 9
  pure val OVER = 10
  // 結果
  pure val NONE = 0
  pure val ANSWERED = 1
  pure val STUCK = 2
  pure val BUSY = 3
  pure val NETFAIL = 4
  // W
  pure val UNDECIDED = 0
  pure val COMMITTED = 1
  pure val ABORTED = 2

  type Stmt = { st: int, at: int, tries: int, skip: bool, res: int, after: bool, woken: bool, ans: int, out: int }
  // 転送 (か、anchor の phase 2)。at: -1 まだ送っていない、-2 終わった
  type Walk = { at: int, named: int }

  // ---- 移動 (G の範囲) ----
  var mv: int
  var ph: int                 // 0 閉じている、1 fence の後、2 pull の後 (飛んでいる)、3 届いた (ack の前)
  // ---- G の行、W の intent かロック、「渡した」印、転送の記録 ----
  var row: int -> int
  var has: int -> bool
  var mark: int -> int
  var mtxn: Set[int]
  var pay: { row: int, has: bool }
  var appliedOn: Set[int]     // G の W を適用したシャード
  // ---- H (0 にあり続ける) ----
  var rowH: int
  var hasH: bool
  // ---- anchor ----
  var dec: int
  var hi: bool
  var pushed: bool
  var record: bool
  var tomb: bool              // 確定した取引の、中止の記録
  var p2: Walk
  // ---- 文 ----
  var q: Stmt
  var rf: Walk                // 文の決着の手続きの転送
  var lost: bool
  var askedHanded: bool

  pure val noStmt: Stmt = { st: IDLE, at: 0, tries: 0, skip: false, res: 0, after: false, woken: false, ans: 0, out: NONE }
  pure val noWalk: Walk = { at: -1, named: 0 }

  action init = all {
    mv' = 0, ph' = 0,
    row' = Map(0 -> 0, 1 -> 0, 2 -> 0), has' = Map(0 -> true, 1 -> false, 2 -> false), mark' = Map(0 -> 0, 1 -> 0, 2 -> 0),
    mtxn' = Set(), pay' = { row: 0, has: false }, appliedOn' = Set(),
    rowH' = 0, hasH' = (HOLD == 0),
    dec' = UNDECIDED, hi' = false, pushed' = false, record' = true, tomb' = false, p2' = noWalk,
    q' = noStmt, rf' = noWalk, lost' = false, askedHanded' = false,
  }

  val owner = if (mv == 0) 0 else dst(mv)
  def ownerOf(r: int): int = if (r == 0) 0 else owner
  // s が、G の範囲を受け取り中で、G がまだ届いていない
  def unarrived(s: int): bool = (ph == 1 or ph == 2) and s == dst(mv)
  // 文の行の、s にある写し (W の intent)。ロックは、決着の対象ではない
  def copyAt(s: int): bool = HOLD == 0 and (if (ROW == 0) s == 0 and hasH else has.get(s))
  def handedAt(s: int): bool = ROW == 1 and mark.get(s) > 0
  // 文の行を押さえているもの (intent かロック)
  def heldAt(s: int): bool = if (ROW == 0) s == 0 and hasH else has.get(s)

  action keepMove = all { mv' = mv, ph' = ph, pay' = pay }
  action keepW = all { dec' = dec, hi' = hi, pushed' = pushed, record' = record, tomb' = tomb }
  action keepRows = all { row' = row, has' = has, mark' = mark, mtxn' = mtxn, appliedOn' = appliedOn, rowH' = rowH, hasH' = hasH }
  action keepGhost = all { lost' = lost, askedHanded' = askedHanded }

  // ---- 移動 ----
  // 待ち手を起こす (文が s で G の行に並んでいれば)
  def wokenAt(s: int, on: bool): Stmt = if (on and q.st == ROWWAIT and q.at == s and ROW == 1) q.with("woken", true) else q
  action start = all {
    ph == 0, mv < MOVES_N,
    mv' = mv + 1, ph' = 1, pay' = pay,
    q' = wokenAt(src(mv + 1), WAKE == 3),
    keepRows, keepW, keepGhost, p2' = p2, rf' = rf,
  }
  action pull = all {
    ph == 1,
    val s = src(mv)
    all {
      ph' = 2, mv' = mv, pay' = { row: row.get(s), has: has.get(s) },
      mark' = mark.set(s, mv),
      mtxn' = if (has.get(s)) mtxn.union(Set(mv)) else mtxn,
      q' = wokenAt(s, WAKE == 2),
    },
    row' = row, has' = has, appliedOn' = appliedOn, rowH' = rowH, hasH' = hasH,
    keepW, keepGhost, p2' = p2, rf' = rf,
  }
  action recv = all {
    ph == 2,
    val d = dst(mv)
    all {
      ph' = 3, mv' = mv, pay' = { row: 0, has: false },
      row' = row.set(d, pay.row), has' = has.set(d, pay.has), mark' = mark.set(d, 0),
    },
    mtxn' = mtxn, appliedOn' = appliedOn, rowH' = rowH, hasH' = hasH, q' = q,
    keepW, keepGhost, p2' = p2, rf' = rf,
  }
  action ack = all {
    ph == 3,
    val s = src(mv)
    all {
      ph' = 0, mv' = mv, pay' = pay,
      has' = has.set(s, false), row' = row.set(s, 0),
      q' = wokenAt(s, WAKE == 1),
    },
    mark' = mark, mtxn' = mtxn, appliedOn' = appliedOn, rowH' = rowH, hasH' = hasH,
    keepW, keepGhost, p2' = p2, rf' = rf,
  }

  // ---- W の決着 ----
  action decideAs(outcome: int, h: bool): bool = all {
    dec == UNDECIDED,
    if (outcome == COMMITTED) pushed implies h else not(h),
    dec' = outcome, hi' = h,
    pushed' = pushed, record' = record, tomb' = tomb,
    keepMove, keepRows, keepGhost, p2' = p2, q' = q, rf' = rf,
  }
  action decide = any { decideAs(COMMITTED, false), decideAs(COMMITTED, true), decideAs(ABORTED, false) }
  // 自分のものとして持っている W の intent (かロック) を、答え outcome のとおりに決着させ、並んでいる文を起こす
  def ownG(s: int): bool = has.get(s) and mark.get(s) == 0
  action settleAt(s: int, outcome: int): bool = all {
    has' = if (ownG(s)) has.set(s, false) else has,
    row' = if (ownG(s) and outcome == COMMITTED) row.set(s, 1) else row,
    appliedOn' = if (ownG(s) and outcome == COMMITTED) appliedOn.union(Set(s)) else appliedOn,
    hasH' = (hasH and s != 0),
    rowH' = if (s == 0 and hasH and outcome == COMMITTED) 1 else rowH,
    lost' = (lost or (dec == COMMITTED and outcome == ABORTED and (ownG(s) or (s == 0 and hasH)))),
    mark' = mark, mtxn' = mtxn,
  }
  def wakes(s: int): bool = q.st == ROWWAIT and q.at == s and (if (ROW == 0) s == 0 and hasH else ownG(s))
  // 転送の次の先 (s が渡した印の移動が、転送の記録にある)
  def hop(s: int): Walk = if (mark.get(s) > 0 and mtxn.contains(mark.get(s))) { at: dst(mark.get(s)), named: mark.get(s) } else { at: -2, named: 0 }
  // anchor の phase 2。参加者 0 へ送り、転送される
  action p2send = all {
    HOLD == 0, dec != UNDECIDED, p2.at == -1,
    p2' = { at: 0, named: 0 },
    keepMove, keepRows, keepW, keepGhost, q' = q, rf' = rf,
  }
  // HOLD = 1: W は、書いた行を、いまの持ち主へ送り直して (M23k)、そこで 1 シャードで確定するか、終わる。持ち主のロックを放す。渡した側の写しは
  // 残る (持ち主の知らないシャードである)
  action endAtOwner = all {
    HOLD == 1, dec != UNDECIDED, p2.at == -1, not(unarrived(owner)),
    settleAt(owner, dec),
    p2' = { at: -2, named: 0 },
    q' = if (wakes(owner)) q.with("woken", true) else q,
    askedHanded' = askedHanded,
    keepMove, keepW, rf' = rf,
  }
  action p2deliver = all {
    p2.at >= 0,
    p2.named > 0 implies not(unarrived(p2.at)),
    settleAt(p2.at, dec),
    p2' = hop(p2.at),
    q' = if (wakes(p2.at)) q.with("woken", true) else q,
    askedHanded' = askedHanded,
    keepMove, keepW, rf' = rf,
  }
  // 中止の phase 2 は、失われることがある (送り直さない)
  action p2drop = all {
    dec == ABORTED, p2.at >= 0, HOLD == 0,
    p2' = { at: -2, named: 0 },
    keepMove, keepRows, keepW, keepGhost, q' = q, rf' = rf,
  }
  // anchor が、届け終えた記録を消す (TXN_RETAIN_MS = 1 時間の後)。文の期限 (5 秒) より長いので、動いている文はない
  action gc = all {
    dec == COMMITTED, p2.at == -2, record, HOLD == 0, q.st == IDLE or q.st == OVER,
    record' = false, dec' = dec, hi' = hi, pushed' = pushed, tomb' = tomb,
    keepMove, keepRows, keepGhost, p2' = p2, q' = q, rf' = rf,
  }
  // anchor の、いまの答え (決まっていなければ UNDECIDED。記録が消えていれば、中止と答え、中止の記録を書く)
  val status = if (dec == COMMITTED and not(record)) ABORTED else dec
  // シャードの再駆動。残っている intent を、anchor に尋ねて決着させる。ORPHAN_SKIP でなければ、渡した行の写しも尋ねる
  action orphan(s: int): bool = all {
    HOLD == 0, dec != UNDECIDED,
    ownG(s) or (s == 0 and hasH) or (not(ORPHAN_SKIP) and has.get(s)),
    tomb' = (tomb or (dec == COMMITTED and not(record))),
    settleAt(s, status),
    q' = if (wakes(s)) q.with("woken", true) else q,
    dec' = dec, hi' = hi, pushed' = pushed, record' = record, askedHanded' = askedHanded,
    keepMove, p2' = p2, rf' = rf,
  }

  // ---- 文 ----
  action keepForStmt = all { keepMove, p2' = p2 }
  // 文が始まる。Worker の範囲表は、いまのものか、初めのもの
  action beginAt(v: int): bool = all {
    q.st == IDLE,
    q' = noStmt.with("st", SENT).with("at", v).with("after", dec == COMMITTED),
    keepForStmt, keepRows, keepW, keepGhost, rf' = rf,
  }
  action begin = any { beginAt(0), beginAt(ownerOf(ROW)) }
  // シャードに着く。持ち主でなければ、Worker が、いまの持ち主へ送り直す。受け取り中なら、届くのを待つ
  action arrive = all {
    q.st == SENT,
    if (q.at != ownerOf(ROW)) q' = q.with("at", ownerOf(ROW))
    else all {
      ROW == 1 implies not(unarrived(q.at)),
      q' = q.with("st", SETTLE).with("tries", 0).with("skip", false).with("woken", false),
    },
    keepForStmt, keepRows, keepW, keepGhost, rf' = rf,
  }

  val sNow = q.at
  // 決着の待ちが相手にする intent がある
  val pending = copyAt(sNow) and not(q.skip) and not(RULE == 1 and handedAt(sNow))
  // 文の答え。新しい持ち主は、動いた列のどれかのシャードが適用した確定のうち、T 以下のものを見る (KIND 0)
  def answerAt(s: int): int =
    if (KIND == 0) {
      val seen = if (ROW == 0) rowH == 1 else if (s == owner) appliedOn != Set() else row.get(s) == 1
      if (seen and not(hi)) 1 else 0
    } else if (ROW == 0) rowH else row.get(s)
  // 同期区間の入口
  def entered: Stmt =
    if (ENTER and sNow != ownerOf(ROW)) q.with("st", SENT).with("at", ownerOf(ROW))
    else if (ENTER and ROW == 1 and unarrived(sNow)) q.with("st", if (RESETTLE) SENT else REARRIVE)
    else if (RECHECK and pending) q.with("st", SETTLE)
    else if (KIND == 2 and heldAt(sNow)) q.with("st", ROWWAIT).with("woken", false)
    else q.with("st", OVER).with("out", ANSWERED).with("ans", answerAt(sNow))
  // 決着の 1 回り
  action settle = all {
    q.st == SETTLE,
    if (not(pending)) q' = (if (ATOMIC) entered else q.with("st", ENTERING))
    else if (RULE == 0 and q.tries >= TRIES) q' = q.with("st", OVER).with("out", STUCK)
    else if ((RULE == 2 or RULE == 3) and handedAt(sNow)) q' = q.with("st", PARK)
    else q' = q.with("st", ASK),
    askedHanded' = (askedHanded or (pending and handedAt(sNow) and RULE != 2 and RULE != 3 and not(RULE == 0 and q.tries >= TRIES))),
    lost' = lost,
    keepForStmt, keepRows, keepW, rf' = rf,
  }
  action enterNow = all {
    q.st == ENTERING, q' = entered,
    keepForStmt, keepRows, keepW, keepGhost, rf' = rf,
  }
  action rearrive = all {
    q.st == REARRIVE,
    if (sNow != owner) q' = q.with("st", SENT).with("at", owner)
    else all { not(unarrived(sNow)), q' = q.with("st", ENTERING) },
    keepForStmt, keepRows, keepW, keepGhost, rf' = rf,
  }
  // anchor が尋ねを受けて答える。決まっていなければ、c を T より上へ押す
  action askAnchor = all {
    q.st == ASK,
    q' = q.with("st", RES).with("res", status),
    pushed' = (pushed or dec == UNDECIDED), tomb' = (tomb or (dec == COMMITTED and not(record))),
    dec' = dec, hi' = hi, record' = record,
    keepForStmt, keepRows, keepGhost, rf' = rf,
  }
  // 答えが届く。自分の intent を決着させる。SETTLE_LOCAL でなければ、渡した intent も転送し、その答えを待つ
  action answerBack = all {
    q.st == RES,
    if (q.res == UNDECIDED) all { keepRows, lost' = lost, rf' = rf, q' = q.with("st", SETTLE).with("skip", true) }
    else all {
      settleAt(sNow, q.res),
      val w = hop(sNow)
      if (not(SETTLE_LOCAL) and w.at >= 0) all { rf' = w, q' = q.with("st", FWD) }
      else all { rf' = noWalk, q' = q.with("st", SETTLE).with("tries", q.tries + 1).with("skip", RULE == 4 and handedAt(sNow)) },
    },
    askedHanded' = askedHanded,
    keepForStmt, keepW,
  }
  action fwdDeliver = all {
    q.st == FWD, rf.at >= 0, not(unarrived(rf.at)),
    settleAt(rf.at, q.res),
    val w = hop(rf.at)
    if (w.at >= 0) all { rf' = w, q' = q }
    else all { rf' = noWalk, q' = q.with("st", SETTLE).with("tries", q.tries + 1).with("skip", RULE == 4 and handedAt(sNow)) },
    askedHanded' = askedHanded,
    keepForStmt, keepW,
  }
  action fwdLose = all {
    LOSSY, q.st == FWD, rf.at >= 0,
    rf' = noWalk, q' = q.with("st", OVER).with("out", NETFAIL),
    keepForStmt, keepRows, keepW, keepGhost,
  }
  // 案 b: 写しがなくなったら続ける。期限 (b は文の期限、b' は短い期限) が来たら、入口へ行く
  action unpark = all {
    q.st == PARK, not(copyAt(sNow)),
    q' = q.with("st", SETTLE),
    keepForStmt, keepRows, keepW, keepGhost, rf' = rf,
  }
  action parkOver = all {
    q.st == PARK, copyAt(sNow),
    q' = if (RULE == 2) q.with("st", OVER).with("out", BUSY) else q.with("st", ENTERING),
    keepForStmt, keepRows, keepW, keepGhost, rf' = rf,
  }
  // 行の待ちから起きる。着くところからやり直す
  action wake = all {
    q.st == ROWWAIT, q.woken,
    q' = q.with("st", SENT),
    keepForStmt, keepRows, keepW, keepGhost, rf' = rf,
  }

  action stmtStep = any { begin, arrive, settle, enterNow, rearrive, askAnchor, answerBack, fwdDeliver, unpark, wake }
  action step = any {
    start, pull, recv, ack,
    decide, p2send, p2deliver, p2drop, endAtOwner, gc,
    { nondet s = oneOf(SHARDS) orphan(s) },
    stmtStep, fwdLose, parkOver,
  }

  // ---- 不変条件 ----
  val answered = q.out == ANSWERED
  val answerRight = answered implies and {
    KIND == 0 implies q.ans == (if (dec == COMMITTED and not(hi)) 1 else 0),
    KIND == 1 implies ((q.after implies q.ans == 1) and (q.ans == 1 implies dec == COMMITTED)),
    KIND == 2 implies (dec != UNDECIDED and q.ans == (if (dec == COMMITTED) 1 else 0)),
  }
  val noMoveFail = q.out == NONE or q.out == ANSWERED
  val waitsOnOwn = and {
    q.st != FWD,
    q.st == PARK implies not(handedAt(sNow)),
    (q.st == ROWWAIT and not(q.woken)) implies (heldAt(sNow) and not(handedAt(sNow))),
  }
  val noAskHanded = not(askedHanded)
  val noFalseTomb = not(tomb)
  val noLost = not(lost)
  val fewRounds = q.tries <= 1 + mv / 2
  val m23sSafe = answerRight and noMoveFail and waitsOnOwn and noAskHanded and noFalseTomb and noLost and fewRounds
  // 答えと書き込みだけ (待ちを見ない)
  val m23sData = answerRight and noLost

  // ---- witness ----
  // 渡した側で W を尋ねている間に行が渡され、ack の前に、新しい持ち主で答える (試験 settle-on-handed-intent の順序)
  val witnessAnsweredBeforeAck = not(answered and ph == 3 and q.after and mv == 1 and has.get(0) and q.at == 1 and p2.at == -1)
  // 文が、ack の前に、新しい持ち主で、届いた intent を自分で決着させた
  val witnessSettledAtDest = not(answered and ph == 3 and appliedOn == Set(1) and p2.at == -1)
  // T が [c, m) の読み。W は c <= T で確定し、渡した側は適用していない
  val witnessInWindow = not(answered and KIND == 0 and dec == COMMITTED and not(hi) and appliedOn == Set(1) and ph == 3)
  // 押した後の確定は、見えない
  val witnessPushed = not(answered and pushed and dec == COMMITTED and hi and q.ans == 0)
  // 中止された W
  val witnessAborted = not(answered and dec == ABORTED and mv == 1 and ph == 3 and q.ans == 0)
  // 2 回目の移動の最中か後に答える
  val witnessSecondMove = not(answered and mv == 2 and q.ans == 1)
  // 範囲が戻り、文が、渡した側 (いまは持ち主) で答える
  val witnessReturned = not(answered and mv == 2 and owner == 0 and q.at == 0 and q.ans == 1 and appliedOn == Set(0) and mtxn == Set(1, 2))
  // 並んでいた書き込みが、渡したときに起こされて、新しい持ち主で書く
  val witnessWriterMoved = not(answered and KIND == 2 and q.at == 1 and ph == 3 and q.ans == 1 and p2.at == -2)
  // 新しい持ち主でも、決まっていない W の後ろに並ぶ
  val witnessWaitsAtDest = not(q.st == ROWWAIT and q.at == 1 and not(q.woken) and has.get(1) and ph == 3)
  // 動かない行を読む文が、移動の途中で、自分の intent を決着させて答える
  val witnessOwnRow = not(answered and ROW == 0 and q.ans == 1 and ph == 2 and not(hasH) and p2.at == -1)

  // ---- 活性 ----
  val vars = (mv, ph, row, has, mark, mtxn, pay, appliedOn, rowH, hasH, dec, hi, pushed, record, tomb, p2, q, rf, lost, askedHanded)
  // 案 b' の短い期限は来る。案 b の文の期限は、公平性を置かない
  action parkShort = all { RULE == 3, parkOver }
  temporal fairStmt = weakFair(stmtStep, vars) and weakFair(decide, vars) and weakFair(parkShort, vars)
  temporal fairMove = weakFair(pull, vars) and weakFair(recv, vars)
  temporal fairPhase2 = weakFair(p2send, vars) and weakFair(p2deliver, vars) and weakFair(endAtOwner, vars) and SHARDS.forall(s => weakFair(orphan(s), vars))
  temporal readsOwn = fairStmt implies eventually(answered)
  temporal reads = (fairStmt and fairMove) implies eventually(answered)
  temporal writes = (fairStmt and fairMove and fairPhase2) implies eventually(answered)
}

// ---- 規則 (緑): 案 a、決着は自分の intent だけ、渡したときに起こす ------------------------------------------------------------
// 移動 1 回。読み取り時刻を進められない読み
module m23s_green_snap {
  import m23s_core(ROUTE = [0, 1], KIND = 0, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
  // T が [c, m) の読み。渡した側で W を尋ねている間に行が渡され、ack の前に、新しい持ち主で、届いた intent を決着させて答える
  run windowTest =
    init.then(decideAs(COMMITTED, false)).then(beginAt(0)).then(arrive).then(settle)
        .then(start).then(pull).then(recv)
        .then(askAnchor).then(answerBack)
        .expect(has.get(0) and mark.get(0) == 1 and has.get(1))
        .then(settle)                                        // 残るのは渡した行の写しだけ。入口が断り、Worker が 1 へ送り直す
        .expect(q.st == SENT and q.at == 1 and q.tries == 1)
        .then(arrive).then(settle).then(askAnchor).then(answerBack).then(settle)
        .expect(answered and q.ans == 1 and has.get(0) and ph == 3 and appliedOn == Set(1) and m23sSafe)
}
// 移動 1 回。最新の読み
module m23s_green_latest {
  import m23s_core(ROUTE = [0, 1], KIND = 1, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
// 移動 1 回。書き込み
module m23s_green_write {
  import m23s_core(ROUTE = [0, 1], KIND = 2, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
  // 決まっていない W の後ろに並んだ書き込み。渡したときに起こされ、新しい持ち主で、届いた intent の後ろに並び直す
  run wokenTest =
    init.then(beginAt(0)).then(arrive).then(settle).then(askAnchor).then(answerBack).then(settle)
        .expect(q.st == ROWWAIT and q.at == 0)
        .then(start).then(pull).expect(q.woken)
        .then(wake).then(arrive).then(recv).then(arrive).then(settle).then(askAnchor).then(answerBack).then(settle)
        .expect(q.st == ROWWAIT and q.at == 1)
        .then(decideAs(COMMITTED, true)).then(p2send).then(p2deliver).then(p2deliver)
        .then(wake).then(arrive).then(settle)
        .expect(answered and q.ans == 1 and ph == 3 and m23sSafe)
}
// 鎖 (0 → 1 → 2)
module m23s_green_snap_chain {
  import m23s_core(ROUTE = [0, 1, 2], KIND = 0, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
// 戻り (0 → 1 → 0)
module m23s_green_snap_return {
  import m23s_core(ROUTE = [0, 1, 0], KIND = 0, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
// 鎖 (0 → 1 → 2)
module m23s_green_latest_chain {
  import m23s_core(ROUTE = [0, 1, 2], KIND = 1, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
// 戻り (0 → 1 → 0)
module m23s_green_latest_return {
  import m23s_core(ROUTE = [0, 1, 0], KIND = 1, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
// 鎖 (0 → 1 → 2)
module m23s_green_write_chain {
  import m23s_core(ROUTE = [0, 1, 2], KIND = 2, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
// 戻り (0 → 1 → 0)
module m23s_green_write_return {
  import m23s_core(ROUTE = [0, 1, 0], KIND = 2, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
// 動かない行の読み。同じ取引の、動く行の intent がある
module m23s_green_own {
  import m23s_core(ROUTE = [0, 1], KIND = 1, ROW = 0, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
  // 動かない行 H の読み。決着の手続きは、自分の intent だけを決着させ、動いた行の新しい持ち主を待たない
  run ownTest =
    init.then(start).then(pull).then(decideAs(COMMITTED, false)).then(beginAt(0)).then(arrive).then(settle).then(askAnchor).then(answerBack).then(settle)
        .expect(answered and q.ans == 1 and ph == 2 and m23sSafe)
}
// 動かない行の書き込み
module m23s_green_own_write {
  import m23s_core(ROUTE = [0, 1], KIND = 2, ROW = 0, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
// 起こすのを fence にした形 (戻り)
module m23s_green_fence_write {
  import m23s_core(ROUTE = [0, 1, 0], KIND = 2, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 3, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
// W の行ロックの後ろの書き込み (戻り)
module m23s_green_lock {
  import m23s_core(ROUTE = [0, 1, 0], KIND = 2, ROW = 1, HOLD = 1, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
module m23s_green_lock_fence {
  import m23s_core(ROUTE = [0, 1, 0], KIND = 2, ROW = 1, HOLD = 1, RULE = 1, SETTLE_LOCAL = true, WAKE = 3, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
// 決着から入口までに手が挟まってもよい形: 入口が、決着していない自分の intent を見たら戻す (戻り)
module m23s_green_recheck {
  import m23s_core(ROUTE = [0, 1, 0], KIND = 0, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = false, RECHECK = true, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
module m23s_green_recheck_write {
  import m23s_core(ROUTE = [0, 1, 0], KIND = 2, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = false, RECHECK = true, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}

// 移動 3 回 (HEAVY)
module m23s_green_snap_return3 {
  import m23s_core(ROUTE = [0, 1, 0, 1], KIND = 0, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
module m23s_green_snap_chain3 {
  import m23s_core(ROUTE = [0, 1, 2, 0], KIND = 0, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
module m23s_green_latest_return3 {
  import m23s_core(ROUTE = [0, 1, 0, 1], KIND = 1, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
module m23s_green_latest_chain3 {
  import m23s_core(ROUTE = [0, 1, 2, 0], KIND = 1, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
module m23s_green_write_return3 {
  import m23s_core(ROUTE = [0, 1, 0, 1], KIND = 2, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
module m23s_green_write_chain3 {
  import m23s_core(ROUTE = [0, 1, 2, 0], KIND = 2, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}

// ---- 比べた形と赤 ---------------------------------------------------------------------------------------------------------
// 赤: いまのコード。写しを、自分の intent と同じに決着させようとする (試験 settle-on-handed-intent)
module m23s_red_today {
  import m23s_core(ROUTE = [0, 1], KIND = 0, ROW = 1, HOLD = 0, RULE = 0, SETTLE_LOCAL = false, WAKE = 0, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = false, LOSSY = false, TRIES = 2).*
  // test/open/settle-on-handed-intent.test.ts。書き込みは新しい持ち主で適用され、文は stuck で失敗する
  run stuckTest =
    init.then(decideAs(COMMITTED, false)).then(beginAt(0)).then(arrive).then(settle)
        .then(start).then(pull).then(recv)
        .then(askAnchor).then(answerBack).then(fwdDeliver)
        .expect(appliedOn == Set(1) and has.get(0))
        .then(settle).then(askAnchor).then(answerBack).then(fwdDeliver)
        .then(settle)
        .expect(q.out == STUCK and not(noMoveFail) and m23sData)
  // ack が先に届けば、写しは消え、文は新しい持ち主で答える
  run ackFirstTest =
    init.then(decideAs(COMMITTED, false)).then(beginAt(0)).then(arrive).then(settle)
        .then(start).then(pull).then(recv)
        .then(askAnchor).then(answerBack).then(fwdDeliver).then(ack).then(settle)
        .then(arrive).then(settle)
        .expect(answered and q.ans == 1)
}
module m23s_red_today_latest {
  import m23s_core(ROUTE = [0, 1], KIND = 1, ROW = 1, HOLD = 0, RULE = 0, SETTLE_LOCAL = false, WAKE = 0, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = false, LOSSY = false, TRIES = 2).*
}
module m23s_red_today_write {
  import m23s_core(ROUTE = [0, 1], KIND = 2, ROW = 1, HOLD = 0, RULE = 0, SETTLE_LOCAL = false, WAKE = 0, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = false, LOSSY = false, TRIES = 2).*
}
// 赤: いまのコードで、転送が失われる
module m23s_red_today_lossy {
  import m23s_core(ROUTE = [0, 1], KIND = 1, ROW = 1, HOLD = 0, RULE = 0, SETTLE_LOCAL = false, WAKE = 0, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = false, LOSSY = true, TRIES = 2).*
}
// 赤: いまのコードで、動いていない行の読み。決着の手続きが、動いた行の転送の答えを待ち、失われると失敗する
module m23s_red_today_own {
  import m23s_core(ROUTE = [0, 1], KIND = 1, ROW = 0, HOLD = 0, RULE = 0, SETTLE_LOCAL = false, WAKE = 0, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = false, LOSSY = true, TRIES = 2).*
  // 動いていない行 H の読みが、動いた行 G の転送を待ち、転送が失われて失敗する
  run forwardLostTest =
    init.then(start).then(pull).then(recv).then(ack).then(decideAs(COMMITTED, false))
        .then(beginAt(0)).then(arrive).then(settle).then(askAnchor).then(answerBack)
        .expect(q.st == FWD and rowH == 1)
        .then(fwdLose)
        .expect(q.out == NETFAIL)
}
// 赤: 案 a だけ (決着の手続きは転送し、行の待ち手は起こさない)
module m23s_red_rule_only {
  import m23s_core(ROUTE = [0, 1], KIND = 2, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = false, WAKE = 0, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
// 赤: 案 a で、決着の手続きが転送する。渡す前に尋ね、渡した後に答えが届いた文が、新しい持ち主の答えを待つ
module m23s_red_settle_fwd {
  import m23s_core(ROUTE = [0, 1], KIND = 1, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = false, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
// 赤: 行の待ち手を起こさない (いまの intent の待ち手)
module m23s_red_no_wake {
  import m23s_core(ROUTE = [0, 1], KIND = 2, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 0, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
  // 並んだ書き込みを、誰も起こさない。W は確定し、移動は閉じ、行を押さえるものはどこにもない
  run neverWokenTest =
    init.then(beginAt(0)).then(arrive).then(settle).then(askAnchor).then(answerBack).then(settle)
        .then(start).then(pull).then(recv)
        .then(decideAs(COMMITTED, true)).then(p2send).then(p2deliver).then(p2deliver).then(ack)
        .expect(q.st == ROWWAIT and q.at == 0 and not(q.woken) and not(has.get(0)) and not(has.get(1)) and p2.at == -2 and ph == 0)
}
// 赤: ack で起こす (いまのロックの待ち手)。intent の後ろ
module m23s_red_wake_ack {
  import m23s_core(ROUTE = [0, 1], KIND = 2, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 1, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
// 赤: ack で起こす。W の行ロックの後ろ
module m23s_red_wake_ack_lock {
  import m23s_core(ROUTE = [0, 1], KIND = 2, ROW = 1, HOLD = 1, RULE = 1, SETTLE_LOCAL = true, WAKE = 1, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
  // W は新しい持ち主で確定してロックを放した。渡した側の写しの後ろの書き込みは、ack まで待つ
  run lockCopyTest =
    init.then(beginAt(0)).then(arrive).then(settle)
        .expect(q.st == ROWWAIT)
        .then(start).then(pull).then(recv).then(decideAs(COMMITTED, false)).then(endAtOwner)
        .expect(q.st == ROWWAIT and not(q.woken) and has.get(0) and not(has.get(1)) and not(waitsOnOwn))
}
// 赤 (案 b): 写しがなくなるまで、文の期限まで待つ
module m23s_red_until_deadline {
  import m23s_core(ROUTE = [0, 1], KIND = 1, ROW = 1, HOLD = 0, RULE = 2, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
  run busyTest =
    init.then(decideAs(COMMITTED, false)).then(beginAt(0)).then(arrive).then(settle).then(start).then(pull).then(recv)
        .then(askAnchor).then(answerBack).then(settle)
        .expect(q.st == PARK)
        .then(parkOver).expect(q.out == BUSY)
}
// 赤 (案 b'): 写しがなくなるまで、文の期限より短く待つ。答えは正しく、失敗もしないが、待つ
module m23s_red_bounded_wait {
  import m23s_core(ROUTE = [0, 1], KIND = 1, ROW = 1, HOLD = 0, RULE = 3, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
// 赤 (案 c): intent のある所で決着させ、その答えを待つ。答えは正しいが、新しい持ち主の答えを待ち、失われると失敗する
module m23s_red_where_it_lives {
  import m23s_core(ROUTE = [0, 1], KIND = 1, ROW = 1, HOLD = 0, RULE = 4, SETTLE_LOCAL = false, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
  // 新しい持ち主の答えを待ってから、入口で断られて送り直す
  run whereTest =
    init.then(decideAs(COMMITTED, false)).then(beginAt(0)).then(arrive).then(settle).then(start).then(pull).then(recv)
        .then(askAnchor).then(answerBack).expect(q.st == FWD)
        .then(fwdDeliver).then(settle).expect(q.st == SENT and q.at == 1)
        .then(arrive).then(settle).expect(answered and q.ans == 1 and ph == 3)
}
module m23s_red_where_snap {
  import m23s_core(ROUTE = [0, 1], KIND = 0, ROW = 1, HOLD = 0, RULE = 4, SETTLE_LOCAL = false, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = false, TRIES = 2).*
}
// 赤: 案 a で、入口が、持っているかを確かめない。T が [c, m) の読みに、渡した側が、適用していない行で答える
module m23s_red_no_enter {
  import m23s_core(ROUTE = [0, 1], KIND = 0, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = false, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
  run staleTest =
    init.then(decideAs(COMMITTED, false)).then(beginAt(0)).then(arrive).then(settle).then(start).then(pull)
        .then(askAnchor).then(answerBack).then(settle)
        .expect(answered and q.at == 0 and q.ans == 0 and not(answerRight))
}
module m23s_red_no_enter_latest {
  import m23s_core(ROUTE = [0, 1], KIND = 1, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = false, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
// 赤: 届いていないグループに当たって戻った文が、届いた後に決着をやり直さない (戻り)
module m23s_red_no_resettle {
  import m23s_core(ROUTE = [0, 1, 0], KIND = 0, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = false,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
  run returnedTest =
    init.then(decideAs(COMMITTED, false)).then(beginAt(0)).then(arrive).then(settle)
        .then(start).then(pull).then(recv).then(ack).then(start).then(pull)
        .then(askAnchor).then(answerBack).then(settle)
        .expect(q.st == REARRIVE)
        .then(recv).then(rearrive).then(enterNow)
        .expect(answered and q.ans == 0 and has.get(0) and not(answerRight))
}
// 赤: 決着に残りがないと見てから入口までに、戻ってきたグループが届く
module m23s_red_split_enter {
  import m23s_core(ROUTE = [0, 1, 0], KIND = 0, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = false, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
  run gapTest =
    init.then(decideAs(COMMITTED, false)).then(beginAt(0)).then(arrive).then(settle)
        .then(start).then(pull).then(recv).then(ack).then(start).then(pull)
        .then(askAnchor).then(answerBack).then(settle)
        .expect(q.st == ENTERING)
        .then(recv).then(enterNow)
        .expect(answered and q.ans == 0 and has.get(0) and not(answerRight))
}
module m23s_red_split_enter_latest {
  import m23s_core(ROUTE = [0, 1, 0], KIND = 1, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = false, RECHECK = false, ORPHAN_SKIP = true, LOSSY = true, TRIES = 2).*
}
// 赤: 再駆動が、渡した行の写しを尋ねる。ack が記録の保持 (1 時間) より遅れると、確定した取引の中止の記録を書く
module m23s_red_orphan_asks {
  import m23s_core(ROUTE = [0, 1], KIND = 1, ROW = 1, HOLD = 0, RULE = 1, SETTLE_LOCAL = true, WAKE = 2, ENTER = true, RESETTLE = true,
                   ATOMIC = true, RECHECK = false, ORPHAN_SKIP = false, LOSSY = true, TRIES = 2).*
  run tombTest =
    init.then(start).then(pull).then(recv).then(decideAs(COMMITTED, false)).then(p2send).then(p2deliver).then(p2deliver).then(gc)
        .expect(has.get(0) and not(has.get(1)) and appliedOn == Set(1))
        .then(orphan(0)).expect(tomb)
}
