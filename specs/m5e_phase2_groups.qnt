// M5e: 2 つの範囲に書いた取引の phase 2 の転送 (未解決の問題 79)
//
// 2026-11-24 に書いた。実装より先に書いたモデルである (計画書の規則 3)。
// M5c (m5c_phase2_return.qnt) の転送は、グループが 1 つで、参加者も 1 つである。転送の列は、そのグループの移動の列なので止まる。実装の
// 転送は、運んだ piece (グループと、運んだ移動の epoch) を名前で持つが、受けたシャードは、名前を到着の待ちにだけ使い、その取引の、ほかの
// グループの記録も全部たどる (kernel.ts の finalizeStep と abortStep の forwards(req.txn))。2 つのグループの列がつながると輪ができ、anchor は
// phase 2 を届け終えない (test/open/forwarded-phase2-cycles.test.ts)。
//
// 舞台。シャード 0、1、2 (試験の s0、s1、s3) と、動かない anchor。グループ Z と Y に、取引 W の intent が 1 つずつある (初めの持ち主は HOME_Z と
// HOME_Y)。ROUTE が、移動の列 (グループ、渡す側、受け取る側) を決める。移動は、前の移動を閉じてから始まる (Meta の moves-overlap。どの ROUTE も、
// 隣の移動と親か子が重なる) し、受け取る側は、始まるときに範囲を持たない (child-owns)。移動の手は、M5c と同じ (start、pull、recv、ack、finish) で
// ある。どの列でも、途中で止まってよい。
//
// 終わりの要求 (finalize か abort。COMMITTED が決める) は、出どころが 3 つある。
//   anchor から   DIRECT のシャードに 1 つずつ。piece の名前を持たない。確定では、失敗すれば anchor が送り直し (done = 0 の再駆動)、全部が
//                 答えれば届け終える。中止では、1 度だけ送る (decideAbort の background。失敗しても送り直さない)
//   転送          piece の名前 (グループと移動の epoch) を持つ。要求は、転送した先の答えを待ってから答える。モデルでは、出どころ o の要求が
//                 1 つも飛んでいなければ、o は答えた、とする (入れ子の待ちと同じ。輪は、同じ要求が飛び続ける、終わらない走りになる)
//   シャードの中  読みの決着 (settleStep)、再駆動 (orphanStep)、表定義の適用 (settleAllStep) が、anchor に尋ねた後に、自分の手続きとして呼ぶ。
//                 名前を持たない。呼んだ者 (利用者の文) が、答えを待つ
// 要求は、シャードの 1 手で処理する。名前のある要求は、名前のグループを受け取り中なら、届くまで待つ (WAIT)。届いた後に、次をする。
//   1. 「渡した」印のない、自分の intent を全部決着させる (localIntents。名前に依らない)
//   2. 「渡した」印の移動が転送の記録 (__moved_txn) にあるグループのうち、規則が許すものを、渡した先へ転送する (forwards)
//
// 規則の条件 (定数)。
//   PIECES       名前のある要求は、名前のグループの記録だけをたどる (直し)。false は、いまのコード (全部たどる)
//   LATER        名前のある要求は、名前の piece の epoch より後の移動の記録だけをたどる (行ロックの転送 forwardsOf の after と同じ向き)
//   LATER_MAX    LATER で、複数の名前の epoch の最大と比べる (赤)。false は、比べる相手を、名前ごと (PIECES) か、最小 (PIECES でないとき) にする
//   WAIT         名前のグループの到着を待つ。false は赤
//   FOLLOW_STALE 「渡した」印の移動に限らず、残っている記録を全部たどる (M5c と同じ赤)
//   LOCAL_FWD    シャードの中の決着も転送する (いまのコード)。false は、自分の intent だけを決着させ、転送しない
//   LOCALS       シャードの中の決着の回数
//   LOSE         失われる要求か答えの数 (シャードの再起動も、そこで待つ要求の失敗として、これに含まれる)
//   INTENTS      W の intent があるグループ
//   LOCKS        W の行ロック (読んだだけの行。M23r) があるグループ。確定の適用は取引の終わりでもあり、運んだロックの記録
//                (__carried) の先へ、終わりを転送する (END_FWD)。転送された終わりは、それより後の移動の記録にだけ転送する (M23n)
//   EARLY        ロックより先に届いた終わりを覚える (M23r)
//   LOCAL_DROPS  シャードの中の決着が、転送せずに、運んだロックの記録を消す (赤)
//
// invariant
//   boundedForwards   1 つの出どころの、1 回の試みの転送の数は、移動の数以下である (どの移動の記録も、1 回ずつしかたどらない)
//   deliveredApplied  確定を届け終えたなら、どのグループの書き込みも適用されている
//   noLostWrite       確定した intent を、presumed abort で捨てない
//   settledAtEnd      届け終えて、移動を全部閉じたら、intent はどこにも残らない
//   localNoWait       シャードの中の決着は、ほかのシャードの答えを待たない
//   endReleases       確定を届け終えて、飛んでいる移動がなければ、取引の行ロックはどこにもない (M23r)
// temporal
//   finalized  (確定) どの参加者の書き込みも、いつか適用される
//   learns     (確定) anchor は、いつか届け終えたと知る
//   quiets     終わりの要求は、いつか飛ばなくなる (転送は終わる)
//   cleared    (中止) intent は、いつか、どこにも残らない
//
// 置いていないこと。中止と unlock の、行ロックの終わり (M23r)。渡した側が、ロックを持ったまま再起動すること (M23r の DURABLE)。遅れた pull と
// ack (M5d)。グループを途中で切る piece (M18)。1 つの取引の、2 つの試み。
module m5e_core {
  const ROUTE: List[(int, int, int)]
  const HOME_Z: int
  const HOME_Y: int
  const DIRECT: Set[int]
  const COMMITTED: bool
  const PIECES: bool
  const LATER: bool
  const LATER_MAX: bool
  const WAIT: bool
  const FOLLOW_STALE: bool
  const LOCAL_FWD: bool
  const LOCALS: int
  const LOSE: int
  const INTENTS: Set[int]
  const LOCKS: Set[int]
  const EARLY: bool
  const LOCAL_DROPS: bool

  pure val Z = 1
  pure val Y = 2
  pure val GROUPS = Set(Z, Y)
  pure val SHARDS = Set(0, 1, 2)
  // 出どころ。0 から 2 は、anchor がそのシャードへ送ったもの。3 はシャードの中の決着
  pure val LOCAL = 3
  pure val ORIGINS = Set(0, 1, 2, LOCAL)
  pure val MOVES_N = ROUTE.length()
  pure val MOVES = 1.to(MOVES_N)
  pure def grp(i: int): int = ROUTE[i - 1]._1
  pure def src(i: int): int = ROUTE[i - 1]._2
  pure def dst(i: int): int = ROUTE[i - 1]._3
  pure val CAP = MOVES_N + 1
  pure val KEYS = tuples(SHARDS, GROUPS)
  // 移動の進み
  pure val IDLE = 0
  pure val STARTED = 1
  pure val FLYING = 2
  pure val ARRIVED = 3
  pure val ACKED = 4
  pure val CLOSED = 5

  // names: 運んだ piece の名前 (グループ、移動)。空は、名前を持たない要求
  // end: 行ロックの終わりの転送 (M23r の END_FWD)。via は、そのロックを運んだ移動
  type Msg = { o: int, to: int, names: Set[(int, int)], end: bool, via: int }

  var mv: int -> int
  var carry: int -> bool
  // intent の写し (シャード、グループ)
  var has: (int, int) -> bool
  // 「渡した」印。渡した移動の番号で、0 は印なし
  var mark: (int, int) -> int
  // 転送の記録 (__moved_txn)。渡す側は、移動の番号で決まる
  var mtxn: Set[(int, int)]
  var msgs: Set[Msg]
  var fwd: int -> int           // 出どころの、いまの試みの転送の数 (CAP まで数える)
  var failed: int -> bool       // anchor の要求が失敗した (送り直す前)
  var settled: int -> bool      // グループの intent が決着した (確定なら適用、中止なら消した)
  var record: bool
  var lost: bool
  var locals: int
  var loses: int
  // LOCKS: 取引が読んだだけの行のロック (グループごとに 1 つ。intent のない行) と、運んだ記録 (__carried)、先に届いた終わり
  var lk: (int, int) -> bool
  var carryL: int -> bool
  var lrec: Set[(int, int)]
  var early: Set[int]

  pure def direct(s: int): Msg = { o: s, to: s, names: Set(), end: false, via: 0 }
  pure def fwdTo(o: int, d: int, ns: Set[(int, int)]): Msg = { o: o, to: d, names: ns, end: false, via: 0 }

  action init = all {
    mv' = MOVES.mapBy(_ => IDLE),
    carry' = MOVES.mapBy(_ => false),
    has' = KEYS.mapBy(k => INTENTS.contains(k._2) and (k == (HOME_Z, Z) or k == (HOME_Y, Y))),
    mark' = KEYS.mapBy(_ => 0),
    mtxn' = Set(),
    msgs' = DIRECT.map(s => direct(s)),
    fwd' = ORIGINS.mapBy(_ => 0),
    failed' = ORIGINS.mapBy(_ => false),
    settled' = GROUPS.mapBy(g => not(INTENTS.contains(g))),
    record' = true, lost' = false, locals' = 0, loses' = 0,
    lk' = KEYS.mapBy(k => LOCKS.contains(k._2) and (k == (HOME_Z, Z) or k == (HOME_Y, Y))), carryL' = MOVES.mapBy(_ => false), lrec' = Set(), early' = Set(),
  }

  def flyingOf(o: int): bool = msgs.exists(m => m.o == o)
  def delivered: bool = DIRECT.forall(o => not(flyingOf(o)) and not(failed.get(o)))
  def unarrived(s: int, g: int): bool = MOVES.exists(i => grp(i) == g and dst(i) == s and (mv.get(i) == STARTED or mv.get(i) == FLYING))
  def allClosed: bool = MOVES.forall(i => mv.get(i) == CLOSED)
  def noIntent: bool = KEYS.forall(k => not(has.get(k)))
  action keepMoves = all { mv' = mv, carry' = carry, mark' = mark, mtxn' = mtxn }
  action keepLocks = all { lk' = lk, carryL' = carryL, lrec' = lrec, early' = early }
  action keepEnds = all { msgs' = msgs, fwd' = fwd, failed' = failed, locals' = locals, loses' = loses }

  // ---- 移動 ----
  action start(i: int): bool = all {
    mv.get(i) == IDLE, if (i == 1) true else mv.get(i - 1) == CLOSED,
    mv' = mv.set(i, STARTED),
    carry' = carry, has' = has, mark' = mark, mtxn' = mtxn, settled' = settled, record' = record, lost' = lost, keepEnds, keepLocks,
  }
  action pull(i: int): bool = all {
    mv.get(i) == STARTED,
    val k = (src(i), grp(i))
    all {
      mv' = mv.set(i, FLYING),
      carry' = carry.set(i, has.get(k)),
      mark' = mark.set(k, i),
      mtxn' = if (has.get(k)) mtxn.union(Set((grp(i), i))) else mtxn,
      carryL' = carryL.set(i, lk.get(k)),
      lrec' = if (lk.get(k)) lrec.union(Set((grp(i), i))) else lrec,
    },
    lk' = lk, early' = early,
    has' = has, settled' = settled, record' = record, lost' = lost, keepEnds,
  }
  action recv(i: int): bool = all {
    mv.get(i) == FLYING,
    val k = (dst(i), grp(i))
    all {
      mv' = mv.set(i, ARRIVED),
      has' = has.set(k, has.get(k) or carry.get(i)),
      mark' = mark.set(k, 0),
      // 先に届いた終わりを覚えていれば、届いたロックを入れない (M23r の EARLY)。戻ってきたロックの、前の移動の記録は消す (M23n の規則 2)
      lk' = lk.set(k, lk.get(k) or (carryL.get(i) and not(early.contains(i)))),
      lrec' = lrec.filter(r => not(r._1 == grp(i) and src(r._2) == dst(i) and r._2 < i and carryL.get(i))),
      early' = early.exclude(Set(i)),
    },
    carryL' = carryL,
    carry' = carry, mtxn' = mtxn, settled' = settled, record' = record, lost' = lost, keepEnds,
  }
  action ack(i: int): bool = all {
    mv.get(i) == ARRIVED,
    mv' = mv.set(i, ACKED),
    has' = has.set((src(i), grp(i)), false),
    lk' = lk.set((src(i), grp(i)), false), carryL' = carryL, lrec' = lrec, early' = early,
    carry' = carry, mark' = mark, mtxn' = mtxn, settled' = settled, record' = record, lost' = lost, keepEnds,
  }
  action finish(i: int): bool = all {
    mv.get(i) == ACKED,
    mv' = mv.set(i, CLOSED),
    carry' = carry, has' = has, mark' = mark, mtxn' = mtxn, settled' = settled, record' = record, lost' = lost, keepEnds, keepLocks,
  }

  // ---- 終わりの要求 ----
  // s にある、転送に使える記録
  def recordsAt(s: int): Set[(int, int)] =
    mtxn.filter(r => src(r._2) == s and (FOLLOW_STALE or mark.get((s, r._1)) == r._2))
  // 要求 m が、記録 r をたどってよいか
  def follows(m: Msg, r: (int, int)): bool =
    if (m.names == Set()) (m.o != LOCAL or LOCAL_FWD)
    else {
      val named = m.names.filter(n => n._1 == r._1)
      val against = if (PIECES) named else m.names
      and {
        PIECES implies named != Set(),
        LATER implies (if (LATER_MAX) m.names.forall(n => r._2 > n._2) else against.exists(n => r._2 > n._2)),
      }
    }
  // 要求 m を処理する。rest は、処理した後に飛んでいる、ほかの要求
  action process(m: Msg, rest: Set[Msg]): bool = {
    val s = m.to
    val own = GROUPS.filter(g => has.get((s, g)) and mark.get((s, g)) == 0)
    val via = recordsAt(s).filter(r => follows(m, r))
    val out = via.map(r => dst(r._2)).map(d => fwdTo(m.o, d, via.filter(r => dst(r._2) == d)))
    val n = fwd.get(m.o) + size(out)
    // 確定の適用は、取引の終わりでもある (M23r)。運んだロックの記録の先へ、終わりを転送する。シャードの中の決着は、自分のロックを放すだけである
    val ends = if (COMMITTED and (m.o != LOCAL or LOCAL_FWD)) lrec.filter(r => src(r._2) == s).map(r => { o: m.o, to: dst(r._2), names: Set(), end: true, via: r._2 })
               else Set()
    all {
      lk' = if (COMMITTED) lk.keys().mapBy(k => lk.get(k) and k._1 != s) else lk,
      carryL' = carryL, early' = early,
      lrec' = if (m.o == LOCAL and LOCAL_DROPS) lrec.filter(r => src(r._2) != s) else lrec,
      has' = has.keys().mapBy(k => has.get(k) and not(k._1 == s and own.contains(k._2))),
      settled' = settled.keys().mapBy(g => settled.get(g) or own.contains(g)),
      msgs' = rest.union(out).union(ends),
      fwd' = fwd.set(m.o, if (n > CAP) CAP else n),
    }
  }
  // ロックの終わりを受けた。放し、ロックより先に届いたなら覚え、その移動より後の記録にだけ転送する (M23n の規則 1)
  action deliverEnd(m: Msg): bool = all {
    msgs.contains(m), m.end,
    val s = m.to
    all {
      lk' = lk.keys().mapBy(k => lk.get(k) and k._1 != s),
      early' = if (EARLY and (mv.get(m.via) == STARTED or mv.get(m.via) == FLYING)) early.union(Set(m.via)) else early,
      msgs' = msgs.exclude(Set(m)).union(lrec.filter(r => src(r._2) == s and r._2 > m.via).map(r => { o: m.o, to: dst(r._2), names: Set(), end: true, via: r._2 })),
    },
    carryL' = carryL, lrec' = lrec, fwd' = fwd,
    failed' = failed, locals' = locals, loses' = loses, has' = has, settled' = settled, record' = record, lost' = lost, keepMoves,
  }
  action deliver(m: Msg): bool = all {
    msgs.contains(m), not(m.end),
    WAIT implies m.names.forall(n => not(unarrived(m.to, n._1))),
    process(m, msgs.exclude(Set(m))),
    failed' = failed, locals' = locals, loses' = loses, record' = record, lost' = lost, keepMoves,
  }
  // シャードの中の決着 (読みの決着、再駆動、表定義の適用)。anchor に尋ねて、答えが確定か中止だった後である
  action local(s: int): bool = all {
    locals < LOCALS, record or not(COMMITTED),
    GROUPS.exists(g => has.get((s, g))),
    process(fwdTo(LOCAL, s, Set()), msgs),
    locals' = locals + 1, failed' = failed, loses' = loses, record' = record, lost' = lost, keepMoves,
  }
  // 要求が失われる (宛先に届かないか、宛先が処理の前に再起動する)。確定では、anchor が送り直すまで、失敗のままである
  action lose(m: Msg): bool = all {
    msgs.contains(m), m.o != LOCAL, loses < LOSE,
    msgs' = msgs.exclude(Set(m)), failed' = failed.set(m.o, COMMITTED), loses' = loses + 1,
    fwd' = fwd, locals' = locals, has' = has, settled' = settled, record' = record, lost' = lost, keepMoves, keepLocks,
  }
  // 答えが失われる (待っていた側が再起動した)。処理は済んでいるか、続く
  action loseAnswer(o: int): bool = all {
    DIRECT.contains(o), COMMITTED, record, not(failed.get(o)), loses < LOSE, not(delivered),
    failed' = failed.set(o, true), loses' = loses + 1,
    msgs' = msgs, fwd' = fwd, locals' = locals, has' = has, settled' = settled, record' = record, lost' = lost, keepMoves, keepLocks,
  }
  // anchor の再駆動 (done = 0 の間)
  action resend(o: int): bool = all {
    failed.get(o), not(flyingOf(o)),
    msgs' = msgs.union(Set(direct(o))), failed' = failed.set(o, false), fwd' = fwd.set(o, 0),
    loses' = loses, locals' = locals, has' = has, settled' = settled, record' = record, lost' = lost, keepMoves, keepLocks,
  }
  action gc = all {
    COMMITTED, delivered, record,
    record' = false,
    has' = has, settled' = settled, lost' = lost, keepMoves, keepEnds, keepLocks,
  }
  // 持ち主が、自分の intent を、anchor に尋ねて決着させる (再駆動。古い intent だけだが、いつでもよいとした)。記録がなければ presumed abort
  action resolve(s: int, g: int): bool = all {
    has.get((s, g)), mark.get((s, g)) == 0,
    has' = has.set((s, g), false), settled' = settled.set(g, record or not(COMMITTED)),
    lost' = (lost or (COMMITTED and not(record))),
    record' = record, keepMoves, keepEnds, keepLocks,
  }

  action moveSome = { nondet i = oneOf(MOVES) any { start(i), pull(i), recv(i), ack(i), finish(i) } }
  action deliverSome = { nondet m = oneOf(msgs) any { deliver(m), deliverEnd(m) } }
  action resendSome = { nondet o = oneOf(DIRECT) resend(o) }
  action resolveSome = { nondet k = oneOf(KEYS) resolve(k._1, k._2) }
  action step = any {
    moveSome, deliverSome, resendSome, resolveSome, gc,
    { nondet s = oneOf(SHARDS) local(s) },
    { nondet m = oneOf(msgs) lose(m) },
    { nondet o = oneOf(DIRECT) loseAnswer(o) },
  }

  // ---- 不変条件 ----
  val boundedForwards = ORIGINS.forall(o => fwd.get(o) <= MOVES_N)
  val deliveredApplied = (COMMITTED and delivered) implies GROUPS.forall(g => settled.get(g))
  val noLostWrite = not(lost)
  val settledAtEnd = (COMMITTED and delivered and allClosed) implies noIntent
  val localNoWait = not(flyingOf(LOCAL))
  // 届け終えて、飛んでいる移動がなければ、取引の行ロックはどこにもない (M23r の endReleases)
  val endReleases = (COMMITTED and delivered and MOVES.forall(i => mv.get(i) == IDLE or mv.get(i) == CLOSED)) implies KEYS.forall(k => not(lk.get(k)))
  val m5eSafe = endReleases and boundedForwards and deliveredApplied and noLostWrite and settledAtEnd
  val m5eLocal = m5eSafe and localNoWait

  // ---- witness ----
  // 試験の順序。3 回の移動の後に届いた phase 2 が、2 つのグループを、それぞれの列で転送し、3 回以下の転送で届け終える
  val witnessBothChains = not(COMMITTED and delivered and allClosed and fwd.get(0) == 2 and fwd.get(1) == 1 and loses == 0)
  // 名前のある要求が、名前にないグループの intent を、ついでに決着させる (m5e_green_return)
  val witnessBystander = not(msgs.exists(m => m.names != Set() and m.names.forall(n => n._1 != Y) and has.get((m.to, Y)) and mark.get((m.to, Y)) == 0
                                             and not(unarrived(m.to, Z))))
  // piece が届く前に、転送が届いて待っている
  val witnessEarly = not(msgs.exists(m => m.names.exists(n => unarrived(m.to, n._1))))
  // 1 つの転送が、2 つの piece を運ぶ
  val witnessTwoNames = not(msgs.exists(m => size(m.names) == 2))
  // 失われた転送の後の送り直しで、届け終える
  val witnessResent = not(delivered and loses > 0 and allClosed and not(record) and noIntent)
  // 中止の要求が失われ、持ち主が anchor に尋ねて片付ける
  val witnessAbortLost = not(not(COMMITTED) and loses > 0 and allClosed and noIntent and msgs == Set() and GROUPS.forall(g => settled.get(g)))

  // ---- 活性 ----
  val vars = (mv, carry, has, mark, mtxn, msgs, fwd, failed, settled, record, lost, locals, loses, lk, carryL, lrec, early)
  temporal fairness = and {
    MOVES.forall(i => weakFair(start(i), vars) and weakFair(pull(i), vars) and weakFair(recv(i), vars) and weakFair(ack(i), vars) and weakFair(finish(i), vars)),
    weakFair(deliverSome, vars), weakFair(resendSome, vars),
  }
  temporal finalized = fairness implies eventually(GROUPS.forall(g => settled.get(g)))
  temporal learns = fairness implies eventually(delivered)
  temporal quiets = fairness implies eventually(always(msgs == Set()))
  temporal cleared = (fairness and weakFair(resolveSome, vars)) implies eventually(always(noIntent))
}

// ---- 移動の列 -------------------------------------------------------------------------------------------------------------
//   CYCLE   test/open/forwarded-phase2-cycles.test.ts の列。Z は 0 → 2、Y は 1 → 0、Z は 2 → 1。3 つの記録が、0 → 2 → 1 → 0 とつながる
//   RETURN  Z が 0 → 2 → 0 と戻り、その後で Y が 1 → 2 へ動く
//   FORK    2 つとも 0 で書かれ、Z は 0 → 1 → 2、Y は 0 → 1。0 から 1 への 1 つの転送が、別々の移動の piece を 2 つ運ぶ
//   CYCLE4  CYCLE の後に、Y が 0 → 2 (Y の列が 2 段になる)
//   FORK4   FORK の後に、Y が 1 → 0 と戻る
//   BACK4   Z が 0 → 1 → 0、Y が 2 → 1 → 2 と戻る。Z の遅れた転送が 1 に届くとき、1 には、その移動より後の Y の記録もある (LATER だけの形は、
//           それもたどる)

// 緑: 名前のグループの記録だけをたどる。シャードの中の決着は転送しない。失われる要求か答え 1 つ
module m5e_green {
  import m5e_core(ROUTE = [(1, 0, 2), (2, 1, 0), (1, 2, 1)], HOME_Z = 0, HOME_Y = 1, DIRECT = Set(0, 1), COMMITTED = true,
                  PIECES = true, LATER = false, LATER_MAX = false, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = false, LOCALS = 1, LOSE = 1, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
  run mvAll(i: int): bool = start(i).then(pull(i)).then(recv(i)).then(ack(i)).then(finish(i))
  // 試験の順序。3 回の移動の後に、遅れた phase 2 が 0 と 1 に届く
  run cycleTest =
    init.then(mvAll(1)).then(mvAll(2)).then(mvAll(3))
        .expect(has.get((0, Y)) and has.get((1, Z)) and mark.get((0, Z)) == 1 and mark.get((1, Y)) == 2)
        .then(deliver(direct(0)))                                            // 0 は Y を適用し、Z を 2 へ転送する
        .expect(settled.get(Y) and msgs.contains(fwdTo(0, 2, Set((Z, 1)))))
        .then(deliver(fwdTo(0, 2, Set((Z, 1)))))                  // 2 は 1 へ転送する
        .then(deliver(fwdTo(0, 1, Set((Z, 3)))))                  // 1 は Z を適用する。Y は、この要求の piece ではないので、転送しない
        .expect(settled.get(Z) and not(flyingOf(0)) and fwd.get(0) == 2)
        .then(deliver(direct(1)))                                            // 1 は、自分が渡した Y を 0 へ転送する
        .then(deliver(fwdTo(1, 0, Set((Y, 2)))))                  // 0 は何も持たず、Z は、この要求の piece ではない
        .expect(delivered and fwd.get(1) == 1 and m5eLocal and noIntent)
        .then(gc).expect(m5eLocal)
}
module m5e_green_return {
  import m5e_core(ROUTE = [(1, 0, 2), (1, 2, 0), (2, 1, 2)], HOME_Z = 0, HOME_Y = 1, DIRECT = Set(0, 1), COMMITTED = true,
                  PIECES = true, LATER = false, LATER_MAX = false, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = false, LOCALS = 1, LOSE = 1, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
}
module m5e_green_fork {
  import m5e_core(ROUTE = [(1, 0, 1), (1, 1, 2), (2, 0, 1)], HOME_Z = 0, HOME_Y = 0, DIRECT = Set(0), COMMITTED = true,
                  PIECES = true, LATER = false, LATER_MAX = false, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = false, LOCALS = 1, LOSE = 1, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
}
// 緑: anchor が、途中の持ち主 (2) でもある。2 は、piece より先に、自分の finalize を受けることがある
module m5e_green_anchor {
  import m5e_core(ROUTE = [(1, 0, 2), (2, 1, 0), (1, 2, 1)], HOME_Z = 0, HOME_Y = 1, DIRECT = Set(0, 1, 2), COMMITTED = true,
                  PIECES = true, LATER = false, LATER_MAX = false, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = false, LOCALS = 0, LOSE = 1, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
}
// 緑: 中止。送り直しはない
module m5e_green_abort {
  import m5e_core(ROUTE = [(1, 0, 2), (2, 1, 0), (1, 2, 1)], HOME_Z = 0, HOME_Y = 1, DIRECT = Set(0, 1), COMMITTED = false,
                  PIECES = true, LATER = false, LATER_MAX = false, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = false, LOCALS = 1, LOSE = 1, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
}
module m5e_green_abort_return {
  import m5e_core(ROUTE = [(1, 0, 2), (1, 2, 0), (2, 1, 2)], HOME_Z = 0, HOME_Y = 1, DIRECT = Set(0, 1), COMMITTED = false,
                  PIECES = true, LATER = false, LATER_MAX = false, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = false, LOCALS = 1, LOSE = 1, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
}
// 緑: 取引が、読んだだけの行のロックも持つ (M23r)。確定の適用は、運んだロックの記録の先へ、終わりを転送し、その答えも待つ (RETRY)。シャードの中の
// 決着は、自分のロックを放すだけで、記録を残す。記録は、anchor の finalize がたどる
module m5e_green_locks {
  import m5e_core(ROUTE = [(1, 0, 2), (2, 1, 0), (1, 2, 1)], HOME_Z = 0, HOME_Y = 1, DIRECT = Set(0, 1), COMMITTED = true,
                  PIECES = true, LATER = false, LATER_MAX = false, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = false, LOCALS = 1, LOSE = 1, INTENTS = Set(2), LOCKS = Set(1, 2), EARLY = true, LOCAL_DROPS = false).*
}
module m5e_green_locks_return {
  import m5e_core(ROUTE = [(1, 0, 2), (1, 2, 0), (2, 1, 2)], HOME_Z = 0, HOME_Y = 1, DIRECT = Set(0, 1), COMMITTED = true,
                  PIECES = true, LATER = false, LATER_MAX = false, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = false, LOCALS = 1, LOSE = 1, INTENTS = Set(2), LOCKS = Set(1, 2), EARLY = true, LOCAL_DROPS = false).*
}
// 赤: シャードの中の決着が、運んだロックの記録を消す (転送せずに、終わりの入口の後始末だけを通す)。anchor の finalize は、もうたどれない
module m5e_red_local_drops {
  import m5e_core(ROUTE = [(1, 0, 2), (2, 1, 0), (1, 2, 1)], HOME_Z = 0, HOME_Y = 1, DIRECT = Set(0, 1), COMMITTED = true,
                  PIECES = true, LATER = false, LATER_MAX = false, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = false, LOCALS = 1, LOSE = 0, INTENTS = Set(2), LOCKS = Set(1, 2), EARLY = true, LOCAL_DROPS = true).*
  // Z には、読んだだけの行のロックだけがある。Y が 0 へ動いた後、読み手が 0 で Y を決着させ、Z のロックを運んだ記録を消す。anchor の finalize は、
  // もう終わりを転送しない
  run dropTest =
    init.then(start(1)).then(pull(1)).then(recv(1)).then(ack(1)).then(finish(1))
        .then(start(2)).then(pull(2)).then(recv(2)).then(ack(2)).then(finish(2))
        .then(local(0))
        .expect(settled.get(Y) and lk.get((2, Z)))
        .then(deliver(direct(0))).then(deliver(direct(1))).then(deliver(fwdTo(1, 0, Set((Y, 2)))))
        .then(deliverEnd({ o: 1, to: 0, names: Set(), end: true, via: 2 }))
        .expect(delivered and lk.get((2, Z)) and not(endReleases))
}
// 赤: ロックより先に届いた終わりを覚えない (M23r の m23r_red_no_early)
module m5e_red_locks_no_early {
  import m5e_core(ROUTE = [(1, 0, 2), (2, 1, 0), (1, 2, 1)], HOME_Z = 0, HOME_Y = 1, DIRECT = Set(0, 1), COMMITTED = true,
                  PIECES = true, LATER = false, LATER_MAX = false, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = false, LOCALS = 0, LOSE = 0, INTENTS = Set(2), LOCKS = Set(1, 2), EARLY = false, LOCAL_DROPS = false).*
}
// 緑: 移動 4 回。失われる要求か答え 2 つ、シャードの中の決着 2 回
module m5e_green_cycle4 {
  import m5e_core(ROUTE = [(1, 0, 2), (2, 1, 0), (1, 2, 1), (2, 0, 2)], HOME_Z = 0, HOME_Y = 1, DIRECT = Set(0, 1), COMMITTED = true,
                  PIECES = true, LATER = false, LATER_MAX = false, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = false, LOCALS = 2, LOSE = 2, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
}
module m5e_green_fork4 {
  import m5e_core(ROUTE = [(1, 0, 1), (1, 1, 2), (2, 0, 1), (2, 1, 0)], HOME_Z = 0, HOME_Y = 0, DIRECT = Set(0), COMMITTED = true,
                  PIECES = true, LATER = false, LATER_MAX = false, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = false, LOCALS = 2, LOSE = 2, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
}
module m5e_green_cycle4_abort {
  import m5e_core(ROUTE = [(1, 0, 2), (2, 1, 0), (1, 2, 1), (2, 0, 2)], HOME_Z = 0, HOME_Y = 1, DIRECT = Set(0, 1), COMMITTED = false,
                  PIECES = true, LATER = false, LATER_MAX = false, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = false, LOCALS = 2, LOSE = 2, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
}
// 緑: PIECES に LATER を足しても同じ (要るのは PIECES である)
module m5e_green_both {
  import m5e_core(ROUTE = [(1, 0, 2), (2, 1, 0), (1, 2, 1)], HOME_Z = 0, HOME_Y = 1, DIRECT = Set(0, 1), COMMITTED = true,
                  PIECES = true, LATER = true, LATER_MAX = false, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = false, LOCALS = 1, LOSE = 1, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
}
// 緑 (別の形): LATER だけ。転送の数は、移動の数までに収まるが、名前にないグループも転送する
module m5e_later_only {
  import m5e_core(ROUTE = [(1, 0, 2), (2, 1, 0), (1, 2, 1)], HOME_Z = 0, HOME_Y = 1, DIRECT = Set(0, 1), COMMITTED = true,
                  PIECES = false, LATER = true, LATER_MAX = false, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = false, LOCALS = 1, LOSE = 1, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
}
module m5e_later_only_fork {
  import m5e_core(ROUTE = [(1, 0, 1), (1, 1, 2), (2, 0, 1)], HOME_Z = 0, HOME_Y = 0, DIRECT = Set(0), COMMITTED = true,
                  PIECES = false, LATER = true, LATER_MAX = false, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = false, LOCALS = 1, LOSE = 1, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
}
module m5e_later_only_back4 {
  import m5e_core(ROUTE = [(1, 0, 1), (1, 1, 0), (2, 2, 1), (2, 1, 2)], HOME_Z = 0, HOME_Y = 2, DIRECT = Set(0, 2), COMMITTED = true,
                  PIECES = false, LATER = true, LATER_MAX = false, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = false, LOCALS = 1, LOSE = 1, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
  run mvAll(i: int): bool = start(i).then(pull(i)).then(recv(i)).then(ack(i)).then(finish(i))
  // Z の遅れた転送 (移動 1) が 1 に届く。1 は、Z を 0 へ、名前にない Y も 2 へ転送する。PIECES の形では、Z だけである
  run extraTest =
    init.then(mvAll(1)).then(deliver(direct(0)))
        .then(mvAll(2)).then(mvAll(3)).then(mvAll(4))
        .then(deliver(fwdTo(0, 1, Set((Z, 1)))))
        .expect(msgs == Set(fwdTo(0, 0, Set((Z, 2))), fwdTo(0, 2, Set((Y, 4))), direct(2)) and m5eSafe)
}
module m5e_green_back4 {
  import m5e_core(ROUTE = [(1, 0, 1), (1, 1, 0), (2, 2, 1), (2, 1, 2)], HOME_Z = 0, HOME_Y = 2, DIRECT = Set(0, 2), COMMITTED = true,
                  PIECES = true, LATER = false, LATER_MAX = false, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = false, LOCALS = 2, LOSE = 2, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
}
// PIECES で、シャードの中の決着が転送する形 (いまの settleStep)。anchor の要求が二重に届く形でもある。転送は止まり、書き込みは守られるが、
// 利用者の文が、ほかのシャードの答えを待つ (localNoWait が破れる。問題 78 と M23s)
module m5e_local_fwd {
  import m5e_core(ROUTE = [(1, 0, 2), (2, 1, 0), (1, 2, 1)], HOME_Z = 0, HOME_Y = 1, DIRECT = Set(0, 1), COMMITTED = true,
                  PIECES = true, LATER = false, LATER_MAX = false, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = true, LOCALS = 1, LOSE = 0, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
}

// ---- 赤 -------------------------------------------------------------------------------------------------------------------
// 赤: いまのコード。名前のある要求も、その取引の記録を全部たどる
module m5e_red_today {
  import m5e_core(ROUTE = [(1, 0, 2), (2, 1, 0), (1, 2, 1)], HOME_Z = 0, HOME_Y = 1, DIRECT = Set(0, 1), COMMITTED = true,
                  PIECES = false, LATER = false, LATER_MAX = false, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = true, LOCALS = 0, LOSE = 0, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
  run mvAll(i: int): bool = start(i).then(pull(i)).then(recv(i)).then(ack(i)).then(finish(i))
  // test/open/forwarded-phase2-cycles.test.ts
  run cycleTest =
    init.then(mvAll(1)).then(mvAll(2)).then(mvAll(3))
        .then(deliver(direct(0)))
        .then(deliver(fwdTo(0, 2, Set((Z, 1)))))
        .then(deliver(fwdTo(0, 1, Set((Z, 3)))))                  // 1 は Z を適用し、Y を 0 へ転送する
        .expect(settled.get(Z) and settled.get(Y) and msgs.contains(fwdTo(0, 0, Set((Y, 2)))))
        .then(deliver(fwdTo(0, 0, Set((Y, 2)))))                  // 0 は、もう何もないのに、Z を 2 へ転送する
        .expect(msgs.contains(fwdTo(0, 2, Set((Z, 1)))) and not(boundedForwards) and noIntent and not(delivered))
}
// 赤: 同じものの中止
module m5e_red_today_abort {
  import m5e_core(ROUTE = [(1, 0, 2), (2, 1, 0), (1, 2, 1)], HOME_Z = 0, HOME_Y = 1, DIRECT = Set(0, 1), COMMITTED = false,
                  PIECES = false, LATER = false, LATER_MAX = false, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = true, LOCALS = 0, LOSE = 0, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
}
// 赤: 名前のグループの到着を待たない。piece より先に届いた転送が、何もせずに答える
module m5e_red_no_wait {
  import m5e_core(ROUTE = [(1, 0, 2), (2, 1, 0), (1, 2, 1)], HOME_Z = 0, HOME_Y = 1, DIRECT = Set(0, 1), COMMITTED = true,
                  PIECES = true, LATER = false, LATER_MAX = false, WAIT = false, FOLLOW_STALE = false, LOCAL_FWD = false, LOCALS = 0, LOSE = 0, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
  run earlyTest =
    init.then(start(1)).then(pull(1))
        .then(deliver(direct(0))).then(deliver(fwdTo(0, 2, Set((Z, 1))))).then(deliver(direct(1)))
        .expect(delivered and not(settled.get(Z)) and not(deliveredApplied))
        .then(gc).then(recv(1)).then(resolve(2, Z))
        .expect(lost)
}
// 赤: 到着を待たない形では、LATER を足しても、書き込みが消える
module m5e_red_no_wait_later {
  import m5e_core(ROUTE = [(1, 0, 2), (1, 2, 0), (2, 1, 2)], HOME_Z = 0, HOME_Y = 1, DIRECT = Set(0, 1), COMMITTED = true,
                  PIECES = true, LATER = true, LATER_MAX = false, WAIT = false, FOLLOW_STALE = false, LOCAL_FWD = false, LOCALS = 0, LOSE = 0, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
}
// 赤: PIECES だけで、古い記録をたどる (記録に移動の epoch がないか、印の移動と比べない)。範囲が戻ると、1 つのグループだけで輪になる (M5c の赤)
module m5e_red_follow_stale {
  import m5e_core(ROUTE = [(1, 0, 2), (1, 2, 0), (2, 1, 2)], HOME_Z = 0, HOME_Y = 1, DIRECT = Set(0, 1), COMMITTED = true,
                  PIECES = true, LATER = false, LATER_MAX = false, WAIT = true, FOLLOW_STALE = true, LOCAL_FWD = false, LOCALS = 0, LOSE = 0, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
}
// 古い記録をたどっても、LATER があれば止まる (無駄な転送は残る)
module m5e_stale_later {
  import m5e_core(ROUTE = [(1, 0, 2), (1, 2, 0), (2, 1, 2)], HOME_Z = 0, HOME_Y = 1, DIRECT = Set(0, 1), COMMITTED = true,
                  PIECES = true, LATER = true, LATER_MAX = false, WAIT = true, FOLLOW_STALE = true, LOCAL_FWD = false, LOCALS = 0, LOSE = 0, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
}
// 赤: LATER を、運んだ piece の epoch の最大と比べる。1 つの要求が、別々の移動の piece を運ぶと、古いほうの piece の、その後の移動をたどらない
module m5e_red_later_max {
  import m5e_core(ROUTE = [(1, 0, 1), (1, 1, 2), (2, 0, 1)], HOME_Z = 0, HOME_Y = 0, DIRECT = Set(0), COMMITTED = true,
                  PIECES = false, LATER = true, LATER_MAX = true, WAIT = true, FOLLOW_STALE = false, LOCAL_FWD = false, LOCALS = 0, LOSE = 0, INTENTS = Set(1, 2), LOCKS = Set(), EARLY = true, LOCAL_DROPS = false).*
  run maxTest =
    init.then(start(1)).then(pull(1)).then(recv(1)).then(ack(1)).then(finish(1))
        .then(start(2)).then(pull(2)).then(recv(2)).then(ack(2)).then(finish(2))
        .then(start(3)).then(pull(3)).then(recv(3))
        .then(deliver(direct(0)))
        .expect(msgs == Set(fwdTo(0, 1, Set((Z, 1), (Y, 3)))))
        .then(deliver(fwdTo(0, 1, Set((Z, 1), (Y, 3)))))          // 1 は Y を適用するが、Z を 2 へ転送しない (2 > 3 でない)
        .expect(delivered and settled.get(Y) and not(settled.get(Z)) and not(deliveredApplied))
}
