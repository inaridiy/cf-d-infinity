// -*- mode: Bluespec; -*-
// M23r: 取引の終わりを、運んだ行ロックへ伝える (未解決の問題 69。不変条件 F と規則 4)
//
// 2026-11-24 に書いた。実装より先に書いたモデルである。設計は docs/design-refresh-across-move.md の「取引の終わりと、運んだロック」にある。
//
// 問い。M23e と M23n は、運んだロックの延長と unlock を、運んだ先へ転送する規則を確かめた。どちらにも 2PC はなく、取引の終わりは、
// unlock だけだった。M24d は 2PC を持つが、ロックを取って読んだだけの行と、範囲の移動がない。実装では、取引がシャードで終わる道は 2 つあり
// (unlock と、確定の適用 finalize)、運んだロックへ終わりを伝えるのは unlock だけである。2PC で確定した取引の、ロックを取って読んだだけの
// 行 (intent がないので、prepare はロックを放さない。M24d の KEEP_LOCKS の形 1) のロックは、prepare と finalize の間に範囲が動くと、運んだ
// 先に残る (test/open/carried-lock-outlives-commit.test.ts)。
// 答え。取引の終わりは 1 つの入口にし、unlock も finalize も、それを通って、運んだ記録の先へ終わりを転送する (END_FWD)。受け取る側は、
// ロックより先に届いた終わりを覚える (EARLY。unlock のものと同じ)。中止 (abort) は終わりではない (やり直す取引は、ロックを持ち続ける。
// M24d の KEEP_LOCKS)。
//
// 場面。悲観の取引 t は、行 x を、ロックを取って読み (書かない)、ほかのシャードの行を書いて、COMMIT する。x のロックを取ったシャードは、
// 2PC の参加者で、prepare は x のロックを放さない。anchor は、中止 (やり直せる) か確定を決める。確定なら、COMMIT に答えてから、参加者へ
// finalize を送る。取引は、COMMIT の代わりに ROLLBACK してもよい (unlock を、ロックを取ったシャードへ送る)。
// 置き場所は 2 つで、U では x は P にあり続け、M では x の範囲が動く。動き方 (PATH) は、1 回 (P → C)、鎖 (P → C → D)、戻り (P → C → P)。
// 移動は 4 手 (fence、pull、recv、ack) で、どの手の間にも、取引の手と、要求の配達と、再起動が入る。
// 時刻はない。ロックの寿命 (lease) は M25 と M23e が確かめた。ここで見るのは、終わりが届くかどうかである。届かなかった終わり (失われた
// 転送) の先のロックは、lease の期限まで残る (M23e の KEEP_LEASE が、その上限を L にする)。モデルでは、そういう走りを lostEnd で印を付けて、
// 性質から外す。
//
// 規則 (M23e と M23n の規則の上に足すもの)。
//   END_FWD      finalize を受けたシャードは、その取引のロックを運んだ記録の先へ、終わりを転送する (unlock と同じ道)
//   EARLY        受け取る側は、ロックより先に届いた、転送された終わりを覚え、届いたロックを入れない (M23e の EARLY を、finalize にも)
//   ABORT        abort は終わりではない。ロックを放さず、転送もしない (M24d の KEEP_LOCKS)
//   RETRY        (案 B) finalize の転送は、intent の転送と同じく、答えを待つ。失われたら、finalize を送った側がやり直す。記録は、
//                転送の後も消さない (lease の期限で消える)。案 A は、unlock と同じく、転送を待つが失敗は見ない
//   ENDED_GATE   (要らないことを確かめる) 受け取る側は、終わったと知っている取引のロックを入れない
// 転送の向き (M23n の規則 1: 届いた転送は、それより後の移動の記録にだけ転送する) と、戻ってきたロックの記録を消すこと (規則 2) は、
// M23n のとおりに固定した。
//
// invariant
//   endReleases   取引が終わり (確定か ROLLBACK)、飛んでいる要求と移動がなければ、どのシャードにも、取引のロックはない (再起動のある
//                 走りでも。終わりを失った走りを除く)
//   endReleasesCommitted  同じことを、確定した取引に限って、終わりを失った走りでも (案 B)
//   endReleasesUnlock     同じことを、ROLLBACK した取引に限って (いまの実装が守る部分)
//   locksSame     飛んでいる要求と移動がなければ、x の持ち主に取引のロックがあるかは、動く置き場所でも動かない置き場所でも同じ (故障の
//                 ない走りで)
//   openKeeps     取引が開いている間 (prepare の後も、中止された試みの後も)、x の持ち主に取引のロックがある (故障のない走りで)
//   noStray       飛んでいる要求と移動がなければ、x の持ち主でないシャードに、取引のロックはない
//   fwdBounded    転送の段の数は、移動の数を超えない
//   fastPath      ロックを運んだことがなければ、転送は 1 つも送らない (運ばない取引の finalize と unlock に、RPC は増えない)
// temporal
//   endsDelivered 飛んでいる要求は、いつか全部届く (転送は終わる)
module m23r_core {
  const END_FWD: bool
  const UNLOCK_FWD: bool
  const EARLY: bool
  const ENDED_GATE: bool
  const ABORT_ENDS: bool          // 赤: abort を終わりとして扱う
  const DURABLE: bool
  const RETRY: bool
  const PATH: int                 // 0: P → C、1: P → C → D、2: P → C → P
  const ANCHOR: int               // anchor のシャード。Q (x のロックに関わらない) か C (x の新しい持ち主が、自分の finalize を受ける)
  const RESTARTS: int
  const LOSE: int                 // 失われる終わりの要求の数
  const ABORTS: int

  pure val Q = 0
  pure val P = 1
  pure val C = 2
  pure val D = 3
  pure val SHARDS = Set(P, C, D)
  pure val K_FIN = 1
  pure val K_UNLOCK = 2
  pure val K_ABORT = 3
  val NMOVES = if (PATH == 0) 1 else 2
  /** i 回目の移動の後の、x の持ち主。 */
  def ownerAt(i: int): int = if (i == 0) P else if (i == 1) C else if (PATH == 1) D else P

  // src と srcVia は、転送した側と、それが受けた要求の via (失われた finalize の転送を、送った側がやり直すのに使う)
  type Msg = { kind: int, to: int, via: int, src: int, srcVia: int, hops: int }

  var pc: int                     // 0 ロックの前、1 開いている、2 prepare の後、3 確定した (COMMIT に答えた)、4 ROLLBACK した
  var view: int                   // Worker: x の持ち主だと思っているシャード (prepare の宛先)
  var home: int                   // Worker: x のロックを取ったシャード (unlock の宛先。範囲表を取り替えても変えない。M23o)
  var part: int                   // prepare した試みの、x の参加者
  var mv: int                     // 始めた移動の数
  var phase: int                  // いまの移動。0 ない、1 fence の後、2 pull の後 (飛んでいる)、3 届いた (ack の前)
  var payload: bool               // pull の応答が運ぶロック
  var lock: int -> bool           // シャードにある、取引の x のロック (メモリ)
  var ended: int -> bool          // シャードが、取引は終わったと知っている (メモリ)
  var early: int -> Set[int]      // 受け取る側が覚えた、ロックより先に届いた終わり (移動の番号。メモリ)
  var rec: int -> Set[(int, int)] // 運んだ記録 (運んだ先、移動の番号)
  var msgs: Set[Msg]
  var lockU: bool                 // 動かない置き場所の、P にある x のロック
  var restarts: int
  var lost: int
  var aborts: int
  var fwdCount: int               // ghost: 送った転送の数
  var carriedEver: bool           // ghost: ロックを運んだことがある
  var earlyUsed: bool             // ghost: 先に届いた終わりのために、届いたロックを入れなかった
  var lostEnd: bool               // ghost: 終わりの要求が、やり直されずに失われた
  var retried: bool               // ghost: 中止された試みの後に、もう一度 prepare した
  var maxHops: int                // ghost: 届いた転送の段の数の最大
  var movedWhilePrepared: bool    // ghost: prepare の後、finalize の前に、ロックを運んだ

  val owner = if (phase == 0 or phase == 3) ownerAt(mv) else ownerAt(mv - 1)
  val flying = phase == 1 or phase == 2
  val quiet = msgs == Set() and phase == 0
  val anyLock = SHARDS.exists(s => lock.get(s))

  action init = all {
    pc' = 0, view' = P, home' = P, part' = P, mv' = 0, phase' = 0, payload' = false,
    lock' = SHARDS.mapBy(_ => false), ended' = SHARDS.mapBy(_ => false), early' = SHARDS.mapBy(_ => Set()), rec' = SHARDS.mapBy(_ => Set()),
    msgs' = Set(), lockU' = false, restarts' = 0, lost' = 0, aborts' = 0,
    fwdCount' = 0, carriedEver' = false, earlyUsed' = false, lostEnd' = false, retried' = false, maxHops' = 0, movedWhilePrepared' = false,
  }
  action keepMove = all { mv' = mv, phase' = phase, payload' = payload }
  action keepShards = all { lock' = lock, ended' = ended, early' = early, rec' = rec }
  action keepFaults = all { restarts' = restarts, lost' = lost, lostEnd' = lostEnd }
  action keepGhosts = all { fwdCount' = fwdCount, carriedEver' = carriedEver, earlyUsed' = earlyUsed, maxHops' = maxHops, movedWhilePrepared' = movedWhilePrepared }
  pure def direct(k: int, s: int): Msg = { kind: k, to: s, via: 0, src: Q, srcVia: 0, hops: 0 }
  /** anchor が、参加者へ送る要求 (x の参加者と、anchor 自身。anchor が Q なら、x のロックに関わらないので、数えない)。 */
  def toParticipants(k: int): Set[Msg] = Set(direct(k, part)).union(if (ANCHOR == Q or ANCHOR == part) Set() else Set(direct(k, ANCHOR)))

  // ---- 取引の手 ----
  // x を、ロックを取って読む。行が飛んでいる間は届かない
  action lockX = all {
    pc == 0, phase == 0,
    pc' = 1, view' = owner, home' = owner, lockU' = true,
    lock' = lock.set(owner, true),
    part' = part, ended' = ended, early' = early, rec' = rec, msgs' = msgs, aborts' = aborts, retried' = retried,
    keepMove, keepFaults, keepGhosts,
  }
  // COMMIT の prepare。x の持ち主でなくなったシャードは断り、Worker は範囲表を取り替えて、いまの持ち主へ送り直す (M23o)。
  // prepare は、x のロックを放さない (intent がない。M24d の KEEP_LOCKS の形 1)
  action prepare = all {
    pc == 1, not(flying),
    if (view == owner) all { pc' = 2, part' = view, view' = view, retried' = (retried or aborts > 0) }
    else all { pc' = 1, part' = part, view' = owner, retried' = retried },
    home' = home, msgs' = msgs, lockU' = lockU, aborts' = aborts,
    keepMove, keepShards, keepFaults, keepGhosts,
  }
  // anchor が確定を決め、COMMIT に答え、参加者へ finalize を送る。動かない置き場所では、finalize が P のロックを放す
  action commit = all {
    pc == 2,
    pc' = 3, lockU' = false,
    msgs' = msgs.union(toParticipants(K_FIN)),
    view' = view, home' = home, part' = part, aborts' = aborts, retried' = retried,
    keepMove, keepShards, keepFaults, keepGhosts,
  }
  // anchor が、やり直せる中止を決める (範囲の移動か、書き込み禁止で断られた試み)。取引は開いたままで、ロックを持ち続ける
  action abortTry = all {
    pc == 2, aborts < ABORTS,
    pc' = 1, aborts' = aborts + 1,
    msgs' = msgs.union(toParticipants(K_ABORT)),
    view' = view, home' = home, part' = part, lockU' = (lockU and not(ABORT_ENDS)), retried' = retried,
    keepMove, keepShards, keepFaults, keepGhosts,
  }
  // ROLLBACK (失敗した COMMIT も)。unlock を、ロックを取ったシャードへ送る
  action rollback = all {
    pc == 1,
    pc' = 4, lockU' = false,
    msgs' = msgs.union(Set(direct(K_UNLOCK, home))),
    view' = view, home' = home, part' = part, aborts' = aborts, retried' = retried,
    keepMove, keepShards, keepFaults, keepGhosts,
  }

  // ---- 要求の配達 ----
  // 終わり (finalize、unlock。赤では abort も) を受けたシャードは、自分のロックを放し、終わったと覚え、運んだ記録の先へ転送する。
  // 届いた転送は、それより後の移動の記録にだけ転送する (M23n の規則 1)。受け取り中の移動の転送なら、ロックより先に届いた終わりとして覚える
  action deliver(m: Msg): bool = all {
    msgs.contains(m),
    if (m.kind == K_ABORT and not(ABORT_ENDS)) all { msgs' = msgs.exclude(Set(m)), keepShards, fwdCount' = fwdCount, maxHops' = maxHops }
    else {
      val s = m.to
      val fwdOn = if (m.kind == K_UNLOCK) UNLOCK_FWD else END_FWD
      val targets = if (fwdOn) rec.get(s).filter(r => r._2 > m.via and r._1 != s) else Set()
      val out = targets.map(r => { kind: m.kind, to: r._1, via: r._2, src: s, srcVia: m.via, hops: m.hops + 1 })
      val memo = EARLY and m.via > 0 and phase == 2 and ownerAt(mv) == s and m.via == mv
      all {
        lock' = lock.set(s, false),
        ended' = ended.set(s, true),
        early' = if (memo) early.setBy(s, e => e.union(Set(m.via))) else early,
        // 案 B は、finalize を転送した記録を消さない (やり直しの finalize が、もう一度転送する)
        rec' = if (m.kind == K_FIN and RETRY) rec else rec.setBy(s, rs => rs.exclude(targets)),
        msgs' = msgs.exclude(Set(m)).union(out),
        fwdCount' = fwdCount + size(out),
        maxHops' = if (m.hops > maxHops) m.hops else maxHops,
      }
    },
    pc' = pc, view' = view, home' = home, part' = part, lockU' = lockU, aborts' = aborts, retried' = retried,
    carriedEver' = carriedEver, earlyUsed' = earlyUsed, movedWhilePrepared' = movedWhilePrepared,
    keepMove, keepFaults,
  }
  // 終わりの要求が失われる。Worker の unlock と、転送である (anchor の finalize は、anchor が届くまで送り直す)。案 B では、失われた
  // finalize の転送は、転送した側の finalize の失敗になり、その finalize がやり直される
  action lose(m: Msg): bool = all {
    msgs.contains(m), lost < LOSE, m.kind != K_ABORT, m.kind == K_UNLOCK or m.hops > 0,
    lost' = lost + 1, restarts' = restarts,
    if (m.kind == K_FIN and RETRY)
      all { msgs' = msgs.exclude(Set(m)).union(Set({ kind: K_FIN, to: m.src, via: m.srcVia, src: Q, srcVia: 0, hops: m.hops - 1 })), lostEnd' = lostEnd }
    else all { msgs' = msgs.exclude(Set(m)), lostEnd' = true },
    pc' = pc, view' = view, home' = home, part' = part, lockU' = lockU, aborts' = aborts, retried' = retried,
    keepMove, keepShards, keepGhosts,
  }

  // ---- 範囲の移動 (動く置き場所だけ) ----
  action keepTxn = all { pc' = pc, view' = view, home' = home, part' = part, msgs' = msgs, lockU' = lockU, aborts' = aborts, retried' = retried }
  action fence = all {
    phase == 0, mv < NMOVES,
    mv' = mv + 1, phase' = 1, payload' = payload,
    keepTxn, keepShards, keepFaults, keepGhosts,
  }
  // pull。渡す側は、ロックを応答に載せ、運んだ先を記録する (M23e の CARRY と DURABLE)。ロックの写しは、ack まで残す
  action pull = all {
    phase == 1,
    val s = ownerAt(mv - 1)
    all {
      payload' = lock.get(s),
      rec' = if (lock.get(s)) rec.setBy(s, rs => rs.union(Set((ownerAt(mv), mv)))) else rec,
      carriedEver' = (carriedEver or lock.get(s)),
      movedWhilePrepared' = (movedWhilePrepared or (lock.get(s) and (pc == 2 or pc == 3))),
    },
    phase' = 2, mv' = mv, lock' = lock, ended' = ended, early' = early,
    fwdCount' = fwdCount, earlyUsed' = earlyUsed, maxHops' = maxHops,
    keepTxn, keepFaults,
  }
  // 受け取る。先に届いた終わりを覚えていれば、ロックを入れない。戻ってきたロックの、前の移動の記録は消す (M23n の規則 2)
  action recv = all {
    phase == 2,
    val d = ownerAt(mv)
    val skip = early.get(d).contains(mv) or (ENDED_GATE and ended.get(d))
    all {
      lock' = if (payload and not(skip)) lock.set(d, true) else lock,
      rec' = if (payload) rec.setBy(d, rs => rs.filter(r => r._2 >= mv)) else rec,
      early' = early.setBy(d, e => e.exclude(Set(mv))),
      earlyUsed' = (earlyUsed or (payload and skip)),
    },
    phase' = 3, payload' = false, mv' = mv, ended' = ended,
    fwdCount' = fwdCount, carriedEver' = carriedEver, maxHops' = maxHops, movedWhilePrepared' = movedWhilePrepared,
    keepTxn, keepFaults,
  }
  // ack。渡した側は、ロックの写しを消す
  action ack = all {
    phase == 3,
    lock' = lock.set(ownerAt(mv - 1), false),
    phase' = 0, mv' = mv, payload' = payload, ended' = ended, early' = early, rec' = rec,
    keepTxn, keepFaults, keepGhosts,
  }

  // ---- 故障: シャードの再起動。メモリのロック、終わりの覚え、先に届いた終わりの覚えと、保存していない記録が消える ----
  // 受け取り中のシャードの再起動は入れない (実装では、子が pull をやり直し、親は、そのときの写しからロックを載せ直す)
  action restart(s: int): bool = all {
    restarts < RESTARTS, not(phase == 2 and ownerAt(mv) == s),
    restarts' = restarts + 1,
    lock' = lock.set(s, false), ended' = ended.set(s, false), early' = early.set(s, Set()),
    rec' = if (DURABLE) rec else rec.set(s, Set()),
    lockU' = (lockU and s != P),
    pc' = pc, view' = view, home' = home, part' = part, msgs' = msgs, aborts' = aborts, retried' = retried,
    lost' = lost, lostEnd' = lostEnd,
    keepMove, keepGhosts,
  }

  action deliverSome = { nondet m = oneOf(msgs) deliver(m) }
  action step = any {
    lockX, prepare, commit, abortTry, rollback, fence, pull, recv, ack,
    deliverSome,
    { nondet m = oneOf(msgs) lose(m) },
    { nondet s = oneOf(SHARDS) restart(s) },
  }

  // ---- 不変条件 ----
  val faulted = restarts > 0
  val endReleases = (pc >= 3 and quiet and not(lostEnd)) implies not(anyLock)
  val endReleasesCommitted = (pc == 3 and quiet) implies not(anyLock)
  val endReleasesUnlock = (pc == 4 and quiet and not(lostEnd)) implies not(anyLock)
  val locksSame = (not(faulted) and quiet and not(lostEnd)) implies lock.get(owner) == lockU
  // 行が飛んでいる間の持ち主のロックは、渡す側の写しである
  val openKeeps = ((pc == 1 or pc == 2) and not(faulted)) implies lock.get(owner)
  val noStray = (quiet and not(lostEnd)) implies SHARDS.forall(s => lock.get(s) implies s == owner)
  val fwdBounded = msgs.forall(m => m.hops <= NMOVES)
  val fastPath = carriedEver or fwdCount == 0
  val m23rSafe = and { endReleases, locksSame, openKeeps, noStray, fwdBounded, fastPath }

  // ---- witness ----
  // prepare の後、finalize の前に運んだロックが、転送された終わりで放され、取引は確定している
  val witnessCarriedCommit = not(pc == 3 and quiet and movedWhilePrepared and fwdCount > 0 and not(anyLock) and not(faulted) and mv == NMOVES)
  // pull の応答が飛んでいる間に届いた finalize の転送を覚え、届いたロックを入れない
  val witnessEarlyEnd = not(pc == 3 and quiet and earlyUsed and not(faulted))
  // 転送が 2 段 (鎖)
  val witnessTwoHops = not(pc == 3 and quiet and maxHops == 2)
  // 範囲が戻り、P に戻ってきたロックを、確定が放す (転送は 1 つも要らないこともある)
  val witnessReturned = not(pc == 3 and quiet and mv == 2 and movedWhilePrepared and not(anyLock) and not(faulted))
  // 中止された試みの後、範囲が動き、やり直しの prepare のときも、新しい持ち主にロックがあり、確定する
  val witnessRetryKeeps = not(pc == 2 and retried and mv >= 1 and phase == 0 and lock.get(owner) and not(faulted) and msgs == Set())
  // 渡した側が、転送の後に再起動しても、終わりは届く
  val witnessRestartAfterForward = not(pc == 3 and quiet and faulted and fwdCount > 0 and not(anyLock) and movedWhilePrepared)
  // 新しい持ち主が、自分の finalize を、ロックより先に受け、その後で届いたロックを、渡した側の転送が放す
  val witnessEndedBeforeLock = not(pc == 3 and phase == 3 and ended.get(C) and lock.get(C))
  // 例外: 失われた unlock の先のロックが残る (lease の期限で切れる)
  val witnessLeftover = not(pc == 4 and quiet and lostEnd and anyLock)
  // いまの実装: 確定した取引の、運んだロックが残る
  val witnessToday = not(pc == 3 and quiet and not(faulted) and lock.get(C) and not(lostEnd))

  // ---- 活性 ----
  val vars = (pc, view, home, part, mv, phase, payload, lock, ended, early, rec, msgs, lockU, restarts, lost, aborts,
              fwdCount, carriedEver, earlyUsed, lostEnd, retried, maxHops, movedWhilePrepared)
  temporal fairness = weakFair(deliverSome, vars) and weakFair(pull, vars) and weakFair(recv, vars) and weakFair(ack, vars)
  temporal endsDelivered = fairness implies eventually(always(msgs == Set()))
}

// ---- 規則 (緑) ----------------------------------------------------------------------------------------------------------

// 1 回の移動。終わりを転送し、先に届いた終わりを覚える。案 A (転送の失敗は見ない)。再起動 1 回、中止 1 回
module m23r_green {
  import m23r_core(END_FWD = true, UNLOCK_FWD = true, EARLY = true, ENDED_GATE = false, ABORT_ENDS = false, DURABLE = true, RETRY = false,
                   PATH = 0, ANCHOR = 0, RESTARTS = 1, LOSE = 0, ABORTS = 1).*
  pure def fin(s: int): Msg = { kind: K_FIN, to: s, via: 0, src: Q, srcVia: 0, hops: 0 }
  // test/open/carried-lock-outlives-commit.test.ts の順序。prepare の後に範囲が動き、P への finalize が、C へ転送される
  run carriedCommitTest =
    init.then(lockX).then(prepare).then(commit).then(fence).then(pull).then(recv).then(ack)
        .expect(lock.get(C) and not(lock.get(P)) and rec.get(P) == Set((C, 1)))
        .then(deliver(fin(P)))
        .expect(msgs == Set({ kind: K_FIN, to: C, via: 1, src: P, srcVia: 0, hops: 1 }) and lock.get(C))
        .then(deliver({ kind: K_FIN, to: C, via: 1, src: P, srcVia: 0, hops: 1 }))
        .expect(quiet and not(anyLock) and m23rSafe and not(witnessCarriedCommit))
  // pull の応答が飛んでいる間の finalize。C は、先に届いた終わりを覚えて、届いたロックを入れない
  run earlyEndTest =
    init.then(lockX).then(prepare).then(commit).then(fence).then(pull)
        .then(deliver(fin(P))).then(deliver({ kind: K_FIN, to: C, via: 1, src: P, srcVia: 0, hops: 1 }))
        .expect(early.get(C) == Set(1))
        .then(recv).then(ack)
        .expect(quiet and not(anyLock) and m23rSafe and not(witnessEarlyEnd))
  // 中止された試みは、ロックを放さない。範囲が動いた後のやり直しの prepare は、新しい持ち主へ行き、ロックは、そこにある
  run retryKeepsTest =
    init.then(lockX).then(prepare).then(abortTry)
        .then(deliver({ kind: K_ABORT, to: P, via: 0, src: Q, srcVia: 0, hops: 0 }))
        .expect(lock.get(P))
        .then(fence).then(pull).then(recv).then(ack).then(prepare).then(prepare)
        .expect(pc == 2 and part == C and lock.get(C) and m23rSafe and not(witnessRetryKeeps))
        .then(commit).then(deliver(fin(C)))
        .expect(quiet and not(anyLock) and m23rSafe)
  // 運ばない取引の finalize と unlock は、何も転送しない
  run fastPathTest =
    init.then(lockX).then(prepare).then(commit).then(deliver(fin(P)))
        .expect(quiet and fwdCount == 0 and not(anyLock))
}
// 鎖 (P → C → D)
module m23r_green_chain {
  import m23r_core(END_FWD = true, UNLOCK_FWD = true, EARLY = true, ENDED_GATE = false, ABORT_ENDS = false, DURABLE = true, RETRY = false,
                   PATH = 1, ANCHOR = 0, RESTARTS = 1, LOSE = 0, ABORTS = 1).*
  run chainTest =
    init.then(lockX).then(prepare).then(commit)
        .then(fence).then(pull).then(recv).then(ack).then(fence).then(pull).then(recv).then(ack)
        .expect(lock.get(D) and rec.get(P) == Set((C, 1)) and rec.get(C) == Set((D, 2)))
        .then(deliver({ kind: K_FIN, to: P, via: 0, src: Q, srcVia: 0, hops: 0 }))
        .then(deliver({ kind: K_FIN, to: C, via: 1, src: P, srcVia: 0, hops: 1 }))
        .then(deliver({ kind: K_FIN, to: D, via: 2, src: C, srcVia: 1, hops: 2 }))
        .expect(quiet and not(anyLock) and m23rSafe and not(witnessTwoHops))
}
// 戻り (P → C → P)
module m23r_green_return {
  import m23r_core(END_FWD = true, UNLOCK_FWD = true, EARLY = true, ENDED_GATE = false, ABORT_ENDS = false, DURABLE = true, RETRY = false,
                   PATH = 2, ANCHOR = 0, RESTARTS = 1, LOSE = 0, ABORTS = 1).*
  // ロックが P に戻り、P は前の移動の記録を消している。P への finalize は、戻ってきたロックを放し、何も転送しない
  run returnTest =
    init.then(lockX).then(prepare).then(commit)
        .then(fence).then(pull).then(recv).then(ack).then(fence).then(pull).then(recv).then(ack)
        .expect(lock.get(P) and rec.get(P) == Set() and rec.get(C) == Set((P, 2)))
        .then(deliver({ kind: K_FIN, to: P, via: 0, src: Q, srcVia: 0, hops: 0 }))
        .expect(quiet and not(anyLock) and fwdCount == 0 and m23rSafe and not(witnessReturned))
}
// x の新しい持ち主 C が anchor で、自分の finalize を受ける (ロックより先に届くことがある)。鎖
module m23r_green_anchor {
  import m23r_core(END_FWD = true, UNLOCK_FWD = true, EARLY = true, ENDED_GATE = false, ABORT_ENDS = false, DURABLE = true, RETRY = false,
                   PATH = 1, ANCHOR = 2, RESTARTS = 1, LOSE = 0, ABORTS = 1).*
  // C は、自分の finalize を、ロックより先に受ける。届いたロックは入り、P の finalize の転送が放す
  run endedBeforeLockTest =
    init.then(lockX).then(prepare).then(commit).then(fence).then(pull)
        .then(deliver({ kind: K_FIN, to: C, via: 0, src: Q, srcVia: 0, hops: 0 }))
        .then(recv)
        .expect(ended.get(C) and lock.get(C) and not(witnessEndedBeforeLock))
        .then(ack).then(deliver({ kind: K_FIN, to: P, via: 0, src: Q, srcVia: 0, hops: 0 }))
        .then(deliver({ kind: K_FIN, to: C, via: 1, src: P, srcVia: 0, hops: 1 }))
        .expect(quiet and not(anyLock) and m23rSafe)
}
// 受け取る側が、終わったと知っている取引のロックを入れない形を足しても、同じ性質が成り立つ (要るのは EARLY で、これではない)
module m23r_green_gate {
  import m23r_core(END_FWD = true, UNLOCK_FWD = true, EARLY = true, ENDED_GATE = true, ABORT_ENDS = false, DURABLE = true, RETRY = false,
                   PATH = 1, ANCHOR = 2, RESTARTS = 1, LOSE = 0, ABORTS = 1).*
}
// 案 B: finalize の転送は答えを待ち、失われたら、finalize がやり直される。確定した取引のロックは、転送が失われても残らない
module m23r_green_retry {
  import m23r_core(END_FWD = true, UNLOCK_FWD = true, EARLY = true, ENDED_GATE = false, ABORT_ENDS = false, DURABLE = true, RETRY = true,
                   PATH = 1, ANCHOR = 0, RESTARTS = 1, LOSE = 1, ABORTS = 1).*
  run lostForwardTest =
    init.then(lockX).then(prepare).then(commit).then(fence).then(pull).then(recv).then(ack)
        .then(deliver({ kind: K_FIN, to: P, via: 0, src: Q, srcVia: 0, hops: 0 }))
        .then(lose({ kind: K_FIN, to: C, via: 1, src: P, srcVia: 0, hops: 1 }))
        .expect(msgs == Set({ kind: K_FIN, to: P, via: 0, src: Q, srcVia: 0, hops: 0 }) and lock.get(C) and not(lostEnd))
        .then(deliver({ kind: K_FIN, to: P, via: 0, src: Q, srcVia: 0, hops: 0 }))
        .then(deliver({ kind: K_FIN, to: C, via: 1, src: P, srcVia: 0, hops: 1 }))
        .expect(quiet and not(anyLock) and endReleasesCommitted)
}
// 活性 (故障なし、戻り)
module m23r_live {
  import m23r_core(END_FWD = true, UNLOCK_FWD = true, EARLY = true, ENDED_GATE = false, ABORT_ENDS = false, DURABLE = true, RETRY = false,
                   PATH = 2, ANCHOR = 2, RESTARTS = 0, LOSE = 0, ABORTS = 1).*
}
module m23r_live_chain {
  import m23r_core(END_FWD = true, UNLOCK_FWD = true, EARLY = true, ENDED_GATE = false, ABORT_ENDS = false, DURABLE = true, RETRY = true,
                   PATH = 1, ANCHOR = 2, RESTARTS = 0, LOSE = 1, ABORTS = 1).*
}

// ---- 赤: 条件を 1 つずつ外す ----------------------------------------------------------------------------------------------

// 赤: いまの実装。finalize は、運んだ記録の先へ終わりを転送しない (unlock は転送する)
module m23r_red_today {
  import m23r_core(END_FWD = false, UNLOCK_FWD = true, EARLY = true, ENDED_GATE = false, ABORT_ENDS = false, DURABLE = true, RETRY = false,
                   PATH = 0, ANCHOR = 0, RESTARTS = 0, LOSE = 0, ABORTS = 1).*
  // test/open/carried-lock-outlives-commit.test.ts: P への finalize は P の写しを放すだけで、C のロックは残る
  run todayTest =
    init.then(lockX).then(prepare).then(commit).then(fence).then(pull).then(recv).then(ack)
        .then(deliver({ kind: K_FIN, to: P, via: 0, src: Q, srcVia: 0, hops: 0 }))
        .expect(quiet and lock.get(C) and not(lockU) and not(endReleases) and not(locksSame) and endReleasesUnlock and not(witnessToday))
}
// 赤: 受け取る側が、ロックより先に届いた finalize の転送を覚えない。飛んでいる間の確定の後に、ロックが届く
module m23r_red_no_early {
  import m23r_core(END_FWD = true, UNLOCK_FWD = true, EARLY = false, ENDED_GATE = false, ABORT_ENDS = false, DURABLE = true, RETRY = false,
                   PATH = 0, ANCHOR = 0, RESTARTS = 0, LOSE = 0, ABORTS = 1).*
  run raceTest =
    init.then(lockX).then(prepare).then(commit).then(fence).then(pull)
        .then(deliver({ kind: K_FIN, to: P, via: 0, src: Q, srcVia: 0, hops: 0 }))
        .then(deliver({ kind: K_FIN, to: C, via: 1, src: P, srcVia: 0, hops: 1 }))
        .then(recv).then(ack)
        .expect(quiet and lock.get(C) and not(endReleases))
}
// 赤: abort を終わりとして扱う (終わりを 1 つの入口にするとき、中止まで通す誤り)。やり直す取引が、ロックを失う
module m23r_red_abort_ends {
  import m23r_core(END_FWD = true, UNLOCK_FWD = true, EARLY = true, ENDED_GATE = false, ABORT_ENDS = true, DURABLE = true, RETRY = false,
                   PATH = 0, ANCHOR = 0, RESTARTS = 0, LOSE = 0, ABORTS = 1).*
  run retryLosesTest =
    init.then(lockX).then(prepare).then(abortTry)
        .then(deliver({ kind: K_ABORT, to: P, via: 0, src: Q, srcVia: 0, hops: 0 }))
        .expect(pc == 1 and not(lock.get(P)) and not(openKeeps))
}
// 赤: 運んだ記録をメモリにだけ持つ。渡した側が再起動すると、finalize は転送されない
module m23r_red_memory_record {
  import m23r_core(END_FWD = true, UNLOCK_FWD = true, EARLY = true, ENDED_GATE = false, ABORT_ENDS = false, DURABLE = false, RETRY = false,
                   PATH = 0, ANCHOR = 0, RESTARTS = 1, LOSE = 0, ABORTS = 1).*
  run restartTest =
    init.then(lockX).then(prepare).then(commit).then(fence).then(pull).then(recv).then(ack).then(restart(P))
        .then(deliver({ kind: K_FIN, to: P, via: 0, src: Q, srcVia: 0, hops: 0 }))
        .expect(quiet and lock.get(C) and not(endReleases))
}
// 赤 (案 A の限界): 転送の失敗を見ない形では、失われた finalize の転送の先に、確定した取引のロックが残る (lease の期限まで)
module m23r_red_best_effort {
  import m23r_core(END_FWD = true, UNLOCK_FWD = true, EARLY = true, ENDED_GATE = false, ABORT_ENDS = false, DURABLE = true, RETRY = false,
                   PATH = 0, ANCHOR = 0, RESTARTS = 0, LOSE = 1, ABORTS = 1).*
  run lostTest =
    init.then(lockX).then(prepare).then(commit).then(fence).then(pull).then(recv).then(ack)
        .then(deliver({ kind: K_FIN, to: P, via: 0, src: Q, srcVia: 0, hops: 0 }))
        .then(lose({ kind: K_FIN, to: C, via: 1, src: P, srcVia: 0, hops: 1 }))
        .expect(quiet and lock.get(C) and lostEnd and endReleases and not(endReleasesCommitted))
}
// 例外: 失われた unlock (Worker が死んだ)。ロックは残る (lease の期限で切れる)。性質は、この走りを除いて成り立つ
module m23r_lost_unlock {
  import m23r_core(END_FWD = true, UNLOCK_FWD = true, EARLY = true, ENDED_GATE = false, ABORT_ENDS = false, DURABLE = true, RETRY = true,
                   PATH = 0, ANCHOR = 0, RESTARTS = 0, LOSE = 1, ABORTS = 1).*
}
