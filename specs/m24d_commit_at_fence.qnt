// -*- mode: Bluespec; -*-
// M24d: 行ロックを失った取引の COMMIT が、表の書き込み禁止に当たる (未解決の問題 59)
//
// 2026-11-17 に書いた。実装より先に書いたモデルである。設計は docs/design-refresh-across-move.md の「Worker 側の残り」にある。
//
// 背景。m24_retry (specs/m24_table_epochs.qnt) と M24c (m24c_lock_holders.qnt) の規則 (WAIT_LOCKS、WOUND、HOLD、RETRY、KEEP_BUDGET、
// FRESH_EPOCH と、M24c の 5 つ) は、取引の書き込みの文が、表の書き込み禁止に当たる形だけを持つ。COMMIT は 1 手で、禁止に当たらない。
// ロックのあるシャードは prepare を適用しないからである。当たるのは、ロックを故障で失ったときである。
//   取引が x1 (P) と x2 (Q) を書く。P が再起動して、メモリの x1 のロックが消える。別の接続が X の DDL を始める。P は、ロックがないので
//   prepare を適用し、Q は、x2 のロックを待つ。取引が COMMIT する。P は、x1 の書き込みを、書き込み禁止で断る
//   (test/open/commit-hits-fence-after-lock-loss.test.ts。いまは、取引が SQLITE_BUSY で失敗する)。
// SQLite では、書いた取引の COMMIT は、ほかの接続の DDL では失敗しない (DDL のほうが待つ)。
//
// COMMIT を 1 手にすると、要るものが見えない。シャードの prepare (kernel.ts の prepareSync) は、どの出口でも、取引の行ロックを放す。
// 通ったときは intent が行を守るので放し、断ったときも放す。anchor は、中止を記録すると Worker にすぐ答え、参加者の intent を消す
// abort は、後から届く (decideAbort の background)。上の場面で、Q が先に prepare を通すと、x2 のロックは放され、P が断り、中止が
// Q の intent を消す。Q には、DDL の prepare を待たせるものが何もなくなる。ここでは、COMMIT を、参加者ごとの prepare と、決着と、
// 後から届く abort に分ける。
//
// 決めた規則 (条件 6 つの積。赤は 1 つずつ外す)。COMMIT は、X の行ロックを持つ取引の文の 1 つとして、書き込みの文と同じ扱いにする。
//   HOLD_COMMIT    COMMIT の書き込みが、開いている試みの書き込み禁止に当たったシャードは、断るときに、その行のロックを取引に与える
//                  (m24_retry の HOLD を、COMMIT にも)。
//   VALIDATE_FIRST そのシャードは、与える前に、その書き込みを検証する。行が、取引が書いた後に別の接続に書かれていれば、競合で断り、
//                  ロックを与えず、Worker は DDL を取り消させない。COMMIT の行は、取引がもう読んだ行なので、検証せずに与えると、
//                  読んだ後に書かれた行のロックを取引が持つ (M25 の EXTEND_ONLY が禁じる形。m25_red_regrant)。
//   WOUND_COMMIT   Worker は、COMMIT が書き込み禁止だけで断られたら、Meta に、開いている試みを取り消させ (ONE_RESTART: 同じ 1 手で、
//                  やり直しの prepare が記録される)、COMMIT をやり直す。0 は、いまのコード (COMMIT は競合で失敗する)。2 は、禁止が
//                  解けるのを待つ形。
//   KEEP_LOCKS     中止された試みの後も、取引の行が、ロックか intent に守られ続ける。形は 2 つある (0 は、いまの prepareSync)。
//                    1  prepare は、取引の行ロックを放さない (intent と並べて持つ)。放すのは、確定の適用 (phase 2) と、取引の終わりの
//                       unlock と、lease の期限である。中止された試みの後も、ロックは残り、DDL の prepare を待たせ続ける。
//                    2  prepare は、いまと同じくロックを放す。やり直す中止 (書き込み禁止だけで断られた試み) の abort が届いたシャードは、
//                       消す intent の行のロックを、取引に与え直す。intent が abort まで行を守ったので、検証は要らない。ロックと intent を
//                       同じ行に並べて持つことがない (1 は、行ロックの待ちと wound-wait が、intent のある行のロックを見ることになる。
//                       M9 にない形で、このモデルは取引 1 件なので、それを確かめない)。
//                    0  赤: いまの prepareSync。prepare がロックを放し、abort が intent を消すと、行を守るものがなくなる。
//   OWN_ABORTED    やり直しの prepare は、同じ取引の、中止と決まった前の試みの intent を、競合に数えない。消してから確かめる
//                  (Worker が、中止と答えられた試みの ID を、やり直しの要求に載せる)。前の試みの abort は、やり直しより後に届き得る。
//   NEW_ID         やり直しは、新しい 2PC の ID で行う。ID は中身の指紋で、DDL を取り消させただけでは中身が変わらないので、同じ ID に
//                  なる。同じ ID の COMMIT には、anchor が、記録した中止を答える。
// 持ち主の判断が要る選択肢が 1 つある。
//   WOUND_PREPARED true は、全部のシャードが ok と答えた試みも、取り消させる。false は、Meta がそれを断り、COMMIT は失敗する。
//                  全部のシャードが ok と答えられるのは、取引が、書いたときのロックを全部失っていたときだけである。Worker の
//                  「X のロックを持つ」は、Worker の覚えで、再起動の後は古いことがある。
//
// 故障は、シャードの再起動 (メモリの行ロックが消える。intent と、DDL の列の適用は残る) である。M25 と同じく、置き場所をまたぐ性質は、
// 故障のない走りについて言う (m24_retry と M24c が確かめている)。ここでは、故障のある走りについて、下の性質を確かめる。
//
// 時刻、内部の手、刻みは m24_retry と同じ (刻みは、内部の手がどれもできないときにだけ進む。期限 B は 2 刻み)。
// モデル: 表 X、行 x1 と x2 (置き場所は init が選ぶ)、悲観の取引 1 件 (x1 を書き、x2 を書き、COMMIT する)、X の DDL 1 回、
// 別の接続の autocommit の書き込み W (取引が書いた行を、ロックも intent もないときに書く)。シャードの位置は M24c と同じ 4 つ。
// DDL の規則は、M24c の決めた設計に固定した (ONE_RESTART を含む)。再起動は、COMMIT の prepare が飛んでいる間には起こさない
// (RPC の喪失と再送は、どのモデルにもない)。
//
// invariant:
//   asSqlite          m24_retry と同じ。ただし、DDL が、取引がロックを持ち続けたはずの間に確定してよいのは、その時、取引が、書いた
//                     ときのロックを全部失っていたときだけである。DDL は、期限より前に SQLITE_BUSY にならず、期限までに終わる
//   holderSurvives    取引が失敗するのは、別の接続が、取引の書いた行を書いたとき (検証の競合。M25 の witnessRestartCaught) か、
//                     取引が、書いたときのロックを全部失っていて、DDL に当たったときだけである。ロックを 1 つでも持ち続けた取引は、
//                     DDL のために失敗しない (問題 59)。自分の前の試みの intent や、同じ ID の記録では、失敗しない
//   faultFree         再起動のない走りでは、取引は失敗せず、COMMIT は書き込み禁止に当たらない
//   holderNotDelayed  行を書いた取引の文は、時刻をまたいで待たない
//   noReblock         取引は、同じシャードで、2 度取り消させない。ただし、そのシャードが禁止で断ってから取り消させるまでに再起動して、
//                     与えたロックが消えていた取り消しは、数えない (故障のたびに、もう一度当たってよい)
//   checkSawRows      DDL の commit が頼る ok は、どれも、そのシャードがその後で行の書き込みを受けていないものである
//   serializable      確定した取引の書いた行は、取引が書いた後に、別の接続に書かれていない (失われた更新がない)
//   lockProtects      取引がロックを持つ行は、取引が書いた後に、別の接続に書かれていない (M25 と同じ)
//   preparedStays     全部のシャードが ok と答えた試みを取り消させるのは、書いたときのロックを全部失った取引だけである
//   preparedStaysStrict  全部のシャードが ok と答えた試みは、取り消されない (M24c の preparedStays のまま。WOUND_PREPARED = false で守る)
module m24d_core {
  const HOLD_COMMIT: bool
  const VALIDATE_FIRST: bool
  const WOUND_COMMIT: int
  const KEEP_LOCKS: int
  const OWN_ABORTED: bool
  const NEW_ID: bool
  const WOUND_PREPARED: bool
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
  pure val A_NONE = 0           // 参加者でない
  pure val A_ASKED = 1          // prepare を送った。まだ答えていない
  pure val A_OK = 2             // intent を置いた
  pure val A_FENCE = 3          // 開いている試みの書き込み禁止で断った (TableLocked)
  pure val A_FINAL = 4          // やり直せない理由で断った
  // COMMIT の段
  pure val C_IDLE = 0           // 試みはない
  pure val C_PREP = 1           // prepare を送った
  pure val C_REFUSED = 2        // anchor が中止を記録し、Worker に「書き込み禁止で断られた」と答えた
  // 取引が失敗した理由
  pure val WHY_DDL = 1          // DDL (古い計画か、書き込み禁止)
  pure val WHY_WRITE = 2        // 別の接続が、取引の書いた行を書いた (検証の競合)
  pure val WHY_OWN = 3          // 自分の、中止と決まった前の試みの intent
  pure val WHY_ID = 4           // 同じ 2PC の ID の、中止の記録
  pure val WHY_AT_FENCE = 5     // WHY_WRITE のうち、書き込み禁止のシャードが、ロックを与える前の検証で見つけたもの (witness 用)

  // ghost。1 つの記録にまとめた。振る舞いを変えない
  type Ghost = {
    d0: int,                    // DDL を始めた時刻 (-1 まだ)
    dEnd: int,                  // DDL が終わった時刻
    tW: int,                    // 利用者が x1 の書き込みを送った時刻
    tC: int,                    // 利用者が COMMIT を送った時刻
    failWhy: Set[int],          // 取引が失敗した理由
    lost: Set[int],             // 取引が書いた行のうち、書いたときのロックを再起動で失った行 (後で与え直されても、残る)
    everLostAll: bool,          // 取引が、書いたときのロックを全部失ったことがある (witness 用)
    ddlPastLost: bool,          // DDL が確定した時、取引は、書いたときのロックを全部失っていた
    failLost: bool,             // 取引が失敗した時、取引は、書いたときのロックを全部失っていた
    commitFenced: bool,         // COMMIT の書き込みが、書き込み禁止に当たった
    ownCleared: bool,           // やり直しの prepare が、前の試みの残った intent を消して通った (witness 用)
    delayed: bool,              // 行を書いた取引の文が、答えのないまま時刻をまたいだ
    reblocked: bool,            // 取引が、同じシャードで、そのシャードの再起動を挟まずに、2 度取り消させた
    badCheck: bool,             // DDL の commit が、その後で行の書き込みを受けたシャードの ok に頼った
    preparedWound: bool,        // 全部のシャードが ok と答えた試みを、取引が取り消させた
    preparedWoundHolder: bool,  // 同上で、取引は、書いたときのロックを 1 つは持ち続けていた
    lostUpdate: bool,           // 取引が、書いた後に別の接続に書かれた行を、確定した
    retried: bool,              // 取り消しとやり直しがあった (witness 用)
    woundAt: Set[int],          // 取引が取り消させたシャード。取り消させた時に、断ったときに与えられたロックをまだ持っていたものだけ
    quiet: Set[int],            // 取引の文が書き込み禁止に当たってから、再起動していないシャード (再起動で与えられたロックを失った
                                // 後の取り消しは、もう一度当たってもよい)
    late: Set[int],             // ok と答えた後で、行の書き込みを受けたシャード
  }

  var now: int
  var sh: int -> int            // 行 -> シャード
  // ---- DDL (M24c と同じ) ----
  var meta: int
  var dres: int
  var dstart: int
  var cur: int -> int
  var lag: int -> bool
  var acked: Set[int]
  // ---- 取引 ----
  var pc: int                   // 0 x1 を書く前、1 x1 を書いた、2 x2 を書いた、3 確定した、4 失敗した
  var pend: bool                // 利用者が次の文を送り、まだ答えがない
  var locks: Set[int]           // 取引が、いまロックを持つ行 (シャードのメモリにある)
  var rebased: bool
  // ---- COMMIT ----
  var cph: int
  var ans: int -> int           // シャード -> いまの試みの答え
  var left: Set[int]            // 中止と決まった前の試みの intent が、まだ残っているシャード
  var tried: bool               // COMMIT の試みが、中止されたことがある
  var why: Set[int]             // いまの試みで、参加者が断った理由
  // ---- 世界 ----
  var dirty: Set[int]           // 取引が書いた後で、別の接続が書いた行
  var restarts: int
  var g: Ghost

  pure val noAns: int -> int = SHARDS.mapBy(_ => A_NONE)

  action initWith(a: int, b: int): bool = all {
    now' = 0, sh' = Map(X1 -> a, X2 -> b),
    meta' = NONE, dres' = RUNNING, dstart' = -1, cur' = SHARDS.mapBy(_ => UNSEEN), lag' = SHARDS.mapBy(_ => false), acked' = Set(),
    pc' = 0, pend' = false, locks' = Set(), rebased' = false,
    cph' = C_IDLE, ans' = noAns, left' = Set(), tried' = false, why' = Set(),
    dirty' = Set(), restarts' = 0,
    g' = { d0: -1, dEnd: -1, tW: -1, tC: -1, failWhy: Set(), lost: Set(), everLostAll: false, ddlPastLost: false, failLost: false,
           commitFenced: false, ownCleared: false, delayed: false, reblocked: false, badCheck: false, preparedWound: false,
           preparedWoundHolder: false, lostUpdate: false, retried: false, woundAt: Set(), quiet: Set(), late: Set() },
  }
  action init = {
    nondet a = oneOf(SHARDS)
    nondet b = oneOf(SHARDS)
    all { PLACES != 1 or a == b, PLACES != 2 or a != b, initWith(a, b) }
  }

  action keepDdl = all { meta' = meta, dres' = dres, dstart' = dstart, cur' = cur, lag' = lag, acked' = acked }
  action keepTxn = all { pc' = pc, pend' = pend, locks' = locks, rebased' = rebased }
  action keepCommit = all { cph' = cph, ans' = ans, left' = left, tried' = tried, why' = why }
  action keepWorld = all { dirty' = dirty, restarts' = restarts }
  action keepGhost = g' = g
  action keepEnv = all { now' = now, sh' = sh }

  // ---- 見えるもの ----
  def deadline: int = dstart + B
  def closed: bool = meta == COMMITTED or meta == ABORTED
  def rowsAt(s: int): Set[int] = ROWS.filter(r => sh.get(r) == s)
  /** 取引が書いた行。 */
  def written: Set[int] = if (pc == 1) Set(X1) else if (pc == 2) Set(X1, X2) else Set()
  /** COMMIT の参加者。 */
  def parts: Set[int] = written.map(r => sh.get(r))
  /** 取引の Worker は、X の行ロックを持つと覚えている (要求が運ぶ)。再起動でロックが消えていても、覚えは残る。 */
  def claims: bool = pc == 1 or pc == 2
  /** 取引は、書いた行の、書いたときのロックを、全部失っている (書き込み禁止のシャードが与え直したロックは、数えない)。 */
  def lostAllNow: bool = claims and written.subseteq(g.lost)
  def lockedAt(s: int): bool = locks.exists(r => sh.get(r) == s)
  def intentAt(s: int): bool = ans.get(s) == A_OK or left.contains(s)
  /** s の prepare の適用を待たせるもの。X の行ロックと、決着していない intent (版の適用は、intent を決着させてから行う)。 */
  def held(s: int): bool = lockedAt(s) or intentAt(s)
  def fenced(s: int): bool = cur.get(s) == FENCED or lag.get(s)
  def openFence(s: int): bool = cur.get(s) == FENCED and meta == OPEN
  def pendingAt(s: int): bool = cur.get(s) == PENDING
  def stale(s: int): bool = cur.get(s) == ENDED and meta == COMMITTED and not(rebased)
  /** 取引の次の書き込みの行と、そのシャード。 */
  def nextRow: int = if (pc == 0) X1 else X2
  def nextShard: int = sh.get(nextRow)
  /** 開いている試みの禁止のうち、取引の送った文が当たっているもの。書き込みの文は行のシャード、COMMIT は断った参加者。 */
  def blockers: Set[int] =
    (if (pc <= 1) Set(nextShard) else SHARDS.filter(s => ans.get(s) == A_FENCE)).filter(s => openFence(s))
  def seen(s: int): int = if (held(s)) PENDING else FENCED

  // ---- 内部の手ができるか。tick の条件と、手の条件の両方に、この定義だけを使う ----
  // 書き込みの文 (m24_retry と M24c のまま)。待っているシャードは、X のロックを持つ (と要求が言う) 取引にだけ与える
  def canWrite: bool = pend and pc <= 1 and not(fenced(nextShard)) and (not(pendingAt(nextShard)) or claims)
  def canHold: bool = pend and pc == 1 and fenced(nextShard) and not(locks.contains(X2))
  def canStart: bool = pend and pc == 2 and cph == C_IDLE
  // 参加者は、閉じた試みの禁止 (取り消しか、確定) なら、その終わりを先に適用する (要求が運ぶ epoch で追いつく)
  def canPrep(s: int): bool =
    cph == C_PREP and ans.get(s) == A_ASKED and not(lag.get(s)) and not(cur.get(s) == FENCED and meta != OPEN)
  def canDecide: bool = cph == C_PREP and SHARDS.forall(s => ans.get(s) != A_ASKED)
  // 取り消させる手。書き込みの文は、当たったシャードがロックを与えた後 (m24_retry の HOLD の後)。COMMIT は、断られたと答えられた後
  def canWound: bool = and {
    meta == OPEN, pend, claims, blockers != Set(),
    if (pc <= 1) locks.contains(X2) else (cph == C_REFUSED and WOUND_COMMIT == 1),
    WOUND_PREPARED or acked != SHARDS,
  }
  // 断られた COMMIT を、取り消させずにやり直す。断った禁止の試みが、もう閉じている (期限切れか、確定)
  def canRetryCommit: bool = cph == C_REFUSED and WOUND_COMMIT != 0 and blockers == Set()
  // 断られた COMMIT を、失敗にする。いまのコード (WOUND_COMMIT = 0) と、全部のシャードが ok と答えた試みを Meta が取り消さないとき
  def canGiveUp: bool =
    cph == C_REFUSED and (WOUND_COMMIT == 0 or (WOUND_COMMIT == 1 and meta == OPEN and blockers != Set() and not(WOUND_PREPARED)
                                                 and acked == SHARDS))
  def canClear(s: int): bool = left.contains(s)
  def canSee(s: int): bool = meta == OPEN and cur.get(s) == UNSEEN and not(lag.get(s))
  def canApplyPrep(s: int): bool = meta == OPEN and cur.get(s) == PENDING and not(held(s))
  def canApplyEnd(s: int): bool = closed and cur.get(s) != ENDED and not(lag.get(s))
  def canApplyLag(s: int): bool = lag.get(s)
  def canAck(s: int): bool = meta == OPEN and cur.get(s) == FENCED and not(acked.contains(s))
  def canCommitDdl: bool = dres == RUNNING and meta == OPEN and acked == SHARDS and now <= deadline
  def canExpire: bool = dres == RUNNING and meta != NONE and now >= deadline
  def urgent: bool = or {
    canWrite, canHold, canStart, canDecide, canWound, canRetryCommit, canGiveUp, canCommitDdl, canExpire,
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
    meta' = OPEN, dres' = RUNNING, dstart' = now, cur' = cur, lag' = lag, acked' = acked,
    g' = { ...g, d0: now },
    keepTxn, keepCommit, keepWorld, keepEnv,
  }
  action tick = all {
    now < MAXT, not(urgent),
    now' = now + 1, sh' = sh,
    g' = { ...g, delayed: g.delayed or (pend and claims) },
    keepDdl, keepTxn, keepCommit, keepWorld,
  }

  // ---- 故障と、別の接続 ----
  // シャード s が再起動する。メモリの行ロックが消える。intent と、DDL の列の適用は残る。COMMIT の prepare が飛んでいる間は起こさない
  action restart(s: int): bool = all {
    restarts < RESTARTS_N, cph != C_PREP,
    val gone = locks.intersect(rowsAt(s))
    val lost2 = g.lost.union(gone.intersect(written))
    all {
      locks' = locks.exclude(gone), restarts' = restarts + 1,
      g' = { ...g, lost: lost2, everLostAll: g.everLostAll or (claims and written.subseteq(lost2)), woundAt: g.woundAt.exclude(Set(s)),
             quiet: g.quiet.exclude(Set(s)) },
    },
    pc' = pc, pend' = pend, rebased' = rebased, dirty' = dirty,
    keepDdl, keepCommit, keepEnv,
  }
  // 別の接続の autocommit の書き込みが、取引の書いた行 r を書く。行のロックも intent もなく、シャードが prepare を見ていない
  // (見たシャードは、X のロックを持たない接続の書き込みを、DDL の後ろで待たせる。M24c の CLOSE_WINDOW)
  action otherWrite(r: int): bool = all {
    HAS_W, written.contains(r), not(dirty.contains(r)), not(locks.contains(r)), not(intentAt(sh.get(r))),
    not(lag.get(sh.get(r))), cur.get(sh.get(r)) == UNSEEN or cur.get(sh.get(r)) == ENDED,
    dirty' = dirty.union(Set(r)), restarts' = restarts,
    keepDdl, keepTxn, keepCommit, keepGhost, keepEnv,
  }

  // ---- 取引: 書き込みの文 (m24_retry のまま) ----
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
  // HOLD (m24_retry): 取引の x2 の書き込みが、書き込み禁止に当たった。シャードは書き込みを断り、行のロックを取引に与える
  action holdAtFence = all {
    canHold,
    locks' = locks.union(Set(X2)), pc' = pc, pend' = pend, rebased' = rebased,
    g' = { ...g, quiet: g.quiet.union(Set(nextShard)) },
    keepDdl, keepCommit, keepWorld, keepEnv,
  }
  // WOUND: 取引の文 (書き込みか COMMIT) が、開いている試みの書き込み禁止に当たった。Worker が Meta に、その試みを取り消させる。
  // Meta は同じ 1 手で、やり直しの prepare を記録する (M24c の ONE_RESTART)。COMMIT は、これでやり直せる
  action wound = all {
    canWound,
    meta' = OPEN,
    cur' = SHARDS.mapBy(s => if (cur.get(s) == PENDING) PENDING else UNSEEN),
    lag' = SHARDS.mapBy(s => lag.get(s) or cur.get(s) == FENCED),
    acked' = Set(), dres' = dres, dstart' = dstart,
    g' = { ...g, late: Set(), retried: true,
           reblocked: g.reblocked or blockers.exists(s => g.woundAt.contains(s)),
           woundAt: g.woundAt.union(blockers.intersect(g.quiet)),
           preparedWound: g.preparedWound or acked == SHARDS,
           preparedWoundHolder: g.preparedWoundHolder or (acked == SHARDS and not(lostAllNow)) },
    cph' = C_IDLE, ans' = noAns, left' = left, tried' = tried, why' = Set(),
    keepTxn, keepWorld, keepEnv,
  }

  // ---- 取引: COMMIT ----
  // Worker が COMMIT の試みを始める。前の試みが中止されていて、同じ ID を使うなら、anchor は、記録した中止を答える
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
  // 参加者 s の prepare。順に、前の試みの残った intent、古い計画、書き込み禁止 (VALIDATE_FIRST なら検証が先)、検証、を見る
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
  // anchor が決着を記録する。全員が通れば確定で、参加者は書き込みを適用して、ロックを放す。やり直せない理由があれば、取引は失敗する。
  // 書き込み禁止だけなら、Worker に、そう答える。どちらの中止でも、通った参加者の intent を消す abort は、後から届く (left)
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
        // 中止した試みの intent は、left だけが持つ (abort が届くまで)。ans には、断った参加者 (A_FENCE) だけを残す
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
  // 断った禁止の試みが、もう閉じている。取り消させずに、COMMIT をやり直す
  action retryCommit = all {
    canRetryCommit,
    cph' = C_IDLE, ans' = noAns, left' = left, tried' = tried, why' = Set(),
    keepDdl, keepTxn, keepWorld, keepGhost, keepEnv,
  }
  // 断られた COMMIT が失敗する (いまのコード。または、Meta が、全部のシャードの ok の後の取り消しを断った)
  action giveUp = all {
    canGiveUp,
    pc' = 4, pend' = false, locks' = Set(), rebased' = rebased,
    g' = { ...g, failWhy: Set(WHY_DDL), failLost: lostAllNow },
    cph' = C_IDLE, ans' = noAns, left' = left, tried' = tried, why' = why,
    keepDdl, keepWorld, keepEnv,
  }
  // 中止された試みの abort が、参加者 s に届く。intent を消す。KEEP_LOCKS = 2 では、取引が続いていれば (やり直す中止)、消す intent の
  // 行のロックを与え直す (取引が終わっていれば、written は空である)
  action clear(s: int): bool = all {
    canClear(s),
    left' = left.exclude(Set(s)), cph' = cph, ans' = ans, tried' = tried, why' = why,
    locks' = if (KEEP_LOCKS == 2) locks.union(rowsAt(s).intersect(written)) else locks,
    pc' = pc, pend' = pend, rebased' = rebased,
    keepDdl, keepWorld, keepGhost, keepEnv,
  }

  // ---- 進める側とシャード (M24c のまま。ONE_RESTART なので、進める側のやり直しの手はない) ----
  action commitDdl = all {
    canCommitDdl,
    meta' = COMMITTED, dres' = OK, dstart' = dstart, cur' = cur, lag' = lag, acked' = acked,
    g' = { ...g, dEnd: now, badCheck: g.badCheck or g.late != Set(), ddlPastLost: lostAllNow },
    keepTxn, keepCommit, keepWorld, keepEnv,
  }
  action expire = all {
    canExpire,
    meta' = if (meta == OPEN) ABORTED else meta, dres' = BUSY, dstart' = dstart, cur' = cur, lag' = lag, acked' = acked,
    g' = { ...g, dEnd: now },
    keepTxn, keepCommit, keepWorld, keepEnv,
  }
  action see(s: int): bool = all {
    canSee(s),
    cur' = cur.set(s, seen(s)), meta' = meta, dres' = dres, dstart' = dstart, lag' = lag, acked' = acked,
    keepTxn, keepCommit, keepWorld, keepGhost, keepEnv,
  }
  action applyPrep(s: int): bool = all {
    canApplyPrep(s),
    cur' = cur.set(s, FENCED), meta' = meta, dres' = dres, dstart' = dstart, lag' = lag, acked' = acked,
    keepTxn, keepCommit, keepWorld, keepGhost, keepEnv,
  }
  action applyEnd(s: int): bool = all {
    canApplyEnd(s),
    cur' = cur.set(s, ENDED), meta' = meta, dres' = dres, dstart' = dstart, lag' = lag, acked' = acked,
    keepTxn, keepCommit, keepWorld, keepGhost, keepEnv,
  }
  action applyLag(s: int): bool = all {
    canApplyLag(s),
    lag' = lag.set(s, false),
    cur' = if (meta == OPEN and cur.get(s) == UNSEEN) cur.set(s, seen(s)) else cur,
    meta' = meta, dres' = dres, dstart' = dstart, acked' = acked,
    keepTxn, keepCommit, keepWorld, keepGhost, keepEnv,
  }
  action ack(s: int): bool = all {
    canAck(s),
    acked' = acked.union(Set(s)), meta' = meta, dres' = dres, dstart' = dstart, cur' = cur, lag' = lag,
    keepTxn, keepCommit, keepWorld, keepGhost, keepEnv,
  }

  action step = any {
    issue, startDdl, tick, write, holdAtFence, wound, startCommit, decide, retryCommit, giveUp, commitDdl, expire,
    { nondet s = oneOf(SHARDS) any { restart(s), prep(s), clear(s), see(s), applyPrep(s), applyEnd(s), applyLag(s), ack(s) } },
    { nondet r = oneOf(ROWS) otherWrite(r) },
  }

  // ---- 不変条件 -------------------------------------------------------------
  def D0: int = g.d0 + B
  def heldThrough: bool = g.tW >= 0 and g.tW < g.d0 and not(g.tC >= 0 and g.tC <= D0)
  def releasedInTime: bool = not(g.tW >= 0 and g.tW <= g.d0) or (g.tC >= 0 and g.tC < D0)
  val asSqlite = g.d0 < 0 or and {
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
  val preparedStaysStrict = not(g.preparedWound)
  val commitSafe = and {
    asSqlite, holderSurvives, faultFree, holderNotDelayed, noReblock, checkSawRows, serializable, lockProtects, preparedStays,
  }

  // ---- witness ----
  def strictHolder: bool = g.tW >= 0 and g.tW < g.d0
  // 問題 59 の形。行が 2 つのシャード。ロックを 1 つ失った取引の COMMIT が書き込み禁止に当たり、取り消させて確定し、DDL も確定する
  val witnessCommitAtFence = not(sh.get(X1) != sh.get(X2) and restarts > 0 and not(g.everLostAll) and g.commitFenced and g.retried
                                 and strictHolder and g.tC > g.d0 and g.tC < D0 and pc == 3 and dres == OK)
  // 同じく、取引が期限を過ぎて COMMIT を送る。DDL は期限に SQLITE_BUSY で失敗し、取引はその後で確定する
  val witnessBusyThenCommit = not(not(g.everLostAll) and g.lost != Set() and strictHolder and g.tC > D0 and pc == 3 and dres == BUSY)
  // ロックを全部失った取引の COMMIT が、全部のシャードが ok と答えた試みを取り消させて、確定する (WOUND_PREPARED)
  val witnessLostAllWound = not(g.everLostAll and g.preparedWound and pc == 3 and dres == OK)
  // ロックを全部失った取引が、DDL のために失敗する (DDL が先に確定したか、Meta が取り消しを断った)
  val witnessLostAllRefused = not(g.failLost and pc == 4 and g.failWhy == Set(WHY_DDL))
  // 別の接続が、ロックの消えた行を書いた。COMMIT は、書き込み禁止のシャードで、検証の競合で断られ、DDL は取り消されずに確定する
  val witnessConflictNoWound = not(pc == 4 and g.failWhy.contains(WHY_AT_FENCE) and not(g.retried) and dres == OK)
  // やり直しの prepare が、前の試みの intent の残ったシャードに届き、消して通り、取引が確定する
  val witnessOwnIntent = not(pc == 3 and g.ownCleared)

  // ---- 活性 -----------------------------------------------------------------
  val vars = (now, sh, meta, dres, dstart, cur, lag, acked, pc, pend, locks, rebased, cph, ans, left, tried, why, dirty, restarts, g)
  temporal fairness = and {
    weakFair(write, vars), weakFair(holdAtFence, vars), weakFair(wound, vars), weakFair(startCommit, vars), weakFair(decide, vars),
    weakFair(retryCommit, vars), weakFair(giveUp, vars), weakFair(commitDdl, vars), weakFair(expire, vars), weakFair(tick, vars),
    weakFair(prep(P), vars), weakFair(prep(Q), vars), weakFair(clear(P), vars), weakFair(clear(Q), vars),
    weakFair(see(P), vars), weakFair(see(Q), vars), weakFair(applyPrep(P), vars), weakFair(applyPrep(Q), vars),
    weakFair(applyEnd(P), vars), weakFair(applyEnd(Q), vars), weakFair(applyLag(P), vars), weakFair(applyLag(Q), vars),
    weakFair(ack(P), vars), weakFair(ack(Q), vars),
  }
  // 始めた DDL は終わり、時刻は上限まで進み、送られた文は答えを得る
  temporal commitLive = fairness implies and {
    always((g.d0 >= 0 and dres == RUNNING) implies eventually(dres != RUNNING)),
    eventually(now == MAXT),
    always(pend implies eventually(not(pend))),
  }
}

// ---- 決めた規則 ----------------------------------------------------------------------------------------------------------

// 決めた規則。KEEP_LOCKS は形 1 (形 2 は m24d_green_regrant。どちらにするかは持ち主の判断)。再起動 1 回、別の接続の書き込みあり、
// 置き場所は 4 通り
module m24d_green {
  import m24d_core(HOLD_COMMIT = true, VALIDATE_FIRST = true, WOUND_COMMIT = 1, KEEP_LOCKS = 1, OWN_ABORTED = true, NEW_ID = true,
                   WOUND_PREPARED = true, PLACES = 0, RESTARTS_N = 1, HAS_W = true).*
  // 問題 59 の再現の順序。P が再起動して x1 のロックが消え、DDL が P で prepare を適用し、Q で x2 のロックを待つ。COMMIT は、P で
  // 書き込み禁止に当たり、x1 のロックを受け取り、DDL を取り消させて、やり直しで確定する。DDL は、その後で確定する
  run commitAtFenceTest =
    initWith(P, Q).then(issue).then(write).then(issue).then(write).then(tick)
        .then(restart(P))
        .expect(locks == Set(X2) and not(g.everLostAll))
        .then(startDdl).then(see(P)).then(ack(P)).then(see(Q))
        .expect(cur.get(P) == FENCED and cur.get(Q) == PENDING and not(urgent))
        .then(tick)                                                      // COMMIT は、DDL を始めた刻みの次の刻みに送る (競りのない時刻)
        .then(issue).then(startCommit)
        .then(prep(Q))                                                   // Q は通る。intent を置き、ロックは持ったまま
        .expect(ans.get(Q) == A_OK and locks == Set(X2))
        .then(prep(P))                                                   // P は書き込み禁止。検証して、x1 のロックを与える
        .expect(ans.get(P) == A_FENCE and locks == Set(X1, X2))
        .then(decide)
        .expect(cph == C_REFUSED and left == Set(Q) and not(canApplyPrep(Q)))
        .then(wound)                                                     // 取り消しと、やり直しの prepare
        .expect(cur.get(P) == UNSEEN and lag.get(P) and cur.get(Q) == PENDING)
        .then(applyLag(P))
        .expect(cur.get(P) == PENDING)                                   // P も、x1 のロックを待つ
        .then(startCommit).then(prep(P))
        .then(prep(Q))                                                   // 前の試みの intent が残っている。消して通る
        .expect(ans.get(Q) == A_OK and left == Set())
        .then(decide)
        .expect(pc == 3 and locks == Set())
        .then(applyPrep(P)).then(applyPrep(Q)).then(ack(P)).then(ack(Q)).then(commitDdl)
        .expect(commitSafe and dres == OK and g.dEnd == 2 and not(witnessCommitAtFence) and not(witnessOwnIntent))
}
// KEEP_LOCKS の、もう 1 つの形。prepare はいまと同じくロックを放し、やり直す中止の abort が、intent をロックに戻す
module m24d_green_regrant {
  import m24d_core(HOLD_COMMIT = true, VALIDATE_FIRST = true, WOUND_COMMIT = 1, KEEP_LOCKS = 2, OWN_ABORTED = true, NEW_ID = true,
                   WOUND_PREPARED = true, PLACES = 0, RESTARTS_N = 1, HAS_W = true).*
  // 同じ順序で、Q の abort が、やり直しの前に届く。x2 は、intent から、与え直したロックへ、途切れずに守られる
  run regrantTest =
    initWith(P, Q).then(issue).then(write).then(issue).then(write).then(tick)
        .then(restart(P)).then(startDdl).then(see(P)).then(ack(P)).then(see(Q)).then(tick)
        .then(issue).then(startCommit)
        .then(prep(Q))
        .expect(ans.get(Q) == A_OK and locks == Set())                   // x2 のロックを放した。intent が守る
        .then(prep(P)).then(decide)
        .expect(cph == C_REFUSED and left == Set(Q) and locks == Set(X1) and not(canApplyPrep(Q)))
        .then(clear(Q))
        .expect(locks == Set(X1, X2) and not(canApplyPrep(Q)))         // abort が、x2 のロックを与え直した
        .then(wound).then(applyLag(P))
        .then(startCommit).then(prep(P)).then(prep(Q)).then(decide)
        .expect(pc == 3)
        .then(applyPrep(P)).then(applyPrep(Q)).then(ack(P)).then(ack(Q)).then(commitDdl)
        .expect(commitSafe and dres == OK)
}
// 同上で、全部のシャードが ok と答えた試みは、Meta が取り消さない形 (持ち主の判断の、もう 1 つの案)
module m24d_green_guarded {
  import m24d_core(HOLD_COMMIT = true, VALIDATE_FIRST = true, WOUND_COMMIT = 1, KEEP_LOCKS = 1, OWN_ABORTED = true, NEW_ID = true,
                   WOUND_PREPARED = false, PLACES = 0, RESTARTS_N = 1, HAS_W = true).*
}
// 再起動 2 回 (行が 2 つのシャードにあっても、ロックを全部失える)
module m24d_green2 {
  import m24d_core(HOLD_COMMIT = true, VALIDATE_FIRST = true, WOUND_COMMIT = 1, KEEP_LOCKS = 1, OWN_ABORTED = true, NEW_ID = true,
                   WOUND_PREPARED = true, PLACES = 0, RESTARTS_N = 2, HAS_W = true).*
}
// 故障のない走り。COMMIT は書き込み禁止に当たらず、m24_retry と同じ結果になる
module m24d_green_no_fault {
  import m24d_core(HOLD_COMMIT = true, VALIDATE_FIRST = true, WOUND_COMMIT = 1, KEEP_LOCKS = 1, OWN_ABORTED = true, NEW_ID = true,
                   WOUND_PREPARED = true, PLACES = 0, RESTARTS_N = 0, HAS_W = true).*
}

// ---- 赤: 条件を 1 つずつ外す ----------------------------------------------------------------------------------------------

// 赤: いまのコード。COMMIT が書き込み禁止に当たると、取引は競合で失敗する (問題 59)
module m24d_red_today {
  import m24d_core(HOLD_COMMIT = true, VALIDATE_FIRST = true, WOUND_COMMIT = 0, KEEP_LOCKS = 1, OWN_ABORTED = true, NEW_ID = true,
                   WOUND_PREPARED = true, PLACES = 0, RESTARTS_N = 1, HAS_W = true).*
  run todayTest =
    initWith(P, Q).then(issue).then(write).then(issue).then(write).then(tick)
        .then(restart(P)).then(startDdl).then(see(P)).then(ack(P)).then(see(Q))
        .then(issue).then(startCommit).then(prep(Q)).then(prep(P)).then(decide).then(giveUp)
        .expect(pc == 4 and g.failWhy == Set(WHY_DDL) and not(g.failLost) and not(holderSurvives))
}
// 赤: COMMIT は、DDL を取り消させず、禁止が解けるのを待つ。DDL は Q で取引のロックを待つので、互いに期限まで待つ
module m24d_red_wait {
  import m24d_core(HOLD_COMMIT = true, VALIDATE_FIRST = true, WOUND_COMMIT = 2, KEEP_LOCKS = 1, OWN_ABORTED = true, NEW_ID = true,
                   WOUND_PREPARED = true, PLACES = 0, RESTARTS_N = 1, HAS_W = true).*
  run waitTest =
    initWith(P, Q).then(issue).then(write).then(issue).then(write).then(tick)
        .then(restart(P)).then(startDdl).then(see(P)).then(ack(P)).then(see(Q))
        .then(issue).then(startCommit).then(prep(Q)).then(prep(P)).then(decide).then(clear(Q))
        .expect(not(urgent))
        .then(tick)
        .expect(not(holderNotDelayed))
        .then(tick).then(expire)
        .expect(dres == BUSY and g.tC == 1 and not(asSqlite))
}
// 赤: 書き込み禁止に当たったシャードが、ロックを与えない。取り消しの後で、そのシャードは、やり直しの prepare をすぐに適用し、
// やり直した COMMIT が、同じシャードで、また当たる
module m24d_red_no_hold {
  import m24d_core(HOLD_COMMIT = false, VALIDATE_FIRST = true, WOUND_COMMIT = 1, KEEP_LOCKS = 1, OWN_ABORTED = true, NEW_ID = true,
                   WOUND_PREPARED = true, PLACES = 0, RESTARTS_N = 1, HAS_W = true).*
  run noHoldTest =
    initWith(P, Q).then(issue).then(write).then(issue).then(write).then(tick)
        .then(restart(P)).then(startDdl).then(see(P)).then(ack(P)).then(see(Q))
        .then(issue).then(startCommit).then(prep(Q)).then(prep(P)).then(decide).then(wound)
        .then(applyLag(P))
        .expect(cur.get(P) == FENCED)                                    // ロックがないので、やり直しの prepare を適用する
        .then(startCommit).then(prep(Q)).then(prep(P)).then(decide).then(wound)
        .expect(not(noReblock) and now == 1)
}
// 赤: prepare が行ロックを放す (いまの prepareSync)。Q の intent が中止で消えると、Q は DDL の prepare を適用する
module m24d_red_release {
  import m24d_core(HOLD_COMMIT = true, VALIDATE_FIRST = true, WOUND_COMMIT = 1, KEEP_LOCKS = 0, OWN_ABORTED = true, NEW_ID = true,
                   WOUND_PREPARED = true, PLACES = 0, RESTARTS_N = 1, HAS_W = true).*
  // 取り消しの前に、Q が prepare を適用して ok と答え、DDL が確定する。やり直した COMMIT は、古い計画として断られる
  run releaseTest =
    initWith(P, Q).then(issue).then(write).then(issue).then(write).then(tick)
        .then(restart(P)).then(startDdl).then(see(P)).then(ack(P)).then(see(Q))
        .then(issue).then(startCommit)
        .then(prep(Q))
        .expect(locks == Set())                                          // x2 のロックを放した
        .then(prep(P)).then(decide).then(clear(Q))
        .expect(canApplyPrep(Q))
        .then(applyPrep(Q)).then(ack(Q)).then(commitDdl)
        .then(retryCommit).then(applyEnd(P)).then(applyEnd(Q)).then(startCommit).then(prep(P)).then(prep(Q)).then(decide)
        .expect(pc == 4 and g.failWhy == Set(WHY_DDL) and not(g.failLost) and not(holderSurvives))
}
// 赤: やり直しの prepare が、自分の前の試みの、まだ消えていない intent を、別の取引の intent として競合にする
module m24d_red_own_intent {
  import m24d_core(HOLD_COMMIT = true, VALIDATE_FIRST = true, WOUND_COMMIT = 1, KEEP_LOCKS = 1, OWN_ABORTED = false, NEW_ID = true,
                   WOUND_PREPARED = true, PLACES = 0, RESTARTS_N = 1, HAS_W = true).*
  run ownIntentTest =
    initWith(P, Q).then(issue).then(write).then(issue).then(write).then(tick)
        .then(restart(P)).then(startDdl).then(see(P)).then(ack(P)).then(see(Q))
        .then(issue).then(startCommit).then(prep(Q)).then(prep(P)).then(decide).then(wound).then(applyLag(P))
        .then(startCommit).then(prep(P)).then(prep(Q)).then(decide)
        .expect(pc == 4 and g.failWhy == Set(WHY_OWN) and not(holderSurvives))
}
// 赤: やり直しが、同じ 2PC の ID を使う。anchor は、記録した中止を答える
module m24d_red_same_id {
  import m24d_core(HOLD_COMMIT = true, VALIDATE_FIRST = true, WOUND_COMMIT = 1, KEEP_LOCKS = 1, OWN_ABORTED = true, NEW_ID = false,
                   WOUND_PREPARED = true, PLACES = 0, RESTARTS_N = 1, HAS_W = true).*
  run sameIdTest =
    initWith(P, Q).then(issue).then(write).then(issue).then(write).then(tick)
        .then(restart(P)).then(startDdl).then(see(P)).then(ack(P)).then(see(Q))
        .then(issue).then(startCommit).then(prep(Q)).then(prep(P)).then(decide).then(wound)
        .then(startCommit)
        .expect(pc == 4 and g.failWhy == Set(WHY_ID) and not(holderSurvives))
}
// 赤: 書き込み禁止に当たったシャードが、検証せずにロックを与える。別の接続が書いた後の行のロックを、取引が持つ
module m24d_red_unvalidated {
  import m24d_core(HOLD_COMMIT = true, VALIDATE_FIRST = false, WOUND_COMMIT = 1, KEEP_LOCKS = 1, OWN_ABORTED = true, NEW_ID = true,
                   WOUND_PREPARED = true, PLACES = 0, RESTARTS_N = 1, HAS_W = true).*
  run unvalidatedTest =
    initWith(P, Q).then(issue).then(write).then(issue).then(write).then(tick)
        .then(restart(P)).then(otherWrite(X1))                           // x1 のロックが消えた後で、別の接続が x1 を書く
        .then(startDdl).then(see(P)).then(ack(P)).then(see(Q))
        .then(issue).then(startCommit).then(prep(P))
        .expect(ans.get(P) == A_FENCE and locks.contains(X1) and not(lockProtects))
}
