// -*- mode: Bluespec; -*-
// M23o: ロックを取って読んだ範囲 (since のある範囲) を、範囲の移動をまたいで、いまの持ち主へ移して続ける (不変条件 F の Worker の側。
// 未解決の問題 37 の続き)
//
// 2026-11-18 に書いた。実装より先に書いたモデルである。設計は docs/design-refresh-across-move.md の「不変条件 F の残り (2026-11-18)」に
// ある。
//
// 背景。シャードは、行ロックを行と一緒に運ぶ (M23e、M23n、0e03420)。それでも、取引は分割の後に続けられない。Worker が範囲表を取り替える
// とき (Txn.follow)、ロックを取って読んだ範囲が動いていれば、競合で断る (Txn.assertInPlace)。理由は、ロックが読んだシャードのメモリにだけ
// ある、だった。いまは、その前提がない (test/open/locked-read-commit-across-split.test.ts)。
//
// 決める規則 (Worker の側の 3 つと、新しい持ち主の側の 1 つ。赤は 1 つずつ外す)。
//   REFUSE     false が決めた形: 範囲表を取り替えるとき、ロックを取って読んだ範囲が動いていても断らない (assertInPlace の範囲の条件を
//              外す)。true の赤が、いまのコードである (溜めた書き込みの条件も、いまのコードのとおり断る。M23k の KEYS = 0)
//   AT_USE     true が決めた形: ロックを取って読んだ範囲と溜めた書き込みは、読んだか書いたシャードのものとして記録したまま、使うたびに
//              (確定、T を進める確かめ、DROP の前の確かめ)、その使いの範囲表で、いまの持ち主へ分け直す (rehomeSpans で、since のない範囲と
//              同じに扱う。M23k の KEYS = 1 と同じ)。
//              赤: false は、取り替えるとき (follow) にだけ分け直す。ROLLBACK TO が戻す書き込み (savepoint の写し) は分け直されない
//              (M23k の m23k_red_at_follow と同じ形。Txn.rollbackTo が戻すのは書き込みだけで、読んだ範囲は戻さない)
//   SINCE      0 が決めた形: 分け直しても since を変えない (M23k の KEEP_SINCE)。
//              赤: 1 は since を落とす (要求の範囲に since がなく、シャードは since ?? T で窓を決める)。2 は、分け直した時刻から確かめる
//   TARGETS    延長と unlock の宛先 (Txn.lockShards) は、ロックを取ったシャードを残す。親が転送する (M23e)。
//                0  決めた形。取り替えても宛先を変えない (新しい持ち主は、そこでロックを取る文を送ったときに足す)
//                1  これも安全: 取り替えるとき、新しい持ち主を足す
//                2  赤: 取り替えるとき、親を新しい持ち主で置き換える。pull の応答が飛んでいる間の延長は、via のない要求として新しい
//                   持ち主に届き、先に届いた転送として覚えられない (kernel.ts の forwardArrived は via のあるものだけを覚える)
//   CHECK      新しい持ち主が、分け直されたロックの範囲と書き込みを確かめること
//                1  決めた形: 窓 (since, いま] を確かめる。窓の下限が、受け持ち始めた時刻より前なら、その部分を前の持ち主に尋ねる
//                   (不変条件 D の窓を、T ではなく since から始める。kernel.ts の windowsOf と checkAsks は、もうそうしている)。
//                   運ばれたロックは、求めも信じもしない
//                0  赤: 自分の記録だけで確かめる (受け持ち始める前の部分を尋ねない)
//                2  赤: 運ばれたロックを、この取引の lease で持っていれば、受け持ち始める前の部分を尋ねない (ロックを信じる)
//                3  赤: 1 に加えて、運ばれたロックをこの取引の lease で持っていることを求め、なければ断る
//
// シャードの側は、M23e の 6 つの規則のとおりに固定した (運ぶ、lease をそのまま持つ、延長と unlock を転送する、先に届いた転送を覚える、
// 記録を保存する)。移動は 1 回 (P から C へ) で、1 刻みの中で終わる (M23e と同じ。刻みをまたぐ形は M23n の SLOW が扱う)。転送は、M23e と
// 同じく、手の中で済ませる。
//
// 場面。取引 t (悲観。BEGIN IMMEDIATE) は、行 x をロックを取って読み (readX。2 回まで。2 回目は読み直し)、読んだ値から x を書き (writeX。
// UPDATE x SET v = 読んだ値 + 1。溜めた書き込みは since を持つ)、別のシャード Q で働き (stmtY。M25 の延長)、SAVEPOINT と ROLLBACK TO を
// 1 回ずつ使い、COMMIT か ROLLBACK する。T は取引の最初の文の時刻で、取引の最初の文が stmtY なら、x を読む F より前になる。別の接続の W は
// x を書き、持ち主に取引のロックがあれば待つ。置き場所は 2 つで、U では x は P にあり続け、M では x の範囲が P から C へ動く。M の Worker は、
// x の文が NotOwner で断られたとき (reroute)、確定が断られたとき (adopt)、ほかの道 (T を進める確かめ。swapOther) で範囲表を取り替える。
// COMMIT の試みは、取引の範囲表のスナップショット 1 つで、参加者と、分け直す先を決める (M23f)。参加者が受け持っていなければ NotOwner で、
// 新しいスナップショットで試み全体を計画し直す。故障は P の再起動 1 回と、取引を放っておくこと (lease が切れる) である。
//
// 時刻: 刻みは lease のためだけにある。同じ刻みの中の、文と W の書き込みの前後は、記録ごとの印 (wAfter) で持つ (シャードの HLC は、
// 後の確定に、大きい時刻を与える)。
//
// invariant
//   serializable      x の値は、確定した書き込みの数と同じである (失われた更新がない)
//   noWriteBetween    確定した取引が最初に x をロックを取って読んでから COMMIT までの間に、ほかの接続は x を書いていない
//   lockProtects      持ち主に取引のロックがある間は、x は、そのロックを取った後に、ほかの接続に書かれていない
//   stmtKeeps、idleLoses、endReleases、movedNoWorse (M23e と同じ。再起動のある走りでも)
//   failsOnlyOnConflict  取引が失敗するのは、ほかの接続が、取引が最初に x を読んだ後に x を書いたときだけである
//   locksSame、outcomeSame (故障のない走りで。outcomeSame は、W の結果、取引の結果、読み直した値を比べる)
module m23o_core {
  const REFUSE: bool
  const AT_USE: bool
  const SINCE: int
  const TARGETS: int
  const CHECK: int
  // ---- 場面 ----
  const SAVEPOINT: bool
  const RESTARTS: int
  const R: int

  pure val P = 1
  pure val C = 2
  pure val U = 0
  pure val M = 1
  pure val COPIES = Set(0, 1)
  pure val TTL = 2
  pure val LW = 2
  pure val UMAX = 4
  val L = TTL + R
  val MAXT = UMAX + L
  pure val W_NONE = 0
  pure val W_WAIT = 1
  pure val W_OK = 2
  pure val W_BUSY = 3
  pure val T_NONE = 0
  pure val T_OK = 1
  pure val T_CONFLICT = 2
  pure val T_ROLLBACK = 3
  pure val T_MOVED = 4          // いまのコードの断り: rows this transaction read under a lock moved (assertInPlace)
  pure val T_NOLOCK = 5         // CHECK = 3 の断り: 新しい持ち主に、運ばれたロックがない
  pure val PD_NONE = 0
  pure val PD_RENEW = 1
  pure val PD_RELEASED = 2

  type Lock = { held: bool, seen: int, until: int }
  type Pend = { kind: int, ep: int, until: int }
  /**
   * ロックを取って読んだ範囲か、溜めた書き込み。at は、記録しているシャード (読んだか書いたシャード、分け直した後は持ち主。0 はない)。
   * wAfter は、窓の下限 (since) の後に、W が x を書いたこと。preArr は、窓の下限が、C が受け持ち始める前であること。
   */
  type Rd = { at: int, wAfter: bool, preArr: bool }
  type Copy = {
    // シャード (M23e と同じ)
    lockP: Lock, lockC: Lock, phase: int, payload: Lock, pend: Pend, record: bool,
    // 行 x と W
    xv: int, w: int, wAt: int, wAtC: bool,   // wAtC: W が C で書いた (受け取った後)
    // Worker
    cat: int,                   // 取引の範囲表の版 (0 は x が P、1 は C)
    spans: Set[Rd],             // ロックを取って読んだ範囲
    wb: Rd,                     // 溜めた x の書き込み。値は tv + 1
    spWb: Rd, spSt: int,        // savepoint の写し (書き込みだけ。0 まだ、1 取った、2 戻した)
    lockShards: Set[int],
    until: int, ep: int,        // 取引の lease (until = -1 は、まだ文がない)
    tv: int, r2: int,           // 最初に読んだ値、読み直した値 (-1 なし)
    tRes: int,
    // ghost
    wAfterT: bool,              // 取引の最初の文の後に、W が書いた
    wBetween: bool,             // 取引が最初に x を読んだ後、終わる前に、W が書いた
    wAfterLock: bool,           // 持ち主のいまのロックを取った後に、W が書いた (運ばれても変わらない)
    early: bool,
    rehomed: bool,              // 確定した試みに、C が受け持ち始める前から始まる窓の記録があった
    asked: bool,                // C が、前の持ち主に尋ねて、受け持ち始める前の W を見つけた
    lostLock: bool,             // 確定したとき、持ち主に取引のロックがなかった
    restored: bool,             // ROLLBACK TO が、手放したシャードの書き込みを戻した
    rbFlight: bool,             // pull の応答が飛んでいる間に、新しい範囲表を知った取引が ROLLBACK した
  }

  var now: int
  var pc: int                   // 取引: 0 前、1 開いている、2 終わった
  var reads: int
  var lastAct: int
  var wIssue: int
  var restarts: int
  var cp: int -> Copy

  pure val noLock: Lock = { held: false, seen: -1, until: -1 }
  pure val noPend: Pend = { kind: PD_NONE, ep: -1, until: -1 }
  pure val noRd: Rd = { at: 0, wAfter: false, preArr: false }
  pure val copy0: Copy = {
    lockP: noLock, lockC: noLock, phase: 0, payload: noLock, pend: noPend, record: false,
    xv: 0, w: W_NONE, wAt: -1, wAtC: false,
    cat: 0, spans: Set(), wb: noRd, spWb: noRd, spSt: 0, lockShards: Set(), until: -1, ep: 0,
    tv: -1, r2: -1, tRes: T_NONE,
    wAfterT: false, wBetween: false, wAfterLock: false, early: false, rehomed: false, asked: false, lostLock: false,
    restored: false, rbFlight: false,
  }

  pure def live(l: Lock, t: int): bool = l.held and l.until > t
  pure def owner(c: Copy): int = if (c.phase >= 3) C else P
  pure def ownerLock(c: Copy): Lock = if (c.phase >= 3) c.lockC else c.lockP
  pure def flying(c: Copy): bool = c.phase == 1 or c.phase == 2
  /** Meta の範囲表の版。fence (move-start) から、範囲表は x を C に渡す。 */
  pure def meta(c: Copy): int = if (c.phase >= 1) 1 else 0
  /** シャード s が、いま x を受け持つ (親は fence の後、断る。子は受け取った後)。 */
  pure def serves(c: Copy, s: int): bool = if (s == P) c.phase == 0 else c.phase >= 3
  pure def routeOf(v: int): int = if (v == 1) C else P
  pure def extend(l: Lock, e: int, u: int, t: int): Lock = if (live(l, t) and e > l.seen) { held: true, seen: e, until: u } else l
  pure def markW(r: Rd): Rd = if (r.at == 0) r else { ...r, wAfter: true }
  pure def markArr(r: Rd): Rd = if (r.at == 0) r else { ...r, preArr: true }

  /** W が書く。いまある記録の窓の下限は、どれも、この書き込みより前である。 */
  pure def wWrite(c: Copy, t: int): Copy = {
    ...c, xv: c.xv + 1, w: W_OK, wAt: t, wAtC: c.phase >= 3,
    spans: c.spans.map(markW), wb: markW(c.wb), spWb: markW(c.spWb),
    wAfterT: c.until >= 0, wBetween: c.tv >= 0 and c.tRes == T_NONE, wAfterLock: true,
  }
  pure def wake(c: Copy, t: int): Copy =
    if (c.w == W_WAIT and not(flying(c)) and not(live(ownerLock(c), t))) wWrite(c, t) else c

  // ---- シャードの延長と unlock (M23e の規則。転送は手の中で済ませる) ----
  // s へ直に届く延長 (via なし)。P は、ロックを運んだ記録があれば C へ転送する。飛んでいる間なら、C は先に届いた転送として覚える
  pure def renewAt(c: Copy, s: int, e: int, u: int, t: int): Copy =
    if (s == C) (if (c.phase >= 3) { ...c, lockC: extend(c.lockC, e, u, t) } else c)
    else {
      val c1 = { ...c, lockP: extend(c.lockP, e, u, t) }
      if (not(c1.record)) c1
      else if (c1.phase == 2) (if (c1.pend.kind != PD_RELEASED and e > c1.pend.ep) { ...c1, pend: { kind: PD_RENEW, ep: e, until: u } } else c1)
      else if (c1.phase >= 3) { ...c1, lockC: extend(c1.lockC, e, u, t) }
      else c1
    }
  pure def unlockAt(c: Copy, s: int): Copy =
    if (s == C) (if (c.phase >= 3) { ...c, lockC: noLock } else c)
    else {
      val c1 = { ...c, lockP: noLock }
      if (not(c1.record)) c1
      else if (c1.phase == 2) { ...c1, pend: { kind: PD_RELEASED, ep: -1, until: -1 } }
      else if (c1.phase >= 3) { ...c1, lockC: noLock }
      else c1
    }

  // ---- Worker ----
  pure def recShards(c: Copy): Set[int] = c.spans.map(r => r.at).union(if (c.wb.at != 0) Set(c.wb.at) else Set())
  /** unlockAll の宛先: 範囲を記録したシャードと、ロックを取ったシャード (Txn.unlockAll)。 */
  pure def unlockAll(c: Copy, t: int): Copy = wake(recShards(c).union(c.lockShards).fold(c, (a, s) => unlockAt(a, s)), t)
  /** 文ごとの延長 (M25 の beat)。lease の残りが TTL より短ければ (まだなければ) 延ばし、ロックを取ったシャードへ延長を送る。 */
  pure def beat(c: Copy, t: int): Copy =
    if (c.until >= 0 and c.until - t >= TTL) c
    else {
      val e = c.ep + 1
      val c1 = { ...c, until: t + L, ep: e }
      c1.lockShards.fold(c1, (a, s) => renewAt(a, s, e, t + L, t))
    }
  /** 記録を、版 v の範囲表の持ち主へ分け直す。SINCE が 0 でなければ、窓の下限を変える (1 は T、2 は分け直した時刻)。 */
  pure def homeRd(c: Copy, r: Rd, v: int): Rd =
    if (r.at == 0 or r.at == routeOf(v) or SINCE == 0) { ...r, at: if (r.at == 0) 0 else routeOf(v) }
    else if (SINCE == 1) { at: routeOf(v), wAfter: c.wAfterT, preArr: r.preArr }
    else { at: routeOf(v), wAfter: false, preArr: false }
  pure def homed(c: Copy, v: int): Copy = { ...c, spans: c.spans.map(r => homeRd(c, r, v)), wb: homeRd(c, c.wb, v) }
  /** いまのコードの assertInPlace: 溜めた書き込みか、ロックを取って読んだ範囲が、版 v の範囲表で、記録したシャードのものでない。 */
  pure def movedIn(c: Copy, v: int): bool = c.spans.exists(r => r.at != routeOf(v)) or (c.wb.at != 0 and c.wb.at != routeOf(v))
  /** 範囲表を、Meta の版に取り替える (Txn.follow)。REFUSE の断りは、呼び出し側が決める。 */
  pure def followed(c: Copy): Copy = {
    val v = meta(c)
    val c1 = if (AT_USE) c else homed(c, v)
    val ls = if (TARGETS == 1) c1.lockShards.union(Set(routeOf(v)))
             else if (TARGETS == 2 and c1.lockShards.contains(P)) c1.lockShards.exclude(Set(P)).union(Set(routeOf(v)))
             else c1.lockShards
    { ...c1, cat: v, lockShards: ls }
  }

  // x の文 (ロックを取って読むか、書く)。Worker の範囲表で宛先を決め、NotOwner なら取り替えて (いまのコードは断る)、計画し直す。宛先の
  // シャードは、取引の生きているロックがあればそのまま (文の要求の lease で延ばす)、なければ取る。最新の値を読み、範囲か書き込みを、答えた
  // シャードのものとして記録する
  pure def xStmtCopy(c0: Copy, t: int, write: bool): Copy = {
    val c = beat(c0, t)
    val refused = not(serves(c, routeOf(c.cat)))
    if (refused and REFUSE and movedIn(c, meta(c))) unlockAll({ ...c, tRes: T_MOVED }, t)
    else {
      val c1 = if (refused) followed(c) else c
      val d = routeOf(c1.cat)
      val cur = if (d == P) c1.lockP else c1.lockC
      val fresh = not(live(cur, t))
      val lk = if (fresh) { held: true, seen: c1.ep, until: c1.until } else extend(cur, c1.ep, c1.until, t)
      val c2 = if (d == P) { ...c1, lockP: lk } else { ...c1, lockC: lk }
      val c3 = { ...c2, lockShards: c2.lockShards.union(Set(d)), wAfterLock: if (fresh) false else c2.wAfterLock }
      val r = { at: d, wAfter: false, preArr: false }
      if (write) { ...c3, wb: if (c3.wb.at != 0) { ...c3.wb, at: d } else r }
      else { ...c3, spans: c3.spans.union(Set(r)), tv: if (c3.tv < 0) c3.xv else c3.tv, r2: if (c3.tv < 0) c3.r2 else c3.xv }
    }
  }

  /**
   * 記録 r の窓に、ほかの接続の書き込みがあると、確かめる持ち主が見つけるか (CHECK)。P の記録と、C が受け持ってから始まる窓は、自分の
   * 記録で足りる。C が、受け持ち始める前から始まる窓を確かめるときに、CHECK が効く。
   */
  pure def conflictAt(c: Copy, r: Rd, t: int): bool = {
    val own = r.wAfter and (r.at == P or c.wAtC)
    if (r.at == P or not(r.preArr)) r.wAfter
    else if (CHECK == 0) own
    else if (CHECK == 2 and live(c.lockC, t)) own
    else r.wAfter
  }
  // COMMIT の試み。取引の範囲表で分け直し (AT_USE)、参加者が受け持っていなければ NotOwner (呼び出し側が、新しい範囲表があれば取り替えて
  // やり直す。いまのコードは断る)。参加者は、窓を確かめ、確定すれば書き込みを適用してロックを放す。Worker は、unlockAll を送る。
  // 返す bool は、NotOwner で断られたこと
  pure def attempt(c0: Copy, t: int): (Copy, bool) = {
    val c = if (AT_USE) homed(c0, c0.cat) else c0
    val rs = c.spans.union(if (c.wb.at != 0) Set(c.wb) else Set())
    if (rs.exists(r => not(serves(c, r.at)))) (c, true)
    else {
      val across = rs.exists(r => r.at == C and r.preArr)
      val conflict = rs.exists(r => conflictAt(c, r, t))
      if (CHECK == 3 and across and not(live(c.lockC, t))) (unlockAll({ ...c, tRes: T_NOLOCK }, t), false)
      else if (conflict) (unlockAll({ ...c, tRes: T_CONFLICT, asked: c.asked or (across and not(c.wAtC)) }, t), false)
      else {
        val c1 = { ...c, tRes: T_OK, xv: if (c.wb.at != 0) c.tv + 1 else c.xv, rehomed: c.rehomed or across,
                   lostLock: c.lostLock or not(live(ownerLock(c), t)) }
        (unlockAll(if (owner(c1) == P) { ...c1, lockP: noLock } else { ...c1, lockC: noLock }, t), false)
      }
    }
  }
  pure def commitCopy(c: Copy, t: int): Copy = {
    val a1 = attempt(c, t)
    if (not(a1._2)) a1._1
    else if (meta(a1._1) > a1._1.cat and not(REFUSE and movedIn(a1._1, meta(a1._1)))) {
      val a2 = attempt(followed(a1._1), t)
      if (not(a2._2)) a2._1 else unlockAll({ ...a2._1, tRes: T_MOVED }, t)
    }
    else unlockAll({ ...a1._1, tRes: T_MOVED }, t)
  }

  pure def tickCopy(c: Copy, t: int, wDeadline: int, active: bool): Copy = {
    val ol = ownerLock(c)
    val c1 = {
      ...c,
      lockP: if (c.lockP.held and c.lockP.until <= t) noLock else c.lockP,
      lockC: if (c.lockC.held and c.lockC.until <= t) noLock else c.lockC,
      early: c.early or (active and ol.held and ol.until <= t),
    }
    val c2 = wake(c1, t)
    if (c2.w == W_WAIT and t >= wDeadline) { ...c2, w: W_BUSY, wAt: t } else c2
  }

  action init = all {
    now' = 0, pc' = 0, reads' = 0, lastAct' = -1, wIssue' = -1, restarts' = 0,
    cp' = COPIES.mapBy(_ => copy0),
  }
  def userTurn: bool = now <= UMAX and lastAct < now and pc < 2
  action keepUser = all { now' = now, pc' = pc, reads' = reads, lastAct' = lastAct, wIssue' = wIssue, restarts' = restarts }

  // ---- 利用者の手 (どちらの置き場所にも、同じ時刻に) ----
  // 一方の置き場所で取引が終わっていれば (いまのコードの断り)、その置き場所は手を受けない (利用者は ROLLBACK するだけである)
  pure def onOpen(c: Copy, f: Copy => Copy): Copy = if (c.tRes == T_NONE) f(c) else c
  action readX = all {
    userTurn, reads < 2, not(flying(cp.get(M))),
    pc' = 1, reads' = reads + 1, lastAct' = now,
    cp' = COPIES.mapBy(k => onOpen(cp.get(k), c => wake(xStmtCopy(c, now, false), now))),
    now' = now, wIssue' = wIssue, restarts' = restarts,
  }
  action writeX = all {
    userTurn, pc == 1, reads >= 1, cp.get(U).wb.at == 0, not(flying(cp.get(M))),
    lastAct' = now,
    cp' = COPIES.mapBy(k => onOpen(cp.get(k), c => wake(xStmtCopy(c, now, true), now))),
    now' = now, pc' = pc, reads' = reads, wIssue' = wIssue, restarts' = restarts,
  }
  action stmtY = all {
    userTurn,
    pc' = 1, lastAct' = now,
    cp' = COPIES.mapBy(k => onOpen(cp.get(k), c => beat(c, now))),
    now' = now, reads' = reads, wIssue' = wIssue, restarts' = restarts,
  }
  // SAVEPOINT と ROLLBACK TO も、文として lease を延ばす (Txn.touch)。写すのは、溜めた書き込みだけである (Txn.savepoint と rollbackTo)
  action savepoint = all {
    SAVEPOINT, userTurn, pc == 1, cp.get(U).spSt == 0,
    lastAct' = now,
    cp' = COPIES.mapBy(k => onOpen(cp.get(k), c => { ...beat(c, now), spWb: c.wb, spSt: 1 })),
    now' = now, pc' = pc, reads' = reads, wIssue' = wIssue, restarts' = restarts,
  }
  action rollbackTo = all {
    userTurn, pc == 1, cp.get(U).spSt == 1,
    lastAct' = now,
    cp' = COPIES.mapBy(k => onOpen(cp.get(k), c => {
      ...beat(c, now), wb: c.spWb, spSt: 2, restored: c.restored or (c.spWb.at != 0 and not(serves(c, c.spWb.at))),
    })),
    now' = now, pc' = pc, reads' = reads, wIssue' = wIssue, restarts' = restarts,
  }
  action commit = all {
    userTurn, pc == 1, reads >= 1, not(flying(cp.get(M))),
    pc' = 2, lastAct' = now,
    cp' = COPIES.mapBy(k => onOpen(cp.get(k), c => commitCopy(c, now))),
    now' = now, reads' = reads, wIssue' = wIssue, restarts' = restarts,
  }
  action rollback = all {
    userTurn, pc == 1,
    pc' = 2, lastAct' = now,
    cp' = COPIES.mapBy(k => onOpen(cp.get(k), c => unlockAll({ ...c, tRes: T_ROLLBACK, rbFlight: c.phase == 2 and c.cat == 1 }, now))),
    now' = now, reads' = reads, wIssue' = wIssue, restarts' = restarts,
  }
  action issueW = all {
    wIssue == -1, now <= UMAX, not(flying(cp.get(M))),
    wIssue' = now,
    cp' = COPIES.mapBy(k => { val c = cp.get(k) if (live(ownerLock(c), now)) { ...c, w: W_WAIT } else wWrite(c, now) }),
    now' = now, pc' = pc, reads' = reads, lastAct' = lastAct, restarts' = restarts,
  }
  action tick = all {
    now < MAXT, not(flying(cp.get(M))), cp.get(M).phase != 3,
    now' = now + 1,
    cp' = COPIES.mapBy(k => tickCopy(cp.get(k), now + 1, wIssue + LW, pc == 1 and now + 1 < lastAct + TTL)),
    pc' = pc, reads' = reads, lastAct' = lastAct, wIssue' = wIssue, restarts' = restarts,
  }

  // ---- 動く置き場所の Worker の手: ほかの道で範囲表を取り替える (T を進める確かめ。いまのコードは、動いていれば取り替えない) ----
  action swapOther = all {
    pc == 1, cp.get(M).tRes == T_NONE, cp.get(M).cat < meta(cp.get(M)), not(REFUSE and movedIn(cp.get(M), meta(cp.get(M)))),
    cp' = cp.setBy(M, c => followed(c)),
    keepUser,
  }

  // ---- 範囲の移動 (動く置き場所だけ。M23e と同じ) ----
  action fence = all { cp.get(M).phase == 0, cp' = cp.setBy(M, c => { ...c, phase: 1 }), keepUser }
  action pull = all {
    cp.get(M).phase == 1,
    val c = cp.get(M)
    val lv = live(c.lockP, now)
    cp' = cp.set(M, { ...c, phase: 2, payload: if (lv) c.lockP else noLock, record: c.record or lv }),
    keepUser,
  }
  action recv = all {
    cp.get(M).phase == 2,
    val c = cp.get(M)
    val released = c.pend.kind == PD_RELEASED
    val newer = c.pend.kind == PD_RENEW and c.pend.ep > c.payload.seen
    val got = if (newer) { held: true, seen: c.pend.ep, until: c.pend.until } else c.payload
    val lk = if (not(c.payload.held) or released) noLock else got
    cp' = cp.set(M, wake({ ...c, phase: 3, lockC: lk, pend: noPend, spans: c.spans.map(markArr), wb: markArr(c.wb),
                           spWb: markArr(c.spWb) }, now)),
    keepUser,
  }
  action ack = all { cp.get(M).phase == 3, cp' = cp.setBy(M, c => { ...c, phase: 4, lockP: noLock }), keepUser }

  // ---- 故障: P の再起動 ----
  action restartP = all {
    restarts < RESTARTS, now <= UMAX,
    restarts' = restarts + 1,
    cp' = COPIES.mapBy(k => wake({ ...cp.get(k), lockP: noLock }, now)),
    now' = now, pc' = pc, reads' = reads, lastAct' = lastAct, wIssue' = wIssue,
  }

  action step = any { readX, writeX, stmtY, savepoint, rollbackTo, commit, rollback, issueW, tick, swapOther, fence, pull, recv, ack, restartP }

  // ---- 不変条件 ----
  def faulted: bool = restarts > 0
  pure def wrote(c: Copy): int = (if (c.w == W_OK) 1 else 0) + (if (c.tRes == T_OK and c.wb.at != 0) 1 else 0)
  val serializable = COPIES.forall(k => cp.get(k).xv == wrote(cp.get(k)))
  val noWriteBetween = COPIES.forall(k => cp.get(k).tRes == T_OK implies not(cp.get(k).wBetween))
  val lockProtects = COPIES.forall(k => live(ownerLock(cp.get(k)), now) implies not(cp.get(k).wAfterLock))
  val stmtKeeps = COPIES.forall(k => not(cp.get(k).early))
  val idleLoses = COPIES.forall(k => (live(cp.get(k).lockP, now) or live(cp.get(k).lockC, now)) implies now < lastAct + L)
  val endReleases = pc != 2 or COPIES.forall(k => not(live(ownerLock(cp.get(k)), now)))
  val movedNoWorse = live(ownerLock(cp.get(U)), now) implies live(ownerLock(cp.get(M)), now)
  val failsOnlyOnConflict = COPIES.forall(k => {
    val c = cp.get(k)
    c.tRes != T_MOVED and c.tRes != T_NOLOCK and (c.tRes == T_CONFLICT implies c.wBetween)
  })
  val locksSame = faulted or live(ownerLock(cp.get(U)), now) == live(ownerLock(cp.get(M)), now)
  pure def outcome(c: Copy): (int, int, int, int) = (c.w, c.wAt, c.tRes, c.r2)
  val outcomeSame = faulted or flying(cp.get(M)) or outcome(cp.get(U)) == outcome(cp.get(M))
  val m23oSafe = and { serializable, noWriteBetween, lockProtects, stmtKeeps, idleLoses, endReleases, movedNoWorse,
                       failsOnlyOnConflict, locksSame, outcomeSame }

  // ---- witness (故障のない走りの、動く置き場所で) ----
  def mc: Copy = cp.get(M)
  // x を P でロックを取って読み、範囲が C へ動き、C で読み直して、確定する。W は、どちらの置き場所でも SQLITE_BUSY
  val witnessRehomedCommit = not(not(faulted) and mc.tRes == T_OK and mc.rehomed and mc.r2 >= 0 and COPIES.forall(k => cp.get(k).w == W_BUSY))
  // 取引が x を書き、溜めた書き込みが、範囲の移動の後に C へ分け直され、確定する
  val witnessWriteRehomed = not(not(faulted) and mc.tRes == T_OK and mc.wb.at == C and mc.wb.preArr)
  // lease が切れ、W が P で書き、範囲が動く。新しい持ち主は、前の持ち主に尋ねて W を見つけ、COMMIT が競合になる (動かない置き場所と同じ)
  val witnessAskFinds = not(not(faulted) and mc.asked and cp.get(U).tRes == T_CONFLICT)
  // lease が切れ、誰も書かずに範囲が動く。新しい持ち主にロックはないが、確定する (動かない置き場所と同じ)
  val witnessIdleCommits = not(not(faulted) and mc.tRes == T_OK and mc.rehomed and mc.lostLock and cp.get(U).tRes == T_OK)
  // ROLLBACK TO で、手放したシャードの書き込みに戻り、確定する
  val witnessRestored = not(not(faulted) and mc.restored and mc.tRes == T_OK)
  // pull の応答が飛んでいる間に、新しい範囲表を知った取引が ROLLBACK し、W は、どちらの置き場所でも書く
  val witnessFlightRollback = not(not(faulted) and mc.rbFlight and COPIES.forall(k => cp.get(k).w == W_OK))
}

// ---- 決めた規則 (緑) ----------------------------------------------------------------------------------------------------------

module m23o_green {
  import m23o_core(REFUSE = false, AT_USE = true, SINCE = 0, TARGETS = 0, CHECK = 1, SAVEPOINT = true, RESTARTS = 1, R = 1).*
  // 再現 (test/open/locked-read-commit-across-split.test.ts) の形。x を P で読み、範囲が C へ動き、W が C で待ち、取引は C で読み直して確定する
  run openTest =
    init.then(readX).then(fence).then(pull).then(recv).then(ack).then(tick).then(issueW)
        .expect(COPIES.forall(k => cp.get(k).w == W_WAIT))
        .then(readX)
        .expect(mc.cat == 1 and mc.spans.map(r => r.at) == Set(P, C) and mc.r2 == 0 and cp.get(U).r2 == 0)
        .then(tick).then(commit)
        .expect(COPIES.forall(k => cp.get(k).tRes == T_OK and cp.get(k).w == W_OK and cp.get(k).wAt == 2) and mc.rehomed and m23oSafe)
  // 放っておかれた取引の lease が切れ、W が P で書いた後に範囲が動く。C は、前の持ち主に尋ねて W を見つける
  run askTest =
    init.then(readX).then(tick).then(writeX).then(tick).then(tick).then(tick)
        .then(issueW).then(fence).then(pull).then(recv).then(ack)
        .then(commit)
        .expect(COPIES.forall(k => cp.get(k).tRes == T_CONFLICT) and mc.asked and m23oSafe)
}
module m23o_green_extend {
  import m23o_core(REFUSE = false, AT_USE = true, SINCE = 0, TARGETS = 1, CHECK = 1, SAVEPOINT = true, RESTARTS = 1, R = 1).*
}

// ---- 赤 ----------------------------------------------------------------------------------------------------------------------

// 赤: いまのコード。範囲表を取り替えるとき、ロックを取って読んだ範囲が動いていれば断る
module m23o_red_today {
  import m23o_core(REFUSE = true, AT_USE = true, SINCE = 0, TARGETS = 0, CHECK = 1, SAVEPOINT = false, RESTARTS = 0, R = 1).*
  run refusalTest =
    init.then(readX).then(fence).then(pull).then(recv).then(ack).then(tick).then(readX)
        .expect(mc.tRes == T_MOVED and cp.get(U).r2 == 0 and not(outcomeSame) and not(failsOnlyOnConflict))
}
// 赤: 新しい持ち主が、自分の記録だけで確かめる。lease が切れた後に P で書かれた行を見落とし、取引が上書きする
module m23o_red_own {
  import m23o_core(REFUSE = false, AT_USE = true, SINCE = 0, TARGETS = 0, CHECK = 0, SAVEPOINT = false, RESTARTS = 0, R = 1).*
  run lostTest =
    init.then(readX).then(tick).then(writeX).then(tick).then(tick).then(tick)
        .then(issueW).then(fence).then(pull).then(recv).then(ack)
        .then(commit)
        .expect(cp.get(U).tRes == T_CONFLICT and mc.tRes == T_OK and not(serializable))
}
// 赤: 運ばれたロックをこの取引の lease で持っていれば、受け持ち始める前の部分を尋ねない。lease が切れて W が書いた後、取引が読み直して
// ロックを取り直すと、取り直したロックが運ばれ、新しい持ち主は、最初の読みの後の W を見落とす
module m23o_red_trust_lock {
  import m23o_core(REFUSE = false, AT_USE = true, SINCE = 0, TARGETS = 0, CHECK = 2, SAVEPOINT = false, RESTARTS = 0, R = 1).*
  run retakeTest =
    init.then(readX).then(tick).then(writeX).then(tick).then(tick)
        .then(issueW).then(readX)
        .expect(COPIES.forall(k => cp.get(k).r2 == 1))
        .then(fence).then(pull).then(recv).then(ack)
        .then(tick).then(commit)
        .expect(cp.get(U).tRes == T_CONFLICT and mc.tRes == T_OK and not(serializable))
}
// 赤: 1 に加えて、運ばれたロックを求める。放っておかれて lease の切れた取引は、誰も書いていなくても、動いた置き場所でだけ断られる
module m23o_red_need_lock {
  import m23o_core(REFUSE = false, AT_USE = true, SINCE = 0, TARGETS = 0, CHECK = 3, SAVEPOINT = false, RESTARTS = 0, R = 1).*
  run idleTest =
    init.then(readX).then(tick).then(tick).then(tick).then(fence).then(pull).then(recv).then(ack).then(commit)
        .expect(cp.get(U).tRes == T_OK and mc.tRes == T_NOLOCK and not(outcomeSame))
}
// 赤: 分け直した範囲の since を落とす。シャードは窓を T から始め、取引がロックを取る前の、別の接続の書き込みを競合に数える
module m23o_red_since_t {
  import m23o_core(REFUSE = false, AT_USE = true, SINCE = 1, TARGETS = 0, CHECK = 1, SAVEPOINT = false, RESTARTS = 0, R = 1).*
  run falseConflictTest =
    init.then(stmtY).then(issueW).then(tick).then(readX).then(fence).then(pull).then(recv).then(ack).then(tick).then(commit)
        .expect(cp.get(U).tRes == T_OK and mc.tRes == T_CONFLICT and not(outcomeSame) and not(failsOnlyOnConflict))
}
// 赤: 分け直した範囲を、分け直した時刻から確かめる (M23k の m23k_red_since と同じ形)。lease が切れた後に P で書かれた行を見落とす
module m23o_red_since_now {
  import m23o_core(REFUSE = false, AT_USE = true, SINCE = 2, TARGETS = 0, CHECK = 1, SAVEPOINT = false, RESTARTS = 0, R = 1).*
  run lostTest =
    init.then(readX).then(tick).then(writeX).then(tick).then(tick).then(tick)
        .then(issueW).then(fence).then(pull).then(recv).then(ack)
        .then(commit)
        .expect(cp.get(U).tRes == T_CONFLICT and mc.tRes == T_OK and not(serializable))
}
// 赤: 取り替えるとき (follow) にだけ分け直す。savepoint の写しの書き込みは P のまま残り、ROLLBACK TO で戻すと、COMMIT が P に断られる
module m23o_red_at_follow {
  import m23o_core(REFUSE = false, AT_USE = false, SINCE = 0, TARGETS = 0, CHECK = 1, SAVEPOINT = true, RESTARTS = 0, R = 1).*
  run savepointTest =
    init.then(readX).then(tick).then(writeX).then(tick).then(savepoint).then(fence).then(pull).then(recv).then(ack).then(swapOther)
        .expect(mc.wb.at == C and mc.spWb.at == P)
        .then(tick).then(rollbackTo)
        .expect(mc.restored)
        .then(tick).then(commit)
        .expect(cp.get(U).tRes == T_OK and mc.tRes == T_MOVED and not(outcomeSame))
}
// 赤: 取り替えるとき、延長と unlock の宛先の親を、新しい持ち主で置き換える。pull の応答が飛んでいる間の延長が、どこにも当たらない
module m23o_red_replace_targets {
  import m23o_core(REFUSE = false, AT_USE = true, SINCE = 0, TARGETS = 2, CHECK = 1, SAVEPOINT = false, RESTARTS = 0, R = 1).*
  run renewLostTest =
    init.then(readX).then(tick).then(tick).then(fence).then(swapOther).then(pull).then(stmtY).then(recv).then(ack).then(tick)
        .expect(not(stmtKeeps) and live(cp.get(U).lockP, now) and not(live(mc.lockC, now)))
}
