// -*- mode: Bluespec; -*-
// M23n: 運んだ行ロックの、範囲が戻る移動と鎖の移動。転送の向き、戻ってきたロックの記録、ロックだけのグループ (未解決の問題 37 の続き)
//
// 2026-11-18 に書いた。M23e (m23e_lock_carry.qnt) を広げたモデルである。シャードの側の不変条件 F は、M23e の 6 つの規則で 0e03420 に
// 入った。そのとき実装は、M23e にない規則を 3 つ足した (docs/design-refresh-across-move.md の「不変条件 F の実装」)。規則 3 の「実装より
// 先に書いたモデル」の順を守れなかったので、入れた規則を、後からモデルに当てる。
//   BY_MOVE        転送として届いた延長と unlock は、届いた移動より後の移動の記録にだけ転送する (kernel.ts の forwardsOf の after)
//   DROP_RETURNED  ロックが前に運び出したシャードへ戻ってきたら、そのシャードは、前の移動の記録を消す (dropReturnedRecords)
//   LOCK_ONLY      行が表になく、生きている行ロックだけがあるグループも、列挙して運ぶ (listGroups。まだ確定していない INSERT と、ない行の
//                  ロック読み)
// M23e の移動は 1 回で、範囲は戻らず、鎖もなく、行は 1 つで、いつも表にある。どの規則も、M23e の赤にならない。ここでは、移動の並び
// (PLAN) を定数にし、範囲が戻る形 (P → C → P)、一部だけが戻る形、鎖 (P → C → D) を置く。取引は行を 2 つまでロックできる (行ごとの
// 記録と、運んだ先と移動ごとに 1 つの転送は、forwardsOf と同じ)。行 N は表にない行で、ロックだけがある。
//
// M23e から変えたこと。
//   - ロックはシャードごとに持つ (held: シャード -> 行の集合)。lease もシャードごとに 1 つで、取引の行ロックは全部それで切れる
//     (kernel.ts の leases と locks。M23e は行 1 つなので、ロック 1 つに lease を持たせた)。
//   - 転送は、非同期のメッセージにした (msgs)。M23e は、延長と unlock の転送を、利用者の手の中で済ませた。転送が終わらない形を見るには、
//     1 通ずつ届ける手が要る。Worker の延長と unlock も、メッセージとして送る (via なし)。利用者は、送ったものが全部届き、転送が全部
//     終わるまで待つ (Txn.beat と unlockAll は答えを待ち、シャードの leaseStep は転送の答えを待つ)。時刻も進まない (RPC は TTL より速い)。
//     移動の手と再起動は、その間にも入る。
//   - SLOW (1 つのインスタンスだけ): pull の応答が、刻みをまたいで飛ぶ。M23e は、移動が 1 刻みの中で終わるとした。
// M23e の 6 つの条件 (CARRY、KEEP_LEASE、FWD_RENEW、FWD_UNLOCK、EARLY、DURABLE) は、定数のまま残した (m23n_regress が、M23e の
// 移動 1 回の形を、この組み立てでもう一度確かめる)。M23e の core は、状態の形が違うので import できない (定数の module を import すると、
// その var と action も入る)。lease の規則 (延長は生きているロックを、新しい版でだけ延ばす。延長はロックを作らない) は、M23e と M25 の
// まま写した。
//
// 時刻と場面は M23e と同じである (刻み、TTL と W の待ちは 2 刻み、L = 3、利用者は時刻 4 まで)。取引 t (悲観) は、KEYS の行を 1 つの文で
// ロックし (書くか、ロックを取って読む)、別のシャード Q で何度でも働き、COMMIT か ROLLBACK する。別の接続の W は WKEY を書き、持ち主に
// 取引のロックがあれば待つ。置き場所は 2 つで、U では行が P にあり続け、M では PLAN の順に動く。故障は P の再起動 1 回である (M23e と
// 同じ。P は最初の持ち主で、範囲が戻る形では最後の持ち主でもある)。
//
// invariant (M23e の 8 つ。意味は M23e と同じで、行ごとに見る)
//   serializable、stmtKeeps、idleLoses、lockProtects、movedNoWorse、endReleases (再起動のある走りでも)
//   locksSame、outcomeSame (故障のない走りで。転送が飛んでいる間と、行が飛んでいる間は比べない)
// 足したもの
//   fwdBounded     転送の段の数は、移動の数を超えない (終わりの安全の形。段を数える ghost は、移動の数 + 1 で止める)
//   noHomeForward  取引の生きているロックを全部持つシャードに届いた延長と unlock は、転送されない (DROP_RETURNED が守る、狭い性質)
// temporal
//   fwdEnds        飛んでいる転送は、いつか全部届き、新しい転送を生まなくなる
//   leaseLive      M23e と同じ (ロックはいつか全部切れたままになり、待つ W は終わり、時刻は上限まで進む)
module m23n_core {
  // ---- M23e の 6 つの条件 ----
  const CARRY: int              // 1: 運ぶ。0 赤: 運ばない。2 赤: 運ばず、延長が届いたら、新しい持ち主がロックを与え直す
  const KEEP_LEASE: bool
  const FWD_RENEW: bool
  const FWD_UNLOCK: bool
  const EARLY: bool
  const DURABLE: bool
  // ---- 実装が足した 3 つ ----
  const BY_MOVE: bool
  const DROP_RETURNED: bool
  const LOCK_ONLY: bool
  // ---- 遅い pull ----
  const SLOW: bool              // pull の応答が、刻みをまたいで飛ぶ
  // 受け取る側が、先に届いた延長として覚えるもの (pull の応答が飛んでいる間の延長)
  //   0  いまの実装: どの延長も覚える (forwardArrived)。届いたロックの lease が切れていても、覚えた延長を当てる (installCarried)
  //   1  案 (退ける): 親が、メモリの写しを延ばせた延長だけ。転送が「写しが生きていた」を運ぶ。親が飛んでいる間に再起動すると、写しは
  //      消えるが、運んだロックは飛び続けるので、生きているロックの延長を落とす
  //   2  案: 親が、保存した記録の lease (__carried の until と lease_epoch) で、運んだロックが生きていたときの延長だけ。記録の lease は、
  //      生きている間に届いた延長でだけ延ばす (いまの noteRenewed は、生きているかを見ずに延ばす)
  const EARLY_GATE: int
  // ---- 場面 ----
  const PLAN: List[(int, int, Set[int])]   // 移動の並び (渡す側, 受け取る側, 動く行)。i 番目の移動の epoch は i + 1
  const KEYS: Set[int]          // 取引が最初の文でロックする行
  const WKEY: int               // W が書く行 (取引の書き込みと、確定の検証もこの行で数える)
  const PRESENT: Set[int]       // 最初から表にある行
  const TXN_WRITES: bool        // 取引の COMMIT が WKEY を書く (UPDATE か INSERT)。false はロックを取って読むだけ
  const RESTARTS: int
  const R: int

  pure val P = 1
  pure val C = 2
  pure val D = 3
  pure val SHARDS = Set(1, 2, 3)
  pure val X = 1                // 表にある行
  pure val Z = 2                // 表にある、もう 1 つの行
  pure val N = 3                // 表にない行 (ロックだけがある)
  pure val U = 0                // 行が P にあり続ける置き場所
  pure val M = 1                // 行が PLAN の順に動く置き場所
  pure val COPIES = Set(0, 1)
  pure val TTL = 2
  pure val LW = 2
  pure val UMAX = 4
  val L = TTL + R
  val MAXT = UMAX + L
  val NMOVES = PLAN.length()
  val HOPCAP = NMOVES + 1
  pure val W_NONE = 0
  pure val W_WAIT = 1
  pure val W_OK = 2
  pure val W_BUSY = 3
  pure val T_NONE = 0
  pure val T_OK = 1
  pure val T_CONFLICT = 2
  pure val T_ROLLBACK = 3

  type Lease = { seen: int, until: int }
  /** 延長か unlock。via は、転送として届くときの、記録の移動の epoch (Worker が送るものは -1)。live は、送ったシャードで、運んだロックが
   *  生きていたこと (EARLY_GATE が使う)。keys は、CARRY = 2 の与え直しが使う、記録の行。 */
  type Msg = { unlock: bool, dest: int, via: int, ep: int, until: int, hop: int, live: bool, keys: Set[int] }
  /** 受け取る側が覚えた、ロックより先に届いた転送 (いまの移動の分)。 */
  type Pend = { rel: bool, ep: int, until: int }
  /** シャード at が、移動 epoch で、行 key のロックを dest へ運んだ記録。 */
  type CarryRec = { at: int, epoch: int, dest: int, key: int }
  type Copy = {
    held: int -> Set[int],      // シャード -> 取引のロックがある行
    lease: int -> Lease,        // シャード -> 取引の lease (ロックがなければ noLease)
    own: int -> int,            // 行 -> 持ち主 (受け取ったときに変わる。飛んでいる間は渡す側)
    rows: Set[int],             // 表にある行
    mi: int,                    // いまの移動の番号 (NMOVES なら、移動は終わった)
    phase: int,                 // いまの移動の進み。0 前、1 fence の後、2 pull の後 (飛んでいる)、3 受け取った (ack で次の移動へ)
    pay: Set[int], payL: Lease, // pull が運ぶロックの行と lease
    recL: Lease,                // 渡す側が、いまの移動で運んだロックの記録に保存した lease (EARLY_GATE = 2 が使う)
    listed: Set[int],           // pull が列挙したグループの行 (ack で、渡す側の写しを消す)
    pend: Pend,
    rec: Set[CarryRec],
    msgs: Set[Msg],             // 飛んでいる延長と unlock
    until: int, ep: int,        // Worker: 取引の lease の終わりと版
    view: Set[int],             // Worker: ロックを取ったシャード (延長と unlock の宛先)
    xv: int, tv: int, w: int, wAt: int, tRes: int,
    early: bool,                // ghost: 開いている取引の、最後の文から TTL のうちに、持ち主のロックが期限で切れた
    homeFwd: bool,              // ghost: 取引の生きているロックを全部持つシャードが、届いた延長か unlock を転送した
    hop2: bool,                 // ghost: 2 段目以降の転送が、ロックを延ばすか放した
    cameBack: bool,             // ghost: 前に運び出したシャードへ、ロックが戻ってきた
    mutual: bool,               // ghost: 2 つのシャードが、互いへ運んだ記録を同時に持った
    revived: bool,              // ghost: 期限の過ぎた運ばれたロックを、先に届いた延長で生き返らせた
  }

  var now: int
  var pc: int                   // 取引: 0 ロックの前、1 開いている、2 終わった
  var lastAct: int
  var wIssue: int
  var restarts: int
  var cp: int -> Copy

  pure def max(a: int, b: int): int = if (a > b) a else b
  pure def min(a: int, b: int): int = if (a < b) a else b
  pure val noLease: Lease = { seen: -1, until: -1 }
  pure val noPend: Pend = { rel: false, ep: -1, until: -1 }
  pure val emptyHeld: int -> Set[int] = SHARDS.mapBy(_ => Set())
  pure val noLeases: int -> Lease = SHARDS.mapBy(_ => noLease)
  val copy0: Copy = {
    held: emptyHeld, lease: noLeases, own: Set(X, Z, N).mapBy(_ => P), rows: PRESENT,
    mi: 0, phase: 0, pay: Set(), payL: noLease, recL: noLease, listed: Set(), pend: noPend, rec: Set(), msgs: Set(),
    until: -1, ep: 0, view: Set(), xv: 0, tv: 0, w: W_NONE, wAt: -1, tRes: T_NONE,
    early: false, homeFwd: false, hop2: false, cameBack: false, mutual: false, revived: false,
  }

  // ---- 読み出し ----
  pure def liveAt(c: Copy, s: int, k: int, t: int): bool = c.held.get(s).contains(k) and c.lease.get(s).until > t
  pure def anyLiveAt(c: Copy, s: int, t: int): bool = c.held.get(s) != Set() and c.lease.get(s).until > t
  /** 行 k の持ち主にある、取引のロック (飛んでいる間は、渡す側の写し)。 */
  pure def ownerLive(c: Copy, k: int, t: int): bool = liveAt(c, c.own.get(k), k, t)
  def mv(c: Copy): (int, int, Set[int]) = if (c.mi < NMOVES) PLAN[c.mi] else (0, 0, Set())
  def flying(c: Copy): bool = c.mi < NMOVES and (c.phase == 1 or c.phase == 2)
  def flyingKey(c: Copy, k: int): bool = flying(c) and mv(c)._3.contains(k)
  /** 移動 via を、シャード s が受け取り中である (fence から受け取るまで。kernel.ts の incoming)。 */
  def receivingVia(c: Copy, s: int, via: int): bool = c.mi < NMOVES and (c.phase == 1 or c.phase == 2) and mv(c)._2 == s and via == c.mi + 1
  /** ロックのないシャードの lease を忘れる (シャードは、取引のロックと一緒に lease を持つ)。 */
  pure def norm(c: Copy): Copy = { ...c, lease: SHARDS.mapBy(s => if (c.held.get(s) == Set()) noLease else c.lease.get(s)) }

  /** 持ち主にロックがなくなったら、待っている W が書く。行が飛んでいる間は書けない。 */
  def wake(c: Copy, t: int): Copy =
    if (c.w == W_WAIT and not(flyingKey(c, WKEY)) and not(ownerLive(c, WKEY, t)))
      { ...c, xv: c.xv + 1, rows: c.rows.union(Set(WKEY)), w: W_OK, wAt: t }
    else c

  // ---- シャードの手 ----
  /** M25 の規則: 延長は、生きているロックの lease を、新しい版でだけ延ばす。 */
  pure def extendAt(c: Copy, s: int, e: int, u: int, t: int): Copy =
    if (anyLiveAt(c, s, t) and e > c.lease.get(s).seen) { ...c, lease: c.lease.set(s, { seen: e, until: u }) } else c
  pure def releaseAt(c: Copy, s: int): Copy = { ...c, held: c.held.set(s, Set()), lease: c.lease.set(s, noLease) }
  /** CARRY = 2 (赤): 転送された延長が届いたシャードが、記録の行を受け持っていてロックがなければ、与え直す (relockOnRenew)。 */
  def regrantAt(c: Copy, s: int, ks: Set[int], e: int, u: int, t: int): Copy = {
    val g = ks.filter(k => c.own.get(k) == s and not(flyingKey(c, k)) and not(liveAt(c, s, k, t)))
    if (CARRY != 2 or g == Set()) c
    else {
      val keep = anyLiveAt(c, s, t)
      { ...c, held: c.held.set(s, (if (keep) c.held.get(s) else Set()).union(g)),
              lease: c.lease.set(s, if (keep and c.lease.get(s).seen >= e) c.lease.get(s) else { seen: e, until: u }) }
    }
  }

  /**
   * 延長か unlock の m が、シャード m.dest に届く (kernel.ts の leaseStep)。
   *   1. 自分のロックに当てる。
   *   2. 転送として届いたもので、その移動を受け取り中なら、先に届いた転送として覚える (EARLY)。
   *   3. その取引のロックを運んだ記録があれば、運んだ先と移動ごとに 1 つ転送する。BY_MOVE なら、届いた移動より後の移動の記録だけである。
   *      unlock は、転送した記録を消す。
   */
  def deliverAt(c: Copy, m: Msg, t: int): Copy = {
    val s = m.dest
    val wasLive = anyLiveAt(c, s, t)
    // s が、取引の、持ち主のロックを全部持つ (ほかのシャードに持ち主のロックがなく、行も飛んでいない)。ack の前の渡した側の写しは数えない
    pure def ownsLive(o: int): bool = KEYS.exists(k => c.own.get(k) == o and liveAt(c, o, k, t))
    val home = ownsLive(s) and not(flying(c)) and SHARDS.forall(o => o == s or not(ownsLive(o)))
    // s が、いまの移動の渡す側で、ロックを運んだ後 (応答が飛んでいる) か。その記録の lease が生きているか (EARLY_GATE = 2)
    val parentNow = c.mi < NMOVES and c.phase == 2 and mv(c)._1 == s and c.recL.until >= 0
    val recLive = parentNow and c.recL.until > t
    val live = if (EARLY_GATE == 2) recLive else wasLive
    val c0 = if (EARLY_GATE == 2 and not(m.unlock) and recLive and m.ep > c.recL.seen) { ...c, recL: { seen: m.ep, until: m.until } } else c
    val c1 = if (m.unlock) releaseAt(c0, s)
             else regrantAt(extendAt(c0, s, m.ep, m.until, t), s, m.keys, m.ep, m.until, t)
    val memo = EARLY and m.via >= 0 and receivingVia(c1, s, m.via) and (m.unlock or EARLY_GATE == 0 or m.live)
    val p = c1.pend
    val c2 = if (not(memo)) c1
             else if (m.unlock) { ...c1, pend: { rel: true, ep: -1, until: -1 } }
             else if (not(p.rel) and m.ep > p.ep) { ...c1, pend: { rel: false, ep: m.ep, until: m.until } }
             else c1
    val on = if (m.unlock) FWD_UNLOCK else FWD_RENEW
    val outs = if (not(on)) Set() else c2.rec.filter(r => r.at == s and r.dest != s and (not(BY_MOVE) or r.epoch > m.via))
    val targets = outs.map(r => (r.dest, r.epoch))
    val sent = targets.map(de => {
      unlock: m.unlock, dest: de._1, via: de._2, ep: m.ep, until: m.until, hop: min(m.hop + 1, HOPCAP), live: live,
      keys: if (CARRY == 2) outs.filter(r => r.dest == de._1 and r.epoch == de._2).map(r => r.key) else Set(),
    })
    val applied = if (m.unlock) wasLive else (wasLive and m.ep > c.lease.get(s).seen)
    norm(wake({
      ...c2,
      rec: if (m.unlock) c2.rec.exclude(outs) else c2.rec,
      msgs: c2.msgs.exclude(Set(m)).union(sent),
      homeFwd: c2.homeFwd or (home and sent != Set()),
      hop2: c2.hop2 or (m.hop >= 2 and applied),
    }, t))
  }
  /** U では、行は動かず、記録もないので、送ったものはその場で届き、転送を生まない。M では、飛ばす。 */
  def post(k: int, c: Copy, ms: Set[Msg], t: int): Copy =
    if (k == U) ms.fold(c, (a, m) => deliverAt({ ...a, msgs: a.msgs.union(Set(m)) }, m, t)) else { ...c, msgs: c.msgs.union(ms) }

  // ---- Worker の手 ----
  def renewMsgs(c: Copy, e: int, u: int): Set[Msg] =
    c.view.map(s => { unlock: false, dest: s, via: -1, ep: e, until: u, hop: 0, live: false, keys: Set() })
  def unlockMsgs(c: Copy): Set[Msg] =
    c.view.map(s => { unlock: true, dest: s, via: -1, ep: -1, until: -1, hop: 0, live: false, keys: Set() })

  // 取引の最初の文。KEYS の行を、いまの持ち主でロックする。lease は now + L、版は 1
  def stmtXCopy(c: Copy, t: int): Copy = {
    val sh = KEYS.map(k => c.own.get(k))
    norm({
      ...c, until: t + L, ep: 1, view: sh, tv: c.xv,
      held: SHARDS.mapBy(s => c.held.get(s).union(KEYS.filter(k => c.own.get(k) == s))),
      lease: SHARDS.mapBy(s => if (sh.contains(s)) { seen: 1, until: t + L } else c.lease.get(s)),
    })
  }
  // 別のシャード Q で働く文。lease の残りが TTL より短ければ延ばし、ロックを取ったシャードへ延長を送る (M25)
  def stmtYCopy(k: int, c: Copy, t: int): Copy =
    if (c.until - t < TTL) post(k, { ...c, until: t + L, ep: c.ep + 1 }, renewMsgs(c, c.ep + 1, t + L), t) else c
  // COMMIT。WKEY を検証する。確定すれば、参加者 (いまの持ち主) が書き込みを適用してロックを放し、Worker は、ロックを取ったシャードへ
  // unlock を送る (unlockAll)。競合なら unlock だけを送る
  def commitCopy(k: int, c: Copy, t: int): Copy =
    if (c.xv == c.tv) {
      val parts = KEYS.map(r => c.own.get(r))
      val c1 = norm({
        ...c, tRes: T_OK,
        xv: if (TXN_WRITES) c.tv + 1 else c.xv,
        rows: if (TXN_WRITES) c.rows.union(Set(WKEY)) else c.rows,
        held: SHARDS.mapBy(s => if (parts.contains(s)) Set() else c.held.get(s)),
      })
      wake(post(k, c1, unlockMsgs(c1), t), t)
    } else wake(post(k, { ...c, tRes: T_CONFLICT }, unlockMsgs(c), t), t)
  def rollbackCopy(k: int, c: Copy, t: int): Copy = wake(post(k, { ...c, tRes: T_ROLLBACK }, unlockMsgs(c), t), t)
  def issueWCopy(c: Copy, t: int): Copy =
    if (ownerLive(c, WKEY, t)) { ...c, w: W_WAIT } else { ...c, xv: c.xv + 1, rows: c.rows.union(Set(WKEY)), w: W_OK, wAt: t }
  // 時刻が t になる。期限の来た lease のロックが切れ、待っている W は、空けば書き、期限が来れば SQLITE_BUSY になる
  def tickCopy(c: Copy, t: int, wDeadline: int, active: bool): Copy = {
    val dead = SHARDS.filter(s => c.held.get(s) != Set() and c.lease.get(s).until <= t)
    // この刻みで切れた持ち主のロック (前の時刻には生きていた)。期限の過ぎた運ばれたロックは、入れたときから生きていない
    val expired = KEYS.exists(k => dead.contains(c.own.get(k)) and c.held.get(c.own.get(k)).contains(k) and c.lease.get(c.own.get(k)).until > t - 1)
    val c1 = norm({ ...c, held: SHARDS.mapBy(s => if (dead.contains(s)) Set() else c.held.get(s)), early: c.early or (active and expired) })
    val c2 = wake(c1, t)
    if (c2.w == W_WAIT and t >= wDeadline) { ...c2, w: W_BUSY, wAt: t } else c2
  }

  action init = all {
    now' = 0, pc' = 0, lastAct' = -1, wIssue' = -1, restarts' = 0,
    cp' = COPIES.mapBy(_ => copy0),
  }
  // 利用者は、送ったものの答え (転送を含む) を待ってから、次の手を出す
  def userTurn: bool = now <= UMAX and lastAct < now and cp.get(M).msgs == Set()
  action keepUser = all { now' = now, pc' = pc, lastAct' = lastAct, wIssue' = wIssue, restarts' = restarts }

  // ---- 利用者の手 (どちらの置き場所にも、同じ時刻に) ----
  action stmtX = all {
    pc == 0, userTurn, KEYS.forall(k => not(flyingKey(cp.get(M), k))),
    pc' = 1, lastAct' = now,
    cp' = COPIES.mapBy(k => stmtXCopy(cp.get(k), now)),
    now' = now, wIssue' = wIssue, restarts' = restarts,
  }
  action stmtY = all {
    pc == 1, userTurn,
    lastAct' = now,
    cp' = COPIES.mapBy(k => stmtYCopy(k, cp.get(k), now)),
    now' = now, pc' = pc, wIssue' = wIssue, restarts' = restarts,
  }
  action commit = all {
    pc == 1, userTurn, KEYS.forall(k => not(flyingKey(cp.get(M), k))),
    pc' = 2, lastAct' = now,
    cp' = COPIES.mapBy(k => commitCopy(k, cp.get(k), now)),
    now' = now, wIssue' = wIssue, restarts' = restarts,
  }
  action rollback = all {
    pc == 1, userTurn,
    pc' = 2, lastAct' = now,
    cp' = COPIES.mapBy(k => rollbackCopy(k, cp.get(k), now)),
    now' = now, wIssue' = wIssue, restarts' = restarts,
  }
  action issueW = all {
    wIssue == -1, now <= UMAX, not(flyingKey(cp.get(M), WKEY)),
    wIssue' = now,
    cp' = COPIES.mapBy(k => issueWCopy(cp.get(k), now)),
    now' = now, pc' = pc, lastAct' = lastAct, restarts' = restarts,
  }
  // 時刻を進める。転送が飛んでいる間は進まない。移動は 1 刻みの中で終わる (SLOW なら、fence と pull の後は、刻みをまたぐ)
  action tick = all {
    now < MAXT, cp.get(M).msgs == Set(),
    cp.get(M).phase == 0 or (SLOW and flying(cp.get(M))),
    now' = now + 1,
    cp' = COPIES.mapBy(k => tickCopy(cp.get(k), now + 1, wIssue + LW, pc == 1 and now + 1 < lastAct + TTL)),
    pc' = pc, lastAct' = lastAct, wIssue' = wIssue, restarts' = restarts,
  }

  // ---- 範囲の移動 (動く置き場所だけ) ----
  action fence = all {
    cp.get(M).mi < NMOVES, cp.get(M).phase == 0,
    cp' = cp.setBy(M, c => { ...c, phase: 1 }),
    keepUser,
  }
  // pull。行のあるグループと (LOCK_ONLY なら) 生きているロックのあるグループを列挙し、生きているロックを運び (CARRY)、運んだ先を記録する
  action pull = all {
    cp.get(M).mi < NMOVES, cp.get(M).phase == 1,
    val c = cp.get(M)
    val f = mv(c)._1
    val listed = mv(c)._3.filter(k => c.rows.contains(k) or (LOCK_ONLY and liveAt(c, f, k, now)))
    val lv = listed.filter(k => liveAt(c, f, k, now))
    val recs = if (CARRY == 0) Set() else lv.map(k => { at: f, epoch: c.mi + 1, dest: mv(c)._2, key: k })
    val rec2 = c.rec.union(recs)
    val mutual = rec2.exists(a => rec2.exists(b => a.at == b.dest and a.dest == b.at))
    cp' = cp.set(M, { ...c, phase: 2, pay: if (CARRY == 1) lv else Set(), payL: c.lease.get(f), listed: listed, rec: rec2,
                      recL: if (recs != Set()) c.lease.get(f) else noLease, mutual: c.mutual or mutual }),
    keepUser,
  }
  // 受け取る。運ばれたロックを、運ばれた lease で入れる (KEEP_LEASE)。この取引の生きている lease がもうあれば、版の新しいほう。先に届いた
  // 転送を当てる (unlock なら入れない。延長なら、版が新しければその期限)。DROP_RETURNED なら、前にここから運び出した記録を消す
  action recv = all {
    cp.get(M).mi < NMOVES, cp.get(M).phase == 2,
    val c = cp.get(M)
    val d = mv(c)._2
    val got = if (c.pend.rel) Set() else c.pay
    val mine = anyLiveAt(c, d, now)
    val fromPay = not(mine and c.lease.get(d).seen >= c.payL.seen)
    val base = if (not(fromPay)) c.lease.get(d) else if (KEEP_LEASE) c.payL else { seen: c.payL.seen, until: now + L }
    val lz = if (c.pend.ep > base.seen) { seen: c.pend.ep, until: c.pend.until } else base
    val back = c.rec.filter(r => r.at == d and c.pay.contains(r.key) and r.epoch < c.mi + 1)
    val c1 = if (got == Set()) c
             else { ...c, held: c.held.set(d, (if (mine) c.held.get(d) else Set()).union(got)), lease: c.lease.set(d, lz) }
    cp' = cp.set(M, norm(wake({
      ...c1, phase: 3, pend: noPend,
      own: c1.own.keys().mapBy(k => if (mv(c)._3.contains(k)) d else c1.own.get(k)),
      rec: if (DROP_RETURNED) c1.rec.exclude(back) else c1.rec,
      cameBack: c1.cameBack or (back != Set() and got != Set()),
      revived: c1.revived or (got != Set() and base.until <= now and lz.until > now),
    }, now))),
    keepUser,
  }
  // ack。渡す側は、列挙したグループの、ロックの写しを消す
  action ack = all {
    cp.get(M).mi < NMOVES, cp.get(M).phase == 3,
    val c = cp.get(M)
    val f = mv(c)._1
    cp' = cp.set(M, norm(wake({ ...c, held: c.held.set(f, c.held.get(f).exclude(c.listed)), mi: c.mi + 1, phase: 0, pay: Set(),
                                     payL: noLease, recL: noLease, listed: Set() }, now))),
    keepUser,
  }
  // 延長か unlock が 1 つ届く
  action deliver = all {
    cp.get(M).msgs != Set(),
    nondet m = cp.get(M).msgs.oneOf()
    cp' = cp.set(M, deliverAt(cp.get(M), m, now)),
    keepUser,
  }

  // ---- 故障: P の再起動。メモリのロックと、保存していない記録が消える。P が受け取り中なら、先に届いた転送も消え、pull をやり直す ----
  def restartCopy(c: Copy, t: int): Copy = {
    val recv2 = c.mi < NMOVES and mv(c)._2 == P and c.phase == 2
    norm(wake({
      ...c, held: c.held.set(P, Set()),
      rec: if (DURABLE) c.rec else c.rec.filter(r => r.at != P),
      recL: if (DURABLE or not(c.mi < NMOVES and mv(c)._1 == P)) c.recL else noLease,
      phase: if (recv2) 1 else c.phase,
      pend: if (c.mi < NMOVES and mv(c)._2 == P) noPend else c.pend,
      pay: if (recv2) Set() else c.pay,
    }, t))
  }
  action restartP = all {
    restarts < RESTARTS, now <= UMAX,
    restarts' = restarts + 1,
    cp' = COPIES.mapBy(k => restartCopy(cp.get(k), now)),
    now' = now, pc' = pc, lastAct' = lastAct, wIssue' = wIssue,
  }

  action step = any { stmtX, stmtY, commit, rollback, issueW, tick, fence, pull, recv, ack, deliver, restartP }

  // ---- 不変条件 ----
  def faulted: bool = restarts > 0
  def pending: bool = cp.get(M).msgs != Set()
  pure def wrote(c: Copy): int = (if (c.w == W_OK) 1 else 0) + (if (c.tRes == T_OK and TXN_WRITES) 1 else 0)
  val serializable = COPIES.forall(k => cp.get(k).xv == wrote(cp.get(k)))
  val stmtKeeps = COPIES.forall(k => not(cp.get(k).early))
  val idleLoses = COPIES.forall(k => SHARDS.forall(s => anyLiveAt(cp.get(k), s, now) implies now < lastAct + L))
  val lockProtects = COPIES.forall(k => ownerLive(cp.get(k), WKEY, now) implies cp.get(k).xv == cp.get(k).tv)
  val locksSame = faulted or pending or KEYS.forall(k => ownerLive(cp.get(U), k, now) == ownerLive(cp.get(M), k, now))
  pure def outcome(c: Copy): (int, int, int) = (c.w, c.wAt, c.tRes)
  // 行が飛んでいる間と、転送が飛んでいる間は比べない (その間、動く置き場所の W は書けず、届いたときに、同じ時刻で追いつく)
  val outcomeSame = faulted or pending or flying(cp.get(M)) or outcome(cp.get(U)) == outcome(cp.get(M))
  val movedNoWorse = KEYS.forall(k => ownerLive(cp.get(U), k, now) implies ownerLive(cp.get(M), k, now))
  // 終わった取引の、持ち主のロックがない。M23e は、どのシャードのロックも見た。ここでは、受け取った後、ack の前の、渡した側の写しを
  // 数えない。範囲が戻る形では、ROLLBACK の unlock が、ロックの戻ってきた P に届いた後、P は前の記録を消しているので、渡した側 C の写しへ
  // 転送しない。写しは ack で消え、その間も、C は範囲を断るので、誰も待たせない (再生の pull も、もうない)
  val endReleases = pc != 2 or pending or COPIES.forall(k => KEYS.forall(r => not(ownerLive(cp.get(k), r, now))))
  val fwdBounded = cp.get(M).msgs.forall(m => m.hop <= NMOVES)
  val noHomeForward = not(cp.get(M).homeFwd)
  val m23nSafe = and { serializable, stmtKeeps, idleLoses, lockProtects, locksSame, outcomeSame, movedNoWorse, endReleases, fwdBounded }
  // SLOW のインスタンスで確かめるもの。行が刻みをまたいで飛ぶと、動く置き場所の W は、飛んでいる間、書けずに待つ (結果の時刻が
  // 違い、待ちの期限を過ぎることもある)。outcomeSame は比べない
  val m23nSlowSafe = and { serializable, stmtKeeps, idleLoses, lockProtects, locksSame, movedNoWorse, endReleases, fwdBounded }
  // いまの実装の、生き返らせる形 (m23n_slow_today) が守るもの: 置き場所をまたぐ locksSame のほかは、全部
  val m23nSlowWeak = and { serializable, stmtKeeps, idleLoses, lockProtects, movedNoWorse, endReleases, fwdBounded }

  // ---- witness (故障のない走りで) ----
  def both(p: Copy => bool): bool = COPIES.forall(k => p(cp.get(k)))
  // 範囲が戻り、戻ってきたロックの前の記録を消す。W はどちらの置き場所でも SQLITE_BUSY になり、取引が確定する
  val witnessReturnBusy = not(not(faulted) and cp.get(M).cameBack and cp.get(M).mi == NMOVES and both(c => c.w == W_BUSY and c.tRes == T_OK))
  // 2 段目の転送が、鎖の先のロックを延ばし、W はどちらの置き場所でも SQLITE_BUSY になり、取引が確定する
  val witnessChainBusy = not(not(faulted) and cp.get(M).hop2 and both(c => c.w == W_BUSY and c.tRes == T_OK))
  // 2 つのシャードが互いへ運んだ記録を持ち (正しい移動の並びで起きる)、延長の転送が 2 段で止まり、取引が確定する
  val witnessMutual = not(not(faulted) and cp.get(M).mutual and cp.get(M).hop2 and both(c => c.tRes == T_OK))
  // 表にない行のロックが運ばれ、W はどちらの置き場所でも、取引が終わるまで待つ (SQLITE_BUSY か、取引の後で書く)
  val witnessLockOnly = not(not(faulted) and not(PRESENT.contains(WKEY)) and cp.get(M).mi == NMOVES
                            and both(c => (c.w == W_BUSY or (c.w == W_OK and c.wAt > wIssue)) and c.tRes == T_OK))
  // SLOW: pull の応答が飛んでいる間に、運んだ lease の期限が過ぎ、届いたロックに、先に届いた延長を当てる。EARLY_GATE = 2 では、延長は
  // 親の記録の lease が生きている間に届いたもので、ロックは、動かない置き場所と同じく生きていて、取引が確定する
  val witnessLateLease = not(not(faulted) and cp.get(M).revived and cp.get(M).mi == NMOVES and both(c => c.tRes == T_OK))

  // ---- 活性 ----
  val vars = (now, pc, lastAct, wIssue, restarts, cp)
  temporal fairness = and { weakFair(tick, vars), weakFair(pull, vars), weakFair(recv, vars), weakFair(ack, vars), weakFair(deliver, vars) }
  def noLocks: bool = COPIES.forall(k => SHARDS.forall(s => cp.get(k).held.get(s) == Set()))
  // 飛んでいる転送は、いつか全部届き、新しい転送を生まなくなる
  temporal fwdEnds = fairness implies always(pending implies eventually(not(pending)))
  temporal leaseLive = fairness implies and {
    eventually(always(noLocks)),
    always(COPIES.exists(k => cp.get(k).w == W_WAIT) implies eventually(COPIES.forall(k => cp.get(k).w != W_WAIT))),
    eventually(now == MAXT),
  }
}

// ---- 規則 (緑) ----------------------------------------------------------------------------------------------------------

// 範囲が前の持ち主へ戻る (P → C → P)。P の再起動 1 回
module m23n_green_return {
  import m23n_core(CARRY = 1, KEEP_LEASE = true, FWD_RENEW = true, FWD_UNLOCK = true, EARLY = true, DURABLE = true,
                   BY_MOVE = true, DROP_RETURNED = true, LOCK_ONLY = true, SLOW = false, EARLY_GATE = 0,
                   PLAN = [(1, 2, Set(1)), (2, 1, Set(1))], KEYS = Set(1), WKEY = 1, PRESENT = Set(1, 2), TXN_WRITES = true,
                   RESTARTS = 1, R = 1).*
  // x が C へ動いて戻る。戻ったとき、P は前の記録を消し、延長は P で止まる
  run returnTest =
    init.then(stmtX).then(fence).then(pull).then(recv).then(ack)
        .expect(cp.get(M).rec == Set({ at: P, epoch: 1, dest: C, key: X }) and cp.get(M).held.get(C) == Set(X))
        .then(fence).then(pull).then(recv).then(ack)
        .expect(cp.get(M).rec == Set({ at: C, epoch: 2, dest: P, key: X }) and cp.get(M).held.get(P) == Set(X) and cp.get(M).cameBack)
        .then(tick).then(stmtY).then(tick).then(stmtY)
        .expect(cp.get(M).msgs.size() == 1)
        .then(deliver)
        .expect(cp.get(M).msgs == Set() and cp.get(M).lease.get(P).until == 5 and noHomeForward)
        .then(issueW).then(tick).then(stmtY).then(tick)
        .expect(COPIES.forall(k => cp.get(k).w == W_BUSY))
        .then(commit).then(deliver)
        .expect(m23nSafe and noHomeForward and not(witnessReturnBusy))
}
// 範囲の一部だけが戻る (x と z が C へ動き、x だけが P へ戻る)。P は z を運んだ記録を、C は x を運んだ記録を持つ
module m23n_green_partial {
  import m23n_core(CARRY = 1, KEEP_LEASE = true, FWD_RENEW = true, FWD_UNLOCK = true, EARLY = true, DURABLE = true,
                   BY_MOVE = true, DROP_RETURNED = true, LOCK_ONLY = true, SLOW = false, EARLY_GATE = 0,
                   PLAN = [(1, 2, Set(1, 2)), (2, 1, Set(1))], KEYS = Set(1, 2), WKEY = 1, PRESENT = Set(1, 2), TXN_WRITES = true,
                   RESTARTS = 1, R = 1).*
  // 延長は P → C (移動 1 の記録) → P (移動 2 の記録) と 2 段で届き、P で止まる
  run partialTest =
    init.then(stmtX).then(fence).then(pull).then(recv).then(ack).then(fence).then(pull).then(recv).then(ack)
        .expect(cp.get(M).rec == Set({ at: P, epoch: 1, dest: C, key: Z }, { at: C, epoch: 2, dest: P, key: X }) and cp.get(M).mutual)
        .then(tick).then(stmtY).then(tick).then(stmtY)
        .then(deliver).expect(cp.get(M).msgs.exists(m => m.dest == C and m.via == 1))
        .then(deliver).expect(cp.get(M).msgs.exists(m => m.dest == P and m.via == 2 and m.hop == 2))
        .then(deliver).expect(cp.get(M).msgs == Set() and cp.get(M).lease.get(C).until == 5 and m23nSafe)
}
// 鎖 (P → C → D)
module m23n_green_chain {
  import m23n_core(CARRY = 1, KEEP_LEASE = true, FWD_RENEW = true, FWD_UNLOCK = true, EARLY = true, DURABLE = true,
                   BY_MOVE = true, DROP_RETURNED = true, LOCK_ONLY = true, SLOW = false, EARLY_GATE = 0,
                   PLAN = [(1, 2, Set(1)), (2, 3, Set(1))], KEYS = Set(1), WKEY = 1, PRESENT = Set(1, 2), TXN_WRITES = true,
                   RESTARTS = 1, R = 1).*
  // 延長は P → C → D と届き、D のロックを延ばす。W は D で待ち、SQLITE_BUSY になる
  run chainTest =
    init.then(stmtX).then(fence).then(pull).then(recv).then(ack).then(fence).then(pull).then(recv).then(ack)
        .then(tick).then(stmtY).then(tick).then(stmtY).then(deliver).then(deliver).then(deliver)
        .expect(cp.get(M).msgs == Set() and cp.get(M).lease.get(D).until == 5 and cp.get(M).hop2)
        .then(issueW).then(tick).then(stmtY).then(tick)
        .expect(COPIES.forall(k => cp.get(k).w == W_BUSY))
        .then(commit).then(deliver).then(deliver).then(deliver)
        .expect(m23nSafe and not(witnessChainBusy))
}
// ロックだけのグループ: まだ確定していない INSERT。取引が、表にない行 N を入れ、W は INSERT OR REPLACE で同じ主キーを書く。範囲は戻る
module m23n_green_insert {
  import m23n_core(CARRY = 1, KEEP_LEASE = true, FWD_RENEW = true, FWD_UNLOCK = true, EARLY = true, DURABLE = true,
                   BY_MOVE = true, DROP_RETURNED = true, LOCK_ONLY = true, SLOW = false, EARLY_GATE = 0,
                   PLAN = [(1, 2, Set(3)), (2, 1, Set(3))], KEYS = Set(3), WKEY = 3, PRESENT = Set(1, 2), TXN_WRITES = true,
                   RESTARTS = 1, R = 1).*
  run insertTest =
    init.then(stmtX).then(fence).then(pull)
        .expect(cp.get(M).listed == Set(N) and cp.get(M).pay == Set(N))
        .then(recv).then(ack).then(issueW)
        .expect(COPIES.forall(k => cp.get(k).w == W_WAIT))
        .then(tick).then(commit).then(deliver).then(deliver)
        .expect(COPIES.forall(k => cp.get(k).w == W_OK and cp.get(k).xv == 2) and m23nSafe)
}
// ロックだけのグループ: ない行のロック読み (BEGIN IMMEDIATE の主キーの読み)。取引は N を書かずに確定する。範囲は戻る
module m23n_green_lockread {
  import m23n_core(CARRY = 1, KEEP_LEASE = true, FWD_RENEW = true, FWD_UNLOCK = true, EARLY = true, DURABLE = true,
                   BY_MOVE = true, DROP_RETURNED = true, LOCK_ONLY = true, SLOW = false, EARLY_GATE = 0,
                   PLAN = [(1, 2, Set(3)), (2, 1, Set(3))], KEYS = Set(3), WKEY = 3, PRESENT = Set(1, 2), TXN_WRITES = false,
                   RESTARTS = 1, R = 1).*
}
// M23e の場面 (移動 1 回、行 1 つ) を、この組み立てでもう一度確かめる
module m23n_regress {
  import m23n_core(CARRY = 1, KEEP_LEASE = true, FWD_RENEW = true, FWD_UNLOCK = true, EARLY = true, DURABLE = true,
                   BY_MOVE = true, DROP_RETURNED = true, LOCK_ONLY = true, SLOW = false, EARLY_GATE = 0,
                   PLAN = [(1, 2, Set(1))], KEYS = Set(1), WKEY = 1, PRESENT = Set(1, 2), TXN_WRITES = true,
                   RESTARTS = 1, R = 1).*
}
// 活性 (故障なし)。一部だけが戻る形
module m23n_live {
  import m23n_core(CARRY = 1, KEEP_LEASE = true, FWD_RENEW = true, FWD_UNLOCK = true, EARLY = true, DURABLE = true,
                   BY_MOVE = true, DROP_RETURNED = true, LOCK_ONLY = true, SLOW = false, EARLY_GATE = 0,
                   PLAN = [(1, 2, Set(1, 2)), (2, 1, Set(1))], KEYS = Set(1, 2), WKEY = 1, PRESENT = Set(1, 2), TXN_WRITES = true,
                   RESTARTS = 0, R = 1).*
}

// ---- 赤: 実装が足した条件を 1 つずつ外す --------------------------------------------------------------------------------------

// 赤: 転送を、移動の順に進めない (届いた転送も、記録の全部へ転送する)。一部だけが戻る形で、延長が P と C の間を回り続ける
module m23n_red_no_order {
  import m23n_core(CARRY = 1, KEEP_LEASE = true, FWD_RENEW = true, FWD_UNLOCK = true, EARLY = true, DURABLE = true,
                   BY_MOVE = false, DROP_RETURNED = true, LOCK_ONLY = true, SLOW = false, EARLY_GATE = 0,
                   PLAN = [(1, 2, Set(1, 2)), (2, 1, Set(1))], KEYS = Set(1, 2), WKEY = 1, PRESENT = Set(1, 2), TXN_WRITES = true,
                   RESTARTS = 0, R = 1).*
  run cycleTest =
    init.then(stmtX).then(fence).then(pull).then(recv).then(ack).then(fence).then(pull).then(recv).then(ack)
        .then(tick).then(stmtY).then(tick).then(stmtY)
        .then(deliver).then(deliver).then(deliver)
        .expect(cp.get(M).msgs.exists(m => m.dest == C and m.via == 1 and m.hop == 3) and not(fwdBounded))
}
// 同じ赤を、範囲が全部戻る形で。戻ってきたロックの記録を消すので (DROP_RETURNED)、回らない
module m23n_red_no_order_return {
  import m23n_core(CARRY = 1, KEEP_LEASE = true, FWD_RENEW = true, FWD_UNLOCK = true, EARLY = true, DURABLE = true,
                   BY_MOVE = false, DROP_RETURNED = true, LOCK_ONLY = true, SLOW = false, EARLY_GATE = 0,
                   PLAN = [(1, 2, Set(1)), (2, 1, Set(1))], KEYS = Set(1), WKEY = 1, PRESENT = Set(1, 2), TXN_WRITES = true,
                   RESTARTS = 1, R = 1).*
}
// 同じ条件を、鎖で。記録は移動の epoch の順に並ぶので、規則 1 がなくても回らない (HEAVY。fwdBounded と fwdEnds は緑)
module m23n_no_order_chain {
  import m23n_core(CARRY = 1, KEEP_LEASE = true, FWD_RENEW = true, FWD_UNLOCK = true, EARLY = true, DURABLE = true,
                   BY_MOVE = false, DROP_RETURNED = true, LOCK_ONLY = true, SLOW = false, EARLY_GATE = 0,
                   PLAN = [(1, 2, Set(1)), (2, 3, Set(1))], KEYS = Set(1), WKEY = 1, PRESENT = Set(1, 2), TXN_WRITES = true,
                   RESTARTS = 1, R = 1).*
}
// M23e の条件を、この組み立てで外す (HEAVY)。運んだ先をメモリにだけ持つ形を鎖で: P の再起動の後、延長が C に届かず、D のロックが切れる
module m23n_red_memory_chain {
  import m23n_core(CARRY = 1, KEEP_LEASE = true, FWD_RENEW = true, FWD_UNLOCK = true, EARLY = true, DURABLE = false,
                   BY_MOVE = true, DROP_RETURNED = true, LOCK_ONLY = true, SLOW = false, EARLY_GATE = 0,
                   PLAN = [(1, 2, Set(1)), (2, 3, Set(1))], KEYS = Set(1), WKEY = 1, PRESENT = Set(1, 2), TXN_WRITES = true,
                   RESTARTS = 1, R = 1).*
}
// 同じく、先に届いた転送を覚えない形を、範囲が戻る形で
module m23n_red_no_early_return {
  import m23n_core(CARRY = 1, KEEP_LEASE = true, FWD_RENEW = true, FWD_UNLOCK = true, EARLY = false, DURABLE = true,
                   BY_MOVE = true, DROP_RETURNED = true, LOCK_ONLY = true, SLOW = false, EARLY_GATE = 0,
                   PLAN = [(1, 2, Set(1)), (2, 1, Set(1))], KEYS = Set(1), WKEY = 1, PRESENT = Set(1, 2), TXN_WRITES = true,
                   RESTARTS = 0, R = 1).*
}
// 赤: 戻ってきたロックの、前の移動の記録を消さない
module m23n_red_keep_record {
  import m23n_core(CARRY = 1, KEEP_LEASE = true, FWD_RENEW = true, FWD_UNLOCK = true, EARLY = true, DURABLE = true,
                   BY_MOVE = true, DROP_RETURNED = false, LOCK_ONLY = true, SLOW = false, EARLY_GATE = 0,
                   PLAN = [(1, 2, Set(1)), (2, 1, Set(1))], KEYS = Set(1), WKEY = 1, PRESENT = Set(1, 2), TXN_WRITES = true,
                   RESTARTS = 1, R = 1).*
  // ロックの戻ってきた P へ送った延長が、C へ転送され、C が P へ転送し返して止まる (1 往復の無駄)
  run roundTripTest =
    init.then(stmtX).then(fence).then(pull).then(recv).then(ack).then(fence).then(pull).then(recv).then(ack)
        .then(tick).then(stmtY).then(tick).then(stmtY)
        .then(deliver).expect(not(noHomeForward) and cp.get(M).msgs.exists(m => m.dest == C and m.via == 1))
        .then(deliver).then(deliver)
        .expect(cp.get(M).msgs == Set() and m23nSafe)
}
// 赤: 規則 1 と 2 の両方を外す。範囲が全部戻る形でも、延長が回り続ける
module m23n_red_no_order_keep {
  import m23n_core(CARRY = 1, KEEP_LEASE = true, FWD_RENEW = true, FWD_UNLOCK = true, EARLY = true, DURABLE = true,
                   BY_MOVE = false, DROP_RETURNED = false, LOCK_ONLY = true, SLOW = false, EARLY_GATE = 0,
                   PLAN = [(1, 2, Set(1)), (2, 1, Set(1))], KEYS = Set(1), WKEY = 1, PRESENT = Set(1, 2), TXN_WRITES = true,
                   RESTARTS = 0, R = 1).*
}
// 赤: ロックだけのグループを列挙しない。まだ確定していない INSERT のロックが P に残り、W は、動く置き場所でだけ、待たずに書く
module m23n_red_no_lock_only_insert {
  import m23n_core(CARRY = 1, KEEP_LEASE = true, FWD_RENEW = true, FWD_UNLOCK = true, EARLY = true, DURABLE = true,
                   BY_MOVE = true, DROP_RETURNED = true, LOCK_ONLY = false, SLOW = false, EARLY_GATE = 0,
                   PLAN = [(1, 2, Set(3))], KEYS = Set(3), WKEY = 3, PRESENT = Set(1, 2), TXN_WRITES = true,
                   RESTARTS = 0, R = 1).*
  run strandedTest =
    init.then(stmtX).then(fence).then(pull).then(recv).then(ack).then(issueW)
        .expect(cp.get(U).w == W_WAIT and cp.get(M).w == W_OK and cp.get(M).held.get(P) == Set(N) and not(outcomeSame))
        .then(tick).then(commit)
        .expect(cp.get(U).tRes == T_OK and cp.get(M).tRes == T_CONFLICT)
}
// 同じ赤を、ない行のロック読みで
module m23n_red_no_lock_only_read {
  import m23n_core(CARRY = 1, KEEP_LEASE = true, FWD_RENEW = true, FWD_UNLOCK = true, EARLY = true, DURABLE = true,
                   BY_MOVE = true, DROP_RETURNED = true, LOCK_ONLY = false, SLOW = false, EARLY_GATE = 0,
                   PLAN = [(1, 2, Set(3))], KEYS = Set(3), WKEY = 3, PRESENT = Set(1, 2), TXN_WRITES = false,
                   RESTARTS = 0, R = 1).*
}

// ---- pull の応答が刻みをまたぐ (SLOW) ----------------------------------------------------------------------------------------

// いまの実装: 受け取る側は、どの延長も先に届いた延長として覚え、期限の過ぎた運ばれたロックにも当てる。lease の切れた後の延長
// (Worker は、切れた lease の次の文で、新しい版の延長を送る) が、飛んでいる間に届くと、ロックが生き返る
module m23n_slow_today {
  import m23n_core(CARRY = 1, KEEP_LEASE = true, FWD_RENEW = true, FWD_UNLOCK = true, EARLY = true, DURABLE = true,
                   BY_MOVE = true, DROP_RETURNED = true, LOCK_ONLY = true, SLOW = true, EARLY_GATE = 0,
                   PLAN = [(1, 2, Set(1))], KEYS = Set(1), WKEY = 1, PRESENT = Set(1, 2), TXN_WRITES = true,
                   RESTARTS = 1, R = 1).*
  // 時刻 0 にロック (lease は時刻 3 まで)。時刻 2 に pull し、応答が飛んでいる間に時刻 3 で lease が切れる。時刻 3 の文は、切れた lease の
  // 次の版の延長を送り、P は写しを延ばせないが、C へ転送する。C は覚え、届いたロックに当てる。動かない置き場所のロックは、切れたまま
  run reviveTest =
    init.then(stmtX).then(tick).then(tick).then(fence).then(pull).then(tick)
        .expect(not(ownerLive(cp.get(U), X, now)) and not(ownerLive(cp.get(M), X, now)))
        .then(stmtY).then(deliver).then(deliver)
        .expect(cp.get(M).pend.ep == 2)
        .then(recv)
        .expect(ownerLive(cp.get(M), X, now) and not(ownerLive(cp.get(U), X, now)) and cp.get(M).revived and not(locksSame))
}
// 退けた案: 親が、メモリの写しを延ばせた延長だけを、先に届いた延長として覚えさせる。親が、応答の飛んでいる間に再起動すると、写しは
// 消え、運んだロックは飛び続ける。その後の延長は覚えられず、届いたロックは、取引が働いている間に、最初の lease で切れる
module m23n_slow_copy_gate {
  import m23n_core(CARRY = 1, KEEP_LEASE = true, FWD_RENEW = true, FWD_UNLOCK = true, EARLY = true, DURABLE = true,
                   BY_MOVE = true, DROP_RETURNED = true, LOCK_ONLY = true, SLOW = true, EARLY_GATE = 1,
                   PLAN = [(1, 2, Set(1))], KEYS = Set(1), WKEY = 1, PRESENT = Set(1, 2), TXN_WRITES = true,
                   RESTARTS = 1, R = 1).*
  run restartTest =
    init.then(stmtX).then(fence).then(tick).then(pull).then(restartP).then(tick).then(stmtY).then(deliver).then(deliver)
        .expect(cp.get(M).pend == noPend)
        .then(recv).then(ack).then(tick)
        .expect(not(stmtKeeps))
}
// 同じ案を、範囲が戻る形で (HEAVY)
module m23n_slow_live_return {
  import m23n_core(CARRY = 1, KEEP_LEASE = true, FWD_RENEW = true, FWD_UNLOCK = true, EARLY = true, DURABLE = true,
                   BY_MOVE = true, DROP_RETURNED = true, LOCK_ONLY = true, SLOW = true, EARLY_GATE = 2,
                   PLAN = [(1, 2, Set(1)), (2, 1, Set(1))], KEYS = Set(1), WKEY = 1, PRESENT = Set(1, 2), TXN_WRITES = true,
                   RESTARTS = 1, R = 1).*
}
// 案: 親は、保存した記録の lease で、運んだロックが生きていたときの延長だけを、先に届いた延長として転送する
module m23n_slow_live {
  import m23n_core(CARRY = 1, KEEP_LEASE = true, FWD_RENEW = true, FWD_UNLOCK = true, EARLY = true, DURABLE = true,
                   BY_MOVE = true, DROP_RETURNED = true, LOCK_ONLY = true, SLOW = true, EARLY_GATE = 2,
                   PLAN = [(1, 2, Set(1))], KEYS = Set(1), WKEY = 1, PRESENT = Set(1, 2), TXN_WRITES = true,
                   RESTARTS = 1, R = 1).*
}
