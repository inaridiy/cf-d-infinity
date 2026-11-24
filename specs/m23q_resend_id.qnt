// -*- mode: Bluespec; -*-
// M23q: 確定の再送と、2PC の ID の形 (未解決の問題 66)
//
// 2026-11-18 に書いた。実装より先に書いたモデルである。答えは docs/design-refresh-across-move.md の
// 「確定の再送と index の作成の期限 (2026-11-18)」にある。
//
// 背景。M23p (m23p_commit_resend.qnt の m23p_id_today_seq) が見つけた。応答を失った COMMIT を、同じ baton から別の Worker が送り直すと、
// 送り直しは試みを 0 から数え直し、自分の範囲表で中身を作るので、2PC の ID が、確定した試みのものと合わない。取引は確定したのに、
// 送り直しは失敗を受け取る (M17 の noWrongRefusal が破れる)。M23p は、参加者が同じ続きの試みを見分ける規則 (OWNC) と、anchor が
// 範囲の移動で中止した記録に移動の断りを答える規則 (REC_MOVED) を勧め、入れる前に、ID の形と「決まるまで待つ」の活性を
// 確かめ直すよう求めた。
//
// このモデルは、M23p の m23p_id_core の舞台を写し、次を足した。
//   - ID の形。続きの指紋 (FP) と、試みの印 (MARK) を分けた。
//   - anchor の置き場所 (ANCHOR)。実装の anchor は参加者の 1 つで、範囲表で決まる (db.ts の Txn.commit。点数と、取引の ID と
//     シャードの hash の順)。記録は anchor のシャードにあり、範囲と一緒には動かない。記録の鍵は (anchor, ID) にした。
//   - 中身の違う、もう 1 つの続き (CONT2。M17 の続き 2)。同じ取引の ID で、両方の行に別の値を書く。
//   - 決まっていない同じ続きの試みの intent に当たったときの扱い (ORDER)。
//   - 時刻 (DL)。実行ごとに、始めた刻みから DL 刻みの期限を持つ (M24 と M23m の刻みの数え方。刻みは、内部の手がどれもできない
//     ときにだけ進む)。DL が負なら、M23p と同じく、試みの数 (KMAX) で抑える (写しの確かめ)。
//
// 舞台 (M23p のまま)。取引は 1 つ。行 x1 は P にあって動かない。行 x2 は、範囲の移動 1 回で Q から R へ動く (mv: 0 は Q、1 は移動の
// 途中、2 は R)。範囲表 r は 0 (Q) か 1 (R)。移動の途中は、Q は not owner で、R は受け取り中として断る。Worker 1 は COMMIT を始め、
// Worker 2 は同じ baton の COMMIT を送り直す (RESEND)。Worker 3 は、CONT2 のとき、中身の違う続きの COMMIT を実行する。
// 試みは、anchor での始まり (同じ鍵の実行は 1 つずつ。M17 の SERIALIZE)、参加者ごとの prepare、決着に分ける (M23p のまま)。
// 範囲の移動による断りの後、Worker は、いまの範囲表に取り替えて、次の試みを送る。より新しい範囲表がなければ (受け取り中の断り)、
// 次の刻みまで待つ (M23m)。期限は、断りの後にやり直すかを決めるところで見る (期限を過ぎていれば SQLITE_BUSY。M23p の問い 3)。
//
// 条件。
//   FP         2PC の ID の、中身の指紋。0 範囲表に依る中身だけ (いまの形。参加者ごとの書き込みと範囲と、やり直しの回数をまとめて
//              hash にする。試みどうしに共通の部分がない)。1 続きの指紋と、範囲表に依る中身 (M23p の提案の前提)。2 続きの指紋だけ
//              (baton の中身: 時点、行ごとの書き込み、読んだ範囲、頼るもの)
//   MARK       試みの印。0 実行が自分で数える回数 (送り直しは 0 から。いまの形)。2 実行ごとに違う印と回数 (Runtime の乱数から取る印)
//   ANCHOR     記録のあるシャード。0 x2 の持ち主 (範囲表で替わる)。1 P (動かない参加者)。2 1 つ (M23p の抽象。写しの確かめ)
//   OWNC       参加者は、同じ続きの別の試みの版と intent を、続きのものとして扱う (M23p のまま)。続きの別の試みは、ID の
//              「取引の ID # 続きの指紋」が同じものである (FP = 0 では、そういう部分がない)。確定した試みの版か intent があれば
//              「続きは確定した」と答え、anchor は自分の試みを中止して、Worker に確定を答える。中止と決まった試みの intent は数えずに消す
//   SIB_TXN    赤: 続きの別の試みを、取引の ID だけで見分ける
//   ORDER      決まっていない、続きの別の試みの intent に当たったとき。0 決まるまで待つ (M23p)。1 wait-die: 古い試みは待ち、新しい
//              試みは「続きの別の試みが決まっていない」と断る。anchor は中止を記録し、Worker は、その試みの決着を待ってから、やり直す。
//              試みの古さは印で決める (実行の古さ、同じ実行なら回数。MARK = 0 では回数)。2 競合として断る
//   REC_MOVED  anchor は、範囲の移動 (と ORDER = 1 の断り) で中止した記録の鍵の COMMIT に、やり直せる断りを答える (いまは conflict:
//              aborted)
//   OWNA、ABORT_PREFIX  M23p のまま (OWNA = 1、ABORT_PREFIX = false が、いまの規則)
//   RESEND     0 送り直さない。1 Worker 1 が答えた後。2 Worker 1 が始めた後のいつでも (同じ刻みでもよい)。3 Worker 1 が始めた刻みより
//              後の刻み (応答を待ちきれずに送り直す利用者)
//
// 1 シャードの確定と、参加者でない home (2026-11-24 に足した。実装より先)。
//   SINGLE     続き 1 が書く行。0 両方 (もとの舞台)。1 x1 だけ (P。動かない)。2 x2 だけ (Q から R へ動く)。続き 2 は、いつも両方を書く
//   ANCHOR     3 を足した: Q (取引に 1 つの home で、x2 を持つのは移動の前だけ)
//   LOCAL      参加者が 1 つの続きの確定。0 いつも 2PC (anchor が参加者でなくてもよい。モデルの anchor は記録を持つだけで、自分では
//              prepare しないので、参加者でない home は、この形でそのまま表せる)。1 いつも 1 シャードの確定 (いまの commitLocal:
//              2PC の ID も記録も使わない)。2 案 A: 参加者の持ち主が home のときだけ 1 シャードの確定で、そうでなければ home を
//              anchor にした 2PC
//   LOCAL_REC  LOCAL = 2 の 1 シャードの確定は、確定を、続きの鍵 (2PC と同じ「取引の ID # 続きの指紋 # 試みの回数」) の記録として
//              home に残す。送り直しは、2PC の形でも 1 シャードの形でも、その記録に当たる
//   LOCAL_TOMB LOCAL = 2 の 1 シャードの確定は、やり直せない断り (競合) を、鍵の中止の記録として残す。残さないと、断りの理由だった
//              intent が中止で消えた後の送り直しが、確定する
//   HOME3      続き 2 の home を、続き 1 の home と別のシャードにする。home は、取引が最初にシャードに触れた後の baton に載せるので、
//              何も触れていない baton (BEGIN だけ) から分かれた 2 つの続きは、別の home を持ち得る。同じ続きの送り直しは、同じ baton から
//              来るので、同じ home を持つ
//   1 シャードの確定が範囲の移動で断られたときは、記録を残さず、Worker は範囲表を取り替えて、同じ番号でやり直す (番号は、home が
//   記録した中止だけで進む)。LOCAL = 3 は赤で、記録のない番号を飛ばして次の番号へ進む。
//
// invariant
//   writeOnce       1 つの続きの試みは、高々 1 つ確定する
//   noLostAck       確定と答えた続きの書き込みは、intent が残っていなければ、その続きの確定した 1 つの試みの値で、両方の行に適用されて
//                   いる (M17)
//   noForeignApply  適用された値は、確定した試みのものだけである (M17)
//   noWrongRefusal  M23p のもの。失敗 (競合、中止) を答えるのは、そのとき、続きのどの試みも確定しておらず、同じ続きを実行している
//                   ほかの Worker もないときだけである
//   refusalFinal    M17 の noWrongRefusal の形。失敗を答えた続きは、その前にも後にも、確定しない
//   noWrongBusy     M23p のもの。SQLITE_BUSY を答えるのは、そのとき、続きのどの試みも確定しておらず、同じ続きを実行しているほかの
//                   Worker もないときだけである
//   busyStands      結果で見る形。SQLITE_BUSY を答えたとき、続きのどの試みも確定しておらず、そのとき同じ続きを実行していたほかの
//                   Worker も、後で確定しない (SQLite では、COMMIT の SQLITE_BUSY は「まだ確定していない」で、取引は開いたまま
//                   である。答えた後に始まった COMMIT が確定するのは、利用者が COMMIT をやり直したのと同じである)
//   busyStandsResend  busyStands を、送り直しの Worker 2 の答えだけについて言う (利用者が待っているのは、後に送った COMMIT の答え)
//   noRouteFailure  利用者に、競合も中止も答えない (CONT2 のない舞台。ほかの接続は書かないので、どれも移動と再送だけが起こした
//                   ものである)
//   noCap           時刻のある形で、試みの数の上限 (状態を有限にするためのもの) に届かない
// 活性
//   waitEnds        内部の手、刻み、移動の終わり、abort と phase 2 の配達に弱い公平性を置くと、始めた実行は、いつか答える。
//                   参加者での待ちには期限がないので、待ちを終えるのは、待っている試みの決着だけである
// =====================================================================================================================================
module m23q_core {
  const FP: int
  const MARK: int
  const ANCHOR: int
  const OWNC: bool
  const SIB_TXN: bool
  const ORDER: int
  const REC_MOVED: bool
  const OWNA: int
  const ABORT_PREFIX: bool
  // ---- 場面 ----
  const RESEND: int
  const CONT2: bool
  const DL: int                              // 期限の刻みの数。負なら時刻なし (M23p と同じく、KMAX 回の試み)
  const MAXT: int
  const KMAX: int
  const RECDL: bool                          // 赤: 記録をたどる 1 歩ごとに期限を見る (記録をたどるのを、試みとして数える)
  // ---- 1 シャードの確定と、参加者でない home (2026-11-24) ----
  const SINGLE: int                          // 続き 1 が書く行。0 両方 (もとの舞台)。1 x1 だけ (P)。2 x2 だけ (Q か R)。続き 2 は、いつも両方
  const LOCAL: int                           // 参加者が 1 つの続きの確定。0 いつも 2PC。1 いつも 1 シャードの確定 (いまの commitLocal)。2 参加者が home のときだけ。3 赤
  const LOCAL_REC: bool                      // LOCAL = 2 の 1 シャードの確定は、確定を、続きの鍵の記録として home に残す (赤: 残さない)
  const LOCAL_TOMB: bool                     // LOCAL = 2 の 1 シャードの確定は、やり直せない断りを、続きの鍵の中止の記録として残す (赤: 残さない)
  const HOME3: int                           // 続き 2 (Worker 3) の home。0 続き 1 と同じ (ANCHOR)。1 P、2 Q、3 R (続きごとに home が違う形)

  pure val PARTS = Set(1, 2)                 // 1: x1 (P)、2: x2 (Q か R)
  pure val WS = Set(1, 2, 3)                 // 1 と 2 は続き 1 (同じ中身)、3 は続き 2 (CONT2)
  // 記録
  pure val NONE = 0
  pure val COMMITTED = 1
  pure val ABORT_MOVED = 2
  pure val ABORT_CONFLICT = 3
  pure val ABORT_SIB = 4                     // ORDER = 1 の断りで中止した (やり直せる)
  // 参加者の答え
  pure val A_NONE = 0
  pure val A_OK = 1
  pure val A_MOVED = 2
  pure val A_CONFLICT = 3
  pure val A_OWN = 4
  pure val A_SIB = 5
  pure val A_REC = 6                         // retried の理由: anchor の記録 (REC_MOVED)
  // 利用者への答え
  pure val T_NONE = 0
  pure val T_COMMITTED = 1
  pure val T_CONFLICT = 2
  pure val T_ABORTED = 3
  pure val T_BUSY = 4

  // Worker の COMMIT の実行。st: 0 まだ、1 実行中、2 答えた。ph: 0 試みを始める、1 prepare の答えを待つ。abl: 中止と答えられた試みの鍵。
  // t0: 始めた刻み。wt: 次の試みを始めてよい刻み。ws: 決着を待つ、続きの別の試みの鍵 (-1 なし)。sk: いまの試みで、ORDER = 1 の断りの
  // 理由になった試みの鍵。rs: いまの回数に、anchor の記録をたどって来た (REC_MOVED。記録をたどるのは試みではないので、期限では
  // 止めない。期限は、たどった先で新しい試みを始めるところで見る)。
  // ghost: wd、wb は M23p のもの (失敗、SQLITE_BUSY を、答えてはいけないときに答えた)。bz: SQLITE_BUSY を答えたとき、同じ続きを
  // 実行していたほかの Worker。wbc: SQLITE_BUSY を答えたとき、続きの試みがもう確定していた。cap: 試みの数の上限に届いた
  type Wk = {
    st: int, r: int, k: int, same: int, ph: int, a1: int, a2: int, told: int, abl: Set[int], wd: bool, wb: bool,
    t0: int, wt: int, ws: int, sk: int, rs: bool, bz: Set[int], wbc: bool, cap: bool,
  }

  var mv: int
  var rec: int -> int                        // 記録の鍵 -> 決着 (記録のない鍵は持たない)
  var running: Set[int]
  var intents: int -> Set[int]
  var applied: int -> int
  var w: int -> Wk
  var now: int
  var cby: int -> int                        // ghost: 続き -> 確定した試みを実行した Worker (0 なし)。時刻のある形だけで数える
  var loc: Set[int]                          // ghost: 記録を残さずに確定した 1 シャードの確定の鍵 (LOCAL = 1 と、LOCAL_REC のない LOCAL = 2)

  pure val idle: Wk = {
    st: 0, r: 0, k: 0, same: 0, ph: 0, a1: 0, a2: 0, told: T_NONE, abl: Set(), wd: false, wb: false,
    t0: 0, wt: 0, ws: -1, sk: -1, rs: false, bz: Set(), wbc: false, cap: false,
  }
  def cur: int = if (mv >= 1) 1 else 0
  pure def contOf(i: int): int = if (i == 3) 2 else 1

  // ---- 記録の鍵 ----
  // 鍵 = anchor * 10000 + 続き * 1000 + 範囲表 * 100 + 実行 * 10 + 回数。範囲表は FP <= 1 のときだけ、実行は MARK = 2 のときだけ入れる。
  // anchor は ANCHOR <= 1 のときだけ入れる (ANCHOR = 2 は M23p の 1 つの anchor)
  pure def contOfKey(j: int): int = (j / 1000) % 10
  pure def rOfKey(j: int): int = (j / 100) % 10
  pure def wOfKey(j: int): int = (j / 10) % 10
  pure def kOfKey(j: int): int = j % 10
  pure def anchorOfKey(j: int): int = j / 10000
  pure def anchorOf(i: int, x: Wk): int =
    if (i == 3 and HOME3 > 0) HOME3 else if (ANCHOR == 2) 0 else if (ANCHOR == 1) 1 else if (ANCHOR == 3) 2 else if (x.r == 0) 2 else 3
  // 続きの参加者 (書く行)。行 p の、範囲表 r での持ち主 (1 P、2 Q、3 R。anchorOf と同じ番号)
  pure def partsOfCont(c: int): Set[int] = if (c == 1 and SINGLE == 1) Set(1) else if (c == 1 and SINGLE == 2) Set(2) else PARTS
  pure def ownerOf(p: int, r: int): int = if (p == 1) 1 else if (r == 0) 2 else 3
  pure def idOf(i: int, x: Wk): int =
    anchorOf(i, x) * 10000 + contOf(i) * 1000 + (if (FP <= 1) x.r * 100 else 0) + (if (MARK == 2) i * 10 else 0) + x.k
  // 試みの古さ (小さいほど古い)。実行の印、回数、範囲表、anchor の順
  pure def rank(j: int): int = contOfKey(j) * 100000 + wOfKey(j) * 1000 + kOfKey(j) * 100 + rOfKey(j) * 10 + anchorOfKey(j)
  /** 鍵 j は、Worker i の実行の続きの別の試みか (参加者が ID から見分けられるか)。 */
  pure def sib(i: int, j: int): bool = SIB_TXN or (FP >= 1 and contOfKey(j) == contOf(i))
  pure def partsOf(i: int): Set[int] = partsOfCont(contOf(i))
  // Worker i のいまの試みは、1 シャードの確定か。LOCAL = 1 (いまの形) は、参加者が 1 つならいつも。LOCAL = 2 (案 A) は、その参加者の
  // 持ち主 (Worker の範囲表で) が home のときだけで、そうでなければ、home を anchor にした 2PC にする
  pure def isLocal(i: int, x: Wk): bool =
    LOCAL >= 1 and partsOf(i).size() == 1 and (LOCAL == 1 or partsOf(i).forall(p => ownerOf(p, x.r) == anchorOf(i, x)))
  // 1 シャードの確定の鍵。LOCAL = 1 は 2PC の ID も記録も使わない (取引の ID のまま)。ghost の鍵は、実行ごとに分ける
  pure def localKey(i: int, x: Wk): int = if (LOCAL == 1) 90000 + contOf(i) * 1000 + i * 10 else idOf(i, x)
  def recOf(j: int): int = if (rec.keys().contains(j)) rec.get(j) else NONE
  def isCommitted(j: int): bool = recOf(j) == COMMITTED or loc.contains(j)
  def committedOf(c: int): Set[int] = rec.keys().filter(j => contOfKey(j) == c and rec.get(j) == COMMITTED).union(loc.filter(j => contOfKey(j) == c))

  // Worker i が、いま失敗を答えると誤りか (M23p のもの)。続きの試みがもう確定しているか、同じ続きを実行しているほかの Worker がある
  def others(i: int): Set[int] = WS.filter(j => j != i and contOf(j) == contOf(i) and w.get(j).st == 1)
  def failWrong(i: int): bool = committedOf(contOf(i)) != Set() or others(i) != Set()
  def failed(i: int, x: Wk, t: int): Wk = {
    ...x, st: 2, told: t, wd: x.wd or (t != T_BUSY and failWrong(i)), wb: x.wb or (t == T_BUSY and failWrong(i)),
    bz: if (DL < 0 or t != T_BUSY) x.bz else others(i),
    wbc: x.wbc or (DL >= 0 and t == T_BUSY and committedOf(contOf(i)) != Set()),
  }
  pure def ansOf(x: Wk, p: int): int = if (p == 1) x.a1 else x.a2
  pure def setAns(x: Wk, p: int, a: int): Wk = if (p == 1) x.with("a1", a) else x.with("a2", a)
  // やり直せる断り (範囲の移動、ORDER = 1、記録) の後。いまの範囲表に取り替えて、次の試みへ
  def retried(i: int, x: Wk, id: int, how: int): Wk =
    if (DL < 0 and x.k + 1 >= KMAX) failed(i, x, T_BUSY)
    else if (DL < 0) { ...x, r: cur, k: x.k + 1, same: if (cur == x.r) x.same + 1 else 0, ph: 0, a1: A_NONE, a2: A_NONE, abl: x.abl.union(Set(id)) }
    else if ((how != A_REC or RECDL) and now >= x.t0 + DL) failed(i, x, T_BUSY)
    else if (x.k + 1 >= KMAX) { ...failed(i, x, T_BUSY), cap: true }
    else {
      ...x, r: cur, k: x.k + 1, ph: 0, a1: A_NONE, a2: A_NONE, abl: x.abl.union(Set(id)),
      wt: if (how == A_MOVED and cur == x.r) now + 1 else now,
      ws: if (how == A_SIB) x.sk else -1,
      rs: how == A_REC,
    }

  // ---- 手ができるか (刻みの条件と、手の条件の両方に使う) ----
  def canBegin(i: int): bool = {
    val x = w.get(i)
    and {
      x.st == 1, x.ph == 0, not(isLocal(i, x)), not(running.contains(idOf(i, x))),
      DL < 0 or now >= x.wt or now == MAXT,
      x.ws < 0 or recOf(x.ws) != NONE,
    }
  }
  // 1 シャードの確定が届く。LOCAL = 2 では、同じ鍵の 2PC の実行が home で走っていれば、その決着を待つ (同じ鍵の実行は 1 つずつ)
  def canLocal(i: int): bool = {
    val x = w.get(i)
    and {
      x.st == 1, x.ph == 0, isLocal(i, x), LOCAL == 1 or not(running.contains(idOf(i, x))),
      DL < 0 or now >= x.wt or now == MAXT,
    }
  }
  // 参加者 p の、Worker i の prepare への答え。A_NONE は、待つ (答えない)
  def prepAnswer(i: int, p: int): int = {
    val x = w.get(i)
    val id = idOf(i, x)
    val oth = intents.get(p).exclude(Set(id))
    val sibs = if (OWNC) oth.filter(j => sib(i, j)) else Set()
    val foreign = oth.exclude(sibs)
    val ap = applied.get(p)
    val appSib = OWNC and ap >= 0 and sib(i, ap)
    val moved = p == 2 and ((x.r == 0 and mv >= 1) or (x.r == 1 and mv == 1))
    val ownDone = OWNC and (appSib or sibs.exists(j => recOf(j) == COMMITTED))
    val pend = sibs.filter(j => recOf(j) == NONE)
    val older = pend.exists(j => rank(j) < rank(id))
    val conflict = or {
      ap >= 0 and not(appSib),                                     // T より後の版 (別の続きか、見分けられない同じ続きのもの)
      OWNA == 0 and foreign != Set(),
      (OWNA == 1 or OWNA == 3) and foreign.exists(j => not(x.abl.contains(j))),
      OWNC and ORDER == 2 and pend != Set(),
    }
    if (moved) A_MOVED
    else if (ownDone) A_OWN
    else if (OWNC and ORDER == 1 and older) A_SIB
    else if (OWNC and ORDER != 2 and pend != Set()) A_NONE                // 決まるまで待つ (ORDER = 1 では、新しい試みだけを待つ)
    else if (conflict) A_CONFLICT
    else A_OK
  }
  def canPrep(i: int, p: int): bool = {
    val x = w.get(i)
    and { x.st == 1, x.ph == 1, partsOf(i).contains(p), ansOf(x, p) == A_NONE, prepAnswer(i, p) != A_NONE }
  }
  def canDecide(i: int): bool = {
    val x = w.get(i)
    and { x.st == 1, x.ph == 1, partsOf(i).forall(p => ansOf(x, p) != A_NONE) }
  }
  def canAbortLand(p: int): bool = intents.get(p).exists(j => recOf(j) >= ABORT_MOVED)
  def canPhase2(p: int): bool = intents.get(p).exists(j => recOf(j) == COMMITTED)
  def urgent: bool = WS.exists(i => canBegin(i) or canLocal(i) or canDecide(i) or PARTS.exists(p => canPrep(i, p)))
                     or PARTS.exists(p => canAbortLand(p) or canPhase2(p))

  action keepTime = all { now' = now, cby' = cby, loc' = loc }

  action init = all {
    mv' = 0, rec' = Map(), running' = Set(), intents' = PARTS.mapBy(_ => Set()), applied' = PARTS.mapBy(_ => -1),
    w' = WS.mapBy(i => if (i == 1 or (i == 3 and CONT2)) { ...idle, st: 1 } else idle),
    now' = 0, cby' = Map(1 -> 0, 2 -> 0), loc' = Set(),
  }
  action moveStart = all { mv == 0, mv' = 1, rec' = rec, running' = running, intents' = intents, applied' = applied, w' = w, keepTime }
  action moveEnd = all { mv == 1, mv' = 2, rec' = rec, running' = running, intents' = intents, applied' = applied, w' = w, keepTime }
  // 応答を失った利用者が、同じ COMMIT を、別の Worker に送り直す。その Worker の範囲表は、古いこともある
  action resend(r: int): bool = all {
    RESEND > 0, w.get(2).st == 0, if (RESEND == 1) w.get(1).st == 2 else w.get(1).st != 0,
    RESEND != 3 or now > w.get(1).t0,
    DL < 0 or now + DL <= MAXT,
    r <= cur,
    w' = w.set(2, { ...idle, st: 1, r: r, t0: now, wt: now }),
    mv' = mv, rec' = rec, running' = running, intents' = intents, applied' = applied, keepTime,
  }
  // 時刻が進む。内部の手がどれもできないときだけ
  action tick = all {
    DL >= 0, now < MAXT, not(urgent),
    now' = now + 1, cby' = cby, loc' = loc,
    mv' = mv, rec' = rec, running' = running, intents' = intents, applied' = applied, w' = w,
  }
  // anchor に試みが届く。同じ鍵の実行は 1 つずつ。記録があれば、それを答える
  action begin(i: int): bool = all {
    canBegin(i),
    val x = w.get(i)
    val id = idOf(i, x)
    val r = recOf(id)
    all {
      // 記録をたどって来た先に記録がなく、期限を過ぎていれば、新しい試みを始めずに SQLITE_BUSY (期限の後に、やり直しを決めない)
      if (r == NONE and DL >= 0 and x.rs and now >= x.t0 + DL) all { running' = running, w' = w.set(i, failed(i, x, T_BUSY)) }
      else if (r == NONE) all {
        running' = running.union(Set(id)), w' = w.set(i, { ...x, ph: 1, a1: A_NONE, a2: A_NONE, ws: -1, sk: -1, rs: false }),
      }
      else if (r == COMMITTED) all { running' = running, w' = w.set(i, { ...x, st: 2, told: T_COMMITTED }) }
      else if ((r == ABORT_MOVED or r == ABORT_SIB) and REC_MOVED) all { running' = running, w' = w.set(i, retried(i, x, id, A_REC)) }
      else all { running' = running, w' = w.set(i, failed(i, x, T_ABORTED)) },
      mv' = mv, rec' = rec, intents' = intents, applied' = applied, keepTime,
    }
  }
  // 参加者 p が prepare に答える
  action prep(i: int, p: int): bool = all {
    canPrep(i, p),
    val x = w.get(i)
    val id = idOf(i, x)
    val oth = intents.get(p).exclude(Set(id))
    val a = prepAnswer(i, p)
    // 数えずに消す intent (中止と決まった、続きの別の試みのもの)
    val cleaned = if (OWNC) oth.filter(j => sib(i, j) and recOf(j) >= ABORT_MOVED)
                  else if (OWNA == 1) oth.filter(j => x.abl.contains(j)) else Set()
    val olderPend = oth.filter(j => OWNC and sib(i, j) and recOf(j) == NONE and rank(j) < rank(id))
    all {
      w' = w.set(i, { ...setAns(x, p, a), sk: if (a == A_SIB) olderPend.fold(-1, (acc, j) => if (acc < 0 or j < acc) j else acc) else x.sk }),
      intents' = if (a == A_OK) intents.set(p, intents.get(p).exclude(cleaned).union(Set(id))) else intents,
      mv' = mv, rec' = rec, running' = running, applied' = applied, keepTime,
    }
  }
  // anchor が決める。全部の参加者の答えを待つ。全部が ok なら確定。「続きは確定した」の答えがあれば、それを答える。ほかに断った参加者が
  // あれば、その答えの 1 つを理由に中止する
  action decide(i: int, why: int): bool = all {
    canDecide(i),
    val x = w.get(i)
    val id = idOf(i, x)
    val ans = partsOf(i).map(p => ansOf(x, p))
    all {
      or {
        why == A_OK and ans == Set(A_OK),
        why == A_OWN and ans.contains(A_OWN),
        why >= A_MOVED and why != A_OWN and ans.contains(why) and not(ans.contains(A_OWN)),
      },
      running' = running.exclude(Set(id)),
      if (why == A_OK) all {
        rec' = rec.put(id, COMMITTED), w' = w.set(i, { ...x, st: 2, told: T_COMMITTED }),
        cby' = if (DL < 0) cby else cby.set(contOf(i), i),
      } else if (why == A_OWN) all { rec' = rec.put(id, ABORT_CONFLICT), w' = w.set(i, { ...x, st: 2, told: T_COMMITTED }), cby' = cby }
      else if (why == A_MOVED) all { rec' = rec.put(id, ABORT_MOVED), w' = w.set(i, retried(i, x, id, A_MOVED)), cby' = cby }
      else if (why == A_SIB) all { rec' = rec.put(id, ABORT_SIB), w' = w.set(i, retried(i, x, id, A_SIB)), cby' = cby }
      else all { rec' = rec.put(id, ABORT_CONFLICT), w' = w.set(i, failed(i, x, T_CONFLICT)), cby' = cby },
      mv' = mv, intents' = intents, applied' = applied, now' = now, loc' = loc,
    }
  }
  // 1 シャードの確定 (commitLocal)。参加者は 1 つで、確かめと適用は、そのシャードの 1 つの同期区間である (intent を置かない)。
  // LOCAL = 2 (案 A。参加者は home): 先に、続きの鍵の記録を見る (確定なら確定、移動の中止なら次の番号へ、ほかの中止なら同じ失敗)。記録が
  //   なければ確かめ、通れば適用して、確定を鍵の記録として残す (LOCAL_REC。実装では、適用と一緒に書く変更ログの行が、その記録である)。
  //   やり直せない断りは、鍵の中止の記録として残してから答える (LOCAL_TOMB)。範囲の移動による断りは、記録を残さず、Worker は、範囲表を
  //   取り替えて、同じ番号でやり直す (試みの番号は、home が記録した中止だけで進む。記録のない番号を飛ばすと、送り直しが、その番号で
  //   別の試みを始める)。
  // LOCAL = 1 (いまの形): 記録を見ず、残さない。
  action localSame = all { rec' = rec, intents' = intents, applied' = applied, loc' = loc, cby' = cby }
  action local(i: int): bool = all {
    canLocal(i),
    val x = w.get(i)
    val p = if (partsOf(i).contains(1)) 1 else 2
    val id = localKey(i, x)
    val r = if (LOCAL == 1) NONE else recOf(id)
    val a = prepAnswer(i, p)
    val cleaned = intents.get(p).exclude(Set(id)).filter(j => OWNA == 1 and x.abl.contains(j))
    all {
      if (r == COMMITTED) all { localSame, w' = w.set(i, { ...x, st: 2, told: T_COMMITTED }) }
      else if ((r == ABORT_MOVED or r == ABORT_SIB) and REC_MOVED) all { localSame, w' = w.set(i, retried(i, x, id, A_REC)) }
      else if (r != NONE) all { localSame, w' = w.set(i, failed(i, x, T_ABORTED)) }
      else if (DL >= 0 and x.rs and now >= x.t0 + DL) all { localSame, w' = w.set(i, failed(i, x, T_BUSY)) }
      else if (a == A_MOVED) all {
        localSame,
        w' = w.set(i, if (DL < 0 or now >= x.t0 + DL) failed(i, x, T_BUSY)
                      else { ...x, r: cur, k: if (LOCAL == 3) x.k + 1 else x.k, wt: if (cur == x.r) now + 1 else now, rs: false }),
      }
      else if (a == A_OK) all {
        applied' = applied.set(p, id), intents' = intents.set(p, intents.get(p).exclude(cleaned)),
        rec' = if (LOCAL >= 2 and LOCAL_REC) rec.put(id, COMMITTED) else rec,
        loc' = if (LOCAL >= 2 and LOCAL_REC) loc else loc.union(Set(id)),
        cby' = if (DL < 0) cby else cby.set(contOf(i), i),
        w' = w.set(i, { ...x, st: 2, told: T_COMMITTED }),
      }
      else all {
        rec' = if (LOCAL >= 2 and LOCAL_TOMB) rec.put(id, ABORT_CONFLICT) else rec,
        intents' = intents, applied' = applied, loc' = loc, cby' = cby,
        w' = w.set(i, failed(i, x, T_CONFLICT)),
      },
      mv' = mv, running' = running, now' = now,
    }
  }
  action abortLand(id: int, p: int): bool = all {
    recOf(id) >= ABORT_MOVED, intents.get(p).contains(id),
    intents' = intents.set(p, if (ABORT_PREFIX) Set() else intents.get(p).exclude(Set(id))),
    mv' = mv, rec' = rec, running' = running, applied' = applied, w' = w, keepTime,
  }
  action phase2(id: int, p: int): bool = all {
    recOf(id) == COMMITTED, intents.get(p).contains(id),
    applied' = applied.set(p, id), intents' = intents.set(p, intents.get(p).exclude(Set(id))),
    mv' = mv, rec' = rec, running' = running, w' = w, keepTime,
  }
  action abortLandAny(p: int): bool = { nondet id = intents.get(p).oneOf() abortLand(id, p) }
  action phase2Any(p: int): bool = { nondet id = intents.get(p).oneOf() phase2(id, p) }
  action decideAny(i: int): bool = { nondet why = Set(A_OK, A_MOVED, A_CONFLICT, A_OWN, A_SIB).oneOf() decide(i, why) }

  action step = {
    nondet i = WS.oneOf()
    nondet p = PARTS.oneOf()
    nondet r = Set(0, 1).oneOf()
    any { moveStart, moveEnd, resend(r), tick, begin(i), local(i), prep(i, p), decideAny(i), abortLandAny(p), phase2Any(p) }
  }

  // ---- 不変条件 ----
  def quiet: bool = PARTS.forall(p => intents.get(p) == Set())
  def toldCommitted(c: int): bool = WS.exists(i => contOf(i) == c and w.get(i).told == T_COMMITTED)
  val writeOnce = Set(1, 2).forall(c => committedOf(c).size() <= 1)
  val noLostAck = Set(1, 2).forall(c => (quiet and toldCommitted(c)) implies committedOf(c).exists(j => partsOfCont(c).forall(p => applied.get(p) == j)))
  val noForeignApply = PARTS.forall(p => applied.get(p) < 0 or isCommitted(applied.get(p)))
  val noWrongRefusal = WS.forall(i => not(w.get(i).wd))
  val refusalFinal = WS.forall(i => (w.get(i).told == T_CONFLICT or w.get(i).told == T_ABORTED) implies committedOf(contOf(i)) == Set())
  val noWrongBusy = WS.forall(i => not(w.get(i).wb))
  def standsOf(i: int): bool = w.get(i).told == T_BUSY implies (not(w.get(i).wbc) and not(w.get(i).bz.contains(cby.get(contOf(i)))))
  val busyStands = WS.forall(i => standsOf(i))
  val busyStandsResend = standsOf(2)
  // SQLITE_BUSY を、続きの試みがもう確定した後に答えない (並んで走る形でも、同じ刻みの形でも言える部分)
  val busyNotAfterCommit = WS.forall(i => not(w.get(i).wbc))
  val noRouteFailure = WS.forall(i => w.get(i).told != T_CONFLICT and w.get(i).told != T_ABORTED)
  val noCap = WS.forall(i => not(w.get(i).cap))
  val idSafe = and { writeOnce, noLostAck, noForeignApply }
  val idGreen = and { idSafe, noWrongRefusal, noRouteFailure }
  val idGreenSeq = and { idGreen, noWrongBusy }
  // 決めた規則の性質。送り直しが答えの後なら M23p の noWrongBusy まで、並んで走るなら、送り直しの答えの busyStands まで
  val seqGreen = and { idGreenSeq, refusalFinal, busyStands, noCap }
  val resendGreen = and { idGreen, refusalFinal, busyStandsResend, busyNotAfterCommit, noCap }
  // 中身の違う続きがある舞台。続き 2 が続き 1 の intent か版で断られるのは、普通の競合である (noRouteFailure は見ない)。
  // M23p の noWrongRefusal も見ない: 続き 2 が確定した後、続き 1 の一方の実行が競合で断られるとき、もう一方の実行がまだ走っていれば、
  // それも確定し得ないのに、M23p の形は誤りに数える。失敗の答えは、結果で見る refusalFinal で見る
  val contGreen = and { idSafe, refusalFinal, noCap }
  val contGreenPar = and { contGreen, busyStandsResend, busyNotAfterCommit }

  // ---- witness ----
  // Worker 1 がやり直した試みで確定した後、送り直しの Worker 2 も、確定と答える
  val witnessResendCommitted = not(w.get(1).k >= 1 and w.get(1).told == T_COMMITTED and w.get(2).told == T_COMMITTED)
  // 送り直しが、anchor の記録で、範囲の移動で中止した試みを越えて (REC_MOVED)、確定と答える
  val witnessResendStepped = not(w.get(2).k >= 1 and w.get(2).told == T_COMMITTED and w.get(2).abl.exists(j => wOfKey(j) == 0 and recOf(j) == ABORT_MOVED))
  // 送り直しの試みが、Worker 1 の決まっていない試みに当たって断り (ORDER = 1)、その決着を待ってから、確定と答える
  val witnessSiblingWait = not(rec.keys().exists(j => wOfKey(j) == 2 and rec.get(j) == ABORT_SIB) and w.get(2).told == T_COMMITTED)
  // Worker 1 が期限に SQLITE_BUSY を答え、並んで走る送り直しが、その後で確定する (busyStands が Worker 1 で破れる形)
  val witnessBusyThenResendCommits = not(w.get(1).told == T_BUSY and w.get(2).told == T_COMMITTED and w.get(1).bz.contains(2))
  // 元の実行が SQLITE_BUSY を答えた後に始めた送り直しが、確定する (広げた時刻の場面で、答えの後の送り直しが BUSY の後にも届くこと)
  val witnessResendAfterBusy = not(w.get(1).told == T_BUSY and w.get(2).told == T_COMMITTED and RESEND == 1)
  // Worker 1 が 1 シャードの確定で確定し (2PC の決着は ph = 1 のまま答える)、範囲の移動の後の範囲表を持つ送り直しが、確定と答える
  val witnessLocalThenResend = not(w.get(1).told == T_COMMITTED and w.get(1).ph == 0 and w.get(2).told == T_COMMITTED and w.get(2).r == 1)
  // 参加者でない home を anchor にした 2PC が確定する (Worker 1 の最後の試みが 2PC で、home は参加者の持ち主でない)
  val witnessHomeOutside = not(w.get(1).told == T_COMMITTED and w.get(1).ph == 1 and partsOf(1).forall(p => ownerOf(p, w.get(1).r) != anchorOf(1, w.get(1))))
  // 1 シャードの確定が競合で断られ、その後の送り直しも、同じ失敗を答える (中止の記録)
  val witnessLocalRefusedTwice = not(w.get(1).told == T_CONFLICT and w.get(1).ph == 0 and w.get(2).told == T_ABORTED)
  // 中身の違う 2 つの続きの一方が確定し、もう一方が競合で断られる (M17 の witnessOneCommittedOneRefused)
  val witnessOneContinuation = not(w.get(1).told == T_COMMITTED and w.get(3).told == T_CONFLICT)

  // ---- 活性 ----
  val vars = (mv, rec, running, intents, applied, w, now, cby, loc)
  temporal fairness = and {
    weakFair(tick, vars), weakFair(moveEnd, vars),
    weakFair(begin(1), vars), weakFair(begin(2), vars), weakFair(begin(3), vars), weakFair(local(1), vars), weakFair(local(2), vars),
    weakFair(prep(1, 1), vars), weakFair(prep(1, 2), vars), weakFair(prep(2, 1), vars), weakFair(prep(2, 2), vars),
    weakFair(prep(3, 1), vars), weakFair(prep(3, 2), vars),
    weakFair(decideAny(1), vars), weakFair(decideAny(2), vars), weakFair(decideAny(3), vars),
    weakFair(abortLandAny(1), vars), weakFair(abortLandAny(2), vars), weakFair(phase2Any(1), vars), weakFair(phase2Any(2), vars),
  }
  temporal waitEnds = fairness implies and {
    always(w.get(1).st == 1 implies eventually(w.get(1).st == 2)),
    always(w.get(2).st == 1 implies eventually(w.get(2).st == 2)),
    always(w.get(3).st == 1 implies eventually(w.get(3).st == 2)),
  }
}

// ---- 写しの確かめ: 時刻なし、M23p の ID (範囲表 r と回数、1 つの anchor)。M23p のインスタンスと同じ状態数になる ---------------------
module m23q_calib_alone {
  import m23q_core(FP = 1, MARK = 0, ANCHOR = 2, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = false, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 0, CONT2 = false, DL = -1, MAXT = 0, KMAX = 3, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
module m23q_calib_today {
  import m23q_core(FP = 1, MARK = 0, ANCHOR = 2, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = false, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 2, CONT2 = false, DL = -1, MAXT = 0, KMAX = 3, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
module m23q_calib_cont {
  import m23q_core(FP = 1, MARK = 0, ANCHOR = 2, OWNC = true, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 2, CONT2 = false, DL = -1, MAXT = 0, KMAX = 3, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
module m23q_calib_cont_seq {
  import m23q_core(FP = 1, MARK = 0, ANCHOR = 2, OWNC = true, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = false, DL = -1, MAXT = 0, KMAX = 3, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}

// ---- 時刻のある形 (DL = 2 刻み、時刻は 0〜3) ---------------------------------------------------------------------------------------
//
// 案 A (決めた規則の候補。持ち主の判断が要る): 取引の記録のシャード (home) を、取引に 1 つに決める。
//   ID は「取引の ID # 続きの指紋 # 試みの回数」(FP = 2、MARK = 0)。どの実行のどの試みも、home を anchor にする (ANCHOR = 1。
//   モデルでは、動かない P)。home は、範囲の移動で中止した記録の鍵の COMMIT に、やり直せる断りを答える (REC_MOVED)。
//   送り直しは、試み 0 から、home の記録をたどって、続きの次の試みの番号を知る (記録は 1 つの home にあるので、全部の実行が、
//   1 つの試みの列を分け合う)。参加者は、いまのまま (OWNC なし)。同じ鍵の実行は 1 つずつ (M17 の SERIALIZE。いまのまま)
// 案 B (比べた案): 参加者が続きの別の試みを見分ける。
//   ID は「取引の ID # 続きの指紋 # 実行ごとの印と回数」(FP = 2、MARK = 2)。anchor は、いまのとおり参加者から選ぶ (ANCHOR = 0)。
//   参加者は OWNC で、決まっていない別の試みには wait-die (ORDER = 1)。REC_MOVED は要らない (鍵が実行ごとに違う)

// ---- 案 A ----
// 答えの後の送り直し (応答を失った利用者)
module m23q_green_seq {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
  // Worker 1 の試み 0 は Q に (not owner)、試み 1 は受け取り中の R に断られ、次の刻みの試み 2 が確定する。応答を失い、Worker 2 が、
  // 古い範囲表 Q で送り直す。Worker 2 は試み 0 から、home (P) の記録をたどり、移動の中止を 2 つ越えて、確定の記録を答える
  run resendStepsTest =
    init.then(moveStart)
        .then(begin(1)).then(prep(1, 1)).then(prep(1, 2)).then(decide(1, A_MOVED))     // Q は not owner。新しい範囲表で、すぐにやり直す
        .then(begin(1)).then(prep(1, 1)).then(prep(1, 2)).then(decide(1, A_MOVED))     // R は受け取り中。次の刻みまで待つ
        .expect(w.get(1).wt == 1 and rec.get(11000) == ABORT_MOVED and rec.get(11001) == ABORT_MOVED)
        .then(abortLand(11001, 1)).then(tick).then(moveEnd)
        .then(begin(1)).then(prep(1, 1)).then(prep(1, 2)).then(decide(1, A_OK))
        .then(phase2(11002, 1)).then(phase2(11002, 2))
        .expect(w.get(1).told == T_COMMITTED and quiet)
        .then(resend(0))
        .then(begin(2)).then(begin(2))                                                // 記録 11000 と 11001 は移動の中止: 次の番号へ
        .expect(w.get(2).k == 2 and w.get(2).st == 1)
        .then(begin(2))                                                               // 記録 11002 は確定
        .expect(w.get(2).told == T_COMMITTED and seqGreen)
}
// 同じ規則で、時刻を 0〜5 に広げる (既定の 0〜3 では、送り直しは刻み 1 までに始まるので、元の実行の SQLITE_BUSY と、刻み 2 より後の
// 確定の後の送り直しを、ここで見る)
module m23q_green_seq_wide {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = false, DL = 2, MAXT = 5, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
module m23q_green_wide {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 3, CONT2 = false, DL = 2, MAXT = 5, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
module m23q_green_cont2_seq_wide {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = true, DL = 2, MAXT = 5, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
// 赤: 記録をたどる 1 歩ごとに期限を見る (同じ刻みの送り直しで、後の試みが確定した後に、SQLITE_BUSY を答える)
module m23q_red_rec_deadline {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 2, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = true, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
// 元の COMMIT より後の刻みに始まり、並んで走る送り直し
module m23q_green {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 3, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
// 同じ刻みに始まってもよい送り直し (限界を見る)
module m23q_green_same_tick {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 2, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
// 中身の違う続き (M17 の場面) と、送り直し
module m23q_green_cont2 {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 3, CONT2 = true, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
module m23q_green_cont2_seq {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = true, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
// 赤: 案 A から、条件を 1 つずつ外す
// anchor を、いまのとおり参加者から選ぶ (範囲表で替わる)。送り直しの anchor に、確定した試みの記録がない
module m23q_red_anchor_moves {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 0, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
// REC_MOVED がない。送り直しの試み 0 に、home が、記録した移動の中止を答える (conflict: aborted)
module m23q_red_no_rec {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = false, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
// ID が、範囲表に依る中身を含む (FP = 1)。範囲表の違う送り直しの鍵に記録がなく、確定した試みの版と競合する
module m23q_red_fp_routing {
  import m23q_core(FP = 1, MARK = 0, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
// 試みの印が実行ごとに違う (MARK = 2)。送り直しが記録に当たらない
module m23q_red_unique {
  import m23q_core(FP = 2, MARK = 2, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
module m23q_red_unique_cont2 {
  import m23q_core(FP = 2, MARK = 2, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = true, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}

// ---- 1 シャードの確定と、参加者でない home (2026-11-24。案 A の残り) -----------------------------------------------------------------
//
// 続き 1 の参加者を 1 つにする (SINGLE)。案 A (LOCAL = 2) は、その参加者の持ち主が home なら 1 シャードの確定で、そうでなければ、home を
// anchor にした 2PC で確定する。どちらの形の試みも、同じ鍵の列 (取引の ID # 続きの指紋 # 試みの回数) を home の記録で分け合う。

// home は P、続き 1 は x2 だけを書く: home は、どの範囲表でも参加者でない。どの試みも、P を anchor にした 2PC である
module m23q_out_seq {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false,
                   SINGLE = 2, LOCAL = 2, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
module m23q_out {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 3, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false,
                   SINGLE = 2, LOCAL = 2, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
module m23q_out_cont2 {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 3, CONT2 = true, DL = 2, MAXT = 3, KMAX = 8, RECDL = false,
                   SINGLE = 2, LOCAL = 2, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
// home は Q、続き 1 は x2 だけを書く: 移動の前の範囲表では 1 シャードの確定、後の範囲表では、Q を anchor にした 2PC (参加者は R)
module m23q_local_seq {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 3, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false,
                   SINGLE = 2, LOCAL = 2, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
  // Worker 1 が、移動の前に、home (Q) の 1 シャードの確定で確定する。応答を失い、移動の後の範囲表の Worker 2 が送り直す。Worker 2 の
  // 試み 0 は、Q を anchor にした 2PC の形で届き、Q は、1 シャードの確定が残した鍵 21000 の確定の記録を答える (R へは何も送らない)
  run localResendTest =
    init.then(local(1))
        .expect(w.get(1).told == T_COMMITTED and rec.get(21000) == COMMITTED and applied.get(2) == 21000)
        .then(moveStart).then(moveEnd)
        .then(resend(1)).then(begin(2))
        .expect(w.get(2).told == T_COMMITTED and seqGreen)
  // 移動の途中の 1 シャードの確定は断られ、記録を残さない。Worker 1 は、範囲表を取り替え、同じ番号 0 で、Q を anchor にした 2PC を送る。
  // R は受け取り中で断り、Q は移動の中止を記録する。次の刻みの試み 1 が確定する。古い範囲表の送り直しは、1 シャードの形で Q に届き、
  // 記録 21000 (移動の中止) で次の番号へ進み、2PC の形で届いた試み 1 に、Q が記録 21001 (確定) を答える
  run localMovedTest =
    init.then(moveStart).then(local(1))
        .expect(w.get(1).st == 1 and w.get(1).k == 0 and w.get(1).r == 1 and rec.keys() == Set())
        .then(begin(1)).then(prep(1, 2)).then(decide(1, A_MOVED))
        .expect(rec.get(21000) == ABORT_MOVED and w.get(1).k == 1)
        .then(tick).then(moveEnd)
        .then(begin(1)).then(prep(1, 2)).then(decide(1, A_OK)).then(phase2(21001, 2))
        .then(resend(0)).then(local(2))
        .expect(w.get(2).k == 1 and w.get(2).r == 1 and w.get(2).st == 1)                // 記録 21000 は移動の中止: 範囲表を取り替えて次の番号へ
        .then(begin(2))                                                               // 記録 21001 は確定
        .expect(w.get(2).told == T_COMMITTED and seqGreen)
}
module m23q_local {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 3, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 3, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false,
                   SINGLE = 2, LOCAL = 2, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
module m23q_local_same_tick {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 3, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 2, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false,
                   SINGLE = 2, LOCAL = 2, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
module m23q_local_cont2 {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 3, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 3, CONT2 = true, DL = 2, MAXT = 3, KMAX = 8, RECDL = false,
                   SINGLE = 2, LOCAL = 2, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
module m23q_local_seq_wide {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 3, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = false, DL = 2, MAXT = 5, KMAX = 8, RECDL = false,
                   SINGLE = 2, LOCAL = 2, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
// home は P、続き 1 は x1 だけを書く: いつも home での 1 シャードの確定。続き 2 (両方の行を書く 2PC) の intent に当たって断られる
module m23q_local_p_cont2_seq {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = true, DL = 2, MAXT = 3, KMAX = 8, RECDL = false,
                   SINGLE = 1, LOCAL = 2, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
  // 続き 2 の試み 0 が x1 に intent を置く。続き 1 の 1 シャードの確定は、その intent で断られ、中止を記録する。続き 2 の試み 0 は、移動で
  // 中止になり、intent は消える。続き 1 の送り直しは、記録した中止を答える (記録がなければ、確かめを通って確定する)
  run localRefusedTest =
    init.then(begin(3)).then(prep(3, 1)).then(local(1))
        .expect(w.get(1).told == T_CONFLICT and rec.get(11000) == ABORT_CONFLICT)
        .then(moveStart).then(prep(3, 2)).then(decide(3, A_MOVED)).then(abortLand(12000, 1))
        .then(resend(0)).then(local(2))
        .expect(w.get(2).told == T_ABORTED and contGreen)
}
module m23q_local_p_cont2 {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 3, CONT2 = true, DL = 2, MAXT = 3, KMAX = 8, RECDL = false,
                   SINGLE = 1, LOCAL = 2, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
// 続きごとに home が違う (HOME3)。home を、取引が最初にシャードに触れた後の baton に載せる形では、何も触れていない baton から分かれた
// 2 つの続きが、別の home を持ち得る。記録の鍵は続きごとなので、2 つの続きの記録は、もともと交わらない
module m23q_green_cont2_homes {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 3, CONT2 = true, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 2, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 2).*
}
module m23q_green_cont2_homes_seq {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = true, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 2, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 3).*
}
module m23q_local_cont2_homes {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 3, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 3, CONT2 = true, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 2, LOCAL = 2, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 1).*
}
module m23q_local_p_cont2_homes_seq {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = true, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 1, LOCAL = 2, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 2).*
}
// 赤: 条件を 1 つずつ外す
// 1 シャードの確定が、確定の記録を残さない。移動の後の範囲表の送り直しは、2PC の形で home に届き、記録がなく、確定した版と競合する
module m23q_local_red_no_rec {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 3, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false,
                   SINGLE = 2, LOCAL = 2, LOCAL_REC = false, LOCAL_TOMB = true, HOME3 = 0).*
}
// 1 シャードの確定が、やり直せない断りの記録を残さない。断りの理由だった intent が中止で消えた後、送り直しが確定する
module m23q_local_red_no_tomb {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = true, DL = 2, MAXT = 3, KMAX = 8, RECDL = false,
                   SINGLE = 1, LOCAL = 2, LOCAL_REC = true, LOCAL_TOMB = false, HOME3 = 0).*
}
// 範囲の移動で断られた 1 シャードの確定が、記録のない番号を飛ばして、次の番号へ進む。送り直しが、飛ばした番号で別の試みを始める
module m23q_local_red_skip {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 3, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false,
                   SINGLE = 2, LOCAL = 3, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
// 参加者が home でないときも 1 シャードの確定にする (持ち主が決める案の「いまの穴を残す」ほう)。home の外の確定は、home に記録を残せない
module m23q_local_red_away {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 1, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false,
                   SINGLE = 2, LOCAL = 1, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
// いまの形: 参加者が 1 つなら、いつも 1 シャードの確定で、2PC の ID も記録も使わない。範囲の移動がなくても、送り直しは、自分が確定した
// 版と競合する
module m23q_local_today_seq {
  import m23q_core(FP = 0, MARK = 0, ANCHOR = 0, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = false, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false,
                   SINGLE = 2, LOCAL = 1, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
  run todayLocalTest =
    init.then(local(1)).then(resend(0)).then(local(2))
        .expect(mv == 0 and w.get(1).told == T_COMMITTED and w.get(2).told == T_CONFLICT and not(noWrongRefusal))
}
// いまの形で、中身の違う続き: 断られた 1 シャードの確定が、送り直しで確定する (続き 2 の intent が、移動の中止で消えた後)
module m23q_local_today_cont2_seq {
  import m23q_core(FP = 0, MARK = 0, ANCHOR = 0, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = false, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = true, DL = 2, MAXT = 3, KMAX = 8, RECDL = false,
                   SINGLE = 1, LOCAL = 1, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}

// ---- いまの形 (時刻のある形) ----
module m23q_today_seq {
  import m23q_core(FP = 0, MARK = 0, ANCHOR = 0, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = false, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
  // 同じ順序で、いまの形。Worker 2 の試み 0 は、範囲表 Q の鍵 (Q の記録 20000) で、記録した移動の中止に当たり、中止と答えられる
  run todayResendTest =
    init.then(moveStart)
        .then(begin(1)).then(prep(1, 1)).then(prep(1, 2)).then(decide(1, A_MOVED))
        .then(begin(1)).then(prep(1, 1)).then(prep(1, 2)).then(decide(1, A_MOVED))
        .then(abortLand(31101, 1)).then(tick).then(moveEnd)
        .then(begin(1)).then(prep(1, 1)).then(prep(1, 2)).then(decide(1, A_OK))
        .then(phase2(31102, 1)).then(phase2(31102, 2))
        .then(resend(0)).then(begin(2))
        .expect(w.get(2).told == T_ABORTED and not(noWrongRefusal))
}
module m23q_today_cont2_seq {
  import m23q_core(FP = 0, MARK = 0, ANCHOR = 0, OWNC = false, SIB_TXN = false, ORDER = 0, REC_MOVED = false, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = true, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}

// ---- 案 B ----
module m23q_parts_seq {
  import m23q_core(FP = 2, MARK = 2, ANCHOR = 0, OWNC = true, SIB_TXN = false, ORDER = 1, REC_MOVED = false, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
module m23q_parts {
  import m23q_core(FP = 2, MARK = 2, ANCHOR = 0, OWNC = true, SIB_TXN = false, ORDER = 1, REC_MOVED = false, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 3, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
// 中身の違う続き。失敗の答えが、後の送り直しで覆る (失敗した続きの痕が、どこにも残らない)
module m23q_parts_cont2_seq {
  import m23q_core(FP = 2, MARK = 2, ANCHOR = 0, OWNC = true, SIB_TXN = false, ORDER = 1, REC_MOVED = false, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = true, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
// 赤: 案 B から、条件を 1 つずつ外す
module m23q_parts_red_wait {               // ORDER = 0 (M23p の「決まるまで待つ」): 2 つの実行の試みが、互いの参加者で待ち合う
  import m23q_core(FP = 2, MARK = 2, ANCHOR = 0, OWNC = true, SIB_TXN = false, ORDER = 0, REC_MOVED = false, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 3, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
module m23q_parts_red_sib_conflict {       // ORDER = 2: 決まっていない別の試みを、競合として断る
  import m23q_core(FP = 2, MARK = 2, ANCHOR = 0, OWNC = true, SIB_TXN = false, ORDER = 2, REC_MOVED = false, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 3, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
module m23q_parts_red_sib_txn {            // 取引の ID だけで見分ける: 続き 2 が、続き 1 の版を自分のものとして、確定と答える
  import m23q_core(FP = 2, MARK = 2, ANCHOR = 0, OWNC = true, SIB_TXN = true, ORDER = 1, REC_MOVED = false, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 0, CONT2 = true, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
module m23q_parts_red_no_ownc {            // 見分けない
  import m23q_core(FP = 2, MARK = 2, ANCHOR = 0, OWNC = false, SIB_TXN = false, ORDER = 1, REC_MOVED = false, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
module m23q_parts_red_fp_routing {         // ID に続きの指紋がない (いまの形の指紋)。見分けられない
  import m23q_core(FP = 0, MARK = 2, ANCHOR = 0, OWNC = true, SIB_TXN = false, ORDER = 1, REC_MOVED = false, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
module m23q_parts_red_own_count {          // 印を回数だけにする (送り直しは 0 から)。REC_MOVED なしでは、記録した中止に当たる
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 0, OWNC = true, SIB_TXN = false, ORDER = 1, REC_MOVED = false, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
// M23p の提案 (OWNC と REC_MOVED) を、続きの指紋と回数の ID で (印を回数にした案 B)
module m23q_parts_count {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 0, OWNC = true, SIB_TXN = false, ORDER = 1, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 3, CONT2 = false, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
module m23q_parts_count_cont2_seq {
  import m23q_core(FP = 2, MARK = 0, ANCHOR = 0, OWNC = true, SIB_TXN = false, ORDER = 1, REC_MOVED = true, OWNA = 1,
                   ABORT_PREFIX = false, RESEND = 1, CONT2 = true, DL = 2, MAXT = 3, KMAX = 8, RECDL = false, SINGLE = 0, LOCAL = 0, LOCAL_REC = true, LOCAL_TOMB = true, HOME3 = 0).*
}
