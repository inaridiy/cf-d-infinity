// -*- mode: Bluespec; -*-
// M23k: 取引が溜めた書き込みと savepoint を、範囲の移動をまたいで、いまの持ち主へ分け直す (未解決の問題 37 の続き。Worker 側の残り)
//
// 2026-11-17 に書いた。実装より先に書いたモデルである。設計は docs/design-refresh-across-move.md の「Worker 側の残り (2026-11-17)」にある。
//
// 背景。取引の書き込みは、COMMIT まで Worker に溜まる (src/client/db.ts の Txn.writes)。溜める鍵は、文を答えたシャードである
// (Txn.buffer(shard, change))。不変条件 A の実装は、読んだ範囲を、確かめと確定に送るときに、いまの持ち主へ分け直す (rehomeSpans) が、
// 溜めた書き込みは分け直さない。取引の範囲表を取り替えるとき (Txn.follow) に、書いた行が動いていれば、競合で断る (Txn.assertInPlace)。
// そのため、書いた行が分割で動くと、誰もその行を書いていなくても、取引は「rows this transaction wrote moved」で失敗する
// (test/open/rebuild-across-split.test.ts、未解決の問題 57)。baton で組み立て直した取引 (Txn.load) は、follow を通らずに、いまの
// 範囲表を持つので、断らずに、新しい持ち主へ送る文の overlay から、自分の書き込みを落とす (test/open/baton-own-write-across-split.test.ts、
// 未解決の問題 49)。
//
// 決めた規則 (条件 3 つの積。赤は 1 つずつ外す)。
//   KEYS         溜めた書き込みは、行ごとに 1 つだけ持つ (鍵に、シャードを入れない)。宛先は、使うたびに、その使いの範囲表で、行の
//                token から引く。文の overlay は、文の試みのスナップショットで (不変条件 A)、確定の参加者は、確定の試みのスナップショット
//                (取引の範囲表) で決める。savepoint の写しと baton の書き出しも、行ごとの集まりを写すだけで、範囲表を持たない。
//                取り替えたときに分け直す手は、どこにもない。だから、取り替えた後に届いた応答の書き込みも、savepoint へ巻き戻した
//                書き込みも、組み立て直した取引の書き込みも、同じ規則で宛先が決まる。
//                  1  決めた形
//                  0  赤: いまのコード。シャードごとに持ち、取り替えるとき、書いた行が動いていれば競合で断る (baton の組み立て直しは断らない)
//                  2  赤: シャードごとに持ち、確定のときだけ分け直す (読んだ範囲と同じ rehome)。文の overlay は、溜めたシャードのもの
//                  3  赤: シャードごとに持ち、取り替えるとき (follow) に分け直す。savepoint の写しと、baton の組み立て直し (follow を
//                     通らない) は、分け直さない
//                KEYS が 1 でない形は、不変条件 A の、溜める前の確かめ (BUFFER_CHECK) を持つ。取り替えた後に届いた応答の書き込みは、
//                その確かめが捨てる (外すと m23k_red_no_buffer_check)。決めた形は、その確かめがなくても、応答の書き込みを正しく溜める
//   KEEP_SINCE   分け直した書き込みの確かめの下限 (since。楽観の取引では T) は、変えない。新しい持ち主は、窓が移動をまたげば、前の持ち主に
//                尋ねて確かめる (不変条件 D)。false は、分け直した書き込みを、分け直した時刻から確かめる (新しい持ち主で書き直す形)。
//   OWN_ABORTED  範囲の移動で断られた確定をやり直すとき、やり直しの prepare は、同じ取引の、中止と決まった前の試みの intent を、競合に
//                数えない (M24d の OWN_ABORTED と同じ規則)。anchor は、中止を記録すると Worker にすぐ答え、参加者の intent を消す abort は
//                後から届く (kernel.ts の decideAbort)。やり直しは中身が違うので、別の 2PC の ID になり、validate は、ID の違う intent を
//                別の取引のものとして断る。前の試みの intent は、行と一緒に、範囲の移動で新しい持ち主へ運ばれることもある。
//
// シャードの約束 (このモデルの前提。M23、M23b、M23c が確かめる)。持ち主は、時刻 T の読みに、移動をまたいでも T の値で答え (前の持ち主に
// 尋ねる)、確定の検証の窓 (since, ∞) が移動をまたげば、前の持ち主の記録も合わせて確かめる。OLD_SHARD は、いまのシャードで、受け持ち始めた
// 時刻より前の T の読みと、下限の確かめを断る。
//
// 舞台。シャード A と B、行 1 と 2 (最初は両方 A か、1 が A で 2 が B)。行は 1 つずつ、もう一方のシャードへ動く (移動は 1 手。時計を
// 1 つ進める)。別の接続の autocommit の書き込みが、intent のない行を、1 増やして確定する。取引は楽観の取引 1 件で、T は始めの時刻である。
// 文は「行 r を 1 増やす」で、行を r の持ち主に、自分の書き込みを overlay に付けて読み、答えに 1 を足した値を溜める。SAVEPOINT と
// ROLLBACK TO を 1 回ずつ使える。取引の範囲表は、文が NotOwner で断られたとき (reroute)、ほかの道 (T を進める確かめ、計画の途中の読み。
// swapOther) で、確定が断られたとき (adopt) に取り替わる。baton の組み立て直し (reload) は、follow を通らずに、いまの範囲表を持つ。
// 確定は、参加者ごとの prepare と、anchor の決着 (decide) と、後から届く abort (clear) に分けた。
//
// invariant
//   ownWritesSeen       文の答えは、T の値に、取引のいまの書き込みを重ねたものである (SQLite で、同じ接続の書き込みが見えること)
//   writeOnce           確定したとき、取引が書いた行のどれにも、取引の書き込みがちょうど 1 つあり、その値は、T の値に取引の増分を足したもの
//                       である。巻き戻した書き込みは、確定しない (失われる書き込みも、2 度の書き込みもない)
//   serializable        確定した取引の書いた行は、T より後に別の接続に書かれていない (失われた更新がない)
//   failsOnlyOnConflict 取引が失敗するのは、別の接続が、取引の書いた行を T より後に書いたときだけである (分割だけでは失敗しない)
//   boundedRetries      確定をやり直す回数は、移動の数以下である
// temporal
//   txnEnds             COMMIT を送った取引は、いつか確定するか失敗する
module m23k_core {
  // ---- 規則の条件 ----
  const KEYS: int
  const KEEP_SINCE: bool
  const OWN_ABORTED: bool
  const OLD_SHARD: bool
  // ---- 場面 ----
  const LAYS: Set[int]          // 0: 行 1 と 2 を A に。1: 行 1 を A、行 2 を B に
  const MOVES_N: int
  const OTHERS_N: int
  const STMTS_N: int
  const SAVEPOINT: bool
  const RELOADS_N: int
  const SWAPS: bool             // ほかの道でも、取引の範囲表が取り替わる
  // 不変条件 A の、溜める前の確かめ (Txn.wrote の assertCurrent)。応答を待つ間に取引の範囲表が試みのものから替わっていたら、溜めずに
  // 試みを捨てる。シャードごとに溜める形 (KEYS が 1 でない) では、これがないと、溜める鍵が手放したシャードになる。行ごとに溜める形には
  // 要らない (false で確かめる。あっても安全である)
  const BUFFER_CHECK: bool

  pure val A = 1
  pure val B = 2
  pure val SHARDS = Set(1, 2)
  pure val ROWS = Set(1, 2)
  pure val KEYSET = Set(0, 1, 2)  // 溜めた書き込みの鍵。0 は行ごとの 1 つ (KEYS = 1)、1 と 2 は溜めたシャード (KEYS が 1 でないとき)
  // 文の要求
  pure val Q_NONE = 0
  pure val Q_UNSENT = 1
  pure val Q_FLIGHT = 2
  pure val Q_SERVED = 3
  pure val K_ANSWER = 1
  pure val K_NOTOWNER = 2
  pure val K_TOOOLD = 3
  // 確定の試みの、参加者の答え
  pure val P_NONE = 0
  pure val P_ASKED = 1
  pure val P_OK = 2
  pure val P_NOTOWNER = 3
  pure val P_FINAL = 4
  // 取引
  pure val RUNNING = 0
  pure val COMMITTED = 1
  pure val FAILED = 2
  // 確定の段
  pure val C_IDLE = 0
  pure val C_PREP = 1
  pure val C_REFUSED = 2
  // 失敗の理由
  pure val WHY_CONFLICT = 1     // 別の接続が、取引の書いた行を T より後に書いた (移動がなくても同じ)
  pure val WHY_MOVED = 2        // 書いた行が動いた (いまのコードの follow の競合)
  pure val WHY_OWN = 3          // 自分の、中止した試みの intent
  pure val WHY_TOOOLD = 4       // いまのシャードが、受け持ち始めた時刻より前の T を断った

  type Ws = {
    wv: (int, int) -> int,      // (鍵, 行) -> 溜めた値 (-1 なし)
    src: int -> int,            // 行 -> その行の最後の書き込みの文を答えたシャード (ghost。KEEP_SINCE の赤だけが使う)
    want: int -> int,           // 行 -> いまの書き込みの集まりにある、取引の増分 (ghost)
  }
  type Entry = { s: int, r: int, v: int, since: int, from: int }
  type Stmt = { st: int, r: int, ps: int, d: int, ov: int, kind: int, ans: int }
  type Txn = {
    st: int, why: int,
    T: int,
    cat: int,                   // 取引の範囲表の版
    ws: Ws, sp: Ws, spSt: int,  // いまの書き込みと、savepoint の写し (spSt: 0 まだ、1 取った、2 巻き戻した)
    stmts: int, reloads: int,
    q: Stmt,                    // 実行中の文 (要求は 1 つ)
    issued: bool,               // 利用者が COMMIT を送った
    cph: int,
    ent: Set[Entry],            // 確定の試みの書き込み
    part: int -> int,           // シャード -> 答え
    pwhy: int -> int,           // シャード -> 断った理由
    left: Set[int],             // 中止した試みの intent が、まだ残っている行 (行と一緒に動く)
    retries: int,
    // ghost
    lostOwn: bool,              // 文の答えに、取引のいまの書き込みが重なっていなかった
    badWrite: bool,             // 確定した書き込みが、書き込みの集まりと違った
    lostUpdate: bool,           // 確定した行が、T より後に別の接続に書かれていた
    late: bool,                 // 文の答えを、取引の範囲表が試みのスナップショットから替わった後で受け取った
    rolledAcross: bool,         // ROLLBACK TO で戻した書き込みの行が、溜めた後に動いていた
    cleared: bool,              // やり直しの prepare が、前の試みの intent を消して通った
    carried: bool,              // 前の試みの intent が、範囲の移動で運ばれた
    rehomed: bool,              // 確定した書き込みの持ち主が、その書き込みの文を答えたシャードと違う
  }

  var now: int
  var commits: int -> Set[(int, int)]   // 行 -> (確定の時刻, 値)
  var otimes: int -> Set[int]           // 行 -> 別の接続の確定の時刻
  var route: int -> (int -> int)        // 範囲表の版 -> 行 -> シャード
  var meta: int
  var arr: int -> int                   // 行 -> いまの持ち主が受け持ち始めた時刻 (最初からの持ち主は 0)
  var moves: int
  var others: int
  var w: Txn

  pure def other(s: int): int = 3 - s
  pure def layout(i: int): int -> int = if (i == 0) Map(1 -> A, 2 -> A) else Map(1 -> A, 2 -> B)
  pure val emptyWs: Ws = { wv: tuples(KEYSET, ROWS).mapBy(_ => -1), src: ROWS.mapBy(_ => 0), want: ROWS.mapBy(_ => 0) }
  pure val noStmt: Stmt = { st: Q_NONE, r: 0, ps: 0, d: 0, ov: -1, kind: 0, ans: 0 }

  def owner(r: int): int = route.get(meta).get(r)
  def routeAt(v: int, r: int): int = route.get(v).get(r)
  def valueAt(r: int, t: int): int =
    commits.get(r).fold((-1, 0), (acc, c) => if (c._1 <= t and c._1 > acc._1) c else acc)._2
  def latest(r: int): int = valueAt(r, now)
  /** 溜めた書き込みの鍵。決めた形は行ごとに 1 つ、ほかは溜めたシャード。 */
  pure def keyOf(d: int): int = if (KEYS == 1) 0 else d
  /** シャード d への、行 r の文の overlay。決めた形は、行の書き込み (宛先は、試みのスナップショットで決めてある)。ほかは、d に溜めた書き込み。 */
  def overlayFor(d: int, r: int): int = w.ws.wv.get((keyOf(d), r))
  /** 溜めた書き込みの行が、版 m の範囲表で、溜めたシャードのものでない (いまのコードの assertInPlace)。 */
  def movedWrites(m: int): bool = tuples(SHARDS, ROWS).exists(k => w.ws.wv.get(k) >= 0 and routeAt(m, k._2) != k._1)
  /** KEYS = 3 の分け直し。動いた行の書き込みを、新しい持ち主の鍵へ移す (Map.set なので、そこにある書き込みを上書きする)。 */
  def rekey(wv: (int, int) -> int, m: int): (int, int) -> int =
    tuples(KEYSET, ROWS).mapBy(k =>
      if (k._1 == 0) wv.get(k)
      else if (routeAt(m, k._2) != k._1) -1
      else if (wv.get((other(k._1), k._2)) >= 0) wv.get((other(k._1), k._2))
      else wv.get(k))
  /** 取引の範囲表を、版 m に取り替える (Txn.follow)。 */
  def followed(t: Txn, m: int): Txn =
    if (KEYS == 0 and movedWrites(m)) { ...t, st: FAILED, why: WHY_MOVED }
    else if (KEYS == 3) { ...t, cat: m, ws: { ...t.ws, wv: rekey(t.ws.wv, m) } }
    else { ...t, cat: m }
  /** 文を、取引の範囲表で計画し直す (試みを捨てる)。 */
  def planned(t: Txn, r: int): Stmt = { ...noStmt, st: Q_UNSENT, r: r, ps: t.cat, d: routeAt(t.cat, r) }
  /** 分け直した書き込みの下限。KEEP_SINCE でなければ、宛先が答えたシャードと違う書き込みを、いまの時刻から確かめる。 */
  def sinceOf(s: int, from: int): int = if (KEEP_SINCE or s == from) w.T else now
  /** 確定の試みの書き込み。版 cv の範囲表で宛先を決める (KEYS = 1 と 2)。KEYS = 0 と 3 は、溜めたシャードへ送る。 */
  def entriesAt(cv: int): Set[Entry] =
    tuples(KEYSET, ROWS).filter(k => w.ws.wv.get(k) >= 0).map(k => {
      val from = if (KEYS == 1) w.ws.src.get(k._2) else k._1
      val s = if (KEYS == 1 or KEYS == 2) routeAt(cv, k._2) else k._1
      { s: s, r: k._2, v: w.ws.wv.get(k), since: sinceOf(s, from), from: from }
    })
  /** intent のある行。中止した試みのものと、いまの試みで ok と答えた参加者のもの。 */
  def intents: Set[int] =
    w.left.union(if (w.cph == C_PREP) w.ent.filter(e => w.part.get(e.s) == P_OK).map(e => e.r) else Set())
  def running: bool = w.st == RUNNING

  action initWith(lay: int): bool = all {
    now' = 0, commits' = ROWS.mapBy(_ => Set()), otimes' = ROWS.mapBy(_ => Set()),
    route' = 0.to(MOVES_N).mapBy(_ => layout(lay)), meta' = 0, arr' = ROWS.mapBy(_ => 0), moves' = 0, others' = 0,
    w' = { st: RUNNING, why: 0, T: 0, cat: 0, ws: emptyWs, sp: emptyWs, spSt: 0, stmts: 0, reloads: 0, q: noStmt, issued: false,
           cph: C_IDLE, ent: Set(), part: SHARDS.mapBy(_ => P_NONE), pwhy: SHARDS.mapBy(_ => 0), left: Set(), retries: 0,
           lostOwn: false, badWrite: false, lostUpdate: false, late: false, rolledAcross: false, cleared: false, carried: false,
           rehomed: false },
  }
  action init = { nondet lay = oneOf(LAYS) initWith(lay) }
  action keepWorld = all { now' = now, commits' = commits, otimes' = otimes, route' = route, meta' = meta, arr' = arr, moves' = moves,
                           others' = others }

  // ---- 世界 ----
  // 行 r が、もう一方のシャードへ動く。前の試みの intent も、行と一緒に運ばれる
  action move(r: int): bool = all {
    moves < MOVES_N,
    meta' = meta + 1, route' = route.set(meta + 1, route.get(meta).set(r, other(owner(r)))),
    now' = now + 1, arr' = arr.set(r, now + 1), moves' = moves + 1,
    commits' = commits, otimes' = otimes, others' = others,
    w' = { ...w, carried: w.carried or w.left.contains(r) },
  }
  // 別の接続の autocommit の書き込みが、intent のない行 r を、1 増やして確定する
  action otherWrite(r: int): bool = all {
    others < OTHERS_N, not(intents.contains(r)),
    now' = now + 1, commits' = commits.set(r, commits.get(r).union(Set((now + 1, latest(r) + 1)))),
    otimes' = otimes.set(r, otimes.get(r).union(Set(now + 1))), others' = others + 1,
    route' = route, meta' = meta, arr' = arr, moves' = moves, w' = w,
  }

  // ---- 利用者 ----
  // 文「行 r を 1 増やす」を送る。取引の範囲表で計画する
  action issue(r: int): bool = all {
    running, w.q.st == Q_NONE, not(w.issued), w.stmts < STMTS_N,
    w' = { ...w, q: planned(w, r), stmts: w.stmts + 1 },
    keepWorld,
  }
  action savepoint = all {
    SAVEPOINT, running, w.q.st == Q_NONE, not(w.issued), w.spSt == 0,
    w' = { ...w, sp: w.ws, spSt: 1 },
    keepWorld,
  }
  action rollbackTo = all {
    running, w.q.st == Q_NONE, not(w.issued), w.spSt == 1,
    val across = ROWS.exists(r => w.sp.want.get(r) > 0 and w.sp.src.get(r) != owner(r))
    w' = { ...w, ws: w.sp, spSt: 2, rolledAcross: w.rolledAcross or across },
    keepWorld,
  }
  action issueCommit = all {
    running, w.q.st == Q_NONE, not(w.issued),
    w' = { ...w, issued: true },
    keepWorld,
  }
  // baton の組み立て直し (Txn.load)。いまの範囲表を持つ。follow を通らない
  action reload = all {
    running, w.q.st == Q_NONE, w.cph == C_IDLE, w.reloads < RELOADS_N, w.cat < meta,
    w' = { ...w, cat: meta, reloads: w.reloads + 1 },
    keepWorld,
  }

  // ---- Worker の文 ----
  // 要求を送る。送る前に、取引の範囲表が試みのスナップショットのままかを確かめ、違えば計画し直す (不変条件 A)
  action send = all {
    running, w.q.st == Q_UNSENT,
    w' = if (w.cat != w.q.ps) { ...w, q: planned(w, w.q.r) }
         else { ...w, q: { ...w.q, st: Q_FLIGHT, ov: overlayFor(w.q.d, w.q.r) } },
    keepWorld,
  }
  // シャードが答える (シャードの約束)。持っていなければ NotOwner。いまのシャードは、受け持ち始めた時刻より前の T を断る
  action serve = all {
    w.q.st == Q_FLIGHT,
    val r = w.q.r
    val kind = if (owner(r) != w.q.d) K_NOTOWNER else if (OLD_SHARD and w.T < arr.get(r)) K_TOOOLD else K_ANSWER
    w' = { ...w, q: { ...w.q, st: Q_SERVED, kind: kind, ans: if (w.q.ov >= 0) w.q.ov else valueAt(r, w.T) } },
    keepWorld,
  }
  // 応答を受け取る。NotOwner なら、取引の範囲表がまだ試みのものなら取り替え (reroute)、文を計画し直す。答えなら、1 を足して溜める
  action recv = all {
    running, w.q.st == Q_SERVED,
    val q = w.q
    val r = q.r
    val f = if (w.cat == q.ps) followed(w, meta) else w
    val k = (keyOf(q.d), r)
    w' = if (q.kind == K_NOTOWNER) (if (f.st == FAILED) f else { ...f, q: planned(f, r) })
         else if (q.kind == K_TOOOLD) { ...w, st: FAILED, why: WHY_TOOOLD }
         else if (BUFFER_CHECK and w.cat != q.ps) { ...w, q: planned(w, r) }
         else { ...w, q: noStmt,
                lostOwn: w.lostOwn or q.ans != valueAt(r, w.T) + w.ws.want.get(r),
                late: w.late or w.cat != q.ps,
                ws: { wv: w.ws.wv.set(k, q.ans + 1), src: w.ws.src.set(r, q.d), want: w.ws.want.set(r, w.ws.want.get(r) + 1) } },
    keepWorld,
  }
  // ほかの道 (T を進める確かめが通った、計画の途中の読みが断られた) で、取引の範囲表が取り替わる。いまのコードの確かめは、書いた
  // 行が動いていれば、取り替えずに T を進めないだけにする (Txn.refreshTo の assertInPlace)
  action swapOther = all {
    SWAPS, running, w.cph == C_IDLE, w.cat < meta, not(KEYS == 0 and movedWrites(meta)),
    w' = followed(w, meta),
    keepWorld,
  }

  // ---- 確定 ----
  // 確定の試みを始める。宛先は、取引の範囲表で決める
  action startCommit = all {
    running, w.issued, w.q.st == Q_NONE, w.cph == C_IDLE,
    val ent = entriesAt(w.cat)
    w' = if (ent == Set()) { ...w, st: COMMITTED }
         else { ...w, cph: C_PREP, ent: ent, part: SHARDS.mapBy(s => if (ent.exists(e => e.s == s)) P_ASKED else P_NONE),
                pwhy: SHARDS.mapBy(_ => 0) },
    keepWorld,
  }
  // 参加者 s の prepare。持ち主の確かめ、受け持ち始めた時刻 (いまのシャード)、自分の前の試みの intent、検証の順に見る
  action prep(s: int): bool = all {
    running, w.cph == C_PREP, w.part.get(s) == P_ASKED,
    val mine = w.ent.filter(e => e.s == s)
    val moved = mine.exists(e => owner(e.r) != s)
    val tooOld = OLD_SHARD and mine.exists(e => e.since < arr.get(e.r))
    val own = mine.exists(e => w.left.contains(e.r))
    val conflict = mine.exists(e => otimes.get(e.r).exists(t => t > e.since))
    val out = if (moved) (P_NOTOWNER, 0) else if (tooOld) (P_FINAL, WHY_TOOOLD) else if (own and not(OWN_ABORTED)) (P_FINAL, WHY_OWN)
              else if (conflict) (P_FINAL, WHY_CONFLICT) else (P_OK, 0)
    val clears = not(moved) and not(tooOld) and own and OWN_ABORTED
    w' = { ...w, part: w.part.set(s, out._1), pwhy: w.pwhy.set(s, out._2),
           left: if (clears) w.left.exclude(mine.map(e => e.r)) else w.left,
           cleared: w.cleared or (clears and out._1 == P_OK) },
    keepWorld,
  }
  // anchor の決着。全員が ok なら確定する。やり直せない理由があれば失敗する。範囲の移動だけで断られたら、中止して (ok の参加者の
  // intent は、abort が届くまで残る)、Worker に答える
  action decide = all {
    running, w.cph == C_PREP, SHARDS.forall(s => w.part.get(s) != P_ASKED),
    val oks = w.ent.filter(e => w.part.get(e.s) == P_OK).map(e => e.r)
    val final = SHARDS.filter(s => w.part.get(s) == P_FINAL)
    val refused = SHARDS.exists(s => w.part.get(s) == P_NOTOWNER)
    val c = now + 1
    val bad = ROWS.exists(r => {
      val mine = w.ent.filter(e => e.r == r)
      if (w.ws.want.get(r) > 0) mine.size() != 1 or mine.exists(e => e.v != valueAt(r, w.T) + w.ws.want.get(r)) else mine != Set()
    })
    if (final != Set()) all {
      w' = { ...w, st: FAILED, why: final.fold(0, (a, s) => if (a == 0) w.pwhy.get(s) else a), cph: C_IDLE, left: w.left.union(oks) },
      keepWorld,
    } else if (refused) all {
      w' = { ...w, cph: C_REFUSED, left: w.left.union(oks), retries: w.retries + 1 },
      keepWorld,
    } else all {
      now' = c,
      commits' = ROWS.mapBy(r => commits.get(r).union(w.ent.filter(e => e.r == r).map(e => (c, e.v)))),
      w' = { ...w, st: COMMITTED, cph: C_IDLE,
             badWrite: w.badWrite or bad,
             lostUpdate: w.lostUpdate or w.ent.exists(e => otimes.get(e.r).exists(t => t > w.T)),
             rehomed: w.rehomed or w.ent.exists(e => e.s != e.from) },
      otimes' = otimes, route' = route, meta' = meta, arr' = arr, moves' = moves, others' = others,
    }
  }
  // 範囲の移動で断られた確定をやり直す。より新しい範囲表があれば取り替えて (adopt)、やり直す。なければ、書いた行が、手放した
  // シャードのものとして残っている (assertInPlace の競合)
  action retryCommit = all {
    running, w.cph == C_REFUSED,
    val f = followed(w, meta)
    w' = if (meta > w.cat) (if (f.st == FAILED) f else { ...f, cph: C_IDLE })
         else { ...w, st: FAILED, why: WHY_MOVED },
    keepWorld,
  }
  // 中止した試みの abort が、行 r の intent に届く (行がいまある持ち主で消す)
  action clear(r: int): bool = all {
    w.left.contains(r),
    w' = { ...w, left: w.left.exclude(Set(r)) },
    keepWorld,
  }

  action workerStep = any { send, recv, startCommit, decide, retryCommit }
  action shardStep = any { serve, prep(A), prep(B), clear(1), clear(2) }
  action userStep = any {
    savepoint, rollbackTo, issueCommit, reload, swapOther,
    { nondet r = oneOf(ROWS) issue(r) },
  }
  action step = any {
    workerStep, shardStep, userStep,
    { nondet r = oneOf(ROWS) any { move(r), otherWrite(r) } },
  }

  // ---- 不変条件 ----
  val ownWritesSeen = not(w.lostOwn)
  val writeOnce = not(w.badWrite)
  val serializable = not(w.lostUpdate)
  val failsOnlyOnConflict = w.st != FAILED or w.why == WHY_CONFLICT
  val boundedRetries = w.retries <= MOVES_N
  val rehomeSafe = and { ownWritesSeen, writeOnce, serializable, failsOnlyOnConflict, boundedRetries }
  /** いまのシャードの下で確かめる安全の条件 (置き場所に依らないことは、言えない)。 */
  val rehomeSafeOld = and { ownWritesSeen, writeOnce, serializable, boundedRetries }

  // ---- witness ----
  def committed: bool = w.st == COMMITTED
  // 書いた行が、書いた後に動き、分け直した書き込みで確定する
  val witnessRehomedCommit = not(committed and w.rehomed)
  // 2 つの行の運命が違う (片方は動き、片方は動かない)。2 つのシャードで確定する
  val witnessTwoFates = not(committed and w.rehomed and w.ent.map(e => e.s).size() == 2 and w.ent.exists(e => e.s == e.from))
  // 取り替えた後に届いた応答の書き込みで、確定する
  val witnessLateCommit = not(committed and w.late and w.rehomed)
  // ROLLBACK TO で戻した書き込みの行が動いていて、確定する
  val witnessRollbackAcross = not(committed and w.rolledAcross and w.spSt == 2)
  // 範囲の移動で断られた確定を、前の試みの intent を消してやり直し、確定する
  val witnessOwnCleared = not(committed and w.cleared)
  // 前の試みの intent が、範囲の移動で運ばれた後で、確定する
  val witnessCarried = not(committed and w.carried)
  // baton の組み立て直しの後で、動いた行の書き込みで確定する
  val witnessReload = not(committed and w.reloads > 0 and w.rehomed)
  // 別の接続が、T より後、行が動く前に、前の持ち主で書いた。新しい持ち主の検証が見つけて、取引は競合で失敗する
  val witnessConflictAcross = not(w.st == FAILED and w.why == WHY_CONFLICT
                                  and ROWS.exists(r => arr.get(r) > 0 and otimes.get(r).exists(t => t > w.T and t < arr.get(r))
                                                       and w.ws.want.get(r) > 0))

  // ---- 活性 ----
  val vars = (now, commits, otimes, route, meta, arr, moves, others, w)
  temporal fairness = weakFair(workerStep, vars) and weakFair(shardStep, vars)
  temporal txnEnds = fairness implies always(w.issued implies eventually(w.st != RUNNING))
}

// ---- 決めた規則 (緑) ----------------------------------------------------------------------------------------------------------

// 決めた規則。行 2 つ、移動 2 回、別の接続の書き込み 1 回、文 2 つ、savepoint、baton の組み立て直し 1 回
module m23k_green {
  import m23k_core(KEYS = 1, KEEP_SINCE = true, OWN_ABORTED = true, OLD_SHARD = false, LAYS = Set(0, 1), MOVES_N = 2, OTHERS_N = 1,
                   STMTS_N = 2, SAVEPOINT = true, RELOADS_N = 1, BUFFER_CHECK = false, SWAPS = true).*
  // 問題 57 の形。行 1 を書いた後に、行 1 が B へ動き、取引は B で確定する
  run rehomeTest =
    initWith(0).then(issue(1)).then(send).then(serve).then(recv)
        .then(move(1))
        .then(issue(1)).then(send).then(serve).then(recv)              // NotOwner。範囲表を取り替えて、計画し直す
        .expect(w.cat == 1 and w.q.d == B)
        .then(send).then(serve).then(recv)                             // B が、行 1 の書き込みを overlay で受けて、2 を読む
        .expect(w.ws.wv.get((0, 1)) == 2 and ownWritesSeen)
        .then(issueCommit).then(startCommit).then(prep(B)).then(decide)
        .expect(w.st == COMMITTED and rehomeSafe and valueAt(1, now) == 2)
  // 取引の範囲表が替わった後に、前の持ち主の応答が届く。書き込みは行のもので、次の文の overlay に入る
  run lateTest =
    initWith(0).then(issue(1)).then(send).then(serve)
        .then(move(1)).then(swapOther)
        .then(recv)
        .expect(w.late and w.ws.wv.get((0, 1)) == 1)
        .then(issue(1)).then(send).then(serve).then(recv)
        .expect(w.ws.wv.get((0, 1)) == 2 and ownWritesSeen)
        .then(issueCommit).then(startCommit).then(prep(B)).then(decide)
        .expect(w.st == COMMITTED and rehomeSafe)
}
module m23k_green_one {
  // 確定の試みの途中で動く形を、別の順序で: 行 2 が B にあり、A の prepare が ok と答えた後、B の行 2 が A へ動く
  import m23k_core(KEYS = 1, KEEP_SINCE = true, OWN_ABORTED = true, OLD_SHARD = false, LAYS = Set(1), MOVES_N = 2, OTHERS_N = 1,
                   STMTS_N = 2, SAVEPOINT = false, RELOADS_N = 0, BUFFER_CHECK = false, SWAPS = false).*
  run ownIntentTest =
    initWith(1).then(issue(1)).then(send).then(serve).then(recv)
        .then(issue(2)).then(send).then(serve).then(recv)
        .then(issueCommit).then(startCommit)
        .then(prep(A))                                                 // 行 1 の intent を A に置く
        .then(move(2))                                                 // 行 2 が A へ動く。B の prepare は NotOwner
        .then(prep(B)).then(decide)
        .expect(w.cph == C_REFUSED and w.left == Set(1))
        .then(retryCommit).then(startCommit)
        .expect(w.ent.map(e => e.s) == Set(A))
        .then(prep(A))                                                 // 前の試みの、行 1 の intent を消して通る
        .then(decide)
        .expect(w.st == COMMITTED and w.cleared and rehomeSafe)
}

// ---- いまのシャード (到着より前の T を断る) の下で ----------------------------------------------------------------------------

// 決めた規則と、いまのシャード。答えは誤らないが、動いた行の文と確定は read too old で失敗する (不変条件 B と D が入るまで)
module m23k_today_shard {
  import m23k_core(KEYS = 1, KEEP_SINCE = true, OWN_ABORTED = true, OLD_SHARD = true, LAYS = Set(0, 1), MOVES_N = 2, OTHERS_N = 1,
                   STMTS_N = 2, SAVEPOINT = true, RELOADS_N = 1, BUFFER_CHECK = false, SWAPS = true).*
}

// ---- 赤: 条件を 1 つずつ外す ----------------------------------------------------------------------------------------------

// 赤: いまのコード (不変条件 A の、溜める前の確かめを含む)。書いた行が動くと、取り替えるところが競合で断る。baton は使わない。
// この形では、答えは誤らない (rehomeSafeOld は緑。HEAVY)
module m23k_red_today {
  import m23k_core(KEYS = 0, KEEP_SINCE = true, OWN_ABORTED = true, OLD_SHARD = false, LAYS = Set(0, 1), MOVES_N = 2, OTHERS_N = 1,
                   STMTS_N = 2, SAVEPOINT = true, RELOADS_N = 0, BUFFER_CHECK = true, SWAPS = true).*
  run movedTest =
    initWith(0).then(issue(1)).then(send).then(serve).then(recv)
        .then(move(1))
        .then(issue(1)).then(send).then(serve).then(recv)
        .expect(w.st == FAILED and w.why == WHY_MOVED and not(failsOnlyOnConflict))
}
// 赤: シャードごとに溜める形から、不変条件 A の、溜める前の確かめ (1ff6be2) を外す (スイッチ claimAtSend と recheckResendsOnly は、
// この確かめも外す)。応答を待つ間に範囲表が取り替わると、届いた応答の書き込みは、答えたシャードの鍵で溜まり、次の文の overlay から
// 落ちる。いまのコードは、溜めずに試みを捨てる
module m23k_red_no_buffer_check {
  import m23k_core(KEYS = 0, KEEP_SINCE = true, OWN_ABORTED = true, OLD_SHARD = false, LAYS = Set(0, 1), MOVES_N = 2, OTHERS_N = 1,
                   STMTS_N = 2, SAVEPOINT = false, RELOADS_N = 0, BUFFER_CHECK = false, SWAPS = true).*
  run lateTest =
    initWith(0).then(issue(1)).then(send).then(serve)
        .then(move(1)).then(swapOther)                                 // 溜めた書き込みはまだないので、取り替えられる
        .then(recv)
        .expect(w.ws.wv.get((A, 1)) == 1 and w.cat == 1)
        .then(issue(1)).then(send).then(serve).then(recv)
        .expect(not(ownWritesSeen))
}
// 赤: いまのコードと baton の組み立て直し (問題 49)。組み立て直した取引は、follow を通らずに、いまの範囲表を持つ
module m23k_red_today_baton {
  import m23k_core(KEYS = 0, KEEP_SINCE = true, OWN_ABORTED = true, OLD_SHARD = false, LAYS = Set(0, 1), MOVES_N = 2, OTHERS_N = 1,
                   STMTS_N = 2, SAVEPOINT = false, RELOADS_N = 1, BUFFER_CHECK = true, SWAPS = false).*
  run batonTest =
    initWith(0).then(issue(1)).then(send).then(serve).then(recv)
        .then(move(1)).then(reload)
        .then(issue(1)).then(send).then(serve).then(recv)              // B への文の overlay に、A に溜めた行 1 の書き込みがない
        .expect(not(ownWritesSeen))
}
// 赤: 確定のときだけ分け直す。取り替えた後の文の overlay が、新しい持ち主に溜めた書き込みしか持たない
module m23k_red_commit_only {
  import m23k_core(KEYS = 2, KEEP_SINCE = true, OWN_ABORTED = true, OLD_SHARD = false, LAYS = Set(0, 1), MOVES_N = 2, OTHERS_N = 1,
                   STMTS_N = 2, SAVEPOINT = true, RELOADS_N = 0, BUFFER_CHECK = true, SWAPS = true).*
  run overlayTest =
    initWith(0).then(issue(1)).then(send).then(serve).then(recv)
        .then(move(1))
        .then(issue(1)).then(send).then(serve).then(recv)              // NotOwner。取り替える
        .then(send).then(serve).then(recv)                             // B への overlay に、行 1 の書き込みがない
        .expect(not(ownWritesSeen))
        .then(issueCommit).then(startCommit).then(prep(B)).then(decide)
        .expect(w.st == COMMITTED and not(writeOnce))                  // 行 1 の書き込みが 2 つ、B で確定する
}
// 赤: 取り替えるとき (follow) に分け直す。follow を通らない道のうち、savepoint への巻き戻しと baton の組み立て直しが、溜めた
// シャードの鍵を残す (取り替えた後に届いた応答は、溜める前の確かめが捨てる)
module m23k_red_at_follow {
  import m23k_core(KEYS = 3, KEEP_SINCE = true, OWN_ABORTED = true, OLD_SHARD = false, LAYS = Set(0, 1), MOVES_N = 2, OTHERS_N = 1,
                   STMTS_N = 2, SAVEPOINT = true, RELOADS_N = 1, BUFFER_CHECK = true, SWAPS = true).*
  // savepoint の写しは、分け直されない
  run savepointTest =
    initWith(0).then(issue(1)).then(send).then(serve).then(recv)
        .then(savepoint)
        .then(move(1)).then(swapOther)
        .expect(w.ws.wv.get((B, 1)) == 1 and w.sp.wv.get((A, 1)) == 1)
        .then(rollbackTo)
        .then(issue(1)).then(send).then(serve).then(recv)
        .expect(not(ownWritesSeen))
  // baton の組み立て直しは、follow を通らない
  run reloadTest =
    initWith(0).then(issue(1)).then(send).then(serve).then(recv)
        .then(move(1)).then(reload)
        .then(issue(1)).then(send).then(serve).then(recv)
        .expect(not(ownWritesSeen))
}
// 赤: 分け直した書き込みを、分け直した時刻から確かめる。前の持ち主で、T より後、移動より前に書かれた行を、上書きする
module m23k_red_since {
  import m23k_core(KEYS = 1, KEEP_SINCE = false, OWN_ABORTED = true, OLD_SHARD = false, LAYS = Set(0, 1), MOVES_N = 2, OTHERS_N = 1,
                   STMTS_N = 2, SAVEPOINT = true, RELOADS_N = 1, BUFFER_CHECK = false, SWAPS = true).*
  run sinceTest =
    initWith(0).then(issue(1)).then(send).then(serve).then(recv)
        .then(otherWrite(1))                                           // 時刻 1。T = 0 より後
        .then(move(1))                                                 // 時刻 2
        .then(issueCommit).then(startCommit).then(prep(A)).then(decide)  // 取引の範囲表は古い。A は NotOwner
        .then(retryCommit).then(startCommit)                           // 取り替えて、B へ。下限は、分け直した時刻 2
        .expect(w.ent.exists(e => e.s == B and e.since == 2))
        .then(prep(B)).then(decide)
        .expect(w.st == COMMITTED and not(serializable))
}
// 赤: やり直しの prepare が、自分の中止した試みの intent を、別の取引のものとして断る
module m23k_red_own_intent {
  import m23k_core(KEYS = 1, KEEP_SINCE = true, OWN_ABORTED = false, OLD_SHARD = false, LAYS = Set(1), MOVES_N = 2, OTHERS_N = 1,
                   STMTS_N = 2, SAVEPOINT = false, RELOADS_N = 0, BUFFER_CHECK = false, SWAPS = false).*
  run ownIntentTest =
    initWith(1).then(issue(1)).then(send).then(serve).then(recv)
        .then(issue(2)).then(send).then(serve).then(recv)
        .then(issueCommit).then(startCommit)
        .then(prep(A)).then(move(2)).then(prep(B)).then(decide)
        .then(retryCommit).then(startCommit).then(prep(A)).then(decide)
        .expect(w.st == FAILED and w.why == WHY_OWN and not(failsOnlyOnConflict))
}
