// -*- mode: Bluespec; -*-
// M23l: T を進める確かめが範囲の移動で断られたとき、取引の範囲表を、いつ取り替えるか (未解決の問題 37 の続き。Worker 側の残り)
//
// 2026-11-17 に書いた。不変条件 A の実装 (docs/design-refresh-across-move.md の「不変条件 A の実装」) が、M23f のモデルと 1 か所で
// ずれている。そのずれを確かめるモデルである。
//
// M23f (m23f_statement_snapshot.qnt) の advRefused は、T を進める確かめ (read refresh) が NotOwner で断られたところで、取引の範囲表を
// 取り替える。実装 (src/client/db.ts の Txn.refreshTo) は、範囲表を取り直して、読んだ範囲を分け直して送り直すが、取り直した範囲表を
// 取引のものにするのは、その確かめが通ったときだけである。通らなければ、取引は前の範囲表のまま、古い T で読み続ける。
// 断られたところで取り替える形を先に入れて数えたところ、生成器 1 の seed 1 から 200 で、read too old で断られる文が 3,101 から 3,238
// に増えた。取り替えると、実行中の試みが次の送信の前に捨てられ、計画し直した文を、新しい持ち主が「到着より前の T の読み」として
// 断るからである。
//
// 既にあるインスタンスは、この形を覆わない。m23f_green_plan (SNAPSHOT = 2) は、claim を試みのスナップショットで切り、計画し直すのを
// シャードの NotOwner に任せる形だが、advRefused は、そこでも取引の範囲表を取り替える。実装は、2 つの形の間にある。
//   確かめが通った   取引の範囲表を取り替える。次の送信の前の確かめが、文を計画し直す (m23f_green の道)
//   確かめが通らない 取引の範囲表は前のまま。送る要求の claim は、前のスナップショットのもので、送る前の確かめも通る。もう持って
//                    いないシャードが NotOwner で断ったときに、Meta から取り直して計画し直す (m23f_green_plan に近い道。ただし、
//                    m23f_green_plan は、取り直した後の範囲表 (w.cat) で計画し直し、実装は、断られた時の Meta の範囲表で計画し直す)
// 確かめの途中の Worker の状態 (取引の範囲表が前のままなので、確かめを待つ間も、同じ文のほかの要求を、前の claim で送れる) は、
// m23f_green にも m23f_green_plan にもない。だから、インスタンスを足す。既にあるモデルのファイルは変えない決まりなので、m23f の core を
// ここへ写して、定数を 2 つ足した。SWAP_AT = 0 かつ OLD_SHARD = false は、m23f_core と同じ遷移である (ghost の欄を止めた写しで、
// m23f_green と同じ 934,584 状態になることを確かめた)。
//
// 足した定数。
//   SWAP_AT    取引の範囲表を取り替える時期
//                0  確かめが断られたとき (M23f の advRefused)
//                1  分け直した確かめが通ったときだけ (実装)。確かめは、取り直した範囲表 (advCat) を自分で持つ
//                2  確かめでは取り替えない (通っても)。T だけが進む。安全であることを見るための形
//   OLD_SHARD  いまのシャード (不変条件 B と D が入る前)。新しい持ち主は、区間を受け持ち始めた時刻より前の T の読みと確かめを
//              read too old で断る。false は、M23f と同じ、約束どおりに答えるシャード (前の持ち主に尋ねて T の値を答える)
// OLD_SHARD では、区間の移動が時刻を 1 つ進め、区間ごとに、いまの持ち主が受け持ち始めた時刻 (arr) を残す。文は、read too old で
// 失敗し得る (w.st = 3)。モデルのシャード (OLD_SHARD = false) では、文を失敗させる手はない。
//
// invariant (M23f の stmtSafe の 5 つに、1 つ足す)
//   failsOnlyWhenRefused  文が read too old で失敗するのは、その取引の要求が、前の範囲表の claim を NotOwner で断られたことがある
//                         ときだけである (前のスナップショットのままでは揃わなかった文だけが、失敗する)。OLD_SHARD の下で、
//                         SWAP_AT = 1 は守り、SWAP_AT = 0 は破る。モデルのシャードでは、文が失敗しないので、どちらも守る。
//                         これは、取り替える時期の 2 つの形を、いまのシャードの下で比べる性質で、置き場所に依らないことではない。
//                         守る形でも、文は分割だけで失敗する (同じ取引の別の読みの取り直し otherSwap も sawNotOwner を立てる)。
//                         置き場所に依らないことは、約束どおりのシャード (OLD_SHARD = false) の下の stmtSafe と stmtEnds が言う
// temporal
//   stmtEnds              文は、いつか揃うか、失敗する
module m23l_core {
  // ---- 規則の条件 (M23f と同じ) ----
  // 要求の claim を切る範囲表と、計画し直す時期
  //   1  送る前に確かめる (決めた形)。取引の範囲表が、試みのスナップショットでなければ、送らずに計画し直す
  //   2  claim を、試みのスナップショットで切る。計画し直すのは、シャードが NotOwner で断ったときだけ
  //   0  赤: claim を、送るときの取引の範囲表で切り、確かめない
  //   3  赤: 送り直しの前だけ確かめ、最初の送信の前は確かめない
  const SNAPSHOT: int
  const DROP_ON_RESTART: bool   // 計画し直すとき、それまでの答えを全部捨てる (false: 答えた宛先の答えを残す。赤)
  // ---- このモデルで足した条件 ----
  const SWAP_AT: int
  const OLD_SHARD: bool
  // ---- 場面 (M23f と同じ) ----
  const LAYS: Set[int]          // 最初の置き場所 (0: A が全部。1: A が区間 1 と 2、B が区間 3)
  const PRIOR: Set[int]         // 取引が前の文で読んだ区間
  const MOVES_N: int
  const WRITES_N: int
  const OVERS_N: int            // 予算の取り分を超えて送り直す回数の上限
  const OTHER_SWAP: bool        // 同じ取引の別の読み (計画の途中の読み) が NotOwner で断られて、範囲表を取り直すことがある

  pure val A = 1
  pure val B = 2
  pure val D = 3
  pure val SHARDS = Set(1, 2, 3)
  pure val REGIONS = Set(1, 2, 3)
  // 要求の状態
  pure val Q_NONE = 0           // この試みの宛先ではない
  pure val Q_UNSENT = 1         // これから送る (送り直しを含む)
  pure val Q_FLIGHT = 2         // 送った。シャードはまだ答えていない
  pure val Q_SERVED = 3         // シャードが答えた。応答は Worker に届いていない
  pure val Q_DONE = 4           // 答えを受け取った
  pure val Q_WAIT = 5           // 自分が始めた、T を進める確かめを待っている
  // 応答の種類
  pure val K_ANSWER = 1
  pure val K_MOVED = 2
  pure val K_NOTOWNER = 3
  pure val K_OVER = 4
  pure val K_TOOOLD = 5         // OLD_SHARD だけ。T が、claim の区間を受け持ち始めた時刻より前である (read too old: moved at x)

  type Part = { d: int, r: int, v: int }
  type Req = { st: int, sent: bool, t: int, fresh: bool, claim: Set[int], kind: int, x: int, rows: Set[Part] }
  type Worker = {
    st: int,                    // 0 まだ、1 文を実行中、2 文が揃った、3 文が read too old で失敗した (OLD_SHARD だけ)
    T: int, t0: int,            // 読み取り時刻と、最初の読み取り時刻
    cat: int,                   // 取引の範囲表の版
    fresh: bool,                // これから送る読みに、新しい確定を知らせてもらうか (T を進められなかったら false)
    rec: Set[int],              // 記録した読み (区間)。T を進める確かめが見る
    prior: int -> int,          // 前の文で読んだ値
    ps: int,                    // 試みのスナップショット (範囲表の版)
    req: int -> Req,
    parts: Set[Part],           // 集めた答え
    adv: int,                   // T を進める確かめの宛先の時刻 (0 = していない)
    advCat: int,                // 確かめが、読んだ範囲を分け直すのに使う範囲表の版 (SWAP_AT が 0 でないときだけ使う)
    restarts: int,
    overs: int,
    // ghost
    advSwap: bool,              // いまの確かめが、範囲表を取り直した
    passedSwap: bool,           // 範囲表を取り直した確かめが通って、T が進んだ
    firstRestart: bool,         // 最初の送信の前の確かめで、計画し直した
    failedSwap: bool,           // 範囲表を取り直した確かめが、通らなかった
    sentAfterFail: bool,        // その後で、要求を送った
    sawNotOwner: bool,          // この取引の要求が、NotOwner で断られた (この文の要求か、同じ取引の別の読み)
  }

  var now: int                      // 時計 (1 つ)
  var commits: int -> Set[int]      // 区間 -> 確定の時刻
  var route: int -> (int -> int)    // 範囲表の版 -> 区間 -> シャード
  var meta: int                     // 最新の版
  var writes: int
  var arr: int -> int               // 区間 -> いまの持ち主が受け持ち始めた時刻 (OLD_SHARD だけ。最初からの持ち主は 0)
  var w: Worker

  pure def max(a: int, b: int): int = if (a > b) a else b
  pure def layout(i: int): int -> int = if (i == 0) REGIONS.mapBy(_ => A) else Map(1 -> A, 2 -> A, 3 -> B)
  pure val noReq: Req = { st: Q_NONE, sent: false, t: 0, fresh: false, claim: Set(), kind: 0, x: 0, rows: Set() }
  pure val unsent: Req = { ...noReq, st: Q_UNSENT }

  def regionsOf(v: int, d: int): Set[int] = REGIONS.filter(r => route.get(v).get(r) == d)
  def owner(r: int): int = route.get(meta).get(r)
  def newest(r: int): int = commits.get(r).fold(0, (a, c) => max(a, c))
  def valueAt(r: int, t: int): int = commits.get(r).filter(c => c <= t).fold(0, (a, c) => max(a, c))
  // 版 v の範囲表で計画した試みの要求。宛先は、その範囲表で区間を持つシャードである
  def planned(v: int): int -> Req = SHARDS.mapBy(d => if (regionsOf(v, d) != Set()) unsent else noReq)

  action initWith(lay: int): bool = all {
    now' = 0, commits' = REGIONS.mapBy(_ => Set()), route' = 0.to(MOVES_N).mapBy(_ => layout(lay)), meta' = 0, writes' = 0,
    arr' = REGIONS.mapBy(_ => 0),
    w' = { st: 0, T: 0, t0: 0, cat: 0, fresh: true, rec: Set(), prior: REGIONS.mapBy(_ => -1), ps: 0, req: SHARDS.mapBy(_ => noReq),
           parts: Set(), adv: 0, advCat: 0, restarts: 0, overs: 0, advSwap: false, passedSwap: false, firstRestart: false,
           failedSwap: false, sentAfterFail: false, sawNotOwner: false },
  }
  action init = { nondet lay = oneOf(LAYS) initWith(lay) }
  action keepWorld = all { now' = now, commits' = commits, route' = route, meta' = meta, writes' = writes, arr' = arr }

  // ---- 世界 ----
  // 区間 r が、いまの持ち主から d へ動く。Meta の範囲表の版が 1 つ進む。OLD_SHARD では、時刻が 1 つ進み、d が受け持ち始めた時刻を残す
  action move(r: int, d: int): bool = all {
    meta < MOVES_N, d != owner(r),
    meta' = meta + 1, route' = route.set(meta + 1, route.get(meta).set(r, d)),
    now' = if (OLD_SHARD) now + 1 else now,
    arr' = if (OLD_SHARD) arr.set(r, now + 1) else arr,
    commits' = commits, writes' = writes, w' = w,
  }
  // 別の接続の書き込みが、区間 r に確定する
  action write(r: int): bool = all {
    writes < WRITES_N,
    now' = now + 1, commits' = commits.set(r, commits.get(r).union(Set(now + 1))), writes' = writes + 1,
    route' = route, meta' = meta, arr' = arr, w' = w,
  }

  // ---- 取引と文 ----
  // 取引は、前の文で PRIOR の区間を読んでいる (T = いまの時計)。次の文を、いまの範囲表で計画する
  action begin = all {
    w.st == 0,
    w' = { ...w, st: 1, T: now, t0: now, cat: meta, rec: PRIOR, ps: meta, req: planned(meta),
           prior: REGIONS.mapBy(r => if (PRIOR.contains(r)) valueAt(r, now) else -1) },
    keepWorld,
  }

  // 送る前の確かめ。取引の範囲表が、試みのスナップショットでなくなっていたら、計画し直す
  def mustRestart(d: int): bool =
    w.cat != w.ps and (SNAPSHOT == 1 or (SNAPSHOT == 3 and w.req.get(d).sent))
  // 計画し直す。DROP_ON_RESTART でなければ、答えた宛先の答えを残し、残りの宛先だけを新しい範囲表で決め直す
  def replanned(c: int, first: bool): Worker = {
    ...w, cat: c, ps: c, restarts: w.restarts + 1, firstRestart: w.firstRestart or first,
    parts: if (DROP_ON_RESTART) Set() else w.parts,
    req: SHARDS.mapBy(d => if (not(DROP_ON_RESTART) and w.req.get(d).st == Q_DONE) w.req.get(d) else planned(c).get(d)),
  }
  action restart(d: int): bool = all {
    w.st == 1, w.adv == 0, w.req.get(d).st == Q_UNSENT, mustRestart(d),
    w' = replanned(w.cat, not(w.req.get(d).sent)),
    keepWorld,
  }

  // 要求を送る。claim を切る範囲表は、SNAPSHOT が 2 なら試みのスナップショット、そのほかは、送るときの取引の範囲表である
  // (1 では、送る前の確かめがあるので、2 つは同じである)
  action send(d: int): bool = all {
    w.st == 1, w.req.get(d).st == Q_UNSENT, not(mustRestart(d)),
    val v = if (SNAPSHOT == 2) w.ps else w.cat
    w' = { ...w, sentAfterFail: w.sentAfterFail or w.failedSwap,
           req: w.req.set(d, { ...noReq, st: Q_FLIGHT, sent: true, t: w.T, fresh: w.fresh, claim: regionsOf(v, d) }) },
    keepWorld,
  }

  // シャード d が答える (シャードの約束)。claim の全部をいま持っていなければ NotOwner。OLD_SHARD では、T が、claim の区間を受け持ち
  // 始めた時刻より前なら read too old (その時刻を運ぶ)。fresh で、claim に T より新しい確定があれば moved at。そうでなければ、
  // claim の中の区間の、時刻 T の値を答える
  action serve(d: int, over: bool): bool = all {
    w.req.get(d).st == Q_FLIGHT,
    val q = w.req.get(d)
    val owned = q.claim.forall(r => owner(r) == d)
    val since = q.claim.fold(0, (a, r) => max(a, arr.get(r)))
    val x = q.claim.fold(0, (a, r) => max(a, newest(r)))
    val kind = if (not(owned)) K_NOTOWNER else if (OLD_SHARD and q.t < since) K_TOOOLD
               else if (q.fresh and x > q.t) K_MOVED else if (over) K_OVER else K_ANSWER
    all {
      not(over) or w.overs < OVERS_N,
      w' = { ...w, overs: if (kind == K_OVER) w.overs + 1 else w.overs,
             req: w.req.set(d, { ...q, st: Q_SERVED, kind: kind, x: if (kind == K_TOOOLD) since else x,
                                 rows: q.claim.map(r => { d: d, r: r, v: valueAt(r, q.t) }) }) },
      keepWorld,
    }
  }

  // Worker が応答を受け取る。T を進める確かめの最中に届いた応答は、確かめが終わってから扱う
  action recv(d: int): bool = all {
    w.st == 1, w.adv == 0, w.req.get(d).st == Q_SERVED,
    val q = w.req.get(d)
    val again = w.req.set(d, { ...q, st: Q_UNSENT })
    val start = { ...w, adv: q.x, advSwap: false, advCat: if (SWAP_AT == 0) 0 else w.cat, req: w.req.set(d, { ...q, st: Q_WAIT }) }
    all {
      // NotOwner: 取引の範囲表が、もう試みのスナップショットでなければそれで、同じなら Meta から取り直して、計画し直す
      w' = if (q.kind == K_NOTOWNER) { ...replanned(if (w.cat != w.ps) w.cat else meta, false), sawNotOwner: true }
           else if (q.kind == K_TOOOLD and q.t < w.T) { ...w, req: again }           // 待つ間に T が進んだ。いまの T で送り直す
           else if (q.kind == K_TOOOLD and w.fresh) start                            // T を、受け持ち始めた時刻まで進める確かめ
           else if (q.kind == K_TOOOLD) { ...w, st: 3 }                              // T を進められない取引の文は、read too old で失敗する
           else if (q.kind == K_MOVED and w.fresh and w.T < q.x) start               // T を進める確かめを始める
           else if (q.kind == K_MOVED or q.kind == K_OVER or q.t < w.T) { ...w, req: again }   // 送り直す
           else { ...w, parts: w.parts.union(q.rows), rec: w.rec.union(q.claim), req: w.req.set(d, { ...q, st: Q_DONE }) },
      keepWorld,
    }
  }

  // T を進める確かめ (read refresh)。記録した読みを、範囲表の持ち主へ送る。持ち主でないシャードは NotOwner で断り、Worker は
  // 範囲表を取り直して、分け直した読みを送り直す (M23)。SWAP_AT = 0 は、取り直した範囲表を、その場で取引のものにする (M23f)。
  // そのほかは、確かめが自分で持つ (advCat)
  def checkCat: int = if (SWAP_AT == 0) w.cat else w.advCat
  def refused: bool = w.rec.exists(r => route.get(checkCat).get(r) != owner(r))
  action advRefused = all {
    w.st == 1, w.adv > 0, refused,
    w' = if (SWAP_AT == 0) { ...w, cat: meta, advSwap: true } else { ...w, advCat: meta, advSwap: true },
    keepWorld,
  }
  // 確かめが終わる。記録した読みに、窓 (T, to] の確定がなければ T を進める。あれば、T はそのままで、以後は fresh を付けない。
  // OLD_SHARD では、新しい持ち主が、受け持ち始めた時刻より前から始まる窓の確かめも断るので、通らない。
  // SWAP_AT = 1 は、通ったときにだけ、取り直した範囲表を取引のものにする (取引の範囲表のほうが新しければ、そのまま。Txn.follow)。
  // read too old で始めた確かめが通らなければ、その要求には答えがないので、文は失敗する
  action advEnd = all {
    w.st == 1, w.adv > 0, not(refused),
    val ok = w.rec.forall(r => not(commits.get(r).exists(c => c > w.T and c <= w.adv)) and (not(OLD_SHARD) or w.T >= arr.get(r)))
    val waitsTooOld = SHARDS.exists(d => w.req.get(d).st == Q_WAIT and w.req.get(d).kind == K_TOOOLD)
    w' = { ...w, adv: 0, advCat: 0, T: if (ok) w.adv else w.T, fresh: w.fresh and ok,
           st: if (not(ok) and waitsTooOld) 3 else w.st,
           cat: if (SWAP_AT == 1 and ok and w.advSwap) max(w.cat, w.advCat) else w.cat,
           passedSwap: w.passedSwap or (ok and w.advSwap), failedSwap: w.failedSwap or (not(ok) and w.advSwap),
           req: SHARDS.mapBy(d => if (w.req.get(d).st == Q_WAIT) { ...w.req.get(d), st: Q_UNSENT } else w.req.get(d)) },
    keepWorld,
  }
  // 同じ取引の別の読みが NotOwner で断られて、取引の範囲表を取り直す
  action otherSwap = all {
    OTHER_SWAP, w.st == 1, w.cat < meta,
    w' = { ...w, cat: meta, sawNotOwner: true },
    keepWorld,
  }
  // どの宛先も答えた。文が揃う
  action finish = all {
    w.st == 1, w.adv == 0, SHARDS.forall(d => w.req.get(d).st == Q_NONE or w.req.get(d).st == Q_DONE),
    w' = { ...w, st: 2 },
    keepWorld,
  }

  action workerStep = any {
    begin, advRefused, advEnd, finish,
    { nondet d = oneOf(SHARDS) any { restart(d), send(d), recv(d) } },
  }
  action shardStep = { nondet d = oneOf(SHARDS) serve(d, false) }
  action step = any {
    workerStep, shardStep, otherSwap,
    { nondet d = oneOf(SHARDS) serve(d, true) },
    { nondet r = oneOf(REGIONS) nondet d = oneOf(SHARDS) move(r, d) },
    { nondet r = oneOf(REGIONS) write(r) },
  }

  // ---- 不変条件 ----
  def answers(r: int): int = w.parts.filter(p => p.r == r).size()
  val noRegionTwice = REGIONS.forall(r => answers(r) <= 1)
  val noRegionDropped = w.st != 2 or REGIONS.forall(r => answers(r) >= 1)
  val readAtT = w.parts.forall(p => p.v == valueAt(p.r, w.T))
  val priorHolds = w.st == 0 or PRIOR.forall(r => w.prior.get(r) == valueAt(r, w.T))
  val boundedRestarts = w.restarts <= MOVES_N
  val stmtSafe = and { noRegionTwice, noRegionDropped, readAtT, priorHolds, boundedRestarts }
  val failsOnlyWhenRefused = w.st != 3 or w.sawNotOwner
  val swapSafe = and { stmtSafe, failsOnlyWhenRefused }

  // ---- witness ----
  // 計画し直した文が、2 つのシャードの答えで揃う
  val witnessRestartThenDone = not(w.st == 2 and w.restarts > 0 and w.parts.map(p => p.d).size() > 1)
  // 範囲表を取り直した確かめが通って T が進み、文が揃う
  val witnessAdvancedAcrossSwap = not(w.st == 2 and w.passedSwap and w.T > w.t0)
  // 範囲表を取り直した確かめが通らなかった後、要求を送り、計画し直さずに、前のスナップショットの答えで揃う。SWAP_AT = 0 では届かない
  // (取り替えた後の送信の前の確かめが、必ず計画し直す)
  val witnessKeptSnapshot = not(w.st == 2 and w.failedSwap and w.sentAfterFail and w.restarts == 0)
  // 範囲表を取り直した確かめが通らなかった文が、後で NotOwner に断られ、計画し直して揃う (前のスナップショットでは揃わない文)
  val witnessFailedThenRestart = not(w.st == 2 and w.failedSwap and w.restarts > 0)
  // T を進められなかった文が、古い T のまま揃う
  val witnessNotAdvanced = not(w.st == 2 and not(w.fresh) and w.restarts > 0)
  // 文が read too old で失敗する (OLD_SHARD だけ)
  val witnessTooOld = not(w.st == 3)

  // ---- 活性 ----
  // Worker の手とシャードの答えに、弱い公平性を置く。移動、書き込み、予算の超過、別の読みの取り直しには置かない
  val vars = (now, commits, route, meta, writes, arr, w)
  temporal fairness = weakFair(workerStep, vars) and weakFair(shardStep, vars)
  temporal stmtEnds = fairness implies eventually(w.st == 2 or w.st == 3)
}

// ---- 実装の形 (緑) ----------------------------------------------------------------------------------------------------------

// 実装の形。送る前に確かめ、取引の範囲表は、分け直した確かめが通ったときだけ取り替える。シャードは、約束どおりに答える
module m23l_green {
  import m23l_core(SNAPSHOT = 1, DROP_ON_RESTART = true, SWAP_AT = 1, OLD_SHARD = false, LAYS = Set(0, 1), PRIOR = Set(2),
                   MOVES_N = 1, WRITES_N = 2, OVERS_N = 1, OTHER_SWAP = true).*
  // 確かめが範囲表を取り直し、区間 2 の確定で通らない。取引の範囲表は前のまま。B への送り直しは、前の claim (区間 3) で、送る前の
  // 確かめも通る。A の答え (移動の前に答えた区間 1 と 2) と合わせて、計画し直さずに揃う
  run keptSnapshotTest =
    initWith(1).then(begin)
        .then(send(A)).then(serve(A, false)).then(recv(A))             // A が区間 1 と 2 を T = 0 で答える
        .then(write(2)).then(write(3))                                   // 区間 2 に時刻 1、区間 3 に時刻 2 の確定
        .then(move(2, D))                                                // 区間 2 が A から D へ動く
        .then(send(B)).then(serve(B, false)).then(recv(B))               // B は moved at 2。確かめが始まる
        .then(advRefused)                                                // 区間 2 の持ち主が違う。範囲表を取り直す (確かめだけが持つ)
        .expect(w.cat == 0 and w.advCat == 1)
        .then(advEnd)                                                    // 区間 2 に窓 (0, 2] の確定がある。通らない
        .expect(w.T == 0 and not(w.fresh) and w.cat == 0 and w.ps == 0 and not(mustRestart(B)))
        .then(send(B)).expect(w.req.get(B).claim == Set(3))
        .then(serve(B, false)).then(recv(B)).then(finish)
        .expect(w.st == 2 and swapSafe and w.restarts == 0 and not(witnessKeptSnapshot))
  // 確かめが範囲表を取り直して通る。取引の範囲表が取り替わり、B の送り直しの前の確かめが、文を計画し直す (m23f_green の restartTest と同じ)
  run passedSwapTest =
    initWith(1).then(begin)
        .then(send(A)).then(serve(A, false)).then(recv(A))
        .then(write(3))
        .then(send(B)).then(serve(B, false))
        .then(move(2, B))
        .then(recv(B)).then(advRefused).expect(w.cat == 0).then(advEnd)
        .expect(w.T == 1 and w.cat == 1 and w.ps == 0 and mustRestart(B))
        .then(restart(B))
        .expect(w.parts == Set() and w.req.get(A).st == Q_UNSENT)
        .then(send(A)).then(serve(A, false)).then(recv(A)).then(send(B)).then(serve(B, false)).then(recv(B)).then(finish)
        .expect(w.st == 2 and swapSafe and w.restarts == 1 and not(witnessAdvancedAcrossSwap))
}
// 同上、移動 2 回
module m23l_green2 {
  import m23l_core(SNAPSHOT = 1, DROP_ON_RESTART = true, SWAP_AT = 1, OLD_SHARD = false, LAYS = Set(0, 1), PRIOR = Set(2),
                   MOVES_N = 2, WRITES_N = 2, OVERS_N = 1, OTHER_SWAP = true).*
}
// 確かめでは取り替えない形 (通っても)。T だけが進み、前の claim を、もう持っていないシャードが断る。これも安全である。
// 通ったときに取り替えるのは、往復を 1 つ減らすためで、安全の条件ではない
module m23l_green_never {
  import m23l_core(SNAPSHOT = 1, DROP_ON_RESTART = true, SWAP_AT = 2, OLD_SHARD = false, LAYS = Set(0, 1), PRIOR = Set(2),
                   MOVES_N = 1, WRITES_N = 2, OVERS_N = 1, OTHER_SWAP = true).*
}
// M23f の形 (断られたところで取り替える)。m23f_green と同じ遷移である。witnessKeptSnapshot が届かないことを見る
module m23l_at_refusal {
  import m23l_core(SNAPSHOT = 1, DROP_ON_RESTART = true, SWAP_AT = 0, OLD_SHARD = false, LAYS = Set(0, 1), PRIOR = Set(2),
                   MOVES_N = 1, WRITES_N = 2, OVERS_N = 1, OTHER_SWAP = true).*
}
// 活性。文はいつか揃う
module m23l_live {
  import m23l_core(SNAPSHOT = 1, DROP_ON_RESTART = true, SWAP_AT = 1, OLD_SHARD = false, LAYS = Set(0, 1), PRIOR = Set(2),
                   MOVES_N = 1, WRITES_N = 2, OVERS_N = 1, OTHER_SWAP = true).*
}

// ---- いまのシャード (到着より前の T を断る) の下で、2 つの形を比べる ---------------------------------------------------------

// 実装の形と、いまのシャード。文は read too old で失敗し得るが、失敗するのは、前の claim を NotOwner で断られた取引の文だけである
module m23l_today {
  import m23l_core(SNAPSHOT = 1, DROP_ON_RESTART = true, SWAP_AT = 1, OLD_SHARD = true, LAYS = Set(0, 1), PRIOR = Set(2),
                   MOVES_N = 1, WRITES_N = 2, OVERS_N = 1, OTHER_SWAP = true).*
  // keptSnapshotTest と同じ順序。いまのシャードでも、前のスナップショットの答えで揃う
  run keptSnapshotTest =
    initWith(1).then(begin)
        .then(send(A)).then(serve(A, false)).then(recv(A))
        .then(write(2)).then(write(3)).then(move(2, D))
        .then(send(B)).then(serve(B, false)).then(recv(B))
        .then(advRefused).then(advEnd)
        .expect(w.T == 0 and w.cat == 0)
        .then(send(B)).then(serve(B, false)).then(recv(B)).then(finish)
        .expect(w.st == 2 and swapSafe and w.restarts == 0)
}
// 赤: 断られたところで取り替える形 (M23f の advRefused) と、いまのシャード。前のスナップショットのままなら揃った文が、計画し直されて、
// 新しい持ち主に read too old で断られる (生成器 1 で read too old が増えた形)
module m23l_red_swap_at_refusal {
  import m23l_core(SNAPSHOT = 1, DROP_ON_RESTART = true, SWAP_AT = 0, OLD_SHARD = true, LAYS = Set(0, 1), PRIOR = Set(2),
                   MOVES_N = 1, WRITES_N = 2, OVERS_N = 1, OTHER_SWAP = true).*
  run splitOnlyTest =
    initWith(1).then(begin)
        .then(send(A)).then(serve(A, false)).then(recv(A))             // A が区間 1 と 2 を T = 0 で答える
        .then(write(2)).then(write(3)).then(move(2, D))                  // 区間 2 は、時刻 3 に D へ動く
        .then(send(B)).then(serve(B, false)).then(recv(B))               // B は moved at 2
        .then(advRefused).then(advEnd)                                   // 取り替えて、通らない
        .expect(w.T == 0 and w.cat == 1 and w.ps == 0 and mustRestart(B))
        .then(restart(B))                                                // 計画し直す。A の答えは捨てる
        .then(send(D)).then(serve(D, false))                             // D は、区間 2 を時刻 3 から受け持つ。T = 0 は read too old
        .expect(w.req.get(D).kind == K_TOOOLD)
        .then(recv(D))
        .expect(w.st == 3 and not(w.sawNotOwner) and not(failsOnlyWhenRefused) and stmtSafe)
}

// ---- 赤: M23f の条件を、実装の形で 1 つずつ外す ---------------------------------------------------------------------------

// 赤: claim を、送るときの取引の範囲表で切る。通った確かめが範囲表を取り替えた後の送り直しが、新しい範囲表で切る
module m23l_red_claim_at_send {
  import m23l_core(SNAPSHOT = 0, DROP_ON_RESTART = true, SWAP_AT = 1, OLD_SHARD = false, LAYS = Set(0, 1), PRIOR = Set(2),
                   MOVES_N = 1, WRITES_N = 2, OVERS_N = 1, OTHER_SWAP = true).*
  // m23f_red_claim_at_send の keptAnswerTest と同じ順序。確かめが通るので、実装の形でも取り替わる
  run keptAnswerTest =
    initWith(1).then(begin)
        .then(send(A)).then(serve(A, false)).then(recv(A))
        .then(write(3)).then(send(B)).then(serve(B, false))
        .then(move(2, B))
        .then(recv(B)).then(advRefused).then(advEnd)
        .then(send(B))
        .expect(w.req.get(B).claim == Set(2, 3))
        .then(serve(B, false)).then(recv(B)).then(finish)
        .expect(w.st == 2 and not(noRegionTwice))
  // m23f の soleTargetTest の順序は、実装の形では誤らない。確かめが通らないので、取り替わらず、送り直す claim は前のままである
  run soleTargetTest =
    initWith(0).then(begin)
        .then(send(A))
        .then(write(2)).then(serve(A, false))
        .then(move(2, D))
        .then(recv(A)).then(advRefused).then(advEnd)
        .expect(w.T == 0 and not(w.fresh) and w.cat == 0)
        .then(send(A))
        .expect(w.req.get(A).claim == Set(1, 2, 3))
        .then(serve(A, false))
        .expect(w.req.get(A).kind == K_NOTOWNER)
}
// 赤: 送り直しの前だけ確かめる
module m23l_red_resend_only {
  import m23l_core(SNAPSHOT = 3, DROP_ON_RESTART = true, SWAP_AT = 1, OLD_SHARD = false, LAYS = Set(0, 1), PRIOR = Set(2),
                   MOVES_N = 1, WRITES_N = 2, OVERS_N = 1, OTHER_SWAP = true).*
}
// 赤: 計画し直すとき、答えた宛先の答えを残す
module m23l_red_keep_answers {
  import m23l_core(SNAPSHOT = 1, DROP_ON_RESTART = false, SWAP_AT = 1, OLD_SHARD = false, LAYS = Set(0, 1), PRIOR = Set(2),
                   MOVES_N = 1, WRITES_N = 2, OVERS_N = 1, OTHER_SWAP = true).*
}
